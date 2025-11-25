// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{sync::Arc, thread, time::Duration};

use clara_fts::{
    test_util::{make_unscored_query, PlainFtsQueryInfo},
    IndexReader,
};
use kvengine::{
    dfs::{self, Dfs, FileType},
    table::{
        fts::{
            lp_key,
            test_util::{SchemaBuilder, TiDbTableEncoder},
            DedicatedFile, EPackedFileLp, PackedFile,
        },
        schema_file::build_schema_file,
    },
};
use kvenginepb::fts::FullTextIndexDef;
use test_cloud_server::{must_wait, oss::prepare_dfs, ServerCluster};
use tidb_query_datatype::{codec::data_type::ScalarValue as SV, FieldTypeTp};
use tikv_util::config::ReadableSize;

use crate::{
    alloc_node_id,
    columnar::{create_keyspace_and_split_tables, send_schema_file_request},
};

pub fn wait_for_fts_files(kvengine: &kvengine::Engine) -> [Vec<u64>; 3] {
    must_wait(
        || {
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    if shard
                        .export_fts_level_file_ids()
                        .iter()
                        .any(|level| !level.is_empty())
                    {
                        return true;
                    }
                }
            }
            false
        },
        30,
        || "failed to build FTS files".to_string(),
    );

    collect_fts_files(kvengine)
}

fn collect_fts_files(kvengine: &kvengine::Engine) -> [Vec<u64>; 3] {
    let all_id_vers = kvengine.get_all_shard_id_vers();
    let mut l0_ids = Vec::new();
    let mut l1_ids = Vec::new();
    let mut l2_ids = Vec::new();
    for id_ver in all_id_vers {
        if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
            let [level_l0, level_l1, level_l2] = shard.export_fts_level_file_ids();
            l0_ids.extend(level_l0);
            l1_ids.extend(level_l1);
            l2_ids.extend(level_l2);
        }
    }

    [l0_ids, l1_ids, l2_ids]
}

fn wait_for_l2_files(kvengine: &kvengine::Engine, expected: usize, timeout_secs: u64) -> Vec<u64> {
    for _ in 0..timeout_secs {
        let [_, _, l2_ids] = collect_fts_files(kvengine);
        if l2_ids.len() >= expected {
            return l2_ids;
        }
        thread::sleep(Duration::from_secs(1));
    }
    panic!("timed out waiting for {} L2 files", expected);
}

/// Search in a specific FTS packed file and return the matching document IDs.
/// Returns None if the logical partition doesn't exist or has no index data.
async fn search_packed_file(
    dfs: &Arc<dyn Dfs>,
    file_id: u64,
    table_id: i64,
    index_id: i64,
    query: &clara_fts::Query,
) -> anyhow::Result<Option<Vec<u32>>> {
    let opts = kvengine::dfs::Options::default().with_type(FileType::FtsPackedFile);
    let file_content = dfs.read_file(file_id, opts).await?;
    let (_tester, packed_file) = PackedFile::<()>::from_buffer(&file_content).await?;
    let lp = match packed_file
        .get_logical_partition(&lp_key(table_id, index_id))
        .await?
    {
        Some(lp) => lp,
        None => return Ok(None),
    };
    let lp = match lp {
        EPackedFileLp::Int(v) => v,
        _ => anyhow::bail!("Expected Int logical partition"),
    };
    if lp.props().get_n_pk() == 0 {
        return Ok(None);
    }
    let index_data = lp.tantivy_index_data();
    if index_data.is_empty() {
        return Ok(None);
    }
    let reader = IndexReader::new_bytes(index_data.clone())?;
    let mut results = Vec::new();
    reader.search(query, &mut results)?;
    let doc_ids: Vec<u32> = results.iter().map(|r| r.doc_id).collect();
    Ok(Some(doc_ids))
}

/// Search a DedicatedFile (L2) and return matching doc ids.
async fn search_dedicated_file(
    dfs: &Arc<dyn Dfs>,
    file_id: u64,
    query: &clara_fts::Query,
) -> anyhow::Result<Vec<u32>> {
    let opts = kvengine::dfs::Options::default().with_type(FileType::FtsDedicatedFile);
    let buf = dfs.read_file(file_id, opts).await?;
    let (_tester, eded) = DedicatedFile::<(), ()>::from_buffer(&buf).await?;
    let reader = eded.read_tantivy_index().await?;
    let mut results = Vec::new();
    reader.search(query, &mut results)?;
    Ok(results.into_iter().map(|r| r.doc_id).collect())
}

#[test]
fn test_fts_compact_create_l0() {
    test_util::init_log_for_test();
    let node_id = alloc_node_id();
    let (_temp_dir, _oss, dfs_config) = prepare_dfs("test_fts_create_l0");
    let mut cluster = ServerCluster::new(vec![node_id], |_, conf| {
        conf.kvengine.build_columnar = true;
        conf.kvengine.read_columnar = true;
        conf.dfs = dfs_config.clone();
    });

    let dfs = cluster.get_dfs().unwrap();
    let (keyspace_id, table_ids) = dfs
        .get_runtime()
        .block_on(create_keyspace_and_split_tables(&mut cluster));
    let table_id = table_ids[0];
    let index_id = 7;
    let schema = SchemaBuilder::<i64>::new(table_id)
        .column(2, FieldTypeTp::String)
        .fts_index(FullTextIndexDef {
            index_id,
            col_id: 2,
            parser_type: "STANDARD_V1".to_string(),
            ..Default::default()
        })
        .schema();
    let schema_file_data = build_schema_file(keyspace_id, 10, vec![schema.clone()], 0);
    let schema_file_id = 100;
    let opts = dfs::Options::default().with_type(FileType::Schema);
    dfs.get_runtime()
        .block_on(dfs.create(schema_file_id, schema_file_data.into(), opts))
        .unwrap();
    let status_addr = cluster.status_addr(node_id);
    let kvengine = cluster.get_kvengine(node_id);
    let all_ids_vers = kvengine.get_all_shard_id_vers();

    must_wait(
        || {
            dfs.get_runtime().block_on(send_schema_file_request(
                &status_addr,
                keyspace_id,
                schema_file_id,
            ));
            for &id_ver in &all_ids_vers {
                let shard = kvengine.get_shard(id_ver.id).unwrap();
                if shard.get_schema_file().is_some() {
                    return true;
                }
            }
            false
        },
        10,
        || "failed to wait schema file".to_string(),
    );

    let fts_values = [
        "Who knew the people would adore me so much?",
        "Being too popular can be such a hassle",
        "The world is but a stage.",
    ];

    let mut client = cluster.new_client();
    let row = TiDbTableEncoder::<i64>::new(keyspace_id, table_id, [2]);
    client.put_kv(
        0..fts_values.len(),
        |i| row.key(i as i64),
        |i| row.value([SV::from(fts_values[i])]),
    );

    // Newly inserted data is very small, so flush all memtables to make sure data
    // is persisted and columnar files are built.
    let all_ids_vers = kvengine.get_all_shard_id_vers();
    for region_id in all_ids_vers.iter().map(|id_ver| id_ver.id) {
        cluster.flush_memtable(region_id).unwrap();
    }

    // Wait for FTS files (FtsAddIndex should trigger immediately, then FtsCreateL0
    // after columnar files)
    let [l0_files, l1_files, _] = wait_for_fts_files(&kvengine);
    assert!(l1_files.is_empty());
    assert_eq!(l0_files.len(), 1);

    let file_id = l0_files[0];
    let mut results = dfs
        .get_runtime()
        .block_on(search_packed_file(
            &dfs,
            file_id,
            table_id,
            index_id,
            &make_unscored_query(&PlainFtsQueryInfo {
                query: "the".to_string(),
                ..Default::default()
            }),
        ))
        .expect("Failed to search in FTS file")
        .expect("Logical partition should exist");

    results.sort_unstable();
    let expected_doc_ids = vec![0, 2];
    assert_eq!(results, expected_doc_ids);
}

#[test]
fn test_fts_l0_to_l1_compaction() {
    test_util::init_log_for_test();
    let node_id = alloc_node_id();
    let (_temp_dir, _oss, dfs_config) = prepare_dfs("test_fts_l0_to_l1_compaction");
    let mut cluster = ServerCluster::new(vec![node_id], |_, conf| {
        conf.kvengine.build_columnar = true;
        conf.kvengine.read_columnar = true;
        conf.kvengine.fts_build_options.max_l0_files = 2;
        conf.dfs = dfs_config.clone();
    });

    let dfs = cluster.get_dfs().unwrap();
    let (keyspace_id, table_ids) = dfs
        .get_runtime()
        .block_on(create_keyspace_and_split_tables(&mut cluster));
    let table_id = table_ids[0];
    let index_id = 9;
    let schema = SchemaBuilder::<i64>::new(table_id)
        .column(2, FieldTypeTp::String)
        .fts_index(FullTextIndexDef {
            index_id,
            col_id: 2,
            parser_type: "STANDARD_V1".to_string(),
            ..Default::default()
        })
        .schema();
    let schema_file_data = build_schema_file(keyspace_id, 20, vec![schema.clone()], 0);
    let schema_file_id = 200;
    let opts = dfs::Options::default().with_type(FileType::Schema);
    dfs.get_runtime()
        .block_on(dfs.create(schema_file_id, schema_file_data.into(), opts))
        .unwrap();
    let status_addr = cluster.status_addr(node_id);
    let kvengine = cluster.get_kvengine(node_id);
    let all_ids_vers = kvengine.get_all_shard_id_vers();

    must_wait(
        || {
            dfs.get_runtime().block_on(send_schema_file_request(
                &status_addr,
                keyspace_id,
                schema_file_id,
            ));
            for &id_ver in &all_ids_vers {
                let shard = kvengine.get_shard(id_ver.id).unwrap();
                if shard.get_schema_file().is_some() {
                    return true;
                }
            }
            false
        },
        10,
        || "failed to wait schema file".to_string(),
    );

    let mut client = cluster.new_client();
    let encoder = TiDbTableEncoder::<i64>::new(keyspace_id, table_id, [2]);

    let mut write_batch = |base: i64, values: &[&str]| {
        client.put_kv(
            0..values.len(),
            |i| encoder.key(base + i as i64),
            |i| encoder.value([SV::from(values[i])]),
        );
    };

    let batches: &[(i64, [&str; 2])] = &[
        (0, ["alpha apple", "alpha banana"]),
        (100, ["beta cherry", "beta date"]),
        (200, ["gamma elderberry", "gamma fig"]),
        (300, ["delta grape", "delta honey"]),
    ];

    for (idx, (base, values)) in batches.iter().enumerate() {
        write_batch(*base, values);
        for region_id in all_ids_vers.iter().map(|id_ver| id_ver.id) {
            cluster.flush_memtable(region_id).unwrap();
        }

        let expected_l0 = idx + 1;
        let kvengine_for_wait = kvengine.clone();
        must_wait(
            move || {
                let [l0_ids, l1_ids, _] = collect_fts_files(&kvengine_for_wait);
                if !l1_ids.is_empty() {
                    return true;
                }
                l0_ids.len() >= expected_l0
            },
            60,
            || format!("failed to build {} FTS L0 files", expected_l0),
        );
    }

    must_wait(
        || {
            let [l0_ids, l1_ids, _] = collect_fts_files(&kvengine);
            l0_ids.is_empty() && !l1_ids.is_empty()
        },
        90,
        || "failed to wait all FTS L0 compact to L1".to_string(),
    );

    let l1_file_id = all_ids_vers
        .iter()
        .find_map(|id_ver| {
            let shard = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver).ok()?;
            let [_, l1_ids, _] = shard.export_fts_level_file_ids();
            l1_ids.first().copied()
        })
        .unwrap();

    let query_for = |term: &str| {
        make_unscored_query(&PlainFtsQueryInfo {
            query: term.to_string(),
            ..Default::default()
        })
    };

    let search = |term: &str| -> Vec<u32> {
        dfs.get_runtime()
            .block_on(search_packed_file(
                &dfs,
                l1_file_id,
                table_id,
                index_id,
                &query_for(term),
            ))
            .expect("search failed")
            .unwrap_or_default()
    };

    let mut results_alpha = search("alpha");
    results_alpha.sort_unstable();
    assert_eq!(results_alpha.len(), 2, "alpha should match two documents");

    let mut results_beta = search("beta");
    results_beta.sort_unstable();
    assert_eq!(results_beta.len(), 2, "beta should match two documents");

    let mut results_banana = search("banana");
    results_banana.sort_unstable();
    assert_eq!(results_banana.len(), 1, "banana should match one document");

    let mut results_cherry = search("cherry");
    results_cherry.sort_unstable();
    assert_eq!(results_cherry.len(), 1, "cherry should match one document");

    let results_none = search("nonexistent");
    assert!(
        results_none.is_empty(),
        "unexpected hits for nonexistent term"
    );
}

#[test]
fn test_fts_l2_promotion_and_followup_compaction() {
    test_util::init_log_for_test();
    let node_id = alloc_node_id();
    let (_temp_dir, _oss, dfs_config) = prepare_dfs("test_fts_l2_promotion");
    let mut cluster = ServerCluster::new(vec![node_id], |_, conf| {
        conf.kvengine.build_columnar = true;
        conf.kvengine.read_columnar = true;
        conf.kvengine.fts_build_options.max_l0_files = 1;
        // Set promotion threshold extremely low so the test deterministically
        // promotes even the tiny synthetic workload to L2.
        conf.kvengine.fts_build_options.min_l2_lp_size = ReadableSize::kb(0);
        conf.dfs = dfs_config.clone();
    });

    let dfs = cluster.get_dfs().unwrap();
    let (keyspace_id, table_ids) = dfs
        .get_runtime()
        .block_on(create_keyspace_and_split_tables(&mut cluster));
    let table_id = table_ids[0];
    let index_id = 11;
    let schema = SchemaBuilder::<i64>::new(table_id)
        .column(2, FieldTypeTp::String)
        .fts_index(FullTextIndexDef {
            index_id,
            col_id: 2,
            parser_type: "STANDARD_V1".to_string(),
            ..Default::default()
        })
        .schema();
    let schema_file_data = build_schema_file(keyspace_id, 30, vec![schema.clone()], 0);
    let schema_file_id = 300;
    let opts = dfs::Options::default().with_type(FileType::Schema);
    dfs.get_runtime()
        .block_on(dfs.create(schema_file_id, schema_file_data.into(), opts))
        .unwrap();
    let status_addr = cluster.status_addr(node_id);
    let kvengine = cluster.get_kvengine(node_id);
    let all_ids_vers = kvengine.get_all_shard_id_vers();

    must_wait(
        || {
            dfs.get_runtime().block_on(send_schema_file_request(
                &status_addr,
                keyspace_id,
                schema_file_id,
            ));
            for &id_ver in &all_ids_vers {
                let shard = kvengine.get_shard(id_ver.id).unwrap();
                if shard.get_schema_file().is_some() {
                    return true;
                }
            }
            false
        },
        10,
        || "failed to wait schema file".to_string(),
    );

    let mut client = cluster.new_client();
    let encoder = TiDbTableEncoder::<i64>::new(keyspace_id, table_id, [2]);
    let filler = "x".repeat(4096);

    let query_for = |term: &str| {
        make_unscored_query(&PlainFtsQueryInfo {
            query: term.to_string(),
            ..Default::default()
        })
    };

    let mut put_docs = |base: i64, label: &str, count: usize| {
        client.put_kv(
            0..count,
            |i| encoder.key(base + i as i64),
            |_| encoder.value([SV::from(format!("{} {}", label, filler))]),
        );
    };

    let flush_all = |cluster: &mut ServerCluster| {
        for region_id in all_ids_vers.iter().map(|id_ver| id_ver.id) {
            cluster.flush_memtable(region_id).unwrap();
        }
    };

    put_docs(0, "promote", 16);
    flush_all(&mut cluster);

    let l2_ids_first = wait_for_l2_files(&kvengine, 1, 120);
    assert_eq!(
        l2_ids_first.len(),
        1,
        "expected a single L2 file after promotion"
    );
    // Validate promoted data is searchable in L2
    let promote_hits = dfs
        .get_runtime()
        .block_on(search_dedicated_file(
            &dfs,
            l2_ids_first[0],
            &query_for("promote"),
        ))
        .expect("search promoted L2 file");
    assert_eq!(promote_hits.len(), 16, "expected 16 promoted docs in L2");

    let [_, l1_ids_after_first, _] = collect_fts_files(&kvengine);
    assert!(
        l1_ids_after_first.is_empty(),
        "no L1 files expected after promotion"
    );

    put_docs(10_000, "followup", 8);
    flush_all(&mut cluster);

    let l2_ids_second = wait_for_l2_files(&kvengine, l2_ids_first.len() + 1, 120);
    assert!(
        l2_ids_second.len() >= 2,
        "expected at least two L2 files after follow-up compaction"
    );
    for id in &l2_ids_first {
        assert!(
            l2_ids_second.contains(id),
            "original L2 file should be retained"
        );
    }

    // Validate both old and new data are searchable across L2 files
    let search_all = |term: &str| -> Vec<u32> {
        let mut ids = Vec::new();
        for file_id in &l2_ids_second {
            if let Ok(mut hits) =
                dfs.get_runtime()
                    .block_on(search_dedicated_file(&dfs, *file_id, &query_for(term)))
            {
                ids.append(&mut hits);
            }
        }
        ids.sort_unstable();
        ids
    };

    let promote_all = search_all("promote");
    assert_eq!(
        promote_all.len(),
        16,
        "promote docs should remain available in L2"
    );

    let followup_all = search_all("followup");
    assert_eq!(followup_all.len(), 8, "followup docs should be in L2 only");

    let [_, l1_ids_final, _] = collect_fts_files(&kvengine);
    assert!(
        l1_ids_final.is_empty(),
        "L1 should remain empty; all data stays in L2"
    );
}

// /// Search all FTS packed files belonging to the shard and return matching
// doc /// IDs.
// fn search_shard_doc_ids(
//     dfs: &Arc<dyn Dfs>,
//     shard: &kvengine::Shard,
//     table_id: i64,
//     index_id: i64,
//     term: &str,
// ) -> Vec<u32> {
//     let query = make_unscored_query(&PlainFtsQueryInfo {
//         query: term.to_string(),
//         ..Default::default()
//     });
//     let [l0_ids, l1_ids, l2_ids] = shard.export_fts_level_file_ids();
//     let mut doc_ids = Vec::new();
//     for file_id in l0_ids.into_iter().chain(l1_ids.into_iter()) {
//         if let Some(mut ids) = dfs
//             .get_runtime()
//             .block_on(search_packed_file(dfs, file_id, table_id, index_id,
// &query))             .expect("search packed file")
//         {
//             doc_ids.append(&mut ids);
//         }
//     }
//     doc_ids.sort_unstable();
//     doc_ids.dedup();
//     doc_ids
// }

// #[test]
// fn test_fts_initial_flush_missing_after_split() {
//     test_util::init_log_for_test();
//     let node_id = alloc_node_id();
//     let dfs_setup =
//         panic::catch_unwind(||
// prepare_dfs("test_fts_initial_flush_missing_after_split"));     if dfs_setup.
// is_err() {         eprintln!(
//             "skip test_fts_initial_flush_missing_after_split: OSS server
// cannot start in this environment"         );
//         return;
//     }
//     let (_temp_dir, _oss, dfs_config) = dfs_setup.unwrap();
//     let mut cluster = ServerCluster::new(vec![node_id], |_, conf| {
//         conf.kvengine.build_columnar = true;
//         conf.kvengine.read_columnar = true;
//         conf.dfs = dfs_config.clone();
//     });

//     let dfs = cluster.get_dfs().unwrap();
//     let (keyspace_id, table_ids) = dfs
//         .get_runtime()
//         .block_on(create_keyspace_and_split_tables(&mut cluster));
//     let table_id = table_ids[0];
//     let index_id = 13;
//     let schema = SchemaBuilder::<i64>::new(table_id)
//         .column(2, FieldTypeTp::String)
//         .fts_index(FullTextIndexDef {
//             index_id,
//             col_id: 2,
//             parser_type: "STANDARD_V1".to_string(),
//             ..Default::default()
//         })
//         .schema();
//     let schema_file_data = build_schema_file(keyspace_id, 30,
// vec![schema.clone()], 0);     let schema_file_id = 300;
//     let opts = dfs::Options::default().with_type(FileType::Schema);
//     dfs.get_runtime()
//         .block_on(dfs.create(schema_file_id, schema_file_data.into(), opts))
//         .unwrap();
//     let status_addr = cluster.status_addr(node_id);
//     let kvengine = cluster.get_kvengine(node_id);

//     must_wait(
//         || {
//             dfs.get_runtime().block_on(send_schema_file_request(
//                 &status_addr,
//                 keyspace_id,
//                 schema_file_id,
//             ));
//             let all_ids_vers = kvengine.get_all_shard_id_vers();
//             for id_ver in all_ids_vers {
//                 if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id,
// id_ver.ver) {                     if shard.get_schema_file().is_some() {
//                         return true;
//                     }
//                 }
//             }
//             false
//         },
//         10,
//         || "failed to wait schema file".to_string(),
//     );

//     let mut client = cluster.new_client();
//     let encoder = TiDbTableEncoder::<i64>::new(keyspace_id, table_id, [2]);

//     let docs = [
//         (10, "alpha apple"),
//         (25, "split-target plum"),
//         (40, "omega orange"),
//     ];

//     for &(row_id, value) in &docs {
//         client.put_kv(
//             0..1,
//             |_| encoder.key(row_id),
//             |_| encoder.value([SV::from(value)]),
//         );
//     }

//     let all_ids_vers = kvengine.get_all_shard_id_vers();
//     for region_id in all_ids_vers.iter().map(|id_ver| id_ver.id) {
//         cluster.flush_memtable(region_id).unwrap();
//     }

//     let [pre_l0_files, pre_l1_files, pre_l2_files] =
// wait_for_fts_files(&kvengine);     assert!(
//         !pre_l0_files.is_empty() || !pre_l1_files.is_empty(),
//         "expected at least one FTS file before split"
//     );

//     let split_row = 25;
//     let split_key = encoder.key(split_row);
//     let target_region = client.get_region_by_key(&split_key);
//     assert!(
//         split_key.as_slice() > target_region.raw_start()
//             && split_key.as_slice() < target_region.raw_end(),
//         "split key must lie strictly inside region range; start={:?},
// end={:?}",         target_region.raw_start(),
//         target_region.raw_end()
//     );
//     let parent_region_id = client.get_region_id(&split_key);
//     let parent_id_ver = kvengine
//         .get_all_shard_id_vers()
//         .into_iter()
//         .find(|iv| iv.id == parent_region_id)
//         .expect("parent region not found");
//     let parent_shard = kvengine
//         .get_shard_with_ver(parent_id_ver.id, parent_id_ver.ver)
//         .unwrap();

//     let parent_hits_before =
//         search_shard_doc_ids(&dfs, &parent_shard, table_id, index_id,
// "split-target");     assert!(
//         !parent_hits_before.is_empty(),
//         "expected parent region to have FTS hits before split"
//     );

//     let scan_start = target_region.raw_start().to_vec();
//     let scan_end = target_region.raw_end().to_vec();
//     let original_region_ids: HashSet<u64> = client
//         .scan_regions(&scan_start, &scan_end)
//         .expect("scan regions before split")
//         .into_iter()
//         .map(|r| r.id)
//         .collect();

//     let pd_client = cluster.get_pd_client();
//     let regions_before = pd_client.get_regions_number();
//     client
//         .try_split_by_pd(&split_key, 60)
//         .expect("PD split request failed");
//     cluster.wait_pd_region_count(regions_before + 1);

//     let new_region_id = {
//         let mut new_id = parent_region_id;
//         must_wait(
//             || match client.scan_regions(&scan_start, &scan_end) {
//                 Ok(regions) => {
//                     if let Some(new_region) = regions
//                         .into_iter()
//                         .find(|r| !original_region_ids.contains(&r.id))
//                     {
//                         new_id = new_region.id;
//                         true
//                     } else {
//                         false
//                     }
//                 }
//                 Err(_) => false,
//             },
//             30,
//             || format!("split did not create new region (still {parent_region_id})"),
//         );
//         new_id
//     };

//     let new_id_ver = {
//         let mut found = None;
//         must_wait(
//             || {
//                 found = kvengine
//                     .get_all_shard_id_vers()
//                     .into_iter()
//                     .find(|iv| iv.id == new_region_id);
//                 found.is_some()
//             },
//             30,
//             || format!("new region {new_region_id} not registered in kvengine"),
//         );
//         found.unwrap()
//     };

//     crate::info!("Test: Waiting for new region {new_id_ver} initial flush");

//     must_wait(
//         || {
//             kvengine
//                 .get_shard_with_ver(new_id_ver.id, new_id_ver.ver)
//                 .map(|shard| shard.get_initial_flushed())
//                 .unwrap_or(false)
//         },
//         30,
//         || format!("new shard {new_region_id} initial flush never finished"),
//     );

//     let new_shard = kvengine
//         .get_shard_with_ver(new_id_ver.id, new_id_ver.ver)
//         .expect("new shard not available");

//     let [new_l0_ids, new_l1_ids, new_l2_ids] =
// new_shard.export_fts_level_file_ids();     assert!(
//         !new_l0_ids.is_empty() || !new_l1_ids.is_empty(),
//         "new shard should have FTS files, got l0={:?}, l1={:?}",
//         new_l0_ids,
//         new_l1_ids
//     );

//     let new_hits = search_shard_doc_ids(&dfs, &new_shard, table_id, index_id,
// "split-target");     assert!(
//         !new_hits.is_empty(),
//         "new region should preserve searchable FTS data, got {:?}",
//         new_hits
//     );
// }
