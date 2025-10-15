// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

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
            EPackedFileLp, PackedFile,
        },
        schema_file::build_schema_file,
    },
};
use kvenginepb::fts::FullTextIndexDef;
use test_cloud_server::{must_wait, oss::prepare_dfs, ServerCluster};
use tidb_query_datatype::{codec::data_type::ScalarValue as SV, FieldTypeTp};

use crate::{
    alloc_node_id,
    columnar::{create_keyspace_and_split_tables, send_schema_file_request},
};

fn wait_for_fts_files(kvengine: &kvengine::Engine) -> Vec<u64> {
    must_wait(
        || {
            let all_id_vers = kvengine.get_all_shard_id_vers();
            for id_ver in all_id_vers {
                if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
                    let fts_files = shard.get_all_fts_files();
                    if !fts_files.is_empty() {
                        return true;
                    }
                }
            }
            false
        },
        30,
        || "failed to build FTS files".to_string(),
    );

    let all_id_vers = kvengine.get_all_shard_id_vers();
    let mut all_fts_files = Vec::new();
    for id_ver in all_id_vers {
        if let Ok(shard) = kvengine.get_shard_with_ver(id_ver.id, id_ver.ver) {
            let fts_files = shard.get_all_fts_files();
            all_fts_files.extend(fts_files);
        }
    }

    all_fts_files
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
    if lp.n_keys() == 0 {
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
    let all_fts_files = wait_for_fts_files(&kvengine);
    assert_eq!(all_fts_files.len(), 1);

    let file_id = all_fts_files[0];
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
