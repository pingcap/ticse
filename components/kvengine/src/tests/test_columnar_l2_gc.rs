// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{
    collections::{BTreeMap, HashMap},
    convert::TryInto,
    sync::{Arc, atomic::Ordering},
};

use bytes::Bytes;
use futures::executor::block_on;
use http::StatusCode;
use kvenginepb as pb;
use tidb_query_datatype::{
    FieldTypeFlag, FieldTypeTp,
    codec::{
        Datum, datum,
        table::{encode_common_handle_row_key, encode_row_key},
    },
    expr::EvalContext,
};
use tipb::ColumnInfo;
use txn_types::{ClusterGcStates, GcState, TimeStamp};

use crate::{
    apply::ChangeSet,
    columnar_gc::ColumnarL2GcProof,
    compaction::{
        CURRENT_COMPACTOR_VERSION, CompactionCtx, CompactionPriority, CompactionRequest,
        columnar_l2_gc_compaction_for_test, decode_remote_compaction_error, local_compact,
    },
    compactor::RemoteCompactors,
    dfs::{self, FileType},
    meta::{SchemaFileMeta, ShardMeta, should_adopt_source_schema},
    shard::ShardDataBuilder,
    table::{
        SnapVersion,
        columnar::{
            Block, ColumnarFile, ColumnarFileBuilder, ColumnarFileFooter, ColumnarLevels,
            ColumnarMetaCache, ColumnarMvccStats, ColumnarTableBuildOptions, ColumnarTableBuilder,
            PROP_KEY_MVCC_STATS,
            tests::{i_to_common_handle, new_schema},
        },
        file::{File, InMemFile},
        schema_file::{Schema, SchemaBuf, SchemaFile, build_schema_file},
        sstable::parse_prop_data,
    },
    tests::{
        DEF_BLOCK_SIZE, keyspace_prefix, new_test_engine_opt_with_custom_options,
        prepare_table_region, try_wait, write_data,
    },
    *,
};

#[derive(Clone, Debug)]
struct RowSpec {
    handle: i64,
    version: u64,
    deleted: bool,
    val: String,
    extra_col: Option<i64>,
}

fn new_schema_with_optional_third_col(
    table_id: i64,
    common_handle: bool,
    include_third_col: bool,
) -> Schema {
    let base = new_schema(table_id, common_handle);
    if !include_third_col {
        return base;
    }
    let mut columns = base.columns.clone();
    let mut col3 = ColumnInfo::new();
    col3.set_column_id(3);
    col3.set_tp(FieldTypeTp::LongLong as i32);
    col3.set_flag(FieldTypeFlag::NOT_NULL.bits() as i32);
    columns.push(col3);
    let max_col_id = columns.iter().map(|c| c.get_column_id()).max().unwrap_or(0);
    let buf = SchemaBuf::new(
        table_id,
        base.handle_column.clone(),
        base.version_column.clone(),
        columns,
        vec![],
        max_col_id,
        vec![],
        vec![],
        Default::default(),
        None,
    );
    Schema::new(buf)
}

fn build_columnar_file_from_rows(
    file_id: u64,
    level: u32,
    snap_version: Option<SnapVersion>,
    opts: ColumnarTableBuildOptions,
    tables: &[(&Schema, &[RowSpec])],
) -> (Arc<InMemFile>, ColumnarFile) {
    let mut file_builder = ColumnarFileBuilder::new(file_id, snap_version, None);
    for &(schema, rows) in tables {
        let mut sorted = rows.to_vec();
        if schema.is_common_handle() {
            sorted.sort_by(|a, b| {
                i_to_common_handle(a.handle as i32)
                    .cmp(&i_to_common_handle(b.handle as i32))
                    .then_with(|| b.version.cmp(&a.version))
            });
        } else {
            sorted.sort_by(|a, b| {
                a.handle
                    .cmp(&b.handle)
                    .then_with(|| b.version.cmp(&a.version))
            });
        }
        let mut block = Block::new(schema);
        for row in &sorted {
            if schema.is_common_handle() {
                block
                    .handles
                    .push_value(&i_to_common_handle(row.handle as i32));
            } else {
                block.handles.push_value(&row.handle.to_le_bytes());
            }
            block.versions.push_version(row.version, row.deleted);
            block.columns[0].push_value(&row.handle.to_le_bytes());
            block.columns[1].push_value(row.val.as_bytes());
            if block.columns.len() > 2 {
                block.columns[2].push_value(&row.extra_col.unwrap_or(0).to_le_bytes());
            }
        }
        let mut tbl_builder = ColumnarTableBuilder::new(schema.clone(), opts, None, file_id, level);
        let mut offset = 0;
        while offset < block.length() {
            offset = tbl_builder.append_block(&block, offset);
        }
        file_builder.add_table(tbl_builder);
    }
    let (data, _) = file_builder.build();
    let raw = Arc::new(InMemFile::new(file_id, Bytes::from(data)));
    let col_file = ColumnarFile::open(raw.clone(), None, ColumnarMetaCache::default()).unwrap();
    (raw, col_file)
}

/// Removes `PROP_KEY_MVCC_STATS` from a built columnar file so we can test
/// legacy-file compatibility without hand-assembling the binary format.
fn strip_mvcc_stats_property(raw: &InMemFile) -> Arc<InMemFile> {
    let bytes = raw.read(0, raw.size() as usize).unwrap();
    let footer_len = ColumnarFileFooter::compute_size();
    let footer_offset = bytes.len() - footer_len;
    let mut footer = ColumnarFileFooter::parse(&bytes[footer_offset..]).unwrap();
    let table_offsets_len = (footer.number_tables as usize) * 16;
    let table_offsets_offset = footer_offset - table_offsets_len;
    let prop_offset = table_offsets_offset - footer.properties_size as usize;

    let mut new_props = Vec::new();
    let mut remain = &bytes[prop_offset..table_offsets_offset];
    while !remain.is_empty() {
        let (k, v, next) = parse_prop_data(remain).unwrap();
        if k != PROP_KEY_MVCC_STATS {
            crate::table::add_property(&mut new_props, k, v);
        }
        remain = next;
    }

    let mut out = Vec::with_capacity(bytes.len());
    out.extend_from_slice(&bytes[..prop_offset]);
    out.extend_from_slice(&new_props);
    out.extend_from_slice(&bytes[table_offsets_offset..footer_offset]);
    footer.properties_size = new_props.len() as u32;
    footer.write_to(&mut out);
    Arc::new(InMemFile::new(raw.id(), Bytes::from(out)))
}

fn persist_dfs_file(engine: &Engine, raw: &InMemFile, file_type: FileType) {
    let data = raw.read(0, raw.size() as usize).unwrap();
    engine
        .fs
        .get_runtime()
        .block_on(
            engine
                .fs
                .create(raw.id(), data, dfs::Options::default().with_type(file_type)),
        )
        .unwrap();
}

fn set_keyspace_safe_point(engine: &Engine, keyspace_id: u32, safe_point: u64) {
    let mut gc_state = GcState::default(keyspace_id);
    gc_state.txn_safe_point = TimeStamp::new(safe_point);
    gc_state.gc_safe_point = TimeStamp::new(safe_point);
    gc_state.is_keyspace_level_gc = true;
    let mut map = HashMap::default();
    map.insert(keyspace_id, gc_state);
    engine.update_cluster_gc_states_cache(ClusterGcStates::new(
        map,
        tikv_util::time::Instant::now_coarse(),
    ));
}

fn split_shard_at(engine: &Engine, shard_id: u64, split_key: Vec<u8>, right_id: u64) {
    let parent = engine.get_shard(shard_id).unwrap();
    let seq = parent.get_meta_sequence() + 1;
    let mut cs = new_change_set(shard_id, parent.ver);
    cs.set_sequence(seq);
    let split = cs.mut_split();
    split.mut_keys().push(split_key);
    let mut left_prop = pb::Properties::new();
    left_prop.set_shard_id(shard_id);
    let mut right_prop = pb::Properties::new();
    right_prop.set_shard_id(right_id);
    split.mut_new_shards().push(left_prop);
    split.mut_new_shards().push(right_prop);
    engine.split(cs, seq, &[]).unwrap();
}

fn read_columnar_rows(
    shard: &Shard,
    schema: &Schema,
    read_ts: u64,
) -> BTreeMap<i64, (String, Option<i64>)> {
    let snap = shard.new_snap_access();
    let mut reader = snap
        .new_columnar_mvcc_reader_without_pack_clean_read(
            schema.table_id,
            &schema.columns,
            None,
            read_ts,
            None,
        )
        .unwrap()
        .unwrap();
    if schema.is_common_handle() {
        block_on(reader.set_handle_range(&[], &[0xff; 16])).unwrap();
    } else {
        block_on(reader.set_int_handle_range(i64::MIN, None)).unwrap();
    }
    let block = block_on(reader.read_all());
    let mut res = BTreeMap::new();
    for i in 0..block.length() {
        let h = i64::from_le_bytes(block.columns[0].get_not_null_value(i).try_into().unwrap());
        let v = String::from_utf8(block.columns[1].get_not_null_value(i).to_vec()).unwrap();
        let extra = if block.columns.len() > 2 {
            Some(i64::from_le_bytes(
                block.columns[2].get_not_null_value(i).try_into().unwrap(),
            ))
        } else {
            None
        };
        res.insert(h, (v, extra));
    }
    res
}

fn write_rows_to_row_store(
    shard_id: u64,
    keyspace_id: u32,
    schema: &Schema,
    rows: &[RowSpec],
    apply_tx: &tikv_util::mpsc::Sender<crate::test_engine::ApplyTask>,
) {
    // Group versions in ascending commit_ts order and switch memtables between
    // version layers so earlier puts live in an older table before a later
    // delete arrives (matching `contains_in_older_table` tombstone retention).
    let mut by_ver: BTreeMap<u64, Vec<&RowSpec>> = BTreeMap::new();
    for row in rows {
        by_ver.entry(row.version).or_default().push(row);
    }
    for (ver, batch_rows) in by_ver {
        let mut wb = WriteBatch::new(shard_id);
        for row in batch_rows {
            let row_key = if schema.is_common_handle() {
                encode_common_handle_row_key(
                    schema.table_id,
                    &i_to_common_handle(row.handle as i32),
                )
            } else {
                encode_row_key(schema.table_id, row.handle)
            };
            let key = [keyspace_prefix(keyspace_id), row_key].concat();
            if row.deleted {
                wb.delete(WRITE_CF, &key, ver);
            } else {
                let value = datum::encode_value(
                    &mut EvalContext::default(),
                    &[
                        Datum::I64(1),
                        Datum::I64(row.handle),
                        Datum::I64(2),
                        Datum::Bytes(row.val.as_bytes().to_vec()),
                    ],
                )
                .unwrap();
                wb.put(WRITE_CF, &key, &value, 0, &[], ver);
            }
        }
        wb.set_switch_mem_table();
        write_data(wb, apply_tx);
    }
}

fn prepare_table_range_region(
    engine: &crate::test_engine::TestEngine,
    apply_tx: &tikv_util::mpsc::Sender<crate::test_engine::ApplyTask>,
    keyspace_id: u32,
    start_table_id: i64,
    end_table_id: i64,
) -> u64 {
    let ks_prefix = keyspace_prefix(keyspace_id);
    let mut start_prefix = ks_prefix.clone();
    start_prefix.extend_from_slice(b"t");
    start_prefix.extend_from_slice(
        &codec::convert::encode_i64_to_comparable_u64(start_table_id).to_be_bytes(),
    );
    let mut end_prefix = ks_prefix;
    end_prefix.extend_from_slice(b"t");
    end_prefix.extend_from_slice(
        &codec::convert::encode_i64_to_comparable_u64(end_table_id).to_be_bytes(),
    );
    let split_keys = vec![
        keyspace_prefix(keyspace_id),
        start_prefix,
        end_prefix,
        keyspace_prefix(keyspace_id + 1),
    ];
    let mut splitter =
        crate::test_engine::Splitter::new(split_keys, IdVer::new(1, 1), 1, apply_tx.clone());
    let handle = std::thread::spawn(move || splitter.run());
    assert!(try_wait(|| engine.shards.len() == 5, 2), "split failed");
    handle.join().unwrap();
    4
}

fn pseudo_random_ascii(seed: u64, len: usize) -> String {
    let mut state = seed
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    let mut bytes = Vec::with_capacity(len);
    for _ in 0..len {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let ch = b'!' + ((state >> 33) % 90) as u8;
        bytes.push(ch);
    }
    String::from_utf8(bytes).unwrap()
}

fn read_row_store_rows(
    shard: &Shard,
    keyspace_id: u32,
    schema: &Schema,
    handles: &[i64],
    read_ts: u64,
) -> BTreeMap<i64, String> {
    let snap = shard.new_snap_access();
    let mut res = BTreeMap::new();
    for &h in handles {
        let row_key = if schema.is_common_handle() {
            encode_common_handle_row_key(schema.table_id, &i_to_common_handle(h as i32))
        } else {
            encode_row_key(schema.table_id, h)
        };
        let outer_key = [keyspace_prefix(keyspace_id), row_key].concat();
        let item = snap.get(WRITE_CF, &outer_key, read_ts).unwrap();
        if !item.is_empty() && !item.is_deleted() {
            let mut datums = datum::decode(&mut item.get_value()).unwrap();
            assert_eq!(datums.len(), 4);
            let bytes = match datums.pop().unwrap() {
                Datum::Bytes(b) => b,
                other => panic!("unexpected datum: {:?}", other),
            };
            let s = String::from_utf8(bytes).unwrap();
            res.insert(h, s);
        }
    }
    res
}

fn wait_idle(engine: &Engine, shard: &Shard) -> bool {
    try_wait(
        || {
            engine.is_shard_compacting(shard.id) == Some(false)
                && shard.get_compaction_priority().is_none()
        },
        15,
    )
}

#[rstest::rstest]
#[case(false)]
#[case(true)]
fn test_columnar_mvcc_stats_exact_counts_and_legacy_skip(#[case] common_handle: bool) {
    ::test_util::init_log_for_test();
    let keyspace_id = 1;
    let table1 = 41;
    let table2 = 42;
    let (engine, apply_tx) =
        new_test_engine_opt_with_custom_options(true, DEF_BLOCK_SIZE, "", |opts| {
            opts.set_build_columnar(true);
            opts.set_enable_columnar_gc(true);
            opts.set_columnar_gc_min_interval_ns(0);
            opts.set_columnar_gc_shard_cooldown_ns(0);
        });
    let alloc = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_range_region(&engine, &apply_tx, keyspace_id, table1, table2 + 1);
    let shard = engine.get_shard(shard_id).unwrap();

    let schema1 = new_schema(table1, common_handle);
    let schema2 = new_schema(table2, common_handle);

    // Table 1:
    // - handle 1: PUT@300, DELETE@200 (old delete!), PUT@100 -> total=3, old=2,
    //   latest_del=0
    // - handle 2: DELETE@250, PUT@100 -> total=2, old=1, latest_del=1
    // - handle 3: PUT@150 -> total=1, old=0, latest_del=0
    // Table 2:
    // - handle 1 (same handle value as table 1, must NOT collide): DELETE@120 ->
    //   total=1, old=0, latest_del=1
    // Combined: total=7, old=3, latest_del=2
    let rows1 = vec![
        RowSpec {
            handle: 1,
            version: 300,
            deleted: false,
            val: "v3".into(),
            extra_col: None,
        },
        RowSpec {
            handle: 1,
            version: 200,
            deleted: true,
            val: "".into(),
            extra_col: None,
        },
        RowSpec {
            handle: 1,
            version: 100,
            deleted: false,
            val: "v1".into(),
            extra_col: None,
        },
        RowSpec {
            handle: 2,
            version: 250,
            deleted: true,
            val: "".into(),
            extra_col: None,
        },
        RowSpec {
            handle: 2,
            version: 100,
            deleted: false,
            val: "v2".into(),
            extra_col: None,
        },
        RowSpec {
            handle: 3,
            version: 150,
            deleted: false,
            val: "live".into(),
            extra_col: None,
        },
    ];
    let rows2 = vec![RowSpec {
        handle: 1,
        version: 120,
        deleted: true,
        val: "".into(),
        extra_col: None,
    }];
    let build_opts = ColumnarTableBuildOptions {
        pack_max_row_count: 2,
        ..Default::default()
    };
    let (raw, col_file) = build_columnar_file_from_rows(
        alloc(),
        2,
        None,
        build_opts,
        &[(&schema1, &rows1), (&schema2, &rows2)],
    );
    assert_eq!(
        col_file.mvcc_stats(),
        Some(ColumnarMvccStats {
            total_rows: 7,
            old_version_rows: 3,
            latest_delete_rows: 2,
        })
    );
    assert_eq!(col_file.get_max_version(), 300);

    // Strip the property to simulate a legacy file written before this feature.
    let legacy_raw = strip_mvcc_stats_property(&raw);
    let legacy_file = ColumnarFile::open(legacy_raw, None, ColumnarMetaCache::default()).unwrap();
    assert_eq!(legacy_file.mvcc_stats(), None);

    // Install legacy file in L2 and confirm automatic GC conservatively skips it.
    let schema_raw = Arc::new(InMemFile::new(
        alloc(),
        Bytes::from(build_schema_file(
            keyspace_id,
            10,
            vec![schema1.clone(), schema2.clone()],
            0,
        )),
    ));
    let schema_file = SchemaFile::open(schema_raw).unwrap();
    let mut col_levels = ColumnarLevels::new();
    col_levels.l2_snap_version = SnapVersion::from(10);
    col_levels.add_file(2, legacy_file);
    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_schema(10, 0, Some(schema_file));
    builder.set_columnar_table_ids(vec![table1, table2]);
    builder.set_columnar_levels(col_levels);
    shard.set_data(builder.build());
    shard.initial_flushed.store(true, Ordering::SeqCst);

    assert!(shard.find_columnar_l2_gc_candidate(500).is_none());
}

#[rstest::rstest]
#[case(false)]
#[case(true)]
fn test_columnar_l2_handle_boundary_split_protection(#[case] common_handle: bool) {
    ::test_util::init_log_for_test();
    let keyspace_id = 1;
    let table_id = 50;
    let (engine, apply_tx) =
        new_test_engine_opt_with_custom_options(true, DEF_BLOCK_SIZE, "", |opts| {
            opts.set_build_columnar(true);
            opts.set_enable_columnar_gc(true);
        });
    let alloc = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();
    let schema = new_schema(table_id, common_handle);

    // Build an L2 file where handle 2 has 12 versions (all > safe_ts so all are
    // retained!) spanning multiple small packs with incompressible payloads so
    // compressed size exceeds `max_columnar_table_size` and file rotation
    // happens right around handle 2.
    let mut rows = Vec::new();
    for h in 1..=5 {
        let versions = if h == 2 { 12 } else { 4 };
        for v in 0..versions {
            let payload = pseudo_random_ascii((h as u64) * 1000 + v as u64, 512);
            rows.push(RowSpec {
                handle: h,
                version: 500 + v as u64 * 10,
                deleted: false,
                val: payload,
                extra_col: None,
            });
        }
    }
    let build_opts = ColumnarTableBuildOptions {
        pack_max_row_count: 3,
        max_columnar_table_size: 1024,
        ..Default::default()
    };
    let (raw_l2, _) =
        build_columnar_file_from_rows(alloc(), 2, None, build_opts, &[(&schema, &rows)]);
    persist_dfs_file(&engine, &raw_l2, FileType::Columnar);

    let schema_raw = Arc::new(InMemFile::new(
        alloc(),
        Bytes::from(build_schema_file(keyspace_id, 10, vec![schema.clone()], 0)),
    ));
    persist_dfs_file(&engine, &schema_raw, FileType::Schema);

    let req = CompactionRequest {
        engine_id: engine.get_engine_id(),
        shard_id: shard.id,
        shard_ver: shard.ver,
        outer_start: shard.outer_start.to_vec(),
        outer_end: shard.outer_end.to_vec(),
        inner_key_off: shard.get_data().inner_key_off,
        file_ids: engine.id_allocator.alloc_id(16).unwrap(),
        compactor_version: CURRENT_COMPACTOR_VERSION,
        gc_safe_point: 100, // Keep all versions (> 100) so multi-version handle 2 survives!
        input_size: raw_l2.size(),
        compaction_tp: columnar_l2_gc_compaction_for_test(
            100,
            SnapVersion::from(20),
            vec![(2, raw_l2.id())],
            schema_raw.id(),
            vec![table_id],
            build_opts,
        ),
        ..Default::default()
    };
    let ctx = CompactionCtx {
        req: Arc::new(req),
        dfs: engine.fs.clone(),
        compression_lvl: 0,
        checksum_type: crate::table::ChecksumType::Crc32,
        id_allocator: engine.id_allocator.clone(),
        encryption_key: None,
        local_dirs: vec![],
        for_restore: false,
        columnar_meta_cache: ColumnarMetaCache::default(),
        streamed_inputs: None,
        max_inflight_upload_size: 64 << 20,
    };
    let cs = engine
        .fs
        .get_runtime()
        .block_on(local_compact(&ctx))
        .unwrap();
    let creates = cs
        .get_columnar_compaction()
        .get_columnar_change()
        .get_columnar_creates();
    assert!(
        creates.len() >= 2,
        "expected multiple L2 output files, got {}",
        creates.len()
    );
    assert!(
        !cs.get_columnar_compaction()
            .get_is_manual_major_compaction()
    );

    // Open all output files and verify strictly non-overlapping key bounds!
    let mut out_files = Vec::new();
    for c in creates {
        let data = engine
            .fs
            .get_runtime()
            .block_on(engine.fs.read_file(
                c.get_id(),
                dfs::Options::default().with_type(FileType::Columnar),
            ))
            .unwrap();
        let f = ColumnarFile::open(
            Arc::new(InMemFile::new(c.get_id(), data)),
            None,
            ColumnarMetaCache::default(),
        )
        .unwrap();
        out_files.push(f);
    }
    out_files.sort_by(|a, b| a.get_smallest().cmp(&b.get_smallest()));
    for pair in out_files.windows(2) {
        assert!(
            pair[0].get_biggest() < pair[1].get_smallest(),
            "L2 output files must not split a handle across boundaries: {:?} vs {:?}",
            pair[0].get_biggest(),
            pair[1].get_smallest()
        );
    }
}

#[test]
fn test_columnar_l2_gc_overlapping_group_merged_atomically() {
    ::test_util::init_log_for_test();
    let keyspace_id = 1;
    let table_id = 55;
    let (engine, apply_tx) =
        new_test_engine_opt_with_custom_options(true, DEF_BLOCK_SIZE, "", |opts| {
            opts.set_build_columnar(true);
            opts.set_enable_columnar_gc(true);
            opts.set_columnar_gc_ratio(0.3);
            opts.set_columnar_gc_min_interval_ns(0);
            opts.set_columnar_gc_shard_cooldown_ns(0);
        });
    let alloc = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();
    let schema = new_schema(table_id, false);
    let schema_raw = Arc::new(InMemFile::new(
        alloc(),
        Bytes::from(build_schema_file(keyspace_id, 10, vec![schema.clone()], 0)),
    ));
    persist_dfs_file(&engine, &schema_raw, FileType::Schema);
    let schema_file = SchemaFile::open(schema_raw).unwrap();

    // Two legacy overlapping L2 files sharing boundary handle 5:
    // File A: handle 1 (PUT@100), handle 5 (DELETE@200) -> 50% reclaimable
    // File B: handle 5 (PUT@100), handle 6 (DELETE@180), handle 7 (PUT@100) -> 33%
    // reclaimable Note: if File A were compacted alone, DELETE@200 would vanish
    // and File B's PUT@100 would resurrect handle 5! They MUST be grouped and
    // merged via ColumnarMergeReader so handle 5 stays deleted.
    let (raw_a, col_a) = build_columnar_file_from_rows(
        alloc(),
        2,
        None,
        ColumnarTableBuildOptions::default(),
        &[(
            &schema,
            &[
                RowSpec {
                    handle: 1,
                    version: 100,
                    deleted: false,
                    val: "h1".into(),
                    extra_col: None,
                },
                RowSpec {
                    handle: 5,
                    version: 200,
                    deleted: true,
                    val: "".into(),
                    extra_col: None,
                },
            ],
        )],
    );
    let (raw_b, col_b) = build_columnar_file_from_rows(
        alloc(),
        2,
        None,
        ColumnarTableBuildOptions::default(),
        &[(
            &schema,
            &[
                RowSpec {
                    handle: 5,
                    version: 100,
                    deleted: false,
                    val: "old_h5".into(),
                    extra_col: None,
                },
                RowSpec {
                    handle: 6,
                    version: 180,
                    deleted: true,
                    val: "".into(),
                    extra_col: None,
                },
                RowSpec {
                    handle: 7,
                    version: 100,
                    deleted: false,
                    val: "h7".into(),
                    extra_col: None,
                },
            ],
        )],
    );
    persist_dfs_file(&engine, &raw_a, FileType::Columnar);
    persist_dfs_file(&engine, &raw_b, FileType::Columnar);

    let mut col_levels = ColumnarLevels::new();
    col_levels.l2_snap_version = SnapVersion::from(30);
    col_levels.add_file(2, col_a.clone());
    col_levels.add_file(2, col_b.clone());
    col_levels.sort();
    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_schema(10, 0, Some(schema_file));
    builder.set_columnar_table_ids(vec![table_id]);
    builder.set_columnar_levels(col_levels);
    shard.set_data(builder.build());
    shard.initial_flushed.store(true, Ordering::SeqCst);

    set_keyspace_safe_point(&engine, keyspace_id, 250);
    let candidate = shard.find_columnar_l2_gc_candidate(250).unwrap();
    let mut selected = candidate.file_ids.clone();
    selected.sort_unstable();
    let mut expected = vec![col_a.id(), col_b.id()];
    expected.sort_unstable();
    assert_eq!(
        selected, expected,
        "overlapping L2 files must be grouped together"
    );

    assert!(engine.try_schedule_columnar_l2_gc(&shard, 250));
    assert!(wait_idle(&engine, &shard));

    let data = shard.get_data();
    assert_eq!(data.col_levels.levels[2].files.len(), 1);
    assert_eq!(data.col_levels.l2_snap_version, SnapVersion::from(30));
    let out_stats = data.col_levels.levels[2].files[0].mvcc_stats().unwrap();
    assert_eq!(
        out_stats,
        ColumnarMvccStats {
            total_rows: 2,
            old_version_rows: 0,
            latest_delete_rows: 0,
        }
    );
    let rows = read_columnar_rows(&shard, &schema, 300);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows.get(&1).unwrap().0, "h1");
    assert!(!rows.contains_key(&5), "handle 5 must not resurrect");
    assert!(
        !rows.contains_key(&6),
        "handle 6 tombstone must be reclaimed"
    );
    assert_eq!(rows.get(&7).unwrap().0, "h7");
}

#[test]
fn test_region_merge_adopts_newer_source_schema_and_preserves_new_column() {
    ::test_util::init_log_for_test();
    // Unit-check the shared selection rule directly for all edge cases.
    assert!(should_adopt_source_schema(true, 10, 5, 0, true, 20, 10, 0));
    assert!(!should_adopt_source_schema(true, 10, 10, 0, true, 20, 5, 0));
    assert!(!should_adopt_source_schema(true, 10, 5, 0, false, 0, 10, 0));
    assert!(should_adopt_source_schema(false, 0, 10, 0, true, 20, 5, 0));
    assert!(should_adopt_source_schema(true, 10, 5, 1, true, 20, 2, 2));
    assert!(!should_adopt_source_schema(true, 20, 5, 1, true, 10, 99, 2));

    // Verify SchemaFileMeta::merge_from matches live merge behavior.
    let mut meta_target = SchemaFileMeta::default();
    meta_target.update_by_restore(10, 5, 0);
    let mut meta_source = SchemaFileMeta::default();
    meta_source.update_by_restore(20, 10, 0);
    let tag = ShardTag::new(1, IdVer::new(1, 1));
    meta_target.merge_from(&tag, &meta_source);
    assert_eq!(meta_target.file_id(), 20);
    assert_eq!(meta_target.file_ver(), 10);

    // Cleared source must NOT wipe valid target schema.
    let mut cleared_source = SchemaFileMeta::default();
    cleared_source.update_by_restore(20, 15, 0);
    cleared_source.clear(0);
    meta_target.merge_from(&tag, &cleared_source);
    assert_eq!(meta_target.file_id(), 20);
    assert_eq!(meta_target.file_ver(), 10);

    // End-to-end Engine::commit_merge: target has schema v1 (2 cols), source has
    // schema v2 (3 cols) with L2 file written under v2. After merge, live
    // ShardData must adopt v2 so L2 GC preserves column 3!
    let keyspace_id = 1;
    let table_id = 60;
    let (engine, apply_tx) =
        new_test_engine_opt_with_custom_options(true, DEF_BLOCK_SIZE, "", |opts| {
            opts.set_build_columnar(true);
            opts.set_enable_columnar_gc(true);
            opts.set_columnar_gc_min_interval_ns(0);
            opts.set_columnar_gc_shard_cooldown_ns(0);
        });
    let alloc = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let split_key = [keyspace_prefix(keyspace_id), encode_row_key(table_id, 100)].concat();
    let child_id = shard_id + 100;
    split_shard_at(&engine, shard_id, split_key, child_id);
    let target_shard = engine.get_shard(shard_id).unwrap();
    let source_shard = engine.get_shard(child_id).unwrap();
    target_shard.initial_flushed.store(true, Ordering::SeqCst);
    source_shard.initial_flushed.store(true, Ordering::SeqCst);

    let schema_v1 = new_schema_with_optional_third_col(table_id, false, false);
    let schema_v2 = new_schema_with_optional_third_col(table_id, false, true);
    let schema_v1_raw = Arc::new(InMemFile::new(
        alloc(),
        Bytes::from(build_schema_file(
            keyspace_id,
            1,
            vec![schema_v1.clone()],
            0,
        )),
    ));
    let schema_v2_raw = Arc::new(InMemFile::new(
        alloc(),
        Bytes::from(build_schema_file(
            keyspace_id,
            2,
            vec![schema_v2.clone()],
            0,
        )),
    ));
    persist_dfs_file(&engine, &schema_v1_raw, FileType::Schema);
    persist_dfs_file(&engine, &schema_v2_raw, FileType::Schema);
    let schema_v1_file = SchemaFile::open(schema_v1_raw).unwrap();
    let schema_v2_file = SchemaFile::open(schema_v2_raw.clone()).unwrap();

    // Target has older schema v1.
    {
        let mut b = ShardDataBuilder::new(target_shard.get_data());
        b.set_schema(1, 0, Some(schema_v1_file));
        b.set_columnar_table_ids(vec![table_id]);
        let mut lvls = ColumnarLevels::new();
        lvls.l2_snap_version = SnapVersion::from(10);
        b.set_columnar_levels(lvls);
        target_shard.set_data(b.build());
    }

    // Source has newer schema v2 and an L2 file containing column 3 + old versions.
    let (src_raw, src_col) = build_columnar_file_from_rows(
        alloc(),
        2,
        None,
        ColumnarTableBuildOptions::default(),
        &[(
            &schema_v2,
            &[
                RowSpec {
                    handle: 110,
                    version: 200,
                    deleted: false,
                    val: "keep".into(),
                    extra_col: Some(777),
                },
                RowSpec {
                    handle: 110,
                    version: 100,
                    deleted: false,
                    val: "old".into(),
                    extra_col: Some(111),
                },
                RowSpec {
                    handle: 111,
                    version: 150,
                    deleted: true,
                    val: "".into(),
                    extra_col: None,
                },
            ],
        )],
    );
    persist_dfs_file(&engine, &src_raw, FileType::Columnar);

    let mut source_snap = pb::Snapshot::default();
    source_snap.set_outer_start(source_shard.outer_start.to_vec());
    source_snap.set_outer_end(source_shard.outer_end.to_vec());
    source_snap.set_inner_key_off(source_shard.get_data().inner_key_off as u32);
    source_snap.set_base_version(source_shard.get_base_version());
    source_snap.set_data_sequence(source_shard.get_meta_sequence());
    source_snap.set_columnar_l2_snap_version(20);
    source_snap.set_columnar_table_ids(vec![table_id]);
    source_snap
        .mut_columnar_creates()
        .push(src_col.to_columnar_create(2));
    let mut sm = pb::SchemaMeta::default();
    sm.set_file_id(schema_v2_file.get_file_id());
    sm.set_version(2);
    sm.set_restore_version(0);
    source_snap.set_schema_meta(sm);

    let mut source_pb = pb::ChangeSet::default();
    source_pb.set_shard_id(source_shard.id);
    source_pb.set_shard_ver(source_shard.ver);
    source_pb.set_sequence(source_shard.get_meta_sequence() + 1);
    source_pb.set_snapshot(source_snap);
    let mut source_cs = ChangeSet::new(source_pb);
    source_cs.schema_file = Some(schema_v2_file);
    source_cs.col_files.insert(src_col.id(), src_col);

    engine
        .commit_merge(
            target_shard.id,
            target_shard.ver,
            &source_cs,
            target_shard.get_meta_sequence() + 1,
        )
        .unwrap();

    let merged = engine.get_shard(target_shard.id).unwrap();
    merged.initial_flushed.store(true, Ordering::SeqCst);
    merged.set_active(true);
    assert_eq!(merged.get_data().schema_version, 2);
    assert_eq!(
        merged
            .get_data()
            .schema_file
            .as_ref()
            .unwrap()
            .get_file_id(),
        schema_v2_raw.id()
    );

    // Run L2 GC on the merged shard and confirm column 3 (value 777) is preserved!
    set_keyspace_safe_point(&engine, keyspace_id, 300);
    assert!(engine.try_schedule_columnar_l2_gc(&merged, 300));
    assert!(wait_idle(&engine, &merged));
    let rows = read_columnar_rows(&merged, &schema_v2, 400);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows.get(&110), Some(&("keep".to_string(), Some(777))));
}

#[rstest::rstest]
#[case(false)]
#[case(true)]
fn test_columnar_l2_gc_stop_writes_advance_safe_point_and_parity(#[case] common_handle: bool) {
    ::test_util::init_log_for_test();
    let keyspace_id = 1;
    let table_id = 70;
    let (engine, apply_tx) =
        new_test_engine_opt_with_custom_options(true, DEF_BLOCK_SIZE, "", |opts| {
            opts.set_build_columnar(true);
            // Default must be false.
            assert!(!opts.enable_columnar_gc());
            opts.set_columnar_gc_ratio(0.3);
            opts.set_columnar_gc_min_interval_ns(0);
            opts.set_columnar_gc_shard_cooldown_ns(0);
        });
    let alloc = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();
    let schema = new_schema(table_id, common_handle);
    let schema_raw = Arc::new(InMemFile::new(
        alloc(),
        Bytes::from(build_schema_file(keyspace_id, 10, vec![schema.clone()], 0)),
    ));
    persist_dfs_file(&engine, &schema_raw, FileType::Schema);
    let schema_file = SchemaFile::open(schema_raw).unwrap();

    // L2 rows with max_version = 200 (stopped writes):
    // - h1: PUT@200, DELETE@150, PUT@100
    // - h2: PUT@200, PUT@150, PUT@100
    // - h3: DELETE@200, PUT@150, PUT@100
    // - h4: DELETE@150, PUT@100
    // - h5: PUT@120
    let l2_rows = vec![
        RowSpec {
            handle: 1,
            version: 200,
            deleted: false,
            val: "h1_200".into(),
            extra_col: None,
        },
        RowSpec {
            handle: 1,
            version: 150,
            deleted: true,
            val: "".into(),
            extra_col: None,
        },
        RowSpec {
            handle: 1,
            version: 100,
            deleted: false,
            val: "h1_100".into(),
            extra_col: None,
        },
        RowSpec {
            handle: 2,
            version: 200,
            deleted: false,
            val: "h2_200".into(),
            extra_col: None,
        },
        RowSpec {
            handle: 2,
            version: 150,
            deleted: false,
            val: "h2_150".into(),
            extra_col: None,
        },
        RowSpec {
            handle: 2,
            version: 100,
            deleted: false,
            val: "h2_100".into(),
            extra_col: None,
        },
        RowSpec {
            handle: 3,
            version: 200,
            deleted: true,
            val: "".into(),
            extra_col: None,
        },
        RowSpec {
            handle: 3,
            version: 150,
            deleted: false,
            val: "h3_150".into(),
            extra_col: None,
        },
        RowSpec {
            handle: 3,
            version: 100,
            deleted: false,
            val: "h3_100".into(),
            extra_col: None,
        },
        RowSpec {
            handle: 4,
            version: 150,
            deleted: true,
            val: "".into(),
            extra_col: None,
        },
        RowSpec {
            handle: 4,
            version: 100,
            deleted: false,
            val: "h4_100".into(),
            extra_col: None,
        },
        RowSpec {
            handle: 5,
            version: 120,
            deleted: false,
            val: "h5_120".into(),
            extra_col: None,
        },
    ];
    // Also place an untouched L0 and L1 file to prove L2 GC does not touch them.
    let l0_rows = vec![RowSpec {
        handle: 10,
        version: 400,
        deleted: false,
        val: "l0_row".into(),
        extra_col: None,
    }];
    let l1_rows = vec![RowSpec {
        handle: 11,
        version: 350,
        deleted: false,
        val: "l1_row".into(),
        extra_col: None,
    }];
    // Write ALL rows into row store for direct parity verification, then wait
    // for background flushes to settle before installing the test's columnar
    // levels so those row-store flushes do not race to create extra L0 files.
    let mut all_rows = l2_rows.clone();
    all_rows.extend(l0_rows.clone());
    all_rows.extend(l1_rows.clone());
    write_rows_to_row_store(shard_id, keyspace_id, &schema, &all_rows, &apply_tx);
    assert!(try_wait(
        || engine.get_shard_stat(shard_id).mem_table_count == 1,
        10
    ));

    let (raw_l0, col_l0) = build_columnar_file_from_rows(
        alloc(),
        0,
        Some(SnapVersion::from(60)),
        ColumnarTableBuildOptions::default(),
        &[(&schema, &l0_rows)],
    );
    let (raw_l1, col_l1) = build_columnar_file_from_rows(
        alloc(),
        1,
        Some(SnapVersion::from(50)),
        ColumnarTableBuildOptions::default(),
        &[(&schema, &l1_rows)],
    );
    let (raw_l2, col_l2) = build_columnar_file_from_rows(
        alloc(),
        2,
        None,
        ColumnarTableBuildOptions::default(),
        &[(&schema, &l2_rows)],
    );
    for raw in [&raw_l0, &raw_l1, &raw_l2] {
        persist_dfs_file(&engine, raw, FileType::Columnar);
    }

    let mut col_levels = ColumnarLevels::new();
    col_levels.l2_snap_version = SnapVersion::from(40);
    col_levels.add_file(0, col_l0.clone());
    col_levels.add_file(1, col_l1.clone());
    col_levels.add_file(2, col_l2.clone());
    col_levels.sort();
    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_schema(10, 0, Some(schema_file));
    builder.set_columnar_table_ids(vec![table_id]);
    builder.set_columnar_levels(col_levels);
    shard.set_data(builder.build());
    shard.initial_flushed.store(true, Ordering::SeqCst);

    // 1) Disabled by default: advancing safe point does nothing.
    set_keyspace_safe_point(&engine, keyspace_id, 250);
    assert!(!engine.try_schedule_columnar_l2_gc(&shard, 250));

    // 2) Enable switch, but safe point < max_version (199 < 200): must not trigger.
    engine.opts.set_enable_columnar_gc(true);
    set_keyspace_safe_point(&engine, keyspace_id, 199);
    assert!(!engine.try_schedule_columnar_l2_gc(&shard, 199));

    // 3) Advance safe point to P = 200 (no new writes!): triggers L2 GC.
    set_keyspace_safe_point(&engine, keyspace_id, 200);
    assert!(engine.try_schedule_columnar_l2_gc(&shard, 200));
    assert!(wait_idle(&engine, &shard));

    let after = shard.get_data();
    // L0, L1, and l2_snap_version must be completely untouched.
    assert_eq!(after.col_levels.levels[0].files.len(), 1);
    assert_eq!(after.col_levels.levels[0].files[0].id(), col_l0.id());
    assert_eq!(after.col_levels.levels[1].files.len(), 1);
    assert_eq!(after.col_levels.levels[1].files[0].id(), col_l1.id());
    assert_eq!(after.col_levels.l2_snap_version, SnapVersion::from(40));

    // L2 file was replaced and now has 0 garbage -> no re-trigger.
    assert_eq!(after.col_levels.levels[2].files.len(), 1);
    assert_ne!(after.col_levels.levels[2].files[0].id(), col_l2.id());
    let new_stats = after.col_levels.levels[2].files[0].mvcc_stats().unwrap();
    assert_eq!(
        new_stats,
        ColumnarMvccStats {
            total_rows: 3, // h1@200, h2@200, h5@120
            old_version_rows: 0,
            latest_delete_rows: 0,
        }
    );
    assert!(!engine.try_schedule_columnar_l2_gc(&shard, 200));

    // Verify columnar vs row-store parity for every read_ts >= P (200).
    let handles = [1, 2, 3, 4, 5, 10, 11];
    for read_ts in [200, 250, 350, 400, 500] {
        let col_map: BTreeMap<i64, String> = read_columnar_rows(&shard, &schema, read_ts)
            .into_iter()
            .map(|(k, (v, _))| (k, v))
            .collect();
        let row_map = read_row_store_rows(&shard, keyspace_id, &schema, &handles, read_ts);
        assert_eq!(col_map, row_map, "mismatch at read_ts={}", read_ts);
    }
}

#[rstest::rstest]
#[case(false)]
#[case(true)]
fn test_columnar_l2_gc_mixed_old_new_historical_read_boundary(#[case] common_handle: bool) {
    ::test_util::init_log_for_test();
    let keyspace_id = 1;
    let table_id = 71;
    let (engine, apply_tx) =
        new_test_engine_opt_with_custom_options(true, DEF_BLOCK_SIZE, "", |opts| {
            opts.set_build_columnar(true);
            opts.set_enable_columnar_gc(true);
        });
    let alloc = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();
    let schema = new_schema(table_id, common_handle);
    let schema_raw = Arc::new(InMemFile::new(
        alloc(),
        Bytes::from(build_schema_file(keyspace_id, 10, vec![schema.clone()], 0)),
    ));
    persist_dfs_file(&engine, &schema_raw, FileType::Schema);
    let schema_file = SchemaFile::open(schema_raw.clone()).unwrap();

    // Mixed versions straddling safe_ts P = 200:
    // - h1: PUT@300, DELETE@150, PUT@100 -> keeps PUT@300; read@200=deleted,
    //   read@300=h1_300
    // - h2: PUT@300, PUT@150, PUT@100    -> keeps PUT@300 & PUT@150;
    //   read@200=h2_150, read@300=h2_300
    // - h3: DELETE@300, PUT@150, PUT@100 -> keeps DELETE@300 & PUT@150;
    //   read@200=h3_150, read@300=deleted
    // - h4: DELETE@150, PUT@100          -> fully dropped; read>=200=deleted
    let rows = vec![
        RowSpec {
            handle: 1,
            version: 300,
            deleted: false,
            val: "h1_300".into(),
            extra_col: None,
        },
        RowSpec {
            handle: 1,
            version: 150,
            deleted: true,
            val: "".into(),
            extra_col: None,
        },
        RowSpec {
            handle: 1,
            version: 100,
            deleted: false,
            val: "h1_100".into(),
            extra_col: None,
        },
        RowSpec {
            handle: 2,
            version: 300,
            deleted: false,
            val: "h2_300".into(),
            extra_col: None,
        },
        RowSpec {
            handle: 2,
            version: 150,
            deleted: false,
            val: "h2_150".into(),
            extra_col: None,
        },
        RowSpec {
            handle: 2,
            version: 100,
            deleted: false,
            val: "h2_100".into(),
            extra_col: None,
        },
        RowSpec {
            handle: 3,
            version: 300,
            deleted: true,
            val: "".into(),
            extra_col: None,
        },
        RowSpec {
            handle: 3,
            version: 150,
            deleted: false,
            val: "h3_150".into(),
            extra_col: None,
        },
        RowSpec {
            handle: 3,
            version: 100,
            deleted: false,
            val: "h3_100".into(),
            extra_col: None,
        },
        RowSpec {
            handle: 4,
            version: 150,
            deleted: true,
            val: "".into(),
            extra_col: None,
        },
        RowSpec {
            handle: 4,
            version: 100,
            deleted: false,
            val: "h4_100".into(),
            extra_col: None,
        },
    ];
    write_rows_to_row_store(shard_id, keyspace_id, &schema, &rows, &apply_tx);
    assert!(try_wait(
        || engine.get_shard_stat(shard_id).mem_table_count == 1,
        10
    ));

    let (raw_l2, col_l2) = build_columnar_file_from_rows(
        alloc(),
        2,
        None,
        ColumnarTableBuildOptions::default(),
        &[(&schema, &rows)],
    );
    persist_dfs_file(&engine, &raw_l2, FileType::Columnar);

    let req = CompactionRequest {
        engine_id: engine.get_engine_id(),
        shard_id: shard.id,
        shard_ver: shard.ver,
        outer_start: shard.outer_start.to_vec(),
        outer_end: shard.outer_end.to_vec(),
        inner_key_off: shard.get_data().inner_key_off,
        file_ids: engine.id_allocator.alloc_id(8).unwrap(),
        compactor_version: CURRENT_COMPACTOR_VERSION,
        gc_safe_point: 200,
        input_size: raw_l2.size(),
        compaction_tp: columnar_l2_gc_compaction_for_test(
            200,
            SnapVersion::from(25),
            vec![(2, col_l2.id())],
            schema_raw.id(),
            vec![table_id],
            ColumnarTableBuildOptions::default(),
        ),
        ..Default::default()
    };
    let ctx = CompactionCtx {
        req: Arc::new(req),
        dfs: engine.fs.clone(),
        compression_lvl: 0,
        checksum_type: crate::table::ChecksumType::Crc32,
        id_allocator: engine.id_allocator.clone(),
        encryption_key: None,
        local_dirs: vec![],
        for_restore: false,
        columnar_meta_cache: ColumnarMetaCache::default(),
        streamed_inputs: None,
        max_inflight_upload_size: 64 << 20,
    };
    let mut pb_cs = engine
        .fs
        .get_runtime()
        .block_on(local_compact(&ctx))
        .unwrap();
    pb_cs.set_sequence(shard.get_meta_sequence() + 1);

    let mut col_levels = ColumnarLevels::new();
    col_levels.l2_snap_version = SnapVersion::from(25);
    col_levels.add_file(2, col_l2);
    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_schema(10, 0, Some(schema_file));
    builder.set_columnar_table_ids(vec![table_id]);
    builder.set_columnar_levels(col_levels);
    shard.set_data(builder.build());

    let prepared = engine
        .prepare_change_set(pb_cs, crate::prepare::PrepareOpts::default())
        .unwrap();
    engine.apply_change_set(&prepared).unwrap();

    // Every historical read_ts >= P (200) must match row store exactly.
    let handles = [1, 2, 3, 4];
    for read_ts in [200, 250, 299, 300, 350] {
        let col_map: BTreeMap<i64, String> = read_columnar_rows(&shard, &schema, read_ts)
            .into_iter()
            .map(|(k, (v, _))| (k, v))
            .collect();
        let row_map = read_row_store_rows(&shard, keyspace_id, &schema, &handles, read_ts);
        assert_eq!(
            col_map, row_map,
            "historical read mismatch at read_ts={}",
            read_ts
        );
    }
}

#[test]
fn test_columnar_l2_gc_pure_tombstone_empty_output_restart_and_duplicate_apply() {
    ::test_util::init_log_for_test();
    let keyspace_id = 1;
    let table_id = 80;
    let (engine, apply_tx) =
        new_test_engine_opt_with_custom_options(true, DEF_BLOCK_SIZE, "", |opts| {
            opts.set_build_columnar(true);
            opts.set_enable_columnar_gc(true);
            opts.set_columnar_gc_min_interval_ns(0);
            opts.set_columnar_gc_shard_cooldown_ns(0);
        });
    let alloc = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();
    let schema = new_schema(table_id, false);
    let schema_raw = Arc::new(InMemFile::new(
        alloc(),
        Bytes::from(build_schema_file(keyspace_id, 10, vec![schema.clone()], 0)),
    ));
    persist_dfs_file(&engine, &schema_raw, FileType::Schema);
    let schema_file = SchemaFile::open(schema_raw.clone()).unwrap();

    let tomb_rows = vec![
        RowSpec {
            handle: 1,
            version: 150,
            deleted: true,
            val: "".into(),
            extra_col: None,
        },
        RowSpec {
            handle: 1,
            version: 100,
            deleted: false,
            val: "old1".into(),
            extra_col: None,
        },
        RowSpec {
            handle: 2,
            version: 180,
            deleted: true,
            val: "".into(),
            extra_col: None,
        },
    ];
    let (raw_l2, col_l2) = build_columnar_file_from_rows(
        alloc(),
        2,
        None,
        ColumnarTableBuildOptions::default(),
        &[(&schema, &tomb_rows)],
    );
    persist_dfs_file(&engine, &raw_l2, FileType::Columnar);

    // Prepare both live ShardData and ShardMeta to verify restart & duplicate
    // apply.
    let mut col_levels = ColumnarLevels::new();
    col_levels.l2_snap_version = SnapVersion::from(50);
    col_levels.add_file(2, col_l2.clone());
    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_schema(10, 0, Some(schema_file));
    builder.set_columnar_table_ids(vec![table_id]);
    builder.set_columnar_levels(col_levels);
    shard.set_data(builder.build());
    shard.initial_flushed.store(true, Ordering::SeqCst);

    let mut init_snap = pb::Snapshot::default();
    init_snap.set_outer_start(shard.outer_start.to_vec());
    init_snap.set_outer_end(shard.outer_end.to_vec());
    init_snap.set_inner_key_off(shard.get_data().inner_key_off as u32);
    init_snap.set_columnar_l2_snap_version(50);
    init_snap.set_columnar_table_ids(vec![table_id]);
    init_snap
        .mut_columnar_creates()
        .push(col_l2.to_columnar_create(2));
    let mut init_sm = pb::SchemaMeta::default();
    init_sm.set_file_id(schema_raw.id());
    init_sm.set_version(10);
    init_sm.set_restore_version(0);
    init_snap.set_schema_meta(init_sm);
    let mut init_cs = new_change_set(shard.id, shard.ver);
    init_cs.set_sequence(shard.get_meta_sequence());
    init_cs.set_snapshot(init_snap);
    let mut shard_meta = ShardMeta::new(engine.get_engine_id(), &init_cs);

    // Execute L2 GC via trigger_columnar_l2_gc_compaction directly to inspect
    // ChangeSet.
    set_keyspace_safe_point(&engine, keyspace_id, 200);
    let candidate = shard.find_columnar_l2_gc_candidate(200).unwrap();
    let mut pb_cs = block_on(engine.trigger_columnar_l2_gc_compaction(
        &shard,
        candidate.file_ids,
        200,
        candidate.schema_version,
        candidate.restore_version,
        candidate.update_counter,
    ))
    .unwrap()
    .unwrap();
    let col_comp = pb_cs.get_columnar_compaction();
    assert!(!col_comp.get_is_manual_major_compaction());
    assert_eq!(col_comp.get_target_level(), 2);
    assert_eq!(col_comp.get_snap_version(), 50);
    assert_eq!(
        col_comp.get_columnar_change().get_columnar_deletes().len(),
        1
    );
    assert!(
        col_comp
            .get_columnar_change()
            .get_columnar_creates()
            .is_empty()
    );

    // Apply to live shard & ShardMeta.
    pb_cs.set_sequence(shard.get_meta_sequence() + 1);
    assert!(!shard_meta.is_duplicated_change_set(&mut pb_cs));
    shard_meta.apply_change_set(&pb_cs);
    let prepared = engine
        .prepare_change_set(pb_cs.clone(), crate::prepare::PrepareOpts::default())
        .unwrap();
    engine.apply_change_set(&prepared).unwrap();

    // Pure tombstone empty output must keep columnar_table_ids and l2_snap_version!
    let data = shard.get_data();
    assert!(data.col_levels.levels[2].files.is_empty());
    assert_eq!(data.columnar_table_ids, vec![table_id]);
    assert_eq!(data.col_levels.l2_snap_version, SnapVersion::from(50));
    assert!(shard_meta.files.is_empty());
    assert_eq!(shard_meta.columnar_table_ids, vec![table_id]);
    assert_eq!(shard_meta.columnar_l2_snap_version, SnapVersion::from(50));

    // Monotonic non-zero l2_snap_version guard: applying a smaller non-zero
    // snap_version must NOT regress l2_snap_version.
    let mut lower_ver_comp = pb::ColumnarCompaction::default();
    lower_ver_comp.set_target_level(2);
    lower_ver_comp.set_snap_version(30);
    shard_meta.apply_columnar_compaction(&lower_ver_comp);
    assert_eq!(shard_meta.columnar_l2_snap_version, SnapVersion::from(50));
    let mut lower_cs = pb::ChangeSet::default();
    lower_cs.set_shard_id(shard.id);
    lower_cs.set_shard_ver(shard.ver);
    lower_cs.set_sequence(shard.get_meta_sequence() + 1);
    lower_cs.set_columnar_compaction(lower_ver_comp);
    let prepared_lower = engine
        .prepare_change_set(lower_cs, crate::prepare::PrepareOpts::default())
        .unwrap();
    engine.apply_change_set(&prepared_lower).unwrap();
    assert_eq!(
        shard.get_data().col_levels.l2_snap_version,
        SnapVersion::from(50)
    );

    // Simulate restart from persisted ShardMeta snapshot.
    let snap_cs = shard_meta.to_change_set();
    let recovered = ShardMeta::new(engine.get_engine_id(), &snap_cs);
    assert_eq!(recovered.columnar_table_ids, vec![table_id]);
    assert_eq!(recovered.columnar_l2_snap_version, SnapVersion::from(50));
    assert!(recovered.files.is_empty());

    // Duplicate apply (both same seq and newer seq referencing already-deleted L2
    // file).
    let mut dup_same_seq = pb_cs.clone();
    assert!(recovered.is_duplicated_change_set(&mut dup_same_seq));
    let mut dup_newer_seq = pb_cs.clone();
    dup_newer_seq.set_sequence(recovered.seq + 10);
    assert!(recovered.is_duplicated_change_set(&mut dup_newer_seq));
}

#[test]
fn test_columnar_l2_gc_multi_table_file() {
    ::test_util::init_log_for_test();
    let keyspace_id = 1;
    let table1 = 90;
    let table2 = 91;
    let (engine, apply_tx) =
        new_test_engine_opt_with_custom_options(true, DEF_BLOCK_SIZE, "", |opts| {
            opts.set_build_columnar(true);
            opts.set_enable_columnar_gc(true);
            opts.set_columnar_gc_min_interval_ns(0);
            opts.set_columnar_gc_shard_cooldown_ns(0);
        });
    let alloc = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_range_region(&engine, &apply_tx, keyspace_id, table1, table2 + 1);
    let shard = engine.get_shard(shard_id).unwrap();
    let schema1 = new_schema(table1, false);
    let schema2 = new_schema(table2, true);
    let schema_raw = Arc::new(InMemFile::new(
        alloc(),
        Bytes::from(build_schema_file(
            keyspace_id,
            10,
            vec![schema1.clone(), schema2.clone()],
            0,
        )),
    ));
    persist_dfs_file(&engine, &schema_raw, FileType::Schema);
    let schema_file = SchemaFile::open(schema_raw).unwrap();

    // Multi-table L2 file: Table 1 (Int handle) + Table 2 (Common handle).
    let rows1 = vec![
        RowSpec {
            handle: 1,
            version: 200,
            deleted: false,
            val: "t1_live".into(),
            extra_col: None,
        },
        RowSpec {
            handle: 1,
            version: 100,
            deleted: false,
            val: "t1_old".into(),
            extra_col: None,
        },
        RowSpec {
            handle: 2,
            version: 150,
            deleted: true,
            val: "".into(),
            extra_col: None,
        },
    ];
    let rows2 = vec![
        RowSpec {
            handle: 1,
            version: 180,
            deleted: false,
            val: "t2_live".into(),
            extra_col: None,
        },
        RowSpec {
            handle: 1,
            version: 120,
            deleted: false,
            val: "t2_old".into(),
            extra_col: None,
        },
        RowSpec {
            handle: 2,
            version: 160,
            deleted: true,
            val: "".into(),
            extra_col: None,
        },
    ];
    let (raw_l2, col_l2) = build_columnar_file_from_rows(
        alloc(),
        2,
        None,
        ColumnarTableBuildOptions::default(),
        &[(&schema1, &rows1), (&schema2, &rows2)],
    );
    persist_dfs_file(&engine, &raw_l2, FileType::Columnar);

    let mut col_levels = ColumnarLevels::new();
    col_levels.l2_snap_version = SnapVersion::from(15);
    col_levels.add_file(2, col_l2);
    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_schema(10, 0, Some(schema_file));
    builder.set_columnar_table_ids(vec![table1, table2]);
    builder.set_columnar_levels(col_levels);
    shard.set_data(builder.build());
    shard.initial_flushed.store(true, Ordering::SeqCst);

    set_keyspace_safe_point(&engine, keyspace_id, 250);
    assert!(engine.try_schedule_columnar_l2_gc(&shard, 250));
    assert!(wait_idle(&engine, &shard));

    let r1 = read_columnar_rows(&shard, &schema1, 300);
    let r2 = read_columnar_rows(&shard, &schema2, 300);
    assert_eq!(r1.len(), 1);
    assert_eq!(r1.get(&1).unwrap().0, "t1_live");
    assert_eq!(r2.len(), 1);
    assert_eq!(r2.get(&1).unwrap().0, "t2_live");
}

#[test]
fn test_columnar_l2_gc_skips_split_shared_files() {
    ::test_util::init_log_for_test();
    let keyspace_id = 1;
    let table_id = 100;
    let (engine, apply_tx) =
        new_test_engine_opt_with_custom_options(true, DEF_BLOCK_SIZE, "", |opts| {
            opts.set_build_columnar(true);
            opts.set_enable_columnar_gc(true);
            opts.set_columnar_gc_min_interval_ns(0);
            opts.set_columnar_gc_shard_cooldown_ns(0);
        });
    let alloc = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let split_key = [keyspace_prefix(keyspace_id), encode_row_key(table_id, 50)].concat();
    let right_id = shard_id + 1;
    split_shard_at(&engine, shard_id, split_key, right_id);
    let left_shard = engine.get_shard(shard_id).unwrap();
    left_shard.initial_flushed.store(true, Ordering::SeqCst);

    let schema = new_schema(table_id, false);
    let schema_raw = Arc::new(InMemFile::new(
        alloc(),
        Bytes::from(build_schema_file(keyspace_id, 10, vec![schema.clone()], 0)),
    ));
    let schema_file = SchemaFile::open(schema_raw).unwrap();

    // Shared file crosses split boundary (handles 40..=60) -> MUST be skipped!
    let (_, shared_col) = build_columnar_file_from_rows(
        alloc(),
        2,
        None,
        ColumnarTableBuildOptions::default(),
        &[(
            &schema,
            &[
                RowSpec {
                    handle: 40,
                    version: 150,
                    deleted: true,
                    val: "".into(),
                    extra_col: None,
                },
                RowSpec {
                    handle: 60,
                    version: 150,
                    deleted: true,
                    val: "".into(),
                    extra_col: None,
                },
            ],
        )],
    );
    // Owned file is strictly inside left shard (handles 10..=20) -> MUST be
    // eligible!
    let (_, owned_col) = build_columnar_file_from_rows(
        alloc(),
        2,
        None,
        ColumnarTableBuildOptions::default(),
        &[(
            &schema,
            &[
                RowSpec {
                    handle: 10,
                    version: 150,
                    deleted: true,
                    val: "".into(),
                    extra_col: None,
                },
                RowSpec {
                    handle: 20,
                    version: 150,
                    deleted: true,
                    val: "".into(),
                    extra_col: None,
                },
            ],
        )],
    );

    // First install ONLY the shared file -> no candidate.
    let mut col_levels = ColumnarLevels::new();
    col_levels.l2_snap_version = SnapVersion::from(20);
    col_levels.add_file(2, shared_col.clone());
    let mut builder = ShardDataBuilder::new(left_shard.get_data());
    builder.set_schema(10, 0, Some(schema_file.clone()));
    builder.set_columnar_table_ids(vec![table_id]);
    builder.set_columnar_levels(col_levels);
    left_shard.set_data(builder.build());
    assert!(left_shard.find_columnar_l2_gc_candidate(200).is_none());

    // Now add the owned file alongside the shared file -> ONLY owned file selected.
    let mut col_levels2 = ColumnarLevels::new();
    col_levels2.l2_snap_version = SnapVersion::from(20);
    col_levels2.add_file(2, shared_col);
    col_levels2.add_file(2, owned_col.clone());
    col_levels2.sort();
    let mut builder2 = ShardDataBuilder::new(left_shard.get_data());
    builder2.set_columnar_levels(col_levels2);
    left_shard.set_data(builder2.build());
    let cand = left_shard.find_columnar_l2_gc_candidate(200).unwrap();
    assert_eq!(cand.file_ids, vec![owned_col.id()]);
}

#[test]
fn test_columnar_l2_gc_manual_major_and_row_gc_no_deadlock() {
    ::test_util::init_log_for_test();
    let keyspace_id = 1;
    let table_id = 110;
    let (engine, apply_tx) =
        new_test_engine_opt_with_custom_options(true, DEF_BLOCK_SIZE, "", |opts| {
            opts.set_build_columnar(true);
            opts.set_enable_columnar_gc(true);
            opts.set_columnar_gc_min_interval_ns(0);
            opts.set_columnar_gc_shard_cooldown_ns(0);
        });
    let alloc = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();
    let schema = new_schema(table_id, false);
    let schema_raw = Arc::new(InMemFile::new(
        alloc(),
        Bytes::from(build_schema_file(keyspace_id, 10, vec![schema.clone()], 0)),
    ));
    persist_dfs_file(&engine, &schema_raw, FileType::Schema);
    let schema_file = SchemaFile::open(schema_raw).unwrap();

    let (raw_l2, col_l2) = build_columnar_file_from_rows(
        alloc(),
        2,
        None,
        ColumnarTableBuildOptions::default(),
        &[(
            &schema,
            &[
                RowSpec {
                    handle: 1,
                    version: 150,
                    deleted: false,
                    val: "live".into(),
                    extra_col: None,
                },
                RowSpec {
                    handle: 1,
                    version: 100,
                    deleted: false,
                    val: "old".into(),
                    extra_col: None,
                },
            ],
        )],
    );
    persist_dfs_file(&engine, &raw_l2, FileType::Columnar);

    let mut col_levels = ColumnarLevels::new();
    col_levels.l2_snap_version = SnapVersion::from(20);
    col_levels.add_file(2, col_l2);
    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_schema(10, 0, Some(schema_file));
    builder.set_columnar_table_ids(vec![table_id]);
    builder.set_columnar_levels(col_levels);
    shard.set_data(builder.build());
    shard.initial_flushed.store(true, Ordering::SeqCst);
    set_keyspace_safe_point(&engine, keyspace_id, 200);

    // 1) When Manual Major is pending, automatic L2 GC must yield.
    shard.set_property(
        MANUAL_MAJOR_COMPACTION,
        MANUAL_MAJOR_COMPACTION_ENABLE_COLUMNAR,
    );
    assert!(!engine.try_schedule_columnar_l2_gc(&shard, 200));

    // 2) Clear Manual Major, run L2 GC compaction, then simulate Manual Major
    // arriving BEFORE L2 GC ChangeSet is applied: applying L2 GC must NOT clear
    // MANUAL_MAJOR_COMPACTION!
    shard.set_property(MANUAL_MAJOR_COMPACTION, MANUAL_MAJOR_COMPACTION_DISABLE);
    let cand = shard.find_columnar_l2_gc_candidate(200).unwrap();
    let mut pb_cs = block_on(engine.trigger_columnar_l2_gc_compaction(
        &shard,
        cand.file_ids,
        200,
        cand.schema_version,
        cand.restore_version,
        cand.update_counter,
    ))
    .unwrap()
    .unwrap();
    shard.set_property(
        MANUAL_MAJOR_COMPACTION,
        MANUAL_MAJOR_COMPACTION_ENABLE_COLUMNAR,
    );
    assert!(shard.has_pending_manual_major_compaction());

    pb_cs.set_sequence(shard.get_meta_sequence() + 1);
    let prepared = engine
        .prepare_change_set(pb_cs, crate::prepare::PrepareOpts::default())
        .unwrap();
    engine.apply_change_set(&prepared).unwrap();
    assert!(
        shard.has_pending_manual_major_compaction(),
        "L2 GC must never clear pending Manual Major"
    );
    assert!(matches!(
        shard.get_compaction_priority(),
        Some(CompactionPriority::ColumnarMajor {
            is_manual: true,
            ..
        })
    ));

    // 3) When Row GC / Major priority is present, L2 GC must yield.
    shard.set_property(MANUAL_MAJOR_COMPACTION, MANUAL_MAJOR_COMPACTION_DISABLE);
    *shard.compaction_priority.write().unwrap() = Some(CompactionPriority::Major {
        score: 0.8,
        is_manual: false,
    });
    assert!(!engine.try_schedule_columnar_l2_gc(&shard, 200));
}

#[test]
fn test_columnar_l2_gc_throttling_slot_cooldown_low_space_and_max_input() {
    ::test_util::init_log_for_test();
    let keyspace_id = 1;
    let table_id = 120;
    let (engine, apply_tx) =
        new_test_engine_opt_with_custom_options(true, DEF_BLOCK_SIZE, "", |opts| {
            opts.set_build_columnar(true);
            opts.set_enable_columnar_gc(true);
            opts.set_columnar_gc_min_interval_ns(0);
            opts.set_columnar_gc_shard_cooldown_ns(30_000_000_000);
        });
    let alloc = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();
    let schema = new_schema(table_id, false);
    let schema_raw = Arc::new(InMemFile::new(
        alloc(),
        Bytes::from(build_schema_file(keyspace_id, 10, vec![schema.clone()], 0)),
    ));
    let schema_file = SchemaFile::open(schema_raw).unwrap();

    let (raw_l2, col_l2) = build_columnar_file_from_rows(
        alloc(),
        2,
        None,
        ColumnarTableBuildOptions::default(),
        &[(
            &schema,
            &[
                RowSpec {
                    handle: 1,
                    version: 150,
                    deleted: true,
                    val: "".into(),
                    extra_col: None,
                },
                RowSpec {
                    handle: 2,
                    version: 150,
                    deleted: true,
                    val: "".into(),
                    extra_col: None,
                },
            ],
        )],
    );
    let mut col_levels = ColumnarLevels::new();
    col_levels.l2_snap_version = SnapVersion::from(20);
    col_levels.add_file(2, col_l2);
    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_schema(10, 0, Some(schema_file));
    builder.set_columnar_table_ids(vec![table_id]);
    builder.set_columnar_levels(col_levels);
    shard.set_data(builder.build());
    shard.initial_flushed.store(true, Ordering::SeqCst);
    set_keyspace_safe_point(&engine, keyspace_id, 200);

    // 1) max_input_bytes cap skips oversized files.
    engine.opts.set_columnar_gc_max_input_bytes(1);
    assert!(shard.find_columnar_l2_gc_candidate(200).is_none());
    engine
        .opts
        .set_columnar_gc_max_input_bytes(raw_l2.size().max(1024));
    assert!(shard.find_columnar_l2_gc_candidate(200).is_some());

    // 2) Single per-node concurrency slot RAII guard blocks a second concurrent
    // GC and releases cleanly on drop.
    let guard = engine.try_acquire_columnar_gc_slot().unwrap();
    assert!(engine.is_columnar_gc_inflight());
    assert!(engine.try_acquire_columnar_gc_slot().is_none());
    assert!(!engine.try_schedule_columnar_l2_gc(&shard, 200));
    drop(guard);
    assert!(!engine.is_columnar_gc_inflight());

    // 3) Per-shard cooldown blocks immediate re-trigger.
    let now_ns = tikv_util::time::timespec_to_ns(tikv_util::time::monotonic_raw_now());
    shard.record_columnar_gc_trigger(now_ns);
    assert!(shard.is_columnar_gc_in_cooldown(now_ns + 1_000, 30_000_000_000));
    assert!(!shard.is_columnar_gc_in_cooldown(now_ns + 30_000_000_000, 30_000_000_000));
    assert!(!engine.try_schedule_columnar_l2_gc(&shard, 200));
    engine.opts.set_columnar_gc_shard_cooldown_ns(0);

    // 4) Store-level rate limit gates back-to-back triggers.
    engine.opts.set_columnar_gc_min_interval_ns(60_000_000_000);
    assert!(engine.try_trigger_columnar_gc());
    assert!(engine.is_columnar_gc_trigger_rate_limited());
    assert!(!engine.try_schedule_columnar_l2_gc(&shard, 200));
    engine.opts.set_columnar_gc_min_interval_ns(0);

    // 5) Critical low disk space (< 5%) skips L2 GC.
    struct DiskCapRestore(u64);
    impl Drop for DiskCapRestore {
        fn drop(&mut self) {
            tikv_util::sys::disk::set_disk_capacity(self.0);
        }
    }
    let _cap_guard = DiskCapRestore(tikv_util::sys::disk::get_disk_capacity());
    tikv_util::sys::disk::set_disk_capacity(1000);
    engine.available_space_bytes.store(49, Ordering::Relaxed);
    assert!(engine.is_critical_low_space());
    assert!(!engine.try_schedule_columnar_l2_gc(&shard, 200));
    engine
        .available_space_bytes
        .store(u64::MAX, Ordering::Relaxed);
    drop(_cap_guard);
}

#[test]
fn test_columnar_l2_gc_stale_result_discard_before_propose() {
    ::test_util::init_log_for_test();
    let keyspace_id = 1;
    let table_id = 130;
    let (engine, apply_tx) =
        new_test_engine_opt_with_custom_options(true, DEF_BLOCK_SIZE, "", |opts| {
            opts.set_build_columnar(true);
            opts.set_enable_columnar_gc(true);
            opts.set_columnar_gc_min_interval_ns(0);
            opts.set_columnar_gc_shard_cooldown_ns(0);
        });
    let alloc = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();
    let schema = new_schema(table_id, false);
    let schema_raw = Arc::new(InMemFile::new(
        alloc(),
        Bytes::from(build_schema_file(keyspace_id, 10, vec![schema.clone()], 0)),
    ));
    let schema_raw_v11 = Arc::new(InMemFile::new(
        alloc(),
        Bytes::from(build_schema_file(keyspace_id, 11, vec![schema.clone()], 0)),
    ));
    let schema_raw_r1 = Arc::new(InMemFile::new(
        alloc(),
        Bytes::from(build_schema_file(keyspace_id, 10, vec![schema.clone()], 1)),
    ));
    persist_dfs_file(&engine, &schema_raw, FileType::Schema);
    persist_dfs_file(&engine, &schema_raw_v11, FileType::Schema);
    persist_dfs_file(&engine, &schema_raw_r1, FileType::Schema);
    let schema_file = SchemaFile::open(schema_raw).unwrap();
    let schema_file_v11 = SchemaFile::open(schema_raw_v11).unwrap();
    let schema_file_r1 = SchemaFile::open(schema_raw_r1).unwrap();

    let (raw_l2, col_l2) = build_columnar_file_from_rows(
        alloc(),
        2,
        None,
        ColumnarTableBuildOptions::default(),
        &[(
            &schema,
            &[
                RowSpec {
                    handle: 1,
                    version: 150,
                    deleted: false,
                    val: "live".into(),
                    extra_col: None,
                },
                RowSpec {
                    handle: 1,
                    version: 100,
                    deleted: false,
                    val: "old".into(),
                    extra_col: None,
                },
            ],
        )],
    );
    persist_dfs_file(&engine, &raw_l2, FileType::Columnar);

    let mut col_levels = ColumnarLevels::new();
    col_levels.l2_snap_version = SnapVersion::from(20);
    col_levels.add_file(2, col_l2.clone());
    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_schema(10, 0, Some(schema_file.clone()));
    builder.set_columnar_table_ids(vec![table_id]);
    builder.set_columnar_levels(col_levels);
    shard.set_data(builder.build());
    shard.initial_flushed.store(true, Ordering::SeqCst);
    set_keyspace_safe_point(&engine, keyspace_id, 200);

    let make_cs_and_proof = || -> pb::ChangeSet {
        let cand = shard.find_columnar_l2_gc_candidate(200).unwrap();
        block_on(engine.trigger_columnar_l2_gc_compaction(
            &shard,
            cand.file_ids,
            200,
            cand.schema_version,
            cand.restore_version,
            cand.update_counter,
        ))
        .unwrap()
        .unwrap()
    };

    // Valid proof passes.
    let cs_ok = make_cs_and_proof();
    assert_eq!(
        engine.validate_columnar_l2_gc_before_propose(&cs_ok, true, shard.ver, shard.ver),
        Ok(())
    );
    engine.clear_pending_columnar_l2_gc_proof_if_matches(&cs_ok);

    // 1) Not leader -> rejected.
    let cs = make_cs_and_proof();
    assert_eq!(
        engine.validate_columnar_l2_gc_before_propose(&cs, false, shard.ver, shard.ver),
        Err("not_leader")
    );

    // 2) Epoch / preprocessed epoch moved -> rejected.
    let cs = make_cs_and_proof();
    assert_eq!(
        engine.validate_columnar_l2_gc_before_propose(&cs, true, shard.ver, shard.ver + 1),
        Err("epoch_mismatch")
    );

    // 3) Safe point regressed (current_P < request_P) -> rejected.
    let cs = make_cs_and_proof();
    set_keyspace_safe_point(&engine, keyspace_id, 199);
    assert_eq!(
        engine.validate_columnar_l2_gc_before_propose(&cs, true, shard.ver, shard.ver),
        Err("safe_point_regressed")
    );
    set_keyspace_safe_point(&engine, keyspace_id, 200);

    // 4) update_counter / schema_version / restore_version / input files changed ->
    //    rejected.
    let cs = make_cs_and_proof();
    let created_id = cs
        .get_columnar_compaction()
        .get_columnar_change()
        .get_columnar_creates()[0]
        .get_id();
    let mut b = ShardDataBuilder::new(shard.get_data());
    b.set_schema(11, 0, Some(schema_file_v11));
    shard.set_data(b.build());
    assert_eq!(
        engine.validate_columnar_l2_gc_before_propose(&cs, true, shard.ver, shard.ver),
        Err("schema_version_mismatch")
    );
    // Async cleanup removes discarded output file from DFS (`exists` reflects
    // pending removal in InMemFs immediately).
    assert!(try_wait(
        || {
            !engine
                .fs
                .get_runtime()
                .block_on(engine.fs.exists(
                    created_id,
                    dfs::Options::default().with_type(FileType::Columnar),
                ))
                .unwrap()
        },
        5
    ));

    // Restore version mismatch check.
    let mut b = ShardDataBuilder::new(shard.get_data());
    b.set_schema(10, 0, Some(schema_file.clone()));
    shard.set_data(b.build());
    let cs = make_cs_and_proof();
    let mut b = ShardDataBuilder::new(shard.get_data());
    b.set_schema(10, 1, Some(schema_file_r1));
    shard.set_data(b.build());
    assert_eq!(
        engine.validate_columnar_l2_gc_before_propose(&cs, true, shard.ver, shard.ver),
        Err("restore_version_mismatch")
    );

    // Pure update_counter mismatch (same schema_version & restore_version & files).
    let mut b = ShardDataBuilder::new(shard.get_data());
    b.set_schema(10, 0, Some(schema_file));
    shard.set_data(b.build());
    let cs = make_cs_and_proof();
    let b = ShardDataBuilder::new(shard.get_data());
    shard.set_data(b.build());
    assert_eq!(
        engine.validate_columnar_l2_gc_before_propose(&cs, true, shard.ver, shard.ver),
        Err("update_counter_mismatch")
    );

    // Direct input_files_mismatch check on state validator.
    let data = shard.get_data();
    let bad_proof = ColumnarL2GcProof::new(
        shard.id,
        shard.ver,
        data.schema_version,
        data.restore_version,
        data.update_counter,
        vec![999_999],
        vec![],
        200,
    );
    assert_eq!(
        engine.validate_columnar_l2_gc_state(&bad_proof),
        Err("input_files_mismatch")
    );
}

#[test]
fn test_columnar_l2_gc_remote_compactor_compat_error_and_selection() {
    let err = decode_remote_compaction_error(
        StatusCode::BAD_REQUEST,
        "unknown variant `ColumnarL2Gc`, expected one of `Unknown`, `Major`".to_string(),
        "http://old-worker/compact",
    );
    assert!(matches!(err, Error::IncompatibleRemoteCompactor { .. }));

    let mut compactors = RemoteCompactors::new(String::new());
    compactors.register("http://old-worker/compact".into());
    compactors.register("http://new-worker/compact".into());
    let mut excluded = std::collections::HashSet::new();
    excluded.insert("http://old-worker/compact".to_string());
    let next = compactors.select_excluding(None, &excluded).unwrap();
    assert_eq!(next.remote_url, "http://new-worker/compact");
    // Old worker stays registered for other compaction types.
    assert_eq!(compactors.urls().len(), 2);
}

#[test]
fn test_columnar_l2_gc_reactivation_multi_proof_and_obsolete_cleanup() {
    ::test_util::init_log_for_test();
    let keyspace_id = 1;
    let table_id = 131;
    let (engine, apply_tx) =
        new_test_engine_opt_with_custom_options(true, DEF_BLOCK_SIZE, "", |opts| {
            opts.set_build_columnar(true);
            opts.set_enable_columnar_gc(true);
            opts.set_columnar_gc_min_interval_ns(0);
            opts.set_columnar_gc_shard_cooldown_ns(0);
        });
    let alloc = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();
    let schema = new_schema(table_id, false);
    let schema_raw = Arc::new(InMemFile::new(
        alloc(),
        Bytes::from(build_schema_file(keyspace_id, 10, vec![schema.clone()], 0)),
    ));
    persist_dfs_file(&engine, &schema_raw, FileType::Schema);
    let schema_file = SchemaFile::open(schema_raw).unwrap();

    let (raw_l2, col_l2) = build_columnar_file_from_rows(
        alloc(),
        2,
        None,
        ColumnarTableBuildOptions::default(),
        &[(
            &schema,
            &[
                RowSpec {
                    handle: 1,
                    version: 150,
                    deleted: false,
                    val: "live".into(),
                    extra_col: None,
                },
                RowSpec {
                    handle: 1,
                    version: 100,
                    deleted: false,
                    val: "old".into(),
                    extra_col: None,
                },
            ],
        )],
    );
    persist_dfs_file(&engine, &raw_l2, FileType::Columnar);

    let mut col_levels = ColumnarLevels::new();
    col_levels.l2_snap_version = SnapVersion::from(20);
    col_levels.add_file(2, col_l2);
    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_schema(10, 0, Some(schema_file));
    builder.set_columnar_table_ids(vec![table_id]);
    builder.set_columnar_levels(col_levels);
    shard.set_data(builder.build());
    shard.initial_flushed.store(true, Ordering::SeqCst);
    set_keyspace_safe_point(&engine, keyspace_id, 200);

    let make_cs_and_proof = || -> pb::ChangeSet {
        let cand = shard.find_columnar_l2_gc_candidate(200).unwrap();
        block_on(engine.trigger_columnar_l2_gc_compaction(
            &shard,
            cand.file_ids,
            200,
            cand.schema_version,
            cand.restore_version,
            cand.update_counter,
        ))
        .unwrap()
        .unwrap()
    };

    // Multiple pending proofs for the same shard do not overwrite each other;
    // earlier ChangeSet still fails closed on safe point regression.
    let cs1 = make_cs_and_proof();
    let cs2 = make_cs_and_proof();
    let created1 = cs1
        .get_columnar_compaction()
        .get_columnar_change()
        .get_columnar_creates()[0]
        .get_id();
    let created2 = cs2
        .get_columnar_compaction()
        .get_columnar_change()
        .get_columnar_creates()[0]
        .get_id();
    assert_ne!(created1, created2);

    set_keyspace_safe_point(&engine, keyspace_id, 199);
    assert_eq!(
        engine.validate_columnar_l2_gc_before_propose(&cs1, true, shard.ver, shard.ver),
        Err("safe_point_regressed")
    );
    set_keyspace_safe_point(&engine, keyspace_id, 200);
    // cs2's proof is still intact and passes validation.
    assert_eq!(
        engine.validate_columnar_l2_gc_before_propose(&cs2, true, shard.ver, shard.ver),
        Ok(())
    );
    engine.clear_pending_columnar_l2_gc_proof_if_matches(&cs2);

    // set_shard_active invalidates (rather than deleting) pending proofs so a
    // queued or proposal-drop-retried ChangeSet fails closed and cleans up its
    // created DFS files.
    let cs_react = make_cs_and_proof();
    let created_react = cs_react
        .get_columnar_compaction()
        .get_columnar_change()
        .get_columnar_creates()[0]
        .get_id();
    engine.set_shard_active(shard.id, true);
    assert_eq!(
        engine.validate_columnar_l2_gc_before_propose(&cs_react, true, shard.ver, shard.ver),
        Err("shard_reactivated")
    );
    assert!(try_wait(
        || {
            !engine
                .fs
                .get_runtime()
                .block_on(engine.fs.exists(
                    created_react,
                    dfs::Options::default().with_type(FileType::Columnar),
                ))
                .unwrap()
        },
        5
    ));

    // Obsolete / old-term CompactRunner completion removes the pending proof and
    // cleans up newly created DFS files asynchronously.
    let cs_obs = make_cs_and_proof();
    let created_obs = cs_obs
        .get_columnar_compaction()
        .get_columnar_change()
        .get_columnar_creates()[0]
        .get_id();
    engine.send_compact_msg(crate::compaction::CompactMsg::Finish {
        task_id: u64::MAX,
        id_ver: shard.id_ver(),
        result: Box::new(Some(Ok(cs_obs))),
    });
    assert!(try_wait(
        || {
            let proof_gone = engine
                .pending_columnar_l2_gc_proofs
                .lock()
                .unwrap()
                .get(&shard.id_ver())
                .is_none();
            let file_gone = !engine
                .fs
                .get_runtime()
                .block_on(engine.fs.exists(
                    created_obs,
                    dfs::Options::default().with_type(FileType::Columnar),
                ))
                .unwrap();
            proof_gone && file_gone
        },
        5
    ));
}

#[test]
fn test_columnar_l2_gc_errors_do_not_wedge_priority_or_spin() {
    ::test_util::init_log_for_test();
    let keyspace_id = 1;
    let table_id = 132;
    let (engine, apply_tx) =
        new_test_engine_opt_with_custom_options(true, DEF_BLOCK_SIZE, "", |opts| {
            opts.set_build_columnar(true);
            opts.set_enable_columnar_gc(true);
            opts.set_columnar_gc_min_interval_ns(0);
            opts.set_columnar_gc_shard_cooldown_ns(60_000_000_000);
            opts.allow_fallback_local = false;
        });
    let alloc = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();
    let schema = new_schema(table_id, false);
    let schema_raw = Arc::new(InMemFile::new(
        alloc(),
        Bytes::from(build_schema_file(keyspace_id, 10, vec![schema.clone()], 0)),
    ));
    persist_dfs_file(&engine, &schema_raw, FileType::Schema);
    let schema_file = SchemaFile::open(schema_raw).unwrap();

    let (raw_l2, col_l2) = build_columnar_file_from_rows(
        alloc(),
        2,
        None,
        ColumnarTableBuildOptions::default(),
        &[(
            &schema,
            &[RowSpec {
                handle: 1,
                version: 150,
                deleted: true,
                val: "".into(),
                extra_col: None,
            }],
        )],
    );
    persist_dfs_file(&engine, &raw_l2, FileType::Columnar);

    let mut col_levels = ColumnarLevels::new();
    col_levels.l2_snap_version = SnapVersion::from(20);
    col_levels.add_file(2, col_l2);
    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_schema(10, 0, Some(schema_file));
    builder.set_columnar_table_ids(vec![table_id]);
    builder.set_columnar_levels(col_levels);
    shard.set_data(builder.build());
    shard.initial_flushed.store(true, Ordering::SeqCst);
    set_keyspace_safe_point(&engine, keyspace_id, 200);

    // Start a tiny local HTTP server mimicking an older remote compactor that
    // rejects `ColumnarL2Gc` with HTTP 400 `unknown variant`, triggering
    // `FallbackLocalCompactorDisabled` when `allow_fallback_local = false`.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = std::thread::spawn(move || {
        use std::io::{Read, Write};
        if let Ok((mut stream, _)) = listener.accept() {
            let mut buf = [0u8; 4096];
            let _ = stream.read(&mut buf);
            let body = "unknown variant `ColumnarL2Gc`, expected one of `Unknown`, `Major`";
            let resp = format!(
                "HTTP/1.1 400 Bad Request\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.write_all(resp.as_bytes());
        }
    });
    engine.set_remote_compactor_addr(format!("http://{}/compact", addr));

    // FallbackLocalCompactorDisabled (allow_fallback_local = false with an
    // incompatible remote compactor) must not leave
    // CompactionPriority::ColumnarL2Gc wedged on the shard.
    let disabled_before = crate::metrics::ENGINE_COLUMNAR_GC_TRIGGER_SKIP_COUNTER
        .with_label_values(&["local_compaction_disabled"])
        .get();
    assert!(engine.try_schedule_columnar_l2_gc(&shard, 200));
    assert!(try_wait(
        || {
            !shard.is_compacting()
                && !shard.has_compaction_priority()
                && !engine.is_columnar_gc_inflight()
                && crate::metrics::ENGINE_COLUMNAR_GC_TRIGGER_SKIP_COUNTER
                    .with_label_values(&["local_compaction_disabled"])
                    .get()
                    > disabled_before
        },
        5
    ));
    server.join().unwrap();
    assert!(shard.can_accept_columnar_l2_gc());

    // Transient compaction error (missing DFS input with local fallback enabled)
    // must clear priority and yield to cooldown instead of spinning in a tight
    // retry loop.
    let (engine2, apply_tx2) =
        new_test_engine_opt_with_custom_options(true, DEF_BLOCK_SIZE, "", |opts| {
            opts.set_build_columnar(true);
            opts.set_enable_columnar_gc(true);
            opts.set_columnar_gc_min_interval_ns(0);
            opts.set_columnar_gc_shard_cooldown_ns(60_000_000_000);
        });
    let alloc2 = || engine2.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id2 = prepare_table_region(&engine2, &apply_tx2, keyspace_id, table_id);
    let shard2 = engine2.get_shard(shard_id2).unwrap();
    let schema_raw2 = Arc::new(InMemFile::new(
        alloc2(),
        Bytes::from(build_schema_file(keyspace_id, 10, vec![schema.clone()], 0)),
    ));
    persist_dfs_file(&engine2, &schema_raw2, FileType::Schema);
    let schema_file2 = SchemaFile::open(schema_raw2).unwrap();
    // Intentionally do NOT persist `raw_l2_missing` to DFS so compaction fails.
    let (_raw_l2_missing, col_l2_missing) = build_columnar_file_from_rows(
        alloc2(),
        2,
        None,
        ColumnarTableBuildOptions::default(),
        &[(
            &schema,
            &[RowSpec {
                handle: 1,
                version: 150,
                deleted: true,
                val: "".into(),
                extra_col: None,
            }],
        )],
    );
    let mut col_levels2 = ColumnarLevels::new();
    col_levels2.l2_snap_version = SnapVersion::from(20);
    col_levels2.add_file(2, col_l2_missing);
    let mut builder2 = ShardDataBuilder::new(shard2.get_data());
    builder2.set_schema(10, 0, Some(schema_file2));
    builder2.set_columnar_table_ids(vec![table_id]);
    builder2.set_columnar_levels(col_levels2);
    shard2.set_data(builder2.build());
    shard2.initial_flushed.store(true, Ordering::SeqCst);
    set_keyspace_safe_point(&engine2, keyspace_id, 200);

    let failed_before = crate::metrics::ENGINE_COLUMNAR_GC_TRIGGER_SKIP_COUNTER
        .with_label_values(&["compaction_failed"])
        .get();
    assert!(engine2.try_schedule_columnar_l2_gc(&shard2, 200));
    assert!(try_wait(
        || {
            !shard2.is_compacting()
                && !shard2.has_compaction_priority()
                && !engine2.is_columnar_gc_inflight()
                && crate::metrics::ENGINE_COLUMNAR_GC_TRIGGER_SKIP_COUNTER
                    .with_label_values(&["compaction_failed"])
                    .get()
                    > failed_before
        },
        5
    ));
    // Verify it ran once and did not spin-retry in the background.
    let failed_after = crate::metrics::ENGINE_COLUMNAR_GC_TRIGGER_SKIP_COUNTER
        .with_label_values(&["compaction_failed"])
        .get();
    assert_eq!(failed_after, failed_before + 1);
}

#[test]
fn test_columnar_l2_gc_no_skip_metric_noise_for_ineligible_shards() {
    ::test_util::init_log_for_test();
    let keyspace_id = 1;
    let table_id = 133;
    let (engine, apply_tx) =
        new_test_engine_opt_with_custom_options(true, DEF_BLOCK_SIZE, "", |opts| {
            opts.set_build_columnar(true);
            opts.set_enable_columnar_gc(true);
            opts.set_columnar_gc_min_interval_ns(0);
            opts.set_columnar_gc_shard_cooldown_ns(0);
        });
    let alloc = || engine.id_allocator.alloc_id(1).unwrap()[0];
    let shard_id = prepare_table_region(&engine, &apply_tx, keyspace_id, table_id);
    let shard = engine.get_shard(shard_id).unwrap();
    shard.initial_flushed.store(true, Ordering::SeqCst);
    let schema = new_schema(table_id, false);
    let schema_raw = Arc::new(InMemFile::new(
        alloc(),
        Bytes::from(build_schema_file(keyspace_id, 10, vec![schema.clone()], 0)),
    ));
    let schema_file = SchemaFile::open(schema_raw).unwrap();

    // Hold the concurrency slot so any shard that passes the precheck would
    // bump `slot_busy`.
    let _slot = engine.try_acquire_columnar_gc_slot().unwrap();
    let slot_busy = || {
        crate::metrics::ENGINE_COLUMNAR_GC_TRIGGER_SKIP_COUNTER
            .with_label_values(&["slot_busy"])
            .get()
    };
    let before = slot_busy();

    // Row-only / no schema / empty L2 shard.
    assert!(!engine.try_schedule_columnar_l2_gc(&shard, 200));
    assert_eq!(slot_busy(), before);

    // Zero gc_safe_point.
    assert!(!engine.try_schedule_columnar_l2_gc(&shard, 0));
    assert_eq!(slot_busy(), before);

    // Clean L2 file with zero reclaimable rows (already GC'd).
    let (_raw_clean, col_clean) = build_columnar_file_from_rows(
        alloc(),
        2,
        None,
        ColumnarTableBuildOptions::default(),
        &[(
            &schema,
            &[RowSpec {
                handle: 1,
                version: 150,
                deleted: false,
                val: "live".into(),
                extra_col: None,
            }],
        )],
    );
    let mut clean_levels = ColumnarLevels::new();
    clean_levels.l2_snap_version = SnapVersion::from(20);
    clean_levels.add_file(2, col_clean);
    let mut b = ShardDataBuilder::new(shard.get_data());
    b.set_schema(10, 0, Some(schema_file.clone()));
    b.set_columnar_table_ids(vec![table_id]);
    b.set_columnar_levels(clean_levels);
    shard.set_data(b.build());
    assert!(!engine.try_schedule_columnar_l2_gc(&shard, 200));
    assert_eq!(slot_busy(), before);

    // Immature L2 file (max_version > gc_safe_point).
    let (_raw_reclaim, col_reclaim) = build_columnar_file_from_rows(
        alloc(),
        2,
        None,
        ColumnarTableBuildOptions::default(),
        &[(
            &schema,
            &[RowSpec {
                handle: 1,
                version: 250,
                deleted: true,
                val: "".into(),
                extra_col: None,
            }],
        )],
    );
    let mut reclaim_levels = ColumnarLevels::new();
    reclaim_levels.l2_snap_version = SnapVersion::from(20);
    reclaim_levels.add_file(2, col_reclaim);
    let mut b = ShardDataBuilder::new(shard.get_data());
    b.set_schema(10, 0, Some(schema_file));
    b.set_columnar_table_ids(vec![table_id]);
    b.set_columnar_levels(reclaim_levels);
    shard.set_data(b.build());
    assert!(!engine.try_schedule_columnar_l2_gc(&shard, 200));
    assert_eq!(slot_busy(), before);

    // Once safe point reaches max_version, the eligible shard DOES record
    // `slot_busy` when blocked by the inflight slot.
    assert!(!engine.try_schedule_columnar_l2_gc(&shard, 250));
    assert_eq!(slot_busy(), before + 1);
}
