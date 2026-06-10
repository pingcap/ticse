// Copyright 2026 PingCAP, Inc.

//! Unit tests for the tombstone-triggered compaction picker functions
//! and the unified-priority setter. Each test builds a TestEngine, installs
//! purpose-built SSTs at a chosen WRITE_CF level, and verifies that the
//! picker honours the per-file gates documented on the picker functions
//! themselves. All tests use the default
//! `tombstone_triggered_compaction_ratio = 0.3` and
//! `tombstone_triggered_compaction_max_overlap_ratio = 50.0`; SST densities
//! are chosen relative to those defaults.

use std::sync::Arc;

use bytes::Bytes;

use crate::{
    EXTRA_CF, LOCK_CF, TombstoneKind, WRITE_CF,
    compaction::CompactionPriority,
    dfs,
    shard::{ShardCf, ShardCfBuilder, ShardDataBuilder},
    table,
    table::{
        BIT_DELETE, ChecksumType, SnapVersion,
        file::InMemFile,
        sstable::{self, BlockCache, SsTable},
    },
    tests::{DEF_BLOCK_SIZE, TABLE_KEY_PREFIX, TestEngine, new_test_engine_opt},
};

/// Build a single SST with a controllable mix of tombstones and live entries.
/// `tombs` tombstones followed by `lives` lives yields a deterministic
/// `tombs / entries` ratio = `tombs / (tombs + lives)`. Every entry is
/// written at `version` so `max_ts == version`.
fn new_table_with_density(
    engine: &TestEngine,
    id: u64,
    begin: usize,
    tombs: usize,
    lives: usize,
    version: u64,
) -> SsTable {
    let block_size = engine.opts.table_builder_options.block_size;
    let comp_tp = engine.opts.table_builder_options.compression_tps[0];
    let comp_lvl = engine.opts.table_builder_options.compression_lvl;
    let mut builder = sstable::builder::Builder::new(
        id,
        block_size,
        comp_tp,
        comp_lvl,
        ChecksumType::Crc32,
        None,
    );
    let mut idx = begin;
    for _ in 0..tombs {
        let key = engine.key_builder.i_to_inner_key(idx);
        let val = table::Value::new_with_meta_version(BIT_DELETE, version, 0, &[]);
        builder.add(key.as_ref(), &val, None).unwrap();
        idx += 1;
    }
    for _ in 0..lives {
        let key = engine.key_builder.i_to_inner_key(idx);
        let payload = format!("v-{idx}-{version}");
        let val = table::Value::new_with_meta_version(0, version, 0, payload.as_bytes());
        builder.add(key.as_ref(), &val, None).unwrap();
        idx += 1;
    }
    let mut data_buf = Vec::new();
    builder.finish(0, &mut data_buf).unwrap();
    let data = Bytes::from(data_buf);
    let opts = dfs::Options::default();
    let fs = engine.fs.as_ref();
    let data1 = data.clone();
    let runtime = fs.get_runtime();
    runtime.block_on(fs.create(id, data1, opts)).unwrap();
    let file = InMemFile::new(id, data);
    SsTable::new(Arc::new(file), BlockCache::None, None).unwrap()
}

fn install_write_cf_tables(engine: &TestEngine, tables_at_levels: Vec<(SsTable, usize)>) {
    let shard = engine.get_shard(1).unwrap();
    let mut builder = ShardCfBuilder::new(WRITE_CF);
    for (tbl, level) in tables_at_levels {
        builder.add_table(tbl, level);
    }
    let mut data_builder = ShardDataBuilder::new(shard.get_data());
    data_builder.set_cfs([
        builder.build(),
        ShardCf::new(LOCK_CF),
        ShardCf::new(EXTRA_CF),
    ]);
    data_builder.set_persisted_version(SnapVersion::new(100, 100));
    shard.set_data(data_builder.build());
    shard.refresh_estimated_size_and_entries();
}

#[test]
fn test_find_tombstone_dense_level_picks_dense_seed_below_safe_point() {
    ::test_util::init_log_for_test();
    let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
    // 6 tombstones + 4 lives -> ratio 0.6, above default 0.3 threshold.
    let dense = new_table_with_density(&engine, 201, 0, 6, 4, 50);
    install_write_cf_tables(&engine, vec![(dense, 2)]);
    let shard = engine.get_shard(1).unwrap();
    let data = shard.get_data();
    let hit = shard.find_tombstone_dense_level(&data, 100);
    let (level, seed_id, ratio) = hit.expect("expected a tombstone-dense L2 file");
    assert_eq!(level, 2, "tombstone-dense seed should be at L2");
    assert_eq!(seed_id, 201);
    assert!(ratio >= 0.3, "ratio {} should clear gate", ratio);
}

#[test]
fn test_find_tombstone_dense_level_skips_above_safe_point() {
    ::test_util::init_log_for_test();
    let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
    let dense = new_table_with_density(&engine, 211, 0, 6, 4, 200);
    install_write_cf_tables(&engine, vec![(dense, 2)]);
    let shard = engine.get_shard(1).unwrap();
    let data = shard.get_data();
    // gc_safe_point < max_ts: gate 1 fails, picker returns None.
    let hit = shard.find_tombstone_dense_level(&data, 100);
    assert!(hit.is_none(), "above-safe-point seed must be skipped");
}

#[test]
fn test_find_tombstone_dense_level_skips_below_ratio() {
    ::test_util::init_log_for_test();
    let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
    // 2 tombstones + 8 lives -> ratio 0.2 below default 0.3 threshold.
    let sparse = new_table_with_density(&engine, 221, 0, 2, 8, 50);
    install_write_cf_tables(&engine, vec![(sparse, 2)]);
    let shard = engine.get_shard(1).unwrap();
    let data = shard.get_data();
    let hit = shard.find_tombstone_dense_level(&data, 100);
    assert!(hit.is_none(), "below-ratio seed must be skipped");
}

#[test]
fn test_find_tombstone_dense_level_deepest_first() {
    ::test_util::init_log_for_test();
    let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
    let l1 = new_table_with_density(&engine, 231, 100, 5, 5, 50);
    let l2 = new_table_with_density(&engine, 232, 0, 5, 5, 50);
    install_write_cf_tables(&engine, vec![(l1, 1), (l2, 2)]);
    let shard = engine.get_shard(1).unwrap();
    let data = shard.get_data();
    let (level, seed_id, _) = shard
        .find_tombstone_dense_level(&data, 100)
        .expect("expected hit");
    assert_eq!(level, 2, "picker walks deepest-first, L2 wins over L1");
    assert_eq!(seed_id, 232);
}

#[test]
fn test_find_tombstone_dense_level_excludes_bottom() {
    ::test_util::init_log_for_test();
    let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
    let only_bottom = new_table_with_density(&engine, 241, 0, 6, 4, 50);
    install_write_cf_tables(&engine, vec![(only_bottom, 3)]);
    let shard = engine.get_shard(1).unwrap();
    let data = shard.get_data();
    let hit = shard.find_tombstone_dense_level(&data, 100);
    assert!(hit.is_none(), "L1+ walk must exclude the bottom-most level");
}

#[test]
fn test_find_tombstone_dense_bottom_picks_dense_file() {
    ::test_util::init_log_for_test();
    let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
    let dense_bottom = new_table_with_density(&engine, 261, 0, 7, 3, 50);
    install_write_cf_tables(&engine, vec![(dense_bottom, 3)]);
    let shard = engine.get_shard(1).unwrap();
    let data = shard.get_data();
    let (seed_id, ratio) = shard
        .find_tombstone_dense_bottom_file(&data, 100)
        .expect("bottom picker should fire");
    assert_eq!(seed_id, 261);
    assert!(ratio >= 0.3);
}

#[test]
fn test_find_tombstone_dense_bottom_skips_above_safe_point() {
    ::test_util::init_log_for_test();
    let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
    let dense_bottom = new_table_with_density(&engine, 271, 0, 7, 3, 200);
    install_write_cf_tables(&engine, vec![(dense_bottom, 3)]);
    let shard = engine.get_shard(1).unwrap();
    let data = shard.get_data();
    let hit = shard.find_tombstone_dense_bottom_file(&data, 100);
    assert!(
        hit.is_none(),
        "bottom file with max_ts > gc must be skipped"
    );
}

#[test]
fn test_find_tombstone_dense_bottom_picks_highest_ratio() {
    ::test_util::init_log_for_test();
    let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
    let modest = new_table_with_density(&engine, 281, 0, 4, 6, 50);
    let extreme = new_table_with_density(&engine, 282, 100, 9, 1, 50);
    install_write_cf_tables(&engine, vec![(modest, 3), (extreme, 3)]);
    let shard = engine.get_shard(1).unwrap();
    let data = shard.get_data();
    let (seed_id, _) = shard
        .find_tombstone_dense_bottom_file(&data, 100)
        .expect("bottom picker should fire");
    assert_eq!(seed_id, 282, "picker prefers the densest bottom file");
}

#[test]
fn test_find_tombstone_dense_l0_empty_l0_returns_none() {
    ::test_util::init_log_for_test();
    let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
    let shard = engine.get_shard(1).unwrap();
    let data = shard.get_data();
    let hit = shard.find_tombstone_dense_l0(&data, 100);
    assert!(hit.is_none(), "empty L0 means no hit");
}

#[test]
fn test_try_set_tombstone_priority_yields_when_priority_held() {
    ::test_util::init_log_for_test();
    let (engine, _) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
    let shard = engine.get_shard(1).unwrap();
    // First call sets the priority.
    assert!(shard.try_set_tombstone_priority(TombstoneKind::L0, -1, 0.5));
    match shard.get_compaction_priority() {
        Some(CompactionPriority::TombstoneCompaction {
            kind: TombstoneKind::L0,
            cf,
            tombs_ratio,
        }) => {
            assert_eq!(cf, -1);
            assert!((tombs_ratio - 0.5).abs() < f64::EPSILON);
        }
        other => panic!("unexpected priority after first set: {:?}", other),
    }
    // Second call must yield (priority slot already occupied).
    assert!(!shard.try_set_tombstone_priority(TombstoneKind::Bottom, WRITE_CF as isize, 0.9));
    // Priority is unchanged.
    match shard.get_compaction_priority() {
        Some(CompactionPriority::TombstoneCompaction {
            kind: TombstoneKind::L0,
            ..
        }) => (),
        other => panic!("yield mode should keep the original priority: {:?}", other),
    }
}
