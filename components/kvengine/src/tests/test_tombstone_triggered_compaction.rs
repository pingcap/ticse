// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Unit tests for the file-GC-triggered compaction triggers
//! (`find_file_gc_candidate_level` / `find_file_gc_candidate_l0`), the L0
//! input picker (`pick_candidate_l0_input_indices`), and dispatch through
//! `Engine::compact`.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, atomic::Ordering},
};

use bytes::Bytes;
use tikv_util::time::Instant;
use txn_types::{ClusterGcStates, GcState};

use crate::{
    EXTRA_CF, Engine, LOCK_CF, Shard, WRITE_CF,
    compaction::CompactionPriority,
    file_gc_obsolete::FileGcObsoleteStats,
    shard::{ShardCf, ShardCfBuilder, ShardDataBuilder, ShardRange},
    table,
    table::{
        BIT_DELETE, ChecksumType, SnapVersion,
        columnar::ColumnarLevels,
        file::InMemFile,
        sstable::{BlockCache, L0Builder, L0Table, SsTable},
    },
    test_engine::new_test_engine_opt_with_custom_options,
    tests::{DEF_BLOCK_SIZE, TABLE_KEY_PREFIX, TestEngine},
};

fn new_engine_with_ratio(ratio: f64) -> TestEngine {
    ::test_util::init_log_for_test();
    let (engine, _) =
        new_test_engine_opt_with_custom_options(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX, |opts| {
            opts.set_file_gc_compaction_ratio(ratio);
            // Exercise the full file-GC behavior including the last-level (L3)
            // in-place rewrite. Production defaults this off for rolling-upgrade
            // safety; the gate itself is covered by the dedicated L3-gate tests.
            opts.set_file_gc_compaction_allow_l3(true);
        });
    engine
}

/// Build a single-version SST mixing PUT and DELETE records: `tomb_every`
/// of 1 = all tombstones, 2 = 50%, 0 = none. Every entry is stamped with
/// `max_ts`.
fn build_sst_with_tombs(
    engine: &TestEngine,
    id: u64,
    begin: usize,
    end: usize,
    max_ts: u64,
    tomb_every: usize,
) -> SsTable {
    let block_size = engine.opts.table_builder_options.block_size;
    let comp_tp = engine.opts.table_builder_options.compression_tps[0];
    let comp_lvl = engine.opts.table_builder_options.compression_lvl;

    let mut builder = table::sstable::builder::Builder::new(
        id,
        block_size,
        comp_tp,
        comp_lvl,
        ChecksumType::Crc32,
        None,
    );
    for i in begin..end {
        let key = engine.key_builder.i_to_inner_key(i);
        let is_tomb = tomb_every > 0 && i % tomb_every == 0;
        let val = if is_tomb {
            table::Value::new_with_meta_version(BIT_DELETE, max_ts, 0, &[])
        } else {
            let payload = key.as_ref().repeat(2);
            table::Value::new_with_meta_version(0, max_ts, 0, &payload)
        };
        builder.add(key.as_ref(), &val, None).unwrap();
    }
    let mut data_buf = Vec::new();
    builder.finish(0, &mut data_buf).unwrap();
    let data = Bytes::from(data_buf);
    let opts = crate::dfs::Options::default();
    let fs = engine.fs.as_ref();
    let runtime = fs.get_runtime();
    runtime.block_on(fs.create(id, data.clone(), opts)).unwrap();
    let file = InMemFile::new(id, data);
    SsTable::new(Arc::new(file), BlockCache::None, None).unwrap()
}

/// L0 counterpart of `build_sst_with_tombs`; entries go to WRITE_CF.
fn build_l0_with_tombs(
    engine: &TestEngine,
    id: u64,
    begin: usize,
    end: usize,
    max_ts: u64,
    tomb_every: usize,
) -> L0Table {
    let block_size = engine.opts.table_builder_options.block_size;
    let mut builder = L0Builder::new(id, block_size, max_ts.into(), ChecksumType::Crc32, None);
    for i in begin..end {
        let key = engine.key_builder.i_to_inner_key(i);
        let is_tomb = tomb_every > 0 && i % tomb_every == 0;
        let val = if is_tomb {
            table::Value::new_with_meta_version(BIT_DELETE, max_ts, 0, &[])
        } else {
            let payload = key.as_ref().repeat(2);
            table::Value::new_with_meta_version(0, max_ts, 0, &payload)
        };
        builder.add(WRITE_CF, key.as_ref(), &val, None).unwrap();
    }
    let (_, data) = builder.finish().unwrap();
    let opts = crate::dfs::Options::default();
    let fs = engine.fs.as_ref();
    let runtime = fs.get_runtime();
    runtime.block_on(fs.create(id, data.clone(), opts)).unwrap();
    let file = Arc::new(InMemFile::new(id, data));
    L0Table::new(file, BlockCache::None, false, None)
        .unwrap()
        .unwrap()
}

/// Build a write-cf-only split L0 (the flush-split shape): a plain SST
/// stamped with a snap version so its footer carries the split-L0 magic,
/// which is what makes `try_move_down_l0` consider it.
fn build_split_l0_with_tombs(
    engine: &TestEngine,
    id: u64,
    begin: usize,
    end: usize,
    max_ts: u64,
    tomb_every: usize,
) -> L0Table {
    let block_size = engine.opts.table_builder_options.block_size;
    let comp_tp = engine.opts.table_builder_options.compression_tps[0];
    let comp_lvl = engine.opts.table_builder_options.compression_lvl;
    let mut builder = table::sstable::builder::Builder::new(
        id,
        block_size,
        comp_tp,
        comp_lvl,
        ChecksumType::Crc32,
        None,
    );
    builder.set_snap_version(max_ts.into());
    for i in begin..end {
        let key = engine.key_builder.i_to_inner_key(i);
        let is_tomb = tomb_every > 0 && i % tomb_every == 0;
        let val = if is_tomb {
            table::Value::new_with_meta_version(BIT_DELETE, max_ts, 0, &[])
        } else {
            let payload = key.as_ref().repeat(2);
            table::Value::new_with_meta_version(0, max_ts, 0, &payload)
        };
        builder.add(key.as_ref(), &val, None).unwrap();
    }
    let mut data_buf = Vec::new();
    builder.finish(0, &mut data_buf).unwrap();
    let data = Bytes::from(data_buf);
    let opts = crate::dfs::Options::default();
    let fs = engine.fs.as_ref();
    let runtime = fs.get_runtime();
    runtime.block_on(fs.create(id, data.clone(), opts)).unwrap();
    let file = Arc::new(InMemFile::new(id, data));
    L0Table::new(file, BlockCache::None, true, None)
        .unwrap()
        .unwrap()
}

/// Six large disjoint lower-level SSTs whose total size dwarfs a small
/// candidate, to trip the overlap-bloat gate.
fn build_huge_lower_ssts(engine: &TestEngine, base_id: u64) -> Vec<SsTable> {
    (0..6u64)
        .map(|k| {
            let start = k as usize * 10000;
            build_sst_with_tombs(engine, base_id + k, start, start + 5000, 40, 0)
        })
        .collect()
}

/// Build an SST where every entry has two MVCC versions so `old_data_size() >
/// 0`. The newer version (max_ts) is written first; the older version
/// (max_ts - 1) follows as the old-section entry.
fn build_sst_with_old_versions(
    engine: &TestEngine,
    id: u64,
    begin: usize,
    end: usize,
    max_ts: u64,
) -> SsTable {
    let block_size = engine.opts.table_builder_options.block_size;
    let comp_tp = engine.opts.table_builder_options.compression_tps[0];
    let comp_lvl = engine.opts.table_builder_options.compression_lvl;

    let mut builder = table::sstable::builder::Builder::new(
        id,
        block_size,
        comp_tp,
        comp_lvl,
        ChecksumType::Crc32,
        None,
    );
    for i in begin..end {
        let key = engine.key_builder.i_to_inner_key(i);
        let payload = key.as_ref().repeat(2);
        // Newer version first (goes to the main block section).
        let newer = table::Value::new_with_meta_version(0, max_ts, 0, &payload);
        builder.add(key.as_ref(), &newer, None).unwrap();
        // Older version second (same inner key → routes to old-data section).
        let older = table::Value::new_with_meta_version(0, max_ts - 1, 0, &payload);
        builder.add(key.as_ref(), &older, None).unwrap();
    }
    let mut data_buf = Vec::new();
    builder.finish(0, &mut data_buf).unwrap();
    let data = Bytes::from(data_buf);
    let opts = crate::dfs::Options::default();
    let fs = engine.fs.as_ref();
    let runtime = fs.get_runtime();
    runtime.block_on(fs.create(id, data.clone(), opts)).unwrap();
    let file = InMemFile::new(id, data);
    SsTable::new(Arc::new(file), BlockCache::None, None).unwrap()
}

/// L0 counterpart of `build_sst_with_old_versions`.
fn build_l0_with_old_versions(
    engine: &TestEngine,
    id: u64,
    begin: usize,
    end: usize,
    max_ts: u64,
) -> L0Table {
    let block_size = engine.opts.table_builder_options.block_size;
    let mut builder = L0Builder::new(id, block_size, max_ts.into(), ChecksumType::Crc32, None);
    for i in begin..end {
        let key = engine.key_builder.i_to_inner_key(i);
        let payload = key.as_ref().repeat(2);
        let newer = table::Value::new_with_meta_version(0, max_ts, 0, &payload);
        builder.add(WRITE_CF, key.as_ref(), &newer, None).unwrap();
        let older = table::Value::new_with_meta_version(0, max_ts - 1, 0, &payload);
        builder.add(WRITE_CF, key.as_ref(), &older, None).unwrap();
    }
    let (_, data) = builder.finish().unwrap();
    let opts = crate::dfs::Options::default();
    let fs = engine.fs.as_ref();
    let runtime = fs.get_runtime();
    runtime.block_on(fs.create(id, data.clone(), opts)).unwrap();
    let file = Arc::new(InMemFile::new(id, data));
    L0Table::new(file, BlockCache::None, false, None)
        .unwrap()
        .unwrap()
}

/// Install the given layout into shard 1: L0 tables (older-first, like the
/// engine stores them) plus a `(level -> ssts)` WRITE_CF layout.
fn install_layout(
    engine: &TestEngine,
    l0_tables: Vec<L0Table>,
    write_cf: Vec<(usize, Vec<SsTable>)>,
) -> Arc<Shard> {
    let shard = engine.get_shard(1).unwrap();
    let mut write_cf_builder = ShardCfBuilder::new(WRITE_CF);
    for (level, ssts) in write_cf {
        for sst in ssts {
            write_cf_builder.add_table(sst, level);
        }
    }
    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_l0_tbls(l0_tables);
    builder.set_cfs([
        write_cf_builder.build(),
        ShardCf::new(LOCK_CF),
        ShardCf::new(EXTRA_CF),
    ]);
    builder.set_persisted_version(SnapVersion::new(100, 100));
    shard.set_data(builder.build());
    shard.refresh_estimated_size_and_entries();
    // `Engine::compact` bails unless the shard is active and initially
    // flushed; synthetic layouts must satisfy both.
    shard.initial_flushed.store(true, Ordering::Release);
    shard
}

/// Mark the given L0 tables as unconverted in shard 1's data.
fn mark_unconverted_l0s(engine: &TestEngine, l0s: Vec<L0Table>) {
    let shard = engine.get_shard(1).unwrap();
    let mut col_levels = ColumnarLevels::new();
    col_levels.unconverted_l0s = l0s;
    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_columnar_levels(col_levels);
    shard.set_data(builder.build());
}

/// Run `Engine::pick_candidate_l0_input_indices` against shard 1's current
/// data.
fn pick_l0_overlap_set(
    engine: &TestEngine,
    tombstone_candidate_id: u64,
    unconverted: &[u64],
) -> Option<Vec<usize>> {
    let shard = engine.get_shard(1).unwrap();
    let data = shard.get_data();
    let unconverted: HashSet<u64> = unconverted.iter().cloned().collect();
    Engine::pick_candidate_l0_input_indices(
        &data,
        tombstone_candidate_id,
        &unconverted,
        shard.tag(),
    )
}

/// Make `Engine::get_gc_safe_point` return `safe_point` for shard 1's
/// keyspace.
fn set_gc_safe_point(engine: &TestEngine, safe_point: u64) {
    let shard = engine.get_shard(1).unwrap();
    let keyspace_id = shard.range.keyspace_id;
    let now = Instant::now();
    let mut cluster_gc_states = ClusterGcStates::new(HashMap::default(), now);
    cluster_gc_states.keyspace_gc_states.insert(
        keyspace_id,
        GcState::new(
            keyspace_id,
            true,
            safe_point.into(),
            safe_point.into(),
            vec![],
            now,
        ),
    );
    engine.update_cluster_gc_states_cache(cluster_gc_states);
}

fn run_compact(
    engine: &TestEngine,
    shard: &Arc<Shard>,
) -> Option<crate::Result<kvenginepb::ChangeSet>> {
    let runtime = engine.fs.as_ref().get_runtime();
    runtime.block_on(engine.compact(shard.clone()))
}

// ---------------------------------------------------------------------------
// L1Plus trigger: find_file_gc_candidate_level (Tombstone driver)
// Order: hits, then gate-by-gate skips, then scan-scope rules.
// ---------------------------------------------------------------------------

#[test]
fn test_tombstone_candidate_level_basic() {
    let engine = new_engine_with_ratio(0.3);
    // Candidate at L2 with ~50% tombstones, max_ts below safe point.
    let tombstone_candidate = build_sst_with_tombs(&engine, 101, 0, 200, 50, 2);
    let lower = build_sst_with_tombs(&engine, 102, 0, 20, 40, 0);
    install_layout(
        &engine,
        vec![],
        vec![(2, vec![tombstone_candidate]), (3, vec![lower])],
    );
    let (level, tombs_ratio) = engine
        .get_shard(1)
        .unwrap()
        .find_file_gc_candidate_level(200)
        .expect("expected file-level tombstone hit");
    assert_eq!(level, 2);
    assert!(
        tombs_ratio >= 0.3,
        "tombs_ratio {} should pass threshold",
        tombs_ratio
    );
}

#[test]
fn test_tombstone_candidate_level_hits_when_lower_empty() {
    let engine = new_engine_with_ratio(0.3);
    // A tombstone-heavy L2 SST with no L3 overlap must still hit; the picker
    // side skips move-down so the merge actually drops tombstones.
    let tombstone_candidate = build_sst_with_tombs(&engine, 180, 0, 200, 50, 2);
    install_layout(&engine, vec![], vec![(2, vec![tombstone_candidate])]);
    let (level, tombs_ratio) = engine
        .get_shard(1)
        .unwrap()
        .find_file_gc_candidate_level(200)
        .expect("expected file-level tombstone hit on empty-lower");
    assert_eq!(level, 2);
    assert!(tombs_ratio >= 0.3);
}

#[test]
fn test_tombstone_candidate_level_skips_when_max_ts_too_new() {
    let engine = new_engine_with_ratio(0.3);
    // max_ts=200 > gc_safe_point=100.
    let tombstone_candidate = build_sst_with_tombs(&engine, 110, 0, 200, 200, 2);
    let lower = build_sst_with_tombs(&engine, 111, 0, 20, 40, 0);
    install_layout(
        &engine,
        vec![],
        vec![(2, vec![tombstone_candidate]), (3, vec![lower])],
    );
    assert!(
        engine
            .get_shard(1)
            .unwrap()
            .find_file_gc_candidate_level(100)
            .is_none()
    );
}

#[test]
fn test_tombstone_candidate_level_skips_when_ratio_below_threshold() {
    // Demand 40% — candidate has 25% tombstones (tomb_every=4).
    let engine = new_engine_with_ratio(0.4);
    let tombstone_candidate = build_sst_with_tombs(&engine, 120, 0, 400, 50, 4);
    let lower = build_sst_with_tombs(&engine, 121, 0, 20, 40, 0);
    install_layout(
        &engine,
        vec![],
        vec![(2, vec![tombstone_candidate]), (3, vec![lower])],
    );
    assert!(
        engine
            .get_shard(1)
            .unwrap()
            .find_file_gc_candidate_level(100)
            .is_none()
    );
}

#[test]
fn test_tombstone_candidate_level_overlap_bloat_skip() {
    let engine = new_engine_with_ratio(0.3);
    // Tiny candidate vs huge overlapping lower SSTs exceeds the overlap ratio
    // bound.
    let tombstone_candidate = build_sst_with_tombs(&engine, 150, 0, 60, 50, 2);
    let lower = build_huge_lower_ssts(&engine, 151);
    install_layout(
        &engine,
        vec![],
        vec![(2, vec![tombstone_candidate]), (3, lower)],
    );
    assert!(
        engine
            .get_shard(1)
            .unwrap()
            .find_file_gc_candidate_level(100)
            .is_none()
    );
}

#[test]
fn test_tombstone_candidate_level_prefers_deepest_level() {
    let engine = new_engine_with_ratio(0.3);
    // Candidates at L1 (100%), L2 (100%), and L3 (50%): deepest-first
    // scanning picks the last level even with the lowest ratio, so files
    // closest to the final dropping rewrite are cleared first.
    let tombstone_candidate_l1 = build_sst_with_tombs(&engine, 140, 0, 200, 50, 1);
    let tombstone_candidate_l2 = build_sst_with_tombs(&engine, 141, 500, 700, 50, 1);
    let tombstone_candidate_l3 = build_sst_with_tombs(&engine, 142, 1000, 1200, 50, 2);
    install_layout(
        &engine,
        vec![],
        vec![
            (1, vec![tombstone_candidate_l1]),
            (2, vec![tombstone_candidate_l2]),
            (3, vec![tombstone_candidate_l3]),
        ],
    );
    let (level, tombs_ratio) = engine
        .get_shard(1)
        .unwrap()
        .find_file_gc_candidate_level(100)
        .expect("expected hit");
    assert_eq!(level, 3, "deepest candidate level wins");
    assert!(
        (0.3..0.9).contains(&tombs_ratio),
        "the L3 candidate's ratio, not L1/L2's"
    );
}

#[test]
fn test_tombstone_candidate_level_finds_l1_candidate() {
    let engine = new_engine_with_ratio(0.3);
    // A candidate at L1 with clean L2/L3: L1 is scanned too (the lv2plus
    // counter is zero here, narrowing the scan to exactly L1) so the
    // move-down path can drain it.
    let tombstone_candidate_l1 = build_sst_with_tombs(&engine, 144, 0, 200, 50, 1);
    let lower_l2 = build_sst_with_tombs(&engine, 145, 0, 20, 40, 0);
    let lower_l3 = build_sst_with_tombs(&engine, 146, 0, 20, 40, 0);
    install_layout(
        &engine,
        vec![],
        vec![
            (1, vec![tombstone_candidate_l1]),
            (2, vec![lower_l2]),
            (3, vec![lower_l3]),
        ],
    );
    let (level, tombs_ratio) = engine
        .get_shard(1)
        .unwrap()
        .find_file_gc_candidate_level(100)
        .expect("expected L1 hit");
    assert_eq!(level, 1);
    assert!(tombs_ratio > 0.9);
}

#[test]
fn test_tombstone_candidate_level_hits_last_level() {
    let engine = new_engine_with_ratio(0.3);
    let shard = engine.get_shard(1).unwrap();
    let last_level = shard
        .get_data()
        .get_cf(WRITE_CF)
        .levels
        .last()
        .unwrap()
        .level;
    let tombstone_candidate = build_sst_with_tombs(&engine, 130, 0, 200, 50, 2);
    install_layout(
        &engine,
        vec![],
        vec![(last_level, vec![tombstone_candidate])],
    );
    let (level, tombs_ratio) = engine
        .get_shard(1)
        .unwrap()
        .find_file_gc_candidate_level(100)
        .expect("expected last-level tombstone hit");
    assert_eq!(level, last_level, "last level rewrites in place");
    assert!(tombs_ratio >= 0.3);
}

#[test]
fn test_tombstone_candidate_level_last_level_still_gated_by_max_ts() {
    let engine = new_engine_with_ratio(0.3);
    // The in-place rewrite drops tombstones outright, so the gc gate must
    // hold at the last level too: max_ts=200 > gc_safe_point=100.
    let tombstone_candidate = build_sst_with_tombs(&engine, 137, 0, 200, 200, 2);
    install_layout(&engine, vec![], vec![(3, vec![tombstone_candidate])]);
    assert!(
        engine
            .get_shard(1)
            .unwrap()
            .find_file_gc_candidate_level(100)
            .is_none()
    );
}

// ---------------------------------------------------------------------------
// L1Plus priority setter and tick yield gates
// ---------------------------------------------------------------------------

#[test]
fn test_try_set_tombstone_triggered_l1_plus_priority_yields_if_priority_set() {
    let engine = new_engine_with_ratio(0.3);
    let shard = engine.get_shard(1).unwrap();
    // First call wins.
    assert!(shard.try_set_file_gc_triggered_l1_plus_priority(2, 0.5));
    assert!(shard.has_compaction_priority());
    // Second call yields because priority is already set.
    assert!(!shard.try_set_file_gc_triggered_l1_plus_priority(2, 0.6));
}

// ---------------------------------------------------------------------------
// L0 trigger: find_file_gc_candidate_l0 (Tombstone driver) and priority setter
// ---------------------------------------------------------------------------

#[test]
fn test_tombstone_candidate_l0_basic() {
    let engine = new_engine_with_ratio(0.3);
    // 50% tombstones, max_ts <= safe_point.
    let l0 = build_l0_with_tombs(&engine, 201, 0, 200, 50, 2);
    install_layout(&engine, vec![l0], vec![]);
    let (file_id, ratio) = engine
        .get_shard(1)
        .unwrap()
        .find_file_gc_candidate_l0(100)
        .expect("expected L0 tombstone hit");
    assert_eq!(file_id, 201);
    assert!(ratio >= 0.3);
}

#[test]
fn test_tombstone_candidate_l0_picks_highest_ratio_across_files() {
    let engine = new_engine_with_ratio(0.3);
    // Expect the 100% tomb file (id=232) to win.
    let l0_a = build_l0_with_tombs(&engine, 230, 0, 200, 50, 3); // ~33%
    let l0_b = build_l0_with_tombs(&engine, 231, 500, 700, 50, 2); // 50%
    let l0_c = build_l0_with_tombs(&engine, 232, 1000, 1200, 50, 1); // 100%
    install_layout(&engine, vec![l0_a, l0_b, l0_c], vec![]);
    let (file_id, ratio) = engine
        .get_shard(1)
        .unwrap()
        .find_file_gc_candidate_l0(100)
        .expect("expected hit");
    assert_eq!(file_id, 232);
    assert!(ratio > 0.9);
}

#[test]
fn test_tombstone_candidate_l0_skips_when_max_ts_too_new() {
    let engine = new_engine_with_ratio(0.3);
    // max_ts=200 > gc_safe_point=100.
    let l0 = build_l0_with_tombs(&engine, 210, 0, 200, 200, 2);
    install_layout(&engine, vec![l0], vec![]);
    assert!(
        engine
            .get_shard(1)
            .unwrap()
            .find_file_gc_candidate_l0(100)
            .is_none()
    );
}

#[test]
fn test_tombstone_candidate_l0_skips_when_ratio_below_threshold() {
    let engine = new_engine_with_ratio(0.4);
    // 25% tombstones, below the 40% threshold.
    let l0 = build_l0_with_tombs(&engine, 220, 0, 400, 50, 4);
    install_layout(&engine, vec![l0], vec![]);
    assert!(
        engine
            .get_shard(1)
            .unwrap()
            .find_file_gc_candidate_l0(100)
            .is_none()
    );
}

#[test]
fn test_tombstone_candidate_l0_overlap_bloat_skip() {
    let engine = new_engine_with_ratio(0.3);
    // 100% tombstone L0 candidate sitting under a huge L1 file: its
    // tombstones are spread thin across the keyspace, so the early merge
    // buys little scan speedup and would pull all that L1 data in.
    let l0 = build_l0_with_tombs(&engine, 240, 0, 60, 50, 1);
    let l1 = build_huge_lower_ssts(&engine, 241);
    install_layout(&engine, vec![l0], vec![(1, l1)]);
    assert!(
        engine
            .get_shard(1)
            .unwrap()
            .find_file_gc_candidate_l0(100)
            .is_none()
    );
}

#[test]
fn test_tombstone_candidate_l0_hits_with_small_l1_overlap() {
    let engine = new_engine_with_ratio(0.3);
    // A small L1 overlap stays under the gate: the candidate still hits.
    let l0 = build_l0_with_tombs(&engine, 245, 0, 200, 50, 2);
    let l1 = build_sst_with_tombs(&engine, 246, 0, 20, 40, 0);
    install_layout(&engine, vec![l0], vec![(1, vec![l1])]);
    let (file_id, ratio) = engine
        .get_shard(1)
        .unwrap()
        .find_file_gc_candidate_l0(100)
        .expect("expected hit despite small L1 overlap");
    assert_eq!(file_id, 245);
    assert!(ratio >= 0.3);
}

#[test]
fn test_tombstone_candidate_l0_skips_unconverted_candidates() {
    let engine = new_engine_with_ratio(0.3);
    // The higher-ratio file (100%) is unconverted, so the converted 50% file
    // wins: an unconverted candidate would only make the picker bail every tick
    // until conversion finishes.
    let unconverted = build_l0_with_tombs(&engine, 250, 0, 200, 50, 1);
    let converted = build_l0_with_tombs(&engine, 251, 1000, 1200, 50, 2);
    install_layout(&engine, vec![unconverted.clone(), converted], vec![]);
    mark_unconverted_l0s(&engine, vec![unconverted]);
    let (file_id, ratio) = engine
        .get_shard(1)
        .unwrap()
        .find_file_gc_candidate_l0(100)
        .expect("converted candidate should hit");
    assert_eq!(file_id, 251);
    assert!((0.3..0.9).contains(&ratio), "the 50% converted file wins");
}

#[test]
fn test_try_set_tombstone_triggered_l0_priority_yields_if_priority_set() {
    let engine = new_engine_with_ratio(0.3);
    let shard = engine.get_shard(1).unwrap();
    // First call wins.
    assert!(shard.try_set_file_gc_triggered_l0_priority(42, 0.5));
    assert!(shard.has_compaction_priority());
    // Second call yields.
    assert!(!shard.try_set_file_gc_triggered_l0_priority(43, 0.6));
}

// ---------------------------------------------------------------------------
// L0 input picker: the candidate's overlap set, nothing more.
// Order: overlap set shapes, then race/skip cases, then L1-independence.
// ---------------------------------------------------------------------------

#[test]
fn test_l0_overlap_set_single_tombstone_candidate_no_neighbors() {
    let engine = new_engine_with_ratio(0.3);
    let l0 = build_l0_with_tombs(&engine, 300, 0, 200, 50, 2);
    install_layout(&engine, vec![l0], vec![]);
    let indices = pick_l0_overlap_set(&engine, 300, &[]).expect("expected overlap set");
    assert_eq!(indices, vec![0]);
}

#[test]
fn test_l0_overlap_set_chain_overlap() {
    let engine = new_engine_with_ratio(0.3);
    // A=[0,100), B=[50,150), C=[120,200); candidate=B pulls in A and C.
    let l0_a = build_l0_with_tombs(&engine, 310, 0, 100, 50, 2);
    let l0_b = build_l0_with_tombs(&engine, 311, 50, 150, 50, 2);
    let l0_c = build_l0_with_tombs(&engine, 312, 120, 200, 50, 2);
    install_layout(&engine, vec![l0_a, l0_b, l0_c], vec![]);
    let indices = pick_l0_overlap_set(&engine, 311, &[]).expect("expected overlap set");
    assert_eq!(indices, vec![0, 1, 2]);
}

#[test]
fn test_l0_overlap_set_excludes_non_overlapping() {
    let engine = new_engine_with_ratio(0.3);
    // Two disjoint L0; overlap set stays {candidate}.
    let l0_a = build_l0_with_tombs(&engine, 320, 0, 100, 50, 2);
    let l0_b = build_l0_with_tombs(&engine, 321, 5000, 5100, 50, 2);
    install_layout(&engine, vec![l0_a, l0_b], vec![]);
    let indices = pick_l0_overlap_set(&engine, 320, &[]).expect("expected overlap set");
    assert_eq!(indices, vec![0]);
}

#[test]
fn test_l0_overlap_set_returns_none_if_tombstone_candidate_missing() {
    let engine = new_engine_with_ratio(0.3);
    let l0 = build_l0_with_tombs(&engine, 330, 0, 200, 50, 2);
    install_layout(&engine, vec![l0], vec![]);
    let indices = pick_l0_overlap_set(&engine, 9999, &[]); // wrong id
    assert!(
        indices.is_none(),
        "tombstone candidate missing should return None"
    );
}

#[test]
fn test_l0_overlap_set_skips_unconverted_tombstone_candidate() {
    let engine = new_engine_with_ratio(0.3);
    let l0 = build_l0_with_tombs(&engine, 340, 0, 200, 50, 2);
    install_layout(&engine, vec![l0], vec![]);
    let indices = pick_l0_overlap_set(&engine, 340, &[340]);
    assert!(
        indices.is_none(),
        "unconverted tombstone candidate should return None to avoid recompacting before columnar finishes"
    );
}

#[test]
fn test_l0_overlap_set_defers_when_unconverted_neighbor_overlaps() {
    let engine = new_engine_with_ratio(0.3);
    // The overlapping neighbor (351) is unconverted. Leaving it out could
    // strand an older version of a overlap set key in L0 while the overlap set
    // moves a newer one to L1, so the pick must defer to the next tick
    // instead of compacting around it.
    let l0_a = build_l0_with_tombs(&engine, 350, 0, 100, 50, 2);
    let l0_b = build_l0_with_tombs(&engine, 351, 50, 150, 60, 2);
    install_layout(&engine, vec![l0_a, l0_b], vec![]);
    let indices = pick_l0_overlap_set(&engine, 350, &[351]);
    assert!(
        indices.is_none(),
        "overlapping unconverted neighbor must defer the pick"
    );
}

#[test]
fn test_l0_overlap_set_proceeds_when_unconverted_neighbor_disjoint() {
    let engine = new_engine_with_ratio(0.3);
    // A disjoint unconverted L0 holds no versions of any overlap set key, so
    // the candidate compacts alone.
    let l0_a = build_l0_with_tombs(&engine, 360, 0, 100, 50, 2);
    let l0_b = build_l0_with_tombs(&engine, 361, 5000, 5100, 60, 2);
    install_layout(&engine, vec![l0_a, l0_b], vec![]);
    let indices =
        pick_l0_overlap_set(&engine, 360, &[361]).expect("disjoint unconverted must not block");
    assert_eq!(indices, vec![0]);
}

#[test]
fn test_l0_overlap_set_ignores_l1_layout() {
    let engine = new_engine_with_ratio(0.3);
    // Candidate L0=[0,100); L1 files both overlapping ([0,100)) and adjacent
    // ([200,500)). The L0 input set is decided by L0 overlap only — L1
    // overlap joins the compaction later via `multi_cfs_l1_tbls`, never by
    // pulling extra L0s in.
    let tombstone_candidate_l0 = build_l0_with_tombs(&engine, 400, 0, 100, 50, 2);
    let l1a = build_sst_with_tombs(&engine, 402, 0, 100, 30, 0);
    let l1b = build_sst_with_tombs(&engine, 403, 200, 500, 30, 0);
    install_layout(
        &engine,
        vec![tombstone_candidate_l0],
        vec![(1, vec![l1a, l1b])],
    );
    let indices = pick_l0_overlap_set(&engine, 400, &[]).expect("expected overlap set");
    assert_eq!(indices, vec![0]);
}

#[test]
fn test_l0_overlap_set_excludes_disjoint_l0_despite_wide_l1() {
    let engine = new_engine_with_ratio(0.3);
    // Candidate L0=[0,100), far L0=[400,500), one L1=[0,600) covering both.
    // The far L0 shares no key with the candidate, so it stays out even
    // though the same L1 file overlaps both.
    let tombstone_candidate_l0 = build_l0_with_tombs(&engine, 430, 0, 100, 50, 2);
    let far_l0 = build_l0_with_tombs(&engine, 431, 400, 500, 50, 2);
    let l1_wide = build_sst_with_tombs(&engine, 432, 0, 600, 30, 0);
    install_layout(
        &engine,
        vec![tombstone_candidate_l0, far_l0],
        vec![(1, vec![l1_wide])],
    );
    let indices = pick_l0_overlap_set(&engine, 430, &[]).expect("expected overlap set");
    assert_eq!(indices, vec![0], "disjoint far L0 must stay out of the set");
}

// ---------------------------------------------------------------------------
// Dispatch: Engine::compact end to end with tombstone/size-driven priorities
// ---------------------------------------------------------------------------

#[test]
fn test_compact_dispatch_tombstone_l1_plus_rewrites_candidate() {
    let engine = new_engine_with_ratio(0.3);
    // 50% tombstone candidate at L2 with a small L3 overlap, gc-able.
    let tombstone_candidate = build_sst_with_tombs(&engine, 401, 0, 200, 50, 2);
    let lower = build_sst_with_tombs(&engine, 402, 0, 20, 40, 0);
    let shard = install_layout(
        &engine,
        vec![],
        vec![(2, vec![tombstone_candidate]), (3, vec![lower])],
    );
    set_gc_safe_point(&engine, 100);
    let (level, tombs_ratio) = shard
        .find_file_gc_candidate_level(100)
        .expect("expected tombstone candidate level");
    assert!(shard.try_set_file_gc_triggered_l1_plus_priority(level, tombs_ratio));
    let cs = run_compact(&engine, &shard)
        .expect("compaction picked")
        .expect("compaction succeeded");
    let comp = cs.get_compaction();
    assert!(comp.get_top_deletes().contains(&401));
    assert!(comp.get_bottom_deletes().contains(&402));
    // Rewritten, not moved down: no output table reuses the candidate id.
    assert!(comp.get_table_creates().iter().all(|t| t.get_id() != 401));
}

#[test]
fn test_compact_dispatch_tombstone_l1_plus_returns_none_when_candidate_gone() {
    let engine = new_engine_with_ratio(0.3);
    // 25% tombstones — below the 0.3 threshold, so the pick-time re-check
    // finds no qualifying candidate even though the priority says tombstone-driven
    // (simulates the candidate being compacted away between tick and pick).
    let upper = build_sst_with_tombs(&engine, 411, 0, 400, 50, 4);
    let lower = build_sst_with_tombs(&engine, 412, 0, 20, 40, 0);
    let shard = install_layout(&engine, vec![], vec![(2, vec![upper]), (3, vec![lower])]);
    set_gc_safe_point(&engine, 100);
    assert!(shard.try_set_file_gc_triggered_l1_plus_priority(2, 0.5));
    assert!(run_compact(&engine, &shard).is_none());
}

#[test]
fn test_compact_dispatch_tombstone_l1_plus_lower_empty_skips_move_down() {
    let engine = new_engine_with_ratio(0.3);
    // All-tombstone candidate at L2 with empty L3: move-down must be skipped so
    // the rewrite drops every tombstone instead of sliding them to L3.
    let tombstone_candidate = build_sst_with_tombs(&engine, 421, 0, 200, 50, 1);
    let shard = install_layout(&engine, vec![], vec![(2, vec![tombstone_candidate])]);
    set_gc_safe_point(&engine, 100);
    assert!(shard.try_set_file_gc_triggered_l1_plus_priority(2, 1.0));
    let cs = run_compact(&engine, &shard)
        .expect("compaction picked")
        .expect("compaction succeeded");
    let comp = cs.get_compaction();
    assert!(comp.get_top_deletes().contains(&421));
    // Everything was a gc-able tombstone, so the rewrite produces nothing.
    assert!(comp.get_table_creates().is_empty());
}

#[test]
fn test_compact_dispatch_tombstone_last_level_rewrites_in_place() {
    let engine = new_engine_with_ratio(0.3);
    // An all-tombstone, gc-able candidate already at the last level. There is
    // no level below it, so the trigger rewrites it in place: the request is
    // encoded as a plain L1Plus at `last_level - 1` with an empty upper slot
    // and the candidate in the bottom slot, so the output lands back at the
    // last level and the rewrite drops every tombstone.
    let last_level = engine
        .get_shard(1)
        .unwrap()
        .get_data()
        .get_cf(WRITE_CF)
        .levels
        .last()
        .unwrap()
        .level;
    let tombstone_candidate = build_sst_with_tombs(&engine, 701, 0, 200, 50, 1);
    let shard = install_layout(
        &engine,
        vec![],
        vec![(last_level, vec![tombstone_candidate])],
    );
    set_gc_safe_point(&engine, 100);
    let (level, tombs_ratio) = shard
        .find_file_gc_candidate_level(100)
        .expect("expected last-level tombstone hit");
    assert_eq!(level, last_level);
    assert!(shard.try_set_file_gc_triggered_l1_plus_priority(level, tombs_ratio));
    let cs = run_compact(&engine, &shard)
        .expect("compaction picked")
        .expect("compaction succeeded");
    let comp = cs.get_compaction();
    // In-place encoding: empty upper (top) slot, candidate in the bottom slot,
    // routed at last_level - 1 so the output writes back to the last level.
    assert!(comp.get_top_deletes().is_empty());
    assert!(comp.get_bottom_deletes().contains(&701));
    assert_eq!(comp.get_level() as usize, last_level - 1);
    // Every entry was a gc-able tombstone, so the in-place rewrite drops them
    // all and produces no output table.
    assert!(comp.get_table_creates().is_empty());
}

#[test]
fn test_compact_dispatch_size_driven_l1_plus_moves_down_when_lower_empty() {
    let engine = new_engine_with_ratio(0.3);
    let upper = build_sst_with_tombs(&engine, 431, 0, 200, 50, 0);
    let shard = install_layout(&engine, vec![], vec![(2, vec![upper])]);
    {
        let mut priority = shard.compaction_priority.write().unwrap();
        *priority = Some(CompactionPriority::L1Plus {
            cf: WRITE_CF as isize,
            level: 2,
            score: 1.5,
            file_gc: false,
        });
    }
    let cs = run_compact(&engine, &shard)
        .expect("compaction picked")
        .expect("compaction succeeded");
    let comp = cs.get_compaction();
    // Size-driven trigger with empty lower overlap keeps the move-down fast
    // path: the upper table id is preserved in table_creates.
    assert!(comp.get_top_deletes().contains(&431));
    assert!(comp.get_table_creates().iter().any(|t| t.get_id() == 431));
}

#[test]
fn test_compact_dispatch_tombstone_l0_compacts_candidate_overlap_set() {
    let engine = new_engine_with_ratio(0.3);
    // A=[0,100) overlaps B=[50,150); C=[5000,5100) is disjoint and must stay
    // out of the tombstone-driven input set. Distinct max_ts per table so
    // overlapping keys never collide on the same version.
    let l0_a = build_l0_with_tombs(&engine, 501, 0, 100, 50, 2);
    let l0_b = build_l0_with_tombs(&engine, 502, 50, 150, 60, 2);
    let l0_c = build_l0_with_tombs(&engine, 503, 5000, 5100, 50, 2);
    let shard = install_layout(&engine, vec![l0_a, l0_b, l0_c], vec![]);
    set_gc_safe_point(&engine, 100);
    let (tombstone_candidate_id, ratio) = shard
        .find_file_gc_candidate_l0(100)
        .expect("expected tombstone candidate L0");
    assert!(shard.try_set_file_gc_triggered_l0_priority(tombstone_candidate_id, ratio));
    let cs = run_compact(&engine, &shard)
        .expect("compaction picked")
        .expect("compaction succeeded");
    let comp = cs.get_compaction();
    assert!(comp.get_top_deletes().contains(&501));
    assert!(comp.get_top_deletes().contains(&502));
    assert!(!comp.get_top_deletes().contains(&503));
}

#[test]
fn test_compact_dispatch_tombstone_l0_moves_down_movable_candidate() {
    let engine = new_engine_with_ratio(0.3);
    // Write-cf-only tombstone candidate with empty L1: the L0 rewrite keeps
    // every tombstone anyway, so the metadata-only move-down reaches the
    // same end state for free and the L1 trigger picks the file up there.
    let candidate = build_split_l0_with_tombs(&engine, 801, 0, 200, 50, 2);
    let shard = install_layout(&engine, vec![candidate], vec![]);
    set_gc_safe_point(&engine, 100);
    let (candidate_id, ratio) = shard
        .find_file_gc_candidate_l0(100)
        .expect("expected tombstone candidate L0");
    assert_eq!(candidate_id, 801);
    assert!(shard.try_set_file_gc_triggered_l0_priority(candidate_id, ratio));
    let cs = run_compact(&engine, &shard)
        .expect("compaction picked")
        .expect("compaction succeeded");
    let comp = cs.get_compaction();
    assert_eq!(comp.get_level(), 0);
    assert!(comp.get_top_deletes().contains(&801));
    // Metadata-only: the same file id is re-created at L1.
    assert!(
        comp.get_table_creates()
            .iter()
            .any(|t| t.get_id() == 801 && t.get_level() == 1)
    );
}

#[test]
fn test_compact_dispatch_tombstone_l0_l1_overlap_falls_back_to_rewrite() {
    let engine = new_engine_with_ratio(0.3);
    // The split candidate sits on overlapping L1 data: not movable, so the
    // trigger falls back to the rewrite that merges the L1 overlap in.
    let candidate = build_split_l0_with_tombs(&engine, 811, 0, 200, 50, 2);
    let l1 = build_sst_with_tombs(&engine, 812, 0, 20, 40, 0);
    let shard = install_layout(&engine, vec![candidate], vec![(1, vec![l1])]);
    set_gc_safe_point(&engine, 100);
    let (candidate_id, ratio) = shard
        .find_file_gc_candidate_l0(100)
        .expect("expected tombstone candidate L0");
    assert_eq!(candidate_id, 811);
    assert!(shard.try_set_file_gc_triggered_l0_priority(candidate_id, ratio));
    let cs = run_compact(&engine, &shard)
        .expect("compaction picked")
        .expect("compaction succeeded");
    let comp = cs.get_compaction();
    assert!(comp.get_top_deletes().contains(&811));
    assert!(comp.get_bottom_deletes().contains(&812));
    // Rewritten, not moved: no output reuses the candidate id.
    assert!(comp.get_table_creates().iter().all(|t| t.get_id() != 811));
}

#[test]
fn test_compact_dispatch_tombstone_l0_bystander_move_down_not_adopted() {
    let engine = new_engine_with_ratio(0.3);
    // The candidate is pinned by L1 overlap while a distant split L0 is
    // movable: the trigger must not spend the round moving the bystander —
    // the candidate's rewrite runs instead.
    let candidate = build_split_l0_with_tombs(&engine, 821, 0, 200, 50, 2);
    let bystander = build_split_l0_with_tombs(&engine, 822, 5000, 5100, 60, 0);
    let l1 = build_sst_with_tombs(&engine, 823, 0, 20, 40, 0);
    let shard = install_layout(&engine, vec![candidate, bystander], vec![(1, vec![l1])]);
    set_gc_safe_point(&engine, 100);
    let (candidate_id, ratio) = shard
        .find_file_gc_candidate_l0(100)
        .expect("expected tombstone candidate L0");
    assert_eq!(candidate_id, 821);
    assert!(shard.try_set_file_gc_triggered_l0_priority(candidate_id, ratio));
    let cs = run_compact(&engine, &shard)
        .expect("compaction picked")
        .expect("compaction succeeded");
    let comp = cs.get_compaction();
    // Rewrite of the candidate, not a move-down of the bystander.
    assert!(comp.get_top_deletes().contains(&821));
    assert!(!comp.get_top_deletes().contains(&822));
    assert!(comp.get_table_creates().iter().all(|t| t.get_id() != 821));
}

#[test]
fn test_compact_dispatch_size_driven_l0_all_path() {
    let engine = new_engine_with_ratio(0.3);
    // Two L0 tables plus an overlapping WRITE_CF L1 table: the L1 overlap
    // blocks the move-down fast path, so the all-L0 input collection runs and
    // pulls the L1 table into the compaction.
    let l0_a = build_l0_with_tombs(&engine, 521, 0, 100, 50, 2);
    let l0_b = build_l0_with_tombs(&engine, 522, 0, 100, 60, 2);
    let l1 = build_sst_with_tombs(&engine, 524, 0, 100, 40, 0);
    let shard = install_layout(&engine, vec![l0_a, l0_b], vec![(1, vec![l1])]);
    set_gc_safe_point(&engine, 100);
    {
        let mut priority = shard.compaction_priority.write().unwrap();
        *priority = Some(CompactionPriority::L0 {
            score: 2.0,
            file_candidate: None,
        });
    }
    let cs = run_compact(&engine, &shard)
        .expect("compaction picked")
        .expect("compaction succeeded");
    let comp = cs.get_compaction();
    assert!(comp.get_top_deletes().contains(&521));
    assert!(comp.get_top_deletes().contains(&522));
    assert!(comp.get_bottom_deletes().contains(&524));
}

#[test]
fn test_compact_dispatch_tombstone_l1_moves_down_when_l2_empty() {
    let engine = new_engine_with_ratio(0.3);
    // An L1 candidate with empty L2: above last_level-1 the tombstone-driven
    // trigger takes the metadata-only move-down so the next tick re-picks
    // the file at L2 for the final dropping rewrite.
    let tombstone_candidate = build_sst_with_tombs(&engine, 601, 0, 200, 50, 2);
    let shard = install_layout(&engine, vec![], vec![(1, vec![tombstone_candidate])]);
    set_gc_safe_point(&engine, 100);
    let (level, tombs_ratio) = shard
        .find_file_gc_candidate_level(100)
        .expect("expected L1 hit");
    assert_eq!(level, 1);
    assert!(shard.try_set_file_gc_triggered_l1_plus_priority(level, tombs_ratio));
    let cs = run_compact(&engine, &shard)
        .expect("compaction picked")
        .expect("compaction succeeded");
    let comp = cs.get_compaction();
    assert!(comp.get_top_deletes().contains(&601));
    // Metadata-only move-down: the same table id is re-created at L2.
    assert!(
        comp.get_table_creates()
            .iter()
            .any(|t| t.get_id() == 601 && t.get_level() == 2)
    );
}

#[test]
fn test_compact_dispatch_tombstone_l1_with_l2_overlap_rewrites() {
    let engine = new_engine_with_ratio(0.3);
    // An L1 candidate overlapping an L2 file: move-down is impossible, so the
    // trigger rewrites L1+L2 into L2. L3 is empty, so the rewrite drops the
    // tombstones right here.
    let tombstone_candidate = build_sst_with_tombs(&engine, 611, 0, 200, 50, 1);
    let lower = build_sst_with_tombs(&engine, 612, 0, 20, 40, 0);
    let shard = install_layout(
        &engine,
        vec![],
        vec![(1, vec![tombstone_candidate]), (2, vec![lower])],
    );
    set_gc_safe_point(&engine, 100);
    let (level, tombs_ratio) = shard
        .find_file_gc_candidate_level(100)
        .expect("expected L1 hit");
    assert_eq!(level, 1);
    assert!(shard.try_set_file_gc_triggered_l1_plus_priority(level, tombs_ratio));
    let cs = run_compact(&engine, &shard)
        .expect("compaction picked")
        .expect("compaction succeeded");
    let comp = cs.get_compaction();
    assert!(comp.get_top_deletes().contains(&611));
    assert!(comp.get_bottom_deletes().contains(&612));
    // Rewritten, not moved down: no output table reuses the candidate id.
    assert!(comp.get_table_creates().iter().all(|t| t.get_id() != 611));
}

// The crown-jewel correctness pair: a file-gc merge must KEEP the latest
// obsolete tombstone while a deeper level still overlaps the input (dropping
// it would resurrect any older value the deeper level shadows), and may only
// DROP it once nothing deeper overlaps. Both inputs are all-tombstone and
// gc-able, so the keep/drop decision shows up as output emptiness, and the only
// difference between the two tests is whether a deeper (L3) file overlaps.

#[test]
fn test_compact_dispatch_tombstone_keeps_tombstones_when_deeper_level_overlaps() {
    let engine = new_engine_with_ratio(0.3);
    // L1 all-tombstone candidate, overlapping all-tombstone L2 (forces a merge,
    // not a move-down), and an overlapping L3. The L1->L2 merge sees a deeper
    // (L3) overlap, so keep_latest_obsolete_tombstone must be set: the latest
    // tombstones survive into the output rather than being dropped.
    let candidate = build_sst_with_tombs(&engine, 941, 0, 200, 50, 1);
    let l2 = build_sst_with_tombs(&engine, 942, 0, 200, 40, 1);
    let l3 = build_sst_with_tombs(&engine, 943, 0, 200, 30, 1);
    let shard = install_layout(
        &engine,
        vec![],
        vec![(1, vec![candidate]), (2, vec![l2]), (3, vec![l3])],
    );
    set_gc_safe_point(&engine, 100);
    assert!(shard.try_set_file_gc_triggered_l1_plus_priority(1, 1.0));
    let cs = run_compact(&engine, &shard)
        .expect("compaction picked")
        .expect("compaction succeeded");
    let comp = cs.get_compaction();
    assert!(comp.get_top_deletes().contains(&941));
    assert!(
        !comp.get_table_creates().is_empty(),
        "tombstones must be kept while a deeper level overlaps"
    );
}

#[test]
fn test_compact_dispatch_tombstone_drops_tombstones_when_no_deeper_overlap() {
    let engine = new_engine_with_ratio(0.3);
    // Same all-tombstone L1+L2 merge but with no L3: nothing deeper overlaps,
    // so the obsolete tombstones are dropped and the all-tombstone input
    // produces no output. This isolates the keep flag against the test above.
    let candidate = build_sst_with_tombs(&engine, 951, 0, 200, 50, 1);
    let l2 = build_sst_with_tombs(&engine, 952, 0, 200, 40, 1);
    let shard = install_layout(&engine, vec![], vec![(1, vec![candidate]), (2, vec![l2])]);
    set_gc_safe_point(&engine, 100);
    assert!(shard.try_set_file_gc_triggered_l1_plus_priority(1, 1.0));
    let cs = run_compact(&engine, &shard)
        .expect("compaction picked")
        .expect("compaction succeeded");
    let comp = cs.get_compaction();
    assert!(comp.get_top_deletes().contains(&951));
    assert!(
        comp.get_table_creates().is_empty(),
        "obsolete tombstones must drop when nothing deeper overlaps"
    );
}

#[test]
fn test_compact_dispatch_size_driven_l1_plus_expands_to_neighbors() {
    let engine = new_engine_with_ratio(0.3);
    // Three L2 tables with the middle one largest and no L3 overlap: the
    // size-driven pick seeds on the middle table (max upper/lower ratio) and
    // the shared expansion pulls in both neighbors before the move-down.
    let left = build_sst_with_tombs(&engine, 621, 0, 50, 50, 0);
    let mid = build_sst_with_tombs(&engine, 622, 100, 400, 50, 0);
    let right = build_sst_with_tombs(&engine, 623, 450, 500, 50, 0);
    let shard = install_layout(&engine, vec![], vec![(2, vec![left, mid, right])]);
    {
        let mut priority = shard.compaction_priority.write().unwrap();
        *priority = Some(CompactionPriority::L1Plus {
            cf: WRITE_CF as isize,
            level: 2,
            score: 1.5,
            file_gc: false,
        });
    }
    let cs = run_compact(&engine, &shard)
        .expect("compaction picked")
        .expect("compaction succeeded");
    let comp = cs.get_compaction();
    for id in [621, 622, 623] {
        assert!(
            comp.get_top_deletes().contains(&id),
            "expansion should include table {}",
            id
        );
    }
}

#[test]
fn test_compact_dispatch_tombstone_l1_plus_skips_candidate_above_safe_point_at_pick() {
    let engine = new_engine_with_ratio(0.3);
    // The only candidate's max_ts is above the safe point at pick time (the
    // safe point can regress between tick and pick): no candidate, no compaction.
    let upper = build_sst_with_tombs(&engine, 631, 0, 200, 300, 2);
    let lower = build_sst_with_tombs(&engine, 632, 0, 20, 40, 0);
    let shard = install_layout(&engine, vec![], vec![(2, vec![upper]), (3, vec![lower])]);
    set_gc_safe_point(&engine, 100);
    assert!(shard.try_set_file_gc_triggered_l1_plus_priority(2, 0.5));
    assert!(run_compact(&engine, &shard).is_none());
}

#[test]
fn test_compact_dispatch_tombstone_l1_plus_skips_overlap_bloat_at_pick() {
    let engine = new_engine_with_ratio(0.3);
    // The candidate passes the ratio gate but its L3 overlap dwarfs it: the
    // pick-time overlap-bloat re-check must bail instead of compacting.
    let tombstone_candidate = build_sst_with_tombs(&engine, 641, 0, 60, 50, 1);
    let lower = build_huge_lower_ssts(&engine, 642);
    let shard = install_layout(
        &engine,
        vec![],
        vec![(2, vec![tombstone_candidate]), (3, lower)],
    );
    set_gc_safe_point(&engine, 100);
    assert!(shard.try_set_file_gc_triggered_l1_plus_priority(2, 1.0));
    assert!(run_compact(&engine, &shard).is_none());
}

// ---------------------------------------------------------------------------
// Dispatch: last-level in-place rewrite
// ---------------------------------------------------------------------------

#[test]
fn test_compact_dispatch_tombstone_last_level_inplace_rewrites_candidate() {
    let engine = new_engine_with_ratio(0.3);
    // 50% tombstone candidate at the last level: the rewrite reuses the L1Plus
    // wire format with the candidate in the bottom slot so the output lands back
    // at L3 and older remote compactors handle the request as-is.
    let tombstone_candidate = build_sst_with_tombs(&engine, 701, 0, 200, 50, 2);
    let shard = install_layout(&engine, vec![], vec![(3, vec![tombstone_candidate])]);
    set_gc_safe_point(&engine, 100);
    let (level, tombs_ratio) = shard
        .find_file_gc_candidate_level(100)
        .expect("expected last-level hit");
    assert_eq!(level, 3);
    assert!(shard.try_set_file_gc_triggered_l1_plus_priority(level, tombs_ratio));
    let cs = run_compact(&engine, &shard)
        .expect("compaction picked")
        .expect("compaction succeeded");
    let comp = cs.get_compaction();
    // In-place encoding: empty upper slot, candidate in the bottom slot, level
    // encoded as last_level - 1 so the output level is the last level again.
    assert_eq!(comp.get_level(), 2);
    assert!(comp.get_top_deletes().is_empty());
    assert!(comp.get_bottom_deletes().contains(&701));
    // Rewritten, not moved down: fresh output files stay at the last level.
    assert!(!comp.get_table_creates().is_empty());
    for t in comp.get_table_creates() {
        assert_eq!(t.get_level(), 3);
        assert_ne!(t.get_id(), 701);
    }
}

#[test]
fn test_compact_dispatch_tombstone_last_level_inplace_drops_all_tombstones() {
    let engine = new_engine_with_ratio(0.3);
    // All-tombstone last-level file: with nothing below the last level the
    // rewrite drops every record and produces no output at all.
    let tombstone_candidate = build_sst_with_tombs(&engine, 711, 0, 200, 50, 1);
    let shard = install_layout(&engine, vec![], vec![(3, vec![tombstone_candidate])]);
    set_gc_safe_point(&engine, 100);
    let (level, tombs_ratio) = shard
        .find_file_gc_candidate_level(100)
        .expect("expected last-level hit");
    assert_eq!(level, 3);
    assert!(tombs_ratio > 0.9);
    assert!(shard.try_set_file_gc_triggered_l1_plus_priority(level, tombs_ratio));
    let cs = run_compact(&engine, &shard)
        .expect("compaction picked")
        .expect("compaction succeeded");
    let comp = cs.get_compaction();
    assert!(comp.get_top_deletes().is_empty());
    assert!(comp.get_bottom_deletes().contains(&711));
    assert!(comp.get_table_creates().is_empty());
}

// ---------------------------------------------------------------------------
// Rolling-upgrade compatibility: the `file_gc_compaction_allow_l3` gate must
// stop the producer from emitting the empty change set that crashes a peer
// whose `is_move_down` lacks the empty-`top_deletes` guard.
// ---------------------------------------------------------------------------

/// The legacy `is_move_down` (release-nextgen-20251011 meta.rs:1688): no
/// empty-`top_deletes` guard, so it indexes `top_deletes[0]` whenever
/// `top_deletes.len() == table_creates.len()`. An L3 full drop emits exactly
/// `top_deletes=[]`, `table_creates=[]`, so `0 == 0` holds and the index
/// panics.
fn is_move_down_without_empty_guard(comp: &kvenginepb::Compaction) -> bool {
    comp.get_top_deletes().len() == comp.get_table_creates().len()
        && comp.get_top_deletes()[0] == comp.get_table_creates()[0].id
}

#[test]
#[should_panic(expected = "index out of bounds")]
fn test_is_move_down_without_empty_guard_panics_on_full_drop() {
    // The L3 full drop's change set: empty top_deletes AND empty table_creates
    // (the candidate rides in bottom_deletes). This is the exact input that
    // crashes an un-upgraded peer.
    let mut comp = kvenginepb::Compaction::new();
    comp.set_bottom_deletes(vec![711]);
    is_move_down_without_empty_guard(&comp);
}

#[test]
fn test_l3_gate_blocks_the_full_drop_change_set() {
    // With L3 enabled the last-level full drop produces the empty/empty change
    // set that test_is_move_down_without_empty_guard_panics_on_full_drop shows
    // crashes an un-upgraded peer.
    let engine = new_engine_with_ratio(0.3);
    let all_tombstones = build_sst_with_tombs(&engine, 811, 0, 200, 50, 1);
    let shard = install_layout(&engine, vec![], vec![(3, vec![all_tombstones])]);
    set_gc_safe_point(&engine, 100);
    let (level, ratio) = shard
        .find_file_gc_candidate_level(100)
        .expect("L3 enabled: last-level candidate is found");
    assert_eq!(level, 3);
    assert!(shard.try_set_file_gc_triggered_l1_plus_priority(level, ratio));
    let cs = run_compact(&engine, &shard)
        .expect("compaction picked")
        .expect("compaction succeeded");
    let comp = cs.get_compaction();
    assert!(comp.get_top_deletes().is_empty());
    assert!(comp.get_table_creates().is_empty());

    // With L3 gated off (production default) the finder never selects the
    // last-level candidate, so the producer never emits that change set.
    let (engine_off, _) =
        new_test_engine_opt_with_custom_options(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX, |opts| {
            opts.set_file_gc_compaction_ratio(0.3);
        });
    let off_tombstones = build_sst_with_tombs(&engine_off, 812, 0, 200, 50, 1);
    let shard_off = install_layout(&engine_off, vec![], vec![(3, vec![off_tombstones])]);
    set_gc_safe_point(&engine_off, 100);
    assert!(
        shard_off.find_file_gc_candidate_level(100).is_none(),
        "L3 gate off: the last-level full-drop candidate must not be selected"
    );
}

#[test]
fn test_compact_dispatch_tombstone_last_level_single_candidate_no_expansion() {
    let engine = new_engine_with_ratio(0.3);
    // Two disjoint candidates at the last level: the in-place pick takes
    // only the highest-ratio one; the other file waits for the next tick.
    let picked = build_sst_with_tombs(&engine, 721, 0, 200, 50, 1); // 100%
    let waiting = build_sst_with_tombs(&engine, 722, 1000, 1200, 50, 2); // 50%
    let shard = install_layout(&engine, vec![], vec![(3, vec![picked, waiting])]);
    set_gc_safe_point(&engine, 100);
    assert!(shard.try_set_file_gc_triggered_l1_plus_priority(3, 1.0));
    let cs = run_compact(&engine, &shard)
        .expect("compaction picked")
        .expect("compaction succeeded");
    let comp = cs.get_compaction();
    assert!(comp.get_bottom_deletes().contains(&721));
    assert!(
        !comp.get_bottom_deletes().contains(&722),
        "the in-place pick must not run the generic expansion"
    );
}

#[test]
fn test_compact_dispatch_size_driven_at_last_level_bails() {
    let engine = new_engine_with_ratio(0.3);
    // Size-driven priorities never legitimately target the last level; a
    // stale or hand-crafted one must bail instead of panicking on a missing
    // lower level.
    let tbl = build_sst_with_tombs(&engine, 771, 0, 200, 50, 0);
    let shard = install_layout(&engine, vec![], vec![(3, vec![tbl])]);
    {
        let mut priority = shard.compaction_priority.write().unwrap();
        *priority = Some(CompactionPriority::L1Plus {
            cf: WRITE_CF as isize,
            level: 3,
            score: 1.5,
            file_gc: false,
        });
    }
    assert!(run_compact(&engine, &shard).is_none());
}

// ---------------------------------------------------------------------------
// Split-leftover files: the finder and the wakeup hint no longer apply a
// shard-bound filter, so out-of-bound files are considered like any other.
// ---------------------------------------------------------------------------

/// A shard whose range is narrowed to `[i_to_outer_key(lo),
/// i_to_outer_key(hi))`, simulating the post-split state where old files may
/// fall outside the range.
fn new_narrow_range_shard(engine: &TestEngine, lo: usize, hi: usize) -> Shard {
    let base = engine.get_shard(1).unwrap();
    Shard::new(
        base.engine_id,
        &base.properties.to_pb(base.id),
        base.ver,
        ShardRange::new(
            &engine.key_builder.i_to_outer_key(lo),
            &engine.key_builder.i_to_outer_key(hi),
        ),
        base.get_data().inner_key_off,
        engine.opts.clone(),
        &engine.master_key,
        engine.encryption_key_manager.clone(),
    )
}

fn install_single_l0(shard: &Shard, l0: L0Table) {
    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_l0_tbls(vec![l0]);
    builder.set_cfs([
        ShardCfBuilder::new(WRITE_CF).build(),
        ShardCf::new(LOCK_CF),
        ShardCf::new(EXTRA_CF),
    ]);
    builder.set_persisted_version(SnapVersion::new(100, 100));
    shard.set_data(builder.build());
    shard.refresh_estimated_size_and_entries();
}

#[test]
fn test_candidate_l0_considers_out_of_bound_split_leftover() {
    let engine = new_engine_with_ratio(0.3);
    // An all-tombstone, gc-able L0 below the shard range [key20, key80). The
    // finder no longer applies a shard-bound filter, so this split-leftover is
    // now considered like any other reclaimable file.
    let out_shard = new_narrow_range_shard(&engine, 20, 80);
    install_single_l0(&out_shard, build_l0_with_tombs(&engine, 901, 0, 10, 50, 1));
    assert!(
        out_shard.find_file_gc_candidate_l0(100).is_some(),
        "out-of-bound split-leftover L0 is now considered"
    );

    // An in-bound L0 is found just the same.
    let in_shard = new_narrow_range_shard(&engine, 20, 80);
    install_single_l0(&in_shard, build_l0_with_tombs(&engine, 902, 30, 70, 50, 1));
    assert!(
        in_shard.find_file_gc_candidate_l0(100).is_some(),
        "in-bound L0 should still be found"
    );
}

#[test]
fn test_file_gc_hint_includes_out_of_bound_split_leftover() {
    let engine = new_engine_with_ratio(0.3);
    // The wakeup hint no longer applies a shard-bound filter either, so an
    // out-of-bound split-leftover feeds the hint like any other file.
    let out_shard = new_narrow_range_shard(&engine, 20, 80);
    install_single_l0(&out_shard, build_l0_with_tombs(&engine, 903, 0, 10, 55, 1));
    assert_eq!(
        out_shard.file_gc_candidate_min_max_ts(),
        55,
        "out-of-bound split-leftover now contributes to the wakeup hint"
    );
}

// ---------------------------------------------------------------------------
// OldVersion driver: find_file_gc_candidate_level / find_file_gc_candidate_l0
// ---------------------------------------------------------------------------

#[test]
/// A file whose old_data/size ratio exceeds the threshold triggers a hit.
fn test_old_version_candidate_level_basic_hit() {
    let engine = new_engine_with_ratio(0.1);
    // Two MVCC versions per key: ~half the SST bytes land in old-data section.
    let sst = build_sst_with_old_versions(&engine, 1001, 0, 200, 50);
    let lower = build_sst_with_tombs(&engine, 1002, 0, 20, 40, 0);
    install_layout(&engine, vec![], vec![(2, vec![sst]), (3, vec![lower])]);
    let (level, ratio) = engine
        .get_shard(1)
        .unwrap()
        .find_file_gc_candidate_level(200)
        .expect("expected old-version hit");
    assert_eq!(level, 2);
    assert!(
        ratio > 0.1,
        "old_data ratio {} should exceed threshold",
        ratio
    );
}

#[test]
/// A file below the old-data threshold produces no candidate.
fn test_old_version_candidate_level_miss_when_ratio_below_threshold() {
    // Threshold of 0.9 is nearly impossible to satisfy — the SST won't qualify.
    let engine = new_engine_with_ratio(0.9);
    let sst = build_sst_with_old_versions(&engine, 1010, 0, 200, 50);
    let lower = build_sst_with_tombs(&engine, 1011, 0, 20, 40, 0);
    install_layout(&engine, vec![], vec![(2, vec![sst]), (3, vec![lower])]);
    assert!(
        engine
            .get_shard(1)
            .unwrap()
            .find_file_gc_candidate_level(200)
            .is_none()
    );
}

#[test]
/// max_ts above gc_safe_point gates OldVersion just as it gates Tombstone.
fn test_old_version_candidate_level_miss_when_max_ts_too_new() {
    let engine = new_engine_with_ratio(0.1);
    // max_ts=200 > gc_safe_point=100: the file is not yet safe to compact.
    let sst = build_sst_with_old_versions(&engine, 1020, 0, 200, 200);
    let lower = build_sst_with_tombs(&engine, 1021, 0, 20, 40, 0);
    install_layout(&engine, vec![], vec![(2, vec![sst]), (3, vec![lower])]);
    assert!(
        engine
            .get_shard(1)
            .unwrap()
            .find_file_gc_candidate_level(100)
            .is_none()
    );
}

#[test]
/// L0 old-version candidate: a file with high old_data/size ratio triggers a
/// hit when max_ts is at or below the gc safe point.
fn test_old_version_candidate_l0_basic_hit() {
    let engine = new_engine_with_ratio(0.1);
    let l0 = build_l0_with_old_versions(&engine, 1030, 0, 200, 50);
    install_layout(&engine, vec![l0], vec![]);
    let (file_id, ratio) = engine
        .get_shard(1)
        .unwrap()
        .find_file_gc_candidate_l0(100)
        .expect("expected old-version L0 hit");
    assert_eq!(file_id, 1030);
    assert!(
        ratio > 0.1,
        "old_data ratio {} should exceed threshold",
        ratio
    );
}

#[test]
/// Dispatch: setting an OldVersion L1+ priority triggers Engine::compact.
fn test_compact_dispatch_old_version_l1_plus_rewrites_candidate() {
    let engine = new_engine_with_ratio(0.1);
    // Candidate at L2 with two versions per key, max_ts below safe point.
    let sst = build_sst_with_old_versions(&engine, 1040, 0, 200, 50);
    let lower = build_sst_with_tombs(&engine, 1041, 0, 20, 40, 0);
    let shard = install_layout(&engine, vec![], vec![(2, vec![sst]), (3, vec![lower])]);
    set_gc_safe_point(&engine, 100);
    let (level, ratio) = shard
        .find_file_gc_candidate_level(100)
        .expect("expected old-version candidate");
    assert!(shard.try_set_file_gc_triggered_l1_plus_priority(level, ratio));
    let cs = run_compact(&engine, &shard)
        .expect("compaction picked")
        .expect("compaction succeeded");
    let comp = cs.get_compaction();
    assert!(comp.get_top_deletes().contains(&1040));
}

// ---------------------------------------------------------------------------
// Unified ratio: a file that mixes tombstones and old versions, where neither
// share alone clears the threshold but the combined ratio does.
// ---------------------------------------------------------------------------

/// Build an SST mixing tombstones and old versions so neither sub-ratio
/// (tombs/entries, old/entries) clears 0.3 but the unified
/// `(tombs + old_entries) / (entries + old_entries)` does. Every 5th key's
/// latest is a DELETE (tombs/entries = 0.2); a disjoint 1-in-5 set carries an
/// extra older version (old_entries/entries = 0.2).
fn build_sst_mixed_tombs_and_old(
    engine: &TestEngine,
    id: u64,
    begin: usize,
    end: usize,
    max_ts: u64,
) -> SsTable {
    let block_size = engine.opts.table_builder_options.block_size;
    let comp_tp = engine.opts.table_builder_options.compression_tps[0];
    let comp_lvl = engine.opts.table_builder_options.compression_lvl;
    let mut builder = table::sstable::builder::Builder::new(
        id,
        block_size,
        comp_tp,
        comp_lvl,
        ChecksumType::Crc32,
        None,
    );
    for i in begin..end {
        let key = engine.key_builder.i_to_inner_key(i);
        let payload = key.as_ref().repeat(2);
        if i % 5 == 0 {
            // Latest is a tombstone, single version.
            let tomb = table::Value::new_with_meta_version(BIT_DELETE, max_ts, 0, &[]);
            builder.add(key.as_ref(), &tomb, None).unwrap();
        } else if i % 5 == 1 {
            // Two versions: the older one becomes an old-section entry.
            let newer = table::Value::new_with_meta_version(0, max_ts, 0, &payload);
            builder.add(key.as_ref(), &newer, None).unwrap();
            let older = table::Value::new_with_meta_version(0, max_ts - 1, 0, &payload);
            builder.add(key.as_ref(), &older, None).unwrap();
        } else {
            let put = table::Value::new_with_meta_version(0, max_ts, 0, &payload);
            builder.add(key.as_ref(), &put, None).unwrap();
        }
    }
    let mut data_buf = Vec::new();
    builder.finish(0, &mut data_buf).unwrap();
    let data = Bytes::from(data_buf);
    let opts = crate::dfs::Options::default();
    let fs = engine.fs.as_ref();
    let runtime = fs.get_runtime();
    runtime.block_on(fs.create(id, data.clone(), opts)).unwrap();
    let file = InMemFile::new(id, data);
    SsTable::new(Arc::new(file), BlockCache::None, None).unwrap()
}

/// L0 counterpart of `build_sst_mixed_tombs_and_old`; entries go to WRITE_CF.
fn build_l0_mixed_tombs_and_old(
    engine: &TestEngine,
    id: u64,
    begin: usize,
    end: usize,
    max_ts: u64,
) -> L0Table {
    let block_size = engine.opts.table_builder_options.block_size;
    let mut builder = L0Builder::new(id, block_size, max_ts.into(), ChecksumType::Crc32, None);
    for i in begin..end {
        let key = engine.key_builder.i_to_inner_key(i);
        let payload = key.as_ref().repeat(2);
        if i % 5 == 0 {
            let tomb = table::Value::new_with_meta_version(BIT_DELETE, max_ts, 0, &[]);
            builder.add(WRITE_CF, key.as_ref(), &tomb, None).unwrap();
        } else if i % 5 == 1 {
            let newer = table::Value::new_with_meta_version(0, max_ts, 0, &payload);
            builder.add(WRITE_CF, key.as_ref(), &newer, None).unwrap();
            let older = table::Value::new_with_meta_version(0, max_ts - 1, 0, &payload);
            builder.add(WRITE_CF, key.as_ref(), &older, None).unwrap();
        } else {
            let put = table::Value::new_with_meta_version(0, max_ts, 0, &payload);
            builder.add(WRITE_CF, key.as_ref(), &put, None).unwrap();
        }
    }
    let (_, data) = builder.finish().unwrap();
    let opts = crate::dfs::Options::default();
    let fs = engine.fs.as_ref();
    let runtime = fs.get_runtime();
    runtime.block_on(fs.create(id, data.clone(), opts)).unwrap();
    let file = Arc::new(InMemFile::new(id, data));
    L0Table::new(file, BlockCache::None, false, None)
        .unwrap()
        .unwrap()
}

#[test]
fn test_mixed_file_triggers_under_unified_ratio() {
    // tombs/entries = 0.2 and old/entries = 0.2 — neither old per-driver 0.3
    // threshold would have fired, but the unified
    // (tombs + old_entries) / (entries + old_entries) = 0.33 does.
    let engine = new_engine_with_ratio(0.3);
    let mixed = build_sst_mixed_tombs_and_old(&engine, 1100, 0, 500, 50);
    let lower = build_sst_with_tombs(&engine, 1101, 0, 20, 40, 0);
    install_layout(&engine, vec![], vec![(2, vec![mixed]), (3, vec![lower])]);
    let (level, ratio) = engine
        .get_shard(1)
        .unwrap()
        .find_file_gc_candidate_level(100)
        .expect("mixed file should trigger under the unified ratio");
    assert_eq!(level, 2);
    assert!(
        (0.3..0.4).contains(&ratio),
        "unified ratio {} should clear 0.3 while neither sub-ratio (0.2) would",
        ratio
    );
}

#[test]
fn test_l0_mixed_triggers_under_unified_ratio() {
    // The L0 ratio uses entries_write_cf() + old_entries_write_cf(): tombs and
    // old versions each at 0.2 combine to clear the 0.3 threshold.
    let engine = new_engine_with_ratio(0.3);
    let l0 = build_l0_mixed_tombs_and_old(&engine, 1110, 0, 500, 50);
    install_layout(&engine, vec![l0], vec![]);
    let (file_id, ratio) = engine
        .get_shard(1)
        .unwrap()
        .find_file_gc_candidate_l0(100)
        .expect("mixed L0 should trigger under the unified ratio");
    assert_eq!(file_id, 1110);
    assert!(
        (0.3..0.4).contains(&ratio),
        "unified L0 ratio {} should clear 0.3 while neither sub-ratio (0.2) would",
        ratio
    );
}

// ---------------------------------------------------------------------------
// Per-shard wakeup hint: refresh computes it; the finder is gated below it.
// ---------------------------------------------------------------------------

#[test]
fn test_refresh_sets_file_gc_hint_to_min_candidate_max_ts() {
    let engine = new_engine_with_ratio(0.3);
    // Two qualifying tombstone files; the hint must be the smaller max_ts.
    let l2 = build_sst_with_tombs(&engine, 1210, 0, 200, 60, 2);
    let l3 = build_sst_with_tombs(&engine, 1211, 0, 200, 80, 2);
    let shard = install_layout(&engine, vec![], vec![(2, vec![l2]), (3, vec![l3])]);
    assert_eq!(shard.file_gc_candidate_min_max_ts(), 60);
}

#[test]
fn test_refresh_sets_file_gc_hint_to_u64_max_when_no_candidate() {
    let engine = new_engine_with_ratio(0.3);
    // 25% tombstones is below the 0.3 ratio, so no file qualifies.
    let l2 = build_sst_with_tombs(&engine, 1220, 0, 400, 60, 4);
    let shard = install_layout(&engine, vec![], vec![(2, vec![l2])]);
    assert_eq!(shard.file_gc_candidate_min_max_ts(), u64::MAX);
}

#[test]
fn test_file_gc_hint_is_a_safe_lower_bound_for_the_finder() {
    let engine = new_engine_with_ratio(0.3);
    // The hint is the min cheap-gate max_ts. Below it the finder (which also
    // gates on max_ts <= gc_safe_point) finds nothing, so the tick's
    // `gc_safe_point < hint` skip can never drop a real trigger.
    let candidate = build_sst_with_tombs(&engine, 1200, 0, 200, 200, 2);
    let lower = build_sst_with_tombs(&engine, 1201, 0, 20, 40, 0);
    let shard = install_layout(
        &engine,
        vec![],
        vec![(2, vec![candidate]), (3, vec![lower])],
    );
    let hint = shard.file_gc_candidate_min_max_ts();
    assert_eq!(hint, 200, "hint is the candidate's max_ts");
    // gc_safe_point below the hint: nothing has matured, finder is empty.
    assert!(shard.find_file_gc_candidate_level(hint - 1).is_none());
    // gc_safe_point at the hint: the candidate matures and is found.
    assert!(shard.find_file_gc_candidate_level(hint).is_some());
}

#[test]
fn test_refresh_recomputes_parked_file_gc_hint() {
    let engine = new_engine_with_ratio(0.3);
    let l2 = build_sst_with_tombs(&engine, 1230, 0, 200, 60, 2);
    let shard = install_layout(&engine, vec![], vec![(2, vec![l2])]);
    // Park the hint at u64::MAX, as an overlap-gated scan does.
    shard.set_file_gc_candidate_min_max_ts(u64::MAX);
    assert_eq!(shard.file_gc_candidate_min_max_ts(), u64::MAX);
    // A refresh (every file-set mutation routes through one) recomputes the
    // hint from the live layout, so a reclaimable file reopens the scan.
    shard.refresh_estimated_size_and_entries();
    assert_eq!(shard.file_gc_candidate_min_max_ts(), 200);
}

#[test]
fn test_file_gc_hint_matches_finder_for_l2_old_version_file() {
    let engine = new_engine_with_ratio(0.3);
    // An L2 old-version file (tombs = 0) is reachable only when the narrowing
    // counter includes lv2plus_old_entries. The hint and the finder must agree.
    let l2 = build_sst_with_old_versions(&engine, 1240, 0, 200, 60);
    let lower = build_sst_with_tombs(&engine, 1241, 0, 20, 40, 0);
    let shard = install_layout(&engine, vec![], vec![(2, vec![l2]), (3, vec![lower])]);
    // The narrowing counter is driven by old entries here, not tombstones.
    assert!(shard.lv2plus_old_entries.load(Ordering::Relaxed) > 0);
    let (level, ratio) = shard
        .find_file_gc_candidate_level(100)
        .expect("L2 old-version file must be found");
    assert_eq!(level, 2);
    assert!(ratio >= 0.3);
    // The hint sees the same file, so it never suppresses this trigger.
    assert_eq!(shard.file_gc_candidate_min_max_ts(), 60);
}

// ---------------------------------------------------------------------------
// File-GC obsolete-data gauges: classify_write_cf_obsolete + flusher retention.
// ---------------------------------------------------------------------------

#[test]
fn test_classify_write_cf_obsolete_ratio_and_maturity() {
    let engine = new_engine_with_ratio(0.3);
    // Mature 50%-tombstone SST at L2 -> reclaim ratio 0.5 -> bucket "0.5-0.6".
    let tomb_sst = build_sst_with_tombs(&engine, 201, 0, 200, 50, 2);
    let tomb_count = tomb_sst.tombs as u64;
    let tomb_old_bytes = tomb_sst.old_data_size();
    // Immature SST (max_ts 300 > safe point 100) -> skipped entirely.
    let immature = build_sst_with_old_versions(&engine, 202, 1000, 1100, 300);
    install_layout(&engine, vec![], vec![(2, vec![tomb_sst, immature])]);

    let shard = engine.get_shard(1).unwrap();
    let mut stats = FileGcObsoleteStats::default();
    shard.classify_write_cf_obsolete(100, &mut stats);

    // The mature tomb file lands in bucket 5 with its exact tombstone count and
    // zero old-version bytes (it is pure tombstones).
    assert_eq!(stats.obsolete_ratio_tombs[5], tomb_count);
    assert_eq!(stats.obsolete_ratio_old_bytes[5], tomb_old_bytes);
    // The immature file contributes to no bucket.
    assert_eq!(
        stats.obsolete_ratio_tombs.iter().sum::<u64>(),
        tomb_count,
        "immature file must be skipped"
    );
    // Low overlap over an empty L3 -> not overlap-gated.
    assert_eq!(stats.overlap_gated_tombs.iter().sum::<u64>(), 0);
}

#[test]
fn test_classify_write_cf_obsolete_overlap_gated_projection() {
    let engine = new_engine_with_ratio(0.3);
    // Tiny ratio-passing candidate at L2 over huge L3 -> overlap far above cap.
    let candidate = build_sst_with_tombs(&engine, 210, 0, 60, 50, 2);
    let candidate_count = candidate.tombs as u64;
    let lower = build_huge_lower_ssts(&engine, 211);
    install_layout(&engine, vec![], vec![(2, vec![candidate]), (3, lower)]);

    let shard = engine.get_shard(1).unwrap();
    let mut stats = FileGcObsoleteStats::default();
    shard.classify_write_cf_obsolete(100, &mut stats);

    // It passes the ratio gate (0.5) but the overlap gate blocks it, so it
    // lands in the overlap family -- and also in the ratio family, the two
    // being projections of the same file.
    assert_eq!(
        stats.overlap_gated_tombs.iter().sum::<u64>(),
        candidate_count
    );
    assert_eq!(stats.obsolete_ratio_tombs[5], candidate_count);
}

#[test]
fn test_obsolete_metrics_flush_does_not_retain_engine_or_shard() {
    let engine = new_engine_with_ratio(0.3);
    let weak = Arc::downgrade(&engine.core);
    let baseline = Arc::strong_count(&engine.core);
    let listener = engine.meta_change_listener.clone();

    // One flush with chunk_size 1 and a long post-chunk sleep, so there is a
    // wide window in which the flusher is sleeping and must hold no strong ref.
    let weak_for_thread = weak.clone();
    let handle = std::thread::spawn(move || {
        crate::file_gc_obsolete::flush_obsolete_metrics_once(
            &weak_for_thread,
            listener.as_ref(),
            1,
            std::time::Duration::from_secs(3),
        );
    });

    // Land inside the post-chunk sleep: the engine and every shard ref are
    // already dropped there, so the strong count is back to its baseline.
    std::thread::sleep(std::time::Duration::from_millis(800));
    assert_eq!(
        Arc::strong_count(&engine.core),
        baseline,
        "flusher must not retain a strong engine ref across its sleep"
    );

    // Drop the engine fully (TestEngine::drop closes + joins workers). The
    // flusher holds only a Weak, so EngineCore is freed at once.
    drop(engine);
    assert!(
        weak.upgrade().is_none(),
        "flusher retained the engine across its sleep"
    );

    handle.join().unwrap();
}
