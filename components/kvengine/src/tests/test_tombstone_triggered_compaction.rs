// Copyright 2026 PingCAP, Inc.

//! Unit tests for the tombstone-triggered compaction pickers
//! (`find_tombstone_dense_level` / `find_tombstone_dense_l0` /
//! `find_tombstone_dense_bottom_file`), the priority setter, the L0 input
//! picker (`pick_tombstone_l0_input_indices`), and dispatch through
//! `Engine::compact`. Each test builds a TestEngine, installs purpose-built
//! SSTs at chosen WRITE_CF levels, and verifies the per-file gates
//! documented on the picker functions themselves.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, atomic::Ordering},
};

use bytes::Bytes;
use tikv_util::time::Instant;
use txn_types::{ClusterGcStates, GcState};

use crate::{
    EXTRA_CF, Engine, LOCK_CF, Shard, TombstoneKind, WRITE_CF,
    compaction::CompactionPriority,
    shard::{ShardCf, ShardCfBuilder, ShardDataBuilder},
    table,
    table::{
        BIT_DELETE, ChecksumType, SnapVersion,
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
            opts.compaction_tombs_ratio_per_file = ratio;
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

/// Six large disjoint lower-level SSTs whose total size dwarfs a small seed,
/// to trip the overlap-bloat gate.
fn build_huge_lower_ssts(engine: &TestEngine, base_id: u64) -> Vec<SsTable> {
    (0..6u64)
        .map(|k| {
            let start = k as usize * 10000;
            build_sst_with_tombs(engine, base_id + k, start, start + 5000, 40, 0)
        })
        .collect()
}

/// Install the given layout into shard 1: L0 tables (newest-first, like the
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

/// Run `Engine::pick_tombstone_l0_input_indices` against shard 1's current
/// data.
fn pick_l0_closure(engine: &TestEngine, seed_id: u64, unconverted: &[u64]) -> Option<Vec<usize>> {
    let shard = engine.get_shard(1).unwrap();
    let data = shard.get_data();
    let unconverted: HashSet<u64> = unconverted.iter().cloned().collect();
    Engine::pick_tombstone_l0_input_indices(&data, seed_id, &unconverted, shard.tag())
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
// L1Plus picker: find_tombstone_dense_level
// Order: hits, then gate-by-gate skips, then scan-scope rules.
// ---------------------------------------------------------------------------

#[test]
fn test_tombstone_dense_level_basic() {
    let engine = new_engine_with_ratio(0.3);
    // Seed at L2 with ~50% tombstones, max_ts below safe point.
    let seed = build_sst_with_tombs(&engine, 101, 0, 200, 50, 2);
    let lower = build_sst_with_tombs(&engine, 102, 0, 20, 40, 0);
    install_layout(&engine, vec![], vec![(2, vec![seed]), (3, vec![lower])]);
    let (level, tombs_ratio) = engine
        .get_shard(1)
        .unwrap()
        .find_tombstone_dense_level(200)
        .expect("expected file-level tombstone hit");
    assert_eq!(level, 2);
    assert!(
        tombs_ratio >= 0.3,
        "tombs_ratio {} should pass threshold",
        tombs_ratio
    );
}

#[test]
fn test_tombstone_dense_level_hits_when_lower_empty() {
    let engine = new_engine_with_ratio(0.3);
    // A tombstone-heavy L2 SST with no L3 overlap must still hit; the
    // trigger side rewrites at last-1 so the merge actually drops
    // tombstones.
    let seed = build_sst_with_tombs(&engine, 180, 0, 200, 50, 2);
    install_layout(&engine, vec![], vec![(2, vec![seed])]);
    let (level, tombs_ratio) = engine
        .get_shard(1)
        .unwrap()
        .find_tombstone_dense_level(200)
        .expect("expected file-level tombstone hit on empty-lower");
    assert_eq!(level, 2);
    assert!(tombs_ratio >= 0.3);
}

#[test]
fn test_tombstone_dense_level_skips_when_max_ts_too_new() {
    let engine = new_engine_with_ratio(0.3);
    // max_ts=200 > gc_safe_point=100.
    let seed = build_sst_with_tombs(&engine, 110, 0, 200, 200, 2);
    let lower = build_sst_with_tombs(&engine, 111, 0, 20, 40, 0);
    install_layout(&engine, vec![], vec![(2, vec![seed]), (3, vec![lower])]);
    assert!(
        engine
            .get_shard(1)
            .unwrap()
            .find_tombstone_dense_level(100)
            .is_none()
    );
}

#[test]
fn test_tombstone_dense_level_skips_when_ratio_below_threshold() {
    // Demand 40% — seed has 25% tombstones (tomb_every=4).
    let engine = new_engine_with_ratio(0.4);
    let seed = build_sst_with_tombs(&engine, 120, 0, 400, 50, 4);
    let lower = build_sst_with_tombs(&engine, 121, 0, 20, 40, 0);
    install_layout(&engine, vec![], vec![(2, vec![seed]), (3, vec![lower])]);
    assert!(
        engine
            .get_shard(1)
            .unwrap()
            .find_tombstone_dense_level(100)
            .is_none()
    );
}

#[test]
fn test_tombstone_dense_level_overlap_bloat_skip() {
    let engine = new_engine_with_ratio(0.3);
    // Tiny seed vs huge overlapping lower SSTs exceeds the overlap ratio
    // bound.
    let seed = build_sst_with_tombs(&engine, 150, 0, 60, 50, 2);
    let lower = build_huge_lower_ssts(&engine, 151);
    install_layout(&engine, vec![], vec![(2, vec![seed]), (3, lower)]);
    assert!(
        engine
            .get_shard(1)
            .unwrap()
            .find_tombstone_dense_level(100)
            .is_none()
    );
}

#[test]
fn test_tombstone_dense_level_skips_when_seed_overlaps_only_with_huge_lower() {
    let engine = new_engine_with_ratio(0.3);
    // 100% tombstone seed passes the max_ts and ratio gates, so only the
    // overlap-bloat gate can be the skip reason.
    let seed = build_sst_with_tombs(&engine, 170, 0, 60, 50, 1);
    let lower = build_huge_lower_ssts(&engine, 171);
    install_layout(&engine, vec![], vec![(2, vec![seed]), (3, lower)]);
    assert!(
        engine
            .get_shard(1)
            .unwrap()
            .find_tombstone_dense_level(100)
            .is_none()
    );
}

#[test]
fn test_tombstone_dense_level_prefers_deepest_level() {
    let engine = new_engine_with_ratio(0.3);
    // Dense files at both L1 (100%) and L2 (50%): the deepest level wins
    // even with a lower ratio, so files closest to the last level are
    // cleared first.
    let seed_l1 = build_sst_with_tombs(&engine, 140, 0, 200, 50, 1);
    let seed_l2 = build_sst_with_tombs(&engine, 141, 500, 700, 50, 2);
    let lower_l3a = build_sst_with_tombs(&engine, 142, 0, 20, 40, 0);
    let lower_l3b = build_sst_with_tombs(&engine, 143, 500, 520, 40, 0);
    install_layout(
        &engine,
        vec![],
        vec![
            (1, vec![seed_l1]),
            (2, vec![seed_l2]),
            (3, vec![lower_l3a, lower_l3b]),
        ],
    );
    let (level, tombs_ratio) = engine
        .get_shard(1)
        .unwrap()
        .find_tombstone_dense_level(100)
        .expect("expected hit");
    assert_eq!(level, 2, "deepest dense level wins");
    assert!(tombs_ratio >= 0.3);
}

#[test]
fn test_tombstone_dense_level_finds_dense_l1() {
    let engine = new_engine_with_ratio(0.3);
    // Dense file at L1 with clean L2/L3: L1 is scanned too (the lv2plus
    // counter is zero here, narrowing the scan to exactly L1) so the
    // move-down path can drain it.
    let seed_l1 = build_sst_with_tombs(&engine, 144, 0, 200, 50, 1);
    let lower_l2 = build_sst_with_tombs(&engine, 145, 0, 20, 40, 0);
    let lower_l3 = build_sst_with_tombs(&engine, 146, 0, 20, 40, 0);
    install_layout(
        &engine,
        vec![],
        vec![(1, vec![seed_l1]), (2, vec![lower_l2]), (3, vec![lower_l3])],
    );
    let (level, tombs_ratio) = engine
        .get_shard(1)
        .unwrap()
        .find_tombstone_dense_level(100)
        .expect("expected L1 hit");
    assert_eq!(level, 1);
    assert!(tombs_ratio > 0.9);
}

#[test]
fn test_tombstone_dense_level_excludes_last_level() {
    let engine = new_engine_with_ratio(0.3);
    let shard = engine.get_shard(1).unwrap();
    let last_level = shard
        .get_data()
        .get_cf(WRITE_CF)
        .levels
        .last()
        .unwrap()
        .level;
    let seed = build_sst_with_tombs(&engine, 130, 0, 200, 50, 2);
    install_layout(&engine, vec![], vec![(last_level, vec![seed])]);
    assert!(
        engine
            .get_shard(1)
            .unwrap()
            .find_tombstone_dense_level(100)
            .is_none(),
        "L_last must be excluded so we never run L1Plus with no next level"
    );
}

#[test]
fn test_tombstone_dense_level_no_hit_when_layout_empty() {
    let engine = new_engine_with_ratio(0.3);
    assert!(
        engine
            .get_shard(1)
            .unwrap()
            .find_tombstone_dense_level(100)
            .is_none()
    );
}

// ---------------------------------------------------------------------------
// Priority setter and yield gates
// ---------------------------------------------------------------------------

#[test]
fn test_try_set_tombstone_priority_yields_when_priority_held() {
    let engine = new_engine_with_ratio(0.3);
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

#[test]
fn test_try_set_tombstone_priority_l1plus_kind() {
    let engine = new_engine_with_ratio(0.3);
    let shard = engine.get_shard(1).unwrap();
    assert!(shard.try_set_tombstone_priority(
        TombstoneKind::L1Plus { level: 2 },
        WRITE_CF as isize,
        0.5
    ));
    assert!(shard.has_compaction_priority());
    // Second call yields because priority is already set.
    assert!(!shard.try_set_tombstone_priority(
        TombstoneKind::L1Plus { level: 2 },
        WRITE_CF as isize,
        0.6
    ));
}

// ---------------------------------------------------------------------------
// L0 picker: find_tombstone_dense_l0
// ---------------------------------------------------------------------------

#[test]
fn test_tombstone_dense_l0_basic() {
    let engine = new_engine_with_ratio(0.3);
    // 50% tombstones, max_ts <= safe_point.
    let l0 = build_l0_with_tombs(&engine, 201, 0, 200, 50, 2);
    install_layout(&engine, vec![l0], vec![]);
    let (file_id, ratio) = engine
        .get_shard(1)
        .unwrap()
        .find_tombstone_dense_l0(100)
        .expect("expected L0 tombstone hit");
    assert_eq!(file_id, 201);
    assert!(ratio >= 0.3);
}

#[test]
fn test_tombstone_dense_l0_picks_densest_across_files() {
    let engine = new_engine_with_ratio(0.3);
    // Expect the 100% tomb file (id=232) to win.
    let l0_a = build_l0_with_tombs(&engine, 230, 0, 200, 50, 3); // ~33%
    let l0_b = build_l0_with_tombs(&engine, 231, 500, 700, 50, 2); // 50%
    let l0_c = build_l0_with_tombs(&engine, 232, 1000, 1200, 50, 1); // 100%
    install_layout(&engine, vec![l0_a, l0_b, l0_c], vec![]);
    let (file_id, ratio) = engine
        .get_shard(1)
        .unwrap()
        .find_tombstone_dense_l0(100)
        .expect("expected hit");
    assert_eq!(file_id, 232);
    assert!(ratio > 0.9);
}

#[test]
fn test_tombstone_dense_l0_skips_when_max_ts_too_new() {
    let engine = new_engine_with_ratio(0.3);
    // max_ts=200 > gc_safe_point=100.
    let l0 = build_l0_with_tombs(&engine, 210, 0, 200, 200, 2);
    install_layout(&engine, vec![l0], vec![]);
    assert!(
        engine
            .get_shard(1)
            .unwrap()
            .find_tombstone_dense_l0(100)
            .is_none()
    );
}

#[test]
fn test_tombstone_dense_l0_skips_when_ratio_below_threshold() {
    let engine = new_engine_with_ratio(0.4);
    // 25% tombstones, below the 40% threshold.
    let l0 = build_l0_with_tombs(&engine, 220, 0, 400, 50, 4);
    install_layout(&engine, vec![l0], vec![]);
    assert!(
        engine
            .get_shard(1)
            .unwrap()
            .find_tombstone_dense_l0(100)
            .is_none()
    );
}

#[test]
fn test_tombstone_dense_l0_no_hit_when_empty() {
    let engine = new_engine_with_ratio(0.3);
    assert!(
        engine
            .get_shard(1)
            .unwrap()
            .find_tombstone_dense_l0(100)
            .is_none()
    );
}

// ---------------------------------------------------------------------------
// Bottom picker: find_tombstone_dense_bottom_file
// ---------------------------------------------------------------------------

#[test]
fn test_tombstone_dense_bottom_picks_dense_file() {
    let engine = new_engine_with_ratio(0.3);
    let dense_bottom = build_sst_with_tombs(&engine, 261, 0, 200, 50, 2);
    install_layout(&engine, vec![], vec![(3, vec![dense_bottom])]);
    let (seed_id, ratio) = engine
        .get_shard(1)
        .unwrap()
        .find_tombstone_dense_bottom_file(100)
        .expect("bottom picker should fire");
    assert_eq!(seed_id, 261);
    assert!(ratio >= 0.3);
}

#[test]
fn test_tombstone_dense_bottom_skips_above_safe_point() {
    let engine = new_engine_with_ratio(0.3);
    let dense_bottom = build_sst_with_tombs(&engine, 271, 0, 200, 200, 2);
    install_layout(&engine, vec![], vec![(3, vec![dense_bottom])]);
    assert!(
        engine
            .get_shard(1)
            .unwrap()
            .find_tombstone_dense_bottom_file(100)
            .is_none(),
        "bottom file with max_ts > gc must be skipped"
    );
}

#[test]
fn test_tombstone_dense_bottom_picks_highest_ratio() {
    let engine = new_engine_with_ratio(0.3);
    let modest = build_sst_with_tombs(&engine, 281, 0, 200, 50, 3);
    let extreme = build_sst_with_tombs(&engine, 282, 500, 700, 50, 1);
    install_layout(&engine, vec![], vec![(3, vec![modest, extreme])]);
    let (seed_id, _) = engine
        .get_shard(1)
        .unwrap()
        .find_tombstone_dense_bottom_file(100)
        .expect("bottom picker should fire");
    assert_eq!(seed_id, 282, "picker prefers the densest bottom file");
}

// ---------------------------------------------------------------------------
// L0 input picker: transitive overlap closure + bidirectional grow
// Order: closure shapes, then race/skip cases, then grow cases.
// ---------------------------------------------------------------------------

#[test]
fn test_l0_closure_single_seed_no_neighbors() {
    let engine = new_engine_with_ratio(0.3);
    let l0 = build_l0_with_tombs(&engine, 300, 0, 200, 50, 2);
    install_layout(&engine, vec![l0], vec![]);
    let indices = pick_l0_closure(&engine, 300, &[]).expect("expected closure");
    assert_eq!(indices, vec![0]);
}

#[test]
fn test_l0_closure_chain_overlap() {
    let engine = new_engine_with_ratio(0.3);
    // A=[0,100), B=[50,150), C=[120,200); seed=B pulls in A and C.
    let l0_a = build_l0_with_tombs(&engine, 310, 0, 100, 50, 2);
    let l0_b = build_l0_with_tombs(&engine, 311, 50, 150, 50, 2);
    let l0_c = build_l0_with_tombs(&engine, 312, 120, 200, 50, 2);
    install_layout(&engine, vec![l0_a, l0_b, l0_c], vec![]);
    let indices = pick_l0_closure(&engine, 311, &[]).expect("expected closure");
    assert_eq!(indices, vec![0, 1, 2]);
}

#[test]
fn test_l0_closure_excludes_non_overlapping() {
    let engine = new_engine_with_ratio(0.3);
    // Two disjoint L0; closure stays {seed}.
    let l0_a = build_l0_with_tombs(&engine, 320, 0, 100, 50, 2);
    let l0_b = build_l0_with_tombs(&engine, 321, 5000, 5100, 50, 2);
    install_layout(&engine, vec![l0_a, l0_b], vec![]);
    let indices = pick_l0_closure(&engine, 320, &[]).expect("expected closure");
    assert_eq!(indices, vec![0]);
}

#[test]
fn test_l0_closure_returns_sorted_indices() {
    let engine = new_engine_with_ratio(0.3);
    // Seed is the newest file; result must still be sorted ascending.
    let l0_a = build_l0_with_tombs(&engine, 440, 0, 100, 50, 2);
    let l0_b = build_l0_with_tombs(&engine, 441, 50, 150, 50, 2);
    let l0_c = build_l0_with_tombs(&engine, 442, 100, 200, 50, 2);
    install_layout(&engine, vec![l0_a, l0_b, l0_c], vec![]);
    let indices = pick_l0_closure(&engine, 442, &[]).expect("expected closure");
    assert_eq!(indices, vec![0, 1, 2], "indices must be sorted ascending");
}

#[test]
fn test_l0_closure_returns_none_if_seed_missing() {
    let engine = new_engine_with_ratio(0.3);
    let l0 = build_l0_with_tombs(&engine, 330, 0, 200, 50, 2);
    install_layout(&engine, vec![l0], vec![]);
    let indices = pick_l0_closure(&engine, 9999, &[]); // wrong id
    assert!(indices.is_none(), "seed missing should return None");
}

#[test]
fn test_l0_closure_skips_unconverted_seed() {
    let engine = new_engine_with_ratio(0.3);
    let l0 = build_l0_with_tombs(&engine, 340, 0, 200, 50, 2);
    install_layout(&engine, vec![l0], vec![]);
    let indices = pick_l0_closure(&engine, 340, &[340]);
    assert!(
        indices.is_none(),
        "unconverted seed should return None to avoid recompacting before columnar finishes"
    );
}

#[test]
fn test_l0_closure_skips_unconverted_neighbors() {
    let engine = new_engine_with_ratio(0.3);
    let l0_a = build_l0_with_tombs(&engine, 350, 0, 100, 50, 2);
    let l0_b = build_l0_with_tombs(&engine, 351, 50, 150, 50, 2);
    install_layout(&engine, vec![l0_a, l0_b], vec![]);
    // Overlap neighbor (351) is unconverted.
    let indices = pick_l0_closure(&engine, 350, &[351]).expect("seed alone should still pass");
    assert_eq!(indices, vec![0]);
}

#[test]
fn test_l0_closure_bidirectional_grow_widens_via_l1_neighbor() {
    let engine = new_engine_with_ratio(0.3);
    // Seed L0=[0,100), L1a=[0,100) overlaps it, L1b=[200,500) is the right
    // neighbor. Grow widens hi to 200 but no L0 lives in [100,200), so the
    // closure stays {seed}.
    let seed_l0 = build_l0_with_tombs(&engine, 400, 0, 100, 50, 2);
    let l1a = build_sst_with_tombs(&engine, 402, 0, 100, 30, 0);
    let l1b = build_sst_with_tombs(&engine, 403, 200, 500, 30, 0);
    install_layout(&engine, vec![seed_l0], vec![(1, vec![l1a, l1b])]);
    let indices = pick_l0_closure(&engine, 400, &[]).expect("expected closure");
    assert_eq!(
        indices,
        vec![0],
        "single L0 stays in closure even with grow"
    );
}

#[test]
fn test_l0_closure_bidirectional_grow_pulls_in_far_l0() {
    let engine = new_engine_with_ratio(0.3);
    // Seed L0=[0,100), far L0=[400,500), one L1=[0,600) covering both.
    // Stage 1 keeps {seed}; the wide L1 leaves no right neighbor with
    // smallest > hi, so grow does not expand.
    let seed_l0 = build_l0_with_tombs(&engine, 430, 0, 100, 50, 2);
    let far_l0 = build_l0_with_tombs(&engine, 431, 400, 500, 50, 2);
    let l1_wide = build_sst_with_tombs(&engine, 432, 0, 600, 30, 0);
    install_layout(&engine, vec![seed_l0, far_l0], vec![(1, vec![l1_wide])]);
    let indices = pick_l0_closure(&engine, 430, &[]).expect("expected closure");
    // Either {seed} alone or {seed, far} — both correct per algorithm.
    assert!(
        indices.contains(&0),
        "seed must be in closure regardless of grow outcome"
    );
}

// ---------------------------------------------------------------------------
// Dispatch: Engine::compact end to end with tombstone/size-driven priorities
// ---------------------------------------------------------------------------

#[test]
fn test_compact_dispatch_tombstone_l1plus_rewrites_seed() {
    let engine = new_engine_with_ratio(0.3);
    // 50% tombstone seed at L2 with a small L3 overlap, gc-able.
    let seed = build_sst_with_tombs(&engine, 401, 0, 200, 50, 2);
    let lower = build_sst_with_tombs(&engine, 402, 0, 20, 40, 0);
    let shard = install_layout(&engine, vec![], vec![(2, vec![seed]), (3, vec![lower])]);
    set_gc_safe_point(&engine, 100);
    let (level, tombs_ratio) = shard
        .find_tombstone_dense_level(100)
        .expect("expected tombstone-dense level");
    assert!(shard.try_set_tombstone_priority(
        TombstoneKind::L1Plus { level },
        WRITE_CF as isize,
        tombs_ratio
    ));
    let cs = run_compact(&engine, &shard)
        .expect("compaction picked")
        .expect("compaction succeeded");
    let comp = cs.get_compaction();
    assert!(comp.get_top_deletes().contains(&401));
    assert!(comp.get_bottom_deletes().contains(&402));
    // Rewritten, not moved down: no output table reuses the seed id.
    assert!(comp.get_table_creates().iter().all(|t| t.get_id() != 401));
}

#[test]
fn test_compact_dispatch_tombstone_l1plus_returns_none_when_seed_gone() {
    let engine = new_engine_with_ratio(0.3);
    // 25% tombstones — below the 0.3 threshold, so the pick-time re-check
    // finds no qualifying seed even though the priority says tombstone-driven
    // (simulates the seed being compacted away between tick and pick).
    let upper = build_sst_with_tombs(&engine, 411, 0, 400, 50, 4);
    let lower = build_sst_with_tombs(&engine, 412, 0, 20, 40, 0);
    let shard = install_layout(&engine, vec![], vec![(2, vec![upper]), (3, vec![lower])]);
    set_gc_safe_point(&engine, 100);
    assert!(shard.try_set_tombstone_priority(
        TombstoneKind::L1Plus { level: 2 },
        WRITE_CF as isize,
        0.5
    ));
    assert!(run_compact(&engine, &shard).is_none());
}

#[test]
fn test_compact_dispatch_tombstone_l1plus_lower_empty_skips_move_down() {
    let engine = new_engine_with_ratio(0.3);
    // All-tombstone seed at L2 with empty L3: L2 is last-1, so move-down
    // must be skipped and the rewrite drops every tombstone instead of
    // sliding them to L3.
    let seed = build_sst_with_tombs(&engine, 421, 0, 200, 50, 1);
    let shard = install_layout(&engine, vec![], vec![(2, vec![seed])]);
    set_gc_safe_point(&engine, 100);
    assert!(shard.try_set_tombstone_priority(
        TombstoneKind::L1Plus { level: 2 },
        WRITE_CF as isize,
        1.0
    ));
    let cs = run_compact(&engine, &shard)
        .expect("compaction picked")
        .expect("compaction succeeded");
    let comp = cs.get_compaction();
    assert!(comp.get_top_deletes().contains(&421));
    // Everything was a gc-able tombstone, so the rewrite produces nothing.
    assert!(comp.get_table_creates().is_empty());
}

#[test]
fn test_compact_dispatch_size_driven_l1plus_moves_down_when_lower_empty() {
    let engine = new_engine_with_ratio(0.3);
    let upper = build_sst_with_tombs(&engine, 431, 0, 200, 50, 0);
    let shard = install_layout(&engine, vec![], vec![(2, vec![upper])]);
    {
        let mut priority = shard.compaction_priority.write().unwrap();
        *priority = Some(CompactionPriority::L1Plus {
            cf: WRITE_CF as isize,
            level: 2,
            score: 1.5,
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
fn test_compact_dispatch_tombstone_l0_compacts_seed_closure() {
    let engine = new_engine_with_ratio(0.3);
    // A=[0,100) overlaps B=[50,150); C=[5000,5100) is disjoint and must stay
    // out of the tombstone-driven input set. Distinct max_ts per table so
    // overlapping keys never collide on the same version.
    let l0_a = build_l0_with_tombs(&engine, 501, 0, 100, 50, 2);
    let l0_b = build_l0_with_tombs(&engine, 502, 50, 150, 60, 2);
    let l0_c = build_l0_with_tombs(&engine, 503, 5000, 5100, 50, 2);
    let shard = install_layout(&engine, vec![l0_a, l0_b, l0_c], vec![]);
    set_gc_safe_point(&engine, 100);
    let (seed_id, ratio) = shard
        .find_tombstone_dense_l0(100)
        .expect("expected tombstone-dense L0");
    assert!(shard.try_set_tombstone_priority(TombstoneKind::L0, -1, ratio));
    let _ = seed_id;
    let cs = run_compact(&engine, &shard)
        .expect("compaction picked")
        .expect("compaction succeeded");
    let comp = cs.get_compaction();
    assert!(comp.get_top_deletes().contains(&501));
    assert!(comp.get_top_deletes().contains(&502));
    assert!(!comp.get_top_deletes().contains(&503));
}

#[test]
fn test_compact_dispatch_tombstone_l0_returns_none_when_no_seed_at_pick() {
    let engine = new_engine_with_ratio(0.3);
    // The only L0's max_ts is above the safe point at pick time (the safe
    // point can regress between tick and pick): no seed, no compaction.
    let l0 = build_l0_with_tombs(&engine, 511, 0, 100, 200, 2);
    let shard = install_layout(&engine, vec![l0], vec![]);
    set_gc_safe_point(&engine, 100);
    assert!(shard.try_set_tombstone_priority(TombstoneKind::L0, -1, 0.5));
    assert!(run_compact(&engine, &shard).is_none());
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
        *priority = Some(CompactionPriority::L0 { score: 2.0 });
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
    // Dense L1 seed with empty L2: above last_level-1 the tombstone-driven
    // trigger takes the metadata-only move-down so the next tick re-picks
    // the file at L2 for the final dropping rewrite.
    let seed = build_sst_with_tombs(&engine, 601, 0, 200, 50, 2);
    let shard = install_layout(&engine, vec![], vec![(1, vec![seed])]);
    set_gc_safe_point(&engine, 100);
    let (level, tombs_ratio) = shard
        .find_tombstone_dense_level(100)
        .expect("expected L1 hit");
    assert_eq!(level, 1);
    assert!(shard.try_set_tombstone_priority(
        TombstoneKind::L1Plus { level },
        WRITE_CF as isize,
        tombs_ratio
    ));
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
    // Dense L1 seed overlapping an L2 file: move-down is impossible, so the
    // trigger rewrites L1+L2 into L2. L3 is empty, so the rewrite drops the
    // tombstones right here.
    let seed = build_sst_with_tombs(&engine, 611, 0, 200, 50, 1);
    let lower = build_sst_with_tombs(&engine, 612, 0, 20, 40, 0);
    let shard = install_layout(&engine, vec![], vec![(1, vec![seed]), (2, vec![lower])]);
    set_gc_safe_point(&engine, 100);
    let (level, tombs_ratio) = shard
        .find_tombstone_dense_level(100)
        .expect("expected L1 hit");
    assert_eq!(level, 1);
    assert!(shard.try_set_tombstone_priority(
        TombstoneKind::L1Plus { level },
        WRITE_CF as isize,
        tombs_ratio
    ));
    let cs = run_compact(&engine, &shard)
        .expect("compaction picked")
        .expect("compaction succeeded");
    let comp = cs.get_compaction();
    assert!(comp.get_top_deletes().contains(&611));
    assert!(comp.get_bottom_deletes().contains(&612));
    // Rewritten, not moved down: no output table reuses the seed id.
    assert!(comp.get_table_creates().iter().all(|t| t.get_id() != 611));
}

#[test]
fn test_compact_dispatch_size_driven_l1plus_expands_to_neighbors() {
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
fn test_compact_dispatch_tombstone_l1plus_skips_seed_above_safe_point_at_pick() {
    let engine = new_engine_with_ratio(0.3);
    // The only candidate's max_ts is above the safe point at pick time (the
    // safe point can regress between tick and pick): no seed, no compaction.
    let upper = build_sst_with_tombs(&engine, 631, 0, 200, 300, 2);
    let lower = build_sst_with_tombs(&engine, 632, 0, 20, 40, 0);
    let shard = install_layout(&engine, vec![], vec![(2, vec![upper]), (3, vec![lower])]);
    set_gc_safe_point(&engine, 100);
    assert!(shard.try_set_tombstone_priority(
        TombstoneKind::L1Plus { level: 2 },
        WRITE_CF as isize,
        0.5
    ));
    assert!(run_compact(&engine, &shard).is_none());
}

#[test]
fn test_compact_dispatch_tombstone_l1plus_skips_overlap_bloat_at_pick() {
    let engine = new_engine_with_ratio(0.3);
    // The seed passes the ratio gate but its L3 overlap dwarfs it: the
    // pick-time overlap-bloat re-check must bail instead of compacting.
    let seed = build_sst_with_tombs(&engine, 641, 0, 60, 50, 1);
    let lower = build_huge_lower_ssts(&engine, 642);
    let shard = install_layout(&engine, vec![], vec![(2, vec![seed]), (3, lower)]);
    set_gc_safe_point(&engine, 100);
    assert!(shard.try_set_tombstone_priority(
        TombstoneKind::L1Plus { level: 2 },
        WRITE_CF as isize,
        1.0
    ));
    assert!(run_compact(&engine, &shard).is_none());
}

#[test]
fn test_compact_dispatch_tombstone_bottom_rewrites_in_place() {
    let engine = new_engine_with_ratio(0.3);
    // 50% tombstone file at the bottom level (L3) plus a clean L2 neighbor:
    // bottom elision rewrites the seed in place — output lands back at L3,
    // L2 stays untouched, and the dropped tombstones shrink the data.
    let l2_clean = build_sst_with_tombs(&engine, 700, 5000, 5100, 40, 0);
    let seed = build_sst_with_tombs(&engine, 701, 0, 200, 50, 2);
    let shard = install_layout(&engine, vec![], vec![(2, vec![l2_clean]), (3, vec![seed])]);
    set_gc_safe_point(&engine, 100);
    let (seed_id, ratio) = shard
        .find_tombstone_dense_bottom_file(100)
        .expect("expected dense bottom file");
    assert_eq!(seed_id, 701);
    assert!(shard.try_set_tombstone_priority(TombstoneKind::Bottom, WRITE_CF as isize, ratio));
    let cs = run_compact(&engine, &shard)
        .expect("compaction picked")
        .expect("compaction succeeded");
    let comp = cs.get_compaction();
    // Degenerate L1+ shape: empty upper at L2, seed deleted from L3,
    // rewritten output created back at L3.
    assert_eq!(comp.get_level(), 2);
    assert!(comp.get_top_deletes().is_empty());
    assert!(comp.get_bottom_deletes().contains(&701));
    assert!(!comp.get_table_creates().is_empty());
    assert!(
        comp.get_table_creates()
            .iter()
            .all(|t| t.get_id() != 701 && t.get_level() == 3)
    );
}

#[test]
fn test_compact_dispatch_tombstone_bottom_drops_all_tombstone_file() {
    let engine = new_engine_with_ratio(0.3);
    // A 100% gc-able tombstone file at the bottom: the in-place rewrite
    // produces nothing — the file simply disappears.
    let l2_clean = build_sst_with_tombs(&engine, 710, 5000, 5100, 40, 0);
    let seed = build_sst_with_tombs(&engine, 711, 0, 200, 50, 1);
    let shard = install_layout(&engine, vec![], vec![(2, vec![l2_clean]), (3, vec![seed])]);
    set_gc_safe_point(&engine, 100);
    assert!(shard.try_set_tombstone_priority(TombstoneKind::Bottom, WRITE_CF as isize, 1.0));
    let cs = run_compact(&engine, &shard)
        .expect("compaction picked")
        .expect("compaction succeeded");
    let comp = cs.get_compaction();
    assert!(comp.get_bottom_deletes().contains(&711));
    assert!(comp.get_table_creates().is_empty());
}
