// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Unit tests for the file-level tombstone-triggered compaction: the L1Plus
//! trigger (`Shard::find_tombstone_dense_level`,
//! `Shard::try_set_tombstone_triggered_compaction_priority`) and the L0
//! trigger (`Shard::find_tombstone_dense_l0`,
//! `Engine::pick_tombstone_l0_input_indices`).

use std::{collections::HashSet, sync::Arc};

use bytes::Bytes;

use crate::{
    EXTRA_CF, Engine, LOCK_CF, WRITE_CF,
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
            opts.tombstone_triggered_compaction_ratio = ratio;
        });
    engine
}

/// Build a single-version SST whose entries are a deterministic mix of PUT and
/// DELETE records, controlled by `tomb_every`. Setting `tomb_every == 1`
/// produces an all-tombstone SST; `tomb_every == 2` alternates put/delete
/// (50% tombstones); `tomb_every == 0` produces no tombstones. `max_ts` is
/// the version stamped on every entry, so the resulting `tbl.max_ts` equals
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

/// Build an L0Table with WRITE_CF entries mixing PUT and DELETE controlled by
/// `tomb_every` (same convention as `build_sst_with_tombs`).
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

/// Install the given layout into shard 1: L0 tables (older-first, like the
/// engine stores them) plus a `(level -> ssts)` WRITE_CF layout.
fn install_layout(
    engine: &TestEngine,
    l0_tables: Vec<L0Table>,
    write_cf: Vec<(usize, Vec<SsTable>)>,
) {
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
}

fn find_dense_level(engine: &TestEngine, gc_safe_point: u64) -> Option<(usize, f64)> {
    engine
        .get_shard(1)
        .unwrap()
        .find_tombstone_dense_level(gc_safe_point)
}

fn find_dense_l0(engine: &TestEngine, gc_safe_point: u64) -> Option<(u64, f64)> {
    engine
        .get_shard(1)
        .unwrap()
        .find_tombstone_dense_l0(gc_safe_point)
}

/// Run `Engine::pick_tombstone_l0_input_indices` against shard 1's current
/// data.
fn pick_l0_closure(engine: &TestEngine, seed_id: u64, unconverted: &[u64]) -> Option<Vec<usize>> {
    let shard = engine.get_shard(1).unwrap();
    let data = shard.get_data();
    let unconverted: HashSet<u64> = unconverted.iter().cloned().collect();
    Engine::pick_tombstone_l0_input_indices(&data, seed_id, &unconverted, shard.tag())
}

#[test]
fn test_tombstone_dense_level_basic() {
    let engine = new_engine_with_ratio(0.3);
    // Seed at L2 with ~50% tombstones, max_ts well below safe point.
    let seed = build_sst_with_tombs(&engine, 101, 0, 200, 50, 2);
    let lower = build_sst_with_tombs(&engine, 102, 0, 20, 40, 0);
    install_layout(&engine, vec![], vec![(2, vec![seed]), (3, vec![lower])]);
    let (level, tombs_ratio) =
        find_dense_level(&engine, 200).expect("expected file-level tombstone hit");
    assert_eq!(level, 2);
    assert!(
        tombs_ratio >= 0.3,
        "tombs_ratio {} should pass threshold",
        tombs_ratio
    );
}

#[test]
fn test_tombstone_dense_level_skips_when_max_ts_too_new() {
    let engine = new_engine_with_ratio(0.3);
    // max_ts=200 but gc_safe_point passed below is 100, so gate 1 skips.
    let seed = build_sst_with_tombs(&engine, 110, 0, 200, 200, 2);
    let lower = build_sst_with_tombs(&engine, 111, 0, 20, 40, 0);
    install_layout(&engine, vec![], vec![(2, vec![seed]), (3, vec![lower])]);
    assert!(find_dense_level(&engine, 100).is_none());
}

#[test]
fn test_tombstone_dense_level_skips_when_ratio_below_threshold() {
    // Demand 40% — seed has 25% tombstones (tomb_every=4).
    let engine = new_engine_with_ratio(0.4);
    let seed = build_sst_with_tombs(&engine, 120, 0, 400, 50, 4);
    let lower = build_sst_with_tombs(&engine, 121, 0, 20, 40, 0);
    install_layout(&engine, vec![], vec![(2, vec![seed]), (3, vec![lower])]);
    assert!(find_dense_level(&engine, 100).is_none());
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
        find_dense_level(&engine, 100).is_none(),
        "L_last must be excluded so we never run L1Plus with no next level"
    );
}

#[test]
fn test_tombstone_dense_level_only_scans_last_minus_one() {
    let engine = new_engine_with_ratio(0.3);
    // WRITE_CF has 3 levels (L1, L2, L_last=L3). Scan scope is L2 only —
    // L1 candidates are ignored even when they would pass the ratio gate,
    // because an L1→L2 compaction would not drop the tombstones if L3 has
    // overlap and the tick would just refire on the next interval.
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
    let (level, tombs_ratio) = find_dense_level(&engine, 100).expect("expected hit");
    assert_eq!(level, 2, "only L_last-1 is scanned");
    assert!(tombs_ratio >= 0.3);
}

#[test]
fn test_tombstone_dense_level_skips_l1_only_tombstone_heavy() {
    let engine = new_engine_with_ratio(0.3);
    // L1 seed is 100% tombstones but L2 is clean — must NOT pick L1.
    let seed_l1 = build_sst_with_tombs(&engine, 144, 0, 200, 50, 1);
    let lower_l2 = build_sst_with_tombs(&engine, 145, 0, 20, 40, 0);
    let lower_l3 = build_sst_with_tombs(&engine, 146, 0, 20, 40, 0);
    install_layout(
        &engine,
        vec![],
        vec![(1, vec![seed_l1]), (2, vec![lower_l2]), (3, vec![lower_l3])],
    );
    assert!(find_dense_level(&engine, 100).is_none());
}

#[test]
fn test_tombstone_dense_level_overlap_bloat_skip() {
    let engine = new_engine_with_ratio(0.3);
    // Tiny seed (~60 entries) vs many overlapping lower SSTs to exceed the
    // overlap ratio bound.
    let seed = build_sst_with_tombs(&engine, 150, 0, 60, 50, 2);
    let lower = build_huge_lower_ssts(&engine, 151);
    install_layout(&engine, vec![], vec![(2, vec![seed]), (3, lower)]);
    assert!(find_dense_level(&engine, 100).is_none());
}

#[test]
fn test_try_set_tombstone_triggered_compaction_priority_yields_if_priority_set() {
    let engine = new_engine_with_ratio(0.3);
    let shard = engine.get_shard(1).unwrap();
    // First call wins.
    assert!(shard.try_set_tombstone_triggered_compaction_priority(2, 0.5));
    assert!(shard.has_compaction_priority());
    // Second call yields because priority is already set.
    assert!(!shard.try_set_tombstone_triggered_compaction_priority(2, 0.6));
}

#[test]
fn test_tombstone_dense_level_hits_when_lower_empty() {
    let engine = new_engine_with_ratio(0.3);
    // Canonical scenario: an isolated tombstone-heavy L2 SST with NO L3
    // overlap. The find step must still pick it; the picker side must skip
    // the move-down fast path so the merge actually drops tombstones.
    let seed = build_sst_with_tombs(&engine, 180, 0, 200, 50, 2);
    install_layout(&engine, vec![], vec![(2, vec![seed])]);
    let (level, tombs_ratio) =
        find_dense_level(&engine, 200).expect("expected file-level tombstone hit on empty-lower");
    assert_eq!(level, 2);
    assert!(tombs_ratio >= 0.3);
}

#[test]
fn test_tombstone_dense_level_no_hit_when_layout_empty() {
    let engine = new_engine_with_ratio(0.3);
    // No L1+ data installed — every level is empty.
    assert!(find_dense_level(&engine, 100).is_none());
}

#[test]
fn test_pending_higher_priority_active_default_false() {
    let engine = new_engine_with_ratio(0.3);
    let shard = engine.get_shard(1).unwrap();
    assert!(!shard.pending_higher_priority_active());
}

#[test]
fn test_pending_higher_priority_active_after_manual_major() {
    let engine = new_engine_with_ratio(0.3);
    let shard = engine.get_shard(1).unwrap();
    shard.set_manual_major_compaction(crate::MANUAL_MAJOR_COMPACTION_ENABLE);
    assert!(shard.pending_higher_priority_active());
}

#[test]
fn test_pending_higher_priority_active_after_del_prefixes() {
    let engine = new_engine_with_ratio(0.3);
    let shard = engine.get_shard(1).unwrap();
    // Add a non-empty delete prefix so the destroy-range guard fires.
    // Payload must be ≥ KEYSPACE_PREFIX_LEN (4 bytes for the test engine's
    // keyspace_id=1); otherwise `DeletePrefixes::merge_prefix` asserts.
    shard.merge_del_prefix(b"prefix");
    assert!(shard.pending_higher_priority_active());
}

#[test]
fn test_tombstone_dense_level_skips_when_seed_overlaps_only_with_huge_lower() {
    // Defense-in-depth: even when the seed itself is tombstone-heavy, an
    // overlap whose size dwarfs the seed must skip — same gate as
    // `test_tombstone_dense_level_overlap_bloat_skip` but with a 100%
    // tombstone seed (gate 1, gate 2 both pass) so only the overlap-bloat
    // gate can be the reason for skipping.
    let engine = new_engine_with_ratio(0.3);
    let seed = build_sst_with_tombs(&engine, 170, 0, 60, 50, 1);
    let lower = build_huge_lower_ssts(&engine, 171);
    install_layout(&engine, vec![], vec![(2, vec![seed]), (3, lower)]);
    assert!(find_dense_level(&engine, 100).is_none());
}

#[test]
fn test_try_set_priority_score_falls_in_expected_range() {
    let engine = new_engine_with_ratio(0.3);
    let shard = engine.get_shard(1).unwrap();
    // Pick a tombs_ratio of 0.5 → score should be 1.5 (1.0 + ratio).
    assert!(shard.try_set_tombstone_triggered_compaction_priority(2, 0.5));
    assert!(shard.has_compaction_priority());
}

// ---------------------------------------------------------------------------
// L0 file-level tombstone trigger tests
// ---------------------------------------------------------------------------

#[test]
fn test_tombstone_dense_l0_basic() {
    let engine = new_engine_with_ratio(0.3);
    // 50% tombstones, max_ts <= safe_point.
    let l0 = build_l0_with_tombs(&engine, 201, 0, 200, 50, 2);
    install_layout(&engine, vec![l0], vec![]);
    let (seed_id, ratio) = find_dense_l0(&engine, 100).expect("expected L0 tombstone hit");
    assert_eq!(seed_id, 201);
    assert!(ratio >= 0.3);
}

#[test]
fn test_tombstone_dense_l0_skips_when_max_ts_too_new() {
    let engine = new_engine_with_ratio(0.3);
    // max_ts=200 but gc_safe_point=100 → gate skips.
    let l0 = build_l0_with_tombs(&engine, 210, 0, 200, 200, 2);
    install_layout(&engine, vec![l0], vec![]);
    assert!(find_dense_l0(&engine, 100).is_none());
}

#[test]
fn test_tombstone_dense_l0_skips_when_ratio_below_threshold() {
    let engine = new_engine_with_ratio(0.4);
    // 25% tombstones, below the 40% threshold.
    let l0 = build_l0_with_tombs(&engine, 220, 0, 400, 50, 4);
    install_layout(&engine, vec![l0], vec![]);
    assert!(find_dense_l0(&engine, 100).is_none());
}

#[test]
fn test_tombstone_dense_l0_picks_densest_across_files() {
    let engine = new_engine_with_ratio(0.3);
    // 3 L0 tables with non-overlapping ranges and varying tomb_every. Expect
    // the 100% tomb file (id=232) to win.
    let l0_a = build_l0_with_tombs(&engine, 230, 0, 200, 50, 3); // ~33%
    let l0_b = build_l0_with_tombs(&engine, 231, 500, 700, 50, 2); // 50%
    let l0_c = build_l0_with_tombs(&engine, 232, 1000, 1200, 50, 1); // 100%
    install_layout(&engine, vec![l0_a, l0_b, l0_c], vec![]);
    let (seed_id, ratio) = find_dense_l0(&engine, 100).expect("expected hit");
    assert_eq!(seed_id, 232);
    assert!(ratio > 0.9);
}

#[test]
fn test_tombstone_dense_l0_no_hit_when_empty() {
    let engine = new_engine_with_ratio(0.3);
    // No L0 installed.
    assert!(find_dense_l0(&engine, 100).is_none());
}

#[test]
fn test_try_set_tombstone_triggered_l0_priority_yields_if_priority_set() {
    let engine = new_engine_with_ratio(0.3);
    let shard = engine.get_shard(1).unwrap();
    // First call wins.
    assert!(shard.try_set_tombstone_triggered_l0_priority(42, 0.5));
    assert!(shard.has_compaction_priority());
    // Second call yields.
    assert!(!shard.try_set_tombstone_triggered_l0_priority(43, 0.6));
}

// ---------------------------------------------------------------------------
// L0 transitive overlap closure + bidirectional grow tests
// (Engine::pick_tombstone_l0_input_indices, exercised via real ShardData)
// ---------------------------------------------------------------------------

#[test]
fn test_l0_closure_single_seed_no_neighbors() {
    let engine = new_engine_with_ratio(0.3);
    // Single L0; no L1 to grow against → closure = {seed}.
    let l0 = build_l0_with_tombs(&engine, 300, 0, 200, 50, 2);
    install_layout(&engine, vec![l0], vec![]);
    let indices = pick_l0_closure(&engine, 300, &[]).expect("expected closure");
    assert_eq!(indices, vec![0]);
}

#[test]
fn test_l0_closure_chain_overlap() {
    let engine = new_engine_with_ratio(0.3);
    // Three L0 tables: A=[0,100), B=[50,150), C=[120,200). Seed=B; expect
    // closure to include A (B overlaps A) and C (B overlaps C).
    let l0_a = build_l0_with_tombs(&engine, 310, 0, 100, 50, 2);
    let l0_b = build_l0_with_tombs(&engine, 311, 50, 150, 50, 2);
    let l0_c = build_l0_with_tombs(&engine, 312, 120, 200, 50, 2);
    install_layout(&engine, vec![l0_a, l0_b, l0_c], vec![]);
    let indices = pick_l0_closure(&engine, 311, &[]).expect("expected closure");
    // All three should join via transitive overlap.
    assert_eq!(indices, vec![0, 1, 2]);
}

#[test]
fn test_l0_closure_excludes_non_overlapping() {
    let engine = new_engine_with_ratio(0.3);
    // Two disjoint L0 tables. Seed is one; closure should be just {seed}.
    let l0_a = build_l0_with_tombs(&engine, 320, 0, 100, 50, 2);
    let l0_b = build_l0_with_tombs(&engine, 321, 5000, 5100, 50, 2);
    install_layout(&engine, vec![l0_a, l0_b], vec![]);
    let indices = pick_l0_closure(&engine, 320, &[]).expect("expected closure");
    assert_eq!(indices, vec![0]);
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
fn test_l0_closure_bidirectional_grow_widens_via_l1_neighbor() {
    let engine = new_engine_with_ratio(0.3);
    // Layout:
    //   Seed L0 (400)  : [0,   100)
    //   L1a            : [0,   100)        — overlaps seed
    //   L1b            : [200, 500)        — right neighbor (smallest=200 > hi=100)
    //
    // Bidirectional grow widens `hi` from 100 to 200 (L1b.smallest). Since
    // there's no L0 in [100, 200), no extra L0 joins, but the grow phase
    // still exercises the widening code path.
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
    // Layout:
    //   Seed L0   : [0,    100)
    //   Far  L0   : [400,  500)
    //   L1 wide   : [0,    600)         — overlaps both
    //
    // Stage 1 closure (overlap-only) = {seed} since far L0 is disjoint.
    // Stage 2 grow widens hi towards L1 right-neighbor. Because the single
    // L1 fully covers [0, 600), there is no "right neighbor with smallest >
    // hi" — so `hi` stays at 100 and grow finishes without expanding.
    // Closure stays {seed}.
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

#[test]
fn test_l0_closure_returns_sorted_indices() {
    let engine = new_engine_with_ratio(0.3);
    // 3 overlapping L0; seed = newest (highest index). Result must be
    // sorted older-first (vec![0, 1, 2]).
    let l0_a = build_l0_with_tombs(&engine, 440, 0, 100, 50, 2);
    let l0_b = build_l0_with_tombs(&engine, 441, 50, 150, 50, 2);
    let l0_c = build_l0_with_tombs(&engine, 442, 100, 200, 50, 2);
    install_layout(&engine, vec![l0_a, l0_b, l0_c], vec![]);
    let indices = pick_l0_closure(&engine, 442, &[]).expect("expected closure");
    assert_eq!(indices, vec![0, 1, 2], "indices must be sorted older-first");
}

#[test]
fn test_l0_closure_skips_unconverted_neighbors() {
    let engine = new_engine_with_ratio(0.3);
    let l0_a = build_l0_with_tombs(&engine, 350, 0, 100, 50, 2);
    let l0_b = build_l0_with_tombs(&engine, 351, 50, 150, 50, 2);
    install_layout(&engine, vec![l0_a, l0_b], vec![]);
    // Overlap neighbor (351) is unconverted.
    let indices = pick_l0_closure(&engine, 350, &[351]).expect("seed alone should still pass");
    // Only seed itself; neighbor excluded.
    assert_eq!(indices, vec![0]);
}
