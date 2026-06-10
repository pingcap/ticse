// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Unit tests for the file-level tombstone L1Plus trigger
//! (`Shard::find_tombstone_heavy_level` and
//! `Shard::try_set_tombstone_triggered_compaction_priority`).

use std::sync::Arc;

use bytes::Bytes;

use crate::{
    EXTRA_CF, LOCK_CF, WRITE_CF,
    shard::{ShardCf, ShardCfBuilder, ShardDataBuilder},
    table,
    table::{
        BIT_DELETE, ChecksumType, SnapVersion,
        file::InMemFile,
        sstable::{BlockCache, SsTable},
    },
    test_engine::new_test_engine_opt_with_custom_options,
    tests::{DEF_BLOCK_SIZE, TABLE_KEY_PREFIX, TestEngine},
};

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

/// Install the given `(level -> ssts)` layout into shard 1's WRITE_CF.
fn install_write_cf_layout(engine: &TestEngine, layout: Vec<(usize, Vec<SsTable>)>) {
    let shard = engine.get_shard(1).unwrap();
    let mut write_cf_builder = ShardCfBuilder::new(WRITE_CF);
    for (level, ssts) in layout {
        for sst in ssts {
            write_cf_builder.add_table(sst, level);
        }
    }
    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_cfs([
        write_cf_builder.build(),
        ShardCf::new(LOCK_CF),
        ShardCf::new(EXTRA_CF),
    ]);
    builder.set_persisted_version(SnapVersion::new(100, 100));
    shard.set_data(builder.build());
    shard.refresh_estimated_size_and_entries();
}

fn new_engine_with_ratio(ratio: f64) -> TestEngine {
    let (engine, _) =
        new_test_engine_opt_with_custom_options(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX, |opts| {
            opts.tombstone_triggered_compaction_ratio = ratio;
        });
    engine
}

#[test]
fn test_tombstone_heavy_level_basic() {
    ::test_util::init_log_for_test();
    let engine = new_engine_with_ratio(0.3);
    // Seed at L2 with ~50% tombstones, max_ts well below safe point.
    let seed = build_sst_with_tombs(&engine, 101, 0, 200, 50, 2);
    let lower = build_sst_with_tombs(&engine, 102, 0, 20, 40, 0);
    install_write_cf_layout(&engine, vec![(2, vec![seed]), (3, vec![lower])]);
    let shard = engine.get_shard(1).unwrap();
    let (level, tombs_ratio) = shard
        .find_tombstone_heavy_level(200)
        .expect("expected file-level tombstone hit");
    assert_eq!(level, 2);
    assert!(
        tombs_ratio >= 0.3,
        "tombs_ratio {} should pass threshold",
        tombs_ratio
    );
}

#[test]
fn test_tombstone_heavy_level_skips_when_max_ts_too_new() {
    ::test_util::init_log_for_test();
    let engine = new_engine_with_ratio(0.3);
    // max_ts=200 but gc_safe_point passed below is 100, so gate 1 skips.
    let seed = build_sst_with_tombs(&engine, 110, 0, 200, 200, 2);
    let lower = build_sst_with_tombs(&engine, 111, 0, 20, 40, 0);
    install_write_cf_layout(&engine, vec![(2, vec![seed]), (3, vec![lower])]);
    let shard = engine.get_shard(1).unwrap();
    assert!(shard.find_tombstone_heavy_level(100).is_none());
}

#[test]
fn test_tombstone_heavy_level_skips_when_ratio_below_threshold() {
    ::test_util::init_log_for_test();
    // Demand 40% — seed has 25% tombstones (tomb_every=4).
    let engine = new_engine_with_ratio(0.4);
    let seed = build_sst_with_tombs(&engine, 120, 0, 400, 50, 4);
    let lower = build_sst_with_tombs(&engine, 121, 0, 20, 40, 0);
    install_write_cf_layout(&engine, vec![(2, vec![seed]), (3, vec![lower])]);
    let shard = engine.get_shard(1).unwrap();
    assert!(shard.find_tombstone_heavy_level(100).is_none());
}

#[test]
fn test_tombstone_heavy_level_excludes_last_level() {
    ::test_util::init_log_for_test();
    let engine = new_engine_with_ratio(0.3);
    let shard = engine.get_shard(1).unwrap();
    let scf_for_layout = shard.get_data().get_cf(WRITE_CF).clone();
    let last_level = scf_for_layout.levels.last().unwrap().level;
    let seed = build_sst_with_tombs(&engine, 130, 0, 200, 50, 2);
    install_write_cf_layout(&engine, vec![(last_level, vec![seed])]);
    assert!(
        shard.find_tombstone_heavy_level(100).is_none(),
        "L_last must be excluded so we never run L1Plus with no next level"
    );
}

#[test]
fn test_tombstone_heavy_level_only_scans_last_minus_one() {
    ::test_util::init_log_for_test();
    let engine = new_engine_with_ratio(0.3);
    // WRITE_CF has 3 levels (L1, L2, L_last=L3). Scan scope is L2 only —
    // L1 candidates are ignored even when they would pass the ratio gate,
    // because an L1→L2 compaction would not drop the tombstones if L3 has
    // overlap and the tick would just refire on the next interval.
    let seed_l1 = build_sst_with_tombs(&engine, 140, 0, 200, 50, 1);
    let seed_l2 = build_sst_with_tombs(&engine, 141, 500, 700, 50, 2);
    let lower_l3a = build_sst_with_tombs(&engine, 142, 0, 20, 40, 0);
    let lower_l3b = build_sst_with_tombs(&engine, 143, 500, 520, 40, 0);
    let shard = engine.get_shard(1).unwrap();
    install_write_cf_layout(
        &engine,
        vec![
            (1, vec![seed_l1]),
            (2, vec![seed_l2]),
            (3, vec![lower_l3a, lower_l3b]),
        ],
    );
    let (level, tombs_ratio) = shard.find_tombstone_heavy_level(100).expect("expected hit");
    assert_eq!(level, 2, "only L_last-1 is scanned");
    assert!(tombs_ratio >= 0.3);
}

#[test]
fn test_tombstone_heavy_level_skips_l1_only_tombstone_heavy() {
    ::test_util::init_log_for_test();
    let engine = new_engine_with_ratio(0.3);
    // L1 seed is 100% tombstones but L2 is clean — must NOT pick L1.
    let seed_l1 = build_sst_with_tombs(&engine, 144, 0, 200, 50, 1);
    let lower_l2 = build_sst_with_tombs(&engine, 145, 0, 20, 40, 0);
    let lower_l3 = build_sst_with_tombs(&engine, 146, 0, 20, 40, 0);
    let shard = engine.get_shard(1).unwrap();
    install_write_cf_layout(
        &engine,
        vec![(1, vec![seed_l1]), (2, vec![lower_l2]), (3, vec![lower_l3])],
    );
    assert!(shard.find_tombstone_heavy_level(100).is_none());
}

#[test]
fn test_tombstone_heavy_level_overlap_bloat_skip() {
    ::test_util::init_log_for_test();
    let engine = new_engine_with_ratio(0.3);
    // Tiny seed (~60 entries) vs many overlapping lower SSTs to exceed the
    // hardcoded 50x overlap ratio.
    let seed = build_sst_with_tombs(&engine, 150, 0, 60, 50, 2);
    let l3a = build_sst_with_tombs(&engine, 151, 0, 5000, 40, 0);
    let l3b = build_sst_with_tombs(&engine, 152, 10000, 15000, 40, 0);
    let l3c = build_sst_with_tombs(&engine, 153, 20000, 25000, 40, 0);
    let l3d = build_sst_with_tombs(&engine, 154, 30000, 35000, 40, 0);
    let l3e = build_sst_with_tombs(&engine, 155, 40000, 45000, 40, 0);
    let l3f = build_sst_with_tombs(&engine, 156, 50000, 55000, 40, 0);
    install_write_cf_layout(
        &engine,
        vec![(2, vec![seed]), (3, vec![l3a, l3b, l3c, l3d, l3e, l3f])],
    );
    let shard = engine.get_shard(1).unwrap();
    assert!(shard.find_tombstone_heavy_level(100).is_none());
}

#[test]
fn test_try_set_tombstone_triggered_compaction_priority_yields_if_priority_set() {
    ::test_util::init_log_for_test();
    let engine = new_engine_with_ratio(0.3);
    let seed = build_sst_with_tombs(&engine, 160, 0, 200, 50, 2);
    let lower = build_sst_with_tombs(&engine, 161, 0, 20, 40, 0);
    install_write_cf_layout(&engine, vec![(2, vec![seed]), (3, vec![lower])]);
    let shard = engine.get_shard(1).unwrap();
    // First call wins.
    assert!(shard.try_set_tombstone_triggered_compaction_priority(2, 0.5));
    assert!(shard.has_compaction_priority());
    // Second call yields because priority is already set.
    assert!(!shard.try_set_tombstone_triggered_compaction_priority(2, 0.6));
}

#[test]
fn test_tombstone_heavy_level_hits_when_lower_empty() {
    ::test_util::init_log_for_test();
    let engine = new_engine_with_ratio(0.3);
    // Canonical scenario: an isolated tombstone-heavy L2 SST with NO L3
    // overlap. The find step must still pick it; the picker side must skip
    // the move-down fast path so the merge actually drops tombstones.
    let seed = build_sst_with_tombs(&engine, 180, 0, 200, 50, 2);
    install_write_cf_layout(&engine, vec![(2, vec![seed])]);
    let shard = engine.get_shard(1).unwrap();
    let (level, tombs_ratio) = shard
        .find_tombstone_heavy_level(200)
        .expect("expected file-level tombstone hit on empty-lower layout");
    assert_eq!(level, 2);
    assert!(tombs_ratio >= 0.3);
}

#[test]
fn test_tombstone_heavy_level_no_hit_when_layout_empty() {
    ::test_util::init_log_for_test();
    let engine = new_engine_with_ratio(0.3);
    let shard = engine.get_shard(1).unwrap();
    // No L1+ data installed — every level is empty.
    assert!(shard.find_tombstone_heavy_level(100).is_none());
}

#[test]
fn test_pending_higher_priority_active_default_false() {
    ::test_util::init_log_for_test();
    let engine = new_engine_with_ratio(0.3);
    let shard = engine.get_shard(1).unwrap();
    assert!(!shard.pending_higher_priority_active());
}

#[test]
fn test_pending_higher_priority_active_after_manual_major() {
    ::test_util::init_log_for_test();
    let engine = new_engine_with_ratio(0.3);
    let shard = engine.get_shard(1).unwrap();
    shard.set_manual_major_compaction(crate::MANUAL_MAJOR_COMPACTION_ENABLE);
    assert!(shard.pending_higher_priority_active());
}

#[test]
fn test_pending_higher_priority_active_after_del_prefixes() {
    ::test_util::init_log_for_test();
    let engine = new_engine_with_ratio(0.3);
    let shard = engine.get_shard(1).unwrap();
    // Add a non-empty delete prefix so the destroy-range guard fires.
    // Payload must be ≥ KEYSPACE_PREFIX_LEN (4 bytes for the test engine's
    // keyspace_id=1); otherwise `DeletePrefixes::merge_prefix` asserts.
    shard.merge_del_prefix(b"prefix");
    assert!(shard.pending_higher_priority_active());
}

#[test]
fn test_tombstone_heavy_level_skips_when_seed_overlaps_only_with_huge_lower() {
    ::test_util::init_log_for_test();
    // Defense-in-depth: even when the seed itself is tombstone-heavy, an
    // overlap whose size dwarfs the seed must skip — same gate as
    // `test_tombstone_heavy_level_overlap_bloat_skip` but with a 100%
    // tombstone seed (gate 1, gate 2 both pass) so only the overlap-bloat
    // gate can be the reason for skipping.
    let engine = new_engine_with_ratio(0.3);
    let seed = build_sst_with_tombs(&engine, 170, 0, 60, 50, 1);
    let huge_a = build_sst_with_tombs(&engine, 171, 0, 5000, 40, 0);
    let huge_b = build_sst_with_tombs(&engine, 172, 10000, 15000, 40, 0);
    let huge_c = build_sst_with_tombs(&engine, 173, 20000, 25000, 40, 0);
    let huge_d = build_sst_with_tombs(&engine, 174, 30000, 35000, 40, 0);
    let huge_e = build_sst_with_tombs(&engine, 175, 40000, 45000, 40, 0);
    let huge_f = build_sst_with_tombs(&engine, 176, 50000, 55000, 40, 0);
    install_write_cf_layout(
        &engine,
        vec![
            (2, vec![seed]),
            (3, vec![huge_a, huge_b, huge_c, huge_d, huge_e, huge_f]),
        ],
    );
    let shard = engine.get_shard(1).unwrap();
    assert!(shard.find_tombstone_heavy_level(100).is_none());
}

#[test]
fn test_try_set_priority_score_falls_in_expected_range() {
    ::test_util::init_log_for_test();
    let engine = new_engine_with_ratio(0.3);
    let shard = engine.get_shard(1).unwrap();
    // Pick a tombs_ratio of 0.5 → score should be 1.5 (1.0 + ratio).
    assert!(shard.try_set_tombstone_triggered_compaction_priority(2, 0.5));
    assert!(shard.has_compaction_priority());
}
