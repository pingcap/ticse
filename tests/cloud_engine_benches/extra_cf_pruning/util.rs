// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use api_version::ApiV2;
use criterion::{black_box, BatchSize, Bencher};
use kvengine::{read::TsFilterStats, SnapAccess, EXTRA_CF};
use kvproto::kvrpcpb::{Assertion, Op};
use slog::Level;
use test_cloud_server::{
    alloc_node_id,
    client::{ClusterClient, TxnMutations},
    must_wait,
    util::Mutation,
    ServerCluster,
};
use tikv::storage::mvcc::CloudReader;
use tikv_util::config::ReadableSize;
use txn_types::{Key, TimeStamp};

pub(crate) const KEY_PREFIX: &str = "x123";

const FEW_VERSION_COUNT: usize = 4;
const LONG_HISTORY_OLD_VERSIONS: usize = 1 << 16;
const LONG_HISTORY_TAIL_VERSIONS: usize = 64;
const LOCK_CHAIN_OLD_VERSIONS: usize = 512;
const LOCK_CHAIN_TAIL_VERSIONS: usize = 32;
const BATCH_KEY_COUNT: usize = 64;
const BATCH_HISTORY_VERSIONS: usize = 64;

#[derive(Clone, Copy)]
pub(crate) struct Mode {
    pub label: &'static str,
    pub pruning_enabled: bool,
}

pub(crate) const MODES: [Mode; 2] = [
    Mode {
        label: "legacy",
        pruning_enabled: false,
    },
    Mode {
        label: "pruned",
        pruning_enabled: true,
    },
];

pub(crate) struct SingleKeyBenchCase {
    pub name: &'static str,
    pub preflight: String,
    pub snap: SnapAccess,
    pub key: Key,
    pub probe_start_ts: TimeStamp,
    pub threshold: TimeStamp,
    pub expect_conflict: bool,
    _cluster: ServerCluster,
}

pub(crate) struct BatchBenchCase {
    pub name: &'static str,
    pub preflight: String,
    pub snap: SnapAccess,
    pub keys: Vec<Key>,
    pub probe_start_ts: TimeStamp,
    pub thresholds: Vec<TimeStamp>,
    _cluster: ServerCluster,
}

struct LongHistoryFixture {
    cluster: ServerCluster,
    snap: SnapAccess,
    key: Key,
    probe_start_ts: TimeStamp,
    max_commit_ts: TimeStamp,
    preflight: String,
}

pub(crate) fn build_single_key_cases() -> Vec<SingleKeyBenchCase> {
    vec![
        build_few_versions_case(),
        build_long_history_no_conflict_case(),
        build_recent_conflict_case(),
    ]
}

pub(crate) fn build_strategy_cases() -> Vec<SingleKeyBenchCase> {
    vec![
        build_few_versions_case(),
        build_lock_chain_no_conflict_case(),
        build_pessimistic_stale_start_ts_case(),
    ]
}

pub(crate) fn build_batch_cases() -> Vec<BatchBenchCase> {
    vec![build_sorted_batch_case()]
}

pub(crate) fn bench_single_key_case(b: &mut Bencher<'_>, case: &SingleKeyBenchCase, mode: Mode) {
    b.iter_batched(
        || CloudReader::new_with_pruning_enabled(case.snap.clone(), false, mode.pruning_enabled),
        |mut reader| {
            let result = reader
                .find_extra_cf_conflict_record(&case.key, case.probe_start_ts, case.threshold)
                .unwrap();
            assert_eq!(result.is_some(), case.expect_conflict, "case={}", case.name);
            black_box(result);
        },
        BatchSize::SmallInput,
    );
}

pub(crate) fn bench_single_key_strategy(
    b: &mut Bencher<'_>,
    case: &SingleKeyBenchCase,
    mode: Mode,
) {
    b.iter_batched(
        || CloudReader::new_with_pruning_enabled(case.snap.clone(), false, mode.pruning_enabled),
        |mut reader| {
            let result = reader
                .find_extra_cf_conflict_record(&case.key, case.probe_start_ts, case.threshold)
                .unwrap();
            assert_eq!(result.is_some(), case.expect_conflict, "case={}", case.name);
            black_box(result);
        },
        BatchSize::SmallInput,
    );
}

pub(crate) fn bench_batch_case(b: &mut Bencher<'_>, case: &BatchBenchCase, mode: Mode) {
    b.iter_batched(
        || CloudReader::new_with_pruning_enabled(case.snap.clone(), false, mode.pruning_enabled),
        |mut reader| {
            for (key, threshold) in case.keys.iter().zip(case.thresholds.iter()) {
                let result = reader
                    .find_extra_cf_conflict_record(key, case.probe_start_ts, *threshold)
                    .unwrap();
                assert!(
                    result.is_none(),
                    "batch case {} unexpectedly found conflict for key {:?}",
                    case.name,
                    key
                );
                black_box(result);
            }
        },
        BatchSize::SmallInput,
    );
}

pub(crate) fn i_to_key(i: usize) -> Vec<u8> {
    format!("{KEY_PREFIX}extra_cf_prune_{:08}", i).into_bytes()
}

fn build_few_versions_case() -> SingleKeyBenchCase {
    let (cluster, mut client, node_id) = new_cluster();
    let raw_key = i_to_key(1);
    let mut max_commit_ts = TimeStamp::zero();
    for _ in 0..FEW_VERSION_COUNT {
        max_commit_ts = commit_lock_record(&mut client, &raw_key);
    }
    let probe_start_ts = client.get_ts();
    let region_id = client.get_region_id(&raw_key);
    let snap = cluster
        .get_kvengine(node_id)
        .get_snap_access(region_id)
        .unwrap();
    let preflight = format_case_layout(
        "few_versions_no_conflict",
        &snap,
        region_id,
        &raw_key,
        max_commit_ts,
    );

    SingleKeyBenchCase {
        name: "few_versions_no_conflict",
        preflight,
        snap,
        key: Key::from_raw(&raw_key),
        probe_start_ts,
        threshold: max_commit_ts,
        expect_conflict: false,
        _cluster: cluster,
    }
}

fn build_long_history_no_conflict_case() -> SingleKeyBenchCase {
    let fixture = build_long_history_fixture(2, "long_history_no_conflict");
    SingleKeyBenchCase {
        name: "long_history_no_conflict",
        preflight: fixture.preflight,
        snap: fixture.snap,
        key: fixture.key,
        probe_start_ts: fixture.probe_start_ts,
        threshold: fixture.max_commit_ts,
        expect_conflict: false,
        _cluster: fixture.cluster,
    }
}

fn build_recent_conflict_case() -> SingleKeyBenchCase {
    let fixture = build_long_history_fixture(3, "recent_conflict");
    SingleKeyBenchCase {
        name: "recent_conflict",
        preflight: fixture.preflight,
        snap: fixture.snap,
        key: fixture.key,
        probe_start_ts: fixture.probe_start_ts,
        threshold: fixture.max_commit_ts.prev(),
        expect_conflict: true,
        _cluster: fixture.cluster,
    }
}

fn build_lock_chain_no_conflict_case() -> SingleKeyBenchCase {
    let fixture = build_long_history_fixture_params(
        4,
        "lock_chain_no_conflict",
        LOCK_CHAIN_OLD_VERSIONS,
        LOCK_CHAIN_TAIL_VERSIONS,
    );
    SingleKeyBenchCase {
        name: "lock_chain_no_conflict",
        preflight: fixture.preflight,
        snap: fixture.snap,
        key: fixture.key,
        probe_start_ts: fixture.probe_start_ts,
        threshold: fixture.max_commit_ts,
        expect_conflict: false,
        _cluster: fixture.cluster,
    }
}

/// Simulates a pessimistic transaction where for_update_ts >> start_ts.
///
/// The probe uses an old start_ts (captured before old history is written)
/// but a recent threshold (= max_commit_ts, acting as for_update_ts).
/// This gap is large enough to trigger the two-step fallback in the
/// heuristic, so the benchmark shows both strategies converge.
fn build_pessimistic_stale_start_ts_case() -> SingleKeyBenchCase {
    let (cluster, mut client, node_id) = new_cluster();
    let raw_key = i_to_key(5);
    let region_id = client.get_region_id(&raw_key);

    // Capture start_ts BEFORE writing history — simulates a long-lived
    // pessimistic transaction that started early.
    let stale_start_ts = client.get_ts();

    for _ in 0..LOCK_CHAIN_OLD_VERSIONS {
        commit_lock_record(&mut client, &raw_key);
    }

    wait_for_extra_cf_stable(&cluster, node_id, region_id, "pessimistic_stale");

    let mut max_commit_ts = TimeStamp::zero();
    for _ in 0..LOCK_CHAIN_TAIL_VERSIONS {
        max_commit_ts = commit_lock_record(&mut client, &raw_key);
    }

    let snap = cluster
        .get_kvengine(node_id)
        .get_snap_access(region_id)
        .unwrap();
    let preflight = format_case_layout(
        "pessimistic_stale",
        &snap,
        region_id,
        &raw_key,
        max_commit_ts,
    );

    SingleKeyBenchCase {
        name: "pessimistic_stale_start_ts",
        preflight,
        snap,
        key: Key::from_raw(&raw_key),
        probe_start_ts: stale_start_ts,
        threshold: max_commit_ts,
        expect_conflict: false,
        _cluster: cluster,
    }
}

fn build_sorted_batch_case() -> BatchBenchCase {
    let (cluster, mut client, node_id) = new_cluster();
    let raw_keys = (0..BATCH_KEY_COUNT)
        .map(|i| i_to_key(10_000 + i))
        .collect::<Vec<_>>();
    let region_id = client.get_region_id(&raw_keys[0]);
    for _ in 0..BATCH_HISTORY_VERSIONS {
        for raw_key in &raw_keys {
            commit_lock_record(&mut client, raw_key);
        }
    }

    wait_for_extra_cf_stable(&cluster, node_id, region_id, "sorted_batch_prewrite");

    let mut thresholds = Vec::with_capacity(raw_keys.len());
    for raw_key in &raw_keys {
        thresholds.push(commit_lock_record(&mut client, raw_key));
    }

    let probe_start_ts = client.get_ts();
    let snap = cluster
        .get_kvengine(node_id)
        .get_snap_access(region_id)
        .unwrap();
    let preflight = format_case_layout(
        "sorted_batch_prewrite",
        &snap,
        region_id,
        &raw_keys[0],
        thresholds[0],
    );

    BatchBenchCase {
        name: "sorted_batch_prewrite",
        preflight,
        snap,
        keys: raw_keys.iter().map(|key| Key::from_raw(key)).collect(),
        probe_start_ts,
        thresholds,
        _cluster: cluster,
    }
}

fn build_long_history_fixture(key_idx: usize, label: &'static str) -> LongHistoryFixture {
    build_long_history_fixture_params(
        key_idx,
        label,
        LONG_HISTORY_OLD_VERSIONS,
        LONG_HISTORY_TAIL_VERSIONS,
    )
}

fn build_long_history_fixture_params(
    key_idx: usize,
    label: &'static str,
    old_versions: usize,
    tail_versions: usize,
) -> LongHistoryFixture {
    let (cluster, mut client, node_id) = new_cluster();
    let raw_key = i_to_key(key_idx);
    let region_id = client.get_region_id(&raw_key);

    for _ in 0..old_versions {
        commit_lock_record(&mut client, &raw_key);
    }

    wait_for_extra_cf_stable(&cluster, node_id, region_id, label);

    let mut max_commit_ts = TimeStamp::zero();
    for _ in 0..tail_versions {
        max_commit_ts = commit_lock_record(&mut client, &raw_key);
    }

    let probe_start_ts = client.get_ts();
    let snap = cluster
        .get_kvengine(node_id)
        .get_snap_access(region_id)
        .unwrap();
    let preflight = format_case_layout(label, &snap, region_id, &raw_key, max_commit_ts);
    LongHistoryFixture {
        cluster,
        snap,
        key: Key::from_raw(&raw_key),
        probe_start_ts,
        max_commit_ts,
        preflight,
    }
}

fn new_cluster() -> (ServerCluster, ClusterClient, u16) {
    let node_id = alloc_node_id();
    let cluster = ServerCluster::new(vec![node_id], |_, conf| {
        conf.log_level = Level::Warning.into();
        conf.log.level = Level::Warning.into();
        conf.raft_store.enable_inner_key_offset = false;
        conf.coprocessor.region_split_size = ReadableSize::gb(1);

        // Keep write buffer small so long history setup reliably spills to SSTs.
        conf.rocksdb.writecf.write_buffer_size = ReadableSize::kb(16);
        conf.rocksdb.writecf.block_size = ReadableSize::kb(32);
        conf.rocksdb.writecf.target_file_size_base = ReadableSize::kb(32);
    });
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client();
    let keyspace_id = ApiV2::get_u32_keyspace_id_by_key(KEY_PREFIX.as_bytes()).unwrap();
    client.split_keyspace(keyspace_id);
    cluster.wait_pd_region_count(3);
    (cluster, client, node_id)
}

fn single_key_lock_mutations(key: &[u8]) -> TxnMutations {
    TxnMutations::from_normal(vec![Mutation {
        key: key.to_vec().into(),
        value: Vec::new().into(),
        op: Op::Lock,
        assertion: Assertion::None,
    }])
}

fn commit_lock_record(client: &mut ClusterClient, key: &[u8]) -> TimeStamp {
    let start_ts = client.get_ts();
    let muts = single_key_lock_mutations(key);
    client
        .kv_prewrite_with_retry(muts.primary(), None, muts.clone(), start_ts)
        .unwrap();
    let commit_ts = client.get_ts();
    client.kv_commit(muts, start_ts, commit_ts, false).unwrap();
    commit_ts
}

fn wait_for_extra_cf_stable(cluster: &ServerCluster, node_id: u16, region_id: u64, label: &str) {
    let engine = cluster.get_kvengine(node_id);
    must_wait(
        || {
            let stats = engine.get_shard_stat(region_id);
            stats.cfs[EXTRA_CF]
                .levels
                .iter()
                .any(|level| level.num_tables > 0)
        },
        20,
        || {
            let stats = engine.get_shard_stat(region_id);
            format!(
                "{label}: extra cf never reached stable. memtables={}, l0_tables={}, extra_levels={:?}",
                stats.mem_table_count, stats.l0_table_count, stats.cfs[EXTRA_CF].levels
            )
        },
    );
}

fn format_case_layout(
    label: &str,
    snap: &SnapAccess,
    region_id: u64,
    raw_key: &[u8],
    threshold: TimeStamp,
) -> String {
    let mut prune_stats = TsFilterStats::default();
    let _iter =
        snap.build_pruned_extra_cf_iter(raw_key, threshold.into_inner(), false, &mut prune_stats);
    let layout = format!(
        "region_id={region_id} threshold={} candidates(mem={}, l0={}, stable={}) filtered(mem={}, l0={}, stable={}) survivors(mem={}, l0={}, stable={})",
        threshold.into_inner(),
        prune_stats.candidate_memtables,
        prune_stats.candidate_l0s,
        prune_stats.candidate_stables,
        prune_stats.pruned_memtables_by_max_ts,
        prune_stats.pruned_l0s_by_max_ts,
        prune_stats.pruned_stables_by_max_ts,
        prune_stats.surviving_memtables,
        prune_stats.surviving_l0s,
        prune_stats.surviving_stables,
    );

    if label.contains("long_history")
        || label.contains("sorted_batch")
        || label.contains("recent_conflict")
        || label.contains("lock_chain")
        || label.contains("pessimistic_stale")
    {
        assert!(
            prune_stats.candidate_stables > 0 || prune_stats.candidate_l0s > 0,
            "{}: expected old history to spill out of a single writable memtable, got {}",
            label,
            layout,
        );
        assert!(
            prune_stats.candidate_memtables > 0 || prune_stats.candidate_l0s > 0,
            "{}: expected a recent tail outside stable data, got {}",
            label,
            layout,
        );
    }
    layout
}
