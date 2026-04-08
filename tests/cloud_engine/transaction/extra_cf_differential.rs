// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::time::{Duration, Instant};

use bytes::Bytes;
use kvproto::kvrpcpb::{self, PrewriteRequestPessimisticAction, WriteConflictReason};
use rand::{rngs::StdRng, RngCore, SeedableRng};
use rand_xorshift::XorShiftRng;
use test_cloud_server::{
    alloc_node_id_vec,
    client::{ClusterClient, Error, PrewriteOptions, TxnMutations},
    util::Mutation,
    ServerCluster,
};
#[cfg(any(test, feature = "testexport"))]
use tikv::storage::config::{
    current_extra_cf_pruning_enabled, extra_cf_shadow_validate_enabled,
    set_current_extra_cf_pruning_enabled, set_extra_cf_shadow_validate_for_tests,
};
use tikv_util::config::ReadableDuration;
use txn_types::TimeStamp;

use super::{
    helper::{new_lock_mutation, new_put_mutation},
    util::ts,
};
use crate::{i_to_key, i_to_val};

const EXTRA_CF_TXN_FUZZ_DURATION_ENV: &str = "CSE_EXTRA_CF_TXN_FUZZ_DURATION";
const EXTRA_CF_TXN_DEFAULT_ROUNDS: usize = 3;
const EXTRA_CF_TXN_REPORT_INTERVAL: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, PartialEq, Eq)]
struct ConflictSummary {
    reason: WriteConflictReason,
    start_ts: u64,
    conflict_ts: u64,
    conflict_commit_ts: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ScenarioOutcome {
    Success,
    Conflict(ConflictSummary),
    Unexpected(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ScenarioRecord {
    name: &'static str,
    outcome: ScenarioOutcome,
}

struct ExtraCfModeGuard {
    prev_enabled: bool,
    #[cfg(any(test, feature = "testexport"))]
    prev_shadow: bool,
}

impl ExtraCfModeGuard {
    fn new(enabled: bool) -> Self {
        let prev_enabled = current_extra_cf_pruning_enabled();
        set_current_extra_cf_pruning_enabled(enabled);
        #[cfg(any(test, feature = "testexport"))]
        let prev_shadow = extra_cf_shadow_validate_enabled();
        #[cfg(any(test, feature = "testexport"))]
        set_extra_cf_shadow_validate_for_tests(false);
        Self {
            prev_enabled,
            #[cfg(any(test, feature = "testexport"))]
            prev_shadow,
        }
    }
}

impl Drop for ExtraCfModeGuard {
    fn drop(&mut self) {
        set_current_extra_cf_pruning_enabled(self.prev_enabled);
        #[cfg(any(test, feature = "testexport"))]
        set_extra_cf_shadow_validate_for_tests(self.prev_shadow);
    }
}

#[test]
fn test_extra_cf_transaction_semantics_match_between_modes() {
    test_util::init_log_for_test();

    let duration_override = extra_cf_fuzz_duration_from_env(EXTRA_CF_TXN_FUZZ_DURATION_ENV);
    let nodes = alloc_node_id_vec(1);
    let root_seed = rand::thread_rng().next_u64();
    println!(
        "extra cf txn differential fuzz start: root_seed={root_seed:#x} nodes={nodes:?} duration_override={duration_override:?} default_rounds={}",
        EXTRA_CF_TXN_DEFAULT_ROUNDS,
    );

    let start = Instant::now();
    let mut next_report = EXTRA_CF_TXN_REPORT_INTERVAL;
    let mut completed_rounds = 0;
    let mut round_seed_rng = StdRng::seed_from_u64(root_seed);
    while should_continue_extra_cf_fuzz(
        duration_override,
        start,
        completed_rounds,
        EXTRA_CF_TXN_DEFAULT_ROUNDS,
    ) {
        let seed = round_seed_rng.next_u64();
        let legacy = run_seeded_scenarios(&nodes, seed, false);
        let pruned = run_seeded_scenarios(&nodes, seed, true);
        assert_eq!(
            legacy, pruned,
            "extra cf differential mismatch for seed {seed:#x}\nlegacy={legacy:#?}\npruned={pruned:#?}"
        );
        completed_rounds += 1;

        let elapsed = start.elapsed();
        while duration_override.is_some() && elapsed >= next_report {
            println!(
                "extra cf txn differential fuzz progress: root_seed={root_seed:#x} elapsed={elapsed:?} rounds={completed_rounds} scenarios={}",
                completed_rounds * 7,
            );
            next_report += EXTRA_CF_TXN_REPORT_INTERVAL;
        }
    }

    println!(
        "extra cf txn differential fuzz done: root_seed={root_seed:#x} elapsed={:?} rounds={completed_rounds} scenarios={}",
        start.elapsed(),
        completed_rounds * 7,
    );
}

fn run_seeded_scenarios(nodes: &[u16], seed: u64, pruning_enabled: bool) -> Vec<ScenarioRecord> {
    let _guard = ExtraCfModeGuard::new(pruning_enabled);
    let mut cluster = ServerCluster::new(nodes.to_vec(), |_, cfg| {
        cfg.storage.check_backup_ts = false;
    });
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client();
    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    let mut rng = rng_from_seed(seed);
    let records = vec![
        run_optimistic_extra_cf_conflict(&mut client, &mut rng),
        run_optimistic_success(&mut client, &mut rng),
        run_self_rollback_conflict(&mut client, &mut rng),
        run_acquire_pessimistic_lock_conflict(&mut client, &mut rng),
        run_acquire_pessimistic_lock_success(&mut client, &mut rng),
        run_amend_pessimistic_lock_conflict(&mut client, &mut rng),
        run_mixed_multi_key_conflict(&mut client, &mut rng),
    ];
    client.verify_data_with_ref_store();
    cluster.stop();
    records
}

fn should_continue_extra_cf_fuzz(
    duration_override: Option<Duration>,
    start: Instant,
    completed_rounds: usize,
    default_rounds: usize,
) -> bool {
    match duration_override {
        Some(duration) => completed_rounds == 0 || start.elapsed() < duration,
        None => completed_rounds < default_rounds,
    }
}

fn extra_cf_fuzz_duration_from_env(env_var: &str) -> Option<Duration> {
    match std::env::var(env_var) {
        Ok(value) => Some(Duration::from(
            value
                .parse::<ReadableDuration>()
                .unwrap_or_else(|err| panic!("invalid {}={value:?}: {}", env_var, err)),
        )),
        Err(std::env::VarError::NotPresent) => None,
        Err(err) => panic!("failed to read {}: {}", env_var, err),
    }
}

fn run_optimistic_extra_cf_conflict(
    client: &mut ClusterClient,
    rng: &mut XorShiftRng,
) -> ScenarioRecord {
    let key = seeded_key(rng, "opt_conflict", 0);
    commit_lock_record(client, &key, ts(10), ts(15));

    let mutations = single_mutation_txn_muts(new_put_mutation(key.clone(), i_to_val(1)));
    let outcome = normalize_result(client.kv_prewrite_with_retry_opt_with_options(
        Bytes::from(key.clone()),
        None,
        mutations,
        ts(12),
        PrewriteOptions::default(),
    ));
    ScenarioRecord {
        name: "optimistic_extra_cf_conflict",
        outcome,
    }
}

fn run_optimistic_success(client: &mut ClusterClient, rng: &mut XorShiftRng) -> ScenarioRecord {
    let key = seeded_key(rng, "opt_success", 0);
    commit_lock_record(client, &key, ts(10), ts(15));

    let mutations = single_mutation_txn_muts(new_put_mutation(key.clone(), i_to_val(2)));
    let outcome = match client.kv_prewrite_with_retry_opt_with_options(
        Bytes::from(key.clone()),
        None,
        mutations.clone(),
        ts(20),
        PrewriteOptions::default(),
    ) {
        Ok(()) => normalize_commit_result(client.kv_commit(mutations, ts(20), ts(25), false)),
        Err(err) => normalize_error(err),
    };
    ScenarioRecord {
        name: "optimistic_success",
        outcome,
    }
}

fn run_self_rollback_conflict(client: &mut ClusterClient, rng: &mut XorShiftRng) -> ScenarioRecord {
    let key = seeded_key(rng, "self_rollback", 0);
    rollback_lock_record(client, &key, ts(10));

    let mutations = single_mutation_txn_muts(new_put_mutation(key.clone(), i_to_val(3)));
    let outcome = normalize_result(client.kv_prewrite_with_retry_opt_with_options(
        Bytes::from(key.clone()),
        None,
        mutations,
        ts(10),
        PrewriteOptions::default(),
    ));
    ScenarioRecord {
        name: "self_rollback_conflict",
        outcome,
    }
}

fn run_acquire_pessimistic_lock_conflict(
    client: &mut ClusterClient,
    rng: &mut XorShiftRng,
) -> ScenarioRecord {
    let key = seeded_key(rng, "pes_lock_conflict", 0);
    commit_lock_record(client, &key, ts(10), ts(15));

    let outcome = normalize_pessimistic_lock_result(client.kv_pessimistic_lock(
        Bytes::from(key.clone()),
        vec![Bytes::from(key.clone())],
        ts(12),
        20_000,
        ts(12),
        None,
    ));
    ScenarioRecord {
        name: "acquire_pessimistic_lock_conflict",
        outcome,
    }
}

fn run_acquire_pessimistic_lock_success(
    client: &mut ClusterClient,
    rng: &mut XorShiftRng,
) -> ScenarioRecord {
    let key = seeded_key(rng, "pes_lock_success", 0);
    commit_lock_record(client, &key, ts(10), ts(15));

    let outcome = normalize_pessimistic_lock_result(client.kv_pessimistic_lock(
        Bytes::from(key.clone()),
        vec![Bytes::from(key.clone())],
        ts(12),
        20_000,
        ts(15),
        None,
    ));
    ScenarioRecord {
        name: "acquire_pessimistic_lock_success",
        outcome,
    }
}

fn run_amend_pessimistic_lock_conflict(
    client: &mut ClusterClient,
    rng: &mut XorShiftRng,
) -> ScenarioRecord {
    let key = seeded_key(rng, "amend_conflict", 0);
    commit_put_record(client, &key, ts(20), ts(25));

    let mutations = single_mutation_txn_muts(new_put_mutation(key.clone(), i_to_val(4)));
    let outcome = normalize_result(client.kv_prewrite_with_retry_opt_with_options(
        Bytes::from(key.clone()),
        None,
        mutations,
        ts(10),
        PrewriteOptions {
            for_update_ts: ts(22),
            pessimistic_action: PrewriteRequestPessimisticAction::DoConstraintCheck,
            ..Default::default()
        },
    ));
    ScenarioRecord {
        name: "amend_pessimistic_lock_conflict",
        outcome,
    }
}

fn run_mixed_multi_key_conflict(
    client: &mut ClusterClient,
    rng: &mut XorShiftRng,
) -> ScenarioRecord {
    let key_a = seeded_key(rng, "mixed_batch", 0);
    let key_b = seeded_key(rng, "mixed_batch", 1);
    commit_lock_record(client, &key_b, ts(30), ts(35));

    let mutations = TxnMutations::from_normal(vec![
        new_put_mutation(key_a.clone(), i_to_val(5)),
        new_put_mutation(key_b.clone(), i_to_val(6)),
    ]);
    let outcome = normalize_result(client.kv_prewrite_with_retry_opt_with_options(
        Bytes::from(key_a.clone()),
        None,
        mutations,
        ts(32),
        PrewriteOptions::default(),
    ));
    ScenarioRecord {
        name: "mixed_multi_key_conflict",
        outcome,
    }
}

fn commit_lock_record(
    client: &mut ClusterClient,
    key: &[u8],
    start_ts: TimeStamp,
    commit_ts: TimeStamp,
) {
    let mutations = single_mutation_txn_muts(new_lock_mutation(key.to_vec()));
    client
        .kv_prewrite_with_retry_opt_with_options(
            Bytes::from(key.to_vec()),
            None,
            mutations.clone(),
            start_ts,
            PrewriteOptions::default(),
        )
        .unwrap();
    client
        .kv_commit(mutations, start_ts, commit_ts, false)
        .unwrap();
}

fn rollback_lock_record(client: &mut ClusterClient, key: &[u8], start_ts: TimeStamp) {
    let mutations = single_mutation_txn_muts(new_lock_mutation(key.to_vec()));
    client
        .kv_prewrite_with_retry_opt_with_options(
            Bytes::from(key.to_vec()),
            None,
            mutations.clone(),
            start_ts,
            PrewriteOptions::default(),
        )
        .unwrap();
    client.kv_rollback(mutations, start_ts).unwrap();
}

fn commit_put_record(
    client: &mut ClusterClient,
    key: &[u8],
    start_ts: TimeStamp,
    commit_ts: TimeStamp,
) {
    let mutations = single_mutation_txn_muts(new_put_mutation(key.to_vec(), i_to_val(7)));
    client
        .kv_prewrite_with_retry_opt_with_options(
            Bytes::from(key.to_vec()),
            None,
            mutations.clone(),
            start_ts,
            PrewriteOptions::default(),
        )
        .unwrap();
    client
        .kv_commit(mutations, start_ts, commit_ts, false)
        .unwrap();
}

fn single_mutation_txn_muts(mutation: Mutation) -> TxnMutations {
    TxnMutations::from_normal(vec![mutation])
}

fn normalize_result(result: Result<(), Error>) -> ScenarioOutcome {
    match result {
        Ok(()) => ScenarioOutcome::Success,
        Err(err) => normalize_error(err),
    }
}

fn normalize_commit_result(result: Result<TimeStamp, Error>) -> ScenarioOutcome {
    match result {
        Ok(_) => ScenarioOutcome::Success,
        Err(err) => normalize_error(err),
    }
}

fn normalize_pessimistic_lock_result(
    result: Result<
        (
            Vec<kvrpcpb::PessimisticLockKeyResult>,
            Vec<kvrpcpb::KeyError>,
        ),
        Error,
    >,
) -> ScenarioOutcome {
    match result {
        Ok((_, key_errors)) if key_errors.is_empty() => ScenarioOutcome::Success,
        Ok((_, mut key_errors)) => normalize_key_error(key_errors.remove(0)),
        Err(err) => normalize_error(err),
    }
}

fn normalize_error(err: Error) -> ScenarioOutcome {
    match err {
        Error::WriteConflict(conflict) => ScenarioOutcome::Conflict(conflict_summary(&conflict)),
        Error::KeyError(key_error) => normalize_key_error(key_error),
        Error::KeyErrors(mut key_errors) if !key_errors.is_empty() => {
            normalize_key_error(key_errors.remove(0))
        }
        other => ScenarioOutcome::Unexpected(format!("{other:?}")),
    }
}

fn normalize_key_error(key_error: kvrpcpb::KeyError) -> ScenarioOutcome {
    if key_error.has_conflict() {
        ScenarioOutcome::Conflict(conflict_summary(key_error.get_conflict()))
    } else {
        ScenarioOutcome::Unexpected(format!("{key_error:?}"))
    }
}

fn conflict_summary(conflict: &kvrpcpb::WriteConflict) -> ConflictSummary {
    ConflictSummary {
        reason: conflict.get_reason(),
        start_ts: conflict.get_start_ts(),
        conflict_ts: conflict.get_conflict_ts(),
        conflict_commit_ts: conflict.get_conflict_commit_ts(),
    }
}

fn rng_from_seed(seed: u64) -> XorShiftRng {
    let mut seed_bytes = [0u8; 16];
    seed_bytes[..8].copy_from_slice(&seed.to_le_bytes());
    seed_bytes[8..].copy_from_slice(&(seed ^ 0x9e37_79b9_7f4a_7c15).to_le_bytes());
    XorShiftRng::from_seed(seed_bytes)
}

fn seeded_key(rng: &mut XorShiftRng, label: &str, idx: usize) -> Vec<u8> {
    format!("x123extra_cf_diff_{}_{}_{}", label, idx, rng.next_u32()).into_bytes()
}
