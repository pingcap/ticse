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

use rstest::rstest;
use tikv_util::HandyRwLock;

use super::*;
use crate::{
    apply::ChangeSet,
    compaction::MAJOR_COMPACTION_MIN_REQUEST_VERSION,
    dfs, store_bool, store_u64,
    test_engine::{self, TestEngine},
};

fn setup(slots: usize, fallback: bool) -> (TestEngine, CompactRunner, Instant) {
    setup_with_local_limit(slots, fallback, None)
}

fn setup_with_local_limit(
    slots: usize,
    fallback: bool,
    local_limit: Option<usize>,
) -> (TestEngine, CompactRunner, Instant) {
    let (engine, _) =
        test_engine::new_test_engine_opt_with_custom_options(false, 4096, "", |opts| {
            opts.num_compactors = slots;
            opts.num_local_compactors = local_limit.and_then(std::num::NonZeroUsize::new);
            // Local-first tests drive their own runner and metrics snapshots.
            opts.for_restore = local_limit.is_some();
            opts.allow_fallback_local = fallback;
        });
    let (_tx, rx) = tikv_util::mpsc::unbounded();
    let mut runner = CompactRunner::new(engine.engine.clone(), rx);
    runner.jitter = |range| (range.start() + range.end()) / 2;
    runner.recorded_attempts = Some(Vec::new());
    (engine, runner, Instant::now())
}

fn add_shard(engine: &Engine, id: u64) -> Arc<Shard> {
    let mut snapshot = test_engine::new_initial_cs(false);
    snapshot.set_shard_id(id);
    snapshot.mut_snapshot().mut_properties().set_shard_id(id);
    engine.ingest(ChangeSet::new(snapshot), true).unwrap();
    engine.get_shard(id).unwrap()
}

fn set_major(shard: &Shard, score: f64) {
    store_bool(&shard.initial_flushed, true);
    *shard.compaction_priority.wl() = Some(CompactionPriority::Major {
        score,
        is_manual: true,
    });
}

fn local_error() -> AttemptOutcome {
    AttemptOutcome::Executed(Some(Err(Error::DfsError(dfs::Error::NotExists(100)))))
}

fn assert_slots(runner: &CompactRunner, occupied: usize) {
    assert_eq!(runner.occupied_slots, occupied);
    assert_eq!(
        runner
            .entries
            .values()
            .filter(|entry| {
                matches!(entry.phase, Phase::Running { .. } | Phase::Draining { .. })
            })
            .count(),
        occupied,
    );
    assert!(occupied <= runner.engine.opts.num_compactors);
    assert_eq!(
        runner.occupied_local_slots,
        runner
            .entries
            .values()
            .filter(|entry| matches!(
                entry.phase,
                Phase::Running { remote: false, .. } | Phase::Draining { remote: false, .. }
            ))
            .count()
    );
    assert!(
        runner.occupied_local_slots
            <= runner
                .local_limit
                .unwrap_or(runner.engine.opts.num_compactors)
    );
}

fn starts(runner: &mut CompactRunner) -> Vec<AttemptFinish> {
    mem::take(runner.recorded_attempts.as_mut().unwrap())
}

fn retry(runner: &CompactRunner, id_ver: IdVer) -> &Retry {
    &runner.entries[&id_ver].pending().unwrap().retry
}

fn complete(
    runner: &mut CompactRunner,
    mut attempt: AttemptFinish,
    outcome: AttemptOutcome,
    now: Instant,
) {
    attempt.outcome = outcome;
    attempt.finished_at = now;
    assert!(runner.finish(attempt));
}

#[test]
fn test_operation_identity_ignores_scores_and_target_order() {
    use CompactionPriority::*;

    let priority = L0 {
        score: 1.0,
        size_triggered: false,
        file_candidate: Some(10),
    };
    assert!(priority.same_operation(&L0 {
        score: 2.0,
        size_triggered: false,
        file_candidate: Some(10),
    }));
    assert!(!priority.same_operation(&L0 {
        score: 1.0,
        size_triggered: false,
        file_candidate: Some(11),
    }));
    assert!(!priority.same_operation(&L0 {
        score: 1.0,
        size_triggered: true,
        file_candidate: Some(10),
    }));
    assert!(!priority.same_operation(&ColumnarL0 { score: 1.0 }));

    let priority = ColumnarMajor {
        table_ids_to_add: vec![1, 2],
        table_ids_to_clear: vec![3, 4],
        is_manual: false,
        schema_version: 100,
    };
    let reordered = ColumnarMajor {
        table_ids_to_add: vec![2, 1, 1],
        table_ids_to_clear: vec![4, 3],
        is_manual: false,
        schema_version: 100,
    };
    assert!(priority.same_operation(&reordered));
    assert!(reordered.same_operation(&priority));
    assert!(!priority.same_operation(&ColumnarMajor {
        table_ids_to_add: vec![1, 2],
        table_ids_to_clear: vec![4],
        is_manual: false,
        schema_version: 100,
    }));
    assert!(!priority.same_operation(&ColumnarMajor {
        table_ids_to_add: vec![1, 2],
        table_ids_to_clear: vec![3, 4],
        is_manual: false,
        schema_version: 101,
    }));
    let fts = FtsCompactL2 {
        lp_key: vec![1],
        file_ids: vec![10, 20],
    };
    assert!(fts.same_operation(&FtsCompactL2 {
        lp_key: vec![1],
        file_ids: vec![20, 10, 10],
    }));
    assert!(!fts.same_operation(&FtsCompactL2 {
        lp_key: vec![2],
        file_ids: vec![10, 20],
    }));
}

#[derive(Clone, Copy)]
enum WorkerExit {
    BeforePoll,
    Cancelled,
    Panic,
    Completed,
}

#[rstest]
#[case::before_poll(WorkerExit::BeforePoll)]
#[case::cancelled(WorkerExit::Cancelled)]
#[case::panic(WorkerExit::Panic)]
#[case::completed(WorkerExit::Completed)]
fn test_finish_guard_reports_once_on_worker_exit(#[case] exit: WorkerExit) {
    use std::{
        future::Future,
        panic::{AssertUnwindSafe, catch_unwind},
        task::{Context, Poll},
    };

    let (engine, ..) = setup_with_local_limit(1, false, Some(1));
    let shard = engine.get_shard(1).unwrap();
    let remote = RemoteCompactor::new("http://worker/compact".into(), true);
    let mut completed = Vec::new();
    let mut guard = FinishGuard::new(
        AttemptFinish {
            id: 42,
            shard,
            outcome: AttemptOutcome::Aborted,
            assigned_remote: true,
            destination: None,
            remote_failed: false,
            schema_version: 0,
            columnar_gc_schema: None,
            finished_at: Instant::now(),
        },
        |finish| completed.push(finish),
    );

    let mut future = Box::pin(BACKGROUND_COMPACTION.scope(
        RemoteRoute::new(Some(RemoteSelection::default())),
        async move {
            let finish = guard.finish_mut();
            finish.schema_version = 100;
            BACKGROUND_COMPACTION.with(|route| {
                route.destination.replace(Some(remote));
                route.remote_failed.set(true);
            });
            match exit {
                WorkerExit::BeforePoll => panic!("unexpected poll"),
                WorkerExit::Cancelled => std::future::pending::<()>().await,
                WorkerExit::Panic => panic!("compaction worker panicked"),
                WorkerExit::Completed => finish.outcome = AttemptOutcome::Executed(None),
            }
        },
    ));

    if !matches!(exit, WorkerExit::BeforePoll) {
        let mut cx = Context::from_waker(futures::task::noop_waker_ref());
        let poll = catch_unwind(AssertUnwindSafe(|| future.as_mut().poll(&mut cx)));
        match exit {
            WorkerExit::Cancelled => assert!(matches!(poll, Ok(Poll::Pending))),
            WorkerExit::Panic => assert!(poll.is_err()),
            WorkerExit::Completed => assert!(matches!(poll, Ok(Poll::Ready(())))),
            WorkerExit::BeforePoll => unreachable!(),
        }
    }
    drop(future);

    assert_eq!(completed.len(), 1);
    let finish = completed.pop().unwrap();
    assert_eq!(finish.id, 42);
    assert!(finish.assigned_remote);
    let polled = !matches!(exit, WorkerExit::BeforePoll);
    assert_eq!(finish.schema_version, if polled { 100 } else { 0 });
    assert_eq!(finish.destination.is_some(), polled);
    assert_eq!(finish.remote_failed, polled);
    if matches!(exit, WorkerExit::Completed) {
        assert!(matches!(finish.outcome, AttemptOutcome::Executed(None)));
    } else {
        assert!(matches!(finish.outcome, AttemptOutcome::Aborted));
    }
}

#[test]
fn test_shard_activation_wrapper_and_version_fence() {
    let (engine, ..) = setup_with_local_limit(1, false, Some(1));
    let shard = engine.get_shard(1).unwrap();
    let id_ver = shard.id_ver();
    let stale = IdVer::new(id_ver.id, id_ver.ver + 1);

    assert!(shard.is_active());
    engine.set_shard_active_at(stale, false, None);
    assert!(shard.is_active());
    engine.set_shard_active(id_ver.id, false);
    assert!(!shard.is_active());
    engine.set_shard_active_at(stale, true, Some(100));
    assert!(!shard.is_active());
    engine.set_shard_active_at(id_ver, true, Some(100));
    assert!(shard.is_active());
    engine.set_shard_active(id_ver.id, false);
    engine.set_shard_active(id_ver.id, true);
    assert!(shard.is_active());
    engine.set_shard_active(u64::MAX, true);
}

#[test]
fn test_retained_candidates_displace_lower_scores() {
    let mut candidates = Vec::new();
    for id in 1..=5 {
        assert_eq!(
            retain_candidate(
                &mut candidates,
                4,
                Candidate {
                    id_ver: IdVer::new(id, 1),
                    score: id as f64,
                }
            ),
            id == 5
        );
    }
    assert_eq!(
        candidates
            .iter()
            .map(|candidate| candidate.id_ver.id)
            .collect::<Vec<_>>(),
        [5, 4, 3, 2]
    );
}

#[rstest]
#[case(5, 0, &[5, 4], &[])]
#[case(5, 1, &[4, 3], &[])]
#[case(5, 3, &[2], &[1])]
#[case(4, 3, &[1], &[])]
fn test_selection_reuses_candidates_and_rescans_only_for_omitted_work(
    #[case] count: u64,
    #[case] lost_routes: u64,
    #[case] first: &[u64],
    #[case] second: &[u64],
) {
    let (engine, mut runner, now) = setup(2, false);
    let client = &engine.comp_client;
    client.set_configured_compactor("http://a/compact".into());
    for id in 1..=count {
        let shard = if id == 1 {
            engine.get_shard(1).unwrap()
        } else {
            add_shard(&engine, id)
        };
        set_major(&shard, id as f64);
        assert!(runner.trigger(shard.id_ver()));
        if id > count - lost_routes {
            let Phase::Pending(job) = &mut runner.entries.get_mut(&shard.id_ver()).unwrap().phase
            else {
                unreachable!()
            };
            job.retry.route = RetryRoute::Remote { preferred: None };
        }
    }

    let (mut wakeup, omitted) = runner.collect_candidates(now);
    assert_eq!(omitted, count > 4);
    assert_eq!(wakeup, None);
    assert_eq!(runner.candidates.len(), 4);
    let storage = runner.candidates.as_ptr();
    let lookups = runner.shard_lookups;
    if lost_routes != 0 {
        client.set_configured_compactor(String::new());
    }
    runner.dispatch_candidates(now, &mut wakeup);
    assert_eq!(wakeup, None);
    assert_eq!(runner.candidates.as_ptr(), storage);
    assert_eq!(
        runner.shard_lookups - lookups,
        first.len() + lost_routes as usize
    );
    assert_slots(&runner, first.len());
    assert_eq!(
        starts(&mut runner)
            .iter()
            .map(|a| a.shard.id)
            .collect::<Vec<_>>(),
        first
    );
    if !runner.is_full() && omitted {
        assert_eq!(runner.schedule_if_needed(false, Some(now), now), None);
    }
    assert_eq!(
        starts(&mut runner)
            .iter()
            .map(|a| a.shard.id)
            .collect::<Vec<_>>(),
        second
    );
    assert_slots(&runner, first.len() + second.len());
}

#[test]
fn test_full_pool_rechecks_all_due_jobs_on_completion() {
    let (engine, mut runner, now) = setup(1, false);
    let current = engine.get_shard(1).unwrap();
    let a = add_shard(&engine, 2);
    let b = add_shard(&engine, 3);
    set_major(&current, 1.0);
    assert!(runner.trigger(current.id_ver()));
    assert_eq!(runner.schedule_if_needed(true, None, now), None);
    let running = starts(&mut runner).pop().unwrap();
    set_major(&a, 2.0);
    assert!(runner.trigger(a.id_ver()));
    set_major(&b, 3.0);
    assert!(runner.trigger(b.id_ver()));
    let lookups = runner.shard_lookups;
    let later = now + Duration::from_secs(2);
    assert_eq!(runner.schedule_if_needed(true, Some(now), later), None);
    assert_eq!(runner.shard_lookups, lookups);
    assert_slots(&runner, 1);
    complete(&mut runner, running, local_error(), later);
    assert_slots(&runner, 0);
    assert_eq!(runner.schedule_if_needed(true, None, later), None);
    assert_eq!(starts(&mut runner)[0].shard.id, b.id);
    assert_slots(&runner, 1);
}

#[test]
fn test_duplicate_triggers_check_only_the_notified_shard_until_deadline() {
    let (engine, mut runner, now) = setup(1, false);
    let a = engine.get_shard(1).unwrap();
    let b = add_shard(&engine, 2);
    set_major(&a, 4.0);
    set_major(&b, 2.0);
    assert!(runner.trigger(a.id_ver()));
    assert!(runner.trigger(b.id_ver()));
    assert_eq!(runner.schedule_if_needed(true, None, now), None);
    let attempt_a = starts(&mut runner).pop().unwrap();
    complete(&mut runner, attempt_a, local_error(), now);
    assert_slots(&runner, 0);
    assert_eq!(runner.schedule_if_needed(true, None, now), None);
    let b_running = starts(&mut runner).pop().unwrap();
    assert_eq!(b_running.shard.id, b.id);
    complete(
        &mut runner,
        b_running,
        local_error(),
        now + Duration::from_secs(1),
    );
    let deadline = now + Duration::from_millis(1500);
    assert_eq!(runner.schedule_if_needed(true, None, now), Some(deadline));

    set_major(&a, 5.0);
    let lookups = runner.shard_lookups;
    for _ in 0..MESSAGE_BATCH_SIZE {
        assert_eq!(
            runner.handle_message(CompactMsg::Trigger(b.id_ver())),
            Some(false)
        );
    }
    assert_eq!(
        runner.schedule_if_needed(false, Some(deadline), now),
        Some(deadline)
    );
    assert_eq!(runner.shard_lookups - lookups, MESSAGE_BATCH_SIZE);
    assert_eq!(
        runner.entries[&a.id_ver()]
            .pending()
            .unwrap()
            .priority
            .score(),
        4.0
    );
    assert_eq!(
        runner.schedule_if_needed(false, Some(deadline), deadline),
        None
    );
    assert_eq!(starts(&mut runner)[0].shard.id, a.id);
    assert_slots(&runner, 1);
}

#[test]
fn test_trigger_uses_cached_demand_and_drops_vanished_priority() {
    let (engine, mut runner, _) = setup(1, false);
    let shard = engine.get_shard(1).unwrap();
    let id_ver = shard.id_ver();
    store_bool(&shard.initial_flushed, true);
    shard.pending_ops.wl().trim_over_bound = true;
    assert!(shard.try_set_file_gc_triggered_l1_plus_priority(1, 0.5));
    assert!(runner.trigger(id_ver));
    assert!(matches!(
        runner.entries[&id_ver].pending().unwrap().priority,
        CompactionPriority::L1Plus { file_gc: true, .. }
    ));
    *shard.compaction_priority.wl() = None;
    assert!(runner.trigger(id_ver));
    assert!(!runner.entries.contains_key(&id_ver));
    assert!(!runner.trigger(id_ver));
}

#[test]
fn test_apply_releases_only_the_original_version_and_rechecks_live_demand() {
    let (engine, mut runner, now) = setup(1, false);
    let shard = engine.get_shard(1).unwrap();
    let id_ver = shard.id_ver();
    let previous = IdVer::new(shard.id, shard.ver - 1);
    set_major(&shard, 1.0);
    for id_ver in [previous, id_ver] {
        runner.entries.entry(id_ver).or_default().phase = Phase::AwaitApply;
    }
    *shard.compaction_priority.wl() = Some(CompactionPriority::DestroyRange);
    assert!(!runner.trigger(id_ver));
    assert!(runner.applied(previous));
    assert!(!runner.entries.contains_key(&previous));
    assert!(matches!(runner.entries[&id_ver].phase, Phase::AwaitApply));
    assert_eq!(runner.schedule_if_needed(true, None, now), None);
    assert!(starts(&mut runner).is_empty());
    assert!(runner.applied(id_ver));
    assert_eq!(runner.schedule_if_needed(true, None, now), None);
    assert_eq!(starts(&mut runner).len(), 1);
    assert_slots(&runner, 1);
}

#[rstest]
#[case(false)]
#[case(true)]
fn test_activate_waits_for_the_highest_barrier_and_apply_rechecks_demand(#[case] demand: bool) {
    let (engine, mut runner, now) = setup(1, false);
    let shard = engine.get_shard(1).unwrap();
    let id_ver = shard.id_ver();
    shard.set_active(false);
    store_u64(&shard.meta_seq, 119);
    assert!(runner.activate(id_ver, Some(120)));
    assert!(!runner.activate(id_ver, None));
    assert!(!runner.activate(id_ver, Some(115)));
    assert_eq!(runner.entries[&id_ver].pause_until, Some(120));
    assert!(runner.activate(id_ver, Some(125)));
    shard.set_active(true);
    if demand {
        set_major(&shard, 1.0);
    }
    runner.trigger(id_ver);
    assert_eq!(runner.schedule_if_needed(true, None, now), None);
    store_u64(&shard.meta_seq, 120);
    assert!(!runner.applied(id_ver));
    assert_eq!(runner.entries[&id_ver].pause_until, Some(125));
    store_u64(&shard.meta_seq, 125);
    assert!(runner.applied(id_ver));
    assert_eq!(runner.schedule_if_needed(true, None, now), None);
    assert_eq!(starts(&mut runner).len(), usize::from(demand));
    assert_eq!(runner.entries.contains_key(&id_ver), demand);
    assert_slots(&runner, usize::from(demand));
}

#[rstest]
#[case(false)]
#[case(true)]
fn test_clear_drains_exactly_once_across_reactivation(#[case] active_at_finish: bool) {
    let (engine, mut runner, now) = setup(1, false);
    let shard = engine.get_shard(1).unwrap();
    let id_ver = shard.id_ver();
    set_major(&shard, 1.0);
    runner.trigger(id_ver);
    runner.schedule_if_needed(true, None, now);
    let old = starts(&mut runner).pop().unwrap();
    let old_id = old.id;
    assert!(runner.clear(id_ver));
    assert!(!runner.clear(id_ver));
    assert!(matches!(runner.entries[&id_ver].phase, Phase::Draining { id, .. } if id == old_id));
    assert_slots(&runner, 1);
    shard.set_active(false);
    let barrier = shard.get_meta_sequence() + 1;
    assert!(runner.activate(id_ver, Some(barrier)));
    shard.set_active(active_at_finish);
    complete(&mut runner, old, AttemptOutcome::Aborted, now);
    assert_slots(&runner, 0);
    assert_eq!(runner.entries[&id_ver].pause_until, Some(barrier));
    assert_eq!(runner.schedule_if_needed(true, None, now), None);
    assert!(starts(&mut runner).is_empty());
    shard.set_active(true);
    store_u64(&shard.meta_seq, barrier);
    assert!(runner.applied(id_ver));
    runner.schedule_if_needed(true, None, now);
    let next = starts(&mut runner).pop().unwrap();
    assert!(next.id > old_id);
    assert!(!runner.finish(AttemptFinish { id: old_id, ..next }));
    assert_slots(&runner, 1);
}

#[rstest]
#[case(false)]
#[case(true)]
fn test_only_valid_output_enters_await_apply(#[case] valid: bool) {
    let (engine, mut runner, now) = setup(1, false);
    let shard = engine.get_shard(1).unwrap();
    let id_ver = shard.id_ver();
    set_major(&shard, 1.0);
    assert!(runner.trigger(id_ver));
    runner.schedule_if_needed(true, None, now);
    let attempt = starts(&mut runner).pop().unwrap();
    let mut result = pb::ChangeSet::new();
    result.set_shard_id(id_ver.id);
    result.set_shard_ver(id_ver.ver);
    if valid {
        result.set_major_compaction(pb::MajorCompaction::new());
    }
    complete(
        &mut runner,
        attempt,
        AttemptOutcome::Executed(Some(Ok(result))),
        now,
    );
    assert_slots(&runner, 0);
    if valid {
        assert!(matches!(runner.entries[&id_ver].phase, Phase::AwaitApply));
        assert!(shard.is_compacting());
    } else {
        assert_eq!(
            retry(&runner, id_ver).ready_at,
            Some(now + Duration::from_millis(1500))
        );
        assert!(!shard.is_compacting());
    }
}

#[test]
fn test_empty_attempt_respects_backoff_after_refresh() {
    let (engine, mut runner, now) = setup(1, false);
    let shard = engine.get_shard(1).unwrap();
    let id_ver = shard.id_ver();
    shard.set_property(
        crate::MANUAL_MAJOR_COMPACTION,
        crate::MANUAL_MAJOR_COMPACTION_ENABLE,
    );
    set_major(&shard, 1.0);
    shard.refresh_states();
    assert!(runner.trigger(id_ver));
    runner.schedule_if_needed(true, None, now);
    let running = starts(&mut runner).pop().unwrap();
    complete(&mut runner, running, AttemptOutcome::Executed(None), now);
    assert_slots(&runner, 0);
    let deadline = now + Duration::from_millis(1500);
    assert_eq!(retry(&runner, id_ver).ready_at, Some(deadline));
    assert!(!runner.trigger(id_ver));
    assert_eq!(runner.schedule_if_needed(true, None, now), Some(deadline));
}

#[rstest]
#[case(false)]
#[case(true)]
fn test_retry_budget_survives_score_and_crosses_execution_routes(#[case] fallback: bool) {
    let (engine, mut runner, mut now) = setup(1, fallback);
    let shard = engine.get_shard(1).unwrap();
    let id_ver = shard.id_ver();
    engine
        .comp_client
        .set_configured_compactor("http://a/compact".into());
    set_major(&shard, 1.0);
    assert!(runner.trigger(id_ver));
    for (index, delay_ms) in [1500, 3000, 6000, 7500, 7500, 225_000, 225_000]
        .iter()
        .copied()
        .enumerate()
    {
        assert_eq!(runner.schedule_if_needed(true, None, now), None);
        assert_slots(&runner, 1);
        let mut attempt = starts(&mut runner).pop().unwrap();
        assert_eq!(
            attempt.destination.is_some(),
            !fallback || index < FAST_RETRIES as usize
        );
        let outcome = if attempt.destination.is_some() {
            attempt.remote_failed = true;
            AttemptOutcome::Executed(Some(Err(Error::RemoteCompactorIsBusy("busy".into()))))
        } else {
            local_error()
        };
        complete(&mut runner, attempt, outcome, now);
        assert_slots(&runner, 0);
        let deadline = now + Duration::from_millis(delay_ms);
        assert_eq!(retry(&runner, id_ver).failures, index as u64 + 1);
        assert_eq!(retry(&runner, id_ver).ready_at, Some(deadline));
        set_major(&shard, index as f64 + 2.0);
        assert!(runner.trigger(id_ver));
        assert_eq!(runner.schedule_if_needed(true, None, now), Some(deadline));
        now = deadline;
    }
    *shard.compaction_priority.wl() = Some(CompactionPriority::DestroyRange);
    assert!(runner.trigger(id_ver));
    assert_eq!(retry(&runner, id_ver).failures, 0);
    assert_eq!(retry(&runner, id_ver).ready_at, None);
}

#[rstest]
#[case(false)]
#[case(true)]
fn test_remote_only_route_wait_restores_the_original_deadline(#[case] deadline_elapsed: bool) {
    let (engine, mut runner, now) = setup(1, false);
    let shard = engine.get_shard(1).unwrap();
    let id_ver = shard.id_ver();
    let client = &engine.comp_client;
    client.set_configured_compactor("http://a/compact".into());
    set_major(&shard, 1.0);
    runner.trigger(id_ver);
    runner.schedule_if_needed(true, None, now);
    let mut attempt = starts(&mut runner).pop().unwrap();
    attempt.remote_failed = true;
    complete(
        &mut runner,
        attempt,
        AttemptOutcome::Executed(Some(Err(Error::RemoteCompaction(
            "temporarily unavailable".into(),
        )))),
        now,
    );
    client.set_configured_compactor(String::new());
    assert_eq!(runner.schedule_if_needed(true, None, now), None);
    assert_slots(&runner, 0);
    let deadline = now + Duration::from_millis(1500);
    assert_eq!(retry(&runner, id_ver).ready_at, Some(deadline));
    let at = if deadline_elapsed {
        deadline
    } else {
        now + Duration::from_secs(1)
    };
    client.set_configured_compactor("http://b/compact".into());
    let wakeup = runner.schedule_if_needed(true, None, at);
    if !deadline_elapsed {
        assert_eq!(wakeup, Some(deadline));
        assert_slots(&runner, 0);
        assert_eq!(runner.schedule_if_needed(false, wakeup, deadline), None);
    } else {
        assert_eq!(wakeup, None);
    }
    assert_slots(&runner, 1);
    assert_eq!(
        starts(&mut runner)[0]
            .destination
            .as_ref()
            .unwrap()
            .remote_url,
        "http://b/compact"
    );
}

#[rstest]
#[case(false, false)]
#[case(false, true)]
#[case(true, false)]
fn test_incompatible_route_probes_or_uses_alternative_or_fallback(
    #[case] fallback: bool,
    #[case] alternative: bool,
) {
    let (engine, mut runner, now) = setup(1, fallback);
    let shard = engine.get_shard(1).unwrap();
    let id_ver = shard.id_ver();
    let client = &engine.comp_client;
    let a = "http://a/compact";
    let b = "http://b/compact";
    client.set_configured_compactor(a.into());
    set_major(&shard, 1.0);
    runner.trigger(id_ver);
    runner.schedule_if_needed(true, None, now);
    let mut attempt = starts(&mut runner).pop().unwrap();
    attempt.remote_failed = true;
    complete(
        &mut runner,
        attempt,
        AttemptOutcome::Executed(Some(Err(Error::IncompatibleRemoteCompactor {
            url: a.into(),
            msg: "unsupported".into(),
        }))),
        now,
    );
    assert_eq!(retry(&runner, id_ver).failures, 1);
    if fallback {
        assert_eq!(runner.schedule_if_needed(true, None, now), None);
    } else {
        let probe = now + Duration::from_secs(225);
        assert_eq!(runner.schedule_if_needed(true, None, now), Some(probe));
        if alternative {
            client.add_remote_compactor(b.into());
            assert_eq!(runner.schedule_if_needed(true, Some(probe), now), None);
        } else {
            assert_eq!(runner.schedule_if_needed(false, Some(probe), probe), None);
        }
    }
    let attempt = starts(&mut runner).pop().unwrap();
    assert_eq!(
        attempt
            .destination
            .as_ref()
            .map(|remote| remote.remote_url.as_str()),
        if fallback {
            None
        } else if alternative {
            Some(b)
        } else {
            Some(a)
        }
    );
    assert_slots(&runner, 1);
}

#[test]
fn test_only_attributed_ordinary_failures_evict_a_registration() {
    let (engine, mut runner, mut now) = setup(1, false);
    let shard = engine.get_shard(1).unwrap();
    let id_ver = shard.id_ver();
    let client = &engine.comp_client;
    let url = "http://a/compact";
    assert!(client.add_remote_compactor(url.into()));
    set_major(&shard, 1.0);
    runner.trigger(id_ver);
    for (index, contacted) in [true, false, true, false, true].iter().copied().enumerate() {
        runner.schedule_if_needed(true, None, now);
        let mut attempt = starts(&mut runner).pop().unwrap();
        let err = if contacted {
            attempt.remote_failed = true;
            Error::RemoteCompaction("temporarily unavailable".into())
        } else if index == 1 {
            attempt.remote_failed = true;
            Error::RemoteCompactorIsBusy("busy".into())
        } else {
            Error::DfsError(dfs::Error::NotExists(100))
        };
        complete(
            &mut runner,
            attempt,
            AttemptOutcome::Executed(Some(Err(err))),
            now,
        );
        assert_eq!(
            client.get_remote_compactors().contains(&url.to_owned()),
            index < 4
        );
        now = retry(&runner, id_ver).ready_at.unwrap();
    }
    assert_eq!(runner.schedule_if_needed(true, None, now), None);
    assert_slots(&runner, 0);
}

#[rstest]
#[case(false)]
#[case(true)]
fn test_spawned_attempt_selects_remote_at_first_rpc(#[case] is_retry: bool) {
    use hyper::{
        Body, Response, Server,
        service::{make_service_fn, service_fn},
    };

    let (engine, _) =
        crate::test_engine::new_test_engine_opt_with_custom_options(false, 4096, "", |opts| {
            opts.num_compactors = 1;
            opts.allow_fallback_local = false;
            opts.compaction_request_version = MAJOR_COMPACTION_MIN_REQUEST_VERSION;
        });
    let (_tx, rx) = tikv_util::mpsc::unbounded();
    let mut runner = CompactRunner::new(engine.engine.clone(), rx);
    let shard = engine.get_shard(1).unwrap();
    store_bool(&shard.initial_flushed, true);
    crate::test_engine::install_lock_cf_test_table(&engine, 100, &[(0, vec![1])]);
    let priority = CompactionPriority::Major {
        score: 2.0,
        is_manual: true,
    };
    *shard.compaction_priority.wl() = Some(priority.clone());

    let runtime = engine.fs.get_runtime();
    let (received, requests) = std::sync::mpsc::channel();
    let server = {
        let _guard = runtime.enter();
        Server::bind(&"127.0.0.1:0".parse().unwrap()).serve(make_service_fn(move |_| {
            let received = received.clone();
            async move {
                Ok::<_, std::convert::Infallible>(service_fn(move |req| {
                    received.send(req.uri().path().to_owned()).unwrap();
                    async { Ok::<_, std::convert::Infallible>(Response::new(Body::empty())) }
                }))
            }
        }))
    };
    let addr = server.local_addr();
    let server = runtime.spawn(server);
    let retired = format!("http://{addr}/retired");
    engine.comp_client.set_configured_compactor(retired.clone());

    // Dispatch before replacing the route while the only execution thread
    // is held back from preparing the request.
    let (started, ready) = std::sync::mpsc::channel();
    let (release, blocked) = std::sync::mpsc::channel();
    runner.thread_pool.spawn(async move {
        started.send(()).unwrap();
        blocked.recv_timeout(Duration::from_secs(10)).unwrap();
    });
    ready.recv_timeout(Duration::from_secs(10)).unwrap();
    assert!(runner.trigger(shard.id_ver()));
    if is_retry {
        let Phase::Pending(job) = &mut runner.entries.get_mut(&shard.id_ver()).unwrap().phase
        else {
            unreachable!()
        };
        job.retry.route = RetryRoute::Remote {
            preferred: Some(RemoteCompactor::new(retired, true)),
        };
    }
    assert_eq!(runner.schedule_if_needed(true, None, Instant::now()), None);
    assert!(runner.is_full());
    engine
        .comp_client
        .set_configured_compactor(format!("http://{addr}/replacement"));
    release.send(()).unwrap();
    assert_eq!(
        requests.recv_timeout(Duration::from_secs(10)).unwrap(),
        "/replacement"
    );
    server.abort();
}

#[rstest]
#[case(false)]
#[case(true)]
fn test_local_first_retry_prefers_free_local_slot(#[case] fallback: bool) {
    let (engine, mut runner, now) = setup_with_local_limit(2, fallback, Some(1));
    let local = engine.get_shard(1).unwrap();
    let overflow = add_shard(&engine, 2);
    set_major(&local, 3.0);
    set_major(&overflow, 2.0);
    engine
        .comp_client
        .set_configured_compactor("http://worker/compact".into());
    runner.trigger(local.id_ver());
    runner.trigger(overflow.id_ver());
    runner.schedule_if_needed(true, None, now);
    let mut attempts = starts(&mut runner);
    assert_eq!(attempts.len(), 2);
    let mut remote = attempts.pop().unwrap();
    let local_attempt = attempts.pop().unwrap();
    assert!(!local_attempt.assigned_remote);
    assert!(remote.assigned_remote);
    remote.remote_failed = true;
    complete(
        &mut runner,
        remote,
        AttemptOutcome::Executed(Some(Err(Error::RemoteCompactorIsBusy("busy".into())))),
        now,
    );
    let deadline = retry(&runner, overflow.id_ver()).ready_at.unwrap();
    engine.comp_client.set_configured_compactor(String::new());
    assert_eq!(runner.schedule_if_needed(true, None, deadline), None);
    assert_slots(&runner, 1);
    runner.publish_metrics();
    {
        let metrics = engine.compaction_metrics.lock().unwrap();
        assert_eq!(metrics.pending, 1);
        assert_eq!(metrics.oldest_pending, Some(now));
        assert_eq!(metrics.running_by_location(), (1, 0));
    }
    local.set_active(false);
    assert!(runner.clear(local.id_ver()));
    assert_slots(&runner, 1);
    complete(&mut runner, local_attempt, AttemptOutcome::Aborted, now);
    assert_eq!(runner.schedule_if_needed(true, None, now), Some(deadline));
    // A restored worker does not prevent using the newly available local slot.
    engine
        .comp_client
        .set_configured_compactor("http://replacement/compact".into());
    runner.schedule_if_needed(true, Some(deadline), deadline);
    let retry = starts(&mut runner).pop().unwrap();
    assert_eq!(retry.shard.id_ver(), overflow.id_ver());
    assert!(!retry.assigned_remote);
    assert_slots(&runner, 1);
}

#[rstest]
#[case(false)]
#[case(true)]
fn test_local_fallback_waits_for_capacity(#[case] incompatible: bool) {
    let (engine, mut runner, mut now) = setup_with_local_limit(4, true, Some(1));
    let local = engine.get_shard(1).unwrap();
    set_major(&local, 5.0);
    runner.trigger(local.id_ver());
    engine
        .comp_client
        .set_configured_compactor("http://worker/compact".into());
    for id in 2..=4 {
        let shard = add_shard(&engine, id);
        set_major(&shard, id as f64);
        runner.trigger(shard.id_ver());
    }
    runner.schedule_if_needed(true, None, now);
    let mut attempts = starts(&mut runner);
    let local_attempt = attempts.remove(0);
    assert!(!local_attempt.assigned_remote);
    for round in 1..=if incompatible { 1 } else { FAST_RETRIES } {
        assert_eq!(attempts.len(), 3);
        for mut attempt in attempts {
            assert!(attempt.assigned_remote);
            attempt.remote_failed = true;
            let error = if incompatible {
                Error::IncompatibleRemoteCompactor {
                    url: "http://worker/compact".into(),
                    msg: "unsupported".into(),
                }
            } else {
                Error::RemoteCompactorIsBusy("busy".into())
            };
            complete(
                &mut runner,
                attempt,
                AttemptOutcome::Executed(Some(Err(error))),
                now,
            );
        }
        assert_slots(&runner, 1);
        if !incompatible {
            now = retry(&runner, IdVer::new(2, local.ver)).ready_at.unwrap();
        }
        runner.schedule_if_needed(true, None, now);
        attempts = starts(&mut runner);
        if incompatible || round == FAST_RETRIES {
            assert!(attempts.is_empty());
        }
    }
    // A lower-priority fresh operation can use remote capacity while the
    // fallback jobs wait for the occupied local slot.
    let fresh = add_shard(&engine, 5);
    set_major(&fresh, 0.5);
    runner.trigger(fresh.id_ver());
    runner.schedule_if_needed(true, None, now);
    let additional = starts(&mut runner);
    assert_eq!(additional.len(), 1);
    assert!(additional[0].assigned_remote);
    local.set_active(false);
    runner.clear(local.id_ver());
    assert_slots(&runner, 2);
    complete(&mut runner, local_attempt, AttemptOutcome::Aborted, now);
    runner.schedule_if_needed(true, None, now);
    let next = starts(&mut runner);
    assert_eq!(next.len(), 1);
    assert!(!next[0].assigned_remote);
    assert_slots(&runner, 2);
    runner.publish_metrics();
    let metrics = engine.compaction_metrics.lock().unwrap();
    assert_eq!(metrics.pending, 2);
    assert_eq!(metrics.running_by_location(), (1, 1));
}

#[test]
fn test_remote_selection_is_deferred_and_unavailable_requeues() {
    let (engine, mut runner, now) = setup_with_local_limit(2, false, Some(1));
    let client = &engine.comp_client;
    client.set_configured_compactor("http://a/compact".into());
    client.add_remote_compactor("http://b/compact".into());
    let before = client.get_remote_compactor();
    let mut placement = Retry::default();
    let selection = placement
        .destination(client, now, true, false)
        .unwrap()
        .unwrap();
    assert_eq!(client.get_remote_compactor().remote_url, before.remote_url);
    assert_eq!(
        selection.select(client).unwrap().remote_url,
        before.remote_url
    );
    assert_ne!(client.get_remote_compactor().remote_url, before.remote_url);

    let local = engine.get_shard(1).unwrap();
    let overflow = add_shard(&engine, 2);
    set_major(&local, 3.0);
    set_major(&overflow, 2.0);
    runner.trigger(local.id_ver());
    runner.trigger(overflow.id_ver());
    runner.schedule_if_needed(true, None, now);
    let mut attempts = starts(&mut runner);
    let mut remote = attempts.pop().unwrap();
    assert!(remote.assigned_remote);
    client.set_configured_compactor(String::new());
    client.remove_registered_compactor("http://b/compact");
    assert!(selection.select(client).is_none());
    remote.destination = None;
    complete(
        &mut runner,
        remote,
        AttemptOutcome::Executed(Some(Err(Error::RemoteCompactorUnavailable))),
        now,
    );
    assert_eq!(retry(&runner, overflow.id_ver()).failures, 0);
    assert_eq!(runner.schedule_if_needed(true, None, now), None);
    assert_slots(&runner, 1);
    client.add_remote_compactor("http://replacement/compact".into());
    runner.schedule_if_needed(true, None, now);
    assert!(starts(&mut runner)[0].assigned_remote);
    assert_slots(&runner, 2);
}

#[test]
fn test_obsolete_completion_reconciles_published_priority() {
    let (engine, mut runner, now) = setup(1, false);
    let shard = engine.get_shard(1).unwrap();
    set_major(&shard, 1.0);
    runner.trigger(shard.id_ver());
    runner.schedule_if_needed(true, None, now);
    let old = starts(&mut runner).pop().unwrap();
    runner.clear(shard.id_ver());
    *shard.compaction_priority.wl() = None;
    assert!(shard.try_set_file_gc_triggered_l0_priority(42, 0.5));
    assert!(!runner.trigger(shard.id_ver()));
    complete(&mut runner, old, AttemptOutcome::Aborted, now);
    assert!(!shard.is_compacting());
    assert!(matches!(
        runner.entries[&shard.id_ver()].pending().unwrap().priority,
        CompactionPriority::L0 {
            file_candidate: Some(42),
            ..
        }
    ));
    assert_slots(&runner, 0);
}

#[rstest]
#[case(1, 1)]
#[case(4, 4)]
#[case(5, 4)]
fn test_local_limit_is_capped(#[case] requested: usize, #[case] expected: usize) {
    let (_, runner, _) = setup_with_local_limit(4, false, Some(requested));
    assert_eq!(runner.local_limit, Some(expected));
}

#[test]
fn test_local_first_queue_drains_on_route_change() {
    let (engine, mut runner, now) = setup_with_local_limit(4, false, Some(1));
    let local = engine.get_shard(1).unwrap();
    set_major(&local, 10.0);
    runner.trigger(local.id_ver());
    let mut pending = Vec::new();
    for id in 2..=6 {
        let shard = add_shard(&engine, id);
        set_major(&shard, (7 - id) as f64);
        runner.trigger(shard.id_ver());
        let entry = runner.entries.get_mut(&shard.id_ver()).unwrap();
        let Phase::Pending(job) = &mut entry.phase else {
            unreachable!()
        };
        job.queued_at = now - Duration::from_secs(10 - id);
        pending.push(shard.id_ver());
    }
    // With no workers, utilizable capacity is just the one local slot.
    runner.schedule_if_needed(true, None, now);
    assert_slots(&runner, 1);
    assert!(!starts(&mut runner)[0].assigned_remote);
    runner.publish_metrics();
    {
        let metrics = engine.compaction_metrics.lock().unwrap();
        assert_eq!(metrics.pending, 5);
        assert_eq!(metrics.oldest_pending, Some(now - Duration::from_secs(8)));
        assert_eq!(metrics.running_by_location(), (1, 0));
    }
    engine
        .comp_client
        .add_remote_compactor("http://worker/compact".into());
    runner.schedule_if_needed(true, None, now);
    assert_slots(&runner, 4);
    let attempts = starts(&mut runner);
    assert_eq!(
        attempts
            .iter()
            .map(|attempt| attempt.shard.id_ver())
            .collect::<Vec<_>>(),
        pending[..3]
    );
    assert!(attempts.iter().all(|attempt| attempt.assigned_remote));
    runner.publish_metrics();
    let metrics = engine.compaction_metrics.lock().unwrap();
    assert_eq!(metrics.pending, 2);
    assert_eq!(metrics.oldest_pending, Some(now - Duration::from_secs(5)));
    assert_eq!(metrics.running_by_location(), (1, 3));
}

#[test]
fn test_inactive_completion_before_clear_discards_output() {
    let (engine, mut runner, now) = setup(1, false);
    let shard = engine.get_shard(1).unwrap();
    let id_ver = shard.id_ver();
    set_major(&shard, 1.0);
    runner.trigger(id_ver);
    runner.schedule_if_needed(true, None, now);
    let attempt = starts(&mut runner).pop().unwrap();
    shard.set_active(false);
    let mut result = pb::ChangeSet::new();
    result.set_shard_id(id_ver.id);
    result.set_shard_ver(id_ver.ver);
    result.set_major_compaction(pb::MajorCompaction::new());
    complete(
        &mut runner,
        attempt,
        AttemptOutcome::Executed(Some(Ok(result))),
        now,
    );
    assert_slots(&runner, 0);
    assert!(!runner.entries.contains_key(&id_ver));
    assert!(!shard.is_compacting());
}

#[test]
fn test_aborted_attempt_releases_slot_and_retries() {
    let (engine, mut runner, now) = setup_with_local_limit(1, false, Some(1));
    let shard = engine.get_shard(1).unwrap();
    set_major(&shard, 1.0);
    runner.trigger(shard.id_ver());
    runner.schedule_if_needed(true, None, now);
    let aborted = starts(&mut runner).pop().unwrap();
    complete(&mut runner, aborted, AttemptOutcome::Aborted, now);
    assert_slots(&runner, 0);
    assert!(!shard.is_compacting());
    let deadline = retry(&runner, shard.id_ver()).ready_at.unwrap();
    assert_eq!(runner.schedule_if_needed(true, None, now), Some(deadline));
    runner.schedule_if_needed(false, Some(deadline), deadline);
    assert_slots(&runner, 1);
    assert_eq!(starts(&mut runner).len(), 1);
}

#[test]
fn test_columnar_l2_gc_failure_waits_for_next_tick() {
    let (engine, mut runner, now) = setup(1, false);
    let shard = engine.get_shard(1).unwrap();
    let id_ver = shard.id_ver();
    store_bool(&shard.initial_flushed, true);
    *shard.compaction_priority.wl() = Some(CompactionPriority::ColumnarL2Gc { schema_version: 1 });
    assert!(runner.trigger(id_ver));
    runner.schedule_if_needed(true, None, now);
    let attempt = starts(&mut runner).pop().unwrap();
    complete(
        &mut runner,
        attempt,
        AttemptOutcome::Executed(Some(Err(Error::ErrAllocId("allocation timed out".into())))),
        now,
    );
    assert_slots(&runner, 0);
    assert!(!runner.entries.contains_key(&id_ver));
    assert!(!shard.is_compacting());
    assert!(!shard.has_compaction_priority());
}
