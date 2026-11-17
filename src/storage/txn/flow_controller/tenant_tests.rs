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

use futures::{FutureExt, poll};
use kvengine::limiter::{LimiterOptions, RegionLimiter};

use super::{
    super::{FlowControlHelper, FlowController},
    *,
};

fn new_controller(mode: &str, usage: u64) -> Arc<TenantStoreLimiter> {
    let store = Arc::new(StoreLimiter::new(limiter_options()));
    store.update_usage(&kvengine::ShardTag::default(), usage, || None);
    TenantStoreLimiter::new(store, mode, Duration::from_millis(20), 1 << 20)
}

fn limiter_options() -> LimiterOptions {
    LimiterOptions {
        enable: true,
        soft_limit: 100,
        hard_limit: 200,
        min_speed_limit: 10,
        max_speed_limit: 10,
    }
}

fn deadline() -> TiInstant {
    Deadline::from_now(Duration::from_secs(60)).inner()
}

#[tokio::test]
async fn test_store_wait_is_attributed_to_the_granted_path_and_keyspace() {
    for (mode, usage, keyspace, path) in [
        ("legacy", 0, 791_020, "legacy"),
        ("observe", 0, 791_021, "legacy"),
        ("enforce", 0, 791_022, "bypass"),
        ("enforce", 200, 791_023, "limited"),
    ] {
        let controller = new_controller(mode, usage);
        let label = keyspace.to_string();
        let wait = WAIT.with_label_values(&[path, &label]);
        let acquisition = ACQUIRE_DURATION.with_label_values(&["granted", &label]);
        let region_ready = Instant::now() + Duration::from_millis(20);
        let mut permit = controller
            .acquire(keyspace, 8, region_ready, deadline())
            .await
            .unwrap();
        permit.finish(WriteOutcome::Succeeded);
        let expected = u64::from(mode != "legacy");
        assert_eq!(wait.get_sample_count(), expected, "{mode} {path}");
        assert_eq!(acquisition.get_sample_count(), expected, "{mode} {path}");
        if mode == "observe" {
            // The healthy Store grants immediately even though Region eligibility waits.
            assert_eq!(wait.get_sample_sum(), 0.0);
            assert!(acquisition.get_sample_sum() > 0.0);
        }
    }
}

#[tokio::test]
async fn test_acquisition_metrics_include_deadline_full_and_cancelled_requests() {
    let keyspace = 91_019;
    let label = keyspace.to_string();
    let store = Arc::new(StoreLimiter::new(limiter_options()));
    store.update_usage(&kvengine::ShardTag::default(), 0, || None);
    let controller = TenantStoreLimiter::new(store, "enforce", Duration::from_millis(5), 1 << 20);
    let count = |outcome| {
        ACQUIRE_DURATION
            .with_label_values(&[outcome, &label])
            .get_sample_count()
    };
    assert_eq!(count("granted"), 0);
    let permit = controller
        .acquire(keyspace, 32, Instant::now(), deadline())
        .await
        .unwrap();
    assert_eq!(count("granted"), 1);
    drop(permit);

    let result = controller
        .acquire(
            keyspace,
            32,
            Instant::now(),
            TiInstant::now_coarse() - Duration::from_secs(1),
        )
        .await;
    assert!(matches!(result, Err(TenantWaitError::Deadline)));
    assert_eq!(count("deadline"), 1);

    let oversized = controller
        .acquire(keyspace + 1, 1 << 21, Instant::now(), deadline())
        .await
        .unwrap();
    let result = controller
        .acquire(keyspace, 1 << 21, Instant::now(), deadline())
        .await;
    assert!(matches!(result, Err(TenantWaitError::Full)));
    assert_eq!(count("full"), 1);
    drop(oversized);

    let mut request = Box::pin(controller.acquire(
        keyspace,
        32,
        Instant::now() + Duration::from_secs(10),
        deadline(),
    ));
    assert!(poll!(request.as_mut()).is_pending());
    assert_eq!(count("cancelled"), 0);
    drop(request);
    assert_eq!(count("cancelled"), 1);
    assert_eq!(count("granted"), 1);
    assert!(controller.state.lock().policy.drained());
    assert_eq!(controller.store.total_bytes_consumed(0), 0);
}

fn new_wal_engine() -> (tempfile::TempDir, rfengine::RfEngine) {
    let directory = tempfile::tempdir().unwrap();
    let mut config = rfengine::RfEngineConfig::default();
    config.target_file_size = tikv_util::config::ReadableSize(16 << 10);
    config.batch_compression_threshold = tikv_util::config::ReadableSize(1 << 20);
    config.disable_compaction = true;
    let engine = rfengine::RfEngine::open(directory.path(), &config, None, None).unwrap();
    (directory, engine)
}

fn helper(
    controller: &Arc<TenantStoreLimiter>,
    bytes: usize,
    region: Option<RegionLimiter>,
) -> FlowControlHelper {
    FlowControlHelper::new(
        1,
        bytes,
        Arc::new(FlowController::Cloud(controller.store.clone())),
        region,
    )
    .with_tenant_limiter(1, Some(controller.clone()), false)
}

#[tokio::test]
async fn test_burst_update_notifies_work_without_granting_or_waking_handoff() {
    let controller = new_controller("legacy", 0);
    let work = controller.work.notified();
    let changed = controller.changed.notified();
    futures::pin_mut!(work, changed);
    assert!(poll!(work.as_mut()).is_pending());
    assert!(poll!(changed.as_mut()).is_pending());
    controller
        .update_config(None, Some(Duration::from_millis(5)), None)
        .unwrap();
    assert!(poll!(work.as_mut()).is_ready());
    assert!(poll!(changed.as_mut()).is_pending());
    assert_eq!(controller.burst_window(), Duration::from_millis(5));
    assert!(controller.state.lock().policy.drained());

    let work = controller.work.notified();
    futures::pin_mut!(work);
    assert!(poll!(work.as_mut()).is_pending());
    controller
        .update_config(None, Some(Duration::from_millis(5)), None)
        .unwrap();
    assert!(poll!(work.as_mut()).is_pending());
    controller
        .update_config(Some("invalid"), Some(Duration::from_millis(20)), None)
        .unwrap_err();
    assert!(poll!(work.as_mut()).is_pending());
    assert_eq!(controller.mode(), "legacy");
    assert_eq!(controller.burst_window(), Duration::from_millis(5));
}

#[test]
fn test_burst_and_mode_batch_validation_prevents_partial_updates() {
    let controller = new_controller("legacy", 0);
    for burst in [
        Duration::ZERO,
        Duration::from_micros(999),
        Duration::from_millis(1001),
    ] {
        controller
            .update_config(Some("enforce"), Some(burst), None)
            .unwrap_err();
        assert_eq!(controller.mode(), "legacy");
        assert_eq!(controller.burst_window(), Duration::from_millis(20));
    }
    controller
        .update_config(Some("enforce"), Some(Duration::from_millis(5)), None)
        .unwrap();
    let state = controller.state.lock();
    assert_eq!(state.desired, Mode::Enforce);
    assert!(!state.managed);
    assert_eq!(state.policy.burst_window(), Duration::from_millis(5));
    assert_eq!(state.policy.snapshot().balance, 0.0);
    assert_eq!(controller.legacy_active(), 0);
}

#[test]
fn test_invalid_io_tuning_keeps_mode_burst_and_existing_receipt_atomic() {
    let controller = new_controller("enforce", 0);
    let now = Instant::now();
    let mut state = controller.state.lock();
    let id = state.policy.enqueue(1, 64, now).unwrap();
    let pressure = controller.pressure();
    let grant = state.policy.tick(now, pressure, true).pop().unwrap();
    assert_eq!(grant.id, id);
    let before = state.policy.snapshot();
    drop(state);

    let update = RaftIoControlUpdate {
        enabled: Some(true),
        min_anchor_rate_ratio: Some(0.0),
    };
    controller
        .update_config(Some("legacy"), Some(Duration::from_millis(5)), Some(update))
        .unwrap_err();
    assert_eq!(controller.mode(), "enforce");
    assert_eq!(controller.burst_window(), Duration::from_millis(20));
    assert!(!controller.raft_io_rate_control_enabled());
    let mut state = controller.state.lock();
    let after = state.policy.snapshot();
    assert_eq!(before.inflight_bytes, after.inflight_bytes);
    assert_eq!(before.inflight_requests, after.inflight_requests);
    assert_eq!(before.balance, after.balance);
    state.policy.refund(grant, now);
    assert!(state.policy.drained());
}

#[tokio::test]
async fn test_io_feedback_and_mode_updates_do_not_move_byte_owners() {
    let controller = new_controller("legacy", 0);
    let mut legacy = controller
        .acquire(1, 64, Instant::now(), deadline())
        .await
        .unwrap();
    legacy.mark_submitted();
    controller
        .update_config(
            Some("enforce"),
            Some(Duration::from_millis(5)),
            Some(RaftIoControlUpdate {
                enabled: Some(true),
                ..Default::default()
            }),
        )
        .unwrap();
    assert_eq!(controller.store.total_bytes_consumed(0), 64);
    assert_eq!(controller.legacy_active(), 1);
    legacy.finish(WriteOutcome::Succeeded);
    legacy.finish(WriteOutcome::Succeeded);
    controller.tick();
    assert!(controller.state.lock().managed);

    let mut managed = controller
        .acquire(2, 32, Instant::now(), deadline())
        .await
        .unwrap();
    managed.mark_submitted();
    let before = controller.state.lock().policy.snapshot();
    controller
        .update_config(
            Some("observe"),
            Some(Duration::from_millis(1)),
            Some(RaftIoControlUpdate {
                enabled: Some(false),
                ..Default::default()
            }),
        )
        .unwrap();
    let after = controller.state.lock().policy.snapshot();
    assert_eq!(before.inflight_bytes, after.inflight_bytes);
    assert_eq!(before.inflight_requests, after.inflight_requests);
    assert_eq!(before.balance, after.balance);
    assert_eq!(controller.store.total_bytes_consumed(0), 64);
    assert!(controller.state.lock().managed);
    managed.finish(WriteOutcome::Failed);
    managed.finish(WriteOutcome::Failed);
    controller.tick();
    assert!(!controller.state.lock().managed);
    assert!(controller.state.lock().policy.drained());
    assert_eq!(controller.store.total_bytes_consumed(0), 64);
}

#[test]
fn test_burst_update_preserves_selected_receipt_and_cancel_refunds_once() {
    let controller = new_controller("enforce", 0);
    let now = Instant::now();
    let id = {
        let mut state = controller.state.lock();
        let id = state.policy.enqueue(1, 64, now).unwrap();
        state.waiting.insert(
            id,
            Waiting {
                metrics: OTHER_METRICS.clone(),
                notify: None,
                grant: None,
            },
        );
        controller.drive(&mut state, now);
        assert_eq!(state.waiting[&id].grant.as_ref().unwrap().bytes, 64);
        id
    };
    controller
        .update_config(None, Some(Duration::from_millis(5)), None)
        .unwrap();
    {
        let state = controller.state.lock();
        assert_eq!(state.waiting[&id].grant.as_ref().unwrap().bytes, 64);
        assert_eq!(state.policy.snapshot().inflight_bytes, 64);
    }
    controller.cancel(id);
    controller.cancel(id);
    let state = controller.state.lock();
    assert!(state.waiting.is_empty());
    assert_eq!(state.policy.snapshot().inflight_bytes, 0);
    assert!(state.policy.drained());
    assert_eq!(controller.store.total_bytes_consumed(0), 0);
}

#[test]
fn test_wal_source_binds_once_and_is_controller_local() {
    let (directory, engine) = new_wal_engine();
    let controller = new_controller("observe", 0);
    let other = new_controller("observe", 0);
    controller
        .bind_wal_pressure_source(engine.wal_pressure_observer())
        .unwrap();
    controller
        .bind_wal_pressure_source(engine.wal_pressure_observer())
        .unwrap_err();
    controller.tick();
    other.tick();

    let source = engine.wal_pressure_snapshot();
    let snapshot = controller.state.lock().policy.snapshot();
    assert!(snapshot.wal_source_available);
    assert_eq!(snapshot.wal_current_epoch, source.current_epoch_id);
    assert_eq!(snapshot.wal_compacted_epoch, source.compacted_epoch_id);
    assert_eq!(snapshot.wal_ring_len, source.epoch_rotate_len);
    assert_eq!(snapshot.wal_reuse_headroom, source.reuse_headroom());

    let unsupported = other.state.lock().policy.snapshot();
    assert!(!unsupported.wal_source_available);
    assert_eq!(unsupported.wal_ring_len, 0);
    assert_eq!(unsupported.wal_reuse_headroom, 0);

    // A retained controller must not keep the engine's directory lock alive.
    drop(engine);
    let mut config = rfengine::RfEngineConfig::default();
    config.disable_compaction = true;
    let reopened = rfengine::RfEngine::open(directory.path(), &config, None, None).unwrap();
    assert_eq!(reopened.wal_pressure_snapshot().current_epoch_id, 1);
}

#[tokio::test]
async fn test_disabled_scheduler_byte_limit_keeps_handoff_queue_bounded() {
    let store = Arc::new(StoreLimiter::new(limiter_options()));
    store.update_usage(&kvengine::ShardTag::default(), 0, || None);
    let controller = TenantStoreLimiter::new(store, "legacy", Duration::from_millis(20), 0);
    assert_eq!(controller.max_pending_bytes, 1 << 30);
    let mut old = controller
        .acquire(1, 64, Instant::now(), deadline())
        .await
        .unwrap();
    controller.set_mode("enforce").unwrap();
    let oversized = controller.max_pending_bytes + 1;
    let result = controller
        .acquire(2, oversized, Instant::now(), deadline())
        .await;
    assert!(matches!(result, Err(TenantWaitError::Full)));
    assert_eq!(controller.state.lock().transition_count, 0);
    assert_eq!(controller.state.lock().transition_bytes, 0);
    old.finish(WriteOutcome::Failed);
}

#[tokio::test]
async fn test_handoff_accepts_one_large_write_within_the_store_byte_bound() {
    let controller = new_controller("legacy", 0);
    let mut legacy = controller
        .acquire(1, 32, Instant::now(), deadline())
        .await
        .unwrap();
    controller.set_mode("enforce").unwrap();
    let mut large = Box::pin(controller.acquire(1, 1 << 19, Instant::now(), deadline()));
    assert!(poll!(large.as_mut()).is_pending());
    assert_eq!(controller.state.lock().transition_bytes, 1 << 19);
    for (keyspace, bytes) in [(1, 1), (2, (1 << 19) + 1)] {
        assert!(matches!(
            controller
                .acquire(keyspace, bytes, Instant::now(), deadline())
                .await,
            Err(TenantWaitError::Full)
        ));
    }

    legacy.finish(WriteOutcome::Succeeded);
    controller.tick();
    let permit = large.await.unwrap();
    assert!(matches!(permit.owner, Some(Owner::Managed(_))));
    assert_eq!(controller.state.lock().transition_bytes, 0);
}

#[tokio::test]
async fn test_mode_reversal_shares_store_budget_and_cleanup_reserve() {
    let controller = new_controller("enforce", 200);
    let mut granted = controller
        .acquire(1, 1000, Instant::now(), deadline())
        .await
        .unwrap();
    granted.finish(WriteOutcome::Succeeded);
    let acquire = |keyspace, bytes, cleanup| {
        controller.acquire_with_cleanup(
            move || keyspace,
            bytes,
            Instant::now(),
            deadline(),
            cleanup,
        )
    };
    let full = |keyspace, bytes, cleanup| {
        matches!(
            acquire(keyspace, bytes, cleanup).now_or_never(),
            Some(Err(TenantWaitError::Full))
        )
    };

    // Keep prepared bytes in the managed queue behind outstanding debt.
    let managed_bytes = 768 << 10;
    let mut managed = Box::pin(acquire(2, managed_bytes, false));
    assert!(poll!(managed.as_mut()).is_pending());
    controller.set_mode("legacy").unwrap();
    assert!(full(3, managed_bytes, false));
    assert!(full(2, 1, false));

    let cap = controller.max_pending_bytes;
    let reserve = cap / 100;
    let mut ordinary = Box::pin(acquire(3, cap - reserve - managed_bytes, false));
    assert!(poll!(ordinary.as_mut()).is_pending());
    assert!(full(4, 1, false));
    let mut cleanup = Box::pin(acquire(2, reserve, true));
    assert!(poll!(cleanup.as_mut()).is_pending());
    {
        let state = controller.state.lock();
        assert_eq!(
            state.policy.snapshot().pending_bytes + state.transition_bytes,
            cap
        );
    }

    // Reverse the mode before the handoff waiters repoll. Cancelling cleanup
    // frees the reserve for another cleanup while ordinary writes remain full.
    controller.set_mode("enforce").unwrap();
    assert!(full(4, 1, true));
    drop(cleanup);
    assert!(full(4, 1, false));
    let mut replacement = Box::pin(acquire(4, reserve, true));
    assert!(poll!(replacement.as_mut()).is_pending());
    drop((replacement, ordinary, managed));
    let state = controller.state.lock();
    assert_eq!(state.transition_bytes, 0);
    assert_eq!(state.policy.snapshot().pending_bytes, 0);
}

#[tokio::test]
async fn test_handoff_reserves_capacity_for_cleanup_within_store_bound() {
    let controller = new_controller("legacy", 0);
    let legacy = controller
        .acquire(1, 32, Instant::now(), deadline())
        .await
        .unwrap();
    controller.set_mode("enforce").unwrap();

    let reserve = controller.max_pending_bytes / 100;
    let ordinary_bytes = controller.max_pending_bytes - reserve;
    let mut ordinary = Box::pin(controller.acquire(1, ordinary_bytes, Instant::now(), deadline()));
    assert!(poll!(ordinary.as_mut()).is_pending());
    assert!(matches!(
        controller.acquire(2, 1, Instant::now(), deadline()).await,
        Err(TenantWaitError::Full)
    ));

    let mut cleanup =
        Box::pin(controller.acquire_with_cleanup(|| 1, reserve, Instant::now(), deadline(), true));
    assert!(poll!(cleanup.as_mut()).is_pending());
    assert_eq!(
        controller.state.lock().transition_bytes,
        controller.max_pending_bytes
    );
    assert!(matches!(
        controller
            .acquire_with_cleanup(|| 2, 1, Instant::now(), deadline(), true)
            .await,
        Err(TenantWaitError::Full)
    ));

    let mut empty_a =
        Box::pin(controller.acquire_with_cleanup(|| 2, 0, Instant::now(), deadline(), true));
    let mut empty_b =
        Box::pin(controller.acquire_with_cleanup(|| 2, 0, Instant::now(), deadline(), true));
    assert!(poll!(empty_a.as_mut()).is_pending());
    assert!(poll!(empty_b.as_mut()).is_pending());
    drop((empty_a, empty_b, ordinary, cleanup));
    let state = controller.state.lock();
    assert_eq!(state.transition_count, 0);
    assert_eq!(state.transition_bytes, 0);
    assert!(state.transition_by_tenant.is_empty());
    drop(state);
    drop(legacy);
}

#[tokio::test]
async fn test_legacy_completion_wakes_work_only_during_handoff() {
    let controller = new_controller("legacy", 0);
    let mut permit = controller
        .acquire(1, 32, Instant::now(), deadline())
        .await
        .unwrap();
    let work = controller.work.notified();
    futures::pin_mut!(work);
    assert!(poll!(work.as_mut()).is_pending());
    permit.finish(WriteOutcome::Succeeded);
    assert!(poll!(work.as_mut()).is_pending());

    let mut permit = controller
        .acquire(1, 32, Instant::now(), deadline())
        .await
        .unwrap();
    controller.set_mode("enforce").unwrap();
    assert!(poll!(work.as_mut()).is_ready());
    controller.tick();
    let work = controller.work.notified();
    let changed = controller.changed.notified();
    futures::pin_mut!(work, changed);
    assert!(poll!(work.as_mut()).is_pending());
    assert!(poll!(changed.as_mut()).is_pending());
    permit.finish(WriteOutcome::Succeeded);
    assert!(poll!(work.as_mut()).is_ready());
    assert!(poll!(changed.as_mut()).is_pending());
    controller.tick();
    assert!(poll!(changed.as_mut()).is_ready());
}

#[tokio::test]
async fn test_online_enforcement_waits_for_fresh_pressure_without_blocking_legacy() {
    let store = Arc::new(StoreLimiter::new(limiter_options()));
    let controller =
        TenantStoreLimiter::new(store.clone(), "legacy", Duration::from_millis(20), 1 << 20);
    controller.set_mode("observe").unwrap();
    controller.tick();
    controller.set_mode("enforce").unwrap();

    let mut legacy = controller
        .acquire(1, 32, Instant::now(), deadline())
        .await
        .unwrap();
    assert!(matches!(legacy.owner, Some(Owner::Legacy)));
    assert!(controller.state.lock().awaiting_pressure);
    assert!(!controller.state.lock().policy.snapshot().global_fallback);

    store.update_usage(&kvengine::ShardTag::default(), 0, || None);
    controller.tick();
    assert!(!controller.state.lock().awaiting_pressure);
    assert!(!controller.state.lock().managed);
    legacy.finish(WriteOutcome::Succeeded);
    controller.tick();
    let managed = controller
        .acquire(1, 32, Instant::now(), deadline())
        .await
        .unwrap();
    assert!(matches!(managed.owner, Some(Owner::Managed(_))));
    assert!(!controller.state.lock().policy.snapshot().global_fallback);
}

#[tokio::test]
async fn test_stale_sample_reopens_legacy_and_wakes_enforce_handoff_waiters() {
    let controller = new_controller("legacy", 0);
    let old = controller
        .acquire(1, 1, Instant::now(), deadline())
        .await
        .unwrap();
    controller.set_mode("enforce").unwrap();
    let mut queued = Box::pin(controller.acquire(2, 1, Instant::now(), deadline()));
    assert!(poll!(queued.as_mut()).is_pending());
    assert_eq!(controller.state.lock().transition_count, 1);
    assert!(!controller.state.lock().awaiting_pressure);

    // Let the accepted sample expire before the old receipt drains.
    let changed = controller.changed.notified();
    futures::pin_mut!(changed);
    assert!(poll!(changed.as_mut()).is_pending());
    wait_until(Instant::now() + Duration::from_millis(3100), deadline())
        .await
        .unwrap();
    drop(old);
    controller.tick();
    assert!(poll!(changed.as_mut()).is_ready());
    assert!(controller.state.lock().awaiting_pressure);
    let queued = queued.now_or_never().unwrap().unwrap();
    let next = controller
        .acquire(3, 1, Instant::now(), deadline())
        .await
        .unwrap();
    assert!(matches!(queued.owner, Some(Owner::Legacy)));
    assert!(matches!(next.owner, Some(Owner::Legacy)));
    assert_eq!(controller.state.lock().transition_count, 0);
    assert_eq!(controller.store.total_bytes_consumed(0), 2);

    // Fresh input retries Enforce only after both Legacy receipts retire.
    controller
        .store
        .update_usage(&kvengine::ShardTag::default(), 0, || None);
    controller.tick();
    assert!(!controller.state.lock().managed);
    drop((queued, next));
    controller.tick();
    let managed = controller
        .acquire(4, 1, Instant::now(), deadline())
        .await
        .unwrap();
    assert!(matches!(managed.owner, Some(Owner::Managed(_))));
    assert_eq!(controller.store.total_bytes_consumed(0), 0);
}

#[test]
fn test_store_wait_and_deadline_without_tokio_runtime() {
    futures::executor::block_on(async {
        let controller = new_controller("legacy", 0);
        let started = Instant::now();
        let permit = controller
            .acquire(1, 32, started + Duration::from_millis(20), deadline())
            .await
            .unwrap();
        assert!(started.elapsed() >= Duration::from_millis(20));
        drop(permit);
        assert_eq!(controller.store.total_bytes_consumed(0), 0);
        assert_eq!(controller.legacy_active(), 0);

        let result = controller
            .acquire(
                1,
                32,
                Instant::now() + Duration::from_secs(1),
                Deadline::from_now(Duration::from_millis(20)).inner(),
            )
            .await;
        assert!(matches!(result, Err(TenantWaitError::Deadline)));
        assert_eq!(controller.store.total_bytes_consumed(0), 0);
        assert_eq!(controller.legacy_active(), 0);
    });
}

#[tokio::test]
async fn test_impossible_legacy_wait_refunds_before_timeout_response() {
    for (with_controller, cancel) in [(true, false), (true, true), (false, false)] {
        let controller = new_controller("legacy", 200);
        let region = RegionLimiter::new(limiter_options(), limiter_options());
        region.update_usage(&kvengine::ShardTag::default(), 200, 200, || None);
        let flow = |tenant, bytes| {
            FlowControlHelper::new(
                1,
                bytes,
                Arc::new(FlowController::Cloud(controller.store.clone())),
                Some(region.clone()),
            )
            .with_tenant_limiter(
                tenant,
                with_controller.then(|| controller.clone()),
                false,
            )
        };
        let mut first = flow(1, 1000);
        let expires = Deadline::from_now(Duration::from_millis(600)).inner();
        let mut waiting = Box::pin(first.acquire(expires));
        assert!(poll!(waiting.as_mut()).is_pending());
        assert_eq!(controller.store.total_bytes_consumed(0), 0);
        assert_eq!(controller.legacy_active(), 0);

        // A second tenant on the same Store and Region can use both refunds.
        let mut second = flow(2, 1);
        second.acquire(expires).await.unwrap();
        assert!(TiInstant::now_coarse() < expires);
        second.finish(WriteOutcome::Succeeded);
        if cancel {
            drop(waiting);
        } else {
            assert!(matches!(waiting.await, Err(TenantWaitError::Deadline)));
            assert!(TiInstant::now_coarse() >= expires);
        }
        assert!(!first.region_charged);
        drop(first);
        assert_eq!(controller.store.total_bytes_consumed(0), 1);
    }
}

#[tokio::test]
async fn test_legacy_cancel_refunds_charge_and_releases_active() {
    let controller = new_controller("legacy", 200);
    let mut request = Box::pin(controller.acquire(
        1,
        1000,
        Instant::now(),
        Deadline::from_now(Duration::from_secs(300)).inner(),
    ));
    assert!(poll!(request.as_mut()).is_pending());
    assert_eq!(controller.store.total_bytes_consumed(0), 1000);
    assert_eq!(controller.legacy_active(), 1);

    drop(request);
    assert_eq!(controller.store.total_bytes_consumed(0), 0);
    assert_eq!(controller.legacy_active(), 0);
    assert_eq!(controller.store.pending_delay(), Duration::ZERO);
}

#[tokio::test]
async fn test_legacy_to_enforce_waits_for_old_receipt() {
    let controller = new_controller("legacy", 0);
    let mut old = controller
        .acquire(1, 64, Instant::now(), deadline())
        .await
        .unwrap();
    controller.set_mode("enforce").unwrap();
    let mut request = Box::pin(controller.acquire(2, 32, Instant::now(), deadline()));
    assert!(poll!(request.as_mut()).is_pending());
    {
        let state = controller.state.lock();
        assert!(!state.managed);
        assert_eq!(controller.legacy_active(), 1);
        assert_eq!(state.transition_bytes, 32);
        assert_eq!(state.policy.snapshot().inflight_bytes, 0);
    }

    old.mark_submitted();
    old.finish(WriteOutcome::Succeeded);
    controller.tick();
    let mut new = request.await.unwrap();
    assert!(new.did_wait());
    assert_eq!(controller.store.total_bytes_consumed(0), 64);
    assert_eq!(controller.state.lock().policy.snapshot().inflight_bytes, 32);
    new.finish(WriteOutcome::Succeeded);
    let state = controller.state.lock();
    assert!(state.managed);
    assert_eq!(state.transition_count, 0);
    assert!(state.policy.drained());
}

#[tokio::test]
async fn test_legacy_to_enforce_waits_for_debt_after_rate_decrease() {
    let controller = new_controller("legacy", 200);
    controller.store.consume(0, 1000);
    controller.store.set_speed_limit(0, 1.0);
    controller.set_mode("enforce").unwrap();
    let mut waiting = Box::pin(controller.acquire(1, 32, Instant::now(), deadline()));
    assert!(poll!(waiting.as_mut()).is_pending());
    {
        let state = controller.state.lock();
        assert_eq!(controller.legacy_active(), 0);
        assert!(!state.managed);
        assert_eq!(state.policy.snapshot().inflight_bytes, 0);
    }

    controller.store.unconsume(0, 1000);
    controller.tick();
    let mut permit = waiting.await.unwrap();
    assert!(controller.state.lock().managed);
    assert_eq!(controller.store.total_bytes_consumed(0), 0);
    permit.finish(WriteOutcome::Failed);
}

#[tokio::test]
async fn test_enforce_to_legacy_drains_debt_and_queue_after_terminal_undetermined() {
    let controller = new_controller("enforce", 200);
    let region_options = LimiterOptions {
        min_speed_limit: 100_000,
        max_speed_limit: 100_000,
        ..limiter_options()
    };
    let region = RegionLimiter::new(region_options.clone(), region_options);
    region.update_usage(&kvengine::ShardTag::default(), 200, 200, || None);
    let mut large = helper(&controller, 1000, Some(region));
    large.acquire(deadline()).await.unwrap();
    assert!(large.region_charged);
    large.mark_submitted();
    let mut queued = Box::pin(controller.acquire(1, 32, Instant::now(), deadline()));
    assert!(poll!(queued.as_mut()).is_pending());
    controller
        .update_config(Some("legacy"), Some(Duration::from_millis(5)), None)
        .unwrap();
    let mut next = Box::pin(controller.acquire(2, 1, Instant::now(), deadline()));
    assert!(poll!(next.as_mut()).is_pending());

    // The terminal result retires the in-flight write and leaves its debt.
    large.finish(WriteOutcome::Undetermined);
    assert!(large.region_charged);
    controller.tick();
    {
        let state = controller.state.lock();
        let snapshot = state.policy.snapshot();
        assert!(state.managed);
        assert_eq!(controller.legacy_active(), 0);
        assert_eq!(snapshot.inflight_requests, 0);
        assert_eq!(snapshot.pending_requests, 1);
        assert!(snapshot.balance < -900.0);
    }
    assert_eq!(controller.store.total_bytes_consumed(0), 0);

    // Repay the debt and let the old queue drain. The new request waits for
    // the old queued request to finish before it can charge Legacy.
    let future = Instant::now() + Duration::from_secs(200);
    controller.store.set_speed_limit(0, f64::INFINITY);
    controller.drive(&mut controller.state.lock(), future);
    let mut old = queued
        .as_mut()
        .now_or_never()
        .expect("old queue should be granted once the first debt is repaid")
        .unwrap();
    assert!(matches!(old.owner, Some(Owner::Managed(_))));
    assert!(poll!(next.as_mut()).is_pending());
    old.finish(WriteOutcome::Succeeded);
    // The last queued grant can incur its own debt.
    controller.drive(
        &mut controller.state.lock(),
        future + Duration::from_secs(5),
    );
    let mut permit = next
        .as_mut()
        .now_or_never()
        .expect("handoff should complete once the old queue and debt drain")
        .unwrap();
    assert_eq!(controller.store.total_bytes_consumed(0), 1);
    assert!(!controller.state.lock().managed);
    permit.finish(WriteOutcome::Failed);
    assert_eq!(controller.store.total_bytes_consumed(0), 0);
}

#[tokio::test]
async fn test_mode_flip_charges_each_request_once() {
    let controller = new_controller("legacy", 0);
    let mut first = controller
        .acquire(1, 64, Instant::now(), deadline())
        .await
        .unwrap();
    controller
        .update_config(Some("enforce"), Some(Duration::from_millis(5)), None)
        .unwrap();
    let mut waiting = Box::pin(controller.acquire(2, 32, Instant::now(), deadline()));
    assert!(poll!(waiting.as_mut()).is_pending());
    controller
        .update_config(Some("observe"), Some(Duration::from_millis(20)), None)
        .unwrap();
    let mut second = waiting.await.unwrap();
    assert_eq!(controller.store.total_bytes_consumed(0), 96);
    assert_eq!(controller.legacy_active(), 2);
    first.finish(WriteOutcome::Succeeded);
    second.finish(WriteOutcome::Succeeded);

    controller.set_mode("enforce").unwrap();
    controller.tick();
    let mut third = controller
        .acquire(3, 16, Instant::now(), deadline())
        .await
        .unwrap();
    controller
        .update_config(None, Some(Duration::from_millis(5)), None)
        .unwrap();
    assert_eq!(controller.store.total_bytes_consumed(0), 96);
    assert_eq!(controller.state.lock().policy.snapshot().inflight_bytes, 16);
    third.finish(WriteOutcome::Failed);
    third.finish(WriteOutcome::Failed);
    controller.set_mode("legacy").unwrap();
    controller.tick();
    let fourth = controller
        .acquire(4, 8, Instant::now(), deadline())
        .await
        .unwrap();
    assert_eq!(controller.store.total_bytes_consumed(0), 104);
    drop(fourth);
    assert_eq!(controller.store.total_bytes_consumed(0), 96);
    let state = controller.state.lock();
    assert_eq!(controller.legacy_active(), 0);
    assert_eq!(state.transition_count, 0);
    assert!(state.policy.drained());
}

#[tokio::test]
async fn test_cancel_selected_request_refunds_unclaimed_receipt() {
    let controller = new_controller("enforce", 200);
    let mut first = controller
        .acquire(1, 1000, Instant::now(), deadline())
        .await
        .unwrap();
    first.finish(WriteOutcome::Succeeded);
    let mut waiting = Box::pin(controller.acquire(2, 100, Instant::now(), deadline()));
    assert!(poll!(waiting.as_mut()).is_pending());
    controller.drive(
        &mut controller.state.lock(),
        Instant::now() + Duration::from_secs(200),
    );
    {
        let state = controller.state.lock();
        assert!(
            state
                .waiting
                .values()
                .all(|waiting| waiting.grant.is_some())
        );
        assert_eq!(state.policy.snapshot().inflight_bytes, 100);
    }

    // The oneshot is ready, but the request has not resumed to own its receipt.
    drop(waiting);
    let state = controller.state.lock();
    assert!(state.waiting.is_empty());
    assert_eq!(state.policy.snapshot().inflight_bytes, 0);
    assert!(state.policy.snapshot().balance >= 0.0);
    assert!(state.policy.drained());
}

#[tokio::test]
async fn test_deadline_after_selection_refunds_unclaimed_receipt() {
    let controller = new_controller("enforce", 200);
    let mut first = controller
        .acquire(1, 1000, Instant::now(), deadline())
        .await
        .unwrap();
    first.finish(WriteOutcome::Succeeded);
    let deadline = Deadline::from_now(Duration::from_millis(100)).inner();
    let mut waiting = Box::pin(controller.acquire(2, 100, Instant::now(), deadline));
    assert!(poll!(waiting.as_mut()).is_pending());
    controller.drive(
        &mut controller.state.lock(),
        Instant::now() + Duration::from_secs(200),
    );
    assert_eq!(
        controller.state.lock().policy.snapshot().inflight_bytes,
        100
    );

    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(matches!(waiting.await, Err(TenantWaitError::Deadline)));
    let state = controller.state.lock();
    assert!(state.waiting.is_empty());
    assert_eq!(state.policy.snapshot().inflight_bytes, 0);
    assert!(state.policy.drained());
}

#[tokio::test]
async fn test_unknown_submitted_result_retains_charge_and_blocks_handoff() {
    let (_directory, engine) = new_wal_engine();
    for (mode, with_wal_source) in [
        ("legacy", false),
        ("enforce", false),
        ("legacy", true),
        ("enforce", true),
    ] {
        let controller = new_controller(mode, 0);
        if with_wal_source {
            controller
                .bind_wal_pressure_source(engine.wal_pressure_observer())
                .unwrap();
        }
        let mut permit = controller
            .acquire(1, 64, Instant::now(), deadline())
            .await
            .unwrap();
        controller
            .update_config(None, Some(Duration::from_millis(5)), None)
            .unwrap();
        permit.mark_submitted();
        drop(permit);
        controller
            .update_config(None, Some(Duration::from_millis(20)), None)
            .unwrap();
        controller
            .set_mode(if mode == "legacy" {
                "enforce"
            } else {
                "legacy"
            })
            .unwrap();
        controller.tick();
        let state = controller.state.lock();
        assert_eq!(state.managed, mode == "enforce");
        if mode == "legacy" {
            assert_eq!(controller.legacy_active(), 1);
            assert_eq!(controller.store.total_bytes_consumed(0), 64);
        } else {
            assert_eq!(state.policy.snapshot().inflight_bytes, 64);
            assert_eq!(state.policy.snapshot().inflight_requests, 1);
        }
    }
}

#[test]
fn test_stable_legacy_finishes_while_both_controller_mutexes_are_held() {
    let controller = new_controller("legacy", 0);
    let (done, result) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        let state = controller.state.lock();
        let metrics = controller.metrics.lock();
        let worker = &controller;
        scope.spawn(move || {
            let mut flow = helper(worker, 0, None);
            futures::executor::block_on(flow.acquire_measured(deadline(), |attribute| {
                assert!(!attribute);
                (32, 23)
            }))
            .unwrap();
            flow.mark_submitted();
            flow.finish(WriteOutcome::Succeeded);
            let _ = done.send(());
        });
        let finished = result.recv_timeout(Duration::from_secs(3));
        drop((metrics, state));
        finished.unwrap();
    });
    assert!(controller.metrics.lock().tenants.is_empty());
    assert_eq!(controller.legacy_active(), 0);
}

#[tokio::test]
async fn test_online_enforcement_during_size_only_pass_drains_the_legacy_charge() {
    let controller = new_controller("legacy", 0);
    let mut flow = helper(&controller, 0, None);
    flow.acquire_measured(deadline(), |attribute| {
        assert!(!attribute);
        controller.set_mode("enforce").unwrap();
        controller.tick();
        assert!(!controller.state.lock().managed);
        (64, 0)
    })
    .await
    .unwrap();
    assert_eq!(controller.store.total_bytes_consumed(0), 64);
    assert!(controller.metrics.lock().tenants.is_empty());
    flow.finish(WriteOutcome::Failed);
    controller.tick();
    assert!(controller.state.lock().managed);
    assert_eq!(controller.store.total_bytes_consumed(0), 0);

    let mut managed = helper(&controller, 0, None);
    managed
        .acquire_measured(deadline(), |attribute| {
            assert!(attribute);
            (64, 791_101)
        })
        .await
        .unwrap();
    assert!(controller.metrics.lock().tenants.contains_key(&791_101));
    managed.finish(WriteOutcome::Succeeded);
}

#[test]
fn test_legacy_registration_races_online_enforcement() {
    use std::sync::Barrier;
    for _ in 0..32 {
        let controller = new_controller("legacy", 0);
        let start = Barrier::new(2);
        std::thread::scope(|scope| {
            let handoff = scope.spawn(|| {
                start.wait();
                controller.set_mode("enforce").unwrap();
                controller.tick();
            });
            start.wait();
            let permit =
                futures::executor::block_on(controller.acquire(1, 32, Instant::now(), deadline()))
                    .unwrap();
            handoff.join().unwrap();
            let state = controller.state.lock();
            let legacy = matches!(permit.owner, Some(Owner::FastLegacy | Owner::Legacy));
            assert_eq!(controller.legacy_active(), usize::from(legacy));
            assert_eq!(state.managed, !legacy);
            assert_eq!(
                controller.store.total_bytes_consumed(0),
                if legacy { 32 } else { 0 }
            );
            drop(state);
            drop(permit);
            controller.tick();
            assert!(controller.state.lock().managed);
            assert_eq!(controller.store.total_bytes_consumed(0), 0);
        });
    }
}

#[tokio::test]
async fn test_legacy_fast_path_reports_no_throttle_wait() {
    let controller = new_controller("legacy", 0);
    let mut flow = helper(&controller, 64, None);
    assert_eq!(flow.acquire(deadline()).await.unwrap(), Duration::ZERO);
    flow.mark_submitted();
    flow.finish(WriteOutcome::Succeeded);
    assert_eq!(controller.store.total_bytes_consumed(0), 64);
    assert_eq!(controller.legacy_active(), 0);
}

fn region_blocks_io_recovery(controller: &TenantStoreLimiter, at: Instant) -> bool {
    controller
        .state
        .lock()
        .policy
        .raft_io_shadow_load(at, 10.0)
        .recovery
        .upstream_limited
}

#[tokio::test]
async fn test_region_recovery_hold_tracks_deadline_and_overlapping_cancellations() {
    let controller = new_controller("enforce", 0);
    let now = Instant::now();
    let projected = now + Duration::from_secs(60);
    let expired = TiInstant::now_coarse() - Duration::from_secs(1);
    assert!(matches!(
        controller.acquire(1, 1, projected, expired).await,
        Err(TenantWaitError::Deadline)
    ));
    assert!(!region_blocks_io_recovery(&controller, Instant::now()));

    let result = controller
        .acquire(
            1,
            1,
            projected,
            Deadline::from_now(Duration::from_millis(50)).inner(),
        )
        .await;
    assert!(matches!(result, Err(TenantWaitError::Deadline)));
    let ended = Instant::now();
    assert!(region_blocks_io_recovery(
        &controller,
        ended + Duration::from_secs(9)
    ));
    assert!(!region_blocks_io_recovery(
        &controller,
        ended + Duration::from_secs(11)
    ));

    let mut first = Box::pin(controller.acquire(1, 1, projected, deadline()));
    let mut second = Box::pin(controller.acquire(2, 1, projected, deadline()));
    assert!(poll!(first.as_mut()).is_pending());
    assert!(poll!(second.as_mut()).is_pending());
    drop(first);
    assert!(region_blocks_io_recovery(
        &controller,
        ended + Duration::from_secs(30)
    ));
    drop(second);
    let ended = Instant::now();
    assert!(region_blocks_io_recovery(
        &controller,
        ended + Duration::from_secs(9)
    ));
    assert!(!region_blocks_io_recovery(
        &controller,
        ended + Duration::from_secs(11)
    ));
}

#[tokio::test]
async fn test_region_recovery_hold_ends_while_store_handoff_is_pending() {
    let controller = new_controller("legacy", 0);
    let old = controller
        .acquire(1, 1, Instant::now(), deadline())
        .await
        .unwrap();
    controller.set_mode("enforce").unwrap();
    let ready = Instant::now() + Duration::from_millis(250);
    let mut next = Box::pin(controller.acquire(2, 1, ready, deadline()));
    assert!(poll!(next.as_mut()).is_pending());
    assert!(region_blocks_io_recovery(&controller, Instant::now()));
    wait_until(ready + Duration::from_millis(10), deadline())
        .await
        .unwrap();
    assert!(poll!(next.as_mut()).is_pending());
    assert_eq!(controller.state.lock().transition_count, 1);
    assert!(!region_blocks_io_recovery(
        &controller,
        ready + Duration::from_secs(11)
    ));
    drop(old);
}

#[tokio::test]
async fn test_refunded_legacy_reservation_does_not_start_region_recovery_hold() {
    let controller = new_controller("legacy", 200);
    let region = RegionLimiter::new(limiter_options(), limiter_options());
    region.update_usage(&kvengine::ShardTag::default(), 200, 200, || None);
    let mut flow = helper(&controller, 1000, Some(region));
    let mut timeout = Box::pin(flow.acquire(Deadline::from_now(Duration::from_secs(1)).inner()));
    assert!(poll!(timeout.as_mut()).is_pending());
    assert_eq!(controller.store.total_bytes_consumed(0), 0);
    assert!(!region_blocks_io_recovery(&controller, Instant::now()));
}

#[tokio::test]
async fn test_region_recovery_hold_ends_while_legacy_store_is_pending() {
    let controller = new_controller("legacy", 200);
    let ready = Instant::now() + Duration::from_millis(250);
    let mut request = Box::pin(controller.acquire(1, 100, ready, deadline()));
    assert!(poll!(request.as_mut()).is_pending());
    assert!(region_blocks_io_recovery(&controller, Instant::now()));
    wait_until(ready + Duration::from_millis(10), deadline())
        .await
        .unwrap();
    assert!(poll!(request.as_mut()).is_pending());
    assert_eq!(controller.legacy_active(), 1);
    assert!(!region_blocks_io_recovery(
        &controller,
        ready + Duration::from_secs(11)
    ));
}

#[tokio::test]
async fn test_region_wait_precedes_managed_grant_and_cancellation_refunds_region() {
    for bytes in [1000, 2 << 20] {
        let controller = new_controller("enforce", 0);
        let region = RegionLimiter::new(limiter_options(), limiter_options());
        region.update_usage(&kvengine::ShardTag::default(), 200, 200, || None);
        let mut flow = helper(&controller, bytes, Some(region.clone()));
        let mut waiting = Box::pin(flow.acquire(deadline()));
        assert!(poll!(waiting.as_mut()).is_pending());
        {
            let state = controller.state.lock();
            assert_eq!(state.policy.snapshot().pending_requests, 0);
            assert_eq!(state.policy.snapshot().inflight_requests, 0);
        }
        drop(waiting);
        assert!(flow.region_charged);
        drop(flow);

        // Without the Region refund this probe would inherit the cancelled write's
        // debt.
        assert!(region.consume(1, 1) < Duration::from_secs(1));
        region.unconsume(1, 1);
        assert_eq!(controller.store.total_bytes_consumed(0), 0);
    }
}

#[tokio::test]
async fn test_engine_failure_keeps_managed_bytes_but_refunds_region() {
    let controller = new_controller("enforce", 200);
    let region_options = LimiterOptions {
        min_speed_limit: 100_000,
        max_speed_limit: 100_000,
        ..limiter_options()
    };
    let region = RegionLimiter::new(region_options.clone(), region_options);
    region.update_usage(&kvengine::ShardTag::default(), 200, 200, || None);
    let mut flow = helper(&controller, 64, Some(region));
    flow.acquire(deadline()).await.unwrap();
    assert!(flow.region_charged);
    flow.mark_submitted();
    flow.finish(WriteOutcome::Failed);
    assert!(!flow.region_charged);
    assert_eq!(controller.state.lock().policy.snapshot().inflight_bytes, 0);
    assert!(controller.state.lock().policy.snapshot().balance < -60.0);
    assert_eq!(controller.store.total_bytes_consumed(0), 0);
    assert!(flow.store_permit.as_ref().unwrap().owner.is_none());
    flow.finish(WriteOutcome::Failed);
    drop(flow);
}

#[tokio::test]
async fn test_registered_request_records_grant_and_completion_while_registry_is_locked() {
    for (mode, keyspace, path) in [
        ("observe", 795_001, "legacy"),
        ("enforce", 795_002, "bypass"),
    ] {
        let controller = new_controller(mode, 0);
        // Isolate the per-request path from the periodic Store gauge publisher.
        controller.state.lock().last_metrics = Instant::now() + Duration::from_secs(60);
        let mut request = Box::pin(controller.acquire(
            keyspace,
            32,
            Instant::now() + Duration::from_millis(50),
            deadline(),
        ));
        assert!(poll!(request.as_mut()).is_pending());
        let (done, result) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let registry = controller.metrics.lock();
            scope.spawn(move || {
                let mut permit = futures::executor::block_on(request).unwrap();
                permit.mark_submitted();
                permit.finish(WriteOutcome::Succeeded);
                let _ = done.send(());
            });
            let finished = result.recv_timeout(Duration::from_secs(3));
            drop(registry);
            finished.unwrap();
        });
        let label = keyspace.to_string();
        assert_eq!(BYTES.with_label_values(&["completed", &label]).get(), 32);
        assert_eq!(
            WAIT.with_label_values(&[path, &label]).get_sample_count(),
            1
        );
        assert_eq!(
            ACQUIRE_DURATION
                .with_label_values(&["granted", &label])
                .get_sample_count(),
            1
        );
    }
}

#[tokio::test]
async fn test_overflow_completion_keeps_original_metric_identity_after_registration() {
    let controller = new_controller("enforce", 0);
    let now = Instant::now();
    let keyspace = 990_000;
    let label = keyspace.to_string();
    let mut pins: Vec<_> = {
        let mut metrics = controller.metrics.lock();
        (980_000..980_128)
            .map(|key| metrics.acquire(key, now))
            .collect()
    };
    let mut overflow = controller
        .acquire(keyspace, 16, now, deadline())
        .await
        .unwrap();
    assert_eq!(overflow.metrics.as_ref().unwrap().label, "other");

    // A different request registers this tenant after an idle slot is reclaimed.
    {
        let mut metrics = controller.metrics.lock();
        drop(pins.swap_remove(0));
        metrics.sweep(now + METRIC_IDLE_TTL + METRIC_SWEEP_INTERVAL);
    }
    let mut tracked = controller
        .acquire(keyspace, 8, Instant::now(), deadline())
        .await
        .unwrap();
    assert_eq!(tracked.metrics.as_ref().unwrap().label, label);
    tracked.finish(WriteOutcome::Succeeded);
    let completed = BYTES.with_label_values(&["completed", &label]);
    assert_eq!(completed.get(), 8);

    // The old receipt belongs to `other`, even while this tenant has a named slot.
    overflow.finish(WriteOutcome::Succeeded);
    assert_eq!(completed.get(), 8);
}

#[tokio::test]
async fn test_overflow_region_wait_keeps_grants_and_waits_in_original_metric_cohort() {
    let controller = new_controller("enforce", 0);
    let now = Instant::now();
    let keyspace = 990_001;
    let label = keyspace.to_string();
    let mut pins: Vec<_> = {
        let mut metrics = controller.metrics.lock();
        (970_000..970_128)
            .map(|key| metrics.acquire(key, now))
            .collect()
    };
    let acquire = controller.acquire(
        keyspace,
        16,
        Instant::now() + Duration::from_millis(100),
        deadline(),
    );
    futures::pin_mut!(acquire);
    assert!(poll!(&mut acquire).is_pending());

    // The first acquisition is still waiting when another request gets a slot.
    {
        let mut metrics = controller.metrics.lock();
        drop(pins.swap_remove(0));
        metrics.sweep(now + METRIC_IDLE_TTL + METRIC_SWEEP_INTERVAL);
    }
    let mut tracked = controller
        .acquire(keyspace, 8, Instant::now(), deadline())
        .await
        .unwrap();
    tracked.finish(WriteOutcome::Succeeded);
    let granted = BYTES.with_label_values(&["granted", &label]);
    let wait = WAIT.with_label_values(&["bypass", &label]);
    let acquisitions = || {
        ACQUIRE_DURATION
            .with_label_values(&["granted", &label])
            .get_sample_count()
    };
    assert_eq!(granted.get(), 8);
    assert_eq!(acquisitions(), 1);
    assert_eq!(wait.get_sample_count(), 1);
    let mut overflow = acquire.await.unwrap();
    assert_eq!(granted.get(), 8);
    assert_eq!(acquisitions(), 1);
    assert_eq!(wait.get_sample_count(), 1);
    overflow.finish(WriteOutcome::Failed);
    assert_eq!(BYTES.with_label_values(&["refunded", &label]).get(), 0);
}

#[test]
fn test_metric_registry_bounds_active_tenants_and_reuses_idle_slots() {
    let now = Instant::now();
    let mut metrics = MetricRegistry::new(now);
    let mut pins: Vec<_> = (80_000..80_128)
        .map(|keyspace| metrics.acquire(keyspace, now))
        .collect();
    assert_eq!(metrics.tenants.len(), MAX_METRIC_TENANTS);
    let later = now + METRIC_IDLE_TTL + METRIC_SWEEP_INTERVAL;
    assert_eq!(metrics.acquire(80_128, later).label, "other");
    let second = metrics.acquire(80_000, later);
    assert!(Arc::ptr_eq(&pins[0], &second));
    drop(second);
    metrics.sweep(later + METRIC_IDLE_TTL);
    assert!(metrics.tenants.contains_key(&80_000));
    let last = pins.swap_remove(0);
    last.released_at(later + METRIC_IDLE_TTL);
    last.released_at(later); // An earlier completion can publish later.
    drop(last);
    metrics.sweep(later + METRIC_IDLE_TTL * 2 - Duration::from_secs(1));
    assert!(metrics.tenants.contains_key(&80_000));
    let expired = later + METRIC_IDLE_TTL * 2 + METRIC_SWEEP_INTERVAL;
    assert_eq!(metrics.acquire(80_128, expired).label, "80128");
    assert!(!metrics.tenants.contains_key(&80_000));
    assert_eq!(metrics.tenants.len(), MAX_METRIC_TENANTS);
}

#[test]
fn test_metric_reclamation_removes_all_series_and_restarts_returning_counters() {
    use prometheus::core::Collector;

    let now = Instant::now();
    let keyspace = 81_000;
    let label = keyspace.to_string();
    let mut metrics = MetricRegistry::new(now);
    let handle = metrics.acquire(keyspace, now);
    for event in ByteEvent::iter() {
        handle.record(event, 123);
    }
    for path in WaitPath::iter() {
        handle.record_wait(path, Duration::from_millis(100));
    }
    for outcome in AcquireOutcome::iter() {
        handle.record_acquire(outcome, Duration::from_millis(100));
    }
    for field in [
        "limited",
        "pending_bytes",
        "pending_requests",
        "oldest_pending_age_seconds",
        "inflight_bytes",
        "inflight_requests",
        "offered_rate_bytes",
        "granted_rate_bytes",
        "residency_seconds",
        "last_wait_age_seconds",
    ] {
        TENANTS.with_label_values(&[&label, field]).set(1.0);
    }
    for state in EXIT_STATES {
        EXIT_STATE.with_label_values(&[&label, state]).set(1.0);
    }
    let families = || {
        [
            BYTES.collect(),
            WAIT.collect(),
            ACQUIRE_DURATION.collect(),
            TENANTS.collect(),
            EXIT_STATE.collect(),
        ]
    };
    let count = |family: &Vec<prometheus::proto::MetricFamily>| {
        family
            .iter()
            .flat_map(|f| f.get_metric())
            .filter(|m| {
                m.get_label()
                    .iter()
                    .any(|l| l.get_name() == "keyspace" && l.get_value() == label)
            })
            .count()
    };
    assert!(families().iter().all(|f| count(f) > 0));
    handle.released_at(now);
    drop(handle);
    metrics.sweep(now + METRIC_IDLE_TTL);
    assert!(families().iter().all(|f| count(f) == 0));
    assert!(!metrics.tenants.contains_key(&keyspace));
    let fresh = metrics.acquire(keyspace, now + METRIC_IDLE_TTL);
    fresh.record(ByteEvent::Offered, 2);
    assert_eq!(BYTES.with_label_values(&["offered", &label]).get(), 2);
    assert_eq!(
        WAIT.with_label_values(&["limited", &label])
            .get_sample_count(),
        0
    );
    assert_eq!(
        ACQUIRE_DURATION
            .with_label_values(&["granted", &label])
            .get_sample_count(),
        0
    );
}

#[tokio::test]
async fn test_metric_activity_survives_region_wait_and_retires_on_every_exit() {
    for (index, mode) in ["observe", "enforce"].iter().enumerate() {
        let controller = new_controller(mode, 0);
        let keyspace = 82_000 + index as u32;
        let mut request = Box::pin(controller.acquire(
            keyspace,
            32,
            Instant::now() + Duration::from_secs(10),
            deadline(),
        ));
        assert!(poll!(request.as_mut()).is_pending());
        {
            let mut metrics = controller.metrics.lock();
            metrics.sweep(Instant::now() + METRIC_IDLE_TTL * 2);
            assert!(Arc::strong_count(&metrics.tenants[&keyspace]) > 1);
        }
        drop(request);
        assert_eq!(
            Arc::strong_count(&controller.metrics.lock().tenants[&keyspace]),
            1
        );
        let mut permit = controller
            .acquire(keyspace, 32, Instant::now(), deadline())
            .await
            .unwrap();
        assert_eq!(
            Arc::strong_count(&controller.metrics.lock().tenants[&keyspace]),
            2
        );
        permit.mark_submitted();
        permit.finish(WriteOutcome::Succeeded);
        permit.finish(WriteOutcome::Succeeded);
        assert_eq!(
            Arc::strong_count(&controller.metrics.lock().tenants[&keyspace]),
            1
        );
        drop(permit);
        let result = controller
            .acquire(
                keyspace,
                32,
                Instant::now(),
                TiInstant::now_coarse() - Duration::from_secs(1),
            )
            .await;
        assert!(matches!(result, Err(TenantWaitError::Deadline)));
        let mut metrics = controller.metrics.lock();
        assert_eq!(Arc::strong_count(&metrics.tenants[&keyspace]), 1);
        metrics.sweep(Instant::now() + METRIC_IDLE_TTL * 3);
        assert!(!metrics.tenants.contains_key(&keyspace));
    }
}

#[tokio::test]
async fn test_metrics_overflow_keeps_admission_and_accounting_intact() {
    let controller = new_controller("enforce", 0);
    let mut permits = Vec::new();
    for keyspace in 83_000..83_129 {
        permits.push(
            controller
                .acquire(keyspace, 32, Instant::now(), deadline())
                .await
                .unwrap(),
        );
    }
    assert_eq!(controller.metrics.lock().tenants.len(), MAX_METRIC_TENANTS);
    assert_eq!(
        permits.last().unwrap().metrics.as_ref().unwrap().label,
        "other"
    );
    assert_eq!(
        controller.state.lock().policy.snapshot().inflight_requests,
        129
    );
    for mut permit in permits {
        permit.mark_submitted();
        permit.finish(WriteOutcome::Succeeded);
    }
    assert!(controller.state.lock().policy.drained());
    assert!(
        controller
            .metrics
            .lock()
            .tenants
            .values()
            .all(|t| Arc::strong_count(t) == 1)
    );
    controller
        .metrics
        .lock()
        .sweep(Instant::now() + METRIC_IDLE_TTL);
    assert!(controller.metrics.lock().tenants.is_empty());
}

#[tokio::test]
async fn test_unknown_completion_keeps_metric_entry_pinned_until_restart() {
    let controller = new_controller("enforce", 0);
    let mut permit = controller
        .acquire(84_000, 32, Instant::now(), deadline())
        .await
        .unwrap();
    permit.mark_submitted();
    drop(permit);
    let mut metrics = controller.metrics.lock();
    metrics.sweep(Instant::now() + METRIC_IDLE_TTL * 2);
    assert!(metrics.tenants[&84_000].unresolved.load(Ordering::Relaxed));
    drop(metrics);
    assert!(!controller.state.lock().policy.drained());
}

#[tokio::test]
async fn test_idle_tick_reclaims_metrics_in_all_modes() {
    for (index, mode) in ["legacy", "observe", "enforce"].iter().enumerate() {
        let controller = new_controller("observe", 0);
        let keyspace = 85_000 + index as u32;
        drop(
            controller
                .acquire(keyspace, 32, Instant::now(), deadline())
                .await
                .unwrap(),
        );
        {
            let mut metrics = controller.metrics.lock();
            let tenant = Arc::get_mut(metrics.tenants.get_mut(&keyspace).unwrap()).unwrap();
            tenant.created -= METRIC_IDLE_TTL + METRIC_SWEEP_INTERVAL;
            metrics.last_sweep = Instant::now() - METRIC_SWEEP_INTERVAL;
        }
        controller.set_mode(mode).unwrap();
        controller.tick();
        assert!(controller.metrics.lock().tenants.is_empty());
    }
}

#[tokio::test]
async fn test_oversized_direct_grants_serialize_and_cancel_without_queueing() {
    let controller = new_controller("enforce", 0);
    let bytes = 2 << 20;
    let (first, second) = futures::join!(
        controller.acquire(92_001, bytes, Instant::now(), deadline()),
        controller.acquire(92_002, bytes, Instant::now(), deadline()),
    );
    assert_eq!(usize::from(first.is_ok()) + usize::from(second.is_ok()), 1);
    let permit = match (first, second) {
        (Ok(permit), Err(TenantWaitError::Full)) | (Err(TenantWaitError::Full), Ok(permit)) => {
            permit
        }
        other => panic!(
            "expected one direct grant and one Busy: {:?}",
            (other.0.is_ok(), other.1.is_ok())
        ),
    };
    {
        let state = controller.state.lock();
        assert_eq!(state.policy.snapshot().pending_bytes, 0);
        assert_eq!(state.policy.snapshot().inflight_bytes, bytes);
        assert!(state.waiting.is_empty());
        assert_eq!(state.transition_count, 0);
    }
    assert!(!permit.did_wait());
    drop(permit);
    assert!(controller.state.lock().policy.drained());
    let expired = controller
        .acquire(
            92_001,
            bytes,
            Instant::now(),
            TiInstant::now_coarse() - Duration::from_secs(1),
        )
        .await;
    assert!(matches!(expired, Err(TenantWaitError::Deadline)));
    assert!(controller.state.lock().policy.drained());
    let mut retry = controller
        .acquire(92_001, bytes, Instant::now(), deadline())
        .await
        .unwrap();
    retry.mark_submitted();
    retry.finish(WriteOutcome::Succeeded);
    assert!(controller.state.lock().policy.drained());
    assert_eq!(controller.store.total_bytes_consumed(0), 0);
}

#[tokio::test]
async fn test_oversized_direct_grant_busy_during_handoff_then_retries() {
    let bytes = 2 << 20;
    for initial in ["legacy", "enforce"] {
        let controller = new_controller(initial, 0);
        let old = controller
            .acquire(1, 32, Instant::now(), deadline())
            .await
            .unwrap();
        controller
            .set_mode(if initial == "legacy" {
                "enforce"
            } else {
                "legacy"
            })
            .unwrap();
        assert!(matches!(
            controller
                .acquire(2, bytes, Instant::now(), deadline())
                .await,
            Err(TenantWaitError::Full)
        ));
        {
            let state = controller.state.lock();
            assert_eq!(state.transition_bytes, 0);
            assert_eq!(state.policy.snapshot().pending_bytes, 0);
        }
        drop(old);
        controller.tick();
        let retry = controller
            .acquire(2, bytes, Instant::now(), deadline())
            .await
            .unwrap();
        assert_eq!(
            matches!(retry.owner, Some(Owner::Managed(_))),
            initial == "legacy"
        );
        drop(retry);
    }

    // A small handoff waiter has not yet resumed after the ledger switched.
    let controller = new_controller("legacy", 0);
    let old = controller
        .acquire(1, 32, Instant::now(), deadline())
        .await
        .unwrap();
    controller.set_mode("enforce").unwrap();
    let mut waiting = Box::pin(controller.acquire(2, 32, Instant::now(), deadline()));
    assert!(poll!(waiting.as_mut()).is_pending());
    drop(old);
    controller.tick();
    assert!(controller.state.lock().managed);
    assert!(matches!(
        controller
            .acquire(3, bytes, Instant::now(), deadline())
            .await,
        Err(TenantWaitError::Full)
    ));
    drop(waiting.await.unwrap());
    drop(
        controller
            .acquire(3, bytes, Instant::now(), deadline())
            .await
            .unwrap(),
    );
}

#[tokio::test]
async fn test_oversized_direct_grant_preserves_terminal_and_unknown_outcomes() {
    let bytes = 2 << 20;
    for outcome in [
        WriteOutcome::Succeeded,
        WriteOutcome::Failed,
        WriteOutcome::Undetermined,
    ] {
        let controller = new_controller("enforce", 200);
        let mut permit = controller
            .acquire(1, bytes, Instant::now(), deadline())
            .await
            .unwrap();
        permit.mark_submitted();
        permit.finish(outcome);
        permit.finish(outcome);
        {
            let state = controller.state.lock();
            let snapshot = state.policy.snapshot();
            assert_eq!(snapshot.pending_bytes, 0);
            assert_eq!(snapshot.inflight_bytes, 0);
            assert!(snapshot.balance < -(bytes as f64) * 0.99);
        }
        assert!(matches!(
            controller
                .acquire(1, bytes, Instant::now(), deadline())
                .await,
            Err(TenantWaitError::Full)
        ));
        controller.set_mode("legacy").unwrap();
        assert!(controller.state.lock().managed);
        assert_eq!(controller.store.total_bytes_consumed(0), 0);
        // Advance only the policy clock to repay debt without a wall-clock wait.
        controller.drive(
            &mut controller.state.lock(),
            Instant::now() + Duration::from_secs(300_000),
        );
        assert!(!controller.state.lock().managed);
    }
    let controller = new_controller("enforce", 0);
    let mut permit = controller
        .acquire(1, bytes, Instant::now(), deadline())
        .await
        .unwrap();
    permit.mark_submitted();
    drop(permit);
    assert!(matches!(
        controller
            .acquire(2, bytes, Instant::now(), deadline())
            .await,
        Err(TenantWaitError::Full)
    ));
    controller.set_mode("legacy").unwrap();
    controller.tick();
    let state = controller.state.lock();
    assert!(state.managed);
    assert_eq!(state.policy.snapshot().inflight_bytes, bytes);
}

#[tokio::test]
async fn test_oversized_txn_file_charge_uses_full_prepared_size() {
    use tikv_kv::{TxnFileWriteData, WriteData};

    let controller = new_controller("enforce", 0);
    let bytes = 2 << 20;
    let mut write = WriteData::default();
    write.txn_file = Some(TxnFileWriteData {
        txn_file_ref: Default::default(),
        // Transaction-file flow control currently charges half the logical bytes.
        write_bytes: bytes * 2,
    });
    assert_eq!(write.size(), bytes);
    let permit = controller
        .acquire(1, write.size(), Instant::now(), deadline())
        .await
        .unwrap();
    assert_eq!(
        controller.state.lock().policy.snapshot().inflight_bytes,
        bytes
    );
    assert_eq!(controller.state.lock().policy.snapshot().pending_bytes, 0);
    drop(permit);
    assert!(controller.state.lock().policy.drained());
}

#[tokio::test]
async fn test_oversized_direct_grant_rearms_io_cap_before_charging() {
    let controller = new_controller("enforce", 0);
    controller.bind_raft_io_batch_source(Arc::new(RaftIoBatchObserver::default()));
    controller
        .update_config(
            None,
            None,
            Some(RaftIoControlUpdate {
                enabled: Some(true),
                ..Default::default()
            }),
        )
        .unwrap();
    controller.tick();
    controller
        .state
        .lock()
        .raft_io_batch_shadow
        .as_mut()
        .unwrap()
        .release_cap_for_test(1_000_000.0);
    let bytes = 2 << 20;
    let permit = controller
        .acquire(92_003, bytes, Instant::now(), deadline())
        .await
        .unwrap();
    assert!(matches!(
        permit.owner,
        Some(Owner::Managed(Grant { limited: true, .. }))
    ));
    let snapshot = controller.state.lock().policy.snapshot();
    assert_eq!(snapshot.raft_io_rate_limit, 1_000_000.0);
    assert_eq!(snapshot.balance, -(bytes as f64));
    assert_eq!(snapshot.pending_bytes, 0);
    assert_eq!(snapshot.inflight_bytes, bytes);
    drop(permit);
    assert!(controller.state.lock().policy.drained());
}

#[tokio::test]
async fn test_keyspace_capacity_counts_only_rejected_requests() {
    let controller = new_controller("enforce", 0);
    let now = Instant::now();
    // Use a private counter so concurrent tests cannot affect the deltas.
    let rejected = IntCounter::new("capacity_rejections", "test counter").unwrap();
    {
        let mut state = controller.state.lock();
        state.metadata_capacity_rejected = rejected.clone();
        for keyspace in 0..MAX_KEYSPACES as u32 {
            state.policy.record_offered(keyspace, 1, now);
        }
    }
    let missing = MAX_KEYSPACES as u32;
    for (attempt, &bytes) in [32, 2 << 20, 32].iter().enumerate() {
        assert!(matches!(
            controller
                .acquire(missing, bytes, Instant::now(), deadline())
                .await,
            Err(TenantWaitError::Full)
        ));
        assert_eq!(rejected.get(), attempt as u64 + 1);
    }

    let mut known = controller
        .acquire(0, 32, Instant::now(), deadline())
        .await
        .unwrap();
    known.finish(WriteOutcome::Succeeded);
    controller.set_mode("observe").unwrap();
    let mut observed = controller
        .acquire(missing, 32, Instant::now(), deadline())
        .await
        .unwrap();
    observed.finish(WriteOutcome::Succeeded);
    assert_eq!(rejected.get(), 3);
}

#[test]
fn test_keyspace_capacity_warning_is_shared_across_keyspaces_for_one_minute() {
    let controller = new_controller("enforce", 0);
    let now = Instant::now();
    let minute = Duration::from_secs(60);
    let initial = controller.state.lock().next_keyspace_capacity_warning;
    for cause in [QueueFull::Bytes, QueueFull::Requests] {
        State::queue_full_error(controller.state.lock(), cause, 1, now);
        assert_eq!(
            controller.state.lock().next_keyspace_capacity_warning,
            initial
        );
    }
    for (elapsed, keyspace, next) in [(0, 1, 1), (0, 2, 1), (59, 3, 1), (60, 2, 2)] {
        State::queue_full_error(
            controller.state.lock(),
            QueueFull::Keyspaces,
            keyspace,
            now + Duration::from_secs(elapsed),
        );
        assert_eq!(
            controller.state.lock().next_keyspace_capacity_warning,
            now + minute * next
        );
    }
}
