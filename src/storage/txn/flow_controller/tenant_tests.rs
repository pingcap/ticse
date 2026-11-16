// Copyright 2026 PingCAP, Inc.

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

    let result = controller
        .acquire(keyspace, 1 << 21, Instant::now(), deadline())
        .await;
    assert!(matches!(result, Err(TenantWaitError::Full)));
    assert_eq!(count("full"), 1);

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
    .with_tenant_limiter(1, Some(controller.clone()))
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
    assert_eq!(state.legacy_active, 0);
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
    assert_eq!(controller.state.lock().legacy_active, 1);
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
        assert_eq!(controller.state.lock().legacy_active, 0);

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
        assert_eq!(controller.state.lock().legacy_active, 0);
    });
}

#[tokio::test]
async fn test_legacy_cancel_refunds_charge_and_releases_active() {
    let controller = new_controller("legacy", 200);
    let mut request = Box::pin(controller.acquire(1, 1000, Instant::now(), deadline()));
    assert!(poll!(request.as_mut()).is_pending());
    assert_eq!(controller.store.total_bytes_consumed(0), 1000);
    assert_eq!(controller.state.lock().legacy_active, 1);

    drop(request);
    assert_eq!(controller.store.total_bytes_consumed(0), 0);
    assert_eq!(controller.state.lock().legacy_active, 0);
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
        assert_eq!(state.legacy_active, 1);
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
        assert_eq!(state.legacy_active, 0);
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
        assert_eq!(state.legacy_active, 0);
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
    assert_eq!(controller.state.lock().legacy_active, 2);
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
    assert_eq!(state.legacy_active, 0);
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
            assert_eq!(state.legacy_active, 1);
            assert_eq!(controller.store.total_bytes_consumed(0), 64);
        } else {
            assert_eq!(state.policy.snapshot().inflight_bytes, 64);
            assert_eq!(state.policy.snapshot().inflight_requests, 1);
        }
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
    assert_eq!(controller.state.lock().legacy_active, 0);
}

#[tokio::test]
async fn test_region_wait_precedes_managed_grant_and_cancellation_refunds_region() {
    let controller = new_controller("enforce", 0);
    let region = RegionLimiter::new(limiter_options(), limiter_options());
    region.update_usage(&kvengine::ShardTag::default(), 200, 200, || None);
    let mut flow = helper(&controller, 1000, Some(region.clone()));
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

    // Without the Region refund this probe would inherit about 100 s of debt.
    assert!(region.consume(1, 1) < Duration::from_secs(1));
    region.unconsume(1, 1);
    assert_eq!(controller.store.total_bytes_consumed(0), 0);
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

#[test]
fn test_metric_registry_bounds_active_tenants_and_reuses_idle_slots() {
    let now = Instant::now();
    let mut metrics = MetricRegistry::new(now);
    for keyspace in 80_000..80_128 {
        assert!(metrics.acquire(keyspace, now));
    }
    assert_eq!(metrics.tenants.len(), MAX_METRIC_TENANTS);
    let later = now + METRIC_IDLE_TTL + METRIC_SWEEP_INTERVAL;
    assert!(!metrics.acquire(80_128, later));
    assert_eq!(metrics.label(80_128), "other");
    // Age alone never evicts a tenant with an outstanding request.
    assert_eq!(metrics.tenants.len(), MAX_METRIC_TENANTS);
    assert!(metrics.acquire(80_000, later));
    metrics.release(80_000, later);
    metrics.sweep(later + METRIC_IDLE_TTL);
    assert_eq!(metrics.tenants[&80_000].active_requests, 1);
    metrics.release(80_000, later + METRIC_IDLE_TTL);
    metrics.sweep(later + METRIC_IDLE_TTL * 2 - Duration::from_secs(1));
    assert!(metrics.tenants.contains_key(&80_000));
    let expired = later + METRIC_IDLE_TTL * 2 + METRIC_SWEEP_INTERVAL;
    assert!(metrics.acquire(80_128, expired));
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
    assert!(metrics.acquire(keyspace, now));
    for event in [
        "offered",
        "granted",
        "completed",
        "refunded",
        "retained",
        "legacy_reserved",
        "legacy_refunded",
        "undetermined",
        "unknown",
    ] {
        BYTES.with_label_values(&[event, &label]).inc_by(123);
    }
    for path in ["legacy", "limited", "bypass"] {
        WAIT.with_label_values(&[path, &label]).observe(0.1);
    }
    for outcome in ["granted", "deadline", "full", "cancelled"] {
        ACQUIRE_DURATION
            .with_label_values(&[outcome, &label])
            .observe(0.1);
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
    metrics.release(keyspace, now);
    metrics.sweep(now + METRIC_IDLE_TTL);
    assert!(families().iter().all(|f| count(f) == 0));
    assert_eq!(metrics.label(keyspace), "other");
    assert!(metrics.acquire(keyspace, now + METRIC_IDLE_TTL));
    assert_eq!(BYTES.with_label_values(&["offered", &label]).get(), 0);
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
    for (index, mode) in ["legacy", "observe", "enforce"].iter().enumerate() {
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
            assert_eq!(metrics.tenants[&keyspace].active_requests, 1);
        }
        drop(request);
        assert_eq!(
            controller.metrics.lock().tenants[&keyspace].active_requests,
            0
        );
        let mut permit = controller
            .acquire(keyspace, 32, Instant::now(), deadline())
            .await
            .unwrap();
        assert_eq!(
            controller.metrics.lock().tenants[&keyspace].active_requests,
            1
        );
        permit.mark_submitted();
        permit.finish(WriteOutcome::Succeeded);
        permit.finish(WriteOutcome::Succeeded);
        assert_eq!(
            controller.metrics.lock().tenants[&keyspace].active_requests,
            0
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
        assert_eq!(metrics.tenants[&keyspace].active_requests, 0);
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
    assert_eq!(controller.metrics.lock().label(83_128), "other");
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
            .all(|t| t.active_requests == 0)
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
    assert_eq!(metrics.tenants[&84_000].active_requests, 1);
    drop(metrics);
    assert!(!controller.state.lock().policy.drained());
}

#[tokio::test]
async fn test_idle_tick_reclaims_metrics_in_all_modes() {
    for (index, mode) in ["legacy", "observe", "enforce"].iter().enumerate() {
        let controller = new_controller(mode, 0);
        let keyspace = 85_000 + index as u32;
        drop(
            controller
                .acquire(keyspace, 32, Instant::now(), deadline())
                .await
                .unwrap(),
        );
        {
            let mut metrics = controller.metrics.lock();
            metrics.tenants.get_mut(&keyspace).unwrap().last_activity =
                Instant::now() - METRIC_IDLE_TTL;
            metrics.last_sweep = Instant::now() - METRIC_SWEEP_INTERVAL;
        }
        controller.tick();
        assert!(controller.metrics.lock().tenants.is_empty());
    }
}
