// Copyright 2026 PingCAP, Inc.

use futures::poll;
use kvengine::limiter::{LimiterOptions, RegionLimiter};

use super::{
    super::{FlowControlHelper, FlowController},
    *,
};

fn new_controller(mode: &str, usage: u64) -> Arc<TenantStoreLimiter> {
    let store = Arc::new(StoreLimiter::new(limiter_options()));
    store.update_usage(&kvengine::ShardTag::default(), usage, || None);
    TenantStoreLimiter::new(store, mode, Duration::from_millis(20), 1 << 20, &[])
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
    let controller = TenantStoreLimiter::new(
        store,
        "enforce",
        Duration::from_millis(5),
        1 << 20,
        &[keyspace],
    );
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
        .update_config(None, Some(Duration::from_millis(5)), None, None, None, None)
        .unwrap();
    assert!(poll!(work.as_mut()).is_ready());
    assert!(poll!(changed.as_mut()).is_pending());
    assert_eq!(controller.burst_window(), Duration::from_millis(5));
    assert!(controller.state.lock().policy.drained());

    let work = controller.work.notified();
    futures::pin_mut!(work);
    assert!(poll!(work.as_mut()).is_pending());
    controller
        .update_config(None, Some(Duration::from_millis(5)), None, None, None, None)
        .unwrap();
    assert!(poll!(work.as_mut()).is_pending());
    controller
        .update_config(
            Some("invalid"),
            Some(Duration::from_millis(20)),
            None,
            None,
            None,
            None,
        )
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
            .update_config(Some("enforce"), Some(burst), None, None, None, None)
            .unwrap_err();
        assert_eq!(controller.mode(), "legacy");
        assert_eq!(controller.burst_window(), Duration::from_millis(20));
    }
    controller
        .update_config(
            Some("enforce"),
            Some(Duration::from_millis(5)),
            None,
            None,
            None,
            None,
        )
        .unwrap();
    let state = controller.state.lock();
    assert_eq!(state.desired, Mode::Enforce);
    assert!(!state.managed);
    assert_eq!(state.policy.burst_window(), Duration::from_millis(5));
    assert_eq!(state.policy.snapshot().balance, 0.0);
    assert_eq!(state.legacy_active, 0);
}

#[test]
fn test_backend_target_batch_validation_keeps_mode_burst_and_receipts_atomic() {
    let controller = new_controller("legacy", 0);
    for target in [
        Duration::ZERO,
        Duration::from_micros(999),
        Duration::from_secs(2),
    ] {
        controller
            .update_config(
                Some("enforce"),
                Some(Duration::from_millis(1)),
                Some(target),
                Some(false),
                None,
                None,
            )
            .unwrap_err();
        assert_eq!(controller.mode(), "legacy");
        assert_eq!(controller.burst_window(), Duration::from_millis(20));
        assert_eq!(
            controller.backend_ready_target(),
            backend_ready::DEFAULT_TARGET
        );
    }
    controller
        .update_config(
            Some("invalid"),
            Some(Duration::from_millis(1)),
            Some(Duration::from_millis(10)),
            Some(false),
            None,
            None,
        )
        .unwrap_err();
    assert_eq!(
        controller.backend_ready_target(),
        backend_ready::DEFAULT_TARGET
    );
    controller
        .update_config(
            Some("enforce"),
            Some(Duration::ZERO),
            Some(Duration::from_millis(10)),
            Some(false),
            None,
            None,
        )
        .unwrap_err();
    assert_eq!(
        controller.backend_ready_target(),
        backend_ready::DEFAULT_TARGET
    );
    assert_eq!(controller.mode(), "legacy");
    assert!(controller.wal_rate_control_enabled());
    assert!(controller.state.lock().policy.drained());
}

#[tokio::test]
async fn test_backend_target_and_mode_updates_do_not_move_byte_owners() {
    let controller = new_controller("legacy", 0);
    let mut legacy = controller
        .acquire(1, 64, Instant::now(), deadline())
        .await
        .unwrap();
    legacy.mark_submitted();
    let probe = controller.backend_ready_probe(64);
    controller
        .update_config(
            Some("enforce"),
            Some(Duration::from_millis(5)),
            Some(Duration::from_millis(10)),
            Some(false),
            None,
            None,
        )
        .unwrap();
    assert!(!controller.wal_rate_control_enabled());
    assert_eq!(controller.store.total_bytes_consumed(0), 64);
    assert_eq!(controller.state.lock().legacy_active, 1);
    assert_eq!(
        controller.backend_observer.snapshot(Instant::now()).pending,
        1
    );
    probe.finish(true, Instant::now());
    assert_eq!(controller.state.lock().legacy_active, 1);
    legacy.finish(true);
    legacy.finish(true);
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
            Some(Duration::from_millis(2)),
            Some(true),
            None,
            None,
        )
        .unwrap();
    assert!(controller.wal_rate_control_enabled());
    let after = controller.state.lock().policy.snapshot();
    assert_eq!(before.inflight_bytes, after.inflight_bytes);
    assert_eq!(before.inflight_requests, after.inflight_requests);
    assert_eq!(before.balance, after.balance);
    assert_eq!(controller.store.total_bytes_consumed(0), 64);
    assert!(controller.state.lock().managed);
    managed.finish(false);
    managed.finish(false);
    controller.tick();
    assert!(!controller.state.lock().managed);
    assert!(controller.state.lock().policy.drained());
    assert_eq!(controller.store.total_bytes_consumed(0), 64);
}

#[test]
fn test_backend_callbacks_do_not_lock_policy_or_change_byte_ledger() {
    let controller = new_controller("enforce", 0);
    let probe = controller.backend_ready_probe(64);
    let state = controller.state.lock();
    let before = state.policy.snapshot();
    // Finishing while the policy mutex is held would deadlock if callback
    // observation took the policy lock or tried to drive grants.
    probe.finish(true, Instant::now());
    let after = state.policy.snapshot();
    assert_eq!(before.balance, after.balance);
    assert_eq!(before.inflight_bytes, after.inflight_bytes);
    assert_eq!(before.backend_cuts, after.backend_cuts);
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
        .update_config(None, Some(Duration::from_millis(5)), None, None, None, None)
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

#[tokio::test]
async fn test_wal_toggle_notifies_once_without_waking_handoff_or_recharging_legacy() {
    let controller = new_controller("legacy", 0);
    let mut receipt = controller
        .acquire(1, 64, Instant::now(), deadline())
        .await
        .unwrap();
    receipt.mark_submitted();
    for enabled in [false, true, false] {
        let work = controller.work.notified();
        let changed = controller.changed.notified();
        futures::pin_mut!(work, changed);
        assert!(poll!(work.as_mut()).is_pending());
        assert!(poll!(changed.as_mut()).is_pending());
        controller
            .update_config(None, None, None, Some(enabled), None, None)
            .unwrap();
        assert!(poll!(work.as_mut()).is_ready());
        assert!(poll!(changed.as_mut()).is_pending());
        assert_eq!(controller.wal_rate_control_enabled(), enabled);
        assert_eq!(controller.state.lock().legacy_active, 1);
        assert_eq!(controller.state.lock().policy.snapshot().balance, 0.0);
        assert_eq!(controller.store.total_bytes_consumed(0), 64);
        let work = controller.work.notified();
        futures::pin_mut!(work);
        assert!(poll!(work.as_mut()).is_pending());
        controller
            .update_config(None, None, None, Some(enabled), None, None)
            .unwrap();
        assert!(poll!(work.as_mut()).is_pending());
    }
    receipt.finish(true);
    receipt.finish(true);
    assert_eq!(controller.state.lock().legacy_active, 0);
    assert_eq!(controller.store.total_bytes_consumed(0), 64);
}

#[test]
fn test_wal_toggle_keeps_selected_receipt_and_live_backend_probe() {
    let controller = new_controller("enforce", 0);
    let now = Instant::now();
    let probe = controller.backend_ready_probe(64);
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
        id
    };
    for enabled in [false, true, false] {
        controller
            .update_config(None, None, None, Some(enabled), None, None)
            .unwrap();
        let state = controller.state.lock();
        assert_eq!(state.waiting[&id].grant.as_ref().unwrap().bytes, 64);
        assert_eq!(state.policy.snapshot().inflight_bytes, 64);
        assert_eq!(state.policy.snapshot().balance, 0.0);
        assert_eq!(
            controller.backend_observer.snapshot(Instant::now()).pending,
            1
        );
    }
    // A probe from before the toggle remains owned, but cannot supply fresh
    // successful evidence for a recovery decision under the new gate.
    probe.finish(true, Instant::now());
    let observation = controller
        .backend_observer
        .snapshot(Instant::now() + Duration::from_secs(1));
    assert_eq!(observation.pending, 0);
    assert_eq!(observation.successes, 0);
    controller.cancel(id);
    controller.cancel(id);
    assert!(controller.state.lock().policy.drained());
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
    assert!(snapshot.wal_rate_limit.is_infinite());

    let unsupported = other.state.lock().policy.snapshot();
    assert!(!unsupported.wal_source_available);
    assert_eq!(unsupported.wal_ring_len, 0);
    assert_eq!(unsupported.wal_reuse_headroom, 0);
    assert!(unsupported.wal_rate_limit.is_infinite());

    // A retained controller must not keep the engine's directory lock alive.
    drop(engine);
    let mut config = rfengine::RfEngineConfig::default();
    config.disable_compaction = true;
    let reopened = rfengine::RfEngine::open(directory.path(), &config, None, None).unwrap();
    assert_eq!(reopened.wal_pressure_snapshot().current_epoch_id, 1);
}

#[tokio::test]
async fn test_wal_shadow_budget_preserves_legacy_rate_and_receipt_owner() {
    let (_directory, engine) = new_wal_engine();
    let controller = new_controller("observe", 0);
    controller
        .bind_wal_pressure_source(engine.wal_pressure_observer())
        .unwrap();
    let mut legacy = controller
        .acquire(1, 4096, Instant::now(), deadline())
        .await
        .unwrap();
    legacy.mark_submitted();

    // Publish an actual rotation while compaction remains behind. The shadow
    // policy learns from the legacy grant but cannot change its bucket.
    let mut entry = raft::eraftpb::Entry::default();
    entry.set_index(1);
    entry.set_term(1);
    entry.set_data(vec![0; 20 << 10].into());
    let mut batch = rfengine::WriteBatch::new();
    batch.append_raft_log(1, 1, 1, &entry);
    engine.write(batch).unwrap();
    assert_eq!(engine.wal_pressure_snapshot().reuse_headroom(), 2);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            controller.tick();
            if controller
                .state
                .lock()
                .policy
                .snapshot()
                .wal_rate_limit
                .is_finite()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("WAL shadow budget did not observe compaction pressure");
    {
        let state = controller.state.lock();
        let snapshot = state.policy.snapshot();
        assert!(snapshot.wal_source_available);
        assert!(snapshot.wal_rate_limit.is_finite());
        assert!(snapshot.wal_rate_limit > 10.0);
        assert_eq!(snapshot.wal_cuts, 1);
        assert_eq!(snapshot.inflight_bytes, 0);
        assert_eq!(snapshot.balance, 0.0);
        assert_eq!(state.legacy_active, 1);
        assert!(!state.managed);
    }
    assert_eq!(controller.store.speed_limit(), f64::INFINITY);
    assert_eq!(controller.store.total_bytes_consumed(0), 4096);

    controller.set_mode("enforce").unwrap();
    let mut victim = Box::pin(controller.acquire(2, 1, Instant::now(), deadline()));
    assert!(poll!(victim.as_mut()).is_pending());
    assert_eq!(controller.state.lock().legacy_active, 1);
    legacy.finish(true);
    controller.tick();
    let mut victim = victim.await.unwrap();
    assert!(matches!(&victim.owner, Some(Owner::Managed(_))));
    assert_eq!(controller.state.lock().policy.snapshot().inflight_bytes, 1);
    assert_eq!(controller.store.total_bytes_consumed(0), 4096);
    victim.mark_submitted();
    victim.finish(true);
    victim.finish(true);

    controller.set_mode("legacy").unwrap();
    controller.tick();
    let next = controller
        .acquire(2, 8, Instant::now(), deadline())
        .await
        .unwrap();
    assert!(matches!(&next.owner, Some(Owner::Legacy)));
    assert_eq!(controller.store.total_bytes_consumed(0), 4104);
    drop(next);
    assert_eq!(controller.store.total_bytes_consumed(0), 4096);
    assert_eq!(controller.store.speed_limit(), f64::INFINITY);
    assert!(controller.state.lock().policy.drained());
}

#[tokio::test]
async fn test_disabled_scheduler_byte_limit_keeps_handoff_queue_bounded() {
    let store = Arc::new(StoreLimiter::new(limiter_options()));
    store.update_usage(&kvengine::ShardTag::default(), 0, || None);
    let controller = TenantStoreLimiter::new(store, "legacy", Duration::from_millis(20), 0, &[]);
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
    old.finish(false);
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
    old.finish(true);
    controller.tick();
    let mut new = request.await.unwrap();
    assert!(new.did_wait());
    assert_eq!(controller.store.total_bytes_consumed(0), 64);
    assert_eq!(controller.state.lock().policy.snapshot().inflight_bytes, 32);
    new.finish(true);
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
    permit.finish(false);
}

#[tokio::test]
async fn test_enforce_to_legacy_repay_large_request_debt_before_handoff() {
    let controller = new_controller("enforce", 200);
    let mut large = controller
        .acquire(1, 1000, Instant::now(), deadline())
        .await
        .unwrap();
    large.mark_submitted();
    large.finish(true);
    controller
        .update_config(
            Some("legacy"),
            Some(Duration::from_millis(5)),
            None,
            None,
            None,
            None,
        )
        .unwrap();
    let mut next = Box::pin(controller.acquire(2, 1, Instant::now(), deadline()));
    assert!(poll!(next.as_mut()).is_pending());
    {
        let state = controller.state.lock();
        assert!(state.managed);
        assert_eq!(state.legacy_active, 0);
        assert!(state.policy.snapshot().balance < -900.0);
    }
    assert_eq!(controller.store.total_bytes_consumed(0), 0);

    // Advance only the deterministic policy clock to repay debt. New legacy
    // requests must remain stopped until the runtime observes the drained ledger.
    let future = Instant::now() + Duration::from_secs(200);
    let pressure = controller.pressure();
    {
        let mut state = controller.state.lock();
        assert!(state.policy.tick(future, pressure, false).is_empty());
        assert!(state.policy.drained());
        assert!(state.managed);
    }
    controller.store.set_speed_limit(0, f64::INFINITY);
    controller.tick();
    let mut permit = next.await.unwrap();
    assert_eq!(controller.store.total_bytes_consumed(0), 1);
    assert!(!controller.state.lock().managed);
    permit.finish(false);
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
        .update_config(
            Some("enforce"),
            Some(Duration::from_millis(5)),
            None,
            None,
            None,
            None,
        )
        .unwrap();
    let mut waiting = Box::pin(controller.acquire(2, 32, Instant::now(), deadline()));
    assert!(poll!(waiting.as_mut()).is_pending());
    controller
        .update_config(
            Some("observe"),
            Some(Duration::from_millis(20)),
            None,
            None,
            None,
            None,
        )
        .unwrap();
    let mut second = waiting.await.unwrap();
    assert_eq!(controller.store.total_bytes_consumed(0), 96);
    assert_eq!(controller.state.lock().legacy_active, 2);
    first.finish(true);
    second.finish(true);

    controller.set_mode("enforce").unwrap();
    controller.tick();
    let mut third = controller
        .acquire(3, 16, Instant::now(), deadline())
        .await
        .unwrap();
    controller
        .update_config(None, Some(Duration::from_millis(5)), None, None, None, None)
        .unwrap();
    assert_eq!(controller.store.total_bytes_consumed(0), 96);
    assert_eq!(controller.state.lock().policy.snapshot().inflight_bytes, 16);
    third.finish(false);
    third.finish(false);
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
    first.finish(true);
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
    first.finish(true);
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
            .update_config(
                None,
                Some(Duration::from_millis(5)),
                None,
                Some(false),
                None,
                None,
            )
            .unwrap();
        permit.mark_submitted();
        drop(permit);
        controller
            .update_config(
                None,
                Some(Duration::from_millis(20)),
                None,
                Some(true),
                None,
                None,
            )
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
    flow.finish(true);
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
    flow.finish(false);
    assert!(!flow.region_charged);
    assert_eq!(controller.state.lock().policy.snapshot().inflight_bytes, 0);
    assert!(controller.state.lock().policy.snapshot().balance < -60.0);
    assert_eq!(controller.store.total_bytes_consumed(0), 0);
    assert!(flow.store_permit.as_ref().unwrap().owner.is_none());
    flow.finish(false);
    drop(flow);
}
