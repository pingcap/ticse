// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

mod client;
mod config;
pub mod deadlock;
mod metrics;
pub mod waiter_manager;

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    thread::JoinHandle,
};

use kvproto::{deadlock::WaitForEntry, metapb::RegionEpoch};
use pd_client::PdClient;
use raftstore::coprocessor::CoprocessorHost;
use security::SecurityManager;
use tikv_util::worker::FutureWorker;
use txn_types::TimeStamp;

pub use self::{
    config::{Config, LockManagerConfigManager},
    deadlock::{Scheduler as DetectorScheduler, Service as DeadlockService},
    waiter_manager::Scheduler as WaiterMgrScheduler,
};
use self::{
    deadlock::Detector,
    waiter_manager::{Waiter, WaiterManager},
};
use crate::{
    server::{
        Error, Result, lock_manager::deadlock::RoleChangeNotifier, resolve::StoreAddrResolver,
    },
    storage::{
        DynamicConfigs as StorageDynamicConfigs,
        lock_manager::{
            CancellationCallback, DiagnosticContext, KeyLockWaitInfo,
            LockManager as LockManagerTrait, LockWaitToken, UpdateWaitForEvent, WaitTimeout,
        },
    },
};

/// `LockManager` has two components working in two threads:
///   * One is the `WaiterManager` which manages transactions waiting for locks.
///   * The other one is the `Detector` which detects deadlocks between
///     transactions.
pub struct LockManager {
    waiter_mgr_worker: Option<FutureWorker<waiter_manager::Task>>,
    detector_worker: Option<FutureWorker<deadlock::Task>>,

    waiter_mgr_scheduler: WaiterMgrScheduler,
    detector_scheduler: DetectorScheduler,

    waiter_count: Arc<AtomicUsize>,

    token_allocator: Arc<AtomicU64>,

    pipelined: Arc<AtomicBool>,

    in_memory: Arc<AtomicBool>,

    wake_up_delay_duration_ms: Arc<AtomicU64>,
    in_memory_peer_size_limit: Arc<AtomicU64>,
    in_memory_instance_size_limit: Arc<AtomicU64>,
}

impl Clone for LockManager {
    fn clone(&self) -> Self {
        Self {
            waiter_mgr_worker: None,
            detector_worker: None,
            waiter_mgr_scheduler: self.waiter_mgr_scheduler.clone(),
            detector_scheduler: self.detector_scheduler.clone(),
            waiter_count: self.waiter_count.clone(),
            token_allocator: self.token_allocator.clone(),
            pipelined: self.pipelined.clone(),
            in_memory: self.in_memory.clone(),
            wake_up_delay_duration_ms: self.wake_up_delay_duration_ms.clone(),
            in_memory_peer_size_limit: self.in_memory_peer_size_limit.clone(),
            in_memory_instance_size_limit: self.in_memory_instance_size_limit.clone(),
        }
    }
}

impl LockManager {
    pub fn new(cfg: &Config) -> Self {
        let waiter_mgr_worker = FutureWorker::new("waiter-manager");
        let detector_worker = FutureWorker::new("deadlock-detector");

        Self {
            waiter_mgr_scheduler: WaiterMgrScheduler::new(waiter_mgr_worker.scheduler()),
            waiter_mgr_worker: Some(waiter_mgr_worker),
            detector_scheduler: DetectorScheduler::new(detector_worker.scheduler()),
            detector_worker: Some(detector_worker),
            waiter_count: Arc::new(AtomicUsize::new(0)),
            token_allocator: Arc::new(AtomicU64::new(0)),
            pipelined: Arc::new(AtomicBool::new(cfg.pipelined)),
            in_memory: Arc::new(AtomicBool::new(cfg.in_memory)),
            wake_up_delay_duration_ms: Arc::new(AtomicU64::new(
                cfg.wake_up_delay_duration.as_millis(),
            )),
            in_memory_peer_size_limit: Arc::new(AtomicU64::new(cfg.in_memory_peer_size_limit.0)),
            in_memory_instance_size_limit: Arc::new(AtomicU64::new(
                cfg.in_memory_instance_size_limit.0,
            )),
        }
    }

    /// Starts `WaiterManager` and `Detector`.
    pub fn start<S>(
        &mut self,
        store_id: u64,
        pd_client: Arc<dyn PdClient>,
        resolver: S,
        security_mgr: Arc<SecurityManager>,
        cfg: &Config,
    ) -> Result<()>
    where
        S: StoreAddrResolver + 'static,
    {
        self.start_waiter_manager(cfg)?;
        self.start_deadlock_detector(store_id, pd_client, resolver, security_mgr, cfg)?;
        Ok(())
    }

    /// Stops `WaiterManager` and `Detector`.
    pub fn stop(&mut self) {
        self.stop_waiter_manager();
        self.stop_deadlock_detector();
    }

    fn start_waiter_manager(&mut self, cfg: &Config) -> Result<()> {
        let waiter_mgr_runner = WaiterManager::new(
            Arc::clone(&self.waiter_count),
            self.detector_scheduler.clone(),
            cfg,
        );
        self.waiter_mgr_worker
            .as_mut()
            .expect("worker should be some")
            .start(waiter_mgr_runner)?;
        Ok(())
    }

    fn stop_waiter_manager(&mut self) {
        if let Some(Err(e)) = self
            .waiter_mgr_worker
            .take()
            .and_then(|mut w| w.stop())
            .map(JoinHandle::join)
        {
            info!(
                "ignore failure when stopping waiter manager worker";
                "err" => ?e
            );
        }
    }

    fn start_deadlock_detector<S>(
        &mut self,
        store_id: u64,
        pd_client: Arc<dyn PdClient>,
        resolver: S,
        security_mgr: Arc<SecurityManager>,
        cfg: &Config,
    ) -> Result<()>
    where
        S: StoreAddrResolver + 'static,
    {
        let detector_runner = Detector::new(
            store_id,
            pd_client,
            resolver,
            security_mgr,
            self.waiter_mgr_scheduler.clone(),
            cfg,
        );
        self.detector_worker
            .as_mut()
            .expect("worker should be some")
            .start(detector_runner)?;
        Ok(())
    }

    fn stop_deadlock_detector(&mut self) {
        if let Some(Err(e)) = self
            .detector_worker
            .take()
            .and_then(|mut w| w.stop())
            .map(JoinHandle::join)
        {
            info!(
                "ignore failure when stopping deadlock detector worker";
                "err" => ?e
            );
        }
    }

    /// Creates a `RoleChangeNotifier` of the deadlock detector worker and
    /// registers it to the `CoprocessorHost` to observe the role change
    /// events of the leader region.
    pub fn register_detector_role_change_observer(&self, host: &mut CoprocessorHost) {
        let role_change_notifier = RoleChangeNotifier::new(self.detector_scheduler.clone());
        role_change_notifier.register(host);
    }

    /// Creates a `DeadlockService` to handle deadlock detect requests from
    /// other nodes.
    pub fn deadlock_service(&self) -> DeadlockService {
        DeadlockService::new(
            self.waiter_mgr_scheduler.clone(),
            self.detector_scheduler.clone(),
        )
    }

    pub fn config_manager(&self) -> LockManagerConfigManager {
        LockManagerConfigManager::new(
            self.waiter_mgr_scheduler.clone(),
            self.detector_scheduler.clone(),
            self.pipelined.clone(),
            self.in_memory.clone(),
            self.wake_up_delay_duration_ms.clone(),
            self.in_memory_peer_size_limit.clone(),
            self.in_memory_instance_size_limit.clone(),
        )
    }

    pub fn get_storage_dynamic_configs(&self) -> StorageDynamicConfigs {
        StorageDynamicConfigs {
            pipelined_pessimistic_lock: self.pipelined.clone(),
            in_memory_pessimistic_lock: self.in_memory.clone(),
            wake_up_delay_duration_ms: self.wake_up_delay_duration_ms.clone(),
            in_memory_peer_size_limit: self.in_memory_peer_size_limit.clone(),
            in_memory_instance_size_limit: self.in_memory_instance_size_limit.clone(),
        }
    }
}

impl LockManagerTrait for LockManager {
    fn allocate_token(&self) -> LockWaitToken {
        LockWaitToken(Some(self.token_allocator.fetch_add(1, Ordering::Relaxed)))
    }

    fn wait_for(
        &self,
        token: LockWaitToken,
        region_id: u64,
        region_epoch: RegionEpoch,
        term: u64,
        start_ts: TimeStamp,
        wait_info: KeyLockWaitInfo,
        is_first_lock: bool,
        is_lock_upgrade: bool,
        timeout: Option<WaitTimeout>,
        cancel_callback: CancellationCallback,
        diag_ctx: DiagnosticContext,
    ) {
        let timeout = match timeout {
            Some(t) => t,
            None => {
                Waiter::cancel_no_timeout(wait_info, cancel_callback);
                return;
            }
        };

        // Increase `waiter_count` here to prevent there is an on-the-fly WaitFor msg
        // but the waiter_mgr haven't processed it, subsequent WakeUp msgs may be lost.
        self.waiter_count.fetch_add(1, Ordering::SeqCst);

        // Complete maintenance of an upgrade waiter's dynamic shared-holder graph is
        // outside the version-1 scope. Keep it in the waiter manager for progress and
        // diagnostics, but omit detector registration to avoid self and stale edges.
        let should_detect_deadlock = !is_first_lock && !is_lock_upgrade;

        self.waiter_mgr_scheduler.wait_for(
            token,
            region_id,
            region_epoch,
            term,
            start_ts,
            wait_info.clone(),
            should_detect_deadlock,
            timeout,
            cancel_callback,
            diag_ctx.clone(),
        );

        if should_detect_deadlock {
            self.detector_scheduler
                .detect(start_ts, wait_info, diag_ctx);
        }
    }

    fn update_wait_for(&self, updated_items: Vec<UpdateWaitForEvent>) {
        self.waiter_mgr_scheduler.update_wait_for(updated_items);
    }

    fn remove_lock_wait(&self, token: LockWaitToken) {
        if self.has_waiter() {
            self.waiter_mgr_scheduler.remove_lock_wait(token);
        }
    }

    fn has_waiter(&self) -> bool {
        self.waiter_count.load(Ordering::SeqCst) > 0
    }

    fn dump_wait_for_entries(
        &self,
        filter: Option<Box<dyn Fn(&WaitForEntry) -> bool + Send>>,
        cb: waiter_manager::Callback,
    ) {
        self.waiter_mgr_scheduler.dump_wait_table(filter, cb);
    }
}

#[cfg(test)]
mod tests {
    use std::{thread, time::Duration};

    use futures::executor::block_on;
    use kvproto::metapb::{Peer, Region};
    use raft::StateRole;
    use raftstore::coprocessor::RegionChangeEvent;
    use security::SecurityConfig;
    use tikv_util::config::ReadableDuration;
    use tracker::{INVALID_TRACKER_TOKEN, TrackerToken};
    use txn_types::Key;

    use self::{deadlock::tests::*, metrics::*, waiter_manager::tests::*};
    use super::*;
    use crate::storage::lock_manager::LockDigest;

    #[test]
    fn test_reload_requires_restart_only_for_queued_wait_for_lock_timeout() {
        use crate::config::{ConfigController, Module, ReloadError, TikvConfig};

        let (mut current, _dir) = TikvConfig::with_tmp().unwrap();
        current.validate().unwrap();
        std::fs::write(&current.cfg_path, "published = 'bytes'").unwrap();
        // The waiter manager and deadlock detector are not started, so a
        // queued timeout stays queued.
        let lock_mgr = LockManager::new(&current.pessimistic_txn);
        let wake_up_delay_ms = lock_mgr.wake_up_delay_duration_ms.clone();
        let cfg_controller = ConfigController::new(current.clone());
        cfg_controller.register(Module::PessimisticTxn, Box::new(lock_mgr.config_manager()));
        let reload =
            |candidate: &TikvConfig| cfg_controller.lock_updates().reload(candidate, vec![]);
        assert_eq!(reload(&current), Ok(vec![]));

        // The timeout is only queued, so it requires a restart, also when a
        // synchronous field changes with it.
        let mut candidate = current.clone();
        candidate.pessimistic_txn.wait_for_lock_timeout = ReadableDuration::secs(2);
        let timeout = || {
            Err(ReloadError::RestartRequired(vec![
                "pessimistic-txn.wait-for-lock-timeout".to_owned(),
            ]))
        };
        assert_eq!(reload(&candidate), timeout());
        candidate.pessimistic_txn.wake_up_delay_duration = ReadableDuration::millis(37);
        assert_eq!(reload(&candidate), timeout());
        assert_eq!(wake_up_delay_ms.load(Ordering::Relaxed), 20);
        assert_eq!(cfg_controller.get_current(), current);
        assert_eq!(
            std::fs::read_to_string(&current.cfg_path).unwrap(),
            "published = 'bytes'"
        );

        // A synchronous field alone applies at once.
        let mut candidate = current.clone();
        candidate.pessimistic_txn.wake_up_delay_duration = ReadableDuration::millis(37);
        assert_eq!(
            reload(&candidate),
            Ok(vec!["pessimistic-txn.wake-up-delay-duration".to_owned()])
        );
        assert_eq!(wake_up_delay_ms.load(Ordering::Relaxed), 37);

        // `POST /config` still applies and persists both fields. Only the
        // queued timeout keeps a later reload from reporting the same values
        // as applied.
        cfg_controller
            .update_config("pessimistic-txn.wake-up-delay-duration", "41ms")
            .unwrap();
        assert_eq!(wake_up_delay_ms.load(Ordering::Relaxed), 41);
        candidate.pessimistic_txn.wake_up_delay_duration = ReadableDuration::millis(41);
        assert_eq!(reload(&candidate), Ok(vec![]));
        cfg_controller
            .update_config("pessimistic-txn.wait-for-lock-timeout", "2s")
            .unwrap();
        candidate.pessimistic_txn.wait_for_lock_timeout = ReadableDuration::secs(2);
        assert_eq!(cfg_controller.get_current(), candidate);
        assert!(
            std::fs::read_to_string(&current.cfg_path)
                .unwrap()
                .contains("wait-for-lock-timeout")
        );
        assert_eq!(reload(&candidate), Err(ReloadError::RuntimeStateUncertain));
    }

    fn start_lock_manager() -> LockManager {
        let mut coprocessor_host = CoprocessorHost::default();

        let cfg = Config {
            wait_for_lock_timeout: ReadableDuration::millis(3000),
            wake_up_delay_duration: ReadableDuration::millis(100),
            pipelined: false,
            in_memory: false,
            in_memory_peer_size_limit: tikv_util::config::ReadableSize::kb(512),
            in_memory_instance_size_limit: tikv_util::config::ReadableSize::mb(100),
        };
        let mut lock_mgr = LockManager::new(&cfg);

        lock_mgr.register_detector_role_change_observer(&mut coprocessor_host);
        lock_mgr
            .start(
                1,
                Arc::new(MockPdClient {}),
                MockResolver {},
                Arc::new(SecurityManager::new(&SecurityConfig::default()).unwrap()),
                &cfg,
            )
            .unwrap();

        // Make sure the deadlock detector is the leader.
        let mut leader_region = Region::default();
        leader_region.set_start_key(b"".to_vec());
        leader_region.set_end_key(b"foo".to_vec());
        leader_region.set_peers(vec![Peer::default()].into());
        coprocessor_host.on_region_changed(
            &leader_region,
            RegionChangeEvent::Create,
            StateRole::Leader,
        );
        thread::sleep(Duration::from_millis(100));

        lock_mgr
    }

    fn diag_ctx(key: &[u8], resource_group_tag: &[u8], tracker: TrackerToken) -> DiagnosticContext {
        DiagnosticContext {
            key: key.to_owned(),
            resource_group_tag: resource_group_tag.to_owned(),
            tracker,
        }
    }

    fn wait_for_detector(lock_mgr: &LockManager) {
        let (tx, rx) = std::sync::mpsc::channel();
        lock_mgr
            .detector_scheduler
            .validate(Box::new(move |_| tx.send(()).unwrap()));
        rx.recv_timeout(Duration::from_secs(1)).unwrap();
    }

    fn wait_for_waiter_manager(lock_mgr: &LockManager) {
        let (tx, rx) = std::sync::mpsc::channel();
        lock_mgr
            .waiter_mgr_scheduler
            .validate(Box::new(move |_| tx.send(()).unwrap()));
        rx.recv_timeout(Duration::from_secs(1)).unwrap();
    }

    fn new_shared_test_waiter(waiter_ts: TimeStamp, holder_tss: &[u64], key: &[u8]) -> WaiterCtx {
        let (mut waiter, mut wrapper, future) =
            new_test_waiter_with_key(waiter_ts, TimeStamp::zero(), key);
        wrapper.set_lock_type(kvproto::kvrpcpb::Op::SharedLock);
        wrapper.set_shared_lock_infos(
            holder_tss
                .iter()
                .map(|holder_ts| {
                    let mut holder = kvproto::kvrpcpb::LockInfo::default();
                    holder.set_key(key.to_vec());
                    holder.set_primary_lock(key.to_vec());
                    holder.set_lock_version(*holder_ts);
                    holder.set_lock_type(kvproto::kvrpcpb::Op::PessimisticLock);
                    holder
                })
                .collect::<Vec<_>>()
                .into(),
        );
        waiter.wait_info.lock_info = wrapper.clone();
        (waiter, wrapper, future)
    }

    fn assert_wait_edge_forms_cycle(
        lock_mgr: &LockManager,
        waiter_ts: TimeStamp,
        holder_ts: TimeStamp,
        edge_key: &[u8],
    ) {
        let reverse_key = b"reverse-edge";
        let (reverse_waiter, reverse_lock_info, mut reverse_future) =
            new_test_waiter_with_key(holder_ts, waiter_ts, reverse_key);
        lock_mgr.wait_for(
            lock_mgr.allocate_token(),
            1,
            RegionEpoch::default(),
            1,
            reverse_waiter.start_ts,
            reverse_waiter.wait_info,
            false,
            false,
            Some(WaitTimeout::Default),
            reverse_waiter.cancel_callback,
            diag_ctx(reverse_key, b"", INVALID_TRACKER_TOKEN),
        );
        wait_for_detector(lock_mgr);
        wait_for_waiter_manager(lock_mgr);

        let error = reverse_future
            .try_recv()
            .unwrap()
            .expect("the reused wait edge should complete the cycle");
        expect_deadlock(
            error,
            holder_ts,
            reverse_lock_info,
            Key::from_raw(edge_key).gen_hash(),
            &[
                (
                    waiter_ts.into_inner(),
                    holder_ts.into_inner(),
                    edge_key,
                    b"",
                ),
                (
                    holder_ts.into_inner(),
                    waiter_ts.into_inner(),
                    reverse_key,
                    b"",
                ),
            ],
        );
    }

    #[test]
    fn test_single_lock_manager() {
        let lock_mgr = start_lock_manager();

        // Timeout
        assert!(!lock_mgr.has_waiter());
        let (waiter, lock_info, f) = new_test_waiter(10.into(), 20.into(), 20);
        lock_mgr.wait_for(
            lock_mgr.allocate_token(),
            1,
            RegionEpoch::default(),
            1,
            waiter.start_ts,
            waiter.wait_info,
            true,
            false,
            Some(WaitTimeout::Default),
            waiter.cancel_callback,
            DiagnosticContext::default(),
        );
        assert!(lock_mgr.has_waiter());
        assert_elapsed(
            || expect_key_is_locked(block_on(f).unwrap(), lock_info),
            2500,
            3500,
        );
        assert!(!lock_mgr.has_waiter());

        // Removal
        let (waiter_ts, lock) = (
            10.into(),
            LockDigest {
                ts: 20.into(),
                hash: 20,
            },
        );
        let (waiter, _lock_info, f) = new_test_waiter(waiter_ts, lock.ts, lock.hash);
        let token = lock_mgr.allocate_token();
        lock_mgr.wait_for(
            token,
            1,
            RegionEpoch::default(),
            1,
            waiter.start_ts,
            waiter.wait_info,
            true,
            false,
            Some(WaitTimeout::Default),
            waiter.cancel_callback,
            DiagnosticContext::default(),
        );
        assert!(lock_mgr.has_waiter());
        lock_mgr.remove_lock_wait(token);
        // The waiter will be directly dropped.
        // In normal cases, when `remove_lock_wait` is invoked, the request's callback
        // must be called somewhere else.
        assert_elapsed(
            || {
                block_on(f).unwrap_err();
            },
            0,
            500,
        );
        assert!(!lock_mgr.has_waiter());

        // Deadlock
        let (waiter1, _lock_info1, f1) = new_test_waiter_with_key(10.into(), 20.into(), b"k1");
        let token1 = lock_mgr.allocate_token();
        lock_mgr.wait_for(
            token1,
            1,
            RegionEpoch::default(),
            1,
            waiter1.start_ts,
            waiter1.wait_info,
            false,
            false,
            Some(WaitTimeout::Default),
            waiter1.cancel_callback,
            diag_ctx(b"k1", b"tag1", INVALID_TRACKER_TOKEN),
        );
        assert!(lock_mgr.has_waiter());
        let (waiter2, lock_info2, f2) = new_test_waiter_with_key(20.into(), 10.into(), b"k2");
        lock_mgr.wait_for(
            lock_mgr.allocate_token(),
            1,
            RegionEpoch::default(),
            1,
            waiter2.start_ts,
            waiter2.wait_info,
            false,
            false,
            Some(WaitTimeout::Default),
            waiter2.cancel_callback,
            diag_ctx(b"k2", b"tag2", INVALID_TRACKER_TOKEN),
        );
        assert!(lock_mgr.has_waiter());
        assert_elapsed(
            || {
                expect_deadlock(
                    block_on(f2).unwrap(),
                    20.into(),
                    lock_info2,
                    Key::from_raw(b"k1").gen_hash(),
                    &[(10, 20, b"k1", b"tag1"), (20, 10, b"k2", b"tag2")],
                )
            },
            0,
            500,
        );
        // Simulating waiter2 releases its lock so that waiter1 is removed
        lock_mgr.remove_lock_wait(token1);
        assert_elapsed(
            || {
                block_on(f1).unwrap_err();
            },
            0,
            500,
        );
        assert!(!lock_mgr.has_waiter());

        // If it's the first lock, no detect.
        // If it's not, detect deadlock.
        // Note that if txn 30 is writing its first lock, there should never be another
        // transaction waiting for txn 30's lock. We added this waiter (40
        // waiting for 30) just for checking whether the lock manager does the
        // detection internally.
        let (waiter1, _, f1) = new_test_waiter_with_key(40.into(), 30.into(), b"k1");
        let token1 = lock_mgr.allocate_token();
        lock_mgr.wait_for(
            token1,
            1,
            RegionEpoch::default(),
            1,
            waiter1.start_ts,
            waiter1.wait_info,
            false,
            false,
            Some(WaitTimeout::Default),
            waiter1.cancel_callback,
            diag_ctx(b"k1", b"tag1", INVALID_TRACKER_TOKEN),
        );
        for is_first_lock in &[true, false] {
            let (waiter, lock_info2, f2) = new_test_waiter_with_key(30.into(), 40.into(), b"k2");
            let token2 = lock_mgr.allocate_token();
            lock_mgr.wait_for(
                token2,
                1,
                RegionEpoch::default(),
                1,
                waiter.start_ts,
                waiter.wait_info,
                *is_first_lock,
                false,
                Some(WaitTimeout::Default),
                waiter.cancel_callback,
                diag_ctx(b"k2", b"tag2", INVALID_TRACKER_TOKEN),
            );
            assert!(lock_mgr.has_waiter());
            if *is_first_lock {
                lock_mgr.remove_lock_wait(token2);
                block_on(f2).unwrap_err();
            } else {
                assert_elapsed(
                    || {
                        expect_deadlock(
                            block_on(f2).unwrap(),
                            30.into(),
                            lock_info2,
                            Key::from_raw(b"k1").gen_hash(),
                            &[(40, 30, b"k1", b"tag1"), (30, 40, b"k2", b"tag2")],
                        )
                    },
                    0,
                    500,
                );
            }
        }
        lock_mgr.remove_lock_wait(token1);
        block_on(f1).unwrap_err();
        assert!(!lock_mgr.has_waiter());

        // If timeout is none, no wait for.
        let (waiter, lock_info, f) = new_test_waiter(10.into(), 20.into(), 20);
        let prev_wait_for = TASK_COUNTER_METRICS.wait_for.get();
        lock_mgr.wait_for(
            lock_mgr.allocate_token(),
            1,
            RegionEpoch::default(),
            1,
            waiter.start_ts,
            waiter.wait_info,
            false,
            false,
            None,
            waiter.cancel_callback,
            DiagnosticContext::default(),
        );
        assert_elapsed(
            || expect_key_is_locked(block_on(f).unwrap(), lock_info),
            0,
            500,
        );
        assert_eq!(TASK_COUNTER_METRICS.wait_for.get(), prev_wait_for,);
    }

    #[test]
    fn test_lock_upgrade_skips_deadlock_detection() {
        let lock_mgr = start_lock_manager();

        let (holder_waiter, _, holder_future) =
            new_test_waiter_with_key(20.into(), 10.into(), b"other-key");
        let holder_token = lock_mgr.allocate_token();
        lock_mgr.wait_for(
            holder_token,
            1,
            RegionEpoch::default(),
            1,
            holder_waiter.start_ts,
            holder_waiter.wait_info,
            false,
            false,
            Some(WaitTimeout::Default),
            holder_waiter.cancel_callback,
            DiagnosticContext::default(),
        );
        wait_for_detector(&lock_mgr);

        let (upgrade_waiter, _, mut upgrade_future) =
            new_shared_test_waiter(10.into(), &[10, 20], b"shared-key");
        let upgrade_token = lock_mgr.allocate_token();
        lock_mgr.wait_for(
            upgrade_token,
            1,
            RegionEpoch::default(),
            1,
            upgrade_waiter.start_ts,
            upgrade_waiter.wait_info,
            false,
            true,
            Some(WaitTimeout::Default),
            upgrade_waiter.cancel_callback,
            DiagnosticContext::default(),
        );
        wait_for_detector(&lock_mgr);
        wait_for_waiter_manager(&lock_mgr);
        assert!(matches!(upgrade_future.try_recv(), Ok(None)));

        lock_mgr.remove_lock_wait(upgrade_token);
        block_on(upgrade_future).unwrap_err();

        lock_mgr.remove_lock_wait(holder_token);
        block_on(holder_future).unwrap_err();
        assert!(!lock_mgr.has_waiter());
    }

    #[test]
    fn test_removing_detector_inert_upgrade_preserves_later_edge() {
        let lock_mgr = start_lock_manager();
        let waiter_ts = TimeStamp::new(10);
        let holder_ts = TimeStamp::new(20);
        let edge_key = b"reused-removal-edge";

        let (upgrade_waiter, _, mut upgrade_future) =
            new_test_waiter_with_key(waiter_ts, holder_ts, edge_key);
        let upgrade_token = lock_mgr.allocate_token();
        lock_mgr.wait_for(
            upgrade_token,
            1,
            RegionEpoch::default(),
            1,
            upgrade_waiter.start_ts,
            upgrade_waiter.wait_info,
            false,
            true,
            Some(WaitTimeout::Default),
            upgrade_waiter.cancel_callback,
            DiagnosticContext::default(),
        );
        wait_for_waiter_manager(&lock_mgr);
        assert!(matches!(upgrade_future.try_recv(), Ok(None)));

        let (later_waiter, _, later_future) =
            new_test_waiter_with_key(waiter_ts, holder_ts, edge_key);
        let later_token = lock_mgr.allocate_token();
        lock_mgr.wait_for(
            later_token,
            1,
            RegionEpoch::default(),
            1,
            later_waiter.start_ts,
            later_waiter.wait_info,
            false,
            false,
            Some(WaitTimeout::Default),
            later_waiter.cancel_callback,
            diag_ctx(edge_key, b"", INVALID_TRACKER_TOKEN),
        );
        wait_for_detector(&lock_mgr);
        wait_for_waiter_manager(&lock_mgr);

        lock_mgr.remove_lock_wait(upgrade_token);
        block_on(upgrade_future).unwrap_err();
        wait_for_waiter_manager(&lock_mgr);
        wait_for_detector(&lock_mgr);

        assert_wait_edge_forms_cycle(&lock_mgr, waiter_ts, holder_ts, edge_key);

        lock_mgr.remove_lock_wait(later_token);
        block_on(later_future).unwrap_err();
        assert!(!lock_mgr.has_waiter());
    }

    #[test]
    fn test_timing_out_detector_inert_upgrade_preserves_later_edge() {
        let lock_mgr = start_lock_manager();
        let waiter_ts = TimeStamp::new(10);
        let holder_ts = TimeStamp::new(20);
        let edge_key = b"reused-timeout-edge";

        let (upgrade_waiter, upgrade_lock_info, mut upgrade_future) =
            new_test_waiter_with_key(waiter_ts, holder_ts, edge_key);
        lock_mgr.wait_for(
            lock_mgr.allocate_token(),
            1,
            RegionEpoch::default(),
            1,
            upgrade_waiter.start_ts,
            upgrade_waiter.wait_info,
            false,
            true,
            Some(WaitTimeout::Millis(1000)),
            upgrade_waiter.cancel_callback,
            DiagnosticContext::default(),
        );
        wait_for_waiter_manager(&lock_mgr);

        let (later_waiter, _, later_future) =
            new_test_waiter_with_key(waiter_ts, holder_ts, edge_key);
        let later_token = lock_mgr.allocate_token();
        lock_mgr.wait_for(
            later_token,
            1,
            RegionEpoch::default(),
            1,
            later_waiter.start_ts,
            later_waiter.wait_info,
            false,
            false,
            Some(WaitTimeout::Default),
            later_waiter.cancel_callback,
            diag_ctx(edge_key, b"", INVALID_TRACKER_TOKEN),
        );
        wait_for_detector(&lock_mgr);
        wait_for_waiter_manager(&lock_mgr);
        assert!(matches!(upgrade_future.try_recv(), Ok(None)));

        expect_key_is_locked(block_on(upgrade_future).unwrap(), upgrade_lock_info);
        wait_for_waiter_manager(&lock_mgr);
        wait_for_detector(&lock_mgr);

        assert_wait_edge_forms_cycle(&lock_mgr, waiter_ts, holder_ts, edge_key);

        lock_mgr.remove_lock_wait(later_token);
        block_on(later_future).unwrap_err();
        assert!(!lock_mgr.has_waiter());
    }

    #[test]
    fn test_removing_shared_waiter_cleans_all_original_holder_edges() {
        let lock_mgr = start_lock_manager();

        let (shared_waiter, _, shared_future) =
            new_shared_test_waiter(30.into(), &[10, 20], b"shared-key");
        let shared_token = lock_mgr.allocate_token();
        lock_mgr.wait_for(
            shared_token,
            1,
            RegionEpoch::default(),
            1,
            shared_waiter.start_ts,
            shared_waiter.wait_info,
            false,
            false,
            Some(WaitTimeout::Default),
            shared_waiter.cancel_callback,
            DiagnosticContext::default(),
        );
        wait_for_detector(&lock_mgr);

        lock_mgr.remove_lock_wait(shared_token);
        block_on(shared_future).unwrap_err();
        wait_for_waiter_manager(&lock_mgr);
        wait_for_detector(&lock_mgr);

        for holder_ts in [10, 20] {
            let (candidate, _, candidate_future) =
                new_test_waiter_with_key(holder_ts.into(), 30.into(), b"cycle-probe");
            let token = lock_mgr.allocate_token();
            lock_mgr.wait_for(
                token,
                1,
                RegionEpoch::default(),
                1,
                candidate.start_ts,
                candidate.wait_info,
                false,
                false,
                Some(WaitTimeout::Default),
                candidate.cancel_callback,
                DiagnosticContext::default(),
            );
            wait_for_detector(&lock_mgr);
            wait_for_waiter_manager(&lock_mgr);

            lock_mgr.remove_lock_wait(token);
            block_on(candidate_future).unwrap_err();
            wait_for_waiter_manager(&lock_mgr);
            wait_for_detector(&lock_mgr);
        }

        assert!(!lock_mgr.has_waiter());
    }

    #[bench]
    fn bench_lock_mgr_clone(b: &mut test::Bencher) {
        let lock_mgr = LockManager::new(&Config {
            pipelined: false,
            in_memory: false,
            ..Default::default()
        });
        b.iter(|| {
            test::black_box(lock_mgr.clone());
        });
    }
}
