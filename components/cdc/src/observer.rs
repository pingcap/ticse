// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::sync::{Arc, RwLock};

use collections::HashMap;
use fail::fail_point;
use kvengine::Engine;
use kvproto::metapb::Region;
use raft::StateRole;
use raftstore::{Error as RaftStoreError, coprocessor::*};
use tikv::storage::Statistics;
use tikv_util::{
    error,
    memory::MemoryQuota,
    worker::{ScheduleError, Scheduler},
};

use crate::{
    Error as CdcError,
    endpoint::{Deregister, Task, TxnFileLoaderContext},
    old_value::{self, OldValueCache},
};

/// An Observer for CDC.
///
/// It observes raftstore internal events, such as:
///   1. Raft role change events,
///   2. Apply command events.
#[derive(Clone)]
pub struct CdcObserver {
    sched: Scheduler<Task>,
    memory_quota: Arc<MemoryQuota>,
    engine: Engine,
    // A shared registry for managing observed regions.
    // TODO: it may become a bottleneck, find a better way to manage the registry.
    observe_regions: Arc<RwLock<HashMap<u64, ObserveId>>>,
}

impl CdcObserver {
    /// Create a new `CdcObserver`.
    ///
    /// Events are strong ordered, so `sched` must be implemented as
    /// a FIFO queue.
    pub fn new(
        sched: Scheduler<Task>,
        memory_quota: Arc<MemoryQuota>,
        engine: Engine,
    ) -> CdcObserver {
        CdcObserver {
            sched,
            memory_quota,
            engine,
            observe_regions: Arc::default(),
        }
    }

    pub fn register_to(&self, coprocessor_host: &mut CoprocessorHost) {
        // use 0 as the priority of the cmd observer. CDC should have a higher priority
        // than the `resolved-ts`'s cmd observer
        coprocessor_host
            .registry
            .register_cmd_observer(0, BoxCmdObserver::new(self.clone()));
        coprocessor_host
            .registry
            .register_role_observer(100, BoxRoleObserver::new(self.clone()));
        coprocessor_host
            .registry
            .register_region_change_observer(100, BoxRegionChangeObserver::new(self.clone()));
    }

    /// Subscribe a region, the observer will sink events of the region into
    /// its scheduler.
    ///
    /// Return previous ObserveId if there is one.
    pub fn subscribe_region(&self, region_id: u64, observe_id: ObserveId) -> Option<ObserveId> {
        self.observe_regions
            .write()
            .unwrap()
            .insert(region_id, observe_id)
    }

    /// Stops observe the region.
    ///
    /// Return ObserverID if unsubscribe successfully.
    pub fn unsubscribe_region(&self, region_id: u64, observe_id: ObserveId) -> Option<ObserveId> {
        let mut regions = self.observe_regions.write().unwrap();
        // To avoid ABA problem, we must check the unique ObserveId.
        if let Some(oid) = regions.get(&region_id) {
            if *oid == observe_id {
                return regions.remove(&region_id);
            }
        }
        None
    }

    /// Check whether the region is subscribed or not.
    pub fn is_subscribed(&self, region_id: u64) -> Option<ObserveId> {
        self.observe_regions
            .read()
            .unwrap()
            .get(&region_id)
            .cloned()
    }
}

impl Coprocessor for CdcObserver {}

impl CmdObserver for CdcObserver {
    // `CdcObserver::on_flush_applied_cmd_batch` should only invoke if `cmd_batches`
    // is not empty
    fn on_flush_applied_cmd_batch(&self, max_level: ObserveLevel, cmd_batches: &mut Vec<CmdBatch>) {
        assert!(!cmd_batches.is_empty());
        fail_point!("before_cdc_flush_apply");

        if max_level < ObserveLevel::All {
            return;
        }
        let cmd_batches: Vec<_> = cmd_batches
            .iter()
            .filter(|cb| cb.level == ObserveLevel::All && !cb.is_empty())
            .cloned()
            .collect();
        if cmd_batches.is_empty() {
            return;
        }
        let region_id = cmd_batches[0].region_id;
        // TODO: support comd batch for multiple regions.
        assert!(cmd_batches.iter().all(|b| b.region_id == region_id));
        // Create a snapshot here for preventing the old value was GC-ed.
        let shard = self.engine.get_shard(region_id).unwrap();
        let snapshot = shard.new_snap_access();
        let txn_file_loader = Some(TxnFileLoaderContext {
            region_id,
            region_version: snapshot.get_version(),
            keyspace_id: snapshot.get_keyspace_id(),
            txn_chunk_manager: self.engine.get_txn_chunk_manager(),
            encryption_key: snapshot.get_encryption_key().clone(),
        });
        let get_old_value = move |key,
                                  query_ts,
                                  old_value_cache: &mut OldValueCache,
                                  statistics: &mut Statistics| {
            old_value::get_old_value(&snapshot, key, query_ts, old_value_cache, statistics)
        };

        let size = cmd_batches.iter().map(|b| b.size()).sum();
        self.memory_quota.alloc_force(size);
        match self.sched.schedule(Task::MultiBatch {
            multi: cmd_batches,
            old_value_cb: Box::new(get_old_value),
            txn_file_loader,
        }) {
            Ok(()) => {
                fail_point!("after_cdc_multibatch_enqueue");
            }
            Err(e) => {
                // Queue acceptance is a hard ordering contract (apply-response fence);
                // returning normally would silently lose CDC data.
                let kind = match e {
                    ScheduleError::Full(_) => "Full",
                    ScheduleError::Stopped(_) => "Stopped",
                };
                let Task::MultiBatch { multi, .. } = e.into_inner() else {
                    unreachable!("only MultiBatch is scheduled here")
                };
                let size = multi.iter().map(|b| b.size()).sum();
                self.memory_quota.free(size);
                panic!(
                    "cdc multibatch schedule failed for region {}: {}",
                    region_id, kind
                );
            }
        }
    }

    fn on_applied_current_term(&self, _: StateRole, _: &Region) {}
}

impl RoleObserver for CdcObserver {
    fn on_role_change(&self, ctx: &mut ObserverContext<'_>, role_change: &RoleChange) {
        if role_change.state != StateRole::Leader {
            let region_id = ctx.region().get_id();
            if let Some(observe_id) = self.is_subscribed(region_id) {
                let leader_id = if role_change.leader_id != raft::INVALID_ID {
                    Some(role_change.leader_id)
                } else if role_change.prev_lead_transferee == role_change.vote {
                    Some(role_change.prev_lead_transferee)
                } else {
                    None
                };
                let leader = leader_id
                    .and_then(|x| ctx.region().get_peers().iter().find(|p| p.id == x))
                    .cloned();

                // Unregister all downstreams.
                let store_err = RaftStoreError::NotLeader(region_id, leader);
                let deregister = Deregister::Delegate {
                    region_id,
                    observe_id,
                    err: CdcError::request(store_err.into()),
                };
                if let Err(e) = self.sched.schedule(Task::Deregister(deregister)) {
                    error!("cdc schedule cdc task failed"; "error" => ?e);
                }
            }
        }
    }
}

impl RegionChangeObserver for CdcObserver {
    fn on_region_changed(
        &self,
        ctx: &mut ObserverContext<'_>,
        event: RegionChangeEvent,
        _: StateRole,
    ) {
        match event {
            RegionChangeEvent::Destroy
            | RegionChangeEvent::Update(
                RegionChangeReason::Split | RegionChangeReason::CommitMerge,
            ) => {
                let region_id = ctx.region().get_id();
                if let Some(observe_id) = self.is_subscribed(region_id) {
                    // Unregister all downstreams.
                    let store_err = RaftStoreError::RegionNotFound(region_id);
                    let deregister = Deregister::Delegate {
                        region_id,
                        observe_id,
                        err: CdcError::request(store_err.into()),
                    };
                    if let Err(e) = self.sched.schedule(Task::Deregister(deregister)) {
                        error!("cdc schedule cdc task failed"; "error" => ?e);
                    }
                }
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use kvengine::test_engine::new_test_engine_api_v2;
    use kvproto::metapb::Region;
    use raftstore::coprocessor::RoleChange;
    use tikv_util::{
        store::new_peer,
        worker::{LazyWorker, dummy_scheduler},
    };
    use txn_types::{ReqType, TxnExtra, TxnExtraScheduler};

    use super::*;
    use crate::CdcTxnExtraScheduler;

    #[test]
    fn test_register_and_deregister() {
        let (scheduler, mut rx) = tikv_util::worker::dummy_scheduler();
        let memory_quota = Arc::new(MemoryQuota::new(usize::MAX));
        let (engine, _) = new_test_engine_api_v2();
        let observer = CdcObserver::new(scheduler, memory_quota.clone(), engine.engine.clone());
        let observe_info = CmdObserveInfo::from_handle(
            ObserveHandle::new(),
            ObserveHandle::new(),
            ObserveHandle::new(),
        );

        let mut cb = CmdBatch::new(&observe_info, 1);
        cb.push(&observe_info, 1, Cmd::default());
        let size = cb.size();
        <CdcObserver as CmdObserver>::on_flush_applied_cmd_batch(
            &observer,
            cb.level,
            &mut vec![cb],
        );
        assert_eq!(memory_quota.in_use(), size);
        match rx.recv_timeout(Duration::from_millis(10)).unwrap().unwrap() {
            Task::MultiBatch { multi, .. } => {
                assert_eq!(multi.len(), 1);
                assert_eq!(multi[0].len(), 1);
            }
            _ => panic!("unexpected task"),
        };

        // Stop observing cmd
        observe_info.cdc_id.stop_observing();
        observe_info.pitr_id.stop_observing();
        let mut cb = CmdBatch::new(&observe_info, 1);
        cb.push(&observe_info, 1, Cmd::default());
        <CdcObserver as CmdObserver>::on_flush_applied_cmd_batch(
            &observer,
            cb.level,
            &mut vec![cb],
        );
        match rx.recv_timeout(Duration::from_millis(10)) {
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
            any => panic!("unexpected result: {:?}", any),
        };

        // Does not send unsubscribed region events.
        let mut region = Region::default();
        region.set_id(1);
        region.mut_peers().push(new_peer(2, 2));
        region.mut_peers().push(new_peer(3, 3));

        let mut ctx = ObserverContext::new(&region);
        observer.on_role_change(&mut ctx, &RoleChange::new(StateRole::Follower));
        rx.recv_timeout(Duration::from_millis(10)).unwrap_err();

        let oid = ObserveId::new();
        observer.subscribe_region(1, oid);
        let mut ctx = ObserverContext::new(&region);

        // NotLeader error should contains the new leader.
        observer.on_role_change(
            &mut ctx,
            &RoleChange {
                state: StateRole::Follower,
                leader_id: 2,
                prev_lead_transferee: raft::INVALID_ID,
                vote: raft::INVALID_ID,
            },
        );
        match rx.recv_timeout(Duration::from_millis(10)).unwrap().unwrap() {
            Task::Deregister(Deregister::Delegate {
                region_id,
                observe_id,
                err,
            }) => {
                assert_eq!(region_id, 1);
                assert_eq!(observe_id, oid);
                let store_err = RaftStoreError::NotLeader(region_id, Some(new_peer(2, 2)));
                match err {
                    CdcError::Request(err) => assert_eq!(*err, store_err.into()),
                    _ => panic!("unexpected err"),
                }
            }
            _ => panic!("unexpected task"),
        };

        // NotLeader error should includes leader transferee.
        observer.on_role_change(
            &mut ctx,
            &RoleChange {
                state: StateRole::Follower,
                leader_id: raft::INVALID_ID,
                prev_lead_transferee: 3,
                vote: 3,
            },
        );
        match rx.recv_timeout(Duration::from_millis(10)).unwrap().unwrap() {
            Task::Deregister(Deregister::Delegate {
                region_id,
                observe_id,
                err,
            }) => {
                assert_eq!(region_id, 1);
                assert_eq!(observe_id, oid);
                let store_err = RaftStoreError::NotLeader(region_id, Some(new_peer(3, 3)));
                match err {
                    CdcError::Request(err) => assert_eq!(*err, store_err.into()),
                    _ => panic!("unexpected err"),
                }
            }
            _ => panic!("unexpected task"),
        };

        // No event if it changes to leader.
        observer.on_role_change(&mut ctx, &RoleChange::new(StateRole::Leader));
        rx.recv_timeout(Duration::from_millis(10)).unwrap_err();

        // unsubscribed fail if observer id is different.
        assert_eq!(observer.unsubscribe_region(1, ObserveId::new()), None);

        // No event if it is unsubscribed.
        let oid_ = observer.unsubscribe_region(1, oid).unwrap();
        assert_eq!(oid_, oid);
        observer.on_role_change(&mut ctx, &RoleChange::new(StateRole::Follower));
        rx.recv_timeout(Duration::from_millis(10)).unwrap_err();

        // No event if it is unsubscribed.
        region.set_id(999);
        let mut ctx = ObserverContext::new(&region);
        observer.on_role_change(&mut ctx, &RoleChange::new(StateRole::Follower));
        rx.recv_timeout(Duration::from_millis(10)).unwrap_err();
    }

    #[test]
    fn test_txn_extra_dropped_since_exceed_memory_quota() {
        let memory_quota = Arc::new(MemoryQuota::new(10));
        let (task_sched, mut task_rx) = dummy_scheduler();
        let (engine, _) = new_test_engine_api_v2();
        let observer = CdcObserver::new(
            task_sched.clone(),
            memory_quota.clone(),
            engine.engine.clone(),
        );
        let txn_extra_scheduler =
            CdcTxnExtraScheduler::new(task_sched.clone(), memory_quota.clone());

        let observe_info = CmdObserveInfo::from_handle(
            ObserveHandle::new(),
            ObserveHandle::new(),
            ObserveHandle::new(),
        );
        let mut cb = CmdBatch::new(&observe_info, 1);
        cb.push(&observe_info, 1, Cmd::default());

        <CdcObserver as CmdObserver>::on_flush_applied_cmd_batch(
            &observer,
            cb.level,
            &mut vec![cb],
        );

        txn_extra_scheduler.schedule(TxnExtra {
            old_values: Default::default(),
            one_pc: false,
            req_type: ReqType::Prewrite,
            shared_lock_lifecycle: false,
            for_flashback: false,
        });

        match task_rx
            .recv_timeout(Duration::from_millis(10))
            .unwrap()
            .unwrap()
        {
            Task::MultiBatch { multi, .. } => {
                assert_eq!(multi.len(), 1);
                assert_eq!(multi[0].len(), 1);
            }
            _ => panic!("unexpected task"),
        };

        let err = task_rx.recv_timeout(Duration::from_millis(10)).unwrap_err();
        assert_eq!(err, std::sync::mpsc::RecvTimeoutError::Timeout);
    }

    fn make_cmd_batch(region_id: u64) -> CmdBatch {
        let observe_info = CmdObserveInfo::from_handle(
            ObserveHandle::new(),
            ObserveHandle::new(),
            ObserveHandle::new(),
        );
        let mut cb = CmdBatch::new(&observe_info, region_id);
        cb.push(&observe_info, region_id, Cmd::default());
        cb
    }

    #[test]
    fn test_multibatch_schedule_full_panics_and_reclaims_quota() {
        let memory_quota = Arc::new(MemoryQuota::new(usize::MAX));
        let worker = LazyWorker::<Task>::new_with_pending_capacity("test-full", 1);
        let scheduler = worker.scheduler();
        let (engine, _) = new_test_engine_api_v2();
        let observer = CdcObserver::new(scheduler, memory_quota.clone(), engine.engine.clone());

        // Pre-fill the pending counter so the next schedule returns Full.
        let first_cb = make_cmd_batch(1);
        let first_size = first_cb.size();
        <CdcObserver as CmdObserver>::on_flush_applied_cmd_batch(
            &observer,
            first_cb.level,
            &mut vec![first_cb],
        );
        assert_eq!(memory_quota.in_use(), first_size);

        let cb = make_cmd_batch(1);
        let before = memory_quota.in_use();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            <CdcObserver as CmdObserver>::on_flush_applied_cmd_batch(
                &observer,
                cb.level,
                &mut vec![cb],
            );
        }));
        assert!(result.is_err());
        assert_eq!(memory_quota.in_use(), before);
    }

    #[test]
    fn test_multibatch_schedule_stopped_panics_and_reclaims_quota() {
        let memory_quota = Arc::new(MemoryQuota::new(usize::MAX));
        let worker = LazyWorker::<Task>::new_with_pending_capacity("test-stopped", 1);
        let scheduler = worker.scheduler();
        // Drop the worker to close the receiver side; subsequent sends fail with
        // Stopped.
        drop(worker);
        let (engine, _) = new_test_engine_api_v2();
        let observer = CdcObserver::new(scheduler, memory_quota.clone(), engine.engine.clone());

        let cb = make_cmd_batch(1);
        let before = memory_quota.in_use();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            <CdcObserver as CmdObserver>::on_flush_applied_cmd_batch(
                &observer,
                cb.level,
                &mut vec![cb],
            );
        }));
        assert!(result.is_err());
        assert_eq!(memory_quota.in_use(), before);
    }
}
