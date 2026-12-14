// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::sync::Arc;

use kvproto::metapb::Region;
use raft::StateRole;
use raftstore::coprocessor::*;
use tikv_util::{memory::MemoryQuota, worker::Scheduler};

use crate::{cmd::lock_only_filter, endpoint::Task, metrics::RTS_CHANNEL_PENDING_CMD_BYTES};

/// Observes raftstore events that are required to maintain resolved-ts (and
/// therefore the follower `safe_ts` used by stale read):
///   1. applied commands of observed leader regions (lock tracking),
///   2. leader role changes (register / deregister regions),
///   3. region meta changes (split / merge / destroy).
pub struct Observer {
    scheduler: Scheduler<Task>,
    memory_quota: Arc<MemoryQuota>,
}

impl Observer {
    pub fn new(scheduler: Scheduler<Task>, memory_quota: Arc<MemoryQuota>) -> Self {
        Observer {
            scheduler,
            memory_quota,
        }
    }

    pub fn register_to(&self, coprocessor_host: &mut CoprocessorHost) {
        // CDC registers its cmd observer with priority 0 and clones the batches.
        // The `resolved-ts` cmd observer `mem::take`s the `Vec<CmdBatch>`, so it
        // must run last.
        coprocessor_host
            .registry
            .register_cmd_observer(1000, BoxCmdObserver::new(self.clone()));
        coprocessor_host
            .registry
            .register_role_observer(100, BoxRoleObserver::new(self.clone()));
        coprocessor_host
            .registry
            .register_region_change_observer(100, BoxRegionChangeObserver::new(self.clone()));
    }
}

impl Clone for Observer {
    fn clone(&self) -> Self {
        Self {
            scheduler: self.scheduler.clone(),
            memory_quota: self.memory_quota.clone(),
        }
    }
}

impl Coprocessor for Observer {}

impl CmdObserver for Observer {
    fn on_flush_applied_cmd_batch(&self, max_level: ObserveLevel, cmd_batches: &mut Vec<CmdBatch>) {
        if max_level == ObserveLevel::None {
            return;
        }
        let cmd_batches: Vec<_> = std::mem::take(cmd_batches)
            .into_iter()
            .filter_map(lock_only_filter)
            .collect();
        if cmd_batches.is_empty() {
            return;
        }
        let size = cmd_batches.iter().map(|b| b.size()).sum::<usize>();
        RTS_CHANNEL_PENDING_CMD_BYTES.add(size as i64);
        self.memory_quota.alloc_force(size);
        if let Err(e) = self.scheduler.schedule(Task::ChangeLog {
            cmd_batch: cmd_batches,
        }) {
            self.memory_quota.free(size);
            RTS_CHANNEL_PENDING_CMD_BYTES.sub(size as i64);
            info!("failed to schedule change log event"; "err" => ?e);
        }
    }

    fn on_applied_current_term(&self, role: StateRole, region: &Region) {
        // Start to advance resolved ts after peer becomes leader and apply on its
        // term.
        if role == StateRole::Leader {
            if let Err(e) = self.scheduler.schedule(Task::RegisterRegion {
                region: region.clone(),
            }) {
                info!("failed to schedule register region task"; "err" => ?e);
            }
        }
    }
}

impl RoleObserver for Observer {
    fn on_role_change(&self, ctx: &mut ObserverContext<'_>, role_change: &RoleChange) {
        // Stop to advance resolved ts after peer steps down to follower or
        // candidate. Do not need to check observe id because we expect all role
        // change events are scheduled in order.
        if role_change.state != StateRole::Leader {
            if let Err(e) = self.scheduler.schedule(Task::DeRegisterRegion {
                region_id: ctx.region().id,
            }) {
                info!("failed to schedule deregister region task"; "err" => ?e);
            }
        }
    }
}

impl RegionChangeObserver for Observer {
    fn on_region_changed(
        &self,
        ctx: &mut ObserverContext<'_>,
        event: RegionChangeEvent,
        role: StateRole,
    ) {
        // If the peer is not leader, it must has not registered the observe region
        // or it is deregistering the observe region, so don't need to send
        // `RegionUpdated`/`RegionDestroyed` to update the observe region.
        if role != StateRole::Leader {
            return;
        }
        match event {
            RegionChangeEvent::Create => {}
            RegionChangeEvent::Update(_) => {
                if let Err(e) = self
                    .scheduler
                    .schedule(Task::RegionUpdated(ctx.region().clone()))
                {
                    info!("failed to schedule region updated event"; "err" => ?e);
                }
            }
            RegionChangeEvent::Destroy => {
                if let Err(e) = self
                    .scheduler
                    .schedule(Task::RegionDestroyed(ctx.region().clone()))
                {
                    info!("failed to schedule region destroyed event"; "err" => ?e);
                }
            }
            RegionChangeEvent::UpdateBuckets(_)
            | RegionChangeEvent::UpdateLeader(_)
            | RegionChangeEvent::UpdateColdState(_) => {}
        }
    }
}
