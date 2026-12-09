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

use std::{
    cell::Cell,
    sync::{Arc, Mutex},
    time::Instant,
};

use super::{CompactMsg, CompactRunner, Engine, is_compaction_blocked};

// Do not delay scheduler messages to inspect a large backlog.
const MAX_INSPECTED_WAITERS: usize = 64;

/// Evidence owned by this store's runner and compaction client.
#[derive(Debug, Clone, Copy)]
pub struct CompactionObservation {
    /// Lower bound on runnable pending compactions, capped at `num_compactors`.
    pub waiting: usize,
    /// The pending queue exceeds the inspection budget.
    pub unclassified_waiters: bool,
    /// Runner slots occupied at or beyond the running timeout.
    pub overdue_jobs: usize,
    /// In-flight scheduled compactions with runnable work, including
    /// metadata-only work.
    pub active: usize,
    /// Active compactions that have started executing locally.
    pub local_running: usize,
    pub probe_started_at: Option<Instant>,
    /// Latest end of eligible execution, regardless of its outcome.
    pub last_activity_end_at: Option<Instant>,
}

#[derive(Debug, Default)]
struct Activity {
    proposed_limit: usize,
    active: usize,
    local_running: usize,
    probe_started_at: Option<Instant>,
    last_activity_end_at: Option<Instant>,
}

#[derive(Default)]
pub(super) struct CompactionObserver(Mutex<Activity>);

impl CompactionObserver {
    pub(super) fn snapshot(
        &self,
        waiting: usize,
        unclassified_waiters: bool,
        overdue_jobs: usize,
    ) -> CompactionObservation {
        let activity = self.0.lock().unwrap();
        CompactionObservation {
            waiting,
            unclassified_waiters,
            overdue_jobs,
            active: activity.active,
            local_running: activity.local_running,
            probe_started_at: activity.probe_started_at,
            last_activity_end_at: activity.last_activity_end_at,
        }
    }

    fn set_proposed_limit(&self, limit: usize) {
        let mut activity = self.0.lock().unwrap();
        activity.proposed_limit = limit;
        activity.probe_started_at = None;
    }
}

tokio::task_local! {
    pub(super) static OBSERVED_COMPACTION: ObservedCompaction;
}

/// Track scheduled, eligible work. Local slot accounting starts separately
/// at actual local execution, including legacy local fallback.
pub(super) struct ObservedCompaction {
    observer: Arc<CompactionObserver>,
    active: Cell<bool>,
    local: Cell<bool>,
}

impl ObservedCompaction {
    pub(super) fn new(observer: Arc<CompactionObserver>) -> Self {
        Self {
            observer,
            active: Cell::new(false),
            local: Cell::new(false),
        }
    }

    pub(super) fn start(&self) {
        if !self.active.replace(true) {
            self.observer.0.lock().unwrap().active += 1;
        }
    }

    pub(super) fn start_local(&self) {
        debug_assert!(self.active.get());
        if self.local.replace(true) {
            return;
        }
        let mut activity = self.observer.0.lock().unwrap();
        activity.local_running += 1;
        // Pre-existing executions and starts above K are not starts in the
        // added slot. Retiring one of those tasks cannot exercise it either.
        if activity.local_running == activity.proposed_limit {
            activity.probe_started_at.get_or_insert_with(Instant::now);
        }
    }
}

impl Drop for ObservedCompaction {
    fn drop(&mut self) {
        if !self.active.get() {
            return;
        }
        let mut activity = self.observer.0.lock().unwrap();
        activity.active -= 1;
        activity.last_activity_end_at = Some(Instant::now());
        if self.local.get() {
            activity.local_running -= 1;
        }
    }
}

impl Engine {
    /// Read eligible backlog from the runner rather than mistaking a full
    /// execution pool or the result-notification fence for waiting work.
    pub async fn observe_compaction(&self) -> Option<CompactionObservation> {
        self.comp_client.observer.as_ref()?;
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.send_compact_msg(CompactMsg::Observe(tx));
        rx.await.ok().flatten()
    }

    /// Publish a changed shadow limit to identify the next real probe start.
    /// This is never read by the placement path.
    pub fn observe_compaction_limit(&self, limit: usize) {
        if let Some(observer) = &self.comp_client.observer {
            observer.set_proposed_limit(limit);
        }
    }
}

impl CompactRunner {
    pub(super) fn observe(&self, now: Instant) -> Option<CompactionObservation> {
        let observer = self.engine.comp_client.observer.as_ref()?;
        // Until we estimate workload, count every runnable waiter. A backlog
        // of metadata-only move-downs can justify proposing a slot, but only
        // a real local start can exercise it.
        let mut waiting = 0;
        let unclassified_waiters = self.pending.len() > MAX_INSPECTED_WAITERS;
        for id_ver in self.pending.iter().take(MAX_INSPECTED_WAITERS) {
            if self.is_compacting(*id_ver) {
                continue;
            }
            let Ok(shard) = self.engine.get_shard_with_ver(id_ver.id, id_ver.ver) else {
                continue;
            };
            if !shard.ready_to_compact()
                || is_compaction_blocked(shard.keyspace_id)
                || self
                    .paused_seq
                    .get(id_ver)
                    .is_some_and(|seq| *seq > shard.get_meta_sequence())
                || !shard.has_compaction_priority()
            {
                continue;
            }
            waiting += 1;
            if waiting >= self.engine.opts.num_compactors {
                break;
            }
        }
        // Obsolete tasks still count because they hold their runner slots.
        let overdue_jobs = self
            .running
            .values()
            .filter(|job| {
                job.started_at.is_some_and(|started_at| {
                    now.saturating_duration_since(started_at) >= self.running_timeout
                })
            })
            .count();
        Some(observer.snapshot(waiting, unclassified_waiters, overdue_jobs))
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::atomic::Ordering, time::Duration};

    use super::*;
    use crate::{CompactionPriority, test_engine::new_test_engine_opt_with_custom_options};

    #[test]
    fn test_observe_counts_runnable_metadata_only_waiter() {
        let (engine, _) = new_test_engine_opt_with_custom_options(true, 4096, "", |opts| {
            opts.observe_local_compaction = true;
        });
        let shard = engine.get_shard(1).unwrap();
        shard.set_active(true);
        shard.initial_flushed.store(true, Ordering::Release);
        let (_tx, rx) = tikv_util::mpsc::unbounded();
        let running_timeout = Duration::from_secs(60);
        let mut runner = CompactRunner::new(engine.engine.clone(), rx, running_timeout);
        let queued_at = Instant::now();
        runner.pending.insert(shard.id_ver());

        *shard.compaction_priority.write().unwrap() = None;
        assert_eq!(runner.observe(Instant::now()).unwrap().waiting, 0);

        *shard.compaction_priority.write().unwrap() = Some(CompactionPriority::GcExtraFile);
        let work = runner.observe(queued_at + running_timeout).unwrap();
        assert_eq!(work.waiting, 1);
        assert_eq!(work.overdue_jobs, 0);
        assert!(!work.unclassified_waiters);
        assert!(work.probe_started_at.is_none());
    }

    #[test]
    fn test_local_compaction_admission_counts_only_new_starts_in_the_added_slot() {
        let observer = Arc::new(CompactionObserver::default());
        let existing = ObservedCompaction::new(observer.clone());
        existing.start();
        existing.start_local();
        observer.set_proposed_limit(1);
        assert!(observer.snapshot(1, false, 0).probe_started_at.is_none());

        // Legacy placement is unchanged even when already above the shadow
        // limit. Neither this start nor finishing the old task exercises K=1.
        let excess = ObservedCompaction::new(observer.clone());
        excess.start();
        excess.start_local();
        let work = observer.snapshot(1, false, 0);
        assert_eq!(work.local_running, 2);
        assert_eq!(work.active, 2);
        drop(existing);
        let work = observer.snapshot(1, false, 0);
        assert!(work.probe_started_at.is_none());
        assert_eq!(work.active, 1);
        drop(excess);
        let work = observer.snapshot(1, false, 0);
        assert_eq!(work.active, 0);
        assert!(work.last_activity_end_at.is_some());

        let next = ObservedCompaction::new(observer.clone());
        next.start();
        let work = observer.snapshot(1, false, 0);
        assert!(work.probe_started_at.is_none());
        assert_eq!(work.active, 1);
        assert_eq!(work.local_running, 0);
        next.start_local(); // a real local execution (including fallback)
        let started = observer.snapshot(1, false, 0).probe_started_at.unwrap();
        drop(next);
        let work = observer.snapshot(1, false, 0);
        assert_eq!(work.probe_started_at, Some(started));
        assert_eq!(work.local_running, 0);
        assert_eq!(work.active, 0);
        assert!(work.last_activity_end_at.unwrap() >= started);
        observer.set_proposed_limit(2);
        assert!(observer.snapshot(1, false, 0).probe_started_at.is_none());
    }
}
