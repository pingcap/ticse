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
    cell::{Cell, RefCell},
    future::Future,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use tokio::{runtime::Runtime, sync::mpsc, task::JoinHandle};

use super::{
    CompactMsg, CompactRunner, CompactionPlacement, CompactionRoute, Engine, is_compaction_blocked,
};
use crate::config::LocalCompactionAdmissionMode;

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
    /// Time with real local execution at the current enforced limit.
    pub probe_active_for: Duration,
    /// Latest end of eligible execution, regardless of its outcome.
    pub last_activity_end_at: Option<Instant>,
}

#[derive(Debug, Default)]
struct Activity {
    proposed_limit: usize,
    local_allowed: bool,
    generation: u64,
    active: usize,
    local_running: usize,
    probe_started_at: Option<Instant>,
    probe_running_since: Option<Instant>,
    probe_elapsed: Duration,
    last_activity_end_at: Option<Instant>,
}

pub(super) struct CompactionObserver {
    pub(super) mode: LocalCompactionAdmissionMode,
    activity: Mutex<Activity>,
}

impl CompactionObserver {
    pub(super) fn new(mode: LocalCompactionAdmissionMode) -> Self {
        Self {
            mode,
            activity: Mutex::default(),
        }
    }

    pub(super) fn snapshot(
        &self,
        now: Instant,
        waiting: usize,
        unclassified_waiters: bool,
        overdue_jobs: usize,
    ) -> CompactionObservation {
        let activity = self.activity.lock().unwrap();
        CompactionObservation {
            waiting,
            unclassified_waiters,
            overdue_jobs,
            active: activity.active,
            local_running: activity.local_running,
            probe_started_at: activity.probe_started_at,
            probe_active_for: activity.probe_elapsed
                + activity
                    .probe_running_since
                    .map_or(Duration::ZERO, |since| now.saturating_duration_since(since)),
            last_activity_end_at: activity.last_activity_end_at,
        }
    }

    pub(super) fn limit_and_generation(&self) -> (usize, u64) {
        let activity = self.activity.lock().unwrap();
        let limit = if activity.local_allowed {
            activity.proposed_limit
        } else {
            0
        };
        (limit, activity.generation)
    }

    pub(super) fn set_proposed_limit(&self, limit: usize, local_allowed: bool) -> bool {
        let mut activity = self.activity.lock().unwrap();
        let changed = activity.local_allowed != local_allowed;
        activity.local_allowed = local_allowed;
        if activity.proposed_limit == limit {
            return changed;
        }
        activity.proposed_limit = limit;
        activity.generation += 1;
        activity.probe_started_at = None;
        activity.probe_running_since = None;
        activity.probe_elapsed = Duration::ZERO;
        true
    }
}

tokio::task_local! {
    pub(super) static OBSERVED_COMPACTION: ObservedCompaction;
}

/// Track scheduled, eligible work. Local slot accounting starts separately
/// at actual local execution, including legacy local fallback.
pub(super) struct ObservedCompaction {
    observer: Arc<CompactionObserver>,
    pub(super) route: CompactionRoute,
    active: Cell<bool>,
    local: Cell<bool>,
    io_owner: RefCell<Option<mpsc::UnboundedSender<()>>>,
}

impl ObservedCompaction {
    pub(super) fn new(observer: Arc<CompactionObserver>, route: CompactionRoute) -> Self {
        Self {
            observer,
            route,
            active: Cell::new(false),
            local: Cell::new(false),
            io_owner: RefCell::default(),
        }
    }

    pub(super) async fn run<F: Future>(mut self, compaction: F) -> F::Output {
        let io_done = if matches!(self.route, CompactionRoute::Local { .. }) {
            let (owner, done) = mpsc::unbounded_channel();
            *self.io_owner.get_mut() = Some(owner);
            Some(done)
        } else {
            None
        };
        OBSERVED_COMPACTION
            .scope(self, async move {
                let result = compaction.await;
                if let Some(mut done) = io_done {
                    // Returning early can drop join handles after starting
                    // DFS uploads. Wait for the last owned operation before Finish.
                    drop(OBSERVED_COMPACTION.with(|work| work.io_owner.borrow_mut().take()));
                    let _ = done.recv().await;
                }
                result
            })
            .await
    }

    pub(super) fn start(&self) {
        if !self.active.replace(true) {
            self.observer.activity.lock().unwrap().active += 1;
        }
    }

    pub(super) fn start_local(&self) {
        self.start();
        if self.local.replace(true) {
            return;
        }
        let mut activity = self.observer.activity.lock().unwrap();
        activity.local_running += 1;
        // Pre-existing executions and starts above K are not starts in the
        // added slot. Retiring one of those tasks cannot exercise it either.
        let current_generation = match self.route {
            CompactionRoute::Local { generation } => generation == activity.generation,
            CompactionRoute::Legacy => true,
            _ => false,
        };
        if current_generation && activity.local_running == activity.proposed_limit {
            let now = Instant::now();
            activity.probe_started_at.get_or_insert(now);
            activity.probe_running_since = Some(now);
        }
    }
}

pub(super) fn spawn_compaction_io<F>(runtime: &Runtime, future: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let owner = OBSERVED_COMPACTION
        .try_with(|work| work.io_owner.borrow().clone())
        .ok()
        .flatten();
    if let Some(owner) = owner {
        runtime.spawn(async move {
            let _owner = owner;
            future.await
        })
    } else {
        runtime.spawn(future)
    }
}

impl Drop for ObservedCompaction {
    fn drop(&mut self) {
        if !self.active.get() {
            return;
        }
        let mut activity = self.observer.activity.lock().unwrap();
        let now = Instant::now();
        activity.active -= 1;
        activity.last_activity_end_at = Some(now);
        if self.local.get() {
            activity.local_running -= 1;
            if activity.local_running < activity.proposed_limit {
                if let Some(since) = activity.probe_running_since.take() {
                    activity.probe_elapsed += now.saturating_duration_since(since);
                }
            }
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

    /// Publish the limit for new local admissions, or the shadow limit in
    /// dry-run.
    pub fn observe_compaction_limit(&self, limit: usize, local_allowed: bool) {
        if let Some(observer) = &self.comp_client.observer {
            let limit = limit.min(self.opts.num_compactors);
            if observer.mode == LocalCompactionAdmissionMode::Enforce {
                self.send_compact_msg(CompactMsg::SetLocalLimit {
                    limit,
                    local_allowed,
                });
            } else {
                observer.set_proposed_limit(limit, local_allowed);
            }
        }
    }
}

impl CompactRunner {
    pub(super) fn observe(&self, now: Instant) -> Option<CompactionObservation> {
        let observer = self.engine.comp_client.observer.as_ref()?;
        let mut waiting = 0;
        let unclassified_waiters = self.pending.len() > MAX_INSPECTED_WAITERS;
        for (id_ver, pending) in self.pending.iter().take(MAX_INSPECTED_WAITERS) {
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
            if observer.mode == LocalCompactionAdmissionMode::Enforce {
                let priority = shard.compaction_priority.read().unwrap();
                match priority.as_ref().map(|priority| priority.placement()) {
                    Some(CompactionPlacement::Rewrite) => {}
                    Some(CompactionPlacement::MayRewrite) if pending.needs_rewrite => {}
                    _ => continue,
                }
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
        Some(observer.snapshot(now, waiting, unclassified_waiters, overdue_jobs))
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
            opts.local_compaction_admission = LocalCompactionAdmissionMode::DryRun;
        });
        let shard = engine.get_shard(1).unwrap();
        shard.set_active(true);
        shard.initial_flushed.store(true, Ordering::Release);
        let (_tx, rx) = tikv_util::mpsc::unbounded();
        let running_timeout = Duration::from_secs(60);
        let mut runner = CompactRunner::new(engine.engine.clone(), rx, running_timeout);
        let queued_at = Instant::now();
        runner.pending.entry(shard.id_ver()).or_default();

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
        let observer = Arc::new(CompactionObserver::new(
            LocalCompactionAdmissionMode::DryRun,
        ));
        let make_task = || ObservedCompaction::new(observer.clone(), CompactionRoute::Legacy);
        let snapshot = || observer.snapshot(Instant::now(), 1, false, 0);
        let existing = make_task();
        existing.start();
        existing.start_local();
        observer.set_proposed_limit(1, true);
        assert!(snapshot().probe_started_at.is_none());

        // Legacy placement is unchanged even when already above the shadow
        // limit. Neither this start nor finishing the old task exercises K=1.
        let excess = make_task();
        excess.start();
        excess.start_local();
        let work = snapshot();
        assert_eq!(work.local_running, 2);
        assert_eq!(work.active, 2);
        drop(existing);
        let work = snapshot();
        assert!(work.probe_started_at.is_none());
        assert_eq!(work.active, 1);
        drop(excess);
        let work = snapshot();
        assert_eq!(work.active, 0);
        assert!(work.last_activity_end_at.is_some());

        let next = make_task();
        next.start();
        let work = snapshot();
        assert!(work.probe_started_at.is_none());
        assert_eq!(work.active, 1);
        assert_eq!(work.local_running, 0);
        next.start_local(); // a real local execution (including fallback)
        let started = snapshot().probe_started_at.unwrap();
        drop(next);
        let work = snapshot();
        assert_eq!(work.probe_started_at, Some(started));
        assert_eq!(work.local_running, 0);
        assert_eq!(work.active, 0);
        assert!(work.last_activity_end_at.unwrap() >= started);
        observer.set_proposed_limit(2, true);
        assert!(snapshot().probe_started_at.is_none());
    }

    #[test]
    fn test_local_compaction_admission_ignores_late_start_and_idle_probe_time() {
        let observer = Arc::new(CompactionObserver::new(
            LocalCompactionAdmissionMode::Enforce,
        ));
        let make_task = || {
            let (_, generation) = observer.limit_and_generation();
            ObservedCompaction::new(observer.clone(), CompactionRoute::Local { generation })
        };
        observer.set_proposed_limit(1, true);
        let delayed = make_task();
        observer.set_proposed_limit(0, true);
        observer.set_proposed_limit(1, true);
        delayed.start_local();
        assert!(
            observer
                .snapshot(Instant::now(), 0, false, 0)
                .probe_started_at
                .is_none()
        );
        drop(delayed);

        let current = make_task();
        current.start_local();
        drop(current);
        let finished = observer.snapshot(Instant::now(), 0, false, 0);
        assert!(finished.probe_started_at.is_some());
        let after_idle = observer.snapshot(Instant::now() + Duration::from_secs(180), 0, false, 0);
        assert_eq!(finished.probe_active_for, after_idle.probe_active_for);
    }

    #[test]
    fn test_local_compaction_admission_waits_for_detached_io_after_an_error() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let observer = Arc::new(CompactionObserver::new(
                LocalCompactionAdmissionMode::Enforce,
            ));
            observer.set_proposed_limit(1, true);
            let (_, generation) = observer.limit_and_generation();
            let work =
                ObservedCompaction::new(observer.clone(), CompactionRoute::Local { generation });
            let (release, blocked) = tokio::sync::oneshot::channel::<()>();
            let (started, waiting) = tokio::sync::oneshot::channel::<()>();
            let mut compaction = std::pin::pin!(work.run(async {
                OBSERVED_COMPACTION.with(ObservedCompaction::start_local);
                drop(spawn_compaction_io(&rt, async move {
                    started.send(()).unwrap();
                    blocked.await.unwrap();
                }));
                Err::<(), _>("failed after starting IO")
            }));
            assert!(futures::poll!(&mut compaction).is_pending());
            waiting.await.unwrap();
            assert_eq!(
                observer.snapshot(Instant::now(), 0, false, 0).local_running,
                1
            );
            release.send(()).unwrap();
            assert_eq!(compaction.await, Err("failed after starting IO"));
            assert_eq!(
                observer.snapshot(Instant::now(), 0, false, 0).local_running,
                0
            );
        });
    }
}
