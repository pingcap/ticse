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
    collections::{HashMap, hash_map::Entry},
    fmt, mem,
    ops::RangeInclusive,
    sync::Arc,
    time::{Duration, Instant},
};

use crossbeam::channel::{RecvTimeoutError, TryRecvError};
use file_system::IoType;
use kvenginepb as pb;
use rand::Rng;
use slog_global::{error, warn};
use tikv_util::sys::thread::ThreadBuildWrapper;

use super::{CompactionClient, CompactionPriority, RemoteCompactor};
use crate::{
    Engine, Error, IdVer, Result, Shard, is_compaction_change_set,
    metrics::{
        CompactionMetrics, ENGINE_COLUMNAR_SYNC_BYTES_BY_KEYSPACE_TOTAL,
        ENGINE_COLUMNAR_SYNC_BYTES_TOTAL, ENGINE_COMPACTION_RESULT_COUNTER,
    },
    table,
};

impl Engine {
    pub(crate) fn run_compaction(&self, compact_rx: tikv_util::mpsc::Receiver<CompactMsg>) {
        let mut runner = CompactRunner::new(self.clone(), compact_rx);
        runner.run();
        *self.compaction_metrics.lock().unwrap() = CompactionMetrics::default();
    }
}

const MESSAGE_BATCH_SIZE: usize = 64;
const CANDIDATES_PER_SLOT: usize = 2;
const FAST_RETRIES: u64 = 5;
const REMOTE_FAILURE_LIMIT: u8 = 3;
const COOLDOWN_MS: RangeInclusive<u64> = 150_000..=300_000;

#[derive(Debug)]
pub(crate) enum CompactMsg {
    /// Recheck the shard's current cached compaction priority.
    Trigger(IdVer),
    /// Recheck pending work after the compaction routes change.
    RouteChanged,
    Finish(Box<AttemptFinish>),
    /// A compaction ChangeSet was applied or rejected. The cached priority has
    /// already been refreshed.
    Applied(IdVer),
    /// Retire the local job and barrier on deactivation or version replacement.
    Clear(IdVer),
    /// Fence new attempts behind ChangeSets scheduled by the activating
    /// replica.
    Activate {
        id_ver: IdVer,
        pause_until: Option<u64>,
    },
    /// Recheck the current recovery mode and whitelist.
    UnblockKeyspace,
    Stop,
}

#[derive(Default)]
struct ShardEntry {
    pause_until: Option<u64>,
    phase: Phase,
}

#[derive(Default)]
enum Phase {
    #[default]
    Idle,
    Pending(Job),
    Running {
        id: u64,
        meta_seq: u64,
        job: Job,
        remote: bool,
    },
    Draining {
        id: u64,
        remote: bool,
    },
    AwaitApply,
}

#[derive(PartialEq, Eq)]
enum DemandChange {
    Unchanged,
    Updated,
    NewOperation,
}

impl ShardEntry {
    fn is_empty(&self) -> bool {
        matches!(self.phase, Phase::Idle) && self.pause_until.is_none()
    }

    fn can_reconcile_demand(&self) -> bool {
        matches!(self.phase, Phase::Idle | Phase::Pending(_))
    }

    // Use the same operation identity for triggers, selection and completion.
    // The cached priority can change without restarting the retry budget.
    fn reconcile(&mut self, shard: Option<&Shard>) -> DemandChange {
        if !self.can_reconcile_demand() {
            return DemandChange::Unchanged;
        }
        let resumed = self
            .pause_until
            .is_some_and(|seq| shard.is_some_and(|shard| shard.get_meta_sequence() >= seq));
        if resumed {
            self.pause_until = None;
        }

        let demand = shard
            .filter(|shard| shard.ready_to_compact())
            .and_then(|shard| {
                shard
                    .get_compaction_priority()
                    .filter(|priority| {
                        !matches!(priority, CompactionPriority::ColumnarMajor { .. })
                            || shard.opt.build_columnar()
                    })
                    .map(|priority| (shard, priority))
            });
        match (&mut self.phase, demand) {
            (Phase::Pending(job), Some((shard, priority)))
                if job.priority.same_operation(&priority) =>
            {
                let score_changed = job.priority.score() != priority.score();
                job.priority = priority;
                if job.retry.refresh_schema_wait(shard) || score_changed || resumed {
                    DemandChange::Updated
                } else {
                    DemandChange::Unchanged
                }
            }
            (_, Some((_, priority))) => {
                let queued_at = self
                    .pending()
                    .map_or_else(Instant::now, |job| job.queued_at);
                self.phase = Phase::Pending(Job::new(priority, queued_at));
                DemandChange::NewOperation
            }
            (Phase::Pending(_), None) => {
                self.phase = Phase::Idle;
                DemandChange::Updated
            }
            _ if resumed => DemandChange::Updated,
            _ => DemandChange::Unchanged,
        }
    }

    fn pending(&self) -> Option<&Job> {
        match &self.phase {
            Phase::Pending(job) => Some(job),
            _ => None,
        }
    }
}

struct Job {
    priority: CompactionPriority,
    retry: Retry,
    queued_at: Instant,
}

impl Job {
    fn new(priority: CompactionPriority, queued_at: Instant) -> Self {
        Self {
            priority,
            retry: Retry::default(),
            queued_at,
        }
    }
}

#[derive(Default)]
enum RetryRoute {
    #[default]
    Fresh,
    Remote {
        preferred: Option<RemoteCompactor>,
    },
    LocalFallback,
}

#[derive(Default)]
struct Retry {
    failures: u64,
    ready_at: Option<Instant>,
    schema_version: Option<i64>,
    route: RetryRoute,
    remote_failures: Vec<(RemoteCompactor, u8)>,
    incompatible_until: Vec<(RemoteCompactor, Instant)>,
}

impl Retry {
    fn refresh_schema_wait(&mut self, shard: &Shard) -> bool {
        if self
            .schema_version
            .is_some_and(|ver| ver != current_schema_version(shard))
        {
            self.schema_version = None;
            self.ready_at = None;
            return true;
        }
        false
    }

    fn record_remote_failure(
        &mut self,
        client: &CompactionClient,
        remote: &RemoteCompactor,
    ) -> bool {
        if remote.permanent {
            return false;
        }
        if let Some((idx, (_, count))) = self
            .remote_failures
            .iter_mut()
            .enumerate()
            .find(|(_, (worker, _))| worker == remote)
        {
            *count = count.saturating_add(1);
            if *count == REMOTE_FAILURE_LIMIT {
                self.remote_failures.swap_remove(idx);
                client.remove_registered_compactor(&remote.remote_url);
                return true;
            }
        } else {
            self.remote_failures.push((remote.clone(), 1));
        }
        false
    }

    fn probe_at(&self, remote: &RemoteCompactor) -> Option<Instant> {
        self.incompatible_until
            .iter()
            .find(|(worker, _)| worker.remote_url == remote.remote_url)
            .map(|(_, deadline)| *deadline)
    }

    fn admission(
        &self,
        client: &CompactionClient,
        now: Instant,
        local_first: bool,
        local_available: bool,
    ) -> Admission {
        let delay = self.ready_at.filter(|deadline| *deadline > now);
        if (local_first && local_available) || matches!(self.route, RetryRoute::LocalFallback) {
            return if local_available {
                Admission::after(delay)
            } else {
                Admission::Gated
            };
        }

        let routes = client.remote_compactors.lock().unwrap();
        if matches!(self.route, RetryRoute::Fresh) {
            return if routes.has_eligible_compactor() || local_available {
                Admission::after(delay)
            } else {
                Admission::Gated
            };
        }

        let mut next_probe = None;
        for remote in routes.eligible() {
            let Some(probe) = self.probe_at(remote).filter(|probe| *probe > now) else {
                return Admission::after(delay);
            };
            keep_earliest(&mut next_probe, probe);
        }
        if client.allow_fallback_local && local_available {
            return Admission::after(delay);
        }
        match next_probe {
            Some(probe) => Admission::At(delay.map_or(probe, |deadline| deadline.max(probe))),
            None => Admission::Gated,
        }
    }

    // Admission reserves a location. Selecting a worker later, at the first
    // RPC, avoids rotating endpoints for metadata-only attempts.
    fn destination(
        &mut self,
        client: &CompactionClient,
        now: Instant,
        local_first: bool,
        local_available: bool,
    ) -> Option<Option<RemoteSelection>> {
        if (local_first && local_available) || matches!(self.route, RetryRoute::LocalFallback) {
            return local_available.then_some(None);
        }
        let routes = client.remote_compactors.lock().unwrap();
        match &self.route {
            RetryRoute::Fresh => {
                if routes.has_eligible_compactor() {
                    Some(Some(RemoteSelection::default()))
                } else {
                    local_available.then_some(None)
                }
            }
            RetryRoute::Remote { preferred } => {
                if routes
                    .eligible()
                    .any(|remote| self.probe_at(remote).is_none_or(|probe| probe <= now))
                {
                    self.incompatible_until
                        .retain(|(_, deadline)| *deadline > now);
                    Some(Some(RemoteSelection {
                        preferred: preferred.clone(),
                        incompatible_until: self.incompatible_until.clone(),
                    }))
                } else if client.allow_fallback_local && local_available {
                    self.route = RetryRoute::LocalFallback;
                    Some(None)
                } else {
                    None
                }
            }
            RetryRoute::LocalFallback => unreachable!(),
        }
    }

    fn fail(
        &mut self,
        client: &CompactionClient,
        finish: &AttemptFinish,
        reason: Failure,
        jitter: fn(RangeInclusive<u64>) -> u64,
    ) {
        let now = finish.finished_at;
        self.failures = self.failures.saturating_add(1);
        self.schema_version = match reason {
            Failure::Schema(version) => Some(version),
            _ => None,
        };
        if finish.assigned_remote {
            let mut preferred = match &self.route {
                RetryRoute::Remote { preferred } => preferred.clone(),
                _ => finish.destination.clone(),
            };
            if let Some(remote) = finish.destination.as_ref().filter(|_| finish.remote_failed) {
                preferred = match reason {
                    Failure::Error if !self.record_remote_failure(client, remote) => {
                        Some(remote.clone())
                    }
                    Failure::Busy | Failure::Incompatible | Failure::Error => None,
                    _ => preferred,
                };
            }
            self.route = RetryRoute::Remote { preferred };

            if matches!(reason, Failure::Incompatible) {
                self.ready_at = None;
                if client.allow_fallback_local {
                    self.route = RetryRoute::LocalFallback;
                } else {
                    let remote = finish.destination.as_ref().unwrap();
                    self.incompatible_until
                        .retain(|(worker, _)| worker.remote_url != remote.remote_url);
                    self.incompatible_until.push((
                        remote.clone(),
                        now + Duration::from_millis(jitter(COOLDOWN_MS)),
                    ));
                }
                return;
            }
            if client.allow_fallback_local && self.failures >= FAST_RETRIES {
                self.route = RetryRoute::LocalFallback;
            }
        }

        let bounds = match self.failures {
            1 => 1_000..=2_000,
            2 => 2_000..=4_000,
            3 => 4_000..=8_000,
            4 | FAST_RETRIES => 5_000..=10_000,
            _ => COOLDOWN_MS,
        };
        self.ready_at = Some(now + Duration::from_millis(jitter(bounds)));
        if self.failures > FAST_RETRIES && finish.remote_failed {
            ENGINE_COMPACTION_RESULT_COUNTER
                .with_label_values(&["remote_failure_cooldown"])
                .inc();
        }
    }
}

#[derive(Clone, Copy)]
enum Failure {
    Error,
    Busy,
    Incompatible,
    Schema(i64),
    Empty,
    Aborted,
}

enum Admission {
    Ready,
    At(Instant),
    Gated,
}

impl Admission {
    fn after(deadline: Option<Instant>) -> Self {
        deadline.map_or(Self::Ready, Self::At)
    }

    fn update_wakeup(self, wakeup: &mut Option<Instant>) {
        if let Self::At(deadline) = self {
            keep_earliest(wakeup, deadline);
        }
    }
}

fn keep_earliest(wakeup: &mut Option<Instant>, deadline: Instant) {
    *wakeup = Some(wakeup.map_or(deadline, |prior| prior.min(deadline)));
}

fn current_schema_version(shard: &Shard) -> i64 {
    shard
        .get_schema_file()
        .map_or(0, |schema| schema.get_version())
}

fn is_compaction_blocked(shard: &Shard) -> bool {
    recovery::is_in_recovery_mode() && !recovery::in_white_list(shard.keyspace_id)
}

#[derive(Default)]
struct RemoteSelection {
    preferred: Option<RemoteCompactor>,
    incompatible_until: Vec<(RemoteCompactor, Instant)>,
}

impl RemoteSelection {
    fn select(&self, client: &CompactionClient) -> Option<RemoteCompactor> {
        if self.incompatible_until.is_empty() {
            return client.select_remote_compactor(self.preferred.as_ref());
        }
        let now = Instant::now();
        client
            .remote_compactors
            .lock()
            .unwrap()
            .select_where(self.preferred.as_ref(), |remote| {
                !self.incompatible_until.iter().any(|(worker, deadline)| {
                    worker.remote_url == remote.remote_url && *deadline > now
                })
            })
    }
}

enum AttemptOutcome {
    Stale,
    Aborted,
    Executed(Option<Result<pb::ChangeSet>>),
}

pub(crate) struct AttemptFinish {
    id: u64,
    shard: Arc<Shard>,
    outcome: AttemptOutcome,
    assigned_remote: bool,
    destination: Option<RemoteCompactor>,
    remote_failed: bool,
    schema_version: i64,
    columnar_gc_schema: Option<(i64, u64)>,
    finished_at: Instant,
}

impl fmt::Debug for AttemptFinish {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AttemptFinish")
            .field("id", &self.id)
            .field("shard", &self.shard.id_ver())
            .finish_non_exhaustive()
    }
}

pub(super) struct RemoteRoute {
    remote: Option<RemoteSelection>,
    destination: RefCell<Option<RemoteCompactor>>,
    pub(super) remote_failed: Cell<bool>,
}

tokio::task_local! {
    // The runner reserves a location; the first RPC chooses an endpoint.
    // Restore runs outside the background scheduler.
    pub(super) static BACKGROUND_COMPACTION: RemoteRoute;
}

impl RemoteRoute {
    fn new(remote: Option<RemoteSelection>) -> Self {
        Self {
            remote,
            destination: RefCell::new(None),
            remote_failed: Cell::new(false),
        }
    }

    pub(super) fn select_remote(
        &self,
        client: &CompactionClient,
    ) -> Result<Option<RemoteCompactor>> {
        let Some(selection) = &self.remote else {
            return Ok(None);
        };
        let mut destination = self.destination.borrow_mut();
        if destination.is_none() {
            *destination = Some(
                selection
                    .select(client)
                    .ok_or(Error::RemoteCompactorUnavailable)?,
            );
        }
        Ok(destination.clone())
    }
}

/// Owns an attempt's completion from before spawn until the future is dropped.
struct FinishGuard<F: FnOnce(AttemptFinish)> {
    completion: Option<(AttemptFinish, F)>,
}

impl<F: FnOnce(AttemptFinish)> FinishGuard<F> {
    fn new(finish: AttemptFinish, send_finish: F) -> Self {
        Self {
            completion: Some((finish, send_finish)),
        }
    }

    fn finish_mut(&mut self) -> &mut AttemptFinish {
        &mut self.completion.as_mut().unwrap().0
    }
}

impl<F: FnOnce(AttemptFinish)> Drop for FinishGuard<F> {
    fn drop(&mut self) {
        let (mut finish, send_finish) = self.completion.take().unwrap();
        // Tokio drops the inner future inside its task-local scope, including
        // cancellation before polling. Always send completion even if the
        // scope is unavailable during teardown.
        if let Ok((destination, remote_failed)) = BACKGROUND_COMPACTION
            .try_with(|route| (route.destination.take(), route.remote_failed.get()))
        {
            finish.destination = destination;
            finish.remote_failed = remote_failed;
        }
        finish.finished_at = Instant::now();
        send_finish(finish);
    }
}

struct Candidate {
    id_ver: IdVer,
    score: f64,
}

struct CompactRunner {
    engine: Engine,
    rx: tikv_util::mpsc::Receiver<CompactMsg>,
    entries: HashMap<IdVer, ShardEntry>,
    occupied_slots: usize,
    occupied_local_slots: usize,
    local_limit: Option<usize>,
    attempt_id: u64,
    candidates: Vec<Candidate>,
    jitter: fn(RangeInclusive<u64>) -> u64,
    thread_pool: tokio::runtime::Runtime,
    #[cfg(test)]
    recorded_attempts: Option<Vec<AttemptFinish>>,
    #[cfg(test)]
    shard_lookups: usize,
}

impl CompactRunner {
    fn new(engine: Engine, rx: tikv_util::mpsc::Receiver<CompactMsg>) -> Self {
        let total_limit = engine.opts.num_compactors;
        let local_limit = engine.opts.num_local_compactors.map(|limit| {
            let requested = limit.get();
            if requested > total_limit {
                warn!("kvengine.num-local-compactors exceeds the total compaction limit";
                    "requested" => requested, "total" => total_limit);
            }
            requested.min(total_limit)
        });
        let thread_pool = tokio::runtime::Builder::new_multi_thread()
            .thread_name("compact-runner")
            .worker_threads(engine.opts.num_compactors)
            .enable_all()
            .after_start_wrapper(|| file_system::set_io_type(IoType::Compaction))
            .before_stop_wrapper(|| {})
            .build()
            .unwrap();
        Self {
            engine,
            rx,
            entries: HashMap::default(),
            occupied_slots: 0,
            occupied_local_slots: 0,
            local_limit,
            attempt_id: 0,
            candidates: Vec::new(),
            jitter: |bounds| rand::thread_rng().gen_range(bounds),
            thread_pool,
            #[cfg(test)]
            recorded_attempts: None,
            #[cfg(test)]
            shard_lookups: 0,
        }
    }

    fn run(&mut self) {
        let mut wakeup: Option<Instant> = None;
        loop {
            let first = if let Some(deadline) = wakeup {
                match self
                    .rx
                    .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                {
                    Ok(msg) => Some(msg),
                    Err(RecvTimeoutError::Timeout) => None,
                    Err(RecvTimeoutError::Disconnected) => return,
                }
            } else {
                match self.rx.recv() {
                    Ok(msg) => Some(msg),
                    Err(_) => return,
                }
            };

            let mut changed = false;
            if let Some(msg) = first {
                let Some(first_changed) = self.handle_message(msg) else {
                    return;
                };
                changed = first_changed;
            }
            for _ in 1..MESSAGE_BATCH_SIZE {
                match self.rx.try_recv() {
                    Ok(msg) => {
                        let Some(message_changed) = self.handle_message(msg) else {
                            return;
                        };
                        changed |= message_changed;
                    }
                    Err(TryRecvError::Empty) => break,
                    Err(TryRecvError::Disconnected) => return,
                }
            }
            let now = Instant::now();
            let due = wakeup.is_some_and(|deadline| deadline <= now);
            wakeup = self.schedule_if_needed(changed, wakeup, now);
            if changed || due {
                self.publish_metrics();
            }
        }
    }

    fn handle_message(&mut self, msg: CompactMsg) -> Option<bool> {
        Some(match msg {
            CompactMsg::Trigger(id_ver) => self.trigger(id_ver),
            CompactMsg::RouteChanged | CompactMsg::UnblockKeyspace => true,
            CompactMsg::Finish(finish) => self.finish(*finish),
            CompactMsg::Applied(id_ver) => self.applied(id_ver),
            CompactMsg::Clear(id_ver) => self.clear(id_ver),
            CompactMsg::Activate {
                id_ver,
                pause_until,
            } => self.activate(id_ver, pause_until),
            CompactMsg::Stop => return None,
        })
    }

    fn schedule_if_needed(
        &mut self,
        changed: bool,
        wakeup: Option<Instant>,
        now: Instant,
    ) -> Option<Instant> {
        if self.is_full() {
            return None;
        }
        if !changed && wakeup.is_none_or(|deadline| deadline > now) {
            return wakeup;
        }
        let (mut wakeup, omitted) = self.collect_candidates(now);
        self.dispatch_candidates(now, &mut wakeup);
        if self.is_full() {
            None
        } else if omitted {
            Some(now)
        } else {
            wakeup
        }
    }

    fn publish_metrics(&self) {
        let mut snapshot = CompactionMetrics {
            running: self.occupied_slots,
            assigned_remote: self.occupied_slots - self.occupied_local_slots,
            ..Default::default()
        };
        for job in self.entries.values().filter_map(ShardEntry::pending) {
            snapshot.pending += 1;
            keep_earliest(&mut snapshot.oldest_pending, job.queued_at);
        }
        *self.engine.compaction_metrics.lock().unwrap() = snapshot;
    }

    fn local_available(&self) -> bool {
        self.occupied_local_slots < self.local_limit.unwrap_or(self.engine.opts.num_compactors)
    }

    fn lookup(&mut self, id_ver: IdVer) -> Option<Arc<Shard>> {
        #[cfg(test)]
        {
            self.shard_lookups += 1;
        }
        self.engine.get_shard_with_ver(id_ver.id, id_ver.ver).ok()
    }

    fn trigger(&mut self, id_ver: IdVer) -> bool {
        if self
            .entries
            .get(&id_ver)
            .is_some_and(|entry| !entry.can_reconcile_demand())
        {
            return false;
        }
        let shard = self.lookup(id_ver);
        self.reconcile_demand(id_ver, shard.as_deref())
    }

    fn reconcile_demand(&mut self, id_ver: IdVer, shard: Option<&Shard>) -> bool {
        match self.entries.entry(id_ver) {
            Entry::Occupied(mut slot) => {
                let changed = slot.get_mut().reconcile(shard);
                if slot.get().is_empty() {
                    slot.remove();
                }
                changed != DemandChange::Unchanged
            }
            Entry::Vacant(slot) => {
                let mut entry = ShardEntry::default();
                entry.reconcile(shard);
                if entry.is_empty() {
                    false
                } else {
                    slot.insert(entry);
                    true
                }
            }
        }
    }

    fn activate(&mut self, id_ver: IdVer, pause_until: Option<u64>) -> bool {
        let Some(shard) = self.lookup(id_ver) else {
            return false;
        };
        let Some(entry) = self.entries.get_mut(&id_ver) else {
            if let Some(seq) = pause_until.filter(|seq| *seq > shard.get_meta_sequence()) {
                self.entries.insert(
                    id_ver,
                    ShardEntry {
                        pause_until: Some(seq),
                        phase: Phase::Idle,
                    },
                );
                return true;
            }
            return false;
        };
        let barrier = entry.pause_until.max(pause_until);
        let invalidated = match &entry.phase {
            Phase::Running {
                id,
                meta_seq,
                remote,
                ..
            } if barrier.is_some_and(|seq| seq > *meta_seq) => {
                entry.phase = Phase::Draining {
                    id: *id,
                    remote: *remote,
                };
                shard.set_compacting(false);
                true
            }
            _ => false,
        };
        let remaining = barrier.filter(|seq| *seq > shard.get_meta_sequence());
        let changed = entry.pause_until != remaining || invalidated;
        entry.pause_until = remaining;
        if entry.is_empty() {
            self.entries.remove(&id_ver);
        }
        changed
    }

    fn clear(&mut self, id_ver: IdVer) -> bool {
        let Entry::Occupied(mut slot) = self.entries.entry(id_ver) else {
            return false;
        };
        let entry = slot.get_mut();
        let had_pause = entry.pause_until.take().is_some();
        match entry.phase {
            Phase::Running { id, remote, .. } => {
                entry.phase = Phase::Draining { id, remote };
            }
            Phase::Draining { .. } => return had_pause,
            _ => {
                slot.remove();
            }
        }
        if let Ok(shard) = self.engine.get_shard_with_ver(id_ver.id, id_ver.ver) {
            shard.set_compacting(false);
        }
        true
    }

    fn applied(&mut self, id_ver: IdVer) -> bool {
        let live = self.engine.get_shard(id_ver.id);
        let live_matches = live.as_ref().is_some_and(|shard| shard.id_ver() == id_ver);
        let mut released = false;
        if let Some(entry) = self.entries.get_mut(&id_ver) {
            if matches!(entry.phase, Phase::AwaitApply) {
                entry.phase = Phase::Idle;
                released = true;
                if let Some(shard) = live.as_ref().filter(|_| live_matches) {
                    shard.set_compacting(false);
                }
            }
            if !live_matches && matches!(entry.phase, Phase::Idle) {
                self.entries.remove(&id_ver);
            }
        }
        let changed = live.is_some_and(|shard| self.reconcile_demand(shard.id_ver(), Some(&shard)));
        released || changed
    }

    fn is_full(&self) -> bool {
        self.occupied_slots == self.engine.opts.num_compactors
    }

    fn collect_candidates(&mut self, now: Instant) -> (Option<Instant>, bool) {
        let limit = CANDIDATES_PER_SLOT * (self.engine.opts.num_compactors - self.occupied_slots);
        debug_assert!(limit > 0 && self.candidates.is_empty());
        let mut wakeup = None;
        let mut omitted = false;
        let local_first = self.local_limit.is_some();
        let local_available = self.local_available();
        let engine = &self.engine;
        let client = &engine.comp_client;
        #[cfg(test)]
        let lookups = &mut self.shard_lookups;
        let candidates = &mut self.candidates;
        self.entries.retain(|id_ver, entry| {
            if entry.pending().is_none() {
                return true;
            }
            #[cfg(test)]
            {
                *lookups += 1;
            }
            let shard = engine.get_shard_with_ver(id_ver.id, id_ver.ver).ok();
            entry.reconcile(shard.as_deref());
            if let (Some(job), Some(shard)) = (entry.pending(), shard) {
                if entry.pause_until.is_none() && !is_compaction_blocked(&shard) {
                    let admission = job
                        .retry
                        .admission(client, now, local_first, local_available);
                    if matches!(admission, Admission::Ready) {
                        omitted |= retain_candidate(
                            candidates,
                            limit,
                            Candidate {
                                id_ver: *id_ver,
                                score: job.priority.score(),
                            },
                        );
                    } else {
                        admission.update_wakeup(&mut wakeup);
                    }
                }
            }
            !entry.is_empty()
        });
        (wakeup, omitted)
    }

    fn dispatch_candidates(&mut self, now: Instant, wakeup: &mut Option<Instant>) {
        for index in 0..self.candidates.len() {
            if self.is_full() {
                break;
            }
            let id_ver = self.candidates[index].id_ver;
            self.try_dispatch(id_ver, now, wakeup);
        }
        self.candidates.clear();
    }

    fn try_dispatch(&mut self, id_ver: IdVer, now: Instant, wakeup: &mut Option<Instant>) {
        let local_first = self.local_limit.is_some();
        let local_available = self.local_available();
        let shard = self.lookup(id_ver);
        let entry = self.entries.get_mut(&id_ver).unwrap();
        let change = entry.reconcile(shard.as_deref());
        let Some(shard) = shard else {
            if entry.is_empty() {
                self.entries.remove(&id_ver);
            }
            return;
        };
        if entry.is_empty() {
            self.entries.remove(&id_ver);
            return;
        }
        if change == DemandChange::NewOperation {
            // Let the replacement compete at its own score.
            *wakeup = Some(now);
            return;
        }
        if entry.pause_until.is_some() || is_compaction_blocked(&shard) {
            return;
        }
        let Phase::Pending(job) = &mut entry.phase else {
            return;
        };
        let client = &self.engine.comp_client;
        let admission = job
            .retry
            .admission(client, now, local_first, local_available);
        if !matches!(admission, Admission::Ready) {
            admission.update_wakeup(wakeup);
            return;
        }
        let Some(destination) = job
            .retry
            .destination(client, now, local_first, local_available)
        else {
            job.retry
                .admission(client, now, local_first, local_available)
                .update_wakeup(wakeup);
            return;
        };
        let Phase::Pending(job) = mem::take(&mut entry.phase) else {
            unreachable!();
        };
        self.attempt_id += 1;
        let id = self.attempt_id;
        let priority = job.priority.clone();
        let remote = destination.is_some();
        entry.phase = Phase::Running {
            id,
            meta_seq: shard.get_meta_sequence(),
            job,
            remote,
        };
        self.occupied_slots += 1;
        if !remote {
            self.occupied_local_slots += 1;
        }
        shard.set_compacting(true);
        self.spawn(id, shard, priority, destination);
    }

    fn spawn(
        &mut self,
        id: u64,
        shard: Arc<Shard>,
        priority: CompactionPriority,
        destination: Option<RemoteSelection>,
    ) {
        #[cfg(test)]
        if let Some(attempts) = &mut self.recorded_attempts {
            let client = &self.engine.comp_client;
            attempts.push(AttemptFinish {
                id,
                schema_version: current_schema_version(&shard),
                columnar_gc_schema: None,
                finished_at: Instant::now(),
                shard,
                outcome: AttemptOutcome::Aborted,
                assigned_remote: destination.is_some(),
                destination: destination.as_ref().and_then(|route| route.select(client)),
                remote_failed: false,
            });
            return;
        }
        let id_ver = shard.id_ver();
        let engine = self.engine.clone();
        let finish = AttemptFinish {
            id,
            shard,
            outcome: AttemptOutcome::Aborted,
            assigned_remote: destination.is_some(),
            destination: None,
            remote_failed: false,
            schema_version: 0,
            columnar_gc_schema: None,
            finished_at: Instant::now(),
        };
        let mut guard = FinishGuard::new(finish, {
            let engine = engine.clone();
            move |finish| engine.send_compact_msg(CompactMsg::Finish(Box::new(finish)))
        });
        self.thread_pool
            .spawn(tikv_util::init_task_local(BACKGROUND_COMPACTION.scope(
                RemoteRoute::new(destination),
                async move {
                    tikv_util::set_current_region(id_ver.id);
                    let finish = guard.finish_mut();
                    finish.outcome = execute_attempt(
                        &engine,
                        &finish.shard,
                        &priority,
                        &mut finish.schema_version,
                        &mut finish.columnar_gc_schema,
                    )
                    .await;
                },
            )));
    }

    fn finish(&mut self, mut finish: AttemptFinish) -> bool {
        let id_ver = finish.shard.id_ver();
        let Some(entry) = self.entries.get(&id_ver) else {
            return false;
        };
        let remote = match entry.phase {
            Phase::Running { id, remote, .. } | Phase::Draining { id, remote }
                if id == finish.id =>
            {
                remote
            }
            _ => return false,
        };
        self.occupied_slots -= 1;
        if !remote {
            self.occupied_local_slots -= 1;
        }
        let mut entry = self.entries.remove(&id_ver).unwrap();
        let phase = mem::take(&mut entry.phase);
        let shard = self.lookup(id_ver);
        let current = shard
            .as_ref()
            .is_some_and(|shard| Arc::ptr_eq(shard, &finish.shard));
        match phase {
            Phase::Draining { .. } => {
                finish.shard.set_compacting(false);
                entry.reconcile(shard.as_deref());
            }
            Phase::Running { mut job, .. } => {
                job.queued_at = finish.finished_at;
                entry.phase = Phase::Pending(job);
                if current
                    && finish.shard.ready_to_compact()
                    && !is_compaction_blocked(&finish.shard)
                {
                    if let AttemptOutcome::Executed(Some(Ok(result))) = &finish.outcome {
                        if (result.shard_id, result.shard_ver) == (id_ver.id, id_ver.ver)
                            && is_compaction_change_set(result)
                        {
                            let AttemptOutcome::Executed(Some(Ok(result))) =
                                mem::replace(&mut finish.outcome, AttemptOutcome::Stale)
                            else {
                                unreachable!();
                            };
                            entry.phase = Phase::AwaitApply;
                            self.entries.insert(id_ver, entry);
                            self.publish_result(&finish, result);
                            return true;
                        }
                    }
                    finish.shard.set_compacting(false);
                    self.finish_without_output(&mut entry, finish);
                } else {
                    finish.shard.set_compacting(false);
                    if !current {
                        entry.phase = Phase::Idle;
                    }
                    entry.reconcile(shard.as_deref());
                }
            }
            _ => unreachable!(),
        }
        if !entry.is_empty() {
            self.entries.insert(id_ver, entry);
        }
        true
    }

    fn finish_without_output(&self, entry: &mut ShardEntry, mut finish: AttemptFinish) {
        let shard = &finish.shard;
        let outcome = mem::replace(&mut finish.outcome, AttemptOutcome::Stale);
        let (label, reason) = match outcome {
            AttemptOutcome::Stale
            | AttemptOutcome::Executed(Some(Err(Error::RemoteCompactorUnavailable))) => {
                entry.reconcile(Some(shard));
                return;
            }
            AttemptOutcome::Aborted => {
                warn!("{} compaction worker exited without a result", shard.tag());
                ("failure", Some(Failure::Aborted))
            }
            AttemptOutcome::Executed(None) => {
                self.engine.refresh_cached_shard_states(shard);
                ("empty", Some(Failure::Empty))
            }
            AttemptOutcome::Executed(Some(Ok(_))) => {
                error!("{} compaction returned an invalid ChangeSet", shard.tag());
                ("failure", Some(Failure::Aborted))
            }
            AttemptOutcome::Executed(Some(Err(err))) => {
                warn!("{} compaction attempt failed: {}", shard.tag(), err);
                match err {
                    Error::FallbackLocalCompactorDisabled => ("local_compaction_disabled", None),
                    Error::CompactionNotRetryable(_) => ("not_retryable", None),
                    Error::TableError(table::Error::SchemaOutOfDate(info)) => {
                        let version = if info.schema_ver > 0 {
                            shard.set_outdated_schema_ver(info.schema_ver);
                            info.schema_ver
                        } else {
                            finish.schema_version
                        };
                        self.engine.refresh_cached_shard_states(shard);
                        ("schema_out_of_date", Some(Failure::Schema(version)))
                    }
                    Error::IncompatibleRemoteCompactor { .. } if finish.remote_failed => {
                        ("failure", Some(Failure::Incompatible))
                    }
                    Error::RemoteCompactorIsBusy(_) => ("failure", Some(Failure::Busy)),
                    _ => ("failure", Some(Failure::Error)),
                }
            }
        };
        if !finish.remote_failed || label != "failure" {
            ENGINE_COMPACTION_RESULT_COUNTER
                .with_label_values(&[label])
                .inc();
        }
        // L2 GC is selected by the periodic collector. Drop failed demand
        // until the next tick without clearing a newer priority.
        if let Some(job) = entry
            .pending()
            .filter(|job| matches!(job.priority, CompactionPriority::ColumnarL2Gc { .. }))
        {
            let mut priority = shard.compaction_priority.write().unwrap();
            if priority
                .as_ref()
                .is_some_and(|current| job.priority.same_operation(current))
            {
                *priority = None;
            }
        }
        if entry.reconcile(Some(shard)) == DemandChange::NewOperation {
            return;
        }
        let Phase::Pending(job) = &mut entry.phase else {
            return;
        };
        if let Some(reason) = reason {
            job.retry
                .fail(&self.engine.comp_client, &finish, reason, self.jitter);
            job.retry.refresh_schema_wait(shard);
        } else {
            entry.phase = Phase::Idle;
        }
    }

    fn publish_result(&self, finish: &AttemptFinish, result: pb::ChangeSet) {
        let shard = &finish.shard;
        ENGINE_COMPACTION_RESULT_COUNTER
            .with_label_values(&["success"])
            .inc();
        let bytes = result.get_columnar_compaction().converted_kv_bytes;
        if bytes != 0 {
            ENGINE_COLUMNAR_SYNC_BYTES_TOTAL.inc_by(bytes);
            if self.engine.opts.enable_columnar_sync_keyspace_metrics {
                ENGINE_COLUMNAR_SYNC_BYTES_BY_KEYSPACE_TOTAL
                    .with_label_values(&[&shard.keyspace_id.to_string()])
                    .inc_by(bytes);
            }
        }
        if let Some((version, file_id)) = finish.columnar_gc_schema {
            // A proposal rejection may arrive as soon as the listener sees the result.
            shard.set_pending_columnar_gc(Some((finish.id, version, file_id)));
            self.engine
                .meta_change_listener
                .on_columnar_gc(result, finish.id);
        } else {
            self.engine.handle_compact_response(result);
        }
    }
}

// Returns true when an eligible job was displaced or fell below the cutoff.
fn retain_candidate(candidates: &mut Vec<Candidate>, limit: usize, candidate: Candidate) -> bool {
    let omitted = candidates.len() == limit;
    if omitted {
        if candidate.score <= candidates.last().unwrap().score {
            return true;
        }
        candidates.pop();
    }
    let pos = candidates.partition_point(|other| other.score >= candidate.score);
    candidates.insert(pos, candidate);
    omitted
}

async fn execute_attempt(
    engine: &Engine,
    shard: &Arc<Shard>,
    selected: &CompactionPriority,
    schema_version: &mut i64,
    columnar_gc_schema: &mut Option<(i64, u64)>,
) -> AttemptOutcome {
    let id_ver = shard.id_ver();
    if !engine
        .get_shard_with_ver(id_ver.id, id_ver.ver)
        .is_ok_and(|current| Arc::ptr_eq(shard, &current))
        || !shard.ready_to_compact()
        || is_compaction_blocked(shard)
    {
        return AttemptOutcome::Stale;
    }
    let Some(priority) = shard
        .get_compaction_priority()
        .filter(|current| selected.same_operation(current))
    else {
        return AttemptOutcome::Stale;
    };
    *schema_version = current_schema_version(shard);
    AttemptOutcome::Executed(
        engine
            .compact_operation(shard, priority, columnar_gc_schema)
            .await,
    )
}

#[cfg(test)]
mod tests;
