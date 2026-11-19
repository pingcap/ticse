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

use super::{
    CompactMsg, CompactRunner, CompactionPriority, Engine, MAJOR_COMPACTION_MIN_REQUEST_VERSION,
    Shard, is_compaction_blocked,
};

// Do not delay real scheduler messages to classify a large shadow backlog.
const MAX_INSPECTED_WAITERS: usize = 64;

/// Evidence owned by this store's runner and compaction client.
#[derive(Debug, Clone, Copy)]
pub struct CompactionObservation {
    /// Lower bound on the number of eligible waiters, capped at N.
    pub eligible_waiting: usize,
    /// Some waiters need normal input preparation before they can be
    /// classified.
    pub unclassified_waiters: bool,
    pub eligible_active: bool,
    pub local_running: usize,
    pub probe_started_at: Option<Instant>,
    pub last_success_at: Option<Instant>,
}

#[derive(Debug, Default)]
struct Activity {
    proposed_limit: usize,
    eligible_active: usize,
    local_running: usize,
    probe_started_at: Option<Instant>,
    last_success_at: Option<Instant>,
}

#[derive(Default)]
pub(super) struct CompactionObserver(Mutex<Activity>);

impl CompactionObserver {
    pub(super) fn snapshot(
        &self,
        eligible_waiting: usize,
        unclassified_waiters: bool,
    ) -> CompactionObservation {
        let activity = self.0.lock().unwrap();
        CompactionObservation {
            eligible_waiting,
            unclassified_waiters,
            eligible_active: activity.eligible_active != 0,
            local_running: activity.local_running,
            probe_started_at: activity.probe_started_at,
            last_success_at: activity.last_success_at,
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

/// Track only scheduled work, and only once it reaches the client. The local
/// part starts at actual execution, including legacy local fallback.
pub(super) struct ObservedCompaction {
    observer: Arc<CompactionObserver>,
    reached_client: Cell<bool>,
    local: Cell<bool>,
}

impl ObservedCompaction {
    pub(super) fn new(observer: Arc<CompactionObserver>) -> Self {
        Self {
            observer,
            reached_client: Cell::new(false),
            local: Cell::new(false),
        }
    }

    pub(super) fn reached_client(&self) -> bool {
        self.reached_client.get()
    }

    pub(super) fn enter_client(&self) {
        if !self.reached_client.replace(true) {
            self.observer.0.lock().unwrap().eligible_active += 1;
        }
    }

    pub(super) fn start_local(&self) {
        debug_assert!(self.reached_client());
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
        if !self.reached_client.get() {
            return;
        }
        let mut activity = self.observer.0.lock().unwrap();
        activity.eligible_active -= 1;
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

    fn waiter_eligibility(&self, shard: &Shard) -> Option<bool> {
        use CompactionPriority::*;

        let Some(priority) = shard.get_compaction_priority() else {
            return Some(false);
        };
        match priority {
            GcLockFile | GcExtraFile | FtsDropIndex { .. } => Some(false),
            L0 { file_candidate, .. } => {
                let data = shard.get_data();
                Some(
                    self.select_l0_move_down(shard, &data, file_candidate)
                        .is_none()
                        && Self::select_l0_rewrite_inputs(shard, &data, file_candidate).is_some(),
                )
            }
            L1Plus {
                cf, level, file_gc, ..
            } => {
                let data = shard.get_data();
                Some(
                    self.select_l1_plus_inputs(shard, &data, cf, level, file_gc)
                        .is_some_and(|selection| !selection.move_down),
                )
            }
            Major { .. } => {
                let data = shard.get_data();
                Some(
                    self.opts.compaction_request_version >= MAJOR_COMPACTION_MIN_REQUEST_VERSION
                        && !data.has_unconverted_l0s()
                        && (!data.l0_tbls.is_empty()
                            || !data.blob_tbl_map.files.is_empty()
                            || data
                                .cfs
                                .iter()
                                .any(|cf| cf.levels.iter().any(|l| !l.tables.is_empty()))),
                )
            }
            ColumnarClear => Some(true),
            L0ToColumnar => Some(
                !shard.get_data().col_levels.unconverted_l0s.is_empty()
                    && shard.get_schema_file().is_some(),
            ),
            ColumnarL1 { .. } => {
                let data = shard.get_data();
                Some(data.schema_file.is_some() && !data.col_levels.levels[1].files.is_empty())
            }
            FtsCreateL0 { col_file_ids, .. } => {
                Some(!col_file_ids.is_empty() && shard.get_schema_file().is_some())
            }
            FtsCompactL2 { file_ids, .. } => Some(file_ids.len() >= 2),
            FtsCleanup {
                l1_file_ids,
                l2_file_ids,
            } => Some(!l1_file_ids.is_empty() || !l2_file_ids.is_empty()),
            // The normal preparation path is authoritative for these; in
            // particular DestroyRange may need to read an SST index. Never
            // prepare speculative I/O or report these as known-empty.
            DestroyRange
            | TruncateTs
            | TrimOverBound
            | ColumnarL0 { .. }
            | ColumnarMajor { .. }
            | UpdateVectorIndex { .. }
            | FtsAddIndex { .. }
            | FtsCompactL0
            | FtsFullCompactL2 { .. } => None,
        }
    }
}

impl CompactRunner {
    pub(super) fn observe(&self) -> Option<CompactionObservation> {
        let observer = self.engine.comp_client.observer.as_ref()?;
        // Reuse side-effect-free selection where possible. Never allocate
        // output IDs or run the actual request preparation for observation.
        let mut eligible_waiting = 0;
        let mut unclassified_waiters = self.pending.len() > MAX_INSPECTED_WAITERS;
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
            {
                continue;
            }
            match self.engine.waiter_eligibility(&shard) {
                Some(true) => {
                    eligible_waiting += 1;
                    if eligible_waiting >= self.engine.opts.num_compactors {
                        break;
                    }
                }
                Some(false) => {}
                None => unclassified_waiters = true,
            }
        }
        Some(observer.snapshot(eligible_waiting, unclassified_waiters))
    }

    pub(super) fn observe_success(&self) {
        if let Some(observer) = &self.engine.comp_client.observer {
            observer.0.lock().unwrap().last_success_at = Some(Instant::now());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_local_compaction_admission_counts_only_new_starts_in_the_added_slot() {
        let observer = Arc::new(CompactionObserver::default());
        let existing = ObservedCompaction::new(observer.clone());
        existing.enter_client();
        existing.start_local();
        observer.set_proposed_limit(1);
        assert!(observer.snapshot(1, false).probe_started_at.is_none());

        // Legacy placement is unchanged even when already above the shadow
        // limit. Neither this start nor finishing the old task exercises K=1.
        let excess = ObservedCompaction::new(observer.clone());
        excess.enter_client();
        excess.start_local();
        assert_eq!(observer.snapshot(1, false).local_running, 2);
        drop(existing);
        assert!(observer.snapshot(1, false).probe_started_at.is_none());
        drop(excess);

        let next = ObservedCompaction::new(observer.clone());
        next.enter_client();
        assert!(observer.snapshot(1, false).probe_started_at.is_none());
        next.start_local(); // a real local execution (including fallback)
        let started = observer.snapshot(1, false).probe_started_at.unwrap();
        drop(next);
        let work = observer.snapshot(1, false);
        assert_eq!(work.probe_started_at, Some(started));
        assert_eq!(work.local_running, 0);
        assert!(!work.eligible_active);
        observer.set_proposed_limit(2);
        assert!(observer.snapshot(1, false).probe_started_at.is_none());
    }
}
