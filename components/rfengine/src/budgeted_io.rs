// Copyright 2026 PingCAP, Inc.

//! Completion ownership for a prepaid multi-copy write and its future output.
//! Keep the complete claim pending while any writer or compaction can still
//! allocate. A queued operation dropping its handle is not successful IO.

use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU8, Ordering},
    },
};

use bytes::Bytes;
use tikv_util::debug;
use uuid::Uuid;

use crate::{
    disk_budget::{StartedWrite, WriteReservation},
    reclamation::OwnerIoToken,
};

#[derive(Debug)]
pub(crate) struct PreparedIo {
    pub(crate) runtime: Uuid,
    pub(crate) encoded_bytes: u64,
    pub(crate) log_entries: u64,
    pub(crate) peer_images: u64,
    pub(crate) state_shapes: BTreeMap<(u64, Bytes), u64>,
    pub(crate) ticket: WriteReservation,
    pub(crate) clear: Option<Arc<ClearCompletion>>,
    pub(crate) owner_marker_len: Option<u64>,
}

/// Durability of the isolated owner-clear record, separate from its future
/// engine-owned compaction. A skipped WAL copy cannot report successful clear.
#[derive(Debug, Default)]
pub(crate) struct ClearCompletion(AtomicU8);

impl ClearCompletion {
    pub(crate) fn is_durable(&self) -> bool {
        self.0.load(Ordering::Acquire) == 1
    }
    pub(crate) fn is_failed(&self) -> bool {
        self.0.load(Ordering::Acquire) == 2
    }
    pub(crate) fn fail(&self) {
        let _ = self
            .0
            .compare_exchange(0, 2, Ordering::AcqRel, Ordering::Acquire);
    }
    fn complete(&self, success: bool) {
        let _ = self.0.compare_exchange(
            0,
            if success { 1 } else { 2 },
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
}

struct CompletionState {
    remaining: u8,
    failed: bool,
    pending: Vec<WriteReservation>,
    started: Vec<StartedWrite>,
    owners: Vec<OwnerIoToken>,
    wal_remaining: u8,
    wal_failed: bool,
    clear: Option<Arc<ClearCompletion>>,
}

struct Completion {
    state: Mutex<CompletionState>,
}

/// One non-clonable writer/compaction obligation. Only the backend assigns
/// stages; callers cannot replace all-device IO with the first successful WAL.
pub(crate) struct IoStage {
    completion: Arc<Completion>,
    begun: bool,
    finished: bool,
    wal: bool,
}

impl std::fmt::Debug for IoStage {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fmt.debug_struct("IoStage")
            .field("begun", &self.begun)
            .field("finished", &self.finished)
            .finish_non_exhaustive()
    }
}

#[derive(Default, Debug)]
pub(crate) struct BatchIoStages {
    pub(crate) primary: Option<IoStage>,
    pub(crate) secondary: Option<IoStage>,
    pub(crate) asynchronous: Option<IoStage>,
    pub(crate) compaction: Option<IoStage>,
}

impl BatchIoStages {
    pub(crate) fn new(
        funding: Vec<PreparedIo>,
        owners: Vec<OwnerIoToken>,
        secondary: bool,
        asynchronous: bool,
    ) -> Self {
        Self::with_paths(funding, owners, true, secondary, asynchronous, true)
    }

    pub(crate) fn observe_epoch(&self, epoch: u32, wb: &[crate::write_batch::PeerBatch]) {
        if let Some(compaction) = &self.compaction {
            let state = compaction.completion.state.lock().unwrap();
            for owner in &state.owners {
                let marker = wb
                    .iter()
                    .find(|peer| peer.peer_id == 0)
                    .and_then(|peer| peer.states.get(crate::reclamation::DRAIN_OWNER_STATE_KEY));
                owner.observe_epoch(epoch, marker);
            }
        }
    }

    pub(crate) fn sealing(funding: PreparedIo, secondary: bool, asynchronous: bool) -> Self {
        Self::with_paths(vec![funding], vec![], true, secondary, asynchronous, false)
    }

    pub(crate) fn recovery(funding: PreparedIo, asynchronous: bool) -> Self {
        Self::with_paths(vec![funding], vec![], false, false, asynchronous, true)
    }

    fn with_paths(
        funding: Vec<PreparedIo>,
        owners: Vec<OwnerIoToken>,
        primary: bool,
        secondary: bool,
        asynchronous: bool,
        compaction: bool,
    ) -> Self {
        if funding.is_empty() {
            // An owner token without the complete IO pipeline cannot certify
            // success. Its attached-token drop keeps that owner fail closed.
            drop(owners);
            return Self::default();
        }
        let runtime = funding[0].runtime;
        assert!(funding.iter().all(|ticket| ticket.runtime == runtime));
        let count =
            u8::from(primary) + u8::from(secondary) + u8::from(asynchronous) + u8::from(compaction);
        let clear = funding.iter().find_map(|funding| funding.clear.clone());
        let is_clear = clear.is_some();
        assert!(
            funding
                .iter()
                .filter_map(|funding| funding.clear.as_ref())
                .all(|signal| clear
                    .as_ref()
                    .is_some_and(|clear| Arc::ptr_eq(clear, signal)))
        );
        let completion = Arc::new(Completion {
            state: Mutex::new(CompletionState {
                remaining: count,
                failed: false,
                pending: funding.into_iter().map(|funding| funding.ticket).collect(),
                started: Vec::new(),
                owners,
                wal_remaining: u8::from(primary) + u8::from(secondary) + u8::from(asynchronous),
                wal_failed: false,
                clear,
            }),
        });
        if is_clear {
            debug!(
                "created isolated witness owner clear IO pipeline";
                "wal_copies" => u8::from(primary)
                    + u8::from(secondary)
                    + u8::from(asynchronous),
                "has_compaction" => compaction,
            );
        }
        let stage = |wal| IoStage {
            completion: completion.clone(),
            begun: false,
            finished: false,
            wal,
        };
        Self {
            primary: primary.then(|| stage(true)),
            secondary: secondary.then(|| stage(true)),
            asynchronous: asynchronous.then(|| stage(true)),
            compaction: compaction.then(|| stage(false)),
        }
    }
}

impl IoStage {
    /// Marks the first mutation on this path. The all-device reservation stays
    /// pending until the last local-copy and maintenance obligation settles.
    pub(crate) fn begin(&mut self) {
        assert!(!self.begun && !self.finished);
        let mut state = self.completion.state.lock().unwrap();
        if !state.pending.is_empty() {
            let pending = std::mem::take(&mut state.pending);
            state
                .started
                .extend(pending.into_iter().map(WriteReservation::begin_io));
        }
        self.begun = true;
    }

    /// Completes only after this path's required data/directory sync succeeded.
    pub(crate) fn complete(mut self) {
        assert!(self.begun);
        self.finish(true, false);
    }

    /// A disabled double writer may prove that its queued message never starts
    /// IO. This is cancellation, not a successful Raft acknowledgement.
    pub(crate) fn cancel_without_io(mut self) {
        assert!(!self.begun);
        self.finish(true, true);
    }

    fn finish(&mut self, success: bool, cancelled: bool) {
        assert!(!self.finished);
        self.finished = true;
        let outcome = {
            let mut state = self.completion.state.lock().unwrap();
            state.failed |= !success;
            if self.wal {
                state.wal_failed |= !success || cancelled;
                state.wal_remaining -= 1;
                if let Some(clear) = &state.clear {
                    debug!(
                        "finished isolated witness owner clear WAL copy";
                        "success" => success,
                        "cancelled" => cancelled,
                        "wal_failed" => state.wal_failed,
                        "wal_remaining" => state.wal_remaining,
                    );
                    if state.wal_failed {
                        clear.fail();
                    }
                    if state.wal_remaining == 0 {
                        clear.complete(!state.wal_failed);
                    }
                }
            }
            state.remaining -= 1;
            if state.remaining != 0 {
                None
            } else {
                Some((
                    state.failed,
                    std::mem::take(&mut state.pending),
                    std::mem::take(&mut state.started),
                    std::mem::take(&mut state.owners),
                ))
            }
        };
        if let Some((failed, pending, started, owners)) = outcome {
            drop(pending); // These operations never began any IO.
            if failed {
                drop(started); // Uncertain IO keeps W debt and invalidates samples.
                drop(owners);
            } else {
                for write in started {
                    write.complete();
                }
                for owner in owners {
                    owner.complete();
                }
            }
        }
    }
}

impl Drop for IoStage {
    fn drop(&mut self) {
        if !self.finished {
            self.finish(false, false);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::disk_budget::{BudgetError, DeviceCharge, DeviceLimit, DiskBudget};

    fn stages() -> (Arc<DiskBudget>, BatchIoStages) {
        let budget = DiskBudget::new(&[
            DeviceLimit {
                device: 1,
                minimum_free: 100,
            },
            DeviceLimit {
                device: 2,
                minimum_free: 100,
            },
        ])
        .unwrap();
        assert!(budget.finish_sample(budget.begin_sample(), &[Some(1000), Some(1000)]));
        let ticket = budget
            .try_reserve(
                &[
                    DeviceCharge {
                        device: 1,
                        bytes: 300,
                    },
                    DeviceCharge {
                        device: 2,
                        bytes: 200,
                    },
                ],
                0,
            )
            .unwrap();
        let stages = BatchIoStages::new(
            vec![PreparedIo {
                runtime: Uuid::new_v4(),
                encoded_bytes: 0,
                log_entries: 0,
                peer_images: 0,
                state_shapes: BTreeMap::new(),
                ticket,
                clear: None,
                owner_marker_len: None,
            }],
            vec![],
            true,
            true,
        );
        (budget, stages)
    }

    #[test]
    fn test_fast_sync_writer_does_not_release_async_secondary_or_compaction_credit() {
        let (budget, mut stages) = stages();
        let mut primary = stages.primary.take().unwrap();
        primary.begin();
        primary.complete();
        assert!(budget.finish_sample(budget.begin_sample(), &[Some(900), Some(1000)]));
        assert_eq!(budget.available_bytes(1).unwrap(), 600);
        let mut secondary = stages.secondary.take().unwrap();
        secondary.begin();
        secondary.complete();
        let mut asynchronous = stages.asynchronous.take().unwrap();
        asynchronous.begin();
        asynchronous.complete();
        assert_eq!(
            budget.available_bytes(1).unwrap(),
            600,
            "future compaction is still prepaid"
        );
        let mut compact = stages.compaction.take().unwrap();
        compact.begin();
        compact.complete();
        assert_eq!(budget.available_bytes(1).unwrap(), 600);
        assert!(budget.finish_sample(budget.begin_sample(), &[Some(800), Some(900)]));
        assert_eq!(budget.available_bytes(1).unwrap(), 800);
    }

    #[test]
    fn test_queued_async_drop_after_primary_write_is_uncertain_debt() {
        let (budget, mut stages) = stages();
        let mut primary = stages.primary.take().unwrap();
        primary.begin();
        primary.complete();
        let stale = budget.begin_sample();
        drop(stages);
        assert!(!budget.finish_sample(stale, &[Some(1000), Some(1000)]));
        assert!(matches!(
            budget.available_bytes(1),
            Err(BudgetError::UnknownSpace(1))
        ));
        assert!(budget.finish_sample(budget.begin_sample(), &[Some(700), Some(800)]));
        assert_eq!(budget.available_bytes(1).unwrap(), 700);
    }

    #[test]
    fn test_abandoned_before_any_path_starts_cancels_the_unstarted_ticket() {
        let (budget, stages) = stages();
        drop(stages);
        assert_eq!(budget.available_bytes(1).unwrap(), 1000);
        assert_eq!(budget.available_bytes(2).unwrap(), 1000);
    }
    fn clear_stages() -> (Arc<DiskBudget>, BatchIoStages, Arc<ClearCompletion>) {
        let (budget, stages) = stages();
        let completion = Arc::new(ClearCompletion::default());
        stages
            .primary
            .as_ref()
            .unwrap()
            .completion
            .state
            .lock()
            .unwrap()
            .clear = Some(completion.clone());
        (budget, stages, completion)
    }

    #[test]
    fn test_clear_latch_waits_every_wal_copy_but_future_compaction_keeps_its_ticket() {
        let (budget, mut stages, clear) = clear_stages();
        let mut primary = stages.primary.take().unwrap();
        primary.begin();
        primary.complete();
        assert!(!clear.is_durable());
        let mut secondary = stages.secondary.take().unwrap();
        secondary.begin();
        secondary.complete();
        assert!(!clear.is_durable());
        let mut asynchronous = stages.asynchronous.take().unwrap();
        asynchronous.begin();
        asynchronous.complete();
        assert!(clear.is_durable());
        assert_eq!(
            budget.available_bytes(1).unwrap(),
            700,
            "future compaction still owns the full pending scope"
        );
        let mut future = stages.compaction.take().unwrap();
        future.begin();
        future.complete();
    }

    #[test]
    fn test_skipped_or_dropped_wal_copy_cannot_report_durable_clear() {
        let (_, mut stages, clear) = clear_stages();
        stages.secondary.take().unwrap().cancel_without_io();
        let mut primary = stages.primary.take().unwrap();
        primary.begin();
        primary.complete();
        let mut asynchronous = stages.asynchronous.take().unwrap();
        asynchronous.begin();
        asynchronous.complete();
        assert!(clear.is_failed());
        assert!(!clear.is_durable());
        let (_, stages, dropped) = clear_stages();
        drop(stages);
        assert!(dropped.is_failed());
        assert!(!dropped.is_durable());
    }
}
