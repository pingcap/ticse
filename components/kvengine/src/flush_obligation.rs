// Copyright 2026 PingCAP, Inc.

//! Store-wide semantic ownership for normal-flush work. The ledger is rebuilt
//! from recovered shards before background flush starts; RFengine physical IO
//! reservations are a separate layer and are deliberately not activated here.

use std::{
    collections::HashMap,
    fmt,
    ops::Deref,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use kvenginepb::ChangeSet;

use crate::{flush_debt::NormalFlushDebt, table::SnapVersion};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ObligationPhase {
    Sealed,
    ChangeSetReady,
    Proposed(u64),
    Committed(u64),
}

#[derive(Debug)]
struct GenerationObligation {
    debt: Option<NormalFlushDebt>,
    claim_id: Option<u64>,
    phase: ObligationPhase,
}

#[derive(Debug)]
struct ShardObligations {
    shard_ver: u64,
    incarnation: u64,
    initial_flush_incomplete: bool,
    generations: HashMap<SnapVersion, GenerationObligation>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct ObligationKey {
    shard_id: u64,
    shard_ver: u64,
    incarnation: u64,
    snap_version: SnapVersion,
}

/// Store-wide normal-flush obligations owned by one KVEngine instance.
///
/// The ledger itself is intentionally memory-only. Startup reconstructs it
/// from ShardMeta plus replayed immutable memtables before the flush worker is
/// published. Runtime incarnation IDs fence callbacks from replaced shards.
pub(crate) struct NormalFlushObligationLedger {
    shards: Mutex<HashMap<u64, ShardObligations>>,
    next_claim_id: AtomicU64,
}

impl NormalFlushObligationLedger {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            shards: Mutex::new(HashMap::new()),
            next_claim_id: AtomicU64::new(1),
        })
    }

    /// Reconciles one installed shard in a single ledger critical section.
    /// Replacing an incarnation invalidates every old callback before the new
    /// generations can be observed by admission.
    pub(crate) fn replace_shard(
        &self,
        shard_id: u64,
        shard_ver: u64,
        incarnation: u64,
        initial_flush_incomplete: bool,
        generations: impl IntoIterator<Item = (SnapVersion, Option<NormalFlushDebt>)>,
    ) {
        let mut generations: HashMap<SnapVersion, GenerationObligation> = generations
            .into_iter()
            .map(|(snap_version, debt)| {
                (
                    snap_version,
                    GenerationObligation {
                        debt,
                        claim_id: None,
                        phase: ObligationPhase::Sealed,
                    },
                )
            })
            .collect();
        let mut shards = self.shards.lock().unwrap();
        if let Some(shard) = shards.get_mut(&shard_id) {
            if shard.shard_ver == shard_ver && shard.incarnation == incarnation {
                let mut old_generations = std::mem::take(&mut shard.generations);
                for (snap_version, generation) in &mut generations {
                    let Some(old) = old_generations.remove(snap_version) else {
                        continue;
                    };
                    generation.debt = match (old.debt, generation.debt) {
                        (Some(old), Some(new)) if old != new => None,
                        (Some(old), _) => Some(old),
                        (None, new) => new,
                    };
                    generation.claim_id = old.claim_id;
                    generation.phase = old.phase;
                }
                shard.initial_flush_incomplete = initial_flush_incomplete;
                shard.generations = generations;
                return;
            }
        }
        shards.insert(
            shard_id,
            ShardObligations {
                shard_ver,
                incarnation,
                initial_flush_incomplete,
                generations,
            },
        );
    }

    /// Registers the writable-to-immutable transition before the new
    /// ShardData is published. `None` is an explicit Unknown quote and remains
    /// fail-closed without changing ordinary KV apply behavior.
    pub(crate) fn register(
        &self,
        shard_id: u64,
        shard_ver: u64,
        incarnation: u64,
        snap_version: SnapVersion,
        debt: Option<NormalFlushDebt>,
        initial_flush_incomplete: bool,
    ) -> bool {
        let mut shards = self.shards.lock().unwrap();
        let shard = shards.entry(shard_id).or_insert_with(|| ShardObligations {
            shard_ver,
            incarnation,
            initial_flush_incomplete,
            generations: HashMap::new(),
        });
        if shard.shard_ver != shard_ver || shard.incarnation != incarnation {
            // Only explicit shard installation may replace identity. Delayed
            // work from an old Shard must not erase its successor's debt.
            return false;
        }
        shard.initial_flush_incomplete |= initial_flush_incomplete;
        match shard.generations.entry(snap_version) {
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(GenerationObligation {
                    debt,
                    claim_id: None,
                    phase: ObligationPhase::Sealed,
                });
            }
            std::collections::hash_map::Entry::Occupied(mut entry) => {
                let generation = entry.get_mut();
                if generation.debt != debt {
                    // Conflicting observations are not evidence of a smaller
                    // bound. Preserve the obligation as explicitly Unknown.
                    generation.debt = None;
                }
            }
        }
        true
    }

    /// Claims one generation for a flush task. Duplicate trigger/retry paths
    /// observe the existing claim and cannot charge or propose it twice.
    pub(crate) fn claim(
        self: &Arc<Self>,
        shard_id: u64,
        shard_ver: u64,
        incarnation: u64,
        snap_version: SnapVersion,
    ) -> Option<NormalFlushObligation> {
        let key = ObligationKey {
            shard_id,
            shard_ver,
            incarnation,
            snap_version,
        };
        let mut shards = self.shards.lock().unwrap();
        let shard = shards.get_mut(&shard_id)?;
        if shard.shard_ver != shard_ver || shard.incarnation != incarnation {
            return None;
        }
        let generation = shard.generations.get_mut(&snap_version)?;
        if generation.claim_id.is_some() {
            return None;
        }
        let claim_id = self.next_claim_id.fetch_add(1, Ordering::Relaxed);
        assert_ne!(claim_id, 0, "normal flush obligation claim id wrapped");
        generation.claim_id = Some(claim_id);
        Some(NormalFlushObligation {
            ledger: self.clone(),
            key,
            claim_id,
            armed: true,
        })
    }

    pub(crate) fn invalidate_shard(&self, shard_id: u64, incarnation: u64) {
        let mut shards = self.shards.lock().unwrap();
        if shards
            .get(&shard_id)
            .is_some_and(|shard| shard.incarnation == incarnation)
        {
            shards.remove(&shard_id);
        }
    }

    /// Retires a generation only after apply has removed its immutable
    /// memtable from the published ShardData.
    pub(crate) fn complete_applied(
        &self,
        shard_id: u64,
        shard_ver: u64,
        incarnation: u64,
        snap_version: SnapVersion,
    ) {
        let mut shards = self.shards.lock().unwrap();
        let Some(shard) = shards.get_mut(&shard_id) else {
            return;
        };
        if shard.shard_ver == shard_ver && shard.incarnation == incarnation {
            shard.generations.remove(&snap_version);
        }
    }

    fn transition(
        &self,
        key: ObligationKey,
        claim_id: u64,
        next: impl FnOnce(ObligationPhase) -> Option<ObligationPhase>,
    ) {
        let mut shards = self.shards.lock().unwrap();
        let Some(shard) = shards.get_mut(&key.shard_id) else {
            return;
        };
        if shard.shard_ver != key.shard_ver || shard.incarnation != key.incarnation {
            return;
        }
        let Some(generation) = shard.generations.get_mut(&key.snap_version) else {
            return;
        };
        if generation.claim_id == Some(claim_id) {
            if let Some(phase) = next(generation.phase) {
                generation.phase = phase;
            }
        }
    }

    fn rearm(&self, key: ObligationKey, claim_id: u64) {
        let mut shards = self.shards.lock().unwrap();
        let Some(shard) = shards.get_mut(&key.shard_id) else {
            return;
        };
        if shard.shard_ver != key.shard_ver || shard.incarnation != key.incarnation {
            return;
        }
        let Some(generation) = shard.generations.get_mut(&key.snap_version) else {
            return;
        };
        if generation.claim_id == Some(claim_id) {
            generation.claim_id = None;
            generation.phase = ObligationPhase::Sealed;
        }
    }

    fn abandon(&self, key: ObligationKey, claim_id: u64) {
        let mut shards = self.shards.lock().unwrap();
        let Some(shard) = shards.get_mut(&key.shard_id) else {
            return;
        };
        if shard.shard_ver != key.shard_ver || shard.incarnation != key.incarnation {
            return;
        }
        let Some(generation) = shard.generations.get_mut(&key.snap_version) else {
            return;
        };
        if generation.claim_id == Some(claim_id)
            && matches!(
                generation.phase,
                ObligationPhase::Sealed | ObligationPhase::ChangeSetReady
            )
        {
            generation.claim_id = None;
            generation.phase = ObligationPhase::Sealed;
        }
    }

    #[cfg(any(test, feature = "testexport"))]
    pub(crate) fn snapshot(&self) -> NormalFlushObligationSnapshot {
        let shards = self.shards.lock().unwrap();
        let mut snapshot = NormalFlushObligationSnapshot::default();
        snapshot.shards = shards.len();
        for (shard_id, shard) in shards.iter() {
            snapshot.initial_flush_incomplete += usize::from(shard.initial_flush_incomplete);
            for (snap_version, generation) in &shard.generations {
                snapshot.generations += 1;
                if let Some(debt) = generation.debt {
                    snapshot.known_generations += 1;
                    snapshot.change_set_bytes += u128::from(debt.change_set_bytes);
                    snapshot.l0_files += u128::from(debt.l0_files);
                } else {
                    snapshot.unknown_generations += 1;
                }
                snapshot.entries.push(NormalFlushObligationEntry {
                    shard_id: *shard_id,
                    shard_ver: shard.shard_ver,
                    incarnation: shard.incarnation,
                    snap_version: snap_version.into_inner(),
                    phase: match generation.phase {
                        ObligationPhase::Sealed => NormalFlushObligationPhase::Sealed,
                        ObligationPhase::ChangeSetReady => {
                            NormalFlushObligationPhase::ChangeSetReady
                        }
                        ObligationPhase::Proposed(index) => {
                            NormalFlushObligationPhase::Proposed(index)
                        }
                        ObligationPhase::Committed(index) => {
                            NormalFlushObligationPhase::Committed(index)
                        }
                    },
                });
            }
        }
        snapshot
    }
}

/// Move-only authority for one immutable normal-flush generation.
///
/// Dropping before proposal rearms the generation. Once accepted by Raft, the
/// generation stays claimed until explicit rejection, apply, or restart
/// reconciliation. A replaced shard incarnation makes old callbacks harmless.
#[must_use = "dropping a pre-proposal obligation rearms its flush generation"]
pub struct NormalFlushObligation {
    ledger: Arc<NormalFlushObligationLedger>,
    key: ObligationKey,
    claim_id: u64,
    armed: bool,
}

impl fmt::Debug for NormalFlushObligation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NormalFlushObligation")
            .field("key", &self.key)
            .field("claim_id", &self.claim_id)
            .finish_non_exhaustive()
    }
}

impl NormalFlushObligation {
    fn matches(&self, change_set: &ChangeSet) -> bool {
        change_set.has_flush()
            && change_set.get_shard_id() == self.key.shard_id
            && change_set.get_shard_ver() == self.key.shard_ver
            && SnapVersion::from(change_set.get_flush().get_version()) == self.key.snap_version
    }

    pub(crate) fn change_set_ready(&self) {
        self.ledger
            .transition(self.key, self.claim_id, |phase| match phase {
                ObligationPhase::Sealed | ObligationPhase::ChangeSetReady => {
                    Some(ObligationPhase::ChangeSetReady)
                }
                ObligationPhase::Proposed(_) | ObligationPhase::Committed(_) => None,
            });
    }

    /// Records the exact locally accepted Raft index. This does not release
    /// the obligation; apply must first remove the immutable generation.
    pub fn proposed(&self, index: u64) {
        self.ledger
            .transition(self.key, self.claim_id, |phase| match phase {
                ObligationPhase::ChangeSetReady => Some(ObligationPhase::Proposed(index)),
                ObligationPhase::Proposed(old_index) if old_index == index => Some(phase),
                ObligationPhase::Sealed
                | ObligationPhase::Proposed(_)
                | ObligationPhase::Committed(_) => None,
            });
    }

    /// Records commit without treating it as physical reclamation or applied
    /// memtable removal.
    pub fn committed(&self, index: u64) {
        self.ledger
            .transition(self.key, self.claim_id, |phase| match phase {
                ObligationPhase::Proposed(proposed_index) if proposed_index == index => {
                    Some(ObligationPhase::Committed(index))
                }
                ObligationPhase::Committed(committed_index) if committed_index == index => {
                    Some(phase)
                }
                ObligationPhase::Sealed
                | ObligationPhase::ChangeSetReady
                | ObligationPhase::Proposed(_)
                | ObligationPhase::Committed(_) => None,
            });
    }

    /// Rearms this exact generation after a rejected local proposal.
    pub fn retry(mut self) {
        self.ledger.rearm(self.key, self.claim_id);
        self.armed = false;
    }

    /// Disarms the local handle after successful ChangeSet apply. The ledger
    /// itself is retired by `apply_flush` only when ShardData no longer
    /// contains the immutable generation.
    pub fn applied(mut self) {
        self.armed = false;
    }
}

impl Drop for NormalFlushObligation {
    fn drop(&mut self) {
        if self.armed {
            // Once accepted by Raft, an abandoned callback is not a rejection.
            // Keep the generation claimed until direct apply settlement or a
            // restart rebuild proves the current immutable state.
            self.ledger.abandon(self.key, self.claim_id);
        }
    }
}

/// Local envelope carried from KVEngine flush completion to rfstore proposal.
/// The authority is never encoded into the replicated ChangeSet.
#[derive(Debug)]
#[must_use = "dropping a metadata change may rearm its normal-flush obligation"]
pub struct EngineMetaChange {
    change_set: ChangeSet,
    normal_flush_obligation: Option<NormalFlushObligation>,
}

impl EngineMetaChange {
    /// Wraps a metadata change that has no normal-flush obligation.
    pub fn new(change_set: ChangeSet) -> Self {
        Self {
            change_set,
            normal_flush_obligation: None,
        }
    }

    pub(crate) fn normal_flush(change_set: ChangeSet, obligation: NormalFlushObligation) -> Self {
        assert!(obligation.matches(&change_set));
        obligation.change_set_ready();
        Self {
            change_set,
            normal_flush_obligation: Some(obligation),
        }
    }

    /// Splits the local envelope into its replicated command and move-only
    /// normal-flush authority.
    pub fn into_parts(self) -> (ChangeSet, Option<NormalFlushObligation>) {
        (self.change_set, self.normal_flush_obligation)
    }

    /// Reassembles an envelope while preserving proposal-retry ownership.
    pub fn from_parts(
        change_set: ChangeSet,
        normal_flush_obligation: Option<NormalFlushObligation>,
    ) -> Self {
        assert!(
            normal_flush_obligation
                .as_ref()
                .is_none_or(|obligation| obligation.matches(&change_set)),
            "normal flush obligation does not match ChangeSet"
        );
        Self {
            change_set,
            normal_flush_obligation,
        }
    }
}

impl Deref for EngineMetaChange {
    type Target = ChangeSet;

    fn deref(&self) -> &Self::Target {
        &self.change_set
    }
}

#[cfg(any(test, feature = "testexport"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Observable normal-flush obligation phase for tests.
pub enum NormalFlushObligationPhase {
    /// Registered immutable generation not yet handed to a ChangeSet.
    Sealed,
    /// DFS output is ready and the ChangeSet is being routed.
    ChangeSetReady,
    /// The ChangeSet was accepted at the contained Raft index.
    Proposed(u64),
    /// The ChangeSet was committed at the contained Raft index.
    Committed(u64),
}

#[cfg(any(test, feature = "testexport"))]
#[derive(Clone, Debug, PartialEq, Eq)]
/// One observable ledger entry for tests.
pub struct NormalFlushObligationEntry {
    /// Shard identifier.
    pub shard_id: u64,
    /// Shard epoch version.
    pub shard_ver: u64,
    /// Process-local shard incarnation.
    pub incarnation: u64,
    /// Immutable memtable snapshot version.
    pub snap_version: u64,
    /// Current ownership phase.
    pub phase: NormalFlushObligationPhase,
}

#[cfg(any(test, feature = "testexport"))]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
/// Store-wide ledger snapshot exposed only to tests.
pub struct NormalFlushObligationSnapshot {
    /// Number of tracked shards.
    pub shards: usize,
    /// Number of shards whose initial flush is incomplete.
    pub initial_flush_incomplete: usize,
    /// Number of tracked immutable generations.
    pub generations: usize,
    /// Number of generations with a proven debt quote.
    pub known_generations: usize,
    /// Number of generations whose debt is Unknown.
    pub unknown_generations: usize,
    /// Sum of known ChangeSet byte upper bounds.
    pub change_set_bytes: u128,
    /// Sum of known L0 file-count upper bounds.
    pub l0_files: u128,
    /// Per-generation details.
    pub entries: Vec<NormalFlushObligationEntry>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn debt(bytes: u64) -> NormalFlushDebt {
        NormalFlushDebt {
            change_set_bytes: bytes,
            l0_files: 2,
            properties_bytes: 3,
        }
    }

    #[test]
    fn test_generations_are_charged_once_and_complete_independently() {
        let ledger = NormalFlushObligationLedger::new();
        ledger.replace_shard(
            7,
            3,
            11,
            false,
            [
                (SnapVersion::from(10), Some(debt(100))),
                (SnapVersion::from(20), None),
                (SnapVersion::from(30), Some(debt(300))),
            ],
        );
        let first = ledger.claim(7, 3, 11, SnapVersion::from(10)).unwrap();
        assert!(ledger.claim(7, 3, 11, SnapVersion::from(10)).is_none());
        ledger.complete_applied(7, 3, 11, SnapVersion::from(10));
        first.applied();
        let snapshot = ledger.snapshot();
        assert_eq!(snapshot.generations, 2);
        assert_eq!(snapshot.known_generations, 1);
        assert_eq!(snapshot.unknown_generations, 1);
        assert_eq!(snapshot.change_set_bytes, 300);
    }

    #[test]
    fn test_drop_rearms_and_old_incarnation_cannot_release_new_debt() {
        let ledger = NormalFlushObligationLedger::new();
        ledger.replace_shard(7, 3, 11, false, [(SnapVersion::from(10), Some(debt(100)))]);
        let old = ledger.claim(7, 3, 11, SnapVersion::from(10)).unwrap();
        drop(old);
        let stale = ledger.claim(7, 3, 11, SnapVersion::from(10)).unwrap();
        ledger.replace_shard(7, 3, 12, false, [(SnapVersion::from(10), Some(debt(500)))]);
        stale.applied();
        let snapshot = ledger.snapshot();
        assert_eq!(snapshot.generations, 1);
        assert_eq!(snapshot.change_set_bytes, 500);
        assert_eq!(snapshot.entries[0].incarnation, 12);
    }

    #[test]
    fn test_stale_register_cannot_replace_new_incarnation() {
        let ledger = NormalFlushObligationLedger::new();
        ledger.replace_shard(7, 3, 12, false, [(SnapVersion::from(10), Some(debt(500)))]);
        assert!(!ledger.register(7, 3, 11, SnapVersion::from(20), Some(debt(100)), false,));
        let snapshot = ledger.snapshot();
        assert_eq!(snapshot.generations, 1);
        assert_eq!(snapshot.change_set_bytes, 500);
        assert_eq!(snapshot.entries[0].incarnation, 12);
    }

    #[test]
    fn test_drop_after_proposal_does_not_rearm() {
        let ledger = NormalFlushObligationLedger::new();
        ledger.replace_shard(7, 3, 11, false, [(SnapVersion::from(10), Some(debt(100)))]);
        let obligation = ledger.claim(7, 3, 11, SnapVersion::from(10)).unwrap();
        obligation.change_set_ready();
        obligation.proposed(42);
        drop(obligation);
        assert!(ledger.claim(7, 3, 11, SnapVersion::from(10)).is_none());

        ledger.complete_applied(7, 3, 11, SnapVersion::from(10));
        assert_eq!(ledger.snapshot().generations, 0);
    }

    #[test]
    fn test_rejected_proposal_reuses_the_same_generation() {
        let ledger = NormalFlushObligationLedger::new();
        ledger.replace_shard(8, 4, 21, false, [(SnapVersion::from(40), None)]);
        let obligation = ledger.claim(8, 4, 21, SnapVersion::from(40)).unwrap();
        obligation.change_set_ready();
        obligation.proposed(55);
        obligation.retry();
        let retry = ledger.claim(8, 4, 21, SnapVersion::from(40)).unwrap();
        retry.change_set_ready();
        retry.proposed(55);
        retry.committed(55);
        ledger.complete_applied(8, 4, 21, SnapVersion::from(40));
        retry.applied();
        assert_eq!(ledger.snapshot().generations, 0);
    }
}
