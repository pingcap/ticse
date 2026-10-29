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
    Transitioning(u64),
    Sealed,
    ChangeSetReady,
    Proposed(u64),
    Committed(u64),
}

#[derive(Debug)]
struct GenerationObligation {
    debt: Option<NormalFlushDebt>,
    debt_terminal_unknown: bool,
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
    revision: AtomicU64,
    next_transition_id: AtomicU64,
    next_claim_id: AtomicU64,
}

impl NormalFlushObligationLedger {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            shards: Mutex::new(HashMap::new()),
            revision: AtomicU64::new(1),
            next_transition_id: AtomicU64::new(1),
            next_claim_id: AtomicU64::new(1),
        })
    }

    // Call only while holding `shards`. Every ledger mutation must invalidate
    // admission evidence captured before it.
    fn advance_revision(&self) {
        let next = self
            .revision
            .load(Ordering::Relaxed)
            .checked_add(1)
            .expect("normal flush obligation revision wrapped");
        self.revision.store(next, Ordering::Release);
    }

    pub(crate) fn revision(&self) -> u64 {
        self.revision.load(Ordering::Acquire)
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
        self.reconcile_shard(
            shard_id,
            shard_ver,
            incarnation,
            initial_flush_incomplete,
            false,
            generations,
        );
    }

    /// Reconciles a quiescent recovery snapshot. Unlike runtime reconciliation,
    /// this may add a generation attached by parent recovery after the shard's
    /// first installation; no live apply can concurrently consume it.
    pub(crate) fn replace_shard_from_recovery(
        &self,
        shard_id: u64,
        shard_ver: u64,
        incarnation: u64,
        initial_flush_incomplete: bool,
        generations: impl IntoIterator<Item = (SnapVersion, Option<NormalFlushDebt>)>,
    ) {
        self.reconcile_shard(
            shard_id,
            shard_ver,
            incarnation,
            initial_flush_incomplete,
            true,
            generations,
        );
    }

    fn reconcile_shard(
        &self,
        shard_id: u64,
        shard_ver: u64,
        incarnation: u64,
        initial_flush_incomplete: bool,
        allow_missing_generations: bool,
        generations: impl IntoIterator<Item = (SnapVersion, Option<NormalFlushDebt>)>,
    ) {
        let generations: HashMap<SnapVersion, GenerationObligation> = generations
            .into_iter()
            .map(|(snap_version, debt)| {
                (
                    snap_version,
                    GenerationObligation {
                        debt,
                        debt_terminal_unknown: false,
                        claim_id: None,
                        phase: ObligationPhase::Sealed,
                    },
                )
            })
            .collect();
        let mut shards = self.shards.lock().unwrap();
        if let Some(shard) = shards.get_mut(&shard_id) {
            if shard.shard_ver == shard_ver && shard.incarnation == incarnation {
                // Reconciliation observes a ShardData snapshot taken before
                // this lock. A writable-to-immutable transition may have
                // registered a newer generation in the meantime, so merge
                // observations monotonically instead of replacing the map.
                for (snap_version, observed) in generations {
                    match shard.generations.entry(snap_version) {
                        // New runtime generations are installed only by the
                        // seal transition. A reconciliation snapshot can be
                        // older than a concurrent apply, so recreating a
                        // missing entry here could resurrect consumed debt.
                        std::collections::hash_map::Entry::Vacant(entry) => {
                            if allow_missing_generations {
                                entry.insert(observed);
                            }
                        }
                        std::collections::hash_map::Entry::Occupied(mut entry) => {
                            let current = entry.get_mut();
                            if matches!(current.phase, ObligationPhase::Transitioning(_)) {
                                // Only the transition token that registered
                                // this generation may publish its final quote.
                                continue;
                            }
                            (current.debt, current.debt_terminal_unknown) = merge_observed_debt(
                                current.debt,
                                current.debt_terminal_unknown,
                                observed.debt,
                            );
                        }
                    }
                }
                shard.initial_flush_incomplete = initial_flush_incomplete;
                self.advance_revision();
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
        self.advance_revision();
    }

    /// Installs an Unknown generation before its still-published writable
    /// memtable is mutated. Only the returned token can finalize this exact
    /// transition, so stale reconciliation cannot publish a partial quote.
    pub(crate) fn begin_transition(
        self: &Arc<Self>,
        shard_id: u64,
        shard_ver: u64,
        incarnation: u64,
        snap_version: SnapVersion,
        initial_flush_incomplete: bool,
    ) -> Option<NormalFlushTransition> {
        let transition_id = self.next_transition_id.fetch_add(1, Ordering::Relaxed);
        assert_ne!(
            transition_id, 0,
            "normal flush obligation transition id wrapped"
        );
        let key = ObligationKey {
            shard_id,
            shard_ver,
            incarnation,
            snap_version,
        };
        let mut shards = self.shards.lock().unwrap();
        let shard = shards.entry(shard_id).or_insert_with(|| ShardObligations {
            shard_ver,
            incarnation,
            initial_flush_incomplete,
            generations: HashMap::new(),
        });
        if shard.shard_ver != shard_ver || shard.incarnation != incarnation {
            return None;
        }
        let became_incomplete = initial_flush_incomplete && !shard.initial_flush_incomplete;
        shard.initial_flush_incomplete |= initial_flush_incomplete;
        if shard.generations.contains_key(&snap_version) {
            // An already registered generation is at least as conservative as
            // another Unknown marker. Do not disturb its claim or phase.
            if became_incomplete {
                self.advance_revision();
            }
            return None;
        }
        shard.generations.insert(
            snap_version,
            GenerationObligation {
                debt: None,
                debt_terminal_unknown: false,
                claim_id: None,
                phase: ObligationPhase::Transitioning(transition_id),
            },
        );
        self.advance_revision();
        Some(NormalFlushTransition {
            ledger: self.clone(),
            key,
            transition_id,
            finished: false,
        })
    }

    fn finish_transition(
        &self,
        key: ObligationKey,
        transition_id: u64,
        debt: Option<NormalFlushDebt>,
        terminal_unknown: bool,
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
        if generation.phase == ObligationPhase::Transitioning(transition_id) {
            generation.debt = debt;
            generation.debt_terminal_unknown = terminal_unknown;
            generation.phase = ObligationPhase::Sealed;
            self.advance_revision();
        }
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
                    debt_terminal_unknown: false,
                    claim_id: None,
                    phase: ObligationPhase::Sealed,
                });
            }
            std::collections::hash_map::Entry::Occupied(mut entry) => {
                let generation = entry.get_mut();
                if !matches!(generation.phase, ObligationPhase::Transitioning(_)) {
                    (generation.debt, generation.debt_terminal_unknown) = merge_observed_debt(
                        generation.debt,
                        generation.debt_terminal_unknown,
                        debt,
                    );
                }
            }
        }
        self.advance_revision();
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
        if generation.claim_id.is_some()
            || matches!(generation.phase, ObligationPhase::Transitioning(_))
        {
            return None;
        }
        let claim_id = self.next_claim_id.fetch_add(1, Ordering::Relaxed);
        assert_ne!(claim_id, 0, "normal flush obligation claim id wrapped");
        generation.claim_id = Some(claim_id);
        self.advance_revision();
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
            self.advance_revision();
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
        if shard.shard_ver == shard_ver
            && shard.incarnation == incarnation
            && shard.generations.remove(&snap_version).is_some()
        {
            self.advance_revision();
        }
    }

    /// Retires exactly the immutable generations removed by one published
    /// initial-flush snapshot. The caller supplies observed memtable versions
    /// rather than a numeric range, so a concurrent generation is never
    /// inferred to be covered only because its version is below a checkpoint.
    pub(crate) fn complete_applied_generations(
        &self,
        shard_id: u64,
        shard_ver: u64,
        incarnation: u64,
        snap_versions: impl IntoIterator<Item = SnapVersion>,
    ) {
        let mut shards = self.shards.lock().unwrap();
        let Some(shard) = shards.get_mut(&shard_id) else {
            return;
        };
        if shard.shard_ver != shard_ver || shard.incarnation != incarnation {
            return;
        }
        let mut changed = false;
        for snap_version in snap_versions {
            changed |= shard.generations.remove(&snap_version).is_some();
        }
        if changed {
            self.advance_revision();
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
                self.advance_revision();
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
            self.advance_revision();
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
            self.advance_revision();
        }
    }

    /// Capture only the already registered immutable generations. This never
    /// quotes a future switch of the current writable memtable.
    pub(crate) fn evidence(
        &self,
        shard_id: u64,
        shard_ver: u64,
        incarnation: u64,
    ) -> NormalFlushObligationEvidence {
        let shards = self.shards.lock().unwrap();
        let Some(shard) = shards.get(&shard_id) else {
            return NormalFlushObligationEvidence::Unknown(NormalFlushUnknownReason::LedgerMissing);
        };
        if (shard.shard_ver, shard.incarnation) != (shard_ver, incarnation) {
            return NormalFlushObligationEvidence::Unknown(
                NormalFlushUnknownReason::LedgerIdentityChanged,
            );
        }
        if shard.initial_flush_incomplete {
            return NormalFlushObligationEvidence::Unknown(
                NormalFlushUnknownReason::InitialFlushIncomplete,
            );
        }
        let mut generations = shard.generations.iter().collect::<Vec<_>>();
        generations.sort_unstable_by_key(|(snap_version, _)| **snap_version);
        let mut debts = Vec::with_capacity(generations.len());
        for (snap_version, generation) in generations {
            if matches!(generation.phase, ObligationPhase::Transitioning(_)) {
                return NormalFlushObligationEvidence::Unknown(
                    NormalFlushUnknownReason::Transitioning,
                );
            }
            if generation.claim_id.is_some() {
                // This includes queued, running, routed, proposed and committed
                // work until apply retires the generation. A later owner plan
                // must account for the actual pending result separately.
                return NormalFlushObligationEvidence::Unknown(
                    NormalFlushUnknownReason::PendingFlushResult,
                );
            }
            let Some(debt) = generation.debt else {
                return NormalFlushObligationEvidence::Unknown(
                    NormalFlushUnknownReason::UnquotedGeneration,
                );
            };
            debts.push(NormalFlushGenerationDebt {
                snap_version: snap_version.into_inner(),
                debt,
            });
        }
        NormalFlushObligationEvidence::Known(NormalFlushKnownObligations {
            shard_id,
            shard_ver,
            incarnation,
            revision: self.revision.load(Ordering::Relaxed),
            generations: debts,
        })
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
                        ObligationPhase::Transitioning(_) => {
                            NormalFlushObligationPhase::Transitioning
                        }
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

fn merge_observed_debt(
    current: Option<NormalFlushDebt>,
    terminal_unknown: bool,
    observed: Option<NormalFlushDebt>,
) -> (Option<NormalFlushDebt>, bool) {
    if terminal_unknown {
        return (None, true);
    }
    match (current, observed) {
        (Some(current), Some(observed)) if current != observed => (None, true),
        (Some(current), _) => (Some(current), false),
        (None, observed) => (observed, false),
    }
}

/// Move-only authority that finalizes one writable-to-immutable transition.
/// Dropping it publishes Unknown, keeping admission fail-closed after an early
/// return while allowing the immutable generation to be flushed normally.
pub(crate) struct NormalFlushTransition {
    ledger: Arc<NormalFlushObligationLedger>,
    key: ObligationKey,
    transition_id: u64,
    finished: bool,
}

impl NormalFlushTransition {
    pub(crate) fn finish(mut self, debt: Option<NormalFlushDebt>) {
        self.ledger
            .finish_transition(self.key, self.transition_id, debt, false);
        self.finished = true;
    }
}

impl Drop for NormalFlushTransition {
    fn drop(&mut self) {
        if !self.finished {
            self.ledger
                .finish_transition(self.key, self.transition_id, None, true);
        }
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
    fn shard_identity(&self) -> (u64, u64, u64) {
        (self.key.shard_id, self.key.shard_ver, self.key.incarnation)
    }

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
                ObligationPhase::Transitioning(_)
                | ObligationPhase::Proposed(_)
                | ObligationPhase::Committed(_) => None,
            });
    }

    /// Records the exact locally accepted Raft index. This does not release
    /// the obligation; apply must first remove the immutable generation.
    pub fn proposed(&self, index: u64) {
        self.ledger
            .transition(self.key, self.claim_id, |phase| match phase {
                ObligationPhase::ChangeSetReady => Some(ObligationPhase::Proposed(index)),
                ObligationPhase::Proposed(old_index) if old_index == index => Some(phase),
                ObligationPhase::Transitioning(_)
                | ObligationPhase::Sealed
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
                ObligationPhase::Transitioning(_)
                | ObligationPhase::Sealed
                | ObligationPhase::ChangeSetReady
                | ObligationPhase::Proposed(_)
                | ObligationPhase::Committed(_) => None,
            });
    }

    /// Keeps the same claim while routing a proposal again after Raft has
    /// explicitly dropped the previous attempt.
    pub fn reroute(&self) {
        self.ledger
            .transition(self.key, self.claim_id, |phase| match phase {
                ObligationPhase::Sealed
                | ObligationPhase::ChangeSetReady
                | ObligationPhase::Proposed(_) => Some(ObligationPhase::ChangeSetReady),
                ObligationPhase::Transitioning(_) | ObligationPhase::Committed(_) => None,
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

    pub(crate) fn normal_flush_shard_identity(&self) -> Option<(u64, u64, u64)> {
        self.normal_flush_obligation
            .as_ref()
            .map(NormalFlushObligation::shard_identity)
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

/// A read-only view of normal-flush metadata debt for one installed shard.
/// `Known` covers only immutable generations already registered in the local
/// ledger. It never bounds the current writable generation, future switches,
/// initial-flush file inventory, or a complete Witness owner IO episode.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NormalFlushObligationEvidence {
    /// Every currently registered immutable generation has an unclaimed quote.
    Known(NormalFlushKnownObligations),
    /// The ledger cannot prove even the current immutable-generation view.
    Unknown(NormalFlushUnknownReason),
}

/// Reason an immutable-generation quote must not be used for admission.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NormalFlushUnknownReason {
    /// The requested shard is absent from the installed engine.
    ShardMissing,
    /// Its installed shard version differs from the requested version.
    ShardVersionChanged,
    /// A shard replacement raced the evidence read.
    ShardReplaced,
    /// No ledger record exists for the installed shard.
    LedgerMissing,
    /// The ledger belongs to another version or process-local incarnation.
    LedgerIdentityChanged,
    /// The ledger changed while the engine checked the installed shard.
    LedgerChanged,
    /// Initial flush can include files beyond normal memtable debt.
    InitialFlushIncomplete,
    /// A writable-to-immutable transition has not published its final quote.
    Transitioning,
    /// A claimed flush may have a queued or in-flight result outside this view.
    PendingFlushResult,
    /// A registered immutable generation has no proven quote.
    UnquotedGeneration,
}

/// Versioned debt for already registered immutable memtables only.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NormalFlushKnownObligations {
    /// Shard and process-local identity that the caller must revalidate.
    pub shard_id: u64,
    /// Shard epoch version.
    pub shard_ver: u64,
    /// Process-local identity, changed on split, merge, restore and
    /// replacement.
    pub incarnation: u64,
    /// Ledger revision, changed by any Store normal-flush obligation mutation.
    pub revision: u64,
    /// All immutable generations that remain unclaimed in this ledger view.
    pub generations: Vec<NormalFlushGenerationDebt>,
}

/// One existing immutable generation and its normal-flush metadata bound.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NormalFlushGenerationDebt {
    /// Memtable snapshot version.
    pub snap_version: u64,
    /// ChangeSet and L0 metadata upper bounds, excluding SST payload bytes.
    pub debt: NormalFlushDebt,
}

#[cfg(any(test, feature = "testexport"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Observable normal-flush obligation phase for tests.
pub enum NormalFlushObligationPhase {
    /// Writable-to-immutable transition registered before final properties.
    Transitioning,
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
    fn test_transition_is_unknown_until_its_token_finalizes() {
        let ledger = NormalFlushObligationLedger::new();
        ledger.replace_shard(7, 3, 12, false, []);
        let transition = ledger
            .begin_transition(7, 3, 12, SnapVersion::from(10), false)
            .unwrap();

        assert!(
            ledger
                .begin_transition(7, 3, 12, SnapVersion::from(10), false)
                .is_none()
        );
        assert!(ledger.claim(7, 3, 12, SnapVersion::from(10)).is_none());
        assert!(ledger.register(7, 3, 12, SnapVersion::from(10), Some(debt(100)), false,));
        ledger.replace_shard(7, 3, 12, false, [(SnapVersion::from(10), Some(debt(100)))]);
        let snapshot = ledger.snapshot();
        assert_eq!(snapshot.known_generations, 0);
        assert_eq!(snapshot.unknown_generations, 1);
        assert_eq!(
            snapshot.entries[0].phase,
            NormalFlushObligationPhase::Transitioning
        );

        transition.finish(Some(debt(100)));
        let snapshot = ledger.snapshot();
        assert_eq!(snapshot.known_generations, 1);
        assert_eq!(
            snapshot.entries[0].phase,
            NormalFlushObligationPhase::Sealed
        );
        assert!(ledger.claim(7, 3, 12, SnapVersion::from(10)).is_some());
    }

    #[test]
    fn test_dropped_transition_finalizes_unknown() {
        let ledger = NormalFlushObligationLedger::new();
        let transition = ledger
            .begin_transition(7, 3, 12, SnapVersion::from(10), false)
            .unwrap();
        drop(transition);

        let snapshot = ledger.snapshot();
        assert_eq!(snapshot.unknown_generations, 1);
        assert_eq!(
            snapshot.entries[0].phase,
            NormalFlushObligationPhase::Sealed
        );
        assert!(ledger.register(7, 3, 12, SnapVersion::from(10), Some(debt(100)), false,));
        assert_eq!(ledger.snapshot().unknown_generations, 1);
        assert!(ledger.claim(7, 3, 12, SnapVersion::from(10)).is_some());
    }

    #[test]
    fn test_stale_transition_cannot_finalize_replacement_incarnation() {
        let ledger = NormalFlushObligationLedger::new();
        let transition = ledger
            .begin_transition(7, 3, 11, SnapVersion::from(10), false)
            .unwrap();
        ledger.replace_shard(7, 3, 12, false, [(SnapVersion::from(10), Some(debt(500)))]);

        transition.finish(Some(debt(100)));

        let snapshot = ledger.snapshot();
        assert_eq!(snapshot.generations, 1);
        assert_eq!(snapshot.change_set_bytes, 500);
        assert_eq!(snapshot.entries[0].incarnation, 12);
    }

    #[test]
    fn test_same_incarnation_reconcile_keeps_unobserved_generation() {
        let ledger = NormalFlushObligationLedger::new();
        ledger.replace_shard(7, 3, 12, false, [(SnapVersion::from(10), Some(debt(500)))]);
        let obligation = ledger.claim(7, 3, 12, SnapVersion::from(10)).unwrap();
        obligation.change_set_ready();

        ledger.replace_shard(7, 3, 12, false, []);

        let snapshot = ledger.snapshot();
        assert_eq!(snapshot.generations, 1);
        assert_eq!(
            snapshot.entries[0].phase,
            NormalFlushObligationPhase::ChangeSetReady
        );
        drop(obligation);
    }

    #[test]
    fn test_recovery_reconcile_adds_parent_generation() {
        let ledger = NormalFlushObligationLedger::new();
        ledger.replace_shard(7, 3, 12, true, [(SnapVersion::from(10), Some(debt(100)))]);

        ledger.replace_shard_from_recovery(
            7,
            3,
            12,
            true,
            [
                (SnapVersion::from(10), Some(debt(100))),
                (SnapVersion::from(20), Some(debt(200))),
            ],
        );

        let snapshot = ledger.snapshot();
        assert_eq!(snapshot.generations, 2);
        assert_eq!(snapshot.change_set_bytes, 300);
    }

    #[test]
    fn test_initial_flush_retires_only_observed_generations() {
        let ledger = NormalFlushObligationLedger::new();
        ledger.replace_shard(
            7,
            3,
            12,
            true,
            [
                (SnapVersion::from(10), Some(debt(100))),
                (SnapVersion::from(20), Some(debt(200))),
                (SnapVersion::from(30), Some(debt(300))),
            ],
        );

        ledger.complete_applied_generations(
            7,
            3,
            12,
            [SnapVersion::from(10), SnapVersion::from(20)],
        );
        ledger.replace_shard(7, 3, 12, false, [(SnapVersion::from(30), Some(debt(300)))]);

        let snapshot = ledger.snapshot();
        assert_eq!(snapshot.initial_flush_incomplete, 0);
        assert_eq!(snapshot.generations, 1);
        assert_eq!(snapshot.entries[0].snap_version, 30);
        assert_eq!(snapshot.change_set_bytes, 300);
    }

    #[test]
    fn test_same_incarnation_reconcile_preserves_claim_and_phase() {
        let ledger = NormalFlushObligationLedger::new();
        ledger.replace_shard(7, 3, 12, true, [(SnapVersion::from(10), Some(debt(500)))]);
        let obligation = ledger.claim(7, 3, 12, SnapVersion::from(10)).unwrap();
        obligation.change_set_ready();
        obligation.proposed(42);

        ledger.replace_shard(
            7,
            3,
            12,
            false,
            [
                (SnapVersion::from(10), Some(debt(500))),
                (SnapVersion::from(20), Some(debt(200))),
            ],
        );

        assert!(ledger.claim(7, 3, 12, SnapVersion::from(10)).is_none());
        let snapshot = ledger.snapshot();
        assert_eq!(snapshot.initial_flush_incomplete, 0);
        assert_eq!(snapshot.generations, 1);
        let entry = snapshot
            .entries
            .iter()
            .find(|entry| entry.snap_version == 10)
            .unwrap();
        assert_eq!(entry.phase, NormalFlushObligationPhase::Proposed(42));
        assert!(
            snapshot
                .entries
                .iter()
                .all(|entry| entry.snap_version != 20)
        );
        drop(obligation);
    }

    #[test]
    fn test_conflicting_quote_becomes_unknown_without_releasing_claim() {
        let ledger = NormalFlushObligationLedger::new();
        ledger.replace_shard(7, 3, 12, false, [(SnapVersion::from(10), Some(debt(500)))]);
        let obligation = ledger.claim(7, 3, 12, SnapVersion::from(10)).unwrap();
        assert!(ledger.register(7, 3, 12, SnapVersion::from(10), Some(debt(600)), false,));

        let snapshot = ledger.snapshot();
        assert_eq!(snapshot.known_generations, 0);
        assert_eq!(snapshot.unknown_generations, 1);
        assert_eq!(snapshot.change_set_bytes, 0);
        assert!(ledger.claim(7, 3, 12, SnapVersion::from(10)).is_none());

        ledger.replace_shard(7, 3, 12, false, [(SnapVersion::from(10), Some(debt(600)))]);
        let snapshot = ledger.snapshot();
        assert_eq!(snapshot.known_generations, 0);
        assert_eq!(snapshot.unknown_generations, 1);

        drop(obligation);
        assert!(ledger.claim(7, 3, 12, SnapVersion::from(10)).is_some());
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

    #[test]
    fn test_dropped_proposal_can_record_retry_index() {
        let ledger = NormalFlushObligationLedger::new();
        ledger.replace_shard(8, 4, 21, false, [(SnapVersion::from(40), None)]);
        let obligation = ledger.claim(8, 4, 21, SnapVersion::from(40)).unwrap();
        obligation.change_set_ready();
        obligation.proposed(55);
        obligation.reroute();
        obligation.proposed(89);

        let snapshot = ledger.snapshot();
        assert_eq!(
            snapshot.entries[0].phase,
            NormalFlushObligationPhase::Proposed(89)
        );
        ledger.complete_applied(8, 4, 21, SnapVersion::from(40));
        obligation.applied();
    }

    #[test]
    fn test_production_evidence_quotes_only_unclaimed_immutable_generations() {
        let ledger = NormalFlushObligationLedger::new();
        ledger.replace_shard(
            7,
            3,
            11,
            false,
            [
                (SnapVersion::from(20), Some(debt(200))),
                (SnapVersion::from(10), Some(debt(100))),
            ],
        );
        let NormalFlushObligationEvidence::Known(first) = ledger.evidence(7, 3, 11) else {
            panic!("registered immutable generations should be quoted");
        };
        assert_eq!(
            (first.shard_id, first.shard_ver, first.incarnation),
            (7, 3, 11)
        );
        assert_eq!(first.generations[0].snap_version, 10);
        assert_eq!(first.generations[0].debt.change_set_bytes, 100);
        assert_eq!(first.generations[1].snap_version, 20);

        let claim = ledger.claim(7, 3, 11, SnapVersion::from(10)).unwrap();
        assert_eq!(
            ledger.evidence(7, 3, 11),
            NormalFlushObligationEvidence::Unknown(NormalFlushUnknownReason::PendingFlushResult)
        );
        drop(claim);
        let NormalFlushObligationEvidence::Known(rearmed) = ledger.evidence(7, 3, 11) else {
            panic!("a rearmed generation should be quoted again");
        };
        assert!(rearmed.revision > first.revision);
        assert_eq!(rearmed.generations, first.generations);
    }

    #[test]
    fn test_production_evidence_fails_closed_for_incomplete_or_replaced_shard() {
        let ledger = NormalFlushObligationLedger::new();
        assert_eq!(
            ledger.evidence(7, 3, 11),
            NormalFlushObligationEvidence::Unknown(NormalFlushUnknownReason::LedgerMissing)
        );
        ledger.replace_shard(7, 3, 11, true, [(SnapVersion::from(10), Some(debt(100)))]);
        assert_eq!(
            ledger.evidence(7, 3, 11),
            NormalFlushObligationEvidence::Unknown(
                NormalFlushUnknownReason::InitialFlushIncomplete
            )
        );
        ledger.replace_shard(7, 3, 11, false, []);
        let transition = ledger
            .begin_transition(7, 3, 11, SnapVersion::from(20), false)
            .unwrap();
        assert_eq!(
            ledger.evidence(7, 3, 11),
            NormalFlushObligationEvidence::Unknown(NormalFlushUnknownReason::Transitioning)
        );
        transition.finish(None);
        assert_eq!(
            ledger.evidence(7, 3, 11),
            NormalFlushObligationEvidence::Unknown(NormalFlushUnknownReason::UnquotedGeneration)
        );
        ledger.replace_shard(7, 3, 12, false, []);
        assert_eq!(
            ledger.evidence(7, 3, 11),
            NormalFlushObligationEvidence::Unknown(NormalFlushUnknownReason::LedgerIdentityChanged)
        );
        assert!(matches!(
            ledger.evidence(7, 3, 12),
            NormalFlushObligationEvidence::Known(_)
        ));
        ledger.invalidate_shard(7, 12);
        assert_eq!(
            ledger.evidence(7, 3, 12),
            NormalFlushObligationEvidence::Unknown(NormalFlushUnknownReason::LedgerMissing)
        );
    }

    #[test]
    fn test_duplicate_transition_invalidates_known_evidence_when_initial_flush_changes() {
        let ledger = NormalFlushObligationLedger::new();
        let snap_version = SnapVersion::from(10);
        ledger.replace_shard(7, 3, 11, false, [(snap_version, Some(debt(100)))]);
        let NormalFlushObligationEvidence::Known(known) = ledger.evidence(7, 3, 11) else {
            panic!("registered immutable generation should be quoted");
        };

        assert!(
            ledger
                .begin_transition(7, 3, 11, snap_version, true)
                .is_none()
        );
        assert!(ledger.revision() > known.revision);
        assert_eq!(
            ledger.evidence(7, 3, 11),
            NormalFlushObligationEvidence::Unknown(
                NormalFlushUnknownReason::InitialFlushIncomplete
            )
        );
    }
}
