// Copyright 2026 PingCAP, Inc.

//! Store-wide semantic ownership for flush work. The ledger is rebuilt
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
use protobuf::Message;

use crate::{
    flush_debt::{InitialFlushDebt, NormalFlushDebt, NormalFlushResult},
    table::SnapVersion,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ObligationPhase {
    Transitioning(u64),
    Sealed,
    Queued,
    Running,
    ResultReady,
    Routed,
    Proposed(FlushProposalId),
    Committed(FlushProposalId),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FlushProposalId {
    term: u64,
    index: u64,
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
    writable: WritableObligation,
    initial_flush_incomplete: bool,
    initial_task: Option<InitialTaskObligation>,
    generations: HashMap<SnapVersion, GenerationObligation>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WritablePhase {
    Stable,
    Updating(u64),
}

#[derive(Debug)]
struct WritableObligation {
    generation: u64,
    write_sequence: u64,
    debt: Option<NormalFlushDebt>,
    phase: WritablePhase,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct InitialFlushKey {
    shard_id: u64,
    shard_ver: u64,
    incarnation: u64,
    base_version: u64,
    data_sequence: u64,
}

#[derive(Debug)]
struct InitialTaskObligation {
    key: InitialFlushKey,
    claim_id: u64,
    selected_memtable_versions: Vec<u64>,
    consumed_memtable_versions: Vec<u64>,
    debt: Option<InitialFlushDebt>,
    terminal_unknown: bool,
    phase: InitialFlushPhase,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct ObligationKey {
    shard_id: u64,
    shard_ver: u64,
    incarnation: u64,
    snap_version: SnapVersion,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct WritableKey {
    shard_id: u64,
    shard_ver: u64,
    incarnation: u64,
}

/// Store-wide flush obligations owned by one KVEngine instance.
///
/// The ledger itself is intentionally memory-only. Startup reconstructs it
/// from ShardMeta plus replayed immutable memtables before the flush worker is
/// published. Runtime incarnation IDs fence callbacks from replaced shards.
pub(crate) struct FlushObligationLedger {
    shards: Mutex<HashMap<u64, ShardObligations>>,
    revision: AtomicU64,
    next_transition_id: AtomicU64,
    next_claim_id: AtomicU64,
    next_writable_generation: AtomicU64,
    next_writable_update: AtomicU64,
}

impl FlushObligationLedger {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            shards: Mutex::new(HashMap::new()),
            revision: AtomicU64::new(1),
            next_transition_id: AtomicU64::new(1),
            next_claim_id: AtomicU64::new(1),
            next_writable_generation: AtomicU64::new(1),
            next_writable_update: AtomicU64::new(1),
        })
    }

    fn new_writable(&self) -> WritableObligation {
        let generation = self
            .next_writable_generation
            .fetch_add(1, Ordering::Relaxed);
        assert_ne!(generation, 0, "writable flush generation id wrapped");
        WritableObligation {
            generation,
            write_sequence: 0,
            debt: None,
            phase: WritablePhase::Stable,
        }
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

    /// Publish a cache-only quote for the current writable generation. This
    /// never scans txn-file content and cannot overwrite an in-progress apply.
    pub(crate) fn publish_writable(
        &self,
        shard_id: u64,
        shard_ver: u64,
        incarnation: u64,
        write_sequence: u64,
        debt: Option<NormalFlushDebt>,
    ) -> bool {
        let mut shards = self.shards.lock().unwrap();
        let Some(shard) = shards.get_mut(&shard_id) else {
            return false;
        };
        if (shard.shard_ver, shard.incarnation) != (shard_ver, incarnation)
            || !matches!(shard.writable.phase, WritablePhase::Stable)
        {
            return false;
        }
        shard.writable.write_sequence = write_sequence;
        shard.writable.debt = debt;
        self.advance_revision();
        true
    }

    /// Mark the writable generation Unknown before any CF, property or
    /// txn-file membership mutation becomes visible.
    pub(crate) fn begin_writable_update(
        self: &Arc<Self>,
        shard_id: u64,
        shard_ver: u64,
        incarnation: u64,
    ) -> Option<WritableFlushUpdate> {
        let update_id = self.next_writable_update.fetch_add(1, Ordering::Relaxed);
        assert_ne!(update_id, 0, "writable flush update id wrapped");
        let key = WritableKey {
            shard_id,
            shard_ver,
            incarnation,
        };
        let mut shards = self.shards.lock().unwrap();
        let shard = shards.get_mut(&shard_id)?;
        if (shard.shard_ver, shard.incarnation) != (shard_ver, incarnation)
            || !matches!(shard.writable.phase, WritablePhase::Stable)
        {
            return None;
        }
        let previous_write_sequence = shard.writable.write_sequence;
        shard.writable.phase = WritablePhase::Updating(update_id);
        self.advance_revision();
        Some(WritableFlushUpdate {
            ledger: self.clone(),
            key,
            update_id,
            previous_write_sequence,
            finished: false,
        })
    }

    fn finish_writable_update(
        &self,
        key: WritableKey,
        update_id: u64,
        write_sequence: u64,
        debt: Option<NormalFlushDebt>,
        rotated: bool,
    ) {
        let replacement_generation = rotated.then(|| {
            let generation = self
                .next_writable_generation
                .fetch_add(1, Ordering::Relaxed);
            assert_ne!(generation, 0, "writable flush generation id wrapped");
            generation
        });
        let mut shards = self.shards.lock().unwrap();
        let Some(shard) = shards.get_mut(&key.shard_id) else {
            return;
        };
        if (shard.shard_ver, shard.incarnation) != (key.shard_ver, key.incarnation)
            || shard.writable.phase != WritablePhase::Updating(update_id)
        {
            return;
        }
        if let Some(generation) = replacement_generation {
            shard.writable.generation = generation;
        }
        shard.writable.write_sequence = write_sequence;
        shard.writable.debt = debt;
        shard.writable.phase = WritablePhase::Stable;
        self.advance_revision();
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
                if !initial_flush_incomplete {
                    shard.initial_task = None;
                }
                self.advance_revision();
                return;
            }
        }
        shards.insert(
            shard_id,
            ShardObligations {
                shard_ver,
                incarnation,
                writable: self.new_writable(),
                initial_flush_incomplete,
                initial_task: None,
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
            writable: self.new_writable(),
            initial_flush_incomplete,
            initial_task: None,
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
            writable: self.new_writable(),
            initial_flush_incomplete,
            initial_task: None,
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
        generation.phase = ObligationPhase::Queued;
        self.advance_revision();
        Some(NormalFlushObligation {
            ledger: self.clone(),
            key,
            claim_id,
            armed: true,
        })
    }

    /// Claims the captured initial-flush snapshot before publishing its task.
    /// A duplicate trigger cannot create another result for the same shard.
    pub(crate) fn claim_initial(
        self: &Arc<Self>,
        shard_id: u64,
        shard_ver: u64,
        incarnation: u64,
        base_version: u64,
        data_sequence: u64,
        mut selected_memtable_versions: Vec<u64>,
        mut consumed_memtable_versions: Vec<u64>,
    ) -> Option<InitialFlushObligation> {
        let mut shards = self.shards.lock().unwrap();
        let shard = shards.get_mut(&shard_id)?;
        if (shard.shard_ver, shard.incarnation) != (shard_ver, incarnation)
            || !shard.initial_flush_incomplete
            || shard.initial_task.is_some()
        {
            return None;
        }
        let claim_id = self.next_claim_id.fetch_add(1, Ordering::Relaxed);
        assert_ne!(claim_id, 0, "flush obligation claim id wrapped");
        let key = InitialFlushKey {
            shard_id,
            shard_ver,
            incarnation,
            base_version,
            data_sequence,
        };
        selected_memtable_versions.sort_unstable();
        selected_memtable_versions.dedup();
        consumed_memtable_versions.sort_unstable();
        consumed_memtable_versions.dedup();
        shard.initial_task = Some(InitialTaskObligation {
            key,
            claim_id,
            selected_memtable_versions,
            consumed_memtable_versions,
            debt: None,
            terminal_unknown: false,
            phase: InitialFlushPhase::Queued,
        });
        self.advance_revision();
        Some(InitialFlushObligation {
            ledger: self.clone(),
            key,
            claim_id,
            armed: true,
        })
    }

    fn update_initial(
        &self,
        key: InitialFlushKey,
        claim_id: u64,
        update: impl FnOnce(&mut InitialTaskObligation),
    ) {
        let mut shards = self.shards.lock().unwrap();
        let Some(shard) = shards.get_mut(&key.shard_id) else {
            return;
        };
        let Some(task) = shard.initial_task.as_mut() else {
            return;
        };
        if task.key == key && task.claim_id == claim_id {
            update(task);
            self.advance_revision();
        }
    }

    fn rearm_initial(&self, key: InitialFlushKey, claim_id: u64, explicit_rejection: bool) {
        let mut shards = self.shards.lock().unwrap();
        let Some(shard) = shards.get_mut(&key.shard_id) else {
            return;
        };
        if shard.initial_task.as_ref().is_some_and(|task| {
            task.key == key
                && task.claim_id == claim_id
                && ((explicit_rejection
                    && !matches!(task.phase, InitialFlushPhase::Committed { .. }))
                    || matches!(
                        task.phase,
                        InitialFlushPhase::Queued
                            | InitialFlushPhase::Running
                            | InitialFlushPhase::ResultReady
                            | InitialFlushPhase::Routed
                    ))
        }) {
            shard.initial_task = None;
            self.advance_revision();
        }
    }

    pub(crate) fn initial_evidence(
        &self,
        shard_id: u64,
        shard_ver: u64,
        incarnation: u64,
    ) -> InitialFlushObligationEvidence {
        let shards = self.shards.lock().unwrap();
        let Some(shard) = shards.get(&shard_id) else {
            return InitialFlushObligationEvidence::Unknown(
                InitialFlushUnknownReason::LedgerMissing,
            );
        };
        if (shard.shard_ver, shard.incarnation) != (shard_ver, incarnation) {
            return InitialFlushObligationEvidence::Unknown(
                InitialFlushUnknownReason::LedgerIdentityChanged,
            );
        }
        let task = if shard.initial_flush_incomplete {
            let Some(task) = shard.initial_task.as_ref() else {
                return InitialFlushObligationEvidence::Unknown(
                    InitialFlushUnknownReason::TaskNotCaptured,
                );
            };
            let Some(debt) = task.debt.filter(|_| !task.terminal_unknown) else {
                return InitialFlushObligationEvidence::Unknown(
                    InitialFlushUnknownReason::UnquotedTask,
                );
            };
            Some(InitialFlushTaskDebt {
                capture_id: task.claim_id,
                base_version: task.key.base_version,
                data_sequence: task.key.data_sequence,
                memtable_versions: task.selected_memtable_versions.clone(),
                consumed_memtable_versions: task.consumed_memtable_versions.clone(),
                phase: task.phase,
                debt,
            })
        } else {
            None
        };
        InitialFlushObligationEvidence::Known(InitialFlushKnownObligations {
            shard_id,
            shard_ver,
            incarnation,
            revision: self.revision.load(Ordering::Relaxed),
            task,
        })
    }

    /// Capture one coherent view of the writable generation and already-owned
    /// initial/normal immutable work. Covered initial-flush generations are
    /// excluded from the normal list only after their exact consumed
    /// identities have been checked under this same ledger lock.
    pub(crate) fn captured_evidence(
        &self,
        shard_id: u64,
        shard_ver: u64,
        incarnation: u64,
    ) -> CapturedFlushEvidence {
        let shards = self.shards.lock().unwrap();
        let Some(shard) = shards.get(&shard_id) else {
            return CapturedFlushEvidence::Unknown(CapturedFlushUnknownReason::LedgerMissing);
        };
        if (shard.shard_ver, shard.incarnation) != (shard_ver, incarnation) {
            return CapturedFlushEvidence::Unknown(
                CapturedFlushUnknownReason::LedgerIdentityChanged,
            );
        }

        if matches!(shard.writable.phase, WritablePhase::Updating(_)) {
            return CapturedFlushEvidence::Unknown(
                CapturedFlushUnknownReason::WritableGenerationUpdating,
            );
        }
        let Some(writable_debt) = shard.writable.debt else {
            return CapturedFlushEvidence::Unknown(
                CapturedFlushUnknownReason::WritableGenerationUnquoted,
            );
        };
        let writable = CapturedWritableFlushDebt {
            generation: shard.writable.generation,
            write_sequence: shard.writable.write_sequence,
            debt: writable_debt,
        };

        let (initial, consumed) = if shard.initial_flush_incomplete {
            let Some(task) = shard.initial_task.as_ref() else {
                return CapturedFlushEvidence::Unknown(
                    CapturedFlushUnknownReason::InitialTaskNotCaptured,
                );
            };
            let Some(debt) = task.debt.filter(|_| !task.terminal_unknown) else {
                return CapturedFlushEvidence::Unknown(
                    CapturedFlushUnknownReason::InitialTaskUnquoted,
                );
            };
            if task.selected_memtable_versions.iter().any(|version| {
                task.consumed_memtable_versions
                    .binary_search(version)
                    .is_err()
            }) || task.consumed_memtable_versions.iter().any(|version| {
                *version == 0 || !shard.generations.contains_key(&SnapVersion::from(*version))
            }) {
                return CapturedFlushEvidence::Unknown(
                    CapturedFlushUnknownReason::InitialCoverageIncomplete,
                );
            }
            let consumed = task.consumed_memtable_versions.clone();
            (
                Some(InitialFlushTaskDebt {
                    capture_id: task.claim_id,
                    base_version: task.key.base_version,
                    data_sequence: task.key.data_sequence,
                    memtable_versions: task.selected_memtable_versions.clone(),
                    consumed_memtable_versions: consumed.clone(),
                    phase: task.phase,
                    debt,
                }),
                consumed,
            )
        } else {
            (None, Vec::new())
        };

        let mut generations = shard.generations.iter().collect::<Vec<_>>();
        generations.sort_unstable_by_key(|(snap_version, _)| **snap_version);
        let mut normal = Vec::with_capacity(generations.len());
        for (snap_version, generation) in generations {
            let raw_version = snap_version.into_inner();
            if consumed.binary_search(&raw_version).is_ok() {
                if generation.claim_id.is_some() {
                    return CapturedFlushEvidence::Unknown(
                        CapturedFlushUnknownReason::InitialCoverageOverlap,
                    );
                }
                continue;
            }
            let Some(debt) = generation
                .debt
                .filter(|_| !generation.debt_terminal_unknown)
            else {
                return CapturedFlushEvidence::Unknown(
                    CapturedFlushUnknownReason::NormalGenerationUnquoted,
                );
            };
            let Some(phase) = CapturedNormalFlushPhase::from_internal(generation.phase) else {
                return CapturedFlushEvidence::Unknown(
                    CapturedFlushUnknownReason::NormalGenerationTransitioning,
                );
            };
            if generation.claim_id.is_some() == matches!(phase, CapturedNormalFlushPhase::Sealed) {
                return CapturedFlushEvidence::Unknown(
                    CapturedFlushUnknownReason::LifecycleInconsistent,
                );
            }
            normal.push(CapturedNormalFlushDebt {
                snap_version: raw_version,
                capture_id: generation.claim_id,
                phase,
                debt,
            });
        }
        CapturedFlushEvidence::Known(CapturedFlushView {
            shard_id,
            shard_ver,
            incarnation,
            revision: self.revision.load(Ordering::Relaxed),
            writable,
            initial,
            normal,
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
        if generation.claim_id == Some(claim_id)
            && !matches!(generation.phase, ObligationPhase::Committed(_))
        {
            generation.claim_id = None;
            generation.phase = ObligationPhase::Sealed;
            self.advance_revision();
        }
    }

    fn record_result(&self, key: ObligationKey, claim_id: u64, result: Option<NormalFlushResult>) {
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
        if generation.claim_id != Some(claim_id)
            || !matches!(
                generation.phase,
                ObligationPhase::Running | ObligationPhase::ResultReady
            )
        {
            return;
        }
        if !result
            .zip(generation.debt)
            .is_some_and(|(result, debt)| debt.covers_result(result))
        {
            generation.debt = None;
            generation.debt_terminal_unknown = true;
        }
        generation.phase = ObligationPhase::ResultReady;
        self.advance_revision();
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
                ObligationPhase::Queued
                    | ObligationPhase::Running
                    | ObligationPhase::ResultReady
                    | ObligationPhase::Routed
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
                        ObligationPhase::Queued => NormalFlushObligationPhase::Queued,
                        ObligationPhase::Running => NormalFlushObligationPhase::Running,
                        ObligationPhase::ResultReady => NormalFlushObligationPhase::ResultReady,
                        ObligationPhase::Routed => NormalFlushObligationPhase::Routed,
                        ObligationPhase::Proposed(id) => NormalFlushObligationPhase::Proposed {
                            term: id.term,
                            index: id.index,
                        },
                        ObligationPhase::Committed(id) => NormalFlushObligationPhase::Committed {
                            term: id.term,
                            index: id.index,
                        },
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

/// Move-only publication guard for one serialized Full writable mutation.
/// Dropping it after an early return leaves the generation explicitly Unknown
/// until a later successful apply republishes a complete quote.
pub(crate) struct WritableFlushUpdate {
    ledger: Arc<FlushObligationLedger>,
    key: WritableKey,
    update_id: u64,
    previous_write_sequence: u64,
    finished: bool,
}

impl WritableFlushUpdate {
    pub(crate) fn finish(
        mut self,
        write_sequence: u64,
        debt: Option<NormalFlushDebt>,
        rotated: bool,
    ) {
        self.ledger
            .finish_writable_update(self.key, self.update_id, write_sequence, debt, rotated);
        self.finished = true;
    }
}

impl Drop for WritableFlushUpdate {
    fn drop(&mut self) {
        if !self.finished {
            self.ledger.finish_writable_update(
                self.key,
                self.update_id,
                self.previous_write_sequence,
                None,
                false,
            );
        }
    }
}

/// Move-only authority that finalizes one writable-to-immutable transition.
/// Dropping it publishes Unknown, keeping admission fail-closed after an early
/// return while allowing the immutable generation to be flushed normally.
pub(crate) struct NormalFlushTransition {
    ledger: Arc<FlushObligationLedger>,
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
    ledger: Arc<FlushObligationLedger>,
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

    fn worker_started(&self) {
        self.ledger
            .transition(self.key, self.claim_id, |phase| match phase {
                ObligationPhase::Queued | ObligationPhase::Running => {
                    Some(ObligationPhase::Running)
                }
                ObligationPhase::Transitioning(_)
                | ObligationPhase::Sealed
                | ObligationPhase::ResultReady
                | ObligationPhase::Routed
                | ObligationPhase::Proposed(_)
                | ObligationPhase::Committed(_) => None,
            });
    }

    fn result_ready(&self, change: &ChangeSet) {
        // Serialize and inspect worker output outside the ledger lock. Any
        // identity, encoding, file-count or property-bound mismatch makes the
        // generation permanently Unknown for this process incarnation.
        let result = self
            .matches(change)
            .then(|| NormalFlushResult::capture(change).ok())
            .flatten();
        self.ledger.record_result(self.key, self.claim_id, result);
    }

    fn routed(&self) {
        self.ledger
            .transition(self.key, self.claim_id, |phase| match phase {
                ObligationPhase::ResultReady | ObligationPhase::Routed => {
                    Some(ObligationPhase::Routed)
                }
                ObligationPhase::Transitioning(_)
                | ObligationPhase::Sealed
                | ObligationPhase::Queued
                | ObligationPhase::Running
                | ObligationPhase::Proposed(_)
                | ObligationPhase::Committed(_) => None,
            });
    }

    /// Records the exact locally accepted Raft proposal. This does not release
    /// the obligation; apply must first remove the immutable generation.
    pub fn proposed(&self, term: u64, index: u64) {
        let proposal = FlushProposalId { term, index };
        self.ledger
            .transition(self.key, self.claim_id, |phase| match phase {
                ObligationPhase::Routed => Some(ObligationPhase::Proposed(proposal)),
                ObligationPhase::Proposed(old) if old == proposal => Some(phase),
                ObligationPhase::Transitioning(_)
                | ObligationPhase::Sealed
                | ObligationPhase::Queued
                | ObligationPhase::Running
                | ObligationPhase::ResultReady
                | ObligationPhase::Proposed(_)
                | ObligationPhase::Committed(_) => None,
            });
    }

    /// Records commit without treating it as physical reclamation or applied
    /// memtable removal.
    pub fn committed(&self, term: u64, index: u64) {
        let proposal = FlushProposalId { term, index };
        self.ledger
            .transition(self.key, self.claim_id, |phase| match phase {
                ObligationPhase::Proposed(proposed) if proposed == proposal => {
                    Some(ObligationPhase::Committed(proposal))
                }
                ObligationPhase::Committed(committed) if committed == proposal => Some(phase),
                ObligationPhase::Transitioning(_)
                | ObligationPhase::Sealed
                | ObligationPhase::Queued
                | ObligationPhase::Running
                | ObligationPhase::ResultReady
                | ObligationPhase::Routed
                | ObligationPhase::Proposed(_)
                | ObligationPhase::Committed(_) => None,
            });
    }

    /// Keeps the same claim while routing a proposal again after Raft has
    /// explicitly dropped the previous attempt.
    pub fn reroute(&self) {
        self.ledger
            .transition(self.key, self.claim_id, |phase| match phase {
                ObligationPhase::Routed | ObligationPhase::Proposed(_) => {
                    Some(ObligationPhase::Routed)
                }
                ObligationPhase::Transitioning(_)
                | ObligationPhase::Sealed
                | ObligationPhase::Queued
                | ObligationPhase::Running
                | ObligationPhase::ResultReady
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

/// Move-only authority for one captured initial-flush task. Its immutable
/// input identity and quote follow every worker retry and Raft callback.
#[must_use = "dropping a pre-proposal obligation rearms its initial flush"]
pub(crate) struct InitialFlushObligation {
    ledger: Arc<FlushObligationLedger>,
    key: InitialFlushKey,
    claim_id: u64,
    armed: bool,
}

impl fmt::Debug for InitialFlushObligation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InitialFlushObligation")
            .field("key", &self.key)
            .field("claim_id", &self.claim_id)
            .finish_non_exhaustive()
    }
}

impl InitialFlushObligation {
    fn matches(&self, change: &ChangeSet) -> bool {
        change.has_initial_flush()
            && change.shard_id == self.key.shard_id
            && change.shard_ver == self.key.shard_ver
            && change.get_initial_flush().base_version == self.key.base_version
            && change.get_initial_flush().data_sequence == self.key.data_sequence
    }

    fn is_live(&self) -> bool {
        self.ledger
            .shards
            .lock()
            .unwrap()
            .get(&self.key.shard_id)
            .and_then(|shard| shard.initial_task.as_ref())
            .is_some_and(|task| task.key == self.key && task.claim_id == self.claim_id)
    }

    fn worker_started(&self) {
        self.ledger.update_initial(self.key, self.claim_id, |task| {
            if matches!(
                task.phase,
                InitialFlushPhase::Queued | InitialFlushPhase::Running
            ) {
                task.phase = InitialFlushPhase::Running;
            }
        });
    }

    fn quote(&self, debt: Option<InitialFlushDebt>) {
        self.ledger.update_initial(self.key, self.claim_id, |task| {
            if !matches!(task.phase, InitialFlushPhase::Running) {
                return;
            }
            if task.terminal_unknown {
                return;
            }
            match (task.debt, debt) {
                (Some(current), Some(observed)) if current != observed => {
                    task.debt = None;
                    task.terminal_unknown = true;
                }
                (Some(_), _) => {}
                (None, observed) => task.debt = observed,
            }
        });
    }

    fn result_ready(&self, change: &ChangeSet) {
        // Serialize on the flush worker, never under the ledger lock or on a
        // Raft/apply thread. Late RFStore metadata has a separate allowance.
        let encoded_bytes = self
            .matches(change)
            .then(|| change.write_to_bytes().ok().map(|bytes| bytes.len() as u64))
            .flatten();
        self.ledger.update_initial(self.key, self.claim_id, |task| {
            if !matches!(
                task.phase,
                InitialFlushPhase::Running | InitialFlushPhase::ResultReady
            ) {
                return;
            }
            if !encoded_bytes.zip(task.debt).is_some_and(|(bytes, debt)| {
                debt.covers_result(bytes)
                    && change.get_initial_flush().l0_creates.len() as u64 <= debt.l0_files
            }) {
                task.debt = None;
                task.terminal_unknown = true;
            }
            task.phase = InitialFlushPhase::ResultReady;
        });
    }

    fn routed(&self) {
        self.ledger.update_initial(self.key, self.claim_id, |task| {
            if matches!(
                task.phase,
                InitialFlushPhase::ResultReady | InitialFlushPhase::Routed
            ) {
                task.phase = InitialFlushPhase::Routed;
            }
        });
    }

    fn proposed(&self, term: u64, index: u64) {
        self.ledger.update_initial(self.key, self.claim_id, |task| {
            if matches!(task.phase, InitialFlushPhase::Routed) {
                task.phase = InitialFlushPhase::Proposed { term, index };
            }
        });
    }

    fn committed(&self, term: u64, index: u64) {
        self.ledger.update_initial(self.key, self.claim_id, |task| {
            if task.phase == (InitialFlushPhase::Proposed { term, index }) {
                task.phase = InitialFlushPhase::Committed { term, index };
            }
        });
    }

    fn reroute(&self) {
        self.ledger.update_initial(self.key, self.claim_id, |task| {
            if matches!(
                task.phase,
                InitialFlushPhase::Routed | InitialFlushPhase::Proposed { .. }
            ) {
                task.phase = InitialFlushPhase::Routed;
            }
        });
    }

    fn retry(mut self) {
        self.ledger.rearm_initial(self.key, self.claim_id, true);
        self.armed = false;
    }

    fn applied(mut self) {
        self.armed = false;
    }
}

impl Drop for InitialFlushObligation {
    fn drop(&mut self) {
        if self.armed {
            self.ledger.rearm_initial(self.key, self.claim_id, false);
        }
    }
}

#[derive(Debug)]
enum FlushObligationKind {
    Normal(NormalFlushObligation),
    Initial(InitialFlushObligation),
}

/// Local authority carried from one flush task through Raft proposal and
/// apply. It is never serialized into the replicated ChangeSet.
#[derive(Debug)]
#[must_use = "dropping a pre-proposal obligation rearms its flush"]
pub struct FlushObligation {
    kind: FlushObligationKind,
}

impl FlushObligation {
    pub(crate) fn normal(obligation: NormalFlushObligation) -> Self {
        Self {
            kind: FlushObligationKind::Normal(obligation),
        }
    }

    pub(crate) fn initial(obligation: InitialFlushObligation) -> Self {
        Self {
            kind: FlushObligationKind::Initial(obligation),
        }
    }

    fn shard_identity(&self) -> (u64, u64, u64) {
        match &self.kind {
            FlushObligationKind::Normal(obligation) => obligation.shard_identity(),
            FlushObligationKind::Initial(obligation) => (
                obligation.key.shard_id,
                obligation.key.shard_ver,
                obligation.key.incarnation,
            ),
        }
    }

    fn is_live(&self) -> bool {
        match &self.kind {
            FlushObligationKind::Normal(_) => true,
            FlushObligationKind::Initial(obligation) => obligation.is_live(),
        }
    }

    fn matches(&self, change: &ChangeSet) -> bool {
        match &self.kind {
            FlushObligationKind::Normal(obligation) => obligation.matches(change),
            FlushObligationKind::Initial(obligation) => obligation.matches(change),
        }
    }

    pub(crate) fn worker_started(&self) {
        match &self.kind {
            FlushObligationKind::Normal(obligation) => obligation.worker_started(),
            FlushObligationKind::Initial(obligation) => obligation.worker_started(),
        }
    }

    pub(crate) fn quote_initial(&self, debt: Option<InitialFlushDebt>) {
        if let FlushObligationKind::Initial(obligation) = &self.kind {
            obligation.quote(debt);
        }
    }

    pub(crate) fn result_ready(&self, change: &ChangeSet) {
        match &self.kind {
            FlushObligationKind::Normal(obligation) => obligation.result_ready(change),
            FlushObligationKind::Initial(obligation) => obligation.result_ready(change),
        }
    }

    fn routed(&self) {
        match &self.kind {
            FlushObligationKind::Normal(obligation) => obligation.routed(),
            FlushObligationKind::Initial(obligation) => obligation.routed(),
        }
    }

    /// Records the exact Raft proposal identity without releasing the debt.
    pub fn proposed(&self, term: u64, index: u64) {
        match &self.kind {
            FlushObligationKind::Normal(obligation) => obligation.proposed(term, index),
            FlushObligationKind::Initial(obligation) => obligation.proposed(term, index),
        }
    }

    /// Records commit; only state-machine apply retires the obligation.
    pub fn committed(&self, term: u64, index: u64) {
        match &self.kind {
            FlushObligationKind::Normal(obligation) => obligation.committed(term, index),
            FlushObligationKind::Initial(obligation) => obligation.committed(term, index),
        }
    }

    /// Keeps the same claim after Raft explicitly drops the prior attempt.
    pub fn reroute(&self) {
        match &self.kind {
            FlushObligationKind::Normal(obligation) => obligation.reroute(),
            FlushObligationKind::Initial(obligation) => obligation.reroute(),
        }
    }

    /// Rearms the task after an explicit rejected proposal.
    pub fn retry(self) {
        match self.kind {
            FlushObligationKind::Normal(obligation) => obligation.retry(),
            FlushObligationKind::Initial(obligation) => obligation.retry(),
        }
    }

    /// Disarms the callback after the apply path has settled the ledger.
    pub fn applied(self) {
        match self.kind {
            FlushObligationKind::Normal(obligation) => obligation.applied(),
            FlushObligationKind::Initial(obligation) => obligation.applied(),
        }
    }
}

/// Local envelope carried from KVEngine flush completion to rfstore proposal.
/// The authority is never encoded into the replicated ChangeSet.
#[derive(Debug)]
#[must_use = "dropping a metadata change may rearm its flush obligation"]
pub struct EngineMetaChange {
    change_set: ChangeSet,
    flush_obligation: Option<FlushObligation>,
}

impl EngineMetaChange {
    /// Wraps a metadata change that has no local flush obligation.
    pub fn new(change_set: ChangeSet) -> Self {
        Self {
            change_set,
            flush_obligation: None,
        }
    }

    pub(crate) fn flush_shard_identity(&self) -> Option<(u64, u64, u64)> {
        self.flush_obligation
            .as_ref()
            .map(FlushObligation::shard_identity)
    }

    pub(crate) fn flush_is_live(&self) -> bool {
        self.flush_obligation
            .as_ref()
            .is_none_or(FlushObligation::is_live)
    }

    pub(crate) fn flush(change_set: ChangeSet, obligation: FlushObligation) -> Self {
        assert!(obligation.matches(&change_set));
        obligation.routed();
        Self {
            change_set,
            flush_obligation: Some(obligation),
        }
    }

    /// Splits the local envelope into its replicated command and move-only
    /// flush authority.
    pub fn into_parts(self) -> (ChangeSet, Option<FlushObligation>) {
        (self.change_set, self.flush_obligation)
    }

    /// Reassembles an envelope while preserving proposal-retry ownership.
    pub fn from_parts(change_set: ChangeSet, flush_obligation: Option<FlushObligation>) -> Self {
        assert!(
            flush_obligation
                .as_ref()
                .is_none_or(|obligation| obligation.matches(&change_set)),
            "flush obligation does not match ChangeSet"
        );
        Self {
            change_set,
            flush_obligation,
        }
    }
}

impl Deref for EngineMetaChange {
    type Target = ChangeSet;

    fn deref(&self) -> &Self::Target {
        &self.change_set
    }
}

/// Worker and proposal phase of one captured initial-flush snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InitialFlushPhase {
    /// The task is published, but its worker has not computed a quote.
    Queued,
    /// A worker attempt is preparing or persisting the captured data.
    Running,
    /// DFS output is ready and waiting behind older shard work.
    ResultReady,
    /// The result is routed to Raft but has not been accepted there.
    Routed,
    /// The result was accepted under this Raft proposal identity.
    Proposed {
        /// Raft term at local proposal acceptance.
        term: u64,
        /// Raft log index at local proposal acceptance.
        index: u64,
    },
    /// The same proposal committed and is waiting for apply.
    Committed {
        /// Raft term of the committed proposal.
        term: u64,
        /// Raft log index of the committed proposal.
        index: u64,
    },
}

/// Evidence for the single captured initial-flush task. This excludes normal
/// generations, the writable memtable, future work and physical owner IO.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InitialFlushObligationEvidence {
    /// The captured task has a quote, or initial flush is already applied.
    Known(InitialFlushKnownObligations),
    /// Current task identity or its metadata bound is not proven.
    Unknown(InitialFlushUnknownReason),
}

/// Reason an initial-flush task cannot be used as quoted evidence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InitialFlushUnknownReason {
    /// No installed shard exists.
    ShardMissing,
    /// The installed shard version changed.
    ShardVersionChanged,
    /// The installed shard was replaced during capture.
    ShardReplaced,
    /// No reconstructed ledger record exists.
    LedgerMissing,
    /// The ledger describes another shard incarnation.
    LedgerIdentityChanged,
    /// A concurrent ledger mutation invalidated the evidence read.
    LedgerChanged,
    /// Initial flush is needed, but no task owns its captured snapshot yet.
    TaskNotCaptured,
    /// The task quote is absent, conflicting, or contradicted by its result.
    UnquotedTask,
}

/// Versioned view of one installed shard's initial-flush obligation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InitialFlushKnownObligations {
    /// Installed shard identifier.
    pub shard_id: u64,
    /// Installed shard epoch version.
    pub shard_ver: u64,
    /// Process-local shard identity; restart and replacement invalidate it.
    pub incarnation: u64,
    /// Revision shared by all local flush-obligation mutations.
    pub revision: u64,
    /// The captured initial task, or None only after initial flush is applied.
    pub task: Option<InitialFlushTaskDebt>,
}

/// Metadata debt and immutable identity of the worker's captured initial task.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InitialFlushTaskDebt {
    /// Unique local capture/claim identity, preserved across all task retries.
    pub capture_id: u64,
    /// Captured snapshot base version.
    pub base_version: u64,
    /// Captured snapshot data sequence.
    pub data_sequence: u64,
    /// Exact immutable memtables materialized by this captured task.
    pub memtable_versions: Vec<u64>,
    /// Exact immutable generations removed when this initial flush applies,
    /// including empty, property-only and out-of-range generations.
    pub consumed_memtable_versions: Vec<u64>,
    /// Current worker/proposal lifecycle phase.
    pub phase: InitialFlushPhase,
    /// Upper bound for this one initial-flush ChangeSet only.
    pub debt: InitialFlushDebt,
}

/// One coherent, revisioned view of the current writable generation and flush
/// work whose immutable inputs have already been captured by this process. It
/// deliberately excludes accepted-but-not-applied input, future writes after
/// this revision and all physical owner IO; consequently it cannot by itself
/// authorize Witness owner selection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CapturedFlushEvidence {
    /// Writable, initial and every remaining immutable generation are proven
    /// under one ledger lock.
    Known(CapturedFlushView),
    /// The captured immutable/task scope cannot be proven coherently.
    Unknown(CapturedFlushUnknownReason),
}

/// Reason the captured immutable/task scope must remain fail-closed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CapturedFlushUnknownReason {
    /// No installed shard exists.
    ShardMissing,
    /// The installed shard version differs from the requested version.
    ShardVersionChanged,
    /// The installed shard was replaced while evidence was captured.
    ShardReplaced,
    /// No ledger record exists for the installed shard.
    LedgerMissing,
    /// The ledger belongs to another version or process-local incarnation.
    LedgerIdentityChanged,
    /// The ledger changed after the coherent view was released.
    LedgerChanged,
    /// Full apply is mutating one or more writable CF/property components.
    WritableGenerationUpdating,
    /// Current writable rows/properties/txn summaries have no valid quote.
    WritableGenerationUnquoted,
    /// Initial flush is required but no task owns its captured snapshot.
    InitialTaskNotCaptured,
    /// The captured initial task has no valid result upper bound.
    InitialTaskUnquoted,
    /// Selected/consumed identities are inconsistent with this ledger.
    InitialCoverageIncomplete,
    /// A consumed generation also has independently claimed normal work.
    InitialCoverageOverlap,
    /// A remaining generation is still publishing its immutable quote.
    NormalGenerationTransitioning,
    /// A remaining generation has no valid normal-flush upper bound.
    NormalGenerationUnquoted,
    /// Claim ownership and lifecycle phase contradict each other.
    LifecycleInconsistent,
}

/// Captured writable, initial task and normal generations not consumed by it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CapturedFlushView {
    /// Installed shard identifier.
    pub shard_id: u64,
    /// Installed shard epoch version.
    pub shard_ver: u64,
    /// Process-local shard identity.
    pub incarnation: u64,
    /// Revision shared by writable, initial and normal portions of this view.
    pub revision: u64,
    /// Current stable writable generation and its eventual flush bound.
    pub writable: CapturedWritableFlushDebt,
    /// Captured initial task, absent only after initial flush has applied.
    pub initial: Option<InitialFlushTaskDebt>,
    /// Remaining normal generations, including claimed in-flight tasks.
    pub normal: Vec<CapturedNormalFlushDebt>,
}

impl CapturedFlushView {
    /// Aggregate every future flush ChangeSet covered by this exact ledger
    /// revision. The writable generation is counted once because a drain must
    /// switch and flush it after business input is sealed. Generations consumed
    /// by the initial task were already removed from `normal` during capture,
    /// so their debt is never counted twice.
    ///
    /// This is semantic Full evidence, not a Witness IO quote. A caller must
    /// separately account for SwitchMemTable, Raft entry framing, complete
    /// ShardMeta images, Ready batches and every physical RFEngine copy.
    pub fn aggregate_debt(&self) -> crate::Result<CapturedFlushDebt> {
        let mut debt = CapturedFlushDebt {
            change_sets: 1,
            change_set_bytes: self.writable.debt.change_set_bytes,
            l0_files: self.writable.debt.l0_files,
            max_change_set_bytes: self.writable.debt.change_set_bytes,
        };
        if let Some(initial) = &self.initial {
            debt.add(initial.debt.change_set_bytes, initial.debt.l0_files)?;
        }
        for generation in &self.normal {
            debt.add(generation.debt.change_set_bytes, generation.debt.l0_files)?;
        }
        Ok(debt)
    }
}

/// Aggregate metadata debt for the future flush ChangeSets in one coherent
/// [`CapturedFlushView`]. It deliberately excludes the SwitchMemTable command
/// and all physical persistence overhead.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CapturedFlushDebt {
    /// Number of future EngineMeta ChangeSets, including the writable
    /// generation's eventual normal flush.
    pub change_sets: u64,
    /// Sum of their independently proven encoded ChangeSet upper bounds.
    pub change_set_bytes: u64,
    /// Sum of the maximum newly described L0 files.
    pub l0_files: u64,
    /// Largest independently proven encoded ChangeSet bound. The aggregate
    /// byte count cannot establish RFEngine's per-Ready encoding limit.
    pub max_change_set_bytes: u64,
}

impl CapturedFlushDebt {
    /// Conservative final encoded ShardMeta image after every captured flush.
    ///
    /// ChangeSet bytes cover all externally supplied metadata. Applying a
    /// normal flush can additionally persist one `unconverted_l0s` varint per
    /// new file, and merging commands can grow scalar/length prefixes. The
    /// current image is retained in the bound because initial flush may merge
    /// existing properties even when it replaces the rest of the metadata.
    pub fn final_shard_meta_bytes_bound(self, current_image_bytes: u64) -> crate::Result<u64> {
        const HIDDEN_L0_ID_BYTES: u64 = 11;
        const MERGED_COMMAND_ENVELOPE_BYTES: u64 = 64;

        current_image_bytes
            .checked_add(self.change_set_bytes)
            .and_then(|bytes| {
                self.l0_files
                    .checked_mul(HIDDEN_L0_ID_BYTES)
                    .and_then(|extra| bytes.checked_add(extra))
            })
            .and_then(|bytes| {
                self.change_sets
                    .checked_mul(MERGED_COMMAND_ENVELOPE_BYTES)
                    .and_then(|extra| bytes.checked_add(extra))
            })
            .ok_or_else(captured_flush_debt_overflow)
    }

    fn add(&mut self, change_set_bytes: u64, l0_files: u64) -> crate::Result<()> {
        self.change_sets = self
            .change_sets
            .checked_add(1)
            .ok_or_else(captured_flush_debt_overflow)?;
        self.change_set_bytes = self
            .change_set_bytes
            .checked_add(change_set_bytes)
            .ok_or_else(captured_flush_debt_overflow)?;
        self.l0_files = self
            .l0_files
            .checked_add(l0_files)
            .ok_or_else(captured_flush_debt_overflow)?;
        self.max_change_set_bytes = self.max_change_set_bytes.max(change_set_bytes);
        Ok(())
    }
}

fn captured_flush_debt_overflow() -> crate::Error {
    crate::Error::Other(tikv_util::box_err!("captured flush debt overflow"))
}

/// Stable current writable generation published after one complete Full
/// apply mutation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CapturedWritableFlushDebt {
    /// Process-local writable identity; changes exactly when switch publishes
    /// a new writable memtable.
    pub generation: u64,
    /// Highest Full write sequence represented by this quote.
    pub write_sequence: u64,
    /// Conservative bound if this writable memtable is switched immediately.
    pub debt: NormalFlushDebt,
}

/// One remaining immutable generation and its current captured-task state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CapturedNormalFlushDebt {
    /// Memtable snapshot version.
    pub snap_version: u64,
    /// Current claim identity, or None while the generation is merely sealed.
    pub capture_id: Option<u64>,
    /// Worker/proposal lifecycle for this generation.
    pub phase: CapturedNormalFlushPhase,
    /// Proven metadata bound for its eventual normal-flush ChangeSet.
    pub debt: NormalFlushDebt,
}

/// Captured normal-flush lifecycle exposed by the coherent evidence view.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CapturedNormalFlushPhase {
    /// Registered immutable generation not yet claimed by a task.
    Sealed,
    /// Task published to the worker queue.
    Queued,
    /// Worker is preparing or persisting the immutable input.
    Running,
    /// Validated result waits behind older shard work.
    ResultReady,
    /// Result is routed to Raft but not yet accepted.
    Routed,
    /// Result was accepted under this Raft proposal identity.
    Proposed {
        /// Raft term at local proposal acceptance.
        term: u64,
        /// Raft log index at local proposal acceptance.
        index: u64,
    },
    /// The same proposal committed and is waiting for apply.
    Committed {
        /// Raft term of the committed proposal.
        term: u64,
        /// Raft log index of the committed proposal.
        index: u64,
    },
}

impl CapturedNormalFlushPhase {
    fn from_internal(phase: ObligationPhase) -> Option<Self> {
        Some(match phase {
            ObligationPhase::Transitioning(_) => return None,
            ObligationPhase::Sealed => Self::Sealed,
            ObligationPhase::Queued => Self::Queued,
            ObligationPhase::Running => Self::Running,
            ObligationPhase::ResultReady => Self::ResultReady,
            ObligationPhase::Routed => Self::Routed,
            ObligationPhase::Proposed(id) => Self::Proposed {
                term: id.term,
                index: id.index,
            },
            ObligationPhase::Committed(id) => Self::Committed {
                term: id.term,
                index: id.index,
            },
        })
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
    /// The task has been claimed and published to the worker queue.
    Queued,
    /// A worker attempt is preparing or persisting the generation.
    Running,
    /// The validated DFS result is waiting behind older shard work.
    ResultReady,
    /// The result is routed to Raft but has not been accepted there.
    Routed,
    /// The ChangeSet was accepted under this Raft proposal identity.
    Proposed {
        /// Raft term at local proposal acceptance.
        term: u64,
        /// Raft log index at local proposal acceptance.
        index: u64,
    },
    /// The same ChangeSet committed and is waiting for apply.
    Committed {
        /// Raft term of the committed proposal.
        term: u64,
        /// Raft log index of the committed proposal.
        index: u64,
    },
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

    fn publish_writable(
        ledger: &FlushObligationLedger,
        shard_id: u64,
        shard_ver: u64,
        incarnation: u64,
        write_sequence: u64,
    ) {
        assert!(ledger.publish_writable(
            shard_id,
            shard_ver,
            incarnation,
            write_sequence,
            Some(debt(64)),
        ));
    }

    fn route_normal(
        obligation: &NormalFlushObligation,
        shard_id: u64,
        shard_ver: u64,
        snap_version: u64,
    ) {
        let mut change = ChangeSet::new();
        change.set_shard_id(shard_id);
        change.set_shard_ver(shard_ver);
        change.mut_flush().set_version(snap_version);
        obligation.worker_started();
        obligation.result_ready(&change);
        obligation.routed();
    }

    #[test]
    fn test_captured_flush_debt_aggregates_each_future_change_set_once() {
        let view = CapturedFlushView {
            shard_id: 7,
            shard_ver: 3,
            incarnation: 11,
            revision: 13,
            writable: CapturedWritableFlushDebt {
                generation: 17,
                write_sequence: 19,
                debt: debt(10),
            },
            initial: Some(InitialFlushTaskDebt {
                capture_id: 23,
                base_version: 29,
                data_sequence: 31,
                memtable_versions: vec![37],
                consumed_memtable_versions: vec![37, 41],
                phase: InitialFlushPhase::Queued,
                debt: InitialFlushDebt {
                    change_set_bytes: 20,
                    l0_files: 3,
                },
            }),
            normal: vec![CapturedNormalFlushDebt {
                snap_version: 43,
                capture_id: None,
                phase: CapturedNormalFlushPhase::Sealed,
                debt: debt(30),
            }],
        };

        assert_eq!(
            view.aggregate_debt().unwrap(),
            CapturedFlushDebt {
                change_sets: 3,
                change_set_bytes: 60,
                l0_files: 7,
                max_change_set_bytes: 30,
            }
        );
    }

    #[test]
    fn test_captured_flush_debt_bounds_final_shard_meta_image() {
        let debt = CapturedFlushDebt {
            change_sets: 3,
            change_set_bytes: 60,
            l0_files: 7,
            max_change_set_bytes: 30,
        };
        assert_eq!(
            debt.final_shard_meta_bytes_bound(100).unwrap(),
            100 + 60 + 7 * 11 + 3 * 64
        );
        CapturedFlushDebt {
            change_sets: u64::MAX,
            ..debt
        }
        .final_shard_meta_bytes_bound(100)
        .unwrap_err();
        debt.final_shard_meta_bytes_bound(u64::MAX).unwrap_err();
    }

    #[test]
    fn test_captured_flush_debt_overflow_is_unknown() {
        let view = CapturedFlushView {
            shard_id: 7,
            shard_ver: 3,
            incarnation: 11,
            revision: 13,
            writable: CapturedWritableFlushDebt {
                generation: 17,
                write_sequence: 19,
                debt: debt(u64::MAX),
            },
            initial: None,
            normal: vec![CapturedNormalFlushDebt {
                snap_version: 43,
                capture_id: None,
                phase: CapturedNormalFlushPhase::Sealed,
                debt: debt(1),
            }],
        };

        view.aggregate_debt().unwrap_err();
    }

    #[test]
    fn test_writable_capture_is_atomic_and_rotates_generation() {
        let ledger = FlushObligationLedger::new();
        ledger.replace_shard(7, 3, 11, false, []);
        assert_eq!(
            ledger.captured_evidence(7, 3, 11),
            CapturedFlushEvidence::Unknown(CapturedFlushUnknownReason::WritableGenerationUnquoted)
        );

        publish_writable(&ledger, 7, 3, 11, 100);
        let CapturedFlushEvidence::Known(initial) = ledger.captured_evidence(7, 3, 11) else {
            panic!("published writable quote must be captured");
        };
        let initial_generation = initial.writable.generation;
        assert_eq!(initial.writable.write_sequence, 100);
        assert_eq!(initial.writable.debt, debt(64));

        let update = ledger.begin_writable_update(7, 3, 11).unwrap();
        assert_eq!(
            ledger.captured_evidence(7, 3, 11),
            CapturedFlushEvidence::Unknown(CapturedFlushUnknownReason::WritableGenerationUpdating)
        );
        update.finish(101, Some(debt(80)), false);
        let CapturedFlushEvidence::Known(updated) = ledger.captured_evidence(7, 3, 11) else {
            panic!("completed writable mutation must republish one quote");
        };
        assert_eq!(updated.writable.generation, initial_generation);
        assert_eq!(updated.writable.write_sequence, 101);
        assert_eq!(updated.writable.debt, debt(80));

        let abandoned = ledger.begin_writable_update(7, 3, 11).unwrap();
        drop(abandoned);
        assert_eq!(
            ledger.captured_evidence(7, 3, 11),
            CapturedFlushEvidence::Unknown(CapturedFlushUnknownReason::WritableGenerationUnquoted)
        );
        publish_writable(&ledger, 7, 3, 11, 101);

        let switch = ledger.begin_writable_update(7, 3, 11).unwrap();
        switch.finish(102, Some(debt(40)), true);
        let CapturedFlushEvidence::Known(rotated) = ledger.captured_evidence(7, 3, 11) else {
            panic!("writable switch must publish the replacement generation");
        };
        assert_ne!(rotated.writable.generation, initial_generation);
        assert_eq!(rotated.writable.write_sequence, 102);
        assert_eq!(rotated.writable.debt, debt(40));

        let stale = ledger.begin_writable_update(7, 3, 11).unwrap();
        ledger.replace_shard(7, 4, 12, false, []);
        stale.finish(999, Some(debt(999)), true);
        assert_eq!(
            ledger.captured_evidence(7, 4, 12),
            CapturedFlushEvidence::Unknown(CapturedFlushUnknownReason::WritableGenerationUnquoted)
        );
    }

    #[test]
    fn test_generations_are_charged_once_and_complete_independently() {
        let ledger = FlushObligationLedger::new();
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
    fn test_captured_view_unions_initial_consumed_set_and_remaining_normal_work() {
        let ledger = FlushObligationLedger::new();
        ledger.replace_shard(
            7,
            3,
            11,
            true,
            [
                (SnapVersion::from(103), Some(debt(103))),
                (SnapVersion::from(106), Some(debt(106))),
                (SnapVersion::from(109), Some(debt(109))),
                (SnapVersion::from(120), Some(debt(120))),
            ],
        );
        publish_writable(&ledger, 7, 3, 11, 100);
        let initial = ledger
            .claim_initial(7, 3, 11, 100, 10, vec![106, 109], vec![103, 106, 109])
            .unwrap();
        initial.worker_started();
        initial.quote(Some(InitialFlushDebt {
            change_set_bytes: 4096,
            l0_files: 2,
        }));

        let CapturedFlushEvidence::Known(view) = ledger.captured_evidence(7, 3, 11) else {
            panic!("exact initial coverage should produce one coherent view");
        };
        let initial_view = view.initial.unwrap();
        assert_eq!(initial_view.memtable_versions, vec![106, 109]);
        assert_eq!(initial_view.consumed_memtable_versions, vec![103, 106, 109]);
        assert_eq!(
            view.normal
                .iter()
                .map(|generation| generation.snap_version)
                .collect::<Vec<_>>(),
            vec![120]
        );

        let normal = ledger.claim(7, 3, 11, SnapVersion::from(120)).unwrap();
        let CapturedFlushEvidence::Known(claimed) = ledger.captured_evidence(7, 3, 11) else {
            panic!("a claimed remaining task is part of captured evidence");
        };
        assert!(claimed.normal[0].capture_id.is_some());
        assert_eq!(claimed.normal[0].phase, CapturedNormalFlushPhase::Queued);
        drop(normal);

        let overlap = ledger.claim(7, 3, 11, SnapVersion::from(103)).unwrap();
        assert_eq!(
            ledger.captured_evidence(7, 3, 11),
            CapturedFlushEvidence::Unknown(CapturedFlushUnknownReason::InitialCoverageOverlap)
        );
        drop(overlap);
    }

    #[test]
    fn test_captured_view_rejects_incomplete_initial_coverage() {
        let ledger = FlushObligationLedger::new();
        ledger.replace_shard(7, 3, 11, true, [(SnapVersion::from(106), Some(debt(106)))]);
        publish_writable(&ledger, 7, 3, 11, 100);
        let initial = ledger
            .claim_initial(7, 3, 11, 100, 10, vec![106], vec![106, 109])
            .unwrap();
        initial.worker_started();
        initial.quote(Some(InitialFlushDebt {
            change_set_bytes: 4096,
            l0_files: 1,
        }));

        assert_eq!(
            ledger.captured_evidence(7, 3, 11),
            CapturedFlushEvidence::Unknown(CapturedFlushUnknownReason::InitialCoverageIncomplete)
        );
    }

    #[test]
    fn test_drop_rearms_and_old_incarnation_cannot_release_new_debt() {
        let ledger = FlushObligationLedger::new();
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
        let ledger = FlushObligationLedger::new();
        ledger.replace_shard(7, 3, 12, false, [(SnapVersion::from(10), Some(debt(500)))]);
        assert!(!ledger.register(7, 3, 11, SnapVersion::from(20), Some(debt(100)), false,));
        let snapshot = ledger.snapshot();
        assert_eq!(snapshot.generations, 1);
        assert_eq!(snapshot.change_set_bytes, 500);
        assert_eq!(snapshot.entries[0].incarnation, 12);
    }

    #[test]
    fn test_transition_is_unknown_until_its_token_finalizes() {
        let ledger = FlushObligationLedger::new();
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
        let ledger = FlushObligationLedger::new();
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
        let ledger = FlushObligationLedger::new();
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
        let ledger = FlushObligationLedger::new();
        ledger.replace_shard(7, 3, 12, false, [(SnapVersion::from(10), Some(debt(500)))]);
        let obligation = ledger.claim(7, 3, 12, SnapVersion::from(10)).unwrap();
        route_normal(&obligation, 7, 3, 10);

        ledger.replace_shard(7, 3, 12, false, []);

        let snapshot = ledger.snapshot();
        assert_eq!(snapshot.generations, 1);
        assert_eq!(
            snapshot.entries[0].phase,
            NormalFlushObligationPhase::Routed
        );
        drop(obligation);
    }

    #[test]
    fn test_recovery_reconcile_adds_parent_generation() {
        let ledger = FlushObligationLedger::new();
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
        let ledger = FlushObligationLedger::new();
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
        let ledger = FlushObligationLedger::new();
        ledger.replace_shard(7, 3, 12, true, [(SnapVersion::from(10), Some(debt(500)))]);
        let obligation = ledger.claim(7, 3, 12, SnapVersion::from(10)).unwrap();
        route_normal(&obligation, 7, 3, 10);
        obligation.proposed(5, 42);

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
        assert_eq!(
            entry.phase,
            NormalFlushObligationPhase::Proposed { term: 5, index: 42 }
        );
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
        let ledger = FlushObligationLedger::new();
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
        let ledger = FlushObligationLedger::new();
        ledger.replace_shard(7, 3, 11, false, [(SnapVersion::from(10), Some(debt(100)))]);
        let obligation = ledger.claim(7, 3, 11, SnapVersion::from(10)).unwrap();
        route_normal(&obligation, 7, 3, 10);
        obligation.proposed(5, 42);
        drop(obligation);
        assert!(ledger.claim(7, 3, 11, SnapVersion::from(10)).is_none());

        ledger.complete_applied(7, 3, 11, SnapVersion::from(10));
        assert_eq!(ledger.snapshot().generations, 0);
    }

    #[test]
    fn test_normal_flush_tracks_worker_result_and_exact_proposal_identity() {
        let ledger = FlushObligationLedger::new();
        ledger.replace_shard(7, 3, 11, false, [(SnapVersion::from(10), Some(debt(512)))]);
        publish_writable(&ledger, 7, 3, 11, 9);
        let obligation = ledger.claim(7, 3, 11, SnapVersion::from(10)).unwrap();
        assert_eq!(
            ledger.snapshot().entries[0].phase,
            NormalFlushObligationPhase::Queued
        );

        obligation.worker_started();
        assert_eq!(
            ledger.snapshot().entries[0].phase,
            NormalFlushObligationPhase::Running
        );
        let CapturedFlushEvidence::Known(running) = ledger.captured_evidence(7, 3, 11) else {
            panic!("running normal task must remain captured");
        };
        assert_eq!(running.normal[0].phase, CapturedNormalFlushPhase::Running);
        let mut change = ChangeSet::new();
        change.set_shard_id(7);
        change.set_shard_ver(3);
        change.mut_flush().set_version(10);
        obligation.result_ready(&change);
        assert_eq!(
            ledger.snapshot().entries[0].phase,
            NormalFlushObligationPhase::ResultReady
        );
        obligation.routed();
        obligation.proposed(5, 42);
        obligation.committed(6, 42);
        assert_eq!(
            ledger.snapshot().entries[0].phase,
            NormalFlushObligationPhase::Proposed { term: 5, index: 42 }
        );
        obligation.committed(5, 42);
        assert_eq!(
            ledger.snapshot().entries[0].phase,
            NormalFlushObligationPhase::Committed { term: 5, index: 42 }
        );

        // A committed callback cannot rearm work that has not yet applied.
        obligation.retry();
        assert!(ledger.claim(7, 3, 11, SnapVersion::from(10)).is_none());
    }

    #[test]
    fn test_normal_flush_result_exceeding_quote_stays_unknown_after_retry() {
        let ledger = FlushObligationLedger::new();
        ledger.replace_shard(7, 3, 11, false, [(SnapVersion::from(10), Some(debt(100)))]);
        let obligation = ledger.claim(7, 3, 11, SnapVersion::from(10)).unwrap();
        obligation.worker_started();
        let mut change = ChangeSet::new();
        change.set_shard_id(7);
        change.set_shard_ver(3);
        change.mut_flush().set_version(10);
        change
            .mut_flush()
            .mut_properties()
            .mut_keys()
            .push("large-property".to_owned());
        change
            .mut_flush()
            .mut_properties()
            .mut_values()
            .push(vec![0xff; 128]);
        obligation.result_ready(&change);
        obligation.routed();
        obligation.retry();

        assert_eq!(
            ledger.evidence(7, 3, 11),
            NormalFlushObligationEvidence::Unknown(NormalFlushUnknownReason::UnquotedGeneration)
        );
    }

    #[test]
    fn test_rejected_proposal_reuses_the_same_generation() {
        let ledger = FlushObligationLedger::new();
        ledger.replace_shard(8, 4, 21, false, [(SnapVersion::from(40), None)]);
        let obligation = ledger.claim(8, 4, 21, SnapVersion::from(40)).unwrap();
        route_normal(&obligation, 8, 4, 40);
        obligation.proposed(5, 55);
        obligation.retry();
        let retry = ledger.claim(8, 4, 21, SnapVersion::from(40)).unwrap();
        route_normal(&retry, 8, 4, 40);
        retry.proposed(6, 55);
        retry.committed(6, 55);
        ledger.complete_applied(8, 4, 21, SnapVersion::from(40));
        retry.applied();
        assert_eq!(ledger.snapshot().generations, 0);
    }

    #[test]
    fn test_dropped_proposal_can_record_retry_index() {
        let ledger = FlushObligationLedger::new();
        ledger.replace_shard(8, 4, 21, false, [(SnapVersion::from(40), None)]);
        let obligation = ledger.claim(8, 4, 21, SnapVersion::from(40)).unwrap();
        route_normal(&obligation, 8, 4, 40);
        obligation.proposed(5, 55);
        obligation.reroute();
        obligation.proposed(6, 89);

        let snapshot = ledger.snapshot();
        assert_eq!(
            snapshot.entries[0].phase,
            NormalFlushObligationPhase::Proposed { term: 6, index: 89 }
        );
        ledger.complete_applied(8, 4, 21, SnapVersion::from(40));
        obligation.applied();
    }

    #[test]
    fn test_production_evidence_quotes_only_unclaimed_immutable_generations() {
        let ledger = FlushObligationLedger::new();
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
        let ledger = FlushObligationLedger::new();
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
        let ledger = FlushObligationLedger::new();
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

#[cfg(test)]
#[path = "tests/test_initial_flush_obligation.rs"]
mod initial_tests;
