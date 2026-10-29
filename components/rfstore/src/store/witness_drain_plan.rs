// Copyright 2026 PingCAP, Inc.

//! Versioned Full-to-Witness evidence for one finite drain episode. The wire
//! plan proves only future flush metadata under a sealed Full Raft frontier;
//! the Witness must still project its exact suffix and reserve every physical
//! RFEngine copy before accepting the triggering Append.

use kvengine::{CapturedFlushDebt, CapturedFlushView};
use kvproto::raft_serverpb::WitnessDrainPlan;
use protobuf::Message;
use uuid::Uuid;

use crate::{Error, Result};

pub(crate) const WITNESS_DRAIN_PLAN_FORMAT_VERSION: u32 = 1;

/// Full Raft frontier at the instant business input is sealed. A drain plan is
/// valid only after every accepted entry has committed and applied.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct WitnessDrainFrontier {
    pub(crate) applied_index: u64,
    pub(crate) commit_index: u64,
    pub(crate) last_index: u64,
}

impl WitnessDrainFrontier {
    fn sealed_index(self) -> Result<u64> {
        if self.applied_index == 0
            || self.applied_index != self.commit_index
            || self.commit_index != self.last_index
        {
            return Err(invalid_plan(
                "Full drain frontier is not nonzero, committed and fully applied",
            ));
        }
        Ok(self.last_index)
    }
}

/// Parsed immutable plan identity. Full uses the captured ledger fields to
/// invalidate stale retries; W uses the UUID and source frontier to bind its
/// local suffix/owner admission to the same episode.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ValidatedWitnessDrainPlan {
    pub(crate) id: Uuid,
    pub(crate) source_index: u64,
    pub(crate) flush_ledger_incarnation: u64,
    pub(crate) flush_ledger_revision: u64,
    pub(crate) writable_generation: u64,
    pub(crate) writable_write_sequence: u64,
    pub(crate) flush: CapturedFlushDebt,
}

impl ValidatedWitnessDrainPlan {
    /// Revalidate the Full-local ledger/frontier before attaching a plan to a
    /// retry. Any phase transition, writable mutation or new Raft entry makes
    /// the immutable plan stale even if its aggregate byte count is unchanged.
    pub(crate) fn matches_full_evidence(
        self,
        frontier: WitnessDrainFrontier,
        evidence: &CapturedFlushView,
    ) -> Result<bool> {
        let source_index = frontier.sealed_index()?;
        let flush = evidence.aggregate_debt()?;
        Ok(self.source_index == source_index
            && self.flush_ledger_incarnation == evidence.incarnation
            && self.flush_ledger_revision == evidence.revision
            && self.writable_generation == evidence.writable.generation
            && self.writable_write_sequence == evidence.writable.write_sequence
            && self.flush == flush)
    }
}

/// Build one immutable wire plan after Full has stopped business proposals and
/// reached a fully applied Raft tip. `id` is retained across retransmission of
/// this exact evidence and replaced when any captured identity changes.
pub(crate) fn build_witness_drain_plan(
    id: Uuid,
    frontier: WitnessDrainFrontier,
    evidence: &CapturedFlushView,
) -> Result<WitnessDrainPlan> {
    if id.is_nil()
        || evidence.incarnation == 0
        || evidence.revision == 0
        || evidence.writable.generation == 0
    {
        return Err(invalid_plan("Full drain evidence has an empty identity"));
    }
    let source_index = frontier.sealed_index()?;
    let flush = evidence.aggregate_debt()?;
    validate_flush_debt(flush)?;

    let mut plan = WitnessDrainPlan::default();
    plan.set_format_version(WITNESS_DRAIN_PLAN_FORMAT_VERSION);
    plan.set_plan_id(id.as_bytes().to_vec());
    plan.set_source_applied_index(source_index);
    plan.set_source_commit_index(source_index);
    plan.set_source_last_index(source_index);
    plan.set_flush_ledger_incarnation(evidence.incarnation);
    plan.set_flush_ledger_revision(evidence.revision);
    plan.set_writable_generation(evidence.writable.generation);
    plan.set_writable_write_sequence(evidence.writable.write_sequence);
    plan.set_flush_change_sets(flush.change_sets);
    plan.set_flush_change_set_bytes(flush.change_set_bytes);
    plan.set_flush_l0_files(flush.l0_files);
    Ok(plan)
}

/// Parse a request without trusting a raw byte aggregate as physical space.
/// Unknown fields fail closed so an older binary never silently accepts new
/// admission semantics under format version 1.
pub(crate) fn validate_witness_drain_plan(
    plan: &WitnessDrainPlan,
) -> Result<ValidatedWitnessDrainPlan> {
    if plan.get_unknown_fields().iter().next().is_some()
        || plan.get_format_version() != WITNESS_DRAIN_PLAN_FORMAT_VERSION
        || plan.get_source_applied_index() == 0
        || plan.get_source_applied_index() != plan.get_source_commit_index()
        || plan.get_source_commit_index() != plan.get_source_last_index()
        || plan.get_flush_ledger_incarnation() == 0
        || plan.get_flush_ledger_revision() == 0
        || plan.get_writable_generation() == 0
    {
        return Err(invalid_plan(
            "invalid Witness drain plan identity or frontier",
        ));
    }
    let id = Uuid::from_slice(plan.get_plan_id())
        .map_err(|_| invalid_plan("invalid Witness drain plan UUID"))?;
    if id.is_nil() {
        return Err(invalid_plan("nil Witness drain plan UUID"));
    }
    let flush = CapturedFlushDebt {
        change_sets: plan.get_flush_change_sets(),
        change_set_bytes: plan.get_flush_change_set_bytes(),
        l0_files: plan.get_flush_l0_files(),
    };
    validate_flush_debt(flush)?;
    Ok(ValidatedWitnessDrainPlan {
        id,
        source_index: plan.get_source_last_index(),
        flush_ledger_incarnation: plan.get_flush_ledger_incarnation(),
        flush_ledger_revision: plan.get_flush_ledger_revision(),
        writable_generation: plan.get_writable_generation(),
        writable_write_sequence: plan.get_writable_write_sequence(),
        flush,
    })
}

fn validate_flush_debt(flush: CapturedFlushDebt) -> Result<()> {
    if flush.change_sets == 0 || flush.change_set_bytes == 0 || flush.l0_files == 0 {
        return Err(invalid_plan("empty Witness flush debt"));
    }
    Ok(())
}

fn invalid_plan(reason: &'static str) -> Error {
    Error::Other(tikv_util::box_err!(reason))
}

#[cfg(test)]
mod tests {
    use kvengine::{
        CapturedNormalFlushDebt, CapturedNormalFlushPhase, CapturedWritableFlushDebt,
        NormalFlushDebt,
    };

    use super::*;

    fn normal_debt(bytes: u64, files: u64) -> NormalFlushDebt {
        NormalFlushDebt {
            change_set_bytes: bytes,
            l0_files: files,
            properties_bytes: 1,
        }
    }

    fn evidence() -> CapturedFlushView {
        CapturedFlushView {
            shard_id: 7,
            shard_ver: 3,
            incarnation: 11,
            revision: 13,
            writable: CapturedWritableFlushDebt {
                generation: 17,
                write_sequence: 19,
                debt: normal_debt(100, 2),
            },
            initial: None,
            normal: vec![CapturedNormalFlushDebt {
                snap_version: 23,
                capture_id: None,
                phase: CapturedNormalFlushPhase::Sealed,
                debt: normal_debt(200, 3),
            }],
        }
    }

    fn frontier(index: u64) -> WitnessDrainFrontier {
        WitnessDrainFrontier {
            applied_index: index,
            commit_index: index,
            last_index: index,
        }
    }

    #[test]
    fn test_drain_plan_round_trip_binds_full_evidence() {
        let id = Uuid::new_v4();
        let evidence = evidence();
        let plan = build_witness_drain_plan(id, frontier(29), &evidence).unwrap();
        let validated = validate_witness_drain_plan(&plan).unwrap();

        assert_eq!(validated.id, id);
        assert_eq!(validated.source_index, 29);
        assert_eq!(validated.flush.change_sets, 2);
        assert_eq!(validated.flush.change_set_bytes, 300);
        assert_eq!(validated.flush.l0_files, 5);
        assert!(
            validated
                .matches_full_evidence(frontier(29), &evidence)
                .unwrap()
        );

        let mut changed = evidence.clone();
        changed.revision += 1;
        assert!(
            !validated
                .matches_full_evidence(frontier(29), &changed)
                .unwrap()
        );
        assert!(
            !validated
                .matches_full_evidence(frontier(30), &evidence)
                .unwrap()
        );
    }

    #[test]
    fn test_drain_plan_rejects_unsealed_or_ambiguous_evidence() {
        let evidence = evidence();
        let mut unsealed = frontier(29);
        unsealed.applied_index -= 1;
        assert!(build_witness_drain_plan(Uuid::new_v4(), unsealed, &evidence).is_err());
        assert!(build_witness_drain_plan(Uuid::nil(), frontier(29), &evidence).is_err());

        let mut plan = build_witness_drain_plan(Uuid::new_v4(), frontier(29), &evidence).unwrap();
        plan.set_source_commit_index(28);
        assert!(validate_witness_drain_plan(&plan).is_err());
        plan.set_source_commit_index(29);
        plan.set_flush_change_sets(0);
        assert!(validate_witness_drain_plan(&plan).is_err());
        plan.set_flush_change_sets(2);
        plan.set_plan_id(Vec::new());
        assert!(validate_witness_drain_plan(&plan).is_err());
    }
}
