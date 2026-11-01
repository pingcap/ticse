// Copyright 2026 PingCAP, Inc.

//! Versioned Full-to-Witness evidence for one finite drain episode. The wire
//! plan proves only future flush metadata under a sealed Full Raft frontier;
//! the Witness must still project its exact suffix and reserve every physical
//! RFEngine copy before accepting the triggering Append.

use std::convert::TryFrom;

use kvengine::{CapturedFlushDebt, CapturedFlushView};
use kvproto::raft_serverpb::WitnessDrainPlan;
use protobuf::Message;
use rfengine::{
    DRAIN_OWNER_STATE_KEY, MAX_PREPAID_WAL_BATCH_SIZE, OwnerIoLimits, RfEngine, TRUNCATE_ALL_INDEX,
    WriteBatch,
};
use uuid::Uuid;

use super::witness_drain::{
    include_drain_owner_marker_io, include_existing_drain_owner_marker_io, valid_owner_store_state,
};
use crate::{Error, Result};

pub(crate) const WITNESS_DRAIN_PLAN_FORMAT_VERSION: u32 = 2;

// One command may consume one Raft Ready and one independent witness control
// cursor batch. This bound covers fixed RFEngine framing, the Raft command
// envelope, fixed state keys/values and protobuf length-prefix growth. Dynamic
// ChangeSet and ShardMeta bytes are charged separately below.
const FUTURE_READY_FIXED_BYTES: u64 = 4096;
// Diff mode may retain a snapshot diff and an accumulated ChangeSets value;
// rewrite mode retains one full ShardMeta. Two final-size images cover either.
const METADATA_IMAGES_PER_FLUSH_READY: u64 = 2;
// Snapshot-root state batches also carry a Region control-state anchor. This
// covers fixed key/framing/protobuf and RFEngine state overhead; the dynamic
// ChangeSet list is charged separately.
const RECOVERY_ROOT_READY_FIXED_BYTES: u64 = 4096;
// One fixed 17-byte key and 25-byte owner/count value per target, including
// RFEngine's state descriptor. ACKs never delete or replenish this record.
const RECOVERY_ROOT_BUDGET_MANIFEST_BYTES: u64 = 128;
// One ChangeSets item adds a tag and a bounded varint length around the full
// ChangeSet image.
const RECOVERY_ROOT_ITEM_FRAMING_BYTES: u64 = 16;
// One LogOnly GC batch rewrites the final ShardMeta, Region/control state and
// truncation cursor. The dynamic final ShardMeta image is charged separately.
const WITNESS_GC_READY_FIXED_BYTES: u64 = 4096;
// One failed Full leader can force W through candidate hard-state writes, a
// current-term no-op, F catch-up, typed transfer and the replacement Full's
// no-op. Repeated elections remain finite: after this many incomplete rounds
// the owner fails closed rather than manufacturing a new disk allowance.
pub(crate) const MAX_RECOVERY_ELECTION_ROUNDS: u64 = 16;
const RECOVERY_READY_BATCHES_PER_ROUND: u64 = 8;
const RECOVERY_LOG_ENTRIES_PER_ROUND: u64 = 2;
// A Ready can combine a recovery no-op with already quoted Full flush control
// entries. Reserve a small bounded number of complete metadata projections;
// pure election/transfer Readies use only the fixed state allowance.
const MAX_RECOVERY_MIXED_READY_BATCHES: u64 = 4;
pub(crate) const RECOVERY_CONTROL_READY_FIXED_BYTES: u64 = 8192;

/// Finite batches that the W selector can construct only after projecting the
/// bounded local suffix and triggering Append. The trigger is exact; terminal
/// state is a conservative key-complete bound. Future flush, snapshot-root and
/// GC sequences are derived from the immutable drain plan instead.
pub(crate) struct WitnessOwnerFiniteBatches<'a> {
    pub(crate) triggering_ready: &'a WriteBatch,
    pub(crate) terminal_bound: &'a WriteBatch,
    pub(crate) region_id: u64,
    pub(crate) peer_id: u64,
    /// Largest existing snapshot-root metadata item for the admitted targets.
    /// A prior checkpoint can be larger than today's compacted ShardMeta.
    pub(crate) maximum_existing_snapshot_bytes: u64,
    pub(crate) existing_snapshot_items: u64,
}

/// The complete physical ticket and the protected part that only recovery
/// election/transfer Ready batches may consume. `recovery` is already priced
/// with the existing fixed-width owner marker, but not its one-time MANIFEST
/// growth: the triggering Full Ready creates that key before recovery starts.
#[derive(Clone, Copy, Debug)]
pub(crate) struct WitnessOwnerIoLimits {
    pub(crate) total: OwnerIoLimits,
    pub(crate) recovery: OwnerIoLimits,
}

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

    /// Quote only the future SwitchMemTable and flush-command portion of one
    /// drain episode after W has projected its current ShardMeta.
    ///
    /// Each future command is allowed its own Raft Ready and apply-cursor
    /// batch. Every flush Ready can rewrite two final-size metadata images in
    /// diff mode. This component deliberately excludes the triggering Ready,
    /// the already retained suffix, Store owner marker, snapshot-root writes,
    /// physical GC/truncation and terminal lifecycle work; the selector must
    /// quote and append those before one atomic owner reservation.
    pub(crate) fn future_flush_io_limits(
        self,
        current_shard_meta_bytes: u64,
    ) -> Result<OwnerIoLimits> {
        if current_shard_meta_bytes == 0 {
            return Err(invalid_plan("empty Witness ShardMeta projection"));
        }
        let final_meta_bytes = self
            .flush
            .final_shard_meta_bytes_bound(current_shard_meta_bytes)?;
        let command_entries = self
            .flush
            .change_sets
            .checked_add(1)
            .ok_or_else(|| invalid_plan("Witness future command count overflow"))?;
        let ready_batches = command_entries
            .checked_mul(2)
            .ok_or_else(|| invalid_plan("Witness future Ready count overflow"))?;
        let fixed_bytes = ready_batches
            .checked_mul(FUTURE_READY_FIXED_BYTES)
            .ok_or_else(|| invalid_plan("Witness fixed Ready bytes overflow"))?;
        let metadata_bytes = final_meta_bytes
            .checked_mul(METADATA_IMAGES_PER_FLUSH_READY)
            .and_then(|bytes| bytes.checked_mul(self.flush.change_sets))
            .ok_or_else(|| invalid_plan("Witness metadata rewrite bytes overflow"))?;
        let uncompressed_bytes = fixed_bytes
            .checked_add(self.flush.change_set_bytes)
            .and_then(|bytes| bytes.checked_add(metadata_bytes))
            .ok_or_else(|| invalid_plan("Witness future Ready bytes overflow"))?;

        // Aggregate bytes do not prove this invariant. The separately bound
        // largest ChangeSet closes the per-Ready WAL encoding check.
        let maximum_flush_ready = FUTURE_READY_FIXED_BYTES
            .checked_add(self.flush.max_change_set_bytes)
            .and_then(|bytes| {
                final_meta_bytes
                    .checked_mul(METADATA_IMAGES_PER_FLUSH_READY)
                    .and_then(|metadata| bytes.checked_add(metadata))
            })
            .ok_or_else(|| invalid_plan("Witness maximum flush Ready overflow"))?;
        if maximum_flush_ready > MAX_PREPAID_WAL_BATCH_SIZE {
            return Err(invalid_plan("Witness flush Ready exceeds RFEngine limit"));
        }

        // MANIFEST retains at most the two final metadata values, one fixed
        // state envelope, and one conservative rlog descriptor per command.
        let manifest_growth_bytes = final_meta_bytes
            .checked_mul(METADATA_IMAGES_PER_FLUSH_READY)
            .and_then(|bytes| bytes.checked_add(FUTURE_READY_FIXED_BYTES))
            .and_then(|bytes| {
                command_entries
                    .checked_mul(96)
                    .and_then(|rlog| bytes.checked_add(rlog))
            })
            .ok_or_else(|| invalid_plan("Witness future MANIFEST growth overflow"))?;
        Ok(OwnerIoLimits {
            uncompressed_bytes,
            log_entries: command_entries,
            peer_images: 1,
            ready_batches,
            manifest_growth_bytes,
        })
    }

    /// Quote the finite outgoing snapshot-root lifecycle for the Full targets
    /// that W may repair during this drain episode.
    ///
    /// A timeout cannot retire an older root. For each target the runtime
    /// admits at most `MAX_RECOVERY_SNAPSHOT_ROOTS_PER_TARGET` generations.
    /// Pin writes grow from one through N items; late acknowledgements can
    /// conservatively rewrite N-1 through zero items. Their combined dynamic
    /// payload is therefore bounded by N² full ChangeSet images. Pin batches
    /// may share a Raft Ready in practice, but charging them independently is
    /// safe and keeps the Store-root lifecycle explicit in the owner plan.
    pub(crate) fn recovery_snapshot_io_limits(
        self,
        current_shard_meta_bytes: u64,
        maximum_full_snapshot_targets: u64,
        existing_snapshot_items: u64,
    ) -> Result<OwnerIoLimits> {
        if current_shard_meta_bytes == 0 {
            return Err(invalid_plan("empty Witness recovery snapshot quote"));
        }
        recovery_snapshot_io_limits(
            self.flush
                .final_shard_meta_bytes_bound(current_shard_meta_bytes)?,
            maximum_full_snapshot_targets,
            existing_snapshot_items,
        )
    }

    /// Quote every possible checkpoint-driven LogOnly GC batch in this drain
    /// episode. One initial round covers safe history already present when the
    /// owner is selected; each future ChangeSet can expose one newer durable
    /// data boundary. No other event can advance `witness_gc_limit`.
    pub(crate) fn witness_gc_io_limits(
        self,
        current_shard_meta_bytes: u64,
    ) -> Result<OwnerIoLimits> {
        if current_shard_meta_bytes == 0 {
            return Err(invalid_plan("empty Witness GC quote"));
        }
        witness_gc_io_limits(
            self.flush
                .final_shard_meta_bytes_bound(current_shard_meta_bytes)?,
            self.flush
                .change_sets
                .checked_add(1)
                .ok_or_else(|| invalid_plan("Witness GC round count overflow"))?,
        )
    }

    /// Quote the bounded W-election, F-repair and typed-transfer control path.
    ///
    /// Most recovery Readies only update Raft state or append an empty no-op.
    /// A bounded number may also apply an already quoted flush control entry in
    /// the same Ready, so those batches conservatively carry two final-size
    /// ShardMeta images. The runtime keeps this component inaccessible to Full
    /// flush/control Ready batches.
    pub(crate) fn recovery_control_io_limits(
        self,
        raft: &RfEngine,
        current_shard_meta_bytes: u64,
    ) -> Result<OwnerIoLimits> {
        let raw = self.recovery_control_raw_io_limits(current_shard_meta_bytes)?;
        include_existing_drain_owner_marker_io(raft, raw, 2)
    }

    fn recovery_control_raw_io_limits(
        self,
        current_shard_meta_bytes: u64,
    ) -> Result<OwnerIoLimits> {
        if current_shard_meta_bytes == 0 {
            return Err(invalid_plan("empty Witness recovery-control quote"));
        }
        recovery_control_raw_io_limits(
            self.flush
                .final_shard_meta_bytes_bound(current_shard_meta_bytes)?,
        )
    }

    /// Compose one complete finite physical owner quote without reserving it.
    ///
    /// The triggering Ready already contains the bounded local suffix plus the
    /// parked Append and exact projected topology effects. The terminal bound
    /// is the selector's projected all-log truncation and peer tombstone,
    /// including every state key that finite future work may create. This
    /// method adds future flush, outgoing snapshot-root, GC and bounded
    /// election/transfer recovery sequences, then overlays the durable Store
    /// owner marker on every batch exactly once.
    /// Snapshot-root batches already contain a Store0 image, so their marker
    /// does not increase the maximum peer count.
    pub(crate) fn complete_owner_io_limits(
        self,
        raft: &RfEngine,
        exact: WitnessOwnerFiniteBatches<'_>,
        current_shard_meta_bytes: u64,
        maximum_full_snapshot_targets: u64,
    ) -> Result<WitnessOwnerIoLimits> {
        let (triggering, triggering_has_store) =
            exact_ready_io_limits(raft, exact.triggering_ready)?;
        validate_terminal_ready(exact.terminal_bound, exact.region_id, exact.peer_id)?;
        let (terminal, terminal_has_store) = exact_ready_io_limits(raft, exact.terminal_bound)?;
        if terminal.log_entries != 0 || terminal.ready_batches != 1 {
            return Err(invalid_plan("invalid Witness terminal Ready footprint"));
        }

        let future_flush = self.future_flush_io_limits(current_shard_meta_bytes)?;
        let snapshots = self.recovery_snapshot_io_limits(
            current_shard_meta_bytes.max(exact.maximum_existing_snapshot_bytes),
            maximum_full_snapshot_targets,
            exact.existing_snapshot_items,
        )?;
        let gc = self.witness_gc_io_limits(current_shard_meta_bytes)?;
        let recovery_raw = self.recovery_control_raw_io_limits(current_shard_meta_bytes)?;
        let recovery = include_existing_drain_owner_marker_io(raft, recovery_raw, 2)?;

        let maximum_peer_images_with_marker = [
            marker_peer_images(triggering, triggering_has_store)?,
            marker_peer_images(future_flush, false)?,
            marker_peer_images(snapshots, true)?,
            marker_peer_images(gc, false)?,
            recovery.peer_images,
            marker_peer_images(terminal, terminal_has_store)?,
        ]
        .iter()
        .copied()
        .max()
        .unwrap();
        let combined = triggering
            .checked_add(future_flush)
            .and_then(|limits| limits.checked_add(snapshots))
            .and_then(|limits| limits.checked_add(gc))
            .and_then(|limits| limits.checked_add(recovery_raw))
            .and_then(|limits| limits.checked_add(terminal))
            .map_err(|error| Error::Other(Box::new(error)))?;
        let total = include_drain_owner_marker_io(raft, combined, maximum_peer_images_with_marker)?;
        Ok(WitnessOwnerIoLimits { total, recovery })
    }
}

/// Quote the finite snapshot-root lifecycle from a maximum complete metadata
/// image, independently of Full flush evidence. Initial roots need extra ACK
/// frames and can be rewritten while the next finite pin window fills.
pub(crate) fn recovery_snapshot_io_limits(
    maximum_shard_meta_bytes: u64,
    maximum_full_snapshot_targets: u64,
    existing_snapshot_items: u64,
) -> Result<OwnerIoLimits> {
    if maximum_shard_meta_bytes == 0 || maximum_full_snapshot_targets == 0 {
        return Err(invalid_plan("empty Witness recovery snapshot quote"));
    }
    let generations = u64::try_from(super::file_refs::MAX_RECOVERY_SNAPSHOT_ROOTS_PER_TARGET)
        .map_err(|_| invalid_plan("Witness recovery root count overflow"))?;
    if generations
        .checked_mul(maximum_full_snapshot_targets)
        .is_none_or(|capacity| existing_snapshot_items > capacity)
    {
        return Err(invalid_plan("invalid existing Witness recovery root count"));
    }
    let root_item_bytes = maximum_shard_meta_bytes
        .checked_add(RECOVERY_ROOT_ITEM_FRAMING_BYTES)
        .ok_or_else(|| invalid_plan("Witness recovery root image overflow"))?;
    let maximum_root_value = root_item_bytes
        .checked_mul(generations)
        .ok_or_else(|| invalid_plan("Witness recovery root value overflow"))?;
    let maximum_ready = maximum_root_value
        .checked_add(RECOVERY_ROOT_READY_FIXED_BYTES)
        .ok_or_else(|| invalid_plan("Witness recovery root Ready overflow"))?;
    if maximum_ready > MAX_PREPAID_WAL_BATCH_SIZE {
        return Err(invalid_plan(
            "Witness recovery root Ready exceeds RFEngine limit",
        ));
    }

    let ready_batches = generations
        .checked_mul(2)
        .and_then(|batches| batches.checked_mul(maximum_full_snapshot_targets))
        .and_then(|batches| batches.checked_add(existing_snapshot_items))
        .ok_or_else(|| invalid_plan("Witness recovery root Ready count overflow"))?;
    let dynamic_images = generations
        .checked_mul(generations)
        .and_then(|images| images.checked_mul(maximum_full_snapshot_targets))
        .and_then(|images| {
            generations
                .checked_mul(2)
                .and_then(|rewrites| rewrites.checked_mul(existing_snapshot_items))
                .and_then(|existing| images.checked_add(existing))
        })
        .ok_or_else(|| invalid_plan("Witness recovery root payload count overflow"))?;
    let uncompressed_bytes = root_item_bytes
        .checked_mul(dynamic_images)
        .and_then(|bytes| {
            ready_batches
                .checked_mul(RECOVERY_ROOT_READY_FIXED_BYTES)
                .and_then(|fixed| bytes.checked_add(fixed))
        })
        .ok_or_else(|| invalid_plan("Witness recovery root byte bound overflow"))?;
    let manifest_growth_bytes = maximum_root_value
        .checked_mul(maximum_full_snapshot_targets)
        .and_then(|bytes| {
            maximum_full_snapshot_targets
                .checked_mul(RECOVERY_ROOT_BUDGET_MANIFEST_BYTES)
                .and_then(|budgets| bytes.checked_add(budgets))
        })
        .and_then(|bytes| bytes.checked_add(RECOVERY_ROOT_READY_FIXED_BYTES))
        .and_then(|bytes| {
            ready_batches
                .checked_mul(96)
                .and_then(|rlog| bytes.checked_add(rlog))
        })
        .ok_or_else(|| invalid_plan("Witness recovery root metadata overflow"))?;
    Ok(OwnerIoLimits {
        uncompressed_bytes,
        log_entries: 0,
        // Each state batch contains the Region anchor and Store root.
        peer_images: 2,
        ready_batches,
        manifest_growth_bytes,
    })
}

/// Quote bounded checkpoint GC rounds from the largest retained metadata
/// image. This helper does not authorize truncation or reserve IO.
pub(crate) fn witness_gc_io_limits(
    maximum_shard_meta_bytes: u64,
    ready_batches: u64,
) -> Result<OwnerIoLimits> {
    if maximum_shard_meta_bytes == 0 || ready_batches == 0 {
        return Err(invalid_plan("empty Witness GC quote"));
    }
    let maximum_ready = maximum_shard_meta_bytes
        .checked_add(WITNESS_GC_READY_FIXED_BYTES)
        .ok_or_else(|| invalid_plan("Witness GC Ready overflow"))?;
    if maximum_ready > MAX_PREPAID_WAL_BATCH_SIZE {
        return Err(invalid_plan("Witness GC Ready exceeds RFEngine limit"));
    }
    let uncompressed_bytes = maximum_ready
        .checked_mul(ready_batches)
        .ok_or_else(|| invalid_plan("Witness GC byte bound overflow"))?;
    let manifest_growth_bytes = maximum_shard_meta_bytes
        .checked_add(WITNESS_GC_READY_FIXED_BYTES)
        .and_then(|bytes| {
            ready_batches
                .checked_mul(96)
                .and_then(|rlog| bytes.checked_add(rlog))
        })
        .ok_or_else(|| invalid_plan("Witness GC metadata overflow"))?;
    Ok(OwnerIoLimits {
        uncompressed_bytes,
        log_entries: 0,
        peer_images: 1,
        ready_batches,
        manifest_growth_bytes,
    })
}

/// Quote finite election/transfer frames using an already bounded metadata
/// image, independently of any Full flush plan.
pub(crate) fn recovery_control_raw_io_limits(
    maximum_shard_meta_bytes: u64,
) -> Result<OwnerIoLimits> {
    if maximum_shard_meta_bytes == 0 {
        return Err(invalid_plan("empty Witness recovery-control quote"));
    }
    let ready_batches = MAX_RECOVERY_ELECTION_ROUNDS
        .checked_mul(RECOVERY_READY_BATCHES_PER_ROUND)
        .ok_or_else(|| invalid_plan("Witness recovery Ready count overflow"))?;
    let log_entries = MAX_RECOVERY_ELECTION_ROUNDS
        .checked_mul(RECOVERY_LOG_ENTRIES_PER_ROUND)
        .ok_or_else(|| invalid_plan("Witness recovery log count overflow"))?;
    let maximum_mixed_ready = maximum_shard_meta_bytes
        .checked_mul(2)
        .and_then(|bytes| bytes.checked_add(RECOVERY_CONTROL_READY_FIXED_BYTES))
        .ok_or_else(|| invalid_plan("Witness recovery mixed Ready overflow"))?;
    if maximum_mixed_ready > MAX_PREPAID_WAL_BATCH_SIZE {
        return Err(invalid_plan(
            "Witness recovery mixed Ready exceeds RFEngine limit",
        ));
    }
    let uncompressed_bytes = ready_batches
        .checked_mul(RECOVERY_CONTROL_READY_FIXED_BYTES)
        .and_then(|bytes| {
            maximum_shard_meta_bytes
                .checked_mul(2)
                .and_then(|image| image.checked_mul(MAX_RECOVERY_MIXED_READY_BATCHES))
                .and_then(|images| bytes.checked_add(images))
        })
        .ok_or_else(|| invalid_plan("Witness recovery-control bytes overflow"))?;
    let manifest_growth_bytes = maximum_shard_meta_bytes
        .checked_mul(2)
        .and_then(|bytes| bytes.checked_add(RECOVERY_CONTROL_READY_FIXED_BYTES))
        .and_then(|bytes| {
            ready_batches
                .checked_mul(96)
                .and_then(|rlog| bytes.checked_add(rlog))
        })
        .ok_or_else(|| invalid_plan("Witness recovery-control metadata overflow"))?;
    Ok(OwnerIoLimits {
        uncompressed_bytes,
        log_entries,
        peer_images: 1,
        ready_batches,
        manifest_growth_bytes,
    })
}

fn exact_ready_io_limits(raft: &RfEngine, batch: &WriteBatch) -> Result<(OwnerIoLimits, bool)> {
    if batch.is_empty() || batch.get_state(0, DRAIN_OWNER_STATE_KEY).is_some() {
        return Err(invalid_plan("empty or pre-marked Witness owner Ready"));
    }
    let has_store_image = batch.get_region_peer_map().contains_key(&0);
    if has_store_image && !valid_owner_store_state(batch, false) {
        return Err(invalid_plan("invalid Store state in Witness owner Ready"));
    }
    Ok((raft.owner_io_footprint(batch)?, has_store_image))
}

fn marker_peer_images(limits: OwnerIoLimits, has_store_image: bool) -> Result<u64> {
    if has_store_image {
        Ok(limits.peer_images)
    } else {
        limits
            .peer_images
            .checked_add(1)
            .ok_or_else(|| invalid_plan("Witness owner marker peer overflow"))
    }
}

fn validate_terminal_ready(batch: &WriteBatch, region_id: u64, peer_id: u64) -> Result<()> {
    let peers = batch.get_region_peer_map();
    if region_id == 0
        || peer_id == 0
        || peers.get(&region_id) != Some(&peer_id)
        || peers.iter().any(|(&batch_region_id, &batch_peer_id)| {
            (batch_region_id, batch_peer_id) != (region_id, peer_id)
                && (batch_region_id, batch_peer_id) != (0, 0)
        })
        || batch.get_truncated_idx(peer_id) != Some(TRUNCATE_ALL_INDEX)
        || batch.get_latest_peer_state(peer_id).is_none_or(|state| {
            state.get_state() != kvproto::raft_serverpb::PeerState::Tombstone
                || state.get_region().get_id() != region_id
        })
    {
        return Err(invalid_plan("invalid Witness terminal Ready"));
    }
    Ok(())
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
    plan.set_max_flush_change_set_bytes(flush.max_change_set_bytes);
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
        max_change_set_bytes: plan.get_max_flush_change_set_bytes(),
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
    let maximum_can_cover_sum = flush
        .max_change_set_bytes
        .checked_mul(flush.change_sets)
        .is_none_or(|capacity| flush.change_set_bytes <= capacity);
    if flush.change_sets == 0
        || flush.change_set_bytes == 0
        || flush.l0_files == 0
        || flush.max_change_set_bytes == 0
        || flush.max_change_set_bytes > flush.change_set_bytes
        || !maximum_can_cover_sum
    {
        return Err(invalid_plan("invalid Witness flush debt"));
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
    use raft_proto::eraftpb::Entry;
    use rfengine::{IoAdmissionConfig, RfEngineConfig};
    use tikv_util::thread_group::{GroupProperties, mark_shutdown, set_properties};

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
        assert_eq!(validated.flush.max_change_set_bytes, 200);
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
        build_witness_drain_plan(Uuid::new_v4(), unsealed, &evidence).unwrap_err();
        build_witness_drain_plan(Uuid::nil(), frontier(29), &evidence).unwrap_err();

        let mut plan = build_witness_drain_plan(Uuid::new_v4(), frontier(29), &evidence).unwrap();
        plan.set_source_commit_index(28);
        validate_witness_drain_plan(&plan).unwrap_err();
        plan.set_source_commit_index(29);
        plan.set_flush_change_sets(0);
        validate_witness_drain_plan(&plan).unwrap_err();
        plan.set_flush_change_sets(2);
        plan.set_max_flush_change_set_bytes(0);
        validate_witness_drain_plan(&plan).unwrap_err();
        plan.set_max_flush_change_set_bytes(200);
        plan.set_plan_id(Vec::new());
        validate_witness_drain_plan(&plan).unwrap_err();
    }

    #[test]
    fn test_future_flush_quote_prices_batches_metadata_and_single_ready_limit() {
        let plan = build_witness_drain_plan(Uuid::new_v4(), frontier(29), &evidence()).unwrap();
        let validated = validate_witness_drain_plan(&plan).unwrap();
        let limits = validated.future_flush_io_limits(1024).unwrap();
        let final_meta = 1024 + 300 + 5 * 11 + 2 * 64;
        assert_eq!(limits.log_entries, 3); // switch plus two ChangeSets
        assert_eq!(limits.ready_batches, 6); // one Ready and cursor per command
        assert_eq!(limits.peer_images, 1); // Store owner marker is priced later
        assert_eq!(
            limits.uncompressed_bytes,
            6 * FUTURE_READY_FIXED_BYTES + 300 + 2 * 2 * final_meta
        );
        assert_eq!(
            limits.manifest_growth_bytes,
            2 * final_meta + FUTURE_READY_FIXED_BYTES + 3 * 96
        );
        validated.future_flush_io_limits(0).unwrap_err();
        validated.future_flush_io_limits(u64::MAX).unwrap_err();

        let mut oversized = plan;
        oversized.set_flush_change_set_bytes(MAX_PREPAID_WAL_BATCH_SIZE);
        oversized.set_max_flush_change_set_bytes(MAX_PREPAID_WAL_BATCH_SIZE);
        let oversized = validate_witness_drain_plan(&oversized).unwrap();
        oversized.future_flush_io_limits(1024).unwrap_err();
    }

    #[test]
    fn test_recovery_snapshot_quote_prices_every_bounded_root_rewrite() {
        let plan = build_witness_drain_plan(Uuid::new_v4(), frontier(29), &evidence()).unwrap();
        let validated = validate_witness_drain_plan(&plan).unwrap();
        let limits = validated.recovery_snapshot_io_limits(1024, 2, 0).unwrap();
        let final_meta = 1024 + 300 + 5 * 11 + 2 * 64;
        let root_item = final_meta + RECOVERY_ROOT_ITEM_FRAMING_BYTES;
        let generations = super::super::file_refs::MAX_RECOVERY_SNAPSHOT_ROOTS_PER_TARGET as u64;
        let ready_batches = generations * 2 * 2;
        assert_eq!(limits.log_entries, 0);
        assert_eq!(limits.peer_images, 2);
        assert_eq!(limits.ready_batches, ready_batches);
        assert_eq!(
            limits.uncompressed_bytes,
            root_item * generations * generations * 2
                + ready_batches * RECOVERY_ROOT_READY_FIXED_BYTES
        );
        assert_eq!(
            limits.manifest_growth_bytes,
            root_item * generations * 2
                + RECOVERY_ROOT_READY_FIXED_BYTES
                + ready_batches * 96
                + 2 * RECOVERY_ROOT_BUDGET_MANIFEST_BYTES
        );
        validated.recovery_snapshot_io_limits(0, 1, 0).unwrap_err();
        validated
            .recovery_snapshot_io_limits(1024, 0, 0)
            .unwrap_err();
        validated
            .recovery_snapshot_io_limits(MAX_PREPAID_WAL_BATCH_SIZE, 1, 0)
            .unwrap_err();
    }

    #[test]
    fn test_witness_gc_quote_prices_initial_and_checkpoint_rounds() {
        let plan = build_witness_drain_plan(Uuid::new_v4(), frontier(29), &evidence()).unwrap();
        let validated = validate_witness_drain_plan(&plan).unwrap();
        let limits = validated.witness_gc_io_limits(1024).unwrap();
        let final_meta = 1024 + 300 + 5 * 11 + 2 * 64;
        assert_eq!(limits.log_entries, 0);
        assert_eq!(limits.peer_images, 1);
        assert_eq!(limits.ready_batches, 3); // initial plus two ChangeSets
        assert_eq!(
            limits.uncompressed_bytes,
            (final_meta + WITNESS_GC_READY_FIXED_BYTES) * 3
        );
        assert_eq!(
            limits.manifest_growth_bytes,
            final_meta + WITNESS_GC_READY_FIXED_BYTES + 3 * 96
        );
        validated.witness_gc_io_limits(0).unwrap_err();
        validated
            .witness_gc_io_limits(MAX_PREPAID_WAL_BATCH_SIZE)
            .unwrap_err();
    }

    #[test]
    fn test_complete_owner_quote_composes_every_finite_sequence() {
        set_properties(Some(GroupProperties::default()));
        let directory = tempfile::tempdir().unwrap();
        let engine = RfEngine::open_with_io_budget(
            directory.path(),
            &RfEngineConfig::default(),
            None,
            None,
            IoAdmissionConfig {
                minimum_free: 0,
                admission_headroom: 0,
            },
        )
        .unwrap();
        let mut region = crate::store::initial_region(1, 1, 1);
        region.mut_peers()[0].set_is_witness(true);

        let mut triggering = WriteBatch::new();
        for index in 30..=31 {
            triggering.append_raft_log(
                1,
                1,
                0,
                &Entry {
                    index,
                    term: 7,
                    data: vec![42; 16].into(),
                    ..Default::default()
                },
            );
        }
        let mut root_key = vec![rfengine::RECOVERY_SNAPSHOT_ROOT_KEY_PREFIX];
        root_key.extend_from_slice(&2u64.to_be_bytes());
        root_key.extend_from_slice(&29u64.to_be_bytes());
        triggering.set_state(0, 0, 0, &root_key, &[]);

        let mut terminal = WriteBatch::new();
        terminal.truncate_raft_log(1, 1, 0, TRUNCATE_ALL_INDEX);
        crate::store::peer_storage::write_peer_state(
            &mut terminal,
            1,
            &region,
            kvproto::raft_serverpb::PeerState::Tombstone,
            None,
        );

        let plan = build_witness_drain_plan(Uuid::new_v4(), frontier(29), &evidence()).unwrap();
        let validated = validate_witness_drain_plan(&plan).unwrap();
        let limits = validated
            .complete_owner_io_limits(
                &engine,
                WitnessOwnerFiniteBatches {
                    triggering_ready: &triggering,
                    terminal_bound: &terminal,
                    region_id: 1,
                    peer_id: 1,
                    maximum_existing_snapshot_bytes: 0,
                    existing_snapshot_items: 0,
                },
                1024,
                2,
            )
            .unwrap();
        assert_eq!(limits.recovery.log_entries, 32);
        assert_eq!(limits.recovery.ready_batches, 128);
        assert_eq!(limits.recovery.peer_images, 2);
        assert_eq!(limits.total.log_entries, 5 + 32); // trigger/flush plus recovery no-ops
        assert_eq!(limits.total.peer_images, 2); // Store0 marker overlays the root image
        assert_eq!(limits.total.ready_batches, 1 + 6 + 32 + 3 + 128 + 1);
        assert!(limits.total.uncompressed_bytes > limits.recovery.uncompressed_bytes);
        assert!(limits.total.manifest_growth_bytes > 1024);

        let mut heartbeat_trigger = WriteBatch::new();
        heartbeat_trigger.set_state(1, 1, 0, b"heartbeat-hard-state", &[0; 32]);
        let heartbeat_limits = validated
            .complete_owner_io_limits(
                &engine,
                WitnessOwnerFiniteBatches {
                    triggering_ready: &heartbeat_trigger,
                    terminal_bound: &terminal,
                    region_id: 1,
                    peer_id: 1,
                    maximum_existing_snapshot_bytes: 0,
                    existing_snapshot_items: 0,
                },
                1024,
                2,
            )
            .unwrap();
        assert_eq!(heartbeat_limits.total.log_entries, 3 + 32);
        assert!(heartbeat_limits.total.ready_batches > 1);

        let mut invalid_terminal = WriteBatch::new();
        crate::store::peer_storage::write_peer_state(
            &mut invalid_terminal,
            1,
            &region,
            kvproto::raft_serverpb::PeerState::Tombstone,
            None,
        );
        validated
            .complete_owner_io_limits(
                &engine,
                WitnessOwnerFiniteBatches {
                    triggering_ready: &triggering,
                    terminal_bound: &invalid_terminal,
                    region_id: 1,
                    peer_id: 1,
                    maximum_existing_snapshot_bytes: 0,
                    existing_snapshot_items: 0,
                },
                1024,
                2,
            )
            .unwrap_err();
        mark_shutdown();
    }
}
