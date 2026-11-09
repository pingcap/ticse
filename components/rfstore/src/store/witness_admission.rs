// Copyright 2026 PingCAP, Inc.

//! Side-effect-free projection of the metadata a witness will persist. Log
//! bytes alone do not bound split children, recursive parents, historical state
//! keys, or a restored checkpoint. This module reuses preprocessing on owned
//! metadata and writes only to a private batch.

use std::{
    cell::RefCell,
    cmp,
    convert::TryFrom,
    sync::{Mutex, MutexGuard},
};

use cloud_encryption::EncryptionState;
use collections::HashSet;
use kvengine::ShardMeta;
use kvproto::{
    metapb::{self, PeerRole},
    raft_cmdpb::{AdminCmdType, RaftCmdRequest},
    raft_serverpb::{MergeState, PeerState, RaftMessage},
};
use protobuf::Message;
use raft_proto::eraftpb::{self, Entry, EntryType};
use rfengine::{MAX_PREPAID_WAL_BATCH_SIZE, OwnerIoLimits, RfEngine, WriteBatch};
use tikv_util::box_err;
use uuid::Uuid;

use super::{
    ApplyMsgs, Config, RaftApplyState, RaftState, RaftTruncatedState,
    peer::{PreprocessContext, PreprocessRef, PreprocessScene, ProposalContext},
    peer_storage::{decode_snap_data, write_engine_meta, write_peer_state, write_raft_state},
    rlog::{CustomRaftLog, is_engine_meta_log, is_txn_file_ref},
    split_gen_new_region_metas,
    witness_drain::{DrainLimits, DrainOwnerRecord, DrainStart, include_drain_owner_marker_io},
    witness_drain_plan::{
        RECOVERY_CONTROL_READY_FIXED_BYTES, WitnessOwnerFiniteBatches,
        recovery_control_raw_io_limits, recovery_snapshot_io_limits, validate_witness_drain_plan,
        witness_gc_io_limits,
    },
    witness_suffix::WitnessSuffixEntries,
};
use crate::Result;

/// Store-wide serialization for witness metadata admission. The production
/// Store must own exactly one instance, shared by all peers and by every path
/// that changes its pending Ready/state queue. A per-peer instance is invalid.
#[derive(Default)]
pub struct WitnessMetadataAdmission {
    serial: Mutex<()>,
}

impl WitnessMetadataAdmission {
    /// Capture all not-yet-engine-applied state batches in IO order while
    /// holding Store admission serialization. Already-applied IO tasks are
    /// visible in rfengine and must not overlay an older value over its newer
    /// in-memory state. The closure copies the unapplied state overlays
    /// with `WriteBatch::copy_states_to`; an empty closure is valid only when
    /// the complete Store queue is empty. Keep the returned guard alive through
    /// admission, step and publication of the corresponding prepaid Ready.
    pub fn capture(
        &self,
        capture_pending: impl FnOnce(&mut WriteBatch),
    ) -> WitnessMetadataFrontier<'_> {
        let serial = self.serial.lock().unwrap();
        let mut pending = WriteBatch::new();
        capture_pending(&mut pending);
        WitnessMetadataFrontier {
            _serial: serial,
            pending,
        }
    }
}

/// A captured Store queue frontier. Its private constructor ensures projection
/// cannot outlive the Store admission guard or silently use a durable-only
/// view.
pub struct WitnessMetadataFrontier<'a> {
    _serial: MutexGuard<'a, ()>,
    pending: WriteBatch,
}

/// One finite metadata plan, including all peer images written by its entries.
///
/// This is a preprocessing projection, not a complete Ready or an IO ticket.
/// Callers must additionally fund actual log appends, control-cursor batches,
/// owner/root records and backend maintenance. Entries must cover the complete
/// suffix after the supplied preprocessing frontier; projecting only the last
/// arriving packet can miss an earlier, not-yet-preprocessed split or merge.
/// The plan must be discarded if the live peer, epoch or accepted suffix
/// changes.
pub struct WitnessMetadataProjection {
    batch: WriteBatch,
    terminal_bound: WriteBatch,
    region: metapb::Region,
    metadata: ShardMeta,
    preprocessed_index: u64,
}

impl std::fmt::Debug for WitnessMetadataProjection {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("WitnessMetadataProjection")
            .field("region_id", &self.region.get_id())
            .field("preprocessed_index", &self.preprocessed_index)
            .field("metadata_batch_bytes", &self.batch.estimated_size())
            .finish_non_exhaustive()
    }
}

impl WitnessMetadataProjection {
    /// Uncompressed metadata writes, conservatively including the captured
    /// pending state overlay. This excludes earlier log-payload bytes.
    pub fn batch(&self) -> &WriteBatch {
        &self.batch
    }

    /// Conservative key-complete terminal state after this metadata suffix.
    /// It is capacity evidence only and must never be published before peer
    /// removal enters the owner lifecycle.
    pub fn terminal_bound(&self) -> &WriteBatch {
        &self.terminal_bound
    }

    /// Region after the entire projected suffix, including membership changes.
    pub fn region(&self) -> &metapb::Region {
        &self.region
    }

    /// Complete resulting metadata, including recursive split/merge parents.
    pub fn metadata(&self) -> &ShardMeta {
        &self.metadata
    }

    /// Last projected entry; this does not advance the real control cursor.
    pub fn preprocessed_index(&self) -> u64 {
        self.preprocessed_index
    }

    /// Transfer the private batch to the caller's accounting plan. Persisting
    /// this batch directly is invalid: it has no corresponding Raft Ready.
    pub fn into_batch(self) -> WriteBatch {
        self.batch
    }
}

/// One fully priced, still-unselected Store owner candidate. Construction is
/// side-effect-free; only `StoreDrainOwner::try_select` may reserve its IO and
/// choose the owner. Keep this private to the production pre-step path.
#[derive(Debug)]
pub(crate) struct WitnessPreStepOwnerPlan {
    #[cfg(test)]
    plan_id: uuid::Uuid,
    candidate: DrainOwnerRecord,
}

impl WitnessPreStepOwnerPlan {
    #[cfg(test)]
    pub(crate) fn plan_id(&self) -> uuid::Uuid {
        self.plan_id
    }

    #[cfg(test)]
    pub(crate) fn owner_id(&self) -> uuid::Uuid {
        self.candidate.id()
    }

    pub(crate) fn into_candidate(self) -> DrainOwnerRecord {
        self.candidate
    }
}

/// Reconcile one parked leader message with complete asynchronous local suffix
/// evidence, project its committed metadata without stepping Raft, and price
/// the complete finite owner episode. A matched W normally receives the drain
/// plan on a Heartbeat; an Append retry is also supported. The Full plan is
/// accepted only when its sealed source is already present locally, and entries
/// after that source must be control. This keeps unknown future catch-up and
/// business logs outside owner admission.
pub(crate) fn project_witness_pre_step_message(
    peer: &mut super::Peer,
    raft: &RfEngine,
    cfg: &Config,
    destroying: &std::collections::HashSet<u64>,
    frontier: &WitnessMetadataFrontier<'_>,
    suffix: WitnessSuffixEntries,
    message: &RaftMessage,
) -> Result<WitnessPreStepOwnerPlan> {
    if !frontier.pending.is_empty()
        || message.get_region_id() != peer.region_id
        || message.get_region_epoch() != peer.region().get_region_epoch()
        || message.get_to_peer().get_id() != peer.peer_id()
        || message.get_to_peer().get_store_id() != peer.peer.get_store_id()
        || !message.get_to_peer().get_is_witness()
        || message.get_from_peer().get_is_witness()
        || !peer
            .region()
            .get_peers()
            .iter()
            .any(|member| member == message.get_from_peer())
        || !message.has_witness_log_pressure()
        || message.get_witness_log_pressure().get_response()
        || !message.get_witness_log_pressure().has_drain_plan()
    {
        return Err(box_err!("invalid witness pre-step envelope"));
    }
    let raft_message = message.get_message();
    let append = match raft_message.get_msg_type() {
        eraftpb::MessageType::MsgAppend if !raft_message.get_entries().is_empty() => true,
        eraftpb::MessageType::MsgHeartbeat if raft_message.get_entries().is_empty() => false,
        _ => return Err(box_err!("invalid witness pre-step leader message")),
    };
    if raft_message.get_term() < peer.term() {
        return Err(box_err!("stale witness pre-step leader message"));
    }
    let plan = validate_witness_drain_plan(message.get_witness_log_pressure().get_drain_plan())?;
    let (
        base_index,
        store_last_index,
        store_commit_index,
        store_applied_index,
        store_data_persisted_index,
        store_truncated_index,
        store_budget_index,
        store_raft_state,
    ) = {
        let store = peer.get_store();
        (
            store
                .raft_state
                .last_preprocessed_index
                .max(peer.preprocessed_index),
            store.last_index(),
            store.commit_index(),
            store.applied_index(),
            store.data_persisted_log_index().unwrap_or_default(),
            store.truncated_index(),
            store.witness_budget_index(),
            store.raft_state,
        )
    };
    if suffix.base_index != base_index
        || suffix.base_term == 0
        || store_last_index < plan.source_index
        || store_commit_index > store_last_index
    {
        return Err(box_err!("stale witness pre-step suffix"));
    }
    let mut combined = if append {
        reconcile_witness_append(suffix, raft_message)?
    } else {
        validate_witness_suffix(&suffix)?;
        suffix.entries
    };
    let final_last_index = combined
        .last()
        .map_or(base_index, |entry| entry.get_index());
    if !append && final_last_index != store_last_index {
        return Err(box_err!("stale witness pre-step Heartbeat suffix"));
    }
    let final_commit = cmp::max(
        store_commit_index,
        cmp::min(raft_message.get_commit(), final_last_index),
    );
    if final_commit > final_last_index || plan.source_index > final_commit {
        return Err(box_err!("witness drain source is not committed locally"));
    }
    if combined.iter().any(|entry| {
        entry.get_index() > plan.source_index && super::witness_pressure::is_business_entry(entry)
    }) {
        return Err(box_err!("witness drain suffix contains future business"));
    }
    let committed_len = combined.partition_point(|entry| entry.get_index() <= final_commit);
    combined.truncate(committed_len);

    let projection = project_witness_metadata(
        &PreprocessRef::from_peer(peer),
        raft,
        cfg,
        destroying,
        frontier,
        &combined,
    )?;
    let peer_id = peer.peer_id();
    let region_id = projection.region.get_id();
    let keyspace_id = projection.metadata.range.keyspace_id;
    let current_shard_meta_bytes = u64::try_from(projection.metadata.marshal().len())
        .map_err(|_| crate::Error::Other(box_err!("Witness ShardMeta size overflow")))?;
    let targets = full_snapshot_targets(&projection.region);
    let maximum_full_snapshot_targets = u64::try_from(targets.len())
        .map_err(|_| crate::Error::Other(box_err!("Witness Full target count overflow")))?;
    let (maximum_existing_snapshot_bytes, existing_snapshot_items) =
        existing_snapshot_bounds(raft, &projection.batch, region_id, &targets)?;
    let mut triggering_bound = projection.batch;
    for entry in raft_message.get_entries() {
        triggering_bound.append_raft_log(peer_id, region_id, keyspace_id, entry);
    }
    let mut budget_index = store_budget_index;
    for entry in raft_message.get_entries() {
        if super::witness_log_budget::entry_adds_witness(entry)
            && entry.get_index() > store_applied_index
        {
            budget_index =
                Some(budget_index.map_or(entry.get_index(), |old| old.min(entry.get_index())));
        }
    }
    if let Some(index) = budget_index {
        triggering_bound.set_state(
            peer_id,
            region_id,
            keyspace_id,
            super::witness_log_budget::REQUIRED_KEY,
            &index.to_le_bytes(),
        );
    }
    let mut raft_state = store_raft_state;
    if raft_message.get_term() > raft_state.term {
        raft_state.term = raft_message.get_term();
        raft_state.vote = 0;
    }
    raft_state.commit = final_commit;
    raft_state.last_index = final_last_index;
    raft_state.last_preprocessed_index = projection.preprocessed_index;
    write_raft_state(
        &mut triggering_bound,
        peer_id,
        &projection.metadata,
        &raft_state,
    );
    canonicalize_witness_ready_metadata(&mut triggering_bound, &mut [])?;
    let owner_io = plan.complete_owner_io_limits(
        raft,
        WitnessOwnerFiniteBatches {
            triggering_ready: &triggering_bound,
            terminal_bound: &projection.terminal_bound,
            region_id,
            peer_id,
            maximum_existing_snapshot_bytes,
            existing_snapshot_items,
        },
        current_shard_meta_bytes,
        maximum_full_snapshot_targets,
    )?;
    let business_bytes = raft_message
        .get_entries()
        .iter()
        .filter(|entry| super::witness_pressure::is_business_entry(entry))
        .try_fold(0u64, |bytes, entry| {
            bytes.checked_add(entry.get_data().len() as u64)
        })
        .ok_or_else(|| crate::Error::Other(box_err!("Witness business byte overflow")))?
        .max(1);
    let full_control_entries = plan
        .flush
        .change_sets
        .checked_add(1)
        .ok_or_else(|| crate::Error::Other(box_err!("Witness control count overflow")))?;
    let candidate = DrainOwnerRecord::candidate(
        &projection.region,
        peer_id,
        raft_message.get_term(),
        DrainStart {
            data_persisted_index: store_data_persisted_index,
            truncated_index: store_truncated_index,
            last_index: store_last_index,
        },
        DrainLimits {
            business_bytes,
            io: owner_io.total,
            recovery_io: owner_io.recovery,
            full_control_entries,
        },
    )?;
    Ok(WitnessPreStepOwnerPlan {
        #[cfg(test)]
        plan_id: plan.id,
        candidate,
    })
}

/// Whether the embedded ShardMeta lineage depends on this ancestor Region.
pub(crate) fn witness_has_parent_region(peer: &super::Peer, region_id: u64) -> bool {
    let mut parent = peer
        .get_store()
        .shard_meta
        .as_ref()
        .and_then(|meta| meta.parent.as_deref());
    while let Some(meta) = parent {
        if meta.id == region_id {
            return true;
        }
        parent = meta.parent.as_deref();
    }
    false
}

/// Price local election/repair against a complete, identity-checked retained
/// suffix without stepping Raft or reserving IO. Unlike Full drain admission,
/// this permits no new business or flush entries. Metadata for every possible
/// committed prefix, future cursors/no-ops, GC, outgoing roots and terminal
/// state are covered before the candidate may borrow an idle physical ticket.
/// The caller must retain the Store frontier and enforce that finite input
/// whitelist through publication; this candidate is not an IO permission.
pub fn project_witness_local_recovery(
    fsm: &mut super::PeerFsm,
    raft: &RfEngine,
    cfg: &Config,
    destroying: &std::collections::HashSet<u64>,
    frontier: &WitnessMetadataFrontier<'_>,
    suffix: WitnessSuffixEntries,
) -> Result<DrainOwnerRecord> {
    let peer = &mut fsm.peer;
    validate_witness_suffix(&suffix)?;
    let storage = peer.get_store();
    let retained_entries = u64::try_from(suffix.entries.len())
        .map_err(|_| crate::Error::Other(box_err!("local recovery suffix count overflow")))?;
    let encoded_bytes = suffix.entries.iter().try_fold(0u64, |sum, entry| {
        sum.checked_add(u64::from(entry.compute_size()))
            .ok_or_else(|| crate::Error::Other(box_err!("local recovery suffix bytes overflow")))
    })?;
    if !frontier.pending.is_empty()
        || cfg.store_capability != super::StoreCapability::LogOnly
        || !peer.is_witness()
        || peer.pending_remove
        || !peer.is_initialized()
        || peer.is_applying_snapshot()
        || peer.has_pending_snapshot()
        || suffix.base_index != storage.applied_index()
        || suffix
            .entries
            .last()
            .map_or(suffix.base_index, |entry| entry.index)
            != storage.last_index()
        || retained_entries > super::witness_suffix::MAX_WITNESS_SUFFIX_ENTRIES
        || encoded_bytes > super::witness_suffix::MAX_WITNESS_SUFFIX_ENCODED_BYTES
    {
        return Err(box_err!("invalid local witness recovery frontier"));
    }
    let preprocessed = storage
        .raft_state
        .last_preprocessed_index
        .max(peer.preprocessed_index);
    let already_preprocessed = suffix
        .entries
        .partition_point(|entry| entry.index <= preprocessed);
    for entry in &suffix.entries[..already_preprocessed] {
        validate_local_recovery_control_backlog(entry)?;
    }
    let region = peer.region().clone();
    let peer_id = peer.peer_id();
    let term = peer.term();
    let start = DrainStart {
        data_persisted_index: storage.data_persisted_log_index().unwrap_or_default(),
        truncated_index: storage.truncated_index(),
        last_index: storage.last_index(),
    };
    // The storage preprocessing frontier can lead the durable control cursor.
    // Those already-preprocessed entries still owe apply-result state writes,
    // even when the suffix returned by the read worker is empty.
    let cursor_backlog = storage
        .last_index()
        .checked_sub(storage.applied_index())
        .ok_or_else(|| crate::Error::Other(box_err!("local recovery cursor exceeds log tip")))?;
    let mut maximum_meta_bytes = 0;
    let mut targets = HashSet::default();
    let mut metadata_events = 0u64;
    let mut metadata_io = OwnerIoLimits {
        uncompressed_bytes: 0,
        log_entries: 0,
        peer_images: 1,
        ready_batches: 0,
        manifest_growth_bytes: 0,
    };
    let projection = project_witness_metadata_observed(
        &PreprocessRef::from_peer(peer),
        raft,
        cfg,
        destroying,
        frontier,
        &suffix.entries[already_preprocessed..],
        |entry, shadow, batch| {
            // Opaque business entries cannot write preprocessing metadata.
            // Summing metadata-producing prefixes bounds any partition into
            // committed Readies without copying or replaying every prefix.
            let metadata_event = entry.is_some_and(|entry| {
                entry.get_entry_type() != EntryType::EntryNormal
                    || ProposalContext::from_bytes(entry.get_context())
                        .contains(ProposalContext::PRE_PROCESS)
            });
            if entry.is_some() && !metadata_event {
                return Ok(());
            }
            let metadata = shadow.shard_meta.as_ref().unwrap();
            let bytes = u64::try_from(metadata.marshal().len())
                .map_err(|_| crate::Error::Other(box_err!("local recovery metadata overflow")))?;
            maximum_meta_bytes = maximum_meta_bytes.max(bytes);
            targets.extend(full_snapshot_targets(
                shadow
                    .preprocessed_region
                    .as_ref()
                    .unwrap_or(&shadow.region),
            ));
            if metadata_event {
                metadata_events = metadata_events.checked_add(1).ok_or_else(|| {
                    crate::Error::Other(box_err!("local recovery metadata count overflow"))
                })?;
                let footprint = raft.owner_io_footprint(batch)?;
                if footprint
                    .uncompressed_bytes
                    .checked_add(RECOVERY_CONTROL_READY_FIXED_BYTES)
                    .is_none_or(|bytes| bytes > MAX_PREPAID_WAL_BATCH_SIZE)
                {
                    return Err(box_err!(
                        "local recovery metadata Ready exceeds RFEngine limit"
                    ));
                }
                metadata_io = metadata_io
                    .checked_add(footprint)
                    .map_err(|error| crate::Error::Other(Box::new(error)))?;
            }
            Ok(())
        },
    )?;
    let current = peer.region();
    let preprocessed = peer.get_preprocessed_region();
    if current.get_region_epoch().get_version() != preprocessed.get_region_epoch().get_version()
        || current.get_start_key() != preprocessed.get_start_key()
        || current.get_end_key() != preprocessed.get_end_key()
        || current.get_region_epoch().get_version()
            != projection.region.get_region_epoch().get_version()
        || projection
            .batch
            .get_region_peer_map()
            .iter()
            .any(|(region, _)| *region != 0 && *region != current.get_id())
        || peer.pending_merge_state.is_some()
        || (cursor_backlog != 0 && raft.has_dependents(current.get_id()))
    {
        // Store-level cross-Region cleanup is a separate producer, not covered
        // by metadata Ready pricing. Do not publish a local owner whose apply
        // callbacks could require unquoted related-peer tombstones.
        return Err(box_err!(
            "local recovery requires quoted Store topology completion"
        ));
    }
    let frames = cursor_backlog
        .checked_add(1)
        .and_then(|entries| entries.checked_mul(2))
        .ok_or_else(|| crate::Error::Other(box_err!("local recovery cursor count overflow")))?;
    metadata_io.uncompressed_bytes = frames
        .checked_mul(RECOVERY_CONTROL_READY_FIXED_BYTES)
        .and_then(|bytes| bytes.checked_add(metadata_io.uncompressed_bytes))
        .ok_or_else(|| crate::Error::Other(box_err!("local recovery cursor bytes overflow")))?;
    metadata_io.ready_batches = frames;
    metadata_io.manifest_growth_bytes = frames
        .checked_mul(96)
        .and_then(|bytes| bytes.checked_add(RECOVERY_CONTROL_READY_FIXED_BYTES))
        .and_then(|bytes| bytes.checked_add(metadata_io.manifest_growth_bytes))
        .ok_or_else(|| crate::Error::Other(box_err!("local recovery cursor metadata overflow")))?;
    // Later metadata may remove a target. Earlier committed prefixes can
    // still receive its ACKs, so do not hide initial roots with a final tombstone.
    let (existing_snapshot_bytes, existing_snapshot_items) =
        existing_snapshot_bounds(raft, &WriteBatch::new(), region.get_id(), &targets)?;
    let snapshot_targets = u64::try_from(targets.len())
        .map_err(|_| crate::Error::Other(box_err!("local recovery target count overflow")))?;
    let snapshots = recovery_snapshot_io_limits(
        maximum_meta_bytes.max(existing_snapshot_bytes),
        snapshot_targets,
        existing_snapshot_items,
    )?;
    let gc = witness_gc_io_limits(
        maximum_meta_bytes,
        metadata_events
            .checked_add(1)
            .ok_or_else(|| crate::Error::Other(box_err!("local recovery GC count overflow")))?,
    )?;
    let control = recovery_control_raw_io_limits(maximum_meta_bytes)?;
    let terminal = raft.owner_io_footprint(projection.terminal_bound())?;
    let maximum_peer_images = metadata_io
        .peer_images
        .checked_add(1)
        .ok_or_else(|| crate::Error::Other(box_err!("local recovery marker peers overflow")))?
        .max(snapshots.peer_images)
        .max(gc.peer_images + 1)
        .max(control.peer_images + 1)
        .max(terminal.peer_images + 1);
    let raw = metadata_io
        .checked_add(snapshots)
        .and_then(|plan| plan.checked_add(gc))
        .and_then(|plan| plan.checked_add(control))
        .and_then(|plan| plan.checked_add(terminal))
        .map_err(|error| crate::Error::Other(Box::new(error)))?;
    let total = include_drain_owner_marker_io(raft, raw, maximum_peer_images)?;
    DrainOwnerRecord::recovery_candidate(&region, peer_id, term, start, total)
}

/// Already-preprocessed data and flushes need only the bounded control-cursor
/// publication. Reject topology and unknown metadata: current ShardMeta cannot
/// prove their older Store-level side effects after a restart.
fn validate_local_recovery_control_backlog(entry: &Entry) -> Result<()> {
    require_known_fields(entry)?;
    if entry.get_context().len() > 1
        || entry
            .get_context()
            .first()
            .is_some_and(|flags| flags & !ProposalContext::all().bits() != 0)
    {
        return Err(box_err!("unsupported witness proposal context"));
    }
    let context = ProposalContext::from_bytes(entry.get_context());
    if entry.get_entry_type() == EntryType::EntryNormal
        && !context.contains(ProposalContext::PRE_PROCESS)
    {
        return Ok(());
    }
    if context.contains(ProposalContext::ENCRYPTED) {
        return Err(box_err!(
            "unquoted Store topology in local recovery control backlog"
        ));
    }
    let request: RaftCmdRequest = match entry.get_entry_type() {
        EntryType::EntryNormal => protobuf::parse_from_bytes(entry.get_data())?,
        EntryType::EntryConfChange => {
            let change: eraftpb::ConfChange = protobuf::parse_from_bytes(entry.get_data())?;
            require_known_fields(&change)?;
            protobuf::parse_from_bytes(change.get_context())?
        }
        EntryType::EntryConfChangeV2 => {
            let change: eraftpb::ConfChangeV2 = protobuf::parse_from_bytes(entry.get_data())?;
            require_known_fields(&change)?;
            for single in change.get_changes() {
                require_known_fields(single)?;
            }
            protobuf::parse_from_bytes(change.get_context())?
        }
    };
    require_known_request(&request)?;
    if request.has_admin_request() {
        return if matches!(
            request.get_admin_request().get_cmd_type(),
            AdminCmdType::ChangePeer
                | AdminCmdType::ChangePeerV2
                | AdminCmdType::CompactLog
                | AdminCmdType::TransferLeader
        ) {
            Ok(())
        } else {
            Err(box_err!(
                "unquoted Store topology in local recovery control backlog"
            ))
        };
    }
    let data = request.get_custom_request().get_data();
    if !request.has_custom_request() || data.len() < 2 {
        return Err(box_err!(
            "unquoted Store topology in local recovery control backlog"
        ));
    }
    if data[0] == super::rlog::CustomRaftLogType::SwitchMemTable as u8 {
        return Ok(());
    }
    if data[0] == super::rlog::CustomRaftLogType::EngineMeta as u8 {
        let change = CustomRaftLog::new_from_data(data).get_change_set()?;
        require_known_metadata(&change)?;
        if change.has_flush() || change.has_initial_flush() {
            return Ok(());
        }
    }
    Err(box_err!(
        "unquoted Store metadata in local recovery control backlog"
    ))
}

fn full_snapshot_targets(region: &metapb::Region) -> HashSet<u64> {
    region
        .get_peers()
        .iter()
        .filter(|peer| !peer.get_is_witness() && peer.get_role() != PeerRole::Learner)
        .map(|peer| peer.get_id())
        .collect()
}

fn existing_snapshot_bounds(
    raft: &RfEngine,
    projected: &WriteBatch,
    region_id: u64,
    targets: &HashSet<u64>,
) -> Result<(u64, u64)> {
    let mut maximum = 0;
    let mut items = 0u64;
    for target in targets {
        let key = super::file_refs::recovery_snapshot_key(region_id, *target);
        let Some(bytes) = projected
            .get_state_bytes(0, &key)
            .or_else(|| raft.get_state(0, &key))
        else {
            continue;
        };
        let roots: kvenginepb::ChangeSets = protobuf::parse_from_bytes(&bytes)?;
        require_known_metadata(&roots)?;
        if roots.get_change_sets().len() > super::file_refs::MAX_RECOVERY_SNAPSHOT_ROOTS_PER_TARGET
        {
            return Err(box_err!("unsupported local recovery root count"));
        }
        for root in roots.get_change_sets() {
            maximum = maximum.max(u64::from(root.compute_size()));
            items = items.checked_add(1).ok_or_else(|| {
                crate::Error::Other(box_err!("existing recovery root count overflow"))
            })?;
        }
    }
    Ok((maximum, items))
}

fn reconcile_witness_append(
    suffix: WitnessSuffixEntries,
    message: &eraftpb::Message,
) -> Result<Vec<Entry>> {
    validate_witness_suffix(&suffix)?;
    if message
        .get_entries()
        .iter()
        .enumerate()
        .any(|(offset, entry)| {
            entry.get_index() != message.get_index() + offset as u64 + 1 || entry.get_term() == 0
        })
        || message.get_index() < suffix.base_index
    {
        return Err(box_err!("non-contiguous witness pre-step suffix"));
    }
    let previous_term = if message.get_index() == suffix.base_index {
        Some(suffix.base_term)
    } else {
        message
            .get_index()
            .checked_sub(suffix.base_index + 1)
            .and_then(|offset| suffix.entries.get(offset as usize))
            .map(|entry| entry.get_term())
    };
    if previous_term != Some(message.get_log_term()) {
        return Err(box_err!("witness pre-step prev_log_term mismatch"));
    }
    let mut combined = suffix.entries;
    for entry in message.get_entries() {
        let offset = entry
            .get_index()
            .checked_sub(suffix.base_index + 1)
            .ok_or_else(|| crate::Error::Other(box_err!("witness Append index underflow")))?;
        let offset = usize::try_from(offset)
            .map_err(|_| crate::Error::Other(box_err!("witness Append offset overflow")))?;
        match combined.get(offset) {
            Some(current) if current.get_term() == entry.get_term() => {}
            Some(_) => {
                combined.truncate(offset);
                combined.push(entry.clone());
            }
            None if offset == combined.len() => combined.push(entry.clone()),
            None => return Err(box_err!("witness Append contains a log gap")),
        }
    }
    Ok(combined)
}

fn validate_witness_suffix(suffix: &WitnessSuffixEntries) -> Result<()> {
    if suffix.base_term == 0
        || suffix.entries.iter().enumerate().any(|(offset, entry)| {
            entry.get_index() != suffix.base_index + offset as u64 + 1 || entry.get_term() == 0
        })
    {
        return Err(box_err!("non-contiguous witness pre-step suffix"));
    }
    Ok(())
}

/// Project a complete, contiguous pending suffix without mutating the peer,
/// rfengine, dependency graph, KV engine, key manager or apply workers.
///
/// `destroying` must be the current Store view, so a child already being
/// destroyed is skipped just as in online preprocessing. The caller must also
/// serialize the plan against peer changes before using its cost for admission.
pub fn project_witness_metadata(
    view: &PreprocessRef<'_>,
    raft: &RfEngine,
    cfg: &Config,
    destroying: &std::collections::HashSet<u64>,
    frontier: &WitnessMetadataFrontier<'_>,
    entries: &[Entry],
) -> Result<WitnessMetadataProjection> {
    project_witness_metadata_observed(view, raft, cfg, destroying, frontier, entries, |_, _, _| {
        Ok(())
    })
}

fn project_witness_metadata_observed(
    view: &PreprocessRef<'_>,
    raft: &RfEngine,
    cfg: &Config,
    destroying: &std::collections::HashSet<u64>,
    frontier: &WitnessMetadataFrontier<'_>,
    entries: &[Entry],
    mut observe: impl FnMut(Option<&Entry>, &ShadowMetadata, &WriteBatch) -> Result<()>,
) -> Result<WitnessMetadataProjection> {
    validate_stored_metadata(raft, frontier, view.peer.get_id())?;
    let mut shadow = ShadowMetadata::new(view)?;
    let mut expected = shadow
        .preprocessed_index
        .max(shadow.raft_state.last_preprocessed_index)
        .checked_add(1)
        .ok_or_else(|| crate::Error::Other(box_err!("witness metadata frontier overflow")))?;
    if shadow.shard_meta.is_none() {
        return Err(box_err!(
            "metadata suffix projection requires an initialized witness"
        ));
    }
    shadow.preprocessed_index = expected - 1;
    let mut batch = WriteBatch::new();
    frontier.pending.copy_states_to(&mut batch);
    let add_dependents = RefCell::new(vec![]);
    let mut remove_dependents = vec![];
    let mut messages = ApplyMsgs::default();
    let mut destroying = destroying.clone();
    let mut context = PreprocessContext {
        store_id: shadow.peer.get_store_id(),
        raft,
        raft_wb: &mut batch,
        dfs_file_adoptions: None,
        remove_dependents: &mut remove_dependents,
        apply_msgs: &mut messages,
        cfg,
        destroying: &mut destroying,
        scene: PreprocessScene::Admission {
            add_dependents: &add_dependents,
        },
    };
    observe(None, &shadow, context.raft_wb)?;
    for entry in entries {
        if entry.index != expected || entry.term == 0 {
            return Err(box_err!(
                "incomplete witness metadata suffix: expected {}, got {} at term {}",
                expected,
                entry.index,
                entry.term
            ));
        }
        shadow.validate_entry(entry)?;
        // A semantically rejected committed command still advances the
        // preprocessing frontier and writes no successful metadata effect.
        match shadow
            .as_ref()
            .preprocess_committed_entry(&mut context, entry)
        {
            super::peer::PreprocessResult::Ok => {}
            super::peer::PreprocessResult::Rejected {
                reason:
                    super::peer::RejectedReason::Duplicated | super::peer::RejectedReason::EpochNotMatch,
                ..
            } => {}
            super::peer::PreprocessResult::Rejected { report_err, .. } => {
                return Err(
                    report_err.unwrap_or_else(|| box_err!("witness metadata preprocessing failed"))
                );
            }
            super::peer::PreprocessResult::Unprocessable { detail, .. } => {
                return Err(crate::Error::Other(box_err!(
                    "witness metadata projection cannot interpret committed control entry: {}",
                    detail
                )));
            }
        }
        observe(Some(entry), &shadow, context.raft_wb)?;
        expected = expected
            .checked_add(1)
            .ok_or_else(|| crate::Error::Other(box_err!("witness metadata suffix overflow")))?;
    }
    let region = shadow
        .preprocessed_region
        .as_ref()
        .unwrap_or(&shadow.region);
    let metadata = shadow.shard_meta.as_ref().unwrap();
    let terminal_bound = project_witness_terminal_bound(
        raft,
        &batch,
        shadow.peer.get_id(),
        region,
        metadata,
        shadow.pending_merge_state.clone(),
    )?;
    Ok(WitnessMetadataProjection {
        batch,
        terminal_bound,
        region: shadow.preprocessed_region.unwrap_or(shadow.region),
        metadata: shadow.shard_meta.unwrap(),
        preprocessed_index: shadow.preprocessed_index,
    })
}

/// Project the metadata part of a LogOnly snapshot installation. Historical
/// state keys are charged as tombstones even when the new checkpoint is small.
/// No dependency is removed and no DFS file is opened or adopted here.
pub fn project_witness_snapshot(
    view: &PreprocessRef<'_>,
    raft: &RfEngine,
    cfg: &Config,
    frontier: &WitnessMetadataFrontier<'_>,
    snapshot: &eraftpb::Snapshot,
) -> Result<WitnessMetadataProjection> {
    validate_stored_metadata(raft, frontier, view.peer.get_id())?;
    let shadow = ShadowMetadata::new(view)?;
    require_known_fields(snapshot)?;
    require_known_fields(snapshot.get_metadata())?;
    require_known_fields(snapshot.get_metadata().get_conf_state())?;
    let (region, change_set) = decode_snap_data(snapshot.get_data())?;
    require_known_region(&region)?;
    require_known_metadata(&change_set)?;
    let peer_id = shadow.peer.get_id();
    let target = region
        .get_peers()
        .iter()
        .find(|peer| peer.get_id() == peer_id && peer.get_store_id() == shadow.peer.get_store_id())
        .ok_or_else(|| crate::Error::Other(box_err!("snapshot omits witness peer {}", peer_id)))?;
    cfg.store_capability.check_peer(target)?;
    if !target.get_is_witness()
        || region.get_id() != shadow.region.get_id()
        || change_set.get_shard_id() != region.get_id()
        || change_set.get_shard_ver() != region.get_region_epoch().get_version()
        || !change_set.has_snapshot()
        || snapshot.get_metadata().get_index() == 0
        || snapshot.get_metadata().get_term() == 0
    {
        return Err(box_err!("invalid witness metadata snapshot"));
    }
    let metadata = ShardMeta::new(shadow.peer.get_store_id(), &change_set);
    let mut batch = WriteBatch::new();
    let keyspace_id = shadow.shard_meta.as_ref().map_or_else(
        || {
            api_version::ApiV2::get_u32_keyspace_id_by_key(shadow.region.get_start_key())
                .unwrap_or_default()
        },
        |metadata| metadata.range.keyspace_id,
    );
    if shadow.shard_meta.is_some() {
        raft.iterate_peer_states(peer_id, false, |key, _| {
            batch.set_state(peer_id, region.get_id(), keyspace_id, key, &[]);
            true
        });
        // A queued version key is not necessarily visible in rfengine yet.
        // Charge its deletion even if the captured overlay already tombstones
        // it; this cannot refund the earlier batch's physical debt.
        frontier.pending.iterate_peer_states(peer_id, |key, _| {
            batch.set_state(peer_id, region.get_id(), keyspace_id, key, &[]);
        });
    }
    write_peer_state(&mut batch, peer_id, &region, PeerState::Normal, None);
    write_engine_meta(&mut batch, peer_id, &metadata);
    let index = snapshot.get_metadata().get_index();
    let term = snapshot.get_metadata().get_term();
    let mut raft_state = shadow.raft_state;
    raft_state.last_index = index;
    raft_state.commit = index;
    raft_state.term = term;
    raft_state.last_preprocessed_index = index;
    write_raft_state(&mut batch, peer_id, &metadata, &raft_state);
    batch.truncate_raft_log(peer_id, region.get_id(), keyspace_id, index);
    batch.set_state(
        peer_id,
        region.get_id(),
        keyspace_id,
        rfengine::RAFT_TRUNCATED_STATE_KEY,
        &RaftTruncatedState {
            truncated_index: index,
            truncated_index_term: term,
        }
        .marshal(),
    );
    batch.set_state(
        peer_id,
        region.get_id(),
        metadata.range.keyspace_id,
        rfengine::WITNESS_APPLY_STATE_KEY,
        &RaftApplyState::new(index, term).marshal(),
    );
    let terminal_bound = project_witness_terminal_bound(
        raft,
        &batch,
        peer_id,
        &region,
        &metadata,
        shadow.pending_merge_state,
    )?;
    Ok(WitnessMetadataProjection {
        batch,
        terminal_bound,
        region,
        metadata,
        preprocessed_index: index,
    })
}

/// Complete writes and deferred topology effects of one Raft Ready, before any
/// live metadata is changed. This is a plan, not permission to persist: the
/// existing owner must fund it, and the actual Ready must produce identical
/// writes and effects before the funded batch is published. Both sides use
/// `canonicalize_witness_ready_metadata`; raw ShardMeta encodings can differ
/// because their property and file maps have no stable iteration order.
///
/// The private constructor prevents a caller from authorizing arbitrary peer
/// IDs. Split children, merge sources and Store-zero keys are authorized only
/// by their exact writes in this projection, never by a wildcard peer scope.
pub struct WitnessReadyProjection {
    batch: WriteBatch,
    terminal_bound: WriteBatch,
    number: u64,
    epoch: metapb::RegionEpoch,
    effects: WitnessReadyEffects,
}

/// Side effects accompanying the exact Ready write set. Adoption runs before
/// persistence; dependency retirement runs after persistence. Additions are
/// installed when the admitted live preprocessing pass executes. None of these
/// effects are executed by projection.
#[derive(Clone, Default, Debug, PartialEq)]
pub struct WitnessReadyEffects {
    pub dfs_file_adoptions: Vec<kvenginepb::ChangeSet>,
    pub add_dependents: Vec<(u64, u64)>,
    pub remove_dependents: Vec<(u64, u64)>,
}

impl WitnessReadyEffects {
    fn is_empty(&self) -> bool {
        self.dfs_file_adoptions.is_empty()
            && self.add_dependents.is_empty()
            && self.remove_dependents.is_empty()
    }
}

impl WitnessReadyProjection {
    /// Exact Ready writes, excluding the owner marker added by owner funding.
    pub fn batch(&self) -> &WriteBatch {
        &self.batch
    }

    /// Conservative terminal peer-removal batch after every finite future
    /// owner write. It includes current/projected keys and the fixed key set
    /// that future flush, control and GC work may create.
    pub fn terminal_bound(&self) -> &WriteBatch {
        &self.terminal_bound
    }

    /// Raft Ready identity to bind to the owner's write token.
    pub fn number(&self) -> u64 {
        self.number
    }

    /// Region epoch after committed preprocessing and snapshot replacement.
    pub fn epoch(&self) -> &metapb::RegionEpoch {
        &self.epoch
    }

    /// Ordered topology operations to bind to the same owner write token.
    pub fn effects(&self) -> &WitnessReadyEffects {
        &self.effects
    }

    /// Whether this Ready has any physical RFEngine or ordered topology work.
    /// A post-trigger heartbeat response still needs its ordinary PersistReady
    /// callback, but must not manufacture an owner-marker write merely to
    /// consume one finite Ready allowance.
    pub(crate) fn has_persistent_work(&self) -> bool {
        !self.batch.is_empty() || !self.effects.is_empty()
    }

    /// Bind a no-write projection to the independent online pass. This keeps
    /// the same exact-projection invariant as funded Readies without adding a
    /// synthetic owner-marker write to an otherwise message-only Ready.
    pub(crate) fn validate_actual(
        &self,
        actual_batch: &WriteBatch,
        actual_effects: &WitnessReadyEffects,
    ) -> Result<()> {
        if !self.batch.same_writes(actual_batch) || self.effects != *actual_effects {
            return Err(box_err!(
                "actual witness Ready differs from empty projection"
            ));
        }
        Ok(())
    }

    /// Move the plan into owner funding. An IO worker must compare the actual
    /// Ready with this plan (including effects), rather than accept any batch
    /// whose encoded size fits its ticket.
    pub fn into_parts(self) -> (WriteBatch, WitnessReadyEffects) {
        (self.batch, self.effects)
    }
}

/// Project the complete persistence path, in the same order as
/// `Peer::handle_raft_ready`: committed preprocessing, snapshot installation,
/// unstable log appends, then the final HardState and preprocessing cursor.
///
/// Call after obtaining the Ready but before processing it. The Store must
/// first publish earlier pending batches and capture an empty frontier under
/// its admission serialization. Including unrelated pending writes in an
/// owner's finite bundle is not permitted. The guard must remain held through
/// funding, the real pass, exact comparison and publication. Taking `&mut Peer`
/// only constructs the existing preprocessing view; projection never mutates
/// any of its fields.
// Production activation also requires the typed owner/IO contract described
// above; do not call this only for ordinary appends and bypass topology.
pub(crate) fn project_witness_ready(
    peer: &mut super::Peer,
    raft: &RfEngine,
    cfg: &Config,
    destroying: &std::collections::HashSet<u64>,
    frontier: &WitnessMetadataFrontier<'_>,
    ready: &raft::Ready,
    owner: Option<Uuid>,
) -> Result<WitnessReadyProjection> {
    if !frontier.pending.is_empty() {
        return Err(box_err!("witness Ready requires an isolated pending batch"));
    }
    validate_stored_metadata(raft, frontier, peer.peer_id())?;
    if let Some(state) = ready.hs() {
        require_known_fields(state)?;
    }
    let storage = peer.get_store();
    let keyspace_id = storage.keyspace_id;
    let mut budget_index = storage.witness_budget_index();
    let mut applied_index = storage.applied_index();
    let last_applying_index = peer.last_applying_idx;
    let mut shadow = ShadowMetadata::new(&PreprocessRef::from_peer(peer))?;
    let mut batch = WriteBatch::new();
    for message in ready.messages() {
        super::file_refs::plan_recovery_snapshot_message(
            raft,
            &mut batch,
            shadow
                .preprocessed_region
                .as_ref()
                .unwrap_or(&shadow.region),
            message,
            owner,
        )?;
    }
    let mut effects = WitnessReadyEffects::default();
    let add_dependents = RefCell::new(vec![]);
    let mut messages = ApplyMsgs::default();
    let mut destroying = destroying.clone();
    {
        let mut context = PreprocessContext {
            store_id: shadow.peer.get_store_id(),
            raft,
            raft_wb: &mut batch,
            dfs_file_adoptions: Some(&mut effects.dfs_file_adoptions),
            remove_dependents: &mut effects.remove_dependents,
            apply_msgs: &mut messages,
            cfg,
            destroying: &mut destroying,
            scene: PreprocessScene::Admission {
                add_dependents: &add_dependents,
            },
        };
        for entry in ready.committed_entries() {
            if shadow.preprocessed_index == 0 || entry.index > shadow.preprocessed_index {
                shadow.validate_entry(entry)?;
            }
            // A rejected committed command still advances the real control
            // cursor. Reuse the actual rejection path and retain its writes.
            // An uninterpretable control entry, however, must fail the whole
            // projection: admitting its Ready would publish a funded window the
            // peer cannot honour.
            if let super::peer::PreprocessResult::Unprocessable {
                index,
                term,
                detail,
            } = shadow
                .as_ref()
                .preprocess_committed_entry(&mut context, entry)
            {
                return Err(crate::Error::UninterpretableControl {
                    index,
                    term,
                    detail,
                });
            }
        }
    }
    effects.add_dependents = add_dependents.into_inner();
    // PeerStorage captures this AFTER committed-entry preprocessing, because
    // version changes may already have written a new RaftState image.
    let previous_raft_state = shadow.raft_state;
    let peer_id = shadow.peer.get_id();
    if !ready.snapshot().is_empty() {
        if let Some(parent) = shadow
            .shard_meta
            .as_ref()
            .and_then(|meta| meta.parent.as_ref())
        {
            effects
                .remove_dependents
                .push((parent.id, shadow.region.get_id()));
        }
        let snapshot =
            project_witness_snapshot(&shadow.as_ref(), raft, cfg, frontier, ready.snapshot())?;
        // Snapshot replacement also clears keys introduced by preprocessing in
        // this Ready, even if they are not visible in the engine yet.
        let mut pending_keys = vec![];
        batch.iterate_peer_states_bytes(peer_id, |key, _| pending_keys.push(key.clone()));
        for key in pending_keys {
            batch.set_state(peer_id, shadow.region.get_id(), keyspace_id, &key, &[]);
        }
        let (_, change_set) = decode_snap_data(ready.snapshot().get_data())?;
        effects.dfs_file_adoptions.push(change_set);
        shadow.region = snapshot.region;
        shadow.preprocessed_region = None;
        shadow.shard_meta = Some(snapshot.metadata);
        batch.merge_write_batch(snapshot.batch);
        let metadata = ready.snapshot().get_metadata();
        shadow.raft_state.last_index = metadata.get_index();
        shadow.raft_state.commit = metadata.get_index();
        shadow.raft_state.term = metadata.get_term();
        shadow.raft_state.last_preprocessed_index = metadata.get_index();
        applied_index = metadata.get_index();
    }
    for entry in ready.entries() {
        if super::witness_log_budget::entry_adds_witness(entry) && entry.index > applied_index {
            budget_index = Some(budget_index.map_or(entry.index, |old| old.min(entry.index)));
        }
        batch.append_raft_log(peer_id, shadow.region.get_id(), keyspace_id, entry);
    }
    if let Some(last) = ready.entries().last() {
        if let Some(index) = budget_index {
            batch.set_state(
                peer_id,
                shadow.region.get_id(),
                keyspace_id,
                super::witness_log_budget::REQUIRED_KEY,
                &index.to_le_bytes(),
            );
        }
        shadow.raft_state.last_index = last.index;
    }
    if shadow.shard_meta.is_some() {
        if let Some(hard_state) = ready.hs() {
            // A snapshot's last log term need not equal the current Raft term;
            // the Ready's final term and vote must win, just as in storage.
            shadow.raft_state.set_hard_state(hard_state);
        }
        if ready.snapshot().is_empty() {
            shadow.raft_state.last_preprocessed_index = ready
                .committed_entries()
                .last()
                .map_or(last_applying_index, |entry| entry.index);
        }
    }
    if previous_raft_state != shadow.raft_state || !ready.snapshot().is_empty() {
        let metadata = shadow.shard_meta.as_ref().ok_or_else(|| {
            crate::Error::Other(box_err!("witness Ready changed state without metadata"))
        })?;
        write_raft_state(&mut batch, peer_id, metadata, &shadow.raft_state);
    }
    // Online processing builds persisted messages after committed metadata and
    // snapshot installation. A removed target cannot recreate its retired root.
    for message in ready.persisted_messages() {
        super::file_refs::plan_recovery_snapshot_message(
            raft,
            &mut batch,
            shadow
                .preprocessed_region
                .as_ref()
                .unwrap_or(&shadow.region),
            message,
            owner,
        )?;
    }
    canonicalize_witness_ready_metadata(&mut batch, &mut effects.dfs_file_adoptions)?;
    let region = shadow
        .preprocessed_region
        .as_ref()
        .unwrap_or(&shadow.region);
    let metadata = shadow
        .shard_meta
        .as_ref()
        .ok_or_else(|| crate::Error::Other(box_err!("witness terminal bound has no ShardMeta")))?;
    let terminal_bound = project_witness_terminal_bound(
        raft,
        &batch,
        shadow.peer.get_id(),
        region,
        metadata,
        shadow.pending_merge_state.clone(),
    )?;
    let epoch = region.get_region_epoch().clone();
    Ok(WitnessReadyProjection {
        batch,
        terminal_bound,
        number: ready.number(),
        epoch,
        effects,
    })
}

/// Bound the isolated terminal batch that `Peer::destroy` may publish after
/// this projected Ready and every finite future owner command. Current durable
/// and projected state keys are explicit tombstones. Fixed future keys are
/// included even if this episode never creates them; over-deleting an absent
/// key costs bytes but cannot underfund a later real terminal write.
fn project_witness_terminal_bound(
    raft: &RfEngine,
    projected_ready: &WriteBatch,
    peer_id: u64,
    region: &metapb::Region,
    metadata: &ShardMeta,
    pending_merge_state: Option<MergeState>,
) -> Result<WriteBatch> {
    let region_id = region.get_id();
    let keyspace_id = metadata.range.keyspace_id;
    let mut terminal = WriteBatch::new();
    raft.iterate_peer_states(peer_id, false, |key, _| {
        terminal.set_state(peer_id, region_id, keyspace_id, key, &[]);
        true
    });
    projected_ready.iterate_peer_states_bytes(peer_id, |key, _| {
        terminal.set_state(peer_id, region_id, keyspace_id, key, &[]);
    });
    for key in [
        rfengine::KV_ENGINE_META_KEY,
        rfengine::KV_ENGINE_META_DIFF_KEY,
        rfengine::KV_ENGINE_META_SNAP_DIFF_KEY,
        rfengine::RAFT_TRUNCATED_STATE_KEY,
        rfengine::WITNESS_APPLY_STATE_KEY,
        super::witness_log_budget::REQUIRED_KEY,
    ] {
        terminal.set_state(peer_id, region_id, keyspace_id, key, &[]);
    }
    let version = region.get_region_epoch().get_version();
    terminal.set_state(
        peer_id,
        region_id,
        keyspace_id,
        &rfengine::raft_state_key(version),
        &[],
    );
    terminal.set_state(
        peer_id,
        region_id,
        keyspace_id,
        &rfengine::region_state_key(version),
        &[],
    );
    terminal.truncate_raft_log(
        peer_id,
        region_id,
        keyspace_id,
        rfengine::TRUNCATE_ALL_INDEX,
    );
    write_peer_state(
        &mut terminal,
        peer_id,
        region,
        PeerState::Tombstone,
        pending_merge_state,
    );
    Ok(terminal)
}

/// Encode the unordered parts of an owner Ready's metadata consistently.
///
/// This is part of the owner prepare contract: run on the prospective
/// batch BEFORE funding, and on the independent actual batch BEFORE strict
/// `same_writes`/effect comparison. Publish the original prepaid batch only
/// after equality. Ordinary non-owner writes are unchanged. It never changes
/// peer identity, Raft payloads,
/// metadata diff order, or ordered index fields. This owner capability rejects
/// unknown protobuf fields and nonempty protobuf maps, including nested ones;
/// it never drops them or treats them as empty metadata. Stable sorting retains
/// duplicates and their relative order. This is not forward compatibility.
pub fn canonicalize_witness_ready_metadata(
    batch: &mut WriteBatch,
    adoptions: &mut [kvenginepb::ChangeSet],
) -> Result<()> {
    let mut identities = Vec::new();
    batch.iterate_peers(|peer, region, keyspace| identities.push((peer, region, keyspace)));
    let mut decoded = Vec::new();
    for (peer, region, keyspace) in identities {
        for key in [
            rfengine::KV_ENGINE_META_DIFF_KEY,
            rfengine::KV_ENGINE_META_SNAP_DIFF_KEY,
        ] {
            if let Some(value) = batch.get_state(peer, key) {
                validate_metadata_bytes(key, value)?;
            }
        }
        let Some(value) = batch.get_state(peer, rfengine::KV_ENGINE_META_KEY) else {
            continue;
        };
        if value.is_empty() {
            continue;
        }
        let metadata: kvenginepb::ChangeSet = protobuf::parse_from_bytes(value)?;
        require_known_metadata(&metadata)?;
        decoded.push((peer, region, keyspace, metadata));
    }
    // Reject unsupported schemas before modifying any original input. Ordinary
    // writers retain their existing behavior; this restriction belongs only to
    // the finite owner protocol.
    for adoption in adoptions.iter() {
        require_known_metadata(adoption)?;
    }
    for (peer, region, keyspace, mut metadata) in decoded {
        canonicalize_metadata(&mut metadata)?;
        batch.set_state(
            peer,
            region,
            keyspace,
            rfengine::KV_ENGINE_META_KEY,
            &metadata.write_to_bytes()?,
        );
    }
    for adoption in adoptions {
        canonicalize_metadata(adoption)?;
    }
    Ok(())
}

fn validate_metadata_bytes(key: &[u8], value: &[u8]) -> Result<()> {
    if value.is_empty() {
        return Ok(());
    }
    if key == rfengine::KV_ENGINE_META_DIFF_KEY {
        require_known_metadata(&protobuf::parse_from_bytes::<kvenginepb::ChangeSets>(
            value,
        )?)
    } else {
        require_known_metadata(&protobuf::parse_from_bytes::<kvenginepb::ChangeSet>(value)?)
    }
}

fn validate_stored_metadata(
    raft: &RfEngine,
    frontier: &WitnessMetadataFrontier<'_>,
    peer_id: u64,
) -> Result<()> {
    for key in [
        rfengine::KV_ENGINE_META_KEY,
        rfengine::KV_ENGINE_META_DIFF_KEY,
        rfengine::KV_ENGINE_META_SNAP_DIFF_KEY,
    ] {
        // A pending tombstone supersedes the engine value; never fall back to
        // an older unknown schema after observing an explicit deletion.
        if let Some(value) = frontier
            .pending
            .get_state_bytes(peer_id, key)
            .or_else(|| raft.get_state(peer_id, key))
        {
            validate_metadata_bytes(key, &value)?;
        }
    }
    Ok(())
}

// kvproto uses LITE_RUNTIME and has no descriptor. Check its supported typed
// metadata tree explicitly; never call reflection or catch a descriptor panic.
fn require_known_fields(message: &dyn Message) -> Result<()> {
    if message.get_unknown_fields().iter().next().is_some() {
        return Err(box_err!(
            "unsupported witness metadata schema: unknown fields"
        ));
    }
    Ok(())
}

fn require_known_region(region: &metapb::Region) -> Result<()> {
    require_known_fields(region)?;
    require_known_fields(region.get_region_epoch())?;
    require_known_fields(region.get_encryption_meta())?;
    for peer in region.get_peers() {
        require_known_fields(peer)?;
    }
    Ok(())
}

fn require_known_request(request: &RaftCmdRequest) -> Result<()> {
    require_known_fields(request)?;
    require_known_fields(request.get_header())?;
    require_known_fields(request.get_header().get_peer())?;
    require_known_fields(request.get_header().get_region_epoch())?;
    require_known_fields(request.get_custom_request())?;
    if !request.get_requests().is_empty() || request.has_status_request() {
        return Err(box_err!("unsupported witness metadata request body"));
    }
    let admin = request.get_admin_request();
    require_known_fields(admin)?;
    require_known_fields(admin.get_change_peer())?;
    require_known_fields(admin.get_change_peer().get_peer())?;
    require_known_fields(admin.get_change_peer_v2())?;
    for change in admin.get_change_peer_v2().get_changes() {
        require_known_fields(change)?;
        require_known_fields(change.get_peer())?;
    }
    require_known_fields(admin.get_split())?;
    require_known_fields(admin.get_splits())?;
    for split in admin.get_splits().get_requests() {
        require_known_fields(split)?;
    }
    require_known_fields(admin.get_prepare_merge())?;
    require_known_region(admin.get_prepare_merge().get_target())?;
    let merge = admin.get_commit_merge();
    require_known_fields(merge)?;
    require_known_region(merge.get_source())?;
    // This preprocessing implementation consumes source + source_meta, not
    // the alternate v2 source_state representation.
    if merge.has_source_state() {
        return Err(box_err!("unsupported witness merge source_state"));
    }
    for entry in merge.get_entries() {
        require_known_fields(entry)?;
    }
    require_known_fields(admin.get_rollback_merge())?;
    require_known_fields(admin.get_compact_log())?;
    require_known_fields(admin.get_compute_hash())?;
    require_known_fields(admin.get_verify_hash())?;
    require_known_fields(admin.get_prepare_flashback())?;
    require_known_fields(admin.get_finish_flashback())?;
    require_known_fields(admin.get_update_gc_peers())?;
    require_known_fields(admin.get_switch_witnesses())?;
    for switch in admin.get_switch_witnesses().get_switch_witnesses() {
        require_known_fields(switch)?;
    }
    let transfer = admin.get_transfer_leader();
    require_known_fields(transfer)?;
    require_known_fields(transfer.get_peer())?;
    for peer in transfer.get_peers() {
        require_known_fields(peer)?;
    }
    Ok(())
}

// Engine metadata has full generated descriptors. Reflection walks nested
// messages (including future known fields) without enumerating the entire
// ChangeSet/FTS schema; opaque byte properties are deliberately not decoded.
fn require_known_metadata(message: &dyn Message) -> Result<()> {
    use protobuf::reflect::{ProtobufValueRef, ReflectFieldRef};

    if message.get_unknown_fields().iter().next().is_some() {
        return Err(box_err!(
            "unsupported witness metadata schema: unknown fields in {}",
            message.descriptor().name()
        ));
    }
    for field in message.descriptor().fields() {
        match field.get_reflect(message) {
            ReflectFieldRef::Optional(Some(ProtobufValueRef::Message(nested))) => {
                require_known_metadata(nested)?;
            }
            ReflectFieldRef::Repeated(values) => {
                for index in 0..values.len() {
                    if let ProtobufValueRef::Message(nested) = values.get(index).as_ref() {
                        require_known_metadata(nested)?;
                    }
                }
            }
            ReflectFieldRef::Map(values) if values.len() != 0 => {
                return Err(box_err!(
                    "unsupported witness metadata schema: map field {}.{}",
                    message.descriptor().name(),
                    field.name()
                ));
            }
            _ => {}
        }
    }
    Ok(())
}

fn canonicalize_metadata(metadata: &mut kvenginepb::ChangeSet) -> Result<()> {
    if metadata.has_snapshot() {
        canonicalize_snapshot(metadata.mut_snapshot())?;
    }
    if metadata.has_initial_flush() {
        canonicalize_snapshot(metadata.mut_initial_flush())?;
    }
    if metadata.has_restore_shard() {
        canonicalize_snapshot(metadata.mut_restore_shard())?;
    }
    if metadata.has_parent() {
        canonicalize_metadata(metadata.mut_parent())?;
    }
    Ok(())
}

fn canonicalize_snapshot(snapshot: &mut kvenginepb::Snapshot) -> Result<()> {
    if snapshot.has_properties() {
        let properties = snapshot.mut_properties();
        if properties.get_keys().len() != properties.get_values().len() {
            return Err(box_err!(
                "witness metadata properties have mismatched keys and values"
            ));
        }
        let mut pairs: Vec<_> = properties
            .take_keys()
            .into_iter()
            .zip(properties.take_values().into_iter())
            .collect();
        pairs.sort_by(|left, right| left.0.cmp(&right.0));
        let (keys, values): (Vec<_>, Vec<_>) = pairs.into_iter().unzip();
        properties.set_keys(keys.into());
        properties.set_values(values.into());
    }
    snapshot.mut_l0_creates().sort_by_key(|file| file.get_id());
    snapshot
        .mut_table_creates()
        .sort_by_key(|file| file.get_id());
    snapshot
        .mut_blob_creates()
        .sort_by_key(|file| file.get_id());
    snapshot
        .mut_columnar_creates()
        .sort_by_key(|file| file.get_id());
    snapshot
        .mut_fts_indexes()
        .sort_by_key(|index| (index.get_table_id(), index.get_index_id()));
    snapshot
        .mut_fts_index_metas()
        .sort_by_key(|index| (index.get_table_id(), index.get_index_id()));
    // Range changes rebuild this list from a HashSet. Preserve duplicate
    // values while making independently generated metadata byte-identical.
    snapshot.mut_unconverted_l0s().sort();
    snapshot.mut_fts_pending_l0_ids().sort();
    snapshot
        .mut_fts_l0_files()
        .sort_by_key(|file| file.get_id());
    snapshot
        .mut_fts_l1_files()
        .sort_by_key(|file| file.get_id());
    snapshot
        .mut_fts_l2_files()
        .sort_by_key(|file| file.get_id());
    Ok(())
}

// Own every mutable PreprocessRef field. Restoring fields after a failed
// projection would miss future additions and could expose partial metadata.
struct ShadowMetadata {
    region: metapb::Region,
    preprocessed_region: Option<metapb::Region>,
    peer: metapb::Peer,
    shard_meta: Option<ShardMeta>,
    raft_state: RaftState,
    raft_hard_state: eraftpb::HardState,
    is_leader: bool,
    preprocessed_index: u64,
    last_committed_split_idx: u64,
    pending_truncate: Option<(u64, u64)>,
    pending_merge_state: Option<MergeState>,
    want_rollback_merge_peers: HashSet<u64>,
    learner_skip_idx: u64,
    encryption_state: EncryptionState,
}

impl ShadowMetadata {
    fn new(view: &PreprocessRef<'_>) -> Result<Self> {
        if !view.peer.get_is_witness() {
            return Err(box_err!("metadata projection requires a LogOnly peer"));
        }
        require_known_region(view.region)?;
        require_known_fields(view.peer)?;
        if let Some(region) = view.preprocessed_region.as_ref() {
            require_known_region(region)?;
        }
        if let Some(merge) = view.pending_merge_state.as_ref() {
            require_known_fields(merge)?;
            require_known_region(merge.get_target())?;
        }
        Ok(Self {
            region: view.region.clone(),
            preprocessed_region: view.preprocessed_region.clone(),
            peer: view.peer.clone(),
            shard_meta: view.shard_meta.as_ref().map(ShardMeta::detached_clone),
            raft_state: *view.raft_state,
            raft_hard_state: view.raft_hard_state.clone(),
            is_leader: view.is_leader,
            preprocessed_index: *view.preprocessed_index,
            last_committed_split_idx: *view.last_committed_split_idx,
            pending_truncate: *view.pending_truncate,
            pending_merge_state: view.pending_merge_state.clone(),
            want_rollback_merge_peers: view.want_rollback_merge_peers.clone(),
            learner_skip_idx: *view.learner_skip_idx,
            encryption_state: view.encryption_state.clone(),
        })
    }

    fn as_ref(&mut self) -> PreprocessRef<'_> {
        PreprocessRef {
            region: &mut self.region,
            preprocessed_region: &mut self.preprocessed_region,
            peer: &mut self.peer,
            shard_meta: &mut self.shard_meta,
            raft_state: &mut self.raft_state,
            raft_hard_state: self.raft_hard_state.clone(),
            is_leader: self.is_leader,
            preprocessed_index: &mut self.preprocessed_index,
            last_committed_split_idx: &mut self.last_committed_split_idx,
            pending_truncate: &mut self.pending_truncate,
            pending_merge_state: &mut self.pending_merge_state,
            want_rollback_merge_peers: &mut self.want_rollback_merge_peers,
            learner_skip_idx: &mut self.learner_skip_idx,
            encryption_state: &mut self.encryption_state,
        }
    }

    fn validate_entry(&self, entry: &Entry) -> Result<()> {
        require_known_fields(entry)?;
        if entry.get_context().len() > 1
            || entry
                .get_context()
                .first()
                .is_some_and(|flags| flags & !ProposalContext::all().bits() != 0)
        {
            return Err(box_err!("unsupported witness proposal context"));
        }
        let request = match entry.get_entry_type() {
            EntryType::EntryNormal => {
                let context = ProposalContext::from_bytes(entry.get_context());
                if !context.contains(ProposalContext::PRE_PROCESS) {
                    // Encrypted user entries are opaque to the witness.
                    return Ok(());
                }
                if context.contains(ProposalContext::ENCRYPTED) {
                    return Err(box_err!("encrypted witness metadata entry"));
                }
                protobuf::parse_from_bytes::<RaftCmdRequest>(entry.get_data())?
            }
            EntryType::EntryConfChange => {
                let change = protobuf::parse_from_bytes::<eraftpb::ConfChange>(entry.get_data())?;
                require_known_fields(&change)?;
                protobuf::parse_from_bytes::<RaftCmdRequest>(change.get_context())?
            }
            EntryType::EntryConfChangeV2 => {
                let change = protobuf::parse_from_bytes::<eraftpb::ConfChangeV2>(entry.get_data())?;
                require_known_fields(&change)?;
                for single in change.get_changes() {
                    require_known_fields(single)?;
                }
                protobuf::parse_from_bytes::<RaftCmdRequest>(change.get_context())?
            }
        };
        require_known_request(&request)?;
        if request.has_custom_request() {
            let data = request.get_custom_request().get_data();
            if data.len() < 2 {
                return Err(box_err!("incomplete witness metadata custom log"));
            }
            let log = CustomRaftLog::new_from_data(data);
            if is_engine_meta_log(data) {
                require_known_metadata(&log.get_change_set()?)?;
            } else if is_txn_file_ref(data) {
                require_known_metadata(&log.get_txn_file_ref()?)?;
            }
        }
        let region = self.preprocessed_region.as_ref().unwrap_or(&self.region);
        // Real preprocessing skips an old-epoch admin before inspecting it.
        if super::check_region_epoch(&request, region, false).is_err() {
            return Ok(());
        }
        let admin = request.get_admin_request();
        if entry.get_entry_type() != EntryType::EntryNormal {
            let changes = match admin.get_cmd_type() {
                AdminCmdType::ChangePeer => std::slice::from_ref(admin.get_change_peer()),
                AdminCmdType::ChangePeerV2 => admin.get_change_peer_v2().get_changes(),
                _ => return Err(box_err!("invalid witness membership command")),
            };
            let joint = region.get_peers().iter().any(|peer| {
                matches!(
                    peer.get_role(),
                    PeerRole::IncomingVoter | PeerRole::DemotingVoter
                )
            });
            if changes.is_empty() != joint {
                return Err(box_err!(
                    "witness membership command mismatches joint state"
                ));
            }
        } else if admin.has_splits() {
            split_gen_new_region_metas(self.peer.get_store_id(), region, admin.get_splits())?;
        } else if admin.has_rollback_merge() {
            let commit = admin.get_rollback_merge().get_commit();
            if !self
                .pending_merge_state
                .as_ref()
                .is_some_and(|state| commit == 0 || commit == state.get_commit())
            {
                return Err(box_err!("witness rollback mismatches pending merge"));
            }
        } else if admin.has_commit_merge() {
            let merge = admin.get_commit_merge();
            if !merge
                .get_source()
                .get_peers()
                .iter()
                .any(|peer| peer.get_store_id() == self.peer.get_store_id())
            {
                return Err(box_err!("merge source omits local witness"));
            }
            let source =
                protobuf::parse_from_bytes::<kvenginepb::ChangeSet>(merge.get_source_meta())?;
            require_known_metadata(&source)?;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "tests/test_witness_admission.rs"]
mod tests;
