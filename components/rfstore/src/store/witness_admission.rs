// Copyright 2026 PingCAP, Inc.

//! Side-effect-free projection of the metadata a witness will persist. Log
//! bytes alone do not bound split children, recursive parents, historical state
//! keys, or a restored checkpoint. This module reuses preprocessing on owned
//! metadata and writes only to a private batch.

use std::sync::{Mutex, MutexGuard};

use cloud_encryption::EncryptionState;
use collections::HashSet;
use kvengine::ShardMeta;
use kvproto::{
    metapb::{self, PeerRole},
    raft_cmdpb::{AdminCmdType, RaftCmdRequest},
    raft_serverpb::{MergeState, PeerState},
};
use raft_proto::eraftpb::{self, Entry, EntryType};
use rfengine::{RfEngine, WriteBatch};
use tikv_util::box_err;

use super::{
    ApplyMsgs, Config, RaftApplyState, RaftState, RaftTruncatedState,
    peer::{PreprocessContext, PreprocessRef, PreprocessScene, ProposalContext},
    peer_storage::{decode_snap_data, write_engine_meta, write_peer_state, write_raft_state},
    rlog::{CustomRaftLog, is_engine_meta_log, is_txn_file_ref},
    split_gen_new_region_metas,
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
        scene: PreprocessScene::Admission,
    };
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
        }
        expected = expected
            .checked_add(1)
            .ok_or_else(|| crate::Error::Other(box_err!("witness metadata suffix overflow")))?;
    }
    Ok(WitnessMetadataProjection {
        batch,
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
    let shadow = ShadowMetadata::new(view)?;
    let (region, change_set) = decode_snap_data(snapshot.get_data())?;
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
    Ok(WitnessMetadataProjection {
        batch,
        region,
        metadata,
        preprocessed_index: index,
    })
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
        Ok(Self {
            region: view.region.clone(),
            preprocessed_region: view.preprocessed_region.clone(),
            peer: view.peer.clone(),
            shard_meta: view.shard_meta.clone(),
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
                protobuf::parse_from_bytes::<RaftCmdRequest>(change.get_context())?
            }
            EntryType::EntryConfChangeV2 => {
                let change = protobuf::parse_from_bytes::<eraftpb::ConfChangeV2>(entry.get_data())?;
                protobuf::parse_from_bytes::<RaftCmdRequest>(change.get_context())?
            }
        };
        if request.has_custom_request() {
            let data = request.get_custom_request().get_data();
            if data.len() < 2 {
                return Err(box_err!("incomplete witness metadata custom log"));
            }
            let log = CustomRaftLog::new_from_data(data);
            if is_engine_meta_log(data) {
                log.get_change_set()?;
            } else if is_txn_file_ref(data) {
                log.get_txn_file_ref()?;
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
            protobuf::parse_from_bytes::<kvenginepb::ChangeSet>(merge.get_source_meta())?;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "tests/test_witness_admission.rs"]
mod tests;
