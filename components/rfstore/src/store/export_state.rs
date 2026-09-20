// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Peer export policy and post-write batch delivery belong to rfstore.

use api_version::ApiV2;
use kvengine::ShardMeta;
use kvproto::raft_serverpb::{ExtraMessage, ExtraMessageType, RaftMessage};
use protobuf::Message;
use raft::StateRole;
use rfenginepb::{FileDependency, RaftLogBaseline, RegionExportState};
use tikv_util::{callback::Callback, error};

use super::{
    CommittedLogBackupRegion, Peer, PeerFsm, RaftContext, StoreMeta, WorkerType,
    export_control::ExportControl,
    metrics::{
        NATIVE_BR_RAFT_LOG_EXPORT_BASELINE_COUNTER, NATIVE_BR_RAFT_LOG_EXPORT_RAFT_MESSAGE_COUNTER,
        NATIVE_BR_RAFT_LOG_EXPORT_RFENGINE_WRITE_DURATION_SECONDS,
    },
    peer::{PreprocessContext, PreprocessScene},
    peer_storage::{RAFT_LOG_EXPORT_STATE_KEY, decode_snap_data, encode_snap_data},
    worker::{
        ExportAdvance, RAFT_LOG_EXPORT_STATE_PREFIX, RaftLogExportScheduler, RaftLogExportTask,
    },
};
use crate::Result;

/// Per-Peer export scheduling and backup requests, without a copy of the
/// persisted export state or Peer metadata.
#[derive(Default)]
pub(crate) struct ExportContext {
    waiters: Vec<(u64, Callback<Result<()>>)>,
    pending_advance: bool,
}

impl ExportContext {
    pub(crate) fn start(&mut self, peer: &mut Peer, ctx: &mut RaftContext) {
        if let Some(state) = load_export_state(&ctx.global.engines.raft, peer.peer_id()) {
            self.notify_export_progress(peer, ctx, &state);
        }
    }

    pub(crate) fn on_role_changed(&mut self, peer: &Peer, ctx: &mut RaftContext, role: StateRole) {
        self.pending_advance = role == StateRole::Leader || !self.waiters.is_empty();
        if role != StateRole::Leader {
            ctx.export_batch
                .advances
                .retain(|advance| advance.peer_id != peer.peer_id());
        }
    }

    pub(crate) fn on_persisted(&mut self, peer: &mut Peer, commit_index: u64) {
        if commit_index <= peer.durable_commit_index {
            return;
        }
        peer.durable_commit_index = commit_index;
        self.pending_advance |= peer.is_leader() || !self.waiters.is_empty();
    }

    /// Prepare work after Ready processing, using the current preprocessed
    /// metadata and only a durable commit boundary.
    fn advance(&mut self, peer: &mut Peer, ctx: &mut RaftContext) {
        let pending_advance = std::mem::take(&mut self.pending_advance);
        if !pending_advance && self.waiters.is_empty() {
            return;
        }
        let control = peer.export_control();
        if !control.is_running() {
            if self.waiters.is_empty() {
                return;
            }
            self.fail_log_export(
                peer,
                ctx,
                crate::Error::ExportNotReady {
                    region_id: peer.region_id,
                    peer_id: peer.peer_id(),
                    message: "export is stopped".to_owned(),
                },
            );
            return;
        }
        if !pending_advance {
            return;
        }
        let Some(meta) = peer.get_store().shard_meta.as_ref() else {
            return;
        };
        let commit_index = peer.durable_commit_index;
        if !meta.initial_flushed() || meta.seq > commit_index || meta.data_sequence > commit_index {
            self.fail_log_export(
                peer,
                ctx,
                crate::Error::ExportNotReady {
                    region_id: peer.region_id,
                    peer_id: peer.peer_id(),
                    message: "export baseline metadata is not durable and initial-flushed"
                        .to_owned(),
                },
            );
            return;
        }
        let generation = control.generation;
        let current = current_export_state(ctx, peer.peer_id());
        let cursor = current
            .as_ref()
            .and_then(ExportCursor::from_state)
            .filter(|cursor| cursor.generation == generation && cursor.epoch_version == meta.ver);
        let cursor = match cursor {
            Some(cursor) => {
                self.notify_export_progress(peer, ctx, current.as_ref().unwrap());
                cursor
            }
            None => {
                let mut baseline = RaftLogBaseline::new();
                baseline.index = meta.data_sequence;
                baseline.snapshot_data =
                    encode_snap_data(peer.get_preprocessed_region(), &meta.to_change_set())
                        .to_vec();
                let mut state = RegionExportState::new();
                state.generation = generation;
                state.exported_index = baseline.index;
                state.set_baseline(baseline);
                let cursor = ExportCursor {
                    generation,
                    epoch_version: meta.ver,
                    exported_index: state.exported_index,
                };
                NATIVE_BR_RAFT_LOG_EXPORT_BASELINE_COUNTER.inc();
                self.broadcast_raft_log_export_state(peer, ctx, state);
                cursor
            }
        };
        ctx.export_batch.advances.push(ExportAdvance {
            region_id: peer.region_id,
            peer_id: peer.peer_id(),
            cursor,
            commit_index,
            flush: !self.waiters.is_empty(),
        });
    }

    /// Register a backup target on rfstore. Only the post-write notification
    /// executes its completion callback.
    pub(crate) fn request_log_export(
        &mut self,
        peer: &mut Peer,
        ctx: &mut RaftContext,
        requested: CommittedLogBackupRegion,
        callback: Callback<Result<rfenginepb::RegionExport>>,
    ) {
        let raft = ctx.global.engines.raft.clone();
        let peer_id = peer.peer_id();
        let region_id = peer.region_id;
        let callback: Callback<Result<()>> = Box::new(move |result| {
            callback(result.and_then(|()| {
                let state = load_export_state(&raft, peer_id).ok_or_else(|| {
                    crate::Error::ExportNotReady {
                        region_id,
                        peer_id,
                        message: "export state was removed".to_owned(),
                    }
                })?;
                let (region, _) = decode_snap_data(&state.get_baseline().snapshot_data)?;
                let mut export = rfenginepb::RegionExport::new();
                export.region_id = region.id;
                export.epoch_version = region.get_region_epoch().version;
                export.start_key = region.start_key;
                export.end_key = region.end_key;
                export.set_state(state);
                Ok(export)
            }));
        });
        if !requested.matches(peer.region()) {
            let error = crate::Error::EpochNotMatch(
                format!("requested {requested:?}"),
                vec![peer.region().clone()],
            );
            ctx.export_batch.complete(callback, Err(error));
            return;
        }
        if !peer.export_control().is_running() {
            let error = crate::Error::ExportNotReady {
                region_id: peer.region_id,
                peer_id,
                message: "export is stopped".to_owned(),
            };
            ctx.export_batch.complete(callback, Err(error));
            return;
        }
        let index = peer.get_store().commit_index();
        self.waiters.push((index, callback));
        if let Some(state) = current_export_state(ctx, peer_id) {
            self.notify_export_progress(peer, ctx, &state);
        }
        if !self.waiters.is_empty() {
            self.pending_advance = true;
        }
    }

    fn notify_export_progress(
        &mut self,
        peer: &mut Peer,
        ctx: &mut RaftContext,
        state: &RegionExportState,
    ) {
        ctx.export_batch
            .changes
            .record(peer.region_id, peer.peer_id(), state);
        if !state.has_baseline() {
            return;
        }
        let mut waiting = Vec::new();
        for (index, callback) in self.waiters.drain(..) {
            if index <= state.exported_index {
                ctx.export_batch.complete(callback, Ok(()));
            } else {
                waiting.push((index, callback));
            }
        }
        self.waiters = waiting;
    }

    pub(crate) fn fail_log_export(
        &mut self,
        peer: &Peer,
        ctx: &mut RaftContext,
        error: crate::Error,
    ) {
        let message = error.to_string();
        for (_, callback) in self.waiters.drain(..) {
            let error = crate::Error::ExportNotReady {
                region_id: peer.region_id,
                peer_id: peer.peer.id,
                message: message.clone(),
            };
            ctx.export_batch.complete(callback, Err(error));
        }
    }

    /// Apply only the new files and progress reported by the publisher.
    pub(crate) fn apply_export_update(
        &mut self,
        peer: &mut Peer,
        ctx: &mut RaftContext,
        generation: u64,
        update: Published,
    ) {
        let control = peer.export_control();
        if !control.is_running() || control.generation != generation {
            return;
        }
        let mut state = current_export_state(ctx, peer.peer_id()).unwrap_or_default();
        if update.exported_index > state.exported_index {
            state.generation = generation;
            state.exported_index = update.exported_index;
            if update.segment_id != 0 {
                state.base_segment_id = if state.base_segment_id == 0 {
                    update.segment_id
                } else {
                    state.base_segment_id.min(update.segment_id)
                };
                state.end_segment_id = state.end_segment_id.max(update.segment_id);
            }
            let mut deps: std::collections::BTreeSet<_> = state
                .dependency_objects
                .iter()
                .map(|dep| (dep.file_type, dep.file_id))
                .collect();
            for dep in update.new_file_deps {
                if deps.insert((dep.file_type, dep.file_id)) {
                    state.dependency_objects.push(dep);
                }
            }
        }
        self.broadcast_raft_log_export_state(peer, ctx, state);
    }

    fn install_raft_log_export_state(
        &mut self,
        peer: &mut Peer,
        ctx: &mut RaftContext,
        state: RegionExportState,
    ) -> Option<(RegionExportState, bool)> {
        let control = peer.export_control();
        if !control.accepts(&state) {
            return None;
        }

        let has_pending = ctx
            .raft_wb
            .get_state(peer.peer_id(), RAFT_LOG_EXPORT_STATE_KEY)
            .is_some();
        let current =
            current_export_state(ctx, peer.peer_id()).filter(|state| control.accepts(state));
        let joined = current.as_ref().map_or_else(
            || state.clone(),
            |current| join_export_states(current, &state),
        );
        let incoming_won = joined == state;
        if current.as_ref() != Some(&joined) {
            apply_export_state(
                &ctx.global.engines.raft,
                peer.peer_id(),
                peer.region(),
                &joined,
            );
            if has_pending {
                write_export_state(&mut ctx.raft_wb, peer.peer_id(), peer.region(), &joined);
            }
        }
        self.notify_export_progress(peer, ctx, &joined);
        // Export can finish after apply stopped at a GC fence. Retry using the
        // joined state, without waiting for another entry or reading it back.
        let export_index = if joined.has_baseline() {
            joined.exported_index
        } else {
            peer.get_store().truncated_index()
        };
        peer.truncate_raft_log_to(ctx, peer.get_store().applied_index().min(export_index));
        Some((joined, incoming_won))
    }

    pub(crate) fn broadcast_raft_log_export_state(
        &mut self,
        peer: &mut Peer,
        ctx: &mut RaftContext,
        state: RegionExportState,
    ) -> bool {
        let Some((state, true)) = self.install_raft_log_export_state(peer, ctx, state) else {
            return false;
        };
        let data = encode_raft_log_export_state(&state);
        let trans = if ctx.worker_type == WorkerType::Idle {
            &mut ctx.global.trans_idle
        } else {
            &mut ctx.global.trans
        };
        for target in peer
            .region()
            .get_peers()
            .iter()
            .filter(|target| target.id != peer.peer_id())
        {
            let mut msg = peer.prepare_raft_message();
            msg.set_to_peer(target.clone());
            // Make old nodes drop this as an extra message instead of stepping the
            // empty inner message as MsgHup and starting an election.
            let mut extra_msg = ExtraMessage::default();
            extra_msg.set_type(ExtraMessageType::MsgPreLoadRegionResponse);
            msg.set_extra_msg(extra_msg);
            msg.set_extra_ctx(data.clone());
            match trans.send(msg) {
                Ok(()) => NATIVE_BR_RAFT_LOG_EXPORT_RAFT_MESSAGE_COUNTER.inc(),
                Err(err) => {
                    error!("failed to propagate raft log export state";
                        "tag" => peer.tag(), "target" => ?target, "err" => ?err);
                }
            }
        }
        true
    }

    pub(crate) fn on_raft_log_export_state(
        &mut self,
        peer: &mut Peer,
        ctx: &mut RaftContext,
        msg: &RaftMessage,
    ) {
        let Ok(state) = protobuf::parse_from_bytes::<RegionExportState>(
            &msg.extra_ctx[RAFT_LOG_EXPORT_STATE_PREFIX.len()..],
        ) else {
            return;
        };
        self.install_raft_log_export_state(peer, ctx, state);
    }

    pub(crate) fn accept_transfer(
        &mut self,
        peer: &mut Peer,
        ctx: &mut RaftContext,
        data: &[u8],
    ) -> bool {
        if !peer.export_control().is_running() || !data.starts_with(RAFT_LOG_EXPORT_STATE_PREFIX) {
            return true;
        }
        let Ok(state) = protobuf::parse_from_bytes(&data[RAFT_LOG_EXPORT_STATE_PREFIX.len()..])
        else {
            return false;
        };
        self.install_raft_log_export_state(peer, ctx, state)
            .is_some()
    }
}

impl PeerFsm {
    pub(crate) fn handle_raft_ready(
        &mut self,
        ctx: &mut RaftContext,
        store_meta: Option<&mut StoreMeta>,
    ) {
        self.peer
            .handle_raft_ready(ctx, store_meta, &mut self.export);
        self.export.advance(&mut self.peer, ctx);
    }

    pub(crate) fn destroy_export(&mut self, ctx: &mut RaftContext) {
        ctx.export_batch
            .clear(self.peer.region_id, self.peer.peer_id());
        self.export.fail_log_export(
            &self.peer,
            ctx,
            crate::Error::RegionNotFound(self.peer.region_id, None),
        );
    }
}

impl Peer {
    /// Export control from this Peer's preprocessed shard metadata.
    pub fn export_control(&self) -> ExportControl {
        self.get_store()
            .shard_meta
            .as_ref()
            .map(ExportControl::from_meta)
            .unwrap_or_default()
    }

    pub(crate) fn export_fence(&self, raft: &rfengine::RfEngine) -> u64 {
        if !self.export_control().is_running() {
            return u64::MAX;
        }
        let truncated_index = self.get_store().truncated_index();
        load_ready_export_state(raft, self.peer_id(), truncated_index)
            .map_or(truncated_index, |state| state.exported_index)
    }

    pub(crate) fn export_transfer_state(&self, ctx: &RaftContext) -> Option<Vec<u8>> {
        let control = self.export_control();
        load_export_state(&ctx.global.engines.raft, self.peer_id())
            .filter(|state| control.accepts(state))
            .map(|state| encode_raft_log_export_state(&state))
    }
}

impl PreprocessContext<'_> {
    /// Clear progress in the same batch as the control change, including
    /// replay.
    pub(crate) fn clear_export_state(&mut self, peer_id: u64, meta: &ShardMeta) {
        self.raft_wb.set_state(
            peer_id,
            meta.id,
            meta.range.keyspace_id,
            RAFT_LOG_EXPORT_STATE_KEY,
            &[],
        );
        if let PreprocessScene::Online { export_batch, .. } = &mut self.scene {
            export_batch.clear(meta.id, peer_id);
        }
    }
}

/// Join snapshot progress with the state saved before clearing Peer metadata.
pub(crate) fn restore_export_state(
    ctx: &mut RaftContext,
    peer_id: u64,
    region: &kvproto::metapb::Region,
    meta: &ShardMeta,
    index: u64,
    previous: Option<RegionExportState>,
) {
    let control = ExportControl::from_meta(meta);
    if !control.is_running() {
        ctx.raft_wb.set_state(
            peer_id,
            region.id,
            meta.range.keyspace_id,
            RAFT_LOG_EXPORT_STATE_KEY,
            &[],
        );
        ctx.export_batch.clear(region.id, peer_id);
        return;
    }
    let mut state = RegionExportState::new();
    state.exported_index = index;
    state.generation = control.generation;
    if let Some(previous) = previous.filter(|state| control.accepts(state)) {
        state = join_export_states(&previous, &state);
    }
    write_export_state(&mut ctx.raft_wb, peer_id, region, &state);
    ctx.export_batch.changes.record(region.id, peer_id, &state);
}

fn encode_raft_log_export_state(state: &RegionExportState) -> Vec<u8> {
    let state = state.write_to_bytes().unwrap();
    let mut data = Vec::with_capacity(RAFT_LOG_EXPORT_STATE_PREFIX.len() + state.len());
    data.extend_from_slice(RAFT_LOG_EXPORT_STATE_PREFIX);
    data.extend_from_slice(&state);
    data
}

/// The incremental contribution of one completed publication.
pub struct Published {
    pub segment_id: u64,
    pub exported_index: u64,
    pub new_file_deps: Vec<FileDependency>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ExportCursor {
    pub generation: u64,
    pub epoch_version: u64,
    pub exported_index: u64,
}

impl ExportCursor {
    fn from_state(state: &RegionExportState) -> Option<Self> {
        state.baseline.as_ref().map(|baseline| {
            let (region, _) = decode_snap_data(&baseline.snapshot_data)
                .expect("export baseline contains a Raft snapshot");
            Self {
                generation: state.generation,
                epoch_version: region.get_region_epoch().version,
                exported_index: state.exported_index,
            }
        })
    }
}

/// Output accumulated by one raft worker, delivered only after its writes.
#[derive(Default)]
pub struct ExportBatch {
    advances: Vec<ExportAdvance>,
    changes: ExportStateChanges,
}

impl ExportBatch {
    fn complete(&mut self, callback: Callback<Result<()>>, result: Result<()>) {
        self.changes
            .callbacks
            .push(Box::new(move |()| callback(result)));
    }

    pub(crate) fn clear(&mut self, region_id: u64, peer_id: u64) {
        self.changes.progress.push((region_id, peer_id, None));
        self.advances.retain(|advance| advance.peer_id != peer_id);
    }

    pub(crate) fn notify(&mut self, scheduler: &RaftLogExportScheduler) {
        if !self.changes.progress.is_empty() || !self.changes.callbacks.is_empty() {
            let changes = std::mem::take(&mut self.changes);
            if let Err(err) = scheduler.schedule_force(RaftLogExportTask::StatesUpdated(changes)) {
                error!("failed to notify export state changes"; "err" => ?err);
            }
        }
        for advance in self.advances.drain(..) {
            if let Err(err) = scheduler.schedule_force(RaftLogExportTask::Advance(advance)) {
                error!("failed to schedule raft log export"; "err" => ?err);
            }
        }
    }
}

#[derive(Default)]
pub(crate) struct ExportStateChanges {
    pub progress: Vec<(u64, u64, Option<ExportCursor>)>,
    pub callbacks: Vec<Callback<()>>,
}

impl ExportStateChanges {
    fn record(&mut self, region_id: u64, peer_id: u64, state: &RegionExportState) {
        self.progress
            .push((region_id, peer_id, ExportCursor::from_state(state)));
    }
}

pub(crate) fn load_export_state(
    raft: &rfengine::RfEngine,
    peer_id: u64,
) -> Option<RegionExportState> {
    let data = raft.get_state(peer_id, RAFT_LOG_EXPORT_STATE_KEY)?;
    decode_export_state(&data)
}

fn decode_export_state(data: &[u8]) -> Option<RegionExportState> {
    if data.is_empty() {
        return None;
    }
    Some(protobuf::parse_from_bytes(data).expect("rfstore writes valid export state"))
}

pub(crate) fn current_export_state(ctx: &RaftContext, peer_id: u64) -> Option<RegionExportState> {
    if let Some(data) = ctx.raft_wb.get_state(peer_id, RAFT_LOG_EXPORT_STATE_KEY) {
        return decode_export_state(data);
    }
    load_export_state(&ctx.global.engines.raft, peer_id)
}

/// Loads a usable export state covering at least `min_index`.
pub fn load_ready_export_state(
    raft: &rfengine::RfEngine,
    peer_id: u64,
    min_index: u64,
) -> Option<RegionExportState> {
    let control = ExportControl::load(raft, peer_id);
    load_export_state(raft, peer_id).filter(|state| {
        control.accepts(state) && state.has_baseline() && state.exported_index >= min_index
    })
}

/// Joins two replicas of the same Raft group's committed-log export state.
fn join_export_states(left: &RegionExportState, right: &RegionExportState) -> RegionExportState {
    let left_position = (left.exported_index, left.get_baseline().index);
    let right_position = (right.exported_index, right.get_baseline().index);
    if left_position < right_position {
        right.clone()
    } else {
        left.clone()
    }
}

fn write_export_state(
    wb: &mut rfengine::WriteBatch,
    peer_id: u64,
    region: &kvproto::metapb::Region,
    state: &RegionExportState,
) {
    let keyspace_id = ApiV2::get_u32_keyspace_id_by_key(&region.start_key).unwrap_or_default();
    wb.set_state(
        peer_id,
        region.id,
        keyspace_id,
        RAFT_LOG_EXPORT_STATE_KEY,
        &state.write_to_bytes().unwrap(),
    );
}

fn apply_export_state(
    raft: &rfengine::RfEngine,
    peer_id: u64,
    region: &kvproto::metapb::Region,
    state: &RegionExportState,
) {
    let mut wb = rfengine::WriteBatch::new();
    write_export_state(&mut wb, peer_id, region, state);
    let timer = NATIVE_BR_RAFT_LOG_EXPORT_RFENGINE_WRITE_DURATION_SECONDS.start_timer();
    raft.apply(&wb);
    timer.observe_duration();
}
