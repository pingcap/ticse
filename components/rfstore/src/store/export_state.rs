// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Peer export policy and post-write batch delivery belong to rfstore.

use api_version::ApiV2;
use kvengine::ShardMeta;
use kvproto::raft_serverpb::{ExtraMessage, ExtraMessageType};
use protobuf::Message;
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

/// Per-Peer export scheduling and backup targets. Reads Peer metadata to
/// prepare work, but neither mutates the Peer nor installs or propagates export
/// state.
#[derive(Default)]
pub(crate) struct ExportContext {
    waiters: Vec<(u64, Callback<Result<()>>)>,
    pending_advance: bool,
}

impl ExportContext {
    /// Reconsider export after Raft progress or a role change.
    pub fn schedule(&mut self) {
        self.pending_advance = true;
    }

    /// Prepare work after Ready processing, using the current preprocessed
    /// metadata and only a durable commit boundary. Return a new baseline, if
    /// needed, for the Peer to install before this batch is delivered.
    fn advance(&mut self, peer: &Peer, ctx: &mut RaftContext) -> Option<RegionExportState> {
        let pending_advance = std::mem::take(&mut self.pending_advance);
        if self.waiters.is_empty() && (!pending_advance || !peer.is_leader()) {
            return None;
        }
        let control = peer.export_control();
        if !control.is_running() {
            self.fail_log_export(peer, &mut ctx.export_batch, "export is stopped");
            return None;
        }
        if !pending_advance {
            return None;
        }
        let current = current_export_state(ctx, peer.peer_id());
        if let Some(state) = &current {
            self.on_progress(&mut ctx.export_batch, state);
        }
        let meta = peer.get_store().shard_meta.as_ref()?;
        let commit_index = peer.durable_commit_index;
        let generation = control.generation;
        let mut new_base = None;
        let cursor = current
            .as_ref()
            .and_then(ExportCursor::from_state)
            .filter(|cursor| cursor.generation == generation && cursor.epoch_version == meta.ver);
        let cursor = match cursor {
            Some(cursor) => cursor,
            None => {
                if !meta.initial_flushed()
                    || meta.seq > commit_index
                    || meta.data_sequence > commit_index
                {
                    self.fail_log_export(
                        peer,
                        &mut ctx.export_batch,
                        "export baseline metadata is not durable and initial-flushed",
                    );
                    return None;
                }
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
                if current.as_ref().is_none_or(|current| {
                    export_state_position(current) < export_state_position(&state)
                }) {
                    new_base = Some(state);
                }
                cursor
            }
        };
        if let Some(state) = current.as_ref().filter(|_| new_base.is_none()) {
            ctx.export_batch
                .changes
                .record(peer.region_id, peer.peer_id(), state);
        }
        ctx.export_batch.advances.push(ExportAdvance {
            region_id: peer.region_id,
            peer_id: peer.peer_id(),
            cursor,
            commit_index,
            flush: !self.waiters.is_empty(),
        });
        new_base
    }

    /// Register a backup target on rfstore. Only the post-write notification
    /// executes its completion callback.
    pub(crate) fn request_log_export(
        &mut self,
        peer: &Peer,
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
        let index = peer.get_store().commit_index();
        self.waiters.push((index, callback));
        self.schedule();
    }

    fn on_progress(&mut self, batch: &mut ExportBatch, state: &RegionExportState) {
        if !state.has_baseline() {
            return;
        }
        for (_, callback) in self
            .waiters
            .extract_if(.., |(index, _)| *index <= state.exported_index)
        {
            batch.complete(callback, Ok(()));
        }
    }

    pub(crate) fn fail_log_export(
        &mut self,
        peer: &Peer,
        batch: &mut ExportBatch,
        error: impl ToString,
    ) {
        let message = error.to_string();
        for (_, callback) in self.waiters.drain(..) {
            let error = crate::Error::ExportNotReady {
                region_id: peer.region_id,
                peer_id: peer.peer.id,
                message: message.clone(),
            };
            batch.complete(callback, Err(error));
        }
    }
}

impl Peer {
    /// Apply only the new files and progress reported by the publisher.
    pub(crate) fn apply_export_update(
        &mut self,
        ctx: &mut RaftContext,
        generation: u64,
        update: Published,
        export: &mut ExportContext,
    ) {
        let control = self.export_control();
        if !control.is_running() || control.generation != generation {
            return;
        }
        let mut state = current_export_state(ctx, self.peer_id()).unwrap_or_default();
        if update.exported_index <= state.exported_index {
            return;
        }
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
        self.install_export_state(ctx, &state, export);
        self.broadcast_export_state(ctx, &state);
    }

    /// Install an already selected state. Selection and publication delta
    /// application read the previous state once, before reaching this method.
    fn install_export_state(
        &mut self,
        ctx: &mut RaftContext,
        state: &RegionExportState,
        export: &mut ExportContext,
    ) {
        apply_export_state(
            &ctx.global.engines.raft,
            self.peer_id(),
            self.region(),
            state,
        );
        if ctx
            .raft_wb
            .get_state(self.peer_id(), RAFT_LOG_EXPORT_STATE_KEY)
            .is_some()
        {
            write_export_state(&mut ctx.raft_wb, self.peer_id(), self.region(), state);
        }
        ctx.export_batch
            .changes
            .record(self.region_id, self.peer_id(), state);
        export.on_progress(&mut ctx.export_batch, state);
        // Export can finish after apply stopped at a GC fence. Retry using the
        // joined state, without waiting for another entry or reading it back.
        let export_index = if state.has_baseline() {
            state.exported_index
        } else {
            self.get_store().truncated_index()
        };
        self.truncate_raft_log_to(
            ctx,
            self.get_store().applied_index().min(export_index),
            Some(state),
        );
    }

    fn broadcast_export_state(&self, ctx: &mut RaftContext, state: &RegionExportState) {
        let data = encode_raft_log_export_state(state);
        let trans = if ctx.worker_type == WorkerType::Idle {
            &mut ctx.global.trans_idle
        } else {
            &mut ctx.global.trans
        };
        for target in self
            .region()
            .get_peers()
            .iter()
            .filter(|target| target.id != self.peer_id())
        {
            let mut msg = self.prepare_raft_message();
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
                        "tag" => self.tag(), "target" => ?target, "err" => ?err);
                }
            }
        }
    }

    /// Join progress received from another replica, including leader transfer.
    pub(crate) fn on_raft_log_export_state(
        &mut self,
        ctx: &mut RaftContext,
        data: &[u8],
        export: &mut ExportContext,
    ) -> bool {
        let Ok(state) = protobuf::parse_from_bytes::<RegionExportState>(
            &data[RAFT_LOG_EXPORT_STATE_PREFIX.len()..],
        ) else {
            return false;
        };
        if !self.export_control().accepts(&state) {
            return false;
        }
        if current_export_state(ctx, self.peer_id())
            .is_none_or(|current| export_state_position(&current) < export_state_position(&state))
        {
            self.install_export_state(ctx, &state, export);
        }
        true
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
        if let Some(state) = self.export.advance(&self.peer, ctx) {
            self.peer
                .install_export_state(ctx, &state, &mut self.export);
            self.peer.broadcast_export_state(ctx, &state);
        }
    }

    pub(crate) fn destroy_export(&mut self, ctx: &mut RaftContext) {
        ctx.export_batch
            .clear(self.peer.region_id, self.peer.peer_id());
        self.export.fail_log_export(
            &self.peer,
            &mut ctx.export_batch,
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

    pub(crate) fn export_fence(&self, state: Option<&RegionExportState>) -> u64 {
        if !self.export_control().is_running() {
            return u64::MAX;
        }
        let truncated_index = self.get_store().truncated_index();
        state
            .filter(|state| state.has_baseline())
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
        state = std::cmp::max_by_key(state, previous, export_state_position);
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

fn export_state_position(state: &RegionExportState) -> (u64, u64) {
    (state.exported_index, state.get_baseline().index)
}

/// Save the selected state in a Raft batch, including the batch that truncates
/// the logs covered by it.
pub(crate) fn write_export_state(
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
