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
        NATIVE_BR_RAFT_LOG_EXPORT_RAFT_MESSAGE_COUNTER,
        NATIVE_BR_RAFT_LOG_EXPORT_RFENGINE_WRITE_DURATION_SECONDS,
    },
    peer::{PreprocessContext, PreprocessScene},
    peer_storage::{RAFT_LOG_EXPORT_STATE_KEY, decode_snap_data},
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

    /// Schedule export after Ready processing using only a durable commit
    /// boundary.
    fn advance(&mut self, peer: &Peer, ctx: &mut RaftContext) {
        let pending_advance = std::mem::take(&mut self.pending_advance);
        if self.waiters.is_empty() && (!pending_advance || !peer.is_leader()) {
            return;
        }
        let control = peer.export_control();
        if !control.is_running() {
            self.fail_log_export(peer, &mut ctx.export_batch, "export is stopped");
            return;
        }
        if !pending_advance {
            return;
        }
        let current = current_export_state(ctx, peer.peer_id());
        if let Some(state) = &current {
            self.on_progress(&mut ctx.export_batch, state);
        }
        let Some(meta) = peer.get_store().shard_meta.as_ref() else {
            return;
        };
        let commit_index = peer.durable_commit_index;
        let cursor = current
            .as_ref()
            .filter(|state| control.accepts(state))
            .and_then(ExportCursor::from_state)
            .filter(|cursor| cursor.epoch_version == meta.ver);
        if cursor.is_none()
            && (!meta.initial_flushed()
                || meta.seq > commit_index
                || meta.data_sequence > commit_index)
        {
            self.fail_log_export(
                peer,
                &mut ctx.export_batch,
                "export baseline metadata is not durable and initial-flushed",
            );
            return;
        }
        if let Some(state) = current.as_ref() {
            ctx.export_batch
                .changes
                .record(peer.region_id, peer.peer_id(), state);
        }
        ctx.export_batch.advances.push(ExportAdvance {
            region_id: peer.region_id,
            peer_id: peer.peer_id(),
            generation: control.generation,
            cursor,
            commit_index,
            flush: !self.waiters.is_empty(),
        });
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
        let current = current_export_state(ctx, self.peer_id());
        let mut state = RegionExportState::new();
        state.generation = generation;
        state.exported_index = update.exported_index;
        state.end_segment_id = update.segment_id;
        state.dependency_objects = update.new_file_deps.into();
        if let Some((baseline, base_segment_id)) = update.prologue {
            state.set_baseline(baseline);
            state.base_segment_id = base_segment_id;
        }
        if let Some(current) = current {
            let previous = current.clone();
            join_export_state(&mut state, current);
            if state == previous {
                return;
            }
        }
        if !state.has_baseline() || state.exported_index < self.get_store().truncated_index() {
            return;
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
        let mut state = state;
        if let Some(current) = current_export_state(ctx, self.peer_id()) {
            let previous = current.clone();
            join_export_state(&mut state, current);
            if state == previous {
                return true;
            }
        }
        // A publication or gossip message queued before snapshot restore must
        // not reinstall progress that cannot cover the current truncation.
        if !state.has_baseline() || state.exported_index < self.get_store().truncated_index() {
            return true;
        }
        self.install_export_state(ctx, &state, export);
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
        self.export.advance(&self.peer, ctx);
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

/// Retain published progress only when it covers the received snapshot.
/// A snapshot is not evidence that its entries were exported. Otherwise the
/// exporter must generate a complete prologue from the restored metadata.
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
    let previous = previous.filter(|state| {
        control.accepts(state) && state.has_baseline() && state.exported_index >= index
    });
    if let Some(state) = previous {
        write_export_state(&mut ctx.raft_wb, peer_id, region, &state);
        ctx.export_batch.changes.record(region.id, peer_id, &state);
        return;
    }
    ctx.raft_wb.set_state(
        peer_id,
        region.id,
        meta.range.keyspace_id,
        RAFT_LOG_EXPORT_STATE_KEY,
        &[],
    );
    ctx.export_batch.clear(region.id, peer_id);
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
    /// Initial snapshot and its segment filter lower bound, generated together.
    pub prologue: Option<(RaftLogBaseline, u64)>,
    pub segment_id: u64,
    pub exported_index: u64,
    pub new_file_deps: Vec<FileDependency>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ExportCursor {
    pub generation: u64,
    pub epoch_version: u64,
    pub initial_snapshot_index: u64,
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
                initial_snapshot_index: baseline.index,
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

/// Select the baseline with its scan start, and retain only later file
/// references.
fn join_export_state(state: &mut RegionExportState, mut other: RegionExportState) {
    // Ties choose one complete prologue deterministically, without combining
    // a snapshot payload with another prologue's segment bound.
    let order = other
        .get_baseline()
        .index
        .cmp(&state.get_baseline().index)
        .then_with(|| state.base_segment_id.cmp(&other.base_segment_id))
        .then_with(|| {
            other
                .get_baseline()
                .snapshot_data
                .cmp(&state.get_baseline().snapshot_data)
        });
    let take_other = other.has_baseline() && (!state.has_baseline() || order.is_gt());
    if take_other {
        state.set_baseline(other.take_baseline());
        state.base_segment_id = other.base_segment_id;
    }
    state.exported_index = state.exported_index.max(other.exported_index);
    state.end_segment_id = state.end_segment_id.max(other.end_segment_id);
    let baseline_index = state.get_baseline().index;
    let mut dependencies = std::collections::BTreeMap::<_, FileDependency>::new();
    for dep in state
        .take_dependency_objects()
        .into_iter()
        .chain(other.take_dependency_objects().into_iter())
        .filter(|dep| dep.index > baseline_index)
    {
        match dependencies.entry((dep.file_type, dep.file_id)) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(dep);
            }
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                let current = entry.get_mut();
                current.index = current.index.max(dep.index);
            }
        }
    }
    state.dependency_objects = dependencies.into_values().collect();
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
