// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Export state belongs to rfstore. The exporter receives only its log cursor.

use api_version::ApiV2;
use protobuf::Message;
use rfenginepb::{FileDependency, RegionExportState};
use tikv_util::callback::Callback;

use super::{
    CommittedLogBackupRegion, Peer, RaftContext,
    export_control::ExportControl,
    metrics::NATIVE_BR_RAFT_LOG_EXPORT_RFENGINE_WRITE_DURATION_SECONDS,
    peer_storage::{RAFT_LOG_EXPORT_STATE_KEY, decode_snap_data},
};
use crate::Result;

impl Peer {
    /// Register a backup target on rfstore. Only the post-write notification
    /// executes its completion callback.
    pub(crate) fn request_log_export(
        &mut self,
        ctx: &mut RaftContext,
        requested: CommittedLogBackupRegion,
        callback: Callback<Result<rfenginepb::RegionExport>>,
    ) {
        let raft = ctx.global.engines.raft.clone();
        let peer_id = self.peer_id();
        let region_id = self.region_id;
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
        if !requested.matches(self.region()) {
            let error = crate::Error::EpochNotMatch(
                format!("requested {requested:?}"),
                vec![self.region().clone()],
            );
            ctx.export_state_changes
                .callbacks
                .push(Box::new(move |()| callback(Err(error))));
            return;
        }
        if !self.export_control().is_running() {
            let error = crate::Error::ExportNotReady {
                region_id: self.region_id,
                peer_id,
                message: "export is stopped".to_owned(),
            };
            ctx.export_state_changes
                .callbacks
                .push(Box::new(move |()| callback(Err(error))));
            return;
        }
        let index = self.get_store().commit_index();
        self.export_waiters.push((index, callback));
        if let Some(state) = current_export_state(ctx, peer_id) {
            self.notify_export_progress(ctx, &state);
        }
        if !self.export_waiters.is_empty() {
            self.schedule_export_advance(ctx);
        }
    }

    pub(crate) fn notify_export_progress(
        &mut self,
        ctx: &mut RaftContext,
        state: &RegionExportState,
    ) {
        ctx.export_state_changes
            .record(self.region_id, self.peer_id(), state);
        if !state.has_baseline() {
            return;
        }
        let mut waiting = Vec::new();
        for (index, callback) in self.export_waiters.drain(..) {
            if index <= state.exported_index {
                ctx.export_state_changes
                    .callbacks
                    .push(Box::new(move |()| callback(Ok(()))));
            } else {
                waiting.push((index, callback));
            }
        }
        self.export_waiters = waiting;
    }

    pub(crate) fn fail_log_export(&mut self, ctx: &mut RaftContext, error: crate::Error) {
        let message = error.to_string();
        for (_, callback) in self.export_waiters.drain(..) {
            let error = crate::Error::ExportNotReady {
                region_id: self.region_id,
                peer_id: self.peer.id,
                message: message.clone(),
            };
            ctx.export_state_changes
                .callbacks
                .push(Box::new(move |()| callback(Err(error))));
        }
    }

    /// Apply an export delta to the authoritative current state.
    pub(crate) fn apply_export_update(
        &mut self,
        ctx: &mut RaftContext,
        generation: u64,
        update: ExportStateUpdate,
    ) {
        let control = self.export_control();
        if !control.is_running() || control.generation != generation {
            return;
        }
        let state = match update {
            ExportStateUpdate::NewBase { new_base_state } => new_base_state,
            ExportStateUpdate::Published {
                segment_id,
                exported_index,
                new_file_deps,
            } => {
                let current = current_export_state(ctx, self.peer_id());
                let mut state = current.unwrap_or_default();
                if exported_index > state.exported_index {
                    state.generation = generation;
                    state.exported_index = exported_index;
                    if segment_id != 0 {
                        state.base_segment_id = if state.base_segment_id == 0 {
                            segment_id
                        } else {
                            state.base_segment_id.min(segment_id)
                        };
                        state.end_segment_id = state.end_segment_id.max(segment_id);
                    }
                    let mut deps: std::collections::BTreeSet<_> = state
                        .dependency_objects
                        .iter()
                        .map(|dep| (dep.file_type, dep.file_id))
                        .collect();
                    for dep in new_file_deps {
                        if deps.insert((dep.file_type, dep.file_id)) {
                            state.dependency_objects.push(dep);
                        }
                    }
                }
                state
            }
        };
        self.broadcast_raft_log_export_state(ctx, state);
    }
}

/// A completed export's contribution to the Region's state.
pub enum ExportStateUpdate {
    NewBase {
        new_base_state: RegionExportState,
    },
    Published {
        segment_id: u64,
        exported_index: u64,
        new_file_deps: Vec<FileDependency>,
    },
}

/// The identity of an export cursor; no baseline or historical dependencies
/// are retained by the exporter.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ExportCursor {
    pub generation: u64,
    pub epoch_version: u64,
    pub exported_index: u64,
}

/// Changes become observable to callbacks after rfstore finishes its write
/// batch.
#[derive(Default)]
pub struct ExportStateChanges {
    pub(crate) progress: Vec<(u64, u64, Option<ExportCursor>)>,
    pub(crate) callbacks: Vec<Callback<()>>,
}

impl ExportStateChanges {
    pub(crate) fn record(&mut self, region_id: u64, peer_id: u64, state: &RegionExportState) {
        let cursor = state.baseline.as_ref().map(|baseline| {
            let (region, _) = decode_snap_data(&baseline.snapshot_data)
                .expect("export baseline contains a Raft snapshot");
            ExportCursor {
                generation: state.generation,
                epoch_version: region.get_region_epoch().version,
                exported_index: state.exported_index,
            }
        });
        self.progress.push((region_id, peer_id, cursor));
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.progress.is_empty() && self.callbacks.is_empty()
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
    load_export_state(raft, peer_id)
        .filter(|state| control.accepts(state) && export_state_is_ready(state, min_index))
}

/// Joins two replicas of the same Raft group's committed-log export state.
pub(crate) fn join_export_states(
    left: &RegionExportState,
    right: &RegionExportState,
) -> RegionExportState {
    let left_position = (left.exported_index, left.get_baseline().index);
    let right_position = (right.exported_index, right.get_baseline().index);
    if left_position < right_position {
        right.clone()
    } else {
        left.clone()
    }
}

/// Returns whether a state can fence Raft-log GC or serve a backup through
/// `min_index`.
pub(crate) fn export_state_is_ready(state: &RegionExportState, min_index: u64) -> bool {
    state.has_baseline() && state.exported_index >= min_index
}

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

pub(crate) fn apply_export_state(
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
