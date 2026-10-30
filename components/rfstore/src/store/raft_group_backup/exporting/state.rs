// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Peer export policy and post-write batch delivery belong to rfstore.

use std::collections::HashSet;

use api_version::ApiV2;
use kvengine::ShardMeta;
use kvproto::{
    metapb::Region,
    raft_serverpb::{ExtraMessage, ExtraMessageType},
};
use protobuf::{Message, ProtobufEnum};
use rfenginepb::{FileDependency, InitialSnapshot, RegionExportState, RegionExportStateVersion};
use tikv_util::{callback::Callback, error};

use super::{BackupRegion, Control};
use crate::{
    Result,
    store::{
        Peer, PeerFsm, RaftContext, StoreMeta,
        metrics::{
            NATIVE_BR_RAFT_LOG_EXPORT_RAFT_MESSAGE_BYTES,
            NATIVE_BR_RAFT_LOG_EXPORT_RAFT_MESSAGE_COUNTER,
            NATIVE_BR_RAFT_LOG_EXPORT_RFENGINE_WRITE_DURATION_SECONDS,
            NATIVE_BR_RAFT_LOG_EXPORT_STATE_BYTES,
        },
        peer::PreprocessContext,
        peer_storage::{RAFT_LOG_EXPORT_STATE_KEY, decode_snap_data, encode_snap_data},
        store_fsm::GlobalContext,
    },
};

pub(crate) const RAFT_LOG_EXPORT_STATE_PREFIX: &[u8] = b"RLES\x01";

/// Captures an initial-flushed Region snapshot for raft-group backup replay.
pub fn new_initial_snapshot(region: &Region, meta: &ShardMeta) -> InitialSnapshot {
    let mut snapshot = InitialSnapshot::new();
    snapshot.index = meta.data_sequence;
    snapshot.snapshot_data = encode_snap_data(region, &meta.to_change_set()).to_vec();
    crate::store::metrics::NATIVE_BR_RAFT_LOG_EXPORT_INITIAL_SNAPSHOT_COUNTER.inc();
    snapshot
}

/// Peer-local backup targets and a hint to reconsider preprocessed metadata.
#[derive(Default)]
pub(crate) struct PeerContext {
    waiters: Vec<Waiter>,
    pending_advance: bool,
}

/// Preparation is acknowledged separately so one Store request can publish all
/// of its Regions together. Dropping preparation means completion already
/// succeeded or failed, so this waiter needs no publication from the request.
struct Waiter {
    epoch_version: u64,
    index: u64,
    ready: Option<Callback<()>>,
    callback: Callback<Result<()>>,
}

impl PeerContext {
    /// Reconsider export after Raft progress or a role change.
    pub fn schedule(&mut self) {
        self.pending_advance = true;
    }

    /// Join an initial-flushed snapshot locally. Entry reads belong to
    /// publication.
    fn update_initial_snapshot(&mut self, peer: &mut Peer, ctx: &mut RaftContext) {
        if !std::mem::take(&mut self.pending_advance) {
            return;
        }
        if self.waiters.is_empty() && !peer.is_leader() {
            return;
        }
        if !peer.export_control().is_running() {
            self.fail_log_export(peer, &mut ctx.export_batch, "export is stopped");
            return;
        }
        let region = peer.get_preprocessed_region();
        let epoch_version = region.get_region_epoch().version;
        for waiter in self
            .waiters
            .extract_if(.., |waiter| waiter.epoch_version != epoch_version)
        {
            ctx.export_batch.complete(
                waiter.callback,
                Err(crate::Error::EpochNotMatch(
                    "region changed during export".to_owned(),
                    vec![region.clone()],
                )),
            );
        }
        let current = current_export_state(ctx, peer.peer_id())
            .filter(|state| state.epoch_version == epoch_version);
        if let Some(state) = &current {
            self.on_progress(&mut ctx.export_batch, state);
        }
        // Running export control implies that the shard metadata exists.
        let meta = peer.get_store().shard_meta.as_ref().unwrap();
        let renew_snapshot = current.as_ref().is_none_or(|state| {
            !state.has_initial_snapshot()
                || (state.exported_index < peer.get_store().truncated_index()
                    && state.get_initial_snapshot().index < meta.data_sequence)
        });
        if renew_snapshot {
            if !meta.initial_flushed() {
                self.fail_log_export(
                    peer,
                    &mut ctx.export_batch,
                    "export initial_snapshot metadata is not initial-flushed",
                );
                return;
            }
            if meta.seq.max(meta.data_sequence) > peer.backupable_index() {
                return;
            }
            let mut state = RegionExportState::new();
            state.epoch_version = epoch_version;
            state.set_initial_snapshot(new_initial_snapshot(region, meta));
            state.exported_index = state.get_initial_snapshot().index;
            if let Some(current) = current {
                join_export_state(&mut state, current);
            }
            peer.install_export_state(ctx, &state, self);
            peer.broadcast_export_state(ctx, &state);
        }
        ctx.export_batch.requests.regions.insert(peer.region_id);
        for waiter in &mut self.waiters {
            if waiter.index > peer.backupable_index() {
                continue;
            }
            if let Some(ready) = waiter.ready.take() {
                ctx.export_batch.callbacks.push(ready);
            }
        }
    }

    /// Register a backup target on rfstore. Only the post-write notification
    /// executes its completion callback.
    pub(crate) fn request_log_export(
        &mut self,
        peer: &Peer,
        ctx: &mut RaftContext,
        requested: BackupRegion,
        ready: Callback<()>,
        callback: Callback<Result<rfenginepb::RegionExport>>,
    ) {
        let region = peer.get_preprocessed_region();
        if !requested.matches(region) {
            let error = crate::Error::EpochNotMatch(
                format!("requested {requested:?}"),
                vec![region.clone()],
            );
            ctx.export_batch.complete(callback, Err(error));
            return;
        }
        let raft = ctx.global.engines.raft.clone();
        let peer_id = peer.peer_id();
        let region_id = peer.region_id;
        let epoch_version = requested.epoch_version;
        let index = peer.get_store().commit_index();
        let callback: Callback<Result<()>> = Box::new(move |result| {
            callback(result.and_then(|()| {
                let state = load_export_state(&raft, peer_id)
                    .filter(|state| {
                        state.epoch_version == epoch_version
                            && state.has_initial_snapshot()
                            && state.exported_index >= index
                    })
                    .ok_or_else(|| crate::Error::ExportNotReady {
                        region_id,
                        peer_id,
                        message: "export state changed before completion".to_owned(),
                    })?;
                let (region, _) = decode_snap_data(&state.get_initial_snapshot().snapshot_data)?;
                let mut export = rfenginepb::RegionExport::new();
                export.region_id = region.id;
                export.epoch_version = region.get_region_epoch().version;
                export.start_key = region.start_key;
                export.end_key = region.end_key;
                export.set_state(state);
                Ok(export)
            }));
        });
        self.waiters.push(Waiter {
            epoch_version,
            index,
            ready: Some(ready),
            callback,
        });
        self.schedule();
    }

    fn on_progress(&mut self, batch: &mut Batch, state: &RegionExportState) {
        if !state.has_initial_snapshot() {
            return;
        }
        for waiter in self.waiters.extract_if(.., |waiter| {
            waiter.epoch_version == state.epoch_version && waiter.index <= state.exported_index
        }) {
            batch.complete(waiter.callback, Ok(()));
        }
    }

    pub(crate) fn fail_log_export(&mut self, peer: &Peer, batch: &mut Batch, error: impl ToString) {
        let message = error.to_string();
        for waiter in self.waiters.drain(..) {
            let error = crate::Error::ExportNotReady {
                region_id: peer.region_id,
                peer_id: peer.peer.id,
                message: message.clone(),
            };
            batch.complete(waiter.callback, Err(error));
        }
    }
}

impl Peer {
    /// Refreshes the snapshot without flushing data or discarding exported
    /// logs. Metadata already covered by the installed snapshot is a
    /// successful no-op.
    pub(crate) fn rotate_initial_snapshot(
        &mut self,
        ctx: &mut RaftContext,
        requested: &BackupRegion,
        export: &mut PeerContext,
    ) -> Result<()> {
        let region = self.get_preprocessed_region();
        if !requested.matches(region) {
            return Err(crate::Error::EpochNotMatch(
                format!("requested {requested:?}"),
                vec![region.clone()],
            ));
        }
        if !self.export_control().is_running() {
            return Err(tikv_util::box_err!("export is stopped"));
        }
        let meta = self.get_store().shard_meta.as_ref().unwrap();
        if !meta.initial_flushed() {
            return Err(crate::Error::ExportNotReady {
                region_id: self.region_id,
                peer_id: self.peer_id(),
                message: "export initial_snapshot metadata is not initial-flushed".to_owned(),
            });
        }
        if meta.seq.max(meta.data_sequence) > self.backupable_index() {
            return Err(crate::Error::ExportNotReady {
                region_id: self.region_id,
                peer_id: self.peer_id(),
                message: "export initial_snapshot metadata is not preprocessed".to_owned(),
            });
        }
        let mut state = RegionExportState::new();
        state.epoch_version = region.get_region_epoch().version;
        state.set_initial_snapshot(new_initial_snapshot(region, meta));
        state.exported_index = state.get_initial_snapshot().index;
        state.version = RegionExportStateVersion::V1;
        if let Some(current) = current_export_state(ctx, self.peer_id()) {
            let previous = current.clone();
            join_export_state(&mut state, current);
            if state == previous {
                return Ok(());
            }
        }
        self.install_export_state(ctx, &state, export);
        self.broadcast_export_state(ctx, &state);
        Ok(())
    }

    /// Apply only the new files and progress reported by the publisher.
    pub(crate) fn apply_export_update(
        &mut self,
        ctx: &mut RaftContext,
        update: Published,
        export: &mut PeerContext,
    ) {
        let mut state = RegionExportState {
            epoch_version: update.epoch_version,
            exported_index: update.exported_index,
            dependency_objects: update.new_file_deps.into(),
            version: RegionExportStateVersion::V1,
            ..Default::default()
        };
        if self.join_export_update(ctx, &mut state, export) {
            self.broadcast_export_state(ctx, &state);
        }
    }

    /// Joins an incoming contribution and returns whether it installed new
    /// progress.
    fn join_export_update(
        &mut self,
        ctx: &mut RaftContext,
        state: &mut RegionExportState,
        export: &mut PeerContext,
    ) -> bool {
        if !self.export_control().is_running()
            || state.epoch_version != self.get_preprocessed_region().get_region_epoch().version
        {
            return false;
        }
        if let Some(current) = current_export_state(ctx, self.peer_id()) {
            let previous = current.clone();
            join_export_state(state, current);
            if *state == previous {
                return false;
            }
        }
        // Snapshot restore can truncate past an already queued publication.
        if !state.has_initial_snapshot()
            || state.exported_index < self.get_store().truncated_index()
        {
            return false;
        }
        self.install_export_state(ctx, state, export);
        true
    }

    /// Install an already selected state. Selection and publication delta
    /// application read the previous state once, before reaching this method.
    fn install_export_state(
        &mut self,
        ctx: &mut RaftContext,
        state: &RegionExportState,
        export: &mut PeerContext,
    ) {
        apply_export_state(
            &ctx.global.engines.raft,
            self.peer_id(),
            self.get_preprocessed_region(),
            state,
        );
        if ctx
            .raft_wb
            .get_state(self.peer_id(), RAFT_LOG_EXPORT_STATE_KEY)
            .is_some()
        {
            write_export_state(
                &mut ctx.raft_wb,
                self.peer_id(),
                self.get_preprocessed_region(),
                state,
            );
        }
        export.on_progress(&mut ctx.export_batch, state);
        // Export can finish after apply stopped at a GC fence. Retry using the
        // joined state, without waiting for another entry or reading it back.
        self.truncate_raft_log_to(
            ctx,
            self.get_store().applied_index().min(state.exported_index),
            Some(state),
        );
    }

    fn broadcast_export_state(&self, ctx: &mut RaftContext, state: &RegionExportState) {
        let data = encode_raft_log_export_state(state);
        let trans = &mut ctx.global.trans;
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
            // TODO: Add a dedicated export-state message to kvproto and dispatch
            // by its type before production. MsgPreLoadRegionResponse is only a
            // temporary carrier and must not be used in production.
            extra_msg.set_type(ExtraMessageType::MsgPreLoadRegionResponse);
            msg.set_extra_msg(extra_msg);
            msg.set_extra_ctx(data.clone());
            let message_bytes = msg.compute_size() as u64;
            match trans.send(msg) {
                Ok(()) => {
                    NATIVE_BR_RAFT_LOG_EXPORT_RAFT_MESSAGE_COUNTER.inc();
                    NATIVE_BR_RAFT_LOG_EXPORT_STATE_BYTES.inc_by(data.len() as u64);
                    NATIVE_BR_RAFT_LOG_EXPORT_RAFT_MESSAGE_BYTES.inc_by(message_bytes);
                }
                Err(err) => {
                    error!("failed to propagate raft log export state";
                        "tag" => self.tag(), "target" => ?target, "err" => ?err);
                }
            }
        }
    }

    /// Join progress received through publication gossip from another replica.
    pub(crate) fn on_raft_log_export_state(
        &mut self,
        ctx: &mut RaftContext,
        data: &[u8],
        export: &mut PeerContext,
    ) {
        let Some(mut state) = decode_raft_log_export_state(data) else {
            return;
        };
        self.join_export_update(ctx, &mut state, export);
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
        self.export.update_initial_snapshot(&mut self.peer, ctx);
    }

    pub(crate) fn destroy_export(&mut self, ctx: &mut RaftContext) {
        self.export.fail_log_export(
            &self.peer,
            &mut ctx.export_batch,
            crate::Error::RegionNotFound(self.peer.region_id, None),
        );
    }
}

impl Peer {
    /// Committed prefix whose metadata and range-version changes are
    /// preprocessed. Publication reads it only after this Raft batch
    /// becomes visible in rfengine.
    pub(crate) fn backupable_index(&self) -> u64 {
        self.last_applying_idx
    }

    /// Export control from this Peer's preprocessed shard metadata.
    pub fn export_control(&self) -> Control {
        self.get_store()
            .shard_meta
            .as_ref()
            .map(Control::from_meta)
            .unwrap_or_default()
    }

    pub(crate) fn export_fence(&self, state: Option<&RegionExportState>) -> u64 {
        if !self.export_control().is_running() {
            return u64::MAX;
        }
        let truncated_index = self.get_store().truncated_index();
        state
            .filter(|state| {
                state.has_initial_snapshot()
                    && state.epoch_version
                        == self.get_preprocessed_region().get_region_epoch().version
            })
            .map_or(truncated_index, |state| state.exported_index)
    }
}

impl PreprocessContext<'_> {
    /// Starts a new export interval atomically with the Region version change.
    pub(crate) fn reset_export_state(&mut self, peer_id: u64, region: &Region) {
        let state = RegionExportState {
            epoch_version: region.get_region_epoch().version,
            ..Default::default()
        };
        write_export_state(self.raft_wb, peer_id, region, &state);
    }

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
    }
}

fn encode_raft_log_export_state(state: &RegionExportState) -> Vec<u8> {
    let state = encode_export_state(state);
    let mut data = Vec::with_capacity(RAFT_LOG_EXPORT_STATE_PREFIX.len() + state.len());
    data.extend_from_slice(RAFT_LOG_EXPORT_STATE_PREFIX);
    data.extend_from_slice(&state);
    data
}

/// Decode peer gossip, skipping versions this reader cannot interpret.
fn decode_raft_log_export_state(data: &[u8]) -> Option<RegionExportState> {
    let state: RegionExportState =
        protobuf::parse_from_bytes(&data[RAFT_LOG_EXPORT_STATE_PREFIX.len()..]).ok()?;
    let latest = RegionExportStateVersion::values().last().unwrap().value() as u64;
    let supported = state.version.value() as u64 <= latest
        && state
            .get_unknown_fields()
            .get(4)
            .is_none_or(|values| values.varint.iter().all(|version| *version <= latest));
    supported.then_some(state)
}

/// Stamp unversioned states at the shared persistence and send boundary.
/// Preserve explicit versions, including future enum values in unknown fields.
fn encode_export_state(state: &RegionExportState) -> Vec<u8> {
    if state.version != RegionExportStateVersion::Unspecified
        || state
            .get_unknown_fields()
            .get(4)
            .is_some_and(|values| !values.varint.is_empty())
    {
        return state.write_to_bytes().unwrap();
    }
    let mut state = state.clone();
    state.set_version(*RegionExportStateVersion::values().last().unwrap());
    state.write_to_bytes().unwrap()
}

// TODO: Remove Published in favor of rfenginepb::RegionExportState and reuse
// the existing join semantics for publication results and peer gossip.
/// The incremental contribution of one completed publication.
pub struct Published {
    /// Range version captured when the publication was scheduled.
    pub epoch_version: u64,
    pub exported_index: u64,
    pub new_file_deps: Vec<FileDependency>,
}

/// Store publication hints, carrying no entry data or exported progress.
#[derive(Default)]
pub(crate) struct PublicationRequests {
    pub regions: HashSet<u64>,
    pub bytes: usize,
}

impl PublicationRequests {
    pub fn extend(&mut self, other: Self) {
        self.regions.extend(other.regions);
        self.bytes = self.bytes.saturating_add(other.bytes);
    }
}

/// Output accumulated by one raft worker, delivered only after its writes.
#[derive(Default)]
pub struct Batch {
    pub(crate) requests: PublicationRequests,
    callbacks: Vec<Callback<()>>,
}

impl Batch {
    /// Delivers completion after this Raft batch's writes become visible.
    pub(crate) fn complete<T: Send + 'static>(
        &mut self,
        callback: Callback<Result<T>>,
        result: Result<T>,
    ) {
        self.callbacks.push(Box::new(move |()| callback(result)));
    }

    pub(crate) fn notify(&mut self, global: &GlobalContext) {
        if !self.callbacks.is_empty() {
            let callbacks = std::mem::take(&mut self.callbacks);
            global.engines.kv.get_dfs().get_runtime().spawn(async move {
                for callback in callbacks {
                    callback(());
                }
            });
        }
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
    if !Control::load(raft, peer_id).is_running() {
        return None;
    }
    load_export_state(raft, peer_id)
        .filter(|state| state.has_initial_snapshot() && state.exported_index >= min_index)
}

/// Joins progress within one range version. Selects the initial snapshot with
/// the larger index and retains only later file references.
fn join_export_state(state: &mut RegionExportState, mut other: RegionExportState) {
    if state.epoch_version != other.epoch_version {
        return;
    }
    if other.has_initial_snapshot()
        && (!state.has_initial_snapshot()
            || other.get_initial_snapshot().index > state.get_initial_snapshot().index)
    {
        state.set_initial_snapshot(other.take_initial_snapshot());
    }
    state.exported_index = state.exported_index.max(other.exported_index);
    let initial_snapshot_index = state.get_initial_snapshot().index;
    let mut dependencies = std::collections::BTreeMap::<_, FileDependency>::new();
    for dep in state
        .take_dependency_objects()
        .into_iter()
        .chain(other.take_dependency_objects().into_iter())
        .filter(|dep| dep.index > initial_snapshot_index)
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
        &encode_export_state(state),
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

#[cfg(test)]
mod tests {
    use std::{sync::mpsc, time::Duration};

    use kvengine::dfs::FileType;

    use super::*;
    use crate::store::{initial_region, tests::new_test_peer_env};

    fn state(
        snapshot: (u64, &[u8]),
        exported_index: u64,
        dependencies: &[(FileType, u64, u64)],
    ) -> RegionExportState {
        let mut state = RegionExportState::new();
        let region = initial_region(13, 211, 103);
        state.epoch_version = region.get_region_epoch().version;
        let mut meta = ShardMeta::default();
        meta.id = region.id;
        meta.ver = region.get_region_epoch().version;
        meta.seq = snapshot.0;
        meta.data_sequence = snapshot.0;
        meta.set_property("join-test", snapshot.1);
        state.set_initial_snapshot(new_initial_snapshot(&region, &meta));
        state.exported_index = exported_index;
        state.dependency_objects = dependencies
            .iter()
            .map(|&(file_type, file_id, index)| FileDependency {
                file_type: file_type as u32,
                file_id,
                index,
                ..Default::default()
            })
            .collect();
        state
    }

    fn assert_state(mut actual: RegionExportState, mut expected: RegionExportState) {
        for state in [&mut actual, &mut expected] {
            state
                .dependency_objects
                .sort_by_key(|dep| (dep.file_type, dep.file_id));
        }
        assert_eq!(actual, expected);
    }

    fn request_export(
        peer: &Peer,
        ctx: &mut RaftContext,
        export: &mut PeerContext,
        requested: BackupRegion,
    ) -> mpsc::Receiver<Result<rfenginepb::RegionExport>> {
        let (tx, rx) = mpsc::channel();
        export.request_log_export(
            peer,
            ctx,
            requested,
            Box::new(|()| {}),
            Box::new(move |result| tx.send(result).unwrap()),
        );
        rx
    }

    fn receive_export(
        reply: mpsc::Receiver<Result<rfenginepb::RegionExport>>,
    ) -> Result<rfenginepb::RegionExport> {
        reply.recv_timeout(Duration::from_secs(3)).unwrap()
    }

    fn finish_batch(ctx: &mut RaftContext) {
        if !ctx.raft_wb.is_empty() {
            ctx.global
                .engines
                .raft
                .write(std::mem::take(&mut ctx.raft_wb))
                .unwrap();
        }
        ctx.export_batch.notify(&ctx.global);
    }

    #[test]
    fn test_join_ignores_progress_from_another_epoch() {
        let old = state((10, b"old"), 90, &[(FileType::Sst, 123, 80)]);
        let mut current = RegionExportState {
            epoch_version: old.epoch_version + 1,
            ..Default::default()
        };
        let expected = current.clone();
        join_export_state(&mut current, old);
        assert_state(current, expected);
    }

    #[test]
    fn test_epoch_reset_rejects_delayed_updates_and_renews_snapshot() {
        tikv_util::thread_group::set_properties(Some(Default::default()));
        tikv_util::defer!(tikv_util::thread_group::mark_shutdown());
        let region = initial_region(1, 211, 103);
        let (mut peer, mut ctx, _dir) = new_test_peer_env(&region, None);
        let mut export = PeerContext::default();
        peer.peer
            .mut_store()
            .shard_meta
            .as_mut()
            .unwrap()
            .set_property(
                super::super::EXPORT_CONTROL_KEY,
                &Control {
                    current: super::super::Mode::Running,
                }
                .encode(),
            );
        let old = state((10, b"old"), 40, &[(FileType::Sst, 123, 35)]);
        write_export_state(&mut ctx.raft_wb, 103, &region, &old);
        let old_reply = request_export(
            &peer.peer,
            &mut ctx,
            &mut export,
            BackupRegion::from_region(&region),
        );

        // A version change replaces the entire interval before delayed results arrive.
        let mut region = region;
        region.mut_region_epoch().version += 1;
        peer.peer.mut_store().preprocessed_region = Some(region.clone());
        let meta = peer.peer.mut_store().shard_meta.as_mut().unwrap();
        meta.ver = region.get_region_epoch().version;
        meta.data_sequence = 30;
        meta.seq = 30;
        peer.peer.last_applying_idx = 30;
        PreprocessContext::from_raft_context(&mut ctx).reset_export_state(103, &region);
        let empty = current_export_state(&ctx, 103).unwrap();
        assert_eq!(empty.epoch_version, region.get_region_epoch().version);
        assert!(!empty.has_initial_snapshot());
        assert_eq!(
            peer.peer.export_fence(Some(&old)),
            peer.peer.get_store().truncated_index()
        );
        peer.peer.apply_export_update(
            &mut ctx,
            Published {
                epoch_version: old.epoch_version,
                exported_index: 50,
                new_file_deps: old.dependency_objects.to_vec(),
            },
            &mut export,
        );
        for epoch_version in [old.epoch_version, empty.epoch_version + 1] {
            let mut incoming = old.clone();
            incoming.epoch_version = epoch_version;
            peer.peer.on_raft_log_export_state(
                &mut ctx,
                &encode_raft_log_export_state(&incoming),
                &mut export,
            );
        }
        assert_eq!(current_export_state(&ctx, 103).unwrap(), empty);

        // An empty state can acquire a snapshot, while old-version waiters fail.
        let reply = request_export(
            &peer.peer,
            &mut ctx,
            &mut export,
            BackupRegion::from_region(&region),
        );
        export.update_initial_snapshot(&mut peer.peer, &mut ctx);
        finish_batch(&mut ctx);
        assert!(matches!(
            receive_export(old_reply),
            Err(crate::Error::EpochNotMatch(_, _))
        ));
        let renewed = receive_export(reply).unwrap();
        assert_eq!(renewed.epoch_version, region.get_region_epoch().version);
        assert_eq!(renewed.get_state().get_initial_snapshot().index, 30);
        assert!(renewed.get_state().dependency_objects.is_empty());

        // Conf changes preserve range-version progress.
        region.mut_region_epoch().conf_ver += 1;
        peer.peer.mut_store().preprocessed_region = Some(region.clone());
        peer.peer.apply_export_update(
            &mut ctx,
            Published {
                epoch_version: region.get_region_epoch().version,
                exported_index: 35,
                new_file_deps: Vec::new(),
            },
            &mut export,
        );
        assert_eq!(current_export_state(&ctx, 103).unwrap().exported_index, 35);

        // A queued completion must recheck the state after the batch's writes.
        let reply = request_export(
            &peer.peer,
            &mut ctx,
            &mut export,
            BackupRegion::from_region(&region),
        );
        export.update_initial_snapshot(&mut peer.peer, &mut ctx);
        region.mut_region_epoch().version += 1;
        PreprocessContext::from_raft_context(&mut ctx).reset_export_state(103, &region);
        finish_batch(&mut ctx);
        assert!(matches!(
            receive_export(reply),
            Err(crate::Error::ExportNotReady { .. })
        ));
    }

    #[test]
    fn test_snapshot_rotation_uses_preprocessed_metadata_and_retains_replay_tail() {
        use FileType::{Blob, Sst};

        tikv_util::thread_group::set_properties(Some(Default::default()));
        tikv_util::defer!(tikv_util::thread_group::mark_shutdown());
        let region = initial_region(1, 211, 103);
        let (mut peer, mut ctx, _dir) = new_test_peer_env(&region, None);
        let mut export = PeerContext::default();
        let requested = BackupRegion::from_region(&region);
        let meta = peer.peer.mut_store().shard_meta.as_mut().unwrap();
        meta.set_property(
            super::super::EXPORT_CONTROL_KEY,
            &Control {
                current: super::super::Mode::Running,
            }
            .encode(),
        );
        meta.data_sequence = 20;
        meta.seq = 25;
        let mut expected = state((20, b""), 30, &[(Blob, 11, 23)]);
        expected.set_initial_snapshot(new_initial_snapshot(&region, meta));
        expected.version = RegionExportStateVersion::V1;
        let previous = state((10, b"old"), 30, &[(Sst, 11, 19), (Blob, 11, 23)]);
        write_export_state(&mut ctx.raft_wb, 103, &region, &previous);
        finish_batch(&mut ctx);

        // Metadata beyond the preprocessed prefix cannot become a snapshot.
        peer.peer.last_applying_idx = 24;
        assert!(matches!(
            peer.peer
                .rotate_initial_snapshot(&mut ctx, &requested, &mut export)
                .unwrap_err(),
            crate::Error::ExportNotReady { .. }
        ));
        assert_eq!(
            load_export_state(&ctx.global.engines.raft, 103)
                .unwrap()
                .get_initial_snapshot()
                .index,
            10
        );

        // Rotation prunes covered references while preserving the exported tail.
        peer.peer.last_applying_idx = 25;
        write_export_state(&mut ctx.raft_wb, 103, &region, &previous);
        peer.peer
            .rotate_initial_snapshot(&mut ctx, &requested, &mut export)
            .unwrap();
        assert_state(
            load_export_state(&ctx.global.engines.raft, 103).unwrap(),
            expected.clone(),
        );
        finish_batch(&mut ctx);
        assert_state(
            load_export_state(&ctx.global.engines.raft, 103).unwrap(),
            expected.clone(),
        );

        // Delayed gossip and an unchanged rotation retain the newer snapshot.
        peer.peer.on_raft_log_export_state(
            &mut ctx,
            &encode_raft_log_export_state(&previous),
            &mut export,
        );
        peer.peer
            .rotate_initial_snapshot(&mut ctx, &requested, &mut export)
            .unwrap();
        assert_state(
            load_export_state(&ctx.global.engines.raft, 103).unwrap(),
            expected,
        );
        assert!(ctx.export_batch.requests.regions.is_empty());
    }

    #[test]
    fn test_snapshot_rotation_rejects_stopped_and_changed_regions() {
        tikv_util::thread_group::set_properties(Some(Default::default()));
        tikv_util::defer!(tikv_util::thread_group::mark_shutdown());
        let region = initial_region(1, 211, 103);
        let (mut peer, mut ctx, _dir) = new_test_peer_env(&region, None);
        let mut export = PeerContext::default();
        let requested = BackupRegion::from_region(&region);
        let stopped = kvproto::errorpb::Error::from(
            peer.peer
                .rotate_initial_snapshot(&mut ctx, &requested, &mut export)
                .unwrap_err(),
        );
        let mut stale = requested;
        stale.epoch_version += 1;
        assert!(stopped.message.contains("export is stopped"));
        assert!(!stopped.has_data_is_not_ready());
        assert!(matches!(
            peer.peer
                .rotate_initial_snapshot(&mut ctx, &stale, &mut export)
                .unwrap_err(),
            crate::Error::EpochNotMatch(_, _)
        ));
        assert!(load_export_state(&ctx.global.engines.raft, 103).is_none());
    }

    #[test]
    fn test_join_preserves_snapshot_at_the_same_index() {
        tikv_util::thread_group::set_properties(Some(Default::default()));
        tikv_util::defer!(tikv_util::thread_group::mark_shutdown());
        let region = initial_region(1, 211, 103);
        let (peer, _ctx, _dir) = new_test_peer_env(&region, None);
        let mut meta = peer.peer.get_store().shard_meta.as_ref().unwrap().clone();
        let mut versions = Vec::new();
        for sequence in [254, 255, 256] {
            let mut cs = kvengine::new_change_set(meta.id, meta.ver);
            cs.sequence = sequence;
            cs.property_key = "join-test".to_owned();
            cs.property_value = b"same value".to_vec();
            meta.apply_change_set(&cs);
            let mut state = RegionExportState::new();
            state.epoch_version = region.get_region_epoch().version;
            state.set_initial_snapshot(new_initial_snapshot(&region, &meta));
            state.exported_index = 256;
            versions.push(state);
        }
        for order in [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ] {
            let expected = versions[order[0]].clone();
            let mut joined = RegionExportState {
                epoch_version: region.get_region_epoch().version,
                ..Default::default()
            };
            for index in order.iter().chain(&order).copied() {
                join_export_state(&mut joined, versions[index].clone());
            }
            assert_state(joined, expected.clone());
        }
    }

    #[test]
    fn test_joined_history_retains_replay_tail_after_restart() {
        use FileType::{Blob, Sst, TxnChunk};

        // The newer snapshot covers old references, but not the published tail.
        // Equal file IDs across file types must remain distinct dependencies.
        let history = [
            state(
                (10, b"old"),
                30,
                &[(Sst, 11, 22), (Blob, 11, 23), (Sst, 77, 19)],
            ),
            state((20, b"new-z"), 21, &[(Sst, 11, 21), (Blob, 88, 20)]),
            state((20, b"new-a"), 25, &[(TxnChunk, 44, 25)]),
        ];
        let mut expected = state(
            (20, b"new-z"),
            30,
            &[(Sst, 11, 22), (Blob, 11, 23), (TxnChunk, 44, 25)],
        );
        let mut joined = history[0].clone();
        for update in [&history[1], &history[2], &history[0], &history[1]] {
            join_export_state(&mut joined, update.clone());
        }
        assert_state(joined.clone(), expected.clone());

        let dir = tempfile::tempdir().unwrap();
        let raft = super::super::open_test_raft(dir.path());
        let mut wb = rfengine::WriteBatch::new();
        write_export_state(&mut wb, 103, &initial_region(13, 211, 103), &joined);
        raft.write(wb).unwrap();
        raft.stop_worker(true);
        drop(raft);
        let recovered = super::super::open_test_raft(dir.path());
        expected.version = RegionExportStateVersion::V1;
        assert_state(load_export_state(&recovered, 103).unwrap(), expected);
    }

    #[test]
    fn test_encoding_retains_local_versions_while_gossip_rejects_future_versions() {
        for (version, stored_version) in [
            (0, RegionExportStateVersion::V1),
            (1, RegionExportStateVersion::V1),
            (127, RegionExportStateVersion::Unspecified),
        ] {
            let mut input = state((17, b"snapshot"), 43, &[(FileType::Blob, 811, 39)]);
            // Independent wire input: protobuf field 4 is the version enum.
            input.merge_from_bytes(&[0x20, version]).unwrap();
            let mut expected = input.clone();
            expected.version = stored_version;
            let mut wb = rfengine::WriteBatch::new();
            write_export_state(&mut wb, 103, &initial_region(13, 211, 103), &input);
            let stored = wb.get_state(103, RAFT_LOG_EXPORT_STATE_KEY).unwrap();
            assert_state(decode_export_state(stored).unwrap(), expected.clone());
            let gossip = decode_raft_log_export_state(&encode_raft_log_export_state(&input));
            if version == 127 {
                assert!(gossip.is_none());
            } else {
                assert_state(gossip.unwrap(), expected);
            }
        }
    }

    #[test]
    fn test_export_requests_receive_snapshot_identity_and_terminal_errors_after_notification() {
        tikv_util::thread_group::set_properties(Some(Default::default()));
        tikv_util::defer!(tikv_util::thread_group::mark_shutdown());
        let mut region = initial_region(1, 211, 103);
        region.mut_region_epoch().version = 29;
        region.start_key = tikv_util::codec::bytes::encode_bytes(b"snapshot-a");
        region.end_key = tikv_util::codec::bytes::encode_bytes(b"snapshot-z");
        let (peer, mut ctx, _dir) = new_test_peer_env(&region, None);
        let mut export = PeerContext::default();
        let requested = BackupRegion::from_region(&region);
        let reply = request_export(&peer.peer, &mut ctx, &mut export, requested.clone());

        // An older snapshot cannot satisfy a request for the current version.
        let mut snapshot_region = region.clone();
        snapshot_region.mut_region_epoch().version = 19;
        let mut meta = peer.peer.get_store().shard_meta.as_ref().unwrap().clone();
        meta.ver = 19;
        let mut published = RegionExportState::new();
        published.epoch_version = 19;
        published.exported_index = peer.peer.get_store().commit_index() + 7;
        published.set_initial_snapshot(new_initial_snapshot(&snapshot_region, &meta));
        write_export_state(&mut ctx.raft_wb, 103, &region, &published);
        export.on_progress(&mut ctx.export_batch, &published);
        assert_eq!(export.waiters.len(), 1);
        assert_eq!(reply.try_recv().unwrap_err(), mpsc::TryRecvError::Empty);
        published.epoch_version = 29;
        meta.ver = 29;
        published.set_initial_snapshot(new_initial_snapshot(&region, &meta));
        write_export_state(&mut ctx.raft_wb, 103, &region, &published);
        export.on_progress(&mut ctx.export_batch, &published);
        finish_batch(&mut ctx);
        published.version = RegionExportStateVersion::V1;
        assert_eq!(
            receive_export(reply).unwrap(),
            rfenginepb::RegionExport {
                region_id: 211,
                epoch_version: 29,
                start_key: region.start_key,
                end_key: region.end_key,
                state: Some(published).into(),
                ..Default::default()
            }
        );

        let mut stale = requested.clone();
        stale.epoch_version += 1;
        let stale_reply = request_export(&peer.peer, &mut ctx, &mut export, stale);
        let failed_reply = request_export(&peer.peer, &mut ctx, &mut export, requested);
        export.fail_log_export(&peer.peer, &mut ctx.export_batch, "upload unavailable");
        assert_eq!(
            failed_reply.try_recv().unwrap_err(),
            mpsc::TryRecvError::Empty
        );
        finish_batch(&mut ctx);
        assert!(matches!(
            receive_export(stale_reply).unwrap_err(),
            crate::Error::EpochNotMatch(_, _)
        ));
        assert!(matches!(receive_export(failed_reply).unwrap_err(),
            crate::Error::ExportNotReady { region_id: 211, peer_id: 103, message } if message == "upload unavailable"));
    }
}
