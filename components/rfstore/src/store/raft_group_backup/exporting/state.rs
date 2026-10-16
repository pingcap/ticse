// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Peer export policy and post-write batch delivery belong to rfstore.

use std::{collections::HashSet, sync::atomic::Ordering};

use api_version::ApiV2;
use kvengine::ShardMeta;
use kvproto::{
    metapb::Region,
    raft_serverpb::{ExtraMessage, ExtraMessageType},
};
use protobuf::{Message, ProtobufEnum};
use rfenginepb::{FileDependency, InitialSnapshot, RegionExportState, RegionExportStateVersion};
use tikv_util::{callback::Callback, error};

use super::{CommittedLogBackupRegion, Control};
use crate::{
    Result,
    store::{
        Peer, PeerFsm, RaftContext, StoreMeta,
        metrics::{
            NATIVE_BR_RAFT_LOG_EXPORT_RAFT_MESSAGE_COUNTER,
            NATIVE_BR_RAFT_LOG_EXPORT_RFENGINE_WRITE_DURATION_SECONDS,
        },
        peer::PreprocessContext,
        peer_storage::{
            RAFT_LOG_EXPORT_STATE_KEY, decode_snap_data, decode_snap_region, encode_snap_data,
        },
        store_fsm::GlobalContext,
    },
};

pub(crate) const RAFT_LOG_EXPORT_STATE_PREFIX: &[u8] = b"RLES\x01";

/// An initial snapshot paired with its publication filter lower bound.
#[derive(Clone)]
#[non_exhaustive]
pub struct Prologue {
    /// Initial snapshot.
    pub initial_snapshot: InitialSnapshot,
    /// Inclusive segment filter lower bound captured with the initial snapshot.
    pub base_segment_id: u64,
}

impl Prologue {
    /// Select metadata together with the Store's publication watermark.
    pub fn new(region: &Region, meta: &ShardMeta, base_segment_id: u64) -> Self {
        let mut initial_snapshot = InitialSnapshot::new();
        initial_snapshot.index = meta.data_sequence;
        initial_snapshot.snapshot_data = encode_snap_data(region, &meta.to_change_set()).to_vec();
        crate::store::metrics::NATIVE_BR_RAFT_LOG_EXPORT_INITIAL_SNAPSHOT_COUNTER.inc();
        Self {
            initial_snapshot,
            base_segment_id,
        }
    }
}

/// Peer-local backup targets and a hint to reconsider its durable metadata.
#[derive(Default)]
pub(crate) struct PeerContext {
    waiters: Vec<(u64, Callback<Result<()>>)>,
    pending_advance: bool,
}

impl PeerContext {
    /// Reconsider export after Raft progress or a role change.
    pub fn schedule(&mut self) {
        self.pending_advance = true;
    }

    /// Join a durable prologue locally. Entry reads belong to publication.
    fn update_prologue(&mut self, peer: &mut Peer, ctx: &mut RaftContext) {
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
        let current = current_export_state(ctx, peer.peer_id());
        if let Some(state) = &current {
            self.on_progress(&mut ctx.export_batch, state);
        }
        // Running export control implies that the shard metadata exists.
        let meta = peer.get_store().shard_meta.as_ref().unwrap();
        let region = peer.get_preprocessed_region();
        let renew_snapshot = current.as_ref().is_none_or(|state| {
            let snapshot = state.get_initial_snapshot();
            let snapshot_region = decode_snap_region(&snapshot.snapshot_data)
                .expect("rfstore writes valid export snapshots");
            snapshot_region.get_region_epoch().version != region.get_region_epoch().version
                || (state.exported_index <= peer.get_store().truncated_index()
                    && snapshot.index < meta.data_sequence)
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
            if meta.seq.max(meta.data_sequence) > peer.durable_commit_index {
                return;
            }
            let watermark = ctx
                .global
                .raft_log_export_last_segment
                .load(Ordering::Acquire);
            // Logs beyond this snapshot may already live in older segments.
            // Advance the scan bound only after the snapshot covers that tail.
            let base_segment_id = current
                .as_ref()
                .filter(|state| state.exported_index > meta.data_sequence)
                .map_or(watermark, |state| state.base_segment_id);
            let prologue = Prologue::new(region, meta, base_segment_id);
            let mut state = RegionExportState::new();
            state.exported_index = prologue.initial_snapshot.index;
            state.end_segment_id = watermark;
            state.base_segment_id = prologue.base_segment_id;
            state.set_initial_snapshot(prologue.initial_snapshot);
            if let Some(current) = current {
                join_export_state(&mut state, current);
            }
            peer.install_export_state(ctx, &state, self);
            peer.broadcast_export_state(ctx, &state);
        }
        ctx.export_batch.requests.regions.insert(peer.region_id);
        ctx.export_batch.requests.flush_requested |= !self.waiters.is_empty();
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

    fn on_progress(&mut self, batch: &mut Batch, state: &RegionExportState) {
        if !state.has_initial_snapshot() {
            return;
        }
        for (_, callback) in self
            .waiters
            .extract_if(.., |(index, _)| *index <= state.exported_index)
        {
            batch.complete(callback, Ok(()));
        }
    }

    pub(crate) fn fail_log_export(&mut self, peer: &Peer, batch: &mut Batch, error: impl ToString) {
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
        update: Published,
        export: &mut PeerContext,
    ) {
        if !self.export_control().is_running() {
            return;
        }
        let current = current_export_state(ctx, self.peer_id());
        let mut state = RegionExportState::new();
        state.exported_index = update.exported_index;
        state.end_segment_id = update.segment_id;
        state.dependency_objects = update.new_file_deps.into();
        if let Some(current) = current {
            let previous = current.clone();
            join_export_state(&mut state, current);
            if state == previous {
                return;
            }
        }
        if !state.has_initial_snapshot()
            || state.exported_index < self.get_store().truncated_index()
        {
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
        export: &mut PeerContext,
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
            match trans.send(msg) {
                Ok(()) => NATIVE_BR_RAFT_LOG_EXPORT_RAFT_MESSAGE_COUNTER.inc(),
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
        let Some(state) = decode_raft_log_export_state(data) else {
            return;
        };
        if !self.export_control().is_running() {
            return;
        }
        let mut state = state;
        if let Some(current) = current_export_state(ctx, self.peer_id()) {
            let previous = current.clone();
            join_export_state(&mut state, current);
            if state == previous {
                return;
            }
        }
        // A publication or gossip message queued before snapshot restore must
        // not reinstall progress that cannot cover the current truncation.
        if !state.has_initial_snapshot()
            || state.exported_index < self.get_store().truncated_index()
        {
            return;
        }
        self.install_export_state(ctx, &state, export);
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
        self.export.update_prologue(&mut self.peer, ctx);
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
            .filter(|state| state.has_initial_snapshot())
            .map_or(truncated_index, |state| state.exported_index)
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
    let control = Control::from_meta(meta);
    if !control.is_running() {
        ctx.raft_wb.set_state(
            peer_id,
            region.id,
            meta.range.keyspace_id,
            RAFT_LOG_EXPORT_STATE_KEY,
            &[],
        );
        return;
    }
    let previous =
        previous.filter(|state| state.has_initial_snapshot() && state.exported_index >= index);
    if let Some(state) = previous {
        write_export_state(&mut ctx.raft_wb, peer_id, region, &state);
        return;
    }
    ctx.raft_wb.set_state(
        peer_id,
        region.id,
        meta.range.keyspace_id,
        RAFT_LOG_EXPORT_STATE_KEY,
        &[],
    );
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
            .get(8)
            .is_none_or(|values| values.varint.iter().all(|version| *version <= latest));
    supported.then_some(state)
}

/// Stamp unversioned states at the shared persistence and send boundary.
/// Preserve explicit versions, including future enum values in unknown fields.
fn encode_export_state(state: &RegionExportState) -> Vec<u8> {
    if state.version != RegionExportStateVersion::Unspecified
        || state
            .get_unknown_fields()
            .get(8)
            .is_some_and(|values| !values.varint.is_empty())
    {
        return state.write_to_bytes().unwrap();
    }
    let mut state = state.clone();
    state.set_version(*RegionExportStateVersion::values().last().unwrap());
    state.write_to_bytes().unwrap()
}

/// The incremental contribution of one completed publication.
pub struct Published {
    pub segment_id: u64,
    pub exported_index: u64,
    pub new_file_deps: Vec<FileDependency>,
}

/// Store publication hints, carrying no entry data or exported progress.
#[derive(Default)]
pub(crate) struct PublicationRequests {
    pub regions: HashSet<u64>,
    pub bytes: usize,
    pub flush_requested: bool,
}

impl PublicationRequests {
    pub fn extend(&mut self, other: Self) {
        self.regions.extend(other.regions);
        self.bytes = self.bytes.saturating_add(other.bytes);
        self.flush_requested |= other.flush_requested;
    }
}

/// Output accumulated by one raft worker, delivered only after its writes.
#[derive(Default)]
pub struct Batch {
    pub(crate) requests: PublicationRequests,
    callbacks: Vec<Callback<()>>,
}

impl Batch {
    fn complete(&mut self, callback: Callback<Result<()>>, result: Result<()>) {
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

/// Select the initial_snapshot with its scan start, and retain only later file
/// references.
fn join_export_state(state: &mut RegionExportState, mut other: RegionExportState) {
    // Ties choose one complete prologue deterministically, without combining
    // a snapshot payload with another prologue's segment bound.
    let order = other
        .get_initial_snapshot()
        .index
        .cmp(&state.get_initial_snapshot().index)
        .then_with(|| state.base_segment_id.cmp(&other.base_segment_id))
        .then_with(|| {
            other
                .get_initial_snapshot()
                .snapshot_data
                .cmp(&state.get_initial_snapshot().snapshot_data)
        });
    let take_other =
        other.has_initial_snapshot() && (!state.has_initial_snapshot() || order.is_gt());
    if take_other {
        state.set_initial_snapshot(other.take_initial_snapshot());
        state.base_segment_id = other.base_segment_id;
    }
    state.exported_index = state.exported_index.max(other.exported_index);
    state.end_segment_id = state.end_segment_id.max(other.end_segment_id);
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
        snapshot: (u64, u64, &[u8]),
        progress: (u64, u64),
        dependencies: &[(FileType, u64, u64)],
    ) -> RegionExportState {
        let mut state = RegionExportState::new();
        // Join and persistence treat the selected snapshot payload as opaque.
        state.mut_initial_snapshot().index = snapshot.0;
        state.mut_initial_snapshot().snapshot_data = snapshot.2.to_vec();
        state.base_segment_id = snapshot.1;
        (state.exported_index, state.end_segment_id) = progress;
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
        requested: CommittedLogBackupRegion,
    ) -> mpsc::Receiver<Result<rfenginepb::RegionExport>> {
        let (tx, rx) = mpsc::channel();
        export.request_log_export(
            peer,
            ctx,
            requested,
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
    fn test_joined_history_retains_replay_tail_after_restart() {
        use FileType::{Blob, Sst, TxnChunk};

        // The newer prologue covers old references, but not the published tail.
        // Equal file IDs across file types must remain distinct dependencies.
        let history = [
            state(
                (10, 500, b"old"),
                (30, 900),
                &[(Sst, 11, 22), (Blob, 11, 23), (Sst, 77, 19)],
            ),
            state(
                (20, 700, b"new-z"),
                (21, 800),
                &[(Sst, 11, 21), (Blob, 88, 20)],
            ),
            state((20, 650, b"new-a"), (25, 850), &[(TxnChunk, 44, 25)]),
        ];
        let mut expected = state(
            (20, 650, b"new-a"),
            (30, 900),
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
            let mut input = state(
                (17, 509, b"snapshot"),
                (43, 907),
                &[(FileType::Blob, 811, 39)],
            );
            // Independent wire input: protobuf field 8 is the version enum.
            input.merge_from_bytes(&[0x40, version]).unwrap();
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
        let requested = CommittedLogBackupRegion::from_region(&region);
        let reply = request_export(&peer.peer, &mut ctx, &mut export, requested.clone());

        // The reply's identity comes from the selected snapshot, not the live Peer.
        let mut snapshot_region = region.clone();
        snapshot_region.mut_region_epoch().version = 19;
        let mut meta = peer.peer.get_store().shard_meta.as_ref().unwrap().clone();
        meta.ver = 19;
        let mut published = RegionExportState::new();
        published.exported_index = peer.peer.get_store().commit_index() + 7;
        published
            .set_initial_snapshot(Prologue::new(&snapshot_region, &meta, 503).initial_snapshot);
        write_export_state(&mut ctx.raft_wb, 103, &region, &published);
        export.on_progress(&mut ctx.export_batch, &published);
        assert_eq!(reply.try_recv().unwrap_err(), mpsc::TryRecvError::Empty);
        finish_batch(&mut ctx);
        published.version = RegionExportStateVersion::V1;
        assert_eq!(
            receive_export(reply).unwrap(),
            rfenginepb::RegionExport {
                region_id: 211,
                epoch_version: 19,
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
