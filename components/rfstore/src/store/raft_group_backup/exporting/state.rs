// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Peer export policy and post-write batch delivery belong to rfstore.

use std::collections::HashMap;

use api_version::ApiV2;
use futures::channel::oneshot;
use kvengine::ShardMeta;
use kvproto::{
    metapb::Region,
    raft_serverpb::{ExtraMessage, ExtraMessageType},
};
use protobuf::{Message, ProtobufEnum};
use rfenginepb::{FileDependency, InitialSnapshot, RegionExportState, RegionExportStateVersion};
use tikv_util::error;

use super::{BackupRegion, BackupTarget, Control};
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
        peer_storage::{RAFT_LOG_EXPORT_STATE_KEY, encode_snap_data},
    },
};

pub(crate) const RAFT_LOG_EXPORT_STATE_PREFIX: &[u8] = b"RLES\x01";

/// Captures an initial-flushed Region snapshot for raft-group backup replay.
pub fn new_initial_snapshot(region: &Region, meta: &ShardMeta) -> InitialSnapshot {
    let mut snapshot = InitialSnapshot::new();
    snapshot.index = meta.data_sequence;
    snapshot.set_snapshot_data(encode_snap_data(region, &meta.to_change_set()).to_vec());
    crate::store::metrics::NATIVE_BR_RAFT_LOG_EXPORT_INITIAL_SNAPSHOT_COUNTER.inc();
    snapshot
}

/// Pending backup preparations and a hint to reconsider preprocessed metadata.
#[derive(Default)]
pub(crate) struct PeerContext {
    preparations: Vec<Preparation>,
    pending_advance: bool,
}

struct Preparation {
    target: BackupTarget,
    sender: oneshot::Sender<Result<BackupTarget>>,
}

impl PeerContext {
    /// Reconsider export after Raft progress or a role change.
    pub fn schedule(&mut self) {
        self.pending_advance = true;
    }

    /// Acknowledges captured targets after preprocessing and queues background
    /// publication hints. Export coverage is resolved by the request caller.
    fn prepare_publication(&mut self, peer: &mut Peer, ctx: &mut RaftContext) {
        if !std::mem::take(&mut self.pending_advance) {
            return;
        }
        if self.preparations.is_empty() && !peer.is_leader() {
            return;
        }
        if !peer.export_control().is_running() {
            self.fail_preparations(peer, &mut ctx.export_batch, "export is stopped");
            return;
        }
        let region = peer.get_preprocessed_region();
        let epoch_version = region.get_region_epoch().version;
        let backupable_index = peer.backupable_index();
        for preparation in self.preparations.extract_if(.., |preparation| {
            preparation.target.region.get_region_epoch().version != epoch_version
                || preparation.target.index <= backupable_index
        }) {
            let result = if preparation.target.region.get_region_epoch().version != epoch_version {
                Err(crate::Error::EpochNotMatch(
                    "region changed during preparation".to_owned(),
                    vec![region.clone()],
                ))
            } else {
                Ok(preparation.target)
            };
            ctx.export_batch
                .complete_preparation(preparation.sender, result);
        }
        ctx.export_batch
            .requests
            .regions
            .entry(peer.region_id)
            .or_default();
    }

    /// Captures a backup target and returns it once preprocessing becomes
    /// visible.
    pub(crate) fn prepare_backup(
        &mut self,
        peer: &Peer,
        ctx: &mut RaftContext,
        requested: BackupRegion,
        force_generate_initial_snapshot: bool,
        preparation: oneshot::Sender<Result<BackupTarget>>,
    ) {
        let region = peer.get_preprocessed_region();
        if !requested.matches(region) {
            let error = crate::Error::EpochNotMatch(
                format!("requested {requested:?}"),
                vec![region.clone()],
            );
            ctx.export_batch
                .complete_preparation(preparation, Err(error));
            return;
        }
        let snapshot_index = if force_generate_initial_snapshot {
            peer.get_store().shard_meta.as_ref().unwrap().data_sequence
        } else {
            0
        };
        self.preparations.push(Preparation {
            target: BackupTarget {
                region: region.clone(),
                peer_id: peer.peer_id(),
                index: peer.get_store().commit_index(),
                snapshot_index,
            },
            sender: preparation,
        });
        self.schedule();
    }

    fn fail_preparations(&mut self, peer: &Peer, batch: &mut Batch, error: impl ToString) {
        let message = error.to_string();
        for preparation in self.preparations.drain(..) {
            let error = crate::Error::ExportNotReady {
                region_id: peer.region_id,
                peer_id: peer.peer.id,
                message: message.clone(),
            };
            batch.complete_preparation(preparation.sender, Err(error));
        }
    }
}

impl Peer {
    /// Installs the complete candidate established by one publication.
    pub(crate) fn apply_export_update(
        &mut self,
        ctx: &mut RaftContext,
        mut state: RegionExportState,
    ) {
        if self.join_export_update(ctx, &mut state) {
            self.broadcast_export_state(ctx, &state);
        }
    }

    /// Joins an incoming contribution and returns whether it installed new
    /// progress.
    fn join_export_update(&mut self, ctx: &mut RaftContext, state: &mut RegionExportState) -> bool {
        if !self.export_control().is_running()
            || state.epoch_version != self.get_preprocessed_region().get_region_epoch().version
        {
            return false;
        }
        if let Some(current) = current_export_state(ctx, self.peer_id())
            .filter(|current| current.epoch_version == state.epoch_version)
        {
            let incoming = std::mem::replace(state, current);
            if !join_export_state(state, incoming) {
                return false;
            }
        }
        // Snapshot restore can truncate past an already queued publication.
        if !state.has_initial_snapshot()
            || state.exported_index < self.get_store().truncated_index()
        {
            return false;
        }
        self.install_export_state(ctx, state);
        true
    }

    /// Install an already selected state. Selection and publication delta
    /// application read the previous state once, before reaching this method.
    fn install_export_state(&mut self, ctx: &mut RaftContext, state: &RegionExportState) {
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
    pub(crate) fn on_raft_log_export_state(&mut self, ctx: &mut RaftContext, data: &[u8]) {
        let Some(mut state) = decode_raft_log_export_state(data) else {
            return;
        };
        self.join_export_update(ctx, &mut state);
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
        self.export.prepare_publication(&mut self.peer, ctx);
    }

    pub(crate) fn destroy_export(&mut self, ctx: &mut RaftContext) {
        self.export.fail_preparations(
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

/// Store publication hints, carrying no entry data or exported progress.
#[derive(Default)]
pub(crate) struct PublicationRequests {
    /// Region ID to its force-generate option, combined with OR across
    /// requests.
    pub regions: HashMap<u64, bool>,
    pub bytes: usize,
}

impl PublicationRequests {
    pub fn extend(&mut self, other: Self) {
        for (region, force) in other.regions {
            *self.regions.entry(region).or_default() |= force;
        }
        self.bytes = self.bytes.saturating_add(other.bytes);
    }
}

/// Output accumulated by one raft worker, delivered after its writes are
/// visible.
#[derive(Default)]
pub struct Batch {
    pub(crate) requests: PublicationRequests,
    preparations: Vec<(oneshot::Sender<Result<BackupTarget>>, Result<BackupTarget>)>,
    pub(crate) processed: Vec<oneshot::Sender<()>>,
}

impl Batch {
    /// Queues a preparation result until this Raft batch becomes visible.
    pub(crate) fn complete_preparation(
        &mut self,
        sender: oneshot::Sender<Result<BackupTarget>>,
        result: Result<BackupTarget>,
    ) {
        self.preparations.push((sender, result));
    }

    /// Sends preparation results and publication acknowledgments synchronously.
    pub(crate) fn notify(&mut self) {
        for (sender, result) in self.preparations.drain(..) {
            let _ = sender.send(result);
        }
        for processed in self.processed.drain(..) {
            let _ = processed.send(());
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
pub(super) fn join_export_state(
    state: &mut RegionExportState,
    mut other: RegionExportState,
) -> bool {
    if state.epoch_version != other.epoch_version {
        return false;
    }
    let mut changed = false;
    if other.has_initial_snapshot()
        && (!state.has_initial_snapshot()
            || other.get_initial_snapshot().index > state.get_initial_snapshot().index)
    {
        state.set_initial_snapshot(other.take_initial_snapshot());
        if state.get_initial_snapshot().has_in_segment() {
            state.version = RegionExportStateVersion::V2;
        }
        changed = true;
    }
    if other.exported_index > state.exported_index {
        state.exported_index = other.exported_index;
        changed = true;
    }
    let snapshot_index = state.get_initial_snapshot().index;
    let mut dependencies = std::collections::BTreeMap::<_, FileDependency>::new();
    for dep in state.take_dependency_objects().into_iter() {
        if dep.index <= snapshot_index {
            changed = true;
            continue;
        }
        dependencies.insert((dep.file_type, dep.file_id), dep);
    }
    for dep in other.take_dependency_objects().into_iter() {
        if dep.index <= snapshot_index {
            continue;
        }
        match dependencies.entry((dep.file_type, dep.file_id)) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(dep);
                changed = true;
            }
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                if dep.index > entry.get().index {
                    entry.get_mut().index = dep.index;
                    changed = true;
                }
            }
        }
    }
    state.dependency_objects = dependencies.into_values().collect();
    changed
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

    fn request_preparation(
        peer: &Peer,
        ctx: &mut RaftContext,
        export: &mut PeerContext,
        requested: BackupRegion,
    ) -> oneshot::Receiver<Result<BackupTarget>> {
        let (sender, receiver) = oneshot::channel();
        export.prepare_backup(peer, ctx, requested, false, sender);
        receiver
    }

    fn receive_preparation(
        mut reply: oneshot::Receiver<Result<BackupTarget>>,
    ) -> Result<BackupTarget> {
        reply
            .try_recv()
            .unwrap()
            .expect("batch must send preparation synchronously")
    }

    fn finish_batch(ctx: &mut RaftContext) {
        if !ctx.raft_wb.is_empty() {
            ctx.global
                .engines
                .raft
                .write(std::mem::take(&mut ctx.raft_wb))
                .unwrap();
        }
        ctx.export_batch.notify();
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
        let old_reply = request_preparation(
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
            RegionExportState {
                epoch_version: old.epoch_version,
                exported_index: 50,
                dependency_objects: old.dependency_objects.clone(),
                ..Default::default()
            },
        );
        for epoch_version in [old.epoch_version, empty.epoch_version + 1] {
            let mut incoming = old.clone();
            incoming.epoch_version = epoch_version;
            peer.peer
                .on_raft_log_export_state(&mut ctx, &encode_raft_log_export_state(&incoming));
        }
        assert_eq!(current_export_state(&ctx, 103).unwrap(), empty);

        // An empty state can acquire a snapshot, while old-version preparations fail.
        let reply = request_preparation(
            &peer.peer,
            &mut ctx,
            &mut export,
            BackupRegion::from_region(&region),
        );
        export.prepare_publication(&mut peer.peer, &mut ctx);
        // Publication now establishes the new epoch's snapshot before backup completes.
        assert!(
            !current_export_state(&ctx, 103)
                .unwrap()
                .has_initial_snapshot()
        );
        peer.peer.apply_export_update(
            &mut ctx,
            RegionExportState {
                epoch_version: region.get_region_epoch().version,
                exported_index: 30,
                initial_snapshot: Some(new_initial_snapshot(
                    &region,
                    peer.peer.get_store().shard_meta.as_ref().unwrap(),
                ))
                .into(),
                ..Default::default()
            },
        );
        finish_batch(&mut ctx);
        assert!(matches!(
            receive_preparation(old_reply),
            Err(crate::Error::EpochNotMatch(_, _))
        ));
        let renewed = receive_preparation(reply)
            .unwrap()
            .resolve(&ctx.global.engines.raft)
            .unwrap();
        assert_eq!(renewed.epoch_version, region.get_region_epoch().version);
        assert_eq!(renewed.get_state().get_initial_snapshot().index, 30);
        assert!(renewed.get_state().dependency_objects.is_empty());

        // Conf changes preserve range-version progress.
        region.mut_region_epoch().conf_ver += 1;
        peer.peer.mut_store().preprocessed_region = Some(region.clone());
        peer.peer.apply_export_update(
            &mut ctx,
            RegionExportState {
                epoch_version: region.get_region_epoch().version,
                exported_index: 35,
                ..Default::default()
            },
        );
        assert_eq!(current_export_state(&ctx, 103).unwrap().exported_index, 35);

        // The caller rechecks the epoch after preparation becomes visible.
        let reply = request_preparation(
            &peer.peer,
            &mut ctx,
            &mut export,
            BackupRegion::from_region(&region),
        );
        export.prepare_publication(&mut peer.peer, &mut ctx);
        region.mut_region_epoch().version += 1;
        PreprocessContext::from_raft_context(&mut ctx).reset_export_state(103, &region);
        finish_batch(&mut ctx);
        receive_preparation(reply)
            .unwrap()
            .resolve(&ctx.global.engines.raft)
            .unwrap_err();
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
        expected.version = RegionExportStateVersion::V2;
        assert_state(load_export_state(&recovered, 103).unwrap(), expected);
    }

    #[test]
    fn test_encoding_retains_local_versions_while_gossip_rejects_future_versions() {
        for (version, stored_version) in [
            (0, RegionExportStateVersion::V2),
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
    fn test_preparation_waits_for_preprocessing_and_batch_visibility() {
        tikv_util::thread_group::set_properties(Some(Default::default()));
        tikv_util::defer!(tikv_util::thread_group::mark_shutdown());
        let region = initial_region(1, 211, 103);
        let (mut peer, mut ctx, _dir) = new_test_peer_env(&region, None);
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
        let mut export = PeerContext::default();
        let index = peer.peer.get_store().commit_index();
        peer.peer.last_applying_idx = index - 1;
        let requested = BackupRegion::from_region(&region);
        let mut reply = request_preparation(&peer.peer, &mut ctx, &mut export, requested.clone());
        export.prepare_publication(&mut peer.peer, &mut ctx);
        finish_batch(&mut ctx);
        assert!(reply.try_recv().unwrap().is_none());

        // Reaching the target queues preparation; visibility releases it.
        peer.peer.last_applying_idx = index;
        export.schedule();
        export.prepare_publication(&mut peer.peer, &mut ctx);
        assert!(reply.try_recv().unwrap().is_none());
        finish_batch(&mut ctx);
        let target = receive_preparation(reply).unwrap();
        assert_eq!(target.region, region);
        assert_eq!(target.index, index);

        // Preparation failures use the same post-batch notification boundary.
        let mut stale = requested.clone();
        stale.epoch_version += 1;
        let mut stale_reply = request_preparation(&peer.peer, &mut ctx, &mut export, stale);
        assert!(stale_reply.try_recv().unwrap().is_none());
        finish_batch(&mut ctx);
        assert!(matches!(
            receive_preparation(stale_reply),
            Err(crate::Error::EpochNotMatch(_, _))
        ));
    }
}
