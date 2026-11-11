// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Peer export policy and post-write batch delivery belong to rfstore.

use std::collections::HashMap;

use api_version::ApiV2;
use futures::channel::oneshot;
use kvengine::ShardMeta;
use kvproto::metapb::Region;
use protobuf::Message;
use rfenginepb::{FileDependency, InitialSnapshot, RegionExportState};

use super::BackupTarget;
use crate::{
    Result,
    store::{
        Peer, PeerFsm, RaftContext, StoreMeta,
        peer::PreprocessContext,
        peer_storage::{RAFT_LOG_EXPORT_STATE_KEY, encode_snap_data},
    },
};

/// Captures an initial-flushed Region snapshot for raft-group backup replay.
pub fn new_initial_snapshot(region: &Region, meta: &ShardMeta) -> InitialSnapshot {
    let mut snapshot = InitialSnapshot::new();
    snapshot.index = meta.data_sequence;
    snapshot.set_snapshot_data(encode_snap_data(region, &meta.to_change_set()).to_vec());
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
    pub(crate) fn prepare_publication(&mut self, peer: &mut Peer, ctx: &mut RaftContext) {
        if !std::mem::take(&mut self.pending_advance) {
            return;
        }
        if self.preparations.is_empty() && !peer.is_leader() {
            return;
        }
        if !peer.export_enabled(&ctx.global.backup_policy) {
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

    /// Queues a target established by the normal lease/ReadIndex path until
    /// preprocessing and its batch writes cover that target.
    pub(crate) fn prepare_backup(
        &mut self,
        peer: &Peer,
        ctx: &mut RaftContext,
        target: BackupTarget,
        preparation: oneshot::Sender<Result<BackupTarget>>,
    ) {
        let region = peer.get_preprocessed_region();
        if target.peer_id != peer.peer_id() || !peer.is_leader() {
            ctx.export_batch.complete_preparation(
                preparation,
                Err(crate::Error::NotLeader(peer.region_id, None)),
            );
            return;
        }
        if target.region.get_region_epoch().version != region.get_region_epoch().version {
            ctx.export_batch.complete_preparation(
                preparation,
                Err(crate::Error::EpochNotMatch(
                    "region changed during backup read".into(),
                    vec![region.clone()],
                )),
            );
            return;
        }
        self.preparations.push(Preparation {
            target,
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

/// Checks keyspace policy for a complete preprocessed shard range without
/// allocating keyspace boundary buffers.
pub fn is_export_enabled(
    range: &kvengine::ShardRange,
    config: &crate::store::raft_group_backup::policy::BackupPolicy,
) -> bool {
    if range.outer_end.is_empty() || !config.export_enabled(range.keyspace_id) {
        return false;
    }
    let prefix = (u32::from(api_version::api_v2::TXN_KEY_PREFIX) << 24) | range.keyspace_id;
    // The default keyspace ends at the first API V2 prefix. Increment the encoded
    // prefix so the maximum 24-bit keyspace also has a representable upper bound.
    let end = (prefix + u32::from(!ApiV2::is_default_keyspace(range.keyspace_id))).to_be_bytes();
    range.outer_end.as_ref() <= end.as_slice()
}

impl Peer {
    /// Committed prefix whose metadata and range-version changes are
    /// preprocessed. Publication reads it only after this Raft batch
    /// becomes visible in rfengine.
    pub(crate) fn backupable_index(&self) -> u64 {
        self.last_applying_idx
    }

    /// Queries current keyspace policy for the complete preprocessed shard
    /// range.
    pub fn export_enabled(
        &self,
        config: &crate::store::raft_group_backup::policy::BackupPolicy,
    ) -> bool {
        let Some(meta) = self.get_store().shard_meta.as_ref() else {
            return false;
        };
        is_export_enabled(&meta.range, config)
    }

    pub(crate) fn export_fence(
        &self,
        config: &crate::store::raft_group_backup::policy::BackupPolicy,
        state: Option<&RegionExportState>,
    ) -> u64 {
        if !self.export_enabled(config) {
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
    /// Installs committed publication coverage in the same batch as metadata
    /// preprocessing. Local policy changes do not affect committed commands.
    pub(crate) fn update_export_state(
        &mut self,
        peer_id: u64,
        region: &Region,
        mut state: RegionExportState,
    ) {
        if state.epoch_version != region.get_region_epoch().version {
            return;
        }
        let current = self
            .writes
            .get_state(peer_id, RAFT_LOG_EXPORT_STATE_KEY)
            .and_then(decode_export_state)
            .or_else(|| load_export_state(self.raft, peer_id));
        if let Some(mut current) = current.filter(|s| s.epoch_version == state.epoch_version) {
            join_export_state(&mut current, state);
            state = current;
        }
        write_export_state(&mut self.writes, peer_id, region, &state);
    }

    /// Starts a new export interval in the triggering event's write batch.
    pub(crate) fn reset_export_state(&mut self, peer_id: u64, region: &Region) {
        let state = RegionExportState {
            epoch_version: region.get_region_epoch().version,
            ..Default::default()
        };
        write_export_state(&mut self.writes, peer_id, region, &state);
    }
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
    if let Some(data) = ctx.persist.get_state(peer_id, RAFT_LOG_EXPORT_STATE_KEY) {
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
        &state.write_to_bytes().unwrap(),
    );
}

#[cfg(test)]
pub(super) mod tests {
    use kvengine::dfs::FileType;

    use super::*;
    use crate::store::{
        raft_group_backup::{
            exporting::BackupRegion,
            testing::state::{export_region as initial_region, *},
        },
        tests::new_test_peer_env,
    };

    #[test]
    fn test_export_policy_requires_a_complete_single_keyspace_range() {
        let config = crate::store::raft_group_backup::policy::BackupPolicy::default();
        config
            .update([0, 1, 0x00ff_ffff].map(|id| (id, Some(std::time::Duration::from_secs(300)))));
        for (start, end, enabled) in [
            (b"".as_slice(), b"x\0\0\0".as_slice(), true),
            (b"a".as_slice(), b"z".as_slice(), false),
            (b"".as_slice(), b"x\0\0\x01".as_slice(), false),
            (b"x\0\0\x01".as_slice(), b"x\0\0\x02".as_slice(), true),
            (b"x\0\0\x01a".as_slice(), b"x\0\0\x01z".as_slice(), true),
            (b"x\0\0\x01".as_slice(), b"x\0\0\x03".as_slice(), false),
            (b"x\0\0\x01".as_slice(), b"".as_slice(), false),
            (b"x\xff\xff\xff".as_slice(), b"y\0\0\0".as_slice(), true),
        ] {
            assert_eq!(
                is_export_enabled(&kvengine::ShardRange::new(start, end), &config),
                enabled,
                "range {start:?}..{end:?}"
            );
        }
    }

    #[test]
    fn test_policy_changes_preserve_progress_and_follow_preprocessed_keyspace_range() {
        tikv_util::thread_group::set_properties(Some(Default::default()));
        tikv_util::defer!(tikv_util::thread_group::mark_shutdown());
        let region = initial_region(1, 211, 103);
        let (mut peer, mut ctx, _dir) = new_test_peer_env(&region, None);
        let published = state((10, b"snapshot"), 40, &[]);
        write_export_state(ctx.persist.unclassified_writes(), 103, &region, &published);
        ctx.global
            .engines
            .raft
            .write(std::mem::take(ctx.persist.unclassified_writes()))
            .unwrap();
        ctx.export_batch.notify();
        let stored = load_export_state(&ctx.global.engines.raft, 103);
        let policies = &ctx.global.backup_policy;
        assert!(!peer.peer.export_enabled(policies));
        assert_eq!(peer.peer.export_fence(policies, Some(&published)), u64::MAX);

        policies.update([(1, Some(std::time::Duration::from_secs(300)))]);
        assert!(peer.peer.export_enabled(policies));
        assert_eq!(peer.peer.export_fence(policies, Some(&published)), 40);
        policies.update([(1, None)]);
        assert_eq!(peer.peer.export_fence(policies, Some(&published)), u64::MAX);
        policies.update([(1, Some(std::time::Duration::from_secs(60)))]);
        assert_eq!(load_export_state(&ctx.global.engines.raft, 103), stored);
        assert_eq!(peer.peer.export_fence(policies, Some(&published)), 40);

        // Topology alone changes eligibility, with no new PD event or peer control.
        let meta = peer.peer.mut_store().shard_meta.as_mut().unwrap();
        let single_keyspace = meta.range.clone();
        let (start, _) = ApiV2::get_keyspace_range_by_id(1);
        let (_, end) = ApiV2::get_keyspace_range_by_id(2);
        meta.range = kvengine::ShardRange::new(&start, &end);
        assert!(!peer.peer.export_enabled(policies));
        assert_eq!(peer.peer.export_fence(policies, Some(&published)), u64::MAX);
        peer.peer.mut_store().shard_meta.as_mut().unwrap().range = single_keyspace;
        assert!(peer.peer.export_enabled(policies));
    }

    #[test]
    fn test_epoch_reset_rejects_delayed_updates_and_renews_snapshot() {
        let region = initial_region(1, 211, 103);
        let mut env = export_peer(&region);
        let old = state((10, b"old"), 40, &[(FileType::Sst, 123, 35)]);
        write_export_state(env.ctx.persist.unclassified_writes(), 103, &region, &old);
        let old_reply = env.prepare(BackupRegion::from_region(&region), false);

        // A version change replaces the entire interval before delayed results arrive.
        let mut region = region;
        region.mut_region_epoch().version += 1;
        env.peer.peer.mut_store().preprocessed_region = Some(region.clone());
        let meta = env.peer.peer.mut_store().shard_meta.as_mut().unwrap();
        meta.ver = region.get_region_epoch().version;
        meta.data_sequence = 30;
        meta.seq = 30;
        env.peer.peer.last_applying_idx = 30;
        PreprocessContext::from_raft_context(&mut env.ctx).reset_export_state(103, &region);
        let empty = current_export_state(&env.ctx, 103).unwrap();
        assert_eq!(empty.epoch_version, region.get_region_epoch().version);
        assert!(!empty.has_initial_snapshot());
        assert_eq!(
            env.peer
                .peer
                .export_fence(&env.ctx.global.backup_policy, Some(&old)),
            env.peer.peer.get_store().truncated_index()
        );
        PreprocessContext::from_raft_context(&mut env.ctx).update_export_state(
            103,
            &region,
            RegionExportState {
                epoch_version: old.epoch_version,
                exported_index: 50,
                ..old.clone()
            },
        );
        for epoch_version in [old.epoch_version, empty.epoch_version + 1] {
            let mut incoming = old.clone();
            incoming.epoch_version = epoch_version;
            PreprocessContext::from_raft_context(&mut env.ctx)
                .update_export_state(103, &region, incoming);
        }
        assert_eq!(current_export_state(&env.ctx, 103).unwrap(), empty);

        // An empty state can acquire a snapshot, while old-version preparations fail.
        let reply = env.prepare(BackupRegion::from_region(&region), false);
        env.prepare_publication();
        // Publication now establishes the new epoch's snapshot before backup completes.
        assert!(
            !current_export_state(&env.ctx, 103)
                .unwrap()
                .has_initial_snapshot()
        );
        PreprocessContext::from_raft_context(&mut env.ctx).update_export_state(
            103,
            &region,
            RegionExportState {
                epoch_version: region.get_region_epoch().version,
                exported_index: 30,
                initial_snapshot: Some(new_initial_snapshot(
                    &region,
                    env.peer.peer.get_store().shard_meta.as_ref().unwrap(),
                ))
                .into(),
                ..Default::default()
            },
        );
        env.persist_batch();
        assert!(matches!(
            receive_preparation(old_reply),
            Err(crate::Error::EpochNotMatch(_, _))
        ));
        let renewed = receive_preparation(reply)
            .unwrap()
            .resolve(&env.ctx.global.engines.raft)
            .unwrap();
        assert_eq!(renewed.epoch_version, region.get_region_epoch().version);
        assert_eq!(renewed.get_state().get_initial_snapshot().index, 30);
        assert!(renewed.get_state().dependency_objects.is_empty());

        // Conf changes preserve range-version progress.
        region.mut_region_epoch().conf_ver += 1;
        env.peer.peer.mut_store().preprocessed_region = Some(region.clone());
        PreprocessContext::from_raft_context(&mut env.ctx).update_export_state(
            103,
            &region,
            RegionExportState {
                epoch_version: region.get_region_epoch().version,
                exported_index: 35,
                ..renewed.get_state().clone()
            },
        );
        assert_eq!(
            current_export_state(&env.ctx, 103).unwrap().exported_index,
            35
        );

        // The caller rechecks the epoch after preparation becomes visible.
        let reply = env.prepare(BackupRegion::from_region(&region), false);
        env.prepare_publication();
        region.mut_region_epoch().version += 1;
        PreprocessContext::from_raft_context(&mut env.ctx).reset_export_state(103, &region);
        env.persist_batch();
        receive_preparation(reply)
            .unwrap()
            .resolve(&env.ctx.global.engines.raft)
            .unwrap_err();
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
        let expected = state(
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
        let raft = open_raft(dir.path());
        let mut wb = rfengine::WriteBatch::new();
        write_export_state(&mut wb, 103, &initial_region(13, 211, 103), &joined);
        raft.write(wb).unwrap();
        raft.stop_worker(true);
        drop(raft);
        let recovered = open_raft(dir.path());
        assert_state(load_export_state(&recovered, 103).unwrap(), expected);
    }

    #[test]
    fn test_preparation_waits_for_preprocessing_and_batch_visibility() {
        let region = initial_region(1, 211, 103);
        let mut env = export_peer(&region);
        let index = env.peer.peer.get_store().commit_index();
        env.peer.peer.last_applying_idx = index - 1;
        let requested = BackupRegion::from_region(&region);
        let mut reply = env.prepare(requested.clone(), false);
        env.prepare_publication();
        env.persist_batch();
        assert!(reply.try_recv().unwrap().is_none());

        // Reaching the target queues preparation; visibility releases it.
        env.peer.peer.last_applying_idx = index;
        env.peer.export.schedule();
        env.prepare_publication();
        assert!(reply.try_recv().unwrap().is_none());
        env.persist_batch();
        let target = receive_preparation(reply).unwrap();
        assert_eq!(target.region, region);
        assert_eq!(target.index, index);

        // Preparation failures use the same post-batch notification boundary.
        let mut stale = requested.clone();
        stale.epoch_version += 1;
        let mut stale_reply = env.prepare(stale, false);
        assert!(stale_reply.try_recv().unwrap().is_none());
        env.persist_batch();
        assert!(matches!(
            receive_preparation(stale_reply),
            Err(crate::Error::EpochNotMatch(_, _))
        ));
    }

    /// Builds a snapshot baseline and its published dependency tail.
    pub fn state(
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

    fn export_peer(region: &Region) -> ExportPeer {
        let group = ThreadGroupGuard::enter(Default::default());
        let (mut peer, ctx, dir) = new_test_peer_env(region, None);
        peer.peer.raft_group.raft.state = raft::StateRole::Leader;
        ctx.global
            .backup_policy
            .update([(1, Some(std::time::Duration::from_secs(300)))]);
        ExportPeer {
            peer,
            ctx,
            _dir: dir,
            _group: group,
        }
    }

    /// Opens a test WAL with compaction disabled so the case controls retained
    /// history.
    pub fn open_raft(path: &std::path::Path) -> rfengine::RfEngine {
        let mut config = rfengine::RfEngineConfig::default();
        config.disable_compaction = true;
        rfengine::RfEngine::open(path, &config, None, None).unwrap()
    }
}
