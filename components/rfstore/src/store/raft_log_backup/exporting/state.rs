// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Peer export policy and post-write batch delivery belong to rfstore.

use std::{
    collections::HashMap,
    ops::{Deref, DerefMut},
};

use api_version::ApiV2;
use kvengine::ShardMeta;
use kvproto::metapb::Region;
use protobuf::Message;
use rfenginepb::{FileDependency, InitialSnapshot};

use crate::store::{
    Peer, RaftContext,
    peer::PreprocessContext,
    peer_storage::{RAFT_LOG_BACKUP_REGION_STATE_KEY, encode_snap_data},
    raft_log_backup,
};

/// Captures an initial-flushed Region snapshot for raft-log backup replay.
pub fn new_initial_snapshot(region: &Region, meta: &ShardMeta) -> InitialSnapshot {
    let mut snapshot = InitialSnapshot::new();
    snapshot.index = meta.data_sequence;
    snapshot.set_snapshot_data(encode_snap_data(region, &meta.to_change_set()).to_vec());
    snapshot
}

/// Checks keyspace policy for a complete preprocessed shard range without
/// allocating keyspace boundary buffers.
pub fn is_export_enabled(
    range: &kvengine::ShardRange,
    config: &raft_log_backup::policy::BackupPolicy,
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
    /// Queues background publication after Raft progress. The worker delivers
    /// these hints only after the batch becomes visible in rfengine.
    pub(crate) fn schedule_export(&self, ctx: &mut RaftContext) {
        if self.is_leader() && self.export_enabled(&ctx.global.backup_policy) {
            ctx.export_batch.regions.entry(self.region_id).or_default();
        }
    }

    /// Committed prefix whose metadata and range-version changes are
    /// preprocessed. Publication reads it only after this Raft batch
    /// becomes visible in rfengine.
    pub(crate) fn backupable_index(&self) -> u64 {
        self.last_applying_idx
    }

    /// Queries current keyspace policy for the complete preprocessed shard
    /// range.
    pub fn export_enabled(&self, config: &raft_log_backup::policy::BackupPolicy) -> bool {
        let Some(meta) = self.get_store().shard_meta.as_ref() else {
            return false;
        };
        is_export_enabled(&meta.range, config)
    }

    pub(crate) fn export_fence(
        &self,
        config: &raft_log_backup::policy::BackupPolicy,
        state: Option<&RaftLogBackupRegionState>,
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
    pub(crate) fn update_raft_log_backup_region_state(
        &mut self,
        peer_id: u64,
        region: &Region,
        mut state: RaftLogBackupRegionState,
    ) {
        if state.epoch_version != region.get_region_epoch().version {
            return;
        }
        let current = self
            .writes
            .get_state(peer_id, RAFT_LOG_BACKUP_REGION_STATE_KEY)
            .and_then(RaftLogBackupRegionState::decode)
            .or_else(|| RaftLogBackupRegionState::load(self.raft, peer_id));
        if let Some(mut current) = current.filter(|s| s.epoch_version == state.epoch_version) {
            current.join(state);
            state = current;
        }
        state.write(&mut self.writes, peer_id, region);
    }

    /// Starts a new export interval in the triggering event's write batch.
    pub(crate) fn reset_raft_log_backup_region_state(&mut self, peer_id: u64, region: &Region) {
        let state = RaftLogBackupRegionState::from(rfenginepb::RaftLogBackupRegionState {
            epoch_version: region.get_region_epoch().version,
            ..Default::default()
        });
        state.write(&mut self.writes, peer_id, region);
    }
}

/// Store publication hints, carrying no entry data or exported progress.
#[derive(Default)]
pub(crate) struct RegenerateSnapshotGauge {
    /// Region ID to its force-generate option, combined with OR across
    /// requests.
    pub regions: HashMap<u64, bool>,
    pub bytes: usize,
}

impl RegenerateSnapshotGauge {
    pub fn extend(&mut self, other: Self) {
        for (region, force) in other.regions {
            *self.regions.entry(region).or_default() |= force;
        }
        self.bytes = self.bytes.saturating_add(other.bytes);
    }
}

/// Raft-log backup progress and replay baseline for one Region range version.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RaftLogBackupRegionState(rfenginepb::RaftLogBackupRegionState);

impl From<rfenginepb::RaftLogBackupRegionState> for RaftLogBackupRegionState {
    fn from(state: rfenginepb::RaftLogBackupRegionState) -> Self {
        Self(state)
    }
}

impl From<RaftLogBackupRegionState> for rfenginepb::RaftLogBackupRegionState {
    fn from(state: RaftLogBackupRegionState) -> Self {
        state.0
    }
}

impl Deref for RaftLogBackupRegionState {
    type Target = rfenginepb::RaftLogBackupRegionState;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for RaftLogBackupRegionState {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl RaftLogBackupRegionState {
    /// Combines published coverage with the Region identity frozen for export.
    pub fn into_region_meta(self, region: Region) -> rfenginepb::RegionMeta {
        rfenginepb::RegionMeta {
            region_id: region.id,
            epoch_version: region.get_region_epoch().version,
            start_key: region.start_key,
            end_key: region.end_key,
            state: Some(self.into()).into(),
            ..Default::default()
        }
    }

    /// Loads the state visible in rfengine for this Peer.
    pub fn load(raft: &rfengine::RfEngine, peer_id: u64) -> Option<Self> {
        let data = raft.get_state(peer_id, RAFT_LOG_BACKUP_REGION_STATE_KEY)?;
        Self::decode(&data)
    }

    fn decode(data: &[u8]) -> Option<Self> {
        if data.is_empty() {
            return None;
        }
        Some(Self(
            protobuf::parse_from_bytes(data).expect("rfstore writes valid export state"),
        ))
    }

    /// Reads pending batch writes before the state visible in rfengine.
    pub(crate) fn current(ctx: &RaftContext, peer_id: u64) -> Option<Self> {
        if let Some(data) = ctx
            .persist
            .get_state(peer_id, RAFT_LOG_BACKUP_REGION_STATE_KEY)
        {
            return Self::decode(data);
        }
        Self::load(&ctx.global.engines.raft, peer_id)
    }

    /// Loads a usable export state covering at least `min_index`.
    pub fn load_ready(raft: &rfengine::RfEngine, peer_id: u64, min_index: u64) -> Option<Self> {
        Self::load(raft, peer_id)
            .filter(|state| state.has_initial_snapshot() && state.exported_index >= min_index)
    }

    /// Joins progress within one range version. Selects the initial snapshot
    /// with the larger index and retains only later file references.
    /// Returns whether the state changed; different range versions are ignored.
    pub fn join(&mut self, other: Self) -> bool {
        let state = &mut self.0;
        let mut other = other.0;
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

    /// Saves the state in the committed-entry preprocessing batch.
    pub fn write(&self, wb: &mut rfengine::WriteBatch, peer_id: u64, region: &Region) {
        let keyspace_id = ApiV2::get_u32_keyspace_id_by_key(&region.start_key).unwrap_or_default();
        wb.set_state(
            peer_id,
            region.id,
            keyspace_id,
            RAFT_LOG_BACKUP_REGION_STATE_KEY,
            &self.write_to_bytes().unwrap(),
        );
    }
}

#[cfg(test)]
pub(super) mod tests {
    use kvengine::dfs::FileType;

    use super::*;
    use crate::store::{
        raft_log_backup::testing::state::{export_region as initial_region, *},
        tests::new_test_peer_env,
    };

    #[test]
    fn test_export_policy_requires_a_complete_single_keyspace_range() {
        let config = crate::store::raft_log_backup::policy::BackupPolicy::default();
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
        published.write(ctx.persist.unclassified_writes(), 103, &region);
        ctx.global
            .engines
            .raft
            .write(std::mem::take(ctx.persist.unclassified_writes()))
            .unwrap();
        let stored = RaftLogBackupRegionState::load(&ctx.global.engines.raft, 103);
        let policies = &ctx.global.backup_policy;
        assert!(!peer.peer.export_enabled(policies));
        assert_eq!(peer.peer.export_fence(policies, Some(&published)), u64::MAX);

        policies.update([(1, Some(std::time::Duration::from_secs(300)))]);
        assert!(peer.peer.export_enabled(policies));
        assert_eq!(peer.peer.export_fence(policies, Some(&published)), 40);
        policies.update([(1, None)]);
        assert_eq!(peer.peer.export_fence(policies, Some(&published)), u64::MAX);
        policies.update([(1, Some(std::time::Duration::from_secs(60)))]);
        assert_eq!(
            RaftLogBackupRegionState::load(&ctx.global.engines.raft, 103),
            stored
        );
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
        old.write(env.ctx.persist.unclassified_writes(), 103, &region);

        // A version change replaces the entire interval before delayed results arrive.
        let mut region = region;
        region.mut_region_epoch().version += 1;
        env.peer.peer.mut_store().preprocessed_region = Some(region.clone());
        let meta = env.peer.peer.mut_store().shard_meta.as_mut().unwrap();
        meta.ver = region.get_region_epoch().version;
        meta.data_sequence = 30;
        meta.seq = 30;
        env.peer.peer.last_applying_idx = 30;
        PreprocessContext::from_raft_context(&mut env.ctx)
            .reset_raft_log_backup_region_state(103, &region);
        let empty = RaftLogBackupRegionState::current(&env.ctx, 103).unwrap();
        assert_eq!(empty.epoch_version, region.get_region_epoch().version);
        assert!(!empty.has_initial_snapshot());
        assert_eq!(
            env.peer
                .peer
                .export_fence(&env.ctx.global.backup_policy, Some(&old)),
            env.peer.peer.get_store().truncated_index()
        );
        PreprocessContext::from_raft_context(&mut env.ctx).update_raft_log_backup_region_state(
            103,
            &region,
            rfenginepb::RaftLogBackupRegionState {
                epoch_version: old.epoch_version,
                exported_index: 50,
                ..old.clone().into()
            }
            .into(),
        );
        for epoch_version in [old.epoch_version, empty.epoch_version + 1] {
            let mut incoming = old.clone();
            incoming.epoch_version = epoch_version;
            PreprocessContext::from_raft_context(&mut env.ctx)
                .update_raft_log_backup_region_state(103, &region, incoming);
        }
        assert_eq!(
            RaftLogBackupRegionState::current(&env.ctx, 103).unwrap(),
            empty
        );

        // Publication establishes a snapshot for the new epoch.
        assert!(
            !RaftLogBackupRegionState::current(&env.ctx, 103)
                .unwrap()
                .has_initial_snapshot()
        );
        PreprocessContext::from_raft_context(&mut env.ctx).update_raft_log_backup_region_state(
            103,
            &region,
            rfenginepb::RaftLogBackupRegionState {
                epoch_version: region.get_region_epoch().version,
                exported_index: 30,
                initial_snapshot: Some(new_initial_snapshot(
                    &region,
                    env.peer.peer.get_store().shard_meta.as_ref().unwrap(),
                ))
                .into(),
                ..Default::default()
            }
            .into(),
        );
        env.persist_batch();
        let renewed = RaftLogBackupRegionState::load(&env.ctx.global.engines.raft, 103).unwrap();
        assert_eq!(renewed.epoch_version, region.get_region_epoch().version);
        assert_eq!(renewed.get_initial_snapshot().index, 30);
        assert!(renewed.dependency_objects.is_empty());

        // Conf changes preserve range-version progress.
        region.mut_region_epoch().conf_ver += 1;
        env.peer.peer.mut_store().preprocessed_region = Some(region.clone());
        PreprocessContext::from_raft_context(&mut env.ctx).update_raft_log_backup_region_state(
            103,
            &region,
            rfenginepb::RaftLogBackupRegionState {
                epoch_version: region.get_region_epoch().version,
                exported_index: 35,
                ..renewed.clone().into()
            }
            .into(),
        );
        assert_eq!(
            RaftLogBackupRegionState::current(&env.ctx, 103)
                .unwrap()
                .exported_index,
            35
        );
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
            joined.join(update.clone());
        }
        assert_state(joined.clone(), expected.clone());

        let dir = tempfile::tempdir().unwrap();
        let raft = open_raft(dir.path());
        let mut wb = rfengine::WriteBatch::new();
        joined.write(&mut wb, 103, &initial_region(13, 211, 103));
        raft.write(wb).unwrap();
        raft.stop_worker(true);
        drop(raft);
        let recovered = open_raft(dir.path());
        assert_state(
            RaftLogBackupRegionState::load(&recovered, 103).unwrap(),
            expected,
        );
    }

    /// Builds a snapshot baseline and its published dependency tail.
    pub fn state(
        snapshot: (u64, &[u8]),
        exported_index: u64,
        dependencies: &[(FileType, u64, u64)],
    ) -> RaftLogBackupRegionState {
        let mut state = rfenginepb::RaftLogBackupRegionState::new();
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
        state.into()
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
