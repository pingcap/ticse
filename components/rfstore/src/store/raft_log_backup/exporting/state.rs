// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Peer export policy and post-write batch delivery belong to rfstore.

use std::{
    collections::{BTreeMap, HashMap},
    ops::{Deref, DerefMut},
    sync::Arc,
};

use api_version::ApiV2;
use kvengine::ShardMeta;
use kvproto::metapb::Region;
use rfenginepb::{FileDependency, InitialSnapshot};

use super::FileDependencyKey;
use crate::store::{
    Peer, RaftContext,
    peer::{PreprocessContext, PreprocessRef},
    peer_storage::{encode_snap_data, write_engine_meta, write_engine_meta_diff},
    raft_log_backup,
};

/// Captures an initial-flushed Region snapshot for raft-log backup replay.
/// The archive carries publication state separately from the baseline metadata.
pub fn new_initial_snapshot(region: &Region, meta: &ShardMeta) -> InitialSnapshot {
    let mut snapshot = InitialSnapshot::new();
    snapshot.index = meta.data_sequence;
    let mut cs = meta.to_change_set();
    cs.mut_snapshot().clear_raft_log_backup_region_state();
    snapshot.set_snapshot_data(encode_snap_data(region, &cs));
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

    pub(crate) fn export_fence(&self, config: &raft_log_backup::policy::BackupPolicy) -> u64 {
        if !self.export_enabled(config) {
            return u64::MAX;
        }
        let truncated_index = self.get_store().truncated_index();
        let meta = self.get_store().shard_meta.as_ref().unwrap();
        meta.raft_log_backup_region_state
            .as_ref()
            .filter(|state| state.epoch_version == meta.ver)
            .map_or(truncated_index, |state| state.exported_index)
    }
}

impl PreprocessRef<'_> {
    /// Installs committed publication coverage in the preprocessed metadata.
    /// Local policy changes do not affect committed commands.
    pub(crate) fn update_raft_log_backup_region_state(
        &mut self,
        ctx: &mut PreprocessContext<'_>,
        mut state: RaftLogBackupRegionState,
    ) {
        let meta = self.shard_meta.as_mut().unwrap();
        if state.epoch_version != meta.ver {
            return;
        }
        if let Some(current) = meta
            .raft_log_backup_region_state
            .take()
            .filter(|current| current.epoch_version == meta.ver)
        {
            let mut current = RaftLogBackupRegionState::from(Arc::unwrap_or_clone(current));
            current.join(state);
            state = current;
        }
        meta.raft_log_backup_region_state = Some(Arc::new(state.into()));
        if ctx.cfg.enable_kv_engine_meta_diff {
            write_engine_meta_diff(
                ctx.raft,
                &mut ctx.writes,
                self.peer.id,
                meta,
                None,
                ctx.cfg.kv_engine_meta_diff_rewrite_percent,
            );
        } else {
            write_engine_meta(&mut ctx.writes, self.peer.id, meta);
        }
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
            start_key: region.start_key.into(),
            end_key: region.end_key.into(),
            state: Some(self.into()).into(),
            ..Default::default()
        }
    }

    /// Extends a complete baseline with publication progress in the same range
    /// version, retaining the newer snapshot and its subsequent file
    /// references.
    pub fn join(&mut self, other: Self) {
        let state = &mut self.0;
        let mut other = other.0;
        debug_assert_eq!(state.epoch_version, other.epoch_version);
        if other.has_initial_snapshot()
            && other.get_initial_snapshot().index > state.get_initial_snapshot().index
        {
            state.set_initial_snapshot(other.take_initial_snapshot());
        }
        state.exported_index = state.exported_index.max(other.exported_index);
        let snapshot_index = state.get_initial_snapshot().index;
        let mut dependencies = BTreeMap::<FileDependencyKey, FileDependency>::new();
        for dep in state
            .take_dependency_objects()
            .into_iter()
            .chain(other.take_dependency_objects().into_iter())
        {
            if dep.index <= snapshot_index {
                continue;
            }
            dependencies
                .entry((dep.file_type, dep.file_id))
                .and_modify(|current| current.index = current.index.max(dep.index))
                .or_insert(dep);
        }
        state.dependency_objects = dependencies.into_values().collect();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
