// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Peer export eligibility and replicated publication progress.

use std::{
    collections::BTreeMap,
    ops::{Deref, DerefMut},
    ptr,
    sync::Arc,
};

use api_version::ApiV2;
use kvengine::ShardMeta;
use kvproto::metapb::Region;
use rfenginepb::{FileDependency, InitialSnapshot};

use super::FileDependencyKey;
use crate::store::{
    Peer,
    peer::{PreprocessContext, PreprocessRef},
    peer_storage::{encode_snap_data, write_engine_meta, write_engine_meta_diff},
    raft_log_backup,
};

/// Captures an initial-flushed Region snapshot for raft-log backup replay.
/// The archive carries publication state separately from the initial snapshot
/// metadata.
pub fn new_initial_snapshot(region: &Region, meta: &ShardMeta, created_at: u64) -> InitialSnapshot {
    let mut snapshot = InitialSnapshot::new();
    snapshot.index = meta.data_sequence;
    snapshot.created_at = created_at;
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
            .as_deref()
            .filter(|state| {
                state.epoch_version == meta.ver && state.get_initial_snapshot().data.is_some()
            })
            .map_or(truncated_index, |state| {
                RaftLogBackupRegionState::from_ref(state).replay_index()
            })
    }
}

impl PreprocessRef<'_> {
    /// Installs committed publication coverage in the preprocessed metadata.
    /// Local policy changes do not affect committed commands.
    pub(crate) fn update_raft_log_backup_region_state(
        &mut self,
        ctx: &mut PreprocessContext<'_>,
        mut state: RaftLogBackupRegionState,
        entry_index: u64,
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
        state.opportunistically_cover_progress_entry(entry_index);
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

/// Raft-log backup progress and initial snapshot for one Region range version.
#[derive(Clone, Debug, Default, PartialEq)]
#[repr(transparent)]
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
    /// Borrows a protobuf state through the domain wrapper.
    pub fn from_ref(state: &rfenginepb::RaftLogBackupRegionState) -> &Self {
        // SAFETY: The transparent wrapper has the same layout and validity
        // requirements as its only field. The returned reference borrows it.
        unsafe { &*ptr::from_ref(state).cast::<Self>() }
    }

    /// Returns the inclusive archive and replay boundary.
    pub fn replay_index(&self) -> u64 {
        self.nop_after_index
    }

    /// Cover the committed export-state command when it follows known coverage.
    /// A write can enter Raft between archive preparation and this proposal.
    pub(crate) fn opportunistically_cover_progress_entry(&mut self, entry_index: u64) {
        if self.get_initial_snapshot().data.is_some()
            && self.exported_index.checked_add(1) == Some(entry_index)
        {
            self.set_coverage(entry_index, self.nop_after_index);
        }
    }

    /// Stores both ends of the certified no-op suffix together.
    fn set_coverage(&mut self, exported_index: u64, nop_after_index: u64) {
        (self.exported_index, self.nop_after_index) = (exported_index, nop_after_index);
    }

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

    /// Extends a complete initial snapshot with publication progress in the
    /// same range version, retaining the newer snapshot and its subsequent
    /// file references.
    pub fn join(&mut self, mut other: Self) {
        debug_assert_eq!(self.epoch_version, other.epoch_version);
        let replace_snapshot = other.get_initial_snapshot().data.is_some()
            && other.snapshot_order() > self.snapshot_order();
        if replace_snapshot {
            self.set_initial_snapshot(other.take_initial_snapshot());
        }
        if self.get_initial_snapshot().data.is_none() {
            return;
        }
        if (other.exported_index, other.nop_after_index)
            > (self.exported_index, self.nop_after_index)
        {
            self.set_coverage(other.exported_index, other.nop_after_index);
        }
        let snapshot_index = self.get_initial_snapshot().index;
        let mut dependencies = BTreeMap::<FileDependencyKey, FileDependency>::new();
        for dep in self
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
        self.dependency_objects = dependencies.into_values().collect();
    }

    fn snapshot_order(&self) -> (u64, Option<u64>) {
        // Raft snapshots guarantee logical data consistency. For entries that do
        // not write the memtable, PeerMsgHandler::on_raft_log_gc_tick can advance
        // data_sequence locally. Comparing it first could let another peer's
        // older snapshot replace a more recently generated initial snapshot.
        let snapshot = self.get_initial_snapshot();
        (
            snapshot.created_at.max(snapshot.index),
            snapshot.data.as_ref().map(|_| snapshot.index),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_join_after_ingest_preserves_newer_capture_with_lower_data_sequence() {
        let mut meta = ShardMeta::default();
        let mut ingest = kvengine::new_change_set(meta.id, meta.ver);
        ingest.sequence = 130;
        ingest
            .mut_ingest_files()
            .table_creates
            .push(kvenginepb::TableCreate {
                id: 42,
                level: kvengine::WRITE_CF_BOTTOM_LEVEL,
                ..Default::default()
            });
        meta.apply_change_set(&ingest);
        let mut state = RaftLogBackupRegionState::from(Arc::unwrap_or_clone(
            meta.raft_log_backup_region_state.unwrap(),
        ));
        let publication = |capture, data_sequence| {
            let mut update = RaftLogBackupRegionState::default();
            update.set_coverage(capture, capture);
            let snapshot = update.mut_initial_snapshot();
            snapshot.created_at = capture;
            snapshot.index = data_sequence;
            snapshot.mut_in_segment().segment_meta_id = data_sequence;
            update
        };

        let old = publication(125, 120);
        state.join(old.clone());
        assert!(state.get_initial_snapshot().data.is_none());
        assert_eq!(state.exported_index, 0);

        let fresh = publication(130, 100);
        state.join(fresh.clone());
        state.join(old);
        assert_eq!(state, fresh);

        let advanced_gc = publication(130, 115);
        state.join(advanced_gc.clone());
        state.join(fresh);
        assert_eq!(state, advanced_gc);
    }
}
