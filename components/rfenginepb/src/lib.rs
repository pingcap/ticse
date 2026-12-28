// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

#![allow(elided_lifetimes_in_paths)]
#![allow(renamed_and_removed_lints)]
#![allow(static_mut_refs)]

pub mod changeset;
pub mod raft_log_backup;
pub use changeset::*;
pub use raft_log_backup::{
    FileDependency, InitialSnapshot, InitialSnapshotRef, RaftEntryRecord, RaftLogBackupMeta,
    RaftLogBackupRegionState, RaftLogBackupResponse, RaftLogBackupStateUpdate, RaftLogSegmentBlock,
    RaftLogSegmentBlockRef, RaftLogSegmentBlockRefEntryType, RaftLogSegmentMeta, RaftLogSegmentRef,
    RegionMeta, RegionMetaResult, RegionMetaResult_oneof_result,
};

impl RaftLogBackupMeta {
    /// Manifest format, independent of the segment and log block formats.
    pub const VERSION: u32 = 1;

    /// Estimated bytes of files and Raft payloads across the captured Regions.
    pub fn estimated_size(&self) -> u64 {
        self.regions
            .iter()
            .map(|region| region.get_state().estimated_size)
            .sum()
    }
}

impl RaftLogBackupRegionState {
    /// Inclusive archive boundary before the certified no-op suffix.
    pub fn replay_index(&self) -> u64 {
        self.nop_after_index
    }
}

// The generated `Debug` implementation is too verbose (especially the
// `keyspace_meta` field), so we provide the `Display`.
impl std::fmt::Display for ClusterBackupMeta {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterBackupMeta")
            .field(
                "stores",
                &format_args!(
                    "[{}]",
                    self.get_stores()
                        .iter()
                        .map(|x| x.to_string())
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
            )
            .field("cluster_id", &self.cluster_id)
            .field("backup_ts", &self.backup_ts)
            .field("alloc_id", &self.alloc_id)
            .field("safe_ts", &self.safe_ts)
            .field("keyspace_meta_cnt", &self.keyspace_meta.len())
            .field("meta_revision", &self.meta_revision)
            .field("is_lightweight", &self.is_lightweight)
            .field("tolerated_err", &self.tolerated_err)
            .finish()
    }
}

impl std::fmt::Display for StoreBackupMeta {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StoreBackupMeta")
            .field("store_id", &self.store_id)
            .field("manifest", &self.get_manifest())
            .field("wal_chunks", &self.get_wal_chunks())
            .field("raft_meta_start_off", &self.raft_meta_start_off)
            .field("epoch", &self.epoch)
            .field("offset", &self.offset)
            .field("keyspace_cnt", &self.keyspace_size.len())
            .finish()
    }
}
