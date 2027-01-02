// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Peer export eligibility and replicated publication progress.

use api_version::ApiV2;
use kvengine::ShardMeta;
use kvproto::metapb::Region;
use rfenginepb::{InitialSnapshot, RaftLogBackupRegionState, RaftLogBackupStateUpdate, RegionMeta};
use tikv_util::warn;

use crate::store::{
    Peer,
    metrics::NATIVE_BR_RAFT_LOG_EXPORT_CAS_MISS_COUNTER,
    peer::{PreprocessContext, PreprocessRef, PreprocessResult, RejectedReason},
    peer_storage::{encode_snap_data, write_engine_meta, write_engine_meta_diff},
    raft_log_backup,
};

/// Captures an initial-flushed Region snapshot for raft-log backup replay.
/// The archive carries publication state separately from the initial snapshot
/// metadata.
pub fn new_initial_snapshot(region: &Region, meta: &ShardMeta) -> InitialSnapshot {
    build_initial_snapshot(region, meta).0
}

/// Returns the encoded snapshot and its file metadata so export can estimate
/// the size without rebuilding or decoding the snapshot.
pub(super) fn build_initial_snapshot(
    region: &Region,
    meta: &ShardMeta,
) -> (InitialSnapshot, kvenginepb::Snapshot) {
    let mut snapshot = InitialSnapshot::new();
    snapshot.index = meta.data_sequence;
    let mut cs = meta.to_change_set();
    cs.mut_snapshot().clear_raft_log_backup_region_state();
    cs.mut_snapshot().clear_raft_log_backup_revision();
    snapshot.set_snapshot_data(encode_snap_data(region, &cs));
    (snapshot, cs.take_snapshot())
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
    let end = if ApiV2::is_default_keyspace(range.keyspace_id) {
        prefix
    } else {
        prefix + 1
    }
    .to_be_bytes();
    range.outer_end.as_ref() <= end.as_slice()
}

impl Peer {
    pub(crate) fn export_fence(&self, config: &raft_log_backup::policy::BackupPolicy) -> u64 {
        let store = self.get_store();
        let Some(meta) = &store.shard_meta else {
            return u64::MAX;
        };
        if !is_export_enabled(&meta.range, config) {
            return u64::MAX;
        }
        meta.raft_log_backup_region_state
            .as_deref()
            .filter(|state| state.epoch_version == meta.ver)
            .map_or(store.truncated_index(), |state| state.replay_index())
    }
}

impl PreprocessRef<'_> {
    /// Installs committed publication coverage in the preprocessed metadata.
    /// Local policy changes do not affect committed commands.
    pub(crate) fn update_raft_log_backup_region_state(
        &mut self,
        ctx: &mut PreprocessContext<'_>,
        mut update: RaftLogBackupStateUpdate,
        entry_index: u64,
    ) -> PreprocessResult {
        let meta = self.shard_meta.as_mut().unwrap();
        let mut state = update
            .state
            .take()
            .expect("published state in Raft CAS command");
        let mismatch = if state.epoch_version != meta.ver {
            Some("epoch_mismatch")
        } else if update.previous_revision != meta.raft_log_backup_revision {
            Some("revision_mismatch")
        } else {
            None
        };
        if let Some(reason) = mismatch {
            NATIVE_BR_RAFT_LOG_EXPORT_CAS_MISS_COUNTER
                .with_label_values(&[reason])
                .inc();
            let prev = meta.raft_log_backup_region_state.as_deref();
            warn!(
                "raft log backup state CAS miss";
                "reason" => reason,
                "store_id" => ctx.store_id,
                "region_id" => meta.id,
                "peer_id" => self.peer.id,
                "entry_index" => entry_index,
                "epoch_version" => meta.ver,
                "incoming_epoch_version" => state.epoch_version,
                "local_revision" => meta.raft_log_backup_revision,
                "previous_revision" => update.previous_revision,
                "prev_exported_index" => prev.map(|s| s.exported_index),
                "incoming_exported_index" => state.exported_index,
                "prev_snapshot_index" => prev.map(|s| s.get_initial_snapshot().index),
                "incoming_snapshot_index" => state.get_initial_snapshot().index,
            );
            return PreprocessResult::Rejected {
                reason: RejectedReason::PreprocessError,
                report_err: Some(crate::Error::ExportCasMiss),
            };
        }
        // A write can enter Raft between capture and proposal. Only the adjacent
        // progress entry extends the certified no-op suffix.
        if state.exported_index.checked_add(1) == Some(entry_index) {
            state.exported_index = entry_index;
        }
        meta.set_raft_log_backup_region_state(entry_index, state);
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
        PreprocessResult::Ok
    }
}

pub(crate) fn into_region_meta(state: RaftLogBackupRegionState, region: Region) -> RegionMeta {
    RegionMeta {
        region_id: region.id,
        epoch_version: region.get_region_epoch().version,
        start_key: region.start_key.into(),
        end_key: region.end_key.into(),
        state: Some(state).into(),
        ..Default::default()
    }
}
