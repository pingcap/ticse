// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use bytes::Buf;
use kvproto::raft_serverpb::PeerState;
use protobuf::Message;
use raftstore::{RegionInfoAccessor, coprocessor::RegionInfoProvider};
use rfenginepb::{RegionExportState, StoreBackupMeta};
use serde::{Deserialize, Serialize};
use tikv_util::{box_err, future::paired_future_callback};

use crate::{
    RaftRouter, RaftStoreRouter, Result,
    store::{
        StoreMsg,
        peer_storage::{RAFT_LOG_EXPORT_STATE_KEY, load_last_peer_state},
        state::RaftState,
        worker::export_state_is_valid,
    },
};

/// Selects the rfstore behavior surrounding a store backup request.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum BackupType {
    /// Creates an ordinary rfengine backup.
    #[default]
    Normal,
    /// Flushes committed-log export and attaches its Region positions.
    CommittedLog,
}

impl BackupType {
    fn is_normal(&self) -> bool {
        *self == Self::Normal
    }
}

/// Store backup request parsed by rfstore.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct BackupConfig {
    #[serde(flatten)]
    engine: rfengine::BackupConfig,
    #[serde(skip_serializing_if = "BackupType::is_normal")]
    backup_type: BackupType,
}

impl BackupConfig {
    /// Creates an rfstore backup request around the engine backup config.
    pub fn new(engine: rfengine::BackupConfig, backup_type: BackupType) -> Self {
        Self {
            engine,
            backup_type,
        }
    }

    /// Returns whether the request uses a lightweight engine backup.
    pub fn is_lightweight(&self) -> bool {
        self.engine.lightweight
    }

    /// Returns the cluster ID carried by the request.
    pub fn cluster_id(&self) -> u64 {
        self.engine.cluster_id
    }

    /// Returns the backup timestamp, when timestamp coordination is requested.
    pub fn backup_ts(&self) -> Option<u64> {
        self.engine.backup_ts
    }

    /// Returns the maximum wait for transactions older than the backup
    /// timestamp.
    pub fn backup_ts_wait_timeout(&self) -> std::time::Duration {
        self.engine.backup_ts_wait_timeout()
    }

    /// Returns the lifetime of the backup timestamp fence.
    pub fn backup_ts_ttl(&self) -> std::time::Duration {
        self.engine.backup_ts_ttl()
    }
}

/// Creates the requested store backup and attaches committed-log positions when
/// requested.
pub async fn backup(
    raft: &rfengine::RfEngine,
    router: RaftRouter,
    region_info_accessor: RegionInfoAccessor,
    config: BackupConfig,
) -> Result<StoreBackupMeta> {
    let backup_type = config.backup_type;
    let (callback, future) = paired_future_callback();
    raft.backup(rfengine::BackupTask::new(callback, config.engine));
    let mut meta = match future.await {
        Ok(result) => result?,
        Err(err) => {
            let err: Box<dyn std::error::Error + Send + Sync> =
                box_err!("failed to wait for rfengine backup: {}", err);
            return Err(err.into());
        }
    };

    if backup_type == BackupType::Normal {
        return Ok(meta);
    }

    let (callback, future) = paired_future_callback();
    router.send_store_msg(StoreMsg::FlushRaftLogExport { callback });
    match future.await {
        Ok(result) => result?,
        Err(err) => {
            let err: Box<dyn std::error::Error + Send + Sync> =
                box_err!("failed to wait for raft log export flush: {}", err);
            return Err(err.into());
        }
    }
    let states = get_region_export_states(raft, &region_info_accessor)?;
    meta.set_region_exports(states.into());
    Ok(meta)
}

fn get_region_export_states(
    raft: &rfengine::RfEngine,
    region_info_accessor: &RegionInfoAccessor,
) -> Result<Vec<RegionExportState>> {
    let mut states = Vec::new();
    for (region_id, peer_id) in raft.get_region_peer_map() {
        let Some(region_info) = region_info_accessor.find_region_by_id(region_id) else {
            continue;
        };
        if !region_info.is_leader()
            || region_info
                .leader_peer()
                .is_none_or(|peer| peer.id != peer_id)
        {
            continue;
        }
        let Some(region_state) = load_last_peer_state(raft, peer_id) else {
            continue;
        };
        if region_state.state != PeerState::Normal {
            continue;
        }
        let region = region_state.get_region();
        if region.id != region_id || !region.peers.iter().any(|peer| peer.id == peer_id) {
            continue;
        }
        let Some(data) = raft.get_state(peer_id, RAFT_LOG_EXPORT_STATE_KEY) else {
            continue;
        };
        let mut state = RegionExportState::new();
        state.merge_from_bytes(&data)?;
        if !export_state_is_valid(
            &state,
            region,
            raft.get_truncated_index(peer_id).unwrap_or_default(),
        ) {
            continue;
        }
        let version = region.get_region_epoch().get_version();
        let Some(data) = raft.get_state(peer_id, &rfengine::raft_state_key(version)) else {
            continue;
        };
        let mut raft_state = RaftState::default();
        raft_state.unmarshal(data.chunk());
        if state.exported_index < raft_state.get_commit() {
            continue;
        }
        states.push(state);
    }
    states.sort_unstable_by_key(|state| state.region_id);
    Ok(states)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_backup_type_wire_compatibility() {
        let normal = serde_json::to_value(BackupConfig::default()).unwrap();
        assert!(normal.get("backup-type").is_none());
        assert_eq!(
            serde_json::from_value::<BackupConfig>(normal)
                .unwrap()
                .backup_type,
            BackupType::Normal
        );

        let committed_log =
            BackupConfig::new(rfengine::BackupConfig::default(), BackupType::CommittedLog);
        assert_eq!(
            serde_json::to_value(committed_log).unwrap()["backup-type"],
            "committed-log"
        );
    }
}
