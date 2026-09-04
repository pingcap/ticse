// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use kvproto::metapb;
use serde::{Deserialize, Serialize};
use tikv_util::{box_err, future::paired_future_callback};

use crate::{
    RaftRouter, RaftStoreRouter, Result,
    store::{
        StoreMsg,
        peer_storage::{load_last_peer_state, load_peer_raft_state},
        worker::{
            ExportAdvance, baseline_restores_region, export_state_is_ready, load_export_state,
        },
    },
};

/// One Region and range version requested by a committed-log backup
/// coordinator.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct CommittedLogBackupRegion {
    /// Region ID assigned by PD.
    pub region_id: u64,
    /// Range version from the Region epoch.
    pub epoch_version: u64,
}

impl CommittedLogBackupRegion {
    /// Captures the Region identity and range version used by a backup request.
    pub fn from_region(region: &metapb::Region) -> Self {
        Self {
            region_id: region.get_id(),
            epoch_version: region.get_region_epoch().get_version(),
        }
    }

    /// Returns whether the request still identifies this Region and range
    /// version.
    pub fn matches(&self, region: &metapb::Region) -> bool {
        self.region_id == region.get_id()
            && self.epoch_version == region.get_region_epoch().get_version()
    }
}

/// Request for the durable committed-log positions of specific Regions.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct CommittedLogBackupRequest {
    /// PD cluster ID expected by the Store.
    pub cluster_id: u64,
    /// Regions whose committed logs must be exported.
    pub regions: Vec<CommittedLogBackupRegion>,
}

fn matching_peer(
    raft: &rfengine::RfEngine,
    region_peers: &std::collections::HashMap<u64, u64>,
    requested: &CommittedLogBackupRegion,
) -> Option<(u64, kvproto::raft_serverpb::RegionLocalState)> {
    let peer_id = *region_peers.get(&requested.region_id)?;
    let region_state = load_last_peer_state(raft, peer_id)?;
    if region_state.state != kvproto::raft_serverpb::PeerState::Normal {
        return None;
    }
    let region = region_state.get_region();
    if !requested.matches(region) || !region.peers.iter().any(|peer| peer.id == peer_id) {
        return None;
    }
    Some((peer_id, region_state))
}

/// Resolves requested Regions to their current committed Raft log positions.
pub(crate) fn committed_log_export_advances(
    raft: &rfengine::RfEngine,
    requested_regions: &[CommittedLogBackupRegion],
) -> Vec<ExportAdvance> {
    let region_peers = raft.get_region_peer_map();
    let mut advances = Vec::with_capacity(requested_regions.len());
    for requested in requested_regions {
        let Some((peer_id, _)) = matching_peer(raft, &region_peers, requested) else {
            continue;
        };
        let Some(raft_state) = load_peer_raft_state(raft, peer_id, requested.epoch_version) else {
            continue;
        };
        advances.push(ExportAdvance {
            region_id: requested.region_id,
            peer_id,
            commit_index: raft_state.get_commit(),
        });
    }
    advances
}

/// Returns requested Region states that still match their ID and range version
/// and have reached the commit positions captured for this request.
pub(crate) fn load_committed_log_export_states(
    raft: &rfengine::RfEngine,
    requested_regions: &[CommittedLogBackupRegion],
    advances: &[ExportAdvance],
) -> Result<Vec<rfenginepb::RegionExport>> {
    let region_peers = raft.get_region_peer_map();
    let mut exports = Vec::with_capacity(requested_regions.len());
    for requested in requested_regions {
        let Some((peer_id, region_state)) = matching_peer(raft, &region_peers, requested) else {
            continue;
        };
        let region = region_state.get_region();
        let Some(target_index) = advances
            .iter()
            .find(|advance| advance.region_id == requested.region_id && advance.peer_id == peer_id)
            .map(|advance| advance.commit_index)
        else {
            continue;
        };
        let Some(state) = load_export_state(raft, peer_id)? else {
            continue;
        };
        if export_state_is_ready(&state, target_index) && baseline_restores_region(&state, region) {
            let mut export = rfenginepb::RegionExport::new();
            export.region_id = region.id;
            export.epoch_version = region.get_region_epoch().version;
            export.start_key = region.start_key.clone();
            export.end_key = region.end_key.clone();
            export.set_state(state);
            exports.push(export);
        }
    }
    exports.sort_unstable_by_key(|export| export.region_id);
    Ok(exports)
}

/// Exports requested Regions through their current commit indexes and returns
/// the resulting durable positions from this Store.
pub async fn collect_committed_log_export_states(
    router: RaftRouter,
    requested_regions: Vec<CommittedLogBackupRegion>,
) -> Result<Vec<rfenginepb::RegionExport>> {
    let (callback, future) = paired_future_callback();
    router.send_store_msg(StoreMsg::ExportCommittedLogs {
        regions: requested_regions,
        callback,
    });
    match future.await {
        Ok(result) => result,
        Err(err) => {
            let err: Box<dyn std::error::Error + Send + Sync> =
                box_err!("failed to wait for committed log export: {}", err);
            Err(err.into())
        }
    }
}

#[cfg(test)]
mod tests {
    use kvengine::ShardMeta;

    use super::*;
    use crate::store::{
        RAFT_INIT_LOG_INDEX, peer_storage::encode_snap_data, tests::new_test_engines,
        worker::apply_export_state,
    };

    fn export_state(region: &metapb::Region, index: u64) -> rfenginepb::RegionExportState {
        let mut shard_meta = ShardMeta::default();
        shard_meta.id = region.id;
        shard_meta.ver = region.get_region_epoch().version;
        shard_meta.data_sequence = index;
        let mut baseline = rfenginepb::RaftLogBaseline::new();
        baseline.index = index;
        baseline.snapshot_data = encode_snap_data(region, &shard_meta.to_change_set()).to_vec();

        let mut state = rfenginepb::RegionExportState::new();
        state.exported_index = index;
        state.set_baseline(baseline);
        state
    }

    #[test]
    fn test_finish_requested_region_export() {
        let (engines, _dir) = new_test_engines();
        let region_state = load_last_peer_state(&engines.raft, 1).unwrap();
        let region = region_state.get_region();
        let requested = CommittedLogBackupRegion::from_region(region);
        let requested_regions = vec![requested.clone()];
        let advances = committed_log_export_advances(&engines.raft, &requested_regions);
        assert_eq!(advances.len(), 1);
        let advance = advances[0];
        assert_eq!(advance.region_id, region.get_id());
        assert_eq!(advance.peer_id, 1);
        assert_eq!(advance.commit_index, RAFT_INIT_LOG_INDEX);

        let state = export_state(region, RAFT_INIT_LOG_INDEX);
        apply_export_state(&engines.raft, 1, region, &state).unwrap();

        let exports =
            load_committed_log_export_states(&engines.raft, &requested_regions, &advances).unwrap();
        assert_eq!(exports.len(), 1);
        assert_eq!(exports[0].region_id, region.id);
        assert_eq!(exports[0].epoch_version, region.get_region_epoch().version);
        assert_eq!(exports[0].start_key, region.start_key);
        assert_eq!(exports[0].end_key, region.end_key);
        assert_eq!(exports[0].get_state(), &state);

        let mut changed_conf_region = region.clone();
        changed_conf_region.mut_region_epoch().conf_ver += 1;
        assert!(requested.matches(&changed_conf_region));

        let mut stale_request = requested;
        stale_request.epoch_version += 1;
        let stale_regions = vec![stale_request];
        assert!(committed_log_export_advances(&engines.raft, &stale_regions).is_empty());
        assert!(
            load_committed_log_export_states(&engines.raft, &stale_regions, &[])
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn test_finish_uses_commit_index_captured_for_request() {
        let (engines, _dir) = new_test_engines();
        let region_state = load_last_peer_state(&engines.raft, 1).unwrap();
        let region = region_state.get_region();
        let requested = CommittedLogBackupRegion::from_region(region);
        let requested_regions = vec![requested];
        let advances = committed_log_export_advances(&engines.raft, &requested_regions);
        assert_eq!(advances.len(), 1);
        assert_eq!(advances[0].commit_index, RAFT_INIT_LOG_INDEX);

        let state = export_state(region, RAFT_INIT_LOG_INDEX);
        apply_export_state(&engines.raft, 1, region, &state).unwrap();

        let mut raft_state =
            load_peer_raft_state(&engines.raft, 1, region.get_region_epoch().get_version())
                .unwrap();
        let mut hard_state = raft_state.get_hard_state();
        hard_state.set_commit(RAFT_INIT_LOG_INDEX + 1);
        raft_state.set_hard_state(&hard_state);
        raft_state.set_last_index(RAFT_INIT_LOG_INDEX + 1);
        let mut wb = rfengine::WriteBatch::new();
        wb.set_state(
            1,
            region.get_id(),
            0,
            &rfengine::raft_state_key(region.get_region_epoch().get_version()),
            &raft_state.marshal(),
        );
        engines.raft.write(wb).unwrap();

        let exports =
            load_committed_log_export_states(&engines.raft, &requested_regions, &advances).unwrap();
        assert_eq!(exports.len(), 1);
        assert_eq!(exports[0].get_state(), &state);

        let later_advances = committed_log_export_advances(&engines.raft, &requested_regions);
        assert_eq!(later_advances[0].commit_index, RAFT_INIT_LOG_INDEX + 1);
        assert!(
            load_committed_log_export_states(&engines.raft, &requested_regions, &later_advances,)
                .unwrap()
                .is_empty()
        );
    }
}
