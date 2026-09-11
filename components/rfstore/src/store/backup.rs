// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use kvproto::{metapb, raft_serverpb::RegionLocalState};
use serde::{Deserialize, Serialize};
use tikv_util::{box_err, future::paired_future_callback};

use crate::{
    Error, RaftRouter, RaftStoreRouter, Result,
    store::{
        StoreMsg,
        peer_storage::{load_last_peer_state, load_peer_raft_state},
        worker::{ExportAdvance, raft_log_export::export_state_is_ready},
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

/// Published Region states or per-Region request-resolution failures.
pub type CommittedLogBackupResults = Vec<(u64, Result<rfenginepb::RegionExport>)>;

pub(super) fn matching_peer(
    raft: &rfengine::RfEngine,
    region_peers: &std::collections::HashMap<u64, u64>,
    requested: &CommittedLogBackupRegion,
) -> Result<(u64, RegionLocalState)> {
    let peer_id = *region_peers
        .get(&requested.region_id)
        .ok_or_else(|| Error::RegionNotFound(requested.region_id, None))?;
    let region_state = load_last_peer_state(raft, peer_id)
        .ok_or_else(|| Error::RegionNotInitialized(requested.region_id))?;
    if region_state.state != kvproto::raft_serverpb::PeerState::Normal {
        return Err(Error::RegionNotFound(requested.region_id, None));
    }
    let region = region_state.get_region();
    if !requested.matches(region) {
        return Err(Error::EpochNotMatch(
            format!(
                "requested {requested:?}, current region {} epoch {}",
                region.id,
                region.get_region_epoch().version
            ),
            vec![region.clone()],
        ));
    }
    if !region.peers.iter().any(|peer| peer.id == peer_id) {
        return Err(Error::RegionNotFound(region.id, None));
    }
    Ok((peer_id, region_state))
}

/// Resolves requested Regions to their current committed Raft log positions,
/// collecting failures so the caller can reject the request before scheduling.
pub(crate) fn committed_log_export_advances(
    raft: &rfengine::RfEngine,
    requested_regions: &[CommittedLogBackupRegion],
) -> (Vec<ExportAdvance>, CommittedLogBackupResults) {
    let region_peers = raft.get_region_peer_map();
    let mut advances = Vec::with_capacity(requested_regions.len());
    let mut errors = Vec::new();
    for requested in requested_regions {
        let peer_id = match matching_peer(raft, &region_peers, requested) {
            Ok((peer_id, _)) => peer_id,
            Err(err) => {
                errors.push((requested.region_id, Err(err)));
                continue;
            }
        };
        let Some(raft_state) = load_peer_raft_state(raft, peer_id, requested.epoch_version) else {
            errors.push((
                requested.region_id,
                Err(export_not_ready(
                    requested.region_id,
                    peer_id,
                    format!(
                        "no commit index captured for peer {peer_id} epoch {}",
                        requested.epoch_version
                    ),
                )),
            ));
            continue;
        };
        advances.push(ExportAdvance {
            region_id: requested.region_id,
            peer_id,
            commit_index: raft_state.get_commit(),
        });
    }
    (advances, errors)
}

/// Checks the publish result against the commit indexes captured for backup.
/// Missing Regions and states that do not cover those indexes are not ready.
pub(crate) fn check_committed_log_backup_results(
    advances: &[ExportAdvance],
    results: CommittedLogBackupResults,
) -> CommittedLogBackupResults {
    let mut pending: std::collections::HashMap<_, _> = advances
        .iter()
        .map(|advance| (advance.region_id, advance))
        .collect();
    let mut checked = Vec::with_capacity(pending.len());
    for (region_id, result) in results {
        let Some(advance) = pending.remove(&region_id) else {
            continue;
        };
        let result = result.and_then(|export| {
            let state = export.get_state();
            if !export_state_is_ready(state, advance.commit_index) {
                return Err(export_not_ready(
                    region_id,
                    advance.peer_id,
                    format!(
                        "export state not ready: exported index {}, captured commit index {}, baseline index {:?}",
                        state.exported_index,
                        advance.commit_index,
                        state.baseline.as_ref().map(|baseline| baseline.index),
                    ),
                ));
            }
            Ok(export)
        });
        checked.push((region_id, result));
    }
    checked.extend(pending.into_iter().map(|(region_id, advance)| {
        (
            region_id,
            Err(export_not_ready(
                region_id,
                advance.peer_id,
                format!(
                    "publish result missing for captured commit index {}",
                    advance.commit_index
                ),
            )),
        )
    }));
    checked
}

fn export_not_ready(region_id: u64, peer_id: u64, message: String) -> Error {
    Error::ExportNotReady {
        region_id,
        peer_id,
        message,
    }
}

/// Exports the requested Regions and checks that the publish result covers
/// their captured commit indexes, returning a state or an error for each
/// Region.
pub async fn collect_committed_log_export_states(
    router: RaftRouter,
    requested_regions: Vec<CommittedLogBackupRegion>,
) -> Result<CommittedLogBackupResults> {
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
    use super::*;
    use crate::store::{RAFT_INIT_LOG_INDEX, tests::new_test_export_engines as new_test_engines};

    #[test]
    fn test_reports_resolution_failures_for_requested_regions() {
        let (engines, _dir) = new_test_engines();
        let region_state = load_last_peer_state(&engines.raft, 1).unwrap();
        let region = region_state.get_region();
        let requested = CommittedLogBackupRegion::from_region(region);
        let mut stale = requested.clone();
        stale.epoch_version += 1;
        let mut missing = requested.clone();
        missing.region_id += 100;
        let requests = vec![requested, stale, missing];
        let (advances, errors) = committed_log_export_advances(&engines.raft, &requests);
        assert_eq!(advances.len(), 1);
        assert_eq!(advances[0].region_id, requests[0].region_id);
        assert_eq!(errors.len(), 2);
        assert_eq!(errors[0].0, requests[1].region_id);
        assert!(matches!(&errors[0].1, Err(Error::EpochNotMatch(..))));
        assert_eq!(errors[1].0, requests[2].region_id);
        assert!(matches!(&errors[1].1, Err(Error::RegionNotFound(..))));
    }

    #[test]
    fn test_captures_requested_region_commit_index() {
        let (engines, _dir) = new_test_engines();
        let region_state = load_last_peer_state(&engines.raft, 1).unwrap();
        let region = region_state.get_region();
        let requested = CommittedLogBackupRegion::from_region(region);
        let requested_regions = vec![requested.clone()];
        let (advances, errors) = committed_log_export_advances(&engines.raft, &requested_regions);
        assert!(errors.is_empty());
        assert_eq!(advances.len(), 1);
        let advance = advances[0];
        assert_eq!(advance.region_id, region.get_id());
        assert_eq!(advance.peer_id, 1);
        assert_eq!(advance.commit_index, RAFT_INIT_LOG_INDEX);

        let mut changed_conf_region = region.clone();
        changed_conf_region.mut_region_epoch().conf_ver += 1;
        assert!(requested.matches(&changed_conf_region));

        let mut stale_request = requested;
        stale_request.epoch_version += 1;
        let stale_regions = vec![stale_request];
        let (advances, errors) = committed_log_export_advances(&engines.raft, &stale_regions);
        assert!(advances.is_empty());
        assert!(matches!(&errors[0].1, Err(Error::EpochNotMatch(..))));
    }

    #[test]
    fn test_captured_commit_index_does_not_follow_later_commits() {
        let (engines, _dir) = new_test_engines();
        let region_state = load_last_peer_state(&engines.raft, 1).unwrap();
        let region = region_state.get_region();
        let requested = CommittedLogBackupRegion::from_region(region);
        let requested_regions = vec![requested];
        let (advances, errors) = committed_log_export_advances(&engines.raft, &requested_regions);
        assert!(errors.is_empty());
        assert_eq!(advances.len(), 1);
        assert_eq!(advances[0].commit_index, RAFT_INIT_LOG_INDEX);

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

        assert_eq!(advances[0].commit_index, RAFT_INIT_LOG_INDEX);

        let (later_advances, errors) =
            committed_log_export_advances(&engines.raft, &requested_regions);
        assert!(errors.is_empty());
        assert_eq!(later_advances[0].commit_index, RAFT_INIT_LOG_INDEX + 1);
    }
}
