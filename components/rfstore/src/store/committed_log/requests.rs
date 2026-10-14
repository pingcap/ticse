// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use kvproto::{errorpb, metapb, raft_serverpb::RegionLocalState};
use serde::{Deserialize, Serialize};
use tikv_util::{box_err, future::paired_future_callback};

use super::control::{EXPORT_CONTROL_KEY, ExportControl, ExportMode};
use crate::{
    Error, RaftRouter, RaftStoreRouter, Result,
    store::{Callback, CasualMessage, StoreMsg, peer_storage::load_last_peer_state},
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

/// Request to change committed-log export for specific Regions.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct CommittedLogControlRequest {
    /// PD cluster ID expected by the Store.
    pub cluster_id: u64,
    /// Regions whose committed-log export mode must change.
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

/// Requests export on each local Peer. Scheduling and result collection belong
/// to rfstore; the export worker has no backup request state.
pub async fn collect_committed_log_export_states(
    router: RaftRouter,
    requested_regions: Vec<CommittedLogBackupRegion>,
) -> Result<CommittedLogBackupResults> {
    Ok(
        futures::future::join_all(requested_regions.into_iter().map(|requested| {
            let router = router.clone();
            async move {
                let region_id = requested.region_id;
                let (callback, future) = paired_future_callback();
                router.send_casual_msg(
                    region_id,
                    CasualMessage::ExportCommittedLogs {
                        requested,
                        callback,
                    },
                );
                let result = future.await.unwrap_or_else(|err| {
                    Err(box_err!(
                        "failed to wait for region {} export: {}",
                        region_id,
                        err
                    ))
                });
                (region_id, result)
            }
        }))
        .await,
    )
}

/// Proposes control changes in parallel and waits for each local Raft apply.
/// Success acknowledges the command, independent of later state changes.
pub async fn set_export_enabled(
    raft: &rfengine::RfEngine,
    router: RaftRouter,
    regions: &[CommittedLogBackupRegion],
    enabled: bool,
) -> Vec<(u64, std::result::Result<(), errorpb::Error>)> {
    let region_peers = raft.get_region_peer_map();
    futures::future::join_all(regions.iter().map(|requested| {
        let region_peers = &region_peers;
        let router = router.clone();
        async move {
            let result = async move {
                let (_, state) = matching_peer(raft, region_peers, requested)?;
                let mut cs = kvengine::new_change_set(requested.region_id, requested.epoch_version);
                cs.set_property_key(EXPORT_CONTROL_KEY.to_owned());
                cs.set_property_value(
                    ExportControl {
                        current: if enabled {
                            ExportMode::Running
                        } else {
                            ExportMode::default()
                        },
                    }
                    .encode(),
                );
                let (callback, future) = tikv_util::future::paired_future_callback();
                router.send_store_msg(StoreMsg::ProposeEngineChangeSet {
                    region_id: requested.region_id,
                    cs,
                    expected_region_epoch: Some(state.get_region().get_region_epoch().clone()),
                    callback: Callback::write(Box::new(move |response| {
                        callback(response.response)
                    })),
                });
                let mut response = future.await.map_err(|err| {
                    errorpb::Error::from(crate::Error::Other(tikv_util::box_err!(err)))
                })?;
                if response.get_header().has_error() {
                    return Err(response.mut_header().take_error());
                }
                Ok(())
            }
            .await;
            (requested.region_id, result)
        }
    }))
    .await
}
