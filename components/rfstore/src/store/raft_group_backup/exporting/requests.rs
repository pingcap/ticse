// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::HashSet;

use kvproto::{errorpb, metapb, raft_serverpb::RegionLocalState};
use raftstore::RegionInfoAccessor;
use serde::{Deserialize, Serialize};
use tikv_util::{box_err, future::paired_future_callback};

use super::control::{Control, EXPORT_CONTROL_KEY, Mode};
use crate::{
    Error, RaftRouter, RaftStoreRouter, Result,
    store::{Callback, CasualMessage, StoreMsg, peer_storage::load_last_peer_state},
};

/// One locally selected Region and range version submitted to a Peer.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BackupRegion {
    /// Region ID assigned by PD.
    pub region_id: u64,
    /// Range version from the Region epoch.
    pub epoch_version: u64,
}

impl BackupRegion {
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

/// Store-side backup or export-control request over encoded, half-open ranges.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RangeRequest {
    /// PD cluster ID expected by the Store.
    pub cluster_id: u64,
    /// Ordered, disjoint ranges. Empty start/end keys denote negative/positive
    /// infinity, respectively.
    pub ranges: Vec<(Vec<u8>, Vec<u8>)>,
}

impl RangeRequest {
    /// Validates the request and selects each intersecting local leader once.
    /// Backup admission rechecks the selected epoch and leadership because
    /// the accessor follows asynchronous Raft notifications.
    pub fn local_leader_regions(
        &self,
        accessor: &RegionInfoAccessor,
    ) -> Result<Vec<metapb::Region>> {
        if self
            .ranges
            .iter()
            .any(|(start, end)| !end.is_empty() && start >= end)
            || self.ranges.windows(2).any(|pair| {
                let (_, end) = &pair[0];
                let (start, _) = &pair[1];
                end.is_empty() || end > start
            })
        {
            return Err(box_err!("ranges must be ordered, disjoint, and nonempty"));
        }
        let mut seen = HashSet::new();
        let mut regions = Vec::new();
        for (start, end) in &self.ranges {
            for info in accessor.get_regions_in_range_opt(start, end, true, false, 0) {
                if info.is_leader() && seen.insert(info.region.id) {
                    regions.push(info.region);
                }
            }
        }
        Ok(regions)
    }
}

/// Published Region states or per-Region request-resolution failures.
pub type BackupResults = Vec<(u64, Result<rfenginepb::RegionExport>)>;

pub(super) fn matching_peer(
    raft: &rfengine::RfEngine,
    region_peers: &std::collections::HashMap<u64, u64>,
    requested: &BackupRegion,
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

/// Prepares all local Peers before requesting one Store-wide publication.
/// Preparation acknowledges preprocessed targets after batch writes become
/// visible. Force requests also capture a minimum snapshot index; completion
/// requires published snapshot and log coverage.
pub async fn collect_export_states(
    router: RaftRouter,
    requested_regions: Vec<BackupRegion>,
    force_generate_initial_snapshot: bool,
) -> BackupResults {
    let mut preparations = Vec::with_capacity(requested_regions.len());
    let mut completions = Vec::with_capacity(requested_regions.len());
    for requested in requested_regions {
        let region_id = requested.region_id;
        let (ready, preparation) = paired_future_callback();
        let (callback, completion) = paired_future_callback();
        router.send_casual_msg(
            region_id,
            CasualMessage::ExportRaftGroupBackup {
                requested,
                force_generate_initial_snapshot,
                ready,
                callback,
            },
        );
        preparations.push(async move { preparation.await.ok().map(|()| region_id) });
        completions.push(async move {
            let result = completion.await.unwrap_or_else(|err| {
                Err(box_err!(
                    "failed to wait for region {} export: {}",
                    region_id,
                    err
                ))
            });
            (region_id, result)
        });
    }
    // A dropped preparation belongs to a waiter that already completed or
    // failed. Its completion carries the result, without requiring a flush.
    let regions = futures::future::join_all(preparations)
        .await
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
    if !regions.is_empty() {
        router.send_store_msg(StoreMsg::FlushRaftGroupBackup {
            regions,
            force_generate_initial_snapshot,
        });
    }
    futures::future::join_all(completions).await
}

/// Rotates each Region's initial snapshot using its latest durable metadata.
/// Covered snapshot indexes succeed without forcing a flush or publication.
pub async fn rotate_initial_snapshots(
    router: RaftRouter,
    regions: Vec<BackupRegion>,
) -> Vec<(u64, std::result::Result<(), errorpb::Error>)> {
    collect_export_states(router, regions, true)
        .await
        .into_iter()
        .map(|(id, result)| (id, result.map(|_| ()).map_err(errorpb::Error::from)))
        .collect()
}

/// Proposes control changes in parallel and waits for each local Raft apply.
/// Success acknowledges the command, independent of later state changes.
pub async fn set_export_enabled(
    raft: &rfengine::RfEngine,
    router: RaftRouter,
    regions: &[BackupRegion],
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
                    Control {
                        current: if enabled {
                            Mode::Running
                        } else {
                            Mode::default()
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

#[cfg(test)]
mod tests {
    use raft::StateRole;
    use raftstore::RegionInfo;

    use super::*;

    #[test]
    fn test_backup_publication_waits_for_all_preparations_and_carries_force_option() {
        use std::{collections::BTreeSet, time::Duration};

        use crate::store::PeerMsg;
        for force in [false, true] {
            let (peer_tx, peers) = crate::raft_router_peer_channel(8);
            let (store_tx, store) = tikv_util::mpsc::unbounded();
            let router = RaftRouter::new(peer_tx, store_tx);
            let requested = [11, 13].map(|region_id| BackupRegion {
                region_id,
                epoch_version: 1,
            });
            let coordinator = std::thread::spawn(move || {
                futures::executor::block_on(collect_export_states(
                    router,
                    requested.to_vec(),
                    force,
                ))
            });
            let mut callbacks = Vec::new();
            for index in 0..2 {
                let (id, message) = peers.recv_timeout(Duration::from_secs(3)).unwrap();
                let PeerMsg::CasualMessage(CasualMessage::ExportRaftGroupBackup {
                    ready,
                    callback,
                    force_generate_initial_snapshot,
                    ..
                }) = *message
                else {
                    panic!("expected backup preparation")
                };
                assert_eq!(force_generate_initial_snapshot, force);
                ready(());
                callbacks.push((id, callback));
                if index == 0 {
                    store.try_recv().unwrap_err();
                }
            }
            let StoreMsg::FlushRaftGroupBackup {
                regions,
                force_generate_initial_snapshot,
            } = store.recv_timeout(Duration::from_secs(3)).unwrap()
            else {
                panic!("expected one Store publication")
            };
            assert_eq!(force_generate_initial_snapshot, force);
            assert_eq!(
                regions.into_iter().collect::<BTreeSet<_>>(),
                BTreeSet::from([11, 13])
            );
            for (region_id, callback) in callbacks {
                callback(Ok(rfenginepb::RegionExport {
                    region_id,
                    ..Default::default()
                }));
            }
            assert_eq!(coordinator.join().unwrap().len(), 2);
            store.try_recv().unwrap_err();
        }
    }

    #[test]
    fn test_range_request_selects_intersecting_leaders_once() {
        let regions = [
            (1, b"a", b"m", StateRole::Leader),
            (2, b"m", b"t", StateRole::Follower),
            (3, b"t", b"z", StateRole::Leader),
        ]
        .iter()
        .map(|(id, start, end, role)| {
            RegionInfo::new(
                metapb::Region {
                    id: *id,
                    start_key: start.to_vec(),
                    end_key: end.to_vec(),
                    ..Default::default()
                },
                *role,
                0,
            )
        })
        .collect();
        let accessor = RegionInfoAccessor::new_with_regions_for_test(regions);
        tikv_util::defer!(accessor.stop());
        let request = RangeRequest {
            cluster_id: 42,
            ranges: vec![
                (b"b".to_vec(), b"c".to_vec()),
                (b"f".to_vec(), b"t".to_vec()),
            ],
        };
        let selected = request.local_leader_regions(&accessor).unwrap();
        assert_eq!(
            selected.iter().map(|region| region.id).collect::<Vec<_>>(),
            vec![1]
        );
        assert_eq!(selected[0].start_key, b"a");
        assert_eq!(selected[0].end_key, b"m");

        for (ranges, expected) in [
            (vec![(Vec::new(), Vec::new())], vec![1, 3]),
            (Vec::new(), Vec::new()),
        ] {
            let request = RangeRequest {
                cluster_id: 42,
                ranges,
            };
            let selected = request.local_leader_regions(&accessor).unwrap();
            assert_eq!(
                selected.iter().map(|region| region.id).collect::<Vec<_>>(),
                expected
            );
        }
    }

    #[test]
    fn test_range_request_rejects_invalid_or_overlapping_ranges() {
        let accessor = RegionInfoAccessor::new_with_regions_for_test(Vec::new());
        tikv_util::defer!(accessor.stop());
        for ranges in [
            vec![(b"b".to_vec(), b"a".to_vec())],
            vec![(b"a".to_vec(), b"a".to_vec())],
            vec![
                (b"a".to_vec(), b"m".to_vec()),
                (b"f".to_vec(), b"z".to_vec()),
            ],
            vec![
                (b"m".to_vec(), b"z".to_vec()),
                (b"a".to_vec(), b"f".to_vec()),
            ],
            vec![(b"a".to_vec(), Vec::new()), (b"m".to_vec(), b"z".to_vec())],
        ] {
            let request = RangeRequest {
                cluster_id: 42,
                ranges,
            };
            request.local_leader_regions(&accessor).unwrap_err();
        }
    }
}
