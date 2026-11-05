// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::{HashMap, HashSet};

use futures::channel::oneshot;
use kvproto::{errorpb, metapb, raft_serverpb::RegionLocalState};
use raftstore::RegionInfoAccessor;
use serde::{Deserialize, Serialize};
use tikv_util::box_err;

use super::{
    control::{Control, EXPORT_CONTROL_KEY, Mode},
    state::load_export_state,
};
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
    /// Backup requests refresh the initial snapshot from current durable
    /// metadata. Export-control requests ignore this option.
    #[serde(default)]
    pub force_generate_initial_snapshot: bool,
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

/// Per-Region publication results, independent of backup request targets.
/// Errors describe publication work; callers decide how to return them.
pub type FlushResults = HashMap<u64, std::result::Result<(), String>>;

/// Backup coverage captured during admission and returned after preprocessing.
#[derive(Debug)]
pub struct BackupTarget {
    pub(crate) region: metapb::Region,
    pub(crate) peer_id: u64,
    pub(crate) index: u64,
    // Minimum baseline requested by a force publication; ordinary backups use zero.
    pub(crate) snapshot_index: u64,
}

impl BackupTarget {
    /// Resolves visible coverage, returning the target when publication is
    /// needed.
    pub(super) fn resolve(
        self,
        raft: &rfengine::RfEngine,
    ) -> std::result::Result<rfenginepb::RegionExport, Self> {
        let epoch_version = self.region.get_region_epoch().version;
        let Some(state) = load_export_state(raft, self.peer_id).filter(|state| {
            state.epoch_version == epoch_version
                && state.has_initial_snapshot()
                && state.exported_index >= self.index
                && state.get_initial_snapshot().index >= self.snapshot_index
        }) else {
            return Err(self);
        };
        let mut export = rfenginepb::RegionExport::new();
        export.region_id = self.region.id;
        export.epoch_version = epoch_version;
        export.start_key = self.region.start_key;
        export.end_key = self.region.end_key;
        export.set_state(state);
        Ok(export)
    }
}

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

enum PreparedBackup {
    Complete(rfenginepb::RegionExport),
    Pending(BackupTarget),
}

/// Prepares local Peers, publishes uncovered targets in one Store flush, and
/// resolves each request against visible coverage. Targets and final errors
/// remain owned by this caller throughout publication.
pub async fn collect_export_states(
    raft: &rfengine::RfEngine,
    router: RaftRouter,
    requested_regions: Vec<BackupRegion>,
    force_generate_initial_snapshot: bool,
) -> BackupResults {
    let mut preparations = Vec::with_capacity(requested_regions.len());
    for requested in requested_regions {
        let region_id = requested.region_id;
        let (preparation, prepared) = oneshot::channel();
        router.send_casual_msg(
            region_id,
            CasualMessage::PrepareRaftGroupBackup {
                requested,
                force_generate_initial_snapshot,
                preparation,
            },
        );
        preparations.push(async move {
            let result = prepared
                .await
                .unwrap_or_else(|err| {
                    Err(box_err!(
                        "failed to prepare region {} export: {}",
                        region_id,
                        err
                    ))
                })
                .map(|target| match target.resolve(raft) {
                    Ok(export) => PreparedBackup::Complete(export),
                    Err(target) => PreparedBackup::Pending(target),
                });
            (region_id, result)
        });
    }
    // Resolve already covered targets as each preparation arrives, independently
    // of slower Peers. Only uncovered targets participate in the flush.
    let preparations = futures::future::join_all(preparations).await;
    let regions = preparations
        .iter()
        .filter_map(|(id, result)| matches!(result, Ok(PreparedBackup::Pending(_))).then_some(*id))
        .collect::<Vec<_>>();
    let publication = if regions.is_empty() {
        None
    } else {
        let (completion, published) = oneshot::channel();
        router.send_store_msg(StoreMsg::FlushRaftGroupBackup {
            regions,
            force_generate_initial_snapshot,
            completion,
        });
        Some(published.await)
    };
    preparations
        .into_iter()
        .map(|(region_id, result)| {
            let result = result.and_then(|prepared| match prepared {
                PreparedBackup::Complete(export) => Ok(export),
                PreparedBackup::Pending(target) => target.resolve(raft).map_err(|target| {
                    // Another publication or gossip may satisfy this target even if
                    // this flush failed. Resolve coverage before considering its error.
                    let message = match publication
                        .as_ref()
                        .expect("pending targets require a flush")
                    {
                        Ok(results) => results
                            .get(&region_id)
                            .and_then(|result| result.as_ref().err())
                            .cloned()
                            .unwrap_or_else(|| {
                                "publication did not establish requested coverage".to_owned()
                            }),
                        Err(error) => format!("failed to wait for publication: {error}"),
                    };
                    Error::ExportNotReady {
                        region_id,
                        peer_id: target.peer_id,
                        message,
                    }
                }),
            });
            (region_id, result)
        })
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
                let (completion, future) = oneshot::channel();
                router.send_store_msg(StoreMsg::ProposeEngineChangeSet {
                    region_id: requested.region_id,
                    cs,
                    expected_region_epoch: Some(state.get_region().get_region_epoch().clone()),
                    callback: Callback::write(Box::new(move |response| {
                        let _ = completion.send(response.response);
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
    use rstest::rstest;

    use super::*;
    use crate::store::raft_group_backup::testing::requests::*;

    #[rstest]
    #[case::reuse_snapshot(false)]
    #[case::force_snapshot(true)]
    fn test_backup_publication_waits_for_all_preparations_and_carries_force_option(
        #[case] force: bool,
    ) {
        let env = coordinator();
        let mut request = env.request(&[11, 13], force);
        request.expect_pending();
        for index in 0..2 {
            let preparation = env.preparation();
            assert_eq!(preparation.force, force);
            preparation.complete(10, 0);
            request.expect_pending();
            if index == 0 {
                env.store.try_recv().unwrap_err();
            }
        }
        let publication = env.flush();
        assert_eq!(publication.regions, vec![11, 13]);
        assert_eq!(publication.force, force);
        for region in [11, 13] {
            env.progress(region, published(1, 10));
        }
        publication.complete();
        let results = request.finish();
        assert_eq!(
            results
                .into_iter()
                .map(|(id, result)| (id, result.unwrap().get_state().exported_index))
                .collect::<Vec<_>>(),
            vec![(11, 10), (13, 10)]
        );
        env.store.try_recv().unwrap_err();
    }

    #[test]
    fn test_backup_resolves_completed_targets_while_other_regions_prepare() {
        let env = coordinator();
        env.progress(11, published(1, 10));
        env.progress(13, published(1, 10));
        let mut request = env.request(&[11, 13], false);
        request.expect_pending();
        let first = env.preparation();
        assert_eq!(first.region, 11);
        first.complete(10, 0);
        request.expect_pending();
        // A split after Region 11 resolves must leave its captured result intact
        // while another Peer is still preparing.
        env.progress(11, published(2, 0));
        env.preparation().complete(10, 0);
        let results = request.finish();
        assert_eq!(
            results[0].1.as_ref().unwrap().get_state().exported_index,
            10
        );
        assert_eq!(
            results[1].1.as_ref().unwrap().get_state().exported_index,
            10
        );
        env.store.try_recv().unwrap_err();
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
            force_generate_initial_snapshot: false,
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
                force_generate_initial_snapshot: false,
            };
            let selected = request.local_leader_regions(&accessor).unwrap();
            assert_eq!(
                selected.iter().map(|region| region.id).collect::<Vec<_>>(),
                expected
            );
        }
    }

    fn coordinator() -> RequestHarness {
        let dir = tempfile::tempdir().unwrap();
        let raft = crate::store::raft_group_backup::exporting::open_raft(dir.path());
        let (peer_tx, peers) = crate::raft_router_peer_channel(8);
        let (store_tx, store) = tikv_util::mpsc::unbounded();
        RequestHarness {
            regions: IntoIterator::into_iter([11, 13])
                .map(|id| (id, (crate::store::initial_region(1, id, id), id)))
                .collect(),
            raft,
            router: RaftRouter::new(peer_tx, store_tx),
            peers,
            store,
            _dir: dir,
        }
    }

    fn published(epoch: u64, index: u64) -> rfenginepb::RegionExportState {
        rfenginepb::RegionExportState {
            epoch_version: epoch,
            exported_index: index,
            initial_snapshot: Some(rfenginepb::InitialSnapshot::default()).into(),
            ..Default::default()
        }
    }
}
