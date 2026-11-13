// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::{HashMap, HashSet};

use futures::channel::oneshot;
use kvproto::metapb;
use raftstore::RegionInfoAccessor;
use serde::{Deserialize, Serialize};
use tikv_util::box_err;

use crate::{
    Error, RaftRouter, RaftStoreRouter, Result,
    store::{CasualMessage, StoreMsg},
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

/// Store-side backup request over encoded, half-open ranges.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RangeRequest {
    /// PD cluster ID expected by the Store.
    pub cluster_id: u64,
    /// Ordered, disjoint ranges. Empty start/end keys denote negative/positive
    /// infinity, respectively.
    pub ranges: Vec<(Vec<u8>, Vec<u8>)>,
    /// Refreshes the initial snapshot from current durable metadata.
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
pub type BackupResults = Vec<(u64, Result<rfenginepb::RegionMeta>)>;

/// Per-Region archive states returned after object publication completes.
pub type FlushResults = HashMap<u64, std::result::Result<rfenginepb::RegionMeta, String>>;

/// Waits for local Peers to finish preparation, then publishes them in one
/// Store flush. Preparation failures remain local to their Regions.
pub async fn collect_region_states(
    router: RaftRouter,
    requested_regions: Vec<BackupRegion>,
    force_generate_initial_snapshot: bool,
) -> BackupResults {
    let mut preparations = Vec::with_capacity(requested_regions.len());
    for requested in requested_regions {
        let (preparation, prepared) = oneshot::channel();
        router.send_casual_msg(
            requested.region_id,
            CasualMessage::PrepareRaftLogBackup {
                requested: requested.clone(),
                preparation,
            },
        );
        preparations.push(async move {
            let result = prepared.await.unwrap_or_else(|err| {
                Err(box_err!(
                    "failed to prepare region {} export: {}",
                    requested.region_id,
                    err
                ))
            });
            (requested, result)
        });
    }
    // Wait for every preparation so Peer scheduling cannot fragment the flush.
    let preparations = futures::future::join_all(preparations).await;
    let regions = preparations
        .iter()
        .filter_map(|(requested, result)| result.is_ok().then_some(requested.region_id))
        .collect::<Vec<_>>();
    let publication = if regions.is_empty() {
        None
    } else {
        let (completion, published) = oneshot::channel();
        router.send_store_msg(StoreMsg::FlushRaftLogBackup {
            regions,
            force_generate_initial_snapshot,
            completion,
        });
        Some(published.await)
    };
    preparations
        .into_iter()
        .map(|(requested, result)| {
            let region_id = requested.region_id;
            let not_ready = |message| Error::ExportNotReady {
                region_id,
                // A publication may outlive the preparing Peer, so its failure
                // identifies the Region and leaves the Peer unspecified.
                peer_id: 0,
                message,
            };
            let result = result.and_then(|()| {
                let results = publication
                    .as_ref()
                    .expect("successful preparations require a flush")
                    .as_ref()
                    .map_err(|error| {
                        not_ready(format!("failed to wait for publication: {error}"))
                    })?;
                let region_meta = results
                    .get(&region_id)
                    .ok_or_else(|| {
                        not_ready(format!(
                            "publication returned no result for Region {region_id}"
                        ))
                    })?
                    .as_ref()
                    .map_err(|error| {
                        not_ready(format!("failed to publish Region {region_id}: {error}"))
                    })?;
                if region_meta.epoch_version != requested.epoch_version {
                    return Err(Error::EpochNotMatch(
                        "region changed during publication".into(),
                        Vec::new(),
                    ));
                }
                Ok(region_meta.clone())
            });
            (region_id, result)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use raft::StateRole;
    use raftstore::RegionInfo;
    use rstest::rstest;

    use super::*;
    use crate::store::raft_log_backup::testing::requests::*;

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
            env.preparation().complete(Ok(()));
            request.expect_pending();
            if index == 0 {
                env.store.try_recv().unwrap_err();
            }
        }
        let publication = env.flush();
        assert_eq!(publication.regions, vec![11, 13]);
        assert_eq!(publication.force, force);
        publication.complete(HashMap::from([
            (11, Ok(published(11, 1, 10))),
            (13, Ok(published(13, 1, 10))),
        ]));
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
        let (peer_tx, peers) = crate::raft_router_peer_channel(8);
        let (store_tx, store) = tikv_util::mpsc::unbounded();
        RequestHarness {
            regions: IntoIterator::into_iter([11, 13])
                .map(|id| (id, crate::store::initial_region(1, id, id)))
                .collect(),
            router: RaftRouter::new(peer_tx, store_tx),
            peers,
            store,
        }
    }

    fn published(region_id: u64, epoch: u64, index: u64) -> rfenginepb::RegionMeta {
        let mut region = crate::store::initial_region(1, region_id, region_id);
        region.mut_region_epoch().version = epoch;
        super::super::RegionState::from(rfenginepb::RegionState {
            epoch_version: epoch,
            exported_index: index,
            initial_snapshot: Some(rfenginepb::InitialSnapshot::default()).into(),
            ..Default::default()
        })
        .into_region_meta(region)
    }
}
