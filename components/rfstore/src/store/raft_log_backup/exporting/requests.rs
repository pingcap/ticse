// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::{HashMap, HashSet};

use bytes::Bytes;
use futures::channel::oneshot;
use kvproto::{
    metapb,
    raft_cmdpb::{CmdType, RaftCmdRequest, Request},
};
use raftstore::RegionInfoAccessor;
use serde::{Deserialize, Serialize};
use tikv_util::box_err;
use trace_event::types::TraceContext;

use crate::{
    Error, RaftRouter, RaftStoreRouter, Result,
    store::{Callback, RegionIdVer, StoreMsg},
};

/// Encoded, half-open ranges and capture options for a Store-side Raft-log
/// backup.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct BackupRange {
    /// PD cluster ID expected by the Store.
    pub cluster_id: u64,
    /// Ordered, disjoint ranges. Empty start/end keys denote negative/positive
    /// infinity, respectively.
    pub ranges: Vec<(Bytes, Bytes)>,
    /// Refreshes the initial snapshot from current durable metadata.
    #[serde(default)]
    pub force_generate_initial_snapshot: bool,
    /// Installs the Store-wide transaction boundary before snapshot reads.
    pub backup_ts: Option<u64>,
    /// Old-marker drain timeout, using the lightweight backup default if
    /// absent.
    pub backup_ts_wait_secs: Option<u64>,
    /// Old-marker timestamp age limit, using the lightweight backup default if
    /// absent.
    pub backup_ts_ttl_secs: Option<u64>,
}

impl BackupRange {
    /// Validates the backup ranges and selects each intersecting local leader
    /// once. Snapshot reads recheck the selected epoch and leadership
    /// because the accessor follows asynchronous Raft notifications.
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

/// Per-Region archive states returned after publication and Raft apply.
pub type FlushResults = HashMap<u64, std::result::Result<rfenginepb::RegionMeta, String>>;

/// Confirms ordinary leader snapshot reads before publishing one Store flush.
/// Read failures remain local to their Regions. The timestamp barrier belongs
/// to the caller; successful reads do not wait for newer committed entries.
pub async fn collect_raft_log_backup_region_states(
    router: RaftRouter,
    store_id: u64,
    requested_regions: Vec<metapb::Region>,
    force_generate_initial_snapshot: bool,
) -> BackupResults {
    let reads = requested_regions.into_iter().map(|region| {
        let router = router.clone();
        let region_id = region.id;
        let epoch_version = region.get_region_epoch().version;
        async move {
            let result = read_snapshot(router, store_id, region).await;
            (region_id, epoch_version, result)
        }
    });
    // Wait for every read so Peer scheduling cannot fragment the flush.
    let reads = futures::future::join_all(reads).await;
    let regions = reads
        .iter()
        .filter_map(|(region_id, epoch_version, result)| {
            result
                .is_ok()
                .then_some(RegionIdVer::new(*region_id, *epoch_version))
        })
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
    reads
        .into_iter()
        .map(|(region_id, epoch_version, result)| {
            let not_ready = |message| Error::ExportNotReady {
                region_id,
                // A publication may outlive the reading Peer, so its failure
                // identifies the Region and leaves the Peer unspecified.
                peer_id: 0,
                message,
            };
            let result = result.and_then(|()| {
                let results = publication
                    .as_ref()
                    .expect("successful reads require a flush")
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
                if region_meta.epoch_version != epoch_version {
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

async fn read_snapshot(router: RaftRouter, store_id: u64, region: metapb::Region) -> Result<()> {
    // RegionInfoAccessor can lag a membership change that removes the local Peer.
    let peer = region
        .peers
        .iter()
        .find(|peer| peer.store_id == store_id)
        .ok_or(Error::RegionNotFound(region.id, None))?;
    let region_id = region.id;
    let peer_id = peer.id;
    let mut request = RaftCmdRequest::default();
    request.mut_header().set_region_id(region_id);
    request
        .mut_header()
        .set_region_epoch(region.get_region_epoch().clone());
    request.mut_header().set_peer(peer.clone());
    request.mut_requests().push(Request {
        cmd_type: CmdType::Snap,
        ..Default::default()
    });
    let (completion, completed) = oneshot::channel();
    router.send_command(
        request,
        TraceContext::default(),
        Callback::read(Box::new(move |response| {
            let result = if response.response.get_header().has_error() {
                Err(Error::ExportNotReady {
                    region_id,
                    peer_id,
                    message: format!(
                        "backup snapshot read failed: {:?}",
                        response.response.get_header().get_error()
                    ),
                })
            } else {
                Ok(())
            };
            // The read only gates capture; uploading the archive must not pin its snapshot.
            drop(response);
            let _ = completion.send(result);
        })),
    );
    completed.await.unwrap_or_else(|error| {
        Err(Error::ExportNotReady {
            region_id,
            peer_id,
            message: format!("failed to wait for backup snapshot read: {error}"),
        })
    })
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::store::raft_log_backup::testing::requests::*;

    #[rstest]
    #[case::reuse_snapshot(false)]
    #[case::force_snapshot(true)]
    fn test_backup_publication_waits_for_all_snapshot_reads_and_carries_force_option(
        #[case] force: bool,
    ) {
        let env = coordinator();
        let mut request = env.request(&[11, 13], force);
        request.expect_pending();
        for index in 0..2 {
            env.snapshot_read().complete(Ok(()));
            request.expect_pending();
            if index == 0 {
                env.store.try_recv().unwrap_err();
            }
        }
        let publication = env.flush();
        assert_eq!(
            publication.regions,
            vec![RegionIdVer::new(11, 1), RegionIdVer::new(13, 1)]
        );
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

    fn coordinator() -> RequestHarness {
        let (peer_tx, peers) = crate::raft_router_peer_channel(8);
        let (store_tx, store) = tikv_util::mpsc::unbounded();
        RequestHarness {
            store_id: 1,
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
        super::super::RaftLogBackupRegionState::from(rfenginepb::RaftLogBackupRegionState {
            epoch_version: epoch,
            exported_index: index,
            nop_after_index: index,
            initial_snapshot: Some(rfenginepb::InitialSnapshot::default()).into(),
            ..Default::default()
        })
        .into_region_meta(region)
    }
}
