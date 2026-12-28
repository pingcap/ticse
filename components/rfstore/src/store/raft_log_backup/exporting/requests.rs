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

use std::{
    collections::{HashMap, HashSet},
    future::Future,
};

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

use super::worker::{Scheduler, Task};
use crate::{
    Error, RaftRouter, RaftStoreRouter, Result,
    store::{Callback, RegionIdVer},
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

struct BackupRead {
    peer_id: u64,
    applied_index: u64,
}

/// Coordinates Raft-log backup requests for one Store.
#[derive(Clone)]
pub struct Handler {
    store_id: u64,
    router: RaftRouter,
    scheduler: Scheduler,
}

impl Handler {
    pub(crate) fn new(store_id: u64, router: RaftRouter, scheduler: Scheduler) -> Self {
        Self {
            store_id,
            router,
            scheduler,
        }
    }

    /// Confirms ordinary leader snapshot reads before publishing one Store
    /// flush. Read failures remain local to their Regions. The timestamp
    /// barrier belongs to the caller; successful reads do not wait for
    /// newer committed entries.
    pub fn collect_region_states(
        &self,
        requested_regions: Vec<metapb::Region>,
        force_generate_initial_snapshot: bool,
    ) -> impl Future<Output = BackupResults> + Send + 'static {
        // RaftRouter is Send but not Sync. Own one clone per batch so the
        // request can move between executor threads without borrowing self.
        self.clone()
            .collect_region_states_owned(requested_regions, force_generate_initial_snapshot)
    }

    async fn collect_region_states_owned(
        self,
        requested_regions: Vec<metapb::Region>,
        force_generate_initial_snapshot: bool,
    ) -> BackupResults {
        let reads = requested_regions.into_iter().map(|region| {
            // Range requests carry no epoch. We keep the locally selected version
            // to fail fast on topology changes. A caller that retries uncovered
            // ranges could accept a different version if the returned range, state
            // and logs all come from the same capture.
            let requested = RegionIdVer::from_region(&region);
            let read = self.request_snapshot(region);
            async move {
                let result = match read {
                    Ok(response) => response.await,
                    Err(error) => Err(error),
                };
                (requested, result)
            }
        });
        // Wait for every read so Peer scheduling cannot fragment the flush.
        let reads = futures::future::join_all(reads).await;
        let regions = reads
            .iter()
            .filter_map(|(region, result)| Some((*region, result.as_ref().ok()?.peer_id)))
            .collect::<Vec<_>>();
        let publication = if regions.is_empty() {
            Ok(FlushResults::new())
        } else {
            let (completion, published) = oneshot::channel();
            self.scheduler.submit(Task {
                regions,
                force_generate_initial_snapshot,
                completion,
            });
            published.await
        };
        reads
            .into_iter()
            .map(|(region, result)| {
                let region_id = region.id();
                let result = result.and_then(|read| {
                    let not_ready = |message| Error::ExportNotReady {
                        region_id,
                        peer_id: read.peer_id,
                        message,
                    };
                    let results = publication.as_ref().map_err(|error| {
                        not_ready(format!("failed to wait for publication: {error}"))
                    })?;
                    match results.get(&region_id) {
                        Some(Ok(meta)) if meta.epoch_version != region.ver() => {
                            Err(Error::EpochNotMatch(
                                "region changed during publication".into(),
                                Vec::new(),
                            ))
                        }
                        // A quorum change can let apply acknowledge writes before the
                        // Raft worker publishes its new preprocessed index to rfengine.
                        Some(Ok(meta)) if meta.get_state().exported_index < read.applied_index => {
                            Err(not_ready(format!(
                                "exported index {} is behind snapshot index {}",
                                meta.get_state().exported_index,
                                read.applied_index
                            )))
                        }
                        Some(Ok(meta)) => Ok(meta.clone()),
                        Some(Err(error)) => Err(not_ready(format!(
                            "failed to publish Region {region_id}: {error}"
                        ))),
                        None => Err(not_ready(format!(
                            "publication returned no result for Region {region_id}"
                        ))),
                    }
                });
                (region_id, result)
            })
            .collect()
    }

    /// Retains the leader's read boundary without pinning the snapshot during
    /// upload.
    fn request_snapshot(
        &self,
        region: metapb::Region,
    ) -> Result<impl Future<Output = Result<BackupRead>> + Send + 'static> {
        // RegionInfoAccessor can lag a membership change that removes the local Peer.
        let peer = region
            .peers
            .iter()
            .find(|peer| peer.store_id == self.store_id)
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
        self.router.send_command(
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
                } else if let Some(snapshot) = response.snapshot {
                    Ok(BackupRead {
                        peer_id,
                        applied_index: snapshot.get_applied_index(),
                    })
                } else {
                    Err(Error::ExportNotReady {
                        region_id,
                        peer_id,
                        message: "backup read returned no snapshot".to_owned(),
                    })
                };
                let _ = completion.send(result);
            })),
        );
        Ok(async move {
            completed.await.map_err(|error| Error::ExportNotReady {
                region_id,
                peer_id,
                message: format!("failed to wait for backup snapshot read: {error}"),
            })?
        })
    }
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
        let (tx, mut tasks) = tikv_util::worker::dummy_scheduler();
        let env = coordinator(Scheduler::new(tx.clone()));
        let mut request = env.request(&[11, 13], force);
        request.expect_pending();
        env.complete_read(9);
        request.expect_pending();
        assert_eq!(tx.pending_tasks(), 0);

        env.complete_read(10);
        request.expect_pending();
        assert_eq!(tx.pending_tasks(), 1);
        let publication = tasks.recv().unwrap();
        assert_eq!(
            publication.regions,
            vec![
                (RegionIdVer::new(11, 1), 111),
                (RegionIdVer::new(13, 1), 113)
            ]
        );
        assert_eq!(publication.force_generate_initial_snapshot, force);
        publication
            .completion
            .send(HashMap::from([
                (11, Ok(published(11, 1, 10))),
                (13, Ok(published(13, 1, 10))),
            ]))
            .unwrap();
        let results = request.finish();
        assert_eq!(
            results
                .into_iter()
                .map(|(id, result)| (id, result.unwrap().get_state().exported_index))
                .collect::<Vec<_>>(),
            vec![(11, 10), (13, 10)]
        );
    }

    #[test]
    fn test_backup_rejects_only_regions_behind_their_snapshot_read() {
        let (tx, mut tasks) = tikv_util::worker::dummy_scheduler();
        let env = coordinator(Scheduler::new(tx));
        let mut request = env.request(&[11, 13], false);
        request.expect_pending();
        env.complete_read(8);
        env.complete_read(7);
        request.expect_pending();
        tasks
            .recv()
            .unwrap()
            .completion
            .send(HashMap::from([
                (11, Ok(published(11, 1, 7))),
                (13, Ok(published(13, 1, 7))),
            ]))
            .unwrap();
        let results = request.finish();
        assert!(matches!(
            results[0],
            (11, Err(Error::ExportNotReady { peer_id: 111, .. }))
        ));
        assert_eq!(results[1].1.as_ref().unwrap().region_id, 13);
    }

    #[test]
    fn test_missing_local_peer_only_excludes_its_region_from_publication() {
        let (tx, mut tasks) = tikv_util::worker::dummy_scheduler();
        let mut env = coordinator(Scheduler::new(tx.clone()));
        // The accessor still lists a Region whose local Peer has been removed.
        env.regions.get_mut(&11).unwrap().clear_peers();
        let mut request = env.request(&[11, 13], false);
        request.expect_pending();
        env.complete_read(10);
        request.expect_pending();
        assert_eq!(tx.pending_tasks(), 1);
        let publication = tasks.recv().unwrap();
        assert_eq!(publication.regions, vec![(RegionIdVer::new(13, 1), 113)]);
        publication
            .completion
            .send(HashMap::from([(13, Ok(published(13, 1, 10)))]))
            .unwrap();
        let results = request.finish();
        assert!(matches!(
            results[0],
            (11, Err(Error::RegionNotFound(11, _)))
        ));
        assert_eq!(results[1].1.as_ref().unwrap().region_id, 13);
    }

    fn coordinator(scheduler: Scheduler) -> RequestHarness {
        let (peer_tx, peers) = crate::raft_router_peer_channel(8);
        let (store_tx, _) = tikv_util::mpsc::unbounded();
        RequestHarness {
            handler: Handler::new(1, RaftRouter::new(peer_tx, store_tx), scheduler),
            regions: IntoIterator::into_iter([11, 13])
                .map(|id| (id, crate::store::initial_region(1, id, id + 100)))
                .collect(),
            peers,
        }
    }

    fn published(region_id: u64, epoch: u64, index: u64) -> rfenginepb::RegionMeta {
        let mut region = crate::store::initial_region(1, region_id, region_id);
        region.mut_region_epoch().version = epoch;
        let mut state = rfenginepb::RaftLogBackupRegionState {
            epoch_version: epoch,
            exported_index: index,
            nop_after_index: index,
            ..Default::default()
        };
        state.set_initial_snapshot(rfenginepb::InitialSnapshot::default());
        super::super::into_region_meta(state, region)
    }
}
