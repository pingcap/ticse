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
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use engine_traits::GetObjectOptions;
use futures::channel::oneshot;
use kvengine::{
    ShardMeta, ShardRange,
    dfs::{Dfs, FileType},
};
use kvproto::{metapb::Region, raft_cmdpb::RaftCmdResponse, raft_serverpb::PeerState};
use raft_proto::eraftpb::Entry;
use raftstore::RegionInfoAccessor;
use tikv_util::worker::Worker;

use crate::{
    RaftRouterReceiver,
    store::{
        PeerMsg, RaftState, RegionIdVer,
        peer_storage::{load_engine_meta, write_engine_meta, write_peer_state, write_raft_state},
        raft_log_backup::{
            exporting::worker::{Scheduler, Task},
            format::{SegmentMeta, decode_region_block},
        },
        raw_end_key, raw_start_key,
        rlog::{self, CustomRaftLogType},
    },
};

/// A file dependency recorded in a publication.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct FileReference {
    pub file_type: u32,
    pub file_id: u64,
    pub index: u64,
}

impl FileReference {
    /// Builds an expected reference from a DFS file type.
    pub fn new(file_type: FileType, file_id: u64, index: u64) -> Self {
        Self {
            file_type: file_type as u32,
            file_id,
            index,
        }
    }
}

/// The coverage and file dependencies proposed for a Region.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ExportUpdate {
    pub region_id: u64,
    pub peer_id: u64,
    pub exported_index: u64,
    pub references: BTreeSet<FileReference>,
}

/// Owns publication resources and stops the source WAL before removing its
/// directory.
pub struct Exporter {
    pub raft: rfengine::RfEngine,
    pub dfs: Arc<dyn Dfs>,
    pub scheduler: Scheduler,
    pub worker: Worker,
    pub peers: RaftRouterReceiver,
    pub region_info: RegionInfoAccessor,
    pub _dir: tempfile::TempDir,
}

impl Exporter {
    /// Submits a flush and acknowledges the expected progress proposals.
    pub fn flush(
        &self,
        regions: Vec<(RegionIdVer, u64)>,
        expected_updates: usize,
        force_generate_initial_snapshot: bool,
    ) -> Vec<(u64, u64, rfenginepb::RaftLogBackupStateUpdate)> {
        let (completion, mut completed) = oneshot::channel();
        self.scheduler.submit(Task {
            regions,
            force_generate_initial_snapshot,
            completion,
        });
        let mut updates = Vec::new();
        for _ in 0..expected_updates {
            let (region_id, message) = self.peers.recv_timeout(Duration::from_secs(3)).unwrap();
            let PeerMsg::RaftCommand(command) = *message else {
                panic!("expected export update")
            };
            let peer_id = command.request.get_header().get_peer().id;
            let log = rlog::get_custom_log(&command.request).unwrap();
            assert_eq!(
                log.get_type(),
                CustomRaftLogType::UpdateRaftLogBackupRegionState
            );
            let update = log.get_raft_log_backup_state_update().unwrap();
            assert!(completed.try_recv().unwrap().is_none());
            command
                .callback
                .invoke_with_response(RaftCmdResponse::default());
            updates.push((region_id, peer_id, update));
        }
        let results = self.dfs.get_runtime().block_on(async {
            tokio::time::timeout(Duration::from_secs(3), completed)
                .await
                .unwrap()
                .unwrap()
        });
        for (region, result) in results {
            assert!(
                result.is_ok(),
                "publication for Region {}: {:?}",
                region,
                result
            );
        }
        updates
    }

    /// Returns the coverage and dependencies proposed by the flush.
    pub fn publish(
        &self,
        regions: Vec<(RegionIdVer, u64)>,
        expected_updates: usize,
    ) -> BTreeSet<ExportUpdate> {
        self.flush(regions, expected_updates, false)
            .into_iter()
            .map(|(region_id, peer_id, update)| ExportUpdate {
                region_id,
                peer_id,
                exported_index: update.get_state().exported_index,
                references: update
                    .get_state()
                    .dependency_objects
                    .iter()
                    .map(|dep| FileReference {
                        file_type: dep.file_type,
                        file_id: dep.file_id,
                        index: dep.index,
                    })
                    .collect(),
            })
            .collect()
    }
}

/// Reads a published archive object through its physical DFS key.
pub async fn read_object(dfs: &dyn Dfs, id: u64, file_type: FileType) -> Bytes {
    let key = dfs.file_key(id, file_type);
    dfs.get_object(key.clone(), key, GetObjectOptions::default())
        .await
        .unwrap()
}

/// Materialize every Region from actual archive objects, without consulting
/// the exporter or selecting the expected Region set from its metadata.
pub fn read_archive(dfs: &dyn Dfs, segment_meta_id: u64) -> BTreeMap<(u32, u64), Vec<Entry>> {
    dfs.get_runtime().block_on(async {
        let segment = SegmentMeta::read(dfs, segment_meta_id).await.unwrap();
        let mut entries = BTreeMap::new();
        for file in segment.metadata.segment_refs.into_vec() {
            let data = read_object(dfs, file.segment_id, FileType::RaftLogSegment).await;
            for block in &file.block_refs {
                let start = block.compressed_offset as usize;
                let end = start + block.compressed_length as usize;
                let history = if start == end {
                    Vec::new()
                } else {
                    decode_region_block(&data[start..end], file.compression_type, block.checksum)
                        .unwrap()
                };
                entries
                    .entry((file.keyspace_id, block.region_id))
                    .or_insert_with(Vec::new)
                    .extend(history);
            }
        }
        for history in entries.values_mut() {
            history.sort_by_key(|entry| entry.index);
        }
        entries
    })
}

impl Exporter {
    /// Advances the durable snapshot boundary while preserving published
    /// coverage.
    pub fn advance_data_sequence(&self, region: &Region, index: u64) {
        let peer = &region.peers[0];
        let mut meta = load_engine_meta(&self.raft, peer.store_id, peer.id).unwrap();
        meta.data_sequence = index;
        let mut wb = rfengine::WriteBatch::new();
        write_engine_meta(&mut wb, peer.id, &meta);
        self.raft.write(wb).unwrap();
    }

    /// Seeds an admitted Region's metadata and log history in rfengine.
    /// Coverage is an optional (replay index, exported index) pair.
    pub fn seed(
        &self,
        region: &Region,
        data_sequence: u64,
        preprocessed_index: u64,
        coverage: Option<(u64, u64)>,
        entries: &[Entry],
    ) -> (RegionIdVer, u64) {
        let peer_id = region.get_peers()[0].id;
        let mut meta = ShardMeta::default();
        meta.id = region.id;
        meta.ver = region.get_region_epoch().version;
        meta.range = ShardRange::new(&raw_start_key(region), &raw_end_key(region));
        meta.seq = data_sequence;
        meta.data_sequence = data_sequence;
        if let Some((replay_index, exported_index)) = coverage {
            let mut state = rfenginepb::RaftLogBackupRegionState {
                epoch_version: meta.ver,
                exported_index,
                nop_after_index: replay_index,
                ..Default::default()
            };
            state.set_initial_snapshot(
                crate::store::raft_log_backup::exporting::new_initial_snapshot(region, &meta),
            );
            meta.set_raft_log_backup_region_state(exported_index, state);
        }
        let mut wb = rfengine::WriteBatch::new();
        write_peer_state(&mut wb, peer_id, region, PeerState::Normal, None);
        write_engine_meta(&mut wb, peer_id, &meta);
        write_raft_state(
            &mut wb,
            peer_id,
            &meta,
            &RaftState {
                commit: preprocessed_index,
                last_index: entries
                    .last()
                    .map_or(preprocessed_index, |entry| entry.index),
                last_preprocessed_index: preprocessed_index,
                ..Default::default()
            },
        );
        for entry in entries {
            wb.append_raft_log(peer_id, meta.id, meta.range.keyspace_id, entry);
        }
        self.raft.write(wb).unwrap();
        (RegionIdVer::from_region(region), peer_id)
    }
}

impl Drop for Exporter {
    fn drop(&mut self) {
        self.worker.stop();
        self.region_info.stop();
        self.raft.stop_worker(true);
    }
}
