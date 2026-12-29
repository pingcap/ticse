// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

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
use pd_client::PdClient;
use raft_proto::eraftpb::Entry;
use raftstore::{RegionInfo, RegionInfoAccessor};
use tikv_util::worker::Worker;

use crate::{
    RaftRouter, RaftRouterReceiver,
    store::{
        Config, PeerMsg, RaftState, RegionIdVer,
        peer_storage::{load_engine_meta, write_engine_meta, write_peer_state, write_raft_state},
        raft_log_backup::{
            exporting::{
                FlushResults,
                worker::{Runner, Scheduler, Task},
            },
            format::{SegmentMeta, decode_region_block},
            policy::{BackupPolicy, keyspace_config_for_test},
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
    pd: Arc<dyn PdClient>,
    pub(crate) scheduler: Scheduler,
    worker: Worker,
    peers: RaftRouterReceiver,
    region_info: RegionInfoAccessor,
    _dir: tempfile::TempDir,
}

/// Registers the Region's first peer as leader.
pub fn leader(region: &Region) -> RegionInfo {
    RegionInfo::new(region.clone(), raft::StateRole::Leader, region.peers[0].id)
}

type Proposal = (u64, u64, rfenginepb::RaftLogBackupStateUpdate);

impl Exporter {
    /// Starts the export worker over a private RfEngine and the caller's DFS.
    pub fn new(
        dfs: Arc<dyn Dfs>,
        pd: Arc<dyn PdClient>,
        store_id: u64,
        config: &Config,
        regions: Vec<RegionInfo>,
        keyspaces: impl IntoIterator<Item = u32>,
    ) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut raft_config = rfengine::RfEngineConfig::default();
        raft_config.disable_compaction = true;
        let raft = rfengine::RfEngine::open(dir.path(), &raft_config, None, None).unwrap();
        let (peer_tx, peers) = crate::raft_router_peer_channel(32);
        let (store_tx, _) = tikv_util::mpsc::unbounded();
        let region_info = RegionInfoAccessor::new_with_regions_for_test(regions);
        let runner = Runner::new(
            raft.clone(),
            dfs.clone(),
            pd.clone(),
            store_id,
            config,
            RaftRouter::new(peer_tx, store_tx),
            BackupPolicy::new(keyspace_config_for_test(keyspaces)),
            region_info.clone(),
        )
        .unwrap();
        let worker = Worker::new("test-raft-log-export");
        let scheduler = Scheduler::new(worker.start("test-raft-log-export", runner));
        Exporter {
            raft,
            dfs,
            _dir: dir,
            pd,
            scheduler,
            worker,
            peers,
            region_info,
        }
    }

    /// Captures the manifest entries from a fresh export of every requested
    /// Region.
    pub fn capture(&self, regions: Vec<(RegionIdVer, u64)>) -> rfenginepb::RaftLogBackupMeta {
        let expected = regions.len();
        let (_, results) = self.flush_with_results(regions, expected, false);
        let mut metas: Vec<_> = results.into_values().map(Result::unwrap).collect();
        metas.sort_unstable_by_key(|meta| meta.region_id);
        rfenginepb::RaftLogBackupMeta {
            version: rfenginepb::RaftLogBackupMeta::VERSION,
            cluster_id: self.pd.get_cluster_id().unwrap(),
            regions: metas.into(),
            segment_meta_id_upper_bound: self
                .dfs
                .get_runtime()
                .block_on(self.pd.get_tso())
                .unwrap()
                .into_inner(),
            ..Default::default()
        }
    }

    /// Submits a flush and acknowledges the expected progress proposals.
    pub fn flush(
        &self,
        regions: Vec<(RegionIdVer, u64)>,
        expected_updates: usize,
        force_generate_initial_snapshot: bool,
    ) -> Vec<Proposal> {
        self.flush_with_results(regions, expected_updates, force_generate_initial_snapshot)
            .0
    }

    fn flush_with_results(
        &self,
        regions: Vec<(RegionIdVer, u64)>,
        expected_updates: usize,
        force_generate_initial_snapshot: bool,
    ) -> (Vec<Proposal>, FlushResults) {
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
        for (region, result) in &results {
            assert!(
                result.is_ok(),
                "publication for Region {}: {:?}",
                region,
                result
            );
        }
        (updates, results)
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
            let snapshot = state.mut_initial_snapshot();
            snapshot.index = data_sequence;
            snapshot.segment_meta_id = exported_index;
            meta.set_raft_log_backup_region_state(exported_index, state);
        }
        self.seed_with_meta(region, &meta, preprocessed_index, entries)
    }

    /// Seeds a source peer with its actual snapshot layout and committed log.
    pub fn seed_with_meta(
        &self,
        region: &Region,
        meta: &ShardMeta,
        preprocessed_index: u64,
        entries: &[Entry],
    ) -> (RegionIdVer, u64) {
        let peer_id = region.get_peers()[0].id;
        let mut wb = rfengine::WriteBatch::new();
        write_peer_state(&mut wb, peer_id, region, PeerState::Normal, None);
        write_engine_meta(&mut wb, peer_id, meta);
        write_raft_state(
            &mut wb,
            peer_id,
            meta,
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
