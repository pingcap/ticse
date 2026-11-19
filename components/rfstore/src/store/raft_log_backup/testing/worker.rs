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
use kvproto::{metapb::Region, raft_serverpb::PeerState};
use raft_proto::eraftpb::Entry;
use tikv_util::worker::Worker;

use crate::{
    RaftRouterReceiver,
    store::{
        CasualMessage, PeerMsg, RaftState, RegionIdVer,
        peer_storage::{write_engine_meta, write_peer_state, write_raft_state},
        raft_log_backup::{
            exporting::{
                RaftLogBackupRegionState,
                worker::{Scheduler, Task},
            },
            format::{SegmentMeta, decode_region_block},
        },
        raw_end_key, raw_start_key,
    },
};

pub type References = BTreeSet<(u32, u64, u64)>;
pub type Updates = BTreeSet<(u64, u64, u64, References)>;

/// Owns publication resources and stops the source WAL before removing its
/// directory.
pub struct Exporter {
    pub raft: rfengine::RfEngine,
    pub dfs: Arc<dyn Dfs>,
    pub scheduler: Scheduler,
    pub worker: Worker,
    pub peers: RaftRouterReceiver,
    pub _dir: tempfile::TempDir,
}

impl Exporter {
    /// Submits one flush to the exporter and waits for its reply.
    pub fn flush(&self, regions: Vec<(RegionIdVer, u64)>) {
        let (completion, completed) = oneshot::channel();
        self.scheduler.submit(Task {
            regions,
            force_generate_initial_snapshot: false,
            completion,
        });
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
    }

    /// Collects progress proposals after the export worker replies to a flush.
    pub fn publish(&self, regions: Vec<(RegionIdVer, u64)>) -> Updates {
        self.flush(regions);
        let mut updates = BTreeSet::new();
        while let Ok((region_id, message)) = self.peers.try_recv() {
            let PeerMsg::CasualMessage(CasualMessage::ProposeRaftLogBackupRegionState {
                peer_id,
                update,
            }) = *message
            else {
                panic!("expected export update")
            };
            let refs = update
                .dependency_objects
                .into_iter()
                .map(|dep| (dep.file_type, dep.file_id, dep.index))
                .collect();
            updates.insert((region_id, peer_id, update.exported_index, refs));
        }
        updates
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
    /// Seeds an admitted Region's metadata and log history in rfengine.
    pub fn seed(
        &self,
        region: &Region,
        data_sequence: u64,
        preprocessed_index: u64,
        exported_index: Option<u64>,
        entries: &[Entry],
    ) -> (RegionIdVer, u64) {
        let peer_id = region.get_peers()[0].id;
        let mut meta = ShardMeta::default();
        meta.id = region.id;
        meta.ver = region.get_region_epoch().version;
        meta.range = ShardRange::new(&raw_start_key(region), &raw_end_key(region));
        meta.seq = data_sequence;
        meta.data_sequence = data_sequence;
        if let Some(exported_index) = exported_index {
            let mut state = RaftLogBackupRegionState::from(rfenginepb::RaftLogBackupRegionState {
                epoch_version: meta.ver,
                exported_index,
                ..Default::default()
            });
            state.set_initial_snapshot(
                crate::store::raft_log_backup::exporting::new_initial_snapshot(region, &meta),
            );
            meta.raft_log_backup_region_state = Some(Arc::new(state.into()));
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
        self.raft.stop_worker(true);
    }
}

/// Opens a test WAL with compaction disabled so cases control retained history.
pub fn open_raft(path: &std::path::Path) -> rfengine::RfEngine {
    let mut config = rfengine::RfEngineConfig::default();
    config.disable_compaction = true;
    rfengine::RfEngine::open(path, &config, None, None).unwrap()
}
