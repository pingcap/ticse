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
use kvengine::dfs::{Dfs, FileType};
use raft_proto::eraftpb::Entry;
use tikv_util::{mpsc::Receiver, worker::Runnable};
use tokio_util::sync::CancellationToken;

use crate::{
    RaftRouterReceiver,
    store::{
        CasualMessage, PeerMsg, StoreMsg,
        raft_log_backup::{
            exporting::{
                RaftLogBackupRegionState,
                worker::{Runner, Target, Task},
            },
            format::{SegmentMeta, decode_region_block},
        },
    },
};

pub type References = BTreeSet<(u32, u64, u64)>;
pub type Updates = BTreeSet<(u64, u64, u64, References)>;

/// Owns publication resources and stops the source WAL before removing its
/// directory.
pub struct Exporter {
    pub raft: rfengine::RfEngine,
    pub dfs: Arc<dyn Dfs>,
    pub runner: Runner,
    pub peers: RaftRouterReceiver,
    pub store: Receiver<StoreMsg>,
    pub _dir: tempfile::TempDir,
    pub timeout: Duration,
}

impl Exporter {
    /// Collects background proposals after publication releases the Store slot.
    pub fn publish(&mut self, regions: Vec<Target>) -> Updates {
        let cancellation = CancellationToken::new();
        let _publication_guard = cancellation.clone().drop_guard();
        let (completion, completed) = oneshot::channel();
        self.runner.run(Task {
            regions,
            cancellation,
            flushes: vec![completion],
        });
        let StoreMsg::RaftLogExportPublished = self.store.recv_timeout(self.timeout).unwrap()
        else {
            panic!("expected publication completion")
        };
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
        let results = futures::executor::block_on(completed).unwrap();
        for (region, result) in results.iter() {
            assert!(
                result.is_ok(),
                "publication for Region {}: {:?}",
                region,
                result
            );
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
    /// Seeds the metadata baseline and source WAL history for a publication
    /// target.
    pub fn seed(&self, target: &mut Target, exported_index: u64, entries: &[Entry]) {
        let region = &target.region;
        let mut state = RaftLogBackupRegionState::from(rfenginepb::RaftLogBackupRegionState {
            epoch_version: target.region.get_region_epoch().version,
            exported_index,
            ..Default::default()
        });
        let mut meta = target.meta.clone();
        meta.data_sequence = exported_index;
        state.set_initial_snapshot(
            crate::store::raft_log_backup::exporting::new_initial_snapshot(region, &meta),
        );
        let mut wb = rfengine::WriteBatch::new();
        target.meta.raft_log_backup_region_state = Some(Arc::new(state.into()));
        for entry in entries {
            wb.append_raft_log(
                target.peer_id,
                target.region.id,
                target.meta.range.keyspace_id,
                entry,
            );
        }
        self.raft.write(wb).unwrap();
    }
}

impl Drop for Exporter {
    fn drop(&mut self) {
        self.raft.stop_worker(true);
    }
}

/// Opens a test WAL with compaction disabled so cases control retained history.
pub fn open_raft(path: &std::path::Path) -> rfengine::RfEngine {
    let mut config = rfengine::RfEngineConfig::default();
    config.disable_compaction = true;
    rfengine::RfEngine::open(path, &config, None, None).unwrap()
}
