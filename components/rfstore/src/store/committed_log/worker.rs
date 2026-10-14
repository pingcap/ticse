// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::BTreeMap,
    fmt::{Display, Formatter},
    sync::{Arc, Weak},
    time::Duration,
};

use bytes::Bytes;
use kvengine::dfs::{Dfs, FileType};
use pd_client::PdClient;
use raft_proto::eraftpb::Entry;
use rfenginepb::{
    FileDependency, RaftEntrySegment, RaftEntrySegmentData, RaftEntrySegmentDataFile,
    RaftEntrySegmentRegionBlock,
};
use tikv_util::{
    box_err, error, info,
    worker::{Runnable, Scheduler},
};

use super::format::{
    RAFT_ENTRY_SEGMENT_VERSION, append_segment_region_block, encode_segment, record_entry,
};
pub use super::{
    format::{
        RAFT_ENTRY_SEGMENT_DATA_OBJECT_PREFIX, RAFT_ENTRY_SEGMENT_OBJECT_PREFIX,
        RaftEntrySegmentBlock, decode_segment, restore_entry, segment_data_file_blocks,
        segment_data_file_range,
    },
    state::ExportPrologue,
};
use crate::{
    RaftRouter, RaftStoreRouter, Result,
    store::{
        CasualMessage, StoreMsg,
        committed_log::state::{Published, load_export_state},
        metrics::NATIVE_BR_RAFT_LOG_EXPORT_SEGMENT_PHYSICAL_BYTES,
        peer::get_preprocess_cmd,
        rlog,
    },
};

const RETRY_INTERVAL: Duration = Duration::from_millis(100);

/// A durable upper bound for one Region. The exporter reads its starting index
/// from rfengine's joined export state when publication runs.
pub(crate) struct ExportRegion {
    pub region_id: u64,
    pub peer_id: u64,
    pub keyspace_id: u32,
    pub committed_index: u64,
}

/// One Store publication, carrying only identities and durable upper bounds.
pub(crate) struct RaftLogExportTask {
    pub regions: Vec<ExportRegion>,
    pub last_segment_id: u64,
    pub publication: Weak<()>,
}

impl Display for RaftLogExportTask {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "publish {} export regions", self.regions.len())
    }
}

#[derive(Debug)]
struct EncodedDataFile {
    data: Bytes,
    region_blocks: Vec<RaftEntrySegmentRegionBlock>,
}

fn dependency(file_type: FileType, file_id: u64) -> (u32, u64) {
    (file_type as u32, file_id)
}

fn dependencies_from_ingest_files(
    ingest_files: &kvenginepb::IngestFiles,
) -> impl Iterator<Item = (u32, u64)> + '_ {
    ingest_files
        .get_l0_creates()
        .iter()
        .map(|file| dependency(FileType::Sst, file.id))
        .chain(
            ingest_files
                .get_table_creates()
                .iter()
                .map(|file| dependency(FileType::Sst, file.id)),
        )
        .chain(
            ingest_files
                .get_blob_creates()
                .iter()
                .map(|file| dependency(FileType::Blob, file.id)),
        )
}

fn to_dependencies(
    dependencies: impl IntoIterator<Item = ((u32, u64), u64)>,
) -> Vec<FileDependency> {
    dependencies
        .into_iter()
        .map(|((file_type, file_id), index)| {
            let mut dependency = FileDependency::new();
            dependency.file_type = file_type;
            dependency.file_id = file_id;
            dependency.index = index;
            dependency
        })
        .collect()
}

// Ingest is encoded as an engine-meta ChangeSet. Replaying its ingest_files
// opens the referenced SST/blob objects, while replaying a txn-file command
// opens its chunks. Flush and compaction also use engine-meta ChangeSets, but
// their files are physical outputs rather than entry dependencies.
fn record_dependencies(entry: &Entry, dependencies: &mut BTreeMap<(u32, u64), u64>) -> Result<()> {
    // File references are PRE_PROCESS commands, which rfstore proposes and
    // preprocesses as plaintext. Ordinary encrypted entries need no parsing.
    let Some(command) = get_preprocess_cmd(entry) else {
        return Ok(());
    };
    let Some(custom) = rlog::get_custom_log(&command) else {
        return Ok(());
    };
    let mut record = |file| {
        let index = dependencies.entry(file).or_default();
        *index = (*index).max(entry.index);
    };
    if custom.is_txn_file_ref() {
        for id in custom.get_txn_file_ref()?.take_chunk_ids() {
            record(dependency(FileType::TxnChunk, id));
        }
    } else if rlog::is_engine_meta_log(custom.get_raw()) {
        let change_set = custom.get_change_set()?;
        for file in dependencies_from_ingest_files(change_set.get_ingest_files()) {
            record(file);
        }
    }
    Ok(())
}

pub(crate) type RaftLogExportScheduler = Scheduler<RaftLogExportTask>;

/// Encoded publication objects and the progress deltas they establish.
struct Publication {
    data_files: BTreeMap<u32, EncodedDataFile>,
    updates: Vec<(u64, u64, Published)>,
    object_ids: tokio::sync::OnceCell<PublishObjectIds>,
}

impl Publication {
    /// Fetch each Region's remaining durable range and encode its records and
    /// dependencies together. Entry data exists only for this publication.
    fn encode(
        resources: &RaftLogExportResources,
        router: &RaftRouter,
        mut regions: Vec<ExportRegion>,
    ) -> Self {
        regions.sort_by_key(|region| (region.keyspace_id, region.region_id));
        let mut data_files = BTreeMap::new();
        let mut updates = Vec::new();
        for keyspace in regions.chunk_by(|a, b| a.keyspace_id == b.keyspace_id) {
            let mut data = Vec::new();
            let mut region_blocks = Vec::new();
            for region in keyspace {
                let mut dependencies = BTreeMap::new();
                let records = fetch_entries(&resources.raft, region).and_then(|entries| {
                    entries
                        .iter()
                        .map(|entry| {
                            record_dependencies(entry, &mut dependencies)?;
                            Ok(record_entry(region.region_id, entry))
                        })
                        .collect::<Result<Vec<_>>>()
                });
                let records = match records {
                    Ok(records) => records,
                    Err(error) => {
                        router.send_casual_msg(
                            region.region_id,
                            CasualMessage::RaftLogExportFailed {
                                peer_id: region.peer_id,
                                error: Box::new(error),
                            },
                        );
                        continue;
                    }
                };
                if records.is_empty() {
                    continue;
                }
                updates.push((
                    region.region_id,
                    region.peer_id,
                    Published {
                        segment_id: 0,
                        exported_index: region.committed_index,
                        new_file_deps: to_dependencies(dependencies),
                    },
                ));
                append_segment_region_block(
                    &mut data,
                    &mut region_blocks,
                    region.region_id,
                    records,
                    resources.cluster_id,
                    resources.compression_type,
                );
            }
            if !region_blocks.is_empty() {
                data_files.insert(
                    keyspace[0].keyspace_id,
                    EncodedDataFile {
                        data: data.into(),
                        region_blocks,
                    },
                );
            }
        }
        Self {
            data_files,
            updates,
            object_ids: tokio::sync::OnceCell::new(),
        }
    }

    fn render_segment(
        &self,
        resources: &RaftLogExportResources,
        object_ids: &PublishObjectIds,
    ) -> RaftEntrySegment {
        let mut segment = RaftEntrySegment::new();
        segment.version = RAFT_ENTRY_SEGMENT_VERSION;
        segment.segment_id = object_ids.segment_id;
        segment.cluster_id = resources.cluster_id;
        for (keyspace_id, encoded) in &self.data_files {
            let mut data_file = RaftEntrySegmentDataFile::new();
            data_file.id = object_ids.data_file_ids[keyspace_id];
            data_file.compression_type = resources.compression_type.to();
            data_file.region_blocks = encoded.region_blocks.clone().into();
            let mut segment_data = RaftEntrySegmentData::new();
            segment_data.keyspace_id = *keyspace_id;
            segment_data.data_files.push(data_file);
            segment.segment_data.push(segment_data);
        }
        segment
    }

    fn publish_updates(self, router: &RaftRouter, segment_id: u64) {
        for (region_id, peer_id, mut update) in self.updates {
            update.segment_id = segment_id;
            router.send_casual_msg(
                region_id,
                CasualMessage::RaftLogExportState { peer_id, update },
            );
        }
    }

    fn report_error(&self, router: &RaftRouter, error: &crate::Error) {
        for &(region_id, peer_id, _) in &self.updates {
            router.send_casual_msg(
                region_id,
                CasualMessage::RaftLogExportFailed {
                    peer_id,
                    error: Box::new(crate::Error::ExportNotReady {
                        region_id,
                        peer_id,
                        message: error.to_string(),
                    }),
                },
            );
        }
    }
}

/// Reselect after concurrent progress made the previous prefix eligible for GC.
/// Snapshot restore and Peer destruction remain independent of this read.
fn fetch_entries(raft: &rfengine::RfEngine, region: &ExportRegion) -> Result<Vec<Entry>> {
    let mut previous_index = None;
    loop {
        let Some(state) = load_export_state(raft, region.peer_id) else {
            return Ok(Vec::new());
        };
        if state.exported_index >= region.committed_index {
            return Ok(Vec::new());
        }
        let index = state.exported_index;
        let mut entries = Vec::new();
        // TODO: Investigate rfengine's log-memory retention and offload model,
        // including cold-fetch latency and the read lock held across rlog I/O.
        match raft.fetch_raft_entries_to(
            region.peer_id,
            index + 1,
            region.committed_index + 1,
            None,
            &mut entries,
            None,
        ) {
            Ok(_) => return Ok(entries),
            Err(rfengine::Error::EntriesCompacted) if previous_index != Some(index) => {
                previous_index = Some(index);
            }
            Err(error) => return Err(error.into()),
        }
    }
}

#[derive(Clone)]
struct RaftLogExportResources {
    raft: rfengine::RfEngine,
    dfs: Arc<dyn Dfs>,
    pd: Arc<dyn PdClient>,
    cluster_id: u64,
    compression_type: rfengine::CompressionType,
}

struct PublishObjectIds {
    segment_id: u64,
    data_file_ids: BTreeMap<u32, u64>,
}

pub(crate) struct RaftLogExportRunner {
    resources: RaftLogExportResources,
    router: RaftRouter,
}

impl RaftLogExportRunner {
    pub(crate) fn new(
        raft: rfengine::RfEngine,
        dfs: Arc<dyn Dfs>,
        pd: Arc<dyn PdClient>,
        cluster_id: u64,
        compression_type: rfengine::CompressionType,
        router: RaftRouter,
    ) -> Self {
        Self {
            resources: RaftLogExportResources {
                raft,
                dfs,
                pd,
                cluster_id,
                compression_type,
            },
            router,
        }
    }

    fn publish(&self, regions: Vec<ExportRegion>, last_segment_id: u64, publication: Weak<()>) {
        let publication_data = Publication::encode(&self.resources, &self.router, regions);
        let resources = self.resources.clone();
        let router = self.router.clone();
        resources
            .dfs
            .get_runtime()
            .handle()
            .clone()
            .spawn(async move {
                while publication.strong_count() != 0 {
                    match publish_objects(&resources, &publication_data, last_segment_id).await {
                        Ok(segment_id) => {
                            publication_data.publish_updates(&router, segment_id);
                            router.send_store(StoreMsg::RaftLogExportPublished(segment_id));
                            return;
                        }
                        Err(error) => {
                            error!("raft log export upload failed"; "err" => ?error);
                            publication_data.report_error(&router, &error);
                            tokio::time::sleep(RETRY_INTERVAL).await;
                        }
                    }
                }
            });
    }
}

impl Runnable for RaftLogExportRunner {
    type Task = RaftLogExportTask;

    fn run(&mut self, task: RaftLogExportTask) {
        self.publish(task.regions, task.last_segment_id, task.publication);
    }

    fn shutdown(&mut self) {
        info!("raft log export worker stopped");
    }
}

async fn publish_objects(
    resources: &RaftLogExportResources,
    publication: &Publication,
    last_published_segment_id: u64,
) -> Result<u64> {
    if publication.data_files.is_empty() {
        return Ok(last_published_segment_id);
    }
    let object_ids = publication
        .object_ids
        .get_or_try_init(|| allocate_publish_object_ids(resources.pd.as_ref(), publication))
        .await?;
    for (keyspace_id, encoded) in &publication.data_files {
        let data_file_id = object_ids.data_file_ids[keyspace_id];
        publish_object(
            resources,
            data_file_id,
            FileType::RaftLogSegmentData,
            encoded.data.clone(),
        )
        .await?;
    }

    let mut segment = publication.render_segment(resources, object_ids);
    let segment_data = encode_segment(&mut segment);
    publish_object(
        resources,
        object_ids.segment_id,
        FileType::RaftLogSegment,
        segment_data,
    )
    .await?;
    Ok(object_ids.segment_id)
}

async fn publish_object(
    resources: &RaftLogExportResources,
    object_id: u64,
    file_type: FileType,
    data: Bytes,
) -> Result<()> {
    let key = resources.dfs.file_key(object_id, file_type);
    let physical_size = data.len();
    resources
        .dfs
        .put_object(key.clone(), data, key)
        .await
        .map_err(|err| -> crate::Error { box_err!(err) })?;
    NATIVE_BR_RAFT_LOG_EXPORT_SEGMENT_PHYSICAL_BYTES.observe(physical_size as f64);
    Ok(())
}

async fn allocate_publish_object_ids(
    pd: &dyn PdClient,
    publication: &Publication,
) -> Result<PublishObjectIds> {
    let count = publication.data_files.len() as u32 + 1;
    let last_id = pd.batch_get_tso(count).await?.into_inner();
    let segment_id = last_id - u64::from(count - 1);
    let data_file_ids = publication
        .data_files
        .keys()
        .enumerate()
        .map(|(offset, keyspace_id)| (*keyspace_id, segment_id + offset as u64 + 1))
        .collect();
    Ok(PublishObjectIds {
        segment_id,
        data_file_ids,
    })
}
