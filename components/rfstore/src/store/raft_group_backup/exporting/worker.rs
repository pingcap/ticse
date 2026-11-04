// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::BTreeMap,
    fmt::{Display, Formatter},
    sync::{Arc, Weak},
    time::Duration,
};

use bytes::Bytes;
use futures::channel::oneshot;
use kvengine::{
    ShardMeta,
    dfs::{Dfs, FileType},
};
use kvproto::metapb::Region;
use pd_client::PdClient;
use raft_proto::eraftpb::Entry;
use rfenginepb::{
    FileDependency, RaftEntrySegment, RaftEntrySegmentData, RaftEntrySegmentDataFile,
    RegionExportState, RegionExportStateVersion, SegmentPosition,
};
use tikv_util::{box_err, error, info, worker::Runnable};

use super::{
    super::format::{SegmentDataFileWriter, encode_segment},
    FlushResults, load_export_state, new_initial_snapshot,
    state::join_export_state,
};
use crate::{
    RaftRouter, RaftStoreRouter, Result,
    store::{
        CasualMessage, StoreMsg, metrics::NATIVE_BR_RAFT_LOG_EXPORT_SEGMENT_PHYSICAL_BYTES,
        peer::get_preprocess_cmd, rlog,
    },
};

// TODO: GPT arbitrarily chose this hard-coded retry interval.
// Change it before merging.
const RETRY_INTERVAL: Duration = Duration::from_millis(100);

/// One frozen preprocessed metadata image and its publication options.
pub(crate) struct Target {
    pub region: Region,
    pub peer_id: u64,
    pub meta: ShardMeta,
    pub backupable_index: u64,
    pub truncated_index: u64,
    pub force_generate_initial_snapshot: bool,
}

/// One Store publication, carrying identities and preprocessed upper bounds.
pub(crate) struct Task {
    pub regions: Vec<Target>,
    pub publication: Weak<()>,
    pub flushes: Vec<oneshot::Sender<Arc<FlushResults>>>,
}

impl Display for Task {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "publish {} export regions", self.regions.len())
    }
}

#[derive(Debug)]
struct EncodedDataFile {
    data: Bytes,
    metadata: RaftEntrySegmentDataFile,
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

// Replay opens the original flush SSTs, ingest SST/blob objects, and txn
// chunks. Compaction outputs are omitted because replay keeps the uncompacted
// inputs.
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
        let flush = change_set.get_flush();
        if let Some(file) = flush.l0_create.as_ref() {
            record(dependency(FileType::Sst, file.id));
        }
        for file in flush.get_l0_creates() {
            record(dependency(FileType::Sst, file.id));
        }
        let initial_flush = change_set.get_initial_flush();
        for file in initial_flush.get_l0_creates() {
            record(dependency(FileType::Sst, file.id));
        }
        for file in initial_flush.get_table_creates() {
            record(dependency(FileType::Sst, file.id));
        }
    }
    Ok(())
}

pub(crate) type Scheduler = tikv_util::worker::Scheduler<Task>;

/// Encoded publication objects and the progress deltas they establish.
struct Publication {
    data_files: BTreeMap<u32, EncodedDataFile>,
    // Region ID, Peer ID, complete state, and whether this publication generated its snapshot.
    updates: Vec<(u64, u64, RegionExportState, bool)>,
    results: FlushResults,
    object_ids: tokio::sync::OnceCell<PublishObjectIds>,
    segment_data: tokio::sync::OnceCell<Bytes>,
}

impl Publication {
    /// Fetch each Region's remaining range and encode its records and
    /// dependencies together. Entry data exists only for this publication.
    fn encode(resources: &Resources, mut regions: Vec<Target>) -> Self {
        regions.sort_by_key(|region| (region.meta.range.keyspace_id, region.region.id));
        let mut data_files = BTreeMap::new();
        let mut updates = Vec::new();
        let mut results = FlushResults::new();
        for keyspace in
            regions.chunk_by(|a, b| a.meta.range.keyspace_id == b.meta.range.keyspace_id)
        {
            let mut writer =
                SegmentDataFileWriter::new(resources.cluster_id, resources.compression_type);
            for region in keyspace {
                let encoded = prepare_region(&resources.raft, region).and_then(|fetched| {
                    let Some((mut state, entries, new_snapshot)) = fetched else {
                        return Ok(None);
                    };
                    let mut dependencies = BTreeMap::new();
                    for entry in &entries {
                        record_dependencies(entry, &mut dependencies)?;
                    }
                    writer.append(region.region.id, entries)?;
                    join_export_state(
                        &mut state,
                        RegionExportState {
                            epoch_version: region.region.get_region_epoch().version,
                            exported_index: region.backupable_index,
                            dependency_objects: to_dependencies(dependencies).into(),
                            ..Default::default()
                        },
                    );
                    Ok(Some((state, new_snapshot)))
                });
                let result = match encoded {
                    Ok(Some((state, new_snapshot))) => {
                        updates.push((region.region.id, region.peer_id, state, new_snapshot));
                        Ok(())
                    }
                    Ok(None) => Ok(()),
                    Err(error) => {
                        error!("failed to prepare raft log publication"; "region_id" => region.region.id, "err" => ?error);
                        Err(error.to_string())
                    }
                };
                results.insert(region.region.id, result);
            }
            let (data, metadata) = writer.finish();
            if !metadata.region_blocks.is_empty() {
                data_files.insert(
                    keyspace[0].meta.range.keyspace_id,
                    EncodedDataFile { data, metadata },
                );
            }
        }
        Self {
            data_files,
            updates,
            results,
            object_ids: tokio::sync::OnceCell::new(),
            segment_data: tokio::sync::OnceCell::new(),
        }
    }

    fn render_segment(
        &self,
        resources: &Resources,
        object_ids: &PublishObjectIds,
    ) -> RaftEntrySegment {
        let mut segment = RaftEntrySegment::new();
        segment.segment_id = object_ids.segment_id;
        segment.cluster_id = resources.cluster_id;
        segment.store_id = resources.store_id;
        segment.initial_snapshots = self
            .updates
            .iter()
            .filter(|(_, _, _, new_snapshot)| *new_snapshot)
            .map(|(_, _, state, _)| state.get_initial_snapshot())
            .cloned()
            .collect();
        for (keyspace_id, encoded) in &self.data_files {
            let mut data_file = encoded.metadata.clone();
            data_file.id = object_ids.data_file_ids[keyspace_id];
            let mut segment_data = RaftEntrySegmentData::new();
            segment_data.keyspace_id = *keyspace_id;
            segment_data.data_files.push(data_file);
            segment.segment_data.push(segment_data);
        }
        segment
    }

    fn publish_updates(
        self,
        router: &RaftRouter,
        track_processing: bool,
    ) -> Vec<(u64, oneshot::Receiver<()>)> {
        let mut pending = Vec::new();
        let mut ordinal = 0;
        for (region_id, peer_id, mut update, new_snapshot) in self.updates {
            let snapshot = update.mut_initial_snapshot();
            if new_snapshot {
                snapshot.set_in_segment(SegmentPosition {
                    id: self.object_ids.get().unwrap().segment_id,
                    index: ordinal,
                    ..Default::default()
                });
                ordinal += 1;
            }
            update.version = RegionExportStateVersion::V2;
            let processed = track_processing.then(|| {
                let (processed, receiver) = oneshot::channel();
                pending.push((region_id, receiver));
                processed
            });
            router.send_casual_msg(
                region_id,
                CasualMessage::RaftLogExportState {
                    peer_id,
                    update,
                    processed,
                },
            );
        }
        pending
    }
}

/// Selects a complete snapshot baseline and reads the remaining preprocessed
/// entries. Concurrent publication can advance the readable prefix during GC.
fn prepare_region(
    raft: &rfengine::RfEngine,
    region: &Target,
) -> Result<Option<(RegionExportState, Vec<Entry>, bool)>> {
    let epoch_version = region.region.get_region_epoch().version;
    let mut previous_index = None;
    loop {
        let current = load_export_state(raft, region.peer_id);
        // A Region can change version after the Store dispatches this publication.
        if current
            .as_ref()
            .is_some_and(|state| state.epoch_version > epoch_version)
        {
            return Ok(None);
        }
        let mut state = current
            .filter(|state| state.epoch_version == epoch_version)
            .unwrap_or_else(|| RegionExportState {
                epoch_version,
                ..Default::default()
            });
        let snapshot_index = state.get_initial_snapshot().index;
        let generate_snapshot = !state.has_initial_snapshot()
            || state.exported_index < region.truncated_index
            || (region.force_generate_initial_snapshot
                && snapshot_index < region.meta.data_sequence);
        if generate_snapshot {
            if !region.meta.initial_flushed()
                || region.meta.seq.max(region.meta.data_sequence) > region.backupable_index
            {
                return Err(crate::Error::ExportNotReady {
                    region_id: region.region.id,
                    peer_id: region.peer_id,
                    message: "export initial snapshot is not initial-flushed and preprocessed"
                        .to_owned(),
                });
            }
            let snapshot = new_initial_snapshot(&region.region, &region.meta);
            let mut initial = RegionExportState {
                epoch_version,
                exported_index: snapshot.index,
                initial_snapshot: Some(snapshot).into(),
                ..Default::default()
            };
            join_export_state(&mut initial, state);
            state = initial;
        }
        if state.exported_index >= region.backupable_index {
            return Ok(generate_snapshot.then_some((state, Vec::new(), true)));
        }
        let index = state.exported_index;
        let mut entries = Vec::new();
        // Concurrent publication can advance the GC fence while this range is read.
        match raft.fetch_raft_entries_to(
            region.peer_id,
            index + 1,
            region.backupable_index + 1,
            None,
            &mut entries,
            None,
        ) {
            Ok(_) => return Ok(Some((state, entries, generate_snapshot))),
            Err(rfengine::Error::EntriesCompacted) if previous_index != Some(index) => {
                previous_index = Some(index);
            }
            Err(error) => return Err(error.into()),
        }
    }
}

#[derive(Clone)]
struct Resources {
    raft: rfengine::RfEngine,
    dfs: Arc<dyn Dfs>,
    pd: Arc<dyn PdClient>,
    cluster_id: u64,
    store_id: u64,
    compression_type: rfengine::CompressionType,
}

struct PublishObjectIds {
    segment_id: u64,
    data_file_ids: BTreeMap<u32, u64>,
}

pub(crate) struct Runner {
    resources: Resources,
    router: RaftRouter,
}

impl Runner {
    pub(crate) fn new(
        raft: rfengine::RfEngine,
        dfs: Arc<dyn Dfs>,
        pd: Arc<dyn PdClient>,
        cluster_id: u64,
        store_id: u64,
        compression_type: rfengine::CompressionType,
        router: RaftRouter,
    ) -> Self {
        Self {
            resources: Resources {
                raft,
                dfs,
                pd,
                cluster_id,
                store_id,
                compression_type,
            },
            router,
        }
    }

    fn publish(
        &self,
        regions: Vec<Target>,
        publication: Weak<()>,
        mut flushes: Vec<oneshot::Sender<Arc<FlushResults>>>,
    ) {
        let mut publication_data = Publication::encode(&self.resources, regions);
        let resources = self.resources.clone();
        let router = self.router.clone();
        resources
            .dfs
            .get_runtime()
            .handle()
            .clone()
            .spawn(async move {
                // TODO: 这里处理好了并发吗？无论如何看起来有点怪。
                while publication.strong_count() != 0 {
                    match publish_objects(&resources, &publication_data).await {
                        Ok(()) => {
                            let mut results = std::mem::take(&mut publication_data.results);
                            let pending =
                                publication_data.publish_updates(&router, !flushes.is_empty());
                            // Release the Store slot independently of Peer processing.
                            router.send_store(StoreMsg::RaftLogExportPublished);
                            if flushes.is_empty() {
                                return;
                            }
                            for (region_id, processed) in futures::future::join_all(
                                pending
                                    .into_iter()
                                    .map(|(id, processed)| async move { (id, processed.await) }),
                            )
                            .await
                            {
                                if let Err(error) = processed {
                                    results.insert(
                                        region_id,
                                        Err(format!("publication update was dropped: {error}")),
                                    );
                                }
                            }
                            let results = Arc::new(results);
                            for completion in flushes {
                                let _ = completion.send(results.clone());
                            }
                            return;
                        }
                        Err(error) => {
                            error!("raft log export upload failed"; "err" => ?error);
                            if !flushes.is_empty() {
                                let mut results = publication_data.results.clone();
                                let message = error.to_string();
                                for (region_id, ..) in &publication_data.updates {
                                    results.insert(*region_id, Err(message.clone()));
                                }
                                let results = Arc::new(results);
                                for completion in flushes.drain(..) {
                                    let _ = completion.send(results.clone());
                                }
                            }
                            tokio::time::sleep(RETRY_INTERVAL).await;
                        }
                    }
                }
            });
    }
}

impl Runnable for Runner {
    type Task = Task;

    fn run(&mut self, task: Task) {
        self.publish(task.regions, task.publication, task.flushes);
    }

    fn shutdown(&mut self) {
        info!("raft log export worker stopped");
    }
}

async fn publish_objects(resources: &Resources, publication: &Publication) -> Result<()> {
    if publication.updates.is_empty() {
        return Ok(());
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

    let segment_data = publication
        .segment_data
        .get_or_try_init(|| async {
            let segment = publication.render_segment(resources, object_ids);
            Ok::<_, crate::Error>(encode_segment(segment)?)
        })
        .await?;
    publish_object(
        resources,
        object_ids.segment_id,
        FileType::RaftLogSegment,
        segment_data.clone(),
    )
    .await?;
    Ok(())
}

async fn publish_object(
    resources: &Resources,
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

#[cfg(test)]
mod tests {
    use std::{collections::BTreeSet, time::Duration};

    use engine_traits::GetObjectOptions;
    use kvengine::dfs::InMemFs;
    use protobuf::Message;
    use test_pd_client::TestPdClient;
    use tikv_util::mpsc::Receiver;

    use super::*;
    use crate::{
        RaftRouterReceiver,
        store::{
            PeerMsg, initial_region,
            peer::ProposalContext,
            raft_group_backup::{
                exporting::write_export_state,
                format::{decode_region_block, decode_segment},
                test_entry as entry,
            },
        },
    };

    type References = BTreeSet<(u32, u64, u64)>;
    type Updates = BTreeSet<(u64, u64, u64, References)>;

    struct Exporter {
        runner: Runner,
        peers: RaftRouterReceiver,
        store: Receiver<StoreMsg>,
    }

    impl Exporter {
        fn new(raft: rfengine::RfEngine, dfs: Arc<InMemFs>, pd: Arc<TestPdClient>) -> Self {
            let (peer_tx, peers) = crate::raft_router_peer_channel(32);
            let (store_tx, store) = tikv_util::mpsc::unbounded();
            let runner = Runner::new(
                raft,
                dfs,
                pd,
                907,
                503,
                rfengine::CompressionType::Lz4Compression,
                RaftRouter::new(peer_tx, store_tx),
            );
            Self {
                runner,
                peers,
                store,
            }
        }

        /// Emulates Peer processing after publication releases the Store slot.
        fn publish(&mut self, regions: Vec<Target>) -> (Updates, BTreeSet<(u64, u64)>) {
            let peer_ids = regions
                .iter()
                .map(|target| (target.region.id, target.peer_id))
                .collect::<BTreeMap<_, _>>();
            let publication = Arc::new(());
            let (completion, completed) = oneshot::channel();
            self.runner.run(Task {
                regions,
                publication: Arc::downgrade(&publication),
                flushes: vec![completion],
            });
            let StoreMsg::RaftLogExportPublished =
                self.store.recv_timeout(Duration::from_secs(3)).unwrap()
            else {
                panic!("expected publication completion")
            };
            let mut updates = BTreeSet::new();
            while let Ok((region_id, message)) = self.peers.try_recv() {
                let PeerMsg::CasualMessage(CasualMessage::RaftLogExportState {
                    peer_id,
                    update,
                    processed,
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
                if let Some(processed) = processed {
                    let _ = processed.send(());
                }
            }
            let results = futures::executor::block_on(completed).unwrap();
            let failures = results
                .iter()
                .filter_map(|(region_id, result)| {
                    result.is_err().then_some((*region_id, peer_ids[region_id]))
                })
                .collect();
            (updates, failures)
        }
    }

    fn target(region_id: u64, peer_id: u64, keyspace_id: u32, backupable_index: u64) -> Target {
        let region = initial_region(503, region_id, peer_id);
        let mut meta = ShardMeta::default();
        meta.id = region_id;
        meta.ver = region.get_region_epoch().version;
        meta.range.keyspace_id = keyspace_id;
        Target {
            region,
            peer_id,
            meta,
            backupable_index,
            truncated_index: 0,
            force_generate_initial_snapshot: false,
        }
    }

    fn preprocess_entry(index: u64, build: impl FnOnce(&mut rlog::CustomBuilder)) -> Entry {
        let mut builder = rlog::CustomBuilder::new();
        build(&mut builder);
        let mut command = kvproto::raft_cmdpb::RaftCmdRequest::default();
        command.set_custom_request(builder.build());
        let mut entry = entry(index, 7, &command.write_to_bytes().unwrap());
        entry.context = ProposalContext::PRE_PROCESS.to_vec().into();
        entry
    }

    fn ingest_entry(index: u64, l0: u64, table: u64, blob: u64) -> Entry {
        let mut cs = kvengine::new_change_set(301, 19);
        cs.mut_ingest_files().l0_creates.push(kvenginepb::L0Create {
            id: l0,
            ..Default::default()
        });
        cs.mut_ingest_files()
            .table_creates
            .push(kvenginepb::TableCreate {
                id: table,
                ..Default::default()
            });
        cs.mut_ingest_files()
            .blob_creates
            .push(kvenginepb::BlobCreate {
                id: blob,
                ..Default::default()
            });
        preprocess_entry(index, |log| log.set_change_set(&cs))
    }

    fn txn_file_entry(index: u64, chunk_ids: &[u64]) -> Entry {
        let chunks = kvenginepb::TxnFileRef {
            chunk_ids: chunk_ids.to_vec(),
            ..Default::default()
        };
        preprocess_entry(index, |log| log.set_txn_file(&chunks))
    }

    fn flush_entry(index: u64, file_id: u64) -> Entry {
        let mut cs = kvengine::new_change_set(301, 19);
        cs.mut_flush().mut_l0_create().id = file_id;
        preprocess_entry(index, |log| log.set_change_set(&cs))
    }

    #[test]
    fn test_flush_dependencies_retain_all_ssts_and_latest_reference() {
        let mut dependencies = BTreeMap::new();
        record_dependencies(&flush_entry(11, 811), &mut dependencies).unwrap();

        let mut cs = kvengine::new_change_set(301, 19);
        for id in [811, 823] {
            cs.mut_flush().mut_l0_creates().push(kvenginepb::L0Create {
                id,
                ..Default::default()
            });
        }
        let entry = preprocess_entry(13, |log| log.set_change_set(&cs));
        record_dependencies(&entry, &mut dependencies).unwrap();

        let mut cs = kvengine::new_change_set(301, 19);
        cs.mut_initial_flush()
            .mut_l0_creates()
            .push(kvenginepb::L0Create {
                id: 839,
                ..Default::default()
            });
        cs.mut_initial_flush()
            .mut_table_creates()
            .push(kvenginepb::TableCreate {
                id: 853,
                ..Default::default()
            });
        let entry = preprocess_entry(17, |log| log.set_change_set(&cs));
        record_dependencies(&entry, &mut dependencies).unwrap();

        // An empty flush must not retain a default SST ID.
        let mut cs = kvengine::new_change_set(301, 19);
        cs.mut_flush();
        let entry = preprocess_entry(19, |log| log.set_change_set(&cs));
        record_dependencies(&entry, &mut dependencies).unwrap();

        assert_eq!(
            dependencies,
            BTreeMap::from([
                (dependency(FileType::Sst, 811), 13),
                (dependency(FileType::Sst, 823), 13),
                (dependency(FileType::Sst, 839), 17),
                (dependency(FileType::Sst, 853), 17),
            ])
        );
    }

    fn references(files: &[(FileType, u64, u64)]) -> References {
        files
            .iter()
            .map(|&(kind, id, index)| (kind as u32, id, index))
            .collect()
    }

    fn seed(raft: &rfengine::RfEngine, target: &Target, exported_index: u64, entries: &[Entry]) {
        let mut region = initial_region(13, target.region.id, target.peer_id);
        region.mut_region_epoch().version = target.region.get_region_epoch().version;
        let mut state = rfenginepb::RegionExportState {
            epoch_version: target.region.get_region_epoch().version,
            exported_index,
            ..Default::default()
        };
        let mut meta = kvengine::ShardMeta::default();
        meta.id = target.region.id;
        meta.ver = target.region.get_region_epoch().version;
        meta.data_sequence = exported_index;
        state.set_initial_snapshot(super::super::new_initial_snapshot(&region, &meta));
        let mut wb = rfengine::WriteBatch::new();
        write_export_state(&mut wb, target.peer_id, &region, &state);
        for entry in entries {
            wb.append_raft_log(
                target.peer_id,
                target.region.id,
                target.meta.range.keyspace_id,
                entry,
            );
        }
        raft.write(wb).unwrap();
    }

    async fn read_object(dfs: &dyn Dfs, id: u64, file_type: FileType) -> Bytes {
        let key = dfs.file_key(id, file_type);
        dfs.get_object(key.clone(), key, GetObjectOptions::default())
            .await
            .unwrap()
    }

    /// Materialize every Region from actual archive objects, without consulting
    /// the exporter or selecting the expected Region set from its metadata.
    fn read_archive(dfs: &dyn Dfs, segment_id: u64) -> BTreeMap<(u32, u64), Vec<Entry>> {
        dfs.get_runtime().block_on(async {
            let segment =
                decode_segment(&read_object(dfs, segment_id, FileType::RaftLogSegment).await)
                    .unwrap();
            assert_eq!(
                (segment.segment_id, segment.cluster_id, segment.store_id),
                (segment_id, 907, 503)
            );
            let mut entries = BTreeMap::new();
            for keyspace in segment.segment_data.into_vec() {
                for file in keyspace.data_files.into_vec() {
                    let data = read_object(dfs, file.id, FileType::RaftLogSegmentData).await;
                    for block in &file.region_blocks {
                        let start = block.compressed_offset as usize;
                        let end = start + block.compressed_length as usize;
                        let history =
                            decode_region_block(&data[start..end], file.compression_type).unwrap();
                        entries
                            .entry((keyspace.keyspace_id, block.region_id))
                            .or_insert_with(Vec::new)
                            .extend(history);
                    }
                }
            }
            entries
        })
    }

    #[test]
    fn test_publication_rejects_stale_epochs_and_unflushed_snapshots() {
        let dir = tempfile::tempdir().unwrap();
        let raft = super::super::open_test_raft(dir.path());
        let dfs = Arc::new(InMemFs::new());
        let pd = Arc::new(TestPdClient::new(907, false));
        let exporter = Exporter::new(raft.clone(), dfs, pd);
        let history = (6..=8)
            .map(|index| entry(index, 7, b"data"))
            .collect::<Vec<_>>();
        let mut current = target(301, 501, 17, 8);
        current.region.mut_region_epoch().version = 2;
        current.meta.ver = 2;
        seed(&raft, &current, 5, &history);
        assert!(
            prepare_region(&raft, &target(301, 501, 17, 8))
                .unwrap()
                .is_none()
        );

        let mut wb = rfengine::WriteBatch::new();
        let mut region = initial_region(13, 301, 501);
        region.mut_region_epoch().version = 2;
        write_export_state(
            &mut wb,
            501,
            &region,
            &rfenginepb::RegionExportState {
                epoch_version: 2,
                ..Default::default()
            },
        );
        raft.write(wb).unwrap();
        current.meta.parent = Some(Box::new(ShardMeta::default()));
        prepare_region(&raft, &current).unwrap_err();
        current.meta.parent = None;

        seed(&raft, &current, 5, &history);
        let publication = Publication::encode(&exporter.runner.resources, vec![current]);
        assert_eq!(publication.updates.len(), 1);
        let update = &publication.updates[0].2;
        assert_eq!(update.epoch_version, 2);
        assert_eq!(update.exported_index, 8);
    }

    #[test]
    fn test_flush_waits_for_peer_processing_after_releasing_store_slot() {
        let dir = tempfile::tempdir().unwrap();
        let raft = super::super::open_test_raft(dir.path());
        let dfs = Arc::new(InMemFs::new());
        let pd = Arc::new(TestPdClient::new(907, false));
        let mut exporter = Exporter::new(raft.clone(), dfs, pd);
        let target = target(301, 501, 17, 11);
        seed(&raft, &target, 10, &[entry(11, 7, b"committed")]);
        let publication = Arc::new(());
        let (completion, mut completed) = oneshot::channel();
        exporter.runner.run(Task {
            regions: vec![target],
            publication: Arc::downgrade(&publication),
            flushes: vec![completion],
        });

        // Store scheduling can continue while the publication update is queued.
        assert!(matches!(
            exporter.store.recv_timeout(Duration::from_secs(3)).unwrap(),
            StoreMsg::RaftLogExportPublished
        ));
        let (_, message) = exporter.peers.try_recv().unwrap();
        let PeerMsg::CasualMessage(CasualMessage::RaftLogExportState { processed, .. }) = *message
        else {
            panic!("expected publication update")
        };
        assert!(completed.try_recv().unwrap().is_none());
        processed.unwrap().send(()).unwrap();
        let results = futures::executor::block_on(completed).unwrap();
        assert_eq!(results[&301], Ok(()));
    }

    #[test]
    fn test_snapshot_only_publication_uses_distinct_ordinals() {
        let dir = tempfile::tempdir().unwrap();
        let raft = super::super::open_test_raft(dir.path());
        let dfs = Arc::new(InMemFs::new());
        let pd = Arc::new(TestPdClient::new(907, false));
        let exporter = Exporter::new(raft, dfs.clone(), pd);
        // Different Regions share the same Raft index and have distinct segment
        // ordinals.
        let publication = Publication::encode(
            &exporter.runner.resources,
            [(307, 503), (301, 501)]
                .iter()
                .map(|&(id, peer_id)| {
                    let mut target = target(id, peer_id, 17, 30);
                    target.meta.data_sequence = 30;
                    target.meta.seq = 30;
                    target
                })
                .collect(),
        );
        assert!(publication.data_files.is_empty());
        assert_eq!(publication.updates.len(), 2);
        dfs.get_runtime()
            .block_on(publish_objects(&exporter.runner.resources, &publication))
            .unwrap();
        let id = publication.object_ids.get().unwrap().segment_id;
        let segment = dfs
            .get_runtime()
            .block_on(super::super::super::format::read_segment(dfs.as_ref(), id))
            .unwrap()
            .0;
        assert_eq!(segment.initial_snapshots.len(), 2);
        assert!(segment.segment_data.is_empty());
        publication.publish_updates(&exporter.runner.router, false);
        for ordinal in 0..2 {
            let (id, message) = exporter.peers.recv_timeout(Duration::from_secs(3)).unwrap();
            let PeerMsg::CasualMessage(CasualMessage::RaftLogExportState { update, .. }) = *message
            else {
                panic!("expected snapshot progress")
            };
            assert_eq!(
                update.get_initial_snapshot().get_in_segment().index,
                ordinal
            );
            assert_eq!(update.get_initial_snapshot().index, 30);
            let inline = super::super::super::format::snapshot_from_segment(
                &segment,
                update.get_initial_snapshot(),
            )
            .unwrap();
            assert_eq!(
                crate::store::peer_storage::decode_snap_region(inline.get_snapshot_data())
                    .unwrap()
                    .id,
                id
            );
        }
    }

    #[test]
    fn test_publication_exports_durable_histories_and_isolates_unreadable_regions() {
        use FileType::{Blob, Sst, TxnChunk};

        let dir = tempfile::tempdir().unwrap();
        let raft = super::super::open_test_raft(dir.path());
        let dfs = Arc::new(InMemFs::new());
        let pd = Arc::new(TestPdClient::new(907, false));
        // A future TSO fixture gives archive objects deterministic identities.
        let segment_id = (1_u64 << 62) + 1;
        pd.set_tso((segment_id - 1).into());
        let mut exporter = Exporter::new(raft.clone(), dfs.clone(), pd.clone());
        let a = target(301, 501, 17, 15);
        let b = target(307, 503, 17, 22);
        let c = target(311, 509, 29, 32);
        let gap = target(313, 521, 29, 42);
        let caught_up = target(317, 523, 17, 50);

        // Retain original flush outputs alongside ingest files and txn chunks.
        let committed = vec![
            ingest_entry(11, 811, 823, 811),
            txn_file_entry(12, &[839, 853]),
            flush_entry(13, 877),
            ingest_entry(14, 811, 823, 811),
            entry(15, 11, b"last committed"),
        ];
        let history = [
            vec![entry(10, 3, b"already exported")],
            committed.clone(),
            vec![entry(16, 13, b"uncommitted tail")],
        ]
        .concat();
        let b_entries = vec![entry(21, 17, b"b-old"), entry(22, 19, b"b-new")];
        let c_entries = vec![entry(31, 21, b"c-old"), entry(32, 23, b"c-new")];
        seed(&raft, &a, 10, &history);
        seed(&raft, &b, 20, &b_entries);
        seed(&raft, &c, 30, &c_entries);
        seed(&raft, &gap, 40, &[entry(42, 29, b"gap")]);
        seed(&raft, &caught_up, 50, &[]);

        // A bad Region and one allocation failure must not lose healthy histories.
        pd.trigger_tso_failure();
        let (updates, failures) = exporter.publish(vec![c, caught_up, gap, a, b]);
        assert_eq!(
            failures,
            BTreeSet::from([(301, 501), (307, 503), (311, 509), (313, 521)])
        );
        let files = references(&[
            (Sst, 811, 14),
            (Sst, 823, 14),
            (Sst, 877, 13),
            (Blob, 811, 14),
            (TxnChunk, 839, 12),
            (TxnChunk, 853, 12),
        ]);
        assert_eq!(
            updates,
            BTreeSet::from([
                (301, 501, 15, files),
                (307, 503, 22, BTreeSet::new()),
                (311, 509, 32, BTreeSet::new()),
            ])
        );
        assert_eq!(
            exporter.publish(vec![target(317, 523, 17, 50)]),
            (BTreeSet::new(), BTreeSet::new())
        );

        // Exporting a legacy inline baseline's tail does not archive that snapshot
        // again.
        let metadata = dfs.get_runtime().block_on(read_object(
            dfs.as_ref(),
            segment_id,
            FileType::RaftLogSegment,
        ));
        assert!(
            decode_segment(&metadata)
                .unwrap()
                .initial_snapshots
                .is_empty()
        );

        // Read actual objects after the producer and its source WAL are gone.
        drop(exporter);
        raft.stop_worker(true);
        drop(raft);
        drop(dir);
        assert_eq!(
            read_archive(dfs.as_ref(), segment_id),
            BTreeMap::from([
                ((17, 301), committed),
                ((17, 307), b_entries),
                ((29, 311), c_entries),
            ])
        );
    }
}
