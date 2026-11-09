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
        CasualMessage, StoreMsg,
        metrics::{
            NATIVE_BR_RAFT_LOG_EXPORT_INITIAL_SNAPSHOT_COUNTER,
            NATIVE_BR_RAFT_LOG_EXPORT_OBJECT_UPLOAD_BYTES,
        },
        peer::get_preprocess_cmd,
        rlog,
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
        let snapshot_reason = snapshot_creation_reason(current.as_ref(), region);
        let mut state = current
            .filter(|state| state.epoch_version == epoch_version)
            .unwrap_or_else(|| RegionExportState {
                epoch_version,
                ..Default::default()
            });
        if let Some(reason) = snapshot_reason {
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
            NATIVE_BR_RAFT_LOG_EXPORT_INITIAL_SNAPSHOT_COUNTER
                .with_label_values(&[reason.as_str()])
                .inc();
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
            return Ok(snapshot_reason
                .is_some()
                .then_some((state, Vec::new(), true)));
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
            Ok(_) => return Ok(Some((state, entries, snapshot_reason.is_some()))),
            Err(rfengine::Error::EntriesCompacted) if previous_index != Some(index) => {
                previous_index = Some(index);
            }
            Err(error) => return Err(error.into()),
        }
    }
}

/// Mutually exclusive causes of actual snapshot construction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SnapshotReason {
    Initial,
    StateReset,
    LogGc,
    ForcedRefresh,
}

impl SnapshotReason {
    fn as_str(self) -> &'static str {
        match self {
            Self::Initial => "initial",
            Self::StateReset => "state_reset",
            Self::LogGc => "log_gc",
            Self::ForcedRefresh => "forced_refresh",
        }
    }
}

/// Selects whether and why to construct a snapshot, after rejecting stale
/// targets. Required baselines take precedence over a requested refresh.
/// A reset persists an empty state at the new epoch; a control change clears
/// state entirely. This distinction survives preprocessing and restart.
fn snapshot_creation_reason(
    current: Option<&RegionExportState>,
    target: &Target,
) -> Option<SnapshotReason> {
    let Some(state) = current else {
        return Some(SnapshotReason::Initial);
    };
    if state.epoch_version < target.region.get_region_epoch().version
        || !state.has_initial_snapshot()
    {
        return Some(SnapshotReason::StateReset);
    }
    if state.exported_index < target.truncated_index {
        return Some(SnapshotReason::LogGc);
    }
    (target.force_generate_initial_snapshot
        && state.get_initial_snapshot().index < target.meta.data_sequence)
        .then_some(SnapshotReason::ForcedRefresh)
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
    // Publication writes only complete segment metadata and data objects.
    let kind = match file_type {
        FileType::RaftLogSegment => "metadata",
        FileType::RaftLogSegmentData => "data",
        _ => unreachable!("export publication only uploads segment metadata and data"),
    };
    NATIVE_BR_RAFT_LOG_EXPORT_OBJECT_UPLOAD_BYTES
        .with_label_values(&[kind])
        .observe(physical_size as f64);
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

    use kvengine::dfs::InMemFs;
    use test_pd_client::TestPdClient;

    use super::*;
    use crate::store::{
        PeerMsg, initial_region,
        peer::PreprocessContext,
        raft_group_backup::{
            format::{decode_segment, tests::entry},
            testing::{history::History, state::ThreadGroupGuard, worker::*},
        },
        tests::new_test_peer_env,
    };

    #[test]
    fn test_snapshot_reason_distinguishes_persisted_reset_from_control_clear() {
        let _group = ThreadGroupGuard::enter(Default::default());
        let mut target = target(211, 103, 17, 30);
        target.region = initial_region(1, 211, 103);
        let (peer, mut ctx, _dir) = new_test_peer_env(&target.region, None);

        // Publication sees the new epoch already persisted by preprocessing.
        target.region.mut_region_epoch().version += 1;
        target.force_generate_initial_snapshot = true;
        PreprocessContext::from_raft_context(&mut ctx).reset_export_state(103, &target.region);
        ctx.global
            .engines
            .raft
            .write(std::mem::take(&mut ctx.raft_wb))
            .unwrap();
        let state = load_export_state(&ctx.global.engines.raft, 103).unwrap();
        assert_eq!(
            state.epoch_version,
            target.region.get_region_epoch().version
        );
        assert_eq!(
            snapshot_creation_reason(Some(&state), &target),
            Some(SnapshotReason::StateReset)
        );

        // Enabling export after a control change needs a fresh baseline, even
        // when the backup also requests a snapshot refresh.
        PreprocessContext::from_raft_context(&mut ctx)
            .clear_export_state(103, peer.peer.get_store().shard_meta.as_ref().unwrap());
        ctx.global
            .engines
            .raft
            .write(std::mem::take(&mut ctx.raft_wb))
            .unwrap();
        let state = load_export_state(&ctx.global.engines.raft, 103);
        assert!(state.is_none());
        assert_eq!(
            snapshot_creation_reason(state.as_ref(), &target),
            Some(SnapshotReason::Initial)
        );
    }

    #[test]
    fn test_snapshot_reason_preserves_gc_boundary_and_refresh_noop() {
        let exporter = exporter();
        let mut target = target(301, 501, 17, 30);
        exporter.seed(&target, 10, &[]);
        let state = load_export_state(&exporter.raft, target.peer_id).unwrap();
        target.meta.data_sequence = 30;
        // Ordinary flush progress keeps the baseline, including when GC has
        // reached exactly its exported index.
        target.truncated_index = 10;
        assert_eq!(snapshot_creation_reason(Some(&state), &target), None);
        target.force_generate_initial_snapshot = true;
        assert_eq!(
            snapshot_creation_reason(Some(&state), &target),
            Some(SnapshotReason::ForcedRefresh)
        );
        // A log gap makes reconstruction necessary independently of refresh.
        target.truncated_index = 11;
        assert_eq!(
            snapshot_creation_reason(Some(&state), &target),
            Some(SnapshotReason::LogGc)
        );
        // An already covered snapshot makes even a forced request a no-op.
        target.truncated_index = 10;
        target.meta.data_sequence = 10;
        assert_eq!(snapshot_creation_reason(Some(&state), &target), None);
        // Covered indexes from an older epoch do not provide the new baseline.
        target.region.mut_region_epoch().version += 1;
        assert_eq!(
            snapshot_creation_reason(Some(&state), &target),
            Some(SnapshotReason::StateReset)
        );
    }

    #[test]
    fn test_flush_waits_for_peer_processing_after_releasing_store_slot() {
        let mut exporter = exporter();
        let target = target(301, 501, 17, 11);
        exporter.seed(&target, 10, &[entry(11, 7, b"committed")]);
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
        let exporter = exporter();
        let dfs = &exporter.dfs;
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
    fn test_publication_exports_committed_histories_across_keyspaces() {
        use FileType::{Blob, Sst, TxnChunk};

        let mut exporter = exporter();
        let dfs = exporter.dfs.clone();
        let segment_id = SEGMENT_ID;
        let a = target(301, 501, 17, 15);
        let b = target(307, 503, 17, 22);
        let c = target(311, 509, 29, 32);
        let caught_up = target(317, 523, 17, 50);

        // Retain original flush outputs alongside ingest files and txn chunks.
        let (_, mut committed) = History::new(&a.region, 11, 7)
            .change_set(&ingest(811, 823, 811))
            .txn_file(&kvenginepb::TxnFileRef {
                chunk_ids: vec![839, 853],
                ..Default::default()
            })
            .change_set(&flush(877))
            .change_set(&ingest(811, 823, 811))
            .into_entries();
        committed.push(entry(15, 11, b"last committed"));
        let history = [
            vec![entry(10, 3, b"already exported")],
            committed.clone(),
            vec![entry(16, 13, b"uncommitted tail")],
        ]
        .concat();
        let b_entries = vec![entry(21, 17, b"b-old"), entry(22, 19, b"b-new")];
        let c_entries = vec![entry(31, 21, b"c-old"), entry(32, 23, b"c-new")];
        exporter.seed(&a, 10, &history);
        exporter.seed(&b, 20, &b_entries);
        exporter.seed(&c, 30, &c_entries);
        exporter.seed(&caught_up, 50, &[]);

        let updates = exporter.publish(vec![c, caught_up, a, b]);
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
            BTreeSet::new()
        );

        // Exporting an existing inline baseline's tail does not archive that snapshot
        // again.
        let metadata = dfs.get_runtime().block_on(read_object(
            dfs.as_ref(),
            segment_id,
            FileType::RaftLogSegment,
        ));
        let metadata = decode_segment(&metadata).unwrap();
        assert_eq!(
            (metadata.segment_id, metadata.cluster_id, metadata.store_id),
            (segment_id, 907, 503)
        );
        assert!(metadata.initial_snapshots.is_empty());

        // Read actual objects after the producer and its source WAL are gone.
        drop(exporter);
        assert_eq!(
            read_archive(dfs.as_ref(), segment_id),
            BTreeMap::from([
                ((17, 301), committed),
                ((17, 307), b_entries),
                ((29, 311), c_entries),
            ])
        );
    }

    pub const SEGMENT_ID: u64 = (1_u64 << 62) + 1;

    fn exporter() -> Exporter {
        let dir = tempfile::tempdir().unwrap();
        let raft = crate::store::raft_group_backup::exporting::open_raft(dir.path());
        let dfs = Arc::new(InMemFs::new());
        let pd = Arc::new(TestPdClient::new(907, false));
        // Give archive objects deterministic identities above the current TSO.
        pd.set_tso((SEGMENT_ID - 1).into());
        let (peer_tx, peers) = crate::raft_router_peer_channel(32);
        let (store_tx, store) = tikv_util::mpsc::unbounded();
        let runner = Runner::new(
            raft.clone(),
            dfs.clone(),
            pd,
            907,
            503,
            rfengine::CompressionType::Lz4Compression,
            RaftRouter::new(peer_tx, store_tx),
        );
        Exporter {
            raft,
            dfs,
            _dir: dir,
            timeout: Duration::from_secs(3),
            runner,
            peers,
            store,
        }
    }

    /// Builds a publication target with explicit Region and peer identities.
    pub fn target(region_id: u64, peer_id: u64, keyspace_id: u32, backupable_index: u64) -> Target {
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

    /// Encodes an ingest with SST and blob dependencies.
    fn ingest(l0: u64, table: u64, blob: u64) -> kvenginepb::ChangeSet {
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
        cs
    }

    /// Encodes a flush output retained by backup replay.
    fn flush(file_id: u64) -> kvenginepb::ChangeSet {
        let mut cs = kvengine::new_change_set(301, 19);
        cs.mut_flush().mut_l0_create().id = file_id;
        cs
    }

    /// Normalizes typed dependency identities for comparison.
    pub fn references(files: &[(FileType, u64, u64)]) -> References {
        files
            .iter()
            .map(|&(kind, id, index)| (kind as u32, id, index))
            .collect()
    }
}
