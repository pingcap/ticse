// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::BTreeMap,
    fmt::{Display, Formatter},
    sync::Arc,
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
    FileDependency, InitialSnapshot, RaftEntrySegment, RaftEntrySegmentData,
    RaftEntrySegmentDataFile, RegionExportState, SegmentPosition,
};
use tikv_util::{box_err, error, info, warn, worker::Runnable};
use tokio_util::sync::CancellationToken;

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

/// One frozen preprocessed metadata image and its publication options.
pub(crate) struct Target {
    pub region: Region,
    pub peer_id: u64,
    pub meta: ShardMeta,
    pub target_index: u64,
    pub force_generate_initial_snapshot: bool,
}

/// One Store publication, carrying identities and preprocessed upper bounds.
pub(crate) struct Task {
    pub regions: Vec<Target>,
    pub cancellation: CancellationToken,
    pub flushes: Vec<oneshot::Sender<Arc<FlushResults>>>,
}

impl Display for Task {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "publish {} export regions", self.regions.len())
    }
}

#[derive(Debug)]
struct EncodedDataFile {
    keyspace_id: u32,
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
// Corrupt custom payloads can fail Protobuf decoding even when the enclosing
// Raft command decodes successfully.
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

/// A Region's complete publication state and whether its initial snapshot was
/// generated for this publication and still needs a segment position.
struct RegionUpdate {
    region_id: u64,
    peer_id: u64,
    state: RegionExportState,
    generated_initial_snapshot: bool,
}

/// Encoded publication objects and the progress deltas they establish.
struct Publication {
    data_files: Vec<EncodedDataFile>,
    updates: Vec<RegionUpdate>,
    results: FlushResults,
    segment_id: u64,
}

impl Publication {
    /// Fetch each Region's remaining range and encode its records and
    /// dependencies together. Region preparation errors remain local to their
    /// target; shared object-ID allocation errors fail the publication.
    async fn encode(context: &PublishContext, regions: &mut [Target]) -> Result<Self> {
        let segment_id = context.pd.get_tso().await?.into_inner();
        regions.sort_by_key(|region| (region.meta.range.keyspace_id, region.region.id));
        let mut data_files = Vec::new();
        let mut updates = Vec::new();
        let mut results = FlushResults::new();
        for keyspace in
            regions.chunk_by(|a, b| a.meta.range.keyspace_id == b.meta.range.keyspace_id)
        {
            let mut writer =
                SegmentDataFileWriter::new(context.cluster_id, context.compression_type);
            for region in keyspace {
                let encoded = context.encode_region(region, &mut writer);
                let result = match encoded {
                    Ok(Some(update)) => {
                        updates.push(update);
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
            let (data, mut metadata) = writer.finish();
            if !metadata.region_blocks.is_empty() {
                metadata.id = context.pd.get_tso().await?.into_inner();
                data_files.push(EncodedDataFile {
                    keyspace_id: keyspace[0].meta.range.keyspace_id,
                    data,
                    metadata,
                });
            }
        }
        Ok(Self {
            data_files,
            updates,
            results,
            segment_id,
        })
    }

    /// Consumes uploaded data-file metadata and moves inline snapshots into
    /// the archive, leaving segment references in the states proposed
    /// afterward.
    fn render_segment(&mut self, context: &PublishContext) -> RaftEntrySegment {
        let mut segment = RaftEntrySegment::new();
        segment.segment_id = self.segment_id;
        segment.cluster_id = context.cluster_id;
        segment.store_id = context.store_id;
        segment.initial_snapshots = self.register_snapshots().into();
        for encoded in std::mem::take(&mut self.data_files) {
            let mut segment_data = RaftEntrySegmentData::new();
            segment_data.keyspace_id = encoded.keyspace_id;
            segment_data.data_files.push(encoded.metadata);
            segment.segment_data.push(segment_data);
        }
        segment
    }

    /// Proposes uploaded states and returns their results and batch
    /// acknowledgments.
    fn propose_updates(self, router: &RaftRouter) -> PendingPublication {
        let mut pending = Vec::with_capacity(self.updates.len());
        for update in self.updates {
            let (processed, receiver) = oneshot::channel();
            pending.push((update.region_id, receiver));
            router.send_casual_msg(
                update.region_id,
                CasualMessage::ProposeRaftGroupBackupState {
                    peer_id: update.peer_id,
                    update: update.state,
                    processed: Some(processed),
                },
            );
        }
        PendingPublication {
            results: self.results,
            acknowledgments: pending,
        }
    }

    /// Moves generated snapshots into archive order and replaces their states'
    /// inline payloads with references to those same ordinals.
    fn register_snapshots(&mut self) -> Vec<InitialSnapshot> {
        let segment_id = self.segment_id;
        self.updates
            .iter_mut()
            .filter(|update| update.generated_initial_snapshot)
            .enumerate()
            .map(|(ordinal, update)| {
                let inline = update.state.take_initial_snapshot();
                let mut reference = InitialSnapshot {
                    index: inline.index,
                    ..Default::default()
                };
                reference.set_in_segment(SegmentPosition {
                    id: segment_id,
                    index: ordinal as u64,
                    ..Default::default()
                });
                update.state.set_initial_snapshot(reference);
                inline
            })
            .collect()
    }
}

/// Publication results waiting for all dispatched Peer updates to become
/// visible.
struct PendingPublication {
    results: FlushResults,
    acknowledgments: Vec<(u64, oneshot::Receiver<()>)>,
}

impl PendingPublication {
    async fn wait(mut self) -> FlushResults {
        // All updates are already dispatched; awaiting receivers in order
        // leaves Peer processing concurrent.
        for (region_id, processed) in self.acknowledgments {
            if let Err(error) = processed.await {
                self.results.insert(
                    region_id,
                    Err(format!("publication update was dropped: {error}")),
                );
            }
        }
        self.results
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
    truncated_index: Option<u64>,
) -> Option<SnapshotReason> {
    let Some(state) = current else {
        return Some(SnapshotReason::Initial);
    };
    if state.epoch_version < target.region.get_region_epoch().version
        || !state.has_initial_snapshot()
    {
        return Some(SnapshotReason::StateReset);
    }
    if truncated_index.is_some_and(|index| state.exported_index < index) {
        return Some(SnapshotReason::LogGc);
    }
    (target.force_generate_initial_snapshot
        && state.get_initial_snapshot().index < target.meta.data_sequence)
        .then_some(SnapshotReason::ForcedRefresh)
}

#[derive(Clone)]
struct PublishContext {
    raft: rfengine::RfEngine,
    dfs: Arc<dyn Dfs>,
    pd: Arc<dyn PdClient>,
    cluster_id: u64,
    store_id: u64,
    compression_type: rfengine::CompressionType,
}

pub(crate) struct Runner {
    context: PublishContext,
    router: RaftRouter,
    shutdown: CancellationToken,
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
            context: PublishContext {
                raft,
                dfs,
                pd,
                cluster_id,
                store_id,
                compression_type,
            },
            router,
            shutdown: CancellationToken::new(),
        }
    }
}

impl Runnable for Runner {
    type Task = Task;

    fn run(&mut self, task: Task) {
        let Task {
            regions,
            cancellation,
            flushes,
        } = task;
        if cancellation.is_cancelled() || self.shutdown.is_cancelled() {
            return;
        }
        let context = self.context.clone();
        let router = self.router.clone();
        let shutdown = self.shutdown.clone();
        context
            .dfs
            .get_runtime()
            .handle()
            .clone()
            .spawn(async move {
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => {},
                    _ = async move {
                        let result = tokio::select! {
                            biased;
                            _ = cancellation.cancelled() => {
                                warn!("raft log export publication cancelled";
                                    "store_id" => context.store_id);
                                return;
                            },
                            result = context.encode_and_upload(regions) => result,
                        };
                        let pending = match result {
                            Ok(publication) => publication.propose_updates(&router),
                            Err(results) => PendingPublication {
                                results,
                                acknowledgments: Vec::new(),
                            },
                        };
                        // Release the Store slot on success or failure, independently
                        // of the dispatched Peers' remaining batch acknowledgments.
                        router.send_store(StoreMsg::RaftLogExportPublished);
                        let results = Arc::new(pending.wait().await);
                        for completion in flushes {
                            let _ = completion.send(results.clone());
                        }
                    } => {},
                }
            });
    }

    fn shutdown(&mut self) {
        self.shutdown.cancel();
        info!("raft log export worker stopped");
    }
}

impl Drop for Runner {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

impl PublishContext {
    /// Encodes one Region independently; the publication records errors here
    /// without aborting preparation of other Regions.
    fn encode_region(
        &self,
        target: &Target,
        writer: &mut SegmentDataFileWriter,
    ) -> Result<Option<RegionUpdate>> {
        // Select the epoch's baseline and initial/reset/forced snapshot.
        // Stale or covered targets can be skipped before reading entries.
        let Some(mut update) = self.prepare_region_state(target)? else {
            return Ok(None);
        };
        if update.state.exported_index >= target.target_index {
            return Ok(Some(update));
        }
        let entries = self.fetch_region_entries(target, &mut update)?;
        let mut dependencies = BTreeMap::new();
        for entry in &entries {
            record_dependencies(entry, &mut dependencies)?;
        }
        writer.append(target.region.id, entries)?;
        join_export_state(
            &mut update.state,
            RegionExportState {
                epoch_version: target.region.get_region_epoch().version,
                exported_index: target.target_index,
                dependency_objects: to_dependencies(dependencies).into(),
                ..Default::default()
            },
        );
        Ok(Some(update))
    }

    /// Rebuilds the initial snapshot when the selected log range is compacted.
    /// A second compaction error is returned if the frozen metadata still
    /// cannot provide a readable baseline.
    fn fetch_region_entries(
        &self,
        target: &Target,
        update: &mut RegionUpdate,
    ) -> Result<Vec<Entry>> {
        let mut regenerated_snapshot = false;
        loop {
            let mut entries = Vec::new();
            match self.raft.fetch_raft_entries_to(
                target.peer_id,
                update.state.exported_index + 1,
                target.target_index + 1,
                None,
                &mut entries,
                None,
            ) {
                Ok(_) => return Ok(entries),
                Err(rfengine::Error::EntriesCompacted) if !regenerated_snapshot => {
                    let initial = self.initial_snapshot_state(target, SnapshotReason::LogGc)?;
                    let previous = std::mem::replace(&mut update.state, initial);
                    join_export_state(&mut update.state, previous);
                    update.generated_initial_snapshot = true;
                    regenerated_snapshot = true;
                }
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// Selects a complete update for this target, skipping stale targets and
    /// covered ranges unless a fresh initial snapshot needs publication.
    fn prepare_region_state(&self, target: &Target) -> Result<Option<RegionUpdate>> {
        let epoch_version = target.region.get_region_epoch().version;
        let previous_state = load_export_state(&self.raft, target.peer_id);
        // A Region can change version after Store dispatch.
        if previous_state
            .as_ref()
            .is_some_and(|state| state.epoch_version > epoch_version)
        {
            return Ok(None);
        }
        let snapshot_reason = snapshot_creation_reason(
            previous_state.as_ref(),
            target,
            self.raft.get_truncated_index(target.peer_id),
        );
        let mut state = previous_state
            .filter(|state| state.epoch_version == epoch_version)
            .unwrap_or_else(|| RegionExportState {
                epoch_version,
                ..Default::default()
            });
        if let Some(reason) = snapshot_reason {
            let mut initial = self.initial_snapshot_state(target, reason)?;
            join_export_state(&mut initial, state);
            state = initial;
        }
        // Repeated Store hints or backup requests can target a range already
        // covered by a committed publication, including one committed after
        // this target was captured. Keep its baseline when no refresh is needed.
        if state.exported_index >= target.target_index && snapshot_reason.is_none() {
            return Ok(None);
        }
        Ok(Some(RegionUpdate {
            region_id: target.region.id,
            peer_id: target.peer_id,
            state,
            generated_initial_snapshot: snapshot_reason.is_some(),
        }))
    }

    /// Builds a preprocessed snapshot baseline and records its construction
    /// cause.
    fn initial_snapshot_state(
        &self,
        target: &Target,
        reason: SnapshotReason,
    ) -> Result<RegionExportState> {
        if !target.meta.initial_flushed()
            || target.meta.seq.max(target.meta.data_sequence) > target.target_index
        {
            return Err(crate::Error::ExportNotReady {
                region_id: target.region.id,
                peer_id: target.peer_id,
                message: "export initial snapshot is not initial-flushed and preprocessed"
                    .to_owned(),
            });
        }
        let snapshot = new_initial_snapshot(&target.region, &target.meta);
        NATIVE_BR_RAFT_LOG_EXPORT_INITIAL_SNAPSHOT_COUNTER
            .with_label_values(&[reason.as_str()])
            .inc();
        Ok(RegionExportState {
            epoch_version: target.region.get_region_epoch().version,
            exported_index: snapshot.index,
            initial_snapshot: Some(snapshot).into(),
            ..Default::default()
        })
    }

    /// Returns the frozen publication after upload, or per-Region failures for
    /// the caller to report to waiting flushes.
    async fn encode_and_upload(
        &self,
        mut regions: Vec<Target>,
    ) -> std::result::Result<Publication, FlushResults> {
        let mut publication = Publication::encode(self, &mut regions)
            .await
            .map_err(|error| {
                error!("failed to encode raft log publication"; "err" => ?error);
                let message = error.to_string();
                regions
                    .iter()
                    .map(|target| (target.region.id, Err(message.clone())))
                    .collect::<FlushResults>()
            })?;
        match self.publish_objects(&mut publication).await {
            Ok(()) => Ok(publication),
            Err(error) => {
                error!("failed to upload raft log publication"; "err" => ?error);
                let message = error.to_string();
                let mut results = publication.results;
                for update in publication.updates {
                    results.insert(update.region_id, Err(message.clone()));
                }
                Err(results)
            }
        }
    }

    /// Consumes prepared buffers in one upload attempt, preserving metadata
    /// until each data object has been uploaded.
    async fn publish_objects(&self, publication: &mut Publication) -> Result<()> {
        if publication.updates.is_empty() {
            return Ok(());
        }
        for encoded in &mut publication.data_files {
            self.publish_object(
                encoded.metadata.id,
                FileType::RaftLogSegmentData,
                std::mem::take(&mut encoded.data),
            )
            .await?;
        }

        let segment_data = encode_segment(publication.render_segment(self))?;
        self.publish_object(
            publication.segment_id,
            FileType::RaftLogSegment,
            segment_data,
        )
        .await?;
        Ok(())
    }

    async fn publish_object(&self, object_id: u64, file_type: FileType, data: Bytes) -> Result<()> {
        let key = self.dfs.file_key(object_id, file_type);
        let physical_size = data.len();
        self.dfs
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
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeSet, time::Duration};

    use kvengine::dfs::InMemFs;
    use test_pd_client::TestPdClient;

    use super::*;
    use crate::store::{
        PeerMsg, initial_region,
        raft_group_backup::{
            format::{decode_segment, tests::entry},
            testing::{history::History, worker::*},
        },
    };

    #[test]
    fn test_snapshot_reason_preserves_gc_boundary_and_refresh_noop() {
        let mut target = target(301, 501, 17, 30);
        target.meta.data_sequence = 10;
        let state = RegionExportState {
            epoch_version: target.region.get_region_epoch().version,
            exported_index: 10,
            initial_snapshot: Some(new_initial_snapshot(&target.region, &target.meta)).into(),
            ..Default::default()
        };
        target.meta.data_sequence = 30;
        // Ordinary flush progress keeps the baseline, including when GC has
        // reached exactly its exported index.
        let mut truncated_index = Some(10);
        assert_eq!(
            snapshot_creation_reason(Some(&state), &target, truncated_index),
            None
        );
        target.force_generate_initial_snapshot = true;
        assert_eq!(
            snapshot_creation_reason(Some(&state), &target, truncated_index),
            Some(SnapshotReason::ForcedRefresh)
        );
        // A log gap makes reconstruction necessary independently of refresh.
        truncated_index = Some(11);
        assert_eq!(
            snapshot_creation_reason(Some(&state), &target, truncated_index),
            Some(SnapshotReason::LogGc)
        );
        // An already covered snapshot makes even a forced request a no-op.
        truncated_index = Some(10);
        target.meta.data_sequence = 10;
        assert_eq!(
            snapshot_creation_reason(Some(&state), &target, truncated_index),
            None
        );
        // Covered indexes from an older epoch do not provide the new baseline.
        target.region.mut_region_epoch().version += 1;
        assert_eq!(
            snapshot_creation_reason(Some(&state), &target, truncated_index),
            Some(SnapshotReason::StateReset)
        );
    }

    #[test]
    fn test_flush_waits_for_peer_processing_after_releasing_store_slot() {
        let mut exporter = exporter();
        let target = target(301, 501, 17, 11);
        exporter.seed(&target, 10, &[entry(11, 7, b"committed")]);
        let cancellation = CancellationToken::new();
        let _publication_guard = cancellation.clone().drop_guard();
        let (completion, mut completed) = oneshot::channel();
        exporter.runner.run(Task {
            regions: vec![target],
            cancellation,
            flushes: vec![completion],
        });

        // Store scheduling can continue while the publication update is queued.
        assert!(matches!(
            exporter.store.recv_timeout(Duration::from_secs(3)).unwrap(),
            StoreMsg::RaftLogExportPublished
        ));
        let (_, message) = exporter.peers.try_recv().unwrap();
        let PeerMsg::CasualMessage(CasualMessage::ProposeRaftGroupBackupState {
            processed, ..
        }) = *message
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
        let mut targets = [(307, 503), (301, 501)]
            .iter()
            .map(|&(id, peer_id)| {
                let mut target = target(id, peer_id, 17, 30);
                target.meta.data_sequence = 30;
                target.meta.seq = 30;
                target
            })
            .collect::<Vec<_>>();
        let mut publication = dfs
            .get_runtime()
            .block_on(Publication::encode(&exporter.runner.context, &mut targets))
            .unwrap();
        dfs.get_runtime()
            .block_on(exporter.runner.context.publish_objects(&mut publication))
            .unwrap();
        let id = publication.segment_id;
        let segment = dfs
            .get_runtime()
            .block_on(super::super::super::format::read_segment(dfs.as_ref(), id))
            .unwrap()
            .0;
        assert_eq!(segment.initial_snapshots.len(), 2);
        assert!(segment.segment_data.is_empty());
        publication.propose_updates(&exporter.runner.router);
        for ordinal in 0..2 {
            let (id, message) = exporter.peers.recv_timeout(Duration::from_secs(3)).unwrap();
            let PeerMsg::CasualMessage(CasualMessage::ProposeRaftGroupBackupState {
                update, ..
            }) = *message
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
    pub fn target(region_id: u64, peer_id: u64, keyspace_id: u32, target_index: u64) -> Target {
        let region = initial_region(503, region_id, peer_id);
        let mut meta = ShardMeta::default();
        meta.id = region_id;
        meta.ver = region.get_region_epoch().version;
        meta.range.keyspace_id = keyspace_id;
        Target {
            region,
            peer_id,
            meta,
            target_index,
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
