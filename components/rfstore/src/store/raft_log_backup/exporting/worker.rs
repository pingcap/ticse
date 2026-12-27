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

use std::{collections::BTreeMap, fmt, sync::Arc, time::Duration};

use api_version::ApiV2;
use bytes::Bytes;
use futures::{channel::oneshot, future::join_all};
use kvengine::{
    ShardMeta,
    dfs::{Dfs, FileType, Options},
};
use kvproto::{
    metapb::Region,
    raft_cmdpb::RaftCmdRequest,
    raft_serverpb::{PeerState, RegionLocalState},
};
use pd_client::PdClient;
use protobuf::RepeatedField;
use raft_proto::eraftpb::Entry;
use raftstore::{RegionInfoAccessor, coprocessor::RegionInfoProvider};
use rfengine::{
    KV_ENGINE_META_DIFF_KEY, KV_ENGINE_META_KEY, KV_ENGINE_META_SNAP_DIFF_KEY,
    RAFT_TRUNCATED_STATE_KEY, raft_state_key, region_state_key,
};
use rfenginepb::{
    FileDependency, InitialSnapshot, RaftLogBackupRegionState, RaftLogBackupStateUpdate,
    RaftLogSegmentMeta, RaftLogSegmentRef, SnapshotPosition,
};
use tikv_util::{
    box_err,
    codec::bytes::encode_bytes_maybe_empty,
    error, info,
    store::{find_peer, new_peer},
    worker::{Runnable, RunnableWithTimer, Scheduler as WorkerScheduler},
};
use trace_event::types::TraceContext;

use super::{
    super::format::{SegmentMeta, SegmentWriter},
    FileDependencyKey, FlushResults, into_region_meta, is_export_enabled, new_initial_snapshot,
};
use crate::{
    RaftRouter, RaftStoreRouter, Result,
    store::{
        Callback, Config, RaftState, RaftTruncatedState, RegionIdVer,
        metrics::{
            NATIVE_BR_RAFT_LOG_EXPORT_INITIAL_SNAPSHOT_COUNTER,
            NATIVE_BR_RAFT_LOG_EXPORT_OBJECT_UPLOAD_BYTES,
        },
        peer::get_preprocess_cmd,
        peer_storage::decode_engine_meta,
        raft_log_backup::policy::BackupPolicy,
        rlog,
    },
};

/// One flush request with the peer identities and versions from snapshot reads.
pub(crate) struct Task {
    pub regions: Vec<(RegionIdVer, u64 /* peer_id */)>,
    pub force_generate_initial_snapshot: bool,
    pub completion: oneshot::Sender<FlushResults>,
}

impl fmt::Display for Task {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "flush raft log backup for {} regions",
            self.regions.len()
        )
    }
}

/// Submits backup requests directly to the Store's export worker.
#[derive(Clone)]
pub(crate) struct Scheduler(WorkerScheduler<Task>);

impl Scheduler {
    pub(crate) fn new(scheduler: WorkerScheduler<Task>) -> Self {
        Self(scheduler)
    }

    /// Returns per-Region errors if the worker cannot accept the batch.
    pub(crate) fn submit(&self, task: Task) {
        if let Err(err) = self.0.schedule(task) {
            let message = format!("raft log exporter could not accept flush: {err}");
            let Task {
                regions,
                completion,
                ..
            } = err.into_inner();
            let results = regions
                .into_iter()
                .map(|(region, _)| (region.id(), Err(message.clone())))
                .collect();
            let _ = completion.send(results);
        }
    }
}

struct EncodedSegment {
    data: Bytes,
    metadata: RaftLogSegmentRef,
}

/// Metadata collected while scanning the new Raft log tail.
#[derive(Default)]
struct TailMetadata {
    has_ingest: bool,
    last_use_indexes: BTreeMap<FileDependencyKey, u64>,
}

impl TailMetadata {
    fn from_entries(entries: &[Entry]) -> Result<Self> {
        let mut tail = Self::default();
        for entry in entries {
            tail.record_entry(entry)?;
        }
        Ok(tail)
    }

    fn record_entry(&mut self, entry: &Entry) -> Result<()> {
        // File references are PRE_PROCESS commands, which rfstore proposes and
        // preprocesses as plaintext. Ordinary encrypted entries need no parsing.
        let Some(command) = get_preprocess_cmd(entry) else {
            return Ok(());
        };
        let Some(custom) = rlog::get_custom_log(&command) else {
            return Ok(());
        };
        if rlog::is_engine_meta_log(custom.get_raw()) {
            let cs = custom.get_change_set()?;
            // Replay gets ingested SSTs from the snapshot. Even a rejected
            // ingest can trigger a refresh without repeating admission checks.
            if cs.has_ingest_files() {
                self.has_ingest = true;
                return Ok(());
            }
            // Replay keeps the uncompacted inputs and uses the separately
            // published initial snapshot as its base.
            if cs.has_compaction()
                || cs.has_major_compaction()
                || cs.has_columnar_compaction()
                || cs.has_update_vector_index()
                || cs.has_fts_update()
                || cs.has_update_schema_meta()
                || cs.has_destroy_range()
                || cs.has_truncate_ts()
                || cs.has_trim_over_bound()
                || cs.has_snapshot()
                || cs.has_restore_shard()
                || cs.has_parent()
                || cs.has_snapshot_diff()
            {
                return Ok(());
            }
        }
        for (file_type, id) in custom.referenced_files()? {
            self.record(file_type, id, entry.index);
        }
        Ok(())
    }

    fn record(&mut self, file_type: FileType, file_id: u64, index: u64) {
        self.last_use_indexes
            .entry((file_type as u32, file_id))
            .and_modify(|last_use| *last_use = (*last_use).max(index))
            .or_insert(index);
    }

    fn into_dependencies(
        mut self,
        previous: RepeatedField<FileDependency>,
    ) -> RepeatedField<FileDependency> {
        if self.last_use_indexes.is_empty() {
            return previous;
        }
        // New references always follow the previous archive boundary.
        for dep in &previous {
            self.last_use_indexes
                .entry((dep.file_type, dep.file_id))
                .or_insert(dep.index);
        }
        self.last_use_indexes
            .into_iter()
            .map(|((file_type, file_id), index)| FileDependency {
                file_type,
                file_id,
                index,
                ..Default::default()
            })
            .collect()
    }
}

/// A Region's complete publication state and the peer that can propose it.
struct RegionUpdate {
    previous_revision: u64,
    region: Region,
    peer_id: u64,
    state: RaftLogBackupRegionState,
}

/// The export metadata read from one peer view.
struct RegionExportMetadata {
    region: Region,
    meta: ShardMeta,
    raft_state: RaftState,
    truncated_index: u64,
}

/// The material needed to publish one Region.
struct PreparedRegion {
    previous_revision: u64,
    region: Region,
    keyspace_id: u32,
    entries: Vec<Entry>,
    state: RaftLogBackupRegionState,
    /// A snapshot generated for this publication needs an archive position.
    write_initial_snapshot: bool,
}

/// Encoded publication objects and the coverage they establish.
struct Publication {
    segments: Vec<EncodedSegment>,
    initial_snapshots: Vec<InitialSnapshot>,
    updates: Vec<RegionUpdate>,
    results: FlushResults,
    segment_meta_id: u64,
}

impl Publication {
    fn add_region(&mut self, mut update: RegionUpdate, write_initial_snapshot: bool) {
        if write_initial_snapshot {
            let snapshot = update.state.take_initial_snapshot();
            update
                .state
                .set_initial_snapshot(self.add_initial_snapshot(snapshot));
        }
        self.updates.push(update);
    }

    fn add_initial_snapshot(&mut self, snapshot: InitialSnapshot) -> InitialSnapshot {
        let mut reference = InitialSnapshot {
            index: snapshot.index,
            ..Default::default()
        };
        reference.set_in_segment(SnapshotPosition {
            segment_meta_id: self.segment_meta_id,
            index: self.initial_snapshots.len() as u64,
            ..Default::default()
        });
        self.initial_snapshots.push(snapshot);
        reference
    }

    /// Returns each new archive state once its progress command is applied.
    async fn apply_updates(mut self, router: &RaftRouter, store_id: u64) -> FlushResults {
        let mut pending = Vec::with_capacity(self.updates.len());
        for RegionUpdate {
            region,
            peer_id,
            state,
            previous_revision,
        } in self.updates
        {
            let mut builder = rlog::CustomBuilder::new();
            builder.set_raft_log_backup_state_update(&RaftLogBackupStateUpdate {
                previous_revision,
                state: Some(state.clone()).into(),
                ..Default::default()
            });
            let mut request = RaftCmdRequest::default();
            let header = request.mut_header();
            header.set_region_id(region.id);
            header.set_region_epoch(region.get_region_epoch().clone());
            header.set_peer(new_peer(store_id, peer_id));
            request.set_custom_request(builder.build());

            let (callback, applied) = oneshot::channel();
            router.send_command(
                request,
                TraceContext::default(),
                Callback::write(Box::new(move |response| {
                    let _ = callback.send(response.response);
                })),
            );
            pending.push(async move {
                let region_id = region.id;
                // A lost quorum can leave a proposal pending indefinitely.
                let result = match tokio::time::timeout(Duration::from_secs(30), applied).await {
                    Ok(Ok(response)) if response.get_header().has_error() => {
                        Err(format!("{:?}", response.get_header().get_error()))
                    }
                    Ok(Ok(_)) => Ok(into_region_meta(state, region)),
                    Ok(Err(_)) => Err("raft log publication proposal was dropped".to_owned()),
                    Err(_) => Err("timed out waiting for raft log publication to apply".to_owned()),
                };
                (region_id, result)
            });
        }
        self.results.extend(join_all(pending).await);
        self.results
    }
}

pub(crate) struct Runner {
    raft: rfengine::RfEngine,
    dfs: Arc<dyn Dfs>,
    pd: Arc<dyn PdClient>,
    cluster_id: u64,
    store_id: u64,
    compression_type: rfengine::CompressionType,
    pending_size_limit: u64,
    region_size_limit: usize,
    backup_policy: BackupPolicy,
    region_info: RegionInfoAccessor,
    router: RaftRouter,
}

impl Runner {
    pub(crate) fn new(
        raft: rfengine::RfEngine,
        dfs: Arc<dyn Dfs>,
        pd: Arc<dyn PdClient>,
        store_id: u64,
        config: &Config,
        router: RaftRouter,
        backup_policy: BackupPolicy,
        region_info: RegionInfoAccessor,
    ) -> Result<Self> {
        Ok(Self {
            raft,
            dfs,
            cluster_id: pd.get_cluster_id()?,
            pd,
            store_id,
            compression_type: config.raft_log_export_compression_type,
            pending_size_limit: config.raft_log_export_pending_size_limit.0,
            region_size_limit: config.raft_log_export_region_size_limit.0 as usize,
            backup_policy,
            region_info,
            router,
        })
    }
}

impl Runnable for Runner {
    type Task = Task;

    fn run(
        &mut self,
        Task {
            mut regions,
            force_generate_initial_snapshot,
            completion,
        }: Task,
    ) {
        // Avoid uploading for leaders that stepped down while the batch waited.
        // Role notifications are asynchronous, so this is only a fast rejection.
        regions.retain(|(region, _)| {
            self.region_info
                .find_region_by_id(region.id())
                .is_some_and(|info| info.is_leader())
        });
        if regions.is_empty() {
            let _ = completion.send(FlushResults::new());
            return;
        }
        let results = self
            .dfs
            .get_runtime()
            .block_on(self.publish(regions, force_generate_initial_snapshot));
        let _ = completion.send(results);
    }
}

impl RunnableWithTimer for Runner {
    fn get_interval(&self) -> Duration {
        Duration::from_secs(5)
    }

    fn on_timeout(&mut self) {
        let mut regions = Vec::new();
        let mut pending_size = 0_u64;
        for keyspace_id in self.backup_policy.enabled_keyspaces() {
            let (start, end) = ApiV2::get_keyspace_range_by_id(keyspace_id);
            let start = encode_bytes_maybe_empty(&start);
            let end = encode_bytes_maybe_empty(&end);
            let infos = self
                .region_info
                .get_regions_in_range_opt(&start, &end, true, false, 0);
            // The accessor's asynchronous role updates are sufficient for the
            // estimate. Count only local leaders so followers don't inflate it.
            for info in infos.into_iter().filter(|info| info.is_leader()) {
                let Some(peer) = find_peer(&info.region, self.store_id) else {
                    continue;
                };
                let region = RegionIdVer::from_region(&info.region);
                let size = self.pending_export_size(region, peer.id, keyspace_id);
                if size == 0 {
                    continue;
                }
                pending_size = pending_size.saturating_add(size);
                regions.push((region, peer.id));
            }
        }
        if pending_size > self.pending_size_limit {
            info!(
                "publishing raft logs above the pending size limit";
                "regions" => regions.len(),
                "estimated_bytes" => pending_size,
                "limit_bytes" => self.pending_size_limit,
            );
            let _ = self
                .dfs
                .get_runtime()
                .block_on(self.publish(regions, false));
        }
    }
}

impl Runner {
    fn pending_export_size(&self, region: RegionIdVer, peer_id: u64, keyspace_id: u32) -> u64 {
        let stats = self.raft.get_peer_stats(peer_id);
        if stats.num_logs == 0 {
            return 0;
        }
        let Ok(RegionExportMetadata {
            meta,
            raft_state,
            truncated_index,
            ..
        }) = self.read_region_metadata(region, peer_id)
        else {
            return 0;
        };
        if meta.range.keyspace_id != keyspace_id {
            return 0;
        }
        // With no published initial snapshot, coverage starts at data_sequence.
        let exported_index = meta
            .raft_log_backup_region_state
            .as_ref()
            .filter(|state| state.epoch_version == meta.ver)
            .map_or(meta.data_sequence, |state| state.exported_index);
        let pending = raft_state
            .last_preprocessed_index
            .saturating_sub(exported_index.max(truncated_index));
        // Use the same in-memory sample as log GC to estimate offloaded entries.
        let entry_size = stats.size.div_ceil(stats.num_logs) as u64;
        pending.saturating_mul(entry_size)
    }

    async fn build_publication(
        &self,
        regions: &[(RegionIdVer, u64)],
        force_generate_initial_snapshot: bool,
    ) -> Result<Publication> {
        let mut updates = Vec::new();
        let mut results = FlushResults::new();
        let mut writers = BTreeMap::new();
        for &(requested, peer_id) in regions {
            let prepared = match self.prepare_region(
                requested,
                peer_id,
                force_generate_initial_snapshot,
            ) {
                Ok(prepared) => prepared,
                Err(error) => {
                    error!("failed to prepare raft log publication"; "region_id" => requested.id(), "err" => ?error);
                    results.insert(requested.id(), Err(error.to_string()));
                    continue;
                }
            };
            let PreparedRegion {
                previous_revision,
                region,
                keyspace_id,
                entries,
                state,
                write_initial_snapshot,
            } = prepared;
            if !entries.is_empty() {
                let writer = writers
                    .entry(keyspace_id)
                    .or_insert_with(|| SegmentWriter::new(self.compression_type));
                if let Err(error) = writer.append(region.id, entries) {
                    error!("failed to prepare raft log publication"; "region_id" => requested.id(), "err" => ?error);
                    results.insert(requested.id(), Err(error.to_string()));
                    continue;
                }
            } else if !write_initial_snapshot {
                results.insert(region.id, Ok(into_region_meta(state, region)));
                continue;
            }
            updates.push((
                RegionUpdate {
                    previous_revision,
                    region,
                    peer_id,
                    state,
                },
                write_initial_snapshot,
            ));
        }
        // Allocate after all captures so this meta ID follows every reused snapshot's
        // meta ID.
        let mut publication = Publication {
            segment_meta_id: self.pd.get_tso().await?.into_inner(),
            segments: Vec::new(),
            initial_snapshots: Vec::new(),
            updates: Vec::with_capacity(updates.len()),
            results,
        };
        for (update, write_initial_snapshot) in updates {
            publication.add_region(update, write_initial_snapshot);
        }
        for (keyspace_id, writer) in writers {
            let (data, mut metadata) = writer.finish(keyspace_id);
            if metadata.block_refs.is_empty() {
                continue;
            }
            metadata.segment_id = self.pd.get_tso().await?.into_inner();
            publication.segments.push(EncodedSegment { data, metadata });
        }
        Ok(publication)
    }

    /// Reads a consistent peer view for export and backlog estimation, then
    /// checks backup policy against the captured shard range.
    fn read_region_metadata(
        &self,
        requested: RegionIdVer,
        peer_id: u64,
    ) -> Result<RegionExportMetadata> {
        let not_ready = || crate::Error::ExportNotReady {
            region_id: requested.id(),
            peer_id,
            message: "export metadata is unavailable for the requested Region version".to_owned(),
        };
        let raft_key = raft_state_key(requested.ver());
        let region_key = region_state_key(requested.ver());
        let (mut raft_bytes, mut region_bytes, mut truncated_bytes) = (None, None, None);
        let (mut base, mut diffs, mut snap_diff) = (None, None, None);
        self.raft.iterate_peer_states(peer_id, false, |key, value| {
            if value.is_empty() {
                return true;
            }
            let slot = match key.as_ref() {
                KV_ENGINE_META_KEY => &mut base,
                KV_ENGINE_META_DIFF_KEY => &mut diffs,
                KV_ENGINE_META_SNAP_DIFF_KEY => &mut snap_diff,
                RAFT_TRUNCATED_STATE_KEY => &mut truncated_bytes,
                key if key == raft_key.as_ref() => &mut raft_bytes,
                key if key == region_key.as_ref() => &mut region_bytes,
                _ => return true,
            };
            *slot = Some(value.clone());
            true
        });
        let meta = decode_engine_meta(
            self.store_id,
            &base.ok_or_else(not_ready)?,
            diffs.as_deref(),
            snap_diff.as_deref(),
        );
        let mut region_state: RegionLocalState =
            protobuf::parse_from_bytes(&region_bytes.ok_or_else(not_ready)?)?;
        if RegionIdVer::new(meta.id, meta.ver) != requested
            || region_state.get_state() == PeerState::Tombstone
        {
            return Err(not_ready());
        }
        if !is_export_enabled(&meta.range, &self.backup_policy) {
            return Err(crate::Error::ExportNotReady {
                region_id: requested.id(),
                peer_id,
                message: "raft log backup is disabled for the shard range".to_owned(),
            });
        }
        let mut raft_state = RaftState::default();
        raft_state.unmarshal(&raft_bytes.ok_or_else(not_ready)?);
        let mut truncated_state = RaftTruncatedState::default();
        if let Some(bytes) = truncated_bytes {
            truncated_state.unmarshal(&bytes);
        }
        Ok(RegionExportMetadata {
            region: region_state.take_region(),
            meta,
            raft_state,
            truncated_index: truncated_state.get_index(),
        })
    }

    /// Returns the complete tail or drops the partial read before snapshot
    /// fallback.
    fn fetch_tail(&self, peer_id: u64, after: u64, end: u64) -> Result<Option<Vec<Entry>>> {
        let mut entries = Vec::new();
        let count = self.raft.fetch_raft_entries_to(
            peer_id,
            after + 1,
            end + 1,
            Some(self.region_size_limit),
            &mut entries,
            None,
        )?;
        Ok((count as u64 == end - after).then_some(entries))
    }

    /// Reads one Region's missing logs and builds an initial snapshot when
    /// needed.
    fn prepare_region(
        &self,
        requested: RegionIdVer,
        peer_id: u64,
        force_generate_initial_snapshot: bool,
    ) -> Result<PreparedRegion> {
        let RegionExportMetadata {
            region,
            mut meta,
            raft_state,
            truncated_index,
        } = self.read_region_metadata(requested, peer_id)?;
        let preprocessed_index = raft_state.last_preprocessed_index;
        let previous = meta.raft_log_backup_region_state.take();
        let mut snapshot_reason = match previous.as_deref() {
            None if meta.raft_log_backup_revision == 0 => Some("initial"),
            None => Some("state_reset"),
            Some(state) if state.epoch_version != meta.ver => Some("state_reset"),
            // A Raft snapshot can carry publication progress ahead of this peer's
            // preprocessed index. Reuse that coverage until the peer catches up.
            Some(state)
                if state.exported_index > preprocessed_index
                    || state.get_initial_snapshot().index >= meta.data_sequence =>
            {
                None
            }
            Some(state) if state.replay_index() < truncated_index => Some("log_gc"),
            Some(_) => force_generate_initial_snapshot.then_some("forced_refresh"),
        };
        let too_large = || crate::Error::ExportNotReady {
            region_id: region.id,
            peer_id,
            message: format!(
                "Raft log tail exceeds the {} byte Region export limit",
                self.region_size_limit
            ),
        };
        let mut entries = Vec::new();
        let mut tail = TailMetadata::default();
        if let Some(state) = previous
            .as_deref()
            .filter(|state| snapshot_reason.is_none() && state.exported_index < preprocessed_index)
        {
            // Include the certified no-op suffix when new writes follow it.
            match self.fetch_tail(peer_id, state.replay_index(), preprocessed_index)? {
                Some(logs) => entries = logs,
                None if meta.data_sequence > state.replay_index() => {
                    snapshot_reason = Some("size_limit")
                }
                None => return Err(too_large()),
            }
            tail = TailMetadata::from_entries(&entries)?;
            if tail.has_ingest {
                // Ingest can change the SST layout without advancing data_sequence.
                snapshot_reason = Some("ingest");
            }
        }
        let mut state = if let (Some(state), None) = (previous, snapshot_reason) {
            Arc::unwrap_or_clone(state)
        } else {
            if !meta.initial_flushed() || meta.seq.max(meta.data_sequence) > preprocessed_index {
                return Err(crate::Error::ExportNotReady {
                    region_id: region.id,
                    peer_id,
                    message: "export initial snapshot is not initial-flushed and preprocessed"
                        .to_owned(),
                });
            }
            // A new snapshot needs its complete tail. The incremental read can
            // be reused only when it starts at exactly the same boundary.
            if entries
                .first()
                .is_none_or(|e| e.index != meta.data_sequence + 1)
            {
                drop(entries);
                entries = self
                    .fetch_tail(peer_id, meta.data_sequence, preprocessed_index)?
                    .ok_or_else(too_large)?;
                tail = TailMetadata::from_entries(&entries)?;
            }
            RaftLogBackupRegionState {
                epoch_version: meta.ver,
                ..Default::default()
            }
        };
        if snapshot_reason.is_some() || !entries.is_empty() {
            if let Some(reason) = snapshot_reason {
                state.set_initial_snapshot(new_initial_snapshot(&region, &meta));
                NATIVE_BR_RAFT_LOG_EXPORT_INITIAL_SNAPSHOT_COUNTER
                    .with_label_values(&[reason])
                    .inc();
            }
            state.dependency_objects = tail.into_dependencies(state.take_dependency_objects());
            state.exported_index = preprocessed_index;
            state.nop_after_index = preprocessed_index;
        }
        Ok(PreparedRegion {
            previous_revision: meta.raft_log_backup_revision,
            region,
            keyspace_id: meta.range.keyspace_id,
            entries,
            state,
            write_initial_snapshot: snapshot_reason.is_some(),
        })
    }

    async fn publish(
        &self,
        mut regions: Vec<(RegionIdVer, u64)>,
        force_generate_initial_snapshot: bool,
    ) -> FlushResults {
        regions.sort_unstable_by_key(|(region, _)| (region.id(), region.ver()));
        regions.dedup_by_key(|(region, _)| *region);
        let mut publication = match self
            .build_publication(&regions, force_generate_initial_snapshot)
            .await
        {
            Ok(publication) => publication,
            Err(error) => {
                error!("failed to encode raft log publication"; "err" => ?error);
                let message = error.to_string();
                return regions
                    .iter()
                    .map(|(region, _)| (region.id(), Err(message.clone())))
                    .collect();
            }
        };
        if let Err(error) = self.publish_objects(&mut publication).await {
            error!("failed to upload raft log publication"; "err" => ?error);
            let message = error.to_string();
            let mut results = publication.results;
            results.extend(
                publication
                    .updates
                    .into_iter()
                    .map(|update| (update.region.id, Err(message.clone()))),
            );
            return results;
        }
        publication.apply_updates(&self.router, self.store_id).await
    }

    /// Publishes the data objects before the metadata that refers to them.
    async fn publish_objects(&self, publication: &mut Publication) -> Result<()> {
        if publication.updates.is_empty() {
            return Ok(());
        }
        let mut segment_refs = Vec::with_capacity(publication.segments.len());
        for EncodedSegment { data, metadata } in publication.segments.drain(..) {
            self.publish_object(metadata.segment_id, FileType::RaftLogSegment, data)
                .await?;
            segment_refs.push(metadata);
        }

        let segment_meta = SegmentMeta::encode(RaftLogSegmentMeta {
            cluster_id: self.cluster_id,
            store_id: self.store_id,
            initial_snapshots: std::mem::take(&mut publication.initial_snapshots).into(),
            segment_refs: segment_refs.into(),
            ..Default::default()
        })?;
        self.publish_object(
            publication.segment_meta_id,
            FileType::RaftLogSegmentMeta,
            segment_meta,
        )
        .await
    }

    async fn publish_object(&self, object_id: u64, file_type: FileType, data: Bytes) -> Result<()> {
        let physical_size = data.len();
        self.dfs
            .create(object_id, data, Options::default().with_type(file_type))
            .await
            .map_err(|err| -> crate::Error { box_err!(err) })?;
        // Publication writes only complete segment metadata and data objects.
        let kind = match file_type {
            FileType::RaftLogSegmentMeta => "metadata",
            FileType::RaftLogSegment => "data",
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
    use std::collections::BTreeSet;

    use kvengine::dfs::InMemFs;
    use protobuf::Message;
    use raftstore::RegionInfo;
    use test_pd_client::TestPdClient;
    use tikv_util::{config::ReadableSize, worker::Worker};

    use super::*;
    use crate::store::{
        initial_region,
        raft_log_backup::{
            format::tests::entry,
            policy::keyspace_config_for_test,
            testing::{history::History, worker::*},
        },
    };

    #[test]
    fn test_snapshot_only_publication_uses_distinct_ordinals() {
        let a = region_in_keyspace(307, 503, 17);
        let b = region_in_keyspace(301, 501, 17);
        let exporter = exporter(vec![leader(&a), leader(&b)]);
        let dfs = &exporter.dfs;
        // Different Regions share the same Raft index and have distinct segment
        // ordinals.
        let a = exporter.seed(&a, 30, 30, None, &[]);
        let b = exporter.seed(&b, 30, 30, None, &[]);
        let updates = exporter.flush(vec![a, b, a], 2, false);
        let segment = dfs
            .get_runtime()
            .block_on(SegmentMeta::read(dfs.as_ref(), SEGMENT_META_ID))
            .unwrap();
        assert_eq!(segment.metadata.initial_snapshots.len(), 2);
        assert!(segment.metadata.segment_refs.is_empty());
        for (ordinal, (id, _, update)) in updates.into_iter().enumerate() {
            let update = update.get_state();
            assert_eq!(
                update.get_initial_snapshot().get_in_segment().index,
                ordinal as u64
            );
            assert_eq!(update.get_initial_snapshot().index, 30);
            let inline = segment
                .resolve_snapshot(update.get_initial_snapshot())
                .unwrap();
            assert_eq!(
                crate::store::peer_storage::decode_snap_region(inline.get_snapshot_data())
                    .unwrap()
                    .id,
                id
            );
        }
    }

    #[rstest::rstest]
    #[case::accepted(true, (11, 12))]
    #[case::rejected(false, (10, 10))]
    fn test_ingest_refreshes_snapshot_at_same_data_sequence_and_republishes_tail(
        #[case] accepted: bool,
        #[case] coverage: (u64, u64),
    ) {
        use crate::store::peer_storage::{decode_snap_data, load_engine_meta, write_engine_meta};

        let region = region_in_keyspace(301, 501, 17);
        let exporter = exporter(vec![leader(&region)]);
        let mut ingest = kvengine::new_change_set(region.id, region.get_region_epoch().version);
        ingest.sequence = 13;
        if !accepted {
            // A stale ingest stays in the log even when preprocessing rejects it.
            ingest.shard_ver -= 1;
        }
        ingest
            .mut_ingest_files()
            .mut_table_creates()
            .push(kvenginepb::TableCreate {
                id: 42,
                level: kvengine::WRITE_CF_BOTTOM_LEVEL,
                ..Default::default()
            });
        let (_, entries) = History::new(&region, 11, 7)
            .put(b"key", b"value", 1..2)
            .empty(1)
            .change_set(&ingest)
            .into_entries();
        // Only an accepted ingest changes the captured SST layout.
        let target = exporter.seed(&region, 10, 13, Some(coverage), &entries);
        if accepted {
            let peer = &region.peers[0];
            let mut meta = load_engine_meta(&exporter.raft, peer.store_id, peer.id).unwrap();
            meta.apply_change_set(&ingest);
            let mut wb = rfengine::WriteBatch::new();
            write_engine_meta(&mut wb, peer.id, &meta);
            exporter.raft.write(wb).unwrap();
        }

        // Both snapshots need the unflushed put, even if already archived.
        let updates = exporter.flush(vec![target], 1, false);
        let update = &updates[0].2;
        assert_eq!(update.previous_revision, coverage.1);
        assert_eq!(update.get_state().exported_index, 13);
        let snapshot = update.get_state().get_initial_snapshot();
        assert_eq!(snapshot.index, 10);
        let id = snapshot.get_in_segment().segment_meta_id;
        let segment = exporter
            .dfs
            .get_runtime()
            .block_on(SegmentMeta::read(exporter.dfs.as_ref(), id))
            .unwrap();
        let inline = segment.resolve_snapshot(snapshot).unwrap();
        let (_, cs) = decode_snap_data(inline.get_snapshot_data()).unwrap();
        let tables = cs.get_snapshot().get_table_creates();
        if accepted {
            assert_eq!(cs.sequence, ingest.sequence);
            assert_eq!(tables[0].id, 42);
        } else {
            assert_eq!(cs.sequence, 10);
            assert!(tables.is_empty());
        }
        assert_eq!(
            read_archive(exporter.dfs.as_ref(), id)[&(17, region.id)],
            entries
        );
    }

    #[test]
    fn test_refresh_republishes_already_exported_tail_from_local_raft_log() {
        let region = region_in_keyspace(301, 501, 17);
        let exporter = exporter(vec![leader(&region)]);
        let history: Vec<_> = (21..=40).map(|i| entry(i, 7, b"write")).collect();
        let target = exporter.seed(&region, 10, 40, Some((30, 30)), &history);

        // The durable snapshot advances into the previously archived interval.
        exporter.advance_data_sequence(&region, 20);

        let updates = exporter.flush(vec![target], 1, true);
        let update = &updates[0].2;
        assert_eq!(update.previous_revision, 30);
        let snapshot = update.get_state().get_initial_snapshot();
        assert_eq!(snapshot.index, 20);
        let archive = read_archive(
            exporter.dfs.as_ref(),
            snapshot.get_in_segment().segment_meta_id,
        );
        assert_eq!(archive[&(17, region.id)], history);
    }

    #[rstest::rstest]
    #[case::incremental(Some((10, 10)), false)]
    #[case::initial(None, false)]
    #[case::forced_refresh(Some((10, 10)), true)]
    #[case::ingest(Some((12, 12)), false)]
    fn test_oversized_export_retries_until_a_new_snapshot_covers_enough_logs(
        #[case] coverage: Option<(u64, u64)>,
        #[case] force: bool,
    ) {
        use futures::StreamExt;

        let region = region_in_keyspace(301, 501, 17);
        // A one-byte limit still permits the last whole entry.
        let exporter = exporter_with_config(
            vec![leader(&region)],
            Config {
                raft_log_export_region_size_limit: ReadableSize(1),
                ..Config::default()
            },
        );
        // With coverage through 12 the incremental read fits, but the stale
        // ingest at 13 requires a fresh snapshot with a longer tail.
        let mut stale = kvengine::new_change_set(region.id, region.get_region_epoch().version - 1);
        stale.mut_ingest_files();
        let (_, history) = History::new(&region, 11, 7)
            .put(b"a", b"first", 1..2)
            .put(b"b", b"second", 3..4)
            .change_set(&stale)
            .into_entries();
        let target = exporter.seed(&region, 10, 13, coverage, &history);

        // Even a snapshot at 11 leaves two entries, so the Region must retry.
        exporter.advance_data_sequence(&region, 11);
        let (completion, completed) = oneshot::channel();
        exporter.scheduler.submit(Task {
            regions: vec![target],
            force_generate_initial_snapshot: force,
            completion,
        });
        exporter.dfs.get_runtime().block_on(async {
            let results = tokio::time::timeout(Duration::from_secs(3), completed)
                .await
                .unwrap()
                .unwrap();
            assert!(
                results[&region.id]
                    .as_ref()
                    .unwrap_err()
                    .contains("export limit")
            );
            for file_type in [FileType::RaftLogSegmentMeta, FileType::RaftLogSegment] {
                assert!(exporter.dfs.enumerate(file_type).next().await.is_none());
            }
        });

        // After flush, the new baseline and the last entry cover the entire read.
        exporter.advance_data_sequence(&region, 12);
        let updates = exporter.flush(vec![target], 1, force);
        let update = &updates[0].2;
        assert_eq!(
            update.previous_revision,
            coverage.map_or(0, |(_, index)| index)
        );
        let state = update.get_state();
        assert_eq!(state.exported_index, 13);
        let snapshot = state.get_initial_snapshot();
        assert_eq!(snapshot.index, 12);
        let archive = read_archive(
            exporter.dfs.as_ref(),
            snapshot.get_in_segment().segment_meta_id,
        );
        assert_eq!(archive[&(17, region.id)], history[2..]);
    }

    #[test]
    fn test_publication_exports_committed_histories_across_keyspaces() {
        use FileType::{Sst, TxnChunk};

        let a = region_in_keyspace(301, 501, 17);
        let b = region_in_keyspace(307, 503, 17);
        let c = region_in_keyspace(311, 509, 29);
        let caught_up = region_in_keyspace(317, 523, 17);
        let exporter = exporter(vec![leader(&a), leader(&b), leader(&c), leader(&caught_up)]);
        let dfs = exporter.dfs.clone();
        let segment_meta_id = SEGMENT_META_ID;

        let mut compaction = kvengine::new_change_set(301, 19);
        compaction
            .mut_compaction()
            .mut_table_creates()
            .push(kvenginepb::TableCreate {
                id: 883,
                ..Default::default()
            });
        // Retain flush and txn files while omitting compaction outputs.
        let (_, mut committed) = History::new(&a, 11, 7)
            .txn_file(&kvenginepb::TxnFileRef {
                chunk_ids: vec![839, 853],
                ..Default::default()
            })
            .change_set(&flush(877))
            .txn_file(&kvenginepb::TxnFileRef {
                chunk_ids: vec![839],
                ..Default::default()
            })
            .change_set(&compaction)
            .into_entries();
        committed.push(entry(15, 11, b"last committed"));
        let history = [
            vec![entry(10, 3, b"already exported")],
            committed.clone(),
            vec![entry(16, 13, b"uncommitted tail")],
        ]
        .concat();
        let b_entries = vec![entry(21, 17, b""), entry(22, 19, b"b-new")];
        let c_entries = vec![entry(31, 21, b"c-old"), entry(32, 23, b"c-new")];
        let a = exporter.seed(&a, 10, 15, Some((10, 10)), &history);
        // New writes cause the previous no-op suffix to be archived as part of
        // the contiguous range.
        let b = exporter.seed(&b, 20, 22, Some((20, 21)), &b_entries);
        let c = exporter.seed(&c, 30, 32, Some((30, 30)), &c_entries);
        let caught_up = exporter.seed(&caught_up, 50, 50, Some((50, 50)), &[]);

        let updates = exporter.publish(vec![c, caught_up, a, b], 3);
        let references = BTreeSet::from([
            FileReference::new(Sst, 877, 12),
            FileReference::new(TxnChunk, 839, 13),
            FileReference::new(TxnChunk, 853, 11),
        ]);
        assert_eq!(
            updates,
            BTreeSet::from([
                ExportUpdate {
                    region_id: 301,
                    peer_id: 501,
                    exported_index: 15,
                    references,
                },
                ExportUpdate {
                    region_id: 307,
                    peer_id: 503,
                    exported_index: 22,
                    references: BTreeSet::new(),
                },
                ExportUpdate {
                    region_id: 311,
                    peer_id: 509,
                    exported_index: 32,
                    references: BTreeSet::new(),
                },
            ])
        );

        // Exporting an existing inline initial snapshot's tail does not archive that
        // snapshot again.
        let metadata = dfs.get_runtime().block_on(read_object(
            dfs.as_ref(),
            segment_meta_id,
            FileType::RaftLogSegmentMeta,
        ));
        let metadata = SegmentMeta::decode(segment_meta_id, &metadata)
            .unwrap()
            .metadata;
        assert_eq!((metadata.cluster_id, metadata.store_id), (907, 503));
        assert!(metadata.initial_snapshots.is_empty());

        // Read actual objects after the producer and its source WAL are gone.
        drop(exporter);
        assert_eq!(
            read_archive(dfs.as_ref(), segment_meta_id),
            BTreeMap::from([
                ((17, 301), committed),
                ((17, 307), b_entries),
                ((29, 311), c_entries),
            ])
        );
    }

    #[test]
    fn test_flush_checks_leadership_and_policy_before_reusing_coverage() {
        let active = region_in_keyspace(301, 501, 17);
        let follower = region_in_keyspace(307, 503, 29);
        let disabled = region_in_keyspace(311, 509, 31);
        let exporter = exporter(vec![
            leader(&active),
            RegionInfo::new(follower.clone(), raft::StateRole::Follower, 0),
            leader(&disabled),
        ]);
        // All three have reusable coverage, so no proposal will recheck the role.
        let regions = [&active, &follower, &disabled]
            .map(|region| exporter.seed(region, 30, 30, Some((30, 30)), &[]));
        let (completion, completed) = oneshot::channel();
        exporter.scheduler.submit(Task {
            regions: regions.into(),
            force_generate_initial_snapshot: false,
            completion,
        });
        let results = exporter.dfs.get_runtime().block_on(completed).unwrap();
        let coverage = results[&active.id].as_ref().unwrap().get_state();
        assert_eq!(coverage.exported_index, 30);
        assert!(!results.contains_key(&follower.id));
        let error = results[&disabled.id].as_ref().unwrap_err();
        assert!(error.contains("disabled"), "{}", error);
    }

    #[test]
    fn test_idle_noop_suffix_reuses_coverage_without_uploading() {
        use futures::StreamExt;

        let region = region_in_keyspace(301, 501, 17);
        let exporter = exporter(vec![leader(&region)]);
        let target = exporter.seed(&region, 100, 101, Some((100, 101)), &[entry(101, 1, b"")]);
        exporter.dfs.get_runtime().block_on(async {
            for _ in 0..2 {
                let (completion, completed) = oneshot::channel();
                exporter.scheduler.submit(Task {
                    regions: vec![target],
                    force_generate_initial_snapshot: false,
                    completion,
                });
                // No test peer acknowledges proposals, so an idle capture
                // must return its already committed coverage directly.
                let results = tokio::time::timeout(Duration::from_secs(3), completed)
                    .await
                    .unwrap()
                    .unwrap();
                let state = results[&region.id].as_ref().unwrap().get_state();
                assert_eq!(state.exported_index, 101);
                assert_eq!(state.replay_index(), 100);
            }
            for file_type in [FileType::RaftLogSegmentMeta, FileType::RaftLogSegment] {
                assert!(exporter.dfs.enumerate(file_type).next().await.is_none());
            }
        });
    }

    #[test]
    fn test_flush_property_advances_txn_chunk_last_use_index() {
        let region = region_in_keyspace(301, 501, 17);
        let lock = txn_file_lock_ref(10, vec![839]);
        let history = History::new(&region, 11, 7).txn_file(&lock);
        let mut flush = flush(877);
        flush
            .mut_flush()
            .set_properties(txn_file_lock_properties(vec![
                lock,
                txn_file_lock_ref(20, vec![853]),
            ]));
        let (_, entries) = history.change_set(&flush).into_entries();

        let previous = [821, 839]
            .iter()
            .map(|&file_id| FileDependency {
                file_type: FileType::TxnChunk as u32,
                file_id,
                index: 10,
                ..Default::default()
            })
            .collect();
        assert_eq!(
            TailMetadata::from_entries(&entries)
                .unwrap()
                .into_dependencies(previous)
                .iter()
                .map(|dep| ((dep.file_type, dep.file_id), dep.index))
                .collect::<BTreeMap<_, _>>(),
            BTreeMap::from([
                ((FileType::Sst as u32, 877), 12),
                ((FileType::TxnChunk as u32, 821), 10),
                ((FileType::TxnChunk as u32, 839), 12),
                ((FileType::TxnChunk as u32, 853), 12),
            ]),
        );
    }

    #[test]
    fn test_initial_flush_lock_property_is_a_dependency() {
        let region = region_in_keyspace(301, 501, 17);
        let mut initial_flush =
            kvengine::new_change_set(region.id, region.get_region_epoch().version);
        initial_flush
            .mut_initial_flush()
            .set_properties(txn_file_lock_properties(vec![txn_file_lock_ref(
                20,
                vec![853],
            )]));
        let (_, entries) = History::new(&region, 11, 7)
            .change_set(&initial_flush)
            .into_entries();

        assert_eq!(
            TailMetadata::from_entries(&entries)
                .unwrap()
                .last_use_indexes,
            BTreeMap::from([((FileType::TxnChunk as u32, 853), 11)]),
        );
    }

    fn txn_file_lock_ref(start_ts: u64, chunk_ids: Vec<u64>) -> kvenginepb::TxnFileRef {
        kvenginepb::TxnFileRef {
            start_ts,
            chunk_ids,
            lock_val_prefix: b"lock".to_vec(),
            ..Default::default()
        }
    }

    fn txn_file_lock_properties(refs: Vec<kvenginepb::TxnFileRef>) -> kvenginepb::Properties {
        let refs = kvenginepb::TxnFileRefs {
            txn_file_refs: refs.into(),
            ..Default::default()
        };
        kvenginepb::Properties {
            keys: vec![kvengine::TXN_FILE_REF.to_owned()].into(),
            values: vec![refs.write_to_bytes().unwrap()].into(),
            ..Default::default()
        }
    }

    pub const SEGMENT_META_ID: u64 = (1_u64 << 62) + 1;

    fn leader(region: &Region) -> RegionInfo {
        RegionInfo::new(region.clone(), raft::StateRole::Leader, region.peers[0].id)
    }

    fn exporter(regions: Vec<RegionInfo>) -> Exporter {
        exporter_with_config(regions, Config::default())
    }

    fn exporter_with_config(regions: Vec<RegionInfo>, config: Config) -> Exporter {
        let dir = tempfile::tempdir().unwrap();
        let mut raft_config = rfengine::RfEngineConfig::default();
        raft_config.disable_compaction = true;
        let raft = rfengine::RfEngine::open(dir.path(), &raft_config, None, None).unwrap();
        let dfs = Arc::new(InMemFs::new());
        let pd = Arc::new(TestPdClient::new(907, false));
        // Give archive objects deterministic identities above the current TSO.
        pd.set_tso((SEGMENT_META_ID - 1).into());
        let (peer_tx, peers) = crate::raft_router_peer_channel(32);
        let (store_tx, _) = tikv_util::mpsc::unbounded();
        let region_info = RegionInfoAccessor::new_with_regions_for_test(regions);
        let runner = Runner::new(
            raft.clone(),
            dfs.clone(),
            pd,
            503,
            &config,
            RaftRouter::new(peer_tx, store_tx),
            BackupPolicy::new(keyspace_config_for_test([17, 29])),
            region_info.clone(),
        )
        .unwrap();
        let worker = Worker::new("test-raft-log-export");
        let scheduler = Scheduler::new(worker.start("test-raft-log-export", runner));
        Exporter {
            raft,
            dfs,
            _dir: dir,
            scheduler,
            worker,
            peers,
            region_info,
        }
    }

    fn region_in_keyspace(region_id: u64, peer_id: u64, keyspace_id: u32) -> Region {
        let mut region = initial_region(503, region_id, peer_id);
        let (start, end) = api_version::ApiV2::get_keyspace_range_by_id(keyspace_id);
        region.set_start_key(txn_types::Key::from_raw(&start).into_encoded());
        region.set_end_key(txn_types::Key::from_raw(&end).into_encoded());
        region
    }

    /// Encodes a flush output retained by backup replay.
    fn flush(file_id: u64) -> kvenginepb::ChangeSet {
        let mut cs = kvengine::new_change_set(301, 19);
        cs.mut_flush().mut_l0_create().id = file_id;
        cs
    }
}
