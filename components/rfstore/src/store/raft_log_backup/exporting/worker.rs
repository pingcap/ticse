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

use bytes::Bytes;
use futures::{channel::oneshot, future::join_all};
use kvengine::{
    ShardMeta,
    dfs::{Dfs, FileType, Options},
};
use kvproto::{
    metapb::{Region, RegionEpoch},
    raft_cmdpb::RaftCmdRequest,
    raft_serverpb::{PeerState, RegionLocalState},
};
use pd_client::PdClient;
use raft_proto::eraftpb::Entry;
use raftstore::{RegionInfoAccessor, coprocessor::RegionInfoProvider};
use rfengine::{
    KV_ENGINE_META_DIFF_KEY, KV_ENGINE_META_KEY, KV_ENGINE_META_SNAP_DIFF_KEY,
    RAFT_TRUNCATED_STATE_KEY, raft_state_key, region_state_key,
};
use rfenginepb::{
    FileDependency, InitialSnapshot, RaftLogBackupRegionState, RaftLogBackupStateUpdate,
    RaftLogSegmentMeta, RaftLogSegmentRef, RegionMeta,
};
use tikv_util::{
    box_err, error, info,
    store::{find_peer, new_peer},
    worker::{Runnable, RunnableWithTimer, Scheduler as WorkerScheduler},
};
use trace_event::types::TraceContext;

use super::{
    super::{
        format::{SegmentMeta, SegmentWriter},
        keyspace_region_range,
    },
    FileDependencyKey, FlushResults, into_region_meta, is_export_enabled,
    state::build_initial_snapshot,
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

/// A complete Raft log tail and the dependencies collected from its entries.
#[derive(Default)]
struct LogTail {
    entries: Vec<Entry>,
    has_ingest: bool,
    payload_bytes: u64,
    files: BTreeMap<FileDependencyKey, TailFile>,
}

struct TailFile {
    last_index: u64,
    size: u32,
}

impl LogTail {
    fn from_entries(entries: Vec<Entry>) -> Result<Self> {
        let mut tail = Self::default();
        for entry in &entries {
            // Archived writes still contribute payload bytes after a flush.
            tail.payload_bytes += entry.data.len() as u64;
            tail.record_entry(entry)?;
        }
        tail.entries = entries;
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
        // TODO: Skip dependencies of flushes at or below the initial snapshot's
        // ShardMeta.seq. The tail starts after data_sequence, so it can include
        // flushes whose SSTs the snapshot already references. Replay skips them.
        for (file_type, id, size) in custom.referenced_files()? {
            // Use the first size hint regardless of export batch boundaries.
            self.files
                .entry((file_type as u32, id))
                .and_modify(|file| file.last_index = file.last_index.max(entry.index))
                .or_insert(TailFile {
                    last_index: entry.index,
                    size,
                });
        }
        Ok(())
    }

    fn snapshot_bytes(&self, snapshot: kvenginepb::Snapshot) -> u64 {
        // A republished flush can reference an SST already in the snapshot.
        rlog::snapshot_files(snapshot)
            .filter(|&(kind, id, _)| !self.files.contains_key(&(kind as u32, id)))
            .map(|(_, _, size)| u64::from(size))
            .sum()
    }

    /// Advance coverage and merge dependencies before handing the entries to
    /// the segment writer. A new snapshot starts with an empty dependency list.
    fn apply_to(mut self, state: &mut RaftLogBackupRegionState, end: u64) -> Vec<Entry> {
        // An idle peer may have a certified no-op suffix or coverage ahead
        // of local preprocessing. An empty tail preserves both indexes.
        if self.entries.is_empty() {
            return self.entries;
        }
        state.exported_index = end;
        state.nop_after_index = end;
        state.estimated_size += self.payload_bytes;
        if self.files.is_empty() {
            return self.entries;
        }
        // A repeated reference advances the last-use index, but the previous
        // estimate already includes the file.
        for dep in &state.dependency_objects {
            self.files
                .entry((dep.file_type, dep.file_id))
                .and_modify(|file| file.size = 0)
                .or_insert(TailFile {
                    last_index: dep.index,
                    size: 0,
                });
        }
        state.dependency_objects.clear();
        for ((file_type, file_id), file) in self.files {
            state.estimated_size += u64::from(file.size);
            state.dependency_objects.push(FileDependency {
                file_type,
                file_id,
                index: file.last_index,
                ..Default::default()
            });
        }
        self.entries
    }
}

/// Per-Region context for estimating backlog and preparing a publication.
struct RegionExportCtx<'a> {
    raft: &'a rfengine::RfEngine,
    peer_id: u64,
    region: Region,
    meta: ShardMeta,
    preprocessed_index: u64,
    truncated_index: u64,
}

impl<'a> RegionExportCtx<'a> {
    /// Captures metadata and Raft progress under the same peer read lock.
    /// Later tail reads stop at the captured preprocessed index and can race
    /// with log GC after the lock is released.
    fn new(raft: &'a rfengine::RfEngine, peer_id: u64, id_ver: RegionIdVer) -> Result<Self> {
        let not_ready = || crate::Error::ExportNotReady {
            region_id: id_ver.id(),
            peer_id,
            message: "export metadata is unavailable for the requested Region version".to_owned(),
        };
        let raft_key = raft_state_key(id_ver.ver());
        let region_key = region_state_key(id_ver.ver());
        let (mut raft_bytes, mut region_bytes, mut truncated_bytes) = (None, None, None);
        let (mut base, mut diffs, mut snap_diff) = (None, None, None);
        raft.iterate_peer_states(peer_id, false, |key, value| {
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
        let store_id = raft.get_engine_id();
        let meta = decode_engine_meta(
            store_id,
            &base.ok_or_else(not_ready)?,
            diffs.as_deref(),
            snap_diff.as_deref(),
        );
        let mut region_state: RegionLocalState =
            protobuf::parse_from_bytes(&region_bytes.ok_or_else(not_ready)?)?;
        let region = region_state.take_region();
        if RegionIdVer::new(meta.id, meta.ver) != id_ver
            || RegionIdVer::from_region(&region) != id_ver
            || region_state.get_state() == PeerState::Tombstone
            || find_peer(&region, store_id).map(|peer| peer.id) != Some(peer_id)
        {
            return Err(not_ready());
        }
        let mut raft_state = RaftState::default();
        raft_state.unmarshal(&raft_bytes.ok_or_else(not_ready)?);
        let mut truncated_state = RaftTruncatedState::default();
        if let Some(bytes) = truncated_bytes {
            truncated_state.unmarshal(&bytes);
        }
        Ok(Self {
            raft,
            peer_id,
            region,
            meta,
            preprocessed_index: raft_state.last_preprocessed_index,
            truncated_index: truncated_state.get_index(),
        })
    }

    /// A split invalidates coverage, but the captured revision still fences
    /// the next proposal.
    fn previous(&self) -> Option<&RaftLogBackupRegionState> {
        self.meta
            .raft_log_backup_region_state
            .as_deref()
            .filter(|state| state.epoch_version == self.meta.ver)
    }

    /// Drop a partial read before attempting a shorter tail.
    fn fetch_tail(&self, after: u64, size_limit: usize) -> Result<Option<LogTail>> {
        let mut entries = Vec::new();
        let count = self.raft.fetch_raft_entries_to(
            self.peer_id,
            after + 1,
            self.preprocessed_index + 1,
            Some(size_limit),
            &mut entries,
            None,
        )?;
        if count as u64 != self.preprocessed_index - after {
            return Ok(None);
        }
        LogTail::from_entries(entries).map(Some)
    }

    fn tail_too_large(&self, size_limit: usize) -> crate::Error {
        crate::Error::ExportNotReady {
            region_id: self.region.id,
            peer_id: self.peer_id,
            message: format!(
                "Raft log tail exceeds the {} byte Region export limit",
                size_limit
            ),
        }
    }
}

/// An empty delta reuses the existing coverage without a Raft proposal.
struct RegionExportDelta {
    meta: RegionMeta,
    peer_id: u64,
    previous_revision: u64,
    epoch: RegionEpoch,
    keyspace_id: u32,
    entries: Vec<Entry>,
    /// A snapshot generated for this publication needs an archive position.
    new_snapshot: Option<InitialSnapshot>,
}

impl RegionExportDelta {
    fn append_tail(ctx: RegionExportCtx<'_>, tail: LogTail) -> Self {
        let previous = ctx
            .meta
            .raft_log_backup_region_state
            .expect("appending to published coverage");
        let mut state = Arc::unwrap_or_clone(previous);
        let entries = tail.apply_to(&mut state, ctx.preprocessed_index);
        Self {
            epoch: ctx.region.get_region_epoch().clone(),
            meta: into_region_meta(state, ctx.region),
            peer_id: ctx.peer_id,
            previous_revision: ctx.meta.raft_log_backup_revision,
            keyspace_id: ctx.meta.range.keyspace_id,
            entries,
            new_snapshot: None,
        }
    }

    /// Every new snapshot needs its complete tail from the durable boundary.
    fn new_snap(
        ctx: RegionExportCtx<'_>,
        reason: &str,
        reuse: Option<LogTail>,
        size_limit: usize,
    ) -> Result<Self> {
        // A restored ShardMeta can include a flush or compaction beyond the
        // preprocessed prefix. Wait for preprocessing to cover the snapshot.
        if !ctx.meta.initial_flushed()
            || ctx.meta.seq.max(ctx.meta.data_sequence) > ctx.preprocessed_index
        {
            return Err(crate::Error::ExportNotReady {
                region_id: ctx.region.id,
                peer_id: ctx.peer_id,
                message: "export initial snapshot is not initial-flushed and preprocessed"
                    .to_owned(),
            });
        }
        let tail = match reuse {
            Some(tail) => tail,
            None => ctx
                .fetch_tail(ctx.meta.data_sequence, size_limit)?
                .ok_or_else(|| ctx.tail_too_large(size_limit))?,
        };
        let (snapshot, files) = build_initial_snapshot(&ctx.region, &ctx.meta);
        NATIVE_BR_RAFT_LOG_EXPORT_INITIAL_SNAPSHOT_COUNTER
            .with_label_values(&[reason])
            .inc();
        // A new snapshot covers its data sequence even with an empty tail.
        let mut state = RaftLogBackupRegionState {
            epoch_version: ctx.meta.ver,
            exported_index: snapshot.index,
            nop_after_index: snapshot.index,
            estimated_size: tail.snapshot_bytes(files),
            ..Default::default()
        };
        let entries = tail.apply_to(&mut state, ctx.preprocessed_index);
        Ok(Self {
            epoch: ctx.region.get_region_epoch().clone(),
            meta: into_region_meta(state, ctx.region),
            peer_id: ctx.peer_id,
            previous_revision: ctx.meta.raft_log_backup_revision,
            keyspace_id: ctx.meta.range.keyspace_id,
            entries,
            new_snapshot: Some(snapshot),
        })
    }

    /// Encode the progress command and retain the same coverage for the caller.
    fn into_proposal(self, store_id: u64) -> (RaftCmdRequest, RegionMeta) {
        let mut builder = rlog::CustomBuilder::new();
        builder.set_raft_log_backup_state_update(&RaftLogBackupStateUpdate {
            previous_revision: self.previous_revision,
            state: self.meta.state.clone(),
            ..Default::default()
        });
        let mut request = RaftCmdRequest::default();
        let header = request.mut_header();
        header.set_region_id(self.meta.region_id);
        header.set_region_epoch(self.epoch);
        header.set_peer(new_peer(store_id, self.peer_id));
        request.set_custom_request(builder.build());
        (request, self.meta)
    }
}

struct Publication {
    segments: Vec<EncodedSegment>,
    initial_snapshots: Vec<InitialSnapshot>,
    updates: Vec<(RaftCmdRequest, RegionMeta)>,
    results: FlushResults,
    segment_meta_id: u64,
}

impl Publication {
    fn add_region(&mut self, mut delta: RegionExportDelta, store_id: u64) {
        // The command and the returned metadata must reference the same snapshot.
        if let Some(snapshot) = delta.new_snapshot.take() {
            let reference = delta.meta.mut_state().mut_initial_snapshot();
            reference.index = snapshot.index;
            reference.segment_meta_id = self.segment_meta_id;
            reference.ordinal = self.initial_snapshots.len() as u64;
            self.initial_snapshots.push(snapshot);
        }
        self.updates.push(delta.into_proposal(store_id));
    }

    /// An ordinary capture can use its uploaded archive after a CAS miss.
    /// Forced refresh must also install the new snapshot for future exports.
    async fn apply_updates(mut self, router: &RaftRouter, require_install: bool) -> FlushResults {
        let mut pending = Vec::with_capacity(self.updates.len());
        for (request, meta) in self.updates {
            let (callback, applied) = oneshot::channel();
            router.send_command(
                request,
                TraceContext::default(),
                Callback::write(Box::new(move |response| {
                    let _ = callback.send(response.response);
                })),
            );
            pending.push(async move {
                let region_id = meta.region_id;
                // A lost quorum can leave a proposal pending indefinitely.
                let result = match tokio::time::timeout(Duration::from_secs(30), applied).await {
                    Ok(Ok(response)) if response.get_header().has_error() => {
                        let error = response.get_header().get_error();
                        // A generic stale command can also mean the leader changed.
                        if !require_install && *error == crate::Error::ExportCasMiss.into() {
                            Ok(meta)
                        } else {
                            Err(format!("{error:?}"))
                        }
                    }
                    Ok(Ok(_)) => Ok(meta),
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
            let (start, end) = keyspace_region_range(keyspace_id);
            let infos = self.region_info.get_regions_in_range_opt(
                start.as_encoded(),
                end.as_encoded(),
                true,
                false,
                0,
            );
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
    /// Recheck the current policy even when published coverage can be reused.
    fn export_ctx(&self, peer_id: u64, id_ver: RegionIdVer) -> Result<RegionExportCtx<'_>> {
        let ctx = RegionExportCtx::new(&self.raft, peer_id, id_ver)?;
        if !is_export_enabled(&ctx.meta.range, &self.backup_policy) {
            return Err(crate::Error::ExportNotReady {
                region_id: id_ver.id(),
                peer_id,
                message: "raft log backup is disabled for the shard range".to_owned(),
            });
        }
        Ok(ctx)
    }

    fn pending_export_size(&self, region: RegionIdVer, peer_id: u64, keyspace_id: u32) -> u64 {
        let stats = self.raft.get_peer_stats(peer_id);
        if stats.num_logs == 0 {
            return 0;
        }
        let Ok(ctx) = self.export_ctx(peer_id, region) else {
            return 0;
        };
        if ctx.meta.range.keyspace_id != keyspace_id {
            return 0;
        }
        // Without coverage for this epoch, only the tail after the durable
        // snapshot contributes to the backlog.
        let exported_index = ctx
            .previous()
            .map_or(ctx.meta.data_sequence, |state| state.exported_index);
        let pending = ctx
            .preprocessed_index
            .saturating_sub(exported_index.max(ctx.truncated_index));
        // Use the same in-memory sample as log GC to estimate offloaded entries.
        let entry_size = stats.size.div_ceil(stats.num_logs) as u64;
        pending.saturating_mul(entry_size)
    }

    /// Choose the snapshot and log tail for a single Region.
    fn build_region_delta(
        &self,
        requested: RegionIdVer,
        peer_id: u64,
        force_generate_initial_snapshot: bool,
    ) -> Result<RegionExportDelta> {
        let ctx = self.export_ctx(peer_id, requested)?;
        let size_limit = self.region_size_limit;
        let Some(previous) = ctx.previous() else {
            let reason = if ctx.meta.raft_log_backup_revision == 0
                && ctx.meta.raft_log_backup_region_state.is_none()
            {
                "initial"
            } else {
                "state_reset"
            };
            return RegionExportDelta::new_snap(ctx, reason, None, size_limit);
        };
        // A restored peer can carry coverage ahead of local preprocessing.
        // Wait for it to catch up before replacing that coverage.
        if previous.exported_index > ctx.preprocessed_index {
            if force_generate_initial_snapshot {
                return Err(crate::Error::ExportNotReady {
                    region_id: requested.id(),
                    peer_id,
                    message: "preprocessing is behind the published backup index".to_owned(),
                });
            }
            return Ok(RegionExportDelta::append_tail(ctx, LogTail::default()));
        }
        if previous.replay_index() < ctx.truncated_index
            && previous.get_initial_snapshot().index < ctx.meta.data_sequence
        {
            return RegionExportDelta::new_snap(ctx, "log_gc", None, size_limit);
        }
        // GC retains all segment metadata from the oldest referenced snapshot
        // onward. Give even idle Regions a new segment meta ID so an unchanged
        // data sequence cannot keep that entire history alive.
        if force_generate_initial_snapshot {
            return RegionExportDelta::new_snap(ctx, "forced_refresh", None, size_limit);
        }
        if previous.exported_index == ctx.preprocessed_index {
            return Ok(RegionExportDelta::append_tail(ctx, LogTail::default()));
        }

        // Include the certified no-op suffix when new writes follow it.
        let after = previous.replay_index();
        let Some(tail) = ctx.fetch_tail(after, size_limit)? else {
            if ctx.meta.data_sequence > after {
                return RegionExportDelta::new_snap(ctx, "size_limit", None, size_limit);
            }
            return Err(ctx.tail_too_large(size_limit));
        };
        if tail.has_ingest {
            // Ingest can change the SST layout without advancing data_sequence.
            // Only an identical boundary gives the new snapshot its complete tail.
            let reuse = (after == ctx.meta.data_sequence).then_some(tail);
            return RegionExportDelta::new_snap(ctx, "ingest", reuse, size_limit);
        }

        Ok(RegionExportDelta::append_tail(ctx, tail))
    }

    async fn build_publication(
        &self,
        regions: &[(RegionIdVer, u64)],
        force_generate_initial_snapshot: bool,
    ) -> Result<Publication> {
        let mut deltas = Vec::new();
        let mut results = FlushResults::new();
        let mut writers = BTreeMap::new();
        for &(requested, peer_id) in regions {
            let mut delta = match self.build_region_delta(
                requested,
                peer_id,
                force_generate_initial_snapshot,
            ) {
                Ok(delta) => delta,
                Err(error) => {
                    error!("failed to prepare raft log publication"; "region_id" => requested.id(), "err" => ?error);
                    results.insert(requested.id(), Err(error.to_string()));
                    continue;
                }
            };
            if !delta.entries.is_empty() {
                let writer = writers
                    .entry(delta.keyspace_id)
                    .or_insert_with(|| SegmentWriter::new(self.compression_type));
                if let Err(error) =
                    writer.append(delta.meta.region_id, std::mem::take(&mut delta.entries))
                {
                    error!("failed to prepare raft log publication"; "region_id" => requested.id(), "err" => ?error);
                    results.insert(requested.id(), Err(error.to_string()));
                    continue;
                }
            } else if delta.new_snapshot.is_none() {
                results.insert(delta.meta.region_id, Ok(delta.meta));
                continue;
            }
            deltas.push(delta);
        }
        // Allocate after all captures so this meta ID follows every reused snapshot's
        // meta ID.
        let mut publication = Publication {
            segment_meta_id: self.pd.get_tso().await?.into_inner(),
            segments: Vec::new(),
            initial_snapshots: Vec::new(),
            updates: Vec::with_capacity(deltas.len()),
            results,
        };
        for delta in deltas {
            publication.add_region(delta, self.store_id);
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
                    .map(|(_, meta)| (meta.region_id, Err(message.clone()))),
            );
            return results;
        }
        publication
            .apply_updates(&self.router, force_generate_initial_snapshot)
            .await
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

    use kvengine::dfs::{InMemFs, LocalFs};
    use protobuf::Message;
    use raftstore::RegionInfo;
    use test_pd_client::TestPdClient;
    use tikv_util::config::ReadableSize;

    use super::*;
    use crate::store::{
        initial_region,
        raft_log_backup::{
            format::tests::entry,
            testing::{history::History, worker::*},
        },
    };

    #[test]
    fn test_only_forced_refresh_requires_export_cas_success() {
        use crate::store::{PeerMsg, cmd_resp};

        let region = region_in_keyspace(301, 501, 17);
        let exporter = exporter(vec![leader(&region)]);
        let target = exporter.seed(&region, 30, 30, None, &[]);
        for (force, error, accepted) in [
            (false, crate::Error::ExportCasMiss, true),
            (true, crate::Error::ExportCasMiss, false),
            (false, crate::Error::StaleCommand, false),
        ] {
            let (completion, completed) = oneshot::channel();
            exporter.scheduler.submit(Task {
                regions: vec![target],
                force_generate_initial_snapshot: force,
                completion,
            });
            let (_, msg) = exporter.peers.recv_timeout(Duration::from_secs(3)).unwrap();
            let PeerMsg::RaftCommand(command) = *msg else {
                panic!("expected export proposal");
            };
            command
                .callback
                .invoke_with_response(cmd_resp::new_error(error));
            let results = exporter.dfs.get_runtime().block_on(completed).unwrap();
            assert_eq!(results[&region.id].is_ok(), accepted);
        }
    }

    #[test]
    fn test_snapshot_only_publication_uses_distinct_ordinals() {
        let a = region_in_keyspace(307, 503, 17);
        let b = region_in_keyspace(301, 501, 17);
        let exporter = exporter(vec![leader(&a), leader(&b)]);
        let dfs = &exporter.dfs;
        // Different Regions share the same Raft index and have distinct segment
        // ordinals.
        let a = exporter.seed(&a, 30, 30, None, &[]);
        let b = exporter.seed(&b, 30, 30, Some((30, 30)), &[]);
        let (updates, _) = exporter.flush(vec![a, b, a], 2, true);
        let segment = dfs
            .get_runtime()
            .block_on(SegmentMeta::read(dfs.as_ref(), SEGMENT_META_ID))
            .unwrap();
        assert_eq!(segment.metadata.initial_snapshots.len(), 2);
        assert!(segment.metadata.segment_refs.is_empty());
        for (ordinal, (id, _, update)) in updates.into_iter().enumerate() {
            let update = update.get_state();
            assert_eq!(update.get_initial_snapshot().ordinal, ordinal as u64);
            assert_eq!(update.get_initial_snapshot().index, 30);
            let loaded = segment
                .resolve_snapshot(update.get_initial_snapshot())
                .unwrap();
            assert_eq!(
                crate::store::peer_storage::decode_snap_region(loaded.get_snapshot_data())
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
        let (_, entries) = History::new(exporter.dfs.clone(), &region, 11, 7)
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
        let (updates, _) = exporter.flush(vec![target], 1, false);
        let update = &updates[0].2;
        assert_eq!(update.previous_revision, coverage.1);
        assert_eq!(update.get_state().exported_index, 13);
        let snapshot = update.get_state().get_initial_snapshot();
        assert_eq!(snapshot.index, 10);
        let id = snapshot.segment_meta_id;
        let segment = exporter
            .dfs
            .get_runtime()
            .block_on(SegmentMeta::read(exporter.dfs.as_ref(), id))
            .unwrap();
        let loaded = segment.resolve_snapshot(snapshot).unwrap();
        let (_, cs) = decode_snap_data(loaded.get_snapshot_data()).unwrap();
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

        let (updates, _) = exporter.flush(vec![target], 1, true);
        let update = &updates[0].2;
        assert_eq!(update.previous_revision, 30);
        let snapshot = update.get_state().get_initial_snapshot();
        assert_eq!(snapshot.index, 20);
        let archive = read_archive(exporter.dfs.as_ref(), snapshot.segment_meta_id);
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
        let dir = tempfile::tempdir().unwrap();
        let region = region_in_keyspace(301, 501, 17);
        // A one-byte limit still permits the last whole entry.
        let exporter = exporter_with_dfs(
            vec![leader(&region)],
            Config {
                raft_log_export_region_size_limit: ReadableSize(1),
                ..Config::default()
            },
            Arc::new(LocalFs::new(dir.path())),
        );
        // With coverage through 12 the incremental read fits, but the stale
        // ingest at 13 requires a fresh snapshot with a longer tail.
        let mut stale = kvengine::new_change_set(region.id, region.get_region_epoch().version - 1);
        stale.mut_ingest_files();
        let (_, history) = History::new(exporter.dfs.clone(), &region, 11, 7)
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
        });
        assert!(dir.path().read_dir().unwrap().next().is_none());

        // After flush, the new baseline and the last entry cover the entire read.
        exporter.advance_data_sequence(&region, 12);
        let (updates, _) = exporter.flush(vec![target], 1, force);
        let update = &updates[0].2;
        assert_eq!(
            update.previous_revision,
            coverage.map_or(0, |(_, index)| index)
        );
        let state = update.get_state();
        assert_eq!(state.exported_index, 13);
        let snapshot = state.get_initial_snapshot();
        assert_eq!(snapshot.index, 12);
        let archive = read_archive(exporter.dfs.as_ref(), snapshot.segment_meta_id);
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
        let (_, mut committed) = History::new(dfs.clone(), &a, 11, 7)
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

        let (updates, results) = exporter.flush(vec![c, caught_up, a, b], 3, false);
        let mut proposed = BTreeSet::new();
        for (id, peer, update) in updates {
            let state = update.get_state();
            let meta = &results[&id];
            assert_eq!(meta.region_id, id);
            assert_eq!(meta.get_state(), state);
            proposed.insert((id, peer, state.exported_index));
        }
        assert_eq!(
            proposed,
            BTreeSet::from([(301, 501, 15), (307, 503, 22), (311, 509, 32)])
        );
        let dependencies = |id| {
            results[&id]
                .get_state()
                .dependency_objects
                .iter()
                .map(|dep| (dep.file_type, dep.file_id, dep.index))
                .collect::<BTreeSet<_>>()
        };
        assert_eq!(
            dependencies(301),
            BTreeSet::from([
                (Sst as u32, 877, 12),
                (TxnChunk as u32, 839, 13),
                (TxnChunk as u32, 853, 11),
            ])
        );
        assert!(dependencies(307).is_empty());
        assert!(dependencies(311).is_empty());
        assert_eq!(results[&317].get_state().exported_index, 50);

        // Extending a tail reuses the published snapshot.
        let metadata = dfs
            .get_runtime()
            .block_on(SegmentMeta::read(dfs.as_ref(), segment_meta_id))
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
    fn test_metadata_upload_failure_preserves_only_reused_coverage() {
        let changed = region_in_keyspace(301, 501, 17);
        let idle = region_in_keyspace(307, 503, 17);
        let dir = tempfile::tempdir().unwrap();
        let dfs = Arc::new(LocalFs::new(dir.path()));
        // Allow the data upload, then fail the atomic rename of the metadata.
        std::fs::create_dir(dfs.local_file_path(SEGMENT_META_ID, FileType::RaftLogSegmentMeta))
            .unwrap();
        let exporter = exporter_with_dfs(
            vec![leader(&changed), leader(&idle)],
            Config::default(),
            dfs.clone(),
        );
        let regions = vec![
            exporter.seed(&changed, 10, 11, None, &[entry(11, 7, b"write")]),
            exporter.seed(&idle, 20, 20, Some((20, 20)), &[]),
        ];

        // No peer acknowledges proposals. A premature proposal would stall this flush.
        let (completion, completed) = oneshot::channel();
        exporter.scheduler.submit(Task {
            regions,
            force_generate_initial_snapshot: false,
            completion,
        });
        let results = dfs.get_runtime().block_on(async {
            tokio::time::timeout(Duration::from_secs(3), completed)
                .await
                .unwrap()
                .unwrap()
        });
        assert!(
            dfs.local_file_path(SEGMENT_META_ID + 1, FileType::RaftLogSegment)
                .is_file()
        );
        results[&changed.id]
            .as_ref()
            .expect_err("unpublished coverage must not be returned");
        let reused = results[&idle.id].as_ref().unwrap();
        assert_eq!(reused.region_id, idle.id);
        assert_eq!(reused.get_state().exported_index, 20);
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
    fn test_idle_region_republishes_snapshot_and_noop_suffix_only_when_forced() {
        let dir = tempfile::tempdir().unwrap();
        let region = region_in_keyspace(301, 501, 17);
        let exporter = exporter_with_dfs(
            vec![leader(&region)],
            Config::default(),
            Arc::new(LocalFs::new(dir.path())),
        );
        let suffix = [entry(101, 1, b"")];
        let target = exporter.seed(&region, 100, 101, Some((100, 101)), &suffix);
        let (_, reused) = exporter.flush(vec![target], 0, false);
        let previous = reused[&region.id].get_state();
        assert_eq!(previous.exported_index, 101);
        assert_eq!(previous.replay_index(), 100);
        assert!(dir.path().read_dir().unwrap().next().is_none());

        let (updates, refreshed) = exporter.flush(vec![target], 1, true);
        let snapshot = refreshed[&region.id].get_state().get_initial_snapshot();
        assert_eq!(snapshot.index, 100);
        assert!(snapshot.segment_meta_id > previous.get_initial_snapshot().segment_meta_id);
        assert_eq!(updates[0].2.get_state().get_initial_snapshot(), snapshot);
        let archive = read_archive(exporter.dfs.as_ref(), snapshot.segment_meta_id);
        assert_eq!(archive[&(17, region.id)], suffix);
    }

    #[test]
    fn test_flush_property_advances_txn_chunk_last_use_index() {
        let region = region_in_keyspace(301, 501, 17);
        let lock = txn_file_lock_ref(10, vec![839]);
        let history = History::new(Arc::new(InMemFs::new()), &region, 11, 7).txn_file(&lock);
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
        let mut state = RaftLogBackupRegionState {
            dependency_objects: previous,
            ..Default::default()
        };
        LogTail::from_entries(entries)
            .unwrap()
            .apply_to(&mut state, 12);
        assert_eq!(
            state
                .dependency_objects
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
        let (_, entries) = History::new(Arc::new(InMemFs::new()), &region, 11, 7)
            .change_set(&initial_flush)
            .into_entries();

        let mut state = RaftLogBackupRegionState::default();
        LogTail::from_entries(entries)
            .unwrap()
            .apply_to(&mut state, 11);
        let [dep] = state.get_dependency_objects() else {
            panic!("expected the initial flush's transaction chunk");
        };
        assert_eq!(
            (dep.file_type, dep.file_id, dep.index),
            (FileType::TxnChunk as u32, 853, 11)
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

    fn exporter(regions: Vec<RegionInfo>) -> Exporter {
        exporter_with_dfs(regions, Config::default(), Arc::new(InMemFs::new()))
    }

    fn exporter_with_dfs(regions: Vec<RegionInfo>, config: Config, dfs: Arc<dyn Dfs>) -> Exporter {
        let pd = Arc::new(TestPdClient::new(907, false));
        // Give archive objects deterministic identities above the current TSO.
        pd.set_tso((SEGMENT_META_ID - 1).into());
        Exporter::new(dfs, pd, 503, &config, regions, [17, 29])
    }

    fn region_in_keyspace(region_id: u64, peer_id: u64, keyspace_id: u32) -> Region {
        let mut region = initial_region(503, region_id, peer_id);
        let (start, end) = keyspace_region_range(keyspace_id);
        region.set_start_key(start.into_encoded());
        region.set_end_key(end.into_encoded());
        region
    }

    /// Encodes a flush output retained by backup replay.
    fn flush(file_id: u64) -> kvenginepb::ChangeSet {
        let mut cs = kvengine::new_change_set(301, 19);
        cs.mut_flush().mut_l0_create().id = file_id;
        cs
    }
}
