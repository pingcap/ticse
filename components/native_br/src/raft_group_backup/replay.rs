// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{HashMap, VecDeque},
    future::Future,
    sync::Arc,
};

use cloud_encryption::MasterKey;
use cloud_server::TikvServer;
use file_system::{IoRateLimitMode, IoRateLimiter};
use futures::{
    FutureExt, Stream, StreamExt, TryStreamExt,
    future::BoxFuture,
    stream::{FusedStream, FuturesOrdered, FuturesUnordered},
};
use kvengine::{ShardMeta, dfs::Dfs, limiter::StoreLimiter};
use kvproto::metapb;
use pd_client::PdClient;
use rfenginepb::{CommittedLogBackupMeta, RegionExport};
use rfstore::store::{
    CommittedLogReplayPool, CommittedLogReplayTarget, CommittedLogReplayer,
    peer_storage::{decode_snap_data, encode_snap_data},
};
use tikv::config::TikvConfig;
use tikv_util::defer;

use super::{
    COMMITTED_LOG_SHARD_META_ENGINE_ID, committed_log_error,
    manifest::region_export_matches_region,
    source::{ReplayBatch, ReplayInput, SegmentDownloader},
};
use crate::{
    error::Result,
    restore_keyspace::{MetaIterator, ReportRestoreStepTrait, SnapshotNoopRecovery},
};

/// Identifies one submission within a replay session.
pub type BatchId = u64;

/// Replay progress last reported by a Region worker. The export retains the
/// source identity and target; its snapshot represents the last successful
/// flush, which can precede the consumed index.
pub struct RegionProgress {
    pub consumed_index: u64,
    pub export: RegionExport,
}

enum RegionExecution {
    Ready(CommittedLogReplayer),
    Running,
}

struct ReplayRegion {
    execution: RegionExecution,
    pending: VecDeque<(BatchId, ReplayInput)>,
    progress: RegionProgress,
}

struct PendingBatch {
    remaining: usize,
    // Retain the batch through the last apply and flush.
    _batch: ReplayBatch,
}

struct ReplayCompletion {
    region_id: u64,
    batch_id: BatchId,
    replayer: CommittedLogReplayer,
    result: Result<()>,
}

/// Cooperatively replays explicitly submitted batches. Region workers own their
/// replayers exclusively and return them after finite work. The caller controls
/// admission and decides when the reported Region states satisfy its goal.
pub struct ReplaySession {
    // Drop the pool first, joining workers before releasing batch traces or
    // Region state. The engine itself remains owned by the caller.
    pool: CommittedLogReplayPool,
    regions: HashMap<u64, ReplayRegion>,
    tasks: FuturesUnordered<BoxFuture<'static, kvengine::Result<ReplayCompletion>>>,
    batches: HashMap<BatchId, PendingBatch>,
    completed: VecDeque<BatchId>,
    next_batch_id: BatchId,
    failed: bool,
}

impl ReplaySession {
    /// Validates the exports, loads their initial snapshots, and constructs the
    /// Region replayers on a replay worker. The engine must be reserved for
    /// this session's Regions and stay open until the session is dropped.
    pub async fn open(
        engine: kvengine::Engine,
        exports: Vec<RegionExport>,
        worker_threads: usize,
    ) -> Result<Self> {
        let pool = CommittedLogReplayPool::new(
            engine.clone(),
            worker_threads.max(1).min(exports.len().max(1)),
        );
        let regions = pool
            .spawn(async move {
                let mut prepared = HashMap::with_capacity(exports.len());
                for export in exports {
                    let (region, meta) = validate_export(&export)?;
                    let region_id = export.region_id;
                    if prepared.insert(region_id, (export, region, meta)).is_some() {
                        return Err(committed_log_error(format!("duplicate region {region_id}")));
                    }
                }
                let metas = prepared
                    .iter()
                    .map(|(&id, (_, _, meta))| (id, meta.clone()))
                    .collect();
                engine.load_shards(
                    metas,
                    SnapshotNoopRecovery,
                    Some(Arc::new(|_, table| table.has_locks())),
                )?;
                prepared
                    .into_iter()
                    .map(|(id, (mut export, region, mut meta))| {
                        let snapshot_index = export.get_state().get_initial_snapshot().index;
                        let shard = engine.get_shard_with_ver(meta.id, meta.ver)?;
                        shard.update_write_sequence_on_recover(snapshot_index);
                        meta.engine_id = engine.get_engine_id();
                        // Normalize self-contained snapshots even when the input
                        // already covers its target and no replay flush occurs.
                        export.mut_state().mut_initial_snapshot().snapshot_data =
                            encode_snap_data(&region, &meta.to_change_set()).to_vec();
                        let target = CommittedLogReplayTarget::new(
                            region,
                            shard,
                            meta,
                            export.get_state().exported_index,
                        );
                        let replayer = CommittedLogReplayer::new(engine.clone(), target)?;
                        Ok((
                            id,
                            ReplayRegion {
                                execution: RegionExecution::Ready(replayer),
                                pending: VecDeque::new(),
                                progress: RegionProgress {
                                    consumed_index: snapshot_index,
                                    export,
                                },
                            },
                        ))
                    })
                    .collect::<Result<HashMap<_, _>>>()
            })?
            .await??;
        Ok(Self {
            pool,
            regions,
            tasks: FuturesUnordered::new(),
            batches: HashMap::new(),
            completed: VecDeque::new(),
            next_batch_id: 0,
            failed: false,
        })
    }

    /// Submits one complete archive batch. Submission order defines each
    /// Region's input order; independent Regions and batches can finish in any
    /// order. Decoding and apply execute on workers, including synchronous I/O.
    pub fn submit(&mut self, mut batch: ReplayBatch) -> Result<BatchId> {
        self.ensure_healthy()?;
        for region_id in batch.regions() {
            if !self.regions.contains_key(&region_id) {
                return Err(committed_log_error(format!(
                    "batch contains unregistered region {region_id}",
                )));
            }
        }
        let batch_id = self.next_batch_id;
        self.next_batch_id += 1;
        let inputs = batch.take_inputs();
        let remaining = inputs.len();
        self.batches.insert(
            batch_id,
            PendingBatch {
                remaining,
                _batch: batch,
            },
        );
        if remaining == 0 {
            self.completed.push_back(batch_id);
        }
        for (region_id, input) in inputs {
            self.regions
                .get_mut(&region_id)
                .unwrap()
                .pending
                .push_back((batch_id, input));
            self.dispatch_region(region_id)?;
        }
        Ok(batch_id)
    }

    /// Advances submitted work until one batch completes. Errors are returned
    /// immediately, even while other Regions or downloads remain pending.
    /// Cancelling this wait preserves all work and progress in the session.
    /// Call only when `pending_batches()` is nonzero.
    pub async fn next_completed(&mut self) -> Result<BatchId> {
        self.ensure_healthy()?;
        loop {
            if let Some(batch_id) = self.completed.pop_front() {
                self.batches.remove(&batch_id).unwrap();
                return Ok(batch_id);
            }
            let Some(completion) = self.tasks.next().await else {
                return Err(committed_log_error("no replay batch awaiting completion"));
            };
            let completion = match completion {
                Ok(completion) => completion,
                Err(err) => {
                    self.failed = true;
                    return Err(err.into());
                }
            };
            let ReplayCompletion {
                region_id,
                batch_id,
                mut replayer,
                result,
            } = completion;
            let region = self.regions.get_mut(&region_id).unwrap();
            region.progress.consumed_index = replayer.consumed_index();
            if let Some(snapshot) = replayer.take_flushed_snapshot() {
                let state = region.progress.export.mut_state();
                let mut dependencies = state.take_dependency_objects().into_vec();
                dependencies.retain(|dependency| dependency.index > snapshot.index);
                state.set_dependency_objects(dependencies.into());
                state.set_initial_snapshot(snapshot);
            }
            region.execution = RegionExecution::Ready(replayer);
            if let Err(err) = result {
                self.failed = true;
                return Err(err);
            }
            let batch = self.batches.get_mut(&batch_id).unwrap();
            batch.remaining -= 1;
            if batch.remaining == 0 {
                self.completed.push_back(batch_id);
            }
            self.dispatch_region(region_id)?;
        }
    }

    /// Counts submissions whose completion has not yet been collected.
    pub fn pending_batches(&self) -> usize {
        self.batches.len()
    }

    /// Borrows the latest reported execution and flushed export states. Reading
    /// progress neither flushes data nor changes the session's lifecycle.
    pub fn regions(&self) -> impl Iterator<Item = &RegionProgress> + '_ {
        self.regions.values().map(|region| &region.progress)
    }

    fn ensure_healthy(&self) -> Result<()> {
        if self.failed {
            return Err(committed_log_error("replay session has failed"));
        }
        Ok(())
    }

    fn dispatch_region(&mut self, region_id: u64) -> Result<()> {
        let region = self.regions.get_mut(&region_id).unwrap();
        if matches!(region.execution, RegionExecution::Running) || region.pending.is_empty() {
            return Ok(());
        }
        let RegionExecution::Ready(mut replayer) =
            std::mem::replace(&mut region.execution, RegionExecution::Running)
        else {
            unreachable!();
        };
        let (batch_id, input) = region.pending.pop_front().unwrap();
        let task = self.pool.spawn(async move {
            let result = input
                .decode()
                .and_then(|entries| replayer.replay_entries(entries))
                .map_err(crate::error::Error::from);
            ReplayCompletion {
                region_id,
                batch_id,
                replayer,
                result,
            }
        });
        match task {
            Ok(task) => self.tasks.push(task.boxed()),
            Err(err) => {
                self.failed = true;
                return Err(err.into());
            }
        }
        Ok(())
    }
}

fn validate_export(export: &RegionExport) -> Result<(metapb::Region, ShardMeta)> {
    let region_id = export.region_id;
    if !export.has_state() {
        return Err(committed_log_error(format!(
            "region {region_id} has no export state"
        )));
    }
    let target = export.get_state();
    if !target.has_initial_snapshot() {
        return Err(committed_log_error(format!(
            "region {region_id} has no initial_snapshot"
        )));
    }
    let initial_snapshot = target.get_initial_snapshot();
    let (region, change_set) = decode_snap_data(&initial_snapshot.snapshot_data)
        .map_err(|err| committed_log_error(format!("invalid initial_snapshot: {err}")))?;
    let mut meta = ShardMeta::new(COMMITTED_LOG_SHARD_META_ENGINE_ID, &change_set);
    if meta.data_sequence > initial_snapshot.index {
        return Err(committed_log_error(format!(
            "region {} snapshot index {} precedes data sequence {}",
            region.id, initial_snapshot.index, meta.data_sequence,
        )));
    }
    if !region_export_matches_region(export, &region) {
        return Err(committed_log_error(format!(
            "region {region_id} has mismatched backup metadata"
        )));
    }
    if initial_snapshot.index < target.exported_index
        && target.end_segment_id < target.base_segment_id
    {
        return Err(committed_log_error(format!(
            "region {} has no segment for indexes {} through {}",
            region_id,
            initial_snapshot.index.saturating_add(1),
            target.exported_index,
        )));
    }
    // Initial snapshots are self-contained. Their source lineage is only needed
    // to reconstruct unflushed children and is outside this restore's input.
    meta.parent = None;
    Ok((region, meta))
}

/// Materializes the selected Regions in an independently owned temporary
/// engine. The caller's restore policy requires every flushed snapshot to cover
/// its target; the session itself only executes explicitly submitted batches.
pub(super) fn replay_backup(
    mut backup_meta: CommittedLogBackupMeta,
    config: &TikvConfig,
    pd_client: Arc<dyn PdClient>,
    dfs: Arc<dyn Dfs>,
    master_key: MasterKey,
    file_concurrency: usize,
    reporter: Arc<dyn ReportRestoreStepTrait>,
) -> Result<CommittedLogBackupMeta> {
    let mut meta_iter = MetaIterator::new(
        COMMITTED_LOG_SHARD_META_ENGINE_ID,
        Vec::new(),
        Default::default(),
    );
    let rate_limiter = Arc::new(IoRateLimiter::new(IoRateLimitMode::WriteOnly, true, true));
    rate_limiter.set_io_rate_limit(config.storage.io_rate_limit.max_bytes_per_sec.0 as usize);
    let security_mgr = pd_client.get_security_mgr();
    let (engine, _sender, _receiver) = TikvServer::init_kv_engine(
        pd_client,
        config,
        dfs.clone(),
        rate_limiter,
        Arc::new(StoreLimiter::dummy()),
        &mut meta_iter,
        SnapshotNoopRecovery,
        true,
        master_key,
        security_mgr,
    )?;
    defer!(engine.close());
    dfs.get_runtime().block_on(async {
        let mut session = ReplaySession::open(
            engine.clone(),
            backup_meta.regions.to_vec(),
            recovery_concurrency(),
        )
        .await?;
        // Downloader selects the remaining segment ranges from the original
        // exports, including the all-snapshots-complete fast path.
        let downloader = SegmentDownloader::new(dfs.clone(), &backup_meta, reporter);
        let objects = downloader.list_segments().await?;
        let files = downloader.read_files(objects, file_concurrency);
        drive_replay(files, &mut session, file_concurrency).await?;
        for progress in session.regions() {
            let state = progress.export.get_state();
            if state.get_initial_snapshot().index < state.exported_index {
                return Err(committed_log_error(format!(
                    "Region {} is incomplete: expected index {}, exported index {}",
                    progress.export.region_id,
                    progress.consumed_index + 1,
                    state.exported_index,
                )));
            }
        }
        for export in backup_meta.regions.iter_mut() {
            *export = session.regions[&export.region_id].progress.export.clone();
            // Complete snapshots own all remaining file references, including
            // inputs that were already past their target before replay began.
            export.mut_state().dependency_objects.clear();
        }
        Ok::<_, crate::error::Error>(())
    })?;
    Ok(backup_meta)
}

// This full-restore adapter owns admission and EOF policy. Other hosts can
// submit batches and collect completions alongside their own work.
async fn drive_replay<F>(
    files: impl Stream<Item = Result<F>>,
    session: &mut ReplaySession,
    file_concurrency: usize,
) -> Result<()>
where
    F: Future<Output = Result<ReplayBatch>>,
{
    let capacity = file_concurrency.max(1);
    let files = files.fuse();
    futures::pin_mut!(files);
    let mut downloads = FuturesOrdered::new();
    loop {
        let pending = session.pending_batches();
        if files.is_terminated() && downloads.is_empty() && pending == 0 {
            return Ok(());
        }
        tokio::select! {
            biased;
            completed = session.next_completed(), if pending > 0 => { completed?; }
            Some(downloaded) = downloads.next(), if !downloads.is_empty() => {
                session.submit(downloaded?)?;
            }
            file = files.try_next(),
                if !files.is_terminated() && downloads.len() + pending < capacity => {
                if let Some(file) = file? {
                    downloads.push_back(file);
                }
            }
        }
    }
}

/// Resolves the replay pool limit from RECOVERY_CONCURRENCY or CPU count.
fn recovery_concurrency() -> usize {
    std::env::var("RECOVERY_CONCURRENCY")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or_else(|| {
            (std::thread::available_parallelism().map_or(1, usize::from) * 8).min(64)
        })
        .max(1)
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, future::Future, sync::Arc};

    use api_version::ApiV2;
    use bytes::Bytes;
    use futures::future::ready;
    use protobuf::Message;
    use rfenginepb::{
        RaftEntryRecord, RaftEntrySegment, RaftEntrySegmentData, RaftEntrySegmentDataFile,
        RaftEntrySegmentRegionBlock,
    };
    use rfstore::store::{
        TERM_KEY, peer_storage::encode_snap_data,
        raft_group_backup::format::segment_data_file_blocks,
    };

    use super::*;
    use crate::{
        raft_group_backup::segment_trace::SegmentObjectTrace,
        restore_keyspace::{ReportRestoreStepTrait, RestoreStep},
        snapshot_test::{SnapshotTestEnv, key},
    };

    struct TestReporter;

    impl ReportRestoreStepTrait for TestReporter {
        fn report_step(&self, _step: RestoreStep) {}
    }

    fn replay_test_regions<F>(
        counts: &[u64],
        files: impl Stream<Item = Result<F>> + Send + 'static,
    ) -> Result<()>
    where
        F: Future<Output = Result<ReplayBatch>> + Send + 'static,
    {
        let (test_engine, _) = kvengine::test_engine::new_test_engine_default_options(false);
        let engine = &test_engine.engine;
        engine.remove_shard(1);
        engine.fs.get_runtime().block_on(async {
            let mut session = ReplaySession::open(engine.clone(), test_exports(counts), 2).await?;
            drive_replay(files, &mut session, 2).await
        })
    }

    fn test_exports(counts: &[u64]) -> Vec<RegionExport> {
        counts
            .iter()
            .enumerate()
            .map(|(offset, count)| {
                let id = offset as u64 + 10;
                let mut cs = kvengine::test_engine::new_initial_cs(false);
                cs.set_shard_id(id);
                cs.mut_snapshot().outer_start = if offset == 0 {
                    Vec::new()
                } else {
                    id.to_be_bytes().to_vec()
                };
                cs.mut_snapshot().outer_end = if offset + 1 == counts.len() {
                    ApiV2::get_keyspace_end_by_id(0)
                } else {
                    (id + 1).to_be_bytes().to_vec()
                };
                cs.mut_snapshot().mut_properties().set_shard_id(id);
                let mut meta = ShardMeta::new(COMMITTED_LOG_SHARD_META_ENGINE_ID, &cs);
                meta.set_property(TERM_KEY, &1_u64.to_le_bytes());
                snapshot_export(&meta.to_change_set(), 0, *count, 0..=0)
            })
            .collect()
    }

    fn replay_inputs(
        batches: impl Stream<Item = Result<Vec<RaftEntryRecord>>> + Send + 'static,
    ) -> impl Stream<Item = Result<impl Future<Output = Result<ReplayBatch>> + Send>> + Send {
        batches.map_ok(move |entries| {
            let (data, file) = encoded_data_file(0, entries);
            ready(Ok(compressed_replay_batch(data, file)))
        })
    }

    fn compressed_replay_batch(data: Bytes, file: RaftEntrySegmentDataFile) -> ReplayBatch {
        let trace = Arc::new(SegmentObjectTrace::segment(
            0,
            0,
            "test segment",
            Arc::new(TestReporter),
        ));
        let file_trace = SegmentObjectTrace::data_file(&trace, &file, "test file");
        let region_ids = file
            .region_blocks
            .iter()
            .map(|block| block.region_id)
            .collect();
        let blocks = segment_data_file_blocks(data, &file, 0, &region_ids, 0).unwrap();
        ReplayBatch::new(blocks, file_trace, trace)
    }

    fn write_record(id: u64, index: u64) -> RaftEntryRecord {
        let key = [id.to_be_bytes(), index.to_be_bytes()].concat();
        one_pc_record(id, index, &key, b"value", index + 1)
    }

    fn custom_record(
        region_id: u64,
        index: u64,
        mut builder: rfstore::store::rlog::CustomBuilder,
    ) -> RaftEntryRecord {
        let mut record = empty_record(region_id, index);
        let mut request = kvproto::raft_cmdpb::RaftCmdRequest::default();
        request.mut_header().mut_region_epoch().set_version(1);
        request.set_custom_request(builder.build());
        record.data = request.write_to_bytes().unwrap();
        record
    }

    fn one_pc_record(id: u64, index: u64, key: &[u8], value: &[u8], ts: u64) -> RaftEntryRecord {
        let mut builder = rfstore::store::rlog::CustomBuilder::new();
        builder.set_type(rfstore::store::rlog::CustomRaftLogType::OnePc);
        builder.append_one_pc(key, value, false, false, ts - 1, ts);
        custom_record(id, index, builder)
    }

    fn encoded_segment(mut segment: RaftEntrySegment) -> Bytes {
        segment.checksum = 0;
        segment.checksum = crc32c::crc32c(&segment.write_to_bytes().unwrap());
        segment.write_to_bytes().unwrap().into()
    }

    fn encoded_data_file(
        cluster_id: u64,
        entries: Vec<RaftEntryRecord>,
    ) -> (Bytes, RaftEntrySegmentDataFile) {
        let mut regions = BTreeMap::<u64, Vec<_>>::new();
        for entry in entries {
            regions.entry(entry.region_id).or_default().push(entry);
        }
        let mut file = RaftEntrySegmentDataFile::default();
        file.compression_type = rfengine::CompressionType::Lz4Compression.to();
        let mut data = Vec::new();
        for (region_id, entries) in regions {
            let mut block = RaftEntrySegment::default();
            block.version = 1;
            block.cluster_id = cluster_id;
            block.entries = entries.into();
            let start = data.len();
            rfengine::compress_lz4(&encoded_segment(block), &mut data).unwrap();
            file.region_blocks.push(RaftEntrySegmentRegionBlock {
                region_id,
                compressed_offset: start as u64,
                compressed_length: (data.len() - start) as u64,
                ..Default::default()
            });
        }
        (data.into(), file)
    }

    fn snapshot_export(
        cs: &kvenginepb::ChangeSet,
        index: u64,
        target: u64,
        segments: std::ops::RangeInclusive<u64>,
    ) -> RegionExport {
        let mut region = metapb::Region::default();
        region.id = cs.shard_id;
        region.mut_region_epoch().version = cs.shard_ver;
        region.start_key =
            tikv_util::codec::bytes::encode_bytes_maybe_empty(&cs.get_snapshot().outer_start);
        region.end_key =
            tikv_util::codec::bytes::encode_bytes_maybe_empty(&cs.get_snapshot().outer_end);
        let mut export = RegionExport::default();
        export.region_id = region.id;
        export.epoch_version = cs.shard_ver;
        export.start_key = region.start_key.clone();
        export.end_key = region.end_key.clone();
        let state = export.mut_state();
        state.exported_index = target;
        state.base_segment_id = *segments.start();
        state.end_segment_id = *segments.end();
        state.mut_initial_snapshot().index = index;
        state.mut_initial_snapshot().snapshot_data = encode_snap_data(&region, cs).to_vec();
        export
    }

    fn empty_record(id: u64, index: u64) -> RaftEntryRecord {
        let mut record = RaftEntryRecord::default();
        record.region_id = id;
        record.index = index;
        record.term = 1;
        record
    }

    fn lock_record(id: u64, index: u64, lock: &txn_types::Lock) -> RaftEntryRecord {
        let mut builder = rfstore::store::rlog::CustomBuilder::new();
        builder.set_type(rfstore::store::rlog::CustomRaftLogType::Prewrite);
        builder.append_lock(&lock.primary, &lock.to_bytes());
        custom_record(id, index, builder)
    }

    fn txn_file_record(
        env: &SnapshotTestEnv,
        id: u64,
        index: u64,
        lock: &txn_types::Lock,
    ) -> RaftEntryRecord {
        use kvengine::{
            dfs::{FileType, Options},
            table::{InnerKey, OP_PUT, PessimisticAction, TXN_FILE_FORMAT_V2, TxnChunkBuilder},
        };

        let chunk_id = 900_001;
        let mut chunk = TxnChunkBuilder::new(chunk_id, 4096, None, TXN_FILE_FORMAT_V2);
        chunk.add_entry(
            InnerKey::from_outer_key(&lock.primary),
            OP_PUT,
            PessimisticAction::SkipCheck,
            lock.short_value.as_ref().unwrap(),
        );
        let mut data = Vec::new();
        chunk.finish(&mut data);
        env.dfs
            .get_runtime()
            .block_on(env.dfs.create(
                chunk_id,
                data.into(),
                Options::default().with_type(FileType::TxnChunk),
            ))
            .unwrap();
        let mut prefix = lock.clone();
        prefix.short_value = None;
        let mut txn_file = kvenginepb::TxnFileRef::default();
        txn_file.start_ts = lock.ts.into_inner();
        txn_file.shard_ver = 1;
        txn_file.chunk_ids = vec![chunk_id];
        txn_file.lock_val_prefix = prefix.to_bytes();
        let keyspace = ApiV2::get_u32_keyspace_id_by_key(&lock.primary).unwrap();
        (txn_file.inner_lower_bound, txn_file.inner_upper_bound) =
            ApiV2::get_keyspace_range_by_id(keyspace);
        let mut builder = rfstore::store::rlog::CustomBuilder::new();
        builder.set_txn_file(&txn_file);
        custom_record(id, index, builder)
    }

    // This adapter preserves the production ownership boundary: only manifests
    // and DFS survive the call; no replay engine is available to the oracle.
    fn replay_snapshots(
        env: &SnapshotTestEnv,
        input: CommittedLogBackupMeta,
        concurrency: usize,
    ) -> Vec<kvenginepb::ChangeSet> {
        let config = crate::restore_keyspace::snapshot_restore_config(
            &env.path.path().join(format!("replay-{concurrency}")),
            &Default::default(),
        );
        let output = replay_backup(
            input,
            &config,
            env.pd.clone(),
            env.dfs.clone(),
            env.master_key.clone(),
            concurrency,
            Arc::new(TestReporter),
        )
        .unwrap();
        output
            .regions
            .iter()
            .map(|export| {
                decode_snap_data(&export.get_state().get_initial_snapshot().snapshot_data)
                    .unwrap()
                    .1
            })
            .collect()
    }

    // Store real archive objects so the test exercises selection, ranged I/O,
    // decoding and replay through the production entry point.
    fn publish_segment(
        env: &SnapshotTestEnv,
        id: u64,
        snapshots: &[kvenginepb::ChangeSet],
        entries: Vec<RaftEntryRecord>,
    ) {
        use kvengine::dfs::FileType;

        let keyspaces = snapshots
            .iter()
            .map(|cs| {
                (
                    cs.shard_id,
                    ApiV2::get_u32_keyspace_id_by_key(&cs.get_snapshot().outer_start).unwrap(),
                )
            })
            .collect::<BTreeMap<_, _>>();
        let mut groups = BTreeMap::<u32, Vec<_>>::new();
        for entry in entries {
            groups
                .entry(keyspaces[&entry.region_id])
                .or_default()
                .push(entry);
        }
        let mut metadata = RaftEntrySegment::default();
        metadata.version = 1;
        metadata.cluster_id = 1;
        metadata.segment_id = id;
        for (offset, (keyspace, entries)) in groups.into_iter().enumerate() {
            let (data, mut file) = encoded_data_file(1, entries);
            file.id = 100_000 + id * 10 + offset as u64;
            let object = env.dfs.file_key(file.id, FileType::RaftLogSegmentData);
            env.dfs
                .get_runtime()
                .block_on(env.dfs.put_object(object.clone(), data, object))
                .unwrap();
            let mut group = RaftEntrySegmentData::default();
            group.keyspace_id = keyspace;
            group.data_files.push(file);
            metadata.segment_data.push(group);
        }
        let object = env.dfs.file_key(id, FileType::RaftLogSegment);
        env.dfs
            .get_runtime()
            .block_on(
                env.dfs
                    .put_object(object.clone(), encoded_segment(metadata), object),
            )
            .unwrap();
    }

    #[test]
    fn test_replay_preserves_complete_dataset_across_keyspaces() {
        use kvengine::test_engine::{SnapshotTestData, new_test_lock};

        let env = SnapshotTestEnv::start();
        let mut initial = SnapshotTestData::default();
        initial.put(&key(42, b"a"), 10, b"old a");
        initial.put(&key(42, b"b"), 12, b"deleted later");
        initial.put(&key(42, b"n"), 14, b"old n");
        initial.put(&key(42, b"z"), 16, b"untouched");
        let initial_lock = new_test_lock(&key(42, b"c"), 18, b"initial pending");
        initial.lock(&key(42, b"c"), &initial_lock.to_bytes());
        let snapshots = env.materialize(&initial);
        let mut expected = initial.clone();
        expected.put(&key(42, b"a"), 30, b"new a");
        expected.delete(&key(42, b"b"), 32);
        let pending = new_test_lock(&key(42, b"k"), 40, b"pending");
        expected.lock(&key(42, b"k"), &pending.to_bytes());
        let mut chunk_lock = new_test_lock(&key(7, b"x"), 40, b"chunk value");
        chunk_lock.is_txn_file = true;
        expected.lock(&key(7, b"x"), &chunk_lock.to_bytes());

        publish_segment(
            &env,
            1001,
            &snapshots,
            vec![
                one_pc_record(701, 6, &key(42, b"a"), b"new a", 30),
                one_pc_record(907, 6, &key(42, b"n"), b"already complete poison", 94),
            ],
        );
        // Poison values make duplicate and past-target application observable.
        // The other keyspace contains only chunk-backed locks, without SSTs.
        publish_segment(
            &env,
            2003,
            &snapshots,
            vec![
                one_pc_record(701, 6, &key(42, b"a"), b"duplicate poison", 90),
                one_pc_record(701, 7, &key(42, b"b"), b"", 32),
                lock_record(701, 8, &pending),
                empty_record(701, 9),
                one_pc_record(701, 10, &key(42, b"a"), b"past target poison", 92),
                txn_file_record(&env, 1203, 6, &chunk_lock),
                empty_record(1203, 7),
            ],
        );

        let mut input = CommittedLogBackupMeta::default();
        input.cluster_id = 1;
        input.backup_ts = 100;
        // The middle shard is already past its target. Its initial data must
        // survive, and its archived poison write must remain unapplied.
        input.regions = snapshots
            .iter()
            .zip([9, 3, 7])
            .map(|(cs, target)| snapshot_export(cs, 5, target, 1001..=2003))
            .collect();
        for concurrency in [1, 3] {
            let snapshots = replay_snapshots(&env, input.clone(), concurrency);
            // Consume the returned snapshots directly after replay's engine closes.
            env.verify_cluster(&snapshots, &expected, &format!("replayed-{concurrency}"));
        }
    }

    #[test]
    fn test_parallel_replay_returns_apply_error_while_source_is_pending() {
        let batches = replay_inputs(async_stream::try_stream! {
            yield vec![write_record(10, 2)];
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            panic!("replay waited for source after a worker failure");
        });
        let error = replay_test_regions(&[2, 2], batches).unwrap_err();
        assert!(error.to_string().contains("index hole"));
    }

    #[test]
    fn test_parallel_replay_returns_decode_error_while_source_is_pending() {
        let data = Bytes::from_static(b"bad");
        let mut file = RaftEntrySegmentDataFile::default();
        file.id = 42;
        file.compression_type = rfengine::CompressionType::Lz4Compression.to();
        file.region_blocks.push(RaftEntrySegmentRegionBlock {
            region_id: 10,
            compressed_length: data.len() as u64,
            ..Default::default()
        });
        // Selecting and dispatching compressed bytes does not decode them.
        let batch = compressed_replay_batch(data, file);
        let batches = async_stream::try_stream! {
            yield ready(Ok(batch));
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            panic!("replay waited for source after a worker failure");
        };
        let error = replay_test_regions(&[1], batches).unwrap_err();
        assert!(error.to_string().contains("invalid segment data file 42"));
    }
}
