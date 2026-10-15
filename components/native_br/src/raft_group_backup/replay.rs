// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashMap, future::Future, sync::Arc};

use cloud_encryption::MasterKey;
use cloud_server::TikvServer;
use file_system::{IoRateLimitMode, IoRateLimiter};
use futures::{
    Stream, StreamExt, TryFutureExt, TryStreamExt,
    channel::{mpsc, oneshot},
    future::pending,
    stream::{FuturesOrdered, FuturesUnordered},
};
use kvengine::{ShardMeta, dfs::Dfs, limiter::StoreLimiter};
use kvproto::metapb;
use pd_client::PdClient;
use raft::eraftpb;
use rfenginepb::{CommittedLogBackupMeta, RegionExport};
use rfstore::store::{
    CommittedLogReplayTarget, CommittedLogReplayer,
    peer_storage::{decode_snap_data, encode_snap_data},
    raft_group_backup::format::RaftEntrySegmentBlock,
    replay_committed_logs,
};
use tikv::config::TikvConfig;
use tikv_util::defer;

use super::{
    COMMITTED_LOG_SHARD_META_ENGINE_ID, committed_log_error,
    manifest::region_export_matches_region,
    segment_trace::{ReplayBatch, SegmentObjectTrace},
    source::{list_segments, read_files},
};
use crate::{
    error::Result,
    restore_keyspace::{MetaIterator, ReportRestoreStepTrait, SnapshotNoopRecovery},
};

/// Decoded input shared by shard loading and Region replay initialization.
struct ReplayRegion {
    region: metapb::Region,
    meta: ShardMeta,
    snapshot_index: u64,
    exported_index: u64,
}

impl ReplayRegion {
    fn new(export: &RegionExport) -> Result<Self> {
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
                target.exported_index
            )));
        }
        // The exporter waits for an initial-flushed shard and archives its complete
        // current snapshot. Its lineage parent is only needed to reconstruct an
        // unflushed child in the source engine. Keeping that parent in the synthetic
        // restore shard would make recovery look for historical epoch state that is
        // outside this region's self-contained initial_snapshot.
        meta.parent = None;
        Ok(Self {
            region,
            meta,
            snapshot_index: initial_snapshot.index,
            exported_index: target.exported_index,
        })
    }

    /// Creates a replayer after this Region's initial snapshot has been loaded.
    fn into_replayer(mut self, engine: &kvengine::Engine) -> Result<CommittedLogReplayer> {
        let engine_id = engine.get_engine_id();
        let shard = engine.get_shard_with_ver(self.meta.id, self.meta.ver)?;
        // Data sequence can lag consumed Raft progress after empty entries.
        shard.update_write_sequence_on_recover(self.snapshot_index);
        self.meta.engine_id = engine_id;
        let mut peer = metapb::Peer::default();
        peer.set_id(self.region.id);
        peer.set_store_id(engine_id);
        self.region.set_peers(vec![peer].into());
        let target =
            CommittedLogReplayTarget::new(self.region, shard, self.meta, self.exported_index);
        Ok(CommittedLogReplayer::new(engine.clone(), target)?)
    }
}

/// Materializes every Region through its backup target in an independently
/// owned temporary engine. The returned meta retains unresolved locks and can
/// be loaded after this engine closes.
pub(super) fn replay_backup(
    mut backup_meta: CommittedLogBackupMeta,
    config: &TikvConfig,
    pd_client: Arc<dyn PdClient>,
    dfs: Arc<dyn Dfs>,
    master_key: MasterKey,
    file_concurrency: usize,
    reporter: Arc<dyn ReportRestoreStepTrait>,
) -> Result<CommittedLogBackupMeta> {
    let mut regions = HashMap::with_capacity(backup_meta.regions.len());
    for export in &backup_meta.regions {
        let region = ReplayRegion::new(export)?;
        if regions.insert(export.region_id, region).is_some() {
            return Err(committed_log_error(format!(
                "duplicate region {}",
                export.region_id
            )));
        }
    }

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
    let metas = regions
        .iter()
        .map(|(&id, region)| (id, region.meta.clone()))
        .collect();
    tikv_util::init_task_local_sync(|| {
        engine.load_shards(
            metas,
            SnapshotNoopRecovery,
            Some(Arc::new(|_, table| table.has_locks())),
        )
    })?;
    let replayers = regions
        .into_iter()
        .map(|(id, region)| Ok((id, region.into_replayer(&engine)?)))
        .collect::<Result<HashMap<_, _>>>()?;
    let metas = dfs.get_runtime().block_on(async {
        let objects = list_segments(dfs.as_ref(), &backup_meta).await?;
        let files = read_files(
            dfs.clone(),
            &backup_meta,
            objects,
            file_concurrency,
            reporter,
        );
        replay_regions(
            engine.clone(),
            replayers,
            files,
            recovery_concurrency(),
            file_concurrency,
        )
        .await
    })?;

    let mut metas = metas
        .into_iter()
        .map(|meta| (meta.id, meta))
        .collect::<HashMap<_, _>>();
    for export in backup_meta.regions.iter_mut() {
        let meta = metas.remove(&export.region_id).unwrap();
        let state = export.mut_state();
        let (region, _) = decode_snap_data(&state.get_initial_snapshot().snapshot_data)
            .map_err(|err| committed_log_error(format!("invalid initial_snapshot: {err}")))?;
        let shard = engine.get_shard_with_ver(meta.id, meta.ver)?;
        let snapshot = state.mut_initial_snapshot();
        snapshot.index = shard.get_write_sequence();
        snapshot.snapshot_data = encode_snap_data(&region, &meta.to_change_set()).to_vec();
        // The complete snapshot now owns the required file references.
        state.dependency_objects.clear();
    }
    Ok(backup_meta)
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

/// Shared by a file's blocks until their Region workers finish applying them.
/// Dropping the sender wakes dispatch on both completion and cancellation;
/// the replay result carries errors independently.
struct FileApplyGuard {
    _trace: SegmentObjectTrace,
    _segment_trace: Arc<SegmentObjectTrace>,
    _finished: oneshot::Sender<()>,
}

struct ReplayBlock {
    block: RaftEntrySegmentBlock,
    file: Arc<FileApplyGuard>,
}

/// The worker applies each yielded batch before polling again. Retain the file
/// across that yield, including any synchronous flush performed during apply.
fn region_entries(
    mut blocks: mpsc::UnboundedReceiver<ReplayBlock>,
) -> impl Stream<Item = kvengine::Result<Vec<eraftpb::Entry>>> + Send + 'static {
    async_stream::try_stream! {
        while let Some(block) = blocks.next().await {
            let entries = block.block.decode()
                .map_err(|err| kvengine::Error::ErrOpen(err.to_string()))?;
            yield entries;
            drop(block.file);
        }
    }
}

/// Runs Region workers and file dispatch together, cancelling both on failure.
/// Restores containing only initial snapshots do not poll the input stream.
async fn replay_regions<F>(
    engine: kvengine::Engine,
    replayers: HashMap<u64, CommittedLogReplayer>,
    files: impl Stream<Item = Result<F>>,
    concurrency: usize,
    file_concurrency: usize,
) -> Result<Vec<ShardMeta>>
where
    F: Future<Output = Result<ReplayBatch>>,
{
    let concurrency = concurrency.max(1).min(replayers.len().max(1));
    let mut senders = HashMap::new();
    let mut regions = Vec::with_capacity(replayers.len());
    for (region_id, replay) in replayers {
        let (sender, receiver) = mpsc::unbounded();
        if !replay.is_complete() {
            senders.insert(region_id, sender);
        }
        regions.push((replay, region_entries(receiver)));
    }
    let dispatch = async move {
        if senders.is_empty() {
            return Ok(());
        }
        dispatch(files, senders, file_concurrency).await
    };
    let (metas, ()) = futures::try_join!(
        replay_committed_logs(engine, concurrency, regions).map_err(crate::error::Error::from),
        dispatch,
    )?;
    Ok(metas)
}

/// Downloads and applying files share one capacity limit. Downloads are
/// dispatched in archive order; apply can release file slots in any order.
async fn dispatch<F>(
    files: impl Stream<Item = Result<F>>,
    senders: HashMap<u64, mpsc::UnboundedSender<ReplayBlock>>,
    capacity: usize,
) -> Result<()>
where
    F: Future<Output = Result<ReplayBatch>>,
{
    let capacity = capacity.max(1);
    let mut downloads = FuturesOrdered::new();
    let mut applying = FuturesUnordered::new();
    let mut source_ended = false;
    futures::pin_mut!(files);
    loop {
        if source_ended && downloads.is_empty() && applying.is_empty() {
            return Ok(());
        }
        tokio::select! {
            file = files.try_next(),
                if !source_ended && downloads.len() + applying.len() < capacity => {
                match file? {
                    Some(download) => downloads.push_back(download),
                    None => source_ended = true,
                }
            }
            Some(batch) = downloads.next(), if !downloads.is_empty() => {
                applying.push(dispatch_file(batch?, &senders).await);
            }
            // Sender drop means all block references were released. Errors
            // are returned by the Region replay tasks, not this notification.
            Some(_) = applying.next(), if !applying.is_empty() => {}
        }
    }
}

/// Enqueues every compressed block before waiting for any Region to apply.
async fn dispatch_file(
    batch: ReplayBatch,
    senders: &HashMap<u64, mpsc::UnboundedSender<ReplayBlock>>,
) -> oneshot::Receiver<()> {
    let (finished, applied) = oneshot::channel();
    let file = Arc::new(FileApplyGuard {
        _trace: batch.trace,
        _segment_trace: batch.segment_trace,
        _finished: finished,
    });
    for block in batch.blocks {
        let Some(sender) = senders.get(&block.region_id) else {
            continue;
        };
        let block = ReplayBlock {
            block,
            file: file.clone(),
        };
        if sender.unbounded_send(block).is_err() {
            // Let replay return its original error. Closing inputs here
            // could hide it behind another Region's missing-tail error.
            pending::<()>().await;
        }
    }
    applied
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, sync::Arc};

    use api_version::ApiV2;
    use bytes::Bytes;
    use futures::{FutureExt, future::ready, stream};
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
        files: impl Stream<Item = Result<F>>,
    ) -> Result<Vec<ShardMeta>>
    where
        F: Future<Output = Result<ReplayBatch>>,
    {
        let (test_engine, _) = kvengine::test_engine::new_test_engine_default_options(false);
        let engine = &test_engine.engine;
        engine.remove_shard(1);
        let mut replayers = HashMap::new();
        for (offset, count) in counts.iter().enumerate() {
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
            let shard = Arc::new(kvengine::Shard::new_for_ingest(
                engine.get_engine_id(),
                &cs,
                engine.opts.clone(),
                &engine.get_master_key(),
                engine.get_encryption_key_manager(),
            ));
            shard.set_property(TERM_KEY, &1_u64.to_le_bytes());
            engine.insert_shard(shard);
            let mut meta = ShardMeta::new(engine.get_engine_id(), &cs);
            meta.set_property(TERM_KEY, &1_u64.to_le_bytes());
            let export = snapshot_export(&meta.to_change_set(), 0, *count, 0..=0);
            let replay = ReplayRegion::new(&export)?.into_replayer(engine)?;
            replayers.insert(id, replay);
        }
        engine
            .fs
            .get_runtime()
            .block_on(replay_regions(engine.clone(), replayers, files, 2, 2))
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
        ReplayBatch {
            blocks,
            trace: file_trace,
            segment_trace: trace,
        }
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
    fn test_replay_rejects_incomplete_archive_and_preserves_source_error() {
        for (batches, expected_error) in [
            (
                vec![Ok(vec![write_record(10, 1), write_record(11, 1)])],
                "Region 11 is incomplete: expected index 2, exported index 2",
            ),
            (
                vec![
                    Ok(vec![write_record(10, 1)]),
                    Err(committed_log_error("test segment decode error")),
                ],
                "test segment decode error",
            ),
        ] {
            let error =
                replay_test_regions(&[1, 2], replay_inputs(stream::iter(batches))).unwrap_err();
            assert!(error.to_string().contains(expected_error), "{}", error);
        }
    }

    #[test]
    fn test_dispatch_shares_file_limit_across_download_and_apply() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let batches = replay_inputs(stream::iter([
            Ok(vec![write_record(10, 1), write_record(11, 1)]),
            Ok(vec![write_record(11, 2)]),
            Ok(vec![write_record(10, 2), write_record(11, 3)]),
        ]));
        let (first_ready, first_download) = oneshot::channel();
        let (second_ready, second_download) = oneshot::channel();
        let (third_ready, third_download) = oneshot::channel();
        let started = Arc::new(AtomicUsize::new(0));
        let observed = started.clone();
        let files = batches
            .zip(stream::iter([
                first_download,
                second_download,
                third_download,
            ]))
            .map(move |(download, ready)| {
                let started = started.clone();
                download.map(move |download| async move {
                    started.fetch_add(1, Ordering::Relaxed);
                    ready.await.unwrap();
                    download.await
                })
            });
        futures::executor::block_on(async {
            let (slow, slow_blocks) = mpsc::unbounded();
            let (fast, fast_blocks) = mpsc::unbounded();
            let slow_entries = region_entries(slow_blocks);
            let fast_entries = region_entries(fast_blocks);
            let senders = HashMap::from([(10, slow), (11, fast)]);
            let dispatch = dispatch(files, senders, 2);
            futures::pin_mut!(dispatch, slow_entries, fast_entries);

            // Later downloads can finish first, but no blocks overtake file one.
            second_ready.send(()).unwrap();
            assert!(dispatch.as_mut().now_or_never().is_none());
            assert_eq!(observed.load(Ordering::Relaxed), 2);
            assert!(fast_entries.try_next().now_or_never().is_none());
            first_ready.send(()).unwrap();
            assert!(dispatch.as_mut().now_or_never().is_none());
            for index in 1..=2 {
                let entries = fast_entries
                    .try_next()
                    .now_or_never()
                    .unwrap()
                    .unwrap()
                    .unwrap();
                assert_eq!(entries[0].index, index);
                assert!(dispatch.as_mut().now_or_never().is_none());
                assert_eq!(observed.load(Ordering::Relaxed), 2);
            }

            // Polling after apply releases file two, while file one is still slow.
            assert!(fast_entries.try_next().now_or_never().is_none());
            assert!(dispatch.as_mut().now_or_never().is_none());
            assert_eq!(observed.load(Ordering::Relaxed), 3);
            third_ready.send(()).unwrap();
            assert!(dispatch.as_mut().now_or_never().is_none());
            let entries = fast_entries
                .try_next()
                .now_or_never()
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(entries[0].index, 3);
            assert!(fast_entries.try_next().now_or_never().is_none());

            // Dequeueing the slow blocks still retains each file through apply.
            for index in 1..=2 {
                let entries = slow_entries
                    .try_next()
                    .now_or_never()
                    .unwrap()
                    .unwrap()
                    .unwrap();
                assert_eq!(entries[0].index, index);
                assert!(dispatch.as_mut().now_or_never().is_none());
            }
            assert!(slow_entries.try_next().now_or_never().is_none());
            dispatch.await.unwrap();
            assert!(slow_entries.try_next().await.unwrap().is_none());
            assert!(fast_entries.try_next().await.unwrap().is_none());
        });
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
