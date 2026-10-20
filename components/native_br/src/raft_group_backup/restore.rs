// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Initializes committed-log replay and joins the shared restore pipeline.

use std::{fs, future::Future, path::PathBuf, sync::Arc};

use api_version::ApiV2;
use cloud_encryption::MasterKey;
use cloud_server::TikvServer;
use file_system::{IoRateLimitMode, IoRateLimiter};
use futures::{
    Stream, StreamExt, TryStreamExt,
    stream::{FusedStream, FuturesOrdered},
};
use kvengine::{dfs::Dfs, limiter::StoreLimiter};
use pd_client::{PdClient, pd_control::PdControl};
use rfenginepb::RaftGroupBackupMeta;
use tempfile::Builder as TempDirBuilder;
use tikv::config::TikvConfig;
use tikv_util::defer;
use tokio::runtime::Runtime;

use super::{
    COMMITTED_LOG_SHARD_META_ENGINE_ID,
    manifest::load_committed_log_backup_meta,
    replay::ReplaySession,
    source::{ReplayBatch, SegmentDownloader},
};
use crate::{
    error::{Error, RaftGroupBackupError, Result},
    limiter::ThroughputLimiter,
    region_scan::keyspace_region_range,
    restore::RestoreConfig,
    restore_keyspace::{
        BackupCluster, MetaIterator, ReportRestoreStepTrait, RestoreStep, RestoredKeyspace,
        SnapshotNoopRecovery, replay_engine_config, resolve_flush_and_restore_cluster,
        resolve_master_key,
    },
};

/// Shared infrastructure required to restore a committed-log backup.
pub struct RestoreContext {
    pub dfs: Arc<dyn Dfs>,
    pub config: RestoreConfig,
    pub pd_client: Arc<dyn PdClient>,
    pub pd_control: Option<PdControl>,
    pub master_key: Option<MasterKey>,
    pub limiter: Option<Arc<ThroughputLimiter>>,
}

/// Restores one keyspace from a self-contained committed-log backup meta.
///
/// Segment replay produces durable snapshots in its own KVEngine. The remaining
/// lock resolution, flush, region alignment, snapshot delivery, and file
/// retention stages are shared with normal native BR restoration.
pub fn restore_keyspace_from_committed_log(
    keyspace_id: u32,
    target_keyspace_id: u32,
    backup_name: &str,
    working_path: Option<PathBuf>,
    context: RestoreContext,
    runtime: &Runtime,
    reporter: Arc<dyn ReportRestoreStepTrait>,
) -> Result<RestoredKeyspace> {
    if target_keyspace_id != keyspace_id
        && (ApiV2::is_default_keyspace(keyspace_id)
            || ApiV2::is_default_keyspace(target_keyspace_id))
    {
        return Err(Error::RestoreWithDefaultKeyspace);
    }

    let (working_path, _working_guard) = match working_path {
        Some(path) => {
            fs::create_dir_all(&path).map_err(|err| Error::Other(Box::new(err)))?;
            (path, None)
        }
        None => {
            let temp_dir = TempDirBuilder::new()
                .prefix("committed-log-restore")
                .tempdir()
                .map_err(|err| Error::Other(Box::new(err)))?;
            (temp_dir.path().to_path_buf(), Some(temp_dir))
        }
    };

    reporter.report_step(RestoreStep::LoadBackupMeta);
    let mut backup_meta = load_committed_log_backup_meta(context.dfs.as_ref(), backup_name)?;
    let (start, end) = keyspace_region_range(keyspace_id);
    let regions = backup_meta
        .take_regions()
        .into_iter()
        .filter(|region| {
            region.start_key >= start
                && (end.is_empty() || (!region.end_key.is_empty() && region.end_key <= end))
        })
        .collect::<Vec<_>>();
    backup_meta.set_regions(regions.into());
    if backup_meta.regions.is_empty() {
        return Err(Error::BackupEmptyForKeyspace(keyspace_id));
    }
    let backup_ts = backup_meta.backup_ts;
    let source_cluster_id = backup_meta.cluster_id;
    let master_key =
        resolve_master_key(&context.dfs, &context.config.security, context.master_key)?;
    reporter.report_step(RestoreStep::ReplayCommittedLog);
    let replay_config =
        replay_engine_config(&working_path.join("replay"), &context.config.security);
    let backup_meta = replay_backup(
        backup_meta,
        &replay_config,
        context.pd_client.clone(),
        context.dfs.clone(),
        master_key.clone(),
        context.config.committed_log_prefetch,
        reporter.clone(),
    )?;
    let snapshots = backup_meta
        .regions
        .iter()
        .map(|region| {
            rfstore::store::peer_storage::decode_snap_data(
                &region.get_state().get_initial_snapshot().snapshot_data,
            )
            // The session validates loaded snapshots and encodes every replay
            // flush itself. replay_backup also checks final target coverage.
            .expect("replay snapshot must retain a valid encoding")
            .1
        })
        .collect::<Vec<_>>();
    reporter.report_step(RestoreStep::ExtractBackupShards);
    let mut cluster = BackupCluster::of_snapshots(
        source_cluster_id,
        keyspace_id,
        &snapshots,
        working_path,
        context.pd_client,
        context.pd_control,
        context.dfs.clone(),
        context.config.clone(),
        target_keyspace_id,
        backup_ts,
        Some(master_key),
    )?;

    resolve_flush_and_restore_cluster(
        &mut cluster,
        context.config,
        runtime,
        reporter,
        context.limiter,
        None,
        None,
        None,
    )
}

/// Materializes the selected Regions in an independently owned temporary
/// engine. The caller's restore policy requires every flushed snapshot to cover
/// its target; the session itself only executes explicitly submitted batches.
fn replay_backup(
    mut backup_meta: RaftGroupBackupMeta,
    config: &TikvConfig,
    pd_client: Arc<dyn PdClient>,
    dfs: Arc<dyn Dfs>,
    master_key: MasterKey,
    file_concurrency: usize,
    reporter: Arc<dyn ReportRestoreStepTrait>,
) -> Result<RaftGroupBackupMeta> {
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
        let downloader = SegmentDownloader::new(dfs.clone(), &backup_meta, reporter);
        let mut session = ReplaySession::new(
            engine.clone(),
            recovery_concurrency().min(backup_meta.regions.len().max(1)),
        );
        session.load(backup_meta.regions.to_vec())?;
        session.next_completed().await?;
        let objects = downloader.list_segments().await?;
        let files = downloader.read_files(objects, file_concurrency);
        drive_replay(files, &mut session, file_concurrency).await?;
        for progress in session.regions() {
            let state = progress.export.get_state();
            if state.get_initial_snapshot().index < state.exported_index {
                return Err(RaftGroupBackupError::IncompleteBackup(format!(
                    "Region {} is incomplete: consumed index {}, snapshot index {}, exported index {}",
                    progress.export.region_id,
                    progress.consumed_index,
                    state.get_initial_snapshot().index,
                    state.exported_index,
                )).into());
            }
        }
        for export in backup_meta.regions.iter_mut() {
            *export = session.region(export.region_id).unwrap().export.clone();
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
    use kvengine::ShardMeta;
    use kvproto::metapb;
    use protobuf::Message;
    use rfenginepb::{
        RaftEntryRecord, RaftEntrySegment, RaftEntrySegmentData, RaftEntrySegmentDataFile,
        RaftEntrySegmentRegionBlock, RegionExport,
    };
    use rfstore::store::{
        TERM_KEY,
        peer_storage::{decode_snap_data, encode_snap_data},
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
            let mut session = ReplaySession::new(engine.clone(), 2);
            session.load(test_exports(counts))?;
            session.next_completed().await?;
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
                snapshot_export(&meta.to_change_set(), 0, *count)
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
            let first_index = entries.first().unwrap().index;
            let last_index = entries.last().unwrap().index;
            block.entries = entries.into();
            let start = data.len();
            rfengine::compress_lz4(&encoded_segment(block), &mut data).unwrap();
            file.region_blocks.push(RaftEntrySegmentRegionBlock {
                region_id,
                first_index,
                last_index,
                compressed_offset: start as u64,
                compressed_length: (data.len() - start) as u64,
                ..Default::default()
            });
        }
        (data.into(), file)
    }

    fn snapshot_export(cs: &kvenginepb::ChangeSet, index: u64, target: u64) -> RegionExport {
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
        input: RaftGroupBackupMeta,
        concurrency: usize,
    ) -> Vec<kvenginepb::ChangeSet> {
        let config = crate::restore_keyspace::replay_engine_config(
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
        upload_data: bool,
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
            if upload_data {
                env.dfs
                    .get_runtime()
                    .block_on(env.dfs.put_object(object.clone(), data, object))
                    .unwrap();
            }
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
            true,
        );
        // Earlier publications can start at later Raft indexes. These duplicate,
        // historical, and future blocks have no data objects, proving metadata
        // selection excludes them before any data download.
        for (segment, indexes) in [(400, 8..=9), (500, 1..=5), (600, 11..=12)] {
            publish_segment(
                &env,
                segment,
                &snapshots,
                indexes
                    .map(|index| {
                        if index == 8 {
                            lock_record(701, index, &pending)
                        } else {
                            empty_record(701, index)
                        }
                    })
                    .collect(),
                false,
            );
        }
        // These contained, superseded, or past-target ranges need no data reads.
        // Once the prefix reaches 7, 8..9 covers the pending 7..8 range as well.
        for (segment, indexes) in [(440, 9..=9), (450, 7..=8), (470, 8..=8), (3001, 8..=10)] {
            publish_segment(
                &env,
                segment,
                &snapshots,
                indexes.map(|index| empty_record(1203, index)).collect(),
                false,
            );
        }
        publish_segment(
            &env,
            460,
            &snapshots,
            vec![empty_record(1203, 8), empty_record(1203, 9)],
            true,
        );
        // Committed duplicate entries agree; past-target poison stays unapplied.
        // The other keyspace contains only chunk-backed locks, without SSTs.
        publish_segment(
            &env,
            2003,
            &snapshots,
            vec![
                one_pc_record(701, 6, &key(42, b"a"), b"new a", 30),
                one_pc_record(701, 7, &key(42, b"b"), b"", 32),
                lock_record(701, 8, &pending),
                empty_record(701, 9),
                one_pc_record(701, 10, &key(42, b"a"), b"past target poison", 92),
                txn_file_record(&env, 1203, 6, &chunk_lock),
                empty_record(1203, 7),
            ],
            true,
        );

        let mut input = RaftGroupBackupMeta::default();
        input.cluster_id = 1;
        input.backup_ts = 100;
        // The middle shard is already past its target. Its initial data must
        // survive, and its archived poison write must remain unapplied.
        input.regions = snapshots
            .iter()
            .zip([9, 3, 9])
            .map(|(cs, target)| snapshot_export(cs, 5, target))
            .collect();
        for concurrency in [1, 3] {
            let snapshots = replay_snapshots(&env, input.clone(), concurrency);
            // Consume the returned snapshots directly after replay's engine closes.
            env.verify_cluster(&snapshots, &expected, &format!("replayed-{concurrency}"));
        }

        env.dfs.get_runtime().block_on(async {
            use kvengine::dfs::FileType;

            // A later metadata error must not delay the first contiguous input.
            let invalid = "streaming-probe.invalid".to_owned();
            env.dfs
                .put_object(invalid.clone(), Bytes::from_static(b"bad"), invalid.clone())
                .await
                .unwrap();
            let downloader =
                SegmentDownloader::new(env.dfs.clone(), &input, Arc::new(TestReporter));
            let objects = vec![
                (1001, env.dfs.file_key(1001, FileType::RaftLogSegment)),
                (3001, invalid),
            ];
            let files = downloader.read_files(objects, 1);
            futures::pin_mut!(files);
            let first = files.try_next().await.unwrap().unwrap();
            let batch = first.await.unwrap();
            assert_eq!(batch.regions().collect::<Vec<_>>(), vec![701]);
            let error = files.try_next().await.err().unwrap();
            assert!(matches!(
                error,
                Error::RaftGroupBackup(RaftGroupBackupError::Decode { .. })
            ));

            // A deferred block whose prefix never arrives must fail at EOF.
            let objects = vec![(450, env.dfs.file_key(450, FileType::RaftLogSegment))];
            let files = downloader.read_files(objects, 1);
            futures::pin_mut!(files);
            let error = files.try_next().await.err().unwrap();
            assert!(matches!(
                error,
                Error::RaftGroupBackup(RaftGroupBackupError::IncompleteBackup(_))
            ));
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
        assert!(matches!(
            error,
            Error::RaftGroupBackup(RaftGroupBackupError::Decode { .. })
        ));
    }
}
