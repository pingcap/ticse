// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Initializes raft-group backup replay and joins the shared restore pipeline.

use std::{fs, path::PathBuf, sync::Arc};

use api_version::ApiV2;
use cloud_encryption::MasterKey;
use futures::{
    Stream, StreamExt, TryStreamExt,
    stream::{FusedStream, FuturesOrdered},
};
use kvengine::{Engine, ShardMeta, dfs::Dfs};
use pd_client::{PdClient, pd_control::PdControl};
use rfenginepb::RaftGroupBackupMeta;
use tempfile::Builder as TempDirBuilder;
use tokio::runtime::Runtime;

use super::{
    manifest::load_backup_meta,
    replay::{ReplaySession, validate_export},
    source::{BlockRead, SegmentDownloader},
};
use crate::{
    error::{Error, RaftGroupBackupError, Result},
    limiter::ThroughputLimiter,
    region_scan::keyspace_region_range,
    restore::RestoreConfig,
    restore_keyspace::{
        BackupCluster, ReportRestoreStepTrait, RestoreStep, RestoredKeyspace,
        resolve_flush_and_restore_cluster, resolve_master_key,
    },
};

/// Shared infrastructure required to restore a raft-group backup.
pub struct RestoreContext {
    pub dfs: Arc<dyn Dfs>,
    pub config: RestoreConfig,
    pub pd_client: Arc<dyn PdClient>,
    pub pd_control: Option<PdControl>,
    pub master_key: Option<MasterKey>,
    pub limiter: Option<Arc<ThroughputLimiter>>,
}

/// Restores one keyspace from a self-contained raft-group backup meta.
///
/// Segment replay uses the restore cluster's KVEngine. Lock resolution, final
/// flush, region alignment, snapshot delivery, and file retention are shared
/// with normal native BR restoration.
pub fn restore_keyspace(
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
                .prefix("raft-group-backup-restore")
                .tempdir()
                .map_err(|err| Error::Other(Box::new(err)))?;
            (temp_dir.path().to_path_buf(), Some(temp_dir))
        }
    };

    reporter.report_step(RestoreStep::LoadBackupMeta);
    let mut backup_meta = load_backup_meta(context.dfs.as_ref(), backup_name)?;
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
    let downloader = SegmentDownloader::new(context.dfs.clone(), &backup_meta, reporter.clone());
    let blocks = runtime.block_on(downloader.discover(
        backup_meta.mut_regions(),
        context.config.raft_group_backup_prefetch,
    ))?;
    let snapshots = backup_meta
        .regions
        .iter()
        .map(|export| validate_export(export).map(|(_, meta)| meta.to_change_set()))
        .collect::<Result<Vec<_>>>()?;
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

    reporter.report_step(RestoreStep::ReplayRaftGroupBackup);
    let metas = context.dfs.get_runtime().block_on(replay_backup(
        backup_meta,
        cluster.get_kvengine(),
        context.dfs.as_ref(),
        context.config.raft_group_backup_prefetch,
        blocks,
    ))?;
    cluster.update_shard_metas_before_flush(metas);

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

/// Replays selected Regions in the restore engine and returns their current
/// metadata. The caller retains the engine's memtables until the common final
/// flush. Coverage is checked against consumed indexes rather than flushes.
async fn replay_backup(
    mut backup_meta: RaftGroupBackupMeta,
    engine: Engine,
    dfs: &dyn Dfs,
    file_concurrency: usize,
    blocks: impl Stream<Item = Result<BlockRead>>,
) -> Result<Vec<ShardMeta>> {
    let mut session = ReplaySession::new(
        engine,
        recovery_concurrency().min(backup_meta.regions.len().max(1)),
    )?;
    session.load(backup_meta.take_regions().into_vec())?;
    session.next_completed().await?;
    drive_replay(blocks, dfs, &mut session, file_concurrency).await?;
    session
        .regions()
        .map(|progress| {
            let state = progress.export.get_state();
            if progress.consumed_index < state.exported_index {
                return Err(RaftGroupBackupError::IncompleteBackup(format!(
                    "Region {} is incomplete: consumed index {}, exported index {}",
                    progress.export.region_id, progress.consumed_index, state.exported_index,
                ))
                .into());
            }
            validate_export(&progress.export).map(|(_, meta)| meta)
        })
        .collect()
}

// This full-restore adapter owns admission and EOF policy. Other hosts can
// submit batches and collect completions alongside their own work.
async fn drive_replay(
    blocks: impl Stream<Item = Result<BlockRead>>,
    dfs: &dyn Dfs,
    session: &mut ReplaySession,
    file_concurrency: usize,
) -> Result<()> {
    let capacity = file_concurrency.max(1);
    let blocks = blocks.fuse();
    futures::pin_mut!(blocks);
    let mut downloads = FuturesOrdered::new();
    loop {
        let pending = session.pending_batches();
        if blocks.is_terminated() && downloads.is_empty() && pending == 0 {
            return Ok(());
        }
        tokio::select! {
            biased;
            completed = session.next_completed(), if pending > 0 => { completed?; }
            Some(downloaded) = downloads.next(), if !downloads.is_empty() => {
                session.submit(downloaded?)?;
            }
            block = blocks.try_next(),
                if !blocks.is_terminated() && downloads.len() + pending < capacity => {
                if let Some(block) = block? {
                    downloads.push_back(block.download(dfs));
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
    use std::{collections::BTreeMap, sync::Arc};

    use api_version::ApiV2;
    use bytes::Bytes;
    use kvengine::ShardMeta;
    use kvproto::metapb;
    use protobuf::Message;
    use raft::eraftpb::Entry;
    use rfenginepb::{
        RaftEntrySegment, RaftEntrySegmentData, RaftEntrySegmentDataFile,
        RaftEntrySegmentRegionBlock, RegionExport,
    };
    use rfstore::store::{
        TERM_KEY,
        peer_storage::encode_snap_data,
        raft_group_backup::format::{SegmentDataFileWriter, encode_segment},
    };

    use super::*;
    use crate::{
        raft_group_backup::{
            SHARD_META_ENGINE_ID,
            source::test_util::{put_segment, segment},
        },
        restore_keyspace::{ReportRestoreStepTrait, RestoreStep},
        snapshot_test::{SnapshotTestEnv, key},
    };

    struct TestReporter;

    impl ReportRestoreStepTrait for TestReporter {
        fn report_step(&self, _step: RestoreStep) {}
    }

    fn replay_test_regions(
        counts: &[u64],
        data: Bytes,
        mut file: RaftEntrySegmentDataFile,
    ) -> Result<()> {
        use kvengine::dfs::{FileType, Options};

        let (test_engine, _) = kvengine::test_engine::new_test_engine_default_options(false);
        let engine = &test_engine.engine;
        engine.remove_shard(1);
        engine.fs.get_runtime().block_on(async {
            file.id = 42;
            engine
                .fs
                .create(
                    file.id,
                    data,
                    Options::default().with_type(FileType::RaftLogSegmentData),
                )
                .await?;
            let mut metadata = segment(1, &[]);
            metadata.segment_data[0].data_files.push(file);
            put_segment(engine.fs.as_ref(), metadata).await;
            let mut meta = RaftGroupBackupMeta::default();
            meta.regions = test_exports(counts).into();
            let downloader =
                SegmentDownloader::new(engine.fs.clone(), &meta, Arc::new(TestReporter));
            let blocks = downloader.discover(meta.mut_regions(), 1).await?;
            let blocks = blocks.chain(futures::stream::pending());
            let mut session = ReplaySession::new(engine.clone(), 2)?;
            session.load(meta.take_regions().into_vec())?;
            session.next_completed().await?;
            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                drive_replay(blocks, engine.fs.as_ref(), &mut session, 2),
            )
            .await
            .expect("replay waited for source after a worker failure")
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
                let mut meta = ShardMeta::new(SHARD_META_ENGINE_ID, &cs);
                meta.set_property(TERM_KEY, &1_u64.to_le_bytes());
                snapshot_export(&meta.to_change_set(), *count)
            })
            .collect()
    }

    fn custom_entry(
        region_id: u64,
        index: u64,
        mut builder: rfstore::store::rlog::CustomBuilder,
    ) -> (u64, Entry) {
        let mut request = kvproto::raft_cmdpb::RaftCmdRequest::default();
        request.mut_header().mut_region_epoch().set_version(1);
        request.set_custom_request(builder.build());
        let custom = rfstore::store::rlog::get_custom_log(&request).unwrap();
        let context = if custom.get_type() == rfstore::store::rlog::CustomRaftLogType::EngineMeta
            || custom.is_txn_file_ref()
        {
            rfstore::store::peer::ProposalContext::PRE_PROCESS.to_vec()
        } else {
            Vec::new()
        };
        (
            region_id,
            Entry {
                index,
                term: 1,
                context: context.into(),
                data: request.write_to_bytes().unwrap().into(),
                ..Default::default()
            },
        )
    }

    fn one_pc_entry(id: u64, index: u64, key: &[u8], value: &[u8], ts: u64) -> (u64, Entry) {
        let mut builder = rfstore::store::rlog::CustomBuilder::new();
        builder.set_type(rfstore::store::rlog::CustomRaftLogType::OnePc);
        builder.append_one_pc(key, value, false, false, ts - 1, ts);
        custom_entry(id, index, builder)
    }

    fn encoded_data_file(
        cluster_id: u64,
        entries: Vec<(u64, Entry)>,
    ) -> (Bytes, RaftEntrySegmentDataFile) {
        let mut regions = BTreeMap::<u64, Vec<_>>::new();
        for (region_id, entry) in entries {
            regions.entry(region_id).or_default().push(entry);
        }
        let mut writer =
            SegmentDataFileWriter::new(cluster_id, rfengine::CompressionType::Lz4Compression);
        for (region_id, entries) in regions {
            writer.append(region_id, entries).unwrap();
        }
        writer.finish()
    }

    fn snapshot_export(cs: &kvenginepb::ChangeSet, target: u64) -> RegionExport {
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
        state.mut_initial_snapshot().index = cs.get_snapshot().data_sequence;
        state
            .mut_initial_snapshot()
            .set_snapshot_data(encode_snap_data(&region, cs).to_vec());
        export
    }

    fn empty_entry(id: u64, index: u64) -> (u64, Entry) {
        (
            id,
            Entry {
                index,
                term: 1,
                ..Default::default()
            },
        )
    }

    fn lock_entry(id: u64, index: u64, lock: &txn_types::Lock) -> (u64, Entry) {
        let mut builder = rfstore::store::rlog::CustomBuilder::new();
        builder.set_type(rfstore::store::rlog::CustomRaftLogType::Prewrite);
        builder.append_lock(&lock.primary, &lock.to_bytes());
        custom_entry(id, index, builder)
    }

    fn txn_file_entry(
        env: &SnapshotTestEnv,
        id: u64,
        index: u64,
        lock: &txn_types::Lock,
    ) -> (u64, Entry) {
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
        custom_entry(id, index, builder)
    }

    // This adapter preserves the production ownership boundary: only flushed
    // snapshots and DFS survive the call; no replay engine is available to the
    // oracle.
    fn replay_snapshots(
        env: &SnapshotTestEnv,
        input: RaftGroupBackupMeta,
        concurrency: usize,
    ) -> Vec<kvenginepb::ChangeSet> {
        let mut output = Vec::new();
        for keyspace in [42, 7] {
            let (start, end) = keyspace_region_range(keyspace);
            let mut selected = input.clone();
            selected.regions = selected
                .take_regions()
                .into_iter()
                .filter(|region| region.start_key >= start && region.end_key <= end)
                .collect();
            let downloader =
                SegmentDownloader::new(env.dfs.clone(), &selected, Arc::new(TestReporter));
            let blocks = env
                .dfs
                .get_runtime()
                .block_on(downloader.discover(selected.mut_regions(), concurrency))
                .unwrap();
            let snapshots = selected
                .regions
                .iter()
                .map(|export| validate_export(export).unwrap().1.to_change_set())
                .collect::<Vec<_>>();
            let mut cluster = env.cluster(
                keyspace,
                &snapshots,
                &format!("replay-{concurrency}-{keyspace}"),
            );
            let metas = env
                .dfs
                .get_runtime()
                .block_on(replay_backup(
                    selected,
                    cluster.get_kvengine(),
                    env.dfs.as_ref(),
                    concurrency,
                    blocks,
                ))
                .unwrap();
            cluster.update_shard_metas_before_flush(metas);
            cluster
                .flush_shards(std::time::Duration::from_secs(30))
                .unwrap();
            output.extend(
                snapshots
                    .iter()
                    .map(|cs| cluster.get_shard(cs.shard_id).unwrap().meta.to_change_set()),
            );
        }
        output
    }

    // Store real archive objects so the test exercises selection, ranged I/O,
    // decoding and replay through the production entry point.
    fn publish_segment(
        env: &SnapshotTestEnv,
        id: u64,
        snapshots: &[kvenginepb::ChangeSet],
        entries: Vec<(u64, Entry)>,
        upload_data: bool,
    ) {
        use kvengine::dfs::{FileType, Options};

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
        for (region_id, entry) in entries {
            groups
                .entry(keyspaces[&region_id])
                .or_default()
                .push((region_id, entry));
        }
        let mut metadata = RaftEntrySegment::default();
        metadata.cluster_id = 1;
        metadata.segment_id = id;
        for (offset, (keyspace, entries)) in groups.into_iter().enumerate() {
            let (data, mut file) = encoded_data_file(1, entries);
            file.id = 100_000 + id * 10 + offset as u64;
            if upload_data {
                env.dfs
                    .get_runtime()
                    .block_on(env.dfs.create(
                        file.id,
                        data,
                        Options::default().with_type(FileType::RaftLogSegmentData),
                    ))
                    .unwrap();
            }
            let mut group = RaftEntrySegmentData::default();
            group.keyspace_id = keyspace;
            group.data_files.push(file);
            metadata.segment_data.push(group);
        }
        env.dfs
            .get_runtime()
            .block_on(env.dfs.create(
                id,
                encode_segment(metadata).unwrap(),
                Options::default().with_type(FileType::RaftLogSegment),
            ))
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
                one_pc_entry(701, 6, &key(42, b"a"), b"new a", 30),
                one_pc_entry(907, 6, &key(42, b"n"), b"already complete poison", 94),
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
                            lock_entry(701, index, &pending)
                        } else {
                            empty_entry(701, index)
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
                indexes.map(|index| empty_entry(1203, index)).collect(),
                false,
            );
        }
        publish_segment(
            &env,
            460,
            &snapshots,
            vec![empty_entry(1203, 8), empty_entry(1203, 9)],
            true,
        );
        // Committed duplicate entries agree; past-target poison stays unapplied.
        // The other keyspace contains only chunk-backed locks, without SSTs.
        publish_segment(
            &env,
            2003,
            &snapshots,
            vec![
                one_pc_entry(701, 6, &key(42, b"a"), b"new a", 30),
                one_pc_entry(701, 7, &key(42, b"b"), b"", 32),
                lock_entry(701, 8, &pending),
                empty_entry(701, 9),
                one_pc_entry(701, 10, &key(42, b"a"), b"past target poison", 92),
                empty_entry(1203, 1),
                empty_entry(1203, 2),
                empty_entry(1203, 3),
                empty_entry(1203, 4),
                empty_entry(1203, 5),
                txn_file_entry(&env, 1203, 6, &chunk_lock),
                empty_entry(1203, 7),
            ],
            true,
        );

        let mut input = RaftGroupBackupMeta::default();
        input.cluster_id = 1;
        input.backup_ts = 100;
        // The middle shard is complete at its initial snapshot. Its data must
        // survive, and its archived poison write must remain unapplied.
        input.regions = snapshots
            .iter()
            .zip([9, 5, 9])
            .map(|(cs, target)| snapshot_export(cs, target))
            .collect();
        // Reference ordinals intentionally differ from Region order and Raft indexes.
        let mut archived = RaftEntrySegment::new();
        archived.segment_id = 3003;
        archived.initial_snapshots = input
            .regions
            .iter()
            .rev()
            .map(|export| export.get_state().get_initial_snapshot().clone())
            .collect();
        env.dfs
            .get_runtime()
            .block_on(
                env.dfs.create(
                    3003,
                    encode_segment(archived).unwrap(),
                    kvengine::dfs::Options::default()
                        .with_type(kvengine::dfs::FileType::RaftLogSegment),
                ),
            )
            .unwrap();
        let count = input.regions.len();
        for (ordinal, export) in input.regions.iter_mut().enumerate() {
            export
                .mut_state()
                .mut_initial_snapshot()
                .set_in_segment(rfenginepb::SegmentPosition {
                    id: 3003,
                    index: (count - ordinal - 1) as u64,
                    ..Default::default()
                });
        }
        for concurrency in [1, 3] {
            let snapshots = replay_snapshots(&env, input.clone(), concurrency);
            // Consume the returned snapshots directly after replay's engine closes.
            env.verify_cluster(&snapshots, &expected, &format!("replayed-{concurrency}"));
        }

        env.dfs.get_runtime().block_on(async {
            use kvengine::dfs::{FileType, Options};

            // A later metadata error must not delay the first contiguous input.
            let invalid_id = 4001;
            env.dfs
                .create(
                    invalid_id,
                    Bytes::from_static(b"bad"),
                    Options::default().with_type(FileType::RaftLogSegment),
                )
                .await
                .unwrap();
            let downloader =
                SegmentDownloader::new(env.dfs.clone(), &input, Arc::new(TestReporter));
            let blocks = downloader.discover(input.mut_regions(), 1).await.unwrap();
            futures::pin_mut!(blocks);
            let first = blocks.try_next().await.unwrap().unwrap();
            first.download(env.dfs.as_ref()).await.unwrap();
            let dfs = env.dfs.as_ref();
            let error = blocks
                .try_for_each(|block| async move { block.download(dfs).await.map(|_| ()) })
                .await
                .unwrap_err();
            assert!(matches!(
                error,
                Error::RaftGroupBackup(RaftGroupBackupError::Decode { .. })
            ));
        });
    }

    #[test]
    fn test_replay_reuses_original_flush_and_restore_flushes_tail() {
        use kvengine::test_engine::{SnapshotTestData, new_test_lock};

        let env = SnapshotTestEnv::start();
        let initial = env.materialize(&SnapshotTestData::default());
        let mut flushed = SnapshotTestData::default();
        flushed.put(&key(42, b"a"), 30, b"original flush");
        let committed = new_test_lock(&key(42, b"b"), 20, b"committed before flush record");
        flushed.lock(&committed.primary, &committed.to_bytes());
        let source = env.materialize_at(&flushed, 7);
        let source_shard = source.iter().find(|cs| cs.shard_id == 701).unwrap();
        let files = source_shard.get_snapshot().get_l0_creates();
        let mut flush = kvengine::new_change_set(701, 1);
        flush.mut_flush().version = source_shard.get_snapshot().base_version + 7;
        flush.mut_flush().max_ts = 30;
        flush.mut_flush().l0_creates = files.to_vec().into();
        let mut metadata = rfstore::store::rlog::CustomBuilder::new();
        metadata.set_change_set(&flush);
        let mut commit = rfstore::store::rlog::CustomBuilder::new();
        commit.set_type(rfstore::store::rlog::CustomRaftLogType::Commit);
        commit.append_commit(&committed.primary, 35);
        let pending = new_test_lock(&key(42, b"c"), 50, b"unresolved tail lock");
        let mut compaction = kvengine::new_change_set(701, 1);
        compaction.mut_compaction().level = 0;
        compaction.mut_compaction().top_deletes = files.iter().map(|file| file.id).collect();
        compaction
            .mut_compaction()
            .mut_table_creates()
            .push(kvenginepb::TableCreate {
                id: 999_999,
                cf: kvengine::WRITE_CF as i32,
                level: 1,
                smallest: b"a".to_vec(),
                biggest: b"c".to_vec(),
                ..Default::default()
            });
        let mut compact = rfstore::store::rlog::CustomBuilder::new();
        compact.set_change_set(&compaction);
        // The source layout rejects this ingest because it overlaps the
        // compaction output. The retained-input layout contains only L0s and
        // would accept it, so validation must use logical metadata. Neither
        // the compaction output nor the rejected ingest SST exists in DFS.
        let mut ingest = kvengine::new_change_set(701, 1);
        ingest
            .mut_ingest_files()
            .mut_table_creates()
            .push(kvenginepb::TableCreate {
                id: 999_998,
                cf: kvengine::WRITE_CF as i32,
                level: 1,
                smallest: b"b".to_vec(),
                biggest: b"c".to_vec(),
                ..Default::default()
            });
        let mut rejected_ingest = rfstore::store::rlog::CustomBuilder::new();
        rejected_ingest.set_change_set(&ingest);

        // Split the flushed memtable's writes across archive batches. Model a
        // hard-limit switch after the write at 7; its flush record arrives in
        // a later batch after a commit to the new memtable.
        publish_segment(
            &env,
            1000,
            &initial,
            (1..=5)
                .map(|index| empty_entry(701, index))
                .chain([lock_entry(701, 6, &committed)])
                .collect(),
            true,
        );
        publish_segment(
            &env,
            1001,
            &initial,
            vec![one_pc_entry(701, 7, &key(42, b"a"), b"original flush", 30)],
            true,
        );
        publish_segment(
            &env,
            1002,
            &initial,
            vec![custom_entry(701, 8, commit), custom_entry(701, 9, metadata)],
            true,
        );
        // Compaction outputs are deliberately absent from DFS. The original
        // flush inputs and both sides of the delayed record must survive.
        publish_segment(
            &env,
            1003,
            &initial,
            vec![
                one_pc_entry(701, 10, &key(42, b"a"), b"tail", 40),
                lock_entry(701, 11, &pending),
                custom_entry(701, 12, compact),
                custom_entry(701, 13, rejected_ingest),
            ],
            true,
        );
        let selected = initial
            .iter()
            .filter(|cs| cs.shard_id != 1203)
            .collect::<Vec<_>>();
        let mut cluster = env.cluster(42, selected.iter().copied(), "original-flush");
        let mut input = RaftGroupBackupMeta::default();
        input.regions = selected
            .iter()
            .map(|cs| snapshot_export(cs, if cs.shard_id == 701 { 13 } else { 0 }))
            .collect();
        let downloader = SegmentDownloader::new(env.dfs.clone(), &input, Arc::new(TestReporter));
        let blocks = env
            .dfs
            .get_runtime()
            .block_on(downloader.discover(input.mut_regions(), 2))
            .unwrap();
        let engine = cluster.get_kvengine();
        let metas = env
            .dfs
            .get_runtime()
            .block_on(replay_backup(
                input,
                engine.clone(),
                env.dfs.as_ref(),
                2,
                blocks,
            ))
            .unwrap();
        let replayed = metas.iter().find(|meta| meta.id == 701).unwrap();
        assert_eq!(replayed.data_sequence, 7);
        assert_eq!(replayed.all_files().len(), files.len());
        assert!(
            files
                .iter()
                .all(|file| replayed.all_files().contains_key(&file.id))
        );
        // The shared restore flush must persist the tail before the engine closes.
        cluster.update_shard_metas_before_flush(metas);
        cluster
            .flush_shards(std::time::Duration::from_secs(30))
            .unwrap();
        let mut snapshots = selected
            .iter()
            .map(|cs| cluster.get_shard(cs.shard_id).unwrap().meta.to_change_set())
            .collect::<Vec<_>>();
        snapshots.extend(initial.iter().filter(|cs| cs.shard_id == 1203).cloned());
        drop(engine);
        drop(cluster);
        let mut expected = SnapshotTestData::default();
        expected.put(&key(42, b"a"), 30, b"original flush");
        expected.put(&key(42, b"a"), 40, b"tail");
        expected.put(&committed.primary, 35, b"committed before flush record");
        expected.lock(&pending.primary, &pending.to_bytes());
        env.verify_cluster(&snapshots, &expected, "original-flush-result");
    }

    #[test]
    fn test_replay_returns_apply_error_while_source_is_pending() {
        let (data, mut file) = encoded_data_file(0, vec![empty_entry(10, 2)]);
        // The archive directory advertises a prefix omitted from its payload.
        // The worker must report that hole even while metadata is pending.
        file.region_blocks[0].first_index = 1;
        let error = replay_test_regions(&[2], data, file).unwrap_err();
        assert!(error.to_string().contains("index hole"));
    }

    #[test]
    fn test_replay_returns_decode_error_while_source_is_pending() {
        let data = Bytes::from_static(b"bad");
        let mut file = RaftEntrySegmentDataFile::default();
        file.compression_type = rfengine::CompressionType::Lz4Compression.to();
        file.region_blocks.push(RaftEntrySegmentRegionBlock {
            region_id: 10,
            first_index: 1,
            last_index: 1,
            compressed_length: data.len() as u64,
            ..Default::default()
        });
        // Selecting and dispatching compressed bytes does not decode them.
        let error = replay_test_regions(&[1], data, file).unwrap_err();
        assert!(matches!(
            error,
            Error::RaftGroupBackup(RaftGroupBackupError::Decode { .. })
        ));
    }
}
