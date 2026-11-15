// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Initializes raft-log backup replay and joins the shared restore pipeline.

use std::{fs, path::PathBuf, sync::Arc};

use api_version::ApiV2;
use cloud_encryption::MasterKey;
use futures::{
    Stream, StreamExt, TryStreamExt,
    stream::{FusedStream, FuturesOrdered},
};
use kvengine::{Engine, ShardMeta, dfs::Dfs};
use pd_client::{PdClient, pd_control::PdControl};
use rfenginepb::RaftLogBackupMeta;
use rfstore::store::raft_log_backup::format::ENTRY_TYPE_ORDINARY;
use tempfile::Builder as TempDirBuilder;
use tokio::runtime::Runtime;

use super::{
    manifest::load_backup_meta,
    replay::{ReplaySession, validate_export},
    source::{BlockRead, SegmentDownloader},
};
use crate::{
    error::{Error, RaftLogBackupError, Result},
    limiter::ThroughputLimiter,
    region_scan::keyspace_region_range,
    restore::RestoreConfig,
    restore_keyspace::{
        BackupCluster, ReportRestoreStepTrait, RestoreStep, RestoredKeyspace,
        resolve_flush_and_restore_cluster, resolve_master_key,
    },
};

/// Shared infrastructure required to restore a raft-log backup.
pub struct RestoreContext {
    pub dfs: Arc<dyn Dfs>,
    pub config: RestoreConfig,
    pub pd_client: Arc<dyn PdClient>,
    pub pd_control: Option<PdControl>,
    pub master_key: Option<MasterKey>,
    pub limiter: Option<Arc<ThroughputLimiter>>,
}

/// Restores one keyspace from a self-contained raft-log backup meta.
///
/// Raft log replay uses the restore cluster's KVEngine. Lock resolution,
/// final flush, region alignment, snapshot delivery, and file retention are
/// shared with normal native BR restoration.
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
                .prefix("raft-log-backup-restore")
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
        context.config.raft_log_backup_prefetch,
    ))?;
    let snapshots = backup_meta
        .regions
        .iter()
        .map(|region_meta| validate_export(region_meta).map(|(_, meta)| meta.to_change_set()))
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

    reporter.report_step(RestoreStep::ReplayRaftLogBackup);
    let metas = context.dfs.get_runtime().block_on(replay_backup(
        backup_meta,
        cluster.get_kvengine(),
        context.dfs.as_ref(),
        context.config.raft_log_backup_prefetch,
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
pub(super) async fn replay_backup(
    mut backup_meta: RaftLogBackupMeta,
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
    let preprocess_start = tikv_util::time::Instant::now();
    let mut ordinary = Vec::new();
    let preprocess = blocks.try_filter_map(|block| {
        let selected = if block.entry_type() == ENTRY_TYPE_ORDINARY {
            ordinary.push(block);
            None
        } else {
            Some(block)
        };
        futures::future::ready(Ok(selected))
    });
    drive_replay(
        preprocess,
        dfs,
        &mut session,
        file_concurrency,
        ReplaySession::submit_preprocess,
    )
    .await?;
    tikv_util::info!("raft-log backup preprocessing finished";
        "duration_seconds" => preprocess_start.saturating_elapsed_secs(),
        "deferred_blocks" => ordinary.len());
    let snapshot_start = tikv_util::time::Instant::now();
    session.begin_tail().await?;
    tikv_util::info!("raft-log backup tail snapshots loaded";
        "duration_seconds" => snapshot_start.saturating_elapsed_secs());
    let tail_start = tikv_util::time::Instant::now();
    let tail = super::source::order_tail_blocks(
        ordinary,
        session
            .regions()
            .map(|progress| (progress.region_meta.region_id, progress.consumed_index))
            .collect(),
    );
    drive_replay(
        tail,
        dfs,
        &mut session,
        file_concurrency,
        ReplaySession::submit_tail,
    )
    .await?;
    session.finish_tail().await?;
    tikv_util::info!("raft-log backup tail replay finished";
        "duration_seconds" => tail_start.saturating_elapsed_secs());
    session
        .regions()
        .map(|progress| {
            let state = progress.region_meta.get_state();
            if progress.consumed_index < state.exported_index {
                return Err(RaftLogBackupError::IncompleteBackup(format!(
                    "Region {} is incomplete: consumed index {}, exported index {}",
                    progress.region_meta.region_id, progress.consumed_index, state.exported_index,
                ))
                .into());
            }
            validate_export(&progress.region_meta).map(|(_, meta)| meta)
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
    submit: fn(&mut ReplaySession, super::source::ReplayBatch) -> Result<super::replay::BatchId>,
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
                submit(session, downloaded?)?;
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
    use std::{
        ops::{Deref, DerefMut},
        sync::Arc,
    };

    use api_version::ApiV2;
    use cloud_encryption::MasterKey;
    use kvengine::{
        ShardMeta,
        dfs::{FileType, new_dfs_from_config},
        test_engine::{SnapshotTestData, new_initial_cs, new_test_lock},
    };
    use kvenginepb::ChangeSet;
    use rfstore::store::{TERM_KEY, raft_log_backup::testing::history::History};
    use rstest::rstest;
    use test_cloud_server::oss::{ObjectStorageService, prepare_dfs};
    use test_pd_client::TestPdClient;

    use crate::{
        raft_log_backup::{
            RestoreContext,
            testing::{
                restore::{ReplayArchive, ReplayResult},
                snapshot::SnapshotEnvironment,
            },
        },
        restore::RestoreConfig,
    };

    struct ReplayCase {
        archive: ReplayFixture,
        expected: SnapshotTestData,
        check: Box<dyn FnOnce(&ReplayFixture, &ReplayResult)>,
    }

    #[rstest]
    #[case::snapshot_already_complete(snapshot_already_complete)]
    #[case::writes_and_txn_files(writes_and_txn_files)]
    #[case::delayed_flush_and_rejected_ingest(delayed_flush_and_rejected_ingest)]
    #[case::ingest_after_major_compaction(|| ingest_entries(true))]
    #[case::ingest_without_rewrite(|| ingest_entries(false))]
    fn test_replay_restores_entry_types(
        #[case] input: fn() -> ReplayCase,
        #[values(1, 3)] concurrency: usize,
    ) {
        let case = input();
        let output = case.archive.replay(concurrency).unwrap();
        case.archive.verify(&output.snapshots, &case.expected);
        (case.check)(&case.archive, &output);
    }

    fn writes_and_txn_files() -> ReplayCase {
        let mut initial = SnapshotTestData::default();
        initial.put(&key(42, b"a"), 10, b"old a");
        initial.put(&key(42, b"b"), 12, b"deleted later");
        initial.put(&key(42, b"n"), 14, b"old n");
        initial.put(&key(42, b"z"), 16, b"untouched");
        let initial_lock = new_test_lock(&key(42, b"c"), 18, b"initial pending");
        initial.lock(&key(42, b"c"), &initial_lock.to_bytes());
        let mut archive = replay_archive(&initial);
        let mut expected = initial.clone();
        expected.put(&key(42, b"a"), 30, b"new a");
        expected.delete(&key(42, b"b"), 32);
        let pending = new_test_lock(&key(42, b"k"), 40, b"pending");
        expected.lock(&key(42, b"k"), &pending.to_bytes());
        let mut chunk_lock = new_test_lock(&key(7, b"x"), 40, b"chunk value");
        chunk_lock.is_txn_file = true;
        expected.lock(&key(7, b"x"), &chunk_lock.to_bytes());

        archive.publish(
            1001,
            [
                history(701, 6).put(&key(42, b"a"), b"new a", 29..30),
                history(907, 6).put(&key(42, b"n"), b"already complete poison", 93..94),
            ],
        );
        // Earlier publications can start at later Raft indexes. Complete archive
        // objects let us observe that duplicates and out-of-range blocks stay unread.
        archive.publish(400, [history(701, 8).lock(&pending).empty(1)]);
        archive.publish(500, [history(701, 1).empty(5)]);
        archive.publish(600, [history(701, 11).empty(2)]);
        for (segment, first, count) in [(440, 9, 1), (450, 7, 2), (470, 8, 1), (3001, 8, 3)] {
            archive.publish(segment, [history(1203, first).empty(count)]);
        }
        archive.publish(460, [history(1203, 8).empty(2)]);
        let chunk_reference = archive.txn_file(900_001, &chunk_lock);
        // Committed duplicate entries agree; past-target poison stays unapplied.
        // The other keyspace contains only chunk-backed locks, without SSTs.
        archive.publish(
            2003,
            [
                history(701, 6)
                    .put(&key(42, b"a"), b"new a", 29..30)
                    .put(&key(42, b"b"), b"", 31..32)
                    .lock(&pending)
                    .empty(1)
                    .put(&key(42, b"a"), b"past target poison", 91..92),
                history(1203, 1)
                    .empty(5)
                    .txn_file(&chunk_reference)
                    .empty(1),
            ],
        );

        archive.replay_to(&[(701, 9), (907, 5), (1203, 9)]);
        // Snapshot ordinals differ from both Region order and Raft indexes.
        archive.archive_snapshots(3003, &[1203, 907, 701]);
        ReplayCase {
            archive,
            expected,
            check: Box::new(|archive, _| {
                for segment in [400, 500, 600, 440, 450, 470, 3001] {
                    archive.assert_data_unread(segment);
                }
            }),
        }
    }

    fn delayed_flush_and_rejected_ingest() -> ReplayCase {
        let mut archive = replay_archive(&SnapshotTestData::default());
        let mut flushed = SnapshotTestData::default();
        flushed.put(&key(42, b"a"), 30, b"original flush");
        let committed = new_test_lock(&key(42, b"b"), 20, b"committed before flush record");
        flushed.lock(&committed.primary, &committed.to_bytes());
        let source = archive.env.materialize_at(&flushed, 7);
        let source_shard = source.iter().find(|cs| cs.shard_id == 701).unwrap();
        let files = source_shard.get_snapshot().get_l0_creates();
        let mut flush = kvengine::new_change_set(701, 1);
        flush.mut_flush().version = source_shard.get_snapshot().base_version + 7;
        flush.mut_flush().max_ts = 30;
        flush.mut_flush().l0_creates = files.to_vec().into();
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
        // The source layout rejects this ingest because it overlaps the
        // compaction output. The retained-input layout contains only L0s, so
        // checking it alone would lose the source's rejection. Neither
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

        // Split the flushed memtable's writes across archive batches. Model a
        // hard-limit switch after the write at 7; its flush record arrives in
        // a later batch after a commit to the new memtable.
        archive.publish(1000, [history(701, 1).empty(5).lock(&committed)]);
        archive.publish(
            1001,
            [history(701, 7).put(&key(42, b"a"), b"original flush", 29..30)],
        );
        archive.publish(
            1002,
            [history(701, 8)
                .commit(&committed.primary, 35)
                .change_set(&flush)],
        );
        // Original flush inputs remain usable after compaction outputs are collected.
        archive.publish(
            1003,
            [history(701, 10)
                .put(&key(42, b"a"), b"tail", 39..40)
                .lock(&pending)
                .change_set(&compaction)
                .change_set(&ingest)],
        );
        archive.replay_to(&[(701, 13)]);
        let mut expected = SnapshotTestData::default();
        expected.put(&key(42, b"a"), 30, b"original flush");
        expected.put(&key(42, b"a"), 40, b"tail");
        expected.put(&committed.primary, 35, b"committed before flush record");
        expected.lock(&pending.primary, &pending.to_bytes());
        let file_ids = files.iter().map(|file| file.id).collect::<Vec<_>>();
        ReplayCase {
            archive,
            expected,
            check: Box::new(move |archive, output| {
                // Flush-covered writes need only their metadata publication.
                archive.assert_data_unread(1000);
                archive.assert_data_unread(1001);
                let meta = output
                    .before_flush
                    .iter()
                    .find(|meta| meta.id == 701)
                    .unwrap();
                assert_eq!(meta.data_sequence, 7);
                assert_eq!(meta.all_files().len(), file_ids.len());
                assert!(file_ids.iter().all(|id| meta.all_files().contains_key(id)));
            }),
        }
    }

    fn ingest_entries(major_compaction: bool) -> ReplayCase {
        use kvengine::{
            UserMeta, WRITE_CF,
            dfs::Options,
            table::{ChecksumType, InnerKey, NO_COMPRESSION, Value, sstable::Builder},
            util::new_table_create_pb,
        };

        let mut fixture = replay_archive(&SnapshotTestData::default());
        let env = &mut fixture.archive.env;
        env.snapshots.retain(|cs| cs.shard_id == 701);
        let outer_key = key(42, b"a");
        let dfs = env.dfs.clone();
        let write_sst = |id, level, versions: &[(u64, &[u8])]| {
            let mut builder = Builder::new(id, 4096, NO_COMPRESSION, 0, ChecksumType::Crc32c, None);
            for &(ts, value) in versions {
                let encoded = Value::encode_buf(0, &UserMeta::new(ts, ts).to_array(), ts, value);
                builder
                    .add(
                        InnerKey::from_outer_key(&outer_key),
                        &Value::decode(&encoded),
                        None,
                    )
                    .unwrap();
            }
            let mut bytes = Vec::new();
            let table = builder.finish(0, &mut bytes).unwrap();
            dfs.get_runtime()
                .block_on(dfs.create(id, bytes.into(), Options::default()))
                .unwrap();
            new_table_create_pb(
                id,
                level,
                WRITE_CF as i32,
                table.smallest,
                table.biggest,
                table.meta_offset,
            )
        };

        // Real load-data ingest can produce this history: three successive SSTs
        // covering the same keys land in L3, L2 and L1, at increasing commit_ts.
        // Freeze the initial snapshot here, with all three values equal to old.
        let initial_versions = if major_compaction {
            &[(900_001, 3, 10), (900_002, 2, 20), (900_003, 1, 30)][..]
        } else {
            &[(900_001, 3, 10)][..]
        };
        let initial_files = initial_versions
            .iter()
            .map(|&(id, level, ts)| write_sst(id, level, &[(ts, b"old")]))
            .collect::<Vec<_>>();
        let newest = write_sst(900_005, 2, &[(40, b"new")]);

        // A fourth overlapping ingest would need L0. Its regular SST format
        // cannot be ingested there, so the leader requests major compaction and
        // returns ServerIsBusy. Compaction replaces the old L1/L2/L3 inputs with
        // one L3 output; retry then accepts the newer value at L2.
        let mut ingest = kvengine::new_change_set(701, 1);
        ingest.mut_ingest_files().max_ts = 40;
        ingest.mut_ingest_files().mut_table_creates().push(newest);

        let mut expected = SnapshotTestData::default();
        for &(_, _, ts) in initial_versions {
            expected.put(&outer_key, ts, b"old");
        }
        expected.put(&outer_key, 40, b"new");

        let prefix = if major_compaction {
            let mut compact_request = kvengine::new_change_set(701, 1);
            compact_request.set_property_key(kvengine::MANUAL_MAJOR_COMPACTION.to_owned());
            compact_request.set_property_value(kvengine::MANUAL_MAJOR_COMPACTION_ENABLE.to_vec());
            let mut compaction = kvengine::new_change_set(701, 1);
            let changes = compaction.mut_major_compaction().mut_sstable_change();
            changes.table_deletes = initial_files
                .iter()
                .map(|file| kvenginepb::TableDelete {
                    id: file.id,
                    level: file.level,
                    cf: file.cf,
                    ..Default::default()
                })
                .collect();
            changes.mut_table_creates().push(write_sst(
                900_004,
                3,
                &[(30, b"old"), (20, b"old"), (10, b"old")],
            ));
            history(701, 6)
                .change_set(&compact_request)
                .change_set(&compaction)
        } else {
            history(701, 6).empty(2)
        };
        env.snapshots[0].set_sequence(5);
        let initial = env.snapshots[0].mut_snapshot();
        initial.outer_end = ApiV2::get_keyspace_range_by_id(42).1;
        initial.data_sequence = 5;
        initial.table_creates = initial_files.into();
        initial.max_ts = initial_versions.last().unwrap().2;
        fixture.archive = ReplayArchive::new(
            fixture.archive.env,
            100_000..,
            rfengine::CompressionType::Lz4Compression,
        );
        fixture.publish(1000, [prefix.change_set(&ingest)]);
        fixture.replay_to(&[(701, 8)]);

        ReplayCase {
            archive: fixture,
            expected,
            check: Box::new(move |archive, output| {
                let meta = &output.before_flush[0];
                assert_eq!(meta.data_sequence, 5);
                if major_compaction {
                    // Retained L1 inputs force the source-accepted L2 ingest into L0.
                    let rewritten_id = meta.to_change_set().get_snapshot().get_l0_creates()[0].id;
                    assert_ne!(rewritten_id, 900_005);
                    // The rewrite preserves the full data/index prefix byte-for-byte.
                    archive.env.dfs.get_runtime().block_on(async {
                        let original = dfs.read_file(900_005, Options::default()).await.unwrap();
                        let rewritten = dfs
                            .read_file(rewritten_id, Options::default())
                            .await
                            .unwrap();
                        let mut footer = kvengine::table::sstable::Footer::default();
                        footer.unmarshal(
                            &original[original.len() - kvengine::table::sstable::FOOTER_SIZE..],
                        );
                        let end = footer.properties_offset as usize;
                        assert_eq!(&rewritten[..end], &original[..end]);
                    });
                } else {
                    assert_eq!(meta.all_files().len(), 2);
                    assert!(meta.all_files().contains_key(&900_001));
                    assert!(meta.all_files().contains_key(&900_005));
                }
                let cluster = archive.env.cluster(42, &output.snapshots, "point-get");
                let engine = cluster.get_kvengine();
                // Restore eagerly loads LOCK_CF; load all CFs for the online point-get path.
                engine
                    .load_unloaded_tables(701, 1, false, file_system::IoType::Import)
                    .unwrap();
                let shard = engine.get_shard(701).unwrap();
                let snap = shard.try_new_snap_access().unwrap();
                archive.env.dfs.get_runtime().block_on(async {
                    let item = snap.get_async(WRITE_CF, &outer_key, u64::MAX).await;
                    assert_eq!(item.version, 40);
                    assert_eq!(item.get_value(), b"new");
                });
            }),
        }
    }

    struct ReplayFixture {
        archive: ReplayArchive,
        oss: ObjectStorageService,
        _path: tempfile::TempDir,
    }
    impl Deref for ReplayFixture {
        type Target = ReplayArchive;
        fn deref(&self) -> &ReplayArchive {
            &self.archive
        }
    }
    impl DerefMut for ReplayFixture {
        fn deref_mut(&mut self) -> &mut ReplayArchive {
            &mut self.archive
        }
    }
    impl ReplayFixture {
        fn verify(&self, snapshots: &[ChangeSet], data: &SnapshotTestData) {
            data.verify_snapshots(
                self.env.dfs.clone(),
                self.env.master_key.clone().unwrap(),
                snapshots,
            );
        }

        fn assert_data_unread(&self, segment: u64) {
            for &id in self.segments(segment) {
                assert_eq!(
                    self.oss.read_bytes_stats_for_path(
                        &self.env.dfs.file_key(id, FileType::RaftLogSegment)
                    ),
                    0
                );
            }
        }
        fn txn_file(&self, chunk_id: u64, lock: &txn_types::Lock) -> kvenginepb::TxnFileRef {
            txn_file(&self.env, chunk_id, lock)
        }
    }
    fn replay_archive(data: &SnapshotTestData) -> ReplayFixture {
        test_util::init_log_for_test();
        let (path, oss, config) = prepare_dfs("snapshot-dataset");
        let mut env = SnapshotEnvironment {
            context: RestoreContext {
                dfs: new_dfs_from_config(config),
                config: RestoreConfig::default(),
                pd_client: Arc::new(TestPdClient::new(1, false)),
                pd_control: None,
                master_key: Some(MasterKey::new(&[1; 32])),
                limiter: None,
            },
            path: path.path().to_owned(),
            snapshots: empty_snapshots(),
            cluster_id: 1,
            backup_ts: 100,
            flush_timeout: std::time::Duration::from_secs(30),
        };
        env.snapshots = env.materialize_at(data, 5);
        ReplayFixture {
            archive: ReplayArchive::new(env, 100_000.., rfengine::CompressionType::Lz4Compression),
            oss,
            _path: path,
        }
    }

    /// An outer key in a non-default keyspace.
    pub fn key(keyspace: u32, suffix: &[u8]) -> Vec<u8> {
        let mut key = ApiV2::get_keyspace_range_by_id(keyspace).0;
        key.extend_from_slice(suffix);
        key
    }

    /// Two adjacent shards and a separate keyspace; identities intentionally
    /// differ from keyspace IDs so routing cannot rely on their numerical
    /// coincidence.
    fn empty_snapshots() -> Vec<ChangeSet> {
        [
            (701, 42, &b""[..], &b"m"[..]),
            (907, 42, &b"m"[..], &b""[..]),
            (1203, 7, &b""[..], &b""[..]),
        ]
        .into_iter()
        .map(|(id, keyspace, start, end)| {
            let mut cs = new_initial_cs(false);
            cs.shard_id = id;
            cs.mut_snapshot().mut_properties().shard_id = id;
            cs.mut_snapshot().outer_start = key(keyspace, start);
            cs.mut_snapshot().outer_end = if end.is_empty() {
                ApiV2::get_keyspace_range_by_id(keyspace).1
            } else {
                key(keyspace, end)
            };
            let mut meta = ShardMeta::new(0, &cs);
            meta.set_property(TERM_KEY, &1_u64.to_le_bytes());
            meta.to_change_set()
        })
        .collect()
    }

    fn txn_file(
        env: &SnapshotEnvironment,
        chunk_id: u64,
        lock: &txn_types::Lock,
    ) -> kvenginepb::TxnFileRef {
        use kvengine::{
            dfs::{FileType, Options},
            table::{InnerKey, OP_PUT, PessimisticAction, TXN_FILE_FORMAT_V2, TxnChunkBuilder},
        };

        let mut chunk = TxnChunkBuilder::new(chunk_id, 4096, None, TXN_FILE_FORMAT_V2);
        chunk
            .add_entry(
                InnerKey::from_outer_key(&lock.primary),
                OP_PUT,
                PessimisticAction::SkipCheck,
                lock.short_value.as_ref().unwrap(),
            )
            .unwrap();
        let mut data = Vec::new();
        chunk.finish(&mut data).unwrap();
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
        txn_file
    }

    fn snapshot_already_complete() -> ReplayCase {
        let mut data = SnapshotTestData::default();
        data.put(&key(42, b"a"), 10, b"old");
        data.put(&key(42, b"a"), 30, b"new");
        data.put(&key(42, b"b"), 10, b"deleted later");
        data.delete(&key(42, b"b"), 20);
        data.put(&key(42, b"z"), 15, b"other shard");
        data.put(&key(7, b"x"), 25, b"other keyspace");
        let lock = new_test_lock(&key(42, b"k"), 40, b"uncommitted");
        data.lock(&key(42, b"k"), &lock.to_bytes());
        ReplayCase {
            archive: replay_archive(&data),
            expected: data,
            check: Box::new(|_, _| {}),
        }
    }

    fn history(region: u64, index: u64) -> History {
        let mut metadata = kvproto::metapb::Region::default();
        metadata.id = region;
        metadata.mut_region_epoch().version = 1;
        History::new(&metadata, index, 1)
    }
}
