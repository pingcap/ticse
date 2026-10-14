// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashMap, future::Future, sync::Arc};

use futures::{
    Stream, StreamExt, TryFutureExt, TryStreamExt,
    channel::{mpsc, oneshot},
    future::pending,
    stream::{FuturesOrdered, FuturesUnordered},
};
use kvengine::ShardMeta;
use kvproto::metapb;
use raft::eraftpb;
use rfenginepb::{CommittedLogBackupMeta, InitialSnapshot, RegionExport, RegionExportState};
use rfstore::store::{
    CommittedLogReplayTarget, CommittedLogReplayer, peer_storage::decode_snap_data,
    raft_group_backup::format::RaftEntrySegmentBlock, replay_committed_logs,
};
use tokio::runtime::Runtime;

use super::{
    COMMITTED_LOG_SHARD_META_ENGINE_ID, committed_log_error,
    manifest::region_export_matches_region,
    segment_trace::{ReplayBatch, SegmentObjectTrace},
};
use crate::{error::Result, restore_keyspace::CommittedLogInitialSnapshotShard};

struct ReplayRegion {
    target: RegionExportState,
    initial_snapshot: CommittedLogInitialSnapshotShard,
}

impl ReplayRegion {
    fn new(mut export: RegionExport) -> Result<Self> {
        let region_id = export.region_id;
        if !export.has_state() {
            return Err(committed_log_error(format!(
                "region {region_id} has no export state"
            )));
        }
        let target = export.take_state();
        if !target.has_initial_snapshot() {
            return Err(committed_log_error(format!(
                "region {region_id} has no initial_snapshot"
            )));
        }
        let initial_snapshot = target.get_initial_snapshot().clone();
        if initial_snapshot.index > target.exported_index {
            return Err(committed_log_error(format!(
                "region {region_id} has a mismatched initial_snapshot"
            )));
        }
        let initial_snapshot = Self::load_initial_snapshot(&initial_snapshot)?;
        if !region_export_matches_region(&export, &initial_snapshot.region) {
            return Err(committed_log_error(format!(
                "region {region_id} has mismatched backup metadata"
            )));
        }
        if target.end_segment_id < target.base_segment_id {
            return Err(committed_log_error(format!(
                "region {} has no segment for indexes {} through {}",
                region_id,
                target.get_initial_snapshot().index.saturating_add(1),
                target.exported_index
            )));
        }
        Ok(Self {
            target,
            initial_snapshot,
        })
    }

    fn load_initial_snapshot(
        initial_snapshot: &InitialSnapshot,
    ) -> Result<CommittedLogInitialSnapshotShard> {
        let (region, change_set) = decode_snap_data(&initial_snapshot.snapshot_data)
            .map_err(|err| committed_log_error(format!("invalid initial_snapshot: {err}")))?;
        let mut meta = ShardMeta::new(COMMITTED_LOG_SHARD_META_ENGINE_ID, &change_set);

        // The exporter waits for an initial-flushed shard and archives its complete
        // current snapshot. Its lineage parent is only needed to reconstruct an
        // unflushed child in the source engine. Keeping that parent in the synthetic
        // restore shard would make recovery look for historical epoch state that is
        // outside this region's self-contained initial_snapshot.
        meta.parent = None;
        Ok(CommittedLogInitialSnapshotShard {
            region,
            change_set: meta.to_change_set(),
        })
    }
}

/// Validated initial_snapshots and log boundaries for the selected Regions.
pub(super) struct SegmentReplayPlan {
    regions: HashMap<u64, ReplayRegion>,
}

impl SegmentReplayPlan {
    /// Validates each Region's export state and decodes its initial_snapshot.
    pub(super) fn new(meta: &CommittedLogBackupMeta) -> Result<Self> {
        let mut regions = HashMap::with_capacity(meta.regions.len());
        for export in meta.regions.iter().cloned() {
            let region_id = export.region_id;
            let replay = ReplayRegion::new(export)?;
            regions.insert(region_id, replay);
        }
        Ok(Self { regions })
    }

    /// Returns the initial_snapshots used to initialize the restore-side
    /// KVEngine.
    pub(super) fn initial_snapshots(
        &self,
    ) -> impl Iterator<Item = &CommittedLogInitialSnapshotShard> {
        self.regions.values().map(|region| &region.initial_snapshot)
    }

    /// Returns Regions whose exported logs extend beyond their
    /// initial_snapshot.
    pub(super) fn shards_need_flush(&self) -> Vec<u64> {
        self.regions
            .values()
            .filter(|region| {
                region.target.get_initial_snapshot().index < region.target.exported_index
            })
            .map(|region| region.initial_snapshot.region.id)
            .collect()
    }

    /// Creates independently owned replay state for each Region.
    pub(super) fn start(
        self,
        engine: kvengine::Engine,
        concurrency: usize,
    ) -> Result<SegmentReplay> {
        let engine_id = engine.get_engine_id();
        let mut replayers = HashMap::with_capacity(self.regions.len());
        let mut ordered_regions = self.regions.into_iter().collect::<Vec<_>>();
        ordered_regions.sort_unstable_by_key(|(id, _)| *id);
        for (region_id, region) in ordered_regions {
            let shard_ver = region.initial_snapshot.region.get_region_epoch().version;
            let shard = engine.get_shard_with_ver(region_id, shard_ver)?;
            let meta = ShardMeta::new(engine_id, &region.initial_snapshot.change_set);
            let mut region_meta = region.initial_snapshot.region;
            let mut peer = metapb::Peer::default();
            peer.set_id(region_id);
            peer.set_store_id(engine_id);
            region_meta.set_peers(vec![peer].into());
            let target = CommittedLogReplayTarget::new(
                region_meta,
                shard,
                meta,
                region.target.exported_index,
            );
            let replay = CommittedLogReplayer::new(engine.clone(), target)?;
            replayers.insert(region_id, replay);
        }
        let concurrency = concurrency.max(1).min(replayers.len().max(1));
        Ok(SegmentReplay {
            engine,
            concurrency,
            replayers,
        })
    }
}

/// Resolves the replay pool limit from RECOVERY_CONCURRENCY or CPU count.
pub(super) fn recovery_concurrency() -> usize {
    std::env::var("RECOVERY_CONCURRENCY")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or_else(|| {
            (std::thread::available_parallelism().map_or(1, usize::from) * 8).min(64)
        })
        .max(1)
}

/// Replays Region batches in a pool owned by this restore invocation.
pub(super) struct SegmentReplay {
    engine: kvengine::Engine,
    concurrency: usize,
    replayers: HashMap<u64, CommittedLogReplayer>,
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

impl SegmentReplay {
    /// Returns whether any Region needs archived entries beyond its
    /// initial_snapshot.
    pub(super) fn requires_entries(&self) -> bool {
        self.replayers.values().any(|replay| !replay.is_complete())
    }

    /// Runs each Region once over its input stream. A single file window covers
    /// downloads, queued blocks, and apply, with independent Region progress.
    /// Restores containing only initial_snapshots do not poll the input stream.
    pub(super) fn run<F>(
        self,
        io_runtime: &Runtime,
        files: impl Stream<Item = Result<F>> + Send + 'static,
        file_concurrency: usize,
    ) -> Result<Vec<ShardMeta>>
    where
        F: Future<Output = Result<ReplayBatch>> + Send + 'static,
    {
        let read_input = self.requires_entries();
        io_runtime.block_on(async move {
            let mut senders = HashMap::new();
            let mut regions = Vec::with_capacity(self.replayers.len());
            for (region_id, replay) in self.replayers {
                let (sender, receiver) = mpsc::unbounded();
                if !replay.is_complete() {
                    senders.insert(region_id, sender);
                }
                regions.push((replay, region_entries(receiver)));
            }
            let dispatch = async move {
                if !read_input {
                    return Ok(());
                }
                Self::dispatch(files, senders, file_concurrency).await
            };
            let (metas, ()) = futures::try_join!(
                replay_committed_logs(self.engine, self.concurrency, regions)
                    .map_err(crate::error::Error::from),
                dispatch,
            )?;
            Ok(metas)
        })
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
                    applying.push(Self::dispatch_file(batch?, &senders).await);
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
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeMap,
        sync::{Arc, Mutex},
    };

    use api_version::ApiV2;
    use bytes::Bytes;
    use futures::{FutureExt, future::ready, stream};
    use kvengine::ShardRange;
    use kvproto::metapb::RegionEpoch;
    use protobuf::Message;
    use rfenginepb::{
        RaftEntryRecord, RaftEntrySegment, RaftEntrySegmentDataFile, RaftEntrySegmentRegionBlock,
    };
    use rfstore::store::{
        TERM_KEY, peer_storage::encode_snap_data,
        raft_group_backup::format::segment_data_file_blocks,
    };

    use super::*;
    use crate::{
        raft_group_backup::segment_trace::SegmentObjectTrace,
        region_scan::keyspace_region_range,
        restore_keyspace::{ReportRestoreStepTrait, RestoreStep},
    };

    #[derive(Default)]
    struct TestReporter {
        progress: Mutex<(u64, u64)>,
    }

    impl ReportRestoreStepTrait for TestReporter {
        fn report_step(&self, _step: RestoreStep) {}

        fn start_replay_segments(&self, total: u64) {
            *self.progress.lock().unwrap() = (0, total);
        }

        fn finish_replay_segment(&self) {
            self.progress.lock().unwrap().0 += 1;
        }
    }

    fn replay_fixture(exported_index: u64) -> CommittedLogBackupMeta {
        let keyspace_id = 42;
        let (raw_start_key, raw_end_key) = ApiV2::get_keyspace_range_by_id(keyspace_id);
        let (start_key, end_key) = keyspace_region_range(keyspace_id);
        let region_id = 7;
        let epoch_version = 9;
        let initial_snapshot_index = 5;
        let initial_snapshot_term = 3_u64;

        let mut region = metapb::Region::default();
        region.id = region_id;
        region.region_epoch = protobuf::SingularPtrField::some(RegionEpoch {
            version: epoch_version,
            ..Default::default()
        });
        region.start_key = start_key.clone();
        region.end_key = end_key.clone();

        let mut shard_meta = ShardMeta::default();
        shard_meta.engine_id = COMMITTED_LOG_SHARD_META_ENGINE_ID;
        shard_meta.id = region_id;
        shard_meta.ver = epoch_version;
        shard_meta.range = ShardRange::new(&raw_start_key, &raw_end_key);
        shard_meta.seq = initial_snapshot_index;
        shard_meta.data_sequence = initial_snapshot_index;
        shard_meta.set_property(TERM_KEY, &initial_snapshot_term.to_le_bytes());
        let mut parent_meta = shard_meta.clone();
        parent_meta.ver -= 1;
        shard_meta.parent = Some(Box::new(parent_meta));
        let snapshot_data = encode_snap_data(&region, &shard_meta.to_change_set());
        let mut initial_snapshot = InitialSnapshot::new();
        initial_snapshot.index = initial_snapshot_index;
        initial_snapshot.snapshot_data = snapshot_data.to_vec();

        let mut region_state = RegionExportState::new();
        region_state.base_segment_id = 10;
        region_state.end_segment_id = 12;
        region_state.exported_index = exported_index;
        region_state.set_initial_snapshot(initial_snapshot);
        let mut export = RegionExport::new();
        export.region_id = region_id;
        export.epoch_version = epoch_version;
        export.start_key = start_key;
        export.end_key = end_key;
        export.set_state(region_state);
        let mut backup_meta = CommittedLogBackupMeta::new();
        backup_meta.cluster_id = 1;
        backup_meta.regions.push(export);
        backup_meta
    }

    #[test]
    fn test_replay_plan_clears_parent_and_marks_delta_for_flush() {
        let meta = replay_fixture(8);
        let plan = SegmentReplayPlan::new(&meta).unwrap();
        let initial_snapshot = &plan.regions.get(&7).unwrap().initial_snapshot.change_set;
        assert_eq!(initial_snapshot.get_snapshot().get_data_sequence(), 5);
        assert!(!initial_snapshot.has_parent());
        assert_eq!(plan.shards_need_flush(), vec![7]);
    }

    #[test]
    fn test_replay_plan_accepts_initial_snapshot_only_region() {
        let mut meta = replay_fixture(5);
        meta.mut_regions()[0].mut_state().base_segment_id = 10;
        meta.mut_regions()[0].mut_state().end_segment_id = 10;
        let plan = SegmentReplayPlan::new(&meta).unwrap();
        assert!(plan.shards_need_flush().is_empty());
    }

    fn parallel_replay_fixture(
        counts: &[u64],
        concurrency: usize,
    ) -> (
        kvengine::test_engine::TestEngine,
        SegmentReplay,
        Arc<TestReporter>,
    ) {
        let (test_engine, _) = kvengine::test_engine::new_test_engine_default_options(false);
        let engine = &test_engine.engine;
        let mut regions = HashMap::new();
        for (offset, count) in counts.iter().enumerate() {
            let id = offset as u64 + 10;
            let mut cs = kvengine::test_engine::new_initial_cs(false);
            cs.set_shard_id(id);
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
            let mut region = metapb::Region::default();
            region.set_id(id);
            region.mut_region_epoch().set_version(1);
            let mut meta = ShardMeta::new(engine.get_engine_id(), &cs);
            meta.set_property(TERM_KEY, &1_u64.to_le_bytes());
            let mut target = RegionExportState::default();
            target.exported_index = *count;
            regions.insert(
                id,
                ReplayRegion {
                    target,
                    initial_snapshot: CommittedLogInitialSnapshotShard {
                        region,
                        change_set: meta.to_change_set(),
                    },
                },
            );
        }
        let reporter = Arc::new(TestReporter::default());
        let replay = SegmentReplayPlan { regions }
            .start(engine.clone(), concurrency)
            .unwrap();
        (test_engine, replay, reporter)
    }

    fn replay_inputs(
        batches: impl Stream<Item = Result<Vec<RaftEntryRecord>>> + Send + 'static,
        reporter: Arc<dyn ReportRestoreStepTrait>,
        total_segments: u64,
    ) -> impl Stream<Item = Result<impl Future<Output = Result<ReplayBatch>> + Send>> + Send {
        reporter.start_replay_segments(total_segments);
        batches.map_ok(move |entries| {
            let mut regions = BTreeMap::<u64, Vec<_>>::new();
            for entry in entries {
                regions.entry(entry.region_id).or_default().push(entry);
            }
            let mut file = RaftEntrySegmentDataFile::default();
            file.compression_type = rfengine::CompressionType::Lz4Compression.to();
            let mut data = Vec::new();
            for (region_id, entries) in regions {
                let mut segment = RaftEntrySegment::default();
                segment.version = 1;
                segment.entries = entries.into();
                segment.checksum = crc32c::crc32c(&segment.write_to_bytes().unwrap());
                let start = data.len();
                rfengine::compress_lz4(&segment.write_to_bytes().unwrap(), &mut data).unwrap();
                file.region_blocks.push(RaftEntrySegmentRegionBlock {
                    region_id,
                    compressed_offset: start as u64,
                    compressed_length: (data.len() - start) as u64,
                    ..Default::default()
                });
            }
            ready(Ok(compressed_replay_batch(
                data.into(),
                file,
                reporter.clone(),
            )))
        })
    }

    fn compressed_replay_batch(
        data: Bytes,
        file: RaftEntrySegmentDataFile,
        reporter: Arc<dyn ReportRestoreStepTrait>,
    ) -> ReplayBatch {
        let trace = Arc::new(SegmentObjectTrace::segment(
            0,
            0,
            0,
            "test segment",
            reporter,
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
        use rfstore::store::rlog::{CustomBuilder, CustomRaftLogType};
        let mut builder = CustomBuilder::new();
        builder.set_type(CustomRaftLogType::OnePc);
        for suffix in 0..4_u64 {
            let key = (index * 4 + suffix).to_be_bytes();
            builder.append_one_pc(&key, &[b'x'; 256], false, false, index, index + 1);
        }
        let mut request = kvproto::raft_cmdpb::RaftCmdRequest::default();
        request.mut_header().mut_region_epoch().set_version(1);
        request.set_custom_request(builder.build());
        let mut record = RaftEntryRecord::default();
        record.region_id = id;
        record.index = index;
        record.term = 1;
        record.data = request.write_to_bytes().unwrap();
        record
    }

    #[test]
    fn test_parallel_replay_preserves_order_and_reports_completed_segments() {
        for concurrency in [0, 1, 2, 8] {
            let (engine, replay, reporter) = parallel_replay_fixture(&[3, 2, 0], concurrency);
            assert_eq!(replay.replayers.len(), 3);
            let batches = replay_inputs(
                stream::iter([
                    Ok(vec![
                        write_record(10, 1),
                        write_record(11, 1),
                        write_record(10, 2),
                    ]),
                    Ok(vec![
                        write_record(10, 2),
                        write_record(11, 2),
                        write_record(10, 3),
                        write_record(99, 100),
                    ]),
                    // Already complete and duplicate records must be ignored.
                    Ok(vec![write_record(10, 100), write_record(11, 2)]),
                ]),
                reporter.clone(),
                3,
            );
            let metas = replay.run(engine.fs.get_runtime(), batches, 2).unwrap();
            assert_eq!(*reporter.progress.lock().unwrap(), (3, 3));
            assert_eq!(metas.len(), 3);
            for (id, count) in [(10, 3), (11, 2)] {
                let shard = engine.get_shard(id).unwrap();
                assert_eq!(shard.get_write_sequence(), count);
                let snap = shard.try_new_snap_access().unwrap();
                for index in 1..=count {
                    for suffix in 0..4 {
                        assert_eq!(
                            snap.get(
                                kvengine::WRITE_CF,
                                &(index * 4 + suffix).to_be_bytes(),
                                u64::MAX
                            )
                            .get_value(),
                            &[b'x'; 256]
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn test_parallel_replay_returns_hole_and_missing_tail_errors() {
        let (engine, replay, reporter) = parallel_replay_fixture(&[2, 2], 2);
        let batches = replay_inputs(
            async_stream::try_stream! {
                yield vec![write_record(10, 2)];
                for _ in 0..100 {
                    yield vec![write_record(10, 1)];
                }
            },
            reporter,
            101,
        );
        let error = replay.run(engine.fs.get_runtime(), batches, 2).unwrap_err();
        assert!(error.to_string().contains("index hole"));
        let (engine, replay, reporter) = parallel_replay_fixture(&[2, 2], 2);
        let batches = replay_inputs(
            stream::iter([Ok(vec![write_record(10, 1), write_record(11, 1)])]),
            reporter,
            1,
        );
        let error = replay.run(engine.fs.get_runtime(), batches, 2).unwrap_err();
        assert!(error.to_string().contains("incomplete"));
    }

    #[test]
    fn test_parallel_replay_preserves_source_error() {
        let (engine, replay, reporter) = parallel_replay_fixture(&[2, 2], 2);
        let batches = replay_inputs(
            stream::iter([
                Ok(vec![write_record(10, 1)]),
                Err(committed_log_error("test segment decode error")),
            ]),
            reporter.clone(),
            2,
        );
        let error = replay.run(engine.fs.get_runtime(), batches, 2).unwrap_err();
        assert!(error.to_string().contains("test segment decode error"));
    }

    #[test]
    fn test_dispatch_shares_file_limit_across_download_and_apply() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let reporter = Arc::new(TestReporter::default());
        let batches = replay_inputs(
            stream::iter([
                Ok(vec![write_record(10, 1), write_record(11, 1)]),
                Ok(vec![write_record(11, 2)]),
                Ok(vec![write_record(10, 2), write_record(11, 3)]),
            ]),
            reporter,
            3,
        );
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
            let dispatch = SegmentReplay::dispatch(files, senders, 2);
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
    fn test_file_is_released_after_all_regions_apply() {
        struct AppliedReporter {
            engine: kvengine::Engine,
            observed: Mutex<Vec<(u64, u64)>>,
        }

        impl ReportRestoreStepTrait for AppliedReporter {
            fn report_step(&self, _step: RestoreStep) {}

            fn finish_replay_segment(&self) {
                self.observed.lock().unwrap().push((
                    self.engine.get_shard(10).unwrap().get_write_sequence(),
                    self.engine.get_shard(11).unwrap().get_write_sequence(),
                ));
            }
        }

        let (engine, replay, _) = parallel_replay_fixture(&[1, 1], 2);
        let reporter = Arc::new(AppliedReporter {
            engine: engine.engine.clone(),
            observed: Mutex::new(Vec::new()),
        });
        let files = replay_inputs(
            stream::iter([Ok(vec![write_record(10, 1), write_record(11, 1)])]),
            reporter.clone(),
            1,
        );
        replay.run(engine.fs.get_runtime(), files, 1).unwrap();
        assert_eq!(*reporter.observed.lock().unwrap(), [(1, 1)]);
    }

    #[test]
    fn test_parallel_replay_does_not_poll_source_for_initial_snapshot_only_regions() {
        let (engine, replay, reporter) = parallel_replay_fixture(&[0, 0], 2);
        let batches = replay_inputs(
            stream::poll_fn(
                |_| -> std::task::Poll<Option<Result<Vec<RaftEntryRecord>>>> {
                    panic!("no log data needed")
                },
            ),
            reporter.clone(),
            0,
        );
        assert_eq!(
            replay
                .run(engine.fs.get_runtime(), batches, 2)
                .unwrap()
                .len(),
            2
        );
    }

    #[test]
    fn test_parallel_replay_returns_apply_error_while_source_is_pending() {
        let (engine, replay, reporter) = parallel_replay_fixture(&[2, 2], 2);
        let batches = replay_inputs(
            async_stream::try_stream! {
                yield vec![write_record(10, 2)];
                std::future::pending::<()>().await;
            },
            reporter,
            1,
        );
        let error = replay.run(engine.fs.get_runtime(), batches, 2).unwrap_err();
        assert!(error.to_string().contains("index hole"));
    }

    #[test]
    fn test_parallel_replay_returns_decode_error_while_source_is_pending() {
        let (engine, replay, reporter) = parallel_replay_fixture(&[1], 1);
        reporter.start_replay_segments(1);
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
        let batch = compressed_replay_batch(data, file, reporter);
        let batches = async_stream::try_stream! {
            yield ready(Ok(batch));
            std::future::pending::<()>().await;
        };
        let error = replay.run(engine.fs.get_runtime(), batches, 2).unwrap_err();
        assert!(error.to_string().contains("invalid segment data file 42"));
        assert_eq!(engine.get_shard(10).unwrap().get_write_sequence(), 0);
    }

    #[test]
    fn test_parallel_replay_keeps_metadata_after_region_completion() {
        let (engine, replay, reporter) = parallel_replay_fixture(&[2, 2], 1);
        let records = [10, 11].map(|id| {
            let mut cs = kvengine::new_change_set(id, 1);
            cs.set_property_key("replay-test".to_owned());
            cs.set_property_value(id.to_le_bytes().to_vec());
            let mut builder = rfstore::store::rlog::CustomBuilder::new();
            builder.set_change_set(&cs);
            let mut request = kvproto::raft_cmdpb::RaftCmdRequest::default();
            request.mut_header().mut_region_epoch().set_version(1);
            request.set_custom_request(builder.build());
            let mut record = write_record(id, 2);
            record.data = request.write_to_bytes().unwrap();
            record
        });
        let batches = replay_inputs(
            stream::iter([
                Ok(vec![write_record(10, 1), write_record(11, 1)]),
                Ok(records.into()),
            ]),
            reporter,
            2,
        );
        let mut metas = replay.run(engine.fs.get_runtime(), batches, 2).unwrap();
        metas.sort_by_key(|meta| meta.id);
        assert_eq!(metas.len(), 2);
        for (id, meta) in [10_u64, 11].into_iter().zip(metas) {
            assert_eq!(meta.id, id);
            assert_eq!(meta.seq, 2);
            assert_eq!(
                meta.get_property("replay-test").unwrap().as_ref(),
                &id.to_le_bytes()
            );
            assert_eq!(
                engine
                    .get_shard(id)
                    .unwrap()
                    .get_property("replay-test")
                    .unwrap()
                    .as_ref(),
                &id.to_le_bytes()
            );
        }
    }
}
