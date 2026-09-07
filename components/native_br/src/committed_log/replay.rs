// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::HashMap;

use api_version::ApiV2;
use engine_traits::GetObjectOptions;
use kvengine::{
    ShardMeta,
    dfs::{Dfs, FileType},
};
use kvproto::metapb;
use rfenginepb::{
    CommittedLogBackupMeta, RaftEntryRecord, RaftLogBaseline, RegionExport, RegionExportState,
};
use rfstore::store::{
    CommittedLogReplayTarget, CommittedLogReplayer,
    peer_storage::decode_snap_data,
    worker::raft_log_export::{
        RAFT_ENTRY_SEGMENT_OBJECT_PREFIX, decode_segment, decode_segment_data_file, restore_entry,
    },
};
use tokio::{
    runtime::Runtime,
    sync::{mpsc, watch},
    task::JoinSet,
};

use super::{
    COMMITTED_LOG_SHARD_META_ENGINE_ID, committed_log_error, region_export_matches_region,
    segment_id_from_object_key,
};
use crate::{
    error::{Error, Result},
    metrics::NATIVE_BR_COMMITTED_LOG_SEGMENT_PHYSICAL_BYTES,
    restore_keyspace::CommittedLogBaselineShard,
};

struct ReplayRegion {
    target: RegionExportState,
    baseline: CommittedLogBaselineShard,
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
        if !target.has_baseline() {
            return Err(committed_log_error(format!(
                "region {region_id} has no baseline"
            )));
        }
        let baseline = target.get_baseline().clone();
        if baseline.index > target.exported_index {
            return Err(committed_log_error(format!(
                "region {region_id} has a mismatched baseline"
            )));
        }
        let baseline = Self::load_baseline(&baseline)?;
        if !region_export_matches_region(&export, &baseline.region) {
            return Err(committed_log_error(format!(
                "region {region_id} has mismatched backup metadata"
            )));
        }
        if target.get_baseline().index < target.exported_index
            && (target.base_segment_id == 0 || target.end_segment_id < target.base_segment_id)
        {
            return Err(committed_log_error(format!(
                "region {} has no segment for indexes {} through {}",
                region_id,
                target.get_baseline().index.saturating_add(1),
                target.exported_index
            )));
        }
        Ok(Self { target, baseline })
    }

    fn load_baseline(baseline: &RaftLogBaseline) -> Result<CommittedLogBaselineShard> {
        let (region, change_set) = decode_snap_data(&baseline.snapshot_data)
            .map_err(|err| committed_log_error(format!("invalid baseline snapshot: {err}")))?;
        let mut meta = ShardMeta::new(COMMITTED_LOG_SHARD_META_ENGINE_ID, &change_set);

        // The exporter waits for an initial-flushed shard and archives its complete
        // current snapshot. Its lineage parent is only needed to reconstruct an
        // unflushed child in the source engine. Keeping that parent in the synthetic
        // restore shard would make recovery look for historical epoch state that is
        // outside this region's self-contained baseline.
        meta.parent = None;
        Ok(CommittedLogBaselineShard {
            region,
            change_set: meta.to_change_set(),
        })
    }
}

/// Validated snapshot baselines and log boundaries for the selected Regions.
pub(super) struct SegmentReplayPlan {
    regions: HashMap<u64, ReplayRegion>,
}

impl SegmentReplayPlan {
    /// Validates each Region's export state and decodes its baseline.
    pub(super) fn new(meta: &CommittedLogBackupMeta) -> Result<Self> {
        let mut regions = HashMap::with_capacity(meta.regions.len());
        for export in meta.regions.iter().cloned() {
            let region_id = export.region_id;
            let replay = ReplayRegion::new(export)?;
            regions.insert(region_id, replay);
        }
        Ok(Self { regions })
    }

    /// Returns the baselines used to initialize the restore-side KVEngine.
    pub(super) fn baselines(&self) -> impl Iterator<Item = &CommittedLogBaselineShard> {
        self.regions.values().map(|region| &region.baseline)
    }

    /// Returns Regions whose exported logs extend beyond their baseline.
    pub(super) fn shards_need_flush(&self) -> Vec<u64> {
        self.regions
            .values()
            .filter(|region| region.target.get_baseline().index < region.target.exported_index)
            .map(|region| region.baseline.region.id)
            .collect()
    }

    /// Assigns sorted Region IDs round-robin to fixed replay groups.
    pub(super) fn start(
        self,
        engine: kvengine::Engine,
        concurrency: usize,
    ) -> Result<SegmentReplay> {
        let engine_id = engine.get_engine_id();
        let mut regions = HashMap::with_capacity(self.regions.len());
        let worker_count = concurrency.max(1).min(self.regions.len());
        let mut targets = (0..worker_count).map(|_| Vec::new()).collect::<Vec<_>>();
        let mut ordered_regions = self.regions.into_iter().collect::<Vec<_>>();
        ordered_regions.sort_unstable_by_key(|(id, _)| *id);
        for (offset, (region_id, region)) in ordered_regions.into_iter().enumerate() {
            let shard_ver = region.baseline.region.get_region_epoch().version;
            let shard = engine.get_shard_with_ver(region_id, shard_ver)?;
            let meta = ShardMeta::new(engine_id, &region.baseline.change_set);
            let mut region_meta = region.baseline.region;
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
            let worker = offset % worker_count;
            targets[worker].push(target);
            regions.insert(
                region_id,
                SegmentReplayRegion {
                    start: region.target.base_segment_id,
                    end: region.target.end_segment_id,
                    worker,
                },
            );
        }
        let replayers = targets
            .into_iter()
            .map(|targets| CommittedLogReplayer::new(engine.clone(), targets))
            .collect::<kvengine::Result<Vec<_>>>()?;
        Ok(SegmentReplay { regions, replayers })
    }
}

/// Resolves the replay group limit from RECOVERY_CONCURRENCY or CPU count.
pub(super) fn recovery_concurrency() -> usize {
    std::env::var("RECOVERY_CONCURRENCY")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or_else(|| {
            (std::thread::available_parallelism().map_or(1, usize::from) * 8).min(64)
        })
        .max(1)
}

/// Routes a Region's selected segment range to one replay group.
struct SegmentReplayRegion {
    start: u64,
    end: u64,
    worker: usize,
}

/// Replays fixed Region groups in a pool owned by this restore invocation.
pub(super) struct SegmentReplay {
    regions: HashMap<u64, SegmentReplayRegion>,
    replayers: Vec<CommittedLogReplayer>,
}

enum ReplayEvent {
    CompletedRegions(u64),
    Finished(Result<Vec<kvenginepb::ChangeSet>>),
}

/// Owns routing and bounded queues, so dropping the loader closes every replay
/// input. Each message owns one worker's entries from one decoded data file.
pub(super) struct SegmentDispatcher {
    regions: HashMap<u64, SegmentReplayRegion>,
    senders: Vec<mpsc::Sender<Vec<RaftEntryRecord>>>,
}

impl SegmentDispatcher {
    /// Moves a decoded file's selected entries into the bounded replay queues.
    async fn dispatch(&self, segment_id: u64, entries: Vec<RaftEntryRecord>) -> Result<()> {
        let mut batches = (0..self.senders.len())
            .map(|_| Vec::new())
            .collect::<Vec<_>>();
        for record in entries {
            let Some(region) = self.regions.get(&record.region_id) else {
                continue;
            };
            if segment_id < region.start || segment_id > region.end {
                continue;
            }
            batches[region.worker].push(record);
        }
        for (sender, batch) in self.senders.iter().zip(batches) {
            if batch.is_empty() {
                continue;
            }
            sender
                .send(batch)
                .await
                .map_err(|_| committed_log_error("committed-log replay worker stopped"))?;
        }
        Ok(())
    }
}

fn replay_worker(
    mut replayer: CommittedLogReplayer,
    entries: &mut mpsc::Receiver<Vec<RaftEntryRecord>>,
    cancelled: &watch::Receiver<()>,
    events: &mpsc::UnboundedSender<ReplayEvent>,
) -> Result<Vec<kvenginepb::ChangeSet>> {
    let mut completed = replayer.region_progress().0;
    loop {
        if cancelled.has_changed().is_err() {
            return Ok(Vec::new());
        }
        let batch = entries.blocking_recv();
        if cancelled.has_changed().is_err() {
            return Ok(Vec::new());
        }
        let Some(batch) = batch else {
            return Ok(replayer.finish()?);
        };
        for record in batch {
            tikv_util::set_current_region(record.region_id);
            replayer.replay_entry(record.region_id, &restore_entry(&record))?;
        }
        let current = replayer.region_progress().0;
        if current != completed {
            let _ = events.send(ReplayEvent::CompletedRegions(current - completed));
            completed = current;
        }
    }
}

impl SegmentReplay {
    /// Starts the loader and replay groups, then waits for all of them to
    /// finish. Workers use an isolated pool; DFS I/O stays on the supplied
    /// runtime.
    pub(super) fn run<F>(
        self,
        io_runtime: &Runtime,
        load: impl FnOnce(SegmentDispatcher) -> F + Send + 'static,
        mut report_progress: impl FnMut(u64, u64),
    ) -> Result<Vec<kvenginepb::ChangeSet>>
    where
        F: std::future::Future<Output = Result<()>>,
    {
        let (completed, total) = self.region_progress();
        report_progress(completed, total);
        if completed == total {
            return self.finish();
        }

        let mut workers = ReplayWorkerPool::new(self.replayers.len())?;
        let (events, results) = mpsc::unbounded_channel();
        let dispatcher = SegmentDispatcher {
            regions: self.regions,
            senders: workers.spawn_replayers(self.replayers, &events),
        };
        workers.spawn_loader(io_runtime, dispatcher, load, events);

        // Also drive I/O and timers when the supplied runtime is current-thread.
        io_runtime.block_on(workers.wait(results, completed, total, report_progress))
    }

    fn region_progress(&self) -> (u64, u64) {
        let mut completed = 0;
        let mut total = 0;
        for replay in &self.replayers {
            let (done, count) = replay.region_progress();
            completed += done;
            total += count;
        }
        (completed, total)
    }

    fn finish(self) -> Result<Vec<kvenginepb::ChangeSet>> {
        let mut changes = Vec::new();
        for replay in self.replayers {
            changes.extend(replay.finish()?);
        }
        Ok(changes)
    }
}

/// Owns worker scheduling and cancellation for one restore. Keep this outside
/// async futures: dropping its runtime waits for blocking workers to exit.
struct ReplayWorkerPool {
    tasks: JoinSet<()>,
    cancel_tx: Option<watch::Sender<()>>,
    cancelled: watch::Receiver<()>,
    runtime: Runtime,
}

impl Drop for ReplayWorkerPool {
    fn drop(&mut self) {
        // Wake the loader and replay receives before runtime shutdown joins them.
        self.cancel();
    }
}

impl ReplayWorkerPool {
    fn new(replay_groups: usize) -> Result<Self> {
        // Reserve a slot for the loader even when every replay group is waiting
        // for input. The coordinator runs on the caller, not in this pool.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .thread_name("committed-log-worker")
            .max_blocking_threads(replay_groups + 1)
            .build()
            .map_err(|err| Error::Other(Box::new(err)))?;
        let (cancel_tx, cancelled) = watch::channel(());
        Ok(Self {
            tasks: JoinSet::new(),
            cancel_tx: Some(cancel_tx),
            cancelled,
            runtime,
        })
    }

    fn spawn_replayers(
        &mut self,
        replayers: Vec<CommittedLogReplayer>,
        events: &mpsc::UnboundedSender<ReplayEvent>,
    ) -> Vec<mpsc::Sender<Vec<RaftEntryRecord>>> {
        let mut senders = Vec::with_capacity(replayers.len());
        for replayer in replayers {
            let (sender, mut receiver) = mpsc::channel(1);
            senders.push(sender);
            let events = events.clone();
            let cancelled = self.cancelled.clone();
            self.tasks.spawn_blocking_on(
                move || {
                    let result = tikv_util::init_task_local_sync(|| {
                        replay_worker(replayer, &mut receiver, &cancelled, &events)
                    });
                    // Publish the original error before dropping the receiver
                    // makes a blocked loader send fail.
                    let _ = events.send(ReplayEvent::Finished(result));
                },
                self.runtime.handle(),
            );
        }
        senders
    }

    fn spawn_loader<F>(
        &mut self,
        io_runtime: &Runtime,
        dispatcher: SegmentDispatcher,
        load: impl FnOnce(SegmentDispatcher) -> F + Send + 'static,
        events: mpsc::UnboundedSender<ReplayEvent>,
    ) where
        F: std::future::Future<Output = Result<()>>,
    {
        let io_runtime = io_runtime.handle().clone();
        let mut cancelled = self.cancelled.clone();
        self.tasks.spawn_blocking_on(
            move || {
                // Keep inputs open until the loader result is published, so
                // missing-tail errors cannot mask a read/decode failure.
                let inputs = dispatcher.senders.clone();
                let result = tikv_util::init_task_local_sync(|| {
                    io_runtime.block_on(async {
                        tokio::select! {
                            biased;
                            _ = cancelled.changed() => Err(committed_log_error("committed-log replay cancelled")),
                            result = load(dispatcher) => result,
                        }
                    })
                });
                let _ = events.send(ReplayEvent::Finished(result.map(|()| Vec::new())));
                drop(inputs);
            },
            self.runtime.handle(),
        );
    }

    fn cancel(&mut self) {
        self.cancel_tx.take();
    }

    async fn wait(
        &mut self,
        mut results: mpsc::UnboundedReceiver<ReplayEvent>,
        mut completed: u64,
        total: u64,
        mut report_progress: impl FnMut(u64, u64),
    ) -> Result<Vec<kvenginepb::ChangeSet>> {
        let mut error = None;
        let mut changes = Vec::new();
        while let Some(event) = self.next_event(&mut results).await {
            match event {
                ReplayEvent::CompletedRegions(count) => {
                    completed += count;
                    if error.is_none() {
                        report_progress(completed, total);
                    }
                }
                ReplayEvent::Finished(Ok(replayed)) => changes.extend(replayed),
                ReplayEvent::Finished(Err(err)) => {
                    if error.is_none() {
                        error = Some(err);
                        self.cancel();
                    }
                }
            }
        }
        if let Some(err) = error {
            return Err(err);
        }
        Ok(changes)
    }

    /// Drains worker events and joins every task, including panicked tasks.
    /// Events take precedence so an original error is not masked by channel
    /// closure.
    async fn next_event(
        &mut self,
        results: &mut mpsc::UnboundedReceiver<ReplayEvent>,
    ) -> Option<ReplayEvent> {
        loop {
            tokio::select! {
                biased;
                Some(event) = results.recv() => return Some(event),
                Some(result) = self.tasks.join_next(), if !self.tasks.is_empty() => {
                    if let Err(err) = result {
                        return Some(ReplayEvent::Finished(Err(Error::Other(Box::new(err)))));
                    }
                }
                else => return None,
            }
        }
    }
}

/// Reads and validates selected segments in archive order, dispatching each
/// decoded data file to the replay groups with bounded-queue backpressure.
pub(super) async fn load_listed_segments(
    dfs: &dyn Dfs,
    meta: &CommittedLogBackupMeta,
    dispatcher: &SegmentDispatcher,
) -> Result<()> {
    let cluster_id = meta.cluster_id;
    let minimum_segment_id = meta
        .regions
        .iter()
        .map(|region| region.get_state().base_segment_id)
        .filter(|segment_id| *segment_id != 0)
        .min()
        .unwrap_or_default();
    let maximum_segment_id = meta
        .regions
        .iter()
        .map(|region| region.get_state().end_segment_id)
        .max()
        .unwrap();
    let keyspace_id =
        ApiV2::get_u32_keyspace_id_by_key(&meta.regions[0].start_key).unwrap_or_default();
    let mut start_after = format!(
        "{:016x}.{}",
        minimum_segment_id - 1,
        FileType::RaftLogSegment.suffix()
    );
    loop {
        let (mut objects, _, next_start_after) = dfs
            .list(&start_after, Some(RAFT_ENTRY_SEGMENT_OBJECT_PREFIX), None)
            .await
            .map_err(|err| committed_log_error(format!("failed to list segments: {err}")))?;
        objects.sort_by(|left, right| left.key.cmp(&right.key));
        for object in objects {
            let segment_id = segment_id_from_object_key(&object.key)?;
            if segment_id < minimum_segment_id {
                continue;
            }
            if segment_id > maximum_segment_id {
                return Ok(());
            }
            let data = dfs
                .get_object(
                    object.key.clone(),
                    object.key.clone(),
                    GetObjectOptions::default(),
                )
                .await?;
            NATIVE_BR_COMMITTED_LOG_SEGMENT_PHYSICAL_BYTES.observe(data.len() as f64);
            let mut segment = decode_segment(&data)
                .map_err(|err| committed_log_error(format!("invalid segment: {err}")))?;
            if segment.cluster_id != cluster_id {
                return Err(committed_log_error(format!(
                    "segment {} belongs to cluster {}, expected {}",
                    segment_id, segment.cluster_id, cluster_id
                )));
            }
            segment.segment_id = segment_id;
            for data_file in segment
                .segment_data
                .iter()
                .filter(|data| data.keyspace_id == keyspace_id)
                .flat_map(|data| &data.data_files)
            {
                let key = dfs.file_key(data_file.id, FileType::RaftLogSegmentData);
                let data = dfs
                    .get_object(key.clone(), key, GetObjectOptions::default())
                    .await?;
                NATIVE_BR_COMMITTED_LOG_SEGMENT_PHYSICAL_BYTES.observe(data.len() as f64);
                let data_segment = decode_segment_data_file(&data, data_file.compression_type)
                    .map_err(|err| {
                        committed_log_error(format!(
                            "invalid segment data file {}: {err}",
                            data_file.id
                        ))
                    })?;
                if data_segment.cluster_id != cluster_id {
                    return Err(committed_log_error(format!(
                        "invalid segment data file {} contents",
                        data_file.id
                    )));
                }
                dispatcher
                    .dispatch(segment_id, data_segment.entries.into_vec())
                    .await?;
            }
            if segment_id == maximum_segment_id {
                return Ok(());
            }
        }
        let Some(next) = next_start_after else {
            return Ok(());
        };
        start_after = next;
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use kvengine::ShardRange;
    use kvproto::metapb::RegionEpoch;
    use protobuf::Message;
    use rfstore::store::{TERM_KEY, peer_storage::encode_snap_data};

    use super::*;
    use crate::committed_log::keyspace_region_range;

    fn replay_fixture(exported_index: u64) -> CommittedLogBackupMeta {
        let keyspace_id = 42;
        let (raw_start_key, raw_end_key) = ApiV2::get_keyspace_range_by_id(keyspace_id);
        let (start_key, end_key) = keyspace_region_range(keyspace_id);
        let region_id = 7;
        let epoch_version = 9;
        let baseline_index = 5;
        let baseline_term = 3_u64;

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
        shard_meta.seq = baseline_index;
        shard_meta.data_sequence = baseline_index;
        shard_meta.set_property(TERM_KEY, &baseline_term.to_le_bytes());
        let mut parent_meta = shard_meta.clone();
        parent_meta.ver -= 1;
        shard_meta.parent = Some(Box::new(parent_meta));
        let snapshot_data = encode_snap_data(&region, &shard_meta.to_change_set());
        let mut baseline = RaftLogBaseline::new();
        baseline.index = baseline_index;
        baseline.snapshot_data = snapshot_data.to_vec();

        let mut region_state = RegionExportState::new();
        region_state.base_segment_id = 10;
        region_state.end_segment_id = 12;
        region_state.exported_index = exported_index;
        region_state.set_baseline(baseline);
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
        let baseline = &plan.regions.get(&7).unwrap().baseline.change_set;
        assert_eq!(baseline.get_snapshot().get_data_sequence(), 5);
        assert!(!baseline.has_parent());
        assert_eq!(plan.shards_need_flush(), vec![7]);
    }

    #[test]
    fn test_replay_plan_accepts_baseline_only_region() {
        let mut meta = replay_fixture(5);
        meta.mut_regions()[0].mut_state().base_segment_id = 0;
        meta.mut_regions()[0].mut_state().end_segment_id = 0;
        let plan = SegmentReplayPlan::new(&meta).unwrap();
        assert!(plan.shards_need_flush().is_empty());
    }

    fn parallel_replay_fixture(
        counts: &[u64],
        concurrency: usize,
    ) -> (kvengine::test_engine::TestEngine, SegmentReplay) {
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
            target.base_segment_id = 1;
            target.end_segment_id = 100;
            target.exported_index = *count;
            regions.insert(
                id,
                ReplayRegion {
                    target,
                    baseline: CommittedLogBaselineShard {
                        region,
                        change_set: meta.to_change_set(),
                    },
                },
            );
        }
        let replay = SegmentReplayPlan { regions }
            .start(engine.clone(), concurrency)
            .unwrap();
        (test_engine, replay)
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
    fn test_parallel_replay_preserves_order_and_reports_completed_regions() {
        for concurrency in [0, 1, 2, 8] {
            let (engine, replay) = parallel_replay_fixture(&[3, 2, 0], concurrency);
            assert_eq!(replay.replayers.len(), concurrency.clamp(1, 3));
            let mut progress = Vec::new();
            let loaded_engine = engine.engine.clone();
            let changes = replay
                .run(
                    engine.fs.get_runtime(),
                    move |dispatcher| async move {
                        let records = vec![
                            write_record(10, 1),
                            write_record(11, 1),
                            write_record(10, 2),
                        ];
                        dispatcher.dispatch(0, records.clone()).await?;
                        assert_eq!(loaded_engine.get_shard(10).unwrap().get_write_sequence(), 0);
                        dispatcher.dispatch(1, records).await?;
                        dispatcher
                            .dispatch(
                                2,
                                vec![
                                    write_record(10, 2),
                                    write_record(11, 2),
                                    write_record(10, 3),
                                    write_record(99, 100),
                                ],
                            )
                            .await?;
                        // Out-of-range and already complete records must be ignored.
                        dispatcher
                            .dispatch(101, vec![write_record(10, 100)])
                            .await?;
                        dispatcher.dispatch(2, vec![write_record(11, 2)]).await
                    },
                    |done, total| progress.push((done, total)),
                )
                .unwrap();
            assert_eq!(progress.first(), Some(&(1, 3)));
            assert_eq!(progress.last(), Some(&(3, 3)));
            assert!(progress.windows(2).all(|pair| pair[0].0 < pair[1].0));
            assert!(changes.is_empty());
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
        let (engine, replay) = parallel_replay_fixture(&[2, 2], 2);
        let error = replay
            .run(
                engine.fs.get_runtime(),
                move |dispatcher| async move {
                    dispatcher.dispatch(1, vec![write_record(10, 2)]).await?;
                    // Force the loader to encounter the failed worker or cancellation.
                    for _ in 0..100 {
                        dispatcher.dispatch(1, vec![write_record(10, 1)]).await?;
                    }
                    Ok(())
                },
                |_, _| {},
            )
            .unwrap_err();
        assert!(error.to_string().contains("index hole"));
        let (engine, replay) = parallel_replay_fixture(&[2, 2], 2);
        let error = replay
            .run(
                engine.fs.get_runtime(),
                move |dispatcher| async move {
                    dispatcher
                        .dispatch(1, vec![write_record(10, 1), write_record(11, 1)])
                        .await
                },
                |_, _| {},
            )
            .unwrap_err();
        assert!(error.to_string().contains("incomplete"));
    }

    #[test]
    fn test_parallel_replay_preserves_loader_error() {
        let (engine, replay) = parallel_replay_fixture(&[2, 2], 2);
        let error = replay
            .run(
                engine.fs.get_runtime(),
                move |dispatcher| async move {
                    dispatcher.dispatch(1, vec![write_record(10, 1)]).await?;
                    Err(committed_log_error("test segment decode error"))
                },
                |_, _| {},
            )
            .unwrap_err();
        assert!(error.to_string().contains("test segment decode error"));
    }

    #[test]
    fn test_parallel_replay_applies_while_loader_is_waiting() {
        let (engine, replay) = parallel_replay_fixture(&[1, 1], 1);
        let caller = std::thread::current().id();
        let (applied, mut wait_applied) = mpsc::channel(1);
        let loaded_engine = engine.engine.clone();
        replay
            .run(
                engine.fs.get_runtime(),
                move |dispatcher| async move {
                    assert_ne!(std::thread::current().id(), caller);
                    assert_eq!(std::thread::current().name(), Some("committed-log-worker"));
                    dispatcher.dispatch(1, vec![write_record(10, 1)]).await?;
                    // Replay and progress reporting must run while loading is paused.
                    tokio::time::timeout(Duration::from_secs(5), wait_applied.recv())
                        .await
                        .unwrap()
                        .unwrap();
                    assert_eq!(loaded_engine.get_shard(10).unwrap().get_write_sequence(), 1);
                    dispatcher.dispatch(2, vec![write_record(11, 1)]).await
                },
                |done, _| {
                    if done == 1 {
                        applied.try_send(()).unwrap();
                    }
                },
            )
            .unwrap();
        assert_eq!(engine.get_shard(11).unwrap().get_write_sequence(), 1);
    }

    #[test]
    fn test_parallel_replay_skips_loader_for_baseline_only_regions() {
        let (engine, replay) = parallel_replay_fixture(&[0, 0], 2);
        let mut progress = Vec::new();
        assert!(
            replay
                .run(
                    engine.fs.get_runtime(),
                    |_| async { panic!("no log data needed") },
                    |done, total| progress.push((done, total))
                )
                .unwrap()
                .is_empty()
        );
        assert_eq!(progress, [(2, 2)]);
    }

    #[test]
    fn test_segment_dispatch_backpressure_and_closed_receiver() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let (sender, mut receiver) = mpsc::channel(1);
            let dispatcher = SegmentDispatcher {
                regions: HashMap::from([(
                    10,
                    SegmentReplayRegion {
                        start: 1,
                        end: 2,
                        worker: 0,
                    },
                )]),
                senders: vec![sender],
            };
            dispatcher
                .dispatch(1, vec![write_record(10, 1)])
                .await
                .unwrap();
            let sending = dispatcher.dispatch(2, vec![write_record(10, 2)]);
            tokio::pin!(sending);
            // A full queue suspends sending without blocking the runtime thread.
            tokio::time::timeout(Duration::from_millis(50), &mut sending)
                .await
                .unwrap_err();
            assert_eq!(receiver.recv().await.unwrap()[0].index, 1);
            sending.await.unwrap();
            let sending = dispatcher.dispatch(2, vec![write_record(10, 3)]);
            tokio::pin!(sending);
            tokio::time::timeout(Duration::from_millis(50), &mut sending)
                .await
                .unwrap_err();
            drop(receiver);
            assert!(
                sending
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("worker stopped")
            );
        });
    }

    #[test]
    fn test_parallel_replay_cancels_pending_loader_after_apply_error() {
        let (engine, replay) = parallel_replay_fixture(&[2, 2], 2);
        let error = replay
            .run(
                engine.fs.get_runtime(),
                move |dispatcher| async move {
                    dispatcher.dispatch(1, vec![write_record(10, 2)]).await?;
                    // An apply failure must cancel even a loader that is awaiting I/O,
                    // not only one that happens to send to the failed worker again.
                    tokio::time::timeout(Duration::from_secs(5), std::future::pending::<()>())
                        .await
                        .expect("loader was not cancelled");
                    Ok(())
                },
                |_, _| {},
            )
            .unwrap_err();
        assert!(error.to_string().contains("index hole"));
    }

    #[test]
    fn test_parallel_replay_keeps_metadata_after_region_completion() {
        let (engine, replay) = parallel_replay_fixture(&[1, 1], 1);
        let records = [10, 11].map(|id| {
            let mut cs = kvengine::new_change_set(id, 1);
            cs.set_property_key("replay-test".to_owned());
            cs.set_property_value(id.to_le_bytes().to_vec());
            let mut builder = rfstore::store::rlog::CustomBuilder::new();
            builder.set_change_set(&cs);
            let mut request = kvproto::raft_cmdpb::RaftCmdRequest::default();
            request.mut_header().mut_region_epoch().set_version(1);
            request.set_custom_request(builder.build());
            let mut record = write_record(id, 1);
            record.data = request.write_to_bytes().unwrap();
            record
        });
        let mut changes = replay
            .run(
                engine.fs.get_runtime(),
                move |dispatcher| async move { dispatcher.dispatch(1, records.into()).await },
                |_, _| {},
            )
            .unwrap();
        changes.sort_by_key(|cs| cs.shard_id);
        assert_eq!(changes.len(), 2);
        for (id, cs) in [10_u64, 11].into_iter().zip(changes) {
            assert_eq!(cs.shard_id, id);
            assert_eq!(cs.sequence, 1);
            assert_eq!(cs.get_property_value(), &id.to_le_bytes());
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
