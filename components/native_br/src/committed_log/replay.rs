// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use futures::{SinkExt, Stream, TryFutureExt, TryStreamExt, channel::mpsc, future::pending};
use kvengine::ShardMeta;
use kvproto::metapb;
use raft::eraftpb::Entry;
use rfenginepb::{
    CommittedLogBackupMeta, RaftEntryRecord, RaftLogBaseline, RegionExport, RegionExportState,
};
use rfstore::store::{
    CommittedLogReplayTarget, CommittedLogReplayer, peer_storage::decode_snap_data,
    replay_committed_logs, worker::raft_log_export::restore_entry,
};
use tokio::runtime::Runtime;

use super::{
    COMMITTED_LOG_SHARD_META_ENGINE_ID, committed_log_error, region_export_matches_region,
    segment_trace::ReplayBatch,
};
use crate::{error::Result, restore_keyspace::CommittedLogBaselineShard};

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
            let replay = CommittedLogReplayer::new(engine.clone(), target)?;
            replayers.insert(region_id, replay);
        }
        let concurrency = concurrency.max(1).min(replayers.len().max(1));
        Ok(SegmentReplay {
            engine,
            concurrency,
            replayers,
            completed_segments: Arc::new(AtomicU64::new(0)),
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
    /// Shared with the source's RAII traces to count completed segments.
    pub(super) completed_segments: Arc<AtomicU64>,
}

impl SegmentReplay {
    /// Returns whether any Region needs archived entries beyond its baseline.
    pub(super) fn requires_entries(&self) -> bool {
        self.replayers.values().any(|replay| !replay.is_complete())
    }

    /// Runs each Region once over a bounded input stream across files.
    /// Baseline-only restores do not poll the input stream.
    pub(super) fn run(
        self,
        io_runtime: &Runtime,
        batches: impl Stream<Item = Result<ReplayBatch>> + Send + 'static,
        total_segments: u64,
    ) -> Result<Vec<ShardMeta>> {
        let read_input = self.requires_entries();
        io_runtime.block_on(async move {
            let completed_segments = self.completed_segments;
            let mut senders = HashMap::new();
            let mut regions = Vec::with_capacity(self.replayers.len());
            for (region_id, replay) in self.replayers {
                // One buffered batch plus mpsc's reserved slot for this sender.
                let (sender, receiver) = mpsc::channel::<Vec<Entry>>(1);
                if !replay.is_complete() {
                    senders.insert(region_id, sender);
                }
                regions.push((replay, receiver));
            }
            let dispatch = async move {
                if !read_input {
                    return Ok(());
                }
                futures::pin_mut!(batches);
                while let Some(ReplayBatch { entries, trace }) = batches.try_next().await? {
                    trace.start_dispatch();
                    Self::dispatch_entries(entries, &mut senders).await;
                    trace.finish_dispatch();
                }
                debug_assert_eq!(completed_segments.load(Ordering::Relaxed), total_segments);
                Ok::<_, crate::error::Error>(())
            };
            let (metas, ()) = futures::try_join!(
                replay_committed_logs(self.engine, self.concurrency, regions)
                    .map_err(crate::error::Error::from),
                dispatch,
            )?;
            Ok(metas)
        })
    }

    /// Routes records to Region tasks with bounded-channel backpressure.
    async fn dispatch_entries(
        entries: Vec<RaftEntryRecord>,
        senders: &mut HashMap<u64, mpsc::Sender<Vec<Entry>>>,
    ) {
        let mut region_entries = HashMap::<u64, Vec<_>>::new();
        for record in entries {
            if senders.contains_key(&record.region_id) {
                region_entries
                    .entry(record.region_id)
                    .or_default()
                    .push(restore_entry(record));
            }
        }
        for (id, entries) in region_entries {
            let sender = senders.get_mut(&id).unwrap();
            if sender.feed(entries).await.is_err() {
                // Let replay return the apply error. Closing other inputs here
                // could hide it behind a missing-tail error from another Region.
                pending::<()>().await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use api_version::ApiV2;
    use futures::stream;
    use kvengine::ShardRange;
    use kvproto::metapb::RegionEpoch;
    use protobuf::Message;
    use rfstore::store::{TERM_KEY, peer_storage::encode_snap_data};

    use super::*;
    use crate::committed_log::{keyspace_region_range, segment_trace::SegmentObjectTrace};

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

    fn replay_inputs(
        batches: impl Stream<Item = Result<Vec<RaftEntryRecord>>> + Send + 'static,
        completed_segments: Arc<AtomicU64>,
    ) -> impl Stream<Item = Result<ReplayBatch>> + Send + 'static {
        async_stream::try_stream! {
            futures::pin_mut!(batches);
            while let Some(entries) = batches.try_next().await? {
                let trace = SegmentObjectTrace::segment(
                    0, 0, 0, "test segment", completed_segments.clone(),
                );
                let file_trace = SegmentObjectTrace::data_file(
                    trace.track_files(1), &rfenginepb::RaftEntrySegmentDataFile::default(), "test file",
                );
                yield ReplayBatch { entries, trace: file_trace };
            }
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
    fn test_parallel_replay_preserves_order_and_counts_completed_segments() {
        for concurrency in [0, 1, 2, 8] {
            let (engine, replay) = parallel_replay_fixture(&[3, 2, 0], concurrency);
            assert_eq!(replay.replayers.len(), 3);
            let completed_segments = replay.completed_segments.clone();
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
                completed_segments.clone(),
            );
            let metas = replay.run(engine.fs.get_runtime(), batches, 3).unwrap();
            assert_eq!(completed_segments.load(Ordering::Relaxed), 3);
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
        let (engine, replay) = parallel_replay_fixture(&[2, 2], 2);
        let batches = replay_inputs(
            async_stream::try_stream! {
                yield vec![write_record(10, 2)];
                for _ in 0..100 {
                    yield vec![write_record(10, 1)];
                }
            },
            replay.completed_segments.clone(),
        );
        let error = replay
            .run(engine.fs.get_runtime(), batches, 101)
            .unwrap_err();
        assert!(error.to_string().contains("index hole"));
        let (engine, replay) = parallel_replay_fixture(&[2, 2], 2);
        let batches = replay_inputs(
            stream::iter([Ok(vec![write_record(10, 1), write_record(11, 1)])]),
            replay.completed_segments.clone(),
        );
        let error = replay.run(engine.fs.get_runtime(), batches, 1).unwrap_err();
        assert!(error.to_string().contains("incomplete"));
    }

    #[test]
    fn test_parallel_replay_preserves_source_error() {
        let (engine, replay) = parallel_replay_fixture(&[2, 2], 2);
        let batches = replay_inputs(
            stream::iter([
                Ok(vec![write_record(10, 1)]),
                Err(committed_log_error("test segment decode error")),
            ]),
            replay.completed_segments.clone(),
        );
        let error = replay.run(engine.fs.get_runtime(), batches, 2).unwrap_err();
        assert!(error.to_string().contains("test segment decode error"));
    }

    #[test]
    fn test_parallel_replay_bounds_pending_region_batches() {
        let (engine, replay) = parallel_replay_fixture(&[32], 1);
        let loaded_engine = engine.engine.clone();
        let batches = replay_inputs(
            stream::iter((1..=32).map(move |index| {
                // Applying, queued and currently read batches stay bounded.
                assert!(index <= loaded_engine.get_shard(10).unwrap().get_write_sequence() + 4);
                Ok(vec![write_record(10, index)])
            })),
            replay.completed_segments.clone(),
        );
        replay.run(engine.fs.get_runtime(), batches, 32).unwrap();
        assert_eq!(engine.get_shard(10).unwrap().get_write_sequence(), 32);
    }

    #[test]
    fn test_parallel_replay_does_not_poll_source_for_baseline_only_regions() {
        let (engine, replay) = parallel_replay_fixture(&[0, 0], 2);
        let batches = replay_inputs(
            stream::poll_fn(
                |_| -> std::task::Poll<Option<Result<Vec<RaftEntryRecord>>>> {
                    panic!("no log data needed")
                },
            ),
            replay.completed_segments.clone(),
        );
        assert_eq!(
            replay
                .run(engine.fs.get_runtime(), batches, 0,)
                .unwrap()
                .len(),
            2
        );
    }

    #[test]
    fn test_parallel_replay_returns_apply_error_while_source_is_pending() {
        let (engine, replay) = parallel_replay_fixture(&[2, 2], 2);
        let batches = replay_inputs(
            async_stream::try_stream! {
                yield vec![write_record(10, 2)];
                std::future::pending::<()>().await;
            },
            replay.completed_segments.clone(),
        );
        let error = replay.run(engine.fs.get_runtime(), batches, 1).unwrap_err();
        assert!(error.to_string().contains("index hole"));
    }

    #[test]
    fn test_parallel_replay_keeps_metadata_after_region_completion() {
        let (engine, replay) = parallel_replay_fixture(&[2, 2], 1);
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
            replay.completed_segments.clone(),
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
