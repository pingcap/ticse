// Copyright 2018 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{marker::PhantomData, sync::Arc};

use ::tracker::with_tls_tracker;
use kvproto::{kvrpcpb, kvrpcpb::ScanDetailV2};
use pd_client::BucketMeta;
use raftstore::store::is_load_based_split_enabled;
use tikv_kv::Engine;
use tikv_util::{
    memory::HeapSize,
    time::{self, Duration, Instant},
    yatp_pool::YatpDispatchContext,
};

use super::metrics::*;
use crate::{coprocessor::*, storage::Statistics};

#[derive(Debug, Clone, Copy, PartialEq)]
enum TrackerState {
    /// The tracker is initialized.
    Initialized,

    /// The tracker is notified that the task is scheduled on a thread pool and
    /// start running.
    Scheduled(Instant),

    /// The tracker is notified that the snapshot needed by the task is ready.
    SnapshotRetrieved(Instant),

    /// The tracker is notified that the task needs to slow down.
    SlowDown(Instant),

    /// The tracker is notified that all items just began.
    AllItemsBegan,

    /// The tracker is notified that a single item just began.
    ItemBegan(Instant),

    /// The tracker is notified that a single item just finished.
    ItemFinished(Instant),

    /// The tracker is notified that all items just finished.
    AllItemFinished,

    /// The tracker has finished all tracking and there will be no future
    /// operations.
    Tracked,
}

/// Track coprocessor requests to update statistics and provide slow logs.
#[derive(Debug)]
pub struct Tracker<E: Engine> {
    request_begin_at: Instant,

    // Intermediate results
    current_stage: TrackerState,
    wait_time: Duration,          // Total wait time
    schedule_wait_time: Duration, // Wait time spent on waiting for scheduling
    snapshot_wait_time: Duration, // Wait time spent on waiting for a snapshot
    handler_build_time: Duration, /* Time spent on building the handler (not included in total
                                   * wait time) */
    slow_down_time: Duration, // Time spent on slowing down.
    req_lifetime: Duration,

    // Suspend time between processing two items
    //
    // In a cooperative environment, a copr task may suspend itself at finishing an item,
    // and be resumed by the runtime later. That will raise a considerable suspend time.
    total_suspend_time: Duration,

    total_process_time: Duration,
    total_storage_stats: Statistics,
    slow_log_threshold: Duration,
    scan_process_time_ns: u64,

    pub buckets: Option<Arc<BucketMeta>>,

    // Request info, used to print slow log.
    pub req_ctx: ReqContext,

    req_tag: ReqTag,
    load_based_split_enabled: bool,

    _phantom: PhantomData<fn() -> E>,
}

impl<E: Engine> Tracker<E> {
    /// Initialize the tracker. Normally it is called outside future pool's
    /// factory context, because the future pool might be full and we need
    /// to wait it. This kind of wait time has to be recorded.
    pub fn new(req_ctx: ReqContext, req_tag: ReqTag, slow_log_threshold: Duration) -> Self {
        let now = Instant::now();
        Tracker {
            request_begin_at: now,
            current_stage: TrackerState::Initialized,
            wait_time: Duration::default(),
            schedule_wait_time: Duration::default(),
            snapshot_wait_time: Duration::default(),
            handler_build_time: Duration::default(),
            slow_down_time: Duration::default(),
            req_lifetime: Duration::default(),
            total_suspend_time: Duration::default(),
            total_process_time: Duration::default(),
            total_storage_stats: Statistics::default(),
            scan_process_time_ns: 0,
            slow_log_threshold,
            req_ctx,
            req_tag,
            load_based_split_enabled: is_load_based_split_enabled(),
            buckets: None,
            _phantom: PhantomData,
        }
    }

    /// Returns the `enable-load-based-split` switch captured when this tracker
    /// was constructed so resource-tag attachment and query sampling share one
    /// decision across the request lifetime.
    #[inline]
    pub fn load_based_split_enabled(&self) -> bool {
        self.load_based_split_enabled
    }

    pub fn on_scheduled(&mut self) {
        assert_eq!(self.current_stage, TrackerState::Initialized);
        let now = Instant::now();
        self.schedule_wait_time = now - self.request_begin_at;
        with_tls_tracker(|tracker| {
            tracker.metrics.read_pool_schedule_wait_nanos =
                self.schedule_wait_time.as_nanos() as u64;
        });
        self.current_stage = TrackerState::Scheduled(now);
    }

    pub fn on_snapshot_finished(&mut self) {
        if let TrackerState::Scheduled(at) = self.current_stage {
            let now = Instant::now();
            self.snapshot_wait_time = now - at;
            self.wait_time = now - self.request_begin_at;
            self.current_stage = TrackerState::SnapshotRetrieved(now);
        } else {
            unreachable!()
        }
    }

    pub fn on_slow_down(&mut self) {
        if let TrackerState::SnapshotRetrieved(at) = self.current_stage {
            let now = Instant::now();
            self.handler_build_time = now - at;
            self.current_stage = TrackerState::SlowDown(now);
        } else {
            unreachable!()
        }
    }

    pub fn on_begin_all_items(&mut self) {
        if let TrackerState::SlowDown(at) = self.current_stage {
            let now = Instant::now();
            self.slow_down_time = now - at;
            self.current_stage = TrackerState::AllItemsBegan;
        } else {
            unreachable!()
        }
    }

    pub fn on_begin_item(&mut self) {
        let now = Instant::now();
        match self.current_stage {
            TrackerState::AllItemsBegan => {}
            TrackerState::ItemFinished(at) => {
                self.total_suspend_time += now - at;
            }
            _ => unreachable!(),
        }

        self.current_stage = TrackerState::ItemBegan(now);
    }

    pub fn on_finish_item(&mut self) {
        if let TrackerState::ItemBegan(at) = self.current_stage {
            let now = Instant::now();
            // Work on another thread is processing, although this request was
            // suspended meanwhile.
            let charged = YatpDispatchContext::charged();
            self.total_process_time += now - at + charged;
            self.total_suspend_time = self.total_suspend_time.saturating_sub(charged);
            self.current_stage = TrackerState::ItemFinished(now);
        } else {
            unreachable!()
        }
    }

    pub fn collect_storage_statistics(&mut self, storage_stats: Statistics) {
        self.total_storage_stats.add(&storage_stats);
    }

    pub fn collect_scan_process_time(&mut self, exec_summary: ExecSummary) {
        self.scan_process_time_ns = exec_summary.time_processed_ns as u64;
    }

    /// Get ExecDetail according to previous collected metrics.
    /// TiDB asks for ExecDetail to be printed in its log.
    pub fn get_exec_details(&self) -> (kvrpcpb::ExecDetails, kvrpcpb::ExecDetailsV2) {
        if let TrackerState::ItemFinished(_) = self.current_stage {
            // TODO: Separate process time and suspend time
            self.exec_details(self.total_process_time, self.total_suspend_time)
        } else {
            unreachable!()
        }
    }

    fn exec_details(
        &self,
        process_time: Duration,
        suspend_time: Duration,
    ) -> (kvrpcpb::ExecDetails, kvrpcpb::ExecDetailsV2) {
        // For compatibility, ExecDetails field is still filled.
        let mut exec_details = kvrpcpb::ExecDetails::default();

        let mut td = kvrpcpb::TimeDetail::default();
        td.set_process_wall_time_ms(time::duration_to_ms(process_time));
        td.set_wait_wall_time_ms(time::duration_to_ms(self.wait_time));
        td.set_kv_read_wall_time_ms(self.scan_process_time_ns / 1_000_000);
        exec_details.set_time_detail(td.clone());

        let detail = self.total_storage_stats.scan_detail();
        exec_details.set_scan_detail(detail);

        let mut exec_details_v2 = kvrpcpb::ExecDetailsV2::default();
        exec_details_v2.set_time_detail(td);
        let mut td_v2 = kvrpcpb::TimeDetailV2::default();
        td_v2.set_process_wall_time_ns(time::duration_to_ns(process_time));
        td_v2.set_process_suspend_wall_time_ns(suspend_time.as_nanos() as u64);
        td_v2.set_wait_wall_time_ns(time::duration_to_ns(self.wait_time));
        td_v2.set_kv_read_wall_time_ns(self.scan_process_time_ns);
        exec_details_v2.set_time_detail_v2(td_v2);

        let mut detail_v2 = ScanDetailV2::default();
        self.total_storage_stats.write_scan_detail(&mut detail_v2);
        with_tls_tracker(|tracker| {
            tracker.write_scan_detail(&mut detail_v2);
            tracker.write_ru_v2(exec_details_v2.mut_ru_v2());
        });
        exec_details_v2.set_scan_detail_v2(detail_v2);

        (exec_details, exec_details_v2)
    }

    pub fn on_finish_all_items(&mut self) {
        match self.current_stage {
            TrackerState::AllItemsBegan => {}
            TrackerState::ItemFinished(_) => {}
            _ => unreachable!(),
        }

        self.req_lifetime = Instant::now() - self.request_begin_at;
        self.current_stage = TrackerState::AllItemFinished;
        self.track();
    }

    /// Observes the end-to-end request duration. The histogram's sample count
    /// is the request count read by Grafana's "Total Requests" panel.
    fn observe_request_duration(&self, req_lifetime: Duration) {
        COPR_REQ_HISTOGRAM_STATIC
            .get(self.req_tag)
            .observe(time::duration_to_sec(req_lifetime));
    }

    fn track(&mut self) {
        if self.current_stage != TrackerState::AllItemFinished {
            return;
        }

        let total_storage_stats = std::mem::take(&mut self.total_storage_stats);

        if self.total_process_time > self.slow_log_threshold {
            let first_range = self.req_ctx.ranges.first();
            let some_table_id = first_range.as_ref().map(|range| {
                tidb_query_datatype::codec::table::decode_table_id(range.get_start())
                    .unwrap_or_default()
            });

            let source_stmt = self.req_ctx.context.get_source_stmt();
            with_tls_tracker(|tracker| {
                info!(#"slow_log", "slow-query";
                    "connection_id" => source_stmt.get_connection_id(),
                    "session_alias" => source_stmt.get_session_alias(),
                    "query_digest" => decode_query_digest(&tracker.req_info.resource_group_tag),
                    "region_id" => &self.req_ctx.context.get_region_id(),
                    "remote_host" => &self.req_ctx.peer,
                    "total_lifetime" => ?self.req_lifetime,
                    "wait_time" => ?self.wait_time,
                    "wait_time.schedule" => ?self.schedule_wait_time,
                    "wait_time.snapshot" => ?self.snapshot_wait_time,
                    "handler_build_time" => ?self.handler_build_time,
                    "slow_down_time" => ?self.slow_down_time,
                    "total_process_time" => ?self.total_process_time,
                    "total_suspend_time" => ?self.total_suspend_time,
                    "txn_start_ts" => self.req_ctx.txn_start_ts,
                    "table_id" => some_table_id,
                    "tag" => self.req_tag.get_str(),
                    "scan.is_desc" => self.req_ctx.is_desc_scan,
                    "scan.processed" => total_storage_stats.write.processed_keys,
                    "scan.processed_size" => total_storage_stats.processed_size,
                    "scan.total" => total_storage_stats.write.total_op_count(),
                    "scan.total_size" => total_storage_stats.total_size,
                    "scan.ranges" => self.req_ctx.ranges.len(),
                    "scan.range.first" => ?first_range,
                    "perf_stats.block_cache_hit_count" => tracker.metrics.block_cache_hit_count,
                    "perf_stats.block_read_count" => tracker.metrics.block_read_count,
                    "perf_stats.block_read_byte" => tracker.metrics.block_read_byte,
                    "perf_stats.internal_key_skipped_count"
                        => tracker.metrics.internal_key_skipped_count,
                    "perf_stats.internal_delete_skipped_count"
                        => tracker.metrics.deleted_key_skipped_count,
                    "perf_stats.ia_remote_read_segment_count"
                        => tracker.metrics.ia_remote_read_segment_count,
                    "perf_stats.ia_remote_read_segment_bytes"
                        => tracker.metrics.ia_remote_read_segment_bytes,
                    "perf_stats.ia_remote_read_segment_nanos"
                        => tracker.metrics.ia_remote_read_segment_nanos,
                    "perf_stats.ia_cache_hit_count"
                        => tracker.metrics.ia_cache_hit_count,
                )
            });
        }

        // req time
        self.observe_request_duration(self.req_lifetime);

        // wait time
        COPR_REQ_WAIT_TIME_STATIC
            .get(self.req_tag)
            .all
            .observe(time::duration_to_sec(self.wait_time));

        // schedule wait time
        COPR_REQ_WAIT_TIME_STATIC
            .get(self.req_tag)
            .schedule
            .observe(time::duration_to_sec(self.schedule_wait_time));

        // snapshot wait time
        COPR_REQ_WAIT_TIME_STATIC
            .get(self.req_tag)
            .snapshot
            .observe(time::duration_to_sec(self.snapshot_wait_time));

        // handler build time
        COPR_REQ_HANDLER_BUILD_TIME_STATIC
            .get(self.req_tag)
            .observe(time::duration_to_sec(self.handler_build_time));

        // handle time
        COPR_REQ_HANDLE_TIME_STATIC
            .get(self.req_tag)
            .observe(time::duration_to_sec(self.total_process_time));

        // scan keys
        COPR_SCAN_KEYS_STATIC
            .get(self.req_tag)
            .total
            .observe(total_storage_stats.write.total_op_count() as f64);
        COPR_SCAN_KEYS_STATIC
            .get(self.req_tag)
            .processed_keys
            .observe(total_storage_stats.write.processed_keys as f64);

        tls_collect_scan_details(self.req_tag, &total_storage_stats);

        // Only collect read query and flow statistics for user-facing
        // select/index requests. Transient scans such as analyze and checksum
        // must not feed PD flow accounting or load-based split sampling.
        // Ported from tikv#15406.
        if is_user_read_req(self.req_tag) {
            let peer = (&self.req_ctx.context).into();
            if let Some((start, end)) = self.req_ctx.encoded_key_span() {
                tls_collect_query(peer, &start, &end, self.load_based_split_enabled);
                tls_collect_read_flow(
                    peer,
                    Some(&start),
                    Some(&end),
                    &total_storage_stats,
                    self.buckets.as_ref(),
                );
            } else {
                tls_collect_query(peer, &[], &[], false);
                tls_collect_read_flow(peer, None, None, &total_storage_stats, None);
            }
        }
        self.current_stage = TrackerState::Tracked;
    }
}

impl<E: Engine> Drop for Tracker<E> {
    /// Fast-forwards tracking for requests that started on the read pool and
    /// exited early, for example during snapshot acquisition.
    fn drop(&mut self) {
        if self.current_stage == TrackerState::Initialized {
            // The request was rejected before entering the read pool, for
            // example by memory quota admission. The normal tracking chain
            // below never runs, so record the request duration here to keep the
            // request count and latency histogram accurate. Region load and
            // flow statistics stay skipped because no data was read.
            self.req_lifetime = Instant::now() - self.request_begin_at;
            self.observe_request_duration(self.req_lifetime);
            self.current_stage = TrackerState::Tracked;
            return;
        }
        if let TrackerState::Scheduled(_) = self.current_stage {
            self.on_snapshot_finished();
        }
        if let TrackerState::SnapshotRetrieved(_) = self.current_stage {
            self.on_slow_down();
        }
        if let TrackerState::SlowDown(_) = self.current_stage {
            self.on_begin_all_items();
        }
        if let TrackerState::ItemBegan(_) = self.current_stage {
            self.on_finish_item();
        }
        if self.current_stage == TrackerState::AllItemsBegan {
            self.on_finish_all_items();
        }
        if let TrackerState::ItemFinished(_) = self.current_stage {
            self.on_finish_all_items();
        }
    }
}

impl<E: Engine> HeapSize for Tracker<E> {
    fn approximate_heap_size(&self) -> usize {
        self.req_ctx.approximate_heap_size()
            + self
                .buckets
                .as_ref()
                .map_or(0, |b| b.approximate_heap_size())
    }
}

#[cfg(test)]
mod tests {
    use std::thread;

    use futures::{channel::oneshot, executor::block_on};
    use pd_client::BucketMeta;
    use raftstore::store::{RegionPeerId, util::build_key_range};
    use tikv_kv::BTreeEngine;
    use tikv_util::{
        codec::bytes::encode_bytes_maybe_empty,
        yatp_pool::{TaskMetadata, Turns},
    };

    use super::*;
    use crate::coprocessor::tests::req_ctx;

    fn reset_metrics() -> tikv_util::DeferContext<impl FnOnce()> {
        let clear = || TLS_COP_METRICS.with(|m| m.borrow_mut().clear_for_test());
        clear();
        tikv_util::DeferContext::new(clear)
    }

    #[test]
    fn test_track_range_and_bucket_accounting() {
        let _reset = reset_metrics();
        type Span<'a> = (&'a [u8], &'a [u8]);
        type Case<'a> = (&'a [Span<'a>], bool, Option<Span<'a>>, Option<[u64; 2]>);
        let cases: &[Case<'_>] = &[
            (
                &[(b"p", b""), (b"x", b"z")],
                true,
                Some((b"p", b"")),
                Some([0, 64]),
            ),
            (&[(b"", b"")], true, Some((b"", b"")), Some([64, 0])),
            (&[(b"b", b"d")], false, None, Some([64, 0])),
            (&[], true, None, None),
            (&[(b"z", b"a")], true, None, None),
            (&[(b"b", b"b")], true, None, None),
        ];
        for (index, &(ranges, enabled, expected_span, expected_bytes)) in cases.iter().enumerate() {
            let region_id = index as u64 + 1;
            let mut context = kvrpcpb::Context::default();
            context.set_region_id(region_id);
            context.mut_peer().set_id(11);
            let req = req_ctx(context, ranges, true);
            let mut tracker = Tracker::<BTreeEngine>::new(req, ReqTag::select, Duration::ZERO);
            tracker.load_based_split_enabled = enabled;
            tracker.buckets = Some(Arc::new(BucketMeta {
                region_id,
                keys: vec![vec![], encode_bytes_maybe_empty(b"m"), vec![]],
                ..Default::default()
            }));
            tracker.total_storage_stats.write.flow_stats.read_keys = 7;
            tracker.total_storage_stats.write.flow_stats.read_bytes = 64;
            tracker.on_scheduled();
            drop(tracker);

            TLS_COP_METRICS.with(|m| {
                let metrics = m.borrow();
                let stats = metrics.local_read_stats();
                let peer = RegionPeerId::new(region_id, 11);
                let region = &stats.region_infos[&peer];
                assert_eq!(region.query_stats.get_read_query_num(), 1);
                assert_eq!((region.flow.read_keys, region.flow.read_bytes), (7, 64));
                let expected = expected_span.map(|(start, end)| {
                    let start = encode_bytes_maybe_empty(start);
                    let end = encode_bytes_maybe_empty(end);
                    build_key_range(&start, &end, false)
                });
                assert_eq!(region.key_ranges.first(), expected.as_ref());
                assert_eq!(region.key_ranges.len(), usize::from(expected.is_some()));
                let buckets = &stats.region_buckets;
                let bytes = buckets.get(&peer).map(|b| b.stats.read_bytes.as_slice());
                assert_eq!(bytes, expected_bytes.as_ref().map(|bytes| bytes.as_slice()));
            });
        }
    }

    #[test]
    fn test_process_time_counts_cpu_time_of_other_threads() {
        const CHARGED: Duration = Duration::from_secs(1);

        let turns = Turns::new(
            1,
            None,
            Arc::new(|task| {
                thread::spawn(|| block_on(task));
            }),
        );
        let metadata = TaskMetadata {
            keyspace_id: 0,
            fair_cpu_admission: None,
        };
        let (tx, rx) = oneshot::channel();
        turns.spawn(metadata, 1, None, async move {
            let req = req_ctx(kvrpcpb::Context::default(), &[], true);
            let mut tracker = Tracker::<BTreeEngine>::new(req, ReqTag::select, Duration::ZERO);
            tracker.on_scheduled();
            tracker.on_snapshot_finished();
            tracker.on_slow_down();
            tracker.on_begin_all_items();
            tracker.on_begin_item();
            tracker.on_finish_item();
            // The request waited for the other thread a little longer than
            // that one worked.
            tracker.total_suspend_time = CHARGED + Duration::from_millis(1);
            tracker.on_begin_item();
            YatpDispatchContext::charge(CHARGED);
            tracker.on_finish_item();
            tx.send((tracker.total_process_time, tracker.total_suspend_time))
                .unwrap();
        });
        let (process_time, suspend_time) = block_on(rx).unwrap();
        assert!(process_time >= CHARGED, "{:?}", process_time);
        assert!(suspend_time < CHARGED, "{:?}", suspend_time);
    }

    #[test]
    fn test_drop_initialized_tracker_records_request_duration_without_region_stats() {
        let _reset = reset_metrics();
        let mut context = kvrpcpb::Context::default();
        context.set_region_id(1);
        context.mut_peer().set_id(11);
        let req = req_ctx(context, &[(b"a", b"z")], false);

        // Index checksum requests are otherwise unused in the library tests.
        let req_tag = ReqTag::checksum_index;
        let local_histogram = COPR_REQ_HISTOGRAM_STATIC.get(req_tag);
        let histogram = COPR_REQ_HISTOGRAM_VEC.with_label_values(&[req_tag.get_str()]);
        local_histogram.flush();
        let before = histogram.get_sample_count();

        // Dropping an `Initialized` tracker models a request rejected by
        // admission control before it entered the read pool.
        for tag in [ReqTag::select, req_tag] {
            let mut tracker = Tracker::<BTreeEngine>::new(req.clone(), tag, Duration::ZERO);
            tracker.load_based_split_enabled = true;
            tracker.total_storage_stats.write.flow_stats.read_keys = 5;
            drop(tracker);
        }

        local_histogram.flush();
        assert_eq!(
            histogram.get_sample_count(),
            before + 1,
            "request duration should be observed exactly once",
        );
        TLS_COP_METRICS.with(|m| {
            let metrics = m.borrow();
            assert!(metrics.local_read_stats().is_empty());
            assert!(metrics.local_scan_details().is_empty());
        });
    }

    #[test]
    fn test_drop_tracks_scheduled_reads_only_for_user_requests() {
        let _reset = reset_metrics();
        for (region_id, tag, scheduled) in [
            (1, ReqTag::index, false),
            (2, ReqTag::analyze_table, true),
            (3, ReqTag::select, true),
        ] {
            let mut context = kvrpcpb::Context::default();
            context.set_region_id(region_id);
            context.mut_peer().set_id(11);
            let req = req_ctx(context, &[(b"a", b"z")], false);
            let mut tracker = Tracker::<BTreeEngine>::new(req, tag, Duration::ZERO);
            tracker.load_based_split_enabled = true;
            tracker.total_storage_stats.write.flow_stats.read_keys = 5;
            if scheduled {
                tracker.on_scheduled();
            }
            drop(tracker);
        }
        TLS_COP_METRICS.with(|m| {
            let metrics = m.borrow();
            assert!(!metrics.local_scan_details().contains_key(&ReqTag::index));
            assert!(
                metrics
                    .local_scan_details()
                    .contains_key(&ReqTag::analyze_table)
            );
            let stats = metrics.local_read_stats();
            let peer = RegionPeerId::new(3, 11);
            assert_eq!(stats.region_infos.len(), 1);
            assert_eq!(
                stats.region_infos[&peer].query_stats.get_read_query_num(),
                1
            );
            assert_eq!(stats.region_infos[&peer].flow.read_keys, 5);
        });
    }
}
