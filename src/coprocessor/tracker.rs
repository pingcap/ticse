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
};
use txn_types::Key;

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
    item_suspend_time: Duration,
    total_suspend_time: Duration,

    item_process_time: Duration,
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
            item_process_time: Duration::default(),
            item_suspend_time: Duration::default(),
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

    #[cfg(test)]
    pub fn set_load_based_split_enabled(&mut self, enabled: bool) {
        self.load_based_split_enabled = enabled;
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
                self.item_suspend_time = now - at;
                self.total_suspend_time += self.item_suspend_time;
            }
            _ => unreachable!(),
        }

        self.current_stage = TrackerState::ItemBegan(now);
    }

    pub fn on_finish_item(&mut self, some_storage_stats: Option<Statistics>) {
        if let TrackerState::ItemBegan(at) = self.current_stage {
            let now = Instant::now();
            self.item_process_time = now - at;
            self.total_process_time += self.item_process_time;
            if let Some(storage_stats) = some_storage_stats {
                self.total_storage_stats.add(&storage_stats);
            }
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

    /// Get current item's ExecDetail according to previous collected metrics.
    /// TiDB asks for ExecDetail to be printed in its log.
    /// WARN: TRY BEST NOT TO USE THIS FUNCTION.
    pub fn get_item_exec_details(&self) -> (kvrpcpb::ExecDetails, kvrpcpb::ExecDetailsV2) {
        if let TrackerState::ItemFinished(_) = self.current_stage {
            self.exec_details(self.item_process_time, self.item_suspend_time)
        } else {
            unreachable!()
        }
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
        COPR_REQ_HISTOGRAM_STATIC
            .get(self.req_tag)
            .observe(time::duration_to_sec(self.req_lifetime));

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
            let region_id = self.req_ctx.context.get_region_id();
            match self.req_ctx.raw_key_span() {
                Some((raw_start, raw_end)) => {
                    let start_key = Key::from_raw_maybe_unbounded(raw_start);
                    let end_key = Key::from_raw_maybe_unbounded(raw_end);
                    let start_bytes = start_key
                        .as_ref()
                        .map_or(&[][..], |k| k.as_encoded().as_slice());
                    let end_bytes = end_key
                        .as_ref()
                        .map_or(&[][..], |k| k.as_encoded().as_slice());
                    let valid_span = end_bytes.is_empty() || start_bytes <= end_bytes;
                    tls_collect_query(
                        region_id,
                        start_bytes,
                        end_bytes,
                        self.load_based_split_enabled && valid_span,
                    );
                    tls_collect_read_flow(
                        region_id,
                        valid_span.then_some(start_bytes),
                        valid_span.then_some(end_bytes),
                        &total_storage_stats,
                        self.buckets.as_ref(),
                    );
                }
                None => {
                    tls_collect_query(region_id, &[], &[], false);
                    tls_collect_read_flow(
                        region_id,
                        None,
                        None,
                        &total_storage_stats,
                        self.buckets.as_ref(),
                    );
                }
            }
        }
        self.current_stage = TrackerState::Tracked;
    }
}

impl<E: Engine> Drop for Tracker<E> {
    /// `Tracker` may be dropped without calling `on_begin_all_items` after the
    /// task has been scheduled on a read-pool worker (for example, if deadline
    /// check or snapshot acquisition fails). Fast-forward any remaining stages
    /// in that case, but ignore trackers dropped in `TrackerState::Initialized`
    /// before execution ever started (such as requests rejected during memory
    /// quota or read-pool admission on the caller thread).
    fn drop(&mut self) {
        if self.current_stage == TrackerState::Initialized {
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
            self.on_finish_item(None);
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
    use std::{sync::Arc, time::Duration, vec};

    use kvproto::{coprocessor as coppb, kvrpcpb};
    use pd_client::BucketMeta;
    use tikv_kv::{BTreeEngine, Engine};
    use tikv_util::DeferContext;
    use txn_types::Key;

    use super::{ReqContext, ReqTag, TLS_COP_METRICS, TimeStamp, Tracker};
    use crate::storage::Statistics;

    fn reset_tls_cop_metrics() -> DeferContext<impl FnOnce()> {
        TLS_COP_METRICS.with(|m| m.borrow_mut().clear_for_test());
        DeferContext::new(|| {
            TLS_COP_METRICS.with(|m| m.borrow_mut().clear_for_test());
        })
    }

    fn make_key_range(start: &[u8], end: &[u8]) -> coppb::KeyRange {
        let mut range = coppb::KeyRange::default();
        range.set_start(start.to_vec());
        range.set_end(end.to_vec());
        range
    }

    fn make_req_ctx(
        region_id: u64,
        ranges: Vec<coppb::KeyRange>,
        is_desc_scan: Option<bool>,
    ) -> ReqContext {
        let mut context = kvrpcpb::Context::default();
        context.set_region_id(region_id);
        ReqContext::new(
            context,
            ranges,
            Duration::from_secs(0),
            None,
            is_desc_scan,
            TimeStamp::max(),
            None,
            None,
        )
    }

    fn advance_to_begin_all_items<E: Engine>(tracker: &mut Tracker<E>) {
        tracker.on_scheduled();
        tracker.on_snapshot_finished();
        tracker.on_slow_down();
        tracker.on_begin_all_items();
    }

    #[test]
    fn test_track() {
        let _tls_guard = reset_tls_cop_metrics();

        let req_ctx = make_req_ctx(
            1,
            vec![make_key_range(
                &[
                    116, 128, 0, 0, 0, 0, 0, 0, 184, 95, 114, 128, 0, 0, 0, 0, 0, 70, 67,
                ],
                &[
                    116, 128, 0, 0, 0, 0, 0, 0, 184, 95, 114, 128, 0, 0, 0, 0, 0, 70, 167,
                ],
            )],
            None,
        );
        let mut track: Tracker<BTreeEngine> =
            Tracker::new(req_ctx, ReqTag::select, Duration::default());
        track.set_load_based_split_enabled(false);
        let mut bucket = BucketMeta::default();
        bucket.region_id = 1;
        bucket.version = 1;
        bucket.keys = vec![
            vec![
                116, 128, 0, 0, 0, 0, 0, 0, 255, 179, 95, 114, 128, 0, 0, 0, 0, 255, 0, 175, 155,
                0, 0, 0, 0, 0, 250,
            ],
            vec![
                116, 128, 0, 255, 255, 255, 255, 255, 255, 254, 0, 0, 0, 0, 0, 0, 0, 248,
            ],
        ];
        track.buckets = Some(Arc::new(bucket));

        let mut stat = Statistics::default();
        stat.write.flow_stats.read_keys = 10;
        track.total_storage_stats = stat;

        advance_to_begin_all_items(&mut track);
        track.on_finish_all_items();
        drop(track);
        TLS_COP_METRICS.with(|m| {
            assert_eq!(
                10,
                m.borrow()
                    .local_read_stats()
                    .region_infos
                    .get(&1)
                    .unwrap()
                    .flow
                    .read_keys
            );
            assert_eq!(
                vec![10],
                m.borrow()
                    .local_read_stats()
                    .region_buckets
                    .get(&1)
                    .unwrap()
                    .stats
                    .read_keys
            );
            let metrics = m.borrow();
            let region_info = &metrics.local_read_stats().region_infos[&1];
            assert_eq!(region_info.query_stats.get_read_query_num(), 1);
            assert!(region_info.key_ranges.is_empty());
            assert_eq!(region_info.key_ranges.capacity(), 0);
        });
    }

    // Transient reads such as analyze and checksum must not feed PD flow
    // accounting or load-based split sampling.
    #[test]
    fn test_track_skips_read_stats_for_transient_reqs() {
        let _tls_guard = reset_tls_cop_metrics();

        for req_tag in [
            ReqTag::analyze_table,
            ReqTag::analyze_index,
            ReqTag::analyze_full_sampling,
            ReqTag::checksum_table,
            ReqTag::checksum_index,
        ] {
            let req_ctx = make_req_ctx(1, vec![make_key_range(b"a", b"z")], None);
            let mut track: Tracker<BTreeEngine> =
                Tracker::new(req_ctx, req_tag, Duration::default());
            track.set_load_based_split_enabled(true);

            let mut stat = Statistics::default();
            stat.write.flow_stats.read_keys = 10;
            track.total_storage_stats = stat;

            advance_to_begin_all_items(&mut track);
            track.on_finish_all_items();
            drop(track);
        }
        TLS_COP_METRICS.with(|m| {
            let metrics = m.borrow();
            assert!(!metrics.local_scan_details().is_empty());
            assert!(metrics.local_read_stats().region_infos.is_empty());
            assert!(metrics.local_read_stats().region_buckets.is_empty());
        });
    }

    #[test]
    fn test_track_descending_scan_records_ascending_key_range() {
        let _tls_guard = reset_tls_cop_metrics();

        let req_ctx = make_req_ctx(
            1,
            vec![
                make_key_range(b"t_a", b"t_d"),
                make_key_range(b"t_m", b"t_z"),
            ],
            Some(true),
        );
        let mut track: Tracker<BTreeEngine> =
            Tracker::new(req_ctx, ReqTag::select, Duration::default());
        track.set_load_based_split_enabled(true);
        advance_to_begin_all_items(&mut track);
        track.on_finish_all_items();
        drop(track);

        TLS_COP_METRICS.with(|m| {
            let metrics = m.borrow();
            let region_info = &metrics.local_read_stats().region_infos[&1];
            assert_eq!(region_info.query_stats.get_read_query_num(), 1);
            assert_eq!(region_info.key_ranges.len(), 1);
            let key_range = &region_info.key_ranges[0];
            let expected_start = Key::from_raw(b"t_a").into_encoded();
            let expected_end = Key::from_raw(b"t_z").into_encoded();
            assert_eq!(key_range.get_start_key(), expected_start.as_slice());
            assert_eq!(key_range.get_end_key(), expected_end.as_slice());
            assert!(key_range.get_start_key() < key_range.get_end_key());
        });
    }

    #[test]
    fn test_track_empty_and_inverted_ranges_use_count_only_query_accounting() {
        let _tls_guard = reset_tls_cop_metrics();

        let empty_ctx = make_req_ctx(1, vec![], Some(false));
        let mut empty_track: Tracker<BTreeEngine> =
            Tracker::new(empty_ctx, ReqTag::select, Duration::default());
        empty_track.set_load_based_split_enabled(true);
        advance_to_begin_all_items(&mut empty_track);
        empty_track.on_finish_all_items();
        drop(empty_track);

        let inverted_ctx = make_req_ctx(2, vec![make_key_range(b"z", b"a")], Some(false));
        let mut inverted_track: Tracker<BTreeEngine> =
            Tracker::new(inverted_ctx, ReqTag::select, Duration::default());
        inverted_track.set_load_based_split_enabled(true);
        advance_to_begin_all_items(&mut inverted_track);
        inverted_track.on_finish_all_items();
        drop(inverted_track);

        TLS_COP_METRICS.with(|m| {
            let metrics = m.borrow();
            for region_id in [1, 2] {
                let region_info = &metrics.local_read_stats().region_infos[&region_id];
                assert_eq!(region_info.query_stats.get_read_query_num(), 1);
                assert!(region_info.key_ranges.is_empty());
            }
        });
    }

    #[test]
    fn test_track_multi_range_preserves_earlier_unbounded_end() {
        let _tls_guard = reset_tls_cop_metrics();

        let req_ctx = make_req_ctx(
            1,
            vec![make_key_range(b"a", b""), make_key_range(b"m", b"z")],
            Some(false),
        );
        let mut track: Tracker<BTreeEngine> =
            Tracker::new(req_ctx, ReqTag::select, Duration::default());
        track.set_load_based_split_enabled(true);
        advance_to_begin_all_items(&mut track);
        track.on_finish_all_items();
        drop(track);

        TLS_COP_METRICS.with(|m| {
            let metrics = m.borrow();
            let region_info = &metrics.local_read_stats().region_infos[&1];
            assert_eq!(region_info.query_stats.get_read_query_num(), 1);
            assert_eq!(region_info.key_ranges.len(), 1);
            let key_range = &region_info.key_ranges[0];
            let expected_start = Key::from_raw(b"a").into_encoded();
            assert_eq!(key_range.get_start_key(), expected_start.as_slice());
            assert!(key_range.get_end_key().is_empty());
        });
    }

    #[test]
    fn test_track_unbounded_bounds_preserve_empty_keys_and_merge_buckets() {
        let _tls_guard = reset_tls_cop_metrics();

        // Full unbounded scan `["", "")` on region 1 with buckets `["", "m")`, `["m",
        // "")`.
        let req_ctx = make_req_ctx(1, vec![make_key_range(b"", b"")], Some(false));
        let mut track: Tracker<BTreeEngine> =
            Tracker::new(req_ctx, ReqTag::select, Duration::default());
        track.set_load_based_split_enabled(true);
        let mut bucket_1 = BucketMeta::default();
        bucket_1.region_id = 1;
        bucket_1.version = 1;
        bucket_1.keys = vec![vec![], Key::from_raw(b"m").into_encoded(), vec![]];
        track.buckets = Some(Arc::new(bucket_1));
        track.total_storage_stats.write.flow_stats.read_keys = 7;
        advance_to_begin_all_items(&mut track);
        track.on_finish_all_items();
        drop(track);

        // Open-ended scan `["p", "")` on region 2 with bounded buckets `["a", "m")`,
        // `["m", "z")` and region 3 with unbounded tail bucket `["a", "m")`, `["m",
        // "")`. Encoding `b""` with `Key::from_raw(b"")` would produce a 9-byte
        // slice smaller than `Key::from_raw(b"a")`, causing
        // `merge_bucket_stats` on region 2 to drop the read flow and
        // `Samples::evaluate` on both regions to see a non-empty end.
        for (region_id, last_bucket_key, read_keys) in [
            (2, Key::from_raw(b"z").into_encoded(), 13usize),
            (3, vec![], 19usize),
        ] {
            let req_ctx = make_req_ctx(region_id, vec![make_key_range(b"p", b"")], Some(true));
            let mut track: Tracker<BTreeEngine> =
                Tracker::new(req_ctx, ReqTag::index, Duration::default());
            track.set_load_based_split_enabled(true);
            let mut bucket = BucketMeta::default();
            bucket.region_id = region_id;
            bucket.version = 1;
            bucket.keys = vec![
                Key::from_raw(b"a").into_encoded(),
                Key::from_raw(b"m").into_encoded(),
                last_bucket_key,
            ];
            track.buckets = Some(Arc::new(bucket));
            track.total_storage_stats.write.flow_stats.read_keys = read_keys;
            advance_to_begin_all_items(&mut track);
            track.on_finish_all_items();
            drop(track);
        }

        TLS_COP_METRICS.with(|m| {
            let metrics = m.borrow();
            let read_stats = metrics.local_read_stats();

            let r1_range = &read_stats.region_infos[&1].key_ranges[0];
            assert!(r1_range.get_start_key().is_empty());
            assert!(r1_range.get_end_key().is_empty());
            assert_eq!(read_stats.region_buckets[&1].stats.read_keys, vec![7, 0]);

            let expected_p = Key::from_raw(b"p").into_encoded();
            for (region_id, expected_keys) in [(2, 13u64), (3, 19u64)] {
                let kr = &read_stats.region_infos[&region_id].key_ranges[0];
                assert_eq!(kr.get_start_key(), expected_p.as_slice());
                assert!(kr.get_end_key().is_empty());
                assert_eq!(
                    read_stats.region_buckets[&region_id].stats.read_keys,
                    vec![0, expected_keys]
                );
            }
        });
    }

    #[test]
    fn test_drop_unscheduled_tracker_is_noop_while_scheduled_fast_forwards() {
        let _tls_guard = reset_tls_cop_metrics();

        // Dropping while still in `TrackerState::Initialized` (rejected before
        // scheduling on the read pool) must not record scan details, query
        // counts, or flow stats.
        let req_ctx = make_req_ctx(1, vec![make_key_range(b"a", b"z")], Some(false));
        let mut unscheduled: Tracker<BTreeEngine> =
            Tracker::new(req_ctx, ReqTag::select, Duration::default());
        unscheduled.set_load_based_split_enabled(true);
        unscheduled.total_storage_stats.write.flow_stats.read_keys = 42;
        drop(unscheduled);

        TLS_COP_METRICS.with(|m| {
            let metrics = m.borrow();
            assert!(metrics.local_scan_details().is_empty());
            assert!(metrics.local_read_stats().region_infos.is_empty());
            assert!(metrics.local_read_stats().region_buckets.is_empty());
        });

        // Aborting after `on_scheduled` (e.g. deadline exceeded or snapshot error)
        // fast-forwards and records once.
        let req_ctx = make_req_ctx(10, vec![make_key_range(b"a", b"z")], Some(false));
        let mut scheduled: Tracker<BTreeEngine> =
            Tracker::new(req_ctx, ReqTag::select, Duration::default());
        scheduled.set_load_based_split_enabled(true);
        scheduled.total_storage_stats.write.flow_stats.read_keys = 5;
        scheduled.on_scheduled();
        drop(scheduled);

        // Aborting after `on_slow_down` (e.g. CPU token pre-admission failure)
        // also fast-forwards and records once.
        let req_ctx = make_req_ctx(20, vec![make_key_range(b"a", b"z")], Some(false));
        let mut slow_down: Tracker<BTreeEngine> =
            Tracker::new(req_ctx, ReqTag::index, Duration::default());
        slow_down.set_load_based_split_enabled(true);
        slow_down.total_storage_stats.write.flow_stats.read_keys = 8;
        slow_down.on_scheduled();
        slow_down.on_snapshot_finished();
        slow_down.on_slow_down();
        drop(slow_down);

        TLS_COP_METRICS.with(|m| {
            let metrics = m.borrow();
            let read_stats = metrics.local_read_stats();
            assert!(!read_stats.region_infos.contains_key(&1));

            let expected_start = Key::from_raw(b"a").into_encoded();
            let expected_end = Key::from_raw(b"z").into_encoded();
            for (region_id, expected_keys) in [(10, 5), (20, 8)] {
                let region_info = &read_stats.region_infos[&region_id];
                assert_eq!(region_info.query_stats.get_read_query_num(), 1);
                assert_eq!(region_info.flow.read_keys, expected_keys);
                assert_eq!(region_info.key_ranges.len(), 1);
                assert_eq!(
                    region_info.key_ranges[0].get_start_key(),
                    expected_start.as_slice()
                );
                assert_eq!(
                    region_info.key_ranges[0].get_end_key(),
                    expected_end.as_slice()
                );
            }
        });
    }
}
