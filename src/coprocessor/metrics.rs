// Copyright 2016 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{cell::RefCell, mem, sync::Arc};

use collections::HashMap;
use kvproto::pdpb::QueryKind;
use lazy_static::lazy_static;
use pd_client::BucketMeta;
use prometheus::*;
use prometheus_static_metric::*;
use raftstore::store::{ReadStats, is_load_based_split_enabled, util::build_key_range};
use tikv_util::memory::MemoryQuota;

use crate::{
    server::metrics::{GcKeysCF, GcKeysDetail},
    storage::{FlowStatsReporter, Statistics},
};

make_auto_flush_static_metric! {
    pub label_enum ReqTag {
        select,
        index,
        db9_select,
        db9_index,
        // For AnalyzeType::{TypeColumn,TypeMixed}.
        analyze_table,
        // For AnalyzeType::{TypeIndex,TypeCommonHandle}.
        analyze_index,
        // For AnalyzeType::TypeFullSampling.
        analyze_full_sampling,
        checksum_table,
        checksum_index,
        test,
    }

    pub label_enum CF {
        default,
        lock,
        write,
    }

    pub label_enum ScanKeysKind {
        processed_keys,
        total,
    }

    pub label_enum ScanKind {
        processed_keys,
        get,
        next,
        prev,
        seek,
        seek_for_prev,
        over_seek_bound,
        next_tombstone,
        prev_tombstone,
        seek_tombstone,
        seek_for_prev_tombstone,
        raw_value_tombstone,
        bypass_resolved,
        readthrough,
        readthrough_used,
    }

    pub label_enum WaitType {
        all,
        schedule,
        snapshot,
    }

    pub label_enum MemLockCheckResult {
        unlocked,
        locked,
    }

    pub struct CoprReqHistogram: LocalHistogram {
        "req" => ReqTag,
    }

    pub struct ReqWaitHistogram: LocalHistogram {
        "req" => ReqTag,
        "type" => WaitType,
    }

    pub struct CoprScanKeysHistogram: LocalHistogram {
        "req" => ReqTag,
        "kind" => ScanKeysKind,
    }

    pub struct CoprScanDetails : LocalIntCounter {
        "req" => ReqTag,
        "cf" => CF,
        "tag" => ScanKind,
    }

    pub struct MemLockCheckHistogramVec: LocalHistogram {
        "result" => MemLockCheckResult,
    }
}

pub(crate) fn is_user_read_req(req_tag: ReqTag) -> bool {
    matches!(
        req_tag,
        ReqTag::select | ReqTag::index | ReqTag::db9_select | ReqTag::db9_index
    )
}

lazy_static! {
    pub static ref COPR_REQ_HISTOGRAM_VEC: HistogramVec = register_histogram_vec!(
        "tikv_coprocessor_request_duration_seconds",
        "Bucketed histogram of coprocessor request duration",
        &["req"],
        exponential_buckets(0.00001, 2.0, 26).unwrap()
    )
    .unwrap();
    pub static ref COPR_REQ_HISTOGRAM_STATIC: CoprReqHistogram =
        auto_flush_from!(COPR_REQ_HISTOGRAM_VEC, CoprReqHistogram);
    pub static ref COPR_REQ_HANDLE_TIME: HistogramVec = register_histogram_vec!(
        "tikv_coprocessor_request_handle_seconds",
        "Bucketed histogram of coprocessor handle request duration",
        &["req"],
        exponential_buckets(0.00001, 2.0, 26).unwrap()
    )
    .unwrap();
    pub static ref COPR_REQ_HANDLE_TIME_STATIC: CoprReqHistogram =
        auto_flush_from!(COPR_REQ_HANDLE_TIME, CoprReqHistogram);
    pub static ref COPR_REQ_WAIT_TIME: HistogramVec = register_histogram_vec!(
        "tikv_coprocessor_request_wait_seconds",
        "Bucketed histogram of coprocessor request wait duration",
        &["req", "type"],
        exponential_buckets(0.00001, 2.0, 26).unwrap()
    )
    .unwrap();
    pub static ref COPR_REQ_WAIT_TIME_STATIC: ReqWaitHistogram =
        auto_flush_from!(COPR_REQ_WAIT_TIME, ReqWaitHistogram);
    pub static ref COPR_REQ_HANDLER_BUILD_TIME: HistogramVec = register_histogram_vec!(
        "tikv_coprocessor_request_handler_build_seconds",
        "Bucketed histogram of coprocessor request handler build duration",
        &["req"],
        exponential_buckets(0.00001, 2.0, 26).unwrap()
    )
    .unwrap();
    pub static ref COPR_REQ_HANDLER_BUILD_TIME_STATIC: CoprReqHistogram =
        auto_flush_from!(COPR_REQ_HANDLER_BUILD_TIME, CoprReqHistogram);
    pub static ref COPR_REQ_ERROR: IntCounterVec = register_int_counter_vec!(
        "tikv_coprocessor_request_error",
        "Total number of push down request error.",
        &["reason"]
    )
    .unwrap();
    pub static ref COPR_SCAN_KEYS: HistogramVec = register_histogram_vec!(
        "tikv_coprocessor_scan_keys",
        "Bucketed histogram of coprocessor per request scan keys",
        &["req", "kind"],
        exponential_buckets(1.0, 2.0, 20).unwrap()
    )
    .unwrap();
    pub static ref COPR_SCAN_KEYS_STATIC: CoprScanKeysHistogram =
        auto_flush_from!(COPR_SCAN_KEYS, CoprScanKeysHistogram);
    pub static ref COPR_SCAN_DETAILS: IntCounterVec = register_int_counter_vec!(
        "tikv_coprocessor_scan_details",
        "Bucketed counter of coprocessor scan details for each CF",
        &["req", "cf", "tag"]
    )
    .unwrap();
    pub static ref COPR_SCAN_DETAILS_STATIC: CoprScanDetails =
        auto_flush_from!(COPR_SCAN_DETAILS, CoprScanDetails);
    pub static ref COPR_DAG_REQ_COUNT: IntCounterVec = register_int_counter_vec!(
        "tikv_coprocessor_dag_request_count",
        "Total number of DAG requests",
        &["vec_type"]
    )
    .unwrap();
    pub static ref COPR_RESP_SIZE: IntCounter = register_int_counter!(
        "tikv_coprocessor_response_bytes",
        "Total bytes of response body"
    )
    .unwrap();
    pub static ref COPR_REMOTE_DAG_ESTIMATE_BLOCKS_HISTOGRAM: Histogram = register_histogram!(
        "tikv_coprocessor_remote_dag_estimate_blocks",
        "Bucketed histogram of remote dag estimate blocks",
        exponential_buckets(1.0, 2.0, 20).unwrap()
    ).unwrap();
    pub static ref COPR_REMOTE_PROCESSED_SIZE: IntCounter = register_int_counter!(
        "tikv_coprocessor_remote_processed_size",
        "Total size of remote coprocessor processed data",
    ).unwrap();
    pub static ref COPR_REMOTE_TOTAL_SIZE: IntCounter = register_int_counter!(
        "tikv_coprocessor_remote_total_size",
        "Total size of remote coprocessor processed total data",
    ).unwrap();
    pub static ref COPR_REMOTE_DECISION_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_coprocessor_remote_decision_total",
        "Total number of remote coprocessor routing decisions by result and reason",
        &["result", "reason"],
    )
    .unwrap();
    pub static ref COPR_REMOTE_DECISION_DURATION_HISTOGRAM: HistogramVec = register_histogram_vec!(
        "tikv_coprocessor_remote_decision_duration_seconds",
        "Process duration of coprocessor requests that the routing decision kept local, by reason",
        &["reason"],
        // 0.5ms to ~4min: random-read requests take ms, large local scans take minutes.
        exponential_buckets(0.0005, 2.0, 20).unwrap()
    )
    .unwrap();
    pub static ref COPR_REMOTE_FALLBACK_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_coprocessor_remote_fallback_total",
        "Total number of remote coprocessor requests that fall back to local execution",
        &["reason"],
    )
    .unwrap();
    pub static ref COPR_REMOTE_ANALYZE_BATCH_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_coprocessor_remote_analyze_batch_total",
        "Total number of remote Analyze batches by result and V1 fallback reason",
        &["result", "reason"],
    )
    .unwrap();
    pub static ref COPR_REMOTE_TOPN_PAGING_REWRITE_TOTAL: IntCounter = register_int_counter!(
        "tikv_coprocessor_remote_topn_paging_rewrite_total",
        "Total number of remote TopN requests whose paging size is rewritten before dispatch",
    )
    .unwrap();
    pub static ref COPR_DB9_STRING_OUTPUT_LIMIT_EXCEEDED: IntCounterVec = register_int_counter_vec!(
        "tikv_coprocessor_db9_string_output_limit_exceeded_total",
        "Total number of DB9 string output limit errors by evaluation context",
        &["context"],
    )
    .unwrap();
    pub static ref COPR_REMOTE_TOTAL_CPU_RATIO: Gauge = register_gauge!(
        "tikv_coprocessor_remote_total_cpu_ratio",
        "Latest observed total CPU ratio used by remote coprocessor load-aware decisions",
    )
    .unwrap();
    pub static ref COPR_DELEGATE_LEGACY_REQUEST_TOTAL: IntCounter = register_int_counter!(
        "tikv_coprocessor_delegate_legacy_request_total",
        "Total number of legacy delegate coprocessor requests bypassing the coprocessor memory quota admission path",
    )
    .unwrap();
    pub static ref MEM_LOCK_CHECK_HISTOGRAM_VEC: HistogramVec =
        register_histogram_vec!(
            "tikv_coprocessor_mem_lock_check_duration_seconds",
            "Duration of memory lock checking for coprocessor",
            &["result"],
            exponential_buckets(1e-6f64, 4f64, 10).unwrap() // 1us ~ 262ms
        )
        .unwrap();
    pub static ref MEM_LOCK_CHECK_HISTOGRAM_VEC_STATIC: MemLockCheckHistogramVec =
        auto_flush_from!(MEM_LOCK_CHECK_HISTOGRAM_VEC, MemLockCheckHistogramVec);
}

pub struct CopLocalMetrics {
    local_scan_details: HashMap<ReqTag, Statistics>,
    local_read_stats: ReadStats,
    read_stats_window_start: tikv_util::time::Instant,
}

impl CopLocalMetrics {
    #[cfg(test)]
    pub fn local_read_stats(&self) -> &ReadStats {
        &self.local_read_stats
    }
}

thread_local! {
    pub static TLS_COP_METRICS: RefCell<CopLocalMetrics> = RefCell::new(
        CopLocalMetrics {
            local_scan_details: HashMap::default(),
            local_read_stats: ReadStats::default(),
            read_stats_window_start: tikv_util::time::Instant::now_coarse(),
        }
    );
}

impl From<GcKeysCF> for CF {
    fn from(cf: GcKeysCF) -> CF {
        match cf {
            GcKeysCF::default => CF::default,
            GcKeysCF::lock => CF::lock,
            GcKeysCF::write => CF::write,
        }
    }
}

impl From<GcKeysDetail> for ScanKind {
    fn from(detail: GcKeysDetail) -> ScanKind {
        match detail {
            GcKeysDetail::processed_keys => ScanKind::processed_keys,
            GcKeysDetail::get => ScanKind::get,
            GcKeysDetail::next => ScanKind::next,
            GcKeysDetail::prev => ScanKind::prev,
            GcKeysDetail::seek => ScanKind::seek,
            GcKeysDetail::seek_for_prev => ScanKind::seek_for_prev,
            GcKeysDetail::over_seek_bound => ScanKind::over_seek_bound,
            GcKeysDetail::next_tombstone => ScanKind::next_tombstone,
            GcKeysDetail::prev_tombstone => ScanKind::prev_tombstone,
            GcKeysDetail::seek_tombstone => ScanKind::seek_tombstone,
            GcKeysDetail::seek_for_prev_tombstone => ScanKind::seek_for_prev_tombstone,
            GcKeysDetail::raw_value_tombstone => ScanKind::raw_value_tombstone,
            GcKeysDetail::bypass_resolved => ScanKind::bypass_resolved,
            GcKeysDetail::readthrough => ScanKind::readthrough,
            GcKeysDetail::readthrough_used => ScanKind::readthrough_used,
        }
    }
}

pub fn tls_flush<R: FlowStatsReporter>(reporter: &R) {
    TLS_COP_METRICS.with(|m| {
        // Flush Prometheus metrics
        let mut m = m.borrow_mut();
        let now = tikv_util::time::Instant::now_coarse();
        let report_interval = now.saturating_duration_since(m.read_stats_window_start);
        m.read_stats_window_start = now;

        for (req_tag, stat) in m.local_scan_details.drain() {
            for (cf, cf_details) in stat.details_enum().iter() {
                for (tag, count) in cf_details.iter() {
                    COPR_SCAN_DETAILS_STATIC
                        .get(req_tag)
                        .get((*cf).into())
                        .get((*tag).into())
                        .inc_by(*count as u64);
                }
            }
        }

        // Report PD metrics
        if !m.local_read_stats.is_empty() {
            let mut read_stats = mem::take(&mut m.local_read_stats);
            read_stats.set_report_interval(report_interval);
            reporter.report_read_stats(read_stats);
        }
    });
}

pub fn tls_collect_scan_details(cmd: ReqTag, stats: &Statistics) {
    TLS_COP_METRICS.with(|m| {
        m.borrow_mut()
            .local_scan_details
            .entry(cmd)
            .or_default()
            .add(stats);
    });
}

pub fn tls_collect_read_flow(
    region_id: u64,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
    statistics: &Statistics,
    buckets: Option<&Arc<BucketMeta>>,
) {
    TLS_COP_METRICS.with(|m| {
        let mut m = m.borrow_mut();
        m.local_read_stats.add_flow(
            region_id,
            buckets,
            start,
            end,
            &statistics.write.flow_stats,
            &statistics.data.flow_stats,
        );
    });
}

pub fn tls_collect_query(region_id: u64, start_key: &[u8], end_key: &[u8], reverse_scan: bool) {
    TLS_COP_METRICS.with(|m| {
        let mut m = m.borrow_mut();
        if is_load_based_split_enabled() {
            let key_range = build_key_range(start_key, end_key, reverse_scan);
            m.local_read_stats
                .add_query_num(region_id, key_range, QueryKind::Coprocessor);
        } else {
            m.local_read_stats
                .add_query_count(region_id, QueryKind::Coprocessor, 1);
        }
    });
}

pub fn register_coprocessor_memory_quota_metrics(source: Arc<MemoryQuota>) {
    struct MemoryQuotaCollector {
        gauges: IntGaugeVec,
        source: Arc<MemoryQuota>,
    }
    impl prometheus::core::Collector for MemoryQuotaCollector {
        fn desc(&self) -> Vec<&prometheus::core::Desc> {
            self.gauges.desc()
        }
        fn collect(&self) -> Vec<prometheus::proto::MetricFamily> {
            self.gauges
                .with_label_values(&["capacity"])
                .set(self.source.capacity() as _);
            self.gauges
                .with_label_values(&["in_use"])
                .set(self.source.in_use() as _);
            self.gauges.collect()
        }
    }
    let gauges = IntGaugeVec::new(
        Opts::new(
            "tikv_coprocessor_memory_quota",
            "Statistics of in_use and capacity of coprocessor memory quota",
        ),
        &["type"],
    )
    .unwrap();
    if let Err(e) =
        prometheus::default_registry().register(Box::new(MemoryQuotaCollector { gauges, source }))
    {
        warn!("register memory quota metrics failed"; "error" => ?e);
    }
}

pub fn register_coprocessor_tracked_memory_metrics() {
    const CATEGORIES: [tikv_alloc::CopRequestMemoryCategory; 11] = [
        tikv_alloc::CopRequestMemoryCategory::ScanBatch,
        tikv_alloc::CopRequestMemoryCategory::SimpleAggrState,
        tikv_alloc::CopRequestMemoryCategory::Output,
        tikv_alloc::CopRequestMemoryCategory::TopN,
        tikv_alloc::CopRequestMemoryCategory::PartitionTopN,
        tikv_alloc::CopRequestMemoryCategory::FastHashAggregation,
        tikv_alloc::CopRequestMemoryCategory::SlowHashAggregation,
        tikv_alloc::CopRequestMemoryCategory::StreamAggregation,
        tikv_alloc::CopRequestMemoryCategory::IndexLookup,
        tikv_alloc::CopRequestMemoryCategory::Selection,
        tikv_alloc::CopRequestMemoryCategory::Input,
    ];
    struct TrackedMemoryCollector {
        gauges: IntGaugeVec,
        peak_gauges: IntGaugeVec,
        global_category_gauges: Vec<IntGauge>,
        global_category_peak_gauges: Vec<IntGauge>,
        global_total_gauge: IntGauge,
        global_total_peak_gauge: IntGauge,
        keyspace_ids: std::sync::Mutex<std::collections::HashSet<u32>>,
        unsupported: IntGauge,
    }
    impl prometheus::core::Collector for TrackedMemoryCollector {
        fn desc(&self) -> Vec<&prometheus::core::Desc> {
            self.gauges
                .desc()
                .into_iter()
                .chain(self.peak_gauges.desc())
                .chain(self.unsupported.desc())
                .collect()
        }

        fn collect(&self) -> Vec<prometheus::proto::MetricFamily> {
            tikv_alloc::rotate_cop_tracked_memory_peak_window();
            for (index, category) in CATEGORIES.iter().enumerate() {
                let request_bytes = tikv_alloc::cop_request_memory_bytes_by_category(*category);
                self.global_category_gauges[index].set(request_bytes as i64);
                self.global_category_peak_gauges[index].set(
                    tikv_alloc::cop_request_memory_peak_window_bytes_by_category(*category) as i64,
                );
            }
            self.global_total_gauge
                .set(tikv_alloc::cop_tracked_memory_total_bytes() as i64);
            self.global_total_peak_gauge
                .set(tikv_alloc::cop_tracked_memory_total_peak_window_bytes() as i64);
            let keyspace_snapshots = tikv_alloc::cop_keyspace_memory_snapshots();
            let mut previous_keyspace_ids = self.keyspace_ids.lock().unwrap();
            let current_keyspace_ids: std::collections::HashSet<u32> = keyspace_snapshots
                .iter()
                .map(|snapshot| snapshot.keyspace_id)
                .collect();
            for keyspace_id in previous_keyspace_ids.difference(&current_keyspace_ids) {
                let keyspace_id = keyspace_id.to_string();
                for category in CATEGORIES {
                    let _ = self
                        .gauges
                        .remove_label_values(&[&keyspace_id, category.as_str()]);
                    let _ = self
                        .peak_gauges
                        .remove_label_values(&[&keyspace_id, category.as_str()]);
                }
                let _ = self.gauges.remove_label_values(&[&keyspace_id, "total"]);
                let _ = self
                    .peak_gauges
                    .remove_label_values(&[&keyspace_id, "total"]);
            }
            for snapshot in keyspace_snapshots {
                let keyspace_id = snapshot.keyspace_id.to_string();
                for (category, current, peak) in snapshot.categories {
                    self.gauges
                        .with_label_values(&[&keyspace_id, category.as_str()])
                        .set(current as i64);
                    self.peak_gauges
                        .with_label_values(&[&keyspace_id, category.as_str()])
                        .set(peak as i64);
                }
                self.gauges
                    .with_label_values(&[&keyspace_id, "total"])
                    .set(snapshot.total_bytes as i64);
                self.peak_gauges
                    .with_label_values(&[&keyspace_id, "total"])
                    .set(snapshot.total_peak_bytes as i64);
            }
            *previous_keyspace_ids = current_keyspace_ids;
            drop(previous_keyspace_ids);
            self.unsupported.set(
                tidb_query_datatype::codec::batch::COPR_MEMORY_UNSUPPORTED_COLUMNS
                    .load(std::sync::atomic::Ordering::Relaxed) as i64,
            );
            let mut families = self.gauges.collect();
            families.extend(self.peak_gauges.collect());
            families.extend(self.unsupported.collect());
            tikv_alloc::prune_idle_cop_keyspace_memory_trackers();
            families
        }
    }

    let gauges = IntGaugeVec::new(
        Opts::new(
            "tikv_coprocessor_tracked_memory_bytes",
            "Estimated coprocessor operator memory by keyspace and type; keyspace_id=all is the process-wide total",
        ),
        &["keyspace_id", "type"],
    )
    .unwrap();
    let unsupported = IntGauge::new(
        "tikv_coprocessor_memory_unsupported_events",
        "Number of capacity-estimation refreshes that encountered unsupported column or aggregation state types",
    )
    .unwrap();
    let peak_gauges = IntGaugeVec::new(
        Opts::new(
            "tikv_coprocessor_tracked_memory_peak_bytes",
            "Peak estimated coprocessor operator memory by keyspace and type in the one-minute scrape-rotated window; keyspace_id=all is process-wide",
        ),
        &["keyspace_id", "type"],
    )
    .unwrap();
    let global_category_gauges = CATEGORIES
        .iter()
        .map(|category| gauges.with_label_values(&["all", category.as_str()]))
        .collect();
    let global_category_peak_gauges = CATEGORIES
        .iter()
        .map(|category| peak_gauges.with_label_values(&["all", category.as_str()]))
        .collect();
    let global_total_gauge = gauges.with_label_values(&["all", "total"]);
    let global_total_peak_gauge = peak_gauges.with_label_values(&["all", "total"]);
    if let Err(e) = prometheus::default_registry().register(Box::new(TrackedMemoryCollector {
        gauges,
        peak_gauges,
        global_category_gauges,
        global_category_peak_gauges,
        global_total_gauge,
        global_total_peak_gauge,
        keyspace_ids: std::sync::Mutex::new(std::collections::HashSet::new()),
        unsupported,
    })) {
        warn!("register coprocessor tracked memory metrics failed"; "error" => ?e);
    }
}
