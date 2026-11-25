// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    cmp::{self, Ordering as CmpOrdering},
    fmt::{self, Display, Formatter},
    mem,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc::{self, Receiver, Sender, SyncSender},
    },
    thread::JoinHandle,
    time::{Duration, Instant},
};

use anyhow::Context;
use api_version::{
    ApiV2,
    api_v2::{is_one_or_multi_whole_keyspace_range, is_whole_keyspace_range},
};
use cloud_encryption::{
    EncryptionMethod, KeyspaceEncryptionConfig, MasterKey, MasterKeyConfig,
    set_master_key_encryption_context,
};
use collections::{HashMap, HashSet};
use concurrency_manager::ConcurrencyManager;
use encryption_conf_change::{
    CmekAutoRotateAction, EncryptionConfChangeManager, EncryptionMetaGenMode, GenMetaRequest,
    OwnerCheckMode,
};
use fail::fail_point;
use futures::{FutureExt, compat::Future01CompatExt};
use health_controller::{
    HealthController, InspectDuration, InspectFactor, LatencyInspector,
    metrics::{
        flush_store_inspect_disk_duration_metrics, flush_store_inspect_network_duration_metrics,
        flush_store_inspect_slow_score_metrics,
    },
    reporters::{Config as ReporterConfig, RfStoreReporter},
};
use kvengine::{
    table::{DataBound, InnerKey},
    table_id::get_table_id_from_data_bound,
};
use kvenginepb::EncryptionMeta;
use kvproto::{
    metapb,
    metapb::Region,
    pdpb,
    pdpb::{DfsStatItem, SplitReason},
    raft_cmdpb::{
        AdminCmdType, AdminRequest, ChangePeerRequest, ChangePeerV2Request, RaftCmdRequest,
        SplitRequest,
    },
    raft_serverpb::RaftMessage,
    replication_modepb::RegionReplicationStatus,
};
use pd_client::{
    BucketStat, PdClient, RegionStat,
    keyspace::to_keyspace_name,
    merge_bucket_stats,
    metrics::{
        keyspace_size_gauge_vec, keyspace_size_uses_keyspace_name, store_size_gauge_vec,
        store_size_uses_keyspace_name, *,
    },
};
use prometheus::local::LocalHistogram;
use protobuf::Message;
use raft::{StateRole, eraftpb::ConfChangeType};
use raftstore::store::{
    ReadStats, SplitConfigChange, TxnExt, WriteStats,
    metrics::{LOAD_BASE_SPLIT_DURATION_HISTOGRAM, LOAD_BASE_SPLIT_EVENT, READ_QPS_TOPN},
    util::{self, ConfChangeKind},
};
use rand::Rng;
use resource_control::TransferLeaderLimiter;
use resource_metering::{
    Collector, CollectorGuard, CollectorRegHandle, RawRecord, RawRecords, RegionCpuRecord, TagInfos,
};
use slog::Level;
use tikv_util::{
    GLOBAL_SERVER_READINESS,
    codec::bytes::decode_bytes,
    config::Tracker,
    debug, defer, error, info,
    logger::get_log_level,
    metrics::ThreadInfoStatistics,
    store::QueryStats,
    sys::{
        SysQuota, disk,
        thread::{StdThreadBuildWrapper, matches_thread_name_prefix},
    },
    thd_name,
    time::{Instant as TiInstant, UnixSecs},
    timer::GLOBAL_TIMER_HANDLE,
    topn::TopN,
    warn,
    worker::{Runnable, Scheduler},
};
use tokio::sync::watch;
use trace_event::types::TraceContext;
use txn_types::{ClusterGcStates, Key, NULL_KEYSPACE_ID, SYSTEM_KEYSPACE_ID};
use yatp::Remote;

use super::metrics::{CMEK_AUTO_ROTATE_TASK_EVENTS, CMEK_AUTO_ROTATE_TASKS};
use crate::{
    RaftRouter, RaftStoreRouter,
    store::{
        AutoSplitController, Callback, CasualMessage, ColdRegionPolicy, ColdStoreLiveness,
        Config as RfStoreConfig, CpuUtilCollector, PeerMsg, PeerTag, RaftCommand, ReadDelegate,
        RegionIdVer, RegionMap, SplitSource, SplitValidator, StoreInfo, StoreMsg,
        cmd_resp::message_error,
        encode_split_flag_encryption_keys, encode_split_flag_encryption_metas,
        msg::RaftCommandKind,
        raw_end_key, raw_start_key,
        worker::split_controller::{AutoSplitControllerContext, SplitInfo, TOP_N},
    },
};

type RecordPairVec = Vec<pdpb::RecordPair>;

#[derive(Clone)]
pub struct FlowStatsReporter {
    scheduler: Scheduler<PdTask>,
}

impl FlowStatsReporter {
    pub fn new(scheduler: Scheduler<PdTask>) -> Self {
        Self { scheduler }
    }
}

impl raftstore::store::FlowStatsReporter for FlowStatsReporter {
    fn report_read_stats(&self, read_stats: ReadStats) {
        if let Err(e) = self.scheduler.schedule(PdTask::ReadStats { read_stats }) {
            error!("Failed to send read flow statistics"; "err" => ?e);
        }
    }

    fn report_write_stats(&self, write_stats: WriteStats) {
        if let Err(e) = self.scheduler.schedule(PdTask::WriteStats { write_stats }) {
            error!("Failed to send write flow statistics"; "err" => ?e);
        }
    }
}

pub struct HeartbeatTask {
    pub term: u64,
    pub region: metapb::Region,
    pub peer: metapb::Peer,
    pub down_peers: Vec<pdpb::PeerStats>,
    pub pending_peers: Vec<metapb::Peer>,
    pub written_bytes: u64,
    pub written_keys: u64,
    pub approximate_size: u64,
    pub approximate_keys: u64,
    pub approximate_kv_size: u64,
    pub approximate_ia_kv_size: u64,
    pub approximate_columnar_size: u64,
    pub approximate_columnar_kv_size: u64,
    pub replication_status: Option<RegionReplicationStatus>,
    pub bucket_stat: Option<BucketStat>,
}

/// Uses an asynchronous thread to tell PD something.
pub enum PdTask {
    AskBatchSplit {
        region: metapb::Region,
        split_keys: Vec<Vec<u8>>,
        peer: metapb::Peer,
        // If true, right Region derives origin region_id.
        right_derive: bool,
        callback: Callback,
        reason: SplitReason,
    },
    AutoSplit {
        split_infos: Vec<SplitInfo>,
    },
    Heartbeat(HeartbeatTask),
    StoreHeartbeat {
        stats: pdpb::StoreStats,
        store_info: StoreInfo,
        send_detailed_report: bool,
    },
    ReportBatchSplit {
        regions: Vec<metapb::Region>,
    },
    ValidatePeer {
        region: metapb::Region,
        peer: metapb::Peer,
    },
    ReadStats {
        read_stats: ReadStats,
    },
    WriteStats {
        write_stats: WriteStats,
    },
    DestroyPeer {
        region_id: u64,
        keyspace_id: Option<u32>,
    },
    UpdateMaxTimestamp {
        region_id: u64,
        initial_status: u64,
        txn_ext: Arc<TxnExt>,
    },
    UpdateGcSafePoint,
    RoleChanged {
        region_id: u64,
        keyspace_id: Option<u32>,
        role: StateRole,
    },
    UpdateRaftCpuUtil,
    RegionCpuRecords(Arc<RawRecords>),
    StoreInfos {
        cpu_usages: RecordPairVec,
        read_io_rates: RecordPairVec,
        write_io_rates: RecordPairVec,
    },
    InspectLatency {
        factor: InspectFactor,
    },
    UpdateSlowScore {
        id: u64,
        factor: InspectFactor,
        duration: InspectDuration,
    },
}

#[derive(Default, Clone)]
struct PeerCmpReadStat {
    pub region_id: u64,
    pub report_stat: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct StorageSizeMetricValues {
    used_standard: u64,
    used_ia: u64,
    tiflash_used_standard: u64,
}

impl StorageSizeMetricValues {
    fn from_region_report(
        standard_kv_size: Option<u64>,
        ia_kv_size: Option<u64>,
        columnar_kv_size: Option<u64>,
    ) -> Self {
        Self {
            used_standard: standard_kv_size.unwrap_or_default(),
            used_ia: ia_kv_size.unwrap_or_default(),
            tiflash_used_standard: columnar_kv_size.unwrap_or_default(),
        }
    }

    fn is_empty(&self) -> bool {
        self.used_standard == 0 && self.used_ia == 0 && self.tiflash_used_standard == 0
    }

    fn total_size(&self) -> u64 {
        self.used_standard
            .saturating_add(self.used_ia)
            .saturating_add(self.tiflash_used_standard)
    }

    fn reaches_threshold(&self, threshold: u64) -> bool {
        self.total_size() >= threshold
    }

    fn accumulate(&mut self, other: &Self) {
        self.used_standard = self.used_standard.saturating_add(other.used_standard);
        self.used_ia = self.used_ia.saturating_add(other.used_ia);
        self.tiflash_used_standard = self
            .tiflash_used_standard
            .saturating_add(other.tiflash_used_standard);
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct RegionStorageSizeMetric {
    keyspace_id: u32,
    values: StorageSizeMetricValues,
}

enum KeyspaceMetricLabel {
    Name(Arc<String>),
    Id(String),
}

impl KeyspaceMetricLabel {
    fn as_str(&self) -> &str {
        match self {
            KeyspaceMetricLabel::Name(name) => name.as_str(),
            KeyspaceMetricLabel::Id(id) => id.as_str(),
        }
    }
}

fn keyspace_metric_label(keyspace_id: u32, use_keyspace_name: bool) -> Option<KeyspaceMetricLabel> {
    if use_keyspace_name {
        to_keyspace_name(keyspace_id).map(KeyspaceMetricLabel::Name)
    } else {
        Some(KeyspaceMetricLabel::Id(keyspace_id.to_string()))
    }
}

fn gc_safe_point_metric_label(keyspace_id: u32) -> String {
    if keyspace_id == SYSTEM_KEYSPACE_ID {
        return "SYSTEM".to_owned();
    }
    to_keyspace_name(keyspace_id)
        .map(|name| name.as_str().to_owned())
        .unwrap_or_else(|| format!("<unknown_{}>", keyspace_id))
}

fn reportable_gc_safe_point_keyspaces(
    keyspace_storage_size_metrics: &HashMap<u32, StorageSizeMetricValues>,
    threshold: u64,
) -> HashSet<u32> {
    keyspace_storage_size_metrics
        .iter()
        .filter_map(|(&keyspace_id, values)| {
            values.reaches_threshold(threshold).then_some(keyspace_id)
        })
        .chain(std::iter::once(SYSTEM_KEYSPACE_ID))
        .collect()
}

// Keep the legacy null-keyspace gauge in sync with PD, including zero values.
// For selected non-null keyspaces, report only non-zero safe points and remove
// labels no longer desired.
fn update_keyspace_gc_safe_point_metrics(
    gc_safe_points: impl IntoIterator<Item = (u32, u64)>,
    last_reported_gc_safe_point_keyspace_labels: &Mutex<HashSet<String>>,
) {
    let mut desired_keyspace_labels = HashSet::default();
    let keyspace_gc_safe_points_metric =
        &raftstore::store::metrics::KEYSPACE_GC_SAFE_POINTS_GAUGE_VEC;

    for (keyspace_id, gc_safe_point) in gc_safe_points {
        if keyspace_id == NULL_KEYSPACE_ID {
            raftstore::store::metrics::AUTO_GC_SAFE_POINT_GAUGE.set(gc_safe_point as i64);
            continue;
        }

        if gc_safe_point == 0 {
            continue;
        }

        let keyspace_label = gc_safe_point_metric_label(keyspace_id);
        keyspace_gc_safe_points_metric
            .with_label_values(&[keyspace_label.as_str()])
            .set(gc_safe_point as i64);
        desired_keyspace_labels.insert(keyspace_label);
    }

    let mut last_reported_keyspace_labels = last_reported_gc_safe_point_keyspace_labels
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    for stale_label in last_reported_keyspace_labels.difference(&desired_keyspace_labels) {
        let _ = keyspace_gc_safe_points_metric.remove_label_values(&[stale_label.as_str()]);
    }
    *last_reported_keyspace_labels = desired_keyspace_labels;
}

// Poll selects its metric policy from the fresh response before cache
// publication.
fn update_polled_gc_safe_point_metrics(
    states: &ClusterGcStates,
    reportable_keyspaces: &HashSet<u32>,
    keyspace_count_threshold: usize,
    last_reported_labels: &Mutex<HashSet<String>>,
) {
    let keyspace_count = states.keyspace_gc_states.len()
        - usize::from(states.keyspace_gc_states.contains_key(&NULL_KEYSPACE_ID));
    let filter_by_size = keyspace_count > keyspace_count_threshold;
    update_keyspace_gc_safe_point_metrics(
        states
            .keyspace_gc_states
            .iter()
            .map(|(&id, state)| (id, state.gc_safe_point.into_inner()))
            .filter(|(id, _)| {
                !filter_by_size || *id == NULL_KEYSPACE_ID || reportable_keyspaces.contains(id)
            }),
        last_reported_labels,
    );
}

// Metrics run on the store tick. Above the count threshold, read only local
// size-qualified scopes plus SYSTEM and NULL. Stream reception never scans all
// PD states or performs label lookups.
fn update_watched_gc_safe_point_metrics(
    engine: &kvengine::Engine,
    storage_sizes: &HashMap<u32, StorageSizeMetricValues>,
    size_threshold: u64,
    keyspace_count_threshold: usize,
    last_reported_labels: &Mutex<HashSet<String>>,
) {
    let all_safe_points = if engine.gc_keyspace_count() <= keyspace_count_threshold {
        engine.try_collect_gc_safe_points(keyspace_count_threshold)
    } else {
        None
    };
    let safe_points = all_safe_points.unwrap_or_else(|| {
        let reportable = reportable_gc_safe_point_keyspaces(storage_sizes, size_threshold);
        engine.gc_safe_points_for_keyspaces(
            std::iter::once(NULL_KEYSPACE_ID).chain(reportable.iter().copied()),
        )
    });
    update_keyspace_gc_safe_point_metrics(safe_points, last_reported_labels);
}

fn clear_keyspace_gc_safe_point_metrics(
    last_reported_gc_safe_point_keyspace_labels: &Mutex<HashSet<String>>,
) {
    let keyspace_gc_safe_points_metric =
        &raftstore::store::metrics::KEYSPACE_GC_SAFE_POINTS_GAUGE_VEC;
    let mut last_reported_keyspace_labels = last_reported_gc_safe_point_keyspace_labels
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    for keyspace_label in last_reported_keyspace_labels.drain() {
        let _ = keyspace_gc_safe_points_metric.remove_label_values(&[keyspace_label.as_str()]);
    }
}

fn upsert_region_storage_size_metric_cache(
    region_storage_size_metrics: &mut HashMap<u64, RegionStorageSizeMetric>,
    region_id: u64,
    region_metric: RegionStorageSizeMetric,
) {
    if region_metric.values.is_empty() {
        region_storage_size_metrics.remove(&region_id);
    } else {
        region_storage_size_metrics.insert(region_id, region_metric);
    }
}

fn add_keyspace_storage_size_metric(
    keyspace_storage_size_metrics: &mut HashMap<u32, StorageSizeMetricValues>,
    keyspace_id: u32,
    values: &StorageSizeMetricValues,
) {
    if values.is_empty() {
        return;
    }

    keyspace_storage_size_metrics
        .entry(keyspace_id)
        .or_default()
        .accumulate(values);
}

fn subtract_keyspace_storage_size_metric(
    keyspace_storage_size_metrics: &mut HashMap<u32, StorageSizeMetricValues>,
    keyspace_id: u32,
    values: &StorageSizeMetricValues,
) {
    if values.is_empty() {
        return;
    }

    let Some(aggregated_values) = keyspace_storage_size_metrics.get_mut(&keyspace_id) else {
        debug_assert!(
            false,
            "missing keyspace aggregate for region storage size metric"
        );
        return;
    };
    aggregated_values.used_standard = aggregated_values
        .used_standard
        .saturating_sub(values.used_standard);
    aggregated_values.used_ia = aggregated_values.used_ia.saturating_sub(values.used_ia);
    aggregated_values.tiflash_used_standard = aggregated_values
        .tiflash_used_standard
        .saturating_sub(values.tiflash_used_standard);
    if aggregated_values.is_empty() {
        keyspace_storage_size_metrics.remove(&keyspace_id);
    }
}

impl Ord for PeerCmpReadStat {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        self.report_stat
            .cmp(&other.report_stat)
            .then_with(|| self.region_id.cmp(&other.region_id))
    }
}

impl Eq for PeerCmpReadStat {}

impl PartialEq for PeerCmpReadStat {
    fn eq(&self, other: &Self) -> bool {
        self.report_stat == other.report_stat && self.region_id == other.region_id
    }
}

impl PartialOrd for PeerCmpReadStat {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

pub struct StoreStat {
    pub engine_total_bytes_read: u64,
    pub engine_total_keys_read: u64,
    pub engine_total_query_num: QueryStats,
    pub engine_last_total_bytes_read: u64,
    pub engine_last_total_keys_read: u64,
    pub engine_last_query_num: QueryStats,
    pub engine_last_capacity_size: u64,
    pub engine_last_used_size: u64,
    pub engine_last_available_size: u64,
    pub last_report_ts: UnixSecs,

    pub region_bytes_read: LocalHistogram,
    pub region_keys_read: LocalHistogram,
    pub region_bytes_written: LocalHistogram,
    pub region_keys_written: LocalHistogram,

    pub store_cpu_usages: RecordPairVec,
    pub store_read_io_rates: RecordPairVec,
    pub store_write_io_rates: RecordPairVec,

    store_cpu_quota: f64, // quota of cpu usage
    store_cpu_busy_thd: f64,
}

impl Default for StoreStat {
    fn default() -> StoreStat {
        StoreStat {
            region_bytes_read: REGION_READ_BYTES_HISTOGRAM.local(),
            region_keys_read: REGION_READ_KEYS_HISTOGRAM.local(),
            region_bytes_written: REGION_WRITTEN_BYTES_HISTOGRAM.local(),
            region_keys_written: REGION_WRITTEN_KEYS_HISTOGRAM.local(),

            engine_last_capacity_size: 0,
            engine_last_used_size: 0,
            engine_last_available_size: 0,
            last_report_ts: UnixSecs::zero(),
            engine_total_bytes_read: 0,
            engine_total_keys_read: 0,
            engine_last_total_bytes_read: 0,
            engine_last_total_keys_read: 0,
            engine_total_query_num: QueryStats::default(),
            engine_last_query_num: QueryStats::default(),

            store_cpu_usages: RecordPairVec::default(),
            store_read_io_rates: RecordPairVec::default(),
            store_write_io_rates: RecordPairVec::default(),

            store_cpu_quota: 0.0_f64,
            store_cpu_busy_thd: 0.8_f64,
        }
    }
}

impl StoreStat {
    fn set_cpu_quota(&mut self, cpu_cores: f64, busy_thd: f64) {
        self.store_cpu_quota = cpu_cores * 100.0;
        self.store_cpu_busy_thd = busy_thd;
    }

    fn maybe_busy(&self) -> bool {
        if self.store_cpu_quota < 1.0 || self.store_cpu_busy_thd > 1.0 {
            return false;
        }

        let mut cpu_usage = 0_u64;
        for record in self.store_cpu_usages.iter() {
            cpu_usage += record.get_value();
        }

        (cpu_usage as f64 / self.store_cpu_quota) >= self.store_cpu_busy_thd
    }
}

#[derive(Default)]
pub struct PeerStat {
    pub read_bytes: u64,
    pub read_keys: u64,
    pub query_stats: QueryStats,
    pub has_first_region_heartbeat_reported: bool,
    // last_region_report_attributes records the state of the last region heartbeat
    pub last_region_report_read_bytes: u64,
    pub last_region_report_read_keys: u64,
    pub last_region_report_query_stats: QueryStats,
    pub last_region_report_written_bytes: u64,
    pub last_region_report_written_keys: u64,
    pub last_region_report_ts: UnixSecs,
    // last_store_report_attributes records the state of the last store heartbeat
    pub last_store_report_read_bytes: u64,
    pub last_store_report_read_keys: u64,
    pub last_store_report_query_stats: QueryStats,
    pub approximate_keys: u64,
    pub approximate_size: u64,
    pub approximate_kv_size: u64,
    pub approximate_ia_kv_size: u64,
    pub approximate_columnar_size: u64,
    pub approximate_columnar_kv_size: u64,
    pub role: StateRole,

    pub down_peers: Vec<pdpb::PeerStats>,
    pub pending_peers: Vec<metapb::Peer>,
}

#[derive(Default)]
pub struct ReportBucket {
    current_stat: BucketStat,
    last_report_stat: Option<BucketStat>,
    last_report_ts: UnixSecs,
}

impl ReportBucket {
    #[allow(unused)]
    fn new(current_stat: BucketStat) -> Self {
        Self {
            current_stat,
            ..Default::default()
        }
    }

    fn new_report(&mut self, report_ts: UnixSecs) -> BucketStat {
        self.last_report_ts = report_ts;
        match self.last_report_stat.replace(self.current_stat.clone()) {
            Some(last) => {
                let mut delta = BucketStat::new(
                    self.current_stat.meta.clone(),
                    pd_client::new_bucket_stats(&self.current_stat.meta),
                );
                if last.meta.version != self.current_stat.meta.version {
                    // Do not update delta if the bucket version is changed for simplicity.
                    return delta;
                }
                for i in 0..delta.meta.keys.len() - 1 {
                    delta.stats.write_bytes[i] =
                        self.current_stat.stats.write_bytes[i] - last.stats.write_bytes[i];
                    delta.stats.write_keys[i] =
                        self.current_stat.stats.write_keys[i] - last.stats.write_keys[i];
                    delta.stats.write_qps[i] =
                        self.current_stat.stats.write_qps[i] - last.stats.write_qps[i];

                    delta.stats.read_bytes[i] =
                        self.current_stat.stats.read_bytes[i] - last.stats.read_bytes[i];
                    delta.stats.read_keys[i] =
                        self.current_stat.stats.read_keys[i] - last.stats.read_keys[i];
                    delta.stats.read_qps[i] =
                        self.current_stat.stats.read_qps[i] - last.stats.read_qps[i];
                }
                delta
            }
            None => self.current_stat.clone(),
        }
    }
}

impl Display for PdTask {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            PdTask::AskBatchSplit {
                ref region,
                ref split_keys,
                ..
            } => write!(
                f,
                "ask split region {} with {}",
                region.get_id(),
                util::KeysInfoFormatter(split_keys.iter())
            ),
            PdTask::AutoSplit { ref split_infos } => {
                write!(f, "auto split split regions, num is {}", split_infos.len())
            }
            PdTask::Heartbeat(ref hb_task) => write!(
                f,
                "heartbeat for region {:?}, leader {}, replication status {:?}, bucket stat {:?}",
                hb_task.region,
                hb_task.peer.get_id(),
                hb_task.replication_status,
                hb_task.bucket_stat,
            ),
            PdTask::StoreHeartbeat { ref stats, .. } => {
                write!(f, "store heartbeat stats: {:?}", stats)
            }
            PdTask::ReportBatchSplit { ref regions } => write!(f, "report split {:?}", regions),
            PdTask::ValidatePeer {
                ref region,
                ref peer,
            } => write!(f, "validate peer {:?} with region {:?}", peer, region),
            PdTask::ReadStats { ref read_stats } => {
                write!(f, "get the read statistics {:?}", read_stats)
            }
            PdTask::WriteStats { ref write_stats } => {
                write!(f, "get the write statistics {:?}", write_stats)
            }
            PdTask::DestroyPeer {
                ref region_id,
                keyspace_id,
            } => {
                write!(
                    f,
                    "destroy peer of region {} keyspace_id {:?}",
                    region_id, keyspace_id
                )
            }
            PdTask::UpdateMaxTimestamp { region_id, .. } => write!(
                f,
                "update the max timestamp for region {} in the concurrency manager",
                region_id
            ),
            PdTask::UpdateGcSafePoint => write!(f, "update GC safe point"),
            PdTask::RoleChanged {
                region_id,
                keyspace_id,
                role,
            } => {
                write!(
                    f,
                    "region {} keyspace {} change role to {:?}",
                    region_id,
                    keyspace_id.unwrap_or_default(),
                    role
                )
            }
            PdTask::UpdateRaftCpuUtil => write!(f, "update raft cpu utilization"),
            PdTask::RegionCpuRecords(ref cpu_records) => {
                write!(f, "get region cpu records: {:?}", cpu_records)
            }
            PdTask::StoreInfos {
                ref cpu_usages,
                ref read_io_rates,
                ref write_io_rates,
            } => write!(
                f,
                "get store's information: cpu_usages {:?}, read_io_rates {:?}, write_io_rates {:?}",
                cpu_usages, read_io_rates, write_io_rates,
            ),
            PdTask::InspectLatency { factor } => {
                write!(f, "inspect raftstore latency: {:?}", factor)
            }
            PdTask::UpdateSlowScore {
                id,
                factor,
                ref duration,
            } => {
                write!(
                    f,
                    "compute slow score: id {}, factor: {:?}, duration {:?}",
                    id, factor, duration
                )
            }
        }
    }
}

pub const NUM_COLLECT_STORE_INFOS_PER_HEARTBEAT: u32 = 2;
/// The upper bound of buffered stats messages.
/// It prevents unexpected memory buildup when AutoSplitController
/// runs slowly.
const STATS_CHANNEL_CAPACITY_LIMIT: usize = 128;

const DEFAULT_LOAD_BASE_SPLIT_CHECK_INTERVAL: Duration = Duration::from_secs(1);
const DEFAULT_COLLECT_TICK_INTERVAL: Duration = Duration::from_secs(1);

/// How often each keyspace's anchor-region leader checks whether a CMEK data
/// key rotation should be triggered. Production value; tests may override via
/// the `mock_cmek_auto_rotate_check_interval` failpoint.
const CMEK_AUTO_ROTATE_CHECK_INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);
const CMEK_AUTO_ROTATE_MIN_ROTATION_PERIOD: Duration = Duration::from_secs(7 * 24 * 60 * 60);
/// Spread the first auto-rotate tick so startup or bulk leadership transfer
/// does not fan out all PD reads in the same runtime tick.
const CMEK_AUTO_ROTATE_FIRST_CHECK_JITTER_MAX: Duration = Duration::from_secs(10 * 60);
const SYSTEM_KEYSPACE_NAME: &str = "SYSTEM";

fn default_collect_tick_interval() -> Duration {
    fail_point!("mock_collect_tick_interval", |_| {
        Duration::from_millis(1)
    });
    DEFAULT_COLLECT_TICK_INTERVAL
}

fn cmek_auto_rotate_check_interval() -> Duration {
    fail_point!("mock_cmek_auto_rotate_check_interval", |v| {
        // Failpoint argument is milliseconds. Default to 50ms when unset.
        let millis = v.and_then(|s| s.parse::<u64>().ok()).unwrap_or(50);
        Duration::from_millis(millis)
    });
    CMEK_AUTO_ROTATE_CHECK_INTERVAL
}

fn cmek_auto_rotate_min_rotation_period() -> Duration {
    fail_point!("mock_cmek_auto_rotate_min_rotation_period", |v| {
        let millis = v.and_then(|s| s.parse::<u64>().ok()).unwrap_or(0);
        Duration::from_millis(millis)
    });
    CMEK_AUTO_ROTATE_MIN_ROTATION_PERIOD
}

/// Holds a max ts sync task while the failpoint `fp` is enabled, and evaluates
/// `update_max_ts_paused` once when the task starts to wait, so tests can know
/// that it has arrived. Unlike a `pause` action, it does not block the PD
/// worker pool.
#[cfg(feature = "failpoints")]
async fn pause_update_max_ts(fp: &str) {
    if fail::eval(fp, |_| ()).is_none() {
        return;
    }
    fail_point!("update_max_ts_paused");
    while fail::eval(fp, |_| ()).is_some() {
        let _ = GLOBAL_TIMER_HANDLE
            .delay(Instant::now() + Duration::from_millis(10))
            .compat()
            .await;
    }
}

/// Max limitation of delayed store_heartbeat.
const STORE_HEARTBEAT_DELAY_LIMIT: u64 = 5 * 60;

/// Determines the minimal interval for latency inspection ticks based on all
/// inspection intervals.
///
/// This function handles different scenarios for latency inspection:
/// 1. All intervals are zero: Inspection is disabled, returns a large interval
///    (1 hour)
/// 2. Some intervals are zero: Ignores zero intervals (inspection disabled for
///    those factors)
/// 3. At least one interval is non-zero: Uses the smallest non-zero interval
///
/// # Arguments
///
/// * `inspect_raft_latency_interval` - Interval for raft latency inspection
/// * `inspect_kvdb_latency_interval` - Interval for kvdb latency inspection
/// * `inspect_network_interval` - Interval for network latency inspection
///
/// # Returns
///
/// The minimal interval that should be used for latency inspection ticks
fn get_minimal_inspect_tick_interval(
    inspect_raft_latency_interval: Duration,
    inspect_kvdb_latency_interval: Duration,
    inspect_network_interval: Duration,
) -> Duration {
    let mut minimal = Duration::ZERO;
    for interval in [
        inspect_raft_latency_interval,
        inspect_kvdb_latency_interval,
        inspect_network_interval,
    ] {
        if !interval.is_zero() && (minimal.is_zero() || interval < minimal) {
            minimal = interval;
        }
    }
    if minimal.is_zero() {
        // All inspections are disabled - return a large interval to avoid
        // misleading tick checks.
        Duration::from_secs(3600)
    } else {
        minimal
    }
}

#[inline]
fn interval_to_tick_count(interval: Duration, tick_interval: Duration) -> u64 {
    if interval.is_zero() {
        return 0;
    }
    let tick_nanos = tick_interval.as_nanos();
    if tick_nanos == 0 {
        return 1;
    }
    interval
        .as_nanos()
        .div_ceil(tick_nanos)
        .min(u64::MAX as u128) as u64
}

#[inline]
fn convert_record_pairs(m: impl IntoIterator<Item = (String, u64)>) -> RecordPairVec {
    m.into_iter()
        .map(|(k, v)| {
            let mut pair = pdpb::RecordPair::default();
            pair.set_key(k);
            pair.set_value(v);
            pair
        })
        .collect()
}

#[derive(Clone)]
pub struct WrappedScheduler(Scheduler<PdTask>);

impl Collector for WrappedScheduler {
    fn collect(&self, records: Arc<RawRecords>) {
        self.0.schedule(PdTask::RegionCpuRecords(records)).ok();
    }
}

pub trait StoreStatsReporter: Send + Clone + Sync + 'static + Collector {
    fn report_store_infos(
        &self,
        cpu_usages: RecordPairVec,
        read_io_rates: RecordPairVec,
        write_io_rates: RecordPairVec,
    );
    fn auto_split(&self, split_infos: Vec<SplitInfo>);
    fn update_latency_stats(&self, timer_tick: u64, factor: InspectFactor);
}

impl StoreStatsReporter for WrappedScheduler {
    fn report_store_infos(
        &self,
        cpu_usages: RecordPairVec,
        read_io_rates: RecordPairVec,
        write_io_rates: RecordPairVec,
    ) {
        let task = PdTask::StoreInfos {
            cpu_usages,
            read_io_rates,
            write_io_rates,
        };
        if let Err(e) = self.0.schedule(task) {
            error!(
                "failed to send store infos to pd worker";
                "err" => ?e,
            );
        }
    }

    fn auto_split(&self, split_infos: Vec<SplitInfo>) {
        if split_infos.is_empty() {
            return;
        }
        let candidate_count = split_infos.len() as u64;
        let split_key_candidate_count = split_infos
            .iter()
            .filter(|split_info| split_info.is_split_key())
            .count() as u64;
        let key_range_candidate_count = candidate_count - split_key_candidate_count;
        if let Err(e) = self.0.schedule(PdTask::AutoSplit { split_infos }) {
            LOAD_BASE_SPLIT_EVENT
                .split_failed
                .inc_by(split_key_candidate_count);
            LOAD_BASE_SPLIT_EVENT
                .fallback_dispatch_failed
                .inc_by(key_range_candidate_count);
            warn!(
                "failed to send auto split candidates to pd worker";
                "candidate_count" => candidate_count,
                "err" => ?e,
            );
        }
    }
    fn update_latency_stats(&self, timer_tick: u64, factor: InspectFactor) {
        debug!("update latency statistics for rfstore";
                "tick" => timer_tick);
        let task = PdTask::InspectLatency { factor };
        if let Err(e) = self.0.schedule(task) {
            warn!(
                "failed to send inspect rfstore latency task to pd worker";
                "err" => ?e,
            );
        }
    }
}

pub struct StatsMonitor<T>
where
    T: StoreStatsReporter,
{
    reporter: T,
    handle: Option<JoinHandle<()>>,
    timer: Option<Sender<bool>>,
    read_stats_sender: Option<SyncSender<ReadStats>>,
    cpu_stats_sender: Option<SyncSender<Arc<RawRecords>>>,
    collect_store_infos_interval: Duration,
    // Load-based split evaluation cadence.
    load_base_split_check_interval: Duration,
    collect_tick_interval: Duration,
    inspect_raft_latency_interval: Duration, // for raft mount path
    inspect_kvdb_latency_interval: Duration, // for kvdb mount path
    inspect_network_interval: Duration,
    region_cpu_records_collector: Option<CollectorGuard>,
}

impl<T> StatsMonitor<T>
where
    T: StoreStatsReporter,
{
    pub fn new(
        interval: Duration,
        inspect_raft_latency_interval: Duration,
        inspect_kvdb_latency_interval: Duration,
        inspect_network_interval: Duration,
        reporter: T,
    ) -> Self {
        StatsMonitor {
            reporter,
            handle: None,
            timer: None,
            read_stats_sender: None,
            cpu_stats_sender: None,
            collect_store_infos_interval: interval,
            load_base_split_check_interval: cmp::min(
                DEFAULT_LOAD_BASE_SPLIT_CHECK_INTERVAL,
                interval,
            ),
            // Use the smallest inspect latency as the minimal limitation for collecting tick.
            collect_tick_interval: cmp::min(
                get_minimal_inspect_tick_interval(
                    inspect_raft_latency_interval,
                    inspect_kvdb_latency_interval,
                    inspect_network_interval,
                ),
                interval.min(default_collect_tick_interval()),
            ),
            inspect_raft_latency_interval,
            inspect_kvdb_latency_interval,
            inspect_network_interval,
            region_cpu_records_collector: None,
        }
    }

    // Collecting thread information and obtaining qps informations.
    // They run together in the same thread by taking module at different intervals.
    pub fn start(
        &mut self,
        mut auto_split_controller: AutoSplitController,
        collector_reg_handle: CollectorRegHandle,
        split_validator: SplitValidator,
    ) -> Result<(), std::io::Error> {
        if self.collect_tick_interval
            < cmp::min(
                get_minimal_inspect_tick_interval(
                    self.inspect_raft_latency_interval,
                    self.inspect_kvdb_latency_interval,
                    self.inspect_network_interval,
                ),
                default_collect_tick_interval(),
            )
        {
            info!(
                "interval is too small, skip stats monitoring. If we are running tests, it is normal, otherwise a check is needed."
            );
            return Ok(());
        }
        let region_cpu_records_collector =
            collector_reg_handle.register(Box::new(self.reporter.clone()), false);
        info!("registered region cpu records collector for rfstore");
        let mut timer_cnt = 0; // to run functions with different intervals in a loop
        let tick_interval = self.collect_tick_interval;
        let collect_store_infos_interval =
            interval_to_tick_count(self.collect_store_infos_interval, tick_interval);
        let load_base_split_check_interval =
            interval_to_tick_count(self.load_base_split_check_interval, tick_interval);
        let update_raftdisk_latency_stats_interval =
            interval_to_tick_count(self.inspect_raft_latency_interval, tick_interval);
        let update_kvdisk_latency_stats_interval =
            interval_to_tick_count(self.inspect_kvdb_latency_interval, tick_interval);
        let update_network_latency_stats_interval =
            interval_to_tick_count(self.inspect_network_interval, tick_interval);

        let (timer_tx, timer_rx) = mpsc::channel();
        self.timer = Some(timer_tx);

        let (read_stats_sender, read_stats_receiver) =
            mpsc::sync_channel(STATS_CHANNEL_CAPACITY_LIMIT);
        self.read_stats_sender = Some(read_stats_sender);

        let (cpu_stats_sender, cpu_stats_receiver) =
            mpsc::sync_channel(STATS_CHANNEL_CAPACITY_LIMIT);
        self.cpu_stats_sender = Some(cpu_stats_sender);

        let reporter = self.reporter.clone();
        let props = tikv_util::thread_group::current_properties();

        fn is_enable_tick(timer_cnt: u64, interval: u64) -> bool {
            interval != 0 && timer_cnt.is_multiple_of(interval)
        }
        let h = std::thread::Builder::new()
            .name(thd_name!("stats-monitor"))
            .spawn_wrapper(move || {
                tikv_util::thread_group::set_properties(props);

                // Create different `ThreadInfoStatistics` for different purposes to
                // make sure the record won't be disturbed.
                let mut collect_store_infos_thread_stats = ThreadInfoStatistics::new();
                let mut load_base_split_thread_stats = ThreadInfoStatistics::new();
                let mut auto_split_controller_ctx =
                    AutoSplitControllerContext::new(STATS_CHANNEL_CAPACITY_LIMIT);
                while let Err(mpsc::RecvTimeoutError::Timeout) =
                    timer_rx.recv_timeout(tick_interval)
                {
                    if is_enable_tick(timer_cnt, collect_store_infos_interval) {
                        StatsMonitor::collect_store_infos(
                            &mut collect_store_infos_thread_stats,
                            &reporter,
                        );
                    }
                    if is_enable_tick(timer_cnt, load_base_split_check_interval) {
                        StatsMonitor::load_base_split(
                            &mut auto_split_controller,
                            &mut auto_split_controller_ctx,
                            &read_stats_receiver,
                            &cpu_stats_receiver,
                            &mut load_base_split_thread_stats,
                            &reporter,
                            &split_validator,
                        );
                    }
                    if is_enable_tick(timer_cnt, update_raftdisk_latency_stats_interval) {
                        reporter.update_latency_stats(timer_cnt, InspectFactor::RaftDisk);
                    }
                    if is_enable_tick(timer_cnt, update_kvdisk_latency_stats_interval) {
                        reporter.update_latency_stats(timer_cnt, InspectFactor::KvDisk);
                    }
                    if is_enable_tick(timer_cnt, update_network_latency_stats_interval) {
                        reporter.update_latency_stats(timer_cnt, InspectFactor::Network);
                    }
                    timer_cnt += 1;
                }
            })?;

        self.handle = Some(h);
        self.region_cpu_records_collector = Some(region_cpu_records_collector);
        Ok(())
    }

    pub fn collect_store_infos(thread_stats: &mut ThreadInfoStatistics, reporter: &T) {
        thread_stats.record();
        let cpu_usages = convert_record_pairs(thread_stats.get_cpu_usages());
        let read_io_rates = convert_record_pairs(thread_stats.get_read_io_rates());
        let write_io_rates = convert_record_pairs(thread_stats.get_write_io_rates());

        reporter.report_store_infos(cpu_usages, read_io_rates, write_io_rates);
    }

    pub fn load_base_split(
        auto_split_controller: &mut AutoSplitController,
        auto_split_controller_ctx: &mut AutoSplitControllerContext,
        read_stats_receiver: &Receiver<ReadStats>,
        cpu_stats_receiver: &Receiver<Arc<RawRecords>>,
        thread_stats: &mut ThreadInfoStatistics,
        reporter: &T,
        split_validator: &SplitValidator,
    ) {
        let start_time = TiInstant::now();
        if auto_split_controller.refresh_and_check_cfg() == SplitConfigChange::ResetStats {
            auto_split_controller_ctx
                .discard_pending_stats(read_stats_receiver, cpu_stats_receiver);
            // Start the next CPU-rate interval after the config boundary.
            thread_stats.record();
            for rank in 0..TOP_N {
                READ_QPS_TOPN
                    .with_label_values(&[&rank.to_string()])
                    .set(0.0);
            }
            LOAD_BASE_SPLIT_DURATION_HISTOGRAM.observe(start_time.saturating_elapsed_secs());
            return;
        }
        let (top_qps, split_infos) = auto_split_controller.flush(
            auto_split_controller_ctx,
            read_stats_receiver,
            cpu_stats_receiver,
            thread_stats,
            split_validator,
        );
        auto_split_controller.clear();
        auto_split_controller_ctx.maybe_gc();
        reporter.auto_split(split_infos);
        for i in 0..TOP_N {
            if i < top_qps.len() {
                READ_QPS_TOPN
                    .with_label_values(&[&i.to_string()])
                    .set(top_qps[i] as f64);
            } else {
                READ_QPS_TOPN.with_label_values(&[&i.to_string()]).set(0.0);
            }
        }
        LOAD_BASE_SPLIT_DURATION_HISTOGRAM.observe(start_time.saturating_elapsed_secs());
    }

    pub fn stop(&mut self) {
        if let Some(h) = self.handle.take() {
            drop(self.timer.take());
            drop(self.read_stats_sender.take());
            drop(self.cpu_stats_sender.take());
            if std::thread::current().id() == h.thread().id() {
                // TODO: Make PD worker shutdown ordering guarantee that
                // `StatsMonitor::stop` runs before dropping the PD worker pool, so this
                // self-detach path only serves as a safety net.
                warn!("stats collector stop called from its own thread, detach without join");
            } else if let Err(e) = h.join() {
                error!("join stats collector failed"; "err" => ?e);
            }
        }
        self.region_cpu_records_collector.take();
    }

    #[inline]
    pub fn maybe_send_read_stats(&self, read_stats: ReadStats) {
        if let Some(sender) = &self.read_stats_sender {
            if sender.try_send(read_stats).is_err() {
                debug!("send read_stats failed, are we shutting down or channel is full?")
            }
        }
    }

    #[inline]
    pub fn maybe_send_cpu_stats(&self, cpu_stats: Arc<RawRecords>) {
        if let Some(sender) = &self.cpu_stats_sender {
            if sender.try_send(cpu_stats).is_err() {
                debug!("send region cpu info failed, are we shutting down or channel is full?")
            }
        }
    }
}

/// Handle for a per-keyspace CMEK auto-rotate background loop. Dropping the
/// handle (via
/// `stop_cmek_auto_rotate_task`) signals cancellation through `cancel_tx` and
/// aborts the task.
struct CmekAutoRotateTask {
    cancel_tx: watch::Sender<bool>,
    join_handle: tokio::task::JoinHandle<()>,
}

pub struct PdRunner {
    store_id: u64,
    pd_client: Arc<dyn PdClient>,
    /// Shared conf-change manager used by both manual paths (status server)
    /// and the local auto-rotate loops.
    encryption_conf_change_mgr: EncryptionConfChangeManager,
    /// Active auto-rotate loops keyed by `keyspace_id`. Only populated on the
    /// anchor region's leader and cleared when leadership moves away.
    cmek_auto_rotate_tasks: HashMap<u32, CmekAutoRotateTask>,
    enable_cmek_auto_rotation: bool,
    router: RaftRouter,
    cold_store_liveness: Arc<ColdStoreLiveness>,
    region_peers: HashMap<u64, PeerStat>,
    readers: Arc<papaya::HashMap<u64, Arc<ReadDelegate>>>,
    region_storage_size_metrics: HashMap<u64, RegionStorageSizeMetric>,
    keyspace_storage_size_metrics: HashMap<u32, StorageSizeMetricValues>,
    region_map: RegionMap,
    region_buckets: HashMap<u64, ReportBucket>,
    store_heartbeat_interval: Duration,
    cold_region_cfg_tracker: Tracker<RfStoreConfig>,
    cold_store_down_grace_period: Option<Duration>,
    last_cold_store_liveness_refresh: Option<Instant>,
    cold_store_liveness_refreshing: Arc<AtomicBool>,
    store_stat: StoreStat,
    store_map: HashMap<u64, bool>,
    is_hb_receiver_scheduled: bool,
    // Records the boot time.
    start_ts: UnixSecs,

    // use for Runner inner handle function to send Task to itself
    // actually it is the sender connected to Runner's Worker which
    // calls Runner's run() on Task received.
    scheduler: Scheduler<PdTask>,

    // region_id -> CPU time breakdown accumulated for region heartbeat reporting.
    // Region heartbeat is sent by the leader, but these counters follow the
    // same local-peer scope as read bytes/keys/query stats and may include
    // follower or stale reads served by this store.
    region_cpu_records_since_region_heartbeat: HashMap<u64, RegionCpuRecord>,
    // region_id -> CPU time breakdown accumulated for store heartbeat peer stats.
    region_cpu_records_since_store_heartbeat: HashMap<u64, RegionCpuRecord>,

    concurrency_manager: ConcurrencyManager,
    remote: Remote<yatp::task::future::TaskCell>,
    background_worker_remote: Remote<yatp::task::future::TaskCell>,
    kv: kvengine::Engine,
    raft_cpu_collector: CpuUtilCollector,
    transfer_leader_limiter: TransferLeaderLimiter,
    skip_storage_size_metrics_threshold: u64,
    gc_safe_point_metrics_keyspace_count_threshold: usize,
    #[allow(dead_code)]
    enable_safe_point_v2: bool,
    fallback_to_legacy_gc_api: Arc<AtomicBool>,
    fallback_to_legacy_gc_api_start_time: Arc<std::sync::atomic::AtomicU64>,
    legacy_gc_api_watch_started: Arc<AtomicBool>,
    update_gc_safe_point_in_progress: Arc<AtomicBool>,
    gc_states_sync: Option<super::gc_states::GcStatesSync>,
    // Metric label values currently present in KEYSPACE_GC_SAFE_POINTS_GAUGE_VEC.
    // Store label strings instead of keyspace IDs so stale series can be removed
    // with the exact label value that was used when the series was created.
    last_reported_gc_safe_point_keyspace_labels: Arc<Mutex<HashSet<String>>>,

    stats_monitor: StatsMonitor<WrappedScheduler>,
    health_reporter: RfStoreReporter,
    _health_controller: HealthController,

    split_validator: SplitValidator,
}

const HOTSPOT_KEY_RATE_THRESHOLD: u64 = 128;
const HOTSPOT_QUERY_RATE_THRESHOLD: u64 = 128;
const HOTSPOT_BYTE_RATE_THRESHOLD: u64 = 8 * 1024;
const HOTSPOT_REPORT_CAPACITY: usize = 1000;
const HOTSPOT_REPORT_METRICS: usize = 5;
const MAX_COLD_STORE_LIVENESS_REFRESH_INTERVAL: Duration = Duration::from_secs(60);
const UNIFIED_READ_POOL_THREAD: &str = "unified-read";
// Keep scheduler matching broad for CPU attribution. It matches both
// `sched-worker-*` and `sched-*` thread families.
const SCHEDULER_THREAD_PREFIX: &str = "sched";

// TODO: support dynamic configure threshold in future.
fn hotspot_cpu_usage_report_threshold() -> u64 {
    #[cfg(feature = "failpoints")]
    fail_point!("mock_hotspot_threshold", |_| { 0 });

    1
}

fn hotspot_key_report_threshold() -> u64 {
    #[cfg(feature = "failpoints")]
    fail_point!("mock_hotspot_threshold", |_| { 0 });

    HOTSPOT_KEY_RATE_THRESHOLD * 10
}

fn hotspot_byte_report_threshold() -> u64 {
    #[cfg(feature = "failpoints")]
    fail_point!("mock_hotspot_threshold", |_| { 0 });

    HOTSPOT_BYTE_RATE_THRESHOLD * 10
}

fn hotspot_query_num_report_threshold() -> u64 {
    #[cfg(feature = "failpoints")]
    fail_point!("mock_hotspot_threshold", |_| { 0 });

    HOTSPOT_QUERY_RATE_THRESHOLD * 10
}

#[inline]
fn matches_scheduler_thread_name(thread_name: &str) -> bool {
    matches_thread_name_prefix(thread_name, SCHEDULER_THREAD_PREFIX)
}

#[inline]
fn should_report_hotspot_read_peer(
    read_bytes: u64,
    read_keys: u64,
    query_stats: &QueryStats,
    unified_read_cpu_usage: u64,
) -> bool {
    !(read_bytes < hotspot_byte_report_threshold()
        && read_keys < hotspot_key_report_threshold()
        && query_stats.get_read_query_num() < hotspot_query_num_report_threshold()
        && unified_read_cpu_usage < hotspot_cpu_usage_report_threshold())
}

const STORE_HEARTBEAT_TOPN_LOG_LIMIT: usize = 5;
const STORE_HEARTBEAT_TOPN_LOG_MIN_CPU: u64 = 10;

#[derive(Debug)]
struct TopReadCpuPeer {
    region_id: u64,
    read_cpu: u64,
    sched_cpu: u64,
}

fn should_log_store_heartbeat_top_read_cpu() -> bool {
    matches!(get_log_level(), Some(Level::Debug) | Some(Level::Trace))
}

fn log_store_heartbeat_top_read_cpu(
    store_id: u64,
    interval_seconds: u64,
    report_peers: &HashMap<u64, pdpb::PeerStat>,
) {
    if report_peers.is_empty() {
        return;
    }

    let mut top_peers: Vec<TopReadCpuPeer> = report_peers
        .values()
        .map(|stat| TopReadCpuPeer {
            region_id: stat.get_region_id(),
            read_cpu: stat.get_cpu_stats().get_unified_read(),
            sched_cpu: stat.get_cpu_stats().get_scheduler(),
        })
        .collect();
    top_peers.sort_unstable_by(|lhs, rhs| {
        rhs.read_cpu
            .cmp(&lhs.read_cpu)
            .then_with(|| rhs.sched_cpu.cmp(&lhs.sched_cpu))
            .then_with(|| lhs.region_id.cmp(&rhs.region_id))
    });
    if top_peers[0].read_cpu < STORE_HEARTBEAT_TOPN_LOG_MIN_CPU {
        return;
    }
    top_peers.truncate(STORE_HEARTBEAT_TOPN_LOG_LIMIT);
    let top_peers_max_cpu = top_peers[0].read_cpu;
    let top_peers_avg_cpu =
        top_peers.iter().map(|peer| peer.read_cpu).sum::<u64>() / top_peers.len() as u64;
    let top_peers_p50_cpu = if top_peers.len() % 2 == 1 {
        top_peers[top_peers.len() / 2].read_cpu
    } else {
        let upper = top_peers[(top_peers.len() / 2) - 1].read_cpu;
        let lower = top_peers[top_peers.len() / 2].read_cpu;
        (upper + lower) / 2
    };

    debug!(
        "store heartbeat top read cpu peers";
        "store_id" => store_id,
        "interval_seconds" => interval_seconds,
        "reported_peers_count" => report_peers.len(),
        "top_peers_max_cpu" => top_peers_max_cpu,
        "top_peers_avg_cpu" => top_peers_avg_cpu,
        "top_peers_p50_cpu" => top_peers_p50_cpu,
        "top_peers" => ?top_peers,
    );
}

#[derive(Default)]
struct RegionCpuUsage {
    unified_read_cpu_usage: u64,
    scheduler_cpu_usage: u64,
}

fn cpu_usage_from_millis(cpu_time_ms: u64, interval_seconds: u64) -> u64 {
    if interval_seconds == 0 {
        return 0;
    }
    ((Duration::from_millis(cpu_time_ms).as_secs_f64() * 100.0) / interval_seconds as f64) as u64
}

fn calculate_region_cpu_usage(
    cpu_record: RegionCpuRecord,
    interval_seconds: u64,
) -> RegionCpuUsage {
    RegionCpuUsage {
        unified_read_cpu_usage: cpu_usage_from_millis(
            cpu_record.unified_read_cpu_time_ms as u64,
            interval_seconds,
        ),
        scheduler_cpu_usage: cpu_usage_from_millis(
            cpu_record.scheduler_cpu_time_ms as u64,
            interval_seconds,
        ),
    }
}

fn report_interval_start(start_ts: UnixSecs, last_report_ts: UnixSecs) -> UnixSecs {
    if last_report_ts.is_zero() {
        start_ts
    } else {
        last_report_ts
    }
}

struct StoreHeartbeatPeerReport {
    report_peers: HashMap<u64, pdpb::PeerStat>,
    // Keep raw CPU milliseconds so store-level region_sum gauges can convert
    // after aggregation instead of truncating per region first.
    region_unified_read_cpu_time_ms_sum: u64,
    region_scheduler_cpu_time_ms_sum: u64,
}

fn collect_report_peers_for_store_heartbeat(
    region_peers: &mut HashMap<u64, PeerStat>,
    region_cpu_records_since_store_heartbeat: &mut HashMap<u64, RegionCpuRecord>,
    interval_seconds: u64,
) -> StoreHeartbeatPeerReport {
    let has_interval = interval_seconds > 0;
    let mut report_peers = HashMap::default();
    let mut region_unified_read_cpu_time_ms_sum = 0;
    let mut region_scheduler_cpu_time_ms_sum = 0;
    for (region_id, region_peer) in region_peers.iter_mut() {
        let read_bytes = region_peer.read_bytes - region_peer.last_store_report_read_bytes;
        let read_keys = region_peer.read_keys - region_peer.last_store_report_read_keys;
        let query_stats = region_peer
            .query_stats
            .sub_query_stats(&region_peer.last_store_report_query_stats);
        let cpu_record = region_cpu_records_since_store_heartbeat
            .remove(region_id)
            .unwrap_or_default();
        let cpu_usage = if has_interval {
            calculate_region_cpu_usage(cpu_record, interval_seconds)
        } else {
            RegionCpuUsage::default()
        };
        if has_interval {
            region_unified_read_cpu_time_ms_sum += cpu_record.unified_read_cpu_time_ms as u64;
            region_scheduler_cpu_time_ms_sum += cpu_record.scheduler_cpu_time_ms as u64;
        }
        region_peer.last_store_report_read_bytes = region_peer.read_bytes;
        region_peer.last_store_report_read_keys = region_peer.read_keys;
        region_peer
            .last_store_report_query_stats
            .fill_query_stats(&region_peer.query_stats);
        // Store heartbeat still reports read hotspots, so CPU admission only
        // uses unified-read pool CPU. If store heartbeat later also reports
        // write hotspots, scheduler CPU should be folded into this check.
        if !should_report_hotspot_read_peer(
            read_bytes,
            read_keys,
            &query_stats,
            cpu_usage.unified_read_cpu_usage,
        ) {
            continue;
        }
        let mut read_stat = pdpb::PeerStat::default();
        read_stat.set_region_id(*region_id);
        read_stat.set_read_keys(read_keys);
        read_stat.set_read_bytes(read_bytes);
        read_stat.set_query_stats(query_stats.0);
        let mut cpu_stats = pdpb::CpuStats::default();
        cpu_stats.set_unified_read(cpu_usage.unified_read_cpu_usage);
        cpu_stats.set_scheduler(cpu_usage.scheduler_cpu_usage);
        read_stat.set_cpu_stats(cpu_stats);
        report_peers.insert(*region_id, read_stat);
    }
    // Drain orphan CPU records for regions that are no longer tracked in
    // `region_peers` to avoid stale accumulation after destroy or merge.
    region_cpu_records_since_store_heartbeat.clear();
    StoreHeartbeatPeerReport {
        report_peers,
        region_unified_read_cpu_time_ms_sum,
        region_scheduler_cpu_time_ms_sum,
    }
}

impl PdRunner {
    #[allow(unused)]
    const INTERVAL_DIVISOR: u32 = 2;

    pub(crate) fn new(
        cfg: &RfStoreConfig,
        cold_region_cfg_tracker: Tracker<RfStoreConfig>,
        store_id: u64,
        pd_client: Arc<dyn PdClient>,
        router: RaftRouter,
        readers: Arc<papaya::HashMap<u64, Arc<ReadDelegate>>>,
        cold_store_liveness: Arc<ColdStoreLiveness>,
        scheduler: Scheduler<PdTask>,
        auto_split_controller: AutoSplitController,
        collector_reg_handle: CollectorRegHandle,
        concurrency_manager: ConcurrencyManager,
        remote: Remote<yatp::task::future::TaskCell>,
        background_worker_remote: Remote<yatp::task::future::TaskCell>,
        kv: kvengine::Engine,
        raft_cpu_collector: CpuUtilCollector,
        transfer_leader_limiter: TransferLeaderLimiter,
        skip_storage_size_metrics_threshold: u64,
        enable_safe_point_v2: bool,
        health_controller: HealthController,
    ) -> PdRunner {
        // Initialize the `StoreStat` with the sepecified inpsecting threshold for CPU
        // usage, which is used to lower down the bias when updating `SlowScore`.
        let mut store_stat = StoreStat::default();
        store_stat.set_cpu_quota(SysQuota::cpu_cores_quota(), cfg.inspect_cpu_util_thd);

        let store_heartbeat_interval = cfg.pd_store_heartbeat_tick_interval.0;
        let interval = store_heartbeat_interval / NUM_COLLECT_STORE_INFOS_PER_HEARTBEAT;
        let mut stats_monitor = StatsMonitor::new(
            interval,
            cfg.inspect_interval.0,
            cfg.inspect_kvdb_interval.0,
            cfg.inspect_network_interval.0,
            WrappedScheduler(scheduler.clone()),
        );
        let split_validator = SplitValidator::new();
        if let Err(e) = stats_monitor.start(
            auto_split_controller,
            collector_reg_handle,
            split_validator.clone(),
        ) {
            error!("failed to start stats collector, error = {:?}", e);
        }

        let health_reporter_config = ReporterConfig {
            inspect_raft_interval: cfg.inspect_interval.0,
            inspect_kvdb_interval: cfg.inspect_kvdb_interval.0,
            inspect_network_interval: cfg.inspect_network_interval.0,
        };

        let health_reporter = RfStoreReporter::new(&health_controller, health_reporter_config);
        let encryption_conf_change_mgr = EncryptionConfChangeManager::new(
            pd_client.clone(),
            OwnerCheckMode::Enforced {
                owner_store_id: store_id,
            },
        );
        let gc_states_sync = kv.opts.enable_watch_gc_states.then(|| {
            super::gc_states::GcStatesSync::start(
                pd_client.clone(),
                kv.clone(),
                &background_worker_remote,
            )
        });
        PdRunner {
            store_id,
            pd_client,
            encryption_conf_change_mgr,
            cmek_auto_rotate_tasks: HashMap::default(),
            enable_cmek_auto_rotation: cfg.enable_cmek_auto_rotation,
            router,
            readers,
            cold_store_liveness,
            store_heartbeat_interval,
            cold_region_cfg_tracker,
            cold_store_down_grace_period: (cfg.cold_region.policy != ColdRegionPolicy::Disabled)
                .then_some(cfg.cold_region.store_down_grace_period.0),
            last_cold_store_liveness_refresh: None,
            cold_store_liveness_refreshing: Arc::new(AtomicBool::new(false)),
            is_hb_receiver_scheduled: false,
            region_peers: HashMap::default(),
            region_storage_size_metrics: HashMap::default(),
            keyspace_storage_size_metrics: HashMap::default(),
            region_map: Default::default(),
            region_buckets: HashMap::default(),
            store_stat, // Use the initialized one.
            store_map: HashMap::default(),
            start_ts: UnixSecs::now(),
            scheduler,
            region_cpu_records_since_region_heartbeat: HashMap::default(),
            region_cpu_records_since_store_heartbeat: HashMap::default(),
            concurrency_manager,
            remote,
            background_worker_remote,
            kv,
            raft_cpu_collector,
            transfer_leader_limiter,
            skip_storage_size_metrics_threshold,
            gc_safe_point_metrics_keyspace_count_threshold: cfg
                .gc_safe_point_metrics_keyspace_count_threshold,
            enable_safe_point_v2,
            fallback_to_legacy_gc_api: Arc::new(AtomicBool::new(false)),
            fallback_to_legacy_gc_api_start_time: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            legacy_gc_api_watch_started: Arc::new(AtomicBool::new(false)),
            update_gc_safe_point_in_progress: Arc::new(AtomicBool::new(false)),
            gc_states_sync,
            last_reported_gc_safe_point_keyspace_labels: Arc::new(Mutex::new(HashSet::default())),

            stats_monitor,
            health_reporter,
            _health_controller: health_controller,

            split_validator,
        }
    }

    fn peer_tag(&self, region: &Region) -> PeerTag {
        let id_ver = RegionIdVer::from_region(region);
        PeerTag::new(self.store_id, id_ver)
    }

    /// True when `region` is the anchor region of `keyspace_id` — i.e. its
    /// start key equals the keyspace prefix. The anchor region's leader owns
    /// the CMEK auto-rotate loop for the keyspace.
    fn is_keyspace_anchor_region(region: &Region, keyspace_id: u32) -> bool {
        raw_start_key(region) == ApiV2::get_keyspace_prefix_by_id(keyspace_id)
    }

    /// Spawns the per-keyspace CMEK auto-rotate loop unless one is already
    /// active. Safe to call repeatedly — a
    /// missing or already-finished task is (re)created.
    fn ensure_cmek_auto_rotate_task(&mut self, keyspace_id: u32) {
        if !self.enable_cmek_auto_rotation {
            return;
        }
        if keyspace_id == 0 || keyspace_id == NULL_KEYSPACE_ID {
            return;
        }
        if let Some(task) = self.cmek_auto_rotate_tasks.get(&keyspace_id) {
            if !task.join_handle.is_finished() {
                return;
            }
        }
        self.cmek_auto_rotate_tasks.remove(&keyspace_id);

        let (cancel_tx, cancel_rx) = watch::channel(false);
        let mgr = self.encryption_conf_change_mgr.clone();
        let store_id = self.store_id;

        let encryption_key_manager = self.kv.get_encryption_key_manager();
        let join_handle = encryption_key_manager.get_runtime().spawn(async move {
            CMEK_AUTO_ROTATE_TASKS.inc();
            CMEK_AUTO_ROTATE_TASK_EVENTS
                .with_label_values(&["start"])
                .inc();
            defer! {{
                CMEK_AUTO_ROTATE_TASKS.dec();
                CMEK_AUTO_ROTATE_TASK_EVENTS
                    .with_label_values(&["stop"])
                    .inc();
            }}
            run_cmek_auto_rotate_loop(mgr, keyspace_id, store_id, cancel_rx).await;
        });

        self.cmek_auto_rotate_tasks.insert(
            keyspace_id,
            CmekAutoRotateTask {
                cancel_tx,
                join_handle,
            },
        );

        debug!(
            "[CMEK] started auto rotation task";
            "keyspace_id" => keyspace_id,
            "store_id" => store_id,
        );
    }

    /// Signals the per-keyspace CMEK auto-rotate loop to stop and aborts it.
    /// No-op if the loop is not running.
    fn stop_cmek_auto_rotate_task(&mut self, keyspace_id: u32) {
        let Some(task) = self.cmek_auto_rotate_tasks.remove(&keyspace_id) else {
            return;
        };
        let _ = task.cancel_tx.send(true);
        task.join_handle.abort();

        debug!(
            "[CMEK] stopping auto rotation task";
            "keyspace_id" => keyspace_id,
            "store_id" => self.store_id,
        );
    }

    // Note: The parameter doesn't contain `self` because this function may
    // be called in an asynchronous context.
    fn handle_ask_batch_split(
        tag: PeerTag,
        router: RaftRouter,
        _scheduler: Scheduler<PdTask>,
        pd_client: Arc<dyn PdClient>,
        split_validator: SplitValidator,
        mut region: metapb::Region,
        split_keys: Vec<Vec<u8>>,
        peer: metapb::Peer,
        right_derive: bool,
        callback: Callback,
        task: String,
        reason: SplitReason,
        remote: Remote<yatp::task::future::TaskCell>,
        kv: kvengine::Engine,
    ) {
        let is_load_split = reason == SplitReason::Load;
        if split_keys.is_empty() {
            info!("empty split key, skip ask batch split";
                "region" => tag);
            Self::record_load_split_failed(is_load_split);
            return;
        }
        if reason != SplitReason::Admin && split_validator.is_disabled(region.get_id()) {
            Self::record_load_split_failed(is_load_split);
            return;
        }
        let master_key = kv.get_master_key();
        let dfs = kv.get_dfs();
        let mut encryption_keys = vec![];
        let mut encryption_cfgs = vec![];
        for i in 0..=split_keys.len() {
            let raw_start = if i == 0 {
                raw_start_key(&region)
            } else {
                Key::from_encoded_slice(&split_keys[i - 1])
                    .into_raw()
                    .unwrap_or_default()
            };
            let raw_end = if i == split_keys.len() {
                raw_end_key(&region)
            } else {
                Key::from_encoded_slice(&split_keys[i])
                    .into_raw()
                    .unwrap_or_default()
            };
            if is_whole_keyspace_range(&raw_start, &raw_end) {
                let keyspace_id = ApiV2::get_u32_keyspace_id_by_key(&raw_start).unwrap_or_default();
                match pd_client.get_keyspace_encryption(keyspace_id) {
                    Err(e) if pd_client::grpc_error_is_unimplemented(&e) => {
                        warn!(
                            "get_keyspace_encryption is unimplemented, skip encryption";
                            "region" => tag,
                            "err" => ?e,
                        );
                    }
                    Err(e) => {
                        warn!(
                            "get keyspace encryption config failed";
                            "region" => tag,
                            "err" => ?e,
                        );
                        Self::record_load_split_failed(is_load_split);
                        return;
                    }
                    Ok(cfg) => {
                        let current_encryption_mode =
                            kv.get_encryption_key_manager().current_mode();
                        let encryption_mode = match resolve_encryption_method(
                            keyspace_id,
                            &cfg,
                            current_encryption_mode,
                            &master_key,
                        ) {
                            Ok(mode) => mode,
                            Err(err) => {
                                error!(
                                    "split rejected due to encryption intent mismatch";
                                    "region" => tag,
                                    "keyspace_id" => keyspace_id,
                                    "err" => %err,
                                    "config" => ?cfg,
                                    "current_encryption_mode" => ?current_encryption_mode,
                                );
                                Self::record_load_split_failed(is_load_split);
                                return;
                            }
                        };
                        match encryption_mode {
                            Some(EncryptionMethod::Metadata) => {
                                info!(
                                    "CMEK config found during keyspace split";
                                    "keyspace_id" => keyspace_id,
                                    "config" => format!("{:?}", cfg),
                                );
                                encryption_cfgs.push((keyspace_id, cfg));
                            }
                            Some(EncryptionMethod::Legacy) => {
                                let encryption_key = master_key.generate_encryption_key().export();
                                info!(
                                    "legacy encryption enabled during keyspace split";
                                    "keyspace_id" => keyspace_id,
                                );
                                encryption_keys.push((keyspace_id, encryption_key));
                            }
                            None => {}
                        }
                    }
                }
            }
        }

        // CRITICAL: mixed encryption intents in one batch split can silently drop
        // encryption info, because flag_data can only carry one payload kind
        // (legacy keys OR metadata metas).
        if let Some((legacy_keyspaces, meta_keyspaces)) =
            mixed_batch_split_encryption_intents(&encryption_keys, &encryption_cfgs)
        {
            error!(
                "reject batch split carrying mixed encryption intents";
                "region" => tag,
                "legacy_keyspaces" => ?legacy_keyspaces,
                "meta_keyspaces" => ?meta_keyspaces,
            );
            Self::record_load_split_failed(is_load_split);
            return;
        }

        let callback = if is_load_split {
            Self::load_base_split_callback(callback)
        } else {
            callback
        };
        let resp = pd_client.ask_batch_split(region.clone(), split_keys.len(), reason);
        let f = async move {
            match resp.await {
                Ok(mut resp) => {
                    // No-op when no keyspace in this split batch needs new CMEK
                    // metadata.
                    let encryption_metas = match prepare_and_persist_encryption_metas(
                        &pd_client,
                        dfs,
                        &encryption_cfgs,
                    )
                    .await
                    {
                        Ok(metas) => metas,
                        Err(err) => {
                            warn!(
                                "failed to prepare/persist CMEK encryption metas";
                                "err" => format_args!("{:#}", err),
                            );
                            Self::record_load_split_failed(is_load_split);
                            return;
                        }
                    };
                    info!(
                        "try to batch split region";
                        "region" => tag,
                        "new_region_ids" => ?resp.get_ids(),
                        "region" => ?region,
                        "task" => task,
                    );

                    let admin_req = new_batch_split_region_request(
                        split_keys,
                        resp.take_ids().into(),
                        right_derive,
                    );
                    let region_id = region.get_id();
                    let epoch = region.take_region_epoch();
                    let mut req = new_admin_command(region_id, epoch, peer, admin_req);
                    if !encryption_keys.is_empty() || !encryption_metas.is_empty() {
                        let header = req.mut_header();
                        let flag_data = if !encryption_metas.is_empty() {
                            encode_split_flag_encryption_metas(encryption_metas)
                        } else {
                            encode_split_flag_encryption_keys(encryption_keys)
                        };
                        header.set_flag_data(flag_data);
                    }
                    let mut cmd = RaftCommand::new(req, TraceContext::default(), callback);
                    if is_load_split {
                        cmd.kind = RaftCommandKind::LoadSplit;
                    }
                    if !router.try_send(region_id, PeerMsg::RaftCommand(cmd)) {
                        Self::record_load_split_failed(is_load_split);
                    }
                }
                Err(e) => {
                    warn!(
                        "ask batch split failed";
                        "region" => tag,
                        "err" => ?e,
                    );
                    Self::record_load_split_failed(is_load_split);
                }
            }
        };
        remote.spawn(f);
    }

    fn record_load_split_failed(is_load_split: bool) {
        if is_load_split {
            LOAD_BASE_SPLIT_EVENT.split_failed.inc();
        }
    }

    fn load_base_split_callback(callback: Callback) -> Callback {
        Callback::write(Box::new(move |resp| {
            if resp.response.get_header().has_error() {
                LOAD_BASE_SPLIT_EVENT.split_failed.inc();
            } else {
                LOAD_BASE_SPLIT_EVENT.split_success.inc();
            }
            callback.invoke_with_response_ext(resp.response, resp.key_errors);
        }))
    }

    fn handle_heartbeat(
        &mut self,
        term: u64,
        region: metapb::Region,
        peer: metapb::Peer,
        region_stat: RegionStat,
        replication_status: Option<RegionReplicationStatus>,
        skip_storage_size_metric: bool,
        bucket_meta: Option<metapb::BucketMeta>,
    ) {
        self.store_stat
            .region_bytes_written
            .observe(region_stat.written_bytes as f64);
        self.store_stat
            .region_keys_written
            .observe(region_stat.written_keys as f64);
        self.store_stat
            .region_bytes_read
            .observe(region_stat.read_bytes as f64);
        self.store_stat
            .region_keys_read
            .observe(region_stat.read_keys as f64);

        for p in region.get_peers() {
            let store_id = p.get_store_id();
            if let std::collections::hash_map::Entry::Vacant(entry) = self.store_map.entry(store_id)
            {
                let resp = self.pd_client.get_store(store_id);
                match resp {
                    Ok(store) => {
                        let is_tiflash = store.get_labels().iter().any(|label| {
                            label.get_key() == "engine" && label.get_value() == "tiflash"
                        });
                        entry.insert(is_tiflash);
                    }
                    Err(e) => {
                        error!("failed to get store from pd"; "store_id" => store_id, "err" => ?e);
                    }
                }
            }
        }

        // For tiflash replica created through tiflash-write, there must be at least one
        // tiflash peer. TODO: remove this after we totally sunset tiflash-write.
        let has_tiflash_replicas = region.get_peers().iter().any(|p| {
            let store_id = p.get_store_id();
            self.store_map
                .get(&store_id)
                .is_some_and(|is_tiflash| *is_tiflash)
        });

        // TODO: remove this after columnar kv size freshed.
        let columnar_one_table = if let (Ok(lower_bound), Ok(upper_bound)) = (
            decode_bytes(&mut region.get_start_key(), false),
            decode_bytes(&mut region.get_end_key(), false),
        ) {
            let data_bound = DataBound::new(
                InnerKey::from_outer_key(&lower_bound),
                InnerKey::from_outer_end_key(&upper_bound),
                false,
            );
            let (min_table_id, max_table_id) = get_table_id_from_data_bound(data_bound);
            min_table_id == max_table_id && region_stat.approximate_columnar_size > 0
        } else {
            false
        };
        let columnar_kv_size = if has_tiflash_replicas || columnar_one_table {
            // If a region has tiflash replica created through placement-rule, the Region
            // key range contains only row data, not index data.
            // Therefore, we can set `approximate_columnar_kv_size` equal to
            // `approximate_kv_size` to accurately record the region’s uncompressed columnar
            // KV size.
            // If a region has columnar file and its key range contains only one table_id
            // data bound, we also use the kv size as the columnar kv size.
            Some(region_stat.approximate_kv_size)
        // TODO: uncomment after columnar kv size freshed.
        // } else if region_stat.approximate_columnar_kv_size > 0 {
        //     Some(region_stat.approximate_columnar_kv_size)
        } else if region_stat.approximate_columnar_size > 0 {
            Some(region_stat.approximate_columnar_size)
        } else {
            None
        };

        // For Starter/Essential, update the storage_size metrics for metering
        let keyspace_id = ApiV2::get_u32_keyspace_id_by_key(region.get_start_key());
        if !skip_storage_size_metric {
            let ia_kv_size = region_stat.approximate_ia_kv_size;
            let standard_kv_size = region_stat.approximate_kv_size.saturating_sub(ia_kv_size);

            self.update_region_storage_size_metric(
                region.id,
                keyspace_id,
                Some(standard_kv_size),
                Some(ia_kv_size),
                columnar_kv_size,
            );
        } else {
            self.update_region_storage_size_metric(region.id, keyspace_id, None, None, None);
        }

        let changed = self
            .region_map
            .get(region.id)
            .map(|old| old.get_region_epoch() != region.get_region_epoch())
            .unwrap_or(true);
        if changed {
            self.region_map.put(region.clone())
        }

        // CMEK auto rotation is driven by the anchor region's leader. Region
        // heartbeats are only emitted by leaders, so this is a cheap fallback
        // to re-arm the loop if a prior role-change event was dropped.
        if let Some(keyspace_id) = ApiV2::get_u32_keyspace_id_by_key(region.get_start_key()) {
            if keyspace_id != 0
                && keyspace_id != NULL_KEYSPACE_ID
                && Self::is_keyspace_anchor_region(&region, keyspace_id)
            {
                self.ensure_cmek_auto_rotate_task(keyspace_id);
            }
        }

        STORE_ENGINE_FLOW_VEC
            .with_label_values(&["kv", "bytes_read"])
            .inc_by(region_stat.read_bytes);
        STORE_ENGINE_FLOW_VEC
            .with_label_values(&["kv", "keys_read"])
            .inc_by(region_stat.read_keys);
        STORE_ENGINE_FLOW_VEC
            .with_label_values(&["kv", "bytes_written"])
            .inc_by(region_stat.written_bytes);
        STORE_ENGINE_FLOW_VEC
            .with_label_values(&["kv", "keys_written"])
            .inc_by(region_stat.written_keys);
        STORE_ENGINE_FLOW_VEC
            .with_label_values(&["kv", "wal_file_bytes"])
            .inc_by(region_stat.written_bytes);

        let resp = self.pd_client.region_heartbeat(
            term,
            region.clone(),
            peer,
            region_stat,
            replication_status,
            bucket_meta,
        );
        let f = async move {
            if let Err(e) = resp.await {
                debug!(
                    "failed to send heartbeat";
                    "region_id" => region.get_id(),
                    "err" => ?e
                );
            }
        };
        self.remote.spawn(f);
    }

    pub fn set_region_storage_size_metric(
        region_id: u64,
        keyspace_id: Option<u32>,
        standard_kv_size: u64,
        ia_kv_size: u64,
        columnar_kv_size: u64,
    ) {
        let Some(keyspace_id) = keyspace_id else {
            return;
        };

        // The third label is keyspace_id (legacy, always available) or
        // keyspace_name (resolved through PD; skip on cache miss so we don't
        // emit a misleading empty label).
        let Some(keyspace_label) =
            keyspace_metric_label(keyspace_id, store_size_uses_keyspace_name())
        else {
            return;
        };
        let keyspace_label_str = keyspace_label.as_str();

        let region_id_string = region_id.to_string();
        let region_id_str = region_id_string.as_str();
        let metric = store_size_gauge_vec();

        let report_size = |size: u64, type_label: &str, storage_class_label: &str| {
            if size > 0 {
                metric
                    .with_label_values(&[
                        type_label,
                        region_id_str,
                        keyspace_label_str,
                        storage_class_label,
                    ])
                    .set(size as i64);
            } else {
                let _ = metric.remove_label_values(&[
                    type_label,
                    region_id_str,
                    keyspace_label_str,
                    storage_class_label,
                ]);
            }
        };

        debug!(
            "update STORE_SIZE_GAUGE_VEC";
            "region_id_str" => region_id_str,
            "keyspace_label" => keyspace_label_str,
            "standard_kv_size" => standard_kv_size,
            "ia_kv_size" => ia_kv_size,
            "columnar_kv_size" => columnar_kv_size,
        );
        report_size(standard_kv_size, "used", "standard");
        report_size(ia_kv_size, "used", "ia");
        report_size(columnar_kv_size, "tiflash_used", "");
    }

    fn apply_keyspace_storage_size_metric_values(
        keyspace_id: u32,
        values: &StorageSizeMetricValues,
    ) {
        let Some(keyspace_label) =
            keyspace_metric_label(keyspace_id, keyspace_size_uses_keyspace_name())
        else {
            return;
        };
        let keyspace_label_str = keyspace_label.as_str();
        let metric = keyspace_size_gauge_vec();
        for (metric_type, storage_class, value) in [
            ("used", "standard", values.used_standard),
            ("used", "ia", values.used_ia),
            ("tiflash_used", "", values.tiflash_used_standard),
        ] {
            if value > 0 {
                metric
                    .with_label_values(&[metric_type, keyspace_label_str, storage_class])
                    .set(value as i64);
            } else {
                let _ =
                    metric.remove_label_values(&[metric_type, keyspace_label_str, storage_class]);
            }
        }
    }

    fn update_keyspace_storage_size_metric(&self, keyspace_id: u32) {
        let values = self.keyspace_storage_size_metrics.get(&keyspace_id);
        Self::apply_keyspace_storage_size_metric_values(
            keyspace_id,
            values.unwrap_or(&StorageSizeMetricValues::default()),
        );
    }

    fn update_region_storage_size_metric(
        &mut self,
        region_id: u64,
        keyspace_id: Option<u32>,
        standard_kv_size: Option<u64>,
        ia_kv_size: Option<u64>,
        columnar_kv_size: Option<u64>,
    ) {
        let previous = self.region_storage_size_metrics.remove(&region_id);
        let previous_keyspace_id = previous.as_ref().map(|metric| metric.keyspace_id);

        if let Some(previous) = &previous {
            subtract_keyspace_storage_size_metric(
                &mut self.keyspace_storage_size_metrics,
                previous.keyspace_id,
                &previous.values,
            );
            if keyspace_id != Some(previous.keyspace_id) {
                Self::set_region_storage_size_metric(
                    region_id,
                    Some(previous.keyspace_id),
                    0,
                    0,
                    0,
                );
            }
        }

        let Some(keyspace_id) = keyspace_id else {
            if let Some(previous_keyspace_id) = previous_keyspace_id {
                self.update_keyspace_storage_size_metric(previous_keyspace_id);
            }
            return;
        };

        debug!(
            "update STORE_SIZE_GAUGE_VEC";
            "region_id" => region_id,
            "keyspace_id" => keyspace_id,
            "standard_kv_size" => standard_kv_size,
            "ia_kv_size" => ia_kv_size,
            "columnar_kv_size" => columnar_kv_size,
        );

        let values = StorageSizeMetricValues::from_region_report(
            standard_kv_size,
            ia_kv_size,
            columnar_kv_size,
        );
        Self::set_region_storage_size_metric(
            region_id,
            Some(keyspace_id),
            values.used_standard,
            values.used_ia,
            values.tiflash_used_standard,
        );
        add_keyspace_storage_size_metric(
            &mut self.keyspace_storage_size_metrics,
            keyspace_id,
            &values,
        );
        upsert_region_storage_size_metric_cache(
            &mut self.region_storage_size_metrics,
            region_id,
            RegionStorageSizeMetric {
                keyspace_id,
                values,
            },
        );
        if previous_keyspace_id
            .is_some_and(|previous_keyspace_id| previous_keyspace_id != keyspace_id)
        {
            self.update_keyspace_storage_size_metric(previous_keyspace_id.unwrap());
        }
        self.update_keyspace_storage_size_metric(keyspace_id);
    }

    fn handle_store_heartbeat(
        &mut self,
        mut stats: pdpb::StoreStats,
        store_info: Option<StoreInfo>,
        _send_detailed_report: bool,
    ) {
        let now = UnixSecs::now();
        // If `store_info` is None, the given store heartbeat is fake. Keep
        // peer deltas and CPU records untouched so the next real heartbeat
        // still reports a full interval.
        if store_info.is_some() {
            let report_start_ts =
                report_interval_start(self.start_ts, self.store_stat.last_report_ts);
            let interval_seconds = now
                .into_inner()
                .saturating_sub(report_start_ts.into_inner());
            let StoreHeartbeatPeerReport {
                report_peers,
                region_unified_read_cpu_time_ms_sum,
                region_scheduler_cpu_time_ms_sum,
            } = collect_report_peers_for_store_heartbeat(
                &mut self.region_peers,
                &mut self.region_cpu_records_since_store_heartbeat,
                interval_seconds,
            );
            if should_log_store_heartbeat_top_read_cpu() {
                log_store_heartbeat_top_read_cpu(self.store_id, interval_seconds, &report_peers);
            }

            let (mut store_unified_read, mut store_scheduler) = (0_u64, 0_u64);
            for record in &self.store_stat.store_cpu_usages {
                let name = record.get_key();
                if matches_thread_name_prefix(name, UNIFIED_READ_POOL_THREAD) {
                    store_unified_read += record.get_value();
                } else if matches_scheduler_thread_name(name) {
                    store_scheduler += record.get_value();
                }
            }
            crate::store::metrics::STORE_CPU_POOL_GAUGE_VEC
                .unified_read
                .store_level
                .set(store_unified_read as i64);
            crate::store::metrics::STORE_CPU_POOL_GAUGE_VEC
                .unified_read
                .region_sum
                .set(
                    cpu_usage_from_millis(region_unified_read_cpu_time_ms_sum, interval_seconds)
                        as i64,
                );
            crate::store::metrics::STORE_CPU_POOL_GAUGE_VEC
                .scheduler
                .store_level
                .set(store_scheduler as i64);
            crate::store::metrics::STORE_CPU_POOL_GAUGE_VEC
                .scheduler
                .region_sum
                .set(
                    cpu_usage_from_millis(region_scheduler_cpu_time_ms_sum, interval_seconds)
                        as i64,
                );

            stats = collect_report_read_peer_stats(HOTSPOT_REPORT_CAPACITY, report_peers, stats);
        }

        let (capacity, used_size, available) = if store_info.is_some() {
            match collect_engine_size(store_info.as_ref()) {
                Some((capacity, used_size, available)) => (capacity, used_size, available),
                None => return,
            }
        } else {
            // Use last recorded statistics to report.
            (
                self.store_stat.engine_last_capacity_size,
                self.store_stat.engine_last_used_size,
                self.store_stat.engine_last_available_size,
            )
        };
        if capacity == 0 {
            warn!(
                "skip store heartbeat because disk capacity is unavailable";
                "store_id" => stats.get_store_id(),
                "available" => available,
                "used_size" => used_size,
                "has_store_info" => store_info.is_some(),
            );
            return;
        }
        if available == 0 {
            warn!("no available space");
        }
        stats.set_capacity(capacity);
        stats.set_used_size(used_size);
        stats.set_available(available);
        // Update last reported infos on engine_size.
        self.store_stat.engine_last_capacity_size = capacity;
        self.store_stat.engine_last_used_size = used_size;
        self.store_stat.engine_last_available_size = available;

        stats.set_bytes_read(
            self.store_stat.engine_total_bytes_read - self.store_stat.engine_last_total_bytes_read,
        );
        stats.set_keys_read(
            self.store_stat.engine_total_keys_read - self.store_stat.engine_last_total_keys_read,
        );

        self.store_stat
            .engine_total_query_num
            .add_query_stats(stats.get_query_stats()); // add write query stat
        let res = self
            .store_stat
            .engine_total_query_num
            .sub_query_stats(&self.store_stat.engine_last_query_num);
        stats.set_query_stats(res.0);

        stats.set_cpu_usages(self.store_stat.store_cpu_usages.clone().into());
        stats.set_read_io_rates(self.store_stat.store_read_io_rates.clone().into());
        stats.set_write_io_rates(self.store_stat.store_write_io_rates.clone().into());

        let mut interval = pdpb::TimeInterval::default();
        interval.set_start_timestamp(self.store_stat.last_report_ts.into_inner());
        stats.set_interval(interval);
        self.store_stat.engine_last_total_bytes_read = self.store_stat.engine_total_bytes_read;
        self.store_stat.engine_last_total_keys_read = self.store_stat.engine_total_keys_read;
        self.store_stat
            .engine_last_query_num
            .fill_query_stats(&self.store_stat.engine_total_query_num);
        self.store_stat.region_bytes_written.flush();
        self.store_stat.region_keys_written.flush();
        self.store_stat.region_bytes_read.flush();
        self.store_stat.region_keys_read.flush();

        let mut dfs_measure = None;

        // If `store_info` is None, the given Task::StoreHeartbeat should be a fake
        // heartbeat to PD, we won't update the last_report_ts to avoid incorrectly
        // marking current TiKV node in normal state.
        if let Some(store_info) = store_info {
            // Update the timestap for reporting heratbeat.
            self.store_stat.last_report_ts = UnixSecs::now();

            let dfs_meter = store_info.rf_engine.dfs_stats().clone();
            let measure = dfs_meter.measure();
            let mut rf_dfs_stat = DfsStatItem::default();
            let scope = rf_dfs_stat.mut_scope();
            scope.set_component("rfengine".to_owned());
            scope.set_is_global(true);
            rf_dfs_stat.set_write_requests(measure.request_count);
            rf_dfs_stat.set_written_bytes(measure.uploaded_bytes);
            stats.mut_dfs().push(rf_dfs_stat);
            dfs_measure = Some(measure);
        }

        // Set slow score for this node.
        stats.set_slow_score(self.health_reporter.get_disk_slow_score() as u64);
        // Filter out network slow scores equal to 1 to reduce message volume
        let network_scores = self
            .health_reporter
            .get_network_slow_score()
            .into_iter()
            .filter(|(_, score)| *score != 1)
            .collect();
        stats.set_network_slow_scores(network_scores);

        debug!("Sending store heartbeat."; "stats" => ?stats);
        let optional_report = None;
        let resp = self.pd_client.store_heartbeat(stats, optional_report, None);
        let liveness_refresh = self.take_cold_store_liveness_refresh().map(|grace_period| {
            (
                self.pd_client.clone(),
                self.cold_store_liveness.clone(),
                self.store_id,
                grace_period,
            )
        });
        let liveness_refreshing = liveness_refresh
            .as_ref()
            .map(|_| self.cold_store_liveness_refreshing.clone());
        let f = async move {
            match resp.await {
                Ok(_resp) => {
                    if let Some(dfs_measure) = dfs_measure {
                        dfs_measure.acknowledge();
                    }

                    // TODO(x): UpdateReplicationMode
                    // TODO(x): support recovery plan.
                    if GLOBAL_SERVER_READINESS
                        .connected_to_pd
                        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                        .is_ok()
                    {
                        // Log when the server readiness condition changes.
                        info!("ServerReadiness: connected to PD");
                    }
                    if let Some((pd_client, liveness, store_id, grace_period)) = liveness_refresh {
                        match pd_client.get_all_stores_async(true).await {
                            Ok(stores) => liveness.update(store_id, grace_period, &stores),
                            Err(err) => warn!(
                                "failed to refresh cold store liveness";
                                "store_id" => store_id,
                                "err" => ?err,
                            ),
                        }
                    }
                }
                Err(e) => {
                    error!("store heartbeat failed"; "err" => ?e);
                }
            }
            if let Some(refreshing) = liveness_refreshing {
                refreshing.store(false, Ordering::Release);
            }
        };
        self.remote.spawn(f);
    }

    fn take_cold_store_liveness_refresh(&mut self) -> Option<Duration> {
        if let Some(cfg) = self.cold_region_cfg_tracker.any_new() {
            self.cold_store_down_grace_period = (cfg.cold_region.policy
                != ColdRegionPolicy::Disabled)
                .then_some(cfg.cold_region.store_down_grace_period.0);
        }
        let grace_period = self.cold_store_down_grace_period?;
        let refresh_interval = cmp::min(MAX_COLD_STORE_LIVENESS_REFRESH_INTERVAL, grace_period);
        let now = Instant::now();
        if self
            .last_cold_store_liveness_refresh
            .is_some_and(|last| now.saturating_duration_since(last) < refresh_interval)
            || self
                .cold_store_liveness_refreshing
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
        {
            return None;
        }
        self.last_cold_store_liveness_refresh = Some(now);
        Some(grace_period)
    }

    /// Force to send a special heartbeat to pd when current store is hung on
    /// some special circumstances, i.e. disk busy, handler busy and others.
    fn handle_fake_store_heartbeat(&mut self) {
        let mut stats = pdpb::StoreStats::default();
        stats.set_store_id(self.store_id);
        stats.set_region_count(self.region_peers.len() as u32);
        stats.set_start_time(self.start_ts.into_inner() as u32);

        // This calling means that the current node cannot report heartbeat in normaly
        // scheduler. That is, the current node must in `busy` state.
        stats.set_is_busy(true);

        // We do not need to report store_info, so we just set `None` here.
        self.handle_store_heartbeat(stats, None, false);
        warn!("scheduling store_heartbeat timeout, force report store slow score to pd.";
            "store_id" => self.store_id,
        );
    }

    fn is_store_heartbeat_delayed(&self) -> bool {
        let now = UnixSecs::now();
        let interval_second = now.into_inner() - self.store_stat.last_report_ts.into_inner();
        // Only if the `last_report_ts`, that is, the last timestamp of
        // store_heartbeat, exceeds the interval of store heartbaet but less than
        // the given limitation, will it trigger a report of fake heartbeat to
        // make the statistics of slowness percepted by PD timely.
        (interval_second > self.store_heartbeat_interval.as_secs())
            && (interval_second <= STORE_HEARTBEAT_DELAY_LIMIT)
    }

    fn handle_report_batch_split(&self, regions: Vec<metapb::Region>) {
        let resp = self.pd_client.report_batch_split(regions);
        let f = async move {
            if let Err(e) = resp.await {
                warn!("report split failed"; "err" => ?e);
            }
        };
        self.remote.spawn(f);
    }

    fn handle_validate_peer(&self, local_region: metapb::Region, peer: metapb::Peer) {
        let router = self.router.clone();
        let resp = self.pd_client.get_region_by_id(local_region.get_id());
        let tag = self.peer_tag(&local_region);
        let f = async move {
            match resp.await {
                Ok(Some(pd_region)) => {
                    if util::is_epoch_stale(
                        pd_region.get_region_epoch(),
                        local_region.get_region_epoch(),
                    ) {
                        // The local Region epoch is fresher than Region epoch in PD
                        // This means the Region info in PD is not updated to the latest even
                        // after `max_leader_missing_duration`. Something is wrong in the system.
                        // Just add a log here for this situation.
                        info!(
                            "local region epoch is greater the \
                             region epoch in PD ignore validate peer";
                            "region" => tag,
                            "peer_id" => peer.get_id(),
                            "local_region_epoch" => ?local_region.get_region_epoch(),
                            "pd_region_epoch" => ?pd_region.get_region_epoch()
                        );
                        PD_VALIDATE_PEER_COUNTER_VEC
                            .with_label_values(&["region epoch error"])
                            .inc();
                        return;
                    }

                    if pd_region
                        .get_peers()
                        .iter()
                        .all(|p| p.get_id() != peer.get_id())
                    {
                        // Peer is not a member of this Region anymore. Probably it's removed out.
                        // Send it a raft massage to destroy it since it's obsolete.
                        info!(
                            "peer is not a valid member of region, to be \
                             destroyed soon";
                            "region" => tag,
                            "peer_id" => peer.get_id(),
                            "pd_region" => ?pd_region
                        );
                        PD_VALIDATE_PEER_COUNTER_VEC
                            .with_label_values(&["peer stale"])
                            .inc();
                        send_destroy_peer_message(&router, local_region, peer, pd_region);
                    } else {
                        info!(
                            "peer is still a valid member of region";
                            "region" => tag,
                            "peer_id" => peer.get_id(),
                            "pd_region" => ?pd_region
                        );
                        PD_VALIDATE_PEER_COUNTER_VEC
                            .with_label_values(&["peer valid"])
                            .inc();
                    }
                }
                Ok(None) => {
                    // splitted Region has not yet reported to PD.
                    // TODO: handle merge
                }
                Err(e) => {
                    error!("{} get region failed", tag; "err" => ?e);
                }
            }
        };
        self.remote.spawn(f);
    }

    fn schedule_heartbeat_receiver(&mut self) {
        let router = self.router.clone();
        let store_id = self.store_id;
        let transfer_leader_limiter = self.transfer_leader_limiter.clone();
        let split_validator = self.split_validator.clone();

        let fut = self.pd_client
            .handle_region_heartbeat_response(store_id, Box::new(move |mut resp| {
                let region_id = resp.get_region_id();
                let epoch = resp.take_region_epoch();
                let peer = resp.take_target_peer();
                let tag = PeerTag::new(store_id, RegionIdVer::new(region_id, epoch.version));

                if resp.has_change_split() {
                    if resp.get_change_split().get_auto_split_enabled() {
                        split_validator.enable(region_id);
                    } else {
                        split_validator.disable(region_id);
                    }
                }

                if resp.has_change_peer() {
                    PD_HEARTBEAT_COUNTER_VEC
                        .with_label_values(&["change peer"])
                        .inc();

                    let mut change_peer = resp.take_change_peer();
                    info!(
                        "try to change peer";
                        "region" => tag,
                        "change_type" => ?change_peer.get_change_type(),
                        "peer" => ?change_peer.get_peer()
                    );
                    let req = new_change_peer_request(
                        change_peer.get_change_type(),
                        change_peer.take_peer(),
                    );
                    send_admin_request(&router, region_id, epoch, peer, req, Callback::None);
                } else if resp.has_change_peer_v2() {
                    PD_HEARTBEAT_COUNTER_VEC
                        .with_label_values(&["change peer"])
                        .inc();

                    let mut change_peer_v2 = resp.take_change_peer_v2();
                    info!(
                        "try to change peer";
                        "region" => tag,
                        "changes" => ?change_peer_v2.get_changes(),
                        "kind" => ?ConfChangeKind::confchange_kind(change_peer_v2.get_changes().len()),
                    );
                    let req = new_change_peer_v2_request(change_peer_v2.take_changes().into());
                    send_admin_request(&router, region_id, epoch, peer, req, Callback::None);
                } else if resp.has_transfer_leader() {
                    let mut transfer_leader = resp.take_transfer_leader();
                    if !transfer_leader_limiter.allow(){
                        let rate = transfer_leader_limiter.rate();
                        info!(
                            "reject transfer leader";
                            "region" => tag,
                            "from_peer" => ?peer,
                            "to_peer" => ?transfer_leader.get_peer(),
                            "rate" => rate,
                        );
                        return;
                    }
                    PD_HEARTBEAT_COUNTER_VEC
                        .with_label_values(&["transfer leader"])
                        .inc();

                    info!(
                        "try to transfer leader";
                        "region" => tag,
                        "from_peer" => ?peer,
                        "to_peer" => ?transfer_leader.get_peer()
                    );
                    let req = new_transfer_leader_request(transfer_leader.take_peer());
                    send_admin_request(&router, region_id, epoch, peer, req, Callback::None);
                } else if resp.has_split_region() {
                    PD_HEARTBEAT_COUNTER_VEC
                        .with_label_values(&["split region"])
                        .inc();

                    let mut split_region = resp.take_split_region();
                    info!("try to split"; "region" => tag, "region_epoch" => ?epoch);
                    let msg = if split_region.get_policy() == pdpb::CheckPolicy::Usekey {
                        CasualMessage::SplitRegion {
                            region_epoch: epoch,
                            split_keys: split_region.take_keys().into(),
                            callback: Callback::None,
                            source: SplitSource::Pd("heartbeat.use_key"),
                        }
                    } else {
                        CasualMessage::HalfSplitRegion {
                            region_epoch: epoch,
                            policy: split_region.get_policy(),
                            source: SplitSource::Pd("heartbeat.half_split"),
                        }
                    };
                    router.send(region_id, PeerMsg::CasualMessage(msg));
                } else if resp.has_merge() {
                    PD_HEARTBEAT_COUNTER_VEC.with_label_values(&["merge"]).inc();

                    let merge = resp.take_merge();
                    info!("try to merge"; "region" => tag, "merge" => ?merge);
                    let request = new_merge_request(merge);
                    let req = new_admin_command(region_id, epoch, peer, request);
                    router.send_store(StoreMsg::PrepareMerge {
                        region_id,
                        req,
                        callback: Callback::None,
                    });
                } else {
                    PD_HEARTBEAT_COUNTER_VEC.with_label_values(&["noop"]).inc();
                }
            }));
        let f = async move {
            match fut.await {
                Ok(_) => {
                    info!(
                        "region heartbeat response handler exit";
                        "store_id" => store_id,
                    );
                }
                Err(e) => panic!("unexpected error: {:?}", e),
            }
        };
        self.remote.spawn(f);
        self.is_hb_receiver_scheduled = true;
    }

    fn handle_read_stats(&mut self, mut read_stats: ReadStats) {
        // Read delegates include followers that have yet to report a heartbeat.
        let readers = self.readers.pin();
        let store_stat = &mut self.store_stat;
        let region_peers = &mut self.region_peers;
        read_stats.region_infos.retain(|peer, region_info| {
            store_stat.engine_total_bytes_read += region_info.flow.read_bytes as u64;
            store_stat.engine_total_keys_read += region_info.flow.read_keys as u64;
            store_stat
                .engine_total_query_num
                .add_query_stats(&region_info.query_stats.0);
            let Some(reader) = readers.get(&peer.region_id) else {
                return false;
            };
            if reader.peer_id != peer.peer_id {
                return false;
            }
            let peer_stat = region_peers.entry(peer.region_id).or_default();
            peer_stat.read_bytes += region_info.flow.read_bytes as u64;
            peer_stat.read_keys += region_info.flow.read_keys as u64;
            peer_stat
                .query_stats
                .add_query_stats(&region_info.query_stats.0);
            true
        });
        drop(readers);
        // add_flow records Region totals for every bucket observation.
        for (region_id, region_buckets) in mem::take(&mut read_stats.region_buckets) {
            if read_stats.region_infos.contains_key(&region_id) {
                self.merge_buckets(region_buckets);
            }
        }
        if !read_stats.region_infos.is_empty() {
            self.stats_monitor.maybe_send_read_stats(read_stats);
        }
    }

    fn handle_write_stats(&mut self, write_stats: WriteStats) {
        let readers = self.readers.pin();
        for (peer, region_info) in write_stats.region_infos {
            self.store_stat
                .engine_total_query_num
                .add_query_stats(&region_info.0);
            if readers
                .get(&peer.region_id)
                .is_some_and(|reader| reader.peer_id == peer.peer_id)
            {
                let peer_stat = self.region_peers.entry(peer.region_id).or_default();
                peer_stat.query_stats.add_query_stats(&region_info.0);
            }
        }
    }

    // Notice: CPU records here we collect are all from the outside RPC workloads,
    // CPU consumption from internal TiKV are not included. Also, since the write
    // path CPU consumption is not large but the logging is complex, the current
    // CPU time for the write path only takes into account the lock checking,
    // which is the read load portion of the write path.
    // TODO: more accurate CPU consumption of a specified region.
    fn handle_region_cpu_records(&mut self, mut records: Arc<RawRecords>) {
        let readers = self.readers.pin();
        let store_id = self.store_id;
        let is_live_peer = |tag: &TagInfos| {
            tag.store_id() == store_id
                && readers
                    .get(&tag.region_id())
                    .is_some_and(|reader| reader.peer_id == tag.peer_id())
        };
        let region_cpu = &mut self.region_cpu_records_since_region_heartbeat;
        let store_cpu = &mut self.region_cpu_records_since_store_heartbeat;
        let mut accumulate_if_live = |tag: &TagInfos, record: &RawRecord| {
            if !is_live_peer(tag) {
                return false;
            }
            let region_id = tag.region_id();
            region_cpu
                .entry(region_id)
                .or_default()
                .merge_raw_record(record);
            store_cpu
                .entry(region_id)
                .or_default()
                .merge_raw_record(record);
            true
        };

        if let Some(raw_records) = Arc::get_mut(&mut records) {
            raw_records
                .records
                .retain(|tag, record| accumulate_if_live(tag, record));
        } else {
            // Read delegates can change between passes. Reuse the liveness
            // decisions made for the heartbeat counters when copying records.
            let mut stale_indices = Vec::new();
            for (index, (tag, record)) in records.records.iter().enumerate() {
                if !accumulate_if_live(tag, record) {
                    stale_indices.push(index);
                }
            }
            if !stale_indices.is_empty() {
                let mut filtered = HashMap::with_capacity_and_hasher(
                    records.records.len() - stale_indices.len(),
                    Default::default(),
                );
                let mut stale_indices = stale_indices.into_iter().peekable();
                for (index, (tag, record)) in records.records.iter().enumerate() {
                    if stale_indices.next_if_eq(&index).is_none() {
                        filtered.insert(Arc::clone(tag), *record);
                    }
                }
                records = Arc::new(RawRecords {
                    begin_unix_time_secs: records.begin_unix_time_secs,
                    duration: records.duration,
                    records: filtered,
                });
            }
        }
        // Keep the reporting window even if all its records were filtered.
        self.stats_monitor.maybe_send_cpu_stats(records);
    }

    fn handle_destroy_peer(&mut self, region_id: u64, keyspace_id: Option<u32>) {
        // If the keyspace's anchor region is gone from this store (e.g. after
        // merge or migration), stop the auto-rotate loop here so the new
        // anchor leader elsewhere can take over without double-driving.
        if let Some(region) = self.region_map.get(region_id) {
            if let Some(ks) = ApiV2::get_u32_keyspace_id_by_key(region.get_start_key()) {
                if ks != 0 && ks != NULL_KEYSPACE_ID && Self::is_keyspace_anchor_region(region, ks)
                {
                    self.stop_cmek_auto_rotate_task(ks);
                }
            }
        }

        self.region_map.remove(region_id);
        self.region_buckets.remove(&region_id);
        let removed = remove_peer_stat_from_maps(
            region_id,
            &mut self.region_peers,
            &mut self.region_cpu_records_since_region_heartbeat,
            &mut self.region_cpu_records_since_store_heartbeat,
        );
        if removed {
            let tag = PeerTag::new(self.store_id, RegionIdVer::new(region_id, 0));
            info!("remove peer statistic record in pd"; "region" => tag)
        }
        self.update_region_storage_size_metric(region_id, keyspace_id, None, None, None);
    }

    fn handle_store_infos(
        &mut self,
        cpu_usages: RecordPairVec,
        read_io_rates: RecordPairVec,
        write_io_rates: RecordPairVec,
    ) {
        self.store_stat.store_cpu_usages = cpu_usages;
        self.store_stat.store_read_io_rates = read_io_rates;
        self.store_stat.store_write_io_rates = write_io_rates;
    }

    fn handle_update_max_timestamp(
        &mut self,
        region_id: u64,
        initial_status: u64,
        txn_ext: Arc<TxnExt>,
    ) {
        let pd_client = self.pd_client.clone();
        let concurrency_manager = self.concurrency_manager.clone();
        let tag = PeerTag::new(self.store_id, RegionIdVer::new(region_id, 0));
        let f = async move {
            #[cfg(feature = "failpoints")]
            pause_update_max_ts("pause_update_max_ts_before_get_tso").await;
            let mut success = false;
            while txn_ext.max_ts_sync_status.load(Ordering::SeqCst) == initial_status {
                match pd_client.get_tso().await {
                    Ok(ts) => {
                        #[cfg(feature = "failpoints")]
                        pause_update_max_ts("pause_update_max_ts_after_get_tso").await;
                        if let Err(e) =
                            concurrency_manager.update_max_ts(ts, "pd_runner_update_max_ts")
                        {
                            error!("failed to update max timestamp for region {}: {:?}", tag, e);
                        }
                        // Set the least significant bit to 1 to mark it as synced.
                        success = txn_ext
                            .max_ts_sync_status
                            .compare_exchange(
                                initial_status,
                                initial_status | 1,
                                Ordering::SeqCst,
                                Ordering::SeqCst,
                            )
                            .is_ok();
                        break;
                    }
                    Err(e) => {
                        warn!("failed to update max timestamp for region {}: {:?}", tag, e);
                        let _ = GLOBAL_TIMER_HANDLE
                            .delay(Instant::now() + Duration::from_secs(1))
                            .compat()
                            .await;
                    }
                }
            }
            if success {
                info!("succeed to update max timestamp"; "region" => tag);
            } else {
                info!(
                    "updating max timestamp is stale";
                    "region" => tag,
                    "initial_status" => initial_status,
                );
            }
            fail_point!("update_max_ts_finished");
        };

        #[cfg(feature = "failpoints")]
        let delay = (|| {
            fail_point!("delay_update_max_ts", |_| true);
            false
        })();
        #[cfg(not(feature = "failpoints"))]
        let delay = false;

        if delay {
            info!("[failpoint] delay update max ts for 1s"; "region" => tag);
            let deadline = Instant::now() + Duration::from_secs(1);
            self.remote
                .spawn(GLOBAL_TIMER_HANDLE.delay(deadline).compat().then(|_| f));
        } else {
            self.remote.spawn(f);
        }
    }

    #[allow(deprecated)]
    #[deprecated(note = "Legacy code kept for fallback.")]
    fn handle_update_safe_ts(&mut self) {
        let pd_client = self.pd_client.clone();
        let kv = self.kv.clone();
        let f = async move {
            match pd_client.get_gc_safe_point().await {
                Ok(ts) => {
                    kv.update_managed_safe_ts(ts);
                    raftstore::store::metrics::AUTO_GC_SAFE_POINT_GAUGE.set(ts as i64);
                    info!("update safe ts {}", ts);
                }
                Err(err) => {
                    warn!("failed to update safe ts {:?}", err);
                }
            }
        };
        self.remote.spawn(f);
    }

    fn handle_update_gc_safe_point_with_cluster_gc_states(&mut self) {
        // Avoid multiple concurrent updating process when PD responses slowly.
        if self
            .update_gc_safe_point_in_progress
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return;
        }

        let pd_client = self.pd_client.clone();
        let kv = self.kv.clone();
        let update_gc_safe_point_in_progress_flag = self.update_gc_safe_point_in_progress.clone();
        let fallback_to_legacy_gc_api = self.fallback_to_legacy_gc_api.clone();
        let fallback_to_legacy_gc_api_start_time =
            self.fallback_to_legacy_gc_api_start_time.clone();
        let legacy_gc_api_watch_started = self.legacy_gc_api_watch_started.clone();
        let background_remote = self.background_worker_remote.clone();
        let enable_safe_point_v2 = self.enable_safe_point_v2;
        let last_reported_gc_safe_point_keyspace_labels =
            self.last_reported_gc_safe_point_keyspace_labels.clone();
        let reportable_gc_safe_point_keyspaces = reportable_gc_safe_point_keyspaces(
            &self.keyspace_storage_size_metrics,
            self.skip_storage_size_metrics_threshold,
        );
        let keyspace_count_threshold = self.gc_safe_point_metrics_keyspace_count_threshold;
        let f = async move {
            defer!(update_gc_safe_point_in_progress_flag.store(false, Ordering::SeqCst));
            match pd_client.get_all_keyspaces_gc_states().await {
                Ok(cluster_gc_states) => {
                    update_polled_gc_safe_point_metrics(
                        &cluster_gc_states,
                        &reportable_gc_safe_point_keyspaces,
                        keyspace_count_threshold,
                        &last_reported_gc_safe_point_keyspace_labels,
                    );

                    debug!(
                        "updating gc_safe_point (keyspace, gc_safe_point)";
                        "keyspace_gc_safe_points" => ?cluster_gc_states
                            .keyspace_gc_states
                            .iter()
                            // Do not print null keyspace as it's actually never used in next gen.
                            .filter(|(id, _)| **id != NULL_KEYSPACE_ID)
                            .map(|(k, v)| (*k, v.gc_safe_point))
                            .collect::<Vec<_>>(),
                    );
                    kv.update_cluster_gc_states_cache(cluster_gc_states);
                }
                Err(err)
                    if matches!(err, pd_client::Error::Incompatible)
                        || pd_client::grpc_error_is_unimplemented(&err) =>
                {
                    clear_keyspace_gc_safe_point_metrics(
                        &last_reported_gc_safe_point_keyspace_labels,
                    );
                    kv.set_fallback_to_legacy_gc_api(true);
                    fallback_to_legacy_gc_api_start_time
                        .store(UnixSecs::now().into_inner(), Ordering::Release);
                    let first_fallback = !fallback_to_legacy_gc_api.swap(true, Ordering::AcqRel);
                    if enable_safe_point_v2 {
                        let watch_started =
                            legacy_gc_api_watch_started.swap(true, Ordering::AcqRel);
                        if !watch_started {
                            // Start the watching loop if not started yet. For simplicity, never
                            // stop it until restarting the node.
                            let pd_client = pd_client.clone();
                            background_remote.spawn(async move {
                                pd_client.watch_gc_safepoint_v2().await;
                            });
                        }
                    }
                    warn!(
                        "GetAllKeyspacesGCStates not supported by the current PD server, fallback to legacy GC API path";
                        "err" => ?err,
                        "first_fallback" => first_fallback,
                    );
                }
                Err(err) => {
                    warn!(
                        "failed to update gc_safe_point (null_keyspace)";
                        "err" => ?err
                    );
                }
            }
        };
        self.remote.spawn(f);
    }

    fn handle_update_gc_safe_point(&mut self) {
        if self.gc_states_sync.is_some() {
            update_watched_gc_safe_point_metrics(
                &self.kv,
                &self.keyspace_storage_size_metrics,
                self.skip_storage_size_metrics_threshold,
                self.gc_safe_point_metrics_keyspace_count_threshold,
                &self.last_reported_gc_safe_point_keyspace_labels,
            );
            return;
        }
        if self.fallback_to_legacy_gc_api.load(Ordering::Acquire) {
            let fallback_start_time = self
                .fallback_to_legacy_gc_api_start_time
                .load(Ordering::Acquire);
            let fallback_expired = if fallback_start_time == 0 {
                false
            } else {
                let fallback_started_at =
                    std::time::UNIX_EPOCH + Duration::from_secs(fallback_start_time);
                std::time::SystemTime::now()
                    .duration_since(fallback_started_at)
                    .is_ok_and(|elapsed| elapsed >= Duration::from_secs(600))
            };
            if fallback_expired {
                self.kv.set_fallback_to_legacy_gc_api(false);
                self.fallback_to_legacy_gc_api
                    .store(false, Ordering::Release);
                info!("retry accessing GC states API of PD");
                self.handle_update_gc_safe_point_with_cluster_gc_states();
                return;
            }
            #[allow(deprecated)]
            self.handle_update_safe_ts();
        } else {
            self.handle_update_gc_safe_point_with_cluster_gc_states();
        }
    }

    fn handle_report_region_buckets(&mut self, mut region_buckets: BucketStat) {
        let store_id = self.store_id;
        let region_id = region_buckets.meta.region_id;
        region_buckets.prepare_report();
        self.merge_buckets(region_buckets);
        let report_buckets = self.region_buckets.get_mut(&region_id).unwrap();
        let last_report_ts = if report_buckets.last_report_ts.is_zero() {
            self.start_ts
        } else {
            report_buckets.last_report_ts
        };
        let now = UnixSecs::now();
        let interval_second = now.into_inner() - last_report_ts.into_inner();
        let delta = report_buckets.new_report(now);
        let resp = self
            .pd_client
            .report_region_buckets(&delta, Duration::from_secs(interval_second));
        let f = async move {
            let tag = || {
                PeerTag::new(
                    store_id,
                    RegionIdVer::new(region_id, delta.meta.region_epoch.version),
                )
            };
            if let Err(e) = resp.await {
                debug!(
                    "{} failed to send buckets", tag();
                    "region_id" => region_id,
                    "version" => delta.meta.version,
                    "region_epoch" => ?delta.meta.region_epoch,
                    "err" => ?e
                );
            } else {
                debug!("{} report_region_buckets", tag();
                    "version" => delta.meta.version,
                    "count" => delta.count(),
                );
            }
        };
        self.remote.spawn(f);
    }

    fn merge_buckets(&mut self, mut buckets: BucketStat) {
        let region_id = buckets.meta.region_id;
        self.region_buckets
            .entry(region_id)
            .and_modify(|report_bucket| {
                let current = &mut report_bucket.current_stat;
                if current.meta < buckets.meta {
                    mem::swap(current, &mut buckets);
                }
                merge_bucket_stats(
                    &current.meta.keys,
                    &mut current.stats,
                    &buckets.meta.keys,
                    &buckets.stats,
                );
            })
            .or_insert_with(|| ReportBucket::new(buckets));
    }

    fn handle_role_changed(&mut self, region_id: u64, keyspace_id: Option<u32>, role: StateRole) {
        let peer_stat = self.region_peers.entry(region_id).or_default();
        peer_stat.role = role;
        if role != StateRole::Leader {
            peer_stat.down_peers.clear();
            peer_stat.pending_peers.clear();
            self.update_region_storage_size_metric(region_id, keyspace_id, None, None, None)
        }

        // Drive the per-keyspace CMEK auto-rotate loop via the anchor region
        // leader. Raft election guarantees at most one leader per region at a
        // time, so the loop runs on a single store per keyspace.
        let Some(keyspace_id) = keyspace_id else {
            return;
        };
        if keyspace_id == 0 || keyspace_id == NULL_KEYSPACE_ID {
            return;
        }
        let Some(region) = self.region_map.get(region_id) else {
            return;
        };
        if !Self::is_keyspace_anchor_region(region, keyspace_id) {
            return;
        }
        match role {
            StateRole::Leader => self.ensure_cmek_auto_rotate_task(keyspace_id),
            _ => self.stop_cmek_auto_rotate_task(keyspace_id),
        }
    }

    fn handle_inspect_latency(&mut self, factor: InspectFactor) {
        let slow_score_tick_result = self
            .health_reporter
            .tick(self.store_stat.maybe_busy(), factor);
        if let Some(score) = slow_score_tick_result.updated_score {
            flush_store_inspect_slow_score_metrics(factor, score);
        }
        let id = slow_score_tick_result.tick_id;
        let ttl = slow_score_tick_result.timeout_threshold;
        let scheduler = self.scheduler.clone();

        let inspector = {
            match factor {
                InspectFactor::RaftDisk => {
                    // If the last slow_score already reached abnormal state and was delayed for
                    // reporting by `store-heartbeat` to PD, we should report it here manually as
                    // a FAKE `store-heartbeat`.
                    if slow_score_tick_result.should_force_report_slow_store
                        && self.is_store_heartbeat_delayed()
                    {
                        self.handle_fake_store_heartbeat();
                    }
                    LatencyInspector::new(
                        id,
                        Box::new(move |id, duration| {
                            flush_store_inspect_disk_duration_metrics(factor, duration.clone());
                            if let Err(e) = scheduler.schedule(PdTask::UpdateSlowScore {
                                id,
                                factor,
                                duration,
                            }) {
                                warn!("schedule pd task failed"; "err" => ?e);
                            }
                        }),
                    )
                }
                InspectFactor::KvDisk => LatencyInspector::new(
                    id,
                    Box::new(move |id, duration| {
                        flush_store_inspect_disk_duration_metrics(factor, duration.clone());
                        if let Err(e) = scheduler.schedule(PdTask::UpdateSlowScore {
                            id,
                            factor,
                            duration,
                        }) {
                            warn!("schedule pd task failed"; "err" => ?e);
                        }
                    }),
                ),
                InspectFactor::Network => {
                    let network_durations = self.health_reporter.record_network_duration(id);
                    for (store_id, network_duration) in &network_durations {
                        flush_store_inspect_network_duration_metrics(
                            *store_id,
                            tikv_util::time::duration_to_sec(*network_duration),
                        );
                    }
                    // Inspect on network is periodically triggered by pd worker, it's no need to
                    // trigger a new inspector to rfstore.
                    return;
                }
            }
        };
        // Send the inspector to rfstore to trigger the next-round inspection of latency
        // jitters.
        let msg = StoreMsg::LatencyInspect {
            factor,
            send_time: TiInstant::now(),
            ttl,
            inspector,
        };
        self.router.send_store(msg);
    }
}

fn mixed_batch_split_encryption_intents(
    encryption_keys: &[(u32, Vec<u8>)],
    encryption_cfgs: &[(u32, KeyspaceEncryptionConfig)],
) -> Option<(Vec<u32>, Vec<u32>)> {
    if encryption_keys.is_empty() || encryption_cfgs.is_empty() {
        return None;
    }
    let legacy_keyspaces = encryption_keys
        .iter()
        .map(|(keyspace_id, _)| *keyspace_id)
        .collect::<Vec<_>>();
    let meta_keyspaces = encryption_cfgs
        .iter()
        .map(|(keyspace_id, _)| *keyspace_id)
        .collect::<Vec<_>>();
    Some((legacy_keyspaces, meta_keyspaces))
}

#[cfg(test)]
fn aggregate_keyspace_storage_size_metrics<'a>(
    region_metrics: impl Iterator<Item = &'a RegionStorageSizeMetric>,
) -> HashMap<u32, StorageSizeMetricValues> {
    let mut aggregated_metrics = HashMap::<u32, StorageSizeMetricValues>::default();
    for region_metric in region_metrics {
        aggregated_metrics
            .entry(region_metric.keyspace_id)
            .or_default()
            .accumulate(&region_metric.values);
    }
    aggregated_metrics
}

/// Per-keyspace background loop that drives the CMEK data-key auto-rotation.
///
/// Ownership: spawned only on the keyspace's anchor-region leader; cancelled
/// via `cancel_rx` when leadership moves away. Each iteration reads the
/// keyspace encryption state from PD
/// (`load_keyspace_encryption_status_from_pd`) and acts on
/// `PdKeyspaceEncryptionStatus::cmek_auto_rotate_action`:
///
/// - `Disabled`: the keyspace has not opted in via
///   `encryption_meta_data_rotation_period` (or encryption is off). Nothing is
///   done, not even starting a rollout that another flow left pending.
/// - `GenerateMeta`: calls `handle_gen_meta(RotateDataKey)` — the age check
///   itself is done server-side by `derive_rotate_data_key` with
///   `max_data_key_age`, so the loop can safely tick frequently. A newly
///   generated meta is rolled out right away.
/// - `StartPendingRollout`: asks the owner store to run the pending rollout via
///   `request_start_rollout_job_on_owner`. Owner-failover is handled inside the
///   manager, not here.
/// - `SkipDisabledKeyspace`: disabled keyspaces without a pending rollout wait
///   until they are enabled again before generating new meta.
/// - `SkipTerminalKeyspace`: archived / tombstone keyspaces neither get new
///   meta nor start pending rollouts.
///
/// The loop runs on the single-worker `EncryptionKeyManager` runtime, so the
/// blocking PD reads on these paths run on the blocking pool, here and inside
/// `EncryptionConfChangeManager`.
async fn run_cmek_auto_rotate_loop(
    mgr: EncryptionConfChangeManager,
    keyspace_id: u32,
    local_store_id: u64,
    mut cancel_rx: watch::Receiver<bool>,
) {
    // Jitter the first check so startup / leadership churn does not hit PD for
    // every keyspace in the same tokio tick. When tests shorten the check
    // interval via failpoint, cap this first delay to the same interval.
    let mut delay = cmp::min(
        Duration::from_millis(
            rand::thread_rng()
                .gen_range(0..CMEK_AUTO_ROTATE_FIRST_CHECK_JITTER_MAX.as_millis() as u64),
        ),
        cmek_auto_rotate_check_interval(),
    );
    loop {
        if *cancel_rx.borrow() {
            return;
        }
        if !delay.is_zero() {
            tokio::select! {
                _ = tokio::time::sleep(delay) => {}
                _ = cancel_rx.changed() => return,
            }
        }
        if *cancel_rx.borrow() {
            return;
        }
        let regular_interval = cmek_auto_rotate_check_interval();
        let mut idle_interval = regular_interval;

        // The underlying PD RPC is synchronous/blocking. Offload it to the
        // tokio blocking pool so a slow PD call for one keyspace cannot starve
        // other auto-rotate loops.
        let status_res = {
            let mgr = mgr.clone();
            tokio::task::spawn_blocking(move || {
                mgr.load_keyspace_encryption_status_from_pd(keyspace_id)
            })
            .await
        };
        let status = match status_res {
            Ok(Ok(s)) => s,
            // A region whose start key equals a keyspace prefix can still map
            // to no registered keyspace (e.g. an empty region in the gap
            // between keyspaces).
            Ok(Err(e)) if e.is_keyspace_not_found() => {
                debug!(
                    "[CMEK] auto rotate: anchor region maps to no registered keyspace";
                    "keyspace_id" => keyspace_id,
                );
                delay = regular_interval;
                continue;
            }
            Ok(Err(e)) => {
                warn!(
                    "[CMEK] auto rotate: failed to load keyspace status from PD";
                    "keyspace_id" => keyspace_id,
                    "err" => %e,
                );
                delay = regular_interval;
                continue;
            }
            Err(e) => {
                warn!(
                    "[CMEK] auto rotate: load keyspace status task join failed";
                    "keyspace_id" => keyspace_id,
                    "err" => %e,
                );
                delay = regular_interval;
                continue;
            }
        };
        if *cancel_rx.borrow() {
            return;
        }
        if status.keyspace_name == SYSTEM_KEYSPACE_NAME {
            return;
        }

        let action = status.cmek_auto_rotate_action(cmek_auto_rotate_min_rotation_period());
        let start_rollout = match action {
            CmekAutoRotateAction::Disabled => false,
            CmekAutoRotateAction::SkipDisabledKeyspace
            | CmekAutoRotateAction::SkipTerminalKeyspace => {
                debug!(
                    "[CMEK] auto rotate: skip keyspace due to state";
                    "keyspace_id" => keyspace_id,
                    "keyspace_state" => ?status.keyspace_state,
                );
                false
            }
            CmekAutoRotateAction::StartPendingRollout => true,
            CmekAutoRotateAction::GenerateMeta { rotation_period } => {
                // NB: we do not gate on `current_file_id != 0` here.
                // `handle_gen_meta` backfills from the anchor region's in-memory
                // meta when PD shows 0 (CMEK-born keyspaces), so the auto loop
                // can drive the first rotation too.
                idle_interval = cmp::min(rotation_period, regular_interval);
                let mode = EncryptionMetaGenMode::RotateDataKey {
                    max_data_key_age: Some(rotation_period.as_secs()),
                };
                match mgr
                    .handle_gen_meta(GenMetaRequest { keyspace_id, mode })
                    .await
                {
                    Ok(gen) => {
                        if gen.pd_updated {
                            info!(
                                "[CMEK] auto rotate: generated new encryption meta";
                                "keyspace_id" => keyspace_id,
                                "current_file_id" => gen.pd_after.current_file_id,
                                "next_file_id" => gen.pd_after.next_file_id,
                                "owner_store_id" => gen.owner_store_id.unwrap_or_default(),
                                "local_store_id" => local_store_id,
                            );
                        }
                        gen.pd_updated
                    }
                    Err(e) => {
                        warn!(
                            "[CMEK] auto rotate: handle_gen_meta failed";
                            "keyspace_id" => keyspace_id,
                            "err" => %e,
                        );
                        false
                    }
                }
            }
        };

        if !start_rollout {
            delay = idle_interval;
            continue;
        }

        match mgr.request_start_rollout_job_on_owner(keyspace_id).await {
            Ok(resp) => {
                info!(
                    "[CMEK] auto rotate: requested rollout job start on owner";
                    "keyspace_id" => keyspace_id,
                    "started" => resp.started,
                    "running" => resp.running,
                    "current_file_id" => resp.current_file_id,
                    "next_file_id" => resp.next_file_id,
                    "note" => resp.note.clone().unwrap_or_default(),
                );
            }
            Err(e) => {
                warn!(
                    "[CMEK] auto rotate: failed to request rollout job start on owner";
                    "keyspace_id" => keyspace_id,
                    "err" => %e,
                );
            }
        }
        delay = regular_interval;
    }
}

impl Runnable for PdRunner {
    type Task = PdTask;

    fn run(&mut self, task: PdTask) {
        debug!("executing task"; "task" => %task);

        if !self.is_hb_receiver_scheduled {
            self.schedule_heartbeat_receiver();
        }

        match task {
            PdTask::AskBatchSplit {
                region,
                split_keys,
                peer,
                right_derive,
                callback,
                reason,
            } => {
                let task = if reason == SplitReason::Load {
                    if self
                        .readers
                        .pin()
                        .get(&region.get_id())
                        .is_none_or(|reader| reader.peer_id != peer.get_id())
                    {
                        LOAD_BASE_SPLIT_EVENT.split_failed.inc();
                        callback.invoke_with_response(message_error(
                            "load-based split target peer changed before asking PD",
                        ));
                        return;
                    }
                    "auto_split"
                } else {
                    "batch_split"
                };
                Self::handle_ask_batch_split(
                    self.peer_tag(&region),
                    self.router.clone(),
                    self.scheduler.clone(),
                    self.pd_client.clone(),
                    self.split_validator.clone(),
                    region,
                    split_keys,
                    peer,
                    right_derive,
                    callback,
                    task.to_owned(),
                    reason,
                    self.remote.clone(),
                    self.kv.clone(),
                )
            }

            PdTask::AutoSplit { split_infos } => {
                let pd_client = self.pd_client.clone();
                let router = self.router.clone();
                let readers = self.readers.clone();

                let f = async move {
                    for split_info in split_infos {
                        let peer = split_info.peer();
                        let region_id = peer.region_id;
                        let dispatch_failed = if split_info.is_split_key() {
                            &LOAD_BASE_SPLIT_EVENT.split_failed
                        } else {
                            &LOAD_BASE_SPLIT_EVENT.fallback_dispatch_failed
                        };
                        let region = match pd_client.get_region_by_id(region_id).await {
                            Ok(Some(region)) => region,
                            Ok(None) => {
                                dispatch_failed.inc();
                                warn!(
                                    "region disappeared before auto split dispatch";
                                    "region_id" => region_id,
                                );
                                continue;
                            }
                            Err(e) => {
                                dispatch_failed.inc();
                                warn!(
                                    "failed to load region before auto split dispatch";
                                    "region_id" => region_id,
                                    "err" => ?e,
                                );
                                continue;
                            }
                        };
                        if readers
                            .pin()
                            .get(&region_id)
                            .is_none_or(|reader| reader.peer_id != peer.peer_id)
                        {
                            dispatch_failed.inc();
                            continue;
                        }
                        let region_epoch = region.get_region_epoch().clone();
                        let dispatched = match split_info {
                            SplitInfo::SplitKey { split_key, .. } => router.ask_load_split(
                                region_id,
                                peer.peer_id,
                                region_epoch,
                                split_key,
                            ),
                            SplitInfo::KeyRange { key_range, .. } => router.try_send(
                                region_id,
                                PeerMsg::CasualMessage(CasualMessage::HalfSplitKeyRange {
                                    peer_id: peer.peer_id,
                                    region_epoch,
                                    key_range,
                                }),
                            ),
                        };
                        if !dispatched {
                            dispatch_failed.inc();
                        }
                    }
                };

                self.remote.spawn(f);
            }

            PdTask::Heartbeat(hb_task) => {
                tikv_util::set_current_region(hb_task.region.id);
                let (
                    read_bytes_delta,
                    read_keys_delta,
                    written_bytes_delta,
                    written_keys_delta,
                    last_report_ts,
                    query_stats,
                    cpu_usage,
                    cpu_stats,
                ) = {
                    let region_id = hb_task.region.get_id();
                    let peer_stat = self.region_peers.entry(region_id).or_default();
                    // Initialize written keys/bytes last report fields on first heartbeat.
                    // This avoids reporting huge deltas on the first report.
                    if !peer_stat.has_first_region_heartbeat_reported {
                        peer_stat.has_first_region_heartbeat_reported = true;
                        peer_stat.last_region_report_written_bytes = hb_task.written_bytes;
                        peer_stat.last_region_report_written_keys = hb_task.written_keys;
                    }
                    peer_stat.approximate_size = hb_task.approximate_size;
                    peer_stat.approximate_keys = hb_task.approximate_keys;
                    peer_stat.approximate_kv_size = hb_task.approximate_kv_size;
                    peer_stat.approximate_ia_kv_size = hb_task.approximate_ia_kv_size;
                    peer_stat.approximate_columnar_size = hb_task.approximate_columnar_size;
                    peer_stat.approximate_columnar_kv_size = hb_task.approximate_columnar_kv_size;

                    let read_bytes_delta =
                        peer_stat.read_bytes - peer_stat.last_region_report_read_bytes;
                    let read_keys_delta =
                        peer_stat.read_keys - peer_stat.last_region_report_read_keys;
                    let written_bytes_delta =
                        hb_task.written_bytes - peer_stat.last_region_report_written_bytes;
                    let written_keys_delta =
                        hb_task.written_keys - peer_stat.last_region_report_written_keys;
                    let query_stats = peer_stat
                        .query_stats
                        .sub_query_stats(&peer_stat.last_region_report_query_stats);
                    let mut last_report_ts = peer_stat.last_region_report_ts;
                    peer_stat.last_region_report_written_bytes = hb_task.written_bytes;
                    peer_stat.last_region_report_written_keys = hb_task.written_keys;
                    peer_stat.last_region_report_read_bytes = peer_stat.read_bytes;
                    peer_stat.last_region_report_read_keys = peer_stat.read_keys;
                    peer_stat.last_region_report_query_stats = peer_stat.query_stats.clone();
                    let unix_secs_now = UnixSecs::now();
                    peer_stat.last_region_report_ts = unix_secs_now;

                    peer_stat.down_peers = hb_task.down_peers.clone();
                    peer_stat.pending_peers = hb_task.pending_peers.clone();

                    if last_report_ts.is_zero() {
                        last_report_ts = self.start_ts;
                    }
                    let (cpu_usage, cpu_stats) = {
                        let cpu_record = self
                            .region_cpu_records_since_region_heartbeat
                            .remove(&region_id)
                            .unwrap_or_default();
                        let interval_seconds = unix_secs_now
                            .into_inner()
                            .saturating_sub(last_report_ts.into_inner());
                        if interval_seconds > 0 {
                            let total = cpu_usage_from_millis(
                                cpu_record.cpu_time_ms as u64,
                                interval_seconds,
                            );
                            let cpu_usage =
                                calculate_region_cpu_usage(cpu_record, interval_seconds);
                            let mut cpu_stats = pdpb::CpuStats::default();
                            cpu_stats.set_unified_read(cpu_usage.unified_read_cpu_usage);
                            cpu_stats.set_scheduler(cpu_usage.scheduler_cpu_usage);
                            (total, cpu_stats)
                        } else {
                            (0, pdpb::CpuStats::default())
                        }
                    };
                    (
                        read_bytes_delta,
                        read_keys_delta,
                        written_bytes_delta,
                        written_keys_delta,
                        last_report_ts,
                        query_stats.0,
                        cpu_usage,
                        cpu_stats,
                    )
                };
                let skip_storage_size_metric =
                    if hb_task.approximate_kv_size < self.skip_storage_size_metrics_threshold {
                        let raw_start = decode_bytes(&mut hb_task.region.get_start_key(), false)
                            .unwrap_or_default();
                        let raw_end = decode_bytes(&mut hb_task.region.get_end_key(), false)
                            .unwrap_or_default();
                        is_one_or_multi_whole_keyspace_range(&raw_start, &raw_end)
                    } else {
                        false
                    };
                let bucket_meta = hb_task
                    .bucket_stat
                    .as_ref()
                    .map(|stat| -> metapb::BucketMeta { stat.meta.as_ref().into() });
                self.handle_heartbeat(
                    hb_task.term,
                    hb_task.region,
                    hb_task.peer,
                    RegionStat {
                        down_peers: hb_task.down_peers,
                        pending_peers: hb_task.pending_peers,
                        written_bytes: written_bytes_delta,
                        written_keys: written_keys_delta,
                        read_bytes: read_bytes_delta,
                        read_keys: read_keys_delta,
                        query_stats,
                        approximate_size: hb_task.approximate_size,
                        approximate_keys: hb_task.approximate_keys,
                        approximate_kv_size: hb_task.approximate_kv_size,
                        approximate_ia_kv_size: hb_task.approximate_ia_kv_size,
                        approximate_columnar_size: hb_task.approximate_columnar_size,
                        approximate_columnar_kv_size: hb_task.approximate_columnar_kv_size,
                        last_report_ts,
                        cpu_usage,
                        cpu_stats,
                    },
                    hb_task.replication_status,
                    skip_storage_size_metric,
                    bucket_meta,
                );
                if let Some(bucket_stat) = hb_task.bucket_stat {
                    self.handle_report_region_buckets(bucket_stat);
                }
            }
            PdTask::StoreHeartbeat {
                stats,
                store_info,
                send_detailed_report,
            } => self.handle_store_heartbeat(stats, Some(store_info), send_detailed_report),
            PdTask::ReportBatchSplit { regions } => self.handle_report_batch_split(regions),
            PdTask::ValidatePeer { region, peer } => self.handle_validate_peer(region, peer),
            PdTask::ReadStats { read_stats } => self.handle_read_stats(read_stats),
            PdTask::WriteStats { write_stats } => self.handle_write_stats(write_stats),
            PdTask::DestroyPeer {
                region_id,
                keyspace_id,
            } => self.handle_destroy_peer(region_id, keyspace_id),
            PdTask::UpdateMaxTimestamp {
                region_id,
                initial_status,
                txn_ext,
            } => self.handle_update_max_timestamp(region_id, initial_status, txn_ext),
            PdTask::UpdateGcSafePoint => self.handle_update_gc_safe_point(),
            PdTask::RoleChanged {
                region_id,
                keyspace_id,
                role,
            } => {
                self.handle_role_changed(region_id, keyspace_id, role);
            }
            PdTask::UpdateRaftCpuUtil => {
                self.raft_cpu_collector.update();
            }
            PdTask::RegionCpuRecords(records) => self.handle_region_cpu_records(records),
            PdTask::StoreInfos {
                cpu_usages,
                read_io_rates,
                write_io_rates,
            } => self.handle_store_infos(cpu_usages, read_io_rates, write_io_rates),
            PdTask::InspectLatency { factor } => {
                self.handle_inspect_latency(factor);
            }
            PdTask::UpdateSlowScore {
                id,
                factor,
                duration,
            } => {
                self.health_reporter.record_disk_duration(
                    id,
                    factor,
                    duration,
                    !self.store_stat.maybe_busy(),
                );
            }
        };
    }

    fn shutdown(&mut self) {
        self.gc_states_sync.take();
        self.stats_monitor.stop();
    }
}

fn collect_engine_size(store_info: Option<&StoreInfo>) -> Option<(u64, u64, u64)> {
    debug_assert!(store_info.is_some());
    Some((
        disk::get_disk_capacity(),
        disk::get_disk_used_size(),
        disk::get_disk_available_size(),
    ))
}

fn new_change_peer_request(change_type: ConfChangeType, peer: metapb::Peer) -> AdminRequest {
    let mut req = AdminRequest::default();
    req.set_cmd_type(AdminCmdType::ChangePeer);
    req.mut_change_peer().set_change_type(change_type);
    req.mut_change_peer().set_peer(peer);
    req
}

fn new_change_peer_v2_request(changes: Vec<pdpb::ChangePeer>) -> AdminRequest {
    let mut req = AdminRequest::default();
    req.set_cmd_type(AdminCmdType::ChangePeerV2);
    let change_peer_reqs = changes
        .into_iter()
        .map(|mut c| {
            let mut cp = ChangePeerRequest::default();
            cp.set_change_type(c.get_change_type());
            cp.set_peer(c.take_peer());
            cp
        })
        .collect();
    let mut cp = ChangePeerV2Request::default();
    cp.set_changes(change_peer_reqs);
    req.set_change_peer_v2(cp);
    req
}

fn new_batch_split_region_request(
    split_keys: Vec<Vec<u8>>,
    ids: Vec<pdpb::SplitId>,
    right_derive: bool,
) -> AdminRequest {
    let mut req = AdminRequest::default();
    req.set_cmd_type(AdminCmdType::BatchSplit);
    req.mut_splits().set_right_derive(right_derive);
    let mut requests = Vec::with_capacity(ids.len());
    for (mut id, key) in ids.into_iter().zip(split_keys) {
        let mut split = SplitRequest::default();
        split.set_split_key(key);
        split.set_new_region_id(id.get_new_region_id());
        split.set_new_peer_ids(id.take_new_peer_ids());
        requests.push(split);
    }
    req.mut_splits().set_requests(requests.into());
    req
}

fn reject_process_mode_mismatch(
    keyspace_id: u32,
    intended_mode: EncryptionMethod,
    current_encryption_mode: EncryptionMethod,
) -> Result<(), String> {
    match (intended_mode, current_encryption_mode) {
        (EncryptionMethod::Legacy, EncryptionMethod::Metadata) => Err(format!(
            "keyspace {} split intends legacy encryption but the process already uses metadata mode",
            keyspace_id
        )),
        (EncryptionMethod::Metadata, EncryptionMethod::Legacy) => Err(format!(
            "keyspace {} split intends metadata encryption but the process already uses legacy mode",
            keyspace_id
        )),
        // Both are covered above but keep it future-proof.
        _ => Err(format!(
            "keyspace {} split intends {:?} encryption but the process already uses {:?} mode",
            keyspace_id, intended_mode, current_encryption_mode
        )),
    }
}

// Best-effort split-time gate for enabling encryption on a new keyspace. The
// process signal is inferred from loaded shard properties or from
// a real-vendor global master key at startup. Testexport builds may opt out of
// the process-wide mixed-mode rejection per config via `bypass_mode_check` so
// one run can exercise both legacy and metadata keyspaces in the same process
// without relaxing the gate globally.
fn resolve_encryption_method(
    keyspace_id: u32,
    cfg: &KeyspaceEncryptionConfig,
    current_encryption_mode: Option<EncryptionMethod>,
    master_key: &MasterKey,
) -> Result<Option<EncryptionMethod>, String> {
    let intended_mode = cfg.intended_encryption_method().map_err(|err| {
        format!(
            "invalid keyspace {} encryption config: {}",
            keyspace_id, err
        )
    })?;

    match intended_mode {
        Some(EncryptionMethod::Legacy) if !master_key.is_valid() => Err(format!(
            "keyspace {} split intends legacy encryption but the global master key is invalid",
            keyspace_id
        )),
        Some(EncryptionMethod::Metadata) if master_key.uses_real_kms_vendor() => Err(format!(
            "keyspace {} split intends metadata encryption but the cluster uses a real KMS-backed global master key",
            keyspace_id
        )),
        _ => {
            if let (Some(intended), Some(current)) = (intended_mode, current_encryption_mode) {
                #[cfg(feature = "testexport")]
                let bypass_mode_check = cfg.bypass_mode_check;
                #[cfg(not(feature = "testexport"))]
                let bypass_mode_check = false;

                if intended != current && !bypass_mode_check {
                    reject_process_mode_mismatch(keyspace_id, intended, current)?;
                }
            }
            Ok(intended_mode)
        }
    }
}

fn new_transfer_leader_request(peer: metapb::Peer) -> AdminRequest {
    let mut req = AdminRequest::default();
    req.set_cmd_type(AdminCmdType::TransferLeader);
    req.mut_transfer_leader().set_peer(peer);
    req
}

fn new_merge_request(merge: pdpb::Merge) -> AdminRequest {
    let mut req = AdminRequest::default();
    req.set_cmd_type(AdminCmdType::PrepareMerge);
    req.mut_prepare_merge()
        .set_target(merge.get_target().to_owned());
    req
}

fn new_admin_command(
    region_id: u64,
    epoch: metapb::RegionEpoch,
    peer: metapb::Peer,
    request: AdminRequest,
) -> RaftCmdRequest {
    let mut req = RaftCmdRequest::default();
    req.mut_header().set_region_id(region_id);
    req.mut_header().set_region_epoch(epoch);
    req.mut_header().set_peer(peer);
    req.set_admin_request(request);
    req
}

fn send_admin_request(
    router: &RaftRouter,
    region_id: u64,
    epoch: metapb::RegionEpoch,
    peer: metapb::Peer,
    request: AdminRequest,
    callback: Callback,
) -> bool {
    let req = new_admin_command(region_id, epoch, peer, request);
    router.send_command_checked(req, TraceContext::default(), callback)
}

/// Sends a raft message to destroy the specified stale Peer
fn send_destroy_peer_message(
    router: &RaftRouter,
    local_region: metapb::Region,
    peer: metapb::Peer,
    pd_region: metapb::Region,
) {
    let mut message = RaftMessage::default();
    message.set_region_id(local_region.get_id());
    message.set_from_peer(peer.clone());
    message.set_to_peer(peer);
    message.set_region_epoch(pd_region.get_region_epoch().clone());
    message.set_is_tombstone(true);
    router.send_raft_msg(message);
}

fn collect_report_read_peer_stats(
    capacity: usize,
    mut report_read_stats: HashMap<u64, pdpb::PeerStat>,
    mut stats: pdpb::StoreStats,
) -> pdpb::StoreStats {
    if report_read_stats.len() < capacity * HOTSPOT_REPORT_METRICS {
        for (_, read_stat) in report_read_stats {
            stats.peer_stats.push(read_stat);
        }
        return stats;
    }
    let mut keys_topn_report = TopN::new(capacity);
    let mut bytes_topn_report = TopN::new(capacity);
    let mut stats_topn_report = TopN::new(capacity);
    let mut cpu_topn_report = TopN::new(capacity);
    let mut scheduler_cpu_topn_report = TopN::new(capacity);
    for read_stat in report_read_stats.values() {
        let mut cmp_stat = PeerCmpReadStat::default();
        cmp_stat.region_id = read_stat.region_id;
        let mut key_cmp_stat = cmp_stat.clone();
        key_cmp_stat.report_stat = read_stat.read_keys;
        keys_topn_report.push(key_cmp_stat);
        let mut byte_cmp_stat = cmp_stat.clone();
        byte_cmp_stat.report_stat = read_stat.read_bytes;
        bytes_topn_report.push(byte_cmp_stat);
        let mut query_cmp_stat = cmp_stat.clone();
        query_cmp_stat.report_stat = get_read_query_num(read_stat.get_query_stats());
        stats_topn_report.push(query_cmp_stat);
        let mut cpu_cmp_stat = cmp_stat.clone();
        cpu_cmp_stat.report_stat = read_stat.get_cpu_stats().get_unified_read();
        cpu_topn_report.push(cpu_cmp_stat);
        cmp_stat.report_stat = read_stat.get_cpu_stats().get_scheduler();
        scheduler_cpu_topn_report.push(cmp_stat);
    }

    for x in keys_topn_report {
        if let Some(report_stat) = report_read_stats.remove(&x.region_id) {
            stats.peer_stats.push(report_stat);
        }
    }

    for x in bytes_topn_report {
        if let Some(report_stat) = report_read_stats.remove(&x.region_id) {
            stats.peer_stats.push(report_stat);
        }
    }

    for x in stats_topn_report {
        if let Some(report_stat) = report_read_stats.remove(&x.region_id) {
            stats.peer_stats.push(report_stat);
        }
    }

    for x in cpu_topn_report {
        if let Some(report_stat) = report_read_stats.remove(&x.region_id) {
            stats.peer_stats.push(report_stat);
        }
    }

    for x in scheduler_cpu_topn_report {
        if let Some(report_stat) = report_read_stats.remove(&x.region_id) {
            stats.peer_stats.push(report_stat);
        }
    }
    stats
}

fn get_read_query_num(stat: &pdpb::QueryStats) -> u64 {
    stat.get_get() + stat.get_coprocessor() + stat.get_scan()
}

fn remove_peer_stat_from_maps(
    region_id: u64,
    region_peers: &mut HashMap<u64, PeerStat>,
    region_cpu_records_since_region_heartbeat: &mut HashMap<u64, RegionCpuRecord>,
    region_cpu_records_since_store_heartbeat: &mut HashMap<u64, RegionCpuRecord>,
) -> bool {
    let removed = region_peers.remove(&region_id).is_some();
    region_cpu_records_since_region_heartbeat.remove(&region_id);
    region_cpu_records_since_store_heartbeat.remove(&region_id);
    removed
}

pub async fn prepare_and_persist_encryption_metas(
    pd: &Arc<dyn PdClient>,
    dfs: Arc<dyn kvengine::dfs::Dfs>,
    encryption_cfgs: &[(u32, KeyspaceEncryptionConfig)],
) -> anyhow::Result<Vec<EncryptionMeta>> {
    if encryption_cfgs.is_empty() {
        return Ok(Vec::new());
    }
    info!(
        "generating and persisting CMEK encryption metas, encryption_cfgs={:?}",
        encryption_cfgs
    );
    let count = encryption_cfgs.len();
    // Get one TSO for each encryption meta file, which will be used as its file ID.
    let tso = pd
        .batch_get_tso(count as u32)
        .await
        .context("failed to get tso for encryption keys")?;
    let first_file_id = tso.into_inner() - count as u64 + 1;
    let rt = dfs.get_runtime();

    let mut encryption_metas = Vec::with_capacity(count);
    // Callers only pass keyspaces that already resolved to metadata mode.
    for (idx, (keyspace_id, cfg)) in encryption_cfgs.iter().enumerate() {
        let file_id = first_file_id + idx as u64;
        let encryption_meta = build_encryption_meta(*keyspace_id, file_id, cfg, rt).await?;
        encryption_metas.push(encryption_meta);
    }

    for encryption_meta in &encryption_metas {
        let mut opts = kvengine::dfs::Options::default();
        opts.file_type = kvengine::dfs::FileType::EncryptionDict;
        let file_id = encryption_meta
            .current
            .as_ref()
            .context("encryption meta missing current epoch")?
            .get_file_id();
        let content = encryption_meta
            .write_to_bytes()
            .context("failed to serialize encryption meta")?;
        let dfs_clone = dfs.clone();
        rt.spawn(async move { dfs_clone.create(file_id, content.into(), opts).await })
            .await
            .context("tokio join error when writing to S3")?
            .with_context(|| format!("failed to create file in S3, file_id={}", file_id))?;
        info!(
            "persisted CMEK encryption meta file in S3";
            "file_id" => file_id,
            "keyspace_id" => encryption_meta.keyspace_id,
        );
    }

    Ok(encryption_metas)
}

pub async fn build_encryption_meta(
    keyspace_id: u32,
    file_id: u64,
    cfg: &KeyspaceEncryptionConfig,
    rt: &tokio::runtime::Runtime,
) -> anyhow::Result<EncryptionMeta> {
    let master_key_config = MasterKeyConfig {
        key_id: cfg.cmek_id.clone().unwrap_or_default(),
        vendor: cfg.vendor.clone().unwrap_or_default(),
        endpoint: cfg.endpoint.clone().unwrap_or_default(),
        region: cfg.region.clone().unwrap_or_default(),
        cipher_text: "".into(),
        encryption_context: cfg.encryption_context.clone(),
    };
    let config_for_spawn = master_key_config.clone();
    let (master_key, encrypted_master_key) = rt
        .spawn(async move { config_for_spawn.generate_new_master_key().await })
        .await
        .context("tokio join error during master key generation")?
        .with_context(|| format!("failed to generate master key, keyspace_id={}", keyspace_id))?;
    info!(
        "generated CMEK master key for keyspace";
        "keyspace_id" => keyspace_id,
    );

    let data_key_id = cloud_encryption::generate_data_key_id();
    let data_key = master_key
        .generate_encryption_key_v2()
        .with_key_id(data_key_id)
        .with_context(|| format!("failed to attach data key id for keyspace {}", keyspace_id))?;
    let encrypted_data_key = data_key.export();

    let mut encryption_meta = EncryptionMeta::default();
    encryption_meta.keyspace_id = keyspace_id;
    // Current encryption epoch
    encryption_meta.mut_current().set_file_id(file_id);
    encryption_meta.mut_current().set_data_key_id(data_key_id);
    encryption_meta
        .mut_current()
        .set_created_at(UnixSecs::now().into_inner());
    // Master key
    let mut master_key_pb = kvenginepb::MasterKey::default();
    master_key_pb.set_cmek_id(master_key_config.key_id.clone());
    master_key_pb.set_vendor(master_key_config.vendor.clone());
    master_key_pb.set_region(master_key_config.region.clone());
    master_key_pb.set_endpoint(master_key_config.endpoint.clone());
    master_key_pb.set_ciphertext(encrypted_master_key.to_vec());
    set_master_key_encryption_context(&mut master_key_pb, &master_key_config.encryption_context);
    encryption_meta.set_master_key(master_key_pb);
    // Data key map.
    let mut data_key_pb = kvenginepb::DataKey::new();
    data_key_pb.set_ciphertext(encrypted_data_key);
    encryption_meta
        .mut_data_keys()
        .insert(data_key_id, data_key_pb);

    Ok(encryption_meta)
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering as AtomicOrdering},
        mpsc,
    };

    use cloud_encryption::{KmsVendor, master_key_encryption_context};
    use futures::executor::block_on;
    use kvengine::dfs::Dfs;
    use online_config::{ConfigChange, ConfigManager, ConfigValue};
    use pd_client::{Config as PdClientConfig, PdClient, keyspace::init_keyspace_manager};
    use protobuf::Message;
    use raftstore::store::RegionPeerId;
    use security::SecurityConfig;
    use test_pd_client::PdWrapper;
    use tikv_util::config::VersionTrack;

    use super::*;
    use crate::store::tests::GC_SAFE_POINT_METRICS_TEST_LOCK;

    #[derive(Clone, Default)]
    struct TestStatsReporter {
        auto_split_calls: Arc<AtomicUsize>,
        candidate_count: Arc<AtomicUsize>,
    }

    impl Collector for TestStatsReporter {
        fn collect(&self, _records: Arc<RawRecords>) {}
    }

    impl StoreStatsReporter for TestStatsReporter {
        fn report_store_infos(
            &self,
            _cpu_usages: RecordPairVec,
            _read_io_rates: RecordPairVec,
            _write_io_rates: RecordPairVec,
        ) {
        }

        fn auto_split(&self, split_infos: Vec<SplitInfo>) {
            self.auto_split_calls.fetch_add(1, AtomicOrdering::SeqCst);
            self.candidate_count
                .fetch_add(split_infos.len(), AtomicOrdering::SeqCst);
        }

        fn update_latency_stats(&self, _timer_tick: u64, _factor: InspectFactor) {}
    }

    fn enabled_split_config() -> raftstore::store::SplitConfig {
        raftstore::store::SplitConfig {
            enable_load_based_split: true,
            detect_times: 1,
            qps_threshold: 0,
            byte_threshold: 1,
            sample_num: 2,
            sample_threshold: 0,
            ..Default::default()
        }
    }

    fn hot_read_stats(peer: RegionPeerId) -> ReadStats {
        let mut read_stats = ReadStats::with_sample_num(2);
        for (start, end) in [(b"a" as &[u8], b"b" as &[u8]), (b"b", b"c")] {
            read_stats.add_query_num(
                peer,
                util::build_key_range(start, end, false),
                pdpb::QueryKind::Get,
            );
        }
        read_stats
            .region_infos
            .get_mut(&peer)
            .unwrap()
            .flow
            .read_bytes = 100;
        read_stats
    }

    #[test]
    fn test_load_base_split_reset_drains_queues_before_flush() {
        let mut manager = raftstore::store::SplitConfigManager(Arc::new(VersionTrack::new(
            enabled_split_config(),
        )));
        let mut controller = AutoSplitController::new(manager.clone(), 0, 0, None);
        let mut context = AutoSplitControllerContext::new(8);
        let (read_sender, read_receiver) = mpsc::sync_channel(8);
        let (cpu_sender, cpu_receiver) = mpsc::sync_channel(8);
        read_sender
            .send(hot_read_stats(RegionPeerId::new(1, 1)))
            .unwrap();
        cpu_sender.send(Arc::new(RawRecords::default())).unwrap();

        let mut change = ConfigChange::new();
        change.insert(String::from("byte_threshold"), ConfigValue::Usize(2));
        manager.dispatch(change).unwrap();

        let reporter = TestStatsReporter::default();
        StatsMonitor::load_base_split(
            &mut controller,
            &mut context,
            &read_receiver,
            &cpu_receiver,
            &mut ThreadInfoStatistics::default(),
            &reporter,
            &SplitValidator::new(),
        );

        assert_eq!(reporter.auto_split_calls.load(AtomicOrdering::SeqCst), 0);
        assert_eq!(reporter.candidate_count.load(AtomicOrdering::SeqCst), 0);
        assert!(matches!(
            read_receiver.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));
        assert!(matches!(
            cpu_receiver.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));

        // A normal tick reaches the reporter, proving the reset tick returned
        // before flush rather than the mock swallowing every call.
        StatsMonitor::load_base_split(
            &mut controller,
            &mut context,
            &read_receiver,
            &cpu_receiver,
            &mut ThreadInfoStatistics::default(),
            &reporter,
            &SplitValidator::new(),
        );
        assert_eq!(reporter.auto_split_calls.load(AtomicOrdering::SeqCst), 1);
        assert_eq!(reporter.candidate_count.load(AtomicOrdering::SeqCst), 0);
    }

    #[test]
    fn test_load_base_split_callback_records_one_terminal_outcome() {
        let _metric_guard = crate::store::LOAD_SPLIT_METRIC_TEST_MUTEX
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let callback_calls = Arc::new(AtomicUsize::new(0));
        let success_before = LOAD_BASE_SPLIT_EVENT.split_success.get();
        let failed_before = LOAD_BASE_SPLIT_EVENT.split_failed.get();

        let calls = callback_calls.clone();
        PdRunner::load_base_split_callback(Callback::write(Box::new(move |_| {
            calls.fetch_add(1, AtomicOrdering::SeqCst);
        })))
        .invoke_with_response(kvproto::raft_cmdpb::RaftCmdResponse::default());
        assert_eq!(
            LOAD_BASE_SPLIT_EVENT.split_success.get(),
            success_before + 1
        );
        assert_eq!(LOAD_BASE_SPLIT_EVENT.split_failed.get(), failed_before);
        assert_eq!(callback_calls.load(AtomicOrdering::SeqCst), 1);

        let calls = callback_calls.clone();
        let mut error_response = kvproto::raft_cmdpb::RaftCmdResponse::default();
        let mut error = kvproto::errorpb::Error::default();
        error.set_message("load split failed".to_owned());
        error_response.mut_header().set_error(error);
        PdRunner::load_base_split_callback(Callback::write(Box::new(move |_| {
            calls.fetch_add(1, AtomicOrdering::SeqCst);
        })))
        .invoke_with_response(error_response);
        assert_eq!(
            LOAD_BASE_SPLIT_EVENT.split_success.get(),
            success_before + 1
        );
        assert_eq!(LOAD_BASE_SPLIT_EVENT.split_failed.get(), failed_before + 1);
        assert_eq!(callback_calls.load(AtomicOrdering::SeqCst), 2);
    }

    #[test]
    fn test_import_mode_rejects_load_split_after_pd_response() {
        use futures::channel::oneshot;
        use pd_client::PdFuture;
        use security::GetSecurityManager;
        use tikv_util::{
            codec::bytes::encode_bytes,
            thread_group::{GroupProperties, mark_shutdown, set_properties},
            worker::dummy_scheduler,
        };

        use crate::store::{
            PeerMsgHandler, initial_region,
            tests::{new_test_peer_fsm, new_test_raft_ctx, test_pd_worker::with_test_pd_runner},
        };

        struct SplitPdClient {
            started: mpsc::SyncSender<SplitReason>,
            response: Mutex<Option<oneshot::Receiver<pdpb::AskBatchSplitResponse>>>,
        }

        impl GetSecurityManager for SplitPdClient {}

        #[async_trait::async_trait]
        impl PdClient for SplitPdClient {
            fn ask_batch_split(
                &self,
                _: Region,
                _: usize,
                reason: SplitReason,
            ) -> PdFuture<pdpb::AskBatchSplitResponse> {
                let response = self.response.lock().unwrap().take().unwrap();
                let started = self.started.clone();
                Box::pin(async move {
                    started.send(reason).unwrap();
                    Ok(response.await.unwrap())
                })
            }

            fn handle_region_heartbeat_response(
                &self,
                _: u64,
                _: Box<dyn Fn(pdpb::RegionHeartbeatResponse) + Send + 'static>,
            ) -> PdFuture<()> {
                Box::pin(async { Ok(()) })
            }
        }

        let _metric_guard = crate::store::LOAD_SPLIT_METRIC_TEST_MUTEX
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let timeout = Duration::from_secs(3);
        set_properties(Some(GroupProperties::default()));
        with_test_pd_runner(|runner, engines| {
            let (started, started_rx) = mpsc::sync_channel(1);
            let (reply, response) = oneshot::channel();
            runner.pd_client = Arc::new(SplitPdClient {
                started,
                response: Mutex::new(Some(response)),
            });
            let (peer_tx, peer_rx) = crate::raft_router_peer_channel(0);
            let (store_tx, _store_rx) = tikv_util::mpsc::unbounded();
            runner.router = RaftRouter::new(peer_tx, store_tx);

            let (scheduler, mut tasks) = dummy_scheduler();
            let mut ctx = new_test_raft_ctx(engines.clone(), Some(scheduler));
            let region = initial_region(1, 1, 1);
            let mut fsm = new_test_peer_fsm(engines.clone(), &region).unwrap();
            runner
                .readers
                .pin()
                .insert(1, ReadDelegate::from_peer(&fsm.peer));
            fsm.peer.raft_group.raft.state = StateRole::Leader;
            let last_index = fsm.peer.raft_group.raft.raft_log.last_index();
            let (callback_tx, callback_rx) = mpsc::channel();
            let request = PeerMsg::CasualMessage(CasualMessage::SplitRegion {
                region_epoch: region.get_region_epoch().clone(),
                split_keys: vec![encode_bytes(b"k1")],
                callback: Callback::write(Box::new(move |resp| callback_tx.send(resp).unwrap())),
                source: SplitSource::Load { peer_id: 1 },
            });

            PeerMsgHandler::new(&mut fsm, &mut ctx).handle_msgs(&mut vec![Box::new(request)]);
            runner.run(tasks.recv_timeout(timeout).unwrap().unwrap());
            assert_eq!(started_rx.recv_timeout(timeout).unwrap(), SplitReason::Load);

            // Switch mode while the PD future is still waiting for its reply.
            ctx.global.importer.enter_import_mode().unwrap();
            let mut new_ids = pdpb::SplitId::default();
            new_ids.set_new_region_id(11);
            new_ids.set_new_peer_ids(vec![12]);
            let mut response = pdpb::AskBatchSplitResponse::default();
            response.mut_ids().push(new_ids);
            reply.send(response).unwrap();

            let (region_id, command) = peer_rx.recv_timeout(timeout).unwrap();
            assert_eq!(region_id, region.get_id());
            let failures = LOAD_BASE_SPLIT_EVENT.split_failed.get();
            PeerMsgHandler::new(&mut fsm, &mut ctx).handle_msgs(&mut vec![command]);

            let response = callback_rx.recv_timeout(timeout).unwrap();
            assert!(
                response
                    .response
                    .get_header()
                    .get_error()
                    .get_message()
                    .contains("import mode"),
                "{:?}",
                response.response
            );
            assert_eq!(fsm.peer.raft_group.raft.raft_log.last_index(), last_index);
            assert_eq!(LOAD_BASE_SPLIT_EVENT.split_failed.get(), failures + 1);
        });
        mark_shutdown();
    }

    #[test]
    fn test_auto_split_schedule_failure_records_candidate_stage() {
        let _metric_guard = crate::store::LOAD_SPLIT_METRIC_TEST_MUTEX
            .lock()
            .unwrap_or_else(|e| e.into_inner());

        let config_manager = raftstore::store::SplitConfigManager(Arc::new(VersionTrack::new(
            enabled_split_config(),
        )));
        let mut controller = AutoSplitController::new(config_manager, 0, 0, None);
        let mut context = AutoSplitControllerContext::new(1);
        let (read_sender, read_receiver) = mpsc::sync_channel(1);
        let (_cpu_sender, cpu_receiver) = mpsc::sync_channel(1);
        read_sender
            .send(hot_read_stats(RegionPeerId::new(1, 1)))
            .unwrap();
        let (_, mut split_infos) = controller.flush(
            &mut context,
            &read_receiver,
            &cpu_receiver,
            &mut ThreadInfoStatistics::default(),
            &SplitValidator::new(),
        );
        assert_eq!(split_infos.len(), 1);
        let split_key_candidate = split_infos.pop().unwrap();
        assert!(split_key_candidate.is_split_key());
        let peer = split_key_candidate.peer();

        let (scheduler, receiver) = tikv_util::worker::dummy_scheduler::<PdTask>();
        let reporter = WrappedScheduler(scheduler);
        drop(receiver);

        let failed_before = LOAD_BASE_SPLIT_EVENT.split_failed.get();
        let dispatch_failed_before = LOAD_BASE_SPLIT_EVENT.fallback_dispatch_failed.get();
        reporter.auto_split(vec![SplitInfo::KeyRange {
            peer,
            key_range: Default::default(),
        }]);
        assert_eq!(LOAD_BASE_SPLIT_EVENT.split_failed.get(), failed_before);
        assert_eq!(
            LOAD_BASE_SPLIT_EVENT.fallback_dispatch_failed.get(),
            dispatch_failed_before + 1
        );

        reporter.auto_split(vec![split_key_candidate]);
        assert_eq!(LOAD_BASE_SPLIT_EVENT.split_failed.get(), failed_before + 1);
        assert_eq!(
            LOAD_BASE_SPLIT_EVENT.fallback_dispatch_failed.get(),
            dispatch_failed_before + 1
        );
    }

    #[test]
    fn test_load_split_history_stays_with_the_sampled_peer() {
        use crate::store::tests::test_pd_worker::with_test_pd_runner;

        with_test_pd_runner(|runner, _| {
            let original = RegionPeerId::new(1, 1);
            let replacement = RegionPeerId::new(1, 10);
            let (read_tx, read_rx) = mpsc::sync_channel(2);
            let (_cpu_tx, cpu_rx) = mpsc::sync_channel(1);
            runner.stats_monitor.read_stats_sender = Some(read_tx);
            let config = raftstore::store::SplitConfig {
                detect_times: 2,
                ..enabled_split_config()
            };
            let manager = raftstore::store::SplitConfigManager(Arc::new(VersionTrack::new(config)));
            let mut controller = AutoSplitController::new(manager, 0, 0, None);
            let mut context = AutoSplitControllerContext::new(2);
            let mut thread_stats = ThreadInfoStatistics::default();
            let split_validator = runner.split_validator.clone();
            let mut detect = || {
                controller
                    .flush(
                        &mut context,
                        &read_rx,
                        &cpu_rx,
                        &mut thread_stats,
                        &split_validator,
                    )
                    .1
            };

            runner
                .readers
                .pin()
                .insert(1, Arc::new(ReadDelegate::mock(1)));
            runner.handle_read_stats(hot_read_stats(original));
            assert!(detect().is_empty());

            // Leave a second sample in the controller queue when the peer is removed.
            runner.handle_read_stats(hot_read_stats(original));
            runner.readers.pin().remove(&1);
            runner.handle_destroy_peer(1, None);
            let mut reader = ReadDelegate::mock(1);
            reader.peer_id = replacement.peer_id;
            runner.readers.pin().insert(1, Arc::new(reader));
            runner.handle_read_stats(hot_read_stats(replacement));

            let candidates = detect();
            assert_eq!(candidates.len(), 1);
            assert_eq!(candidates[0].peer(), original);

            runner.handle_read_stats(hot_read_stats(replacement));
            let candidates = detect();
            assert_eq!(candidates.len(), 1);
            assert_eq!(candidates[0].peer(), replacement);
        });
    }

    #[test]
    fn test_auto_split_rejects_candidates_after_peer_replacement() {
        use futures::channel::oneshot;
        use pd_client::PdFuture;
        use security::GetSecurityManager;

        use crate::store::{initial_region, tests::test_pd_worker::with_test_pd_runner};

        struct RefreshPdClient {
            region: Region,
            started: mpsc::SyncSender<()>,
            resume: Mutex<Option<oneshot::Receiver<()>>>,
        }

        impl GetSecurityManager for RefreshPdClient {}

        #[async_trait::async_trait]
        impl PdClient for RefreshPdClient {
            fn get_region_by_id(&self, region_id: u64) -> PdFuture<Option<Region>> {
                assert_eq!(region_id, self.region.get_id());
                let resume = self.resume.lock().unwrap().take();
                let started = self.started.clone();
                let region = self.region.clone();
                Box::pin(async move {
                    if let Some(resume) = resume {
                        started.send(()).unwrap();
                        resume.await.unwrap();
                    }
                    Ok(Some(region))
                })
            }

            fn handle_region_heartbeat_response(
                &self,
                _: u64,
                _: Box<dyn Fn(pdpb::RegionHeartbeatResponse) + Send + 'static>,
            ) -> PdFuture<()> {
                Box::pin(async { Ok(()) })
            }
        }

        let _metric_guard = crate::store::LOAD_SPLIT_METRIC_TEST_MUTEX
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let timeout = Duration::from_secs(3);
        with_test_pd_runner(|runner, _| {
            let original = RegionPeerId::new(1, 1);
            let replacement = RegionPeerId::new(1, 10);
            let mut region = initial_region(1, 1, replacement.peer_id);
            region.mut_region_epoch().set_conf_ver(2);
            let (started, started_rx) = mpsc::sync_channel(1);
            let (resume_tx, resume) = oneshot::channel();
            runner.pd_client = Arc::new(RefreshPdClient {
                region: region.clone(),
                started,
                resume: Mutex::new(Some(resume)),
            });
            let (peer_tx, peer_rx) = crate::raft_router_peer_channel(0);
            let (store_tx, _store_rx) = tikv_util::mpsc::unbounded();
            runner.router = RaftRouter::new(peer_tx, store_tx);
            runner
                .readers
                .pin()
                .insert(1, Arc::new(ReadDelegate::mock(1)));

            // The live candidate at the end of the batch proves dispatch got past
            // both stale candidates without delivering either of them.
            runner.run(PdTask::AutoSplit {
                split_infos: vec![
                    SplitInfo::SplitKey {
                        peer: original,
                        split_key: Key::from_raw(b"old"),
                    },
                    SplitInfo::KeyRange {
                        peer: original,
                        key_range: util::build_key_range(b"a", b"z", false),
                    },
                    SplitInfo::SplitKey {
                        peer: replacement,
                        split_key: Key::from_raw(b"live"),
                    },
                ],
            });
            started_rx.recv_timeout(timeout).unwrap();
            runner.readers.pin().remove(&1);
            runner.handle_destroy_peer(1, None);
            let mut reader = ReadDelegate::mock(1);
            reader.peer_id = replacement.peer_id;
            runner.readers.pin().insert(1, Arc::new(reader));
            resume_tx.send(()).unwrap();

            let (region_id, msg) = peer_rx.recv_timeout(timeout).unwrap();
            assert_eq!(region_id, replacement.region_id);
            let PeerMsg::CasualMessage(CasualMessage::SplitRegion {
                region_epoch,
                split_keys,
                source,
                ..
            }) = *msg
            else {
                panic!("expected a split key for the replacement peer");
            };
            assert_eq!(&region_epoch, region.get_region_epoch());
            assert_eq!(split_keys, vec![Key::from_raw(b"live").into_encoded()]);
            assert_eq!(
                source,
                SplitSource::Load {
                    peer_id: replacement.peer_id
                }
            );
        });
    }

    #[test]
    fn test_region_stats_and_cpu_records_follow_shard_lifecycle() {
        use crate::store::tests::test_pd_worker::{deliver_region_stats, with_test_pd_runner};

        with_test_pd_runner(|runner, engines| {
            let original = RegionPeerId::new(1, 1);
            let replacement = RegionPeerId::new(1, 10);
            let (read_tx, read_rx) = mpsc::sync_channel(1);
            let (cpu_tx, cpu_rx) = mpsc::sync_channel(1);
            runner.stats_monitor.read_stats_sender = Some(read_tx);
            runner.stats_monitor.cpu_stats_sender = Some(cpu_tx);
            let check = |runner: &PdRunner, live: Option<RegionPeerId>| {
                assert_eq!(runner.region_peers.contains_key(&1), live.is_some());
                if let Some(peer) = live {
                    let stats = &runner.region_peers[&1];
                    assert_eq!(stats.read_bytes, 128);
                    assert_eq!(stats.read_keys, 5);
                    assert_eq!(stats.query_stats.0.get_get(), 1);
                    assert_eq!(stats.query_stats.0.get_commit(), 1);
                    assert_eq!(
                        runner.region_buckets[&1].current_stat.stats.read_bytes,
                        [128]
                    );
                    let read_stats = read_rx.try_recv().unwrap();
                    assert_eq!(read_stats.region_infos.len(), 1);
                    assert!(read_stats.region_infos.contains_key(&peer));
                } else {
                    assert!(!runner.region_buckets.contains_key(&1));
                    assert!(matches!(read_rx.try_recv(), Err(mpsc::TryRecvError::Empty)));
                }
                let records = cpu_rx.try_recv().unwrap();
                assert_eq!(records.duration, Duration::from_secs(1));
                assert_eq!(records.records.len(), usize::from(live.is_some()));
                for map in [
                    &runner.region_cpu_records_since_region_heartbeat,
                    &runner.region_cpu_records_since_store_heartbeat,
                ] {
                    assert_eq!(map.contains_key(&1), live.is_some());
                    if live.is_some() {
                        let cpu = &map[&1];
                        assert_eq!(cpu.cpu_time_ms, 41);
                        assert_eq!(cpu.unified_read_cpu_time_ms, 11);
                        assert_eq!(cpu.scheduler_cpu_time_ms, 13);
                    }
                }
            };

            // A follower can serve stale reads before it sends a heartbeat.
            assert!(runner.region_map.get(1).is_none());
            runner
                .readers
                .pin()
                .insert(1, Arc::new(ReadDelegate::mock(1)));
            deliver_region_stats(runner, &[original]);
            check(runner, Some(original));

            runner.readers.pin().remove(&1);
            assert!(engines.kv.remove_shard(1));
            runner.run(PdTask::DestroyPeer {
                region_id: 1,
                keyspace_id: None,
            });
            deliver_region_stats(runner, &[original]);
            check(runner, None);

            engines
                .kv
                .ingest(crate::store::initial_change_set(1, 2), true)
                .unwrap();
            let mut reader = ReadDelegate::mock(1);
            reader.peer_id = replacement.peer_id;
            runner.readers.pin().insert(1, Arc::new(reader));
            deliver_region_stats(runner, &[original]);
            check(runner, None);

            // One reporting window can contain both incarnations and requests
            // with no peer identity. Preserve all work in the store totals.
            deliver_region_stats(runner, &[original, replacement, RegionPeerId::new(1, 0)]);
            check(runner, Some(replacement));
            let store = &runner.store_stat;
            assert_eq!(store.engine_total_bytes_read, 6 * 128);
            assert_eq!(store.engine_total_keys_read, 6 * 5);
            assert_eq!(store.engine_total_query_num.0.get_get(), 6);
            assert_eq!(store.engine_total_query_num.0.get_commit(), 6);
        });
    }

    #[test]
    fn test_cpu_window_filtering_preserves_metadata_and_arc_ownership() {
        use crate::store::tests::test_pd_worker::with_test_pd_runner;

        with_test_pd_runner(|runner, _| {
            let region_id = 1;
            let reader = ReadDelegate::mock(region_id);
            let make_tag = |peer_id| {
                Arc::new(TagInfos::new(
                    runner.store_id,
                    region_id,
                    peer_id,
                    vec![(b"a".to_vec(), b"z".to_vec())],
                    Arc::default(),
                ))
            };
            let live = make_tag(reader.peer_id);
            let stale = make_tag(reader.peer_id + 1);
            runner.readers.pin().insert(region_id, Arc::new(reader));
            let (tx, rx) = mpsc::sync_channel(1);
            runner.stats_monitor.cpu_stats_sender = Some(tx);

            let live_record = RawRecord {
                cpu_time: 41,
                unified_read_cpu_time: 11,
                scheduler_cpu_time: 13,
                logical_read_bytes: 128,
                ..Default::default()
            };
            let stale_record = RawRecord {
                cpu_time: 900,
                unified_read_cpu_time: 400,
                scheduler_cpu_time: 500,
                ..Default::default()
            };
            for shared in [false, true] {
                for (include_live, include_stale) in [(true, false), (true, true), (false, true)] {
                    let mut window = RawRecords {
                        begin_unix_time_secs: 1234,
                        duration: Duration::from_millis(750),
                        records: HashMap::default(),
                    };
                    if include_live {
                        window.records.insert(Arc::clone(&live), live_record);
                    }
                    if include_stale {
                        window.records.insert(Arc::clone(&stale), stale_record);
                    }
                    let input = Arc::new(window);
                    let original_ptr = Arc::as_ptr(&input);
                    let held = shared.then(|| Arc::clone(&input));

                    runner.run(PdTask::RegionCpuRecords(input));
                    let forwarded = rx.try_recv().unwrap();
                    assert_eq!(forwarded.begin_unix_time_secs, 1234);
                    assert_eq!(forwarded.duration, Duration::from_millis(750));
                    assert_eq!(forwarded.records.len(), usize::from(include_live));
                    assert_eq!(
                        forwarded.records.get(&live),
                        include_live.then_some(&live_record)
                    );
                    if let Some(held) = held {
                        assert_eq!(Arc::ptr_eq(&held, &forwarded), !include_stale);
                        assert_eq!(
                            held.records.len(),
                            usize::from(include_live) + usize::from(include_stale)
                        );
                        assert_eq!(
                            held.records.get(&live),
                            include_live.then_some(&live_record)
                        );
                        assert_eq!(
                            held.records.get(&stale),
                            include_stale.then_some(&stale_record)
                        );
                    } else {
                        assert_eq!(Arc::as_ptr(&forwarded), original_ptr);
                    }

                    for map in [
                        &mut runner.region_cpu_records_since_region_heartbeat,
                        &mut runner.region_cpu_records_since_store_heartbeat,
                    ] {
                        assert_eq!(map.len(), usize::from(include_live));
                        if include_live {
                            let cpu = map.remove(&region_id).unwrap();
                            assert_eq!(cpu.cpu_time_ms, live_record.cpu_time);
                            assert_eq!(
                                cpu.unified_read_cpu_time_ms,
                                live_record.unified_read_cpu_time
                            );
                            assert_eq!(cpu.scheduler_cpu_time_ms, live_record.scheduler_cpu_time);
                        }
                    }
                }
            }
        });
    }

    #[test]
    fn test_collect_report_peers_for_store_heartbeat_reports_unified_read_cpu_hotspot() {
        let mut region_peers = HashMap::default();
        region_peers.insert(10, PeerStat::default());
        let mut region_cpu_records = HashMap::default();
        region_cpu_records.insert(
            10,
            RegionCpuRecord {
                cpu_time_ms: 10,
                unified_read_cpu_time_ms: 10,
                scheduler_cpu_time_ms: 5,
            },
        );

        let report =
            collect_report_peers_for_store_heartbeat(&mut region_peers, &mut region_cpu_records, 1);

        assert!(region_cpu_records.is_empty());
        assert_eq!(report.region_unified_read_cpu_time_ms_sum, 10);
        assert_eq!(report.region_scheduler_cpu_time_ms_sum, 5);
        let peer = report.report_peers.get(&10).unwrap();
        assert_eq!(peer.get_cpu_stats().get_unified_read(), 1);
        assert_eq!(peer.get_cpu_stats().get_scheduler(), 0);
    }

    #[test]
    fn test_collect_report_peers_for_store_heartbeat_does_not_report_scheduler_only_hotspot() {
        let mut region_peers = HashMap::default();
        region_peers.insert(10, PeerStat::default());
        let mut region_cpu_records = HashMap::default();
        region_cpu_records.insert(
            10,
            RegionCpuRecord {
                cpu_time_ms: 10,
                unified_read_cpu_time_ms: 0,
                scheduler_cpu_time_ms: 10,
            },
        );

        let report =
            collect_report_peers_for_store_heartbeat(&mut region_peers, &mut region_cpu_records, 1);

        assert!(report.report_peers.is_empty());
        assert!(region_cpu_records.is_empty());
    }

    #[test]
    fn test_collect_report_peers_for_store_heartbeat_clears_orphan_cpu_records() {
        let mut region_peers = HashMap::default();
        region_peers.insert(10, PeerStat::default());
        let mut region_cpu_records = HashMap::default();
        region_cpu_records.insert(
            10,
            RegionCpuRecord {
                cpu_time_ms: 10,
                unified_read_cpu_time_ms: 10,
                scheduler_cpu_time_ms: 5,
            },
        );
        region_cpu_records.insert(
            20,
            RegionCpuRecord {
                cpu_time_ms: 100,
                unified_read_cpu_time_ms: 100,
                scheduler_cpu_time_ms: 100,
            },
        );

        let report =
            collect_report_peers_for_store_heartbeat(&mut region_peers, &mut region_cpu_records, 1);

        assert!(region_cpu_records.is_empty());
        assert_eq!(report.region_unified_read_cpu_time_ms_sum, 10);
        assert_eq!(report.region_scheduler_cpu_time_ms_sum, 5);
    }

    #[test]
    fn test_collect_report_peers_for_store_heartbeat_ignores_untracked_cpu_for_hotspot() {
        let mut region_peers = HashMap::default();
        let mut region_cpu_records = HashMap::default();
        region_cpu_records.insert(
            10,
            RegionCpuRecord {
                cpu_time_ms: 100,
                unified_read_cpu_time_ms: 100,
                scheduler_cpu_time_ms: 100,
            },
        );

        let report =
            collect_report_peers_for_store_heartbeat(&mut region_peers, &mut region_cpu_records, 1);

        assert!(region_cpu_records.is_empty());
        assert!(report.report_peers.is_empty());
        assert_eq!(report.region_unified_read_cpu_time_ms_sum, 0);
        assert_eq!(report.region_scheduler_cpu_time_ms_sum, 0);
    }

    #[test]
    fn test_collect_report_peers_for_store_heartbeat_zero_interval_drains_without_cpu() {
        let mut region_peers = HashMap::default();
        region_peers.insert(
            10,
            PeerStat {
                read_bytes: hotspot_byte_report_threshold(),
                ..Default::default()
            },
        );
        let mut region_cpu_records = HashMap::default();
        region_cpu_records.insert(
            10,
            RegionCpuRecord {
                cpu_time_ms: 100,
                unified_read_cpu_time_ms: 100,
                scheduler_cpu_time_ms: 100,
            },
        );

        let report =
            collect_report_peers_for_store_heartbeat(&mut region_peers, &mut region_cpu_records, 0);

        assert!(region_cpu_records.is_empty());
        assert_eq!(report.region_unified_read_cpu_time_ms_sum, 0);
        assert_eq!(report.region_scheduler_cpu_time_ms_sum, 0);
        let peer = report.report_peers.get(&10).unwrap();
        assert_eq!(peer.get_cpu_stats().get_unified_read(), 0);
        assert_eq!(peer.get_cpu_stats().get_scheduler(), 0);
    }

    #[test]
    fn test_collect_report_peers_for_store_heartbeat_accumulates_cpu_time_before_rounding() {
        let mut region_peers = HashMap::default();
        region_peers.insert(10, PeerStat::default());
        region_peers.insert(20, PeerStat::default());
        let mut region_cpu_records = HashMap::default();
        for region_id in [10, 20] {
            region_cpu_records.insert(
                region_id,
                RegionCpuRecord {
                    cpu_time_ms: 5,
                    unified_read_cpu_time_ms: 5,
                    scheduler_cpu_time_ms: 5,
                },
            );
        }

        let report =
            collect_report_peers_for_store_heartbeat(&mut region_peers, &mut region_cpu_records, 1);

        assert!(report.report_peers.is_empty());
        assert_eq!(report.region_unified_read_cpu_time_ms_sum, 10);
        assert_eq!(report.region_scheduler_cpu_time_ms_sum, 10);
        assert_eq!(
            cpu_usage_from_millis(report.region_unified_read_cpu_time_ms_sum, 1),
            1
        );
        assert_eq!(
            cpu_usage_from_millis(report.region_scheduler_cpu_time_ms_sum, 1),
            1
        );
    }

    #[test]
    fn test_calculate_region_cpu_usage_converts_pools_independently() {
        let usage = calculate_region_cpu_usage(
            RegionCpuRecord {
                cpu_time_ms: 50,
                unified_read_cpu_time_ms: 20,
                scheduler_cpu_time_ms: 30,
            },
            1,
        );

        assert_eq!(usage.unified_read_cpu_usage, 2);
        assert_eq!(usage.scheduler_cpu_usage, 3);
    }

    #[test]
    fn test_should_report_hotspot_read_peer_with_cpu_threshold() {
        assert!(!should_report_hotspot_read_peer(
            0,
            0,
            &QueryStats::default(),
            hotspot_cpu_usage_report_threshold() - 1,
        ));
        assert!(should_report_hotspot_read_peer(
            0,
            0,
            &QueryStats::default(),
            hotspot_cpu_usage_report_threshold(),
        ));
    }

    #[test]
    fn test_collect_report_read_peer_stats_keeps_cpu_topn() {
        let mut report_read_stats = HashMap::default();
        for region_id in 0..6 {
            let mut peer_stat = pdpb::PeerStat::default();
            peer_stat.set_region_id(region_id);
            peer_stat.set_read_keys(10 - region_id);
            peer_stat.set_read_bytes(10 - region_id);
            let mut cpu_stats = pdpb::CpuStats::default();
            if region_id == 5 {
                cpu_stats.set_unified_read(100);
            }
            peer_stat.set_cpu_stats(cpu_stats);
            report_read_stats.insert(region_id, peer_stat);
        }

        let stats =
            collect_report_read_peer_stats(1, report_read_stats, pdpb::StoreStats::default());

        assert_eq!(stats.get_peer_stats().len(), 2);
        assert!(stats.get_peer_stats().iter().any(|stat| {
            stat.get_region_id() == 5 && stat.get_cpu_stats().get_unified_read() == 100
        }));
    }

    #[test]
    fn test_report_interval_start_uses_runner_start_for_first_report() {
        assert_eq!(
            report_interval_start(UnixSecs::from(10), UnixSecs::zero()).into_inner(),
            10
        );
        assert_eq!(
            report_interval_start(UnixSecs::from(10), UnixSecs::from(20)).into_inner(),
            20
        );
    }

    #[test]
    fn test_remove_peer_stat_from_maps_removes_cpu_records() {
        let mut region_peers = HashMap::default();
        region_peers.insert(10, PeerStat::default());
        let mut region_heartbeat_cpu_records = HashMap::default();
        region_heartbeat_cpu_records.insert(
            10,
            RegionCpuRecord {
                cpu_time_ms: 1,
                ..Default::default()
            },
        );
        let mut store_heartbeat_cpu_records = HashMap::default();
        store_heartbeat_cpu_records.insert(
            10,
            RegionCpuRecord {
                cpu_time_ms: 2,
                ..Default::default()
            },
        );

        assert!(remove_peer_stat_from_maps(
            10,
            &mut region_peers,
            &mut region_heartbeat_cpu_records,
            &mut store_heartbeat_cpu_records,
        ));
        assert!(region_peers.is_empty());
        assert!(region_heartbeat_cpu_records.is_empty());
        assert!(store_heartbeat_cpu_records.is_empty());
    }

    fn new_sample_cfg() -> KeyspaceEncryptionConfig {
        let mut encryption_context = std::collections::BTreeMap::new();
        encryption_context.insert("ExternalId".to_string(), "customer-42".to_string());
        encryption_context.insert("tenant".to_string(), "acme".to_string());
        KeyspaceEncryptionConfig::enabled(
            Some("random".to_string()),
            Some("test".to_string()),
            None,
            None,
            encryption_context,
        )
    }

    #[test]
    fn test_build_encryption_meta() {
        let keyspace_id = 1;
        let file_id = 2;

        let cfg = new_sample_cfg();
        let rt = tokio::runtime::Runtime::new().unwrap();
        let meta = rt
            .block_on(build_encryption_meta(keyspace_id, file_id, &cfg, &rt))
            .expect("build meta");
        assert_eq!(meta.get_keyspace_id(), keyspace_id);
        assert_eq!(meta.get_current().get_file_id(), file_id);
        assert_eq!(
            meta.get_master_key().get_cmek_id(),
            cfg.cmek_id.as_ref().unwrap()
        );
        assert_eq!(
            meta.get_master_key().get_vendor(),
            cfg.vendor.as_ref().unwrap()
        );
        assert_eq!(
            master_key_encryption_context(meta.get_master_key()),
            cfg.encryption_context
        );
        assert!(!meta.get_data_keys().is_empty());
    }

    #[test]
    fn test_prepare_and_persist_encryption_metas() {
        test_util::init_log_for_test();
        let dfs: Arc<dyn Dfs> = Arc::new(kvengine::dfs::InMemFs::new());
        let pd_client: Arc<dyn PdClient> = PdWrapper::new_test(1, &SecurityConfig::default(), None)
            .test_client()
            .unwrap();
        let metas = block_on(prepare_and_persist_encryption_metas(
            &pd_client,
            dfs.clone(),
            &[
                (123 /* keyspace_id */, new_sample_cfg()),
                (456 /* keyspace_id */, new_sample_cfg()),
            ],
        ))
        .unwrap();

        for meta in &metas {
            assert!(meta.get_keyspace_id() > 0);
            assert!(!meta.get_data_keys().is_empty());
            let opts = kvengine::dfs::Options {
                file_type: kvengine::dfs::FileType::EncryptionDict,
                ..Default::default()
            };
            let dfs = dfs.clone();
            let meta_bytes_s3 = dfs
                .get_runtime()
                .block_on(dfs.read_file(meta.get_current().get_file_id(), opts))
                .unwrap();
            assert_eq!(meta.write_to_bytes().unwrap(), meta_bytes_s3);
        }
    }

    #[test]
    fn test_batch_split_rejects_mixed_encryption_intents() {
        // Simulate a batch split that spans multiple keyspaces with mixed intents:
        // one legacy-intended and one metadata-intended.
        let encryption_keys = vec![(11_u32, vec![1, 2, 3])];
        let encryption_cfgs = vec![(
            22_u32,
            KeyspaceEncryptionConfig {
                enabled: true,
                cmek_id: Some("cmek-1".into()),
                vendor: Some("aws".into()),
                ..Default::default()
            },
        )];

        let (legacy_keyspaces, meta_keyspaces) =
            mixed_batch_split_encryption_intents(&encryption_keys, &encryption_cfgs)
                .expect("mixed intents must be detected");
        assert_eq!(legacy_keyspaces, vec![11]);
        assert_eq!(meta_keyspaces, vec![22]);
    }

    #[test]
    fn test_resolve_encryption_method_rejects_metadata_when_global_master_key_has_real_vendor() {
        let cfg = KeyspaceEncryptionConfig {
            enabled: true,
            cmek_id: Some("cmek-1".into()),
            vendor: Some("aws".into()),
            ..Default::default()
        };
        let master_key = MasterKey::new_with_kms_vendor(&[7; 32], KmsVendor::Aws);

        let err = resolve_encryption_method(11, &cfg, None, &master_key)
            .expect_err("metadata intent should be rejected on legacy-preferred plain clusters");
        assert!(err.contains("real KMS-backed global master key"));
    }

    #[test]
    fn test_reject_process_mode_mismatch_rejects_metadata_when_process_uses_legacy_mode() {
        let err = reject_process_mode_mismatch(
            11,
            EncryptionMethod::Metadata,
            EncryptionMethod::Legacy,
        )
        .expect_err(
            "metadata intent should not be allowed when the process already uses legacy mode",
        );
        assert!(err.contains("process already uses legacy mode"));
    }

    #[test]
    fn test_reject_process_mode_mismatch_rejects_legacy_when_process_uses_metadata_mode() {
        let err =
            reject_process_mode_mismatch(11, EncryptionMethod::Legacy, EncryptionMethod::Metadata)
                .expect_err(
                    "legacy intent should be rejected after metadata mode is already in use",
                );
        assert!(err.contains("process already uses metadata mode"));
    }

    #[cfg(feature = "testexport")]
    #[test]
    fn test_resolve_encryption_method_skips_process_mode_gate_in_tests() {
        let cfg = KeyspaceEncryptionConfig {
            enabled: true,
            cmek_id: Some("cmek-1".into()),
            vendor: Some("aws".into()),
            bypass_mode_check: true,
            ..Default::default()
        };

        assert_eq!(
            resolve_encryption_method(
                11,
                &cfg,
                Some(EncryptionMethod::Legacy),
                &MasterKey::new(&[3; 32]),
            )
            .unwrap(),
            Some(EncryptionMethod::Metadata)
        );
    }

    #[test]
    fn test_resolve_encryption_method_allows_metadata_without_real_global_vendor() {
        let cfg = KeyspaceEncryptionConfig {
            enabled: true,
            cmek_id: Some("cmek-1".into()),
            vendor: Some("aws".into()),
            ..Default::default()
        };
        let master_key = MasterKey::new_with_kms_vendor(&[9; 32], KmsVendor::Test);

        assert_eq!(
            resolve_encryption_method(11, &cfg, None, &master_key).unwrap(),
            Some(EncryptionMethod::Metadata)
        );
    }

    #[test]
    fn test_storage_size_metric_values_from_region_report() {
        let values = StorageSizeMetricValues::from_region_report(Some(60), Some(40), Some(30));
        assert!(!values.is_empty());
        assert_eq!(
            values,
            StorageSizeMetricValues {
                used_standard: 60,
                used_ia: 40,
                tiflash_used_standard: 30,
            }
        );

        let values = StorageSizeMetricValues::from_region_report(Some(80), None, Some(20));
        assert!(!values.is_empty());
        assert_eq!(
            values,
            StorageSizeMetricValues {
                used_standard: 80,
                used_ia: 0,
                tiflash_used_standard: 20,
            }
        );

        assert!(StorageSizeMetricValues::default().is_empty());
    }

    #[test]
    fn test_gc_safe_point_metric_reportable_keyspaces_use_storage_threshold() {
        let threshold = 50 * 1024 * 1024;
        let mut keyspace_storage_size_metrics = HashMap::<u32, StorageSizeMetricValues>::default();

        keyspace_storage_size_metrics.insert(
            1,
            StorageSizeMetricValues {
                used_standard: threshold - 1,
                used_ia: 0,
                tiflash_used_standard: 0,
            },
        );
        keyspace_storage_size_metrics.insert(
            2,
            StorageSizeMetricValues {
                used_standard: threshold,
                used_ia: 0,
                tiflash_used_standard: 0,
            },
        );
        keyspace_storage_size_metrics.insert(
            3,
            StorageSizeMetricValues {
                used_standard: 1,
                used_ia: threshold - 1,
                tiflash_used_standard: 0,
            },
        );
        keyspace_storage_size_metrics.insert(
            4,
            StorageSizeMetricValues {
                used_standard: u64::MAX,
                used_ia: 1,
                tiflash_used_standard: 1,
            },
        );

        let reportable =
            reportable_gc_safe_point_keyspaces(&keyspace_storage_size_metrics, threshold);

        assert!(!reportable.contains(&1));
        assert!(reportable.contains(&2));
        assert!(reportable.contains(&3));
        assert!(reportable.contains(&4));
    }

    fn init_keyspace_manager_for_gc_safe_point_tests() {
        let pd_client: Arc<dyn PdClient> = PdWrapper::new_test(1, &SecurityConfig::default(), None)
            .test_client()
            .unwrap();
        init_keyspace_manager(
            pd_client,
            &PdClientConfig {
                load_all_keyspaces_on_start: true,
                ..Default::default()
            },
        );
    }

    #[test]
    fn test_gc_safe_point_metric_reports_system_without_storage_or_name_metadata() {
        let _guard = GC_SAFE_POINT_METRICS_TEST_LOCK.lock().unwrap();
        let reportable = reportable_gc_safe_point_keyspaces(&HashMap::default(), 123);
        let reported_labels = Mutex::new(HashSet::default());
        let metric = &raftstore::store::metrics::KEYSPACE_GC_SAFE_POINTS_GAUGE_VEC;

        for count_threshold in [0, 1] {
            update_polled_gc_safe_point_metrics(
                &metric_gc_states(&[(0xFFFFFE, 42)]),
                &reportable,
                count_threshold,
                &reported_labels,
            );
            assert_eq!(metric.with_label_values(&["SYSTEM"]).get(), 42);
            clear_keyspace_gc_safe_point_metrics(&reported_labels);
        }
    }

    fn metric_gc_states(points: &[(u32, u64)]) -> txn_types::ClusterGcStates {
        txn_types::ClusterGcStates::new(
            points
                .iter()
                .map(|&(id, ts)| {
                    let mut state = txn_types::GcState::default(id);
                    state.gc_safe_point = ts.into();
                    // DEFAULT exercises raw-zero reads even with a nonzero NULL scope.
                    if id == txn_types::DEFAULT_KEYSPACE_ID {
                        state.is_keyspace_level_gc = false;
                    }
                    (id, state)
                })
                .collect(),
            TiInstant::now(),
        )
    }

    fn assert_gc_safe_point_metric_labels(reported: &Mutex<HashSet<String>>, labels: &[&str]) {
        assert_eq!(
            *reported.lock().unwrap(),
            labels.iter().map(|label| (*label).to_owned()).collect()
        );
    }

    #[rstest::rstest]
    #[case(false)]
    #[case(true)]
    fn test_gc_safe_point_metrics_switch_only_above_scope_count(#[case] watch: bool) {
        let _guard = GC_SAFE_POINT_METRICS_TEST_LOCK.lock().unwrap();
        init_keyspace_manager_for_gc_safe_point_tests();
        let engine = watch.then(|| {
            let (engine, _) = kvengine::test_engine::new_test_engine_opt_with_custom_options(
                false,
                kvengine::test_engine::DEF_BLOCK_SIZE,
                "",
                |opts| opts.enable_watch_gc_states = true,
            );
            engine
        });
        let reported = Mutex::new(HashSet::default());
        let storage = HashMap::default();
        let candidates = reportable_gc_safe_point_keyspaces(&storage, 123);
        let metric = &raftstore::store::metrics::KEYSPACE_GC_SAFE_POINTS_GAUGE_VEC;
        let label = "<unknown_810001>";

        for include_null in [false, true] {
            for (points, expected) in [
                (vec![(810_001, 11)], vec![label]),
                (vec![(810_001, 11), (0, 0)], vec![label]),
                (vec![(810_001, 11), (0, 0), (0xFFFFFE, 0)], vec![]),
                (vec![(810_001, 11), (0, 0)], vec![label]),
                (vec![], vec![]),
            ] {
                let mut points = points;
                if include_null {
                    points.push((NULL_KEYSPACE_ID, 99));
                }
                let states = metric_gc_states(&points);
                if let Some(engine) = &engine {
                    engine.apply_gc_states_changes(
                        true,
                        states
                            .keyspace_gc_states
                            .into_values()
                            .map(txn_types::GcStateChange::Upsert)
                            .collect(),
                    );
                    update_watched_gc_safe_point_metrics(engine, &storage, 123, 2, &reported);
                } else {
                    update_polled_gc_safe_point_metrics(&states, &candidates, 2, &reported);
                }
                assert_gc_safe_point_metric_labels(&reported, &expected);
                if expected.is_empty() {
                    assert!(metric.remove_label_values(&[label]).is_err());
                } else {
                    assert_eq!(metric.with_label_values(&[label]).get(), 11);
                }
            }
        }
    }

    #[test]
    fn test_polled_gc_safe_point_metrics_preserves_null_and_removes_filtered_series() {
        let _guard = GC_SAFE_POINT_METRICS_TEST_LOCK.lock().unwrap();
        init_keyspace_manager_for_gc_safe_point_tests();
        let reported = Mutex::new(HashSet::default());
        let candidates = reportable_gc_safe_point_keyspaces(&HashMap::default(), 123);
        let metric = &raftstore::store::metrics::KEYSPACE_GC_SAFE_POINTS_GAUGE_VEC;
        let null_metric = &raftstore::store::metrics::AUTO_GC_SAFE_POINT_GAUGE;
        let label = "<unknown_810006>";

        for include_null in [true, false] {
            // Full reporting creates a series that the size filter will remove.
            update_polled_gc_safe_point_metrics(
                &metric_gc_states(&[(810_006, 42), (NULL_KEYSPACE_ID, 99)]),
                &candidates,
                1,
                &reported,
            );
            assert_eq!(metric.with_label_values(&[label]).get(), 42);
            assert_eq!(null_metric.get(), 99);

            // NULL zero must pass the filter; absent NULL leaves an empty selection.
            let mut points = vec![(810_006, 43)];
            if include_null {
                points.push((NULL_KEYSPACE_ID, 0));
            }
            update_polled_gc_safe_point_metrics(
                &metric_gc_states(&points),
                &candidates,
                0,
                &reported,
            );
            assert_gc_safe_point_metric_labels(&reported, &[]);
            assert!(metric.remove_label_values(&[label]).is_err());
            assert_eq!(null_metric.get(), if include_null { 0 } else { 99 });
        }
    }

    #[rstest::rstest]
    #[case(false)]
    #[case(true)]
    fn test_gc_safe_point_metrics_size_filter_has_no_series_cap(#[case] watch: bool) {
        let _guard = GC_SAFE_POINT_METRICS_TEST_LOCK.lock().unwrap();
        init_keyspace_manager_for_gc_safe_point_tests();
        let engine = watch.then(|| {
            let (engine, _) = kvengine::test_engine::new_test_engine_opt_with_custom_options(
                false,
                kvengine::test_engine::DEF_BLOCK_SIZE,
                "",
                |opts| opts.enable_watch_gc_states = true,
            );
            engine
        });
        let reported = Mutex::new(HashSet::default());
        let metric = &raftstore::store::metrics::KEYSPACE_GC_SAFE_POINTS_GAUGE_VEC;
        let points = [
            (NULL_KEYSPACE_ID, 99),
            (0xFFFFFE, 42),
            (txn_types::DEFAULT_KEYSPACE_ID, 0),
            (810_002, 12),
            (810_003, 13),
            (810_004, 14),
            (810_005, 15),
        ];
        let states = metric_gc_states(&points);
        if let Some(engine) = &engine {
            engine.apply_gc_states_changes(
                true,
                states
                    .keyspace_gc_states
                    .values()
                    .cloned()
                    .map(txn_types::GcStateChange::Upsert)
                    .collect(),
            );
        }
        let mut storage = HashMap::default();
        // DEFAULT qualifies by size, but its raw zero must not become NULL's 99.
        for (id, size) in [
            (txn_types::DEFAULT_KEYSPACE_ID, 123),
            (810_002, 122),
            (810_003, 123),
            (810_004, 124),
            (810_005, 125),
        ] {
            storage.insert(
                id,
                StorageSizeMetricValues {
                    used_standard: size,
                    ..Default::default()
                },
            );
        }
        // Zero filters a nonempty population, and qualifying candidates can exceed 1.
        for count_threshold in [0, 1] {
            let candidates = reportable_gc_safe_point_keyspaces(&storage, 123);
            if let Some(engine) = &engine {
                update_watched_gc_safe_point_metrics(
                    engine,
                    &storage,
                    123,
                    count_threshold,
                    &reported,
                );
            } else {
                update_polled_gc_safe_point_metrics(
                    &states,
                    &candidates,
                    count_threshold,
                    &reported,
                );
            }
            assert_gc_safe_point_metric_labels(
                &reported,
                &[
                    "SYSTEM",
                    "<unknown_810003>",
                    "<unknown_810004>",
                    "<unknown_810005>",
                ],
            );
            assert_eq!(metric.with_label_values(&["SYSTEM"]).get(), 42);
            assert_eq!(metric.with_label_values(&["<unknown_810003>"]).get(), 13);
            assert!(metric.remove_label_values(&["<unknown_810002>"]).is_err());
            assert_eq!(
                raftstore::store::metrics::AUTO_GC_SAFE_POINT_GAUGE.get(),
                99
            );
        }
        // Losing all local candidates removes their old series but retains SYSTEM.
        storage.clear();
        let candidates = reportable_gc_safe_point_keyspaces(&storage, 123);
        if let Some(engine) = &engine {
            update_watched_gc_safe_point_metrics(engine, &storage, 123, 0, &reported);
        } else {
            update_polled_gc_safe_point_metrics(&states, &candidates, 0, &reported);
        }
        assert_gc_safe_point_metric_labels(&reported, &["SYSTEM"]);
        for label in ["<unknown_810003>", "<unknown_810004>", "<unknown_810005>"] {
            assert!(metric.remove_label_values(&[label]).is_err());
        }
        clear_keyspace_gc_safe_point_metrics(&reported);
        assert!(metric.remove_label_values(&["SYSTEM"]).is_err());
    }

    #[test]
    fn test_watched_gc_safe_point_metrics_remove_zero_and_deleted_scopes() {
        let _guard = GC_SAFE_POINT_METRICS_TEST_LOCK.lock().unwrap();
        let (engine, _) = kvengine::test_engine::new_test_engine_opt_with_custom_options(
            false,
            kvengine::test_engine::DEF_BLOCK_SIZE,
            "",
            |opts| opts.enable_watch_gc_states = true,
        );
        let reported = Mutex::new(HashSet::default());
        let storage = HashMap::default();
        let metric = &raftstore::store::metrics::KEYSPACE_GC_SAFE_POINTS_GAUGE_VEC;
        use txn_types::GcStateChange::{Removed, Upsert};

        for count_threshold in [0, 1] {
            let states = metric_gc_states(&[(NULL_KEYSPACE_ID, 99), (0xFFFFFE, 42)]);
            engine.apply_gc_states_changes(
                true,
                states
                    .keyspace_gc_states
                    .into_values()
                    .map(Upsert)
                    .collect(),
            );
            update_watched_gc_safe_point_metrics(
                &engine,
                &storage,
                123,
                count_threshold,
                &reported,
            );
            assert_eq!(metric.with_label_values(&["SYSTEM"]).get(), 42);

            let states = metric_gc_states(&[(NULL_KEYSPACE_ID, 0), (0xFFFFFE, 0)]);
            engine.apply_gc_states_changes(
                false,
                states
                    .keyspace_gc_states
                    .into_values()
                    .map(Upsert)
                    .collect(),
            );
            update_watched_gc_safe_point_metrics(
                &engine,
                &storage,
                123,
                count_threshold,
                &reported,
            );
            assert!(metric.remove_label_values(&["SYSTEM"]).is_err());
            assert_eq!(raftstore::store::metrics::AUTO_GC_SAFE_POINT_GAUGE.get(), 0);

            let states = metric_gc_states(&[(0xFFFFFE, 43)]);
            engine.apply_gc_states_changes(
                false,
                states
                    .keyspace_gc_states
                    .into_values()
                    .map(Upsert)
                    .collect(),
            );
            update_watched_gc_safe_point_metrics(
                &engine,
                &storage,
                123,
                count_threshold,
                &reported,
            );
            assert_eq!(metric.with_label_values(&["SYSTEM"]).get(), 43);
            engine
                .apply_gc_states_changes(false, vec![Removed(0xFFFFFE), Removed(NULL_KEYSPACE_ID)]);
            update_watched_gc_safe_point_metrics(
                &engine,
                &storage,
                123,
                count_threshold,
                &reported,
            );
            assert!(metric.remove_label_values(&["SYSTEM"]).is_err());
            assert!(reported.lock().unwrap().is_empty());
        }
    }

    #[test]
    fn test_update_keyspace_gc_safe_point_metrics_removes_stale_series() {
        let _guard = GC_SAFE_POINT_METRICS_TEST_LOCK.lock().unwrap();
        init_keyspace_manager_for_gc_safe_point_tests();
        let keyspace_id = 800_001;
        let reported_labels = Mutex::new(HashSet::default());
        let metric = &raftstore::store::metrics::KEYSPACE_GC_SAFE_POINTS_GAUGE_VEC;
        let label = gc_safe_point_metric_label(keyspace_id);
        let label_value = label.as_str();

        update_keyspace_gc_safe_point_metrics([(keyspace_id, 42)], &reported_labels);
        assert_eq!(metric.with_label_values(&[label_value]).get(), 42);

        update_keyspace_gc_safe_point_metrics([], &reported_labels);
        assert!(metric.remove_label_values(&[label_value]).is_err());

        update_keyspace_gc_safe_point_metrics([(keyspace_id, 43)], &reported_labels);
        assert_eq!(metric.with_label_values(&[label_value]).get(), 43);

        update_keyspace_gc_safe_point_metrics([(keyspace_id, 0)], &reported_labels);
        assert!(metric.remove_label_values(&[label_value]).is_err());
    }

    #[test]
    fn test_clear_keyspace_gc_safe_point_metrics_removes_reported_series() {
        let _guard = GC_SAFE_POINT_METRICS_TEST_LOCK.lock().unwrap();
        init_keyspace_manager_for_gc_safe_point_tests();
        let keyspace_id = 800_002;
        let reported_labels = Mutex::new(HashSet::default());
        let metric = &raftstore::store::metrics::KEYSPACE_GC_SAFE_POINTS_GAUGE_VEC;
        let label = gc_safe_point_metric_label(keyspace_id);
        let label_value = label.as_str();

        update_keyspace_gc_safe_point_metrics([(keyspace_id, 42)], &reported_labels);
        assert_eq!(metric.with_label_values(&[label_value]).get(), 42);

        clear_keyspace_gc_safe_point_metrics(&reported_labels);

        assert!(metric.remove_label_values(&[label_value]).is_err());
        assert!(reported_labels.lock().unwrap().is_empty());
    }

    #[test]
    fn test_aggregate_keyspace_storage_size_metrics() {
        let region_metrics = [
            RegionStorageSizeMetric {
                keyspace_id: 7,
                values: StorageSizeMetricValues {
                    used_standard: 10,
                    used_ia: 5,
                    tiflash_used_standard: 3,
                },
            },
            RegionStorageSizeMetric {
                keyspace_id: 7,
                values: StorageSizeMetricValues {
                    used_standard: 8,
                    used_ia: 0,
                    tiflash_used_standard: 2,
                },
            },
            RegionStorageSizeMetric {
                keyspace_id: 9,
                values: StorageSizeMetricValues {
                    used_standard: 0,
                    used_ia: 11,
                    tiflash_used_standard: 0,
                },
            },
        ];

        let aggregated = aggregate_keyspace_storage_size_metrics(region_metrics.iter());
        assert_eq!(
            aggregated.get(&7),
            Some(&StorageSizeMetricValues {
                used_standard: 18,
                used_ia: 5,
                tiflash_used_standard: 5,
            })
        );
        assert_eq!(
            aggregated.get(&9),
            Some(&StorageSizeMetricValues {
                used_standard: 0,
                used_ia: 11,
                tiflash_used_standard: 0,
            })
        );
    }

    #[test]
    fn test_incremental_keyspace_storage_size_metrics_match_full_aggregation() {
        let region_metrics = [
            RegionStorageSizeMetric {
                keyspace_id: 7,
                values: StorageSizeMetricValues {
                    used_standard: 10,
                    used_ia: 5,
                    tiflash_used_standard: 3,
                },
            },
            RegionStorageSizeMetric {
                keyspace_id: 7,
                values: StorageSizeMetricValues {
                    used_standard: 8,
                    used_ia: 0,
                    tiflash_used_standard: 2,
                },
            },
            RegionStorageSizeMetric {
                keyspace_id: 9,
                values: StorageSizeMetricValues {
                    used_standard: 0,
                    used_ia: 11,
                    tiflash_used_standard: 0,
                },
            },
        ];
        let expected = aggregate_keyspace_storage_size_metrics(region_metrics.iter());

        let mut aggregated_metrics = HashMap::<u32, StorageSizeMetricValues>::default();
        for region_metric in &region_metrics {
            add_keyspace_storage_size_metric(
                &mut aggregated_metrics,
                region_metric.keyspace_id,
                &region_metric.values,
            );
        }

        assert_eq!(aggregated_metrics, expected);
    }

    #[test]
    fn test_incremental_keyspace_storage_size_metrics_remove_last_region() {
        let values = StorageSizeMetricValues {
            used_standard: 10,
            used_ia: 0,
            tiflash_used_standard: 0,
        };
        let mut aggregated_metrics = HashMap::<u32, StorageSizeMetricValues>::default();

        add_keyspace_storage_size_metric(&mut aggregated_metrics, 7, &values);
        assert_eq!(aggregated_metrics.get(&7), Some(&values));

        subtract_keyspace_storage_size_metric(&mut aggregated_metrics, 7, &values);
        assert!(!aggregated_metrics.contains_key(&7));
    }

    #[test]
    fn test_apply_keyspace_storage_size_metric_uses_dedicated_metric() {
        let keyspace_id = 700_001;
        let values = StorageSizeMetricValues {
            used_standard: 123,
            used_ia: 45,
            tiflash_used_standard: 67,
        };

        PdRunner::apply_keyspace_storage_size_metric_values(
            keyspace_id,
            &StorageSizeMetricValues::default(),
        );
        PdRunner::apply_keyspace_storage_size_metric_values(keyspace_id, &values);

        assert_eq!(
            keyspace_size_gauge_vec()
                .with_label_values(&["used", "700001", "standard"])
                .get(),
            123
        );
        assert_eq!(
            keyspace_size_gauge_vec()
                .with_label_values(&["used", "700001", "ia"])
                .get(),
            45
        );
        assert_eq!(
            keyspace_size_gauge_vec()
                .with_label_values(&["tiflash_used", "700001", ""])
                .get(),
            67
        );

        PdRunner::apply_keyspace_storage_size_metric_values(
            keyspace_id,
            &StorageSizeMetricValues::default(),
        );
    }
}
