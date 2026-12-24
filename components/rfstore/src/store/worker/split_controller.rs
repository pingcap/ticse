// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{
    cmp::{Ordering, Reverse},
    collections::{BinaryHeap, HashSet, VecDeque},
    num::NonZeroU64,
    sync::{Arc, Mutex, mpsc::Receiver},
    time::Duration,
};

use collections::{HashMap, HashMapEntry};
use kvproto::kvrpcpb::KeyRange;
use raftstore::store::{
    ReadStats, RegionInfo, RegionPeerId, SplitConfig, SplitConfigChange, SplitConfigManager,
    metrics::{
        LOAD_BASE_SPLIT_EVENT, LOAD_BASE_SPLIT_REGION_LOAD_VEC, LOAD_BASE_SPLIT_SAMPLE_VEC,
        QUERY_REGION_VEC,
    },
    util::build_key_range,
};
use rand::seq::SliceRandom;
use resource_metering::{RawRecords, ReadCpuTag, is_raw_point_range};
use tikv_util::{
    config::Tracker,
    info,
    metrics::ThreadInfoStatistics,
    sys::thread::{GRPC_SERVER_THREAD, UNIFIED_READ_POOL_THREAD, matches_thread_name_prefix},
    time::Instant,
    warn,
};
use txn_types::Key;

use crate::store::{SplitValidator, read::ReadDelegate};

pub const TOP_N: usize = 10;
const MAX_CPU_TOP_FALLBACK_SUPPRESSIONS_PER_PEER: usize = 8;

// rand 0.8 puts the random selection at the tail of the buffer.
fn sample<T>(sample_num: usize, mut ranges: Vec<T>) -> Vec<T> {
    if ranges.len() > sample_num {
        ranges.partial_shuffle(&mut rand::thread_rng(), sample_num);
        return ranges.split_off(ranges.len() - sample_num);
    }
    ranges
}

pub struct Sample {
    pub key: Key,
    // left means the number of key ranges located on the sample's left.
    pub left: usize,
    // contained means the number of key ranges the sample locates inside.
    pub contained: usize,
    // right means the number of key ranges located on the sample's right.
    pub right: usize,
}

impl Sample {
    fn new(encoded_key: &[u8]) -> Sample {
        let key = Key::from_encoded_slice(encoded_key);
        if let Err(err) = key.to_raw() {
            warn!("unencoded key in sample";
                "key" => log_wrappers::Value::key(encoded_key),
                "error" => ?err
            );
        }
        Sample {
            key,
            left: 0,
            contained: 0,
            right: 0,
        }
    }
}

struct Samples(Vec<Sample>);

impl Samples {
    // evaluate the samples according to the given key range, it will update the
    // sample's left, right and contained counter.
    fn evaluate(&mut self, key_range: &KeyRange) {
        for sample in self.0.iter_mut() {
            let order_start = if key_range.start_key.is_empty() {
                Ordering::Greater
            } else {
                sample.key.as_encoded().cmp(&key_range.start_key)
            };

            let order_end = if key_range.end_key.is_empty() {
                Ordering::Less
            } else {
                sample.key.as_encoded().cmp(&key_range.end_key)
            };

            if order_start == Ordering::Greater && order_end == Ordering::Less {
                sample.contained += 1;
            } else if order_start != Ordering::Greater {
                sample.right += 1;
            } else {
                sample.left += 1;
            }
        }
    }

    // split the keys with the given split config and sampled data.
    fn split_key(&self, split_balance_score: f64, split_contained_score: f64) -> Key {
        let mut best_index: i32 = -1;
        let mut best_score = 2.0;
        for (index, sample) in self.0.iter().enumerate() {
            if sample.key.is_empty() {
                continue;
            }
            let evaluated_key_num_lr = sample.left + sample.right;
            if evaluated_key_num_lr == 0 {
                LOAD_BASE_SPLIT_EVENT.no_enough_lr_key.inc();
                continue;
            }
            let evaluated_key_num = (sample.contained + evaluated_key_num_lr) as f64;

            // The balance score is the difference in the number of requested keys between
            // the left and right of a sample key. The smaller the balance
            // score, the more balanced the load will be after this splitting.
            let balance_score =
                (sample.left as f64 - sample.right as f64).abs() / evaluated_key_num_lr as f64;
            LOAD_BASE_SPLIT_SAMPLE_VEC
                .with_label_values(&["balance_score"])
                .observe(balance_score);
            let contained_score = sample.contained as f64 / evaluated_key_num;
            let final_score = balance_score + contained_score;
            if balance_score >= split_balance_score {
                LOAD_BASE_SPLIT_EVENT.no_balance_key.inc();
                continue;
            }

            // The contained score is the ratio of a sample key that are contained in the
            // requested key. The larger the contained score, the more RPCs the
            // cluster will receive after this splitting.
            LOAD_BASE_SPLIT_SAMPLE_VEC
                .with_label_values(&["contained_score"])
                .observe(contained_score);
            if contained_score >= split_contained_score {
                LOAD_BASE_SPLIT_EVENT.no_uncross_key.inc();
                continue;
            }

            // We try to find a split key that has the smallest balance score and the
            // smallest contained score to make the splitting keep the load
            // balanced while not increasing too many RPCs.
            if final_score < best_score {
                best_index = index as i32;
                best_score = final_score;
            }
        }
        if best_index >= 0 {
            return self.0[best_index as usize].key.clone();
        }
        Key::from_encoded(vec![])
    }
}

impl Samples {
    fn from_ranges<'a>(ranges: impl IntoIterator<Item = &'a KeyRange>) -> Self {
        let keys: HashSet<_> = ranges
            .into_iter()
            .flat_map(|range| [&range.start_key, &range.end_key])
            .collect();
        Self(keys.into_iter().map(|key| Sample::new(key)).collect())
    }
}

#[derive(Debug, PartialEq, PartialOrd, Copy, Clone, Default)]
pub struct CpuUsage(pub(super) f64);

#[derive(Debug, PartialEq, PartialOrd, Copy, Clone, Default)]
struct ThreadUsage(f64);

/// A split candidate attributed to the local peer that served the load.
pub struct SplitInfo {
    pub peer: RegionPeerId,
    pub target: SplitTarget,
}

/// Either a split key or raw bounds to search for an approximate split key.
pub enum SplitTarget {
    Key(Key),
    KeyRange(KeyRange),
}

impl SplitInfo {
    pub(crate) fn is_split_key(&self) -> bool {
        matches!(self.target, SplitTarget::Key(_))
    }
}

pub struct Recorder {
    pub detect_times: usize,
    pub key_ranges: VecDeque<Vec<KeyRange>>,
    pub last_update_time: Instant,
    total_ranges: usize,
    cpu_busy_rounds: usize,
}

impl Recorder {
    fn new(detect_times: u64) -> Self {
        Self {
            detect_times: detect_times as usize,
            key_ranges: VecDeque::new(),
            last_update_time: Instant::now_coarse(),
            total_ranges: 0,
            cpu_busy_rounds: 0,
        }
    }

    fn record(&mut self, key_ranges: Vec<KeyRange>, sample_threshold: usize) {
        self.total_ranges += key_ranges.len();
        self.key_ranges.push_back(key_ranges);
        while self.key_ranges.len() > self.detect_times
            && self
                .total_ranges
                .saturating_sub(self.key_ranges.front().map_or(0, Vec::len))
                >= sample_threshold
        {
            self.total_ranges -= self.key_ranges.pop_front().unwrap().len();
        }
    }

    fn is_ready(&self) -> bool {
        self.key_ranges.len() >= self.detect_times
    }

    // collect the split keys from the recorded key_ranges.
    // This will start a second-level sampling on the previous sampled key ranges,
    // evaluate the samples according to the given key range, and compute the split
    // keys finally.
    fn collect(&self, config: &SplitConfig) -> Key {
        let recorded_key_ranges = self.key_ranges.iter().flatten();
        let ranges = sample(config.sample_num, recorded_key_ranges.clone().collect());
        let mut samples = Samples::from_ranges(ranges);
        // Because we need to observe the number of `no_enough_key` of all the actual
        // keys, so we do this check after the samples are calculated.
        if self.total_ranges < config.sample_threshold as usize {
            LOAD_BASE_SPLIT_EVENT
                .no_enough_sampled_key
                .inc_by(samples.0.len() as u64);
            return Key::from_encoded(vec![]);
        }
        recorded_key_ranges.for_each(|key_range| {
            samples.evaluate(key_range);
        });
        samples.split_key(config.split_balance_score, config.split_contained_score)
    }
}

struct CpuTopFallbackSuppressionEntry {
    start_key: Vec<u8>,
    end_key: Vec<u8>,
    dispatched_at: Instant,
}

/// The latest unified read pool thread count, shared between the read pool
/// config worker and [`AutoSplitController`].
///
/// Publishing overwrites the previous value and never fails, so the split
/// controller always observes the latest size, unlike a bounded notification
/// channel that drops sizes when it is full. The version counts every size
/// change so the controller also notices intermediate sizes that end at the
/// value it last observed.
#[derive(Clone)]
pub struct UnifiedReadPoolSize {
    state: Arc<Mutex<UnifiedReadPoolSizeState>>,
}

#[derive(Clone, Copy)]
struct UnifiedReadPoolSizeState {
    thread_count: usize,
    version: u64,
}

impl UnifiedReadPoolSize {
    pub fn new(thread_count: usize) -> Self {
        Self {
            state: Arc::new(Mutex::new(UnifiedReadPoolSizeState {
                thread_count,
                version: 0,
            })),
        }
    }

    /// Records the current thread count. Republishing the same count is not a
    /// change and keeps the version.
    pub fn publish(&self, thread_count: usize) {
        let mut state = self.state.lock().unwrap();
        if state.thread_count != thread_count {
            state.thread_count = thread_count;
            state.version += 1;
        }
    }

    pub fn thread_count(&self) -> usize {
        self.state.lock().unwrap().thread_count
    }

    fn load(&self) -> UnifiedReadPoolSizeState {
        *self.state.lock().unwrap()
    }
}

pub struct AutoSplitController {
    // Sample history belongs to a local peer, even if its Region ID is reused.
    pub recorders: HashMap<RegionPeerId, Recorder>,
    // Cooldowns outlive dropped recorders, but do not carry over to replacement peers.
    cpu_top_fallback_suppressions: HashMap<RegionPeerId, Vec<CpuTopFallbackSuppressionEntry>>,
    pub cfg: SplitConfig,
    cfg_tracker: Tracker<SplitConfig>,
    // Thread-related info
    max_grpc_thread_count: usize,
    max_unified_read_pool_thread_count: usize,
    unified_read_pool_size: Option<UnifiedReadPoolSize>,
    // The `unified_read_pool_size` version that
    // `max_unified_read_pool_thread_count` reflects.
    unified_read_pool_size_version: u64,
    grpc_thread_usage_vec: Vec<ThreadUsage>,
}

type RegionCpu = (CpuUsage, Option<KeyRange>, CpuUsage);
type RegionWindow = (Option<NonZeroU64>, RegionInfo);

fn read_rates(
    windows: &[RegionWindow],
    source_intervals: &HashMap<NonZeroU64, Duration>,
) -> (usize, usize) {
    let normalize = RegionInfo::normalize_per_second;
    let mut qps = 0;
    let mut bytes = 0usize;
    let mut samples_by_source = HashMap::<_, (u128, u128)>::default();
    for (source_id, region) in windows {
        if let Some(source_id) = source_id {
            let queries = region.query_stats.get_read_query_num() as u128;
            let read_bytes = region.flow.read_bytes as u128;
            if windows.len() == 1 {
                let interval = source_intervals[source_id];
                return (
                    normalize(queries, interval),
                    normalize(read_bytes, interval),
                );
            }
            let (total_queries, total_bytes) = samples_by_source.entry(source_id).or_default();
            *total_queries += queries;
            *total_bytes += read_bytes;
        } else {
            qps += region.get_read_qps();
            bytes = bytes.saturating_add(region.get_read_bytes_per_sec());
        }
    }
    for (source_id, (queries, read_bytes)) in samples_by_source {
        let interval = source_intervals[source_id];
        qps += normalize(queries, interval);
        bytes = bytes.saturating_add(normalize(read_bytes, interval));
    }
    (qps, bytes)
}

impl AutoSplitController {
    pub fn new(
        config_manager: SplitConfigManager,
        max_grpc_thread_count: usize,
        max_unified_read_pool_thread_count: usize,
        unified_read_pool_size: Option<UnifiedReadPoolSize>,
    ) -> AutoSplitController {
        AutoSplitController {
            recorders: HashMap::default(),
            cpu_top_fallback_suppressions: HashMap::default(),
            cfg: config_manager.value().clone(),
            cfg_tracker: config_manager.0.clone().tracker("split_hub".to_owned()),
            max_grpc_thread_count,
            max_unified_read_pool_thread_count,
            unified_read_pool_size,
            // Start before any publish so sizes published before this
            // controller exists still take effect.
            unified_read_pool_size_version: 0,
            grpc_thread_usage_vec: vec![],
        }
    }

    fn update_grpc_thread_usage(&mut self, grpc_thread_usage: ThreadUsage) {
        self.grpc_thread_usage_vec.push(grpc_thread_usage);
        let length = self.grpc_thread_usage_vec.len();
        let detect_times = self.cfg.detect_times as usize;
        // Only keep the last `self.cfg.detect_times` elements.
        if length > detect_times {
            self.grpc_thread_usage_vec.drain(..length - detect_times);
        }
    }

    fn get_avg_grpc_thread_usage(&self) -> ThreadUsage {
        let length = self.grpc_thread_usage_vec.len();
        if length == 0 {
            return ThreadUsage(0.0);
        }
        let sum = self.grpc_thread_usage_vec.iter().map(|x| x.0).sum::<f64>();
        ThreadUsage(sum / length as f64)
    }

    fn should_check_region_cpu(&self) -> bool {
        self.cfg.region_cpu_overload_threshold_ratio > 0.0
    }

    fn is_grpc_poll_busy(&self, avg_grpc_thread_usage: ThreadUsage) -> bool {
        fail::fail_point!("mock_grpc_poll_is_not_busy", |_| { false });
        if self.max_grpc_thread_count == 0 {
            return false;
        }
        if self.cfg.grpc_thread_cpu_overload_threshold_ratio <= 0.0 {
            return true;
        }
        avg_grpc_thread_usage.0
            >= self.max_grpc_thread_count as f64 * self.cfg.grpc_thread_cpu_overload_threshold_ratio
    }

    fn is_unified_read_pool_busy(&self, unified_read_pool_thread_usage: ThreadUsage) -> bool {
        fail::fail_point!("mock_unified_read_pool_is_busy", |_| { true });
        // Threshold is thread_count * ratio, not the effective global read CPU
        // budget (`max_read_cpu_ratio`). A quota-limited store can stay below
        // this line so CPU fallback never fires; QPS/byte split is independent.
        if self.max_unified_read_pool_thread_count == 0 {
            return false;
        }
        let unified_read_pool_cpu_overload_threshold = self.max_unified_read_pool_thread_count
            as f64
            * self
                .cfg
                .unified_read_pool_thread_cpu_overload_threshold_ratio;
        unified_read_pool_thread_usage.0 > 0.0
            && unified_read_pool_thread_usage.0 >= unified_read_pool_cpu_overload_threshold
    }

    fn is_region_busy(
        &self,
        unified_read_pool_thread_usage: ThreadUsage,
        region_cpu_usage: CpuUsage,
    ) -> bool {
        fail::fail_point!("mock_region_is_busy", |_| { true });
        if unified_read_pool_thread_usage.0 <= 0.0 || !self.should_check_region_cpu() {
            return false;
        }
        region_cpu_usage.0 / unified_read_pool_thread_usage.0
            >= self.cfg.region_cpu_overload_threshold_ratio
    }

    /// Returns whether this exact peer and range pair is cooling down.
    fn should_suppress_cpu_top_fallback(
        &self,
        peer: RegionPeerId,
        hottest_key_range: &KeyRange,
    ) -> bool {
        self.cpu_top_fallback_suppressions
            .get(&peer)
            .is_some_and(|entries| {
                entries.iter().any(|entry| {
                    entry.start_key == hottest_key_range.start_key
                        && entry.end_key == hottest_key_range.end_key
                })
            })
    }

    /// Records a dispatch after candidate selection has filtered active
    /// repeats.
    fn record_cpu_top_fallback(&mut self, peer: RegionPeerId, hottest_key_range: &KeyRange) {
        let entries = self.cpu_top_fallback_suppressions.entry(peer).or_default();
        if entries.len() == MAX_CPU_TOP_FALLBACK_SUPPRESSIONS_PER_PEER {
            entries.remove(0);
        }
        entries.push(CpuTopFallbackSuppressionEntry {
            start_key: hottest_key_range.start_key.clone(),
            end_key: hottest_key_range.end_key.clone(),
            dispatched_at: Instant::now_coarse(),
        });
    }

    // Group read statistics from different threads by local peer.
    fn collect_read_stats(
        ctx: &mut AutoSplitControllerContext,
        read_stats_receiver: &Receiver<ReadStats>,
        source_intervals: &mut HashMap<NonZeroU64, Duration>,
    ) -> HashMap<RegionPeerId, Vec<RegionWindow>> {
        let read_stats_vec = ctx.batch_recv_read_stats(read_stats_receiver);
        let mut region_infos_map = HashMap::default();
        for read_stats in read_stats_vec.drain(..) {
            if let Some(source_id) = read_stats.source_id {
                *source_intervals.entry(source_id).or_default() += read_stats.report_interval;
            }
            for (peer, region_info) in read_stats.region_infos {
                let region_infos = region_infos_map
                    .entry(peer)
                    .or_insert_with(|| Vec::with_capacity(1));
                region_infos.push((read_stats.source_id, region_info));
            }
        }
        region_infos_map
    }

    // Aggregate each span across windows and resource groups before ranking it.
    pub(super) fn collect_cpu_stats<'c>(
        &self,
        ctx: &'c mut AutoSplitControllerContext,
        receiver: &Receiver<Arc<RawRecords>>,
    ) -> &'c HashMap<RegionPeerId, RegionCpu> {
        ctx.cpu_stats_vec.clear();
        ctx.region_cpu_map.clear();
        if !self.should_check_region_cpu() {
            while receiver.try_recv().is_ok() {}
            return &ctx.region_cpu_map;
        }
        ctx.cpu_stats_vec
            .extend(receiver.try_iter().take(ctx.batch_recv_len));
        let readers = ctx.readers.pin();
        let mut span_cpu = HashMap::<_, f64>::default();
        let mut interval_ms = 0;
        for window in &ctx.cpu_stats_vec {
            interval_ms += window.duration.as_millis();
            for (tag, record) in &window.records {
                let peer = RegionPeerId::new(tag.region_id(), tag.peer_id());
                let read_tag = tag.read_cpu_tag();
                if matches!(read_tag, ReadCpuTag::Excluded)
                    || tag.store_id() != ctx.store_id
                    || readers
                        .get(&peer.region_id)
                        .is_none_or(|r| r.peer_id != peer.peer_id)
                {
                    continue;
                }
                let cpu_ms = f64::from(record.unified_read_cpu_time);
                let (region_cpu, ..) = ctx.region_cpu_map.entry(peer).or_default();
                region_cpu.0 += cpu_ms;
                let ReadCpuTag::Span(start, end) = read_tag else {
                    continue;
                };
                if !is_raw_point_range(start, end) {
                    *span_cpu
                        .entry((peer, start.as_ref(), end.as_ref()))
                        .or_default() += cpu_ms;
                }
            }
        }
        for ((peer, start, end), cpu_ms) in span_cpu {
            let (_, hottest_range, hottest_cpu) = ctx.region_cpu_map.get_mut(&peer).unwrap();
            if cpu_ms > hottest_cpu.0 {
                *hottest_range = Some(build_key_range(start, end, false));
                hottest_cpu.0 = cpu_ms;
            }
        }
        for (cpu, _, span_cpu) in ctx.region_cpu_map.values_mut() {
            if interval_ms == 0 {
                *cpu = CpuUsage(0.0);
                *span_cpu = CpuUsage(0.0);
            } else {
                cpu.0 /= interval_ms as f64;
                span_cpu.0 /= interval_ms as f64;
            }
        }
        &ctx.region_cpu_map
    }

    fn collect_thread_usage(thread_stats: &ThreadInfoStatistics, name: &str) -> ThreadUsage {
        ThreadUsage(
            thread_stats
                .get_cpu_usages()
                .iter()
                .filter(|(thread_name, _)| matches_thread_name_prefix(thread_name, name))
                .fold(0, |cpu_usage_sum, (_, cpu_usage)| {
                    // `cpu_usage` is in [0, 100].
                    cpu_usage_sum + cpu_usage
                }) as f64
                / 100.0,
        )
    }

    // flush the read stats info into the recorder and check if the region needs to
    // be split according to all the stats info the recorder has collected before.
    pub(crate) fn flush(
        &mut self,
        ctx: &mut AutoSplitControllerContext,
        read_stats_receiver: &Receiver<ReadStats>,
        cpu_stats_receiver: &Receiver<Arc<RawRecords>>,
        thread_stats: &mut ThreadInfoStatistics,
        split_validator: &SplitValidator,
    ) -> (Vec<usize>, Vec<SplitInfo>) {
        if !self.cfg.enable_load_based_split {
            return self.flush_with_thread_usage(
                ctx,
                read_stats_receiver,
                cpu_stats_receiver,
                split_validator,
                ThreadUsage::default(),
                ThreadUsage::default(),
            );
        }

        thread_stats.record();
        let grpc_thread_usage = Self::collect_thread_usage(thread_stats, GRPC_SERVER_THREAD);
        let unified_read_pool_thread_usage =
            Self::collect_thread_usage(thread_stats, UNIFIED_READ_POOL_THREAD);
        self.flush_with_thread_usage(
            ctx,
            read_stats_receiver,
            cpu_stats_receiver,
            split_validator,
            grpc_thread_usage,
            unified_read_pool_thread_usage,
        )
    }

    fn flush_with_thread_usage(
        &mut self,
        ctx: &mut AutoSplitControllerContext,
        read_stats_receiver: &Receiver<ReadStats>,
        cpu_stats_receiver: &Receiver<Arc<RawRecords>>,
        split_validator: &SplitValidator,
        grpc_thread_usage: ThreadUsage,
        unified_read_pool_thread_usage: ThreadUsage,
    ) -> (Vec<usize>, Vec<SplitInfo>) {
        if !self.cfg.enable_load_based_split {
            self.reset_stats();
            ctx.discard_pending_stats(read_stats_receiver, cpu_stats_receiver);
            return (vec![], vec![]);
        }
        let mut top_cpu_usage = vec![];
        let mut top_qps: BinaryHeap<Reverse<usize>> = BinaryHeap::with_capacity(TOP_N);
        let mut source_intervals = HashMap::default();
        let mut region_infos_map =
            Self::collect_read_stats(ctx, read_stats_receiver, &mut source_intervals);
        let region_cpu_map = self.collect_cpu_stats(ctx, cpu_stats_receiver);
        // Update first before calculating the latest average gRPC poll CPU usage.
        self.update_grpc_thread_usage(grpc_thread_usage);
        let avg_grpc_thread_usage = self.get_avg_grpc_thread_usage();
        let (is_grpc_poll_busy, is_unified_read_pool_busy) = (
            self.is_grpc_poll_busy(avg_grpc_thread_usage),
            self.is_unified_read_pool_busy(unified_read_pool_thread_usage),
        );
        let mut split_infos = vec![];
        let region_cpu_histogram =
            LOAD_BASE_SPLIT_REGION_LOAD_VEC.with_label_values(&["cpu_millicores"]);
        for (&peer, (cpu, ..)) in region_cpu_map {
            if !split_validator.is_disabled(peer.region_id) {
                region_cpu_histogram.observe(cpu.0 * 1000.0);
            }
            // A CPU-only peer enters evaluation only when its own load qualifies.
            if is_unified_read_pool_busy
                && self.is_region_busy(unified_read_pool_thread_usage, *cpu)
            {
                region_infos_map.entry(peer).or_default();
            }
        }
        region_infos_map.retain(|peer, _| !split_validator.is_disabled(peer.region_id));
        // A skipped tick breaks the CPU streak without refreshing read history.
        self.recorders.retain(|peer, recorder| {
            if region_infos_map.contains_key(peer) {
                return true;
            }
            recorder.cpu_busy_rounds = 0;
            recorder.total_ranges > 0
        });

        let region_qps_histogram = LOAD_BASE_SPLIT_REGION_LOAD_VEC.with_label_values(&["qps"]);
        let region_bytes_histogram =
            LOAD_BASE_SPLIT_REGION_LOAD_VEC.with_label_values(&["bytes_kib"]);
        let read_query_histogram = QUERY_REGION_VEC.with_label_values(&["read"]);
        for (peer, region_infos) in region_infos_map {
            let (qps, bytes) = read_rates(&region_infos, &source_intervals);
            let had_read_stats = !region_infos.is_empty();
            if had_read_stats {
                region_qps_histogram.observe(qps as f64);
                region_bytes_histogram.observe(bytes as f64 / 1024.0);
                read_query_histogram.observe(qps as f64);
            }
            let cpu_usage = region_cpu_map
                .get(&peer)
                .map_or(CpuUsage(0.0), |(cpu, ..)| *cpu);
            let cpu_busy = is_unified_read_pool_busy
                && self.is_region_busy(unified_read_pool_thread_usage, cpu_usage);
            let span_busy = cpu_busy
                && region_cpu_map
                    .get(&peer)
                    .is_some_and(|(_, range, span_cpu)| {
                        range.is_some()
                            && self.is_region_busy(unified_read_pool_thread_usage, *span_cpu)
                    });
            let qps_exceeded = self.cfg.qps_threshold > 0 && qps >= self.cfg.qps_threshold;
            let byte_exceeded = self.cfg.byte_threshold > 0 && bytes >= self.cfg.byte_threshold;
            if !qps_exceeded && !byte_exceeded && !cpu_busy {
                self.recorders.remove(&peer);
                continue;
            }

            LOAD_BASE_SPLIT_EVENT.load_fit.inc();
            let detect_times = self.cfg.detect_times;
            let recorder = self
                .recorders
                .entry(peer)
                .or_insert_with(|| Recorder::new(detect_times));
            recorder.last_update_time = Instant::now_coarse();
            recorder.cpu_busy_rounds = if span_busy {
                recorder.cpu_busy_rounds + 1
            } else {
                0
            };
            let key_ranges = sample(
                self.cfg.sample_num,
                region_infos
                    .into_iter()
                    .flat_map(|(_, region)| region.key_ranges)
                    .collect(),
            );
            let mut normal_key_failed = false;
            if key_ranges.is_empty() {
                if had_read_stats {
                    LOAD_BASE_SPLIT_EVENT.empty_statistical_key.inc();
                }
            } else {
                top_qps.push(Reverse(qps));
                if top_qps.len() > TOP_N {
                    top_qps.pop();
                }
                recorder.record(key_ranges, self.cfg.sample_threshold as usize);
                if recorder.is_ready() {
                    let key = recorder.collect(&self.cfg);
                    if !key.is_empty() {
                        info!("load base split region";
                            "region_id" => peer.region_id,
                            "qps" => qps,
                            "byte" => bytes,
                            "cpu_usage" => cpu_usage.0,
                            "split_key" => log_wrappers::Value::key(key.as_encoded()),
                        );
                        split_infos.push(SplitInfo {
                            peer,
                            target: SplitTarget::Key(key),
                        });
                        LOAD_BASE_SPLIT_EVENT.ready_to_split.inc();
                        self.recorders.remove(&peer);
                        continue;
                    }
                    normal_key_failed = true;
                    LOAD_BASE_SPLIT_EVENT.normal_key_failed.inc();
                    if !is_unified_read_pool_busy {
                        LOAD_BASE_SPLIT_EVENT.cpu_fallback_unified_not_busy.inc();
                    } else if !cpu_busy {
                        LOAD_BASE_SPLIT_EVENT.cpu_fallback_region_not_busy.inc();
                    }
                } else {
                    LOAD_BASE_SPLIT_EVENT.not_ready_to_split.inc();
                }
            }
            if (cpu_busy && normal_key_failed)
                || (span_busy && recorder.cpu_busy_rounds >= recorder.detect_times)
            {
                LOAD_BASE_SPLIT_EVENT.cpu_load_fit.inc();
                if is_grpc_poll_busy {
                    LOAD_BASE_SPLIT_EVENT.cpu_fallback_grpc_busy.inc();
                }
                top_cpu_usage.push(peer);
            }
        }

        let now = Instant::now_coarse();
        let cooldown = Duration::from_secs(2 * self.cfg.detect_times);
        self.cpu_top_fallback_suppressions.retain(|_, entries| {
            entries.retain(|entry| now.saturating_duration_since(entry.dispatched_at) < cooldown);
            !entries.is_empty()
        });

        if !top_cpu_usage.is_empty() {
            if is_grpc_poll_busy {
                LOAD_BASE_SPLIT_EVENT.unable_to_split_cpu_top.inc();
                for peer in top_cpu_usage {
                    if let HashMapEntry::Occupied(mut entry) = self.recorders.entry(peer) {
                        let recorder = entry.get_mut();
                        recorder.cpu_busy_rounds = 0;
                        if recorder.total_ranges == 0 {
                            entry.remove();
                        }
                    }
                }
            } else {
                let cpu_for =
                    |peer: &RegionPeerId| region_cpu_map.get(peer).map_or(0.0, |entry| entry.0.0);
                top_cpu_usage.sort_unstable_by(|a, b| cpu_for(b).total_cmp(&cpu_for(a)));
                let candidate = top_cpu_usage.iter().find_map(|&peer| {
                    let Some((_, Some(key_range), span_cpu)) = region_cpu_map.get(&peer) else {
                        LOAD_BASE_SPLIT_EVENT.empty_hottest_key_range.inc();
                        return None;
                    };
                    if !self.is_region_busy(unified_read_pool_thread_usage, *span_cpu) {
                        LOAD_BASE_SPLIT_EVENT.cpu_fallback_region_not_busy.inc();
                    } else if self.should_suppress_cpu_top_fallback(peer, key_range) {
                        LOAD_BASE_SPLIT_EVENT
                            .cpu_top_fallback_suppressed_repeat
                            .inc();
                    } else {
                        return Some((peer, key_range));
                    }
                    None
                });
                if let Some((peer, key_range)) = candidate {
                    self.record_cpu_top_fallback(peer, key_range);
                    self.recorders.remove(&peer);
                    split_infos.push(SplitInfo {
                        peer,
                        target: SplitTarget::KeyRange(key_range.clone()),
                    });
                    LOAD_BASE_SPLIT_EVENT.ready_to_split_cpu_top.inc();
                    info!("load base split CPU range"; "region_id" => peer.region_id);
                }
            }
        }
        let mut top_vec: Vec<_> = top_qps.into_vec();
        top_vec.sort_unstable();
        (top_vec.iter().map(|r| r.0).collect(), split_infos)
    }

    fn reset_stats(&mut self) {
        self.recorders.clear();
        self.cpu_top_fallback_suppressions.clear();
        self.grpc_thread_usage_vec.clear();
    }

    pub fn clear(&mut self) {
        // Recorders that haven't been updated for `detect_times * 2` seconds are
        // considered stale and dropped. The unit is elapsed seconds, not
        // check intervals, so the actual staleness threshold also depends on
        // `load_base_split_check_interval`.
        let interval = Duration::from_secs(self.cfg.detect_times.saturating_mul(2));
        self.recorders
            .retain(|_, recorder| recorder.last_update_time.saturating_elapsed() < interval);
    }

    pub fn refresh_and_check_cfg(&mut self) -> SplitConfigChange {
        let mut cfg_change = SplitConfigChange::Noop;
        let incoming = self.cfg_tracker.any_new().map(|cfg| cfg.clone());
        if let Some(incoming) = incoming {
            // Producers may have observed an intermediate configuration even when
            // multiple updates return to the previous value before this tick.
            self.cfg = incoming;
            self.reset_stats();
            cfg_change = SplitConfigChange::ResetStats;
        }
        // Adjust with the size change of the Unified Read Pool.
        if let Some(pool_size) = self.unified_read_pool_size.as_ref() {
            // An intermediate size change invalidates the current CPU interval even
            // if the latest size returns to the previous size.
            let latest = pool_size.load();
            if latest.version != self.unified_read_pool_size_version {
                self.unified_read_pool_size_version = latest.version;
                self.max_unified_read_pool_thread_count = latest.thread_count;
                self.reset_stats();
                cfg_change = SplitConfigChange::ResetStats;
            }
        }
        cfg_change
    }
}

impl Default for AutoSplitController {
    fn default() -> Self {
        Self::new(SplitConfigManager::default(), 0, 0, None)
    }
}

pub struct AutoSplitControllerContext {
    read_stats_vec: Vec<ReadStats>,
    cpu_stats_vec: Vec<Arc<RawRecords>>,
    region_cpu_map: HashMap<RegionPeerId, RegionCpu>,
    batch_recv_len: usize,
    store_id: u64,
    readers: Arc<papaya::HashMap<u64, Arc<ReadDelegate>>>,
    last_gc_time: Instant,
    gc_duration: Duration,
}

impl AutoSplitControllerContext {
    pub fn new(
        batch_recv_len: usize,
        store_id: u64,
        readers: Arc<papaya::HashMap<u64, Arc<ReadDelegate>>>,
    ) -> Self {
        Self {
            read_stats_vec: Vec::new(),
            cpu_stats_vec: Vec::new(),
            region_cpu_map: HashMap::default(),
            batch_recv_len,
            store_id,
            readers,
            last_gc_time: Instant::now_coarse(),
            gc_duration: Duration::from_secs(30),
        }
    }

    /// Drops retained statistics and drains both pending sample channels.
    pub fn discard_pending_stats(
        &mut self,
        read_stats_receiver: &Receiver<ReadStats>,
        cpu_stats_receiver: &Receiver<Arc<RawRecords>>,
    ) {
        self.read_stats_vec.clear();
        self.cpu_stats_vec.clear();
        self.region_cpu_map.clear();
        while read_stats_receiver.try_recv().is_ok() {}
        while cpu_stats_receiver.try_recv().is_ok() {}
    }

    fn batch_recv_read_stats(&mut self, receiver: &Receiver<ReadStats>) -> &mut Vec<ReadStats> {
        self.read_stats_vec.clear();
        self.read_stats_vec
            .extend(receiver.try_iter().take(self.batch_recv_len));
        &mut self.read_stats_vec
    }

    pub fn maybe_gc(&mut self) {
        let now = Instant::now_coarse();
        if now.saturating_duration_since(self.last_gc_time) > self.gc_duration {
            self.read_stats_vec = Vec::new();
            self.cpu_stats_vec = Vec::new();
            self.region_cpu_map = HashMap::default();
            self.last_gc_time = now;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::mpsc::{self, TryRecvError},
        time::Duration,
    };

    use kvproto::pdpb::QueryKind;
    use online_config::{ConfigChange, ConfigManager, ConfigValue};
    use raftstore::store::{
        REGION_CPU_OVERLOAD_THRESHOLD_RATIO, ReadStats, SplitConfig, SplitConfigChange,
        SplitConfigManager, util::build_key_range,
    };
    use rand::Rng;
    use resource_metering::{RawRecord, RawRecords, TagInfos};
    use tikv_util::{config::VersionTrack, metrics::ThreadInfoStatistics};

    use super::*;
    use crate::store::SplitValidator;

    // Matches raftstore's DEFAULT_SAMPLE_NUM.
    const DEFAULT_SAMPLE_NUM: usize = 20;

    enum Position {
        Left,
        Right,
        Contained,
    }

    impl Sample {
        fn num(&self, pos: Position) -> usize {
            match pos {
                Position::Left => self.left,
                Position::Right => self.right,
                Position::Contained => self.contained,
            }
        }
    }

    struct SampleCase {
        key: Vec<u8>,
    }

    impl SampleCase {
        fn sample_key(&self, start_key: &[u8], end_key: &[u8], pos: Position) {
            let mut samples = Samples(vec![Sample::new(&self.key)]);
            let key_range = build_key_range(start_key, end_key, false);
            samples.evaluate(&key_range);
            assert_eq!(
                samples.0[0].num(pos),
                1,
                "start_key is {:?}, end_key is {:?}",
                String::from_utf8(Vec::from(start_key)).unwrap(),
                String::from_utf8(Vec::from(end_key)).unwrap()
            );
        }
    }

    fn gen_read_stats(region_id: u64, key_ranges: Vec<KeyRange>) -> ReadStats {
        let mut qps_stats = ReadStats::default();
        qps_stats.add_sampled_queries(
            RegionPeerId::new(region_id, region_id),
            QueryKind::Get,
            key_ranges.into_iter(),
            |range| range,
        );
        qps_stats
    }

    fn new_auto_split_controller_ctx(
        read_stats: Vec<ReadStats>,
        cpu_stats: Vec<Arc<RawRecords>>,
    ) -> (
        AutoSplitControllerContext,
        Receiver<ReadStats>,
        Receiver<Arc<RawRecords>>,
    ) {
        let len = std::cmp::max(read_stats.len(), cpu_stats.len());
        let (read_stats_sender, read_stats_receiver) = mpsc::sync_channel(len.max(1));
        let (cpu_stats_sender, cpu_stats_receiver) = mpsc::sync_channel(len.max(1));
        let readers = Arc::new(papaya::HashMap::new());
        for window in cpu_stats {
            for tag in window.records.keys() {
                let mut reader = ReadDelegate::mock(tag.region_id());
                reader.peer_id = tag.peer_id();
                readers.pin().insert(tag.region_id(), Arc::new(reader));
            }
            cpu_stats_sender.try_send(window).unwrap();
        }
        for s in read_stats {
            read_stats_sender.try_send(s).unwrap();
        }
        (
            AutoSplitControllerContext::new(len.max(1), 0, readers),
            read_stats_receiver,
            cpu_stats_receiver,
        )
    }

    #[test]
    fn test_read_rates_merge_windows_from_same_source() {
        let peer = RegionPeerId::new(1, 1);
        let window = |source_id, peer, reads| {
            let mut stats = ReadStats::default();
            stats.source_id = source_id;
            stats.add_query_count(peer, QueryKind::Get, reads);
            stats.region_infos.get_mut(&peer).unwrap().flow.read_bytes = reads as usize;
            stats.set_report_interval(Duration::from_secs(1));
            stats
        };
        let source = NonZeroU64::new(1);
        let other_peer = RegionPeerId::new(2, 2);
        for (first, second, expected) in [
            (window(source, peer, 2000), window(source, peer, 2000), 2000),
            (
                window(source, peer, 2000),
                window(NonZeroU64::new(2), peer, 2000),
                4000,
            ),
            (window(None, peer, 2000), window(None, peer, 2000), 4000),
            (
                window(source, peer, 4800),
                window(source, other_peer, 10),
                2400,
            ),
        ] {
            let (mut ctx, rx, _) = new_auto_split_controller_ctx(vec![first, second], vec![]);
            let mut source_intervals = HashMap::default();
            let windows =
                AutoSplitController::collect_read_stats(&mut ctx, &rx, &mut source_intervals);
            assert_eq!(
                read_rates(&windows[&peer], &source_intervals),
                (expected, expected)
            );
        }
    }

    #[test]
    fn test_cpu_only_split_does_not_add_query_ranges() {
        let _guard = crate::store::LOAD_SPLIT_METRIC_TEST_MUTEX
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut hub = AutoSplitController::new(SplitConfigManager::default(), 0, 1, None);
        hub.cfg.enable_load_based_split = true;
        hub.cfg.detect_times = 3;
        let peer = RegionPeerId::new(1, 1);
        let span = build_key_range(b"a", b"z", false);
        let validator = SplitValidator::new();
        let empty_statistical_key = LOAD_BASE_SPLIT_EVENT.empty_statistical_key.get();
        for round in 1..=3 {
            let (mut ctx, read_rx, cpu_rx) = new_auto_split_controller_ctx(
                vec![],
                vec![gen_cpu_stats(1, vec![span.clone()], vec![100])],
            );
            let (_, candidates) = hub.flush_with_thread_usage(
                &mut ctx,
                &read_rx,
                &cpu_rx,
                &validator,
                ThreadUsage(0.0),
                ThreadUsage(1.0),
            );
            if round < 3 {
                assert!(candidates.is_empty());
                assert_eq!(hub.recorders[&peer].cpu_busy_rounds, round);
                assert!(hub.recorders[&peer].key_ranges.is_empty());
            } else {
                assert!(matches!(candidates.as_slice(), [SplitInfo {
                    peer: actual, target: SplitTarget::KeyRange(range)
                }] if *actual == peer && *range == span));
            }
            assert_eq!(
                LOAD_BASE_SPLIT_EVENT.empty_statistical_key.get(),
                empty_statistical_key
            );
        }
    }

    #[test]
    fn test_cpu_only_split_requires_consecutive_busy_ticks() {
        let _guard = crate::store::LOAD_SPLIT_METRIC_TEST_MUTEX
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let peer = RegionPeerId::new(1, 1);
        let span = build_key_range(b"a", b"z", false);
        let validator = SplitValidator::new();
        let flush = |hub: &mut AutoSplitController, span_cpu, pool_usage| {
            let cpu = gen_cpu_stats(peer.region_id, vec![span.clone()], vec![span_cpu]);
            let (mut ctx, read_rx, cpu_rx) = new_auto_split_controller_ctx(vec![], vec![cpu]);
            hub.flush_with_thread_usage(
                &mut ctx,
                &read_rx,
                &cpu_rx,
                &validator,
                ThreadUsage(0.0),
                ThreadUsage(pool_usage),
            )
            .1
        };

        for (span_cpu, pool_usage, disabled) in
            [(10, 1.0, false), (30, 0.3, false), (100, 1.0, true)]
        {
            let mut hub = AutoSplitController::new(SplitConfigManager::default(), 0, 1, None);
            hub.cfg.enable_load_based_split = true;
            hub.cfg.detect_times = 2;
            assert!(flush(&mut hub, 100, 1.0).is_empty());
            assert_eq!(hub.recorders[&peer].cpu_busy_rounds, 1);
            assert_eq!(hub.recorders[&peer].total_ranges, 0);

            if disabled {
                validator.disable(peer.region_id);
            }
            assert!(flush(&mut hub, span_cpu, pool_usage).is_empty());
            assert!(!hub.recorders.contains_key(&peer));
            validator.enable(peer.region_id);

            assert!(flush(&mut hub, 100, 1.0).is_empty());
            assert_eq!(hub.recorders[&peer].cpu_busy_rounds, 1);
            let candidates = flush(&mut hub, 100, 1.0);
            assert!(matches!(candidates.as_slice(), [SplitInfo {
                peer: actual, target: SplitTarget::KeyRange(range)
            }] if *actual == peer && *range == span));
        }
    }

    #[test]
    fn test_cpu_only_region_load_is_observed_when_read_pool_is_idle() {
        let _metric_guard = crate::store::LOAD_SPLIT_METRIC_TEST_MUTEX
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut hub = AutoSplitController::new(SplitConfigManager::default(), 0, 1, None);
        hub.cfg.enable_load_based_split = true;
        hub.cfg.detect_times = 1;
        let span = build_key_range(b"a", b"z", false);
        let (mut ctx, read_rx, cpu_rx) =
            new_auto_split_controller_ctx(vec![], vec![gen_cpu_stats(1, vec![span], vec![30])]);
        let histogram = LOAD_BASE_SPLIT_REGION_LOAD_VEC.with_label_values(&["cpu_millicores"]);
        let count = histogram.get_sample_count();
        let sum = histogram.get_sample_sum();

        let (top_qps, splits) = hub.flush_with_thread_usage(
            &mut ctx,
            &read_rx,
            &cpu_rx,
            &SplitValidator::new(),
            ThreadUsage(0.0),
            ThreadUsage(0.3),
        );

        assert!(histogram.get_sample_count() > count);
        assert!(histogram.get_sample_sum() >= sum + 300.0);
        assert!(top_qps.is_empty());
        assert!(splits.is_empty());
        assert!(hub.recorders.is_empty());
    }

    #[test]
    fn test_point_cpu_only_round_preserves_samples_for_key_split() {
        let mut hub = AutoSplitController::new(SplitConfigManager::default(), 0, 1, None);
        hub.cfg.enable_load_based_split = true;
        hub.cfg.detect_times = 3;
        hub.cfg.sample_threshold = 6;
        let peer = RegionPeerId::new(1, 1);
        let a = Key::from_raw(b"a").into_encoded();
        let b = Key::from_raw(b"b").into_encoded();
        let a_read = build_key_range(&a, &a, false);
        let b_read = build_key_range(&b, &b, false);
        let read_stats = gen_read_stats(1, vec![a_read, b_read]);
        let cpu_stats = gen_cpu_stats(1, vec![build_key_range(b"a", b"a", false)], vec![100]);
        let validator = SplitValidator::new();
        for round in 1..=4 {
            let reads = if round == 3 {
                vec![]
            } else {
                vec![read_stats.clone()]
            };
            let (mut ctx, read_rx, cpu_rx) =
                new_auto_split_controller_ctx(reads, vec![cpu_stats.clone()]);
            let (_, candidates) = hub.flush_with_thread_usage(
                &mut ctx,
                &read_rx,
                &cpu_rx,
                &validator,
                ThreadUsage(0.0),
                ThreadUsage(1.0),
            );
            if round < 4 {
                assert!(candidates.is_empty());
                assert_eq!(hub.recorders[&peer].total_ranges, 2 * round.min(2));
                assert_eq!(hub.recorders[&peer].cpu_busy_rounds, 0);
            } else {
                assert!(matches!(candidates.as_slice(), [SplitInfo {
                    peer: actual, target: SplitTarget::Key(key)
                }] if *actual == peer && *key.as_encoded() == b));
            }
        }
    }

    #[test]
    fn test_busy_grpc_cpu_suppression_preserves_read_samples() {
        let _metric_guard = crate::store::LOAD_SPLIT_METRIC_TEST_MUTEX
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut hub = AutoSplitController::new(SplitConfigManager::default(), 1, 1, None);
        hub.cfg.enable_load_based_split = true;
        hub.cfg.detect_times = 2;
        hub.cfg.sample_threshold = 4;
        hub.cfg.qps_threshold = 2;

        let peer = RegionPeerId::new(1, 1);
        let cpu_only_peer = RegionPeerId::new(2, 2);
        let a = Key::from_raw(b"a").into_encoded();
        let b = Key::from_raw(b"b").into_encoded();
        let mut read_stats = gen_read_stats(
            peer.region_id,
            vec![
                build_key_range(&a, &a, false),
                build_key_range(&b, &b, false),
            ],
        );
        read_stats.set_report_interval(Duration::from_secs(1));
        let span = build_key_range(b"a", b"z", false);
        let peer_cpu = gen_cpu_stats(peer.region_id, vec![span.clone()], vec![100]);
        let other_cpu = gen_cpu_stats(cpu_only_peer.region_id, vec![span], vec![100]);
        let validator = SplitValidator::new();
        let flush = |hub: &mut AutoSplitController, reads, cpus| {
            let (mut ctx, read_rx, cpu_rx) = new_auto_split_controller_ctx(reads, cpus);
            hub.flush_with_thread_usage(
                &mut ctx,
                &read_rx,
                &cpu_rx,
                &validator,
                ThreadUsage(1.0),
                ThreadUsage(1.0),
            )
            .1
        };

        assert!(
            flush(
                &mut hub,
                vec![read_stats.clone()],
                vec![peer_cpu.clone(), other_cpu.clone()],
            )
            .is_empty()
        );
        assert_eq!(hub.recorders[&peer].total_ranges, 2);
        assert_eq!(hub.recorders[&peer].cpu_busy_rounds, 1);
        assert_eq!(hub.recorders[&cpu_only_peer].cpu_busy_rounds, 1);

        let unable_to_split = LOAD_BASE_SPLIT_EVENT.unable_to_split_cpu_top.get();
        let grpc_busy = LOAD_BASE_SPLIT_EVENT.cpu_fallback_grpc_busy.get();
        assert!(flush(&mut hub, vec![], vec![peer_cpu.clone(), other_cpu]).is_empty());
        assert_eq!(
            LOAD_BASE_SPLIT_EVENT.unable_to_split_cpu_top.get(),
            unable_to_split + 1,
        );
        assert_eq!(
            LOAD_BASE_SPLIT_EVENT.cpu_fallback_grpc_busy.get(),
            grpc_busy + 2,
        );
        assert_eq!(hub.recorders[&peer].total_ranges, 2);
        assert_eq!(hub.recorders[&peer].cpu_busy_rounds, 0);
        assert!(!hub.recorders.contains_key(&cpu_only_peer));

        let candidates = flush(&mut hub, vec![read_stats], vec![peer_cpu]);
        assert!(matches!(candidates.as_slice(), [SplitInfo {
            peer: actual, target: SplitTarget::Key(key)
        }] if *actual == peer && *key.as_encoded() == b));
        assert!(!hub.recorders.contains_key(&peer));
    }

    #[test]
    fn test_below_threshold_cpu_only_tick_preserves_read_history() {
        let peer = RegionPeerId::new(1, 1);
        let busy_peer = RegionPeerId::new(2, 2);
        let a = Key::from_raw(b"a").into_encoded();
        let b = Key::from_raw(b"b").into_encoded();
        let mut read_stats = gen_read_stats(
            peer.region_id,
            vec![
                build_key_range(&a, &a, false),
                build_key_range(&b, &b, false),
            ],
        );
        read_stats.set_report_interval(Duration::from_secs(1));
        read_stats
            .region_infos
            .get_mut(&peer)
            .unwrap()
            .flow
            .read_bytes = 100;
        let validator = SplitValidator::new();
        let flush = |hub: &mut AutoSplitController, reads, cpus, pool_usage| {
            let (mut ctx, read_rx, cpu_rx) = new_auto_split_controller_ctx(reads, cpus);
            hub.flush_with_thread_usage(
                &mut ctx,
                &read_rx,
                &cpu_rx,
                &validator,
                ThreadUsage(0.0),
                ThreadUsage(pool_usage),
            )
            .1
        };

        for (qps_threshold, byte_threshold) in [(2, 0), (0, 100)] {
            let mut hub = AutoSplitController::new(SplitConfigManager::default(), 0, 1, None);
            hub.cfg.enable_load_based_split = true;
            hub.cfg.detect_times = 2;
            hub.cfg.sample_threshold = 4;
            hub.cfg.qps_threshold = qps_threshold;
            hub.cfg.byte_threshold = byte_threshold;
            assert!(flush(&mut hub, vec![read_stats.clone()], vec![], 0.0).is_empty());
            let busy_cpu = gen_cpu_stats(
                peer.region_id,
                vec![build_key_range(b"a", b"z", false)],
                vec![100],
            );
            assert!(flush(&mut hub, vec![], vec![busy_cpu], 1.0).is_empty());

            let last_update_time = Instant::now_coarse() - Duration::from_secs(1);
            let recorder = hub.recorders.get_mut(&peer).unwrap();
            assert_eq!(recorder.cpu_busy_rounds, 1);
            assert_eq!(recorder.total_ranges, 2);
            recorder.last_update_time = last_update_time;
            let recorded_ranges = recorder.key_ranges.clone();

            // The two 100ms CPU windows give the peers 10% and 90% of pool CPU.
            let cpu_stats = vec![
                gen_cpu_stats(
                    peer.region_id,
                    vec![build_key_range(b"a", b"a", false)],
                    vec![10],
                ),
                gen_cpu_stats(
                    busy_peer.region_id,
                    vec![build_key_range(b"a", b"z", false)],
                    vec![90],
                ),
            ];
            assert!(flush(&mut hub, vec![], cpu_stats, 0.5).is_empty());
            let recorder = &hub.recorders[&peer];
            assert_eq!(recorder.last_update_time, last_update_time);
            assert_eq!(recorder.key_ranges, recorded_ranges);
            assert_eq!(recorder.total_ranges, 2);
            assert_eq!(recorder.cpu_busy_rounds, 0);
            assert_eq!(hub.recorders[&busy_peer].cpu_busy_rounds, 1);

            let candidates = flush(&mut hub, vec![read_stats.clone()], vec![], 0.0);
            assert!(matches!(candidates.as_slice(), [SplitInfo {
                peer: actual, target: SplitTarget::Key(key)
            }] if *actual == peer && *key.as_encoded() == b));
        }
    }

    #[test]
    fn test_collect_read_stats_uses_sparse_region_capacity() {
        const REPORT_COUNT: usize = 128;

        let read_stats = (1..=REPORT_COUNT)
            .map(|region_id| gen_read_stats(region_id as u64, vec![KeyRange::default()]))
            .collect();
        let (mut ctx, read_stats_receiver, _) = new_auto_split_controller_ctx(read_stats, vec![]);

        let region_infos = AutoSplitController::collect_read_stats(
            &mut ctx,
            &read_stats_receiver,
            &mut HashMap::default(),
        );

        assert_eq!(region_infos.len(), REPORT_COUNT);
        for infos in region_infos.values() {
            assert_eq!(infos.len(), 1);
            assert!(infos.capacity() < REPORT_COUNT);
        }
    }

    fn check_split_key(mode: &[u8], qps_stats: Vec<ReadStats>, split_keys: Vec<&[u8]>) {
        let mode = String::from_utf8(Vec::from(mode)).unwrap();
        let mut hub = AutoSplitController::default();
        hub.cfg.enable_load_based_split = true;
        hub.cfg.qps_threshold = 1;
        hub.cfg.sample_threshold = 0;

        for i in 0..10 {
            let (mut ctx, read_stats_receiver, cpu_stats_receiver) =
                new_auto_split_controller_ctx(qps_stats.clone(), vec![]);
            let (_, split_infos) = hub.flush_with_thread_usage(
                &mut ctx,
                &read_stats_receiver,
                &cpu_stats_receiver,
                &SplitValidator::new(),
                ThreadUsage::default(),
                ThreadUsage::default(),
            );
            if (i + 1) % hub.cfg.detect_times != 0 {
                continue;
            }
            assert_eq!(split_infos.len(), split_keys.len(), "mode: {:?}", mode);
            for obtain in &split_infos {
                let SplitTarget::Key(obtain) = &obtain.target else {
                    panic!("unexpected CPU-range split candidate");
                };
                let mut equal = false;
                for expect in &split_keys {
                    if obtain.as_encoded() == *expect {
                        equal = true;
                        break;
                    }
                }
                assert!(equal, "mode: {:?}", mode);
            }
        }
    }

    fn gen_cpu_stats(
        region_id: u64,
        key_ranges: Vec<KeyRange>,
        cpu_times: Vec<u32>,
    ) -> Arc<RawRecords> {
        let mut raw_records = RawRecords::default();
        raw_records.duration = Duration::from_millis(100);
        for (idx, key_range) in key_ranges.iter().enumerate() {
            let key_range_tag = Arc::new(TagInfos::new(
                0,
                region_id,
                region_id,
                if is_raw_point_range(key_range.get_start_key(), key_range.get_end_key()) {
                    ReadCpuTag::Point
                } else {
                    ReadCpuTag::Span(
                        key_range.start_key.clone().into(),
                        key_range.end_key.clone().into(),
                    )
                },
                Arc::new(vec![]),
            ));
            raw_records.records.insert(
                key_range_tag,
                RawRecord {
                    cpu_time: cpu_times[idx].saturating_mul(2),
                    unified_read_cpu_time: cpu_times[idx],
                    ..Default::default()
                },
            );
        }
        Arc::new(raw_records)
    }

    fn check_cpu_range_split(
        qps_stats: Vec<ReadStats>,
        cpu_stats: Vec<Arc<RawRecords>>,
        expected_key_range: KeyRange,
    ) {
        let mut hub = AutoSplitController::new(SplitConfigManager::default(), 0, 1, None);
        hub.cfg.enable_load_based_split = true;
        hub.cfg.qps_threshold = 1;
        hub.cfg.sample_threshold = 0;

        for tick in 1..=hub.cfg.detect_times {
            let (mut ctx, read_stats_receiver, cpu_stats_receiver) =
                new_auto_split_controller_ctx(qps_stats.clone(), cpu_stats.clone());
            let (_, split_infos) = hub.flush_with_thread_usage(
                &mut ctx,
                &read_stats_receiver,
                &cpu_stats_receiver,
                &SplitValidator::new(),
                ThreadUsage(0.0),
                ThreadUsage(1.0),
            );
            if tick < hub.cfg.detect_times {
                assert!(split_infos.is_empty());
                continue;
            }
            assert_eq!(split_infos.len(), 1);
            match &split_infos[0] {
                SplitInfo {
                    peer,
                    target: SplitTarget::KeyRange(key_range),
                } => {
                    assert_eq!(*peer, RegionPeerId::new(1, 1));
                    assert_eq!(key_range, &expected_key_range);
                }
                SplitInfo {
                    target: SplitTarget::Key(_),
                    ..
                } => panic!("expected CPU-range split candidate"),
            }
        }
    }

    #[test]
    fn test_cpu_top_fallback_cooldown() {
        let _metric_guard = crate::store::LOAD_SPLIT_METRIC_TEST_MUTEX
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let suppressed = &LOAD_BASE_SPLIT_EVENT.cpu_top_fallback_suppressed_repeat;
        let before = suppressed.get();
        let mut cfg = SplitConfigManager::new(Arc::new(VersionTrack::new(SplitConfig {
            enable_load_based_split: true,
            detect_times: 2,
            ..Default::default()
        })));
        let mut hub = AutoSplitController::new(cfg.clone(), 0, 1, None);
        let original = build_key_range(b"a", b"m", false);
        let moved = build_key_range(b"a", b"n", false);
        let hot = [(1, &original, 100)];
        let peer = RegionPeerId::new(1, 1);

        let tick = |hub: &mut AutoSplitController, ranges: &[(u64, &KeyRange, u32)]| {
            let mut read_stats = vec![];
            let mut cpu_stats = vec![];
            for &(region, range, cpu) in ranges {
                read_stats.push(gen_read_stats(region, vec![range.clone()]));
                cpu_stats.push(gen_cpu_stats(region, vec![range.clone()], vec![cpu]));
            }
            let (mut ctx, read_rx, cpu_rx) = new_auto_split_controller_ctx(read_stats, cpu_stats);
            let (_, splits) = hub.flush_with_thread_usage(
                &mut ctx,
                &read_rx,
                &cpu_rx,
                &SplitValidator::new(),
                ThreadUsage(0.0),
                ThreadUsage(1.0),
            );
            hub.clear();
            match splits.as_slice() {
                [] => None,
                [
                    SplitInfo {
                        peer,
                        target: SplitTarget::KeyRange(_),
                    },
                ] => Some(peer.region_id),
                _ => panic!("expected at most one CPU-range fallback candidate"),
            }
        };
        let detect = |hub: &mut AutoSplitController, ranges: &[(u64, &KeyRange, u32)]| {
            assert!(tick(hub, ranges).is_none());
            tick(hub, ranges)
        };

        assert_eq!(detect(&mut hub, &hot), Some(1));
        assert_eq!(detect(&mut hub, &[hot[0], (2, &original, 90)]), Some(2));
        assert_eq!(suppressed.get(), before + 1);
        assert_eq!(tick(&mut hub, &[(1, &moved, 100)]), Some(1));
        assert!(hub.should_suppress_cpu_top_fallback(peer, &moved));
        assert!(!hub.should_suppress_cpu_top_fallback(RegionPeerId::new(1, 2), &moved));

        assert!(tick(&mut hub, &hot).is_none());
        assert!(hub.recorders.contains_key(&peer));
        assert!(tick(&mut hub, &[(1, &original, 0)]).is_none());
        assert!(!hub.recorders.contains_key(&peer));
        assert!(detect(&mut hub, &hot).is_none());
        assert_eq!(suppressed.get(), before + 2);

        let cooldown = Duration::from_secs(2 * hub.cfg.detect_times);
        hub.cpu_top_fallback_suppressions.get_mut(&peer).unwrap()[0].dispatched_at =
            Instant::now_coarse() - cooldown;
        assert_eq!(tick(&mut hub, &hot), Some(1));

        // Disabling load split clears the cooldown from the latest dispatch.
        assert!(hub.should_suppress_cpu_top_fallback(peer, &original));
        dispatch_split_cfg_change(
            &mut cfg,
            "enable_load_based_split",
            ConfigValue::Bool(false),
        );
        assert_eq!(hub.refresh_and_check_cfg(), SplitConfigChange::ResetStats);
        assert!(!hub.cfg.enable_load_based_split);
        assert!(hub.cpu_top_fallback_suppressions.is_empty());

        dispatch_split_cfg_change(&mut cfg, "enable_load_based_split", ConfigValue::Bool(true));
        assert_eq!(hub.refresh_and_check_cfg(), SplitConfigChange::ResetStats);
        assert_eq!(detect(&mut hub, &hot), Some(1));
    }

    #[test]
    fn test_cpu_top_fallback_reaches_third_peer_despite_failed_hotter_splits() {
        let _metric_guard = crate::store::LOAD_SPLIT_METRIC_TEST_MUTEX
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut hub = AutoSplitController::new(SplitConfigManager::default(), 0, 1, None);
        hub.cfg.enable_load_based_split = true;
        hub.cfg.detect_times = 2;
        let cpu_stats: Vec<_> = [(1, 114), (2, 99), (3, 87)]
            .iter()
            .map(|&(region, cpu)| {
                gen_cpu_stats(region, vec![build_key_range(b"a", b"z", false)], vec![cpu])
            })
            .collect();
        let validator = SplitValidator::new();

        // The first two dispatches find no usable split boundary downstream,
        // so those peers keep reporting the same CPU load and span.
        for expected_region in [None, Some(1), Some(2), Some(3)] {
            let (mut ctx, read_rx, cpu_rx) =
                new_auto_split_controller_ctx(vec![], cpu_stats.clone());
            let (_, splits) = hub.flush_with_thread_usage(
                &mut ctx,
                &read_rx,
                &cpu_rx,
                &validator,
                ThreadUsage(0.0),
                ThreadUsage(1.0),
            );
            match (expected_region, splits.as_slice()) {
                (None, []) => (),
                (
                    Some(region),
                    [
                        SplitInfo {
                            peer,
                            target: SplitTarget::KeyRange(range),
                        },
                    ],
                ) => {
                    assert_eq!(*peer, RegionPeerId::new(region, region));
                    assert_eq!(*range, build_key_range(b"a", b"z", false));
                }
                _ => panic!(
                    "expected CPU-range split for {expected_region:?}, got {} splits",
                    splits.len()
                ),
            }
        }
    }

    #[test]
    fn test_cpu_top_fallback_fifo_and_resets() {
        let mut cfg = SplitConfigManager::default();
        let pool_size = UnifiedReadPoolSize::new(1);
        let mut hub = AutoSplitController::new(cfg.clone(), 0, 1, Some(pool_size.clone()));
        let peer = RegionPeerId::new(1, 1);
        let range = |end| build_key_range(b"a", &[end], false);
        for end in b'b'..=b'j' {
            hub.record_cpu_top_fallback(peer, &range(end));
        }
        let entries = &hub.cpu_top_fallback_suppressions[&peer];
        assert!(entries.iter().map(|entry| entry.end_key[0]).eq(b'c'..=b'j'));

        dispatch_split_cfg_change(&mut cfg, "detect_times", ConfigValue::U64(2));
        assert_eq!(hub.refresh_and_check_cfg(), SplitConfigChange::ResetStats);
        assert!(hub.cpu_top_fallback_suppressions.is_empty());
        hub.record_cpu_top_fallback(peer, &range(b'j'));
        pool_size.publish(2);
        assert_eq!(hub.refresh_and_check_cfg(), SplitConfigChange::ResetStats);
        assert!(hub.cpu_top_fallback_suppressions.is_empty());
    }

    fn dispatch_split_cfg_change(
        split_cfg_manager: &mut SplitConfigManager,
        cfg_name: &str,
        cfg_value: ConfigValue,
    ) {
        let mut config_change = ConfigChange::new();
        config_change.insert(String::from(cfg_name), cfg_value);
        split_cfg_manager.dispatch(config_change).unwrap();
    }

    fn build_key_ranges(start_key: &[u8], end_key: &[u8], num: usize) -> Vec<KeyRange> {
        let mut key_ranges = vec![];
        for _ in 0..num {
            key_ranges.push(build_key_range(start_key, end_key, false));
        }
        key_ranges
    }

    fn check_sample_length(key_ranges: Vec<Vec<KeyRange>>) {
        let all_key_ranges_num = key_ranges.iter().map(Vec::len).sum();
        for sample_num in 0..=DEFAULT_SAMPLE_NUM {
            for _ in 0..10 {
                let sampled_key_ranges = sample(
                    sample_num,
                    key_ranges.clone().into_iter().flatten().collect(),
                );
                assert_eq!(
                    sampled_key_ranges.len(),
                    std::cmp::min(sample_num, all_key_ranges_num)
                );
            }
        }
    }

    #[test]
    fn test_sample() {
        let sc = SampleCase { key: vec![b'c'] };

        // limit scan
        sc.sample_key(b"a", b"b", Position::Left);
        sc.sample_key(b"a", b"c", Position::Left);
        sc.sample_key(b"a", b"d", Position::Contained);
        sc.sample_key(b"c", b"d", Position::Right);
        sc.sample_key(b"d", b"e", Position::Right);

        // point get
        sc.sample_key(b"a", b"a", Position::Left);
        sc.sample_key(b"c", b"c", Position::Right);
        sc.sample_key(b"d", b"d", Position::Right);

        // unlimited scan
        sc.sample_key(b"", b"", Position::Contained);
        sc.sample_key(b"a", b"", Position::Contained);
        sc.sample_key(b"c", b"", Position::Right);
        sc.sample_key(b"d", b"", Position::Right);
        sc.sample_key(b"", b"a", Position::Left);
        sc.sample_key(b"", b"c", Position::Left);
        sc.sample_key(b"", b"d", Position::Contained);
    }

    #[test]
    fn test_recorder() {
        let mut config = SplitConfig::default();
        config.detect_times = 10;
        config.sample_threshold = 20;

        let mut recorder = Recorder::new(config.detect_times);
        for _ in 0..config.detect_times {
            assert!(!recorder.is_ready());
            recorder.record(
                vec![
                    build_key_range(b"a", b"b", false),
                    build_key_range(b"b", b"c", false),
                ],
                config.sample_threshold as usize,
            );
        }
        assert!(recorder.is_ready());
        let key = recorder.collect(&config);
        assert_eq!(key.as_encoded(), b"b" as &[u8]);
    }

    #[test]
    fn test_recorder_reaches_sample_threshold_after_detect_times() {
        let config = SplitConfig {
            sample_num: 20,
            detect_times: 10,
            sample_threshold: 300,
            ..SplitConfig::default()
        };
        let mut recorder = Recorder::new(config.detect_times);
        let a = Key::from_raw(b"a").into_encoded();
        let b = Key::from_raw(b"b").into_encoded();
        let c = Key::from_raw(b"c").into_encoded();
        let ranges: Vec<_> = (0..10)
            .flat_map(|_| {
                [
                    build_key_range(&a, &b, false),
                    build_key_range(&b, &c, false),
                ]
            })
            .collect();
        for round in 1..=15 {
            recorder.record(ranges.clone(), config.sample_threshold as usize);
            assert_eq!(recorder.total_ranges, round * config.sample_num);
            if round < 15 {
                assert!(recorder.collect(&config).is_empty());
            } else {
                assert!(recorder.is_ready());
                assert_eq!(recorder.collect(&config).as_encoded(), &b);
            }
        }
    }

    #[test]
    fn test_byte_hot_split_retains_sparse_scan_samples_until_threshold() {
        let mut hub = AutoSplitController::default();
        hub.cfg.enable_load_based_split = true;
        hub.cfg.detect_times = 10;
        hub.cfg.sample_num = 20;
        hub.cfg.sample_threshold = 100;
        hub.cfg.qps_threshold = 0;
        hub.cfg.byte_threshold = 100;
        let peer = RegionPeerId::new(1, 1);
        let unsplittable_peer = RegionPeerId::new(2, 2);
        let a = Key::from_raw(b"a").into_encoded();
        let b = Key::from_raw(b"b").into_encoded();
        let c = Key::from_raw(b"c").into_encoded();
        let ranges = (0..3)
            .flat_map(|_| {
                [
                    build_key_range(&a, &b, false),
                    build_key_range(&b, &c, false),
                ]
            })
            .collect();
        let unsplittable = vec![build_key_range(&a, &c, false); 6];
        let validator = SplitValidator::new();
        let scan_stats = |peer, ranges: Vec<_>| {
            let mut stats = ReadStats::with_sample_num(hub.cfg.sample_num);
            stats.add_sampled_queries(peer, QueryKind::Scan, ranges.into_iter(), |range| range);
            stats.region_infos.get_mut(&peer).unwrap().flow.read_bytes = 200;
            stats
        };
        let byte_hot = scan_stats(peer, ranges);
        let unsplittable = scan_stats(unsplittable_peer, unsplittable);
        for round in 1..=30 {
            let mut reads = vec![unsplittable.clone()];
            if round <= 17 {
                reads.push(byte_hot.clone());
            }
            let (mut ctx, read_rx, cpu_rx) = new_auto_split_controller_ctx(reads, vec![]);
            let (_, candidates) = hub.flush_with_thread_usage(
                &mut ctx,
                &read_rx,
                &cpu_rx,
                &validator,
                ThreadUsage(0.0),
                ThreadUsage(0.0),
            );
            let retained = hub.recorders[&unsplittable_peer].total_ranges;
            assert_eq!(retained, round.min(17) * 6);
            assert!(retained < hub.cfg.sample_threshold as usize + hub.cfg.sample_num);
            if round == 17 {
                assert!(matches!(candidates.as_slice(), [SplitInfo {
                    peer: actual, target: SplitTarget::Key(key)
                }] if *actual == peer && *key.as_encoded() == b));
            } else {
                assert!(candidates.is_empty());
                if round < 17 {
                    assert_eq!(hub.recorders[&peer].total_ranges, round * 6);
                }
            }
        }
    }

    #[test]
    fn test_clear_removes_stale_recorders() {
        let mut hub = AutoSplitController::default();
        hub.cfg.detect_times = 1;

        let mut stale = Recorder::new(hub.cfg.detect_times);
        stale.last_update_time = Instant::now_coarse() - Duration::from_secs(3);
        hub.recorders.insert(RegionPeerId::new(1, 1), stale);
        hub.recorders
            .insert(RegionPeerId::new(2, 2), Recorder::new(hub.cfg.detect_times));

        hub.clear();

        assert!(!hub.recorders.contains_key(&RegionPeerId::new(1, 1)));
        assert!(hub.recorders.contains_key(&RegionPeerId::new(2, 2)));
    }

    #[test]
    fn test_hub() {
        // raw key mode
        let key_ranges = vec![
            build_key_range(b"a", b"b", false),
            build_key_range(b"b", b"c", false),
        ];
        check_split_key(
            b"raw key",
            vec![gen_read_stats(1, key_ranges.clone())],
            vec![b"b"],
        );

        // encoded key mode
        let key_a = Key::from_raw(b"0080").append_ts(2.into());
        let key_b = Key::from_raw(b"0160").append_ts(2.into());
        let key_c = Key::from_raw(b"0240").append_ts(2.into());
        let encoded_key_ranges = vec![
            build_key_range(key_a.as_encoded(), key_b.as_encoded(), false),
            build_key_range(key_b.as_encoded(), key_c.as_encoded(), false),
        ];
        check_split_key(
            b"encoded key",
            vec![gen_read_stats(1, encoded_key_ranges.clone())],
            vec![key_b.as_encoded()],
        );

        // mix mode
        check_split_key(
            b"mix key",
            vec![
                gen_read_stats(1, key_ranges),
                gen_read_stats(2, encoded_key_ranges),
            ],
            vec![b"b", key_b.as_encoded()],
        );

        // test distribution with contained key
        for _ in 0..100 {
            let key_ranges = vec![
                build_key_range(b"a", b"k", false),
                build_key_range(b"b", b"j", false),
                build_key_range(b"c", b"i", false),
                build_key_range(b"d", b"h", false),
                build_key_range(b"e", b"g", false),
                build_key_range(b"f", b"f", false),
            ];
            check_split_key(
                b"isosceles triangle",
                vec![gen_read_stats(1, key_ranges)],
                vec![],
            );

            let key_ranges = vec![
                build_key_range(b"a", b"f", false),
                build_key_range(b"b", b"g", false),
                build_key_range(b"c", b"h", false),
                build_key_range(b"d", b"i", false),
                build_key_range(b"e", b"j", false),
                build_key_range(b"f", b"k", false),
            ];
            check_split_key(
                b"parallelogram",
                vec![gen_read_stats(1, key_ranges)],
                vec![],
            );

            let key_ranges = vec![
                build_key_range(b"a", b"l", false),
                build_key_range(b"a", b"m", false),
            ];
            check_split_key(
                b"right-angle trapezoid",
                vec![gen_read_stats(1, key_ranges)],
                vec![],
            );

            let key_ranges = vec![
                build_key_range(b"a", b"l", false),
                build_key_range(b"b", b"l", false),
            ];
            check_split_key(
                b"right-angle trapezoid",
                vec![gen_read_stats(1, key_ranges)],
                vec![],
            );
        }

        // CPU fallback picks the hottest observed raw key range.
        let key_ranges = vec![
            build_key_range(b"a", b"l", false),
            build_key_range(b"a", b"m", false),
        ];
        let _metric_guard = crate::store::LOAD_SPLIT_METRIC_TEST_MUTEX
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let ready_before = LOAD_BASE_SPLIT_EVENT.ready_to_split_cpu_top.get();
        check_cpu_range_split(
            vec![gen_read_stats(1, key_ranges.clone())],
            vec![gen_cpu_stats(1, key_ranges.clone(), vec![100, 200])],
            key_ranges[1].clone(),
        );
        assert_eq!(
            LOAD_BASE_SPLIT_EVENT.ready_to_split_cpu_top.get(),
            ready_before + 1
        );
    }

    #[test]
    fn test_cpu_fallback_point_does_not_block_scan_range() {
        let point_range = build_key_range(b"p", b"p\0", false);
        let scan_ranges = vec![
            build_key_range(b"a", b"l", false),
            build_key_range(b"a", b"m", false),
        ];
        let read_stats = vec![
            gen_read_stats(1, vec![point_range.clone()]),
            gen_read_stats(2, scan_ranges.clone()),
        ];
        let mut point_cpu = RawRecords {
            duration: Duration::from_millis(100),
            ..Default::default()
        };
        // Repeated single-key ranges in a request can produce a Span tag.
        for tag in [
            ReadCpuTag::Point,
            ReadCpuTag::Span(point_range.start_key.into(), point_range.end_key.into()),
        ] {
            point_cpu.records.insert(
                Arc::new(TagInfos::new(0, 1, 1, tag, Arc::default())),
                RawRecord {
                    cpu_time: 800,
                    unified_read_cpu_time: 400,
                    ..Default::default()
                },
            );
        }
        let cpu_stats = vec![
            Arc::new(point_cpu),
            gen_cpu_stats(2, scan_ranges.clone(), vec![100, 200]),
        ];

        let mut hub = AutoSplitController::new(SplitConfigManager::default(), 0, 1, None);
        hub.cfg.enable_load_based_split = true;
        hub.cfg.qps_threshold = 1;
        hub.cfg.sample_threshold = 0;

        let _metric_guard = crate::store::LOAD_SPLIT_METRIC_TEST_MUTEX
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let empty_hottest_before = LOAD_BASE_SPLIT_EVENT.empty_hottest_key_range.get();
        let ready_before = LOAD_BASE_SPLIT_EVENT.ready_to_split_cpu_top.get();

        for attempt in 0..hub.cfg.detect_times {
            let (mut ctx, read_stats_receiver, cpu_stats_receiver) =
                new_auto_split_controller_ctx(read_stats.clone(), cpu_stats.clone());
            let (_, split_infos) = hub.flush_with_thread_usage(
                &mut ctx,
                &read_stats_receiver,
                &cpu_stats_receiver,
                &SplitValidator::new(),
                ThreadUsage(0.0),
                ThreadUsage(1.0),
            );
            if attempt + 1 < hub.cfg.detect_times {
                assert!(split_infos.is_empty());
                continue;
            }

            assert_eq!(split_infos.len(), 1);
            match &split_infos[0] {
                SplitInfo {
                    peer,
                    target: SplitTarget::KeyRange(key_range),
                } => {
                    assert_eq!(*peer, RegionPeerId::new(2, 2));
                    assert_eq!(key_range, &scan_ranges[1]);
                }
                SplitInfo {
                    target: SplitTarget::Key(_),
                    ..
                } => panic!("expected CPU-range split candidate"),
            }
        }

        assert!(hub.recorders.contains_key(&RegionPeerId::new(1, 1)));
        assert!(!hub.recorders.contains_key(&RegionPeerId::new(2, 2)));
        assert_eq!(
            LOAD_BASE_SPLIT_EVENT.empty_hottest_key_range.get(),
            empty_hottest_before + 1
        );
        assert_eq!(
            LOAD_BASE_SPLIT_EVENT.ready_to_split_cpu_top.get(),
            ready_before + 1
        );
    }

    #[test]
    fn test_sample_key_num() {
        let mut hub = AutoSplitController::default();
        hub.cfg.enable_load_based_split = true;
        hub.cfg.qps_threshold = 2000;
        hub.cfg.sample_num = 2000;
        hub.cfg.sample_threshold = 0;

        for _ in 0..10 {
            let mut qps_stats_vec = vec![];

            let mut qps_stats = ReadStats::with_sample_num(hub.cfg.sample_num);
            qps_stats.add_sampled_queries(
                RegionPeerId::new(1, 1),
                QueryKind::Get,
                std::iter::once(()),
                |_| build_key_range(b"a", b"b", false),
            );
            qps_stats_vec.push(qps_stats);

            let mut qps_stats = ReadStats::with_sample_num(hub.cfg.sample_num);
            qps_stats.add_sampled_queries(RegionPeerId::new(1, 1), QueryKind::Get, 0..2000, |_| {
                build_key_range(b"b", b"c", false)
            });
            qps_stats_vec.push(qps_stats);

            let (mut ctx, read_stats_receiver, cpu_stats_receiver) =
                new_auto_split_controller_ctx(qps_stats_vec.clone(), vec![]);
            hub.flush(
                &mut ctx,
                &read_stats_receiver,
                &cpu_stats_receiver,
                &mut ThreadInfoStatistics::default(),
                &SplitValidator::new(),
            );
        }

        // Test the empty key ranges.
        let mut qps_stats_vec = vec![];
        let mut qps_stats = ReadStats::with_sample_num(hub.cfg.sample_num);
        qps_stats.add_sampled_queries(RegionPeerId::new(1, 1), QueryKind::Get, 0..1, |_| {
            KeyRange::default()
        });
        qps_stats_vec.push(qps_stats);
        let mut qps_stats = ReadStats::with_sample_num(hub.cfg.sample_num);
        qps_stats.add_sampled_queries(RegionPeerId::new(1, 1), QueryKind::Get, 0..2000, |_| {
            KeyRange::default()
        });
        qps_stats_vec.push(qps_stats);

        let (mut ctx, read_stats_receiver, cpu_stats_receiver) =
            new_auto_split_controller_ctx(qps_stats_vec, vec![]);
        hub.flush(
            &mut ctx,
            &read_stats_receiver,
            &cpu_stats_receiver,
            &mut ThreadInfoStatistics::default(),
            &SplitValidator::new(),
        );
    }

    #[test]
    fn test_sample_can_select_middle_ranges() {
        let key_ranges: Vec<Vec<KeyRange>> = (0..200u16)
            .map(|i| {
                let key = i.to_be_bytes().to_vec();
                vec![build_key_range(&key, &key, false)]
            })
            .collect();
        let mut seen_middle = false;
        for _ in 0..40 {
            let sampled = sample(20, key_ranges.clone().into_iter().flatten().collect());
            assert_eq!(sampled.len(), 20);
            let unique: HashSet<_> = sampled.iter().map(|r| r.start_key.clone()).collect();
            assert_eq!(unique.len(), 20);
            seen_middle |= sampled.iter().any(|r| {
                let v = u16::from_be_bytes([r.start_key[0], r.start_key[1]]);
                (20..180).contains(&v)
            });
            if seen_middle {
                break;
            }
        }
        assert!(
            seen_middle,
            "partial_shuffle samples belong in the tail; keeping the head excludes indexes 20..180"
        );
    }

    #[test]
    fn test_sample_length_when_request_nearly_all_ranges() {
        let key_ranges = (0..10_000)
            .map(|_| build_key_range(b"a", b"b", false))
            .collect();
        let sampled_key_ranges = sample(9_999, key_ranges);
        assert_eq!(sampled_key_ranges.len(), 9_999);
    }

    #[test]
    fn test_sample_length() {
        // Test the sample_num = key range number.
        let mut key_ranges = vec![];
        for _ in 0..DEFAULT_SAMPLE_NUM {
            key_ranges.push(vec![build_key_range(b"a", b"b", false)]);
        }
        check_sample_length(key_ranges);

        // Test the sample_num < key range number.
        let mut key_ranges = vec![];
        for _ in 0..DEFAULT_SAMPLE_NUM + 1 {
            key_ranges.push(vec![build_key_range(b"a", b"b", false)]);
        }
        check_sample_length(key_ranges);

        let mut key_ranges = vec![];
        let num = 25;
        for _ in 0..num {
            let mut ranges = vec![];
            for _ in 0..num {
                ranges.push(build_key_range(b"a", b"b", false));
            }
            key_ranges.push(ranges);
        }
        check_sample_length(key_ranges);

        // Test the sample_num > key range number.
        check_sample_length(vec![vec![build_key_range(b"a", b"b", false)]]);

        let mut key_ranges = vec![];
        for _ in 0..DEFAULT_SAMPLE_NUM - 1 {
            key_ranges.push(vec![build_key_range(b"a", b"b", false)]);
        }
        check_sample_length(key_ranges);

        // Test the empty key range gap.
        // See https://github.com/tikv/tikv/issues/12185 for more details.
        let test_cases = vec![
            // Case 1: small gap.
            vec![
                vec![],
                vec![build_key_range(b"a", b"b", false)],
                vec![build_key_range(b"a", b"b", false)],
                vec![build_key_range(b"a", b"b", false)],
            ],
            vec![
                vec![build_key_range(b"a", b"b", false)],
                vec![],
                vec![build_key_range(b"a", b"b", false)],
                vec![build_key_range(b"a", b"b", false)],
            ],
            vec![
                vec![build_key_range(b"a", b"b", false)],
                vec![build_key_range(b"a", b"b", false)],
                vec![],
                vec![build_key_range(b"a", b"b", false)],
            ],
            vec![
                vec![build_key_range(b"a", b"b", false)],
                vec![build_key_range(b"a", b"b", false)],
                vec![build_key_range(b"a", b"b", false)],
                vec![],
            ],
            // Case 2: big gap.
            vec![
                vec![],
                vec![
                    build_key_range(b"e", b"f", false),
                    build_key_range(b"g", b"h", false),
                    build_key_range(b"i", b"j", false),
                ],
                vec![build_key_range(b"a", b"b", false)],
                vec![build_key_range(b"c", b"d", false)],
            ],
            vec![
                vec![
                    build_key_range(b"e", b"f", false),
                    build_key_range(b"g", b"h", false),
                    build_key_range(b"i", b"j", false),
                ],
                vec![],
                vec![build_key_range(b"a", b"b", false)],
                vec![build_key_range(b"c", b"d", false)],
            ],
            vec![
                vec![build_key_range(b"a", b"b", false)],
                vec![],
                vec![
                    build_key_range(b"e", b"f", false),
                    build_key_range(b"g", b"h", false),
                    build_key_range(b"i", b"j", false),
                ],
                vec![build_key_range(b"c", b"d", false)],
            ],
            vec![
                vec![build_key_range(b"a", b"b", false)],
                vec![
                    build_key_range(b"e", b"f", false),
                    build_key_range(b"g", b"h", false),
                    build_key_range(b"i", b"j", false),
                ],
                vec![],
                vec![build_key_range(b"c", b"d", false)],
            ],
            vec![
                vec![build_key_range(b"c", b"d", false)],
                vec![build_key_range(b"a", b"b", false)],
                vec![],
                vec![
                    build_key_range(b"e", b"f", false),
                    build_key_range(b"g", b"h", false),
                    build_key_range(b"i", b"j", false),
                ],
            ],
            vec![
                vec![build_key_range(b"c", b"d", false)],
                vec![build_key_range(b"a", b"b", false)],
                vec![
                    build_key_range(b"e", b"f", false),
                    build_key_range(b"g", b"h", false),
                    build_key_range(b"i", b"j", false),
                ],
                vec![],
            ],
            // Case 3: multiple gaps.
            vec![
                vec![],
                vec![
                    build_key_range(b"e", b"f", false),
                    build_key_range(b"g", b"h", false),
                ],
                vec![],
                vec![
                    build_key_range(b"e", b"f", false),
                    build_key_range(b"i", b"j", false),
                ],
                vec![],
                vec![
                    build_key_range(b"g", b"h", false),
                    build_key_range(b"i", b"j", false),
                ],
                vec![],
            ],
            vec![
                vec![
                    build_key_range(b"e", b"f", false),
                    build_key_range(b"g", b"h", false),
                ],
                vec![],
                vec![
                    build_key_range(b"e", b"f", false),
                    build_key_range(b"g", b"h", false),
                    build_key_range(b"i", b"j", false),
                ],
                vec![],
                vec![
                    build_key_range(b"e", b"f", false),
                    build_key_range(b"g", b"h", false),
                ],
            ],
            // Case 4: all empty.
            vec![vec![], vec![], vec![], vec![]],
            // Case 5: multiple one-length gaps.
            vec![
                vec![
                    build_key_range(b"e", b"f", false),
                    build_key_range(b"g", b"h", false),
                    build_key_range(b"e", b"f", false),
                    build_key_range(b"g", b"h", false),
                    build_key_range(b"e", b"f", false),
                ],
                vec![build_key_range(b"e", b"f", false)],
                vec![],
                vec![build_key_range(b"e", b"f", false)],
                vec![],
            ],
        ];
        for test_case in test_cases.iter() {
            check_sample_length(test_case.clone());
        }
    }

    #[test]
    fn test_sample_length_randomly() {
        let mut rng = rand::thread_rng();
        let mut test_case = vec![vec![]; DEFAULT_SAMPLE_NUM / 2];
        for _ in 0..100 {
            for key_ranges in test_case.iter_mut() {
                key_ranges.clear();
                if rng.gen_range(0..=1) == 0 {
                    continue;
                }
                for _ in 0..rng.gen_range(1..=5usize) {
                    key_ranges.push(build_key_range(b"a", b"b", false));
                }
            }
            check_sample_length(test_case.clone());
        }
    }

    #[test]
    fn test_samples_from_key_ranges() {
        let key_ranges = vec![];
        assert_eq!(Samples::from_ranges(&key_ranges).0.len(), 0);

        let key_ranges = vec![build_key_range(b"a", b"b", false)];
        assert_eq!(Samples::from_ranges(&key_ranges).0.len(), 2);

        let key_ranges = vec![
            build_key_range(b"a", b"a", false),
            build_key_range(b"b", b"c", false),
        ];
        assert_eq!(Samples::from_ranges(&key_ranges).0.len(), 3);
    }

    #[test]
    fn test_add_query() {
        let peer = RegionPeerId::new(1, 1);
        let mut r = ReadStats::default();
        let key_ranges = build_key_ranges(b"a", b"a", r.sample_num);
        r.add_sampled_queries(peer, QueryKind::Get, key_ranges.into_iter(), |range| range);
        let key_ranges = build_key_ranges(b"b", b"b", r.sample_num * 1000);
        r.add_sampled_queries(peer, QueryKind::Get, key_ranges.into_iter(), |range| range);
        let samples = &r.region_infos.get(&peer).unwrap().key_ranges;
        let num = samples
            .iter()
            .filter(|key_range| key_range.start_key == b"b")
            .count();
        assert!(num >= r.sample_num - 1);
    }

    #[test]
    fn test_refresh_and_check_cfg() {
        let split_config = SplitConfig::default();
        let mut split_cfg_manager =
            SplitConfigManager::new(Arc::new(VersionTrack::new(split_config)));
        let mut auto_split_controller =
            AutoSplitController::new(split_cfg_manager.clone(), 0, 0, None);
        auto_split_controller
            .recorders
            .insert(RegionPeerId::new(1, 1), Recorder::new(1));
        auto_split_controller
            .grpc_thread_usage_vec
            .push(ThreadUsage(1.0));
        dispatch_split_cfg_change(
            &mut split_cfg_manager,
            "enable_load_based_split",
            ConfigValue::Bool(true),
        );
        assert_eq!(
            auto_split_controller.refresh_and_check_cfg(),
            SplitConfigChange::ResetStats,
        );
        assert!(auto_split_controller.recorders.is_empty());
        assert!(auto_split_controller.grpc_thread_usage_vec.is_empty());
        assert_eq!(
            auto_split_controller.refresh_and_check_cfg(),
            SplitConfigChange::Noop,
        );
        assert_eq!(
            auto_split_controller
                .cfg
                .region_cpu_overload_threshold_ratio,
            REGION_CPU_OVERLOAD_THRESHOLD_RATIO
        );
        // Set to zero.
        dispatch_split_cfg_change(
            &mut split_cfg_manager,
            "region_cpu_overload_threshold_ratio",
            ConfigValue::F64(0.0),
        );
        assert_eq!(
            auto_split_controller.refresh_and_check_cfg(),
            SplitConfigChange::ResetStats,
        );
        assert_eq!(
            auto_split_controller
                .cfg
                .region_cpu_overload_threshold_ratio,
            0.0
        );
        assert_eq!(
            auto_split_controller.refresh_and_check_cfg(),
            SplitConfigChange::Noop,
        );
        // Set to non-zero.
        dispatch_split_cfg_change(
            &mut split_cfg_manager,
            "region_cpu_overload_threshold_ratio",
            ConfigValue::F64(0.1),
        );
        assert_eq!(
            auto_split_controller.refresh_and_check_cfg(),
            SplitConfigChange::ResetStats,
        );
        assert_eq!(
            auto_split_controller
                .cfg
                .region_cpu_overload_threshold_ratio,
            0.1
        );
        assert_eq!(
            auto_split_controller.refresh_and_check_cfg(),
            SplitConfigChange::Noop,
        );
        // A round trip still invalidates samples produced between the updates.
        dispatch_split_cfg_change(
            &mut split_cfg_manager,
            "region_cpu_overload_threshold_ratio",
            ConfigValue::F64(0.2),
        );
        dispatch_split_cfg_change(
            &mut split_cfg_manager,
            "region_cpu_overload_threshold_ratio",
            ConfigValue::F64(0.1),
        );
        assert_eq!(
            auto_split_controller.refresh_and_check_cfg(),
            SplitConfigChange::ResetStats,
        );
        assert_eq!(
            auto_split_controller
                .cfg
                .region_cpu_overload_threshold_ratio,
            0.1
        );
        assert_eq!(
            auto_split_controller.refresh_and_check_cfg(),
            SplitConfigChange::Noop,
        );
        // Disabling the master switch also invalidates accumulated statistics.
        dispatch_split_cfg_change(
            &mut split_cfg_manager,
            "enable_load_based_split",
            ConfigValue::Bool(false),
        );
        assert_eq!(
            auto_split_controller.refresh_and_check_cfg(),
            SplitConfigChange::ResetStats,
        );
        assert_eq!(
            auto_split_controller.refresh_and_check_cfg(),
            SplitConfigChange::Noop,
        );

        let pool_size = UnifiedReadPoolSize::new(1);
        let mut auto_split_controller =
            AutoSplitController::new(split_cfg_manager, 0, 1, Some(pool_size.clone()));
        pool_size.publish(2);
        pool_size.publish(3);
        pool_size.publish(4);
        assert_eq!(
            auto_split_controller.refresh_and_check_cfg(),
            SplitConfigChange::ResetStats,
        );
        assert_eq!(auto_split_controller.max_unified_read_pool_thread_count, 4);
        assert_eq!(
            auto_split_controller.refresh_and_check_cfg(),
            SplitConfigChange::Noop,
        );

        pool_size.publish(3);
        pool_size.publish(4);
        assert_eq!(
            auto_split_controller.refresh_and_check_cfg(),
            SplitConfigChange::ResetStats,
        );
        assert_eq!(auto_split_controller.max_unified_read_pool_thread_count, 4);
        assert_eq!(
            auto_split_controller.refresh_and_check_cfg(),
            SplitConfigChange::Noop,
        );
    }

    #[test]
    fn test_split_controller_uses_latest_read_pool_size_after_many_resizes() {
        // More resizes than the old bounded notification channel could hold
        // between two ticks must still leave the latest size in effect.
        let pool_size = UnifiedReadPoolSize::new(1);
        let mut hub =
            AutoSplitController::new(SplitConfigManager::default(), 0, 1, Some(pool_size.clone()));
        for thread_count in 2..=32 {
            pool_size.publish(thread_count);
        }
        assert_eq!(hub.refresh_and_check_cfg(), SplitConfigChange::ResetStats);
        assert_eq!(hub.max_unified_read_pool_thread_count, 32);

        // Republishing the current size is not a change.
        pool_size.publish(32);
        assert_eq!(hub.refresh_and_check_cfg(), SplitConfigChange::Noop);

        // The online result matches a controller started with the new size.
        let fresh = AutoSplitController::new(
            SplitConfigManager::default(),
            0,
            32,
            Some(UnifiedReadPoolSize::new(32)),
        );
        assert_eq!(
            hub.max_unified_read_pool_thread_count,
            fresh.max_unified_read_pool_thread_count
        );
    }

    #[test]
    fn test_collect_cpu_stats() {
        let auto_split_controller = AutoSplitController::default();

        let (mut ctx, _, cpu_stats_receiver) = new_auto_split_controller_ctx(vec![], vec![]);
        let region_cpu_map = auto_split_controller.collect_cpu_stats(&mut ctx, &cpu_stats_receiver);
        assert!(region_cpu_map.is_empty());

        let ab_key_range_tag = Arc::new(TagInfos::new(
            0,
            1,
            1,
            ReadCpuTag::Span(b"a".as_slice().into(), b"b".as_slice().into()),
            Arc::new(vec![]),
        ));
        let cd_key_range_tag = Arc::new(TagInfos::new(
            0,
            1,
            1,
            ReadCpuTag::Span(b"c".as_slice().into(), b"d".as_slice().into()),
            Arc::new(vec![]),
        ));
        let multiple_key_ranges_tag = Arc::new(TagInfos::new(
            0,
            1,
            1,
            ReadCpuTag::Span(b"a".as_slice().into(), b"d".as_slice().into()),
            Arc::new(vec![]),
        ));
        let empty_key_range_tag = Arc::new(TagInfos::new(
            0,
            1,
            1,
            ReadCpuTag::Excluded,
            Arc::new(vec![]),
        ));

        // The multi-range request is represented once by its [a, d) span.
        // (ab_cpu, cd_cpu, multi_cpu, empty_cpu, expected_hottest_key_range)
        let test_cases: Vec<(u32, u32, u32, u32, Option<KeyRange>)> = vec![
            (300, 150, 50, 50, Some(build_key_range(b"a", b"b", false))),
            (150, 300, 50, 50, Some(build_key_range(b"c", b"d", false))),
            (150, 50, 300, 50, Some(build_key_range(b"a", b"d", false))),
            (50, 150, 300, 50, Some(build_key_range(b"a", b"d", false))),
            (150, 50, 50, 300, Some(build_key_range(b"a", b"b", false))),
            (100, 0, 0, 0, Some(build_key_range(b"a", b"b", false))),
            (50, 0, 0, 50, Some(build_key_range(b"a", b"b", false))),
            (50, 0, 0, 100, Some(build_key_range(b"a", b"b", false))),
            (50, 0, 60, 0, Some(build_key_range(b"a", b"d", false))),
            (0, 50, 60, 0, Some(build_key_range(b"a", b"d", false))),
            (0, 0, 100, 0, Some(build_key_range(b"a", b"d", false))),
            (0, 0, 0, 100, None),
            (0, 0, 0, 0, None),
        ];
        for (i, test_case) in test_cases.iter().enumerate() {
            let mut raw_records = RawRecords::default();
            raw_records.duration = Duration::from_millis(100);
            raw_records.records.insert(
                ab_key_range_tag.clone(),
                RawRecord {
                    cpu_time: test_case.0 + 1000,
                    unified_read_cpu_time: test_case.0,
                    ..Default::default()
                },
            );
            raw_records.records.insert(
                cd_key_range_tag.clone(),
                RawRecord {
                    cpu_time: test_case.1 + 1000,
                    unified_read_cpu_time: test_case.1,
                    ..Default::default()
                },
            );
            raw_records.records.insert(
                multiple_key_ranges_tag.clone(),
                RawRecord {
                    cpu_time: test_case.2 + 1000,
                    unified_read_cpu_time: test_case.2,
                    ..Default::default()
                },
            );
            raw_records.records.insert(
                empty_key_range_tag.clone(),
                RawRecord {
                    cpu_time: test_case.3 + 1000,
                    unified_read_cpu_time: test_case.3,
                    ..Default::default()
                },
            );

            let (mut ctx, _, cpu_stats_receiver) =
                new_auto_split_controller_ctx(vec![], vec![Arc::new(raw_records)]);
            let region_cpu_map =
                auto_split_controller.collect_cpu_stats(&mut ctx, &cpu_stats_receiver);
            assert_eq!(
                region_cpu_map.len(),
                1,
                "test_collect_cpu_stats case: {}",
                i
            );
            assert_eq!(
                region_cpu_map.get(&RegionPeerId::new(1, 1)).unwrap().0,
                CpuUsage((test_case.0 + test_case.1 + test_case.2) as f64 / 100.0),
                "test_collect_cpu_stats case: {}",
                i
            );
            assert_eq!(
                region_cpu_map.get(&RegionPeerId::new(1, 1)).unwrap().1,
                test_case.4,
                "test_collect_cpu_stats case: {}",
                i
            );
        }
    }

    #[test]
    fn test_collect_cpu_stats_filters_stale_peers_and_preserves_window_duration() {
        let peer = RegionPeerId::new(1, 1);
        let window = |duration, tags: &[(u64, u64, u32)]| {
            let mut raw = RawRecords {
                duration,
                ..RawRecords::default()
            };
            for &(store_id, peer_id, ms) in tags {
                let tag = Arc::new(TagInfos::new(
                    store_id,
                    peer.region_id,
                    peer_id,
                    ReadCpuTag::Point,
                    Arc::default(),
                ));
                raw.records.entry(tag).or_default().unified_read_cpu_time = ms;
            }
            Arc::new(raw)
        };
        let (tx, rx) = mpsc::sync_channel(2);
        tx.send(window(
            Duration::from_secs(1),
            &[(1, 1, 200), (1, 2, 800), (2, 1, 800)],
        ))
        .unwrap();
        tx.send(window(Duration::from_secs(1), &[(1, 2, 800)]))
            .unwrap();
        let readers = Arc::new(papaya::HashMap::new());
        readers.pin().insert(1, Arc::new(ReadDelegate::mock(1)));
        let mut ctx = AutoSplitControllerContext::new(2, 1, readers);
        let hub = AutoSplitController::default();
        let usage = hub.collect_cpu_stats(&mut ctx, &rx);
        assert_eq!(usage.len(), 1);
        assert_eq!(usage[&peer], (CpuUsage(0.1), None, CpuUsage(0.0)));
    }

    #[test]
    fn test_collect_cpu_stats_prefers_non_point_on_cpu_tie() {
        let point_range = build_key_range(b"p", b"p", false);
        let scan_range = build_key_range(b"a", b"z", false);
        let cpu_stats = gen_cpu_stats(1, vec![point_range, scan_range.clone()], vec![100, 100]);
        let (mut ctx, _, cpu_stats_receiver) =
            new_auto_split_controller_ctx(vec![], vec![cpu_stats]);
        let controller = AutoSplitController::default();

        let region_cpu_map = controller.collect_cpu_stats(&mut ctx, &cpu_stats_receiver);

        assert_eq!(region_cpu_map[&RegionPeerId::new(1, 1)].1, Some(scan_range));
    }

    #[test]
    fn test_collect_cpu_stats_hotter_point_does_not_hide_scan() {
        let point_range = build_key_range(b"p", b"p", false);
        let scan_range = build_key_range(b"a", b"z", false);
        let cpu_stats = gen_cpu_stats(1, vec![point_range, scan_range.clone()], vec![600, 500]);
        let (mut ctx, _, cpu_stats_receiver) =
            new_auto_split_controller_ctx(vec![], vec![cpu_stats]);
        let controller = AutoSplitController::default();

        let region_cpu_map = controller.collect_cpu_stats(&mut ctx, &cpu_stats_receiver);

        assert_eq!(region_cpu_map[&RegionPeerId::new(1, 1)].1, Some(scan_range));
        // 100ms window, 600ms point + 500ms scan.
        assert!((region_cpu_map[&RegionPeerId::new(1, 1)].0.0 - 11.0).abs() < 1e-9);
        assert!((region_cpu_map[&RegionPeerId::new(1, 1)].2.0 - 5.0).abs() < 1e-9);
    }

    fn flush_cpu_fallback_only(
        point_cpu: u32,
        scan_cpu: u32,
    ) -> (Vec<SplitInfo>, AutoSplitController) {
        let point_range = build_key_range(b"p", b"p", false);
        let scan_range = build_key_range(b"a", b"z", false);
        let read_stats = vec![gen_read_stats(
            1,
            vec![point_range.clone(), scan_range.clone()],
        )];
        let cpu_stats = vec![gen_cpu_stats(
            1,
            vec![point_range, scan_range],
            vec![point_cpu, scan_cpu],
        )];
        let mut hub = AutoSplitController::new(SplitConfigManager::default(), 0, 1, None);
        hub.cfg.enable_load_based_split = true;
        hub.cfg.qps_threshold = usize::MAX;
        hub.cfg.byte_threshold = usize::MAX;
        hub.cfg.sample_threshold = 0;
        let mut last = Vec::new();
        for _ in 0..hub.cfg.detect_times {
            let (mut ctx, read_stats_receiver, cpu_stats_receiver) =
                new_auto_split_controller_ctx(read_stats.clone(), cpu_stats.clone());
            let (_, split_infos) = hub.flush_with_thread_usage(
                &mut ctx,
                &read_stats_receiver,
                &cpu_stats_receiver,
                &SplitValidator::new(),
                ThreadUsage(0.0),
                ThreadUsage(1.0),
            );
            last = split_infos;
        }
        (last, hub)
    }

    #[test]
    fn test_cpu_fallback_dispatches_scan_when_scan_itself_is_busy() {
        let _metric_guard = crate::store::LOAD_SPLIT_METRIC_TEST_MUTEX
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let (split_infos, _) = flush_cpu_fallback_only(600, 500);
        assert_eq!(split_infos.len(), 1);
        match &split_infos[0] {
            SplitInfo {
                target: SplitTarget::KeyRange(key_range),
                ..
            } => {
                assert_eq!(key_range, &build_key_range(b"a", b"z", false));
            }
            SplitInfo {
                target: SplitTarget::Key(_),
                ..
            } => panic!("expected CPU-range split candidate"),
        }
    }

    #[test]
    fn test_cpu_fallback_skips_scan_that_is_not_itself_busy() {
        let _metric_guard = crate::store::LOAD_SPLIT_METRIC_TEST_MUTEX
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let not_busy_before = LOAD_BASE_SPLIT_EVENT.cpu_fallback_region_not_busy.get();
        let (split_infos, _) = flush_cpu_fallback_only(990, 10);
        assert!(split_infos.is_empty());
        assert_eq!(
            LOAD_BASE_SPLIT_EVENT.cpu_fallback_region_not_busy.get(),
            not_busy_before + 1
        );
    }

    #[test]
    fn test_cpu_fallback_clears_stale_scan_when_only_points_remain() {
        let point_range = build_key_range(b"p", b"p", false);
        let scan_range = build_key_range(b"a", b"z", false);
        let mixed_read = vec![gen_read_stats(
            1,
            vec![point_range.clone(), scan_range.clone()],
        )];
        let mixed_cpu = vec![gen_cpu_stats(
            1,
            vec![point_range.clone(), scan_range],
            vec![600, 500],
        )];
        let point_read = vec![gen_read_stats(1, vec![point_range.clone()])];
        let point_cpu = vec![gen_cpu_stats(1, vec![point_range], vec![990])];

        let mut hub = AutoSplitController::new(SplitConfigManager::default(), 0, 1, None);
        hub.cfg.enable_load_based_split = true;
        hub.cfg.qps_threshold = usize::MAX;
        hub.cfg.byte_threshold = usize::MAX;
        hub.cfg.sample_threshold = 0;

        let _metric_guard = crate::store::LOAD_SPLIT_METRIC_TEST_MUTEX
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let empty_hottest_before = LOAD_BASE_SPLIT_EVENT.empty_hottest_key_range.get();
        let mut last = Vec::new();
        for attempt in 0..hub.cfg.detect_times {
            let (read_stats, cpu_stats) = if attempt + 1 < hub.cfg.detect_times {
                (mixed_read.clone(), mixed_cpu.clone())
            } else {
                (point_read.clone(), point_cpu.clone())
            };
            let (mut ctx, read_stats_receiver, cpu_stats_receiver) =
                new_auto_split_controller_ctx(read_stats, cpu_stats);
            let (_, split_infos) = hub.flush_with_thread_usage(
                &mut ctx,
                &read_stats_receiver,
                &cpu_stats_receiver,
                &SplitValidator::new(),
                ThreadUsage(0.0),
                ThreadUsage(1.0),
            );
            last = split_infos;
        }
        assert!(last.is_empty());
        assert_eq!(
            LOAD_BASE_SPLIT_EVENT.empty_hottest_key_range.get(),
            empty_hottest_before + 1
        );
    }

    #[test]
    fn test_collect_cpu_stats_drains_channel_when_disabled() {
        let mut auto_split_controller = AutoSplitController::default();
        auto_split_controller
            .cfg
            .region_cpu_overload_threshold_ratio = 0.0;
        let cpu_stats = gen_cpu_stats(1, vec![build_key_range(b"a", b"b", false)], vec![100]);
        let (mut ctx, _, cpu_stats_receiver) =
            new_auto_split_controller_ctx(vec![], vec![cpu_stats]);

        assert!(
            auto_split_controller
                .collect_cpu_stats(&mut ctx, &cpu_stats_receiver)
                .is_empty()
        );
        assert_eq!(
            cpu_stats_receiver.try_recv().unwrap_err(),
            TryRecvError::Disconnected
        );
        assert!(ctx.cpu_stats_vec.is_empty());
        assert!(ctx.region_cpu_map.is_empty());
    }

    #[test]
    fn test_avg_grpc_thread_cpu_usage_calculation() {
        let mut auto_split_controller = AutoSplitController::default();
        let detect_times = auto_split_controller.cfg.detect_times as f64;
        for grpc_thread_usage in 1..=5 {
            auto_split_controller.update_grpc_thread_usage(ThreadUsage(grpc_thread_usage as f64));
        }
        assert_eq!(
            auto_split_controller.get_avg_grpc_thread_usage(),
            ThreadUsage([1.0, 2.0, 3.0, 4.0, 5.0].iter().sum::<f64>() / 5.0),
        );
        for grpc_thread_usage in 6..=10 {
            auto_split_controller.update_grpc_thread_usage(ThreadUsage(grpc_thread_usage as f64));
        }
        assert_eq!(
            auto_split_controller.get_avg_grpc_thread_usage(),
            ThreadUsage(
                [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0]
                    .iter()
                    .sum::<f64>()
                    / detect_times
            ),
        );
        for grpc_thread_usage in 11..=15 {
            auto_split_controller.update_grpc_thread_usage(ThreadUsage(grpc_thread_usage as f64));
        }
        assert_eq!(
            auto_split_controller.get_avg_grpc_thread_usage(),
            ThreadUsage(
                [6.0, 7.0, 8.0, 9.0, 10.0, 11.0, 12.0, 13.0, 14.0, 15.0]
                    .iter()
                    .sum::<f64>()
                    / detect_times
            ),
        );
        for grpc_thread_usage in 1..=10 {
            auto_split_controller.update_grpc_thread_usage(ThreadUsage(grpc_thread_usage as f64));
        }
        assert_eq!(
            auto_split_controller.get_avg_grpc_thread_usage(),
            ThreadUsage(
                [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0]
                    .iter()
                    .sum::<f64>()
                    / detect_times
            ),
        );
        // Change the `detect_times` to a smaller value.
        auto_split_controller.cfg.detect_times = 5;
        let detect_times = auto_split_controller.cfg.detect_times as f64;
        auto_split_controller.update_grpc_thread_usage(ThreadUsage(11.0));
        assert_eq!(
            auto_split_controller.get_avg_grpc_thread_usage(),
            ThreadUsage([7.0, 8.0, 9.0, 10.0, 11.0].iter().sum::<f64>() / detect_times),
        );
        // Change the `detect_times` to a bigger value.
        auto_split_controller.cfg.detect_times = 6;
        let detect_times = auto_split_controller.cfg.detect_times as f64;
        auto_split_controller.update_grpc_thread_usage(ThreadUsage(12.0));
        assert_eq!(
            auto_split_controller.get_avg_grpc_thread_usage(),
            ThreadUsage([7.0, 8.0, 9.0, 10.0, 11.0, 12.0].iter().sum::<f64>() / detect_times),
        );
        auto_split_controller.update_grpc_thread_usage(ThreadUsage(13.0));
        assert_eq!(
            auto_split_controller.get_avg_grpc_thread_usage(),
            ThreadUsage([8.0, 9.0, 10.0, 11.0, 12.0, 13.0].iter().sum::<f64>() / detect_times),
        );
    }

    #[test]
    fn test_auto_split_controller_ctx_batch_recv() {
        let batch_limit = 3;
        let mut ctx = AutoSplitControllerContext::new(batch_limit, 0, Arc::default());
        for len in [0, 2, 3, 5, 6] {
            let (read_stats_sender, read_stats_receiver) = mpsc::sync_channel(len.max(1));
            let (cpu_stats_sender, cpu_stats_receiver) = mpsc::sync_channel(len.max(1));

            let read_stats = ReadStats::default();
            let cpu_stats = Arc::new(RawRecords::default());
            for _ in 0..len {
                read_stats_sender.try_send(read_stats.clone()).unwrap();
                cpu_stats_sender.try_send(cpu_stats.clone()).unwrap();
            }
            loop {
                let batch = ctx.batch_recv_read_stats(&read_stats_receiver);
                if batch.is_empty() {
                    break;
                }
                assert!(
                    batch.len() == batch_limit || (len > 0 && batch.len() == len % batch_limit),
                    "{:?}",
                    (len, batch.len())
                );
            }
            assert_eq!(
                read_stats_receiver.try_recv().unwrap_err(),
                TryRecvError::Empty
            );

            let controller = AutoSplitController::default();
            loop {
                ctx.region_cpu_map
                    .insert(RegionPeerId::new(1, 1), Default::default());
                assert!(
                    controller
                        .collect_cpu_stats(&mut ctx, &cpu_stats_receiver)
                        .is_empty()
                );
                let len_received = ctx.cpu_stats_vec.len();
                if len_received == 0 {
                    break;
                }
                assert!(len_received == batch_limit || len_received == len % batch_limit);
            }
            assert_eq!(
                cpu_stats_receiver.try_recv().unwrap_err(),
                TryRecvError::Empty
            );
        }
    }

    #[test]
    fn test_auto_split_controller_empty_gc() {
        let mut ctx = AutoSplitControllerContext::new(1, 0, Arc::default());
        ctx.region_cpu_map.insert(
            RegionPeerId::new(1, 1),
            (CpuUsage(0.0), None, CpuUsage(0.0)),
        );
        ctx.cpu_stats_vec.push(Arc::new(RawRecords::default()));
        ctx.read_stats_vec.push(ReadStats::default());

        ctx.last_gc_time = Instant::now_coarse();
        ctx.maybe_gc();

        assert!(!ctx.region_cpu_map.is_empty());
        assert!(!ctx.cpu_stats_vec.is_empty());
        assert!(!ctx.read_stats_vec.is_empty());

        ctx.last_gc_time = Instant::now_coarse() - 2 * ctx.gc_duration;
        ctx.maybe_gc();

        assert!(ctx.region_cpu_map.is_empty());
        assert!(ctx.cpu_stats_vec.is_empty());
        assert!(ctx.read_stats_vec.is_empty());
    }

    // Verify that stats accumulated while load-based split is disabled are
    // discarded so that re-enabling starts from a clean slate.
    #[test]
    fn test_flush_drains_channels_when_disabled() {
        let key_range = build_key_range(b"a", b"z", false);
        let read_stats = gen_read_stats(1, vec![key_range.clone()]);
        let cpu_stats = gen_cpu_stats(1, vec![key_range], vec![1000]);

        let (mut ctx, read_stats_receiver, cpu_stats_receiver) =
            new_auto_split_controller_ctx(vec![read_stats], vec![cpu_stats]);

        let mut hub = AutoSplitController::default();
        hub.cfg.enable_load_based_split = false;
        hub.recorders
            .insert(RegionPeerId::new(1, 1), Recorder::new(1));
        hub.grpc_thread_usage_vec.push(ThreadUsage(1.0));
        ctx.read_stats_vec.push(ReadStats::default());
        ctx.cpu_stats_vec.push(Arc::new(RawRecords::default()));
        ctx.region_cpu_map.insert(
            RegionPeerId::new(1, 1),
            (CpuUsage(1.0), None, CpuUsage(0.0)),
        );

        // Flush while disabled: channels must be drained even though no split runs.
        hub.flush(
            &mut ctx,
            &read_stats_receiver,
            &cpu_stats_receiver,
            &mut ThreadInfoStatistics::default(),
            &SplitValidator::new(),
        );
        assert!(hub.recorders.is_empty());
        assert!(hub.grpc_thread_usage_vec.is_empty());
        assert!(ctx.read_stats_vec.is_empty());
        assert!(ctx.cpu_stats_vec.is_empty());
        assert!(ctx.region_cpu_map.is_empty());
        assert_eq!(
            read_stats_receiver.try_recv().unwrap_err(),
            TryRecvError::Disconnected
        );
        assert_eq!(
            cpu_stats_receiver.try_recv().unwrap_err(),
            TryRecvError::Disconnected
        );

        // After re-enabling, the next flush sees no leftover samples.
        hub.cfg.enable_load_based_split = true;
        let (_, split_infos) = hub.flush(
            &mut ctx,
            &read_stats_receiver,
            &cpu_stats_receiver,
            &mut ThreadInfoStatistics::default(),
            &SplitValidator::new(),
        );
        assert!(
            split_infos.is_empty(),
            "stale samples from before re-enable should not produce split suggestions"
        );
    }

    #[test]
    fn test_flush_skips_hot_region_until_validator_enables_it() {
        let mut hub = AutoSplitController::default();
        hub.cfg.enable_load_based_split = true;
        hub.cfg.qps_threshold = 1;
        hub.cfg.sample_threshold = 2;
        hub.cfg.detect_times = 1;

        let region_id = 1;
        let peer = RegionPeerId::new(region_id, region_id);
        let split_key = Key::from_raw(b"z");
        let mut read_stats = ReadStats::with_sample_num(2);
        // Two point reads give the second key one read on each side.
        read_stats.add_sampled_queries(
            peer,
            QueryKind::Get,
            IntoIterator::into_iter([Key::from_raw(b"a"), split_key.clone()]),
            |key| {
                let encoded = key.as_encoded();
                build_key_range(encoded, encoded, false)
            },
        );

        let split_validator = SplitValidator::new();
        let mut flush_hot_region = || {
            let (mut ctx, read_rx, cpu_rx) =
                new_auto_split_controller_ctx(vec![read_stats.clone()], vec![]);
            hub.flush_with_thread_usage(
                &mut ctx,
                &read_rx,
                &cpu_rx,
                &split_validator,
                ThreadUsage::default(),
                ThreadUsage::default(),
            )
            .1
        };
        let assert_hot_region_splits = |splits: Vec<SplitInfo>| {
            assert!(matches!(
                splits.as_slice(),
                [SplitInfo { peer: actual_peer, target: SplitTarget::Key(actual_key) }]
                    if *actual_peer == peer && *actual_key == split_key
            ));
        };

        assert_hot_region_splits(flush_hot_region());
        split_validator.disable(region_id);
        assert!(flush_hot_region().is_empty());

        // Disabling again keeps the region blocked until a single enable.
        split_validator.disable(region_id);
        assert!(flush_hot_region().is_empty());
        split_validator.enable(region_id);
        assert_hot_region_splits(flush_hot_region());
    }

    #[test]
    fn test_flush_removes_recorder_disabled_by_validator() {
        let mut hub = AutoSplitController::default();
        hub.cfg.enable_load_based_split = true;
        hub.recorders
            .insert(RegionPeerId::new(1, 1), Recorder::new(1));
        let split_validator = SplitValidator::new();
        split_validator.disable(1);
        let (mut ctx, read_stats_receiver, cpu_stats_receiver) =
            new_auto_split_controller_ctx(vec![], vec![]);

        hub.flush_with_thread_usage(
            &mut ctx,
            &read_stats_receiver,
            &cpu_stats_receiver,
            &split_validator,
            ThreadUsage::default(),
            ThreadUsage::default(),
        );

        assert!(!hub.recorders.contains_key(&RegionPeerId::new(1, 1)));
    }
}
