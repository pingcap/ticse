// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{
    cmp::{Ordering, Reverse},
    collections::{BinaryHeap, HashSet},
    result::Result::Ok,
    slice::Iter,
    sync::{Arc, mpsc::Receiver},
    time::Duration,
};

use collections::HashMap;
use kvproto::kvrpcpb::KeyRange;
use raftstore::store::{
    ReadStats, RegionInfo, SplitConfig, SplitConfigChange, SplitConfigManager,
    metrics::{
        LOAD_BASE_SPLIT_EVENT, LOAD_BASE_SPLIT_REGION_LOAD_VEC, LOAD_BASE_SPLIT_SAMPLE_VEC,
        QUERY_REGION_VEC,
    },
    util::build_key_range,
};
use rand::seq::SliceRandom;
use resource_metering::RawRecords;
use tikv_util::{
    config::Tracker,
    debug, info,
    metrics::ThreadInfoStatistics,
    sys::thread::{GRPC_SERVER_THREAD, UNIFIED_READ_POOL_THREAD, matches_thread_name_prefix},
    time::Instant,
    warn,
};
use txn_types::Key;

use crate::store::SplitValidator;

pub const TOP_N: usize = 10;

// It will return prefix sum of the given iter,
// `read` is a function to process the item from the iter.
#[inline(always)]
fn prefix_sum<F, T>(iter: Iter<'_, T>, read: F) -> Vec<usize>
where
    F: Fn(&T) -> usize,
{
    let mut sum = 0;
    iter.map(|item| {
        sum += read(item);
        sum
    })
    .collect()
}

// It samples min(sample_num, all_key_ranges_num) key ranges uniformly without
// replacement from multiple `key_ranges_provider`s.
fn sample<F, T>(
    sample_num: usize,
    mut key_ranges_providers: Vec<T>,
    key_ranges_getter: F,
) -> Vec<KeyRange>
where
    F: Fn(&mut T) -> &mut Vec<KeyRange>,
{
    let mut key_ranges = Vec::new();
    for key_ranges_provider in &mut key_ranges_providers {
        key_ranges.append(key_ranges_getter(key_ranges_provider));
    }
    if key_ranges.len() <= sample_num {
        return key_ranges;
    }

    let mut rng = rand::thread_rng();
    // rand 0.8 places the sampled prefix in the returned first slice (the
    // tail of the buffer), not the head.
    let (sampled, _) = key_ranges.partial_shuffle(&mut rng, sample_num);
    sampled.to_vec()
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

impl From<Vec<KeyRange>> for Samples {
    fn from(key_ranges: Vec<KeyRange>) -> Self {
        Samples(
            key_ranges
                .iter()
                .fold(HashSet::new(), |mut hash_set, key_range| {
                    hash_set.insert(&key_range.start_key);
                    hash_set.insert(&key_range.end_key);
                    hash_set
                })
                .into_iter()
                .map(|key| Sample::new(key))
                .collect(),
        )
    }
}

#[derive(PartialEq, Eq, Hash, Copy, Clone)]
pub struct RegionId(u64);

impl From<RegionId> for u64 {
    fn from(region_id: RegionId) -> Self {
        region_id.0
    }
}

#[derive(PartialEq, Eq, PartialOrd, Ord, Copy, Clone, Default)]
struct CpuTime(u32);

#[derive(Debug, PartialEq, PartialOrd, Copy, Clone, Default)]
pub struct CpuUsage(f64);

#[derive(Debug, PartialEq, PartialOrd, Copy, Clone, Default)]
struct ThreadUsage(f64);

pub enum SplitInfo {
    SplitKey {
        region_id: RegionId,
        split_key: Key,
    },
    KeyRange {
        region_id: RegionId,
        key_range: KeyRange,
    },
}

impl SplitInfo {
    // Create a SplitInfo with the given region_id and split_key.
    // This is used to split the region with this specified split key later.
    fn with_split_key(region_id: RegionId, split_key: Key) -> Self {
        SplitInfo::SplitKey {
            region_id,
            split_key,
        }
    }

    // Create a SplitInfo with the given region_id and key range.
    // This is used to split the region on half within the specified key range
    // later.
    fn with_key_range(region_id: RegionId, key_range: KeyRange) -> Self {
        SplitInfo::KeyRange {
            region_id,
            key_range,
        }
    }

    pub(crate) fn region_id(&self) -> RegionId {
        match self {
            SplitInfo::SplitKey { region_id, .. } | SplitInfo::KeyRange { region_id, .. } => {
                *region_id
            }
        }
    }

    /// Returns whether this candidate can enter the final Raft split path
    /// directly.
    pub(crate) fn is_split_key(&self) -> bool {
        matches!(self, SplitInfo::SplitKey { .. })
    }
}

// Recorder is used to record the potential split-able key ranges,
// sample and split them according to the split config appropriately.
pub struct Recorder {
    pub detect_times: usize,
    pub key_ranges: Vec<Vec<KeyRange>>,
    pub create_time: Instant,
    pub cpu_usage: CpuUsage,
    pub hottest_key_range: Option<KeyRange>,
    pub hottest_key_range_cpu_usage: CpuUsage,
}

impl Recorder {
    fn new(detect_times: u64) -> Recorder {
        Recorder {
            detect_times: detect_times as usize,
            key_ranges: vec![],
            create_time: Instant::now_coarse(),
            cpu_usage: CpuUsage(0.0),
            hottest_key_range: None,
            hottest_key_range_cpu_usage: CpuUsage(0.0),
        }
    }

    fn record(&mut self, key_ranges: Vec<KeyRange>) {
        self.key_ranges.push(key_ranges);
    }

    fn update_cpu_usage(&mut self, cpu_usage: CpuUsage) {
        self.cpu_usage = cpu_usage;
    }

    fn update_hottest_key_range(&mut self, key_range: Option<KeyRange>, cpu_usage: CpuUsage) {
        self.hottest_key_range = key_range;
        self.hottest_key_range_cpu_usage = if self.hottest_key_range.is_some() {
            cpu_usage
        } else {
            CpuUsage(0.0)
        };
    }

    fn is_ready(&self) -> bool {
        self.key_ranges.len() >= self.detect_times
    }

    // collect the split keys from the recorded key_ranges.
    // This will start a second-level sampling on the previous sampled key ranges,
    // evaluate the samples according to the given key range, and compute the split
    // keys finally.
    fn collect(&self, config: &SplitConfig) -> Key {
        let sampled_key_ranges = sample(config.sample_num, self.key_ranges.clone(), |x| x);
        let mut samples = Samples::from(sampled_key_ranges);
        let recorded_key_ranges: Vec<&KeyRange> = self.key_ranges.iter().flatten().collect();
        // Because we need to observe the number of `no_enough_key` of all the actual
        // keys, so we do this check after the samples are calculated.
        if (recorded_key_ranges.len() as u64) < config.sample_threshold {
            LOAD_BASE_SPLIT_EVENT
                .no_enough_sampled_key
                .inc_by(samples.0.len() as u64);
            return Key::from_encoded(vec![]);
        }
        recorded_key_ranges.into_iter().for_each(|key_range| {
            samples.evaluate(key_range);
        });
        samples.split_key(config.split_balance_score, config.split_contained_score)
    }
}

#[derive(Debug)]
struct CpuTopFallbackSuppressionEntry {
    start_key: Vec<u8>,
    end_key: Vec<u8>,
    last_attempt_time: Instant,
}

pub struct AutoSplitController {
    // RegionID -> Recorder
    pub recorders: HashMap<RegionId, Recorder>,
    // RegionID -> per-range CPU-top fallback suppression entries.
    cpu_top_fallback_suppressions: HashMap<RegionId, Vec<CpuTopFallbackSuppressionEntry>>,
    pub cfg: SplitConfig,
    cfg_tracker: Tracker<SplitConfig>,
    // Thread-related info
    max_grpc_thread_count: usize,
    max_unified_read_pool_thread_count: usize,
    unified_read_pool_scale_receiver: Option<Receiver<usize>>,
    grpc_thread_usage_vec: Vec<ThreadUsage>,
}

fn request_key_span(raw_key_ranges: &[(Vec<u8>, Vec<u8>)]) -> Option<(&[u8], &[u8])> {
    let (first_start, first_end) = raw_key_ranges.first()?;
    let mut start = first_start.as_slice();
    let mut end = first_end.as_slice();
    for (next_start, next_end) in &raw_key_ranges[1..] {
        if next_start.as_slice() < start {
            start = next_start;
        }
        // An empty end is unbounded and therefore greater than every finite end.
        if !end.is_empty() && (next_end.is_empty() || next_end.as_slice() > end) {
            end = next_end;
        }
    }
    Some((start, end))
}

fn is_point_span(start_key: &[u8], end_key: &[u8]) -> bool {
    !start_key.is_empty() && start_key == end_key
}

fn is_point_range(key_range: &KeyRange) -> bool {
    is_point_span(key_range.get_start_key(), key_range.get_end_key())
}

fn should_replace_hottest_range(
    candidate_cpu_time: CpuTime,
    candidate_is_point: bool,
    current_cpu_time: CpuTime,
    current_is_point: bool,
) -> bool {
    // Region CPU still counts point gets. Fallback ranges must be splitable
    // spans; a hotter point must not hide a cooler scan in the same Region.
    if candidate_is_point {
        return false;
    }
    current_is_point || candidate_cpu_time > current_cpu_time
}

impl AutoSplitController {
    pub fn new(
        config_manager: SplitConfigManager,
        max_grpc_thread_count: usize,
        max_unified_read_pool_thread_count: usize,
        unified_read_pool_scale_receiver: Option<Receiver<usize>>,
    ) -> AutoSplitController {
        AutoSplitController {
            recorders: HashMap::default(),
            cpu_top_fallback_suppressions: HashMap::default(),
            cfg: config_manager.value().clone(),
            cfg_tracker: config_manager.0.clone().tracker("split_hub".to_owned()),
            max_grpc_thread_count,
            max_unified_read_pool_thread_count,
            unified_read_pool_scale_receiver,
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

    fn cpu_top_fallback_suppress_interval(&self) -> Duration {
        Duration::from_secs(self.cfg.detect_times.saturating_mul(2))
    }

    /// Removes stale suppression entries outside the cooldown window.
    fn prune_expired_cpu_top_fallback_suppressions(&mut self) {
        let interval = self.cpu_top_fallback_suppress_interval();
        self.cpu_top_fallback_suppressions.retain(|_, entries| {
            entries.retain(|entry| entry.last_attempt_time.saturating_elapsed() < interval);
            !entries.is_empty()
        });
    }

    /// Removes stale suppression entries for one Region.
    fn prune_expired_cpu_top_fallback_suppressions_for_region(&mut self, region_id: RegionId) {
        let interval = self.cpu_top_fallback_suppress_interval();
        if let Some(entries) = self.cpu_top_fallback_suppressions.get_mut(&region_id) {
            entries.retain(|entry| entry.last_attempt_time.saturating_elapsed() < interval);
            if entries.is_empty() {
                self.cpu_top_fallback_suppressions.remove(&region_id);
            }
        }
    }

    /// Returns whether this exact Region/range pair is cooling down.
    fn should_suppress_cpu_top_fallback(
        &self,
        region_id: RegionId,
        hottest_key_range: &KeyRange,
    ) -> bool {
        self.cpu_top_fallback_suppressions
            .get(&region_id)
            .is_some_and(|entries| {
                entries.iter().any(|entry| {
                    entry.start_key == hottest_key_range.start_key
                        && entry.end_key == hottest_key_range.end_key
                })
            })
    }

    /// Records dispatch, irrespective of whether the split later succeeds.
    fn record_cpu_top_fallback(&mut self, region_id: RegionId, hottest_key_range: &KeyRange) {
        let now = Instant::now_coarse();
        let entries = self
            .cpu_top_fallback_suppressions
            .entry(region_id)
            .or_default();
        if let Some(entry) = entries.iter_mut().find(|entry| {
            entry.start_key == hottest_key_range.start_key
                && entry.end_key == hottest_key_range.end_key
        }) {
            entry.last_attempt_time = now;
        } else {
            entries.push(CpuTopFallbackSuppressionEntry {
                start_key: hottest_key_range.start_key.clone(),
                end_key: hottest_key_range.end_key.clone(),
                last_attempt_time: now,
            });
            // Bound retained ranges when a Region's hotspot keeps moving.
            const MAX_ENTRIES: usize = 8;
            if entries.len() > MAX_ENTRIES {
                entries.sort_unstable_by(|a, b| {
                    a.last_attempt_time
                        .partial_cmp(&b.last_attempt_time)
                        .unwrap_or(Ordering::Equal)
                });
                entries.drain(..entries.len() - MAX_ENTRIES);
            }
        }
    }

    // collect the read stats from read_stats_vec and dispatch them to a Region
    // HashMap.
    fn collect_read_stats(
        ctx: &mut AutoSplitControllerContext,
        read_stats_receiver: &Receiver<ReadStats>,
    ) -> HashMap<RegionId, Vec<RegionInfo>> {
        let read_stats_vec = ctx.batch_recv_read_stats(read_stats_receiver);
        // RegionID -> Vec<RegionInfo>, collect the RegionInfo from different threads.
        let mut region_infos_map = HashMap::default();
        for read_stats in read_stats_vec.drain(..) {
            for (region_id, region_info) in read_stats.region_infos {
                let region_infos = region_infos_map
                    .entry(RegionId(region_id))
                    .or_insert_with(|| Vec::with_capacity(1));
                region_infos.push(region_info);
            }
        }
        region_infos_map
    }

    // collect the CPU stats from cpu_stats_vec and dispatch them to a Region
    // HashMap.
    fn collect_cpu_stats<'c>(
        &mut self,
        ctx: &'c mut AutoSplitControllerContext,
        cpu_stats_receiver: &Receiver<Arc<RawRecords>>,
    ) -> &'c HashMap<RegionId, (CpuUsage, Option<KeyRange>, CpuUsage)> {
        // RegionID -> (CPU usage, Hottest Key Range), calculate the CPU usage and its
        // hottest key range.
        if !self.should_check_region_cpu() {
            ctx.discard_cpu_stats(cpu_stats_receiver);
            return ctx.empty_region_cpu_map();
        }

        let (
            cpu_stats_vec,
            CpuStatsCache {
                region_cpu_map,
                hottest_key_range_cpu_time_map,
            },
        ) = ctx.batch_recv_cpu_stats(cpu_stats_receiver);
        // Calculate the Region CPU usage.
        let mut collect_interval_ms = 0;
        let mut region_key_range_cpu_time_map = HashMap::default();
        cpu_stats_vec.iter().for_each(|cpu_stats| {
            cpu_stats
                .records
                .iter()
                .filter(|(tag, _)| !tag.raw_key_ranges().is_empty())
                .for_each(|(tag, record)| {
                    // Calculate the Region ID -> CPU Time.
                    region_cpu_map
                        .entry(RegionId(tag.region_id()))
                        .and_modify(|(cpu_time, ..)| {
                            cpu_time.0 += record.unified_read_cpu_time as f64
                        })
                        .or_insert_with(|| {
                            (
                                CpuUsage(record.unified_read_cpu_time as f64),
                                None,
                                CpuUsage(0.0),
                            )
                        });
                    // CPU is measured for the whole request, not for each range. Represent
                    // a multi-range request once by the span covering all of its ranges.
                    let raw_key_span = request_key_span(tag.raw_key_ranges()).unwrap();
                    region_key_range_cpu_time_map
                        .entry((RegionId(tag.region_id()), raw_key_span))
                        .and_modify(|cpu_time: &mut CpuTime| {
                            cpu_time.0 += record.unified_read_cpu_time
                        })
                        .or_insert_with(|| CpuTime(record.unified_read_cpu_time));
                });
            collect_interval_ms += cpu_stats.duration.as_millis();
        });
        // Calculate the Region CPU usage.
        region_cpu_map.iter_mut().for_each(|(_, (cpu_time, ..))| {
            if collect_interval_ms == 0 {
                cpu_time.0 = 0.0;
            } else {
                cpu_time.0 /= collect_interval_ms as f64;
            }
        });
        // Choose the hottest key range for each Region.
        region_key_range_cpu_time_map
            .iter()
            .for_each(|((region_id, raw_key_span), cpu_time)| {
                let hottest_key_range_cpu_time = hottest_key_range_cpu_time_map
                    .entry(*region_id)
                    .or_insert_with(|| CpuTime(0));
                let candidate_is_point = is_point_span(raw_key_span.0, raw_key_span.1);
                if candidate_is_point {
                    return;
                }
                let current_is_point = region_cpu_map
                    .get(region_id)
                    .and_then(|(_, key_range, _)| key_range.as_ref())
                    .is_some_and(is_point_range);
                if should_replace_hottest_range(
                    *cpu_time,
                    candidate_is_point,
                    *hottest_key_range_cpu_time,
                    current_is_point,
                ) {
                    let span_usage = if collect_interval_ms == 0 {
                        CpuUsage(0.0)
                    } else {
                        CpuUsage(cpu_time.0 as f64 / collect_interval_ms as f64)
                    };
                    region_cpu_map
                        .entry(*region_id)
                        .and_modify(|(_, old_key_range, span_cpu)| {
                            *old_key_range =
                                Some(build_key_range(raw_key_span.0, raw_key_span.1, false));
                            *span_cpu = span_usage;
                        });
                    *hottest_key_range_cpu_time = *cpu_time;
                }
            });
        region_cpu_map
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
        self.recorders
            .retain(|region_id, _| !split_validator.is_disabled(region_id.0));

        let mut top_cpu_usage = vec![];
        let mut top_qps: BinaryHeap<Reverse<usize>> = BinaryHeap::with_capacity(TOP_N);
        let region_infos_map = Self::collect_read_stats(ctx, read_stats_receiver);
        let region_cpu_map = self.collect_cpu_stats(ctx, cpu_stats_receiver);
        // Update first before calculating the latest average gRPC poll CPU usage.
        self.update_grpc_thread_usage(grpc_thread_usage);
        let avg_grpc_thread_usage = self.get_avg_grpc_thread_usage();
        let (is_grpc_poll_busy, is_unified_read_pool_busy) = (
            self.is_grpc_poll_busy(avg_grpc_thread_usage),
            self.is_unified_read_pool_busy(unified_read_pool_thread_usage),
        );
        debug!("flush to load base split";
            "max_grpc_thread_count" => self.max_grpc_thread_count,
            "grpc_thread_usage" => grpc_thread_usage.0,
            "avg_grpc_thread_usage" => avg_grpc_thread_usage.0,
            "max_unified_read_pool_thread_count" => self.max_unified_read_pool_thread_count,
            "unified_read_pool_thread_usage" => unified_read_pool_thread_usage.0,
            "is_grpc_poll_busy" => is_grpc_poll_busy,
            "is_unified_read_pool_busy" => is_unified_read_pool_busy,
        );

        // Start to record the read stats info.
        let mut split_infos = vec![];
        let region_cpu_histogram =
            LOAD_BASE_SPLIT_REGION_LOAD_VEC.with_label_values(&["cpu_millicores"]);
        let region_qps_histogram = LOAD_BASE_SPLIT_REGION_LOAD_VEC.with_label_values(&["qps"]);
        let region_bytes_histogram =
            LOAD_BASE_SPLIT_REGION_LOAD_VEC.with_label_values(&["bytes_kib"]);
        for (region_id, region_infos) in region_infos_map {
            if split_validator.is_disabled(region_id.0) {
                continue;
            }
            let qps_prefix_sum = prefix_sum(region_infos.iter(), RegionInfo::get_read_qps);
            // region_infos is not empty, so it's safe to unwrap here.
            let qps = *qps_prefix_sum.last().unwrap();
            let byte = region_infos.iter().fold(0usize, |bytes, region_info| {
                bytes.saturating_add(region_info.get_read_bytes_per_sec())
            });
            region_qps_histogram.observe(qps as f64);
            region_bytes_histogram.observe(byte as f64 / 1024.0);
            let (cpu_usage, hottest_key_range, hottest_span_cpu) =
                if let Some((cpu_usage, key_range, span_cpu)) = region_cpu_map.get(&region_id) {
                    region_cpu_histogram.observe(cpu_usage.0 * 1000.0);
                    (*cpu_usage, key_range.clone(), *span_cpu)
                } else {
                    (CpuUsage(0.0), None, CpuUsage(0.0))
                };
            let is_region_busy = self.is_region_busy(unified_read_pool_thread_usage, cpu_usage);
            debug!("load base split params";
                "region_id" => region_id.0,
                "qps" => qps,
                "qps_threshold" => self.cfg.qps_threshold,
                "byte" => byte,
                "byte_threshold" => self.cfg.byte_threshold,
                "cpu_usage" => cpu_usage.0,
                "is_region_busy" => is_region_busy,
            );

            QUERY_REGION_VEC
                .with_label_values(&["read"])
                .observe(qps as f64);

            // Load fit criteria:
            // 1. Either the QPS or bytes meets the threshold (0 means disabled); or
            // 2. Both the Unified Read Pool and the region are hot enough.
            let qps_exceeded = self.cfg.qps_threshold > 0 && qps >= self.cfg.qps_threshold;
            let byte_exceeded = self.cfg.byte_threshold > 0 && byte >= self.cfg.byte_threshold;
            if !qps_exceeded && !byte_exceeded && (!is_unified_read_pool_busy || !is_region_busy) {
                // Keep CPU-fallback cooldowns across transient non-busy ticks caused by
                // unsynchronized ReadStats/RawRecords windows or brief pool-usage dips.
                self.recorders.remove_entry(&region_id);
                continue;
            }

            LOAD_BASE_SPLIT_EVENT.load_fit.inc();

            let detect_times = self.cfg.detect_times;
            let recorder = self
                .recorders
                .entry(region_id)
                .or_insert_with(|| Recorder::new(detect_times));
            recorder.update_cpu_usage(cpu_usage);
            recorder.update_hottest_key_range(hottest_key_range, hottest_span_cpu);

            let key_ranges = sample(
                self.cfg.sample_num,
                region_infos,
                RegionInfo::get_key_ranges_mut,
            );
            if key_ranges.is_empty() {
                LOAD_BASE_SPLIT_EVENT.empty_statistical_key.inc();
                continue;
            }
            recorder.record(key_ranges);
            if recorder.is_ready() {
                let key = recorder.collect(&self.cfg);
                if !key.is_empty() {
                    info!("load base split region";
                        "region_id" => region_id.0,
                        "qps" => qps,
                        "byte" => byte,
                        "cpu_usage" => cpu_usage.0,
                        "split_key" => log_wrappers::Value::key(key.as_encoded()),
                        "start_key" => log_wrappers::Value::key(recorder.hottest_key_range.as_ref().map(|kr| kr.get_start_key()).unwrap_or_default()),
                        "end_key" => log_wrappers::Value::key(recorder.hottest_key_range.as_ref().map(|kr| kr.get_end_key()).unwrap_or_default()),
                    );
                    split_infos.push(SplitInfo::with_split_key(region_id, key));
                    LOAD_BASE_SPLIT_EVENT.ready_to_split.inc();
                    self.recorders.remove(&region_id);
                } else {
                    LOAD_BASE_SPLIT_EVENT.normal_key_failed.inc();
                    if !is_unified_read_pool_busy {
                        LOAD_BASE_SPLIT_EVENT.cpu_fallback_unified_not_busy.inc();
                    } else if !is_region_busy {
                        LOAD_BASE_SPLIT_EVENT.cpu_fallback_region_not_busy.inc();
                    } else {
                        LOAD_BASE_SPLIT_EVENT.cpu_load_fit.inc();
                        if is_grpc_poll_busy {
                            LOAD_BASE_SPLIT_EVENT.cpu_fallback_grpc_busy.inc();
                        }
                        top_cpu_usage.push(region_id);
                    }
                }
            } else {
                LOAD_BASE_SPLIT_EVENT.not_ready_to_split.inc();
            }

            top_qps.push(Reverse(qps));
            if top_qps.len() > TOP_N {
                top_qps.pop();
            }
        }

        // Check if a CPU fallback Region could be split.
        // TODO: avoid unnecessary split by introducing the feedback mechanism from PD.
        if !top_cpu_usage.is_empty() {
            // Only split the highest-CPU eligible Region when the gRPC poll is not busy.
            if !is_grpc_poll_busy {
                // Calculate by using the latest CPU usage.
                top_cpu_usage.sort_unstable_by(|a, b| {
                    let cpu_usage_a = self.recorders.get(a).unwrap().cpu_usage;
                    let cpu_usage_b = self.recorders.get(b).unwrap().cpu_usage;
                    cpu_usage_b.partial_cmp(&cpu_usage_a).unwrap()
                });
                let candidate = top_cpu_usage.iter().find_map(|region_id| {
                    self.prune_expired_cpu_top_fallback_suppressions_for_region(*region_id);
                    let recorder = self.recorders.get(region_id).unwrap();
                    match recorder.hottest_key_range.as_ref() {
                        Some(key_range) if is_point_range(key_range) => {
                            LOAD_BASE_SPLIT_EVENT.fallback_no_candidate.inc();
                            None
                        }
                        Some(_)
                            if !self.is_region_busy(
                                unified_read_pool_thread_usage,
                                recorder.hottest_key_range_cpu_usage,
                            ) =>
                        {
                            // Region CPU may be dominated by point gets. Do not spend
                            // the only CPU fallback slot on a scan that is not itself busy.
                            LOAD_BASE_SPLIT_EVENT.cpu_fallback_span_not_busy.inc();
                            None
                        }
                        Some(key_range) => {
                            if self.should_suppress_cpu_top_fallback(*region_id, key_range) {
                                LOAD_BASE_SPLIT_EVENT
                                    .cpu_top_fallback_suppressed_repeat
                                    .inc();
                                None
                            } else {
                                Some((*region_id, key_range.clone()))
                            }
                        }
                        None => {
                            LOAD_BASE_SPLIT_EVENT.empty_hottest_key_range.inc();
                            None
                        }
                    }
                });
                if let Some((region_id, key_range)) = candidate {
                    self.record_cpu_top_fallback(region_id, &key_range);
                    split_infos.push(SplitInfo::with_key_range(region_id, key_range));
                    LOAD_BASE_SPLIT_EVENT.ready_to_split_cpu_top.inc();
                    info!("load base split CPU range"; "region_id" => region_id.0);
                }
            } else {
                LOAD_BASE_SPLIT_EVENT.unable_to_split_cpu_top.inc();
            }
            // Clean up the rest top CPU usage recorders.
            for region_id in top_cpu_usage {
                self.recorders.remove(&region_id);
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
            .retain(|_, recorder| recorder.create_time.saturating_elapsed() < interval);
        self.prune_expired_cpu_top_fallback_suppressions();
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
        let mut pool_size_changed = false;
        if let Some(receiver) = self.unified_read_pool_scale_receiver.as_ref() {
            // An intermediate size change invalidates the current CPU interval even
            // if the final notification returns to the previous size.
            for max_thread_count in receiver.try_iter() {
                if self.max_unified_read_pool_thread_count == max_thread_count {
                    continue;
                }
                self.max_unified_read_pool_thread_count = max_thread_count;
                pool_size_changed = true;
            }
        }
        if pool_size_changed {
            self.reset_stats();
            cfg_change = SplitConfigChange::ResetStats;
        }
        cfg_change
    }
}

impl Default for AutoSplitController {
    fn default() -> Self {
        Self::new(SplitConfigManager::default(), 0, 0, None)
    }
}

#[derive(Default)]
pub struct CpuStatsCache {
    region_cpu_map: HashMap<RegionId, (CpuUsage, Option<KeyRange>, CpuUsage)>,
    hottest_key_range_cpu_time_map: HashMap<RegionId, CpuTime>,
}
pub struct AutoSplitControllerContext {
    read_stats_vec: Vec<ReadStats>,
    cpu_stats_vec: Vec<Arc<RawRecords>>,
    cpu_stats_cache: CpuStatsCache,
    batch_recv_len: usize,

    last_gc_time: Instant,
    gc_duration: Duration,
}

impl AutoSplitControllerContext {
    pub fn new(batch_recv_len: usize) -> Self {
        AutoSplitControllerContext {
            read_stats_vec: Vec::default(),
            cpu_stats_vec: Vec::default(),
            cpu_stats_cache: CpuStatsCache::default(),
            batch_recv_len,
            last_gc_time: Instant::now_coarse(),
            // 30 seconds is a balance between efficient memory usage and
            // maintaining performance under load.
            gc_duration: Duration::from_secs(30),
        }
    }

    /// Drops all statistics retained by this context.
    pub fn reset(&mut self) {
        self.read_stats_vec.clear();
        self.cpu_stats_vec.clear();
        self.cpu_stats_cache.region_cpu_map.clear();
        self.cpu_stats_cache.hottest_key_range_cpu_time_map.clear();
    }

    /// Drops retained CPU statistics and drains all pending CPU samples.
    pub fn discard_cpu_stats(&mut self, cpu_stats_receiver: &Receiver<Arc<RawRecords>>) {
        self.cpu_stats_vec.clear();
        self.cpu_stats_cache.region_cpu_map.clear();
        self.cpu_stats_cache.hottest_key_range_cpu_time_map.clear();
        while cpu_stats_receiver.try_recv().is_ok() {}
    }

    /// Drops retained statistics and drains both pending sample channels.
    pub fn discard_pending_stats(
        &mut self,
        read_stats_receiver: &Receiver<ReadStats>,
        cpu_stats_receiver: &Receiver<Arc<RawRecords>>,
    ) {
        self.reset();
        while read_stats_receiver.try_recv().is_ok() {}
        while cpu_stats_receiver.try_recv().is_ok() {}
    }

    pub fn batch_recv_read_stats(
        &mut self,
        read_stats_receiver: &Receiver<ReadStats>,
    ) -> &mut Vec<ReadStats> {
        self.read_stats_vec.clear();

        while let Ok(read_stats) = read_stats_receiver.try_recv() {
            self.read_stats_vec.push(read_stats);
            if self.read_stats_vec.len() == self.batch_recv_len {
                break;
            }
        }
        &mut self.read_stats_vec
    }

    pub fn batch_recv_cpu_stats(
        &mut self,
        cpu_stats_receiver: &Receiver<Arc<RawRecords>>,
    ) -> (&mut Vec<Arc<RawRecords>>, &mut CpuStatsCache) {
        self.cpu_stats_vec.clear();
        self.cpu_stats_cache.region_cpu_map.clear();
        self.cpu_stats_cache.hottest_key_range_cpu_time_map.clear();

        while let Ok(cpu_stats) = cpu_stats_receiver.try_recv() {
            self.cpu_stats_vec.push(cpu_stats);
            if self.cpu_stats_vec.len() == self.batch_recv_len {
                break;
            }
        }
        (&mut self.cpu_stats_vec, &mut self.cpu_stats_cache)
    }

    pub fn empty_region_cpu_map(
        &mut self,
    ) -> &HashMap<RegionId, (CpuUsage, Option<KeyRange>, CpuUsage)> {
        self.cpu_stats_cache.region_cpu_map.clear();
        &self.cpu_stats_cache.region_cpu_map
    }

    pub fn maybe_gc(&mut self) {
        let now = Instant::now_coarse();
        if now.saturating_duration_since(self.last_gc_time) > self.gc_duration {
            self.read_stats_vec = Vec::default();
            self.cpu_stats_vec = Vec::default();
            self.cpu_stats_cache = CpuStatsCache::default();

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
        for key_range in &key_ranges {
            qps_stats.add_query_num(region_id, key_range.clone(), QueryKind::Get);
        }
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
        for s in cpu_stats {
            cpu_stats_sender.try_send(s).unwrap();
        }
        for s in read_stats {
            read_stats_sender.try_send(s).unwrap();
        }
        (
            AutoSplitControllerContext::new(len.max(1)),
            read_stats_receiver,
            cpu_stats_receiver,
        )
    }

    #[test]
    fn test_collect_read_stats_uses_sparse_region_capacity() {
        const REPORT_COUNT: usize = 128;

        let read_stats = (1..=REPORT_COUNT)
            .map(|region_id| gen_read_stats(region_id as u64, vec![KeyRange::default()]))
            .collect();
        let (mut ctx, read_stats_receiver, _) = new_auto_split_controller_ctx(read_stats, vec![]);

        let region_infos = AutoSplitController::collect_read_stats(&mut ctx, &read_stats_receiver);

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
            let (_, split_infos) = hub.flush(
                &mut ctx,
                &read_stats_receiver,
                &cpu_stats_receiver,
                &mut ThreadInfoStatistics::default(),
                &SplitValidator::new(),
            );
            if (i + 1) % hub.cfg.detect_times != 0 {
                continue;
            }
            assert_eq!(split_infos.len(), split_keys.len(), "mode: {:?}", mode);
            for obtain in &split_infos {
                let SplitInfo::SplitKey {
                    split_key: obtain, ..
                } = obtain
                else {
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
                0,
                vec![(key_range.start_key.clone(), key_range.end_key.clone())],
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

        for i in 0..10 {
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
            if (i + 1) % hub.cfg.detect_times != 0 {
                continue;
            }
            assert_eq!(split_infos.len(), 1);
            match &split_infos[0] {
                SplitInfo::KeyRange {
                    region_id,
                    key_range,
                } => {
                    assert_eq!(region_id.0, 1);
                    assert_eq!(key_range, &expected_key_range);
                }
                SplitInfo::SplitKey { .. } => panic!("expected CPU-range split candidate"),
            }
        }
    }

    fn cpu_fallback_controller() -> AutoSplitController {
        let mut hub = AutoSplitController::new(SplitConfigManager::default(), 0, 1, None);
        hub.cfg.enable_load_based_split = true;
        hub.cfg.detect_times = 1;
        hub.cfg.qps_threshold = usize::MAX;
        hub.cfg.byte_threshold = usize::MAX;
        hub.cfg.sample_threshold = 0;
        hub
    }

    fn flush_cpu_fallback_ranges(
        hub: &mut AutoSplitController,
        ranges: &[(u64, KeyRange, u32)],
    ) -> Vec<SplitInfo> {
        let read_stats = ranges
            .iter()
            .map(|(region, range, _)| gen_read_stats(*region, vec![range.clone()]))
            .collect();
        let cpu_stats = ranges
            .iter()
            .map(|(region, range, cpu)| gen_cpu_stats(*region, vec![range.clone()], vec![*cpu]))
            .collect();
        let (mut ctx, read_rx, cpu_rx) = new_auto_split_controller_ctx(read_stats, cpu_stats);
        hub.flush_with_thread_usage(
            &mut ctx,
            &read_rx,
            &cpu_rx,
            &SplitValidator::new(),
            ThreadUsage(0.0),
            ThreadUsage(1.0),
        )
        .1
    }

    #[test]
    fn test_cpu_top_fallback_suppresses_repeated_same_range() {
        let _metric_guard = crate::store::LOAD_SPLIT_METRIC_TEST_MUTEX
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut hub = cpu_fallback_controller();
        let range = build_key_range(b"a", b"m", false);
        let ranges = [(1, range.clone(), 100)];
        assert_eq!(flush_cpu_fallback_ranges(&mut hub, &ranges).len(), 1);
        assert!(hub.should_suppress_cpu_top_fallback(RegionId(1), &range));

        let suppressed_before = LOAD_BASE_SPLIT_EVENT
            .cpu_top_fallback_suppressed_repeat
            .get();
        assert!(flush_cpu_fallback_ranges(&mut hub, &ranges).is_empty());
        assert_eq!(
            LOAD_BASE_SPLIT_EVENT
                .cpu_top_fallback_suppressed_repeat
                .get(),
            suppressed_before + 1
        );
    }

    #[test]
    fn test_cpu_top_fallback_not_suppressed_for_changed_range() {
        let _metric_guard = crate::store::LOAD_SPLIT_METRIC_TEST_MUTEX
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut hub = cpu_fallback_controller();
        let range_a = build_key_range(b"a", b"m", false);
        let range_b = build_key_range(b"a", b"l", false);
        assert_eq!(
            flush_cpu_fallback_ranges(&mut hub, &[(1, range_a.clone(), 100)]).len(),
            1
        );
        assert!(!hub.should_suppress_cpu_top_fallback(RegionId(1), &range_b));
        assert_eq!(
            flush_cpu_fallback_ranges(&mut hub, &[(1, range_b.clone(), 100)]).len(),
            1
        );
        // A moving hotspot does not evict an unexpired previous range.
        assert!(hub.should_suppress_cpu_top_fallback(RegionId(1), &range_a));
        assert!(hub.should_suppress_cpu_top_fallback(RegionId(1), &range_b));
    }

    #[test]
    fn test_cpu_top_fallback_cooldown_expires_after_clear() {
        let _metric_guard = crate::store::LOAD_SPLIT_METRIC_TEST_MUTEX
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut hub = cpu_fallback_controller();
        let range = build_key_range(b"a", b"m", false);
        let ranges = [(1, range.clone(), 100)];
        assert_eq!(flush_cpu_fallback_ranges(&mut hub, &ranges).len(), 1);
        let interval = hub.cpu_top_fallback_suppress_interval();
        hub.cpu_top_fallback_suppressions
            .get_mut(&RegionId(1))
            .unwrap()[0]
            .last_attempt_time = Instant::now_coarse() - interval - Duration::from_secs(1);
        hub.clear();
        assert!(!hub.cpu_top_fallback_suppressions.contains_key(&RegionId(1)));
        assert_eq!(flush_cpu_fallback_ranges(&mut hub, &ranges).len(), 1);
    }

    #[test]
    fn test_cpu_top_fallback_suppression_persists_across_transient_non_busy_ticks() {
        let _metric_guard = crate::store::LOAD_SPLIT_METRIC_TEST_MUTEX
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut hub = cpu_fallback_controller();
        hub.cfg.detect_times = 2;
        let validator = SplitValidator::new();
        let range = build_key_range(b"a", b"m", false);
        let ranges = [(1, range.clone(), 100)];

        assert!(flush_cpu_fallback_ranges(&mut hub, &ranges).is_empty());
        assert_eq!(flush_cpu_fallback_ranges(&mut hub, &ranges).len(), 1);
        assert!(hub.should_suppress_cpu_top_fallback(RegionId(1), &range));

        // Build an active recorder, then simulate RawRecords missing a 1s tick
        // while ReadStats arrives (cpu_usage = 0 -> is_region_busy = false).
        assert!(flush_cpu_fallback_ranges(&mut hub, &ranges).is_empty());
        assert!(hub.recorders.contains_key(&RegionId(1)));
        let (mut ctx, read_rx, cpu_rx) =
            new_auto_split_controller_ctx(vec![gen_read_stats(1, vec![range.clone()])], vec![]);
        assert!(
            hub.flush_with_thread_usage(
                &mut ctx,
                &read_rx,
                &cpu_rx,
                &validator,
                ThreadUsage(0.0),
                ThreadUsage(1.0),
            )
            .1
            .is_empty()
        );
        hub.clear();
        assert!(!hub.recorders.contains_key(&RegionId(1)));
        assert!(hub.should_suppress_cpu_top_fallback(RegionId(1), &range));

        let suppressed_before = LOAD_BASE_SPLIT_EVENT
            .cpu_top_fallback_suppressed_repeat
            .get();
        assert!(flush_cpu_fallback_ranges(&mut hub, &ranges).is_empty());
        assert!(flush_cpu_fallback_ranges(&mut hub, &ranges).is_empty());
        assert_eq!(
            LOAD_BASE_SPLIT_EVENT
                .cpu_top_fallback_suppressed_repeat
                .get(),
            suppressed_before + 1
        );

        // Build an active recorder, then simulate unified_read_pool_thread_usage
        // dipping below the 0.40 threshold for 1s while ReadStats and RawRecords
        // arrive.
        assert!(flush_cpu_fallback_ranges(&mut hub, &ranges).is_empty());
        assert!(hub.recorders.contains_key(&RegionId(1)));
        let (mut ctx, read_rx, cpu_rx) = new_auto_split_controller_ctx(
            vec![gen_read_stats(1, vec![range.clone()])],
            vec![gen_cpu_stats(1, vec![range.clone()], vec![100])],
        );
        assert!(
            hub.flush_with_thread_usage(
                &mut ctx,
                &read_rx,
                &cpu_rx,
                &validator,
                ThreadUsage(0.0),
                ThreadUsage(0.39),
            )
            .1
            .is_empty()
        );
        hub.clear();
        assert!(!hub.recorders.contains_key(&RegionId(1)));
        assert!(hub.should_suppress_cpu_top_fallback(RegionId(1), &range));

        let suppressed_before = LOAD_BASE_SPLIT_EVENT
            .cpu_top_fallback_suppressed_repeat
            .get();
        assert!(flush_cpu_fallback_ranges(&mut hub, &ranges).is_empty());
        assert!(flush_cpu_fallback_ranges(&mut hub, &ranges).is_empty());
        assert_eq!(
            LOAD_BASE_SPLIT_EVENT
                .cpu_top_fallback_suppressed_repeat
                .get(),
            suppressed_before + 1
        );

        // Once 2 * detect_times elapses, suppression lifts on the next hot burst.
        let interval = hub.cpu_top_fallback_suppress_interval();
        hub.cpu_top_fallback_suppressions
            .get_mut(&RegionId(1))
            .unwrap()[0]
            .last_attempt_time = Instant::now_coarse() - interval - Duration::from_secs(1);
        assert!(flush_cpu_fallback_ranges(&mut hub, &ranges).is_empty());
        assert_eq!(flush_cpu_fallback_ranges(&mut hub, &ranges).len(), 1);
    }

    #[test]
    fn test_cpu_top_fallback_suppressed_region_does_not_block_next_candidate() {
        let _metric_guard = crate::store::LOAD_SPLIT_METRIC_TEST_MUTEX
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut hub = cpu_fallback_controller();
        let range = build_key_range(b"a", b"m", false);
        assert_eq!(
            flush_cpu_fallback_ranges(&mut hub, &[(1, range.clone(), 100)]).len(),
            1
        );
        let splits =
            flush_cpu_fallback_ranges(&mut hub, &[(1, range.clone(), 100), (2, range.clone(), 90)]);
        assert_eq!(splits.len(), 1);
        match &splits[0] {
            SplitInfo::KeyRange {
                region_id,
                key_range,
            } => {
                assert_eq!(region_id.0, 2);
                assert_eq!(key_range, &range);
            }
            SplitInfo::SplitKey { .. } => panic!("expected CPU-range split candidate"),
        }
    }

    #[test]
    fn test_cpu_top_fallback_suppression_is_bounded_and_reset() {
        let mut hub = cpu_fallback_controller();
        for end in b'b'..=b'k' {
            hub.record_cpu_top_fallback(RegionId(1), &build_key_range(b"a", &[end], false));
        }
        assert_eq!(hub.cpu_top_fallback_suppressions[&RegionId(1)].len(), 8);
        hub.reset_stats();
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
        for sample_num in 0..=DEFAULT_SAMPLE_NUM {
            for _ in 0..100 {
                let sampled_key_ranges = sample(sample_num, key_ranges.clone(), |x| x);
                let all_key_ranges_num = *prefix_sum(key_ranges.iter(), Vec::len).last().unwrap();
                assert_eq!(
                    sampled_key_ranges.len(),
                    std::cmp::min(sample_num, all_key_ranges_num)
                );
            }
        }
    }

    #[test]
    fn test_prefix_sum() {
        let v = [1, 2, 3, 4, 5, 6, 7, 8, 9];
        let expect = [1, 3, 6, 10, 15, 21, 28, 36, 45];
        let pre = prefix_sum(v.iter(), |x| *x);
        for i in 0..v.len() {
            assert_eq!(expect[i], pre[i]);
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
            recorder.record(vec![
                build_key_range(b"a", b"b", false),
                build_key_range(b"b", b"c", false),
            ]);
        }
        assert!(recorder.is_ready());
        let key = recorder.collect(&config);
        assert_eq!(key.as_encoded(), b"b" as &[u8]);
    }

    #[test]
    fn test_clear_removes_stale_recorders() {
        let mut hub = AutoSplitController::default();
        hub.cfg.detect_times = 1;

        let mut stale = Recorder::new(hub.cfg.detect_times);
        stale.create_time = Instant::now_coarse() - Duration::from_secs(3);
        hub.recorders.insert(RegionId(1), stale);
        hub.recorders
            .insert(RegionId(2), Recorder::new(hub.cfg.detect_times));

        hub.clear();

        assert!(!hub.recorders.contains_key(&RegionId(1)));
        assert!(hub.recorders.contains_key(&RegionId(2)));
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
        let point_range = build_key_range(b"p", b"p", false);
        let scan_ranges = vec![
            build_key_range(b"a", b"l", false),
            build_key_range(b"a", b"m", false),
        ];
        let read_stats = vec![
            gen_read_stats(1, vec![point_range.clone()]),
            gen_read_stats(2, scan_ranges.clone()),
        ];
        let cpu_stats = vec![
            gen_cpu_stats(1, vec![point_range], vec![400]),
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
                SplitInfo::KeyRange {
                    region_id,
                    key_range,
                } => {
                    assert_eq!(region_id.0, 2);
                    assert_eq!(key_range, &scan_ranges[1]);
                }
                SplitInfo::SplitKey { .. } => panic!("expected CPU-range split candidate"),
            }
        }

        assert!(hub.recorders.is_empty());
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

        for _ in 0..100 {
            let mut qps_stats_vec = vec![];

            let mut qps_stats = ReadStats::with_sample_num(hub.cfg.sample_num);
            qps_stats.add_query_num(1, build_key_range(b"a", b"b", false), QueryKind::Get);
            qps_stats_vec.push(qps_stats);

            let mut qps_stats = ReadStats::with_sample_num(hub.cfg.sample_num);
            for _ in 0..2000 {
                qps_stats.add_query_num(1, build_key_range(b"b", b"c", false), QueryKind::Get);
            }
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
        qps_stats.add_query_num(1, KeyRange::default(), QueryKind::Get);
        qps_stats_vec.push(qps_stats);
        let mut qps_stats = ReadStats::with_sample_num(hub.cfg.sample_num);
        for _ in 0..2000 {
            qps_stats.add_query_num(1, KeyRange::default(), QueryKind::Get);
        }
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
            let sampled = sample(20, key_ranges.clone(), |x| x);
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
            .map(|_| vec![build_key_range(b"a", b"b", false)])
            .collect();
        let sampled_key_ranges = sample(9_999, key_ranges, |x| x);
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
        let num = 100;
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
        assert_eq!(Samples::from(key_ranges).0.len(), 0);

        let key_ranges = vec![build_key_range(b"a", b"b", false)];
        assert_eq!(Samples::from(key_ranges).0.len(), 2);

        let key_ranges = vec![
            build_key_range(b"a", b"a", false),
            build_key_range(b"b", b"c", false),
        ];
        assert_eq!(Samples::from(key_ranges).0.len(), 3);
    }

    #[test]
    fn test_add_query() {
        let region_id = 1;
        let mut r = ReadStats::default();
        let key_ranges = build_key_ranges(b"a", b"a", r.sample_num);
        r.add_query_num_batch(region_id, key_ranges, QueryKind::Get);
        let key_ranges = build_key_ranges(b"b", b"b", r.sample_num * 1000);
        r.add_query_num_batch(region_id, key_ranges, QueryKind::Get);
        let samples = &r.region_infos.get(&region_id).unwrap().key_ranges;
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
            .insert(RegionId(1), Recorder::new(1));
        auto_split_controller
            .grpc_thread_usage_vec
            .push(ThreadUsage(1.0));
        auto_split_controller
            .record_cpu_top_fallback(RegionId(1), &build_key_range(b"a", b"m", false));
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
        assert!(
            auto_split_controller
                .cpu_top_fallback_suppressions
                .is_empty()
        );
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

        let (sender, receiver) = std::sync::mpsc::channel();
        let mut auto_split_controller =
            AutoSplitController::new(split_cfg_manager, 0, 1, Some(receiver));
        auto_split_controller
            .record_cpu_top_fallback(RegionId(1), &build_key_range(b"a", b"m", false));
        sender.send(2).unwrap();
        sender.send(3).unwrap();
        sender.send(4).unwrap();
        assert_eq!(
            auto_split_controller.refresh_and_check_cfg(),
            SplitConfigChange::ResetStats,
        );
        assert_eq!(auto_split_controller.max_unified_read_pool_thread_count, 4);
        assert!(
            auto_split_controller
                .cpu_top_fallback_suppressions
                .is_empty()
        );
        assert_eq!(
            auto_split_controller.refresh_and_check_cfg(),
            SplitConfigChange::Noop,
        );

        sender.send(3).unwrap();
        sender.send(4).unwrap();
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
    fn test_collect_cpu_stats() {
        let mut auto_split_controller = AutoSplitController::default();

        let (mut ctx, _, cpu_stats_receiver) = new_auto_split_controller_ctx(vec![], vec![]);
        let region_cpu_map = auto_split_controller.collect_cpu_stats(&mut ctx, &cpu_stats_receiver);
        assert!(region_cpu_map.is_empty());

        let ab_key_range_tag = Arc::new(TagInfos::new(
            0,
            1,
            0,
            vec![(b"a".to_vec(), b"b".to_vec())],
            Arc::new(vec![]),
        ));
        let cd_key_range_tag = Arc::new(TagInfos::new(
            0,
            1,
            0,
            vec![(b"c".to_vec(), b"d".to_vec())],
            Arc::new(vec![]),
        ));
        let multiple_key_ranges_tag = Arc::new(TagInfos::new(
            0,
            1,
            0,
            vec![
                (b"a".to_vec(), b"b".to_vec()),
                (b"c".to_vec(), b"d".to_vec()),
            ],
            Arc::new(vec![]),
        ));
        let empty_key_range_tag = Arc::new(TagInfos::new(0, 1, 0, vec![], Arc::new(vec![])));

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
                region_cpu_map.get(&RegionId(1)).unwrap().0,
                CpuUsage((test_case.0 + test_case.1 + test_case.2) as f64 / 100.0),
                "test_collect_cpu_stats case: {}",
                i
            );
            assert_eq!(
                region_cpu_map.get(&RegionId(1)).unwrap().1,
                test_case.4,
                "test_collect_cpu_stats case: {}",
                i
            );
        }
    }

    #[test]
    fn test_request_key_span_handles_order_and_unbounded_end() {
        let ranges = vec![
            (b"m".to_vec(), b"n".to_vec()),
            (b"a".to_vec(), b"b".to_vec()),
            (b"x".to_vec(), b"z".to_vec()),
        ];
        assert_eq!(
            request_key_span(&ranges),
            Some((b"a".as_slice(), b"z".as_slice()))
        );

        let points = vec![
            (b"z".to_vec(), b"z".to_vec()),
            (b"a".to_vec(), b"a".to_vec()),
        ];
        assert_eq!(
            request_key_span(&points),
            Some((b"a".as_slice(), b"z".as_slice()))
        );
        let (start, end) = request_key_span(&points).unwrap();
        assert!(!is_point_range(&build_key_range(start, end, false)));
        assert!(is_point_range(&build_key_range(b"a", b"a", false)));
        assert!(!is_point_range(&KeyRange::default()));

        let unbounded = vec![(b"m".to_vec(), Vec::new()), (b"a".to_vec(), b"b".to_vec())];
        assert_eq!(
            request_key_span(&unbounded),
            Some((b"a".as_slice(), b"".as_slice()))
        );
        assert_eq!(request_key_span(&[]), None);
    }

    #[test]
    fn test_hottest_range_prefers_non_point_on_cpu_tie() {
        let tied_cpu = CpuTime(100);
        let point = true;
        let non_point = false;

        assert!(should_replace_hottest_range(
            tied_cpu, non_point, tied_cpu, point
        ));
        assert!(!should_replace_hottest_range(
            tied_cpu, point, tied_cpu, non_point
        ));
        assert!(!should_replace_hottest_range(
            tied_cpu, non_point, tied_cpu, non_point
        ));
        assert!(!should_replace_hottest_range(
            CpuTime(101),
            point,
            tied_cpu,
            non_point,
        ));
        assert!(should_replace_hottest_range(
            CpuTime(500),
            non_point,
            CpuTime(600),
            point,
        ));
    }

    #[test]
    fn test_collect_cpu_stats_prefers_non_point_on_cpu_tie() {
        let point_range = build_key_range(b"p", b"p", false);
        let scan_range = build_key_range(b"a", b"z", false);
        let cpu_stats = gen_cpu_stats(1, vec![point_range, scan_range.clone()], vec![100, 100]);
        let (mut ctx, _, cpu_stats_receiver) =
            new_auto_split_controller_ctx(vec![], vec![cpu_stats]);
        let mut controller = AutoSplitController::default();

        let region_cpu_map = controller.collect_cpu_stats(&mut ctx, &cpu_stats_receiver);

        assert_eq!(region_cpu_map[&RegionId(1)].1, Some(scan_range));
    }

    #[test]
    fn test_collect_cpu_stats_hotter_point_does_not_hide_scan() {
        let point_range = build_key_range(b"p", b"p", false);
        let scan_range = build_key_range(b"a", b"z", false);
        let cpu_stats = gen_cpu_stats(1, vec![point_range, scan_range.clone()], vec![600, 500]);
        let (mut ctx, _, cpu_stats_receiver) =
            new_auto_split_controller_ctx(vec![], vec![cpu_stats]);
        let mut controller = AutoSplitController::default();

        let region_cpu_map = controller.collect_cpu_stats(&mut ctx, &cpu_stats_receiver);

        assert_eq!(region_cpu_map[&RegionId(1)].1, Some(scan_range));
        // 100ms window, 600ms point + 500ms scan.
        assert!((region_cpu_map[&RegionId(1)].0.0 - 11.0).abs() < 1e-9);
        assert!((region_cpu_map[&RegionId(1)].2.0 - 5.0).abs() < 1e-9);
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
            SplitInfo::KeyRange { key_range, .. } => {
                assert_eq!(key_range, &build_key_range(b"a", b"z", false));
            }
            SplitInfo::SplitKey { .. } => panic!("expected CPU-range split candidate"),
        }
    }

    #[test]
    fn test_cpu_fallback_skips_scan_that_is_not_itself_busy() {
        let _metric_guard = crate::store::LOAD_SPLIT_METRIC_TEST_MUTEX
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let not_busy_before = LOAD_BASE_SPLIT_EVENT.cpu_fallback_span_not_busy.get();
        let (split_infos, _) = flush_cpu_fallback_only(990, 10);
        assert!(split_infos.is_empty());
        assert_eq!(
            LOAD_BASE_SPLIT_EVENT.cpu_fallback_span_not_busy.get(),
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
        assert!(ctx.cpu_stats_cache.region_cpu_map.is_empty());
        assert!(
            ctx.cpu_stats_cache
                .hottest_key_range_cpu_time_map
                .is_empty()
        );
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
        let mut ctx = AutoSplitControllerContext::new(batch_limit);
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

            loop {
                let (batch, cache) = ctx.batch_recv_cpu_stats(&cpu_stats_receiver);
                if batch.is_empty() {
                    break;
                }
                assert!(
                    batch.len() == batch_limit || (len > 0 && batch.len() == len % batch_limit),
                    "{:?}",
                    (len, batch.len())
                );
                assert!(cache.region_cpu_map.is_empty());
                assert!(cache.hottest_key_range_cpu_time_map.is_empty());
                // The cache should be cleared at the start of each batch_recv_cpu_stats call.
                cache
                    .region_cpu_map
                    .insert(RegionId(1), (CpuUsage(0.0), None, CpuUsage(0.0)));
                cache
                    .hottest_key_range_cpu_time_map
                    .insert(RegionId(1), CpuTime(1));
            }
            assert_eq!(
                cpu_stats_receiver.try_recv().unwrap_err(),
                TryRecvError::Empty
            );
        }
    }

    #[test]
    fn test_auto_split_controller_empty_region_cpu_map() {
        let mut ctx = AutoSplitControllerContext::new(1);
        ctx.cpu_stats_cache
            .region_cpu_map
            .insert(RegionId(1), (CpuUsage(0.0), None, CpuUsage(0.0)));
        assert!(ctx.empty_region_cpu_map().is_empty());
    }

    #[test]
    fn test_auto_split_controller_empty_gc() {
        let mut ctx = AutoSplitControllerContext::new(1);
        ctx.cpu_stats_cache
            .region_cpu_map
            .insert(RegionId(1), (CpuUsage(0.0), None, CpuUsage(0.0)));
        ctx.cpu_stats_cache
            .hottest_key_range_cpu_time_map
            .insert(RegionId(1), CpuTime(1));
        ctx.cpu_stats_vec.push(Arc::new(RawRecords::default()));
        ctx.read_stats_vec.push(ReadStats::default());

        ctx.last_gc_time = Instant::now_coarse();
        ctx.maybe_gc();

        assert!(!ctx.cpu_stats_cache.region_cpu_map.is_empty());
        assert!(
            !ctx.cpu_stats_cache
                .hottest_key_range_cpu_time_map
                .is_empty()
        );
        assert!(!ctx.cpu_stats_vec.is_empty());
        assert!(!ctx.read_stats_vec.is_empty());

        ctx.last_gc_time = Instant::now_coarse() - 2 * ctx.gc_duration;
        ctx.maybe_gc();

        assert!(ctx.cpu_stats_cache.region_cpu_map.is_empty());
        assert!(
            ctx.cpu_stats_cache
                .hottest_key_range_cpu_time_map
                .is_empty()
        );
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
        hub.recorders.insert(RegionId(1), Recorder::new(1));
        hub.grpc_thread_usage_vec.push(ThreadUsage(1.0));
        ctx.read_stats_vec.push(ReadStats::default());
        ctx.cpu_stats_vec.push(Arc::new(RawRecords::default()));
        ctx.cpu_stats_cache
            .region_cpu_map
            .insert(RegionId(1), (CpuUsage(1.0), None, CpuUsage(0.0)));
        ctx.cpu_stats_cache
            .hottest_key_range_cpu_time_map
            .insert(RegionId(1), CpuTime(100));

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
        assert!(ctx.cpu_stats_cache.region_cpu_map.is_empty());
        assert!(
            ctx.cpu_stats_cache
                .hottest_key_range_cpu_time_map
                .is_empty()
        );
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
    fn test_flush_removes_recorder_disabled_by_validator() {
        let mut hub = AutoSplitController::default();
        hub.cfg.enable_load_based_split = true;
        hub.recorders.insert(RegionId(1), Recorder::new(1));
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

        assert!(!hub.recorders.contains_key(&RegionId(1)));
    }
}
