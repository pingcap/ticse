// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cmp::{Ordering, min},
    collections::{BinaryHeap, HashSet},
    result::Result::Ok,
    slice::{Iter, IterMut},
    sync::{Arc, mpsc::Receiver},
    time::{Duration, SystemTime},
};

use api_version::{ApiV2, KvFormat};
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
use rand::Rng;
use resource_metering::RawRecords;
use tikv_util::{
    config::Tracker,
    debug, info,
    metrics::ThreadInfoStatistics,
    thread_name_prefix::{
        GRPC_SERVER_THREAD, UNIFIED_READ_POOL_THREAD, matches_thread_name_prefix,
    },
    time::Instant,
    warn,
};
use txn_types::Key;

use crate::store::SplitValidator;

const DEFAULT_MAX_SAMPLE_LOOP_COUNT: usize = 10000;
pub const TOP_N: usize = 10;

pub struct EncodedKeyRange {
    start_key: Key,
    end_key: Key,
}

impl From<KeyRange> for EncodedKeyRange {
    fn from(key_range: KeyRange) -> Self {
        Self {
            start_key: encode_key_range_bound(&key_range.start_key),
            end_key: encode_key_range_bound(&key_range.end_key),
        }
    }
}

// Converts a coprocessor key range bound (ApiV2 prefix + raw_user_key) into the
// outer-key format expected by SnapAccess: [ApiV2 prefix] +
// EncodeBytes(raw_user_key).
//
// The coprocessor sends raw (un-encoded) user keys prefixed with the 4-byte
// ApiV2 keyspace ID.  The kvengine stores keys as [ApiV2 prefix] +
// EncodeBytes(raw_user_key), and its iterators strip the first
// KEYSPACE_PREFIX_LEN bytes to get the inner key.
// Calling Key::from_raw_maybe_unbounded on the full [prefix + raw_user_key]
// wrongly EncodeBytes-encodes the prefix too, producing a seek key with 0xFF at
// position 4 that jumps past all stored data.
fn encode_key_range_bound(key: &[u8]) -> Key {
    if let Ok((Some(keyspace_id), raw_key)) = ApiV2::strip_keyspace(key) {
        let encoded = Key::from_raw(raw_key);
        let mut outer = ApiV2::get_txn_keyspace_prefix(keyspace_id);
        outer.extend_from_slice(encoded.into_encoded().as_slice());
        Key::from_encoded(outer)
    } else {
        warn!("expect ApiV2 syntax";
            "key" => log_wrappers::Value::key(key));
        Key::from_encoded_slice(key)
    }
}

impl Default for EncodedKeyRange {
    fn default() -> Self {
        Self {
            start_key: Key::from_encoded(vec![]),
            end_key: Key::from_encoded(vec![]),
        }
    }
}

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

#[inline(always)]
fn prefix_sum_mut<F, T>(iter: IterMut<'_, T>, read: F) -> Vec<usize>
where
    F: Fn(&mut T) -> usize,
{
    let mut sum = 0;
    iter.map(|item| {
        sum += read(item);
        sum
    })
    .collect()
}

// This function uses the distributed/parallel reservoir sampling algorithm.
// It will sample min(sample_num, all_key_ranges_num) key ranges from multiple
// `key_ranges_provider` with the same possibility.
fn sample<F, T>(
    sample_num: usize,
    mut key_ranges_providers: Vec<T>,
    key_ranges_getter: F,
) -> Vec<KeyRange>
where
    F: Fn(&mut T) -> &mut Vec<KeyRange>,
{
    let mut sampled_key_ranges = vec![];
    // Retain the non-empty key ranges.
    // `key_ranges_provider` may return an empty key ranges vector, which will cause
    // the later sampling to fall into a dead loop. So we need to filter it out
    // here.
    key_ranges_providers
        .retain_mut(|key_ranges_provider| !key_ranges_getter(key_ranges_provider).is_empty());
    if key_ranges_providers.is_empty() {
        return sampled_key_ranges;
    }
    let prefix_sum = prefix_sum_mut(key_ranges_providers.iter_mut(), |key_ranges_provider| {
        key_ranges_getter(key_ranges_provider).len()
    });
    // The last sum is the number of all the key ranges.
    let all_key_ranges_num = *prefix_sum.last().unwrap();
    if all_key_ranges_num == 0 {
        return sampled_key_ranges;
    }
    // If the number of key ranges is less than the sample number,
    // we will return them directly without sampling.
    if all_key_ranges_num <= sample_num {
        key_ranges_providers
            .iter_mut()
            .for_each(|key_ranges_provider| {
                sampled_key_ranges.append(key_ranges_getter(key_ranges_provider));
            });
        return sampled_key_ranges;
    }
    // To prevent the sampling from falling into a dead loop.
    let mut sample_loop_count = min(
        sample_num.saturating_mul(100),
        DEFAULT_MAX_SAMPLE_LOOP_COUNT,
    );
    let mut rng = rand::thread_rng();
    // If the number of key ranges is greater than the sample number,
    // we will randomly sample the key ranges.
    while sampled_key_ranges.len() < sample_num && sample_loop_count > 0 {
        sample_loop_count -= 1;
        // Generate a random number in [1, all_key_ranges_num].
        // Starting from 1 is to achieve equal probability.
        // For example, for a `prefix_sum` like [1, 2, 3, 4],
        // if we generate a random number in [0, 4], the probability of choosing the
        // first index is 0.4 rather than 0.25 due to that 0 and 1 will both
        // make `binary_search` get the same result.
        let i = prefix_sum
            .binary_search(&rng.gen_range(1..=all_key_ranges_num))
            .unwrap_or_else(|i| i);
        let key_ranges = key_ranges_getter(&mut key_ranges_providers[i]);
        if !key_ranges.is_empty() {
            let j = rng.gen_range(0..key_ranges.len());
            sampled_key_ranges.push(key_ranges.remove(j)); // Sampling without replacement
        }
    }
    if sample_loop_count == 0 {
        warn!("the number of sampled key ranges could be less than the sample_num, the sampling may fall into a dead loop before";
            "sampled_key_ranges_length" => sampled_key_ranges.len(),
            "sample_num" => sample_num,
        );
    }
    sampled_key_ranges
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
    fn new(key: &[u8]) -> Sample {
        let key = Key::from_encoded_slice(key);
        match key.to_raw() {
            Ok(_) => Sample {
                key,
                left: 0,
                contained: 0,
                right: 0,
            },
            Err(_) => {
                warn!("unencoded key in sample";
                    "key" => log_wrappers::Value::key(key.as_encoded()));
                Sample {
                    key: Key::from_encoded(vec![]),
                    left: 0,
                    contained: 0,
                    right: 0,
                }
            }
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

#[derive(PartialEq, PartialOrd, Copy, Clone, Default)]
pub struct CpuUsage(f64);

#[derive(PartialEq, PartialOrd, Copy, Clone, Default)]
struct ThreadUsage(f64);

pub struct SplitInfo {
    pub region_id: RegionId,
    pub split_key: Option<Key>,
    pub start_key: Option<Key>,
    pub end_key: Option<Key>,
}

impl SplitInfo {
    // Create a SplitInfo with the given region_id and split_key.
    // This is used to split the region with this specified split key later.
    fn with_split_key(region_id: RegionId, split_key: Key) -> Self {
        SplitInfo {
            region_id,
            split_key: Some(split_key),
            start_key: None,
            end_key: None,
        }
    }

    // Create a SplitInfo with the given region_id, start_key and end_key.
    // This is used to split the region on half within the specified start and end
    // keys later.
    fn with_start_end_key(region_id: RegionId, start_key: Key, end_key: Key) -> Self {
        SplitInfo {
            region_id,
            split_key: None,
            start_key: Some(start_key),
            end_key: Some(end_key),
        }
    }
}

// Recorder is used to record the potential split-able key ranges,
// sample and split them according to the split config appropriately.
pub struct Recorder {
    pub detect_times: usize,
    pub key_ranges: Vec<Vec<KeyRange>>,
    pub create_time: SystemTime,
    pub cpu_usage: CpuUsage,
    pub hottest_key_range: Option<EncodedKeyRange>,
}

impl Recorder {
    fn new(detect_times: u64) -> Recorder {
        Recorder {
            detect_times: detect_times as usize,
            key_ranges: vec![],
            create_time: SystemTime::now(),
            cpu_usage: CpuUsage(0.0),
            hottest_key_range: None,
        }
    }

    fn record(&mut self, key_ranges: Vec<KeyRange>) {
        self.key_ranges.push(key_ranges);
    }

    fn update_cpu_usage(&mut self, cpu_usage: CpuUsage) {
        self.cpu_usage = cpu_usage;
    }

    fn update_hottest_key_range(&mut self, key_range: KeyRange) {
        self.hottest_key_range = Some(EncodedKeyRange::from(key_range));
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

pub struct AutoSplitController {
    // RegionID -> Recorder
    pub recorders: HashMap<RegionId, Recorder>,
    pub cfg: SplitConfig,
    cfg_tracker: Tracker<SplitConfig>,
    // Thread-related info
    max_grpc_thread_count: usize,
    max_unified_read_pool_thread_count: usize,
    unified_read_pool_scale_receiver: Option<Receiver<usize>>,
    grpc_thread_usage_vec: Vec<ThreadUsage>,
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
            cfg: config_manager.value().clone(),
            cfg_tracker: config_manager.0.clone().tracker("split_hub".to_owned()),
            max_grpc_thread_count,
            max_unified_read_pool_thread_count,
            unified_read_pool_scale_receiver,
            grpc_thread_usage_vec: vec![],
        }
    }

    pub fn default() -> AutoSplitController {
        AutoSplitController::new(SplitConfigManager::default(), 0, 0, None)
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

    // collect the read stats from read_stats_vec and dispatch them to a Region
    // HashMap.
    fn collect_read_stats(
        ctx: &mut AutoSplitControllerContext,
        read_stats_receiver: &Receiver<ReadStats>,
    ) -> HashMap<RegionId, Vec<RegionInfo>> {
        let read_stats_vec = ctx.batch_recv_read_stats(read_stats_receiver);
        // RegionID -> Vec<RegionInfo>, collect the RegionInfo from different threads.
        let mut region_infos_map = HashMap::default();
        let capacity = read_stats_vec.len();
        for read_stats in read_stats_vec.drain(..) {
            for (region_id, region_info) in read_stats.region_infos {
                let region_infos = region_infos_map
                    .entry(RegionId(region_id))
                    .or_insert_with(|| Vec::with_capacity(capacity));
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
    ) -> &'c HashMap<RegionId, (CpuUsage, Option<KeyRange>)> {
        // RegionID -> (CPU usage, Hottest Key Range), calculate the CPU usage and its
        // hottest key range.
        if !self.should_check_region_cpu() {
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
            cpu_stats.records.iter().for_each(|(tag, record)| {
                // Calculate the Region ID -> CPU Time.
                region_cpu_map
                    .entry(RegionId(tag.region_id))
                    .and_modify(|(cpu_time, _)| cpu_time.0 += record.cpu_time as f64)
                    .or_insert_with(|| (CpuUsage(record.cpu_time as f64), None));
                // Calculate the (Region ID, Key Range) -> CPU Time.
                tag.key_ranges.iter().for_each(|key_range| {
                    region_key_range_cpu_time_map
                        .entry((RegionId(tag.region_id), key_range))
                        .and_modify(|cpu_time: &mut CpuTime| cpu_time.0 += record.cpu_time)
                        .or_insert_with(|| CpuTime(record.cpu_time));
                })
            });
            collect_interval_ms += cpu_stats.duration.as_millis();
        });
        // Calculate the Region CPU usage.
        region_cpu_map.iter_mut().for_each(|(_, (cpu_time, _))| {
            if collect_interval_ms == 0 {
                cpu_time.0 = 0.0;
            } else {
                cpu_time.0 /= collect_interval_ms as f64;
            }
        });
        // Choose the hottest key range for each Region.
        region_key_range_cpu_time_map
            .iter()
            .for_each(|((region_id, key_range), cpu_time)| {
                let hottest_key_range_cpu_time = hottest_key_range_cpu_time_map
                    .entry(*region_id)
                    .or_insert_with(|| CpuTime(0));
                if cpu_time > hottest_key_range_cpu_time {
                    region_cpu_map
                        .entry(*region_id)
                        .and_modify(|(_, old_key_range)| {
                            *old_key_range =
                                Some(build_key_range(&key_range.0, &key_range.1, false));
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
    pub fn flush(
        &mut self,
        ctx: &mut AutoSplitControllerContext,
        read_stats_receiver: &Receiver<ReadStats>,
        cpu_stats_receiver: &Receiver<Arc<RawRecords>>,
        thread_stats: &mut ThreadInfoStatistics,
        split_validator: &SplitValidator,
    ) -> (Vec<usize>, Vec<SplitInfo>) {
        let mut top_cpu_usage = vec![];
        let mut top_qps = BinaryHeap::with_capacity(TOP_N);
        let region_infos_map = Self::collect_read_stats(ctx, read_stats_receiver);
        let region_cpu_map = self.collect_cpu_stats(ctx, cpu_stats_receiver);
        // Prepare some diagnostic info.
        thread_stats.record();
        let (grpc_thread_usage, unified_read_pool_thread_usage) = (
            Self::collect_thread_usage(thread_stats, GRPC_SERVER_THREAD),
            Self::collect_thread_usage(thread_stats, UNIFIED_READ_POOL_THREAD),
        );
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
            let byte = region_infos
                .iter()
                .fold(0, |flow, region_info| flow + region_info.flow.read_bytes);
            region_qps_histogram.observe(qps as f64);
            region_bytes_histogram.observe(byte as f64 / 1024.0);
            let (cpu_usage, hottest_key_range) =
                if let Some((cpu_usage, key_range)) = region_cpu_map.get(&region_id) {
                    region_cpu_histogram.observe(cpu_usage.0 * 1000.0);
                    (*cpu_usage, key_range.clone())
                } else {
                    (CpuUsage(0.0), None)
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

            // 1. If the QPS or the byte does not meet the threshold, skip.
            // 2. If the Unified Read Pool or the region is not hot enough, skip.
            if qps < self.cfg.qps_threshold
                && byte < self.cfg.byte_threshold
                && (!is_unified_read_pool_busy || !is_region_busy)
            {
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
            if let Some(hottest_key_range) = hottest_key_range {
                recorder.update_hottest_key_range(hottest_key_range);
            }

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
                    let default_range = EncodedKeyRange::default();
                    let hottest = recorder
                        .hottest_key_range
                        .as_ref()
                        .unwrap_or(&default_range);
                    info!("load base split region";
                        "region_id" => region_id.0,
                        "qps" => qps,
                        "byte" => byte,
                        "cpu_usage" => cpu_usage.0,
                        "split_key" => log_wrappers::Value::key(key.as_encoded()),
                        "start_key" => log_wrappers::Value::key(hottest.start_key.as_encoded()),
                        "end_key" => log_wrappers::Value::key(hottest.end_key.as_encoded()),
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

            top_qps.push(qps);
        }

        // Check if the top CPU usage region could be split.
        // TODO: avoid unnecessary split by introducing the feedback mechanism from PD.
        if !top_cpu_usage.is_empty() {
            // Only split the top CPU region when the gRPC poll is not busy.
            if !is_grpc_poll_busy {
                // Calculate by using the latest CPU usage.
                top_cpu_usage.sort_unstable_by(|a, b| {
                    let cpu_usage_a = self.recorders.get(a).unwrap().cpu_usage;
                    let cpu_usage_b = self.recorders.get(b).unwrap().cpu_usage;
                    cpu_usage_b.partial_cmp(&cpu_usage_a).unwrap()
                });
                let region_id = top_cpu_usage[0];
                let recorder = self.recorders.get_mut(&region_id).unwrap();
                if let Some(hottest_key_range) = recorder.hottest_key_range.as_ref() {
                    split_infos.push(SplitInfo::with_start_end_key(
                        region_id,
                        hottest_key_range.start_key.clone(),
                        hottest_key_range.end_key.clone(),
                    ));
                    LOAD_BASE_SPLIT_EVENT.ready_to_split_cpu_top.inc();
                    info!("load base split region";
                        "region_id" => region_id.0,
                        "start_key" => log_wrappers::Value::key(hottest_key_range.start_key.as_encoded()),
                        "end_key" => log_wrappers::Value::key(hottest_key_range.end_key.as_encoded()),
                        "cpu_usage" => recorder.cpu_usage.0,
                    );
                } else {
                    LOAD_BASE_SPLIT_EVENT.empty_hottest_key_range.inc();
                }
            } else {
                LOAD_BASE_SPLIT_EVENT.unable_to_split_cpu_top.inc();
            }
            // Clean up the rest top CPU usage recorders.
            for region_id in top_cpu_usage {
                self.recorders.remove(&region_id);
            }
        }

        (top_qps.into_vec(), split_infos)
    }

    pub fn clear(&mut self) {
        let interval = Duration::from_secs(self.cfg.detect_times * 2);
        self.recorders
            .retain(|_, recorder| match recorder.create_time.elapsed() {
                Ok(life_time) => life_time < interval,
                Err(_) => true,
            });
    }

    pub fn refresh_and_check_cfg(&mut self) -> SplitConfigChange {
        let mut cfg_change = SplitConfigChange::Noop;
        if let Some(incoming) = self.cfg_tracker.any_new() {
            if self.cfg.region_cpu_overload_threshold_ratio <= 0.0
                && incoming.region_cpu_overload_threshold_ratio > 0.0
            {
                cfg_change = SplitConfigChange::UpdateRegionCpuCollector(true);
            }
            if self.cfg.region_cpu_overload_threshold_ratio > 0.0
                && incoming.region_cpu_overload_threshold_ratio <= 0.0
            {
                cfg_change = SplitConfigChange::UpdateRegionCpuCollector(false);
            }
            self.cfg = incoming.clone();
        }
        // Adjust with the size change of the Unified Read Pool.
        if let Some(rx) = &self.unified_read_pool_scale_receiver {
            if let Ok(max_thread_count) = rx.try_recv() {
                self.max_unified_read_pool_thread_count = max_thread_count;
            }
        }
        cfg_change
    }
}

#[derive(Default)]
pub struct CpuStatsCache {
    region_cpu_map: HashMap<RegionId, (CpuUsage, Option<KeyRange>)>,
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

    pub fn empty_region_cpu_map(&mut self) -> &HashMap<RegionId, (CpuUsage, Option<KeyRange>)> {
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
