// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    collections::HashMap,
    convert::TryFrom,
    num::NonZeroU64,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use kvproto::{
    kvrpcpb::{Context, KeyRange},
    metapb,
    pdpb::QueryKind,
};
use pd_client::{BucketMeta, BucketStat, merge_bucket_stats, new_bucket_stats};
use rand::Rng;
use tikv_util::store::{QueryStats, is_read_query};

use crate::store::worker::{
    FlowStatistics,
    split_config::{DEFAULT_SAMPLE_NUM, get_sample_num},
};

const DEFAULT_REPORT_INTERVAL: Duration = Duration::from_secs(1);

// RegionInfo maintains up to sample_num key ranges by reservoir sampling and
// tracks query and flow statistics.
#[derive(Debug, Clone)]
pub struct RegionInfo {
    pub sample_num: usize,
    pub query_stats: QueryStats,
    pub key_ranges: Vec<KeyRange>,
    pub flow: FlowStatistics,
    /// Wall-clock interval covered by these counters.
    pub report_interval: Duration,
}

impl RegionInfo {
    fn new(sample_num: usize) -> RegionInfo {
        RegionInfo {
            sample_num,
            query_stats: QueryStats::default(),
            key_ranges: Vec::new(),
            flow: FlowStatistics::default(),
            report_interval: DEFAULT_REPORT_INTERVAL,
        }
    }

    pub fn get_read_qps(&self) -> usize {
        Self::normalize_per_second(
            self.query_stats.get_read_query_num() as u128,
            self.report_interval,
        )
    }

    /// Returns the read bytes normalized to a one-second reporting interval.
    pub fn get_read_bytes_per_sec(&self) -> usize {
        Self::normalize_per_second(self.flow.read_bytes as u128, self.report_interval)
    }

    /// Converts accumulated observations into a rate for the reporting window.
    pub fn normalize_per_second(value: u128, interval: Duration) -> usize {
        if interval < Duration::from_millis(1) {
            return 0;
        }
        let value_per_sec =
            value.saturating_mul(DEFAULT_REPORT_INTERVAL.as_nanos()) / interval.as_nanos();
        value_per_sec.min(usize::MAX as u128) as usize
    }

    fn sample_key_ranges<T>(
        &mut self,
        observations: impl ExactSizeIterator<Item = T>,
        mut build: impl FnMut(T) -> KeyRange,
        rng: &mut impl Rng,
    ) {
        if observations.len() != 0 && self.key_ranges.capacity() == 0 {
            // Most Regions only see flow or query-count updates. Allocate the
            // reservoir only when range sampling is actually enabled.
            self.key_ranges
                .reserve(self.sample_num.min(DEFAULT_SAMPLE_NUM));
        }
        for (i, observation) in observations.enumerate() {
            // Reservoir weights are based on the raw number of observations.
            // Rate normalization is only for load-threshold evaluation.
            let n = usize::try_from(self.query_stats.get_read_query_num())
                .unwrap_or(usize::MAX)
                .saturating_add(i);
            if self.key_ranges.len() < self.sample_num {
                self.key_ranges.push(build(observation));
            } else {
                // This is the (n + 1)th observation, so it must be selected with
                // probability sample_num / (n + 1).
                let j = rng.gen_range(0..=n);
                if j < self.sample_num {
                    self.key_ranges[j] = build(observation);
                }
            }
        }
    }

    fn add_query_num(&mut self, kind: QueryKind, query_num: u64) {
        self.query_stats.add_query_num(kind, query_num);
    }
}

/// The Region and local peer that a buffered statistics sample targets.
/// A request with no peer ID can still contribute to store totals.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RegionPeerId {
    pub region_id: u64,
    pub peer_id: u64,
}

impl RegionPeerId {
    /// Identifies a peer within a Region.
    pub fn new(region_id: u64, peer_id: u64) -> Self {
        Self { region_id, peer_id }
    }
}

impl From<&Context> for RegionPeerId {
    fn from(ctx: &Context) -> Self {
        Self::new(ctx.get_region_id(), ctx.get_peer().get_id())
    }
}

#[derive(Clone, Debug)]
pub struct ReadStats {
    // Keep observations for different peers in the same Region separate.
    pub region_infos: HashMap<RegionPeerId, RegionInfo>,
    pub sample_num: usize,
    /// Identifies successive reporting windows from the same producer.
    pub source_id: Option<NonZeroU64>,
    /// Duration of this reporting window, including time with no reads for a
    /// peer.
    pub report_interval: Duration,
    pub region_buckets: HashMap<RegionPeerId, BucketStat>,
}

impl ReadStats {
    pub fn with_sample_num(sample_num: usize) -> Self {
        ReadStats {
            region_infos: HashMap::default(),
            region_buckets: HashMap::default(),
            sample_num,
            source_id: None,
            report_interval: DEFAULT_REPORT_INTERVAL,
        }
    }

    /// Records every observation and builds ranges only for reservoir
    /// selections.
    pub fn add_sampled_queries<T>(
        &mut self,
        peer: RegionPeerId,
        kind: QueryKind,
        observations: impl ExactSizeIterator<Item = T>,
        build: impl FnMut(T) -> KeyRange,
    ) {
        let sample_num = self.sample_num;
        let query_num = observations.len() as u64;
        let region_info = self
            .region_infos
            .entry(peer)
            .or_insert_with(|| RegionInfo::new(sample_num));
        if is_read_query(kind) {
            region_info.sample_key_ranges(observations, build, &mut rand::thread_rng());
        }
        region_info.add_query_num(kind, query_num);
    }

    /// Records query counts without allocating or sampling key ranges.
    pub fn add_query_count(&mut self, peer: RegionPeerId, kind: QueryKind, query_num: u64) {
        let sample_num = self.sample_num;
        let region_info = self
            .region_infos
            .entry(peer)
            .or_insert_with(|| RegionInfo::new(sample_num));
        region_info.add_query_num(kind, query_num);
    }

    pub fn add_flow(
        &mut self,
        peer: RegionPeerId,
        buckets: Option<&Arc<BucketMeta>>,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        write: &FlowStatistics,
        data: &FlowStatistics,
    ) {
        let num = self.sample_num;
        let region_info = self
            .region_infos
            .entry(peer)
            .or_insert_with(|| RegionInfo::new(num));
        region_info.flow.add(write);
        region_info.flow.add(data);
        if let Some(buckets) = buckets {
            let bucket_stat = self.region_buckets.entry(peer).or_insert_with(|| {
                let stats = new_bucket_stats(buckets);
                BucketStat::new(buckets.clone(), stats)
            });
            if bucket_stat.meta < *buckets {
                let stats = new_bucket_stats(buckets);
                let mut new = BucketStat::new(buckets.clone(), stats);
                merge_bucket_stats(
                    &new.meta.keys,
                    &mut new.stats,
                    &bucket_stat.meta.keys,
                    &bucket_stat.stats,
                );
                *bucket_stat = new;
            }
            let mut delta = metapb::BucketStats::default();
            delta.set_read_bytes(vec![(write.read_bytes + data.read_bytes) as u64]);
            delta.set_read_keys(vec![(write.read_keys + data.read_keys) as u64]);
            let start = start.unwrap_or_default();
            let end = end.unwrap_or_default();
            merge_bucket_stats(
                &bucket_stat.meta.keys,
                &mut bucket_stat.stats,
                &[start, end],
                &delta,
            );
        }
    }

    pub fn is_empty(&self) -> bool {
        self.region_infos.is_empty()
    }

    /// Sets the wall-clock duration covered by the accumulated read statistics.
    ///
    /// Manually constructed statistics use a one-second duration by default.
    /// Producers with a different reporting cadence must set the actual
    /// duration before reporting so query and byte rates can be normalized
    /// consistently.
    pub fn set_report_interval(&mut self, report_interval: Duration) {
        self.report_interval = report_interval;
        for region_info in self.region_infos.values_mut() {
            region_info.report_interval = report_interval;
        }
    }
}

impl Default for ReadStats {
    fn default() -> ReadStats {
        Self::with_sample_num(get_sample_num())
    }
}

/// Allocates an identity for a producer of read statistics windows.
pub fn next_read_stats_source_id() -> NonZeroU64 {
    static NEXT_ID: AtomicU64 = AtomicU64::new(1);
    NonZeroU64::new(NEXT_ID.fetch_add(1, Ordering::Relaxed)).unwrap()
}

#[derive(Clone, Debug, Default)]
pub struct WriteStats {
    pub region_infos: HashMap<RegionPeerId, QueryStats>,
}

impl WriteStats {
    pub fn add_query_num(&mut self, peer: RegionPeerId, kind: QueryKind) {
        let query_stats = self.region_infos.entry(peer).or_default();
        query_stats.add_query_num(kind, 1);
    }

    pub fn is_empty(&self) -> bool {
        self.region_infos.is_empty()
    }
}

#[derive(PartialEq, Debug)]
pub enum SplitConfigChange {
    Noop,
    ResetStats,
}

#[cfg(test)]
mod tests {
    use rand::{
        SeedableRng,
        rngs::{StdRng, mock::StepRng},
    };

    use super::*;

    fn range_for_sample(sample: u8) -> KeyRange {
        let mut range = KeyRange::default();
        range.set_start_key(vec![sample]);
        range
    }

    #[test]
    fn test_presampled_reservoir_matches_eager_observations() {
        let mut eager = RegionInfo::new(5);
        let mut lazy = RegionInfo::new(5);
        let mut eager_rng = StdRng::seed_from_u64(42);
        let mut lazy_rng = eager_rng.clone();
        let mut built = 0;
        for i in 0..100u8 {
            eager.sample_key_ranges(
                std::iter::once(range_for_sample(i)),
                |range| range,
                &mut eager_rng,
            );
            lazy.sample_key_ranges(
                std::iter::once(i),
                |i| {
                    built += 1;
                    range_for_sample(i)
                },
                &mut lazy_rng,
            );
            assert_eq!(eager.key_ranges, lazy.key_ranges);
            eager.add_query_num(QueryKind::Get, 1);
            lazy.add_query_num(QueryKind::Get, 1);
        }
        assert!((5..100).contains(&built));
    }

    #[test]
    fn test_sample_key_ranges_batch_matches_sequential_observations() {
        let mut sequential = RegionInfo::new(5);
        let mut batched = RegionInfo::new(5);
        let mut sequential_rng = StdRng::seed_from_u64(42);
        let mut batch_rng = sequential_rng.clone();
        for batch in [0..3, 3..23, 23..100] {
            for i in batch.clone() {
                sequential.sample_key_ranges(
                    std::iter::once(i),
                    range_for_sample,
                    &mut sequential_rng,
                );
                sequential.add_query_num(QueryKind::Get, 1);
            }
            let count = batch.len() as u64;
            batched.sample_key_ranges(batch, range_for_sample, &mut batch_rng);
            batched.add_query_num(QueryKind::Get, count);
            assert_eq!(batched.key_ranges, sequential.key_ranges);
        }
    }

    #[test]
    fn test_read_qps_uses_report_interval() {
        let peer = RegionPeerId::new(1, 2);
        let mut read_stats = ReadStats::with_sample_num(1);
        read_stats.add_query_count(peer, QueryKind::Get, 6);
        read_stats
            .region_infos
            .get_mut(&peer)
            .unwrap()
            .flow
            .read_bytes = 120;

        assert_eq!(read_stats.region_infos[&peer].get_read_qps(), 6);
        assert_eq!(read_stats.region_infos[&peer].get_read_bytes_per_sec(), 120);

        read_stats.set_report_interval(Duration::from_secs(2));
        assert_eq!(read_stats.region_infos[&peer].get_read_qps(), 3);
        assert_eq!(read_stats.region_infos[&peer].get_read_bytes_per_sec(), 60);

        read_stats.set_report_interval(Duration::from_millis(500));
        assert_eq!(read_stats.region_infos[&peer].get_read_qps(), 12);
        assert_eq!(read_stats.region_infos[&peer].get_read_bytes_per_sec(), 240);
    }

    #[test]
    fn test_region_info_allocates_reservoir_lazily() {
        let mut region_info = RegionInfo::new(usize::MAX);

        assert_eq!(region_info.sample_num, usize::MAX);
        assert_eq!(region_info.key_ranges.capacity(), 0);

        region_info.sample_key_ranges(0..1, range_for_sample, &mut rand::thread_rng());

        assert_eq!(region_info.key_ranges.capacity(), DEFAULT_SAMPLE_NUM);
    }

    #[test]
    fn test_query_count_does_not_allocate_key_range_reservoir() {
        let mut read_stats = ReadStats::with_sample_num(DEFAULT_SAMPLE_NUM);

        let peer = RegionPeerId::new(1, 2);
        read_stats.add_query_count(peer, QueryKind::Get, 3);

        let region_info = &read_stats.region_infos[&peer];
        assert_eq!(region_info.query_stats.get_read_query_num(), 3);
        assert!(region_info.key_ranges.is_empty());
        assert_eq!(region_info.key_ranges.capacity(), 0);
    }

    #[test]
    fn test_reservoir_sampling_includes_the_current_observation() {
        let mut first = KeyRange::default();
        first.set_start_key(b"first".to_vec());
        let mut second = KeyRange::default();
        second.set_start_key(b"second".to_vec());
        let mut region_info = RegionInfo::new(1);

        // This accepted upper-half value selects index 1 from the inclusive
        // [0, 1] range, so the second observation is not placed in a reservoir of one.
        // An exclusive [0, 1) range would always replace the first observation.
        let mut rng = StepRng::new(1 << 63, 0);
        region_info.sample_key_ranges(
            IntoIterator::into_iter([first.clone(), second]),
            |range| range,
            &mut rng,
        );

        assert_eq!(region_info.key_ranges, vec![first]);
    }
}
