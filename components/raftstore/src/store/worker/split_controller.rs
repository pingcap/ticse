// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{collections::HashMap, convert::TryFrom, sync::Arc, time::Duration};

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

// RegionInfo maintains up to sample_num key ranges by reservoir sampling and
// tracks query and flow statistics.
#[derive(Debug, Clone)]
pub struct RegionInfo {
    pub sample_num: usize,
    pub query_stats: QueryStats,
    pub key_ranges: Vec<KeyRange>,
    pub flow: FlowStatistics,
    report_interval: Duration,
}

impl RegionInfo {
    fn new(sample_num: usize) -> RegionInfo {
        RegionInfo {
            sample_num,
            query_stats: QueryStats::default(),
            key_ranges: Vec::new(),
            flow: FlowStatistics::default(),
            report_interval: Duration::from_secs(1),
        }
    }

    pub fn get_read_qps(&self) -> usize {
        self.normalize_per_second(self.query_stats.get_read_query_num() as u128)
    }

    /// Returns the read bytes normalized to a one-second reporting interval.
    pub fn get_read_bytes_per_sec(&self) -> usize {
        self.normalize_per_second(self.flow.read_bytes as u128)
    }

    fn normalize_per_second(&self, value: u128) -> usize {
        let duration_nanos = self.report_interval.as_nanos();
        if duration_nanos == 0 {
            return value.min(usize::MAX as u128) as usize;
        }
        let value_per_sec =
            value.saturating_mul(Duration::from_secs(1).as_nanos()) / duration_nanos;
        value_per_sec.min(usize::MAX as u128) as usize
    }

    pub fn get_key_ranges_mut(&mut self) -> &mut Vec<KeyRange> {
        &mut self.key_ranges
    }

    fn add_key_ranges(&mut self, key_ranges: Vec<KeyRange>) {
        self.add_key_ranges_with_rng(key_ranges, &mut rand::thread_rng());
    }

    fn add_key_ranges_with_rng<R: Rng + ?Sized>(&mut self, key_ranges: Vec<KeyRange>, rng: &mut R) {
        if !key_ranges.is_empty() && self.key_ranges.capacity() == 0 {
            // Most Regions only see flow or query-count updates. Allocate the
            // reservoir only when range sampling is actually enabled.
            self.key_ranges
                .reserve(self.sample_num.min(DEFAULT_SAMPLE_NUM));
        }
        for (i, key_range) in key_ranges.into_iter().enumerate() {
            // Reservoir weights are based on the raw number of observations.
            // Rate normalization is only for load-threshold evaluation.
            let n = usize::try_from(self.query_stats.get_read_query_num())
                .unwrap_or(usize::MAX)
                .saturating_add(i);
            if self.key_ranges.len() < self.sample_num {
                self.key_ranges.push(key_range);
            } else {
                // This is the (n + 1)th observation, so it must be selected with
                // probability sample_num / (n + 1).
                let j = rng.gen_range(0..=n);
                if j < self.sample_num {
                    self.key_ranges[j] = key_range;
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
    // There are four methods that can insert a `RegionInfo` into the map:
    //   1. add_query_num
    //   2. add_query_num_batch
    //   3. add_query_count
    //   4. add_flow
    // The count-only and flow methods do not update `key_ranges`, so callers
    // must handle a `RegionInfo` without sampled ranges.
    pub region_infos: HashMap<RegionPeerId, RegionInfo>,
    pub sample_num: usize,
    pub region_buckets: HashMap<RegionPeerId, BucketStat>,
}

impl ReadStats {
    pub fn with_sample_num(sample_num: usize) -> Self {
        ReadStats {
            region_infos: HashMap::default(),
            region_buckets: HashMap::default(),
            sample_num,
        }
    }

    pub fn add_query_num(&mut self, peer: RegionPeerId, key_range: KeyRange, kind: QueryKind) {
        self.add_query_num_batch(peer, vec![key_range], kind);
    }

    pub fn add_query_num_batch(
        &mut self,
        peer: RegionPeerId,
        key_ranges: Vec<KeyRange>,
        kind: QueryKind,
    ) {
        let sample_num = self.sample_num;
        let query_num = key_ranges.len() as u64;
        let region_info = self
            .region_infos
            .entry(peer)
            .or_insert_with(|| RegionInfo::new(sample_num));
        if is_read_query(kind) {
            region_info.add_key_ranges(key_ranges);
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
        for region_info in self.region_infos.values_mut() {
            region_info.report_interval = report_interval;
        }
    }
}

impl Default for ReadStats {
    fn default() -> ReadStats {
        ReadStats {
            sample_num: get_sample_num(),
            region_infos: HashMap::default(),
            region_buckets: HashMap::default(),
        }
    }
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
    use rand::rngs::mock::StepRng;

    use super::*;

    #[test]
    fn test_read_qps_uses_report_interval() {
        let peer = RegionPeerId::new(1, 2);
        let mut read_stats = ReadStats::with_sample_num(1);
        read_stats.add_query_num_batch(peer, vec![KeyRange::default(); 6], QueryKind::Get);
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

        region_info.add_key_ranges(vec![KeyRange::default()]);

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
        region_info.add_key_ranges_with_rng(vec![first.clone(), second], &mut rng);

        assert_eq!(region_info.key_ranges, vec![first]);
    }
}
