// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{collections::HashMap, convert::TryFrom, sync::Arc, time::Duration};

use kvproto::{kvrpcpb::KeyRange, metapb, pdpb::QueryKind};
use pd_client::{BucketMeta, BucketStat, merge_bucket_stats, new_bucket_stats};
use rand::Rng;
use tikv_util::store::{QueryStats, is_read_query};

use crate::store::{
    util::build_key_range,
    worker::{
        FlowStatistics,
        split_config::{DEFAULT_SAMPLE_NUM, get_sample_num},
    },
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

    fn add_key_ranges(&mut self, key_ranges: impl IntoIterator<Item = KeyRange>) {
        self.add_key_ranges_with_rng(key_ranges, &mut rand::thread_rng());
    }

    fn add_key_ranges_with_rng<R: Rng + ?Sized>(
        &mut self,
        key_ranges: impl IntoIterator<Item = KeyRange>,
        rng: &mut R,
    ) {
        for (i, key_range) in key_ranges.into_iter().enumerate() {
            // Reservoir weights are based on the raw number of observations.
            // Rate normalization is only for load-threshold evaluation.
            let n = usize::try_from(self.query_stats.get_read_query_num())
                .unwrap_or(usize::MAX)
                .saturating_add(i);
            self.add_key_range(n, || key_range, rng);
        }
    }

    fn add_key_range<R: Rng + ?Sized>(
        &mut self,
        previous_queries: usize,
        key_range: impl FnOnce() -> KeyRange,
        rng: &mut R,
    ) {
        if self.sample_num == 0 {
            return;
        }
        if self.key_ranges.len() < self.sample_num {
            if self.key_ranges.capacity() == 0 {
                self.key_ranges
                    .reserve(self.sample_num.min(DEFAULT_SAMPLE_NUM));
            }
            self.key_ranges.push(key_range());
        } else {
            // Construct the range only if this observation enters the reservoir.
            let index = rng.gen_range(0..=previous_queries);
            if index < self.sample_num {
                self.key_ranges[index] = key_range();
            }
        }
    }

    fn add_query_num(&mut self, kind: QueryKind, query_num: u64) {
        self.query_stats.add_query_num(kind, query_num);
    }
}

#[derive(Clone, Debug)]
pub struct ReadStats {
    // RegionID -> RegionInfo
    // Query counts and flow can be recorded without range sampling, so callers
    // must handle a `RegionInfo` without sampled ranges.
    pub region_infos: HashMap<u64, RegionInfo>,
    pub sample_num: usize,
    pub region_buckets: HashMap<u64, BucketStat>,
}

impl ReadStats {
    pub fn with_sample_num(sample_num: usize) -> Self {
        ReadStats {
            region_infos: HashMap::default(),
            region_buckets: HashMap::default(),
            sample_num,
        }
    }

    pub fn add_query_num(&mut self, region_id: u64, key_range: KeyRange, kind: QueryKind) {
        self.add_query_num_batch(region_id, vec![key_range], kind);
    }

    pub fn add_query_num_batch(
        &mut self,
        region_id: u64,
        key_ranges: Vec<KeyRange>,
        kind: QueryKind,
    ) {
        let sample_num = self.sample_num;
        let query_num = key_ranges.len() as u64;
        let region_info = self
            .region_infos
            .entry(region_id)
            .or_insert_with(|| RegionInfo::new(sample_num));
        if is_read_query(kind) {
            region_info.add_key_ranges(key_ranges);
        }
        region_info.add_query_num(kind, query_num);
    }

    /// Records query counts without allocating or sampling key ranges.
    pub fn add_query_count(&mut self, region_id: u64, kind: QueryKind, query_num: u64) {
        let sample_num = self.sample_num;
        let region_info = self
            .region_infos
            .entry(region_id)
            .or_insert_with(|| RegionInfo::new(sample_num));
        region_info.add_query_num(kind, query_num);
    }

    /// Records one Get and its flow with a single Region lookup.
    ///
    /// A missing key disables sampling; missing flow counts a read attempt
    /// that failed before reading data. Bucket statistics are not collected.
    #[inline]
    pub fn add_get(
        &mut self,
        region_id: u64,
        key: Option<&[u8]>,
        flow: Option<(&FlowStatistics, &FlowStatistics)>,
    ) {
        let sample_num = self.sample_num;
        let region_info = self
            .region_infos
            .entry(region_id)
            .or_insert_with(|| RegionInfo::new(sample_num));
        if let Some(key) = key {
            let previous_queries =
                usize::try_from(region_info.query_stats.get_read_query_num()).unwrap_or(usize::MAX);
            region_info.add_key_range(
                previous_queries,
                || build_key_range(key, key, false),
                &mut rand::thread_rng(),
            );
        }
        region_info.add_query_num(QueryKind::Get, 1);
        if let Some((write, data)) = flow {
            region_info.flow.add(write);
            region_info.flow.add(data);
        }
    }

    pub fn add_flow(
        &mut self,
        region_id: u64,
        buckets: Option<&Arc<BucketMeta>>,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        write: &FlowStatistics,
        data: &FlowStatistics,
    ) {
        let num = self.sample_num;
        let region_info = self
            .region_infos
            .entry(region_id)
            .or_insert_with(|| RegionInfo::new(num));
        region_info.flow.add(write);
        region_info.flow.add(data);
        if let Some(buckets) = buckets {
            let bucket_stat = self.region_buckets.entry(region_id).or_insert_with(|| {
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
    pub region_infos: HashMap<u64, QueryStats>,
}

impl WriteStats {
    pub fn add_query_num(&mut self, region_id: u64, kind: QueryKind) {
        let query_stats = self.region_infos.entry(region_id).or_default();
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
        let mut read_stats = ReadStats::with_sample_num(1);
        read_stats.add_query_num_batch(1, vec![KeyRange::default(); 6], QueryKind::Get);
        read_stats.region_infos.get_mut(&1).unwrap().flow.read_bytes = 120;

        assert_eq!(read_stats.region_infos[&1].get_read_qps(), 6);
        assert_eq!(read_stats.region_infos[&1].get_read_bytes_per_sec(), 120);

        read_stats.set_report_interval(Duration::from_secs(2));
        assert_eq!(read_stats.region_infos[&1].get_read_qps(), 3);
        assert_eq!(read_stats.region_infos[&1].get_read_bytes_per_sec(), 60);

        read_stats.set_report_interval(Duration::from_millis(500));
        assert_eq!(read_stats.region_infos[&1].get_read_qps(), 12);
        assert_eq!(read_stats.region_infos[&1].get_read_bytes_per_sec(), 240);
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

        read_stats.add_query_count(1, QueryKind::Get, 3);

        let region_info = &read_stats.region_infos[&1];
        assert_eq!(region_info.query_stats.get_read_query_num(), 3);
        assert!(region_info.key_ranges.is_empty());
        assert_eq!(region_info.key_ranges.capacity(), 0);
    }

    #[test]
    fn test_get_keeps_query_counts_flow_and_optional_samples() {
        let mut read_stats = ReadStats::with_sample_num(2);
        let write = FlowStatistics {
            read_keys: 1,
            read_bytes: 128,
        };
        let data = FlowStatistics {
            read_keys: 2,
            read_bytes: 256,
        };
        for _ in 0..32 {
            read_stats.add_get(1, Some(b"key"), Some((&write, &data)));
            read_stats.add_get(2, None, Some((&write, &data)));
        }
        // A snapshot failure counts as an attempt without adding read flow.
        read_stats.add_get(1, None, None);
        read_stats.add_get(3, None, None);
        read_stats.set_report_interval(Duration::from_secs(2));

        assert_eq!(read_stats.region_infos.len(), 3);
        for region_id in [1, 2] {
            let region = &read_stats.region_infos[&region_id];
            assert_eq!(
                region.query_stats.get_read_query_num(),
                32 + u64::from(region_id == 1)
            );
            assert_eq!(region.flow.read_keys, 96);
            assert_eq!(region.flow.read_bytes, 12_288);
            assert_eq!(region.get_read_bytes_per_sec(), 6_144);
        }
        assert_eq!(read_stats.region_infos[&1].key_ranges.len(), 2);
        assert!(
            read_stats.region_infos[&1]
                .key_ranges
                .iter()
                .all(|range| range == &build_key_range(b"key", b"key", false))
        );
        for region_id in [2, 3] {
            assert_eq!(read_stats.region_infos[&region_id].key_ranges.capacity(), 0);
        }
        let failed = &read_stats.region_infos[&3];
        assert_eq!(failed.query_stats.get_read_query_num(), 1);
        assert_eq!(failed.flow.read_keys, 0);
        assert_eq!(failed.flow.read_bytes, 0);
        assert!(read_stats.region_buckets.is_empty());
    }

    #[test]
    fn test_get_without_reservoir_keeps_query_counts_and_flow() {
        let mut read_stats = ReadStats::with_sample_num(0);
        let flow = FlowStatistics {
            read_keys: 1,
            read_bytes: 64,
        };
        read_stats.add_get(1, Some(b"key"), Some((&flow, &flow)));

        let region = &read_stats.region_infos[&1];
        assert_eq!(region.query_stats.get_read_query_num(), 1);
        assert_eq!(region.flow.read_keys, 2);
        assert_eq!(region.flow.read_bytes, 128);
        assert_eq!(region.key_ranges.capacity(), 0);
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

    #[test]
    fn test_reservoir_constructs_only_retained_ranges() {
        let mut region_info = RegionInfo::new(1);
        let first = build_key_range(b"first", b"first", false);
        region_info.add_key_range(0, || first.clone(), &mut StepRng::new(0, 0));

        // Index one rejects this observation from the full reservoir of one.
        region_info.add_key_range(
            1,
            || panic!("discarded ranges must not be constructed"),
            &mut StepRng::new(1 << 63, 0),
        );
        assert_eq!(region_info.key_ranges, vec![first]);

        let replacement = build_key_range(b"replacement", b"replacement", false);
        region_info.add_key_range(2, || replacement.clone(), &mut StepRng::new(0, 0));
        assert_eq!(region_info.key_ranges, vec![replacement]);

        RegionInfo::new(0).add_key_range(
            0,
            || panic!("a disabled reservoir must not construct ranges"),
            &mut StepRng::new(0, 0),
        );
    }
}
