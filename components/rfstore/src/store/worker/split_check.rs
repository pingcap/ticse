// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cmp::Ordering,
    collections::BinaryHeap,
    fmt::{self, Display, Formatter},
    mem,
    sync::Arc,
};

use itertools::Itertools;
use kvengine::{EXTRA_CF, LOCK_CF, WRITE_CF};
use kvproto::{
    metapb::{Region, RegionEpoch},
    pdpb::{CheckPolicy, SplitReason},
};
use online_config::{ConfigChange, OnlineConfig};
use pd_client::{BucketMeta, BucketStat};
use raftstore::coprocessor::{
    Config,
    split_observer::{is_valid_split_key, strip_timestamp_if_exists},
};
use tikv_util::{config::ReadableSize, debug, error, info, warn, worker::Runnable};
use txn_types::Key;

use super::metrics::*;
use crate::{
    router::{RaftRouter, RaftStoreRouter},
    store::{
        Callback, CasualMessage,
        util::{raw_end_key, raw_start_key},
    },
};

#[derive(PartialEq, Eq)]
pub struct KeyEntry {
    key: Vec<u8>,
    pos: usize,
    value_size: usize,
    cf: usize,
}

impl KeyEntry {
    pub fn new(key: Vec<u8>, pos: usize, value_size: usize, cf: usize) -> KeyEntry {
        KeyEntry {
            key,
            pos,
            value_size,
            cf,
        }
    }

    pub fn key(&self) -> &[u8] {
        self.key.as_ref()
    }

    pub fn is_commit_version(&self) -> bool {
        self.cf == WRITE_CF
    }

    pub fn entry_size(&self) -> usize {
        self.value_size + self.key.len()
    }
}

impl PartialOrd for KeyEntry {
    fn partial_cmp(&self, rhs: &KeyEntry) -> Option<Ordering> {
        // BinaryHeap is max heap, so we have to reverse order to get a min heap.
        Some(self.key.cmp(&rhs.key).reverse())
    }
}

impl Ord for KeyEntry {
    fn cmp(&self, rhs: &KeyEntry) -> Ordering {
        self.partial_cmp(rhs).unwrap()
    }
}

struct MergedIterator {
    iters: Vec<(usize, kvengine::read::Iterator)>,
    heap: BinaryHeap<KeyEntry>,
}

impl MergedIterator {
    fn new(
        snap: &kvengine::SnapAccess,
        cfs: &[usize],
        start_key: &[u8],
        end_key: &[u8],
    ) -> MergedIterator {
        let mut iters = Vec::with_capacity(cfs.len());
        let mut heap = BinaryHeap::with_capacity(cfs.len());
        for (pos, &cf) in cfs.iter().enumerate() {
            let mut iter = snap.new_iterator(cf, false, false, None, false);
            iter.set_range(start_key.to_vec().into(), end_key.to_vec().into());
            iter.seek(start_key);
            if iter.valid() {
                let val_len = iter.val().len();
                heap.push(KeyEntry::new(iter.key().to_vec(), pos, val_len, cf));
            }
            iters.push((cf, iter));
        }
        MergedIterator { iters, heap }
    }

    fn next(&mut self) -> Option<KeyEntry> {
        let pos = match self.heap.peek() {
            None => return None,
            Some(e) => e.pos,
        };
        let (cf, iter) = &mut self.iters[pos];
        iter.next();
        if iter.valid() {
            // TODO: avoid copy key.
            let val_len = iter.val().len();
            let mut e = KeyEntry::new(iter.key().to_vec(), pos, val_len, *cf);
            let mut front = self.heap.peek_mut().unwrap();
            mem::swap(&mut e, &mut front);
            Some(e)
        } else {
            self.heap.pop()
        }
    }
}

#[derive(Default, Clone, Debug, PartialEq)]
pub struct BucketRange(pub Vec<u8>, pub Vec<u8>);

#[derive(Default, Clone, Debug, PartialEq)]
pub struct Bucket {
    // new proposed split keys under the bucket for split
    // if it does not need split, it's empty
    pub keys: Vec<Vec<u8>>,
    // total size of the bucket
    pub size: u64,
}

#[derive(Debug, Clone, Default)]
pub struct BucketStatsInfo {
    // the stats is increment flow.
    bucket_stat: Option<BucketStat>,
    // the report bucket stat records the increment stats after last report pd.
    // it will be reset after report pd.
    report_bucket_stat: Option<BucketStat>,
    // avoid the version roll back, it record the last bucket version if bucket stat isn't none.
    last_bucket_version: u64,
}

impl BucketStatsInfo {
    /// returns all bucket ranges those's write_bytes exceed the given
    /// diff_size_threshold.
    pub fn gen_bucket_range_for_update(
        &self,
        region_bucket_max_size: u64,
    ) -> Option<Vec<BucketRange>> {
        let region_buckets = self.bucket_stat.as_ref()?;
        let stats = &region_buckets.stats;
        let keys = &region_buckets.meta.keys;
        let sizes = &region_buckets.meta.sizes;

        let mut suspect_bucket_ranges = vec![];
        assert_eq!(keys.len(), stats.write_bytes.len() + 1);
        for i in 0..stats.write_bytes.len() {
            let estimated_bucket_size = stats.write_bytes[i] + sizes[i];
            if estimated_bucket_size >= region_bucket_max_size {
                suspect_bucket_ranges.push(BucketRange(keys[i].clone(), keys[i + 1].clone()));
            }
        }
        Some(suspect_bucket_ranges)
    }

    #[inline]
    pub fn version(&self) -> u64 {
        self.bucket_stat
            .as_ref()
            .map_or(self.last_bucket_version, |b| b.meta.version)
    }

    #[inline]
    pub fn add_bucket_flow(&mut self, delta: &Option<BucketStat>) {
        if let (Some(buckets), Some(report_buckets), Some(delta)) = (
            self.bucket_stat.as_mut(),
            self.report_bucket_stat.as_mut(),
            delta,
        ) {
            buckets.merge(delta);
            report_buckets.merge(delta);
        }
    }

    #[inline]
    pub fn set_bucket_stat(&mut self, buckets: Option<BucketStat>) {
        self.bucket_stat = buckets.clone();
        if let Some(new_buckets) = buckets {
            self.last_bucket_version = new_buckets.meta.version;
            let mut new_report_buckets = BucketStat::from_meta(new_buckets.meta);
            if let Some(old) = &mut self.report_bucket_stat {
                new_report_buckets.merge(old);
                *old = new_report_buckets;
            } else {
                self.report_bucket_stat = Some(new_report_buckets);
            }
        } else {
            self.report_bucket_stat = None;
        }
    }

    #[inline]
    pub fn report_bucket_stat(&mut self) -> BucketStat {
        let current = self.report_bucket_stat.as_mut().unwrap();
        let delta = current.clone();
        current.clear_stats();
        delta
    }

    #[inline]
    pub fn bucket_stat(&self) -> Option<&BucketStat> {
        self.bucket_stat.as_ref()
    }

    #[inline]
    pub fn bucket_stat_mut(&mut self) -> Option<&mut BucketStat> {
        self.bucket_stat.as_mut()
    }

    pub fn on_refresh_region_buckets(
        &mut self,
        cfg: &Config,
        next_bucket_version: u64,
        buckets: Vec<Bucket>,
        region_epoch: RegionEpoch,
        region: &Region,
        bucket_ranges: Option<Vec<BucketRange>>,
    ) -> bool {
        let change_bucket_version: bool;
        // The region buckets reset after this region happened split or merge.
        // The message should be dropped if it's epoch is lower than the regions.
        // The bucket ranges is none when the region buckets is also none.
        // So this condition indicates that the region buckets needs to refresh not
        // renew.
        if let Some(bucket_ranges) = bucket_ranges {
            if self.bucket_stat.is_some() {
                assert_eq!(buckets.len(), bucket_ranges.len());
                change_bucket_version = self.update_buckets(
                    cfg,
                    next_bucket_version,
                    buckets,
                    region_epoch,
                    &bucket_ranges,
                );
            } else {
                change_bucket_version = true;
                // when the region buckets is none, the exclusive buckets includes all the
                // bucket keys.
                self.init_buckets(cfg, next_bucket_version, buckets, region_epoch, region);
            }
        } else {
            change_bucket_version = true;
            // when the region buckets is none, the exclusive buckets includes all the
            // bucket keys.
            self.init_buckets(cfg, next_bucket_version, buckets, region_epoch, region);
        }
        change_bucket_version
    }

    fn update_buckets(
        &mut self,
        cfg: &Config,
        next_bucket_version: u64,
        buckets: Vec<Bucket>,
        region_epoch: RegionEpoch,
        bucket_ranges: &Vec<BucketRange>,
    ) -> bool {
        let origin_region_buckets = self.bucket_stat.as_ref().unwrap();
        let mut change_bucket_version = false;
        let mut meta_idx = 0;
        let mut region_buckets = origin_region_buckets.clone();
        let mut meta = (*region_buckets.meta).clone();
        meta.region_epoch = region_epoch;

        // bucket stats will clean if the bucket size is updated.
        for (bucket, bucket_range) in buckets.into_iter().zip(bucket_ranges) {
            // the bucket ranges maybe need to split or merge not all the meta keys, so it
            // needs to find the first keys.
            while meta_idx < meta.keys.len() && meta.keys[meta_idx] != bucket_range.0 {
                meta_idx += 1;
            }
            // meta_idx can't be not the last entry (which is end key)
            if meta_idx >= meta.keys.len() - 1 {
                break;
            }
            // the bucket size is small and does not have split keys,
            // then it should be merged with its left neighbor
            let region_bucket_merge_size =
                cfg.region_bucket_merge_size_ratio * (cfg.region_bucket_size.0 as f64);
            if bucket.keys.is_empty() && bucket.size <= (region_bucket_merge_size as u64) {
                meta.sizes[meta_idx] = bucket.size;
                region_buckets.clean_stats(meta_idx);
                // the region has more than one bucket
                // and the left neighbor + current bucket size is not very big
                if meta.keys.len() > 2
                    && meta_idx != 0
                    && meta.sizes[meta_idx - 1] + bucket.size < cfg.region_bucket_size.0 * 2
                {
                    // bucket is too small
                    region_buckets.left_merge(meta_idx);
                    meta.left_merge(meta_idx);
                    change_bucket_version = true;
                    continue;
                }
            } else {
                // update size
                meta.sizes[meta_idx] = bucket.size / (bucket.keys.len() + 1) as u64;
                region_buckets.clean_stats(meta_idx);
                // insert new bucket keys (split the original bucket)
                for bucket_key in bucket.keys {
                    meta_idx += 1;
                    region_buckets.split(meta_idx);
                    meta.split(meta_idx, bucket_key);
                    change_bucket_version = true;
                }
            }
            meta_idx += 1;
        }
        if change_bucket_version {
            meta.version = next_bucket_version;
        }
        region_buckets.meta = Arc::new(meta);
        self.set_bucket_stat(Some(region_buckets));
        change_bucket_version
    }

    fn init_buckets(
        &mut self,
        cfg: &Config,
        next_bucket_version: u64,
        mut buckets: Vec<Bucket>,
        region_epoch: RegionEpoch,
        region: &Region,
    ) {
        // when the region buckets is none, the exclusive buckets includes all the
        // bucket keys.
        assert_eq!(buckets.len(), 1);
        let bucket_keys = buckets.pop().unwrap().keys;
        let bucket_count = bucket_keys.len() + 1;
        let mut meta = BucketMeta {
            region_id: region.get_id(),
            region_epoch,
            version: next_bucket_version,
            keys: bucket_keys,
            sizes: vec![cfg.region_bucket_size.0; bucket_count],
        };
        // padding the boundary keys and initialize the flow.
        meta.keys.insert(0, region.get_start_key().to_vec());
        meta.keys.push(region.get_end_key().to_vec());
        let bucket_stats = BucketStat::from_meta(Arc::new(meta));
        self.set_bucket_stat(Some(bucket_stats));
    }
}

pub enum Task {
    SplitCheckTask {
        region: Region,
        // Boundaries must be Memcomparable Encoded Keys.
        start_key: Option<Vec<u8>>,
        end_key: Option<Vec<u8>>,
        split_reason: SplitReason,
        policy: CheckPolicy,
        bucket_ranges: Option<Vec<BucketRange>>,
    },
    ApproximateBuckets(Region),
    ChangeConfig(ConfigChange),
}

impl Task {
    pub fn split_check(
        region: Region,
        auto_split: bool,
        policy: CheckPolicy,
        bucket_ranges: Option<Vec<BucketRange>>,
    ) -> Self {
        Task::SplitCheckTask {
            region,
            start_key: None,
            end_key: None,
            split_reason: if auto_split {
                SplitReason::Size
            } else {
                SplitReason::Admin
            },
            policy,
            bucket_ranges,
        }
    }

    pub fn split_check_key_range(
        region: Region,
        start_key: Option<Vec<u8>>,
        end_key: Option<Vec<u8>>,
        split_reason: SplitReason,
        policy: CheckPolicy,
        bucket_ranges: Option<Vec<BucketRange>>,
    ) -> Self {
        Task::SplitCheckTask {
            region,
            start_key,
            end_key,
            split_reason,
            policy,
            bucket_ranges,
        }
    }
}

impl Display for Task {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Task::SplitCheckTask {
                region,
                start_key,
                end_key,
                split_reason,
                ..
            } => write!(
                f,
                "[split check worker] Split Check Task for {}, start_key: {:?}, end_key: {:?}, split_reason: {:?}",
                region.get_id(),
                start_key,
                end_key,
                split_reason
            ),
            Task::ChangeConfig(_) => write!(f, "[split check worker] Change Config Task"),
            Task::ApproximateBuckets(_) => write!(f, "[split check worker] Approximate buckets"),
        }
    }
}

pub struct Runner {
    engine: kvengine::Engine,
    router: RaftRouter,
    coprocessor: raftstore::coprocessor::CoprocessorHost,
}

impl Runner {
    pub fn new(
        engine: kvengine::Engine,
        router: RaftRouter,
        coprocessor: raftstore::coprocessor::CoprocessorHost,
    ) -> Runner {
        Runner {
            engine,
            router,
            coprocessor,
        }
    }

    fn get_snap_access(&self, region_id: u64) -> Option<kvengine::SnapAccess> {
        self.engine
            .get_shard(region_id)
            .map(|s| s.new_snap_access())
    }

    fn on_buckets_created(
        &self,
        buckets: &mut [Bucket],
        region: &Region,
        bucket_ranges: &Vec<BucketRange>,
    ) {
        for (bucket, bucket_range) in &mut buckets.iter_mut().zip(bucket_ranges) {
            let mut bucket_region = region.clone();
            bucket_region.set_start_key(bucket_range.0.clone());
            bucket_region.set_end_key(bucket_range.1.clone());
            let adjusted_keys = std::mem::take(&mut bucket.keys)
                .into_iter()
                .enumerate()
                .filter_map(|(i, key)| {
                    let key = Key::from_raw(&strip_timestamp_if_exists(key)).into_encoded();
                    if is_valid_split_key(&key, i, &bucket_region) {
                        assert!(
                            is_valid_split_key(&key, i, region),
                            "region_id={}, key={}, region start_key={}, end_key={}, bucket_range start_key={}, end_key={}",
                            region.get_id(),
                            log_wrappers::Value::key(&key),
                            log_wrappers::Value::key(region.get_start_key()),
                            log_wrappers::Value::key(region.get_end_key()),
                            log_wrappers::Value::key(&bucket_range.0),
                            log_wrappers::Value::key(&bucket_range.1),
                        );
                        Some(key)
                    } else {
                        None
                    }
                })
                .coalesce(|prev, curr| {
                    // Make sure that the split keys are sorted and unique.
                    if prev < curr {
                        Err((prev, curr))
                    } else {
                        warn!(
                            "skip invalid split key: current key should be larger than previous";
                            "region_id" => region.id,
                            "key" => log_wrappers::Value::key(&curr),
                            "previous" => log_wrappers::Value::key(&prev),
                        );
                        Ok(prev)
                    }
                })
                .collect::<Vec<_>>();
            bucket.keys = adjusted_keys;
        }
    }

    /// Checks a Region with split and bucket checkers to produce split keys and
    /// buckets keys and generates split admin command.
    fn check_split_and_bucket(
        &mut self,
        region: &Region,
        start_key: Option<Vec<u8>>,
        end_key: Option<Vec<u8>>,
        reason: SplitReason,
        policy: CheckPolicy,
        bucket_ranges: Option<Vec<BucketRange>>,
    ) {
        let region_id = region.get_id();
        let snap = match self.get_snap_access(region_id) {
            Some(s) => s,
            None => return,
        };

        let is_key_range = start_key.is_some() && end_key.is_some();
        let (start_key, end_key) = if is_key_range {
            let s_bytes = start_key.unwrap();
            let e_bytes = end_key.unwrap();

            let start_key = match Key::from_encoded_slice(&s_bytes).to_raw() {
                Ok(s) => s,
                Err(_) => {
                    warn!(
                        "split check key range start_key must be encoded, using raw bytes directly";
                        "region_id" => region_id,
                        "start_key" => log_wrappers::Value::key(&s_bytes),
                    );
                    s_bytes
                }
            };

            let end_key = match Key::from_encoded_slice(&e_bytes).to_raw() {
                Ok(e) => e,
                Err(_) => {
                    if e_bytes.is_empty() {
                        warn!(
                            "split check key range end_key is empty";
                            "region_id" => region_id,
                        );
                    } else {
                        warn!(
                            "split check key range end_key must be encoded, using raw bytes directly";
                            "region_id" => region_id,
                            "end_key" => log_wrappers::Value::key(&e_bytes),
                        );
                    }
                    e_bytes
                }
            };

            (start_key, end_key)
        } else {
            (raw_start_key(region), raw_end_key(region))
        };
        debug!(
            "executing task";
            "region_id" => region_id,
            "is_key_range" => is_key_range,
            "start_key" => log_wrappers::Value::key(&start_key),
            "end_key" => log_wrappers::Value::key(&end_key),
            "policy" => ?policy,
            "reason" => ?reason,
        );
        CHECK_SPLIT_COUNTER.all.inc();

        let mut host =
            SplitCheckerHost::new(region, &self.coprocessor.cfg, reason, policy, is_key_range);
        if host.skip() {
            debug!("skip split check";
                "region_id" => region.get_id(),
                "is_key_range" => is_key_range,
                "start_key" => log_wrappers::Value::key(&start_key),
                "end_key" => log_wrappers::Value::key(&end_key),
            );
            return;
        }

        let (split_keys, scan_keys, scan_size, bucket_count) = match host.policy() {
            CheckPolicy::Scan => match self.scan_split_keys(
                &mut host,
                &snap,
                region,
                is_key_range,
                &start_key,
                &end_key,
                bucket_ranges,
            ) {
                Ok(result) => result,
                Err(e) => {
                    error!("failed to scan split key";
                        "err" => %e,
                        "region_id" => region_id,
                        "is_key_range" => is_key_range,
                        "start_key" => log_wrappers::Value::key(&start_key),
                        "end_key" => log_wrappers::Value::key(&end_key),
                    );
                    return;
                }
            },
            CheckPolicy::Approximate => {
                // Approximate split keys are not yet supported for kvengine.
                // Fall back to scan.
                match self.scan_split_keys(
                    &mut host,
                    &snap,
                    region,
                    is_key_range,
                    &start_key,
                    &end_key,
                    bucket_ranges,
                ) {
                    Ok(result) => result,
                    Err(e) => {
                        error!("failed to scan split key";
                            "err" => %e,
                            "region_id" => region_id,
                            "is_key_range" => is_key_range,
                            "start_key" => log_wrappers::Value::key(&start_key),
                            "end_key" => log_wrappers::Value::key(&end_key),
                        );
                        return;
                    }
                }
            }
            CheckPolicy::Usekey => {
                let split_keys = if let Some(shard) = self.engine.get_shard(region_id) {
                    shard
                        .get_suggest_split_key(self.coprocessor.cfg.region_bucket_size.0)
                        .map(|k| vec![Key::from_raw(&k).into_encoded()])
                        .unwrap_or_default()
                } else {
                    vec![]
                };
                (split_keys, 0u64, 0u64, 0usize)
            }
        };

        if !split_keys.is_empty() {
            let region_epoch = region.get_region_epoch().clone();
            let source = match reason {
                SplitReason::Size => "split_checker_by_size",
                SplitReason::Load => "split_checker_by_load",
                _ => "split_checker_by_admin",
            };
            self.router.send_casual_msg(
                region_id,
                CasualMessage::SplitRegion {
                    region_epoch,
                    split_keys,
                    callback: Callback::None,
                    source: source.into(),
                },
            );
            CHECK_SPLIT_COUNTER.success.inc();
        } else {
            if is_key_range {
                info!(
                    "split key not found for key-range load split";
                    "region_id" => region_id,
                    "reason" => ?reason,
                    "policy" => ?policy,
                    "is_key_range" => is_key_range,
                    "start_key" => log_wrappers::Value::key(&start_key),
                    "end_key" => log_wrappers::Value::key(&end_key),
                    "scanned_keys" => scan_keys,
                    "scanned_size" => scan_size,
                    "bucket_count" => bucket_count,
                );
            } else {
                debug!(
                    "no need to send, split key not found";
                    "region_id" => region_id,
                    "start_key" => log_wrappers::Value::key(&start_key),
                    "end_key" => log_wrappers::Value::key(&end_key),
                    "reason" => ?reason,
                    "policy" => ?policy,
                );
            }
            CHECK_SPLIT_COUNTER.ignore.inc();
        }
    }

    /// Gets the split keys by scanning the range.
    /// bucket_ranges: specify the ranges to generate buckets.
    ///                If none, generate buckets for the whole region.
    ///                If it's Some(vec![]), skip generating buckets.
    fn scan_split_keys(
        &self,
        host: &mut SplitCheckerHost<'_>,
        snap: &kvengine::SnapAccess,
        region: &Region,
        is_key_range: bool,
        start_key: &[u8],
        end_key: &[u8],
        bucket_ranges: Option<Vec<BucketRange>>,
    ) -> Result<(Vec<Vec<u8>>, u64, u64, usize), String> {
        let _timer = CHECK_SPLIT_HISTOGRAM.start_coarse_timer();
        let mut buckets = Vec::new();
        let mut bucket = Bucket::default();
        let empty_bucket = vec![];
        let (mut skip_check_bucket, bucket_range_list) =
            if let Some(ref bucket_range_list) = bucket_ranges {
                (
                    bucket_range_list.is_empty() || !host.enable_region_bucket(),
                    bucket_range_list,
                )
            } else {
                (!host.enable_region_bucket(), &empty_bucket)
            };
        let split_keys;
        let decoded_bucket_range_list: Vec<(Vec<u8>, Vec<u8>)> = bucket_range_list
            .iter()
            .map(|r| {
                let start = Key::from_encoded_slice(&r.0)
                    .to_raw()
                    .unwrap_or_else(|_| r.0.clone());
                let end = Key::from_encoded_slice(&r.1)
                    .to_raw()
                    .unwrap_or_else(|_| r.1.clone());
                (start, end)
            })
            .collect();
        let mut iter =
            MergedIterator::new(snap, &[WRITE_CF, LOCK_CF, EXTRA_CF], start_key, end_key);

        let mut size = 0;
        let mut keys = 0;
        let mut bucket_size: u64 = 0;
        let mut bucket_range_idx = 0;
        let mut skip_on_kv = false;

        while let Some(e) = iter.next() {
            if skip_on_kv && skip_check_bucket {
                split_keys = host.split_keys();
                return Ok((split_keys, keys, size, buckets.len()));
            }
            if !skip_on_kv && host.on_kv(region, &e) {
                skip_on_kv = true;
            }
            size += e.entry_size() as u64;
            keys += 1;
            if !skip_check_bucket {
                // Iterator returns raw keys (kvengine stores raw keys).
                let raw_key = e.key();
                // generate buckets for the whole region,
                // skip checking bucket range
                if bucket_range_list.is_empty() {
                    bucket_size += e.entry_size() as u64;
                    if bucket_size >= host.region_bucket_size() {
                        bucket.keys.push(raw_key.to_vec());
                        bucket.size += bucket_size;
                        bucket_size = 0;
                    }
                } else {
                    // find proper bucket range that covers e.key
                    while bucket_range_idx < decoded_bucket_range_list.len()
                        && raw_key >= decoded_bucket_range_list[bucket_range_idx].1.as_slice()
                        && !decoded_bucket_range_list[bucket_range_idx].1.is_empty()
                    {
                        bucket_range_idx += 1;
                        bucket.size += bucket_size;
                        bucket_size = 0;
                        if buckets.len() < bucket_range_idx {
                            buckets.push(bucket);
                            bucket = Bucket::default();
                        }
                    }
                    if bucket_range_idx == decoded_bucket_range_list.len() {
                        skip_check_bucket = true;
                    } else if raw_key >= decoded_bucket_range_list[bucket_range_idx].0.as_slice() {
                        // e.key() is between bucket_range_list[bucket_range_idx].0,
                        // bucket_range_list[bucket_range_idx].1
                        bucket_size += e.entry_size() as u64;
                        if bucket_size >= host.region_bucket_size() {
                            bucket.keys.push(raw_key.to_vec());
                            bucket.size += bucket_size;
                            bucket_size = 0;
                        }
                    }
                }
            }
        }

        if buckets.len() < bucket_range_list.len()
            || bucket_range_list.is_empty() && !skip_check_bucket
        {
            bucket.size += bucket_size;
            bucket_size = 0;
            buckets.push(bucket);
            // in case some range's data in bucket_range_list is deleted
            if buckets.len() < bucket_range_list.len() {
                let mut deleted_buckets =
                    vec![Bucket::default(); bucket_range_list.len() - buckets.len()];
                buckets.append(&mut deleted_buckets);
            }
            if !bucket_range_list.is_empty() {
                assert_eq!(buckets.len(), bucket_range_list.len());
            }
        }

        split_keys = host.split_keys();

        // if we scan the whole range, we can update approximate size and keys with
        // accurate value.
        if is_key_range {
            return Ok((split_keys, keys, size, buckets.len()));
        }
        info!(
            "update approximate size and keys with accurate value";
            "region_id" => region.get_id(),
            "size" => size,
            "keys" => keys,
            "bucket_count" => buckets.len(),
            "bucket_size" => bucket_size,
            "split_keys_count" => split_keys.len(),
        );

        if host.enable_region_bucket() {
            let ranges = bucket_ranges.clone().unwrap_or_else(|| {
                vec![BucketRange(
                    region.get_start_key().to_vec(),
                    region.get_end_key().to_vec(),
                )]
            });
            self.on_buckets_created(&mut buckets, region, &ranges);
            // TODO: refresh_region_buckets — needs routing support in CSE
        }

        // Send accurate size/keys back to peer for PD heartbeat reporting.
        self.router.send_casual_msg(
            region.get_id(),
            CasualMessage::RegionApproximateSize {
                region_id: region.get_id(),
                size,
                keys,
            },
        );

        Ok((split_keys, keys, size, buckets.len()))
    }

    fn change_cfg(&mut self, change: ConfigChange) {
        if let Err(e) = self.coprocessor.cfg.update(change.clone()) {
            error!("update split check config failed"; "err" => ?e);
            return;
        };
        info!(
            "split check config updated";
            "change" => ?change
        );
    }
}

impl Runnable for Runner {
    type Task = Task;
    fn run(&mut self, task: Task) {
        match task {
            Task::SplitCheckTask {
                region,
                start_key,
                end_key,
                split_reason,
                policy,
                bucket_ranges,
            } => self.check_split_and_bucket(
                &region,
                start_key,
                end_key,
                split_reason,
                policy,
                bucket_ranges,
            ),
            // Not currently dispatched by rfstore — reserved for future online
            // coprocessor config support.
            Task::ChangeConfig(c) => self.change_cfg(c),
            // Not currently dispatched by rfstore — reserved for future
            // region-bucket integration. If enabled, wire via split_check_scheduler
            // in peer_fsm.rs.
            Task::ApproximateBuckets(region) => {
                if self.coprocessor.cfg.enable_region_bucket {
                    let region_id = region.get_id();
                    let snap = match self.get_snap_access(region_id) {
                        Some(s) => s,
                        None => return,
                    };
                    // Approximate bucket check — fall back to scan for now.
                    // Use raw local key bounds (kvengine stores raw keys).
                    let mut host = SplitCheckerHost::new(
                        &region,
                        &self.coprocessor.cfg,
                        SplitReason::Admin,
                        CheckPolicy::Scan,
                        false,
                    );
                    if let Err(e) = self.scan_split_keys(
                        &mut host,
                        &snap,
                        &region,
                        false,
                        &raw_start_key(&region),
                        &raw_end_key(&region),
                        None,
                    ) {
                        error!("approximate_check_bucket failed";
                            "err" => %e,
                            "region_id" => region.get_id(),
                        );
                    }
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// SplitCheckerHost and SizeChecker (inlined from upstream)
// ---------------------------------------------------------------------------

/// Tracks accumulated size while scanning a region and produces split keys
/// once the size crosses the configured threshold.
pub struct SizeChecker {
    max_size: u64,
    split_size: u64,
    current_size: u64,
    split_keys: Vec<Vec<u8>>,
    batch_split_limit: u64,
    policy: CheckPolicy,
}

impl SizeChecker {
    pub fn new(
        max_size: u64,
        split_size: u64,
        batch_split_limit: u64,
        policy: CheckPolicy,
    ) -> SizeChecker {
        SizeChecker {
            max_size,
            split_size,
            current_size: 0,
            split_keys: Vec::with_capacity(1),
            batch_split_limit,
            policy,
        }
    }

    /// Hook to call for every key-value pair during the scan.
    ///
    /// Returns `true` to signal that the scan should stop early (e.g. when
    /// the batch split limit has been reached).
    pub fn on_kv(&mut self, entry: &KeyEntry) -> bool {
        let size = entry.entry_size() as u64;
        self.current_size += size;

        let mut over_limit = self.split_keys.len() as u64 >= self.batch_split_limit;
        if self.current_size > self.split_size && !over_limit {
            self.split_keys
                .push(Key::from_raw(entry.key()).into_encoded());
            self.current_size = size;
            over_limit = self.split_keys.len() as u64 >= self.batch_split_limit;
        }

        over_limit && self.current_size + self.split_size >= self.max_size
    }

    pub fn split_keys(&mut self) -> Vec<Vec<u8>> {
        if self.current_size + self.split_size < self.max_size {
            self.split_keys.pop();
        }
        if !self.split_keys.is_empty() {
            std::mem::take(&mut self.split_keys)
        } else {
            vec![]
        }
    }

    pub fn policy(&self) -> CheckPolicy {
        self.policy
    }
}

const BUCKET_NUMBER_LIMIT: usize = 4096;
const BUCKET_SIZE_LIMIT_MB: u64 = 512;

fn half_split_bucket_size(region_max_size: u64) -> u64 {
    let mut half_split_bucket_size = region_max_size / BUCKET_NUMBER_LIMIT as u64;
    let bucket_size_limit = ReadableSize::mb(BUCKET_SIZE_LIMIT_MB).0;
    if half_split_bucket_size == 0 {
        half_split_bucket_size = 1;
    } else if half_split_bucket_size > bucket_size_limit {
        half_split_bucket_size = bucket_size_limit;
    }
    half_split_bucket_size
}

struct Checker {
    buckets: Vec<Vec<u8>>,
    cur_bucket_size: u64,
    each_bucket_size: u64,
    policy: CheckPolicy,
}

impl Checker {
    fn new(each_bucket_size: u64, policy: CheckPolicy) -> Checker {
        Checker {
            each_bucket_size,
            cur_bucket_size: 0,
            buckets: vec![],
            policy,
        }
    }

    fn on_kv(&mut self, entry: &KeyEntry) -> bool {
        if self.buckets.is_empty() || self.cur_bucket_size >= self.each_bucket_size {
            self.buckets.push(entry.key().to_vec());
            self.cur_bucket_size = 0;
        }
        self.cur_bucket_size += entry.entry_size() as u64;
        false
    }

    fn split_keys(&mut self) -> Vec<Vec<u8>> {
        let mid = self.buckets.len() / 2;
        if mid == 0 {
            vec![]
        } else {
            let raw_key = self.buckets.swap_remove(mid);
            vec![Key::from_raw(&raw_key).into_encoded()]
        }
    }

    fn policy(&self) -> CheckPolicy {
        self.policy
    }
}

/// Host that runs both a `Checker` (for load-based half-splits, ported from
/// tikv HalfCheckObserver) and a `SizeChecker` (for size-based splits).
pub struct SplitCheckerHost<'a> {
    half_checker: Option<Checker>,
    size_checker: Option<SizeChecker>,
    cfg: &'a Config,
}

impl<'a> SplitCheckerHost<'a> {
    pub fn new(
        _region: &Region,
        cfg: &'a Config,
        reason: SplitReason,
        policy: CheckPolicy,
        is_key_range: bool,
    ) -> Self {
        let max_size = cfg.region_max_size().0;
        let split_size = cfg.region_split_size.0;

        // Half-checker is added for non-Size reasons, matching upstream's
        // HalfCheckObserver::add_checker which skips SplitReason::Size.
        let half_checker = if reason != SplitReason::Size {
            // For key-range (load-split) scans the kvengine snapshot only exposes
            // local data — a small fraction of the full DFS-stored region.  Using
            // region_max_size / BUCKET_NUMBER_LIMIT as the bucket threshold would
            // make the threshold scale with region size, so the scan would rarely
            // accumulate enough bytes for a second bucket.  Instead, bucket every
            // individual key (each_bucket_size = 1) so the midpoint is found from
            // key count alone, independent of region_max_size.
            let each_bucket_size = if is_key_range {
                1
            } else {
                half_split_bucket_size(max_size)
            };
            Some(Checker::new(each_bucket_size, policy))
        } else {
            None
        };

        let size_checker = Some(SizeChecker::new(
            max_size,
            split_size,
            cfg.batch_split_limit,
            policy,
        ));

        SplitCheckerHost {
            half_checker,
            size_checker,
            cfg,
        }
    }

    #[inline]
    pub fn skip(&self) -> bool {
        self.half_checker.is_none() && self.size_checker.is_none()
    }

    pub fn policy(&self) -> CheckPolicy {
        if let Some(c) = &self.half_checker {
            return c.policy();
        }
        if let Some(c) = &self.size_checker {
            return c.policy();
        }
        CheckPolicy::Scan
    }

    pub fn on_kv(&mut self, _region: &Region, entry: &KeyEntry) -> bool {
        let mut stop = false;
        if let Some(c) = &mut self.size_checker {
            if c.on_kv(entry) {
                stop = true;
            }
        }
        if let Some(c) = &mut self.half_checker {
            if c.on_kv(entry) {
                stop = true;
            }
        }
        stop
    }

    pub fn split_keys(&mut self) -> Vec<Vec<u8>> {
        // Prefer half-split keys (midpoint) for load-based splits.
        if let Some(c) = &mut self.half_checker {
            let bucket_count = c.buckets.len();
            HALF_SPLIT_BUCKET_COUNT.observe(bucket_count as f64);
            let keys = c.split_keys();
            if !keys.is_empty() {
                return keys;
            }
        }
        if let Some(c) = &mut self.size_checker {
            return c.split_keys();
        }
        vec![]
    }

    #[inline]
    pub fn enable_region_bucket(&self) -> bool {
        self.cfg.enable_region_bucket
    }

    #[inline]
    pub fn region_bucket_size(&self) -> u64 {
        self.cfg.region_bucket_size.0
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    // create BucketStatsInfo include three keys: ["","100","200",""].
    fn mock_bucket_stats_info() -> BucketStatsInfo {
        let mut bucket_stats_info = BucketStatsInfo::default();
        let cfg = Config::default();
        let next_bucket_version = 1;
        let bucket_ranges = None;
        let mut region_epoch = RegionEpoch::default();
        region_epoch.set_conf_ver(1);
        region_epoch.set_version(1);
        let mut region = Region::default();
        region.set_id(1);

        let mut buckets = vec![];
        let mut bucket = Bucket::default();
        bucket.keys.push(vec![100]);
        bucket.keys.push(vec![200]);
        buckets.insert(0, bucket);

        let _ = bucket_stats_info.on_refresh_region_buckets(
            &cfg,
            next_bucket_version,
            buckets,
            region_epoch,
            &region,
            bucket_ranges,
        );
        bucket_stats_info
    }

    #[test]
    pub fn test_version() {
        let mut bucket_stats_info = mock_bucket_stats_info();
        assert_eq!(1, bucket_stats_info.version());
        bucket_stats_info.set_bucket_stat(None);
        assert_eq!(1, bucket_stats_info.version());

        let mut meta = BucketMeta::default();
        meta.version = 2;
        meta.keys.push(vec![]);
        meta.keys.push(vec![]);
        let bucket_stat = BucketStat::from_meta(Arc::new(meta));
        bucket_stats_info.set_bucket_stat(Some(bucket_stat));
        assert_eq!(2, bucket_stats_info.version());
    }

    #[test]
    pub fn test_insert_new_buckets() {
        let bucket_stats_info = mock_bucket_stats_info();

        let cfg = Config::default();
        let bucket_stat = bucket_stats_info.bucket_stat.unwrap();
        assert_eq!(
            vec![vec![], vec![100], vec![200], vec![]],
            bucket_stat.meta.keys
        );
        for i in 0..bucket_stat.stats.write_bytes.len() {
            assert_eq!(cfg.region_bucket_size.0, bucket_stat.meta.sizes[i]);
            assert_eq!(0, bucket_stat.stats.write_bytes[i]);
        }
    }

    #[test]
    pub fn test_report_buckets() {
        let mut bucket_stats_info = mock_bucket_stats_info();
        let bucket_stats = bucket_stats_info.bucket_stat().unwrap();
        let mut delta_bucket_stats = bucket_stats.clone();
        delta_bucket_stats.write_key(&[1], 1);
        delta_bucket_stats.write_key(&[201], 1);
        bucket_stats_info.add_bucket_flow(&Some(delta_bucket_stats.clone()));
        let bucket_stats = bucket_stats_info.report_bucket_stat();
        assert_eq!(vec![2, 0, 2], bucket_stats.stats.write_bytes);

        let report_bucket_stats = bucket_stats_info.report_bucket_stat();
        assert_eq!(vec![0, 0, 0], report_bucket_stats.stats.write_bytes);
        bucket_stats_info.add_bucket_flow(&Some(delta_bucket_stats));
        assert_eq!(vec![2, 0, 2], bucket_stats.stats.write_bytes);
    }

    #[test]
    pub fn test_split_and_merge_buckets() {
        let mut bucket_stats_info = mock_bucket_stats_info();
        let next_bucket_version = 2;
        let mut region = Region::default();
        region.set_id(1);
        let cfg = Config::default();
        let bucket_size = cfg.region_bucket_size.0;
        let bucket_stats = bucket_stats_info.bucket_stat().unwrap();
        let region_epoch = bucket_stats.meta.region_epoch.clone();

        // step1: update buckets flow
        let mut delta_bucket_stats = bucket_stats.clone();
        delta_bucket_stats.write_key(&[1], 1);
        delta_bucket_stats.write_key(&[201], 1);
        bucket_stats_info.add_bucket_flow(&Some(delta_bucket_stats));
        let bucket_stats = bucket_stats_info.bucket_stat().unwrap();
        assert_eq!(vec![2, 0, 2], bucket_stats.stats.write_bytes);

        // step2: tick not affect anything
        let bucket_ranges = Some(vec![]);
        let buckets = vec![];
        let mut change_bucket_version = bucket_stats_info.on_refresh_region_buckets(
            &cfg,
            next_bucket_version,
            buckets,
            region_epoch.clone(),
            &region,
            bucket_ranges,
        );
        let bucket_stats = bucket_stats_info.bucket_stat().unwrap();
        assert!(!change_bucket_version);
        assert_eq!(vec![2, 0, 2], bucket_stats.stats.write_bytes);

        // step3: split key 50
        let mut bucket_ranges = Some(vec![BucketRange(vec![], vec![100])]);
        let mut bucket = Bucket::default();
        bucket.keys = vec![vec![50]];
        bucket.size = bucket_size;
        let mut buckets = vec![bucket];
        change_bucket_version = bucket_stats_info.on_refresh_region_buckets(
            &cfg,
            next_bucket_version,
            buckets.clone(),
            region_epoch.clone(),
            &region,
            bucket_ranges.clone(),
        );
        assert!(change_bucket_version);
        let bucket_stats = bucket_stats_info.bucket_stat().unwrap();
        assert_eq!(
            vec![vec![], vec![50], vec![100], vec![200], vec![]],
            bucket_stats.meta.keys
        );
        assert_eq!(
            vec![bucket_size / 2, bucket_size / 2, bucket_size, bucket_size],
            bucket_stats.meta.sizes
        );
        assert_eq!(vec![0, 0, 0, 2], bucket_stats.stats.write_bytes);

        // step4: merge [50-100] to [0-50],
        bucket_ranges = Some(vec![BucketRange(vec![50], vec![100])]);
        let mut bucket = Bucket::default();
        bucket.keys = vec![];
        bucket.size = 0;
        buckets = vec![bucket];
        change_bucket_version = bucket_stats_info.on_refresh_region_buckets(
            &cfg,
            next_bucket_version,
            buckets,
            region_epoch,
            &region,
            bucket_ranges,
        );
        assert!(change_bucket_version);

        let bucket_stats = bucket_stats_info.bucket_stat().unwrap();
        assert_eq!(
            vec![vec![], vec![100], vec![200], vec![]],
            bucket_stats.meta.keys
        );
        assert_eq!(
            vec![bucket_size / 2, bucket_size, bucket_size],
            bucket_stats.meta.sizes
        );
        assert_eq!(vec![0, 0, 2], bucket_stats.stats.write_bytes);

        // report buckets doesn't be affected by the split and merge.
        let report_bucket_stats = bucket_stats_info.report_bucket_stat();
        // With single-bucket merge (start_idx only), report stats map
        // incrementally without inflating totals across overlapping buckets.
        assert_eq!(vec![2, 0, 2], report_bucket_stats.stats.write_bytes);
    }

    #[test]
    fn test_bucket_remainder_size_is_preserved_when_reported() {
        let mut bucket_stats_info = mock_bucket_stats_info();
        let cfg = Config::default();
        let bucket_size = cfg.region_bucket_size.0;
        let region_epoch = bucket_stats_info
            .bucket_stat()
            .unwrap()
            .meta
            .region_epoch
            .clone();

        let mut region = Region::default();
        region.set_id(1);

        let bucket_ranges = Some(vec![BucketRange(vec![], vec![100])]);
        let mut bucket = Bucket::default();
        bucket.keys = vec![vec![50]];
        bucket.size = bucket_size;

        let changed = bucket_stats_info.on_refresh_region_buckets(
            &cfg,
            2,
            vec![bucket],
            region_epoch,
            &region,
            bucket_ranges,
        );

        assert!(changed);
        let bucket_stat = bucket_stats_info.bucket_stat().unwrap();
        // The bucket size was split into two buckets [0-50] and [50-100].
        // meta.sizes[meta_idx] = bucket.size / (bucket.keys.len() + 1)
        // bucket_size / 2 = bucket_size / 2
        assert_eq!(bucket_size / 2, bucket_stat.meta.sizes[0]);
        assert_eq!(bucket_size / 2, bucket_stat.meta.sizes[1]);
    }

    #[test]
    fn test_size_checker_with_same_max_and_split_size() {
        let mut checker = SizeChecker::new(24, 24, 1, CheckPolicy::Scan);
        loop {
            let data = KeyEntry::new(b"zxxxx".to_vec(), 0, 4, WRITE_CF);
            if checker.on_kv(&data) {
                break;
            }
        }
        assert!(!checker.split_keys().is_empty());
    }

    #[test]
    fn test_size_checker_with_max_twice_bigger_than_split_size() {
        let mut checker = SizeChecker::new(20, 10, 1, CheckPolicy::Scan);
        for _ in 0..2 {
            let data = KeyEntry::new(b"zxxxx".to_vec(), 0, 5, WRITE_CF);
            if checker.on_kv(&data) {
                break;
            }
        }
        assert!(!checker.split_keys().is_empty());
    }

    #[test]
    fn test_split_checker_host_with_size_reason_has_no_half_checker() {
        let region = Region::default();
        let cfg = Config::default();
        let host =
            SplitCheckerHost::new(&region, &cfg, SplitReason::Size, CheckPolicy::Scan, false);
        assert!(host.half_checker.is_none());
        assert!(host.size_checker.is_some());
    }

    #[test]
    fn test_split_checker_host_with_load_reason_has_half_checker() {
        let region = Region::default();
        let cfg = Config::default();
        let host =
            SplitCheckerHost::new(&region, &cfg, SplitReason::Load, CheckPolicy::Scan, false);
        assert!(host.half_checker.is_some());
        assert!(host.size_checker.is_some());
    }

    #[test]
    fn test_half_checker_finds_midpoint() {
        let mut checker = Checker::new(1, CheckPolicy::Scan);
        // Feed 11 raw keys (matching kvengine storage format).
        // Bucket size = 1 → every key starts a new bucket → 11 buckets.
        // Midpoint = 11/2 = 5 → bucket[5] = key 5.
        for i in 0..11u8 {
            let entry = KeyEntry::new(vec![i], 0, 1, WRITE_CF);
            checker.on_kv(&entry);
        }
        let keys = checker.split_keys();
        assert_eq!(keys.len(), 1);
        // split_keys() encodes raw key → Key::from_raw(\x05).into_encoded()
        assert_eq!(keys[0], Key::from_raw(&[5u8]).into_encoded());
    }

    #[test]
    fn test_half_checker_empty_bucket_returns_no_key() {
        let mut checker = Checker::new(1, CheckPolicy::Scan);
        // No entries fed → no buckets → no split key
        assert!(checker.split_keys().is_empty());
    }

    #[test]
    fn test_half_checker_single_bucket_returns_no_key() {
        let mut checker = Checker::new(1, CheckPolicy::Scan);
        // Only 1 raw key → 1 bucket, mid = 0 → no split key
        let entry = KeyEntry::new(vec![0u8], 0, 1, WRITE_CF);
        checker.on_kv(&entry);
        assert!(checker.split_keys().is_empty());
    }
}

// Integration tests with actual kvengine
#[cfg(test)]
mod integration_tests {
    use kvengine::WriteBatch;

    use super::*;
    use crate::store::PeerMsg;

    // Helper to create a test region
    fn create_test_region(id: u64, start_key: &[u8], end_key: &[u8]) -> Region {
        let mut region = Region::default();
        region.set_id(id);
        region.set_start_key(start_key.to_vec());
        region.set_end_key(end_key.to_vec());
        region.mut_peers().push(kvproto::metapb::Peer::default());
        let mut epoch = RegionEpoch::default();
        epoch.set_version(2);
        epoch.set_conf_ver(5);
        region.set_region_epoch(epoch);
        region
    }

    // Drain RegionApproximateSize messages from the channel, asserting no split
    // messages.
    fn drain_approximate_size(rx: &tikv_util::mpsc::Receiver<(u64, Box<PeerMsg>)>) {
        while let Ok((_, msg)) = rx.try_recv() {
            match *msg {
                PeerMsg::CasualMessage(crate::store::CasualMessage::RegionApproximateSize {
                    ..
                }) => {}
                other => panic!("expected no split message, got {:?}", other),
            }
        }
    }

    // Verify that the split keys match expected values
    fn must_split_at(
        rx: &tikv_util::mpsc::Receiver<(u64, Box<PeerMsg>)>,
        expected_split_keys: Vec<Vec<u8>>,
    ) {
        let mut split_keys = None;
        // Drain all messages and take the last split message
        while let Ok((region_id, msg)) = rx.try_recv() {
            if let PeerMsg::CasualMessage(crate::store::CasualMessage::SplitRegion {
                split_keys: keys,
                ..
            }) = *msg
            {
                assert_eq!(region_id, 1);
                split_keys = Some(keys);
            }
        }
        let split_keys = split_keys.expect("no split message sent");
        assert_eq!(expected_split_keys.len(), split_keys.len());
        for (i, (expected, actual)) in expected_split_keys
            .iter()
            .zip(split_keys.iter())
            .enumerate()
        {
            assert_eq!(
                expected, actual,
                "split key mismatch at index {}: expected {:?}, got {:?}",
                i, expected, actual
            );
        }
    }

    // Tests the size-based split checker with actual kvengine data.
    //
    // Test logic:
    // - region_max_size = 100, region_split_size = 60
    // - Each key-value pair: raw key "0000" (4 bytes), value "valval" (6 bytes) →
    //   entry_size = 10 bytes
    // - After 7 entries: size = 70 (> split_size 60, split at entry 6 → "0006")
    // - Split key output is encoded via Key::from_raw(key).into_encoded()
    //
    // Note: Uses LOCK_CF (1) for data writes since CF_MANAGED[LOCK_CF] = false (no
    // version needed)
    #[test]
    fn test_split_check() {
        let (engines, _tmp_dir) = crate::store::tests::new_test_engines();
        let engine = engines.kv;

        let region = create_test_region(1, b"", b"");

        // Create channels to capture messages sent by the runner
        let (peer_sender, peer_receiver) = tikv_util::mpsc::unbounded();
        let (store_sender, _) = tikv_util::mpsc::unbounded();
        let router = crate::router::RaftRouter::new(peer_sender, store_sender);

        let cfg = Config {
            region_max_size: Some(tikv_util::config::ReadableSize(100)),
            region_split_size: tikv_util::config::ReadableSize(60),
            region_max_keys: Some(1000000),
            region_split_keys: Some(1000000),
            batch_split_limit: 5,
            ..Default::default()
        };
        let coprocessor = raftstore::coprocessor::CoprocessorHost::new(cfg);

        let mut runner = Runner::new(engine.clone(), router, coprocessor);

        let val = b"valval"; // 6 bytes → entry_size = 4 + 6 = 10

        // Step 1: Write 7 entries (raw keys "0000"-"0006").
        // Total 70 bytes. After entry 6: size = 70 > split_size 60, but max_size is
        // 100.
        for i in 0..7 {
            let key = format!("{:04}", i).into_bytes();
            let mut wb = WriteBatch::default();
            wb.reset(1);
            wb.put(LOCK_CF, &key, val, 0, &[], 0);
            engine.write(&mut wb, &[]);
        }

        // Run split check - no split yet (remaining size after split would be <
        // max_size)
        runner.check_split_and_bucket(
            &region,
            None,
            None,
            SplitReason::Size,
            CheckPolicy::Scan,
            None,
        );
        drain_approximate_size(&peer_receiver);

        // Step 2: Write 4 more entries (raw keys "0007"-"0010"), total 11 entries = 110
        // bytes.
        for i in 7..11 {
            let key = format!("{:04}", i).into_bytes();
            let mut wb = WriteBatch::default();
            wb.reset(1);
            wb.put(LOCK_CF, &key, val, 0, &[], 0);
            engine.write(&mut wb, &[]);
        }

        // Run split check - should split at encoded "0006"
        runner.check_split_and_bucket(
            &region,
            None,
            None,
            SplitReason::Size,
            CheckPolicy::Scan,
            None,
        );
        must_split_at(&peer_receiver, vec![Key::from_raw(b"0006").into_encoded()]);

        // Write 8 more entries (keys 0011-0018), total 19 entries.
        for i in 11..19 {
            let key = format!("{:04}", i).into_bytes();
            let mut wb = WriteBatch::default();
            wb.reset(1);
            wb.put(LOCK_CF, &key, val, 0, &[], 0);
            engine.write(&mut wb, &[]);
        }

        runner.check_split_and_bucket(
            &region,
            None,
            None,
            SplitReason::Size,
            CheckPolicy::Scan,
            None,
        );
        // Should split at encoded "0006" and "0012"
        must_split_at(
            &peer_receiver,
            vec![
                Key::from_raw(b"0006").into_encoded(),
                Key::from_raw(b"0012").into_encoded(),
            ],
        );

        // Write 22 more entries (keys 0019-0040) to test batch_split_limit.
        for i in 19..41 {
            let key = format!("{:04}", i).into_bytes();
            let mut wb = WriteBatch::default();
            wb.reset(1);
            wb.put(LOCK_CF, &key, val, 0, &[], 0);
            engine.write(&mut wb, &[]);
        }

        runner.check_split_and_bucket(
            &region,
            None,
            None,
            SplitReason::Size,
            CheckPolicy::Scan,
            None,
        );
        // Should split at encoded "0006", "0012", "0018", "0024", "0030"
        // (5 splits = batch_split_limit)
        must_split_at(
            &peer_receiver,
            vec![
                Key::from_raw(b"0006").into_encoded(),
                Key::from_raw(b"0012").into_encoded(),
                Key::from_raw(b"0018").into_encoded(),
                Key::from_raw(b"0024").into_encoded(),
                Key::from_raw(b"0030").into_encoded(),
            ],
        );
    }

    /// Load-based split should find the midpoint key regardless of data size.
    /// Adapted from upstream tikv's `test_load_split_finds_correct_split_key`.
    #[test]
    fn test_load_split_finds_correct_split_key() {
        let (engines, _tmp_dir) = crate::store::tests::new_test_engines();
        let engine = engines.kv;

        let mut region = Region::default();
        region.set_id(1);
        region.mut_peers().push(kvproto::metapb::Peer::default());
        region.mut_region_epoch().set_version(2);
        region.mut_region_epoch().set_conf_ver(5);

        let (peer_sender, peer_receiver) = tikv_util::mpsc::unbounded();
        let (store_sender, _) = tikv_util::mpsc::unbounded();
        let router = crate::router::RaftRouter::new(peer_sender, store_sender);

        let cfg = Config {
            region_max_size: Some(tikv_util::config::ReadableSize(100)),
            ..Default::default()
        };
        let coprocessor = raftstore::coprocessor::CoprocessorHost::new(cfg);

        let mut runner = Runner::new(engine.clone(), router, coprocessor);

        // Write 11 raw keys (matching production kvengine storage format).
        for i in 0..11u32 {
            let k = format!("{:04}", i).into_bytes();
            let mut wb = WriteBatch::default();
            wb.reset(1);
            wb.put(LOCK_CF, &k, &k, 0, &[], 0);
            engine.write(&mut wb, &[]);
        }

        // Pass encoded keys — the same format the split controller produces from
        // storage resource tags (Key::from_raw(k).into_encoded()).
        let start_key = Key::from_raw(b"0000").into_encoded();
        let end_key = Key::from_raw(b"0010").into_encoded();
        runner.run(Task::split_check_key_range(
            region.clone(),
            Some(start_key),
            Some(end_key),
            SplitReason::Load,
            CheckPolicy::Scan,
            None,
        ));

        // 11 keys (0000-0010) → 11 buckets → mid=5 → raw key "0005"
        // → encoded via Key::from_raw(b"0005").into_encoded()
        let expected_split_key = Key::from_raw(b"0005");
        must_split_at(&peer_receiver, vec![expected_split_key.into_encoded()]);
    }

    /// Invalid encoded key range: start/end are raw bytes that cannot be
    /// decoded as memcomparable. The explicit decoding fails, so it logs a
    /// warning and uses them directly as raw kvengine bounds.
    #[test]
    fn test_load_split_invalid_encoded_key_uses_raw_bytes() {
        let (engines, _tmp_dir) = crate::store::tests::new_test_engines();
        let engine = engines.kv;

        let region = create_test_region(1, b"", b"");
        let (peer_sender, peer_receiver) = tikv_util::mpsc::unbounded();
        let (store_sender, _) = tikv_util::mpsc::unbounded();
        let router = crate::router::RaftRouter::new(peer_sender, store_sender);

        let cfg = Config {
            region_max_size: Some(tikv_util::config::ReadableSize(100)),
            ..Default::default()
        };
        let coprocessor = raftstore::coprocessor::CoprocessorHost::new(cfg);
        let mut runner = Runner::new(engine.clone(), router, coprocessor);

        // Single-byte keys 0x00..=0x0A are not valid memcomparable encoding,
        // so decoding returns Err and it uses them directly as raw keys.
        for i in 0..11u8 {
            let key = vec![i];
            let mut wb = WriteBatch::default();
            wb.reset(1);
            wb.put(LOCK_CF, &key, &key, 0, &[], 0);
            engine.write(&mut wb, &[]);
        }

        let start_key = vec![0x00u8];
        let end_key = vec![0x0Au8];
        runner.run(Task::split_check_key_range(
            region.clone(),
            Some(start_key),
            Some(end_key),
            SplitReason::Load,
            CheckPolicy::Scan,
            None,
        ));

        // 10 keys ([0x00]–[0x09], end 0x0A exclusive) → 10 buckets → mid=5 → raw key
        // [5]
        let expected = Key::from_raw(&[5u8]).into_encoded();
        must_split_at(&peer_receiver, vec![expected]);
    }

    /// Point range: start_key == end_key after decoding → produces empty scan
    /// and does not split.
    #[test]
    fn test_load_split_point_range_produces_no_split() {
        let (engines, _tmp_dir) = crate::store::tests::new_test_engines();
        let engine = engines.kv;

        let region = create_test_region(1, b"", b"");
        let (peer_sender, peer_receiver) = tikv_util::mpsc::unbounded();
        let (store_sender, _) = tikv_util::mpsc::unbounded();
        let router = crate::router::RaftRouter::new(peer_sender, store_sender);

        let cfg = Config {
            region_max_size: Some(tikv_util::config::ReadableSize(100)),
            ..Default::default()
        };
        let coprocessor = raftstore::coprocessor::CoprocessorHost::new(cfg);
        let mut runner = Runner::new(engine.clone(), router, coprocessor);

        for i in 0..11u32 {
            let k = format!("{:04}", i).into_bytes();
            let mut wb = WriteBatch::default();
            wb.reset(1);
            wb.put(LOCK_CF, &k, &k, 0, &[], 0);
            engine.write(&mut wb, &[]);
        }

        // Encoded start == encoded end → point range → empty scan
        let point_key = Key::from_raw(b"0005").into_encoded();
        runner.run(Task::split_check_key_range(
            region.clone(),
            Some(point_key.clone()),
            Some(point_key),
            SplitReason::Load,
            CheckPolicy::Scan,
            None,
        ));

        // Should not produce any split messages
        peer_receiver.try_recv().unwrap_err();
    }

    /// Small key range: with each_bucket_size=1, ≥2 keys in the range produce a
    /// split.
    #[test]
    fn test_load_split_small_key_range_produces_split() {
        let (engines, _tmp_dir) = crate::store::tests::new_test_engines();
        let engine = engines.kv;

        let region = create_test_region(1, b"", b"");
        let (peer_sender, peer_receiver) = tikv_util::mpsc::unbounded();
        let (store_sender, _) = tikv_util::mpsc::unbounded();
        let router = crate::router::RaftRouter::new(peer_sender, store_sender);

        let cfg = Config {
            region_max_size: Some(tikv_util::config::ReadableSize(100)),
            ..Default::default()
        };
        let coprocessor = raftstore::coprocessor::CoprocessorHost::new(cfg);
        let mut runner = Runner::new(engine.clone(), router, coprocessor);

        // Write only 3 keys — a very small hot range.
        for k in [b"aaa".as_ref(), b"bbb", b"ccc"] {
            let mut wb = WriteBatch::default();
            wb.reset(1);
            wb.put(LOCK_CF, k, k, 0, &[], 0);
            engine.write(&mut wb, &[]);
        }

        let start_key = Key::from_raw(b"aaa").into_encoded();
        let end_key = Key::from_raw(b"ccc").into_encoded();
        runner.run(Task::split_check_key_range(
            region.clone(),
            Some(start_key),
            Some(end_key),
            SplitReason::Load,
            CheckPolicy::Scan,
            None,
        ));

        // 2 keys visible ([aaa, ccc) exclusive end) → 2 buckets → mid=1 → raw key "bbb"
        let expected = Key::from_raw(b"bbb").into_encoded();
        must_split_at(&peer_receiver, vec![expected]);
    }

    /// Empty end key in key range: should scan until the end of the shard.
    #[test]
    fn test_load_split_empty_end_key_scans_to_end() {
        let (engines, _tmp_dir) = crate::store::tests::new_test_engines();
        let engine = engines.kv;

        let region = create_test_region(1, b"", b"");
        let (peer_sender, peer_receiver) = tikv_util::mpsc::unbounded();
        let (store_sender, _) = tikv_util::mpsc::unbounded();
        let router = crate::router::RaftRouter::new(peer_sender, store_sender);

        let cfg = Config {
            region_max_size: Some(tikv_util::config::ReadableSize(100)),
            ..Default::default()
        };
        let coprocessor = raftstore::coprocessor::CoprocessorHost::new(cfg);
        let mut runner = Runner::new(engine.clone(), router, coprocessor);

        // Write 11 keys.
        for i in 0..11u32 {
            let k = format!("{:04}", i).into_bytes();
            let mut wb = WriteBatch::default();
            wb.reset(1);
            wb.put(LOCK_CF, &k, &k, 0, &[], 0);
            engine.write(&mut wb, &[]);
        }

        // Pass empty end_key.
        let start_key = Key::from_raw(b"0000").into_encoded();
        runner.run(Task::split_check_key_range(
            region.clone(),
            Some(start_key),
            Some(vec![]),
            SplitReason::Load,
            CheckPolicy::Scan,
            None,
        ));

        // Scanning with empty end_key on kvengine should scan until the end of the
        // shard. There are 11 keys (0000-0010) -> 11 buckets -> mid=5 -> raw
        // key "0005".
        let expected = Key::from_raw(b"0005").into_encoded();
        must_split_at(&peer_receiver, vec![expected]);
    }
}
