// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Recent point-read keys accompany a voluntary leader transfer. The successor
//! resolves them against its own live SSTs and privately fills missing blocks.

use std::{
    cell::Cell,
    collections::HashSet,
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant},
};

use bytes::BufMut;
use kvproto::metapb::Region;
use parking_lot::{Condvar, FairMutex, Mutex};
use rand::Rng;
use tikv_util::{codec::bytes::decode_bytes, lru::LruCache, store::region::check_key_in_region};
use txn_types::Key;

#[cfg(feature = "testexport")]
use crate::table::sstable::BlockCacheKey;
use crate::{
    CF_LEVELS, Engine, IdVer, Shard, WRITE_CF,
    table::{InnerKey, sstable::SsTable},
};

const MAGIC: &[u8] = b"CKH1";
const KEYS_PER_REGION: usize = 4;
const HOT_KEYS_PER_REGION: usize = 2 * KEYS_PER_REGION;
const MAX_KEY_BYTES: usize = 256;
// Extra hints for hot Regions must fit the same message budget.
const MAX_HINT_BYTES: usize = MAGIC.len() + KEYS_PER_REGION * (MAX_KEY_BYTES + 2);
const SAMPLE_AGE: Duration = Duration::from_secs(10);
// Time spent waiting for credit does not count against this limit.
const PREFETCH_WORK_LIMIT: Duration = Duration::from_millis(500);
const MEMORY_CHECK_INTERVAL: Duration = Duration::from_millis(500);
pub(crate) const MAX_ITEM_BYTES: usize = 1 << 20;

#[derive(Default)]
struct RecentKeys {
    keys: Vec<(Instant, Vec<u8>)>,
    // Older timestamp of a consecutive pair ending at the latest or previous sample.
    latest_pair: Option<Instant>,
    previous_pair: Option<Instant>,
}

impl RecentKeys {
    fn record(&mut self, key: &[u8], now: Instant) {
        let owned = if let Some(i) = self.keys.iter().rposition(|(_, k)| k == key) {
            if i + 1 == self.keys.len() {
                self.previous_pair = None;
                self.latest_pair = Some(self.keys[i].0);
                self.keys[i].0 = now;
                return;
            }
            self.keys.remove(i).1
        } else {
            // The next heartbeat may promote this Region before another Get.
            if self.keys.len() == HOT_KEYS_PER_REGION {
                self.keys.remove(0);
            }
            key.to_vec()
        };
        self.previous_pair = self.latest_pair.take();
        self.keys.push((now, owned));
    }

    fn ranked(&self, now: Instant) -> impl Iterator<Item = &(Instant, Vec<u8>)> {
        let mut newest_first = self.keys.iter().rev();
        let mut first = newest_first.next();
        let mut second = newest_first.next();
        // Only A,A,B changes order. Both records fit together in every envelope,
        // so swapping them cannot displace another eligible key.
        if self.previous_pair.is_some_and(|at| now - at < SAMPLE_AGE) {
            std::mem::swap(&mut first, &mut second);
        }
        first.into_iter().chain(second).chain(newest_first)
    }
}

/// Store-local, bounded samples of successful point reads. Encoded keys are
/// copied only on a sample and decoded off the foreground path.
pub struct PointSamples(Mutex<PointSampleState>);

struct PointSampleState {
    regions: LruCache<u64, RecentKeys>,
    hot_regions: HashSet<u64>,
    last_hot_report: Instant,
}

impl PointSampleState {
    fn key_limit(&self, region: u64, now: Instant, heartbeat_interval: Duration) -> usize {
        if now.duration_since(self.last_hot_report) < heartbeat_interval.saturating_mul(2)
            && self.hot_regions.contains(&region)
        {
            HOT_KEYS_PER_REGION
        } else {
            KEYS_PER_REGION
        }
    }
}

impl PointSamples {
    /// Replace the read-hot set on each real Store heartbeat, including an
    /// empty report.
    pub fn update_reported_read_peers(&self, regions: impl Iterator<Item = u64>) {
        let hot_regions = regions.collect();
        let mut state = self.0.lock();
        state.last_hot_report = Instant::now();
        state.hot_regions = hot_regions;
    }

    /// Decide before copying a key or moving a sampler handle to the read
    /// worker.
    pub fn should_sample(&self) -> bool {
        thread_local! { static SKIP: Cell<u8> = const { Cell::new(0) }; }
        SKIP.with(|skip| {
            if let Some(next) = skip.get().checked_sub(1) {
                skip.set(next);
                false
            } else {
                // Vary the stride so periodic workloads do not hide the same keys.
                skip.set(rand::thread_rng().gen_range(32..96));
                true
            }
        })
    }

    /// Record a selected, successful point read without waiting on other
    /// readers.
    pub fn record(&self, region: u64, key: &Key) {
        if key.len() > MAX_KEY_BYTES {
            return;
        }
        let Some(mut state) = self.0.try_lock() else {
            return;
        };
        let now = Instant::now();
        if let Some(recent) = state.regions.get_mut(&region) {
            recent.record(key.as_encoded(), now);
        } else {
            let mut recent = RecentKeys::default();
            recent.record(key.as_encoded(), now);
            state.regions.insert(region, recent);
        }
    }

    /// Encode fresh, in-range samples in prefetch order. Use the current
    /// heartbeat interval so online changes also apply to the most recent
    /// report.
    pub fn hints(&self, region: &Region, heartbeat_interval: Duration) -> Vec<u8> {
        let Some(state) = self.0.try_lock() else {
            return Vec::new();
        };
        let Some(keys) = state.regions.get_no_promote(&region.id) else {
            return Vec::new();
        };
        let now = Instant::now();
        let mut out = Vec::new();
        for (_, key) in keys
            .ranked(now)
            .take_while(|(t, _)| now.duration_since(*t) < SAMPLE_AGE)
            .filter(|(_, key)| check_key_in_region(key, region))
            .take(state.key_limit(region.id, now, heartbeat_interval))
        {
            if out.is_empty() {
                out.extend_from_slice(MAGIC);
            }
            if out.len() + 2 + key.len() > MAX_HINT_BYTES {
                continue;
            }
            out.put_u16_le(key.len() as u16);
            out.extend_from_slice(key);
        }
        out
    }
}

// Stop on the first truncated or oversized key in the envelope payload.
fn hint_keys(mut rest: &[u8]) -> impl Iterator<Item = &[u8]> {
    std::iter::from_fn(move || {
        let (len, bytes) = rest.split_first_chunk::<2>()?;
        let len = u16::from_le_bytes(*len) as usize;
        let (key, next) = bytes.split_at_checked(len)?;
        rest = next;
        (len <= MAX_KEY_BYTES).then_some(key)
    })
    .take(HOT_KEYS_PER_REGION)
}

/// Store-wide admission for voluntary leader handoffs.
pub struct CacheTransfer {
    /// Shared by the foreground read path and the peer sending a transfer
    /// probe.
    pub samples: Option<Arc<PointSamples>>,
    budget: Arc<StoreBudget>,
}

// Keep enough room for one typical cold point per active Region. The worker
// charges actual file reads, including a minimum cost for a small random I/O.
const REGION_RESERVATION: usize = 256 << 10;
const MIN_READ_CHARGE: usize = 64 << 10;
// Background reads share the DFS blocking pool with other storage work.
const MAX_HANDOFF_WORKERS: usize = 64;

struct StoreBudget {
    state: Mutex<HandoffBudget>,
    // Serialize credit waits so a stream of small reads cannot starve a large
    // one. Released before file I/O. Raft never acquires this lock.
    read_turn: FairMutex<()>,
    shutdown: Condvar,
}

struct HandoffBudget {
    bytes_per_second: u64,
    burst: f64,
    reservation: usize,
    active: HashSet<u64>,
    reserved: usize,
    spent: f64,
    updated: Instant,
    stopped: bool,
}

impl HandoffBudget {
    fn new(bytes_per_second: u64) -> Self {
        let burst = bytes_per_second.div_ceil(10);
        Self {
            bytes_per_second,
            burst: burst as f64,
            reservation: burst.clamp(1, REGION_RESERVATION as u64) as usize,
            active: HashSet::new(),
            reserved: 0,
            spent: 0.0,
            updated: Instant::now(),
            stopped: false,
        }
    }

    fn refill(&mut self, now: Instant) {
        let elapsed = now.duration_since(self.updated).as_secs_f64();
        self.spent = (self.spent - elapsed * self.bytes_per_second as f64).max(0.0);
        self.updated = now;
    }

    fn reserve(&mut self, region: u64, now: Instant) -> bool {
        if self.stopped || self.active.contains(&region) {
            return false;
        }
        self.refill(now);
        let shares = (self.active.len() + 1) * self.reservation;
        let reason = if self.active.len() >= MAX_HANDOFF_WORKERS || shares as f64 > self.burst {
            "in_flight"
        } else if self.spent + (self.reserved + self.reservation) as f64 > self.burst {
            "bandwidth"
        } else {
            self.reserved += self.reservation;
            return self.active.insert(region);
        };
        crate::metrics::LEADER_CACHE_BUDGET_SKIPPED
            .with_label_values(&[reason])
            .inc();
        false
    }

    // An indivisible read larger than the burst can start with a full bucket.
    // Its whole cost must be repaid before the next such read can start.
    fn charge_or_wait(&mut self, size: usize, now: Instant) -> Result<usize, Duration> {
        self.refill(now);
        let cost = size.max(MIN_READ_CHARGE);
        let missing = self.spent - (self.burst - cost as f64).max(0.0);
        if missing > 0.0 {
            return Err(Duration::from_secs_f64(
                missing / self.bytes_per_second as f64,
            ));
        }
        self.spent += cost as f64;
        Ok(cost)
    }
}

/// Owns a Region's admission until its prefetch worker exits.
pub(crate) struct HandoffPermit {
    budget: Arc<StoreBudget>,
    region: u64,
    unused: usize,
    // Only time spent waiting for shared read credit extends this deadline.
    deadline: Instant,
}

impl HandoffPermit {
    pub(crate) fn expired(&self) -> bool {
        Instant::now() >= self.deadline
    }

    /// Return true only when the worker may issue the file read. Probe for
    /// a miss after taking the turn and after every wait, outside the budget
    /// lock. A hit, contention or shutdown consumes no credit.
    pub(crate) fn charge_read_if(
        &mut self,
        size: usize,
        mut missing: impl FnMut() -> bool,
    ) -> bool {
        let start = Instant::now();
        let _turn = self.budget.read_turn.lock();
        loop {
            if !missing() {
                self.deadline += start.elapsed();
                return false;
            }
            let mut state = self.budget.state.lock();
            if state.stopped || tikv_util::sys::memory_usage_reaches_high_water(&mut 0) {
                return false;
            }
            let now = Instant::now();
            match state.charge_or_wait(size, now) {
                Ok(cost) => {
                    let prepaid = self.unused.min(cost);
                    state.reserved -= prepaid;
                    self.unused -= prepaid;
                    self.deadline += now - start;
                    crate::metrics::LEADER_CACHE_READ_BYTES.inc_by(size as u64);
                    return true;
                }
                Err(wait) => {
                    // Also notice memory pressure on very slow configurations.
                    self.budget
                        .shutdown
                        .wait_for(&mut state, wait.min(MEMORY_CHECK_INTERVAL));
                }
            }
        }
    }
}

impl Drop for HandoffPermit {
    fn drop(&mut self) {
        let mut state = self.budget.state.lock();
        state.active.remove(&self.region);
        state.reserved -= self.unused;
    }
}

impl CacheTransfer {
    pub(crate) fn new(bytes_per_second: u64) -> Self {
        Self {
            samples: (bytes_per_second != 0).then(|| {
                Arc::new(PointSamples(Mutex::new(PointSampleState {
                    regions: LruCache::with_capacity(1024),
                    hot_regions: HashSet::new(),
                    last_hot_report: Instant::now(),
                })))
            }),
            budget: Arc::new(StoreBudget {
                state: Mutex::new(HandoffBudget::new(bytes_per_second)),
                read_turn: FairMutex::new(()),
                shutdown: Condvar::new(),
            }),
        }
    }

    pub(crate) fn stop(&self) {
        self.budget.state.lock().stopped = true;
        self.budget.shutdown.notify_one();
    }

    #[cfg(test)]
    pub(crate) fn spent_credit(&self) -> f64 {
        self.budget.state.lock().spent
    }

    /// Reserve before spawning. A duplicate or unfunded hint never queues on
    /// Raft.
    pub(crate) fn try_receive(&self, region: u64) -> Option<HandoffPermit> {
        if self.samples.is_none() || tikv_util::sys::memory_usage_reaches_high_water(&mut 0) {
            return None;
        }
        let Some(mut budget) = self.budget.state.try_lock() else {
            crate::metrics::LEADER_CACHE_BUDGET_SKIPPED
                .with_label_values(&["contended"])
                .inc();
            return None;
        };
        let now = Instant::now();
        budget.reserve(region, now).then(|| HandoffPermit {
            budget: Arc::clone(&self.budget),
            region,
            unused: budget.reservation,
            deadline: now + PREFETCH_WORK_LIMIT,
        })
    }
}

// Keep only the matching SST handles across credit waits. Holding the shard or
// its data snapshot here would also pin unrelated memtables during a flush.
fn handoff_tables(shard: Arc<Shard>, key: InnerKey<'_>) -> impl Iterator<Item = (usize, SsTable)> {
    let data = shard.get_data();
    let tables: [_; CF_LEVELS[WRITE_CF]] = std::array::from_fn(|i| {
        let level = &data.cfs[WRITE_CF].levels[i];
        let sst = level.get_table(key)?;
        (sst.smallest() <= key).then(|| (level.level, sst.clone()))
    });
    IntoIterator::into_iter(tables).flatten()
}

impl Engine {
    /// Begin a bounded local prefetch without waiting for I/O in Raft.
    pub fn prefetch_handoff_keys(&self, region: IdVer, hints: Vec<u8>) {
        if !hints.starts_with(MAGIC) || hints.len() > MAX_HINT_BYTES {
            return;
        }
        let Some(mut permit) = self.cache_transfer.try_receive(region.id) else {
            return;
        };
        let engine = self.clone();
        self.fs.get_runtime().spawn_blocking(move || {
            fail::fail_point!("leader_cache_before_prefetch");
            for mut encoded in hint_keys(&hints[MAGIC.len()..]) {
                if permit.expired() || engine.shutting_down.load(Ordering::Acquire) {
                    break;
                }
                let Ok(raw) = decode_bytes(&mut encoded, false) else {
                    continue;
                };
                let Some(shard) = engine.get_shard(region.id).filter(|s| s.ver == region.ver)
                else {
                    break;
                };
                if raw.as_slice() < shard.range.outer_start.as_ref()
                    || raw.as_slice() >= shard.range.outer_end.as_ref()
                {
                    continue;
                }
                let key = InnerKey::from_outer_key(&raw);
                for (level, sst) in handoff_tables(shard, key) {
                    if sst.prefetch_point(key, level, &mut permit).is_err() {
                        crate::metrics::LEADER_CACHE_READ_ERRORS.inc();
                        break;
                    }
                }
            }
        });
    }
}

#[cfg(feature = "testexport")]
impl Engine {
    /// Keep the Region busy until the returned guard is dropped.
    pub fn test_hold_handoff(&self, region: u64) -> impl Drop {
        self.cache_transfer.try_receive(region).unwrap()
    }

    /// Check the ordinary Region hint set without reading the point.
    pub fn test_has_hint(&self, region: &Region, key: &Key) -> bool {
        let samples = self.cache_transfer.samples.as_ref().unwrap();
        let hints = samples.hints(region, Duration::ZERO);
        hints
            .strip_prefix(MAGIC)
            .is_some_and(|payload| hint_keys(payload).any(|k| k == key.as_encoded()))
    }

    /// Resolve the physical data block for a point in a compacted test Region.
    pub fn test_point_block_key(&self, region: u64, key: &[u8]) -> Option<BlockCacheKey> {
        let key = InnerKey::from_outer_key(key);
        let (_, sst) = handoff_tables(self.get_shard(region)?, key).next()?;
        let index = sst.try_load_index(true).unwrap();
        let addr = index.get_block_addr(index.point_block_pos(key)?);
        Some(BlockCacheKey::new(addr.origin_fid, addr.origin_off))
    }

    /// Observe publication without recording a cache hit or issuing a read.
    pub fn test_block_resident(&self, key: &BlockCacheKey) -> bool {
        self.cache.contains_block(key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_handoff_keeps_matching_tables_without_pinning_retired_memtables() {
        use crate::{
            shard::{ShardCfBuilder, ShardDataBuilder},
            table::sstable::test_util::build_test_table_with_kvs,
            test_engine::new_test_engine,
        };

        let (engine, _tx) = new_test_engine();
        let shard = engine.get_shard(1).unwrap();
        let mut cf = ShardCfBuilder::new(WRITE_CF);
        for (level, key) in [(1, "k"), (2, "z"), (3, "k")] {
            cf.add_table(
                build_test_table_with_kvs(&[(key.into(), "v".into())]),
                level,
            );
        }
        let mut cfs = shard.get_data().cfs.clone();
        cfs[WRITE_CF] = cf.build();
        let mut builder = ShardDataBuilder::new(shard.get_data());
        builder.set_cfs(cfs);
        shard.set_data(builder.build());

        let old = Arc::downgrade(&shard.get_writable_mem_table().core);
        let tables = handoff_tables(shard.clone(), InnerKey::from_inner_buf(b"k"));

        // Replace the generation while prefetch still owns the selected tables.
        let mut builder = ShardDataBuilder::new(shard.get_data());
        builder.set_mem_tbls(vec![shard.get_writable_mem_table().new_empty_like()]);
        shard.set_data(builder.build());
        assert!(old.upgrade().is_none());
        assert!(tables.map(|(level, _)| level).eq([1, 3]));
    }

    #[test]
    fn test_handoff_hint_order_uses_only_three_fresh_samples() {
        let now = Instant::now();
        let mut recent = RecentKeys::default();
        recent.record(b"a", now - SAMPLE_AGE);
        recent.record(b"a", now);
        for (key, expected) in [
            (b'b', &b"ba"[..]), // The older A has expired.
            (b'b', b"ba"),
            (b'a', b"ba"), // B,B,A
            (b'a', b"ab"),
            (b'c', b"acb"), // A,A,C
            (b'b', b"bca"), // A,C,B
        ] {
            recent.record(&[key], now);
            let order: Vec<_> = recent.ranked(now).map(|(_, key)| key[0]).collect();
            assert_eq!(order, expected);
        }
    }

    #[test]
    fn test_handoff_hints_expand_only_for_current_read_hot_peers() {
        let transfer = CacheTransfer::new(1);
        let samples = transfer.samples.as_ref().unwrap();
        let mut region = Region::default();
        region.set_id(42);
        let populate = |width| {
            for i in 0..10 {
                samples.record(region.id, &Key::from_raw(&vec![i; width]));
            }
        };
        let check = |width, count, interval| {
            let mut expected = MAGIC.to_vec();
            for i in (0..10).rev().take(count) {
                let key = Key::from_raw(&vec![i; width]);
                expected.put_u16_le(key.len() as u16);
                expected.extend_from_slice(key.as_encoded());
            }
            assert!(expected.len() <= MAX_HINT_BYTES);
            assert_eq!(samples.hints(&region, interval), expected);
        };
        let interval = Duration::from_secs(2);
        samples.update_reported_read_peers(std::iter::once(region.id + 1));
        populate(1);
        check(1, 4, interval);
        samples.update_reported_read_peers(std::iter::once(region.id));
        check(1, 8, interval);
        // The same report is five seconds old, and only the live interval changes.
        samples.0.lock().last_hot_report -= Duration::from_secs(5);
        check(1, 4, interval);
        check(1, 8, Duration::from_secs(12));
        samples.update_reported_read_peers(std::iter::empty());
        check(1, 4, Duration::from_secs(12));

        // Four long encoded keys fit even when the Region qualifies for eight hints.
        samples.update_reported_read_peers(std::iter::once(region.id));
        populate(216);
        check(216, 4, interval);
        samples.record(region.id, &Key::from_raw(&[9; 216]));
        samples.record(region.id, &Key::from_raw(&[8; 216]));
        check(216, 4, interval);
    }

    #[test]
    fn test_handoff_hints_skip_keys_outside_the_region_after_split() {
        let transfer = CacheTransfer::new(1);
        let samples = transfer.samples.as_ref().unwrap();
        let mut region = Region::default();
        region.set_id(42);
        let retained = Key::from_raw(b"m");
        samples.record(region.id, &retained);
        let interval = Duration::from_secs(10);
        let retained_hint = samples.hints(&region, interval);
        assert!(!retained_hint.is_empty());
        for raw in [b"a", b"a", b"z"] {
            samples.record(region.id, &Key::from_raw(raw));
        }

        region.set_start_key(retained.into_encoded());
        region.set_end_key(Key::from_raw(b"z").into_encoded());
        assert_eq!(samples.hints(&region, interval), retained_hint);
        region.set_start_key(Key::from_raw(b"n").into_encoded());
        assert!(samples.hints(&region, interval).is_empty());
    }

    #[test]
    fn test_region_admission_shares_credit_and_caps_blocking_workers() {
        for (rate, workers) in [(50 << 20, 20), (2 << 30, MAX_HANDOFF_WORKERS)] {
            let transfer = CacheTransfer::new(rate);
            // Reject duplicates while there is capacity, then reclaim the full budget.
            let first = transfer.try_receive(0).unwrap();
            assert!(transfer.try_receive(0).is_none());
            drop(first);
            let mut permits: Vec<_> = (0..workers)
                .map(|id| transfer.try_receive(id as u64).unwrap())
                .collect();
            assert!(transfer.try_receive(1000).is_none());
            drop(permits.pop());
            assert!(transfer.try_receive(1000).is_some());
        }
        assert!(CacheTransfer::new(0).try_receive(1).is_none());
    }

    #[test]
    fn test_admitted_reads_share_one_burst_and_pay_for_small_operations() {
        let mut budget = HandoffBudget::new(50 << 20);
        let start = budget.updated;
        for id in 0..20 {
            assert!(budget.reserve(id, start));
        }
        // The 80th small read spends the last of the Store's 5 MiB burst.
        for _ in 0..80 {
            assert_eq!(budget.charge_or_wait(4096, start), Ok(MIN_READ_CHARGE));
        }
        let wait = Duration::from_micros(1250);
        assert_eq!(budget.charge_or_wait(4096, start), Err(wait));
        assert_eq!(budget.charge_or_wait(4096, start), Err(wait));
        assert_eq!(
            budget.charge_or_wait(4096, start + wait),
            Ok(MIN_READ_CHARGE)
        );
        assert_eq!(
            budget.charge_or_wait(1 << 20, start + wait),
            Err(Duration::from_millis(20))
        );

        // Even if several timers wake late the bucket only holds one burst.
        let late = start + Duration::from_secs(2);
        for _ in 0..5 {
            assert_eq!(budget.charge_or_wait(1 << 20, late), Ok(1 << 20));
        }
        assert_eq!(
            budget.charge_or_wait(1 << 20, late),
            Err(Duration::from_millis(20))
        );
    }

    #[test]
    fn test_cache_hit_after_queueing_spends_no_credit() {
        let transfer = CacheTransfer::new(50 << 20);
        let mut permit = transfer.try_receive(1).unwrap();
        let reserved = permit.unused;
        assert!(!permit.charge_read_if(4096, || {
            assert!(transfer.budget.read_turn.is_locked());
            assert!(transfer.budget.state.try_lock().is_some());
            false
        }));
        assert_eq!(permit.unused, reserved);
        assert_eq!(transfer.spent_credit(), 0.0);
    }

    #[test]
    fn test_reuse_foreground_fills_during_credit_wait() {
        use crate::{
            table::{
                file::File,
                sstable::{
                    BlockCacheKey,
                    test_util::{build_test_table_file, new_test_cache, new_test_local_file},
                },
            },
            tests::ReadMode,
        };

        let file = build_test_table_file(&[("k".into(), "v".into())], ReadMode::Sync);
        let (_dir, file) = new_test_local_file(file.id(), &file.read_all().unwrap());

        // A small point at L3 reads only the index and data block. Make each
        // of them the first miss in turn and fill it during the credit wait.
        for fill_data in [false, true] {
            let cache = new_test_cache();
            let table = SsTable::new(
                file.clone(),
                cache.clone(),
                cloud_encryption::EncryptionState::Disabled,
            )
            .unwrap();
            if fill_data {
                table.try_load_index(true).unwrap();
            }
            let transfer = CacheTransfer::new(50 << 20);
            let mut permit = transfer.try_receive(1).unwrap();
            let reserved = permit.unused;
            // Hold the first file read until the foreground has populated the cache.
            let mut state = transfer.budget.state.lock();
            state.spent = state.bytes_per_second as f64 * 10.0;
            let initial = state.updated;
            drop(state);
            let bg = table.clone();
            let worker = std::thread::spawn(move || {
                bg.prefetch_point(InnerKey::from_inner_buf(b"k"), 3, &mut permit)
                    .unwrap();
                permit
            });
            while transfer.budget.state.lock().updated == initial {
                assert!(initial.elapsed() < Duration::from_secs(5));
                std::thread::yield_now();
            }
            let addr = table.try_load_index(true).unwrap().get_block_addr(0);
            let block = BlockCacheKey::new(addr.origin_fid, addr.origin_off);
            if fill_data {
                let key = InnerKey::from_inner_buf(b"k");
                table
                    .get(key, 1, farmhash::fingerprint64(&key), &mut Vec::new(), 3)
                    .unwrap();
            }
            assert_eq!(cache.contains_block(&block), fill_data);
            transfer.budget.state.lock().spent = 0.0;
            transfer.budget.shutdown.notify_one();
            let permit = worker.join().unwrap();
            assert!(cache.contains_block(&block));
            assert_eq!(
                reserved - permit.unused,
                if fill_data { 0 } else { MIN_READ_CHARGE }
            );
        }
    }

    #[test]
    fn test_pacing_keeps_an_admitted_region_live_until_its_reads_finish() {
        let transfer = CacheTransfer::new(128 << 10);
        let mut permit = transfer.try_receive(1).unwrap();
        let start = Instant::now();
        // Each small file read costs half a second of credit at this rate.
        assert!(permit.charge_read_if(4096, || true));
        assert!(permit.charge_read_if(4096, || true));
        assert!(start.elapsed() >= PREFETCH_WORK_LIMIT);
        assert!(!permit.expired());
        assert!(permit.charge_read_if(4096, || true));
        assert!(!permit.expired());
    }

    #[test]
    fn test_oversized_read_spends_the_full_cost() {
        let transfer = CacheTransfer::new(1);
        let mut permit = transfer.try_receive(1).unwrap();
        assert!(permit.charge_read_if(MAX_ITEM_BYTES, || true));
        let mut state = transfer.budget.state.lock();
        let now = state.updated;
        assert_eq!(
            state.charge_or_wait(1, now),
            Err(Duration::from_secs(MAX_ITEM_BYTES as u64))
        );
        assert!(!state.reserve(2, now + Duration::from_secs(1)));
    }

    #[test]
    fn test_shutdown_wakes_credit_waiters_and_stops_admission() {
        let transfer = CacheTransfer::new(50 << 20);
        let mut permit = transfer.try_receive(1).unwrap();
        let budget = transfer.budget.clone();
        let (tx, rx) = std::sync::mpsc::sync_channel(0);
        let worker = std::thread::spawn(move || {
            // stop() can acquire the lock only once the waiter releases it.
            let mut state = budget.state.lock();
            tx.send(()).unwrap();
            let wait = budget.shutdown.wait_for(&mut state, Duration::from_secs(5));
            assert!(!wait.timed_out());
            assert!(state.stopped);
        });
        rx.recv_timeout(Duration::from_secs(5)).unwrap();
        transfer.stop();
        worker.join().unwrap();
        assert!(!permit.charge_read_if(1, || true));
        assert!(transfer.try_receive(2).is_none());
    }

    #[test]
    fn test_contended_admission_is_counted_without_waiting_for_the_budget() {
        let transfer = CacheTransfer::new(50 << 20);
        let skipped = crate::metrics::LEADER_CACHE_BUDGET_SKIPPED.with_label_values(&["contended"]);
        let before = skipped.get();
        let _held = transfer.budget.state.lock();
        assert!(transfer.try_receive(1).is_none());
        assert!(skipped.get() > before);
    }
}
