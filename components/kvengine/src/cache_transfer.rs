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
    sync::Arc,
    time::{Duration, Instant},
};

use bytes::BufMut;
use kvproto::metapb::Region;
use parking_lot::Mutex;
use rand::Rng;
use tikv_util::{DeferContext, lru::LruCache, store::region::check_key_in_region};
use txn_types::Key;

#[cfg(feature = "testexport")]
use crate::table::sstable::{BlockCacheKey, CacheItem};
use crate::{Engine, IdVer, WRITE_CF, table::InnerKey};

const MAGIC: &[u8] = b"CKH1";
const KEYS_PER_REGION: usize = 4;
const HOT_KEYS_PER_REGION: usize = 2 * KEYS_PER_REGION;
const MAX_KEY_BYTES: usize = 256;
// Older CKH1 receivers accept this envelope and consume its first four keys.
const MAX_HINT_BYTES: usize = MAGIC.len() + KEYS_PER_REGION * (MAX_KEY_BYTES + 2);
const SAMPLE_AGE: Duration = Duration::from_secs(10);
/// Lifetime of speculative work and the interval for resending hints to the
/// same peer.
pub const HANDOFF_WINDOW: Duration = Duration::from_millis(500);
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
            state.regions.insert(
                region,
                RecentKeys {
                    keys: vec![(now, key.as_encoded().clone())],
                    ..Default::default()
                },
            );
        }
    }

    /// Encode fresh, in-range samples in prefetch order. Use the current
    /// heartbeat interval so online changes also apply to the most recent
    /// report.
    pub fn hints(&self, region: &Region, heartbeat_interval: Duration) -> Vec<u8> {
        let Some(state) = self.0.try_lock() else {
            return Vec::new();
        };
        let mut out = Vec::new();
        let now = Instant::now();
        if let Some(keys) = state.regions.get_no_promote(&region.id) {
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
        }
        out
    }
}

/// Store admission covers both concurrent workers and sustained physical I/O.
pub struct CacheTransfer {
    /// Shared by the foreground read path and the peer sending a transfer
    /// probe.
    pub samples: Option<Arc<PointSamples>>,
    concurrency: usize,
    active: Arc<Mutex<Vec<u64>>>,
    io: Mutex<IoWindow>,
}

struct IoWindow {
    start: Instant,
    reads: usize,
    bytes: usize,
}

impl CacheTransfer {
    pub(crate) fn new(concurrency: usize) -> Self {
        Self {
            samples: (concurrency != 0).then(|| {
                Arc::new(PointSamples(Mutex::new(PointSampleState {
                    regions: LruCache::with_capacity(1024),
                    hot_regions: HashSet::new(),
                    last_hot_report: Instant::now(),
                })))
            }),
            concurrency,
            active: Arc::default(),
            io: Mutex::new(IoWindow {
                start: Instant::now(),
                reads: 0,
                bytes: 0,
            }),
        }
    }

    /// Reserve one worker per Region without queuing obsolete work.
    pub fn try_receive(&self, region: u64) -> Option<impl Drop + Send + use<>> {
        if self.concurrency == 0 || tikv_util::sys::memory_usage_reaches_high_water(&mut 0) {
            return None;
        }
        let mut active = self.active.try_lock()?;
        if active.len() >= self.concurrency || active.contains(&region) {
            return None;
        }
        active.push(region);
        let regions = self.active.clone();
        Some(DeferContext::new(move || {
            regions.lock().retain(|r| *r != region)
        }))
    }

    // Across the whole Store allow at most 16 reads and 1 MiB per 100 ms.
    // Count metadata as well as data, including unsuccessful or duplicate reads.
    pub(crate) fn admit_read(&self, len: usize, deadline: Instant) -> bool {
        let now = Instant::now();
        if now >= deadline
            || len == 0
            || len > MAX_ITEM_BYTES
            || tikv_util::sys::memory_usage_reaches_high_water(&mut 0)
        {
            return false;
        }
        let mut io = self.io.lock();
        if now.saturating_duration_since(io.start) >= Duration::from_millis(100) {
            *io = IoWindow {
                start: now,
                reads: 0,
                bytes: 0,
            };
        }
        if io.reads == 16 || io.bytes + len > MAX_ITEM_BYTES {
            return false;
        }
        io.reads += 1;
        io.bytes += len;
        true
    }
}

impl Engine {
    /// Begin a bounded local prefetch without waiting for I/O in Raft.
    pub fn prefetch_handoff_keys(&self, region: IdVer, hints: Vec<u8>) {
        if !hints.starts_with(MAGIC) || hints.len() > MAX_HINT_BYTES {
            return;
        }
        let Some(permit) = self.cache_transfer.try_receive(region.id) else {
            return;
        };
        let engine = self.clone();
        let deadline = Instant::now() + HANDOFF_WINDOW;
        self.fs.get_runtime().spawn_blocking(move || {
            let _permit = permit;
            fail::fail_point!("leader_cache_before_prefetch");
            let mut rest = &hints[MAGIC.len()..];
            for _ in 0..HOT_KEYS_PER_REGION {
                if rest.len() < 2 || Instant::now() >= deadline {
                    break;
                }
                let len = u16::from_le_bytes([rest[0], rest[1]]) as usize;
                let Some((encoded, next)) = rest[2..].split_at_checked(len) else {
                    break;
                };
                if len > MAX_KEY_BYTES {
                    break;
                }
                rest = next;
                let Ok(raw) = Key::from_encoded_slice(encoded).to_raw() else {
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
                let data = shard.get_data();
                for level in &data.cfs[WRITE_CF].levels {
                    if let Some(sst) = level.get_table(key).filter(|sst| sst.smallest() <= key) {
                        if sst
                            .prefetch_point(key, level.level, &engine.cache_transfer, deadline)
                            .is_err()
                        {
                            break;
                        }
                    }
                }
            }
        });
    }

    /// Resolve the physical data block for a point in a compacted test Region.
    #[cfg(feature = "testexport")]
    pub fn test_point_block_key(&self, region: u64, key: &[u8]) -> Option<BlockCacheKey> {
        let key = crate::table::InnerKey::from_outer_key(key);
        let shard = self.get_shard(region)?;
        let data = shard.get_data();
        let sst = data.cfs[WRITE_CF]
            .levels
            .iter()
            .flat_map(|l| l.tables.iter())
            .find(|sst| sst.smallest() <= key && key <= sst.biggest())?;
        let index = sst.load_index(true);
        let addr = index.get_block_addr(index.point_block_pos(key)?);
        Some(BlockCacheKey::new(addr.origin_fid, addr.origin_off))
    }

    /// Observe publication without recording a cache hit or issuing a read.
    #[cfg(feature = "testexport")]
    pub fn test_block_resident(&self, key: &BlockCacheKey) -> bool {
        matches!(self.cache.peek_for_transfer(key), Some(CacheItem::Block(_)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
    fn handoff_hints_expand_only_for_current_read_hot_peers() {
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

        // Four long encoded keys fill the envelope accepted by an older peer.
        samples.update_reported_read_peers(std::iter::once(region.id));
        populate(216);
        check(216, 4, interval);
        samples.record(region.id, &Key::from_raw(&[9; 216]));
        samples.record(region.id, &Key::from_raw(&[8; 216]));
        check(216, 4, interval);
    }

    #[test]
    fn handoff_hints_skip_keys_outside_the_region_after_split() {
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
    fn local_prefetch_shares_io_budget_across_regions_and_skips_duplicate_work() {
        let transfer = CacheTransfer::new(2);
        let first = transfer.try_receive(1).unwrap();
        assert!(transfer.try_receive(1).is_none());
        let second = transfer.try_receive(2).unwrap();
        assert!(transfer.try_receive(3).is_none());
        let deadline = Instant::now() + HANDOFF_WINDOW;
        for _ in 0..16 {
            assert!(transfer.admit_read(1, deadline));
        }
        drop(first);
        drop(second);
        let _third = transfer.try_receive(3).unwrap();
        assert!(!transfer.admit_read(1, deadline));
        transfer.io.lock().start -= Duration::from_secs(1);
        assert!(transfer.admit_read(MAX_ITEM_BYTES, deadline));
        assert!(!transfer.admit_read(1, deadline));
        assert!(!transfer.admit_read(1, Instant::now()));
    }
}
