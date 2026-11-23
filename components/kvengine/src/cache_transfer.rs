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
const MAX_KEY_BYTES: usize = 256;
const SAMPLE_AGE: Duration = Duration::from_secs(10);
/// Lifetime of speculative work and the interval for resending hints to the
/// same peer.
pub const HANDOFF_WINDOW: Duration = Duration::from_millis(500);
pub(crate) const MAX_ITEM_BYTES: usize = 1 << 20;

type RecentKeys = Vec<(Instant, Vec<u8>)>;

/// Store-local, bounded samples of successful point reads. Encoded keys are
/// copied only on a sample and decoded off the foreground path.
pub struct PointSamples(Mutex<LruCache<u64, RecentKeys>>);

impl PointSamples {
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
        let Some(mut regions) = self.0.try_lock() else {
            return;
        };
        let now = Instant::now();
        if let Some(keys) = regions.get_mut(&region) {
            if let Some(i) = keys.iter().position(|(_, k)| k == key.as_encoded()) {
                let (_, existing) = keys.remove(i);
                keys.push((now, existing));
            } else {
                if keys.len() == KEYS_PER_REGION {
                    keys.remove(0);
                }
                keys.push((now, key.as_encoded().clone()));
            }
        } else {
            regions.insert(region, vec![(now, key.as_encoded().clone())]);
        }
    }

    /// Encode fresh samples within the current Region bounds, newest first.
    pub fn hints(&self, region: &Region) -> Vec<u8> {
        let Some(regions) = self.0.try_lock() else {
            return Vec::new();
        };
        let mut out = Vec::new();
        if let Some(keys) = regions.get_no_promote(&region.id) {
            for (_, key) in keys
                .iter()
                .rev()
                .take_while(|(t, _)| t.elapsed() < SAMPLE_AGE)
                .filter(|(_, key)| check_key_in_region(key, region))
            {
                if out.is_empty() {
                    out.extend_from_slice(MAGIC);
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
            samples: (concurrency != 0)
                .then(|| Arc::new(PointSamples(Mutex::new(LruCache::with_capacity(1024))))),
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
        if !hints.starts_with(MAGIC)
            || hints.len() > MAGIC.len() + KEYS_PER_REGION * (MAX_KEY_BYTES + 2)
        {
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
            for _ in 0..KEYS_PER_REGION {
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
    fn handoff_hints_skip_keys_outside_the_region_after_split() {
        let transfer = CacheTransfer::new(1);
        let samples = transfer.samples.as_ref().unwrap();
        let mut region = Region::default();
        region.set_id(42);
        let retained = Key::from_raw(b"m");
        samples.record(region.id, &retained);
        let retained_hint = samples.hints(&region);
        assert!(!retained_hint.is_empty());
        for raw in [b"a", b"z"] {
            samples.record(region.id, &Key::from_raw(raw));
        }

        region.set_start_key(retained.into_encoded());
        region.set_end_key(Key::from_raw(b"z").into_encoded());
        assert_eq!(samples.hints(&region), retained_hint);
        region.set_start_key(Key::from_raw(b"n").into_encoded());
        assert!(samples.hints(&region).is_empty());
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
