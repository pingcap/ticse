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

use std::{
    cell::Cell, collections::BTreeSet, future::Future, sync::Arc, task::Poll, time::Duration,
};

use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::Mutex;
use tikv_util::{
    deadline::Deadline,
    memory::{MemoryLimiter, MemoryLimiterGuard},
    retry::sleep_async,
};

use crate::{
    ia::{queue::S3FifoHandle, types::FileSegmentIdent},
    table::{Error, Result},
};

thread_local! {
    static READ_MEMORY_FAILURE: Cell<Option<std::result::Result<(), u64>>> = const { Cell::new(None) };
}

/// Abort an async request when an IA read cannot acquire memory after reclaim.
/// The failing read yields instead of returning an error to infallible
/// iterators; this boundary drops the execution future and returns the exceeded
/// byte count. Only inline async reads participate: the context is installed
/// per poll, before reads spawn IO, and restored before another task can run on
/// the same thread.
pub async fn abort_on_memory_limit<F: Future>(future: F) -> std::result::Result<F::Output, u64> {
    let mut future = std::pin::pin!(future);
    std::future::poll_fn(|cx| {
        let previous = READ_MEMORY_FAILURE.replace(Some(Ok(())));
        tikv_util::defer! { READ_MEMORY_FAILURE.set(previous) }
        let result = future.as_mut().poll(cx);
        match READ_MEMORY_FAILURE.get() {
            Some(Err(exceeded)) => Poll::Ready(Err(exceeded)),
            _ => result.map(Ok),
        }
    })
    .await
}

/// A synchronous block_on cannot yield to the enclosing request boundary.
/// Keep its existing memory-wait behavior instead of stranding a pending read.
pub(super) fn without_memory_limit_abort<T>(read: impl FnOnce() -> T) -> T {
    let previous = READ_MEMORY_FAILURE.replace(None);
    tikv_util::defer! { READ_MEMORY_FAILURE.set(previous) }
    read()
}

/// One counter covers requests, downloads and backing through reader release.
/// Retention uses a lower admission waterline, not a separate quota or pool.
pub struct SegmentMemoryBudget {
    shared: MemoryLimiter,
    retention_limit: u64,
    reclaim: tokio::sync::Mutex<()>,
    prefetch_limit: MemoryLimiter,
    retained: Arc<DashMap<FileSegmentIdent, (Bytes, usize)>>,
    active_reads: Arc<Mutex<ActiveReads>>,
}

impl SegmentMemoryBudget {
    /// The manager validates that shared capacity covers twice its small queue,
    /// whose capacity also bounds each admitted read and the configured
    /// segment.
    pub fn new(shared: MemoryLimiter, segment_size: u64) -> Self {
        let minimum = segment_size * 2;
        // Base demand headroom on one configured segment. Idle IO slots do
        // not withhold capacity; active downloads reserve both buffers against
        // the shared counter before GET.
        let headroom = minimum.min(shared.capacity() / 2);
        Self {
            retention_limit: shared.capacity() - headroom,
            prefetch_limit: MemoryLimiter::new(shared.capacity() / 2, None),
            retained: Default::default(),
            active_reads: Default::default(),
            shared,
            reclaim: tokio::sync::Mutex::new(()),
        }
    }

    /// Also bounds FIFO metadata when configured queue targets are
    /// overcommitted.
    pub fn retention_limit(&self) -> u64 {
        self.retention_limit
    }

    /// Re-admit already charged backing only below the retention waterline.
    pub fn can_retain(&self) -> bool {
        self.shared.used() <= self.retention_limit
    }

    /// Admit the entire prefetch before IO. Protected backing is capped at half
    /// the shared budget; source/copy space also uses the shared counter.
    pub async fn reserve_prefetch(
        &self,
        idents: impl Iterator<Item = FileSegmentIdent> + Clone,
        fifo: &S3FifoHandle,
    ) -> Result<Option<Vec<PrefetchReservation>>> {
        let Some(bytes) = idents
            .clone()
            .try_fold(0u64, |n, ident| n.checked_add(ident.size()))
        else {
            return Ok(None);
        };
        let Ok(mut protection) = self.prefetch_limit.acquire(bytes) else {
            return Ok(None);
        };
        let required = bytes * 2;
        if required > self.retention_limit {
            return Ok(None);
        }
        let acquire = || {
            self.shared
                .acquire_with_limit(required, self.retention_limit)
        };
        let mut memory = match acquire() {
            Ok(memory) => memory,
            Err(_) => {
                let Ok(_reclaim) = self.reclaim.try_lock() else {
                    return Ok(None);
                };
                fifo.reclaim_memory(MemoryReclaim {
                    limiter: self.shared.clone(),
                    target_used: self.retention_limit - required,
                    incoming: None,
                })
                .await?;
                let Ok(memory) = acquire() else {
                    return Ok(None);
                };
                memory
            }
        };
        Ok(Some(
            idents
                .map(|ident| {
                    let bytes = ident.size();
                    crate::metrics::ENGINE_IA_MEMORY_STORE_READ_RESERVED_BYTES.add(bytes as i64);
                    PrefetchReservation {
                        read: Some(SegmentReadReservation {
                            bytes,
                            memory: memory.split(bytes * 2),
                            cached: true,
                            active_read: None,
                        }),
                        protection: protection.split(bytes),
                        retained: self.retained.clone(),
                    }
                })
                .collect(),
        ))
    }

    /// Find backing still held by a request, handle or mmap after FIFO
    /// eviction.
    pub fn retained(&self, ident: FileSegmentIdent) -> Option<Bytes> {
        self.retained.get(&ident).map(|entry| entry.0.clone())
    }

    /// Keep discovery alive through the last clone or slice of these bytes.
    pub fn retain(&self, ident: FileSegmentIdent, data: &Bytes) -> Bytes {
        Bytes::from_owner(RetainedSegment::new(ident, data, self.retained.clone()))
    }

    /// Reclaim before GET; prefetch skips if admission is unavailable. Scoped
    /// execution retries while its initial batch of active reads can release
    /// quota; other demand readers may wait until their caller cancels.
    pub async fn reserve_read(
        &self,
        ident: FileSegmentIdent,
        prefetch: bool,
        deadline: Option<Deadline>,
        fifo: &S3FifoHandle,
        wait_for_memory: bool,
    ) -> Result<SegmentReadReservation> {
        let occupy_budget = || {
            fail::fail_point!("ia_memory_reserve_full", |_| {
                self.shared
                    .acquire(self.shared.capacity().saturating_sub(self.shared.used()))
                    .ok()
            });
            None
        };
        let _occupied: Option<MemoryLimiterGuard> = occupy_budget();
        let bytes = ident.size();
        // Only this read's source buffer is excluded from the retention
        // waterline. Every previously admitted cache backing (including pending
        // downloads and pinned readers) is still counted, so caching cannot
        // consume demand headroom even when downloads finish out of order.
        let limit = self
            .shared
            .capacity()
            .min(self.retention_limit.saturating_add(bytes));
        let acquire = || self.shared.acquire_with_limit(bytes * 2, limit);
        let mut wait_through = None;
        let (memory, cached) = loop {
            // Check before acquiring/reclaiming so a finishing read's released
            // quota gets one final admission attempt before we abort.
            let batch_finished = wait_through.is_some_and(|last_id| {
                let active = self.active_reads.lock();
                active.ids.first().is_none_or(|id| *id > last_id)
            });
            let exceeded = match acquire() {
                Ok(guard) => break (guard, true),
                Err(exceeded) => exceeded,
            };
            // Finish a bounded eviction pass before rejecting admission.
            // Waiting for a reclaimer does not depend on readers releasing quota.
            {
                let _reclaim = self.reclaim.lock().await;
                fifo.reclaim_memory(MemoryReclaim {
                    limiter: self.shared.clone(),
                    target_used: limit - bytes * 2,
                    incoming: Some(ident),
                })
                .await?;
                if let Ok(guard) = acquire() {
                    break (guard, true);
                }
            }
            if prefetch || deadline.is_some_and(|d| d.check().is_err()) {
                return Err(Error::MemoryLimitExceeded(exceeded));
            }
            match self.shared.acquire(bytes * 2) {
                Ok(guard) => break (guard, false),
                Err(exceeded) if !wait_for_memory => {
                    return Err(Error::MemoryLimitExceeded(exceeded));
                }
                Err(exceeded) => {
                    if batch_finished && READ_MEMORY_FAILURE.get().is_some() {
                        READ_MEMORY_FAILURE.set(Some(Err(exceeded)));
                        // The enclosing request boundary observes the failure
                        // in this poll and drops us, releasing loading state.
                        std::future::pending::<()>().await;
                    }
                }
            }
            // Freeze the batch once: later reads cannot prolong this wait.
            // Even an empty batch gets one retry for short-lived quota holders.
            wait_through.get_or_insert_with(|| self.active_reads.lock().last_id);
            sleep_async(Duration::from_millis(50)).await;
        };
        crate::metrics::ENGINE_IA_MEMORY_STORE_READ_RESERVED_BYTES.add(bytes as i64);
        Ok(SegmentReadReservation {
            bytes,
            memory,
            cached,
            active_read: None,
        })
    }

    /// Track a fully reserved read after acquiring its loading lock. Prefetch
    /// waiting for that lock must not prolong a quota-blocked reader's wait.
    pub fn track_read(&self, reservation: &mut SegmentReadReservation) {
        let mut active = self.active_reads.lock();
        active.last_id += 1;
        let id = active.last_id;
        active.ids.insert(id);
        reservation.active_read = Some(ActiveRead {
            id,
            reads: self.active_reads.clone(),
        });
    }

    pub fn reclaim_shared(&self, bytes: u64) -> MemoryReclaim {
        MemoryReclaim {
            target_used: self.shared.used().saturating_sub(bytes),
            limiter: self.shared.clone(),
            incoming: None,
        }
    }
}

#[derive(Default)]
struct ActiveReads {
    last_id: u64,
    ids: BTreeSet<u64>,
}

struct ActiveRead {
    id: u64,
    reads: Arc<Mutex<ActiveReads>>,
}

impl Drop for ActiveRead {
    fn drop(&mut self) {
        self.reads.lock().ids.remove(&self.id);
    }
}

/// One segment's share of a batch admission. Dropping it refunds unused quota.
pub struct PrefetchReservation {
    pub(super) read: Option<SegmentReadReservation>,
    protection: MemoryLimiterGuard,
    retained: Arc<DashMap<FileSegmentIdent, (Bytes, usize)>>,
}

impl PrefetchReservation {
    pub(super) fn finish(self, ident: FileSegmentIdent, data: &Bytes) -> PrefetchedSegment {
        PrefetchedSegment {
            _segment: RetainedSegment::new(ident, data, self.retained),
            _protection: self.protection,
        }
    }
}

/// Keeps a prefetched segment discoverable through FIFO eviction until the
/// request finishes. Concurrent requests share the same backing bytes.
pub struct PrefetchedSegment {
    _segment: RetainedSegment,
    _protection: MemoryLimiterGuard,
}

struct RetainedSegment {
    ident: FileSegmentIdent,
    data: Bytes,
    retained: Arc<DashMap<FileSegmentIdent, (Bytes, usize)>>,
}

impl RetainedSegment {
    fn new(
        ident: FileSegmentIdent,
        data: &Bytes,
        retained: Arc<DashMap<FileSegmentIdent, (Bytes, usize)>>,
    ) -> Self {
        // Store only the original backing, never the Bytes owning this guard:
        // otherwise the registry would keep its own registration alive.
        let data = {
            let mut entry = retained.entry(ident).or_insert_with(|| (data.clone(), 0));
            entry.1 += 1;
            entry.0.clone()
        };
        Self {
            ident,
            data,
            retained,
        }
    }
}

impl AsRef<[u8]> for RetainedSegment {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

impl Drop for RetainedSegment {
    fn drop(&mut self) {
        self.retained.remove_if_mut(&self.ident, |_, entry| {
            entry.1 -= 1;
            entry.1 == 0
        });
    }
}

/// A fixed usage target avoids treating logical eviction as resource release.
#[derive(Debug)]
pub struct MemoryReclaim {
    limiter: MemoryLimiter,
    target_used: u64,
    /// Pending cache insertion; request/RSS reclamation has no incoming
    /// segment.
    pub incoming: Option<FileSegmentIdent>,
}

impl MemoryReclaim {
    pub fn satisfied(&self) -> bool {
        self.limiter.used() <= self.target_used
    }
}

/// Owned by the DFS task through cancellation and completed, unreceived
/// results.
pub struct SegmentReadReservation {
    bytes: u64,
    memory: MemoryLimiterGuard,
    pub cached: bool,
    // Drop after memory: completion must mean the temporary quota is released.
    active_read: Option<ActiveRead>,
}

impl SegmentReadReservation {
    /// Normalize with source/copy space held, then transfer only the backing
    /// charge to Bytes. No new admission or queue work is needed after IO.
    pub fn into_bytes(mut self, data: Bytes) -> Bytes {
        let gauge = crate::metrics::ENGINE_IA_MEMORY_STORE_BACKING_BYTES
            .with_label_values(&[if self.cached { "cache" } else { "transient" }]);
        let data = Vec::from(data).into_boxed_slice();
        gauge.add(data.len() as i64);
        Bytes::from_owner(SegmentBytesOwner {
            data,
            _backing: self.memory.split(self.bytes),
            gauge,
        })
    }
}

impl Drop for SegmentReadReservation {
    fn drop(&mut self) {
        crate::metrics::ENGINE_IA_MEMORY_STORE_READ_RESERVED_BYTES.sub(self.bytes as i64);
    }
}

struct SegmentBytesOwner {
    data: Box<[u8]>,
    _backing: MemoryLimiterGuard,
    gauge: prometheus::IntGauge,
}

impl AsRef<[u8]> for SegmentBytesOwner {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

impl Drop for SegmentBytesOwner {
    fn drop(&mut self) {
        self.gauge.sub(self.data.len() as i64);
    }
}
