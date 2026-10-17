// Copyright 2026 PingCAP, Inc.

use std::{cell::Cell, future::Future, sync::Arc, task::Poll, time::Duration};

use bytes::Bytes;
use dashmap::DashMap;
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
    prefetched: Arc<DashMap<FileSegmentIdent, (Bytes, usize)>>,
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
            prefetched: Default::default(),
            shared,
            reclaim: tokio::sync::Mutex::new(()),
        }
    }

    /// Also bounds FIFO metadata when configured queue targets are
    /// overcommitted.
    pub fn retention_limit(&self) -> u64 {
        self.retention_limit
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
                        }),
                        protection: protection.split(bytes),
                        prefetched: self.prefetched.clone(),
                    }
                })
                .collect(),
        ))
    }

    pub fn prefetched(&self, ident: FileSegmentIdent) -> Option<Bytes> {
        self.prefetched.get(&ident).map(|entry| entry.0.clone())
    }

    /// Reclaim before GET; prefetch skips if admission is unavailable. Scoped
    /// execution retries once after 50 ms before aborting; other demand readers
    /// may wait without IO permits until their caller cancels.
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
        let mut waited_for_memory = false;
        let (memory, cached) = loop {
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
                    if waited_for_memory && READ_MEMORY_FAILURE.get().is_some() {
                        READ_MEMORY_FAILURE.set(Some(Err(exceeded)));
                        // The enclosing request boundary observes the failure
                        // in this poll and drops us, releasing loading state.
                        std::future::pending::<()>().await;
                    }
                }
            }
            // Allow short-lived quota holders to finish before scoped execution
            // aborts. Other demand readers keep retrying until cancellation.
            sleep_async(Duration::from_millis(50)).await;
            waited_for_memory = true;
        };
        crate::metrics::ENGINE_IA_MEMORY_STORE_READ_RESERVED_BYTES.add(bytes as i64);
        Ok(SegmentReadReservation {
            bytes,
            memory,
            cached,
        })
    }

    pub fn reclaim_shared(&self, bytes: u64) -> MemoryReclaim {
        MemoryReclaim {
            target_used: self.shared.used().saturating_sub(bytes),
            limiter: self.shared.clone(),
            incoming: None,
        }
    }
}

/// One segment's share of a batch admission. Dropping it refunds unused quota.
pub struct PrefetchReservation {
    pub(super) read: Option<SegmentReadReservation>,
    protection: MemoryLimiterGuard,
    prefetched: Arc<DashMap<FileSegmentIdent, (Bytes, usize)>>,
}

impl PrefetchReservation {
    pub(super) fn finish(self, ident: FileSegmentIdent, data: &Bytes) -> PrefetchedSegment {
        self.prefetched
            .entry(ident)
            .and_modify(|entry| entry.1 += 1)
            .or_insert_with(|| (data.clone(), 1));
        PrefetchedSegment {
            ident,
            prefetched: self.prefetched,
            _protection: self.protection,
        }
    }
}

/// Keeps a prefetched segment discoverable through FIFO eviction until the
/// request finishes. Concurrent requests share the same backing bytes.
pub struct PrefetchedSegment {
    ident: FileSegmentIdent,
    prefetched: Arc<DashMap<FileSegmentIdent, (Bytes, usize)>>,
    _protection: MemoryLimiterGuard,
}

impl Drop for PrefetchedSegment {
    fn drop(&mut self) {
        self.prefetched.remove_if_mut(&self.ident, |_, entry| {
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
