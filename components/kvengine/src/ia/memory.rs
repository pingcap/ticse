// Copyright 2026 PingCAP, Inc.

use std::time::Duration;

use bytes::Bytes;
use tikv_util::{
    deadline::Deadline,
    memory::{MemoryLimiter, MemoryLimiterGuard},
    retry::sleep_async,
};

use crate::{
    ia::{queue::S3FifoHandle, types::FileSegmentIdent},
    table::{Error, Result},
};

/// One counter covers requests, downloads and backing through reader release.
/// Retention uses a lower admission waterline, not a separate quota or pool.
pub struct SegmentMemoryBudget {
    shared: MemoryLimiter,
    retention_limit: u64,
    reclaim: tokio::sync::Mutex<()>,
}

impl SegmentMemoryBudget {
    pub fn new(shared: MemoryLimiter, segment_size: u64) -> Result<Self> {
        let minimum = segment_size.saturating_mul(2);
        if shared.capacity() < minimum {
            return Err(Error::IaMgr(
                "memory budget cannot hold one segment and its normalization buffer".into(),
            ));
        }
        // Base demand headroom on one configured segment. Idle IO slots do
        // not withhold capacity; active downloads reserve both buffers against
        // the shared counter before GET.
        let headroom = minimum.min(shared.capacity() / 2);
        Ok(Self {
            retention_limit: shared.capacity() - headroom,
            shared,
            reclaim: tokio::sync::Mutex::new(()),
        })
    }

    /// Also bounds FIFO metadata when configured queue targets are
    /// overcommitted.
    pub fn retention_limit(&self) -> u64 {
        self.retention_limit
    }

    pub fn check_read_size(&self, bytes: u64) -> Result<()> {
        if bytes > self.shared.capacity() / 2 {
            return Err(Error::SegmentMemoryCapacityExceeded {
                required: bytes.saturating_mul(2),
                capacity: self.shared.capacity(),
            });
        }
        Ok(())
    }

    /// Reclaim before GET; prefetch skips if admission is unavailable. When
    /// enabled, demand waits without holding IO permits until its caller
    /// cancels.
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
        self.check_read_size(bytes)?;
        // Only this read's source buffer is excluded from the retention
        // waterline. Every previously admitted cache backing (including pending
        // downloads and pinned readers) is still counted, so caching cannot
        // consume demand headroom even when downloads finish out of order.
        let limit = self
            .shared
            .capacity()
            .min(self.retention_limit.saturating_add(bytes));
        let acquire = || self.shared.acquire_with_limit(bytes * 2, limit);
        let (memory, cached) = loop {
            let exceeded = match acquire() {
                Ok(guard) => break (guard, true),
                Err(exceeded) => exceeded,
            };
            // Serialize bounded eviction passes, including demand retries.
            // A cancelled waiter holds no budget or eviction ownership.
            if let Ok(_reclaim) = self.reclaim.try_lock() {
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
                Err(_) => {}
            }
            // Request guards and pinned readers share this counter. Recheck
            // after either can release it, even if no cache entry was evictable.
            sleep_async(Duration::from_millis(50)).await;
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
