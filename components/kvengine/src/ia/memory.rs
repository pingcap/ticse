// Copyright 2026 PingCAP, Inc.

use bytes::Bytes;
use tikv_util::memory::{MemoryLimiter, MemoryLimiterGuard};

use crate::{
    ia::{queue::S3FifoHandle, types::FileSegmentIdent},
    table::{Error, Result},
};

/// One counter covers requests, downloads and backing through reader release.
/// Retention uses a lower admission waterline, not a separate quota or pool.
pub struct SegmentMemoryBudget {
    shared: MemoryLimiter,
    retention_limit: u64,
    prefetch_reclaim: tokio::sync::Mutex<()>,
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
            prefetch_reclaim: tokio::sync::Mutex::new(()),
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

    /// Reclaim once before GET. Only one prefetch may reclaim at a time;
    /// others skip under pressure. Demand can also bypass cache retention.
    pub async fn reserve_read(
        &self,
        ident: FileSegmentIdent,
        prefetch: bool,
        fifo: &S3FifoHandle,
    ) -> Result<SegmentReadReservation> {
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
        let (memory, cached) = match acquire() {
            Ok(guard) => (guard, true),
            Err(exceeded) => {
                // Avoid a fanout of speculative eviction passes. The guard is
                // released on cancellation too; demand never waits for it.
                let _prefetch_reclaim = if prefetch {
                    Some(
                        self.prefetch_reclaim
                            .try_lock()
                            .map_err(|_| Error::MemoryLimitExceeded(exceeded))?,
                    )
                } else {
                    None
                };
                fifo.reclaim_memory(MemoryReclaim {
                    limiter: self.shared.clone(),
                    target_used: limit - bytes * 2,
                    incoming: Some(ident),
                })
                .await?;
                match acquire() {
                    Ok(guard) => (guard, true),
                    Err(_) if !prefetch => (
                        self.shared
                            .acquire(bytes * 2)
                            .map_err(Error::MemoryLimitExceeded)?,
                        false,
                    ),
                    Err(exceeded) => return Err(Error::MemoryLimitExceeded(exceeded)),
                }
            }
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
