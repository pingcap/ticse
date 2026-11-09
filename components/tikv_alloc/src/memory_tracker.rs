// Copyright 2026 PingCAP, Inc.
// Licensed under Apache-2.0.

use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

/// A coprocessor memory category recorded on the owning request.
#[derive(Clone, Copy, Debug)]
pub enum CopRequestMemoryCategory {
    ScanBatch = 0,
    SimpleAggrState = 1,
    Output = 2,
    RemoteDispatch = 3,
}

impl CopRequestMemoryCategory {
    /// Returns the fixed Prometheus label for this category.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ScanBatch => "scan_batch",
            Self::SimpleAggrState => "simple_aggr_state",
            Self::Output => "output",
            Self::RemoteDispatch => "remote_dispatch",
        }
    }
}

const COP_REQUEST_MEMORY_CATEGORY_COUNT: usize = 4;

/// Current estimated Coprocessor memory held by one keyspace.
#[derive(Debug, Default)]
pub struct CopKeyspaceMemoryTracker {
    current_bytes: AtomicU64,
    active_requests: AtomicU64,
}

impl CopKeyspaceMemoryTracker {
    /// Returns the current tracked bytes for this keyspace.
    pub fn current_bytes(&self) -> u64 {
        self.current_bytes.load(Ordering::Relaxed)
    }

    /// Returns the number of request trackers currently attached to this
    /// keyspace.
    pub fn active_requests(&self) -> u64 {
        self.active_requests.load(Ordering::Relaxed)
    }

    fn add(&self, bytes: u64) {
        self.current_bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_add(bytes)
            })
            .expect("coprocessor keyspace memory byte count overflow");
    }

    fn subtract(&self, bytes: u64) {
        self.current_bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_sub(bytes)
            })
            .expect("coprocessor keyspace memory byte count underflow");
    }
}

/// A flat, thread-safe counter for estimated memory held by live owners.
#[derive(Debug)]
pub struct MemoryTracker {
    current_bytes: AtomicU64,
    cop_request_category: Option<CopRequestMemoryCategory>,
}

impl Default for MemoryTracker {
    fn default() -> Self {
        Self {
            current_bytes: AtomicU64::new(0),
            cop_request_category: None,
        }
    }
}

/// Current and peak estimated memory held by one coprocessor request.
#[derive(Debug, Default)]
pub struct CopRequestMemoryTracker {
    current_bytes: AtomicU64,
    peak_bytes: AtomicU64,
    memory_limit_bytes: AtomicU64,
    keyspace_id: Option<u32>,
    current_bytes_by_category: [AtomicU64; COP_REQUEST_MEMORY_CATEGORY_COUNT],
    peak_bytes_by_category: [AtomicU64; COP_REQUEST_MEMORY_CATEGORY_COUNT],
    keyspace_tracker: Option<Arc<CopKeyspaceMemoryTracker>>,
}

impl CopRequestMemoryTracker {
    /// Creates a request tracker whose charges also update its keyspace total.
    pub fn for_keyspace(keyspace_tracker: Arc<CopKeyspaceMemoryTracker>, keyspace_id: u32) -> Self {
        keyspace_tracker
            .active_requests
            .fetch_add(1, Ordering::Relaxed);
        Self {
            current_bytes: AtomicU64::new(0),
            peak_bytes: AtomicU64::new(0),
            memory_limit_bytes: AtomicU64::new(0),
            keyspace_id: Some(keyspace_id),
            current_bytes_by_category: std::array::from_fn(|_| AtomicU64::new(0)),
            peak_bytes_by_category: std::array::from_fn(|_| AtomicU64::new(0)),
            keyspace_tracker: Some(keyspace_tracker),
        }
    }

    /// Returns the estimated bytes currently held by this request.
    pub fn current_bytes(&self) -> u64 {
        self.current_bytes.load(Ordering::Relaxed)
    }

    /// Returns the peak estimated bytes held by this request.
    pub fn peak_bytes(&self) -> u64 {
        self.peak_bytes.load(Ordering::Relaxed)
    }

    /// Sets the request's configured memory limit for request-memory metrics.
    pub fn set_memory_limit_bytes(&self, bytes: u64) {
        self.memory_limit_bytes.store(bytes, Ordering::Relaxed);
    }

    /// Returns the request's configured memory limit for request-memory
    /// metrics.
    pub fn memory_limit_bytes(&self) -> u64 {
        self.memory_limit_bytes.load(Ordering::Relaxed)
    }

    /// Returns the owning keyspace ID, if this tracker was created for one.
    pub fn keyspace_id(&self) -> Option<u32> {
        self.keyspace_id
    }

    /// Returns the current estimated bytes held by this request category.
    pub fn current_bytes_by_category(&self, category: CopRequestMemoryCategory) -> u64 {
        self.current_bytes_by_category[category as usize].load(Ordering::Relaxed)
    }

    /// Returns the peak estimated bytes held by this request category.
    pub fn peak_bytes_by_category(&self, category: CopRequestMemoryCategory) -> u64 {
        self.peak_bytes_by_category[category as usize].load(Ordering::Relaxed)
    }

    fn add(&self, bytes: u64, category: Option<CopRequestMemoryCategory>) {
        let current = self
            .current_bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_add(bytes)
            })
            .expect("coprocessor request memory byte count overflow")
            + bytes;
        if let Some(keyspace_tracker) = &self.keyspace_tracker {
            keyspace_tracker.add(bytes);
        }
        self.peak_bytes.fetch_max(current, Ordering::Relaxed);
        if let Some(category) = category {
            let category_current = self.current_bytes_by_category[category as usize]
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                    current.checked_add(bytes)
                })
                .expect("coprocessor request category memory byte count overflow")
                + bytes;
            self.peak_bytes_by_category[category as usize]
                .fetch_max(category_current, Ordering::Relaxed);
        }
    }

    fn subtract(&self, bytes: u64, category: Option<CopRequestMemoryCategory>) {
        self.current_bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_sub(bytes)
            })
            .expect("coprocessor request memory byte count underflow");
        if let Some(keyspace_tracker) = &self.keyspace_tracker {
            keyspace_tracker.subtract(bytes);
        }
        if let Some(category) = category {
            self.current_bytes_by_category[category as usize]
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                    current.checked_sub(bytes)
                })
                .expect("coprocessor request category memory byte count underflow");
        }
    }
}

impl Drop for CopRequestMemoryTracker {
    fn drop(&mut self) {
        if let Some(keyspace_tracker) = &self.keyspace_tracker {
            keyspace_tracker
                .active_requests
                .fetch_sub(1, Ordering::Relaxed);
        }
    }
}

impl MemoryTracker {
    /// Returns the number of bytes currently charged to this tracker.
    pub fn current_bytes(&self) -> u64 {
        self.current_bytes.load(Ordering::Relaxed)
    }

    /// Charges `bytes` to this tracker until the returned guard is dropped.
    pub fn charge(self: &Arc<Self>, bytes: u64) -> MemoryCharge {
        self.add(bytes);
        MemoryCharge {
            tracker: Arc::clone(self),
            request_tracker: None,
            request_category: None,
            bytes,
        }
    }

    /// Charges this global tracker and the owning coprocessor request.
    pub fn charge_for_request(
        self: &Arc<Self>,
        bytes: u64,
        request_tracker: &Arc<CopRequestMemoryTracker>,
    ) -> MemoryCharge {
        self.add(bytes);
        request_tracker.add(bytes, self.cop_request_category);
        MemoryCharge {
            tracker: Arc::clone(self),
            request_tracker: Some(Arc::clone(request_tracker)),
            request_category: self.cop_request_category,
            bytes,
        }
    }

    /// Creates a tracker that attributes request charges to `category`.
    pub fn for_cop_request_category(category: CopRequestMemoryCategory) -> Self {
        Self {
            current_bytes: AtomicU64::new(0),
            cop_request_category: Some(category),
        }
    }

    fn add(&self, bytes: u64) {
        self.current_bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_add(bytes)
            })
            .expect("memory tracker byte count overflow");
    }

    fn subtract(&self, bytes: u64) {
        self.current_bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_sub(bytes)
            })
            .expect("memory tracker byte count underflow");
    }
}

/// An RAII charge that follows the owner of the tracked allocation.
#[derive(Debug)]
pub struct MemoryCharge {
    tracker: Arc<MemoryTracker>,
    request_tracker: Option<Arc<CopRequestMemoryTracker>>,
    request_category: Option<CopRequestMemoryCategory>,
    bytes: u64,
}

impl MemoryCharge {
    /// Changes this owner's charge to its new absolute estimated size.
    pub fn resize(&mut self, bytes: u64) {
        if bytes > self.bytes {
            self.tracker.add(bytes - self.bytes);
            if let Some(request_tracker) = &self.request_tracker {
                request_tracker.add(bytes - self.bytes, self.request_category);
            }
        } else if bytes < self.bytes {
            self.tracker.subtract(self.bytes - bytes);
            if let Some(request_tracker) = &self.request_tracker {
                request_tracker.subtract(self.bytes - bytes, self.request_category);
            }
        }
        self.bytes = bytes;
    }

    /// Returns the number of bytes currently held by this charge.
    pub fn bytes(&self) -> u64 {
        self.bytes
    }
}

impl Drop for MemoryCharge {
    fn drop(&mut self) {
        self.tracker.subtract(self.bytes);
        if let Some(request_tracker) = &self.request_tracker {
            request_tracker.subtract(self.bytes, self.request_category);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::{
        CopKeyspaceMemoryTracker, CopRequestMemoryCategory, CopRequestMemoryTracker, MemoryTracker,
    };

    #[test]
    fn remote_dispatch_charge_updates_request_and_keyspace_until_drop() {
        let keyspace_tracker = Arc::new(CopKeyspaceMemoryTracker::default());
        let request_tracker = Arc::new(CopRequestMemoryTracker::for_keyspace(
            Arc::clone(&keyspace_tracker),
            7,
        ));
        let global_tracker = Arc::new(MemoryTracker::for_cop_request_category(
            CopRequestMemoryCategory::RemoteDispatch,
        ));

        let mut charge = global_tracker.charge_for_request(32, &request_tracker);
        assert_eq!(global_tracker.current_bytes(), 32);
        assert_eq!(request_tracker.current_bytes(), 32);
        assert_eq!(
            request_tracker.current_bytes_by_category(CopRequestMemoryCategory::RemoteDispatch),
            32
        );
        assert_eq!(keyspace_tracker.current_bytes(), 32);

        charge.resize(48);
        assert_eq!(global_tracker.current_bytes(), 48);
        assert_eq!(request_tracker.current_bytes(), 48);
        assert_eq!(keyspace_tracker.current_bytes(), 48);

        drop(charge);
        assert_eq!(global_tracker.current_bytes(), 0);
        assert_eq!(request_tracker.current_bytes(), 0);
        assert_eq!(keyspace_tracker.current_bytes(), 0);
    }
}
