// Copyright 2026 PingCAP, Inc.
// Licensed under Apache-2.0.

use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

/// A flat, thread-safe counter for estimated memory held by live owners.
#[derive(Debug, Default)]
pub struct MemoryTracker {
    current_bytes: AtomicU64,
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
            bytes,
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
    bytes: u64,
}

impl MemoryCharge {
    /// Changes this owner's charge to its new absolute estimated size.
    pub fn resize(&mut self, bytes: u64) {
        if bytes > self.bytes {
            self.tracker.add(bytes - self.bytes);
        } else if bytes < self.bytes {
            self.tracker.subtract(self.bytes - bytes);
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
    }
}
