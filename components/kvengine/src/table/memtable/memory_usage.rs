// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2026 PingCAP, Inc.

use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

/// Allocation-lifetime memtable observations for one engine instance.
///
/// Arena backends charge allocated block capacity, and Crossbeam backends
/// charge their existing retained-object estimates. Sharing a memtable across
/// snapshots or split children does not duplicate its charge. This is not RSS,
/// an allocation quota, or an estimate of writes that have not reached apply.
#[derive(Clone, Debug, Default)]
pub(crate) struct MemTableMemoryUsage(Arc<MemoryUsage>);

#[derive(Debug, Default)]
struct MemoryUsage {
    bytes: AtomicU64,
    reclaimed: AtomicU64,
}

impl MemTableMemoryUsage {
    pub(super) fn add(&self, bytes: u64) {
        self.0.bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    pub(super) fn remove(&self, bytes: u64) {
        self.0.bytes.fetch_sub(bytes, Ordering::Relaxed);
        self.0.reclaimed.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Allocation-lifetime releases, including old generations. This is a
    /// progress counter, not a reservation or a write-path memory ledger.
    pub(crate) fn reclaimed_bytes(&self) -> u64 {
        self.0.reclaimed.load(Ordering::Relaxed)
    }

    pub(crate) fn bytes(&self) -> u64 {
        self.0.bytes.load(Ordering::Relaxed)
    }
}
