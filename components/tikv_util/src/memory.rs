// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    fmt, mem,
    sync::{
        Arc,
        atomic::{AtomicIsize, AtomicU64, AtomicUsize, Ordering},
    },
};

use collections::HashMap;
use kvproto::{
    coprocessor as coppb,
    encryptionpb::EncryptionMeta,
    kvrpcpb::{self, LockInfo},
    metapb::{Peer, Region, RegionEpoch},
    raft_cmdpb::{self, RaftCmdRequest, ReadIndexRequest},
};

// The maxinum memory size in byte for a single `alloc` or `alloc_force`.
// We set this hard limit to avoid the `in_use` counter overflow that may
// lead to undefined behavior.
// When passes a higher value, the result will depend on the called function:
// - alloc. Return an error.
// - alloc_force. Ignore this call and do nothing.
// - free. Ignore this call and do nothing.
const MAX_MEMORY_ALLOC_SIZE: usize = 1 << 48;

/// Transmute vec from one type to the other type.
///
/// # Safety
///
/// The two types should be with same memory layout.
#[inline]
pub unsafe fn vec_transmute<F, T>(from: Vec<F>) -> Vec<T> {
    debug_assert!(mem::size_of::<F>() == mem::size_of::<T>());
    debug_assert!(mem::align_of::<F>() == mem::align_of::<T>());
    let (ptr, len, cap) = from.into_raw_parts();
    Vec::from_raw_parts(ptr as _, len, cap)
}

pub trait HeapSize {
    /// Return the approximate number of bytes it owns in heap.
    ///
    /// N.B. the implementation should be performant, as it is often called on
    /// performance critical path.
    fn approximate_heap_size(&self) -> usize {
        0
    }

    fn approximate_mem_size(&self) -> usize
    where
        Self: Sized,
    {
        mem::size_of::<Self>() + self.approximate_heap_size()
    }
}

macro_rules! impl_zero_heap_size{
    ( $($typ: ty,)+ ) => {
        $(
            impl HeapSize for $typ {
                fn approximate_heap_size(&self) -> usize { 0 }
            }
        )+
    }
}

impl_zero_heap_size! {
    bool, u8, u64,
}

// Do not impl HeapSize for [T], because type coercions make it error-prone.
// E.g., Vec[u8] may be casted to &[u8] which does not own any byte in heap.
impl<T: HeapSize> HeapSize for Vec<T> {
    fn approximate_heap_size(&self) -> usize {
        let cap_bytes = self.capacity() * std::mem::size_of::<T>();
        if self.is_empty() {
            cap_bytes
        } else {
            // Prefer an approximation of its actually heap size, because we
            // want the time complexity to be O(1).
            self.len() * self[0].approximate_heap_size() + cap_bytes
        }
    }
}

impl<A: HeapSize, B: HeapSize> HeapSize for (A, B) {
    fn approximate_heap_size(&self) -> usize {
        self.0.approximate_heap_size() + self.1.approximate_heap_size()
    }
}

impl<T: HeapSize> HeapSize for Option<T> {
    fn approximate_heap_size(&self) -> usize {
        match self {
            Some(t) => t.approximate_heap_size(),
            None => 0,
        }
    }
}

impl<K: HeapSize, V: HeapSize> HeapSize for HashMap<K, V> {
    fn approximate_heap_size(&self) -> usize {
        let cap_bytes = self.capacity() * (mem::size_of::<K>() + mem::size_of::<V>());
        if self.is_empty() {
            cap_bytes
        } else {
            let kv = self.iter().next().unwrap();
            // Prefer an approximation of its actually heap size, because we
            // want the time complexity to be O(1).
            cap_bytes + self.len() * (kv.0.approximate_heap_size() + kv.1.approximate_heap_size())
        }
    }
}

impl HeapSize for Region {
    fn approximate_heap_size(&self) -> usize {
        let mut size = self.start_key.capacity() + self.end_key.capacity();
        size += mem::size_of::<RegionEpoch>();
        size += self.peers.capacity() * mem::size_of::<Peer>();
        // There is still a `bytes` in `EncryptionMeta`. Ignore it because it could be
        // shared.
        size += mem::size_of::<EncryptionMeta>();
        size
    }
}

impl HeapSize for ReadIndexRequest {
    fn approximate_heap_size(&self) -> usize {
        self.key_ranges
            .iter()
            .map(|r| r.start_key.capacity() + r.end_key.capacity())
            .sum()
    }
}

impl HeapSize for LockInfo {
    fn approximate_heap_size(&self) -> usize {
        self.primary_lock.capacity()
            + self.key.capacity()
            + self.secondaries.iter().map(|k| k.len()).sum::<usize>()
    }
}

impl HeapSize for RaftCmdRequest {
    fn approximate_heap_size(&self) -> usize {
        mem::size_of::<raft_cmdpb::RaftRequestHeader>()
            + self.requests.capacity() * mem::size_of::<raft_cmdpb::Request>()
            + mem::size_of_val(&self.admin_request)
            + mem::size_of_val(&self.status_request)
    }
}

impl HeapSize for coppb::KeyRange {
    fn approximate_heap_size(&self) -> usize {
        self.start.capacity() + self.end.capacity()
    }
}

impl HeapSize for kvrpcpb::Context {
    fn approximate_heap_size(&self) -> usize {
        self.resolved_locks.capacity() * mem::size_of::<u64>()
            + self.committed_locks.capacity() * mem::size_of::<u64>()
            + self.resource_group_tag.capacity()
            + self.request_source.len()
            + self
                .get_resource_control_context()
                .resource_group_name
                .len()
            + self.get_source_stmt().session_alias.len()
    }
}

/// A scoped test ceiling shared across all clones of one limiter.
#[cfg(all(feature = "testexport", feature = "failpoints"))]
pub struct AdmissionWindow {
    attempts: AtomicU64,
    rejections: AtomicU64,
    excess: AtomicU64,
    name: String,
    start: std::time::Instant,
    end: std::time::Instant,
    bytes: u64,
}

#[cfg(all(feature = "testexport", feature = "failpoints"))]
impl AdmissionWindow {
    /// Arm one instance until expiry or removal of the returned scope.
    pub fn arm(
        limiter: &MemoryLimiter,
        start: std::time::Instant,
        end: std::time::Instant,
        bytes: u64,
    ) -> Arc<Self> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let name = format!(
            "worker_memory_admission_limit/{}",
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        fail::cfg(&name, "return").unwrap();
        let window = Arc::new(Self {
            attempts: AtomicU64::new(0),
            rejections: AtomicU64::new(0),
            excess: AtomicU64::new(0),
            name,
            start,
            end,
            bytes,
        });
        *limiter.window.write().unwrap() = Arc::downgrade(&window);
        window
    }

    /// Attempts, injection-caused failures and excess bytes in this window.
    pub fn counts(&self) -> (u64, u64, u64) {
        (
            self.attempts.load(Ordering::Relaxed),
            self.rejections.load(Ordering::Relaxed),
            self.excess.load(Ordering::Relaxed),
        )
    }

    fn limit(&self, now: std::time::Instant) -> Option<u64> {
        if self.start <= now && now < self.end {
            fail::eval(&self.name, |_| self.bytes)
        } else {
            None
        }
    }
}

#[cfg(all(feature = "testexport", feature = "failpoints"))]
impl Drop for AdmissionWindow {
    fn drop(&mut self) {
        fail::remove(&self.name);
    }
}

#[derive(Clone)]
pub struct MemoryLimiter {
    #[cfg(all(feature = "testexport", feature = "failpoints"))]
    window: Arc<std::sync::RwLock<std::sync::Weak<AdmissionWindow>>>,
    cap: u64,
    used: Arc<AtomicU64>,
    metric: Option<prometheus::IntGauge>,
}

impl fmt::Debug for MemoryLimiter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryLimiter")
            .field("cap", &self.cap)
            .field("used", &self.used())
            .finish()
    }
}

impl MemoryLimiter {
    pub fn new(cap: u64, metric: Option<prometheus::IntGauge>) -> Self {
        Self {
            cap,
            #[cfg(all(feature = "testexport", feature = "failpoints"))]
            window: Default::default(),
            used: Default::default(),
            metric,
        }
    }

    pub fn acquire(&self, request: u64) -> Result<MemoryLimiterGuard, u64 /* exceeded size */> {
        self.acquire_with_limit(request, self.cap)
    }

    /// Charge output from already-admitted work without rejecting completion.
    /// Usage can exceed capacity; subsequent `acquire` attempts include this
    /// charge, even for zero-byte requests that only check admission.
    pub fn charge(&self, bytes: u64) -> MemoryLimiterGuard {
        if bytes > 0 {
            let after = self.used.fetch_add(bytes, Ordering::AcqRel) + bytes;
            self.set_metric(after);
        }
        MemoryLimiterGuard {
            limiter: self.clone(),
            request: bytes,
        }
    }

    /// Charge the same usage counter under a lower admission limit, leaving
    /// headroom for higher-priority callers. The hard capacity still applies.
    pub fn acquire_with_limit(&self, request: u64, limit: u64) -> Result<MemoryLimiterGuard, u64> {
        let limit = limit.min(self.cap);
        #[cfg(all(feature = "testexport", feature = "failpoints"))]
        if let Some(window) = self.window.read().unwrap().upgrade() {
            if let Some(bytes) = window.limit(std::time::Instant::now()) {
                window.attempts.fetch_add(1, Ordering::Relaxed);
                let result = self.try_acquire(request, limit.min(bytes));
                if let Err(excess) = result {
                    // Attribute only failures whose sampled usage fits the original budget.
                    if bytes < limit
                        && (if request > bytes {
                            self.used()
                                .checked_add(request)
                                .is_some_and(|total| total <= limit)
                        } else {
                            excess <= limit - bytes
                        })
                    {
                        window.rejections.fetch_add(1, Ordering::Relaxed);
                        window.excess.fetch_add(excess, Ordering::Relaxed);
                    }
                }
                return result;
            }
        }
        self.try_acquire(request, limit)
    }

    fn try_acquire(&self, request: u64, limit: u64) -> Result<MemoryLimiterGuard, u64> {
        if request > limit {
            return Err(request - limit);
        }

        // Failed admission must not temporarily inflate usage: even a
        // zero-byte admission checks completed output charged above capacity.
        let before = self
            .used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                let after = used.checked_add(request)?;
                (after <= limit).then_some(after)
            })
            .map_err(|used| used.saturating_add(request).saturating_sub(limit))?;
        if request > 0 {
            self.set_metric(before + request);
        }
        Ok(MemoryLimiterGuard {
            limiter: self.clone(),
            request,
        })
    }

    fn release(&self, request: u64) {
        if request > 0 {
            let after = self
                .used
                .fetch_sub(request, Ordering::AcqRel)
                .saturating_sub(request);
            self.set_metric(after);
        }
    }

    fn set_metric(&self, current: u64) {
        if let Some(ref metric) = self.metric {
            metric.set(current as i64);
        }
    }

    pub fn used(&self) -> u64 {
        self.used.load(Ordering::Relaxed)
    }

    pub fn capacity(&self) -> u64 {
        self.cap
    }

    #[cfg(feature = "testexport")]
    pub fn set_cap(&mut self, cap: u64) {
        self.cap = cap;
    }
}

pub struct MemoryLimiterGuard {
    limiter: MemoryLimiter,
    request: u64,
}

impl MemoryLimiterGuard {
    /// Grow to a high-water byte charge without releasing existing admission.
    /// Failure preserves the original charge. Already-covered operations do not
    /// touch the shared counter, even if other work has charged above capacity.
    fn try_grow_to(&mut self, total: u64) -> Result<(), u64> {
        if total <= self.request {
            return Ok(());
        }
        let additional = self.limiter.acquire(total - self.request)?;
        self.merge(additional);
        Ok(())
    }

    /// Resize to exactly `total` bytes without releasing existing admission
    /// needed by the target. Failed growth preserves the original charge;
    /// shrinking and unchanged targets succeed even above capacity.
    /// Payload owners must drop before reducing their charge.
    pub fn try_resize_to(&mut self, total: u64) -> Result<(), u64> {
        if total > self.request {
            self.try_grow_to(total)?;
        } else if total < self.request {
            self.limiter.release(self.request - total);
            self.request = total;
        }
        Ok(())
    }

    /// Take ownership of another guard's charge without releasing or
    /// reacquiring quota. Both guards must share the same usage counter.
    fn merge(&mut self, mut other: Self) {
        assert!(Arc::ptr_eq(&self.limiter.used, &other.limiter.used));
        self.request += other.request;
        other.request = 0;
    }

    /// Transfer part of this reservation without releasing or reacquiring
    /// quota.
    pub fn split(&mut self, bytes: u64) -> Self {
        assert!(bytes <= self.request);
        self.request -= bytes;
        Self {
            limiter: self.limiter.clone(),
            request: bytes,
        }
    }
}

impl Drop for MemoryLimiterGuard {
    fn drop(&mut self) {
        self.limiter.release(self.request);
    }
}

#[derive(Debug)]
pub struct MemoryQuotaExceeded;

impl std::error::Error for MemoryQuotaExceeded {}

impl_display_as_debug!(MemoryQuotaExceeded);

#[derive(Debug)]
pub struct MemoryQuota {
    // We suppose the memory quota should not exceed the upper bound of `isize`.
    // As we don't support 32bit(or lower) arch, this won't be a problem.
    in_use: AtomicIsize,
    capacity: AtomicUsize,
}

#[derive(Debug)]
/// OwnedAllocated should not be cloned, the counted memory is freed when its
/// owner is dropped.
pub struct OwnedAllocated {
    allocated: usize,
    from: Arc<MemoryQuota>,
}

impl OwnedAllocated {
    pub fn new(target: Arc<MemoryQuota>) -> Self {
        Self {
            allocated: 0,
            from: target,
        }
    }

    pub fn alloc(&mut self, bytes: usize) -> Result<(), MemoryQuotaExceeded> {
        self.from.alloc(bytes)?;
        self.allocated += bytes;
        Ok(())
    }

    pub fn source(&self) -> &MemoryQuota {
        &self.from
    }

    /// Releases a portion of the quota held by this guard immediately and
    /// keeps the remaining bytes owned until a later explicit release or
    /// `Drop`.
    pub fn free(&mut self, bytes: usize) {
        debug_assert!(
            bytes <= self.allocated,
            "cannot free more quota than currently held"
        );
        self.from.free(bytes);
        self.allocated -= bytes;
    }
}

impl Drop for OwnedAllocated {
    fn drop(&mut self) {
        self.from.free(self.allocated)
    }
}

impl MemoryQuota {
    pub fn new(capacity: usize) -> MemoryQuota {
        let capacity = Self::adjust_capacity(capacity);
        MemoryQuota {
            in_use: AtomicIsize::new(0),
            capacity: AtomicUsize::new(capacity),
        }
    }

    #[inline]
    fn adjust_capacity(capacity: usize) -> usize {
        // Value bigger than isize::MAX just means unlimited,
        // so replace it with isize::MAX to avoid overflow.
        std::cmp::min(capacity, isize::MAX as usize)
    }

    #[inline]
    pub fn in_use(&self) -> usize {
        let value = self.in_use.load(Ordering::Relaxed);
        // Saturating at the numeric bounds instead of overflowing.
        // we handle negative overflow here to make `free` implementation simpler.
        std::cmp::max(value, 0) as usize
    }

    /// Returns a floating number between [0, 1] presents the current memory
    /// status.
    pub fn used_ratio(&self) -> f64 {
        self.in_use() as f64 / self.capacity() as f64
    }

    pub fn capacity(&self) -> usize {
        self.capacity.load(Ordering::Relaxed)
    }

    pub fn set_capacity(&self, capacity: usize) {
        let capacity = Self::adjust_capacity(capacity);
        self.capacity.store(capacity, Ordering::Relaxed);
    }

    pub fn alloc_force(&self, bytes: usize) {
        if bytes > MAX_MEMORY_ALLOC_SIZE {
            warn!("bytes size exceeds the max memory alloc size, force alloc is ignored"; "bytes" => bytes);
            return;
        }
        self.in_use.fetch_add(bytes as isize, Ordering::Relaxed);
    }

    pub fn alloc(&self, bytes: usize) -> Result<(), MemoryQuotaExceeded> {
        let capacity = self.capacity.load(Ordering::Relaxed) as isize;
        let in_use_bytes = self.in_use.load(Ordering::Relaxed);
        if bytes > capacity.saturating_sub(in_use_bytes) as usize || bytes > MAX_MEMORY_ALLOC_SIZE {
            return Err(MemoryQuotaExceeded);
        }
        let bytes = bytes as isize;
        let new_in_use_bytes = self.in_use.fetch_add(bytes, Ordering::Relaxed);
        if bytes > capacity - new_in_use_bytes {
            self.in_use.fetch_sub(bytes, Ordering::Relaxed);
            return Err(MemoryQuotaExceeded);
        }
        Ok(())
    }

    pub fn free(&self, bytes: usize) {
        // bytes higher than `MAX_MEMORY_ALLOC_SIZE` means the memory is acquired with
        // `alloc_force`, so also ignore the `free` call.
        if bytes > MAX_MEMORY_ALLOC_SIZE {
            warn!("bytes size exceeds the max memory alloc size, free is ignored"; "bytes" => bytes);
            return;
        }
        let bytes = bytes as isize;
        let new_in_use_bytes = self.in_use.fetch_sub(bytes, Ordering::Relaxed) - bytes;
        if new_in_use_bytes < 0 {
            // handle overflow. This is just a conservative operation trying to minimize the
            // impact in extreme scenario.
            self.in_use
                .fetch_add(std::cmp::min(-new_in_use_bytes, bytes), Ordering::Relaxed);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_memory_limiter() {
        let cap = 1024;
        let metric = prometheus::IntGauge::new("test_memory_limiter", "test memory usage").unwrap();
        let limiter = MemoryLimiter::new(cap, Some(metric.clone()));
        assert_eq!(limiter.used(), 0);
        assert_eq!(limiter.cap, cap);

        let mut guard = limiter.acquire(512).unwrap();
        assert_eq!(limiter.used(), 512);
        // Lower-priority admission uses the same counter and leaves headroom.
        assert!(matches!(limiter.acquire_with_limit(257, 768), Err(1)));
        assert_eq!(limiter.used(), 512);
        let retained = limiter.acquire_with_limit(256, 768).unwrap();
        assert!(matches!(limiter.acquire_with_limit(1, 768), Err(1)));
        let demand = limiter.acquire(256).unwrap();
        assert!(matches!(limiter.acquire_with_limit(1, u64::MAX), Err(1)));
        drop((retained, demand));
        let guard1 = limiter.acquire(512).unwrap();
        assert_eq!(limiter.used(), cap);

        assert!(matches!(limiter.acquire(1), Err(1)));

        let backing = guard.split(256);
        assert_eq!(limiter.used(), cap);
        drop(guard);
        assert_eq!(limiter.used(), 768);
        drop(backing);
        assert_eq!(limiter.used(), 512);
        drop(guard1);
        assert_eq!(limiter.used(), 0);

        // Completed output is charged even above the admission limit.
        let mut completed = limiter.charge(cap + 512);
        drop(limiter.charge(0));
        assert_eq!(limiter.used(), cap + 512);
        assert_eq!(metric.get(), (cap + 512) as i64);
        assert!(matches!(limiter.acquire(1), Err(513)));
        assert!(matches!(limiter.acquire(0), Err(512)));
        let tail = completed.split(512);
        drop(completed);
        assert_eq!(limiter.used(), 512);
        assert_eq!(metric.get(), 512);
        let admitted = limiter.acquire(512).unwrap();
        drop((tail, admitted));
        assert_eq!(limiter.used(), 0);
        assert_eq!(metric.get(), 0);

        {
            let _guard = limiter.acquire(0).unwrap();
            assert_eq!(limiter.used(), 0);
        }
        assert_eq!(limiter.used(), 0);
    }

    #[cfg(all(feature = "testexport", feature = "failpoints"))]
    #[test]
    fn test_independent_admission_windows() {
        use std::time::{Duration, Instant};
        let now = Instant::now();
        let workers = [(); 4].map(|_| MemoryLimiter::new(100, None));
        let mut guard = workers[0].acquire(10).unwrap();
        let windows = std::array::from_fn::<_, 4, _>(|i| {
            AdmissionWindow::arm(
                &workers[i],
                now,
                now + Duration::from_secs(10 + i as u64),
                5,
            )
        });
        for worker in &workers {
            assert!(worker.acquire(6).is_err());
        }
        assert!(guard.try_grow_to(11).is_err());
        assert_eq!(workers[0].used(), 10);
        assert_eq!(windows[0].limit(now + Duration::from_secs(10)), None);
        assert_eq!(windows[1].limit(now + Duration::from_secs(10)), Some(5));
        let replacement = AdmissionWindow::arm(&workers[0], now, now + Duration::from_secs(10), 12);
        drop(windows);
        guard.try_grow_to(11).unwrap();
        assert!(workers[0].acquire(2).is_err());
        drop(replacement);
        drop(workers[0].acquire(2).unwrap());
    }

    #[test]
    fn test_memory_limiter_guard_growth_is_monotonic_and_failure_atomic() {
        let limiter = MemoryLimiter::new(100, None);
        let mut guard = limiter.acquire(20).unwrap();
        guard.try_grow_to(60).unwrap();
        assert_eq!(limiter.used(), 60);
        let other = limiter.acquire(40).unwrap();
        assert_eq!(guard.try_grow_to(61), Err(1));
        assert_eq!(limiter.used(), 100);
        let forced = limiter.charge(1);
        guard.try_grow_to(60).unwrap();
        guard.try_grow_to(0).unwrap();
        assert_eq!(limiter.used(), 101);
        drop((forced, other));
        guard.try_grow_to(100).unwrap();
        assert_eq!(limiter.used(), 100);
        drop(guard);
        assert_eq!(limiter.used(), 0);
    }

    #[test]
    fn test_memory_limiter_guard_merge_transfers_the_existing_charge() {
        let limiter = MemoryLimiter::new(100, None);
        let mut guard = limiter.acquire(20).unwrap();
        let growth = limiter.clone().acquire(80).unwrap();
        guard.merge(growth);
        assert_eq!(limiter.used(), 100);
        guard.try_resize_to(40).unwrap();
        assert_eq!(limiter.used(), 40);
        drop(guard);
        assert_eq!(limiter.used(), 0);
    }

    #[test]
    fn test_memory_limiter_guard_resize_updates_charge_and_preserves_failed_growth() {
        let metric = prometheus::IntGauge::new("test_resize_reserved_bytes", "test").unwrap();
        let limiter = MemoryLimiter::new(100, Some(metric.clone()));
        let mut guard = limiter.acquire(20).unwrap();
        guard.try_resize_to(60).unwrap();
        assert_eq!(guard.request, 60);
        assert_eq!(limiter.used(), 60);
        assert_eq!(metric.get(), 60);

        let other = limiter.acquire(40).unwrap();
        assert_eq!(guard.try_resize_to(61), Err(1));
        assert_eq!(guard.request, 60);
        assert_eq!(limiter.used(), 100);
        assert_eq!(metric.get(), 100);
        drop(other);
        guard.try_resize_to(100).unwrap();
        assert_eq!(limiter.used(), 100);
        assert_eq!(metric.get(), 100);

        guard.try_resize_to(40).unwrap();
        assert_eq!(guard.request, 40);
        assert_eq!(limiter.used(), 40);
        assert_eq!(metric.get(), 40);
        let available = limiter.acquire(60).unwrap();
        drop(available);
        guard.try_resize_to(0).unwrap();
        assert_eq!(guard.request, 0);
        assert_eq!(limiter.used(), 0);
        assert_eq!(metric.get(), 0);

        guard.try_resize_to(20).unwrap();
        drop(guard);
        assert_eq!(limiter.used(), 0);
        assert_eq!(metric.get(), 0);
    }

    #[test]
    fn test_memory_limiter_guard_resize_can_shrink_and_retain_charge_above_capacity() {
        let metric = prometheus::IntGauge::new("test_resize_over_capacity_bytes", "test").unwrap();
        let limiter = MemoryLimiter::new(100, Some(metric.clone()));
        let mut guard = limiter.charge(160);
        guard.try_resize_to(160).unwrap();
        assert_eq!(limiter.used(), 160);
        assert_eq!(metric.get(), 160);
        guard.try_resize_to(120).unwrap();
        assert_eq!(guard.request, 120);
        assert_eq!(limiter.used(), 120);
        assert_eq!(metric.get(), 120);
        assert_eq!(guard.try_resize_to(121), Err(21));
        assert_eq!(guard.request, 120);
        assert_eq!(limiter.used(), 120);
        assert_eq!(metric.get(), 120);
        drop(guard);
        assert_eq!(limiter.used(), 0);
        assert_eq!(metric.get(), 0);
    }

    #[test]
    fn test_memory_limiter_concurrent_growth_never_exceeds_capacity() {
        let limiter = MemoryLimiter::new(100, None);
        let barrier = Arc::new(std::sync::Barrier::new(8));
        let threads: Vec<_> = (0..8)
            .map(|_| {
                let limiter = limiter.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    let mut guard = limiter.acquire(1).unwrap();
                    barrier.wait();
                    let admitted = guard.try_grow_to(30).is_ok();
                    barrier.wait();
                    assert!(limiter.used() <= limiter.capacity());
                    barrier.wait();
                    admitted
                })
            })
            .collect();
        let admitted = threads
            .into_iter()
            .map(|thread| usize::from(thread.join().unwrap()))
            .sum::<usize>();
        assert_eq!(admitted, 3);
        assert_eq!(limiter.used(), 0);
    }

    #[test]
    fn test_memory_quota() {
        let quota = MemoryQuota::new(100);
        quota.alloc(10).unwrap();
        assert_eq!(quota.in_use(), 10);
        quota.alloc(100).unwrap_err();
        assert_eq!(quota.in_use(), 10);
        quota.free(5);
        assert_eq!(quota.in_use(), 5);
        quota.alloc(95).unwrap();
        assert_eq!(quota.in_use(), 100);
        quota.free(95);
        assert_eq!(quota.in_use(), 5);
    }

    #[test]
    fn test_memory_quota_multi_thread() {
        let cap = 1000;
        // use a number not devided by the cap.
        let req = 6;
        let num_threads = 10;
        let quota = MemoryQuota::new(cap);

        // first alloc more than free, the in_use should reach near the capacity but not
        // exceed.
        std::thread::scope(|s| {
            let mut handlers = vec![];
            for _i in 0..num_threads {
                let h = s.spawn(|| {
                    for j in 0..100 {
                        let res = quota.alloc(req);
                        if res.is_err() {
                            let in_use = quota.in_use.load(Ordering::Relaxed) as usize;
                            assert!(
                                cap - num_threads * req < in_use
                                    && in_use < cap + num_threads * req
                            );
                        } else if j % 3 == 0 {
                            // do free randomly.
                            quota.free(req);
                        }
                    }
                });
                handlers.push(h);
            }
            for h in handlers {
                h.join().unwrap();
            }
        });
        assert_eq!(quota.in_use(), cap - cap % req);

        // test free more the alloc, the final result should be 0.
        quota.free(cap / 2);
        std::thread::scope(|s| {
            let mut handlers = vec![];
            for _i in 0..num_threads {
                let h = s.spawn(|| {
                    for j in 0..100 {
                        if quota.alloc(req).is_ok() {
                            quota.free(req);
                        }
                        // do random more free.
                        if j % 2 == 0 {
                            quota.free(req);
                            let in_use = quota.in_use.load(Ordering::Relaxed);
                            assert!(
                                in_use < cap as isize && in_use > -((num_threads * req) as isize)
                            );
                        }
                    }
                });
                handlers.push(h);
            }
            for h in handlers {
                h.join().unwrap();
            }
        });
        let in_use = quota.in_use.load(Ordering::Relaxed);
        assert_eq!(in_use, 0);
    }

    #[test]
    fn test_resize_memory_quota() {
        let quota = MemoryQuota::new(100);
        quota.alloc(10).unwrap();
        assert_eq!(quota.in_use(), 10);
        quota.alloc(100).unwrap_err();
        assert_eq!(quota.in_use(), 10);
        quota.set_capacity(200);
        quota.alloc(100).unwrap();
        assert_eq!(quota.in_use(), 110);
        quota.set_capacity(50);
        quota.alloc(100).unwrap_err();
        assert_eq!(quota.in_use(), 110);
        quota.free(100);
        assert_eq!(quota.in_use(), 10);
        quota.alloc(40).unwrap();
        assert_eq!(quota.in_use(), 50);
    }

    #[test]
    fn test_allocated() {
        let quota = Arc::new(MemoryQuota::new(100));
        let mut allocated = OwnedAllocated::new(Arc::clone(&quota));
        allocated.alloc(42).unwrap();
        assert_eq!(quota.in_use(), 42);
        quota.alloc(59).unwrap_err();
        allocated.alloc(16).unwrap();
        assert_eq!(quota.in_use(), 58);
        let mut allocated2 = OwnedAllocated::new(Arc::clone(&quota));
        allocated2.alloc(8).unwrap();
        allocated2.alloc(40).unwrap_err();
        assert_eq!(quota.in_use(), 66);
        quota.alloc(4).unwrap();
        assert_eq!(quota.in_use(), 70);
        drop(allocated);
        assert_eq!(quota.in_use(), 12);
        drop(allocated2);
        assert_eq!(quota.in_use(), 4);

        // test out of range alloc and free.
        assert!(quota.alloc(MAX_MEMORY_ALLOC_SIZE * 2).is_err());

        // in_use should not change after force_alloc with extreme big value.
        let in_use = quota.in_use();
        assert!(in_use > 0);
        quota.alloc_force(MAX_MEMORY_ALLOC_SIZE * 2);
        quota.free(MAX_MEMORY_ALLOC_SIZE * 2);
        assert_eq!(quota.in_use(), in_use);
    }

    #[test]
    fn test_alloc_force() {
        let quota = MemoryQuota::new(100);
        quota.alloc(10).unwrap();
        assert_eq!(quota.in_use(), 10);
        quota.alloc_force(100);
        assert_eq!(quota.in_use(), 110);

        quota.free(10);
        assert_eq!(quota.in_use(), 100);
        quota.alloc(10).unwrap_err();
        assert_eq!(quota.in_use(), 100);

        quota.alloc_force(20);
        assert_eq!(quota.in_use(), 120);
        quota.free(110);
        assert_eq!(quota.in_use(), 10);

        quota.alloc(10).unwrap();
        assert_eq!(quota.in_use(), 20);
        quota.free(10);
        assert_eq!(quota.in_use(), 10);

        // Resize to a smaller capacity
        quota.set_capacity(10);
        quota.alloc(100).unwrap_err();
        assert_eq!(quota.in_use(), 10);
        quota.alloc_force(100);
        assert_eq!(quota.in_use(), 110);
        // Resize to a larger capacity
        quota.set_capacity(120);
        quota.alloc(10).unwrap();
        assert_eq!(quota.in_use(), 120);
        quota.alloc_force(100);
        assert_eq!(quota.in_use(), 220);
        // Free more then it has.
        quota.free(230);
        assert_eq!(quota.in_use(), 0);
    }
}
