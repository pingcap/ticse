// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Real allocations and shared owners for the standalone memory experiment.
//!
//! Observation never participates in admission. Capacities exclude allocator
//! metadata and size-class rounding. The fixed category set and live-allocation
//! limit bound the observer's own metadata; that metadata is outside the
//! ledger.

use std::{
    collections::{BTreeMap, TryReserveError, VecDeque},
    mem,
    sync::Arc,
};

use bytes::Bytes;
use parking_lot::Mutex;
use serde::Serialize;
use tikv_alloc::{MemoryTrace, TraceEvent};

use super::budget::{Account, AdmissionError, MemoryContext, Pool, Reservation};

const CATEGORIES: [&str; 8] = [
    "input",
    "execution",
    "file",
    "output",
    "commit",
    "maintenance",
    "control",
    "reclaim",
];
const MAX_OBSERVED_ALLOCATIONS: usize = 4096;
const INITIAL_BYTE: u8 = 0xa5;

/// Allocation or admission failure without discarding an existing buffer.
#[derive(Debug, thiserror::Error)]
pub enum BufferError {
    #[error(transparent)]
    Admission(#[from] AdmissionError),
    #[error("allocation failed: {0}")]
    Allocation(#[from] TryReserveError),
    #[error("allocation failure injected in this observer")]
    InjectedAllocationFailure,
    #[error("unknown observation category: {0}")]
    InvalidCategory(&'static str),
    #[error("allocation needs {requested} bytes but its owner reserved {reserved}")]
    InsufficientReservation { requested: usize, reserved: usize },
    #[error("allocator returned capacity {actual} instead of requested capacity {requested}")]
    UnexpectedCapacity { requested: usize, actual: usize },
    #[error("experiment observer reached its {MAX_OBSERVED_ALLOCATIONS}-allocation metadata limit")]
    ObservationLimit,
}

/// One distinct, still-live backing allocation, independent of its references.
#[derive(Clone, Debug, Serialize)]
pub struct AllocationSnapshot {
    pub id: u64,
    pub capacity: usize,
    pub account: Account,
    pub category: &'static str,
    pub pool: Pool,
}

/// Live backing capacities and the separately maintained trace for one
/// category.
#[derive(Debug, Serialize)]
pub struct CategorySnapshot {
    pub category: &'static str,
    pub live_bytes: usize,
    pub allocations: usize,
    pub trace_bytes: usize,
}

/// A consistent snapshot of this observer, not of the separate budget ledger.
#[derive(Debug, Serialize)]
pub struct ObjectSnapshot {
    pub live_bytes: usize,
    pub peak_live_bytes: usize,
    pub trace_bytes: usize,
    pub pending_allocations: usize,
    pub categories: Vec<CategorySnapshot>,
    pub allocations: Vec<AllocationSnapshot>,
}

#[derive(Default)]
struct ObservationState {
    next_id: u64,
    live_bytes: usize,
    peak_live_bytes: usize,
    pending_allocations: usize,
    allocations: BTreeMap<u64, AllocationSnapshot>,
    fail_next_allocation: bool,
}

struct ObservationInner {
    state: Mutex<ObservationState>,
    root: MemoryTrace,
    categories: Vec<Arc<MemoryTrace>>,
}

/// Independent tracking of actual Vec capacities and final backing destruction.
#[derive(Clone)]
pub struct Observer {
    inner: Arc<ObservationInner>,
}

impl Default for Observer {
    fn default() -> Self {
        Self::new()
    }
}

impl Observer {
    /// Creates an isolated observer with eight categories and at most 4096
    /// simultaneous live or pending allocation records.
    pub fn new() -> Self {
        let mut root = MemoryTrace::new("memory_control_lab");
        let categories = CATEGORIES
            .iter()
            .map(|&category| {
                let trace = Arc::new(MemoryTrace::new(category));
                root.add_sub_trace(category.into(), trace.clone());
                trace
            })
            .collect();
        Self {
            inner: Arc::new(ObservationInner {
                state: Mutex::new(ObservationState::default()),
                root,
                categories,
            }),
        }
    }

    /// Fails the next allocation attempt in this observer, before allocating.
    /// This local hook neither changes global allocators nor uses failpoints.
    pub fn fail_next_allocation(&self) {
        self.inner.state.lock().fail_next_allocation = true;
    }

    /// Samples backing records and trace under their common observation lock.
    /// Cross-checking with the separate controller requires a quiescent point.
    pub fn snapshot(&self) -> ObjectSnapshot {
        let state = self.inner.state.lock();
        let categories = CATEGORIES
            .iter()
            .enumerate()
            .map(|(index, &category)| {
                let (live_bytes, allocations) = state
                    .allocations
                    .values()
                    .filter(|allocation| allocation.category == category)
                    .fold((0, 0), |(bytes, count), allocation| {
                        (bytes + allocation.capacity, count + 1)
                    });
                CategorySnapshot {
                    category,
                    live_bytes,
                    allocations,
                    trace_bytes: self.inner.categories[index].sum(),
                }
            })
            .collect();
        ObjectSnapshot {
            // Recompute this from the distinct actual backing records, rather
            // than copying either the controller counter or its reservations.
            live_bytes: state
                .allocations
                .values()
                .map(|record| record.capacity)
                .sum(),
            peak_live_bytes: state.peak_live_bytes,
            trace_bytes: self.inner.root.sum(),
            pending_allocations: state.pending_allocations,
            categories,
            allocations: state.allocations.values().cloned().collect(),
        }
    }

    fn begin_allocation(&self, category: &'static str) -> Result<AllocationSlot, BufferError> {
        category_index(category)?;
        let mut state = self.inner.state.lock();
        if mem::take(&mut state.fail_next_allocation) {
            return Err(BufferError::InjectedAllocationFailure);
        }
        if state.allocations.len() + state.pending_allocations >= MAX_OBSERVED_ALLOCATIONS {
            return Err(BufferError::ObservationLimit);
        }
        let id = state
            .next_id
            .checked_add(1)
            .ok_or(BufferError::ObservationLimit)?;
        state.next_id = id;
        state.pending_allocations += 1;
        Ok(AllocationSlot {
            observer: self.clone(),
            id,
            pending: true,
        })
    }

    fn remove(&self, id: u64, capacity: usize) {
        let mut state = self.inner.state.lock();
        let allocation = state
            .allocations
            .remove(&id)
            .expect("live allocation record");
        assert_eq!(allocation.capacity, capacity);
        state.live_bytes -= capacity;
        let index = category_index(allocation.category).expect("registered category");
        self.inner.categories[index].trace(TraceEvent::Sub(capacity));
    }

    fn reclassify(&self, id: u64, category: &'static str) -> Result<(), BufferError> {
        let new_index = category_index(category)?;
        let mut state = self.inner.state.lock();
        let allocation = state
            .allocations
            .get_mut(&id)
            .expect("live allocation record");
        if allocation.category != category {
            let old_index = category_index(allocation.category).expect("registered category");
            self.inner.categories[old_index].trace(TraceEvent::Sub(allocation.capacity));
            self.inner.categories[new_index].trace(TraceEvent::Add(allocation.capacity));
            allocation.category = category;
        }
        Ok(())
    }

    fn update_owner(&self, id: u64, account: Account, pool: Pool) {
        let mut state = self.inner.state.lock();
        let allocation = state
            .allocations
            .get_mut(&id)
            .expect("live allocation record");
        allocation.account = account;
        allocation.pool = pool;
    }
}

fn category_index(category: &'static str) -> Result<usize, BufferError> {
    CATEGORIES
        .iter()
        .position(|&candidate| candidate == category)
        .ok_or(BufferError::InvalidCategory(category))
}

/// A bounded observer slot acquired before allocating the actual payload.
struct AllocationSlot {
    observer: Observer,
    id: u64,
    pending: bool,
}

impl AllocationSlot {
    fn finish(mut self, data: Vec<u8>, reservation: &Reservation) -> Allocation {
        let capacity = data.capacity();
        {
            let mut state = self.observer.inner.state.lock();
            state.pending_allocations -= 1;
            state.live_bytes += capacity;
            state.peak_live_bytes = state.peak_live_bytes.max(state.live_bytes);
            state.allocations.insert(
                self.id,
                AllocationSnapshot {
                    id: self.id,
                    capacity,
                    account: reservation.account(),
                    category: reservation.category(),
                    pool: reservation.pool(),
                },
            );
            let index = category_index(reservation.category()).expect("validated category");
            self.observer.inner.categories[index].trace(TraceEvent::Add(capacity));
        }
        self.pending = false;
        Allocation {
            data,
            observer: self.observer.clone(),
            id: self.id,
        }
    }
}

impl Drop for AllocationSlot {
    fn drop(&mut self) {
        if self.pending {
            self.observer.inner.state.lock().pending_allocations -= 1;
        }
    }
}

struct Allocation {
    data: Vec<u8>,
    observer: Observer,
    id: u64,
}

impl Allocation {
    fn new(
        bytes: usize,
        reservation: &Reservation,
        observer: &Observer,
    ) -> Result<Self, BufferError> {
        let slot = observer.begin_allocation(reservation.category())?;
        let mut data = Vec::new();
        data.try_reserve_exact(bytes)?;
        let mut allocation = slot.finish(data, reservation);
        if allocation.data.capacity() != bytes {
            return Err(BufferError::UnexpectedCapacity {
                requested: bytes,
                actual: allocation.data.capacity(),
            });
        }
        // Keep len == capacity and write every byte, so RSS experiments touch
        // the entire admitted payload rather than only reserving address space.
        allocation.data.resize(bytes, INITIAL_BYTE);
        Ok(allocation)
    }
}

impl Drop for Allocation {
    fn drop(&mut self) {
        let capacity = self.data.capacity();
        drop(mem::take(&mut self.data));
        self.observer.remove(self.id, capacity);
    }
}

/// Mutable, uniquely owned payload. Once converted to Bytes, clones and slices
/// retain this same owner and do not reserve or allocate the payload again.
pub struct TrackedBuffer {
    // Free the real backing and remove its trace before refunding the ledger.
    allocation: Allocation,
    reservation: Reservation,
}

impl TrackedBuffer {
    /// Reserves before creating and touching the requested payload.
    pub fn new(
        context: &MemoryContext,
        bytes: usize,
        observer: &Observer,
    ) -> Result<Self, BufferError> {
        Self::from_reservation(context.reserve(bytes)?, bytes, observer)
    }

    /// Consumes an existing reservation, which must cover the whole payload.
    /// Failure drops the consumed reservation and refunds its quota.
    pub fn from_reservation(
        reservation: Reservation,
        bytes: usize,
        observer: &Observer,
    ) -> Result<Self, BufferError> {
        if bytes > reservation.bytes() {
            return Err(BufferError::InsufficientReservation {
                requested: bytes,
                reserved: reservation.bytes(),
            });
        }
        let allocation = Allocation::new(bytes, &reservation, observer)?;
        Ok(Self {
            allocation,
            reservation,
        })
    }

    /// Grows to the requested capacity, preserving the old content and filling
    /// new bytes. Admission covers both full allocations during copying. Any
    /// failure preserves the original allocation, content and reservation.
    pub fn grow(&mut self, new_capacity: usize) -> Result<(), BufferError> {
        let old_capacity = self.allocation.data.capacity();
        if new_capacity <= old_capacity {
            return Ok(());
        }
        self.reservation.try_grow(new_capacity)?;
        let mut allocation =
            match Allocation::new(new_capacity, &self.reservation, &self.allocation.observer) {
                Ok(allocation) => allocation,
                Err(error) => {
                    self.reservation.shrink(new_capacity);
                    return Err(error);
                }
            };
        allocation.data[..old_capacity].copy_from_slice(&self.allocation.data);
        drop(mem::replace(&mut self.allocation, allocation));
        self.reservation.shrink(old_capacity);
        Ok(())
    }

    /// Returns the initialized payload, whose length equals its Vec capacity.
    pub fn as_slice(&self) -> &[u8] {
        &self.allocation.data
    }

    /// Mutably accesses the already allocated payload without changing
    /// capacity.
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        &mut self.allocation.data
    }

    /// Returns the reservation retained by this owner, including unused credit.
    pub fn reserved_bytes(&self) -> usize {
        self.reservation.bytes()
    }

    /// Returns the identity of the current backing, which changes during
    /// growth.
    pub fn allocation_id(&self) -> u64 {
        self.allocation.id
    }

    /// Moves observation and reservation labels without changing total bytes.
    pub fn reclassify(&mut self, category: &'static str) -> Result<(), BufferError> {
        self.allocation
            .observer
            .reclassify(self.allocation.id, category)?;
        self.reservation.set_category(category);
        Ok(())
    }

    /// Moves the existing owner to a new account after budget validation.
    pub fn try_reassign(&mut self, account: Account) -> Result<(), AdmissionError> {
        self.reservation.try_reassign(account)?;
        self.refresh_owner_observation();
        Ok(())
    }

    /// Repays commit borrowing while preserving the real backing and its owner.
    pub fn try_repay_commit(&mut self) -> Result<(), AdmissionError> {
        self.reservation.try_repay_commit()?;
        self.refresh_owner_observation();
        Ok(())
    }

    fn refresh_owner_observation(&self) {
        self.allocation.observer.update_owner(
            self.allocation.id,
            self.reservation.account(),
            self.reservation.pool(),
        );
    }

    /// Transfers the owner to Bytes; the last nonempty shared reference drops
    /// it.
    pub fn into_bytes(self) -> Bytes {
        Bytes::from_owner(self)
    }
}

impl AsRef<[u8]> for TrackedBuffer {
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

/// A synchronous queue bounded by item count and the sum of slice lengths.
/// These are queue limits: shared references can pin larger backing
/// allocations, whose reservations remain with their Bytes owners after
/// dequeue.
pub struct BoundedQueue {
    items: VecDeque<Bytes>,
    queued_bytes: usize,
    max_items: usize,
    max_bytes: usize,
    closed: bool,
}

impl BoundedQueue {
    /// Creates an empty queue with independent item and byte admission limits.
    pub fn new(max_items: usize, max_bytes: usize) -> Self {
        Self {
            items: VecDeque::new(),
            queued_bytes: 0,
            max_items,
            max_bytes,
            closed: false,
        }
    }

    /// Returns the original reference unchanged when full or closed.
    pub fn try_push(&mut self, item: Bytes) -> Result<(), Bytes> {
        let Some(queued_bytes) = self.queued_bytes.checked_add(item.len()) else {
            return Err(item);
        };
        if self.closed || self.items.len() >= self.max_items || queued_bytes > self.max_bytes {
            return Err(item);
        }
        self.items.push_back(item);
        self.queued_bytes = queued_bytes;
        Ok(())
    }

    /// Transfers a queued reference without releasing its backing reservation.
    pub fn pop(&mut self) -> Option<Bytes> {
        let item = self.items.pop_front()?;
        self.queued_bytes -= item.len();
        Some(item)
    }

    /// Cancels pending entries; references already moved elsewhere remain
    /// valid.
    pub fn close(&mut self) {
        self.closed = true;
        self.items.clear();
        self.queued_bytes = 0;
    }

    /// Returns the number of references still queued.
    pub fn len(&self) -> usize {
        self.items.len()
    }

    /// Returns whether no references remain queued.
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// Returns the sum of queued slice lengths, not their backing capacities.
    pub fn bytes(&self) -> usize {
        self.queued_bytes
    }
}

#[cfg(test)]
mod tests {
    use super::{
        super::budget::{Config, MemoryController, TaskLease},
        *,
    };

    fn context() -> (MemoryContext, TaskLease) {
        let controller = MemoryController::new(Config::default()).unwrap();
        let context = controller.context(Account::Keyspace(0), "input");
        let lease = context.activate().unwrap();
        (context, lease)
    }

    #[test]
    fn test_checker_detects_an_intentionally_early_refund() {
        let controller = MemoryController::new(Config::default()).unwrap();
        let context = controller.context(Account::Keyspace(0), "input");
        let lease = context.activate().unwrap();
        let observer = Observer::new();
        let reservation = context.reserve(64).unwrap();
        // Deliberately bypass TrackedBuffer to reproduce a stage-based guard
        // refunding while its payload remains alive. The observer must detect it.
        let allocation = Allocation::new(64, &reservation, &observer).unwrap();
        drop(reservation);
        assert!(super::super::check_accounting(&controller, &observer).is_err());
        drop((allocation, lease));
        super::super::check_empty(&controller, &observer).unwrap();
    }

    #[test]
    fn growth_counts_both_allocations_and_preserves_content() {
        let (context, _lease) = context();
        let observer = Observer::new();
        let mut buffer = TrackedBuffer::new(&context, 32, &observer).unwrap();
        buffer.as_mut_slice().fill(7);
        let initial_id = buffer.allocation_id();
        buffer.grow(96).unwrap();
        assert_ne!(buffer.allocation_id(), initial_id);
        assert_eq!(&buffer.as_slice()[..32], &[7; 32]);
        assert!(
            buffer.as_slice()[32..]
                .iter()
                .all(|&byte| byte == INITIAL_BYTE)
        );
        assert_eq!(buffer.reserved_bytes(), 96);
        let snapshot = observer.snapshot();
        assert_eq!(snapshot.peak_live_bytes, 128);
        assert_eq!(snapshot.live_bytes, 96);
        assert_eq!(snapshot.trace_bytes, 96);
        assert_eq!(snapshot.allocations.len(), 1);
        buffer.reclassify("output").unwrap();
        let snapshot = observer.snapshot();
        assert_eq!(snapshot.allocations[0].category, "output");
        assert_eq!(
            snapshot
                .categories
                .iter()
                .find(|c| c.category == "output")
                .unwrap()
                .trace_bytes,
            96
        );
        assert_eq!(
            snapshot
                .categories
                .iter()
                .find(|c| c.category == "input")
                .unwrap()
                .trace_bytes,
            0
        );
        drop(buffer);
        assert_eq!(observer.snapshot().live_bytes, 0);
        assert_eq!(observer.snapshot().trace_bytes, 0);
    }

    #[test]
    fn cache_eviction_preserves_backing_until_last_slice_drops() {
        let (context, _lease) = context();
        let observer = Observer::new();
        let bytes = TrackedBuffer::new(&context, 64, &observer)
            .unwrap()
            .into_bytes();
        let mut cache = BTreeMap::new();
        cache.insert("file", bytes);
        let last_slice = cache.get("file").unwrap().slice(0..1);
        cache.remove("file");
        assert_eq!(observer.snapshot().live_bytes, 64);
        assert_eq!(observer.snapshot().allocations.len(), 1);
        assert!(context.reserve(Config::default().tenant_limit).is_err());
        assert_eq!(last_slice.as_ref(), &[INITIAL_BYTE]);
        drop(last_slice);
        assert_eq!(observer.snapshot().live_bytes, 0);
        assert!(context.reserve(Config::default().tenant_limit).is_ok());
    }

    #[test]
    fn queue_limits_preserve_rejected_and_dequeued_owners() {
        let (context, _lease) = context();
        let observer = Observer::new();
        let first = TrackedBuffer::new(&context, 32, &observer)
            .unwrap()
            .into_bytes();
        let second = TrackedBuffer::new(&context, 16, &observer)
            .unwrap()
            .into_bytes();
        let mut queue = BoundedQueue::new(1, 32);
        queue.try_push(first).unwrap();
        let rejected = queue.try_push(second).unwrap_err();
        assert_eq!(queue.bytes(), 32);
        assert_eq!(rejected.len(), 16);
        let popped = queue.pop().unwrap();
        assert_eq!(queue.bytes(), 0);
        assert_eq!(observer.snapshot().live_bytes, 48);
        queue.try_push(popped.clone()).unwrap();
        queue.close();
        assert!(queue.is_empty());
        assert_eq!(observer.snapshot().live_bytes, 48);
        assert!(queue.try_push(rejected).is_err());
        assert_eq!(observer.snapshot().live_bytes, 32);
        drop(popped);
        assert_eq!(observer.snapshot().live_bytes, 0);

        let mut byte_limited = BoundedQueue::new(2, 3);
        let item = Bytes::from_static(b"four");
        assert_eq!(byte_limited.try_push(item).unwrap_err().as_ref(), b"four");
        assert_eq!(byte_limited.len(), 0);
    }

    #[test]
    fn failed_allocation_and_growth_refund_without_losing_old_buffer() {
        let (context, _lease) = context();
        let observer = Observer::new();
        observer.fail_next_allocation();
        assert!(matches!(
            TrackedBuffer::new(&context, 32, &observer),
            Err(BufferError::InjectedAllocationFailure)
        ));
        assert!(context.reserve(Config::default().tenant_limit).is_ok());
        let mut buffer = TrackedBuffer::new(&context, 32, &observer).unwrap();
        buffer.as_mut_slice().fill(9);
        let id = buffer.allocation_id();
        observer.fail_next_allocation();
        assert!(matches!(
            buffer.grow(96),
            Err(BufferError::InjectedAllocationFailure)
        ));
        assert_eq!(buffer.reserved_bytes(), 32);
        assert_eq!(buffer.allocation_id(), id);
        assert_eq!(buffer.as_slice(), &[9; 32]);
        let snapshot = observer.snapshot();
        assert_eq!(snapshot.live_bytes, 32);
        assert_eq!(snapshot.peak_live_bytes, 32);
        assert_eq!(snapshot.pending_allocations, 0);
        assert!(buffer.grow(Config::default().tenant_limit).is_err());
        assert_eq!(buffer.reserved_bytes(), 32);
        assert_eq!(buffer.as_slice(), &[9; 32]);
        drop(buffer);
        assert!(context.reserve(Config::default().tenant_limit).is_ok());
    }

    #[test]
    fn insufficient_reservation_never_allocates_payload() {
        let (context, _lease) = context();
        let observer = Observer::new();
        let reservation = context.reserve(16).unwrap();
        assert!(matches!(
            TrackedBuffer::from_reservation(reservation, 32, &observer),
            Err(BufferError::InsufficientReservation { .. })
        ));
        assert_eq!(observer.snapshot().peak_live_bytes, 0);
        assert!(context.reserve(Config::default().tenant_limit).is_ok());
    }
}
