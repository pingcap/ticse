// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Shared byte reservations with process and keyspace limits.
//!
//! This ledger tracks reserved bytes, not allocations. Callers must reserve
//! before allocating and keep the reservation with the allocation's owner.

use std::sync::Arc;

use collections::HashMap;
use parking_lot::Mutex;

/// A memory reservation rejected by a fixed limit or existing reservations.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum MemoryBudgetExceeded {
    /// This reservation cannot fit even when the relevant accounts are empty.
    #[error("memory request exceeds the hard limit of {limit} bytes")]
    TooLarge {
        /// Requested reservation size, saturated at `usize::MAX` on overflow.
        requested: usize,
        /// Smallest applicable process or account limit.
        limit: usize,
    },
    /// Existing reservations leave insufficient capacity for this request.
    #[error("memory budget exhausted: requested {requested} bytes, {available} bytes available")]
    Exhausted {
        /// Additional bytes requested from the constrained accounts.
        requested: usize,
        /// Bytes available in the constrained accounts.
        available: usize,
    },
}

impl MemoryBudgetExceeded {
    /// Returns whether the reservation exceeds a fixed limit and cannot wait
    /// for other reservations to free enough capacity.
    pub fn is_too_large(&self) -> bool {
        matches!(self, Self::TooLarge { .. })
    }
}

/// A shared ledger that checks the process and owning account together.
///
/// `None` denotes the bounded unclassified account. Every `Some(id)`, including
/// `Some(0)`, denotes a keyspace. Limits are fixed for the ledger's lifetime.
#[derive(Clone, Debug)]
pub struct MemoryBudget {
    state: Arc<Mutex<BudgetState>>,
}

#[derive(Debug)]
struct BudgetState {
    node_limit: usize,
    keyspace_limit: usize,
    unclassified_limit: usize,
    in_use: usize,
    unclassified_in_use: usize,
    keyspaces: HashMap<u32, usize>,
}

impl BudgetState {
    fn account_limit(&self, keyspace: Option<u32>) -> usize {
        if keyspace.is_some() {
            self.keyspace_limit
        } else {
            self.unclassified_limit
        }
    }

    fn account_in_use(&self, keyspace: Option<u32>) -> usize {
        match keyspace {
            Some(id) => self.keyspaces.get(&id).copied().unwrap_or(0),
            None => self.unclassified_in_use,
        }
    }

    fn set_account_in_use(&mut self, keyspace: Option<u32>, bytes: usize) {
        match keyspace {
            Some(id) if bytes == 0 => {
                self.keyspaces.remove(&id);
            }
            Some(id) => {
                self.keyspaces.insert(id, bytes);
            }
            None => self.unclassified_in_use = bytes,
        }
    }
}

impl MemoryBudget {
    /// Creates a ledger with process, per-keyspace, and unclassified limits.
    pub fn new(node_limit: usize, keyspace_limit: usize, unclassified_limit: usize) -> Self {
        Self {
            state: Arc::new(Mutex::new(BudgetState {
                node_limit,
                keyspace_limit,
                unclassified_limit,
                in_use: 0,
                unclassified_in_use: 0,
                keyspaces: HashMap::default(),
            })),
        }
    }

    /// Reserves bytes in both the process and owning account, or changes
    /// neither.
    pub fn try_reserve(
        &self,
        keyspace: Option<u32>,
        bytes: usize,
    ) -> Result<MemoryReservation, MemoryBudgetExceeded> {
        let mut reservation = MemoryReservation {
            budget: self.clone(),
            keyspace,
            bytes: 0,
        };
        reservation.try_grow(bytes)?;
        Ok(reservation)
    }

    /// Returns all bytes currently reserved in this process ledger.
    pub fn in_use(&self) -> usize {
        self.state.lock().in_use
    }

    /// Returns bytes currently reserved without a known keyspace.
    pub fn unclassified_in_use(&self) -> usize {
        self.state.lock().unclassified_in_use
    }

    /// Returns bytes currently reserved by this keyspace.
    pub fn keyspace_in_use(&self, keyspace_id: u32) -> usize {
        self.state.lock().account_in_use(Some(keyspace_id))
    }
}

/// Owned byte reservations that remain charged until explicitly shrunk or
/// dropped. Moving a reservation preserves its account and its ledger.
#[derive(Debug)]
pub struct MemoryReservation {
    budget: MemoryBudget,
    keyspace: Option<u32>,
    bytes: usize,
}

impl MemoryReservation {
    /// Transfers part of this reservation to an independent owner without
    /// changing either ledger counter.
    ///
    /// # Panics
    ///
    /// Panics if `bytes` exceeds this reservation.
    pub fn split(&mut self, bytes: usize) -> Self {
        assert!(bytes <= self.bytes);
        self.bytes -= bytes;
        Self {
            budget: self.budget.clone(),
            keyspace: self.keyspace,
            bytes,
        }
    }

    /// Reserves additional bytes before allocation. Failure preserves the
    /// existing reservation and all ledger counters.
    pub fn try_grow(&mut self, additional: usize) -> Result<(), MemoryBudgetExceeded> {
        if additional == 0 {
            return Ok(());
        }
        let mut state = self.budget.state.lock();
        let account_limit = state.account_limit(self.keyspace);
        let limit = state.node_limit.min(account_limit);
        let requested = self
            .bytes
            .checked_add(additional)
            .filter(|&bytes| bytes <= limit)
            .ok_or(MemoryBudgetExceeded::TooLarge {
                requested: self.bytes.saturating_add(additional),
                limit,
            })?;
        let account_in_use = state.account_in_use(self.keyspace);
        let available = (state.node_limit - state.in_use).min(account_limit - account_in_use);
        let exhausted = MemoryBudgetExceeded::Exhausted {
            requested: additional,
            available,
        };
        let node_after = state
            .in_use
            .checked_add(additional)
            .filter(|&bytes| bytes <= state.node_limit)
            .ok_or(exhausted)?;
        let account_after = account_in_use
            .checked_add(additional)
            .filter(|&bytes| bytes <= account_limit)
            .ok_or(exhausted)?;

        state.set_account_in_use(self.keyspace, account_after);
        state.in_use = node_after;
        self.bytes = requested;
        Ok(())
    }

    /// Releases bytes after their allocation is freed or their unused
    /// reservation is no longer needed.
    ///
    /// # Panics
    ///
    /// Panics if `bytes_to_release` exceeds the reservation.
    pub fn shrink(&mut self, bytes_to_release: usize) {
        assert!(bytes_to_release <= self.bytes);
        if bytes_to_release == 0 {
            return;
        }
        let mut state = self.budget.state.lock();
        let account_after = state.account_in_use(self.keyspace) - bytes_to_release;
        state.set_account_in_use(self.keyspace, account_after);
        state.in_use -= bytes_to_release;
        self.bytes -= bytes_to_release;
    }

    /// Moves this reservation to a keyspace without charging the process again.
    /// Failure preserves the original account and reservation. Reassigning to
    /// the current keyspace is a no-op.
    pub fn try_reassign_keyspace(&mut self, keyspace_id: u32) -> Result<(), MemoryBudgetExceeded> {
        if self.keyspace == Some(keyspace_id) {
            return Ok(());
        }
        let mut state = self.budget.state.lock();
        let limit = state.node_limit.min(state.keyspace_limit);
        if self.bytes > limit {
            return Err(MemoryBudgetExceeded::TooLarge {
                requested: self.bytes,
                limit,
            });
        }
        let target_in_use = state.account_in_use(Some(keyspace_id));
        let target_after = target_in_use
            .checked_add(self.bytes)
            .filter(|&bytes| bytes <= state.keyspace_limit)
            .ok_or(MemoryBudgetExceeded::Exhausted {
                requested: self.bytes,
                available: state.keyspace_limit - target_in_use,
            })?;
        let source_after = state.account_in_use(self.keyspace) - self.bytes;
        state.set_account_in_use(Some(keyspace_id), target_after);
        state.set_account_in_use(self.keyspace, source_after);
        self.keyspace = Some(keyspace_id);
        Ok(())
    }

    /// Returns the number of bytes owned by this reservation.
    pub fn bytes(&self) -> usize {
        self.bytes
    }
}

impl Drop for MemoryReservation {
    fn drop(&mut self) {
        self.shrink(self.bytes);
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Barrier, thread};

    use super::*;

    #[test]
    fn test_split_preserves_charge_until_both_owners_release() {
        let budget = MemoryBudget::new(100, 80, 40);
        let mut original = budget.try_reserve(Some(0), 70).unwrap();
        let mut child = original.split(30);
        assert_eq!(original.bytes(), 40);
        assert_eq!(child.bytes(), 30);
        assert_eq!(budget.in_use(), 70);
        assert_eq!(budget.keyspace_in_use(0), 70);
        drop(original.split(0));
        assert_eq!(budget.in_use(), 70);
        child.try_reassign_keyspace(1).unwrap();
        assert_eq!(budget.keyspace_in_use(0), 40);
        assert_eq!(budget.keyspace_in_use(1), 30);
        drop(original);
        assert_eq!(budget.in_use(), 30);
        let last = child.split(30);
        drop(child);
        assert_eq!(budget.in_use(), 30);
        drop(last);
        assert_eq!(budget.in_use(), 0);
    }

    #[test]
    fn test_concurrent_reservations_obey_both_limits_and_refund() {
        let budget = MemoryBudget::new(100, 60, 40);
        let barrier = Arc::new(Barrier::new(17));
        let handles: Vec<_> = (0..16)
            .map(|id| {
                let budget = budget.clone();
                let barrier = barrier.clone();
                thread::spawn(move || {
                    barrier.wait();
                    let reservation = budget.try_reserve(Some(id % 2), 20);
                    barrier.wait();
                    barrier.wait();
                    reservation.is_ok()
                })
            })
            .collect();
        barrier.wait();
        barrier.wait();
        let used = budget.in_use();
        let first_keyspace = budget.keyspace_in_use(0);
        let second_keyspace = budget.keyspace_in_use(1);
        barrier.wait();
        let accepted = handles
            .into_iter()
            .map(|handle| usize::from(handle.join().unwrap()))
            .sum::<usize>();
        assert_eq!(accepted, 5);
        assert_eq!(used, 100);
        assert!(first_keyspace <= 60);
        assert!(second_keyspace <= 60);
        assert_eq!(first_keyspace + second_keyspace, used);
        assert_eq!(budget.in_use(), 0);
        assert!(budget.state.lock().keyspaces.is_empty());
    }

    #[test]
    fn test_failed_growth_and_reassignment_preserve_charges() {
        let budget = MemoryBudget::new(100, 70, 40);
        let mut classified = budget.try_reserve(Some(0), 60).unwrap();
        assert_eq!(
            budget.try_reserve(Some(0), 11).unwrap_err(),
            MemoryBudgetExceeded::Exhausted {
                requested: 11,
                available: 10,
            }
        );
        assert_eq!(budget.in_use(), 60);
        let mut staging = budget.try_reserve(None, 30).unwrap();
        let other = budget.try_reserve(Some(1), 10).unwrap();

        assert!(staging.try_grow(11).unwrap_err().is_too_large());
        assert_eq!(
            staging.try_grow(1),
            Err(MemoryBudgetExceeded::Exhausted {
                requested: 1,
                available: 0,
            })
        );
        assert_eq!(
            staging.try_reassign_keyspace(0),
            Err(MemoryBudgetExceeded::Exhausted {
                requested: 30,
                available: 10,
            })
        );
        assert_eq!(staging.bytes(), 30);
        assert_eq!(budget.in_use(), 100);
        assert_eq!(budget.unclassified_in_use(), 30);
        assert_eq!(budget.keyspace_in_use(0), 60);

        classified.shrink(40);
        staging.try_reassign_keyspace(0).unwrap();
        staging.try_reassign_keyspace(0).unwrap();
        assert_eq!(budget.in_use(), 60);
        assert_eq!(budget.unclassified_in_use(), 0);
        assert_eq!(budget.keyspace_in_use(0), 50);
        staging.try_grow(5).unwrap();
        staging.try_reassign_keyspace(1).unwrap();
        assert_eq!(budget.in_use(), 65);
        assert_eq!(budget.keyspace_in_use(0), 20);
        assert_eq!(budget.keyspace_in_use(1), 45);
        drop((classified, staging, other));
        assert_eq!(budget.in_use(), 0);
        assert!(budget.state.lock().keyspaces.is_empty());
    }

    #[test]
    fn test_zero_and_overflow_reservations_preserve_accounting() {
        let budget = MemoryBudget::new(usize::MAX, usize::MAX, usize::MAX);
        let mut empty = budget.try_reserve(None, 0).unwrap();
        empty.try_reassign_keyspace(0).unwrap();
        assert!(budget.state.lock().keyspaces.is_empty());
        drop(empty);

        let mut full = budget.try_reserve(Some(0), usize::MAX).unwrap();
        assert!(full.try_grow(1).unwrap_err().is_too_large());
        assert_eq!(
            budget.try_reserve(Some(1), 1).unwrap_err(),
            MemoryBudgetExceeded::Exhausted {
                requested: 1,
                available: 0,
            }
        );
        assert_eq!(full.bytes(), usize::MAX);
        assert_eq!(budget.in_use(), usize::MAX);
        assert_eq!(budget.state.lock().keyspaces.len(), 1);

        let state = Arc::downgrade(&budget.state);
        drop(budget);
        full.shrink(usize::MAX);
        assert_eq!(state.upgrade().unwrap().lock().in_use, 0);
        drop(full);
        assert!(state.upgrade().is_none());
    }
}
