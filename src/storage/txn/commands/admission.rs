// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Queue memory is estimated from retained allocations, independently of the
//! command's abstract write cost. Iterate variable-sized buffers rather than
//! extrapolating every key/value from the first element of a batch.

use std::mem::size_of;

use tikv_util::memory::HeapSize;
use txn_types::{Key, Mutation};

use super::Command;

fn vector_heap<T>(items: &Vec<T>, heap: impl Fn(&T) -> usize) -> usize {
    items.iter().fold(
        items.capacity().saturating_mul(size_of::<T>()),
        |total, item| total.saturating_add(heap(item)),
    )
}

fn secondary_heap(keys: &Option<Vec<Vec<u8>>>) -> usize {
    keys.as_ref()
        .map_or(0, |keys| vector_heap(keys, Vec::capacity))
}

fn mutation_heap(mutation: &Mutation) -> usize {
    match mutation {
        Mutation::Put((key, value), _) | Mutation::Insert((key, value), _) => {
            key.approximate_heap_size().saturating_add(value.capacity())
        }
        Mutation::Delete(key, _)
        | Mutation::Lock(key, _)
        | Mutation::SharedLock(key, _)
        | Mutation::CheckNotExists(key, _) => key.approximate_heap_size(),
    }
}

fn keys_heap(keys: &Vec<Key>) -> (usize, usize) {
    (
        keys.len(),
        vector_heap(keys, HeapSize::approximate_heap_size),
    )
}

impl Command {
    /// Returns (key/mutation operations, retained command memory). File-only
    /// commands use their inner command's explicit key operations, often zero;
    /// they are charged file bytes by write_bytes(), never inferred SQL rows.
    /// None denotes a path that must retain the existing bypass classification.
    pub fn admission_size(&self) -> Option<(usize, usize)> {
        let (keys, heap) = match self {
            Self::Prewrite(c) => (
                c.mutations.len(),
                vector_heap(&c.mutations, mutation_heap)
                    .saturating_add(c.primary.capacity())
                    .saturating_add(secondary_heap(&c.secondary_keys))
                    .saturating_add(
                        c.txn_file_chunks
                            .capacity()
                            .saturating_mul(size_of::<u64>()),
                    ),
            ),
            Self::PrewritePessimistic(c) => (
                c.mutations.len(),
                vector_heap(&c.mutations, |(mutation, _)| mutation_heap(mutation))
                    .saturating_add(c.primary.capacity())
                    .saturating_add(secondary_heap(&c.secondary_keys)),
            ),
            Self::AcquirePessimisticLock(c) => (
                c.keys.len(),
                vector_heap(&c.keys, |(key, ..)| key.approximate_heap_size())
                    .saturating_add(c.primary.capacity()),
            ),
            Self::Commit(c) => keys_heap(&c.keys),
            Self::Rollback(c) => keys_heap(&c.keys),
            Self::CheckSecondaryLocks(c) => keys_heap(&c.keys),
            Self::Pause(c) => keys_heap(&c.keys),
            Self::PessimisticRollback(c) => {
                let (keys, heap) = keys_heap(&c.keys);
                (
                    keys,
                    heap.saturating_add(c.scan_key.approximate_heap_size()),
                )
            }
            Self::Cleanup(c) => (1, c.key.approximate_heap_size()),
            Self::TxnHeartBeat(c) => (1, c.primary_key.approximate_heap_size()),
            Self::CheckTxnStatus(c) => (1, c.primary_key.approximate_heap_size()),
            Self::TxnFile(c) => {
                let (keys, inner) = c.inner_cmd.as_deref().unwrap().admission_size()?;
                (keys, inner.saturating_add(c.admission_snapshot_memory()))
            }
            Self::AcquirePessimisticLockResumed(_)
            | Self::PessimisticRollbackReadPhase(_)
            | Self::ResolveLockReadPhase(_)
            | Self::ResolveLockAsync(_)
            | Self::ResolveLock(_)
            | Self::ResolveLockLite(_)
            | Self::MvccByKey(_)
            | Self::MvccByStartTs(_) => return None,
        };
        Some((
            keys,
            heap.saturating_add(size_of::<Command>())
                .saturating_add(self.ctx().approximate_heap_size()),
        ))
    }
}

#[cfg(test)]
mod tests {
    use txn_types::TimeStamp;

    use super::*;

    #[test]
    fn test_write_admission_memory_counts_all_key_capacities_independently_of_cost() {
        let mut large = Vec::with_capacity(32_768);
        large.extend_from_slice(b"second");
        let c: Command = super::super::Commit::new(
            vec![
                Key::from_encoded(b"first".to_vec()),
                Key::from_encoded(large),
            ],
            TimeStamp::new(1),
            TimeStamp::new(2),
            false,
            false,
            Default::default(),
        )
        .into();
        let (keys, memory) = c.admission_size().unwrap();
        assert_eq!(keys, 2);
        assert_eq!(c.write_bytes(), 11);
        assert!(memory >= 32_768);
    }
}
