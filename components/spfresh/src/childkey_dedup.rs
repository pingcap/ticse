// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::HashSet;

use crate::{childkey::ChildKey, partition::KeyBytes, partition_meta::PartitionKey};

/// ChildKeyDeDup de-duplicates [`ChildKey`] values across repeated
/// `pop_results` calls.
///
/// `KeyBytes` is backed by `bytes::Bytes`, so cloning it does not copy the
/// underlying payload. This keeps the implementation simple while still
/// avoiding per-key allocations/copies on hot paths.
#[derive(Clone, Default)]
pub(crate) struct ChildKeyDeDup {
    partition_keys: HashSet<PartitionKey>,
    vector_keys: HashSet<KeyBytes>,
}

impl ChildKeyDeDup {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            partition_keys: HashSet::with_capacity(capacity),
            vector_keys: HashSet::with_capacity(capacity),
        }
    }

    #[cfg(test)]
    pub(crate) fn count(&self) -> usize {
        self.partition_keys.len() + self.vector_keys.len()
    }

    pub(crate) fn try_add(&mut self, child_key: &ChildKey) -> bool {
        match child_key {
            ChildKey::PartitionKey(pk) => self.partition_keys.insert(*pk),
            ChildKey::VectorKey(key_bytes) => self.vector_keys.insert(key_bytes.clone()),
        }
    }

    pub(crate) fn clear(&mut self) {
        self.partition_keys.clear();
        self.vector_keys.clear();
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    #[test]
    fn test_child_key_dedup_add_partition_key() {
        let mut dd = ChildKeyDeDup::new(10);

        let key = ChildKey::PartitionKey(123);
        assert!(dd.try_add(&key));
        assert_eq!(1, dd.count());

        assert!(!dd.try_add(&key));
        assert_eq!(1, dd.count());

        let other_key = ChildKey::PartitionKey(456);
        assert!(dd.try_add(&other_key));
        assert_eq!(2, dd.count());
    }

    #[test]
    fn test_child_key_dedup_add_key_bytes() {
        let mut dd = ChildKeyDeDup::new(10);

        let key1 = ChildKey::VectorKey(Bytes::from_static(b"key1"));
        assert!(dd.try_add(&key1));
        assert_eq!(1, dd.count());

        assert!(!dd.try_add(&key1));
        assert_eq!(1, dd.count());

        let key2 = ChildKey::VectorKey(Bytes::from_static(b"key2"));
        assert!(dd.try_add(&key2));
        assert_eq!(2, dd.count());
    }

    // NOTE: `ChildKeyDeDup` is intentionally minimal — it only needs to support
    // incremental `try_add` and `clear` for `SearchSet`.
}
