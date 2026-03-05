// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{HashMap, HashSet},
    hash::{Hash, Hasher},
};

use crate::{childkey::ChildKey, partition::KeyBytes, partition_meta::PartitionKey};

/// HashKeyFunc is a function type for hashing KeyBytes with a per-deduper seed.
type HashKeyFunc = fn(&KeyBytes, u64) -> u64;

#[derive(Clone)]
enum KeyBytesBucket {
    Single(KeyBytes),
    Multiple(Vec<KeyBytes>),
}

impl KeyBytesBucket {
    fn len(&self) -> usize {
        match self {
            KeyBytesBucket::Single(_) => 1,
            KeyBytesBucket::Multiple(keys) => keys.len(),
        }
    }
}

/// ChildKeyDeDup provides de-duplication for ChildKey values. It supports both
/// PartitionKey and KeyBytes child keys efficiently without making unnecessary
/// allocations.
#[derive(Clone)]
pub struct ChildKeyDeDup {
    /// initialCapacity is used to initialize the size of the data structures
    /// used by the de-duplicator.
    initial_capacity: usize,

    /// partitionKeys is used for PartitionKey deduplication.
    partition_keys: Option<HashSet<PartitionKey>>,

    /// keyBytesMap maps from a KeyBytes hash to a small bucket of KeyBytes.
    ///
    /// Hash collisions are rare in practice, but they are possible and should
    /// never cause panics or unbounded probing. We keep collision buckets small
    /// and only allocate on the slow path.
    key_bytes_map: Option<HashMap<u64, KeyBytesBucket>>,

    /// seed pseudo-randomizes the hash function used by the de-duplicator.
    seed: u64,

    /// hashKeyBytes is the function used to hash KeyBytes. This is primarily
    /// used for testing to override the default hash function.
    hash_key_bytes: HashKeyFunc,
}

impl ChildKeyDeDup {
    /// Create a new ChildKeyDeDup.
    pub fn new(capacity: usize) -> Self {
        ChildKeyDeDup {
            initial_capacity: capacity,
            partition_keys: None,
            key_bytes_map: None,
            seed: Self::make_seed(),
            hash_key_bytes: Self::default_hash_key_bytes,
        }
    }

    /// Count returns the number of keys in the de-duplicator.
    pub fn count(&self) -> usize {
        let partition_count = self.partition_keys.as_ref().map_or(0, |m| m.len());
        let key_bytes_count = self
            .key_bytes_map
            .as_ref()
            .map_or(0, |m| m.values().map(KeyBytesBucket::len).sum());
        partition_count + key_bytes_count
    }

    /// TryAdd attempts to add a child key to the deduplication set. It returns
    /// true if the key was added (wasn't a duplicate), or false if the key
    /// already exists (is a duplicate).
    pub fn try_add(&mut self, child_key: &ChildKey) -> bool {
        match child_key {
            ChildKey::PartitionKey(partition_key) => {
                // Fast path: plain set membership for partition keys.
                if self.partition_keys.is_none() {
                    self.partition_keys = Some(HashSet::with_capacity(self.initial_capacity));
                }
                self.partition_keys.as_mut().unwrap().insert(*partition_key)
            }
            ChildKey::VectorKey(key_bytes) => {
                // Lazily initialize the KeyBytes structures.
                if self.key_bytes_map.is_none() {
                    self.key_bytes_map = Some(HashMap::with_capacity(self.initial_capacity));
                }

                let hash = (self.hash_key_bytes)(key_bytes, self.seed);
                let map = self.key_bytes_map.as_mut().unwrap();
                match map.get_mut(&hash) {
                    None => {
                        map.insert(hash, KeyBytesBucket::Single(key_bytes.clone()));
                        true
                    }
                    Some(bucket) => match bucket {
                        KeyBytesBucket::Single(existing_key) => {
                            if existing_key == key_bytes {
                                return false;
                            }
                            let existing = existing_key.clone();
                            *bucket = KeyBytesBucket::Multiple(vec![existing, key_bytes.clone()]);
                            true
                        }
                        KeyBytesBucket::Multiple(existing_keys) => {
                            if existing_keys.iter().any(|k| k == key_bytes) {
                                return false;
                            }
                            existing_keys.push(key_bytes.clone());
                            true
                        }
                    },
                }
            }
        }
    }

    /// Clear removes all entries from the deduplication set, retaining capacity
    /// for reuse.
    pub fn clear(&mut self) {
        if let Some(ref mut partition_keys) = self.partition_keys {
            partition_keys.clear();
        }
        if let Some(ref mut key_bytes_map) = self.key_bytes_map {
            key_bytes_map.clear();
        }
    }

    /// Resets this deduper to match the *current state* of `other`, while
    /// attempting to reuse existing allocations.
    ///
    /// This is a hot-path utility used by `SearchSet` to probe whether a
    /// partially sorted prefix has enough unique results without mutating the
    /// main deduper that tracks already-returned keys across repeated `pop_*`
    /// calls.
    pub(crate) fn reset_from(&mut self, other: &ChildKeyDeDup) {
        // The KeyBytes map keys are derived from `seed` and `hash_key_bytes`.
        // Keep them consistent with `other`, otherwise lookups would miss and
        // de-duplication would silently break.
        self.initial_capacity = other.initial_capacity;
        self.seed = other.seed;
        self.hash_key_bytes = other.hash_key_bytes;

        match other.partition_keys.as_ref() {
            Some(src) => {
                let dst = self
                    .partition_keys
                    .get_or_insert_with(|| HashSet::with_capacity(src.len()));
                dst.clear();
                dst.reserve(src.len());
                dst.extend(src.iter().copied());
            }
            None => {
                if let Some(dst) = self.partition_keys.as_mut() {
                    dst.clear();
                }
            }
        }

        match other.key_bytes_map.as_ref() {
            Some(src) => {
                let dst = self
                    .key_bytes_map
                    .get_or_insert_with(|| HashMap::with_capacity(src.len()));
                dst.clear();
                dst.reserve(src.len());
                dst.extend(src.iter().map(|(k, v)| (*k, v.clone())));
            }
            None => {
                if let Some(dst) = self.key_bytes_map.as_mut() {
                    dst.clear();
                }
            }
        }
    }

    /// defaultHashKeyBytes is the default implementation of hashKeyBytes.
    /// The seed is mixed into the hash input, similar to Go's maphash.Seed.
    fn default_hash_key_bytes(key: &KeyBytes, seed: u64) -> u64 {
        use std::collections::hash_map::DefaultHasher;

        let mut hasher = DefaultHasher::new();
        seed.hash(&mut hasher);
        key.hash(&mut hasher);
        hasher.finish()
    }

    /// make_seed creates a pseudo-random seed for the hash function.
    fn make_seed() -> u64 {
        use std::time::{SystemTime, UNIX_EPOCH};

        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0)
    }

    #[cfg(test)]
    /// Set a custom hash function (primarily for testing).
    pub fn set_hash_func(&mut self, hash_func: HashKeyFunc) {
        self.hash_key_bytes = hash_func;
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    #[test]
    fn test_child_key_dedup_add_partition_key() {
        let mut dd = ChildKeyDeDup::new(10);

        // Add a new PartitionKey.
        let key = ChildKey::PartitionKey(123);
        let added = dd.try_add(&key);
        assert!(added);
        assert_eq!(1, dd.count());

        // Try to add the same key again (should be a duplicate).
        let added = dd.try_add(&key);
        assert!(!added);
        assert_eq!(1, dd.count());

        // Add a different PartitionKey.
        let other_key = ChildKey::PartitionKey(456);
        let added = dd.try_add(&other_key);
        assert!(added);
        assert_eq!(2, dd.count());
    }

    #[test]
    fn test_child_key_dedup_add_key_bytes() {
        let mut dd = ChildKeyDeDup::new(10);

        // Add a new KeyBytes.
        let key1 = ChildKey::VectorKey(Bytes::from_static(b"key1"));
        let added = dd.try_add(&key1);
        assert!(added);
        assert_eq!(1, dd.count());

        // Try to add the same key again (should be a duplicate).
        let added = dd.try_add(&key1);
        assert!(!added);
        assert_eq!(1, dd.count());

        // Add a different KeyBytes.
        let key2 = ChildKey::VectorKey(Bytes::from_static(b"key2"));
        let added = dd.try_add(&key2);
        assert!(added);
        assert_eq!(2, dd.count());

        // Verify that both keys are properly stored by checking for duplicates.
        let key1_dup = ChildKey::VectorKey(Bytes::from_static(b"key1"));
        let added = dd.try_add(&key1_dup);
        assert!(!added, "Key1 should be detected as duplicate.");
        let key2_dup = ChildKey::VectorKey(Bytes::from_static(b"key2"));
        let added = dd.try_add(&key2_dup);
        assert!(!added, "Key2 should be detected as duplicate.");
    }

    #[test]
    fn test_child_key_dedup_clear() {
        let mut dd = ChildKeyDeDup::new(10);

        // Add a mix of keys.
        let key = ChildKey::PartitionKey(123);
        let vec_key = ChildKey::VectorKey(Bytes::from_static(b"key1"));
        assert!(dd.try_add(&key));
        assert!(dd.try_add(&vec_key));
        assert_eq!(2, dd.count());

        // Clear the deduplicator.
        dd.clear();

        // Verify keys were cleared.
        assert_eq!(0, dd.count());
        assert!(dd.try_add(&key));
        assert!(dd.try_add(&vec_key));
    }

    #[test]
    fn test_child_key_dedup_reset_from_copies_seed_and_state() {
        let mut baseline = ChildKeyDeDup::new(10);
        let pk = ChildKey::PartitionKey(42);
        let vk1 = ChildKey::VectorKey(Bytes::from_static(b"k1"));
        let vk2 = ChildKey::VectorKey(Bytes::from_static(b"k2"));
        assert!(baseline.try_add(&pk));
        assert!(baseline.try_add(&vk1));
        assert!(baseline.try_add(&vk2));

        let mut probe = ChildKeyDeDup::new(1);
        probe.reset_from(&baseline);
        assert_eq!(baseline.count(), probe.count());

        assert!(!probe.try_add(&pk));
        assert!(!probe.try_add(&vk1));
        assert!(!probe.try_add(&vk2));

        let new_vk = ChildKey::VectorKey(Bytes::from_static(b"k3"));
        assert!(probe.try_add(&new_vk));
    }

    // Custom hash function for testing that forces collisions.
    fn collision_hash_func(key: &KeyBytes, seed: u64) -> u64 {
        use std::collections::hash_map::DefaultHasher;

        let mut hasher = DefaultHasher::new();
        seed.hash(&mut hasher);
        key.hash(&mut hasher);
        // Use only the lower bits to force collisions
        hasher.finish() % 10
    }

    #[test]
    fn test_child_key_dedup_handles_hash_collisions() {
        // This test simulates a scenario with many keys and heavy hash
        // collisions. The deduper should remain correct and should not panic.

        let mut dd = ChildKeyDeDup::new(100);
        dd.set_hash_func(collision_hash_func);

        // Create 50 keys, which have guaranteed collisions with only 10 possible
        // hash values.
        const NUM_KEYS: usize = 50;
        let mut keys = Vec::with_capacity(NUM_KEYS);
        for i in 0..NUM_KEYS {
            keys.push(Bytes::from(format!("test-key-{}", i).into_bytes()));
        }

        // Add all keys.
        for key in &keys {
            let child_key = ChildKey::VectorKey(key.clone());
            assert!(dd.try_add(&child_key));
        }
        assert_eq!(NUM_KEYS, dd.count());

        // Verify all keys are findable.
        for key in &keys {
            let child_key = ChildKey::VectorKey(key.clone());
            assert!(!dd.try_add(&child_key));
        }
    }
}
