// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::cmp::Ordering;

use crate::{partition::KeyBytes, partition_meta::PartitionKey};

/// ChildKey represents either a partition key or a vector key (handle).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ChildKey {
    /// Points to another partition (interior node in the routing tree).
    PartitionKey(PartitionKey),
    /// Points to a vector payload (leaf node).
    VectorKey(KeyBytes),
}

impl ChildKey {
    /// Compare returns an ordering comparing two child keys.
    pub fn compare(&self, other: &ChildKey) -> Ordering {
        match (self, other) {
            (ChildKey::PartitionKey(a), ChildKey::PartitionKey(b)) => a.cmp(b),
            (ChildKey::VectorKey(a), ChildKey::VectorKey(b)) => a.as_ref().cmp(b.as_ref()),
            (ChildKey::PartitionKey(_), ChildKey::VectorKey(_)) => Ordering::Less,
            (ChildKey::VectorKey(_), ChildKey::PartitionKey(_)) => Ordering::Greater,
        }
    }

    /// Returns the key bytes for VectorKey variant, or None for Partition
    /// variant.
    pub fn key_bytes(&self) -> Option<&[u8]> {
        match self {
            ChildKey::VectorKey(bytes) => Some(bytes.as_ref()),
            ChildKey::PartitionKey(_) => None,
        }
    }

    /// Returns the encoded size of this key in bytes.
    pub fn size(&self) -> usize {
        match self {
            ChildKey::PartitionKey(_) => 8, // u64 size
            ChildKey::VectorKey(bytes) => bytes.len(),
        }
    }

    /// Returns a byte representation suitable for storage or hashing.
    pub fn as_bytes(&self) -> Vec<u8> {
        match self {
            ChildKey::PartitionKey(num) => num.to_be_bytes().to_vec(),
            ChildKey::VectorKey(bytes) => bytes.to_vec(),
        }
    }
}
