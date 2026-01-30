// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::cmp::Ordering;

use crate::{
    partition::KeyBytes,
    partition_meta::PartitionKey,
    store_error::{Error, Result},
};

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

    /// Returns the partition key for the [`ChildKey::PartitionKey`] variant.
    ///
    /// Returns an error when called on a [`ChildKey::VectorKey`].
    pub fn to_partition_key(&self) -> Result<PartitionKey> {
        match self {
            ChildKey::PartitionKey(pk) => Ok(*pk),
            ChildKey::VectorKey(_) => Err(Error::Other(Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "expected partition child key",
            )))),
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

    /// Returns a canonical, self-describing byte representation.
    ///
    /// This encoding is **variant-tagged**:
    /// - `0x00 || partition_key_be_bytes` for [`ChildKey::PartitionKey`]
    /// - `0x01 || raw_key_bytes` for [`ChildKey::VectorKey`]
    ///
    /// It is suitable for hashing and preserves the ordering of
    /// [`Self::compare`].
    pub fn as_bytes(&self) -> Vec<u8> {
        // This method allocates; keep it out of hot paths. For storage encoding
        // see `crate::encoding::encode_vector_key` which uses an external
        // schema (partition level determines how to interpret the suffix).
        let mut buf = Vec::with_capacity(1 + self.size());
        match self {
            ChildKey::PartitionKey(num) => {
                buf.push(0);
                buf.extend_from_slice(&num.to_be_bytes());
            }
            ChildKey::VectorKey(bytes) => {
                buf.push(1);
                buf.extend_from_slice(bytes.as_ref());
            }
        }
        buf
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    #[test]
    fn test_partition_key_accessor() {
        let pk = ChildKey::PartitionKey(42);
        assert_eq!(pk.to_partition_key().unwrap(), 42);

        let vk = ChildKey::VectorKey(Bytes::from_static(b"a"));
        vk.to_partition_key().unwrap_err();
    }

    #[test]
    fn test_as_bytes_is_self_describing_and_ordering_preserving() {
        let pk1 = ChildKey::PartitionKey(1);
        let pk2 = ChildKey::PartitionKey(2);
        assert_eq!(pk1.compare(&pk2), pk1.as_bytes().cmp(&pk2.as_bytes()));

        let vk1 = ChildKey::VectorKey(Bytes::from_static(b"a"));
        let vk2 = ChildKey::VectorKey(Bytes::from_static(b"b"));
        assert_eq!(vk1.compare(&vk2), vk1.as_bytes().cmp(&vk2.as_bytes()));

        // The tag ensures no collision between variants, even when the payload
        // bytes match.
        let pk_payload = 0x0a0b_0c0d_0e0f_1011u64;
        let pk = ChildKey::PartitionKey(pk_payload);
        let vk_same_payload =
            ChildKey::VectorKey(Bytes::copy_from_slice(&pk_payload.to_be_bytes()));
        assert_ne!(pk.as_bytes(), vk_same_payload.as_bytes());
        assert_eq!(
            pk.compare(&vk_same_payload),
            pk.as_bytes().cmp(&vk_same_payload.as_bytes())
        );
    }
}
