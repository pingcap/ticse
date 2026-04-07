// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::convert::TryInto;

use bytes::Bytes;

use crate::{
    childkey::ChildKey,
    partition_meta::{PARTITION_KEY_LEN, PartitionKey},
    store_error::Error,
};

#[inline]
fn invalid_data_error(message: impl Into<String>) -> Error {
    Error::Other(Box::new(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        message.into(),
    )))
}

/// Decodes an interior-partition child key from an encoded vector key.
///
/// Vector key layout:
/// `[prefix][partition_key:u64][level:u32][child_partition_key:u64]`
pub(crate) fn decode_interior_child_key(
    key_bytes: &[u8],
    base_len: usize,
) -> Result<ChildKey, Error> {
    if key_bytes.len() < base_len {
        return Err(invalid_data_error(format!(
            "invalid vector key length: {}",
            key_bytes.len()
        )));
    }

    let key_suffix = &key_bytes[base_len..];
    // Interior-partition child keys are always fixed-width.
    if key_suffix.len() != PARTITION_KEY_LEN {
        return Err(invalid_data_error(format!(
            "invalid partition child key length: {}",
            key_suffix.len()
        )));
    }

    let child_partition_key = PartitionKey::from_be_bytes(
        key_suffix
            .try_into()
            .expect("key_suffix length checked above"),
    );
    Ok(ChildKey::PartitionKey(child_partition_key))
}

/// Decodes a leaf-partition child key from an encoded vector key.
///
/// Vector key layout:
/// `[prefix][partition_key:u64][level:u32][row_key_bytes...]`
///
/// Returns `(child_key, key_bytes_len)` so callers can account for the retained
/// encoded key bytes when estimating cache weights.
pub(crate) fn decode_leaf_child_key(
    key_bytes: Bytes,
    base_len: usize,
) -> Result<(ChildKey, usize), Error> {
    if key_bytes.len() < base_len {
        return Err(invalid_data_error(format!(
            "invalid vector key length: {}",
            key_bytes.len()
        )));
    }

    let key_len = key_bytes.len();
    let key_suffix = key_bytes.slice(base_len..);
    Ok((ChildKey::VectorKey(key_suffix), key_len))
}
