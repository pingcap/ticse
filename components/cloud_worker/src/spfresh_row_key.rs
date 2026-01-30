// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use api_version::{ApiV2, api_v2::KEYSPACE_PREFIX_LEN};
use bytes::Bytes;
use tidb_query_datatype::codec::table::{
    ID_LEN, RECORD_PREFIX_SEP, TABLE_PREFIX, encode_row_key_prefix,
};

/// Returns the full table record row-key prefix for ApiV2:
/// `txn_keyspace_prefix(keyspace_id) || encode_row_key_prefix(table_id)`.
pub(crate) fn encode_table_row_key_prefix(keyspace_id: u32, table_id: i64) -> Vec<u8> {
    let mut prefix = ApiV2::get_txn_keyspace_prefix(keyspace_id);
    // `encode_row_key_prefix` returns `TABLE_PREFIX || table_id ||
    // RECORD_PREFIX_SEP`.
    prefix.extend_from_slice(encode_row_key_prefix(table_id).as_slice());
    prefix
}

/// Validates a vector-load handle.
///
/// The handle is allowed to be:
/// - row-key suffix (recommended), or
/// - full row key that starts with `row_prefix` (it will be stripped before
///   writing).
///
/// To avoid accidentally storing a full row key from another table/keyspace, we
/// reject handles that look like a full ApiV2 row key but do not match
/// `row_prefix`.
pub(crate) fn validate_handle_bytes(row_prefix: &[u8], handle: &[u8]) -> Result<(), String> {
    if handle.starts_with(row_prefix) {
        return Ok(());
    }
    if looks_like_full_row_key(handle) {
        return Err("handle_bytes is a full row key but does not match this table".to_string());
    }
    Ok(())
}

/// Normalizes a vector-load handle into the row-key suffix representation.
pub(crate) fn normalize_handle_bytes(row_prefix: &[u8], handle: Bytes) -> Result<Bytes, String> {
    if handle.starts_with(row_prefix) {
        return Ok(handle.slice(row_prefix.len()..));
    }
    if looks_like_full_row_key(handle.as_ref()) {
        return Err("handle_bytes is a full row key but does not match this table".to_string());
    }
    Ok(handle)
}

fn looks_like_full_row_key(key: &[u8]) -> bool {
    // ApiV2 txn keyspace prefix is 4 bytes: `x<3-byte keyspace id>`.
    // TiDB table record prefix is: `t<table_id>_r`.
    let min_len = KEYSPACE_PREFIX_LEN + TABLE_PREFIX.len() + ID_LEN + RECORD_PREFIX_SEP.len();
    if key.len() < min_len {
        return false;
    }
    if key[0] != api_version::api_v2::TXN_KEY_PREFIX {
        return false;
    }
    if key[KEYSPACE_PREFIX_LEN] != TABLE_PREFIX[0] {
        return false;
    }
    let sep_offset = KEYSPACE_PREFIX_LEN + TABLE_PREFIX.len() + ID_LEN;
    key.get(sep_offset..sep_offset + RECORD_PREFIX_SEP.len()) == Some(RECORD_PREFIX_SEP)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_normalize_handle_bytes_strips_matching_row_prefix() {
        let row_prefix = encode_table_row_key_prefix(1, 42);
        let mut full = row_prefix.clone();
        full.extend_from_slice(b"handle");

        let normalized = normalize_handle_bytes(row_prefix.as_slice(), Bytes::from(full)).unwrap();
        assert_eq!(normalized.as_ref(), b"handle");
    }

    #[test]
    fn test_normalize_handle_bytes_rejects_other_table_full_row_key() {
        let row_prefix = encode_table_row_key_prefix(1, 42);
        let other_prefix = encode_table_row_key_prefix(1, 43);
        let mut full = other_prefix;
        full.extend_from_slice(b"handle");

        let err = normalize_handle_bytes(row_prefix.as_slice(), Bytes::from(full))
            .err()
            .unwrap();
        assert!(err.contains("does not match"));
    }

    #[test]
    fn test_normalize_handle_bytes_accepts_suffix() {
        let row_prefix = encode_table_row_key_prefix(1, 42);
        let normalized =
            normalize_handle_bytes(row_prefix.as_slice(), Bytes::from_static(b"suffix")).unwrap();
        assert_eq!(normalized.as_ref(), b"suffix");
    }
}
