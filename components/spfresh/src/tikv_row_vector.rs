// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Helpers for working with original vectors stored in TiKV table rows.
//!
//! SPFresh leaf partitions store quantized payloads. Exact distances and
//! centroid computations sometimes need the uncompressed vector stored in the
//! base table row. TiDB stores vector values as a `VECTOR_FLOAT32_FLAG` datum
//! whose payload is:
//! `len:u32 (little-endian) || f32[len] bytes (little-endian)`.

use api_version::ApiV2;
use tidb_query_datatype::codec::table::encode_row_key_prefix;

use crate::{Vector, childkey::ChildKey, kvstore::KvStore};

const MAX_KEYS_PER_BATCH: usize = 256;

/// Returns the full table record row-key prefix for ApiV2:
/// `txn_keyspace_prefix(keyspace_id) || encode_row_key_prefix(table_id)`.
pub fn encode_table_row_key_prefix(keyspace_id: u32, table_id: i64) -> Vec<u8> {
    let mut prefix = ApiV2::get_txn_keyspace_prefix(keyspace_id);
    // `encode_row_key_prefix` returns `TABLE_PREFIX || table_id ||
    // RECORD_PREFIX_SEP`.
    prefix.extend_from_slice(encode_row_key_prefix(table_id).as_slice());
    prefix
}

/// Validates a handle value intended to represent a TiDB row key suffix.
///
/// SPFresh stores leaf handles as **row-key suffix bytes** (i.e. the bytes
/// after `row_prefix`). Full row keys are not accepted.
pub fn validate_handle_bytes(row_prefix: &[u8], handle: &[u8]) -> Result<(), String> {
    if handle.starts_with(row_prefix) {
        return Err("handle bytes must be row-key suffix bytes".to_string());
    }
    Ok(())
}

/// Reads base-table vectors from TiKV and decodes them into owned [`Vector`]
/// values.
///
/// `child_keys` must contain [`ChildKey::VectorKey`] entries. The returned
/// vectors preserve the input ordering.
///
/// This helper reads at the **current** TiKV timestamp. Callers that require a
/// snapshot consistent with other reads should prefer
/// [`batch_get_original_vectors_at_ts`].
pub async fn batch_get_original_vectors(
    kv_store: &KvStore,
    table_row_key_prefix: &[u8],
    vector_column_id: i64,
    expected_dims: usize,
    child_keys: &[ChildKey],
) -> Result<Vec<Vector>, String> {
    let read_ts = kv_store
        .current_timestamp()
        .await
        .map_err(|e| format!("current_timestamp: {e}"))?;
    batch_get_original_vectors_at_ts(
        kv_store,
        read_ts,
        table_row_key_prefix,
        vector_column_id,
        expected_dims,
        child_keys,
    )
    .await
}

/// Reads base-table vectors from TiKV at `read_ts` and decodes them into owned
/// [`Vector`] values.
///
/// `child_keys` must contain [`ChildKey::VectorKey`] entries. The returned
/// vectors preserve the input ordering.
pub async fn batch_get_original_vectors_at_ts(
    kv_store: &KvStore,
    read_ts: tikv_client::Timestamp,
    table_row_key_prefix: &[u8],
    vector_column_id: i64,
    expected_dims: usize,
    child_keys: &[ChildKey],
) -> Result<Vec<Vector>, String> {
    use std::collections::HashMap;

    use tikv_client::Key;

    if vector_column_id == 0 {
        return Err("vector_column_id is unset; cannot fetch original vectors".to_string());
    }

    let mut snapshot = kv_store
        .begin_snapshot(read_ts)
        .await
        .map_err(|e| format!("begin_snapshot: {e}"))?;

    let mut row_values: Vec<Option<Vec<u8>>> = vec![None; child_keys.len()];
    for (batch_idx, batch_keys) in child_keys.chunks(MAX_KEYS_PER_BATCH).enumerate() {
        let base_idx = batch_idx * MAX_KEYS_PER_BATCH;
        let mut handle_to_idx: HashMap<&[u8], usize> = HashMap::with_capacity(batch_keys.len());
        let mut keys: Vec<Key> = Vec::with_capacity(batch_keys.len());

        for (offset, child_key) in batch_keys.iter().enumerate() {
            let ChildKey::VectorKey(handle) = child_key else {
                return Err("expected vector child keys when fetching original vectors".to_string());
            };

            validate_handle_bytes(table_row_key_prefix, handle.as_ref())?;
            handle_to_idx.insert(handle.as_ref(), base_idx + offset);

            let mut key_bytes = Vec::with_capacity(table_row_key_prefix.len() + handle.len());
            key_bytes.extend_from_slice(table_row_key_prefix);
            key_bytes.extend_from_slice(handle.as_ref());
            keys.push(key_bytes.into());
        }

        let pairs = snapshot
            .batch_get(keys)
            .await
            .map_err(|e| format!("batch_get: {e}"))?;
        for tikv_client::KvPair(k, v) in pairs {
            let key_bytes: &[u8] = (&k).into();
            let Some(suffix) = key_bytes.strip_prefix(table_row_key_prefix) else {
                continue;
            };
            if let Some(&idx) = handle_to_idx.get(suffix) {
                row_values[idx] = Some(v);
            }
        }
    }

    let mut out = Vec::with_capacity(child_keys.len());
    for (idx, row_value_opt) in row_values.into_iter().enumerate() {
        let row_value = row_value_opt
            .ok_or_else(|| format!("base-table row missing for child key at idx {}", idx))?;

        let payload = extract_vector_payload(&row_value, vector_column_id)?;
        let payload = payload.ok_or_else(|| {
            format!(
                "base-table vector column missing for child key at idx {}",
                idx
            )
        })?;

        let vec = decode_vector_payload_owned(payload)?;
        if vec.len() != expected_dims {
            return Err(format!(
                "base-table vector dims mismatch at idx {}: expected {}, got {}",
                idx,
                expected_dims,
                vec.len()
            ));
        }
        out.push(Vector::from(vec));
    }

    Ok(out)
}

/// Borrowed view of a decoded TiDB `VECTOR_FLOAT32` payload.
#[derive(Debug, Clone, Copy)]
pub struct DecodedVectorPayload<'a> {
    /// Number of elements in the vector.
    pub len: usize,
    /// Aligned view over the decoded f32 values (if available).
    pub aligned: Option<&'a [f32]>,
    /// Raw (little-endian) f32 bytes backing the decoded values.
    pub data_bytes: &'a [u8],
}

/// Decodes a TiDB vector payload (without the datum flag) into a borrowed view.
pub fn decode_vector_payload(payload: &[u8]) -> Result<DecodedVectorPayload<'_>, String> {
    if !cfg!(target_endian = "little") {
        return Err("vector payload decode requires little-endian host".to_string());
    }

    if payload.len() < 4 {
        return Err("vector payload too short".to_string());
    }

    let len = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]) as usize;
    let data_size = len
        .checked_mul(4)
        .ok_or_else(|| "vector payload length overflow".to_string())?;
    let end = 4usize
        .checked_add(data_size)
        .ok_or_else(|| "vector payload length overflow".to_string())?;
    let data_bytes = payload
        .get(4..end)
        .ok_or_else(|| "vector payload truncated".to_string())?;

    let aligned = {
        let align = std::mem::align_of::<f32>();
        let ptr = data_bytes.as_ptr();
        if ptr.align_offset(align) == 0 {
            // Safety: we checked alignment and `data_bytes` is sized to a
            // multiple of `size_of::<f32>()`.
            Some(unsafe { std::slice::from_raw_parts(ptr as *const f32, len) })
        } else {
            None
        }
    };

    Ok(DecodedVectorPayload {
        len,
        aligned,
        data_bytes,
    })
}

/// Decodes a TiDB vector payload (without the datum flag) into owned `f32`
/// values.
pub fn decode_vector_payload_owned(payload: &[u8]) -> Result<Vec<f32>, String> {
    let decoded = decode_vector_payload(payload)?;
    if let Some(aligned) = decoded.aligned {
        return Ok(aligned.to_vec());
    }

    let mut out = Vec::with_capacity(decoded.len);
    for chunk in decoded.data_bytes.chunks_exact(4) {
        let x = f32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
        if !x.is_finite() {
            return Err("vector payload contains non-finite values".to_string());
        }
        out.push(x);
    }
    Ok(out)
}

/// Extracts the TiDB vector payload bytes for `vector_column_id` from an owned
/// row value.
///
/// Returns `Ok(None)` when the row or the vector column is missing (or nil).
pub fn extract_vector_payload(
    row_value: &[u8],
    vector_column_id: i64,
) -> Result<Option<&[u8]>, String> {
    use tidb_query_datatype::codec::{
        datum::{self, DatumDecoder},
        row::v2::{CODEC_VERSION, RowSlice},
    };

    if row_value.is_empty() || (row_value.len() == 1 && row_value[0] == datum::NIL_FLAG) {
        return Ok(None);
    }

    if row_value[0] == CODEC_VERSION {
        let row = RowSlice::from_bytes(row_value).map_err(|e| format!("decode row v2: {e:?}"))?;
        let Some((start, end)) = row
            .search_in_non_null_ids(vector_column_id)
            .map_err(|e| format!("extract vector column from row v2: {e:?}"))?
        else {
            return Ok(None);
        };

        let origin_ptr = row_value.as_ptr() as usize;
        let values = row.values();
        let values_ptr = values.as_ptr() as usize;
        let values_offset = values_ptr
            .checked_sub(origin_ptr)
            .ok_or_else(|| "row v2 values pointer out of bounds".to_string())?;
        let begin = values_offset
            .checked_add(start)
            .ok_or_else(|| "row v2 vector offset overflow".to_string())?;
        let end = values_offset
            .checked_add(end)
            .ok_or_else(|| "row v2 vector offset overflow".to_string())?;
        return row_value
            .get(begin..end)
            .map(Some)
            .ok_or_else(|| "row v2 vector value out of bounds".to_string());
    }

    // row v1: (col_id datum, value datum) pairs.
    let mut buf = row_value;
    while !buf.is_empty() {
        let (id_datum, rem) = datum::split_datum(buf, false)
            .map_err(|e| format!("decode row v1 column id: {e:?}"))?;
        let mut id_buf = id_datum;
        let id = id_buf
            .read_datum()
            .map_err(|e| format!("decode row v1 column id datum: {e:?}"))?
            .i64();

        let (val_datum, rem2) = datum::split_datum(rem, false)
            .map_err(|e| format!("decode row v1 column value: {e:?}"))?;
        if id == vector_column_id {
            let Some((&flag, payload)) = val_datum.split_first() else {
                return Err("row v1 vector datum is empty".to_string());
            };
            if flag == datum::VECTOR_FLOAT32_FLAG {
                return Ok(Some(payload));
            }
            if flag == datum::NIL_FLAG {
                return Ok(None);
            }
            return Err(format!("unexpected datum flag for vector column: {flag}"));
        }
        buf = rem2;
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_validate_handle_bytes_rejects_full_row_key() {
        let row_prefix = encode_table_row_key_prefix(1, 42);
        let mut full = row_prefix.clone();
        full.extend_from_slice(b"handle");

        validate_handle_bytes(row_prefix.as_slice(), &full).unwrap_err();
    }

    #[test]
    fn test_validate_handle_bytes_accepts_suffix() {
        let row_prefix = encode_table_row_key_prefix(1, 42);
        validate_handle_bytes(row_prefix.as_slice(), b"suffix").unwrap();
    }
}
