// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::convert::TryInto;
// Vector indexes are encoded as shown below.
//
// Partition metadata is stored as multiple fixed-length "item" keys per
// partition. This isolates frequently updated fields (e.g. hints) from the
// split/merge state record and the (large) immutable centroid blob.
//
// Partition metadata item key:
// ┌────────────┬────────────┬───────┬──────┐
// │Index Prefix│PartitionKey│Level 0│ Item │
// └────────────┴────────────┴───────┴──────┘
//
// Where `Level 0` is `INVALID_LEVEL` (used as a metadata marker) and `Item`
// (u8) selects which metadata value is stored:
// - Item=0 (state): level:u32 | state:u32 | target1:u64 | target2:u64 | source:u64 |
//   timestamp_nanos:u64
// - Item=1 (centroid): centroid_len:u32 | centroid_f32_bytes...
// - Item=2 (hints): data_version:u64 | count_hint:u32 | reserved:u32
//
// Note: there is intentionally no legacy metadata key
// `[index_prefix][partition_key:u64][level=0]` because it would be a prefix of
// the item keys. TiKV split logic does not support one KV key being a prefix of
// another.
//
// Vector KV Key (interior, non-leaf partition):
// ┌────────────┬────────────┬─────┬──────────────────┐
// │Index Prefix│PartitionKey│Level│Child PartitionKey│
// └────────────┴────────────┴─────┴──────────────────┘
// Vector KV Key (leaf partition):
// ┌────────────┬────────────┬─────┬──────────┐
// │Index Prefix│PartitionKey│Level│PrimaryKey│
// └────────────┴────────────┴─────┴──────────┘
// Vector KV Value:
// - Interior partitions: encoded `f32` bytes (centroid in storage/ROT space).
// - Leaf partitions: encoded leaf payload in storage/ROT space.
//   - Current format is SPFresh RaBitQ7 (see `quantize::rabitq`).
use std::time::{Duration, UNIX_EPOCH};

use api_version::{ApiV2, api_v2::KEYSPACE_PREFIX_LEN};
use bytes::{Buf, BufMut, Bytes};
use tidb_query_datatype::codec::table::{
    ID_LEN, INDEX_PREFIX_SEP, SEP_LEN, TABLE_PREFIX, TABLE_PREFIX_KEY_LEN,
};
use tikv_util::codec::number::NumberEncoder;

use crate::{
    Vector, VectorRef,
    childkey::ChildKey,
    index_meta::IndexMetaItem,
    partition_meta::{
        INVALID_LEVEL, LEAF_LEVEL, LEVEL_LEN, Level, PARTITION_KEY_LEN, PartitionKey,
        PartitionState, PartitionStateDetails,
    },
    txn::{AppliedBaseTs, IncrementalOwnerLease, IndexState},
};

/// Identifies which partition metadata item is stored under
/// [`encode_partition_meta_item_key`].
///
/// Partition metadata items are stored as multiple fixed-length keys per
/// partition to isolate frequently updated fields (e.g. hints) from the
/// split/merge state machine record and the (large) immutable centroid blob.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum PartitionMetaItem {
    /// Authoritative split/merge state record, also used as the lock/CAS key.
    State = 0,
    /// Immutable centroid bytes (written once at partition creation).
    Centroid = 1,
    /// Frequently updated hints (`data_version`, `count_hint`).
    Hints = 2,
}

/// Encodes a vector key for the given partition, child key, and level.
pub fn encode_vector_key(
    index_prefix: &[u8],
    partition_key: PartitionKey,
    childkey: &ChildKey,
    level: Level,
) -> Vec<u8> {
    let mut key =
        Vec::with_capacity(index_prefix.len() + PARTITION_KEY_LEN + LEVEL_LEN + childkey.size());
    key.extend_from_slice(index_prefix);
    key.encode_u64(partition_key).unwrap();
    key.encode_u32(level).unwrap();
    match childkey {
        ChildKey::PartitionKey(pk) => key.extend_from_slice(&pk.to_be_bytes()),
        ChildKey::VectorKey(bytes) => key.extend_from_slice(bytes.as_ref()),
    }
    key
}

/// Encodes the start key for vector keys of a given partition.
pub fn encode_start_vector_key(index_prefix: &[u8], partition_key: PartitionKey) -> Vec<u8> {
    let mut key = Vec::with_capacity(index_prefix.len() + PARTITION_KEY_LEN + LEVEL_LEN);
    key.extend_from_slice(index_prefix);
    key.encode_u64(partition_key).unwrap();
    key.encode_u32(LEAF_LEVEL).unwrap();
    key
}

/// Encodes the prefix for vector keys of a given partition and level.
pub fn encode_prefix_vector_key(
    index_prefix: &[u8],
    partition_key: PartitionKey,
    level: Level,
) -> Vec<u8> {
    let mut key = Vec::with_capacity(index_prefix.len() + PARTITION_KEY_LEN + LEVEL_LEN);
    key.extend_from_slice(index_prefix);
    key.encode_u64(partition_key).unwrap();
    key.encode_u32(level).unwrap();
    key
}

/// Encodes the end key for vector keys of a given partition.
pub fn encode_end_vector_key(index_prefix: &[u8], partition_key: PartitionKey) -> Vec<u8> {
    let mut key = Vec::with_capacity(index_prefix.len() + PARTITION_KEY_LEN);
    key.extend_from_slice(index_prefix);
    key.encode_u64(partition_key + 1).unwrap();
    key
}

/// Encodes the partition metadata item key for the given partition and item.
pub fn encode_partition_meta_item_key(
    index_prefix: &[u8],
    partition_key: PartitionKey,
    item: PartitionMetaItem,
) -> Vec<u8> {
    let mut key = Vec::with_capacity(
        index_prefix.len() + PARTITION_KEY_LEN + LEVEL_LEN + std::mem::size_of::<u8>(),
    );
    key.extend_from_slice(index_prefix);
    key.encode_u64(partition_key).unwrap();
    key.encode_u32(INVALID_LEVEL).unwrap();
    key.push(item as u8);
    key
}

/// Encodes the index metadata key for the given item.
pub fn encode_index_metadata_key(index_prefix: &[u8], item: IndexMetaItem) -> Vec<u8> {
    let mut key = Vec::with_capacity(index_prefix.len() + PARTITION_KEY_LEN + LEVEL_LEN);
    key.extend_from_slice(index_prefix);
    key.encode_u64(0).unwrap();
    key.encode_u32(item as u32).unwrap();
    key
}

/// Encodes the applied-base-timestamp metadata value.
pub fn encode_applied_base_ts_value(applied_base_ts: AppliedBaseTs) -> Vec<u8> {
    applied_base_ts.0.to_be_bytes().to_vec()
}

/// Decodes the applied-base-timestamp metadata value.
pub fn decode_applied_base_ts_value(data: &[u8]) -> anyhow::Result<AppliedBaseTs> {
    if data.len() != std::mem::size_of::<u64>() {
        anyhow::bail!(
            "applied base ts value must be {} bytes, got {}",
            std::mem::size_of::<u64>(),
            data.len()
        );
    }

    let bytes: [u8; std::mem::size_of::<u64>()] = data.try_into().expect("length checked above");
    Ok(AppliedBaseTs(u64::from_be_bytes(bytes)))
}

/// Encodes the index-state metadata value.
pub fn encode_index_state_value(index_state: IndexState) -> Vec<u8> {
    (index_state as u32).to_be_bytes().to_vec()
}

/// Decodes the index-state metadata value.
pub fn decode_index_state_value(data: &[u8]) -> anyhow::Result<IndexState> {
    if data.len() != std::mem::size_of::<u32>() {
        anyhow::bail!(
            "index state value must be {} bytes, got {}",
            std::mem::size_of::<u32>(),
            data.len()
        );
    }

    let bytes: [u8; std::mem::size_of::<u32>()] = data.try_into().expect("length checked above");
    let raw = u32::from_be_bytes(bytes);
    IndexState::from_u32(raw).ok_or_else(|| anyhow::anyhow!("unknown index state {}", raw))
}

/// Encodes the incremental-owner-lease metadata value.
pub fn encode_incremental_owner_lease_value(
    incremental_owner_lease: IncrementalOwnerLease,
) -> Vec<u8> {
    let mut value = Vec::with_capacity(std::mem::size_of::<u64>() * 2);
    value.extend_from_slice(&incremental_owner_lease.owner_id.to_be_bytes());
    value.extend_from_slice(&incremental_owner_lease.lease_expire_ts.to_be_bytes());
    value
}

/// Decodes the incremental-owner-lease metadata value.
pub fn decode_incremental_owner_lease_value(data: &[u8]) -> anyhow::Result<IncrementalOwnerLease> {
    if data.len() != std::mem::size_of::<u64>() * 2 {
        anyhow::bail!(
            "incremental owner lease value must be {} bytes, got {}",
            std::mem::size_of::<u64>() * 2,
            data.len()
        );
    }

    let owner_id = u64::from_be_bytes(
        data[..std::mem::size_of::<u64>()]
            .try_into()
            .expect("length checked above"),
    );
    let lease_expire_ts = u64::from_be_bytes(
        data[std::mem::size_of::<u64>()..]
            .try_into()
            .expect("length checked above"),
    );
    Ok(IncrementalOwnerLease {
        owner_id,
        lease_expire_ts,
    })
}

/// Encodes the partition state metadata value (`PartitionMetaItem::State`).
pub fn encode_partition_state_value(
    level: Level,
    state_details: &PartitionStateDetails,
) -> Vec<u8> {
    // Layout:
    // level:u32 | state:u32 | target1:u64 | target2:u64 | source:u64 |
    // timestamp_nanos:u64
    let mut value = Vec::with_capacity(LEVEL_LEN + 4 + PARTITION_KEY_LEN * 3 + 8);
    value.encode_u32(level).unwrap();
    value.encode_u32(state_details.state as u32).unwrap();
    value.encode_u64(state_details.target1).unwrap();
    value.encode_u64(state_details.target2).unwrap();
    value.encode_u64(state_details.source).unwrap();
    let timestamp_nanos = match state_details.timestamp.duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_nanos().min(u64::MAX as u128) as u64,
        // `SystemTime` can be before `UNIX_EPOCH` (e.g. manual timestamps or
        // clock skew). For storage, clamp to epoch rather than panicking.
        Err(_) => 0,
    };
    value.encode_u64(timestamp_nanos).unwrap();
    value
}

/// Decodes the partition state metadata value (`PartitionMetaItem::State`).
pub fn decode_partition_state_value(data: &[u8]) -> anyhow::Result<(Level, PartitionStateDetails)> {
    let min_len = LEVEL_LEN + 4 + PARTITION_KEY_LEN * 3 + 8;
    if data.len() < min_len {
        anyhow::bail!(
            "partition state value too short: {} bytes (need at least {})",
            data.len(),
            min_len
        );
    }

    let mut buf = data;
    let level = buf.get_u32();
    let state = PartitionState::from_u32(buf.get_u32());
    let target1 = buf.get_u64();
    let target2 = buf.get_u64();
    let source = buf.get_u64();
    let timestamp_nanos = buf.get_u64();
    let timestamp = UNIX_EPOCH + Duration::from_nanos(timestamp_nanos);
    let state_details = PartitionStateDetails {
        state,
        target1,
        target2,
        source,
        timestamp,
    };
    Ok((level, state_details))
}

/// Encodes the partition centroid metadata value
/// (`PartitionMetaItem::Centroid`).
pub fn encode_partition_centroid_value(centroid: VectorRef<'_>) -> Vec<u8> {
    // Layout:
    // centroid_len:u32 | centroid_f32_bytes...
    let mut value = Vec::with_capacity(4 + centroid.len() * 4);
    value.encode_u32(centroid.len() as u32).unwrap();
    value.extend_from_slice(bytemuck::cast_slice(centroid.data()));
    value
}

/// Decodes the partition centroid metadata value
/// (`PartitionMetaItem::Centroid`).
pub fn decode_partition_centroid_value(data: &[u8]) -> anyhow::Result<Vector> {
    let min_len = 4;
    if data.len() < min_len {
        anyhow::bail!(
            "partition centroid value too short: {} bytes (need at least {})",
            data.len(),
            min_len
        );
    }

    let mut buf = data;
    let centroid_len = buf.get_u32() as usize;
    let centroid_bytes_len = centroid_len
        .checked_mul(4)
        .ok_or_else(|| anyhow::anyhow!("centroid length overflow"))?;
    if buf.len() < centroid_bytes_len {
        anyhow::bail!(
            "partition centroid value too short: have {} bytes, need {}",
            buf.len(),
            centroid_bytes_len
        );
    }
    let (centroid_bytes, _remainder) = buf.split_at(centroid_bytes_len);
    decode_vector_value(centroid_bytes)
}

/// Encodes the partition hints metadata value (`PartitionMetaItem::Hints`).
pub fn encode_partition_hints_value(data_version: u64, count_hint: u32) -> Vec<u8> {
    // Layout:
    // data_version:u64 | count_hint:u32 | reserved:u32
    let mut value = Vec::with_capacity(16);
    value.encode_u64(data_version).unwrap();
    value.encode_u32(count_hint).unwrap();
    value.encode_u32(0).unwrap();
    value
}

/// Decodes the partition hints metadata value (`PartitionMetaItem::Hints`).
pub fn decode_partition_hints_value(data: &[u8]) -> anyhow::Result<(u64, u32)> {
    const LEN: usize = 16;
    if data.len() < LEN {
        anyhow::bail!(
            "partition hints value too short: {} bytes (need at least {})",
            data.len(),
            LEN
        );
    }

    let mut buf = data;
    let data_version = buf.get_u64();
    let count_hint = buf.get_u32();
    // reserved:u32
    let _ = buf.get_u32();
    Ok((data_version, count_hint))
}

/// Encodes the index key prefix for the given keyspace, table, and index ID.
pub fn encode_index_key_prefix(keyspace_id: u32, table_id: i64, index_id: i64) -> Vec<u8> {
    let mut key = Vec::with_capacity(KEYSPACE_PREFIX_LEN + TABLE_PREFIX_KEY_LEN + SEP_LEN + ID_LEN);
    key.put(ApiV2::get_txn_keyspace_prefix(keyspace_id).as_slice());
    key.put(TABLE_PREFIX);
    key.encode_i64(table_id).unwrap();
    key.put(INDEX_PREFIX_SEP);
    key.encode_i64(index_id).unwrap();
    key
}

/// Encodes a raw `f32` vector value.
///
/// Leaf partitions persist quantized payloads (RaBitQ7 via
/// `quantize::rabitq`) instead of raw `f32` bytes. This helper is therefore
/// used for interior partition values (child centroids).
pub fn encode_vector_value(vec: VectorRef<'_>) -> Vec<u8> {
    bytemuck::cast_slice(vec.data()).to_vec()
}

/// Decodes a vector value from bytes.
pub fn decode_vector_value(data: &[u8]) -> anyhow::Result<Vector> {
    if data.len() % std::mem::size_of::<f32>() != 0 {
        anyhow::bail!(
            "vector value length {} not divisible by {}",
            data.len(),
            std::mem::size_of::<f32>()
        );
    }

    if let Ok(f32_data) = bytemuck::try_cast_slice::<u8, f32>(data) {
        return Ok(Vector::copy_from_f32(f32_data));
    }

    let mut f32_data = Vec::with_capacity(data.len() / std::mem::size_of::<f32>());
    for chunk in data.chunks_exact(std::mem::size_of::<f32>()) {
        let bytes = [chunk[0], chunk[1], chunk[2], chunk[3]];
        f32_data.push(f32::from_ne_bytes(bytes));
    }
    Ok(Vector::from(f32_data))
}

/// Decodes a vector value from owned bytes.
///
/// This fast path avoids copying in the common case by retaining the original
/// `Vec<u8>` backing store and viewing it as `&[f32]` when alignment permits.
pub fn decode_vector_value_owned(data: Vec<u8>) -> anyhow::Result<Vector> {
    if data.len() % std::mem::size_of::<f32>() != 0 {
        anyhow::bail!(
            "vector value length {} not divisible by {}",
            data.len(),
            std::mem::size_of::<f32>()
        );
    }

    let bytes = Bytes::from(data);
    if bytemuck::try_cast_slice::<u8, f32>(bytes.as_ref()).is_ok() {
        return Ok(Vector::from_aligned_f32_bytes(bytes));
    }

    decode_vector_value(bytes.as_ref())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::{
        partition_meta::SECOND_LEVEL,
        txn::{AppliedBaseTs, IncrementalOwnerLease, IndexState},
    };

    #[test]
    fn test_vector_value_round_trip() {
        let vector = VectorRef::from_f32(&[1.5, 2.5, 3.5]);
        let encoded = encode_vector_value(vector);
        let decoded = decode_vector_value(&encoded).expect("decode should succeed");
        assert_eq!(vector.data(), decoded.as_ref().data());
    }

    #[test]
    fn test_vector_value_owned_decode_reuses_buffer_when_aligned() {
        let vector = VectorRef::from_f32(&[1.5, 2.5, 3.5]);
        let encoded = encode_vector_value(vector);
        let ptr = encoded.as_ptr();
        let aligned = (ptr as usize) % std::mem::align_of::<f32>() == 0;

        let decoded = decode_vector_value_owned(encoded).expect("decode should succeed");
        assert_eq!(vector.data(), decoded.as_ref().data());

        assert_eq!(decoded.is_bytes_backed_for_test(), aligned);
        if aligned {
            assert_eq!(decoded.bytes_ptr_for_test(), Some(ptr));
        }
    }

    #[test]
    fn test_vector_value_decode_rejects_invalid_length() {
        decode_vector_value(&[1u8, 2, 3]).unwrap_err();
    }

    #[test]
    fn test_vector_value_decode_allows_misaligned_data() {
        let vector = VectorRef::from_f32(&[1.5, 2.5, 3.5]);
        let encoded = encode_vector_value(vector);

        let mut padded = vec![0u8];
        padded.extend_from_slice(&encoded);
        let decoded = decode_vector_value(&padded[1..]).expect("decode should succeed");
        assert_eq!(vector.data(), decoded.as_ref().data());
    }

    #[test]
    fn test_key_ordering_and_prefixes() {
        let prefix = vec![1u8, 2, 3];
        let level = SECOND_LEVEL;
        let partition_key = 1;

        let metadata_key =
            encode_partition_meta_item_key(&prefix, partition_key, PartitionMetaItem::State);
        let start_vector_key = encode_start_vector_key(&prefix, partition_key);
        let start_vector_prefix = encode_prefix_vector_key(&prefix, partition_key, level);
        let end_vector_key = encode_end_vector_key(&prefix, partition_key);

        assert!(
            metadata_key < start_vector_key,
            "metadata should sort before vectors"
        );
        assert!(
            start_vector_key < start_vector_prefix,
            "start vector key should sort before start vector prefix"
        );
        assert!(
            start_vector_prefix < end_vector_key,
            "start vector prefix should sort before end key"
        );

        // Vector key should include the partition bytes, level marker, then child key
        // bytes.
        let child = ChildKey::PartitionKey(0x0a0b_0c0d_0e0f_1011);
        let vector_key = encode_vector_key(&prefix, partition_key, &child, level);
        assert!(
            vector_key.starts_with(&start_vector_prefix),
            "prefix vector key should be a prefix of the full vector key"
        );

        let expected_prefix_len = prefix.len() + 8;
        assert_eq!(
            &vector_key[..expected_prefix_len],
            &[prefix.as_slice(), &partition_key.to_be_bytes()].concat()[..]
        );
        assert_eq!(
            &vector_key[expected_prefix_len..expected_prefix_len + 4],
            level.to_be_bytes(),
            "level not match"
        );

        let child_bytes = match &child {
            ChildKey::PartitionKey(pk) => pk.to_be_bytes().to_vec(),
            ChildKey::VectorKey(bytes) => bytes.as_ref().to_vec(),
        };
        assert_eq!(
            &vector_key[expected_prefix_len + 4..],
            child_bytes.as_slice(),
            "child bytes should follow the marker"
        );
    }

    #[test]
    fn test_partition_state_value_round_trip() {
        let state_details = PartitionStateDetails {
            state: PartitionState::Splitting,
            target1: 10,
            target2: 20,
            source: 30,
            timestamp: UNIX_EPOCH + Duration::from_secs(1234),
        };
        let level = 3;

        let encoded = encode_partition_state_value(level, &state_details);
        let (decoded_level, decoded_details) =
            decode_partition_state_value(&encoded).expect("decode should succeed");

        assert_eq!(decoded_level, level);
        assert_eq!(decoded_details, state_details);
    }

    #[test]
    fn test_partition_state_value_decode_rejects_truncated_data() {
        decode_partition_state_value(&[0u8; 7]).unwrap_err();
    }

    #[test]
    fn test_partition_state_value_round_trip_clamps_pre_epoch_timestamp() {
        let state_details = PartitionStateDetails {
            state: PartitionState::Splitting,
            target1: 10,
            target2: 20,
            source: 30,
            timestamp: UNIX_EPOCH - Duration::from_secs(1),
        };
        let level = 3;

        let encoded = encode_partition_state_value(level, &state_details);
        let (decoded_level, decoded_details) =
            decode_partition_state_value(&encoded).expect("decode should succeed");

        assert_eq!(decoded_level, level);
        assert_eq!(decoded_details.state, state_details.state);
        assert_eq!(decoded_details.target1, state_details.target1);
        assert_eq!(decoded_details.target2, state_details.target2);
        assert_eq!(decoded_details.source, state_details.source);
        assert_eq!(decoded_details.timestamp, UNIX_EPOCH);
    }

    #[test]
    fn test_partition_centroid_value_round_trip() {
        let centroid = Vector::copy_from_f32(&[1.5, 2.5, 3.5]);
        let encoded = encode_partition_centroid_value(centroid.as_ref());
        let decoded = decode_partition_centroid_value(&encoded).expect("decode should succeed");
        assert_eq!(decoded, centroid);
    }

    #[test]
    fn test_partition_centroid_decode_ignores_trailing_bytes() {
        let centroid = Vector::copy_from_f32(&[1.5, 2.5, 3.5]);
        let mut encoded = encode_partition_centroid_value(centroid.as_ref());
        encoded.extend_from_slice(&[0xde, 0xad, 0xbe, 0xef]);
        let decoded = decode_partition_centroid_value(&encoded).expect("decode should succeed");
        assert_eq!(decoded, centroid);
    }

    #[test]
    fn test_partition_centroid_decode_rejects_truncated_header() {
        decode_partition_centroid_value(&[0u8; 3]).unwrap_err();
    }

    #[test]
    fn test_partition_centroid_decode_rejects_truncated_body() {
        let centroid = Vector::copy_from_f32(&[1.5, 2.5, 3.5]);
        let mut encoded = encode_partition_centroid_value(centroid.as_ref());
        encoded.truncate(encoded.len() - 1);
        decode_partition_centroid_value(&encoded).unwrap_err();
    }

    #[test]
    fn test_partition_hints_round_trip() {
        let data_version = 42;
        let count_hint = 7;
        let encoded = encode_partition_hints_value(data_version, count_hint);
        let (decoded_version, decoded_hint) =
            decode_partition_hints_value(&encoded).expect("decode should succeed");
        assert_eq!(decoded_version, data_version);
        assert_eq!(decoded_hint, count_hint);
    }

    #[test]
    fn test_partition_hints_decode_rejects_truncated_data() {
        decode_partition_hints_value(&[0u8; 15]).unwrap_err();
    }

    #[test]
    fn test_applied_base_ts_round_trip() {
        let encoded = encode_applied_base_ts_value(AppliedBaseTs(42));
        let decoded = decode_applied_base_ts_value(&encoded).expect("decode should succeed");
        assert_eq!(decoded, AppliedBaseTs(42));
    }

    #[test]
    fn test_applied_base_ts_decode_rejects_invalid_length() {
        let err = decode_applied_base_ts_value(&[0u8; 7]).unwrap_err();
        assert!(
            err.to_string().contains("applied base ts"),
            "unexpected error: {}",
            err
        );
    }

    #[test]
    fn test_index_state_round_trip() {
        let encoded = encode_index_state_value(IndexState::Ready);
        let decoded = decode_index_state_value(&encoded).expect("decode should succeed");
        assert_eq!(decoded, IndexState::Ready);
    }

    #[test]
    fn test_index_state_decode_rejects_unknown_state() {
        let err = decode_index_state_value(&3u32.to_be_bytes()).unwrap_err();
        assert!(
            err.to_string().contains("unknown index state"),
            "unexpected error: {}",
            err
        );
    }

    #[test]
    fn test_incremental_owner_lease_round_trip() {
        let lease = IncrementalOwnerLease {
            owner_id: 7,
            lease_expire_ts: 11,
        };
        let encoded = encode_incremental_owner_lease_value(lease);
        let decoded =
            decode_incremental_owner_lease_value(&encoded).expect("decode should succeed");
        assert_eq!(decoded, lease);
    }

    #[test]
    fn test_incremental_owner_lease_decode_rejects_invalid_length() {
        let err = decode_incremental_owner_lease_value(&[0u8; 15]).unwrap_err();
        assert!(
            err.to_string().contains("incremental owner lease"),
            "unexpected error: {}",
            err
        );
    }
}
