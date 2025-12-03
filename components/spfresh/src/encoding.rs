// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

// Vector indexes are encoded as shown below.
//
// Metadata KV Key:
// Metadata keys always sort before vector keys, since Level 0 is InvalidLevel,
// and vector keys always have Level >= 1. Also, using Level=0 prevents the
// metadata key from ever being a prefix of vector keys. The KV split logic does
// not support one KV key being a prefix of another KV key (after chopping the
// family ID, which it also does).
// ┌────────────┬────────────┬───────┐
// │Index Prefix│PartitionKey│Level 0│
// └────────────┴────────────┴───────┘
// Metadata KV Value:
// ┌─────┬─────┬───────┬───────┬──────┬─────────┬────────┐
// │Level│State│Target1│Target2│Source|Timestamp│Centroid|
// └─────┴─────┴───────┴───────┴──────┴─────────┴────────┘
// Vector KV Key (interior, non-leaf partition):
// ┌────────────┬────────────┬─────┬──────────────────┐
// │Index Prefix│PartitionKey│Level│Child PartitionKey│
// └────────────┴────────────┴─────┴──────────────────┘
// Vector KV Key (leaf partition):
// ┌────────────┬────────────┬─────┬──────────┐
// │Index Prefix│PartitionKey│Level│PrimaryKey│
// └────────────┴────────────┴─────┴──────────┘
// Vector KV Value:
// ┌────────────────────────┐
// │Quantized+Encoded Vector│
// └────────────────────────┘

use std::time::{Duration, UNIX_EPOCH};

use api_version::{ApiV2, api_v2::KEYSPACE_PREFIX_LEN};
use bytes::{Buf, BufMut};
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
        PartitionMetadata, PartitionState, PartitionStateDetails,
    },
};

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

/// Encodes the metadata key for the given partition.
pub fn encode_metadata_key(index_prefix: &[u8], partition_key: PartitionKey) -> Vec<u8> {
    let mut key = Vec::with_capacity(index_prefix.len() + PARTITION_KEY_LEN + LEVEL_LEN);
    key.extend_from_slice(index_prefix);
    key.encode_u64(partition_key).unwrap();
    key.encode_u32(INVALID_LEVEL).unwrap();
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

/// Encodes partition metadata into bytes.
pub fn encode_metadata_value(metadata: &PartitionMetadata) -> Vec<u8> {
    // The encoding consists of:
    // - 4 bytes for the level
    // - 4 bytes for the state
    // - 8 bytes for first target partition key (0 if InvalidKey)
    // - 8 bytes for second target partition key (0 if InvalidKey)
    // - 8 bytes for source partition key (0 if InvalidKey)
    // - 8 bytes for timestamp
    // - 4 bytes count of dimensions
    // - 4 bytes for each dimension in the vector
    let mut value = Vec::with_capacity(
        LEVEL_LEN
            + 4
            + PARTITION_KEY_LEN
            + PARTITION_KEY_LEN
            + PARTITION_KEY_LEN
            + 8
            + 4
            + metadata.centroid.as_ref().len() * 4,
    );
    value.encode_u32(metadata.level).unwrap();
    value
        .encode_u32(metadata.state_details.state as u32)
        .unwrap();
    value.encode_u64(metadata.state_details.target1).unwrap();
    value.encode_u64(metadata.state_details.target2).unwrap();
    value.encode_u64(metadata.state_details.source).unwrap();
    value
        .encode_u64(
            metadata
                .state_details
                .timestamp
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos() as u64,
        )
        .unwrap();
    value
        .encode_u32(metadata.centroid.as_ref().len() as u32)
        .unwrap();
    value.extend_from_slice(bytemuck::cast_slice(metadata.centroid.as_ref().data()));
    value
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

/// Decodes partition metadata from bytes.
pub fn decode_metadata_value(data: &[u8]) -> anyhow::Result<PartitionMetadata> {
    let min_len = LEVEL_LEN + 4 + PARTITION_KEY_LEN * 3 + 8 + 4;
    if data.len() < min_len {
        anyhow::bail!(
            "metadata value too short: {} bytes (need at least {})",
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
    let centroid_len = buf.get_u32() as usize;
    let centroid_bytes_len = centroid_len
        .checked_mul(4)
        .ok_or_else(|| anyhow::anyhow!("centroid length overflow"))?;
    if buf.len() < centroid_bytes_len {
        anyhow::bail!(
            "metadata value too short for centroid: have {} bytes, need {}",
            buf.len(),
            centroid_bytes_len
        );
    }
    let (centroid_bytes, _remainder) = buf.split_at(centroid_bytes_len);
    let centroid = decode_vector_value(centroid_bytes)?;
    let timestamp = UNIX_EPOCH + Duration::from_nanos(timestamp_nanos);
    let state_details = PartitionStateDetails {
        state,
        target1,
        target2,
        source,
        timestamp,
    };
    Ok(PartitionMetadata {
        level,
        centroid,
        state_details,
    })
}

/// Encodes a vector value. For now, we store vectors as raw f32 bytes.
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

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::partition_meta::SECOND_LEVEL;

    #[test]
    fn test_vector_value_round_trip() {
        let vector = VectorRef::from_f32(&[1.5, 2.5, 3.5]);
        let encoded = encode_vector_value(vector);
        let decoded = decode_vector_value(&encoded).expect("decode should succeed");
        assert_eq!(vector.data(), decoded.as_ref().data());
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
    fn test_metadata_round_trip() {
        let centroid = Vector::copy_from_f32(&[1.5, 2.5, 3.5]);
        let state_details = PartitionStateDetails {
            state: PartitionState::Splitting,
            target1: 10,
            target2: 20,
            source: 30,
            timestamp: UNIX_EPOCH + Duration::from_secs(1234),
        };
        let metadata = PartitionMetadata {
            level: 3,
            centroid: centroid.clone(),
            state_details: state_details.clone(),
        };

        let encoded = encode_metadata_value(&metadata);
        let decoded = decode_metadata_value(&encoded).expect("decode should succeed");

        assert!(metadata.equal(&decoded));
        assert_eq!(decoded.level, metadata.level);
        assert_eq!(decoded.centroid, centroid);
        assert_eq!(decoded.state_details.state, state_details.state);
        assert_eq!(decoded.state_details.target1, state_details.target1);
        assert_eq!(decoded.state_details.target2, state_details.target2);
        assert_eq!(decoded.state_details.source, state_details.source);
        assert_eq!(decoded.state_details.timestamp, state_details.timestamp);
    }

    #[test]
    fn test_metadata_decode_allows_misaligned_data() {
        let metadata =
            PartitionMetadata::new_ready(SECOND_LEVEL, Vector::copy_from_f32(&[1.0, 2.0]));
        let encoded = encode_metadata_value(&metadata);

        let align = std::mem::align_of::<f32>();
        let mut decoded: Option<PartitionMetadata> = None;
        for pad_len in 0..align {
            let mut padded = vec![0u8; pad_len];
            padded.extend_from_slice(&encoded);

            let slice = &padded[pad_len..];
            let addr = slice.as_ptr() as usize;
            if addr % align == 0 {
                continue;
            }

            decoded = Some(decode_metadata_value(slice).expect("decode should succeed"));
            break;
        }

        let decoded = decoded.expect("failed to craft misaligned slice");
        assert!(metadata.equal(&decoded));
    }

    #[test]
    fn test_metadata_decode_ignores_trailing_bytes() {
        let centroid = Vector::copy_from_f32(&[1.5, 2.5, 3.5]);
        let state_details = PartitionStateDetails {
            state: PartitionState::Splitting,
            target1: 10,
            target2: 20,
            source: 30,
            timestamp: UNIX_EPOCH + Duration::from_secs(1234),
        };
        let metadata = PartitionMetadata {
            level: 3,
            centroid: centroid.clone(),
            state_details,
        };

        let mut encoded = encode_metadata_value(&metadata);
        encoded.extend_from_slice(&[0xde, 0xad, 0xbe, 0xef]);
        let decoded = decode_metadata_value(&encoded).expect("decode should succeed");
        assert!(metadata.equal(&decoded));
    }

    #[test]
    fn test_metadata_decode_rejects_truncated_data() {
        let metadata = PartitionMetadata::new_ready(3, Vector::copy_from_f32(&[1.0, 2.0, 3.0]));
        let mut encoded = encode_metadata_value(&metadata);
        encoded.truncate(encoded.len() - 1);
        decode_metadata_value(&encoded).unwrap_err();
    }

    #[test]
    fn test_metadata_decode_rejects_short_header() {
        let data = vec![0u8; 20];
        decode_metadata_value(&data).unwrap_err();
    }

    #[test]
    fn test_key_ordering_and_prefixes() {
        let prefix = vec![1u8, 2, 3];
        let level = SECOND_LEVEL;
        let partition_key = 1;

        let metadata_key = encode_metadata_key(&prefix, partition_key);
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

        let child_bytes = child.as_bytes();
        assert_eq!(
            &vector_key[expected_prefix_len + 4..],
            child_bytes.as_slice(),
            "child bytes should follow the marker"
        );
    }
}
