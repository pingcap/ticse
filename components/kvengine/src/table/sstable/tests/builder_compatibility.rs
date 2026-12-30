// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.
// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use super::*;
use crate::table::BIT_HAS_OLD_VERSION;

#[test]
fn test_block_v1_body_matches_historical_bytes() {
    let first = Value::encode_buf(0, b"m", 9, b"v1");
    let mut builder = BlockWriter::<BlockV1Builder>::default();
    // Reuse the writer to verify that finishing resets all per-block state.
    for _ in 0..2 {
        let block_start = builder.buf.len();
        builder
            .block_builder
            .add_entry(b"prefix-a", Value::decode(&first), None);
        builder.set_last_entry_old_ver_if_zero(7);
        builder.set_last_entry_old_ver_if_zero(5);

        // A value copied from an input SST can retain a flag for discarded history.
        let mut tombstone = Value::new_tombstone(8);
        tombstone.meta |= BIT_HAS_OLD_VERSION;
        builder
            .block_builder
            .add_entry(b"prefix-b", tombstone, None);
        builder
            .finish_block(123, ChecksumType::Crc32c, usize::MAX)
            .unwrap();

        let encoded = &builder.buf[block_start..];
        let body = &encoded[4..];
        assert_eq!(
            LittleEndian::read_u32(encoded),
            ChecksumType::Crc32c.checksum(body)
        );

        // Keep the historical body byte-for-byte stable across builder refactors.
        assert_eq!(
            body,
            [
                1, 0, 0, 0, // BLOCK_FORMAT_V1.
                2, 0, 0, 0, // Entry count.
                0, 0, 0, 0, 24, 0, 0, 0, // Entry offsets.
                7, 0, b'p', b'r', b'e', b'f', b'i', b'x', b'-', // Common prefix.
                1, 0, b'a', 2, // First key suffix and metadata.
                9, 0, 0, 0, 0, 0, 0, 0, // Version.
                7, 0, 0, 0, 0, 0, 0, 0, // First old version; later patches keep it.
                1, b'm', b'v', b'1', // User metadata and value.
                1, 0, b'b', 1, // Second key suffix; the stale history flag is cleared.
                8, 0, 0, 0, 0, 0, 0, 0, // Version.
                0, // Empty user metadata and value.
            ]
        );
    }
}

#[test]
fn test_block_v1_soft_rotation_waits_for_next_distinct_key() {
    let first_key = InnerKey::from_inner_buf(b"a");
    let second_key = InnerKey::from_inner_buf(b"b");
    let third_key = InnerKey::from_inner_buf(b"c");
    let latest = Value::new_with_version(b"value", 3);
    let first_old = Value::new_with_version(b"value", 2);
    let second_old = Value::new_with_version(b"value", 1);
    let mut builder = Builder::new(123, 4096, NO_COMPRESSION, 0, ChecksumType::Crc32c, None).0;

    builder.add(first_key, &latest, None).unwrap();
    builder.block_size = builder.current_writer.block_size();
    assert!(!builder.current_writer.need_finish_block(builder.block_size));

    // Patching the current entry's history link does not change the soft size.
    builder.add(first_key, &first_old, None).unwrap();
    assert_eq!(builder.current_writer.block_size(), builder.block_size);
    assert_eq!(builder.old_version_writer.block_size(), builder.block_size);

    // History stays together even after it exceeds the target block size.
    builder.add(first_key, &second_old, None).unwrap();
    assert!(builder.old_version_writer.block_size() > builder.block_size);
    assert_eq!(builder.old_version_writer.block_keys.length(), 0);
    assert_eq!(builder.current_writer.block_size(), builder.block_size);

    // The old block rotates, while the current block at exactly the target
    // retains the pending entry, which then pushes it over the target.
    builder.add(second_key, &latest, None).unwrap();
    assert_eq!(builder.old_version_writer.block_keys.length(), 1);
    assert_eq!(builder.old_version_writer.block_keys.get_entry(0), b"a");
    assert_eq!(
        LittleEndian::read_u32(&builder.old_version_writer.buf[8..]),
        2
    );
    assert_eq!(builder.current_writer.block_keys.length(), 0);
    assert!(builder.current_writer.block_size() > builder.block_size);

    // The next distinct key is the first legal boundary for the current block.
    builder.add(third_key, &latest, None).unwrap();
    assert_eq!(builder.current_writer.block_keys.length(), 1);
    assert_eq!(builder.current_writer.block_keys.get_entry(0), b"a");
    assert_eq!(LittleEndian::read_u32(&builder.current_writer.buf[8..]), 2);
    assert_eq!(
        builder.current_writer.last_key_order(b"c"),
        Some(Ordering::Equal)
    );
}
