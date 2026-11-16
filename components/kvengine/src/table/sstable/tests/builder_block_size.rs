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

//! Block-size safety-limit tests for the common SST builder.

use super::{BlockBuilder, BuilderImpl};
use crate::table::{
    ChecksumType, Error, InnerKey, LZ4_COMPRESSION, VALUE_VERSION_LEN, Value,
    sstable::{BlockV1Builder, split_columns_block_builder::SplitColumnsBlockBuilder},
};

fn new_builder<B: BlockBuilder>() -> BuilderImpl<B> {
    BuilderImpl::new_with_block_builder(123, 4096, LZ4_COMPRESSION, 3, ChecksumType::Crc32c, None)
}

fn assert_old_block_uncompressed_size_limit_exceeded<B: BlockBuilder>() {
    let key = InnerKey::from_inner_buf(b"key");
    let v3 = Value::new_with_version(b"value", 3);
    let v2 = Value::new_with_version(b"value", 2);
    let v1 = Value::new_with_version(b"value", 1);

    // Probe the exact uncompressed old-block sizes for one and two old entries.
    let mut probe = new_builder::<B>();
    probe.block_uncompressed_size_limit = usize::MAX;
    probe.add(key, &v3, None).unwrap();
    probe.add(key, &v2, None).unwrap();
    let size_for_one_old = probe.old_version_writer.uncompressed_block_size();
    let current_size_with_old_link = probe.current_writer.uncompressed_block_size();
    probe.add(key, &v1, None).unwrap();
    let size_for_two_old = probe.old_version_writer.uncompressed_block_size();
    assert!(size_for_two_old > size_for_one_old);
    let limit = size_for_two_old - 1;
    assert!(current_size_with_old_link <= limit);

    let mut builder = new_builder::<B>();
    builder.add(key, &v3, None).unwrap();
    builder.block_uncompressed_size_limit = limit;
    builder.add(key, &v2, None).unwrap();

    match builder.add(key, &v1, None).unwrap_err() {
        Error::OldVersionBlockTooLarge {
            size,
            limit: actual_limit,
        } => {
            assert_eq!(size, size_for_two_old);
            assert_eq!(actual_limit, limit);
        }
        other => panic!("unexpected error: {:?}", other),
    }
}

#[test]
fn test_old_block_uncompressed_size_limit_exceeded() {
    assert_old_block_uncompressed_size_limit_exceeded::<BlockV1Builder>();
    assert_old_block_uncompressed_size_limit_exceeded::<SplitColumnsBlockBuilder>();
}

fn assert_current_block_uncompressed_size_limit_exceeded<B: BlockBuilder>() {
    let key = InnerKey::from_inner_buf(b"key");
    let value = Value::new_with_version(b"value", 1);
    let mut probe = new_builder::<B>();
    probe.block_uncompressed_size_limit = usize::MAX;
    probe.add(key, &value, None).unwrap();
    let size = probe.current_writer.uncompressed_block_size();

    let mut builder = new_builder::<B>();
    builder.block_uncompressed_size_limit = size - 1;
    match builder.add(key, &value, None).unwrap_err() {
        Error::CurrentVersionBlockTooLarge {
            size: actual,
            limit,
        } => {
            assert_eq!(actual, size);
            assert_eq!(limit, size - 1);
        }
        other => panic!("unexpected error: {:?}", other),
    }
}

#[test]
fn test_current_block_uncompressed_size_limit_exceeded() {
    assert_current_block_uncompressed_size_limit_exceeded::<BlockV1Builder>();
    assert_current_block_uncompressed_size_limit_exceeded::<SplitColumnsBlockBuilder>();
}

fn assert_current_block_limit_rechecked_after_old_version_link<B: BlockBuilder>() {
    let key = InnerKey::from_inner_buf(b"key");
    let latest = Value::new_with_version(b"value", 2);
    let old = Value::new_with_version(b"value", 1);

    let mut probe = new_builder::<B>();
    probe.block_uncompressed_size_limit = usize::MAX;
    probe.add(key, &latest, None).unwrap();
    let size_without_old_link = probe.current_writer.uncompressed_block_size();
    probe.add(key, &old, None).unwrap();
    let size_with_old_link = probe.current_writer.uncompressed_block_size();
    assert_eq!(
        size_with_old_link,
        size_without_old_link + VALUE_VERSION_LEN
    );

    let mut builder = new_builder::<B>();
    builder.block_uncompressed_size_limit = size_without_old_link;
    builder.add(key, &latest, None).unwrap();
    match builder.add(key, &old, None).unwrap_err() {
        Error::CurrentVersionBlockTooLarge { size, limit } => {
            assert_eq!(size, size_with_old_link);
            assert_eq!(limit, size_without_old_link);
        }
        other => panic!("unexpected error: {:?}", other),
    }
}

#[test]
fn test_current_block_limit_rechecked_after_old_version_link() {
    assert_current_block_limit_rechecked_after_old_version_link::<BlockV1Builder>();
    assert_current_block_limit_rechecked_after_old_version_link::<SplitColumnsBlockBuilder>();
}

#[test]
fn test_block_v1_soft_rotation_remains_retrospective() {
    let first_key = InnerKey::from_inner_buf(b"a");
    let second_key = InnerKey::from_inner_buf(b"b");
    let third_key = InnerKey::from_inner_buf(b"c");
    let value = Value::new_with_version(b"value", 1);
    let mut builder = new_builder::<BlockV1Builder>();

    builder.add(first_key, &value, None).unwrap();
    builder.block_size = builder.current_writer.block_size();

    // Block V1 checks the size accumulated before the pending entry. Therefore
    // the second entry is retained even though it pushes the block over target.
    builder.add(second_key, &value, None).unwrap();
    assert!(builder.current_writer.block_size() > builder.block_size);
    assert_eq!(builder.current_writer.block_keys.length(), 0);

    // The already-oversized block rotates before the following distinct key.
    builder.add(third_key, &value, None).unwrap();
    assert_eq!(builder.current_writer.block_keys.length(), 1);
    assert_eq!(builder.current_writer.block_keys.get_entry(0), b"a");
    assert_eq!(builder.current_writer.last_key(), b"c");
}

#[test]
fn test_split_old_version_block_rotates_only_after_key_changes() {
    let first_key = InnerKey::from_inner_buf(b"a");
    let second_key = InnerKey::from_inner_buf(b"b");
    let latest = Value::new_with_version(b"value", 3);
    let first_old = Value::new_with_version(b"value", 2);
    let second_old = Value::new_with_version(b"value", 1);
    let mut builder = new_builder::<SplitColumnsBlockBuilder>();

    builder.add(first_key, &latest, None).unwrap();
    builder.add(first_key, &first_old, None).unwrap();
    builder.block_size = builder.old_version_writer.block_size();

    // Versions of one key stay together even when they exceed the soft target.
    builder.add(first_key, &second_old, None).unwrap();
    assert!(builder.old_version_writer.block_size() > builder.block_size);
    assert_eq!(builder.old_version_writer.block_keys.length(), 0);

    // Adding the next current key provides the first legal old-block boundary.
    builder.add(second_key, &latest, None).unwrap();
    assert_eq!(builder.old_version_writer.block_keys.length(), 1);
    assert_eq!(builder.old_version_writer.block_keys.get_entry(0), b"a");
    assert!(builder.old_version_writer.is_empty());
}
