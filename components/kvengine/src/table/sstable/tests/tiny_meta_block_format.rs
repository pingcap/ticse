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

use std::sync::Arc;

use bytes::Bytes;

use super::*;
use crate::table::{
    ChecksumType, InnerKey, NO_COMPRESSION, Value,
    file::InMemFile,
    sstable::{BlockCache, BlockFormat, NewSsTableCtx, builder::FormatBuilder},
};

#[test]
fn test_split_columns_format_survives_tiny_meta_round_trip() {
    let file_id = 12346;
    let key = InnerKey::from_inner_buf(b"key");
    let value = Value::new_with_meta_version(0, 42, 0, b"value");
    let mut builder = FormatBuilder::new(
        BlockFormat::SplitColumnsBlock,
        file_id,
        4096,
        NO_COMPRESSION,
        0,
        ChecksumType::Crc32,
        None,
    );
    builder.add(key, &value, None).unwrap();
    let mut table_data = Vec::new();
    builder.finish(0, &mut table_data).unwrap();

    let file = Arc::new(InMemFile::new(file_id, Bytes::from(table_data)));
    let mut initial_ctx = NewSsTableCtx::default();
    let original = SsTable::new_with_ctx(
        file.clone(),
        BlockCache::None,
        cloud_encryption::EncryptionState::Disabled,
        &mut initial_ctx,
    )
    .unwrap();
    assert_eq!(original.data_block_format(), BlockFormat::SplitColumnsBlock);

    let (footer, properties) = initial_ctx
        .footer_and_properties_data
        .take()
        .expect("normal SST open should expose metadata for packing");
    let tiny_meta = SstTinyMeta::from_sstable(&original, footer, &properties);
    let marshaled = TinyMeta::from(tiny_meta).marshal().unwrap();
    let mut input = marshaled.as_slice();
    let restored = TinyMeta::unmarshal(&mut input).unwrap();
    assert!(input.is_empty());

    let mut reopen_ctx = NewSsTableCtx {
        tiny_meta: Some(SstTinyMeta::try_from(restored).unwrap()),
        ..Default::default()
    };
    let reopened = SsTable::new_with_ctx(
        file,
        BlockCache::None,
        cloud_encryption::EncryptionState::Disabled,
        &mut reopen_ctx,
    )
    .unwrap();
    assert_eq!(reopened.data_block_format(), BlockFormat::SplitColumnsBlock);

    let mut value_owner = Vec::new();
    let restored_value = reopened.get(
        key,
        u64::MAX,
        farmhash::fingerprint64(key.as_ref()),
        &mut value_owner,
        1,
    );
    assert_eq!(restored_value.version, 42);
    assert_eq!(restored_value.get_value(), b"value");
}
