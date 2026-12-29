// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.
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

//! Existing Block V1 builder implementation.

use std::cmp::Ordering;

use bytes::BufMut;

use super::{
    BLOCK_V1_FORMAT_ID,
    builder::{BlockBuilder, EntrySlice, key_diff_idx},
};
use crate::table::{BIT_HAS_OLD_VERSION, Result, VALUE_VERSION_LEN, Value, blobtable::BlobRef};

/// Builds entries using the existing Block V1 encoding.
///
/// The uncompressed layout is:
///
/// ```text
/// +----------------------+-------------------+
/// | Block Format ID      | 4 bytes           |
/// | Number of Entries    | 4 bytes           |
/// | Entry Offsets        | 4 bytes per entry |
/// | Common Prefix Length | 2 bytes           |
/// | Common Prefix Data   | variable          |
/// | Encoded Entries      | variable          |
/// +----------------------+-------------------+
/// ```
#[derive(Default)]
pub(super) struct BlockV1Builder {
    tmp_keys: EntrySlice,
    tmp_vals: EntrySlice,
    old_vers: Vec<u64>,
    entry_sizes: Vec<u32>,
    // Exact encoded entry bytes, including old-version links patched later.
    encoded_entries_size: usize,
    // Historical block-rotation estimate; late old-version links are excluded
    // to preserve existing V1 block boundaries.
    kv_size: usize,
    common_prefix_len: usize,
}

impl BlockV1Builder {
    fn reset(&mut self) {
        self.tmp_keys.reset();
        self.tmp_vals.reset();
        self.old_vers.truncate(0);
        self.entry_sizes.truncate(0);
        self.encoded_entries_size = 0;
        self.kv_size = 0;
        self.common_prefix_len = 0;
    }

    fn build_entry(&self, buf: &mut Vec<u8>, i: usize, common_prefix_len: usize) {
        let key = self.tmp_keys.get_entry(i);
        let key_suffix = &key[common_prefix_len..];
        // The key suffix length is encoded as a u16. Remember to update the
        // entry-size calculation in `add_entry` if this type changes.
        buf.put_u16_le(key_suffix.len() as u16);
        buf.extend_from_slice(key_suffix);
        let val_bin = self.tmp_vals.get_entry(i);
        let v = Value::decode(val_bin);
        let mut meta = v.meta;
        let old_ver = self.old_vers[i];
        if old_ver != 0 {
            meta |= BIT_HAS_OLD_VERSION;
        } else {
            // The value from an old table may still have this flag set.
            meta &= !BIT_HAS_OLD_VERSION;
        }
        buf.push(meta);
        buf.put_u64_le(v.version);
        if old_ver != 0 {
            buf.put_u64_le(old_ver);
        }
        buf.push(v.user_meta().len() as u8);
        buf.extend_from_slice(v.user_meta());
        buf.extend_from_slice(v.get_value());
    }

    fn is_empty(&self) -> bool {
        self.tmp_keys.length() == 0
    }

    fn first_key(&self) -> &[u8] {
        self.tmp_keys.get_entry(0)
    }

    fn last_key(&self) -> &[u8] {
        self.tmp_keys.get_last()
    }

    fn last_key_order(&self, key: &[u8]) -> Option<Ordering> {
        if self.is_empty() {
            None
        } else {
            Some(self.last_key().cmp(key))
        }
    }

    fn add_entry(&mut self, key: &[u8], val: Value, blob_ref: Option<BlobRef>) {
        self.tmp_keys.append(key);
        self.tmp_vals.append_value(val, blob_ref);
        self.old_vers.push(0);
        let encoded_size = if blob_ref.is_some() {
            val.encoded_size_with_blob_ref()
        } else {
            val.encoded_size()
        };
        // The key suffix length is encoded as a u16.
        let entry_size = 2 + key.len() + encoded_size;
        self.entry_sizes.push(entry_size as u32);
        self.encoded_entries_size += entry_size;
        self.kv_size += entry_size;
        self.common_prefix_len = self.common_prefix_len();
    }

    fn patch_last_old_version(&mut self, ver: u64) {
        let last_old_ver_idx = self.old_vers.len() - 1;
        if self.old_vers[last_old_ver_idx] == 0 {
            self.old_vers[last_old_ver_idx] = ver;
            let last_entry_size_idx = self.entry_sizes.len() - 1;
            self.entry_sizes[last_entry_size_idx] += VALUE_VERSION_LEN as u32;
            self.encoded_entries_size += VALUE_VERSION_LEN;
        }
    }

    fn uncompressed_size_with(
        num_entries: usize,
        encoded_entries_size: usize,
        common_prefix_len: usize,
    ) -> usize {
        // The uncompressed layout, excluding the checksum:
        // - format id (4)
        // - number of entries (4)
        // - entry offsets (4 * n)
        // - common prefix length (2)
        // - common prefix
        // - entries without their common key prefix
        4 + 4
            + num_entries * 4
            + 2
            + common_prefix_len
            + (encoded_entries_size - num_entries * common_prefix_len)
    }

    fn uncompressed_size(&self) -> usize {
        let num_entries = self.tmp_keys.length();
        if num_entries == 0 {
            return 0;
        }
        Self::uncompressed_size_with(
            num_entries,
            self.encoded_entries_size,
            self.common_prefix_len,
        )
    }

    fn estimated_size(&self) -> usize {
        self.kv_size - self.tmp_keys.length() * self.common_prefix_len
    }

    fn common_prefix_len(&self) -> usize {
        key_diff_idx(self.first_key(), self.last_key())
    }

    fn finish_into(&self, dst: &mut Vec<u8>) {
        let common_prefix_len = self.common_prefix_len();
        let num_entries = self.tmp_keys.length();
        dst.put_u32_le(BLOCK_V1_FORMAT_ID);
        dst.put_u32_le(num_entries as u32);
        let mut offset = 0u32;
        for i in 0..num_entries {
            dst.put_u32_le(offset);
            // Entry sizes use the full key; the stored entry omits the common
            // prefix.
            offset += self.entry_sizes[i] - common_prefix_len as u32;
        }
        dst.put_u16_le(common_prefix_len as u16);
        dst.extend_from_slice(&self.first_key()[..common_prefix_len]);
        for i in 0..num_entries {
            self.build_entry(dst, i, common_prefix_len);
        }
    }
}

impl BlockBuilder for BlockV1Builder {
    const FORMAT: super::BlockFormat = super::BlockFormat::BlockV1;

    fn new() -> Self {
        Self::default()
    }

    fn is_empty(&self) -> bool {
        BlockV1Builder::is_empty(self)
    }

    fn first_key(&self) -> &[u8] {
        BlockV1Builder::first_key(self)
    }

    fn last_key(&self) -> &[u8] {
        BlockV1Builder::last_key(self)
    }

    fn last_key_order(&self, key: &[u8]) -> Option<Ordering> {
        BlockV1Builder::last_key_order(self, key)
    }

    fn add_entry(&mut self, key: &[u8], val: Value, blob_ref: Option<BlobRef>) {
        BlockV1Builder::add_entry(self, key, val, blob_ref);
    }

    fn patch_last_old_version(&mut self, version: u64) {
        BlockV1Builder::patch_last_old_version(self, version);
    }

    fn uncompressed_size(&self) -> usize {
        BlockV1Builder::uncompressed_size(self)
    }

    fn estimated_size(&self) -> usize {
        BlockV1Builder::estimated_size(self)
    }

    fn finish_into(&self, dst: &mut Vec<u8>) -> Result<()> {
        BlockV1Builder::finish_into(self, dst);
        Ok(())
    }

    fn reset(&mut self) {
        BlockV1Builder::reset(self);
    }
}

#[cfg(test)]
#[path = "tests/blockv1_builder.rs"]
mod tests;
