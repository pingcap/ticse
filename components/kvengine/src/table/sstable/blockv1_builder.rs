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

//! BlockV1 entry buffering and body encoding, independent of SST framing.

use std::cmp::Ordering;

use bytes::BufMut;

use super::builder::{BLOCK_FORMAT_V1, BlockBuilder, EntrySlice, key_diff_idx};
use crate::table::{BIT_HAS_OLD_VERSION, Result, VALUE_VERSION_LEN, Value, blobtable::BlobRef};

/// Encodes sorted entries, common key prefixes and old-version links.
///
/// The body contains the format ID, entry count, entry offsets, common key
/// prefix and encoded entries. Compression, checksum and block indexes belong
/// to the enclosing writer.
#[derive(Default)]
pub(super) struct BlockV1Builder {
    tmp_keys: EntrySlice,
    tmp_vals: EntrySlice,
    old_vers: Vec<u64>,
    entry_sizes: Vec<u32>,
    // Exact entry bytes, including old-version links patched after insertion.
    encoded_entries_size: usize,
    // Late old-version links update entry_sizes but not this rotation estimate.
    kv_size: usize,
    common_prefix_len: usize,
}

impl BlockV1Builder {
    fn build_entry(&self, buf: &mut Vec<u8>, i: usize, common_prefix_len: usize) {
        let key = self.tmp_keys.get_entry(i);
        let key_suffix = &key[common_prefix_len..];
        // The key suffix length is encoded as a u16. Remember to update the entry size
        // calculation (in fn add_entry()) if the key suffix length type changes.
        buf.put_u16_le(key_suffix.len() as u16);
        buf.extend_from_slice(key_suffix);
        let val_bin = self.tmp_vals.get_entry(i);
        let v = Value::decode(val_bin);
        let mut meta = v.meta;
        let old_ver = self.old_vers[i];
        if old_ver != 0 {
            meta |= BIT_HAS_OLD_VERSION;
        } else {
            // The val meta from the old table may have `metaHasOld` flag, need to unset it.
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

    fn uncompressed_size_with(
        num_entries: usize,
        encoded_entries_size: usize,
        common_prefix_len: usize,
    ) -> usize {
        // The uncompressed block layout (excluding checksum):
        // - format id (4)
        // - num entries (4)
        // - entry offsets (4 * n)
        // - common prefix length (2)
        // - common prefix bytes (common_prefix_len)
        // - entries data (encoded_entries_size - n * common_prefix_len)
        4 + 4
            + num_entries * 4
            + 2
            + common_prefix_len
            + (encoded_entries_size - num_entries * common_prefix_len)
    }

    fn common_prefix_len(&self) -> usize {
        let first_key = self.tmp_keys.get_entry(0);
        let last_key = self.tmp_keys.get_last();
        key_diff_idx(first_key, last_key)
    }
}

impl BlockBuilder for BlockV1Builder {
    fn new() -> Self {
        Self::default()
    }

    /// Clears per-block state while retaining allocated buffers.
    fn reset(&mut self) {
        self.tmp_keys.reset();
        self.tmp_vals.reset();
        self.old_vers.truncate(0);
        self.entry_sizes.truncate(0);
        self.encoded_entries_size = 0;
        self.kv_size = 0;
        self.common_prefix_len = 0;
    }

    /// Whether the current block contains no entries.
    fn is_empty(&self) -> bool {
        self.tmp_keys.length() == 0
    }

    /// First key in the current block. Requires a nonempty block.
    fn first_key(&self) -> &[u8] {
        self.tmp_keys.get_entry(0)
    }

    /// Last key in the current block. Requires a nonempty block.
    fn last_key(&self) -> &[u8] {
        self.tmp_keys.get_last()
    }

    /// Compares the last key with the next key, if the block is nonempty.
    fn last_key_order(&self, key: &[u8]) -> Option<Ordering> {
        if self.is_empty() {
            None
        } else {
            Some(self.last_key().cmp(key))
        }
    }

    /// Records the first old version without changing the soft size estimate.
    fn patch_last_old_version(&mut self, ver: u64) {
        let last_old_ver_idx = self.old_vers.len() - 1;
        if self.old_vers[last_old_ver_idx] == 0 {
            self.old_vers[last_old_ver_idx] = ver;
            let last_entry_size_idx = self.entry_sizes.len() - 1;
            self.entry_sizes[last_entry_size_idx] += VALUE_VERSION_LEN as u32;
            self.encoded_entries_size += VALUE_VERSION_LEN;
        }
    }

    /// Buffers an entry in key order using the existing value encoding.
    fn add_entry(&mut self, key: &[u8], val: Value, blob_ref: Option<BlobRef>) {
        self.tmp_keys.append(key);
        self.tmp_vals.append_value(val, blob_ref);
        self.old_vers.push(0);
        let encoded_size = if blob_ref.is_some() {
            val.encoded_size_with_blob_ref()
        } else {
            val.encoded_size()
        };
        let entry_size = /*key_suffix length in bytes*/ 2 + key.len() + encoded_size;
        self.entry_sizes.push(entry_size as u32);
        self.encoded_entries_size += entry_size;
        self.kv_size += entry_size;
        self.common_prefix_len = self.common_prefix_len();
    }

    /// Exact body size, including late old-version links.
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

    /// Historical rotation estimate, excluding framing and late old-version
    /// links.
    fn estimated_size(&self) -> usize {
        self.kv_size - self.tmp_keys.length() * self.common_prefix_len
    }

    /// Appends the uncompressed BlockV1 body, including its format ID.
    /// Requires a nonempty block. The writer adds compression and checksum.
    fn finish_into(&self, buf: &mut Vec<u8>) -> Result<()> {
        let common_prefix_len = self.common_prefix_len();
        let num_entries = self.tmp_keys.length();
        buf.put_u32_le(BLOCK_FORMAT_V1);
        buf.put_u32_le(num_entries as u32);
        let mut offset = 0u32;
        for i in 0..num_entries {
            buf.put_u32_le(offset);
            // The entry size calculated in the first pass use full key size, we need to
            // subtract common prefix size.
            offset += self.entry_sizes[i] - common_prefix_len as u32;
        }
        buf.put_u16_le(common_prefix_len as u16);
        let common_prefix = &self.tmp_keys.get_entry(0)[..common_prefix_len];
        buf.extend_from_slice(common_prefix);
        for i in 0..num_entries {
            self.build_entry(buf, i, common_prefix_len);
        }
        Ok(())
    }
}
