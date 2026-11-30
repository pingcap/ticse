// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2023 PingCAP, Inc.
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

use std::{fmt, mem, ops::Deref};

use byteorder::{ByteOrder, LittleEndian};
use bytes::{Buf, Bytes, BytesMut};
use log_wrappers::Value as LogValue;

use super::{BLOCK_FORMAT_V1, cache_item::DataBlockHandle};
use crate::table::{
    InnerKey, LocalAddr, search,
    table::{self, VALUE_VERSION_LEN, Value, is_old_version},
};

/// Parses and navigates one BlockV1 body without copying its values.
#[derive(Default)]
pub struct BlockIterator {
    num_entries: usize,
    b: Bytes,
    /// Index of the current entry in the block.
    /// This is a 0-based index, meaning the first entry is at index 0.
    idx: i32,
    err: Option<table::Error>,

    // current entry fields.
    diff_key_addr: LocalAddr,
    meta: u8,
    user_meta_len: u8,
    ver: u64,
    old_ver: u64,
    val_addr: LocalAddr,

    // entry index fields.
    entry_offs: Bytes,
    common_prefix_addr: LocalAddr,
    entries_data_addr: LocalAddr,
}

impl fmt::Debug for BlockIterator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BlockIterator")
            .field("num_entries", &self.num_entries)
            .field("b", &LogValue::value(&self.b))
            .field("idx", &self.idx)
            .field("err", &self.err)
            .field("diff_key_addr", &self.diff_key_addr)
            .field("ver", &self.ver)
            .field("old_ver", &self.old_ver)
            .field("val_addr", &self.val_addr)
            .field("entry_offs", &self.entry_offs)
            .field("common_prefix_addr", &self.common_prefix_addr)
            .field("entries_data_addr", &self.entries_data_addr)
            .finish()
    }
}

impl BlockIterator {
    /// Checks the offsets and value framing once on the file-read path, before
    /// a block can enter the cache. Navigation can then borrow entry slices.
    pub(super) fn validate_body(body: Bytes) -> table::Result<Bytes> {
        use crate::table::Error::InvalidFileSize;

        let mut data = body.as_ref();
        if data.try_get_u32_le().ok() != Some(BLOCK_FORMAT_V1) {
            return Err(table::Error::Other(
                "invalid SST data block format".to_owned(),
            ));
        }
        let count = data.try_get_u32_le().map_err(|_| InvalidFileSize)? as usize;
        if count == 0 || count > data.len() / size_of::<u32>() {
            return Err(InvalidFileSize);
        }
        let (offsets, mut payload) = data.split_at(count * size_of::<u32>());
        let prefix_len = payload.try_get_u16_le().map_err(|_| InvalidFileSize)? as usize;
        let entries = payload.get(prefix_len..).ok_or(InvalidFileSize)?;
        let mut end = entries.len();
        for offset in offsets.rchunks_exact(size_of::<u32>()) {
            let start = LittleEndian::read_u32(offset) as usize;
            let mut entry = entries.get(start..end).ok_or(InvalidFileSize)?;
            let suffix_len = entry.try_get_u16_le().map_err(|_| InvalidFileSize)? as usize;
            let value = entry.get(suffix_len..).ok_or(InvalidFileSize)?;
            let &meta = value.first().ok_or(InvalidFileSize)?;
            let user_meta_offset = 1 + VALUE_VERSION_LEN * (1 + usize::from(is_old_version(meta)));
            let &user_meta_len = value.get(user_meta_offset).ok_or(InvalidFileSize)?;
            let payload = value
                .get(user_meta_offset + 1 + usize::from(user_meta_len)..)
                .ok_or(InvalidFileSize)?;
            if table::is_blob_ref(meta)
                && payload.len() != size_of::<crate::table::blobtable::BlobRef>()
            {
                return Err(InvalidFileSize);
            }
            end = start;
        }
        if end != 0 {
            return Err(InvalidFileSize);
        }
        Ok(body)
    }

    /// Takes ownership of a loaded block without copying its backing bytes.
    pub(super) fn set_block(&mut self, block: DataBlockHandle) -> table::Result<()> {
        self.b = block.into_block_v1()?;
        self.err = None;
        self.idx = 0;
        self.reset_current_entry();
        self.load_entries();
        Ok(())
    }

    pub(super) fn reset_current_entry(&mut self) {
        self.diff_key_addr = LocalAddr::default();
        self.meta = 0;
        self.ver = 0;
        self.old_ver = 0;
        self.user_meta_len = 0;
        self.val_addr = LocalAddr::default();
    }

    pub(super) fn is_loaded(&self) -> bool {
        !self.b.is_empty()
    }

    /// Marks the block unloaded; entry state is reset separately when needed.
    pub(super) fn clear(&mut self) {
        self.b.clear();
    }

    pub(super) fn error(&self) -> &Option<table::Error> {
        &self.err
    }

    pub(super) fn has_next(&self) -> bool {
        self.is_loaded() && self.idx + 1 < self.num_entries() as i32
    }

    pub(super) fn has_prev(&self) -> bool {
        self.is_loaded() && self.idx > 0
    }

    pub(super) fn copy_key_into(&self, key: &mut BytesMut) {
        key.truncate(0);
        key.extend_from_slice(self.get_common_prefix().deref());
        key.extend_from_slice(self.get_diff_key());
    }

    pub(super) fn key_equals(&self, key: InnerKey<'_>) -> bool {
        self.key_with_suffix_equals(key, self.get_diff_key())
    }

    /// Compares the next entry's key without moving or decoding its value.
    pub(super) fn next_key_equals(&self, key: InnerKey<'_>) -> bool {
        if !self.has_next() {
            return false;
        }
        let entry_addr = self.get_entry_addr((self.idx + 1) as usize);
        let entry_data = entry_addr.get(self.b.chunk());
        let diff_key_len = LittleEndian::read_u16(entry_data) as usize;
        self.key_with_suffix_equals(key, &entry_data[2..2 + diff_key_len])
    }

    fn key_with_suffix_equals(&self, key: InnerKey<'_>, diff_key: &[u8]) -> bool {
        let common_prefix = self.get_common_prefix();
        if common_prefix.len() + diff_key.len() != key.len() {
            return false;
        }
        key.slice(0, common_prefix.len()) == common_prefix
            && &key[common_prefix.len()..] == diff_key
    }

    pub(super) fn old_version(&self) -> u64 {
        self.old_ver
    }

    pub(super) fn version(&self) -> u64 {
        self.ver
    }

    pub(super) fn meta(&self) -> u8 {
        self.meta
    }

    /// Returns the logical payload length, excluding user metadata.
    pub(super) fn value_len(&self) -> usize {
        self.val_addr
            .len()
            .checked_sub(self.user_meta_len as usize)
            .expect("block value is shorter than user metadata")
    }

    pub(super) fn value(&self) -> Value {
        let buf = self.val_addr.get(self.b.chunk());
        Value::new_with_meta_version(self.meta, self.ver, self.user_meta_len, buf)
    }

    fn load_entries(&mut self) {
        let mut data = self.b.clone();
        assert_eq!(data.get_u32_le(), BLOCK_FORMAT_V1);
        self.num_entries = data.get_u32_le() as usize;
        self.entry_offs = data.slice(..self.num_entries * mem::size_of::<u32>());
        data.advance(self.entry_offs.len());
        let common_prefix_len = data.get_u16_le() as usize;
        let common_prefix_off = self.b.len() - data.len();
        let entries_data_off = common_prefix_off + common_prefix_len;
        self.common_prefix_addr = LocalAddr::new(common_prefix_off, entries_data_off);
        self.entries_data_addr = LocalAddr::new(entries_data_off, self.b.len());
    }

    fn num_entries(&self) -> usize {
        self.num_entries
    }

    fn get_entry_off(&self, i: usize) -> usize {
        (&self.entry_offs[i * mem::size_of::<u32>()..]).get_u32_le() as usize
    }

    fn get_common_prefix(&self) -> InnerKey<'_> {
        InnerKey::from_inner_buf(self.common_prefix_addr.get(self.b.chunk()))
    }

    fn get_diff_key(&self) -> &[u8] {
        self.diff_key_addr.get(self.b.chunk())
    }

    pub(super) fn seek(&mut self, key: InnerKey<'_>) {
        let common_prefix = self.get_common_prefix();
        if key.len() <= common_prefix.len() {
            if key <= common_prefix {
                self.set_idx(0);
            } else {
                self.set_idx(self.num_entries() as i32);
            }
            return;
        }
        use std::cmp::Ordering::*;
        match key.slice(0, common_prefix.len()).cmp(&common_prefix) {
            Less => {
                self.set_idx(0);
                return;
            }
            Greater => {
                self.set_idx(self.num_entries() as i32);
                return;
            }
            Equal => {}
        };
        let diff_key = &key[common_prefix.len()..];
        let found_idx = search(self.num_entries(), |i| {
            self.set_idx(i as i32);
            self.get_diff_key() >= diff_key
        });
        self.set_idx(found_idx as i32);
    }

    pub(super) fn seek_to_first(&mut self) {
        self.set_idx(0);
    }

    pub(super) fn seek_to_last(&mut self) {
        self.set_idx(self.num_entries() as i32 - 1);
    }

    fn get_entry_addr(&self, i: usize) -> LocalAddr {
        let addr = self.entries_data_addr;
        let start = addr.start + self.get_entry_off(i);
        if i + 1 < self.num_entries() {
            let end = addr.start + self.get_entry_off(i + 1);
            return LocalAddr::new(start, end);
        }
        LocalAddr::new(start, addr.end)
    }

    pub(super) fn set_idx(&mut self, i: i32) {
        self.idx = i;
        if i >= self.num_entries() as i32 || i < 0 {
            self.err = Some(table::Error::Eof);
            return;
        }
        self.err = None;
        let cur_entry_addr = self.get_entry_addr(i as usize);
        let entry_data = cur_entry_addr.get(self.b.chunk());

        let diff_key_len = LittleEndian::read_u16(entry_data) as usize;
        let diff_key_start = cur_entry_addr.start + 2;
        self.diff_key_addr = LocalAddr::new(diff_key_start, diff_key_start + diff_key_len);
        let mut field_off = 2 + diff_key_len;
        self.meta = entry_data[field_off];
        field_off += 1;
        {
            let version = Value::get_version(&entry_data[field_off..]);
            self.ver = version;
            field_off += VALUE_VERSION_LEN;
        }
        if is_old_version(self.meta) {
            let version = Value::get_version(&entry_data[field_off..]);
            self.old_ver = version;
            field_off += VALUE_VERSION_LEN;
        } else {
            self.old_ver = 0;
        }
        self.user_meta_len = entry_data[field_off];
        field_off += 1;
        let val_start = cur_entry_addr.start + field_off;
        let val_end = cur_entry_addr.end;
        self.val_addr = LocalAddr::new(val_start, val_end);
    }

    pub(super) fn next(&mut self) {
        self.set_idx(self.idx + 1);
    }

    pub(super) fn prev(&mut self) {
        self.set_idx(self.idx - 1);
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::table::{
        ChecksumType,
        sstable::{blockv1_builder::BlockV1Builder, builder::BlockWriter, cache_item::CacheItem},
    };

    // Helper function to create BlockV1 data through the common writer.
    // The generated block data does not include the checksum field.
    fn create_test_block_data(num_entries: usize) -> Bytes {
        let mut builder = BlockWriter::<BlockV1Builder>::default();
        for i in 0..num_entries {
            let key = format!("key{}", i);
            let value = format!("value{}", i);
            builder.add_entry(
                key.as_bytes(),
                Value::new_with_version(value.as_bytes(), 0),
                None,
            );
        }
        let sst_fid = 123; // Example SST file ID
        let checksum_type = ChecksumType::Crc32c; // Example checksum type
        builder.finish_block(sst_fid, checksum_type).unwrap();
        let block_data = builder.get_buf()[4..].to_vec(); // Skip the first 4 bytes of the buffer, which is the checksum
        Bytes::from(block_data)
    }

    #[test]
    fn test_sst_block_rejects_invalid_entry_offsets() {
        let valid = create_test_block_data(2);
        BlockIterator::validate_body(valid.clone()).unwrap();
        for end in 0..12 {
            BlockIterator::validate_body(valid.slice(..end)).unwrap_err();
        }
        let mut data = valid.to_vec();
        LittleEndian::write_u32(&mut data[8..], u32::MAX);
        assert!(matches!(
            BlockIterator::validate_body(data.into()),
            Err(table::Error::InvalidFileSize)
        ));
    }

    #[test]
    fn test_block_iterator_set_block() {
        let mut iterator = BlockIterator::default();
        let block_data = create_test_block_data(2); // Create block data with 2 entries
        iterator
            .set_block(DataBlockHandle::from_cache_item(CacheItem::from_raw_block(
                block_data.clone(),
            )))
            .unwrap();

        assert_eq!(iterator.b, block_data);
        assert!(iterator.err.is_none());
        assert_eq!(iterator.idx, 0);
        assert_eq!(iterator.num_entries, 2);
    }

    #[test]
    fn test_block_iterator_load_entries() {
        let mut iterator = BlockIterator::default();
        let block_data = create_test_block_data(2); // Create block data with 2 entries
        iterator
            .set_block(DataBlockHandle::from_cache_item(CacheItem::from_raw_block(
                block_data,
            )))
            .unwrap();
        iterator.load_entries();

        assert_eq!(iterator.num_entries, 2);
        assert!(!iterator.entry_offs.is_empty());
        assert_eq!(iterator.entry_offs.len(), 2 * mem::size_of::<u32>()); // Each entry offset is a u32
    }

    #[test]
    fn test_block_iterator_seek() {
        let mut iterator = BlockIterator::default();
        let block_data = create_test_block_data(3); // Create block data with 3 entries
        iterator
            .set_block(DataBlockHandle::from_cache_item(CacheItem::from_raw_block(
                block_data,
            )))
            .unwrap();
        iterator.load_entries();

        // Seek to a key that exists
        iterator.seek(InnerKey::from_inner_buf(b"key1"));
        assert_eq!(iterator.idx, 1); // Assuming key1 is at index 1

        // Seek to a key that does not exist
        iterator.seek(InnerKey::from_inner_buf(b"key3"));
        assert_eq!(iterator.idx, 3);
        iterator.seek(InnerKey::from_inner_buf(b"key4"));
        assert_eq!(iterator.idx, 3);
    }

    #[test]
    fn test_block_iterator_next() {
        let mut iterator = BlockIterator::default();
        let block_data = create_test_block_data(3); // Create block data with 3 entries
        iterator
            .set_block(DataBlockHandle::from_cache_item(CacheItem::from_raw_block(
                block_data,
            )))
            .unwrap();
        iterator.load_entries();

        iterator.next();
        assert_eq!(iterator.idx, 1); // Should move to the next entry

        iterator.next();
        assert_eq!(iterator.idx, 2); // Should move to the last entry

        iterator.next();
        assert_eq!(iterator.idx, 3); // Should be out of bounds
        assert!(iterator.err.is_some()); // Should set an error
    }

    #[test]
    fn test_block_iterator_prev() {
        let mut iterator = BlockIterator::default();
        let block_data = create_test_block_data(3); // Create block data with 3 entries
        iterator
            .set_block(DataBlockHandle::from_cache_item(CacheItem::from_raw_block(
                block_data,
            )))
            .unwrap();
        iterator.load_entries();

        iterator.idx = 2; // Set to last entry
        iterator.prev();
        assert_eq!(iterator.idx, 1); // Should move to the previous entry

        iterator.prev();
        assert_eq!(iterator.idx, 0); // Should move to the first entry

        iterator.prev();
        assert_eq!(iterator.idx, -1); // Should be out of bounds
        assert!(iterator.err.is_some()); // Should set an error
    }

    #[test]
    fn test_block_iterator_seek_to_first() {
        let mut iterator = BlockIterator::default();
        let block_data = create_test_block_data(3); // Create block data with 3 entries
        iterator
            .set_block(DataBlockHandle::from_cache_item(CacheItem::from_raw_block(
                block_data,
            )))
            .unwrap();
        iterator.load_entries();

        iterator.seek_to_first();
        assert_eq!(iterator.idx, 0); // Should point to the first entry
    }

    #[test]
    fn test_block_iterator_seek_to_last() {
        let mut iterator = BlockIterator::default();
        let block_data = create_test_block_data(3); // Create block data with 3 entries
        iterator
            .set_block(DataBlockHandle::from_cache_item(CacheItem::from_raw_block(
                block_data,
            )))
            .unwrap();
        iterator.load_entries();

        iterator.seek_to_last();
        assert_eq!(iterator.idx, 2); // Should point to the last entry
    }
}
