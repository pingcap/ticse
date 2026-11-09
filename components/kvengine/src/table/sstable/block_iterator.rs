// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Block-local iterator contract and concrete implementations.

use std::{fmt, mem, ops::Deref};

use byteorder::{ByteOrder, LittleEndian};
use bytes::{Buf, Bytes, BytesMut};
use log_wrappers::Value as LogValue;

use crate::table::{
    InnerKey, LocalAddr,
    sstable::{BLOCK_V1_FORMAT_ID, BlockFormat, cache_item::DataBlockHandle},
    table::{self, VALUE_VERSION_LEN, Value, is_old_version},
};

/// Operations every SST block format must provide.
///
/// A successfully opened iterator owns one structurally valid, non-empty
/// block. Entry or value payload validation may remain lazy. A positioning
/// operation establishes its cursor. Implementations own parsing, cursor state,
/// and backing storage; callers must not depend on representation-specific
/// offsets or buffers.
///
/// After a positioning or navigation operation, `None` from [`Self::error`]
/// means that the cursor identifies a valid entry. [`table::Error::Eof`] is the
/// normal navigation boundary. Any other error is a decoder or corruption
/// failure. Because the public table-iterator contract has no fallible
/// navigation channel, the enclosing table iterator fails stop instead of
/// allowing that error to look like EOF or a missing key.
pub(super) trait BlockIterator: Send {
    /// Returns the cursor state after the most recent positioning operation.
    fn error(&self) -> &Option<table::Error>;

    /// Positions at the first entry whose key is greater than or equal to
    /// `key`, or at EOF when no such entry exists.
    fn seek(&mut self, key: InnerKey<'_>);

    /// Positions at the first entry.
    fn seek_to_first(&mut self);

    /// Positions at the last entry.
    fn seek_to_last(&mut self);

    /// Moves one entry forward from a valid cursor, setting EOF at the upper
    /// boundary.
    fn next(&mut self);

    /// Moves one entry backward from a valid cursor, setting EOF at the lower
    /// boundary.
    fn prev(&mut self);

    /// Returns whether one immediate [`Self::next`] call leaves the cursor on
    /// a valid entry in this block.
    fn has_next(&self) -> bool;

    /// Returns whether one immediate [`Self::prev`] call leaves the cursor on
    /// a valid entry in this block.
    fn has_prev(&self) -> bool;

    /// Replaces `dst` with the key at the valid current entry.
    fn copy_key_into(&self, dst: &mut BytesMut);

    /// Returns whether the valid current entry has `key`.
    ///
    /// This avoids exposing format-specific key storage to old-version
    /// navigation, where the cursor can already be positioned at the next key.
    fn key_equals(&self, key: InnerKey<'_>) -> bool;

    /// Returns the first linked old-version number for the current entry.
    ///
    /// `None` means that no old-version link exists. `Some(version)` is always
    /// non-zero and identifies the first corresponding entry in the
    /// old-version section.
    fn first_old_version(&self) -> Option<u64>;

    /// Returns whether the current entry links to an old-version entry without
    /// resolving that link.
    fn has_old_version(&self) -> bool;

    /// Returns the version of the valid current entry without reading or
    /// materializing its value payload.
    fn value_version(&self) -> u64;

    /// Returns the current value's metadata flags without materializing it.
    fn value_meta(&self) -> u8;

    /// Returns the payload length, excluding the value header and user
    /// metadata. Columnized formats may prepare row descriptors without
    /// encoding bytes.
    fn value_len(&self) -> usize;

    /// Encodes the value at the valid current entry into `dst`.
    fn encode_value_into(&mut self, dst: &mut Vec<u8>) {
        let value = self.value();
        dst.resize(value.encoded_size(), 0);
        value.encode(dst.as_mut_slice());
    }

    /// Returns the value at the valid current entry.
    ///
    /// Any backing memory referenced by the returned value remains valid until
    /// the next mutable iterator operation or until the iterator is dropped.
    fn value(&self) -> Value;
}

/// Adapts one cached immutable block representation to a concrete mutable
/// block iterator. `TableIterator` remains generic over this trait, so format
/// dispatch never enters row navigation.
pub(super) trait SstBlockIterator: BlockIterator + Sized {
    const FORMAT: BlockFormat;

    /// Attaches a query-local cursor to one cached immutable block.
    fn attach(block: DataBlockHandle) -> table::Result<Self>;
}

#[inline]
fn has_next_index(index: i32, num_entries: usize) -> bool {
    index
        .checked_add(1)
        .is_some_and(|next| next >= 0 && (next as usize) < num_entries)
}

#[inline]
fn advance_index(index: i32) -> i32 {
    index.saturating_add(1)
}

#[cfg(test)]
mod tests {
    use super::{advance_index, has_next_index};

    #[test]
    fn test_cursor_index_boundaries() {
        assert!(has_next_index(-1, 100));
        assert!(has_next_index(98, 100));
        assert!(!has_next_index(99, 100));
        assert!(!has_next_index(100, 100));

        let max_entries = i32::MAX as usize;
        assert!(has_next_index(i32::MAX - 2, max_entries));
        assert!(!has_next_index(i32::MAX - 1, max_entries));
        assert!(!has_next_index(i32::MAX, max_entries));
        assert_eq!(advance_index(i32::MAX), i32::MAX);
    }
}

/// Iterator over one Block V1 payload.
#[derive(Default)]
pub(super) struct BlockV1Iterator {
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

impl fmt::Debug for BlockV1Iterator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BlockV1Iterator")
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

impl BlockV1Iterator {
    fn open(body: Bytes) -> table::Result<Self> {
        let mut iter = Self::default();
        iter.set_block(body);
        if let Some(err) = iter.err.take() {
            return Err(err);
        }
        Ok(iter)
    }

    fn set_block(&mut self, b: Bytes) {
        self.b = b;
        self.err = None;
        self.idx = 0;
        self.num_entries = 0;
        self.entry_offs = Bytes::new();
        self.common_prefix_addr = LocalAddr::default();
        self.entries_data_addr = LocalAddr::default();
        self.reset_current_entry();
        if let Err(err) = self.load_entries() {
            self.err = Some(err);
        }
    }

    fn reset_current_entry(&mut self) {
        self.diff_key_addr = LocalAddr::default();
        self.meta = 0;
        self.ver = 0;
        self.old_ver = 0;
        self.user_meta_len = 0;
        self.val_addr = LocalAddr::default();
    }

    fn load_entries(&mut self) -> table::Result<()> {
        const FIXED_HEADER_LEN: usize = 2 * mem::size_of::<u32>();

        let data = self.b.chunk();
        if data.len() < FIXED_HEADER_LEN + mem::size_of::<u16>() {
            return Err(table::Error::InvalidFileSize);
        }
        let format_id = LittleEndian::read_u32(data);
        if format_id != BLOCK_V1_FORMAT_ID {
            return Err(table::Error::Other(format!(
                "expected SST Block V1 format {BLOCK_V1_FORMAT_ID}, got {format_id}"
            )));
        }

        self.num_entries = LittleEndian::read_u32(&data[mem::size_of::<u32>()..]) as usize;
        if self.num_entries == 0 {
            return Err(table::Error::Other(
                "SST Block V1 must contain at least one entry".to_owned(),
            ));
        }

        let entry_offs_len = self
            .num_entries
            .checked_mul(mem::size_of::<u32>())
            .ok_or(table::Error::InvalidFileSize)?;
        let entry_offs_end = FIXED_HEADER_LEN
            .checked_add(entry_offs_len)
            .ok_or(table::Error::InvalidFileSize)?;
        let common_prefix_off = entry_offs_end
            .checked_add(mem::size_of::<u16>())
            .ok_or(table::Error::InvalidFileSize)?;
        if common_prefix_off > data.len() {
            return Err(table::Error::InvalidFileSize);
        }

        self.entry_offs = self.b.slice(FIXED_HEADER_LEN..entry_offs_end);
        if LittleEndian::read_u32(self.entry_offs.chunk()) != 0 {
            return Err(table::Error::Other(
                "SST Block V1 first entry offset must be zero".to_owned(),
            ));
        }
        let common_prefix_len =
            LittleEndian::read_u16(&data[entry_offs_end..common_prefix_off]) as usize;
        let entries_data_off = common_prefix_off
            .checked_add(common_prefix_len)
            .ok_or(table::Error::InvalidFileSize)?;
        if entries_data_off >= data.len() {
            return Err(table::Error::InvalidFileSize);
        }
        let last_entry_off = self.get_entry_off(self.num_entries - 1);
        if last_entry_off >= data.len() - entries_data_off {
            return Err(table::Error::InvalidFileSize);
        }

        self.common_prefix_addr = LocalAddr::new(common_prefix_off, entries_data_off);
        self.entries_data_addr = LocalAddr::new(entries_data_off, self.b.len());
        Ok(())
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

    fn get_entry_addr(&self, i: usize) -> table::Result<LocalAddr> {
        if i >= self.num_entries() {
            return Err(table::Error::InvalidFileSize);
        }
        let addr = self.entries_data_addr;
        let start_off = self.get_entry_off(i);
        let end_off = if i + 1 < self.num_entries() {
            self.get_entry_off(i + 1)
        } else {
            addr.len()
        };
        if start_off >= end_off || end_off > addr.len() {
            return Err(table::Error::InvalidFileSize);
        }
        let start = addr
            .start
            .checked_add(start_off)
            .ok_or(table::Error::InvalidFileSize)?;
        let end = addr
            .start
            .checked_add(end_off)
            .ok_or(table::Error::InvalidFileSize)?;
        Ok(LocalAddr::new(start, end))
    }

    fn set_idx(&mut self, i: i32) {
        self.idx = i;
        if i >= self.num_entries() as i32 || i < 0 {
            self.err = Some(table::Error::Eof);
            return;
        }
        self.err = self.load_entry(i as usize).err();
    }

    fn load_entry(&mut self, i: usize) -> table::Result<()> {
        let cur_entry_addr = self.get_entry_addr(i)?;
        let entry_data = cur_entry_addr.get(self.b.chunk());

        let diff_key_len = LittleEndian::read_u16(
            entry_data
                .get(..mem::size_of::<u16>())
                .ok_or(table::Error::InvalidFileSize)?,
        ) as usize;
        let diff_key_start = cur_entry_addr.start + 2;
        let diff_key_end = diff_key_start
            .checked_add(diff_key_len)
            .ok_or(table::Error::InvalidFileSize)?;
        let mut field_off = mem::size_of::<u16>()
            .checked_add(diff_key_len)
            .ok_or(table::Error::InvalidFileSize)?;
        let meta = *entry_data
            .get(field_off)
            .ok_or(table::Error::InvalidFileSize)?;
        field_off += 1;
        let version_end = field_off
            .checked_add(VALUE_VERSION_LEN)
            .ok_or(table::Error::InvalidFileSize)?;
        let ver = Value::get_version(
            entry_data
                .get(field_off..version_end)
                .ok_or(table::Error::InvalidFileSize)?,
        );
        field_off = version_end;
        let old_ver = if is_old_version(meta) {
            let old_version_end = field_off
                .checked_add(VALUE_VERSION_LEN)
                .ok_or(table::Error::InvalidFileSize)?;
            let version = Value::get_version(
                entry_data
                    .get(field_off..old_version_end)
                    .ok_or(table::Error::InvalidFileSize)?,
            );
            field_off = old_version_end;
            version
        } else {
            0
        };
        let user_meta_len = *entry_data
            .get(field_off)
            .ok_or(table::Error::InvalidFileSize)?;
        field_off += 1;
        if entry_data.len() - field_off < user_meta_len as usize {
            return Err(table::Error::InvalidFileSize);
        }
        let val_start = cur_entry_addr
            .start
            .checked_add(field_off)
            .ok_or(table::Error::InvalidFileSize)?;

        self.diff_key_addr = LocalAddr::new(diff_key_start, diff_key_end);
        self.meta = meta;
        self.ver = ver;
        self.old_ver = old_ver;
        self.user_meta_len = user_meta_len;
        self.val_addr = LocalAddr::new(val_start, cur_entry_addr.end);
        Ok(())
    }

    fn is_empty(&self) -> bool {
        self.b.is_empty()
    }
}

impl SstBlockIterator for BlockV1Iterator {
    const FORMAT: BlockFormat = BlockFormat::BlockV1;

    fn attach(block: DataBlockHandle) -> table::Result<Self> {
        Self::open(block.into_block_v1()?)
    }
}

impl BlockIterator for BlockV1Iterator {
    fn error(&self) -> &Option<table::Error> {
        &self.err
    }

    fn seek(&mut self, key: InnerKey<'_>) {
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
        let mut left = 0;
        let mut right = self.num_entries();
        while left < right {
            let mid = (left + right) / 2;
            self.set_idx(mid as i32);
            if self.err.is_some() {
                // Preserve the first decoder error. Continuing the search could
                // overwrite it with a later valid position or EOF and make a
                // corrupted block look like a miss.
                return;
            }
            if self.get_diff_key() < diff_key {
                left = mid + 1;
            } else {
                right = mid;
            }
        }
        self.set_idx(left as i32);
    }

    fn seek_to_first(&mut self) {
        self.set_idx(0);
    }

    fn seek_to_last(&mut self) {
        self.set_idx(self.num_entries() as i32 - 1);
    }

    fn next(&mut self) {
        self.set_idx(advance_index(self.idx));
    }

    fn prev(&mut self) {
        self.set_idx(self.idx - 1);
    }

    fn has_next(&self) -> bool {
        !self.is_empty() && has_next_index(self.idx, self.num_entries())
    }

    fn has_prev(&self) -> bool {
        !self.is_empty() && self.idx > 0
    }

    fn copy_key_into(&self, dst: &mut BytesMut) {
        dst.clear();
        dst.extend_from_slice(self.get_common_prefix().deref());
        dst.extend_from_slice(self.get_diff_key());
    }

    fn key_equals(&self, key: InnerKey<'_>) -> bool {
        let common_prefix = self.get_common_prefix();
        if common_prefix.len() + self.diff_key_addr.len() != key.len() {
            return false;
        }
        key.slice(0, common_prefix.len()) == common_prefix
            && &key[common_prefix.len()..] == self.get_diff_key()
    }

    fn first_old_version(&self) -> Option<u64> {
        (self.old_ver != 0).then_some(self.old_ver)
    }

    fn has_old_version(&self) -> bool {
        self.old_ver != 0
    }

    fn value_version(&self) -> u64 {
        self.ver
    }

    fn value_meta(&self) -> u8 {
        self.meta
    }

    fn value_len(&self) -> usize {
        self.value().value_len()
    }

    fn value(&self) -> Value {
        let buf = self.val_addr.get(self.b.chunk());
        Value::new_with_meta_version(self.meta, self.ver, self.user_meta_len, buf)
    }
}

#[cfg(test)]
mod block_v1_tests {
    use bytes::Bytes;

    use super::*;
    use crate::table::sstable::{BlockV1Builder, builder::BlockBuilder};

    // Helper function to create block data for testing using BlockBuilder
    // The generated block data does not include the checksum field.
    fn create_test_block_data(num_entries: usize) -> Bytes {
        let mut builder = BlockV1Builder::new();
        for i in 0..num_entries {
            let key = format!("key{}", i);
            let value = format!("value{}", i);
            builder.add_entry(
                key.as_bytes(),
                Value::new_with_version(value.as_bytes(), 0),
                None,
            );
        }
        let mut block_data = Vec::new();
        builder.finish_into(&mut block_data).unwrap();
        Bytes::from(block_data)
    }

    #[test]
    fn test_block_iterator_set_block() {
        let mut iterator = BlockV1Iterator::default();
        let block_data = create_test_block_data(2); // Create block data with 2 entries
        iterator.set_block(block_data.clone());

        assert_eq!(iterator.b, block_data);
        assert!(iterator.err.is_none());
        assert_eq!(iterator.idx, 0);
        assert_eq!(iterator.num_entries, 2);
    }

    #[test]
    fn test_block_iterator_load_entries() {
        let mut iterator = BlockV1Iterator::default();
        let block_data = create_test_block_data(2); // Create block data with 2 entries
        iterator.set_block(block_data);
        iterator.load_entries().unwrap();

        assert_eq!(iterator.num_entries, 2);
        assert!(!iterator.entry_offs.is_empty());
        assert_eq!(iterator.entry_offs.len(), 2 * mem::size_of::<u32>()); // Each entry offset is a u32
    }

    #[test]
    fn test_block_iterator_seek() {
        let mut iterator = BlockV1Iterator::default();
        let block_data = create_test_block_data(3); // Create block data with 3 entries
        iterator.set_block(block_data);
        iterator.load_entries().unwrap();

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
        let mut iterator = BlockV1Iterator::default();
        let block_data = create_test_block_data(3); // Create block data with 3 entries
        iterator.set_block(block_data);
        iterator.load_entries().unwrap();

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
        let mut iterator = BlockV1Iterator::default();
        let block_data = create_test_block_data(3); // Create block data with 3 entries
        iterator.set_block(block_data);
        iterator.load_entries().unwrap();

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
        let mut iterator = BlockV1Iterator::default();
        let block_data = create_test_block_data(3); // Create block data with 3 entries
        iterator.set_block(block_data);
        iterator.load_entries().unwrap();

        iterator.seek_to_first();
        assert_eq!(iterator.idx, 0); // Should point to the first entry
    }

    #[test]
    fn test_block_iterator_seek_to_last() {
        let mut iterator = BlockV1Iterator::default();
        let block_data = create_test_block_data(3); // Create block data with 3 entries
        iterator.set_block(block_data);
        iterator.load_entries().unwrap();

        iterator.seek_to_last();
        assert_eq!(iterator.idx, 2); // Should point to the last entry
    }
}
