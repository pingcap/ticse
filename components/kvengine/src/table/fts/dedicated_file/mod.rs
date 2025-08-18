// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

pub mod builder;
use anyhow::{bail, Result};
pub use builder::*;
use bytes::{Buf, BufMut};
use crc32fast::Hasher;
// Depends on fastbloom 0.14.0+ and bincode
use fastbloom::BloomFilter;
use kvenginepb::fts;
use once_cell::sync::OnceCell;

pub const DEDICATED_FILE_MAGIC: u32 = 0xFDED1CA7;
pub const FOOTER_SIZE: usize = 52;
pub const HANDLE_BLOCK_TARGET_SIZE: usize = 1024 * 1024;

#[derive(Debug, PartialEq, Clone)]
pub struct Footer {
    pub format_version: u8,
    pub checksum_type: u8,
    pub data_block_offset: u64,
    pub pk_filter_block_offset: u64,
    pub handle_index_block_offset: u64,
    pub property_block_offset: u64,
}

impl Footer {
    pub fn encode(&self, buf: &mut [u8]) -> Result<()> {
        if buf.len() < FOOTER_SIZE {
            bail!(
                "Buffer is too small. Minimum size: {}, actual size: {}",
                FOOTER_SIZE,
                buf.len()
            );
        }
        let mut writer = &mut buf[..];
        writer.put_u8(self.format_version);
        writer.put_u8(self.checksum_type);
        writer.put(&[0u8; 6][..]);
        writer.put_u32(0);
        writer.put_u32(0);
        writer.put_u64(self.data_block_offset);
        writer.put_u64(self.pk_filter_block_offset);
        writer.put_u64(self.handle_index_block_offset);
        writer.put_u64(self.property_block_offset);
        writer.put_u32(DEDICATED_FILE_MAGIC);
        Ok(())
    }
    pub fn decode(buf: &[u8]) -> Result<Self> {
        if buf.len() < FOOTER_SIZE {
            bail!(
                "Buffer is too small. Minimum size: {}, actual size: {}",
                FOOTER_SIZE,
                buf.len()
            );
        }
        let mut reader = &buf[..];
        let s = Self {
            format_version: reader.get_u8(),
            checksum_type: reader.get_u8(),
            data_block_offset: {
                reader.advance(6);
                let _ = reader.get_u32();
                let _ = reader.get_u32();
                reader.get_u64()
            },
            pk_filter_block_offset: reader.get_u64(),
            handle_index_block_offset: reader.get_u64(),
            property_block_offset: reader.get_u64(),
        };
        if reader.get_u32() != DEDICATED_FILE_MAGIC {
            bail!(
                "Invalid magic number. Expected: {:#X}, found: {:#X}",
                DEDICATED_FILE_MAGIC,
                reader.get_u32()
            );
        }
        Ok(s)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct HandleData {
    pub versions: Vec<u64>,
    pub delete_marks: Vec<u8>,
}

pub struct DedicatedFileReader<'a> {
    buffer: &'a [u8],
    footer: Footer,
    pk_filter_cache: OnceCell<BloomFilter>,
}

impl<'a> DedicatedFileReader<'a> {
    pub fn new(buffer: &'a [u8]) -> Result<Self> {
        if buffer.len() < FOOTER_SIZE {
            bail!(
                "Buffer is too small. Minimum size: {}, actual size: {}",
                FOOTER_SIZE,
                buffer.len()
            );
        }
        let footer_offset = buffer.len() - FOOTER_SIZE;
        let footer_buf = &buffer[footer_offset..];
        let expected_footer_checksum = calculate_checksum(&footer_buf[..8]);
        if (&footer_buf[8..12]).get_u32() != expected_footer_checksum {
            bail!(
                "Footer checksum mismatch. Expected: {}, found: {}",
                expected_footer_checksum,
                (&footer_buf[8..12]).get_u32()
            );
        }
        let footer = Footer::decode(footer_buf)?;
        let meta_end = footer_offset;
        let meta_start = footer.pk_filter_block_offset as usize;
        if meta_end < meta_start {
            bail!(
                "Buffer is too small. Minimum size: {}, actual size: {}",
                meta_start,
                meta_end
            );
        }
        let expected_meta_checksum = calculate_checksum(&buffer[meta_start..meta_end]);
        if (&footer_buf[12..16]).get_u32() != expected_meta_checksum {
            bail!(
                "Metadata checksum mismatch. Expected: {}, found: {}",
                expected_meta_checksum,
                (&footer_buf[12..16]).get_u32()
            );
        }
        Ok(Self {
            buffer,
            footer,
            pk_filter_cache: OnceCell::new(),
        })
    }

    pub fn footer(&self) -> &Footer {
        &self.footer
    }

    pub fn properties(&self) -> Result<fts::PropertyBlock> {
        Ok(protobuf::parse_from_bytes::<fts::PropertyBlock>(
            &self.buffer
                [self.footer.property_block_offset as usize..self.buffer.len() - FOOTER_SIZE],
        )?)
    }

    pub fn handle_index(&self) -> Result<fts::HandleIndexBlock> {
        Ok(protobuf::parse_from_bytes::<fts::HandleIndexBlock>(
            &self.buffer[self.footer.handle_index_block_offset as usize
                ..self.footer.property_block_offset as usize],
        )?)
    }

    fn pk_filter_bytes(&self) -> &'a [u8] {
        &self.buffer[self.footer.pk_filter_block_offset as usize
            ..self.footer.handle_index_block_offset as usize]
    }

    pub fn check_pk_filter(&self, key: &[u8]) -> Result<bool> {
        let filter = self.pk_filter_cache.get_or_try_init(|| {
            let bytes = self.pk_filter_bytes();
            if bytes.is_empty() {
                return Ok(BloomFilter::with_num_bits(8).expected_items(0));
            }
            // Use bincode for deserialization
            bincode::deserialize(bytes).map_err(|e| e)
        })?;
        Ok(filter.contains(key))
    }

    pub fn contains_handle(&self, key: &[u8]) -> Result<bool> {
        if !self.check_pk_filter(key)? {
            return Ok(false);
        }
        let handle_index = self.handle_index()?;
        if handle_index.handle_block_start_key.is_empty() {
            return Ok(false);
        }
        let block_idx = handle_index
            .handle_block_start_key
            .partition_point(|sk| sk.as_slice() <= key)
            .saturating_sub(1);
        if key < handle_index.handle_block_start_key[block_idx].as_slice() {
            return Ok(false);
        }
        let offsets = &handle_index.handle_block_offset;
        if block_idx + 1 >= offsets.len() {
            bail!("Handle index is malformed");
        }
        let mut block_data =
            &self.buffer[offsets[block_idx] as usize..offsets[block_idx + 1] as usize];
        while block_data.has_remaining() && block_data.remaining() > 8 {
            let key_len = block_data.get_u32() as usize;
            if block_data.remaining() < key_len {
                break;
            }
            let current_key = &block_data[..key_len];
            block_data.advance(key_len);
            if current_key == key {
                return Ok(true);
            }
            let versions_len = block_data.get_u32() as usize;
            block_data.advance(versions_len * 8);
            let deletes_len = block_data.get_u32() as usize;
            block_data.advance(deletes_len);
            if block_data.remaining() == 0 {
                break;
            }
        }
        Ok(false)
    }
}

fn calculate_checksum(data: &[u8]) -> u32 {
    let mut hasher = Hasher::new();
    hasher.update(data);
    hasher.finalize()
}

#[cfg(test)]
mod tests {
    use std::convert::TryInto;

    use super::*;
    fn make_common_handle_key(i: u32) -> Vec<u8> {
        format!("handle_{:04}", i).into_bytes()
    }
    fn make_handle_data(i: u32) -> HandleData {
        HandleData {
            versions: vec![i as u64, (i + 1) as u64],
            delete_marks: vec![(i % 2) as u8],
        }
    }

    // Helper function for int handle tests
    fn make_int_handle_key(i: u64) -> Vec<u8> {
        i.to_be_bytes().to_vec()
    }

    #[test]
    fn test_roundtrip_happy_path() {
        let mut builder = DedicatedFileBuilder::new(b"lp_1".to_vec(), false, 0.01);
        builder.add_handle(make_common_handle_key(1), make_handle_data(1));
        builder.add_handle(make_common_handle_key(10), make_handle_data(10));
        builder.add_handle(make_common_handle_key(5), make_handle_data(5));
        builder.set_index_data(b"tantivy_index_goes_here".to_vec());
        let buffer = builder.build().unwrap();
        let reader = DedicatedFileReader::new(&buffer).unwrap();
        let props = reader.properties().unwrap();
        assert_eq!(props.get_lp_key(), b"lp_1");
        assert!(reader.contains_handle(&make_common_handle_key(1)).unwrap());
        assert!(reader.contains_handle(&make_common_handle_key(5)).unwrap());
        assert!(reader.contains_handle(&make_common_handle_key(10)).unwrap());
        assert!(!reader.contains_handle(&make_common_handle_key(99)).unwrap());
    }

    #[test]
    fn test_pk_filter_logic() {
        let mut builder = DedicatedFileBuilder::new(b"lp_filter_test".to_vec(), false, 0.0001);
        let key_count = 1000;
        for i in 0..key_count {
            builder.add_handle(make_common_handle_key(i), make_handle_data(i));
        }
        let buffer = builder.build().unwrap();
        let reader = DedicatedFileReader::new(&buffer).unwrap();
        for i in 0..key_count {
            assert!(reader.check_pk_filter(&make_common_handle_key(i)).unwrap());
            assert!(reader.contains_handle(&make_common_handle_key(i)).unwrap());
        }
        let mut false_positives = 0;
        let test_count = 10000;
        for i in key_count..(key_count + test_count) {
            let non_existent_key = make_common_handle_key(i);
            assert!(!reader.contains_handle(&non_existent_key).unwrap());
            if reader.check_pk_filter(&non_existent_key).unwrap() {
                false_positives += 1;
            }
        }
        let fp_rate = false_positives as f64 / test_count as f64;
        println!("False positive rate: {}", fp_rate);
        assert!(fp_rate < 0.01, "False positive rate is too high!");
    }

    #[test]
    fn test_roundtrip_empty_handles() {
        let builder = DedicatedFileBuilder::new(b"lp_2".to_vec(), true, 0.01);
        let buffer = builder.build().unwrap();
        let reader = DedicatedFileReader::new(&buffer).unwrap();
        assert_eq!(reader.properties().unwrap().get_lp_key(), b"lp_2");
        assert!(!reader.check_pk_filter(b"any_handle").unwrap());
        assert!(!reader.contains_handle(b"any_handle").unwrap());
        assert!(
            reader
                .handle_index()
                .unwrap()
                .handle_block_start_key
                .is_empty()
        );
    }

    #[test]
    fn test_single_common_handle_block() {
        let mut builder = DedicatedFileBuilder::new(b"lp_single_block".to_vec(), false, 0.01);

        // Add 1000 handles, total size is much less than 1MB, ensuring only one block
        for i in 0..1000 {
            builder.add_handle(make_common_handle_key(i), make_handle_data(i));
        }

        let buffer = builder.build().unwrap();
        let reader = DedicatedFileReader::new(&buffer).unwrap();

        // Verify the structure of the index block
        let handle_index = reader.handle_index().unwrap();
        assert_eq!(
            handle_index.handle_block_start_key.len(),
            1,
            "Should have exactly one handle block start key"
        );
        assert_eq!(
            handle_index.handle_block_offset.len(),
            2,
            "Should have start and end offsets for one block"
        );

        // Verify the data
        assert!(
            reader.contains_handle(&make_common_handle_key(0)).unwrap(),
            "Should find first key"
        );
        assert!(
            reader
                .contains_handle(&make_common_handle_key(500))
                .unwrap(),
            "Should find a middle key"
        );
        assert!(
            reader
                .contains_handle(&make_common_handle_key(999))
                .unwrap(),
            "Should find last key"
        );
        assert!(
            !reader
                .contains_handle(&make_common_handle_key(1000))
                .unwrap(),
            "Should not find a non-existent key"
        );
    }

    #[test]
    fn test_multiple_common_handle_blocks() {
        let mut builder = DedicatedFileBuilder::new(b"lp_multi_block".to_vec(), false, 0.01);

        // One handle is about 40 bytes. To create more than 2MB of data (to guarantee
        // at least 3 blocks), we need 2 * 1024 * 1024 / 40 = ~52428 handles. We
        // use 60000 to be sure.
        let key_count = 60000;
        for i in 0..key_count {
            builder.add_handle(make_common_handle_key(i), make_handle_data(i));
        }

        let buffer = builder.build().unwrap();
        let reader = DedicatedFileReader::new(&buffer).unwrap();

        // Verify the structure of the index block
        let handle_index = reader.handle_index().unwrap();
        assert!(
            handle_index.handle_block_start_key.len() > 1,
            "Should have multiple handle block start keys"
        );
        assert_eq!(
            handle_index.handle_block_start_key.len() + 1,
            handle_index.handle_block_offset.len(),
            "Offsets count should be keys count + 1"
        );

        // --- Core verification: searching across blocks ---

        // 1. Find the first and last elements of the first block
        let first_key_of_block0 = make_common_handle_key(0);
        assert_eq!(
            handle_index.handle_block_start_key[0], first_key_of_block0,
            "First block should start with key 0"
        );
        assert!(
            reader.contains_handle(&first_key_of_block0).unwrap(),
            "Should find the very first key"
        );

        // 2. Find the boundary of the second block
        let first_key_of_block1 = handle_index.handle_block_start_key[1].clone();

        // In Rust, the key "handle_xxxx" converted from an integer `i` is
        // lexicographically ordered. So we can find the adjacent key by parsing
        // the key.
        let key_string = String::from_utf8(first_key_of_block1.clone()).unwrap();
        let key_num: u32 = key_string.split('_').nth(1).unwrap().parse().unwrap();
        let key_just_before_block1 = make_common_handle_key(key_num - 1);

        assert!(
            reader.contains_handle(&first_key_of_block1).unwrap(),
            "Should find the first key of the second block"
        );
        assert!(
            reader.contains_handle(&key_just_before_block1).unwrap(),
            "Should find the key just before the second block (in the first block)"
        );

        // 3. Find the last element of the last block
        let last_key = make_common_handle_key(key_count - 1);
        assert!(
            reader.contains_handle(&last_key).unwrap(),
            "Should find the very last key"
        );

        // 4. Find a non-existent key
        let non_existent_key = make_common_handle_key(key_count);
        assert!(
            !reader.contains_handle(&non_existent_key).unwrap(),
            "Should not find a key outside the total range"
        );
    }

    #[test]
    fn test_int_handle_metadata_flag() {
        // This test only verifies that the is_int_handle flag is stored and read
        // correctly
        let mut builder = DedicatedFileBuilder::new(b"lp_int_handle_meta".to_vec(), true, 0.01);

        // We can use a u64 to represent an int handle, then convert it to bytes
        let int_handle_key = 1234567890_u64.to_be_bytes().to_vec();
        builder.add_handle(int_handle_key.clone(), make_handle_data(1));

        let buffer = builder.build().unwrap();
        let reader = DedicatedFileReader::new(&buffer).unwrap();

        // Core assertion: verify metadata
        let props = reader.properties().unwrap();
        assert!(
            props.get_is_int_handle(),
            "is_int_handle flag should be true"
        );

        // Also, verify that the data can still be found
        assert!(reader.contains_handle(&int_handle_key).unwrap());
    }

    #[test]
    fn test_generic_handle_types_are_just_bytes() {
        // This test proves our implementation treats different handle types equally
        let mut builder = DedicatedFileBuilder::new(b"lp_generic_handles".to_vec(), false, 0.01);

        // 1. An "int handle" (u64 -> bytes)
        let int_handle = 999_u64.to_be_bytes().to_vec();
        builder.add_handle(int_handle.clone(), make_handle_data(999));

        // 2. A "common handle" (string -> bytes)
        let common_handle = "user_id:123,tenant_id:456".as_bytes().to_vec();
        builder.add_handle(common_handle.clone(), make_handle_data(123));

        // 3. A regular string handle
        let simple_string_handle = make_common_handle_key(500);
        builder.add_handle(simple_string_handle.clone(), make_handle_data(500));

        let buffer = builder.build().unwrap();
        let reader = DedicatedFileReader::new(&buffer).unwrap();

        // Verify all types of handles can be found correctly
        assert!(
            reader.contains_handle(&int_handle).unwrap(),
            "Should find the int handle"
        );
        assert!(
            reader.contains_handle(&common_handle).unwrap(),
            "Should find the common handle"
        );
        assert!(
            reader.contains_handle(&simple_string_handle).unwrap(),
            "Should find the simple string handle"
        );

        // Verify a non-existent handle
        let non_existent_int_handle = 1000_u64.to_be_bytes().to_vec();
        assert!(
            !reader.contains_handle(&non_existent_int_handle).unwrap(),
            "Should not find a non-existent int handle"
        );
    }

    #[test]
    fn test_single_int_handle_block() {
        let mut builder = DedicatedFileBuilder::new(b"lp_single_int_block".to_vec(), true, 0.01);

        // A u64 handle is 8 bytes, plus data, an entry is about 30 bytes.
        // 1000 entries (~30KB) is much smaller than 1MB, ensuring only one block.
        for i in 0..1000_u64 {
            builder.add_handle(make_int_handle_key(i), make_handle_data(i as u32));
        }

        let buffer = builder.build().unwrap();
        let reader = DedicatedFileReader::new(&buffer).unwrap();

        // Verify the structure of the index block
        let handle_index = reader.handle_index().unwrap();
        assert_eq!(
            handle_index.handle_block_start_key.len(),
            1,
            "Should have exactly one int handle block"
        );
        assert_eq!(
            handle_index.handle_block_offset.len(),
            2,
            "Should have start and end offsets for one block"
        );

        // Verify the data
        assert!(
            reader.contains_handle(&make_int_handle_key(0)).unwrap(),
            "Should find first int key"
        );
        assert!(
            reader.contains_handle(&make_int_handle_key(500)).unwrap(),
            "Should find a middle int key"
        );
        assert!(
            reader.contains_handle(&make_int_handle_key(999)).unwrap(),
            "Should find last int key"
        );
        assert!(
            !reader.contains_handle(&make_int_handle_key(1000)).unwrap(),
            "Should not find a non-existent int key"
        );
    }

    #[test]
    fn test_multiple_int_handle_blocks() {
        let mut builder = DedicatedFileBuilder::new(b"lp_multi_int_block".to_vec(), true, 0.01);

        // An int handle entry is about 30-40 bytes.
        // 70000 entries will produce more than 2MB of data, enough to create multiple
        // blocks.
        let key_count = 70000_u64;
        for i in 0..key_count {
            builder.add_handle(make_int_handle_key(i), make_handle_data(i as u32));
        }

        let buffer = builder.build().unwrap();
        let reader = DedicatedFileReader::new(&buffer).unwrap();

        // Verify the structure of the index block
        let handle_index = reader.handle_index().unwrap();
        assert!(
            handle_index.handle_block_start_key.len() > 1,
            "Should have multiple int handle blocks"
        );
        assert_eq!(
            handle_index.handle_block_start_key.len() + 1,
            handle_index.handle_block_offset.len(),
            "Offsets count should be keys count + 1"
        );

        // --- Core verification: searching across blocks ---

        // 1. Find the first element of the first block
        let first_key = make_int_handle_key(0);
        assert_eq!(
            handle_index.handle_block_start_key[0], first_key,
            "First block should start with key 0"
        );
        assert!(
            reader.contains_handle(&first_key).unwrap(),
            "Should find the very first int key"
        );

        // 2. Find the boundary of the second block
        // `to_be_bytes()` (Big-Endian) ensures that the byte order is consistent with
        // the numerical order.
        let first_key_of_block1_bytes = &handle_index.handle_block_start_key[1];
        let key_num_block1 =
            u64::from_be_bytes(first_key_of_block1_bytes.as_slice().try_into().unwrap());
        let key_just_before_block1 = make_int_handle_key(key_num_block1 - 1);

        assert!(
            reader.contains_handle(first_key_of_block1_bytes).unwrap(),
            "Should find the first key of the second block"
        );
        assert!(
            reader.contains_handle(&key_just_before_block1).unwrap(),
            "Should find the key just before the second block"
        );

        // 3. Find the last element of the last block
        let last_key = make_int_handle_key(key_count - 1);
        assert!(
            reader.contains_handle(&last_key).unwrap(),
            "Should find the very last key"
        );

        // 4. Find a non-existent key
        let non_existent_key = make_int_handle_key(key_count);
        assert!(
            !reader.contains_handle(&non_existent_key).unwrap(),
            "Should not find a key outside the total range"
        );
    }
}
