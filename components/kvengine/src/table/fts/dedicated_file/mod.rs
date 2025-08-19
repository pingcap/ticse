// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

pub mod builder;
use std::sync::Arc;

use anyhow::{anyhow, bail, Result};
pub use builder::*;
use bytes::{Buf, BufMut, Bytes};
use crc32fast::Hasher;
use kvenginepb::fts;
use once_cell::sync::OnceCell;
use xorf::{BinaryFuse8, Filter};

use crate::{table, table::file::File};

pub const DEDICATED_FILE_MAGIC: u32 = 0xFDED1CA7;
pub const FOOTER_SIZE: usize = 52;
pub const HANDLE_BLOCK_TARGET_SIZE: usize = 1024 * 1024;

#[derive(Debug, PartialEq, Clone)]
pub struct DedicatedFileFooter {
    pub format_version: u8,
    pub checksum_type: u8,
    pub data_block_offset: u64,
    pub pk_filter_block_offset: u64,
    pub handle_index_block_offset: u64,
    pub property_block_offset: u64,
}

impl DedicatedFileFooter {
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
        writer.put_u32_le(0);
        writer.put_u32_le(0);
        writer.put_u64_le(self.data_block_offset);
        writer.put_u64_le(self.pk_filter_block_offset);
        writer.put_u64_le(self.handle_index_block_offset);
        writer.put_u64_le(self.property_block_offset);
        writer.put_u32_le(DEDICATED_FILE_MAGIC);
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
                let _ = reader.get_u32_le();
                let _ = reader.get_u32_le();
                reader.get_u64_le()
            },
            pk_filter_block_offset: reader.get_u64_le(),
            handle_index_block_offset: reader.get_u64_le(),
            property_block_offset: reader.get_u64_le(),
        };
        if reader.get_u32_le() != DEDICATED_FILE_MAGIC {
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

pub struct DedicatedFileReader {
    file: Arc<dyn File>,
    footer: DedicatedFileFooter,
    pk_filter_cache: OnceCell<Option<BinaryFuse8>>,
    handle_index_cache: OnceCell<fts::DedicatedFileHandleIndexBlock>,
    properties_cache: OnceCell<fts::DedicatedFilePropertyBlock>,
}

impl DedicatedFileReader {
    pub fn new(file: Arc<dyn File>) -> Result<Self> {
        if file.size() < FOOTER_SIZE as u64 {
            bail!(
                "File is too small. Minimum size: {}, actual size: {}",
                FOOTER_SIZE,
                file.size()
            );
        }
        let footer_offset = file.size() - FOOTER_SIZE as u64;
        let footer_buf = file.read(footer_offset, FOOTER_SIZE)?;
        let expected_footer_checksum = calculate_checksum(&footer_buf[..8]);
        if (&footer_buf[8..12]).get_u32_le() != expected_footer_checksum {
            bail!(
                "Footer checksum mismatch. Expected: {}, found: {}",
                expected_footer_checksum,
                (&footer_buf[8..12]).get_u32_le()
            );
        }
        let footer = DedicatedFileFooter::decode(&footer_buf)?;
        let meta_end = footer_offset;
        let meta_start = footer.pk_filter_block_offset;
        if meta_end < meta_start {
            bail!(
                "File is too small. Minimum size: {}, actual size: {}",
                meta_start,
                meta_end
            );
        }
        let meta_buf = file.read(meta_start, (meta_end - meta_start) as usize)?;
        let expected_meta_checksum = calculate_checksum(&meta_buf);
        if (&footer_buf[12..16]).get_u32_le() != expected_meta_checksum {
            bail!(
                "Metadata checksum mismatch. Expected: {}, found: {}",
                expected_meta_checksum,
                (&footer_buf[12..16]).get_u32_le()
            );
        }
        Ok(Self {
            file,
            footer,
            pk_filter_cache: OnceCell::new(),
            handle_index_cache: OnceCell::new(),
            properties_cache: OnceCell::new(),
        })
    }

    pub fn footer(&self) -> &DedicatedFileFooter {
        &self.footer
    }

    pub fn properties(&self) -> Result<&fts::DedicatedFilePropertyBlock> {
        self.properties_cache.get_or_try_init(|| {
            let offset = self.footer.property_block_offset as u64;
            let len = self.file.size() - offset - (FOOTER_SIZE as u64);
            let data = self.file.read(offset, len as usize)?;
            Ok(protobuf::parse_from_bytes::<fts::DedicatedFilePropertyBlock>(&data)?)
        })
    }

    pub fn handle_index(&self) -> Result<&fts::DedicatedFileHandleIndexBlock> {
        self.handle_index_cache.get_or_try_init(|| {
            let offset = self.footer.handle_index_block_offset as u64;
            let len = self.footer.property_block_offset as u64 - offset;
            let data = self.file.read(offset, len as usize)?;
            Ok(protobuf::parse_from_bytes::<
                fts::DedicatedFileHandleIndexBlock,
            >(&data)?)
        })
    }

    fn pk_filter_bytes(&self) -> table::Result<Bytes> {
        let offset = self.footer.pk_filter_block_offset as u64;
        let len = self.footer.handle_index_block_offset as u64 - offset;
        self.file.read(offset, len as usize)
    }

    /// Read the index data (Tantivy index) from the data block
    pub fn read_index_data(&self) -> table::Result<Bytes> {
        let offset = self.footer.data_block_offset;
        let len = self.footer.pk_filter_block_offset - offset;
        self.file.read(offset, len as usize)
    }

    pub fn check_pk_filter(&self, key: &[u8]) -> Result<bool> {
        let filter = self.pk_filter_cache.get_or_try_init(|| {
            let bytes = self.pk_filter_bytes()?;
            if bytes.is_empty() {
                return Ok(None);
            }
            BinaryFuse8::try_from_bytes(&bytes)
                .map_err(|e| anyhow!("Bad PK filter: {}", e))
                .map(Some)
        })?;
        if let Some(filter) = filter {
            let hash = farmhash::fingerprint64(key);
            Ok(filter.contains(&hash))
        } else {
            Ok(false)
        }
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

        let block_start = offsets[block_idx];
        let block_end = offsets[block_idx + 1];
        let block_len = (block_end - block_start) as usize;
        if block_len < 8 {
            bail!("Handle block is too small to be valid");
        }
        let block_data_bytes = self.file.read(block_start, block_len)?;

        // --- Checksum Verification ---
        let mut trailer = &block_data_bytes[block_len - 8..];
        let stored_checksum = trailer.get_u32_le();
        let data_len = trailer.get_u32_le() as usize;

        if data_len + 8 != block_len {
            bail!(
                "Handle block corrupted: length mismatch. Expected data len: {}, block len: {}",
                block_len - 8,
                data_len
            );
        }

        let data_slice = &block_data_bytes[..data_len];
        let expected_checksum = calculate_checksum(data_slice);

        if expected_checksum != stored_checksum {
            bail!(
                "Handle block checksum mismatch. Expected: {}, found: {}",
                expected_checksum,
                stored_checksum
            );
        }
        // --- End Checksum Verification ---

        // --- Search Logic ---
        let mut block_data = data_slice;
        while block_data.has_remaining() {
            if block_data.remaining() < 4 {
                bail!("Handle block corrupted: truncated entry header");
            }
            let key_len = block_data.get_u32_le() as usize;
            if block_data.remaining() < key_len {
                bail!("Handle block corrupted: invalid key length");
            }
            let current_key = &block_data[..key_len];

            if current_key == key {
                return Ok(true);
            }

            // Skip the rest of the entry to get to the next one.
            block_data.advance(key_len);
            if block_data.remaining() < 4 {
                bail!("Handle block corrupted: missing versions count");
            }
            let versions_count = block_data.get_u32_le() as usize;
            let versions_size = versions_count * 8;
            if block_data.remaining() < versions_size {
                bail!("Handle block corrupted: missing versions data");
            }
            block_data.advance(versions_size);

            if block_data.remaining() < 4 {
                bail!("Handle block corrupted: missing deletes count");
            }
            let deletes_count = block_data.get_u32_le() as usize;
            if block_data.remaining() < deletes_count {
                bail!("Handle block corrupted: missing deletes data");
            }
            block_data.advance(deletes_count);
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
    pub const SCORE_SAMPLE_DOCS: &[&str] = &[
        // 0
        "machine learning machine learning machine learning",
        // 1
        "machine learning algorithms. Machine learning models. Machine learning optimization.",
        // 2
        "Machine learning (Machine learning (Machine learning (Machine learning (Machine learning (is used in AI. Machine learning (Machine learning (Machine learning (Machine learning (Machine learning (is used in AI. Machine learning (Machine learning (Machine learning (Machine learning (Machine learning (is used in AI. Machine learning ends.",
        // 3
        "Understanding machine learning: basics of learning from machines. Machine learning requires data.",
        // 4
        "machine learning",
        // 5
        "This 50-word document briefly mentions machine learning once. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. Generic text about AI. ",
        // 6
        "Learning machine learning machine. Learning machine applications.",
        // 7
        "Space Tourism: Risks and Opportunities - Private companies like SpaceX and Blue Origin are making suborbital flights accessible, but safety protocols remain a critical concern.",
        // 8
        "Sustainable Fashion Trends - Eco-friendly materials like mushroom leather and recycled polyester are reshaping the fashion industry’s environmental impact.",
        // 9
        "AI-powered tools are transforming medical imaging analysis. Deep learning algorithms now detect early-stage tumors with 95% accuracy.",
    ];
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
        let mut buffer = Vec::new();
        let mut builder = DedicatedFileBuilder::new(&mut buffer, b"lp_1".to_vec(), false);
        builder
            .write_index_data(b"tantivy_index_goes_here")
            .unwrap();
        builder
            .add_handle(&make_common_handle_key(1), &make_handle_data(1))
            .unwrap();
        builder
            .add_handle(&make_common_handle_key(10), &make_handle_data(10))
            .unwrap();
        builder
            .add_handle(&make_common_handle_key(5), &make_handle_data(5))
            .unwrap_err(); // Order check
        builder
            .add_handle(&make_common_handle_key(15), &make_handle_data(15))
            .unwrap();
        builder.finish().unwrap();

        let file = Arc::new(crate::table::file::InMemFile::new(1, buffer.into()));
        let reader = DedicatedFileReader::new(file).unwrap();
        let props = reader.properties().unwrap();
        assert_eq!(props.get_lp_key(), b"lp_1");
        assert!(reader.contains_handle(&make_common_handle_key(1)).unwrap());
        assert!(!reader.contains_handle(&make_common_handle_key(5)).unwrap());
        assert!(reader.contains_handle(&make_common_handle_key(10)).unwrap());
        assert!(reader.contains_handle(&make_common_handle_key(15)).unwrap());
        assert!(!reader.contains_handle(&make_common_handle_key(99)).unwrap());
    }

    #[test]
    fn test_roundtrip_happy_path_with_index_data() {
        let mut buffer = Vec::new();
        let mut builder = DedicatedFileBuilder::new(&mut buffer, b"lp_1".to_vec(), false);
        let mut index_writer = clara_fts::IndexWriterInMemory::new("STANDARD_V1").unwrap();
        for i in 0..SCORE_SAMPLE_DOCS.len() {
            index_writer.add_document(SCORE_SAMPLE_DOCS[i]).unwrap();
            builder
                .add_handle(
                    &make_common_handle_key(i as u32),
                    &make_handle_data(i as u32),
                )
                .unwrap();
        }
        let index_data = index_writer.finalize().unwrap();
        builder.write_index_data(index_data.as_slice()).unwrap();
        builder.finish().unwrap();

        let file = Arc::new(crate::table::file::InMemFile::new(1, buffer.into()));
        let reader = DedicatedFileReader::new(file).unwrap();
        let props = reader.properties().unwrap();
        assert_eq!(props.get_lp_key(), b"lp_1");

        // Test the index data read
        let index_data = reader.read_index_data().unwrap();

        // Verify we can create an IndexReader from the read data
        let index_reader = clara_fts::IndexReader::new_memory(index_data.to_vec()).unwrap();

        // Test searching in the index
        let mut results = Vec::new();
        index_reader
            .search_no_score(
                "machine learning",
                &clara_fts::BitmapFilter::all_match(),
                &mut results,
            )
            .unwrap();

        // Should find matches since we indexed SCORE_SAMPLE_DOCS which contains
        // "machine learning"
        assert!(
            !results.is_empty(),
            "Should find matches for 'machine learning' in the index"
        );

        // Verify the number of results matches the expected documents
        assert_eq!(
            results.len(),
            8,
            "Number of search results should match expected documents containing 'machine learning'"
        );
    }

    #[test]
    fn test_pk_filter_logic() {
        let mut buffer = Vec::new();
        let key_count = 1000;
        let mut builder = DedicatedFileBuilder::new(&mut buffer, b"lp_filter_test".to_vec(), false);
        builder.write_index_data(b"index").unwrap();
        for i in 0..key_count as u32 {
            builder
                .add_handle(&make_common_handle_key(i), &make_handle_data(i))
                .unwrap();
        }
        builder.finish().unwrap();

        let file = Arc::new(crate::table::file::InMemFile::new(1, buffer.into()));
        let reader = DedicatedFileReader::new(file).unwrap();
        for i in 0..key_count as u32 {
            assert!(reader.check_pk_filter(&make_common_handle_key(i)).unwrap());
            assert!(reader.contains_handle(&make_common_handle_key(i)).unwrap());
        }
        let mut false_positives = 0;
        let test_count = 10000;
        for i in (key_count as u32)..(key_count as u32 + test_count) {
            let non_existent_key = make_common_handle_key(i);
            assert!(!reader.contains_handle(&non_existent_key).unwrap());
            if reader.check_pk_filter(&non_existent_key).unwrap() {
                false_positives += 1;
            }
        }
        let fp_rate = false_positives as f64 / test_count as f64;
        println!("False positive rate: {}", fp_rate);
        // With XORF, the FP rate should be low, typically around 0.3%.
        // We check it's not abnormally high.
        assert!(fp_rate < 0.01, "False positive rate is too high!");
    }

    #[test]
    fn test_roundtrip_empty_handles() {
        let mut buffer = Vec::new();
        let builder = DedicatedFileBuilder::new(&mut buffer, b"lp_2".to_vec(), true);
        builder.finish().unwrap();

        let file = Arc::new(crate::table::file::InMemFile::new(1, buffer.into()));
        let reader = DedicatedFileReader::new(file).unwrap();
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
        let mut buffer = Vec::new();
        let mut builder = DedicatedFileBuilder::new(
            &mut buffer,
            b"lp_single_block".to_vec(),
            false, // common handle
        );
        builder
            .write_index_data(b"tantivy_index_single_block")
            .unwrap();

        let mut handles = Vec::new();
        for i in 0..1000 {
            handles.push((make_common_handle_key(i), make_handle_data(i)));
        }

        handles.sort_by(|a, b| a.0.cmp(&b.0));

        for (key, data) in handles {
            builder.add_handle(&key, &data).unwrap();
        }

        builder.finish().unwrap();

        let file = Arc::new(crate::table::file::InMemFile::new(1, buffer.into()));
        let reader = DedicatedFileReader::new(file).unwrap();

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
        let mut buffer = Vec::new();
        let mut builder = DedicatedFileBuilder::new(
            &mut buffer,
            b"lp_multi_block".to_vec(),
            false, // common handle
        );
        builder
            .write_index_data(b"tantivy_index_multi_block")
            .unwrap();

        // One handle is about 40 bytes. To create more than 2MB of data (to guarantee
        // at least 3 blocks), we need 2 * 1024 * 1024 / 40 = ~52428 handles. We
        // use 60000 to be sure.
        let key_count = 60000;

        let mut handles = Vec::new();
        for i in 0..key_count {
            handles.push((make_common_handle_key(i), make_handle_data(i)));
        }

        handles.sort_by(|a, b| a.0.cmp(&b.0));

        for (key, data) in handles {
            builder.add_handle(&key, &data).unwrap();
        }

        builder.finish().unwrap();

        let file = Arc::new(crate::table::file::InMemFile::new(1, buffer.into()));
        let reader = DedicatedFileReader::new(file).unwrap();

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
    fn test_single_int_handle_block() {
        let mut buffer = Vec::new();
        let mut builder = DedicatedFileBuilder::new(
            &mut buffer,
            b"lp_single_int_block".to_vec(),
            true, // int handle
        );
        builder
            .write_index_data(b"tantivy_index_single_int_block")
            .unwrap();

        // A u64 handle is 8 bytes, plus data, an entry is about 30 bytes.
        // 1000 entries (~30KB) is much smaller than 1MB, ensuring only one block.
        for i in 0..1000_u64 {
            builder
                .add_handle(&make_int_handle_key(i), &make_handle_data(i as u32))
                .unwrap();
        }

        builder.finish().unwrap();

        let file = Arc::new(crate::table::file::InMemFile::new(1, buffer.into()));
        let reader = DedicatedFileReader::new(file).unwrap();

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
        let mut buffer = Vec::new();
        let mut builder = DedicatedFileBuilder::new(
            &mut buffer,
            b"lp_multi_int_block".to_vec(),
            true, // int handle
        );
        builder
            .write_index_data(b"tantivy_index_multi_int_block")
            .unwrap();

        // An int handle entry is about 30-40 bytes.
        // 70000 entries will produce more than 2MB of data, enough to create multiple
        // blocks.
        let key_count = 70000_u64;
        for i in 0..key_count {
            builder
                .add_handle(&make_int_handle_key(i), &make_handle_data(i as u32))
                .unwrap();
        }

        builder.finish().unwrap();

        let file = Arc::new(crate::table::file::InMemFile::new(1, buffer.into()));
        let reader = DedicatedFileReader::new(file).unwrap();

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

    #[test]
    fn test_add_pk_int_single_records() {
        let mut buffer = Vec::new();
        let mut builder = DedicatedFileBuilder::new(
            &mut buffer,
            b"lp_int_single".to_vec(),
            true, // int handle
        );
        builder
            .write_index_data(b"tantivy_index_int_single")
            .unwrap();

        // Add single int handle records, each containing one version and delete mark
        builder.add_pk_int(1, 100, 0).unwrap(); // handle=1, version=100, not deleted
        builder.add_pk_int(5, 200, 1).unwrap(); // handle=5, version=200, deleted
        builder.add_pk_int(10, 150, 0).unwrap(); // handle=10, version=150, not deleted

        builder.finish().unwrap();

        let file = Arc::new(crate::table::file::InMemFile::new(1, buffer.into()));
        let reader = DedicatedFileReader::new(file).unwrap();

        // Verify properties
        let props = reader.properties().unwrap();
        assert!(
            props.get_is_int_handle(),
            "Should be configured for int handles"
        );

        // Verify data exists
        assert!(reader.contains_handle(&make_int_handle_key(1)).unwrap());
        assert!(reader.contains_handle(&make_int_handle_key(5)).unwrap());
        assert!(reader.contains_handle(&make_int_handle_key(10)).unwrap());
        assert!(!reader.contains_handle(&make_int_handle_key(3)).unwrap());
    }

    #[test]
    fn test_add_pk_common_single_records() {
        let mut buffer = Vec::new();
        let mut builder = DedicatedFileBuilder::new(
            &mut buffer,
            b"lp_common_single".to_vec(),
            false, // common handle
        );
        builder
            .write_index_data(b"tantivy_index_common_single")
            .unwrap();

        // Collect and sort common handle records
        let mut records = vec![
            (b"user_001".to_vec(), 100, 0), // version=100, not deleted
            (b"user_005".to_vec(), 200, 1), // version=200, deleted
            (b"user_010".to_vec(), 150, 0), // version=150, not deleted
        ];

        // Sort by byte order
        records.sort_by(|a, b| a.0.cmp(&b.0));

        // Add sorted records
        for (handle, version, delete_mark) in records {
            builder
                .add_pk_common(&handle, version, delete_mark)
                .unwrap();
        }

        builder.finish().unwrap();

        let file = Arc::new(crate::table::file::InMemFile::new(1, buffer.into()));
        let reader = DedicatedFileReader::new(file).unwrap();

        // Verify properties
        let props = reader.properties().unwrap();
        assert!(
            !props.get_is_int_handle(),
            "Should be configured for common handles"
        );

        // Verify data exists
        assert!(reader.contains_handle(b"user_001").unwrap());
        assert!(reader.contains_handle(b"user_005").unwrap());
        assert!(reader.contains_handle(b"user_010").unwrap());
        assert!(!reader.contains_handle(b"user_003").unwrap());
    }

    #[test]
    fn test_add_pk_type_mismatch() {
        // Test error cases for type mismatch
        let mut buffer = Vec::new();
        let mut builder = DedicatedFileBuilder::new(
            &mut buffer,
            b"lp_type_test".to_vec(),
            true, // configured for int handle
        );
        builder
            .write_index_data(b"tantivy_index_type_test")
            .unwrap();

        // Attempting to use add_pk_common on int handle builder should fail
        let result = builder.add_pk_common(b"common_handle", 100, 0);
        assert!(
            result.is_err(),
            "Should fail when using add_pk_common on int handle builder"
        );

        // Correctly using add_pk_int should succeed
        builder.add_pk_int(123, 100, 0).unwrap();

        // Test the reverse case
        let mut buffer2 = Vec::new();
        let mut builder2 = DedicatedFileBuilder::new(
            &mut buffer2,
            b"lp_type_test2".to_vec(),
            false, // configured for common handle
        );
        builder2
            .write_index_data(b"tantivy_index_type_test2")
            .unwrap();

        // Attempting to use add_pk_int on common handle builder should fail
        let result = builder2.add_pk_int(123, 100, 0);
        assert!(
            result.is_err(),
            "Should fail when using add_pk_int on common handle builder"
        );

        // Correctly using add_pk_common should succeed
        builder2.add_pk_common(b"common_handle", 100, 0).unwrap();
    }

    #[test]
    fn test_handle_block_checksum_error() {
        let mut buffer = Vec::new();
        let mut builder = DedicatedFileBuilder::new(&mut buffer, b"lp_checksum".to_vec(), false);
        let index_data = b"tantivy_index_checksum";
        builder.write_index_data(index_data).unwrap();
        builder
            .add_handle(&make_common_handle_key(1), &make_handle_data(1))
            .unwrap();
        builder
            .add_handle(&make_common_handle_key(10), &make_handle_data(10))
            .unwrap();
        builder.finish().unwrap();

        // Corrupt a byte in the handle block data
        let corruption_offset = index_data.len() + 15;
        buffer[corruption_offset] ^= 0xff;

        let file = Arc::new(crate::table::file::InMemFile::new(1, buffer.into()));
        let reader = DedicatedFileReader::new(file).unwrap();

        // This should fail because the handle block is corrupted
        let result = reader.contains_handle(&make_common_handle_key(10));
        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("Handle block checksum mismatch"),
            "Error message was: {}",
            err_msg
        );
    }
}
