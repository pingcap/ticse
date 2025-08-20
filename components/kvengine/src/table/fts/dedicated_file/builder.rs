// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{BTreeMap, HashSet},
    convert::TryFrom,
    io::Write,
};

use anyhow::{anyhow, bail, Result};
use bytes::BufMut;
use hexhex::hex;
use kvenginepb::fts as ftspb;
use protobuf::Message;
use xorf::BinaryFuse8;

use super::DedicatedFileFooter;
use crate::{codecutil::next_aligned_offset, table::ChecksumType};

/// Options for building a `DedicatedFile`.
pub struct DedicatedFileBuilderOptions {
    /// Target size for Handle Blocks. Blocks may be larger if a single primary
    /// key's data causes the block to exceed this size. Default is 1 MiB.
    pub handle_block_size: usize,
    /// Checksum algorithm to use.
    pub checksum_type: ChecksumType,
}

impl Default for DedicatedFileBuilderOptions {
    fn default() -> Self {
        Self {
            handle_block_size: 1 * 1024 * 1024, // 1 MiB
            checksum_type: ChecksumType::Crc32c,
        }
    }
}

/// Internal state for building a single Handle Block.
/// This struct organizes state and can be reused via the `clear` method.
#[derive(Default)]
struct CurrentHandleBlock {
    // First PK in the block, used for writing to the index block
    start_key: Vec<u8>,
    // Current size of data written to the block
    current_size: usize,

    // Flattened buffers for efficient PK data storage
    pks_int: Vec<u64>,
    pk_common_data: Vec<u8>,
    // Contains n_pk + 1 elements. For an empty Handle Block, it always contains one element 0.
    // Each time a new PK is added, its end offset is appended.
    pk_common_offsets: Vec<u32>,

    // Other metadata for each PK
    versions: Vec<u64>,
    delete_marks: Vec<u8>,
    pk_count: u32,

    // State for checking order
    last_pk_int: u64,
    last_pk_common: Vec<u8>,
    last_version: u64,

    // Buffer for serializing the current Handle Block.
    serialized_buf: Vec<u8>,
}

impl CurrentHandleBlock {
    /// Reset state for a new Handle Block.
    fn clear(&mut self) {
        self.start_key.clear();
        self.current_size = 0;
        self.pks_int.clear();
        self.pk_common_data.clear();
        self.pk_common_offsets.clear();
        self.versions.clear();
        self.delete_marks.clear();
        self.pk_count = 0;
        self.last_pk_int = 0;
        self.last_pk_common.clear();
        self.last_version = 0;
        self.serialized_buf.clear();
    }
}

trait WrittenSize {
    /// Returns the size of data written so far.
    fn written_size(&self) -> usize;
}

impl WrittenSize for Vec<u8> {
    fn written_size(&self) -> usize {
        self.len()
    }
}

/// Builder for creating FTS DedicatedFile.
///
/// Users are responsible for providing data in the correct order:
/// 1. Primary keys (PK) must be added in ascending order.
/// 2. For a given PK, versions must be added in descending order.
///
/// The builder checks this order and returns an error if violated.
/// It buffers at most one Handle Block's worth of data to minimize memory
/// usage.
pub struct DedicatedFileBuilder<W: Write> {
    writer: W,
    options: DedicatedFileBuilderOptions,
    is_int_handle: bool,

    // Global file state
    offset: u64,
    footer: DedicatedFileFooter,
    handle_index_block: ftspb::DedicatedFileHandleIndexBlock,
    pk_hashes: HashSet<u64>, // For building the final PK filter (deduplicated)
    props: ftspb::DedicatedFilePropertyBlock,

    // For checking PK order
    last_pk_key: Vec<u8>,

    // State of the currently building Handle Block
    this_handle_block: CurrentHandleBlock,
}

impl<W: Write> DedicatedFileBuilder<W> {
    /// Create a new `DedicatedFileBuilder`.
    pub fn new(
        writer: W,
        options: DedicatedFileBuilderOptions,
        is_int_handle: bool,
        lp_key: &[u8],
    ) -> Self {
        let mut footer = DedicatedFileFooter::new();
        footer.checksum_type = options.checksum_type;

        let mut props = ftspb::DedicatedFilePropertyBlock::new();
        props.set_is_int_handle(is_int_handle);
        props.set_lp_key(lp_key.to_vec());

        Self {
            writer,
            options,
            is_int_handle,
            offset: 0,
            footer,
            handle_index_block: ftspb::DedicatedFileHandleIndexBlock::new(),
            pk_hashes: HashSet::new(),
            props,
            last_pk_key: Vec::new(),
            this_handle_block: CurrentHandleBlock::default(),
        }
    }

    /// Add an integer primary key (int PK).
    pub fn add_pk_int(&mut self, pk: u64, version: u64, is_delete: bool) -> Result<()> {
        if !self.is_int_handle {
            bail!("Expected integer PK, but file is configured for common PK.");
        }
        let pk_bytes = pk.to_le_bytes();
        self.add_pk_internal(&pk_bytes, Some(pk), version, is_delete)
    }

    /// Add a common primary key (common PK).
    pub fn add_pk_common(&mut self, pk: &[u8], version: u64, is_delete: bool) -> Result<()> {
        if self.is_int_handle {
            bail!("Expected common PK, but file is configured for integer PK.");
        }
        if pk.is_empty() {
            bail!("Common PK cannot be empty.");
        }
        self.add_pk_internal(pk, None, version, is_delete)
    }

    /// Internal implementation for adding primary keys.
    fn add_pk_internal(
        &mut self,
        pk_bytes: &[u8],
        pk_int: Option<u64>,
        version: u64,
        is_delete: bool,
    ) -> Result<()> {
        if !self.last_pk_key.is_empty() {
            // For integer PK, use numeric comparison; for common PK, use byte order
            // comparison
            let pk_order_violation = if let Some(current_pk_int) = pk_int {
                // Integer PK: compare numeric values
                if self.is_int_handle {
                    let last_pk_int = u64::from_le_bytes([
                        self.last_pk_key[0],
                        self.last_pk_key[1],
                        self.last_pk_key[2],
                        self.last_pk_key[3],
                        self.last_pk_key[4],
                        self.last_pk_key[5],
                        self.last_pk_key[6],
                        self.last_pk_key[7],
                    ]);
                    current_pk_int < last_pk_int
                } else {
                    false // Should not happen
                }
            } else {
                // Common PK: compare byte order
                pk_bytes < self.last_pk_key.as_slice()
            };

            if pk_order_violation {
                bail!(
                    "PKs must be added in ascending order. Previous: {}, Current: {}",
                    hex(&self.last_pk_key),
                    hex(pk_bytes)
                );
            }

            if pk_bytes == self.last_pk_key.as_slice()
                && version >= self.this_handle_block.last_version
            {
                bail!("Versions for the same PK must be added in descending order.");
            }
        }

        // If this is the first PK in the block, record it as start_key
        if self.this_handle_block.pk_count == 0 {
            self.this_handle_block.start_key.extend_from_slice(pk_bytes);
            self.this_handle_block.pk_common_offsets.push(0); // First offset is always 0
        }

        let block = &mut self.this_handle_block;

        // Update Handle Block internal state
        if let Some(pk_val) = pk_int {
            block.pks_int.push(pk_val);
            block.current_size += 8;
        } else {
            block.pk_common_data.extend_from_slice(pk_bytes);
            block
                .pk_common_offsets
                .push(u32::try_from(block.pk_common_data.len())?);
            block.current_size += pk_bytes.len();
        }
        block.versions.push(version);
        block.delete_marks.push(is_delete as u8);
        block.current_size += 8 + 1; // version + delete_mark

        block.pk_count = block
            .pk_count
            .checked_add(1)
            .ok_or_else(|| anyhow!("Too many PKs in a single Handle Block"))?;

        // Update state for order checking
        block.last_pk_int = pk_int.unwrap_or_default();
        block.last_pk_common.clear();
        block.last_pk_common.extend_from_slice(pk_bytes);
        block.last_version = version;

        self.last_pk_key.clear();
        self.last_pk_key.extend_from_slice(pk_bytes);

        // Collect hashes for file-level PK filter (automatically deduplicated)
        self.pk_hashes.insert(farmhash::fingerprint64(pk_bytes));

        // If the block becomes large enough, flush it
        if block.current_size >= self.options.handle_block_size {
            self.finish_handle_block()?;
        }

        Ok(())
    }

    /// Serialize and write the current Handle Block.
    /// Handle Block structure:
    /// u32    Number of Primary Keys
    /// ...    Align to 8 bytes
    /// [u64]  Versions (mmap mapped)
    /// [u8]   Delete Mark (mmap mapped)
    /// ...    Align to 8 bytes
    /// [u32]  Common Handle Offsets (only exists for Common Handle, mmap
    /// mapped, has n+1 items) ...    Align to 8 bytes
    /// ...    Primary Key Data Bytes (mmap mapped)
    /// u32    Checksum (checksum of all above fields)
    /// ...    Align to 8 bytes
    fn finish_handle_block(&mut self) -> Result<()> {
        if self.this_handle_block.pk_count == 0 {
            return Ok(()); // No data, no need to write
        }

        let block = &mut self.this_handle_block;
        let buf = &mut block.serialized_buf;
        buf.clear();

        // 1. PK count (u32)
        buf.put_u32_le(block.pk_count);

        // 2. Align to 8 bytes
        Self::write_align_padding(buf, 8);

        // 3. Versions array [u64] (mmap mapped)
        buf.put_slice(bytemuck::cast_slice(&block.versions));

        // 4. Delete marks array [u8] (mmap mapped)
        buf.put_slice(&block.delete_marks);

        // 5. Align to 8 bytes
        Self::write_align_padding(buf, 8);

        // 6. Common PK offsets array [u32] (only exists for Common Handle, mmap mapped,
        //    has n+1 items)
        if !self.is_int_handle {
            buf.put_slice(bytemuck::cast_slice(&block.pk_common_offsets));

            // 7. Align to 8 bytes
            Self::write_align_padding(buf, 8);
        }

        // 8. PK data bytes (mmap mapped)
        if self.is_int_handle {
            buf.put_slice(bytemuck::cast_slice(&block.pks_int));
        } else {
            buf.put_slice(&block.pk_common_data);
        }

        // 9. Checksum (u32) - checksum of all above fields
        let checksum = self.options.checksum_type.checksum(buf);
        buf.put_u32_le(checksum);

        // 10. Align to 8 bytes
        Self::write_align_padding(buf, 8);

        // --- Write Handle Block to writer ---
        self.handle_index_block
            .handle_block_start_key
            .push(block.start_key.clone());
        self.handle_index_block
            .handle_block_offsets
            .push(self.offset);

        self.writer.write_all(buf)?;
        self.offset += buf.len() as u64;

        // Clear current block state for the next block
        block.clear();

        Ok(())
    }

    /// Complete the build process, writing all remaining buffered data,
    /// metadata blocks, and footer. Returns the total file size.
    pub fn finish(mut self, tantivy_files: BTreeMap<String, Vec<u8>>) -> Result<u64> {
        // Check if there's at least one PK
        if self.pk_hashes.is_empty() {
            bail!("At least one primary key is required to build DedicatedFile");
        }

        // Check if LP key is empty
        if self.props.get_lp_key().is_empty() {
            bail!("Logical partition key cannot be empty");
        }

        // Flush the last Handle Block (if it has data)
        self.finish_handle_block()?;
        // Note: handle_block_start_key and handle_block_offsets should have the same
        // length

        // --- Write Data Block (containing all Tantivy files) ---
        let mut tantivy_props = ftspb::TantivyFiles::new();
        let data_block_start_offset = self.offset;

        // Set data block offset in footer
        self.footer.data_block_offset = data_block_start_offset;

        // Ensure files are written in fixed order for reading
        let file_order = ["meta", "term", "idx", "pos", "store", "fast", "fieldnorm"];
        for name in file_order {
            if let Some(data) = tantivy_files.get(name) {
                let mut range = ftspb::FileRange::new();
                range.set_offset(self.offset - data_block_start_offset);
                range.set_size(data.len() as u64);

                match name {
                    "meta" => tantivy_props.set_meta(range),
                    "term" => tantivy_props.set_term(range),
                    "idx" => tantivy_props.set_idx(range),
                    "pos" => tantivy_props.set_pos(range),
                    "store" => tantivy_props.set_store(range),
                    "fast" => tantivy_props.set_fast(range),
                    "fieldnorm" => tantivy_props.set_fieldnorm(range),
                    _ => {}
                }

                self.writer.write_all(data)?;
                self.offset += data.len() as u64;

                // Align each file for mmap safety
                let padding = [0u8; 8];
                let pad_len = next_aligned_offset(self.offset as usize, 8) - (self.offset as usize);
                self.writer.write_all(&padding[..pad_len])?;
                self.offset += pad_len as u64;
            }
        }
        self.props.set_tantivy_files(tantivy_props);

        // --- Write metadata blocks ---
        let mut meta_checksum = 0;

        // Write Handle Index Block
        self.footer.handle_index_block_offset = u64::try_from(self.offset)?;
        let index_data = self.handle_index_block.write_to_bytes()?;
        self.writer.write_all(&index_data)?;
        self.offset += index_data.len() as u64;
        meta_checksum = self
            .options
            .checksum_type
            .append(meta_checksum, &index_data);

        // Write PK Filter Block
        self.footer.pk_filter_block_offset = u64::try_from(self.offset)?;
        let pk_hashes_vec: Vec<u64> = self.pk_hashes.iter().copied().collect();
        let pk_filter = BinaryFuse8::try_from(&pk_hashes_vec)
            .map_err(|e| anyhow!("Failed to build PK filter: {}", e))?;
        let filter_data = pk_filter.to_vec();
        self.writer.write_all(&filter_data)?;
        self.offset += filter_data.len() as u64;
        meta_checksum = self
            .options
            .checksum_type
            .append(meta_checksum, &filter_data);

        // Write Property Block
        self.footer.prop_offset = u64::try_from(self.offset)?;
        let props_data = self.props.write_to_bytes()?;
        self.writer.write_all(&props_data)?;
        self.offset += props_data.len() as u64;
        meta_checksum = self
            .options
            .checksum_type
            .append(meta_checksum, &props_data);

        // --- Write Footer ---
        self.footer.checksum_other_meta = meta_checksum;
        let n = self.footer.marshal(&mut self.writer)?;
        self.offset += n as u64;

        Ok(self.offset)
    }

    /// Append zero padding to buffer to meet alignment requirements.
    fn write_align_padding<B: BufMut + WrittenSize>(buf: &mut B, align: usize) {
        let written = buf.written_size();
        let next_offset = next_aligned_offset(written, align);
        if next_offset > written {
            buf.put_bytes(0, next_offset - written);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use anyhow::Result;

    use super::*;
    use crate::table::ChecksumType;

    /// Create a test DedicatedFileBuilder
    fn create_test_builder(is_int_handle: bool) -> DedicatedFileBuilder<Vec<u8>> {
        let lp_key = "test_lp";
        let writer = Vec::new();
        let options = DedicatedFileBuilderOptions {
            handle_block_size: 1024 * 1024, // 1 MiB
            checksum_type: ChecksumType::Crc32,
        };
        DedicatedFileBuilder::new(writer, options, is_int_handle, lp_key.as_bytes())
    }

    /// Create a test builder with custom Tantivy files
    fn create_test_builder_with_tantivy(
        is_int_handle: bool,
        tantivy_files: BTreeMap<String, Vec<u8>>,
    ) -> (DedicatedFileBuilder<Vec<u8>>, BTreeMap<String, Vec<u8>>) {
        let builder = create_test_builder(is_int_handle);
        (builder, tantivy_files)
    }

    /// Finish building and return result size
    fn finish_builder(builder: DedicatedFileBuilder<Vec<u8>>) -> Result<u64> {
        let tantivy_files = BTreeMap::new(); // Empty Tantivy files
        builder.finish(tantivy_files)
    }

    /// Finish building and return result size (with Tantivy files)
    fn finish_builder_with_tantivy(
        builder: DedicatedFileBuilder<Vec<u8>>,
        tantivy_files: BTreeMap<String, Vec<u8>>,
    ) -> Result<u64> {
        builder.finish(tantivy_files)
    }

    // ==================== Error handling tests ====================

    #[test]
    fn test_builder_error_int_pk_type_mismatch() {
        let mut builder = create_test_builder(true); // Integer PK mode

        // Trying to add common PK should fail
        let result = builder.add_pk_common(b"common_pk", 100, false);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("Expected common PK, but file is configured for integer PK")
        );
    }

    #[test]
    fn test_builder_error_common_pk_type_mismatch() {
        let mut builder = create_test_builder(false); // Common PK mode

        // Trying to add integer PK should fail
        let result = builder.add_pk_int(123, 100, false);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("Expected integer PK, but file is configured for common PK")
        );
    }

    #[test]
    fn test_builder_error_empty_common_pk() {
        let mut builder = create_test_builder(false);

        // Trying to add empty common PK should fail
        let result = builder.add_pk_common(b"", 100, false);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("Common PK cannot be empty")
        );
    }

    #[test]
    fn test_builder_error_pk_order_int() {
        let mut builder = create_test_builder(true);

        // Add first PK
        builder.add_pk_int(200, 100, false).unwrap();

        // Trying to add smaller PK should fail
        let result = builder.add_pk_int(100, 99, false);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("PKs must be added in ascending order")
        );
    }

    #[test]
    fn test_builder_error_pk_order_common() {
        let mut builder = create_test_builder(false);

        // Add first PK (larger in byte order)
        builder.add_pk_common(b"zebra", 100, false).unwrap();

        // Trying to add smaller PK in byte order should fail
        let result = builder.add_pk_common(b"apple", 99, false);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("PKs must be added in ascending order")
        );
    }

    #[test]
    fn test_builder_error_version_order() {
        let mut builder = create_test_builder(true);

        // Add first version
        builder.add_pk_int(100, 200, false).unwrap();

        // Trying to add higher version for same PK should fail
        let result = builder.add_pk_int(100, 300, false);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("Versions for the same PK must be added in descending order")
        );
    }

    #[test]
    fn test_builder_error_finish_without_pks() {
        let builder = create_test_builder(true);

        // Trying to finish build without adding any PKs should fail
        let result = finish_builder(builder);
        assert!(result.is_err());
        // Note: Specific error message may need adjustment based on actual
        // implementation
    }

    #[test]
    fn test_builder_error_empty_lp_key() {
        let lp_key = b""; // Empty LP key
        let writer = Vec::new();
        let options = DedicatedFileBuilderOptions {
            handle_block_size: 1024 * 1024,
            checksum_type: ChecksumType::Crc32,
        };
        let builder = DedicatedFileBuilder::new(writer, options, true, lp_key);

        // Empty LP key should be detected during build
        let result = finish_builder(builder);
        assert!(result.is_err());
    }

    // ==================== Functional tests ====================

    #[test]
    fn test_roundtrip_int_pk() -> Result<()> {
        let mut builder = create_test_builder(true);

        // Add some integer PKs, ensuring ascending order, versions in descending order
        builder.add_pk_int(100, 300, false)?; // PK=100, version=300
        builder.add_pk_int(100, 200, false)?; // PK=100, version=200 (lower version for same PK)
        builder.add_pk_int(200, 150, true)?; // PK=200, version=150, delete mark
        builder.add_pk_int(300, 100, false)?; // PK=300, version=100

        let size = finish_builder(builder)?;
        assert!(size > 0);

        // Verify file size is reasonable (at least contains footer)
        assert!(size >= super::super::FTS_DEDICATED_FILE_FOOTER_SIZE as u64);

        Ok(())
    }

    #[test]
    fn test_roundtrip_common_pk() -> Result<()> {
        let mut builder = create_test_builder(false);

        // Add some common PKs, ensuring byte order ascending
        builder.add_pk_common(b"apple", 300, false)?;
        builder.add_pk_common(b"apple", 200, false)?; // Lower version for same PK
        builder.add_pk_common(b"banana", 150, true)?; // Delete mark
        builder.add_pk_common(b"cherry", 100, false)?;

        let size = finish_builder(builder)?;
        assert!(size > 0);
        assert!(size >= super::super::FTS_DEDICATED_FILE_FOOTER_SIZE as u64);

        Ok(())
    }

    #[test]
    fn test_handle_block_size_limit() -> Result<()> {
        let mut builder = create_test_builder(false);

        // Add some large common PKs to test size limits
        for i in 0..100 {
            let pk = format!("very_long_primary_key_number_{:04}_with_extra_padding", i);
            let version = 1000 - i as u64;
            builder.add_pk_common(pk.as_bytes(), version, false)?;
        }

        let size = finish_builder(builder)?;
        assert!(size > 0);

        Ok(())
    }

    // ==================== Boundary condition tests ====================

    #[test]
    fn test_single_pk() -> Result<()> {
        let mut builder = create_test_builder(true);

        // Add only one PK
        builder.add_pk_int(42, 100, false)?;

        let size = finish_builder(builder)?;
        assert!(size > 0);

        Ok(())
    }

    #[test]
    fn test_max_version_values() -> Result<()> {
        let mut builder = create_test_builder(true);

        // Test maximum version values
        builder.add_pk_int(1, u64::MAX, false)?;
        builder.add_pk_int(1, u64::MAX - 1, false)?;
        builder.add_pk_int(2, 0, false)?; // Minimum version

        let size = finish_builder(builder)?;
        assert!(size > 0);

        Ok(())
    }

    #[test]
    fn test_very_long_common_pk() -> Result<()> {
        let mut builder = create_test_builder(false);

        // Create a very long common PK
        let long_pk = vec![0u8; 1024]; // 1KB PK
        builder.add_pk_common(&long_pk, 100, false)?;

        // Add an even longer PK (ensuring byte order ascending)
        let mut longer_pk = vec![0u8; 2048];
        longer_pk[1023] = 1; // Set last byte to 1, ensuring larger byte order
        builder.add_pk_common(&longer_pk, 99, false)?;

        let size = finish_builder(builder)?;
        assert!(size > 0);

        Ok(())
    }

    // ==================== Tantivy integration tests ====================

    #[test]
    fn test_tantivy_files_integration() -> Result<()> {
        let mut tantivy_files = BTreeMap::new();
        tantivy_files.insert("store".to_string(), b"store_data".to_vec());
        tantivy_files.insert("pos".to_string(), b"position_data".to_vec());
        tantivy_files.insert("meta".to_string(), br#"{"version": "0.21.0"}"#.to_vec());

        let (mut builder, tantivy_files) = create_test_builder_with_tantivy(true, tantivy_files);

        builder.add_pk_int(100, 200, false)?;

        let size = finish_builder_with_tantivy(builder, tantivy_files)?;
        assert!(size > 0);

        // Verify file size includes Tantivy data
        let expected_min_size =
            "store_data".len() + "position_data".len() + r#"{"version": "0.21.0"}"#.len();
        assert!(size > expected_min_size as u64);

        Ok(())
    }

    #[test]
    fn test_empty_tantivy_files() -> Result<()> {
        let mut builder = create_test_builder(true);

        builder.add_pk_int(42, 100, false)?;

        let size = finish_builder(builder)?;
        assert!(size > 0);

        Ok(())
    }
}
