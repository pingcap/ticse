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
use tempfile::TempDir;
use tikv_util::codec::number::NumberEncoder;
use xorf::BinaryFuse8;

use super::DedicatedFileFooter;
use crate::{codecutil::next_aligned_offset, table::ChecksumType};

// warning:
// bytemuck::cast_slice converts the data based on the platform's default
// big-endian and small-endian order. DedicatedFile is read in
// little-endian order, so we need to ensure that the system defaults to
// little-endian storage.
#[cfg(not(target_endian = "little"))]
compile_error!(
    "DedicatedFile builder assumes a little-endian platform and can't be compiled on a big-endian platform."
);

pub const FTS_IDNEX_WRITER_MAX_MEMORY_USAGE: usize = 15 * 1024 * 1024;
pub const HANDLE_BLOCK_MAX_SIZE: usize = 1024 * 1024;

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
            handle_block_size: HANDLE_BLOCK_MAX_SIZE, // 1 MiB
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
    pks_int: Vec<i64>,
    pk_common_data: Vec<u8>,
    // Contains n_pk + 1 elements. For an empty Handle Block, it always contains one element 0.
    // Each time a new PK is added, its end offset is appended.
    pk_common_offsets: Vec<u64>,

    // Other metadata for each PK
    versions: Vec<u64>,
    delete_marks: Vec<u8>,
    pk_count: u32,

    // State for checking order
    last_pk_int: Option<i64>,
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
        self.last_pk_int = None;
        self.last_pk_common.clear(); // Reuse buffer instead of setting to None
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

    // FTS index writer
    index_writer: Option<tantivy::IndexWriter>,
    field_body: Option<tantivy::schema::Field>,
    temp_dir: TempDir,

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
    ) -> Result<Self> {
        // Check if LP key is empty as soon as it's provided
        if lp_key.is_empty() {
            bail!("Logical partition key cannot be empty");
        }

        let mut footer = DedicatedFileFooter::new();
        footer.checksum_type = options.checksum_type;

        let mut props = ftspb::DedicatedFilePropertyBlock::new();
        props.set_is_int_handle(is_int_handle);
        props.set_lp_key(lp_key.to_vec());

        Ok(Self {
            writer,
            options,
            is_int_handle,
            offset: 0,
            footer,
            handle_index_block: ftspb::DedicatedFileHandleIndexBlock::new(),
            pk_hashes: HashSet::new(),
            props,
            index_writer: None,
            field_body: None,
            temp_dir: TempDir::new()?,
            this_handle_block: CurrentHandleBlock::default(),
        })
    }

    /// Initialize the FTS index writer.
    pub fn init_index_writer(&mut self, tokenizer: &str) -> Result<()> {
        if self.index_writer.is_some() {
            bail!("Index writer already initialized");
        }

        let mut schema_builder = tantivy::schema::Schema::builder();
        let field_body = schema_builder.add_text_field(
            "body",
            tantivy::schema::TextOptions::default().set_indexing_options(
                tantivy::schema::TextFieldIndexing::default()
                    .set_tokenizer(tokenizer)
                    .set_fieldnorms(true)
                    .set_index_option(tantivy::schema::IndexRecordOption::WithFreqsAndPositions),
            ),
        );
        let schema = schema_builder.build();
        let mut index = tantivy::Index::create_in_dir(self.temp_dir.path(), schema.clone())?;
        index.set_tokenizers(clara_fts::TOKENIZERS.clone());
        let index_writer: tantivy::IndexWriter = index.writer(FTS_IDNEX_WRITER_MAX_MEMORY_USAGE)?;

        self.field_body = Some(field_body);
        self.index_writer = Some(index_writer);
        Ok(())
    }

    /// Add a document to the FTS index.
    /// Returns the assigned document ID.
    fn add_document(&mut self, doc: &str) -> Result<()> {
        use tantivy::doc;
        if let Some(index_writer) = self.index_writer.as_mut() {
            index_writer.add_document(doc!(self.field_body.unwrap() => doc))?;
        } else {
            bail!("Index writer not initialized. Call init_index_writer first.");
        }
        Ok(())
    }

    /// Add an integer primary key (int PK).
    pub fn add_pk_int(&mut self, pk: i64, version: u64, is_delete: bool, doc: &str) -> Result<()> {
        if !self.is_int_handle {
            bail!("Expected integer PK, but file is configured for common PK.");
        }

        // Check ordering constraints
        if self.this_handle_block.pk_count > 0 {
            let last_pk_int = self.this_handle_block.last_pk_int.unwrap();

            if pk < last_pk_int {
                bail!(
                    "PKs must be added in ascending order. Previous: {}, Current: {}",
                    last_pk_int,
                    pk
                );
            }

            if pk == last_pk_int && version >= self.this_handle_block.last_version {
                bail!("Versions for the same PK must be added in descending order.");
            }
        } else {
            // This is the first PK in the block, record it as start_key
            self.this_handle_block.start_key.encode_i64(pk)?;
        }

        let block = &mut self.this_handle_block;

        // Update Handle Block internal state for integer PK
        block.pks_int.push(pk);
        block.current_size += 8;
        block.versions.push(version);
        block.delete_marks.push(is_delete as u8);
        block.current_size += 8 + 1; // version + delete_mark

        block.pk_count = block
            .pk_count
            .checked_add(1)
            .ok_or_else(|| anyhow!("Too many PKs in a single Handle Block"))?;

        // Determine if the current PK is different from the previous one.
        let is_new_pk = block.last_pk_int.map_or(true, |last| pk != last);

        // Update the state for the next call's order check.
        block.last_pk_int = Some(pk);
        block.last_version = version;

        // If it's a new, unique PK, add its hash to the set for the file's PK filter.
        // This is only done once per unique PK because the input is sorted.
        if is_new_pk {
            self.pk_hashes.insert(pk as u64);
        }

        // A handle block can only be flushed after all versions of a PK have been
        // added. Therefore, we can only consider flushing if we've just
        // processed a new PK.
        if is_new_pk && block.current_size >= self.options.handle_block_size {
            self.finish_handle_block()?;
        }

        // add document to index.
        self.add_document(doc)?;

        Ok(())
    }

    /// Add a common primary key (common PK).
    pub fn add_pk_common(
        &mut self,
        pk: &[u8],
        version: u64,
        is_delete: bool,
        doc: &str,
    ) -> Result<()> {
        if self.is_int_handle {
            bail!("Expected common PK, but file is configured for integer PK.");
        }
        if pk.is_empty() {
            bail!("Common PK cannot be empty.");
        }

        // Check ordering constraints
        if self.this_handle_block.pk_count > 0 {
            let last_pk_common = self.this_handle_block.last_pk_common.as_slice();
            if pk < last_pk_common {
                bail!(
                    "PKs must be added in ascending order. Previous: {}, Current: {}",
                    hex(&last_pk_common),
                    hex(pk)
                );
            }

            if pk == last_pk_common && version >= self.this_handle_block.last_version {
                bail!("Versions for the same PK must be added in descending order.");
            }
        } else {
            // This is the first PK in the block, record it as start_key
            self.this_handle_block.start_key.extend_from_slice(pk);
            self.this_handle_block.pk_common_offsets.push(0); // First offset is always 0
        }

        let block = &mut self.this_handle_block;

        // Update Handle Block internal state for common PK
        block.pk_common_data.extend_from_slice(pk);
        block
            .pk_common_offsets
            .push(u64::try_from(block.pk_common_data.len())?);
        block.current_size += pk.len() + 8; // pk data + one u64 offset
        block.versions.push(version);
        block.delete_marks.push(is_delete as u8);
        block.current_size += 8 + 1; // version + delete_mark

        block.pk_count = block
            .pk_count
            .checked_add(1)
            .ok_or_else(|| anyhow!("Too many PKs in a single Handle Block"))?;

        // Determine if the current PK is different from the previous one.
        let is_new_pk = block.last_pk_common.is_empty() || pk != block.last_pk_common.as_slice();

        // If it's a new, unique PK, add its hash to the set for the file's PK filter.
        if is_new_pk {
            self.pk_hashes.insert(farmhash::fingerprint64(pk));
        }

        // Update the state for the next call's order check.
        block.last_pk_common.clear();
        block.last_pk_common.extend_from_slice(pk);
        block.last_version = version;

        // A handle block can only be flushed after all versions of a PK have been
        // added. Therefore, we can only consider flushing if we've just
        // processed a new PK.
        if is_new_pk && block.current_size >= self.options.handle_block_size {
            self.finish_handle_block()?;
        }

        // add document to index.
        self.add_document(doc)?;

        Ok(())
    }

    /// Serialize and write the current Handle Block.
    /// Handle Block structure:
    /// u32    Number of Primary Keys
    /// ...    Align to 8 bytes
    /// [u64]  Versions (mmap mapped)
    /// [u8]   Delete Mark (mmap mapped)
    /// ...    Align to 8 bytes
    /// [u64]  Common Handle Offsets (only exists for Common Handle, mmap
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

        // 6. Common PK offsets array [u64] (only exists for Common Handle, mmap mapped,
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
        Self::write_align_padding(buf, 8);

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

    /// Builds and writes the data block containing Tantivy files if an index
    /// was created.
    async fn write_data_block(&mut self) -> Result<()> {
        let index_writer = self.index_writer.take();

        let mut index_writer = if let Some(mut index_writer) = index_writer {
            index_writer.commit()?;
            index_writer
        } else {
            bail!("expected a index writer to be initialized before writing data block");
        };
        let searchable_segment_ids = {
            let index = index_writer.index();
            index.searchable_segment_ids()?
        };
        if !searchable_segment_ids.is_empty() {
            index_writer.merge(&searchable_segment_ids).await?;
            // A commit is necessary to publish the merge and delete old segments.
            index_writer.commit()?;
        }

        let index = index_writer.index();
        let directory = index.directory();
        let file_lists = directory.list_managed_files();
        let mut tantivy_files = BTreeMap::new();
        for file_path in file_lists {
            let key = file_path
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(|name| match name {
                    "meta.json" => Some("json0"),
                    ".managed.json" => Some("json1"),
                    s if s.ends_with(".term") => Some("term"),
                    s if s.ends_with(".idx") => Some("idx"),
                    s if s.ends_with(".pos") => Some("pos"),
                    s if s.ends_with(".store") => Some("store"),
                    s if s.ends_with(".fast") => Some("fast"),
                    s if s.ends_with(".fieldnorm") => Some("fieldnorm"),
                    _ => None,
                });

            if let Some(key) = key {
                // Store only the file path, not the file content to maintain streaming design
                let full_path = self.temp_dir.path().join(&file_path);
                tantivy_files.insert(key.to_string(), full_path);
            }
        }

        // Set data block offset in footer. This happens even if there are no tantivy
        // files, in which case data_block_offset will equal the next block's
        // offset.
        self.footer.data_block_offset = self.offset;

        if tantivy_files.is_empty() {
            bail!("No tantivy files to write, please check add document in DedicatedFile Builder.");
        }

        let mut tantivy_props = ftspb::DedicatedFileTantivyFiles::new();
        let data_block_start_offset = self.offset;

        // Ensure files are written in a fixed order for deterministic reads.
        let file_order = [
            "json0", // meta.json
            "json1", // .managed.json
            "term",
            "idx",
            "pos",
            "store",
            "fast",
            "fieldnorm",
        ];
        for name in file_order {
            if let Some(full_path) = tantivy_files.get(name) {
                let mut file_to_copy = std::fs::File::open(full_path)?;
                let file_size = file_to_copy.metadata()?.len();

                if file_size == 0 {
                    bail!("Tantivy file {} is empty", name);
                }

                let mut range = ftspb::DedicatedFileFileRange::new();
                range.set_offset(self.offset - data_block_start_offset);
                range.set_size(file_size);

                match name {
                    "json0" => tantivy_props.set_meta(range),
                    "json1" => tantivy_props.set_managed(range),
                    "term" => tantivy_props.set_term(range),
                    "idx" => tantivy_props.set_idx(range),
                    "pos" => tantivy_props.set_pos(range),
                    "store" => tantivy_props.set_store(range),
                    "fast" => tantivy_props.set_fast(range),
                    "fieldnorm" => tantivy_props.set_fieldnorm(range),
                    _ => bail!("unmatched tantivy file type: {}", name),
                }

                // Use streaming copy to avoid loading entire file into memory
                let written_bytes = std::io::copy(&mut file_to_copy, &mut self.writer)?;
                self.offset += written_bytes;

                // Align each file for mmap safety.
                let padding = [0u8; 8];
                let pad_len = next_aligned_offset(self.offset as usize, 8) - (self.offset as usize);
                if pad_len > 0 {
                    self.writer.write_all(&padding[..pad_len])?;
                    self.offset += pad_len as u64;
                }
            }
        }
        self.props.set_tantivy_files(tantivy_props);
        Ok(())
    }

    /// Complete the build process, writing all remaining buffered data,
    /// metadata blocks, and footer. Returns the total file size.
    pub async fn finish(mut self) -> Result<u64> {
        // Check if there's at least one PK
        if self.pk_hashes.is_empty() {
            bail!("At least one primary key is required to build DedicatedFile");
        }

        // Flush the last Handle Block (if it has data)
        self.finish_handle_block()?;

        // Add the final offset to handle_block_offsets to ensure N+1 length.
        // This represents the end of the last handle block.
        self.handle_index_block
            .handle_block_offsets
            .push(self.offset);

        // Write the data block, which contains all Tantivy files.
        self.write_data_block().await?;

        // --- Write metadata blocks ---
        let mut meta_checksum = 0;

        // Write Handle Index Block
        self.footer.handle_index_block_offset = self.offset;
        let index_data = self.handle_index_block.write_to_bytes()?;
        self.writer.write_all(&index_data)?;
        self.offset += index_data.len() as u64;
        meta_checksum = self
            .options
            .checksum_type
            .append(meta_checksum, &index_data);

        // Write PK Filter Block
        self.footer.pk_filter_block_offset = self.offset;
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
        self.footer.prop_offset = self.offset;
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
        DedicatedFileBuilder::new(writer, options, is_int_handle, lp_key.as_bytes()).unwrap()
    }

    /// Finish building and return result size
    async fn finish_builder(builder: DedicatedFileBuilder<Vec<u8>>) -> Result<u64> {
        builder.finish().await
    }

    // ==================== Error handling tests ====================

    #[test]
    fn test_builder_error_int_pk_type_mismatch() -> Result<()> {
        let mut builder = create_test_builder(true); // Integer PK mode

        // Trying to add common PK should fail
        builder.init_index_writer("STANDARD_V1")?;
        let result = builder.add_pk_common(b"common_pk", 100, false, "test doc_common_pk");
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("Expected common PK, but file is configured for integer PK")
        );

        Ok(())
    }

    #[test]
    fn test_builder_same_int_handle_in_one_handle_block() -> Result<()> {
        let lp_key = "test_lp";
        let writer = Vec::new();
        let options = DedicatedFileBuilderOptions {
            handle_block_size: 1024, // 1 KB
            checksum_type: ChecksumType::Crc32,
        };
        let mut builder = DedicatedFileBuilder::new(writer, options, true, lp_key.as_bytes())?;
        builder.init_index_writer("STANDARD_V1")?;
        for i in 0..1000 {
            builder.add_pk_int(100, 2000 - i as u64, false, &format!("test doc_{}", i))?;
        }

        builder.finish_handle_block()?;

        // same handle shoule be in one handle block.
        assert_eq!(builder.handle_index_block.handle_block_start_key.len(), 1);

        Ok(())
    }

    #[test]
    fn test_builder_same_common_handle_in_one_handle_block() -> Result<()> {
        let lp_key = "test_lp";
        let writer = Vec::new();
        let options = DedicatedFileBuilderOptions {
            handle_block_size: 1024, // 1 KB
            checksum_type: ChecksumType::Crc32,
        };
        let mut builder = DedicatedFileBuilder::new(writer, options, false, lp_key.as_bytes())?;
        builder.init_index_writer("STANDARD_V1")?;
        for i in 0..1000 {
            builder.add_pk_common(
                "common_bytes".as_bytes(),
                2000 - i as u64,
                false,
                "test doc_common_common_bytes",
            )?;
        }

        builder.finish_handle_block()?;

        // same handle shoule be in one handle block.
        assert_eq!(builder.handle_index_block.handle_block_start_key.len(), 1);

        Ok(())
    }

    #[test]
    fn test_builder_error_common_pk_type_mismatch() -> Result<()> {
        let mut builder = create_test_builder(false); // Common PK mode

        // Trying to add integer PK should fail
        let result = builder.add_pk_int(123, 100, false, "test doc_123");
        builder.init_index_writer("STANDARD_V1")?;
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("Expected integer PK, but file is configured for common PK")
        );
        Ok(())
    }

    #[test]
    fn test_builder_error_empty_common_pk() -> Result<()> {
        let mut builder = create_test_builder(false);
        builder.init_index_writer("STANDARD_V1")?;

        // Trying to add empty common PK should fail
        let result = builder.add_pk_common(b"", 100, false, "test doc_common_common_bytes");
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("Common PK cannot be empty")
        );
        Ok(())
    }

    #[test]
    fn test_builder_add_int_pk() -> Result<()> {
        let mut builder = create_test_builder(true);
        builder.init_index_writer("STANDARD_V1")?;

        let result = builder.add_pk_int(-100, 100, false, "test doc_-100");
        result.unwrap();

        let result = builder.add_pk_int(100, 100, false, "test doc_100");
        result.unwrap();
        Ok(())
    }

    #[test]
    fn test_builder_error_pk_order_int() -> Result<()> {
        let mut builder = create_test_builder(true);
        builder.init_index_writer("STANDARD_V1")?;

        // Add first PK
        builder.add_pk_int(200, 100, false, "test doc_200").unwrap();

        // Trying to add smaller PK should fail
        let result = builder.add_pk_int(100, 99, false, "test doc_100");
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("PKs must be added in ascending order")
        );
        Ok(())
    }

    #[test]
    fn test_builder_error_pk_order_common() -> Result<()> {
        let mut builder = create_test_builder(false);
        builder.init_index_writer("STANDARD_V1")?;

        // Add first PK (larger in byte order)
        builder
            .add_pk_common(b"zebra", 100, false, "test doc_zebra")
            .unwrap();

        // Trying to add smaller PK in byte order should fail
        let result = builder.add_pk_common(b"apple", 99, false, "test doc_apple");
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("PKs must be added in ascending order")
        );
        Ok(())
    }

    #[test]
    fn test_builder_error_version_order() -> Result<()> {
        let mut builder = create_test_builder(true);
        builder.init_index_writer("STANDARD_V1")?;

        // Add first version
        builder.add_pk_int(100, 200, false, "test doc_100").unwrap();

        // Trying to add higher version for same PK should fail
        let result = builder.add_pk_int(100, 300, false, "test doc_100");
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("Versions for the same PK must be added in descending order")
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_builder_error_finish_without_pks() {
        let builder = create_test_builder(true);

        // Trying to finish build without adding any PKs should fail
        let result = finish_builder(builder).await;
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("At least one primary key is required to build DedicatedFile")
        );
    }

    #[test]
    fn test_builder_error_empty_lp_key() {
        let lp_key = b""; // Empty LP key
        let writer = Vec::new();
        let options = DedicatedFileBuilderOptions {
            handle_block_size: 1024 * 1024,
            checksum_type: ChecksumType::Crc32,
        };
        let res = DedicatedFileBuilder::new(writer, options, true, lp_key);
        assert!(res.is_err());

        if let Err(err) = res {
            assert!(
                err.to_string()
                    .contains("Logical partition key cannot be empty")
            );
        }
    }

    #[tokio::test]
    async fn test_builder_fts_index_segments() -> Result<()> {
        let mut builder = create_test_builder(false);
        builder.init_index_writer("STANDARD_V1")?;

        // The index writer has a 15MB memory limit. We'll write 100MB of data
        let num_docs = 100_000; // ~100MB if each doc is ~1KB
        let doc_content = "a".repeat(1000); // 1000 bytes

        for i in 0..num_docs {
            let pk = format!("pk_{:08}", i);
            builder.add_pk_common(pk.as_bytes(), (num_docs - i) as u64, false, &doc_content)?;
        }

        // will merge all segments into one segment.
        builder.write_data_block().await?;

        // After the merge, there should be only one segment.
        // We can verify this by opening the index from the still-existing temp
        // directory.
        let index = tantivy::Index::open_in_dir(builder.temp_dir.path())?;
        let segments_after_merge = index.searchable_segments()?;
        assert_eq!(
            segments_after_merge.len(),
            1,
            "Expected a single segment after merge"
        );

        Ok(())
    }
}
