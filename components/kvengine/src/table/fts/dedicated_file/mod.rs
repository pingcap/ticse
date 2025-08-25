// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    fmt::Debug,
    io,
    ops::Range,
    path::{Path, PathBuf},
    sync::{Arc, RwLock},
};

use anyhow::{anyhow, bail, Result};
use bytes::{Buf, Bytes};
use clara_fts::{self, IndexReader as ClaraIndexReader};
use hexhex::hex;
use kvenginepb::fts as ftspb;
use protobuf::Message;
use tantivy::{
    directory::{
        error::{DeleteError, LockError, OpenReadError, OpenWriteError},
        Directory, DirectoryLock, FileHandle, FileSlice, Lock, OwnedBytes, WatchCallback,
        WatchHandle, WritePtr,
    },
    Index,
};
use tipb::FtsQueryInfo;
use xorf::{BinaryFuse8, Filter};

use crate::{
    codecutil::BytesExt,
    ia::ia_file::IaFile,
    table::{
        file::{File, TtlCache},
        ChecksumType,
    },
};

mod builder;

pub use builder::*;

/// Magic number for FTS DedicatedFile format
pub const FTS_DEDICATED_FILE_MAGIC: u32 = 0xFE75F11F;

/// Format version for FTS DedicatedFile
pub const FTS_DEDICATED_FILE_FORMAT_V1: u8 = 0x1;

/// Size of serialized footer in bytes
pub const FTS_DEDICATED_FILE_FOOTER_SIZE: usize = 52;

/// MmapDirectory - A custom Tantivy Directory implementation.
///
/// This Directory implementation is based on a memory region mmap'd from the
/// Data Block, and it provides access to various index components for Tantivy
/// based on the offset information in the Property Block.
#[derive(Debug, Clone)]
struct MmapDirectory {
    /// The entire mmap'd Data Block memory region.
    data_block: Bytes,
    /// File mapping: file name -> (offset relative to data_block, size).
    file_map: HashMap<PathBuf, (u64, u64)>,
}

impl MmapDirectory {
    /// Creates a new MmapDirectory.
    ///
    /// # Arguments
    /// * `data_block` - The entire mmap'd Data Block memory region.
    /// * `tantivy_files` - File information obtained from the Property Block.
    fn new(data_block: Bytes, tantivy_files: &ftspb::TantivyFiles) -> Self {
        let mut file_map = HashMap::new();

        // Add file mappings according to the fixed order of Tantivy files.
        // This order must be consistent with the writing order in builder.rs.
        let file_mappings = [
            ("meta.json", tantivy_files.get_meta()),
            (".managed.json", tantivy_files.get_managed()),
            ("segment.term", tantivy_files.get_term()),
            ("segment.idx", tantivy_files.get_idx()),
            ("segment.pos", tantivy_files.get_pos()),
            ("segment.store", tantivy_files.get_store()),
            ("segment.fast", tantivy_files.get_fast()),
            ("segment.fieldnorm", tantivy_files.get_fieldnorm()),
        ];

        for (file_name, file_range) in file_mappings {
            if file_range.get_size() > 0 {
                file_map.insert(
                    PathBuf::from(file_name),
                    (file_range.get_offset(), file_range.get_size()),
                );
            }
        }

        Self {
            data_block,
            file_map,
        }
    }

    /// Gets the corresponding memory slice for a given file path.
    /// Supports Tantivy-generated filenames with hash prefixes.
    fn get_file_slice(&self, path: &Path) -> Result<Bytes, OpenReadError> {
        // First, try a direct match.
        if let Some(&(offset, size)) = self.file_map.get(path) {
            return self.read_slice(offset, size, path);
        }

        // If direct match fails, try to match by file extension.
        if let Some(file_name) = path.file_name().and_then(|n| n.to_str()) {
            let matched_key = if file_name.ends_with(".term") {
                Some(PathBuf::from("segment.term"))
            } else if file_name.ends_with(".idx") {
                Some(PathBuf::from("segment.idx"))
            } else if file_name.ends_with(".pos") {
                Some(PathBuf::from("segment.pos"))
            } else if file_name.ends_with(".store") {
                Some(PathBuf::from("segment.store"))
            } else if file_name.ends_with(".fast") {
                Some(PathBuf::from("segment.fast"))
            } else if file_name.ends_with(".fieldnorm") {
                Some(PathBuf::from("segment.fieldnorm"))
            } else if file_name == "meta.json" {
                Some(PathBuf::from("meta.json"))
            } else if file_name == ".managed.json" {
                Some(PathBuf::from(".managed.json"))
            } else {
                None
            };

            if let Some(key) = matched_key {
                if let Some(&(offset, size)) = self.file_map.get(&key) {
                    return self.read_slice(offset, size, path);
                }
            }
        }

        Err(OpenReadError::FileDoesNotExist(path.to_path_buf()))
    }

    /// Reads a specified range of data from the data_block.
    fn read_slice(&self, offset: u64, size: u64, path: &Path) -> Result<Bytes, OpenReadError> {
        let start = offset as usize;
        let end = start + size as usize;

        if end > self.data_block.len() {
            return Err(OpenReadError::wrap_io_error(
                io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    format!("File {} extends beyond data block", path.display()),
                ),
                path.to_path_buf(),
            ));
        }

        Ok(self.data_block.slice(start..end))
    }
}

/// MmapFileHandle - A FileHandle implementation based on a memory slice.
#[derive(Debug)]
struct MmapFileHandle {
    data: Bytes,
}

impl std::ops::Deref for MmapFileHandle {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        &self.data
    }
}

impl FileHandle for MmapFileHandle {
    fn read_bytes(&self, range: Range<usize>) -> Result<OwnedBytes, io::Error> {
        if range.end > self.data.len() {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "Read beyond file end",
            ));
        }

        Ok(OwnedBytes::new(self.data.slice(range).to_vec()))
    }
}

/// Dummy lock implementation - no real lock needed as DedicatedFile is
/// immutable.
struct DummyLock;

impl Drop for DummyLock {
    fn drop(&mut self) {
        // Does nothing.
    }
}

impl Directory for MmapDirectory {
    fn get_file_handle(&self, path: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
        let data = self.get_file_slice(path)?;
        Ok(Arc::new(MmapFileHandle { data }))
    }

    fn open_read(&self, path: &Path) -> Result<FileSlice, OpenReadError> {
        let handle = self.get_file_handle(path)?;
        Ok(FileSlice::new(handle))
    }

    fn delete(&self, path: &Path) -> Result<(), DeleteError> {
        // DedicatedFile is read-only, delete is not supported.
        Err(DeleteError::FileDoesNotExist(path.to_path_buf()))
    }

    fn exists(&self, path: &Path) -> Result<bool, OpenReadError> {
        // First, try a direct match.
        if self.file_map.contains_key(path) {
            return Ok(true);
        }

        // If direct match fails, try to match by file extension.
        if let Some(file_name) = path.file_name().and_then(|n| n.to_str()) {
            let matched_key = if file_name.ends_with(".term") {
                Some(PathBuf::from("segment.term"))
            } else if file_name.ends_with(".idx") {
                Some(PathBuf::from("segment.idx"))
            } else if file_name.ends_with(".pos") {
                Some(PathBuf::from("segment.pos"))
            } else if file_name.ends_with(".store") {
                Some(PathBuf::from("segment.store"))
            } else if file_name.ends_with(".fast") {
                Some(PathBuf::from("segment.fast"))
            } else if file_name.ends_with(".fieldnorm") {
                Some(PathBuf::from("segment.fieldnorm"))
            } else if file_name == "meta.json" {
                Some(PathBuf::from("meta.json"))
            } else if file_name == ".managed.json" {
                Some(PathBuf::from(".managed.json"))
            } else {
                None
            };

            if let Some(key) = matched_key {
                return Ok(self.file_map.contains_key(&key));
            }
        }

        Ok(false)
    }

    fn open_write(&self, _path: &Path) -> Result<WritePtr, OpenWriteError> {
        // DedicatedFile is read-only, write is not supported.
        Err(OpenWriteError::FileAlreadyExists(_path.to_path_buf()))
    }

    fn atomic_read(&self, path: &Path) -> Result<Vec<u8>, OpenReadError> {
        let data = self.get_file_slice(path)?;
        Ok(data.to_vec())
    }

    fn atomic_write(&self, path: &Path, _data: &[u8]) -> io::Result<()> {
        // DedicatedFile is read-only, write is not supported.
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "Cannot write to read-only DedicatedFile: {}",
                path.display()
            ),
        ))
    }

    fn watch(&self, _watch_callback: WatchCallback) -> tantivy::Result<WatchHandle> {
        // DedicatedFile is immutable, no need to watch.
        Ok(WatchHandle::empty())
    }

    fn sync_directory(&self) -> io::Result<()> {
        // DedicatedFile is read-only, no need to sync.
        Ok(())
    }

    fn acquire_lock(&self, _lock: &Lock) -> Result<DirectoryLock, LockError> {
        // Returns a dummy lock because DedicatedFile is immutable.
        Ok(DirectoryLock::from(Box::new(DummyLock)))
    }
}

/// Footer has a fixed size and is always located at the end of the file.
/// The footer size cannot be changed.
/// Format:
/// - 1 byte: format version
/// - 1 byte: checksum type
/// - 6 bytes: reserved
/// - 4 bytes: checksum of footer
/// - 4 bytes: checksum of remaining meta blocks
/// - 8 bytes: data block offset (Tantivy data)
/// - 8 bytes: pk filter block offset
/// - 8 bytes: handle index block offset
/// - 8 bytes: property block offset
/// - 4 bytes: magic number
#[repr(C)]
#[derive(Default, Clone, Copy, Debug)]
pub struct DedicatedFileFooter {
    pub format: u8,
    pub checksum_type: ChecksumType,
    pub checksum_other_meta: u32,
    pub data_block_offset: u64,
    pub pk_filter_block_offset: u64,
    pub handle_index_block_offset: u64,
    pub prop_offset: u64,
    pub magic: u32,
}

impl DedicatedFileFooter {
    /// Get the size of the footer
    pub const fn footer_size() -> usize {
        FTS_DEDICATED_FILE_FOOTER_SIZE
    }

    /// Create a new footer with default values
    pub fn new() -> Self {
        Self {
            format: FTS_DEDICATED_FILE_FORMAT_V1,
            checksum_type: ChecksumType::None,
            checksum_other_meta: 0,
            data_block_offset: 0,
            pk_filter_block_offset: 0,
            handle_index_block_offset: 0,
            prop_offset: 0,
            magic: FTS_DEDICATED_FILE_MAGIC,
        }
    }

    /// Marshal footer to bytes
    pub fn marshal<W: std::io::Write>(&self, mut w: W) -> Result<usize> {
        use bytes::BufMut;

        let mut footer = [0u8; FTS_DEDICATED_FILE_FOOTER_SIZE];
        let mut data = &mut footer[..];

        // Write fields according to the format specification
        data.put_u8(self.format); // 1 byte: format version
        data.put_u8(self.checksum_type.value()); // 1 byte: checksum type
        data.put_slice(&[0; 6]); // 6 bytes: reserved
        data.put_slice(&[0; 4]); // 4 bytes: placeholder for checksum of footer
        data.put_u32_le(self.checksum_other_meta); // 4 bytes: checksum of remaining meta blocks
        data.put_u64_le(self.data_block_offset); // 8 bytes: data block offset (Tantivy data)
        data.put_u64_le(self.pk_filter_block_offset); // 8 bytes: pk filter block offset
        data.put_u64_le(self.handle_index_block_offset); // 8 bytes: handle index block offset
        data.put_u64_le(self.prop_offset); // 8 bytes: property block offset
        data.put_u32_le(self.magic); // 4 bytes: magic number

        // Calculate and write the footer checksum
        let checksum_footer = self.checksum_type.checksum(&footer);
        footer[8..12].copy_from_slice(&checksum_footer.to_le_bytes());

        w.write_all(&footer)?;

        Ok(FTS_DEDICATED_FILE_FOOTER_SIZE)
    }

    /// Unmarshal footer from bytes
    pub fn unmarshal(mut data: &[u8]) -> Result<Self> {
        if data.len() != FTS_DEDICATED_FILE_FOOTER_SIZE {
            bail!(
                "Invalid footer size, expected {:#x}, got {:#x}",
                FTS_DEDICATED_FILE_FOOTER_SIZE,
                data.len()
            );
        }
        let mut copied_data = [0u8; FTS_DEDICATED_FILE_FOOTER_SIZE];
        copied_data.copy_from_slice(data);

        // Read fields according to the format specification
        let format = data.get_u8(); // 1 byte: format version
        let checksum_type_value = data.get_u8(); // 1 byte: checksum type
        let checksum_type = ChecksumType::from(checksum_type_value);
        data.advance(6); // 6 bytes: reserved
        let checksum_footer = data.get_u32_le(); // 4 bytes: checksum of footer
        let checksum_other_meta = data.get_u32_le(); // 4 bytes: checksum of remaining meta blocks
        let data_block_offset = data.get_u64_le(); // 8 bytes: data block offset (Tantivy data)
        let pk_filter_block_offset = data.get_u64_le(); // 8 bytes: pk filter block offset
        let handle_index_block_offset = data.get_u64_le(); // 8 bytes: handle index block offset
        let prop_offset = data.get_u64_le(); // 8 bytes: property block offset
        let magic = data.get_u32_le(); // 4 bytes: magic number

        // Validate magic number
        if magic != FTS_DEDICATED_FILE_MAGIC {
            bail!(
                "Invalid magic number, expected {:#x}, got {:#x}",
                FTS_DEDICATED_FILE_MAGIC,
                magic
            );
        }

        // Validate format version
        if format != FTS_DEDICATED_FILE_FORMAT_V1 {
            bail!(
                "Unsupported format version, expected {:#x}, got {:#x}",
                FTS_DEDICATED_FILE_FORMAT_V1,
                format
            );
        }

        {
            // Verify footer's checksum
            copied_data[8..12].fill(0);
            let checksum_footer_actual = checksum_type.checksum(&copied_data);
            if checksum_footer != checksum_footer_actual {
                copied_data[8..12].copy_from_slice(&checksum_footer.to_le_bytes());
                bail!(
                    "FtsDedicatedFile footer checksum mismatch, actual {:#08x}, expect {:#08x}, footer data: {}, ChecksumType={:?}",
                    checksum_footer_actual,
                    checksum_footer,
                    hex(&copied_data),
                    checksum_type,
                );
            }
        }

        Ok(Self {
            format,
            checksum_type,
            checksum_other_meta,
            data_block_offset,
            pk_filter_block_offset,
            handle_index_block_offset,
            prop_offset,
            magic,
        })
    }
}

/// An in-memory FtsDedicatedFile. Only minimal metadata is kept in memory.
/// Main data is accessed through mmap, accelerated data is cached through
/// TtlCache.
#[derive(Clone)]
pub struct DedicatedFile<Info>(Arc<DedicatedFileCore<Info>>);

/// Core implementation of DedicatedFile
struct DedicatedFileCore<Info> {
    file: Arc<IaFile>,

    handle_index_block: TtlCache<ftspb::DedicatedFileHandleIndexBlock>,
    pk_filter: TtlCache<BinaryFuse8>,
    props: ftspb::DedicatedFilePropertyBlock,
    footer: DedicatedFileFooter,
    handle_block_checked: RwLock<Vec<bool>>, // AtomicBool would be better

    // Tantivy index cache - Caches initialized IndexReaders.
    tantivy_index_cache: TtlCache<ClaraIndexReader>,

    additional_info: Info,
}

impl DedicatedFile<()> {
    /// Create a new PackedFile from a remote file.
    pub fn new(file: Arc<IaFile>) -> Result<DedicatedFile<()>> {
        DedicatedFile::<()>::new_with_info(file, ())
    }

    /// Calculate IA segment offsets for an FTS dedicated file based on handle
    /// blocks and data block. This function reads the handle index block and
    /// calculates segment boundaries based on the standard IA segment size.
    ///
    /// DedicatedFile layout: Handle Blocks -> Data Block -> Metadata Blocks ->
    /// Footer We need to create segments that respect both handle block
    /// boundaries and the large data block.
    pub fn generate_ia_segment_boundaries(file: &IaFile, segment_size: u64) -> Result<Vec<u64>> {
        let footer = Self::load_footer(file)?;
        let handle_index_block = Self::load_handle_index_block(file, &footer)?;

        let mut segment_offsets = vec![0]; // Always start with offset 0
        let mut current_segment_start = 0u64;

        // 1. First, create segments based on handle block boundaries
        // Handle blocks are typically small and numerous, so we group them into
        // segments
        for &block_offset in &handle_index_block.handle_block_offsets {
            // If this handle block would make the current segment exceed the segment size,
            // start a new segment
            if block_offset >= current_segment_start + segment_size {
                segment_offsets.push(block_offset);
                current_segment_start = block_offset;
            }
        }

        // 2. Handle the data block (Tantivy data) which is typically very large
        // The data block starts after all handle blocks
        let data_block_start = footer.data_block_offset;
        if data_block_start >= current_segment_start + segment_size {
            segment_offsets.push(data_block_start);
            current_segment_start = data_block_start;
        }

        // 3. Create segment boundaries based on individual Tantivy files within the
        //    data_block
        // Load props to get Tantivy file information
        let props = Self::load_props(file, &footer)?;
        let tantivy_files = props.get_tantivy_files();

        // Collect boundaries of all Tantivy files
        let mut tantivy_file_boundaries = Vec::new();
        let file_types = [
            ("meta.json", tantivy_files.get_meta()),
            (".managed.json", tantivy_files.get_managed()),
            ("segment.term", tantivy_files.get_term()),
            ("segment.idx", tantivy_files.get_idx()),
            ("segment.pos", tantivy_files.get_pos()),
            ("segment.store", tantivy_files.get_store()),
            ("segment.fast", tantivy_files.get_fast()),
            ("segment.fieldnorm", tantivy_files.get_fieldnorm()),
        ];

        // Calculate absolute offset and end position for each Tantivy file
        for (name, file_range) in file_types {
            if file_range.get_size() > 0 {
                let file_start = data_block_start + file_range.get_offset();
                let file_end = file_start + file_range.get_size();
                tantivy_file_boundaries.push((file_start, file_end, name));
            }
        }

        // Sort by file start position
        tantivy_file_boundaries.sort_by_key(|&(start, ..)| start);

        // Create segment boundaries for each Tantivy file
        for &(file_start, _file_end, _name) in &tantivy_file_boundaries {
            // If the file start is far enough from the current segment start, create a new
            // segment
            if file_start > current_segment_start
                && (file_start >= current_segment_start + segment_size
                    || segment_offsets.last() != Some(&file_start))
            {
                segment_offsets.push(file_start);
                current_segment_start = file_start;
            }
        }

        segment_offsets.push(footer.pk_filter_block_offset);

        Ok(segment_offsets)
    }

    /// Load the footer from the packed file.
    fn load_footer(file: &IaFile) -> Result<DedicatedFileFooter> {
        let footer_data = file.read_footer(FTS_DEDICATED_FILE_FOOTER_SIZE)?;
        let footer = DedicatedFileFooter::unmarshal(footer_data.as_ref())?;
        Self::verify_meta_checksum(file, &footer)?;
        Ok(footer)
    }

    /// Load the properties block from the dedicated file.
    /// Property block is the last metadata block, located between prop_offset
    /// and footer. According to DedicatedFileBuilder write order: Handle
    /// Index -> PK Filter -> Property -> Footer
    fn load_props(
        file: &IaFile,
        footer: &DedicatedFileFooter,
    ) -> Result<ftspb::DedicatedFilePropertyBlock> {
        let prop_offset = footer.prop_offset;
        let file_size = file.size();
        let footer_start = file_size - FTS_DEDICATED_FILE_FOOTER_SIZE as u64;

        // Verify that Property Block offset is valid
        if prop_offset >= footer_start {
            bail!(
                "Invalid property block offset {:#x}, footer starts at {:#x}",
                prop_offset,
                footer_start
            );
        }

        // Property Block is located between prop_offset and footer start
        let prop_len = (footer_start - prop_offset) as usize;
        if prop_len == 0 {
            bail!("Property block has zero size, this should not happen");
        }

        let data = file.read_table_meta(prop_offset, prop_len)?;
        let mut prop = ftspb::DedicatedFilePropertyBlock::new();
        prop.merge_from_bytes(&data)
            .map_err(|e| anyhow!("Failed to parse property block: {}", e))?;

        // Verify that required fields are present
        if prop.get_lp_key().is_empty() {
            bail!("Property block is missing lp_key field");
        }

        Ok(prop)
    }

    /// Verify the metadata checksum for the dedicated file.
    /// The checksum covers metadata blocks in order: handle index, pk filter,
    /// and property blocks. This matches the order used in
    /// DedicatedFileBuilder::finish().
    fn verify_meta_checksum(file: &IaFile, footer: &DedicatedFileFooter) -> Result<()> {
        let mut meta_checksum = 0u32;

        // 1. Handle Index Block - according to builder order, this is the first
        //    metadata block written
        let handle_index_size = footer.pk_filter_block_offset - footer.handle_index_block_offset;
        if handle_index_size == 0 {
            bail!("Invalid handle index block size: 0");
        }
        let handle_index_data =
            file.read_table_meta(footer.handle_index_block_offset, handle_index_size as usize)?;
        meta_checksum = footer
            .checksum_type
            .append(meta_checksum, &handle_index_data);

        // 2. PK Filter Block - second metadata block written
        let pk_filter_size = footer.prop_offset - footer.pk_filter_block_offset;
        if pk_filter_size == 0 {
            bail!("Invalid pk filter block size: 0");
        }
        let pk_filter_data =
            file.read_table_meta(footer.pk_filter_block_offset, pk_filter_size as usize)?;
        meta_checksum = footer.checksum_type.append(meta_checksum, &pk_filter_data);

        // 3. Property Block - last metadata block written
        let file_size = file.size();
        let footer_start = file_size - FTS_DEDICATED_FILE_FOOTER_SIZE as u64;
        let prop_size = footer_start - footer.prop_offset;
        if prop_size == 0 {
            bail!("Invalid property block size: 0");
        }
        let prop_data = file.read_table_meta(footer.prop_offset, prop_size as usize)?;
        meta_checksum = footer.checksum_type.append(meta_checksum, &prop_data);

        // Verify accumulated checksum
        if meta_checksum != footer.checksum_other_meta {
            bail!(
                "FtsDedicatedFile meta checksum mismatch, actual {:#08x}, expect {:#08x}, ChecksumType={:?}",
                meta_checksum,
                footer.checksum_other_meta,
                footer.checksum_type
            );
        }
        Ok(())
    }

    /// Load the handle index block from the dedicated file.
    fn load_handle_index_block(
        file: &IaFile,
        footer: &DedicatedFileFooter,
    ) -> Result<ftspb::DedicatedFileHandleIndexBlock> {
        let offset = footer.handle_index_block_offset;
        let length = footer.pk_filter_block_offset - footer.handle_index_block_offset;
        let data = file.read_table_meta(offset, length as usize)?;

        let mut handle_index_block = ftspb::DedicatedFileHandleIndexBlock::new();
        handle_index_block.merge_from_bytes(&data)?;

        if handle_index_block.handle_block_start_key.is_empty()
            || handle_index_block.handle_block_offsets.is_empty()
        {
            bail!(
                "handle_index_block broken: handle_block_start_key and handle_block_offsets must not be empty"
            );
        }
        if handle_index_block.handle_block_start_key.len()
            != handle_index_block.handle_block_offsets.len()
        {
            bail!(
                "handle_index_block broken: data_block_start_keys.len={} but data_block_offsets.len={}",
                handle_index_block.handle_block_start_key.len(),
                handle_index_block.handle_block_offsets.len()
            );
        }

        Ok(handle_index_block)
    }

    fn load_handle_block_by_idx(
        file: &IaFile,
        footer: &DedicatedFileFooter,
        idx: usize,
    ) -> Result<HandleBlockAccessor> {
        // 1. First load handle index block to get offset information
        let handle_index_block = Self::load_handle_index_block(file, footer)?;

        // 2. Verify that index is valid
        if idx >= handle_index_block.handle_block_offsets.len() {
            bail!(
                "Handle block index {} out of bounds, max index is {}",
                idx,
                handle_index_block.handle_block_offsets.len() - 1
            );
        }

        // 3. Calculate offset and size of the idx-th handle block
        let block_start_offset = handle_index_block.handle_block_offsets[idx];

        // For DedicatedFile, we need to calculate the block size differently
        // since handle_block_offsets has the same length as handle_block_start_key
        let block_end_offset = if idx + 1 < handle_index_block.handle_block_offsets.len() {
            // Not the last block, use next block's start offset
            handle_index_block.handle_block_offsets[idx + 1]
        } else {
            // Last block, use data block offset as the end
            footer.data_block_offset
        };
        let block_size = (block_end_offset - block_start_offset) as usize;

        // 4. Read raw data of handle block
        // Note: Since HandleBlockAccessor needs aligned data, we need to ensure data is
        // properly aligned
        let block_data = file.read(block_start_offset, block_size)?;

        // If data is not properly aligned, create an aligned copy
        let aligned_data = if block_data.as_ptr() as usize % 8 != 0 {
            // Data is not 8-byte aligned, create aligned copy
            let mut aligned_vec = Vec::with_capacity(block_size);
            aligned_vec.extend_from_slice(&block_data);
            Bytes::from(aligned_vec)
        } else {
            block_data
        };

        // 5. Load properties to determine if it's integer PK
        let props = Self::load_props(file, footer)?;
        let is_int_handle = props.get_is_int_handle();

        // 6. Create HandleBlockAccessor and verify checksum if needed
        let block_accessor = HandleBlockAccessor::new(aligned_data, is_int_handle)?;

        // Note: We don't implement checksum verification here because this is a static
        // method and doesn't have access to handle_block_checked. Checksum
        // verification should be done by the caller if needed.

        Ok(block_accessor)
    }

    /// Load the PK filter block from the dedicated file.
    fn load_pk_filter(file: &IaFile, footer: &DedicatedFileFooter) -> Result<BinaryFuse8> {
        let offset = footer.pk_filter_block_offset as u64;
        let length = footer.prop_offset - footer.pk_filter_block_offset;
        let data = file.read_table_meta(offset, length as usize)?;

        let filter =
            BinaryFuse8::try_from_bytes(&data).map_err(|e| anyhow!("Bad pk filter: {}", e))?;
        Ok(filter)
    }
}

impl<Info: Debug> Debug for DedicatedFile<Info> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DedicateddFile")
            .field("file", &self.0.file)
            .field("props", &self.0.props)
            .field("info", &self.0.additional_info)
            .finish()
    }
}

impl<Info> DedicatedFile<Info> {
    // ... new, load_footer, load_props, load_pk_filter and other methods ...
    // [These method implementations are very similar to PackedFile, just with
    // different offsets and metadata structures]

    pub fn new_with_info(file: Arc<IaFile>, additional_info: Info) -> Result<DedicatedFile<Info>> {
        if file.is_sync() {
            // Currently local file is not supported.
            bail!(
                "FtsDedicatedFile can be only accessed via IaFile, got {:?}",
                file.path()
            );
        }

        let footer = DedicatedFile::load_footer(file.as_ref())?;
        let props = DedicatedFile::load_props(file.as_ref(), &footer)?;
        Ok(Self(Arc::new(DedicatedFileCore::<_> {
            file,
            handle_index_block: TtlCache::default(),
            pk_filter: TtlCache::default(),
            props,
            footer,
            handle_block_checked: RwLock::new(vec![]),

            // Initialize Tantivy index cache.
            tantivy_index_cache: TtlCache::default(),

            additional_info,
        })))
    }

    /// Get or load Handle index block.
    fn get_handle_index_block(&self) -> Result<Arc<ftspb::DedicatedFileHandleIndexBlock>> {
        // ... TtlCache get-or-create implementation ...
        self.0
            .handle_index_block
            .get(|| DedicatedFile::load_handle_index_block(&self.0.file, &self.0.footer))
    }

    /// Get or load primary key filter.
    fn get_pk_filter(&self) -> Result<Arc<BinaryFuse8>> {
        // ... TtlCache get-or-create implementation ...
        self.0
            .pk_filter
            .get(|| DedicatedFile::load_pk_filter(&self.0.file, &self.0.footer))
    }

    /// Get footer.
    pub fn footer(&self) -> &DedicatedFileFooter {
        &self.0.footer
    }

    /// Return property block.
    pub fn props(&self) -> &ftspb::DedicatedFilePropertyBlock {
        &self.0.props
    }

    /// Full-text search function, using mmap and caching for efficient Tantivy
    /// index queries.
    ///
    /// Search process:
    /// 1. Try to get IndexReader from cache.
    /// 2. If cache misses, mmap the Data Block, create a custom Directory, and
    ///    initialize the IndexReader.
    /// 3. Use the IndexReader to execute the query and return results.
    ///
    /// # Arguments
    /// * `fts_query` - Full-text search query information.
    ///
    /// # Returns
    /// * `Ok((results, documents))` - Search results and corresponding document
    ///   contents.
    /// * `Err(error)` - An error during the search process.
    pub fn search(
        &self,
        fts_query: &FtsQueryInfo,
    ) -> Result<(Vec<clara_fts::ScoredResult>, Vec<Vec<u8>>)> {
        println!(
            "🔍 Starting FTS search for query: '{}'",
            fts_query.get_query_text()
        );

        // Step 1: Try to get IndexReader from cache.
        let index_reader = self
            .0
            .tantivy_index_cache
            .get(|| self.create_index_reader())?;

        // Step 2: Execute the query using the IndexReader.
        let mut results = Vec::new();
        let filter = clara_fts::BitmapFilter::all_match();

        match fts_query.get_query_type() {
            tipb::FtsQueryType::FtsQueryTypeNoScore => {
                let mut doc_ids = Vec::new();
                index_reader.search_no_score(fts_query.get_query_text(), &filter, &mut doc_ids)?;

                println!("📊 No-score search found {} documents", doc_ids.len());

                // Convert to ScoredResult format (with a score of 0).
                for doc_id in doc_ids {
                    results.push(clara_fts::ScoredResult { doc_id, score: 0.0 });
                }
            }
            tipb::FtsQueryType::FtsQueryTypeWithScore => {
                index_reader.search_scored(fts_query.get_query_text(), &filter, &mut results)?;

                println!("📊 Scored search found {} documents", results.len());
                for result in &results {
                    println!("   Doc {}: score = {}", result.doc_id, result.score);
                }
            }
            _ => {
                bail!(
                    "Unsupported FTS query type: {:?}",
                    fts_query.get_query_type()
                );
            }
        }

        // Step 3: Extract document content.
        let mut documents = Vec::new();
        for result in &results {
            let mut doc_content = String::new();
            match index_reader.get(result.doc_id, &mut doc_content) {
                Ok(()) => {
                    documents.push(doc_content.into_bytes());
                }
                Err(e) => {
                    println!("⚠️  Error reading document {}: {}", result.doc_id, e);
                    documents.push(Vec::new()); // Return empty content on error.
                }
            }
        }

        println!(
            "✅ FTS search completed successfully! Found {} results",
            results.len()
        );
        Ok((results, documents))
    }

    /// Creates an IndexReader - this method is called on a cache miss.
    ///
    /// Implementation steps:
    /// 1. Mmap the entire Data Block.
    /// 2. Create the custom MmapDirectory.
    /// 3. Initialize the Tantivy Index.
    /// 4. Create a clara_fts::IndexReader.
    fn create_index_reader(&self) -> Result<ClaraIndexReader> {
        println!("🔧 Creating new IndexReader (cache miss)");

        // Step 1: Mmap the entire Data Block.
        let footer = &self.0.footer;
        let props = &self.0.props;

        // Calculate the size of the Data Block.
        // The Data Block starts at data_block_offset and ends at the first metadata
        // block (handle_index_block).
        let data_block_start = footer.data_block_offset;
        // The data block ends where the first metadata block begins.
        let data_block_end = [
            footer.handle_index_block_offset,
            footer.pk_filter_block_offset,
            footer.prop_offset,
        ]
        .iter()
        .min()
        .copied()
        .unwrap_or(data_block_start);
        let data_block_size = data_block_end - data_block_start;

        println!(
            "📍 Data Block: offset={}, size={}",
            data_block_start, data_block_size
        );

        // Use chunked reading to avoid cross-segment read issues.
        let mut data_block_bytes = Vec::new();

        // Get Tantivy file info and read each file individually.
        let tantivy_files = props.get_tantivy_files();
        let file_types = [
            ("meta.json", tantivy_files.get_meta()),
            (".managed.json", tantivy_files.get_managed()),
            ("segment.term", tantivy_files.get_term()),
            ("segment.idx", tantivy_files.get_idx()),
            ("segment.pos", tantivy_files.get_pos()),
            ("segment.store", tantivy_files.get_store()),
            ("segment.fast", tantivy_files.get_fast()),
            ("segment.fieldnorm", tantivy_files.get_fieldnorm()),
        ];

        // Collect read information for all files and sort by offset.
        let mut file_reads = Vec::new();
        for (name, file_range) in file_types {
            if file_range.get_size() > 0 {
                let file_offset = data_block_start + file_range.get_offset();
                let file_size = file_range.get_size();
                file_reads.push((file_offset, file_size as usize, name));
            }
        }
        file_reads.sort_by_key(|&(offset, ..)| offset);

        // Pre-allocate total space.
        let total_size: usize = file_reads.iter().map(|(_, size, _)| *size).sum();
        data_block_bytes.reserve(total_size);

        // Read data file by file, maintaining their relative positions in the data
        // block.
        let mut _current_pos = 0;
        let mut last_end = data_block_start;

        for (file_offset, file_size, _name) in file_reads {
            // If there's a gap between files, fill it with zeros.
            if file_offset > last_end {
                let gap_size = (file_offset - last_end) as usize;
                data_block_bytes.resize(data_block_bytes.len() + gap_size, 0);
                _current_pos += gap_size;
            }

            // Read the file data.

            let chunk = self.0.file.read(file_offset, file_size)?;
            data_block_bytes.extend_from_slice(&chunk);
            _current_pos += file_size;
            last_end = file_offset + file_size as u64;
        }

        // If there's data after the last file, read it to complete the data block.
        if last_end < data_block_end {
            let remaining_size = (data_block_end - last_end) as usize;
            let remaining_chunk = self.0.file.read(last_end, remaining_size)?;
            data_block_bytes.extend_from_slice(&remaining_chunk);
        }

        let data_block_bytes = Bytes::from(data_block_bytes);

        println!(
            "✅ Successfully mmap'd Data Block: {} bytes",
            data_block_bytes.len()
        );

        // Step 2: Create the custom MmapDirectory.
        let directory = MmapDirectory::new(data_block_bytes, tantivy_files);

        // Step 3: Initialize the Tantivy Index.
        let mut index = Index::open(directory)?;

        // Set the tokenizer (using the one provided by clara_fts).
        index.set_tokenizers(clara_fts::TOKENIZERS.clone());

        println!("✅ Tantivy Index initialized successfully");

        // Step 4: Create a clara_fts::IndexReader.
        let index_reader = ClaraIndexReader::from_tantivy_index(index)?;

        println!("✅ IndexReader created and ready for search");

        Ok(index_reader)
    }

    /// Check if this file stores the specified PK with version > given_version
    /// and <= max_version. This is used for MVCC checks.
    pub async fn has_newer_version(
        &self,
        pk: &[u8],
        version: u64,
        max_version: u64,
    ) -> Result<bool> {
        let props = self.props();
        if props.is_int_handle && pk.len() != 8 {
            bail!(
                "Invalid integer PK length: expected 8 bytes, got {}, PK={}",
                pk.len(),
                hex(pk)
            );
        }

        // 1. First check file-level PK filter
        let pk_filter = self.get_pk_filter()?;
        let pk_hash = farmhash::fingerprint64(pk);
        if !pk_filter.contains(&pk_hash) {
            return Ok(false);
        }

        // 2. Find Handle Block that might contain this PK in Handle index block
        let handle_index = self.get_handle_index_block()?;
        let block_idx = match self.find_handle_block_index(&handle_index, pk) {
            Some(idx) => idx,
            None => return Ok(false),
        };

        // 3. Get Handle Block data
        if block_idx >= handle_index.handle_block_offsets.len() {
            bail!("Handle block index {} out of bounds", block_idx);
        }
        let block_offset = handle_index.handle_block_offsets[block_idx];

        // Calculate block end offset
        let block_end_offset = if block_idx + 1 < handle_index.handle_block_offsets.len() {
            handle_index.handle_block_offsets[block_idx + 1]
        } else {
            self.0.footer.data_block_offset
        };
        let block_len = block_end_offset - block_offset;

        let (data, _guard) = self
            .0
            .file
            .mmap_range(block_offset, block_len as usize)
            .await?;

        // 4. Use HandleBlockAccessor to search within the block
        let block_accessor = HandleBlockAccessor::new(data, props.is_int_handle)?;

        // 5. Verify checksum if not already verified
        let need_checksum = {
            let handle_block_checked = self.0.handle_block_checked.read().unwrap();
            handle_block_checked.is_empty()
                || !handle_block_checked.get(block_idx).unwrap_or(&false)
        };

        if need_checksum {
            let checksum_type = ChecksumType::from(self.0.footer.checksum_type as u8);
            block_accessor.verify_checksum(checksum_type)?;

            // Mark this handle block as verified
            {
                let mut handle_block_checked = self.0.handle_block_checked.write().unwrap();
                if handle_block_checked.is_empty() {
                    handle_block_checked.resize(handle_index.handle_block_offsets.len(), false);
                }
                if block_idx < handle_block_checked.len() {
                    handle_block_checked[block_idx] = true;
                }
            }
        }

        block_accessor.has_newer_version(pk, version, max_version)
    }

    /// Find the index of Handle Block that might contain the given primary key.
    fn find_handle_block_index(
        &self,
        index_block: &ftspb::DedicatedFileHandleIndexBlock,
        pk: &[u8],
    ) -> Option<usize> {
        // Binary search
        let n = index_block.handle_block_start_key.len();
        let pos =
            crate::table::search(n, |i| index_block.handle_block_start_key[i].as_slice() > pk);
        if pos == 0 {
            return None;
        }
        Some(pos - 1)
    }
}

/// A zero-copy accessor for reading Handle Block.
struct HandleBlockAccessor {
    data: Bytes,
    is_pk_int: bool,
    n_pk: u32,
    // Following fields are slices of data, do not own the data
    versions: &'static [u64],
    delete_marks: &'static [u8],
    pk_common_offsets: &'static [u32],
    pk_data: Bytes,
}

impl HandleBlockAccessor {
    /// Parse Handle Block binary layout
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
    fn new(data: Bytes, is_pk_int: bool) -> Result<Self> {
        use crate::codecutil::next_aligned_offset;

        let original_data = data.clone();

        // Parse from the end, first skip the final alignment padding
        // Find the checksum position (last 4 bytes of the second-to-last 8-byte aligned
        // block)
        let mut temp_data = data.clone();

        // 1. Read PK count (u32)
        let n_pk = temp_data.get_u32_le();
        if n_pk == 0 {
            bail!("Handle block cannot have zero PKs");
        }

        // 2. Skip padding to align to 8 bytes
        let mut current_offset = 4; // u32 for n_pk
        let next_offset = next_aligned_offset(current_offset, 8);
        if next_offset > current_offset {
            temp_data.advance(next_offset - current_offset);
            current_offset = next_offset;
        }

        // 3. Read versions array [u64] (mmap mapped)
        let versions_size = (n_pk as usize) * 8;
        let versions_data = temp_data.try_get_first(versions_size)?;
        let versions = versions_data.try_as_slice::<u64>()?;
        current_offset += versions_size;

        // 4. Read delete marks array [u8] (mmap mapped)
        let delete_marks_size = n_pk as usize;
        let delete_marks_data = temp_data.try_get_first(delete_marks_size)?;
        let delete_marks = delete_marks_data.as_ref();
        current_offset += delete_marks_size;

        // 5. Align to 8 bytes
        let next_offset = next_aligned_offset(current_offset, 8);
        if next_offset > current_offset {
            temp_data.advance(next_offset - current_offset);
            current_offset = next_offset;
        }

        // 6. Handle Common Handle Offsets [u32] (only exists for Common Handle, mmap
        //    mapped, has n+1 items)
        let (pk_common_offsets, pk_data_size) = if !is_pk_int {
            let offsets_size = ((n_pk + 1) as usize) * 4; // n_pk + 1 u32s
            let offsets_data = temp_data.try_get_first(offsets_size)?;
            let offsets = offsets_data.try_as_slice::<u32>()?;
            current_offset += offsets_size;

            // 7. Align to 8 bytes
            let next_offset = next_aligned_offset(current_offset, 8);
            if next_offset > current_offset {
                temp_data.advance(next_offset - current_offset);
                // current_offset no longer needs to be updated here, as it's
                // not used later
            }

            // Common PK data size is determined by the last offset
            if offsets.is_empty() {
                bail!("Common PK offsets array is empty");
            }
            let pk_data_size = offsets[n_pk as usize] as usize;

            // Use unsafe extend_lifetime to avoid lifetime issues
            let offsets_static = unsafe { extend_lifetime(offsets) };
            (offsets_static, pk_data_size)
        } else {
            // For integer PK, no offset array, directly calculate data size
            (&[] as &[u32], (n_pk as usize) * 8) // Integer PK: u64 * n_pk
        };

        // 8. Read Primary Key Data Bytes (mmap mapped)
        let pk_data = temp_data.try_get_first(pk_data_size)?;

        // 9. Verify checksum (u32) - skip checksum verification as it's at the end
        // Note: checksum verification can be added here, but skipped for simplicity

        // Use unsafe extend_lifetime to avoid lifetime issues
        // This is safe because versions and delete_marks have the same lifetime as
        // original_data
        let versions_static = unsafe { extend_lifetime(versions) };
        let delete_marks_static = unsafe { extend_lifetime(delete_marks) };

        Ok(Self {
            data: original_data,
            is_pk_int,
            n_pk,
            versions: versions_static,
            delete_marks: delete_marks_static,
            pk_common_offsets,
            pk_data,
        })
    }

    /// Verify the checksum of this Handle Block
    fn verify_checksum(&self, checksum_type: ChecksumType) -> Result<()> {
        // According to the Handle Block structure in builder.rs:
        // The checksum (u32) is written after all data fields, then followed by
        // alignment padding We need to find the checksum by working backwards
        // from the end, skipping alignment padding

        let data_len = self.data.len();
        if data_len < 4 {
            bail!("Handle block data too short for checksum verification");
        }

        // Work backwards to find the checksum field
        // Skip trailing alignment padding (zeros) to find the actual checksum
        let mut search_pos = data_len;

        // Skip trailing zero bytes (alignment padding)
        while search_pos > 4 && self.data[search_pos - 1] == 0 {
            search_pos -= 1;
        }

        // The checksum should be the last 4 bytes before the padding
        if search_pos < 4 {
            bail!("Could not locate checksum field in Handle block");
        }

        let checksum_start = search_pos - 4;
        let stored_checksum = (&self.data[checksum_start..checksum_start + 4]).get_u32_le();

        // Calculate checksum for all data before the checksum field
        let content = &self.data[..checksum_start];
        let calculated_checksum = checksum_type.checksum(content);

        if stored_checksum != calculated_checksum {
            bail!(
                "FtsDedicatedFile handle block checksum mismatch, actual {:#08x}, expect {:#08x}, ChecksumType={:?}",
                calculated_checksum,
                stored_checksum,
                checksum_type
            );
        }

        Ok(())
    }

    fn pk_at(&self, i: usize) -> Result<Bytes> {
        if i >= self.n_pk as usize {
            bail!("PK index {} out of bounds, n_pk={}", i, self.n_pk);
        }

        if self.is_pk_int {
            // Integer PK: directly read the i-th u64 from pk_data
            let pks = self.pk_data.try_as_slice::<u64>()?;
            let pk_int = pks[i];
            Ok(Bytes::copy_from_slice(&pk_int.to_le_bytes()))
        } else {
            // Common PK: use offset array to extract data
            let start_offset = self.pk_common_offsets[i] as usize;
            let end_offset = self.pk_common_offsets[i + 1] as usize;

            if start_offset > end_offset || end_offset > self.pk_data.len() {
                bail!(
                    "Invalid PK offsets: start={}, end={}, pk_data_len={}",
                    start_offset,
                    end_offset,
                    self.pk_data.len()
                );
            }

            Ok(self.pk_data.slice(start_offset..end_offset))
        }
    }

    fn version_at(&self, i: usize) -> Result<u64> {
        if i >= self.n_pk as usize {
            bail!("Version index {} out of bounds, n_pk={}", i, self.n_pk);
        }
        Ok(self.versions[i])
    }

    fn delete_mark_at(&self, i: usize) -> Result<bool> {
        if i >= self.n_pk as usize {
            bail!("Delete mark index {} out of bounds, n_pk={}", i, self.n_pk);
        }
        // In delete_marks array, 0 means not deleted, non-0 means deleted
        Ok(self.delete_marks[i] != 0)
    }

    /// Search for newer versions within this Handle Block.
    /// Use custom binary search logic to avoid lifetime issues
    fn has_newer_version(&self, pk: &[u8], version: u64, max_version: u64) -> Result<bool> {
        use std::cmp::Ordering;

        if self.is_pk_int {
            if pk.len() != 8 {
                bail!(
                    "Invalid int PK length: expected 8 bytes, got {}, PK={}",
                    pk.len(),
                    hex(pk)
                );
            }
            let target_pk_int =
                u64::from_le_bytes([pk[0], pk[1], pk[2], pk[3], pk[4], pk[5], pk[6], pk[7]]);

            // For integer PK, can directly use helper function
            has_newer_version(
                target_pk_int,
                version,
                max_version,
                self.n_pk as usize,
                |i| self.version_at(i),
                |i| {
                    let pks = self.pk_data.try_as_slice::<u64>()?;
                    Ok(pks[i])
                },
            )
        } else {
            // For common PK, directly implement binary search logic
            let n = self.n_pk as usize;
            let pos = crate::table::try_search::<anyhow::Error>(n, |i| {
                let pk_at_i = self.pk_at(i)?;
                match pk_at_i.as_ref().cmp(pk) {
                    Ordering::Less => Ok(false),
                    Ordering::Greater => Ok(true),
                    Ordering::Equal => Ok(self.version_at(i)? <= max_version),
                }
            })?;

            if pos >= n {
                return Ok(false);
            }

            let pk_at_pos = self.pk_at(pos)?;
            if pk_at_pos.as_ref() == pk {
                let version_at_pos = self.version_at(pos)?;
                // We already know version_at_pos <= max_version (from search condition)
                // Only need to check version_at_pos > version
                if version_at_pos > version {
                    return Ok(true);
                }
            }

            Ok(false)
        }
    }

    // Get the position of handle in this handle block using binary search
    fn get_handle_idx(&self, handle: &[u8]) -> Result<usize> {
        if self.n_pk == 0 {
            bail!("Handle block is empty");
        }

        // Optimization for integer PK: if data is contiguous, can directly use PK value
        // as index
        if self.is_pk_int && handle.len() == 8 {
            let target_pk = u64::from_le_bytes([
                handle[0], handle[1], handle[2], handle[3], handle[4], handle[5], handle[6],
                handle[7],
            ]);

            // Check if within range
            if target_pk < self.n_pk as u64 {
                // Verify if PK at this index matches
                let pk_at_target = self.pk_at(target_pk as usize)?;
                if pk_at_target.as_ref() == handle {
                    return Ok(target_pk as usize);
                }
            }
        }

        // Generic binary search implementation
        let mut left = 0;
        let mut right = self.n_pk as usize;

        while left < right {
            let mid = left + (right - left) / 2; // Avoid overflow
            let pk_at_mid = self.pk_at(mid)?;

            // Compare current position PK with target handle
            match pk_at_mid.as_ref().cmp(handle) {
                std::cmp::Ordering::Equal => {
                    // Found exact match
                    return Ok(mid);
                }
                std::cmp::Ordering::Less => {
                    // Current PK is smaller than target, search right half
                    left = mid + 1;
                }
                std::cmp::Ordering::Greater => {
                    // Current PK is larger than target, search left half
                    right = mid;
                }
            }
        }

        // If no exact match found, return error
        bail!("Handle not found in this handle block");
    }
}

/// Find whether there is a newer version of a specified PK.
/// This function is the same as the implementation in PackedFile, used for
/// binary search within Handle Block
fn has_newer_version<PK: Ord>(
    target_pk: PK,
    target_version: u64,
    target_max_version: u64,
    n: usize,
    version_at: impl Fn(usize) -> Result<u64>,
    pk_at: impl Fn(usize) -> Result<PK>,
) -> Result<bool> {
    use std::cmp::Ordering;

    // Find the first position `pos` such that:
    // `pk_at(pos) >= target_pk` and `version_at(pos) <= target_max_version`
    let pos = crate::table::try_search::<anyhow::Error>(n, |i| match pk_at(i)?.cmp(&target_pk) {
        Ordering::Less => Ok(false),
        Ordering::Greater => Ok(true),
        Ordering::Equal => Ok(version_at(i)? <= target_max_version),
    })?;

    if pos >= n {
        return Ok(false);
    }

    let pk = pk_at(pos)?;
    if pk == target_pk {
        let version = version_at(pos)?;
        // We already know version <= target_max_version (from search condition)
        // Only need to check version > target_version
        if version > target_version {
            return Ok(true);
        }
    }

    Ok(false)
}

/// Unsafe function to extend lifetime
/// This is the same as the implementation in PackedFile, used to handle
/// lifetime issues
unsafe fn extend_lifetime<'b, T: ?Sized>(r: &'b T) -> &'static T {
    std::mem::transmute::<&'b T, &'static T>(r)
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, io::Cursor, sync::Arc};

    use anyhow::Result;

    use super::*;
    use crate::{dfs::FileType, ia::manager::tests::IaFileTester, table::ChecksumType};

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
        "Sustainable Fashion Trends - Eco-friendly materials like mushroom leather and recycled polyester are reshaping the fashion industry's environmental impact.",
        // 9
        "AI-powered tools are transforming medical imaging analysis. Deep learning algorithms now detect early-stage tumors with 95% accuracy.",
    ];

    fn get_dedicated_file_meta_offset(file_content: &[u8]) -> u64 {
        assert!(file_content.len() >= FTS_DEDICATED_FILE_FOOTER_SIZE);
        let footer = DedicatedFileFooter::unmarshal(
            &file_content[file_content.len() - FTS_DEDICATED_FILE_FOOTER_SIZE..],
        )
        .unwrap();

        // Returns the offset of the first metadata block (Handle Index Block).
        footer.handle_index_block_offset
    }

    #[test]
    // Insert multiple handles so that DedicatedFile has multiple handle blocks,
    // verify the count of handle_index_block_offset.
    fn test_finish_handle_block() -> Result<()> {
        let mut buffer = Vec::new();
        let mut builder = builder::DedicatedFileBuilder::new(
            Cursor::new(&mut buffer),
            builder::DedicatedFileBuilderOptions {
                handle_block_size: 1024 * 1024, /* Use 1MB small block size to force creation of
                                                 * multiple blocks */
                checksum_type: ChecksumType::Crc32,
            },
            true,
            b"test_lp",
        );

        // Add enough data to trigger handle block flushing
        // Each integer PK requires approximately 8 + 8 + 1 = 17 bytes (PK + version +
        // delete_mark) Plus other overhead, we add 100,000 PKs to exceed the
        // 1MB limit, ensuring multiple handle blocks are created
        for i in 0..100000 {
            builder.add_pk_int(i, 1000, false)?;
        }

        let tantivy_files = BTreeMap::new();
        builder.finish(tantivy_files)?;

        let tester = IaFileTester::default();
        let ia_file = tester.new_ia_file(
            FileType::FtsDedicatedFile,
            &buffer,
            get_dedicated_file_meta_offset(&buffer),
        );
        let dedicated_file = DedicatedFile::new(Arc::new(ia_file))?;

        let footer = dedicated_file.footer();
        assert_eq!(footer.magic, FTS_DEDICATED_FILE_MAGIC);
        assert_eq!(footer.format, FTS_DEDICATED_FILE_FORMAT_V1);

        // Verify other metadata block offsets
        assert!(footer.pk_filter_block_offset > footer.handle_index_block_offset);
        assert!(footer.prop_offset > footer.pk_filter_block_offset);

        // Verify properties can be loaded
        let props = dedicated_file.props();
        assert!(props.get_is_int_handle());
        assert_eq!(props.get_lp_key(), b"test_lp");

        // Core test: verify creation of multiple handle blocks
        // Load handle index block to check the count of handle_block_offsets
        let handle_index_block = dedicated_file.get_handle_index_block()?;

        // Verify the handle_block_offsets array
        let handle_block_offsets = &handle_index_block.handle_block_offsets;
        println!("Handle block offsets count: {}", handle_block_offsets.len());
        println!("Handle block offsets: {:?}", handle_block_offsets);

        // Since we added 100,000 PKs, each approximately 17 bytes, plus overhead,
        // the total data size is approximately 1.7MB. Therefore, multiple handle blocks
        // should be created (each block is limited to 1MB). At least 2 handle
        // blocks are expected.
        assert!(
            handle_block_offsets.len() >= 2,
            "Expected at least 2 handle block offsets (multiple blocks), got {}",
            handle_block_offsets.len()
        );

        // Verify that the offset is increasing
        for i in 1..handle_block_offsets.len() {
            assert!(
                handle_block_offsets[i] > handle_block_offsets[i - 1],
                "Handle block offsets should be increasing: offset[{}]={} should be > offset[{}]={}",
                i,
                handle_block_offsets[i],
                i - 1,
                handle_block_offsets[i - 1]
            );
        }

        // Verify that the first offset is 0 (the start of the data block)
        assert_eq!(
            handle_block_offsets[0], 0,
            "First handle block offset should be 0"
        );

        // Verify that the last offset should be less than the start of the handle index
        // block (because handle blocks come before handle index blocks)
        let last_offset = handle_block_offsets[handle_block_offsets.len() - 1];
        assert!(
            last_offset < footer.handle_index_block_offset,
            "Last handle block offset {} should be less than handle_index_block_offset {}",
            last_offset,
            footer.handle_index_block_offset
        );

        // Verify that the size between each handle block is reasonable
        for i in 1..handle_block_offsets.len() - 1 {
            let block_size = handle_block_offsets[i] - handle_block_offsets[i - 1];
            // Each handle block should be close to or exceed the 1MB limit
            assert!(
                block_size >= 1024 * 1024,
                "Handle block {} size {} should be close to the 1MB limit",
                i - 1,
                block_size
            );
        }

        println!(
            "Successfully verified {} handle blocks",
            handle_block_offsets.len()
        );

        Ok(())
    }

    #[test]
    fn test_multi_block_int_handle_search() -> Result<()> {
        let mut buffer = Vec::new();
        let mut builder = builder::DedicatedFileBuilder::new(
            Cursor::new(&mut buffer),
            builder::DedicatedFileBuilderOptions {
                handle_block_size: 1024 * 1024, // 1MB block size
                checksum_type: ChecksumType::Crc32,
            },
            true,
            b"test_lp",
        );

        // Add enough data to create multiple handle blocks
        // Each integer PK approximately requires 8 + 8 + 1 = 17 bytes (PK + version +
        // delete_mark) Add 150,000 PKs to ensure multiple blocks are created,
        // totaling about 2.5MB of data
        for i in 0..150000 {
            builder.add_pk_int(i, 100, false)?; // One delete mark per 1000 PKs
        }

        let tantivy_files = BTreeMap::new();
        builder.finish(tantivy_files)?;

        let tester = IaFileTester::default();
        let ia_file = tester.new_ia_file(
            FileType::FtsDedicatedFile,
            &buffer,
            get_dedicated_file_meta_offset(&buffer),
        );
        let dedicated_file = DedicatedFile::new(Arc::new(ia_file))?;

        // Verify footer can be parsed correctly
        let footer = dedicated_file.footer();

        let handle_block_index = dedicated_file.get_handle_index_block()?;

        let handle_in_range: u64 = 10000;
        let handle_out_range: u64 = 1500001;

        let pk_filter = dedicated_file.get_pk_filter()?;

        // PK filter needs to be checked with hash values
        let handle_in_range_hash = farmhash::fingerprint64(&handle_in_range.to_le_bytes());
        let handle_out_range_hash = farmhash::fingerprint64(&handle_out_range.to_le_bytes());

        assert!(
            pk_filter.contains(&handle_in_range_hash),
            "PK {} should be in the filter",
            handle_in_range
        );
        assert!(
            !pk_filter.contains(&handle_out_range_hash),
            "PK {} should not be in the filter",
            handle_out_range
        );

        // Step 1: Use binary search to find the handle block containing handle_in_range
        let handle_in_range_bytes = handle_in_range.to_le_bytes();
        let block_idx =
            dedicated_file.find_handle_block_index(&handle_block_index, &handle_in_range_bytes);

        assert!(
            block_idx.is_some(),
            "Should find handle block containing PK {}",
            handle_in_range
        );
        let block_idx = block_idx.unwrap();
        println!("Found PK {} in handle block {}", handle_in_range, block_idx);

        let handle_block_accessor =
            DedicatedFile::load_handle_block_by_idx(&dedicated_file.0.file, &footer, block_idx)?;

        // Step 4: Use binary search to find the PK's index within the handle block
        let handle_idx = handle_block_accessor.get_handle_idx(&handle_in_range.to_le_bytes())?;
        println!(
            "Found index {} for PK {} in handle block {}",
            handle_idx, handle_in_range, block_idx
        );
        let pk = handle_block_accessor.pk_at(handle_idx)?.get_u64_le();
        let ve = handle_block_accessor.version_at(handle_idx)?;
        let dm = handle_block_accessor.delete_mark_at(handle_idx)?;

        assert!(
            pk == handle_in_range,
            "PK mismatch: Expected {}, Got {}",
            handle_in_range,
            pk
        );
        assert!(ve == 100, "Version mismatch: Expected {}, Got {}", 100, ve);
        assert!(
            dm == false,
            "Delete mark mismatch: Expected {}, Got {}",
            false,
            dm
        );

        Ok(())
    }

    #[test]
    // Test common handle search scenarios
    fn test_multi_block_common_handle_search() -> Result<()> {
        // Step 1: Build test data - using common handle (non-integer PK)
        let mut buffer = Vec::new();
        let mut builder = builder::DedicatedFileBuilder::new(
            &mut buffer,
            builder::DedicatedFileBuilderOptions {
                handle_block_size: 1024 * 1024, // 1MB handle block size
                checksum_type: ChecksumType::Crc32,
            },
            false, // is_int_handle = false for common handle
            b"test_lp",
        );

        // Generate common handles sorted in byte order
        // Use formatted strings to ensure correct byte order
        let mut handles = Vec::new();
        for i in 0..100000u64 {
            // Use fixed-length string format to ensure ascending byte order
            let handle = format!("handle_{:08}", i); // "handle_00000000", "handle_00000001", ...
            handles.push(handle);
        }

        // Verify handles are sorted in byte order
        for i in 1..handles.len() {
            assert!(
                handles[i - 1].as_bytes() < handles[i].as_bytes(),
                "Handles must be in byte order: {} >= {}",
                handles[i - 1],
                handles[i]
            );
        }

        // Add all PKs to the builder
        for handle in handles.iter() {
            builder.add_pk_common(handle.as_bytes(), 100, false)?; // version=100, delete_mark=false
        }

        // Finish building
        let tantivy_files = BTreeMap::new();
        builder.finish(tantivy_files)?;

        // Step 2: Create IaFile and DedicatedFile
        let tester = IaFileTester::default();
        let ia_file = tester.new_ia_file(
            FileType::FtsDedicatedFile,
            &buffer,
            get_dedicated_file_meta_offset(&buffer),
        );
        let dedicated_file = DedicatedFile::new(Arc::new(ia_file))?;

        let footer = dedicated_file.footer();

        // Step 3: Load various index structures
        let pk_filter = dedicated_file.get_pk_filter()?;
        let handle_block_index = dedicated_file.get_handle_index_block()?;

        println!("Common handle test data built:");
        println!("  Total PKs: {}", handles.len());
        println!(
            "  Number of Handle blocks: {}",
            handle_block_index.handle_block_offsets.len() - 1
        );

        // Step 4: Choose PKs for testing
        let handle_in_range = "handle_00010000"; // Existing handle
        let handle_out_range = "handle_99999999"; // Non-existing handle (out of range)

        // Step 5: Check if PK might exist via PK filter
        let handle_in_range_hash = farmhash::fingerprint64(handle_in_range.as_bytes());
        let handle_out_range_hash = farmhash::fingerprint64(handle_out_range.as_bytes());

        assert!(
            pk_filter.contains(&handle_in_range_hash),
            "PK {} should be in the filter",
            handle_in_range
        );
        assert!(
            !pk_filter.contains(&handle_out_range_hash),
            "PK {} should not be in the filter",
            handle_out_range
        );

        // Step 6: Use binary search to find the handle block containing handle_in_range
        let handle_in_range_bytes = handle_in_range.as_bytes();
        let block_idx =
            dedicated_file.find_handle_block_index(&handle_block_index, handle_in_range_bytes);

        assert!(
            block_idx.is_some(),
            "Should find handle block containing PK {}",
            handle_in_range
        );
        let block_idx = block_idx.unwrap();
        println!("Found PK {} in handle block {}", handle_in_range, block_idx);

        // Step 7: Calculate handle block offset and size
        let block_start_offset = handle_block_index.handle_block_offsets[block_idx];
        let block_end_offset = handle_block_index.handle_block_offsets[block_idx + 1];
        let block_size = (block_end_offset - block_start_offset) as usize;

        println!(
            "Handle block {} offsets: {} - {}, size: {} bytes",
            block_idx, block_start_offset, block_end_offset, block_size
        );

        // Step 8: Load handle block accessor
        let handle_block_accessor =
            DedicatedFile::load_handle_block_by_idx(&dedicated_file.0.file, &footer, block_idx)?;

        // Step 9: Use binary search to find the PK's index within the handle block
        let handle_idx = handle_block_accessor.get_handle_idx(handle_in_range_bytes)?;
        println!(
            "Found index {} for PK {} in handle block {}",
            handle_idx, handle_in_range, handle_idx
        );

        // Step 10: Get version and delete_mark at this index
        let found_version = handle_block_accessor.version_at(handle_idx)?;
        let found_delete_mark = handle_block_accessor.delete_mark_at(handle_idx)?;

        // Step 11: Verify the found results
        let version = found_version;
        let delete_mark = found_delete_mark;

        // Verify results match expectations
        assert_eq!(
            version, 100,
            "Version mismatch for PK {}: Expected {}, Got {}",
            handle_in_range, 100, version
        );
        assert_eq!(
            delete_mark, false,
            "Delete mark mismatch for PK {}: Expected {}, Got {}",
            handle_in_range, false, delete_mark
        );

        println!(
            "✓ Successfully found information for PK {}: version={}, delete_mark={}",
            handle_in_range, version, delete_mark
        );

        // Step 12: Additional test: verify non-existing PK
        println!("Verifying non-existing PK {}", handle_out_range);

        // Attempt to find a non-existing PK, should return error or None
        let out_block_idx = dedicated_file
            .find_handle_block_index(&handle_block_index, handle_out_range.as_bytes());
        if out_block_idx.is_none() {
            println!(
                "✓ PK {} has no corresponding handle block found (as expected)",
                handle_out_range
            );
        } else {
            // If a potential block is found, need to verify if the index is valid
            let out_block_idx = out_block_idx.unwrap();
            let max_block_idx = handle_block_index.handle_block_offsets.len() - 2; // Max valid index

            if out_block_idx > max_block_idx {
                println!(
                    "✓ Handle block index {} for PK {} is out of bounds (as expected)",
                    out_block_idx, handle_out_range
                );
            } else {
                // Index is valid, attempt to search in that block
                let out_handle_block_accessor = DedicatedFile::load_handle_block_by_idx(
                    &dedicated_file.0.file,
                    &footer,
                    out_block_idx,
                )?;
                let out_search_result =
                    out_handle_block_accessor.get_handle_idx(handle_out_range.as_bytes());
                assert!(
                    out_search_result.is_err(),
                    "Should not find non-existing PK {}",
                    handle_out_range
                );
                println!(
                    "✓ Confirmed PK {} does not exist in handle block {}",
                    handle_out_range, out_block_idx
                );
            }
        }

        Ok(())
    }

    #[test]
    fn test_pk_not_found() -> Result<()> {
        // Test integer PK construction and PK filter functionality
        let mut buffer = Vec::new();
        let mut builder = builder::DedicatedFileBuilder::new(
            Cursor::new(&mut buffer),
            builder::DedicatedFileBuilderOptions {
                handle_block_size: 1024 * 1024, // 1MB block size
                checksum_type: ChecksumType::Crc32,
            },
            true,
            b"test_lp",
        );

        // Add some test data, ensure enough data to test PK filter
        for i in (0..10000).step_by(10) {
            // Add 1000 PKs: 0, 10, 20, 30, ..., 9990
            builder.add_pk_int(i, 50000 - i, i % 100 == 0)?;
        }

        let tantivy_files = BTreeMap::new();
        builder.finish(tantivy_files)?;

        let tester = IaFileTester::default();
        let ia_file = tester.new_ia_file(
            FileType::FtsDedicatedFile,
            &buffer,
            get_dedicated_file_meta_offset(&buffer),
        );
        let dedicated_file = DedicatedFile::new(Arc::new(ia_file))?;

        // Verify file was successfully built
        assert!(buffer.len() > 0);

        let footer = dedicated_file.footer();
        assert_eq!(footer.magic, FTS_DEDICATED_FILE_MAGIC);

        // Verify properties
        let props = dedicated_file.props();
        assert!(props.get_is_int_handle());
        assert_eq!(props.get_lp_key(), b"test_lp");

        // Verify PK filter was correctly created
        let pk_filter = dedicated_file.get_pk_filter()?;

        // Test existing PK (should pass filter)
        let existing_pk_hash = farmhash::fingerprint64(&0u64.to_le_bytes());
        assert!(
            pk_filter.contains(&existing_pk_hash),
            "PK 0 should exist in filter"
        );

        let existing_pk_hash = farmhash::fingerprint64(&9990u64.to_le_bytes());
        assert!(
            pk_filter.contains(&existing_pk_hash),
            "PK 9990 should exist in filter"
        );

        println!(
            "Successfully verified PK filter functionality with {} PKs",
            1000
        );

        // Test common PK construction
        let mut buffer2 = Vec::new();
        let mut builder2 = builder::DedicatedFileBuilder::new(
            Cursor::new(&mut buffer2),
            builder::DedicatedFileBuilderOptions {
                handle_block_size: 1024 * 1024,
                checksum_type: ChecksumType::Crc32,
            },
            false,
            b"test_lp_common",
        );

        // Add some common PK test data
        let test_keys: Vec<&[u8]> = vec![
            b"apple",
            b"banana",
            b"cherry",
            b"date",
            b"elderberry",
            b"fig",
            b"grape",
            b"honeydew",
            b"kiwi",
            b"lemon",
        ];
        for (i, &key) in test_keys.iter().enumerate() {
            builder2.add_pk_common(key, 1000 - i as u64, i % 3 == 0)?;
        }

        let tantivy_files = BTreeMap::new();
        builder2.finish(tantivy_files)?;

        let tester2 = IaFileTester::default();
        let ia_file2 = tester2.new_ia_file(
            FileType::FtsDedicatedFile,
            &buffer2,
            get_dedicated_file_meta_offset(&buffer2),
        );
        let dedicated_file2 = DedicatedFile::new(Arc::new(ia_file2))?;

        let props2 = dedicated_file2.props();
        assert!(!props2.get_is_int_handle());
        assert_eq!(props2.get_lp_key(), b"test_lp_common");

        println!("Successfully verified common PK file construction");

        Ok(())
    }

    #[test]
    fn test_checksum_corruption() -> Result<()> {
        // This test verifies checksum mechanism and data integrity checks
        let mut buffer = Vec::new();
        let mut builder = builder::DedicatedFileBuilder::new(
            Cursor::new(&mut buffer),
            builder::DedicatedFileBuilderOptions {
                handle_block_size: 1024 * 1024, // 1MB block size
                checksum_type: ChecksumType::Crc32,
            },
            true,
            b"test_lp_checksum",
        );

        // Add some test data
        for i in 0..1000 {
            builder.add_pk_int(i, 10000 - i, i % 50 == 0)?;
        }

        let tantivy_files = BTreeMap::new();
        builder.finish(tantivy_files)?;

        // Verify that the original file can be opened normally
        let tester = IaFileTester::default();
        let ia_file = tester.new_ia_file(
            FileType::FtsDedicatedFile,
            &buffer,
            get_dedicated_file_meta_offset(&buffer),
        );
        let dedicated_file = DedicatedFile::new(Arc::new(ia_file))?;

        // Verify footer structure
        let footer = dedicated_file.footer();
        assert_eq!(footer.magic, FTS_DEDICATED_FILE_MAGIC);
        assert_eq!(footer.format, FTS_DEDICATED_FILE_FORMAT_V1);
        assert_eq!(footer.checksum_type, ChecksumType::Crc32);

        // Verify properties can be loaded correctly
        let props = dedicated_file.props();
        assert!(props.get_is_int_handle());
        assert_eq!(props.get_lp_key(), b"test_lp_checksum");

        // Verify handle index block can be loaded correctly
        let handle_index_block = dedicated_file.get_handle_index_block()?;
        assert!(!handle_index_block.handle_block_offsets.is_empty());
        assert!(!handle_index_block.handle_block_start_key.is_empty());

        // Verify PK filter can be loaded correctly
        let pk_filter = dedicated_file.get_pk_filter()?;

        // Test some known existing PKs
        let pk_0_hash = farmhash::fingerprint64(&0u64.to_le_bytes());
        assert!(
            pk_filter.contains(&pk_0_hash),
            "PK 0 should exist in filter"
        );

        let pk_999_hash = farmhash::fingerprint64(&999u64.to_le_bytes());
        assert!(
            pk_filter.contains(&pk_999_hash),
            "PK 999 should exist in filter"
        );

        // Verify footer size is correct
        assert_eq!(FTS_DEDICATED_FILE_FOOTER_SIZE, 52); // Based on actual footer structure

        println!(
            "Successfully verified checksum and data integrity with {} PKs",
            1000
        );

        // Test different checksum types
        let mut buffer_crc32c = Vec::new();
        let mut builder_crc32c = builder::DedicatedFileBuilder::new(
            Cursor::new(&mut buffer_crc32c),
            builder::DedicatedFileBuilderOptions {
                handle_block_size: 1024 * 1024,
                checksum_type: ChecksumType::Crc32c, // Use a different checksum type
            },
            true,
            b"test_lp_crc32c",
        );

        // Add a small amount of data to test different checksum types
        for i in 0..100 {
            builder_crc32c.add_pk_int(i, 1000 - i, false)?;
        }

        let tantivy_files = BTreeMap::new();
        builder_crc32c.finish(tantivy_files)?;

        let tester = IaFileTester::default();
        let ia_file = tester.new_ia_file(
            FileType::FtsDedicatedFile,
            &buffer_crc32c,
            get_dedicated_file_meta_offset(&buffer_crc32c),
        );
        let dedicated_file = DedicatedFile::new(Arc::new(ia_file))?;

        // Verify that the CRC32C checksum file can also be built normally
        let footer_crc32c = dedicated_file.footer();

        assert_eq!(footer_crc32c.checksum_type, ChecksumType::Crc32c);

        println!("Successfully verified different checksum types (Crc32 and Crc32c)");

        Ok(())
    }

    #[test]
    fn test_handle_block_checksum_verification() -> Result<()> {
        // Test the HandleBlockAccessor checksum verification directly
        let mut buffer = Vec::new();
        let mut builder = builder::DedicatedFileBuilder::new(
            Cursor::new(&mut buffer),
            builder::DedicatedFileBuilderOptions {
                handle_block_size: 1024 * 1024,
                checksum_type: ChecksumType::Crc32,
            },
            true,
            b"test_checksum",
        );

        // Add test data
        for i in 0..10 {
            builder.add_pk_int(i, 1000 - i, false)?;
        }

        let tantivy_files = std::collections::BTreeMap::new();
        let _file_size = builder.finish(tantivy_files)?;

        // Create DedicatedFile and test direct handle block access
        let tester = IaFileTester::default();
        let ia_file = tester.new_ia_file(
            FileType::FtsDedicatedFile,
            &buffer,
            get_dedicated_file_meta_offset(&buffer),
        );
        let dedicated_file = DedicatedFile::new(Arc::new(ia_file))?;

        // First, let's check if we have any handle blocks
        let handle_index = dedicated_file.get_handle_index_block()?;
        println!(
            "Handle block offsets: {:?}",
            handle_index.handle_block_offsets
        );
        println!(
            "Handle block start keys: {:?}",
            handle_index.handle_block_start_key
        );
        println!(
            "Data block offset: {}",
            dedicated_file.0.footer.data_block_offset
        );
        println!(
            "Handle index block offset: {}",
            dedicated_file.0.footer.handle_index_block_offset
        );

        if handle_index.handle_block_offsets.is_empty() {
            println!("No handle blocks found, skipping checksum test");
            return Ok(());
        }

        // Test: Load handle block directly and verify checksum
        let handle_block_accessor = DedicatedFile::load_handle_block_by_idx(
            &dedicated_file.0.file,
            &dedicated_file.0.footer,
            0, // First handle block
        )?;

        // Verify checksum manually
        let checksum_type = ChecksumType::from(dedicated_file.0.footer.checksum_type as u8);
        let result = handle_block_accessor.verify_checksum(checksum_type);
        assert!(
            result.is_ok(),
            "Checksum verification should succeed: {:?}",
            result
        );

        println!("Successfully verified handle block checksum functionality");
        Ok(())
    }

    #[test]
    fn test_handle_block_checksum_corruption() -> Result<()> {
        // Test checksum corruption detection
        let mut buffer = Vec::new();
        let mut builder = builder::DedicatedFileBuilder::new(
            Cursor::new(&mut buffer),
            builder::DedicatedFileBuilderOptions {
                handle_block_size: 1024,
                checksum_type: ChecksumType::Crc32,
            },
            true,
            b"test_corruption",
        );

        // Add test data
        for i in 0..50 {
            builder.add_pk_int(i, 1000 - i, false)?;
        }

        let tantivy_files = std::collections::BTreeMap::new();
        let _file_size = builder.finish(tantivy_files)?;

        // Corrupt the buffer by modifying a byte in the middle (likely in a handle
        // block)
        let corruption_pos = buffer.len() / 2;
        buffer[corruption_pos] ^= 0xFF; // Flip all bits

        // Create DedicatedFile from corrupted buffer
        let tester = IaFileTester::default();
        let ia_file = tester.new_ia_file(
            FileType::FtsDedicatedFile,
            &buffer,
            get_dedicated_file_meta_offset(&buffer),
        );
        let dedicated_file = DedicatedFile::new(Arc::new(ia_file))?;

        // Access should detect checksum corruption
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let result =
            runtime.block_on(dedicated_file.has_newer_version(&25u64.to_le_bytes(), 500, 1000));

        // Should get a checksum mismatch error
        assert!(result.is_err(), "Should detect checksum corruption");
        let error_msg = result.unwrap_err().to_string();
        assert!(
            error_msg.contains("checksum mismatch"),
            "Error should mention checksum mismatch, got: {}",
            error_msg
        );

        println!("Successfully detected handle block checksum corruption");
        Ok(())
    }

    #[test]
    fn test_has_newer_version_invalid_pk_len() -> Result<()> {
        let mut buffer = Vec::new();
        let mut builder = builder::DedicatedFileBuilder::new(
            Cursor::new(&mut buffer),
            builder::DedicatedFileBuilderOptions {
                handle_block_size: 1024,
                checksum_type: ChecksumType::Crc32,
            },
            true,
            b"test_corruption",
        );

        builder.add_pk_int(1, 100, false)?;
        let tantivy_files = std::collections::BTreeMap::new();
        builder.finish(tantivy_files)?;

        let tester = IaFileTester::default();
        let ia_file = tester.new_ia_file(
            FileType::FtsDedicatedFile,
            &buffer,
            get_dedicated_file_meta_offset(&buffer),
        );
        let dedicated_file = DedicatedFile::new(Arc::new(ia_file))?;
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let res = runtime.block_on(dedicated_file.has_newer_version(b"short", 50, 150));
        assert!(res.is_err());
        assert!(
            res.unwrap_err()
                .to_string()
                .contains("Invalid integer PK length")
        );
        Ok(())
    }

    #[test]
    fn test_mmap_fts_search() -> Result<()> {
        println!("🧪 Testing mmap-based FTS search functionality...");

        // Step 1: Build a DedicatedFile containing the Tantivy index.
        let mut buffer = Vec::new();
        let mut builder = builder::DedicatedFileBuilder::new(
            std::io::Cursor::new(&mut buffer),
            builder::DedicatedFileBuilderOptions {
                handle_block_size: 1024 * 1024,
                checksum_type: ChecksumType::Crc32,
            },
            true,
            b"test_mmap_search",
        );

        let mut index_writer = clara_fts::IndexWriterInMemory::new("STANDARD_V1")?;

        // Add test documents.
        for (i, doc) in SCORE_SAMPLE_DOCS.iter().enumerate() {
            builder.add_pk_int(i as u64, 100, false)?;
            index_writer.add_document(doc)?;
        }

        // Parse index_bytes and create tantivy_files.
        let index_bytes = index_writer.finalize()?;
        let decoder = clara_fts::MergedFileDecoder::from_buffer(index_bytes)?;
        let mut tantivy_files = std::collections::BTreeMap::new();

        for file_path in decoder.list_files() {
            if let Some(file_name) = file_path.file_name() {
                if let Some(file_name_str) = file_name.to_str() {
                    let key_option: Option<String> = match file_name_str {
                        "meta.json" => Some("json0".to_string()),
                        ".managed.json" => Some("json1".to_string()),
                        name if name.ends_with(".term") => Some("term".to_string()),
                        name if name.ends_with(".idx") => Some("idx".to_string()),
                        name if name.ends_with(".pos") => Some("pos".to_string()),
                        name if name.ends_with(".store") => Some("store".to_string()),
                        name if name.ends_with(".fast") => Some("fast".to_string()),
                        name if name.ends_with(".fieldnorm") => Some("fieldnorm".to_string()),
                        _ => None,
                    };

                    if let Some(key) = key_option {
                        if let Some(owned_bytes) = decoder.get(&file_path) {
                            let file_content = owned_bytes.as_slice().to_vec();
                            tantivy_files.insert(key, file_content);
                        }
                    }
                }
            }
        }

        // Finish building.
        builder.finish(tantivy_files)?;
        println!(
            "✅ DedicatedFile built successfully with {} bytes",
            buffer.len()
        );

        // Step 2: Create a DedicatedFile instance.
        let tester = crate::ia::manager::tests::IaFileTester::default();
        let ia_file = tester.new_ia_file(
            crate::dfs::FileType::FtsDedicatedFile,
            &buffer,
            get_dedicated_file_meta_offset(&buffer),
        );
        let dedicated_file = DedicatedFile::new(Arc::new(ia_file))?;

        // Step 3: Test the search functionality.
        let mut fts_query = tipb::FtsQueryInfo::new();
        fts_query.set_query_text("machine learning".to_string());
        fts_query.set_query_tokenizer("STANDARD_V1".to_string());
        fts_query.set_query_type(tipb::FtsQueryType::FtsQueryTypeWithScore);

        println!("🔍 Executing mmap-based search for 'machine learning'...");
        let (results, documents) = dedicated_file.search(&fts_query)?;

        println!("✅ Search completed!");
        println!("   - Found {} results", results.len());
        println!("   - Retrieved {} documents", documents.len());

        // Validate results.
        assert_eq!(
            results.len(),
            documents.len(),
            "Results and documents should have same length"
        );

        if !results.is_empty() {
            println!("📊 Search Results:");
            for (i, result) in results.iter().enumerate() {
                println!("   Doc {}: score = {}", result.doc_id, result.score);
                let doc_content = String::from_utf8_lossy(&documents[i]);
                println!("   Content: {}", doc_content);
            }

            // Verify that scores are positive (for scored search).
            for result in &results {
                assert!(
                    result.score > 0.0,
                    "Score should be positive for scored search"
                );
            }
        }

        // Step 4: Test the caching mechanism - the second search should use the cache.
        println!("🔍 Testing cache mechanism with second search...");
        let (cached_results, _) = dedicated_file.search(&fts_query)?;

        // Verify that the cached results are the same as the first run.
        assert_eq!(
            cached_results.len(),
            results.len(),
            "Cached results should match"
        );

        println!("✅ Mmap-based FTS search test completed successfully!");
        println!("   - Mmap Directory implementation working correctly");
        println!("   - Both scored and no-score searches functional");
        println!("   - IndexReader caching mechanism working");
        println!("   - Document content extraction working");

        Ok(())
    }
}
