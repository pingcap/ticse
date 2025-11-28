// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    fmt::Debug,
    sync::{Arc, RwLock},
};

use anyhow::{anyhow, bail, Result};
use bytes::{Buf, Bytes};
use hexhex::hex;
use kvenginepb::fts as ftspb;
use protobuf::Message;
use xorf::BinaryFuse8;

use self::bytes_directory::BytesDirRO;
use super::iter::{CommonPk, IntPk, PkType};
use crate::{
    codecutil::BytesExt,
    table::{
        file::{File, TtlCache},
        fts::{HBlockCache, HBlockCacheKey},
        ChecksumType,
    },
};

mod builder;
mod bytes_directory;
mod iter;

pub mod bench;
#[cfg(any(test, feature = "testexport"))]
#[cfg_attr(feature = "testexport", allow(unused))]
pub mod test;

pub use builder::*;
pub use iter::*;

/// Magic number for FTS DedicatedFile format
pub const FTS_DEDICATED_FILE_MAGIC: u32 = 0xFEE74B2F;

/// Format version for FTS DedicatedFile
pub const FTS_DEDICATED_FILE_FORMAT_V1: u8 = 0x1;

/// Size of serialized footer in bytes
pub const FTS_DEDICATED_FILE_FOOTER_SIZE: usize = 60;

// TODO List:
// 1. Currently, DedicatedFile mmaps the tantivy index data in .xxx files, which
//    ultimately results in the entire index data being downloaded. This
//    requires more refined handling of on-demand download requirements.
// 2. Add integrity check for DedicatedFile's data block.

/// Footer has a fixed size and is always located at the end of the file.
/// The footer size cannot be changed.
/// Format:
/// - 1 byte: format version
/// - 1 byte: checksum type
/// - 6 bytes: reserved
/// - 8 bytes: rank block offset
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
    pub rank_block_offset: u64,
    pub checksum_other_meta: u32,
    pub data_block_offset: u64,
    pub pk_filter_block_offset: u64,
    pub iblock_offset: u64,
    pub prop_offset: u64,
    pub magic: u32,
}

impl DedicatedFileFooter {
    const FOOTER_CHECKSUM_OFFSET: usize = 1 + 1 + 6 + 8;

    /// Get the size of the footer
    pub const fn footer_size() -> usize {
        FTS_DEDICATED_FILE_FOOTER_SIZE
    }

    /// Create a new footer with default values
    pub fn new() -> Self {
        Self {
            format: FTS_DEDICATED_FILE_FORMAT_V1,
            checksum_type: ChecksumType::None,
            rank_block_offset: 0,
            checksum_other_meta: 0,
            data_block_offset: 0,
            pk_filter_block_offset: 0,
            iblock_offset: 0,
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
        data.put_u64_le(self.rank_block_offset); // 8 bytes: rank block offset
        data.put_slice(&[0; 4]); // 4 bytes: placeholder for checksum of footer
        data.put_u32_le(self.checksum_other_meta); // 4 bytes: checksum of remaining meta blocks
        data.put_u64_le(self.data_block_offset); // 8 bytes: data block offset (Tantivy data)
        data.put_u64_le(self.pk_filter_block_offset); // 8 bytes: pk filter block offset
        data.put_u64_le(self.iblock_offset); // 8 bytes: handle index block offset
        data.put_u64_le(self.prop_offset); // 8 bytes: property block offset
        data.put_u32_le(self.magic); // 4 bytes: magic number

        // Calculate and write the footer checksum
        let checksum_footer = self.checksum_type.checksum(&footer);
        let start = Self::FOOTER_CHECKSUM_OFFSET;
        footer[start..start + 4].copy_from_slice(&checksum_footer.to_le_bytes());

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
        let rank_block_offset = data.get_u64_le(); // 8 bytes: rank block offset
        let checksum_footer = data.get_u32_le(); // 4 bytes: checksum of footer
        let checksum_other_meta = data.get_u32_le(); // 4 bytes: checksum of remaining meta blocks
        let data_block_offset = data.get_u64_le(); // 8 bytes: data block offset (Tantivy data)
        let pk_filter_block_offset = data.get_u64_le(); // 8 bytes: pk filter block offset
        let iblock_offset = data.get_u64_le(); // 8 bytes: handle index block offset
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
            let start = Self::FOOTER_CHECKSUM_OFFSET;
            copied_data[start..start + 4].fill(0);
            let checksum_footer_actual = checksum_type.checksum(&copied_data);
            if checksum_footer != checksum_footer_actual {
                copied_data[start..start + 4].copy_from_slice(&checksum_footer.to_le_bytes());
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
            rank_block_offset,
            checksum_other_meta,
            data_block_offset,
            pk_filter_block_offset,
            iblock_offset,
            prop_offset,
            magic,
        })
    }

    /// Returns the starting offset of the metadata blocks in the PackedFile
    /// indicated by this footer.
    ///
    /// As undex Block is the first metadata block, its offset is returned.
    pub fn metadata_offset(&self) -> u64 {
        self.iblock_offset
    }
}

/// Enum wrapper for DedicatedFile that determines PK type at runtime.
#[derive(Debug)]
pub enum EDedicatedFile<Info> {
    Int(DedicatedFile<Info, IntPk>),
    Common(DedicatedFile<Info, CommonPk>),
}

impl<Info: Clone> Clone for EDedicatedFile<Info> {
    fn clone(&self) -> Self {
        match self {
            Self::Int(file) => Self::Int(file.clone()),
            Self::Common(file) => Self::Common(file.clone()),
        }
    }
}

/// An in-memory FtsDedicatedFile. Only minimal metadata is kept in memory.
/// Main data is accessed through mmap, accelerated data is cached through
/// TtlCache.
pub struct DedicatedFile<Info, Pk>(Arc<DedicatedFileCore<Info, Pk>>);

impl<Info, Pk> Clone for DedicatedFile<Info, Pk> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

/// Core implementation of DedicatedFile
struct DedicatedFileCore<Info, Pk> {
    file: Arc<dyn File>,

    iblock: TtlCache<ftspb::DedFileIBlock>,
    pk_filter: TtlCache<BinaryFuse8>,
    rank_block: TtlCache<ftspb::DedFileRankBlock>,
    props: ftspb::DedFilePropBlock,
    footer: DedicatedFileFooter,
    hblock_checked: RwLock<Vec<bool>>, // AtomicBool would be better

    hblock_accessor_cache: HBlockCache,
    handle_prefix_sum: RwLock<Option<Arc<Vec<usize>>>>,

    // Tantivy index cache - Caches initialized tantivy Index.
    // tantivy_index_cache: OnceCell<tantivy::Index>,
    additional_info: Info,

    _marker: std::marker::PhantomData<Pk>,
}

// Static helper methods on DedicatedFile<(), ()>
impl DedicatedFile<(), ()> {
    /// Load the footer from the packed file.
    fn load_footer(file: &dyn File) -> Result<DedicatedFileFooter> {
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
        file: &dyn File,
        footer: &DedicatedFileFooter,
    ) -> Result<ftspb::DedFilePropBlock> {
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
        let mut prop = ftspb::DedFilePropBlock::new();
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
    fn verify_meta_checksum(file: &dyn File, footer: &DedicatedFileFooter) -> Result<()> {
        let mut meta_checksum = 0u32;

        let file_size = file.size();
        let footer_start = file_size - FTS_DEDICATED_FILE_FOOTER_SIZE as u64;
        let meta_start = footer.metadata_offset();
        let meta_len = footer_start - meta_start;
        let meta_data = file.read_table_meta(meta_start, meta_len as usize)?;
        meta_checksum = footer.checksum_type.append(meta_checksum, &meta_data);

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
    fn load_iblock(file: &dyn File, footer: &DedicatedFileFooter) -> Result<ftspb::DedFileIBlock> {
        let offset = footer.iblock_offset;
        let length = footer.pk_filter_block_offset - footer.iblock_offset;
        let data = file.read_table_meta(offset, length as usize)?;

        let mut iblock = ftspb::DedFileIBlock::new();
        iblock.merge_from_bytes(&data)?;

        if iblock.hblock_start_key.is_empty() || iblock.hblock_offsets.is_empty() {
            bail!("iblock broken: hblock_start_key and hblock_offsets must not be empty");
        }
        if iblock.hblock_start_key.len() + 1 != iblock.hblock_offsets.len() {
            bail!(
                "iblock broken: hblock_start_key.len={} but hblock_offsets.len={}, expected N+1 relationship",
                iblock.hblock_start_key.len(),
                iblock.hblock_offsets.len()
            );
        }

        Ok(iblock)
    }

    /// Load the PK filter block from the dedicated file.
    fn load_pk_filter(file: &dyn File, footer: &DedicatedFileFooter) -> Result<BinaryFuse8> {
        let offset = footer.pk_filter_block_offset;
        let length = footer.prop_offset - footer.pk_filter_block_offset;
        let data = file.read_table_meta(offset, length as usize)?;

        let filter =
            BinaryFuse8::try_from_bytes(&data).map_err(|e| anyhow!("Bad pk filter: {}", e))?;
        Ok(filter)
    }

    /// Load the rank block from the dedicated file.
    fn load_rank_block(
        file: &dyn File,
        footer: &DedicatedFileFooter,
    ) -> Result<ftspb::DedFileRankBlock> {
        if footer.rank_block_offset == 0 || footer.rank_block_offset >= footer.prop_offset {
            bail!("Rank block offset missing or invalid");
        }
        if footer.rank_block_offset < footer.pk_filter_block_offset {
            bail!(
                "Rank block offset {:#x} is before PK filter block {:#x}",
                footer.rank_block_offset,
                footer.pk_filter_block_offset
            );
        }
        let length = footer.prop_offset - footer.rank_block_offset;
        if length == 0 {
            bail!("Rank block has zero size, this should not happen");
        }
        let data = file.read_table_meta(footer.rank_block_offset, length as usize)?;
        let mut block = ftspb::DedFileRankBlock::new();
        block.merge_from_bytes(&data)?;
        if block.get_stride() == 0 {
            bail!("Rank block stride must be non-zero");
        }
        Ok(block)
    }

    /// Create a new DedicatedFile from a remote file.
    pub fn new(file: Arc<dyn File>, hblock_cache: HBlockCache) -> Result<EDedicatedFile<()>> {
        EDedicatedFile::<()>::new_with_info(file, hblock_cache, ())
    }

    /// Calculate IA segment offsets for an FTS dedicated file based on handle
    /// blocks and data block. This function reads the handle index block and
    /// calculates segment boundaries based on the standard IA segment size.
    ///
    /// DedicatedFile layout: Handle Blocks -> Data Block -> Metadata Blocks ->
    /// Footer We need to create segments that respect both handle block
    /// boundaries and the large data block.
    pub fn generate_ia_segment_boundaries(file: &dyn File, segment_size: u64) -> Result<Vec<u64>> {
        let footer = DedicatedFile::load_footer(file)?;
        let iblock = DedicatedFile::load_iblock(file, &footer)?;

        let mut segment_offsets = vec![0]; // Always start with offset 0
        let mut current_segment_start = 0u64;

        // 1. First, create segments based on handle block boundaries
        // Handle blocks are typically small and numerous, so we group them into
        // segments
        for &block_offset in &iblock.hblock_offsets {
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
        let props = DedicatedFile::load_props(file, &footer)?;
        let tantivy_files = props.get_tantivy_files();

        // Collect boundaries of all Tantivy files
        let mut tantivy_file_boundaries = Vec::new();
        let file_ranges = [
            tantivy_files.get_meta(),
            tantivy_files.get_managed(),
            tantivy_files.get_term(),
            tantivy_files.get_idx(),
            tantivy_files.get_pos(),
            tantivy_files.get_store(),
            tantivy_files.get_fast(),
            tantivy_files.get_fieldnorm(),
        ];

        for file_range in file_ranges {
            if file_range.get_size() > 0 {
                let file_start = data_block_start + file_range.get_offset();
                tantivy_file_boundaries.push(file_start);
            }
        }

        // Sort by file start position and remove duplicates.
        tantivy_file_boundaries.sort_unstable();
        tantivy_file_boundaries.dedup();

        // Create segment boundaries for each Tantivy file.
        for &file_start in &tantivy_file_boundaries {
            // If the file start is far enough from the current segment start, create a new
            // segment.
            if file_start >= current_segment_start + segment_size {
                segment_offsets.push(file_start);
                current_segment_start = file_start;
            }
        }

        segment_offsets.push(footer.iblock_offset);

        Ok(segment_offsets)
    }
}

impl<Info: Debug, Pk: PkType> Debug for DedicatedFile<Info, Pk> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DedicatedFile")
            .field("file_id", &self.0.file.id())
            .field("props", &self.0.props)
            .field("info", &self.0.additional_info)
            .finish()
    }
}

impl<Info> EDedicatedFile<Info> {
    pub fn new_with_info(
        file: Arc<dyn File>,
        hblock_cache: HBlockCache,
        additional_info: Info,
    ) -> Result<Self> {
        let footer = DedicatedFile::load_footer(file.as_ref())?;
        let props = DedicatedFile::load_props(file.as_ref(), &footer)?;

        let is_int_handle = props.get_is_int_handle();

        if is_int_handle {
            Ok(EDedicatedFile::Int(DedicatedFile(Arc::new(
                DedicatedFileCore {
                    file,
                    iblock: TtlCache::default(),
                    pk_filter: TtlCache::default(),
                    rank_block: TtlCache::default(),
                    props,
                    footer,
                    hblock_checked: RwLock::new(vec![]),
                    hblock_accessor_cache: hblock_cache,
                    handle_prefix_sum: RwLock::new(None),
                    additional_info,

                    _marker: std::marker::PhantomData,
                },
            ))))
        } else {
            Ok(EDedicatedFile::Common(DedicatedFile(Arc::new(
                DedicatedFileCore {
                    file,
                    iblock: TtlCache::default(),
                    pk_filter: TtlCache::default(),
                    rank_block: TtlCache::default(),
                    props,
                    footer,
                    hblock_checked: RwLock::new(vec![]),
                    hblock_accessor_cache: hblock_cache,
                    handle_prefix_sum: RwLock::new(None),
                    additional_info,

                    _marker: std::marker::PhantomData,
                },
            ))))
        }
    }

    /// Returns the metadata attached to this dedicated file.
    pub fn info(&self) -> &Info {
        match self {
            EDedicatedFile::Int(file) => file.info(),
            EDedicatedFile::Common(file) => file.info(),
        }
    }

    /// Build a Tantivy reader from the embedded index data.
    pub async fn read_tantivy_index(&self) -> Result<clara_fts::IndexReader> {
        match self {
            EDedicatedFile::Int(f) => f.read_tantivy_index().await,
            EDedicatedFile::Common(f) => f.read_tantivy_index().await,
        }
    }

    /// Returns the file ID.
    pub fn id(&self) -> u64 {
        match self {
            EDedicatedFile::Int(file) => file.id(),
            EDedicatedFile::Common(file) => file.id(),
        }
    }

    pub fn is_int_handle(&self) -> bool {
        matches!(self, EDedicatedFile::Int(_))
    }

    /// Access the underlying file.
    pub fn file(&self) -> &Arc<dyn File> {
        match self {
            EDedicatedFile::Int(file) => file.file(),
            EDedicatedFile::Common(file) => file.file(),
        }
    }

    pub fn as_int(&self) -> Option<&DedicatedFile<Info, IntPk>> {
        match self {
            EDedicatedFile::Int(file) => Some(file),
            _ => None,
        }
    }

    pub fn as_common(&self) -> Option<&DedicatedFile<Info, CommonPk>> {
        match self {
            EDedicatedFile::Common(file) => Some(file),
            _ => None,
        }
    }

    pub async fn open_tantivy_index(&self) -> Result<tantivy::Index> {
        match self {
            EDedicatedFile::Int(file) => file.open_tantivy_index().await,
            EDedicatedFile::Common(file) => file.open_tantivy_index().await,
        }
    }

    /// Returns the property block of this dedicated file.
    #[inline]
    pub fn props(&self) -> &ftspb::DedFilePropBlock {
        match self {
            EDedicatedFile::Int(file) => file.props(),
            EDedicatedFile::Common(file) => file.props(),
        }
    }
}

impl<Info, Pk: PkType> DedicatedFile<Info, Pk> {
    /// Returns the additional info stored with this DedicatedFile.
    #[inline]
    pub fn info(&self) -> &Info {
        &self.0.additional_info
    }

    /// Returns the file ID of the underlying IA file.
    #[inline]
    pub fn id(&self) -> u64 {
        self.0.file.id()
    }

    /// Access the underlying file.
    #[inline]
    pub fn file(&self) -> &Arc<dyn File> {
        &self.0.file
    }

    /// Returns whether the primary key is int.
    pub fn is_pk_int(&self) -> bool {
        Pk::IS_INT
    }

    /// Returns the version at the given primary key index.
    #[inline]
    pub async fn version_at(&self, i: usize) -> u64 {
        let (handle_idx, local_idx) = self
            .locate_handle_position(i)
            .expect("locate handle position failed");
        let accessor = self
            .access_hblock(handle_idx)
            .await
            .expect("get DedicatedFile handle block accessor failed.");

        accessor.version_at(local_idx)
    }

    /// Returns the delete mark at the given primary key index.
    #[inline]
    pub async fn is_deleted_at(&self, i: usize) -> u8 {
        let (handle_idx, local_idx) = self
            .locate_handle_position(i)
            .expect("locate handle position failed");
        let accessor = self
            .access_hblock(handle_idx)
            .await
            .expect("get DedicatedFile handle block accessor failed.");

        accessor.is_deleted_at(local_idx)
    }

    pub async fn get_handle_by_idx(&self, i: usize) -> Bytes {
        let (handle_idx, local_idx) = self
            .locate_handle_position(i)
            .expect("locate handle position failed");
        let accessor = self
            .access_hblock(handle_idx)
            .await
            .expect("get DedicatedFile handle block accessor failed.");

        accessor.get_handle_by_idx(local_idx)
    }

    /// Get or load Handle index block.
    fn get_iblock(&self) -> Result<Arc<ftspb::DedFileIBlock>> {
        // ... TtlCache get-or-create implementation ...
        self.0
            .iblock
            .get(|| DedicatedFile::load_iblock(self.0.file.as_ref(), &self.0.footer))
    }

    /// Get or load primary key filter.
    fn get_pk_filter(&self) -> Result<Arc<BinaryFuse8>> {
        // ... TtlCache get-or-create implementation ...
        self.0
            .pk_filter
            .get(|| DedicatedFile::load_pk_filter(self.0.file.as_ref(), &self.0.footer))
    }

    /// Get footer.
    pub fn footer(&self) -> &DedicatedFileFooter {
        &self.0.footer
    }

    /// Get property block.
    pub fn props(&self) -> &ftspb::DedFilePropBlock {
        &self.0.props
    }

    fn get_rank_block(&self) -> Result<Option<Arc<ftspb::DedFileRankBlock>>> {
        if self.0.footer.rank_block_offset == 0 {
            return Ok(None);
        }
        let block = self
            .0
            .rank_block
            .get(|| DedicatedFile::load_rank_block(self.0.file.as_ref(), &self.0.footer))?;
        Ok(Some(block))
    }

    /// Build a Tantivy reader from the embedded index data.
    pub async fn read_tantivy_index(&self) -> Result<clara_fts::IndexReader> {
        let bytes_dir = self.load_tantivy_directory().await?;
        clara_fts::IndexReader::new(bytes_dir)
    }

    /// Opens a Tantivy index backed by this dedicated file.
    pub async fn open_tantivy_index(&self) -> Result<tantivy::Index> {
        let bytes_dir = self.load_tantivy_directory().await?;
        Ok(tantivy::Index::open(bytes_dir)?)
    }

    async fn load_tantivy_directory(&self) -> Result<BytesDirRO> {
        let props = self.props();
        let footer = self.footer();
        let data_off = footer.data_block_offset;
        let t_files = props.get_tantivy_files();

        let load_range = |off: u64, size: u64| async move {
            if size == 0 {
                return Ok(Bytes::new());
            }
            self.file()
                .mmap_range(data_off + off, size as usize)
                .await
                .map(|(b, _)| b)
        };

        let (meta_json, managed_json, term, idx, pos, store, fast, fieldnorm) = tokio::try_join!(
            load_range(
                t_files.get_meta().get_offset(),
                t_files.get_meta().get_size()
            ),
            load_range(
                t_files.get_managed().get_offset(),
                t_files.get_managed().get_size()
            ),
            load_range(
                t_files.get_term().get_offset(),
                t_files.get_term().get_size()
            ),
            load_range(t_files.get_idx().get_offset(), t_files.get_idx().get_size()),
            load_range(t_files.get_pos().get_offset(), t_files.get_pos().get_size()),
            load_range(
                t_files.get_store().get_offset(),
                t_files.get_store().get_size()
            ),
            load_range(
                t_files.get_fast().get_offset(),
                t_files.get_fast().get_size()
            ),
            load_range(
                t_files.get_fieldnorm().get_offset(),
                t_files.get_fieldnorm().get_size()
            ),
        )?;

        Ok(BytesDirRO {
            meta_json,
            managed_json,
            term,
            idx,
            pos,
            store,
            fast,
            fieldnorm,
        })
    }

    /// Load handle block from disk with checksum verification
    async fn load_hblock_accessor(&self, hblock_idx: usize) -> Result<HBlockAccessor<Pk>> {
        // Get handle index block
        let iblock = self.get_iblock()?;

        // Get Handle Block data
        if hblock_idx + 1 >= iblock.hblock_offsets.len() {
            bail!("Handle block index {} out of bounds", hblock_idx);
        }
        let block_offset = iblock.hblock_offsets[hblock_idx];

        // Calculate block end offset using N+1 offset array
        let block_end_offset = iblock.hblock_offsets[hblock_idx + 1];
        let block_len = block_end_offset - block_offset;

        let (data, _) = self
            .0
            .file
            .mmap_range(block_offset, block_len as usize)
            .await?;

        // Use HBlockAccessor to search within the block
        // The Pk type parameter is already known from DedicatedFile<Info, Pk>
        let block_accessor = HBlockAccessor::<Pk>::new(data)?;

        // Verify checksum if not already verified
        let need_checksum = {
            let checked_hblock = self.0.hblock_checked.read().unwrap();
            checked_hblock.is_empty() || !checked_hblock.get(hblock_idx).unwrap_or(&false)
        };

        if need_checksum {
            let checksum_type = ChecksumType::from(self.0.footer.checksum_type as u8);
            block_accessor.verify_checksum(checksum_type)?;

            // Mark this handle block as verified
            {
                let mut hblock_checked = self.0.hblock_checked.write().unwrap();
                if hblock_checked.is_empty() {
                    hblock_checked.resize(iblock.hblock_offsets.len(), false);
                }
                if hblock_idx < hblock_checked.len() {
                    hblock_checked[hblock_idx] = true;
                }
            }
        }

        Ok(block_accessor)
    }

    /// Find the index of Handle Block that might contain the given primary key.
    fn find_hblock_offset(&self, pk_encoded: &[u8]) -> Result<Option<usize>> {
        let index_block = self.get_iblock()?;
        let n = index_block.hblock_start_key.len();

        let pos = crate::table::search(n, |i| {
            index_block.hblock_start_key[i].as_slice() > pk_encoded
        });

        if pos == 0 {
            return Ok(None);
        }

        Ok(Some(pos - 1))
    }

    async fn access_hblock(&self, block_idx: usize) -> Result<Arc<HBlockAccessor<Pk>>> {
        let cache_key = HBlockCacheKey::new(self.0.file.id(), block_idx);
        let init = async {
            let accessor = self.load_hblock_accessor(block_idx).await?;
            // Wrap in Arc<dyn Any> for type-erased storage
            let arc_accessor: Arc<HBlockAccessor<Pk>> = Arc::new(accessor);
            Ok::<_, anyhow::Error>(arc_accessor as Arc<dyn std::any::Any + Send + Sync>)
        };

        let cached = self
            .0
            .hblock_accessor_cache
            .try_get_with_async(cache_key, init)
            .await?;

        // Downcast from Arc<dyn Any> back to Arc<HBlockAccessor<Pk>>
        cached
            .downcast::<HBlockAccessor<Pk>>()
            .map_err(|_| anyhow!("PK type mismatch in cache"))
    }

    fn locate_handle_position(&self, idx: usize) -> Result<(usize, usize)> {
        let iblock = self.get_iblock()?;
        if let Some(pos) = self.locate_with_rank(idx, &iblock)? {
            return Ok(pos);
        }
        self.locate_with_prefix(idx, &iblock)
    }

    fn locate_with_rank(
        &self,
        idx: usize,
        iblock: &ftspb::DedFileIBlock,
    ) -> Result<Option<(usize, usize)>> {
        let Some(rank_block) = self.get_rank_block()? else {
            return Ok(None);
        };
        let stride = rank_block.get_stride() as usize;
        if stride == 0 {
            return Ok(None);
        }
        let entries = rank_block.get_entries();
        if entries.is_empty() {
            return Ok(None);
        }
        let bucket = idx / stride;
        if bucket >= entries.len() {
            return Ok(None);
        }
        let entry = &entries[bucket];
        let mut block_idx = entry.get_block_id() as usize;
        if block_idx >= iblock.hblock_handle_num.len() {
            return Ok(None);
        }
        let mut local_idx = entry.get_local_idx() as usize;
        let mut remaining = idx % stride;
        while remaining > 0 {
            let block_count = iblock.hblock_handle_num[block_idx] as usize;
            if local_idx >= block_count {
                return Ok(None);
            }
            let available = block_count - local_idx - 1;
            if remaining <= available {
                local_idx += remaining;
                remaining = 0;
            } else {
                remaining = remaining
                    .checked_sub(available + 1)
                    .ok_or_else(|| anyhow!("rank locator underflow"))?;
                block_idx += 1;
                local_idx = 0;
                if block_idx >= iblock.hblock_handle_num.len() {
                    return Ok(None);
                }
            }
        }
        Ok(Some((block_idx, local_idx)))
    }

    fn locate_with_prefix(
        &self,
        idx: usize,
        iblock: &ftspb::DedFileIBlock,
    ) -> Result<(usize, usize)> {
        let prefix = self.get_or_build_handle_prefix_sum(iblock)?;
        if prefix.len() <= 1 {
            bail!("iblock does not contain any handle blocks");
        }
        let partition_point = prefix.partition_point(|&sum| sum <= idx);
        if partition_point == 0 || partition_point >= prefix.len() {
            bail!("handle index {} out of range", idx);
        }
        let block_idx = partition_point - 1;
        if block_idx >= iblock.hblock_handle_num.len() {
            bail!(
                "handle index {} mapped to invalid block {}, total blocks {}",
                idx,
                block_idx,
                iblock.hblock_handle_num.len()
            );
        }
        let block_start = prefix[block_idx];
        let local_idx = idx
            .checked_sub(block_start)
            .ok_or_else(|| anyhow!("handle index underflow"))?;
        if local_idx >= iblock.hblock_handle_num[block_idx] as usize {
            bail!(
                "handle index {} mapped to invalid local index {} in block {}",
                idx,
                local_idx,
                block_idx
            );
        }
        Ok((block_idx, local_idx))
    }

    fn get_or_build_handle_prefix_sum(
        &self,
        iblock: &ftspb::DedFileIBlock,
    ) -> Result<Arc<Vec<usize>>> {
        {
            let cache = self.0.handle_prefix_sum.read().unwrap();
            if let Some(prefix) = cache.as_ref() {
                return Ok(prefix.clone());
            }
        }

        let mut cache = self.0.handle_prefix_sum.write().unwrap();
        if let Some(prefix) = cache.as_ref() {
            return Ok(prefix.clone());
        }

        let computed = Self::build_handle_prefix_sum(iblock)?;
        let computed = Arc::new(computed);
        *cache = Some(computed.clone());
        Ok(computed)
    }

    fn build_handle_prefix_sum(iblock: &ftspb::DedFileIBlock) -> Result<Vec<usize>> {
        let handle_counts = iblock.get_hblock_handle_num();
        if handle_counts.is_empty() {
            bail!("iblock has no handle count entries");
        }
        let mut prefix = Vec::with_capacity(handle_counts.len() + 1);
        prefix.push(0);
        let mut total = 0usize;
        for (block_idx, count) in handle_counts.iter().enumerate() {
            let block_count = *count as usize;
            total = total
                .checked_add(block_count)
                .ok_or_else(|| anyhow!("handle count overflow at block {}", block_idx))?;
            prefix.push(total);
        }
        Ok(prefix)
    }
}

/// A zero-copy accessor for reading Handle Block.
#[derive(Clone)]
pub struct HBlockAccessor<Pk: PkType> {
    data: Bytes,
    n_pk: u32,

    /// 'static because comes from `data`.
    /// MUST NOT expose to outside.
    unsafe_versions: &'static [u64],
    /// 'static because comes from `data`.
    /// MUST NOT expose to outside.
    unsafe_delete_marks: &'static [u8],
    /// 'static because comes from `data`.
    /// MUST NOT expose to outside.
    unsafe_pk_common_offsets: &'static [u64],

    pk_data: Bytes,

    _marker: std::marker::PhantomData<Pk>,
}

impl<Pk: PkType> HBlockAccessor<Pk> {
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
    fn new(mut data: Bytes) -> Result<Self> {
        use crate::codecutil::next_aligned_offset;

        let original_data = data.clone();

        // 1. Read PK count (u32)
        let n_pk = data.get_u32_le();
        if n_pk == 0 {
            bail!("Handle block cannot have zero PKs");
        }

        // 2. Skip padding to align to 8 bytes
        let mut current_offset = 4; // u32 for n_pk
        let next_offset = next_aligned_offset(current_offset, 8);
        if next_offset > current_offset {
            data.advance(next_offset - current_offset);
            current_offset = next_offset;
        }

        // 3. Read versions array [u64] (mmap mapped)
        let versions_size = (n_pk as usize) * 8;
        let versions_data = data.try_get_first(versions_size)?;
        let versions = versions_data.try_as_slice::<u64>()?;
        current_offset += versions_size;

        // 4. Read delete marks array [u8] (mmap mapped)
        let delete_marks_size = n_pk as usize;
        let delete_marks_data = data.try_get_first(delete_marks_size)?;
        let delete_marks = delete_marks_data.as_ref();
        current_offset += delete_marks_size;

        // 5. Align to 8 bytes
        let next_offset = next_aligned_offset(current_offset, 8);
        if next_offset > current_offset {
            data.advance(next_offset - current_offset);
            current_offset = next_offset;
        }

        // 6. Handle Common Handle Offsets [u64] (only exists for Common Handle, mmap
        //    mapped, has n+1 items)
        let (pk_common_offsets, pk_data_size) = if !Pk::IS_INT {
            let offsets_size = ((n_pk + 1) as usize) * 8; // n_pk + 1 u64s
            let offsets_data = data.try_get_first(offsets_size)?;
            let offsets = offsets_data.try_as_slice::<u64>()?;
            current_offset += offsets_size;

            // 7. Align to 8 bytes
            let next_offset = next_aligned_offset(current_offset, 8);
            if next_offset > current_offset {
                data.advance(next_offset - current_offset);
                current_offset = next_offset;
                let _ = current_offset;
            }

            let pk_data_size = offsets[n_pk as usize] as usize;

            let offsets_static = unsafe { crate::util::extend_lifetime(offsets) };
            (offsets_static, pk_data_size)
        } else {
            // For integer PK, no offset array, directly calculate data size
            (&[] as &[u64], (n_pk as usize) * 8) // Integer PK: u64 * n_pk
        };

        // 8. Read Primary Key Data Bytes (mmap mapped)
        let pk_data = data.try_get_first(pk_data_size)?;
        let versions_static = unsafe { crate::util::extend_lifetime(versions) };
        let delete_marks_static = unsafe { crate::util::extend_lifetime(delete_marks) };

        Ok(Self {
            data: original_data,
            n_pk,
            unsafe_versions: versions_static,
            unsafe_delete_marks: delete_marks_static,
            unsafe_pk_common_offsets: pk_common_offsets,
            pk_data,

            _marker: std::marker::PhantomData,
        })
    }

    /// Verify the checksum of this Handle Block
    fn verify_checksum(&self, checksum_type: ChecksumType) -> Result<()> {
        let mut data_clone = self.data.clone();

        // The block is aligned to 8 bytes. The layout is:
        // [content][checksum: 4 bytes][padding: 4 bytes]
        // We read the last 8 bytes to get the checksum_bytes.
        let checksum_bytes = data_clone.try_get_last(8)?;

        // The checksum_bytes contains the checksum in its first 4 bytes.
        let mut checksum_reader = &checksum_bytes[..4];
        let checksum = checksum_reader.get_u32_le();

        let calculated_checksum = checksum_type.checksum(&data_clone);

        if checksum != calculated_checksum {
            bail!(
                "Handle block checksum mismatch: calculated {:#08x}, stored {:#08x}",
                calculated_checksum,
                checksum
            );
        }

        Ok(())
    }

    /// Returns the version at the given primary key index.
    #[inline]
    pub fn version_at(&self, i: usize) -> u64 {
        self.unsafe_versions[i]
    }

    /// Returns the delete mark at the given primary key index.
    #[inline]
    pub fn is_deleted_at(&self, i: usize) -> u8 {
        self.unsafe_delete_marks[i]
    }

    pub fn get_handle_by_idx(&self, i: usize) -> Bytes {
        if Pk::IS_INT {
            return self.pk_data.slice(i * 8..i * 8 + 8);
        }
        let start_offset = self.unsafe_pk_common_offsets[i] as usize;
        let end_offset = self.unsafe_pk_common_offsets[i + 1] as usize;
        self.pk_data.slice(start_offset..end_offset)
    }
}
