// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{cmp::Ordering, convert::TryFrom, mem, ops::Deref};

use byteorder::{ByteOrder, LittleEndian};
use bytes::{Buf, BufMut};
use cloud_encryption::EncryptionKey;
use farmhash;
use txn_types::decode_lock_max_ts;
use xorf::BinaryFuse8;

use super::{BlockFormat, BlockV1Builder, split_columns_block_builder::SplitColumnsBlockBuilder};
use crate::table::{
    ChecksumType, Error, InnerKey, LZ4_COMPRESSION, NO_COMPRESSION, Result, SnapVersion, Value,
    ZSTD_COMPRESSION,
    blobtable::BlobRef,
    compression::{lz4_compress_append, zstd_compress_append},
};

pub const PROP_KEY_SMALLEST: &[u8] = b"smallest";
pub const PROP_KEY_BIGGEST: &[u8] = b"biggest";
pub const PROP_KEY_MAX_TS: &[u8] = b"max_ts";
pub const PROP_KEY_MAX_LOCK_TS: &[u8] = b"max_lock_ts";
pub const PROP_KEY_ENTRIES: &[u8] = b"entries";
pub const PROP_KEY_OLD_ENTRIES: &[u8] = b"old_entries";
pub const PROP_KEY_TOMBS: &[u8] = b"tombs";
pub const PROP_KEY_KV_SIZE: &[u8] = b"kv_size";
/// `kv_size` of the old-version entries. Absent on files written before it.
pub const PROP_KEY_OLD_KV_SIZE: &[u8] = b"old_kv_size";
/// The blob lengths `old_kv_size` counts for old blob refs. Written whenever
/// `old_kv_size` is.
pub const PROP_KEY_OLD_BLOB_SIZE: &[u8] = b"old_blob_size";
pub const PROP_KEY_IN_USE_TOTAL_BLOB_SIZE: &[u8] = b"in_use_total_blob_size";
/// The bytes of inline values at least `min_blob_size` long, the bytes a
/// compaction would separate into blob tables. Written only by builders given
/// the threshold with [`Builder::set_min_blob_size`].
pub const PROP_KEY_BLOB_ELIGIBLE_INLINE_SIZE: &[u8] = b"blob_eligible_inline_size";
pub const PROP_KEY_ENCRYPTION_VER: &[u8] = b"encryption_ver";
pub const PROP_KEY_SNAP_VERSION: &[u8] = b"l0_ver"; // keep the l0_ver for compatibility.
/// Data-block format for both current and old-version sections.
///
/// Its absence means Block V1 for compatibility with SSTs written before
/// multiple data-block formats were introduced.
pub(super) const PROP_KEY_DATA_BLOCK_FORMAT: &[u8] = b"data_block_format";
pub const AUX_INDEX_BINARY_FUSE8: u32 = 1;
pub const INDEX_FORMAT_V1: u32 = 1;
pub const TABLE_FORMAT_V1: u16 = 1;
pub const MAGIC_NUMBER: u32 = 2940551257;
pub const MAGIC_NUMBER_SPLIT_L0: u32 = 2940551258;
pub const BLOCK_ADDR_SIZE: usize = mem::size_of::<BlockAddress>();
/// Safety limit for the **uncompressed** size of an old-version block.
///
/// Old versions of the same key are appended into the same old block and the
/// block is only rotated when the key changes. Under workloads where one key
/// has a very large version history, the uncompressed old block can grow very
/// large and exceed LZ4's supported input size, causing block corruption.
/// See https://github.com/tidbcloud/cloud-storage-engine/issues/4615.
pub const DEFAULT_OLD_BLOCK_UNCOMPRESSED_SIZE_LIMIT: usize = 1536 * 1024 * 1024; // 1.5 GiB

const DEFAULT_BLOCK_UNCOMPRESSED_SIZE_LIMIT: usize = DEFAULT_OLD_BLOCK_UNCOMPRESSED_SIZE_LIMIT;

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct TableBuilderOptions {
    pub block_size: usize,
    pub max_table_size: usize,
    pub compression_tps: [u8; 3],
    pub compression_lvl: i32,
    pub flush_split_l0: bool,
}

impl Default for TableBuilderOptions {
    fn default() -> Self {
        Self {
            block_size: 64 * 1024,
            max_table_size: 16 * 1024 * 1024,
            compression_tps: [LZ4_COMPRESSION, ZSTD_COMPRESSION, ZSTD_COMPRESSION],
            compression_lvl: 3,
            flush_split_l0: false,
        }
    }
}

/// A structure to manage a slice of entries in a block.
///
/// This struct is used to store the serialized data of entries and their
/// corresponding offsets. It provides methods to append new entries,
/// retrieve specific entries, and manage the internal buffer size.
#[derive(Default)]
pub(crate) struct EntrySlice {
    /// The buffer that holds the serialized entry data.
    buf: Vec<u8>,

    /// A vector that stores the end offsets of each entry in the buffer.
    /// This allows for efficient retrieval of individual entries.
    end_offs: Vec<u32>,
}

impl EntrySlice {
    /// Appends an entry only if its cumulative end offset fits in u32.
    /// Format errors leave the entry slice unchanged.
    pub(crate) fn try_append(&mut self, data: &[u8]) -> Result<()> {
        let end_off = self
            .buf
            .len()
            .checked_add(data.len())
            .and_then(|len| u32::try_from(len).ok())
            .ok_or(Error::FormatLimitExceeded)?;
        self.buf.extend_from_slice(data);
        self.end_offs.push(end_off);
        Ok(())
    }

    pub(crate) fn append(&mut self, data: &[u8]) {
        self.buf.extend_from_slice(data);
        self.end_offs.push(self.buf.len() as u32);
    }

    pub(super) fn append_value(&mut self, val: Value, blob_ref: Option<BlobRef>) {
        let old_len = self.buf.len();
        let new_len = if blob_ref.is_some() {
            old_len + val.encoded_size_with_blob_ref()
        } else {
            old_len + val.encoded_size()
        };
        self.buf.resize(new_len, 0);
        let slice = self.buf.as_mut_slice();
        match blob_ref {
            Some(blob_ref) => val.encode_with_blob_ref(&mut slice[old_len..], blob_ref),
            None => val.encode(&mut slice[old_len..]),
        }
        self.end_offs.push(new_len as u32);
    }

    pub(crate) fn length(&self) -> usize {
        self.end_offs.len()
    }

    pub(crate) fn get_last(&self) -> &[u8] {
        self.get_entry(self.length() - 1)
    }

    pub(crate) fn get_entry(&self, i: usize) -> &[u8] {
        let start_off = if i > 0 {
            self.end_offs[i - 1] as usize
        } else {
            0
        };
        let slice = self.buf.as_slice();
        &slice[start_off..self.end_offs[i] as usize]
    }

    pub(crate) fn reset(&mut self) {
        self.buf.truncate(0);
        self.end_offs.truncate(0);
    }
}

/// Builds a Block V1 SST.
///
/// Format-aware engine paths use the crate-private [`FormatBuilder`]. This
/// wrapper keeps the public Block V1 construction path without exposing the
/// format-specific builder contract.
pub struct Builder(BuilderImpl<BlockV1Builder>);

/// Persisted format identifier for an original SST data block.
pub const BLOCK_FORMAT_V1: u32 = super::BLOCK_V1_FORMAT_ID;

impl Default for Builder {
    fn default() -> Self {
        Self::new(0, 0, NO_COMPRESSION, 0, ChecksumType::default(), None)
    }
}

impl Builder {
    // compression_lvl is the compression level for zstd compression only.
    pub fn new(
        sst_fid: u64,
        block_size: usize,
        compression_tp: u8,
        compression_lvl: i32,
        checksum_type: ChecksumType,
        encryption_key: Option<EncryptionKey>,
    ) -> Self {
        Self(BuilderImpl::new_with_block_builder(
            sst_fid,
            block_size,
            compression_tp,
            compression_lvl,
            checksum_type,
            encryption_key,
        ))
    }

    pub fn set_snap_version(&mut self, snap_version: SnapVersion) {
        self.0.set_snap_version(snap_version);
    }

    pub fn set_is_lock_cf(&mut self) {
        self.0.set_is_lock_cf();
    }

    /// Records the bytes of inline values at least `min_blob_size` long so
    /// compactions can decide whether to separate them into blob tables.
    /// Only WRITE_CF tables need this property.
    pub fn set_min_blob_size(&mut self, min_blob_size: u32) {
        self.0.set_min_blob_size(min_blob_size);
    }

    pub fn reset(&mut self, sst_fid: u64) {
        self.0.reset(sst_fid);
    }

    /// Adds one entry. Keys must be added in increasing order.
    ///
    /// # Errors
    ///
    /// Any error invalidates this builder. The caller must discard it instead
    /// of retrying, finishing, or resetting it.
    pub fn add(
        &mut self,
        inner_key: InnerKey<'_>,
        val: &Value,
        blob_ref: Option<BlobRef>,
    ) -> Result<()> {
        self.0.add(inner_key, val, blob_ref)
    }

    pub fn estimated_size(&self) -> usize {
        self.0.estimated_size()
    }

    pub fn finish(&mut self, base_off: u32, data_buf: &mut Vec<u8>) -> Result<BuildResult> {
        self.0.finish(base_off, data_buf)
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn get_smallest(&self) -> &[u8] {
        self.0.get_smallest()
    }

    pub fn get_biggest(&self) -> &[u8] {
        self.0.get_biggest()
    }

    pub fn get_compression_type(&self) -> u8 {
        self.0.get_compression_type()
    }

    pub fn get_compression_level(&self) -> i32 {
        self.0.get_compression_level()
    }

    pub fn get_total_blob_size(&self) -> u64 {
        self.0.get_total_blob_size()
    }
}

/// Builds one SST using one statically selected data-block implementation.
///
/// Current and old-version entries remain in separate physical sections, but
/// both sections use `DataBlockBuilder`.
pub(super) struct BuilderImpl<DataBlockBuilder> {
    /// The unique identifier for the SSTable being built.
    sst_fid: u64,
    /// Responsible for constructing the current data block, handling the latest
    /// versions of keys.
    current_writer: BlockWriter<DataBlockBuilder>,
    /// Responsible for constructing the old data block, handling older versions
    /// of keys.
    old_version_writer: BlockWriter<DataBlockBuilder>,
    /// The target size for each block within the SSTable.
    block_size: usize,
    /// The type of checksum used for data integrity verification.
    checksum_type: ChecksumType,
    /// A collection of hash values for the keys, used for building auxiliary
    /// structures like Bloom filters.
    key_hashes: Vec<u64>,
    /// The smallest key in the SSTable, used for indexing and range queries.
    smallest: Vec<u8>,
    /// The largest key in the SSTable, used for indexing and range queries.
    biggest: Vec<u8>,
    /// The maximum timestamp found in the entries, used for versioning and
    /// time-travel queries.
    max_ts: u64,
    /// The count of old entries stored in the old data block.
    old_entries: u32,
    /// The count of tombstone entries, representing deleted keys.
    tombs: u32,
    /// The total size of key-value pairs before compression, excluding metadata
    /// and version fields.
    kv_size: u64,
    /// `kv_size` of the old-version entries. Old versions of one key compress
    /// far better than the main region, so a compaction sizes an old block
    /// from this rather than from `kv_size`.
    old_kv_size: u64,
    /// The part of `old_kv_size` that is blob refs' `original_len`, so a
    /// compaction that keeps the refs can size an old block without the blobs.
    old_blob_size: u64,
    /// The total size of values stored in the blob table that are currently in
    /// use.
    total_blob_size: u64,
    /// The threshold of `blob_eligible_inline_size`, or `None` to not record
    /// the property.
    min_blob_size: Option<u32>,
    /// The bytes of inline values at least `min_blob_size` long.
    blob_eligible_inline_size: u64,
    /// Optional encryption key used for encrypting the data blocks.
    encryption_key: Option<EncryptionKey>,
    snap_version: SnapVersion,
    is_lock_cf: bool,
    max_lock_ts: u64,

    /// The maximum allowed **uncompressed** size for either current or
    /// old-version block.
    ///
    /// This limit exists to avoid generating blocks that exceed compression
    /// library input limits (e.g., LZ4) and to prevent producing malformed
    /// blocks on disk.
    block_uncompressed_size_limit: usize,
    /// Leaves `PROP_KEY_OLD_KV_SIZE` out, as a binary older than it did.
    #[cfg(test)]
    skip_old_kv_size: bool,
}

impl<DataBlockBuilder: BlockBuilder> BuilderImpl<DataBlockBuilder> {
    /// Creates an SST builder statically specialized for `DataBlockBuilder`.
    pub(super) fn new_with_block_builder(
        sst_fid: u64,
        block_size: usize,
        compression_tp: u8,
        compression_lvl: i32,
        checksum_type: ChecksumType,
        encryption_key: Option<EncryptionKey>,
    ) -> Self {
        let mut current_writer = BlockWriter::default();
        current_writer.set_compression(compression_tp, compression_lvl);
        let mut old_version_writer = BlockWriter::default();
        old_version_writer.set_compression(compression_tp, compression_lvl);
        Self {
            sst_fid,
            current_writer,
            old_version_writer,
            block_size,
            checksum_type,
            key_hashes: Vec::new(),
            smallest: Vec::new(),
            biggest: Vec::new(),
            max_ts: 0,
            old_entries: 0,
            tombs: 0,
            kv_size: 0,
            old_kv_size: 0,
            old_blob_size: 0,
            total_blob_size: 0,
            min_blob_size: None,
            blob_eligible_inline_size: 0,
            encryption_key,
            snap_version: SnapVersion::default(),
            is_lock_cf: false,
            max_lock_ts: 0,
            block_uncompressed_size_limit: DEFAULT_BLOCK_UNCOMPRESSED_SIZE_LIMIT,
            #[cfg(test)]
            skip_old_kv_size: false,
        }
    }

    pub(super) fn set_snap_version(&mut self, snap_version: SnapVersion) {
        self.snap_version = snap_version;
    }

    pub(super) fn set_is_lock_cf(&mut self) {
        self.is_lock_cf = true;
    }

    pub(super) fn set_min_blob_size(&mut self, min_blob_size: u32) {
        self.min_blob_size = Some(min_blob_size);
    }

    pub(super) fn reset(&mut self, sst_fid: u64) {
        self.sst_fid = sst_fid;
        self.current_writer.reset_all();
        self.old_version_writer.reset_all();
        self.key_hashes.truncate(0);
        self.smallest.truncate(0);
        self.biggest.truncate(0);
        self.max_ts = 0;
        self.max_lock_ts = 0;
        self.tombs = 0;
        self.total_blob_size = 0;
        self.blob_eligible_inline_size = 0;
        self.old_entries = 0;
        self.kv_size = 0;
        self.old_kv_size = 0;
        self.old_blob_size = 0;
    }

    fn add_property(buf: &mut Vec<u8>, key: &[u8], val: &[u8]) {
        buf.put_u16_le(key.len() as u16);
        buf.put_slice(key);
        buf.put_u32_le(val.len() as u32);
        buf.put_slice(val);
    }

    fn check_current_block_uncompressed_size(&self) -> Result<()> {
        let size = self.current_writer.uncompressed_block_size();
        if size > self.block_uncompressed_size_limit {
            return Err(Error::CurrentVersionBlockTooLarge {
                size,
                limit: self.block_uncompressed_size_limit,
            });
        }
        Ok(())
    }

    /// Adds one entry. Keys must be added in increasing order.
    ///
    /// # Errors
    ///
    /// Any error invalidates this builder because block finalization and
    /// old-version size checks can fail after partially updating its state. The
    /// caller must discard the builder instead of retrying, finishing, or
    /// resetting it.
    pub(super) fn add(
        &mut self,
        inner_key: InnerKey<'_>,
        val: &Value,
        blob_ref: Option<BlobRef>,
    ) -> Result<()> {
        self.add_with_admission(
            inner_key,
            val,
            blob_ref,
            |builder, key, value, blob_ref, target, allow_rotate| {
                if allow_rotate && !builder.is_empty() && builder.estimated_size() > target {
                    return Ok(BlockAdmission::Rotate);
                }
                builder.add_entry(key, value, blob_ref);
                Ok(BlockAdmission::Added)
            },
        )
    }

    pub(super) fn add_with_admission<F>(
        &mut self,
        inner_key: InnerKey<'_>,
        val: &Value,
        blob_ref: Option<BlobRef>,
        mut admit: F,
    ) -> Result<()>
    where
        F: FnMut(
            &mut DataBlockBuilder,
            &[u8],
            Value,
            Option<BlobRef>,
            usize,
            bool,
        ) -> Result<BlockAdmission>,
    {
        let key = inner_key.deref();
        let value_blob_ref = blob_ref.or_else(|| val.is_blob_ref().then(|| val.get_blob_ref()));
        match self.current_writer.last_key_order(key) {
            Some(Ordering::Equal) => {
                self.current_writer
                    .set_last_entry_old_ver_if_zero(val.version);
                // The first old version adds an 8-byte link to the current
                // entry after that block's normal post-add limit check.
                self.check_current_block_uncompressed_size()?;
                let starts_new_old_key = self
                    .old_version_writer
                    .last_key_order(key)
                    .is_some_and(|order| order != Ordering::Equal);
                if matches!(
                    admit(
                        &mut self.old_version_writer.block_builder,
                        key,
                        *val,
                        blob_ref,
                        self.block_size,
                        starts_new_old_key,
                    )?,
                    BlockAdmission::Rotate
                ) {
                    self.old_version_writer.finish_block(
                        self.sst_fid,
                        self.checksum_type,
                        self.block_uncompressed_size_limit,
                    )?;
                    if !matches!(
                        admit(
                            &mut self.old_version_writer.block_builder,
                            key,
                            *val,
                            blob_ref,
                            self.block_size,
                            false,
                        )?,
                        BlockAdmission::Added
                    ) {
                        return Err(Error::InvalidFileSize);
                    }
                }
                self.record_old_entry_stats(key, val, value_blob_ref.as_ref())?;
            }
            Some(Ordering::Greater) => {
                return Err(Error::OutOfOrder(
                    self.current_writer.last_key().to_vec(),
                    key.to_vec(),
                ));
            }
            _ => {
                if matches!(
                    admit(
                        &mut self.current_writer.block_builder,
                        key,
                        *val,
                        blob_ref,
                        self.block_size,
                        true,
                    )?,
                    BlockAdmission::Rotate
                ) {
                    self.current_writer.finish_block(
                        self.sst_fid,
                        self.checksum_type,
                        self.block_uncompressed_size_limit,
                    )?;
                    if !matches!(
                        admit(
                            &mut self.current_writer.block_builder,
                            key,
                            *val,
                            blob_ref,
                            self.block_size,
                            false,
                        )?,
                        BlockAdmission::Added
                    ) {
                        return Err(Error::InvalidFileSize);
                    }
                }
                if self.old_version_writer.need_finish_block(self.block_size) {
                    self.old_version_writer.finish_block(
                        self.sst_fid,
                        self.checksum_type,
                        self.block_uncompressed_size_limit,
                    )?;
                }
                self.check_current_block_uncompressed_size()?;
                self.record_current_entry_stats(key, val, value_blob_ref.as_ref());
            }
        }
        self.record_common_entry_stats(val, value_blob_ref.as_ref());
        Ok(())
    }

    // Check the hard limit after admission and before counting this version.
    fn record_old_entry_stats(
        &mut self,
        key: &[u8],
        val: &Value,
        value_blob_ref: Option<&BlobRef>,
    ) -> Result<()> {
        let uncompressed_size = self.old_version_writer.uncompressed_block_size();
        if uncompressed_size > self.block_uncompressed_size_limit {
            return Err(Error::OldVersionBlockTooLarge {
                size: uncompressed_size,
                limit: self.block_uncompressed_size_limit,
            });
        }
        self.old_kv_size += (key.len() + val.user_meta_len()) as u64
            + value_blob_ref.map_or(val.value_len() as u64, |r| r.original_len as u64);
        self.old_blob_size += value_blob_ref.map_or(0, |r| r.original_len as u64);
        self.old_entries += 1;
        Ok(())
    }

    fn record_current_entry_stats(
        &mut self,
        key: &[u8],
        val: &Value,
        value_blob_ref: Option<&BlobRef>,
    ) {
        self.kv_size += (key.len() + val.user_meta_len()) as u64
            + value_blob_ref.map_or(val.value_len() as u64, |r| r.original_len as u64);
        self.key_hashes.push(farmhash::fingerprint64(key));
        if self.smallest.is_empty() {
            self.smallest.extend_from_slice(key);
        }
        self.max_ts = self.max_ts.max(val.version);
        // Only the latest version contributes to entries and tombs. Counting
        // historical deletes would inflate the major compaction ratio (#5409).
        if val.value_len() == 0 {
            self.tombs += 1;
        }
    }

    fn record_common_entry_stats(&mut self, val: &Value, value_blob_ref: Option<&BlobRef>) {
        // Blob and eligible-inline totals include every version.
        if let Some(blob_ref) = value_blob_ref {
            self.total_blob_size += blob_ref.len as u64;
        } else if self
            .min_blob_size
            .is_some_and(|min_blob_size| val.value_len() >= min_blob_size as usize)
        {
            self.blob_eligible_inline_size += val.value_len() as u64;
        }
        if self.is_lock_cf && !val.get_value().is_empty() {
            // Generic engine tests can write arbitrary lock-CF bytes. Ignore
            // malformed locks when collecting the optional max_lock_ts.
            if let Ok(Some(ts)) = decode_lock_max_ts(val.get_value()) {
                self.max_lock_ts = self.max_lock_ts.max(ts.into_inner());
            }
        }
    }

    pub(super) fn estimated_size(&self) -> usize {
        let mut size = self.current_writer.buf.len()
            + self.old_version_writer.buf.len()
            + self.current_writer.block_size()
            + self.old_version_writer.block_size();
        size += size / 32; // reserve extra capacity to avoid reallocate.
        size
    }

    fn encrypt_blocks<ConcreteBlockBuilder>(
        base_off: u32,
        encryption_key: &EncryptionKey,
        block_builder: &BlockWriter<ConcreteBlockBuilder>,
        data_buf: &mut Vec<u8>,
    ) {
        let timer = tikv_util::time::Instant::now_coarse();
        for (i, addr) in block_builder.block_addrs.iter().enumerate() {
            let start = addr.curr_off as usize;
            let end = if i + 1 < block_builder.block_addrs.len() {
                block_builder.block_addrs[i + 1].curr_off as usize
            } else {
                block_builder.buf.len()
            };
            let data = &block_builder.buf[start..end];
            encryption_key.encrypt(data, addr.origin_fid, addr.curr_off + base_off, data_buf);
        }
        if !encryption_key.is_noop() {
            crate::metrics::ENGINE_SST_CRYPT_DURATION_STATIC
                .encrypt_data_blocks
                .observe(timer.saturating_elapsed().as_secs_f64());
        }
    }

    pub(super) fn finish(&mut self, base_off: u32, data_buf: &mut Vec<u8>) -> Result<BuildResult> {
        if !self.current_writer.is_empty() {
            self.biggest
                .extend_from_slice(self.current_writer.last_key());
            self.current_writer.finish_block(
                self.sst_fid,
                self.checksum_type,
                self.block_uncompressed_size_limit,
            )?;
        }
        if !self.old_version_writer.is_empty() {
            self.old_version_writer.finish_block(
                self.sst_fid,
                self.checksum_type,
                self.block_uncompressed_size_limit,
            )?;
        }
        assert!(self.current_writer.block_keys.length() > 0);
        if let Some(encryption_key) = &self.encryption_key {
            Self::encrypt_blocks(base_off, encryption_key, &self.current_writer, data_buf);
        } else {
            data_buf.extend_from_slice(self.current_writer.buf.as_slice());
        }
        let data_section_size = self.current_writer.buf.len() as u32;
        if let Some(encryption_key) = &self.encryption_key {
            Self::encrypt_blocks(
                base_off + data_section_size,
                encryption_key,
                &self.old_version_writer,
                data_buf,
            );
        } else {
            data_buf.extend_from_slice(self.old_version_writer.buf.as_slice());
        }
        let old_data_section_size = self.old_version_writer.buf.len() as u32;

        self.current_writer
            .build_index(base_off, self.checksum_type);
        data_buf.extend_from_slice(self.current_writer.buf.as_slice());
        let index_section_size = self.current_writer.buf.len() as u32;
        self.old_version_writer
            .build_index(base_off + data_section_size, self.checksum_type);
        data_buf.extend_from_slice(self.old_version_writer.buf.as_slice());
        let old_index_section_size = self.old_version_writer.buf.len() as u32;
        let aux_index_section_size = if let Ok(filter) = BinaryFuse8::try_from(&self.key_hashes) {
            let bin = filter.to_vec();
            let origin_len = data_buf.len();
            self.build_aux_index(data_buf, &bin);
            (data_buf.len() - origin_len) as u32
        } else {
            warn!("failed to build binary fuse 8 filter");
            0
        };
        self.build_properties(data_buf);

        let mut footer = Footer::default();
        footer.old_data_offset = data_section_size;
        footer.index_offset = footer.old_data_offset + old_data_section_size;
        footer.old_index_offset = footer.index_offset + index_section_size;
        footer.aux_index_offset = footer.old_index_offset + old_index_section_size;
        footer.properties_offset = footer.aux_index_offset + aux_index_section_size;
        footer.compression_type = self.current_writer.compression_tp;
        footer.checksum_type = self.checksum_type.value();
        footer.table_format_version = TABLE_FORMAT_V1;
        footer.magic = if self.snap_version.is_not_zero() {
            MAGIC_NUMBER_SPLIT_L0
        } else {
            MAGIC_NUMBER
        };
        footer.marshal(data_buf);

        Ok(BuildResult {
            id: self.sst_fid,
            meta_offset: footer.meta_offset(),
            smallest: self.smallest.clone(),
            biggest: self.biggest.clone(),
            #[cfg(test)]
            tiny_meta_offset: footer.tiny_meta_offset(),
        })
    }

    fn build_aux_index(&self, buf: &mut Vec<u8>, fuse8: &[u8]) {
        let origin_len = buf.len();
        buf.put_u32_le(0);
        buf.put_u32_le(AUX_INDEX_BINARY_FUSE8);
        buf.put_u32_le(fuse8.len() as u32);
        buf.extend_from_slice(fuse8);
        let checksum = self.checksum_type.checksum(&buf[(origin_len + 4)..]);
        LittleEndian::write_u32(&mut buf[origin_len..], checksum);
    }

    fn build_properties(&self, buf: &mut Vec<u8>) {
        let origin_len = buf.len();
        buf.put_u32_le(0);
        Self::add_property(buf, PROP_KEY_SMALLEST, self.smallest.as_slice());
        Self::add_property(buf, PROP_KEY_BIGGEST, self.biggest.as_slice());
        Self::add_property(buf, PROP_KEY_MAX_TS, &self.max_ts.to_le_bytes());
        if self.max_lock_ts > 0 {
            Self::add_property(buf, PROP_KEY_MAX_LOCK_TS, &self.max_lock_ts.to_le_bytes());
        }
        let entries = self.key_hashes.len() as u32;
        Self::add_property(buf, PROP_KEY_ENTRIES, &entries.to_le_bytes());
        Self::add_property(buf, PROP_KEY_OLD_ENTRIES, &self.old_entries.to_le_bytes());
        Self::add_property(buf, PROP_KEY_TOMBS, &self.tombs.to_le_bytes());
        Self::add_property(buf, PROP_KEY_KV_SIZE, &self.kv_size.to_le_bytes());
        #[cfg(test)]
        let write_old_kv_size = !self.skip_old_kv_size;
        #[cfg(not(test))]
        let write_old_kv_size = true;
        if write_old_kv_size {
            Self::add_property(buf, PROP_KEY_OLD_KV_SIZE, &self.old_kv_size.to_le_bytes());
            Self::add_property(
                buf,
                PROP_KEY_OLD_BLOB_SIZE,
                &self.old_blob_size.to_le_bytes(),
            );
        }
        Self::add_property(
            buf,
            PROP_KEY_IN_USE_TOTAL_BLOB_SIZE,
            &self.total_blob_size.to_le_bytes(),
        );
        if self.min_blob_size.is_some() {
            Self::add_property(
                buf,
                PROP_KEY_BLOB_ELIGIBLE_INLINE_SIZE,
                &self.blob_eligible_inline_size.to_le_bytes(),
            );
        }
        if let Some(encryption_key) = &self.encryption_key {
            Self::add_property(
                buf,
                PROP_KEY_ENCRYPTION_VER,
                &encryption_key.encryption_header().to_le_bytes(),
            );
        }
        if self.snap_version.is_not_zero() {
            Self::add_property(
                buf,
                PROP_KEY_SNAP_VERSION,
                &self.snap_version.into_inner().to_le_bytes(),
            );
        }
        let block_format = DataBlockBuilder::FORMAT;
        if block_format != BlockFormat::BlockV1 {
            Self::add_property(
                buf,
                PROP_KEY_DATA_BLOCK_FORMAT,
                &block_format.persisted_id().to_le_bytes(),
            );
        }
        let checksum = self.checksum_type.checksum(&buf[(origin_len + 4)..]);
        LittleEndian::write_u32(&mut buf[origin_len..], checksum);
    }

    pub(super) fn is_empty(&self) -> bool {
        self.smallest.is_empty()
    }

    pub(super) fn get_smallest(&self) -> &[u8] {
        self.smallest.as_slice()
    }

    pub(super) fn get_biggest(&self) -> &[u8] {
        self.biggest.as_slice()
    }

    pub(super) fn get_compression_type(&self) -> u8 {
        self.current_writer.compression_tp
    }

    pub(super) fn get_compression_level(&self) -> i32 {
        self.current_writer.compression_lvl
    }

    pub(super) fn get_total_blob_size(&self) -> u64 {
        self.total_blob_size
    }
}

#[cfg(test)]
impl BuilderImpl<SplitColumnsBlockBuilder> {
    pub(super) fn force_columns_only_for_test(&mut self) {
        self.current_writer
            .block_builder
            .force_columns_only_for_test();
        self.old_version_writer
            .block_builder
            .force_columns_only_for_test();
    }

    pub(super) fn force_rows_only_for_test(&mut self) {
        self.current_writer
            .block_builder
            .force_implicit_columns_for_test(&[]);
        self.old_version_writer
            .block_builder
            .force_implicit_columns_for_test(&[]);
    }
}

enum FormatBuilderImpl {
    BlockV1(BuilderImpl<BlockV1Builder>),
    SplitColumns(BuilderImpl<SplitColumnsBlockBuilder>),
}

/// Closed composition boundary for an SST's selected data-block format.
///
/// Callers choose the persisted format once and use the common SST lifecycle;
/// the concrete variants and format-specific admission remain private here.
pub(crate) struct FormatBuilder(FormatBuilderImpl);

impl FormatBuilder {
    /// Creates an SST builder whose data blocks use `format`.
    pub(crate) fn new(
        format: BlockFormat,
        sst_fid: u64,
        block_size: usize,
        compression_tp: u8,
        compression_lvl: i32,
        checksum_type: ChecksumType,
        encryption_key: Option<EncryptionKey>,
    ) -> Self {
        let inner = match format {
            BlockFormat::BlockV1 => {
                FormatBuilderImpl::BlockV1(BuilderImpl::new_with_block_builder(
                    sst_fid,
                    block_size,
                    compression_tp,
                    compression_lvl,
                    checksum_type,
                    encryption_key,
                ))
            }
            BlockFormat::SplitColumnsBlock => {
                FormatBuilderImpl::SplitColumns(BuilderImpl::new_with_block_builder(
                    sst_fid,
                    block_size,
                    compression_tp,
                    compression_lvl,
                    checksum_type,
                    encryption_key,
                ))
            }
        };
        Self(inner)
    }

    /// Adds one entry through the admission policy of the selected format.
    ///
    /// Keys must be added in increasing order. Any returned error invalidates
    /// the builder; callers must discard it instead of retrying or finishing.
    pub(crate) fn add(
        &mut self,
        key: InnerKey<'_>,
        value: &Value,
        blob_ref: Option<BlobRef>,
    ) -> Result<()> {
        match &mut self.0 {
            FormatBuilderImpl::BlockV1(builder) => builder.add(key, value, blob_ref),
            FormatBuilderImpl::SplitColumns(builder) => {
                builder.add_split_columns(key, value, blob_ref)
            }
        }
    }

    pub(crate) fn reset(&mut self, sst_fid: u64) {
        match &mut self.0 {
            FormatBuilderImpl::BlockV1(builder) => builder.reset(sst_fid),
            FormatBuilderImpl::SplitColumns(builder) => builder.reset(sst_fid),
        }
    }

    pub(crate) fn set_snap_version(&mut self, snap_version: SnapVersion) {
        match &mut self.0 {
            FormatBuilderImpl::BlockV1(builder) => builder.set_snap_version(snap_version),
            FormatBuilderImpl::SplitColumns(builder) => builder.set_snap_version(snap_version),
        }
    }

    pub(crate) fn set_is_lock_cf(&mut self) {
        match &mut self.0 {
            FormatBuilderImpl::BlockV1(builder) => builder.set_is_lock_cf(),
            FormatBuilderImpl::SplitColumns(builder) => builder.set_is_lock_cf(),
        }
    }

    /// Records the inline-value bytes eligible for blob separation.
    pub(crate) fn set_min_blob_size(&mut self, min_blob_size: u32) {
        match &mut self.0 {
            FormatBuilderImpl::BlockV1(builder) => builder.set_min_blob_size(min_blob_size),
            FormatBuilderImpl::SplitColumns(builder) => builder.set_min_blob_size(min_blob_size),
        }
    }

    /// Returns a capacity estimate for the finished SST.
    pub(crate) fn estimated_size(&self) -> usize {
        match &self.0 {
            FormatBuilderImpl::BlockV1(builder) => builder.estimated_size(),
            FormatBuilderImpl::SplitColumns(builder) => builder.estimated_size(),
        }
    }

    /// Finishes the SST and appends it to `data_buf` at `base_off`.
    pub(crate) fn finish(&mut self, base_off: u32, data_buf: &mut Vec<u8>) -> Result<BuildResult> {
        match &mut self.0 {
            FormatBuilderImpl::BlockV1(builder) => builder.finish(base_off, data_buf),
            FormatBuilderImpl::SplitColumns(builder) => builder.finish(base_off, data_buf),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        match &self.0 {
            FormatBuilderImpl::BlockV1(builder) => builder.is_empty(),
            FormatBuilderImpl::SplitColumns(builder) => builder.is_empty(),
        }
    }

    pub(crate) fn smallest(&self) -> &[u8] {
        match &self.0 {
            FormatBuilderImpl::BlockV1(builder) => builder.get_smallest(),
            FormatBuilderImpl::SplitColumns(builder) => builder.get_smallest(),
        }
    }

    pub(crate) fn biggest(&self) -> &[u8] {
        match &self.0 {
            FormatBuilderImpl::BlockV1(builder) => builder.get_biggest(),
            FormatBuilderImpl::SplitColumns(builder) => builder.get_biggest(),
        }
    }

    pub(crate) fn total_blob_size(&self) -> u64 {
        match &self.0 {
            FormatBuilderImpl::BlockV1(builder) => builder.get_total_blob_size(),
            FormatBuilderImpl::SplitColumns(builder) => builder.get_total_blob_size(),
        }
    }
}

#[cfg(test)]
impl Builder {
    /// Omits old-version sizing properties to exercise legacy SST reads.
    pub fn skip_old_kv_size(&mut self) {
        self.0.skip_old_kv_size = true;
    }
}

pub const FOOTER_SIZE: usize = mem::size_of::<Footer>();

#[repr(C)]
#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
pub struct Footer {
    pub old_data_offset: u32,
    pub index_offset: u32,
    pub old_index_offset: u32,
    pub aux_index_offset: u32,
    pub properties_offset: u32,
    pub compression_type: u8,
    pub checksum_type: u8,
    pub table_format_version: u16,
    pub magic: u32,
}

impl Footer {
    pub fn data_len(&self) -> usize {
        self.old_data_offset as usize
    }

    pub fn old_data_len(&self) -> usize {
        (self.index_offset - self.old_data_offset) as usize
    }

    pub fn index_len(&self) -> usize {
        (self.old_index_offset - self.index_offset) as usize
    }

    pub fn old_index_len(&self) -> usize {
        (self.aux_index_offset - self.old_index_offset) as usize
    }

    pub fn aux_index_len(&self) -> usize {
        (self.properties_offset - self.aux_index_offset) as usize
    }

    pub fn properties_len(&self, table_size: usize) -> usize {
        table_size - self.properties_offset as usize - FOOTER_SIZE
    }

    /// Validates that every section offset is ordered and inside the SST.
    pub fn validate_offsets(&self, table_size: usize) -> Result<()> {
        let max_offset = table_size
            .checked_sub(FOOTER_SIZE)
            .ok_or(Error::InvalidFileSize)?;
        let offsets = [
            self.old_data_offset,
            self.index_offset,
            self.old_index_offset,
            self.aux_index_offset,
            self.properties_offset,
        ];
        if offsets.windows(2).any(|pair| pair[0] > pair[1])
            || self.properties_offset as usize > max_offset
        {
            return Err(Error::InvalidFileSize);
        }
        Ok(())
    }

    // Index is the first meta section after data sections.
    pub fn meta_offset(&self) -> u32 {
        self.index_offset
    }

    // Tiny meta is the data necessary for opening a SsTable.
    pub fn tiny_meta_offset(&self) -> u32 {
        self.properties_offset
    }

    pub fn unmarshal(&mut self, mut data: &[u8]) {
        self.old_data_offset = data.get_u32_le();
        self.index_offset = data.get_u32_le();
        self.old_index_offset = data.get_u32_le();
        self.aux_index_offset = data.get_u32_le();
        self.properties_offset = data.get_u32_le();
        self.compression_type = data.get_u8();
        self.checksum_type = data.get_u8();
        self.table_format_version = data.get_u16_le();
        self.magic = data.get_u32_le();
    }

    pub fn marshal(&self, buf: &mut Vec<u8>) {
        buf.put_u32_le(self.old_data_offset);
        buf.put_u32_le(self.index_offset);
        buf.put_u32_le(self.old_index_offset);
        buf.put_u32_le(self.aux_index_offset);
        buf.put_u32_le(self.properties_offset);
        buf.put_u8(self.compression_type);
        buf.put_u8(self.checksum_type);
        buf.put_u16_le(self.table_format_version);
        buf.put_u32_le(self.magic);
    }

    /// Note:
    ///
    /// - As L0 tables also use the same value of magic, L1+ SST tables should
    ///   be checked first when detecting SST type.
    ///
    /// - The correctness depends on the `table_format_version` field, which is
    ///   not very reliable as it's overlapped with `num_cfs` field of L0
    ///   footer.
    pub fn is_match(&self) -> bool {
        (self.magic == MAGIC_NUMBER || self.magic == MAGIC_NUMBER_SPLIT_L0)
            && self.table_format_version == TABLE_FORMAT_V1
    }
}

/// Operations required from each concrete SST block builder.
///
/// Implementations own only format-specific entry state and encoding. The
/// format-independent framing, compression, checksum, addressing, and index
/// construction remain in the enclosing writer.
pub(super) trait BlockBuilder: Send + Sized {
    /// Persisted format produced by this concrete builder.
    const FORMAT: BlockFormat;

    /// Creates an empty concrete builder selected by the task entry point.
    fn new() -> Self;

    /// Returns whether the current logical block contains no entries.
    fn is_empty(&self) -> bool;

    /// Returns the first key in the current logical block.
    fn first_key(&self) -> &[u8];

    /// Returns the last key in the current logical block.
    fn last_key(&self) -> &[u8];

    /// Compares the last key with `key`, or returns `None` for an empty block.
    fn last_key_order(&self, key: &[u8]) -> Option<Ordering>;

    /// Appends an entry without failure.
    ///
    /// Every implementation must accept all entries admitted by the SST
    /// builder. Format-specific encoding failures are reported by
    /// [`Self::finish_into`], after which the enclosing builder is discarded.
    fn add_entry(&mut self, key: &[u8], val: Value, blob_ref: Option<BlobRef>);

    /// Links the last current entry to its first old-version entry if unset.
    fn patch_last_old_version(&mut self, version: u64);

    /// Returns the exact uncompressed logical body size, including the format
    /// header and body metadata but excluding the outer checksum, compression,
    /// encryption, and addressing.
    fn uncompressed_size(&self) -> usize;

    /// Returns a cheap, monotonically non-decreasing estimate used only for
    /// soft block-rotation decisions.
    ///
    /// It need not include fixed headers or body metadata and is not a
    /// persisted-size or hard-limit contract.
    fn estimated_size(&self) -> usize;

    /// Selects the final body layout before the enclosing writer checks its
    /// uncompressed size and serializes it. The default keeps the current
    /// layout for formats that do not need a final selection step.
    fn prepare_finish(
        &mut self,
        _compression_tp: u8,
        _compression_lvl: i32,
        _max_uncompressed_size: usize,
    ) -> Result<()> {
        Ok(())
    }

    /// Takes a body already encoded with the writer's configured compression.
    /// A builder may return one after comparing complete candidate bodies.
    fn take_prepared_encoded_body(&mut self) -> Option<Vec<u8>> {
        None
    }

    /// Appends the complete uncompressed logical body without mutating the
    /// accumulated entry state.
    ///
    /// On error, the appended portion of `dst` is unspecified and the
    /// enclosing builder must be discarded.
    fn finish_into(&self, dst: &mut Vec<u8>) -> Result<()>;

    /// Clears the logical block while retaining reusable allocations.
    fn reset(&mut self);
}

pub(super) enum BlockAdmission {
    Added,
    Rotate,
}

/// Writes a sequence of SST data blocks around a format-private builder.
///
/// This type owns compression, checksum, block addressing, and index metadata.
/// Format-specific entry encoding remains behind the private block-builder
/// contract.
struct BlockWriter<ConcreteBlockBuilder> {
    // Final block data after encoding and compression
    buf: Vec<u8>,
    // Concrete format-specific builder selected once for the enclosing task.
    block_builder: ConcreteBlockBuilder,
    // First key of each block for building index
    block_keys: EntrySlice,
    // Block addresses for tracking data locations
    block_addrs: Vec<BlockAddress>,

    // Compression type: NO_COMPRESSION(0), LZ4(1), ZSTD(2)
    compression_tp: u8,
    // Compression level for ZSTD compression
    compression_lvl: i32,
    // Reusable buffer for the uniquely selected uncompressed block body.
    compression_buf: Vec<u8>,
}

impl<ConcreteBlockBuilder: BlockBuilder> Default for BlockWriter<ConcreteBlockBuilder> {
    fn default() -> Self {
        Self {
            buf: Vec::new(),
            block_builder: ConcreteBlockBuilder::new(),
            block_keys: EntrySlice::default(),
            block_addrs: Vec::new(),
            compression_tp: NO_COMPRESSION,
            compression_lvl: 0,
            compression_buf: Vec::new(),
        }
    }
}

pub(super) fn encode_block_body(
    body: &[u8],
    compression_tp: u8,
    compression_lvl: i32,
    output: &mut Vec<u8>,
) -> Result<()> {
    match compression_tp {
        NO_COMPRESSION => output.extend_from_slice(body),
        LZ4_COMPRESSION => {
            output.put_u32_le(u32::try_from(body.len()).map_err(|_| Error::InvalidFileSize)?);
            lz4_compress_append(body, output)?;
        }
        ZSTD_COMPRESSION => zstd_compress_append(body, compression_lvl, output)?,
        _ => panic!("unexpected compression type {}", compression_tp),
    }
    Ok(())
}

impl<ConcreteBlockBuilder: BlockBuilder> BlockWriter<ConcreteBlockBuilder> {
    fn set_compression(&mut self, compression_tp: u8, compression_lvl: i32) {
        self.compression_tp = compression_tp;
        self.compression_lvl = compression_lvl;
    }
    fn last_key_order(&self, key: &[u8]) -> Option<Ordering> {
        self.block_builder.last_key_order(key)
    }

    fn is_empty(&self) -> bool {
        self.block_builder.is_empty()
    }

    fn last_key(&self) -> &[u8] {
        self.block_builder.last_key()
    }

    fn set_last_entry_old_ver_if_zero(&mut self, ver: u64) {
        self.block_builder.patch_last_old_version(ver);
    }

    fn uncompressed_block_size(&self) -> usize {
        self.block_builder.uncompressed_size()
    }

    fn need_finish_block(&self, target_block_size: usize) -> bool {
        self.block_size() > target_block_size
    }

    fn block_size(&self) -> usize {
        self.block_builder.estimated_size()
    }

    /// Finishes the current logical block and appends its common framing.
    ///
    /// On error, this writer is invalid because its buffers and block metadata
    /// may have been partially updated. The caller must discard it.
    fn finish_block(
        &mut self,
        sst_fid: u64,
        checksum_tp: ChecksumType,
        max_uncompressed_size: usize,
    ) -> Result<()> {
        self.block_builder.prepare_finish(
            self.compression_tp,
            self.compression_lvl,
            max_uncompressed_size,
        )?;
        let prepared_size = self.block_builder.uncompressed_size();
        if prepared_size > max_uncompressed_size {
            return Err(Error::Other(format!(
                "prepared block body exceeds uncompressed size limit: size {}, limit {}",
                prepared_size, max_uncompressed_size
            )));
        }
        let block_addr = BlockAddress::new(
            sst_fid,
            u32::try_from(self.buf.len()).map_err(|_| Error::InvalidFileSize)?,
        );
        let block_start = self.buf.len();
        self.buf.put_u32_le(0);
        let encoded_start = self.buf.len();
        if let Some(encoded_body) = self.block_builder.take_prepared_encoded_body() {
            self.buf.extend_from_slice(&encoded_body);
        } else {
            let result = if self.compression_tp == NO_COMPRESSION {
                self.block_builder.finish_into(&mut self.buf)
            } else {
                self.compression_buf.clear();
                self.block_builder.finish_into(&mut self.compression_buf)
            };
            if let Err(error) = result {
                self.buf.truncate(block_start);
                return Err(error);
            }
            let body_len = if self.compression_tp == NO_COMPRESSION {
                self.buf.len() - encoded_start
            } else {
                self.compression_buf.len()
            };
            if body_len != self.block_builder.uncompressed_size() {
                self.buf.truncate(block_start);
                return Err(Error::Other(format!(
                    "block body size changed during finalization: predicted {}, encoded {}",
                    self.block_builder.uncompressed_size(),
                    body_len
                )));
            }
            if self.compression_tp != NO_COMPRESSION {
                if let Err(error) = encode_block_body(
                    &self.compression_buf,
                    self.compression_tp,
                    self.compression_lvl,
                    &mut self.buf,
                ) {
                    self.buf.truncate(block_start);
                    return Err(error);
                }
            }
        }
        let checksum = checksum_tp.checksum(&self.buf[encoded_start..]);
        LittleEndian::write_u32(&mut self.buf[block_start..encoded_start], checksum);
        self.block_keys.append(self.block_builder.first_key());
        self.block_addrs.push(block_addr);
        self.block_builder.reset();
        Ok(())
    }

    fn get_index_common_prefix_len(&self) -> usize {
        let first_key = self.block_keys.get_entry(0);
        let last_key = self.block_keys.get_last();
        key_diff_idx(first_key, last_key)
    }

    fn reset_all(&mut self) {
        self.block_builder.reset();
        self.buf.truncate(0);
        self.block_keys.reset();
        self.block_addrs.truncate(0);
        // The concrete block-builder type survives output-SST rotation while
        // this method clears only per-file state.
    }

    fn build_index(&mut self, base_off: u32, checksum_tp: ChecksumType) {
        self.buf.truncate(0);
        let num_blocks = self.block_addrs.len();
        // checksum place holder.
        self.buf.put_u32_le(0);
        self.buf.put_u32_le(INDEX_FORMAT_V1);
        self.buf.put_u32_le(num_blocks as u32);
        let mut common_prefix_len = 0;
        if num_blocks > 0 {
            common_prefix_len = self.get_index_common_prefix_len();
        }
        let mut key_offset = 0u32;
        for i in 0..num_blocks {
            self.buf.put_u32_le(key_offset);
            let block_key = self.block_keys.get_entry(i);
            key_offset += block_key.len() as u32 - common_prefix_len as u32;
        }
        for i in 0..num_blocks {
            let block_addr = &self.block_addrs[i];
            self.buf.put_u64_le(block_addr.origin_fid);
            self.buf.put_u32_le(block_addr.origin_off + base_off);
            self.buf.put_u32_le(block_addr.curr_off + base_off);
        }
        self.buf.put_u16_le(common_prefix_len as u16);
        if common_prefix_len > 0 {
            let common_prefix = &self.block_keys.get_entry(0)[..common_prefix_len];
            self.buf.extend_from_slice(common_prefix);
        }
        let block_keys_len = self.block_keys.buf.len() - num_blocks * common_prefix_len;
        self.buf.put_u32_le(block_keys_len as u32);
        for i in 0..num_blocks {
            let block_key = self.block_keys.get_entry(i);
            self.buf.extend_from_slice(&block_key[common_prefix_len..]);
        }
        let slice = self.buf.as_mut_slice();
        let checksum = checksum_tp.checksum(&slice[4..]);
        LittleEndian::write_u32(slice, checksum)
    }
}

#[derive(Default, Clone, Copy, Debug)]
pub struct BlockAddress {
    pub origin_fid: u64,
    pub origin_off: u32,
    pub curr_off: u32,
}

impl BlockAddress {
    fn new(sst_fid: u64, offset: u32) -> Self {
        Self {
            origin_fid: sst_fid,
            origin_off: offset,
            curr_off: offset,
        }
    }

    pub(crate) fn from_slice(mut data: &[u8]) -> Self {
        let origin_fid = data.get_u64_le();
        let origin_off = data.get_u32_le();
        let curr_off = data.get_u32_le();
        Self {
            origin_fid,
            origin_off,
            curr_off,
        }
    }
}

pub struct BuildResult {
    pub id: u64,
    pub meta_offset: u32,
    pub smallest: Vec<u8>,
    pub biggest: Vec<u8>,

    #[cfg(test)]
    pub tiny_meta_offset: u32,
}

pub(crate) fn key_diff_idx(k1: &[u8], k2: &[u8]) -> usize {
    let mut i: usize = 0;
    while i < k1.len() && i < k2.len() {
        if k1[i] != k2[i] {
            break;
        }
        i += 1;
    }
    i
}

#[cfg(test)]
#[path = "tests/builder_compatibility.rs"]
mod builder_compatibility_tests;

#[cfg(test)]
#[path = "tests/builder_block_size.rs"]
mod block_size_tests;

#[cfg(test)]
mod tests {
    use cloud_encryption::EncryptionState;
    use txn_types::{Lock, LockType, SharedLocks, TimeStamp};

    use super::*;
    use crate::table::{
        BIT_BLOB_REF,
        sstable::{BlockCache, BlockCacheType, BlockV1Builder, SsTable},
    };

    #[test]
    fn test_property_key() {
        assert_eq!("max_ts".as_bytes(), b"max_ts");
    }

    // Helper function to create value for testing since Value::new_put doesn't
    // exist
    fn create_test_value(version: u64, v: &[u8]) -> Value {
        Value::new_with_version(v, version)
    }

    // Helper to create BlobRef with all required fields
    fn create_blob_ref(fid: u64, offset: u32) -> BlobRef {
        BlobRef {
            fid,
            offset,
            len: 100,          // Add required length field
            original_len: 100, // Add required original_len field
        }
    }

    #[test]
    fn test_entry_slice_append() {
        let mut slice = EntrySlice::default();
        slice.append(b"key1");
        slice.append(b"key2");

        assert_eq!(slice.length(), 2);
        assert_eq!(slice.get_entry(0), b"key1");
        assert_eq!(slice.get_entry(1), b"key2");
        assert_eq!(slice.get_last(), b"key2");
    }

    #[test]
    fn test_entry_slice_try_append_preserves_offsets() {
        let mut slice = EntrySlice::default();
        slice.append(b"key1");
        slice.try_append(b"").unwrap();
        slice.try_append(b"key2").unwrap();

        assert_eq!(slice.end_offs, [4, 4, 8]);
        assert_eq!(slice.get_entry(0), b"key1");
        assert_eq!(slice.get_entry(1), b"");
        assert_eq!(slice.get_last(), b"key2");

        slice.reset();
        slice.try_append(b"key3").unwrap();
        assert_eq!(slice.end_offs, [4]);
        assert_eq!(slice.get_last(), b"key3");
    }

    #[test]
    fn test_entry_slice_append_value() {
        let mut slice = EntrySlice::default();
        let mut value = create_test_value(123, b"test_value");

        slice.append_value(value, None);
        assert_eq!(slice.length(), 1);

        value.meta |= BIT_BLOB_REF;
        let blob_ref = create_blob_ref(100, 200);
        slice.append_value(value, Some(blob_ref));
        assert_eq!(slice.length(), 2);
    }

    #[test]
    fn test_entry_slice_get_entry() {
        let mut slice = EntrySlice::default();
        slice.append(b"key1");
        slice.append(b"key2");

        assert_eq!(slice.get_entry(0), b"key1");
        assert_eq!(slice.get_entry(1), b"key2");
    }

    #[test]
    fn test_entry_slice_size() {
        let mut slice = EntrySlice::default();
        slice.append(b"key1");
        slice.append(b"key2");

        // Size is the sum of buf size and end_offs size (4 bytes per entry)
        let expected_size = b"key1".len() + b"key2".len() + 8;
        assert_eq!(slice.buf.len() + slice.end_offs.len() * 4, expected_size);
    }

    #[test]
    fn test_entry_slice_reset() {
        let mut slice = EntrySlice::default();
        slice.append(b"key1");
        slice.append(b"key2");

        slice.reset();
        assert_eq!(slice.length(), 0);
        assert!(slice.buf.is_empty());
        assert!(slice.end_offs.is_empty());
    }

    #[test]
    fn test_block_address_new() {
        let addr = BlockAddress::new(42, 1000);

        assert_eq!(addr.origin_fid, 42);
        assert_eq!(addr.origin_off, 1000);
        assert_eq!(addr.curr_off, 1000);
    }

    #[test]
    fn test_block_address_from_slice() {
        let mut data = vec![];
        data.put_u64_le(42); // origin_fid
        data.put_u32_le(1000); // origin_off
        data.put_u32_le(2000); // curr_off

        let addr = BlockAddress::from_slice(&data);

        assert_eq!(addr.origin_fid, 42);
        assert_eq!(addr.origin_off, 1000);
        assert_eq!(addr.curr_off, 2000);
    }

    // Helper function to create a test BlockWriter
    fn create_block_v1_test_writer() -> BlockWriter<BlockV1Builder> {
        let mut builder = BlockWriter::default();
        builder.compression_tp = LZ4_COMPRESSION;
        builder.compression_lvl = 3;
        builder
    }

    #[test]
    fn test_block_builder_reset() {
        let mut builder = create_block_v1_test_writer();
        let raw_key = format!("key{}", 0).into_bytes();
        let key = InnerKey::from_inner_buf(&raw_key);
        let value = create_test_value(100, b"test_value");

        builder.block_builder.add_entry(key.deref(), value, None);

        builder.reset_all();

        assert!(builder.is_empty());
        assert!(builder.buf.is_empty());
        assert_eq!(builder.block_keys.length(), 0);
        assert!(builder.block_addrs.is_empty());
    }

    #[test]
    fn test_block_builder_size() {
        let mut builder = create_block_v1_test_writer();

        // Add some entries
        for i in 0..5 {
            let raw_key = format!("key{}", i).into_bytes();
            let key = InnerKey::from_inner_buf(&raw_key);
            let value = create_test_value(100, format!("value{}", i).as_bytes());
            builder.block_builder.add_entry(key.deref(), value, None);
        }

        let size = builder.block_size();
        assert!(size > 0);
    }

    #[test]
    fn test_block_builder_finish_block() {
        let mut builder = create_block_v1_test_writer();

        // Add some entries
        for i in 0..5 {
            let raw_key = format!("key{}", i).into_bytes();
            let key = InnerKey::from_inner_buf(&raw_key);
            let value = create_test_value(100, format!("value{}", i).as_bytes());
            builder.block_builder.add_entry(key.deref(), value, None);
        }

        let sst_fid = 123;
        let checksum_type = ChecksumType::Crc32c;

        builder
            .finish_block(
                sst_fid,
                checksum_type,
                DEFAULT_BLOCK_UNCOMPRESSED_SIZE_LIMIT,
            )
            .unwrap();

        // Check if the block has been reset
        assert!(builder.is_empty());

        // Check if block keys and addresses have been updated
        assert_eq!(builder.block_keys.length(), 1);
        assert_eq!(builder.block_addrs.len(), 1);
        assert_eq!(builder.block_addrs[0].origin_fid, sst_fid);
    }

    #[test]
    fn test_block_builder_build_index() {
        let mut builder = create_block_v1_test_writer();

        // Add some blocks
        for i in 0..3 {
            // Add some entries to each block
            for j in 0..3 {
                let raw_key = format!("block{}_key{}", i, j).into_bytes();
                let key = InnerKey::from_inner_buf(&raw_key);
                let value = create_test_value(100, format!("value{}_{}", i, j).as_bytes());
                builder.block_builder.add_entry(key.deref(), value, None);
            }

            // Finish the block
            builder
                .finish_block(
                    123,
                    ChecksumType::Crc32c,
                    DEFAULT_BLOCK_UNCOMPRESSED_SIZE_LIMIT,
                )
                .unwrap();
        }

        // Clear the buffer before building the index
        builder.buf.clear();

        // Build the index
        let base_off = 1000;
        builder.build_index(base_off, ChecksumType::Crc32c);

        // Check if the buffer contains the index
        assert!(!builder.buf.is_empty());
    }

    #[test]
    fn test_block_builder_get_index_common_prefix_len() {
        let mut builder = create_block_v1_test_writer();

        // Add block keys with common prefix
        builder.block_keys.append(b"prefix_block1");
        builder.block_keys.append(b"prefix_block2");

        let common_prefix_len = builder.get_index_common_prefix_len();
        assert_eq!(common_prefix_len, 12); // "prefix_block" is 12 chars
    }

    #[test]
    fn test_block_builder_compress_lz4() {
        let input = [0; 1000];
        let mut output = Vec::new();
        encode_block_body(&input, LZ4_COMPRESSION, 3, &mut output).unwrap();

        assert!(!output.is_empty());
        assert!(output.len() < input.len());
    }

    #[test]
    fn test_block_builder_compress_zstd() {
        let input = [0; 1000];
        let mut output = Vec::new();
        encode_block_body(&input, ZSTD_COMPRESSION, 3, &mut output).unwrap();

        assert!(!output.is_empty());
        assert!(output.len() < input.len());
    }

    #[test]
    fn test_table_builder_options_default() {
        let opts = TableBuilderOptions::default();

        assert_eq!(opts.block_size, 64 * 1024);
        assert_eq!(opts.max_table_size, 16 * 1024 * 1024);
        assert_eq!(opts.compression_tps[0], LZ4_COMPRESSION);
        assert_eq!(opts.compression_tps[1], ZSTD_COMPRESSION);
        assert_eq!(opts.compression_tps[2], ZSTD_COMPRESSION);
        assert_eq!(opts.compression_lvl, 3);
        assert_eq!(opts.flush_split_l0, false);
    }

    // Helper for tests that assert the existing Block V1 encoding.
    fn create_block_v1_test_builder() -> BuilderImpl<BlockV1Builder> {
        BuilderImpl::<BlockV1Builder>::new_with_block_builder(
            123,                  // sst_fid
            4096,                 // block_size
            LZ4_COMPRESSION,      // compression_tp
            3,                    // compression_lvl
            ChecksumType::Crc32c, // checksum_type
            None,                 // encryption_key
        )
    }

    // Helper function to create a test encryption key
    fn create_test_encryption_key() -> Option<EncryptionKey> {
        // Since the actual structure is different than what we tried to test,
        // let's just return None for now
        None
    }

    #[test]
    fn test_builder_new() {
        let builder = create_block_v1_test_builder();

        assert_eq!(builder.sst_fid, 123);
        assert_eq!(builder.block_size, 4096);
        assert_eq!(builder.checksum_type, ChecksumType::Crc32c);
        assert!(builder.smallest.is_empty());
        assert!(builder.biggest.is_empty());
        assert_eq!(builder.max_ts, 0);
        assert_eq!(builder.old_entries, 0);
        assert_eq!(builder.tombs, 0);
        assert_eq!(builder.kv_size, 0);
    }

    #[test]
    fn test_builder_reset() {
        let mut builder = create_block_v1_test_builder();

        // Add some data
        builder.smallest = b"small".to_vec();
        builder.biggest = b"big".to_vec();
        builder.max_ts = 100;
        builder.old_entries = 5;
        builder.tombs = 3;
        builder.kv_size = 1000;

        // Reset the builder
        builder.reset(456);

        assert_eq!(builder.sst_fid, 456);
        assert!(builder.smallest.is_empty());
        assert!(builder.biggest.is_empty());
        assert_eq!(builder.max_ts, 0);
        assert_eq!(builder.old_entries, 0);
        assert_eq!(builder.tombs, 0);
        assert_eq!(builder.kv_size, 0);
    }

    #[test]
    fn test_builder_tombs_count_main_region_only() {
        // A tombstone in the latest (main-region) version of a key is counted,
        // but a tombstone that is only an old version of a key is not. This
        // keeps `tombs` consistent with `entries` (which only covers the main
        // region). See issue #5409.

        // Case 1: latest version is a tombstone -> counted.
        let mut builder = create_block_v1_test_builder();
        let raw_key = b"key1".to_vec();
        let key = InnerKey::from_inner_buf(&raw_key);
        // Higher version is added first (descending order within a key).
        let tomb = Value::new_tombstone(100);
        builder.add(key, &tomb, None).unwrap();
        assert_eq!(builder.tombs, 1);
        assert_eq!(builder.old_entries, 0);

        // Case 2: latest version has a value, old version is a tombstone ->
        // only the old version is a tombstone, so it must NOT be counted.
        let mut builder = create_block_v1_test_builder();
        let raw_key = b"key1".to_vec();
        let key = InnerKey::from_inner_buf(&raw_key);
        let latest = create_test_value(100, b"value");
        builder.add(key, &latest, None).unwrap();
        let old_tomb = Value::new_tombstone(50);
        builder.add(key, &old_tomb, None).unwrap();
        assert_eq!(builder.old_entries, 1);
        assert_eq!(builder.tombs, 0);

        let mut buf = Vec::with_capacity(builder.estimated_size());
        builder.finish(0, &mut buf).unwrap();
        let table = SsTable::new(
            std::sync::Arc::new(crate::table::file::InMemFile::new(123, buf.into())),
            BlockCache::new(BlockCacheType::None, 0, 4096),
            EncryptionState::Disabled,
        )
        .unwrap();
        assert_eq!(table.entries, 1);
        assert_eq!(table.old_entries, 1);
        assert_eq!(table.tombs, 0);
    }

    #[test]
    fn test_split_and_block_v1_properties_match_across_rotations() {
        // Force rotations of both current and historical blocks.
        fn builder<B: BlockBuilder>() -> BuilderImpl<B> {
            let mut builder = BuilderImpl::new_with_block_builder(
                123,
                1,
                NO_COMPRESSION,
                0,
                ChecksumType::Crc32c,
                None,
            );
            builder.set_min_blob_size(4);
            builder
        }
        let mut v1 = builder::<BlockV1Builder>();
        let mut split = builder::<SplitColumnsBlockBuilder>();

        // Separate a new blob and pass through a reference from an older SST.
        let latest = Value::new_with_meta_version(BIT_BLOB_REF, 20, 0, b"blob");
        let mut old_blob = [0; mem::size_of::<BlobRef>()];
        BlobRef::new(3, 0, 9, 48).serialize(&mut old_blob);
        let old = Value::new_with_meta_version(BIT_BLOB_REF, 10, 0, &old_blob);
        let inline = Value::new_with_meta_version(0, 25, 1, b"mvalue");
        for (key, value, blob) in [
            (b"a", latest, Some(BlobRef::new(7, 0, 8, 32))),
            (b"a", Value::new_tombstone(15), None),
            (b"a", Value::new_with_version(b"abcd", 10), None),
            (b"b", Value::new_tombstone(30), None),
            (b"b", old, None),
            (b"c", inline, None),
        ] {
            let key = InnerKey::from_inner_buf(key);
            v1.add(key, &value, blob).unwrap();
            split.add_split_columns(key, &value, blob).unwrap();
        }

        // Split has its own format property and checksum. Check the common
        // properties through the reader for each format.
        let mut v1_buf = Vec::new();
        let mut split_buf = Vec::new();
        v1.finish(0, &mut v1_buf).unwrap();
        split.finish(0, &mut split_buf).unwrap();
        assert_eq!(v1.key_hashes, split.key_hashes);
        assert_eq!((v1.old_kv_size, v1.old_blob_size), (55, 48));
        assert_eq!((split.old_kv_size, split.old_blob_size), (55, 48));
        for (format, buf) in [
            (BlockFormat::BlockV1, v1_buf),
            (BlockFormat::SplitColumnsBlock, split_buf),
        ] {
            let table = SsTable::new(
                std::sync::Arc::new(crate::table::file::InMemFile::new(123, buf.into())),
                BlockCache::None,
                EncryptionState::Disabled,
            )
            .unwrap();
            assert_eq!(table.data_block_format(), format);
            assert_eq!(table.max_ts, 30);
            assert_eq!((table.entries, table.old_entries, table.tombs), (3, 3, 1));
            assert_eq!((table.kv_size, table.total_blob_size()), (41, 17));
            assert_eq!(table.blob_eligible_inline_size, Some(9));
        }
    }

    fn create_split_test_builder() -> BuilderImpl<SplitColumnsBlockBuilder> {
        BuilderImpl::new_with_block_builder(
            123,
            4096,
            NO_COMPRESSION,
            0,
            ChecksumType::Crc32c,
            None,
        )
    }

    #[test]
    fn test_split_old_block_limit_excludes_rejected_version_from_stats() {
        let key = InnerKey::from_inner_buf(b"k");
        let mut builder = create_split_test_builder();
        for version in [3, 2] {
            let value = Value::new_with_version(b"v", version);
            builder.add_split_columns(key, &value, None).unwrap();
        }
        // The current entry already includes its history link. Only the
        // historical block grows when we try to append another version.
        builder.block_uncompressed_size_limit = builder.current_writer.uncompressed_block_size();
        let rejected = Value::new_with_meta_version(BIT_BLOB_REF, 1, 0, b"blob");
        let blob = BlobRef::new(7, 0, 8, 32);
        assert!(matches!(
            builder.add_split_columns(key, &rejected, Some(blob)),
            Err(Error::OldVersionBlockTooLarge { .. })
        ));
        assert_eq!((builder.old_entries, builder.old_kv_size), (1, 2));
        assert_eq!((builder.old_blob_size, builder.total_blob_size), (0, 0));
    }

    #[test]
    fn test_builder_is_empty() {
        let builder = BuilderImpl::<BlockV1Builder>::new_with_block_builder(
            123,                  // sst_fid
            4096,                 // block_size
            LZ4_COMPRESSION,      // compression_tp
            3,                    // compression_lvl
            ChecksumType::Crc32c, // checksum_type
            None,                 // encryption_key
        );

        assert!(builder.is_empty()); // Should be true for a new builder

        let raw_key = b"test_key".to_vec();
        let key = InnerKey::from_inner_buf(&raw_key);
        let value = create_test_value(100, b"test_value");

        let mut builder_with_data = builder;
        builder_with_data.add(key, &value, None).unwrap();

        assert!(!builder_with_data.is_empty()); // Should be false after adding an entry
    }

    #[test]
    fn test_builder_smallest_and_biggest() {
        let mut builder = BuilderImpl::<BlockV1Builder>::new_with_block_builder(
            123,                  // sst_fid
            4096,                 // block_size
            LZ4_COMPRESSION,      // compression_tp
            3,                    // compression_lvl
            ChecksumType::Crc32c, // checksum_type
            None,                 // encryption_key
        );

        // Insert multiple keys
        builder
            .add(
                InnerKey::from_inner_buf(b"key1"),
                &create_test_value(100, b"value1"),
                None,
            )
            .unwrap();
        builder
            .add(
                InnerKey::from_inner_buf(b"key2"),
                &create_test_value(100, b"value2"),
                None,
            )
            .unwrap();
        builder
            .add(
                InnerKey::from_inner_buf(b"key3"),
                &create_test_value(100, b"value3"),
                None,
            )
            .unwrap();
        let mut buf = Vec::new();
        let result = builder.finish(0, &mut buf).unwrap();

        assert_eq!(result.smallest, b"key1");
        assert_eq!(result.biggest, b"key3");
    }

    fn assert_max_lock_ts(lock: &[u8], expected: u64) {
        let key = InnerKey::from_inner_buf(b"key");
        let value = Value::new_with_version(lock, 1);
        let mut v1 = create_block_v1_test_builder();
        let mut split = create_split_test_builder();
        v1.set_is_lock_cf();
        split.set_is_lock_cf();
        v1.add(key, &value, None).unwrap();
        split.add_split_columns(key, &value, None).unwrap();
        assert_eq!(v1.max_lock_ts, expected);
        assert_eq!(split.max_lock_ts, expected);
    }

    #[test]
    fn test_lock_cf_max_lock_ts_ignores_invalid_lock_bytes() {
        assert_max_lock_ts(b"not-a-lock", 0);
    }

    #[test]
    fn test_lock_cf_max_lock_ts_counts_shared_lock_holders() {
        let mut shared_locks = SharedLocks::new();
        for ts in [20_u64, 40, 30] {
            shared_locks
                .insert_lock(Lock::new(
                    LockType::Lock,
                    format!("pk-{ts}").into_bytes(),
                    ts.into(),
                    100,
                    None,
                    TimeStamp::zero(),
                    0,
                    TimeStamp::zero(),
                ))
                .unwrap();
        }

        assert_max_lock_ts(&shared_locks.to_bytes(), 40);
    }

    #[test]
    fn test_builder_estimated_size() {
        let mut builder = create_block_v1_test_builder();

        // Add some data to increase the estimated size
        for i in 0..10 {
            let raw_key = format!("key{}", i).into_bytes();
            let key = InnerKey::from_inner_buf(&raw_key);
            let value = create_test_value(100, format!("value{}", i).as_bytes());
            builder.add(key, &value, None).unwrap();
        }

        let size = builder.estimated_size();
        assert!(size > 0);
    }

    #[test]
    fn test_builder_finish() {
        let mut builder = create_block_v1_test_builder();

        // Add some data
        for i in 0..10 {
            let raw_key = format!("key{}", i).into_bytes();
            let key = InnerKey::from_inner_buf(&raw_key);
            let value = create_test_value(100, format!("value{}", i).as_bytes());
            builder.add(key, &value, None).unwrap();
        }

        let mut buf = Vec::new();
        let result = builder.finish(0, &mut buf).unwrap();

        assert_eq!(result.id, 123);
        assert!(!buf.is_empty());
    }

    #[test]
    fn test_builder_add_with_keyspace_id() {
        let mut builder = BuilderImpl::<BlockV1Builder>::new_with_block_builder(
            123,                  // sst_fid
            4096,                 // block_size
            LZ4_COMPRESSION,      // compression_tp
            3,                    // compression_lvl
            ChecksumType::Crc32c, // checksum_type
            None,                 // encryption_key
        );

        let raw_key = b"test_key".to_vec();
        let key = InnerKey::from_inner_buf(&raw_key);
        let value = create_test_value(100, b"test_value");

        builder.add(key, &value, None).unwrap();

        // Should have successfully added entry with keyspace ID prepended
        assert!(!builder.current_writer.is_empty());
    }

    #[test]
    fn test_builder_add_out_of_order() {
        let mut builder = create_block_v1_test_builder();

        let raw_key = b"test_key_1".to_vec();
        let key = InnerKey::from_inner_buf(&raw_key);
        let value = create_test_value(100, b"test_value");

        builder.add(key, &value, None).unwrap();

        let out_of_order_key = b"test_key_0".to_vec();
        let out_of_order_key = InnerKey::from_inner_buf(&out_of_order_key);
        assert!(builder.add(out_of_order_key, &value, None).is_err());
    }

    #[test]
    fn test_builder_add_with_blob_ref() {
        let mut builder = create_block_v1_test_builder();

        let raw_key = b"test_key".to_vec();
        let key = InnerKey::from_inner_buf(&raw_key);
        let mut value = create_test_value(100, b"test_value");
        value.meta |= BIT_BLOB_REF;

        let blob_ref = create_blob_ref(42, 100);

        builder.add(key, &value, Some(blob_ref)).unwrap();

        // Should have successfully added entry with blob reference
        assert!(!builder.current_writer.is_empty());
    }

    // Test for Builder's add method with encrypted data
    #[test]
    fn test_builder_with_encryption() {
        // This test depends on whether we can create a mock encryption key
        // For now, just verify the code path works without actual encryption
        let encryption_key = create_test_encryption_key();

        let mut builder = BuilderImpl::<BlockV1Builder>::new_with_block_builder(
            123,                  // sst_fid
            4096,                 // block_size
            LZ4_COMPRESSION,      // compression_tp
            3,                    // compression_lvl
            ChecksumType::Crc32c, // checksum_type
            encryption_key,       // encryption_key (None for now)
        );

        let raw_key = b"test_key".to_vec();
        let key = InnerKey::from_inner_buf(&raw_key);
        let value = create_test_value(100, b"test_value");

        builder.add(key, &value, None).unwrap();

        // Should have successfully added entry
        assert!(!builder.current_writer.is_empty());
    }

    #[test]
    fn test_footer_data_len() {
        let mut footer = Footer::default();
        footer.old_data_offset = 1000;

        assert_eq!(footer.data_len(), 1000);
    }

    #[test]
    fn test_footer_old_data_len() {
        let mut footer = Footer::default();
        footer.old_data_offset = 1000;
        footer.index_offset = 1500;

        assert_eq!(footer.old_data_len(), 500); // 1500 - 1000 = 500
    }

    #[test]
    fn test_footer_index_len() {
        let mut footer = Footer::default();
        footer.index_offset = 1500;
        footer.old_index_offset = 2000;

        assert_eq!(footer.index_len(), 500); // 2000 - 1500 = 500
    }

    #[test]
    fn test_footer_old_index_len() {
        let mut footer = Footer::default();
        footer.old_index_offset = 2000;
        footer.aux_index_offset = 2500;

        assert_eq!(footer.old_index_len(), 500); // 2500 - 2000 = 500
    }

    #[test]
    fn test_footer_aux_index_len() {
        let mut footer = Footer::default();
        footer.aux_index_offset = 2500;
        footer.properties_offset = 3000;

        assert_eq!(footer.aux_index_len(), 500); // 3000 - 2500 = 500
    }

    #[test]
    fn test_footer_properties_len() {
        let mut footer = Footer::default();
        footer.properties_offset = 3000;

        // Assuming the total size of the table is 4000 for this test
        let table_size = 4000;

        // Correctly calculate the properties length considering FOOTER_SIZE
        assert_eq!(
            footer.properties_len(table_size),
            table_size - footer.properties_offset as usize - FOOTER_SIZE
        );
    }

    #[test]
    fn test_footer_marshal() {
        let mut footer = Footer::default();
        footer.old_data_offset = 100;
        footer.index_offset = 200;
        footer.old_index_offset = 300;
        footer.aux_index_offset = 400;
        footer.properties_offset = 500;
        footer.compression_type = LZ4_COMPRESSION;
        footer.checksum_type = ChecksumType::Crc32c.value();
        footer.table_format_version = TABLE_FORMAT_V1;
        footer.magic = MAGIC_NUMBER;

        let mut buf = Vec::new();
        footer.marshal(&mut buf);

        // Verify buffer size is correct
        assert_eq!(buf.len(), FOOTER_SIZE);

        // Verify magic number is at the end (last 4 bytes)
        let magic_bytes = &buf[buf.len() - 4..];
        let magic = LittleEndian::read_u32(magic_bytes);
        assert_eq!(magic, MAGIC_NUMBER);
    }

    #[test]
    fn test_footer_unmarshal() {
        let mut original_footer = Footer::default();
        original_footer.old_data_offset = 100;
        original_footer.index_offset = 200;
        original_footer.old_index_offset = 300;
        original_footer.aux_index_offset = 400;
        original_footer.properties_offset = 500;
        original_footer.compression_type = LZ4_COMPRESSION;
        original_footer.checksum_type = ChecksumType::Crc32c.value();
        original_footer.table_format_version = TABLE_FORMAT_V1;
        original_footer.magic = MAGIC_NUMBER;

        let mut buf = Vec::new();
        original_footer.marshal(&mut buf);

        // Now unmarshal back into a new footer
        let mut new_footer = Footer::default();
        new_footer.unmarshal(&buf);

        // Verify all fields match
        assert_eq!(new_footer.old_data_offset, original_footer.old_data_offset);
        assert_eq!(new_footer.index_offset, original_footer.index_offset);
        assert_eq!(
            new_footer.old_index_offset,
            original_footer.old_index_offset
        );
        assert_eq!(
            new_footer.aux_index_offset,
            original_footer.aux_index_offset
        );
        assert_eq!(
            new_footer.properties_offset,
            original_footer.properties_offset
        );
        assert_eq!(
            new_footer.compression_type,
            original_footer.compression_type
        );
        assert_eq!(new_footer.checksum_type, original_footer.checksum_type);
        assert_eq!(
            new_footer.table_format_version,
            original_footer.table_format_version
        );
        assert_eq!(new_footer.magic, original_footer.magic);
    }

    #[test]
    fn test_footer_is_match_valid() {
        let mut footer = Footer::default();
        footer.magic = MAGIC_NUMBER; // Valid magic number
        footer.table_format_version = TABLE_FORMAT_V1; // Valid format version

        assert!(footer.is_match());
    }

    #[test]
    fn test_footer_is_match_invalid_magic() {
        let mut footer = Footer::default();
        footer.magic = 123456; // Invalid magic number
        footer.table_format_version = TABLE_FORMAT_V1; // Valid format version

        assert!(!footer.is_match());
    }

    #[test]
    fn test_footer_is_match_invalid_format_version() {
        let mut footer = Footer::default();
        footer.magic = MAGIC_NUMBER; // Valid magic number
        footer.table_format_version = 999; // Invalid format version

        assert!(!footer.is_match());
    }

    #[test]
    fn test_footer_is_match_invalid_both() {
        let mut footer = Footer::default();
        footer.magic = 123456; // Invalid magic number
        footer.table_format_version = 999; // Invalid format version

        assert!(!footer.is_match());
    }

    #[test]
    fn test_key_diff_idx() {
        assert_eq!(key_diff_idx(b"abcdef", b"abcxyz"), 3);
        assert_eq!(key_diff_idx(b"abc", b"abc"), 3);
        assert_eq!(key_diff_idx(b"abc", b"abcdef"), 3);
        assert_eq!(key_diff_idx(b"abcdef", b"abc"), 3);
        assert_eq!(key_diff_idx(b"", b"abc"), 0);
        assert_eq!(key_diff_idx(b"abc", b""), 0);
        assert_eq!(key_diff_idx(b"", b""), 0);
        assert_eq!(key_diff_idx(b"xyz", b"abc"), 0);
    }

    #[test]
    fn test_key_diff_idx_with_edge_cases() {
        // Test with non-ASCII characters
        assert_eq!(key_diff_idx("你好".as_bytes(), "你们好".as_bytes()), 3);

        // Test with very long strings
        let long_str1 = "a".repeat(1000);
        let long_str2 = format!("{}b", "a".repeat(999));
        assert_eq!(
            key_diff_idx(long_str1.as_bytes(), long_str2.as_bytes()),
            999
        );

        // Test with binary data
        assert_eq!(key_diff_idx(&[0, 1, 2, 3], &[0, 1, 2, 4]), 3);
    }
}
