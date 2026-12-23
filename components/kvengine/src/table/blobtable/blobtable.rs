// Copyright 2023 PingCAP, Inc.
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

use std::{cmp, collections::HashMap, convert::TryFrom, sync::Arc};

use byteorder::{ByteOrder, LittleEndian};
use bytes::{Buf, Bytes};
use cloud_encryption::EncryptionKey;
use kvenginepb::BlobCreate;
use schema::schema::StorageClass;

use super::{BlobRef, BlobTables, builder::*};
use crate::{
    error::IoContext,
    ia::{ia_auto_file::IaAutoFile, types::FileSegmentIdent},
    table::{
        BoundedDataSet, ChecksumType, DataBound, Error, InnerKey, LZ4_COMPRESSION, NO_COMPRESSION,
        Result, ZSTD_COMPRESSION,
        file::File,
        sstable::{Index, PROP_KEY_ENCRYPTION_VER, PROP_KEY_MAX_TS, parse_prop_data},
    },
};

fn verify_blob_checksum(checksum_type: u8, meta_slice: &[u8], data_slice: &[u8]) -> Result<()> {
    if checksum_type == ChecksumType::None as u8 {
        return Ok(());
    }

    let checksum = LittleEndian::read_u32(meta_slice);
    let got_checksum = ChecksumType::try_from(checksum_type)?.checksum(data_slice);
    if checksum != got_checksum {
        Err(Error::InvalidChecksum("blob checksum mismatch".to_owned()))
    } else {
        Ok(())
    }
}

/// Returns the length of the record (meta + stored value) that `blob_ref`
/// points to.
fn blob_entry_len(blob_ref: &BlobRef) -> usize {
    BLOB_ENTRY_META_SIZE + blob_ref.len as usize
}

/// The properties section of a blob table.
#[derive(Default)]
struct BlobProperties {
    smallest_key: Bytes,
    biggest_key: Bytes,
    encryption_ver: u32,
    /// Zero for tables built before the property existed.
    max_ts: u64,
}

impl BlobProperties {
    fn parse(mut prop_slice: &[u8]) -> Result<Self> {
        let mut props = Self::default();
        while !prop_slice.is_empty() {
            let (key, val, remain) = parse_prop_data(prop_slice)?;
            prop_slice = remain;
            if key == PROP_KEY_SMALLEST {
                props.smallest_key = Bytes::copy_from_slice(val);
            } else if key == PROP_KEY_BIGGEST {
                props.biggest_key = Bytes::copy_from_slice(val);
            } else if key == PROP_KEY_ENCRYPTION_VER {
                if val.len() != 4 {
                    return Err(Error::InvalidFileSize);
                }
                props.encryption_ver = LittleEndian::read_u32(val);
            } else if key == PROP_KEY_MAX_TS {
                if val.len() != 8 {
                    return Err(Error::InvalidFileSize);
                }
                props.max_ts = LittleEndian::read_u64(val);
            }
        }
        Ok(props)
    }
}

#[derive(Clone)]
pub struct BlobTable {
    file: Arc<dyn File>,
    index: Index,
    footer: BlobFooter,
    smallest_key: Bytes,
    biggest_key: Bytes,
    pub(crate) encryption_ver: u32,
    max_ts: u64,
}

impl BlobTable {
    pub fn new(file: Arc<dyn File>) -> Result<Self> {
        let mut footer = BlobFooter::default();
        let size = file.size();
        let footer_data = file.read_footer(Self::footer_size())?;
        footer.unmarshal(&footer_data);
        footer.validate(size)?;
        let index_data = file.read_table_meta(footer.index_offset as u64, footer.index_len())?;
        let index = Self::parse_index(&footer, index_data)?;
        let props_data = file.read_table_meta(
            footer.properties_offset as u64,
            footer.properties_len(size as usize),
        )?;
        let props = BlobProperties::parse(props_data.chunk())?;
        Ok(Self {
            file,
            index,
            footer,
            smallest_key: props.smallest_key,
            biggest_key: props.biggest_key,
            encryption_ver: props.encryption_ver,
            max_ts: props.max_ts,
        })
    }

    /// Parses the index `index_data` of a table with `footer`, after verifying
    /// its checksum and that its block offsets increase within the data, so a
    /// corrupted index is rejected before any offset derived from it is used.
    pub fn parse_index(footer: &BlobFooter, index_data: Bytes) -> Result<Index> {
        if index_data.len() < 4 {
            return Err(Error::InvalidFileSize);
        }
        verify_blob_checksum(footer.checksum_type, &index_data[..4], &index_data[4..])?;
        let index = Index::new_for_blob(index_data)?;
        if index.num_blocks() == 0 && footer.index_offset != 0 {
            return Err(Error::InvalidFileSize);
        }
        let mut prev_block_offset = None;
        for pos in 0..index.num_blocks() {
            let block_offset = index.get_block_addr_for_blob(pos);
            if block_offset >= footer.index_offset
                || prev_block_offset.is_some_and(|prev| block_offset <= prev)
            {
                return Err(Error::InvalidFileSize);
            }
            prev_block_offset = Some(block_offset);
        }
        Ok(index)
    }

    /// Returns the table meta of the whole table `data`: the index, properties
    /// and footer that start at the meta offset.
    pub fn get_meta_data(data: &Bytes) -> Result<Bytes> {
        let footer_off = data
            .len()
            .checked_sub(Self::footer_size())
            .ok_or(Error::InvalidFileSize)?;
        let mut footer = BlobFooter::default();
        footer.unmarshal(&data[footer_off..]);
        footer.validate(data.len() as u64)?;
        Ok(data.slice(footer.index_offset as usize..))
    }

    /// Reads the `max_ts` property from `table_meta_file`, which holds the
    /// table from its meta offset to the end, as IA keeps it locally.
    pub fn read_max_ts_from_table_meta_file(table_meta_file: &dyn File) -> Result<u64> {
        let mut footer = BlobFooter::default();
        footer.unmarshal(&table_meta_file.read_footer(Self::footer_size())?);
        let table_size = footer.index_offset as u64 + table_meta_file.size();
        footer.validate(table_size)?;
        // `validate` ensures the properties follow the index.
        let props_data = table_meta_file.read_table_meta(
            (footer.properties_offset - footer.index_offset) as u64,
            footer.properties_len(table_size as usize),
        )?;
        Ok(BlobProperties::parse(props_data.chunk())?.max_ts)
    }

    fn checked_entry_len(&self, blob_ref: &BlobRef) -> Result<usize> {
        let len = blob_entry_len(blob_ref);
        if u64::from(blob_ref.offset) + len as u64 > u64::from(self.meta_offset()) {
            return Err(Error::InvalidFileSize);
        }
        Ok(len)
    }

    /// Reads the raw record for [`Self::decode_entry`].
    pub fn read_entry(&self, blob_ref: &BlobRef) -> Result<Bytes> {
        crate::table::file::read(
            &self.file,
            blob_ref.offset as u64,
            self.checked_entry_len(blob_ref)?,
        )
    }

    /// Async version of [`Self::read_entry`]. Compaction reads streamed inputs
    /// through it, which are not sync-readable.
    pub async fn read_entry_async(&self, blob_ref: &BlobRef) -> Result<Bytes> {
        if self.file.is_sync() {
            self.read_entry(blob_ref)
        } else {
            self.file
                .read_async(blob_ref.offset as u64, self.checked_entry_len(blob_ref)?)
                .await
        }
    }

    /// Verifies and decrypts the record `entry` read for `blob_ref`.
    ///
    /// Returns the original value when `need_decompress` is true, otherwise the
    /// value as stored in this table (compressed by `self.compression_tp()`).
    /// The returned slice borrows `entry` or one of the buffers.
    pub fn decode_entry<'a>(
        &self,
        blob_ref: &BlobRef,
        entry: &'a [u8],
        need_decompress: bool,
        decompressed_buf: &'a mut Vec<u8>,
        decryption_buf: &'a mut Vec<u8>,
        encryption_key: Option<EncryptionKey>,
    ) -> Result<&'a [u8]> {
        if entry.len() != blob_entry_len(blob_ref) {
            return Err(Error::InvalidFileSize);
        }
        let (meta_slice, mut data_slice) = entry.split_at(BLOB_ENTRY_META_SIZE);
        if let Err(err) = verify_blob_checksum(self.footer.checksum_type, meta_slice, data_slice) {
            self.remove_corrupted_local_file();
            return Err(err);
        }

        if let Some(encryption_key) = &encryption_key {
            decryption_buf.clear();
            let encryption_key = encryption_key
                .switch_if_header_mismatch(self.encryption_ver)
                .map_err(|_| {
                    Error::EncryptionKeyUnavailable("encryption key is not ready".to_owned())
                })?;
            encryption_key.decrypt(data_slice, blob_ref.fid, blob_ref.offset, decryption_buf);
            data_slice = decryption_buf;
        }
        if self.footer.compression_type == NO_COMPRESSION
            && data_slice.len() != blob_ref.original_len as usize
        {
            return Err(Error::Other(format!(
                "blob {} uncompressed length {} mismatches original length {}",
                self.id(),
                data_slice.len(),
                blob_ref.original_len
            )));
        }
        if need_decompress
            && self.decompress(
                meta_slice,
                data_slice,
                blob_ref.len,
                blob_ref.original_len,
                decompressed_buf,
            )?
        {
            Ok(decompressed_buf.as_slice())
        } else {
            Ok(data_slice)
        }
    }

    /// Removes the local copy of a table that failed checksum validation, like
    /// SSTs do, so that its next load, e.g. a compaction retry or a restart,
    /// reads the copy in DFS.
    fn remove_corrupted_local_file(&self) {
        let Some(path) = self.file.path() else {
            return;
        };
        warn!("blob {} failed checksum validation, remove local file", self.id(); "path" => ?path);
        if let Err(err) = std::fs::remove_file(&path) {
            warn!("blob {} failed to remove corrupted local file", self.id();
                "path" => ?path, "err" => ?err);
        }
    }

    /// Decodes `entry` into an owned original value.
    fn decode_owned_value(
        &self,
        blob_ref: &BlobRef,
        entry: &[u8],
        decryption_buf: &mut Vec<u8>,
        encryption_key: Option<EncryptionKey>,
    ) -> Result<Vec<u8>> {
        let mut decompressed = Vec::new();
        let uncompressed_value = {
            let value = self.decode_entry(
                blob_ref,
                entry,
                true,
                &mut decompressed,
                decryption_buf,
                encryption_key,
            )?;
            (self.footer.compression_type == NO_COMPRESSION).then(|| value.to_vec())
        };
        Ok(uncompressed_value.unwrap_or(decompressed))
    }

    pub fn get_by_ref(
        &self,
        blob_ref: &BlobRef,
        decryption_buf: &mut Vec<u8>,
        encryption_key: Option<EncryptionKey>,
    ) -> Result<Vec<u8>> {
        let entry = self.read_entry(blob_ref)?;
        self.decode_owned_value(blob_ref, &entry, decryption_buf, encryption_key)
    }

    pub async fn get_by_ref_async(
        &self,
        blob_ref: &BlobRef,
        decryption_buf: &mut Vec<u8>,
        encryption_key: Option<EncryptionKey>,
    ) -> Result<Vec<u8>> {
        let entry = self.read_entry_async(blob_ref).await?;
        self.decode_owned_value(blob_ref, &entry, decryption_buf, encryption_key)
    }

    /// Decompresses `compressed_data` into `decompressed_buf`. Returns false
    /// without touching the buffer if the table is not compressed.
    pub fn decompress(
        &self,
        meta_slice: &[u8],
        compressed_data: &[u8],
        size: u32,
        original_len: u32,
        decompressed_buf: &mut Vec<u8>,
    ) -> Result<bool> {
        let compressed_len = LittleEndian::read_u32(&meta_slice[BLOB_ENTRY_LENGTH_OFFSET..]);
        if compressed_len != size {
            return Err(Error::Other(format!(
                "blob {} record length {} mismatches blob ref length {}",
                self.id(),
                compressed_len,
                size
            )));
        }
        match self.footer.compression_type {
            NO_COMPRESSION => Ok(false), // in place decoding
            LZ4_COMPRESSION => {
                decompressed_buf.resize(original_len as usize, 0);
                let decompressed_len = lz4::block::decompress_to_buffer(
                    compressed_data,
                    Some(original_len as i32),
                    decompressed_buf,
                )
                .table_ctx(self.id(), "blob.lz4_decompress")?;
                // `original_len` only bounds the output, so a shorter output
                // would leave stale bytes of a reused buffer in the value.
                if decompressed_len != original_len as usize {
                    return Err(Error::Other(format!(
                        "blob {} lz4 decompressed {} bytes, expected {}",
                        self.id(),
                        decompressed_len,
                        original_len
                    )));
                }
                Ok(true)
            }
            ZSTD_COMPRESSION => {
                decompressed_buf.resize(original_len as usize, 0);
                let result = unsafe {
                    zstd_sys::ZSTD_decompress(
                        decompressed_buf.as_mut_ptr() as *mut libc::c_void,
                        original_len as usize,
                        compressed_data.as_ptr() as *const libc::c_void,
                        compressed_data.len(),
                    )
                };
                if unsafe { zstd_sys::ZSTD_isError(result) } != 0 || result != original_len as usize
                {
                    return Err(Error::Other(format!(
                        "blob {} zstd decompression failed, result {}, expected length {}",
                        self.id(),
                        result,
                        original_len
                    )));
                }
                Ok(true)
            }
            compression_type => Err(Error::Other(format!(
                "blob {} has unknown compression type {}",
                self.id(),
                compression_type
            ))),
        }
    }

    pub fn id(&self) -> u64 {
        self.file.id()
    }

    pub fn version(&self) -> u16 {
        self.footer.blob_format_version
    }

    pub fn smallest_key(&self) -> InnerKey<'_> {
        InnerKey::from_inner_buf(self.smallest_key.chunk())
    }

    pub fn biggest_key(&self) -> InnerKey<'_> {
        InnerKey::from_inner_buf(self.biggest_key.chunk())
    }

    pub fn size(&self) -> u64 {
        self.file.size()
    }
    pub fn smallest_biggest_key(&self) -> (InnerKey<'_>, InnerKey<'_>) {
        (self.smallest_key(), self.biggest_key())
    }

    /// Returns the stored (compressed) size of all blobs in the table.
    pub fn total_blob_size(&self) -> u32 {
        self.footer.total_blob_size
    }

    /// Estimates the stored size of the blobs whose keys are in `bound`, at
    /// index block granularity.
    pub fn estimated_blob_size_in_bound(&self, bound: DataBound<'_>) -> u64 {
        let total_blob_size = self.total_blob_size() as u64;
        if bound.contains_bound(self.data_bound()) {
            return total_blob_size;
        }
        if !bound.overlap_bound(self.data_bound()) {
            return 0;
        }
        let (first_block, exclusive_last_block) = self.index.seek_overlap_blocks(bound);
        if first_block >= exclusive_last_block {
            return 0;
        }
        let start_off = self.index.get_block_addr_for_blob(first_block) as u64;
        let end_off = if exclusive_last_block < self.index.num_blocks() {
            self.index.get_block_addr_for_blob(exclusive_last_block) as u64
        } else {
            self.meta_offset() as u64
        };
        let data_len = self.meta_offset() as u64;
        if data_len == 0 {
            return 0;
        }
        total_blob_size * (end_off - start_off) / data_len
    }

    pub fn compression_tp(&self) -> u8 {
        self.footer.compression_type
    }

    pub fn min_blob_size(&self) -> u32 {
        self.footer.min_blob_size
    }

    pub const fn footer_size() -> usize {
        BLOB_TABLE_FOOTER_SIZE
    }

    pub fn meta_offset(&self) -> u32 {
        self.footer.index_offset
    }

    pub fn index(&self) -> &Index {
        &self.index
    }

    pub fn to_blob_create(&self) -> BlobCreate {
        let mut blob_create = BlobCreate::new();
        blob_create.set_id(self.id());
        blob_create.set_smallest(self.smallest_key().to_vec());
        blob_create.set_biggest(self.biggest_key().to_vec());
        blob_create.set_meta_offset(self.footer.index_offset);
        blob_create
    }

    pub fn is_sync(&self) -> bool {
        self.file.is_sync()
    }

    /// Returns the maximum version of the values in the table, zero for tables
    /// built before the property existed.
    pub fn max_ts(&self) -> u64 {
        self.max_ts
    }

    pub fn try_get_auto_ia_file(&self) -> Option<Arc<IaAutoFile>> {
        self.file.clone().as_any().downcast::<IaAutoFile>().ok()
    }

    #[inline]
    pub(crate) fn is_storage_class_ia(&self) -> bool {
        self.file.storage_class() == StorageClass::Ia
    }

    pub fn get_remote_segments(
        &self,
        data_bound: DataBound<'_>,
    ) -> Result<(Vec<FileSegmentIdent>, usize /* total_segments */)> {
        if self.is_sync()
            || self.index.num_blocks() == 0
            || !self.data_bound().overlap_bound(data_bound)
        {
            return Ok((vec![], 0));
        }

        let (first_block, exclusive_last_block) = self.index.seek_overlap_blocks(data_bound);
        let start_off = self.index.get_block_addr_for_blob(first_block) as u64;
        let end_off = if exclusive_last_block < self.index.num_blocks() {
            self.index.get_block_addr_for_blob(exclusive_last_block) as u64
        } else {
            self.meta_offset() as u64
        };

        self.file.get_remote_segments(&[(start_off, end_off)])
    }
}

impl BoundedDataSet for BlobTable {
    fn data_bound(&self) -> DataBound<'_> {
        DataBound::new(self.smallest_key(), self.biggest_key(), true)
    }
}

pub struct BlobPrefetcher {
    tables: Arc<BlobTables>,
    tbl_buffers: HashMap<u64, (u32, Vec<u8>)>,
    prefetch_size: usize,
    /// Whether blobs are read in descending key order, i.e. descending offsets
    /// within a blob table.
    reversed: bool,
    decompressed_buffer: Vec<u8>,
    decryption_buffer: Vec<u8>,
    encryption_key: Option<EncryptionKey>,
}

impl BlobPrefetcher {
    pub fn new(
        tables: Arc<BlobTables>,
        prefetch_size: usize,
        encryption_key: Option<EncryptionKey>,
        reversed: bool,
    ) -> Self {
        Self {
            tables,
            tbl_buffers: Default::default(),
            prefetch_size,
            reversed,
            decompressed_buffer: vec![],
            decryption_buffer: vec![],
            encryption_key,
        }
    }

    pub fn get(&mut self, blob_ref: &BlobRef) -> Result<&[u8]> {
        let blob_table = self
            .tables
            .get_by_ref(blob_ref)
            .ok_or_else(|| Error::Other(format!("blob table not found, fid: {}", blob_ref.fid)))?;
        let data_size = blob_table.checked_entry_len(blob_ref)?;
        let entry_end = blob_ref.offset as u64 + data_size as u64;
        let (buffer_offset, buffer) = self
            .tbl_buffers
            .entry(blob_ref.fid)
            .or_insert_with(|| (blob_ref.offset, vec![]));
        if !(blob_ref.offset >= *buffer_offset
            && entry_end <= u64::from(*buffer_offset) + buffer.len() as u64)
        {
            // No prefetch for IA files to avoid read excess segment boundary.
            // TODO: Support read up to segment boundary for better prefetching.
            let prefetch_size = self.prefetch_size * blob_table.is_sync() as usize;
            let read_len = cmp::max(prefetch_size, data_size);
            // Blobs are stored in key order, so a reverse scan reads the blobs
            // before this one next.
            let read_off = if self.reversed {
                (blob_ref.offset as usize + data_size).saturating_sub(read_len)
            } else {
                blob_ref.offset as usize
            };
            let len = cmp::min(read_len, blob_table.meta_offset() as usize - read_off);
            if len != buffer.len() {
                buffer.resize(len, 0);
            }
            if let Err(err) = crate::table::file::read_at(&blob_table.file, buffer, read_off as u64)
            {
                // read_at may have overwritten part of the previous window.
                buffer.clear();
                return Err(err);
            }
            *buffer_offset = read_off as u32;
        }
        let start_off = (blob_ref.offset - *buffer_offset) as usize;
        let entry = &buffer[start_off..start_off + data_size];
        blob_table.decode_entry(
            blob_ref,
            entry,
            true,
            &mut self.decompressed_buffer,
            &mut self.decryption_buffer,
            self.encryption_key.clone(),
        )
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicU64, Ordering},
        },
    };

    use cloud_encryption::{EncryptionKey, KEY_TYPE_AES_256_CTR_LEGACY};
    use rand::{Rng, distributions::Alphanumeric, rngs::ThreadRng};
    use rstest::rstest;
    use test_util::init_log_for_test;

    use super::*;
    use crate::table::{
        Error, InnerKey, LZ4_COMPRESSION, NO_COMPRESSION, Value, ZSTD_COMPRESSION,
        blobtable::{
            BlobRef,
            builder::{BLOB_ENTRY_META_SIZE, BlobTableBuilder},
        },
        file::{FileMmapGuard, InMemFile, MmapData},
    };

    const BLOB_BLOCK_SIZE: u32 = 32 * 1024;

    fn get_blob_text(max_len: usize, rng: &mut ThreadRng) -> String {
        let len = rng.gen_range(1..max_len);
        rng.sample_iter(&Alphanumeric)
            .take(len)
            .map(char::from)
            .collect()
    }

    struct TestData {
        blob: String,
        blob_ref: BlobRef,
    }

    #[rstest]
    #[case::enable_encryption(true)]
    #[case::disable_encryption(false)]
    fn test_basic(#[case] enable_encryption: bool) {
        init_log_for_test();
        let mut rng = rand::thread_rng();
        let encryption_key = if enable_encryption {
            Some(new_test_encryption_key())
        } else {
            None
        };
        let mut builder = BlobTableBuilder::new(
            1,
            NO_COMPRESSION,
            0,
            0,
            BLOB_BLOCK_SIZE,
            encryption_key.clone(),
        );
        let mut test_data = Vec::new();
        let meta: u8 = 0;

        for i in 0..128 {
            let key = format!("key_{:03}", i);
            let blob = get_blob_text(64, &mut rng);
            let encoded = Value::encode_buf(meta, &[0], 0, blob.as_bytes());
            let value = Value::decode(encoded.as_slice());
            // In this test assume that all values are converted to blob refs.
            let blob_ref = builder
                .add(InnerKey::from_inner_buf(key.as_bytes()), &value)
                .unwrap();
            test_data.push(TestData { blob, blob_ref });
        }

        let file = InMemFile::new(1, builder.finish());
        let table = BlobTable::new(Arc::new(file)).unwrap();
        let mut decryption_buf = vec![];
        for td in test_data {
            let blob = table
                .get_by_ref(&td.blob_ref, &mut decryption_buf, encryption_key.clone())
                .unwrap();
            assert_eq!(td.blob.as_bytes(), blob);
        }

        assert_eq!(table.smallest_key, format!("key_{:03}", 0));
        assert_eq!(table.biggest_key, format!("key_{:03}", 127));
    }

    fn new_test_encryption_key() -> EncryptionKey {
        EncryptionKey::new(
            b"cipher".to_vec(),
            b"plain".to_vec(),
            KEY_TYPE_AES_256_CTR_LEGACY,
        )
    }

    #[test]
    fn test_mapped_blob_prefetch_preserves_encryption_id() {
        let key = new_test_encryption_key();
        let mut builder = BlobTableBuilder::new(
            1,
            ZSTD_COMPRESSION,
            0,
            0,
            BLOB_BLOCK_SIZE,
            Some(key.clone()),
        );
        let value = b"encrypted renamed blob".repeat(100);
        let reference = builder
            .add_blob(InnerKey::from_inner_buf(b"key"), 1, &value, None)
            .unwrap();
        let table = BlobTable::new(Arc::new(InMemFile::new(900, builder.finish()))).unwrap();
        let tables = Arc::new(BlobTables {
            files: HashMap::from([(900, table)]),
            id_map: HashMap::from([(1, 900)]),
        });
        assert_eq!(tables.get_by_ref(&reference).unwrap().id(), 900);
        let mut prefetcher = BlobPrefetcher::new(tables, 4096, Some(key), false);
        assert_eq!(prefetcher.get(&reference).unwrap(), value);
        assert_eq!(reference.fid, 1);
    }

    /// Compaction copies stored blobs as they are when the compression settings
    /// are unchanged, and decompresses them otherwise.
    #[rstest]
    #[case::enable_encryption_no_compression(true, NO_COMPRESSION)]
    #[case::enable_encryption_compression(true, ZSTD_COMPRESSION)]
    #[case::disable_encryption_no_compression(false, NO_COMPRESSION)]
    #[case::disable_encryption_compression(false, ZSTD_COMPRESSION)]
    fn test_decode_entry(#[case] enable_encryption: bool, #[case] compression_type: u8) {
        test_util::init_log_for_test();
        let encryption_key = if enable_encryption {
            Some(new_test_encryption_key())
        } else {
            None
        };
        let mut builder = BlobTableBuilder::new(
            1,
            compression_type,
            0,
            0,
            BLOB_BLOCK_SIZE,
            encryption_key.clone(),
        );
        let test_data = b"test_data".repeat(100);
        let blob_ref = builder
            .add_blob(InnerKey::from_inner_buf(b"test_key"), 0, &test_data, None)
            .unwrap();
        let table = BlobTable::new(Arc::new(InMemFile::new(1, builder.finish()))).unwrap();
        let entry = table.read_entry(&blob_ref).unwrap();
        let mut decompress_buf = vec![];
        let mut decrypt_buf = vec![];

        let original = table
            .decode_entry(
                &blob_ref,
                &entry,
                true,
                &mut decompress_buf,
                &mut decrypt_buf,
                encryption_key.clone(),
            )
            .unwrap()
            .to_vec();
        assert_eq!(original, test_data);

        let stored = table
            .decode_entry(
                &blob_ref,
                &entry,
                false,
                &mut decompress_buf,
                &mut decrypt_buf,
                encryption_key,
            )
            .unwrap()
            .to_vec();
        assert_eq!(stored.len(), blob_ref.len as usize);
        if compression_type == NO_COMPRESSION {
            assert_eq!(stored, test_data);
        } else {
            assert_ne!(stored, test_data);
        }
    }

    #[rstest]
    #[case::encrypted_lz4(true, LZ4_COMPRESSION)]
    #[case::encrypted_zstd(true, ZSTD_COMPRESSION)]
    #[case::plain_lz4(false, LZ4_COMPRESSION)]
    #[case::plain_zstd(false, ZSTD_COMPRESSION)]
    fn test_blob_rejects_compressed_record_with_uncompressed_footer(
        #[case] enable_encryption: bool,
        #[case] compression_type: u8,
    ) {
        let encryption_key = enable_encryption.then(new_test_encryption_key);
        let mut builder = BlobTableBuilder::new_with_checksum_type(
            1,
            compression_type,
            0,
            0,
            BLOB_BLOCK_SIZE,
            encryption_key.clone(),
            ChecksumType::Crc32,
        );
        let value = vec![b'v'; 4096];
        let blob_ref = builder
            .add_blob(InnerKey::from_inner_buf(b"key"), 0, &value, None)
            .unwrap();
        assert!(blob_ref.len < blob_ref.original_len);

        // Changing the compression type leaves the record and index checksums
        // valid, so opening the table succeeds.
        let mut data = builder.finish().to_vec();
        let footer_off = data.len() - BLOB_TABLE_FOOTER_SIZE;
        let mut footer = BlobFooter::default();
        footer.unmarshal(&data[footer_off..]);
        footer.compression_type = NO_COMPRESSION;
        let mut footer_buf = vec![];
        footer.marshal(&mut footer_buf);
        data[footer_off..].copy_from_slice(&footer_buf);
        let table = BlobTable::new(Arc::new(InMemFile::new(1, data.into()))).unwrap();
        let entry = table.read_entry(&blob_ref).unwrap();

        // Both normal reads and compaction's stored-record copy must reject
        // the compressed bytes masquerading as an uncompressed value.
        for need_decompress in [true, false] {
            let err = table
                .decode_entry(
                    &blob_ref,
                    &entry,
                    need_decompress,
                    &mut vec![],
                    &mut vec![],
                    encryption_key.clone(),
                )
                .unwrap_err();
            assert!(err.to_string().contains("uncompressed length"), "{:?}", err);
        }
    }

    #[rstest]
    #[case::enable_encryption(true)]
    #[case::disable_encryption(false)]
    fn test_prefetcher(#[case] enable_encryption: bool) {
        init_log_for_test();
        let encryption_key = if enable_encryption {
            Some(new_test_encryption_key())
        } else {
            None
        };
        let mut builder = BlobTableBuilder::new(
            1,
            NO_COMPRESSION,
            0,
            0,
            BLOB_BLOCK_SIZE,
            encryption_key.clone(),
        );
        let mut offsets = Vec::new();
        for i in 0..100 {
            let key_str = format!("key_{:03}", i);
            let val_str = format!("val_{:03}", i);
            let val_buf = Value::encode_buf(b'A', &[0], 0, val_str.as_bytes());
            let blob_ref = builder
                .add(
                    InnerKey::from_inner_buf(key_str.as_bytes()),
                    &Value::decode(val_buf.as_slice()),
                )
                .unwrap();
            offsets.push(blob_ref);
        }
        let file = InMemFile::new(1, builder.finish());
        let table = BlobTable::new(Arc::new(file)).unwrap();
        let blob_tables: HashMap<u64, BlobTable> = [(1, table.clone())].into();
        let mut prefetcher =
            BlobPrefetcher::new(Arc::new(blob_tables.into()), 1000, encryption_key, false);
        for i in 0..100 {
            let expected_val = format!("val_{:03}", i);
            let val = prefetcher.get(&offsets[i]).unwrap();
            assert_eq!(val, expected_val.as_bytes());
        }
    }

    /// Delegates to an in-memory file and counts the bytes read from it.
    struct ReadCountingFile {
        inner: InMemFile,
        read_bytes: AtomicU64,
        fail_next_read_at: AtomicBool,
    }

    #[async_trait::async_trait]
    impl File for ReadCountingFile {
        fn id(&self) -> u64 {
            self.inner.id()
        }

        fn size(&self) -> u64 {
            self.inner.size()
        }

        fn read(&self, off: u64, length: usize) -> Result<Bytes> {
            self.read_bytes.fetch_add(length as u64, Ordering::Relaxed);
            self.inner.read(off, length)
        }

        fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
            self.read_bytes
                .fetch_add(buf.len() as u64, Ordering::Relaxed);
            if self.fail_next_read_at.swap(false, Ordering::Relaxed) {
                buf.fill(0xff);
                return Err(Error::Io("interrupted prefetch".into()));
            }
            self.inner.read_at(buf, offset)
        }

        fn read_table_meta(&self, off: u64, length: usize) -> Result<Bytes> {
            self.inner.read_table_meta(off, length)
        }

        fn mmap(&self) -> Result<MmapData> {
            self.inner.mmap()
        }

        fn mmap2(&self) -> Result<Bytes> {
            self.inner.mmap2()
        }

        async fn mmap_range(&self, offset: u64, length: usize) -> Result<(Bytes, FileMmapGuard)> {
            self.inner.mmap_range(offset, length).await
        }

        fn storage_class(&self) -> StorageClass {
            self.inner.storage_class()
        }

        fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
            self
        }
    }

    #[test]
    fn test_prefetcher_reloads_after_a_failed_refill() {
        let mut builder = BlobTableBuilder::new(1, NO_COMPRESSION, 0, 0, BLOB_BLOCK_SIZE, None);
        let first = builder
            .add_blob(InnerKey::from_inner_buf(b"a"), 1, b"first", None)
            .unwrap();
        let second = builder
            .add_blob(InnerKey::from_inner_buf(b"b"), 1, b"other", None)
            .unwrap();
        let file = Arc::new(ReadCountingFile {
            inner: InMemFile::new(1, builder.finish()),
            read_bytes: AtomicU64::new(0),
            fail_next_read_at: AtomicBool::new(false),
        });
        let table = BlobTable::new(file.clone()).unwrap();
        let tables = Arc::new(BlobTables::from(HashMap::from([(1, table)])));
        let mut reader = BlobPrefetcher::new(tables, 0, None, false);
        assert_eq!(reader.get(&first).unwrap(), b"first");
        file.fail_next_read_at.store(true, Ordering::Relaxed);
        assert!(matches!(reader.get(&second), Err(Error::Io(_))));
        assert_eq!(reader.get(&first).unwrap(), b"first");
        assert_eq!(reader.get(&second).unwrap(), b"other");
    }

    #[test]
    fn test_prefetcher_bounds_read_bytes_in_both_directions() {
        const NUM_BLOBS: usize = 200;
        const PREFETCH_SIZE: usize = 4096;
        let value = vec![b'v'; 100];
        let mut builder = BlobTableBuilder::new(1, NO_COMPRESSION, 0, 0, BLOB_BLOCK_SIZE, None);
        let blob_refs = (0..NUM_BLOBS)
            .map(|i| {
                let key = format!("key_{:03}", i);
                builder
                    .add_blob(InnerKey::from_inner_buf(key.as_bytes()), 0, &value, None)
                    .unwrap()
            })
            .collect::<Vec<_>>();
        let file = Arc::new(ReadCountingFile {
            inner: InMemFile::new(1, builder.finish()),
            read_bytes: AtomicU64::new(0),
            fail_next_read_at: AtomicBool::new(false),
        });
        let table = BlobTable::new(file.clone()).unwrap();
        let blob_tables: Arc<BlobTables> = Arc::new(HashMap::from([(1, table)]).into());

        // Scan the middle of the table, as a seek followed by a scan does.
        let scanned_refs = &blob_refs[50..150];
        let scanned_size = scanned_refs
            .iter()
            .map(|r| blob_entry_len(r) as u64)
            .sum::<u64>();
        for reversed in [false, true] {
            file.read_bytes.store(0, Ordering::Relaxed);
            let mut prefetcher =
                BlobPrefetcher::new(blob_tables.clone(), PREFETCH_SIZE, None, reversed);
            let mut ordered_refs = scanned_refs.to_vec();
            if reversed {
                ordered_refs.reverse();
            }
            for blob_ref in &ordered_refs {
                assert_eq!(prefetcher.get(blob_ref).unwrap(), value.as_slice());
            }
            // Every prefetch window must serve the following blobs in the scan
            // direction, so at most the last window reads past the scanned blobs.
            let read_bytes = file.read_bytes.load(Ordering::Relaxed);
            assert!(
                read_bytes <= scanned_size + PREFETCH_SIZE as u64,
                "reversed {}, read {} bytes for {} bytes of blobs",
                reversed,
                read_bytes,
                scanned_size
            );
        }
    }

    #[test]
    fn test_blob_table_records_max_ts() {
        let mut builder = BlobTableBuilder::new(1, NO_COMPRESSION, 0, 0, BLOB_BLOCK_SIZE, None);
        for (key, version) in [("a", 5), ("b", 9), ("c", 7)] {
            builder
                .add_blob(
                    InnerKey::from_inner_buf(key.as_bytes()),
                    version,
                    b"v",
                    None,
                )
                .unwrap();
        }
        let val_buf = Value::encode_buf(0, &[], 8, b"v");
        builder
            .add(InnerKey::from_inner_buf(b"d"), &Value::decode(&val_buf))
            .unwrap();
        let data = builder.finish();

        let table = BlobTable::new(Arc::new(InMemFile::new(1, data.clone()))).unwrap();
        assert_eq!(table.max_ts(), 9);

        // IA keeps only the table meta locally, and auto IA reads `max_ts` from
        // it before deciding whether to load the whole table.
        let meta = BlobTable::get_meta_data(&data).unwrap();
        assert_eq!(meta.len(), data.len() - table.meta_offset() as usize);
        let meta_file = InMemFile::new(1, meta);
        assert_eq!(
            BlobTable::read_max_ts_from_table_meta_file(&meta_file).unwrap(),
            9
        );
    }

    #[test]
    fn test_blob_table_total_size_counts_stored_bytes() {
        // GC compares the table total against the `BlobRef::len` sums recorded in
        // SSTs, so both must count the stored (compressed) bytes.
        let compressible = vec![b'a'; 8192];
        for compression_type in [NO_COMPRESSION, LZ4_COMPRESSION, ZSTD_COMPRESSION] {
            let mut builder =
                BlobTableBuilder::new(1, compression_type, 0, 0, BLOB_BLOCK_SIZE, None);
            let mut stored_size = 0u64;
            for i in 0..16 {
                let key = format!("key_{:03}", i);
                let blob_ref = builder
                    .add_blob(
                        InnerKey::from_inner_buf(key.as_bytes()),
                        0,
                        &compressible,
                        None,
                    )
                    .unwrap();
                stored_size += blob_ref.len as u64;
            }
            let table = BlobTable::new(Arc::new(InMemFile::new(1, builder.finish()))).unwrap();
            assert_eq!(
                table.total_blob_size() as u64,
                stored_size,
                "compression type {}",
                compression_type
            );
        }
    }

    #[test]
    fn test_blob_reads_reject_invalid_record_ranges() {
        let mut builder = BlobTableBuilder::new(1, NO_COMPRESSION, 0, 0, BLOB_BLOCK_SIZE, None);
        let reference = builder
            .add_blob(InnerKey::from_inner_buf(b"k"), 1, b"v", None)
            .unwrap();
        let table = BlobTable::new(Arc::new(InMemFile::new(1, builder.finish()))).unwrap();
        assert!(matches!(
            table.decode_entry(
                &reference,
                &[],
                true,
                &mut Vec::new(),
                &mut Vec::new(),
                None
            ),
            Err(Error::InvalidFileSize)
        ));
        let tables = Arc::new(BlobTables::from(HashMap::from([(1, table)])));
        for reversed in [false, true] {
            let mut prefetcher = BlobPrefetcher::new(tables.clone(), 1024, None, reversed);
            assert!(matches!(
                prefetcher.get(&BlobRef {
                    offset: u32::MAX,
                    ..reference
                }),
                Err(Error::InvalidFileSize)
            ));
            assert_eq!(prefetcher.get(&reference).unwrap(), b"v");
        }
    }

    #[test]
    fn test_corrupted_zstd_blob_returns_error() {
        let value = vec![b'z'; 4096];
        let mut builder = BlobTableBuilder::new(1, ZSTD_COMPRESSION, 0, 0, BLOB_BLOCK_SIZE, None);
        let blob_ref = builder
            .add_blob(InnerKey::from_inner_buf(b"key"), 0, &value, None)
            .unwrap();
        let mut data = builder.finish().to_vec();
        // Break the zstd frame magic number of the only blob.
        data[blob_ref.offset as usize + BLOB_ENTRY_META_SIZE] ^= 0xFF;
        let table = BlobTable::new(Arc::new(InMemFile::new(1, Bytes::from(data)))).unwrap();

        let err = table.get_by_ref(&blob_ref, &mut vec![], None).unwrap_err();

        assert!(
            err.to_string().contains("zstd"),
            "unexpected error {:?}",
            err
        );
    }

    #[test]
    fn test_lz4_blob_shorter_than_original_len_returns_error() {
        let value = vec![b'l'; 4096];
        let mut builder = BlobTableBuilder::new(1, LZ4_COMPRESSION, 0, 0, BLOB_BLOCK_SIZE, None);
        let mut blob_ref = builder
            .add_blob(InnerKey::from_inner_buf(b"key"), 0, &value, None)
            .unwrap();
        let table = BlobTable::new(Arc::new(InMemFile::new(1, builder.finish()))).unwrap();
        // The record decodes to fewer bytes than the reference expects.
        blob_ref.original_len += 16;

        let err = table.get_by_ref(&blob_ref, &mut vec![], None).unwrap_err();

        assert!(
            err.to_string().contains("lz4"),
            "unexpected error {:?}",
            err
        );
    }

    #[test]
    fn test_open_rejects_corrupted_footer() {
        let mut builder = BlobTableBuilder::new(1, NO_COMPRESSION, 0, 0, BLOB_BLOCK_SIZE, None);
        builder
            .add_blob(InnerKey::from_inner_buf(b"key"), 0, b"value", None)
            .unwrap();
        let data = builder.finish().to_vec();
        let footer_off = data.len() - BLOB_TABLE_FOOTER_SIZE;
        let open = |data: Vec<u8>| BlobTable::new(Arc::new(InMemFile::new(1, data.into())));

        let mut bad_magic = data.clone();
        bad_magic[footer_off + 16] ^= 0xFF;
        assert!(matches!(open(bad_magic), Err(Error::InvalidMagicNumber)));

        let mut bad_index_offset = data.clone();
        bad_index_offset[footer_off + 4..footer_off + 8].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(matches!(
            open(bad_index_offset),
            Err(Error::InvalidFileSize)
        ));

        let mut bad_properties_offset = data.clone();
        bad_properties_offset[footer_off + 8..footer_off + 12]
            .copy_from_slice(&(footer_off as u32 + 1).to_le_bytes());
        assert!(matches!(
            open(bad_properties_offset),
            Err(Error::InvalidFileSize)
        ));

        // A property whose value length runs past the property block.
        let mut bad_property = data;
        let mut footer = BlobFooter::default();
        footer.unmarshal(&bad_property[footer_off..]);
        let val_len_off = footer.properties_offset as usize + 2 + PROP_KEY_SMALLEST.len();
        bad_property[val_len_off..val_len_off + 4].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(matches!(open(bad_property), Err(Error::InvalidFileSize)));
    }

    #[test]
    fn test_open_rejects_corrupted_index() {
        // A block size of one puts each blob in its own index block.
        let build = |checksum_type| {
            let mut builder = BlobTableBuilder::new_with_checksum_type(
                1,
                NO_COMPRESSION,
                0,
                0,
                1,
                None,
                checksum_type,
            );
            for key in [b"a", b"z"] {
                builder
                    .add_blob(InnerKey::from_inner_buf(key), 0, &[b'v'; 256], None)
                    .unwrap();
            }
            builder.finish()
        };
        // Sets the offset of the second block, recomputing the index checksum
        // when `fix_checksum`.
        let set_second_block_offset = |data: &Bytes, block_offset: u32, fix_checksum: bool| {
            let mut footer = BlobFooter::default();
            footer.unmarshal(&data[data.len() - BLOB_TABLE_FOOTER_SIZE..]);
            let index_off = footer.index_offset as usize;
            // Checksum, format and block count, two key offsets, then the
            // block offsets.
            let off = index_off + 12 + 2 * 4 + 4;
            let mut data = data.to_vec();
            data[off..off + 4].copy_from_slice(&block_offset.to_le_bytes());
            if fix_checksum {
                let index_end = footer.properties_offset as usize;
                let checksum = ChecksumType::try_from(footer.checksum_type)
                    .unwrap()
                    .checksum(&data[index_off + 4..index_end]);
                data[index_off..index_off + 4].copy_from_slice(&checksum.to_le_bytes());
            }
            BlobTable::new(Arc::new(InMemFile::new(1, data.into())))
        };

        let checksummed = build(ChecksumType::Crc32);
        assert!(matches!(
            set_second_block_offset(&checksummed, u32::MAX, false),
            Err(Error::InvalidChecksum(_))
        ));
        // Offsets past the data or out of order are rejected even when the
        // checksum matches or is absent.
        for data in [build(ChecksumType::None), checksummed] {
            for block_offset in [u32::MAX, 0] {
                assert!(matches!(
                    set_second_block_offset(&data, block_offset, true),
                    Err(Error::InvalidFileSize)
                ));
            }
        }
    }

    /// Test compression with different types and levels
    #[test]
    fn test_blob_compression_effectiveness() {
        // Create highly compressible data (repeating pattern)
        let test_data = vec![b'a'; 10000];
        let encoded = Value::encode_buf(0, &[0], 0, &test_data);
        let value = Value::decode(encoded.as_slice());

        // Test different compression configurations
        let configs = [
            (NO_COMPRESSION, 0, "no compression"),
            (LZ4_COMPRESSION, 1, "LZ4 low level"),
            (LZ4_COMPRESSION, 9, "LZ4 high level"),
            (ZSTD_COMPRESSION, 1, "ZSTD low level"),
            (ZSTD_COMPRESSION, 9, "ZSTD high level"),
        ];

        // Store compression results for comparison
        let mut results = Vec::new();

        for &(compression_type, compression_level, desc) in &configs {
            let mut builder = BlobTableBuilder::new(
                1,
                compression_type,
                compression_level,
                0,
                BLOB_BLOCK_SIZE,
                None,
            );
            let blob_ref = builder
                .add(InnerKey::from_inner_buf(b"test_key"), &value)
                .unwrap();

            let file = Arc::new(InMemFile::new(1, builder.finish()));
            let table = BlobTable::new(file).unwrap();
            let mut decryption_buf = vec![];

            let decompressed = table
                .get_by_ref(&blob_ref, &mut decryption_buf, None)
                .unwrap();
            assert_eq!(decompressed, test_data, "Data corrupted with {}", desc);

            // Record compressed size for comparison
            results.push((compression_type, compression_level, blob_ref.len, desc));
        }

        // Find uncompressed size as baseline
        let uncompressed_size = results
            .iter()
            .find(|&&(tp, ..)| tp == NO_COMPRESSION)
            .map(|&(_, _, size, _)| size)
            .unwrap();

        // Verify compression effectiveness
        for &(tp, level, size, desc) in &results {
            if tp == NO_COMPRESSION {
                continue;
            }

            // All compression should be better than no compression
            assert!(
                size < uncompressed_size,
                "{} (size: {}) should be smaller than uncompressed (size: {})",
                desc,
                size,
                uncompressed_size
            );

            // High compression levels should be better than or equal to low levels
            if level == 9 {
                let low_level_size = results
                    .iter()
                    .find(|&&(t, l, ..)| t == tp && l == 1)
                    .map(|&(_, _, s, _)| s)
                    .unwrap();

                assert!(
                    size <= low_level_size,
                    "High level {} (size: {}) should be smaller than or equal to low level (size: {})",
                    desc,
                    size,
                    low_level_size
                );
            }
        }

        // Compare different algorithms (optional, as one might not always be better)
        let lz4_high = results
            .iter()
            .find(|&&(tp, level, ..)| tp == LZ4_COMPRESSION && level == 9)
            .map(|&(_, _, size, _)| size)
            .unwrap();

        let zstd_high = results
            .iter()
            .find(|&&(tp, level, ..)| tp == ZSTD_COMPRESSION && level == 9)
            .map(|&(_, _, size, _)| size)
            .unwrap();

        // Note that zstd does not always better, as it depends on data
        // characteristics. But in this test workload, it works better.
        assert!(zstd_high < lz4_high);
    }

    /// Test data integrity with corrupted blobs using different access methods
    #[rstest]
    #[case::enable_encryption_no_compression(true, NO_COMPRESSION)]
    #[case::enable_encryption_compression(true, ZSTD_COMPRESSION)]
    #[case::disable_encryption_no_compression(false, NO_COMPRESSION)]
    #[case::disable_encryption_compression(false, ZSTD_COMPRESSION)]
    fn test_blob_data_integrity(#[case] enable_encryption: bool, #[case] compression_type: u8) {
        let encryption_key = if enable_encryption {
            Some(new_test_encryption_key())
        } else {
            None
        };

        // Setup common test data
        let mut builder = BlobTableBuilder::new_with_checksum_type(
            1,
            compression_type,
            0,
            0,
            BLOB_BLOCK_SIZE,
            encryption_key.clone(),
            ChecksumType::Crc32,
        );

        let test_data = b"test_data".to_vec();
        let encoded = Value::encode_buf(0, &[0], 0, &test_data);
        let value = Value::decode(encoded.as_slice());
        let blob_ref = builder
            .add(InnerKey::from_inner_buf(b"test_key"), &value)
            .unwrap();

        // Corrupt the data
        let mut file_data = builder.finish().to_vec();
        let corrupt_pos = blob_ref.offset as usize + BLOB_ENTRY_META_SIZE;
        file_data[corrupt_pos] ^= 0xFF; // Flip some bits

        // Test Method 1: Standard Access
        {
            let file = Arc::new(InMemFile::new(1, Bytes::from(file_data.clone())));
            let table = BlobTable::new(file).unwrap();
            let mut decryption_buf = vec![];

            let result = table.get_by_ref(&blob_ref, &mut decryption_buf, None);
            assert!(
                result.is_err(),
                "Standard access: Should detect corrupted data"
            );
            assert!(matches!(result, Err(Error::InvalidChecksum(_))));
        }

        // Test Method 2: Compaction Access
        {
            let file = Arc::new(InMemFile::new(1, Bytes::from(file_data.clone())));
            let table = BlobTable::new(file).unwrap();
            let entry = table.read_entry(&blob_ref).unwrap();
            let mut decompress_buf = vec![];
            let mut decrypt_buf = vec![];

            let result = table.decode_entry(
                &blob_ref,
                &entry,
                false,
                &mut decompress_buf,
                &mut decrypt_buf,
                encryption_key.clone(),
            );
            assert!(
                result.is_err(),
                "Compaction access: Should detect corrupted data"
            );
            assert!(matches!(result, Err(Error::InvalidChecksum(_))));
        }

        // Test Method 3: Prefetched Access
        {
            let file = Arc::new(InMemFile::new(1, Bytes::from(file_data.clone())));
            let table = BlobTable::new(file).unwrap();
            let blob_tables: HashMap<u64, BlobTable> = [(1, table)].into();
            let mut prefetcher =
                BlobPrefetcher::new(Arc::new(blob_tables.into()), 1000, encryption_key, false);

            let result = prefetcher.get(&blob_ref);
            assert!(
                result.is_err(),
                "Prefetched access: Should detect corrupted data"
            );
            assert!(matches!(result, Err(Error::InvalidChecksum(_))));
        }
    }

    /// Test boundary keys (smallest_key and biggest_key methods)
    #[test]
    fn test_blob_table_boundary_keys() {
        // Create a blob table with multiple entries in specific order
        let mut builder = BlobTableBuilder::new(1, 0, 0, 0, BLOB_BLOCK_SIZE, None);

        // Adding keys in non-sorted order to test the boundary keys
        let small_key = InnerKey::from_inner_buf(b"aaa_small_key");
        let medium_key = InnerKey::from_inner_buf(b"mmm_medium_key");
        let large_key = InnerKey::from_inner_buf(b"zzz_large_key");

        // Add test data for each key
        let test_data = b"test_data".to_vec();
        let encoded = Value::encode_buf(0, &[0], 0, &test_data);
        let value = Value::decode(encoded.as_slice());

        // Add entries in mixed order
        builder.add(medium_key, &value).unwrap();
        builder.add(large_key, &value).unwrap();
        builder.add(small_key, &value).unwrap();

        // Create the blob table
        let file_data = builder.finish();
        let file = Arc::new(InMemFile::new(1, file_data.clone()));
        let table = BlobTable::new(file).unwrap();

        // Test smallest_key and biggest_key methods
        assert_eq!(
            table.smallest_key(),
            small_key,
            "smallest_key should return the lexicographically smallest key"
        );
        assert_eq!(
            table.biggest_key(),
            large_key,
            "biggest_key should return the lexicographically largest key"
        );
    }

    #[test]
    fn test_blob_table_getters() {
        // Create a blob table with specific properties
        let mut builder = BlobTableBuilder::new_with_checksum_type(
            42,               // specific id
            ZSTD_COMPRESSION, // specific compression type
            3,                // compression level
            1024,             // min blob size
            BLOB_BLOCK_SIZE,  // block size
            None,
            ChecksumType::Crc32,
        );

        // Add some test data to ensure non-zero total_blob_size
        let test_data = vec![b'x'; 2048]; // 2KB data
        let encoded = Value::encode_buf(0, &[0], 0, &test_data);
        let value = Value::decode(encoded.as_slice());
        builder
            .add(InnerKey::from_inner_buf(b"test_key"), &value)
            .unwrap();

        let file = Arc::new(InMemFile::new(42, builder.finish()));
        let table = BlobTable::new(file).unwrap();

        // Test all getter methods
        assert_eq!(table.id(), 42, "id() should return correct file id");
        assert_eq!(
            table.version(),
            BLOB_FORMAT_V1,
            "version() should return correct version"
        );
        assert!(table.size() > 0, "size() should return non-zero value");
        assert!(
            table.total_blob_size() > 0,
            "total_blob_size() should return non-zero value"
        );
        assert_eq!(
            table.compression_tp(),
            ZSTD_COMPRESSION,
            "compression_tp() should return correct type"
        );
        assert_eq!(
            table.min_blob_size(),
            1024,
            "min_blob_size() should return correct value"
        );
        assert_eq!(
            BlobTable::footer_size(),
            BLOB_TABLE_FOOTER_SIZE,
            "footer_size() should return correct size"
        );

        // Test smallest_biggest_key() returns same as individual getters
        let (small, big) = table.smallest_biggest_key();
        assert_eq!(
            small,
            table.smallest_key(),
            "smallest_key from tuple should match direct getter"
        );
        assert_eq!(
            big,
            table.biggest_key(),
            "biggest_key from tuple should match direct getter"
        );
    }
}
