// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use anyhow::{bail, Result};
use xorf::Filter;

use super::{DedicatedFile, HandleBlockAccessor};
use crate::table::fts::iter::*;

impl<Info> DedicatedFile<Info> {
    /// Creates an iterator over integer primary keys in this DedicatedFile.
    /// The iterator returns (pk_bytes, version, is_deleted) tuples.
    /// pk_bytes is in memory comparable format (8 bytes).
    /// The PKs are already sorted by ascending PK and descending version for
    /// same PK.
    pub fn int_pk_iter(&self) -> Result<DedicatedFilePkIterator<Info, IntPk>> {
        DedicatedFilePkIterator::<Info, IntPk>::new(self.clone())
    }

    /// Creates an iterator over common (non-integer) primary keys in this
    /// DedicatedFile. The iterator returns (pk_bytes, version, is_deleted)
    /// tuples. pk_bytes contains the actual PK bytes.
    /// The PKs are already sorted by ascending PK and descending version for
    /// same PK.
    pub fn common_pk_iter(&self) -> Result<DedicatedFilePkIterator<Info, CommonPk>> {
        DedicatedFilePkIterator::<Info, CommonPk>::new(self.clone())
    }

    /// Check if this file stores the specified integer PK with version >
    /// given_version and <= max_version. This is used for MVCC checks.
    pub async fn has_newer_version_int(
        &self,
        pk: i64,
        version: u64,
        max_version: u64,
    ) -> Result<bool> {
        if !self.is_pk_int() {
            bail!("DedicatedFile is common PK");
        }

        // 1. First check file-level PK filter
        let pk_filter = self.get_pk_filter()?;
        if !pk_filter.contains(&(pk as u64)) {
            return Ok(false);
        }

        let mut pk_key = [0u8; 8];
        codec::number::NumberCodec::encode_i64(&mut pk_key[..], pk);

        // 2. Find Handle Block that might contain this PK in Handle index block
        let block_idx = match self.find_handle_block_index(&pk_key)? {
            Some(idx) => idx,
            None => return Ok(false),
        };

        // 3. Get Handle Block data and verify
        let block_accessor = self.get_handle_block_accessor(block_idx).await?;

        block_accessor.has_newer_version_int(pk, version, max_version)
    }

    /// Check if this file stores the specified common PK with version >
    /// given_version and <= max_version. This is used for MVCC checks.
    pub async fn has_newer_version_common(
        &self,
        pk: &[u8],
        version: u64,
        max_version: u64,
    ) -> Result<bool> {
        if self.is_pk_int() {
            bail!("DedicatedFile is int PK");
        }

        // 1. First check file-level PK filter
        let pk_filter = self.get_pk_filter()?;
        let pk_hash = farmhash::fingerprint64(pk);
        if !pk_filter.contains(&pk_hash) {
            return Ok(false);
        }

        // 2. Find Handle Block that might contain this PK in Handle index block
        let block_idx = match self.find_handle_block_index(pk)? {
            Some(idx) => idx,
            None => return Ok(false),
        };

        // 3. Get Handle Block data and verify
        let block_accessor = self.get_handle_block_accessor(block_idx).await?;

        block_accessor.has_newer_version_common(pk, version, max_version)
    }
}

impl HandleBlockAccessor {
    fn int_pk_at(&self, i: usize) -> Result<i64> {
        let pk_bytes = PkAt::<super::iter::IntPk>::raw_pk_at(self, i)?;
        Ok(codec::number::NumberCodec::decode_i64(pk_bytes))
    }

    fn version_at(&self, i: usize) -> Result<u64> {
        if i >= self.n_pk as usize {
            bail!("PK index {} out of bounds, n_pk={}", i, self.n_pk);
        }
        Ok(self.versions[i])
    }

    #[allow(unused)]
    fn delete_mark_at(&self, i: usize) -> Result<bool> {
        if i >= self.n_pk as usize {
            bail!("Version index {} out of bounds, n_pk={}", i, self.n_pk);
        }
        // In delete_marks array, 0 means not deleted, non-0 means deleted
        Ok(self.delete_marks[i] != 0)
    }

    /// Search for newer versions within this Handle Block for integer PK.
    fn has_newer_version_int(&self, pk: i64, version: u64, max_version: u64) -> Result<bool> {
        // For integer PK, can directly use helper function
        has_newer_version(
            pk,
            version,
            max_version,
            self.n_pk as usize,
            |i| self.version_at(i),
            |i| self.int_pk_at(i),
        )
    }

    /// Search for newer versions within this Handle Block for common PK.
    fn has_newer_version_common(&self, pk: &[u8], version: u64, max_version: u64) -> Result<bool> {
        has_newer_version(
            pk,
            version,
            max_version,
            self.n_pk as usize,
            |i| self.version_at(i),
            |i| PkAt::<super::iter::CommonPk>::raw_pk_at(self, i),
        )
    }
}

pub struct DedicatedFilePkIterator<Info, Pk: PkType> {
    file: DedicatedFile<Info>,
    current_hblock: Option<Arc<HandleBlockAccessor>>,
    next_hblock: usize, // Index of current handle block
    next_pk: usize,     // Index within current block
    total_hblocks: usize,
    _marker: std::marker::PhantomData<Pk>,
}

impl PkAt<IntPk> for HandleBlockAccessor {
    fn raw_pk_at(&self, i: usize) -> Result<&[u8]> {
        #[cfg(debug_assertions)]
        {
            if !self.is_pk_int {
                bail!("HandleBlockAccessor PK type mismatch: expected int PK");
            }
        }

        if i >= self.n_pk as usize {
            bail!("PK index {} out of bounds, n_pk={}", i, self.n_pk);
        }

        let start_offset = i * 8; // Each encoded i64 is exactly 8 bytes
        let end_offset = start_offset + 8;
        Ok(&self.pk_data[start_offset..end_offset])
    }
}

impl PkAt<CommonPk> for HandleBlockAccessor {
    fn raw_pk_at(&self, i: usize) -> Result<&[u8]> {
        #[cfg(debug_assertions)]
        {
            if self.is_pk_int {
                bail!("HandleBlockAccessor PK type mismatch: expected common PK");
            }
        }

        if i >= self.n_pk as usize {
            bail!("PK index {} out of bounds, n_pk={}", i, self.n_pk);
        }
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

        Ok(&self.pk_data[start_offset..end_offset])
    }
}

impl<Info, Pk: PkType> DedicatedFilePkIterator<Info, Pk> {
    pub fn new(ded_file: DedicatedFile<Info>) -> Result<Self> {
        if ded_file.is_pk_int() != Pk::IS_INT {
            bail!(
                "DedicatedFile PK type mismatch: iterator_pk_type={}",
                Pk::NAME,
            );
        }

        let hblock_index = ded_file.get_handle_index_block()?;
        let total_hblocks = hblock_index.handle_block_start_key.len();

        Ok(Self {
            file: ded_file,
            current_hblock: None,
            next_hblock: 0,
            next_pk: 0,
            total_hblocks,
            _marker: std::marker::PhantomData,
        })
    }
}

impl<Info: Send + Sync, Pk: PkType> OrderedPkIterator for DedicatedFilePkIterator<Info, Pk>
where
    HandleBlockAccessor: PkAt<Pk>,
{
    async fn next(&mut self) -> Result<Option<(&[u8], u64, u8)>> {
        loop {
            // Check if we need to load a new block
            let need_new_hblock = match &self.current_hblock {
                None => true,
                Some(hblock) => self.next_pk >= hblock.n_pk as usize,
            };

            if need_new_hblock {
                // Check if we have more blocks to load
                if self.next_hblock >= self.total_hblocks {
                    return Ok(None);
                }

                // Load next handle block
                let block_accessor = self
                    .file
                    .get_handle_block_accessor(self.next_hblock)
                    .await?;

                self.current_hblock = Some(block_accessor);
                self.next_hblock += 1;
                self.next_pk = 0;
                // Continue to try getting item from new block
            } else {
                // Get next item from current block
                let handle_block = self.current_hblock.as_ref().unwrap();
                let version = handle_block.versions[self.next_pk];
                let is_deleted = handle_block.delete_marks[self.next_pk];
                let pk_bytes = handle_block.raw_pk_at(self.next_pk)?;

                self.next_pk += 1;
                return Ok(Some((pk_bytes, version, is_deleted)));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use codec::number::NumberCodec;

    use super::*;
    use crate::table::fts::{DedicatedFileBuilder, DedicatedFileBuilderOptions};

    #[tokio::test]
    async fn test_int_pk_iterator() -> Result<()> {
        // Create test data with int PKs in sorted order
        let mut buffer = Vec::new();
        let mut builder = DedicatedFileBuilder::new(
            &mut buffer,
            DedicatedFileBuilderOptions::default(),
            1,
            true, // int handle
            b"lp_test",
        )?;

        // Add int PKs with multiple versions
        builder.add_pk_int(1, 100, false)?; // pk=1, version=100, not deleted
        builder.add_pk_int(1, 50, true)?; // pk=1, version=50, deleted (older version)
        builder.add_pk_int(3, 200, false)?; // pk=3, version=200, not deleted
        builder.add_pk_int(5, 300, true)?; // pk=5, version=300, deleted

        let tantivy_files = BTreeMap::new();
        builder.finish(tantivy_files)?;

        let (_g, dedicated_file) = DedicatedFile::from_buffer(&buffer).await?;

        // Test the iterator
        let mut iter = dedicated_file.int_pk_iter()?;

        // First entry: pk=1, version=100, not deleted
        let (pk_bytes, version, is_deleted) = iter.next().await?.unwrap();
        assert_eq!(pk_bytes.len(), 8); // Encoded i64 is 8 bytes
        assert_eq!(version, 100);
        assert_eq!(is_deleted, 0);

        // Decode the PK bytes to verify
        let decoded_pk = NumberCodec::decode_i64(pk_bytes);
        assert_eq!(decoded_pk, 1);

        // Second entry: pk=1, version=50, deleted
        let (pk_bytes, version, is_deleted) = iter.next().await?.unwrap();
        assert_eq!(pk_bytes.len(), 8);
        assert_eq!(version, 50);
        assert_eq!(is_deleted, 1);
        let decoded_pk = NumberCodec::decode_i64(pk_bytes);
        assert_eq!(decoded_pk, 1);

        // Third entry: pk=3, version=200, not deleted
        let (pk_bytes, version, is_deleted) = iter.next().await?.unwrap();
        assert_eq!(pk_bytes.len(), 8);
        assert_eq!(version, 200);
        assert_eq!(is_deleted, 0);
        let decoded_pk = NumberCodec::decode_i64(pk_bytes);
        assert_eq!(decoded_pk, 3);

        // Fourth entry: pk=5, version=300, deleted
        let (pk_bytes, version, is_deleted) = iter.next().await?.unwrap();
        assert_eq!(pk_bytes.len(), 8);
        assert_eq!(version, 300);
        assert_eq!(is_deleted, 1);
        let decoded_pk = NumberCodec::decode_i64(pk_bytes);
        assert_eq!(decoded_pk, 5);

        // Iterator should be exhausted
        assert!(iter.next().await?.is_none());

        Ok(())
    }

    #[tokio::test]
    async fn test_common_pk_iterator() -> Result<()> {
        // Create test data with common PKs in sorted order
        let mut buffer = Vec::new();
        let mut builder = DedicatedFileBuilder::new(
            &mut buffer,
            DedicatedFileBuilderOptions::default(),
            1,
            false, // common handle
            b"lp_common",
        )?;

        // Add common PKs with multiple versions
        builder.add_pk_common(b"key_a", 100, false)?; // pk="key_a", version=100, not deleted
        builder.add_pk_common(b"key_a", 50, true)?; // pk="key_a", version=50, deleted (older version)
        builder.add_pk_common(b"key_b", 200, false)?; // pk="key_b", version=200, not deleted
        builder.add_pk_common(b"key_c", 300, true)?; // pk="key_c", version=300, deleted

        let tantivy_files = BTreeMap::new();
        builder.finish(tantivy_files)?;

        let (_g, dedicated_file) = DedicatedFile::from_buffer(&buffer).await?;

        // Test the iterator
        let mut iter = dedicated_file.common_pk_iter()?;

        // First entry: pk="key_a", version=100, not deleted
        let (pk_bytes, version, is_deleted) = iter.next().await?.unwrap();
        assert_eq!(pk_bytes, b"key_a");
        assert_eq!(version, 100);
        assert_eq!(is_deleted, 0);

        // Second entry: pk="key_a", version=50, deleted
        let (pk_bytes, version, is_deleted) = iter.next().await?.unwrap();
        assert_eq!(pk_bytes, b"key_a");
        assert_eq!(version, 50);
        assert_eq!(is_deleted, 1);

        // Third entry: pk="key_b", version=200, not deleted
        let (pk_bytes, version, is_deleted) = iter.next().await?.unwrap();
        assert_eq!(pk_bytes, b"key_b");
        assert_eq!(version, 200);
        assert_eq!(is_deleted, 0);

        // Fourth entry: pk="key_c", version=300, deleted
        let (pk_bytes, version, is_deleted) = iter.next().await?.unwrap();
        assert_eq!(pk_bytes, b"key_c");
        assert_eq!(version, 300);
        assert_eq!(is_deleted, 1);

        // Iterator should be exhausted
        assert!(iter.next().await?.is_none());

        Ok(())
    }

    #[tokio::test]
    async fn test_multi_handle_block_iterator() -> Result<()> {
        // Create test data that will span multiple handle blocks
        let mut buffer = Vec::new();
        let mut options = DedicatedFileBuilderOptions::default();
        options.handle_block_size = 100; // Very small block size to force multiple blocks

        let mut builder = DedicatedFileBuilder::new(
            &mut buffer,
            options,
            1,
            true, // int handle
            b"lp_multi_block",
        )?;

        // Add multiple PKs that will be split across blocks
        for i in 1..10 {
            builder.add_pk_int(i * 10, (i * 100) as u64, false)?; // pk=10,20,30..., version=100,200,300...
            builder.add_pk_int(i * 10, (i * 50) as u64, true)?; // pk=10,20,30..., version=50,100,150... (older versions)
        }

        let tantivy_files = BTreeMap::new();
        builder.finish(tantivy_files)?;

        let (_g, dedicated_file) = DedicatedFile::from_buffer(&buffer).await?;

        // Test the iterator
        let mut iter = dedicated_file.int_pk_iter()?;
        let mut pk_count = 0;
        let mut last_decoded_pk = 0i64;

        while let Some((pk_bytes, version, _is_deleted)) = iter.next().await? {
            // Decode the PK bytes
            let decoded_pk = NumberCodec::decode_i64(pk_bytes);

            // Verify PKs are in ascending order
            assert!(decoded_pk >= last_decoded_pk);

            // If same PK, verify versions are in descending order
            if decoded_pk == last_decoded_pk {
                // This should be the older version
                assert!(version < (decoded_pk / 10 * 100) as u64);
            }

            last_decoded_pk = decoded_pk;
            pk_count += 1;
        }

        // Verify we got all entries (9 PKs * 2 versions each = 18 total)
        assert_eq!(pk_count, 18);

        Ok(())
    }
}
