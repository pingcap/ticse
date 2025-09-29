// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use anyhow::{anyhow, bail, Result};
use xorf::Filter;

use super::PackedFileLp;
use crate::table::fts::iter::*;

impl PackedFileLp {
    /// Creates an iterator over integer primary keys in this Logical Partition.
    /// The iterator returns (pk_bytes, version, is_deleted) tuples.
    /// pk_bytes is in memory comparable format (8 bytes).
    /// The PKs are already sorted by ascending PK and descending version for
    /// same PK.
    pub fn int_pk_iter(&self) -> Result<PackedFileLpPkIterator<IntPk>> {
        PackedFileLpPkIterator::<IntPk>::new(self.clone())
    }

    /// Creates an iterator over common (non-integer) primary keys in this
    /// Logical Partition. The iterator returns (pk_bytes, version, is_deleted)
    /// tuples. pk_bytes contains the actual PK bytes.
    /// The PKs are already sorted by ascending PK and descending version for
    /// same PK.
    pub fn common_pk_iter(&self) -> Result<PackedFileLpPkIterator<CommonPk>> {
        PackedFileLpPkIterator::<CommonPk>::new(self.clone())
    }

    fn int_pk_at(&self, i: usize) -> Result<i64> {
        let pk_bytes = PkAt::<IntPk>::raw_pk_at(self, i)?;
        Ok(codec::number::NumberCodec::decode_i64(pk_bytes))
    }

    /// Check if this file stores the specified PK with its version > given
    /// version and its version <= max_version. This is used for MVCC check.
    pub fn has_newer_version_int(&self, pk: i64, version: u64, max_version: u64) -> Result<bool> {
        if !self.is_pk_int() {
            bail!("Logical partition is common PK");
        }
        if !self.0.pk_filter.contains(&(pk as u64)) {
            return Ok(false);
        }
        has_newer_version(
            pk,
            version,
            max_version,
            self.0.n_pk as usize,
            |i| Ok(self.0.versions[i]),
            |i| self.int_pk_at(i),
        )
    }

    /// Check if this file stores the specified PK with its version > given
    /// version and its version <= max_version. This is used for MVCC check.
    pub fn has_newer_version_common(
        &self,
        pk: &[u8],
        version: u64,
        max_version: u64,
    ) -> Result<bool> {
        if self.is_pk_int() {
            bail!("Logical partition is int PK");
        }
        let key_hash = farmhash::fingerprint64(pk);
        if !self.0.pk_filter.contains(&key_hash) {
            return Ok(false);
        }
        has_newer_version(
            pk,
            version,
            max_version,
            self.0.n_pk as usize,
            |i| Ok(self.0.versions[i]),
            |i| PkAt::<CommonPk>::raw_pk_at(self, i),
        )
    }
}

/// Iterator implementation for PackedFileLp that returns sorted primary keys,
/// using a function parameter for maximum efficiency
pub struct PackedFileLpPkIterator<Pk: PkType> {
    lp: PackedFileLp,
    current_index: usize,
    _marker: std::marker::PhantomData<Pk>,
}

impl PkAt<IntPk> for PackedFileLp {
    fn raw_pk_at(&self, i: usize) -> Result<&[u8]> {
        #[cfg(debug_assertions)]
        {
            if !self.is_pk_int() {
                bail!("HandleBlockAccessor PK type mismatch: expected int PK");
            }
        }

        if i >= self.0.n_pk as usize {
            bail!("PK index {} out of bounds, n_pk={}", i, self.0.n_pk);
        }
        let start_offset = i * 8; // Each encoded i64 is exactly 8 bytes
        let end_offset = start_offset + 8;
        Ok(&self.0.pk_data[start_offset..end_offset])
    }
}

impl PkAt<CommonPk> for PackedFileLp {
    fn raw_pk_at(&self, i: usize) -> Result<&[u8]> {
        #[cfg(debug_assertions)]
        {
            if self.is_pk_int() {
                bail!("HandleBlockAccessor PK type mismatch: expected common PK");
            }
        }

        if i >= self.0.n_pk as usize {
            bail!("PK index {} out of bounds, n_pk={}", i, self.0.n_pk);
        }
        // Common PK: use offsets to get the slice
        let start_offset = self.0.pk_common_offsets[i] as usize;
        let end_offset = self.0.pk_common_offsets[i + 1] as usize;
        self.0
            .pk_data
            .as_ref()
            .get(start_offset..end_offset)
            .ok_or_else(|| {
                anyhow!(
                    "PK data out of bounds: start={}, end={}, pk_data_len={}",
                    start_offset,
                    end_offset,
                    self.0.pk_data.len()
                )
            })
    }
}

impl<Pk: PkType> PackedFileLpPkIterator<Pk> {
    pub fn new(lp: PackedFileLp) -> Result<Self> {
        if lp.is_pk_int() != Pk::IS_INT {
            bail!(
                "Logical partition PK type mismatch: iterator_pk_type={}",
                Pk::NAME,
            );
        }
        Ok(Self {
            lp,
            current_index: 0,
            _marker: std::marker::PhantomData,
        })
    }
}

impl<Pk: PkType> OrderedPkIterator for PackedFileLpPkIterator<Pk>
where
    PackedFileLp: PkAt<Pk>,
{
    async fn next(&mut self) -> Result<Option<(&[u8], u64, u8)>> {
        if self.current_index >= self.lp.n_keys() {
            return Ok(None);
        }
        let version = self.lp.0.versions[self.current_index];
        let is_deleted = self.lp.0.delete_marks[self.current_index];
        let pk_bytes = self.lp.raw_pk_at(self.current_index)?;
        self.current_index += 1;
        Ok(Some((pk_bytes, version, is_deleted)))
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use anyhow::Result;
    use codec::number::NumberCodec;

    use super::*;
    use crate::table::fts::packed_file::*;

    #[tokio::test]
    async fn test_int_pk_iterator() -> Result<()> {
        let mut buffer = Vec::new();
        let mut builder = PackedFileBuilder::new(
            Cursor::new(&mut buffer),
            PackedFileBuilderOptions::default(),
        );

        // Create test data with int PKs in sorted order
        builder.start_lp(1, true, b"lp_test")?;
        builder.add_pk_int(1, 100, false)?; // pk=1, version=100, not deleted
        builder.add_pk_int(1, 50, true)?; // pk=1, version=50, deleted (older version)
        builder.add_pk_int(3, 200, false)?; // pk=3, version=200, not deleted
        builder.add_pk_int(5, 300, true)?; // pk=5, version=300, deleted
        builder.set_tantivy_index(b"test_index")?;
        builder.finish_lp()?;

        builder.finish()?;

        let (_g, packed_file) = PackedFile::from_buffer(&buffer).await?;
        let lp = packed_file
            .get_logical_partition(b"lp_test")
            .await?
            .unwrap();

        // Test the iterator
        let mut iter = lp.int_pk_iter()?;

        // First entry: pk=1, version=100, not deleted
        let (pk_bytes, version, is_deleted) = iter.next().await.unwrap().unwrap();
        assert_eq!(pk_bytes.len(), 8); // Encoded i64 is 8 bytes
        assert_eq!(version, 100);
        assert_eq!(is_deleted, 0);

        // Decode the PK bytes to verify
        let decoded_pk = NumberCodec::decode_i64(pk_bytes);
        assert_eq!(decoded_pk, 1);

        // Second entry: pk=1, version=50, deleted
        let (pk_bytes, version, is_deleted) = iter.next().await.unwrap().unwrap();
        assert_eq!(pk_bytes.len(), 8);
        assert_eq!(version, 50);
        assert_eq!(is_deleted, 1);
        let decoded_pk = NumberCodec::decode_i64(pk_bytes);
        assert_eq!(decoded_pk, 1);

        // Third entry: pk=3, version=200, not deleted
        let (pk_bytes, version, is_deleted) = iter.next().await.unwrap().unwrap();
        assert_eq!(pk_bytes.len(), 8);
        assert_eq!(version, 200);
        assert_eq!(is_deleted, 0);
        let decoded_pk = NumberCodec::decode_i64(pk_bytes);
        assert_eq!(decoded_pk, 3);

        // Fourth entry: pk=5, version=300, deleted
        let (pk_bytes, version, is_deleted) = iter.next().await.unwrap().unwrap();
        assert_eq!(pk_bytes.len(), 8);
        assert_eq!(version, 300);
        assert_eq!(is_deleted, 1);
        let decoded_pk = NumberCodec::decode_i64(pk_bytes);
        assert_eq!(decoded_pk, 5);

        // Iterator should be exhausted
        assert!(iter.next().await.unwrap().is_none());

        Ok(())
    }

    #[tokio::test]
    async fn test_common_pk_iterator() -> Result<()> {
        let mut buffer = Vec::new();
        let mut builder = PackedFileBuilder::new(
            Cursor::new(&mut buffer),
            PackedFileBuilderOptions::default(),
        );

        // Create test data with common PKs in sorted order
        builder.start_lp(1, false, b"lp_common")?;
        builder.add_pk_common(b"key_a", 100, false)?; // pk="key_a", version=100, not deleted
        builder.add_pk_common(b"key_a", 50, true)?; // pk="key_a", version=50, deleted (older version)
        builder.add_pk_common(b"key_b", 200, false)?; // pk="key_b", version=200, not deleted
        builder.add_pk_common(b"key_c", 300, true)?; // pk="key_c", version=300, deleted
        builder.set_tantivy_index(b"test_common_index")?;
        builder.finish_lp()?;

        builder.finish()?;

        let (_g, packed_file) = PackedFile::from_buffer(&buffer).await?;
        let lp = packed_file
            .get_logical_partition(b"lp_common")
            .await?
            .unwrap();

        // Test the iterator
        let mut iter = lp.common_pk_iter()?;

        // First entry: pk="key_a", version=100, not deleted
        let (pk_bytes, version, is_deleted) = iter.next().await.unwrap().unwrap();
        assert_eq!(pk_bytes, b"key_a");
        assert_eq!(version, 100);
        assert_eq!(is_deleted, 0);

        // Second entry: pk="key_a", version=50, deleted
        let (pk_bytes, version, is_deleted) = iter.next().await.unwrap().unwrap();
        assert_eq!(pk_bytes, b"key_a");
        assert_eq!(version, 50);
        assert_eq!(is_deleted, 1);

        // Third entry: pk="key_b", version=200, not deleted
        let (pk_bytes, version, is_deleted) = iter.next().await.unwrap().unwrap();
        assert_eq!(pk_bytes, b"key_b");
        assert_eq!(version, 200);
        assert_eq!(is_deleted, 0);

        // Fourth entry: pk="key_c", version=300, deleted
        let (pk_bytes, version, is_deleted) = iter.next().await.unwrap().unwrap();
        assert_eq!(pk_bytes, b"key_c");
        assert_eq!(version, 300);
        assert_eq!(is_deleted, 1);

        // Iterator should be exhausted
        assert!(iter.next().await.unwrap().is_none());

        Ok(())
    }

    #[tokio::test]
    async fn test_empty_lp_iterator() -> Result<()> {
        let mut buffer = Vec::new();
        let mut builder = PackedFileBuilder::new(
            Cursor::new(&mut buffer),
            PackedFileBuilderOptions::default(),
        );

        // Create LP with single PK to avoid "must have at least one PK" error
        builder.start_lp(1, true, b"lp_single")?;
        builder.add_pk_int(42, 100, false)?;
        builder.set_tantivy_index(b"single_index")?;
        builder.finish_lp()?;

        builder.finish()?;

        let (_g, packed_file) = PackedFile::from_buffer(&buffer).await?;
        let lp = packed_file
            .get_logical_partition(b"lp_single")
            .await?
            .unwrap();

        // Test the iterator - should have one entry
        let mut iter = lp.int_pk_iter()?;

        let (pk_bytes, version, is_deleted) = iter.next().await.unwrap().unwrap();
        assert_eq!(pk_bytes.len(), 8);
        assert_eq!(version, 100);
        assert_eq!(is_deleted, 0);

        // Iterator should be exhausted
        assert!(iter.next().await.unwrap().is_none());

        assert!(lp.common_pk_iter().is_err());

        Ok(())
    }
}
