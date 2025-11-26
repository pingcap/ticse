// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use anyhow::{bail, Result};
use bytes::Bytes;
use kvenginepb::fts as ftspb;
use xorf::Filter;

use super::{EPackedFileLp, PackedFile, PackedFileDataBlockAccessor, PackedFileLp};
use crate::table::fts::iter::*;

// ============= PK Iterators =============

impl EncodedPkAt<IntPk> for PackedFileLp<IntPk> {
    #[inline]
    fn encoded_pk_at(&self, i: usize) -> Result<Bytes> {
        let start_offset = i * 8; // Each encoded i64 is exactly 8 bytes
        let end_offset = start_offset + 8;
        Ok(self.0.pk_data.slice(start_offset..end_offset))
    }
}

impl EncodedPkAt<CommonPk> for PackedFileLp<CommonPk> {
    #[inline]
    fn encoded_pk_at(&self, i: usize) -> Result<Bytes> {
        let start_offset = self.0.unsafe_pk_common_offsets[i] as usize;
        let end_offset = self.0.unsafe_pk_common_offsets[i + 1] as usize;
        if start_offset > end_offset || end_offset > self.0.pk_data.len() {
            bail!(
                "Invalid PK offsets: start={}, end={}, pk_data_len={}",
                start_offset,
                end_offset,
                self.0.pk_data.len()
            );
        }
        Ok(self.0.pk_data.slice(start_offset..end_offset))
    }
}

impl<Pk: PkType> PkReader<Pk> for PackedFileLp<Pk>
where
    PackedFileLp<Pk>: EncodedPkAt<Pk>,
{
    type Iterator = PackedFileLpPkIterator<Pk>;

    #[inline]
    async fn has_newer_version(
        &self,
        pk_encoded: &[u8],
        version: u64,
        max_version: u64,
    ) -> Result<bool> {
        let key_hash = farmhash::fingerprint64(pk_encoded);
        if !self.0.pk_filter.contains(&key_hash) {
            return Ok(false);
        }
        has_newer_version(
            pk_encoded,
            version,
            max_version,
            self.0.props.get_n_pk() as usize,
            |i| Ok(self.version_at(i)),
            |i| self.encoded_pk_at(i),
        )
    }

    #[inline]
    fn pk_iter(&self) -> Result<Self::Iterator> {
        Ok(PackedFileLpPkIterator::<Pk> {
            lp: self.clone(),
            current_index: 0,
        })
    }
}

/// Iterator implementation for PackedFileLp that returns sorted primary keys,
/// using a function parameter for maximum efficiency
pub struct PackedFileLpPkIterator<Pk: PkType> {
    lp: PackedFileLp<Pk>,
    current_index: usize,
}

impl<Pk: PkType> OrderedPkIterator for PackedFileLpPkIterator<Pk>
where
    PackedFileLp<Pk>: EncodedPkAt<Pk>,
{
    async fn next(&mut self) -> Result<Option<(Bytes, u64, u8)>> {
        if self.current_index >= self.lp.props().get_n_pk() as usize {
            return Ok(None);
        }
        let version = self.lp.version_at(self.current_index);
        let is_deleted = self.lp.is_deleted_at(self.current_index);
        let pk_bytes = self.lp.encoded_pk_at(self.current_index)?;
        self.current_index += 1;
        Ok(Some((pk_bytes, version, is_deleted)))
    }
}

// ============= LP Iterators =============

/// Iterator for iterating over all logical partitions in a PackedFile.
/// Logical partitions are yielded in sorted order by LP key.
pub struct PackedFileLpIterator<Info> {
    packed_file: PackedFile<Info>,
    index_block: std::sync::Arc<ftspb::PackedFileIndexBlock>,
    current_data_block_idx: usize,
    current_entry_idx: usize,
    current_data_block: Option<PackedFileDataBlockAccessor>,
}

impl<Info> PackedFileLpIterator<Info> {
    /// Returns the next logical partition, or None if iteration is complete.
    pub async fn next_lp(&mut self) -> Result<Option<EPackedFileLp>> {
        loop {
            // If no current data block loaded, try to load the next one
            if self.current_data_block.is_none() {
                // Check if we've exhausted all data blocks
                if self.current_data_block_idx >= self.index_block.data_block_start_keys.len() {
                    return Ok(None);
                }
                let data_block = self
                    .packed_file
                    .load_data_block_at(self.current_data_block_idx, &self.index_block)
                    .await?;
                self.current_data_block = Some(data_block);
                self.current_entry_idx = 0;
            }

            let data_block = self.current_data_block.as_ref().unwrap();
            // Check if we have exhausted all entries (lps) in the current data block
            if self.current_entry_idx < data_block.n_entries as usize {
                let lp = data_block.lp_at(self.current_entry_idx)?;
                self.current_entry_idx += 1;
                return Ok(Some(lp));
            }

            // Current data block exhausted, move to next
            self.current_data_block = None;
            self.current_data_block_idx += 1;
        }
    }
}

impl<Info> PackedFile<Info> {
    /// Creates an iterator over all logical partitions in this PackedFile.
    /// Logical partitions are returned in sorted order by LP key.
    pub fn lp_iter(&self) -> Result<PackedFileLpIterator<Info>>
    where
        Info: Clone,
    {
        let index_block = self.get_index_block()?;
        Ok(PackedFileLpIterator {
            packed_file: self.clone(),
            index_block,
            current_data_block_idx: 0,
            current_entry_idx: 0,
            current_data_block: None,
        })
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
        builder.start_lp(1, 0, true, b"lp_test")?;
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

        // Test the iterator - extract IntPk variant
        let lp = lp.as_int_lp().unwrap();
        let mut iter = lp.pk_iter()?;

        // First entry: pk=1, version=100, not deleted
        let (pk_bytes, version, is_deleted) = iter.next().await.unwrap().unwrap();
        assert_eq!(pk_bytes.len(), 8); // Encoded i64 is 8 bytes
        assert_eq!(version, 100);
        assert_eq!(is_deleted, 0);

        // Decode the PK bytes to verify
        let decoded_pk = NumberCodec::decode_i64(pk_bytes.as_ref());
        assert_eq!(decoded_pk, 1);

        // Second entry: pk=1, version=50, deleted
        let (pk_bytes, version, is_deleted) = iter.next().await.unwrap().unwrap();
        assert_eq!(pk_bytes.len(), 8);
        assert_eq!(version, 50);
        assert_eq!(is_deleted, 1);
        let decoded_pk = NumberCodec::decode_i64(pk_bytes.as_ref());
        assert_eq!(decoded_pk, 1);

        // Third entry: pk=3, version=200, not deleted
        let (pk_bytes, version, is_deleted) = iter.next().await.unwrap().unwrap();
        assert_eq!(pk_bytes.len(), 8);
        assert_eq!(version, 200);
        assert_eq!(is_deleted, 0);
        let decoded_pk = NumberCodec::decode_i64(pk_bytes.as_ref());
        assert_eq!(decoded_pk, 3);

        // Fourth entry: pk=5, version=300, deleted
        let (pk_bytes, version, is_deleted) = iter.next().await.unwrap().unwrap();
        assert_eq!(pk_bytes.len(), 8);
        assert_eq!(version, 300);
        assert_eq!(is_deleted, 1);
        let decoded_pk = NumberCodec::decode_i64(pk_bytes.as_ref());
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
        builder.start_lp(1, 0, false, b"lp_common")?;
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

        // Test the iterator - extract CommonPk variant
        let lp = lp.as_common_lp().unwrap();
        let mut iter = lp.pk_iter()?;

        // First entry: pk="key_a", version=100, not deleted
        let (pk_bytes, version, is_deleted) = iter.next().await.unwrap().unwrap();
        assert_eq!(pk_bytes.as_ref(), b"key_a");
        assert_eq!(version, 100);
        assert_eq!(is_deleted, 0);

        // Second entry: pk="key_a", version=50, deleted
        let (pk_bytes, version, is_deleted) = iter.next().await.unwrap().unwrap();
        assert_eq!(pk_bytes.as_ref(), b"key_a");
        assert_eq!(version, 50);
        assert_eq!(is_deleted, 1);

        // Third entry: pk="key_b", version=200, not deleted
        let (pk_bytes, version, is_deleted) = iter.next().await.unwrap().unwrap();
        assert_eq!(pk_bytes.as_ref(), b"key_b");
        assert_eq!(version, 200);
        assert_eq!(is_deleted, 0);

        // Fourth entry: pk="key_c", version=300, deleted
        let (pk_bytes, version, is_deleted) = iter.next().await.unwrap().unwrap();
        assert_eq!(pk_bytes.as_ref(), b"key_c");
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
        builder.start_lp(1, 0, true, b"lp_single")?;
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
        let lp = lp.as_int_lp().unwrap();
        let mut iter = lp.pk_iter()?;

        let (pk_bytes, version, is_deleted) = iter.next().await.unwrap().unwrap();
        assert_eq!(pk_bytes.len(), 8);
        assert_eq!(version, 100);
        assert_eq!(is_deleted, 0);

        // Iterator should be exhausted
        assert!(iter.next().await.unwrap().is_none());

        Ok(())
    }

    #[tokio::test]
    async fn test_lp_iterator_multiple_blocks() -> Result<()> {
        use crate::table::fts::compact::lp_key;

        // Force small block size to create multiple data blocks
        let options = PackedFileBuilderOptions {
            block_size: 1,
            checksum_type: ChecksumType::Crc32c,
        };

        let mut buffer = Vec::new();
        let mut builder = PackedFileBuilder::new(Cursor::new(&mut buffer), options);

        // Create 3 LPs in sorted order
        let lp1 = lp_key(1, 1);
        builder.start_lp(1, 1, true, &lp1)?;
        builder.add_pk_int(10, 100, false)?;
        builder.set_tantivy_index(b"tantivy_1")?;
        builder.finish_lp()?;

        let lp2 = lp_key(1, 2);
        builder.start_lp(1, 2, true, &lp2)?;
        builder.add_pk_int(20, 200, false)?;
        builder.set_tantivy_index(b"tantivy_2")?;
        builder.finish_lp()?;

        let lp3 = lp_key(2, 1);
        builder.start_lp(2, 1, true, &lp3)?;
        builder.add_pk_int(30, 300, false)?;
        builder.set_tantivy_index(b"tantivy_3")?;
        builder.finish_lp()?;

        builder.finish()?;

        let (_g, packed_file) = PackedFile::from_buffer(&buffer).await?;
        let mut iter = packed_file.lp_iter()?;

        // First LP
        let lp = iter.next_lp().await?.unwrap();
        let lp = lp.as_int_lp().unwrap();
        assert_eq!(lp.lp_key().as_ref(), &lp1);
        assert_eq!(lp.props().get_n_pk(), 1);

        // Second LP
        let lp = iter.next_lp().await?.unwrap();
        let lp = lp.as_int_lp().unwrap();
        assert_eq!(lp.lp_key().as_ref(), &lp2);
        assert_eq!(lp.props().get_n_pk(), 1);

        // Third LP
        let lp = iter.next_lp().await?.unwrap();
        let lp = lp.as_int_lp().unwrap();
        assert_eq!(lp.lp_key().as_ref(), &lp3);
        assert_eq!(lp.props().get_n_pk(), 1);

        // No more LPs
        assert!(iter.next_lp().await?.is_none());

        Ok(())
    }

    #[tokio::test]
    async fn test_lp_iterator_empty_file() -> Result<()> {
        let mut buffer = Vec::new();
        let builder = PackedFileBuilder::new(
            Cursor::new(&mut buffer),
            PackedFileBuilderOptions::default(),
        );
        builder.finish()?;

        let (_g, packed_file) = PackedFile::from_buffer(&buffer).await?;
        let mut iter = packed_file.lp_iter()?;

        // Should return None immediately for empty file
        assert!(iter.next_lp().await?.is_none());

        Ok(())
    }

    #[tokio::test]
    async fn test_lp_iterator_single_lp() -> Result<()> {
        use crate::table::fts::compact::lp_key;

        let mut buffer = Vec::new();
        let mut builder = PackedFileBuilder::new(
            Cursor::new(&mut buffer),
            PackedFileBuilderOptions::default(),
        );

        let lp1 = lp_key(5, 10);
        builder.start_lp(5, 0, false, &lp1)?;
        builder.add_pk_common(b"key_a", 100, false)?;
        builder.add_pk_common(b"key_b", 99, true)?;
        builder.set_tantivy_index(b"test_index")?;
        builder.finish_lp()?;

        builder.finish()?;

        let (_g, packed_file) = PackedFile::from_buffer(&buffer).await?;
        let mut iter = packed_file.lp_iter()?;

        // First LP (CommonPk variant)
        let lp = iter.next_lp().await?.unwrap();
        let lp = lp.as_common_lp().unwrap();
        assert_eq!(lp.lp_key().as_ref(), &lp1);
        assert_eq!(lp.props().get_n_pk(), 2);

        // No more LPs
        assert!(iter.next_lp().await?.is_none());

        Ok(())
    }
}
