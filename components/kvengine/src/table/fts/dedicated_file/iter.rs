// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use anyhow::Result;
use kvenginepb::fts as ftspb;

use super::{DedicatedFile, HandleBlockAccessor};
use crate::table::fts::SortedPkIterator;

/// Main PK iterator for DedicatedFile that iterates across all handle blocks
pub struct DedicatedFilePkIterator<Info: Clone> {
    current_handle_block: Option<Arc<HandleBlockAccessor>>,
    current_handle_block_it: HandleBlockIterator<Info>,
    current_handle_block_pk_iter: Option<HandleBlockAccessorPkIterator>,
    is_finished: bool,
    is_int_handle: bool,

    pk_buffer: Vec<u8>,
}

impl<Info: Clone> DedicatedFilePkIterator<Info> {
    pub async fn new(dedicated_file: DedicatedFile<Info>) -> Result<Self> {
        let is_int_handle = dedicated_file.props().get_is_int_handle();
        let current_handle_block_it = dedicated_file.handle_block_iter()?;

        // Pre-allocate buffer with optimized capacity.
        let initial_capacity = if is_int_handle { 8 } else { 32 };
        let pk_buffer = Vec::with_capacity(initial_capacity);

        Ok(Self {
            current_handle_block: None,
            current_handle_block_it,
            current_handle_block_pk_iter: None,
            is_finished: false,
            is_int_handle,
            pk_buffer,
        })
    }

    /// Get the next (pk_bytes, version, is_deleted) tuple
    pub async fn next_item(&mut self) -> Result<Option<(&[u8], u64, u8)>> {
        loop {
            if self.is_finished {
                return Ok(None);
            }

            // Try to get next item from current iterator
            if let Some(ref mut pk_iter) = self.current_handle_block_pk_iter {
                if let Some((pk_bytes, version, is_deleted)) = pk_iter.next() {
                    // Use async-safe buffer approach: copy to internal buffer, return slice
                    // reference
                    self.pk_buffer.clear();
                    self.pk_buffer.extend_from_slice(pk_bytes);
                    return Ok(Some((&self.pk_buffer, version, is_deleted)));
                }
                // Current iterator exhausted, clear it
                self.current_handle_block_pk_iter = None;
            }

            // Load next handle block and create new iterator
            match self.current_handle_block_it.next().await? {
                Some(next_handle_block) => {
                    self.current_handle_block = Some(next_handle_block.clone());

                    // Create new PK iterator for this handle block
                    let pk_iter =
                        HandleBlockAccessor::pk_iter(next_handle_block, self.is_int_handle);

                    self.current_handle_block_pk_iter = Some(pk_iter);
                    // Continue loop to get first item from new iterator
                }
                None => {
                    self.is_finished = true;
                    return Ok(None);
                }
            }
        }
    }
}

// Implementation of AsyncSortedPkIterator for DedicatedFilePkIterator
impl<Info: Send + Sync + Clone> crate::table::fts::AsyncSortedPkIterator
    for DedicatedFilePkIterator<Info>
{
    fn next(
        &mut self,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<(&[u8], u64, u8)>>> + Send {
        self.next_item()
    }
}

/// Iterator for handle blocks in a DedicatedFile
pub struct HandleBlockIterator<Info: Clone> {
    dedicated_file: DedicatedFile<Info>, /* DedicatedFile is just Arc<DedicatedFileCore>, so
                                          * clone is cheap */
    handle_index_block: Arc<ftspb::DedicatedFileHandleIndexBlock>,
    current_block_index: usize,
    is_int_handle: bool,
}

impl<Info: Clone> HandleBlockIterator<Info> {
    pub fn new(dedicated_file: DedicatedFile<Info>) -> Result<Self> {
        let handle_index_block = dedicated_file.get_handle_index_block()?;
        let is_int_handle = dedicated_file.props().get_is_int_handle();

        Ok(Self {
            dedicated_file,
            handle_index_block,
            current_block_index: 0,
            is_int_handle,
        })
    }

    /// Get the next handle block accessor
    pub async fn next(&mut self) -> Result<Option<Arc<HandleBlockAccessor>>> {
        if self.current_block_index >= self.handle_index_block.handle_block_start_key.len() {
            return Ok(None);
        }

        let block_accessor = self
            .dedicated_file
            .get_handle_block_accessor(
                self.current_block_index,
                &self.handle_index_block,
                self.is_int_handle,
            )
            .await?;

        self.current_block_index += 1;
        Ok(Some(block_accessor))
    }
}

/// Iterator implementation for HandleBlockAccessor that returns sorted primary
/// keys
pub struct HandleBlockAccessorPkIterator {
    accessor: Arc<HandleBlockAccessor>,
    current_index: usize,
    is_int_handle: bool,
}

impl HandleBlockAccessorPkIterator {
    pub fn new(accessor: Arc<HandleBlockAccessor>, is_int_handle: bool) -> Self {
        Self {
            accessor,
            current_index: 0,
            is_int_handle,
        }
    }
}

impl SortedPkIterator for HandleBlockAccessorPkIterator {
    fn next(&mut self) -> Option<(&[u8], u64, u8)> {
        if self.current_index >= self.accessor.n_pk as usize {
            return None;
        }

        let version = self.accessor.versions[self.current_index];
        let is_deleted = self.accessor.delete_marks[self.current_index];

        let pk_bytes = if self.is_int_handle {
            // For int PK, extract 8 bytes from encoded data - return direct slice
            let start_offset = self.current_index * 8;
            let end_offset = start_offset + 8;
            &self.accessor.pk_data.as_ref()[start_offset..end_offset]
        } else {
            // For common PK, use offsets to get the slice
            let start_offset = self.accessor.pk_common_offsets[self.current_index] as usize;
            let end_offset = self.accessor.pk_common_offsets[self.current_index + 1] as usize;
            &self.accessor.pk_data.as_ref()[start_offset..end_offset]
        };

        self.current_index += 1;
        Some((pk_bytes, version, is_deleted))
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
        let mut iter = dedicated_file.pk_iter().await?;

        // First entry: pk=1, version=100, not deleted
        let (pk_bytes, version, is_deleted) = iter.next_item().await?.unwrap();
        assert_eq!(pk_bytes.len(), 8); // Encoded i64 is 8 bytes
        assert_eq!(version, 100);
        assert_eq!(is_deleted, 0);

        // Decode the PK bytes to verify
        let decoded_pk = NumberCodec::decode_i64(pk_bytes);
        assert_eq!(decoded_pk, 1);

        // Second entry: pk=1, version=50, deleted
        let (pk_bytes, version, is_deleted) = iter.next_item().await?.unwrap();
        assert_eq!(pk_bytes.len(), 8);
        assert_eq!(version, 50);
        assert_eq!(is_deleted, 1);
        let decoded_pk = NumberCodec::decode_i64(pk_bytes);
        assert_eq!(decoded_pk, 1);

        // Third entry: pk=3, version=200, not deleted
        let (pk_bytes, version, is_deleted) = iter.next_item().await?.unwrap();
        assert_eq!(pk_bytes.len(), 8);
        assert_eq!(version, 200);
        assert_eq!(is_deleted, 0);
        let decoded_pk = NumberCodec::decode_i64(pk_bytes);
        assert_eq!(decoded_pk, 3);

        // Fourth entry: pk=5, version=300, deleted
        let (pk_bytes, version, is_deleted) = iter.next_item().await?.unwrap();
        assert_eq!(pk_bytes.len(), 8);
        assert_eq!(version, 300);
        assert_eq!(is_deleted, 1);
        let decoded_pk = NumberCodec::decode_i64(pk_bytes);
        assert_eq!(decoded_pk, 5);

        // Iterator should be exhausted
        assert!(iter.next_item().await?.is_none());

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
        let mut iter = dedicated_file.pk_iter().await?;

        // First entry: pk="key_a", version=100, not deleted
        let (pk_bytes, version, is_deleted) = iter.next_item().await?.unwrap();
        assert_eq!(pk_bytes, b"key_a");
        assert_eq!(version, 100);
        assert_eq!(is_deleted, 0);

        // Second entry: pk="key_a", version=50, deleted
        let (pk_bytes, version, is_deleted) = iter.next_item().await?.unwrap();
        assert_eq!(pk_bytes, b"key_a");
        assert_eq!(version, 50);
        assert_eq!(is_deleted, 1);

        // Third entry: pk="key_b", version=200, not deleted
        let (pk_bytes, version, is_deleted) = iter.next_item().await?.unwrap();
        assert_eq!(pk_bytes, b"key_b");
        assert_eq!(version, 200);
        assert_eq!(is_deleted, 0);

        // Fourth entry: pk="key_c", version=300, deleted
        let (pk_bytes, version, is_deleted) = iter.next_item().await?.unwrap();
        assert_eq!(pk_bytes, b"key_c");
        assert_eq!(version, 300);
        assert_eq!(is_deleted, 1);

        // Iterator should be exhausted
        assert!(iter.next_item().await?.is_none());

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
        let mut iter = dedicated_file.pk_iter().await?;
        let mut pk_count = 0;
        let mut last_decoded_pk = 0i64;

        while let Some((pk_bytes, version, _is_deleted)) = iter.next_item().await? {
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
