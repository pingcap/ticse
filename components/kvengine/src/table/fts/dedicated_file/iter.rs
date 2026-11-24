// Copyright 2026 PingCAP, Inc.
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

use std::sync::Arc;

use anyhow::{Result, anyhow, bail};
use bytes::Bytes;
use xorf::Filter;

use super::{DedicatedFile, HBlockAccessor};
use crate::table::fts::iter::*;

impl<Pk: PkType> PkReader<Pk> for DedicatedFile<Pk> {
    type Iterator = DedicatedFilePkIterator<Pk>;

    #[inline]
    fn pk_iter(&self) -> Result<Self::Iterator> {
        DedicatedFilePkIterator::<Pk>::new(self.clone())
    }

    async fn has_newer_version(
        &self,
        pk_encoded: &[u8],
        version: u64,
        max_version: u64,
    ) -> Result<bool> {
        // 1. First check file-level PK filter
        let pk_filter = self.get_pk_filter()?;
        let key_hash = farmhash::fingerprint64(pk_encoded);
        if !pk_filter.contains(&key_hash) {
            return Ok(false);
        }

        // 2. Find Handle Block that might contain this PK in Handle index block
        let block_idx = match self.find_hblock_offset(pk_encoded)? {
            Some(idx) => idx,
            None => return Ok(false),
        };

        // 3. Get Handle Block data and verify
        let accessor = self.cached_hblock_at(block_idx).await?;
        has_newer_version(
            pk_encoded,
            version,
            max_version,
            accessor.n_pk as usize,
            |i| Ok(accessor.version_at(i)),
            |i| Ok(accessor.encoded_pk_ref_at(i)),
        )
    }

    // Only tests in this workspace use this point lookup for DedicatedFile.
    // Indexed queries resolve hits through `for_each_visible_hit`.
    async fn async_at(&self, doc_id: usize, read_ts: u64) -> Result<Option<(Bytes, u64, u8)>> {
        let iblock = self.get_iblock()?;
        let (block_idx, local_doc_id) = Self::find_hblock_offset_docid(&iblock, doc_id)?;
        let accessor = self.cached_hblock_at(block_idx).await?;
        Ok(self
            .visible_at_in_block(&accessor, block_idx, doc_id, local_doc_id, read_ts)?
            .map(|(_, version)| (accessor.encoded_pk_at(local_doc_id), version, 0)))
    }
}

#[derive(Clone, Copy)]
pub(in crate::table::fts) struct HandlePosition {
    pub block_slot: usize,
    pub local_doc_id: usize,
}

impl<Pk: PkType> DedicatedFile<Pk> {
    /// Visits visible search hits in input order, with doc IDs in any order.
    ///
    /// Each handle block covers a contiguous doc ID range. Consecutive hits
    /// in the same range share one accessor lookup. Increasing doc IDs allow
    /// one lookup per block. Revisiting a block requires another lookup.
    ///
    /// If `visit` saves the supplied `HandlePosition` for later use, it must
    /// return `true`. The accessor is appended to `blocks` if any callback
    /// for that block returns `true`.
    /// Resolve retained positions only after this method returns `Ok(())`.
    ///
    /// # Errors
    ///
    /// On `Err`, discard both `blocks` and the hits collected by `visit`.
    /// A later hit in the same block can fail after `visit` retains a
    /// position and before the accessor is appended to `blocks`.
    pub(in crate::table::fts) async fn for_each_visible_hit(
        &self,
        hits: impl Iterator<Item = (DocId, f32)>,
        read_ts: u64,
        blocks: &mut Vec<Arc<HBlockAccessor<Pk>>>,
        mut visit: impl FnMut(DocId, f32, &[u8], u64, HandlePosition) -> bool,
    ) -> Result<()> {
        let mut hits = hits.peekable();
        if hits.peek().is_none() {
            return Ok(());
        }
        let iblock = self.get_iblock()?;
        let doc_ids = iblock.get_hblock_start_docid();

        while let Some((doc_id, score)) = hits.next() {
            let (block_idx, _) = Self::find_hblock_offset_docid(&iblock, doc_id as usize)?;
            let range = doc_ids[block_idx] as usize..doc_ids[block_idx + 1] as usize;
            let accessor = self.cached_hblock_at(block_idx).await?;
            let remaining = std::iter::from_fn(|| {
                hits.next_if(|(doc_id, _)| range.contains(&(*doc_id as usize)))
            });
            let block_slot = blocks.len();
            let mut keep_block = false;
            for (doc_id, score) in std::iter::once((doc_id, score)).chain(remaining) {
                let local_doc_id = doc_id as usize - range.start;
                if let Some((pk, version)) = self.visible_at_in_block(
                    &accessor,
                    block_idx,
                    doc_id as usize,
                    local_doc_id,
                    read_ts,
                )? {
                    keep_block |= visit(
                        doc_id,
                        score,
                        pk,
                        version,
                        HandlePosition {
                            block_slot,
                            local_doc_id,
                        },
                    );
                }
            }
            if keep_block {
                blocks.push(accessor);
            }
        }

        Ok(())
    }

    #[inline]
    fn visible_at_in_block<'a>(
        &self,
        accessor: &'a HBlockAccessor<Pk>,
        block_idx: usize,
        doc_id: usize,
        local_doc_id: usize,
        read_ts: u64,
    ) -> Result<Option<(&'a [u8], u64)>> {
        if local_doc_id >= accessor.n_pk as usize {
            bail!(
                "dedicated_file.async_at OOB: file_id={}, doc_id={}, block_idx={}, local_doc_id={}, block_n_pk={}",
                self.id(),
                doc_id,
                block_idx,
                local_doc_id,
                accessor.n_pk
            );
        }

        let version = accessor.version_at(local_doc_id);
        let is_deleted = accessor.is_deleted_at(local_doc_id);

        if version > read_ts || is_deleted != 0 {
            return Ok(None);
        }

        let pk = accessor.encoded_pk_ref_at(local_doc_id);
        // Handle block invariant (see DedicatedFileBuilder):
        // - PKs are added in ascending order.
        // - Versions of the same PK are added in descending order.
        // - A handle block is flushed only after all versions of the current PK have
        //   been added.
        //
        // Therefore, if there is a newer visible version for this PK, it must be
        // at `local_doc_id - 1` within the same handle block.
        if local_doc_id > 0 {
            let p_i = local_doc_id - 1;
            if accessor.version_at(p_i) <= read_ts && pk == accessor.encoded_pk_ref_at(p_i) {
                return Ok(None);
            }
        }

        Ok(Some((pk, version)))
    }
}

pub struct DedicatedFilePkIterator<Pk: PkType> {
    file: DedicatedFile<Pk>,
    current_hblock: Option<Arc<HBlockAccessor<Pk>>>,
    next_hblock: usize, // Index of current handle block
    next_pk: usize,     // Index within current block
    next_doc_id: DocId,
    total_hblocks: usize,
    _marker: std::marker::PhantomData<Pk>,
}

impl<Pk: PkType> DedicatedFilePkIterator<Pk> {
    #[inline]
    pub fn new(ded_file: DedicatedFile<Pk>) -> Result<Self> {
        let hblock_index = ded_file.get_iblock()?;
        let total_hblocks = hblock_index.hblock_start_key.len();

        Ok(Self {
            file: ded_file,
            current_hblock: None,
            next_hblock: 0,
            next_pk: 0,
            next_doc_id: 0,
            total_hblocks,
            _marker: std::marker::PhantomData,
        })
    }
}

impl<Pk: PkType> OrderedPkIterator for DedicatedFilePkIterator<Pk> {
    async fn next(&mut self) -> Result<Option<(DocId, Bytes, u64, u8)>> {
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
                let block_accessor = self.file.cached_hblock_at(self.next_hblock).await?;

                self.current_hblock = Some(block_accessor);
                self.next_hblock += 1;
                self.next_pk = 0;
                // Continue to try getting item from new block
            } else {
                // Get next item from current block
                let handle_block = self.current_hblock.as_ref().unwrap();
                let version = handle_block.version_at(self.next_pk);
                let is_deleted = handle_block.is_deleted_at(self.next_pk);
                let pk_bytes = handle_block.encoded_pk_at(self.next_pk);
                let doc_id = self.next_doc_id;

                self.next_pk += 1;
                self.next_doc_id = doc_id
                    .checked_add(1)
                    .ok_or_else(|| anyhow!("doc_id overflow"))?;
                return Ok(Some((doc_id, pk_bytes, version, is_deleted)));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use codec::number::NumberCodec;

    use super::*;
    use crate::table::fts::{
        DedicatedFileBuilder, DedicatedFileBuilderOptions, EDedicatedFile,
        dedicated_file::test::dummy_tantivy_dir,
    };

    #[tokio::test]
    async fn visible_hits_cross_blocks_and_keep_primary_keys_alive() -> Result<()> {
        let mut buffer = Vec::new();
        let options = DedicatedFileBuilderOptions {
            handle_block_size: 1,
            ..Default::default()
        };
        let mut builder: DedicatedFileBuilder<_, CommonPk> =
            DedicatedFileBuilder::new(&mut buffer, options, 1, 0, b"lp", 1)?;
        builder.add_pk(b"a", 100, true)?;
        builder.add_pk(b"a", 80, false)?;
        builder.add_pk(b"bb", 85, false)?;
        builder.add_pk(b"ccc", 90, false)?;
        builder.finish(&dummy_tantivy_dir())?;

        let mut positions = Vec::new();
        let mut blocks = Vec::new();
        {
            let file = DedicatedFile::from_buffer(&buffer)?;
            let file = file.as_common().unwrap();
            assert!(
                file.get_iblock()?.get_hblock_start_docid().len() >= 3,
                "expected at least two handle blocks and the terminal doc ID"
            );
            let candidates = [(0, 0.5), (1, 1.0), (3, 2.0)];
            let mut latest_doc_ids = Vec::new();
            file.for_each_visible_hit(
                candidates.iter().copied(),
                100,
                &mut blocks,
                |doc_id, _, _, _, _| {
                    latest_doc_ids.push(doc_id);
                    false
                },
            )
            .await?;
            assert_eq!(latest_doc_ids, vec![3]);
            assert!(blocks.is_empty());
            file.for_each_visible_hit(
                candidates.iter().copied(),
                90,
                &mut blocks,
                |doc_id, score, pk, version, pos| {
                    assert_eq!(pk, if doc_id == 1 { &b"a"[..] } else { &b"ccc"[..] });
                    positions.push((doc_id, score, pos, version));
                    true
                },
            )
            .await?;
            let error = file
                .for_each_visible_hit(
                    std::iter::once((4, 0.5)),
                    100,
                    &mut blocks,
                    |_, _, _, _, _| unreachable!(),
                )
                .await
                .unwrap_err();
            assert!(error.to_string().contains("Doc id 4 out of range"));
        }

        assert_eq!(blocks.len(), 2);
        let hits: Vec<_> = positions
            .into_iter()
            .map(|(doc_id, score, pos, version)| {
                let pk = blocks[pos.block_slot].encoded_pk_at(pos.local_doc_id);
                (doc_id, score, pk, version)
            })
            .collect();
        drop(blocks);
        assert_eq!(
            hits,
            vec![
                (1, 1.0, Bytes::from_static(b"a"), 80),
                (3, 2.0, Bytes::from_static(b"ccc"), 90),
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_int_pk_iterator() -> Result<()> {
        // Create test data with int PKs in sorted order
        let mut buffer = Vec::new();
        let mut builder: DedicatedFileBuilder<_, IntPk> = DedicatedFileBuilder::new(
            &mut buffer,
            DedicatedFileBuilderOptions::default(),
            1,
            0,
            b"lp_test",
            1,
        )?;

        // Add int PKs with multiple versions
        builder.add_pk(1, 100, false)?; // pk=1, version=100, not deleted
        builder.add_pk(1, 50, true)?; // pk=1, version=50, deleted (older version)
        builder.add_pk(3, 200, false)?; // pk=3, version=200, not deleted
        builder.add_pk(5, 300, true)?; // pk=5, version=300, deleted

        let _summary = builder.finish(&dummy_tantivy_dir())?;

        let dedicated_file = DedicatedFile::from_buffer(&buffer)?;

        // Test the iterator - extract IntPk variant
        let dedicated_file = match dedicated_file {
            EDedicatedFile::Int(f) => f,
            _ => panic!("Expected IntPk variant"),
        };
        let mut iter = dedicated_file.pk_iter()?;

        // First entry: pk=1, version=100, not deleted
        let (doc_id, pk_bytes, version, is_deleted) = iter.next().await?.unwrap();
        assert_eq!(doc_id, 0);
        assert_eq!(pk_bytes.len(), 8); // Encoded i64 is 8 bytes
        assert_eq!(version, 100);
        assert_eq!(is_deleted, 0);

        // Decode the PK bytes to verify
        let decoded_pk = NumberCodec::decode_i64(pk_bytes.as_ref());
        assert_eq!(decoded_pk, 1);

        // Second entry: pk=1, version=50, deleted
        let (doc_id, pk_bytes, version, is_deleted) = iter.next().await?.unwrap();
        assert_eq!(doc_id, 1);
        assert_eq!(pk_bytes.len(), 8);
        assert_eq!(version, 50);
        assert_eq!(is_deleted, 1);
        let decoded_pk = NumberCodec::decode_i64(pk_bytes.as_ref());
        assert_eq!(decoded_pk, 1);

        // Third entry: pk=3, version=200, not deleted
        let (doc_id, pk_bytes, version, is_deleted) = iter.next().await?.unwrap();
        assert_eq!(doc_id, 2);
        assert_eq!(pk_bytes.len(), 8);
        assert_eq!(version, 200);
        assert_eq!(is_deleted, 0);
        let decoded_pk = NumberCodec::decode_i64(pk_bytes.as_ref());
        assert_eq!(decoded_pk, 3);

        // Fourth entry: pk=5, version=300, deleted
        let (doc_id, pk_bytes, version, is_deleted) = iter.next().await?.unwrap();
        assert_eq!(doc_id, 3);
        assert_eq!(pk_bytes.len(), 8);
        assert_eq!(version, 300);
        assert_eq!(is_deleted, 1);
        let decoded_pk = NumberCodec::decode_i64(pk_bytes.as_ref());
        assert_eq!(decoded_pk, 5);

        // Iterator should be exhausted
        assert!(iter.next().await?.is_none());

        Ok(())
    }

    #[tokio::test]
    async fn test_common_pk_iterator() -> Result<()> {
        // Create test data with common PKs in sorted order
        let mut buffer = Vec::new();
        let mut builder: DedicatedFileBuilder<_, CommonPk> = DedicatedFileBuilder::new(
            &mut buffer,
            DedicatedFileBuilderOptions::default(),
            1,
            0,
            b"lp_common",
            1,
        )?;

        // Add common PKs with multiple versions
        builder.add_pk(b"key_a", 100, false)?; // pk="key_a", version=100, not deleted
        builder.add_pk(b"key_a", 50, true)?; // pk="key_a", version=50, deleted (older version)
        builder.add_pk(b"key_b", 200, false)?; // pk="key_b", version=200, not deleted
        builder.add_pk(b"key_c", 300, true)?; // pk="key_c", version=300, deleted

        let _summary = builder.finish(&dummy_tantivy_dir())?;

        let dedicated_file = DedicatedFile::from_buffer(&buffer)?;

        // Test the iterator - extract CommonPk variant
        let dedicated_file = match dedicated_file {
            EDedicatedFile::Common(f) => f,
            _ => panic!("Expected CommonPk variant"),
        };
        let mut iter = dedicated_file.pk_iter()?;

        // First entry: pk="key_a", version=100, not deleted
        let (doc_id, pk_bytes, version, is_deleted) = iter.next().await?.unwrap();
        assert_eq!(doc_id, 0);
        assert_eq!(pk_bytes.as_ref(), b"key_a");
        assert_eq!(version, 100);
        assert_eq!(is_deleted, 0);

        // Second entry: pk="key_a", version=50, deleted
        let (doc_id, pk_bytes, version, is_deleted) = iter.next().await?.unwrap();
        assert_eq!(doc_id, 1);
        assert_eq!(pk_bytes.as_ref(), b"key_a");
        assert_eq!(version, 50);
        assert_eq!(is_deleted, 1);

        // Third entry: pk="key_b", version=200, not deleted
        let (doc_id, pk_bytes, version, is_deleted) = iter.next().await?.unwrap();
        assert_eq!(doc_id, 2);
        assert_eq!(pk_bytes.as_ref(), b"key_b");
        assert_eq!(version, 200);
        assert_eq!(is_deleted, 0);

        // Fourth entry: pk="key_c", version=300, deleted
        let (doc_id, pk_bytes, version, is_deleted) = iter.next().await?.unwrap();
        assert_eq!(doc_id, 3);
        assert_eq!(pk_bytes.as_ref(), b"key_c");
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
        options.handle_block_size = 1; // Very small block size to force multiple blocks

        let mut builder: DedicatedFileBuilder<_, IntPk> =
            DedicatedFileBuilder::new(&mut buffer, options, 1, 0, b"lp_multi_block", 1)?;

        // Add multiple PKs that will be split across blocks
        for i in 1..10 {
            builder.add_pk(i * 10, (i * 100) as u64, false)?; // pk=10,20,30..., version=100,200,300...
            builder.add_pk(i * 10, (i * 50) as u64, true)?; // pk=10,20,30..., version=50,100,150... (older versions)
        }

        let _summary = builder.finish(&dummy_tantivy_dir())?;

        let dedicated_file = DedicatedFile::from_buffer(&buffer)?;

        // Test the iterator - extract IntPk variant
        let dedicated_file = match dedicated_file {
            EDedicatedFile::Int(f) => f,
            _ => panic!("Expected IntPk variant"),
        };
        let mut iter = dedicated_file.pk_iter()?;
        let mut pk_count = 0;
        let mut last_decoded_pk = 0i64;

        while let Some((doc_id, pk_bytes, version, _is_deleted)) = iter.next().await? {
            assert_eq!(doc_id, pk_count);
            // Decode the PK bytes
            let decoded_pk = NumberCodec::decode_i64(pk_bytes.as_ref());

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
