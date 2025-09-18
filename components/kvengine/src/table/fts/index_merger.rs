// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{cmp::Ordering, collections::BinaryHeap};

use tantivy::{
    directory::{Directory, DirectoryClone},
    Index, TantivyError,
};

/// Zero-copy primary key iterator trait for streaming PK processing
trait PkIterator {
    type Item: Clone + Ord;

    /// Returns the next primary key, or None if exhausted
    fn next_pk(&mut self) -> Option<Self::Item>;

    /// Returns the total number of documents (if known)
    fn size_hint(&self) -> Option<usize> {
        None
    }
}

/// Zero-copy iterator for integer primary keys
struct IntegerPkIterator<I> {
    inner: I,
}

impl<I> IntegerPkIterator<I> {
    pub fn new(inner: I) -> Self {
        Self { inner }
    }
}

impl<I: Iterator<Item = i64>> PkIterator for IntegerPkIterator<I> {
    type Item = i64;

    fn next_pk(&mut self) -> Option<Self::Item> {
        self.inner.next()
    }

    fn size_hint(&self) -> Option<usize> {
        let (lower, upper) = self.inner.size_hint();
        upper.or(Some(lower))
    }
}

/// Iterator for byte primary keys from vector of vectors
struct BytesPkIterator<'a> {
    data: &'a [Vec<u8>],
    current_idx: usize,
}

impl<'a> BytesPkIterator<'a> {
    /// Create iterator from vector of byte vectors
    pub fn from_vec_of_vecs(data: &'a [Vec<u8>]) -> Self {
        Self {
            data,
            current_idx: 0,
        }
    }
}

impl<'a> PkIterator for BytesPkIterator<'a> {
    type Item = &'a [u8];

    fn next_pk(&mut self) -> Option<Self::Item> {
        if self.current_idx >= self.data.len() {
            return None;
        }

        let result = self.data[self.current_idx].as_slice();
        self.current_idx += 1;
        Some(result)
    }

    fn size_hint(&self) -> Option<usize> {
        Some(self.data.len())
    }
}

/// Peekable wrapper for PkIterator to support k-way merge
struct PeekablePkIterator<T: PkIterator> {
    iterator: T,
    peeked: Option<T::Item>,
    index_id: usize,
    doc_id: u32,
}

impl<T: PkIterator> PeekablePkIterator<T> {
    pub fn new(iterator: T, index_id: usize) -> Self {
        Self {
            iterator,
            peeked: None,
            index_id,
            doc_id: 0,
        }
    }

    pub fn next(&mut self) -> Option<(T::Item, usize, u32)> {
        let item = if let Some(peeked) = self.peeked.take() {
            peeked
        } else {
            self.iterator.next_pk()?
        };

        let result = (item, self.index_id, self.doc_id);
        self.doc_id += 1;
        Some(result)
    }
}

/// Heap entry for efficient k-way merge using priority queue
/// Field order optimized for memory alignment
#[derive(Debug)]
struct HeapEntry<T: Ord> {
    pk: T,
    index_id: usize,
    iterator_id: usize,
    doc_id: u32,
}

impl<T: Ord> PartialEq for HeapEntry<T> {
    fn eq(&self, other: &Self) -> bool {
        self.pk == other.pk
    }
}

impl<T: Ord> Eq for HeapEntry<T> {}

impl<T: Ord> PartialOrd for HeapEntry<T> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<T: Ord> Ord for HeapEntry<T> {
    fn cmp(&self, other: &Self) -> Ordering {
        // Reverse order for min-heap (BinaryHeap is max-heap by default)
        other
            .pk
            .cmp(&self.pk)
            .then_with(|| other.index_id.cmp(&self.index_id))
            .then_with(|| other.doc_id.cmp(&self.doc_id))
    }
}

/// Primary key data for different types
#[derive(Debug)]
enum PkData<'a> {
    Integer(&'a [&'a Vec<i64>]),
    Bytes(&'a [&'a Vec<Vec<u8>>]),
}

pub struct FtsIndexMerger<'a, D> {
    indexes: &'a [&'a Index],
    directory: D,
    pk_data: PkData<'a>,
}

impl<'a, D> FtsIndexMerger<'a, D>
where
    D: Directory + DirectoryClone,
{
    /// Create a new FtsIndexMerger with integer primary keys
    pub fn new_with_integer_pks(
        indexes: &'a [&'a Index],
        directory: D,
        pks: &'a [&'a Vec<i64>],
    ) -> tantivy::Result<Self> {
        Self::validate_check(indexes, pks.len())?;

        Ok(Self {
            indexes,
            directory,
            pk_data: PkData::Integer(pks),
        })
    }

    /// Create a new FtsIndexMerger with byte primary keys
    pub fn new_with_byte_pks(
        indexes: &'a [&'a Index],
        directory: D,
        pks: &'a [&'a Vec<Vec<u8>>],
    ) -> tantivy::Result<Self> {
        Self::validate_check(indexes, pks.len())?;

        Ok(Self {
            indexes,
            directory,
            pk_data: PkData::Bytes(pks),
        })
    }

    fn validate_check(indexes: &'a [&'a Index], pks_len: usize) -> tantivy::Result<()> {
        if indexes.is_empty() {
            return Err(TantivyError::InternalError(
                "Cannot create merger with no indexes".into(),
            ));
        }

        if indexes.len() != pks_len {
            return Err(TantivyError::InternalError(format!(
                "Number of indexes ({}) must match number of PK lists ({})",
                indexes.len(),
                pks_len
            )));
        }

        if indexes.len() == 1 {
            return Err(TantivyError::InternalError(
                "Expected 2 or more index, but got 1 index in merge process".into(),
            ));
        }

        Ok(())
    }

    /// Merge the indexes using the stored PK data
    pub fn merge(self) -> tantivy::Result<Index> {
        let FtsIndexMerger {
            indexes,
            directory,
            pk_data,
        } = self;

        match pk_data {
            PkData::Integer(integer_pks) => {
                let pk_iterators = create_integer_iterators_from_data_ref(integer_pks);
                Self::merge_with_iterators_internal(indexes, directory, pk_iterators)
            }
            PkData::Bytes(byte_pks) => {
                let pk_iterators = create_byte_iterators_from_data_ref(byte_pks)?;
                Self::merge_with_iterators_internal(indexes, directory, pk_iterators)
            }
        }
    }

    /// Verify that all indices have compatible schemas
    fn verify_schema_compatibility(indexes: &[&Index]) -> tantivy::Result<()> {
        let first_schema = indexes[0].schema();
        for index in &indexes[1..] {
            if index.schema() != first_schema {
                return Err(TantivyError::InternalError(
                    "Cannot merge indices with different schemas".into(),
                ));
            }
        }
        Ok(())
    }

    /// Collect all searchable segments from all indices
    fn collect_segments(
        indexes: &[&Index],
    ) -> tantivy::Result<(Vec<tantivy::Segment>, Vec<usize>)> {
        let mut all_segments = Vec::new();
        let mut segments_per_index = Vec::with_capacity(indexes.len());

        // First pass: collect segment counts to pre-allocate
        let mut total_segments = 0;
        for index in indexes {
            let segment_ids = index.searchable_segment_ids()?;
            let segment_count = segment_ids.len();
            segments_per_index.push(segment_count);
            total_segments += segment_count;
        }

        // Pre-allocate with exact capacity
        all_segments.reserve_exact(total_segments);

        // Second pass: collect actual segments
        for index in indexes {
            let segments = index.searchable_segments()?;
            all_segments.extend(segments);
        }

        Ok((all_segments, segments_per_index))
    }

    /// Perform the actual index merge with custom document mapping
    fn perform_merge(
        indexes: &[&Index],
        directory: &D,
        all_segments: &[tantivy::Segment],
        doc_mapping: Vec<tantivy::DocAddress>,
    ) -> tantivy::Result<Index> {
        use tantivy::indexer::{
            doc_id_mapping::SegmentDocIdMapping, merger::IndexMerger as TantivyIndexMerger,
        };

        let first_schema = indexes[0].schema();
        let first_settings = indexes[0].settings().clone();
        let target_index = Index::create(directory.box_clone(), first_schema, first_settings)?;
        let target_segment = target_index.new_segment();

        // Create SegmentDocIdMapping for the merge
        let segment_doc_id_mapping = SegmentDocIdMapping::new(
            doc_mapping,
            tantivy::indexer::doc_id_mapping::MappingType::Shuffled,
            vec![None; all_segments.len()],
        );

        // Create IndexMerger for merging with custom document ordering
        let merger = TantivyIndexMerger::open_with_custom_alive_set(
            target_index.schema(),
            target_index.settings().clone(),
            all_segments,
            vec![None; all_segments.len()],
        )?;

        // Create SegmentSerializer for the target segment
        let segment_serializer =
            tantivy::indexer::SegmentSerializer::for_segment(target_segment.clone(), true)?;

        // Perform the actual merge with custom document ordering
        let num_docs =
            merger.write_with_custom_mapping(segment_serializer, segment_doc_id_mapping)?;

        // Update the index metadata with the new segment
        let segment_meta = target_index.new_segment_meta(target_segment.id(), num_docs);

        // Add the segment to the index so it becomes searchable
        {
            let mut index_writer: tantivy::IndexWriter<tantivy::schema::TantivyDocument> =
                target_index.writer(50_000_000)?;
            index_writer.add_segment(segment_meta)?;
            index_writer.commit()?;
        }

        Ok(target_index)
    }

    /// Verify the merged index has exactly one segment
    fn verify_single_segment(index: &Index) -> tantivy::Result<()> {
        let reader = index.reader()?;
        let searcher = reader.searcher();
        let segment_count = searcher.segment_readers().len();

        if segment_count != 1 {
            return Err(TantivyError::InternalError(format!(
                "Merged index should have exactly 1 segment, but got {}. This violates the constraint.",
                segment_count
            )));
        }

        Ok(())
    }

    /// Internal implementation of the merge logic with priority queue-based
    /// k-way merge
    fn merge_with_iterators_internal<I>(
        indexes: &[&Index],
        directory: D,
        pk_iterators: Vec<I>,
    ) -> tantivy::Result<Index>
    where
        I: PkIterator,
        I::Item: Ord,
    {
        // Step 1: Verify schema compatibility
        Self::verify_schema_compatibility(indexes)?;

        // Step 2: Collect all segments
        let (all_segments, segments_per_index) = Self::collect_segments(indexes)?;

        if all_segments.is_empty() {
            return Err(TantivyError::InternalError(
                "No segments have been found to merge".into(),
            ));
        }

        // Step 3: Perform efficient k-way merge to directly create document mapping
        let doc_mapping =
            Self::create_doc_mapping_with_heap_merge(pk_iterators, &segments_per_index)?;

        // Step 4: Perform the actual merge
        let merged_index = Self::perform_merge(indexes, &directory, &all_segments, doc_mapping)?;

        // Step 5: Verify result
        Self::verify_single_segment(&merged_index)?;

        Ok(merged_index)
    }

    /// Efficient k-way merge using binary heap, directly building document
    /// mapping
    fn create_doc_mapping_with_heap_merge<I>(
        pk_iterators: Vec<I>,
        segments_per_index: &[usize],
    ) -> tantivy::Result<Vec<tantivy::DocAddress>>
    where
        I: PkIterator,
        I::Item: Ord,
    {
        let num_indexes = pk_iterators.len();

        // Pre-calculate total documents for exact allocation
        let total_docs: usize = pk_iterators
            .iter()
            .map(|iter| iter.size_hint().unwrap_or(0))
            .sum();

        // Pre-calculate segment offsets for each index
        let mut segment_offsets = Vec::with_capacity(num_indexes);
        let mut offset = 0u32;
        for &segment_count in segments_per_index {
            segment_offsets.push(offset);
            offset += segment_count as u32;
        }

        // Pre-allocate heap with estimated capacity
        let mut heap = BinaryHeap::with_capacity(num_indexes);
        let mut peekable_iterators = Vec::with_capacity(num_indexes);

        // Initialize peekable iterators and heap
        for (index_id, iterator) in pk_iterators.into_iter().enumerate() {
            let mut peekable = PeekablePkIterator::new(iterator, index_id);
            if let Some((pk, idx, doc_id)) = peekable.next() {
                heap.push(HeapEntry {
                    pk,
                    index_id: idx,
                    doc_id,
                    iterator_id: index_id,
                });
            }
            peekable_iterators.push(peekable);
        }

        // Pre-allocate doc_mapping with exact capacity
        let mut doc_mapping = Vec::with_capacity(total_docs);

        // Process heap entries in sorted PK order, directly building DocAddress
        while let Some(entry) = heap.pop() {
            // Directly create DocAddress without intermediate storage
            let segment_offset = segment_offsets[entry.index_id];
            let doc_address = tantivy::DocAddress::new(segment_offset, entry.doc_id);
            doc_mapping.push(doc_address);

            // Try to get next item from the same iterator
            if let Some((pk, idx, doc_id)) = peekable_iterators[entry.iterator_id].next() {
                heap.push(HeapEntry {
                    pk,
                    index_id: idx,
                    doc_id,
                    iterator_id: entry.iterator_id,
                });
            }
        }

        Ok(doc_mapping)
    }
}

/// Zero-copy version: create integer PK iterators from data references
fn create_integer_iterators_from_data_ref<'a>(
    index_pks: &'a [&'a Vec<i64>],
) -> Vec<IntegerPkIterator<std::iter::Copied<std::slice::Iter<'a, i64>>>> {
    index_pks
        .iter()
        .map(|pks| IntegerPkIterator::new(pks.iter().copied()))
        .collect()
}

/// Zero-copy version: create byte PK iterators from Vec<Vec<u8>> references
fn create_byte_iterators_from_data_ref<'a>(
    index_pks: &'a [&'a Vec<Vec<u8>>],
) -> tantivy::Result<Vec<BytesPkIterator<'a>>> {
    let mut iterators = Vec::with_capacity(index_pks.len());
    for pks in index_pks {
        iterators.push(BytesPkIterator::from_vec_of_vecs(pks));
    }
    Ok(iterators)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use anyhow::{bail, Result};
    use tantivy::{collector::TopDocs, directory::MmapDirectory};

    use super::*;
    use crate::table::fts::{test_util::*, BytesDirectory};

    fn create_bytes_directory_from_files(
        tantivy_files: &BTreeMap<String, Vec<u8>>,
    ) -> Result<BytesDirectory> {
        use bytes::Bytes;

        // Convert Vec<u8> to Bytes for efficient access
        let get_bytes = |key: &str| -> Result<Bytes> {
            if let Some(data) = tantivy_files.get(key) {
                Ok(Bytes::from(data.clone()))
            } else {
                if key == "json1" {
                    return Ok(Bytes::new());
                }
                bail!("Missing file: {}", key);
            }
        };

        Ok(BytesDirectory {
            meta: get_bytes("json0")?,          // meta.json
            managed: get_bytes("json1")?,       // .managed.json
            term: get_bytes("term")?,           // *.term
            idx: get_bytes("idx")?,             // *.idx
            pos: get_bytes("pos")?,             // *.pos
            store: get_bytes("store")?,         // *.store
            fast: get_bytes("fast")?,           // *.fast
            fieldnorm: get_bytes("fieldnorm")?, // *.fieldnorm
        })
    }

    /// Shared file processing logic for tantivy files
    fn process_tantivy_files(decoder: &clara_fts::MergedFileDecoder) -> BTreeMap<String, Vec<u8>> {
        let mut tantivy_files = BTreeMap::new();

        for file_path in decoder.list_files() {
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
                // Get file content from decoder - avoid unnecessary clone
                if let Some(owned_bytes) = decoder.get(&file_path) {
                    tantivy_files.insert(key.to_string(), owned_bytes.to_vec());
                }
            }
        }

        tantivy_files
    }

    fn create_bytes_directory_from_buffer(buffer: Vec<u8>) -> Result<BytesDirectory> {
        let decoder = clara_fts::MergedFileDecoder::from_buffer(buffer)?;
        let tantivy_files = process_tantivy_files(&decoder);
        create_bytes_directory_from_files(&tantivy_files)
    }

    // Helper function: Verify PK-doc_id mapping in the index for integer PKs
    fn verify_int_pk_doc_id_mapping(index: &Index, expected_data: &[(i64, &str)]) -> Result<()> {
        let reader = index.reader()?;
        let searcher = reader.searcher();

        // Ensure there is only one segment
        assert_eq!(
            searcher.segment_readers().len(),
            1,
            "Index should have exactly one segment"
        );

        let segment_reader = searcher.segment_reader(0);
        let pk_accessor = segment_reader.fast_fields().i64("pk_dummy").unwrap();

        // Verify document count
        assert_eq!(
            segment_reader.num_docs(),
            expected_data.len() as u32,
            "Document count mismatch"
        );

        // Verify each doc_id corresponds to the correct PK in ascending order
        for doc_id in 0..segment_reader.num_docs() {
            let pk_value = pk_accessor.values.get_val(doc_id);
            let expected_pk = expected_data[doc_id as usize].0;

            assert_eq!(
                pk_value, expected_pk,
                "doc_id {} should have PK {}, but got {}",
                doc_id, expected_pk, pk_value
            );
        }

        // Verify PKs are indeed in ascending order
        for i in 1..segment_reader.num_docs() {
            let prev_pk = pk_accessor.values.get_val(i - 1);
            let curr_pk = pk_accessor.values.get_val(i);
            assert!(
                prev_pk < curr_pk,
                "PK not correctly sorted: doc_id {} PK {} should be less than doc_id {} PK {}",
                i - 1,
                prev_pk,
                i,
                curr_pk
            );
        }

        Ok(())
    }

    // Helper function: Verify PK-doc_id mapping in the index for common PKs
    // (Vec<u8>)
    fn verify_common_pk_doc_id_mapping(
        index: &Index,
        expected_data: &[(Vec<u8>, &str)],
    ) -> Result<()> {
        let reader = index.reader()?;
        let searcher = reader.searcher();

        // Ensure there is only one segment
        assert_eq!(
            searcher.segment_readers().len(),
            1,
            "Index should have exactly one segment"
        );

        let segment_reader = searcher.segment_reader(0);
        let pk_accessor = segment_reader.fast_fields().bytes("pk_dummy")?.unwrap();

        // Verify document count
        assert_eq!(
            segment_reader.num_docs(),
            expected_data.len() as u32,
            "Document count mismatch"
        );

        // Verify each doc_id corresponds to the correct PK in ascending byte order
        for doc_id in 0..segment_reader.num_docs() {
            let mut pk_value = Vec::new();
            // Get the term ordinal for this document
            let term_ords: Vec<u64> = pk_accessor.term_ords(doc_id).collect();
            if !term_ords.is_empty() {
                pk_accessor
                    .ord_to_bytes(term_ords[0], &mut pk_value)
                    .unwrap();
            }
            let expected_pk = &expected_data[doc_id as usize].0;

            assert_eq!(
                pk_value, *expected_pk,
                "doc_id {} should have PK {:?}, but got {:?}",
                doc_id, expected_pk, pk_value
            );
        }

        // Verify PKs are indeed in ascending byte order
        for i in 1..segment_reader.num_docs() {
            let mut prev_pk = Vec::new();
            let mut curr_pk = Vec::new();

            let prev_term_ords: Vec<u64> = pk_accessor.term_ords(i - 1).collect();
            if !prev_term_ords.is_empty() {
                pk_accessor
                    .ord_to_bytes(prev_term_ords[0], &mut prev_pk)
                    .unwrap();
            }

            let curr_term_ords: Vec<u64> = pk_accessor.term_ords(i).collect();
            if !curr_term_ords.is_empty() {
                pk_accessor
                    .ord_to_bytes(curr_term_ords[0], &mut curr_pk)
                    .unwrap();
            }

            assert!(
                prev_pk < curr_pk,
                "PK not correctly sorted: doc_id {} PK {:?} should be less than doc_id {} PK {:?}",
                i - 1,
                String::from_utf8_lossy(&prev_pk),
                i,
                String::from_utf8_lossy(&curr_pk)
            );
        }

        Ok(())
    }

    // Helper function to create test index with integer PKs
    fn create_test_index_with_int_pks(
        documents: &[(i64, &str)],
        tokenizer: &tantivy::tokenizer::TokenizerManager,
    ) -> Result<tantivy::Index> {
        let mut index_writer = IndexWriterInMemory::new("STANDARD_V1", false)?;
        for &(pk, content) in documents {
            index_writer.add_document(pk, content)?;
        }
        let index_data = index_writer.finalize()?;
        let bytes_dir = create_bytes_directory_from_buffer(index_data)?;

        let mut index = tantivy::Index::open(bytes_dir)?;
        index.set_tokenizers(tokenizer.clone());
        Ok(index)
    }

    // Helper function to create test index with byte PKs
    fn create_test_index_with_byte_pks(
        documents: &[(&[u8], &str)],
        tokenizer: &tantivy::tokenizer::TokenizerManager,
    ) -> Result<tantivy::Index> {
        let mut index_writer = IndexWriterInMemory::new("STANDARD_V1", true)?;
        for &(pk, content) in documents {
            index_writer.add_common_document(pk, content)?;
        }
        let index_data = index_writer.finalize()?;
        let bytes_dir = create_bytes_directory_from_buffer(index_data)?;

        let mut index = tantivy::Index::open(bytes_dir)?;
        index.set_tokenizers(tokenizer.clone());
        Ok(index)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_fts_index_merge_int_pk_in_memory() -> Result<()> {
        let tokenizer = crate::table::fts::test_util::get_tokenizers();

        // Build test data
        let index1_data = [
            (1, "hello world"),
            (3, "tantivy search engine"),
            (5, "full text search"),
        ];
        let index2_data = [
            (2, "machine learning"),
            (4, "search test in index_2"),
            (6, "no document search in index_2"),
        ];

        // Create indexes
        let index1 = create_test_index_with_int_pks(&index1_data, &tokenizer)?;
        let index2 = create_test_index_with_int_pks(&index2_data, &tokenizer)?;

        // Verify individual indexes
        verify_int_pk_doc_id_mapping(&index1, &index1_data)?;
        verify_int_pk_doc_id_mapping(&index2, &index2_data)?;

        // Use the new type-safe API with integer PKs
        let index_pks: Vec<Vec<i64>> = vec![vec![1, 3, 5], vec![2, 4, 6]];
        let pk_refs: Vec<&Vec<i64>> = index_pks.iter().collect();
        let indexes = [&index1, &index2];
        let merger = FtsIndexMerger::new_with_integer_pks(
            &indexes,
            MmapDirectory::create_from_tempdir()?,
            &pk_refs,
        )?;
        let mut index_merge = merger.merge()?;
        index_merge.set_tokenizers(tokenizer.clone());

        // Expected merged order: PKs in ascending order
        let expected_merged_data = vec![
            (1, "hello world"),
            (2, "machine learning"),
            (3, "tantivy search engine"),
            (4, "search test in index_2"),
            (5, "full text search"),
            (6, "no document search in index_2"),
        ];

        verify_int_pk_doc_id_mapping(&index_merge, &expected_merged_data)?;

        let reader_merge = index_merge.reader()?;
        let searcher_merge = reader_merge.searcher();
        let body_field = index_merge.schema().get_field("body").unwrap();
        let query_parser_merge =
            tantivy::query::QueryParser::for_index(&index_merge, vec![body_field]);

        // Test search for "search" - should find 4 documents
        {
            let query = query_parser_merge.parse_query("search")?;
            let top_docs = searcher_merge.search(&query, &TopDocs::with_limit(10))?;

            let mut found_pks = Vec::new();
            for (_, doc_address) in top_docs {
                let segment_reader = searcher_merge.segment_reader(doc_address.segment_ord);
                let pk_accessor = segment_reader.fast_fields().i64("pk_dummy").unwrap();
                let pk_value = pk_accessor.values.get_val(doc_address.doc_id);
                found_pks.push(pk_value);
            }

            // Verify found PKs are correct
            assert!(found_pks.contains(&3)); // "tantivy search engine"
            assert!(found_pks.contains(&4)); // "search test in index_2" 
            assert!(found_pks.contains(&5)); // "full text search"
            assert!(found_pks.contains(&6)); // "no document search in index_2"
            assert_eq!(found_pks.len(), 4);
        }

        // Test search for "machine" - should find only 1 document
        {
            let query = query_parser_merge.parse_query("machine")?;
            let top_docs = searcher_merge.search(&query, &TopDocs::with_limit(10))?;
            assert_eq!(top_docs.len(), 1);

            let (_, doc_address) = &top_docs[0];
            let segment_reader = searcher_merge.segment_reader(doc_address.segment_ord);
            let pk_accessor = segment_reader.fast_fields().i64("pk_dummy").unwrap();
            let pk_value = pk_accessor.values.get_val(doc_address.doc_id);

            assert_eq!(pk_value, 2); // "machine learning"
        }

        let segment_reader = searcher_merge.segment_reader(0);
        let pk_accessor = segment_reader.fast_fields().i64("pk_dummy").unwrap();

        for doc_id in 0..segment_reader.num_docs() {
            let pk_value = pk_accessor.values.get_val(doc_id);
            let expected_pk = expected_merged_data[doc_id as usize].0;

            assert_eq!(
                pk_value, expected_pk,
                "doc_id {} should have PK {}, but got {}",
                doc_id, expected_pk, pk_value
            );
        }

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_fts_index_merge_common_pk_in_memory() -> Result<()> {
        let tokenizer = crate::table::fts::test_util::get_tokenizers();

        // Build test data
        let index1_data = [
            (b"common_pk_1".as_ref(), "hello world"),
            (b"common_pk_3".as_ref(), "tantivy search engine"),
            (b"common_pk_5".as_ref(), "full text search"),
        ];
        let index2_data = [
            (b"common_pk_2".as_ref(), "machine learning"),
            (b"common_pk_4".as_ref(), "search test in index_2"),
            (b"common_pk_6".as_ref(), "no document search in index_2"),
        ];

        // Create indexes
        let index1 = create_test_index_with_byte_pks(&index1_data, &tokenizer)?;
        let index2 = create_test_index_with_byte_pks(&index2_data, &tokenizer)?;

        // Verify individual indexes
        let index1_verification_data: Vec<(Vec<u8>, &str)> = index1_data
            .iter()
            .map(|&(pk, content)| (pk.to_vec(), content))
            .collect();
        let index2_verification_data: Vec<(Vec<u8>, &str)> = index2_data
            .iter()
            .map(|&(pk, content)| (pk.to_vec(), content))
            .collect();
        verify_common_pk_doc_id_mapping(&index1, &index1_verification_data)?;
        verify_common_pk_doc_id_mapping(&index2, &index2_verification_data)?;

        // Use the new type-safe API with byte PKs
        let byte_pks = vec![
            vec![
                b"common_pk_1".to_vec(),
                b"common_pk_3".to_vec(),
                b"common_pk_5".to_vec(),
            ],
            vec![
                b"common_pk_2".to_vec(),
                b"common_pk_4".to_vec(),
                b"common_pk_6".to_vec(),
            ],
        ];
        let pk_refs: Vec<&Vec<Vec<u8>>> = byte_pks.iter().collect();
        let indexes = [&index1, &index2];
        let merger = FtsIndexMerger::new_with_byte_pks(
            &indexes,
            MmapDirectory::create_from_tempdir()?,
            &pk_refs,
        )?;
        let mut index_merge = merger.merge()?;
        index_merge.set_tokenizers(tokenizer.clone());

        // Expected merged order: PKs in ascending byte order
        let expected_merged_data = vec![
            (b"common_pk_1".to_vec(), "hello world"),
            (b"common_pk_2".to_vec(), "machine learning"),
            (b"common_pk_3".to_vec(), "tantivy search engine"),
            (b"common_pk_4".to_vec(), "search test in index_2"),
            (b"common_pk_5".to_vec(), "full text search"),
            (b"common_pk_6".to_vec(), "no document search in index_2"),
        ];

        verify_common_pk_doc_id_mapping(&index_merge, &expected_merged_data)?;

        let reader_merge = index_merge.reader()?;
        let searcher_merge = reader_merge.searcher();
        let body_field = index_merge.schema().get_field("body").unwrap();
        let query_parser_merge =
            tantivy::query::QueryParser::for_index(&index_merge, vec![body_field]);

        // Test search for "search" - should find 4 documents
        {
            let query = query_parser_merge.parse_query("search")?;
            let top_docs = searcher_merge.search(&query, &TopDocs::with_limit(10))?;

            let mut found_pks = Vec::new();
            for (_, doc_address) in top_docs {
                let segment_reader = searcher_merge.segment_reader(doc_address.segment_ord);
                let pk_accessor = segment_reader.fast_fields().bytes("pk_dummy")?.unwrap();
                let mut pk_value = Vec::new();
                // Get the term ordinal for this document
                let term_ords: Vec<u64> = pk_accessor.term_ords(doc_address.doc_id).collect();
                if !term_ords.is_empty() {
                    pk_accessor
                        .ord_to_bytes(term_ords[0], &mut pk_value)
                        .unwrap();
                }
                found_pks.push(pk_value.to_vec());
            }

            // Verify found PKs are correct
            assert!(found_pks.contains(&b"common_pk_3".to_vec())); // "tantivy search engine"
            assert!(found_pks.contains(&b"common_pk_4".to_vec())); // "search test in index_2"
            assert!(found_pks.contains(&b"common_pk_5".to_vec())); // "full text search"
            assert!(found_pks.contains(&b"common_pk_6".to_vec())); // "no document search in index_2"
            assert_eq!(found_pks.len(), 4);
        }

        // Test search for "machine" - should find only 1 document
        {
            let query = query_parser_merge.parse_query("machine")?;
            let top_docs = searcher_merge.search(&query, &TopDocs::with_limit(10))?;
            assert_eq!(top_docs.len(), 1);

            let (_, doc_address) = &top_docs[0];
            let segment_reader = searcher_merge.segment_reader(doc_address.segment_ord);
            let pk_accessor = segment_reader.fast_fields().bytes("pk_dummy")?.unwrap();
            let mut pk_value = Vec::new();
            // Get the term ordinal for this document
            let term_ords: Vec<u64> = pk_accessor.term_ords(doc_address.doc_id).collect();
            if !term_ords.is_empty() {
                pk_accessor
                    .ord_to_bytes(term_ords[0], &mut pk_value)
                    .unwrap();
            }

            assert_eq!(pk_value, b"common_pk_2"); // "machine learning"
        }

        let segment_reader = searcher_merge.segment_reader(0);
        let pk_accessor = segment_reader.fast_fields().bytes("pk_dummy")?.unwrap();

        for doc_id in 0..segment_reader.num_docs() {
            let mut pk_value = Vec::new();
            // Get the term ordinal for this document
            let term_ords: Vec<u64> = pk_accessor.term_ords(doc_id).collect();
            if !term_ords.is_empty() {
                pk_accessor
                    .ord_to_bytes(term_ords[0], &mut pk_value)
                    .unwrap();
            }
            let expected_pk = &expected_merged_data[doc_id as usize].0;

            assert_eq!(
                pk_value,
                expected_pk.as_slice(),
                "doc_id {} should have PK {:?}, but got {:?}",
                doc_id,
                String::from_utf8_lossy(expected_pk),
                String::from_utf8_lossy(&pk_value)
            );
        }

        Ok(())
    }

    #[test]
    fn test_fts_index_merge_error_with_single_index() -> Result<()> {
        let tokenizer = crate::table::fts::test_util::get_tokenizers();

        let index1_data = [
            (1, "hello world"),
            (3, "tantivy search engine"),
            (5, "full text search"),
        ];
        let index1 = create_test_index_with_int_pks(&index1_data, &tokenizer)?;

        let index_pks: Vec<Vec<i64>> = vec![vec![1, 3, 5]];
        let pk_refs: Vec<&Vec<i64>> = index_pks.iter().collect();
        let indexes = [&index1];
        let res = FtsIndexMerger::new_with_integer_pks(
            &indexes,
            MmapDirectory::create_from_tempdir()?,
            &pk_refs,
        );
        assert!(res.is_err());

        Ok(())
    }
}
