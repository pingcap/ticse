// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use tantivy::{
    directory::{Directory, DirectoryClone},
    Index, TantivyError,
};

use super::{AsyncSortedPkIterator, SortedPkIterator};

/// Simple adapter that wraps any SortedPkIterator and adds index_id for merging
pub struct IndexedPkIterator<T: SortedPkIterator> {
    inner: T,
    index_id: usize,
    doc_id: u32,
}

impl<T: SortedPkIterator> IndexedPkIterator<T> {
    pub fn new(inner: T, index_id: usize) -> Self {
        Self {
            inner,
            index_id,
            doc_id: 0,
        }
    }

    /// Get the next item: (pk_bytes, version, index_id, doc_id)
    pub fn next(&mut self) -> Option<(Vec<u8>, u64, usize, u32)> {
        if let Some((pk_bytes, version, _is_deleted)) = self.inner.next() {
            let result = (pk_bytes.to_vec(), version, self.index_id, self.doc_id);
            self.doc_id += 1;
            Some(result)
        } else {
            None
        }
    }

    pub fn index_id(&self) -> usize {
        self.index_id
    }
}

/// Async adapter that wraps any AsyncSortedPkIterator and adds index_id for
/// merging
pub struct AsyncIndexedPkIterator<T: AsyncSortedPkIterator> {
    inner: T,
    index_id: usize,
    doc_id: u32,
}

impl<T: AsyncSortedPkIterator> AsyncIndexedPkIterator<T> {
    pub fn new(inner: T, index_id: usize) -> Self {
        Self {
            inner,
            index_id,
            doc_id: 0,
        }
    }

    /// Get the next item: (pk_bytes, version, index_id, doc_id)
    pub async fn next(&mut self) -> anyhow::Result<Option<(Vec<u8>, u64, usize, u32)>> {
        if let Some((pk_bytes, version, _is_deleted)) = self.inner.next().await? {
            let result = (pk_bytes.to_vec(), version, self.index_id, self.doc_id);
            self.doc_id += 1;
            Ok(Some(result))
        } else {
            Ok(None)
        }
    }

    pub fn index_id(&self) -> usize {
        self.index_id
    }
}

/// Merge PK iterators and build doc_mapping
/// Supports version sorting: ascending primary key, descending version
///
/// This function works with any collection of SortedPkIterator implementations
/// (like PackedFileLpPKIterator) and only returns
/// the doc_mapping needed for index merging.
///
/// NOTE: this function is only for merge Index between FTS index file
/// (PackedFile).
pub fn merge_indexed_pk_iterators<T: SortedPkIterator>(
    iterators: Vec<T>,
    indexes: &[&Index],
) -> tantivy::Result<Vec<tantivy::DocAddress>> {
    // Validate that each index has exactly one segment
    let mut segments_per_index = Vec::new();
    for (i, index) in indexes.iter().enumerate() {
        let segment_ids = index.searchable_segment_ids()?;
        if segment_ids.len() != 1 {
            return Err(TantivyError::InternalError(format!(
                "Index {} has {} segments, expected 1 segment",
                i,
                segment_ids.len()
            )));
        }
        segments_per_index.push(segment_ids.len());
    }

    // Wrap each iterator with IndexedPkIterator to add index_id tracking
    let indexed_iterators: Vec<IndexedPkIterator<T>> = iterators
        .into_iter()
        .enumerate()
        .map(|(index_id, iter)| IndexedPkIterator::new(iter, index_id))
        .collect();

    // Perform the merge and build doc_mapping directly
    merge_iterators(indexed_iterators, &segments_per_index)
}

/// Multi-way merge for IndexedPkIterator types
/// This function merges iterators and builds doc_mapping directly
fn merge_iterators<T: SortedPkIterator>(
    iterators: Vec<IndexedPkIterator<T>>,
    segments_per_index: &[usize],
) -> tantivy::Result<Vec<tantivy::DocAddress>> {
    // Estimate total capacity for better memory allocation
    let total_capacity: usize = iterators.len() * 100; // Conservative estimate
    let mut merged_entries = Vec::with_capacity(total_capacity);

    // Initialize with first element from each non-empty iterator
    let mut active_iterators: Vec<(IndexedPkIterator<T>, (Vec<u8>, u64, usize, u32))> = Vec::new();

    for mut iterator in iterators {
        if let Some(first_item) = iterator.next() {
            active_iterators.push((iterator, first_item));
        }
    }

    // Multi-way merge using simple linear scan
    while !active_iterators.is_empty() {
        // Find the minimum element
        let mut min_idx = 0;
        for (i, (_, (pk_bytes, version, ..))) in active_iterators.iter().enumerate().skip(1) {
            let (_, (min_pk_bytes, min_version, ..)) = &active_iterators[min_idx];
            if pk_bytes < min_pk_bytes || (pk_bytes == min_pk_bytes && version > min_version) {
                min_idx = i;
            }
        }

        // Remove the minimum element and add to result
        let (mut iterator, (_, _, index_id, doc_id)) = active_iterators.remove(min_idx);
        merged_entries.push((index_id, doc_id));

        // Try to get next item from the same iterator
        if let Some(next_item) = iterator.next() {
            active_iterators.push((iterator, next_item));
        }
    }

    // Build doc_mapping directly from merged entries
    build_doc_mapping_from_entries(&merged_entries, segments_per_index)
}

/// Async version of merge_indexed_pk_iterators for async iterators
/// Supports version sorting: ascending primary key, descending version
///
/// This function works with AsyncSortedPkIterator implementations
/// (like DedicatedFilePkIterator) and only returns
/// the doc_mapping needed for index merging.
///
/// NOTE: this function is only for merge Index between FTS index file
/// (DedicatedFile).
pub async fn merge_indexed_pk_iterators_async<T: AsyncSortedPkIterator>(
    iterators: Vec<T>,
    indexes: &[&Index],
) -> tantivy::Result<Vec<tantivy::DocAddress>> {
    // Validate that each index has exactly one segment
    let mut segments_per_index = Vec::new();
    for (i, index) in indexes.iter().enumerate() {
        let segment_ids = index.searchable_segment_ids()?;
        if segment_ids.len() != 1 {
            return Err(TantivyError::InternalError(format!(
                "Index {} has {} segments, expected 1 segment",
                i,
                segment_ids.len()
            )));
        }
        segments_per_index.push(segment_ids.len());
    }

    // Wrap each iterator with AsyncIndexedPkIterator to add index_id tracking
    let indexed_iterators: Vec<AsyncIndexedPkIterator<T>> = iterators
        .into_iter()
        .enumerate()
        .map(|(index_id, iter)| AsyncIndexedPkIterator::new(iter, index_id))
        .collect();

    // Perform the merge and build doc_mapping directly
    merge_iterators_async(indexed_iterators, &segments_per_index).await
}

/// Multi-way merge for AsyncIndexedPkIterator types
/// This function merges async iterators and builds doc_mapping directly
async fn merge_iterators_async<T: AsyncSortedPkIterator>(
    iterators: Vec<AsyncIndexedPkIterator<T>>,
    segments_per_index: &[usize],
) -> tantivy::Result<Vec<tantivy::DocAddress>> {
    // Estimate total capacity for better memory allocation
    let total_capacity: usize = iterators.len() * 100; // Conservative estimate
    let mut merged_entries = Vec::with_capacity(total_capacity);

    // Initialize with first element from each non-empty iterator
    let mut active_iterators: Vec<(AsyncIndexedPkIterator<T>, (Vec<u8>, u64, usize, u32))> =
        Vec::new();

    for mut iterator in iterators {
        if let Some(first_item) = iterator
            .next()
            .await
            .map_err(|e| TantivyError::InternalError(e.to_string()))?
        {
            active_iterators.push((iterator, first_item));
        }
    }

    // Multi-way merge using simple linear scan
    while !active_iterators.is_empty() {
        // Find the minimum element
        let mut min_idx = 0;
        for (i, (_, (pk_bytes, version, ..))) in active_iterators.iter().enumerate().skip(1) {
            let (_, (min_pk_bytes, min_version, ..)) = &active_iterators[min_idx];
            if pk_bytes < min_pk_bytes || (pk_bytes == min_pk_bytes && version > min_version) {
                min_idx = i;
            }
        }

        // Remove the minimum element and add to result
        let (mut iterator, (_, _, index_id, doc_id)) = active_iterators.remove(min_idx);
        merged_entries.push((index_id, doc_id));

        // Try to get next item from the same iterator
        if let Some(next_item) = iterator
            .next()
            .await
            .map_err(|e| TantivyError::InternalError(e.to_string()))?
        {
            active_iterators.push((iterator, next_item));
        }
    }

    // Build doc_mapping directly from merged entries
    build_doc_mapping_from_entries(&merged_entries, segments_per_index)
}

/// Build doc_mapping from merged entries
fn build_doc_mapping_from_entries(
    merged_entries: &[(usize, u32)], // (version, index_id, doc_id)
    segments_per_index: &[usize],
) -> tantivy::Result<Vec<tantivy::DocAddress>> {
    // Calculate segment offsets
    let mut segment_offsets = Vec::with_capacity(segments_per_index.len());
    let mut offset = 0u32;
    for &segment_count in segments_per_index {
        segment_offsets.push(offset);
        offset += segment_count as u32;
    }

    // Build DocAddress with pre-allocated capacity
    let mut doc_mapping = Vec::with_capacity(merged_entries.len());
    for &(index_id, doc_id) in merged_entries {
        let segment_offset = segment_offsets[index_id];
        doc_mapping.push(tantivy::DocAddress::new(segment_offset, doc_id));
    }

    Ok(doc_mapping)
}

pub struct FtsIndexMerger<'a, D> {
    indexes: &'a [&'a Index],
    directory: D,
}

impl<'a, D> FtsIndexMerger<'a, D>
where
    D: Directory + DirectoryClone,
{
    /// Create a new FtsIndexMerger (simplified version)
    pub fn new(indexes: &'a [&'a Index], directory: D) -> tantivy::Result<Self> {
        if indexes.is_empty() {
            return Err(TantivyError::InternalError(
                "Cannot create merger with no indexes".into(),
            ));
        }

        if indexes.len() == 1 {
            return Err(TantivyError::InternalError(
                "Expected 2 or more indexes, but got 1 index in merge process".into(),
            ));
        }

        Ok(Self { indexes, directory })
    }

    /// Merge the indexes using externally provided doc_mapping
    pub fn merge_with_doc_mapping(
        self,
        doc_mapping: Vec<tantivy::DocAddress>,
    ) -> tantivy::Result<Index> {
        // Step 1: Verifying schema compatibility
        Self::verify_schema_compatibility(self.indexes)?;

        // Step 2: Collect all segments
        let (all_segments, _) = Self::collect_segments(self.indexes)?;

        if all_segments.is_empty() {
            return Err(TantivyError::InternalError(
                "No segments have been found to merge".into(),
            ));
        }

        // Step 3: Use externally provided doc_mapping to perform the merge directly
        let merged_index =
            Self::perform_merge(self.indexes, &self.directory, &all_segments, doc_mapping)?;

        // Step 4: Verify the results
        Self::verify_single_segment(&merged_index)?;

        Ok(merged_index)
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

    fn create_index_map_from_buffer(buffer: Vec<u8>) -> Result<BTreeMap<String, Vec<u8>>> {
        let decoder = clara_fts::MergedFileDecoder::from_buffer(buffer)?;
        Ok(process_tantivy_files(&decoder))
    }

    // Helper function to create test index
    fn create_test_index_bytes(documents: &[&str]) -> Result<Vec<u8>> {
        let mut index_writer = IndexWriterInMemory::new("STANDARD_V1")?;
        for content in documents {
            index_writer.add_document(content)?;
        }
        let index_data = index_writer.finalize()?;

        Ok(index_data)
    }

    #[test]
    fn test_fts_index_merge_error_with_single_index() -> Result<()> {
        let index1_data = [
            ("hello world"),
            ("tantivy search engine"),
            ("full text search"),
        ];
        let index_data = create_test_index_bytes(&index1_data)?;
        let bytes_dir = create_bytes_directory_from_buffer(index_data)?;
        let index = tantivy::Index::open(bytes_dir)?;

        let indexes = [&index];
        let res = FtsIndexMerger::new(&indexes, MmapDirectory::create_from_tempdir()?);
        assert!(res.is_err());

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_packed_file_merge_with_int_pks() -> Result<()> {
        use std::io::Cursor;

        use crate::table::fts::{PackedFile, PackedFileBuilder, PackedFileBuilderOptions};

        let tokenizer = clara_fts::TOKENIZERS.clone();

        // packed_file 1
        let index1_data = [
            (1, "hello world"),
            (3, "tantivy search engine"),
            (5, "full text search"),
        ];
        let index1_bytes =
            create_test_index_bytes(&[index1_data[0].1, index1_data[1].1, index1_data[2].1])?;

        let mut buffer = Vec::new();
        let mut builder_options = PackedFileBuilderOptions::default();
        builder_options.checksum_type = crate::table::ChecksumType::None;
        let mut builder1 = PackedFileBuilder::new(Cursor::new(&mut buffer), builder_options);

        // Create test data with int PKs in sorted order
        builder1.start_lp(1, true, b"lp_test")?;
        builder1.add_pk_int(index1_data[0].0, 100, false)?;
        builder1.add_pk_int(index1_data[1].0, 100, false)?;
        builder1.add_pk_int(index1_data[2].0, 100, false)?;
        builder1.set_tantivy_index(index1_bytes.as_slice())?;
        builder1.finish_lp()?;
        builder1.finish()?;

        let (_g, packed_file1) = PackedFile::from_buffer(&buffer).await?;
        let lp1 = packed_file1
            .get_logical_partition(b"lp_test")
            .await?
            .unwrap();

        let bytes_dir = create_bytes_directory_from_buffer(lp1.tantivy_index_data().to_vec())?;
        let mut index1 = tantivy::Index::open(bytes_dir)?;
        index1.set_tokenizers(tokenizer.clone());

        // packed_file 2
        let index2_data = [
            (2, "machine learning"),
            (4, "search test in index_2"),
            (6, "no document search in index_2"),
        ];
        let index2_bytes =
            create_test_index_bytes(&[index2_data[0].1, index2_data[1].1, index2_data[2].1])?;

        let mut buffer = Vec::new();
        let mut builder_options = PackedFileBuilderOptions::default();
        builder_options.checksum_type = crate::table::ChecksumType::None;
        let mut builder2 = PackedFileBuilder::new(Cursor::new(&mut buffer), builder_options);

        // Create test data with int PKs in sorted order
        builder2.start_lp(1, true, b"lp_test")?;
        builder2.add_pk_int(index2_data[0].0, 100, false)?;
        builder2.add_pk_int(index2_data[1].0, 100, false)?;
        builder2.add_pk_int(index2_data[2].0, 100, false)?;
        builder2.set_tantivy_index(index2_bytes.as_slice())?;
        builder2.finish_lp()?;
        builder2.finish()?;

        let (_g, packed_file2) = PackedFile::from_buffer(&buffer).await?;
        let lp2 = packed_file2
            .get_logical_partition(b"lp_test")
            .await?
            .unwrap();

        let bytes_dir = create_bytes_directory_from_buffer(lp2.tantivy_index_data().to_vec())?;
        let mut index2 = tantivy::Index::open(bytes_dir)?;
        index2.set_tokenizers(tokenizer.clone());

        // merge packed_file
        let iter1 = lp1.pk_iter();
        let iter2 = lp2.pk_iter();
        let indexes = [&index1, &index2];
        let doc_mapping = merge_indexed_pk_iterators(vec![iter1, iter2], &indexes)?;

        let merger = FtsIndexMerger::new(&indexes, MmapDirectory::create_from_tempdir()?)?;
        let mut index_merge = merger.merge_with_doc_mapping(doc_mapping)?;
        index_merge.set_tokenizers(tokenizer.clone());

        let reader_merge = index_merge.reader()?;
        let searcher_merge = reader_merge.searcher();
        let body_field = index_merge.schema().get_field("body").unwrap();
        let query_parser_merge =
            tantivy::query::QueryParser::for_index(&index_merge, vec![body_field]);

        // If merge is not performed according to the sorting rules, the merged document
        // list will be (doc_id, document):
        // (0, "hello world"),
        // (1, "tantivy search engine"),
        // (2, "full text search"), // index1 data
        // (3, "machine learning"),
        // (4, "search test in index_2"),
        // (5, "no document search in index_2"), // index2 data
        //
        // If the merge is performed according to the rules, the list should be:
        // (0, "hello world"),
        // (1, "machine learning"),
        // (2, "tantivy search engine"),
        // (3, "search test in index_2"),
        // (4, "full text search"),
        // (5, "no document search in index_2"),

        // Test search for "search" - should find 4 documents
        {
            let query = query_parser_merge.parse_query("search")?;
            let top_docs = searcher_merge.search(&query, &TopDocs::with_limit(10))?;

            let mut found_doc_id = Vec::new();
            for (_, doc_address) in top_docs {
                found_doc_id.push(doc_address.doc_id);
            }

            // Verify found PKs are correct
            let expected_doc_ids = vec![2, 4, 3, 5];
            assert_eq!(found_doc_id.len(), 4);
            assert_eq!(found_doc_id, expected_doc_ids);
        }

        // Test search for "machine" - should find only 1 document
        {
            let query = query_parser_merge.parse_query("machine")?;
            let top_docs = searcher_merge.search(&query, &TopDocs::with_limit(10))?;
            assert_eq!(top_docs.len(), 1);

            let (_, doc_address) = &top_docs[0];

            assert_eq!(doc_address.doc_id, 1); // "machine learning"
        }

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_packed_file_merge_with_common_pks() -> Result<()> {
        use std::io::Cursor;

        use crate::table::fts::{PackedFile, PackedFileBuilder, PackedFileBuilderOptions};

        let tokenizer = clara_fts::TOKENIZERS.clone();

        // packed_file 1
        let index1_data = [
            (b"common_pk_1", "hello world"),
            (b"common_pk_3", "tantivy search engine"),
            (b"common_pk_5", "full text search"),
        ];
        let index1_bytes =
            create_test_index_bytes(&[index1_data[0].1, index1_data[1].1, index1_data[2].1])?;

        let mut buffer = Vec::new();
        let mut builder_options = PackedFileBuilderOptions::default();
        builder_options.checksum_type = crate::table::ChecksumType::None;
        let mut builder1 = PackedFileBuilder::new(Cursor::new(&mut buffer), builder_options);

        // Create test data with int PKs in sorted order
        builder1.start_lp(1, false, b"lp_test")?;
        builder1.add_pk_common(index1_data[0].0, 100, false)?;
        builder1.add_pk_common(index1_data[1].0, 100, false)?;
        builder1.add_pk_common(index1_data[2].0, 100, false)?;
        builder1.set_tantivy_index(index1_bytes.as_slice())?;
        builder1.finish_lp()?;
        builder1.finish()?;

        let (_g, packed_file1) = PackedFile::from_buffer(&buffer).await?;
        let lp1 = packed_file1
            .get_logical_partition(b"lp_test")
            .await?
            .unwrap();

        let bytes_dir = create_bytes_directory_from_buffer(lp1.tantivy_index_data().to_vec())?;
        let mut index1 = tantivy::Index::open(bytes_dir)?;
        index1.set_tokenizers(tokenizer.clone());

        // packed_file 2
        let index2_data = [
            (b"common_pk_2", "machine learning"),
            (b"common_pk_4", "search test in index_2"),
            (b"common_pk_6", "no document search in index_2"),
        ];
        let index2_bytes =
            create_test_index_bytes(&[index2_data[0].1, index2_data[1].1, index2_data[2].1])?;

        let mut buffer = Vec::new();
        let mut builder_options = PackedFileBuilderOptions::default();
        builder_options.checksum_type = crate::table::ChecksumType::None;
        let mut builder2 = PackedFileBuilder::new(Cursor::new(&mut buffer), builder_options);

        // Create test data with int PKs in sorted order
        builder2.start_lp(1, false, b"lp_test")?;
        builder2.add_pk_common(index2_data[0].0, 100, false)?;
        builder2.add_pk_common(index2_data[1].0, 100, false)?;
        builder2.add_pk_common(index2_data[2].0, 100, false)?;
        builder2.set_tantivy_index(index2_bytes.as_slice())?;
        builder2.finish_lp()?;
        builder2.finish()?;

        let (_g, packed_file2) = PackedFile::from_buffer(&buffer).await?;
        let lp2 = packed_file2
            .get_logical_partition(b"lp_test")
            .await?
            .unwrap();

        let bytes_dir = create_bytes_directory_from_buffer(lp2.tantivy_index_data().to_vec())?;
        let mut index2 = tantivy::Index::open(bytes_dir)?;
        index2.set_tokenizers(tokenizer.clone());

        // merge packed_file
        let iter1 = lp1.pk_iter();
        let iter2 = lp2.pk_iter();
        let indexes = [&index1, &index2];
        let doc_mapping = merge_indexed_pk_iterators(vec![iter1, iter2], &indexes)?;

        let merger = FtsIndexMerger::new(&indexes, MmapDirectory::create_from_tempdir()?)?;
        let mut index_merge = merger.merge_with_doc_mapping(doc_mapping)?;
        index_merge.set_tokenizers(tokenizer.clone());

        let reader_merge = index_merge.reader()?;
        let searcher_merge = reader_merge.searcher();
        let body_field = index_merge.schema().get_field("body").unwrap();
        let query_parser_merge =
            tantivy::query::QueryParser::for_index(&index_merge, vec![body_field]);

        // If merge is not performed according to the sorting rules, the merged document
        // list will be (doc_id, document):
        // (0, "hello world"),
        // (1, "tantivy search engine"),
        // (2, "full text search"), // index1 data
        // (3, "machine learning"),
        // (4, "search test in index_2"),
        // (5, "no document search in index_2"), // index2 data
        //
        // If the merge is performed according to the rules, the list should be:
        // (0, "hello world"),
        // (1, "machine learning"),
        // (2, "tantivy search engine"),
        // (3, "search test in index_2"),
        // (4, "full text search"),
        // (5, "no document search in index_2"),

        // Test search for "search" - should find 4 documents
        {
            let query = query_parser_merge.parse_query("search")?;
            let top_docs = searcher_merge.search(&query, &TopDocs::with_limit(10))?;

            let mut found_doc_id = Vec::new();
            for (_, doc_address) in top_docs {
                found_doc_id.push(doc_address.doc_id);
            }

            // Verify found PKs are correct
            let expected_doc_ids = vec![2, 4, 3, 5];
            assert_eq!(found_doc_id.len(), 4);
            assert_eq!(found_doc_id, expected_doc_ids);
        }

        // Test search for "machine" - should find only 1 document
        {
            let query = query_parser_merge.parse_query("machine")?;
            let top_docs = searcher_merge.search(&query, &TopDocs::with_limit(10))?;
            assert_eq!(top_docs.len(), 1);

            let (_, doc_address) = &top_docs[0];

            assert_eq!(doc_address.doc_id, 1); // "machine learning"
        }

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_dedicated_file_merge_with_int_pks() -> Result<()> {
        use std::io::Cursor;

        use crate::table::fts::{DedicatedFile, DedicatedFileBuilder, DedicatedFileBuilderOptions};

        let tokenizer = clara_fts::TOKENIZERS.clone();

        // dedicated_file 1
        let index1_data = [
            (1, "hello world"),
            (3, "tantivy search engine"),
            (5, "full text search"),
        ];
        let index1_bytes =
            create_test_index_bytes(&[index1_data[0].1, index1_data[1].1, index1_data[2].1])?;
        let mut buffer = Vec::new();
        let options = DedicatedFileBuilderOptions::default();
        let mut builder1 = DedicatedFileBuilder::new(
            Cursor::new(&mut buffer),
            options,
            1,
            true,
            b"test_lp_mixed",
        )?;
        builder1.add_pk_int(index1_data[0].0, 100, false)?;
        builder1.add_pk_int(index1_data[1].0, 100, false)?;
        builder1.add_pk_int(index1_data[2].0, 100, false)?;
        let index_map = create_index_map_from_buffer(index1_bytes.clone())?;
        builder1.finish(index_map)?;
        let bytes_dir = create_bytes_directory_from_buffer(index1_bytes)?;
        let mut index1 = tantivy::Index::open(bytes_dir)?;
        index1.set_tokenizers(tokenizer.clone());

        let (_g, dedicated_file1) = DedicatedFile::from_buffer(&buffer).await?;

        // dedicated_file 2
        let index2_data = [
            (2, "machine learning"),
            (4, "search test in index_2"),
            (6, "no document search in index_2"),
        ];
        let index2_bytes =
            create_test_index_bytes(&[index2_data[0].1, index2_data[1].1, index2_data[2].1])?;
        let mut buffer = Vec::new();
        let options = DedicatedFileBuilderOptions::default();
        let mut builder2 = DedicatedFileBuilder::new(
            Cursor::new(&mut buffer),
            options,
            1,
            true,
            b"test_lp_mixed",
        )?;
        builder2.add_pk_int(index2_data[0].0, 100, false)?;
        builder2.add_pk_int(index2_data[1].0, 100, false)?;
        builder2.add_pk_int(index2_data[2].0, 100, false)?;
        let index_map2 = create_index_map_from_buffer(index2_bytes.clone())?;
        builder2.finish(index_map2)?;
        let bytes_dir = create_bytes_directory_from_buffer(index2_bytes)?;
        let mut index2 = tantivy::Index::open(bytes_dir)?;
        index2.set_tokenizers(tokenizer.clone());

        let (_g, dedicated_file2) = DedicatedFile::from_buffer(&buffer).await?;

        // merge dedicated_file
        let iter1 = dedicated_file1.pk_iter().await?;
        let iter2 = dedicated_file2.pk_iter().await?;
        let indexes = [&index1, &index2];
        let doc_mapping = merge_indexed_pk_iterators_async(vec![iter1, iter2], &indexes).await?;

        let merger = FtsIndexMerger::new(&indexes, MmapDirectory::create_from_tempdir()?)?;
        let mut index_merge = merger.merge_with_doc_mapping(doc_mapping)?;
        index_merge.set_tokenizers(tokenizer.clone());

        let reader_merge = index_merge.reader()?;
        let searcher_merge = reader_merge.searcher();
        let body_field = index_merge.schema().get_field("body").unwrap();
        let query_parser_merge =
            tantivy::query::QueryParser::for_index(&index_merge, vec![body_field]);

        // If merge is not performed according to the sorting rules, the merged document
        // list will be (doc_id, document): (0, "hello world"),
        // (1, "tantivy search engine"),
        // (2, "full text search"), // index1 data
        // (3, "machine learning"),
        // (4, "search test in index_2"),
        // (5, "no document search in index_2"), // index2 data
        //
        // If the merge is performed according to the rules, the list should be:
        // (0, "hello world"),
        // (1, "machine learning"),
        // (2, "tantivy search engine"),
        // (3, "search test in index_2"),
        // (4, "full text search"),
        // (5, "no document search in index_2"),

        // Test search for "search" - should find 4 documents
        {
            let query = query_parser_merge.parse_query("search")?;
            let top_docs = searcher_merge.search(&query, &TopDocs::with_limit(10))?;

            let mut found_doc_id = Vec::new();
            for (_, doc_address) in top_docs {
                found_doc_id.push(doc_address.doc_id);
            }

            // Verify found PKs are correct
            let expected_doc_ids = vec![2, 4, 3, 5];
            assert_eq!(found_doc_id.len(), 4);
            assert_eq!(found_doc_id, expected_doc_ids);
        }

        // Test search for "machine" - should find only 1 document
        {
            let query = query_parser_merge.parse_query("machine")?;
            let top_docs = searcher_merge.search(&query, &TopDocs::with_limit(10))?;
            assert_eq!(top_docs.len(), 1);

            let (_, doc_address) = &top_docs[0];

            assert_eq!(doc_address.doc_id, 1); // "machine learning"
        }

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_dedicated_file_merge_with_common_pks() -> Result<()> {
        use std::io::Cursor;

        use crate::table::fts::{DedicatedFile, DedicatedFileBuilder, DedicatedFileBuilderOptions};

        let tokenizer = clara_fts::TOKENIZERS.clone();

        // dedicated_file 1
        let index1_data = [
            (b"common_pk_1", "hello world"),
            (b"common_pk_3", "tantivy search engine"),
            (b"common_pk_5", "full text search"),
        ];
        let index1_bytes =
            create_test_index_bytes(&[index1_data[0].1, index1_data[1].1, index1_data[2].1])?;
        let mut buffer = Vec::new();
        let options = DedicatedFileBuilderOptions::default();
        let mut builder1 = DedicatedFileBuilder::new(
            Cursor::new(&mut buffer),
            options,
            1,
            false,
            b"test_lp_mixed",
        )?;
        builder1.add_pk_common(index1_data[0].0, 100, false)?;
        builder1.add_pk_common(index1_data[1].0, 100, false)?;
        builder1.add_pk_common(index1_data[2].0, 100, false)?;
        let index_map = create_index_map_from_buffer(index1_bytes.clone())?;
        builder1.finish(index_map)?;
        let bytes_dir = create_bytes_directory_from_buffer(index1_bytes)?;
        let mut index1 = tantivy::Index::open(bytes_dir)?;
        index1.set_tokenizers(tokenizer.clone());

        let (_g, dedicated_file1) = DedicatedFile::from_buffer(&buffer).await?;

        // dedicated_file 2
        let index2_data = [
            (b"common_pk_2", "machine learning"),
            (b"common_pk_4", "search test in index_2"),
            (b"common_pk_6", "no document search in index_2"),
        ];
        let index2_bytes =
            create_test_index_bytes(&[index2_data[0].1, index2_data[1].1, index2_data[2].1])?;
        let mut buffer = Vec::new();
        let options = DedicatedFileBuilderOptions::default();
        let mut builder2 = DedicatedFileBuilder::new(
            Cursor::new(&mut buffer),
            options,
            1,
            false,
            b"test_lp_mixed",
        )?;
        builder2.add_pk_common(index2_data[0].0, 100, false)?;
        builder2.add_pk_common(index2_data[1].0, 100, false)?;
        builder2.add_pk_common(index2_data[2].0, 100, false)?;
        let index_map2 = create_index_map_from_buffer(index2_bytes.clone())?;
        builder2.finish(index_map2)?;
        let bytes_dir = create_bytes_directory_from_buffer(index2_bytes)?;
        let mut index2 = tantivy::Index::open(bytes_dir)?;
        index2.set_tokenizers(tokenizer.clone());

        let (_g, dedicated_file2) = DedicatedFile::from_buffer(&buffer).await?;

        // merge dedicated_file
        let iter1 = dedicated_file1.pk_iter().await?;
        let iter2 = dedicated_file2.pk_iter().await?;
        let indexes = [&index1, &index2];
        let doc_mapping = merge_indexed_pk_iterators_async(vec![iter1, iter2], &indexes).await?;

        let merger = FtsIndexMerger::new(&indexes, MmapDirectory::create_from_tempdir()?)?;
        let mut index_merge = merger.merge_with_doc_mapping(doc_mapping)?;
        index_merge.set_tokenizers(tokenizer.clone());

        let reader_merge = index_merge.reader()?;
        let searcher_merge = reader_merge.searcher();
        let body_field = index_merge.schema().get_field("body").unwrap();
        let query_parser_merge =
            tantivy::query::QueryParser::for_index(&index_merge, vec![body_field]);

        // If merge is not performed according to the sorting rules, the merged document
        // list will be (doc_id, document): (0, "hello world"),
        // (1, "tantivy search engine"),
        // (2, "full text search"), // index1 data
        // (3, "machine learning"),
        // (4, "search test in index_2"),
        // (5, "no document search in index_2"), // index2 data
        //
        // If the merge is performed according to the rules, the list should be:
        // (0, "hello world"),
        // (1, "machine learning"),
        // (2, "tantivy search engine"),
        // (3, "search test in index_2"),
        // (4, "full text search"),
        // (5, "no document search in index_2"),

        // Test search for "search" - should find 4 documents
        {
            let query = query_parser_merge.parse_query("search")?;
            let top_docs = searcher_merge.search(&query, &TopDocs::with_limit(10))?;

            let mut found_doc_id = Vec::new();
            for (_, doc_address) in top_docs {
                found_doc_id.push(doc_address.doc_id);
            }

            // Verify found PKs are correct
            let expected_doc_ids = vec![2, 4, 3, 5];
            assert_eq!(found_doc_id.len(), 4);
            assert_eq!(found_doc_id, expected_doc_ids);
        }

        // Test search for "machine" - should find only 1 document
        {
            let query = query_parser_merge.parse_query("machine")?;
            let top_docs = searcher_merge.search(&query, &TopDocs::with_limit(10))?;
            assert_eq!(top_docs.len(), 1);

            let (_, doc_address) = &top_docs[0];

            assert_eq!(doc_address.doc_id, 1); // "machine learning"
        }

        Ok(())
    }
}
