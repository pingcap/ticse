// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use tantivy::{
    directory::{Directory, DirectoryClone},
    Index, TantivyError,
};

use super::iter::OrderedPkIterator;

/// Merge PK iterators and build doc_mapping for index merging.
///
/// This function performs a multi-way merge of ordered PK iterators,
/// supporting version sorting: ascending primary key, descending version.
///
/// Returns a Vec<DocAddress> that maps the new merged document order
/// to the original (segment_id, doc_id) pairs.
///
/// NOTE: This function is designed for merging FTS index files.
pub async fn merge_indexed_pk_iterators<T: OrderedPkIterator>(
    iterators: impl IntoIterator<Item = T>,
    indexes: &[&Index],
) -> tantivy::Result<Vec<tantivy::DocAddress>> {
    // Validate that each index has exactly one segment
    for (i, index) in indexes.iter().enumerate() {
        let segment_ids = index.searchable_segment_ids()?;
        if segment_ids.len() != 1 {
            return Err(TantivyError::InternalError(format!(
                "Index {} has {} segments, expected 1 segment",
                i,
                segment_ids.len()
            )));
        }
    }

    // Perform multi-way merge and build doc_mapping directly
    merge_iterators_async(iterators).await
}

/// Multi-way merge implementation that directly builds DocAddress vector.
///
/// This function merges multiple ordered iterators and constructs the final
/// doc_mapping in a single pass, avoiding intermediate data structures.
async fn merge_iterators_async<T: OrderedPkIterator>(
    iterators: impl IntoIterator<Item = T>,
) -> tantivy::Result<Vec<tantivy::DocAddress>> {
    // Wrap each iterator with its metadata: (iterator, index_id, doc_id, current_item)
    // where current_item is (pk_bytes, version)
    let mut active_iterators: Vec<(T, usize, u32, (Vec<u8>, u64))> = Vec::new();

    // Initialize: get first item from each iterator
    for (index_id, mut iterator) in iterators.into_iter().enumerate() {
        // Get the first item, converting borrowed data to owned immediately
        let first_item = {
            let next_result = iterator
                .next()
                .await
                .map_err(|e| TantivyError::InternalError(e.to_string()))?;

            next_result.map(|(pk_bytes, version, _is_deleted)| {
                (pk_bytes.to_vec(), version)
            })
        };

        if let Some((pk_bytes_owned, version)) = first_item {
            active_iterators.push((iterator, index_id, 0, (pk_bytes_owned, version)));
        }
    }

    // Pre-allocate doc_mapping with estimated capacity
    let total_capacity = active_iterators.len() * 100;
    let mut doc_mapping = Vec::with_capacity(total_capacity);

    // Multi-way merge using simple linear scan
    while !active_iterators.is_empty() {
        // Find the minimum element based on (pk_bytes, -version) ordering
        let mut min_idx = 0;
        for i in 1..active_iterators.len() {
            let (_, _, _, (pk_bytes, version)) = &active_iterators[i];
            let (_, _, _, (min_pk_bytes, min_version)) = &active_iterators[min_idx];

            // Sort by: ascending pk_bytes, then descending version
            if pk_bytes < min_pk_bytes || (pk_bytes == min_pk_bytes && version > min_version) {
                min_idx = i;
            }
        }

        // Remove the minimum element and build DocAddress directly
        let (mut iterator, index_id, doc_id, _) = active_iterators.remove(min_idx);

        // Directly construct DocAddress: segment_id = index_id (since each index has 1 segment)
        doc_mapping.push(tantivy::DocAddress::new(index_id as u32, doc_id));

        // Try to get next item from the same iterator, converting borrowed data to owned immediately
        let next_item = {
            let next_result = iterator
                .next()
                .await
                .map_err(|e| TantivyError::InternalError(e.to_string()))?;

            next_result.map(|(pk_bytes, version, _is_deleted)| {
                (pk_bytes.to_vec(), version)
            })
        };

        if let Some((pk_bytes_owned, version)) = next_item {
            active_iterators.push((iterator, index_id, doc_id + 1, (pk_bytes_owned, version)));
        }
    }

    Ok(doc_mapping)
}

/// Merge multiple tantivy indexes into a single index with custom document ordering.
///
/// This function takes a slice of tantivy Index references, merges them into a new
/// index stored in the provided directory, and uses the provided doc_mapping to
/// control the document ordering in the merged result.
///
/// # Parameters
/// - `indexes`: Source indexes to merge (must have compatible schemas)
/// - `directory`: Target directory for the merged index
/// - `doc_mapping`: Custom document ordering mapping
///
/// # Returns
/// The merged tantivy Index with a single segment containing all documents
/// in the order specified by doc_mapping.
pub fn merge_indexes<D>(
    indexes: &[&Index],
    directory: D,
    doc_mapping: Vec<tantivy::DocAddress>,
) -> tantivy::Result<Index>
where
    D: Directory + DirectoryClone,
{
    // Validate inputs
    if indexes.is_empty() {
        return Err(TantivyError::InternalError(
            "Cannot merge with no indexes".into(),
        ));
    }

    if indexes.len() == 1 {
        return Err(TantivyError::InternalError(
            "Expected 2 or more indexes, but got 1 index".into(),
        ));
    }

    // Verify schema compatibility
    let first_schema = indexes[0].schema();
    for index in &indexes[1..] {
        if index.schema() != first_schema {
            return Err(TantivyError::InternalError(
                "Cannot merge indices with different schemas".into(),
            ));
        }
    }

    // Collect all segments
    let mut all_segments = Vec::new();
    for index in indexes {
        let segments = index.searchable_segments()?;
        all_segments.extend(segments);
    }

    if all_segments.is_empty() {
        return Err(TantivyError::InternalError(
            "No segments found to merge".into(),
        ));
    }

    // Perform the merge
    use tantivy::indexer::{
        doc_id_mapping::SegmentDocIdMapping, merger::IndexMerger as TantivyIndexMerger,
    };

    let target_index = Index::create(directory.box_clone(), first_schema, indexes[0].settings().clone())?;
    let target_segment = target_index.new_segment();

    // Create SegmentDocIdMapping for custom document ordering
    // The third parameter (vec![None; ...]) represents the "alive sets" for each segment.
    // None means all documents in the segment are alive (not deleted), which is correct
    // for our use case since we're merging indexes without deletions.
    let segment_doc_id_mapping = SegmentDocIdMapping::new(
        doc_mapping,
        tantivy::indexer::doc_id_mapping::MappingType::Shuffled,
        vec![None; all_segments.len()], // All documents are alive
    );

    // Create IndexMerger with custom alive sets
    // The last parameter (vec![None; ...]) specifies which documents are alive in each segment.
    // None means all documents are alive, which is appropriate for merging without deletions.
    let merger = TantivyIndexMerger::open_with_custom_alive_set(
        target_index.schema(),
        target_index.settings().clone(),
        &all_segments,
        vec![None; all_segments.len()], // All documents are alive
    )?;

    // Create SegmentSerializer and perform the merge
    let segment_serializer =
        tantivy::indexer::SegmentSerializer::for_segment(target_segment.clone(), true)?;
    let num_docs = merger.write_with_custom_mapping(segment_serializer, segment_doc_id_mapping)?;

    // Register the new segment with the index metadata
    let segment_meta = target_index.new_segment_meta(target_segment.id(), num_docs);

    // Add the segment to the index and commit to make it searchable
    // This step is necessary to update the index metadata and make the merged
    // segment available for search operations.
    {
        let mut index_writer: tantivy::IndexWriter<tantivy::schema::TantivyDocument> =
            target_index.writer(50_000_000)?;
        index_writer.add_segment(segment_meta)?;
        index_writer.commit()?;
    }

    // Verify the merged index has exactly one segment
    let reader = target_index.reader()?;
    let searcher = reader.searcher();
    let segment_count = searcher.segment_readers().len();

    if segment_count != 1 {
        return Err(TantivyError::InternalError(format!(
            "Merged index should have exactly 1 segment, but got {}",
            segment_count
        )));
    }

    Ok(target_index)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use anyhow::{bail, Result};
    use tantivy::{collector::TopDocs, directory::MmapDirectory};

    use super::*;
    use crate::table::fts::{iter::PkReader, BytesDirectory, EDedicatedFile, EPackedFileLp};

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
        let mut index_writer = clara_fts::IndexWriterInMemory::new("STANDARD_V1")?;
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
        let res = merge_indexes(&indexes, MmapDirectory::create_from_tempdir()?, vec![]);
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
        let lp1 = match lp1 {
            EPackedFileLp::Int(lp1) => lp1,
            _ => panic!("Expected IntPk variant"),
        };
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
        let lp2 = match lp2 {
            EPackedFileLp::Int(lp2) => lp2,
            _ => panic!("Expected IntPk variant"),
        };
        let bytes_dir = create_bytes_directory_from_buffer(lp2.tantivy_index_data().to_vec())?;
        let mut index2 = tantivy::Index::open(bytes_dir)?;
        index2.set_tokenizers(tokenizer.clone());

        // merge packed_file
        let iter1 = lp1.pk_iter()?;
        let iter2 = lp2.pk_iter()?;
        let indexes = [&index1, &index2];
        let doc_mapping = merge_indexed_pk_iterators(vec![iter1, iter2], &indexes).await?;

        let mut index_merge = merge_indexes(&indexes, MmapDirectory::create_from_tempdir()?, doc_mapping)?;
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
        let lp1 = match lp1 {
            EPackedFileLp::Common(lp1) => lp1,
            _ => panic!("Expected CommonPK variant"),
        };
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
        let lp2 = match lp2 {
            EPackedFileLp::Common(lp2) => lp2,
            _ => panic!("Expected CommonPK variant"),
        };
        let bytes_dir = create_bytes_directory_from_buffer(lp2.tantivy_index_data().to_vec())?;
        let mut index2 = tantivy::Index::open(bytes_dir)?;
        index2.set_tokenizers(tokenizer.clone());

        // merge packed_file
        let iter1 = lp1.pk_iter()?;
        let iter2 = lp2.pk_iter()?;
        let indexes = [&index1, &index2];
        let doc_mapping = merge_indexed_pk_iterators(vec![iter1, iter2], &indexes).await?;

        let mut index_merge = merge_indexes(&indexes, MmapDirectory::create_from_tempdir()?, doc_mapping)?;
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

        use crate::table::fts::{
            DedicatedFile, DedicatedFileBuilder, DedicatedFileBuilderOptions, IntPk,
        };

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
        let mut builder1: DedicatedFileBuilder<_, IntPk> =
            DedicatedFileBuilder::new(Cursor::new(&mut buffer), options, 1, b"test_lp_mixed")?;
        builder1.add_pk(index1_data[0].0, 100, false)?;
        builder1.add_pk(index1_data[1].0, 100, false)?;
        builder1.add_pk(index1_data[2].0, 100, false)?;
        let index_map = create_index_map_from_buffer(index1_bytes.clone())?;
        builder1.finish(index_map)?;
        let bytes_dir = create_bytes_directory_from_buffer(index1_bytes)?;
        let mut index1 = tantivy::Index::open(bytes_dir)?;
        index1.set_tokenizers(tokenizer.clone());

        let (_g, dedicated_file1) = DedicatedFile::from_buffer(&buffer).await?;
        let dedicated_file1 = match dedicated_file1 {
            EDedicatedFile::Int(f) => f,
            _ => panic!("Expected IntPk variant"),
        };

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
        let mut builder2: DedicatedFileBuilder<_, IntPk> =
            DedicatedFileBuilder::new(Cursor::new(&mut buffer), options, 1, b"test_lp_mixed")?;
        builder2.add_pk(index2_data[0].0, 100, false)?;
        builder2.add_pk(index2_data[1].0, 100, false)?;
        builder2.add_pk(index2_data[2].0, 100, false)?;
        let index_map2 = create_index_map_from_buffer(index2_bytes.clone())?;
        builder2.finish(index_map2)?;
        let bytes_dir = create_bytes_directory_from_buffer(index2_bytes)?;
        let mut index2 = tantivy::Index::open(bytes_dir)?;
        index2.set_tokenizers(tokenizer.clone());

        let (_g, dedicated_file2) = DedicatedFile::from_buffer(&buffer).await?;
        let dedicated_file2 = match dedicated_file2 {
            EDedicatedFile::Int(f) => f,
            _ => panic!("Expected IntPk variant"),
        };

        // merge dedicated_file
        let iter1 = dedicated_file1.pk_iter()?;
        let iter2 = dedicated_file2.pk_iter()?;
        let indexes = [&index1, &index2];
        let doc_mapping = merge_indexed_pk_iterators(vec![iter1, iter2], &indexes).await?;

        let mut index_merge = merge_indexes(&indexes, MmapDirectory::create_from_tempdir()?, doc_mapping)?;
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

        use crate::table::fts::{
            CommonPk, DedicatedFile, DedicatedFileBuilder, DedicatedFileBuilderOptions,
        };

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
        let mut builder1: DedicatedFileBuilder<_, CommonPk> =
            DedicatedFileBuilder::new(Cursor::new(&mut buffer), options, 1, b"test_lp_mixed")?;
        builder1.add_pk(index1_data[0].0, 100, false)?;
        builder1.add_pk(index1_data[1].0, 100, false)?;
        builder1.add_pk(index1_data[2].0, 100, false)?;
        let index_map = create_index_map_from_buffer(index1_bytes.clone())?;
        builder1.finish(index_map)?;
        let bytes_dir = create_bytes_directory_from_buffer(index1_bytes)?;
        let mut index1 = tantivy::Index::open(bytes_dir)?;
        index1.set_tokenizers(tokenizer.clone());

        let (_g, dedicated_file1) = DedicatedFile::from_buffer(&buffer).await?;
        let dedicated_file1 = match dedicated_file1 {
            EDedicatedFile::Common(f) => f,
            _ => panic!("Expected CommonPK variant"),
        };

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
        let mut builder2: DedicatedFileBuilder<_, CommonPk> =
            DedicatedFileBuilder::new(Cursor::new(&mut buffer), options, 1, b"test_lp_mixed")?;
        builder2.add_pk(index2_data[0].0, 100, false)?;
        builder2.add_pk(index2_data[1].0, 100, false)?;
        builder2.add_pk(index2_data[2].0, 100, false)?;
        let index_map2 = create_index_map_from_buffer(index2_bytes.clone())?;
        builder2.finish(index_map2)?;
        let bytes_dir = create_bytes_directory_from_buffer(index2_bytes)?;
        let mut index2 = tantivy::Index::open(bytes_dir)?;
        index2.set_tokenizers(tokenizer.clone());

        let (_g, dedicated_file2) = DedicatedFile::from_buffer(&buffer).await?;
        let dedicated_file2 = match dedicated_file2 {
            EDedicatedFile::Common(f) => f,
            _ => panic!("Expected CommonPK variant"),
        };

        // merge dedicated_file
        let iter1 = dedicated_file1.pk_iter()?;
        let iter2 = dedicated_file2.pk_iter()?;
        let indexes = [&index1, &index2];
        let doc_mapping = merge_indexed_pk_iterators(vec![iter1, iter2], &indexes).await?;

        let mut index_merge = merge_indexes(&indexes, MmapDirectory::create_from_tempdir()?, doc_mapping)?;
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
