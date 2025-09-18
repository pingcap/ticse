// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use tantivy::{
    directory::{Directory, DirectoryClone},
    Index, TantivyError,
};

/// Sorted PK and doc_mapping results
#[derive(Debug)]
pub struct SortedPkResult {
    pub merged_pks: MergedPks,
    pub doc_mapping: Vec<tantivy::DocAddress>,
}

/// Merged PK data, including version information
#[derive(Debug)]
pub enum MergedPks {
    Integer(Vec<(i64, u64)>),      // (pk, version)
    CommonPk(Vec<(Vec<u8>, u64)>), // (pk, version)
}

/// Supported PK types, including version information
#[derive(Debug)]
pub enum PkType<'a> {
    Integer {
        pks: &'a [&'a Vec<i64>],
        versions: &'a [&'a Vec<u64>],
    },
    CommonPk {
        pks: &'a [&'a Vec<u8>],
        versions: &'a [&'a Vec<u64>],
        pk_common_offsets: &'a [&'a Vec<u64>],
    },
}

/// Sort PKs and build doc_mapping
/// Supports version sorting: ascending primary key, descending version
///
/// `Note:` This sorting function is only used in the merging process of FTS
/// index files.
pub fn sort_pks(pk_type: PkType<'_>, indexes: &[&Index]) -> tantivy::Result<SortedPkResult> {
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
    match pk_type {
        PkType::Integer { pks, versions } => {
            sort_integer_pks_with_versions(pks, versions, segments_per_index.as_slice())
        }
        PkType::CommonPk {
            pks,
            versions,
            pk_common_offsets,
        } => sort_common_pks_with_offsets(
            pks,
            versions,
            pk_common_offsets,
            segments_per_index.as_slice(),
        ),
    }
}

fn sort_integer_pks_with_versions(
    pks: &[&Vec<i64>],
    versions: &[&Vec<u64>],
    segments_per_index: &[usize],
) -> tantivy::Result<SortedPkResult> {
    if pks.len() != versions.len() {
        return Err(TantivyError::InternalError(format!(
            "PKs and versions length mismatch: {} vs {}",
            pks.len(),
            versions.len()
        )));
    }

    // Collect all (pk, version, index_id, doc_id) quads
    let total_capacity: usize = pks.iter().map(|pk_vec| pk_vec.len()).sum();
    let mut all_entries = Vec::with_capacity(total_capacity);
    for (index_id, (pk_vec, version_vec)) in pks.iter().zip(versions.iter()).enumerate() {
        if pk_vec.len() != version_vec.len() {
            return Err(TantivyError::InternalError(format!(
                "Index {} pk and version length mismatch: {} vs {}",
                index_id,
                pk_vec.len(),
                version_vec.len()
            )));
        }

        for (doc_id, (&pk, &version)) in pk_vec.iter().zip(version_vec.iter()).enumerate() {
            all_entries.push((pk, version, index_id, doc_id as u32));
        }
    }

    // Sorting: primary key ascending, version descending
    all_entries.sort_by(|a, b| {
        a.0.cmp(&b.0)  // pk ascending
            .then_with(|| b.1.cmp(&a.1)) // version descending
    });

    // building result
    let merged_pks = all_entries
        .iter()
        .map(|(pk, version, ..)| (*pk, *version))
        .collect();

    let doc_mapping = build_doc_mapping_from_sorted_entries(&all_entries, segments_per_index);

    Ok(SortedPkResult {
        merged_pks: MergedPks::Integer(merged_pks),
        doc_mapping,
    })
}

fn sort_common_pks_with_offsets(
    pks: &[&Vec<u8>],
    versions: &[&Vec<u64>],
    pk_common_offsets: &[&Vec<u64>],
    segments_per_index: &[usize],
) -> tantivy::Result<SortedPkResult> {
    if pks.len() != versions.len() || pks.len() != pk_common_offsets.len() {
        return Err(TantivyError::InternalError(format!(
            "PKs, versions and pk_common_offsets length mismatch: {} vs {} vs {}",
            pks.len(),
            versions.len(),
            pk_common_offsets.len()
        )));
    }

    // Collect all common_pk units
    let total_capacity: usize = versions.iter().map(|version_vec| version_vec.len()).sum();
    let mut all_common_pk_entries = Vec::with_capacity(total_capacity);

    for (index_id, ((pk_bytes, version_vec), offset_vec)) in pks
        .iter()
        .zip(versions.iter())
        .zip(pk_common_offsets.iter())
        .enumerate()
    {
        // The length of pk_common_offsets should be the number of PKs extracted plus 1
        if offset_vec.len() < 2 {
            return Err(TantivyError::InternalError(format!(
                "Index {} pk_common_offsets length should be at least 2, got {}",
                index_id,
                offset_vec.len()
            )));
        }

        let num_pks = offset_vec.len() - 1;
        if version_vec.len() != num_pks {
            return Err(TantivyError::InternalError(format!(
                "Index {} version length should match number of PKs: {} vs {}",
                index_id,
                version_vec.len(),
                num_pks
            )));
        }

        // Extract each common_pk from the serialized byte array according to the offset
        for pk_idx in 0..num_pks {
            let start_offset = offset_vec[pk_idx] as usize;
            let end_offset = offset_vec[pk_idx + 1] as usize;

            if start_offset > end_offset {
                return Err(TantivyError::InternalError(format!(
                    "Invalid offset range: {}..{} for pk_idx {}",
                    start_offset, end_offset, pk_idx
                )));
            }

            if end_offset > pk_bytes.len() {
                return Err(TantivyError::InternalError(format!(
                    "end_offset {} > pk_bytes.len() {} for pk_idx {}",
                    end_offset,
                    pk_bytes.len(),
                    pk_idx
                )));
            }

            // Extract PK from byte array
            let pk_slice = &pk_bytes[start_offset..end_offset];
            let version = version_vec[pk_idx];

            // Use pk_idx as doc_id, as this corresponds to the actual document index
            all_common_pk_entries.push((pk_slice, version, index_id, pk_idx as u32));
        }
    }

    // Sorting: byte order ascending, version order descending
    all_common_pk_entries.sort_by(|a, b| {
        a.0.cmp(b.0)  // pk ascending
            .then_with(|| b.1.cmp(&a.1)) // version descending
    });

    // building result
    let merged_pks = all_common_pk_entries
        .iter()
        .map(|(pk_slice, version, ..)| (pk_slice.to_vec(), *version))
        .collect();

    let doc_mapping =
        build_doc_mapping_from_sorted_entries(&all_common_pk_entries, segments_per_index);

    Ok(SortedPkResult {
        merged_pks: MergedPks::CommonPk(merged_pks),
        doc_mapping,
    })
}

/// Build doc_mapping from sorted entries
fn build_doc_mapping_from_sorted_entries<T>(
    sorted_entries: &[(T, u64, usize, u32)],
    segments_per_index: &[usize],
) -> Vec<tantivy::DocAddress> {
    // Calculating segment offsets
    let mut segment_offsets = Vec::with_capacity(segments_per_index.len());
    let mut offset = 0u32;
    for &segment_count in segments_per_index {
        segment_offsets.push(offset);
        offset += segment_count as u32;
    }

    // Building DocAddress with pre-allocated capacity
    let mut doc_mapping = Vec::with_capacity(sorted_entries.len());
    for (_, _, index_id, doc_id) in sorted_entries {
        let segment_offset = segment_offsets[*index_id];
        doc_mapping.push(tantivy::DocAddress::new(segment_offset, *doc_id));
    }
    doc_mapping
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
        let version1 = vec![0, 0, 0];
        let index2_data = [
            (2, "machine learning"),
            (4, "search test in index_2"),
            (6, "no document search in index_2"),
        ];
        let version2 = vec![0, 0, 0];

        // Create indexes
        let index1 = create_test_index_with_int_pks(&index1_data, &tokenizer)?;
        let index2 = create_test_index_with_int_pks(&index2_data, &tokenizer)?;

        // Verify individual indexes
        verify_int_pk_doc_id_mapping(&index1, &index1_data)?;
        verify_int_pk_doc_id_mapping(&index2, &index2_data)?;

        // Use the simplified API with external doc_mapping
        let indexes = [&index1, &index2];

        let versions = [&version1, &version2];
        let pks1: Vec<i64> = index1_data.iter().map(|&(pk, _)| pk).collect();
        let pks2: Vec<i64> = index2_data.iter().map(|&(pk, _)| pk).collect();

        let pk_type = PkType::Integer {
            pks: &[&pks1, &pks2],
            versions: &versions,
        };
        let sorted_result = sort_pks(pk_type, &indexes)?;

        let merger = FtsIndexMerger::new(&indexes, MmapDirectory::create_from_tempdir()?)?;
        let mut index_merge = merger.merge_with_doc_mapping(sorted_result.doc_mapping)?;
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
        let version1 = vec![0, 0, 0];
        let index2_data = [
            (b"common_pk_2".as_ref(), "machine learning"),
            (b"common_pk_4".as_ref(), "search test in index_2"),
            (b"common_pk_6".as_ref(), "no document search in index_2"),
        ];
        let version2 = vec![0, 0, 0];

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

        // Use the simplified API with external doc_mapping
        let indexes = [&index1, &index2];

        let versions = [&version1, &version2];

        let mut serialized_pks1 = Vec::new();
        serialized_pks1.extend_from_slice(b"common_pk_1"); // 0..11
        serialized_pks1.extend_from_slice(b"common_pk_3"); // 11..22
        serialized_pks1.extend_from_slice(b"common_pk_5"); // 22..33
        let pks_offset1: Vec<u64> = vec![0, 11, 22, 33];

        let mut serialized_pks2 = Vec::new();
        serialized_pks2.extend_from_slice(b"common_pk_2"); // 0..11
        serialized_pks2.extend_from_slice(b"common_pk_4"); // 11..22
        serialized_pks2.extend_from_slice(b"common_pk_6"); // 22..33
        let pks_offset2: Vec<u64> = vec![0, 11, 22, 33];

        let pk_type = PkType::CommonPk {
            pks: &[&serialized_pks1, &serialized_pks2],
            versions: &versions,
            pk_common_offsets: &[&pks_offset1, &pks_offset2],
        };

        let sorted_result = sort_pks(pk_type, &indexes)?;

        let merger = FtsIndexMerger::new(&indexes, MmapDirectory::create_from_tempdir()?)?;
        let mut index_merge = merger.merge_with_doc_mapping(sorted_result.doc_mapping)?;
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

        let indexes = [&index1];
        let res = FtsIndexMerger::new(&indexes, MmapDirectory::create_from_tempdir()?);
        assert!(res.is_err());

        Ok(())
    }
}
