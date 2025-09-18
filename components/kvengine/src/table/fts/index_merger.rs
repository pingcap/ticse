// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use tantivy::{
    directory::{Directory, DirectoryClone},
    Index, TantivyError,
};

#[derive(Debug, Clone)]
pub enum PrimaryKeys {
    Integer {
        values: Vec<i64>,
        index_boundaries: Vec<usize>, // cumulative count of PKs per index
    },
    Bytes {
        data: Vec<u8>,                // all bytes concatenated
        pk_boundaries: Vec<usize>,    // boundaries between individual PKs
        index_boundaries: Vec<usize>, // boundaries between indexes (in PK count)
    },
}

impl PrimaryKeys {
    /// Get the number of indexes
    pub fn len(&self) -> usize {
        match self {
            PrimaryKeys::Integer {
                index_boundaries, ..
            } => index_boundaries.len(),
            PrimaryKeys::Bytes {
                index_boundaries, ..
            } => index_boundaries.len(),
        }
    }

    /// Check if empty
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Validate that all primary key lists are sorted
    pub fn validate_sorted(&self) -> tantivy::Result<()> {
        match self {
            PrimaryKeys::Integer {
                values,
                index_boundaries,
            } => {
                let mut start = 0;
                for (index_id, &end) in index_boundaries.iter().enumerate() {
                    let index_values = &values[start..end];
                    if !index_values.windows(2).all(|w| w[0] <= w[1]) {
                        return Err(TantivyError::InternalError(format!(
                            "Primary keys for index {} must be sorted in ascending order",
                            index_id
                        )));
                    }
                    start = end;
                }
            }
            PrimaryKeys::Bytes {
                data,
                pk_boundaries,
                index_boundaries,
            } => {
                let mut pk_start = 0;
                for (index_id, &pk_end) in index_boundaries.iter().enumerate() {
                    // Get PK boundaries for this index
                    let pk_bounds = &pk_boundaries[pk_start..pk_end];

                    // Check sorting within this index
                    for i in 1..pk_bounds.len() {
                        let prev_pk_start = if pk_start + i - 1 == 0 {
                            0
                        } else {
                            pk_bounds[i - 1]
                        };
                        let prev_pk_end = pk_bounds[i - 1];
                        let curr_pk_start = prev_pk_end;
                        let curr_pk_end = pk_bounds[i];

                        let prev_pk = &data[prev_pk_start..prev_pk_end];
                        let curr_pk = &data[curr_pk_start..curr_pk_end];

                        if prev_pk > curr_pk {
                            return Err(TantivyError::InternalError(format!(
                                "Primary keys for index {} must be sorted in ascending byte order",
                                index_id
                            )));
                        }
                    }
                    pk_start = pk_end;
                }
            }
        }
        Ok(())
    }
}

pub struct FtsIndexMerger<D> {
    indexes: Vec<Index>,
    primary_keys: PrimaryKeys,
    directory: D,
}

impl<D> FtsIndexMerger<D>
where
    D: Directory + DirectoryClone,
{
    /// Create a new FtsIndexMerger
    ///
    /// # Arguments
    /// * `indexes` - Vector of indexes to merge
    /// * `primary_keys` - Primary keys for all indexes, either Integer or Bytes
    ///   variant
    /// * `directory` - Target directory for the merged index
    fn new(indexes: Vec<Index>, primary_keys: PrimaryKeys, directory: D) -> tantivy::Result<Self> {
        if indexes.len() != primary_keys.len() {
            return Err(TantivyError::InternalError(format!(
                "Number of indexes ({}) must match number of PK lists ({})",
                indexes.len(),
                primary_keys.len()
            )));
        }
        Ok(Self {
            indexes,
            primary_keys,
            directory,
        })
    }

    /// Create a new FtsIndexMerger for integer primary keys (convenience
    /// method)
    ///
    /// # Arguments
    /// * `indexes` - Vector of indexes to merge
    /// * `index_pks` - Vector of primary key lists, one for each index, in
    ///   document order
    /// * `directory` - Target directory for the merged index
    pub fn new_with_integer_pks(
        indexes: Vec<Index>,
        index_pks: Vec<Vec<i64>>,
        directory: D,
    ) -> tantivy::Result<Self> {
        // Flatten the nested Vec structure
        let mut values = Vec::new();
        let mut index_boundaries = Vec::new();

        for pks in index_pks {
            values.extend(pks);
            index_boundaries.push(values.len());
        }

        let primary_keys = PrimaryKeys::Integer {
            values,
            index_boundaries,
        };

        Self::new(indexes, primary_keys, directory)
    }

    /// Create a new FtsIndexMerger for common primary keys (convenience method)
    ///
    /// # Arguments
    /// * `indexes` - Vector of indexes to merge
    /// * `index_pks` - Vector of primary key lists, one for each index, in
    ///   document order
    /// * `directory` - Target directory for the merged index
    pub fn new_with_byte_pks(
        indexes: Vec<Index>,
        index_pks: Vec<Vec<Vec<u8>>>,
        directory: D,
    ) -> tantivy::Result<Self> {
        // Flatten the triple-nested Vec structure
        let mut data = Vec::new();
        let mut pk_boundaries = Vec::new();
        let mut index_boundaries = Vec::new();

        for pks in index_pks {
            for pk in pks {
                data.extend(pk);
                pk_boundaries.push(data.len());
            }
            index_boundaries.push(pk_boundaries.len());
        }

        let primary_keys = PrimaryKeys::Bytes {
            data,
            pk_boundaries,
            index_boundaries,
        };

        Self::new(indexes, primary_keys, directory)
    }

    pub fn merge(self) -> tantivy::Result<Index> {
        if self.indexes.is_empty() {
            return Err(TantivyError::InternalError(
                "No indexes to merge".to_string(),
            ));
        }

        if self.indexes.len() == 1 {
            // If only one index, no merge needed, but we still need to ensure single
            // segment
            let index = self.indexes.into_iter().next().unwrap();
            let segment_count = index.searchable_segment_ids()?.len();
            if segment_count != 1 {
                return Err(TantivyError::InternalError(format!(
                    "Expected 1 segment, got {}",
                    segment_count
                )));
            }
            return Ok(index);
        }

        // Validate that all primary keys are sorted
        self.primary_keys.validate_sorted()?;

        let mappings = match &self.primary_keys {
            PrimaryKeys::Bytes {
                data,
                pk_boundaries,
                index_boundaries,
            } => self.create_byte_pk_mappings(data, pk_boundaries, index_boundaries),
            PrimaryKeys::Integer {
                values,
                index_boundaries,
            } => self.create_integer_pk_mappings(values, index_boundaries),
        };

        // Perform the actual merge using internal APIs
        self.merge_indices_with_mappings(&mappings)
    }

    /// Create document mappings for byte primary keys using k-way merge
    fn create_byte_pk_mappings(
        &self,
        data: &[u8],
        pk_boundaries: &[usize],
        index_boundaries: &[usize],
    ) -> Vec<Vec<u32>> {
        // Pre-extract PKs for each index to enable k-way merge
        let mut index_pks: Vec<Vec<(&[u8], usize, u32)>> = Vec::new();
        let mut pk_start = 0;
        let mut pk_idx = 0;

        // Extract PKs for each index separately (they are already sorted within each
        // index)
        for (index_id, &pk_end_boundary) in index_boundaries.iter().enumerate() {
            let mut current_index_pks = Vec::new();

            while pk_idx < pk_end_boundary {
                let pk_end = pk_boundaries[pk_idx];
                let pk_slice = &data[pk_start..pk_end];
                let doc_id = pk_idx
                    - (if index_id == 0 {
                        0
                    } else {
                        index_boundaries[index_id - 1]
                    });
                current_index_pks.push((pk_slice, index_id, doc_id as u32));
                pk_start = pk_end;
                pk_idx += 1;
            }

            index_pks.push(current_index_pks);
        }

        // Create peekable iterators for k-way merge
        let mut index_iterators: Vec<std::iter::Peekable<std::vec::IntoIter<(&[u8], usize, u32)>>> =
            index_pks
                .into_iter()
                .map(|pks| pks.into_iter().peekable())
                .collect();

        // K-way merge of sorted sequences
        let total_docs = pk_boundaries.len();
        let mut merged_result = Vec::with_capacity(total_docs);

        while index_iterators.iter().any(|iter| iter.len() > 0) {
            // Find the iterator with the minimum PK value using peek()
            let mut min_iter_idx = None;
            let mut min_pk: Option<&[u8]> = None;

            for (idx, iter) in index_iterators.iter_mut().enumerate() {
                if let Some((pk_slice, ..)) = iter.peek() {
                    if min_pk.is_none() || Some(*pk_slice) < min_pk {
                        min_pk = Some(*pk_slice);
                        min_iter_idx = Some(idx);
                    }
                }
            }

            if let Some(min_idx) = min_iter_idx {
                if let Some(item) = index_iterators[min_idx].next() {
                    merged_result.push(item);
                }
            } else {
                break;
            }
        }

        self.create_mappings_from_sorted(&merged_result)
    }

    /// Create document mappings for integer primary keys using k-way merge
    fn create_integer_pk_mappings(
        &self,
        values: &[i64],
        index_boundaries: &[usize],
    ) -> Vec<Vec<u32>> {
        // Pre-extract PKs for each index to enable k-way merge
        let mut index_pks: Vec<Vec<(&i64, usize, u32)>> = Vec::new();
        let mut start = 0;

        // Extract PKs for each index separately (they are already sorted within each
        // index)
        for (index_id, &end) in index_boundaries.iter().enumerate() {
            let index_values = &values[start..end];
            let current_index_pks: Vec<(&i64, usize, u32)> = index_values
                .iter()
                .enumerate()
                .map(|(doc_id, pk)| (pk, index_id, doc_id as u32))
                .collect();
            index_pks.push(current_index_pks);
            start = end;
        }

        // Create peekable iterators for k-way merge
        let mut index_iterators: Vec<std::iter::Peekable<std::vec::IntoIter<(&i64, usize, u32)>>> =
            index_pks
                .into_iter()
                .map(|pks| pks.into_iter().peekable())
                .collect();

        // K-way merge of sorted sequences
        let total_docs = values.len();
        let mut merged_result = Vec::with_capacity(total_docs);

        while index_iterators.iter().any(|iter| iter.len() > 0) {
            // Find the iterator with the minimum PK value using peek()
            let mut min_iter_idx = None;
            let mut min_pk: Option<i64> = None;

            for (idx, iter) in index_iterators.iter_mut().enumerate() {
                if let Some((pk, ..)) = iter.peek() {
                    let pk_val = **pk;
                    if min_pk.is_none() || Some(pk_val) < min_pk {
                        min_pk = Some(pk_val);
                        min_iter_idx = Some(idx);
                    }
                }
            }

            if let Some(min_idx) = min_iter_idx {
                if let Some(item) = index_iterators[min_idx].next() {
                    merged_result.push(item);
                }
            } else {
                break;
            }
        }

        self.create_mappings_from_sorted(&merged_result)
    }

    /// Create document mappings from sorted PK data
    fn create_mappings_from_sorted<T>(
        &self,
        all_pks_with_source: &[(T, usize, u32)],
    ) -> Vec<Vec<u32>> {
        // Single pass: count documents per index and collect intermediate data
        let mut index_doc_counts = vec![0; self.indexes.len()];
        let mut index_positions: Vec<Vec<(u32, u32)>> = vec![Vec::new(); self.indexes.len()];

        // Pre-calculate counts and collect data in one pass
        for (new_doc_id, (_, index_id, old_doc_id)) in all_pks_with_source.iter().enumerate() {
            index_doc_counts[*index_id] += 1;
            index_positions[*index_id].push((*old_doc_id, new_doc_id as u32));
        }

        // Pre-allocate final mappings with exact capacity and populate
        let mut mappings = Vec::with_capacity(self.indexes.len());
        for (index_id, mut positions) in index_positions.into_iter().enumerate() {
            let mut final_mapping = Vec::with_capacity(index_doc_counts[index_id]);

            if positions.is_empty() {
                mappings.push(final_mapping);
                continue;
            }

            // Sort by old_doc_id
            if positions.len() > 1 {
                positions.sort_by_cached_key(|(old_doc_id, _)| *old_doc_id);
            }

            // Extract new_doc_ids directly without intermediate collections
            final_mapping.extend(positions.into_iter().map(|(_, new_doc_id)| new_doc_id));
            mappings.push(final_mapping);
        }

        mappings
    }

    /// Verify that all indices have compatible schemas
    fn verify_schema_compatibility(&self) -> tantivy::Result<()> {
        let first_schema = self.indexes[0].schema();
        for index in &self.indexes[1..] {
            if index.schema() != first_schema {
                return Err(TantivyError::InternalError(
                    "Cannot merge indices with different schemas".to_string(),
                ));
            }
        }
        Ok(())
    }

    /// Collect all searchable segments from all indices
    fn collect_segments(&self) -> tantivy::Result<(Vec<tantivy::Segment>, Vec<usize>)> {
        let mut all_segments = Vec::new();
        let mut segments_per_index = Vec::with_capacity(self.indexes.len());

        // First pass: collect segment counts to pre-allocate
        let mut total_segments = 0;
        for index in &self.indexes {
            let segment_ids = index.searchable_segment_ids()?;
            let segment_count = segment_ids.len();
            segments_per_index.push(segment_count);
            total_segments += segment_count;
        }

        // Pre-allocate with exact capacity
        all_segments.reserve_exact(total_segments);

        // Second pass: collect actual segments
        for index in &self.indexes {
            let segments = index.searchable_segments()?;
            all_segments.extend(segments);
        }

        Ok((all_segments, segments_per_index))
    }

    /// Build document address mapping from logical mappings
    fn build_document_mapping(
        &self,
        mappings: &[Vec<u32>],
        segments_per_index: &[usize],
    ) -> Vec<tantivy::DocAddress> {
        let total_docs: usize = mappings.iter().map(|m| m.len()).sum();
        let mut new_doc_id_to_old_doc_addr = vec![tantivy::DocAddress::new(0, 0); total_docs];

        let mut segment_offset = 0u32;
        for (index_id, mapping) in mappings.iter().enumerate() {
            for (old_doc_id, &new_doc_id) in mapping.iter().enumerate() {
                new_doc_id_to_old_doc_addr[new_doc_id as usize] =
                    tantivy::DocAddress::new(segment_offset, old_doc_id as u32);
            }
            segment_offset += segments_per_index[index_id] as u32;
        }

        new_doc_id_to_old_doc_addr
    }

    /// Perform the actual index merge with custom document mapping
    fn perform_merge(
        &self,
        all_segments: &[tantivy::Segment],
        doc_mapping: Vec<tantivy::DocAddress>,
    ) -> tantivy::Result<Index> {
        use tantivy::indexer::{
            doc_id_mapping::SegmentDocIdMapping, merger::IndexMerger as TantivyIndexMerger,
        };

        let first_schema = self.indexes[0].schema();
        let first_settings = self.indexes[0].settings().clone();
        let target_index = Index::create(self.directory.box_clone(), first_schema, first_settings)?;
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
    fn verify_single_segment(&self, index: &Index) -> tantivy::Result<()> {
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

    /// Merge indices using pre-calculated document mappings
    fn merge_indices_with_mappings(&self, mappings: &[Vec<u32>]) -> tantivy::Result<Index> {
        // Step 1: Verify schema compatibility
        self.verify_schema_compatibility()?;

        // Step 2: Collect all segments
        let (all_segments, segments_per_index) = self.collect_segments()?;

        if all_segments.is_empty() {
            return Err(TantivyError::InternalError(
                "No segment have been found to merge".to_string(),
            ));
        }

        // Step 3: Build document mapping
        let doc_mapping = self.build_document_mapping(mappings, &segments_per_index);

        // Step 4: Perform the actual merge
        let merged_index = self.perform_merge(&all_segments, doc_mapping)?;

        // Step 5: Verify result
        self.verify_single_segment(&merged_index)?;

        Ok(merged_index)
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

    #[tokio::test(flavor = "multi_thread")]
    async fn test_fts_index_merge_int_pk_in_memory() -> Result<()> {
        let tokenizer = crate::table::fts::test_util::get_tokenizers();
        // Build first index
        let mut index_writer1 = IndexWriterInMemory::new("STANDARD_V1", false)?;
        index_writer1.add_document(1, "hello world")?;
        index_writer1.add_document(3, "tantivy search engine")?;
        index_writer1.add_document(5, "full text search")?;
        let index_data1 = index_writer1.finalize()?;
        let bytes_dir1 = create_bytes_directory_from_buffer(index_data1)?;

        let mut index1 = tantivy::Index::open(bytes_dir1)?;
        index1.set_tokenizers(tokenizer.clone());

        // Verify PK ordering of first index
        verify_int_pk_doc_id_mapping(
            &index1,
            &[
                (1, "hello world"),
                (3, "tantivy search engine"),
                (5, "full text search"),
            ],
        )?;

        let mut index_writer2 = IndexWriterInMemory::new("STANDARD_V1", false)?;
        index_writer2.add_document(2, "machine learning")?;
        index_writer2.add_document(4, "search test in index_2")?;
        index_writer2.add_document(6, "no document search in index_2")?;
        let index_data2 = index_writer2.finalize()?;
        let bytes_dir2 = create_bytes_directory_from_buffer(index_data2)?;

        let mut index2 = tantivy::Index::open(bytes_dir2)?;
        index2.set_tokenizers(tokenizer.clone());

        // Verify PK ordering of second index
        verify_int_pk_doc_id_mapping(
            &index2,
            &[
                (2, "machine learning"),
                (4, "search test in index_2"),
                (6, "no document search in index_2"),
            ],
        )?;

        let pks1 = vec![1, 3, 5];
        let pks2 = vec![2, 4, 6];

        let merger = FtsIndexMerger::new_with_integer_pks(
            vec![index1, index2],
            vec![pks1, pks2],
            MmapDirectory::create_from_tempdir()?,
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
        let mut index_writer1 = IndexWriterInMemory::new("STANDARD_V1", true)?;
        index_writer1.add_common_document(b"common_pk_1", "hello world")?;
        index_writer1.add_common_document(b"common_pk_3", "tantivy search engine")?;
        index_writer1.add_common_document(b"common_pk_5", "full text search")?;
        let index_data1 = index_writer1.finalize()?;
        let bytes_dir1 = create_bytes_directory_from_buffer(index_data1)?;

        let mut index1 = tantivy::Index::open(bytes_dir1)?;
        index1.set_tokenizers(tokenizer.clone());

        // Verify PK ordering of first index
        verify_common_pk_doc_id_mapping(
            &index1,
            &[
                (b"common_pk_1".to_vec(), "hello world"),
                (b"common_pk_3".to_vec(), "tantivy search engine"),
                (b"common_pk_5".to_vec(), "full text search"),
            ],
        )?;

        let mut index_writer2 = IndexWriterInMemory::new("STANDARD_V1", true)?;
        index_writer2.add_common_document(b"common_pk_2", "machine learning")?;
        index_writer2.add_common_document(b"common_pk_4", "search test in index_2")?;
        index_writer2.add_common_document(b"common_pk_6", "no document search in index_2")?;
        let index_data2 = index_writer2.finalize()?;
        let bytes_dir2 = create_bytes_directory_from_buffer(index_data2)?;

        let mut index2 = tantivy::Index::open(bytes_dir2)?;
        index2.set_tokenizers(tokenizer.clone());

        // Verify PK ordering of second index
        verify_common_pk_doc_id_mapping(
            &index2,
            &[
                (b"common_pk_2".to_vec(), "machine learning"),
                (b"common_pk_4".to_vec(), "search test in index_2"),
                (b"common_pk_6".to_vec(), "no document search in index_2"),
            ],
        )?;

        let pks1 = vec![
            b"common_pk_1".to_vec(),
            b"common_pk_3".to_vec(),
            b"common_pk_5".to_vec(),
        ];
        let pks2 = vec![
            b"common_pk_2".to_vec(),
            b"common_pk_4".to_vec(),
            b"common_pk_6".to_vec(),
        ];

        let merger = FtsIndexMerger::new_with_byte_pks(
            vec![index1, index2],
            vec![pks1, pks2],
            MmapDirectory::create_from_tempdir()?,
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
}
