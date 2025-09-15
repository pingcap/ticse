// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use tantivy::{directory::MmapDirectory, indexer::merge_indices, Index, TantivyError};

pub struct FtsIndexMerger {
    indexes: Vec<Index>,
    directory: MmapDirectory,
}

impl FtsIndexMerger {
    pub fn new(indexes: Vec<Index>, directory: MmapDirectory) -> Self {
        Self { indexes, directory }
    }

    pub fn merge(self) -> tantivy::Result<Index> {
        let merged_index = merge_indices(&self.indexes, self.directory)?;
        let segment_count = merged_index.searchable_segment_ids()?.len();
        if segment_count != 1 {
            return tantivy::Result::Err(TantivyError::InternalError(format!(
                "Expected 1 segment, got {}",
                segment_count
            )));
        }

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

    fn create_bytes_directory_from_buffer(buffer: Vec<u8>) -> Result<BytesDirectory> {
        let decoder = clara_fts::MergedFileDecoder::from_buffer(buffer)?;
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
                // Get file content from decoder
                if let Some(owned_bytes) = decoder.get(&file_path) {
                    let data = owned_bytes.as_slice().to_vec();
                    tantivy_files.insert(key.to_string(), data);
                }
            }
        }

        create_bytes_directory_from_files(&tantivy_files)
    }

    fn create_bytes_directory_from_disk(dir: &std::path::PathBuf) -> Result<BytesDirectory> {
        let decoder = clara_fts::MergedFileDecoder::from_mmap_file(dir)?;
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
                // Get file content from decoder
                if let Some(owned_bytes) = decoder.get(&file_path) {
                    let data = owned_bytes.as_slice().to_vec();
                    tantivy_files.insert(key.to_string(), data);
                }
            }
        }

        create_bytes_directory_from_files(&tantivy_files)
    }

    // Helper function: Verify PK-doc_id mapping in the index
    fn verify_pk_doc_id_mapping(index: &Index, expected_data: &[(i64, &str)]) -> Result<()> {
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

            println!("  doc_id {} -> PK {} ✅", doc_id, pk_value);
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

        println!("  ✅ PKs correctly sorted in ascending order");
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_fts_index_merge_in_memory() -> Result<()> {
        println!("=== Starting index build and merge test ===");

        // === Build first index ===
        println!("Building index1...");
        let mut index_writer1 = IndexWriterInMemory::new("STANDARD_V1")?;
        index_writer1.add_document(1, "hello world")?;
        index_writer1.add_document(3, "tantivy search engine")?;
        index_writer1.add_document(5, "full text search")?;
        let index_data1 = index_writer1.finalize()?;
        let bytes_dir1 = create_bytes_directory_from_buffer(index_data1)?;

        let mut index1 = tantivy::Index::open(bytes_dir1)?;
        index1.set_tokenizers(clara_fts::TOKENIZERS.clone());

        // Verify PK ordering of first index
        println!("Verifying index1 PK-doc_id mapping:");
        verify_pk_doc_id_mapping(
            &index1,
            &[
                (1, "hello world"),
                (3, "tantivy search engine"),
                (5, "full text search"),
            ],
        )?;

        // === Build second index ===
        println!("Building index2...");
        let mut index_writer2 = IndexWriterInMemory::new("STANDARD_V1")?;
        index_writer2.add_document(2, "machine learning")?;
        index_writer2.add_document(4, "search test in index_2")?;
        index_writer2.add_document(6, "no document search in index_2")?;
        let index_data2 = index_writer2.finalize()?;
        let bytes_dir2 = create_bytes_directory_from_buffer(index_data2)?;

        let mut index2 = tantivy::Index::open(bytes_dir2)?;
        index2.set_tokenizers(clara_fts::TOKENIZERS.clone());

        // Verify PK ordering of second index
        println!("Verifying index2 PK-doc_id mapping:");
        verify_pk_doc_id_mapping(
            &index2,
            &[
                (2, "machine learning"),
                (4, "search test in index_2"),
                (6, "no document search in index_2"),
            ],
        )?;

        // === Merge indexes ===
        println!("=== Merging indexes ===");
        let merger =
            FtsIndexMerger::new(vec![index1, index2], MmapDirectory::create_from_tempdir()?);
        let mut index_merge = merger.merge()?;
        index_merge.set_tokenizers(clara_fts::TOKENIZERS.clone());

        // === Verify PK-doc_id constraints after merge ===
        println!("=== Verifying post-merge constraints ===");

        // Expected merged order: PKs in ascending order
        let expected_merged_data = vec![
            (1, "hello world"),
            (2, "machine learning"),
            (3, "tantivy search engine"),
            (4, "search test in index_2"),
            (5, "full text search"),
            (6, "no document search in index_2"),
        ];

        verify_pk_doc_id_mapping(&index_merge, &expected_merged_data)?;

        // === Verify search functionality remains normal after merge ===
        println!("=== Verifying search functionality ===");
        let reader_merge = index_merge.reader()?;
        let searcher_merge = reader_merge.searcher();
        let body_field = index_merge.schema().get_field("body").unwrap();
        let query_parser_merge =
            tantivy::query::QueryParser::for_index(&index_merge, vec![body_field]);

        // Test search for "search" - should find 4 documents
        {
            let query = query_parser_merge.parse_query("search")?;
            let top_docs = searcher_merge.search(&query, &TopDocs::with_limit(10))?;
            println!("Found {} results for 'search'", top_docs.len());

            let mut found_pks = Vec::new();
            for (score, doc_address) in top_docs {
                let segment_reader = searcher_merge.segment_reader(doc_address.segment_ord);
                let pk_accessor = segment_reader.fast_fields().i64("pk_dummy").unwrap();
                let pk_value = pk_accessor.values.get_val(doc_address.doc_id);
                found_pks.push(pk_value);
                println!(
                    "  Found: PK={}, doc_id={}, score={:.4}",
                    pk_value, doc_address.doc_id, score
                );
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
            println!(
                "Found for 'machine': PK={}, doc_id={}",
                pk_value, doc_address.doc_id
            );
        }

        // === Final verification: Comprehensive test of doc_id to PK mapping ===
        println!("=== Comprehensive verification: doc_id -> PK mapping ===");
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

            println!(
                "✅ doc_id {} -> PK {} (expected: {})",
                doc_id, pk_value, expected_pk
            );
        }

        println!("=== Test completed! All constraints verified successfully ===");
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_fts_index_merge_on_disk() -> Result<()> {
        println!("=== Starting index build and merge test ===");

        // === Build first index ===
        println!("Building index1...");
        let temp_dir1 = tempfile::tempdir()?;
        let mut index_writer1 = IndexWriterOnDisk::new(
            "STANDARD_V1",
            temp_dir1.path().join("test1.index").to_str().unwrap(),
        )?;
        index_writer1.add_document(1, "hello world")?;
        index_writer1.add_document(3, "tantivy search engine")?;
        index_writer1.add_document(5, "full text search")?;
        index_writer1.finalize()?;
        let bytes_dir1 = create_bytes_directory_from_disk(&temp_dir1.path().join("test1.index"))?;

        let mut index1 = tantivy::Index::open(bytes_dir1)?;
        index1.set_tokenizers(clara_fts::TOKENIZERS.clone());

        // Verify PK ordering of first index
        println!("Verifying index1 PK-doc_id mapping:");
        verify_pk_doc_id_mapping(
            &index1,
            &[
                (1, "hello world"),
                (3, "tantivy search engine"),
                (5, "full text search"),
            ],
        )?;

        // === Build second index ===
        println!("Building index2...");
        let temp_dir2 = tempfile::tempdir()?;
        let mut index_writer2 = IndexWriterOnDisk::new(
            "STANDARD_V1",
            temp_dir2.path().join("test2.index").to_str().unwrap(),
        )?;
        index_writer2.add_document(2, "machine learning")?;
        index_writer2.add_document(4, "search test in index_2")?;
        index_writer2.add_document(6, "no document search in index_2")?;
        index_writer2.finalize()?;
        let bytes_dir2 = create_bytes_directory_from_disk(&temp_dir2.path().join("test2.index"))?;

        let mut index2 = tantivy::Index::open(bytes_dir2)?;
        index2.set_tokenizers(clara_fts::TOKENIZERS.clone());

        // Verify PK ordering of second index
        println!("Verifying index2 PK-doc_id mapping:");
        verify_pk_doc_id_mapping(
            &index2,
            &[
                (2, "machine learning"),
                (4, "search test in index_2"),
                (6, "no document search in index_2"),
            ],
        )?;

        // === Merge indexes ===
        println!("=== Merging indexes ===");
        let merger =
            FtsIndexMerger::new(vec![index1, index2], MmapDirectory::create_from_tempdir()?);
        let mut index_merge = merger.merge()?;
        index_merge.set_tokenizers(clara_fts::TOKENIZERS.clone());

        // === Verify PK-doc_id constraints after merge ===
        println!("=== Verifying post-merge constraints ===");

        // Expected merged order: PKs in ascending order
        let expected_merged_data = vec![
            (1, "hello world"),
            (2, "machine learning"),
            (3, "tantivy search engine"),
            (4, "search test in index_2"),
            (5, "full text search"),
            (6, "no document search in index_2"),
        ];

        verify_pk_doc_id_mapping(&index_merge, &expected_merged_data)?;

        // === Verify search functionality remains normal after merge ===
        println!("=== Verifying search functionality ===");
        let reader_merge = index_merge.reader()?;
        let searcher_merge = reader_merge.searcher();
        let body_field = index_merge.schema().get_field("body").unwrap();
        let query_parser_merge =
            tantivy::query::QueryParser::for_index(&index_merge, vec![body_field]);

        // Test search for "search" - should find 4 documents
        {
            let query = query_parser_merge.parse_query("search")?;
            let top_docs = searcher_merge.search(&query, &TopDocs::with_limit(10))?;
            println!("Found {} results for 'search'", top_docs.len());

            let mut found_pks = Vec::new();
            for (score, doc_address) in top_docs {
                let segment_reader = searcher_merge.segment_reader(doc_address.segment_ord);
                let pk_accessor = segment_reader.fast_fields().i64("pk_dummy").unwrap();
                let pk_value = pk_accessor.values.get_val(doc_address.doc_id);
                found_pks.push(pk_value);
                println!(
                    "  Found: PK={}, doc_id={}, score={:.4}",
                    pk_value, doc_address.doc_id, score
                );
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
            println!(
                "Found for 'machine': PK={}, doc_id={}",
                pk_value, doc_address.doc_id
            );
        }

        // === Final verification: Comprehensive test of doc_id to PK mapping ===
        println!("=== Comprehensive verification: doc_id -> PK mapping ===");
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

            println!(
                "✅ doc_id {} -> PK {} (expected: {})",
                doc_id, pk_value, expected_pk
            );
        }

        println!("=== Test completed! All constraints verified successfully ===");
        Ok(())
    }
}
