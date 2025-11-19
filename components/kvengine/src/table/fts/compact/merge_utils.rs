// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use anyhow::{bail, Result};
use bytes::Bytes;
use clara_fts::{MergedFileAsDirectory, MergedFileFromDirectory, MergedFileFromRamDirectory};

/// Mapping describing how documents from source Tantivy segments should be
/// rewritten into the target index.
pub(crate) struct MergeMapping {
    pub(crate) doc_mapping: Vec<tantivy::DocAddress>,
    pub(crate) src_alive_bitsets: Vec<Option<Vec<u8>>>,
}

/// Opens a Tantivy index from merged file bytes.
pub(crate) fn open_tantivy_index_from_bytes(data: Bytes) -> Result<tantivy::Index> {
    let directory = MergedFileAsDirectory::from_bytes(data)?;
    let index = tantivy::Index::open(directory)?;
    Ok(index)
}

/// Merge one or more Tantivy indexes into a single in-memory directory using
/// the provided mapping and optional alive bitsets.
pub(crate) fn merge_tantivy_indexes(
    indexes: Vec<tantivy::Index>,
    merge_mapping: &MergeMapping,
) -> Result<MergedFileFromRamDirectory> {
    if indexes.is_empty() {
        bail!("No Tantivy indexes to merge");
    }

    for (ord, index) in indexes.iter().enumerate().skip(1) {
        if index.schema() != indexes[0].schema() {
            bail!(
                "Found mismatched Tantivy index schemas during merge at #{}",
                ord
            );
        }
        if index.settings() != indexes[0].settings() {
            bail!(
                "Found mismatched Tantivy index settings during merge at #{}",
                ord
            );
        }
    }

    let all_segments = indexes
        .iter()
        .map(|index| {
            let segments = index.searchable_segments()?;
            Ok(segments.into_iter().next().unwrap())
        })
        .collect::<Result<Vec<_>>>()?;

    let segment_count = all_segments.len();
    if merge_mapping.src_alive_bitsets.len() != segment_count {
        bail!(
            "Merge mapping segment metadata mismatch: expected {}, got {} alive sets",
            segment_count,
            merge_mapping.src_alive_bitsets.len()
        );
    }

    let src_alive_sets = merge_mapping
        .src_alive_bitsets
        .iter()
        .map(|bytes| {
            bytes.as_ref().map(|b| {
                tantivy::fastfield::AliveBitSet::open(tantivy::directory::OwnedBytes::new(
                    b.clone(),
                ))
            })
        })
        .collect();

    let doc_id_mapping = tantivy::indexer::doc_id_mapping::SegmentDocIdMapping::new(
        merge_mapping.doc_mapping.clone(),
        tantivy::indexer::doc_id_mapping::MappingType::Shuffled,
        vec![None; segment_count],
    );

    let merging_dir = MergedFileFromRamDirectory::new();
    let dir = merging_dir.directory().box_clone();

    let target_schema = indexes[0].schema();
    let target_settings = indexes[0].settings().clone();

    let merged_index =
        tantivy::Index::create(dir, target_schema.clone(), target_settings.clone())?;
    let merged_segment = merged_index.new_segment();
    let merger = tantivy::indexer::IndexMerger::open_with_custom_alive_set(
        merged_index.schema(),
        merged_index.settings().clone(),
        &all_segments,
        src_alive_sets,
    )?;
    let segment_serializer =
        tantivy::indexer::SegmentSerializer::for_segment(merged_segment.clone(), true)?;
    let num_docs = merger.write_with_custom_mapping(segment_serializer, doc_id_mapping)?;

    let segment_meta = merged_index.new_segment_meta(merged_segment.id(), num_docs);
    let index_meta = tantivy::IndexMeta {
        index_settings: target_settings,
        segments: vec![segment_meta],
        schema: target_schema,
        opstamp: 0u64,
        payload: None,
    };

    save_metas(&index_meta, merged_index.directory())?;
    drop(merged_index);
    Ok(merging_dir)
}

/// Ref:
/// https://github.com/quickwit-oss/tantivy/blob/60225bdd459dd3fd68cd5b1f70abb77ef8f92d71/src/indexer/segment_updater.rs#L38C1-L53C2
fn save_metas(metas: &tantivy::IndexMeta, directory: &dyn tantivy::Directory) -> Result<()> {
    use std::io::Write;
    let mut buffer = serde_json::to_vec_pretty(metas)?;
    writeln!(&mut buffer)?;
    directory.sync_directory()?;
    directory.atomic_write(std::path::Path::new("meta.json"), &buffer[..])?;
    Ok(())
}
