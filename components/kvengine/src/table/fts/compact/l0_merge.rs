// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cmp::{Ordering, Reverse},
    collections::{BinaryHeap, HashSet},
    io::Cursor,
};

use anyhow::{bail, Result};
use bytes::Bytes;
use clara_fts::MergedFileFromDirectory;

use crate::table::fts::{
    dedicated_file::{
        DedicatedFileBuildSummary, DedicatedFileBuilder, DedicatedFileBuilderOptions,
    },
    iter::{CommonPk, EncodedPkAt, OrderedPkIterator, PkReader},
    packed_file::{
        EPackedFileLp, PackedFile, PackedFileBuildSummary, PackedFileBuilder,
        PackedFileBuilderOptions, PackedFileLp,
    },
    IntPk, PackedFileLpPkIterator, PkType,
};

/// Options for merging FTS PackedFiles.
pub struct PackedFileMergeOpt {
    /// Maximum size for a single output PackedFile.
    /// When an output file exceeds this size, a new file will be started
    /// (after completing the current logical partition).
    pub pack_file_max_size: u64,

    /// Options for building output PackedFiles.
    /// Controls compression, block size, and other file-level settings.
    pub pack_opt: PackedFileBuilderOptions,

    /// Options for building DedicatedFiles when emitting L2 outputs.
    pub ded_opt: DedicatedFileBuilderOptions,

    /// The minimum size for a L2 logical partition.
    /// When a logical partition's total size exceeds this threshold, it will be
    /// promoted to L2 during the merge.
    pub l2_lp_min_size: u64,
}

impl Default for PackedFileMergeOpt {
    fn default() -> Self {
        Self {
            pack_file_max_size: 96 * 1024 * 1024,
            pack_opt: PackedFileBuilderOptions::default(),
            ded_opt: DedicatedFileBuilderOptions::default(),
            l2_lp_min_size: 64 * 1024 * 1024,
        }
    }
}

/// Merges FTS L0 and L1 PackedFiles into new L1/L2 outputs.
pub async fn merge_fts_l0_l1(
    source_files: &[PackedFile<()>], // L0 and L1 PackedFiles
    options: PackedFileMergeOpt,
    safe_ts: u64, // For removing tombstones
    existing_l2_lp_keys: &HashSet<Vec<u8>>,
) -> Result<MergeOutputs> {
    if source_files.is_empty() {
        return Ok(MergeOutputs::default());
    }

    struct HeapItem {
        lp: EPackedFileLp,
        src_idx: usize, // Which PackedFile does this LP come from
    }
    impl PartialEq for HeapItem {
        fn eq(&self, other: &Self) -> bool {
            self.lp.lp_key() == other.lp.lp_key()
        }
    }
    impl Eq for HeapItem {}
    impl PartialOrd for HeapItem {
        fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
            Some(self.cmp(other))
        }
    }
    impl Ord for HeapItem {
        fn cmp(&self, other: &Self) -> Ordering {
            self.lp.lp_key().cmp(other.lp.lp_key())
        }
    }

    #[derive(Clone, Copy)]
    enum LpTargetLevel {
        L1,
        L2,
    }

    let PackedFileMergeOpt {
        pack_file_max_size,
        pack_opt,
        ded_opt,
        l2_lp_min_size,
    } = options;

    // Initialize LP iterators for all source files
    let mut lp_sources = Vec::with_capacity(source_files.len());
    for file in source_files {
        lp_sources.push(file.lp_iter()?);
    }

    // Initialize LP-level min-heap
    let mut lp_heap: BinaryHeap<Reverse<HeapItem>> = BinaryHeap::new();
    for (src_idx, source) in &mut lp_sources.iter_mut().enumerate() {
        if let Some(lp) = source.next_lp().await? {
            lp_heap.push(Reverse(HeapItem { lp, src_idx }));
        }
    }

    let mut outputs = MergeOutputs::default();

    let mut l1_buffer = Vec::new();
    let mut l1_builder = PackedFileBuilder::new(Cursor::new(&mut l1_buffer), pack_opt);
    let mut lps_to_merge = Vec::with_capacity(8);

    // Main merge loop
    while let Some(Reverse(item)) = lp_heap.peek() {
        let this_lp_key = item.lp.lp_key().clone(); // lp_key is Bytes, clone is cheap

        // Collect all LPs with the same key
        lps_to_merge.clear();
        while let Some(Reverse(item)) = lp_heap.peek() {
            if item.lp.lp_key().as_ref() != this_lp_key.as_ref() {
                break;
            }
            let Reverse(item) = lp_heap.pop().unwrap();
            lps_to_merge.push(item.lp);

            // Advance this source
            if let Some(next_lp) = lp_sources[item.src_idx].next_lp().await? {
                lp_heap.push(Reverse(HeapItem {
                    lp: next_lp,
                    src_idx: item.src_idx,
                }));
            }
        }

        if lps_to_merge.is_empty() {
            continue;
        }

        check_lps_can_merge(&lps_to_merge)?;

        let lp_total_size: usize = lps_to_merge.iter().map(|lp| lp.serialized_size()).sum();
        let target_level = if existing_l2_lp_keys.contains(this_lp_key.as_ref())
            || lp_total_size as u64 >= l2_lp_min_size
        {
            LpTargetLevel::L2
        } else {
            LpTargetLevel::L1
        };

        let lp_n_docs: Vec<u32> = lps_to_merge
            .iter()
            .map(|lp| lp.props().get_n_pk())
            .collect();
        let merge_mapping = match &lps_to_merge[0] {
            EPackedFileLp::Int(_) => {
                let mut iters = Vec::with_capacity(lps_to_merge.len());
                for lp in &lps_to_merge {
                    iters.push(lp.as_int_lp()?.pk_iter()?);
                }
                compute_merge_mapping(iters, &lp_n_docs, safe_ts).await?
            }
            EPackedFileLp::Common(_) => {
                let mut iters = Vec::with_capacity(lps_to_merge.len());
                for lp in &lps_to_merge {
                    iters.push(lp.as_common_lp()?.pk_iter()?);
                }
                compute_merge_mapping(iters, &lp_n_docs, safe_ts).await?
            }
        };

        if merge_mapping.doc_mapping.is_empty() {
            // No live documents after safe_ts cleaning; skip this LP
            continue;
        }

        match target_level {
            LpTargetLevel::L1 => {
                write_lp_to_packed(&mut l1_builder, &lps_to_merge, &merge_mapping)?;

                // Check if we should start a new file
                // We check after finishing the LP to ensure we split at LP boundaries
                if l1_builder.written_size() > pack_file_max_size {
                    let summary = l1_builder.finish()?;
                    check_new_packed(&summary)?;
                    let data = Bytes::from(std::mem::take(&mut l1_buffer));
                    outputs.l1_files.push(L1FileOutput { data, summary });
                    l1_builder = PackedFileBuilder::new(Cursor::new(&mut l1_buffer), pack_opt);
                }
            }
            LpTargetLevel::L2 => {
                let (data, summary) =
                    write_lp_to_dedicated(&lps_to_merge, &merge_mapping, ded_opt)?;
                outputs.l2_files.push(L2FileOutput {
                    lp_key: this_lp_key.clone(),
                    data,
                    summary,
                });
            }
        }
    }

    {
        let summary = l1_builder.finish()?;
        if summary.props.total_keys > 0 {
            check_new_packed(&summary)?;
            let data = Bytes::from(l1_buffer);
            outputs.l1_files.push(L1FileOutput { data, summary });
        }
    }

    Ok(outputs)
}

/// Outputs produced by merging L0/L1 files.
#[derive(Default, Debug)]
pub struct MergeOutputs {
    pub l1_files: Vec<L1FileOutput>,
    pub l2_files: Vec<L2FileOutput>,
}

/// Represents a newly built L1 PackedFile.
#[derive(Debug)]
pub struct L1FileOutput {
    pub data: Bytes,
    pub summary: PackedFileBuildSummary,
}

/// Represents a newly built L2 DedicatedFile for a specific logical partition.
#[derive(Debug)]
pub struct L2FileOutput {
    pub lp_key: Bytes,
    pub data: Bytes,
    pub summary: DedicatedFileBuildSummary,
}

/// Compute the merge mapping by determining the order of PKs across
/// all LPs. Returns a list of mappings indicating which LP and which PK index
/// each merged PK comes from.
struct MergeMapping {
    doc_mapping: Vec<tantivy::DocAddress>,
    src_alive_bitsets: Vec<Option<Vec<u8>>>,
}

async fn compute_merge_mapping<Pk: PkType>(
    mut lp_iters: Vec<PackedFileLpPkIterator<Pk>>,
    lp_n_docs: &[u32],
    safe_ts: u64,
) -> Result<MergeMapping>
where
    PackedFileLp<Pk>: EncodedPkAt<Pk>,
{
    /// Item for PK-level min-heap, ordered by PK asc, version desc.
    struct PkHeapItem {
        // Order Fields
        pk_encoded: Bytes,
        version: u64,

        // Source Info
        is_deleted: bool,
        addr: tantivy::DocAddress,
    }
    impl PartialEq for PkHeapItem {
        fn eq(&self, other: &Self) -> bool {
            self.pk_encoded == other.pk_encoded && self.version == other.version
        }
    }
    impl Eq for PkHeapItem {}
    impl PartialOrd for PkHeapItem {
        fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
            Some(self.cmp(other))
        }
    }
    impl Ord for PkHeapItem {
        fn cmp(&self, other: &Self) -> Ordering {
            // Order by PK ascending, version descending
            self.pk_encoded
                .cmp(&other.pk_encoded)
                .then_with(|| other.version.cmp(&self.version))
        }
    }

    let lp_len = lp_iters.len();
    if lp_n_docs.len() != lp_len {
        bail!(
            "Mismatch between iterators len ({}) and segment metadata len ({})",
            lp_len,
            lp_n_docs.len()
        );
    }

    if lp_iters.is_empty() {
        return Ok(MergeMapping {
            doc_mapping: Vec::new(),
            src_alive_bitsets: Vec::new(),
        });
    }

    // Note: Each LP only contains one Tantivy index, and each Tantivy index only
    // contains one Tantivy segment.

    // safe_ts cleaning rule:
    // For the first version < safe_ts, it should be kept if not deleted.
    // For the remaining versions < safe_ts, they should be pruned.
    // If the first version < safe_ts is deleted, all should be pruned.
    enum TailState {
        NeedLowerVersion,
        PruneRemaining,
    }

    // The two fields below are used for pruning versions < safe_ts.
    let mut current_pk: Option<Bytes> = None;
    let mut tail_state = TailState::NeedLowerVersion;

    let mut doc_mapping = Vec::new();
    let mut alive_bitsets: Vec<Option<tantivy::common::BitSet>> = vec![None; lp_len];
    let mut heap: BinaryHeap<Reverse<PkHeapItem>> = BinaryHeap::new();

    // Initialize heap with first item from each iterator
    for (ord, iter) in lp_iters.iter_mut().enumerate() {
        if let Some((pk_encoded, version, is_deleted)) = iter.next().await? {
            heap.push(Reverse(PkHeapItem {
                pk_encoded,
                version,
                is_deleted: is_deleted != 0,
                addr: tantivy::DocAddress {
                    segment_ord: ord as u32,
                    doc_id: 0,
                },
            }));
        }
    }

    // K-way merge using BinaryHeap
    while let Some(item) = heap.pop() {
        let PkHeapItem {
            pk_encoded,
            version,
            is_deleted,
            addr,
        } = item.0;

        if current_pk
            .as_ref()
            .map_or(true, |pk| pk.as_ref() != pk_encoded.as_ref())
        {
            current_pk = Some(pk_encoded.clone());
            tail_state = TailState::NeedLowerVersion;
        }

        let seg_idx = addr.segment_ord as usize;
        let max_doc = lp_n_docs[seg_idx];
        if addr.doc_id >= max_doc {
            bail!(
                "Doc mapping references invalid doc {} >= max_doc {} for segment {}",
                addr.doc_id,
                max_doc,
                seg_idx
            );
        }

        let mut keep_doc = true;
        if version < safe_ts {
            match tail_state {
                TailState::NeedLowerVersion => {
                    tail_state = TailState::PruneRemaining;
                    keep_doc = !is_deleted;
                }
                TailState::PruneRemaining => {
                    keep_doc = false;
                }
            }
        }

        if keep_doc {
            doc_mapping.push(addr);
        } else {
            let bitset = alive_bitsets[seg_idx]
                .get_or_insert_with(|| tantivy::common::BitSet::with_max_value_and_full(max_doc));
            bitset.remove(addr.doc_id);
        }

        if let Some((next_pk_encoded, next_version, is_deleted)) =
            lp_iters[addr.segment_ord as usize].next().await?
        {
            let next_item = PkHeapItem {
                pk_encoded: next_pk_encoded,
                version: next_version,
                is_deleted: is_deleted != 0,
                addr: tantivy::DocAddress {
                    segment_ord: addr.segment_ord,
                    doc_id: addr.doc_id + 1,
                },
            };
            heap.push(Reverse(next_item));
        }
    }

    let mut alive_bitset_bytes = Vec::with_capacity(lp_len);
    for idx in 0..lp_len {
        if let Some(bitset) = alive_bitsets[idx].take() {
            let mut buffer = Vec::new();
            bitset.serialize(&mut buffer)?;
            alive_bitset_bytes.push(Some(buffer));
        } else {
            alive_bitset_bytes.push(None);
        }
    }

    Ok(MergeMapping {
        doc_mapping,
        src_alive_bitsets: alive_bitset_bytes,
    })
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

fn merge_tantivy_indexes(
    indexes: impl IntoIterator<Item = Bytes>,
    merge_mapping: &MergeMapping,
) -> Result<clara_fts::MergedFileFromRamDirectory> {
    let tantivy_indexes_bytes = indexes.into_iter().collect::<Vec<_>>();
    if tantivy_indexes_bytes.is_empty() {
        bail!("No Tantivy indexes to merge");
    }

    let tantivy_indexes = tantivy_indexes_bytes
        .into_iter()
        .enumerate()
        .map(|(ord, data)| {
            let directory = clara_fts::MergedFileAsDirectory::from_bytes(data)?;
            let index = tantivy::Index::open(directory)?;
            let index_meta = index.load_metas()?;
            if index_meta.segments.len() != 1 {
                bail!(
                    "Expected 1 Tantivy Segment during merge at #{}, found {} Tantivy segments",
                    ord,
                    index_meta.segments.len()
                );
            }
            Ok(index)
        })
        .collect::<Result<Vec<_>>>()?;

    // Verify all indexes have the same schema and same settings
    for (ord, index) in tantivy_indexes.iter().enumerate().skip(1) {
        if index.schema() != tantivy_indexes[0].schema() {
            bail!(
                "Found mismatched Tantivy index schemas during merge at #{}",
                ord
            );
        }
        if index.settings() != tantivy_indexes[0].settings() {
            bail!(
                "Found mismatched Tantivy index settings during merge at #{}",
                ord
            );
        }
    }

    let all_segments = tantivy_indexes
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

    let merging_dir = clara_fts::MergedFileFromRamDirectory::new();
    let dir = merging_dir.directory().box_clone();

    let target_schema = tantivy_indexes[0].schema();
    let target_settings = tantivy_indexes[0].settings().clone();

    let mut merged_index =
        tantivy::Index::create(dir, target_schema.clone(), target_settings.clone())?;
    let merged_segment = merged_index.new_segment();
    let merged_segment_id = merged_segment.id();
    let merger = tantivy::indexer::IndexMerger::open_with_custom_alive_set(
        merged_index.schema(),
        merged_index.settings().clone(),
        &all_segments,
        src_alive_sets,
    )?;
    let segment_serializer =
        tantivy::indexer::SegmentSerializer::for_segment(merged_segment, true)?;
    let num_docs = merger.write_with_custom_mapping(segment_serializer, doc_id_mapping)?;

    let segment_meta = merged_index.new_segment_meta(merged_segment_id, num_docs);

    let index_meta = tantivy::IndexMeta {
        index_settings: target_settings,
        segments: vec![segment_meta],
        schema: target_schema,
        opstamp: 0u64,
        payload: None,
    };

    save_metas(&index_meta, merged_index.directory_mut())?;
    drop(merged_index);
    Ok(merging_dir)
}

/// Validates that all LPs have consistent properties so that they can be
/// merged.
fn check_lps_can_merge(lps: &[EPackedFileLp]) -> Result<()> {
    if lps.is_empty() {
        bail!("No LPs to merge");
    }
    let first_lp = &lps[0];
    for (idx, lp) in lps.iter().enumerate().skip(1) {
        if lp.props().get_is_int_handle() != first_lp.props().get_is_int_handle() {
            bail!(
                "Expected is_int_handle={} for all LPs, but found is_int_handle={} at index {} (lp_key: {}, table_id: {})",
                first_lp.props().get_is_int_handle(),
                lp.props().get_is_int_handle(),
                idx,
                hexhex::hex(lp.lp_key().as_ref()),
                lp.props().get_table_id()
            );
        }
        if lp.props().get_table_id() != first_lp.props().get_table_id() {
            bail!(
                "Expected table_id={} for all LPs, but found table_id={} at index {} (lp_key: {})",
                first_lp.props().get_table_id(),
                lp.props().get_table_id(),
                idx,
                hexhex::hex(lp.lp_key().as_ref())
            );
        }
        if lp.lp_key() != first_lp.lp_key() {
            bail!(
                "Expected lp_key={} for all LPs, but found lp_key={} at index {} (table_id: {})",
                hexhex::hex(first_lp.lp_key().as_ref()),
                hexhex::hex(lp.lp_key().as_ref()),
                idx,
                lp.props().get_table_id()
            );
        }
    }
    Ok(())
}

/// Validates a PackedFile is valid to be included in the level.
fn check_new_packed(summary: &PackedFileBuildSummary) -> Result<()> {
    if summary.props.total_keys == 0 {
        bail!("Unexpected empty PackedFile generated during merge");
    }
    if summary.props.smallest_key.is_empty() || summary.props.largest_key.is_empty() {
        bail!("Unexpected empty smallest/largest row key in the props");
    }
    if summary.props.smallest_lp_key.is_empty() || summary.props.largest_lp_key.is_empty() {
        bail!("Unexpected empty smallest/largest LP key in the props");
    }
    Ok(())
}

/// Merge multiple LPs into a PackedFile.
fn write_lp_to_packed<W: std::io::Write>(
    builder: &mut PackedFileBuilder<W>,
    lps: &[EPackedFileLp],
    merge_mapping: &MergeMapping,
) -> Result<()> {
    let first_lp = &lps[0];
    builder.start_lp(
        first_lp.props().get_table_id(),
        first_lp.props().get_is_int_handle(),
        first_lp.lp_key(),
    )?;

    match first_lp {
        EPackedFileLp::Int(_) => {
            for mapping in &merge_mapping.doc_mapping {
                let lp = lps[mapping.segment_ord as usize].as_int_lp()?;
                let pk_encoded = lp.encoded_pk_at(mapping.doc_id as usize)?;
                let version = lp.version_at(mapping.doc_id as usize);
                let is_deleted = lp.is_deleted_at(mapping.doc_id as usize);
                let pk = IntPk::decode(pk_encoded.as_ref())?;
                builder.add_pk_int(pk, version, is_deleted != 0)?;
            }
        }
        EPackedFileLp::Common(_) => {
            for mapping in &merge_mapping.doc_mapping {
                let lp = lps[mapping.segment_ord as usize].as_common_lp()?;
                let pk_encoded = lp.encoded_pk_at(mapping.doc_id as usize)?;
                let version = lp.version_at(mapping.doc_id as usize);
                let is_deleted = lp.is_deleted_at(mapping.doc_id as usize);
                builder.add_pk_common(&pk_encoded, version, is_deleted != 0)?;
            }
        }
    }

    let dir = merge_tantivy_indexes(
        lps.iter().map(|lp| lp.tantivy_index_data().clone()),
        merge_mapping,
    )?;
    let bytes = dir.merge_files_to_buffer()?;
    builder.set_tantivy_index(bytes.as_ref())?;
    builder.finish_lp()?;
    Ok(())
}

/// Merge multiple LPs into a new DedicatedFile.
fn write_lp_to_dedicated(
    lps: &[EPackedFileLp],
    merge_mapping: &MergeMapping,
    opt: DedicatedFileBuilderOptions,
) -> Result<(Bytes, DedicatedFileBuildSummary)> {
    let first_lp = &lps[0];
    let lp_key = first_lp.lp_key();
    let table_id = first_lp.props().get_table_id();
    let mut buffer = Vec::new();

    if first_lp.props().get_is_int_handle() {
        let mut builder: DedicatedFileBuilder<_, IntPk> =
            DedicatedFileBuilder::new(Cursor::new(&mut buffer), opt, table_id, lp_key.as_ref())?;
        for mapping in &merge_mapping.doc_mapping {
            let lp = lps[mapping.segment_ord as usize].as_int_lp()?;
            let pk_encoded = lp.encoded_pk_at(mapping.doc_id as usize)?;
            let version = lp.version_at(mapping.doc_id as usize);
            let is_deleted = lp.is_deleted_at(mapping.doc_id as usize);
            let pk = IntPk::decode(pk_encoded.as_ref())?;
            builder.add_pk(pk, version, is_deleted != 0)?;
        }
        let dir = merge_tantivy_indexes(
            lps.iter().map(|lp| lp.tantivy_index_data().clone()),
            merge_mapping,
        )?;
        let summary = builder.finish(dir.tracked_directory())?;
        Ok((Bytes::from(buffer), summary))
    } else {
        let mut builder: DedicatedFileBuilder<_, CommonPk> =
            DedicatedFileBuilder::new(Cursor::new(&mut buffer), opt, table_id, lp_key.as_ref())?;
        for mapping in &merge_mapping.doc_mapping {
            let lp = lps[mapping.segment_ord as usize].as_common_lp()?;
            let pk_encoded = lp.encoded_pk_at(mapping.doc_id as usize)?;
            let version = lp.version_at(mapping.doc_id as usize);
            let is_deleted = lp.is_deleted_at(mapping.doc_id as usize);
            builder.add_pk(pk_encoded.as_ref(), version, is_deleted != 0)?;
        }
        let dir = merge_tantivy_indexes(
            lps.iter().map(|lp| lp.tantivy_index_data().clone()),
            merge_mapping,
        )?;
        let summary = builder.finish(dir.tracked_directory())?;
        Ok((Bytes::from(buffer), summary))
    }
}
