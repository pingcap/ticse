// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::io::Cursor;

use anyhow::{anyhow, bail, Result};
use bytes::Bytes;
use clara_fts::MergedFileFromDirectory;
use tidb_query_datatype::codec::table::{append_common_handle_row_key, append_row_key};

use super::merge_utils::{merge_tantivy_indexes, open_tantivy_index_from_bytes, MergeMapping};
use crate::table::fts::{
    dedicated_file::{
        DedicatedFile, DedicatedFileBuildSummary, DedicatedFileBuilder,
        DedicatedFileBuilderOptions, EDedicatedFile,
    },
    iter::{CommonPk, IntPk, OrderedPkIterator, PkReader, PkType},
    packed_file::{
        EPackedFileLp, PackedFile, PackedFileBuildSummary, PackedFileBuilder,
        PackedFileBuilderOptions,
    },
};

/// Key range used by trim overbound. Start is inclusive, end is exclusive when
/// provided.
#[derive(Clone, Debug, Default)]
pub struct KeyRange {
    pub start: Option<Vec<u8>>,
    pub end: Option<Vec<u8>>,
}

impl KeyRange {
    fn contains(&self, key: &[u8]) -> bool {
        if let Some(start) = &self.start {
            if key < start.as_slice() {
                return false;
            }
        }
        if let Some(end) = &self.end {
            if key >= end.as_slice() {
                return false;
            }
        }
        true
    }

    fn validate(&self) -> Result<()> {
        if let (Some(start), Some(end)) = (&self.start, &self.end) {
            if start >= end {
                bail!("invalid key range: start must be smaller than end");
            }
        }
        Ok(())
    }
}

/// Specification for in-place compaction.
#[derive(Clone, Debug)]
pub enum InplaceSpec {
    TrimOverbound(KeyRange),
    TruncateTs { truncate_ts: u64 },
    DestroyRange { prefixes: Vec<Vec<u8>> },
}

/// Result of rewriting a file in-place.
pub enum InplaceResult<S> {
    NoChange,
    Rewritten { data: Bytes, summary: S },
    Removed,
}

pub type PackedInplaceResult = InplaceResult<PackedFileBuildSummary>;
pub type DedicatedInplaceResult = InplaceResult<DedicatedFileBuildSummary>;

/// Rewrite a packed file by trim_overbound/truncate_ts/destroy_range.
pub async fn rewrite_packed_file(
    source: &PackedFile<()>,
    spec: &InplaceSpec,
    options: &PackedFileBuilderOptions,
) -> Result<PackedInplaceResult> {
    validate_range_if_needed(spec)?;
    let mut lp_iter = source.lp_iter()?;
    let mut buffer = Vec::new();
    let mut builder = PackedFileBuilder::new(Cursor::new(&mut buffer), *options);
    let mut wrote_lp = 0usize;
    let mut changed = false;
    let mut saw_input = false;

    while let Some(lp) = lp_iter.next_lp().await? {
        saw_input = true;
        let lp_result = filter_packed_lp(&lp, spec).await?;
        match lp_result {
            FilteredLp::Empty { total_docs } => {
                if total_docs > 0 {
                    changed = true;
                }
            }
            FilteredLp::Int {
                entries,
                doc_ids,
                total_docs,
            } => {
                let lp_changed = rewrite_filtered_lp(
                    &mut builder,
                    &lp,
                    true,
                    entries,
                    doc_ids,
                    total_docs,
                    |builder, entry| {
                        builder.add_pk_int(entry.handle, entry.version, entry.is_deleted)
                    },
                )
                .await?;
                wrote_lp += 1;
                if lp_changed {
                    changed = true;
                }
            }
            FilteredLp::Common {
                entries,
                doc_ids,
                total_docs,
            } => {
                let lp_changed = rewrite_filtered_lp(
                    &mut builder,
                    &lp,
                    false,
                    entries,
                    doc_ids,
                    total_docs,
                    |builder, entry| {
                        builder.add_pk_common(entry.pk.as_ref(), entry.version, entry.is_deleted)
                    },
                )
                .await?;
                wrote_lp += 1;
                if lp_changed {
                    changed = true;
                }
            }
        }
    }

    if wrote_lp == 0 {
        if changed {
            return Ok(InplaceResult::Removed);
        }
        if saw_input {
            return Ok(InplaceResult::NoChange);
        }
        return Ok(InplaceResult::NoChange);
    }

    if !changed {
        return Ok(InplaceResult::NoChange);
    }

    let summary = builder.finish()?;
    Ok(InplaceResult::Rewritten {
        data: Bytes::from(buffer),
        summary,
    })
}

/// Rewrite a dedicated file via trim_overbound/truncate_ts/destroy_range.
pub async fn rewrite_dedicated_file<Info: Clone>(
    file: &EDedicatedFile<Info>,
    spec: &InplaceSpec,
    options: &DedicatedFileBuilderOptions,
) -> Result<DedicatedInplaceResult> {
    validate_range_if_needed(spec)?;
    match file {
        EDedicatedFile::Int(inner) => rewrite_dedicated_int(inner, spec, options).await,
        EDedicatedFile::Common(inner) => rewrite_dedicated_common(inner, spec, options).await,
    }
}

/// Helper function to rewrite a filtered LP.
async fn rewrite_filtered_lp<Entry, AddEntryFn>(
    builder: &mut PackedFileBuilder<Cursor<&mut Vec<u8>>>,
    lp: &EPackedFileLp,
    is_int: bool,
    entries: Vec<Entry>,
    doc_ids: Vec<u32>,
    total_docs: u32,
    mut add_entry: AddEntryFn,
) -> Result<bool>
where
    AddEntryFn: FnMut(&mut PackedFileBuilder<Cursor<&mut Vec<u8>>>, Entry) -> Result<()>,
{
    builder.start_lp(lp.props().get_table_id(), is_int, lp.lp_key().as_ref())?;
    for entry in entries {
        add_entry(builder, entry)?;
    }
    let mapping = build_single_segment_mapping(total_docs, &doc_ids)?;
    let index = open_tantivy_index_from_bytes(lp.tantivy_index_data().clone())?;
    let dir = merge_tantivy_indexes(vec![index], &mapping)?;
    let bytes = dir.merge_files_to_buffer()?;
    builder.set_tantivy_index(bytes.as_ref())?;
    builder.finish_lp()?;
    Ok(doc_ids.len() as u32 != total_docs)
}

/// Rewrite a dedicated int file via trim_overbound/truncate_ts/destroy_range.
async fn rewrite_dedicated_int<Info>(
    file: &DedicatedFile<Info, IntPk>,
    spec: &InplaceSpec,
    options: &DedicatedFileBuilderOptions,
) -> Result<DedicatedInplaceResult> {
    let mut iter = file.pk_iter()?;
    let collected = collect_int_entries(&mut iter, file.props().get_table_id(), spec).await?;
    rewrite_dedicated_with_entries(file, options, collected, |builder, entry| {
        builder.add_pk(entry.handle, entry.version, entry.is_deleted)
    })
    .await
}

/// Rewrite a dedicated common file via
/// trim_overbound/truncate_ts/destroy_range.
async fn rewrite_dedicated_common<Info>(
    file: &DedicatedFile<Info, CommonPk>,
    spec: &InplaceSpec,
    options: &DedicatedFileBuilderOptions,
) -> Result<DedicatedInplaceResult> {
    let mut iter = file.pk_iter()?;
    let collected = collect_common_entries(&mut iter, file.props().get_table_id(), spec).await?;
    rewrite_dedicated_with_entries(file, options, collected, |builder, entry| {
        builder.add_pk(entry.pk.as_ref(), entry.version, entry.is_deleted)
    })
    .await
}

/// Helper function to rewrite a dedicated file with collected entries.
async fn rewrite_dedicated_with_entries<Info, Pk, Entry, AddEntryFn>(
    file: &DedicatedFile<Info, Pk>,
    options: &DedicatedFileBuilderOptions,
    collected: CollectedEntries<Entry>,
    mut add_entry: AddEntryFn,
) -> Result<DedicatedInplaceResult>
where
    Pk: PkType,
    AddEntryFn: FnMut(&mut DedicatedFileBuilder<Cursor<&mut Vec<u8>>, Pk>, Entry) -> Result<()>,
{
    let CollectedEntries {
        entries,
        doc_ids,
        total_docs,
    } = collected;

    if entries.is_empty() {
        if total_docs > 0 {
            return Ok(InplaceResult::Removed);
        }
        return Ok(InplaceResult::NoChange);
    }
    if doc_ids.len() as u32 == total_docs {
        return Ok(InplaceResult::NoChange);
    }

    let mut buffer = Vec::new();
    let mut builder = DedicatedFileBuilder::new(
        Cursor::new(&mut buffer),
        *options,
        file.props().get_table_id(),
        file.props().get_lp_key(),
    )?;
    for entry in entries {
        add_entry(&mut builder, entry)?;
    }
    let mapping = build_single_segment_mapping(total_docs, &doc_ids)?;
    let index = file.open_tantivy_index().await?;
    let dir = merge_tantivy_indexes(vec![index], &mapping)?;
    let summary = builder.finish(dir.tracked_directory())?;
    Ok(InplaceResult::Rewritten {
        data: Bytes::from(buffer),
        summary,
    })
}

async fn filter_packed_lp(lp: &EPackedFileLp, spec: &InplaceSpec) -> Result<FilteredLp> {
    match lp {
        EPackedFileLp::Int(inner) => {
            let total_docs = inner.props().get_n_pk();
            let mut iter = inner.pk_iter()?;
            collect_lp_entries(
                &mut iter,
                inner.props().get_table_id(),
                total_docs,
                spec,
                true,
                |pk_encoded, version, is_deleted| {
                    let handle = IntPk::decode(pk_encoded.as_ref())?;
                    Ok(IntEntry {
                        handle,
                        version,
                        is_deleted,
                    })
                },
                |entries, doc_ids, total_docs| FilteredLp::Int {
                    entries,
                    doc_ids,
                    total_docs,
                },
            )
            .await
        }
        EPackedFileLp::Common(inner) => {
            let total_docs = inner.props().get_n_pk();
            let mut iter = inner.pk_iter()?;
            collect_lp_entries(
                &mut iter,
                inner.props().get_table_id(),
                total_docs,
                spec,
                false,
                |pk_encoded, version, is_deleted| {
                    Ok(CommonEntry {
                        pk: pk_encoded.clone(),
                        version,
                        is_deleted,
                    })
                },
                |entries, doc_ids, total_docs| FilteredLp::Common {
                    entries,
                    doc_ids,
                    total_docs,
                },
            )
            .await
        }
    }
}

async fn collect_lp_entries<I, Entry, BuildEntryFn, BuildFilteredFn>(
    iter: &mut I,
    table_id: i64,
    total_docs: u32,
    spec: &InplaceSpec,
    is_int: bool,
    build_entry: BuildEntryFn,
    build_filtered: BuildFilteredFn,
) -> Result<FilteredLp>
where
    I: OrderedPkIterator,
    BuildEntryFn: FnMut(&Bytes, u64, bool) -> Result<Entry>,
    BuildFilteredFn: FnOnce(Vec<Entry>, Vec<u32>, u32) -> FilteredLp,
{
    let collected = collect_entries(iter, table_id, spec, is_int, build_entry).await?;
    if collected.entries.is_empty() {
        Ok(FilteredLp::Empty { total_docs })
    } else {
        Ok(build_filtered(
            collected.entries,
            collected.doc_ids,
            total_docs,
        ))
    }
}

async fn collect_int_entries<I>(
    iter: &mut I,
    table_id: i64,
    spec: &InplaceSpec,
) -> Result<CollectedIntEntries>
where
    I: OrderedPkIterator,
{
    collect_entries(
        iter,
        table_id,
        spec,
        true,
        |pk_encoded, version, is_deleted| {
            let handle = IntPk::decode(pk_encoded.as_ref())?;
            Ok(IntEntry {
                handle,
                version,
                is_deleted,
            })
        },
    )
    .await
}

async fn collect_common_entries<I>(
    iter: &mut I,
    table_id: i64,
    spec: &InplaceSpec,
) -> Result<CollectedCommonEntries>
where
    I: OrderedPkIterator,
{
    collect_entries(
        iter,
        table_id,
        spec,
        false,
        |pk_encoded, version, is_deleted| {
            Ok(CommonEntry {
                pk: pk_encoded.clone(),
                version,
                is_deleted,
            })
        },
    )
    .await
}

async fn collect_entries<I, Entry, BuildEntryFn>(
    iter: &mut I,
    table_id: i64,
    spec: &InplaceSpec,
    is_int: bool,
    mut build_entry: BuildEntryFn,
) -> Result<CollectedEntries<Entry>>
where
    I: OrderedPkIterator,
    BuildEntryFn: FnMut(&Bytes, u64, bool) -> Result<Entry>,
{
    let mut entries = Vec::new();
    let mut doc_ids = Vec::new();
    let mut idx = 0u32;
    while let Some((pk_encoded, version, is_deleted_raw)) = iter.next().await? {
        if should_keep_entry(
            spec,
            table_id,
            is_int,
            pk_encoded.as_ref(),
            version,
            is_deleted_raw,
        )? {
            let entry = build_entry(&pk_encoded, version, is_deleted_raw != 0)?;
            entries.push(entry);
            doc_ids.push(idx);
        }
        idx += 1;
    }
    Ok(CollectedEntries {
        entries,
        doc_ids,
        total_docs: idx,
    })
}

fn should_keep_entry(
    spec: &InplaceSpec,
    table_id: i64,
    is_int: bool,
    pk_encoded: &[u8],
    version: u64,
    _is_deleted: u8,
) -> Result<bool> {
    match spec {
        InplaceSpec::TrimOverbound(range) => {
            let row_key = build_row_key(table_id, is_int, pk_encoded)?;
            Ok(range.contains(&row_key))
        }
        InplaceSpec::TruncateTs { truncate_ts } => Ok(version <= *truncate_ts),
        InplaceSpec::DestroyRange { prefixes } => {
            let row_key = build_row_key(table_id, is_int, pk_encoded)?;
            Ok(!prefixes.iter().any(|p| row_key.starts_with(p)))
        }
    }
}

fn build_row_key(table_id: i64, is_int: bool, pk_encoded: &[u8]) -> Result<Vec<u8>> {
    let mut key = Vec::new();
    if is_int {
        let handle = IntPk::decode(pk_encoded)?;
        append_row_key(&mut key, table_id, handle)
            .map_err(|e| anyhow!("failed to encode row key: {e}"))?;
    } else {
        append_common_handle_row_key(&mut key, table_id, pk_encoded)
            .map_err(|e| anyhow!("failed to encode row key: {e}"))?;
    }
    Ok(key)
}

fn build_single_segment_mapping(total_docs: u32, doc_ids: &[u32]) -> Result<MergeMapping> {
    if doc_ids.is_empty() {
        bail!("no documents selected for rewriting");
    }
    let doc_mapping = doc_ids
        .iter()
        .map(|&doc_id| tantivy::DocAddress {
            segment_ord: 0,
            doc_id,
        })
        .collect();
    let alive = if doc_ids.len() == total_docs as usize {
        None
    } else {
        let mut bitset = tantivy::common::BitSet::with_max_value_and_full(total_docs);
        let mut keep = vec![false; total_docs as usize];
        for &doc_id in doc_ids {
            keep[doc_id as usize] = true;
        }
        for (idx, &is_kept) in keep.iter().enumerate() {
            if !is_kept {
                bitset.remove(idx as u32);
            }
        }
        let mut buffer = Vec::new();
        bitset.serialize(&mut buffer)?;
        Some(buffer)
    };
    Ok(MergeMapping {
        doc_mapping,
        src_alive_bitsets: vec![alive],
    })
}

fn validate_range_if_needed(spec: &InplaceSpec) -> Result<()> {
    if let InplaceSpec::TrimOverbound(range) = spec {
        range.validate()?;
    }
    Ok(())
}

#[derive(Debug)]
struct IntEntry {
    handle: i64,
    version: u64,
    is_deleted: bool,
}

#[derive(Debug)]
struct CommonEntry {
    pk: Bytes,
    version: u64,
    is_deleted: bool,
}

struct CollectedEntries<E> {
    entries: Vec<E>,
    doc_ids: Vec<u32>,
    total_docs: u32,
}

type CollectedIntEntries = CollectedEntries<IntEntry>;
type CollectedCommonEntries = CollectedEntries<CommonEntry>;

enum FilteredLp {
    Empty {
        total_docs: u32,
    },
    Int {
        entries: Vec<IntEntry>,
        doc_ids: Vec<u32>,
        total_docs: u32,
    },
    Common {
        entries: Vec<CommonEntry>,
        doc_ids: Vec<u32>,
        total_docs: u32,
    },
}
