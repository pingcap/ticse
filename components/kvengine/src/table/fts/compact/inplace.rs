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
        DedicatedFileBuilderOptions, DedPkExt, EDedicatedFile,
    },
    iter::{CommonPk, IntPk, OrderedPkIterator, PkType},
    packed_file::{
        EPackedFileLp, PackedFile, PackedFileBuildSummary, PackedFileBuilder,
        PackedFileBuilderOptions,
    },
    PkReader,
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
        match rewrite_packed_lp(&mut builder, &lp, spec).await? {
            PackedLpRewrite::Removed { total_docs } => {
                if total_docs > 0 {
                    changed = true;
                }
            }
            PackedLpRewrite::Rewritten {
                changed: lp_changed,
            } => {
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

enum PackedLpRewrite {
    Removed { total_docs: u32 },
    Rewritten { changed: bool },
}

async fn rewrite_packed_lp(
    builder: &mut PackedFileBuilder<Cursor<&mut Vec<u8>>>,
    lp: &EPackedFileLp,
    spec: &InplaceSpec,
) -> Result<PackedLpRewrite> {
    match lp {
        EPackedFileLp::Int(inner) => {
            let mut iter = inner.pk_iter()?;
            rewrite_packed_lp_with_iter(
                builder,
                &mut iter,
                spec,
                inner.props().get_table_id(),
                true,
                inner.lp_key().as_ref(),
                inner.props().get_n_pk(),
                lp.tantivy_index_data().clone(),
                |builder, pk_encoded, version, is_deleted| {
                    let handle = IntPk::decode(pk_encoded.as_ref())?;
                    builder.add_pk_int(handle, version, is_deleted)
                },
            )
            .await
        }
        EPackedFileLp::Common(inner) => {
            let mut iter = inner.pk_iter()?;
            rewrite_packed_lp_with_iter(
                builder,
                &mut iter,
                spec,
                inner.props().get_table_id(),
                false,
                inner.lp_key().as_ref(),
                inner.props().get_n_pk(),
                lp.tantivy_index_data().clone(),
                |builder, pk_encoded, version, is_deleted| {
                    builder.add_pk_common(pk_encoded.as_ref(), version, is_deleted)
                },
            )
            .await
        }
    }
}

async fn rewrite_packed_lp_with_iter<I, AddEntryFn>(
    builder: &mut PackedFileBuilder<Cursor<&mut Vec<u8>>>,
    iter: &mut I,
    spec: &InplaceSpec,
    table_id: i64,
    is_int: bool,
    lp_key: &[u8],
    total_docs: u32,
    tantivy_index_data: Bytes,
    mut add_entry: AddEntryFn,
) -> Result<PackedLpRewrite>
where
    I: OrderedPkIterator,
    AddEntryFn:
        FnMut(&mut PackedFileBuilder<Cursor<&mut Vec<u8>>>, &Bytes, u64, bool) -> Result<()>,
{
    let mut doc_ids = Vec::new();
    let mut started = false;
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
            if !started {
                builder.start_lp(table_id, is_int, lp_key)?;
                started = true;
            }
            add_entry(builder, &pk_encoded, version, is_deleted_raw != 0)?;
            doc_ids.push(idx);
        }
        idx += 1;
    }

    if doc_ids.is_empty() {
        return Ok(PackedLpRewrite::Removed { total_docs: idx });
    }

    let mapping = build_single_segment_mapping(total_docs, &doc_ids)?;
    let index = open_tantivy_index_from_bytes(tantivy_index_data)?;
    let dir = merge_tantivy_indexes(vec![index], &mapping)?;
    let bytes = dir.merge_files_to_buffer()?;
    builder.set_tantivy_index(bytes.as_ref())?;
    builder.finish_lp()?;
    Ok(PackedLpRewrite::Rewritten {
        changed: doc_ids.len() as u32 != total_docs,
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

/// Rewrite a dedicated int file via trim_overbound/truncate_ts/destroy_range.
async fn rewrite_dedicated_int<Info>(
    file: &DedicatedFile<Info, IntPk>,
    spec: &InplaceSpec,
    options: &DedicatedFileBuilderOptions,
) -> Result<DedicatedInplaceResult> {
    rewrite_dedicated_inner(
        file,
        spec,
        options,
        true,
        |builder, pk_encoded, version, is_deleted| {
            let handle = IntPk::decode(pk_encoded.as_ref())?;
            builder.add_pk(handle, version, is_deleted)
        },
    )
    .await
}

/// Rewrite a dedicated common file via
/// trim_overbound/truncate_ts/destroy_range.
async fn rewrite_dedicated_common<Info>(
    file: &DedicatedFile<Info, CommonPk>,
    spec: &InplaceSpec,
    options: &DedicatedFileBuilderOptions,
) -> Result<DedicatedInplaceResult> {
    rewrite_dedicated_inner(
        file,
        spec,
        options,
        false,
        |builder, pk_encoded, version, is_deleted| {
            builder.add_pk(pk_encoded.as_ref(), version, is_deleted)
        },
    )
    .await
}

/// Helper that rewrites a dedicated file.
async fn rewrite_dedicated_inner<Info, Pk, AddEntryFn>(
    file: &DedicatedFile<Info, Pk>,
    spec: &InplaceSpec,
    options: &DedicatedFileBuilderOptions,
    is_int: bool,
    mut add_entry: AddEntryFn,
) -> Result<DedicatedInplaceResult>
where
    Pk: PkType + DedPkExt,
    DedicatedFile<Info, Pk>: PkReader<Pk>,
    AddEntryFn:
        FnMut(&mut DedicatedFileBuilder<Cursor<&mut Vec<u8>>, Pk>, &Bytes, u64, bool) -> Result<()>,
{
    let table_id = file.props().get_table_id();
    let lp_key = file.props().get_lp_key();
    let mut iter = file.pk_iter()?;
    let mut doc_ids = Vec::new();
    let mut total_docs = 0u32;
    let mut buffer = Vec::new();
    let mut builder: Option<DedicatedFileBuilder<Cursor<&mut Vec<u8>>, Pk>> = None;

    while let Some((pk_encoded, version, is_deleted)) = iter.next().await? {
        if should_keep_entry(
            spec,
            table_id,
            is_int,
            pk_encoded.as_ref(),
            version,
            is_deleted,
        )? {
            doc_ids.push(total_docs);
            if builder.is_none() {
                builder = Some(DedicatedFileBuilder::new(
                    Cursor::new(&mut buffer),
                    *options,
                    table_id,
                    lp_key,
                )?);
            }
            add_entry(
                builder.as_mut().expect("builder initialized"),
                &pk_encoded,
                version,
                is_deleted != 0,
            )?;
        }
        total_docs += 1;
    }

    if doc_ids.is_empty() {
        return if total_docs > 0 {
            Ok(InplaceResult::Removed)
        } else {
            Ok(InplaceResult::NoChange)
        };
    }

    if doc_ids.len() as u32 == total_docs {
        return Ok(InplaceResult::NoChange);
    }

    let builder = builder.expect("builder must exist when doc_ids is non-empty");
    let mapping = build_single_segment_mapping(total_docs, &doc_ids)?;
    let index = file.open_tantivy_index().await?;
    let dir = merge_tantivy_indexes(vec![index], &mapping)?;
    let summary = builder.finish(dir.tracked_directory())?;
    Ok(InplaceResult::Rewritten {
        data: Bytes::from(buffer),
        summary,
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
