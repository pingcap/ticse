// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{HashMap, HashSet},
    io::Cursor,
};

use anyhow::{bail, Context, Result};
use bytes::Bytes;
use clara_fts::TantivyIndexWriter;
use cloud_encryption::EncryptionKey;
use tikv_util::warn;

use crate::table::{
    columnar::{
        Block, ColumnBuffer, ColumnarFile, ColumnarMergeReader, ColumnarReader, ColumnarTableReader,
    },
    fts::packed_file::{PackedFileBuildSummary, PackedFileBuilder, PackedFileBuilderOptions},
    schema_file::{Schema, SchemaFile},
};

/// Parameters for the Columnar L0 to FTS L0 conversion function
pub struct ColumnarToFtsL0Opts<'a> {
    /// The Columnar L0 files to convert (multiple files can be processed
    /// together)
    pub columnar_files: &'a [ColumnarFile],

    /// The schema file containing FullTextIndex definitions
    pub schema_file: SchemaFile,

    /// List of (table_id, index_id) pairs to convert - only these specific
    /// indexes will be processed, enabling proper separation between
    /// incremental updates (FTSCreateL0) and new index addition (FTSAddIndex)
    pub index_pairs: &'a [(i64, i64)],

    /// Encryption key (if any)
    pub encryption_key: Option<EncryptionKey>,

    /// The snap version associated with the resulting packed file.
    pub snap_version: u64,
}

/// Converts Columnar L0 files to FTS L0 file based on the FullTextIndex
/// definitions in the SchemaFile.
///
/// This function:
/// 1. Reads the Columnar L0 files using ColumnarMergeReader
/// 2. Extracts text data from columns defined in FullTextIndex
/// 3. Builds FTS indexes for each text column
/// 4. Creates a new FTS L0 file with the indexed data
/// 5. Returns the serialized FTS L0 file data
pub async fn columnar_l0_to_fts_l0(
    opts: ColumnarToFtsL0Opts<'_>,
) -> Result<Option<(Bytes, PackedFileBuildSummary)>> {
    if opts.index_pairs.is_empty() || opts.columnar_files.is_empty() {
        return Ok(None);
    }

    // Collect only the specified fulltext indexes from the schema file for the
    // given (table_id, index_id) pairs. This ensures only tracked indexes are
    // processed for incremental updates.
    let mut requested_indexes_by_table: HashMap<i64, HashSet<i64>> = HashMap::new();
    for &(table_id, index_id) in opts.index_pairs {
        requested_indexes_by_table
            .entry(table_id)
            .or_default()
            .insert(index_id);
    }

    let mut fts_indexes_by_table: HashMap<i64, Vec<&kvenginepb::fts::FullTextIndexDef>> =
        HashMap::new();
    for (table_id, requested_index_ids) in requested_indexes_by_table {
        let schema = match opts.schema_file.get_table(table_id) {
            Some(schema) => schema,
            None => continue, // Skip tables not in the schema file
        };

        let filtered_indexes: Vec<&kvenginepb::fts::FullTextIndexDef> = schema
            .fulltext_indexes
            .iter()
            .filter(|idx| requested_index_ids.contains(&idx.index_id))
            .collect();

        if !filtered_indexes.is_empty() {
            fts_indexes_by_table.insert(table_id, filtered_indexes);
        }
    }

    if fts_indexes_by_table.is_empty() {
        return Ok(None);
    }

    // IMPORTANT:
    // Make sure to iterate by Table IDs in order, so that the logical partitions
    // are generated in order.
    let mut ordered_table_ids: Vec<i64> = fts_indexes_by_table.keys().cloned().collect();
    ordered_table_ids.sort_unstable();

    // Create a PackedFile builder for the FTS L0 file
    // TODO: Use a local buffer to reduce OOM risk

    let mut target_buffer = Vec::new();
    let mut builder = PackedFileBuilder::new(
        Cursor::new(&mut target_buffer),
        PackedFileBuilderOptions::default(),
    );

    // Reused in each iteration.
    let mut needed_col_ids = HashSet::new();
    let mut col_id_to_pos = HashMap::with_capacity(16);
    let mut ordered_indexes = Vec::new();

    let mut has_index_to_build = false;

    // Process each table and build FTS indexes
    for table_id in ordered_table_ids {
        // Try to figure out what columns are really needed, and ignore other columns.
        // This creates an optimized schema that only includes the handle, versions, and
        // text columns that are referenced by fulltext indexes.

        let Some(index_def) = fts_indexes_by_table.get(&table_id) else {
            warn!(
                "fts l0 build skipped missing index defs";
                "table_id" => table_id
            );
            continue;
        };
        let schema: Schema = {
            let Some(full_schema) = opts.schema_file.get_table(table_id) else {
                warn!(
                    "fts l0 build skipped missing schema";
                    "table_id" => table_id
                );
                continue;
            };
            needed_col_ids.clear();
            for idx in index_def {
                needed_col_ids.insert(idx.col_id);
            }
            full_schema
                .retain_columns(|col| needed_col_ids.contains(&col.get_column_id()))
                .into()
        };

        // Also attach the position of the referenced column for each index
        // to avoid lookups.

        col_id_to_pos.clear();
        for (idx, col) in schema.columns.iter().enumerate() {
            col_id_to_pos.insert(col.get_column_id(), idx);
        }
        ordered_indexes.clear();
        for idx in index_def {
            let col_pos = col_id_to_pos.get(&idx.col_id).cloned();
            // It is possible that schema's column and schema's fts index def is not
            // matching. In that case, the index will not be built.
            if let Some(col_pos) = col_pos {
                ordered_indexes.push(FullTextIndexDefWithPos {
                    inner: (*idx).clone(),
                    resolved_col_pos: col_pos,
                });
            }
        }

        if ordered_indexes.is_empty() {
            continue;
        }

        ordered_indexes.sort_unstable_by(|a, b| a.inner.index_id.cmp(&b.inner.index_id));
        has_index_to_build = true;

        columnar_l0_to_fts_l0_for_table(
            &mut builder,
            opts.columnar_files,
            schema,
            table_id,
            ordered_indexes.as_slice(),
            opts.encryption_key.clone(),
        )
        .await
        .with_context(|| {
            let index_ids: Vec<i64> = ordered_indexes
                .iter()
                .map(|idx| idx.inner.index_id)
                .collect();
            format!(
                "Failed to process table {} with indexes {:?} for FTS indexing",
                table_id, index_ids
            )
        })?;
    }

    if !has_index_to_build {
        return Ok(None);
    }

    // Finish building the FTS L0 file
    let summary = builder
        .finish(opts.snap_version)
        .context("Failed to finish building FTS L0 file")?;

    // The builder is fine to build empty files but we should never inject those
    // into levels. It will break overlap checks in other compactions.
    if summary.props.pk_total == 0 {
        return Ok(None);
    }
    if summary.props.smallest_key.is_empty() || summary.props.biggest_key.is_empty() {
        bail!("Unexpected empty smallest/largest row key in the props");
    }
    if summary.props.smallest_lp_key.is_empty() || summary.props.largest_lp_key.is_empty() {
        bail!("Unexpected empty smallest/largest LP key in the props");
    }

    // TODO (wenxuan): Split if too large

    Ok(Some((Bytes::from(target_buffer), summary)))
}

/// Processes a table's data to extract text content from columns with fulltext
/// indexes and adds the data to the FTS index.
async fn columnar_l0_to_fts_l0_for_table(
    builder: &mut PackedFileBuilder<Cursor<&mut Vec<u8>>>,
    columnar_files: &[ColumnarFile],
    schema: Schema,
    table_id: i64,
    ordered_indexes: &[FullTextIndexDefWithPos], // The pos can be used to lookup column in schema
    encryption_key: Option<EncryptionKey>,
) -> Result<()> {
    // Create individual ColumnarTableReader for each columnar file
    // This is necessary because columnar L0 files can overlap (unlike L2 files)
    let mut readers: Vec<Box<dyn ColumnarReader>> = Vec::new();
    for columnar_file in columnar_files {
        if !columnar_file.has_table(table_id) {
            continue;
        }
        let reader = ColumnarTableReader::new(
            columnar_file,
            schema.clone(),
            None, // no filter operation
            encryption_key.clone(),
        );
        readers.push(Box::new(reader));
    }

    if readers.is_empty() {
        // No files contain this table
        return Ok(());
    }

    let mut merge_reader = ColumnarMergeReader::new(schema.clone(), readers);
    merge_reader.seek(&[]).await?;

    // One Tantivy indexer for each index
    let mut indexers = ordered_indexes
        .iter()
        .map(|index_def| TantivyIndexWriter::new_in_memory(&index_def.inner.parser_type))
        .collect::<Result<Vec<_>>>()?;

    let mut is_data_indexed = false;

    // We buffer all handles and versions, because we can only write target
    // L0 by logical partitions.
    let mut buf_handles = ColumnBuffer::new_from_col_info(&schema.handle_column);
    let mut buf_versions = ColumnBuffer::new_from_col_info(&schema.version_column);

    const BATCH_SIZE: usize = 1024;
    let mut block = Block::new(&schema);
    loop {
        block.reset();
        let rows_read = merge_reader
            .read(&mut block, BATCH_SIZE)
            .await
            .context("Failed to read data from columnar table")?;

        // No more data to read
        if rows_read == 0 {
            break;
        }

        is_data_indexed = true;

        // We will deal with PK and versions later
        {
            buf_handles.append(&block.handles, 0, rows_read);
            buf_versions.append(&block.versions, 0, rows_read);
        }

        for row_idx in 0..rows_read {
            // IMPORTANT: We utilized the feature that returned rows are ordered
            // by (handle, !version).
            // This becomes the doc_id of the Tantivy index.
            for (index_i, index) in ordered_indexes.iter().enumerate() {
                let col_pos = index.resolved_col_pos;
                if block.columns[col_pos].is_null(row_idx) {
                    indexers[index_i].add_null()?;
                } else {
                    let value_ref = block.columns[col_pos].get_not_null_value(row_idx);
                    // TODO: Handle different encodings, for now assume UTF-8 text
                    indexers[index_i].add_document(std::str::from_utf8(value_ref)?)?;
                }
            }
        }
    }

    if !is_data_indexed {
        // No data to index, skip this table (and all its indexes)
        return Ok(());
    }

    // Now all data is consumed, let's build by logical partition.
    for (indexer_i, indexer) in indexers.into_iter().enumerate() {
        let index_id = ordered_indexes[indexer_i].inner.index_id;
        let lp_key = super::lp_key(table_id, index_id);
        builder.start_lp(table_id, index_id, !schema.is_common_handle(), &lp_key)?;

        if schema.is_common_handle() {
            for row_index in 0..buf_handles.length() {
                builder.add_pk_common(
                    buf_handles.get_not_null_value(row_index),
                    buf_versions.get_version(row_index),
                    buf_versions.is_null(row_index),
                )?;
            }
        } else {
            for row_index in 0..buf_handles.length() {
                builder.add_pk_int(
                    buf_handles.get_int_handle_value(row_index),
                    buf_versions.get_version(row_index),
                    buf_versions.is_null(row_index),
                )?;
            }
        }

        let dir = indexer.finalize_as_dir()?;
        builder.finish_lp(&dir)?;
    }

    Ok(())
}

/// A wrapper for FullTextIndexDef that includes the resolved column position.
///
/// This struct is used during FTS index creation to avoid repeatedly looking up
/// the position of a column in the schema. It contains the original
/// FullTextIndexDef and adds the resolved_col_pos field for efficient access.
#[derive(Debug, Clone)]
struct FullTextIndexDefWithPos {
    /// The original FullTextIndexDef
    pub inner: kvenginepb::fts::FullTextIndexDef,
    /// The resolved position of the column in the schema
    pub resolved_col_pos: usize,
}
