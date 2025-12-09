// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use async_trait::async_trait;
use bytes::{Buf, Bytes};

use crate::table::{
    self,
    columnar::{Block, ColumnarReader},
    fts::{
        level::FtsLevels, reader::VIRTUAL_SCORE_COLUMN_ID, CommonPk, FtsIndexReader, IntPk, PkType,
    },
    schema_file::Schema,
    Error, Result,
};

/// Columnar reader that serves FTS index results. It runs the FTS index search
/// once, materializes handle/version (and optional score) into an in-memory
/// block, and then responds to `seek`/`read` from that cached block without
/// performing further I/O.
///
/// Only handle, version, and optional score columns are supported as the
/// output. Other columns cannot be retrieved from FTS index.
pub struct FtsIndexColumnarReader {
    schema: Schema,
    query: clara_fts::Query,
    table_id: i64,
    read_ts: u64,
    fts_levels: Arc<FtsLevels>,
    start_handle: Option<Bytes>, // Inclusive
    end_handle: Option<Bytes>,   // Exclusive

    // Cached results
    loaded: bool,
    block: Block,
    idx: usize,
}

impl FtsIndexColumnarReader {
    pub fn new(
        schema: Schema,
        query: clara_fts::Query,
        table_id: i64,
        read_ts: u64,
        fts_levels: Arc<FtsLevels>,
        start_handle: Option<Bytes>, // Inclusive
        end_handle: Option<Bytes>,   // Exclusive
    ) -> Result<Self> {
        let handle_col_id = schema.handle_column.get_column_id();
        let unsupported_cols: Vec<i64> = schema
            .columns
            .iter()
            .map(|c| c.get_column_id())
            .filter(|&id| id != handle_col_id && id != VIRTUAL_SCORE_COLUMN_ID)
            .collect();
        if !unsupported_cols.is_empty() {
            return Err(Error::Other(format!(
                "unsupported column id={:?} in FTS index reader",
                unsupported_cols
            )));
        }
        Ok(Self {
            block: Block::new(&schema),
            schema,
            query,
            table_id,
            read_ts,
            fts_levels,
            start_handle,
            end_handle,
            loaded: false,
            idx: 0,
        })
    }

    async fn ensure_loaded(&mut self) -> Result<()> {
        if self.loaded {
            return Ok(());
        }

        let mut hits = if self.schema.is_common_handle() {
            FtsIndexReader::<CommonPk>::new(
                self.fts_levels.clone(),
                self.table_id,
                self.read_ts,
                self.start_handle.clone(),
                self.end_handle.clone(),
                self.query.clone(),
            )
            .search()
            .await
            .map_err(|e| Error::Other(e.to_string()))?
        } else {
            FtsIndexReader::<IntPk>::new(
                self.fts_levels.clone(),
                self.table_id,
                self.read_ts,
                self.start_handle.clone(),
                self.end_handle.clone(),
                self.query.clone(),
            )
            .search()
            .await
            .map_err(|e| Error::Other(e.to_string()))?
        };

        self.block.reset();

        if hits.is_empty() {
            self.loaded = true;
            return Ok(());
        }

        let handle_col_id = self.schema.handle_column.get_column_id();
        let score_col_idx: Option<usize> = self
            .schema
            .columns
            .iter()
            .filter(|c| c.get_column_id() != handle_col_id)
            .enumerate()
            .find_map(|(idx, col)| {
                if col.get_column_id() == VIRTUAL_SCORE_COLUMN_ID {
                    Some(idx)
                } else {
                    None
                }
            });

        // Both common and int handles are encoded in memory-comparable order
        hits.sort_unstable_by(|a, b| a.pk.as_ref().cmp(b.pk.as_ref()));

        if self.schema.is_common_handle() {
            for hit in hits.into_iter() {
                self.block.handles.push_value(&hit.pk);
                self.block.versions.push_version(hit.version, false);
                if let Some(idx) = score_col_idx {
                    self.block.columns[idx].push_value(&hit.score.to_le_bytes());
                }
            }
        } else {
            for hit in hits.into_iter() {
                let pk_int: i64 =
                    IntPk::decode(&hit.pk).map_err(|e| Error::Other(e.to_string()))?;
                self.block.handles.push_value(&pk_int.to_le_bytes());
                self.block.versions.push_version(hit.version, false);
                if let Some(idx) = score_col_idx {
                    self.block.columns[idx].push_value(&hit.score.to_le_bytes());
                }
            }
        }

        self.idx = 0;
        self.loaded = true;
        Ok(())
    }
}

#[async_trait]
impl ColumnarReader for FtsIndexColumnarReader {
    fn schema(&self) -> &Schema {
        &self.schema
    }

    async fn seek(&mut self, handle: &[u8]) -> table::Result<()> {
        self.ensure_loaded().await?;
        if handle.is_empty() {
            self.idx = 0;
            return Ok(());
        }
        self.idx = if self.schema.is_common_handle() {
            crate::table::search(self.block.length(), |mid| {
                self.block.handles.get_not_null_value(mid) >= handle
            })
        } else {
            let int_handle = (&handle[..]).get_i64_le();
            crate::table::search(self.block.length(), |mid| {
                self.block.handles.get_int_handle_value(mid) >= int_handle
            })
        };
        Ok(())
    }

    async fn read(&mut self, block: &mut Block, limit: usize) -> table::Result<usize> {
        self.ensure_loaded().await?;
        if self.idx >= self.block.length() {
            return Ok(0);
        }
        let read_end = std::cmp::min(self.idx + limit, self.block.length());
        block.append(&self.block, self.idx, read_end);
        let read_rows = read_end - self.idx;
        self.idx = read_end;
        Ok(read_rows)
    }

    fn reset(&mut self) -> table::Result<()> {
        self.idx = 0;
        Ok(())
    }
}
