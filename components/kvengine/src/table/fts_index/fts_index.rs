// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use crate::table::columnar::ColumnarFilterReader;
use crate::table::schema_file::Schema;
use crate::table::{Result, SnapVersion};
use std::collections::HashSet;
use std::convert::TryInto;
use std::sync::Arc;
use crate::table::columnar::ColumnarReader;
use tipb::FtsQueryInfo;
use bytes::Bytes;
use crate::table::fts::{CommonPk, EPackedFileLp, FtsLevels, IntPk, PkType};
use crate::table::columnar::ColumnarLevels;
use cloud_encryption::EncryptionKey;
use crate::table::columnar::ColumnarConcatReader;
use crate::table::columnar::ColumnarTableReader;
use crate::table::columnar::ColumnarMergeReader;
use crate::table::Error;
use crate::table::fts_index::brute_search::{
    SUPPORTED_FTS_TYPES, VIRTUAL_SCORE_COLUMN_ID,
};
use tidb_query_datatype::FieldTypeAccessor;
use async_trait::async_trait;
use crate::table::columnar::{Block, ColumnBuffer};
use crate::table::fts::lp_key;
use crate::table::fts::PackedFileLp;
use crate::table::fts::PkReader;
use crate::ia::manager::IaManager;
use core::time::Duration;
use tikv_util::info;

struct L0FileHelper {
    index_reader: Arc<clara_fts::IndexReader>,
    lp: LogicalPartition,
}

#[derive(Debug)]
pub struct FtsItem {
    pub handle: Vec<u8>,
    pub version: u64,
    pub score: f32,
}

#[derive(Clone)]
enum LogicalPartition {
    Int(PackedFileLp<IntPk>),
    Common(PackedFileLp<CommonPk>),
}

pub struct FtsIndexReader {
    idx: usize,
    fts_levels: Arc<FtsLevels>,
    fts_query_info: Arc<FtsQueryInfo>,
    score_col_idx: Option<usize>,
    schema: Schema,
    items: Option<Vec<FtsItem>>,

    read_ts: u64,
    start_handle: Option<Vec<u8>>,
    end_handle: Option<Vec<u8>>,

    l0_files_helper: Vec<L0FileHelper>,
    init: bool, // indicate if helpers have been initialized
}

impl FtsIndexReader {
    /// Construct a reader that can serve FTS results merged from current FTS levels.
    pub fn new(
        fts_levels: Arc<FtsLevels>,
        schema: Schema,
        read_ts: u64,
        start_handle: Option<&[u8]>,
        end_handle: Option<&[u8]>,
        fts_query_info: Arc<FtsQueryInfo>,
    ) -> Result<Self> {
        let score_col_idx = schema
            .columns
            .iter()
            .position(|c| c.get_column_id() == VIRTUAL_SCORE_COLUMN_ID)
            .or_else(|| None);

        Ok(Self {
            idx: 0,
            fts_levels,
            fts_query_info,
            score_col_idx,
            schema,
            items: None,
            read_ts,
            start_handle: start_handle.map(|h| h.to_vec()),
            end_handle: end_handle.map(|h| h.to_vec()),
            l0_files_helper: Vec::new(),
            init: false,
        })
    }

    /// Lazily initialize state: open L0 index readers and cache helpers.
    async fn init(&mut self) -> Result<()> {
        let index_id = self.fts_query_info.get_index_id();
        let table_id = self.schema.table_id;
        let lpk = lp_key(table_id, index_id);
        let l0_files_helper =
            Self::build_l0_files_helper(self.fts_levels.clone(), &lpk).await?;

        self.l0_files_helper = l0_files_helper;
        self.init = true;
        Ok(())
    }

    /// Build helpers for every L0 FTS file, wiring logical partitions and index readers.
    async fn build_l0_files_helper(
        fts_levels: Arc<FtsLevels>,
        lpk: &[u8],
    ) -> Result<Vec<L0FileHelper>> {
        let mut l0_files_helper = Vec::new();
        let l0_files = fts_levels.l0();
        for l0_file in l0_files {
            let logical_partition = l0_file.get_logical_partition(&lpk).await.map_err(|e| Error::Other(e.to_string()))?;
            let Some(logical_partition) = logical_partition else { continue; };

            let (index_bytes, iterator) = match logical_partition {
                EPackedFileLp::Int(int_lp) => {
                    let bytes = int_lp.tantivy_index_data().clone();
                    (bytes, LogicalPartition::Int(int_lp))
                }
                EPackedFileLp::Common(common_lp) => {
                    let bytes = common_lp.tantivy_index_data().clone();
                    (bytes, LogicalPartition::Common(common_lp))
                }
            };
            let reader = clara_fts::IndexReader::new_bytes(index_bytes).map_err(|e| Error::Other(e.to_string()))?;
            let item = L0FileHelper {
                index_reader: Arc::new(reader),
                lp: iterator,
            };
            l0_files_helper.push(item);
        }
        Ok(l0_files_helper)
    }

    /// Map scored tantivy hits to concrete FtsItems, skipping rows shadowed by newer L0 files.
    async fn map_lp_hits(
        lp: LogicalPartition,
        newer_lps: Vec<LogicalPartition>,
        scored: Vec<clara_fts::ScoredResult>,
        read_ts: u64,
    ) -> Result<Vec<FtsItem>> {
        match lp {
            LogicalPartition::Int(inner) => {
                Self::extract_items_from_lp(inner, newer_lps, scored, read_ts).await
            }
            LogicalPartition::Common(inner) => {
                Self::extract_items_from_lp(inner, newer_lps, scored, read_ts).await
            }
        }
    }

    /// Extract the FTS items from a logical partition, applying MVCC and delete-mark filters.
    async fn extract_items_from_lp<Pk>(
        lp: PackedFileLp<Pk>,
        newer_lps: Vec<LogicalPartition>,
        scored: Vec<clara_fts::ScoredResult>,
        read_ts: u64,
    ) -> Result<Vec<FtsItem>>
    where
        Pk: PkType,
    {
        if scored.is_empty() {
            return Ok(Vec::new());
        }
        
        let total = lp.props().get_n_pk() as usize;
        let mut items = Vec::with_capacity(scored.len());
        for scored_item in scored {
            let doc_id = scored_item.doc_id as usize;
            if doc_id >= total {
                continue;
            }

            let handle_slice = lp.get_handle_by_idx(doc_id);
            if doc_id + 1 < total && handle_slice == lp.get_handle_by_idx(doc_id + 1) {
                continue;
            }
            let handle = handle_slice.to_vec();

            let version = lp.version_at(doc_id);
            if version > read_ts {
                continue;
            }

            if !newer_lps.is_empty() {
                use futures::{stream::FuturesUnordered, StreamExt};
                let mut newer_checks = FuturesUnordered::new();
                for newer_lp in newer_lps.iter().cloned() {
                    let handle_clone = handle.clone();
                    newer_checks.push(async move {
                        let res = match newer_lp {
                            LogicalPartition::Int(inner) => {
                                inner
                                    .has_newer_version(handle_clone.as_slice(), version, u64::MAX)
                                    .await
                            }
                            LogicalPartition::Common(inner) => {
                                inner
                                    .has_newer_version(handle_clone.as_slice(), version, u64::MAX)
                                    .await
                            }
                        };
                        res.map_err(|e| Error::Other(e.to_string()))
                    });
                }
                let mut skip = false;
                while let Some(res) = newer_checks.next().await {
                    if res? {
                        skip = true;
                        break;
                    }
                }
                if skip {
                    continue;
                }
            }

            let delete_mark = lp.delete_mark_at(doc_id);
            if delete_mark != 0 {
                continue;
            }

            items.push(FtsItem {
                handle,
                version,
                score: scored_item.score,
            });
        }

        Ok(items)
    }
}

#[inline]
/// Decode int primary key bytes (big endian comparable form) into i64 used by columnar readers.
fn decode_ftsi64(bytes: &[u8]) -> i64 {
    use codec::convert::decode_comparable_u64_to_i64;

    let raw = u64::from_be_bytes(bytes.try_into().expect("int handle must be 8 bytes"));
    decode_comparable_u64_to_i64(raw)
}


#[async_trait]
impl ColumnarReader for FtsIndexReader {
    /// Return the schema used by the index reader (includes score column when present).
    fn schema(&self) -> &Schema {
        &self.schema
    }

    /// Seek to a specific handle, run FTS queries over all L0 files, merge and sort results.
    async fn seek(&mut self, mut handle: &[u8]) -> Result<()> {
        use clara_fts::Query;
        use futures::{stream::FuturesUnordered, TryStreamExt};
        use bytes::Buf;
        use crate::table::columnar::get_fixed_size;
        use crate::table::search;

        if !self.init {
            self.init().await.map_err(|e| Error::Other(e.to_string()))?;
        }

        // Asynchronously retrieve the results of FtsItems
        let tasks = FuturesUnordered::new();
        let read_ts = self.read_ts;
        for (idx, helper) in self.l0_files_helper.iter().enumerate() {
            let reader = Arc::clone(&helper.index_reader);
            let lp = helper.lp.clone();
            let newer: Vec<LogicalPartition> = self.l0_files_helper[idx + 1..]
                .iter()
                .map(|h| h.lp.clone())
                .collect();
            let query_info = (*self.fts_query_info).clone();
            let top_k = query_info.get_top_k() as usize;
            tasks.push(async move {
                let scored = tokio::task::spawn_blocking(move || {
                    let query = Query::new(query_info).map_err(|e| Error::Other(e.to_string()))?;
                    let mut scored = Vec::with_capacity(top_k);
                    reader
                        .search(&query, &mut scored)
                        .map_err(|e| Error::Other(e.to_string()))?;
                    Ok::<_, Error>(scored)
                })
                .await
                .map_err(|e| Error::Other(format!("spawn_blocking panicked: {e}")))??;

                if scored.is_empty() {
                    Ok(Vec::new())
                } else {
                    Self::map_lp_hits(lp, newer, scored, read_ts).await
                }
            });
        }

        let aggregated: Vec<Vec<FtsItem>> = tasks.try_collect().await?;
        let mut merged: Vec<FtsItem> = aggregated.into_iter().flatten().collect();

        // Normalize handle encoding to match columnar readers:
        // - int handle: little-endian i64 bytes
        // - common handle: keep original bytes
        if !self.schema.is_common_handle() {
            for item in &mut merged {
                let handle_i64 = decode_ftsi64(item.handle.as_slice());
                item.handle = handle_i64.to_le_bytes().to_vec();
            }
        }

        // Filter the results by the start_handle and end_handle.
        if let Some(ref start_handle) = self.start_handle {
            let mut start_slice = start_handle.as_slice();
            let end_slice = self.end_handle.as_ref().map(|h| h.as_slice());
            merged.retain(|item| {
                let mut handle = item.handle.as_slice();
                if self.schema.is_common_handle() {
                    handle >= start_slice && end_slice.map_or(true, |e| handle < e)
                } else {
                    let int_handle = handle.get_i64_le();
                    let start_int_handle = start_slice.get_i64_le();
                    let end_int_handle = end_slice.map(|mut e| e.get_i64_le());
                    int_handle >= start_int_handle && end_int_handle.map_or(true, |e| int_handle < e)
                }
            });
        }
        
        let top_k = self.fts_query_info.get_top_k() as usize;
        if top_k < merged.len() {
            merged
                .select_nth_unstable_by(top_k, |a, b| a.score.partial_cmp(&b.score).unwrap());
            merged.truncate(top_k);
        }

        // Sort by handle.
        if self.schema.is_common_handle() {
            merged.sort_by(|a, b| a.handle.cmp(&b.handle));
        } else {
            merged.sort_by(|a, b| {
                a.handle
                    .as_slice()
                    .get_i64_le()
                    .cmp(&b.handle.as_slice().get_i64_le())
            })
        }

        self.idx = if get_fixed_size(&self.schema.handle_column) > 0 {
            let int_handle = handle.get_i64_le();
            search(merged.len(), |i| {
                merged[i].handle.as_slice().get_i64_le() >= int_handle
            })
        } else {
            search(merged.len(), |i| merged[i].handle.as_slice() >= handle)
        };

        self.items = Some(merged);
        Ok(())
    }

    /// Read up to `limit` rows from merged FTS results into the provided block.
    async fn read(&mut self, block: &mut Block, limit: usize) -> Result<usize> {

        if self.items.as_ref().unwrap().len() == 0 {
            return Ok(0);
        }
        let mut score_col = if self.score_col_idx.is_some() {
            Some(block.columns.remove(self.score_col_idx.unwrap()))
        } else {
            None
        };
        let old_idx = self.idx;
        let items = self.items.as_ref().unwrap();
        for _ in 0..limit {
            if self.idx >= items.len() {
                break;
            }
            let item = &items[self.idx];
            let score = item.score as f64;
            if let Some(score_col) = score_col.as_mut() {
                score_col.push_value(&score.to_le_bytes());
            }

            block.handles.push_value(&item.handle);
            block.versions.push_version(item.version, false);
            // fill in zero value
            for col in &mut block.columns {
                col.push_null();
            }
            self.idx += 1;
        }
        if score_col.is_some() {
            block
                .columns
                .insert(self.score_col_idx.unwrap(), score_col.unwrap());
        }
        info!("FtsIndexReader read {} rows", self.idx - old_idx);
        
        Ok(self.idx - old_idx)
    }
}


pub struct FtsOtherColumnReader {
    inner_reader: Box<dyn ColumnarFilterReader>,
    raw_data_reader: Option<Box<dyn ColumnarReader>>,
    pass_through: bool,
}

impl FtsOtherColumnReader {
    /// Wrap a columnar reader and optionally hydrate missing columns from raw columnar tables.
    pub fn new(
        inner_reader: Box<dyn ColumnarFilterReader>,
        schema: Schema,
        fts_query_info: Arc<FtsQueryInfo>,
        fts_levels: Arc<FtsLevels>,
        col_levels: Arc<ColumnarLevels>,
        encryption_key: Option<EncryptionKey>,
        pass_through: bool,
    ) -> Result<Self> {
        // if pass_through is true, that means no index file need to be read, and do not need 
        // FtsOtherColumnReader to fill other column.
        if pass_through {
            return Ok(Self {
                inner_reader,
                raw_data_reader: None,
                pass_through,
            });
        }

        let raw_data_schema = Self::generate_raw_data_schema(&schema, &fts_query_info)?;

        let raw_data_reader = if raw_data_schema.is_none() {
            // No additional columns to read from columnar storage
            None
        } else {
            Self::build_raw_data_reader(
                &raw_data_schema.unwrap(),
                fts_levels.clone(),
                col_levels.clone(),
                encryption_key,
            )?
        };
        
        
        Ok(Self{
            inner_reader,
            raw_data_reader,
            pass_through,
        })
    }

    /// Build the raw-data schema required for columns not covered by the FTS index.
    pub fn generate_raw_data_schema(schema: &Schema, fts_query: &Arc<FtsQueryInfo>) -> Result<Option<Schema>> {
        let query_type = fts_query.get_query_type();
        if !SUPPORTED_FTS_TYPES.contains(&query_type) {
            return Err(Error::Other(format!(
                "unsupported FTS query type: {:?}",
                query_type
            )));
        }

        let query_columns = fts_query.get_columns();
        if query_columns.is_empty() {
            return Err(Error::Other("fts_query.columns is empty.".into()));
        }

        for col in query_columns {
            if !col.has_column_id() {
                return Err(Error::Other("missing fts_query.column.column_id".into()));
            }
            if !col.as_accessor().is_string_like() {
                return Err(Error::Other(format!(
                    "fts_query.column.tp must be string for full text search, but got {}",
                    col.get_tp()
                )));
            }
        }

        // Columns that can be satisfied directly from FTS L0 results.
        let inner_schema_buf = schema
            .to_schema_buf()
            .retain_columns(|col| col.get_column_id() != VIRTUAL_SCORE_COLUMN_ID);

        if inner_schema_buf.columns.len() == 0 {
            return Ok(None);
        }
        Ok(Some(inner_schema_buf.into()))
    }

    /// Assemble readers over columnar levels up to the FTS L0 watermark to fetch base columns.
    pub fn build_raw_data_reader(
        schema: &Schema,
        fts_levels: Arc<FtsLevels>,
        col_levels: Arc<ColumnarLevels>,
        encryption_key: Option<EncryptionKey>,
    ) -> Result<Option<Box<dyn ColumnarReader>>> {
        let mut readers: Vec<Box<dyn ColumnarReader>> = vec![];
        for columnar_level in &col_levels.levels {
            if columnar_level.level == 2 {
                let concat_reader = ColumnarConcatReader::new(
                    &columnar_level.files,
                    schema.clone(),
                    None,
                    encryption_key.clone(),
                );
                readers.push(Box::new(concat_reader));
            } else {
                for file in &columnar_level.files {
                    let fts_l0_snap_version = SnapVersion::from(fts_levels.l0_snap_version);
                    if file.get_snap_version().unwrap_or_default() > fts_l0_snap_version {
                        continue;
                    }
                    if !file.has_table(schema.table_id) {
                        continue;
                    }
                    let col_reader = ColumnarTableReader::new(
                        file,
                        schema.clone(),
                        None,
                        encryption_key.clone(),
                    );
                    readers.push(Box::new(col_reader));
                }
            }
        }

        if readers.len() == 1 {
            Ok(Some(readers.pop().unwrap()))
        } else {
            Ok(Some(Box::new(ColumnarMergeReader::new(
                schema.clone(),
                readers,
            ))))
        }
    }

}

#[async_trait]
impl ColumnarFilterReader for FtsOtherColumnReader {
    fn reset(&mut self) {
        self.inner_reader.reset();
    }

    async fn prefetch_ia_remote_segments(
        &mut self,
        tag: &str,
        ia_mgr: &IaManager,
        keyspace_id: u32,
        timeout: Duration,
    ) -> crate::table::Result<Option<f64>>{
        self.inner_reader.prefetch_ia_remote_segments(tag, ia_mgr, keyspace_id, timeout).await
    }

    async fn set_handle_range(
        &mut self,
        start_handle: &[u8],
        end_handle: &[u8],
    ) -> crate::table::Result<()> {
        self.inner_reader
            .set_handle_range(start_handle, end_handle)
            .await
    }

    async fn set_int_handle_range(
        &mut self,
        start_handle: i64,
        end_handle: Option<i64>,
    ) -> crate::table::Result<()> {
        self.inner_reader
            .set_int_handle_range(start_handle, end_handle)
            .await
    }

    fn get_schema(&self) -> &Schema {
        self.inner_reader.get_schema()
    }

    /// Read data through inner reader, then backfill missing columns from raw columnar data if needed.
    async fn try_read_block(
        &mut self,
        block: &mut Block,
        limit: usize,
    ) -> crate::table::Result<(usize /* read_row */, bool /* drained */)> {
        info!("FtsOtherColumnReader is filling the other column within fts search columns");
        if self.pass_through {
            return self.inner_reader.try_read_block(block, limit).await;
        }

        let (total_read_row, drained) = self.inner_reader.try_read_block(block, limit).await?;
        if self.raw_data_reader.is_none() || total_read_row == 0 {
            return Ok((total_read_row, drained));
        }

        let raw_reader = self.raw_data_reader.as_mut().unwrap();
        let raw_schema = raw_reader.schema();

        // Identify columns that need values from raw data (exclude score column).
        let mut column_mappings = Vec::new();
        for (idx, col) in block.columns.iter().enumerate() {
            if col.col_id() == VIRTUAL_SCORE_COLUMN_ID as i32 {
                continue;
            }
            let raw_idx = raw_schema
                .columns
                .iter()
                .position(|c| c.get_column_id() as i32 == col.col_id())
                .ok_or_else(|| {
                    Error::Other(format!(
                        "column {} missing in raw data schema",
                        col.col_id()
                    ))
                })?;
            column_mappings.push((idx, raw_idx));
        }

        if column_mappings.is_empty() {
            return Ok((total_read_row, drained));
        }

        struct ColumnFill {
            dst_idx: usize,
            raw_idx: usize,
            buffer: ColumnBuffer,
        }

        let mut column_fillers: Vec<ColumnFill> = column_mappings
            .iter()
            .map(|(dst_idx, raw_idx)| {
                let template = &block.columns[*dst_idx];
                ColumnFill {
                    dst_idx: *dst_idx,
                    raw_idx: *raw_idx,
                    buffer: ColumnBuffer::new(template.col_id, template.fixed_size, template.nullable),
                }
            })
            .collect();

        let mut raw_block = Block::new(raw_schema);
        let mut needs_fill = Vec::new();

        for row_idx in 0..total_read_row {
            needs_fill.clear();

            for (idx, filler) in column_fillers.iter_mut().enumerate() {
                let orig_col = &block.columns[filler.dst_idx];
                if orig_col.is_nullable() && orig_col.is_null(row_idx) {
                    needs_fill.push(idx);
                } else {
                    filler
                        .buffer
                        .push_value(orig_col.get_not_null_value(row_idx));
                }
            }

            if needs_fill.is_empty() {
                continue;
            }

            let handle = block.handles.get_not_null_value(row_idx);
            raw_reader.seek(handle).await?;
            raw_block.reset();
            let read = raw_reader.read(&mut raw_block, 1).await?;

            for idx in needs_fill.drain(..) {
                let filler = &mut column_fillers[idx];
                let dest_col = &mut filler.buffer;
                if read == 0 {
                    if dest_col.is_nullable() {
                        dest_col.push_null();
                    } else {
                        dest_col.push_zero();
                    }
                    continue;
                }
                let src_col = &raw_block.columns[filler.raw_idx];
                match src_col.get_value(0) {
                    Some(val) => dest_col.push_value(val),
                    None => {
                        if dest_col.is_nullable() {
                            dest_col.push_null();
                        } else {
                            dest_col.push_zero();
                        }
                    }
                }
            }
        }

        for filler in column_fillers {
            block.columns[filler.dst_idx] = filler.buffer;
        }

        Ok((total_read_row, drained))
    }
}
