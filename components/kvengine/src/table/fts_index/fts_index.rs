// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::BinaryHeap, convert::TryInto, sync::Arc};

use async_trait::async_trait;
use bytes::Buf;
use cloud_encryption::EncryptionKey;
use futures::{future::join3, stream::FuturesUnordered, StreamExt};
use ordered_float::OrderedFloat;
use tidb_query_datatype::FieldTypeAccessor;
use tipb::FtsQueryInfo;

use crate::table::{
    columnar::{
        Block, ColumnBuffer, ColumnarConcatReader, ColumnarFilterReader, ColumnarLevels,
        ColumnarMergeReader, ColumnarReader, ColumnarTableReader,
    },
    fts::{lp_key, FtsLevels},
    fts_index::{
        brute_search::{SUPPORTED_FTS_TYPES, VIRTUAL_SCORE_COLUMN_ID},
        fts_index_util::{
            build_tasks, handle_in_range, run_tasks, FtsPartition, FtsSearchPlan, HandleBounds,
            ScoreHeapItem, SearchCtx,
        },
    },
    schema_file::Schema,
    Error, Result, SnapVersion,
};

#[derive(Debug)]
pub struct FtsItem {
    pub handle: Vec<u8>,
    pub version: u64,
    pub score: f32,
    pub level: u8,
    pub idx: u32,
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

    init: bool, // indicate if helpers have been initialized
}

impl FtsIndexReader {
    /// Construct a reader that can serve FTS results merged from current FTS
    /// levels.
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
            init: false,
        })
    }

    /// initialize items and do filter by version and has_newer_version
    async fn init(&mut self) -> Result<()> {
        if self.init {
            return Ok(());
        }

        let top_k = self.fts_query_info.get_top_k() as usize;

        // create FTS L0/L1/L2 partition.
        let index_id = self.fts_query_info.get_index_id();
        let table_id = self.schema.table_id;
        let lpk = lp_key(table_id, index_id);
        let plan = build_tasks(&self.fts_levels, &lpk).await?;
        let FtsSearchPlan { l0, l1, l2 } = plan;
        let l0_partitions: Vec<FtsPartition> =
            l0.iter().map(|task| task.partition.clone()).collect();
        let l1_partitions: Vec<FtsPartition> =
            l1.iter().map(|task| task.partition.clone()).collect();
        let ctx = SearchCtx::new(self.fts_query_info.clone(), self.read_ts);
        let is_common_handle = self.schema.is_common_handle();

        // create handle range for handle filter.
        let bounds = if is_common_handle {
            HandleBounds::Common {
                start: self.start_handle.clone(),
                end: self.end_handle.clone(),
            }
        } else {
            let start = self.start_handle.as_ref().map(|h| {
                let mut bytes = h.as_slice();
                bytes.get_i64_le()
            });
            let end = self.end_handle.as_ref().map(|h| {
                let mut bytes = h.as_slice();
                bytes.get_i64_le()
            });
            HandleBounds::Int { start, end }
        };

        let (l0_res, l1_res, l2_res) = join3(
            run_tasks(l0, &ctx),
            run_tasks(l1, &ctx),
            run_tasks(l2, &ctx),
        )
        .await;

        let l0_items = l0_res?;
        let l1_items = l1_res?;
        let l2_items = l2_res?;

        let merged: Vec<FtsItem> = if top_k == 0 {
            // Without a top_k limit, simply concatenate all candidates before
            // running has_newer_version filtering.
            let mut merged = Vec::new();
            let mut append_items = |items: Vec<FtsItem>| -> Result<()> {
                for mut item in items {
                    if !is_common_handle {
                        let handle_i64 = decode_ftsi64(item.handle.as_slice());
                        item.handle = handle_i64.to_le_bytes().to_vec();
                    }
                    if !handle_in_range(&bounds, item.handle.as_slice()) {
                        continue;
                    }
                    merged.push(item);
                }
                Ok(())
            };
            append_items(l0_items)?;
            append_items(l1_items)?;
            append_items(l2_items)?;
            merged
        } else {
            // Create a min-heap, sort by score, and store the results queried from FTS
            // L0/L1/L2.
            let mut heap: BinaryHeap<ScoreHeapItem> = BinaryHeap::new();
            let mut seq: usize = 0;
            let mut push_items = |items: Vec<FtsItem>| -> Result<()> {
                for mut item in items {
                    if !is_common_handle {
                        let handle_i64 = decode_ftsi64(item.handle.as_slice());
                        item.handle = handle_i64.to_le_bytes().to_vec();
                    }
                    if !handle_in_range(&bounds, item.handle.as_slice()) {
                        continue;
                    }
                    let entry = ScoreHeapItem {
                        score: OrderedFloat(item.score),
                        seq,
                        item,
                    };
                    seq += 1;
                    if heap.len() < top_k {
                        heap.push(entry);
                    } else if let Some(min) = heap.peek() {
                        if entry > *min {
                            heap.pop();
                            heap.push(entry);
                        }
                    }
                }
                Ok(())
            };
            push_items(l0_items)?;
            push_items(l1_items)?;
            push_items(l2_items)?;
            heap.into_iter().map(|entry| entry.item).collect()
        };

        // Do has_newer_version for each item.
        // The specific actions are as follows:
        // L0 --- Perform a has_newer_version check on the 0-th to idx-th files of L0
        // based on item.idx; L1 -- Perform a has_newer_version check on all
        // files of L0 based on item.idx, and also perform a has_newer_version check on
        // the 0-th to idx-th files of L1; L2 -- Perform a has_newer_version
        // check on all files of L0 based on item.idx;
        let mut merged =
            Self::filter_shadowed_items(merged, &l0_partitions, &l1_partitions, self.read_ts)
                .await?;

        // sort by handle
        if is_common_handle {
            merged.sort_by(|a, b| a.handle.cmp(&b.handle));
        } else {
            merged.sort_by(|a, b| {
                a.handle
                    .as_slice()
                    .get_i64_le()
                    .cmp(&b.handle.as_slice().get_i64_le())
            });
        }

        self.items = Some(merged);
        self.init = true;
        Ok(())
    }

    /// Return the cached FTS items;
    /// caller must ensure `init()` was run.
    pub fn get_items(&self) -> Result<&[FtsItem]> {
        self.items.as_deref().ok_or_else(|| {
            Error::Other("FtsIndexReader 的 items 尚未初始化，请先调用 self.init()".into())
        })
    }

    async fn filter_shadowed_items(
        items: Vec<FtsItem>,
        l0_partitions: &[FtsPartition],
        l1_partitions: &[FtsPartition],
        read_ts: u64,
    ) -> Result<Vec<FtsItem>> {
        let mut filtered = Vec::with_capacity(items.len());
        'outer: for item in items {
            let idx = item.idx as usize;
            match item.level {
                0 => {
                    if idx + 1 > l0_partitions.len() {
                        return Err(Error::Other(
                            "idx out of the length of l0_partitions".into(),
                        ));
                    }
                    if Self::has_newer_in_partitions(
                        &l0_partitions[..idx + 1], /* idx+1 means that the file at the idx
                                                    * position also needs to be checked. */
                        &item.handle,
                        item.version,
                        read_ts,
                    )
                    .await?
                    {
                        continue 'outer;
                    }
                }
                1 => {
                    if Self::has_newer_in_partitions(
                        l0_partitions,
                        &item.handle,
                        item.version,
                        read_ts,
                    )
                    .await?
                    {
                        continue 'outer;
                    }
                    if idx + 1 > l1_partitions.len() {
                        return Err(Error::Other(
                            "idx out of the length of l1_partitions".into(),
                        ));
                    }
                    if Self::has_newer_in_partitions(
                        &l1_partitions[..idx + 1], /* idx+1 means that the file at the idx
                                                    * position also needs to be checked. */
                        &item.handle,
                        item.version,
                        read_ts,
                    )
                    .await?
                    {
                        continue 'outer;
                    }
                }
                2 => {
                    if Self::has_newer_in_partitions(
                        l0_partitions,
                        &item.handle,
                        item.version,
                        read_ts,
                    )
                    .await?
                    {
                        continue 'outer;
                    }
                }
                _ => {}
            }
            filtered.push(item);
        }
        Ok(filtered)
    }

    async fn has_newer_in_partitions(
        partitions: &[FtsPartition],
        handle: &[u8],
        version: u64,
        read_ts: u64,
    ) -> Result<bool> {
        if partitions.is_empty() {
            return Ok(false);
        }
        let mut checks = FuturesUnordered::new();
        for partition in partitions.iter() {
            checks.push(async move { partition.has_newer_version(handle, version, read_ts).await });
        }
        while let Some(res) = checks.next().await {
            if res? {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

#[inline]
/// Decode int primary key bytes (big endian comparable form) into i64 used by
/// columnar readers.
fn decode_ftsi64(bytes: &[u8]) -> i64 {
    use codec::convert::decode_comparable_u64_to_i64;

    let raw = u64::from_be_bytes(bytes.try_into().expect("int handle must be 8 bytes"));
    decode_comparable_u64_to_i64(raw)
}

#[async_trait]
impl ColumnarReader for FtsIndexReader {
    /// Return the schema used by the index reader (includes score column when
    /// present).
    fn schema(&self) -> &Schema {
        &self.schema
    }

    /// Seek to a specific handle, run FTS queries over all L0 files, merge and
    /// sort results.
    async fn seek(&mut self, mut handle: &[u8]) -> Result<()> {
        use crate::table::{columnar::get_fixed_size, search};

        self.init().await?;

        let items = self.get_items()?;
        self.idx = if get_fixed_size(&self.schema.handle_column) > 0 {
            let int_handle = handle.get_i64_le();
            search(items.len(), |i| {
                items[i].handle.as_slice().get_i64_le() >= int_handle
            })
        } else {
            search(items.len(), |i| items[i].handle.as_slice() >= handle)
        };

        Ok(())
    }

    /// Read up to `limit` rows from merged FTS results into the provided block.
    async fn read(&mut self, block: &mut Block, limit: usize) -> Result<usize> {
        self.init().await?;

        let mut score_col = if self.score_col_idx.is_some() {
            Some(block.columns.remove(self.score_col_idx.unwrap()))
        } else {
            None
        };
        let old_idx = self.idx;
        for _ in 0..limit {
            let items = self.get_items()?;
            if self.idx >= items.len() {
                break;
            }

            {
                let item = &items[self.idx];
                let score = item.score as f64;
                if let Some(score_col) = score_col.as_mut() {
                    score_col.push_value(&score.to_le_bytes());
                }

                block.handles.push_value(&item.handle);
                block.versions.push_version(item.version, false);
                for col in &mut block.columns {
                    col.push_null();
                }
            }

            self.idx += 1;
        }
        if let Some(col) = score_col {
            block.columns.insert(self.score_col_idx.unwrap(), col);
        }

        Ok(self.idx - old_idx)
    }
}

pub struct FtsOtherColumnReader {
    inner_reader: Box<dyn ColumnarFilterReader>,
    raw_data_reader: Option<Box<dyn ColumnarReader>>,
    pass_through: bool,
}

impl FtsOtherColumnReader {
    /// Wrap a columnar reader and optionally hydrate missing columns from raw
    /// columnar tables.
    pub fn new(
        inner_reader: Box<dyn ColumnarFilterReader>,
        schema: Schema,
        fts_query_info: Arc<FtsQueryInfo>,
        fts_levels: Arc<FtsLevels>,
        col_levels: Arc<ColumnarLevels>,
        encryption_key: Option<EncryptionKey>,
        pass_through: bool,
    ) -> Result<Self> {
        // if pass_through is true, that means no index file need to be read, and do not
        // need FtsOtherColumnReader to fill other column.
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

        Ok(Self {
            inner_reader,
            raw_data_reader,
            pass_through,
        })
    }

    /// Build the raw-data schema required for columns not covered by the FTS
    /// index.
    pub fn generate_raw_data_schema(
        schema: &Schema,
        fts_query: &Arc<FtsQueryInfo>,
    ) -> Result<Option<Schema>> {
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

    /// Assemble readers over columnar levels up to the FTS L0 watermark to
    /// fetch base columns.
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

    /// Read data through inner reader, then backfill missing columns from raw
    /// columnar data if needed.
    async fn try_read_block(
        &mut self,
        block: &mut Block,
        limit: usize,
    ) -> crate::table::Result<(usize /* read_row */, bool /* drained */)> {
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
                    buffer: ColumnBuffer::new(
                        template.col_id,
                        template.fixed_size,
                        template.nullable,
                    ),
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
