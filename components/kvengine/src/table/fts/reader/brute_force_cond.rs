// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{cmp::Ordering, collections::BinaryHeap, sync::Arc, time::Instant};

use async_trait::async_trait;
use bytes::Buf;
use clara_fts::{BruteScoredSearcher, Query};
use tantivy::query::DocumentEvaluation;
use tidb_query_datatype::{FieldTypeFlag, FieldTypeTp};
use tipb::ColumnInfo;

use crate::table::{
    Error, Result,
    columnar::{Block, ColumnarFilterReader},
    schema_file::{Schema, SchemaBuf},
};

/// We will only perform a TopK when the requested TopK is less than this limit.
/// If TopK is larger than this limit, we will not do any TopK, considering that
/// the overhead of maintaining the TopK heap may outweigh the benefits.
/// Maintaining a TopK heap requires us to transform column blocks into row-wise
/// entries, buffer all entries in the memory and finally transform them back
/// to column blocks. So it is not worth doing TopK for large K.
const TOPK_BUFFER_LIMIT: u32 = 50_000;

/// A conditional brute force reader that only performs brute force FTS on rows
/// whose score column is NULL using the query's source columns. Rows that
/// remain NULL because the query did not match are filtered out.
///
/// The inner schema contains every physical source column referenced by the
/// query, with its original table nullability, followed by a nullable score.
/// Source columns are consumed during evaluation and are not exposed in the
/// output. A scored query outputs only a non-null score; an unscored query
/// outputs no data columns. Handles and versions are preserved in both cases.
/// A zero score is a valid match result for filter-mode queries.
pub struct FtsBruteForceCondReader<R> {
    inner: R,
    output_schema: Schema,
    inner_block: Block,
    score_column_idx: usize,
    top_k: Option<u32>,
    document_builder: super::BruteDocumentBuilder,
    brute_searcher: BruteScoredSearcher,
    /// Fallback matches retained for block-local TopK selection and
    /// score-column updates.
    score_results: Vec<clara_fts::ScoredResult>,
    /// A reusable buffer to mark which rows to keep.
    keep_rows: Vec<bool>,

    // =================================================
    // Fields below are for TopK support:
    // When TopK < TOPK_BUFFER_LIMIT is requested, we buffer all qualified
    // rows in a min-heap and only propagate the best TopK rows out.
    // =================================================
    /// A min-heap that tracks the best top_k rows when buffering is needed.
    topk_heap: BinaryHeap<HeapRow>,
    /// Materialized TopK rows sorted by descending score once inner reader is
    /// drained.
    topk_results: Vec<HeapRow>,
    /// Current offset into `topk_results` when streaming them out.
    topk_emit_pos: usize,
    /// Whether the inner reader has been fully drained for the current range.
    topk_ready: bool,
    runtime_stats: crate::table::fts::FtsRuntimeStats,
}

impl FtsBruteForceCondReader<()> {
    /// Generates an inner schema containing only the physical columns needed
    /// to evaluate this query and a trailing nullable score.
    ///
    /// Unlike [`super::FtsBruteForceReader::build_inner_schema`], this schema
    /// does not retain the TableScan projection. The conditional path merges
    /// indexed and unindexed rows before filtering. Project-only columns are
    /// intentionally excluded: this reader consumes the query source columns
    /// during evaluation, then [`super::FtsJoinReader`] loads the final
    /// TableScan projection by handle after filtering.
    ///
    /// IMPORTANT: query_schema and query must be first validated before calling
    /// this function.
    pub fn build_inner_schema(
        query_schema: &Schema,
        source_schema: &Schema,
        query: &Query,
    ) -> Result<Schema> {
        let mut columns = Vec::new();
        for column_id in super::document_column_ids(query) {
            let source_column = source_schema
                .find_column_by_id(column_id)
                .cloned()
                .ok_or_else(|| {
                    Error::Other(format!(
                        "cannot find FTS source column {} for conditional fallback",
                        column_id
                    ))
                })?;
            columns.push(source_column);
        }
        // The conditional path always needs an internal score column, including
        // for FtsQueryTypeNoScore. A non-NULL score marks a row already evaluated
        // by the index, while a NULL score marks a row that still requires
        // brute-force fallback. This reader consumes the internal score after
        // filtering for a no-score request.
        let score_col = {
            if query.info().get_query_type() == tipb::FtsQueryType::FtsQueryTypeWithScore {
                let col = query_schema.columns.last().unwrap();
                debug_assert_eq!(col.get_column_id(), super::VIRTUAL_SCORE_COLUMN_ID);
                debug_assert_eq!(col.get_tp(), FieldTypeTp::Float as i32);
            }
            let mut col = ColumnInfo::new();
            col.set_column_id(super::VIRTUAL_SCORE_COLUMN_ID);
            col.set_tp(FieldTypeTp::Float as i32);
            col
        };
        columns.push(score_col);
        Ok(Schema::new(SchemaBuf::new(
            query_schema.table_id,
            query_schema.handle_column.clone(),
            query_schema.version_column.clone(),
            columns,
            query_schema.pk_col_ids.clone(),
            query_schema.max_col_id,
            query_schema.vector_indexes.clone(), // As a query schema it should be null
            query_schema.fulltext_indexes.clone(), // As a query schema it should be null
            query_schema.sc_spec.clone(),
            query_schema.partitions.clone(),
        )))
    }
}

impl<R: ColumnarFilterReader> FtsBruteForceCondReader<R> {
    pub fn new(inner: R, query: &Query) -> Result<Self> {
        super::validate_fts_source_score_schema(
            inner.get_schema(),
            query,
            "FtsBruteForceCondReader",
        )?;
        let document_builder = super::BruteDocumentBuilder::new(inner.get_schema(), query)
            .map_err(|error| Error::Other(error.to_string()))?;
        let brute_searcher =
            BruteScoredSearcher::new(query).map_err(|e| Error::Other(e.to_string()))?;
        let top_k = super::effective_top_k(query).map(|k| k as u32);
        let score_column_idx = inner.get_schema().columns.len() - 1;

        // Query source columns are private inputs of this transformation. Its
        // output carries only handle/version and, for scored queries, a
        // non-null score. Final projected table columns are loaded by
        // FtsJoinReader.
        let mut output_buf = inner.get_schema().to_schema_buf();
        let mut output_inner = (*output_buf.inner).clone();
        output_inner.columns.clear();
        if query.info().get_query_type() == tipb::FtsQueryType::FtsQueryTypeWithScore {
            let mut score_column = inner.get_schema().columns[score_column_idx].clone();
            let mut flag = FieldTypeFlag::from_bits_truncate(score_column.get_flag() as u32);
            // Inner score stays nullable: NULL means "needs fallback". After
            // `transform_block`, unmatched rows are dropped, so every emitted
            // row has a score. Mark output NOT NULL to describe that invariant
            // and match FtsJoinReader's expected score nullability.
            flag.insert(FieldTypeFlag::NOT_NULL);
            score_column.set_flag(flag.bits() as i32);
            output_inner.columns.push(score_column);
        }
        output_buf.inner = Arc::new(output_inner);
        let output_schema = Schema::new(output_buf);
        let inner_block = Block::new(inner.get_schema());
        Ok(Self {
            inner,
            output_schema,
            inner_block,
            score_column_idx,
            top_k,
            document_builder,
            brute_searcher,
            score_results: Vec::new(),
            keep_rows: Vec::new(),

            topk_heap: BinaryHeap::new(),
            topk_results: Vec::new(),
            topk_emit_pos: 0,
            topk_ready: false,
            runtime_stats: crate::table::fts::FtsRuntimeStats::default(),
        })
    }

    #[inline]
    fn score_column_idx(&self) -> usize {
        self.score_column_idx
    }

    /// Given a block with possibly NULL scores, fill in the scores using
    /// brute-force search on the query source columns, and filter out rows that
    /// do not match.
    fn transform_block(&mut self) -> Result<usize> {
        let score_column_idx = self.score_column_idx();
        let block = &mut self.inner_block;
        let rows = block.length();
        if rows == 0 {
            return Ok(0);
        }

        let mut has_unindexed = false;
        {
            let score_col = &block.columns[score_column_idx];

            self.score_results.clear();
            for row in 0..rows {
                if !score_col.is_null(row) {
                    continue;
                }
                has_unindexed = true;
                self.runtime_stats.fallback_eval_count += 1;
                let document = self
                    .document_builder
                    .build(block, row)
                    .map_err(|error| Error::Other(error.to_string()))?;
                let evaluation = self
                    .brute_searcher
                    .evaluate_document(&document)
                    .map_err(|error| Error::Other(error.to_string()))?;
                if let DocumentEvaluation::Match(score) = evaluation {
                    self.runtime_stats.fallback_match_count += 1;
                    self.score_results.push(clara_fts::ScoredResult {
                        doc_id: row as u32,
                        score,
                    });
                }
            }
        }
        if !has_unindexed {
            return Ok(block.length());
        }

        {
            let score_col = &mut block.columns[score_column_idx];

            if let Some(top_k) = self.top_k {
                if self.score_results.len() > top_k as usize {
                    self.score_results
                        .select_nth_unstable_by(top_k as usize, |a, b| {
                            b.score.partial_cmp(&a.score).unwrap()
                        });
                    self.score_results.truncate(top_k as usize);
                }
            }

            for result in &self.score_results {
                let row = result.doc_id as usize;
                // Update score column in place.
                score_col.set_null(row, false);
                let score_bytes = (result.score as f64).to_le_bytes();
                score_col
                    .mut_not_null_value(row)
                    .copy_from_slice(&score_bytes);
            }

            self.keep_rows.clear();
            self.keep_rows.resize(rows, false);
            for row in 0..rows {
                self.keep_rows[row] = !score_col.is_null(row);
            }
        }

        let keep_rows = &self.keep_rows;
        block.retain_rows(|row| keep_rows[row]);
        Ok(block.length())
    }

    fn reset_topk_state(&mut self) {
        self.topk_heap.clear();
        self.topk_results.clear();
        self.topk_emit_pos = 0;
        self.topk_ready = false;
    }

    #[inline]
    fn active_topk_limit(&self) -> Option<usize> {
        match self.top_k {
            Some(k) if k > 0 && k < TOPK_BUFFER_LIMIT => Some(k as usize),
            _ => None,
        }
    }

    fn feed_block_to_topk(&mut self, topk_limit: usize) {
        if topk_limit == 0 {
            return;
        }
        #[cfg(debug_assertions)]
        self.debug_assert_scores_non_null();
        let block = &self.inner_block;
        let score_col = block.columns.last().unwrap();
        for row in 0..block.length() {
            if score_col.is_null(row) {
                continue;
            }
            let score = score_col.get_not_null_value(row).get_f64_le();
            if !score.is_finite() {
                continue;
            }

            if self.topk_heap.len() < topk_limit {
                let mut entry = HeapRow::default();
                entry.capture_from_block(block, row, score);
                self.topk_heap.push(entry);
            } else if let Some(mut weakest) = self.topk_heap.peek_mut() {
                // We only do column->row convert when we are sure the row can enter the TopK
                // heap.
                if score.total_cmp(&weakest.score) == Ordering::Greater {
                    weakest.capture_from_block(block, row, score);
                }
            }
        }
    }

    fn project_result_block(&self, output: &mut Block) {
        #[cfg(debug_assertions)]
        self.debug_assert_scores_non_null();
        let source = &self.inner_block;
        output.reset();
        let rows = source.length();
        output.handles.append(&source.handles, 0, rows);
        output.versions.append(&source.versions, 0, rows);
        if !output.columns.is_empty() {
            debug_assert_eq!(output.columns.len(), 1);
            output.columns[0].append(&source.columns[self.score_column_idx], 0, rows);
        }
    }

    #[cfg(debug_assertions)]
    #[inline]
    fn debug_assert_scores_non_null(&self) {
        let score_col = &self.inner_block.columns[self.score_column_idx];
        debug_assert!(
            (0..self.inner_block.length()).all(|row| !score_col.is_null(row)),
            "FtsBruteForceCondReader emitted a NULL score",
        );
    }
}

#[async_trait]
impl<R: ColumnarFilterReader> ColumnarFilterReader for FtsBruteForceCondReader<R> {
    #[inline]
    async fn set_handle_range(&mut self, start_handle: &[u8], end_handle: &[u8]) -> Result<()> {
        self.reset_topk_state();
        self.inner.set_handle_range(start_handle, end_handle).await
    }

    #[inline]
    async fn set_int_handle_range(
        &mut self,
        start_handle: i64,
        end_handle: Option<i64>,
    ) -> Result<()> {
        self.reset_topk_state();
        self.inner
            .set_int_handle_range(start_handle, end_handle)
            .await
    }

    #[inline]
    fn get_schema(&self) -> &Schema {
        &self.output_schema
    }

    #[inline]
    fn reset(&mut self) {
        self.reset_topk_state();
        self.inner_block.reset();
        self.inner.reset();
    }

    #[inline]
    async fn prefetch_ia_remote_segments(
        &mut self,
        tag: &str,
        ia_mgr: &crate::ia::manager::IaManager,
        keyspace_id: u32,
        timeout: std::time::Duration,
    ) -> crate::table::columnar::ColumnarPrefetchResult {
        self.inner
            .prefetch_ia_remote_segments(tag, ia_mgr, keyspace_id, timeout)
            .await
    }

    #[inline]
    fn get_remote_segment_stats(&self) -> crate::table::Result<(usize, usize)> {
        self.inner.get_remote_segment_stats()
    }

    #[inline]
    async fn try_read_block(&mut self, block: &mut Block, limit: usize) -> Result<(usize, bool)> {
        // TODO: Currently there are double TopK when unindexed data are very few
        // (indexed part already satisfy TopK).
        if let Some(topk_limit) = self.active_topk_limit() {
            if !self.topk_ready {
                let read_limit = limit.max(1);
                loop {
                    let (read_rows, drained) = self
                        .inner
                        .try_read_block(&mut self.inner_block, read_limit)
                        .await?;
                    let processing_start = Instant::now();
                    if read_rows > 0 {
                        let transform_result = self.transform_block();
                        self.runtime_stats.fallback_eval_time_sum_ns +=
                            crate::table::fts::elapsed_ns(processing_start);
                        let kept = transform_result?;
                        if kept > 0 {
                            let processing_start = Instant::now();
                            self.feed_block_to_topk(topk_limit);
                            self.runtime_stats.fallback_eval_time_sum_ns +=
                                crate::table::fts::elapsed_ns(processing_start);
                        }
                    } else {
                        self.runtime_stats.fallback_eval_time_sum_ns +=
                            crate::table::fts::elapsed_ns(processing_start);
                    }
                    if drained {
                        break;
                    }
                }
                let processing_start = Instant::now();
                self.topk_results.clear();
                self.topk_results.extend(self.topk_heap.drain());
                self.topk_emit_pos = 0;
                self.topk_ready = true;
                block.reset();
                self.runtime_stats.fallback_eval_time_sum_ns +=
                    crate::table::fts::elapsed_ns(processing_start);
            }

            let processing_start = Instant::now();
            if self.topk_emit_pos >= self.topk_results.len() {
                self.runtime_stats.fallback_eval_time_sum_ns +=
                    crate::table::fts::elapsed_ns(processing_start);
                return Ok((0, true));
            }

            block.reset();
            let remaining = self.topk_results.len() - self.topk_emit_pos;
            let emit = remaining.min(limit);
            for idx in 0..emit {
                self.topk_results[self.topk_emit_pos + idx].write_to_block(block);
            }
            self.topk_emit_pos += emit;
            let drained = self.topk_emit_pos >= self.topk_results.len();
            self.runtime_stats.fts_candidate_count += emit as u64;
            self.runtime_stats.fallback_eval_time_sum_ns +=
                crate::table::fts::elapsed_ns(processing_start);
            return Ok((emit, drained));
        }

        let (read_rows, drained) = self
            .inner
            .try_read_block(&mut self.inner_block, limit)
            .await?;
        if read_rows == 0 {
            let processing_start = Instant::now();
            block.reset();
            self.runtime_stats.fallback_eval_time_sum_ns +=
                crate::table::fts::elapsed_ns(processing_start);
            return Ok((0, drained));
        }
        let processing_start = Instant::now();
        let transform_result = self.transform_block();
        if transform_result.is_ok() {
            self.project_result_block(block);
        }
        self.runtime_stats.fallback_eval_time_sum_ns +=
            crate::table::fts::elapsed_ns(processing_start);
        let kept = transform_result?;
        self.runtime_stats.fts_candidate_count += kept as u64;
        Ok((kept, drained))
    }

    #[inline]
    fn runtime_stats(&self) -> crate::table::columnar::ColumnarRuntimeStats {
        self.inner.runtime_stats()
    }

    fn fts_runtime_stats(&self) -> crate::table::fts::FtsRuntimeStats {
        let mut stats = self.runtime_stats;
        stats.merge(&self.inner.fts_runtime_stats());
        stats
    }
}

#[derive(Default)]
struct HeapRow {
    handle: Vec<u8>,
    version: u64,
    is_deleted: bool,
    score: f64,
}

impl HeapRow {
    fn capture_from_block(&mut self, block: &Block, row_idx: usize, score: f64) {
        self.score = score;

        self.handle.clear();
        self.handle
            .extend_from_slice(block.handles.get_not_null_value(row_idx));

        self.version = block.versions.get_version(row_idx);
        self.is_deleted = block.versions.is_null(row_idx);
    }

    fn write_to_block(&self, block: &mut Block) {
        block.handles.push_value(&self.handle);
        block.versions.push_version(self.version, self.is_deleted);
        debug_assert_eq!(block.columns.len(), 1);
        let score_col = block.columns.last_mut().unwrap();
        score_col.push_value(&self.score.to_le_bytes());
    }
}

impl PartialEq for HeapRow {
    fn eq(&self, other: &Self) -> bool {
        self.score.to_bits() == other.score.to_bits() && self.handle == other.handle
    }
}

impl Eq for HeapRow {}

impl PartialOrd for HeapRow {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for HeapRow {
    fn cmp(&self, other: &Self) -> Ordering {
        match other.score.total_cmp(&self.score) {
            Ordering::Equal => other.handle.cmp(&self.handle),
            ord => ord,
        }
    }
}

#[cfg(test)]
mod tests {
    use bytes::Buf;
    use clara_fts::{
        FTS_MATCH_EXPR_METADATA_VERSION, IndexLayout, Query, index_for_test,
        test_util::{PlainFtsQueryInfo, make_scored_query, make_unscored_query},
    };
    use kvenginepb::fts::{FullTextAnalyzerType, FullTextIndexFieldDef, FullTextIndexFieldOption};
    use tidb_query_datatype::{FieldTypeAccessor, FieldTypeFlag, FieldTypeTp};

    use super::FtsBruteForceCondReader;
    use crate::table::{
        Error,
        columnar::{Block, ColumnarFilterReader, MockColumnarFilterReader},
        fts::{
            IntPk,
            reader::VIRTUAL_SCORE_COLUMN_ID,
            test_util::{SchemaBuilder, make_standard_filter_match_expr_query, new_block},
        },
        schema_file::Schema,
    };

    const SCORE_COLUMN_IDX: usize = 0;
    const TABLE_ID: i64 = 100;
    const TEXT_COL_ID: i64 = 7;

    fn build_schema() -> Schema {
        SchemaBuilder::<IntPk>::new(TABLE_ID)
            .column(TEXT_COL_ID, FieldTypeTp::String)
            .fts_score_column(true)
            .schema()
    }

    #[test]
    fn build_inner_schema_rejects_source_column_missing_from_source_schema() {
        let query_schema = build_schema();
        let source_schema = SchemaBuilder::<IntPk>::new(TABLE_ID).schema();
        let query = make_scored_query(&PlainFtsQueryInfo {
            query: "rust".to_string(),
            column_id: TEXT_COL_ID,
            index_id: 1,
            ..Default::default()
        });
        assert!(
            query
                .info()
                .get_columns()
                .iter()
                .any(|column| column.get_column_id() == TEXT_COL_ID),
            "test query must carry request-level column metadata",
        );

        let error = match FtsBruteForceCondReader::build_inner_schema(
            &query_schema,
            &source_schema,
            &query,
        ) {
            Ok(_) => panic!("missing source column unexpectedly used query metadata"),
            Err(error) => error,
        };
        assert!(error.to_string().contains(&format!(
            "cannot find FTS source column {} for conditional fallback",
            TEXT_COL_ID
        )));
    }

    #[test]
    fn build_inner_schema_reads_only_query_columns_and_preserves_not_null() {
        let project_only_column_id = TEXT_COL_ID + 1;
        let query_schema = SchemaBuilder::<IntPk>::new(TABLE_ID)
            .column(project_only_column_id, FieldTypeTp::LongLong)
            .fts_score_column(false)
            .schema();
        let source_schema = SchemaBuilder::<IntPk>::new(TABLE_ID)
            .column_not_null(TEXT_COL_ID, FieldTypeTp::String)
            .column(project_only_column_id, FieldTypeTp::LongLong)
            .schema();
        let query = make_scored_query(&PlainFtsQueryInfo {
            query: "rust".to_string(),
            column_id: TEXT_COL_ID,
            index_id: 1,
            ..Default::default()
        });

        let inner =
            FtsBruteForceCondReader::build_inner_schema(&query_schema, &source_schema, &query)
                .unwrap();
        assert_eq!(inner.columns.len(), 2);
        assert_eq!(inner.columns[0].get_column_id(), TEXT_COL_ID);
        assert!(inner.columns[0].flag().contains(FieldTypeFlag::NOT_NULL));
        assert_eq!(inner.columns[1].get_column_id(), VIRTUAL_SCORE_COLUMN_ID);
    }

    fn prefix_query() -> Query {
        let mut index_field = FullTextIndexFieldDef::new();
        index_field.set_col_id(TEXT_COL_ID);
        let mut option = FullTextIndexFieldOption::new();
        option.set_analyzer_type(FullTextAnalyzerType::FtsAnalyzerStandardV1);
        option.set_enable_bm25(true);
        index_field.set_index_field_option(option);

        let mut info = PlainFtsQueryInfo::default().as_query_info();
        info.set_query_type(tipb::FtsQueryType::FtsQueryTypeNoScore);
        let mut expr = tipb::Expr::new();
        expr.set_tp(tipb::ExprType::ScalarFunc);
        expr.set_sig(tipb::ScalarFuncSig::FtsMatchPrefix);
        expr.set_val(
            serde_json::to_vec(&serde_json::json!({
                "version": FTS_MATCH_EXPR_METADATA_VERSION,
                "score_mode": "inherit",
                "query": "rus",
                "fields": [{
                    "col_id": TEXT_COL_ID,
                    "index_field": "STANDARD_V1",
                }],
            }))
            .unwrap(),
        );
        info.mut_match_expr().push(expr);
        Query::new_with_index_layout(info, &[index_field], &IndexLayout::from_field_names(["0"]))
            .unwrap()
    }

    #[tokio::test]
    async fn prefix_matches_rows_requiring_fallback() {
        let schema = build_schema();
        let indexed_block = new_block::<IntPk>(&schema, |row| {
            row(1, 10, false, |datum| {
                datum.null();
                datum(0.9);
            });
        });
        let query = prefix_query();
        let mut indexed_reader = FtsBruteForceCondReader::new(
            MockColumnarFilterReader::new(schema.clone(), indexed_block),
            &query,
        )
        .unwrap();
        assert_eq!(indexed_reader.read_all().await.length(), 1);

        let fallback_block = new_block::<IntPk>(&schema, |row| {
            row(2, 10, false, |datum| {
                datum("rust");
                datum.null();
            });
            row(3, 10, false, |datum| {
                datum("database");
                datum.null();
            });
        });
        let mut fallback_reader = FtsBruteForceCondReader::new(
            MockColumnarFilterReader::new(schema, fallback_block),
            &query,
        )
        .unwrap();
        let output = fallback_reader.read_all().await;
        assert!(fallback_reader.get_schema().columns.is_empty());
        let expected = new_block::<IntPk>(fallback_reader.get_schema(), |row| {
            row(2, 10, false, |_| {});
        });
        assert!(output.eq(&expected));
    }

    #[tokio::test]
    async fn fills_scores_and_filters_unmatched_rows() {
        let schema = build_schema();
        let block = new_block::<IntPk>(&schema, |row| {
            row(1, 10, false, |datum| {
                datum.null();
                datum(0.9);
            });
            row(2, 10, false, |datum| {
                datum.null();
                datum(0.0);
            });
            row(3, 9, false, |datum| {
                datum("rust search");
                datum.null();
            });
            row(4, 9, false, |datum| {
                datum("plain text");
                datum.null();
            });
            row(5, 8, false, |datum| {
                datum.null();
                datum.null();
            });
        });
        let mut reader = FtsBruteForceCondReader::new(
            MockColumnarFilterReader::new(schema.clone(), block),
            &make_scored_query(&PlainFtsQueryInfo {
                query: "rust".into(),
                column_id: TEXT_COL_ID,
                index_id: 1,
                ..Default::default()
            }),
        )
        .unwrap();

        let mut output = reader.read_all().await;
        assert_eq!(output.length(), 3);

        output.sort();
        assert_eq!(output.handles.get_int_handle_value(0), 1);
        assert_eq!(output.handles.get_int_handle_value(1), 2);
        assert_eq!(output.handles.get_int_handle_value(2), 3);

        assert_eq!(
            reader.get_schema().columns[SCORE_COLUMN_IDX].get_column_id(),
            VIRTUAL_SCORE_COLUMN_ID
        );
        assert!(
            reader.get_schema().columns[SCORE_COLUMN_IDX]
                .flag()
                .contains(FieldTypeFlag::NOT_NULL)
        );
        let score_col = &output.columns[SCORE_COLUMN_IDX];
        assert_eq!(score_col.get_not_null_value(0).get_f64_le(), 0.9);
        assert_eq!(score_col.get_not_null_value(1).get_f64_le(), 0.0);
        assert!(score_col.get_not_null_value(2).get_f64_le() > 0.0);
        let stats = reader.fts_runtime_stats();
        assert_eq!(stats.fallback_eval_count, 3);
        assert_eq!(stats.fallback_match_count, 1);
        assert_eq!(stats.fts_candidate_count, 3);
        assert!(stats.fallback_eval_time_sum_ns > 0);
    }

    #[tokio::test]
    async fn keeps_zero_score_const_matches() {
        let schema = build_schema();
        let block = new_block::<IntPk>(&schema, |row| {
            row(1, 10, false, |datum| {
                datum("rust match");
                datum.null();
            });
            row(2, 10, false, |datum| {
                datum("unrelated topic");
                datum.null();
            });
        });
        let query = make_standard_filter_match_expr_query("rust", TEXT_COL_ID, 1).unwrap();
        let mut reader =
            FtsBruteForceCondReader::new(MockColumnarFilterReader::new(schema, block), &query)
                .unwrap();

        let output = reader.read_all().await;
        assert_eq!(output.length(), 1);
        assert_eq!(output.handles.get_int_handle_value(0), 1);
        assert_eq!(
            output.columns[SCORE_COLUMN_IDX]
                .get_not_null_value(0)
                .get_f64_le(),
            0.0
        );
    }

    #[tokio::test]
    async fn fills_scores_for_unscored_queries() {
        let schema = build_schema();
        let block = new_block::<IntPk>(&schema, |row| {
            row(1, 10, false, |datum| {
                datum("rust match");
                datum.null();
            });
            row(2, 10, false, |datum| {
                datum("unrelated topic");
                datum.null();
            });
        });
        let mut reader = FtsBruteForceCondReader::new(
            MockColumnarFilterReader::new(schema.clone(), block),
            &make_unscored_query(&PlainFtsQueryInfo {
                query: "rust".into(),
                column_id: TEXT_COL_ID,
                index_id: 1,
                ..Default::default()
            }),
        )
        .unwrap();

        let output = reader.read_all().await;
        assert_eq!(output.length(), 1);
        let expected = new_block::<IntPk>(reader.get_schema(), |row| {
            row(1, 10, false, |_| {});
        });
        assert!(output.eq(&expected));
        assert!(reader.get_schema().columns.is_empty());
    }

    #[tokio::test]
    async fn returns_zero_when_all_rows_filtered_out() {
        let schema = build_schema();
        let block = new_block::<IntPk>(&schema, |row| {
            row(1, 5, false, |datum| {
                datum("python only");
                datum.null();
            });
            row(2, 5, false, |datum| {
                datum.null();
                datum.null();
            });
        });
        let mut reader = FtsBruteForceCondReader::new(
            MockColumnarFilterReader::new(schema.clone(), block),
            &make_scored_query(&PlainFtsQueryInfo {
                query: "rust".into(),
                column_id: TEXT_COL_ID,
                index_id: 1,
                ..Default::default()
            }),
        )
        .unwrap();

        let output = reader.read_all().await;
        assert_eq!(output.length(), 0);
        let expected = Block::new(reader.get_schema());
        assert!(output.eq(&expected));
    }

    #[tokio::test]
    async fn mixes_indexed_and_fallback_hits() {
        let schema = build_schema();
        let block = new_block::<IntPk>(&schema, |row| {
            row(1, 11, false, |datum| {
                datum("already_scored");
                datum(0.5);
            });
            row(2, 11, false, |datum| {
                datum("bad score");
                datum(-0.2);
            });
            row(3, 11, false, |datum| {
                datum("rust journey");
                datum.null();
            });
            row(4, 11, false, |datum| {
                datum("python world");
                datum.null();
            });
            row(5, 11, false, |datum| {
                datum("rust ecosystem");
                datum.null();
            });
            row(6, 11, false, |datum| {
                datum("nothing relevant");
                datum.null();
            });
        });
        let mut reader = FtsBruteForceCondReader::new(
            MockColumnarFilterReader::new(schema.clone(), block),
            &make_scored_query(&PlainFtsQueryInfo {
                query: "rust".into(),
                column_id: TEXT_COL_ID,
                index_id: 1,
                ..Default::default()
            }),
        )
        .unwrap();

        let mut output = reader.read_all().await;
        assert_eq!(output.length(), 4);
        output.sort();
        assert_eq!(output.handles.get_int_handle_value(0), 1);
        assert_eq!(output.handles.get_int_handle_value(1), 2);
        assert_eq!(output.handles.get_int_handle_value(2), 3);
        assert_eq!(output.handles.get_int_handle_value(3), 5);

        let score_col = &output.columns[SCORE_COLUMN_IDX];
        assert_eq!(score_col.get_not_null_value(0).get_f64_le(), 0.5);
        assert_eq!(score_col.get_not_null_value(1).get_f64_le(), -0.2);
        assert!(score_col.get_not_null_value(2).get_f64_le() > 0.0);
        assert!(score_col.get_not_null_value(3).get_f64_le() > 0.0);
        let stats = reader.fts_runtime_stats();
        assert_eq!(stats.fallback_eval_count, 4);
        assert_eq!(stats.fallback_match_count, 2);
        assert_eq!(stats.fts_candidate_count, 4);
    }

    #[test]
    fn rejects_non_nullable_score_column() {
        let schema = SchemaBuilder::<IntPk>::new(TABLE_ID)
            .column(TEXT_COL_ID, FieldTypeTp::String)
            .fts_score_column(false)
            .schema();
        let reader = MockColumnarFilterReader::new(schema.clone(), Block::new(&schema));
        let err = match FtsBruteForceCondReader::new(
            reader,
            &make_scored_query(&PlainFtsQueryInfo {
                query: "rust".into(),
                column_id: TEXT_COL_ID,
                index_id: 1,
                ..Default::default()
            }),
        ) {
            Ok(_) => panic!("expected schema validation error"),
            Err(err) => err,
        };
        match err {
            Error::Other(msg) => {
                assert!(
                    msg.contains("score column nullable=false"),
                    "unexpected error message: {}",
                    msg
                );
            }
            other => panic!("expected Error::Other, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn with_score_topk_limits_results() {
        let schema = build_schema();
        let block = new_block::<IntPk>(&schema, |row| {
            row(1, 20, false, |datum| {
                datum("rust alpha");
                datum(0.3);
            });
            row(2, 20, false, |datum| {
                datum("rust beta");
                datum(0.9);
            });
            row(3, 20, false, |datum| {
                datum("rust gamma");
                datum(0.8);
            });
            row(4, 20, false, |datum| {
                datum("rust delta");
                datum(1.5);
            });
            row(5, 20, false, |datum| {
                datum("rust epsilon");
                datum(0.6);
            });
        });
        let mut reader = FtsBruteForceCondReader::new(
            MockColumnarFilterReader::new(schema.clone(), block),
            &make_scored_query(&PlainFtsQueryInfo {
                query: "rust".into(),
                column_id: TEXT_COL_ID,
                index_id: 1,
                top_k: 3,
                ..Default::default()
            }),
        )
        .unwrap();

        let mut output = reader.read_all().await;
        assert_eq!(output.length(), 3);

        output.sort();
        let expected = new_block::<IntPk>(reader.get_schema(), |row| {
            row(2, 20, false, |datum| {
                datum(0.9);
            });
            row(3, 20, false, |datum| {
                datum(0.8);
            });
            row(4, 20, false, |datum| {
                datum(1.5);
            });
        });
        assert!(output.eq(&expected));
        let stats = reader.fts_runtime_stats();
        assert_eq!(stats.fallback_eval_count, 0);
        assert_eq!(stats.fallback_match_count, 0);
        assert_eq!(stats.fts_candidate_count, 3);
    }

    #[tokio::test]
    async fn fallback_match_count_is_before_topk_trimming() {
        let schema = build_schema();
        let block = new_block::<IntPk>(&schema, |row| {
            for handle in 1..=5 {
                row(handle, 20, false, |datum| {
                    datum("rust document");
                    datum.null();
                });
            }
        });
        let mut reader = FtsBruteForceCondReader::new(
            MockColumnarFilterReader::new(schema.clone(), block),
            &make_scored_query(&PlainFtsQueryInfo {
                query: "rust".into(),
                column_id: TEXT_COL_ID,
                index_id: 1,
                top_k: 3,
                ..Default::default()
            }),
        )
        .unwrap();

        let output = reader.read_all().await;
        assert_eq!(output.length(), 3);
        let stats = reader.fts_runtime_stats();
        assert_eq!(stats.fallback_eval_count, 5);
        assert_eq!(stats.fallback_match_count, 5);
        assert_eq!(stats.fts_candidate_count, 3);
    }

    #[tokio::test]
    async fn zero_top_k_means_unlimited() {
        let schema = build_schema();
        let block = new_block::<IntPk>(&schema, |row| {
            row(1, 20, false, |datum| {
                datum("rust alpha");
                datum(0.3);
            });
            row(2, 20, false, |datum| {
                datum("rust beta");
                datum(0.9);
            });
            row(3, 20, false, |datum| {
                datum("rust gamma");
                datum(0.8);
            });
        });
        let mut reader = FtsBruteForceCondReader::new(
            MockColumnarFilterReader::new(schema.clone(), block),
            &make_scored_query(&PlainFtsQueryInfo {
                query: "rust".into(),
                column_id: TEXT_COL_ID,
                index_id: 1,
                top_k: 0,
                ..Default::default()
            }),
        )
        .unwrap();

        let output = reader.read_all().await;
        assert_eq!(output.length(), 3);
    }

    #[tokio::test]
    async fn topk_respects_limit_across_calls() {
        let schema = build_schema();
        let block = new_block::<IntPk>(&schema, |row| {
            row(1, 20, false, |datum| {
                datum("rust alpha");
                datum(0.3);
            });
            row(2, 20, false, |datum| {
                datum("rust beta");
                datum(0.9);
            });
            row(3, 20, false, |datum| {
                datum("rust gamma");
                datum(0.8);
            });
            row(4, 20, false, |datum| {
                datum("rust delta");
                datum(1.5);
            });
            row(5, 20, false, |datum| {
                datum("rust epsilon");
                datum(0.6);
            });
        });
        let mut reader = FtsBruteForceCondReader::new(
            MockColumnarFilterReader::new(schema.clone(), block),
            &make_scored_query(&PlainFtsQueryInfo {
                query: "rust".into(),
                column_id: TEXT_COL_ID,
                index_id: 1,
                top_k: 3,
                ..Default::default()
            }),
        )
        .unwrap();

        let mut output = reader.read_all().await;
        assert_eq!(output.length(), 3);
        output.sort();
        let expected = new_block::<IntPk>(reader.get_schema(), |row| {
            row(2, 20, false, |datum| {
                datum(0.9);
            });
            row(3, 20, false, |datum| {
                datum(0.8);
            });
            row(4, 20, false, |datum| {
                datum(1.5);
            });
        });
        assert!(output.eq(&expected));
    }

    /// A simple `ColumnarFilterReader` mock that returns multiple prebuilt
    /// blocks in sequence.
    struct MultiBlockMockReader {
        schema: Schema,
        blocks: Vec<Block>,
        pos: usize,
    }

    impl MultiBlockMockReader {
        fn new(schema: Schema, blocks: Vec<Block>) -> Self {
            Self {
                schema,
                blocks,
                pos: 0,
            }
        }
    }

    #[async_trait::async_trait]
    impl ColumnarFilterReader for MultiBlockMockReader {
        async fn set_handle_range(
            &mut self,
            _start_handle: &[u8],
            _end_handle: &[u8],
        ) -> crate::table::Result<()> {
            Ok(())
        }

        async fn set_int_handle_range(
            &mut self,
            _start_handle: i64,
            _end_handle: Option<i64>,
        ) -> crate::table::Result<()> {
            Ok(())
        }

        fn get_schema(&self) -> &Schema {
            &self.schema
        }

        fn reset(&mut self) {
            self.pos = 0;
        }

        async fn prefetch_ia_remote_segments(
            &mut self,
            _tag: &str,
            _ia_mgr: &crate::ia::manager::IaManager,
            _keyspace_id: u32,
            _timeout: std::time::Duration,
        ) -> crate::table::columnar::ColumnarPrefetchResult {
            Ok((None, Vec::new()))
        }

        async fn try_read_block(
            &mut self,
            block: &mut Block,
            _limit: usize,
        ) -> crate::table::Result<(usize, bool)> {
            block.reset();
            if self.pos >= self.blocks.len() {
                return Ok((0, true));
            }
            let data = &self.blocks[self.pos];
            self.pos += 1;
            let rows = data.length();
            block.append(data, 0, rows);
            Ok((rows, self.pos >= self.blocks.len()))
        }
    }

    #[tokio::test]
    async fn prepared_scores_are_block_invariant() {
        let schema = build_schema();

        let query = make_scored_query(&PlainFtsQueryInfo {
            query: "rust".into(),
            column_id: TEXT_COL_ID,
            index_id: 1,
            ..Default::default()
        });

        // Prepare BM25 stats from an arbitrary non-empty stats corpus.
        let idx = index_for_test(&["rust stats", "other"] as &[&str])
            .unwrap()
            .finalize()
            .unwrap();
        let stats_reader = clara_fts::IndexReader::from_tantivy_index(idx).unwrap();
        let mut stats = clara_fts::Bm25Stats::empty(&query);
        stats_reader
            .accumulate_bm25_stats(&query, &mut stats)
            .unwrap();
        assert!(query.prepare_bm25_once(stats).unwrap());

        let block_all = new_block::<IntPk>(&schema, |row| {
            row(1, 10, false, |datum| {
                datum("rust rust");
                datum.null();
            });
            row(2, 10, false, |datum| {
                datum("rust rust rust");
                datum.null();
            });
            row(3, 10, false, |datum| {
                datum("rust");
                datum.null();
            });
            row(4, 10, false, |datum| {
                datum("python");
                datum.null();
            });
        });

        let block_1 = new_block::<IntPk>(&schema, |row| {
            row(1, 10, false, |datum| {
                datum("rust rust");
                datum.null();
            });
            row(2, 10, false, |datum| {
                datum("rust rust rust");
                datum.null();
            });
        });
        let block_2 = new_block::<IntPk>(&schema, |row| {
            row(3, 10, false, |datum| {
                datum("rust");
                datum.null();
            });
            row(4, 10, false, |datum| {
                datum("python");
                datum.null();
            });
        });

        let mut reader_all = FtsBruteForceCondReader::new(
            MockColumnarFilterReader::new(schema.clone(), block_all),
            &query,
        )
        .unwrap();
        let mut reader_split = FtsBruteForceCondReader::new(
            MultiBlockMockReader::new(schema.clone(), vec![block_1, block_2]),
            &query,
        )
        .unwrap();

        let mut out_all = reader_all.read_all().await;
        let mut out_split = reader_split.read_all().await;
        out_all.sort();
        out_split.sort();

        assert_eq!(out_all.length(), out_split.length());
        assert_eq!(out_all.length(), 3, "python should be filtered out");

        let score_all = &out_all.columns[SCORE_COLUMN_IDX];
        let score_split = &out_split.columns[SCORE_COLUMN_IDX];
        for row in 0..out_all.length() {
            let handle_all = out_all.handles.get_int_handle_value(row);
            let handle_split = out_split.handles.get_int_handle_value(row);
            assert_eq!(handle_all, handle_split);

            let s1 = score_all.get_not_null_value(row).get_f64_le();
            let s2 = score_split.get_not_null_value(row).get_f64_le();
            assert!(
                (s1 - s2).abs() < 1e-6,
                "handle={} score mismatch: {} vs {}",
                handle_all,
                s1,
                s2
            );
            assert!(s1.is_finite() && s1 > 0.0);
        }
    }
}
