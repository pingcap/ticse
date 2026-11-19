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

use std::{sync::Arc, time::Instant};

use async_trait::async_trait;
use clara_fts::BruteScoredSearcher;
use tantivy::query::DocumentEvaluation;

use super::VIRTUAL_SCORE_COLUMN_ID;
use crate::table::{
    Error, Result,
    columnar::{Block, ColumnBuffer, ColumnarFilterReader},
    schema_file::{Schema, SchemaBuf},
};

pub struct FtsBruteForceReader<R> {
    output_schema: Schema,
    // The inner reader always reads every FTS source column.
    inner_reader: R,
    document_builder: super::BruteDocumentBuilder,
    // FTS source columns referenced by the match expression but absent from the
    // TableScan projection. They are appended to each read block so
    // `document_builder` can assemble the full document, then stripped before
    // returning rows to the caller.
    extra_source_columns: Vec<tipb::ColumnInfo>,
    // `brute_searcher` is used to calculate the score for each row.
    brute_searcher: BruteScoredSearcher,
    query: clara_fts::Query,
    /// A reusable buffer that records whether each row matches. Match state
    /// cannot be inferred from the score because Match(0.0) is valid.
    matched_buffer: Vec<bool>,
    runtime_stats: crate::table::fts::FtsRuntimeStats,
}

impl FtsBruteForceReader<()> {
    /// Generates a "inner" schema for reading physical data for FTS.
    ///
    /// - In FtsQueryTypeWithScore, last column is score_col, no need to read
    ///   physically, thus it will be removed from inner schema.
    /// - In both FtsQueryTypeWithScore and FtsQueryTypeWithNoScore, source
    ///   columns referenced by the FTS expression may be absent from the
    ///   TableScan schema. Brute-force evaluation still needs their values, so
    ///   all missing source columns are appended to the inner schema.
    ///
    /// IMPORTANT: schema and query must be first validated before calling this
    /// function.
    ///
    /// `schema` is the TableScan projection and may omit source columns
    /// referenced by a multi-field match expression. Those field references
    /// only carry column IDs, while `FtsQueryInfo.columns` is the legacy
    /// single-column entry. `source_schema` provides the complete table schema
    /// needed to recover their `ColumnInfo`s for physical reads.
    pub fn build_inner_schema(
        schema: &Schema,
        source_schema: &Schema,
        query: &clara_fts::Query,
    ) -> Result<Schema> {
        let mut new_inner = (*schema.inner).clone();
        if query.info().get_query_type() == tipb::FtsQueryType::FtsQueryTypeWithScore {
            // In FtsQueryTypeWithScore, the last column is score_col, need to remove
            let Some(last_column) = new_inner.columns.last() else {
                return Err(Error::Other(
                    "FtsQueryTypeWithScore schema must have at least 1 column".to_string(),
                ));
            };
            if last_column.get_column_id() != VIRTUAL_SCORE_COLUMN_ID {
                return Err(Error::Other(
                    "FtsQueryTypeWithScore schema must have score column".to_string(),
                ));
            }
            new_inner.columns.pop();
        }
        for column_id in super::document_column_ids(query) {
            if new_inner
                .columns
                .iter()
                .any(|column| column.get_column_id() == column_id)
            {
                continue;
            }
            let source_column = source_schema.find_column_by_id(column_id).ok_or_else(|| {
                Error::Other(format!(
                    "cannot find FTS source column {} for brute-force fallback",
                    column_id
                ))
            })?;
            new_inner.columns.push(source_column.clone());
        }

        let buf = SchemaBuf {
            inner: Arc::new(new_inner),
            partitions: schema.partitions.clone(),
            table_id: schema.table_id,
            sc_spec: schema.sc_spec.clone(),
            is_sub_partition: schema.is_sub_partition,
        };
        Ok(Schema::new(buf))
    }
}

impl<R: ColumnarFilterReader> FtsBruteForceReader<R> {
    /// IMPORTANT: schema and query must be first validated before calling this
    /// function.
    pub fn new(inner_reader: R, schema: &Schema, query: &clara_fts::Query) -> Result<Self> {
        let inner_schema = inner_reader.get_schema();
        if inner_schema.columns.is_empty() {
            return Err(Error::Other(
                "FtsBruteForceReader inner schema must have at least 1 column".to_string(),
            ));
        }
        let output_data_columns = schema.columns.len()
            - usize::from(
                query.info().get_query_type() == tipb::FtsQueryType::FtsQueryTypeWithScore,
            );
        if inner_schema.columns.len() < output_data_columns {
            return Err(Error::Other(
                "FtsBruteForceReader inner schema has fewer columns than output schema".to_string(),
            ));
        }
        let extra_source_columns = inner_schema.columns[output_data_columns..].to_vec();
        let document_builder = super::BruteDocumentBuilder::new(inner_schema, query)
            .map_err(|error| Error::Other(error.to_string()))?;
        let brute_searcher =
            BruteScoredSearcher::new(query).map_err(|e| Error::Other(e.to_string()))?;
        Ok(Self {
            output_schema: schema.clone(),
            inner_reader,
            document_builder,
            extra_source_columns,
            brute_searcher,
            query: query.clone(),
            matched_buffer: Vec::new(),
            runtime_stats: crate::table::fts::FtsRuntimeStats::default(),
        })
    }

    fn append_extra_source_columns(&self, block: &mut Block) {
        for column in &self.extra_source_columns {
            block.columns.push(ColumnBuffer::new_from_col_info(column));
        }
    }

    fn remove_extra_source_columns(&self, block: &mut Block) {
        debug_assert!(
            block.columns.len() >= self.extra_source_columns.len(),
            "extra FTS source columns must be appended before removal",
        );
        block
            .columns
            .truncate(block.columns.len() - self.extra_source_columns.len());
    }

    /// `read_with_score` handles the case where fts_type is
    /// `FtsQueryTypeWithScore`.
    async fn read_with_score(
        &mut self,
        block: &mut Block,
        limit: usize,
    ) -> crate::table::Result<(usize /* read_row */, bool /* drained */)> {
        let prepare_start = Instant::now();
        let score_col = block.columns.pop().unwrap();
        self.append_extra_source_columns(block);
        self.runtime_stats.fallback_eval_time_sum_ns +=
            crate::table::fts::elapsed_ns(prepare_start);
        let (rows, drained) = self.inner_reader.try_read_block(block, limit).await?;

        let processing_start = Instant::now();
        let result = self.process_with_score(block, rows, score_col);
        self.runtime_stats.fallback_eval_time_sum_ns +=
            crate::table::fts::elapsed_ns(processing_start);
        Ok((result?, drained))
    }

    fn process_with_score(
        &mut self,
        block: &mut Block,
        rows: usize,
        mut score_col: ColumnBuffer,
    ) -> Result<usize> {
        self.matched_buffer.clear();
        self.matched_buffer.resize(rows, false);
        for row in 0..rows {
            self.runtime_stats.fallback_eval_count += 1;
            let document = self
                .document_builder
                .build(block, row)
                .map_err(|error| Error::Other(error.to_string()))?;
            let score = match self
                .brute_searcher
                .evaluate_document(&document)
                .map_err(|error| Error::Other(error.to_string()))?
            {
                DocumentEvaluation::Match(score) => {
                    self.runtime_stats.fallback_match_count += 1;
                    self.matched_buffer[row] = true;
                    score as f64
                }
                DocumentEvaluation::NoMatch => 0.0,
            };
            score_col.push_value(&score.to_le_bytes());
        }

        self.remove_extra_source_columns(block);
        block.columns.push(score_col);

        // Match state is independent of the score value. In particular,
        // filter-mode ConstScoreQuery returns Match(0.0).
        let matched = &self.matched_buffer;
        block.retain_rows(|row_idx| matched[row_idx]);

        let output_rows = block.length();
        self.runtime_stats.fts_candidate_count += output_rows as u64;
        Ok(output_rows)
    }

    /// `read_no_score` handles the case where fts_type is
    /// `FtsQueryTypeNoScore`.
    /// We need to match the read fts_col column and
    /// return only the matching rows.
    async fn read_no_score(
        &mut self,
        block: &mut Block,
        limit: usize,
    ) -> crate::table::Result<(usize /* read_row */, bool /* drained */)> {
        let prepare_start = Instant::now();
        self.append_extra_source_columns(block);
        self.runtime_stats.fallback_eval_time_sum_ns +=
            crate::table::fts::elapsed_ns(prepare_start);
        let (rows, drained) = self.inner_reader.try_read_block(block, limit).await?;

        let processing_start = Instant::now();
        let result = self.process_no_score(block, rows);
        self.runtime_stats.fallback_eval_time_sum_ns +=
            crate::table::fts::elapsed_ns(processing_start);
        Ok((result?, drained))
    }

    fn process_no_score(&mut self, block: &mut Block, rows: usize) -> Result<usize> {
        self.matched_buffer.clear();
        self.matched_buffer.resize(rows, false);
        for row in 0..rows {
            self.runtime_stats.fallback_eval_count += 1;
            let document = self
                .document_builder
                .build(block, row)
                .map_err(|error| Error::Other(error.to_string()))?;
            if let DocumentEvaluation::Match(_) =
                self.brute_searcher
                    .evaluate_document(&document)
                    .map_err(|error| Error::Other(error.to_string()))?
            {
                self.runtime_stats.fallback_match_count += 1;
                self.matched_buffer[row] = true;
            }
        }

        self.remove_extra_source_columns(block);

        // Keep only rows that have matching scores
        let matched = &self.matched_buffer;
        block.retain_rows(|row_idx| matched[row_idx]);

        let output_rows = block.length();
        self.runtime_stats.fts_candidate_count += output_rows as u64;
        Ok(output_rows)
    }
}

#[async_trait]
impl<R: ColumnarFilterReader> ColumnarFilterReader for FtsBruteForceReader<R> {
    #[inline]
    async fn set_handle_range(
        &mut self,
        start_handle: &[u8],
        end_handle: &[u8],
    ) -> crate::table::Result<()> {
        self.inner_reader
            .set_handle_range(start_handle, end_handle)
            .await
    }

    #[inline]
    async fn set_int_handle_range(
        &mut self,
        start_handle: i64,
        end_handle: Option<i64>,
    ) -> crate::table::Result<()> {
        self.inner_reader
            .set_int_handle_range(start_handle, end_handle)
            .await
    }

    // get schema of inner_reader
    #[inline]
    fn get_schema(&self) -> &Schema {
        &self.output_schema
    }

    #[inline]
    fn reset(&mut self) {
        self.matched_buffer.clear();
        self.inner_reader.reset();
    }

    #[inline]
    async fn prefetch_ia_remote_segments(
        &mut self,
        tag: &str,
        ia_mgr: &crate::ia::manager::IaManager,
        keyspace_id: u32,
        timeout: std::time::Duration,
    ) -> crate::table::columnar::ColumnarPrefetchResult {
        self.inner_reader
            .prefetch_ia_remote_segments(tag, ia_mgr, keyspace_id, timeout)
            .await
    }

    #[inline]
    fn get_remote_segment_stats(&self) -> crate::table::Result<(usize, usize)> {
        self.inner_reader.get_remote_segment_stats()
    }

    #[inline]
    async fn try_read_block(
        &mut self,
        block: &mut Block,
        limit: usize,
    ) -> crate::table::Result<(usize /* read_row */, bool /* drained */)> {
        let processing_start = Instant::now();
        block.reset();
        self.runtime_stats.fallback_eval_time_sum_ns +=
            crate::table::fts::elapsed_ns(processing_start);
        if self.query.info().get_query_type() == tipb::FtsQueryType::FtsQueryTypeWithScore {
            self.read_with_score(block, limit).await
        } else {
            self.read_no_score(block, limit).await
        }
    }

    #[inline]
    fn runtime_stats(&self) -> crate::table::columnar::ColumnarRuntimeStats {
        self.inner_reader.runtime_stats()
    }

    fn fts_runtime_stats(&self) -> crate::table::fts::FtsRuntimeStats {
        let mut stats = self.runtime_stats;
        stats.merge(&self.inner_reader.fts_runtime_stats());
        stats
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use bytes::Buf;
    use clara_fts::{
        FTS_MATCH_EXPR_METADATA_VERSION, IndexLayout, PhysicalFieldType, Query, SingleFieldLayout,
        test_util::{PlainFtsQueryInfo, make_scored_query, make_unscored_query},
    };
    use kvenginepb::fts::{FullTextAnalyzerType, FullTextIndexFieldDef};
    use tantivy::schema::Field;
    use tidb_query_datatype::FieldTypeTp;

    use super::*;
    use crate::table::{
        columnar::{
            ColumnarFile, ColumnarMergeReader, ColumnarMvccReader, ColumnarReader,
            ColumnarTableReader,
        },
        fts::{
            FtsMergeMvccReader, FtsUnindexedReader,
            iter::{CommonPk, IntPk},
            test_util::{
                SchemaBuilder, make_standard_filter_match_expr_query, new_block, new_columnar,
            },
        },
        schema_file::Schema,
    };

    static NEXT_FILE_ID: AtomicU64 = AtomicU64::new(10_000);

    fn build_inner_schema(schema: &Schema, query: &clara_fts::Query) -> Schema {
        FtsBruteForceReader::build_inner_schema(schema, schema, query).unwrap()
    }

    #[test]
    fn build_inner_schema_rejects_source_column_missing_from_table_schema() {
        let table_id = 99;
        let source_column_id = 7;
        let schema = SchemaBuilder::<IntPk>::new(table_id)
            .column(1, FieldTypeTp::LongLong)
            .schema();
        let query = make_unscored_query(&PlainFtsQueryInfo {
            query: "rust".to_string(),
            column_id: source_column_id,
            index_id: 1,
            ..Default::default()
        });

        let error = match FtsBruteForceReader::build_inner_schema(&schema, &schema, &query) {
            Ok(_) => panic!("missing source column unexpectedly used query metadata"),
            Err(error) => error,
        };
        assert!(error.to_string().contains(&format!(
            "cannot find FTS source column {} for brute-force fallback",
            source_column_id
        )));
    }

    fn index_field(column_id: i64, analyzer_type: FullTextAnalyzerType) -> FullTextIndexFieldDef {
        let mut field = FullTextIndexFieldDef::new();
        field.set_col_id(column_id);
        let option = field.mut_index_field_option();
        option.set_analyzer_type(analyzer_type);
        option.set_enable_bm25(true);
        field
    }

    fn match_word(column_id: i64, index_field: &str, query_text: &str) -> tipb::Expr {
        let mut expr = tipb::Expr::new();
        expr.set_tp(tipb::ExprType::ScalarFunc);
        expr.set_sig(tipb::ScalarFuncSig::FtsMatchWord);
        expr.set_val(
            serde_json::to_vec(&serde_json::json!({
                "version": FTS_MATCH_EXPR_METADATA_VERSION,
                "score_mode": "inherit",
                "query": query_text,
                "fields": [{
                    "col_id": column_id,
                    "index_field": index_field,
                }],
            }))
            .unwrap(),
        );
        expr
    }

    fn match_exact_i64(column_id: i64, value: i64) -> tipb::Expr {
        let mut expr = tipb::Expr::new();
        expr.set_tp(tipb::ExprType::ScalarFunc);
        expr.set_sig(tipb::ScalarFuncSig::FtsMatchWord);
        expr.set_val(
            serde_json::to_vec(&serde_json::json!({
                "version": FTS_MATCH_EXPR_METADATA_VERSION,
                "score_mode": "filter",
                "query": value,
                "fields": [{
                    "col_id": column_id,
                    "index_field": "EXACT_VALUE_V1",
                }],
            }))
            .unwrap(),
        );
        expr
    }

    fn mvcc_reader_from_file(
        file: ColumnarFile,
        schema: &Schema,
        read_ts: u64,
    ) -> FtsMergeMvccReader<ColumnarMvccReader> {
        let table_reader = ColumnarTableReader::new(&file, schema.clone(), None, None).unwrap();
        let readers: Vec<Box<dyn ColumnarReader>> =
            vec![Box::new(FtsUnindexedReader::new(Box::new(table_reader)))];
        let merge_reader = ColumnarMergeReader::new(schema.clone(), readers);
        FtsMergeMvccReader::new(ColumnarMvccReader::new(
            Box::new(merge_reader),
            schema,
            read_ts,
        ))
    }

    #[tokio::test]
    async fn read_with_score_returns_scored_rows() {
        let table_id = 100;
        let table_schema = SchemaBuilder::<IntPk>::new(table_id)
            .column(1, FieldTypeTp::LongLong)
            .column(7, FieldTypeTp::String)
            .schema();
        let query_schema = SchemaBuilder::<IntPk>::new(table_id)
            .column(1, FieldTypeTp::LongLong)
            .column(7, FieldTypeTp::String)
            .fts_score_column(false)
            .schema();
        let query = make_scored_query(&PlainFtsQueryInfo {
            query: "rust".to_string(),
            column_id: 7,
            index_id: 1,
            ..Default::default()
        });
        let inner_schema = build_inner_schema(&query_schema, &query);
        let file_id = NEXT_FILE_ID.fetch_add(1, Ordering::Relaxed);
        let columnar_file = new_columnar(file_id, 50)
            .table::<IntPk>(&table_schema, |row| {
                row(1, 10, false, |datum| {
                    datum(10);
                    datum("rust search");
                });
                row(2, 10, false, |datum| {
                    datum(20);
                    datum("plain text");
                });
                row(3, 10, false, |datum| {
                    datum(30);
                    datum("rust core");
                });
                row(4, 10, false, |datum| {
                    datum(40);
                    datum.null();
                });
                row(5, 10, false, |datum| {
                    datum(50);
                    datum("rust compute");
                });
            })
            .finish_as_file();
        let mvcc_reader = mvcc_reader_from_file(columnar_file, &inner_schema, 50);
        let mut reader = FtsBruteForceReader::new(mvcc_reader, &query_schema, &query).unwrap();
        reader.set_unbounded_handle_range().await.unwrap();

        let block = reader.read_all().await;
        assert_eq!(block.length(), 3);
        let expected = new_block::<IntPk>(&query_schema, |row| {
            row(1, 10, false, |datum| {
                datum(10);
                datum("rust search");
                datum(0.0);
            });
            row(3, 10, false, |datum| {
                datum(30);
                datum("rust core");
                datum(0.0);
            });
            row(5, 10, false, |datum| {
                datum(50);
                datum("rust compute");
                datum(0.0);
            });
        });
        assert!(block.cols_eq(&expected, true, &[1, 7]));

        let score_col = block.columns.last().unwrap();
        assert_eq!(score_col.col_id() as i64, VIRTUAL_SCORE_COLUMN_ID);
        for idx in 0..score_col.length() {
            assert!(score_col.get_value(idx).unwrap().get_f64_le() > 0.0);
        }
        let stats = reader.fts_runtime_stats();
        assert_eq!(stats.fallback_eval_count, 5);
        assert_eq!(stats.fallback_match_count, 3);
        assert_eq!(stats.fts_candidate_count, 3);
        assert_eq!(stats.unindexed_read_count, 5);
        assert_eq!(stats.merge_mvcc_output_count, 5);
        assert!(stats.fallback_eval_time_sum_ns > 0);
    }

    #[tokio::test]
    async fn read_with_score_keeps_zero_score_matches() {
        let table_id = 150;
        let table_schema = SchemaBuilder::<IntPk>::new(table_id)
            .column(1, FieldTypeTp::LongLong)
            .column(7, FieldTypeTp::String)
            .schema();
        let query_schema = SchemaBuilder::<IntPk>::new(table_id)
            .column(1, FieldTypeTp::LongLong)
            .column(7, FieldTypeTp::String)
            .fts_score_column(false)
            .schema();
        let query = make_standard_filter_match_expr_query("rust", 7, 1).unwrap();
        let inner_schema =
            FtsBruteForceReader::build_inner_schema(&query_schema, &table_schema, &query).unwrap();
        let file_id = NEXT_FILE_ID.fetch_add(1, Ordering::Relaxed);
        let columnar_file = new_columnar(file_id, 50)
            .table::<IntPk>(&table_schema, |row| {
                row(1, 10, false, |datum| {
                    datum(10);
                    datum("rust search");
                });
                row(2, 10, false, |datum| {
                    datum(20);
                    datum("plain text");
                });
            })
            .finish_as_file();
        let mvcc_reader = mvcc_reader_from_file(columnar_file, &inner_schema, 50);
        let mut reader = FtsBruteForceReader::new(mvcc_reader, &query_schema, &query).unwrap();
        reader.set_unbounded_handle_range().await.unwrap();

        let block = reader.read_all().await;
        assert_eq!(block.length(), 1);
        assert_eq!(block.handles.get_int_handle_value(0), 1);
        assert_eq!(
            block
                .columns
                .last()
                .unwrap()
                .get_value(0)
                .unwrap()
                .get_f64_le(),
            0.0
        );
    }

    #[tokio::test]
    async fn read_no_score_filters_rows_without_score_column() {
        let table_id = 200;
        let table_schema = SchemaBuilder::<IntPk>::new(table_id)
            .column(1, FieldTypeTp::LongLong)
            .column(7, FieldTypeTp::String)
            .schema();
        let query_schema = SchemaBuilder::<IntPk>::new(table_id)
            .column(1, FieldTypeTp::LongLong)
            .column(7, FieldTypeTp::String)
            .schema();
        let query = make_unscored_query(&PlainFtsQueryInfo {
            query: "rust".to_string(),
            column_id: 7,
            index_id: 1,
            ..Default::default()
        });
        let inner_schema = build_inner_schema(&query_schema, &query);
        let file_id = NEXT_FILE_ID.fetch_add(1, Ordering::Relaxed);
        let columnar_file = new_columnar(file_id, 50)
            .table::<IntPk>(&table_schema, |row| {
                row(1, 10, false, |datum| {
                    datum(10);
                    datum("rust search");
                });
                row(2, 10, false, |datum| {
                    datum(20);
                    datum("plain text");
                });
                row(3, 10, false, |datum| {
                    datum(30);
                    datum("rust core");
                });
                row(4, 10, false, |datum| {
                    datum(40);
                    datum.null();
                });
                row(5, 10, false, |datum| {
                    datum(50);
                    datum("rust compute");
                });
            })
            .finish_as_file();
        let mvcc_reader = mvcc_reader_from_file(columnar_file, &inner_schema, 50);
        let mut reader = FtsBruteForceReader::new(mvcc_reader, &query_schema, &query).unwrap();
        reader.set_unbounded_handle_range().await.unwrap();

        let block = reader.read_all().await;
        assert_eq!(block.length(), 3);
        let expected = new_block::<IntPk>(&query_schema, |row| {
            row(1, 10, false, |datum| {
                datum(10);
                datum("rust search");
            });
            row(3, 10, false, |datum| {
                datum(30);
                datum("rust core");
            });
            row(5, 10, false, |datum| {
                datum(50);
                datum("rust compute");
            });
        });
        assert!(block.eq(&expected));
    }

    #[tokio::test]
    async fn multi_column_match_expr_reads_source_columns_missing_from_projection() {
        let table_id = 225;
        let index_id = 9;
        let first_source_column_id = 7;
        let second_source_column_id = 8;
        let table_schema = SchemaBuilder::<IntPk>::new(table_id)
            .column(1, FieldTypeTp::LongLong)
            .column(first_source_column_id, FieldTypeTp::String)
            .column(second_source_column_id, FieldTypeTp::String)
            .schema();
        let query_schema = SchemaBuilder::<IntPk>::new(table_id)
            .column(1, FieldTypeTp::LongLong)
            .schema();
        let index_fields = vec![
            index_field(
                first_source_column_id,
                FullTextAnalyzerType::FtsAnalyzerStandardV1,
            ),
            index_field(
                second_source_column_id,
                FullTextAnalyzerType::FtsAnalyzerStandardV1,
            ),
        ];
        let mut info = PlainFtsQueryInfo {
            column_id: first_source_column_id,
            index_id,
            ..Default::default()
        }
        .as_query_info();
        info.set_query_type(tipb::FtsQueryType::FtsQueryTypeNoScore);
        info.mut_match_expr()
            .push(match_word(first_source_column_id, "STANDARD_V1", "rust"));
        info.mut_match_expr()
            .push(match_word(second_source_column_id, "STANDARD_V1", "search"));
        let query = Query::new_with_index_layout(
            info,
            &index_fields,
            &IndexLayout::from_field_names(["0", "1"]),
        )
        .unwrap();

        let inner_schema =
            FtsBruteForceReader::build_inner_schema(&query_schema, &table_schema, &query).unwrap();
        assert_eq!(
            inner_schema
                .columns
                .iter()
                .map(|column| column.get_column_id())
                .collect::<Vec<_>>(),
            vec![1, first_source_column_id, second_source_column_id]
        );

        let file_id = NEXT_FILE_ID.fetch_add(1, Ordering::Relaxed);
        let columnar_file = new_columnar(file_id, 50)
            .table::<IntPk>(&table_schema, |row| {
                row(1, 10, false, |datum| {
                    datum(10);
                    datum("rust language");
                    datum("search engine");
                });
                row(2, 10, false, |datum| {
                    datum(20);
                    datum("rust language");
                    datum("database");
                });
                row(3, 10, false, |datum| {
                    datum(30);
                    datum("go language");
                    datum("search engine");
                });
            })
            .finish_as_file();
        let mvcc_reader = mvcc_reader_from_file(columnar_file, &inner_schema, 50);
        let mut reader = FtsBruteForceReader::new(mvcc_reader, &query_schema, &query).unwrap();
        reader.set_unbounded_handle_range().await.unwrap();

        let block = reader.read_all().await;
        let expected = new_block::<IntPk>(&query_schema, |row| {
            row(1, 10, false, |datum| {
                datum(10);
            });
        });
        assert!(block.eq(&expected));
    }

    #[tokio::test]
    async fn native_exact_match_expr_reads_numeric_source_column() {
        let table_id = 227;
        let index_id = 11;
        let source_column_id = 7;
        let table_schema = SchemaBuilder::<IntPk>::new(table_id)
            .column(1, FieldTypeTp::LongLong)
            .column(source_column_id, FieldTypeTp::LongLong)
            .schema();
        let query_schema = SchemaBuilder::<IntPk>::new(table_id)
            .column(1, FieldTypeTp::LongLong)
            .schema();
        let index_fields = vec![index_field(
            source_column_id,
            FullTextAnalyzerType::FtsAnalyzerExactValueV1,
        )];
        let layout = IndexLayout::new(vec![SingleFieldLayout::new_with_field_type_and_bm25(
            Field::from_field_id(0),
            "0",
            PhysicalFieldType::I64,
            true,
        )]);
        let mut info = PlainFtsQueryInfo {
            column_id: source_column_id,
            index_id,
            ..Default::default()
        }
        .as_query_info();
        info.set_query_type(tipb::FtsQueryType::FtsQueryTypeNoScore);
        info.mut_match_expr()
            .push(match_exact_i64(source_column_id, 7));
        let query = Query::new_with_index_layout(info, &index_fields, &layout).unwrap();

        let inner_schema =
            FtsBruteForceReader::build_inner_schema(&query_schema, &table_schema, &query).unwrap();
        let file_id = NEXT_FILE_ID.fetch_add(1, Ordering::Relaxed);
        let columnar_file = new_columnar(file_id, 50)
            .table::<IntPk>(&table_schema, |row| {
                row(1, 10, false, |datum| {
                    datum(10);
                    datum(7);
                });
                row(2, 10, false, |datum| {
                    datum(20);
                    datum(-9);
                });
                row(3, 10, false, |datum| {
                    datum(30);
                    datum(7);
                });
            })
            .finish_as_file();
        let mvcc_reader = mvcc_reader_from_file(columnar_file, &inner_schema, 50);
        let mut reader = FtsBruteForceReader::new(mvcc_reader, &query_schema, &query).unwrap();
        reader.set_unbounded_handle_range().await.unwrap();

        let block = reader.read_all().await;
        let expected = new_block::<IntPk>(&query_schema, |row| {
            row(1, 10, false, |datum| {
                datum(10);
            });
            row(3, 10, false, |datum| {
                datum(30);
            });
        });
        assert!(block.eq(&expected));
    }

    #[tokio::test]
    async fn match_expr_populates_multiple_analyzer_fields_from_one_source_column() {
        let table_id = 226;
        let index_id = 10;
        let source_column_id = 7;
        let table_schema = SchemaBuilder::<IntPk>::new(table_id)
            .column(1, FieldTypeTp::LongLong)
            .column(source_column_id, FieldTypeTp::String)
            .schema();
        let query_schema = SchemaBuilder::<IntPk>::new(table_id)
            .column(1, FieldTypeTp::LongLong)
            .schema();
        let index_fields = vec![
            index_field(
                source_column_id,
                FullTextAnalyzerType::FtsAnalyzerExactValueV1,
            ),
            index_field(
                source_column_id,
                FullTextAnalyzerType::FtsAnalyzerStandardV1,
            ),
        ];
        let mut info = PlainFtsQueryInfo {
            column_id: source_column_id,
            index_id,
            ..Default::default()
        }
        .as_query_info();
        info.set_query_type(tipb::FtsQueryType::FtsQueryTypeNoScore);
        info.mut_match_expr().push(match_word(
            source_column_id,
            "EXACT_VALUE_V1",
            "rust search",
        ));
        info.mut_match_expr()
            .push(match_word(source_column_id, "STANDARD_V1", "rust"));
        let query = Query::new_with_index_layout(
            info,
            &index_fields,
            &IndexLayout::from_field_names(["0", "1"]),
        )
        .unwrap();
        assert_eq!(query.document_fields().len(), 2);

        let inner_schema =
            FtsBruteForceReader::build_inner_schema(&query_schema, &table_schema, &query).unwrap();
        assert_eq!(
            inner_schema
                .columns
                .iter()
                .map(|column| column.get_column_id())
                .collect::<Vec<_>>(),
            vec![1, source_column_id]
        );

        let file_id = NEXT_FILE_ID.fetch_add(1, Ordering::Relaxed);
        let columnar_file = new_columnar(file_id, 50)
            .table::<IntPk>(&table_schema, |row| {
                row(1, 10, false, |datum| {
                    datum(10);
                    datum("rust search");
                });
                row(2, 10, false, |datum| {
                    datum(20);
                    datum("rust engine");
                });
            })
            .finish_as_file();
        let mvcc_reader = mvcc_reader_from_file(columnar_file, &inner_schema, 50);
        let mut reader = FtsBruteForceReader::new(mvcc_reader, &query_schema, &query).unwrap();
        reader.set_unbounded_handle_range().await.unwrap();

        let block = reader.read_all().await;
        let expected = new_block::<IntPk>(&query_schema, |row| {
            row(1, 10, false, |datum| {
                datum(10);
            });
        });
        assert!(block.eq(&expected));
    }

    #[tokio::test]
    async fn read_no_score_filters_when_query_schema_lacks_all_columns() {
        let table_id = 250;
        let table_schema = SchemaBuilder::<IntPk>::new(table_id)
            .column(1, FieldTypeTp::LongLong)
            .column(7, FieldTypeTp::String)
            .schema();
        let query_schema = SchemaBuilder::<IntPk>::new(table_id).schema();
        let query = make_unscored_query(&PlainFtsQueryInfo {
            query: "rust".to_string(),
            column_id: 7,
            index_id: 1,
            ..Default::default()
        });
        let inner_schema =
            FtsBruteForceReader::build_inner_schema(&query_schema, &table_schema, &query).unwrap();
        let file_id = NEXT_FILE_ID.fetch_add(1, Ordering::Relaxed);
        let columnar_file = new_columnar(file_id, 50)
            .table::<IntPk>(&table_schema, |row| {
                row(1, 10, false, |datum| {
                    datum(10);
                    datum("rust search");
                });
                row(2, 10, false, |datum| {
                    datum(20);
                    datum("plain text");
                });
                row(3, 10, false, |datum| {
                    datum(30);
                    datum("rust core");
                });
            })
            .finish_as_file();
        let mvcc_reader = mvcc_reader_from_file(columnar_file, &inner_schema, 50);
        let mut reader = FtsBruteForceReader::new(mvcc_reader, &query_schema, &query).unwrap();
        reader.set_unbounded_handle_range().await.unwrap();

        let block = reader.read_all().await;
        assert_eq!(block.length(), 2);
        let expected = new_block::<IntPk>(&query_schema, |row| {
            row(1, 10, false, |_| {});
            row(3, 10, false, |_| {});
        });
        assert!(block.eq(&expected));
    }

    #[tokio::test]
    async fn read_no_score_filters_when_query_schema_lacks_text_column() {
        let table_id = 250;
        let table_schema = SchemaBuilder::<IntPk>::new(table_id)
            .column(1, FieldTypeTp::LongLong)
            .column(7, FieldTypeTp::String)
            .schema();
        let query_schema = SchemaBuilder::<IntPk>::new(table_id)
            .column(1, FieldTypeTp::LongLong)
            .schema();
        let query = make_unscored_query(&PlainFtsQueryInfo {
            query: "rust".to_string(),
            column_id: 7,
            index_id: 1,
            ..Default::default()
        });
        let inner_schema =
            FtsBruteForceReader::build_inner_schema(&query_schema, &table_schema, &query).unwrap();
        let file_id = NEXT_FILE_ID.fetch_add(1, Ordering::Relaxed);
        let columnar_file = new_columnar(file_id, 50)
            .table::<IntPk>(&table_schema, |row| {
                row(1, 10, false, |datum| {
                    datum(10);
                    datum("rust search");
                });
                row(2, 10, false, |datum| {
                    datum(20);
                    datum("plain text");
                });
                row(3, 10, false, |datum| {
                    datum(30);
                    datum("rust core");
                });
            })
            .finish_as_file();
        let mvcc_reader = mvcc_reader_from_file(columnar_file, &inner_schema, 50);
        let mut reader = FtsBruteForceReader::new(mvcc_reader, &query_schema, &query).unwrap();
        reader.set_unbounded_handle_range().await.unwrap();

        let block = reader.read_all().await;
        assert_eq!(block.length(), 2);
        let expected = new_block::<IntPk>(&query_schema, |row| {
            row(1, 10, false, |datum| {
                datum(10);
            });
            row(3, 10, false, |datum| {
                datum(30);
            });
        });
        assert!(block.eq(&expected));
    }

    #[tokio::test]
    async fn read_with_score_filters_when_query_schema_lacks_text_column() {
        let table_id = 275;
        let table_schema = SchemaBuilder::<IntPk>::new(table_id)
            .column(1, FieldTypeTp::LongLong)
            .column(7, FieldTypeTp::String)
            .schema();
        let query_schema = SchemaBuilder::<IntPk>::new(table_id)
            .column(1, FieldTypeTp::LongLong)
            .fts_score_column(false)
            .schema();
        let query = make_scored_query(&PlainFtsQueryInfo {
            query: "rust".to_string(),
            column_id: 7,
            index_id: 1,
            ..Default::default()
        });
        let inner_schema =
            FtsBruteForceReader::build_inner_schema(&query_schema, &table_schema, &query).unwrap();
        let file_id = NEXT_FILE_ID.fetch_add(1, Ordering::Relaxed);
        let columnar_file = new_columnar(file_id, 50)
            .table::<IntPk>(&table_schema, |row| {
                row(1, 10, false, |datum| {
                    datum(10);
                    datum("rust search");
                });
                row(2, 10, false, |datum| {
                    datum(20);
                    datum("plain text");
                });
                row(3, 10, false, |datum| {
                    datum(30);
                    datum("rust core");
                });
            })
            .finish_as_file();
        let mvcc_reader = mvcc_reader_from_file(columnar_file, &inner_schema, 50);
        let mut reader = FtsBruteForceReader::new(mvcc_reader, &query_schema, &query).unwrap();
        reader.set_unbounded_handle_range().await.unwrap();

        let block = reader.read_all().await;
        assert_eq!(block.length(), 2);
        let expected = new_block::<IntPk>(&query_schema, |row| {
            row(1, 10, false, |datum| {
                datum(10);
                datum(0.0);
            });
            row(3, 10, false, |datum| {
                datum(30);
                datum(0.0);
            });
        });
        assert!(block.cols_eq(&expected, true, &[1]));

        assert_eq!(block.columns.len(), 2);
        assert_eq!(block.columns[1].col_id() as i64, VIRTUAL_SCORE_COLUMN_ID);
    }

    #[tokio::test]
    async fn scored_query_all_filtered_returns_empty_block() {
        let table_id = 300;
        let table_schema = SchemaBuilder::<IntPk>::new(table_id)
            .column(1, FieldTypeTp::LongLong)
            .column(7, FieldTypeTp::String)
            .schema();
        let query_schema = SchemaBuilder::<IntPk>::new(table_id)
            .column(1, FieldTypeTp::LongLong)
            .column(7, FieldTypeTp::String)
            .fts_score_column(false)
            .schema();
        let query = make_scored_query(&PlainFtsQueryInfo {
            query: "nomatch".to_string(),
            column_id: 7,
            index_id: 1,
            ..Default::default()
        });
        let inner_schema = build_inner_schema(&query_schema, &query);
        let file_id = NEXT_FILE_ID.fetch_add(1, Ordering::Relaxed);
        let columnar_file = new_columnar(file_id, 50)
            .table::<IntPk>(&table_schema, |row| {
                row(1, 10, false, |datum| {
                    datum(10);
                    datum("rust search");
                });
                row(2, 10, false, |datum| {
                    datum(20);
                    datum("plain text");
                });
                row(3, 10, false, |datum| {
                    datum(30);
                    datum("rust core");
                });
                row(4, 10, false, |datum| {
                    datum(40);
                    datum.null();
                });
                row(5, 10, false, |datum| {
                    datum(50);
                    datum("rust compute");
                });
            })
            .finish_as_file();
        let mvcc_reader = mvcc_reader_from_file(columnar_file, &inner_schema, 50);
        let mut reader = FtsBruteForceReader::new(mvcc_reader, &query_schema, &query).unwrap();
        reader.set_unbounded_handle_range().await.unwrap();

        let block = reader.read_all().await;
        assert!(block.eq(&Block::new(&query_schema)));
    }

    #[tokio::test]
    async fn handle_range_limits_int_handles() {
        let table_id = 400;
        let table_schema = SchemaBuilder::<IntPk>::new(table_id)
            .column(1, FieldTypeTp::LongLong)
            .column(7, FieldTypeTp::String)
            .schema();
        let query_schema = SchemaBuilder::<IntPk>::new(table_id)
            .column(1, FieldTypeTp::LongLong)
            .column(7, FieldTypeTp::String)
            .schema();
        let query = make_unscored_query(&PlainFtsQueryInfo {
            query: "rust".to_string(),
            column_id: 7,
            index_id: 1,
            ..Default::default()
        });
        let inner_schema = build_inner_schema(&query_schema, &query);
        let file_id = NEXT_FILE_ID.fetch_add(1, Ordering::Relaxed);
        let columnar_file = new_columnar(file_id, 50)
            .table::<IntPk>(&table_schema, |row| {
                row(1, 10, false, |datum| {
                    datum(10);
                    datum("rust search");
                });
                row(2, 10, false, |datum| {
                    datum(20);
                    datum("plain text");
                });
                row(3, 10, false, |datum| {
                    datum(30);
                    datum("rust core");
                });
                row(4, 10, false, |datum| {
                    datum(40);
                    datum.null();
                });
                row(5, 10, false, |datum| {
                    datum(50);
                    datum("rust compute");
                });
            })
            .finish_as_file();
        let mvcc_reader = mvcc_reader_from_file(columnar_file, &inner_schema, 50);
        let mut reader = FtsBruteForceReader::new(mvcc_reader, &query_schema, &query).unwrap();
        reader.set_int_handle_range(2, Some(5)).await.unwrap();

        let block = reader.read_all().await;
        assert_eq!(block.length(), 1);
        let expected = new_block::<IntPk>(&query_schema, |row| {
            row(3, 10, false, |datum| {
                datum(30);
                datum("rust core");
            });
        });
        assert!(block.eq(&expected));
    }

    #[tokio::test]
    async fn handle_range_limits_common_handles() {
        let table_id = 500;
        let table_schema = SchemaBuilder::<CommonPk>::new(table_id)
            .column(1, FieldTypeTp::LongLong)
            .column(7, FieldTypeTp::String)
            .schema();
        let query_schema = SchemaBuilder::<CommonPk>::new(table_id)
            .column(1, FieldTypeTp::LongLong)
            .column(7, FieldTypeTp::String)
            .schema();
        let query = make_unscored_query(&PlainFtsQueryInfo {
            query: "rust".to_string(),
            column_id: 7,
            index_id: 1,
            ..Default::default()
        });
        let inner_schema = build_inner_schema(&query_schema, &query);
        let file_id = NEXT_FILE_ID.fetch_add(1, Ordering::Relaxed);
        let columnar_file = new_columnar(file_id, 50)
            .table::<CommonPk>(&table_schema, |row| {
                row(b"00000001", 10, false, |datum| {
                    datum(11);
                    datum("rust alpha");
                });
                row(b"00000002", 10, false, |datum| {
                    datum(12);
                    datum("delta");
                });
                row(b"00000003", 10, false, |datum| {
                    datum(13);
                    datum("rust mid");
                });
                row(b"00000004", 10, false, |datum| {
                    datum(14);
                    datum.null();
                });
                row(b"00000005", 10, false, |datum| {
                    datum(15);
                    datum("rust omega");
                });
            })
            .finish_as_file();
        let mvcc_reader = mvcc_reader_from_file(columnar_file, &inner_schema, 50);
        let mut reader = FtsBruteForceReader::new(mvcc_reader, &query_schema, &query).unwrap();
        reader
            .set_handle_range(b"00000002", b"00000005")
            .await
            .unwrap();

        let block = reader.read_all().await;
        assert_eq!(block.length(), 1);
        let expected = new_block::<CommonPk>(&query_schema, |row| {
            row(b"00000003", 10, false, |datum| {
                datum(13);
                datum("rust mid");
            });
        });
        assert!(block.eq(&expected));
    }
}
