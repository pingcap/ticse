// Copyright 2026 PingCAP, Inc.

use std::sync::Arc;

use anyhow::{Context, bail};
use async_trait::async_trait;
use clara_fts::Query;
use tantivy::{
    TantivyDocument,
    schema::{Field, OwnedValue},
};
use tidb_query_datatype::{FieldTypeAccessor, FieldTypeFlag, FieldTypeTp};
use tipb::ColumnInfo;

use crate::table::{
    Error, Result,
    columnar::{Block, ColumnarFilterReader},
    fts::util::{StringifyFn, build_stringify_fn, empty_stringify_fn},
    schema_file::{Schema, SchemaBuf},
};

/// Column id reserved for the virtual score column appended when
/// `FtsQueryTypeWithScore` is requested. The column is expected to be the
/// last entry in the output schema with type `Float` and `NOT NULL`.
pub const VIRTUAL_SCORE_COLUMN_ID: i64 = -2050;

/// Wraps a `tipb::FtsQueryInfo` into a `clara_fts::Query`, performing basic
/// validation on query type, index id and the first column definition so that
/// later FTS code can assume these invariants hold.
pub fn wrap_fts_pb(info: tipb::FtsQueryInfo) -> anyhow::Result<Query> {
    match info.get_query_type() {
        tipb::FtsQueryType::FtsQueryTypeWithScore | tipb::FtsQueryType::FtsQueryTypeNoScore => {
            // Pass
        }
        _ => {
            bail!(
                "unsupported fts_query.query_type {:?}",
                info.get_query_type()
            );
        }
    }
    if info.get_columns().is_empty() {
        bail!("unexpected empty fts_query_info.columns");
    }
    if info.get_columns().len() != 1 {
        bail!(
            "FTS read path only supports exactly 1 query column, got {}",
            info.get_columns().len()
        );
    }
    if !info.has_index_id() {
        bail!("missing fts_query.index_id");
    }
    let fts_col = &info.get_columns()[0];
    if !fts_col.has_column_id() {
        bail!("missing fts_query.column.column_id");
    }
    if info.get_match_expr().is_empty() && !fts_col.as_accessor().is_string_like() {
        bail!(
            "legacy fts_query.column.tp must be string, but got {}",
            fts_col.get_tp()
        );
    }
    Query::new(info)
}

/// Ensures the provided logical `Schema` matches requirements implied by the
/// FTS query:
/// - For `FtsQueryTypeNoScore`, the schema must NOT contain the virtual score
///   column.
/// - For `FtsQueryTypeWithScore`, the last column must be the virtual score
///   column with type `Float` and `NOT NULL`.
pub fn validate_schema(schema: &Schema, query: &Query) -> anyhow::Result<()> {
    #[cfg(debug_assertions)]
    if query.info().get_query_type() == tipb::FtsQueryType::FtsQueryTypeNoScore {
        // FtsQueryTypeNoScore should not contain score column in schema
        if schema
            .columns
            .iter()
            .any(|c| c.get_column_id() == VIRTUAL_SCORE_COLUMN_ID)
        {
            bail!(
                "unexpected score col (id={}) at pos {} for FtsQueryTypeNoScore",
                VIRTUAL_SCORE_COLUMN_ID,
                schema
                    .columns
                    .iter()
                    .position(|c| c.get_column_id() == VIRTUAL_SCORE_COLUMN_ID)
                    .unwrap()
            );
        }
    }

    if query.info().get_query_type() == tipb::FtsQueryType::FtsQueryTypeWithScore {
        // FtsQueryTypeWithScore should contain score column in schema
        if schema.columns.is_empty() {
            bail!("unexpected empty schema for FtsQueryTypeWithScore");
        }
        let last_col = schema.columns.last().unwrap();
        check_score_col(last_col, false)?;
    }

    Ok(())
}

/// Checks whether the given column is a valid score column.
pub fn check_score_col(col: &ColumnInfo, require_nullable: bool) -> anyhow::Result<()> {
    if col.get_column_id() != VIRTUAL_SCORE_COLUMN_ID {
        bail!(
            "column id={} is not the virtual score column id={}",
            col.get_column_id(),
            VIRTUAL_SCORE_COLUMN_ID
        );
    }
    if col.get_tp() != FieldTypeTp::Float as i32 {
        bail!("score column must be float column, got {:?}", col.get_tp());
    }
    if col.as_accessor().flag().contains(FieldTypeFlag::NOT_NULL) == require_nullable {
        bail!(
            "score column nullable={} does not match required={}",
            !col.as_accessor().flag().contains(FieldTypeFlag::NOT_NULL),
            require_nullable
        );
    }
    Ok(())
}

fn check_fts_source_col(
    col: &ColumnInfo,
    expected_column_id: i64,
    query: &Query,
    require_nullable: bool,
) -> anyhow::Result<()> {
    if col.get_column_id() != expected_column_id {
        bail!(
            "FTS source column id={} does not match query source column id={}",
            col.get_column_id(),
            expected_column_id
        );
    }
    let source_field_type = clara_fts::exact_physical_field_type(col)?;
    for binding in query.document_fields()? {
        if binding.column_id() == expected_column_id && binding.field_type() != source_field_type {
            bail!(
                "FTS source column {} has physical type {:?}, but query field {:?} requires {:?}",
                expected_column_id,
                source_field_type,
                binding.field(),
                binding.field_type(),
            );
        }
    }
    if col.as_accessor().flag().contains(FieldTypeFlag::NOT_NULL) == require_nullable {
        bail!(
            "FTS source column nullable={} does not match required={}",
            !col.as_accessor().flag().contains(FieldTypeFlag::NOT_NULL),
            require_nullable
        );
    }
    Ok(())
}

pub(crate) fn validate_fts_source_score_schema(
    schema: &Schema,
    query: &Query,
    reader_name: &str,
) -> Result<()> {
    let expected_source_columns = document_column_ids(query)?;
    if schema.columns.len() != expected_source_columns.len() + 1 {
        return Err(Error::Other(format!(
            "{} expected {} source columns and one score column, got {} columns",
            reader_name,
            expected_source_columns.len(),
            schema.columns.len(),
        )));
    }
    for (column_idx, column_id) in expected_source_columns.iter().enumerate() {
        check_fts_source_col(&schema.columns[column_idx], *column_id, query, true)
            .map_err(|error| Error::Other(error.to_string()))?;
    }
    check_score_col(schema.columns.last().unwrap(), true)
        .map_err(|error| Error::Other(error.to_string()))
}

struct BruteDocumentColumn {
    column_idx: usize,
    column_info: ColumnInfo,
    field_type: clara_fts::PhysicalFieldType,
    stringify: StringifyFn,
    fields: Vec<Field>,
}

/// Builds Tantivy documents from the physical source columns required by a
/// resolved FTS query.
///
/// NULL values and text decoding failures are materialized as explicit
/// non-searchable [`OwnedValue::Null`] fields. Successfully decoded text,
/// including an empty string, remains searchable. Unsupported text collations
/// follow index-build behavior and materialize as empty text.
pub(crate) struct BruteDocumentBuilder {
    columns: Vec<BruteDocumentColumn>,
}

impl BruteDocumentBuilder {
    pub(crate) fn new(schema: &Schema, query: &Query) -> anyhow::Result<Self> {
        let mut columns = Vec::<BruteDocumentColumn>::new();
        for binding in query.document_fields()? {
            let column_idx = schema
                .columns
                .iter()
                .position(|column| column.get_column_id() == binding.column_id())
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "missing FTS source column {} in brute-force reader schema",
                        binding.column_id()
                    )
                })?;
            let column_info = &schema.columns[column_idx];
            let source_field_type = clara_fts::exact_physical_field_type(column_info)
                .with_context(|| {
                    format!(
                        "unsupported FTS source column {}",
                        column_info.get_column_id()
                    )
                })?;
            if binding.field_type() != source_field_type {
                bail!(
                    "FTS source column {} has physical type {:?}, but query field {:?} requires {:?}",
                    binding.column_id(),
                    source_field_type,
                    binding.field(),
                    binding.field_type(),
                );
            }
            if let Some(column) = columns
                .iter_mut()
                .find(|column| column.column_idx == column_idx)
            {
                column.fields.push(binding.field());
                continue;
            }
            let stringify =
                build_stringify_fn(column_info).unwrap_or_else(|_| empty_stringify_fn());
            columns.push(BruteDocumentColumn {
                column_idx,
                column_info: column_info.clone(),
                field_type: source_field_type,
                stringify,
                fields: vec![binding.field()],
            });
        }
        Ok(Self { columns })
    }

    pub(crate) fn build(&self, block: &Block, row: usize) -> anyhow::Result<TantivyDocument> {
        let mut document = TantivyDocument::new();
        for column in &self.columns {
            let raw = block.columns[column.column_idx].get_value(row);
            let value = match (raw, column.field_type) {
                (None, _) => OwnedValue::Null,
                (Some(raw), clara_fts::PhysicalFieldType::Text) => match (column.stringify)(raw) {
                    Ok(text) => OwnedValue::Str(text.into_owned()),
                    Err(_) => OwnedValue::Null,
                },
                (Some(raw), _) => {
                    clara_fts::exact_value_from_column_buffer(&column.column_info, raw)
                        .with_context(|| {
                            format!(
                                "failed to decode exact FTS source column {}",
                                column.column_info.get_column_id()
                            )
                        })?
                }
            };
            for &field in &column.fields {
                document.add_field_value(field, value.clone());
            }
        }
        Ok(document)
    }
}

pub(crate) fn document_column_ids(query: &Query) -> Result<Vec<i64>> {
    let mut column_ids = Vec::new();
    for field in query
        .document_fields()
        .map_err(|error| Error::Other(error.to_string()))?
    {
        if !column_ids.contains(&field.column_id()) {
            column_ids.push(field.column_id());
        }
    }
    Ok(column_ids)
}

/// A wrapper reader that drops nullable property of the virtual score column.
///
/// If the inner reader contains a nullable virtual score column (id =
/// `VIRTUAL_SCORE_COLUMN_ID`), this reader will:
/// - Ensure all NULL scores are treated as 0.0.
/// - Mark the score column as NOT NULL in output schema.
/// - Clear null markers in the score column.
///
/// If there is no nullable score column in the inner schema, this reader is
/// transparent.
pub struct FtsDropScoreNullableReader<R: ColumnarFilterReader> {
    inner: R,
    output_schema: Schema,
    /// Index into `Block::columns` for the score column when it is nullable in
    /// the inner schema. `None` means transparent.
    score_col_idx: Option<usize>,
}

impl<R: ColumnarFilterReader> FtsDropScoreNullableReader<R> {
    pub fn new(inner: R) -> Result<Self> {
        let inner_schema = inner.get_schema();
        // Locate score column and determine if it is nullable.
        let mut score_schema_idx: Option<usize> = None;
        for (schema_idx, col) in inner_schema.columns.iter().enumerate() {
            if col.get_column_id() == VIRTUAL_SCORE_COLUMN_ID {
                score_schema_idx = Some(schema_idx);
                break;
            }
        }

        // Build output schema. Default to inner schema.
        let mut output_schema = inner_schema.clone();
        let mut score_col_idx = None;
        if let Some(schema_idx) = score_schema_idx {
            let score_col = &inner_schema.columns[schema_idx];
            // Only transform when the score column is nullable.
            if !score_col
                .as_accessor()
                .flag()
                .contains(FieldTypeFlag::NOT_NULL)
            {
                // Validate score column definition.
                super::check_score_col(score_col, true).map_err(|e| Error::Other(e.to_string()))?;

                let mut new_score_col = score_col.clone();
                let mut flag = FieldTypeFlag::from_bits_truncate(new_score_col.get_flag() as u32);
                flag.insert(FieldTypeFlag::NOT_NULL);
                new_score_col.set_flag(flag.bits() as i32);

                let mut buf: SchemaBuf = output_schema.to_schema_buf();
                let mut inner_buf = (*buf.inner).clone();
                inner_buf.columns[schema_idx] = new_score_col;
                buf.inner = Arc::new(inner_buf);
                output_schema = Schema::new(buf);
                // `Block::columns` follows `schema.columns` order.
                score_col_idx = Some(schema_idx);
            }
        }

        Ok(Self {
            inner,
            output_schema,
            score_col_idx,
        })
    }
}

#[async_trait]
impl<R: ColumnarFilterReader> ColumnarFilterReader for FtsDropScoreNullableReader<R> {
    #[inline]
    async fn set_handle_range(
        &mut self,
        start_handle: &[u8],
        end_handle: &[u8],
    ) -> crate::table::Result<()> {
        self.inner.set_handle_range(start_handle, end_handle).await
    }

    #[inline]
    async fn set_int_handle_range(
        &mut self,
        start_handle: i64,
        end_handle: Option<i64>,
    ) -> crate::table::Result<()> {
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
        self.inner.reset();
    }

    #[inline]
    async fn prefetch_ia_remote_segments(
        &mut self,
        tag: &str,
        ia_mgr: &crate::ia::manager::IaManager,
        keyspace_id: u32,
        timeout: std::time::Duration,
    ) -> crate::table::Result<Option<f64>> {
        self.inner
            .prefetch_ia_remote_segments(tag, ia_mgr, keyspace_id, timeout)
            .await
    }

    #[inline]
    fn get_remote_segment_stats(&self) -> crate::table::Result<(usize, usize)> {
        self.inner.get_remote_segment_stats()
    }

    async fn try_read_block(
        &mut self,
        block: &mut Block,
        limit: usize,
    ) -> crate::table::Result<(usize, bool)> {
        // If we need to drop nullable, temporarily mark score column nullable so
        // inner reader can write NULLs into the buffer.
        if let Some(idx) = self.score_col_idx {
            block.columns[idx].nullable = true;
        }

        let (read_rows, drained) = self.inner.try_read_block(block, limit).await?;

        if let Some(idx) = self.score_col_idx {
            let score_col = &mut block.columns[idx];
            // If no rows read, just restore nullable state.
            for i in 0..read_rows {
                if score_col.is_null(i) {
                    // Ensure NULL scores become 0.0.
                    score_col.set_null(i, false);
                    score_col
                        .mut_not_null_value(i)
                        .copy_from_slice(&0f64.to_le_bytes());
                }
            }
            score_col.nullable = false;
            score_col.nulls.clear();
        }

        Ok((read_rows, drained))
    }

    #[inline]
    fn runtime_stats(&self) -> crate::table::columnar::ColumnarRuntimeStats {
        self.inner.runtime_stats()
    }
}

#[cfg(test)]
mod tests {
    use clara_fts::{
        BruteScoredSearcher, FTS_MATCH_EXPR_METADATA_VERSION, IndexLayout, Query,
        SingleFieldLayout, test_util::PlainFtsQueryInfo,
    };
    use kvenginepb::fts::{FullTextAnalyzerType, FullTextIndexFieldDef, FullTextIndexFieldOption};
    use tantivy::{query::DocumentEvaluation, schema::Field};
    use tidb_query_datatype::{FieldTypeAccessor, FieldTypeFlag, FieldTypeTp};

    use super::{BruteDocumentBuilder, FtsDropScoreNullableReader};
    use crate::table::{
        columnar::{Block, ColumnarFilterReader, MockColumnarFilterReader},
        fts::{
            IntPk,
            reader::VIRTUAL_SCORE_COLUMN_ID,
            test_util::{SchemaBuilder, make_exact_match_expr_query, new_block},
        },
    };

    const TABLE_ID: i64 = 7;
    const TEXT_COL_ID: i64 = 100;

    fn standard_index_field(column_id: i64) -> FullTextIndexFieldDef {
        let mut field = FullTextIndexFieldDef::new();
        field.set_col_id(column_id);
        let mut option = FullTextIndexFieldOption::new();
        option.set_analyzer_type(FullTextAnalyzerType::FtsAnalyzerStandardV1);
        option.set_enable_bm25(true);
        field.set_index_field_option(option);
        field
    }

    fn exact_index_field(column_id: i64) -> FullTextIndexFieldDef {
        let mut field = FullTextIndexFieldDef::new();
        field.set_col_id(column_id);
        field
            .mut_index_field_option()
            .set_analyzer_type(FullTextAnalyzerType::FtsAnalyzerExactValueV1);
        field
    }

    fn match_word(column_id: i64, text: &str) -> tipb::Expr {
        let mut expr = tipb::Expr::new();
        expr.set_tp(tipb::ExprType::ScalarFunc);
        expr.set_sig(tipb::ScalarFuncSig::FtsMatchWord);
        expr.set_val(
            serde_json::to_vec(&serde_json::json!({
                "version": FTS_MATCH_EXPR_METADATA_VERSION,
                "score_mode": "inherit",
                "query": text,
                "fields": [{
                    "col_id": column_id,
                    "index_field": "STANDARD_V1",
                }],
            }))
            .unwrap(),
        );
        expr
    }

    fn boolean(sig: tipb::ScalarFuncSig, left: tipb::Expr, right: tipb::Expr) -> tipb::Expr {
        let mut expr = tipb::Expr::new();
        expr.set_tp(tipb::ExprType::ScalarFunc);
        expr.set_sig(sig);
        expr.set_val(br#"{"version":1}"#.to_vec());
        expr.mut_children().push(left);
        expr.mut_children().push(right);
        expr
    }

    fn unary_not(child: tipb::Expr) -> tipb::Expr {
        let mut expr = tipb::Expr::new();
        expr.set_tp(tipb::ExprType::ScalarFunc);
        expr.set_sig(tipb::ScalarFuncSig::UnaryNotInt);
        expr.set_val(br#"{"version":1}"#.to_vec());
        expr.mut_children().push(child);
        expr
    }

    #[test]
    fn builds_multi_column_tantivy_documents() {
        let first_column_id = 101;
        let second_column_id = 202;
        let schema = SchemaBuilder::<IntPk>::new(TABLE_ID)
            .column(first_column_id, FieldTypeTp::VarString)
            .column(second_column_id, FieldTypeTp::VarString)
            .schema();
        let block = new_block::<IntPk>(&schema, |row| {
            row(1, 10, false, |datum| {
                datum("rust language");
                datum("search engine");
            });
            row(2, 10, false, |datum| {
                datum("rust language");
                datum("database");
            });
        });

        let layout = IndexLayout::from_field_names(["0", "1"]);
        let index_fields = vec![
            standard_index_field(first_column_id),
            standard_index_field(second_column_id),
        ];
        let mut info = PlainFtsQueryInfo::default().as_query_info();
        info.set_query_type(tipb::FtsQueryType::FtsQueryTypeNoScore);
        info.mut_match_expr()
            .push(match_word(first_column_id, "rust"));
        info.mut_match_expr()
            .push(match_word(second_column_id, "search"));
        let query = Query::new(info)
            .unwrap()
            .resolve_with_index_layout(&index_fields, &layout)
            .unwrap();

        let builder = BruteDocumentBuilder::new(&schema, &query).unwrap();
        let mut searcher = BruteScoredSearcher::new(&query).unwrap();
        let mut matched_rows = Vec::new();
        for row in 0..block.length() {
            let document = builder.build(&block, row).unwrap();
            if let DocumentEvaluation::Match(_) = searcher.evaluate_document(&document).unwrap() {
                matched_rows.push(row as u32);
            }
        }
        assert_eq!(matched_rows, vec![0]);
    }

    #[test]
    fn exact_empty_text_is_distinct_from_null() {
        let schema = SchemaBuilder::<IntPk>::new(TABLE_ID)
            .column(TEXT_COL_ID, FieldTypeTp::VarString)
            .schema();
        let block = new_block::<IntPk>(&schema, |row| {
            row(1, 10, false, |datum| datum(""));
            row(2, 10, false, |datum| datum.null());
            row(3, 10, false, |datum| datum("non-empty"));
        });

        let index_fields = vec![exact_index_field(TEXT_COL_ID)];
        let index_layout = IndexLayout::new(vec![SingleFieldLayout::new_with_field_and_bm25(
            Field::from_field_id(0),
            "0",
            false,
        )]);
        let query =
            make_exact_match_expr_query("", TEXT_COL_ID, 1, &index_fields, &index_layout).unwrap();
        let builder = BruteDocumentBuilder::new(&schema, &query).unwrap();
        let mut searcher = BruteScoredSearcher::new(&query).unwrap();

        let empty_document = builder.build(&block, 0).unwrap();
        assert!(matches!(
            searcher.evaluate_document(&empty_document).unwrap(),
            DocumentEvaluation::Match(_)
        ));
        for row in 1..block.length() {
            let document = builder.build(&block, row).unwrap();
            assert_eq!(
                searcher.evaluate_document(&document).unwrap(),
                DocumentEvaluation::NoMatch
            );
        }
    }

    #[test]
    fn malformed_text_is_null_and_other_fields_still_match() {
        let malformed_column_id = 101;
        let valid_column_id = 202;
        let schema = SchemaBuilder::<IntPk>::new(TABLE_ID)
            .column(malformed_column_id, FieldTypeTp::VarString)
            .column(valid_column_id, FieldTypeTp::VarString)
            .schema();
        let block = new_block::<IntPk>(&schema, |row| {
            row(1, 10, false, |datum| {
                datum(&[0xff][..]);
                datum("search engine");
            });
        });

        let layout = IndexLayout::from_field_names(["0", "1"]);
        let index_fields = vec![
            standard_index_field(malformed_column_id),
            standard_index_field(valid_column_id),
        ];
        let mut info = PlainFtsQueryInfo::default().as_query_info();
        info.set_query_type(tipb::FtsQueryType::FtsQueryTypeNoScore);
        info.mut_match_expr().push(boolean(
            tipb::ScalarFuncSig::LogicalOr,
            match_word(malformed_column_id, "rust"),
            match_word(valid_column_id, "search"),
        ));
        let query = Query::new(info)
            .unwrap()
            .resolve_with_index_layout(&index_fields, &layout)
            .unwrap();

        let builder = BruteDocumentBuilder::new(&schema, &query).unwrap();
        let document = builder.build(&block, 0).unwrap();
        let mut searcher = BruteScoredSearcher::new(&query).unwrap();
        assert_eq!(
            searcher.evaluate_document(&document).unwrap(),
            DocumentEvaluation::Match(1.0)
        );
    }

    #[test]
    fn malformed_text_matches_not_filter_as_missing_field() {
        let schema = SchemaBuilder::<IntPk>::new(TABLE_ID)
            .column(TEXT_COL_ID, FieldTypeTp::VarString)
            .schema();
        let block = new_block::<IntPk>(&schema, |row| {
            row(1, 10, false, |datum| {
                datum(&[0xff][..]);
            });
        });

        let layout = IndexLayout::legacy_body();
        let index_fields = vec![standard_index_field(TEXT_COL_ID)];
        let mut info = PlainFtsQueryInfo::default().as_query_info();
        info.set_query_type(tipb::FtsQueryType::FtsQueryTypeNoScore);
        info.mut_match_expr()
            .push(unary_not(match_word(TEXT_COL_ID, "blocked")));
        let query = Query::new(info)
            .unwrap()
            .resolve_with_index_layout(&index_fields, &layout)
            .unwrap();

        let builder = BruteDocumentBuilder::new(&schema, &query).unwrap();
        let document = builder.build(&block, 0).unwrap();
        let mut searcher = BruteScoredSearcher::new(&query).unwrap();
        assert_eq!(
            searcher.evaluate_document(&document).unwrap(),
            DocumentEvaluation::Match(1.0)
        );
    }

    #[tokio::test]
    async fn drops_nullable_score_and_fills_zero() {
        let schema = SchemaBuilder::<IntPk>::new(TABLE_ID)
            .column(TEXT_COL_ID, FieldTypeTp::VarString)
            .fts_score_column(true)
            .schema();
        let block = new_block::<IntPk>(&schema, |row| {
            row(1, 10, false, |datum| {
                datum("a");
                datum(0.5);
            });
            row(2, 10, false, |datum| {
                datum("b");
                datum.null();
            });
        });
        let mut reader =
            FtsDropScoreNullableReader::new(MockColumnarFilterReader::new(schema.clone(), block))
                .unwrap();

        assert_eq!(reader.get_schema().columns.len(), 2);
        assert_eq!(
            reader.get_schema().columns[1].get_column_id(),
            VIRTUAL_SCORE_COLUMN_ID
        );
        assert!(
            reader.get_schema().columns[1]
                .flag()
                .contains(FieldTypeFlag::NOT_NULL)
        );

        let mut out = Block::new(reader.get_schema());
        let read = reader.read_block(&mut out, 32).await.unwrap();
        assert_eq!(read, 2);

        let expected = new_block::<IntPk>(reader.get_schema(), |row| {
            row(1, 10, false, |datum| {
                datum("a");
                datum(0.5);
            });
            row(2, 10, false, |datum| {
                datum("b");
                datum(0.0);
            });
        });
        assert!(out.eq(&expected));
    }

    #[tokio::test]
    async fn transparent_when_score_not_nullable() {
        let schema = SchemaBuilder::<IntPk>::new(TABLE_ID)
            .column(TEXT_COL_ID, FieldTypeTp::VarString)
            .fts_score_column(false)
            .schema();
        let block = new_block::<IntPk>(&schema, |row| {
            row(1, 10, false, |datum| {
                datum("a");
                datum(0.7);
            });
            row(2, 10, false, |datum| {
                datum("b");
                datum(0.2);
            });
        });
        let mut reader =
            FtsDropScoreNullableReader::new(MockColumnarFilterReader::new(schema.clone(), block))
                .unwrap();

        assert_eq!(reader.get_schema().columns.len(), 2);
        assert_eq!(
            reader.get_schema().columns[1].get_column_id(),
            VIRTUAL_SCORE_COLUMN_ID
        );
        assert!(
            reader.get_schema().columns[1]
                .flag()
                .contains(FieldTypeFlag::NOT_NULL)
        );

        let mut out = Block::new(reader.get_schema());
        let read = reader.read_block(&mut out, 32).await.unwrap();
        assert_eq!(read, 2);
        let expected = new_block::<IntPk>(reader.get_schema(), |row| {
            row(1, 10, false, |datum| {
                datum("a");
                datum(0.7);
            });
            row(2, 10, false, |datum| {
                datum("b");
                datum(0.2);
            });
        });
        assert!(out.eq(&expected));
    }

    #[tokio::test]
    async fn transparent_when_no_score_column() {
        let schema = SchemaBuilder::<IntPk>::new(TABLE_ID)
            .column(TEXT_COL_ID, FieldTypeTp::VarString)
            .schema();
        let block = new_block::<IntPk>(&schema, |row| {
            row(1, 10, false, |datum| {
                datum("a");
            });
            row(2, 10, false, |datum| {
                datum.null();
            });
        });
        let mut reader =
            FtsDropScoreNullableReader::new(MockColumnarFilterReader::new(schema.clone(), block))
                .unwrap();

        assert_eq!(reader.get_schema().columns.len(), 1);
        assert_eq!(reader.get_schema().columns[0].get_column_id(), TEXT_COL_ID);

        let mut out = Block::new(reader.get_schema());
        let read = reader.read_block(&mut out, 32).await.unwrap();
        assert_eq!(read, 2);
        let expected = new_block::<IntPk>(reader.get_schema(), |row| {
            row(1, 10, false, |datum| {
                datum("a");
            });
            row(2, 10, false, |datum| {
                datum.null();
            });
        });
        assert!(out.eq(&expected));
    }
}
