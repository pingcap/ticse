// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{borrow::Cow, sync::Arc};

use async_trait::async_trait;
use clara_fts::BruteScoredSearcher;
use encoding::{
    all::{GB18030, GBK, ISO_8859_1},
    DecoderTrap, Encoding,
};
use tidb_query_datatype::{Collation, FieldTypeAccessor, FieldTypeTp};
use tipb::{ColumnInfo, FtsQueryInfo};

use crate::{
    ia::types::FileSegmentIdent,
    table::{
        columnar::{Block, ColumnBuffer, ColumnarReader},
        schema_file::{Schema, SchemaBuf},
        Error, Result,
    },
};

pub const VIRTUAL_SCORE_COLUMN_ID: i64 = -2050;

type StringifyFn = Box<dyn Fn(&[u8]) -> Cow<str> + Send>;

pub(crate) struct FtsItemsReader {
    // `schema` is the columns that tablescan will eventually need, which may or may not include
    // fts_col and score_col. fts_col always exists in the schema of inner_reader.
    schema: Schema,
    // `fts_col_idx` is used to find the fts_col in the schema.
    // it may be `None` if schema does not contain fts_col.
    fts_col_idx: Option<usize>,
    // `inner_reader` is the reader that actually reads fts_col,
    // it always reads the fts_col column and then gets score_col in FtsItemsReader.read
    inner_reader: Box<dyn ColumnarReader>,
    string_fn: StringifyFn,
    fts_query_info: Arc<FtsQueryInfo>,
}

impl FtsItemsReader {
    /// Checks whether this schema is a valid schema for fts reading.
    /// The score column and fts_col may not exist in the schema,
    /// need to check the validity of the schema.
    pub fn validate_schema(schema: &Schema, fts_query: &Arc<FtsQueryInfo>) -> Result<()> {
        if fts_query.get_query_type() == tipb::FtsQueryType::FtsQueryTypeWithScore {
            let last_col = schema
                .columns
                .last()
                .ok_or_else(|| Error::Other("schema must not be empty for score column".into()))?;

            if last_col.get_column_id() != VIRTUAL_SCORE_COLUMN_ID {
                return Err(Error::Other(format!(
                    "schema last column id must be -2050 for score column, but got {}",
                    last_col.get_column_id()
                )));
            }
            if last_col.get_tp() != FieldTypeTp::Float as i32 {
                return Err(Error::Other(format!(
                    "schema last column type must be float32 for score column, but got {}",
                    last_col.get_tp()
                )));
            }
            if last_col.get_flag() as u32 != 0 {
                return Err(Error::Other(format!(
                    "schema last column type must be nullable for score column, but got {}",
                    last_col.get_flag()
                )));
            }
        }
        // For FtsQueryTypeNoScore, we don't need to check score_col or fts_col, because
        // if fts_col exists in the schema, the code will not go here; and if
        // fts_col does not exist in the schema, we will add fts_col to the schema
        // later.

        Ok(())
    }

    /// When the fts type is FtsQueryTypeWithScore and there is no fts_col in
    /// the schema, there is always a score_col at the end of the TableScan
    /// schema. However, when we search, we need to get the required
    /// score_col based on fts_col. This function will add a fts_col at the end
    /// of the schema.
    /// When the fts type is FtsQueryTypeNoScore and there is no fts_col in
    /// the schema, add a fts_col at the end of the schema to do the matching.
    pub fn generate_inner_schema(schema: &Schema, fts_query: &Arc<FtsQueryInfo>) -> Result<Schema> {
        Self::validate_schema(schema, fts_query)?;

        // Also verify whether fts_query.column is valid. We will use fts_query.column
        // to reconstruct the fts_col for reading.
        if !fts_query.get_columns()[0].has_column_id() {
            return Err(Error::Other(
                "missing fts_query.column.column_id for distance proj".into(),
            ));
        }
        if !fts_query.get_columns()[0].as_accessor().is_string_like() {
            return Err(Error::Other(format!(
                "fts_query.column.tp must be string for full text search, but got {}",
                fts_query.get_columns()[0].get_tp()
            )));
        }

        let mut new_col = ColumnInfo::new();
        new_col.set_column_id(fts_query.get_columns()[0].get_column_id());
        new_col.set_tp(fts_query.get_columns()[0].get_tp());
        new_col.set_flag(fts_query.get_columns()[0].get_flag());
        new_col.set_collation(fts_query.get_columns()[0].get_collation());
        new_col.set_default_val(fts_query.get_columns()[0].get_default_val().into());

        let mut new_inner = (*schema.inner).clone();
        new_inner.columns.push(new_col);

        let buf = SchemaBuf {
            inner: Arc::new(new_inner),
            partitions: schema.partitions.clone(),
            table_id: schema.table_id,
            sc_spec: schema.sc_spec.clone(),
            is_sub_partition: schema.is_sub_partition,
        };
        Ok(Schema::new(buf))
    }

    pub(crate) fn new(
        inner_reader: Box<dyn ColumnarReader>,
        schema: Schema,
        fts_query_info: Arc<FtsQueryInfo>,
    ) -> Result<Self> {
        if fts_query_info.get_query_type() == tipb::FtsQueryType::FtsQueryTypeInvalid {
            return Err(Error::Other("unsupport full text search type.".to_string()));
        }

        let col_id = fts_query_info.get_columns()[0].get_column_id();
        let fts_col_idx = schema
            .columns
            .iter()
            .position(|c| c.get_column_id() == col_id);

        // Set the stringify function for the text encoding.
        let collation = if fts_col_idx.is_none() {
            inner_reader
                .schema()
                .columns
                .last()
                .unwrap()
                .as_accessor()
                .collation()
                .map_err(|e| Error::Other(e.to_string()))?
        } else {
            schema.columns[fts_col_idx.unwrap()]
                .as_accessor()
                .collation()
                .map_err(|e| Error::Other(e.to_string()))?
        };
        let string_fn: StringifyFn = match collation {
            Collation::Utf8Mb4Bin
            | Collation::Utf8Mb4BinNoPadding
            | Collation::Utf8Mb4GeneralCi
            | Collation::Utf8Mb4UnicodeCi
            | Collation::Utf8Mb40900AiCi
            | Collation::Utf8Mb40900Bin => Box::new(|a| String::from_utf8_lossy(a)),

            Collation::Binary | Collation::Latin1Bin => Box::new(|a| {
                ISO_8859_1
                    .decode(a, DecoderTrap::Replace)
                    .unwrap_or_else(|e| e.into_owned())
                    .into()
            }),

            Collation::GbkBin | Collation::GbkChineseCi => Box::new(|a| {
                GBK.decode(a, DecoderTrap::Replace)
                    .unwrap_or_else(|e| e.into_owned())
                    .into()
            }),

            Collation::Gb18030Bin | Collation::Gb18030ChineseCi => Box::new(|a| {
                GB18030
                    .decode(a, DecoderTrap::Replace)
                    .unwrap_or_else(|e| e.into_owned())
                    .into()
            }),
        };

        Ok(Self {
            schema,
            fts_col_idx,
            inner_reader,
            string_fn,
            fts_query_info,
        })
    }

    /// `read_with_score` handles the case where fts_type is
    /// `FtsQueryTypeWithScore`.
    async fn read_with_score(&mut self, block: &mut Block, limit: usize) -> Result<usize> {
        // If fts_col_idx is None, it means that there is no fts column in the schema,
        // so need to add a column in block to read the original data. When adding the
        // fts column, it will be added to the last column.
        if self.fts_col_idx.is_none() {
            let fts_col_src =
                ColumnBuffer::new_from_col_info(self.inner_reader.schema().columns.last().unwrap());
            block.columns.push(fts_col_src);
        }
        let total_read_row = self.inner_reader.read(block, limit).await?;

        // get fts column
        let fts_col = if self.fts_col_idx.is_none() {
            &block.columns[block.columns.len() - 1]
        } else {
            &block.columns[self.fts_col_idx.unwrap()]
        };

        let mut brute_searcher = BruteScoredSearcher::new(
            self.fts_query_info.get_query_tokenizer(),
            self.fts_query_info.get_query_text(),
        )
        .map_err(|e| Error::Other(e.to_string()))?;

        // add the fts data to brute_searcher.
        for row in 0..total_read_row {
            if let Some(fts_data) = fts_col.get_value(row) {
                let fts_text = self.string_fn.as_ref()(fts_data).to_string();
                brute_searcher.add_document(&fts_text);
            } else {
                brute_searcher.add_null();
            }
        }

        // get score results.
        let filter = clara_fts::BitmapFilter::all_match();
        let mut results: Vec<clara_fts::ScoredResult> = Vec::new();
        brute_searcher
            .search(&filter, &mut results)
            .map_err(|e| Error::Other(e.to_string()))?;

        let mut score_map = std::collections::HashMap::new();
        for result in &results {
            score_map.insert(result.doc_id as usize, result.score);
        }

        // create a new score column to save search results.
        let mut score_col = ColumnBuffer::new_from_col_info(self.schema().columns.last().unwrap());

        // fill in score_col.
        for row in 0..total_read_row {
            let score_f64 = score_map.get(&row).map(|&s| s as f64).unwrap_or(0.0);
            score_col.push_value(&score_f64.to_le_bytes());
        }

        // When fts_col_idx is None, the last column of block.clumns is the newly added
        // fts_col, which needs to be removed. At the same time, the
        // second-to-last column of block.columns is the score column, which needs to be
        // replaced with the score column we calculated. When fts_col_idx is not
        // None, we only need to remove the last score column and replace it with the
        // score column we calculated.
        if self.fts_col_idx.is_none() {
            block.columns.pop().unwrap();
            block.columns.pop().unwrap();
        } else {
            block.columns.pop().unwrap();
        }
        block.columns.push(score_col);

        Ok(total_read_row)
    }

    /// `read_no_score` handles the case where fts_type is
    /// `FtsQueryTypeNoScore`.
    /// We need to match the read fts_col column and
    /// return only the matching fts_col column.
    async fn read_no_score(&mut self, block: &mut Block, limit: usize) -> Result<usize> {
        let total_read_row = self.inner_reader.read(block, limit).await?;

        let fts_col = &block.columns[self.fts_col_idx.unwrap()];

        let mut brute_searcher = BruteScoredSearcher::new(
            self.fts_query_info.get_query_tokenizer(),
            self.fts_query_info.get_query_text(),
        )
        .map_err(|e| Error::Other(e.to_string()))?;

        for row in 0..total_read_row {
            if let Some(fts_data) = fts_col.get_value(row) {
                let fts_text = self.string_fn.as_ref()(fts_data).to_string();
                brute_searcher.add_document(&fts_text);
            } else {
                brute_searcher.add_null();
            }
        }

        let filter = clara_fts::BitmapFilter::all_match();
        let mut results: Vec<clara_fts::ScoredResult> = Vec::new();
        brute_searcher
            .search(&filter, &mut results)
            .map_err(|e| Error::Other(e.to_string()))?;

        let mut score_map = std::collections::HashMap::new();
        for result in &results {
            score_map.insert(result.doc_id as usize, result.score);
        }

        // Use retain to keep only rows that have matching scores
        block.retain(|row_idx| score_map.contains_key(&row_idx));

        Ok(block.length())
    }
}

#[async_trait]
impl ColumnarReader for FtsItemsReader {
    fn schema(&self) -> &Schema {
        &self.schema
    }

    async fn seek(&mut self, handle: &[u8]) -> Result<()> {
        self.inner_reader.seek(handle).await
    }

    async fn read(&mut self, block: &mut Block, limit: usize) -> Result<usize> {
        if self.fts_query_info.get_query_type() == tipb::FtsQueryType::FtsQueryTypeWithScore {
            self.read_with_score(block, limit).await
        } else {
            self.read_no_score(block, limit).await
        }
    }

    fn get_remote_segments(&self) -> crate::table::Result<(Vec<FileSegmentIdent>, usize)> {
        self.inner_reader.get_remote_segments()
    }
}
