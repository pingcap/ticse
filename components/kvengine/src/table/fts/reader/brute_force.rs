// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{borrow::Cow, sync::Arc};

use async_trait::async_trait;
use clara_fts::BruteScoredSearcher;
use tidb_query_datatype::{
    codec::collation::{encoding::*, Encoding},
    Collation, FieldTypeAccessor, FieldTypeFlag, FieldTypeTp,
};
use tipb::ColumnInfo;

use super::VIRTUAL_SCORE_COLUMN_ID;
use crate::table::{
    columnar::{Block, ColumnBuffer, ColumnarFilterReader},
    schema_file::{Schema, SchemaBuf},
    Error, Result,
};

type StringifyFn = Box<dyn Fn(&[u8]) -> Result<Cow<'_, str>> + Send>;

fn decode<E: Encoding>(input: &[u8]) -> Result<Vec<u8>> {
    E::decode(input).map_err(|e| Error::Other(e.to_string()))
}

pub struct FtsBruteForceReader {
    // `fts_col_idx` is used to find the fts_col in the schema.
    // it may be `None` if schema does not contain fts_col.
    fts_col_idx: Option<usize>,
    // `inner_reader` is the reader that actually reads fts_col,
    // it always reads the fts_col column and then score_col is calculated based on the result.
    inner_reader: Box<dyn ColumnarFilterReader>,
    // `string_fn` is used to convert the fts_col data to string.
    string_fn: StringifyFn,
    // `brute_searcher` is used to calculate the score for each row.
    brute_searcher: BruteScoredSearcher,
    query: clara_fts::Query,
    // `score_results` is used to store the score results for each row.
    score_results: Vec<clara_fts::ScoredResult>,
    // Temporary buffers reused between reads to avoid extra allocations.
    score_buffer: Vec<f32>,
    matched_buffer: Vec<bool>,
}

impl FtsBruteForceReader {
    /// Generates a "inner" schema for reading physical data for FTS.
    ///
    /// - In FtsQueryTypeWithScore, last column is score_col, no need to read
    ///   physically, thus it will be removed from inner schema.
    /// - In both FtsQueryTypeWithScore and FtsQueryTypeWithNoScore, fts column
    ///   may be not included in the TableScan schema (if user query does not
    ///   actually need its value). However as we are doing FTS without an index
    ///   we still need the data of fts column. So fts will be added in inner
    ///   schema.
    ///
    /// IMPORTANT: schema and query must be first validated before calling this
    /// function.
    pub fn generate_inner_schema(schema: &Schema, query: &clara_fts::Query) -> Result<Schema> {
        let fts_col = &query.info().get_columns()[0];

        let mut append_fts_col = true;
        for col_info in &schema.columns {
            if col_info.get_column_id() == fts_col.get_column_id() {
                append_fts_col = false;
                break;
            }
        }

        let mut new_inner = (*schema.inner).clone();
        if query.info().get_query_type() == tipb::FtsQueryType::FtsQueryTypeWithScore {
            // In FtsQueryTypeWithScore, the last column is score_col, need to remove
            new_inner.columns.pop();
        }
        if append_fts_col {
            new_inner.columns.push(fts_col.clone());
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

    /// IMPORTANT: schema and query must be first validated before calling this
    /// function.
    pub fn new(
        inner_reader: Box<dyn ColumnarFilterReader>,
        schema: &Schema,
        query: &clara_fts::Query,
    ) -> Result<Self> {
        let col_id = query.info().get_columns()[0].get_column_id();
        let fts_col_idx = schema
            .columns
            .iter()
            .position(|c| c.get_column_id() == col_id);

        // Set the stringify function for the text encoding.
        let collation = if fts_col_idx.is_none() {
            inner_reader
                .get_schema()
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
            | Collation::Utf8Mb40900Bin
            | Collation::Latin1Bin => Box::new(|a| {
                std::str::from_utf8(a)
                    .map(|s| Cow::Borrowed(s))
                    .map_err(|e| Error::Other(e.to_string()))
            }),

            Collation::Binary => Box::new(|a| {
                decode::<EncodingBinary>(a).and_then(|decoded_bytes| {
                    String::from_utf8(decoded_bytes)
                        .map(Cow::Owned)
                        .map_err(|e| Error::Other(e.to_string()))
                })
            }),

            Collation::GbkBin | Collation::GbkChineseCi => Box::new(|a| {
                decode::<EncodingGbk>(a).and_then(|decoded_bytes| {
                    String::from_utf8(decoded_bytes)
                        .map(Cow::Owned)
                        .map_err(|e| Error::Other(e.to_string()))
                })
            }),

            Collation::Gb18030Bin | Collation::Gb18030ChineseCi => Box::new(|a| {
                decode::<EncodingGb18030>(a).and_then(|decoded_bytes| {
                    String::from_utf8(decoded_bytes)
                        .map(Cow::Owned)
                        .map_err(|e| Error::Other(e.to_string()))
                })
            }),
        };

        let brute_searcher =
            BruteScoredSearcher::new(query).map_err(|e| Error::Other(e.to_string()))?;

        Ok(Self {
            fts_col_idx,
            inner_reader,
            string_fn,
            brute_searcher,
            query: query.clone(),
            score_results: Vec::new(),
            score_buffer: Vec::new(),
            matched_buffer: Vec::new(),
        })
    }

    /// `read_with_score` handles the case where fts_type is
    /// `FtsQueryTypeWithScore`.
    async fn read_with_score(
        &mut self,
        block: &mut Block,
        limit: usize,
    ) -> crate::table::Result<(usize /* read_row */, bool /* drained */)> {
        // don't need to read score column. we will fill back the score column later.
        let mut score_col =
            if block.columns.last().unwrap().col_id() as i64 == VIRTUAL_SCORE_COLUMN_ID {
                block.columns.pop().unwrap()
            } else {
                let mut col = ColumnInfo::new();
                col.set_column_id(VIRTUAL_SCORE_COLUMN_ID);
                col.set_tp(FieldTypeTp::Float as i32);
                col.set_flag(FieldTypeFlag::NOT_NULL.bits() as i32);
                ColumnBuffer::new_from_col_info(&col)
            };

        // If fts_col_idx is None, it means that there is no fts column in the schema,
        // so need to add a column in block to read the original data. When adding the
        // fts column, it will be added to the last column.
        if self.fts_col_idx.is_none() {
            let fts_col_src = ColumnBuffer::new_from_col_info(
                self.inner_reader.get_schema().columns.last().unwrap(),
            );
            block.columns.push(fts_col_src);
        }
        let (total_read_row, drained) = self.inner_reader.try_read_block(block, limit).await?;

        // get fts column
        let fts_col = if self.fts_col_idx.is_none() {
            &block.columns[block.columns.len() - 1]
        } else {
            &block.columns[self.fts_col_idx.unwrap()]
        };

        self.brute_searcher.clear();
        // add the fts data to brute_searcher.
        for row in 0..total_read_row {
            if let Some(fts_data) = fts_col.get_value(row) {
                let fts_text = (self.string_fn)(fts_data)?;
                self.brute_searcher.add_document(&fts_text);
            } else {
                self.brute_searcher.add_null();
            }
        }

        // get score results.
        self.score_results.clear();
        self.brute_searcher
            .search(&mut self.score_results)
            .map_err(|e| Error::Other(e.to_string()))?;

        self.score_buffer.clear();
        self.score_buffer.resize(total_read_row, 0.0);
        for result in &self.score_results {
            if (result.doc_id as usize) < self.score_buffer.len() {
                self.score_buffer[result.doc_id as usize] = result.score;
            }
        }
        for row in 0..total_read_row {
            let score_f64 = self.score_buffer[row] as f64;
            score_col.push_value(&score_f64.to_le_bytes());
        }

        // When fts_col_idx is None, the last column of block.columns is the fts_col
        // which we added, and needs to be removed.
        if self.fts_col_idx.is_none() {
            block.columns.pop().unwrap();
        }
        block.columns.push(score_col);

        // Keep only rows that have matching scores
        let score_vec = &self.score_buffer;
        block.retain_rows(|row_idx| score_vec[row_idx] > 0.0);

        Ok((block.length(), drained))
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
        if self.fts_col_idx.is_none() {
            let fts_col_src = ColumnBuffer::new_from_col_info(
                self.inner_reader.get_schema().columns.last().unwrap(),
            );
            block.columns.push(fts_col_src);
        }
        let (total_read_row, drained) = self.inner_reader.try_read_block(block, limit).await?;

        let fts_col_pos = if let Some(idx) = self.fts_col_idx {
            idx
        } else {
            block.columns.len() - 1
        };
        let fts_col = &block.columns[fts_col_pos];

        self.brute_searcher.clear();
        for row in 0..total_read_row {
            if let Some(fts_data) = fts_col.get_value(row) {
                let fts_text = (self.string_fn)(fts_data)?;
                self.brute_searcher.add_document(&fts_text);
            } else {
                self.brute_searcher.add_null();
            }
        }

        self.score_results.clear();
        self.brute_searcher
            .search(&mut self.score_results)
            .map_err(|e| Error::Other(e.to_string()))?;

        self.matched_buffer.clear();
        self.matched_buffer.resize(total_read_row, false);
        for result in &self.score_results {
            if (result.doc_id as usize) < self.matched_buffer.len() {
                self.matched_buffer[result.doc_id as usize] = true;
            }
        }

        if self.fts_col_idx.is_none() {
            block.columns.pop().unwrap();
        }

        // Keep only rows that have matching scores
        let matched = &self.matched_buffer;
        block.retain_rows(|row_idx| matched[row_idx]);

        Ok((block.length(), drained))
    }
}

#[async_trait]
impl ColumnarFilterReader for FtsBruteForceReader {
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
        self.inner_reader.get_schema()
    }

    #[inline]
    async fn try_read_block(
        &mut self,
        block: &mut Block,
        limit: usize,
    ) -> crate::table::Result<(usize /* read_row */, bool /* drained */)> {
        if self.query.info().get_query_type() == tipb::FtsQueryType::FtsQueryTypeWithScore {
            self.read_with_score(block, limit).await
        } else {
            self.read_no_score(block, limit).await
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use clara_fts::test_util::{make_scored_query, make_unscored_query, PlainFtsQueryInfo};
    use tidb_query_datatype::FieldTypeTp;

    use super::*;
    use crate::table::{
        columnar::{
            ColumnarFile, ColumnarMergeReader, ColumnarMvccReader, ColumnarReader,
            ColumnarTableReader,
        },
        fts::{
            iter::{CommonPk, IntPk},
            test_util::{new_columnar, SchemaBuilder},
        },
        schema_file::Schema,
    };

    static NEXT_FILE_ID: AtomicU64 = AtomicU64::new(10_000);

    fn mvcc_reader_from_file(
        file: ColumnarFile,
        schema: &Schema,
        read_ts: u64,
    ) -> ColumnarMvccReader {
        let table_reader = ColumnarTableReader::new(&file, schema.clone(), None, None);
        let readers: Vec<Box<dyn ColumnarReader>> = vec![Box::new(table_reader)];
        let merge_reader = ColumnarMergeReader::new(schema.clone(), readers);
        ColumnarMvccReader::new(Box::new(merge_reader), schema, read_ts)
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
            .fts_score_column()
            .schema();
        let query = make_scored_query(&PlainFtsQueryInfo {
            query: "rust".to_string(),
            column_id: 7,
            index_id: 1,
            ..Default::default()
        });
        let inner_schema =
            FtsBruteForceReader::generate_inner_schema(&query_schema, &query).unwrap();
        let file_id = NEXT_FILE_ID.fetch_add(1, Ordering::Relaxed);
        let columnar_file = new_columnar(file_id, 50)
            .table::<IntPk>(&table_schema, |row| {
                row(1, 10, false, |append| {
                    append.datum(10i64);
                    append.datum("rust search");
                });
                row(2, 10, false, |append| {
                    append.datum(20i64);
                    append.datum("plain text");
                });
                row(3, 10, false, |append| {
                    append.datum(30i64);
                    append.datum("rust core");
                });
                row(4, 10, false, |append| {
                    append.datum(40i64);
                    append.null();
                });
                row(5, 10, false, |append| {
                    append.datum(50i64);
                    append.datum("rust compute");
                });
            })
            .finish_as_file();
        let mvcc_reader = mvcc_reader_from_file(columnar_file, &inner_schema, 50);
        let mut reader =
            FtsBruteForceReader::new(Box::new(mvcc_reader), &query_schema, &query).unwrap();
        reader
            .set_unbounded_handle_range()
            .await
            .expect("set_unbounded_handle_range");

        let mut block = Block::new(&query_schema);
        let (read, _drained) = reader.try_read_block(&mut block, 64).await.unwrap();
        assert_eq!(read, 3);
        assert_eq!(block.length(), 3);
        let handles: Vec<i64> = (0..block.length())
            .map(|i| block.handles.get_int_handle_value(i))
            .collect();
        assert_eq!(handles, vec![1, 3, 5]);
        let score_col = block.columns.last().unwrap();
        assert_eq!(score_col.col_id() as i64, VIRTUAL_SCORE_COLUMN_ID);
        for idx in 0..score_col.length() {
            let mut buf = [0u8; 8];
            buf.copy_from_slice(score_col.get_value(idx).unwrap());
            assert!(f64::from_le_bytes(buf) > 0.0);
        }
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
        let inner_schema =
            FtsBruteForceReader::generate_inner_schema(&query_schema, &query).unwrap();
        let file_id = NEXT_FILE_ID.fetch_add(1, Ordering::Relaxed);
        let columnar_file = new_columnar(file_id, 50)
            .table::<IntPk>(&table_schema, |row| {
                row(1, 10, false, |append| {
                    append.datum(10i64);
                    append.datum("rust search");
                });
                row(2, 10, false, |append| {
                    append.datum(20i64);
                    append.datum("plain text");
                });
                row(3, 10, false, |append| {
                    append.datum(30i64);
                    append.datum("rust core");
                });
                row(4, 10, false, |append| {
                    append.datum(40i64);
                    append.null();
                });
                row(5, 10, false, |append| {
                    append.datum(50i64);
                    append.datum("rust compute");
                });
            })
            .finish_as_file();
        let mvcc_reader = mvcc_reader_from_file(columnar_file, &inner_schema, 50);
        let mut reader =
            FtsBruteForceReader::new(Box::new(mvcc_reader), &query_schema, &query).unwrap();
        reader
            .set_unbounded_handle_range()
            .await
            .expect("set_unbounded_handle_range");

        let mut block = Block::new(&query_schema);
        let (read, _drained) = reader.try_read_block(&mut block, 64).await.unwrap();
        assert_eq!(read, 3);
        assert_eq!(block.length(), 3);
        assert!(
            block
                .columns
                .iter()
                .all(|col| col.col_id() as i64 != VIRTUAL_SCORE_COLUMN_ID)
        );
        let handles: Vec<i64> = (0..block.length())
            .map(|i| block.handles.get_int_handle_value(i))
            .collect();
        assert_eq!(handles, vec![1, 3, 5]);
        let texts: Vec<String> = (0..block.length())
            .map(|i| String::from_utf8(block.columns[1].get_value(i).unwrap().to_vec()).unwrap())
            .collect();
        assert_eq!(texts, vec!["rust search", "rust core", "rust compute"]);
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
            FtsBruteForceReader::generate_inner_schema(&query_schema, &query).unwrap();
        let file_id = NEXT_FILE_ID.fetch_add(1, Ordering::Relaxed);
        let columnar_file = new_columnar(file_id, 50)
            .table::<IntPk>(&table_schema, |row| {
                row(1, 10, false, |append| {
                    append.datum(10i64);
                    append.datum("rust search");
                });
                row(2, 10, false, |append| {
                    append.datum(20i64);
                    append.datum("plain text");
                });
                row(3, 10, false, |append| {
                    append.datum(30i64);
                    append.datum("rust core");
                });
            })
            .finish_as_file();
        let mvcc_reader = mvcc_reader_from_file(columnar_file, &inner_schema, 50);
        let mut reader =
            FtsBruteForceReader::new(Box::new(mvcc_reader), &query_schema, &query).unwrap();
        reader
            .set_unbounded_handle_range()
            .await
            .expect("set_unbounded_handle_range");

        let mut block = Block::new(&query_schema);
        let (read, _drained) = reader.try_read_block(&mut block, 64).await.unwrap();
        assert_eq!(read, 2);
        let handles: Vec<i64> = (0..block.length())
            .map(|i| block.handles.get_int_handle_value(i))
            .collect();
        assert_eq!(handles, vec![1, 3]);
        assert_eq!(block.columns.len(), 1);
        assert_eq!(block.columns[0].col_id(), 1);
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
            .fts_score_column()
            .schema();
        let query = make_scored_query(&PlainFtsQueryInfo {
            query: "rust".to_string(),
            column_id: 7,
            index_id: 1,
            ..Default::default()
        });
        let inner_schema =
            FtsBruteForceReader::generate_inner_schema(&query_schema, &query).unwrap();
        let file_id = NEXT_FILE_ID.fetch_add(1, Ordering::Relaxed);
        let columnar_file = new_columnar(file_id, 50)
            .table::<IntPk>(&table_schema, |row| {
                row(1, 10, false, |append| {
                    append.datum(10i64);
                    append.datum("rust search");
                });
                row(2, 10, false, |append| {
                    append.datum(20i64);
                    append.datum("plain text");
                });
                row(3, 10, false, |append| {
                    append.datum(30i64);
                    append.datum("rust core");
                });
            })
            .finish_as_file();
        let mvcc_reader = mvcc_reader_from_file(columnar_file, &inner_schema, 50);
        let mut reader =
            FtsBruteForceReader::new(Box::new(mvcc_reader), &query_schema, &query).unwrap();
        reader
            .set_unbounded_handle_range()
            .await
            .expect("set_unbounded_handle_range");

        let mut block = Block::new(&query_schema);
        let (read, _drained) = reader.try_read_block(&mut block, 64).await.unwrap();
        assert_eq!(read, 2);
        let handles: Vec<i64> = (0..block.length())
            .map(|i| block.handles.get_int_handle_value(i))
            .collect();
        assert_eq!(handles, vec![1, 3]);
        assert_eq!(block.columns.len(), 2);
        assert_eq!(block.columns[0].col_id(), 1);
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
            .fts_score_column()
            .schema();
        let query = make_scored_query(&PlainFtsQueryInfo {
            query: "nomatch".to_string(),
            column_id: 7,
            index_id: 1,
            ..Default::default()
        });
        let inner_schema =
            FtsBruteForceReader::generate_inner_schema(&query_schema, &query).unwrap();
        let file_id = NEXT_FILE_ID.fetch_add(1, Ordering::Relaxed);
        let columnar_file = new_columnar(file_id, 50)
            .table::<IntPk>(&table_schema, |row| {
                row(1, 10, false, |append| {
                    append.datum(10i64);
                    append.datum("rust search");
                });
                row(2, 10, false, |append| {
                    append.datum(20i64);
                    append.datum("plain text");
                });
                row(3, 10, false, |append| {
                    append.datum(30i64);
                    append.datum("rust core");
                });
                row(4, 10, false, |append| {
                    append.datum(40i64);
                    append.null();
                });
                row(5, 10, false, |append| {
                    append.datum(50i64);
                    append.datum("rust compute");
                });
            })
            .finish_as_file();
        let mvcc_reader = mvcc_reader_from_file(columnar_file, &inner_schema, 50);
        let mut reader =
            FtsBruteForceReader::new(Box::new(mvcc_reader), &query_schema, &query).unwrap();
        reader
            .set_unbounded_handle_range()
            .await
            .expect("set_unbounded_handle_range");

        let mut block = Block::new(&query_schema);
        let (read, _drained) = reader.try_read_block(&mut block, 64).await.unwrap();
        assert_eq!(read, 0);
        assert_eq!(block.length(), 0);
        let score_col = block.columns.last().unwrap();
        assert_eq!(score_col.col_id() as i64, VIRTUAL_SCORE_COLUMN_ID);
        assert_eq!(score_col.length(), 0);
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
        let inner_schema =
            FtsBruteForceReader::generate_inner_schema(&query_schema, &query).unwrap();
        let file_id = NEXT_FILE_ID.fetch_add(1, Ordering::Relaxed);
        let columnar_file = new_columnar(file_id, 50)
            .table::<IntPk>(&table_schema, |row| {
                row(1, 10, false, |append| {
                    append.datum(10i64);
                    append.datum("rust search");
                });
                row(2, 10, false, |append| {
                    append.datum(20i64);
                    append.datum("plain text");
                });
                row(3, 10, false, |append| {
                    append.datum(30i64);
                    append.datum("rust core");
                });
                row(4, 10, false, |append| {
                    append.datum(40i64);
                    append.null();
                });
                row(5, 10, false, |append| {
                    append.datum(50i64);
                    append.datum("rust compute");
                });
            })
            .finish_as_file();
        let mvcc_reader = mvcc_reader_from_file(columnar_file, &inner_schema, 50);
        let mut reader =
            FtsBruteForceReader::new(Box::new(mvcc_reader), &query_schema, &query).unwrap();

        reader
            .set_int_handle_range(2, Some(5))
            .await
            .expect("set_int_handle_range");

        let mut block = Block::new(&query_schema);
        let (read, _drained) = reader.try_read_block(&mut block, 64).await.unwrap();
        assert_eq!(read, 1);
        assert_eq!(block.length(), 1);
        let handle = block.handles.get_int_handle_value(0);
        assert_eq!(handle, 3);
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
        let inner_schema =
            FtsBruteForceReader::generate_inner_schema(&query_schema, &query).unwrap();
        let file_id = NEXT_FILE_ID.fetch_add(1, Ordering::Relaxed);
        let columnar_file = new_columnar(file_id, 50)
            .table::<CommonPk>(&table_schema, |row| {
                row(b"00000001", 10, false, |append| {
                    append.datum(11i64);
                    append.datum("rust alpha");
                });
                row(b"00000002", 10, false, |append| {
                    append.datum(12i64);
                    append.datum("delta");
                });
                row(b"00000003", 10, false, |append| {
                    append.datum(13i64);
                    append.datum("rust mid");
                });
                row(b"00000004", 10, false, |append| {
                    append.datum(14i64);
                    append.null();
                });
                row(b"00000005", 10, false, |append| {
                    append.datum(15i64);
                    append.datum("rust omega");
                });
            })
            .finish_as_file();
        let mvcc_reader = mvcc_reader_from_file(columnar_file, &inner_schema, 50);
        let mut reader =
            FtsBruteForceReader::new(Box::new(mvcc_reader), &query_schema, &query).unwrap();

        reader
            .set_handle_range(b"00000002", b"00000005")
            .await
            .expect("set_handle_range");

        let mut block = Block::new(&query_schema);
        let (read, _drained) = reader.try_read_block(&mut block, 64).await.unwrap();
        assert_eq!(read, 1);
        assert_eq!(block.length(), 1);
        let handle_bytes = block.handles.get_not_null_value(0);
        assert_eq!(handle_bytes, b"00000003");
    }
}
