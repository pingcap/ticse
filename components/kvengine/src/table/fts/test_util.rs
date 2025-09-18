// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use bytes::Bytes;
use kvenginepb::fts::FullTextIndexDef;
use tidb_query_datatype::{
    codec::{
        data_type::ScalarValue,
        row::v2::encoder_for_test::{Column, RowEncoder},
        table,
    },
    expr::EvalContext,
    FieldTypeTp,
};
use tipb::ColumnInfo;

use crate::table::{
    file,
    file::InMemFile,
    fts::{
        DedicatedFileFooter, PackedFileFooter, FTS_DEDICATED_FILE_FOOTER_SIZE,
        FTS_PACKED_FILE_FOOTER_SIZE,
    },
    schema_file::{build_schema_file, Schema, SchemaBuf, SchemaFile},
    sstable::SsTable,
    InnerKey, Value,
};

use tantivy::{
    tokenizer::TokenizerManager,
    schema::{Field, FAST},
};
use anyhow::{bail, Result};
use clara_fts::MergedFileFromDirectory;

pub fn get_packed_file_metadata_offset(file_content: &[u8]) -> u64 {
    assert!(file_content.len() >= FTS_PACKED_FILE_FOOTER_SIZE);
    let footer = PackedFileFooter::unmarshal(
        &file_content[file_content.len() - FTS_PACKED_FILE_FOOTER_SIZE..],
    )
    .unwrap();
    footer.metadata_offset()
}

pub fn get_dedicated_file_meta_offset(file_content: &[u8]) -> u64 {
    assert!(file_content.len() >= FTS_DEDICATED_FILE_FOOTER_SIZE);
    let footer = DedicatedFileFooter::unmarshal(
        &file_content[file_content.len() - FTS_DEDICATED_FILE_FOOTER_SIZE..],
    )
    .unwrap();
    footer.metadata_offset()
}

/// Helper utility to generate TiDB Key and Values for a Table
#[allow(unused)]
pub struct TiDbTableBuilder<PK: PkKind> {
    table_id: i64,
    column_ids: Vec<u64>,
    rows: Vec<(
        Vec<u8>, // key
        Vec<u8>, // value
        u64,     // version
    )>,
    _marker: std::marker::PhantomData<PK>,
}

#[allow(unused)]
impl<PK: PkKind> TiDbTableBuilder<PK> {
    pub fn new(table_id: i64, column_ids: impl IntoIterator<Item = u64>) -> Self {
        TiDbTableBuilder {
            table_id,
            column_ids: column_ids.into_iter().collect(),
            rows: Vec::new(),
            _marker: std::marker::PhantomData,
        }
    }

    pub fn row(
        mut self,
        handle: PK,
        version: u64,
        values: impl IntoIterator<Item = ScalarValue>,
    ) -> Self {
        let key = PK::encode_row_key(handle, self.table_id);
        let mut value = Vec::new();
        let value_elements: Vec<_> = values
            .into_iter()
            .enumerate()
            .map(|(i, v)| {
                let column_id = self.column_ids[i];
                Column::new(column_id as i64, v)
            })
            .collect();
        value
            .write_row(&mut EvalContext::default(), value_elements)
            .unwrap();
        self.rows.push((key, value, version));
        self
    }

    pub fn sst(self) -> SsTable {
        use std::sync::atomic::Ordering;

        use crate::table::sstable::test_util as sst_test_util;

        let sst_fid = sst_test_util::TEST_ID_ALLOC.fetch_add(1, Ordering::Relaxed) + 1;
        let mut sst_builder = sst_test_util::new_table_builder_for_test(sst_fid);
        let meta = 0u8;

        for (k, v, version) in self.rows {
            let value_buf = Value::encode_buf(meta, &[0], version, v.as_slice());
            let value = &mut Value::decode(value_buf.as_slice());
            sst_builder.add(InnerKey::from_inner_buf(k.as_slice()), value, None);
        }

        let mut buf = Vec::with_capacity(sst_builder.estimated_size());
        sst_builder.finish(0, &mut buf);
        let sst_file = file::InMemFile::new(sst_fid, buf.into());
        SsTable::new(Arc::new(sst_file), sst_test_util::new_test_cache(), None).unwrap()
    }
}

#[allow(unused)]
pub trait PkKind {
    fn encode_row_key(self, table_id: i64) -> Vec<u8>;

    fn column_info() -> ColumnInfo;
}

impl PkKind for i64 {
    fn encode_row_key(self, table_id: i64) -> Vec<u8> {
        table::encode_row_key(table_id, self)
    }

    fn column_info() -> ColumnInfo {
        crate::table::columnar::new_int_handle_column_info()
    }
}

impl PkKind for &[u8] {
    fn encode_row_key(self, table_id: i64) -> Vec<u8> {
        table::encode_common_handle_row_key(table_id, self)
    }

    fn column_info() -> ColumnInfo {
        crate::table::columnar::new_common_handle_column_info()
    }
}

/// Helper utility to generate a SchemaFile schema.
#[allow(unused)]
pub struct SchemaBuilder<PK: PkKind> {
    table_id: i64,
    columns: Vec<(u64, FieldTypeTp)>,
    fts_idx: Vec<FullTextIndexDef>,
    _marker: std::marker::PhantomData<PK>,
}

#[allow(unused)]
impl<PK: PkKind> SchemaBuilder<PK> {
    pub fn new(table_id: i64) -> Self {
        SchemaBuilder {
            table_id,
            columns: Vec::new(),
            fts_idx: Vec::new(),
            _marker: std::marker::PhantomData,
        }
    }

    pub fn column(mut self, column_id: u64, tp: FieldTypeTp) -> Self {
        self.columns.push((column_id, tp));
        self
    }

    pub fn fts_index(mut self, def: FullTextIndexDef) -> Self {
        self.fts_idx.push(def);
        self
    }

    pub fn schema(self) -> Schema {
        let handle_column = PK::column_info();
        let version_column = crate::table::columnar::new_version_column_info();

        let columns: Vec<_> = self
            .columns
            .into_iter()
            .map(|(id, tp)| {
                let mut col = ColumnInfo::new();
                col.set_column_id(id as i64);
                col.set_tp(tp as i32);
                col
            })
            .collect();

        Schema::new(SchemaBuf::new(
            self.table_id,
            handle_column,
            version_column,
            columns,
            vec![],
            0,
            vec![],
            self.fts_idx,
            Default::default(),
            None, // partitions
        ))
    }
}

/// Helper utility to generate a SchemaFile.
#[allow(unused)]
pub struct SchemaFileBuilder {
    schemas: Vec<Schema>,
}

#[allow(unused)]
impl SchemaFileBuilder {
    pub fn new() -> Self {
        SchemaFileBuilder {
            schemas: Vec::new(),
        }
    }

    pub fn table<PK: PkKind>(
        mut self,
        table_id: i64,
        f: impl FnOnce(SchemaBuilder<PK>) -> SchemaBuilder<PK>,
    ) -> Self {
        let schema = f(SchemaBuilder::new(table_id)).schema();
        self.schemas.push(schema);
        self
    }

    pub fn build(self) -> SchemaFile {
        SchemaFile::open(Arc::new(InMemFile::new(
            1,
            Bytes::from(build_schema_file(1, 10, self.schemas, 0)),
        )))
        .unwrap()
    }
}

pub fn get_tokenizers() -> TokenizerManager {
    let manager = TokenizerManager::new();
    manager.register("STANDARD_V1", clara_fts::standard_v1());
    manager.register("MULTILINGUAL_V1", clara_fts::multilingual_v1());
    manager.register("default", tantivy::tokenizer::RawTokenizer::default()); // used by "pk_dummy" Field
    manager
}

pub struct TantivyIndexWriter {
    index_writer: tantivy::SingleSegmentIndexWriter,
    field_pk: Field,
    field_body: Field,
}

impl TantivyIndexWriter {
    pub fn new(
        tokenizer_name: &str,
        dir: Box<dyn tantivy::Directory>,
        is_common: bool,
    ) -> Result<Self> {
        let mut schema_builder = tantivy::schema::Schema::builder();
        let field_pk = if !is_common {
            schema_builder.add_i64_field("pk_dummy", FAST)
        } else {
            schema_builder.add_bytes_field("pk_dummy", FAST)
        };
        let field_body = schema_builder.add_text_field(
            "body",
            tantivy::schema::TextOptions::default().set_indexing_options(
                tantivy::schema::TextFieldIndexing::default()
                    .set_tokenizer(tokenizer_name)
                    .set_fieldnorms(true)
                    .set_index_option(tantivy::schema::IndexRecordOption::WithFreqsAndPositions),
            ),
        );
        let schema = schema_builder.build();

        let tokenizer = get_tokenizers();
        let index_writer = tantivy::IndexBuilder::new()
            .tokenizers(tokenizer)
            .schema(schema)
            .single_segment_index_writer(dir, 32_000_000_000)?;
        Ok(Self {
            index_writer,
            field_pk,
            field_body,
        })
    }

    pub fn add_document(&mut self, pk: i64, body: &str) -> Result<()> {
        self.index_writer
            .add_document(tantivy::doc!( self.field_pk => pk, self.field_body => body ))?;
        Ok(())
    }

    pub fn add_common_document(&mut self, pk: &[u8], body: &str) -> Result<()> {
        self.index_writer
            .add_document(tantivy::doc!( self.field_pk => pk, self.field_body => body ))?;
        Ok(())
    }

    pub fn add_null(&mut self) -> Result<()> {
        self.index_writer.add_document(tantivy::doc!())?;
        Ok(())
    }

    pub fn finalize(self) -> Result<tantivy::Index> {
        Ok(self.index_writer.finalize()?)
    }
}

pub struct IndexWriterInMemory {
    merging_directory: Option<clara_fts::MergedFileFromRamDirectory>,
    internal_writer: Option<TantivyIndexWriter>,
}

impl IndexWriterInMemory {
    /// Creates a new `IndexWriterInMemory` for in-memory index. The index will
    /// be stored in memory and will not be persisted to disk.
    pub fn new(tokenizer_name: &str, is_common: bool) -> Result<Self> {
        let merging_dir = clara_fts::MergedFileFromRamDirectory::new();
        let dir = merging_dir.directory().box_clone();
        Ok(Self {
            merging_directory: Some(merging_dir),
            internal_writer: Some(TantivyIndexWriter::new(tokenizer_name, dir, is_common)?),
        })
    }

    /// Adds a document to the index.
    /// The first document will have ID = 0, the second will have ID = 1, and so
    /// on. Parameters use simple primitive types for FFI compatibility.
    pub fn add_document(&mut self, pk: i64, body: &str) -> Result<()> {
        if self.internal_writer.is_none() {
            bail!("IndexWriterInMemory is already finalized");
        }
        self.internal_writer
            .as_mut()
            .unwrap()
            .add_document(pk, body)
    }

    pub fn add_common_document(&mut self, pk: &[u8], body: &str) -> Result<()> {
        if self.internal_writer.is_none() {
            bail!("IndexWriterInMemory is already finalized");
        }
        self.internal_writer
            .as_mut()
            .unwrap()
            .add_common_document(pk, body)
    }

    /// Adds a null document to the index, which will also occupy an ID.
    #[allow(dead_code)]
    pub fn add_null(&mut self) -> Result<()> {
        if self.internal_writer.is_none() {
            bail!("IndexWriterInMemory is already finalized");
        }
        self.internal_writer.as_mut().unwrap().add_null()
    }

    /// Finalizes the index. If this function is not called before drop, the
    /// index will be discarded and index file will not be actually created.
    pub fn finalize(&mut self) -> Result<Vec<u8>> {
        if self.internal_writer.is_none() || self.merging_directory.is_none() {
            bail!("IndexWriterInMemory is already finalized");
        }

        self.internal_writer.take().unwrap().finalize()?;

        // Merge directory into a single file.
        let buffer = self
            .merging_directory
            .take()
            .unwrap()
            .merge_files_to_buffer()?;

        Ok(buffer)
    }
}

impl Drop for IndexWriterInMemory {
    fn drop(&mut self) {
        // Ensure internal_writer is dropped before merging_directory.
        // Merging directory will take care of cleaning up.
        drop(self.internal_writer.take());
        drop(self.merging_directory.take());
    }
}

// Unit tests are placed in index_reader.rs
