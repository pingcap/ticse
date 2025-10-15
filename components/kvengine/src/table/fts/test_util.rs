// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use kvenginepb::fts::FullTextIndexDef;
use tantivy::schema::Field;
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
    fts::{
        DedicatedFileFooter, PackedFileFooter, FTS_DEDICATED_FILE_FOOTER_SIZE,
        FTS_PACKED_FILE_FOOTER_SIZE,
    },
    schema_file::{Schema, SchemaBuf},
};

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

/// Helper utility to generate TiDB Key and Values for a Table.
/// Note: This utility purely generates a user key and value:
/// - Key contains the namespace prefix.
/// - Key does NOT contain version.
pub struct TiDbTableEncoder<PK: PkKind> {
    keyspace_id: u32,
    table_id: i64,
    column_ids: Vec<u64>,
    _marker: std::marker::PhantomData<PK>,
}

impl<PK: PkKind> TiDbTableEncoder<PK> {
    pub fn new(keyspace_id: u32, table_id: i64, column_ids: impl IntoIterator<Item = u64>) -> Self {
        TiDbTableEncoder {
            keyspace_id,
            table_id,
            column_ids: column_ids.into_iter().collect(),
            _marker: std::marker::PhantomData,
        }
    }

    pub fn key(&self, handle: PK) -> Vec<u8> {
        let mut key = api_version::ApiV2::get_txn_keyspace_prefix(self.keyspace_id);
        let row_key = PK::encode_row_key(handle, self.table_id);
        key.extend_from_slice(&row_key);
        key
    }

    pub fn value(&self, values: impl IntoIterator<Item = ScalarValue>) -> Vec<u8> {
        let value_elements: Vec<_> = values
            .into_iter()
            .enumerate()
            .map(|(i, v)| {
                let column_id = self.column_ids[i];
                Column::new(column_id as i64, v)
            })
            .collect();
        let mut value = Vec::new();
        value
            .write_row(&mut EvalContext::default(), value_elements)
            .unwrap();
        value
    }
}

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
pub struct SchemaBuilder<PK: PkKind> {
    table_id: i64,
    columns: Vec<(u64, FieldTypeTp)>,
    fts_idx: Vec<FullTextIndexDef>,
    _marker: std::marker::PhantomData<PK>,
}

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
