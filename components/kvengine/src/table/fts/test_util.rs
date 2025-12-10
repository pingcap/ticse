// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{io::Cursor, sync::Arc};

use bytes::Bytes;
use clara_fts::index_for_test;
use kvenginepb::fts::FullTextIndexDef;
use tidb_query_datatype::{FieldTypeAccessor, FieldTypeFlag, FieldTypeTp};
use tipb::ColumnInfo;

use crate::table::{
    columnar::{
        Block, ColumnarFile, ColumnarFileBuilder, ColumnarMetaCache, ColumnarTableBuildOptions,
        ColumnarTableBuilder,
    },
    file::{File, InMemFile},
    fts::{
        dedicated_file::{DedicatedFileBuilder, DedicatedFileBuilderOptions, EDedicatedFile},
        iter::{CommonPk, IntPk, PkType},
        packed_file::{PackedFile, PackedFileBuilder, PackedFileBuilderOptions},
        reader::VIRTUAL_SCORE_COLUMN_ID,
        FtsCache,
    },
    schema_file::{build_schema_file, Schema, SchemaBuf, SchemaFile},
};

/// Helper utility to generate a SchemaFile schema.
pub struct SchemaBuilder<Pk: PkType> {
    table_id: i64,
    columns: Vec<ColumnInfo>,
    fts_idx: Vec<FullTextIndexDef>,
    _marker: std::marker::PhantomData<Pk>,
}

impl<Pk: PkType> SchemaBuilder<Pk> {
    pub fn new(table_id: i64) -> Self {
        Self {
            table_id,
            columns: Vec::new(),
            fts_idx: Vec::new(),
            _marker: std::marker::PhantomData,
        }
    }

    pub fn column(mut self, column_id: u64, tp: FieldTypeTp) -> Self {
        let mut col = ColumnInfo::new();
        col.set_column_id(column_id as i64);
        col.set_tp(tp as i32);
        self.columns.push(col);
        self
    }

    pub fn fts_score_column(mut self) -> Self {
        let mut col = ColumnInfo::new();
        col.set_column_id(VIRTUAL_SCORE_COLUMN_ID);
        col.set_tp(FieldTypeTp::Float as i32);
        col.set_flag(FieldTypeFlag::NOT_NULL.bits() as i32);
        self.columns.push(col);
        self
    }

    pub fn fts_index(mut self, def: FullTextIndexDef) -> Self {
        self.fts_idx.push(def);
        self
    }

    pub fn schema(self) -> Schema {
        let handle_column = if Pk::IS_INT {
            crate::table::columnar::new_int_handle_column_info()
        } else {
            crate::table::columnar::new_common_handle_column_info()
        };
        let version_column = crate::table::columnar::new_version_column_info();

        Schema::new(SchemaBuf::new(
            self.table_id,
            handle_column,
            version_column,
            self.columns,
            vec![],
            0,
            vec![],
            self.fts_idx,
            Default::default(),
            None, // partitions
        ))
    }
}

/// Helper to build a SchemaFile from a list of referenced schemas for tests.
pub fn new_schema_file(schemas: &[&Schema]) -> SchemaFile {
    let keyspace_id = 1u32;
    let schema_version = 10i64;
    let schema_vec: Vec<Schema> = schemas.iter().map(|s| (*s).clone()).collect();
    let data = build_schema_file(keyspace_id, schema_version, schema_vec, 0);
    let raw = Arc::new(InMemFile::new(9999, Bytes::from(data)));
    SchemaFile::open(raw).unwrap()
}

pub struct Doc<Pk: PkType> {
    pub pk: Pk::T<'static>,
    pub version: u64,
    pub deleted: bool,
    pub text: String,
}

impl<Pk: PkType> Clone for Doc<Pk> {
    fn clone(&self) -> Self {
        Self {
            pk: self.pk,
            version: self.version,
            deleted: self.deleted,
            text: self.text.clone(),
        }
    }
}

pub fn doc(pk: i64, version: u64, deleted: bool, text: impl Into<String>) -> Doc<IntPk> {
    Doc {
        pk,
        version,
        deleted,
        text: text.into(),
    }
}

pub fn doc_common(
    pk: &'static [u8],
    version: u64,
    deleted: bool,
    text: impl Into<String>,
) -> Doc<CommonPk> {
    Doc {
        pk,
        version,
        deleted,
        text: text.into(),
    }
}

struct Lp {
    table_id: i64,
    index_id: i64,
    docs: DocSet,
}

enum DocSet {
    Int(Vec<Doc<IntPk>>),
    Common(Vec<Doc<CommonPk>>),
}

impl DocSet {
    fn is_int(&self) -> bool {
        matches!(self, DocSet::Int(_))
    }

    fn texts(&self) -> Vec<&str> {
        match self {
            DocSet::Int(docs) => docs.iter().map(|doc| doc.text.as_str()).collect(),
            DocSet::Common(docs) => docs.iter().map(|doc| doc.text.as_str()).collect(),
        }
    }
}

impl From<Vec<Doc<IntPk>>> for DocSet {
    fn from(docs: Vec<Doc<IntPk>>) -> Self {
        DocSet::Int(docs)
    }
}

impl From<Vec<Doc<CommonPk>>> for DocSet {
    fn from(docs: Vec<Doc<CommonPk>>) -> Self {
        DocSet::Common(docs)
    }
}

pub fn new_packed(file_id: u64, snap_version: u64) -> TestPackedFileBuilder {
    TestPackedFileBuilder {
        file_id,
        snap_version,
        lps: Vec::new(),
    }
}

pub struct TestPackedFileBuilder {
    file_id: u64,
    snap_version: u64,
    lps: Vec<Lp>,
}

impl TestPackedFileBuilder {
    #[allow(private_bounds)]
    pub fn lp_with_docs(mut self, table_id: i64, index_id: i64, docs: impl Into<DocSet>) -> Self {
        self.push_lp(table_id, index_id, docs.into());
        self
    }

    pub fn lp<S>(
        mut self,
        table_id: i64,
        index_id: i64,
        fill: impl FnOnce(&mut dyn FnMut(i64, u64, bool, S)),
    ) -> Self
    where
        S: Into<String>,
    {
        let mut docs = Vec::new();
        {
            let mut push = |pk, version, deleted, text| {
                docs.push(doc(pk, version, deleted, text));
            };
            fill(&mut push);
        }
        self.push_lp(table_id, index_id, DocSet::Int(docs));
        self
    }

    pub fn lp_common<S>(
        mut self,
        table_id: i64,
        index_id: i64,
        fill: impl FnOnce(&mut dyn FnMut(&'static str, u64, bool, S)),
    ) -> Self
    where
        S: Into<String>,
    {
        let mut docs = Vec::new();
        {
            let mut push = |pk: &'static str, version, deleted, text| {
                docs.push(doc_common(pk.as_bytes(), version, deleted, text));
            };
            fill(&mut push);
        }
        self.push_lp(table_id, index_id, DocSet::Common(docs));
        self
    }

    fn push_lp(&mut self, table_id: i64, index_id: i64, docs: DocSet) {
        self.lps.push(Lp {
            table_id,
            index_id,
            docs,
        });
    }

    fn into_bytes(self) -> (Bytes, u64) {
        let TestPackedFileBuilder {
            file_id,
            snap_version,
            lps,
        } = self;
        let mut buffer = Vec::new();
        {
            let mut builder = PackedFileBuilder::new(
                Cursor::new(&mut buffer),
                PackedFileBuilderOptions::default(),
            );
            for lp in &lps {
                let key = crate::table::fts::compact::lp_key(lp.table_id, lp.index_id);
                builder
                    .start_lp(lp.table_id, lp.index_id, lp.docs.is_int(), &key)
                    .unwrap();
                match &lp.docs {
                    DocSet::Int(docs) => {
                        for doc in docs {
                            builder
                                .add_pk_int(doc.pk, doc.version, doc.deleted)
                                .unwrap();
                        }
                    }
                    DocSet::Common(docs) => {
                        for doc in docs {
                            builder
                                .add_pk_common(doc.pk, doc.version, doc.deleted)
                                .unwrap();
                        }
                    }
                }
                let texts = lp.docs.texts();
                let dir = index_for_test(&texts).unwrap().finalize_as_dir().unwrap();
                builder.finish_lp(&dir).unwrap();
            }
            builder.finish(snap_version).unwrap();
        }
        (Bytes::from(buffer), file_id)
    }

    pub fn finish_as_bytes(self) -> Bytes {
        self.into_bytes().0
    }

    pub fn finish_as_file(self) -> PackedFile {
        let (bytes, file_id) = self.into_bytes();
        PackedFile::new(
            Arc::new(InMemFile::new(file_id, bytes)),
            FtsCache::disabled(),
        )
        .unwrap()
    }
}

pub fn new_ded(file_id: u64) -> TestDedicatedFileBuilder {
    TestDedicatedFileBuilder { file_id, lp: None }
}

pub struct TestDedicatedFileBuilder {
    file_id: u64,
    lp: Option<Lp>,
}

impl TestDedicatedFileBuilder {
    #[allow(private_bounds)]
    pub fn lp_with_docs(mut self, table_id: i64, index_id: i64, docs: impl Into<DocSet>) -> Self {
        self.set_lp(table_id, index_id, docs.into());
        self
    }

    pub fn lp<S>(
        mut self,
        table_id: i64,
        index_id: i64,
        fill: impl FnOnce(&mut dyn FnMut(i64, u64, bool, S)),
    ) -> Self
    where
        S: Into<String>,
    {
        let mut docs = Vec::new();
        {
            let mut push = |pk, version, deleted, text| {
                docs.push(doc(pk, version, deleted, text));
            };
            fill(&mut push);
        }
        self.set_lp(table_id, index_id, DocSet::Int(docs));
        self
    }

    fn set_lp(&mut self, table_id: i64, index_id: i64, docs: DocSet) {
        if self.lp.is_some() {
            panic!("Dedicated files only support a single LP in tests");
        }
        self.lp = Some(Lp {
            table_id,
            index_id,
            docs,
        });
    }

    fn into_bytes(self) -> (Bytes, u64) {
        let TestDedicatedFileBuilder { file_id, lp } = self;
        let lp = lp.expect("Dedicated file must contain exactly one LP");
        let mut buffer = Vec::new();

        fn inner<Pk: PkType>(buffer: &mut Vec<u8>, lp: &Lp, docs: &Vec<Doc<Pk>>) {
            let mut builder: DedicatedFileBuilder<_, Pk> = DedicatedFileBuilder::new(
                Cursor::new(buffer),
                DedicatedFileBuilderOptions::default(),
                lp.table_id,
                lp.index_id,
                &crate::table::fts::compact::lp_key(lp.table_id, lp.index_id),
            )
            .unwrap();
            for doc in docs {
                builder.add_pk(doc.pk, doc.version, doc.deleted).unwrap();
            }
            let texts = lp.docs.texts();
            let dir = index_for_test(&texts).unwrap().finalize_as_dir().unwrap();
            builder.finish(&dir).unwrap();
        }

        match &lp.docs {
            DocSet::Int(docs) => {
                inner::<IntPk>(&mut buffer, &lp, docs);
            }
            DocSet::Common(docs) => {
                inner::<CommonPk>(&mut buffer, &lp, docs);
            }
        }
        (Bytes::from(buffer), file_id)
    }

    pub fn finish_as_bytes(self) -> Bytes {
        self.into_bytes().0
    }

    pub fn finish_as_file(self) -> EDedicatedFile {
        let (bytes, file_id) = self.into_bytes();
        EDedicatedFile::new(
            Arc::new(InMemFile::new(file_id, bytes)),
            FtsCache::disabled(),
        )
        .unwrap()
    }
}

pub fn new_columnar(file_id: u64, snap_version: u64) -> TestColumnarFileBuilder {
    TestColumnarFileBuilder {
        file_id,
        snap_version,
        tables: Vec::new(),
    }
}

pub struct TestColumnarFileBuilder {
    file_id: u64,
    snap_version: u64,
    tables: Vec<TestColumnarTable>,
}

struct TestColumnarTable {
    schema: Schema,
    rows: Vec<TestColumnarRowCommon>,
}

struct TestColumnarRowCommon {
    pk: Vec<u8>,
    version: u64,
    deleted: bool,
    values: Vec<ColumnarValue>,
}

struct ColumnarValue {
    data: Vec<u8>,
    is_null: bool,
}

impl TestColumnarFileBuilder {
    pub fn table<Pk: PkType>(
        mut self,
        schema: &Schema,
        rows: impl FnOnce(&mut TestColumnarTableDataAppender<Pk>),
    ) -> Self {
        let mut builder = TestColumnarTableDataAppender::<Pk> {
            schema: schema.clone(),
            rows: Vec::new(),
            _marker: std::marker::PhantomData,
        };
        rows(&mut builder);
        self.tables.push(TestColumnarTable {
            schema: schema.clone(),
            rows: builder.rows,
        });
        self
    }

    fn into_bytes(self) -> (Bytes, u64) {
        let TestColumnarFileBuilder {
            file_id,
            snap_version,
            tables,
        } = self;
        let mut file_builder = ColumnarFileBuilder::new(file_id, Some(snap_version.into()), None);
        for table in tables {
            let mut block = Block::new(&table.schema);
            for row in &table.rows {
                block.handles.push_value(&row.pk);
                block.versions.push_version(row.version, row.deleted);
                for (column, value) in block.columns.iter_mut().zip(row.values.iter()) {
                    if value.is_null {
                        column.push_null();
                    } else {
                        column.push_value(&value.data);
                    }
                }
            }
            if block.length() == 0 {
                continue;
            }
            let mut table_builder = ColumnarTableBuilder::new(
                table.schema.clone(),
                ColumnarTableBuildOptions::default(),
                None,
                file_id,
                0,
            );
            let mut offset = 0;
            while offset < block.length() {
                offset = table_builder.append_block(&block, offset);
            }
            file_builder.add_table(table_builder);
        }
        let (file_data, _) = file_builder.build();
        (Bytes::from(file_data), file_id)
    }

    pub fn finish_as_bytes(self) -> Bytes {
        self.into_bytes().0
    }

    pub fn finish_as_file(self) -> ColumnarFile {
        let (bytes, file_id) = self.into_bytes();
        let file: Arc<dyn File> = Arc::new(InMemFile::new(file_id, bytes));
        ColumnarFile::open(file, None, ColumnarMetaCache::default()).unwrap()
    }
}

pub struct TestColumnarTableDataAppender<Pk: PkType> {
    schema: Schema,
    rows: Vec<TestColumnarRowCommon>,
    _marker: std::marker::PhantomData<Pk>,
}

impl<Pk: PkType, F: FnOnce(&mut TestColumnarTableRowAppender)>
    std::ops::FnOnce<(Pk::T<'static>, u64, bool, F)> for TestColumnarTableDataAppender<Pk>
{
    type Output = ();

    extern "rust-call" fn call_once(
        mut self,
        args: (Pk::T<'static>, u64, bool, F),
    ) -> Self::Output {
        let (pk, version, deleted, fill) = args;
        self.fn_call(pk, version, deleted, fill);
    }
}

impl<Pk: PkType, F: FnOnce(&mut TestColumnarTableRowAppender)>
    std::ops::FnMut<(Pk::T<'static>, u64, bool, F)> for TestColumnarTableDataAppender<Pk>
{
    extern "rust-call" fn call_mut(
        &mut self,
        args: (Pk::T<'static>, u64, bool, F),
    ) -> Self::Output {
        let (pk, version, deleted, fill) = args;
        self.fn_call(pk, version, deleted, fill);
    }
}

impl<Pk: PkType> TestColumnarTableDataAppender<Pk> {
    fn fn_call(
        &mut self,
        pk: Pk::T<'static>,
        version: u64,
        deleted: bool,
        datums: impl FnOnce(&mut TestColumnarTableRowAppender),
    ) {
        let mut row_builder = TestColumnarTableRowAppender {
            schema: self.schema.clone(),
            values: Vec::new(),
        };
        datums(&mut row_builder);
        if row_builder.values.len() != self.schema.columns.len() {
            panic!(
                "expected {} column values according to schema, got {}",
                self.schema.columns.len(),
                row_builder.values.len()
            );
        }

        let pk_bytes = if std::any::TypeId::of::<Pk>() == std::any::TypeId::of::<IntPk>() {
            debug_assert_eq!(
                std::any::TypeId::of::<Pk::T<'_>>(),
                std::any::TypeId::of::<i64>()
            );
            let pk_val = unsafe { *(&pk as *const Pk::T<'_> as *const i64) };
            pk_val.to_le_bytes().to_vec()
        } else if std::any::TypeId::of::<Pk>() == std::any::TypeId::of::<CommonPk>() {
            debug_assert_eq!(
                std::any::TypeId::of::<Pk::T<'_>>(),
                std::any::TypeId::of::<&[u8]>()
            );
            let pk_val = unsafe { *(&pk as *const Pk::T<'_> as *const &[u8]) };
            pk_val.to_vec()
        } else {
            panic!("Unsupported Pk type");
        };

        self.rows.push(TestColumnarRowCommon {
            pk: pk_bytes,
            version,
            deleted,
            values: row_builder.values,
        });
    }
}

pub struct TestColumnarTableRowAppender {
    schema: Schema,
    values: Vec<ColumnarValue>,
}

impl TestColumnarTableRowAppender {
    pub fn datum(&mut self, d: impl TestColumnarDatum) {
        let col_pos = self.values.len();
        if col_pos >= self.schema.columns.len() {
            panic!(
                "too many column values supplied: expected {} according to schema",
                self.schema.columns.len()
            );
        }
        let field_type = self.schema.columns[col_pos].as_accessor().tp();
        let is_unsigned = self.schema.columns[col_pos]
            .as_accessor()
            .flag()
            .contains(FieldTypeFlag::UNSIGNED);
        let data = d.materialize(field_type, is_unsigned);
        self.values.push(ColumnarValue {
            data,
            is_null: false,
        });
    }

    pub fn null(&mut self) {
        let col_pos = self.values.len();
        if col_pos >= self.schema.columns.len() {
            panic!(
                "too many column values supplied: expected {} according to schema",
                self.schema.columns.len()
            );
        }
        self.values.push(ColumnarValue {
            data: Vec::new(),
            is_null: true,
        });
    }
}

pub trait TestColumnarDatum {
    fn materialize(&self, field_type: FieldTypeTp, is_unsigned: bool) -> Vec<u8>;
}

impl TestColumnarDatum for i64 {
    fn materialize(&self, field_type: FieldTypeTp, is_unsigned: bool) -> Vec<u8> {
        match field_type {
            FieldTypeTp::Tiny
            | FieldTypeTp::Short
            | FieldTypeTp::Int24
            | FieldTypeTp::Long
            | FieldTypeTp::LongLong
            | FieldTypeTp::Duration
            | FieldTypeTp::Year => {
                if is_unsigned {
                    if *self < 0 {
                        panic!("negative value for unsigned column");
                    }
                    (*self as u64).to_le_bytes().to_vec()
                } else {
                    self.to_le_bytes().to_vec()
                }
            }
            FieldTypeTp::Timestamp
            | FieldTypeTp::DateTime
            | FieldTypeTp::Date
            | FieldTypeTp::NewDate
            | FieldTypeTp::Bit
            | FieldTypeTp::Enum => {
                if *self < 0 {
                    panic!("negative value for unsigned-compatible column");
                }
                (*self as u64).to_le_bytes().to_vec()
            }
            _ => panic!("unsupported field type {:?} for i64 datum", field_type),
        }
    }
}

impl TestColumnarDatum for u64 {
    fn materialize(&self, field_type: FieldTypeTp, _is_unsigned: bool) -> Vec<u8> {
        match field_type {
            FieldTypeTp::Tiny
            | FieldTypeTp::Short
            | FieldTypeTp::Int24
            | FieldTypeTp::Long
            | FieldTypeTp::LongLong
            | FieldTypeTp::Timestamp
            | FieldTypeTp::DateTime
            | FieldTypeTp::Date
            | FieldTypeTp::NewDate
            | FieldTypeTp::Bit
            | FieldTypeTp::Enum
            | FieldTypeTp::Duration
            | FieldTypeTp::Year => self.to_le_bytes().to_vec(),
            _ => panic!("unsupported field type {:?} for u64 datum", field_type),
        }
    }
}

impl TestColumnarDatum for f64 {
    fn materialize(&self, field_type: FieldTypeTp, _is_unsigned: bool) -> Vec<u8> {
        match field_type {
            FieldTypeTp::Float | FieldTypeTp::Double => self.to_le_bytes().to_vec(),
            _ => panic!("unsupported field type {:?} for f64 datum", field_type),
        }
    }
}

impl TestColumnarDatum for String {
    fn materialize(&self, field_type: FieldTypeTp, _is_unsigned: bool) -> Vec<u8> {
        match field_type {
            FieldTypeTp::VarChar
            | FieldTypeTp::VarString
            | FieldTypeTp::String
            | FieldTypeTp::TinyBlob
            | FieldTypeTp::Blob
            | FieldTypeTp::MediumBlob
            | FieldTypeTp::LongBlob => self.as_bytes().to_vec(),
            _ => panic!("unsupported field type {:?} for string datum", field_type),
        }
    }
}

impl<'a> TestColumnarDatum for &'a str {
    fn materialize(&self, field_type: FieldTypeTp, _is_unsigned: bool) -> Vec<u8> {
        match field_type {
            FieldTypeTp::VarChar
            | FieldTypeTp::VarString
            | FieldTypeTp::String
            | FieldTypeTp::TinyBlob
            | FieldTypeTp::Blob
            | FieldTypeTp::MediumBlob
            | FieldTypeTp::LongBlob => self.as_bytes().to_vec(),
            _ => panic!("unsupported field type {:?} for &str datum", field_type),
        }
    }
}
