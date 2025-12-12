// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{io::Cursor, sync::Arc};

use bytes::Bytes;
use clara_fts::index_for_test;
use kvenginepb::fts::FullTextIndexDef;
use tidb_query_datatype::FieldTypeTp;
use tipb::ColumnInfo;

use crate::table::{
    file::InMemFile,
    fts::{
        dedicated_file::{DedicatedFileBuilder, DedicatedFileBuilderOptions, EDedicatedFile},
        iter::{CommonPk, IntPk, PkType},
        packed_file::{PackedFile, PackedFileBuilder, PackedFileBuilderOptions},
        FtsCache,
    },
    schema_file::{Schema, SchemaBuf},
};

/// Helper utility to generate a SchemaFile schema.
pub struct SchemaBuilder<Pk: PkType> {
    table_id: i64,
    columns: Vec<(u64, FieldTypeTp)>,
    fts_idx: Vec<FullTextIndexDef>,
    _marker: std::marker::PhantomData<Pk>,
}

impl<Pk: PkType> SchemaBuilder<Pk> {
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
        let handle_column = if Pk::IS_INT {
            crate::table::columnar::new_int_handle_column_info()
        } else {
            crate::table::columnar::new_common_handle_column_info()
        };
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
    docs: LpDocs,
}

enum LpDocs {
    Int(Vec<Doc<IntPk>>),
    Common(Vec<Doc<CommonPk>>),
}

impl LpDocs {
    fn is_int(&self) -> bool {
        matches!(self, LpDocs::Int(_))
    }

    fn texts(&self) -> Vec<&str> {
        match self {
            LpDocs::Int(docs) => docs.iter().map(|doc| doc.text.as_str()).collect(),
            LpDocs::Common(docs) => docs.iter().map(|doc| doc.text.as_str()).collect(),
        }
    }
}

impl From<Vec<Doc<IntPk>>> for LpDocs {
    fn from(docs: Vec<Doc<IntPk>>) -> Self {
        LpDocs::Int(docs)
    }
}

impl From<Vec<Doc<CommonPk>>> for LpDocs {
    fn from(docs: Vec<Doc<CommonPk>>) -> Self {
        LpDocs::Common(docs)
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
    pub fn lp_with_docs(mut self, table_id: i64, index_id: i64, docs: impl Into<LpDocs>) -> Self {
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
        self.push_lp(table_id, index_id, LpDocs::Int(docs));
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
        self.push_lp(table_id, index_id, LpDocs::Common(docs));
        self
    }

    fn push_lp(&mut self, table_id: i64, index_id: i64, docs: LpDocs) {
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
                    LpDocs::Int(docs) => {
                        for doc in docs {
                            builder
                                .add_pk_int(doc.pk, doc.version, doc.deleted)
                                .unwrap();
                        }
                    }
                    LpDocs::Common(docs) => {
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
            builder.finish(snap_version.into()).unwrap();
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
    pub fn lp_with_docs(mut self, table_id: i64, index_id: i64, docs: impl Into<LpDocs>) -> Self {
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
        self.set_lp(table_id, index_id, LpDocs::Int(docs));
        self
    }

    fn set_lp(&mut self, table_id: i64, index_id: i64, docs: LpDocs) {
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
            LpDocs::Int(docs) => {
                inner::<IntPk>(&mut buffer, &lp, docs);
            }
            LpDocs::Common(docs) => {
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
