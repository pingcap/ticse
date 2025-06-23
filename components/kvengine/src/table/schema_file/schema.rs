// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{ops::Deref, sync::Arc};

use schema::schema::StorageClassSpec;
use tipb::ColumnInfo;

use crate::table::columnar::{get_fixed_size, VectorIndexDef};

#[derive(Default, Clone, Debug, PartialEq)]
pub struct Schema {
    core: Arc<SchemaBuf>,
}

impl Deref for Schema {
    type Target = SchemaBuf;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl From<SchemaBuf> for Schema {
    fn from(buf: SchemaBuf) -> Self {
        Self::new(buf)
    }
}

impl Schema {
    pub fn new(buf: SchemaBuf) -> Self {
        Self {
            core: Arc::new(buf),
        }
    }

    pub fn is_common_handle(&self) -> bool {
        get_fixed_size(&self.handle_column) == 0
    }

    pub fn with_columnar(&self) -> bool {
        self.handle_column.has_column_id()
            || !self.columns.is_empty()
            || !self.pk_col_ids.is_empty()
            || !self.vector_indexes.is_empty()
    }

    pub fn find_column_by_id(&self, id: i64) -> Option<&ColumnInfo> {
        if let Some(c) = self.columns.iter().find(|c| c.get_column_id() == id) {
            return Some(c);
        }
        if self.handle_column.get_column_id() == id {
            return Some(&self.handle_column);
        }
        None
    }

    pub fn to_schema_buf(&self) -> SchemaBuf {
        self.deref().clone()
    }
}

#[derive(Default, Clone, Debug, PartialEq)]
pub struct SchemaBuf {
    pub inner: Arc<SchemaBufInner>,
    pub partitions: Option<Vec<(i64, StorageClassSpec)>>,
    pub table_id: i64,
    pub sc_spec: StorageClassSpec,
    pub is_sub_partition: bool,
}

impl Deref for SchemaBuf {
    type Target = SchemaBufInner;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl SchemaBuf {
    pub fn new(
        table_id: i64,
        handle_column: ColumnInfo,
        version_column: ColumnInfo,
        columns: Vec<ColumnInfo>,
        pk_col_ids: Vec<i64>,
        vector_indexes: Vec<VectorIndexDef>,
        sc_spec: StorageClassSpec,
        partitions: Option<Vec<(i64, StorageClassSpec)>>,
    ) -> Self {
        Self {
            table_id,
            inner: Arc::new(SchemaBufInner {
                handle_column,
                version_column,
                columns,
                pk_col_ids,
                vector_indexes,
            }),
            partitions,
            sc_spec,
            is_sub_partition: false,
        }
    }

    pub fn retain_columns<F>(&self, f: F) -> Self
    where
        F: FnMut(&ColumnInfo) -> bool,
    {
        let mut columns = self.inner.columns.clone();
        columns.retain(f);
        SchemaBuf::new(
            self.table_id,
            self.handle_column.clone(),
            self.version_column.clone(),
            columns,
            self.pk_col_ids.clone(),
            self.vector_indexes.clone(),
            self.sc_spec.clone(),
            self.partitions.clone(),
        )
    }

    pub fn to_partition_schema(&self, partition_id: i64, sc_spec: StorageClassSpec) -> SchemaBuf {
        SchemaBuf {
            table_id: partition_id,
            inner: self.inner.clone(),
            partitions: None,
            sc_spec,
            is_sub_partition: true,
        }
    }

    pub fn to_partition_schemas(&self) -> Vec<Schema> {
        self.partitions
            .as_ref()
            .map(|btree| {
                btree
                    .iter()
                    .map(|(id, sc_spec)| self.to_partition_schema(*id, sc_spec.clone()).into())
                    .collect()
            })
            .unwrap_or_default()
    }

    #[inline]
    pub fn is_sub_partition(&self) -> bool {
        self.is_sub_partition
    }

    #[cfg(any(test, feature = "testexport"))]
    #[inline]
    pub fn set_storage_class(&mut self, sc: schema::schema::StorageClass) {
        self.set_storage_class_spec(sc.into());
    }

    #[inline]
    pub fn set_storage_class_spec(&mut self, sc_spec: StorageClassSpec) {
        self.sc_spec = sc_spec;
    }

    #[inline]
    pub fn get_storage_class_spec(&self) -> &StorageClassSpec {
        &self.sc_spec
    }

    #[inline]
    pub fn is_partitioned_table(&self) -> bool {
        self.partitions.is_some()
    }

    pub fn remove_pk_col_from_columns(&mut self) {
        let handle_col_id = self.handle_column.get_column_id();
        let mut columns = self.columns.clone();
        columns.retain(|c| c.get_column_id() != handle_col_id);
        self.inner = Arc::new(SchemaBufInner {
            handle_column: self.handle_column.clone(),
            version_column: self.version_column.clone(),
            columns,
            pk_col_ids: self.pk_col_ids.clone(),
            vector_indexes: self.vector_indexes.clone(),
        });
    }
}

#[derive(Default)]
pub struct SchemaBufBuilder {
    table_id: i64,
    handle_column: Option<ColumnInfo>,
    version_column: Option<ColumnInfo>,
    columns: Vec<ColumnInfo>,
    pk_col_ids: Vec<i64>,
    vector_indexes: Vec<VectorIndexDef>,
    sc_spec: StorageClassSpec,
    partitions: Option<Vec<(i64, StorageClassSpec)>>,
}

impl SchemaBufBuilder {
    pub fn new(table_id: i64) -> Self {
        Self {
            table_id,
            ..Default::default()
        }
    }

    pub fn storage_class_spec(&mut self, sc_spec: StorageClassSpec) -> &mut Self {
        self.sc_spec = sc_spec;
        self
    }

    pub fn partitions(&mut self, partitions: Option<Vec<(i64, StorageClassSpec)>>) -> &mut Self {
        self.partitions = partitions;
        self
    }

    pub fn columns(
        &mut self,
        handle_column: ColumnInfo,
        version_column: ColumnInfo,
        columns: Vec<ColumnInfo>,
        pk_col_ids: Vec<i64>,
        vector_indexes: Vec<VectorIndexDef>,
    ) -> &mut Self {
        self.handle_column = Some(handle_column);
        self.version_column = Some(version_column);
        self.columns = columns;
        self.pk_col_ids = pk_col_ids;
        self.vector_indexes = vector_indexes;
        self
    }

    pub fn build(self) -> SchemaBuf {
        SchemaBuf::new(
            self.table_id,
            self.handle_column.unwrap_or_default(),
            self.version_column.unwrap_or_default(),
            self.columns,
            self.pk_col_ids,
            self.vector_indexes,
            self.sc_spec,
            self.partitions,
        )
    }
}

#[derive(Default, Clone, Debug, PartialEq)]
pub struct SchemaBufInner {
    pub handle_column: ColumnInfo,
    pub version_column: ColumnInfo,
    pub columns: Vec<ColumnInfo>,
    pub pk_col_ids: Vec<i64>,
    pub vector_indexes: Vec<VectorIndexDef>,
}
