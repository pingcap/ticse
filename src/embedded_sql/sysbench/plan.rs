// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Catalog-bound local plans for the fixed Sysbench statement inventory.

use std::{fmt, sync::Arc};

use crate::{
    embedded_sql::{
        catalog::{
            records::TableBundle,
            snapshot::{CatalogIdentity, CatalogSnapshot},
        },
        error::{Error, Result},
        sysbench::{
            inventory::SysbenchStatementId,
            schema::{SYSBENCH_DATABASE_NAME, table_schema},
        },
        types::CatalogErrorKind,
    },
    storage::table_group_codec::ColumnDescriptor,
};

#[derive(Clone)]
pub(crate) struct LocalSysbenchPlan {
    id: SysbenchStatementId,
    table: TableBundle,
    columns: Vec<ColumnDescriptor>,
    catalog_identity: CatalogIdentity,
    catalog: Arc<CatalogSnapshot>,
}

impl LocalSysbenchPlan {
    pub(crate) fn compile(id: SysbenchStatementId, catalog: Arc<CatalogSnapshot>) -> Result<Self> {
        if catalog.database().name() != SYSBENCH_DATABASE_NAME || !catalog.table_group_route().2 {
            return Err(catalog_error(CatalogErrorKind::VersionConflict));
        }
        let schema = table_schema(id.table().name()).ok_or(Error::RuntimeInvariant)?;
        let table = catalog
            .table_by_name(schema.name)
            .ok_or_else(|| catalog_error(CatalogErrorKind::MissingRecord))?;
        if table
            .template()
            .map_err(|_| catalog_error(CatalogErrorKind::CorruptRecord))?
            != schema
            || !catalog.contains_table_member(table)
        {
            return Err(catalog_error(CatalogErrorKind::VersionConflict));
        }
        let column_ids = table.column_ids().collect::<Vec<_>>();
        if column_ids.len() != schema.columns.len() {
            return Err(catalog_error(CatalogErrorKind::CorruptRecord));
        }
        let columns = schema
            .columns
            .iter()
            .zip(column_ids)
            .map(|(column, object_id)| {
                column
                    .codec_descriptor(object_id)
                    .map_err(|_| catalog_error(CatalogErrorKind::CorruptRecord))
            })
            .collect::<Result<Vec<_>>>()?;
        if schema.columns.len() != super::schema::SYSBENCH_COLUMN_COUNT_PER_TABLE
            || schema.secondary_indexes.len()
                != super::schema::SYSBENCH_SECONDARY_INDEX_COUNT_PER_TABLE
            || schema.secondary_indexes[0].name != id.table().secondary_index_name()
            || table.secondary_index_ids().count() != schema.secondary_indexes.len()
        {
            return Err(catalog_error(CatalogErrorKind::CorruptRecord));
        }
        let catalog_identity = catalog.identity();
        Ok(Self {
            id,
            table: table.clone(),
            columns,
            catalog_identity,
            catalog,
        })
    }

    pub(crate) fn id(&self) -> SysbenchStatementId {
        self.id
    }

    pub(crate) fn table(&self) -> &TableBundle {
        &self.table
    }

    pub(crate) fn columns(&self) -> &[ColumnDescriptor] {
        &self.columns
    }

    pub(crate) fn catalog(&self) -> &CatalogSnapshot {
        &self.catalog
    }

    pub(crate) fn validate_fragment(
        &self,
        group: &crate::storage::local_txn::PinnedTableGroup,
    ) -> Result<()> {
        if group.fragment_id() != self.id.table().fragment_id()
            || !group.uses_fragmented_key_layout()
            || !self.catalog.matches_data_group(group)
        {
            return Err(Error::LocalTransactionInvariant);
        }
        Ok(())
    }
}

impl fmt::Debug for LocalSysbenchPlan {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LocalSysbenchPlan")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl PartialEq for LocalSysbenchPlan {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
            && self.table == other.table
            && self.columns == other.columns
            && self.catalog_identity == other.catalog_identity
    }
}

impl Eq for LocalSysbenchPlan {}

fn catalog_error(kind: CatalogErrorKind) -> Error {
    Error::Catalog { kind }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::embedded_sql::{
        sysbench::{
            inventory::SysbenchStatementKind,
            schema::{SYSBENCH_TABLES, SysbenchTable},
        },
        types::ErrorClass,
    };

    #[test]
    fn plan_binds_one_table_and_rejects_wrong_fragment() {
        let table = SysbenchTable::new(5).unwrap();
        let id = SysbenchStatementId::new(table, SysbenchStatementKind::PointSelect);
        let catalog = CatalogSnapshot::for_test_with_fragmented_tables(&[&SYSBENCH_TABLES[4]]);
        let plan = LocalSysbenchPlan::compile(id, catalog).unwrap();
        assert_eq!(plan.table().name(), "sbtest5");
        assert_eq!(plan.columns().len(), 4);

        let wrong = crate::storage::local_txn::PinnedTableGroup::for_fragment_test(1, 1, 3, 1, 5);
        assert_eq!(
            plan.validate_fragment(&wrong).unwrap_err().class(),
            ErrorClass::LocalTransaction
        );
    }
}
