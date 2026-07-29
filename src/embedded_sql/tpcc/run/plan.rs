// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Catalog binding and closed local plans for the frozen TPCC run inventory.
//!
//! Compilation owns one immutable catalog `Arc` and resolved object IDs. It
//! has no transaction, key, Storage, PD, remote, exchange, repartition, or 2PC
//! capability. Later U7 steps execute only the local operators retained here.

// Prepared-statement integration is intentionally deferred to a later U7 step.
#![allow(dead_code)]

use std::{
    convert::TryFrom,
    fmt::{self, Debug, Formatter},
    sync::Arc,
};

use super::inventory::{
    CatalogDependency, ExecutionRole, LocalAccessOperator, LockPolicy, MutationPolicy,
    ParameterLayout, ResultMetadata, StatementDescriptor, TpccIndex, TpccRunStatementId, TpccTable,
    TransactionClass,
};
use crate::{
    embedded_sql::{
        catalog::{
            records::{CatalogVersions, CatalogVisibility, TableBundle},
            snapshot::{CatalogIdentity, CatalogSnapshot},
        },
        error::{Error, Result},
        tpcc::schema::{PrimaryHandleTemplate, SqlType, TPCC_DATABASE_NAME, TableSchema},
        types::CatalogErrorKind,
    },
    storage::table_group_codec::ColumnDescriptor as CodecColumnDescriptor,
};

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) struct BoundColumn {
    pub(crate) name: &'static str,
    pub(crate) ordinal: u8,
    pub(crate) object_id: u64,
    pub(crate) sql_type: SqlType,
    pub(crate) nullable: bool,
}

impl Debug for BoundColumn {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("BoundColumn(<redacted>)")
    }
}

#[derive(Clone, Eq, PartialEq)]
pub(crate) enum BoundPrimaryHandle {
    Clustered {
        column_ids: Box<[u64]>,
    },
    HiddenHistory {
        warehouse_column_id: u64,
        district_column_id: u64,
    },
}

impl Debug for BoundPrimaryHandle {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("BoundPrimaryHandle(<redacted>)")
    }
}

#[derive(Clone, Eq, PartialEq)]
pub(crate) struct BoundSecondaryIndex {
    pub(crate) index: TpccIndex,
    pub(crate) object_id: u64,
    pub(crate) column_ids: Box<[u64]>,
    pub(crate) unique: bool,
}

impl Debug for BoundSecondaryIndex {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("BoundSecondaryIndex(<redacted>)")
    }
}

#[derive(Clone, Eq, PartialEq)]
pub(crate) struct BoundCatalogDependency {
    pub(crate) table: TpccTable,
    pub(crate) table_id: u64,
    pub(crate) partition_id: u64,
    pub(crate) versions: CatalogVersions,
    pub(crate) columns: Box<[BoundColumn]>,
    pub(crate) row_columns: Box<[CodecColumnDescriptor]>,
    pub(crate) primary_columns: Box<[CodecColumnDescriptor]>,
    pub(crate) primary_handle: BoundPrimaryHandle,
    pub(crate) secondary_indexes: Box<[BoundSecondaryIndex]>,
}

impl Debug for BoundCatalogDependency {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("BoundCatalogDependency(<redacted>)")
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct LocalPlanBounds {
    pub(crate) parameter_count: usize,
    pub(crate) maximum_parameter_bytes: u64,
    pub(crate) maximum_result_rows: u16,
    pub(crate) maximum_result_bytes: u64,
    pub(crate) maximum_input_rows: u16,
    pub(crate) maximum_accessed_rows: u16,
    pub(crate) maximum_lock_keys: u16,
    pub(crate) maximum_mutations: u16,
    pub(crate) maximum_workspace_bytes: u64,
}

/// One immutable, catalog-bound TPCC plan. Its physical operator vocabulary is
/// local-only by construction and therefore has no remote fallback variant.
#[derive(Clone)]
pub(crate) struct LocalTpccPlan {
    id: TpccRunStatementId,
    transaction: TransactionClass,
    parameters: ParameterLayout,
    result: ResultMetadata,
    dependencies: Box<[BoundCatalogDependency]>,
    operators: &'static [LocalAccessOperator],
    lock: LockPolicy,
    mutation: MutationPolicy,
    execution_role: ExecutionRole,
    bounds: LocalPlanBounds,
    catalog_identity: CatalogIdentity,
    catalog: Arc<CatalogSnapshot>,
}

impl LocalTpccPlan {
    pub(crate) fn compile(id: TpccRunStatementId, catalog: Arc<CatalogSnapshot>) -> Result<Self> {
        compile_descriptor(id.descriptor(), catalog)
    }

    pub(crate) fn id(&self) -> TpccRunStatementId {
        self.id
    }

    pub(crate) fn transaction(&self) -> TransactionClass {
        self.transaction
    }

    pub(crate) fn parameters(&self) -> ParameterLayout {
        self.parameters
    }

    pub(crate) fn result(&self) -> ResultMetadata {
        self.result
    }

    pub(crate) fn dependencies(&self) -> &[BoundCatalogDependency] {
        &self.dependencies
    }

    pub(crate) fn operators(&self) -> &'static [LocalAccessOperator] {
        self.operators
    }

    pub(crate) fn lock(&self) -> LockPolicy {
        self.lock
    }

    pub(crate) fn mutation(&self) -> MutationPolicy {
        self.mutation
    }

    pub(crate) fn execution_role(&self) -> ExecutionRole {
        self.execution_role
    }

    pub(crate) fn bounds(&self) -> LocalPlanBounds {
        self.bounds
    }

    pub(crate) fn catalog_identity(&self) -> &CatalogIdentity {
        &self.catalog_identity
    }

    pub(crate) fn catalog(&self) -> &Arc<CatalogSnapshot> {
        &self.catalog
    }

    /// Revalidates all immutable catalog facts without refreshing or replacing
    /// the catalog retained by this plan.
    pub(crate) fn validate_catalog(&self, candidate: &CatalogSnapshot) -> Result<()> {
        if self.catalog_identity != candidate.identity() {
            return Err(catalog_error(CatalogErrorKind::VersionConflict));
        }
        for dependency in &self.dependencies {
            let table = candidate
                .table_by_id(dependency.table_id)
                .ok_or_else(|| catalog_error(CatalogErrorKind::MissingRecord))?;
            if !candidate.contains_table_member(table)
                || table.name() != dependency.table.name()
                || table.partition_id() != dependency.partition_id
                || table.versions() != dependency.versions
                || dependency.columns.iter().any(|column| {
                    table.column_ids().nth(usize::from(column.ordinal) - 1)
                        != Some(column.object_id)
                })
                || dependency.secondary_indexes.iter().any(|index| {
                    table
                        .template()
                        .ok()
                        .and_then(|schema| {
                            schema
                                .secondary_indexes
                                .iter()
                                .position(|candidate| candidate.name == index.index.name())
                        })
                        .and_then(|offset| table.secondary_index_ids().nth(offset))
                        != Some(index.object_id)
                })
            {
                return Err(catalog_error(CatalogErrorKind::VersionConflict));
            }
        }
        Ok(())
    }
}

impl Debug for LocalTpccPlan {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("LocalTpccPlan")
            .field(&self.id)
            .finish()
    }
}

impl PartialEq for LocalTpccPlan {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
            && self.transaction == other.transaction
            && self.parameters == other.parameters
            && self.result == other.result
            && self.dependencies == other.dependencies
            && self.operators == other.operators
            && self.lock == other.lock
            && self.mutation == other.mutation
            && self.execution_role == other.execution_role
            && self.bounds == other.bounds
            && self.catalog_identity == other.catalog_identity
    }
}

impl Eq for LocalTpccPlan {}

fn compile_descriptor(
    descriptor: StatementDescriptor,
    catalog: Arc<CatalogSnapshot>,
) -> Result<LocalTpccPlan> {
    if catalog.database().name() != TPCC_DATABASE_NAME {
        return Err(catalog_error(CatalogErrorKind::VersionConflict));
    }
    validate_descriptor(descriptor)?;
    let dependencies = descriptor
        .dependencies
        .iter()
        .map(|dependency| bind_dependency(&catalog, *dependency))
        .collect::<Result<Vec<_>>>()?
        .into_boxed_slice();
    let bounds = LocalPlanBounds {
        parameter_count: descriptor.parameters.len(),
        maximum_parameter_bytes: descriptor.parameters.maximum_encoded_bytes(),
        maximum_result_rows: descriptor.result.maximum_rows,
        maximum_result_bytes: descriptor.result.maximum_encoded_bytes(),
        maximum_input_rows: descriptor.resources.maximum_input_rows,
        maximum_accessed_rows: descriptor.resources.maximum_accessed_rows,
        maximum_lock_keys: descriptor.resources.maximum_lock_keys,
        maximum_mutations: descriptor.resources.maximum_mutations,
        maximum_workspace_bytes: descriptor.resources.workspace.maximum_bytes(),
    };
    let catalog_identity = catalog.identity();
    Ok(LocalTpccPlan {
        id: descriptor.id,
        transaction: descriptor.transaction,
        parameters: descriptor.parameters,
        result: descriptor.result,
        dependencies,
        operators: descriptor.local_access,
        lock: descriptor.lock,
        mutation: descriptor.mutation,
        execution_role: descriptor.execution_role,
        bounds,
        catalog_identity,
        catalog,
    })
}

fn validate_descriptor(descriptor: StatementDescriptor) -> Result<()> {
    let resources = descriptor.resources;
    if descriptor.id.transaction() != descriptor.transaction
        || descriptor.parameters.len() == 0
        || descriptor.dependencies.is_empty()
        || descriptor.lock.maximum_keys() != resources.maximum_lock_keys
        || descriptor.mutation.maximum_keys() != resources.maximum_mutations
        || (descriptor.result.columns.is_empty() != (descriptor.result.maximum_rows == 0))
        || descriptor
            .result
            .columns
            .iter()
            .any(|column| column.name.is_empty())
        || !descriptor
            .local_access
            .iter()
            .copied()
            .all(is_closed_local_operator)
    {
        return Err(Error::RuntimeInvariant);
    }
    Ok(())
}

fn is_closed_local_operator(operator: LocalAccessOperator) -> bool {
    match operator {
        LocalAccessOperator::PrimaryPointGet
        | LocalAccessOperator::PrimaryPointLockCurrentValue
        | LocalAccessOperator::PrimaryPrefixScan
        | LocalAccessOperator::PrimaryBatchGet
        | LocalAccessOperator::PrimaryBatchLockCurrentValue
        | LocalAccessOperator::SecondaryIndexPrefixScan
        | LocalAccessOperator::RowLookup
        | LocalAccessOperator::LocalPointJoin
        | LocalAccessOperator::LocalBatchJoin
        | LocalAccessOperator::StreamingCount
        | LocalAccessOperator::StreamingDistinct
        | LocalAccessOperator::StreamingSum
        | LocalAccessOperator::CurrentValueFromObligation => true,
    }
}

fn bind_dependency(
    catalog: &CatalogSnapshot,
    dependency: CatalogDependency,
) -> Result<BoundCatalogDependency> {
    let table = catalog
        .table_by_name(dependency.table.name())
        .ok_or_else(|| catalog_error(CatalogErrorKind::MissingRecord))?;
    let schema = validate_table(catalog, table, dependency.table)?;
    let all_column_ids = table.column_ids().collect::<Vec<_>>();
    if all_column_ids.len() != schema.columns.len() {
        return Err(catalog_error(CatalogErrorKind::CorruptRecord));
    }
    let columns = dependency
        .columns
        .iter()
        .map(|name| bind_column(schema, &all_column_ids, name))
        .collect::<Result<Vec<_>>>()?
        .into_boxed_slice();
    let row_columns = schema
        .columns
        .iter()
        .zip(&all_column_ids)
        .map(|(column, object_id)| {
            column
                .codec_descriptor(*object_id)
                .map_err(|_| catalog_error(CatalogErrorKind::CorruptRecord))
        })
        .collect::<Result<Vec<_>>>()?
        .into_boxed_slice();
    let primary_handle = bind_primary_handle(schema, &all_column_ids)?;
    let primary_columns = match &primary_handle {
        BoundPrimaryHandle::Clustered { column_ids } => column_ids
            .iter()
            .map(|column_id| {
                row_columns
                    .iter()
                    .find(|column| column.column_id() == *column_id)
                    .copied()
                    .ok_or_else(|| catalog_error(CatalogErrorKind::CorruptRecord))
            })
            .collect::<Result<Vec<_>>>()?
            .into_boxed_slice(),
        BoundPrimaryHandle::HiddenHistory { .. } => Box::default(),
    };
    let secondary_indexes = bind_secondary_indexes(table, schema, dependency)?;

    if dependency.requires_primary_handle && primary_handle.column_count() == 0 {
        return Err(catalog_error(CatalogErrorKind::CorruptRecord));
    }

    Ok(BoundCatalogDependency {
        table: dependency.table,
        table_id: table.table_id(),
        partition_id: table.partition_id(),
        versions: table.versions(),
        columns,
        row_columns,
        primary_columns,
        primary_handle,
        secondary_indexes,
    })
}

fn validate_table<'a>(
    catalog: &CatalogSnapshot,
    table: &'a TableBundle,
    expected: TpccTable,
) -> Result<&'a TableSchema> {
    let schema = table
        .template()
        .map_err(|_| catalog_error(CatalogErrorKind::CorruptRecord))?;
    let table_versions = table.versions();
    let catalog_versions = catalog.versions();
    if table.visibility() != CatalogVisibility::Public
        || schema.name != expected.name()
        || table.semantic_ddl_digest() != schema.ddl_digest()
        || !catalog.contains_table_member(table)
        || table_versions.schema > catalog_versions.schema
        || table_versions.membership > catalog_versions.membership
        || table_versions.metadata > catalog_versions.metadata
    {
        return Err(catalog_error(CatalogErrorKind::VersionConflict));
    }
    Ok(schema)
}

fn bind_column(
    schema: &TableSchema,
    column_ids: &[u64],
    name: &'static str,
) -> Result<BoundColumn> {
    let offset = schema
        .columns
        .iter()
        .position(|column| column.name == name)
        .ok_or_else(|| catalog_error(CatalogErrorKind::MissingRecord))?;
    let column = schema.columns[offset];
    let object_id = *column_ids
        .get(offset)
        .ok_or_else(|| catalog_error(CatalogErrorKind::CorruptRecord))?;
    let ordinal =
        u8::try_from(offset + 1).map_err(|_| catalog_error(CatalogErrorKind::CorruptRecord))?;
    Ok(BoundColumn {
        name,
        ordinal,
        object_id,
        sql_type: column.sql_type,
        nullable: column.nullable,
    })
}

impl BoundPrimaryHandle {
    fn column_count(&self) -> usize {
        match self {
            Self::Clustered { column_ids } => column_ids.len(),
            Self::HiddenHistory { .. } => 2,
        }
    }
}

fn bind_primary_handle(schema: &TableSchema, column_ids: &[u64]) -> Result<BoundPrimaryHandle> {
    let object_id = |ordinal: u8| {
        ordinal
            .checked_sub(1)
            .and_then(|offset| column_ids.get(usize::from(offset)))
            .copied()
            .ok_or_else(|| catalog_error(CatalogErrorKind::CorruptRecord))
    };
    match schema.primary_handle {
        PrimaryHandleTemplate::Clustered(ordinals) => Ok(BoundPrimaryHandle::Clustered {
            column_ids: ordinals
                .iter()
                .map(|ordinal| object_id(*ordinal))
                .collect::<Result<Vec<_>>>()?
                .into_boxed_slice(),
        }),
        PrimaryHandleTemplate::HiddenHistory {
            warehouse_column,
            district_column,
        } => Ok(BoundPrimaryHandle::HiddenHistory {
            warehouse_column_id: object_id(warehouse_column)?,
            district_column_id: object_id(district_column)?,
        }),
    }
}

fn bind_secondary_indexes(
    table: &TableBundle,
    schema: &TableSchema,
    dependency: CatalogDependency,
) -> Result<Box<[BoundSecondaryIndex]>> {
    let index_ids = table.secondary_index_ids().collect::<Vec<_>>();
    if index_ids.len() != schema.secondary_indexes.len() {
        return Err(catalog_error(CatalogErrorKind::CorruptRecord));
    }
    let column_ids = table.column_ids().collect::<Vec<_>>();
    dependency
        .secondary_indexes
        .iter()
        .map(|index| {
            if index.table() != dependency.table {
                return Err(catalog_error(CatalogErrorKind::VersionConflict));
            }
            let offset = schema
                .secondary_indexes
                .iter()
                .position(|candidate| candidate.name == index.name())
                .ok_or_else(|| catalog_error(CatalogErrorKind::MissingRecord))?;
            let template = schema.secondary_indexes[offset];
            let indexed_columns = template
                .columns
                .iter()
                .map(|ordinal| {
                    ordinal
                        .checked_sub(1)
                        .and_then(|column| column_ids.get(usize::from(column)))
                        .copied()
                        .ok_or_else(|| catalog_error(CatalogErrorKind::CorruptRecord))
                })
                .collect::<Result<Vec<_>>>()?
                .into_boxed_slice();
            Ok(BoundSecondaryIndex {
                index: *index,
                object_id: index_ids[offset],
                column_ids: indexed_columns,
                unique: template.unique,
            })
        })
        .collect::<Result<Vec<_>>>()
        .map(Vec::into_boxed_slice)
}

fn catalog_error(kind: CatalogErrorKind) -> Error {
    Error::Catalog { kind }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use sha2::{Digest, Sha256};

    use super::*;
    use crate::embedded_sql::{
        tpcc::{
            run::inventory::{TPCC_RUN_TEMPLATE_COUNT, WorkspaceClass},
            schema::TPCC_TABLES,
        },
        types::ErrorClass,
    };

    fn schemas() -> Vec<&'static TableSchema> {
        TPCC_TABLES.iter().collect()
    }

    fn catalog() -> Arc<CatalogSnapshot> {
        CatalogSnapshot::for_test_with_sequential_table_versions(&schemas())
    }

    fn assert_catalog_failure(error: Error) {
        assert_eq!(error.class(), ErrorClass::InvalidSessionState);
    }

    fn install_after_compile(
        descriptor: StatementDescriptor,
        catalog: Arc<CatalogSnapshot>,
        installations: &AtomicUsize,
    ) -> Result<LocalTpccPlan> {
        let plan = compile_descriptor(descriptor, catalog)?;
        installations.fetch_add(1, Ordering::SeqCst);
        Ok(plan)
    }

    fn golden_snapshot(plan: &LocalTpccPlan) -> String {
        let dependencies = plan
            .dependencies()
            .iter()
            .map(|dependency| {
                let columns = dependency
                    .columns
                    .iter()
                    .map(|column| {
                        format!("{}:{}:{}", column.name, column.ordinal, column.object_id)
                    })
                    .collect::<Vec<_>>()
                    .join(",");
                let indexes = dependency
                    .secondary_indexes
                    .iter()
                    .map(|index| format!("{}:{}", index.index.name(), index.object_id))
                    .collect::<Vec<_>>()
                    .join(",");
                format!(
                    "{}:{}:[{}]:[{}]",
                    dependency.table.name(),
                    dependency.table_id,
                    columns,
                    indexes
                )
            })
            .collect::<Vec<_>>()
            .join(";");
        let bounds = plan.bounds();
        format!(
            "{}|{:?}|deps={}|ops={:?}|p={}/{}|r={}/{}|io={}/{}|l={}|m={}|w={}",
            plan.id().label(),
            plan.transaction(),
            dependencies,
            plan.operators(),
            bounds.parameter_count,
            bounds.maximum_parameter_bytes,
            bounds.maximum_result_rows,
            bounds.maximum_result_bytes,
            bounds.maximum_input_rows,
            bounds.maximum_accessed_rows,
            bounds.maximum_lock_keys,
            bounds.maximum_mutations,
            bounds.maximum_workspace_bytes,
        )
    }

    #[test]
    fn all_sixty_three_templates_compile_to_closed_catalog_bound_local_plans() {
        let catalog = catalog();
        let initial_references = Arc::strong_count(&catalog);
        let plans = TpccRunStatementId::concrete_ids()
            .map(|id| LocalTpccPlan::compile(id, Arc::clone(&catalog)).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(plans.len(), TPCC_RUN_TEMPLATE_COUNT);
        assert_eq!(
            Arc::strong_count(&catalog),
            initial_references + plans.len()
        );

        for plan in &plans {
            let descriptor = plan.id().descriptor();
            assert_eq!(plan.transaction(), descriptor.transaction);
            assert!(plan.parameters() == descriptor.parameters);
            assert!(plan.result() == descriptor.result);
            assert_eq!(plan.operators(), descriptor.local_access);
            assert_eq!(plan.lock(), descriptor.lock);
            assert_eq!(plan.mutation(), descriptor.mutation);
            assert_eq!(plan.execution_role(), descriptor.execution_role);
            assert_eq!(plan.dependencies().len(), descriptor.dependencies.len());
            assert!(Arc::ptr_eq(plan.catalog(), &catalog));
            assert_eq!(plan.catalog_identity(), &catalog.identity());
            plan.validate_catalog(&catalog).unwrap();
            assert!(
                plan.dependencies()
                    .iter()
                    .all(|dependency| !dependency.columns.is_empty())
            );
        }
    }

    #[test]
    fn plan_and_catalog_dependencies_match_the_frozen_golden() {
        let catalog = catalog();
        let snapshot = TpccRunStatementId::concrete_ids()
            .map(|id| golden_snapshot(&LocalTpccPlan::compile(id, Arc::clone(&catalog)).unwrap()))
            .collect::<Vec<_>>()
            .join("\n");
        assert_eq!(snapshot.lines().count(), TPCC_RUN_TEMPLATE_COUNT);
        assert_eq!(
            hex::encode(Sha256::digest(snapshot.as_bytes())),
            "9dff19ffd34ca0f64c04a3cf0f0023c36e639c7806f354f0fb4766ea139cad79"
        );
        assert!(snapshot.starts_with("NO-01|NewOrder|deps=customer:"));
        assert!(snapshot.contains("idx_customer"));
        assert!(snapshot.contains("idx_h_w_id"));
        assert!(snapshot.contains("idx_h_c_w_id"));
        assert!(snapshot.contains("idx_order"));
        assert!(snapshot.ends_with("w=1048576"));
    }

    #[test]
    fn static_plan_bounds_match_descriptor_lock_mutation_and_workspace_maxima() {
        let catalog = catalog();
        for id in TpccRunStatementId::concrete_ids() {
            let descriptor = id.descriptor();
            let plan = LocalTpccPlan::compile(id, Arc::clone(&catalog)).unwrap();
            let bounds = plan.bounds();
            assert_eq!(bounds.maximum_lock_keys, descriptor.lock.maximum_keys());
            assert_eq!(bounds.maximum_mutations, descriptor.mutation.maximum_keys());
            assert_eq!(
                bounds.maximum_workspace_bytes,
                descriptor.resources.workspace.maximum_bytes()
            );
            assert!(matches!(
                descriptor.resources.workspace,
                WorkspaceClass::Point
                    | WorkspaceClass::SmallBatch
                    | WorkspaceClass::LargeBatch
                    | WorkspaceClass::CustomerScan
            ));
        }
    }

    #[test]
    fn missing_stale_and_wrong_index_fail_before_plan_installation() {
        static INSTALLATIONS: AtomicUsize = AtomicUsize::new(0);
        INSTALLATIONS.store(0, Ordering::SeqCst);

        let without_customer = TPCC_TABLES
            .iter()
            .filter(|schema| schema.name != "customer")
            .collect::<Vec<_>>();
        let missing_catalog =
            CatalogSnapshot::for_test_with_sequential_table_versions(&without_customer);
        let missing = install_after_compile(
            TpccRunStatementId::NewOrderSelectCustomerWarehouse.descriptor(),
            missing_catalog,
            &INSTALLATIONS,
        )
        .unwrap_err();
        assert_catalog_failure(missing);
        assert_eq!(INSTALLATIONS.load(Ordering::SeqCst), 0);

        const WRONG_INDEXES: &[TpccIndex] = &[TpccIndex::OrderByCustomer];
        const WRONG_DEPENDENCIES: &[CatalogDependency] = &[CatalogDependency {
            table: TpccTable::Customer,
            columns: &["c_id"],
            secondary_indexes: WRONG_INDEXES,
            requires_primary_handle: true,
        }];
        let mut wrong_descriptor =
            TpccRunStatementId::OrderStatusCountCustomersByLastName.descriptor();
        wrong_descriptor.dependencies = WRONG_DEPENDENCIES;
        let wrong = install_after_compile(wrong_descriptor, catalog(), &INSTALLATIONS).unwrap_err();
        assert_catalog_failure(wrong);
        assert_eq!(INSTALLATIONS.load(Ordering::SeqCst), 0);

        let current = catalog();
        let plan = LocalTpccPlan::compile(
            TpccRunStatementId::NewOrderSelectCustomerWarehouse,
            Arc::clone(&current),
        )
        .unwrap();
        let stale = CatalogSnapshot::for_test_with_tables(&schemas());
        let stale_error = plan.validate_catalog(&stale).unwrap_err();
        assert_catalog_failure(stale_error);
        assert_eq!(INSTALLATIONS.load(Ordering::SeqCst), 0);
        assert!(Arc::ptr_eq(plan.catalog(), &current));
    }

    #[test]
    fn diagnostics_never_expose_catalog_or_object_identity() {
        let plan = LocalTpccPlan::compile(
            TpccRunStatementId::PaymentSelectCustomersByLastName,
            catalog(),
        )
        .unwrap();
        assert_eq!(format!("{plan:?}"), "LocalTpccPlan(PA-05)");
        for diagnostic in [
            format!("{:?}", plan.catalog_identity()),
            format!("{:?}", plan.dependencies()[0]),
            format!("{:?}", plan.dependencies()[0].columns[0]),
            format!("{:?}", plan.dependencies()[0].primary_handle),
            format!("{:?}", plan.dependencies()[0].secondary_indexes[0]),
        ] {
            for forbidden in ["customer", "idx_customer", "table_id", "object_id"] {
                assert!(!diagnostic.contains(forbidden));
            }
        }
    }
}
