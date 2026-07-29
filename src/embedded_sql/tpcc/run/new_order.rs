// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Exact NO-01 through NO-09 statement flow for one NewOrder transaction.

use std::{collections::BTreeSet, convert::TryFrom};

use super::{
    aggregate::new_order_customer_warehouse_join,
    insert::execute_insert,
    inventory::{NewOrderLineCount, TpccRunStatementId},
    plan::{BoundCatalogDependency, LocalTpccPlan},
    read::{PrimaryReadWorkspace, primary_batch_get, primary_point_get},
    transaction::TpccTransactionContext,
    update::{CurrentValueWorkspace, execute_update, lock_current_rows},
    value::{DecodedRow, ResultBuilder, TypedParameters, TypedQueryResult},
};
use crate::{
    embedded_sql::{
        error::{Error, Result},
        executor::ExecutionTransaction,
        types::ErrorClass,
    },
    storage::table_group_codec::{Datum, RowHandle},
};

const MAX_NEW_ORDER_STATEMENTS: u8 = 23;
const BASE_NEW_ORDER_OBLIGATIONS: usize = 4;

#[derive(Clone)]
struct NewOrderIdentity {
    warehouse_id: i64,
    district_id: i64,
    customer_id: i64,
    order_id: Option<i64>,
    line_count: Option<NewOrderLineCount>,
    all_local: Option<bool>,
}

#[derive(Clone)]
struct NewOrderLine {
    item_id: i64,
    order_quantity: Option<i64>,
    remote: Option<bool>,
    district_info: Option<Vec<u8>>,
}

enum Phase {
    Initial,
    CustomerWarehouse(NewOrderIdentity),
    DistrictLocked(NewOrderIdentity),
    DistrictUpdated(NewOrderIdentity),
    OrderInserted(NewOrderIdentity),
    NewOrderInserted(NewOrderIdentity),
    ItemsRead {
        identity: NewOrderIdentity,
        lines: Vec<NewOrderLine>,
    },
    StocksLocked {
        identity: NewOrderIdentity,
        lines: Vec<NewOrderLine>,
        next_update: usize,
    },
    ReadyForOrderLines {
        identity: NewOrderIdentity,
        lines: Vec<NewOrderLine>,
    },
    Complete {
        line_count: NewOrderLineCount,
    },
    RollbackOnly,
}

/// Bounded cross-statement state for the pinned client NewOrder sequence.
pub(crate) struct NewOrderExecution {
    phase: Phase,
    statement_executions: u8,
}

impl Default for NewOrderExecution {
    fn default() -> Self {
        Self {
            phase: Phase::Initial,
            statement_executions: 0,
        }
    }
}

impl NewOrderExecution {
    pub(crate) async fn execute(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        workspace: &mut CurrentValueWorkspace,
        parameters: &TypedParameters,
    ) -> Result<TypedQueryResult> {
        self.statement_executions = self
            .statement_executions
            .checked_add(1)
            .filter(|count| *count <= MAX_NEW_ORDER_STATEMENTS)
            .ok_or_else(resource_limit)?;

        match plan.id() {
            TpccRunStatementId::NewOrderSelectCustomerWarehouse => {
                self.select_customer_warehouse(context, transaction, plan, parameters)
                    .await
            }
            TpccRunStatementId::NewOrderSelectDistrictForUpdate => {
                self.select_district(context, transaction, plan, workspace, parameters)
                    .await
            }
            TpccRunStatementId::NewOrderUpdateDistrict => {
                self.update_district(context, transaction, plan, workspace, parameters)
                    .await
            }
            TpccRunStatementId::NewOrderInsertOrder => {
                self.insert_order(context, transaction, plan, workspace, parameters)
                    .await
            }
            TpccRunStatementId::NewOrderInsertNewOrder => {
                self.insert_new_order(context, transaction, plan, workspace, parameters)
                    .await
            }
            TpccRunStatementId::NewOrderSelectItems(count) => {
                self.select_items(context, transaction, plan, parameters, count)
                    .await
            }
            TpccRunStatementId::NewOrderSelectStock(count) => {
                self.select_stock(context, transaction, plan, workspace, parameters, count)
                    .await
            }
            TpccRunStatementId::NewOrderUpdateStock => {
                self.update_stock(context, transaction, plan, workspace, parameters)
                    .await
            }
            TpccRunStatementId::NewOrderInsertOrderLines(count) => {
                self.insert_order_lines(context, transaction, plan, workspace, parameters, count)
                    .await
            }
            _ => Err(invalid_session_state()),
        }
    }

    pub(crate) fn validate_commit(&self, workspace: &CurrentValueWorkspace) -> Result<()> {
        let Phase::Complete { line_count } = self.phase else {
            return Err(invalid_session_state());
        };
        let line_count = usize::from(line_count.get());
        let expected_statements =
            u8::try_from(8 + line_count).map_err(|_| Error::RuntimeInvariant)?;
        let expected_obligations = BASE_NEW_ORDER_OBLIGATIONS
            .checked_add(line_count.checked_mul(2).ok_or_else(resource_limit)?)
            .ok_or_else(resource_limit)?;
        let usage = workspace.usage();
        if self.statement_executions != expected_statements
            || usage.input_key_count() != expected_obligations
            || usage.unique_lock_key_count() != expected_obligations
            || usage.mutation_count() != expected_obligations
        {
            return Err(Error::LocalTransactionInvariant);
        }
        Ok(())
    }

    async fn select_customer_warehouse(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        parameters: &TypedParameters,
    ) -> Result<TypedQueryResult> {
        if !matches!(self.phase, Phase::Initial) {
            return Err(invalid_session_state());
        }
        let identity = NewOrderIdentity {
            warehouse_id: parameter_int(parameters, 0)?,
            district_id: parameter_int(parameters, 1)?,
            customer_id: parameter_int(parameters, 2)?,
            order_id: None,
            line_count: None,
            all_local: None,
        };
        let customer_handle = int_handle(&[
            identity.warehouse_id,
            identity.district_id,
            identity.customer_id,
        ])?;
        let warehouse_handle = int_handle(&[identity.warehouse_id])?;
        let mut reads = PrimaryReadWorkspace::new(plan)?;
        let customer =
            primary_point_get(context, transaction, plan, &mut reads, 0, &customer_handle).await?;
        let warehouse =
            primary_point_get(context, transaction, plan, &mut reads, 1, &warehouse_handle).await?;
        let result = new_order_customer_warehouse_join(plan, &customer, &warehouse)?;
        self.phase = if result_has_complete_non_null_row(&result) {
            Phase::CustomerWarehouse(identity)
        } else {
            Phase::RollbackOnly
        };
        Ok(result)
    }

    async fn select_district(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        workspace: &mut CurrentValueWorkspace,
        parameters: &TypedParameters,
    ) -> Result<TypedQueryResult> {
        let Phase::CustomerWarehouse(identity) = &self.phase else {
            return Err(invalid_session_state());
        };
        validate_identity(parameters, identity, &[1, 0], None)?;
        let handle = int_handle(&[identity.warehouse_id, identity.district_id])?;
        let locked = lock_current_rows(
            context,
            transaction,
            plan,
            workspace,
            parameters,
            0,
            std::slice::from_ref(&handle),
        )
        .await?;
        let row = locked.row_for_input(workspace, 0)?;
        let result = project_rows(plan, row.into_iter(), &["d_next_o_id", "d_tax"])?;
        let Some(row) = row else {
            self.phase = Phase::RollbackOnly;
            return Ok(result);
        };
        let Some(order_id) = nullable_row_int(row, &plan.dependencies()[0], "d_next_o_id")? else {
            self.phase = Phase::RollbackOnly;
            return Ok(result);
        };
        if matches!(
            row_value(row, &plan.dependencies()[0], "d_tax")?,
            Datum::Null
        ) {
            self.phase = Phase::RollbackOnly;
            return Ok(result);
        }
        let mut identity = identity.clone();
        identity.order_id = Some(order_id);
        self.phase = Phase::DistrictLocked(identity);
        Ok(result)
    }

    async fn update_district(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        workspace: &mut CurrentValueWorkspace,
        parameters: &TypedParameters,
    ) -> Result<TypedQueryResult> {
        let Phase::DistrictLocked(identity) = &self.phase else {
            return Err(invalid_session_state());
        };
        validate_identity(parameters, identity, &[2, 1], Some(0))?;
        let handle = int_handle(&[identity.warehouse_id, identity.district_id])?;
        let result = execute_update(
            context,
            transaction,
            plan,
            workspace,
            parameters,
            0,
            std::slice::from_ref(&handle),
        )
        .await?;
        self.phase = Phase::DistrictUpdated(identity.clone());
        Ok(result)
    }

    async fn insert_order(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        workspace: &mut CurrentValueWorkspace,
        parameters: &TypedParameters,
    ) -> Result<TypedQueryResult> {
        let Phase::DistrictUpdated(identity) = &self.phase else {
            return Err(invalid_session_state());
        };
        validate_identity(parameters, identity, &[2, 1], Some(0))?;
        if parameter_int(parameters, 3)? != identity.customer_id {
            return Err(invalid_parameter());
        }
        let line_count = NewOrderLineCount::try_from(
            u8::try_from(parameter_int(parameters, 5)?).map_err(|_| invalid_parameter())?,
        )
        .map_err(|_| invalid_parameter())?;
        let all_local = match parameter_int(parameters, 6)? {
            0 => false,
            1 => true,
            _ => return Err(invalid_parameter()),
        };
        let result = execute_insert(context, transaction, plan, workspace, parameters, 0).await?;
        let mut identity = identity.clone();
        identity.line_count = Some(line_count);
        identity.all_local = Some(all_local);
        self.phase = Phase::OrderInserted(identity);
        Ok(result)
    }

    async fn insert_new_order(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        workspace: &mut CurrentValueWorkspace,
        parameters: &TypedParameters,
    ) -> Result<TypedQueryResult> {
        let Phase::OrderInserted(identity) = &self.phase else {
            return Err(invalid_session_state());
        };
        validate_identity(parameters, identity, &[2, 1], Some(0))?;
        let result = execute_insert(context, transaction, plan, workspace, parameters, 0).await?;
        self.phase = Phase::NewOrderInserted(identity.clone());
        Ok(result)
    }

    async fn select_items(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        parameters: &TypedParameters,
        count: NewOrderLineCount,
    ) -> Result<TypedQueryResult> {
        let Phase::NewOrderInserted(identity) = &self.phase else {
            return Err(invalid_session_state());
        };
        require_line_count(identity, count)?;
        let item_ids = parameter_ints(parameters)?;
        validate_item_ids(&item_ids)?;
        let handles = item_ids
            .iter()
            .map(|item_id| int_handle(&[*item_id]))
            .collect::<Result<Vec<_>>>()?;
        let mut reads = PrimaryReadWorkspace::new(plan)?;
        let rows = primary_batch_get(context, transaction, plan, &mut reads, 0, &handles).await?;
        let result = project_rows(
            plan,
            rows.unique_rows(),
            &["i_price", "i_name", "i_data", "i_id"],
        )?;
        let complete = item_ids.iter().enumerate().all(|(index, item_id)| {
            rows.row_for_input(index).is_some_and(|row| {
                *item_id > 0
                    && ["i_price", "i_name", "i_data", "i_id"].iter().all(|name| {
                        row_value(row, &plan.dependencies()[0], name)
                            .is_ok_and(|value| !matches!(value, Datum::Null))
                    })
            })
        });
        if !complete {
            self.phase = Phase::RollbackOnly;
            return Ok(result);
        }
        let lines = item_ids
            .into_iter()
            .map(|item_id| NewOrderLine {
                item_id,
                order_quantity: None,
                remote: None,
                district_info: None,
            })
            .collect();
        self.phase = Phase::ItemsRead {
            identity: identity.clone(),
            lines,
        };
        Ok(result)
    }

    async fn select_stock(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        workspace: &mut CurrentValueWorkspace,
        parameters: &TypedParameters,
        count: NewOrderLineCount,
    ) -> Result<TypedQueryResult> {
        let Phase::ItemsRead { identity, lines } = &self.phase else {
            return Err(invalid_session_state());
        };
        require_line_count(identity, count)?;
        if lines.len() != usize::from(count.get()) {
            return Err(Error::RuntimeInvariant);
        }
        let mut handles = Vec::with_capacity(lines.len());
        for (index, line) in lines.iter().enumerate() {
            let offset = index.checked_mul(2).ok_or_else(resource_limit)?;
            let warehouse_id = parameter_int(parameters, offset)?;
            let item_id = parameter_int(parameters, offset + 1)?;
            if warehouse_id != identity.warehouse_id || item_id != line.item_id {
                return Err(invalid_parameter());
            }
            handles.push(int_handle(&[warehouse_id, item_id])?);
        }
        let locked = lock_current_rows(
            context,
            transaction,
            plan,
            workspace,
            parameters,
            0,
            &handles,
        )
        .await?;
        let dependency = &plan.dependencies()[0];
        let rows = (0..lines.len())
            .map(|index| locked.row_for_input(workspace, index))
            .collect::<Result<Vec<_>>>()?;
        let result = project_rows(
            plan,
            rows.iter().filter_map(|row| *row),
            &[
                "s_i_id",
                "s_quantity",
                "s_data",
                "s_dist_01",
                "s_dist_02",
                "s_dist_03",
                "s_dist_04",
                "s_dist_05",
                "s_dist_06",
                "s_dist_07",
                "s_dist_08",
                "s_dist_09",
                "s_dist_10",
            ],
        )?;
        let district_column = district_info_column(identity.district_id)?;
        let mut next_lines = lines.clone();
        for (index, row) in rows.into_iter().enumerate() {
            let Some(row) = row else {
                self.phase = Phase::RollbackOnly;
                return Ok(result);
            };
            if ["s_i_id", "s_quantity", "s_data"]
                .iter()
                .any(|name| matches!(row_value(row, dependency, name), Ok(Datum::Null)))
            {
                self.phase = Phase::RollbackOnly;
                return Ok(result);
            }
            let Datum::Bytes(district_info) = row_value(row, dependency, district_column)? else {
                self.phase = Phase::RollbackOnly;
                return Ok(result);
            };
            next_lines[index].district_info = Some(district_info.clone());
        }
        self.phase = Phase::StocksLocked {
            identity: identity.clone(),
            lines: next_lines,
            next_update: 0,
        };
        Ok(result)
    }

    async fn update_stock(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        workspace: &mut CurrentValueWorkspace,
        parameters: &TypedParameters,
    ) -> Result<TypedQueryResult> {
        let Phase::StocksLocked {
            identity,
            lines,
            next_update,
        } = &self.phase
        else {
            return Err(invalid_session_state());
        };
        let line = lines.get(*next_update).ok_or(Error::RuntimeInvariant)?;
        let order_quantity = parameter_int(parameters, 1)?;
        let remote = match parameter_int(parameters, 2)? {
            0 => false,
            1 => true,
            _ => return Err(invalid_parameter()),
        };
        if parameter_int(parameters, 3)? != line.item_id
            || parameter_int(parameters, 4)? != identity.warehouse_id
        {
            return Err(invalid_parameter());
        }
        let handle = int_handle(&[identity.warehouse_id, line.item_id])?;
        let result = execute_update(
            context,
            transaction,
            plan,
            workspace,
            parameters,
            0,
            std::slice::from_ref(&handle),
        )
        .await?;
        let mut next_lines = lines.clone();
        next_lines[*next_update].order_quantity = Some(order_quantity);
        next_lines[*next_update].remote = Some(remote);
        let next_update = next_update.checked_add(1).ok_or_else(resource_limit)?;
        self.phase = if next_update == next_lines.len() {
            Phase::ReadyForOrderLines {
                identity: identity.clone(),
                lines: next_lines,
            }
        } else {
            Phase::StocksLocked {
                identity: identity.clone(),
                lines: next_lines,
                next_update,
            }
        };
        Ok(result)
    }

    async fn insert_order_lines(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        workspace: &mut CurrentValueWorkspace,
        parameters: &TypedParameters,
        count: NewOrderLineCount,
    ) -> Result<TypedQueryResult> {
        let Phase::ReadyForOrderLines { identity, lines } = &self.phase else {
            return Err(invalid_session_state());
        };
        require_line_count(identity, count)?;
        if lines.len() != usize::from(count.get()) {
            return Err(Error::RuntimeInvariant);
        }
        let order_id = identity.order_id.ok_or(Error::RuntimeInvariant)?;
        let mut observed_remote = false;
        for (index, line) in lines.iter().enumerate() {
            let offset = index.checked_mul(9).ok_or_else(resource_limit)?;
            let supply_warehouse_id = parameter_int(parameters, offset + 5)?;
            let remote = supply_warehouse_id != identity.warehouse_id;
            observed_remote |= remote;
            if parameter_int(parameters, offset)? != order_id
                || parameter_int(parameters, offset + 1)? != identity.district_id
                || parameter_int(parameters, offset + 2)? != identity.warehouse_id
                || parameter_int(parameters, offset + 3)?
                    != i64::try_from(index + 1).map_err(|_| Error::RuntimeInvariant)?
                || parameter_int(parameters, offset + 4)? != line.item_id
                || parameter_int(parameters, offset + 6)?
                    != line.order_quantity.ok_or(Error::RuntimeInvariant)?
                || remote != line.remote.ok_or(Error::RuntimeInvariant)?
                || parameter_bytes(parameters, offset + 8)?
                    != line
                        .district_info
                        .as_deref()
                        .ok_or(Error::RuntimeInvariant)?
            {
                return Err(invalid_parameter());
            }
        }
        if identity.all_local.ok_or(Error::RuntimeInvariant)? == observed_remote {
            return Err(invalid_parameter());
        }
        let result = execute_insert(context, transaction, plan, workspace, parameters, 0).await?;
        self.phase = Phase::Complete { line_count: count };
        Ok(result)
    }
}

fn validate_identity(
    parameters: &TypedParameters,
    identity: &NewOrderIdentity,
    warehouse_district_indexes: &[usize; 2],
    order_index: Option<usize>,
) -> Result<()> {
    if parameter_int(parameters, warehouse_district_indexes[0])? != identity.warehouse_id
        || parameter_int(parameters, warehouse_district_indexes[1])? != identity.district_id
        || order_index
            .is_some_and(|index| parameter_int(parameters, index).ok() != identity.order_id)
    {
        return Err(invalid_parameter());
    }
    Ok(())
}

fn require_line_count(identity: &NewOrderIdentity, count: NewOrderLineCount) -> Result<()> {
    if identity.line_count != Some(count) {
        return Err(invalid_parameter());
    }
    Ok(())
}

fn validate_item_ids(item_ids: &[i64]) -> Result<()> {
    let mut seen = BTreeSet::new();
    for (index, item_id) in item_ids.iter().copied().enumerate() {
        if item_id == -1 {
            if index + 1 != item_ids.len() {
                return Err(invalid_parameter());
            }
            continue;
        }
        if item_id <= 0 || !seen.insert(item_id) {
            return Err(invalid_parameter());
        }
    }
    Ok(())
}

fn project_rows<'a>(
    plan: &LocalTpccPlan,
    rows: impl IntoIterator<Item = &'a DecodedRow>,
    columns: &[&str],
) -> Result<TypedQueryResult> {
    let dependency = plan.dependencies().first().ok_or(Error::RuntimeInvariant)?;
    if columns.len() != plan.result().columns.len() {
        return Err(Error::RuntimeInvariant);
    }
    let mut result = ResultBuilder::new(plan)?;
    for row in rows {
        result.push(
            columns
                .iter()
                .map(|name| row_value(row, dependency, name).cloned())
                .collect::<Result<Vec<_>>>()?,
        )?;
    }
    Ok(result.finish())
}

fn row_value<'a>(
    row: &'a DecodedRow,
    dependency: &BoundCatalogDependency,
    name: &str,
) -> Result<&'a Datum> {
    let column = dependency
        .columns
        .iter()
        .find(|column| column.name == name)
        .copied()
        .ok_or(Error::RuntimeInvariant)?;
    row.value(dependency, column)
}

fn nullable_row_int(
    row: &DecodedRow,
    dependency: &BoundCatalogDependency,
    name: &str,
) -> Result<Option<i64>> {
    match row_value(row, dependency, name)? {
        Datum::Int(value) => Ok(Some(*value)),
        Datum::Null => Ok(None),
        _ => Err(Error::LocalTransactionInvariant),
    }
}

fn result_has_complete_non_null_row(result: &TypedQueryResult) -> bool {
    matches!(result.rows(), [row] if row.iter().all(|value| !matches!(value, Datum::Null)))
}

fn parameter_int(parameters: &TypedParameters, index: usize) -> Result<i64> {
    match parameters.values().get(index).map(|value| value.datum()) {
        Some(Datum::Int(value)) => Ok(*value),
        _ => Err(invalid_parameter()),
    }
}

fn parameter_ints(parameters: &TypedParameters) -> Result<Vec<i64>> {
    (0..parameters.values().len())
        .map(|index| parameter_int(parameters, index))
        .collect()
}

fn parameter_bytes(parameters: &TypedParameters, index: usize) -> Result<&[u8]> {
    match parameters.values().get(index).map(|value| value.datum()) {
        Some(Datum::Bytes(value)) => Ok(value),
        _ => Err(invalid_parameter()),
    }
}

fn int_handle(values: &[i64]) -> Result<RowHandle> {
    RowHandle::clustered(values.iter().copied().map(Datum::Int).collect())
        .map_err(|_| invalid_parameter())
}

fn district_info_column(district_id: i64) -> Result<&'static str> {
    match district_id {
        1 => Ok("s_dist_01"),
        2 => Ok("s_dist_02"),
        3 => Ok("s_dist_03"),
        4 => Ok("s_dist_04"),
        5 => Ok("s_dist_05"),
        6 => Ok("s_dist_06"),
        7 => Ok("s_dist_07"),
        8 => Ok("s_dist_08"),
        9 => Ok("s_dist_09"),
        10 => Ok("s_dist_10"),
        _ => Err(invalid_parameter()),
    }
}

fn invalid_parameter() -> Error {
    Error::InvalidInput {
        class: ErrorClass::InvalidParameter,
    }
}

fn invalid_session_state() -> Error {
    Error::InvalidInput {
        class: ErrorClass::InvalidSessionState,
    }
}

fn resource_limit() -> Error {
    Error::InvalidInput {
        class: ErrorClass::ResourceLimit,
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeMap,
        str::FromStr,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };

    use futures::{executor::block_on, future::BoxFuture};
    use opensrv_mysql::ValueInner;
    use tidb_query_datatype::{
        codec::mysql::{Decimal, RoundMode, Time},
        expr::EvalContext,
    };
    use txn_types::{Key, KvPair, TimeStamp};

    use super::*;
    use crate::{
        embedded_sql::{
            catalog::snapshot::CatalogSnapshot,
            executor::CommitEvidence,
            tpcc::{
                run::inventory::MAX_TPCC_RUN_WORKSPACE_BYTES,
                schema::{TPCC_TABLES, table_schema},
            },
            types::RowErrorKind,
        },
        storage::{
            local_txn::{
                PessimisticLockBatchResult, PessimisticLockRequest, PinnedTableGroup,
                PostApplyPinStatus, ScanRequest,
            },
            table_group_codec::{ColumnTypeTag, encode_row_handle, encode_row_value},
        },
    };

    const WAREHOUSE_ID: i64 = 1;
    const DISTRICT_ID: i64 = 2;
    const CUSTOMER_ID: i64 = 3;
    const ORDER_ID: i64 = 3_001;
    const INITIAL_STOCK_QUANTITY: i64 = 20;
    const DISTRICT_INFO: &[u8] = b"district-info";

    #[derive(Clone, Copy)]
    enum LockFailure {
        Duplicate,
        Conflict,
    }

    struct FakeTransaction {
        group: PinnedTableGroup,
        start_ts: TimeStamp,
        snapshot_values: BTreeMap<Vec<u8>, Vec<u8>>,
        lock_values: BTreeMap<Vec<u8>, Vec<u8>>,
        locked_keys: BTreeSet<Vec<u8>>,
        mutations: BTreeMap<Vec<u8>, Vec<u8>>,
        mutation_calls: usize,
        lock_attempts: usize,
        lock_failure: Option<(usize, LockFailure)>,
        rollbacks: Arc<AtomicUsize>,
    }

    impl FakeTransaction {
        fn new(catalog: &CatalogSnapshot) -> Self {
            Self {
                group: PinnedTableGroup::for_test(1, 1, catalog.versions().metadata, 1),
                start_ts: TimeStamp::new(100),
                snapshot_values: BTreeMap::new(),
                lock_values: BTreeMap::new(),
                locked_keys: BTreeSet::new(),
                mutations: BTreeMap::new(),
                mutation_calls: 0,
                lock_attempts: 0,
                lock_failure: None,
                rollbacks: Arc::new(AtomicUsize::new(0)),
            }
        }

        fn record_mutation(&mut self, key: Key, value: Vec<u8>) -> Result<()> {
            if self
                .mutations
                .insert(key.as_encoded().to_vec(), value)
                .is_some()
            {
                return Err(Error::RuntimeInvariant);
            }
            self.mutation_calls = self
                .mutation_calls
                .checked_add(1)
                .ok_or(Error::RuntimeInvariant)?;
            Ok(())
        }
    }

    impl ExecutionTransaction for FakeTransaction {
        fn start_ts(&self) -> TimeStamp {
            self.start_ts
        }

        fn group(&self) -> &PinnedTableGroup {
            &self.group
        }

        fn validate_locality(&self) -> Result<()> {
            Ok(())
        }

        fn keyspace_id(&self) -> u32 {
            self.group.keyspace_id()
        }

        fn get(&mut self, key: Key) -> BoxFuture<'_, Result<Option<Vec<u8>>>> {
            let value = self.snapshot_values.get(key.as_encoded()).cloned();
            Box::pin(futures::future::ready(Ok(value)))
        }

        fn scan(&mut self, _request: ScanRequest) -> BoxFuture<'_, Result<Vec<KvPair>>> {
            Box::pin(futures::future::ready(Err(Error::RuntimeInvariant)))
        }

        fn acquire_pessimistic_locks(
            &mut self,
            request: PessimisticLockRequest,
        ) -> BoxFuture<'_, Result<PessimisticLockBatchResult>> {
            self.lock_attempts += 1;
            if let Some((attempt, failure)) = self.lock_failure {
                if self.lock_attempts == attempt {
                    let error = match failure {
                        LockFailure::Duplicate => Error::Row {
                            kind: RowErrorKind::Duplicate,
                        },
                        LockFailure::Conflict => Error::LocalTransactionInvariant,
                    };
                    return Box::pin(futures::future::ready(Err(error)));
                }
            }
            let keys = request.encoded_keys_for_test();
            let values = keys
                .iter()
                .map(|key| self.lock_values.get(key).cloned())
                .collect();
            let result = PessimisticLockBatchResult::for_test(
                &request,
                values,
                MAX_TPCC_RUN_WORKSPACE_BYTES,
            )
            .map_err(|_| Error::RuntimeInvariant);
            if result.is_ok() {
                self.locked_keys.extend(keys);
            }
            Box::pin(futures::future::ready(result))
        }

        fn put(&mut self, key: Key, value: Vec<u8>) -> Result<()> {
            self.record_mutation(key, value)
        }

        fn insert(&mut self, key: Key, value: Vec<u8>) -> Result<()> {
            self.record_mutation(key, value)
        }

        fn delete(&mut self, _key: Key) -> Result<()> {
            Err(Error::RuntimeInvariant)
        }

        fn commit(self: Box<Self>) -> BoxFuture<'static, Result<CommitEvidence>> {
            let mutation_keys = self.mutations.keys().cloned().collect::<BTreeSet<_>>();
            Box::pin(futures::future::ready(
                if self.locked_keys == mutation_keys
                    && self.mutation_calls == self.mutations.len()
                    && !mutation_keys.is_empty()
                {
                    Ok(CommitEvidence::OnePhase {
                        post_apply_pin: PostApplyPinStatus::Current,
                    })
                } else {
                    Err(Error::LocalTransactionInvariant)
                },
            ))
        }

        fn rollback(self: Box<Self>) -> BoxFuture<'static, Result<()>> {
            self.rollbacks.fetch_add(1, Ordering::SeqCst);
            Box::pin(futures::future::ready(Ok(())))
        }
    }

    struct Fixture {
        catalog: Arc<CatalogSnapshot>,
        transaction: FakeTransaction,
        flow: super::super::coordinator::TpccRunTransaction,
        line_count: NewOrderLineCount,
        item_ids: Vec<i64>,
        order_quantities: Vec<i64>,
        remote_line: Option<usize>,
        invalid_item: bool,
    }

    impl Fixture {
        fn new(line_count: u8, remote_line: Option<usize>, invalid_item: bool) -> Self {
            let line_count = NewOrderLineCount::try_from(line_count).unwrap();
            assert!(remote_line.is_none_or(|index| index < usize::from(line_count.get())));
            let catalog = catalog();
            let mut transaction = FakeTransaction::new(&catalog);
            let mut item_ids = (0..line_count.get())
                .map(|index| 100 + i64::from(index))
                .collect::<Vec<_>>();
            if invalid_item {
                *item_ids.last_mut().unwrap() = -1;
            }
            let order_quantities = (0..line_count.get())
                .map(|index| 1 + i64::from(index % 10))
                .collect::<Vec<_>>();
            seed_rows(&catalog, &mut transaction, &item_ids);
            Self {
                catalog,
                transaction,
                flow: super::super::coordinator::TpccRunTransaction::default(),
                line_count,
                item_ids,
                order_quantities,
                remote_line,
                invalid_item,
            }
        }

        fn execute(
            &mut self,
            id: TpccRunStatementId,
            values: impl IntoIterator<Item = ValueInner<'static>>,
        ) -> Result<TypedQueryResult> {
            let plan = plan(&self.catalog, id);
            let parameters = TypedParameters::own(plan.parameters(), values, 1024 * 1024).unwrap();
            block_on(self.flow.execute(&mut self.transaction, &plan, &parameters))
        }

        fn run(&mut self) -> Result<TypedQueryResult> {
            let customer = self.execute(
                TpccRunStatementId::NewOrderSelectCustomerWarehouse,
                [
                    ValueInner::Int(WAREHOUSE_ID),
                    ValueInner::Int(DISTRICT_ID),
                    ValueInner::Int(CUSTOMER_ID),
                ],
            )?;
            assert_eq!(customer.rows().len(), 1);

            let district = self.execute(
                TpccRunStatementId::NewOrderSelectDistrictForUpdate,
                [ValueInner::Int(DISTRICT_ID), ValueInner::Int(WAREHOUSE_ID)],
            )?;
            assert_eq!(district.rows().len(), 1);
            self.execute(
                TpccRunStatementId::NewOrderUpdateDistrict,
                [
                    ValueInner::Int(ORDER_ID),
                    ValueInner::Int(DISTRICT_ID),
                    ValueInner::Int(WAREHOUSE_ID),
                ],
            )?;

            let all_local = i64::from(self.remote_line.is_none());
            self.execute(
                TpccRunStatementId::NewOrderInsertOrder,
                [
                    ValueInner::Int(ORDER_ID),
                    ValueInner::Int(DISTRICT_ID),
                    ValueInner::Int(WAREHOUSE_ID),
                    ValueInner::Int(CUSTOMER_ID),
                    ValueInner::Bytes(b"2026-07-27 12:34:56"),
                    ValueInner::Int(i64::from(self.line_count.get())),
                    ValueInner::Int(all_local),
                ],
            )?;
            self.execute(
                TpccRunStatementId::NewOrderInsertNewOrder,
                [
                    ValueInner::Int(ORDER_ID),
                    ValueInner::Int(DISTRICT_ID),
                    ValueInner::Int(WAREHOUSE_ID),
                ],
            )?;

            let item_values = self
                .item_ids
                .iter()
                .copied()
                .map(ValueInner::Int)
                .collect::<Vec<_>>();
            let items = self.execute(
                TpccRunStatementId::NewOrderSelectItems(self.line_count),
                item_values,
            )?;
            if self.invalid_item {
                return Ok(items);
            }
            assert_eq!(items.rows().len(), usize::from(self.line_count.get()));

            let mut stock_values = Vec::with_capacity(self.item_ids.len() * 2);
            for item_id in self.item_ids.iter().copied() {
                stock_values.extend([ValueInner::Int(WAREHOUSE_ID), ValueInner::Int(item_id)]);
            }
            let stocks = self.execute(
                TpccRunStatementId::NewOrderSelectStock(self.line_count),
                stock_values,
            )?;
            assert_eq!(stocks.rows().len(), usize::from(self.line_count.get()));

            for index in 0..self.item_ids.len() {
                let item_id = self.item_ids[index];
                let order_quantity = self.order_quantities[index];
                let mut new_quantity = INITIAL_STOCK_QUANTITY - order_quantity;
                if new_quantity < 10 {
                    new_quantity += 91;
                }
                let remote = i64::from(self.remote_line == Some(index));
                self.execute(
                    TpccRunStatementId::NewOrderUpdateStock,
                    [
                        ValueInner::Int(new_quantity),
                        ValueInner::Int(order_quantity),
                        ValueInner::Int(remote),
                        ValueInner::Int(item_id),
                        ValueInner::Int(WAREHOUSE_ID),
                    ],
                )?;
            }

            let mut order_line_values = Vec::with_capacity(self.item_ids.len() * 9);
            for index in 0..self.item_ids.len() {
                let supply_warehouse = if self.remote_line == Some(index) {
                    WAREHOUSE_ID + 1
                } else {
                    WAREHOUSE_ID
                };
                order_line_values.extend([
                    ValueInner::Int(ORDER_ID),
                    ValueInner::Int(DISTRICT_ID),
                    ValueInner::Int(WAREHOUSE_ID),
                    ValueInner::Int(i64::try_from(index + 1).unwrap()),
                    ValueInner::Int(self.item_ids[index]),
                    ValueInner::Int(supply_warehouse),
                    ValueInner::Int(self.order_quantities[index]),
                    ValueInner::Bytes(b"1.00"),
                    ValueInner::Bytes(DISTRICT_INFO),
                ]);
            }
            self.execute(
                TpccRunStatementId::NewOrderInsertOrderLines(self.line_count),
                order_line_values,
            )
        }
    }

    fn catalog() -> Arc<CatalogSnapshot> {
        CatalogSnapshot::for_test_with_sequential_table_versions(
            &TPCC_TABLES.iter().collect::<Vec<_>>(),
        )
    }

    fn plan(catalog: &Arc<CatalogSnapshot>, id: TpccRunStatementId) -> LocalTpccPlan {
        LocalTpccPlan::compile(id, Arc::clone(catalog)).unwrap()
    }

    fn decimal(value: &str) -> Decimal {
        Decimal::from_str(value).unwrap()
    }

    fn datetime(value: &str) -> Time {
        Time::parse_datetime(&mut EvalContext::default(), value, 0, false).unwrap()
    }

    fn default_value(column: crate::storage::table_group_codec::ColumnDescriptor) -> Datum {
        match column.column_type().tag() {
            ColumnTypeTag::Int => Datum::Int(1),
            ColumnTypeTag::Decimal => Datum::Decimal(
                Decimal::zero()
                    .round(
                        column.column_type().scale().unwrap() as i8,
                        RoundMode::HalfEven,
                    )
                    .unwrap(),
            ),
            ColumnTypeTag::DateTime => Datum::DateTime(datetime("2026-07-27 10:00:00")),
            ColumnTypeTag::Char | ColumnTypeTag::VarChar => Datum::Bytes(b"x".to_vec()),
        }
    }

    fn encoded_row(
        plan: &LocalTpccPlan,
        dependency_index: usize,
        row_handle: &RowHandle,
        overrides: &[(&str, Datum)],
    ) -> (Vec<u8>, Vec<u8>) {
        let dependency = &plan.dependencies()[dependency_index];
        let schema = table_schema(dependency.table.name()).unwrap();
        let mut values = dependency
            .row_columns
            .iter()
            .copied()
            .map(default_value)
            .collect::<Vec<_>>();
        let RowHandle::Clustered(handle_values) = row_handle else {
            panic!("test rows use clustered handles");
        };
        for (primary, value) in dependency.primary_columns.iter().zip(handle_values) {
            let index = dependency
                .row_columns
                .iter()
                .position(|column| column.column_id() == primary.column_id())
                .unwrap();
            values[index] = value.clone();
        }
        for (name, value) in overrides {
            let index = schema
                .columns
                .iter()
                .position(|column| column.name == *name)
                .unwrap();
            values[index] = value.clone();
        }
        let encoded_handle = encode_row_handle(&dependency.primary_columns, row_handle).unwrap();
        let key = plan
            .catalog()
            .codec()
            .unwrap()
            .row_key(
                dependency.table_id,
                dependency.partition_id,
                &encoded_handle,
            )
            .unwrap();
        let value =
            encode_row_value(dependency.versions.schema, &dependency.row_columns, &values).unwrap();
        (key.into_encoded(), value)
    }

    fn seed_snapshot_row(
        transaction: &mut FakeTransaction,
        plan: &LocalTpccPlan,
        dependency_index: usize,
        row_handle: &RowHandle,
        overrides: &[(&str, Datum)],
    ) {
        let (key, value) = encoded_row(plan, dependency_index, row_handle, overrides);
        assert!(transaction.snapshot_values.insert(key, value).is_none());
    }

    fn seed_lock_row(
        transaction: &mut FakeTransaction,
        plan: &LocalTpccPlan,
        row_handle: &RowHandle,
        overrides: &[(&str, Datum)],
    ) {
        let (key, value) = encoded_row(plan, 0, row_handle, overrides);
        assert!(transaction.lock_values.insert(key, value).is_none());
    }

    fn seed_rows(
        catalog: &Arc<CatalogSnapshot>,
        transaction: &mut FakeTransaction,
        item_ids: &[i64],
    ) {
        let customer_warehouse = plan(catalog, TpccRunStatementId::NewOrderSelectCustomerWarehouse);
        seed_snapshot_row(
            transaction,
            &customer_warehouse,
            0,
            &int_handle(&[WAREHOUSE_ID, DISTRICT_ID, CUSTOMER_ID]).unwrap(),
            &[
                ("c_discount", Datum::Decimal(decimal("0.1000"))),
                ("c_last", Datum::Bytes(b"CUSTOMER".to_vec())),
                ("c_credit", Datum::Bytes(b"GC".to_vec())),
            ],
        );
        seed_snapshot_row(
            transaction,
            &customer_warehouse,
            1,
            &int_handle(&[WAREHOUSE_ID]).unwrap(),
            &[("w_tax", Datum::Decimal(decimal("0.0500")))],
        );

        let district = plan(catalog, TpccRunStatementId::NewOrderSelectDistrictForUpdate);
        seed_lock_row(
            transaction,
            &district,
            &int_handle(&[WAREHOUSE_ID, DISTRICT_ID]).unwrap(),
            &[
                ("d_next_o_id", Datum::Int(ORDER_ID)),
                ("d_tax", Datum::Decimal(decimal("0.1000"))),
            ],
        );

        let line_count =
            NewOrderLineCount::try_from(u8::try_from(item_ids.len()).unwrap()).unwrap();
        let items = plan(catalog, TpccRunStatementId::NewOrderSelectItems(line_count));
        let stocks = plan(catalog, TpccRunStatementId::NewOrderSelectStock(line_count));
        for item_id in item_ids.iter().copied().filter(|item_id| *item_id > 0) {
            seed_snapshot_row(
                transaction,
                &items,
                0,
                &int_handle(&[item_id]).unwrap(),
                &[
                    ("i_price", Datum::Decimal(decimal("1.00"))),
                    ("i_name", Datum::Bytes(b"item".to_vec())),
                    ("i_data", Datum::Bytes(b"data".to_vec())),
                ],
            );
            seed_lock_row(
                transaction,
                &stocks,
                &int_handle(&[WAREHOUSE_ID, item_id]).unwrap(),
                &[
                    ("s_quantity", Datum::Int(INITIAL_STOCK_QUANTITY)),
                    ("s_ytd", Datum::Int(0)),
                    ("s_order_cnt", Datum::Int(0)),
                    ("s_remote_cnt", Datum::Int(0)),
                    ("s_data", Datum::Bytes(b"data".to_vec())),
                    ("s_dist_02", Datum::Bytes(DISTRICT_INFO.to_vec())),
                ],
            );
        }
    }

    fn decode_mutation(
        transaction: &FakeTransaction,
        plan: &LocalTpccPlan,
        row_handle: &RowHandle,
    ) -> DecodedRow {
        let dependency = &plan.dependencies()[0];
        let encoded_handle = encode_row_handle(&dependency.primary_columns, row_handle).unwrap();
        let key = plan
            .catalog()
            .codec()
            .unwrap()
            .row_key(
                dependency.table_id,
                dependency.partition_id,
                &encoded_handle,
            )
            .unwrap();
        DecodedRow::decode(
            dependency,
            &encoded_handle,
            transaction.mutations.get(key.as_encoded()).unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn all_new_order_arities_complete_with_exact_obligations_and_one_phase_commit() {
        for line_count in NewOrderLineCount::MIN.get()..=NewOrderLineCount::MAX.get() {
            let mut fixture = Fixture::new(line_count, None, false);
            let result = fixture.run().unwrap();
            assert_eq!(result.affected_rows(), u64::from(line_count));
            assert_eq!(
                fixture.flow.validate_commit().unwrap(),
                super::super::coordinator::CommitExpectation::OnePhase
            );
            let expected = BASE_NEW_ORDER_OBLIGATIONS + usize::from(line_count) * 2;
            assert_eq!(fixture.transaction.locked_keys.len(), expected);
            assert_eq!(fixture.transaction.mutations.len(), expected);
            assert_eq!(fixture.transaction.mutation_calls, expected);
            assert!(matches!(
                block_on(Box::new(fixture.transaction).commit()).unwrap(),
                CommitEvidence::OnePhase { .. }
            ));
        }
    }

    #[test]
    fn remote_supply_updates_remote_count_and_requires_non_local_order_flag() {
        let remote_line = 2;
        let mut fixture = Fixture::new(NewOrderLineCount::MIN.get(), Some(remote_line), false);
        fixture.run().unwrap();
        fixture.flow.validate_commit().unwrap();

        let update = plan(&fixture.catalog, TpccRunStatementId::NewOrderUpdateStock);
        let remote = decode_mutation(
            &fixture.transaction,
            &update,
            &int_handle(&[WAREHOUSE_ID, fixture.item_ids[remote_line]]).unwrap(),
        );
        assert_eq!(
            nullable_row_int(&remote, &update.dependencies()[0], "s_remote_cnt").unwrap(),
            Some(1)
        );
        let local = decode_mutation(
            &fixture.transaction,
            &update,
            &int_handle(&[WAREHOUSE_ID, fixture.item_ids[0]]).unwrap(),
        );
        assert_eq!(
            nullable_row_int(&local, &update.dependencies()[0], "s_remote_cnt").unwrap(),
            Some(0)
        );
    }

    #[test]
    fn duplicate_order_and_stock_lock_conflict_cannot_reach_commit() {
        for (attempt, failure, expected_class) in [
            (2, LockFailure::Duplicate, ErrorClass::InvalidParameter),
            (4, LockFailure::Conflict, ErrorClass::LocalTransaction),
        ] {
            let mut fixture = Fixture::new(NewOrderLineCount::MIN.get(), None, false);
            fixture.transaction.lock_failure = Some((attempt, failure));
            assert_eq!(fixture.run().unwrap_err().class(), expected_class);
            fixture.flow.validate_commit().unwrap_err();
            let rollbacks = Arc::clone(&fixture.transaction.rollbacks);
            block_on(Box::new(fixture.transaction).rollback()).unwrap();
            assert_eq!(rollbacks.load(Ordering::SeqCst), 1);
        }
    }

    #[test]
    fn invalid_final_item_returns_missing_result_and_requires_rollback() {
        let mut fixture = Fixture::new(NewOrderLineCount::MIN.get(), None, true);
        let result = fixture.run().unwrap();
        assert_eq!(
            result.rows().len(),
            usize::from(NewOrderLineCount::MIN.get()) - 1
        );
        fixture.flow.validate_commit().unwrap_err();
        let rollbacks = Arc::clone(&fixture.transaction.rollbacks);
        block_on(Box::new(fixture.transaction).rollback()).unwrap();
        assert_eq!(rollbacks.load(Ordering::SeqCst), 1);
    }
}
