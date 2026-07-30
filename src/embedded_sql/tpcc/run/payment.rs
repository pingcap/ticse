// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Exact PA-01 through PA-10 statement flow for one Payment transaction.

use super::{
    index::{
        SecondaryIndexDirection, SecondaryIndexOptions, SecondaryIndexWorkspace,
        secondary_index_prefix_cursor,
    },
    insert::execute_insert,
    inventory::TpccRunStatementId,
    plan::{BoundCatalogDependency, LocalTpccPlan},
    read::{PrimaryReadWorkspace, primary_point_get},
    transaction::TpccTransactionContext,
    update::{CurrentValueWorkspace, execute_update, lock_current_rows},
    value::{DecodedRow, ResultBuilder, TypedParameters, TypedQueryResult},
};
use crate::{
    embedded_sql::{
        error::{Error, Result},
        executor::ExecutionTransaction,
        types::{ErrorClass, RowErrorKind},
    },
    storage::table_group_codec::{Datum, RowHandle},
};

const MAX_PAYMENT_STATEMENTS: u8 = 9;
const PAYMENT_OBLIGATIONS: usize = 6;
const CUSTOMER_PAGE_KEYS: usize = 256;

#[derive(Clone)]
struct CustomerState {
    warehouse_id: i64,
    district_id: i64,
    customer_id: i64,
    selected_by_last_name: bool,
    bad_credit: Option<bool>,
    current_data: Option<Vec<u8>>,
}

#[derive(Clone)]
struct PaymentState {
    warehouse_id: i64,
    district_id: i64,
    amount: Datum,
    district_name: Option<Vec<u8>>,
    warehouse_name: Option<Vec<u8>>,
    customer: Option<CustomerState>,
}

enum Phase {
    Initial,
    DistrictUpdated(PaymentState),
    DistrictSelected(PaymentState),
    WarehouseUpdated(PaymentState),
    WarehouseSelected(PaymentState),
    CustomerSelected(PaymentState),
    CustomerLocked(PaymentState),
    CustomerDataSelected(PaymentState),
    CustomerUpdated(PaymentState),
    Complete {
        selected_by_last_name: bool,
        bad_credit: bool,
    },
    RollbackOnly,
}

/// Bounded cross-statement state for the pinned client Payment sequence.
pub(crate) struct PaymentExecution {
    phase: Phase,
    statement_executions: u8,
}

impl Default for PaymentExecution {
    fn default() -> Self {
        Self {
            phase: Phase::Initial,
            statement_executions: 0,
        }
    }
}

impl PaymentExecution {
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
            .filter(|count| *count <= MAX_PAYMENT_STATEMENTS)
            .ok_or_else(resource_limit)?;

        match plan.id() {
            TpccRunStatementId::PaymentUpdateDistrict => {
                self.update_district(context, transaction, plan, workspace, parameters)
                    .await
            }
            TpccRunStatementId::PaymentSelectDistrict => {
                self.select_district(context, transaction, plan, parameters)
                    .await
            }
            TpccRunStatementId::PaymentUpdateWarehouse => {
                self.update_warehouse(context, transaction, plan, workspace, parameters)
                    .await
            }
            TpccRunStatementId::PaymentSelectWarehouse => {
                self.select_warehouse(context, transaction, plan, parameters)
                    .await
            }
            TpccRunStatementId::PaymentSelectCustomersByLastName => {
                self.select_customer_by_last_name(context, transaction, plan, parameters)
                    .await
            }
            TpccRunStatementId::PaymentSelectCustomerForUpdate => {
                self.select_customer_for_update(context, transaction, plan, workspace, parameters)
                    .await
            }
            TpccRunStatementId::PaymentSelectCustomerData => {
                self.select_customer_data(context, transaction, plan, workspace, parameters)
                    .await
            }
            TpccRunStatementId::PaymentUpdateCustomerWithData => {
                self.update_customer(context, transaction, plan, workspace, parameters, true)
                    .await
            }
            TpccRunStatementId::PaymentUpdateCustomer => {
                self.update_customer(context, transaction, plan, workspace, parameters, false)
                    .await
            }
            TpccRunStatementId::PaymentInsertHistory => {
                self.insert_history(context, transaction, plan, workspace, parameters)
                    .await
            }
            _ => Err(invalid_session_state()),
        }
    }

    pub(crate) fn validate_commit(&self, workspace: &CurrentValueWorkspace) -> Result<()> {
        let Phase::Complete {
            selected_by_last_name,
            bad_credit,
        } = self.phase
        else {
            return Err(invalid_session_state());
        };
        let expected_statements = 7_u8
            .checked_add(u8::from(selected_by_last_name))
            .and_then(|count| count.checked_add(u8::from(bad_credit)))
            .ok_or(Error::RuntimeInvariant)?;
        let usage = workspace.usage();
        if self.statement_executions != expected_statements
            || usage.input_key_count() != PAYMENT_OBLIGATIONS
            || usage.unique_lock_key_count() != PAYMENT_OBLIGATIONS
            || usage.mutation_count() != PAYMENT_OBLIGATIONS
        {
            return Err(Error::LocalTransactionInvariant);
        }
        Ok(())
    }

    async fn update_district(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        workspace: &mut CurrentValueWorkspace,
        parameters: &TypedParameters,
    ) -> Result<TypedQueryResult> {
        if !matches!(self.phase, Phase::Initial) {
            return Err(invalid_session_state());
        }
        let amount = parameter_datum(parameters, 0)?.clone();
        if !matches!(amount, Datum::Decimal(_)) {
            return Err(Error::RuntimeInvariant);
        }
        let state = PaymentState {
            warehouse_id: parameter_int(parameters, 1)?,
            district_id: parameter_int(parameters, 2)?,
            amount,
            district_name: None,
            warehouse_name: None,
            customer: None,
        };
        let handle = int_handle(&[state.warehouse_id, state.district_id])?;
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
        self.phase = Phase::DistrictUpdated(state);
        Ok(result)
    }

    async fn select_district(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        parameters: &TypedParameters,
    ) -> Result<TypedQueryResult> {
        let Phase::DistrictUpdated(state) = &self.phase else {
            return Err(invalid_session_state());
        };
        validate_payment_identity(parameters, state, 0, 1)?;
        let handle = int_handle(&[state.warehouse_id, state.district_id])?;
        let mut reads = PrimaryReadWorkspace::new(plan)?;
        let read = primary_point_get(context, transaction, plan, &mut reads, 0, &handle).await?;
        let result = project_rows(
            plan,
            read.row().into_iter(),
            &[
                "d_street_1",
                "d_street_2",
                "d_city",
                "d_state",
                "d_zip",
                "d_name",
            ],
        )?;
        let Some(row) = read.row() else {
            self.phase = Phase::RollbackOnly;
            return Ok(result);
        };
        let mut state = state.clone();
        state.district_name = Some(row_bytes(row, &plan.dependencies()[0], "d_name")?.to_vec());
        self.phase = Phase::DistrictSelected(state);
        Ok(result)
    }

    async fn update_warehouse(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        workspace: &mut CurrentValueWorkspace,
        parameters: &TypedParameters,
    ) -> Result<TypedQueryResult> {
        let Phase::DistrictSelected(state) = &self.phase else {
            return Err(invalid_session_state());
        };
        validate_amount(parameters, 0, &state.amount)?;
        if parameter_int(parameters, 1)? != state.warehouse_id {
            return Err(invalid_parameter());
        }
        let handle = int_handle(&[state.warehouse_id])?;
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
        self.phase = Phase::WarehouseUpdated(state.clone());
        Ok(result)
    }

    async fn select_warehouse(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        parameters: &TypedParameters,
    ) -> Result<TypedQueryResult> {
        let Phase::WarehouseUpdated(state) = &self.phase else {
            return Err(invalid_session_state());
        };
        if parameter_int(parameters, 0)? != state.warehouse_id {
            return Err(invalid_parameter());
        }
        let handle = int_handle(&[state.warehouse_id])?;
        let mut reads = PrimaryReadWorkspace::new(plan)?;
        let read = primary_point_get(context, transaction, plan, &mut reads, 0, &handle).await?;
        let result = project_rows(
            plan,
            read.row().into_iter(),
            &[
                "w_street_1",
                "w_street_2",
                "w_city",
                "w_state",
                "w_zip",
                "w_name",
            ],
        )?;
        let Some(row) = read.row() else {
            self.phase = Phase::RollbackOnly;
            return Ok(result);
        };
        let mut state = state.clone();
        state.warehouse_name = Some(row_bytes(row, &plan.dependencies()[0], "w_name")?.to_vec());
        self.phase = Phase::WarehouseSelected(state);
        Ok(result)
    }

    async fn select_customer_by_last_name(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        parameters: &TypedParameters,
    ) -> Result<TypedQueryResult> {
        let Phase::WarehouseSelected(state) = &self.phase else {
            return Err(invalid_session_state());
        };
        let customer_warehouse_id = parameter_int(parameters, 0)?;
        let customer_district_id = parameter_int(parameters, 1)?;
        let last_name = parameter_bytes(parameters, 2)?;
        let prefix = [
            Datum::Int(customer_warehouse_id),
            Datum::Int(customer_district_id),
            Datum::Bytes(last_name.to_vec()),
        ];
        let mut index_workspace = SecondaryIndexWorkspace::new(plan)?;
        let mut cursor = secondary_index_prefix_cursor(
            plan,
            transaction.group(),
            &mut index_workspace,
            0,
            &prefix,
            SecondaryIndexOptions::new(
                SecondaryIndexDirection::Forward,
                CUSTOMER_PAGE_KEYS,
                plan.bounds().maximum_workspace_bytes,
                plan.bounds().maximum_accessed_rows,
            ),
        )?;
        let mut result = ResultBuilder::new(plan)?;
        loop {
            let Some(page) = cursor
                .next_page(context, transaction, plan, &mut index_workspace)
                .await?
            else {
                break;
            };
            for entry in page.entries() {
                let customer_id = customer_id_from_handle(
                    entry.handle(),
                    customer_warehouse_id,
                    customer_district_id,
                )?;
                result.push(vec![Datum::Int(customer_id)])?;
            }
        }
        let result = result.finish();
        if result.rows().is_empty() {
            self.phase = Phase::RollbackOnly;
            return Ok(result);
        }
        let middle = result
            .rows()
            .len()
            .div_ceil(2)
            .checked_sub(1)
            .ok_or(Error::RuntimeInvariant)?;
        let customer_id = match result.rows()[middle].first() {
            Some(Datum::Int(customer_id)) if *customer_id > 0 => *customer_id,
            _ => return Err(Error::RuntimeInvariant),
        };
        let mut state = state.clone();
        state.customer = Some(CustomerState {
            warehouse_id: customer_warehouse_id,
            district_id: customer_district_id,
            customer_id,
            selected_by_last_name: true,
            bad_credit: None,
            current_data: None,
        });
        self.phase = Phase::CustomerSelected(state);
        Ok(result)
    }

    async fn select_customer_for_update(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        workspace: &mut CurrentValueWorkspace,
        parameters: &TypedParameters,
    ) -> Result<TypedQueryResult> {
        let state = match &self.phase {
            Phase::WarehouseSelected(state) | Phase::CustomerSelected(state) => state,
            _ => return Err(invalid_session_state()),
        };
        let warehouse_id = parameter_int(parameters, 0)?;
        let district_id = parameter_int(parameters, 1)?;
        let customer_id = parameter_int(parameters, 2)?;
        let mut state = state.clone();
        match &state.customer {
            Some(customer)
                if customer.warehouse_id == warehouse_id
                    && customer.district_id == district_id
                    && customer.customer_id == customer_id => {}
            Some(_) => return Err(invalid_parameter()),
            None => {
                state.customer = Some(CustomerState {
                    warehouse_id,
                    district_id,
                    customer_id,
                    selected_by_last_name: false,
                    bad_credit: None,
                    current_data: None,
                });
            }
        }
        let handle = int_handle(&[warehouse_id, district_id, customer_id])?;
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
        let result = project_rows(
            plan,
            row.into_iter(),
            &[
                "c_first",
                "c_middle",
                "c_last",
                "c_street_1",
                "c_street_2",
                "c_city",
                "c_state",
                "c_zip",
                "c_phone",
                "c_credit",
                "c_credit_lim",
                "c_discount",
                "c_balance",
                "c_since",
            ],
        )?;
        let Some(row) = row else {
            self.phase = Phase::RollbackOnly;
            return Ok(result);
        };
        let credit = row_bytes(row, &plan.dependencies()[0], "c_credit")?;
        let bad_credit = match credit {
            b"BC" => true,
            b"GC" => false,
            _ => return Err(corrupt_row()),
        };
        let current_data = match row_value(row, &plan.dependencies()[0], "c_data")? {
            Datum::Bytes(data) => Some(data.clone()),
            Datum::Null if !bad_credit => None,
            _ => return Err(corrupt_row()),
        };
        let customer = state.customer.as_mut().ok_or(Error::RuntimeInvariant)?;
        customer.bad_credit = Some(bad_credit);
        customer.current_data = current_data;
        self.phase = Phase::CustomerLocked(state);
        Ok(result)
    }

    async fn select_customer_data(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        workspace: &CurrentValueWorkspace,
        parameters: &TypedParameters,
    ) -> Result<TypedQueryResult> {
        let Phase::CustomerLocked(state) = &self.phase else {
            return Err(invalid_session_state());
        };
        let customer = require_customer(state, true)?;
        validate_customer_identity(parameters, customer, 0)?;
        let handle = int_handle(&[
            customer.warehouse_id,
            customer.district_id,
            customer.customer_id,
        ])?;
        context.validate_plan(transaction, plan)?;
        let row = workspace.current_row_for_handle(transaction, plan, 0, &handle)?;
        let result = project_rows(plan, Some(row).into_iter(), std::slice::from_ref(&"c_data"))?;
        let data = row_bytes(row, &plan.dependencies()[0], "c_data")?;
        if customer.current_data.as_deref() != Some(data) {
            return Err(Error::LocalTransactionInvariant);
        }
        self.phase = Phase::CustomerDataSelected(state.clone());
        Ok(result)
    }

    async fn update_customer(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        workspace: &mut CurrentValueWorkspace,
        parameters: &TypedParameters,
        with_data: bool,
    ) -> Result<TypedQueryResult> {
        let state = match (&self.phase, with_data) {
            (Phase::CustomerDataSelected(state), true) => state,
            (Phase::CustomerLocked(state), false) => state,
            _ => return Err(invalid_session_state()),
        };
        let customer = require_customer(state, with_data)?;
        validate_amount(parameters, 0, &state.amount)?;
        validate_amount(parameters, 1, &state.amount)?;
        let identity_offset = if with_data {
            if parameter_bytes(parameters, 2)?.len() > 500 {
                return Err(resource_limit());
            }
            3
        } else {
            2
        };
        validate_customer_identity(parameters, customer, identity_offset)?;
        let handle = int_handle(&[
            customer.warehouse_id,
            customer.district_id,
            customer.customer_id,
        ])?;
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
        self.phase = Phase::CustomerUpdated(state.clone());
        Ok(result)
    }

    async fn insert_history(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        workspace: &mut CurrentValueWorkspace,
        parameters: &TypedParameters,
    ) -> Result<TypedQueryResult> {
        let Phase::CustomerUpdated(state) = &self.phase else {
            return Err(invalid_session_state());
        };
        let customer = state.customer.as_ref().ok_or(Error::RuntimeInvariant)?;
        if parameter_int(parameters, 0)? != customer.district_id
            || parameter_int(parameters, 1)? != customer.warehouse_id
            || parameter_int(parameters, 2)? != customer.customer_id
            || parameter_int(parameters, 3)? != state.district_id
            || parameter_int(parameters, 4)? != state.warehouse_id
        {
            return Err(invalid_parameter());
        }
        validate_amount(parameters, 6, &state.amount)?;
        let expected_data = history_data(
            state
                .warehouse_name
                .as_deref()
                .ok_or(Error::RuntimeInvariant)?,
            state
                .district_name
                .as_deref()
                .ok_or(Error::RuntimeInvariant)?,
        )?;
        if parameter_bytes(parameters, 7)? != expected_data {
            return Err(invalid_parameter());
        }
        let result = execute_insert(context, transaction, plan, workspace, parameters, 0).await?;
        self.phase = Phase::Complete {
            selected_by_last_name: customer.selected_by_last_name,
            bad_credit: customer.bad_credit.ok_or(Error::RuntimeInvariant)?,
        };
        Ok(result)
    }
}

fn require_customer(state: &PaymentState, bad_credit: bool) -> Result<&CustomerState> {
    state
        .customer
        .as_ref()
        .filter(|customer| customer.bad_credit == Some(bad_credit))
        .ok_or_else(invalid_session_state)
}

fn validate_payment_identity(
    parameters: &TypedParameters,
    state: &PaymentState,
    warehouse_index: usize,
    district_index: usize,
) -> Result<()> {
    if parameter_int(parameters, warehouse_index)? != state.warehouse_id
        || parameter_int(parameters, district_index)? != state.district_id
    {
        return Err(invalid_parameter());
    }
    Ok(())
}

fn validate_customer_identity(
    parameters: &TypedParameters,
    customer: &CustomerState,
    offset: usize,
) -> Result<()> {
    if parameter_int(parameters, offset)? != customer.warehouse_id
        || parameter_int(parameters, offset + 1)? != customer.district_id
        || parameter_int(parameters, offset + 2)? != customer.customer_id
    {
        return Err(invalid_parameter());
    }
    Ok(())
}

fn validate_amount(parameters: &TypedParameters, index: usize, amount: &Datum) -> Result<()> {
    if parameter_datum(parameters, index)? != amount {
        return Err(invalid_parameter());
    }
    Ok(())
}

fn customer_id_from_handle(handle: &RowHandle, warehouse_id: i64, district_id: i64) -> Result<i64> {
    let RowHandle::Clustered(values) = handle else {
        return Err(corrupt_row());
    };
    match values.as_slice() {
        [Datum::Int(w), Datum::Int(d), Datum::Int(c)]
            if *w == warehouse_id && *d == district_id && *c > 0 =>
        {
            Ok(*c)
        }
        _ => Err(corrupt_row()),
    }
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

fn row_bytes<'a>(
    row: &'a DecodedRow,
    dependency: &BoundCatalogDependency,
    name: &str,
) -> Result<&'a [u8]> {
    match row_value(row, dependency, name)? {
        Datum::Bytes(value) => Ok(value),
        _ => Err(corrupt_row()),
    }
}

fn parameter_datum(parameters: &TypedParameters, index: usize) -> Result<&Datum> {
    parameters
        .values()
        .get(index)
        .map(|value| value.datum())
        .ok_or(Error::RuntimeInvariant)
}

fn parameter_int(parameters: &TypedParameters, index: usize) -> Result<i64> {
    match parameter_datum(parameters, index)? {
        Datum::Int(value) if *value > 0 => Ok(*value),
        _ => Err(invalid_parameter()),
    }
}

fn parameter_bytes(parameters: &TypedParameters, index: usize) -> Result<&[u8]> {
    match parameter_datum(parameters, index)? {
        Datum::Bytes(value) => Ok(value),
        _ => Err(invalid_parameter()),
    }
}

fn int_handle(values: &[i64]) -> Result<RowHandle> {
    RowHandle::clustered(values.iter().copied().map(Datum::Int).collect())
        .map_err(|_| invalid_parameter())
}

fn history_data(warehouse_name: &[u8], district_name: &[u8]) -> Result<Vec<u8>> {
    if warehouse_name.len() > 10 || district_name.len() > 10 {
        return Err(corrupt_row());
    }
    let mut data = Vec::with_capacity(24);
    data.resize(10 - warehouse_name.len(), b' ');
    data.extend_from_slice(warehouse_name);
    data.extend_from_slice(b"    ");
    data.resize(data.len() + 10 - district_name.len(), b' ');
    data.extend_from_slice(district_name);
    Ok(data)
}

fn invalid_session_state() -> Error {
    Error::InvalidInput {
        class: ErrorClass::InvalidSessionState,
    }
}

fn invalid_parameter() -> Error {
    Error::InvalidInput {
        class: ErrorClass::InvalidParameter,
    }
}

fn resource_limit() -> Error {
    Error::InvalidInput {
        class: ErrorClass::ResourceLimit,
    }
}

fn corrupt_row() -> Error {
    Error::Row {
        kind: RowErrorKind::CorruptValue,
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{BTreeMap, BTreeSet},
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
                run::{
                    coordinator::{CommitExpectation, TpccRunTransaction},
                    inventory::MAX_TPCC_RUN_WORKSPACE_BYTES,
                },
                schema::{TPCC_TABLES, table_schema},
            },
        },
        storage::{
            local_txn::{
                PessimisticLockBatchResult, PessimisticLockRequest, PinnedTableGroup,
                PostApplyPinStatus, ScanRequest,
            },
            table_group_codec::{
                ColumnDescriptor, ColumnTypeTag, KeyOwnerKind, encode_index_value,
                encode_row_handle, encode_row_value, encode_secondary_index_suffix,
            },
        },
    };

    const PAYMENT_WAREHOUSE_ID: i64 = 1;
    const PAYMENT_DISTRICT_ID: i64 = 2;
    const LOCAL_CUSTOMER_ID: i64 = 20;
    const REMOTE_CUSTOMER_WAREHOUSE_ID: i64 = 3;
    const REMOTE_CUSTOMER_DISTRICT_ID: i64 = 4;
    const CUSTOMER_LAST_NAME: &[u8] = b"BARBARBAR";
    const WAREHOUSE_NAME: &[u8] = b"WAREHOUSE";
    const DISTRICT_NAME: &[u8] = b"DISTRICT";
    const AMOUNT: &[u8] = b"10.00";

    struct FakeTransaction {
        group: PinnedTableGroup,
        start_ts: TimeStamp,
        snapshot_values: BTreeMap<Vec<u8>, Vec<u8>>,
        lock_values: BTreeMap<Vec<u8>, Vec<u8>>,
        index_values: BTreeMap<Vec<u8>, Vec<u8>>,
        locked_keys: BTreeSet<Vec<u8>>,
        mutations: BTreeMap<Vec<u8>, Vec<u8>>,
        mutation_calls: usize,
        lock_attempts: usize,
        fail_lock_on: Option<usize>,
        rollbacks: Arc<AtomicUsize>,
    }

    impl FakeTransaction {
        fn new(catalog: &CatalogSnapshot) -> Self {
            Self {
                group: PinnedTableGroup::for_test(1, 1, catalog.versions().metadata, 1),
                start_ts: TimeStamp::new(100),
                snapshot_values: BTreeMap::new(),
                lock_values: BTreeMap::new(),
                index_values: BTreeMap::new(),
                locked_keys: BTreeSet::new(),
                mutations: BTreeMap::new(),
                mutation_calls: 0,
                lock_attempts: 0,
                fail_lock_on: None,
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
            Box::pin(futures::future::ready(Ok(self
                .snapshot_values
                .get(key.as_encoded())
                .cloned())))
        }

        fn scan(&mut self, request: ScanRequest) -> BoxFuture<'_, Result<Vec<KvPair>>> {
            let start = request.start_key.to_raw().unwrap();
            let end = request.end_key.to_raw().unwrap();
            let mut page = self
                .index_values
                .range(start..end)
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect::<Vec<_>>();
            if request.reverse {
                page.reverse();
            }
            page.truncate(request.limit);
            Box::pin(futures::future::ready(Ok(page)))
        }

        fn acquire_pessimistic_locks(
            &mut self,
            request: PessimisticLockRequest,
        ) -> BoxFuture<'_, Result<PessimisticLockBatchResult>> {
            self.lock_attempts += 1;
            if self.fail_lock_on == Some(self.lock_attempts) {
                return Box::pin(futures::future::ready(Err(
                    Error::LocalTransactionInvariant,
                )));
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
                    && mutation_keys.len() == PAYMENT_OBLIGATIONS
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
        flow: TpccRunTransaction,
        customer_warehouse_id: i64,
        customer_district_id: i64,
        customer_id: i64,
        by_last_name: bool,
        bad_credit: bool,
        selected_ids: Vec<i64>,
    }

    impl Fixture {
        fn new(by_last_name: bool, bad_credit: bool, remote_customer: bool) -> Self {
            let catalog = catalog();
            let customer_warehouse_id = if remote_customer {
                REMOTE_CUSTOMER_WAREHOUSE_ID
            } else {
                PAYMENT_WAREHOUSE_ID
            };
            let customer_district_id = if remote_customer {
                REMOTE_CUSTOMER_DISTRICT_ID
            } else {
                PAYMENT_DISTRICT_ID
            };
            let customer_id = LOCAL_CUSTOMER_ID;
            let mut transaction = FakeTransaction::new(&catalog);
            seed_payment_rows(
                &catalog,
                &mut transaction,
                customer_warehouse_id,
                customer_district_id,
                customer_id,
                by_last_name,
                bad_credit,
            );
            Self {
                catalog,
                transaction,
                flow: TpccRunTransaction::default(),
                customer_warehouse_id,
                customer_district_id,
                customer_id,
                by_last_name,
                bad_credit,
                selected_ids: Vec::new(),
            }
        }

        fn execute<'a>(
            &mut self,
            id: TpccRunStatementId,
            values: impl IntoIterator<Item = ValueInner<'a>>,
        ) -> Result<TypedQueryResult> {
            let plan = plan(&self.catalog, id);
            let parameters = TypedParameters::own(plan.parameters(), values, 1024 * 1024)?;
            block_on(self.flow.execute(&mut self.transaction, &plan, &parameters))
        }

        fn run(&mut self) -> Result<()> {
            self.execute(
                TpccRunStatementId::PaymentUpdateDistrict,
                [
                    ValueInner::Bytes(AMOUNT),
                    ValueInner::Int(PAYMENT_WAREHOUSE_ID),
                    ValueInner::Int(PAYMENT_DISTRICT_ID),
                ],
            )?;
            self.execute(
                TpccRunStatementId::PaymentSelectDistrict,
                [
                    ValueInner::Int(PAYMENT_WAREHOUSE_ID),
                    ValueInner::Int(PAYMENT_DISTRICT_ID),
                ],
            )?;
            self.execute(
                TpccRunStatementId::PaymentUpdateWarehouse,
                [
                    ValueInner::Bytes(AMOUNT),
                    ValueInner::Int(PAYMENT_WAREHOUSE_ID),
                ],
            )?;
            self.execute(
                TpccRunStatementId::PaymentSelectWarehouse,
                [ValueInner::Int(PAYMENT_WAREHOUSE_ID)],
            )?;
            if self.by_last_name {
                let result = self.execute(
                    TpccRunStatementId::PaymentSelectCustomersByLastName,
                    [
                        ValueInner::Int(self.customer_warehouse_id),
                        ValueInner::Int(self.customer_district_id),
                        ValueInner::Bytes(CUSTOMER_LAST_NAME),
                    ],
                )?;
                self.selected_ids = result
                    .rows()
                    .iter()
                    .map(|row| match row.first() {
                        Some(Datum::Int(customer_id)) => *customer_id,
                        _ => panic!("customer ID result is an integer"),
                    })
                    .collect();
            }
            self.execute(
                TpccRunStatementId::PaymentSelectCustomerForUpdate,
                [
                    ValueInner::Int(self.customer_warehouse_id),
                    ValueInner::Int(self.customer_district_id),
                    ValueInner::Int(self.customer_id),
                ],
            )?;
            if self.bad_credit {
                self.execute(
                    TpccRunStatementId::PaymentSelectCustomerData,
                    [
                        ValueInner::Int(self.customer_warehouse_id),
                        ValueInner::Int(self.customer_district_id),
                        ValueInner::Int(self.customer_id),
                    ],
                )?;
                let new_data = vec![b'n'; 500];
                self.execute(
                    TpccRunStatementId::PaymentUpdateCustomerWithData,
                    [
                        ValueInner::Bytes(AMOUNT),
                        ValueInner::Bytes(AMOUNT),
                        ValueInner::Bytes(&new_data),
                        ValueInner::Int(self.customer_warehouse_id),
                        ValueInner::Int(self.customer_district_id),
                        ValueInner::Int(self.customer_id),
                    ],
                )?;
            } else {
                self.execute(
                    TpccRunStatementId::PaymentUpdateCustomer,
                    [
                        ValueInner::Bytes(AMOUNT),
                        ValueInner::Bytes(AMOUNT),
                        ValueInner::Int(self.customer_warehouse_id),
                        ValueInner::Int(self.customer_district_id),
                        ValueInner::Int(self.customer_id),
                    ],
                )?;
            }
            let history = history_data(WAREHOUSE_NAME, DISTRICT_NAME)?;
            self.execute(
                TpccRunStatementId::PaymentInsertHistory,
                [
                    ValueInner::Int(self.customer_district_id),
                    ValueInner::Int(self.customer_warehouse_id),
                    ValueInner::Int(self.customer_id),
                    ValueInner::Int(PAYMENT_DISTRICT_ID),
                    ValueInner::Int(PAYMENT_WAREHOUSE_ID),
                    ValueInner::Bytes(b"2026-07-27 12:34:56"),
                    ValueInner::Bytes(AMOUNT),
                    ValueInner::Bytes(&history),
                ],
            )?;
            Ok(())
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

    fn default_value(column: ColumnDescriptor) -> Datum {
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
        row_handle: &RowHandle,
        overrides: &[(&str, Datum)],
    ) -> (Vec<u8>, Vec<u8>) {
        let dependency = &plan.dependencies()[0];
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
        row_handle: &RowHandle,
        overrides: &[(&str, Datum)],
    ) {
        let (key, value) = encoded_row(plan, row_handle, overrides);
        assert!(transaction.snapshot_values.insert(key, value).is_none());
    }

    fn seed_lock_row(
        transaction: &mut FakeTransaction,
        plan: &LocalTpccPlan,
        row_handle: &RowHandle,
        overrides: &[(&str, Datum)],
    ) {
        let (key, value) = encoded_row(plan, row_handle, overrides);
        assert!(transaction.lock_values.insert(key, value).is_none());
    }

    fn seed_customer_index(
        transaction: &mut FakeTransaction,
        plan: &LocalTpccPlan,
        warehouse_id: i64,
        district_id: i64,
        customer_id: i64,
        first_name: &[u8],
    ) {
        let dependency = &plan.dependencies()[0];
        let index = &dependency.secondary_indexes[0];
        let columns = index
            .column_ids
            .iter()
            .map(|column_id| {
                dependency
                    .row_columns
                    .iter()
                    .find(|column| column.column_id() == *column_id)
                    .copied()
                    .unwrap()
            })
            .collect::<Vec<_>>();
        let values = [
            Datum::Int(warehouse_id),
            Datum::Int(district_id),
            Datum::Bytes(CUSTOMER_LAST_NAME.to_vec()),
            Datum::Bytes(first_name.to_vec()),
        ];
        let handle = int_handle(&[warehouse_id, district_id, customer_id]).unwrap();
        let suffix =
            encode_secondary_index_suffix(&columns, &values, &dependency.primary_columns, &handle)
                .unwrap();
        let key = plan
            .catalog()
            .codec()
            .unwrap()
            .secondary_index_key(
                dependency.table_id,
                dependency.partition_id,
                index.object_id,
                &suffix,
            )
            .unwrap()
            .to_raw()
            .unwrap();
        assert!(
            transaction
                .index_values
                .insert(key, encode_index_value())
                .is_none()
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn seed_payment_rows(
        catalog: &Arc<CatalogSnapshot>,
        transaction: &mut FakeTransaction,
        customer_warehouse_id: i64,
        customer_district_id: i64,
        customer_id: i64,
        by_last_name: bool,
        bad_credit: bool,
    ) {
        let district_update = plan(catalog, TpccRunStatementId::PaymentUpdateDistrict);
        seed_lock_row(
            transaction,
            &district_update,
            &int_handle(&[PAYMENT_WAREHOUSE_ID, PAYMENT_DISTRICT_ID]).unwrap(),
            &[("d_ytd", Datum::Decimal(decimal("100.00")))],
        );
        let district_read = plan(catalog, TpccRunStatementId::PaymentSelectDistrict);
        seed_snapshot_row(
            transaction,
            &district_read,
            &int_handle(&[PAYMENT_WAREHOUSE_ID, PAYMENT_DISTRICT_ID]).unwrap(),
            &[("d_name", Datum::Bytes(DISTRICT_NAME.to_vec()))],
        );

        let warehouse_update = plan(catalog, TpccRunStatementId::PaymentUpdateWarehouse);
        seed_lock_row(
            transaction,
            &warehouse_update,
            &int_handle(&[PAYMENT_WAREHOUSE_ID]).unwrap(),
            &[("w_ytd", Datum::Decimal(decimal("200.00")))],
        );
        let warehouse_read = plan(catalog, TpccRunStatementId::PaymentSelectWarehouse);
        seed_snapshot_row(
            transaction,
            &warehouse_read,
            &int_handle(&[PAYMENT_WAREHOUSE_ID]).unwrap(),
            &[("w_name", Datum::Bytes(WAREHOUSE_NAME.to_vec()))],
        );

        let customer_handle =
            int_handle(&[customer_warehouse_id, customer_district_id, customer_id]).unwrap();
        let customer_data = vec![b'd'; 500];
        let customer_update = plan(catalog, TpccRunStatementId::PaymentSelectCustomerForUpdate);
        seed_lock_row(
            transaction,
            &customer_update,
            &customer_handle,
            &[
                (
                    "c_credit",
                    Datum::Bytes(if bad_credit { b"BC" } else { b"GC" }.to_vec()),
                ),
                ("c_balance", Datum::Decimal(decimal("100.00"))),
                ("c_ytd_payment", Datum::Decimal(decimal("10.00"))),
                ("c_payment_cnt", Datum::Int(1)),
                ("c_data", Datum::Bytes(customer_data.clone())),
            ],
        );
        let customer_data_read = plan(catalog, TpccRunStatementId::PaymentSelectCustomerData);
        seed_snapshot_row(
            transaction,
            &customer_data_read,
            &customer_handle,
            &[("c_data", Datum::Bytes(customer_data))],
        );

        if by_last_name {
            let index_plan = plan(
                catalog,
                TpccRunStatementId::PaymentSelectCustomersByLastName,
            );
            for (id, first) in [
                (10, b"ALICE".as_slice()),
                (20, b"BOB"),
                (30, b"CAROL"),
                (40, b"DAVID"),
            ] {
                seed_customer_index(
                    transaction,
                    &index_plan,
                    customer_warehouse_id,
                    customer_district_id,
                    id,
                    first,
                );
            }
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

    fn history_owner_counts(transaction: &FakeTransaction, plan: &LocalTpccPlan) -> (usize, usize) {
        let dependency = &plan.dependencies()[0];
        let codec = plan.catalog().codec().unwrap();
        transaction
            .mutations
            .keys()
            .fold((0, 0), |(rows, indexes), encoded_key| {
                let key = Key::from_encoded(encoded_key.clone());
                match codec.decode_owner(&key).unwrap().kind() {
                    KeyOwnerKind::Row { table_id, .. } if *table_id == dependency.table_id => {
                        (rows + 1, indexes)
                    }
                    KeyOwnerKind::SecondaryIndex { table_id, .. }
                        if *table_id == dependency.table_id =>
                    {
                        (rows, indexes + 1)
                    }
                    _ => (rows, indexes),
                }
            })
    }

    #[test]
    fn local_customer_by_id_updates_exact_decimals_and_history_indexes() {
        let mut fixture = Fixture::new(false, false, false);
        fixture.run().unwrap();
        assert_eq!(
            fixture.flow.validate_commit().unwrap(),
            CommitExpectation::OnePhase
        );
        assert_eq!(fixture.transaction.locked_keys.len(), PAYMENT_OBLIGATIONS);
        assert_eq!(fixture.transaction.mutations.len(), PAYMENT_OBLIGATIONS);

        let district = plan(&fixture.catalog, TpccRunStatementId::PaymentUpdateDistrict);
        let district = decode_mutation(
            &fixture.transaction,
            &district,
            &int_handle(&[PAYMENT_WAREHOUSE_ID, PAYMENT_DISTRICT_ID]).unwrap(),
        );
        assert_eq!(
            row_value(
                &district,
                &plan(&fixture.catalog, TpccRunStatementId::PaymentUpdateDistrict).dependencies()
                    [0],
                "d_ytd"
            )
            .unwrap(),
            &Datum::Decimal(decimal("110.00"))
        );

        let warehouse = plan(&fixture.catalog, TpccRunStatementId::PaymentUpdateWarehouse);
        let warehouse_row = decode_mutation(
            &fixture.transaction,
            &warehouse,
            &int_handle(&[PAYMENT_WAREHOUSE_ID]).unwrap(),
        );
        assert_eq!(
            row_value(&warehouse_row, &warehouse.dependencies()[0], "w_ytd").unwrap(),
            &Datum::Decimal(decimal("210.00"))
        );

        let customer = plan(&fixture.catalog, TpccRunStatementId::PaymentUpdateCustomer);
        let customer_row = decode_mutation(
            &fixture.transaction,
            &customer,
            &int_handle(&[
                fixture.customer_warehouse_id,
                fixture.customer_district_id,
                fixture.customer_id,
            ])
            .unwrap(),
        );
        assert_eq!(
            row_value(&customer_row, &customer.dependencies()[0], "c_balance").unwrap(),
            &Datum::Decimal(decimal("90.00"))
        );
        assert_eq!(
            row_value(&customer_row, &customer.dependencies()[0], "c_ytd_payment").unwrap(),
            &Datum::Decimal(decimal("20.00"))
        );
        assert_eq!(
            row_value(&customer_row, &customer.dependencies()[0], "c_payment_cnt").unwrap(),
            &Datum::Int(2)
        );

        let history = plan(&fixture.catalog, TpccRunStatementId::PaymentInsertHistory);
        assert_eq!(history_owner_counts(&fixture.transaction, &history), (1, 2));
        assert!(matches!(
            block_on(Box::new(fixture.transaction).commit()).unwrap(),
            CommitEvidence::OnePhase { .. }
        ));
    }

    #[test]
    fn remote_bad_credit_last_name_uses_lower_middle_and_replaces_data() {
        let mut fixture = Fixture::new(true, true, true);
        fixture.run().unwrap();
        assert_eq!(fixture.selected_ids, vec![10, 20, 30, 40]);
        assert_eq!(fixture.customer_id, 20);
        assert_eq!(
            fixture.flow.validate_commit().unwrap(),
            CommitExpectation::OnePhase
        );
        let customer = plan(
            &fixture.catalog,
            TpccRunStatementId::PaymentUpdateCustomerWithData,
        );
        let row = decode_mutation(
            &fixture.transaction,
            &customer,
            &int_handle(&[
                fixture.customer_warehouse_id,
                fixture.customer_district_id,
                fixture.customer_id,
            ])
            .unwrap(),
        );
        assert_eq!(
            row_bytes(&row, &customer.dependencies()[0], "c_data").unwrap(),
            vec![b'n'; 500]
        );
        assert_eq!(fixture.transaction.locked_keys.len(), PAYMENT_OBLIGATIONS);
        assert!(matches!(
            block_on(Box::new(fixture.transaction).commit()).unwrap(),
            CommitEvidence::OnePhase { .. }
        ));
    }

    #[test]
    fn bad_credit_payment_accepts_newer_locked_customer_than_snapshot() {
        let mut fixture = Fixture::new(false, true, false);
        let customer_plan = plan(
            &fixture.catalog,
            TpccRunStatementId::PaymentSelectCustomerData,
        );
        let customer_handle = int_handle(&[
            fixture.customer_warehouse_id,
            fixture.customer_district_id,
            fixture.customer_id,
        ])
        .unwrap();
        let (customer_key, customer_value) = encoded_row(
            &customer_plan,
            &customer_handle,
            &[("c_data", Datum::Bytes(vec![b's'; 500]))],
        );
        fixture
            .transaction
            .snapshot_values
            .insert(customer_key, customer_value);

        fixture.run().unwrap();
    }

    #[test]
    fn customer_lock_conflict_cannot_reach_commit_and_rolls_back() {
        let mut fixture = Fixture::new(false, false, false);
        fixture.transaction.fail_lock_on = Some(3);
        assert_eq!(
            fixture.run().unwrap_err().class(),
            ErrorClass::LocalTransaction
        );
        fixture.flow.validate_commit().unwrap_err();
        let rollbacks = Arc::clone(&fixture.transaction.rollbacks);
        block_on(Box::new(fixture.transaction).rollback()).unwrap();
        assert_eq!(rollbacks.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn amount_drift_is_rejected_before_warehouse_lock() {
        let mut fixture = Fixture::new(false, false, false);
        fixture
            .execute(
                TpccRunStatementId::PaymentUpdateDistrict,
                [
                    ValueInner::Bytes(AMOUNT),
                    ValueInner::Int(PAYMENT_WAREHOUSE_ID),
                    ValueInner::Int(PAYMENT_DISTRICT_ID),
                ],
            )
            .unwrap();
        fixture
            .execute(
                TpccRunStatementId::PaymentSelectDistrict,
                [
                    ValueInner::Int(PAYMENT_WAREHOUSE_ID),
                    ValueInner::Int(PAYMENT_DISTRICT_ID),
                ],
            )
            .unwrap();
        assert_eq!(
            fixture
                .execute(
                    TpccRunStatementId::PaymentUpdateWarehouse,
                    [
                        ValueInner::Bytes(b"10.01"),
                        ValueInner::Int(PAYMENT_WAREHOUSE_ID),
                    ],
                )
                .unwrap_err()
                .class(),
            ErrorClass::InvalidParameter
        );
        assert_eq!(fixture.transaction.lock_attempts, 1);
        fixture.flow.validate_commit().unwrap_err();
    }
}
