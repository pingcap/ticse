// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Exact DE-01 through DE-07 statement flow for one Delivery transaction.

use std::convert::TryFrom;

use tidb_query_datatype::codec::mysql::{Decimal, Res as DecimalResult, RoundMode};
use txn_types::TimeStamp;

use super::{
    aggregate::DeliveryAmountSums,
    coordinator::CommitExpectation,
    inventory::{MAX_DELIVERY_LOCK_CANDIDATES, TpccRunStatementId},
    plan::{BoundCatalogDependency, LocalTpccPlan},
    range::{
        PrimaryRangeDirection, PrimaryRangeOptions, PrimaryRangeWorkspace, primary_prefix_cursor,
    },
    read::{PrimaryReadWorkspace, primary_batch_get},
    transaction::TpccTransactionContext,
    update::{CurrentValueWorkspace, execute_delete, execute_update, lock_current_rows},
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

const DELIVERY_DISTRICT_COUNT: usize = 10;
const MAX_DELIVERY_STATEMENTS: u8 = 25;
const ORDER_LINE_PAGE_KEYS: usize = 15;

#[derive(Clone, Default)]
struct DeliveryOrder {
    order_id: i64,
    customer_id: Option<i64>,
    amount: Option<Datum>,
}

#[derive(Clone)]
struct DeliveryState {
    warehouse_id: i64,
    orders: [DeliveryOrder; DELIVERY_DISTRICT_COUNT],
    line_count: usize,
}

impl DeliveryState {
    fn new(warehouse_id: i64) -> Self {
        Self {
            warehouse_id,
            orders: std::array::from_fn(|_| DeliveryOrder::default()),
            line_count: 0,
        }
    }

    fn found_order_count(&self) -> usize {
        self.orders
            .iter()
            .filter(|order| order.order_id != 0)
            .count()
    }

    fn found_handles(&self) -> Result<Vec<RowHandle>> {
        self.orders
            .iter()
            .enumerate()
            .filter(|(_, order)| order.order_id != 0)
            .map(|(index, order)| {
                int_handle(&[self.warehouse_id, district_id(index)?, order.order_id])
            })
            .collect()
    }

    fn all_handles(&self) -> Result<Vec<RowHandle>> {
        self.orders
            .iter()
            .enumerate()
            .map(|(index, order)| {
                int_handle(&[self.warehouse_id, district_id(index)?, order.order_id])
            })
            .collect()
    }

    fn next_found_index(&self, start: usize) -> Option<usize> {
        self.orders
            .iter()
            .enumerate()
            .skip(start)
            .find_map(|(index, order)| (order.order_id != 0).then_some(index))
    }
}

enum Phase {
    Initial,
    SelectingNewOrders {
        state: DeliveryState,
        next_district: usize,
    },
    NewOrdersSelected(DeliveryState),
    NewOrdersDeleted(DeliveryState),
    OrdersUpdated(DeliveryState),
    OrdersSelected(DeliveryState),
    OrderLinesUpdated(DeliveryState),
    AmountsSelected {
        state: DeliveryState,
        next_customer: Option<usize>,
    },
    Complete {
        found_order_count: usize,
        line_count: usize,
    },
}

/// Bounded cross-statement state for the pinned client Delivery sequence.
pub(crate) struct DeliveryExecution {
    phase: Phase,
    statement_executions: u8,
    start_ts: Option<TimeStamp>,
}

impl Default for DeliveryExecution {
    fn default() -> Self {
        Self {
            phase: Phase::Initial,
            statement_executions: 0,
            start_ts: None,
        }
    }
}

impl DeliveryExecution {
    pub(crate) async fn execute(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        workspace: &mut CurrentValueWorkspace,
        parameters: &TypedParameters,
    ) -> Result<TypedQueryResult> {
        self.validate_snapshot(transaction)?;
        self.statement_executions = self
            .statement_executions
            .checked_add(1)
            .filter(|count| *count <= MAX_DELIVERY_STATEMENTS)
            .ok_or_else(resource_limit)?;

        match plan.id() {
            TpccRunStatementId::DeliverySelectNewOrderForUpdate => {
                self.select_new_order(context, transaction, plan, workspace, parameters)
                    .await
            }
            TpccRunStatementId::DeliveryDeleteNewOrders => {
                self.delete_new_orders(context, transaction, plan, workspace, parameters)
            }
            TpccRunStatementId::DeliveryUpdateOrders => {
                self.update_orders(context, transaction, plan, workspace, parameters)
                    .await
            }
            TpccRunStatementId::DeliverySelectOrders => {
                self.select_orders(context, transaction, plan, parameters)
                    .await
            }
            TpccRunStatementId::DeliveryUpdateOrderLines => {
                self.update_order_lines(context, transaction, plan, workspace, parameters)
                    .await
            }
            TpccRunStatementId::DeliverySumOrderLineAmounts => {
                self.sum_order_line_amounts(context, transaction, plan, parameters)
                    .await
            }
            TpccRunStatementId::DeliveryUpdateCustomer => {
                self.update_customer(context, transaction, plan, workspace, parameters)
                    .await
            }
            _ => Err(invalid_session_state()),
        }
    }

    pub(crate) fn validate_commit(
        &self,
        workspace: &CurrentValueWorkspace,
    ) -> Result<CommitExpectation> {
        let Phase::Complete {
            found_order_count,
            line_count,
        } = self.phase
        else {
            return Err(invalid_session_state());
        };
        let expected_statements = 15_usize
            .checked_add(found_order_count)
            .ok_or_else(resource_limit)?;
        let expected_obligations = found_order_count
            .checked_mul(3)
            .and_then(|count| count.checked_add(line_count))
            .ok_or_else(resource_limit)?;
        let usage = workspace.usage();
        if self.start_ts.is_none_or(TimeStamp::is_zero)
            || usize::from(self.statement_executions) != expected_statements
            || usage.input_key_count() != expected_obligations
            || usage.unique_lock_key_count() != expected_obligations
            || usage.mutation_count() != expected_obligations
        {
            return Err(Error::LocalTransactionInvariant);
        }
        Ok(if expected_obligations == 0 {
            CommitExpectation::ReadOnly
        } else {
            CommitExpectation::OnePhase
        })
    }

    fn validate_snapshot(&mut self, transaction: &dyn ExecutionTransaction) -> Result<()> {
        let start_ts = transaction.start_ts();
        if start_ts.is_zero() || self.start_ts.is_some_and(|expected| expected != start_ts) {
            return Err(Error::LocalTransactionInvariant);
        }
        if self.start_ts.is_none() {
            self.start_ts = Some(start_ts);
        }
        Ok(())
    }

    async fn select_new_order(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        workspace: &mut CurrentValueWorkspace,
        parameters: &TypedParameters,
    ) -> Result<TypedQueryResult> {
        let warehouse_id = parameter_positive_int(parameters, 0)?;
        let district = parameter_positive_int(parameters, 1)?;
        let (mut state, expected_index) = match &self.phase {
            Phase::Initial => (DeliveryState::new(warehouse_id), 0),
            Phase::SelectingNewOrders {
                state,
                next_district,
            } => (state.clone(), *next_district),
            _ => return Err(invalid_session_state()),
        };
        let expected_district = district_id(expected_index)?;
        if warehouse_id != state.warehouse_id || district != expected_district {
            return Err(invalid_parameter());
        }

        let mut range_workspace = PrimaryRangeWorkspace::new(plan)?;
        let prefix = [Datum::Int(warehouse_id), Datum::Int(district)];
        let mut cursor = primary_prefix_cursor(
            plan,
            transaction.group(),
            &mut range_workspace,
            0,
            &prefix,
            PrimaryRangeOptions::new(
                PrimaryRangeDirection::Forward,
                1,
                plan.bounds().maximum_workspace_bytes,
                MAX_DELIVERY_LOCK_CANDIDATES,
            ),
        )?;
        let mut result = ResultBuilder::new(plan)?;
        let mut attempted_lock = false;
        while let Some(row) = cursor
            .next_page(context, transaction, plan, &mut range_workspace)
            .await?
            .and_then(|page| page.rows().first().cloned())
        {
            let order_id = row_positive_int(&row, &plan.dependencies()[0], "no_o_id")?;
            require_handle(&row, &[warehouse_id, district, order_id])?;
            let handle = int_handle(&[warehouse_id, district, order_id])?;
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
            attempted_lock = true;
            let Some(current) = locked.row_for_input(workspace, 0)? else {
                continue;
            };
            require_handle(current, &[warehouse_id, district, order_id])?;
            result.push(vec![Datum::Int(order_id)])?;
            state.orders[expected_index].order_id = order_id;
            break;
        }
        if !attempted_lock {
            lock_current_rows(context, transaction, plan, workspace, parameters, 0, &[]).await?;
        }

        let next = expected_index.checked_add(1).ok_or_else(resource_limit)?;
        self.phase = if next == DELIVERY_DISTRICT_COUNT {
            Phase::NewOrdersSelected(state)
        } else {
            Phase::SelectingNewOrders {
                state,
                next_district: next,
            }
        };
        Ok(result.finish())
    }

    fn delete_new_orders(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        workspace: &mut CurrentValueWorkspace,
        parameters: &TypedParameters,
    ) -> Result<TypedQueryResult> {
        let Phase::NewOrdersSelected(state) = &self.phase else {
            return Err(invalid_session_state());
        };
        validate_delivery_tuples(parameters, 0, state)?;
        let handles = state.found_handles()?;
        let result = execute_delete(
            context,
            transaction,
            plan,
            workspace,
            parameters,
            0,
            &handles,
        )?;
        self.phase = Phase::NewOrdersDeleted(state.clone());
        Ok(result)
    }

    async fn update_orders(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        workspace: &mut CurrentValueWorkspace,
        parameters: &TypedParameters,
    ) -> Result<TypedQueryResult> {
        let Phase::NewOrdersDeleted(state) = &self.phase else {
            return Err(invalid_session_state());
        };
        parameter_positive_int(parameters, 0)?;
        validate_delivery_tuples(parameters, 1, state)?;
        let handles = state.found_handles()?;
        let result = execute_update(
            context,
            transaction,
            plan,
            workspace,
            parameters,
            0,
            &handles,
        )
        .await?;
        self.phase = Phase::OrdersUpdated(state.clone());
        Ok(result)
    }

    async fn select_orders(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        parameters: &TypedParameters,
    ) -> Result<TypedQueryResult> {
        let Phase::OrdersUpdated(state) = &self.phase else {
            return Err(invalid_session_state());
        };
        validate_delivery_tuples(parameters, 0, state)?;
        let handles = state.all_handles()?;
        let mut workspace = PrimaryReadWorkspace::new(plan)?;
        let reads =
            primary_batch_get(context, transaction, plan, &mut workspace, 0, &handles).await?;
        let dependency = &plan.dependencies()[0];
        let mut next = state.clone();
        let mut result = ResultBuilder::new(plan)?;
        for (index, order) in state.orders.iter().enumerate() {
            let row = reads.row_for_input(index);
            if order.order_id == 0 {
                if row.is_some() {
                    return Err(corrupt_row());
                }
                continue;
            }
            let row = row.ok_or_else(corrupt_row)?;
            let district = district_id(index)?;
            require_handle(row, &[state.warehouse_id, district, order.order_id])?;
            let row_district = row_positive_int(row, dependency, "o_d_id")?;
            let customer_id = row_positive_int(row, dependency, "o_c_id")?;
            if row_district != district {
                return Err(corrupt_row());
            }
            result.push(vec![Datum::Int(row_district), Datum::Int(customer_id)])?;
            next.orders[index].customer_id = Some(customer_id);
        }
        self.phase = Phase::OrdersSelected(next);
        Ok(result.finish())
    }

    async fn update_order_lines(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        workspace: &mut CurrentValueWorkspace,
        parameters: &TypedParameters,
    ) -> Result<TypedQueryResult> {
        let Phase::OrdersSelected(state) = &self.phase else {
            return Err(invalid_session_state());
        };
        if !matches!(parameter_datum(parameters, 0)?, Datum::DateTime(_)) {
            return Err(invalid_parameter());
        }
        validate_delivery_tuples(parameters, 1, state)?;
        let handles = collect_order_line_handles(context, transaction, plan, state).await?;
        let result = execute_update(
            context,
            transaction,
            plan,
            workspace,
            parameters,
            0,
            &handles,
        )
        .await?;
        let mut next = state.clone();
        next.line_count = handles.len();
        self.phase = Phase::OrderLinesUpdated(next);
        Ok(result)
    }

    async fn sum_order_line_amounts(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        parameters: &TypedParameters,
    ) -> Result<TypedQueryResult> {
        let Phase::OrderLinesUpdated(state) = &self.phase else {
            return Err(invalid_session_state());
        };
        validate_delivery_tuples(parameters, 0, state)?;
        let result = aggregate_order_line_amounts(context, transaction, plan, state).await?;
        let mut next = state.clone();
        let zero = Datum::Decimal(match Decimal::zero().round(2, RoundMode::HalfEven) {
            DecimalResult::Ok(value) => value,
            DecimalResult::Truncated(_) | DecimalResult::Overflow(_) => {
                return Err(Error::RuntimeInvariant);
            }
        });
        for order in &mut next.orders {
            if order.order_id != 0 {
                order.amount = Some(zero.clone());
            }
        }
        let mut seen_amount = [false; DELIVERY_DISTRICT_COUNT];
        for row in result.rows() {
            let [Datum::Int(district), Datum::Decimal(amount)] = row.as_ref() else {
                return Err(corrupt_row());
            };
            let index = district_index(*district)?;
            if next.orders[index].order_id == 0 || seen_amount[index] {
                return Err(corrupt_row());
            }
            seen_amount[index] = true;
            next.orders[index].amount = Some(Datum::Decimal(*amount));
        }
        let next_customer = next.next_found_index(0);
        self.phase = match next_customer {
            Some(next_customer) => Phase::AmountsSelected {
                state: next,
                next_customer: Some(next_customer),
            },
            None => Phase::Complete {
                found_order_count: 0,
                line_count: next.line_count,
            },
        };
        Ok(result)
    }

    async fn update_customer(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        workspace: &mut CurrentValueWorkspace,
        parameters: &TypedParameters,
    ) -> Result<TypedQueryResult> {
        let Phase::AmountsSelected {
            state,
            next_customer: Some(index),
        } = &self.phase
        else {
            return Err(invalid_session_state());
        };
        let index = *index;
        let order = &state.orders[index];
        let district = district_id(index)?;
        let customer_id = order.customer_id.ok_or_else(corrupt_row)?;
        if parameter_datum(parameters, 0)? != order.amount.as_ref().ok_or_else(corrupt_row)?
            || parameter_positive_int(parameters, 1)? != state.warehouse_id
            || parameter_positive_int(parameters, 2)? != district
            || parameter_positive_int(parameters, 3)? != customer_id
        {
            return Err(invalid_parameter());
        }
        let handle = int_handle(&[state.warehouse_id, district, customer_id])?;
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
        let next_customer =
            state.next_found_index(index.checked_add(1).ok_or_else(resource_limit)?);
        self.phase = match next_customer {
            Some(next_customer) => Phase::AmountsSelected {
                state: state.clone(),
                next_customer: Some(next_customer),
            },
            None => Phase::Complete {
                found_order_count: state.found_order_count(),
                line_count: state.line_count,
            },
        };
        Ok(result)
    }
}

async fn collect_order_line_handles(
    context: &mut TpccTransactionContext,
    transaction: &mut dyn ExecutionTransaction,
    plan: &LocalTpccPlan,
    state: &DeliveryState,
) -> Result<Vec<RowHandle>> {
    let mut workspace = PrimaryRangeWorkspace::new(plan)?;
    let mut handles = Vec::new();
    for (index, order) in state.orders.iter().enumerate() {
        if order.order_id == 0 {
            continue;
        }
        let prefix = [
            Datum::Int(state.warehouse_id),
            Datum::Int(district_id(index)?),
            Datum::Int(order.order_id),
        ];
        let mut cursor = primary_prefix_cursor(
            plan,
            transaction.group(),
            &mut workspace,
            0,
            &prefix,
            PrimaryRangeOptions::new(
                PrimaryRangeDirection::Forward,
                ORDER_LINE_PAGE_KEYS,
                plan.bounds().maximum_workspace_bytes,
                15,
            ),
        )?;
        while let Some(page) = cursor
            .next_page(context, transaction, plan, &mut workspace)
            .await?
        {
            handles.extend(page.rows().iter().map(|row| row.handle().clone()));
        }
    }
    Ok(handles)
}

async fn aggregate_order_line_amounts(
    context: &mut TpccTransactionContext,
    transaction: &mut dyn ExecutionTransaction,
    plan: &LocalTpccPlan,
    state: &DeliveryState,
) -> Result<TypedQueryResult> {
    let mut workspace = PrimaryRangeWorkspace::new(plan)?;
    let mut sums = DeliveryAmountSums::new(plan)?;
    for (index, order) in state.orders.iter().enumerate() {
        if order.order_id == 0 {
            continue;
        }
        let prefix = [
            Datum::Int(state.warehouse_id),
            Datum::Int(district_id(index)?),
            Datum::Int(order.order_id),
        ];
        let mut cursor = primary_prefix_cursor(
            plan,
            transaction.group(),
            &mut workspace,
            0,
            &prefix,
            PrimaryRangeOptions::new(
                PrimaryRangeDirection::Forward,
                ORDER_LINE_PAGE_KEYS,
                plan.bounds().maximum_workspace_bytes,
                15,
            ),
        )?;
        while let Some(page) = cursor
            .next_page(context, transaction, plan, &mut workspace)
            .await?
        {
            sums.add_page(plan, &page)?;
        }
    }
    sums.finish(plan)
}

fn validate_delivery_tuples(
    parameters: &TypedParameters,
    prefix_count: usize,
    state: &DeliveryState,
) -> Result<()> {
    for (index, order) in state.orders.iter().enumerate() {
        let offset = prefix_count
            .checked_add(index.checked_mul(3).ok_or_else(resource_limit)?)
            .ok_or_else(resource_limit)?;
        if parameter_positive_int(parameters, offset)? != state.warehouse_id
            || parameter_positive_int(parameters, offset + 1)? != district_id(index)?
            || parameter_nonnegative_int(parameters, offset + 2)? != order.order_id
        {
            return Err(invalid_parameter());
        }
    }
    Ok(())
}

fn require_handle(row: &DecodedRow, expected: &[i64]) -> Result<()> {
    let RowHandle::Clustered(values) = row.handle() else {
        return Err(corrupt_row());
    };
    if values.len() != expected.len()
        || values
            .iter()
            .zip(expected)
            .any(|(value, expected)| value != &Datum::Int(*expected))
    {
        return Err(corrupt_row());
    }
    Ok(())
}

fn row_positive_int(
    row: &DecodedRow,
    dependency: &BoundCatalogDependency,
    name: &str,
) -> Result<i64> {
    match row_value(row, dependency, name)? {
        Datum::Int(value) if *value > 0 => Ok(*value),
        _ => Err(corrupt_row()),
    }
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

fn parameter_datum(parameters: &TypedParameters, index: usize) -> Result<&Datum> {
    parameters
        .values()
        .get(index)
        .map(|value| value.datum())
        .ok_or(Error::RuntimeInvariant)
}

fn parameter_positive_int(parameters: &TypedParameters, index: usize) -> Result<i64> {
    match parameter_datum(parameters, index)? {
        Datum::Int(value) if *value > 0 => Ok(*value),
        _ => Err(invalid_parameter()),
    }
}

fn parameter_nonnegative_int(parameters: &TypedParameters, index: usize) -> Result<i64> {
    match parameter_datum(parameters, index)? {
        Datum::Int(value) if *value >= 0 => Ok(*value),
        _ => Err(invalid_parameter()),
    }
}

fn int_handle(values: &[i64]) -> Result<RowHandle> {
    RowHandle::clustered(values.iter().copied().map(Datum::Int).collect())
        .map_err(|_| invalid_parameter())
}

fn district_id(index: usize) -> Result<i64> {
    i64::try_from(index.checked_add(1).ok_or_else(resource_limit)?).map_err(|_| resource_limit())
}

fn district_index(district_id: i64) -> Result<usize> {
    usize::try_from(district_id)
        .ok()
        .and_then(|district| district.checked_sub(1))
        .filter(|index| *index < DELIVERY_DISTRICT_COUNT)
        .ok_or_else(corrupt_row)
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
    use tidb_query_datatype::{codec::mysql::Time, expr::EvalContext};
    use txn_types::{Key, KvPair};

    use super::*;
    use crate::{
        embedded_sql::{
            catalog::snapshot::CatalogSnapshot,
            executor::CommitEvidence,
            tpcc::{
                run::{coordinator::TpccRunTransaction, inventory::MAX_TPCC_RUN_WORKSPACE_BYTES},
                schema::{TPCC_TABLES, table_schema},
            },
        },
        storage::{
            local_txn::{
                PessimisticLockBatchResult, PessimisticLockRequest, PinnedTableGroup,
                PostApplyPinStatus, ScanRequest,
            },
            table_group_codec::{
                ColumnDescriptor, ColumnTypeTag, encode_row_handle, encode_row_value,
            },
        },
    };

    const WAREHOUSE_ID: i64 = 1;
    const CARRIER_ID: i64 = 7;
    const DELIVERY_DATE: &[u8] = &[0xea, 0x07, 7, 27, 20, 0, 0];

    struct FakeTransaction {
        group: PinnedTableGroup,
        start_ts: TimeStamp,
        snapshot_values: BTreeMap<Vec<u8>, Vec<u8>>,
        scan_values: BTreeMap<Vec<u8>, Vec<u8>>,
        lock_values: BTreeMap<Vec<u8>, Vec<u8>>,
        locked_keys: BTreeSet<Vec<u8>>,
        mutations: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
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
                scan_values: BTreeMap::new(),
                lock_values: BTreeMap::new(),
                locked_keys: BTreeSet::new(),
                mutations: BTreeMap::new(),
                lock_attempts: 0,
                fail_lock_on: None,
                rollbacks: Arc::new(AtomicUsize::new(0)),
            }
        }

        fn record_mutation(&mut self, key: Key, value: Option<Vec<u8>>) -> Result<()> {
            if self
                .mutations
                .insert(key.as_encoded().to_vec(), value)
                .is_some()
            {
                return Err(Error::RuntimeInvariant);
            }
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
            let mut rows = self
                .scan_values
                .range(start..end)
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect::<Vec<_>>();
            if request.reverse {
                rows.reverse();
            }
            rows.truncate(request.limit);
            Box::pin(futures::future::ready(Ok(rows)))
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
                .collect::<Vec<_>>();
            let locked_keys = if request.lock_only_if_exists() {
                keys.iter()
                    .zip(&values)
                    .filter_map(|(key, value)| value.as_ref().map(|_| key.clone()))
                    .collect()
            } else {
                keys.clone()
            };
            let result = PessimisticLockBatchResult::for_test(
                &request,
                values,
                MAX_TPCC_RUN_WORKSPACE_BYTES,
            )
            .map_err(|_| Error::RuntimeInvariant);
            if result.is_ok() {
                self.locked_keys.extend(locked_keys);
            }
            Box::pin(futures::future::ready(result))
        }

        fn put(&mut self, key: Key, value: Vec<u8>) -> Result<()> {
            self.record_mutation(key, Some(value))
        }

        fn insert(&mut self, _key: Key, _value: Vec<u8>) -> Result<()> {
            Err(Error::RuntimeInvariant)
        }

        fn delete(&mut self, key: Key) -> Result<()> {
            self.record_mutation(key, None)
        }

        fn commit(self: Box<Self>) -> BoxFuture<'static, Result<CommitEvidence>> {
            let mutation_keys = self.mutations.keys().cloned().collect::<BTreeSet<_>>();
            Box::pin(futures::future::ready(
                if self.locked_keys == mutation_keys {
                    if mutation_keys.is_empty() {
                        Ok(CommitEvidence::ReadOnly)
                    } else {
                        Ok(CommitEvidence::OnePhase {
                            post_apply_pin: PostApplyPinStatus::Current,
                        })
                    }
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
    }

    impl Fixture {
        fn new() -> Self {
            let catalog = catalog();
            let transaction = FakeTransaction::new(&catalog);
            Self {
                catalog,
                transaction,
                flow: TpccRunTransaction::default(),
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

        fn seed(&mut self, order_ids: &[i64; DELIVERY_DISTRICT_COUNT], lines_per_order: usize) {
            for (index, order_id) in order_ids.iter().copied().enumerate() {
                if order_id == 0 {
                    continue;
                }
                let district = district_id(index).unwrap();
                let customer_id = 100 + district;

                let new_order = plan(
                    &self.catalog,
                    TpccRunStatementId::DeliverySelectNewOrderForUpdate,
                );
                seed_scan_and_lock(
                    &mut self.transaction,
                    &new_order,
                    &handle(&[WAREHOUSE_ID, district, order_id]),
                    &[],
                );

                let update_order = plan(&self.catalog, TpccRunStatementId::DeliveryUpdateOrders);
                seed_lock(
                    &mut self.transaction,
                    &update_order,
                    &handle(&[WAREHOUSE_ID, district, order_id]),
                    &[
                        ("o_c_id", Datum::Int(customer_id)),
                        ("o_carrier_id", Datum::Null),
                    ],
                );
                let select_order = plan(&self.catalog, TpccRunStatementId::DeliverySelectOrders);
                seed_snapshot(
                    &mut self.transaction,
                    &select_order,
                    &handle(&[WAREHOUSE_ID, district, order_id]),
                    &[
                        ("o_c_id", Datum::Int(customer_id)),
                        ("o_carrier_id", Datum::Null),
                    ],
                );

                let order_line = plan(&self.catalog, TpccRunStatementId::DeliveryUpdateOrderLines);
                for line in 1..=lines_per_order {
                    seed_scan_and_lock(
                        &mut self.transaction,
                        &order_line,
                        &handle(&[
                            WAREHOUSE_ID,
                            district,
                            order_id,
                            i64::try_from(line).unwrap(),
                        ]),
                        &[
                            ("ol_amount", Datum::Decimal(decimal("1.00"))),
                            ("ol_delivery_d", Datum::Null),
                        ],
                    );
                }

                let customer = plan(&self.catalog, TpccRunStatementId::DeliveryUpdateCustomer);
                seed_lock(
                    &mut self.transaction,
                    &customer,
                    &handle(&[WAREHOUSE_ID, district, customer_id]),
                    &[
                        ("c_balance", Datum::Decimal(decimal("10.00"))),
                        ("c_delivery_cnt", Datum::Int(2)),
                    ],
                );
            }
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
            ColumnTypeTag::DateTime => Datum::DateTime(datetime("2026-07-27 20:00:00")),
            ColumnTypeTag::Char | ColumnTypeTag::VarChar => Datum::Bytes(b"x".to_vec()),
        }
    }

    fn encoded_row(
        plan: &LocalTpccPlan,
        handle: &RowHandle,
        overrides: &[(&str, Datum)],
    ) -> (Key, Vec<u8>) {
        let dependency = &plan.dependencies()[0];
        let schema = table_schema(dependency.table.name()).unwrap();
        let mut values = dependency
            .row_columns
            .iter()
            .copied()
            .map(default_value)
            .collect::<Vec<_>>();
        let RowHandle::Clustered(handle_values) = handle else {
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
        let encoded_handle = encode_row_handle(&dependency.primary_columns, handle).unwrap();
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
        (key, value)
    }

    fn seed_scan_and_lock(
        transaction: &mut FakeTransaction,
        plan: &LocalTpccPlan,
        handle: &RowHandle,
        overrides: &[(&str, Datum)],
    ) {
        let (key, value) = encoded_row(plan, handle, overrides);
        assert!(
            transaction
                .scan_values
                .insert(key.to_raw().unwrap(), value.clone())
                .is_none()
        );
        assert!(
            transaction
                .lock_values
                .insert(key.as_encoded().to_vec(), value)
                .is_none()
        );
    }

    fn seed_lock(
        transaction: &mut FakeTransaction,
        plan: &LocalTpccPlan,
        handle: &RowHandle,
        overrides: &[(&str, Datum)],
    ) {
        let (key, value) = encoded_row(plan, handle, overrides);
        assert!(
            transaction
                .lock_values
                .insert(key.as_encoded().to_vec(), value)
                .is_none()
        );
    }

    fn seed_snapshot(
        transaction: &mut FakeTransaction,
        plan: &LocalTpccPlan,
        handle: &RowHandle,
        overrides: &[(&str, Datum)],
    ) {
        let (key, value) = encoded_row(plan, handle, overrides);
        assert!(
            transaction
                .snapshot_values
                .insert(key.as_encoded().to_vec(), value)
                .is_none()
        );
    }

    fn mutation_row(
        transaction: &FakeTransaction,
        plan: &LocalTpccPlan,
        handle: &RowHandle,
    ) -> DecodedRow {
        let dependency = &plan.dependencies()[0];
        let encoded_handle = encode_row_handle(&dependency.primary_columns, handle).unwrap();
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
        let value = transaction
            .mutations
            .get(key.as_encoded())
            .unwrap()
            .as_ref()
            .unwrap();
        DecodedRow::decode(dependency, &encoded_handle, value).unwrap()
    }

    fn handle(values: &[i64]) -> RowHandle {
        RowHandle::clustered(values.iter().copied().map(Datum::Int).collect()).unwrap()
    }

    fn tuple_values(order_ids: &[i64; DELIVERY_DISTRICT_COUNT]) -> Vec<ValueInner<'static>> {
        order_ids
            .iter()
            .enumerate()
            .flat_map(|(index, order_id)| {
                [
                    ValueInner::Int(WAREHOUSE_ID),
                    ValueInner::Int(district_id(index).unwrap()),
                    ValueInner::Int(*order_id),
                ]
            })
            .collect()
    }

    fn prefixed_values(
        prefix: ValueInner<'static>,
        order_ids: &[i64; DELIVERY_DISTRICT_COUNT],
    ) -> Vec<ValueInner<'static>> {
        std::iter::once(prefix)
            .chain(tuple_values(order_ids))
            .collect()
    }

    fn run_delivery(
        fixture: &mut Fixture,
        order_ids: &[i64; DELIVERY_DISTRICT_COUNT],
        amount: &'static [u8],
    ) -> Result<()> {
        for (index, order_id) in order_ids.iter().enumerate() {
            let result = fixture.execute(
                TpccRunStatementId::DeliverySelectNewOrderForUpdate,
                [
                    ValueInner::Int(WAREHOUSE_ID),
                    ValueInner::Int(district_id(index)?),
                ],
            )?;
            assert_eq!(result.rows().len(), usize::from(*order_id != 0));
        }
        fixture.execute(
            TpccRunStatementId::DeliveryDeleteNewOrders,
            tuple_values(order_ids),
        )?;
        fixture.execute(
            TpccRunStatementId::DeliveryUpdateOrders,
            prefixed_values(ValueInner::Int(CARRIER_ID), order_ids),
        )?;
        fixture.execute(
            TpccRunStatementId::DeliverySelectOrders,
            tuple_values(order_ids),
        )?;
        fixture.execute(
            TpccRunStatementId::DeliveryUpdateOrderLines,
            prefixed_values(ValueInner::Datetime(DELIVERY_DATE), order_ids),
        )?;
        fixture.execute(
            TpccRunStatementId::DeliverySumOrderLineAmounts,
            tuple_values(order_ids),
        )?;
        for (index, order_id) in order_ids.iter().enumerate() {
            if *order_id == 0 {
                continue;
            }
            let district = district_id(index)?;
            fixture.execute(
                TpccRunStatementId::DeliveryUpdateCustomer,
                [
                    ValueInner::Bytes(amount),
                    ValueInner::Int(WAREHOUSE_ID),
                    ValueInner::Int(district),
                    ValueInner::Int(100 + district),
                ],
            )?;
        }
        Ok(())
    }

    #[test]
    fn mixed_empty_districts_delete_update_and_commit_exact_obligations() {
        let order_ids = [1001, 0, 1003, 0, 0, 0, 0, 0, 0, 1010];
        let mut fixture = Fixture::new();
        fixture.seed(&order_ids, 2);

        run_delivery(&mut fixture, &order_ids, b"2.00").unwrap();

        assert_eq!(
            fixture.flow.validate_commit().unwrap(),
            CommitExpectation::OnePhase
        );
        assert_eq!(fixture.transaction.locked_keys.len(), 15);
        assert_eq!(fixture.transaction.mutations.len(), 15);
        assert_eq!(
            fixture
                .transaction
                .mutations
                .values()
                .filter(|value| value.is_none())
                .count(),
            3
        );

        let order_plan = plan(&fixture.catalog, TpccRunStatementId::DeliveryUpdateOrders);
        let order = mutation_row(
            &fixture.transaction,
            &order_plan,
            &handle(&[WAREHOUSE_ID, 1, order_ids[0]]),
        );
        assert_eq!(
            row_value(&order, &order_plan.dependencies()[0], "o_carrier_id").unwrap(),
            &Datum::Int(CARRIER_ID)
        );

        let line_plan = plan(
            &fixture.catalog,
            TpccRunStatementId::DeliveryUpdateOrderLines,
        );
        let line = mutation_row(
            &fixture.transaction,
            &line_plan,
            &handle(&[WAREHOUSE_ID, 1, order_ids[0], 1]),
        );
        assert_eq!(
            row_value(&line, &line_plan.dependencies()[0], "ol_delivery_d").unwrap(),
            &Datum::DateTime(datetime("2026-07-27 20:00:00"))
        );

        let customer_plan = plan(&fixture.catalog, TpccRunStatementId::DeliveryUpdateCustomer);
        let customer = mutation_row(
            &fixture.transaction,
            &customer_plan,
            &handle(&[WAREHOUSE_ID, 1, 101]),
        );
        assert_eq!(
            row_value(&customer, &customer_plan.dependencies()[0], "c_balance").unwrap(),
            &Datum::Decimal(decimal("12.00"))
        );
        assert_eq!(
            row_value(
                &customer,
                &customer_plan.dependencies()[0],
                "c_delivery_cnt"
            )
            .unwrap(),
            &Datum::Int(3)
        );
        assert!(matches!(
            block_on(Box::new(fixture.transaction).commit()).unwrap(),
            CommitEvidence::OnePhase { .. }
        ));
    }

    #[test]
    fn all_empty_districts_complete_as_read_only() {
        let order_ids = [0; DELIVERY_DISTRICT_COUNT];
        let mut fixture = Fixture::new();

        run_delivery(&mut fixture, &order_ids, b"0.00").unwrap();

        assert_eq!(
            fixture.flow.validate_commit().unwrap(),
            CommitExpectation::ReadOnly
        );
        assert!(fixture.transaction.locked_keys.is_empty());
        assert!(fixture.transaction.mutations.is_empty());
        assert_eq!(
            block_on(Box::new(fixture.transaction).commit()).unwrap(),
            CommitEvidence::ReadOnly
        );
    }

    #[test]
    fn maximum_delivery_uses_exactly_one_hundred_eighty_keys() {
        let order_ids = std::array::from_fn(|index| 2000 + i64::try_from(index).unwrap());
        let mut fixture = Fixture::new();
        fixture.seed(&order_ids, 15);

        run_delivery(&mut fixture, &order_ids, b"15.00").unwrap();

        assert_eq!(
            fixture.flow.validate_commit().unwrap(),
            CommitExpectation::OnePhase
        );
        assert_eq!(fixture.transaction.locked_keys.len(), 180);
        assert_eq!(fixture.transaction.mutations.len(), 180);
    }

    #[test]
    fn select_new_order_skips_snapshot_candidate_deleted_before_current_lock() {
        let mut fixture = Fixture::new();
        let select = plan(
            &fixture.catalog,
            TpccRunStatementId::DeliverySelectNewOrderForUpdate,
        );
        let deleted = handle(&[WAREHOUSE_ID, 1, 3001]);
        let current = handle(&[WAREHOUSE_ID, 1, 3002]);
        seed_scan_and_lock(&mut fixture.transaction, &select, &deleted, &[]);
        seed_scan_and_lock(&mut fixture.transaction, &select, &current, &[]);
        let (deleted_key, _) = encoded_row(&select, &deleted, &[]);
        assert!(
            fixture
                .transaction
                .lock_values
                .remove(deleted_key.as_encoded())
                .is_some()
        );

        let result = fixture
            .execute(
                TpccRunStatementId::DeliverySelectNewOrderForUpdate,
                [ValueInner::Int(WAREHOUSE_ID), ValueInner::Int(1)],
            )
            .unwrap();

        assert_eq!(result.rows()[0].as_ref(), &[Datum::Int(3002)]);
        assert_eq!(fixture.transaction.locked_keys.len(), 1);
    }

    #[test]
    fn lock_conflict_preserves_partial_state_for_explicit_rollback() {
        let order_ids = [3001, 0, 0, 0, 0, 0, 0, 0, 0, 0];
        let mut fixture = Fixture::new();
        fixture.seed(&order_ids, 1);
        fixture.transaction.fail_lock_on = Some(2);

        for index in 0..DELIVERY_DISTRICT_COUNT {
            fixture
                .execute(
                    TpccRunStatementId::DeliverySelectNewOrderForUpdate,
                    [
                        ValueInner::Int(WAREHOUSE_ID),
                        ValueInner::Int(district_id(index).unwrap()),
                    ],
                )
                .unwrap();
        }
        fixture
            .execute(
                TpccRunStatementId::DeliveryDeleteNewOrders,
                tuple_values(&order_ids),
            )
            .unwrap();
        fixture
            .execute(
                TpccRunStatementId::DeliveryUpdateOrders,
                prefixed_values(ValueInner::Int(CARRIER_ID), &order_ids),
            )
            .unwrap_err();
        fixture.flow.validate_commit().unwrap_err();
        assert_eq!(fixture.transaction.mutations.len(), 1);

        let rollbacks = Arc::clone(&fixture.transaction.rollbacks);
        block_on(Box::new(fixture.transaction).rollback()).unwrap();
        assert_eq!(rollbacks.load(Ordering::SeqCst), 1);
    }
}
