// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Exact OS-01 through OS-05 statement flow for one OrderStatus transaction.

use std::convert::TryFrom;

use txn_types::TimeStamp;

use super::{
    aggregate::CustomerCount,
    index::{
        SecondaryIndexDirection, SecondaryIndexOptions, SecondaryIndexWorkspace,
        secondary_index_prefix_cursor,
    },
    inventory::TpccRunStatementId,
    plan::{BoundCatalogDependency, LocalTpccPlan},
    range::{
        PrimaryRangeDirection, PrimaryRangeOptions, PrimaryRangeWorkspace, primary_prefix_cursor,
    },
    read::{PrimaryReadWorkspace, primary_point_get},
    transaction::TpccTransactionContext,
    update::CurrentValueWorkspace,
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

const MAX_ORDER_STATUS_STATEMENTS: u8 = 4;
const CUSTOMER_PAGE_KEYS: usize = 256;
const ORDER_LINE_PAGE_KEYS: usize = 16;

#[derive(Clone)]
struct OrderStatusState {
    warehouse_id: i64,
    district_id: i64,
    customer_id: i64,
    order_id: Option<i64>,
    selected_by_last_name: bool,
}

enum Phase {
    Initial,
    CustomerCounted {
        warehouse_id: i64,
        district_id: i64,
        last_name: Vec<u8>,
        count: usize,
    },
    CustomerSelected(OrderStatusState),
    LatestOrderSelected(OrderStatusState),
    Complete {
        selected_by_last_name: bool,
    },
    RollbackOnly,
}

/// Bounded cross-statement state for the pinned client OrderStatus sequence.
pub(crate) struct OrderStatusExecution {
    phase: Phase,
    statement_executions: u8,
    start_ts: Option<TimeStamp>,
}

impl Default for OrderStatusExecution {
    fn default() -> Self {
        Self {
            phase: Phase::Initial,
            statement_executions: 0,
            start_ts: None,
        }
    }
}

impl OrderStatusExecution {
    pub(crate) async fn execute(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        parameters: &TypedParameters,
    ) -> Result<TypedQueryResult> {
        self.validate_snapshot(transaction)?;
        self.statement_executions = self
            .statement_executions
            .checked_add(1)
            .filter(|count| *count <= MAX_ORDER_STATUS_STATEMENTS)
            .ok_or_else(resource_limit)?;

        match plan.id() {
            TpccRunStatementId::OrderStatusCountCustomersByLastName => {
                self.count_customers_by_last_name(context, transaction, plan, parameters)
                    .await
            }
            TpccRunStatementId::OrderStatusSelectCustomerByLastName => {
                self.select_customer_by_last_name(context, transaction, plan, parameters)
                    .await
            }
            TpccRunStatementId::OrderStatusSelectCustomerById => {
                self.select_customer_by_id(context, transaction, plan, parameters)
                    .await
            }
            TpccRunStatementId::OrderStatusSelectLatestOrder => {
                self.select_latest_order(context, transaction, plan, parameters)
                    .await
            }
            TpccRunStatementId::OrderStatusSelectOrderLines => {
                self.select_order_lines(context, transaction, plan, parameters)
                    .await
            }
            _ => Err(invalid_session_state()),
        }
    }

    pub(crate) fn validate_commit(&self, workspace: &CurrentValueWorkspace) -> Result<()> {
        let Phase::Complete {
            selected_by_last_name,
        } = self.phase
        else {
            return Err(invalid_session_state());
        };
        let expected_statements = 3_u8
            .checked_add(u8::from(selected_by_last_name))
            .ok_or(Error::RuntimeInvariant)?;
        let usage = workspace.usage();
        if self.start_ts.is_none_or(TimeStamp::is_zero)
            || self.statement_executions != expected_statements
            || usage.input_key_count() != 0
            || usage.unique_lock_key_count() != 0
            || usage.mutation_count() != 0
        {
            return Err(Error::LocalTransactionInvariant);
        }
        Ok(())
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

    async fn count_customers_by_last_name(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        parameters: &TypedParameters,
    ) -> Result<TypedQueryResult> {
        if !matches!(self.phase, Phase::Initial) {
            return Err(invalid_session_state());
        }
        let warehouse_id = parameter_int(parameters, 0)?;
        let district_id = parameter_int(parameters, 1)?;
        let last_name = parameter_bytes(parameters, 2)?;
        let prefix = customer_prefix(warehouse_id, district_id, last_name);
        let mut workspace = SecondaryIndexWorkspace::new(plan)?;
        let mut cursor = secondary_index_prefix_cursor(
            plan,
            transaction.group(),
            &mut workspace,
            0,
            &prefix,
            SecondaryIndexOptions::new(
                SecondaryIndexDirection::Forward,
                CUSTOMER_PAGE_KEYS,
                plan.bounds().maximum_workspace_bytes,
                plan.bounds().maximum_accessed_rows,
            ),
        )?;
        let mut count = CustomerCount::new(plan)?;
        loop {
            let Some(page) = cursor
                .next_page(context, transaction, plan, &mut workspace)
                .await?
            else {
                break;
            };
            count.add_page(&page)?;
        }
        let result = count.finish(plan)?;
        let count = result_count(&result)?;
        self.phase = Phase::CustomerCounted {
            warehouse_id,
            district_id,
            last_name: last_name.to_vec(),
            count,
        };
        Ok(result)
    }

    async fn select_customer_by_last_name(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        parameters: &TypedParameters,
    ) -> Result<TypedQueryResult> {
        let Phase::CustomerCounted {
            warehouse_id,
            district_id,
            last_name,
            count,
        } = &self.phase
        else {
            return Err(invalid_session_state());
        };
        let warehouse_id = *warehouse_id;
        let district_id = *district_id;
        let expected_count = *count;
        if parameter_int(parameters, 0)? != warehouse_id
            || parameter_int(parameters, 1)? != district_id
            || parameter_bytes(parameters, 2)? != last_name
        {
            return Err(invalid_parameter());
        }
        let prefix = customer_prefix(warehouse_id, district_id, last_name);
        let mut workspace = SecondaryIndexWorkspace::new(plan)?;
        let mut cursor = secondary_index_prefix_cursor(
            plan,
            transaction.group(),
            &mut workspace,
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
                .next_page(context, transaction, plan, &mut workspace)
                .await?
            else {
                break;
            };
            for entry in page.entries() {
                let row = entry.row().ok_or(Error::RuntimeInvariant)?;
                result.push(project_values(
                    row,
                    &plan.dependencies()[0],
                    &["c_balance", "c_first", "c_middle", "c_id"],
                )?)?;
            }
        }
        let result = result.finish();
        if result.rows().len() != expected_count {
            return Err(Error::LocalTransactionInvariant);
        }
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
        let customer_id = positive_result_int(&result, middle, 3)?;
        self.phase = Phase::CustomerSelected(OrderStatusState {
            warehouse_id,
            district_id,
            customer_id,
            order_id: None,
            selected_by_last_name: true,
        });
        Ok(result)
    }

    async fn select_customer_by_id(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        parameters: &TypedParameters,
    ) -> Result<TypedQueryResult> {
        if !matches!(self.phase, Phase::Initial) {
            return Err(invalid_session_state());
        }
        let warehouse_id = parameter_int(parameters, 0)?;
        let district_id = parameter_int(parameters, 1)?;
        let customer_id = parameter_int(parameters, 2)?;
        let handle = int_handle(&[warehouse_id, district_id, customer_id])?;
        let mut workspace = PrimaryReadWorkspace::new(plan)?;
        let read =
            primary_point_get(context, transaction, plan, &mut workspace, 0, &handle).await?;
        let result = project_rows(
            plan,
            read.row().into_iter(),
            &["c_balance", "c_first", "c_middle", "c_last"],
        )?;
        if read.row().is_none() {
            self.phase = Phase::RollbackOnly;
            return Ok(result);
        }
        self.phase = Phase::CustomerSelected(OrderStatusState {
            warehouse_id,
            district_id,
            customer_id,
            order_id: None,
            selected_by_last_name: false,
        });
        Ok(result)
    }

    async fn select_latest_order(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        parameters: &TypedParameters,
    ) -> Result<TypedQueryResult> {
        let Phase::CustomerSelected(state) = &self.phase else {
            return Err(invalid_session_state());
        };
        validate_customer_identity(parameters, state)?;
        let prefix = [
            Datum::Int(state.warehouse_id),
            Datum::Int(state.district_id),
            Datum::Int(state.customer_id),
        ];
        let mut workspace = SecondaryIndexWorkspace::new(plan)?;
        let mut cursor = secondary_index_prefix_cursor(
            plan,
            transaction.group(),
            &mut workspace,
            0,
            &prefix,
            SecondaryIndexOptions::new(
                SecondaryIndexDirection::Reverse,
                1,
                plan.bounds().maximum_workspace_bytes,
                1,
            ),
        )?;
        let mut result = ResultBuilder::new(plan)?;
        loop {
            let Some(page) = cursor
                .next_page(context, transaction, plan, &mut workspace)
                .await?
            else {
                break;
            };
            for entry in page.entries() {
                let row = entry.row().ok_or(Error::RuntimeInvariant)?;
                result.push(project_values(
                    row,
                    &plan.dependencies()[0],
                    &["o_id", "o_carrier_id", "o_entry_d"],
                )?)?;
            }
        }
        let result = result.finish();
        if result.rows().is_empty() {
            self.phase = Phase::RollbackOnly;
            return Ok(result);
        }
        let order_id = positive_result_int(&result, 0, 0)?;
        let mut state = state.clone();
        state.order_id = Some(order_id);
        self.phase = Phase::LatestOrderSelected(state);
        Ok(result)
    }

    async fn select_order_lines(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        parameters: &TypedParameters,
    ) -> Result<TypedQueryResult> {
        let Phase::LatestOrderSelected(state) = &self.phase else {
            return Err(invalid_session_state());
        };
        let order_id = state.order_id.ok_or(Error::RuntimeInvariant)?;
        if parameter_int(parameters, 0)? != state.warehouse_id
            || parameter_int(parameters, 1)? != state.district_id
            || parameter_int(parameters, 2)? != order_id
        {
            return Err(invalid_parameter());
        }
        let prefix = [
            Datum::Int(state.warehouse_id),
            Datum::Int(state.district_id),
            Datum::Int(order_id),
        ];
        let mut workspace = PrimaryRangeWorkspace::new(plan)?;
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
                plan.bounds().maximum_accessed_rows,
            ),
        )?;
        let mut result = ResultBuilder::new(plan)?;
        loop {
            let Some(page) = cursor
                .next_page(context, transaction, plan, &mut workspace)
                .await?
            else {
                break;
            };
            for row in page.rows() {
                result.push(project_values(
                    row,
                    &plan.dependencies()[0],
                    &[
                        "ol_i_id",
                        "ol_supply_w_id",
                        "ol_quantity",
                        "ol_amount",
                        "ol_delivery_d",
                    ],
                )?)?;
            }
        }
        self.phase = Phase::Complete {
            selected_by_last_name: state.selected_by_last_name,
        };
        Ok(result.finish())
    }
}

fn customer_prefix(warehouse_id: i64, district_id: i64, last_name: &[u8]) -> [Datum; 3] {
    [
        Datum::Int(warehouse_id),
        Datum::Int(district_id),
        Datum::Bytes(last_name.to_vec()),
    ]
}

fn validate_customer_identity(
    parameters: &TypedParameters,
    state: &OrderStatusState,
) -> Result<()> {
    if parameter_int(parameters, 0)? != state.warehouse_id
        || parameter_int(parameters, 1)? != state.district_id
        || parameter_int(parameters, 2)? != state.customer_id
    {
        return Err(invalid_parameter());
    }
    Ok(())
}

fn result_count(result: &TypedQueryResult) -> Result<usize> {
    match result.rows() {
        [row] => match row.as_ref() {
            [Datum::Int(count)] if *count >= 0 => {
                usize::try_from(*count).map_err(|_| Error::RuntimeInvariant)
            }
            _ => Err(Error::RuntimeInvariant),
        },
        _ => Err(Error::RuntimeInvariant),
    }
}

fn positive_result_int(result: &TypedQueryResult, row: usize, column: usize) -> Result<i64> {
    match result.rows().get(row).and_then(|values| values.get(column)) {
        Some(Datum::Int(value)) if *value > 0 => Ok(*value),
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
        result.push(project_values(row, dependency, columns)?)?;
    }
    Ok(result.finish())
}

fn project_values(
    row: &DecodedRow,
    dependency: &BoundCatalogDependency,
    columns: &[&str],
) -> Result<Vec<Datum>> {
    columns
        .iter()
        .map(|name| row_value(row, dependency, name).cloned())
        .collect()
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

fn parameter_int(parameters: &TypedParameters, index: usize) -> Result<i64> {
    match parameter_datum(parameters, index)? {
        Datum::Int(value) if *value > 0 => Ok(*value),
        _ => Err(invalid_parameter()),
    }
}

fn parameter_bytes(parameters: &TypedParameters, index: usize) -> Result<&[u8]> {
    match parameter_datum(parameters, index)? {
        Datum::Bytes(value) if !value.is_empty() => Ok(value),
        _ => Err(invalid_parameter()),
    }
}

fn int_handle(values: &[i64]) -> Result<RowHandle> {
    RowHandle::clustered(values.iter().copied().map(Datum::Int).collect())
        .map_err(|_| invalid_parameter())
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
    use txn_types::{Key, KvPair};

    use super::*;
    use crate::{
        embedded_sql::{
            catalog::snapshot::CatalogSnapshot,
            executor::CommitEvidence,
            tpcc::{
                run::coordinator::{CommitExpectation, TpccRunTransaction},
                schema::{TPCC_TABLES, table_schema},
            },
        },
        storage::{
            local_txn::{
                PessimisticLockBatchResult, PessimisticLockRequest, PinnedTableGroup, ScanRequest,
            },
            table_group_codec::{
                ColumnDescriptor, ColumnTypeTag, encode_index_value, encode_row_handle,
                encode_row_value, encode_secondary_index_suffix,
            },
        },
    };

    const WAREHOUSE_ID: i64 = 1;
    const DISTRICT_ID: i64 = 2;
    const CUSTOMER_ID: i64 = 20;
    const LAST_NAME: &[u8] = b"BARBARBAR";
    const LATEST_ORDER_ID: i64 = 700;

    struct FakeTransaction {
        group: PinnedTableGroup,
        start_ts: TimeStamp,
        point_values: BTreeMap<Vec<u8>, Vec<u8>>,
        scan_values: BTreeMap<Vec<u8>, Vec<u8>>,
        get_calls: usize,
        scan_calls: usize,
        lock_calls: usize,
        mutation_calls: usize,
        rollbacks: Arc<AtomicUsize>,
    }

    impl FakeTransaction {
        fn new(catalog: &CatalogSnapshot) -> Self {
            Self {
                group: PinnedTableGroup::for_test(1, 1, catalog.versions().metadata, 1),
                start_ts: TimeStamp::new(100),
                point_values: BTreeMap::new(),
                scan_values: BTreeMap::new(),
                get_calls: 0,
                scan_calls: 0,
                lock_calls: 0,
                mutation_calls: 0,
                rollbacks: Arc::new(AtomicUsize::new(0)),
            }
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
            self.get_calls += 1;
            Box::pin(futures::future::ready(Ok(self
                .point_values
                .get(key.as_encoded())
                .cloned())))
        }

        fn scan(&mut self, request: ScanRequest) -> BoxFuture<'_, Result<Vec<KvPair>>> {
            self.scan_calls += 1;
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
            _request: PessimisticLockRequest,
        ) -> BoxFuture<'_, Result<PessimisticLockBatchResult>> {
            self.lock_calls += 1;
            Box::pin(futures::future::ready(Err(
                Error::LocalTransactionInvariant,
            )))
        }

        fn put(&mut self, _key: Key, _value: Vec<u8>) -> Result<()> {
            self.mutation_calls += 1;
            Err(Error::LocalTransactionInvariant)
        }

        fn insert(&mut self, _key: Key, _value: Vec<u8>) -> Result<()> {
            self.mutation_calls += 1;
            Err(Error::LocalTransactionInvariant)
        }

        fn delete(&mut self, _key: Key) -> Result<()> {
            self.mutation_calls += 1;
            Err(Error::LocalTransactionInvariant)
        }

        fn commit(self: Box<Self>) -> BoxFuture<'static, Result<CommitEvidence>> {
            Box::pin(futures::future::ready(
                if self.lock_calls == 0 && self.mutation_calls == 0 {
                    Ok(CommitEvidence::ReadOnly)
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

    fn seed_point_row(
        transaction: &mut FakeTransaction,
        plan: &LocalTpccPlan,
        handle: &RowHandle,
        overrides: &[(&str, Datum)],
    ) {
        let (key, value) = encoded_row(plan, handle, overrides);
        assert!(
            transaction
                .point_values
                .insert(key.as_encoded().to_vec(), value)
                .is_none()
        );
    }

    fn seed_scan_row(
        transaction: &mut FakeTransaction,
        plan: &LocalTpccPlan,
        handle: &RowHandle,
        overrides: &[(&str, Datum)],
    ) {
        let (key, value) = encoded_row(plan, handle, overrides);
        assert!(
            transaction
                .scan_values
                .insert(key.to_raw().unwrap(), value)
                .is_none()
        );
    }

    fn seed_index(
        transaction: &mut FakeTransaction,
        plan: &LocalTpccPlan,
        values: &[Datum],
        handle: &RowHandle,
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
        let suffix =
            encode_secondary_index_suffix(&columns, values, &dependency.primary_columns, handle)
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
                .scan_values
                .insert(key, encode_index_value())
                .is_none()
        );
    }

    fn seed_customer_by_id(fixture: &mut Fixture, customer_id: i64) {
        let customer = plan(
            &fixture.catalog,
            TpccRunStatementId::OrderStatusSelectCustomerById,
        );
        seed_point_row(
            &mut fixture.transaction,
            &customer,
            &int_handle(&[WAREHOUSE_ID, DISTRICT_ID, customer_id]).unwrap(),
            &[
                ("c_balance", Datum::Decimal(decimal("123.45"))),
                ("c_first", Datum::Bytes(b"BOB".to_vec())),
                ("c_middle", Datum::Bytes(b"OE".to_vec())),
                ("c_last", Datum::Bytes(LAST_NAME.to_vec())),
            ],
        );
    }

    fn seed_last_name_customers(fixture: &mut Fixture) {
        let customer = plan(
            &fixture.catalog,
            TpccRunStatementId::OrderStatusSelectCustomerByLastName,
        );
        for (customer_id, first_name) in [
            (10, b"ALICE".as_slice()),
            (20, b"BOB"),
            (25, b"BOB"),
            (30, b"CAROL"),
        ] {
            let handle = int_handle(&[WAREHOUSE_ID, DISTRICT_ID, customer_id]).unwrap();
            seed_index(
                &mut fixture.transaction,
                &customer,
                &[
                    Datum::Int(WAREHOUSE_ID),
                    Datum::Int(DISTRICT_ID),
                    Datum::Bytes(LAST_NAME.to_vec()),
                    Datum::Bytes(first_name.to_vec()),
                ],
                &handle,
            );
            seed_point_row(
                &mut fixture.transaction,
                &customer,
                &handle,
                &[
                    ("c_last", Datum::Bytes(LAST_NAME.to_vec())),
                    ("c_first", Datum::Bytes(first_name.to_vec())),
                    ("c_middle", Datum::Bytes(b"OE".to_vec())),
                    ("c_balance", Datum::Decimal(decimal("123.45"))),
                ],
            );
        }
    }

    fn seed_order(fixture: &mut Fixture, customer_id: i64, order_id: i64) {
        let order = plan(
            &fixture.catalog,
            TpccRunStatementId::OrderStatusSelectLatestOrder,
        );
        let handle = int_handle(&[WAREHOUSE_ID, DISTRICT_ID, order_id]).unwrap();
        seed_index(
            &mut fixture.transaction,
            &order,
            &[
                Datum::Int(WAREHOUSE_ID),
                Datum::Int(DISTRICT_ID),
                Datum::Int(customer_id),
                Datum::Int(order_id),
            ],
            &handle,
        );
        seed_point_row(
            &mut fixture.transaction,
            &order,
            &handle,
            &[
                ("o_c_id", Datum::Int(customer_id)),
                ("o_carrier_id", Datum::Null),
                (
                    "o_entry_d",
                    Datum::DateTime(datetime("2026-07-27 12:34:56")),
                ),
            ],
        );
    }

    fn seed_order_lines(fixture: &mut Fixture, order_id: i64, count: i64) {
        let order_line = plan(
            &fixture.catalog,
            TpccRunStatementId::OrderStatusSelectOrderLines,
        );
        for line in 1..=count {
            seed_scan_row(
                &mut fixture.transaction,
                &order_line,
                &int_handle(&[WAREHOUSE_ID, DISTRICT_ID, order_id, line]).unwrap(),
                &[
                    ("ol_i_id", Datum::Int(100 + line)),
                    ("ol_supply_w_id", Datum::Int(WAREHOUSE_ID)),
                    ("ol_quantity", Datum::Int(5)),
                    ("ol_amount", Datum::Decimal(decimal("12.34"))),
                    (
                        "ol_delivery_d",
                        if line % 2 == 0 {
                            Datum::Null
                        } else {
                            Datum::DateTime(datetime("2026-07-27 12:35:00"))
                        },
                    ),
                ],
            );
        }
    }

    fn select_customer_by_id(fixture: &mut Fixture, customer_id: i64) -> TypedQueryResult {
        fixture
            .execute(
                TpccRunStatementId::OrderStatusSelectCustomerById,
                [
                    ValueInner::Int(WAREHOUSE_ID),
                    ValueInner::Int(DISTRICT_ID),
                    ValueInner::Int(customer_id),
                ],
            )
            .unwrap()
    }

    fn select_latest_order(fixture: &mut Fixture, customer_id: i64) -> TypedQueryResult {
        fixture
            .execute(
                TpccRunStatementId::OrderStatusSelectLatestOrder,
                [
                    ValueInner::Int(WAREHOUSE_ID),
                    ValueInner::Int(DISTRICT_ID),
                    ValueInner::Int(customer_id),
                ],
            )
            .unwrap()
    }

    fn select_order_lines(fixture: &mut Fixture, order_id: i64) -> Result<TypedQueryResult> {
        fixture.execute(
            TpccRunStatementId::OrderStatusSelectOrderLines,
            [
                ValueInner::Int(WAREHOUSE_ID),
                ValueInner::Int(DISTRICT_ID),
                ValueInner::Int(order_id),
            ],
        )
    }

    #[test]
    fn id_branch_returns_latest_order_and_fifteen_lines_read_only() {
        let mut fixture = Fixture::new();
        seed_customer_by_id(&mut fixture, CUSTOMER_ID);
        seed_order(&mut fixture, CUSTOMER_ID, LATEST_ORDER_ID - 1);
        seed_order(&mut fixture, CUSTOMER_ID, LATEST_ORDER_ID);
        seed_order_lines(&mut fixture, LATEST_ORDER_ID, 15);

        let customer = select_customer_by_id(&mut fixture, CUSTOMER_ID);
        assert_eq!(customer.rows().len(), 1);
        let order = select_latest_order(&mut fixture, CUSTOMER_ID);
        assert_eq!(order.rows()[0][0], Datum::Int(LATEST_ORDER_ID));
        assert_eq!(order.rows()[0][1], Datum::Null);
        let lines = select_order_lines(&mut fixture, LATEST_ORDER_ID).unwrap();
        assert_eq!(lines.rows().len(), 15);
        assert_eq!(lines.rows()[0][0], Datum::Int(101));
        assert_eq!(lines.rows()[14][0], Datum::Int(115));
        assert_eq!(
            fixture.flow.validate_commit().unwrap(),
            CommitExpectation::ReadOnly
        );
        assert_eq!(fixture.transaction.lock_calls, 0);
        assert_eq!(fixture.transaction.mutation_calls, 0);
    }

    #[test]
    fn last_name_even_tie_uses_lower_middle_and_empty_lines_can_commit() {
        let mut fixture = Fixture::new();
        seed_last_name_customers(&mut fixture);
        seed_order(&mut fixture, CUSTOMER_ID, LATEST_ORDER_ID);

        let count = fixture
            .execute(
                TpccRunStatementId::OrderStatusCountCustomersByLastName,
                [
                    ValueInner::Int(WAREHOUSE_ID),
                    ValueInner::Int(DISTRICT_ID),
                    ValueInner::Bytes(LAST_NAME),
                ],
            )
            .unwrap();
        assert_eq!(count.rows()[0].as_ref(), &[Datum::Int(4)]);
        let customers = fixture
            .execute(
                TpccRunStatementId::OrderStatusSelectCustomerByLastName,
                [
                    ValueInner::Int(WAREHOUSE_ID),
                    ValueInner::Int(DISTRICT_ID),
                    ValueInner::Bytes(LAST_NAME),
                ],
            )
            .unwrap();
        assert_eq!(
            customers
                .rows()
                .iter()
                .map(|row| row[3].clone())
                .collect::<Vec<_>>(),
            vec![
                Datum::Int(10),
                Datum::Int(20),
                Datum::Int(25),
                Datum::Int(30),
            ]
        );
        let order = select_latest_order(&mut fixture, CUSTOMER_ID);
        assert_eq!(order.rows()[0][0], Datum::Int(LATEST_ORDER_ID));
        assert!(
            select_order_lines(&mut fixture, LATEST_ORDER_ID)
                .unwrap()
                .rows()
                .is_empty()
        );
        assert_eq!(
            fixture.flow.validate_commit().unwrap(),
            CommitExpectation::ReadOnly
        );
    }

    #[test]
    fn missing_customer_or_latest_order_cannot_commit() {
        let mut missing_customer = Fixture::new();
        assert!(
            select_customer_by_id(&mut missing_customer, CUSTOMER_ID)
                .rows()
                .is_empty()
        );
        missing_customer.flow.validate_commit().unwrap_err();

        let mut missing_order = Fixture::new();
        seed_customer_by_id(&mut missing_order, CUSTOMER_ID);
        select_customer_by_id(&mut missing_order, CUSTOMER_ID);
        assert!(
            select_latest_order(&mut missing_order, CUSTOMER_ID)
                .rows()
                .is_empty()
        );
        missing_order.flow.validate_commit().unwrap_err();
    }

    #[test]
    fn sixteenth_order_line_fails_before_result_and_cannot_commit() {
        let mut fixture = Fixture::new();
        seed_customer_by_id(&mut fixture, CUSTOMER_ID);
        seed_order(&mut fixture, CUSTOMER_ID, LATEST_ORDER_ID);
        seed_order_lines(&mut fixture, LATEST_ORDER_ID, 16);
        select_customer_by_id(&mut fixture, CUSTOMER_ID);
        select_latest_order(&mut fixture, CUSTOMER_ID);
        let error = select_order_lines(&mut fixture, LATEST_ORDER_ID).unwrap_err();
        assert_eq!(error.class(), ErrorClass::ResourceLimit);
        fixture.flow.validate_commit().unwrap_err();
    }

    #[test]
    fn cross_statement_snapshot_drift_fails_before_latest_order_io() {
        let mut fixture = Fixture::new();
        seed_customer_by_id(&mut fixture, CUSTOMER_ID);
        seed_order(&mut fixture, CUSTOMER_ID, LATEST_ORDER_ID);
        select_customer_by_id(&mut fixture, CUSTOMER_ID);
        let scan_calls = fixture.transaction.scan_calls;
        fixture.transaction.start_ts = TimeStamp::new(101);
        assert!(matches!(
            fixture.execute(
                TpccRunStatementId::OrderStatusSelectLatestOrder,
                [
                    ValueInner::Int(WAREHOUSE_ID),
                    ValueInner::Int(DISTRICT_ID),
                    ValueInner::Int(CUSTOMER_ID),
                ],
            ),
            Err(Error::LocalTransactionInvariant)
        ));
        assert_eq!(fixture.transaction.scan_calls, scan_calls);
        fixture.flow.validate_commit().unwrap_err();
    }
}
