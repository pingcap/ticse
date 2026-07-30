// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Exact SL-01 and SL-02 statement flow for one StockLevel transaction.

use txn_types::TimeStamp;

use super::{
    aggregate::StockLevelJoin,
    inventory::TpccRunStatementId,
    plan::LocalTpccPlan,
    range::{
        PrimaryRangeDirection, PrimaryRangeOptions, PrimaryRangeWorkspace, primary_window_cursor,
    },
    read::{PrimaryReadWorkspace, primary_batch_get, primary_point_get},
    transaction::TpccTransactionContext,
    update::CurrentValueWorkspace,
    value::{ResultBuilder, TypedParameters, TypedQueryResult},
};
use crate::{
    embedded_sql::{
        error::{Error, Result},
        executor::ExecutionTransaction,
        types::{ErrorClass, RowErrorKind},
    },
    storage::table_group_codec::{Datum, RowHandle},
};

const MAX_STOCK_LEVEL_STATEMENTS: u8 = 2;
const STOCK_LEVEL_ORDER_COUNT: i64 = 20;
const MAX_STOCK_LEVEL_ORDER_LINES: u16 = 300;
const ORDER_LINE_PAGE_KEYS: usize = 256;

enum Phase {
    Initial,
    DistrictSelected {
        warehouse_id: i64,
        district_id: i64,
        next_order_id: i64,
    },
    Complete,
    RollbackOnly,
}

/// Bounded cross-statement state for the pinned client StockLevel sequence.
pub(crate) struct StockLevelExecution {
    phase: Phase,
    statement_executions: u8,
    start_ts: Option<TimeStamp>,
}

impl Default for StockLevelExecution {
    fn default() -> Self {
        Self {
            phase: Phase::Initial,
            statement_executions: 0,
            start_ts: None,
        }
    }
}

impl StockLevelExecution {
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
            .filter(|count| *count <= MAX_STOCK_LEVEL_STATEMENTS)
            .ok_or_else(resource_limit)?;

        match plan.id() {
            TpccRunStatementId::StockLevelSelectDistrict => {
                self.select_district(context, transaction, plan, parameters)
                    .await
            }
            TpccRunStatementId::StockLevelCountLowStock => {
                self.count_low_stock(context, transaction, plan, parameters)
                    .await
            }
            _ => Err(invalid_session_state()),
        }
    }

    pub(crate) fn validate_commit(&self, workspace: &CurrentValueWorkspace) -> Result<()> {
        let usage = workspace.usage();
        if !matches!(self.phase, Phase::Complete)
            || self.start_ts.is_none_or(TimeStamp::is_zero)
            || self.statement_executions != MAX_STOCK_LEVEL_STATEMENTS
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

    async fn select_district(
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
        let handle = int_handle(&[warehouse_id, district_id])?;
        let mut workspace = PrimaryReadWorkspace::new(plan)?;
        let read =
            primary_point_get(context, transaction, plan, &mut workspace, 0, &handle).await?;
        let mut result = ResultBuilder::new(plan)?;
        let Some(row) = read.row() else {
            self.phase = Phase::RollbackOnly;
            return Ok(result.finish());
        };
        let dependency = &plan.dependencies()[0];
        let next_order_id = match row_value(row, dependency, "d_next_o_id")? {
            Datum::Int(value) if *value > STOCK_LEVEL_ORDER_COUNT => *value,
            _ => return Err(corrupt_row()),
        };
        result.push(vec![Datum::Int(next_order_id)])?;
        self.phase = Phase::DistrictSelected {
            warehouse_id,
            district_id,
            next_order_id,
        };
        Ok(result.finish())
    }

    async fn count_low_stock(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        parameters: &TypedParameters,
    ) -> Result<TypedQueryResult> {
        let Phase::DistrictSelected {
            warehouse_id,
            district_id,
            next_order_id,
        } = &self.phase
        else {
            return Err(invalid_session_state());
        };
        let warehouse_id = *warehouse_id;
        let district_id = *district_id;
        let next_order_id = *next_order_id;
        let upper_order_id = parameter_int(parameters, 2)?;
        if parameter_int(parameters, 0)? != warehouse_id
            || parameter_int(parameters, 1)? != district_id
            || upper_order_id != next_order_id
            || parameter_int(parameters, 3)? != next_order_id
            || parameter_int(parameters, 4)? != warehouse_id
        {
            return Err(invalid_parameter());
        }
        let threshold = parameter_int(parameters, 5)?;
        let first_order_id = next_order_id
            .checked_sub(STOCK_LEVEL_ORDER_COUNT)
            .ok_or_else(invalid_parameter)?;
        let start = [
            Datum::Int(warehouse_id),
            Datum::Int(district_id),
            Datum::Int(first_order_id),
        ];
        let end = [
            Datum::Int(warehouse_id),
            Datum::Int(district_id),
            Datum::Int(next_order_id),
        ];
        let mut range_workspace = PrimaryRangeWorkspace::new(plan)?;
        let mut cursor = primary_window_cursor(
            plan,
            transaction.group(),
            &mut range_workspace,
            0,
            &start,
            &end,
            PrimaryRangeOptions::new(
                PrimaryRangeDirection::Forward,
                ORDER_LINE_PAGE_KEYS,
                plan.bounds().maximum_workspace_bytes,
                MAX_STOCK_LEVEL_ORDER_LINES,
            ),
        )?;
        let mut join =
            StockLevelJoin::new(plan, warehouse_id, district_id, next_order_id, threshold)?;
        loop {
            let Some(page) = cursor
                .next_page(context, transaction, plan, &mut range_workspace)
                .await?
            else {
                break;
            };
            join.add_page(plan, &page)?;
        }
        let handles = join.stock_handles(plan)?;
        let mut read_workspace = PrimaryReadWorkspace::new(plan)?;
        let stock_rows =
            primary_batch_get(context, transaction, plan, &mut read_workspace, 1, &handles).await?;
        let result = join.finish(plan, &stock_rows)?;
        self.phase = Phase::Complete;
        Ok(result)
    }
}

fn row_value<'a>(
    row: &'a super::value::DecodedRow,
    dependency: &super::plan::BoundCatalogDependency,
    name: &'static str,
) -> Result<&'a Datum> {
    let column = dependency
        .columns
        .iter()
        .find(|column| column.name == name)
        .copied()
        .ok_or(Error::RuntimeInvariant)?;
    row.value(dependency, column)
}

fn parameter_int(parameters: &TypedParameters, index: usize) -> Result<i64> {
    match parameters.values().get(index).map(|value| value.datum()) {
        Some(Datum::Int(value)) if *value > 0 => Ok(*value),
        Some(_) => Err(invalid_parameter()),
        None => Err(Error::RuntimeInvariant),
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
    use std::{collections::BTreeMap, sync::Arc};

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
                ColumnDescriptor, ColumnTypeTag, encode_row_handle, encode_row_value,
            },
        },
    };

    const WAREHOUSE_ID: i64 = 1;
    const DISTRICT_ID: i64 = 2;
    const NEXT_ORDER_ID: i64 = 101;

    struct FakeTransaction {
        group: PinnedTableGroup,
        start_ts: TimeStamp,
        point_values: BTreeMap<Vec<u8>, Vec<u8>>,
        scan_values: BTreeMap<Vec<u8>, Vec<u8>>,
        get_calls: usize,
        scan_calls: usize,
        mutation_calls: usize,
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
                mutation_calls: 0,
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
            Box::pin(futures::future::ready(if self.mutation_calls == 0 {
                Ok(CommitEvidence::ReadOnly)
            } else {
                Err(Error::LocalTransactionInvariant)
            }))
        }

        fn rollback(self: Box<Self>) -> BoxFuture<'static, Result<()>> {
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
        dependency_index: usize,
        handle: &RowHandle,
        overrides: &[(&str, Datum)],
    ) -> (Key, Vec<u8>) {
        let dependency = &plan.dependencies()[dependency_index];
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
        fixture: &mut Fixture,
        plan: &LocalTpccPlan,
        dependency_index: usize,
        handle: &RowHandle,
        overrides: &[(&str, Datum)],
    ) {
        let (key, value) = encoded_row(plan, dependency_index, handle, overrides);
        assert!(
            fixture
                .transaction
                .point_values
                .insert(key.as_encoded().to_vec(), value)
                .is_none()
        );
    }

    fn seed_scan_row(
        fixture: &mut Fixture,
        plan: &LocalTpccPlan,
        handle: &RowHandle,
        overrides: &[(&str, Datum)],
    ) {
        let (key, value) = encoded_row(plan, 0, handle, overrides);
        assert!(
            fixture
                .transaction
                .scan_values
                .insert(key.to_raw().unwrap(), value)
                .is_none()
        );
    }

    fn seed_district(fixture: &mut Fixture, next_order_id: i64) {
        let district = plan(
            &fixture.catalog,
            TpccRunStatementId::StockLevelSelectDistrict,
        );
        seed_point_row(
            fixture,
            &district,
            0,
            &int_handle(&[WAREHOUSE_ID, DISTRICT_ID]).unwrap(),
            &[("d_next_o_id", Datum::Int(next_order_id))],
        );
    }

    fn seed_order_line(fixture: &mut Fixture, order_id: i64, line: i64, item_id: i64) {
        let stock_level = plan(
            &fixture.catalog,
            TpccRunStatementId::StockLevelCountLowStock,
        );
        seed_scan_row(
            fixture,
            &stock_level,
            &int_handle(&[WAREHOUSE_ID, DISTRICT_ID, order_id, line]).unwrap(),
            &[("ol_i_id", Datum::Int(item_id))],
        );
    }

    fn seed_stock(fixture: &mut Fixture, item_id: i64, quantity: i64) {
        let stock_level = plan(
            &fixture.catalog,
            TpccRunStatementId::StockLevelCountLowStock,
        );
        seed_point_row(
            fixture,
            &stock_level,
            1,
            &int_handle(&[WAREHOUSE_ID, item_id]).unwrap(),
            &[("s_quantity", Datum::Int(quantity))],
        );
    }

    fn select_district(fixture: &mut Fixture) -> Result<TypedQueryResult> {
        fixture.execute(
            TpccRunStatementId::StockLevelSelectDistrict,
            [ValueInner::Int(WAREHOUSE_ID), ValueInner::Int(DISTRICT_ID)],
        )
    }

    fn count_low_stock(
        fixture: &mut Fixture,
        upper_order_id: i64,
        repeated_upper_order_id: i64,
        threshold: i64,
    ) -> Result<TypedQueryResult> {
        fixture.execute(
            TpccRunStatementId::StockLevelCountLowStock,
            [
                ValueInner::Int(WAREHOUSE_ID),
                ValueInner::Int(DISTRICT_ID),
                ValueInner::Int(upper_order_id),
                ValueInner::Int(repeated_upper_order_id),
                ValueInner::Int(WAREHOUSE_ID),
                ValueInner::Int(threshold),
            ],
        )
    }

    #[test]
    fn duplicate_items_missing_stock_and_threshold_are_read_only() {
        let mut fixture = Fixture::new();
        seed_district(&mut fixture, NEXT_ORDER_ID);
        for (order_id, line, item_id) in [(81, 1, 3), (81, 2, 3), (100, 1, 7), (90, 1, 9)] {
            seed_order_line(&mut fixture, order_id, line, item_id);
        }
        seed_stock(&mut fixture, 3, 14);
        seed_stock(&mut fixture, 7, 15);

        assert_eq!(
            select_district(&mut fixture).unwrap().rows()[0].as_ref(),
            &[Datum::Int(NEXT_ORDER_ID)]
        );
        assert_eq!(
            count_low_stock(&mut fixture, NEXT_ORDER_ID, NEXT_ORDER_ID, 15)
                .unwrap()
                .rows()[0]
                .as_ref(),
            &[Datum::Int(1)]
        );
        assert_eq!(
            fixture.flow.validate_commit().unwrap(),
            CommitExpectation::ReadOnly
        );
        assert_eq!(fixture.transaction.get_calls, 4);
        assert_eq!(fixture.transaction.mutation_calls, 0);
    }

    #[test]
    fn empty_twenty_order_window_returns_zero_and_commits_read_only() {
        let mut fixture = Fixture::new();
        seed_district(&mut fixture, NEXT_ORDER_ID);

        select_district(&mut fixture).unwrap();
        assert_eq!(
            count_low_stock(&mut fixture, NEXT_ORDER_ID, NEXT_ORDER_ID, 20)
                .unwrap()
                .rows()[0]
                .as_ref(),
            &[Datum::Int(0)]
        );
        assert_eq!(
            fixture.flow.validate_commit().unwrap(),
            CommitExpectation::ReadOnly
        );
        assert_eq!(fixture.transaction.get_calls, 1);
        assert!(fixture.transaction.scan_calls > 0);
    }

    #[test]
    fn maximum_three_hundred_order_lines_count_exact_threshold_matches() {
        let mut fixture = Fixture::new();
        seed_district(&mut fixture, NEXT_ORDER_ID);
        let mut item_id = 1;
        for order_id in 81..NEXT_ORDER_ID {
            for line in 1..=15 {
                seed_order_line(&mut fixture, order_id, line, item_id);
                seed_stock(&mut fixture, item_id, if item_id % 2 == 0 { 9 } else { 10 });
                item_id += 1;
            }
        }

        select_district(&mut fixture).unwrap();
        assert_eq!(
            count_low_stock(&mut fixture, NEXT_ORDER_ID, NEXT_ORDER_ID, 10)
                .unwrap()
                .rows()[0]
                .as_ref(),
            &[Datum::Int(150)]
        );
        assert_eq!(
            fixture.flow.validate_commit().unwrap(),
            CommitExpectation::ReadOnly
        );
        assert_eq!(fixture.transaction.get_calls, 301);
    }

    #[test]
    fn repeated_upper_order_id_must_match_district_result_before_scan() {
        let mut fixture = Fixture::new();
        seed_district(&mut fixture, NEXT_ORDER_ID);
        select_district(&mut fixture).unwrap();

        let error =
            count_low_stock(&mut fixture, NEXT_ORDER_ID, NEXT_ORDER_ID - 1, 15).unwrap_err();
        assert_eq!(error.class(), ErrorClass::InvalidParameter);
        assert_eq!(fixture.transaction.scan_calls, 0);
        fixture.flow.validate_commit().unwrap_err();
    }

    #[test]
    fn missing_district_and_snapshot_drift_cannot_commit() {
        let mut missing = Fixture::new();
        assert!(select_district(&mut missing).unwrap().rows().is_empty());
        missing.flow.validate_commit().unwrap_err();

        let mut drift = Fixture::new();
        seed_district(&mut drift, NEXT_ORDER_ID);
        select_district(&mut drift).unwrap();
        drift.transaction.start_ts = TimeStamp::new(101);
        let error = count_low_stock(&mut drift, NEXT_ORDER_ID, NEXT_ORDER_ID, 15).unwrap_err();
        assert_eq!(error.class(), ErrorClass::LocalTransaction);
        assert_eq!(drift.transaction.scan_calls, 0);
        drift.flow.validate_commit().unwrap_err();
    }
}
