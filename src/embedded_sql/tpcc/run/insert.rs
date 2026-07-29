// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Complete TPCC run row/index Inserts with pessimistic not-exists locks.

// The statement coordinator consumes this operator in later U7 steps.
#![allow(dead_code)]

use std::{
    convert::TryFrom,
    mem::{size_of, size_of_val},
};

use txn_types::Key;

use super::{
    inventory::{LockPolicy, MutationPolicy, TpccRunStatementId},
    plan::{BoundCatalogDependency, BoundPrimaryHandle, LocalTpccPlan},
    transaction::TpccTransactionContext,
    update::{CurrentValueWorkspace, InsertBatchUsage},
    value::{TypedParameters, TypedQueryResult},
};
use crate::{
    embedded_sql::{
        error::{Error, Result},
        tpcc::insert::{HistoryHandleInput, InsertHandles, InsertPlan, ProjectedMutationBudget},
        types::{ErrorClass, RowErrorKind},
    },
    storage::{
        local_txn::{PessimisticLockIntent, PessimisticLockRequest},
        table_group_codec::{Datum, RowHandle},
    },
};

const TPCC_LOCK_TTL_MILLIS: u64 = 3_000;
const TPCC_LOCK_WAIT_TIMEOUT_MILLIS: u64 = 3_000;

/// Builds, locks, and retains every row/index Insert for one frozen TPCC
/// statement. Any error poisons the transaction workspace until rollback.
pub(crate) async fn execute_insert(
    context: &mut TpccTransactionContext,
    transaction: &mut dyn crate::embedded_sql::executor::ExecutionTransaction,
    plan: &LocalTpccPlan,
    workspace: &mut CurrentValueWorkspace,
    parameters: &TypedParameters,
    dependency_index: usize,
) -> Result<TypedQueryResult> {
    let result = execute_insert_inner(
        context,
        transaction,
        plan,
        workspace,
        parameters,
        dependency_index,
    )
    .await;
    workspace.finish(result)
}

async fn execute_insert_inner(
    context: &mut TpccTransactionContext,
    transaction: &mut dyn crate::embedded_sql::executor::ExecutionTransaction,
    plan: &LocalTpccPlan,
    workspace: &mut CurrentValueWorkspace,
    parameters: &TypedParameters,
    dependency_index: usize,
) -> Result<TypedQueryResult> {
    validate_parameters(plan, parameters)?;
    let (maximum_rows, maximum_secondary_indexes) = validate_insert_plan(plan)?;
    let dependency = plan
        .dependencies()
        .get(dependency_index)
        .filter(|_| dependency_index == 0)
        .ok_or(Error::RuntimeInvariant)?;
    context.validate_plan(transaction, plan)?;
    let start_ts = transaction.start_ts();
    let for_update_ts = workspace.validate(transaction, plan)?;

    let rows = complete_rows(plan, parameters)?;
    let row_workspace_bytes = retained_row_bytes(&rows)?;
    let handles = bound_handles(dependency, &rows)?;
    let table = plan
        .catalog()
        .table_by_id(dependency.table_id)
        .ok_or(Error::RuntimeInvariant)?;
    let insert_plan = InsertPlan::from_bound_rows(plan.catalog(), table, rows, handles)?;
    let budget = insert_plan.budget();
    let affected_rows = insert_plan.affected_rows();
    let materialized = insert_plan.materialize(plan.catalog(), transaction.group(), start_ts)?;
    let mutations = materialized.into_mutations().collect::<Vec<_>>();
    drop(insert_plan);

    validate_materialized_insert(
        plan,
        maximum_rows,
        maximum_secondary_indexes,
        affected_rows,
        budget,
        &mutations,
    )?;
    let request_bytes = budget
        .row_key_bytes
        .checked_add(budget.secondary_index_key_bytes)
        .ok_or_else(resource_limit)?;
    let mutation_container_bytes = usize_to_u64(
        mutations
            .len()
            .checked_mul(size_of::<(Key, Vec<u8>)>())
            .and_then(|bytes| bytes.checked_add(size_of::<Vec<(Key, Vec<u8>)>>()))
            .ok_or_else(resource_limit)?,
    )?;
    let statement_bytes = row_workspace_bytes
        .checked_mul(2)
        .and_then(|bytes| bytes.checked_add(budget.mutation_bytes))
        .and_then(|bytes| bytes.checked_add(mutation_container_bytes))
        .ok_or_else(resource_limit)?;

    let primary_key = workspace
        .fixed_primary_key()
        .cloned()
        .unwrap_or_else(|| mutations[0].0.clone());
    workspace.validate_insert_batch(
        &primary_key,
        InsertBatchUsage {
            lock_key_count: mutations.len(),
            request_bytes,
            mutation_count: mutations.len(),
            mutation_bytes: budget.mutation_bytes,
            statement_bytes,
            maximum_statement_bytes: plan.bounds().maximum_workspace_bytes,
        },
    )?;

    let intents = mutations
        .iter()
        .map(|(key, _)| PessimisticLockIntent::new(key.clone(), true, false))
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|_| Error::RuntimeInvariant)?;
    let request = PessimisticLockRequest::with_intents(
        intents,
        primary_key.clone(),
        for_update_ts,
        TPCC_LOCK_TTL_MILLIS,
        Some(TPCC_LOCK_WAIT_TIMEOUT_MILLIS),
    )
    .map_err(|_| Error::RuntimeInvariant)?;
    let lock_result = transaction.acquire_pessimistic_locks(request).await?;
    if lock_result.len() != mutations.len()
        || lock_result.retained_value_bytes() != 0
        || lock_result.values().iter().any(Option::is_some)
    {
        return Err(Error::LocalTransactionInvariant);
    }
    workspace.advance_for_update_ts(transaction, lock_result.for_update_ts())?;
    workspace.record_insert_locks(mutations.len(), request_bytes)?;
    workspace.install_primary_key(primary_key)?;

    for (key, value) in mutations {
        let mutation_bytes = usize_to_u64(key.len())?
            .checked_add(usize_to_u64(value.len())?)
            .ok_or_else(resource_limit)?;
        transaction.insert(key, value)?;
        workspace.record_insert_mutation(mutation_bytes)?;
    }

    TypedQueryResult::affected(
        plan,
        u64::try_from(affected_rows).map_err(|_| Error::RuntimeInvariant)?,
    )
}

fn validate_parameters(plan: &LocalTpccPlan, parameters: &TypedParameters) -> Result<()> {
    if parameters.layout() != plan.parameters()
        || parameters.values().len() != plan.bounds().parameter_count
        || parameters.retained_bytes() > plan.bounds().maximum_parameter_bytes
    {
        return Err(invalid_value());
    }
    Ok(())
}

fn validate_insert_plan(plan: &LocalTpccPlan) -> Result<(usize, usize)> {
    if !matches!(plan.lock(), LockPolicy::AcquireNotExists { .. }) {
        return Err(Error::RuntimeInvariant);
    }
    let MutationPolicy::Insert {
        maximum_rows,
        maximum_secondary_indexes,
    } = plan.mutation()
    else {
        return Err(Error::RuntimeInvariant);
    };
    if !matches!(
        plan.id(),
        TpccRunStatementId::NewOrderInsertOrder
            | TpccRunStatementId::NewOrderInsertNewOrder
            | TpccRunStatementId::NewOrderInsertOrderLines(_)
            | TpccRunStatementId::PaymentInsertHistory
    ) {
        return Err(Error::RuntimeInvariant);
    }
    Ok((
        usize::from(maximum_rows),
        usize::from(maximum_secondary_indexes),
    ))
}

fn complete_rows(plan: &LocalTpccPlan, parameters: &TypedParameters) -> Result<Vec<Vec<Datum>>> {
    let parameter = |index: usize| {
        parameters
            .values()
            .get(index)
            .map(|parameter| parameter.datum().clone())
            .ok_or(Error::RuntimeInvariant)
    };
    match plan.id() {
        TpccRunStatementId::NewOrderInsertOrder => Ok(vec![vec![
            parameter(0)?,
            parameter(1)?,
            parameter(2)?,
            parameter(3)?,
            parameter(4)?,
            Datum::Null,
            parameter(5)?,
            parameter(6)?,
        ]]),
        TpccRunStatementId::NewOrderInsertNewOrder => {
            Ok(vec![vec![parameter(0)?, parameter(1)?, parameter(2)?]])
        }
        TpccRunStatementId::NewOrderInsertOrderLines(count) => {
            let row_count = usize::from(count.get());
            let values = parameters.values();
            if values.len() != row_count.checked_mul(9).ok_or(Error::RuntimeInvariant)? {
                return Err(Error::RuntimeInvariant);
            }
            values
                .chunks_exact(9)
                .map(|chunk| {
                    Ok(vec![
                        chunk[0].datum().clone(),
                        chunk[1].datum().clone(),
                        chunk[2].datum().clone(),
                        chunk[3].datum().clone(),
                        chunk[4].datum().clone(),
                        chunk[5].datum().clone(),
                        Datum::Null,
                        chunk[6].datum().clone(),
                        chunk[7].datum().clone(),
                        chunk[8].datum().clone(),
                    ])
                })
                .collect()
        }
        TpccRunStatementId::PaymentInsertHistory => Ok(vec![vec![
            parameter(2)?,
            parameter(0)?,
            parameter(1)?,
            parameter(3)?,
            parameter(4)?,
            parameter(5)?,
            parameter(6)?,
            parameter(7)?,
        ]]),
        _ => Err(Error::RuntimeInvariant),
    }
}

fn bound_handles(
    dependency: &BoundCatalogDependency,
    rows: &[Vec<Datum>],
) -> Result<InsertHandles> {
    match &dependency.primary_handle {
        BoundPrimaryHandle::Clustered { column_ids } => rows
            .iter()
            .map(|row| {
                let values = column_ids
                    .iter()
                    .map(|column_id| row_value(dependency, row, *column_id).cloned())
                    .collect::<Result<Vec<_>>>()?;
                RowHandle::clustered(values).map_err(|_| Error::RuntimeInvariant)
            })
            .collect::<Result<Vec<_>>>()
            .map(InsertHandles::Clustered),
        BoundPrimaryHandle::HiddenHistory {
            warehouse_column_id,
            district_column_id,
        } => rows
            .iter()
            .enumerate()
            .map(|(row_ordinal, row)| {
                Ok(HistoryHandleInput {
                    warehouse_id: positive_int(row_value(dependency, row, *warehouse_column_id)?)?,
                    district_id: positive_int(row_value(dependency, row, *district_column_id)?)?,
                    row_ordinal: u16::try_from(row_ordinal).map_err(|_| resource_limit())?,
                })
            })
            .collect::<Result<Vec<_>>>()
            .map(InsertHandles::HiddenHistory),
    }
}

fn row_value<'a>(
    dependency: &BoundCatalogDependency,
    row: &'a [Datum],
    column_id: u64,
) -> Result<&'a Datum> {
    if row.len() != dependency.row_columns.len() {
        return Err(Error::RuntimeInvariant);
    }
    dependency
        .row_columns
        .iter()
        .position(|column| column.column_id() == column_id)
        .and_then(|index| row.get(index))
        .ok_or(Error::RuntimeInvariant)
}

fn positive_int(value: &Datum) -> Result<i64> {
    match value {
        Datum::Int(value) if *value > 0 => Ok(*value),
        _ => Err(invalid_value()),
    }
}

fn validate_materialized_insert(
    plan: &LocalTpccPlan,
    maximum_rows: usize,
    maximum_secondary_indexes: usize,
    affected_rows: usize,
    budget: ProjectedMutationBudget,
    mutations: &[(Key, Vec<u8>)],
) -> Result<()> {
    let secondary_index_key_count = maximum_rows
        .checked_mul(maximum_secondary_indexes)
        .ok_or_else(resource_limit)?;
    let mutation_count = maximum_rows
        .checked_add(secondary_index_key_count)
        .ok_or_else(resource_limit)?;
    let actual_mutation_bytes = mutations.iter().try_fold(0_u64, |bytes, (key, value)| {
        bytes
            .checked_add(usize_to_u64(key.len())?)
            .and_then(|bytes| bytes.checked_add(usize_to_u64(value.len()).ok()?))
            .ok_or_else(resource_limit)
    })?;
    if affected_rows != maximum_rows
        || budget.row_key_count != maximum_rows
        || budget.secondary_index_key_count != secondary_index_key_count
        || budget.mutation_count != mutation_count
        || budget.mutation_bytes != actual_mutation_bytes
        || mutations.len() != mutation_count
        || mutation_count != usize::from(plan.lock().maximum_keys())
        || mutation_count != usize::from(plan.bounds().maximum_mutations)
    {
        return Err(Error::RuntimeInvariant);
    }
    Ok(())
}

fn retained_row_bytes(rows: &[Vec<Datum>]) -> Result<u64> {
    let mut bytes = usize_to_u64(size_of_val(rows))?
        .checked_add(usize_to_u64(size_of::<Vec<Vec<Datum>>>())?)
        .ok_or_else(resource_limit)?;
    for row in rows {
        bytes = bytes
            .checked_add(usize_to_u64(
                row.capacity()
                    .checked_mul(size_of::<Datum>())
                    .ok_or_else(resource_limit)?,
            )?)
            .ok_or_else(resource_limit)?;
        for value in row {
            if let Datum::Bytes(value) = value {
                bytes = bytes
                    .checked_add(usize_to_u64(value.capacity())?)
                    .ok_or_else(resource_limit)?;
            }
        }
    }
    Ok(bytes)
}

fn usize_to_u64(value: usize) -> Result<u64> {
    u64::try_from(value).map_err(|_| resource_limit())
}

fn invalid_value() -> Error {
    Error::Row {
        kind: RowErrorKind::InvalidValue,
    }
}

fn resource_limit() -> Error {
    Error::InvalidInput {
        class: ErrorClass::ResourceLimit,
    }
}

fn duplicate() -> Error {
    Error::Row {
        kind: RowErrorKind::Duplicate,
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{BTreeMap, BTreeSet},
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };

    use futures::{executor::block_on, future::BoxFuture};
    use opensrv_mysql::ValueInner;
    use txn_types::{KvPair, TimeStamp};

    use super::*;
    use crate::{
        embedded_sql::{
            catalog::snapshot::CatalogSnapshot,
            executor::{CommitEvidence, ExecutionTransaction},
            tpcc::{
                run::{inventory::NewOrderLineCount, value::DecodedRow},
                schema::TPCC_TABLES,
            },
        },
        storage::{
            local_txn::{
                PessimisticLockBatchResult, PinnedTableGroup, PostApplyPinStatus, ScanRequest,
            },
            table_group_codec::KeyFamily,
        },
    };

    #[derive(Debug)]
    struct LockTrace {
        keys: Vec<Vec<u8>>,
        primary: Vec<u8>,
        request: String,
    }

    struct FakeTransaction {
        group: PinnedTableGroup,
        start_ts: TimeStamp,
        lock_traces: Vec<LockTrace>,
        locked_keys: BTreeSet<Vec<u8>>,
        inserts: BTreeMap<Vec<u8>, Vec<u8>>,
        lock_attempts: usize,
        insert_attempts: usize,
        fail_lock_on: Option<usize>,
        fail_insert_on: Option<usize>,
        rollbacks: Arc<AtomicUsize>,
    }

    impl FakeTransaction {
        fn new(catalog: &CatalogSnapshot) -> Self {
            Self {
                group: PinnedTableGroup::for_test(1, 1, catalog.versions().metadata, 1),
                start_ts: TimeStamp::new(100),
                lock_traces: Vec::new(),
                locked_keys: BTreeSet::new(),
                inserts: BTreeMap::new(),
                lock_attempts: 0,
                insert_attempts: 0,
                fail_lock_on: None,
                fail_insert_on: None,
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

        fn get(&mut self, _key: Key) -> BoxFuture<'_, Result<Option<Vec<u8>>>> {
            Box::pin(futures::future::ready(Err(Error::RuntimeInvariant)))
        }

        fn scan(&mut self, _request: ScanRequest) -> BoxFuture<'_, Result<Vec<KvPair>>> {
            Box::pin(futures::future::ready(Err(Error::RuntimeInvariant)))
        }

        fn acquire_pessimistic_locks(
            &mut self,
            request: PessimisticLockRequest,
        ) -> BoxFuture<'_, Result<PessimisticLockBatchResult>> {
            self.lock_attempts += 1;
            if self.fail_lock_on == Some(self.lock_attempts) {
                return Box::pin(futures::future::ready(Err(duplicate())));
            }
            let keys = request.encoded_keys_for_test();
            let primary = request.primary_key_for_test().as_encoded().to_vec();
            let request_debug = format!("{request:?}");
            let result = PessimisticLockBatchResult::for_test(
                &request,
                vec![None; keys.len()],
                super::super::inventory::MAX_TPCC_RUN_WORKSPACE_BYTES,
            )
            .map_err(|_| Error::RuntimeInvariant);
            self.locked_keys.extend(keys.iter().cloned());
            self.lock_traces.push(LockTrace {
                keys,
                primary,
                request: request_debug,
            });
            Box::pin(futures::future::ready(result))
        }

        fn put(&mut self, _key: Key, _value: Vec<u8>) -> Result<()> {
            Err(Error::RuntimeInvariant)
        }

        fn insert(&mut self, key: Key, value: Vec<u8>) -> Result<()> {
            self.insert_attempts += 1;
            if self.fail_insert_on == Some(self.insert_attempts) {
                return Err(Error::RuntimeInvariant);
            }
            self.inserts.insert(key.as_encoded().to_vec(), value);
            Ok(())
        }

        fn delete(&mut self, _key: Key) -> Result<()> {
            Err(Error::RuntimeInvariant)
        }

        fn commit(self: Box<Self>) -> BoxFuture<'static, Result<CommitEvidence>> {
            Box::pin(futures::future::ready(
                if self.locked_keys == self.inserts.keys().cloned().collect() {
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

    fn catalog() -> Arc<CatalogSnapshot> {
        CatalogSnapshot::for_test_with_sequential_table_versions(
            &TPCC_TABLES.iter().collect::<Vec<_>>(),
        )
    }

    fn plan(catalog: &Arc<CatalogSnapshot>, id: TpccRunStatementId) -> LocalTpccPlan {
        LocalTpccPlan::compile(id, Arc::clone(catalog)).unwrap()
    }

    fn parameters(
        plan: &LocalTpccPlan,
        values: impl IntoIterator<Item = ValueInner<'static>>,
    ) -> TypedParameters {
        TypedParameters::own(plan.parameters(), values, 1024 * 1024).unwrap()
    }

    fn execute(
        context: &mut TpccTransactionContext,
        transaction: &mut FakeTransaction,
        plan: &LocalTpccPlan,
        workspace: &mut CurrentValueWorkspace,
        parameters: &TypedParameters,
    ) -> Result<TypedQueryResult> {
        block_on(execute_insert(
            context,
            transaction,
            plan,
            workspace,
            parameters,
            0,
        ))
    }

    fn order_parameters() -> Vec<ValueInner<'static>> {
        vec![
            ValueInner::Int(11),
            ValueInner::Int(2),
            ValueInner::Int(3),
            ValueInner::Int(4),
            ValueInner::Bytes(b"2026-07-27 12:34:56"),
            ValueInner::Int(5),
            ValueInner::Int(1),
        ]
    }

    fn new_order_parameters() -> Vec<ValueInner<'static>> {
        vec![ValueInner::Int(11), ValueInner::Int(2), ValueInner::Int(3)]
    }

    fn order_line_parameters(count: u8, duplicate_handles: bool) -> Vec<ValueInner<'static>> {
        let mut values = Vec::with_capacity(usize::from(count) * 9);
        for ordinal in 1..=count {
            values.extend([
                ValueInner::Int(11),
                ValueInner::Int(2),
                ValueInner::Int(3),
                ValueInner::Int(if duplicate_handles {
                    1
                } else {
                    i64::from(ordinal)
                }),
                ValueInner::Int(i64::from(ordinal)),
                ValueInner::Int(3),
                ValueInner::Int(5),
                ValueInner::Bytes(b"1.00"),
                ValueInner::Bytes(b"123456789012345678901234"),
            ]);
        }
        values
    }

    fn history_parameters() -> Vec<ValueInner<'static>> {
        vec![
            ValueInner::Int(2),
            ValueInner::Int(3),
            ValueInner::Int(4),
            ValueInner::Int(5),
            ValueInner::Int(6),
            ValueInner::Bytes(b"2026-07-27 12:34:56"),
            ValueInner::Bytes(b"10.00"),
            ValueInner::Bytes(b"payment-history"),
        ]
    }

    fn decoded_rows(transaction: &FakeTransaction, plan: &LocalTpccPlan) -> Vec<DecodedRow> {
        let dependency = &plan.dependencies()[0];
        let codec = plan.catalog().codec().unwrap();
        transaction
            .inserts
            .iter()
            .filter_map(|(encoded_key, value)| {
                let key = Key::from_encoded(encoded_key.clone());
                let owner = codec.decode_owner(&key).unwrap();
                matches!(
                    owner.kind(),
                    crate::storage::table_group_codec::KeyOwnerKind::Row {
                        table_id,
                        ..
                    } if *table_id == dependency.table_id
                )
                .then(|| {
                    DecodedRow::decode(dependency, owner.kind().encoded_payload().unwrap(), value)
                        .unwrap()
                })
            })
            .collect()
    }

    fn owner_counts(transaction: &FakeTransaction, plan: &LocalTpccPlan) -> (usize, usize) {
        let codec = plan.catalog().codec().unwrap();
        transaction
            .inserts
            .keys()
            .fold((0, 0), |(rows, indexes), encoded_key| {
                let key = Key::from_encoded(encoded_key.clone());
                match codec.decode_owner(&key).unwrap().family() {
                    KeyFamily::Row => (rows + 1, indexes),
                    KeyFamily::SecondaryIndex => (rows, indexes + 1),
                    _ => (rows, indexes),
                }
            })
    }

    #[test]
    fn orders_and_new_order_insert_complete_sets_with_one_fixed_primary() {
        let catalog = catalog();
        let order = plan(&catalog, TpccRunStatementId::NewOrderInsertOrder);
        let new_order = plan(&catalog, TpccRunStatementId::NewOrderInsertNewOrder);
        let order_parameters = parameters(&order, order_parameters());
        let new_order_parameters = parameters(&new_order, new_order_parameters());
        let mut transaction = FakeTransaction::new(&catalog);
        let mut context = TpccTransactionContext::default();
        let mut workspace = CurrentValueWorkspace::default();

        assert_eq!(
            execute(
                &mut context,
                &mut transaction,
                &order,
                &mut workspace,
                &order_parameters,
            )
            .unwrap()
            .affected_rows(),
            1
        );
        let order_rows = decoded_rows(&transaction, &order);
        assert_eq!(order_rows.len(), 1);
        assert_eq!(order_rows[0].values()[5], Datum::Null);
        assert_eq!(owner_counts(&transaction, &order), (1, 1));

        assert_eq!(
            execute(
                &mut context,
                &mut transaction,
                &new_order,
                &mut workspace,
                &new_order_parameters,
            )
            .unwrap()
            .affected_rows(),
            1
        );
        assert_eq!(transaction.lock_traces.len(), 2);
        assert_eq!(
            transaction.lock_traces[0].primary,
            transaction.lock_traces[1].primary
        );
        assert_eq!(
            transaction.lock_traces[0].primary,
            transaction.lock_traces[0].keys[0]
        );
        assert!(transaction.lock_traces[0].keys.is_sorted());
        assert!(transaction.lock_traces[1].keys.is_sorted());
        assert!(
            transaction.lock_traces[0]
                .request
                .contains("should_not_exist: 2")
        );
        assert!(
            transaction.lock_traces[1]
                .request
                .contains("should_not_exist: 1")
        );
        assert_eq!(workspace.usage().unique_lock_key_count(), 3);
        assert_eq!(workspace.usage().mutation_count(), 3);
        block_on(Box::new(transaction).commit()).unwrap();
    }

    #[test]
    fn maximum_order_line_insert_owns_135_parameters_and_null_defaults() {
        let catalog = catalog();
        let plan = plan(
            &catalog,
            TpccRunStatementId::NewOrderInsertOrderLines(NewOrderLineCount::MAX),
        );
        let parameters = parameters(&plan, order_line_parameters(15, false));
        assert_eq!(parameters.values().len(), 135);
        let mut transaction = FakeTransaction::new(&catalog);
        let mut context = TpccTransactionContext::default();
        let mut workspace = CurrentValueWorkspace::default();

        assert_eq!(
            execute(
                &mut context,
                &mut transaction,
                &plan,
                &mut workspace,
                &parameters,
            )
            .unwrap()
            .affected_rows(),
            15
        );
        assert_eq!(transaction.lock_traces[0].keys.len(), 15);
        assert_eq!(transaction.inserts.len(), 15);
        assert_eq!(owner_counts(&transaction, &plan), (15, 0));
        assert!(
            decoded_rows(&transaction, &plan)
                .iter()
                .all(|row| row.values()[6] == Datum::Null)
        );
        assert_eq!(workspace.usage().unique_lock_key_count(), 15);
        assert_eq!(workspace.usage().mutation_count(), 15);
        assert!(workspace.usage().workspace_peak_bytes() <= 4 * 1024 * 1024);
        block_on(Box::new(transaction).commit()).unwrap();
    }

    #[test]
    fn history_insert_uses_start_ts_hidden_handle_and_both_indexes() {
        let catalog = catalog();
        let plan = plan(&catalog, TpccRunStatementId::PaymentInsertHistory);
        let parameters = parameters(&plan, history_parameters());
        let mut transaction = FakeTransaction::new(&catalog);
        let mut context = TpccTransactionContext::default();
        let mut workspace = CurrentValueWorkspace::default();

        assert_eq!(
            execute(
                &mut context,
                &mut transaction,
                &plan,
                &mut workspace,
                &parameters,
            )
            .unwrap()
            .affected_rows(),
            1
        );
        assert_eq!(owner_counts(&transaction, &plan), (1, 2));
        let rows = decoded_rows(&transaction, &plan);
        assert_eq!(rows.len(), 1);
        assert!(matches!(
            rows[0].handle(),
            RowHandle::HiddenHistory {
                warehouse_id: 6,
                district_id: 5,
                start_ts,
                row_ordinal: 0,
            } if *start_ts == TimeStamp::new(100)
        ));
        assert_eq!(rows[0].values()[0], Datum::Int(4));
        assert_eq!(rows[0].values()[1], Datum::Int(2));
        assert_eq!(rows[0].values()[2], Datum::Int(3));
        assert_eq!(rows[0].values()[3], Datum::Int(5));
        assert_eq!(rows[0].values()[4], Datum::Int(6));
        assert_eq!(transaction.lock_traces[0].keys.len(), 3);
        block_on(Box::new(transaction).commit()).unwrap();
    }

    #[test]
    fn duplicate_internal_key_fails_before_lock_and_replay_is_rejected() {
        let catalog = catalog();
        let plan = plan(
            &catalog,
            TpccRunStatementId::NewOrderInsertOrderLines(NewOrderLineCount::MIN),
        );
        let parameters = parameters(&plan, order_line_parameters(5, true));
        let mut transaction = FakeTransaction::new(&catalog);
        let mut context = TpccTransactionContext::default();
        let mut workspace = CurrentValueWorkspace::default();

        assert!(matches!(
            execute(
                &mut context,
                &mut transaction,
                &plan,
                &mut workspace,
                &parameters,
            )
            .unwrap_err(),
            Error::Row {
                kind: RowErrorKind::Duplicate
            }
        ));
        assert_eq!(transaction.lock_attempts, 0);
        assert_eq!(transaction.insert_attempts, 0);
        execute(
            &mut context,
            &mut transaction,
            &plan,
            &mut workspace,
            &parameters,
        )
        .unwrap_err();
        assert_eq!(transaction.lock_attempts, 0);
    }

    #[test]
    fn not_exists_race_poisoning_requires_rollback_without_insert() {
        let catalog = catalog();
        let plan = plan(&catalog, TpccRunStatementId::NewOrderInsertOrder);
        let parameters = parameters(&plan, order_parameters());
        let mut transaction = FakeTransaction::new(&catalog);
        transaction.fail_lock_on = Some(1);
        let rollbacks = Arc::clone(&transaction.rollbacks);
        let mut context = TpccTransactionContext::default();
        let mut workspace = CurrentValueWorkspace::default();

        assert!(matches!(
            execute(
                &mut context,
                &mut transaction,
                &plan,
                &mut workspace,
                &parameters,
            )
            .unwrap_err(),
            Error::Row {
                kind: RowErrorKind::Duplicate
            }
        ));
        assert_eq!(transaction.lock_attempts, 1);
        assert_eq!(transaction.insert_attempts, 0);
        execute(
            &mut context,
            &mut transaction,
            &plan,
            &mut workspace,
            &parameters,
        )
        .unwrap_err();
        assert_eq!(transaction.lock_attempts, 1);
        block_on(Box::new(transaction).rollback()).unwrap();
        assert_eq!(rollbacks.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn partial_insert_usage_is_exact_and_workspace_is_rollback_only() {
        let catalog = catalog();
        let plan = plan(&catalog, TpccRunStatementId::PaymentInsertHistory);
        let parameters = parameters(&plan, history_parameters());
        let mut transaction = FakeTransaction::new(&catalog);
        transaction.fail_insert_on = Some(2);
        let rollbacks = Arc::clone(&transaction.rollbacks);
        let mut context = TpccTransactionContext::default();
        let mut workspace = CurrentValueWorkspace::default();

        execute(
            &mut context,
            &mut transaction,
            &plan,
            &mut workspace,
            &parameters,
        )
        .unwrap_err();
        assert_eq!(transaction.lock_attempts, 1);
        assert_eq!(transaction.insert_attempts, 2);
        assert_eq!(transaction.inserts.len(), 1);
        assert_eq!(workspace.usage().unique_lock_key_count(), 3);
        assert_eq!(workspace.usage().mutation_count(), 1);
        assert!(workspace.usage().mutation_bytes() > 0);
        execute(
            &mut context,
            &mut transaction,
            &plan,
            &mut workspace,
            &parameters,
        )
        .unwrap_err();
        assert_eq!(transaction.lock_attempts, 1);
        assert_eq!(transaction.insert_attempts, 2);
        block_on(Box::new(transaction).rollback()).unwrap();
        assert_eq!(rollbacks.load(Ordering::SeqCst), 1);
    }
}
