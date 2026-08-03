// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Bounded local execution for the fixed Sysbench statement inventory.

use std::{
    collections::{BTreeMap, BTreeSet},
    convert::TryFrom,
};

use txn_types::{Key, TimeStamp};

use crate::{
    embedded_sql::{
        config::MAX_CATALOG_SCAN_PAGE_KEYS,
        error::{Error, Result},
        executor::{
            ExecutionTransaction, OutputValue, ParameterValue, QueryResult, QueryResultColumns,
        },
        plan::ResultMetadata,
        sysbench::{inventory::SysbenchStatementKind, plan::LocalSysbenchPlan},
        tpcc::insert::{InsertHandles, InsertPlan},
        types::{ErrorClass, RowErrorKind},
    },
    storage::{
        local_txn::{PessimisticLockIntent, PessimisticLockRequest, ScanRequest},
        table_group_codec::{
            self, Datum, KeyOwnerKind, RowHandle, decode_index_value, decode_row_handle,
            decode_row_value, decode_secondary_index_suffix, encode_index_value, encode_row_handle,
            encode_row_value, encode_secondary_index_suffix,
        },
    },
};

const MAX_SCAN_ROWS: usize = MAX_CATALOG_SCAN_PAGE_KEYS - 1;
const LOCK_TTL_MILLIS: u64 = 3_000;
const LOCK_WAIT_TIMEOUT_MILLIS: u64 = 3_000;
const MAX_DELETED_ROWS: usize = 64;
const MAX_EXISTING_INDEXES: usize = 64;

pub(crate) struct SysbenchTransaction {
    start_ts: TimeStamp,
    for_update_ts: TimeStamp,
    table_id: Option<u64>,
    primary_key: Option<Key>,
    deleted_indexes: BTreeMap<i64, Key>,
    existing_indexes: BTreeSet<Key>,
}

impl SysbenchTransaction {
    pub(crate) fn new(start_ts: TimeStamp) -> Result<Self> {
        if start_ts.is_zero() {
            return Err(Error::LocalTransactionInvariant);
        }
        Ok(Self {
            start_ts,
            for_update_ts: start_ts,
            table_id: None,
            primary_key: None,
            deleted_indexes: BTreeMap::new(),
            existing_indexes: BTreeSet::new(),
        })
    }

    fn validate(
        &mut self,
        transaction: &dyn ExecutionTransaction,
        plan: &LocalSysbenchPlan,
    ) -> Result<()> {
        if transaction.start_ts() != self.start_ts
            || self
                .table_id
                .is_some_and(|table_id| table_id != plan.table().table_id())
        {
            return Err(Error::LocalTransactionInvariant);
        }
        plan.validate_fragment(transaction.group())?;
        self.table_id = Some(plan.table().table_id());
        Ok(())
    }

    fn primary_key(&mut self, fallback: &Key) -> Key {
        self.primary_key
            .get_or_insert_with(|| fallback.clone())
            .clone()
    }

    fn advance_for_update_ts(&mut self, next: TimeStamp) -> Result<()> {
        if next.is_zero() || next < self.for_update_ts {
            return Err(Error::LocalTransactionInvariant);
        }
        self.for_update_ts = next;
        Ok(())
    }

    fn record_delete(&mut self, id: i64, index: Key) -> Result<()> {
        if self.deleted_indexes.len() >= MAX_DELETED_ROWS && !self.deleted_indexes.contains_key(&id)
        {
            return Err(resource_limit());
        }
        self.deleted_indexes.insert(id, index);
        Ok(())
    }

    fn consume_delete(&mut self, id: i64) -> Option<Key> {
        self.deleted_indexes.remove(&id)
    }

    fn record_existing_index(&mut self, index: Key) -> Result<()> {
        if self.existing_indexes.len() >= MAX_EXISTING_INDEXES
            && !self.existing_indexes.contains(&index)
        {
            return Err(resource_limit());
        }
        self.existing_indexes.insert(index);
        Ok(())
    }

    fn index_existed(&self, index: &Key) -> bool {
        self.existing_indexes.contains(index)
    }
}

pub(crate) async fn execute(
    transaction: &mut dyn ExecutionTransaction,
    state: &mut SysbenchTransaction,
    plan: &LocalSysbenchPlan,
    result: ResultMetadata,
    parameters: &[ParameterValue],
) -> Result<QueryResult> {
    state.validate(transaction, plan)?;
    match plan.id().kind() {
        SysbenchStatementKind::PointSelect => {
            point_select(transaction, plan, result, parameters).await
        }
        SysbenchStatementKind::SimpleRange
        | SysbenchStatementKind::SumRange
        | SysbenchStatementKind::OrderRange
        | SysbenchStatementKind::DistinctRange => {
            primary_range(transaction, plan, result, parameters).await
        }
        SysbenchStatementKind::RandomPoints => {
            random_points(transaction, plan, result, parameters).await
        }
        SysbenchStatementKind::RandomRanges => {
            random_ranges(transaction, plan, result, parameters).await
        }
        SysbenchStatementKind::IndexUpdate => {
            update_index(transaction, state, plan, parameters).await
        }
        SysbenchStatementKind::NonIndexUpdate => {
            update_non_index(transaction, state, plan, parameters).await
        }
        SysbenchStatementKind::Delete => delete(transaction, state, plan, parameters).await,
        SysbenchStatementKind::Insert => insert(transaction, state, plan, parameters).await,
    }
}

async fn point_select(
    transaction: &mut dyn ExecutionTransaction,
    plan: &LocalSysbenchPlan,
    result: ResultMetadata,
    parameters: &[ParameterValue],
) -> Result<QueryResult> {
    let id = integer(parameter(parameters, 0)?)?;
    let key = row_key(plan, transaction, id)?;
    let rows = match transaction.get(key).await? {
        Some(value) => {
            let row = decode_row(plan, &value)?;
            validate_row_id(&row, id)?;
            vec![vec![OutputValue::Text(text_column(&row, 2)?.to_vec())]]
        }
        None => Vec::new(),
    };
    query_result(result, rows)
}

async fn primary_range(
    transaction: &mut dyn ExecutionTransaction,
    plan: &LocalSysbenchPlan,
    result: ResultMetadata,
    parameters: &[ParameterValue],
) -> Result<QueryResult> {
    let start = integer(parameter(parameters, 0)?)?;
    let end = integer(parameter(parameters, 1)?)?;
    if start > end {
        let rows = if plan.id().kind() == SysbenchStatementKind::SumRange {
            vec![vec![OutputValue::Null]]
        } else {
            Vec::new()
        };
        return query_result(result, rows);
    }
    let end_exclusive = end.checked_add(1).ok_or_else(invalid_parameter)?;
    let codec = plan.catalog().data_codec(transaction.group())?;
    let start_handle = encoded_handle(plan, start)?;
    let end_handle = encoded_handle(plan, end_exclusive)?;
    let range = codec
        .row_handle_range(
            plan.table().table_id(),
            plan.table().partition_id(),
            &start_handle,
            &end_handle,
        )
        .map_err(map_codec_error)?;
    let pairs = bounded_scan(transaction, range.start().clone(), range.end().clone()).await?;
    let found = !pairs.is_empty();
    let mut rows = Vec::with_capacity(pairs.len());
    let mut sum = 0_i64;
    for (raw_key, value) in pairs {
        let id = decode_row_key(plan, codec, &raw_key)?;
        let row = decode_row(plan, &value)?;
        validate_row_id(&row, id)?;
        match plan.id().kind() {
            SysbenchStatementKind::SimpleRange
            | SysbenchStatementKind::OrderRange
            | SysbenchStatementKind::DistinctRange => {
                rows.push(vec![OutputValue::Text(text_column(&row, 2)?.to_vec())]);
            }
            SysbenchStatementKind::SumRange => {
                sum = sum
                    .checked_add(int_column(&row, 1)?)
                    .ok_or_else(resource_limit)?;
            }
            _ => return Err(Error::RuntimeInvariant),
        }
    }
    match plan.id().kind() {
        SysbenchStatementKind::SumRange => {
            let value = if !found {
                OutputValue::Null
            } else {
                OutputValue::Signed(sum)
            };
            query_result(result, vec![vec![value]])
        }
        SysbenchStatementKind::OrderRange => {
            rows.sort_by(|left, right| output_text(left).cmp(output_text(right)));
            query_result(result, rows)
        }
        SysbenchStatementKind::DistinctRange => {
            rows.sort_by(|left, right| output_text(left).cmp(output_text(right)));
            rows.dedup();
            query_result(result, rows)
        }
        SysbenchStatementKind::SimpleRange => query_result(result, rows),
        _ => Err(Error::RuntimeInvariant),
    }
}

async fn random_points(
    transaction: &mut dyn ExecutionTransaction,
    plan: &LocalSysbenchPlan,
    result: ResultMetadata,
    parameters: &[ParameterValue],
) -> Result<QueryResult> {
    let values = parameters
        .iter()
        .map(integer)
        .collect::<Result<BTreeSet<_>>>()?;
    let mut rows = Vec::new();
    for value in values {
        for (_, handle) in scan_index_range(transaction, plan, value, value).await? {
            let row = load_handle(transaction, plan, &handle).await?;
            if int_column(&row, 1)? != value {
                return Err(corrupt_row());
            }
            rows.push(vec![
                OutputValue::Signed(int_column(&row, 0)?),
                OutputValue::Signed(value),
                OutputValue::Text(text_column(&row, 2)?.to_vec()),
                OutputValue::Text(text_column(&row, 3)?.to_vec()),
            ]);
            if rows.len() > MAX_SCAN_ROWS {
                return Err(resource_limit());
            }
        }
    }
    query_result(result, rows)
}

async fn random_ranges(
    transaction: &mut dyn ExecutionTransaction,
    plan: &LocalSysbenchPlan,
    result: ResultMetadata,
    parameters: &[ParameterValue],
) -> Result<QueryResult> {
    let mut ranges = parameters
        .chunks_exact(2)
        .map(|pair| Ok((integer(&pair[0])?, integer(&pair[1])?)))
        .collect::<Result<Vec<_>>>()?;
    if ranges.len() * 2 != parameters.len() {
        return Err(invalid_parameter());
    }
    ranges.retain(|(start, end)| start <= end);
    ranges.sort_unstable();
    let mut merged: Vec<(i64, i64)> = Vec::with_capacity(ranges.len());
    for (start, end) in ranges {
        match merged.last_mut() {
            Some((_, merged_end)) if start <= merged_end.saturating_add(1) => {
                *merged_end = (*merged_end).max(end);
            }
            _ => merged.push((start, end)),
        }
    }
    let mut count = 0_usize;
    for (start, end) in merged {
        count = count
            .checked_add(scan_index_range(transaction, plan, start, end).await?.len())
            .ok_or_else(resource_limit)?;
        if count > MAX_SCAN_ROWS {
            return Err(resource_limit());
        }
    }
    query_result(
        result,
        vec![vec![OutputValue::Signed(
            i64::try_from(count).map_err(|_| resource_limit())?,
        )]],
    )
}

async fn update_index(
    transaction: &mut dyn ExecutionTransaction,
    state: &mut SysbenchTransaction,
    plan: &LocalSysbenchPlan,
    parameters: &[ParameterValue],
) -> Result<QueryResult> {
    let id = integer(parameter(parameters, 0)?)?;
    let key = row_key(plan, transaction, id)?;
    let Some(value) = lock_current_value(transaction, state, key.clone()).await? else {
        return Ok(QueryResult::affected(0));
    };
    let mut row = decode_row(plan, &value)?;
    validate_row_id(&row, id)?;
    let old_k = int_column(&row, 1)?;
    let new_k = old_k.checked_add(1).ok_or_else(resource_limit)?;
    i32::try_from(new_k).map_err(|_| resource_limit())?;
    row[1] = Datum::Int(new_k);
    let handle = RowHandle::clustered(vec![Datum::Int(id)]).map_err(map_codec_error)?;
    let old_index = index_key(plan, transaction, old_k, &handle)?;
    let new_index = index_key(plan, transaction, new_k, &handle)?;
    lock_index_update(transaction, state, old_index.clone(), new_index.clone()).await?;
    transaction.delete(old_index)?;
    transaction.insert(new_index, encode_index_value())?;
    transaction.put(key, encode_row(plan, &row)?)?;
    Ok(QueryResult::affected(1))
}

async fn update_non_index(
    transaction: &mut dyn ExecutionTransaction,
    state: &mut SysbenchTransaction,
    plan: &LocalSysbenchPlan,
    parameters: &[ParameterValue],
) -> Result<QueryResult> {
    let text = text(parameter(parameters, 0)?, 120)?.to_vec();
    let id = integer(parameter(parameters, 1)?)?;
    let key = row_key(plan, transaction, id)?;
    let Some(value) = lock_current_value(transaction, state, key.clone()).await? else {
        return Ok(QueryResult::affected(0));
    };
    let mut row = decode_row(plan, &value)?;
    validate_row_id(&row, id)?;
    row[2] = Datum::Bytes(text);
    transaction.put(key, encode_row(plan, &row)?)?;
    Ok(QueryResult::affected(1))
}

async fn delete(
    transaction: &mut dyn ExecutionTransaction,
    state: &mut SysbenchTransaction,
    plan: &LocalSysbenchPlan,
    parameters: &[ParameterValue],
) -> Result<QueryResult> {
    let id = integer(parameter(parameters, 0)?)?;
    let key = row_key(plan, transaction, id)?;
    let Some(value) = lock_current_value(transaction, state, key.clone()).await? else {
        return Ok(QueryResult::affected(0));
    };
    let row = decode_row(plan, &value)?;
    validate_row_id(&row, id)?;
    let handle = RowHandle::clustered(vec![Datum::Int(id)]).map_err(map_codec_error)?;
    let index = index_key(plan, transaction, int_column(&row, 1)?, &handle)?;
    let Some(index_value) = lock_current_value(transaction, state, index.clone()).await? else {
        return Err(corrupt_row());
    };
    decode_index_value(&index_value).map_err(|_| corrupt_row())?;
    transaction.delete(index.clone())?;
    transaction.delete(key)?;
    state.record_delete(id, index)?;
    Ok(QueryResult::affected(1))
}

async fn insert(
    transaction: &mut dyn ExecutionTransaction,
    state: &mut SysbenchTransaction,
    plan: &LocalSysbenchPlan,
    parameters: &[ParameterValue],
) -> Result<QueryResult> {
    let id = integer(parameter(parameters, 0)?)?;
    let k = integer(parameter(parameters, 1)?)?;
    let row = vec![
        Datum::Int(id),
        Datum::Int(k),
        Datum::Bytes(text(parameter(parameters, 2)?, 120)?.to_vec()),
        Datum::Bytes(text(parameter(parameters, 3)?, 60)?.to_vec()),
    ];
    let handles = InsertHandles::Clustered(vec![
        RowHandle::clustered(vec![Datum::Int(id)]).map_err(map_codec_error)?,
    ]);
    let insert = InsertPlan::from_bound_rows(plan.catalog(), plan.table(), vec![row], handles)?;
    let materialized =
        insert.materialize(plan.catalog(), transaction.group(), transaction.start_ts())?;
    let mutations = materialized.into_mutations().collect::<Vec<_>>();
    if let Some(old_index) = state.consume_delete(id) {
        let row_key = row_key(plan, transaction, id)?;
        let handle = RowHandle::clustered(vec![Datum::Int(id)]).map_err(map_codec_error)?;
        let new_index = index_key(plan, transaction, k, &handle)?;
        if mutations.len() != 2
            || !mutations.iter().any(|(key, _)| *key == row_key)
            || !mutations.iter().any(|(key, _)| *key == new_index)
        {
            return Err(Error::RuntimeInvariant);
        }
        let reuse_existing_index = old_index == new_index || state.index_existed(&new_index);
        if !reuse_existing_index {
            lock_absent_key(transaction, state, new_index.clone()).await?;
        }
        for (key, value) in mutations {
            if key == row_key || reuse_existing_index {
                transaction.put(key, value)?;
            } else if key == new_index {
                transaction.insert(key, value)?;
            } else {
                return Err(Error::RuntimeInvariant);
            }
        }
        return Ok(QueryResult::affected(1));
    }

    let fallback = mutations
        .first()
        .map(|mutation| &mutation.0)
        .ok_or(Error::RuntimeInvariant)?;
    let primary = state.primary_key(fallback);
    let intents = mutations
        .iter()
        .map(|(key, _)| PessimisticLockIntent::new(key.clone(), true, false))
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|_| Error::RuntimeInvariant)?;
    let request = PessimisticLockRequest::with_intents(
        intents,
        primary,
        state.for_update_ts,
        LOCK_TTL_MILLIS,
        Some(LOCK_WAIT_TIMEOUT_MILLIS),
    )
    .map_err(|_| Error::RuntimeInvariant)?;
    let locks = transaction.acquire_pessimistic_locks(request).await?;
    if locks.len() != mutations.len() || locks.values().iter().any(Option::is_some) {
        return Err(Error::LocalTransactionInvariant);
    }
    state.advance_for_update_ts(locks.for_update_ts())?;
    for (key, value) in mutations {
        transaction.insert(key, value)?;
    }
    Ok(QueryResult::affected(1))
}

async fn lock_current_value(
    transaction: &mut dyn ExecutionTransaction,
    state: &mut SysbenchTransaction,
    key: Key,
) -> Result<Option<Vec<u8>>> {
    let primary = state.primary_key(&key);
    let intent =
        PessimisticLockIntent::new(key, false, true).map_err(|_| Error::RuntimeInvariant)?;
    let request = PessimisticLockRequest::with_existing_intents(
        vec![intent],
        primary,
        state.for_update_ts,
        LOCK_TTL_MILLIS,
        Some(LOCK_WAIT_TIMEOUT_MILLIS),
    )
    .map_err(|_| Error::RuntimeInvariant)?;
    let result = transaction.acquire_pessimistic_locks(request).await?;
    if result.len() != 1 {
        return Err(Error::LocalTransactionInvariant);
    }
    state.advance_for_update_ts(result.for_update_ts())?;
    result
        .into_values()
        .into_iter()
        .next()
        .ok_or(Error::LocalTransactionInvariant)
}

async fn lock_index_update(
    transaction: &mut dyn ExecutionTransaction,
    state: &mut SysbenchTransaction,
    old_index: Key,
    new_index: Key,
) -> Result<()> {
    let primary = state.primary_key(&old_index);
    let intents = vec![
        PessimisticLockIntent::new(old_index.clone(), false, true)
            .map_err(|_| Error::RuntimeInvariant)?,
        PessimisticLockIntent::new(new_index, true, false).map_err(|_| Error::RuntimeInvariant)?,
    ];
    let request = PessimisticLockRequest::with_intents(
        intents,
        primary,
        state.for_update_ts,
        LOCK_TTL_MILLIS,
        Some(LOCK_WAIT_TIMEOUT_MILLIS),
    )
    .map_err(|_| Error::RuntimeInvariant)?;
    let result = transaction.acquire_pessimistic_locks(request).await?;
    if result.len() != 2 {
        return Err(Error::LocalTransactionInvariant);
    }
    state.advance_for_update_ts(result.for_update_ts())?;
    let mut values = result.into_values().into_iter();
    let old_value = values.next().flatten().ok_or_else(corrupt_row)?;
    if values.next().flatten().is_some() || values.next().is_some() {
        return Err(Error::LocalTransactionInvariant);
    }
    decode_index_value(&old_value).map_err(|_| corrupt_row())?;
    state.record_existing_index(old_index)
}

async fn lock_absent_key(
    transaction: &mut dyn ExecutionTransaction,
    state: &mut SysbenchTransaction,
    key: Key,
) -> Result<()> {
    let primary = state.primary_key(&key);
    let intent =
        PessimisticLockIntent::new(key, true, false).map_err(|_| Error::RuntimeInvariant)?;
    let request = PessimisticLockRequest::with_intents(
        vec![intent],
        primary,
        state.for_update_ts,
        LOCK_TTL_MILLIS,
        Some(LOCK_WAIT_TIMEOUT_MILLIS),
    )
    .map_err(|_| Error::RuntimeInvariant)?;
    let result = transaction.acquire_pessimistic_locks(request).await?;
    if result.len() != 1 || result.values().iter().any(Option::is_some) {
        return Err(Error::LocalTransactionInvariant);
    }
    state.advance_for_update_ts(result.for_update_ts())
}

async fn scan_index_range(
    transaction: &mut dyn ExecutionTransaction,
    plan: &LocalSysbenchPlan,
    start: i64,
    end: i64,
) -> Result<Vec<(i64, RowHandle)>> {
    if start > end {
        return Ok(Vec::new());
    }
    let codec = plan.catalog().data_codec(transaction.group())?;
    let index_id = plan
        .table()
        .secondary_index_ids()
        .next()
        .ok_or_else(corrupt_row)?;
    if plan.table().secondary_index_ids().count() != 1 {
        return Err(corrupt_row());
    }
    let index_columns = &plan.columns()[1..2];
    let start_prefix = table_group_codec::encode_key_datums(index_columns, &[Datum::Int(start)])
        .map_err(map_codec_error)?;
    let end_prefix = table_group_codec::encode_key_datums(index_columns, &[Datum::Int(end)])
        .map_err(map_codec_error)?;
    let start_range = codec
        .secondary_index_value_prefix_range(
            plan.table().table_id(),
            plan.table().partition_id(),
            index_id,
            &start_prefix,
        )
        .map_err(map_codec_error)?;
    let end_range = codec
        .secondary_index_value_prefix_range(
            plan.table().table_id(),
            plan.table().partition_id(),
            index_id,
            &end_prefix,
        )
        .map_err(map_codec_error)?;
    let pairs = bounded_scan(
        transaction,
        start_range.start().clone(),
        end_range.end().clone(),
    )
    .await?;
    let mut entries = Vec::with_capacity(pairs.len());
    for (raw_key, value) in pairs {
        decode_index_value(&value).map_err(|_| corrupt_row())?;
        let key = Key::from_raw(&raw_key);
        let owner = codec.decode_owner(&key).map_err(|_| corrupt_row())?;
        let suffix = match owner.into_kind() {
            KeyOwnerKind::SecondaryIndex {
                table_id,
                partition_id,
                index_id: actual_index_id,
                encoded_values_and_handle,
            } if table_id == plan.table().table_id()
                && partition_id == plan.table().partition_id()
                && actual_index_id == index_id =>
            {
                encoded_values_and_handle
            }
            _ => return Err(corrupt_row()),
        };
        let (values, handle) =
            decode_secondary_index_suffix(index_columns, &plan.columns()[0..1], false, &suffix)
                .map_err(|_| corrupt_row())?;
        let [Datum::Int(value)] = values.as_slice() else {
            return Err(corrupt_row());
        };
        if !(*value >= start && *value <= end) {
            return Err(corrupt_row());
        }
        entries.push((*value, handle));
    }
    Ok(entries)
}

async fn load_handle(
    transaction: &mut dyn ExecutionTransaction,
    plan: &LocalSysbenchPlan,
    handle: &RowHandle,
) -> Result<Vec<Datum>> {
    let encoded = encode_row_handle(&plan.columns()[0..1], handle).map_err(map_codec_error)?;
    let key = plan
        .catalog()
        .data_codec(transaction.group())?
        .row_key(
            plan.table().table_id(),
            plan.table().partition_id(),
            &encoded,
        )
        .map_err(map_codec_error)?;
    let value = transaction.get(key).await?.ok_or_else(corrupt_row)?;
    let row = decode_row(plan, &value)?;
    let RowHandle::Clustered(handle_values) = handle else {
        return Err(corrupt_row());
    };
    if row.first() != handle_values.first() || handle_values.len() != 1 {
        return Err(corrupt_row());
    }
    Ok(row)
}

async fn bounded_scan(
    transaction: &mut dyn ExecutionTransaction,
    start_key: Key,
    end_key: Key,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let rows = transaction
        .scan(ScanRequest {
            start_key,
            end_key,
            limit: MAX_CATALOG_SCAN_PAGE_KEYS,
            reverse: false,
        })
        .await?;
    if rows.len() > MAX_SCAN_ROWS {
        return Err(resource_limit());
    }
    Ok(rows)
}

fn row_key(
    plan: &LocalSysbenchPlan,
    transaction: &dyn ExecutionTransaction,
    id: i64,
) -> Result<Key> {
    let encoded = encoded_handle(plan, id)?;
    plan.catalog()
        .data_codec(transaction.group())?
        .row_key(
            plan.table().table_id(),
            plan.table().partition_id(),
            &encoded,
        )
        .map_err(map_codec_error)
}

fn encoded_handle(plan: &LocalSysbenchPlan, id: i64) -> Result<Vec<u8>> {
    let handle = RowHandle::clustered(vec![Datum::Int(id)]).map_err(map_codec_error)?;
    encode_row_handle(&plan.columns()[0..1], &handle).map_err(map_codec_error)
}

fn decode_row_key(
    plan: &LocalSysbenchPlan,
    codec: table_group_codec::TableGroupKeyCodec,
    raw_key: &[u8],
) -> Result<i64> {
    let owner = codec
        .decode_owner(&Key::from_raw(raw_key))
        .map_err(|_| corrupt_row())?;
    let encoded = match owner.into_kind() {
        KeyOwnerKind::Row {
            table_id,
            partition_id,
            encoded_handle,
        } if table_id == plan.table().table_id() && partition_id == plan.table().partition_id() => {
            encoded_handle
        }
        _ => return Err(corrupt_row()),
    };
    let handle =
        decode_row_handle(&plan.columns()[0..1], false, &encoded).map_err(|_| corrupt_row())?;
    match handle {
        RowHandle::Clustered(values) => match values.as_slice() {
            [Datum::Int(id)] => Ok(*id),
            _ => Err(corrupt_row()),
        },
        RowHandle::HiddenHistory { .. } => Err(corrupt_row()),
    }
}

fn index_key(
    plan: &LocalSysbenchPlan,
    transaction: &dyn ExecutionTransaction,
    k: i64,
    handle: &RowHandle,
) -> Result<Key> {
    let index_id = plan
        .table()
        .secondary_index_ids()
        .next()
        .ok_or_else(corrupt_row)?;
    let suffix = encode_secondary_index_suffix(
        &plan.columns()[1..2],
        &[Datum::Int(k)],
        &plan.columns()[0..1],
        handle,
    )
    .map_err(map_codec_error)?;
    plan.catalog()
        .data_codec(transaction.group())?
        .secondary_index_key(
            plan.table().table_id(),
            plan.table().partition_id(),
            index_id,
            &suffix,
        )
        .map_err(map_codec_error)
}

fn decode_row(plan: &LocalSysbenchPlan, value: &[u8]) -> Result<Vec<Datum>> {
    decode_row_value(plan.table().versions().schema, plan.columns(), value)
        .map_err(|_| corrupt_row())
}

fn encode_row(plan: &LocalSysbenchPlan, row: &[Datum]) -> Result<Vec<u8>> {
    encode_row_value(plan.table().versions().schema, plan.columns(), row).map_err(map_codec_error)
}

fn validate_row_id(row: &[Datum], id: i64) -> Result<()> {
    if row.first() == Some(&Datum::Int(id)) {
        Ok(())
    } else {
        Err(corrupt_row())
    }
}

fn parameter(parameters: &[ParameterValue], index: usize) -> Result<&ParameterValue> {
    parameters.get(index).ok_or_else(invalid_parameter)
}

fn integer(value: &ParameterValue) -> Result<i64> {
    let value = match value {
        ParameterValue::Signed(value) => *value,
        ParameterValue::Unsigned(value) => {
            i64::try_from(*value).map_err(|_| invalid_parameter())?
        }
        _ => return Err(invalid_parameter()),
    };
    if i32::try_from(value).is_err() {
        return Err(invalid_parameter());
    }
    Ok(value)
}

fn text(value: &ParameterValue, max_bytes: usize) -> Result<&[u8]> {
    let ParameterValue::Bytes(value) = value else {
        return Err(invalid_parameter());
    };
    if value.len() > max_bytes {
        return Err(resource_limit());
    }
    Ok(value)
}

fn int_column(row: &[Datum], index: usize) -> Result<i64> {
    match row.get(index) {
        Some(Datum::Int(value)) => Ok(*value),
        _ => Err(corrupt_row()),
    }
}

fn text_column(row: &[Datum], index: usize) -> Result<&[u8]> {
    match row.get(index) {
        Some(Datum::Bytes(value)) => Ok(value),
        _ => Err(corrupt_row()),
    }
}

fn output_text(row: &[OutputValue]) -> &[u8] {
    match row.first() {
        Some(OutputValue::Text(value)) => value,
        _ => &[],
    }
}

fn query_result(result: ResultMetadata, rows: Vec<Vec<OutputValue>>) -> Result<QueryResult> {
    if rows.iter().any(|row| row.len() != result.columns.len()) {
        return Err(Error::RuntimeInvariant);
    }
    Ok(QueryResult {
        affected_rows: 0,
        columns: QueryResultColumns::Static(result.columns),
        rows,
    })
}

fn map_codec_error(_: table_group_codec::Error) -> Error {
    Error::Row {
        kind: RowErrorKind::InvalidValue,
    }
}

fn corrupt_row() -> Error {
    Error::Row {
        kind: RowErrorKind::CorruptValue,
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

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use futures::{executor::block_on, future::BoxFuture};

    use super::*;
    use crate::{
        embedded_sql::{
            catalog::snapshot::CatalogSnapshot,
            config::{Config, SysbenchConfig},
            executor::CommitEvidence,
            plan::{PhysicalPlan, PreparedTemplate},
            sysbench::{
                inventory::{SysbenchStatementId, SysbenchStatementKind},
                parser::canonical_sql,
                schema::{SYSBENCH_TABLES, SysbenchTable},
            },
        },
        storage::local_txn::{PessimisticLockBatchResult, PinnedTableGroup},
    };

    #[derive(Clone, Copy, Eq, PartialEq)]
    enum FakeMutationKind {
        Put,
        Insert,
        Delete,
    }

    struct FakeTransaction {
        group: PinnedTableGroup,
        start_ts: TimeStamp,
        values: BTreeMap<Vec<u8>, Vec<u8>>,
        lock_timestamps: Vec<TimeStamp>,
        lock_intents: BTreeMap<Vec<u8>, (bool, bool)>,
        mutations: BTreeMap<Vec<u8>, FakeMutationKind>,
        enforce_pessimistic_obligations: bool,
        max_scan_keys: Option<usize>,
        scan_limits: Vec<usize>,
        storage_operations: usize,
    }

    impl FakeTransaction {
        fn empty() -> Self {
            Self {
                group: PinnedTableGroup::for_fragment_test(1, 1, 0, 1, 1),
                start_ts: TimeStamp::new(10),
                values: BTreeMap::new(),
                lock_timestamps: Vec::new(),
                lock_intents: BTreeMap::new(),
                mutations: BTreeMap::new(),
                enforce_pessimistic_obligations: false,
                max_scan_keys: None,
                scan_limits: Vec::new(),
                storage_operations: 0,
            }
        }

        fn seed_row(&mut self, plan: &LocalSysbenchPlan, id: i64, k: i64) {
            self.seed_row_with_text(plan, id, k, b"c");
        }

        fn seed_row_with_text(&mut self, plan: &LocalSysbenchPlan, id: i64, k: i64, c: &[u8]) {
            let handle = RowHandle::clustered(vec![Datum::Int(id)]).unwrap();
            let encoded_handle = encode_row_handle(&plan.columns()[0..1], &handle).unwrap();
            let codec = plan.catalog().data_codec(&self.group).unwrap();
            let row_key = codec
                .row_key(
                    plan.table().table_id(),
                    plan.table().partition_id(),
                    &encoded_handle,
                )
                .unwrap();
            let row_value = encode_row_value(
                plan.table().versions().schema,
                plan.columns(),
                &[
                    Datum::Int(id),
                    Datum::Int(k),
                    Datum::Bytes(c.to_vec()),
                    Datum::Bytes(b"pad".to_vec()),
                ],
            )
            .unwrap();
            self.values.insert(row_key.as_encoded().to_vec(), row_value);

            let suffix = encode_secondary_index_suffix(
                &plan.columns()[1..2],
                &[Datum::Int(k)],
                &plan.columns()[0..1],
                &handle,
            )
            .unwrap();
            let index_key = codec
                .secondary_index_key(
                    plan.table().table_id(),
                    plan.table().partition_id(),
                    plan.table().secondary_index_ids().next().unwrap(),
                    &suffix,
                )
                .unwrap();
            self.values
                .insert(index_key.as_encoded().to_vec(), encode_index_value());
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
            self.storage_operations += 1;
            Box::pin(futures::future::ready(Ok(self
                .values
                .get(key.as_encoded())
                .cloned())))
        }

        fn scan(&mut self, request: ScanRequest) -> BoxFuture<'_, Result<Vec<(Vec<u8>, Vec<u8>)>>> {
            self.storage_operations += 1;
            self.scan_limits.push(request.limit);
            if self
                .max_scan_keys
                .is_some_and(|max_scan_keys| request.limit > max_scan_keys)
            {
                return Box::pin(futures::future::ready(Err(
                    Error::LocalTransactionInvariant,
                )));
            }
            let rows = self
                .values
                .range(
                    request.start_key.as_encoded().to_vec()..request.end_key.as_encoded().to_vec(),
                )
                .take(request.limit)
                .map(|(key, value)| {
                    (
                        Key::from_encoded(key.clone()).to_raw().unwrap(),
                        value.clone(),
                    )
                })
                .collect();
            Box::pin(futures::future::ready(Ok(rows)))
        }

        fn acquire_pessimistic_locks(
            &mut self,
            request: PessimisticLockRequest,
        ) -> BoxFuture<'_, Result<PessimisticLockBatchResult>> {
            self.storage_operations += 1;
            self.lock_timestamps.push(request.for_update_ts());
            let intents = request.encoded_intents_for_test();
            self.lock_intents
                .extend(intents.iter().map(|(key, should_not_exist, need_value)| {
                    (key.clone(), (*should_not_exist, *need_value))
                }));
            let values = intents
                .iter()
                .map(|(key, _, need_value)| {
                    if *need_value {
                        self.values.get(key).cloned()
                    } else {
                        None
                    }
                })
                .collect();
            let result = PessimisticLockBatchResult::for_test_with_for_update_ts(
                &request,
                values,
                1024 * 1024,
                request.for_update_ts().next(),
            )
            .map_err(|_| Error::RuntimeInvariant);
            Box::pin(futures::future::ready(result))
        }

        fn put(&mut self, key: Key, value: Vec<u8>) -> Result<()> {
            self.storage_operations += 1;
            self.mutations
                .insert(key.as_encoded().to_vec(), FakeMutationKind::Put);
            self.values.insert(key.as_encoded().to_vec(), value);
            Ok(())
        }

        fn insert(&mut self, key: Key, value: Vec<u8>) -> Result<()> {
            self.storage_operations += 1;
            self.mutations
                .insert(key.as_encoded().to_vec(), FakeMutationKind::Insert);
            if self.values.contains_key(key.as_encoded()) {
                return Err(Error::Row {
                    kind: RowErrorKind::Duplicate,
                });
            }
            self.values.insert(key.as_encoded().to_vec(), value);
            Ok(())
        }

        fn delete(&mut self, key: Key) -> Result<()> {
            self.storage_operations += 1;
            self.mutations
                .insert(key.as_encoded().to_vec(), FakeMutationKind::Delete);
            self.values.remove(key.as_encoded());
            Ok(())
        }

        fn commit(self: Box<Self>) -> BoxFuture<'static, Result<CommitEvidence>> {
            let obligations_match = self.lock_intents.len() == self.mutations.len()
                && self.mutations.iter().all(|(key, mutation)| {
                    self.lock_intents
                        .get(key)
                        .is_some_and(|(should_not_exist, need_value)| match mutation {
                            FakeMutationKind::Insert => *should_not_exist && !*need_value,
                            FakeMutationKind::Put | FakeMutationKind::Delete => {
                                !*should_not_exist && *need_value
                            }
                        })
                });
            let result = if self.enforce_pessimistic_obligations && !obligations_match {
                Err(Error::LocalTransactionInvariant)
            } else {
                Ok(CommitEvidence::ReadOnly)
            };
            Box::pin(futures::future::ready(result))
        }

        fn rollback(self: Box<Self>) -> BoxFuture<'static, Result<()>> {
            Box::pin(futures::future::ready(Ok(())))
        }
    }

    fn prepared_for(table_number: u8, kind: SysbenchStatementKind) -> PreparedTemplate {
        let id = SysbenchStatementId::new(SysbenchTable::new(table_number).unwrap(), kind);
        let config = Config {
            sysbench: SysbenchConfig { enabled: true },
            ..Config::default()
        };
        let mut template = crate::embedded_sql::plan::prepare(&canonical_sql(id), &config).unwrap();
        template
            .bind_catalog(CatalogSnapshot::for_test_with_fragmented_tables(
                &SYSBENCH_TABLES.iter().collect::<Vec<_>>(),
            ))
            .unwrap();
        template
    }

    fn prepared(kind: SysbenchStatementKind) -> PreparedTemplate {
        prepared_for(1, kind)
    }

    fn plan(template: &PreparedTemplate) -> &LocalSysbenchPlan {
        let PhysicalPlan::Sysbench(plan) = &template.plan else {
            panic!("expected a catalog-bound Sysbench plan");
        };
        plan
    }

    fn execute_statement(
        transaction: &mut FakeTransaction,
        state: &mut SysbenchTransaction,
        template: &PreparedTemplate,
        parameters: &[ParameterValue],
    ) -> Result<QueryResult> {
        block_on(execute(
            transaction,
            state,
            plan(template),
            template.result,
            parameters,
        ))
    }

    #[test]
    fn sum_over_an_empty_reversed_range_returns_one_null_row() {
        let template = prepared(SysbenchStatementKind::SumRange);
        let mut transaction = FakeTransaction::empty();
        let mut state = SysbenchTransaction::new(transaction.start_ts()).unwrap();

        let result = execute_statement(
            &mut transaction,
            &mut state,
            &template,
            &[ParameterValue::Signed(2), ParameterValue::Signed(1)],
        )
        .unwrap();

        assert_eq!(result.rows, vec![vec![OutputValue::Null]]);
    }

    #[test]
    fn index_update_rejects_mysql_int_overflow_without_changing_storage() {
        let template = prepared(SysbenchStatementKind::IndexUpdate);
        let mut transaction = FakeTransaction::empty();
        transaction.seed_row(plan(&template), 7, i64::from(i32::MAX));
        let original = transaction.values.clone();
        let mut state = SysbenchTransaction::new(transaction.start_ts()).unwrap();

        let error = execute_statement(
            &mut transaction,
            &mut state,
            &template,
            &[ParameterValue::Signed(7)],
        )
        .unwrap_err();

        assert_eq!(error.class(), ErrorClass::ResourceLimit);
        assert_eq!(transaction.values, original);
    }

    #[test]
    fn index_update_locks_every_final_mutation() {
        let template = prepared(SysbenchStatementKind::IndexUpdate);
        let mut transaction = FakeTransaction::empty();
        transaction.enforce_pessimistic_obligations = true;
        transaction.seed_row(plan(&template), 7, 11);
        let mut state = SysbenchTransaction::new(transaction.start_ts()).unwrap();

        execute_statement(
            &mut transaction,
            &mut state,
            &template,
            &[ParameterValue::Signed(7)],
        )
        .unwrap();

        block_on(Box::new(transaction).commit()).unwrap();
    }

    #[test]
    fn delete_then_insert_locks_every_final_mutation() {
        let delete = prepared(SysbenchStatementKind::Delete);
        let insert = prepared(SysbenchStatementKind::Insert);
        for replacement_k in [11, 23] {
            let mut transaction = FakeTransaction::empty();
            transaction.enforce_pessimistic_obligations = true;
            transaction.seed_row(plan(&delete), 7, 11);
            let mut state = SysbenchTransaction::new(transaction.start_ts()).unwrap();

            execute_statement(
                &mut transaction,
                &mut state,
                &delete,
                &[ParameterValue::Signed(7)],
            )
            .unwrap();
            execute_statement(
                &mut transaction,
                &mut state,
                &insert,
                &[
                    ParameterValue::Signed(7),
                    ParameterValue::Signed(replacement_k),
                    ParameterValue::Bytes(b"replacement".to_vec()),
                    ParameterValue::Bytes(b"pad".to_vec()),
                ],
            )
            .unwrap();

            block_on(Box::new(transaction).commit()).unwrap();
        }
    }

    #[test]
    fn index_update_delete_insert_reuses_original_index_lock() {
        let index_update = prepared(SysbenchStatementKind::IndexUpdate);
        let non_index_update = prepared(SysbenchStatementKind::NonIndexUpdate);
        let delete = prepared(SysbenchStatementKind::Delete);
        let insert = prepared(SysbenchStatementKind::Insert);
        let mut transaction = FakeTransaction::empty();
        transaction.enforce_pessimistic_obligations = true;
        transaction.seed_row(plan(&index_update), 7, 11);
        let mut state = SysbenchTransaction::new(transaction.start_ts()).unwrap();

        execute_statement(
            &mut transaction,
            &mut state,
            &index_update,
            &[ParameterValue::Signed(7)],
        )
        .unwrap();
        execute_statement(
            &mut transaction,
            &mut state,
            &non_index_update,
            &[
                ParameterValue::Bytes(b"updated".to_vec()),
                ParameterValue::Signed(7),
            ],
        )
        .unwrap();
        execute_statement(
            &mut transaction,
            &mut state,
            &delete,
            &[ParameterValue::Signed(7)],
        )
        .unwrap();
        execute_statement(
            &mut transaction,
            &mut state,
            &insert,
            &[
                ParameterValue::Signed(7),
                ParameterValue::Signed(11),
                ParameterValue::Bytes(b"replacement".to_vec()),
                ParameterValue::Bytes(b"pad".to_vec()),
            ],
        )
        .unwrap();

        block_on(Box::new(transaction).commit()).unwrap();
    }

    #[test]
    fn point_and_primary_range_queries_return_mysql_row_shapes() {
        let point = prepared(SysbenchStatementKind::PointSelect);
        let sum = prepared(SysbenchStatementKind::SumRange);
        let simple = prepared(SysbenchStatementKind::SimpleRange);
        let ordered = prepared(SysbenchStatementKind::OrderRange);
        let distinct = prepared(SysbenchStatementKind::DistinctRange);
        let mut transaction = FakeTransaction::empty();
        transaction.seed_row_with_text(plan(&point), 1, 3, b"b");
        transaction.seed_row_with_text(plan(&point), 2, 5, b"a");
        transaction.seed_row_with_text(plan(&point), 3, 7, b"b");
        let mut state = SysbenchTransaction::new(transaction.start_ts()).unwrap();

        assert_eq!(
            execute_statement(
                &mut transaction,
                &mut state,
                &point,
                &[ParameterValue::Signed(2)],
            )
            .unwrap()
            .rows,
            vec![vec![OutputValue::Text(b"a".to_vec())]]
        );
        assert!(
            execute_statement(
                &mut transaction,
                &mut state,
                &point,
                &[ParameterValue::Signed(4)],
            )
            .unwrap()
            .rows
            .is_empty()
        );
        let range = [ParameterValue::Signed(1), ParameterValue::Signed(3)];
        assert_eq!(
            execute_statement(&mut transaction, &mut state, &sum, &range)
                .unwrap()
                .rows,
            vec![vec![OutputValue::Signed(15)]]
        );
        assert_eq!(
            execute_statement(&mut transaction, &mut state, &simple, &range)
                .unwrap()
                .rows,
            vec![
                vec![OutputValue::Text(b"b".to_vec())],
                vec![OutputValue::Text(b"a".to_vec())],
                vec![OutputValue::Text(b"b".to_vec())],
            ]
        );
        assert_eq!(
            execute_statement(&mut transaction, &mut state, &ordered, &range)
                .unwrap()
                .rows,
            vec![
                vec![OutputValue::Text(b"a".to_vec())],
                vec![OutputValue::Text(b"b".to_vec())],
                vec![OutputValue::Text(b"b".to_vec())],
            ]
        );
        assert_eq!(
            execute_statement(&mut transaction, &mut state, &distinct, &range)
                .unwrap()
                .rows,
            vec![
                vec![OutputValue::Text(b"a".to_vec())],
                vec![OutputValue::Text(b"b".to_vec())],
            ]
        );
    }

    #[test]
    fn primary_range_scan_fits_the_u4_key_limit() {
        let template = prepared(SysbenchStatementKind::SimpleRange);
        let mut transaction = FakeTransaction::empty();
        transaction.max_scan_keys = Some(4_096);
        transaction.seed_row(plan(&template), 1, 1);
        let mut state = SysbenchTransaction::new(transaction.start_ts()).unwrap();

        let result = execute_statement(
            &mut transaction,
            &mut state,
            &template,
            &[ParameterValue::Signed(1), ParameterValue::Signed(1)],
        )
        .unwrap();

        assert_eq!(result.rows.len(), 1);
        assert_eq!(transaction.scan_limits, vec![4_096]);
    }

    #[test]
    fn secondary_index_points_and_overlapping_ranges_return_each_row_once() {
        let points = prepared(SysbenchStatementKind::RandomPoints);
        let ranges = prepared(SysbenchStatementKind::RandomRanges);
        let mut transaction = FakeTransaction::empty();
        transaction.seed_row_with_text(plan(&points), 1, 5, b"one");
        transaction.seed_row_with_text(plan(&points), 2, 5, b"two");
        transaction.seed_row_with_text(plan(&points), 3, 7, b"three");
        let mut state = SysbenchTransaction::new(transaction.start_ts()).unwrap();

        let point_parameters = [5, 5, 7, 9, 9, 9, 9, 9, 9, 9].map(ParameterValue::Signed);
        let point_rows =
            execute_statement(&mut transaction, &mut state, &points, &point_parameters)
                .unwrap()
                .rows;
        assert_eq!(point_rows.len(), 3);
        assert_eq!(point_rows[0][0], OutputValue::Signed(1));
        assert_eq!(point_rows[1][0], OutputValue::Signed(2));
        assert_eq!(point_rows[2][0], OutputValue::Signed(3));

        let range_parameters = [
            5, 6, 6, 7, 5, 5, 8, 9, 20, 19, 30, 30, 40, 40, 50, 50, 60, 60, 70, 70,
        ]
        .map(ParameterValue::Signed);
        assert_eq!(
            execute_statement(&mut transaction, &mut state, &ranges, &range_parameters,)
                .unwrap()
                .rows,
            vec![vec![OutputValue::Signed(3)]]
        );
    }

    #[test]
    fn writes_preserve_secondary_index_and_delete_then_insert_semantics() {
        let index_update = prepared(SysbenchStatementKind::IndexUpdate);
        let non_index_update = prepared(SysbenchStatementKind::NonIndexUpdate);
        let delete = prepared(SysbenchStatementKind::Delete);
        let insert = prepared(SysbenchStatementKind::Insert);
        let point = prepared(SysbenchStatementKind::PointSelect);
        let mut transaction = FakeTransaction::empty();
        transaction.seed_row_with_text(plan(&point), 7, 11, b"old");
        let mut state = SysbenchTransaction::new(transaction.start_ts()).unwrap();

        assert_eq!(
            execute_statement(
                &mut transaction,
                &mut state,
                &index_update,
                &[ParameterValue::Signed(7)],
            )
            .unwrap()
            .affected_rows,
            1
        );
        assert_eq!(
            transaction.lock_timestamps,
            vec![TimeStamp::new(10), TimeStamp::new(11)]
        );
        assert_eq!(
            execute_statement(
                &mut transaction,
                &mut state,
                &non_index_update,
                &[
                    ParameterValue::Bytes(b"updated".to_vec()),
                    ParameterValue::Signed(7),
                ],
            )
            .unwrap()
            .affected_rows,
            1
        );
        assert_eq!(
            transaction.lock_timestamps,
            vec![TimeStamp::new(10), TimeStamp::new(11), TimeStamp::new(12)]
        );
        assert_eq!(
            execute_statement(
                &mut transaction,
                &mut state,
                &point,
                &[ParameterValue::Signed(7)],
            )
            .unwrap()
            .rows,
            vec![vec![OutputValue::Text(b"updated".to_vec())]]
        );

        execute_statement(
            &mut transaction,
            &mut state,
            &delete,
            &[ParameterValue::Signed(7)],
        )
        .unwrap();
        execute_statement(
            &mut transaction,
            &mut state,
            &insert,
            &[
                ParameterValue::Signed(7),
                ParameterValue::Signed(23),
                ParameterValue::Bytes(b"replacement".to_vec()),
                ParameterValue::Bytes(b"pad".to_vec()),
            ],
        )
        .unwrap();
        assert_eq!(
            execute_statement(
                &mut transaction,
                &mut state,
                &point,
                &[ParameterValue::Signed(7)],
            )
            .unwrap()
            .rows,
            vec![vec![OutputValue::Text(b"replacement".to_vec())]]
        );
    }

    #[test]
    fn fresh_duplicate_insert_is_rejected_without_changing_storage() {
        let insert = prepared(SysbenchStatementKind::Insert);
        let mut transaction = FakeTransaction::empty();
        transaction.seed_row(plan(&insert), 7, 11);
        let original = transaction.values.clone();
        let mut state = SysbenchTransaction::new(transaction.start_ts()).unwrap();

        let error = execute_statement(
            &mut transaction,
            &mut state,
            &insert,
            &[
                ParameterValue::Signed(7),
                ParameterValue::Signed(23),
                ParameterValue::Bytes(b"duplicate".to_vec()),
                ParameterValue::Bytes(b"pad".to_vec()),
            ],
        )
        .unwrap_err();

        assert_eq!(error.class(), ErrorClass::InvalidParameter);
        assert_eq!(transaction.values, original);
    }

    #[test]
    fn wrong_fragment_and_cross_table_transactions_fail_before_storage_access() {
        let first = prepared_for(1, SysbenchStatementKind::PointSelect);
        let second = prepared_for(2, SysbenchStatementKind::PointSelect);
        let mut transaction = FakeTransaction::empty();
        let mut state = SysbenchTransaction::new(transaction.start_ts()).unwrap();

        execute_statement(
            &mut transaction,
            &mut state,
            &first,
            &[ParameterValue::Signed(1)],
        )
        .unwrap();
        let operations = transaction.storage_operations;
        let error = execute_statement(
            &mut transaction,
            &mut state,
            &second,
            &[ParameterValue::Signed(1)],
        )
        .unwrap_err();
        assert_eq!(error.class(), ErrorClass::LocalTransaction);
        assert_eq!(transaction.storage_operations, operations);

        let mut wrong_fragment = FakeTransaction::empty();
        wrong_fragment.group = PinnedTableGroup::for_fragment_test(1, 1, 3, 1, 1);
        let mut state = SysbenchTransaction::new(wrong_fragment.start_ts()).unwrap();
        let error = execute_statement(
            &mut wrong_fragment,
            &mut state,
            &first,
            &[ParameterValue::Signed(1)],
        )
        .unwrap_err();
        assert_eq!(error.class(), ErrorClass::LocalTransaction);
        assert_eq!(wrong_fragment.storage_operations, 0);
    }
}
