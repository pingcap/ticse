// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Codec-owned primary point and bounded batch reads for TPCC run plans.

// The statement coordinator consumes these operators in later U7 steps.
#![allow(dead_code)]

use std::{
    convert::TryFrom,
    fmt::{self, Debug, Formatter},
    mem::{size_of, size_of_val},
    sync::atomic::{AtomicU64, Ordering},
};

use txn_types::{Key, TimeStamp};

use super::{
    inventory::{LocalAccessOperator, TpccRunStatementId},
    plan::{BoundCatalogDependency, LocalTpccPlan},
    transaction::TpccTransactionContext,
    value::DecodedRow,
};
use crate::{
    embedded_sql::{
        catalog::snapshot::CatalogIdentity,
        error::{Error, Result},
        executor::ExecutionTransaction,
        types::RowErrorKind,
    },
    storage::table_group_codec::{
        self, Datum, KeyOwnerKind, RowHandle, TableGroupKeyCodec, encode_row_handle,
    },
};

const DELIVERY_TUPLE_COUNT: usize = 10;
const STOCK_LEVEL_ORDER_COUNT: usize = 20;
const MAX_ORDER_LINES_PER_ORDER: usize = 15;
const MAX_STOCK_LEVEL_BATCH_KEYS: usize = STOCK_LEVEL_ORDER_COUNT * MAX_ORDER_LINES_PER_ORDER;
static NEXT_WORKSPACE_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct PrimaryReadUsage {
    input_key_count: usize,
    storage_request_count: usize,
    request_bytes: u64,
    returned_bytes: u64,
    decoded_bytes: u64,
    workspace_peak_bytes: u64,
}

impl PrimaryReadUsage {
    pub(crate) fn input_key_count(self) -> usize {
        self.input_key_count
    }

    pub(crate) fn storage_request_count(self) -> usize {
        self.storage_request_count
    }

    pub(crate) fn request_bytes(self) -> u64 {
        self.request_bytes
    }

    pub(crate) fn returned_bytes(self) -> u64 {
        self.returned_bytes
    }

    pub(crate) fn decoded_bytes(self) -> u64 {
        self.decoded_bytes
    }

    pub(crate) fn workspace_peak_bytes(self) -> u64 {
        self.workspace_peak_bytes
    }
}

#[derive(Clone, PartialEq)]
pub(super) struct PrimaryReadBinding {
    workspace_id: u64,
    plan_id: TpccRunStatementId,
    catalog_identity: CatalogIdentity,
    start_ts: TimeStamp,
}

impl PrimaryReadBinding {
    pub(super) fn matches_plan(&self, plan: &LocalTpccPlan) -> bool {
        self.plan_id == plan.id() && &self.catalog_identity == plan.catalog_identity()
    }

    pub(super) fn same_workspace(&self, other: &Self) -> bool {
        self.workspace_id == other.workspace_id && self == other
    }

    pub(super) fn same_snapshot(&self, start_ts: TimeStamp) -> bool {
        self.start_ts == start_ts && !start_ts.is_zero()
    }
}

impl Debug for PrimaryReadBinding {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("PrimaryReadBinding(<redacted>)")
    }
}

/// Statement-owned accounting shared by every primary read in one local plan.
///
/// Keeping the immutable plan identity and snapshot timestamp here prevents a
/// point join from resetting its resource or snapshot proof between inputs.
pub(crate) struct PrimaryReadWorkspace {
    workspace_id: u64,
    plan_id: TpccRunStatementId,
    catalog_identity: CatalogIdentity,
    budget: WorkspaceBudget,
    start_ts: Option<TimeStamp>,
    usage: PrimaryReadUsage,
    batch_executed: bool,
    failed: bool,
}

impl PrimaryReadWorkspace {
    pub(crate) fn new(plan: &LocalTpccPlan) -> Result<Self> {
        Ok(Self {
            workspace_id: allocate_workspace_id()?,
            plan_id: plan.id(),
            catalog_identity: plan.catalog_identity().clone(),
            budget: WorkspaceBudget::new(plan.bounds().maximum_workspace_bytes)?,
            start_ts: None,
            usage: PrimaryReadUsage::default(),
            batch_executed: false,
            failed: false,
        })
    }

    pub(crate) fn usage(&self) -> PrimaryReadUsage {
        let mut usage = self.usage;
        usage.workspace_peak_bytes = self.budget.peak();
        usage
    }

    fn validate_plan(&self, plan: &LocalTpccPlan) -> Result<()> {
        if self.failed
            || self.plan_id != plan.id()
            || &self.catalog_identity != plan.catalog_identity()
            || self.budget.limit() != plan.bounds().maximum_workspace_bytes
        {
            return Err(Error::RuntimeInvariant);
        }
        Ok(())
    }

    fn start_ts(&mut self, transaction: &dyn ExecutionTransaction) -> Result<TimeStamp> {
        let current = stable_start_ts(transaction)?;
        match self.start_ts {
            Some(start_ts) if start_ts != current => Err(Error::LocalTransactionInvariant),
            Some(start_ts) => Ok(start_ts),
            None => {
                self.start_ts = Some(current);
                Ok(current)
            }
        }
    }

    fn reserve_input_keys(&mut self, plan: &LocalTpccPlan, count: usize) -> Result<()> {
        let next = self
            .usage
            .input_key_count
            .checked_add(count)
            .ok_or_else(resource_limit)?;
        if next > usize::from(plan.bounds().maximum_accessed_rows) {
            return Err(resource_limit());
        }
        self.usage.input_key_count = next;
        Ok(())
    }

    fn begin_batch(&mut self, plan: &LocalTpccPlan, count: usize) -> Result<()> {
        if self.batch_executed {
            return Err(Error::RuntimeInvariant);
        }
        self.reserve_input_keys(plan, count)?;
        self.batch_executed = true;
        Ok(())
    }

    fn record_storage_request(&mut self, key_bytes: u64) -> Result<()> {
        let request_count = self
            .usage
            .storage_request_count
            .checked_add(1)
            .ok_or_else(resource_limit)?;
        let request_bytes =
            checked_usage_add(self.usage.request_bytes, key_bytes, self.budget.limit())?;
        self.usage.storage_request_count = request_count;
        self.usage.request_bytes = request_bytes;
        Ok(())
    }

    fn finish<T>(&mut self, result: Result<T>) -> Result<T> {
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    fn binding(&self, start_ts: TimeStamp) -> PrimaryReadBinding {
        PrimaryReadBinding {
            workspace_id: self.workspace_id,
            plan_id: self.plan_id,
            catalog_identity: self.catalog_identity.clone(),
            start_ts,
        }
    }
}

pub(crate) struct PrimaryPointRead {
    row: Option<DecodedRow>,
    usage: PrimaryReadUsage,
    binding: PrimaryReadBinding,
}

impl PrimaryPointRead {
    #[cfg(test)]
    pub(super) fn for_test(
        plan: &LocalTpccPlan,
        workspace_id: u64,
        input_key_count: usize,
        row: Option<DecodedRow>,
    ) -> Self {
        Self {
            row,
            usage: PrimaryReadUsage {
                input_key_count,
                storage_request_count: input_key_count,
                ..PrimaryReadUsage::default()
            },
            binding: PrimaryReadBinding {
                workspace_id,
                plan_id: plan.id(),
                catalog_identity: plan.catalog_identity().clone(),
                start_ts: TimeStamp::new(10),
            },
        }
    }

    pub(crate) fn row(&self) -> Option<&DecodedRow> {
        self.row.as_ref()
    }

    pub(crate) fn into_row(self) -> Option<DecodedRow> {
        self.row
    }

    pub(crate) fn usage(&self) -> PrimaryReadUsage {
        self.usage
    }

    pub(super) fn binding(&self) -> &PrimaryReadBinding {
        &self.binding
    }
}

impl Debug for PrimaryPointRead {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PrimaryPointRead")
            .field("found", &self.row.is_some())
            .field("usage", &self.usage)
            .finish()
    }
}

/// Rows fetched once per unique key plus a stable input-to-unique-row map.
///
/// SQL `IN` semantics consume `unique_rows` once, while later typed evaluators
/// can recover the result for any original scalar or tuple input through
/// `row_for_input`. Duplicate inputs therefore never cause duplicate IO.
pub(crate) struct PrimaryBatchRead {
    unique_rows: Box<[Option<DecodedRow>]>,
    unique_encoded_handles: Box<[Box<[u8]>]>,
    input_to_unique: Box<[u16]>,
    usage: PrimaryReadUsage,
    binding: PrimaryReadBinding,
}

impl PrimaryBatchRead {
    #[cfg(test)]
    pub(super) fn for_test(
        plan: &LocalTpccPlan,
        dependency_index: usize,
        handles: &[RowHandle],
        unique_rows: Vec<Option<DecodedRow>>,
    ) -> Self {
        assert_eq!(handles.len(), unique_rows.len());
        let dependency = &plan.dependencies()[dependency_index];
        let unique_encoded_handles = handles
            .iter()
            .map(|handle| {
                encode_row_handle(&dependency.primary_columns, handle)
                    .unwrap()
                    .into_boxed_slice()
            })
            .collect::<Vec<_>>();
        let input_to_unique = (0..unique_rows.len())
            .map(|index| u16::try_from(index).unwrap())
            .collect::<Vec<_>>();
        Self {
            usage: PrimaryReadUsage {
                input_key_count: unique_rows.len(),
                storage_request_count: unique_rows.len(),
                ..PrimaryReadUsage::default()
            },
            unique_rows: unique_rows.into_boxed_slice(),
            unique_encoded_handles: unique_encoded_handles.into_boxed_slice(),
            input_to_unique: input_to_unique.into_boxed_slice(),
            binding: PrimaryReadBinding {
                workspace_id: 1,
                plan_id: plan.id(),
                catalog_identity: plan.catalog_identity().clone(),
                start_ts: TimeStamp::new(10),
            },
        }
    }

    pub(crate) fn input_count(&self) -> usize {
        self.input_to_unique.len()
    }

    pub(crate) fn unique_key_count(&self) -> usize {
        self.unique_rows.len()
    }

    pub(crate) fn row_for_input(&self, input_index: usize) -> Option<&DecodedRow> {
        let unique_index = usize::from(*self.input_to_unique.get(input_index)?);
        self.unique_rows.get(unique_index)?.as_ref()
    }

    pub(super) fn encoded_handle_for_input(&self, input_index: usize) -> Option<&[u8]> {
        let unique_index = usize::from(*self.input_to_unique.get(input_index)?);
        self.unique_encoded_handles
            .get(unique_index)
            .map(|handle| handle.as_ref())
    }

    pub(crate) fn unique_rows(&self) -> impl Iterator<Item = &DecodedRow> {
        self.unique_rows.iter().filter_map(Option::as_ref)
    }

    pub(crate) fn usage(&self) -> PrimaryReadUsage {
        self.usage
    }

    pub(super) fn binding(&self) -> &PrimaryReadBinding {
        &self.binding
    }
}

impl Debug for PrimaryBatchRead {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PrimaryBatchRead")
            .field("input_count", &self.input_to_unique.len())
            .field("unique_key_count", &self.unique_rows.len())
            .field(
                "found_row_count",
                &self.unique_rows.iter().filter(|row| row.is_some()).count(),
            )
            .field("usage", &self.usage)
            .finish()
    }
}

/// Reads one complete primary row after the plan/locality and key-owner proofs.
pub(crate) async fn primary_point_get(
    context: &mut TpccTransactionContext,
    transaction: &mut dyn ExecutionTransaction,
    plan: &LocalTpccPlan,
    workspace: &mut PrimaryReadWorkspace,
    dependency_index: usize,
    handle: &RowHandle,
) -> Result<PrimaryPointRead> {
    let result = primary_point_get_inner(
        context,
        transaction,
        plan,
        workspace,
        dependency_index,
        handle,
    )
    .await;
    workspace.finish(result)
}

async fn primary_point_get_inner(
    context: &mut TpccTransactionContext,
    transaction: &mut dyn ExecutionTransaction,
    plan: &LocalTpccPlan,
    workspace: &mut PrimaryReadWorkspace,
    dependency_index: usize,
    handle: &RowHandle,
) -> Result<PrimaryPointRead> {
    let dependency = point_dependency(plan, dependency_index)?;
    workspace.validate_plan(plan)?;
    context.validate_plan(transaction, plan)?;

    workspace.reserve_input_keys(plan, 1)?;
    let prepared = prepare_key(
        plan.catalog().data_codec(transaction.group())?,
        dependency,
        handle,
        &mut workspace.budget,
    )?;
    let start_ts = workspace.start_ts(transaction)?;
    workspace.record_storage_request(prepared.key_bytes)?;
    let value = get_at_snapshot(transaction, start_ts, prepared.key).await?;
    let row = decode_optional_row(
        dependency,
        &prepared.encoded_handle,
        value,
        &mut workspace.budget,
        &mut workspace.usage,
    )?;
    Ok(PrimaryPointRead {
        row,
        usage: workspace.usage(),
        binding: workspace.binding(start_ts),
    })
}

/// Reads one bounded scalar-IN, tuple-IN, or StockLevel batch on one snapshot.
pub(crate) async fn primary_batch_get(
    context: &mut TpccTransactionContext,
    transaction: &mut dyn ExecutionTransaction,
    plan: &LocalTpccPlan,
    workspace: &mut PrimaryReadWorkspace,
    dependency_index: usize,
    handles: &[RowHandle],
) -> Result<PrimaryBatchRead> {
    let result = primary_batch_get_inner(
        context,
        transaction,
        plan,
        workspace,
        dependency_index,
        handles,
    )
    .await;
    workspace.finish(result)
}

async fn primary_batch_get_inner(
    context: &mut TpccTransactionContext,
    transaction: &mut dyn ExecutionTransaction,
    plan: &LocalTpccPlan,
    workspace: &mut PrimaryReadWorkspace,
    dependency_index: usize,
    handles: &[RowHandle],
) -> Result<PrimaryBatchRead> {
    let dependency = batch_dependency(plan, dependency_index, handles.len())?;
    workspace.validate_plan(plan)?;
    context.validate_plan(transaction, plan)?;

    workspace.begin_batch(plan, handles.len())?;
    reserve_array::<PreparedKey>(&mut workspace.budget, handles.len())?;
    reserve_array::<u16>(&mut workspace.budget, handles.len())?;
    let mut prepared = Vec::with_capacity(handles.len());
    let mut input_to_unique = vec![0_u16; handles.len()];
    let codec = plan.catalog().data_codec(transaction.group())?;
    for (input_index, handle) in handles.iter().enumerate() {
        let input_index = u16::try_from(input_index).map_err(|_| resource_limit())?;
        let mut key = prepare_key(codec, dependency, handle, &mut workspace.budget)?;
        key.input_index = input_index;
        prepared.push(key);
    }

    prepared.sort_unstable_by(|left, right| left.key.as_encoded().cmp(right.key.as_encoded()));
    let mut unique_index = 0_u16;
    for index in 0..prepared.len() {
        if index != 0 && prepared[index - 1].key.as_encoded() != prepared[index].key.as_encoded() {
            unique_index = unique_index.checked_add(1).ok_or_else(resource_limit)?;
        }
        input_to_unique[usize::from(prepared[index].input_index)] = unique_index;
    }
    prepared.dedup_by(|right, left| right.key.as_encoded() == left.key.as_encoded());

    reserve_array::<Option<DecodedRow>>(&mut workspace.budget, prepared.len())?;
    reserve_array::<Box<[u8]>>(&mut workspace.budget, prepared.len())?;
    let mut unique_rows = Vec::with_capacity(prepared.len());
    let mut unique_encoded_handles = Vec::with_capacity(prepared.len());
    let start_ts = workspace.start_ts(transaction)?;
    for prepared in prepared {
        workspace.record_storage_request(prepared.key_bytes)?;
        let value = get_at_snapshot(transaction, start_ts, prepared.key).await?;
        unique_rows.push(decode_optional_row(
            dependency,
            &prepared.encoded_handle,
            value,
            &mut workspace.budget,
            &mut workspace.usage,
        )?);
        unique_encoded_handles.push(prepared.encoded_handle.into_boxed_slice());
    }
    if unique_rows.len() > usize::from(plan.bounds().maximum_accessed_rows) {
        return Err(resource_limit());
    }

    Ok(PrimaryBatchRead {
        unique_rows: unique_rows.into_boxed_slice(),
        unique_encoded_handles: unique_encoded_handles.into_boxed_slice(),
        input_to_unique: input_to_unique.into_boxed_slice(),
        usage: workspace.usage(),
        binding: workspace.binding(start_ts),
    })
}

fn point_dependency(
    plan: &LocalTpccPlan,
    dependency_index: usize,
) -> Result<&BoundCatalogDependency> {
    if !plan
        .operators()
        .contains(&LocalAccessOperator::PrimaryPointGet)
        || plan.bounds().maximum_accessed_rows == 0
    {
        return Err(Error::RuntimeInvariant);
    }
    plan.dependencies()
        .get(dependency_index)
        .ok_or(Error::RuntimeInvariant)
}

fn batch_dependency(
    plan: &LocalTpccPlan,
    dependency_index: usize,
    input_count: usize,
) -> Result<&BoundCatalogDependency> {
    if !plan
        .operators()
        .contains(&LocalAccessOperator::PrimaryBatchGet)
    {
        return Err(Error::RuntimeInvariant);
    }
    let (expected_dependency, minimum, maximum) = match plan.id() {
        TpccRunStatementId::NewOrderSelectItems(count) => {
            let count = usize::from(count.get());
            (0, count, count)
        }
        TpccRunStatementId::DeliverySelectOrders => (0, DELIVERY_TUPLE_COUNT, DELIVERY_TUPLE_COUNT),
        TpccRunStatementId::StockLevelCountLowStock => (1, 0, MAX_STOCK_LEVEL_BATCH_KEYS),
        _ => return Err(Error::RuntimeInvariant),
    };
    if dependency_index != expected_dependency || input_count < minimum {
        return Err(Error::RuntimeInvariant);
    }
    if input_count > maximum || input_count > usize::from(u16::MAX) {
        return Err(resource_limit());
    }
    plan.dependencies()
        .get(dependency_index)
        .ok_or(Error::RuntimeInvariant)
}

struct PreparedKey {
    key: Key,
    key_bytes: u64,
    encoded_handle: Vec<u8>,
    input_index: u16,
}

fn prepare_key(
    codec: TableGroupKeyCodec,
    dependency: &BoundCatalogDependency,
    handle: &RowHandle,
    budget: &mut WorkspaceBudget,
) -> Result<PreparedKey> {
    let encoded_handle =
        encode_row_handle(&dependency.primary_columns, handle).map_err(map_input_codec_error)?;
    budget.reserve(usize_to_u64(encoded_handle.capacity())?)?;
    let key = codec
        .row_key(
            dependency.table_id,
            dependency.partition_id,
            &encoded_handle,
        )
        .map_err(map_input_codec_error)?;
    validate_prepared_key(codec, dependency, key, encoded_handle, budget)
}

fn validate_prepared_key(
    codec: TableGroupKeyCodec,
    dependency: &BoundCatalogDependency,
    key: Key,
    encoded_handle: Vec<u8>,
    budget: &mut WorkspaceBudget,
) -> Result<PreparedKey> {
    let key_bytes = usize_to_u64(key.len())?;
    budget.reserve(key_bytes)?;

    // `decode_owner` temporarily owns a decoded raw key and payload. Reserve a
    // conservative copy bound before invoking it, then release the scratch.
    let owner_scratch = key_bytes
        .checked_add(usize_to_u64(encoded_handle.len())?)
        .ok_or_else(resource_limit)?;
    budget.reserve(owner_scratch)?;
    let owner = codec.decode_owner(&key);
    if owner.is_err() {
        budget.release(owner_scratch)?;
    }
    let owner = owner.map_err(|_| corrupt_row())?;
    let owner_matches = matches!(
        owner.kind(),
        KeyOwnerKind::Row {
            table_id,
            partition_id,
            encoded_handle: owner_handle,
        } if *table_id == dependency.table_id
            && *partition_id == dependency.partition_id
            && owner_handle == &encoded_handle
    );
    budget.release(owner_scratch)?;
    if !owner_matches {
        return Err(corrupt_row());
    }

    Ok(PreparedKey {
        key,
        key_bytes,
        encoded_handle,
        input_index: 0,
    })
}

async fn get_at_snapshot(
    transaction: &mut dyn ExecutionTransaction,
    start_ts: TimeStamp,
    key: Key,
) -> Result<Option<Vec<u8>>> {
    if transaction.start_ts() != start_ts {
        return Err(Error::LocalTransactionInvariant);
    }
    let value = transaction.get(key).await?;
    if transaction.start_ts() != start_ts {
        return Err(Error::LocalTransactionInvariant);
    }
    Ok(value)
}

fn stable_start_ts(transaction: &dyn ExecutionTransaction) -> Result<TimeStamp> {
    let start_ts = transaction.start_ts();
    if start_ts.is_zero() {
        return Err(Error::LocalTransactionInvariant);
    }
    Ok(start_ts)
}

fn decode_optional_row(
    dependency: &BoundCatalogDependency,
    encoded_handle: &[u8],
    value: Option<Vec<u8>>,
    budget: &mut WorkspaceBudget,
    usage: &mut PrimaryReadUsage,
) -> Result<Option<DecodedRow>> {
    let Some(value) = value else {
        return Ok(None);
    };
    let value_bytes = usize_to_u64(value.len())?;
    usage.returned_bytes = checked_usage_add(usage.returned_bytes, value_bytes, budget.limit())?;
    budget.reserve(value_bytes)?;
    let row = DecodedRow::decode(dependency, encoded_handle, &value)?;
    let decoded_bytes = decoded_row_bytes(&row)?;
    usage.decoded_bytes = checked_usage_add(usage.decoded_bytes, decoded_bytes, budget.limit())?;
    budget.reserve(decoded_bytes)?;
    budget.release(value_bytes)?;
    Ok(Some(row))
}

fn decoded_row_bytes(row: &DecodedRow) -> Result<u64> {
    let mut bytes = usize_to_u64(size_of::<DecodedRow>())?;
    bytes = bytes
        .checked_add(datum_slice_heap_bytes(row.values())?)
        .ok_or_else(resource_limit)?;
    if let RowHandle::Clustered(values) = row.handle() {
        bytes = bytes
            .checked_add(usize_to_u64(
                values
                    .capacity()
                    .checked_mul(size_of::<Datum>())
                    .ok_or_else(resource_limit)?,
            )?)
            .ok_or_else(resource_limit)?;
        bytes = bytes
            .checked_add(datum_payload_bytes(values)?)
            .ok_or_else(resource_limit)?;
    }
    Ok(bytes)
}

fn datum_slice_heap_bytes(values: &[Datum]) -> Result<u64> {
    usize_to_u64(size_of_val(values))?
        .checked_add(datum_payload_bytes(values)?)
        .ok_or_else(resource_limit)
}

fn datum_payload_bytes(values: &[Datum]) -> Result<u64> {
    values.iter().try_fold(0_u64, |bytes, value| {
        let payload = match value {
            Datum::Bytes(value) => usize_to_u64(value.capacity())?,
            Datum::Null | Datum::Int(_) | Datum::Decimal(_) | Datum::DateTime(_) => 0,
        };
        bytes.checked_add(payload).ok_or_else(resource_limit)
    })
}

fn reserve_array<T>(budget: &mut WorkspaceBudget, len: usize) -> Result<()> {
    let bytes = len.checked_mul(size_of::<T>()).ok_or_else(resource_limit)?;
    budget.reserve(usize_to_u64(bytes)?)
}

fn checked_usage_add(current: u64, added: u64, limit: u64) -> Result<u64> {
    let total = current.checked_add(added).ok_or_else(resource_limit)?;
    if total > limit {
        return Err(resource_limit());
    }
    Ok(total)
}

fn usize_to_u64(value: usize) -> Result<u64> {
    u64::try_from(value).map_err(|_| resource_limit())
}

fn allocate_workspace_id() -> Result<u64> {
    NEXT_WORKSPACE_ID
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
            current.checked_add(1)
        })
        .map_err(|_| resource_limit())
}

struct WorkspaceBudget {
    limit: u64,
    retained: u64,
    peak: u64,
}

impl WorkspaceBudget {
    fn new(limit: u64) -> Result<Self> {
        if limit == 0 {
            return Err(Error::RuntimeInvariant);
        }
        Ok(Self {
            limit,
            retained: 0,
            peak: 0,
        })
    }

    fn reserve(&mut self, bytes: u64) -> Result<()> {
        let retained = self
            .retained
            .checked_add(bytes)
            .ok_or_else(resource_limit)?;
        if retained > self.limit {
            return Err(resource_limit());
        }
        self.retained = retained;
        self.peak = self.peak.max(self.retained);
        Ok(())
    }

    fn release(&mut self, bytes: u64) -> Result<()> {
        self.retained = self
            .retained
            .checked_sub(bytes)
            .ok_or(Error::RuntimeInvariant)?;
        Ok(())
    }

    fn limit(&self) -> u64 {
        self.limit
    }

    fn peak(&self) -> u64 {
        self.peak
    }
}

fn map_input_codec_error(error: table_group_codec::Error) -> Error {
    let kind = match error {
        table_group_codec::Error::EncodedLengthOverflow
        | table_group_codec::Error::KeyTooLong
        | table_group_codec::Error::ValueTooLong => RowErrorKind::ResourceLimit,
        _ => RowErrorKind::InvalidValue,
    };
    Error::Row { kind }
}

fn corrupt_row() -> Error {
    Error::Row {
        kind: RowErrorKind::CorruptValue,
    }
}

fn resource_limit() -> Error {
    Error::Row {
        kind: RowErrorKind::ResourceLimit,
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, sync::Arc};

    use futures::{executor::block_on, future::BoxFuture};
    use tidb_query_datatype::{
        codec::mysql::{Decimal, RoundMode, Time},
        expr::EvalContext,
    };
    use txn_types::{KvPair, TimeStamp};

    use super::*;
    use crate::{
        embedded_sql::{
            catalog::snapshot::CatalogSnapshot,
            executor::CommitEvidence,
            tpcc::{run::inventory::NewOrderLineCount, schema::TPCC_TABLES},
            types::ErrorClass,
        },
        storage::{
            local_txn::{PinnedTableGroup, ScanRequest},
            table_group_codec::{ColumnTypeTag, encode_row_value},
        },
    };

    struct FakeTransaction {
        group: PinnedTableGroup,
        start_ts: TimeStamp,
        values: BTreeMap<Vec<u8>, Vec<u8>>,
        requests: Vec<Vec<u8>>,
        advance_start_ts_after_get: bool,
        fail_get_on_request: Option<usize>,
    }

    impl FakeTransaction {
        fn new(values: BTreeMap<Vec<u8>, Vec<u8>>) -> Self {
            Self {
                group: PinnedTableGroup::for_test(1, 1, 1, 1),
                start_ts: TimeStamp::new(10),
                values,
                requests: Vec::new(),
                advance_start_ts_after_get: false,
                fail_get_on_request: None,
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
            let encoded = key.as_encoded().to_vec();
            self.requests.push(encoded.clone());
            let value = self.values.get(&encoded).cloned();
            if self.fail_get_on_request == Some(self.requests.len()) {
                return Box::pin(futures::future::ready(Err(Error::RuntimeInvariant)));
            }
            if self.advance_start_ts_after_get {
                self.start_ts = self.start_ts.next();
            }
            Box::pin(futures::future::ready(Ok(value)))
        }

        fn scan(&mut self, _request: ScanRequest) -> BoxFuture<'_, Result<Vec<KvPair>>> {
            Box::pin(futures::future::ready(Err(Error::RuntimeInvariant)))
        }

        fn acquire_pessimistic_locks(
            &mut self,
            _request: crate::storage::local_txn::PessimisticLockRequest,
        ) -> BoxFuture<'_, Result<crate::storage::local_txn::PessimisticLockBatchResult>> {
            Box::pin(futures::future::ready(Err(Error::RuntimeInvariant)))
        }

        fn put(&mut self, _key: Key, _value: Vec<u8>) -> Result<()> {
            Err(Error::RuntimeInvariant)
        }

        fn insert(&mut self, _key: Key, _value: Vec<u8>) -> Result<()> {
            Err(Error::RuntimeInvariant)
        }

        fn delete(&mut self, _key: Key) -> Result<()> {
            Err(Error::RuntimeInvariant)
        }

        fn commit(self: Box<Self>) -> BoxFuture<'static, Result<CommitEvidence>> {
            Box::pin(futures::future::ready(Ok(CommitEvidence::ReadOnly)))
        }

        fn rollback(self: Box<Self>) -> BoxFuture<'static, Result<()>> {
            Box::pin(futures::future::ready(Ok(())))
        }
    }

    fn catalog() -> Arc<CatalogSnapshot> {
        CatalogSnapshot::for_test_with_tables(&TPCC_TABLES.iter().collect::<Vec<_>>())
    }

    fn plan(id: TpccRunStatementId) -> LocalTpccPlan {
        LocalTpccPlan::compile(id, catalog()).unwrap()
    }

    fn default_value(column: table_group_codec::ColumnDescriptor) -> Datum {
        match column.column_type().tag() {
            ColumnTypeTag::Int => Datum::Int(1),
            ColumnTypeTag::Decimal => {
                let scale = column.column_type().scale().unwrap();
                Datum::Decimal(
                    Decimal::zero()
                        .round(scale as i8, RoundMode::HalfEven)
                        .unwrap(),
                )
            }
            ColumnTypeTag::DateTime => Datum::DateTime(
                Time::parse_datetime(&mut EvalContext::default(), "2026-07-27 09:00:00", 0, false)
                    .unwrap(),
            ),
            ColumnTypeTag::Char | ColumnTypeTag::VarChar => Datum::Bytes(b"x".to_vec()),
        }
    }

    fn encoded_row(
        plan: &LocalTpccPlan,
        dependency_index: usize,
        handle: &RowHandle,
    ) -> (Vec<u8>, Vec<u8>) {
        let dependency = &plan.dependencies()[dependency_index];
        let RowHandle::Clustered(handle_values) = handle else {
            panic!("test rows use clustered handles");
        };
        let values = dependency
            .row_columns
            .iter()
            .map(|column| {
                dependency
                    .primary_columns
                    .iter()
                    .position(|primary| primary.column_id() == column.column_id())
                    .map(|index| handle_values[index].clone())
                    .unwrap_or_else(|| default_value(*column))
            })
            .collect::<Vec<_>>();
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
        (key.as_encoded().to_vec(), value)
    }

    fn handle(values: &[i64]) -> RowHandle {
        RowHandle::clustered(values.iter().copied().map(Datum::Int).collect()).unwrap()
    }

    #[test]
    fn primary_point_get_returns_missing_and_complete_rows_on_one_snapshot() {
        let plan = plan(TpccRunStatementId::StockLevelSelectDistrict);
        let found_handle = handle(&[1, 2]);
        let (key, value) = encoded_row(&plan, 0, &found_handle);
        let value_bytes = value.len() as u64;
        let mut transaction = FakeTransaction::new(BTreeMap::from([(key, value)]));
        let mut context = TpccTransactionContext::default();
        let mut workspace = PrimaryReadWorkspace::new(&plan).unwrap();

        let found = block_on(primary_point_get(
            &mut context,
            &mut transaction,
            &plan,
            &mut workspace,
            0,
            &found_handle,
        ))
        .unwrap();
        assert_eq!(found.row().unwrap().handle(), &found_handle);
        assert_eq!(found.usage().input_key_count(), 1);
        assert_eq!(found.usage().storage_request_count(), 1);
        assert_eq!(found.usage().returned_bytes(), value_bytes);
        assert!(found.usage().decoded_bytes() > 0);
        assert!(found.usage().request_bytes() > 0);
        assert!(found.usage().workspace_peak_bytes() <= plan.bounds().maximum_workspace_bytes);

        let missing_handle = handle(&[1, 3]);
        let mut workspace = PrimaryReadWorkspace::new(&plan).unwrap();
        let missing = block_on(primary_point_get(
            &mut context,
            &mut transaction,
            &plan,
            &mut workspace,
            0,
            &missing_handle,
        ))
        .unwrap();
        assert!(missing.row().is_none());
        assert_eq!(transaction.requests.len(), 2);
        assert_eq!(missing.usage().input_key_count(), 1);
        assert_eq!(missing.usage().storage_request_count(), 1);
    }

    #[test]
    fn fragmented_point_read_uses_the_transaction_fragment_codec() {
        let catalog = CatalogSnapshot::for_test_with_fragmented_tables(
            &TPCC_TABLES.iter().collect::<Vec<_>>(),
        );
        let plan =
            LocalTpccPlan::compile(TpccRunStatementId::StockLevelSelectDistrict, catalog).unwrap();
        let group = PinnedTableGroup::for_fragment_test(1, 1, 4, 1, 5);
        let handle = handle(&[1, 2]);
        let dependency = &plan.dependencies()[0];
        let encoded_handle = encode_row_handle(&dependency.primary_columns, &handle).unwrap();
        let key = plan
            .catalog()
            .data_codec(&group)
            .unwrap()
            .row_key(
                dependency.table_id,
                dependency.partition_id,
                &encoded_handle,
            )
            .unwrap();
        let (_, value) = encoded_row(&plan, 0, &handle);
        let mut transaction =
            FakeTransaction::new(BTreeMap::from([(key.as_encoded().to_vec(), value)]));
        transaction.group = group;
        let mut context = TpccTransactionContext::default();
        let mut workspace = PrimaryReadWorkspace::new(&plan).unwrap();

        let result = block_on(primary_point_get(
            &mut context,
            &mut transaction,
            &plan,
            &mut workspace,
            0,
            &handle,
        ))
        .unwrap();
        assert_eq!(result.row().unwrap().handle(), &handle);
        assert_eq!(transaction.requests, vec![key.as_encoded().to_vec()]);
    }

    #[test]
    fn point_join_shares_one_statement_workspace_and_rejects_a_third_read() {
        let plan = plan(TpccRunStatementId::NewOrderSelectCustomerWarehouse);
        let customer_handle = handle(&[1, 2, 3]);
        let warehouse_handle = handle(&[1]);
        let mut transaction = FakeTransaction::new(BTreeMap::new());
        let mut context = TpccTransactionContext::default();
        let mut workspace = PrimaryReadWorkspace::new(&plan).unwrap();

        assert!(
            block_on(primary_point_get(
                &mut context,
                &mut transaction,
                &plan,
                &mut workspace,
                0,
                &customer_handle,
            ))
            .unwrap()
            .row()
            .is_none()
        );
        let warehouse = block_on(primary_point_get(
            &mut context,
            &mut transaction,
            &plan,
            &mut workspace,
            1,
            &warehouse_handle,
        ))
        .unwrap();
        assert!(warehouse.row().is_none());
        assert_eq!(warehouse.usage().input_key_count(), 2);
        assert_eq!(warehouse.usage().storage_request_count(), 2);

        assert_eq!(
            block_on(primary_point_get(
                &mut context,
                &mut transaction,
                &plan,
                &mut workspace,
                1,
                &warehouse_handle,
            ))
            .unwrap_err()
            .class(),
            ErrorClass::ResourceLimit
        );
        assert_eq!(transaction.requests.len(), 2);
    }

    #[test]
    fn scalar_in_deduplicates_io_and_preserves_input_mapping() {
        let plan = plan(TpccRunStatementId::NewOrderSelectItems(
            NewOrderLineCount::try_from(5).unwrap(),
        ));
        let handles = [
            handle(&[2]),
            handle(&[1]),
            handle(&[2]),
            handle(&[3]),
            handle(&[1]),
        ];
        let row_one = encoded_row(&plan, 0, &handles[1]);
        let row_three = encoded_row(&plan, 0, &handles[3]);
        let mut transaction = FakeTransaction::new(BTreeMap::from([row_one, row_three]));
        let mut context = TpccTransactionContext::default();
        let mut workspace = PrimaryReadWorkspace::new(&plan).unwrap();

        let rows = block_on(primary_batch_get(
            &mut context,
            &mut transaction,
            &plan,
            &mut workspace,
            0,
            &handles,
        ))
        .unwrap();
        assert_eq!(rows.input_count(), 5);
        assert_eq!(rows.unique_key_count(), 3);
        assert_eq!(rows.unique_rows().count(), 2);
        assert!(rows.row_for_input(0).is_none());
        assert_eq!(rows.row_for_input(1).unwrap().handle(), &handles[1]);
        assert!(rows.row_for_input(2).is_none());
        assert_eq!(rows.row_for_input(3).unwrap().handle(), &handles[3]);
        assert_eq!(rows.row_for_input(4).unwrap().handle(), &handles[4]);
        assert_eq!(transaction.requests.len(), 3);
        assert_eq!(rows.usage().input_key_count(), 5);
        assert_eq!(rows.usage().storage_request_count(), 3);
        assert!(
            transaction
                .requests
                .windows(2)
                .all(|keys| keys[0] < keys[1])
        );
        assert!(rows.usage().workspace_peak_bytes() <= plan.bounds().maximum_workspace_bytes);
    }

    #[test]
    fn tuple_in_reads_exactly_ten_typed_order_handles() {
        let plan = plan(TpccRunStatementId::DeliverySelectOrders);
        let handles = (1..=10)
            .map(|district_id| handle(&[1, district_id, 100 + district_id]))
            .collect::<Vec<_>>();
        let values = handles
            .iter()
            .map(|handle| encoded_row(&plan, 0, handle))
            .collect::<BTreeMap<_, _>>();
        let mut transaction = FakeTransaction::new(values);
        let mut context = TpccTransactionContext::default();
        let mut workspace = PrimaryReadWorkspace::new(&plan).unwrap();

        let rows = block_on(primary_batch_get(
            &mut context,
            &mut transaction,
            &plan,
            &mut workspace,
            0,
            &handles,
        ))
        .unwrap();
        assert_eq!(rows.input_count(), DELIVERY_TUPLE_COUNT);
        assert_eq!(rows.unique_key_count(), DELIVERY_TUPLE_COUNT);
        assert_eq!(rows.unique_rows().count(), DELIVERY_TUPLE_COUNT);
        for (index, handle) in handles.iter().enumerate() {
            assert_eq!(rows.row_for_input(index).unwrap().handle(), handle);
        }
    }

    #[test]
    fn corrupt_cross_owner_and_oversized_rows_fail_closed() {
        let plan = plan(TpccRunStatementId::StockLevelSelectDistrict);
        let row_handle = handle(&[1, 2]);
        let (key, _) = encoded_row(&plan, 0, &row_handle);
        let mut corrupt = FakeTransaction::new(BTreeMap::from([(key.clone(), vec![0xff])]));
        let mut context = TpccTransactionContext::default();
        let mut workspace = PrimaryReadWorkspace::new(&plan).unwrap();
        assert!(matches!(
            block_on(primary_point_get(
                &mut context,
                &mut corrupt,
                &plan,
                &mut workspace,
                0,
                &row_handle
            )),
            Err(Error::Row {
                kind: RowErrorKind::CorruptValue
            })
        ));

        let oversized_bytes = usize::try_from(plan.bounds().maximum_workspace_bytes).unwrap() + 1;
        let mut oversized = FakeTransaction::new(BTreeMap::from([(key, vec![0; oversized_bytes])]));
        let mut context = TpccTransactionContext::default();
        let mut workspace = PrimaryReadWorkspace::new(&plan).unwrap();
        assert_eq!(
            block_on(primary_point_get(
                &mut context,
                &mut oversized,
                &plan,
                &mut workspace,
                0,
                &row_handle
            ))
            .unwrap_err()
            .class(),
            ErrorClass::ResourceLimit
        );

        let dependency = &plan.dependencies()[0];
        let encoded_handle = encode_row_handle(&dependency.primary_columns, &row_handle).unwrap();
        let foreign = TableGroupKeyCodec::new(1, 2)
            .unwrap()
            .row_key(
                dependency.table_id,
                dependency.partition_id,
                &encoded_handle,
            )
            .unwrap();
        let mut budget = WorkspaceBudget::new(plan.bounds().maximum_workspace_bytes).unwrap();
        assert!(matches!(
            validate_prepared_key(
                plan.catalog().codec().unwrap(),
                dependency,
                foreign,
                encoded_handle,
                &mut budget,
            ),
            Err(Error::Row {
                kind: RowErrorKind::CorruptValue
            })
        ));
    }

    #[test]
    fn stock_batch_accepts_300_rejects_301_before_io_and_detects_snapshot_drift() {
        let stock_plan = plan(TpccRunStatementId::StockLevelCountLowStock);
        let maximum = (1..=MAX_STOCK_LEVEL_BATCH_KEYS as i64)
            .map(|item_id| handle(&[1, item_id]))
            .collect::<Vec<_>>();
        let mut maximum_transaction = FakeTransaction::new(BTreeMap::new());
        let mut maximum_context = TpccTransactionContext::default();
        let mut maximum_workspace = PrimaryReadWorkspace::new(&stock_plan).unwrap();
        let maximum_rows = block_on(primary_batch_get(
            &mut maximum_context,
            &mut maximum_transaction,
            &stock_plan,
            &mut maximum_workspace,
            1,
            &maximum,
        ))
        .unwrap();
        assert_eq!(maximum_rows.input_count(), MAX_STOCK_LEVEL_BATCH_KEYS);
        assert_eq!(maximum_rows.unique_key_count(), MAX_STOCK_LEVEL_BATCH_KEYS);
        assert_eq!(maximum_rows.unique_rows().count(), 0);
        assert_eq!(
            maximum_transaction.requests.len(),
            MAX_STOCK_LEVEL_BATCH_KEYS
        );
        assert!(
            maximum_rows.usage().workspace_peak_bytes()
                <= stock_plan.bounds().maximum_workspace_bytes
        );

        let too_many = (1..=301)
            .map(|item_id| handle(&[1, item_id]))
            .collect::<Vec<_>>();
        let mut transaction = FakeTransaction::new(BTreeMap::new());
        let mut context = TpccTransactionContext::default();
        let mut workspace = PrimaryReadWorkspace::new(&stock_plan).unwrap();
        assert_eq!(
            block_on(primary_batch_get(
                &mut context,
                &mut transaction,
                &stock_plan,
                &mut workspace,
                1,
                &too_many,
            ))
            .unwrap_err()
            .class(),
            ErrorClass::ResourceLimit
        );
        assert!(transaction.requests.is_empty());

        let point_plan = plan(TpccRunStatementId::StockLevelSelectDistrict);
        let row_handle = handle(&[1, 2]);
        let (key, value) = encoded_row(&point_plan, 0, &row_handle);
        let mut transaction = FakeTransaction::new(BTreeMap::from([(key, value)]));
        transaction.advance_start_ts_after_get = true;
        let mut context = TpccTransactionContext::default();
        let mut workspace = PrimaryReadWorkspace::new(&point_plan).unwrap();
        assert!(matches!(
            block_on(primary_point_get(
                &mut context,
                &mut transaction,
                &point_plan,
                &mut workspace,
                0,
                &row_handle,
            )),
            Err(Error::LocalTransactionInvariant)
        ));
        assert_eq!(transaction.requests.len(), 1);
    }

    #[test]
    fn failed_read_records_only_issued_io_and_closes_the_workspace() {
        let plan = plan(TpccRunStatementId::DeliverySelectOrders);
        let handles = (1..=DELIVERY_TUPLE_COUNT as i64)
            .map(|district_id| handle(&[1, district_id, 100 + district_id]))
            .collect::<Vec<_>>();
        let mut transaction = FakeTransaction::new(BTreeMap::new());
        transaction.fail_get_on_request = Some(2);
        let mut context = TpccTransactionContext::default();
        let mut workspace = PrimaryReadWorkspace::new(&plan).unwrap();

        assert!(matches!(
            block_on(primary_batch_get(
                &mut context,
                &mut transaction,
                &plan,
                &mut workspace,
                0,
                &handles,
            )),
            Err(Error::RuntimeInvariant)
        ));
        let failed_usage = workspace.usage();
        assert_eq!(failed_usage.input_key_count(), DELIVERY_TUPLE_COUNT);
        assert_eq!(failed_usage.storage_request_count(), 2);
        assert!(failed_usage.request_bytes() > 0);
        assert_eq!(transaction.requests.len(), 2);

        transaction.fail_get_on_request = None;
        assert!(matches!(
            block_on(primary_batch_get(
                &mut context,
                &mut transaction,
                &plan,
                &mut workspace,
                0,
                &handles,
            )),
            Err(Error::RuntimeInvariant)
        ));
        assert_eq!(transaction.requests.len(), 2);
    }

    #[test]
    fn invalid_workspace_or_snapshot_fails_before_storage() {
        let district_plan = plan(TpccRunStatementId::StockLevelSelectDistrict);
        let warehouse_plan = plan(TpccRunStatementId::PaymentSelectWarehouse);
        let mut transaction = FakeTransaction::new(BTreeMap::new());
        let mut context = TpccTransactionContext::default();
        let mut workspace = PrimaryReadWorkspace::new(&district_plan).unwrap();

        assert!(matches!(
            block_on(primary_point_get(
                &mut context,
                &mut transaction,
                &warehouse_plan,
                &mut workspace,
                0,
                &handle(&[1]),
            )),
            Err(Error::RuntimeInvariant)
        ));
        assert!(transaction.requests.is_empty());

        let mut transaction = FakeTransaction::new(BTreeMap::new());
        transaction.start_ts = TimeStamp::zero();
        let mut context = TpccTransactionContext::default();
        let mut workspace = PrimaryReadWorkspace::new(&district_plan).unwrap();
        assert!(matches!(
            block_on(primary_point_get(
                &mut context,
                &mut transaction,
                &district_plan,
                &mut workspace,
                0,
                &handle(&[1, 2]),
            )),
            Err(Error::LocalTransactionInvariant)
        ));
        assert_eq!(workspace.usage().storage_request_count(), 0);
        assert!(transaction.requests.is_empty());

        transaction.start_ts = TimeStamp::new(10);
        assert!(matches!(
            block_on(primary_point_get(
                &mut context,
                &mut transaction,
                &district_plan,
                &mut workspace,
                0,
                &handle(&[1, 2]),
            )),
            Err(Error::RuntimeInvariant)
        ));
        assert!(transaction.requests.is_empty());
    }

    #[test]
    fn workspace_reservation_failure_is_atomic() {
        let mut budget = WorkspaceBudget::new(8).unwrap();
        assert_eq!(
            budget.reserve(9).unwrap_err().class(),
            ErrorClass::ResourceLimit
        );
        assert_eq!(budget.retained, 0);
        assert_eq!(budget.peak(), 0);

        budget.reserve(8).unwrap();
        assert_eq!(budget.retained, 8);
        assert_eq!(budget.peak(), 8);
    }
}
