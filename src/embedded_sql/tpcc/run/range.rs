// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Bounded codec-owned primary range cursors for frozen TPCC run plans.

// The statement coordinator consumes these cursors in later U7 steps.
#![allow(dead_code)]

use std::{
    convert::TryFrom,
    fmt::{self, Debug, Formatter},
    mem::{size_of, size_of_val},
    sync::atomic::{AtomicU64, Ordering},
};

use txn_types::{Key, KvPair, TimeStamp};

use super::{
    inventory::{LocalAccessOperator, MAX_DELIVERY_LOCK_CANDIDATES, TpccRunStatementId},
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
    storage::{
        local_txn::{PinnedTableGroup, ScanRequest},
        table_group_codec::{
            self, Datum, KeyOwnerKind, KeyRange, MAX_RAW_KEY_BYTES, RowHandle, encode_key_datums,
        },
    },
};

const MAX_PAGE_KEYS: usize = 4_096;
const MAX_PAGE_BYTES: u64 = 16 * 1024 * 1024;
const DELIVERY_DISTRICT_COUNT: u16 = 10;
const MAX_ORDER_LINES_PER_ORDER: u16 = 15;
const STOCK_LEVEL_ORDER_COUNT: u16 = 20;
const MAX_STOCK_LEVEL_ORDER_LINES: u16 = STOCK_LEVEL_ORDER_COUNT * MAX_ORDER_LINES_PER_ORDER;
static NEXT_WORKSPACE_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PrimaryRangeDirection {
    Forward,
    Reverse,
}

impl PrimaryRangeDirection {
    fn is_reverse(self) -> bool {
        matches!(self, Self::Reverse)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct PrimaryRangeOptions {
    direction: PrimaryRangeDirection,
    page_keys: usize,
    page_bytes: u64,
    limit: u16,
}

impl PrimaryRangeOptions {
    pub(crate) fn new(
        direction: PrimaryRangeDirection,
        page_keys: usize,
        page_bytes: u64,
        limit: u16,
    ) -> Self {
        Self {
            direction,
            page_keys,
            page_bytes,
            limit,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct PrimaryRangeUsage {
    input_range_count: u16,
    input_row_count: u16,
    accessed_row_count: u16,
    storage_request_count: u16,
    request_bytes: u64,
    returned_bytes: u64,
    decoded_bytes: u64,
    workspace_peak_bytes: u64,
}

impl PrimaryRangeUsage {
    pub(crate) fn input_range_count(self) -> u16 {
        self.input_range_count
    }

    pub(crate) fn input_row_count(self) -> u16 {
        self.input_row_count
    }

    pub(crate) fn accessed_row_count(self) -> u16 {
        self.accessed_row_count
    }

    pub(crate) fn storage_request_count(self) -> u16 {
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

/// Statement-owned accounting shared by every primary range in one plan.
pub(crate) struct PrimaryRangeWorkspace {
    workspace_id: u64,
    plan_id: TpccRunStatementId,
    catalog_identity: CatalogIdentity,
    maximum_accessed_rows: u16,
    budget: WorkspaceBudget,
    start_ts: Option<TimeStamp>,
    usage: PrimaryRangeUsage,
    failed: bool,
}

impl PrimaryRangeWorkspace {
    pub(crate) fn new(plan: &LocalTpccPlan) -> Result<Self> {
        range_contract(plan)?;
        Ok(Self {
            workspace_id: allocate_workspace_id()?,
            plan_id: plan.id(),
            catalog_identity: plan.catalog_identity().clone(),
            maximum_accessed_rows: plan.bounds().maximum_accessed_rows,
            budget: WorkspaceBudget::new(plan.bounds().maximum_workspace_bytes)?,
            start_ts: None,
            usage: PrimaryRangeUsage::default(),
            failed: false,
        })
    }

    pub(crate) fn usage(&self) -> PrimaryRangeUsage {
        let mut usage = self.usage;
        usage.workspace_peak_bytes = self.budget.peak();
        usage
    }

    fn validate_plan(&self, plan: &LocalTpccPlan) -> Result<()> {
        if self.failed
            || self.plan_id != plan.id()
            || &self.catalog_identity != plan.catalog_identity()
            || self.maximum_accessed_rows != plan.bounds().maximum_accessed_rows
            || self.budget.limit() != plan.bounds().maximum_workspace_bytes
        {
            return Err(Error::RuntimeInvariant);
        }
        Ok(())
    }

    fn begin_range(&mut self, plan: &LocalTpccPlan, contract: RangeContract) -> Result<()> {
        self.validate_plan(plan)?;
        let input_range_count = self
            .usage
            .input_range_count
            .checked_add(1)
            .ok_or_else(resource_limit)?;
        let input_row_count = self
            .usage
            .input_row_count
            .checked_add(contract.input_rows_per_range)
            .ok_or_else(resource_limit)?;
        if input_range_count > contract.maximum_ranges
            || input_row_count > plan.bounds().maximum_input_rows
        {
            return Err(resource_limit());
        }
        self.usage.input_range_count = input_range_count;
        self.usage.input_row_count = input_row_count;
        Ok(())
    }

    fn start_ts(&mut self, transaction: &dyn ExecutionTransaction) -> Result<TimeStamp> {
        let current = transaction.start_ts();
        if current.is_zero() {
            return Err(Error::LocalTransactionInvariant);
        }
        match self.start_ts {
            Some(start_ts) if start_ts != current => Err(Error::LocalTransactionInvariant),
            Some(start_ts) => Ok(start_ts),
            None => {
                self.start_ts = Some(current);
                Ok(current)
            }
        }
    }

    fn record_request(&mut self, request_bytes: u64) -> Result<()> {
        let storage_request_count = self
            .usage
            .storage_request_count
            .checked_add(1)
            .ok_or_else(resource_limit)?;
        let request_bytes =
            checked_usage_add(self.usage.request_bytes, request_bytes, self.budget.limit())?;
        self.usage.storage_request_count = storage_request_count;
        self.usage.request_bytes = request_bytes;
        Ok(())
    }

    fn fail<T>(&mut self, error: Error) -> Result<T> {
        self.failed = true;
        Err(error)
    }

    #[cfg(test)]
    fn retained_bytes(&self) -> u64 {
        self.budget.retained()
    }
}

pub(crate) struct PrimaryRangeCursor {
    workspace_id: u64,
    plan_id: TpccRunStatementId,
    catalog_identity: CatalogIdentity,
    dependency_index: usize,
    table_id: u64,
    partition_id: u64,
    range_start: Vec<u8>,
    range_end: Vec<u8>,
    next_start: Key,
    next_end: Key,
    options: PrimaryRangeOptions,
    maximum_total_rows: u16,
    sql_limit: bool,
    returned_rows: u16,
    done: bool,
    failed: bool,
}

impl Debug for PrimaryRangeCursor {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PrimaryRangeCursor")
            .field("plan", &self.plan_id)
            .field("direction", &self.options.direction)
            .field("returned_rows", &self.returned_rows)
            .field("done", &self.done)
            .field("failed", &self.failed)
            .finish()
    }
}

/// Builds one exact clustered-handle prefix cursor through the storage codec.
pub(crate) fn primary_prefix_cursor(
    plan: &LocalTpccPlan,
    group: &PinnedTableGroup,
    workspace: &mut PrimaryRangeWorkspace,
    dependency_index: usize,
    prefix: &[Datum],
    options: PrimaryRangeOptions,
) -> Result<PrimaryRangeCursor> {
    let result = (|| {
        let contract = range_contract(plan)?;
        if contract.shape != RangeShape::Prefix {
            return Err(Error::RuntimeInvariant);
        }
        let dependency = validate_cursor_input(plan, dependency_index, prefix, contract, options)?;
        let encoded_prefix = encode_key_datums(&dependency.primary_columns[..prefix.len()], prefix)
            .map_err(map_input_codec_error)?;
        let range = plan
            .catalog()
            .data_codec(group)?
            .row_handle_prefix_range(
                dependency.table_id,
                dependency.partition_id,
                &encoded_prefix,
            )
            .map_err(map_input_codec_error)?;
        workspace.begin_range(plan, contract)?;
        PrimaryRangeCursor::new(
            workspace.workspace_id,
            plan,
            dependency_index,
            dependency,
            range,
            contract,
            options,
        )
    })();
    if result.is_err() {
        workspace.failed = true;
    }
    result
}

/// Builds the exact StockLevel order window through typed start/end handles.
pub(crate) fn primary_window_cursor(
    plan: &LocalTpccPlan,
    group: &PinnedTableGroup,
    workspace: &mut PrimaryRangeWorkspace,
    dependency_index: usize,
    start: &[Datum],
    end: &[Datum],
    options: PrimaryRangeOptions,
) -> Result<PrimaryRangeCursor> {
    let result = (|| {
        let contract = range_contract(plan)?;
        if contract.shape != RangeShape::Window {
            return Err(Error::RuntimeInvariant);
        }
        let dependency = validate_cursor_input(plan, dependency_index, start, contract, options)?;
        validate_window(start, end, contract.prefix_columns)?;
        let columns = &dependency.primary_columns[..start.len()];
        let encoded_start = encode_key_datums(columns, start).map_err(map_input_codec_error)?;
        let encoded_end = encode_key_datums(columns, end).map_err(map_input_codec_error)?;
        let range = plan
            .catalog()
            .data_codec(group)?
            .row_handle_range(
                dependency.table_id,
                dependency.partition_id,
                &encoded_start,
                &encoded_end,
            )
            .map_err(map_input_codec_error)?;
        workspace.begin_range(plan, contract)?;
        PrimaryRangeCursor::new(
            workspace.workspace_id,
            plan,
            dependency_index,
            dependency,
            range,
            contract,
            options,
        )
    })();
    if result.is_err() {
        workspace.failed = true;
    }
    result
}

impl PrimaryRangeCursor {
    fn new(
        workspace_id: u64,
        plan: &LocalTpccPlan,
        dependency_index: usize,
        dependency: &BoundCatalogDependency,
        range: KeyRange,
        contract: RangeContract,
        options: PrimaryRangeOptions,
    ) -> Result<Self> {
        let (next_start, next_end) = range.into_bounds();
        let range_start = next_start.to_raw().map_err(|_| Error::RuntimeInvariant)?;
        let range_end = next_end.to_raw().map_err(|_| Error::RuntimeInvariant)?;
        if range_start >= range_end {
            return Err(Error::RuntimeInvariant);
        }
        Ok(Self {
            workspace_id,
            plan_id: plan.id(),
            catalog_identity: plan.catalog_identity().clone(),
            dependency_index,
            table_id: dependency.table_id,
            partition_id: dependency.partition_id,
            range_start,
            range_end,
            next_start,
            next_end,
            options,
            maximum_total_rows: contract.maximum_total_rows,
            sql_limit: contract.sql_limit,
            returned_rows: 0,
            done: false,
            failed: false,
        })
    }

    pub(crate) async fn next_page<'workspace>(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        workspace: &'workspace mut PrimaryRangeWorkspace,
    ) -> Result<Option<PrimaryRangePage<'workspace>>> {
        let result = self
            .next_page_inner(context, transaction, plan, workspace)
            .await;
        match result {
            Ok(Some(page)) => Ok(Some(PrimaryRangePage {
                rows: page.rows,
                retained_bytes: page.retained_bytes,
                workspace,
            })),
            Ok(None) => Ok(None),
            Err(error) => {
                self.failed = true;
                workspace.fail(error)
            }
        }
    }

    async fn next_page_inner(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        workspace: &mut PrimaryRangeWorkspace,
    ) -> Result<Option<PageData>> {
        let dependency = self.validate(plan, workspace)?;
        context.validate_plan(transaction, plan)?;
        if self.done {
            return Ok(None);
        }

        let remaining = self
            .options
            .limit
            .checked_sub(self.returned_rows)
            .ok_or(Error::RuntimeInvariant)?;
        let probe = remaining == 0;
        if probe && self.sql_limit {
            self.done = true;
            return Ok(None);
        }
        let requested_limit = if probe {
            1
        } else {
            let detectable = if self.sql_limit {
                remaining
            } else {
                remaining.saturating_add(1)
            };
            self.options.page_keys.min(usize::from(detectable))
        };
        if requested_limit == 0 {
            return Err(Error::RuntimeInvariant);
        }

        let request_start = self.next_start.to_raw().map_err(|_| corrupt_row())?;
        let request_end = self.next_end.to_raw().map_err(|_| corrupt_row())?;
        let start_ts = workspace.start_ts(transaction)?;
        let request_bytes = usize_to_u64(self.next_start.len())?
            .checked_add(usize_to_u64(self.next_end.len())?)
            .ok_or_else(resource_limit)?;
        workspace.budget.reserve(request_bytes)?;
        workspace.record_request(request_bytes)?;
        let scan = transaction
            .scan(ScanRequest {
                start_key: self.next_start.clone(),
                end_key: self.next_end.clone(),
                limit: requested_limit,
                reverse: self.options.direction.is_reverse(),
            })
            .await;
        workspace.budget.release(request_bytes)?;
        let rows = scan?;
        if transaction.start_ts() != start_ts {
            return Err(Error::LocalTransactionInvariant);
        }
        if rows.len() > requested_limit {
            return Err(resource_limit());
        }
        if rows.is_empty() {
            self.done = true;
            return Ok(None);
        }

        let row_count = u16::try_from(rows.len()).map_err(|_| resource_limit())?;
        let page_wire_bytes = validate_page_envelope(
            &rows,
            &request_start,
            &request_end,
            &self.range_start,
            &self.range_end,
            self.options,
        )?;
        workspace.usage.returned_bytes = checked_usage_add(
            workspace.usage.returned_bytes,
            page_wire_bytes,
            workspace.budget.limit(),
        )?;
        let raw_container_bytes = usize_to_u64(
            rows.capacity()
                .checked_mul(size_of::<KvPair>())
                .ok_or_else(resource_limit)?,
        )?;
        let raw_page_bytes = raw_page_retained_bytes(&rows, raw_container_bytes)?;
        workspace.budget.reserve(raw_page_bytes)?;
        let mut decoded_rows = Vec::with_capacity(rows.len());
        let decoded_container_bytes = usize_to_u64(
            decoded_rows
                .capacity()
                .checked_mul(size_of::<DecodedRow>())
                .ok_or_else(resource_limit)?,
        )?;
        workspace.budget.reserve(decoded_container_bytes)?;

        let codec = plan.catalog().data_codec(transaction.group())?;
        let mut decoded_heap_bytes = 0_u64;
        let mut previous_key: Option<Vec<u8>> = None;
        for (raw_key, value) in rows {
            let key = Key::from_raw(&raw_key);
            let raw_key_scratch = usize_to_u64(raw_key.len())?
                .checked_mul(2)
                .ok_or_else(resource_limit)?;
            let owner_scratch = usize_to_u64(key.len())?
                .checked_add(raw_key_scratch)
                .ok_or_else(resource_limit)?;
            workspace.budget.reserve(owner_scratch)?;
            let owner = codec.decode_owner(&key).map_err(|_| corrupt_row())?;
            let encoded_handle = match owner.into_kind() {
                KeyOwnerKind::Row {
                    table_id,
                    partition_id,
                    encoded_handle,
                } if table_id == self.table_id && partition_id == self.partition_id => {
                    encoded_handle
                }
                _ => return Err(corrupt_row()),
            };
            let row = DecodedRow::decode(dependency, &encoded_handle, &value)?;
            let row_heap_bytes = decoded_row_heap_bytes(&row)?;
            workspace.budget.reserve(row_heap_bytes)?;
            decoded_heap_bytes = decoded_heap_bytes
                .checked_add(row_heap_bytes)
                .ok_or_else(resource_limit)?;
            workspace.budget.release(owner_scratch)?;

            workspace.budget.release(usize_to_u64(value.capacity())?)?;
            if let Some(previous) = previous_key.replace(raw_key) {
                workspace
                    .budget
                    .release(usize_to_u64(previous.capacity())?)?;
            }
            decoded_rows.push(row);
        }
        let last_key = previous_key.ok_or(Error::RuntimeInvariant)?;
        workspace
            .budget
            .release(usize_to_u64(last_key.capacity())?)?;
        workspace.budget.release(raw_container_bytes)?;

        let next_returned_rows = self
            .returned_rows
            .checked_add(row_count)
            .ok_or_else(resource_limit)?;
        let next_accessed_rows = workspace
            .usage
            .accessed_row_count
            .checked_add(row_count)
            .ok_or_else(resource_limit)?;
        if next_returned_rows > self.options.limit
            || next_accessed_rows > self.maximum_total_rows
            || next_accessed_rows > workspace.maximum_accessed_rows
        {
            return Err(resource_limit());
        }

        let retained_bytes = decoded_container_bytes
            .checked_add(decoded_heap_bytes)
            .ok_or_else(resource_limit)?;
        workspace.usage.decoded_bytes = checked_usage_add(
            workspace.usage.decoded_bytes,
            retained_bytes,
            workspace.budget.limit(),
        )?;
        workspace.usage.accessed_row_count = next_accessed_rows;
        self.returned_rows = next_returned_rows;
        self.advance(last_key, usize::from(row_count) < requested_limit)?;

        Ok(Some(PageData {
            rows: decoded_rows,
            retained_bytes,
        }))
    }

    fn validate<'plan>(
        &self,
        plan: &'plan LocalTpccPlan,
        workspace: &PrimaryRangeWorkspace,
    ) -> Result<&'plan BoundCatalogDependency> {
        workspace.validate_plan(plan)?;
        if self.failed
            || self.workspace_id != workspace.workspace_id
            || self.plan_id != plan.id()
            || &self.catalog_identity != plan.catalog_identity()
            || !plan
                .operators()
                .contains(&LocalAccessOperator::PrimaryPrefixScan)
        {
            return Err(Error::RuntimeInvariant);
        }
        let dependency = plan
            .dependencies()
            .get(self.dependency_index)
            .ok_or(Error::RuntimeInvariant)?;
        if dependency.table_id != self.table_id || dependency.partition_id != self.partition_id {
            return Err(Error::RuntimeInvariant);
        }
        Ok(dependency)
    }

    fn advance(&mut self, last_key: Vec<u8>, short_page: bool) -> Result<()> {
        if self.sql_limit && self.returned_rows == self.options.limit {
            self.done = true;
            return Ok(());
        }
        if short_page {
            self.done = true;
            return Ok(());
        }
        match self.options.direction {
            PrimaryRangeDirection::Forward => {
                let mut continuation = last_key;
                if continuation.len() >= MAX_RAW_KEY_BYTES {
                    return Err(resource_limit());
                }
                continuation.push(0);
                if continuation <= self.range_start
                    || continuation <= self.next_start.to_raw().map_err(|_| corrupt_row())?
                {
                    return Err(corrupt_row());
                }
                if continuation >= self.range_end {
                    self.done = true;
                } else {
                    self.next_start = Key::from_raw(&continuation);
                }
            }
            PrimaryRangeDirection::Reverse => {
                if last_key <= self.range_start
                    || last_key >= self.next_end.to_raw().map_err(|_| corrupt_row())?
                {
                    return Err(corrupt_row());
                }
                self.next_end = Key::from_raw(&last_key);
            }
        }
        Ok(())
    }
}

pub(crate) struct PrimaryRangePage<'workspace> {
    rows: Vec<DecodedRow>,
    retained_bytes: u64,
    workspace: &'workspace mut PrimaryRangeWorkspace,
}

impl PrimaryRangePage<'_> {
    pub(crate) fn rows(&self) -> &[DecodedRow] {
        &self.rows
    }

    pub(crate) fn usage(&self) -> PrimaryRangeUsage {
        self.workspace.usage()
    }

    pub(super) fn workspace_id(&self) -> u64 {
        self.workspace.workspace_id
    }

    pub(super) fn plan_id(&self) -> TpccRunStatementId {
        self.workspace.plan_id
    }

    pub(super) fn catalog_identity(&self) -> &CatalogIdentity {
        &self.workspace.catalog_identity
    }

    pub(super) fn start_ts(&self) -> Option<TimeStamp> {
        self.workspace.start_ts
    }
}

impl Debug for PrimaryRangePage<'_> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PrimaryRangePage")
            .field("row_count", &self.rows.len())
            .field("usage", &self.usage())
            .finish()
    }
}

impl Drop for PrimaryRangePage<'_> {
    fn drop(&mut self) {
        if self.workspace.budget.release(self.retained_bytes).is_err() {
            self.workspace.failed = true;
        }
    }
}

struct PageData {
    rows: Vec<DecodedRow>,
    retained_bytes: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RangeShape {
    Prefix,
    Window,
}

#[derive(Clone, Copy)]
struct RangeContract {
    dependency_index: usize,
    shape: RangeShape,
    prefix_columns: usize,
    maximum_ranges: u16,
    input_rows_per_range: u16,
    maximum_rows_per_range: u16,
    maximum_total_rows: u16,
    required_direction: Option<PrimaryRangeDirection>,
    sql_limit: bool,
}

fn range_contract(plan: &LocalTpccPlan) -> Result<RangeContract> {
    if !plan
        .operators()
        .contains(&LocalAccessOperator::PrimaryPrefixScan)
    {
        return Err(Error::RuntimeInvariant);
    }
    let contract = match plan.id() {
        TpccRunStatementId::OrderStatusSelectOrderLines => RangeContract {
            dependency_index: 0,
            shape: RangeShape::Prefix,
            prefix_columns: 3,
            maximum_ranges: 1,
            input_rows_per_range: 1,
            maximum_rows_per_range: MAX_ORDER_LINES_PER_ORDER,
            maximum_total_rows: MAX_ORDER_LINES_PER_ORDER,
            required_direction: None,
            sql_limit: false,
        },
        TpccRunStatementId::DeliverySelectNewOrderForUpdate => RangeContract {
            dependency_index: 0,
            shape: RangeShape::Prefix,
            prefix_columns: 2,
            maximum_ranges: 1,
            input_rows_per_range: 1,
            maximum_rows_per_range: MAX_DELIVERY_LOCK_CANDIDATES,
            maximum_total_rows: MAX_DELIVERY_LOCK_CANDIDATES,
            required_direction: Some(PrimaryRangeDirection::Forward),
            sql_limit: false,
        },
        TpccRunStatementId::DeliveryUpdateOrderLines
        | TpccRunStatementId::DeliverySumOrderLineAmounts => RangeContract {
            dependency_index: 0,
            shape: RangeShape::Prefix,
            prefix_columns: 3,
            maximum_ranges: DELIVERY_DISTRICT_COUNT,
            input_rows_per_range: 1,
            maximum_rows_per_range: MAX_ORDER_LINES_PER_ORDER,
            maximum_total_rows: DELIVERY_DISTRICT_COUNT * MAX_ORDER_LINES_PER_ORDER,
            required_direction: None,
            sql_limit: false,
        },
        TpccRunStatementId::StockLevelCountLowStock => RangeContract {
            dependency_index: 0,
            shape: RangeShape::Window,
            prefix_columns: 3,
            maximum_ranges: 1,
            input_rows_per_range: STOCK_LEVEL_ORDER_COUNT,
            maximum_rows_per_range: MAX_STOCK_LEVEL_ORDER_LINES,
            maximum_total_rows: MAX_STOCK_LEVEL_ORDER_LINES,
            required_direction: None,
            sql_limit: false,
        },
        _ => return Err(Error::RuntimeInvariant),
    };
    if usize::from(contract.maximum_rows_per_range)
        > usize::from(plan.bounds().maximum_accessed_rows)
        || contract.maximum_total_rows > plan.bounds().maximum_accessed_rows
    {
        return Err(Error::RuntimeInvariant);
    }
    Ok(contract)
}

fn validate_cursor_input<'plan>(
    plan: &'plan LocalTpccPlan,
    dependency_index: usize,
    prefix: &[Datum],
    contract: RangeContract,
    options: PrimaryRangeOptions,
) -> Result<&'plan BoundCatalogDependency> {
    if dependency_index != contract.dependency_index
        || prefix.len() != contract.prefix_columns
        || options.limit != contract.maximum_rows_per_range
        || options.page_keys == 0
        || options.page_keys > MAX_PAGE_KEYS
        || options.page_bytes == 0
        || options.page_bytes > MAX_PAGE_BYTES
        || options.page_bytes > plan.bounds().maximum_workspace_bytes
        || contract
            .required_direction
            .is_some_and(|required| required != options.direction)
        || prefix
            .iter()
            .any(|value| !matches!(value, Datum::Int(value) if *value > 0))
    {
        return Err(invalid_input());
    }
    let detectable_rows = usize::from(options.limit) + usize::from(!contract.sql_limit);
    if options.page_keys > detectable_rows {
        return Err(invalid_input());
    }
    let dependency = plan
        .dependencies()
        .get(dependency_index)
        .ok_or(Error::RuntimeInvariant)?;
    if prefix.len() >= dependency.primary_columns.len() {
        return Err(Error::RuntimeInvariant);
    }
    Ok(dependency)
}

fn validate_window(start: &[Datum], end: &[Datum], expected_columns: usize) -> Result<()> {
    if start.len() != expected_columns
        || end.len() != expected_columns
        || start[..expected_columns - 1] != end[..expected_columns - 1]
    {
        return Err(invalid_input());
    }
    let (Datum::Int(start_order), Datum::Int(end_order)) =
        (&start[expected_columns - 1], &end[expected_columns - 1])
    else {
        return Err(invalid_input());
    };
    if end_order.checked_sub(*start_order) != Some(i64::from(STOCK_LEVEL_ORDER_COUNT)) {
        return Err(invalid_input());
    }
    Ok(())
}

fn validate_page_envelope(
    rows: &[KvPair],
    request_start: &[u8],
    request_end: &[u8],
    range_start: &[u8],
    range_end: &[u8],
    options: PrimaryRangeOptions,
) -> Result<u64> {
    let mut page_bytes = 0_u64;
    let mut previous_key: Option<&[u8]> = None;
    for (raw_key, value) in rows {
        let encoded_key_bytes = tikv_util::codec::bytes::max_encoded_bytes_size(raw_key.len());
        let row_bytes = encoded_key_bytes
            .checked_add(value.len())
            .ok_or_else(resource_limit)?;
        page_bytes = page_bytes
            .checked_add(usize_to_u64(row_bytes)?)
            .ok_or_else(resource_limit)?;
        let ordered = match previous_key {
            Some(previous) => match options.direction {
                PrimaryRangeDirection::Forward => previous < raw_key.as_slice(),
                PrimaryRangeDirection::Reverse => previous > raw_key.as_slice(),
            },
            None => true,
        };
        if page_bytes > options.page_bytes
            || raw_key.as_slice() < request_start
            || raw_key.as_slice() >= request_end
            || raw_key.as_slice() < range_start
            || raw_key.as_slice() >= range_end
            || !ordered
        {
            return Err(if page_bytes > options.page_bytes {
                resource_limit()
            } else {
                corrupt_row()
            });
        }
        previous_key = Some(raw_key);
    }
    Ok(page_bytes)
}

fn raw_page_retained_bytes(rows: &[KvPair], container_bytes: u64) -> Result<u64> {
    rows.iter()
        .try_fold(container_bytes, |bytes, (key, value)| {
            let bytes = bytes
                .checked_add(usize_to_u64(key.capacity())?)
                .ok_or_else(resource_limit)?;
            bytes
                .checked_add(usize_to_u64(value.capacity())?)
                .ok_or_else(resource_limit)
        })
}

fn decoded_row_heap_bytes(row: &DecodedRow) -> Result<u64> {
    let mut bytes = usize_to_u64(size_of_val(row.values()))?;
    bytes = bytes
        .checked_add(datum_payload_bytes(row.values())?)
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

fn datum_payload_bytes(values: &[Datum]) -> Result<u64> {
    values.iter().try_fold(0_u64, |bytes, value| {
        let payload = match value {
            Datum::Bytes(value) => usize_to_u64(value.capacity())?,
            Datum::Null | Datum::Int(_) | Datum::Decimal(_) | Datum::DateTime(_) => 0,
        };
        bytes.checked_add(payload).ok_or_else(resource_limit)
    })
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
        self.peak = self.peak.max(retained);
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

    #[cfg(test)]
    fn retained(&self) -> u64 {
        self.retained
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

fn invalid_input() -> Error {
    Error::Row {
        kind: RowErrorKind::InvalidValue,
    }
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
    use std::{
        collections::{BTreeMap, VecDeque},
        str::FromStr,
        sync::Arc,
    };

    use futures::{executor::block_on, future::BoxFuture};
    use tidb_query_datatype::codec::mysql::Decimal;

    use super::*;
    use crate::{
        embedded_sql::{
            catalog::snapshot::CatalogSnapshot, executor::CommitEvidence,
            tpcc::schema::TPCC_TABLES, types::ErrorClass,
        },
        storage::{
            local_txn::{PessimisticLockBatchResult, PessimisticLockRequest, PinnedTableGroup},
            table_group_codec::{encode_row_handle, encode_row_value},
        },
    };

    struct FakeTransaction {
        group: PinnedTableGroup,
        start_ts: TimeStamp,
        rows: BTreeMap<Vec<u8>, Vec<u8>>,
        scripted_pages: VecDeque<Vec<KvPair>>,
        use_scripted_pages: bool,
        requests: Vec<ScanRequest>,
        advance_start_ts_after_scan: bool,
    }

    impl FakeTransaction {
        fn new(rows: BTreeMap<Vec<u8>, Vec<u8>>) -> Self {
            Self {
                group: PinnedTableGroup::for_test(1, 1, 1, 1),
                start_ts: TimeStamp::new(10),
                rows,
                scripted_pages: VecDeque::new(),
                use_scripted_pages: false,
                requests: Vec::new(),
                advance_start_ts_after_scan: false,
            }
        }

        fn scripted(pages: Vec<Vec<KvPair>>) -> Self {
            let mut transaction = Self::new(BTreeMap::new());
            transaction.scripted_pages = pages.into();
            transaction.use_scripted_pages = true;
            transaction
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
            1
        }

        fn get(&mut self, _key: Key) -> BoxFuture<'_, Result<Option<Vec<u8>>>> {
            Box::pin(futures::future::ready(Err(Error::RuntimeInvariant)))
        }

        fn scan(&mut self, request: ScanRequest) -> BoxFuture<'_, Result<Vec<KvPair>>> {
            let start = request.start_key.to_raw().unwrap();
            let end = request.end_key.to_raw().unwrap();
            let mut page = if self.use_scripted_pages {
                self.scripted_pages.pop_front().unwrap_or_default()
            } else {
                self.rows
                    .range(start..end)
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect::<Vec<_>>()
            };
            if !self.use_scripted_pages {
                if request.reverse {
                    page.reverse();
                }
                page.truncate(request.limit);
            }
            self.requests.push(request);
            if self.advance_start_ts_after_scan {
                self.start_ts = self.start_ts.next();
            }
            Box::pin(futures::future::ready(Ok(page)))
        }

        fn acquire_pessimistic_locks(
            &mut self,
            _request: PessimisticLockRequest,
        ) -> BoxFuture<'_, Result<PessimisticLockBatchResult>> {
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

    fn options(
        direction: PrimaryRangeDirection,
        page_keys: usize,
        limit: u16,
    ) -> PrimaryRangeOptions {
        PrimaryRangeOptions::new(direction, page_keys, 64 * 1024, limit)
    }

    fn order_line(
        plan: &LocalTpccPlan,
        warehouse_id: i64,
        district_id: i64,
        order_id: i64,
        line_number: i64,
    ) -> KvPair {
        let dependency = &plan.dependencies()[0];
        let handle = RowHandle::Clustered(vec![
            Datum::Int(warehouse_id),
            Datum::Int(district_id),
            Datum::Int(order_id),
            Datum::Int(line_number),
        ]);
        let encoded_handle = encode_row_handle(&dependency.primary_columns, &handle).unwrap();
        let values = vec![
            Datum::Int(order_id),
            Datum::Int(district_id),
            Datum::Int(warehouse_id),
            Datum::Int(line_number),
            Datum::Int(1),
            Datum::Int(warehouse_id),
            Datum::Null,
            Datum::Int(5),
            Datum::Decimal(Decimal::from_str("1.00").unwrap()),
            Datum::Bytes(vec![b'x'; 24]),
        ];
        let value =
            encode_row_value(dependency.versions.schema, &dependency.row_columns, &values).unwrap();
        let key = plan
            .catalog()
            .codec()
            .unwrap()
            .row_key(
                dependency.table_id,
                dependency.partition_id,
                &encoded_handle,
            )
            .unwrap()
            .to_raw()
            .unwrap();
        (key, value)
    }

    fn order_lines(plan: &LocalTpccPlan, count: i64) -> BTreeMap<Vec<u8>, Vec<u8>> {
        (1..=count)
            .map(|line_number| order_line(plan, 1, 1, 1, line_number))
            .collect()
    }

    fn drain_lines(
        cursor: &mut PrimaryRangeCursor,
        workspace: &mut PrimaryRangeWorkspace,
        transaction: &mut FakeTransaction,
        plan: &LocalTpccPlan,
    ) -> Result<Vec<i64>> {
        let mut context = TpccTransactionContext::default();
        let mut line_numbers = Vec::new();
        loop {
            let Some(page) =
                block_on(cursor.next_page(&mut context, transaction, plan, workspace))?
            else {
                break;
            };
            for row in page.rows() {
                let Datum::Int(line_number) = &row.values()[3] else {
                    return Err(Error::RuntimeInvariant);
                };
                line_numbers.push(*line_number);
            }
            assert!(page.usage().workspace_peak_bytes() > 0);
            drop(page);
            assert_eq!(workspace.retained_bytes(), 0);
        }
        Ok(line_numbers)
    }

    #[test]
    fn fragmented_primary_cursor_uses_the_transaction_fragment_range() {
        let catalog = CatalogSnapshot::for_test_with_fragmented_tables(
            &TPCC_TABLES.iter().collect::<Vec<_>>(),
        );
        let plan = LocalTpccPlan::compile(TpccRunStatementId::OrderStatusSelectOrderLines, catalog)
            .unwrap();
        let group = PinnedTableGroup::for_fragment_test(1, 1, 4, 1, 5);
        let prefix = [Datum::Int(1), Datum::Int(1), Datum::Int(1)];
        let dependency = &plan.dependencies()[0];
        let encoded_prefix =
            encode_key_datums(&dependency.primary_columns[..prefix.len()], &prefix).unwrap();
        let (expected_start, expected_end) = plan
            .catalog()
            .data_codec(&group)
            .unwrap()
            .row_handle_prefix_range(
                dependency.table_id,
                dependency.partition_id,
                &encoded_prefix,
            )
            .unwrap()
            .into_bounds();
        let mut workspace = PrimaryRangeWorkspace::new(&plan).unwrap();

        let cursor = primary_prefix_cursor(
            &plan,
            &group,
            &mut workspace,
            0,
            &prefix,
            options(PrimaryRangeDirection::Forward, 2, 15),
        )
        .unwrap();
        assert_eq!(cursor.next_start, expected_start);
        assert_eq!(cursor.next_end, expected_end);
    }

    #[test]
    fn forward_and_reverse_pages_make_strict_progress_and_release_workspace() {
        let plan = plan(TpccRunStatementId::OrderStatusSelectOrderLines);
        let rows = order_lines(&plan, 5);

        let mut forward_workspace = PrimaryRangeWorkspace::new(&plan).unwrap();
        let mut forward = primary_prefix_cursor(
            &plan,
            &PinnedTableGroup::for_test(1, 1, 1, 1),
            &mut forward_workspace,
            0,
            &[Datum::Int(1), Datum::Int(1), Datum::Int(1)],
            options(PrimaryRangeDirection::Forward, 2, 15),
        )
        .unwrap();
        let mut forward_transaction = FakeTransaction::new(rows.clone());
        assert_eq!(
            drain_lines(
                &mut forward,
                &mut forward_workspace,
                &mut forward_transaction,
                &plan,
            )
            .unwrap(),
            vec![1, 2, 3, 4, 5]
        );
        assert_eq!(forward_transaction.requests.len(), 3);
        assert!(
            forward_transaction
                .requests
                .iter()
                .all(|request| !request.reverse)
        );

        let mut reverse_workspace = PrimaryRangeWorkspace::new(&plan).unwrap();
        let mut reverse = primary_prefix_cursor(
            &plan,
            &PinnedTableGroup::for_test(1, 1, 1, 1),
            &mut reverse_workspace,
            0,
            &[Datum::Int(1), Datum::Int(1), Datum::Int(1)],
            options(PrimaryRangeDirection::Reverse, 2, 15),
        )
        .unwrap();
        let mut reverse_transaction = FakeTransaction::new(rows);
        assert_eq!(
            drain_lines(
                &mut reverse,
                &mut reverse_workspace,
                &mut reverse_transaction,
                &plan,
            )
            .unwrap(),
            vec![5, 4, 3, 2, 1]
        );
        assert_eq!(reverse_transaction.requests.len(), 3);
        assert!(
            reverse_transaction
                .requests
                .iter()
                .all(|request| request.reverse)
        );
    }

    #[test]
    fn zero_and_maximum_rows_succeed_but_sixteenth_row_fails_closed() {
        let plan = plan(TpccRunStatementId::OrderStatusSelectOrderLines);
        let prefix = [Datum::Int(1), Datum::Int(1), Datum::Int(1)];

        let mut empty_workspace = PrimaryRangeWorkspace::new(&plan).unwrap();
        let mut empty = primary_prefix_cursor(
            &plan,
            &PinnedTableGroup::for_test(1, 1, 1, 1),
            &mut empty_workspace,
            0,
            &prefix,
            options(PrimaryRangeDirection::Forward, 4, 15),
        )
        .unwrap();
        let mut empty_transaction = FakeTransaction::new(BTreeMap::new());
        assert!(
            drain_lines(
                &mut empty,
                &mut empty_workspace,
                &mut empty_transaction,
                &plan,
            )
            .unwrap()
            .is_empty()
        );
        assert_eq!(empty_transaction.requests.len(), 1);

        let mut maximum_workspace = PrimaryRangeWorkspace::new(&plan).unwrap();
        let mut maximum = primary_prefix_cursor(
            &plan,
            &PinnedTableGroup::for_test(1, 1, 1, 1),
            &mut maximum_workspace,
            0,
            &prefix,
            options(PrimaryRangeDirection::Forward, 4, 15),
        )
        .unwrap();
        let mut maximum_transaction = FakeTransaction::new(order_lines(&plan, 15));
        assert_eq!(
            drain_lines(
                &mut maximum,
                &mut maximum_workspace,
                &mut maximum_transaction,
                &plan,
            )
            .unwrap()
            .len(),
            15
        );

        let mut overflow_workspace = PrimaryRangeWorkspace::new(&plan).unwrap();
        let mut overflow = primary_prefix_cursor(
            &plan,
            &PinnedTableGroup::for_test(1, 1, 1, 1),
            &mut overflow_workspace,
            0,
            &prefix,
            options(PrimaryRangeDirection::Forward, 4, 15),
        )
        .unwrap();
        let mut overflow_transaction = FakeTransaction::new(order_lines(&plan, 16));
        assert!(matches!(
            drain_lines(
                &mut overflow,
                &mut overflow_workspace,
                &mut overflow_transaction,
                &plan,
            ),
            Err(Error::Row {
                kind: RowErrorKind::ResourceLimit
            })
        ));
        assert!(matches!(
            primary_prefix_cursor(
                &plan,
                &PinnedTableGroup::for_test(1, 1, 1, 1),
                &mut overflow_workspace,
                0,
                &prefix,
                options(PrimaryRangeDirection::Forward, 4, 15),
            ),
            Err(Error::RuntimeInvariant)
        ));
    }

    #[test]
    fn cursor_rejects_repeated_out_of_range_corrupt_and_oversized_pages() {
        let plan = plan(TpccRunStatementId::OrderStatusSelectOrderLines);
        let prefix = [Datum::Int(1), Datum::Int(1), Datum::Int(1)];
        let first = order_line(&plan, 1, 1, 1, 1);
        let second = order_line(&plan, 1, 1, 1, 2);

        let mut count_workspace = PrimaryRangeWorkspace::new(&plan).unwrap();
        let mut count_cursor = primary_prefix_cursor(
            &plan,
            &PinnedTableGroup::for_test(1, 1, 1, 1),
            &mut count_workspace,
            0,
            &prefix,
            options(PrimaryRangeDirection::Forward, 2, 15),
        )
        .unwrap();
        let mut count_transaction = FakeTransaction::scripted(vec![vec![
            first.clone(),
            second.clone(),
            order_line(&plan, 1, 1, 1, 3),
        ]]);
        let mut context = TpccTransactionContext::default();
        assert_eq!(
            block_on(count_cursor.next_page(
                &mut context,
                &mut count_transaction,
                &plan,
                &mut count_workspace,
            ))
            .unwrap_err()
            .class(),
            ErrorClass::ResourceLimit
        );

        let mut order_workspace = PrimaryRangeWorkspace::new(&plan).unwrap();
        let mut order_cursor = primary_prefix_cursor(
            &plan,
            &PinnedTableGroup::for_test(1, 1, 1, 1),
            &mut order_workspace,
            0,
            &prefix,
            options(PrimaryRangeDirection::Forward, 2, 15),
        )
        .unwrap();
        let mut order_transaction =
            FakeTransaction::scripted(vec![vec![second.clone(), first.clone()]]);
        let mut context = TpccTransactionContext::default();
        assert!(matches!(
            block_on(order_cursor.next_page(
                &mut context,
                &mut order_transaction,
                &plan,
                &mut order_workspace,
            )),
            Err(Error::Row {
                kind: RowErrorKind::CorruptValue
            })
        ));

        let mut repeated_workspace = PrimaryRangeWorkspace::new(&plan).unwrap();
        let mut repeated = primary_prefix_cursor(
            &plan,
            &PinnedTableGroup::for_test(1, 1, 1, 1),
            &mut repeated_workspace,
            0,
            &prefix,
            options(PrimaryRangeDirection::Forward, 2, 15),
        )
        .unwrap();
        let mut repeated_transaction =
            FakeTransaction::scripted(vec![vec![first.clone(), second.clone()], vec![second]]);
        let mut context = TpccTransactionContext::default();
        drop(
            block_on(repeated.next_page(
                &mut context,
                &mut repeated_transaction,
                &plan,
                &mut repeated_workspace,
            ))
            .unwrap()
            .unwrap(),
        );
        assert!(matches!(
            block_on(repeated.next_page(
                &mut context,
                &mut repeated_transaction,
                &plan,
                &mut repeated_workspace,
            )),
            Err(Error::Row {
                kind: RowErrorKind::CorruptValue
            })
        ));

        let mut out_of_range_workspace = PrimaryRangeWorkspace::new(&plan).unwrap();
        let mut out_of_range = primary_prefix_cursor(
            &plan,
            &PinnedTableGroup::for_test(1, 1, 1, 1),
            &mut out_of_range_workspace,
            0,
            &prefix,
            options(PrimaryRangeDirection::Forward, 2, 15),
        )
        .unwrap();
        let mut out_of_range_transaction =
            FakeTransaction::scripted(vec![vec![order_line(&plan, 1, 1, 2, 1)]]);
        let mut context = TpccTransactionContext::default();
        assert!(matches!(
            block_on(out_of_range.next_page(
                &mut context,
                &mut out_of_range_transaction,
                &plan,
                &mut out_of_range_workspace,
            )),
            Err(Error::Row {
                kind: RowErrorKind::CorruptValue
            })
        ));

        let mut corrupt = first;
        corrupt.1.clear();
        let mut corrupt_workspace = PrimaryRangeWorkspace::new(&plan).unwrap();
        let mut corrupt_cursor = primary_prefix_cursor(
            &plan,
            &PinnedTableGroup::for_test(1, 1, 1, 1),
            &mut corrupt_workspace,
            0,
            &prefix,
            options(PrimaryRangeDirection::Forward, 2, 15),
        )
        .unwrap();
        let mut corrupt_transaction = FakeTransaction::scripted(vec![vec![corrupt]]);
        let mut context = TpccTransactionContext::default();
        assert!(matches!(
            block_on(corrupt_cursor.next_page(
                &mut context,
                &mut corrupt_transaction,
                &plan,
                &mut corrupt_workspace,
            )),
            Err(Error::Row {
                kind: RowErrorKind::CorruptValue
            })
        ));

        let mut oversized_workspace = PrimaryRangeWorkspace::new(&plan).unwrap();
        let mut oversized = primary_prefix_cursor(
            &plan,
            &PinnedTableGroup::for_test(1, 1, 1, 1),
            &mut oversized_workspace,
            0,
            &prefix,
            PrimaryRangeOptions::new(PrimaryRangeDirection::Forward, 2, 1, 15),
        )
        .unwrap();
        let mut oversized_transaction =
            FakeTransaction::scripted(vec![vec![order_line(&plan, 1, 1, 1, 1)]]);
        let mut context = TpccTransactionContext::default();
        assert_eq!(
            block_on(oversized.next_page(
                &mut context,
                &mut oversized_transaction,
                &plan,
                &mut oversized_workspace,
            ))
            .unwrap_err()
            .class(),
            ErrorClass::ResourceLimit
        );
    }

    #[test]
    fn plan_direction_prefix_page_and_limit_contracts_fail_before_scan() {
        let delivery = plan(TpccRunStatementId::DeliverySelectNewOrderForUpdate);
        let prefix = [Datum::Int(1), Datum::Int(1)];
        for invalid in [
            PrimaryRangeOptions::new(
                PrimaryRangeDirection::Reverse,
                1,
                1024,
                MAX_DELIVERY_LOCK_CANDIDATES,
            ),
            PrimaryRangeOptions::new(
                PrimaryRangeDirection::Forward,
                0,
                1024,
                MAX_DELIVERY_LOCK_CANDIDATES,
            ),
            PrimaryRangeOptions::new(
                PrimaryRangeDirection::Forward,
                1,
                0,
                MAX_DELIVERY_LOCK_CANDIDATES,
            ),
            PrimaryRangeOptions::new(
                PrimaryRangeDirection::Forward,
                1,
                1024,
                MAX_DELIVERY_LOCK_CANDIDATES - 1,
            ),
        ] {
            let mut workspace = PrimaryRangeWorkspace::new(&delivery).unwrap();
            assert_eq!(
                primary_prefix_cursor(
                    &delivery,
                    &PinnedTableGroup::for_test(1, 1, 1, 1),
                    &mut workspace,
                    0,
                    &prefix,
                    invalid,
                )
                .unwrap_err()
                .class(),
                ErrorClass::InvalidParameter
            );
            assert_eq!(workspace.usage().storage_request_count(), 0);
        }

        let mut workspace = PrimaryRangeWorkspace::new(&delivery).unwrap();
        assert_eq!(
            primary_prefix_cursor(
                &delivery,
                &PinnedTableGroup::for_test(1, 1, 1, 1),
                &mut workspace,
                0,
                &[Datum::Int(1)],
                options(PrimaryRangeDirection::Forward, 1, 1),
            )
            .unwrap_err()
            .class(),
            ErrorClass::InvalidParameter
        );
    }

    #[test]
    fn stock_level_window_is_exactly_twenty_orders_and_charges_all_inputs() {
        let plan = plan(TpccRunStatementId::StockLevelCountLowStock);
        let valid_start = [Datum::Int(1), Datum::Int(1), Datum::Int(101)];
        let valid_end = [Datum::Int(1), Datum::Int(1), Datum::Int(121)];
        let mut workspace = PrimaryRangeWorkspace::new(&plan).unwrap();
        let _cursor = primary_window_cursor(
            &plan,
            &PinnedTableGroup::for_test(1, 1, 1, 1),
            &mut workspace,
            0,
            &valid_start,
            &valid_end,
            options(PrimaryRangeDirection::Forward, 64, 300),
        )
        .unwrap();
        assert_eq!(workspace.usage().input_range_count(), 1);
        assert_eq!(workspace.usage().input_row_count(), 20);

        let mut invalid_workspace = PrimaryRangeWorkspace::new(&plan).unwrap();
        assert_eq!(
            primary_window_cursor(
                &plan,
                &PinnedTableGroup::for_test(1, 1, 1, 1),
                &mut invalid_workspace,
                0,
                &valid_start,
                &[Datum::Int(1), Datum::Int(1), Datum::Int(122)],
                options(PrimaryRangeDirection::Forward, 64, 300),
            )
            .unwrap_err()
            .class(),
            ErrorClass::InvalidParameter
        );
    }

    #[test]
    fn ten_delivery_ranges_share_one_budget_and_start_timestamp_is_immutable() {
        let delivery_plan = plan(TpccRunStatementId::DeliverySumOrderLineAmounts);
        let mut workspace = PrimaryRangeWorkspace::new(&delivery_plan).unwrap();
        for district_id in 1..=10 {
            primary_prefix_cursor(
                &delivery_plan,
                &PinnedTableGroup::for_test(1, 1, 1, 1),
                &mut workspace,
                0,
                &[Datum::Int(1), Datum::Int(district_id), Datum::Int(1)],
                options(PrimaryRangeDirection::Forward, 4, 15),
            )
            .unwrap();
        }
        assert_eq!(workspace.usage().input_range_count(), 10);
        assert_eq!(workspace.usage().input_row_count(), 10);
        assert_eq!(
            primary_prefix_cursor(
                &delivery_plan,
                &PinnedTableGroup::for_test(1, 1, 1, 1),
                &mut workspace,
                0,
                &[Datum::Int(1), Datum::Int(1), Datum::Int(2)],
                options(PrimaryRangeDirection::Forward, 4, 15),
            )
            .unwrap_err()
            .class(),
            ErrorClass::ResourceLimit
        );

        let point_plan = plan(TpccRunStatementId::OrderStatusSelectOrderLines);
        let mut drift_workspace = PrimaryRangeWorkspace::new(&point_plan).unwrap();
        let mut drift = primary_prefix_cursor(
            &point_plan,
            &PinnedTableGroup::for_test(1, 1, 1, 1),
            &mut drift_workspace,
            0,
            &[Datum::Int(1), Datum::Int(1), Datum::Int(1)],
            options(PrimaryRangeDirection::Forward, 2, 15),
        )
        .unwrap();
        let mut drift_transaction = FakeTransaction::new(order_lines(&point_plan, 1));
        drift_transaction.advance_start_ts_after_scan = true;
        let mut context = TpccTransactionContext::default();
        assert!(matches!(
            block_on(drift.next_page(
                &mut context,
                &mut drift_transaction,
                &point_plan,
                &mut drift_workspace,
            )),
            Err(Error::LocalTransactionInvariant)
        ));
        assert!(matches!(
            primary_prefix_cursor(
                &point_plan,
                &PinnedTableGroup::for_test(1, 1, 1, 1),
                &mut drift_workspace,
                0,
                &[Datum::Int(1), Datum::Int(1), Datum::Int(1)],
                options(PrimaryRangeDirection::Forward, 2, 15),
            ),
            Err(Error::RuntimeInvariant)
        ));

        let mut zero_workspace = PrimaryRangeWorkspace::new(&point_plan).unwrap();
        let mut zero_cursor = primary_prefix_cursor(
            &point_plan,
            &PinnedTableGroup::for_test(1, 1, 1, 1),
            &mut zero_workspace,
            0,
            &[Datum::Int(1), Datum::Int(1), Datum::Int(1)],
            options(PrimaryRangeDirection::Forward, 2, 15),
        )
        .unwrap();
        let mut zero_transaction = FakeTransaction::new(order_lines(&point_plan, 1));
        zero_transaction.start_ts = TimeStamp::zero();
        let mut context = TpccTransactionContext::default();
        assert!(matches!(
            block_on(zero_cursor.next_page(
                &mut context,
                &mut zero_transaction,
                &point_plan,
                &mut zero_workspace,
            )),
            Err(Error::LocalTransactionInvariant)
        ));
        assert_eq!(zero_transaction.requests.len(), 0);
        assert_eq!(zero_workspace.usage().storage_request_count(), 0);

        let mut bound_workspace = PrimaryRangeWorkspace::new(&point_plan).unwrap();
        let mut foreign_workspace = PrimaryRangeWorkspace::new(&point_plan).unwrap();
        let mut bound_cursor = primary_prefix_cursor(
            &point_plan,
            &PinnedTableGroup::for_test(1, 1, 1, 1),
            &mut bound_workspace,
            0,
            &[Datum::Int(1), Datum::Int(1), Datum::Int(1)],
            options(PrimaryRangeDirection::Forward, 2, 15),
        )
        .unwrap();
        let mut transaction = FakeTransaction::new(BTreeMap::new());
        let mut context = TpccTransactionContext::default();
        assert!(matches!(
            block_on(bound_cursor.next_page(
                &mut context,
                &mut transaction,
                &point_plan,
                &mut foreign_workspace,
            )),
            Err(Error::RuntimeInvariant)
        ));
        assert_eq!(transaction.requests.len(), 0);
        assert!(matches!(
            block_on(bound_cursor.next_page(
                &mut context,
                &mut transaction,
                &point_plan,
                &mut bound_workspace,
            )),
            Err(Error::RuntimeInvariant)
        ));
    }
}
