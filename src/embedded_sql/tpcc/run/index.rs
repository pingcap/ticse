// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Bounded ordered secondary-index cursors for frozen TPCC run plans.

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
    inventory::{LocalAccessOperator, TpccIndex, TpccRunStatementId},
    plan::{BoundCatalogDependency, BoundSecondaryIndex, LocalTpccPlan},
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
            self, ColumnDescriptor, Datum, KeyOwnerKind, KeyRange, MAX_RAW_KEY_BYTES, RowHandle,
            decode_index_value, decode_secondary_index_suffix, encode_key_datums,
            encode_row_handle,
        },
    },
};

const MAX_PAGE_KEYS: usize = 4_096;
const MAX_PAGE_BYTES: u64 = 16 * 1024 * 1024;
const MAX_CUSTOMERS_PER_DISTRICT: u16 = 3_000;
static NEXT_WORKSPACE_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SecondaryIndexDirection {
    Forward,
    Reverse,
}

impl SecondaryIndexDirection {
    fn is_reverse(self) -> bool {
        matches!(self, Self::Reverse)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct SecondaryIndexOptions {
    direction: SecondaryIndexDirection,
    page_keys: usize,
    page_bytes: u64,
    limit: u16,
}

impl SecondaryIndexOptions {
    pub(crate) fn new(
        direction: SecondaryIndexDirection,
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
pub(crate) struct SecondaryIndexUsage {
    input_range_count: u16,
    input_row_count: u16,
    accessed_entry_count: u16,
    row_lookup_count: u16,
    storage_request_count: u16,
    request_bytes: u64,
    returned_bytes: u64,
    decoded_bytes: u64,
    workspace_peak_bytes: u64,
}

impl SecondaryIndexUsage {
    pub(crate) fn input_range_count(self) -> u16 {
        self.input_range_count
    }

    pub(crate) fn input_row_count(self) -> u16 {
        self.input_row_count
    }

    pub(crate) fn accessed_entry_count(self) -> u16 {
        self.accessed_entry_count
    }

    pub(crate) fn row_lookup_count(self) -> u16 {
        self.row_lookup_count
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

/// Statement-owned accounting shared by one ordered secondary-index cursor.
pub(crate) struct SecondaryIndexWorkspace {
    workspace_id: u64,
    plan_id: TpccRunStatementId,
    catalog_identity: CatalogIdentity,
    maximum_accessed_rows: u16,
    budget: WorkspaceBudget,
    start_ts: Option<TimeStamp>,
    usage: SecondaryIndexUsage,
    failed: bool,
}

impl SecondaryIndexWorkspace {
    pub(crate) fn new(plan: &LocalTpccPlan) -> Result<Self> {
        index_contract(plan)?;
        Ok(Self {
            workspace_id: allocate_workspace_id()?,
            plan_id: plan.id(),
            catalog_identity: plan.catalog_identity().clone(),
            maximum_accessed_rows: plan.bounds().maximum_accessed_rows,
            budget: WorkspaceBudget::new(plan.bounds().maximum_workspace_bytes)?,
            start_ts: None,
            usage: SecondaryIndexUsage::default(),
            failed: false,
        })
    }

    pub(crate) fn usage(&self) -> SecondaryIndexUsage {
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

    fn begin_cursor(&mut self, plan: &LocalTpccPlan) -> Result<()> {
        self.validate_plan(plan)?;
        let input_range_count = self
            .usage
            .input_range_count
            .checked_add(1)
            .ok_or_else(resource_limit)?;
        let input_row_count = self
            .usage
            .input_row_count
            .checked_add(1)
            .ok_or_else(resource_limit)?;
        if input_range_count > 1 || input_row_count > plan.bounds().maximum_input_rows {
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

    fn record_returned(&mut self, returned_bytes: u64) -> Result<()> {
        self.usage.returned_bytes = checked_usage_add(
            self.usage.returned_bytes,
            returned_bytes,
            self.budget.limit(),
        )?;
        Ok(())
    }

    fn record_row_lookup(&mut self) -> Result<()> {
        self.usage.row_lookup_count = self
            .usage
            .row_lookup_count
            .checked_add(1)
            .ok_or_else(resource_limit)?;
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

pub(crate) struct SecondaryIndexCursor {
    workspace_id: u64,
    plan_id: TpccRunStatementId,
    catalog_identity: CatalogIdentity,
    dependency_index: usize,
    index: TpccIndex,
    table_id: u64,
    partition_id: u64,
    index_id: u64,
    index_columns: Box<[ColumnDescriptor]>,
    prefix: Box<[Datum]>,
    range_start: Vec<u8>,
    range_end: Vec<u8>,
    next_start: Key,
    next_end: Key,
    options: SecondaryIndexOptions,
    maximum_total_rows: u16,
    sql_limit: bool,
    row_lookup: bool,
    returned_entries: u16,
    done: bool,
    failed: bool,
}

impl Debug for SecondaryIndexCursor {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SecondaryIndexCursor")
            .field("plan", &self.plan_id)
            .field("direction", &self.options.direction)
            .field("returned_entries", &self.returned_entries)
            .field("row_lookup", &self.row_lookup)
            .field("done", &self.done)
            .field("failed", &self.failed)
            .finish()
    }
}

/// Builds one exact secondary-index value-prefix cursor through the codec.
pub(crate) fn secondary_index_prefix_cursor(
    plan: &LocalTpccPlan,
    group: &PinnedTableGroup,
    workspace: &mut SecondaryIndexWorkspace,
    dependency_index: usize,
    prefix: &[Datum],
    options: SecondaryIndexOptions,
) -> Result<SecondaryIndexCursor> {
    let result = (|| {
        let contract = index_contract(plan)?;
        let (dependency, index, index_columns) =
            validate_cursor_input(plan, dependency_index, prefix, contract, options)?;
        let encoded_prefix = encode_key_datums(&index_columns[..prefix.len()], prefix)
            .map_err(map_input_codec_error)?;
        let range = plan
            .catalog()
            .data_codec(group)?
            .secondary_index_value_prefix_range(
                dependency.table_id,
                dependency.partition_id,
                index.object_id,
                &encoded_prefix,
            )
            .map_err(map_input_codec_error)?;
        workspace.begin_cursor(plan)?;
        SecondaryIndexCursor::new(
            workspace.workspace_id,
            plan,
            dependency_index,
            dependency,
            index,
            index_columns,
            prefix,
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

impl SecondaryIndexCursor {
    #[allow(clippy::too_many_arguments)]
    fn new(
        workspace_id: u64,
        plan: &LocalTpccPlan,
        dependency_index: usize,
        dependency: &BoundCatalogDependency,
        index: &BoundSecondaryIndex,
        index_columns: Vec<ColumnDescriptor>,
        prefix: &[Datum],
        range: KeyRange,
        contract: IndexContract,
        options: SecondaryIndexOptions,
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
            index: index.index,
            table_id: dependency.table_id,
            partition_id: dependency.partition_id,
            index_id: index.object_id,
            index_columns: index_columns.into_boxed_slice(),
            prefix: prefix.to_vec().into_boxed_slice(),
            range_start,
            range_end,
            next_start,
            next_end,
            options,
            maximum_total_rows: contract.maximum_rows,
            sql_limit: contract.sql_limit,
            row_lookup: contract.row_lookup,
            returned_entries: 0,
            done: false,
            failed: false,
        })
    }

    pub(crate) async fn next_page<'workspace>(
        &mut self,
        context: &mut TpccTransactionContext,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        workspace: &'workspace mut SecondaryIndexWorkspace,
    ) -> Result<Option<SecondaryIndexPage<'workspace>>> {
        let result = self
            .next_page_inner(context, transaction, plan, workspace)
            .await;
        match result {
            Ok(Some(page)) => Ok(Some(SecondaryIndexPage {
                entries: page.entries,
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
        workspace: &mut SecondaryIndexWorkspace,
    ) -> Result<Option<PageData>> {
        let (dependency, index) = self.validate(plan, workspace)?;
        let index_columns = self.index_columns.as_ref();
        context.validate_plan(transaction, plan)?;
        if self.done {
            return Ok(None);
        }

        let remaining = self
            .options
            .limit
            .checked_sub(self.returned_entries)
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

        let entry_count = u16::try_from(rows.len()).map_err(|_| resource_limit())?;
        let page_wire_bytes = validate_page_envelope(
            &rows,
            &request_start,
            &request_end,
            &self.range_start,
            &self.range_end,
            self.options,
        )?;
        workspace.record_returned(page_wire_bytes)?;
        let next_returned_entries = self
            .returned_entries
            .checked_add(entry_count)
            .ok_or_else(resource_limit)?;
        let next_accessed_entries = workspace
            .usage
            .accessed_entry_count
            .checked_add(entry_count)
            .ok_or_else(resource_limit)?;
        if next_returned_entries > self.options.limit
            || next_accessed_entries > self.maximum_total_rows
            || next_accessed_entries > workspace.maximum_accessed_rows
        {
            return Err(resource_limit());
        }
        let raw_container_bytes = usize_to_u64(
            rows.capacity()
                .checked_mul(size_of::<KvPair>())
                .ok_or_else(resource_limit)?,
        )?;
        let raw_page_bytes = raw_page_retained_bytes(&rows, raw_container_bytes)?;
        workspace.budget.reserve(raw_page_bytes)?;
        let mut entries = Vec::with_capacity(rows.len());
        let entry_container_bytes = usize_to_u64(
            entries
                .capacity()
                .checked_mul(size_of::<SecondaryIndexEntry>())
                .ok_or_else(resource_limit)?,
        )?;
        workspace.budget.reserve(entry_container_bytes)?;

        let codec = plan.catalog().data_codec(transaction.group())?;
        let mut entry_heap_bytes = 0_u64;
        let mut last_key = None;
        for (raw_key, index_value) in rows {
            let key = Key::from_raw(&raw_key);
            let raw_key_scratch = usize_to_u64(raw_key.len())?
                .checked_mul(2)
                .ok_or_else(resource_limit)?;
            let owner_scratch = usize_to_u64(key.len())?
                .checked_add(raw_key_scratch)
                .ok_or_else(resource_limit)?;
            workspace.budget.reserve(owner_scratch)?;
            let owner = codec.decode_owner(&key).map_err(|_| corrupt_row())?;
            let encoded_suffix = match owner.into_kind() {
                KeyOwnerKind::SecondaryIndex {
                    table_id,
                    partition_id,
                    index_id,
                    encoded_values_and_handle,
                } if table_id == self.table_id
                    && partition_id == self.partition_id
                    && index_id == self.index_id =>
                {
                    encoded_values_and_handle
                }
                _ => return Err(corrupt_row()),
            };
            decode_index_value(&index_value).map_err(|_| corrupt_row())?;
            let (index_values, handle) = decode_secondary_index_suffix(
                index_columns,
                &dependency.primary_columns,
                false,
                &encoded_suffix,
            )
            .map_err(|_| corrupt_row())?;
            if !index_values.starts_with(&self.prefix)
                || !index_handle_matches(dependency, index, &index_values, &handle)
            {
                return Err(corrupt_row());
            }
            workspace.budget.release(owner_scratch)?;

            let (row, row_heap_bytes) = if self.row_lookup {
                let (row, retained_bytes) = load_index_row(
                    transaction,
                    codec,
                    dependency,
                    index,
                    index_columns,
                    &index_values,
                    &handle,
                    start_ts,
                    workspace,
                )
                .await?;
                (Some(row), retained_bytes)
            } else {
                (None, 0)
            };
            let entry = SecondaryIndexEntry {
                index_values: index_values.into_boxed_slice(),
                handle,
                row,
            };
            let non_row_heap_bytes = secondary_index_entry_non_row_heap_bytes(&entry)?;
            workspace.budget.reserve(non_row_heap_bytes)?;
            let heap_bytes = non_row_heap_bytes
                .checked_add(row_heap_bytes)
                .ok_or_else(resource_limit)?;
            entry_heap_bytes = entry_heap_bytes
                .checked_add(heap_bytes)
                .ok_or_else(resource_limit)?;
            entries.push(entry);
            last_key = Some(raw_key);
        }
        let last_key = last_key.ok_or(Error::RuntimeInvariant)?;
        let last_key_bytes = usize_to_u64(last_key.capacity())?;
        workspace.budget.release(
            raw_page_bytes
                .checked_sub(last_key_bytes)
                .ok_or(Error::RuntimeInvariant)?,
        )?;

        let retained_bytes = entry_container_bytes
            .checked_add(entry_heap_bytes)
            .ok_or_else(resource_limit)?;
        workspace.usage.decoded_bytes = checked_usage_add(
            workspace.usage.decoded_bytes,
            retained_bytes,
            workspace.budget.limit(),
        )?;
        workspace.usage.accessed_entry_count = next_accessed_entries;
        self.returned_entries = next_returned_entries;
        self.advance(last_key, usize::from(entry_count) < requested_limit)?;
        workspace.budget.release(last_key_bytes)?;

        Ok(Some(PageData {
            entries,
            retained_bytes,
        }))
    }

    fn validate<'plan>(
        &self,
        plan: &'plan LocalTpccPlan,
        workspace: &SecondaryIndexWorkspace,
    ) -> Result<(&'plan BoundCatalogDependency, &'plan BoundSecondaryIndex)> {
        workspace.validate_plan(plan)?;
        if self.failed
            || self.workspace_id != workspace.workspace_id
            || self.plan_id != plan.id()
            || &self.catalog_identity != plan.catalog_identity()
            || !plan
                .operators()
                .contains(&LocalAccessOperator::SecondaryIndexPrefixScan)
        {
            return Err(Error::RuntimeInvariant);
        }
        let dependency = plan
            .dependencies()
            .get(self.dependency_index)
            .ok_or(Error::RuntimeInvariant)?;
        let index = dependency
            .secondary_indexes
            .iter()
            .find(|index| index.index == self.index)
            .ok_or(Error::RuntimeInvariant)?;
        if dependency.table_id != self.table_id
            || dependency.partition_id != self.partition_id
            || index.object_id != self.index_id
            || !index_columns_match(dependency, index, &self.index_columns)
        {
            return Err(Error::RuntimeInvariant);
        }
        Ok((dependency, index))
    }

    fn advance(&mut self, last_key: Vec<u8>, short_page: bool) -> Result<()> {
        if self.sql_limit && self.returned_entries == self.options.limit {
            self.done = true;
            return Ok(());
        }
        if short_page {
            self.done = true;
            return Ok(());
        }
        match self.options.direction {
            SecondaryIndexDirection::Forward => {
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
            SecondaryIndexDirection::Reverse => {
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

pub(crate) struct SecondaryIndexEntry {
    index_values: Box<[Datum]>,
    handle: RowHandle,
    row: Option<DecodedRow>,
}

impl SecondaryIndexEntry {
    pub(crate) fn index_values(&self) -> &[Datum] {
        &self.index_values
    }

    pub(crate) fn handle(&self) -> &RowHandle {
        &self.handle
    }

    pub(crate) fn row(&self) -> Option<&DecodedRow> {
        self.row.as_ref()
    }
}

impl Debug for SecondaryIndexEntry {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SecondaryIndexEntry")
            .field("index_value_count", &self.index_values.len())
            .field("has_row", &self.row.is_some())
            .finish()
    }
}

pub(crate) struct SecondaryIndexPage<'workspace> {
    entries: Vec<SecondaryIndexEntry>,
    retained_bytes: u64,
    workspace: &'workspace mut SecondaryIndexWorkspace,
}

impl SecondaryIndexPage<'_> {
    pub(crate) fn entries(&self) -> &[SecondaryIndexEntry] {
        &self.entries
    }

    pub(crate) fn usage(&self) -> SecondaryIndexUsage {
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

impl Debug for SecondaryIndexPage<'_> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SecondaryIndexPage")
            .field("entry_count", &self.entries.len())
            .field("usage", &self.usage())
            .finish()
    }
}

impl Drop for SecondaryIndexPage<'_> {
    fn drop(&mut self) {
        if self.workspace.budget.release(self.retained_bytes).is_err() {
            self.workspace.failed = true;
        }
    }
}

struct PageData {
    entries: Vec<SecondaryIndexEntry>,
    retained_bytes: u64,
}

#[derive(Clone, Copy)]
struct IndexContract {
    dependency_index: usize,
    index: TpccIndex,
    prefix_columns: usize,
    maximum_rows: u16,
    direction: SecondaryIndexDirection,
    sql_limit: bool,
    row_lookup: bool,
}

fn index_contract(plan: &LocalTpccPlan) -> Result<IndexContract> {
    if !plan
        .operators()
        .contains(&LocalAccessOperator::SecondaryIndexPrefixScan)
    {
        return Err(Error::RuntimeInvariant);
    }
    let contract = match plan.id() {
        TpccRunStatementId::PaymentSelectCustomersByLastName
        | TpccRunStatementId::OrderStatusCountCustomersByLastName => IndexContract {
            dependency_index: 0,
            index: TpccIndex::CustomerByName,
            prefix_columns: 3,
            maximum_rows: MAX_CUSTOMERS_PER_DISTRICT,
            direction: SecondaryIndexDirection::Forward,
            sql_limit: false,
            row_lookup: false,
        },
        TpccRunStatementId::OrderStatusSelectCustomerByLastName => IndexContract {
            dependency_index: 0,
            index: TpccIndex::CustomerByName,
            prefix_columns: 3,
            maximum_rows: MAX_CUSTOMERS_PER_DISTRICT,
            direction: SecondaryIndexDirection::Forward,
            sql_limit: false,
            row_lookup: true,
        },
        TpccRunStatementId::OrderStatusSelectLatestOrder => IndexContract {
            dependency_index: 0,
            index: TpccIndex::OrderByCustomer,
            prefix_columns: 3,
            maximum_rows: 1,
            direction: SecondaryIndexDirection::Reverse,
            sql_limit: true,
            row_lookup: true,
        },
        _ => return Err(Error::RuntimeInvariant),
    };
    if contract.maximum_rows > plan.bounds().maximum_accessed_rows
        || plan.operators().contains(&LocalAccessOperator::RowLookup) != contract.row_lookup
    {
        return Err(Error::RuntimeInvariant);
    }
    Ok(contract)
}

fn validate_cursor_input<'plan>(
    plan: &'plan LocalTpccPlan,
    dependency_index: usize,
    prefix: &[Datum],
    contract: IndexContract,
    options: SecondaryIndexOptions,
) -> Result<(
    &'plan BoundCatalogDependency,
    &'plan BoundSecondaryIndex,
    Vec<ColumnDescriptor>,
)> {
    if dependency_index != contract.dependency_index
        || prefix.len() != contract.prefix_columns
        || options.direction != contract.direction
        || options.limit != contract.maximum_rows
        || options.page_keys == 0
        || options.page_keys > MAX_PAGE_KEYS
        || options.page_bytes == 0
        || options.page_bytes > MAX_PAGE_BYTES
        || options.page_bytes > plan.bounds().maximum_workspace_bytes
    {
        return Err(invalid_input());
    }
    let detectable_rows = usize::from(options.limit) + usize::from(!contract.sql_limit);
    if options.page_keys > detectable_rows {
        return Err(invalid_input());
    }
    match contract.index {
        TpccIndex::CustomerByName => {
            if !matches!(prefix, [Datum::Int(w), Datum::Int(d), Datum::Bytes(last)] if *w > 0 && *d > 0 && !last.is_empty())
            {
                return Err(invalid_input());
            }
        }
        TpccIndex::OrderByCustomer => {
            if prefix
                .iter()
                .any(|value| !matches!(value, Datum::Int(value) if *value > 0))
            {
                return Err(invalid_input());
            }
        }
        _ => return Err(Error::RuntimeInvariant),
    }
    let dependency = plan
        .dependencies()
        .get(dependency_index)
        .ok_or(Error::RuntimeInvariant)?;
    let index = dependency
        .secondary_indexes
        .iter()
        .find(|index| index.index == contract.index)
        .ok_or(Error::RuntimeInvariant)?;
    if index.unique || dependency.secondary_indexes.len() != 1 {
        return Err(Error::RuntimeInvariant);
    }
    let columns = index_columns(dependency, index)?;
    if prefix.len() >= columns.len() {
        return Err(Error::RuntimeInvariant);
    }
    Ok((dependency, index, columns))
}

fn index_columns(
    dependency: &BoundCatalogDependency,
    index: &BoundSecondaryIndex,
) -> Result<Vec<ColumnDescriptor>> {
    index
        .column_ids
        .iter()
        .map(|column_id| {
            dependency
                .row_columns
                .iter()
                .find(|column| column.column_id() == *column_id)
                .copied()
                .ok_or(Error::RuntimeInvariant)
        })
        .collect()
}

fn index_columns_match(
    dependency: &BoundCatalogDependency,
    index: &BoundSecondaryIndex,
    columns: &[ColumnDescriptor],
) -> bool {
    index.column_ids.len() == columns.len()
        && index
            .column_ids
            .iter()
            .zip(columns)
            .all(|(column_id, expected)| {
                dependency
                    .row_columns
                    .iter()
                    .find(|column| column.column_id() == *column_id)
                    == Some(expected)
            })
}

fn index_handle_matches(
    dependency: &BoundCatalogDependency,
    index: &BoundSecondaryIndex,
    index_values: &[Datum],
    handle: &RowHandle,
) -> bool {
    let RowHandle::Clustered(handle_values) = handle else {
        return false;
    };
    dependency.primary_columns.len() == handle_values.len()
        && index.column_ids.len() == index_values.len()
        && dependency.primary_columns.iter().zip(handle_values).all(
            |(primary_column, handle_value)| {
                index
                    .column_ids
                    .iter()
                    .position(|column_id| *column_id == primary_column.column_id())
                    .is_none_or(|offset| index_values.get(offset) == Some(handle_value))
            },
        )
}

#[allow(clippy::too_many_arguments)]
async fn load_index_row(
    transaction: &mut dyn ExecutionTransaction,
    codec: table_group_codec::TableGroupKeyCodec,
    dependency: &BoundCatalogDependency,
    index: &BoundSecondaryIndex,
    index_columns: &[ColumnDescriptor],
    index_values: &[Datum],
    handle: &RowHandle,
    start_ts: TimeStamp,
    workspace: &mut SecondaryIndexWorkspace,
) -> Result<(DecodedRow, u64)> {
    let encoded_handle =
        encode_row_handle(&dependency.primary_columns, handle).map_err(|_| corrupt_row())?;
    let row_key = codec
        .row_key(
            dependency.table_id,
            dependency.partition_id,
            &encoded_handle,
        )
        .map_err(|_| corrupt_row())?;
    let row_raw_key_bytes = row_key.to_raw().map_err(|_| corrupt_row())?.len();
    let raw_key_scratch = usize_to_u64(row_raw_key_bytes)?
        .checked_mul(2)
        .ok_or_else(resource_limit)?;
    let owner_scratch = usize_to_u64(row_key.len())?
        .checked_add(raw_key_scratch)
        .ok_or_else(resource_limit)?;
    workspace.budget.reserve(owner_scratch)?;
    match codec
        .decode_owner(&row_key)
        .map_err(|_| corrupt_row())?
        .into_kind()
    {
        KeyOwnerKind::Row {
            table_id,
            partition_id,
            encoded_handle: actual,
        } if table_id == dependency.table_id
            && partition_id == dependency.partition_id
            && actual == encoded_handle => {}
        _ => return Err(corrupt_row()),
    }
    workspace.budget.release(owner_scratch)?;

    let request_bytes = usize_to_u64(row_key.len())?;
    workspace.budget.reserve(request_bytes)?;
    workspace.record_request(request_bytes)?;
    let value = transaction.get(row_key).await;
    workspace.budget.release(request_bytes)?;
    let value = value?.ok_or_else(corrupt_row)?;
    if transaction.start_ts() != start_ts {
        return Err(Error::LocalTransactionInvariant);
    }
    let returned_bytes = tikv_util::codec::bytes::max_encoded_bytes_size(row_raw_key_bytes)
        .checked_add(value.len())
        .ok_or_else(resource_limit)?;
    workspace.record_returned(usize_to_u64(returned_bytes)?)?;
    let value_bytes = usize_to_u64(value.capacity())?;
    workspace.budget.reserve(value_bytes)?;
    let row = DecodedRow::decode(dependency, &encoded_handle, &value)?;
    validate_index_row(dependency, index, index_columns, index_values, &row)?;
    let retained_bytes = decoded_row_heap_bytes(&row)?;
    workspace.budget.reserve(retained_bytes)?;
    workspace.budget.release(value_bytes)?;
    workspace.record_row_lookup()?;
    Ok((row, retained_bytes))
}

fn validate_index_row(
    dependency: &BoundCatalogDependency,
    index: &BoundSecondaryIndex,
    index_columns: &[ColumnDescriptor],
    index_values: &[Datum],
    row: &DecodedRow,
) -> Result<()> {
    if index.column_ids.len() != index_columns.len()
        || index_values.len() != index_columns.len()
        || index
            .column_ids
            .iter()
            .zip(index_values)
            .any(|(column_id, index_value)| {
                dependency
                    .row_columns
                    .iter()
                    .position(|column| column.column_id() == *column_id)
                    .and_then(|offset| row.values().get(offset))
                    != Some(index_value)
            })
    {
        return Err(corrupt_row());
    }
    Ok(())
}

fn validate_page_envelope(
    rows: &[KvPair],
    request_start: &[u8],
    request_end: &[u8],
    range_start: &[u8],
    range_end: &[u8],
    options: SecondaryIndexOptions,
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
                SecondaryIndexDirection::Forward => previous < raw_key.as_slice(),
                SecondaryIndexDirection::Reverse => previous > raw_key.as_slice(),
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

fn secondary_index_entry_non_row_heap_bytes(entry: &SecondaryIndexEntry) -> Result<u64> {
    let mut bytes = usize_to_u64(size_of_val(entry.index_values()))?;
    bytes = bytes
        .checked_add(datum_payload_bytes(entry.index_values())?)
        .ok_or_else(resource_limit)?;
    bytes = bytes
        .checked_add(row_handle_heap_bytes(entry.handle())?)
        .ok_or_else(resource_limit)?;
    Ok(bytes)
}

fn decoded_row_heap_bytes(row: &DecodedRow) -> Result<u64> {
    let mut bytes = usize_to_u64(size_of_val(row.values()))?;
    bytes = bytes
        .checked_add(datum_payload_bytes(row.values())?)
        .ok_or_else(resource_limit)?;
    bytes = bytes
        .checked_add(row_handle_heap_bytes(row.handle())?)
        .ok_or_else(resource_limit)?;
    Ok(bytes)
}

fn row_handle_heap_bytes(handle: &RowHandle) -> Result<u64> {
    match handle {
        RowHandle::Clustered(values) => usize_to_u64(
            values
                .capacity()
                .checked_mul(size_of::<Datum>())
                .ok_or_else(resource_limit)?,
        )?
        .checked_add(datum_payload_bytes(values)?)
        .ok_or_else(resource_limit),
        RowHandle::HiddenHistory { .. } => Ok(0),
    }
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
    use tidb_query_datatype::{
        codec::mysql::{Decimal, RoundMode, Time},
        expr::EvalContext,
    };

    use super::*;
    use crate::{
        embedded_sql::{
            catalog::snapshot::CatalogSnapshot,
            executor::CommitEvidence,
            tpcc::schema::{TPCC_TABLES, table_schema},
            types::ErrorClass,
        },
        storage::{
            local_txn::{PessimisticLockBatchResult, PessimisticLockRequest, PinnedTableGroup},
            table_group_codec::{
                ColumnTypeTag, encode_index_value, encode_row_value, encode_secondary_index_suffix,
            },
        },
    };

    struct FakeTransaction {
        group: PinnedTableGroup,
        start_ts: TimeStamp,
        index_rows: BTreeMap<Vec<u8>, Vec<u8>>,
        row_values: BTreeMap<Vec<u8>, Vec<u8>>,
        scripted_pages: VecDeque<Vec<KvPair>>,
        use_scripted_pages: bool,
        scan_requests: Vec<ScanRequest>,
        get_requests: Vec<Vec<u8>>,
        advance_start_ts_after_scan: bool,
        advance_start_ts_after_get: bool,
    }

    impl FakeTransaction {
        fn new(
            index_rows: BTreeMap<Vec<u8>, Vec<u8>>,
            row_values: BTreeMap<Vec<u8>, Vec<u8>>,
        ) -> Self {
            Self {
                group: PinnedTableGroup::for_test(1, 1, 1, 1),
                start_ts: TimeStamp::new(10),
                index_rows,
                row_values,
                scripted_pages: VecDeque::new(),
                use_scripted_pages: false,
                scan_requests: Vec::new(),
                get_requests: Vec::new(),
                advance_start_ts_after_scan: false,
                advance_start_ts_after_get: false,
            }
        }

        fn scripted(pages: Vec<Vec<KvPair>>) -> Self {
            let mut transaction = Self::new(BTreeMap::new(), BTreeMap::new());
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

        fn get(&mut self, key: Key) -> BoxFuture<'_, Result<Option<Vec<u8>>>> {
            self.get_requests.push(key.as_encoded().to_vec());
            let value = self.row_values.get(key.as_encoded()).cloned();
            if self.advance_start_ts_after_get {
                self.start_ts = self.start_ts.next();
            }
            Box::pin(futures::future::ready(Ok(value)))
        }

        fn scan(&mut self, request: ScanRequest) -> BoxFuture<'_, Result<Vec<KvPair>>> {
            let start = request.start_key.to_raw().unwrap();
            let end = request.end_key.to_raw().unwrap();
            let mut page = if self.use_scripted_pages {
                self.scripted_pages.pop_front().unwrap_or_default()
            } else {
                self.index_rows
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
            self.scan_requests.push(request);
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
        direction: SecondaryIndexDirection,
        page_keys: usize,
        limit: u16,
    ) -> SecondaryIndexOptions {
        SecondaryIndexOptions::new(direction, page_keys, 64 * 1024, limit)
    }

    fn handle(values: &[i64]) -> RowHandle {
        RowHandle::clustered(values.iter().copied().map(Datum::Int).collect()).unwrap()
    }

    fn bound_index(plan: &LocalTpccPlan) -> &BoundSecondaryIndex {
        plan.dependencies()[0].secondary_indexes.first().unwrap()
    }

    fn index_entry(plan: &LocalTpccPlan, index_values: &[Datum], row_handle: &RowHandle) -> KvPair {
        let dependency = &plan.dependencies()[0];
        let index = bound_index(plan);
        let columns = index_columns(dependency, index).unwrap();
        let suffix = encode_secondary_index_suffix(
            &columns,
            index_values,
            &dependency.primary_columns,
            row_handle,
        )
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
        (key, encode_index_value())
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
            ColumnTypeTag::DateTime => Datum::DateTime(datetime("2026-07-27 16:00:00")),
            ColumnTypeTag::Char | ColumnTypeTag::VarChar => Datum::Bytes(b"x".to_vec()),
        }
    }

    fn encoded_row(
        plan: &LocalTpccPlan,
        index_values: &[Datum],
        row_handle: &RowHandle,
        overrides: &[(&str, Datum)],
    ) -> (Vec<u8>, Vec<u8>) {
        let dependency = &plan.dependencies()[0];
        let index = bound_index(plan);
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
            let offset = dependency
                .row_columns
                .iter()
                .position(|column| column.column_id() == primary.column_id())
                .unwrap();
            values[offset] = value.clone();
        }
        for (column_id, value) in index.column_ids.iter().zip(index_values) {
            let offset = dependency
                .row_columns
                .iter()
                .position(|column| column.column_id() == *column_id)
                .unwrap();
            values[offset] = value.clone();
        }
        for (name, value) in overrides {
            let offset = schema
                .columns
                .iter()
                .position(|column| column.name == *name)
                .unwrap();
            values[offset] = value.clone();
        }
        let encoded_handle = encode_row_handle(&dependency.primary_columns, row_handle).unwrap();
        let row_key = plan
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
        (row_key.as_encoded().to_vec(), value)
    }

    fn customer_values(first: &[u8]) -> Vec<Datum> {
        vec![
            Datum::Int(1),
            Datum::Int(1),
            Datum::Bytes(b"SMITH".to_vec()),
            Datum::Bytes(first.to_vec()),
        ]
    }

    fn customer_entry(plan: &LocalTpccPlan, customer_id: i64, first: &[u8]) -> KvPair {
        index_entry(plan, &customer_values(first), &handle(&[1, 1, customer_id]))
    }

    fn customer_row(
        plan: &LocalTpccPlan,
        customer_id: i64,
        first: &[u8],
        overrides: &[(&str, Datum)],
    ) -> (Vec<u8>, Vec<u8>) {
        encoded_row(
            plan,
            &customer_values(first),
            &handle(&[1, 1, customer_id]),
            overrides,
        )
    }

    fn order_values(customer_id: i64, order_id: i64) -> Vec<Datum> {
        vec![
            Datum::Int(1),
            Datum::Int(1),
            Datum::Int(customer_id),
            Datum::Int(order_id),
        ]
    }

    fn order_entry(plan: &LocalTpccPlan, customer_id: i64, order_id: i64) -> KvPair {
        index_entry(
            plan,
            &order_values(customer_id, order_id),
            &handle(&[1, 1, order_id]),
        )
    }

    fn order_row(plan: &LocalTpccPlan, customer_id: i64, order_id: i64) -> (Vec<u8>, Vec<u8>) {
        encoded_row(
            plan,
            &order_values(customer_id, order_id),
            &handle(&[1, 1, order_id]),
            &[
                ("o_carrier_id", Datum::Int(7)),
                (
                    "o_entry_d",
                    Datum::DateTime(datetime("2026-07-27 16:01:00")),
                ),
            ],
        )
    }

    fn drain(
        cursor: &mut SecondaryIndexCursor,
        workspace: &mut SecondaryIndexWorkspace,
        transaction: &mut FakeTransaction,
        plan: &LocalTpccPlan,
    ) -> Result<Vec<(Vec<Datum>, RowHandle, bool)>> {
        let mut context = TpccTransactionContext::default();
        let mut entries = Vec::new();
        loop {
            let Some(page) =
                block_on(cursor.next_page(&mut context, transaction, plan, workspace))?
            else {
                break;
            };
            entries.extend(page.entries().iter().map(|entry| {
                (
                    entry.index_values().to_vec(),
                    entry.handle().clone(),
                    entry.row().is_some(),
                )
            }));
            assert!(page.usage().workspace_peak_bytes() > 0);
            drop(page);
            assert_eq!(workspace.retained_bytes(), 0);
        }
        Ok(entries)
    }

    #[test]
    fn fragmented_secondary_cursor_uses_the_transaction_fragment_range() {
        let catalog = CatalogSnapshot::for_test_with_fragmented_tables(
            &TPCC_TABLES.iter().collect::<Vec<_>>(),
        );
        let plan = LocalTpccPlan::compile(
            TpccRunStatementId::PaymentSelectCustomersByLastName,
            catalog,
        )
        .unwrap();
        let group = PinnedTableGroup::for_fragment_test(1, 1, 4, 1, 5);
        let prefix = [
            Datum::Int(1),
            Datum::Int(1),
            Datum::Bytes(b"SMITH".to_vec()),
        ];
        let dependency = &plan.dependencies()[0];
        let index = bound_index(&plan);
        let columns = index_columns(dependency, index).unwrap();
        let encoded_prefix = encode_key_datums(&columns[..prefix.len()], &prefix).unwrap();
        let (expected_start, expected_end) = plan
            .catalog()
            .data_codec(&group)
            .unwrap()
            .secondary_index_value_prefix_range(
                dependency.table_id,
                dependency.partition_id,
                index.object_id,
                &encoded_prefix,
            )
            .unwrap()
            .into_bounds();
        let mut workspace = SecondaryIndexWorkspace::new(&plan).unwrap();

        let cursor = secondary_index_prefix_cursor(
            &plan,
            &group,
            &mut workspace,
            0,
            &prefix,
            options(SecondaryIndexDirection::Forward, 2, 3_000),
        )
        .unwrap();
        assert_eq!(cursor.next_start, expected_start);
        assert_eq!(cursor.next_end, expected_end);
    }

    #[test]
    fn customer_index_orders_first_name_then_complete_handle_and_releases_pages() {
        let plan = plan(TpccRunStatementId::PaymentSelectCustomersByLastName);
        let mut rows = BTreeMap::new();
        for (customer_id, first) in [(3, b"BOB".as_slice()), (1, b"ALICE"), (2, b"BOB")] {
            let entry = customer_entry(&plan, customer_id, first);
            assert!(rows.insert(entry.0, entry.1).is_none());
        }
        let mut transaction = FakeTransaction::new(rows, BTreeMap::new());
        let mut workspace = SecondaryIndexWorkspace::new(&plan).unwrap();
        let mut cursor = secondary_index_prefix_cursor(
            &plan,
            &PinnedTableGroup::for_test(1, 1, 1, 1),
            &mut workspace,
            0,
            &[
                Datum::Int(1),
                Datum::Int(1),
                Datum::Bytes(b"SMITH".to_vec()),
            ],
            options(SecondaryIndexDirection::Forward, 2, 3_000),
        )
        .unwrap();

        let entries = drain(&mut cursor, &mut workspace, &mut transaction, &plan).unwrap();
        let ids = entries
            .iter()
            .map(|(_, handle, has_row)| {
                assert!(!has_row);
                let RowHandle::Clustered(values) = handle else {
                    panic!("customer handle is clustered");
                };
                let Datum::Int(customer_id) = values[2] else {
                    panic!("customer ID is integer");
                };
                customer_id
            })
            .collect::<Vec<_>>();
        assert_eq!(ids, vec![1, 2, 3]);
        assert_eq!(transaction.scan_requests.len(), 2);
        assert!(transaction.get_requests.is_empty());
        assert_eq!(workspace.usage().accessed_entry_count(), 3);
        assert_eq!(workspace.usage().row_lookup_count(), 0);
    }

    #[test]
    fn customer_row_lookup_requires_present_row_and_exact_index_columns() {
        let plan = plan(TpccRunStatementId::OrderStatusSelectCustomerByLastName);
        let entry = customer_entry(&plan, 7, b"ALICE");
        let row = customer_row(
            &plan,
            7,
            b"ALICE",
            &[("c_balance", Datum::Decimal(decimal("12.34")))],
        );
        let mut transaction =
            FakeTransaction::new(BTreeMap::from([entry.clone()]), BTreeMap::from([row]));
        let mut workspace = SecondaryIndexWorkspace::new(&plan).unwrap();
        let mut cursor = secondary_index_prefix_cursor(
            &plan,
            &PinnedTableGroup::for_test(1, 1, 1, 1),
            &mut workspace,
            0,
            &[
                Datum::Int(1),
                Datum::Int(1),
                Datum::Bytes(b"SMITH".to_vec()),
            ],
            options(SecondaryIndexDirection::Forward, 2, 3_000),
        )
        .unwrap();
        let entries = drain(&mut cursor, &mut workspace, &mut transaction, &plan).unwrap();
        assert_eq!(entries.len(), 1);
        assert!(entries[0].2);
        assert_eq!(transaction.get_requests.len(), 1);
        assert_eq!(workspace.usage().row_lookup_count(), 1);

        let mut missing_transaction =
            FakeTransaction::new(BTreeMap::from([entry.clone()]), BTreeMap::new());
        let mut missing_workspace = SecondaryIndexWorkspace::new(&plan).unwrap();
        let mut missing = secondary_index_prefix_cursor(
            &plan,
            &PinnedTableGroup::for_test(1, 1, 1, 1),
            &mut missing_workspace,
            0,
            &[
                Datum::Int(1),
                Datum::Int(1),
                Datum::Bytes(b"SMITH".to_vec()),
            ],
            options(SecondaryIndexDirection::Forward, 2, 3_000),
        )
        .unwrap();
        assert!(matches!(
            drain(
                &mut missing,
                &mut missing_workspace,
                &mut missing_transaction,
                &plan,
            ),
            Err(Error::Row {
                kind: RowErrorKind::CorruptValue
            })
        ));

        let mismatched_row = customer_row(
            &plan,
            7,
            b"ALICE",
            &[("c_first", Datum::Bytes(b"BOB".to_vec()))],
        );
        let mut mismatch_transaction =
            FakeTransaction::new(BTreeMap::from([entry]), BTreeMap::from([mismatched_row]));
        let mut mismatch_workspace = SecondaryIndexWorkspace::new(&plan).unwrap();
        let mut mismatch = secondary_index_prefix_cursor(
            &plan,
            &PinnedTableGroup::for_test(1, 1, 1, 1),
            &mut mismatch_workspace,
            0,
            &[
                Datum::Int(1),
                Datum::Int(1),
                Datum::Bytes(b"SMITH".to_vec()),
            ],
            options(SecondaryIndexDirection::Forward, 2, 3_000),
        )
        .unwrap();
        assert!(matches!(
            drain(
                &mut mismatch,
                &mut mismatch_workspace,
                &mut mismatch_transaction,
                &plan,
            ),
            Err(Error::Row {
                kind: RowErrorKind::CorruptValue
            })
        ));
    }

    #[test]
    fn latest_order_reverse_limit_returns_only_the_highest_consistent_order() {
        let plan = plan(TpccRunStatementId::OrderStatusSelectLatestOrder);
        let mut index_rows = BTreeMap::new();
        let mut row_values = BTreeMap::new();
        for order_id in [10, 12, 11] {
            let entry = order_entry(&plan, 7, order_id);
            let row = order_row(&plan, 7, order_id);
            assert!(index_rows.insert(entry.0, entry.1).is_none());
            assert!(row_values.insert(row.0, row.1).is_none());
        }
        let mut transaction = FakeTransaction::new(index_rows, row_values);
        let mut workspace = SecondaryIndexWorkspace::new(&plan).unwrap();
        let mut cursor = secondary_index_prefix_cursor(
            &plan,
            &PinnedTableGroup::for_test(1, 1, 1, 1),
            &mut workspace,
            0,
            &[Datum::Int(1), Datum::Int(1), Datum::Int(7)],
            options(SecondaryIndexDirection::Reverse, 1, 1),
        )
        .unwrap();

        let entries = drain(&mut cursor, &mut workspace, &mut transaction, &plan).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].0[3], Datum::Int(12));
        assert!(entries[0].2);
        assert_eq!(transaction.scan_requests.len(), 1);
        assert!(transaction.scan_requests[0].reverse);
        assert_eq!(transaction.get_requests.len(), 1);
    }

    #[test]
    fn row_lookup_overflow_probe_fails_before_get() {
        let plan = plan(TpccRunStatementId::OrderStatusSelectCustomerByLastName);
        let index = customer_entry(&plan, 7, b"ALICE");
        let row = customer_row(&plan, 7, b"ALICE", &[]);
        let mut transaction = FakeTransaction::new(BTreeMap::from([index]), BTreeMap::from([row]));
        let mut workspace = SecondaryIndexWorkspace::new(&plan).unwrap();
        let mut cursor = secondary_index_prefix_cursor(
            &plan,
            &PinnedTableGroup::for_test(1, 1, 1, 1),
            &mut workspace,
            0,
            &[
                Datum::Int(1),
                Datum::Int(1),
                Datum::Bytes(b"SMITH".to_vec()),
            ],
            options(SecondaryIndexDirection::Forward, 2, 3_000),
        )
        .unwrap();
        cursor.returned_entries = 3_000;
        workspace.usage.accessed_entry_count = 3_000;

        let mut context = TpccTransactionContext::default();
        assert_eq!(
            block_on(cursor.next_page(&mut context, &mut transaction, &plan, &mut workspace,))
                .unwrap_err()
                .class(),
            ErrorClass::ResourceLimit
        );
        assert_eq!(transaction.scan_requests.len(), 1);
        assert!(transaction.get_requests.is_empty());
    }

    #[test]
    fn customer_scan_enforces_zero_maximum_and_overflow_rows() {
        let plan = plan(TpccRunStatementId::PaymentSelectCustomersByLastName);
        let prefix = [
            Datum::Int(1),
            Datum::Int(1),
            Datum::Bytes(b"SMITH".to_vec()),
        ];
        let mut empty_transaction = FakeTransaction::new(BTreeMap::new(), BTreeMap::new());
        let mut empty_workspace = SecondaryIndexWorkspace::new(&plan).unwrap();
        let mut empty = secondary_index_prefix_cursor(
            &plan,
            &PinnedTableGroup::for_test(1, 1, 1, 1),
            &mut empty_workspace,
            0,
            &prefix,
            options(SecondaryIndexDirection::Forward, 128, 3_000),
        )
        .unwrap();
        assert!(
            drain(
                &mut empty,
                &mut empty_workspace,
                &mut empty_transaction,
                &plan,
            )
            .unwrap()
            .is_empty()
        );

        let rows = |count| {
            (1..=count)
                .map(|customer_id| {
                    let entry = customer_entry(&plan, customer_id, b"ALICE");
                    (entry.0, entry.1)
                })
                .collect::<BTreeMap<_, _>>()
        };
        let mut maximum_transaction = FakeTransaction::new(rows(3_000), BTreeMap::new());
        let mut maximum_workspace = SecondaryIndexWorkspace::new(&plan).unwrap();
        let mut maximum = secondary_index_prefix_cursor(
            &plan,
            &PinnedTableGroup::for_test(1, 1, 1, 1),
            &mut maximum_workspace,
            0,
            &prefix,
            options(SecondaryIndexDirection::Forward, 128, 3_000),
        )
        .unwrap();
        assert_eq!(
            drain(
                &mut maximum,
                &mut maximum_workspace,
                &mut maximum_transaction,
                &plan,
            )
            .unwrap()
            .len(),
            3_000
        );

        let mut overflow_transaction = FakeTransaction::new(rows(3_001), BTreeMap::new());
        let mut overflow_workspace = SecondaryIndexWorkspace::new(&plan).unwrap();
        let mut overflow = secondary_index_prefix_cursor(
            &plan,
            &PinnedTableGroup::for_test(1, 1, 1, 1),
            &mut overflow_workspace,
            0,
            &prefix,
            options(SecondaryIndexDirection::Forward, 128, 3_000),
        )
        .unwrap();
        assert_eq!(
            drain(
                &mut overflow,
                &mut overflow_workspace,
                &mut overflow_transaction,
                &plan,
            )
            .unwrap_err()
            .class(),
            ErrorClass::ResourceLimit
        );
    }

    #[test]
    fn invalid_pages_snapshot_drift_and_cross_workspace_use_fail_closed() {
        let plan = plan(TpccRunStatementId::PaymentSelectCustomersByLastName);
        let prefix = [
            Datum::Int(1),
            Datum::Int(1),
            Datum::Bytes(b"SMITH".to_vec()),
        ];
        for invalid in [
            SecondaryIndexOptions::new(SecondaryIndexDirection::Reverse, 1, 1024, 3_000),
            SecondaryIndexOptions::new(SecondaryIndexDirection::Forward, 0, 1024, 3_000),
            SecondaryIndexOptions::new(SecondaryIndexDirection::Forward, 1, 0, 3_000),
            SecondaryIndexOptions::new(SecondaryIndexDirection::Forward, 1, 1024, 2_999),
        ] {
            let mut workspace = SecondaryIndexWorkspace::new(&plan).unwrap();
            assert_eq!(
                secondary_index_prefix_cursor(
                    &plan,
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
        }

        let valid = customer_entry(&plan, 1, b"ALICE");
        let mut corrupt_value = valid.clone();
        corrupt_value.1 = vec![2];
        let mut corrupt_transaction = FakeTransaction::scripted(vec![vec![corrupt_value]]);
        let mut corrupt_workspace = SecondaryIndexWorkspace::new(&plan).unwrap();
        let mut corrupt = secondary_index_prefix_cursor(
            &plan,
            &PinnedTableGroup::for_test(1, 1, 1, 1),
            &mut corrupt_workspace,
            0,
            &prefix,
            options(SecondaryIndexDirection::Forward, 2, 3_000),
        )
        .unwrap();
        assert!(matches!(
            drain(
                &mut corrupt,
                &mut corrupt_workspace,
                &mut corrupt_transaction,
                &plan,
            ),
            Err(Error::Row {
                kind: RowErrorKind::CorruptValue
            })
        ));

        let out_of_range = index_entry(
            &plan,
            &[
                Datum::Int(1),
                Datum::Int(1),
                Datum::Bytes(b"JONES".to_vec()),
                Datum::Bytes(b"ALICE".to_vec()),
            ],
            &handle(&[1, 1, 1]),
        );
        let mut range_transaction = FakeTransaction::scripted(vec![vec![out_of_range]]);
        let mut range_workspace = SecondaryIndexWorkspace::new(&plan).unwrap();
        let mut range_cursor = secondary_index_prefix_cursor(
            &plan,
            &PinnedTableGroup::for_test(1, 1, 1, 1),
            &mut range_workspace,
            0,
            &prefix,
            options(SecondaryIndexDirection::Forward, 2, 3_000),
        )
        .unwrap();
        assert!(matches!(
            drain(
                &mut range_cursor,
                &mut range_workspace,
                &mut range_transaction,
                &plan,
            ),
            Err(Error::Row {
                kind: RowErrorKind::CorruptValue
            })
        ));

        let mismatched_handle = index_entry(&plan, &customer_values(b"ALICE"), &handle(&[2, 1, 1]));
        let mut handle_transaction =
            FakeTransaction::new(BTreeMap::from([mismatched_handle]), BTreeMap::new());
        let mut handle_workspace = SecondaryIndexWorkspace::new(&plan).unwrap();
        let mut handle_cursor = secondary_index_prefix_cursor(
            &plan,
            &PinnedTableGroup::for_test(1, 1, 1, 1),
            &mut handle_workspace,
            0,
            &prefix,
            options(SecondaryIndexDirection::Forward, 2, 3_000),
        )
        .unwrap();
        assert!(matches!(
            drain(
                &mut handle_cursor,
                &mut handle_workspace,
                &mut handle_transaction,
                &plan,
            ),
            Err(Error::Row {
                kind: RowErrorKind::CorruptValue
            })
        ));

        let mut byte_transaction =
            FakeTransaction::new(BTreeMap::from([valid.clone()]), BTreeMap::new());
        let mut byte_workspace = SecondaryIndexWorkspace::new(&plan).unwrap();
        let mut byte_cursor = secondary_index_prefix_cursor(
            &plan,
            &PinnedTableGroup::for_test(1, 1, 1, 1),
            &mut byte_workspace,
            0,
            &prefix,
            SecondaryIndexOptions::new(SecondaryIndexDirection::Forward, 2, 1, 3_000),
        )
        .unwrap();
        assert_eq!(
            drain(
                &mut byte_cursor,
                &mut byte_workspace,
                &mut byte_transaction,
                &plan,
            )
            .unwrap_err()
            .class(),
            ErrorClass::ResourceLimit
        );

        let mut repeated_transaction =
            FakeTransaction::scripted(vec![vec![valid.clone(), valid.clone()]]);
        let mut repeated_workspace = SecondaryIndexWorkspace::new(&plan).unwrap();
        let mut repeated = secondary_index_prefix_cursor(
            &plan,
            &PinnedTableGroup::for_test(1, 1, 1, 1),
            &mut repeated_workspace,
            0,
            &prefix,
            options(SecondaryIndexDirection::Forward, 2, 3_000),
        )
        .unwrap();
        assert!(matches!(
            drain(
                &mut repeated,
                &mut repeated_workspace,
                &mut repeated_transaction,
                &plan,
            ),
            Err(Error::Row {
                kind: RowErrorKind::CorruptValue
            })
        ));

        let mut drift_transaction =
            FakeTransaction::new(BTreeMap::from([valid.clone()]), BTreeMap::new());
        drift_transaction.advance_start_ts_after_scan = true;
        let mut drift_workspace = SecondaryIndexWorkspace::new(&plan).unwrap();
        let mut drift = secondary_index_prefix_cursor(
            &plan,
            &PinnedTableGroup::for_test(1, 1, 1, 1),
            &mut drift_workspace,
            0,
            &prefix,
            options(SecondaryIndexDirection::Forward, 2, 3_000),
        )
        .unwrap();
        assert!(matches!(
            drain(
                &mut drift,
                &mut drift_workspace,
                &mut drift_transaction,
                &plan,
            ),
            Err(Error::LocalTransactionInvariant)
        ));

        let lookup_plan = LocalTpccPlan::compile(
            TpccRunStatementId::OrderStatusSelectCustomerByLastName,
            catalog(),
        )
        .unwrap();
        let lookup_entry = customer_entry(&lookup_plan, 1, b"ALICE");
        let lookup_row = customer_row(&lookup_plan, 1, b"ALICE", &[]);
        let mut lookup_transaction =
            FakeTransaction::new(BTreeMap::from([lookup_entry]), BTreeMap::from([lookup_row]));
        lookup_transaction.advance_start_ts_after_get = true;
        let mut lookup_workspace = SecondaryIndexWorkspace::new(&lookup_plan).unwrap();
        let mut lookup_cursor = secondary_index_prefix_cursor(
            &lookup_plan,
            &PinnedTableGroup::for_test(1, 1, 1, 1),
            &mut lookup_workspace,
            0,
            &prefix,
            options(SecondaryIndexDirection::Forward, 2, 3_000),
        )
        .unwrap();
        assert!(matches!(
            drain(
                &mut lookup_cursor,
                &mut lookup_workspace,
                &mut lookup_transaction,
                &lookup_plan,
            ),
            Err(Error::LocalTransactionInvariant)
        ));

        let mut bound_workspace = SecondaryIndexWorkspace::new(&plan).unwrap();
        let mut foreign_workspace = SecondaryIndexWorkspace::new(&plan).unwrap();
        let mut bound = secondary_index_prefix_cursor(
            &plan,
            &PinnedTableGroup::for_test(1, 1, 1, 1),
            &mut bound_workspace,
            0,
            &prefix,
            options(SecondaryIndexDirection::Forward, 2, 3_000),
        )
        .unwrap();
        let mut transaction = FakeTransaction::new(BTreeMap::new(), BTreeMap::new());
        let mut context = TpccTransactionContext::default();
        assert!(matches!(
            block_on(bound.next_page(
                &mut context,
                &mut transaction,
                &plan,
                &mut foreign_workspace,
            )),
            Err(Error::RuntimeInvariant)
        ));
        assert!(matches!(
            block_on(bound.next_page(&mut context, &mut transaction, &plan, &mut bound_workspace,)),
            Err(Error::RuntimeInvariant)
        ));
        assert!(transaction.scan_requests.is_empty());
    }
}
