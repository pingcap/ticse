// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Ordered pessimistic lock-current-value and checked TPCC UPDATE operators.

// The statement coordinator consumes these operators in later U7 steps.
#![allow(dead_code)]

use std::{
    collections::BTreeMap,
    convert::TryFrom,
    fmt::{self, Debug, Formatter},
    mem::{size_of, size_of_val},
};

use tidb_query_datatype::codec::mysql::{Decimal, Res as DecimalResult};
use txn_types::{Key, TimeStamp};

use super::{
    inventory::{
        LocalAccessOperator, LockPolicy, MAX_TPCC_RUN_WORKSPACE_BYTES, MutationPolicy,
        TpccRunStatementId,
    },
    plan::{BoundCatalogDependency, BoundColumn, LocalTpccPlan},
    transaction::TpccTransactionContext,
    value::{DecodedRow, TypedParameters, TypedQueryResult},
};
use crate::{
    embedded_sql::{
        catalog::snapshot::CatalogIdentity,
        error::{Error, Result},
        executor::ExecutionTransaction,
        types::{ErrorClass, RowErrorKind},
    },
    storage::{
        local_txn::{PessimisticLockIntent, PessimisticLockRequest},
        table_group_codec::{
            Datum, KeyOwnerKind, RowHandle, TableGroupKeyCodec, encode_row_handle,
        },
    },
};

const MAX_TPCC_TRANSACTION_LOCKED_ROWS: usize = 180;
const TPCC_LOCK_TTL_MILLIS: u64 = 3_000;
const TPCC_LOCK_WAIT_TIMEOUT_MILLIS: u64 = 3_000;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct LockUpdateUsage {
    input_key_count: usize,
    unique_lock_key_count: usize,
    lock_request_count: usize,
    request_bytes: u64,
    returned_value_bytes: u64,
    mutation_count: usize,
    mutation_bytes: u64,
    workspace_peak_bytes: u64,
}

pub(super) struct InsertBatchUsage {
    pub(super) lock_key_count: usize,
    pub(super) request_bytes: u64,
    pub(super) mutation_count: usize,
    pub(super) mutation_bytes: u64,
    pub(super) statement_bytes: u64,
    pub(super) maximum_statement_bytes: u64,
}

impl LockUpdateUsage {
    pub(crate) fn input_key_count(self) -> usize {
        self.input_key_count
    }

    pub(crate) fn unique_lock_key_count(self) -> usize {
        self.unique_lock_key_count
    }

    pub(crate) fn lock_request_count(self) -> usize {
        self.lock_request_count
    }

    pub(crate) fn request_bytes(self) -> u64 {
        self.request_bytes
    }

    pub(crate) fn returned_value_bytes(self) -> u64 {
        self.returned_value_bytes
    }

    pub(crate) fn mutation_count(self) -> usize {
        self.mutation_count
    }

    pub(crate) fn mutation_bytes(self) -> u64 {
        self.mutation_bytes
    }

    pub(crate) fn workspace_peak_bytes(self) -> u64 {
        self.workspace_peak_bytes
    }
}

/// Transaction-owned current rows returned by U4 lock acquisition.
///
/// The workspace retains only bounded decoded rows and the fixed primary key.
/// It has no Storage, scheduler, PD, remote, or cleanup capability.
#[derive(Default)]
pub(crate) struct CurrentValueWorkspace {
    catalog_identity: Option<CatalogIdentity>,
    start_ts: Option<TimeStamp>,
    for_update_ts: Option<TimeStamp>,
    primary_key: Option<Key>,
    rows: BTreeMap<Vec<u8>, CurrentRowEntry>,
    retained_bytes: u64,
    usage: LockUpdateUsage,
    failed: bool,
}

impl CurrentValueWorkspace {
    pub(crate) fn usage(&self) -> LockUpdateUsage {
        let mut usage = self.usage;
        usage.workspace_peak_bytes = usage.workspace_peak_bytes.max(self.retained_bytes);
        usage
    }

    pub(super) fn validate(
        &mut self,
        transaction: &dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
    ) -> Result<TimeStamp> {
        if self.failed
            || self
                .catalog_identity
                .as_ref()
                .is_some_and(|identity| identity != plan.catalog_identity())
        {
            return Err(Error::RuntimeInvariant);
        }
        let current_start_ts = transaction.start_ts();
        if current_start_ts.is_zero()
            || self
                .start_ts
                .is_some_and(|start_ts| start_ts != current_start_ts)
        {
            return Err(Error::LocalTransactionInvariant);
        }
        if self.catalog_identity.is_none() {
            self.catalog_identity = Some(plan.catalog_identity().clone());
            self.start_ts = Some(current_start_ts);
            self.for_update_ts = Some(current_start_ts);
        }
        self.for_update_ts.ok_or(Error::LocalTransactionInvariant)
    }

    pub(super) fn advance_for_update_ts(
        &mut self,
        transaction: &dyn ExecutionTransaction,
        for_update_ts: TimeStamp,
    ) -> Result<()> {
        let current = self.for_update_ts.ok_or(Error::LocalTransactionInvariant)?;
        if self.start_ts != Some(transaction.start_ts())
            || for_update_ts.is_zero()
            || for_update_ts < current
        {
            return Err(Error::LocalTransactionInvariant);
        }
        self.for_update_ts = Some(for_update_ts);
        Ok(())
    }

    pub(super) fn finish<T>(&mut self, result: Result<T>) -> Result<T> {
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    pub(super) fn fixed_primary_key(&self) -> Option<&Key> {
        self.primary_key.as_ref()
    }

    /// Returns the complete row retained by a prior current-value lock.
    ///
    /// The caller must use the same transaction and catalog binding as the
    /// lock statement. Re-encoding the handle here keeps cross-statement
    /// reads bounded to the exact table, partition, schema, and row entry
    /// that U4 installed.
    pub(crate) fn current_row_for_handle<'a>(
        &'a self,
        transaction: &dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        dependency_index: usize,
        handle: &RowHandle,
    ) -> Result<&'a DecodedRow> {
        if self.failed
            || self
                .catalog_identity
                .as_ref()
                .is_none_or(|identity| identity != plan.catalog_identity())
        {
            return Err(Error::RuntimeInvariant);
        }
        let start_ts = transaction.start_ts();
        if start_ts.is_zero() || self.start_ts != Some(start_ts) {
            return Err(Error::LocalTransactionInvariant);
        }
        let dependency = plan
            .dependencies()
            .get(dependency_index)
            .filter(|_| dependency_index == 0)
            .ok_or(Error::RuntimeInvariant)?;
        let encoded_handle =
            encode_row_handle(&dependency.primary_columns, handle).map_err(map_codec_error)?;
        let codec = plan.catalog().data_codec(transaction.group())?;
        let key = codec
            .row_key(
                dependency.table_id,
                dependency.partition_id,
                &encoded_handle,
            )
            .map_err(map_codec_error)?;
        let current = self.entry(key.as_encoded())?;
        current.validate(dependency, &encoded_handle)?;
        current.row.as_ref().ok_or(Error::RuntimeInvariant)
    }

    pub(super) fn validate_insert_batch(
        &mut self,
        primary_key: &Key,
        batch: InsertBatchUsage,
    ) -> Result<()> {
        if batch.lock_key_count == 0
            || batch.lock_key_count != batch.mutation_count
            || self
                .primary_key
                .as_ref()
                .is_some_and(|existing| existing != primary_key)
        {
            return Err(Error::RuntimeInvariant);
        }
        checked_usize_add(
            self.usage.input_key_count,
            batch.lock_key_count,
            MAX_TPCC_TRANSACTION_LOCKED_ROWS,
        )?;
        checked_usize_add(
            self.usage.unique_lock_key_count,
            batch.lock_key_count,
            MAX_TPCC_TRANSACTION_LOCKED_ROWS,
        )?;
        self.usage
            .lock_request_count
            .checked_add(1)
            .ok_or_else(resource_limit)?;
        checked_u64_add(
            self.usage.request_bytes,
            batch.request_bytes,
            MAX_TPCC_RUN_WORKSPACE_BYTES,
        )?;
        checked_usize_add(
            self.usage.mutation_count,
            batch.mutation_count,
            MAX_TPCC_TRANSACTION_LOCKED_ROWS,
        )?;
        checked_u64_add(
            self.usage.mutation_bytes,
            batch.mutation_bytes,
            MAX_TPCC_RUN_WORKSPACE_BYTES,
        )?;

        let primary_key_bytes = if self.primary_key.is_none() {
            usize_to_u64(primary_key.len())?
        } else {
            0
        };
        let retained_bytes = self
            .retained_bytes
            .checked_add(primary_key_bytes)
            .ok_or_else(resource_limit)?;
        let workspace_peak_bytes = retained_bytes
            .checked_add(batch.statement_bytes)
            .ok_or_else(resource_limit)?;
        if batch.statement_bytes > batch.maximum_statement_bytes
            || workspace_peak_bytes > MAX_TPCC_RUN_WORKSPACE_BYTES
        {
            return Err(resource_limit());
        }
        self.usage.workspace_peak_bytes = self.usage.workspace_peak_bytes.max(workspace_peak_bytes);
        Ok(())
    }

    pub(super) fn install_primary_key(&mut self, primary_key: Key) -> Result<()> {
        if let Some(existing) = &self.primary_key {
            return if existing == &primary_key {
                Ok(())
            } else {
                Err(Error::RuntimeInvariant)
            };
        }
        let retained_bytes = self
            .retained_bytes
            .checked_add(usize_to_u64(primary_key.len())?)
            .ok_or_else(resource_limit)?;
        if retained_bytes > MAX_TPCC_RUN_WORKSPACE_BYTES {
            return Err(resource_limit());
        }
        self.primary_key = Some(primary_key);
        self.retained_bytes = retained_bytes;
        self.usage.workspace_peak_bytes = self.usage.workspace_peak_bytes.max(retained_bytes);
        Ok(())
    }

    pub(super) fn record_insert_locks(
        &mut self,
        lock_key_count: usize,
        request_bytes: u64,
    ) -> Result<()> {
        self.usage.input_key_count = checked_usize_add(
            self.usage.input_key_count,
            lock_key_count,
            MAX_TPCC_TRANSACTION_LOCKED_ROWS,
        )?;
        self.usage.unique_lock_key_count = checked_usize_add(
            self.usage.unique_lock_key_count,
            lock_key_count,
            MAX_TPCC_TRANSACTION_LOCKED_ROWS,
        )?;
        self.usage.lock_request_count = self
            .usage
            .lock_request_count
            .checked_add(1)
            .ok_or_else(resource_limit)?;
        self.usage.request_bytes = checked_u64_add(
            self.usage.request_bytes,
            request_bytes,
            MAX_TPCC_RUN_WORKSPACE_BYTES,
        )?;
        Ok(())
    }

    pub(super) fn record_insert_mutation(&mut self, mutation_bytes: u64) -> Result<()> {
        self.usage.mutation_count = checked_usize_add(
            self.usage.mutation_count,
            1,
            MAX_TPCC_TRANSACTION_LOCKED_ROWS,
        )?;
        self.usage.mutation_bytes = checked_u64_add(
            self.usage.mutation_bytes,
            mutation_bytes,
            MAX_TPCC_RUN_WORKSPACE_BYTES,
        )?;
        Ok(())
    }

    fn entry(&self, encoded_key: &[u8]) -> Result<&CurrentRowEntry> {
        self.rows.get(encoded_key).ok_or(Error::RuntimeInvariant)
    }

    fn validate_install(
        &self,
        entries: &[(Vec<u8>, CurrentRowEntry)],
        additional_retained_bytes: u64,
    ) -> Result<u64> {
        let new_entries = entries
            .iter()
            .filter(|(key, _)| !self.rows.contains_key(key))
            .count();
        if self.rows.len().saturating_add(new_entries) > MAX_TPCC_TRANSACTION_LOCKED_ROWS {
            return Err(resource_limit());
        }
        let retained_bytes = entries
            .iter()
            .try_fold(self.retained_bytes, |retained, (key, entry)| {
                let without_old = match self.rows.get(key) {
                    Some(old) => retained
                        .checked_sub(old.retained_bytes)
                        .ok_or(Error::RuntimeInvariant)?,
                    None => retained,
                };
                without_old
                    .checked_add(entry.retained_bytes)
                    .ok_or_else(resource_limit)
            })?
            .checked_add(additional_retained_bytes)
            .ok_or_else(resource_limit)?;
        if retained_bytes > MAX_TPCC_RUN_WORKSPACE_BYTES {
            return Err(resource_limit());
        }
        Ok(retained_bytes)
    }

    fn install(&mut self, entries: Vec<(Vec<u8>, CurrentRowEntry)>, retained_bytes: u64) {
        for (key, entry) in entries {
            self.rows.insert(key, entry);
        }
        self.retained_bytes = retained_bytes;
        self.usage.workspace_peak_bytes = self.usage.workspace_peak_bytes.max(self.retained_bytes);
    }
}

impl Debug for CurrentValueWorkspace {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CurrentValueWorkspace")
            .field("has_catalog", &self.catalog_identity.is_some())
            .field("has_start_ts", &self.start_ts.is_some())
            .field("has_for_update_ts", &self.for_update_ts.is_some())
            .field("has_primary", &self.primary_key.is_some())
            .field("row_count", &self.rows.len())
            .field("retained_bytes", &self.retained_bytes)
            .field("usage", &self.usage())
            .field("failed", &self.failed)
            .finish()
    }
}

struct CurrentRowEntry {
    table_id: u64,
    partition_id: u64,
    schema_version: u64,
    encoded_handle: Vec<u8>,
    row: Option<DecodedRow>,
    retained_bytes: u64,
}

impl CurrentRowEntry {
    fn new(
        dependency: &BoundCatalogDependency,
        encoded_key: &[u8],
        encoded_handle: Vec<u8>,
        row: Option<DecodedRow>,
    ) -> Result<Self> {
        let handle_bytes = usize_to_u64(encoded_handle.capacity())?;
        let mut retained_bytes = usize_to_u64(size_of::<Self>())?
            .checked_add(usize_to_u64(encoded_key.len())?)
            .and_then(|bytes| bytes.checked_add(handle_bytes))
            .ok_or_else(resource_limit)?;
        if let Some(row) = &row {
            retained_bytes = retained_bytes
                .checked_add(decoded_row_bytes(row)?)
                .ok_or_else(resource_limit)?;
        }
        Ok(Self {
            table_id: dependency.table_id,
            partition_id: dependency.partition_id,
            schema_version: dependency.versions.schema,
            encoded_handle,
            row,
            retained_bytes,
        })
    }

    fn validate(&self, dependency: &BoundCatalogDependency, encoded_handle: &[u8]) -> Result<()> {
        if self.table_id != dependency.table_id
            || self.partition_id != dependency.partition_id
            || self.schema_version != dependency.versions.schema
            || self.encoded_handle != encoded_handle
        {
            return Err(Error::RuntimeInvariant);
        }
        Ok(())
    }
}

impl Debug for CurrentRowEntry {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CurrentRowEntry")
            .field("found", &self.row.is_some())
            .field("retained_bytes", &self.retained_bytes)
            .finish()
    }
}

/// Stable input-to-unique mapping for one lock-current-value statement.
pub(crate) struct LockCurrentRows {
    unique_keys: Box<[Vec<u8>]>,
    input_to_unique: Box<[u16]>,
    present: Box<[bool]>,
    usage: LockUpdateUsage,
}

impl LockCurrentRows {
    pub(crate) fn input_count(&self) -> usize {
        self.input_to_unique.len()
    }

    pub(crate) fn unique_key_count(&self) -> usize {
        self.unique_keys.len()
    }

    pub(crate) fn row_for_input<'a>(
        &self,
        workspace: &'a CurrentValueWorkspace,
        input_index: usize,
    ) -> Result<Option<&'a DecodedRow>> {
        let unique_index = usize::from(
            *self
                .input_to_unique
                .get(input_index)
                .ok_or(Error::RuntimeInvariant)?,
        );
        let encoded_key = self
            .unique_keys
            .get(unique_index)
            .ok_or(Error::RuntimeInvariant)?;
        if !self
            .present
            .get(unique_index)
            .copied()
            .ok_or(Error::RuntimeInvariant)?
        {
            return Ok(None);
        }
        workspace
            .entry(encoded_key)?
            .row
            .as_ref()
            .map(Some)
            .ok_or(Error::RuntimeInvariant)
    }

    pub(crate) fn usage(&self) -> LockUpdateUsage {
        self.usage
    }
}

impl Debug for LockCurrentRows {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LockCurrentRows")
            .field("input_count", &self.input_to_unique.len())
            .field("unique_key_count", &self.unique_keys.len())
            .field(
                "present_key_count",
                &self.present.iter().filter(|present| **present).count(),
            )
            .field("usage", &self.usage)
            .finish()
    }
}

/// Locks point or batch rows and retains only U4's ordered current values.
pub(crate) async fn lock_current_rows(
    context: &mut TpccTransactionContext,
    transaction: &mut dyn ExecutionTransaction,
    plan: &LocalTpccPlan,
    workspace: &mut CurrentValueWorkspace,
    parameters: &TypedParameters,
    dependency_index: usize,
    handles: &[RowHandle],
) -> Result<LockCurrentRows> {
    let result = lock_current_rows_inner(
        context,
        transaction,
        plan,
        workspace,
        parameters,
        dependency_index,
        handles,
    )
    .await;
    workspace.finish(result)
}

async fn lock_current_rows_inner(
    context: &mut TpccTransactionContext,
    transaction: &mut dyn ExecutionTransaction,
    plan: &LocalTpccPlan,
    workspace: &mut CurrentValueWorkspace,
    parameters: &TypedParameters,
    dependency_index: usize,
    handles: &[RowHandle],
) -> Result<LockCurrentRows> {
    validate_parameters(plan, parameters)?;
    validate_lock_shape(plan, parameters, handles)?;
    let dependency = plan
        .dependencies()
        .get(dependency_index)
        .filter(|_| dependency_index == 0)
        .ok_or(Error::RuntimeInvariant)?;
    context.validate_plan(transaction, plan)?;
    let for_update_ts = workspace.validate(transaction, plan)?;

    if handles.is_empty() {
        return Ok(LockCurrentRows {
            unique_keys: Box::default(),
            input_to_unique: Box::default(),
            present: Box::default(),
            usage: workspace.usage(),
        });
    }

    let codec = plan.catalog().data_codec(transaction.group())?;
    let (prepared, input_to_unique, request_bytes, prepared_bytes) =
        prepare_lock_keys(codec, plan, dependency, handles)?;
    let primary_key = workspace
        .primary_key
        .clone()
        .unwrap_or_else(|| prepared[0].key.clone());
    let intents = prepared
        .iter()
        .map(|prepared| PessimisticLockIntent::new(prepared.key.clone(), false, true))
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|_| Error::RuntimeInvariant)?;
    let request = PessimisticLockRequest::with_existing_intents(
        intents,
        primary_key.clone(),
        for_update_ts,
        TPCC_LOCK_TTL_MILLIS,
        Some(TPCC_LOCK_WAIT_TIMEOUT_MILLIS),
    )
    .map_err(|_| Error::RuntimeInvariant)?;

    let result = transaction.acquire_pessimistic_locks(request).await?;
    if result.len() != prepared.len() {
        return Err(Error::LocalTransactionInvariant);
    }
    workspace.advance_for_update_ts(transaction, result.for_update_ts())?;
    let returned_value_bytes = result.retained_value_bytes();
    let mut statement_bytes = prepared_bytes
        .checked_add(returned_value_bytes)
        .ok_or_else(resource_limit)?;
    let mut entries = Vec::with_capacity(prepared.len());
    let mut unique_keys = Vec::with_capacity(prepared.len());
    let mut present = Vec::with_capacity(prepared.len());
    for (prepared, value) in prepared.into_iter().zip(result.into_values()) {
        let row = value
            .as_deref()
            .map(|value| DecodedRow::decode(dependency, &prepared.encoded_handle, value))
            .transpose()?;
        if let Some(row) = &row {
            statement_bytes = statement_bytes
                .checked_add(decoded_row_bytes(row)?)
                .ok_or_else(resource_limit)?;
        }
        let encoded_key = prepared.key.as_encoded().to_vec();
        if let Some(row) = row {
            let entry =
                CurrentRowEntry::new(dependency, &encoded_key, prepared.encoded_handle, Some(row))?;
            statement_bytes = statement_bytes
                .checked_add(entry.retained_bytes)
                .ok_or_else(resource_limit)?;
            entries.push((encoded_key.clone(), entry));
            present.push(true);
        } else {
            present.push(false);
        }
        unique_keys.push(encoded_key.clone());
    }
    if statement_bytes > plan.bounds().maximum_workspace_bytes {
        return Err(resource_limit());
    }
    let present_key_count = present.iter().filter(|present| **present).count();
    let present_input_count = input_to_unique
        .iter()
        .filter(|unique_index| present[usize::from(**unique_index)])
        .count();
    let primary_key_bytes = if present_key_count != 0 && workspace.primary_key.is_none() {
        usize_to_u64(primary_key.len())?
    } else {
        0
    };
    let retained_bytes = workspace.validate_install(&entries, primary_key_bytes)?;
    workspace.install(entries, retained_bytes);
    if present_key_count != 0 && workspace.primary_key.is_none() {
        workspace.primary_key = Some(primary_key);
    }
    workspace.usage.input_key_count = checked_usize_add(
        workspace.usage.input_key_count,
        present_input_count,
        MAX_TPCC_TRANSACTION_LOCKED_ROWS,
    )?;
    workspace.usage.unique_lock_key_count = checked_usize_add(
        workspace.usage.unique_lock_key_count,
        present_key_count,
        MAX_TPCC_TRANSACTION_LOCKED_ROWS,
    )?;
    workspace.usage.lock_request_count = workspace
        .usage
        .lock_request_count
        .checked_add(1)
        .ok_or_else(resource_limit)?;
    workspace.usage.request_bytes = checked_u64_add(
        workspace.usage.request_bytes,
        request_bytes,
        MAX_TPCC_RUN_WORKSPACE_BYTES,
    )?;
    workspace.usage.returned_value_bytes = checked_u64_add(
        workspace.usage.returned_value_bytes,
        returned_value_bytes,
        MAX_TPCC_RUN_WORKSPACE_BYTES,
    )?;

    Ok(LockCurrentRows {
        unique_keys: unique_keys.into_boxed_slice(),
        input_to_unique: input_to_unique.into_boxed_slice(),
        present: present.into_boxed_slice(),
        usage: workspace.usage(),
    })
}

/// Applies one frozen TPCC UPDATE against U4's lock-returned complete rows.
pub(crate) async fn execute_update(
    context: &mut TpccTransactionContext,
    transaction: &mut dyn ExecutionTransaction,
    plan: &LocalTpccPlan,
    workspace: &mut CurrentValueWorkspace,
    parameters: &TypedParameters,
    dependency_index: usize,
    handles: &[RowHandle],
) -> Result<TypedQueryResult> {
    let result = execute_update_inner(
        context,
        transaction,
        plan,
        workspace,
        parameters,
        dependency_index,
        handles,
    )
    .await;
    workspace.finish(result)
}

/// Deletes the exact Delivery rows already locked by DE-01.
pub(crate) fn execute_delete(
    context: &mut TpccTransactionContext,
    transaction: &mut dyn ExecutionTransaction,
    plan: &LocalTpccPlan,
    workspace: &mut CurrentValueWorkspace,
    parameters: &TypedParameters,
    dependency_index: usize,
    handles: &[RowHandle],
) -> Result<TypedQueryResult> {
    let result = execute_delete_inner(
        context,
        transaction,
        plan,
        workspace,
        parameters,
        dependency_index,
        handles,
    );
    workspace.finish(result)
}

fn execute_delete_inner(
    context: &mut TpccTransactionContext,
    transaction: &mut dyn ExecutionTransaction,
    plan: &LocalTpccPlan,
    workspace: &mut CurrentValueWorkspace,
    parameters: &TypedParameters,
    dependency_index: usize,
    handles: &[RowHandle],
) -> Result<TypedQueryResult> {
    validate_parameters(plan, parameters)?;
    if plan.id() != TpccRunStatementId::DeliveryDeleteNewOrders
        || !matches!(
            plan.lock(),
            LockPolicy::RequireExistingCurrentValue { maximum_keys: 10 }
        )
        || !matches!(plan.mutation(), MutationPolicy::Delete { maximum_rows: 10 })
        || !plan
            .operators()
            .contains(&LocalAccessOperator::CurrentValueFromObligation)
    {
        return Err(Error::RuntimeInvariant);
    }
    let dependency = plan
        .dependencies()
        .get(dependency_index)
        .filter(|_| dependency_index == 0)
        .ok_or(Error::RuntimeInvariant)?;
    let expected = delivery_order_handles(parameters, 0)?;
    require_same_handle_set(handles, &expected)?;
    context.validate_plan(transaction, plan)?;
    workspace.validate(transaction, plan)?;

    let codec = plan.catalog().data_codec(transaction.group())?;
    let (prepared, _, _, statement_bytes) = prepare_lock_keys(codec, plan, dependency, handles)?;
    if prepared.len() > usize::from(plan.mutation().maximum_rows())
        || statement_bytes > plan.bounds().maximum_workspace_bytes
    {
        return Err(resource_limit());
    }
    let mutation_bytes = prepared.iter().try_fold(0_u64, |total, prepared| {
        let encoded_key = prepared.key.as_encoded();
        let current = workspace.entry(encoded_key)?;
        current.validate(dependency, &prepared.encoded_handle)?;
        if current.row.is_none() {
            return Err(corrupt_row());
        }
        total
            .checked_add(usize_to_u64(prepared.key.len())?)
            .ok_or_else(resource_limit)
    })?;
    checked_usize_add(
        workspace.usage.mutation_count,
        prepared.len(),
        MAX_TPCC_TRANSACTION_LOCKED_ROWS,
    )?;
    checked_u64_add(
        workspace.usage.mutation_bytes,
        mutation_bytes,
        MAX_TPCC_RUN_WORKSPACE_BYTES,
    )?;

    for prepared in prepared {
        let key_bytes = usize_to_u64(prepared.key.len())?;
        transaction.delete(prepared.key)?;
        workspace.usage.mutation_count = workspace
            .usage
            .mutation_count
            .checked_add(1)
            .ok_or_else(resource_limit)?;
        workspace.usage.mutation_bytes = workspace
            .usage
            .mutation_bytes
            .checked_add(key_bytes)
            .ok_or_else(resource_limit)?;
    }
    TypedQueryResult::affected(
        plan,
        u64::try_from(handles.len()).map_err(|_| Error::RuntimeInvariant)?,
    )
}

async fn execute_update_inner(
    context: &mut TpccTransactionContext,
    transaction: &mut dyn ExecutionTransaction,
    plan: &LocalTpccPlan,
    workspace: &mut CurrentValueWorkspace,
    parameters: &TypedParameters,
    dependency_index: usize,
    handles: &[RowHandle],
) -> Result<TypedQueryResult> {
    validate_parameters(plan, parameters)?;
    validate_update_plan(plan)?;
    validate_update_handles(plan, parameters, handles)?;
    let dependency = plan
        .dependencies()
        .get(dependency_index)
        .filter(|_| dependency_index == 0)
        .ok_or(Error::RuntimeInvariant)?;

    match plan.lock() {
        LockPolicy::AcquireCurrentValue { .. } => {
            lock_current_rows_inner(
                context,
                transaction,
                plan,
                workspace,
                parameters,
                dependency_index,
                handles,
            )
            .await?;
        }
        LockPolicy::RequireExistingCurrentValue { .. } => {
            context.validate_plan(transaction, plan)?;
            workspace.validate(transaction, plan)?;
        }
        LockPolicy::None | LockPolicy::AcquireNotExists { .. } => {
            return Err(Error::RuntimeInvariant);
        }
    }

    let codec = plan.catalog().data_codec(transaction.group())?;
    let (prepared, _, _, prepared_bytes) = prepare_lock_keys(codec, plan, dependency, handles)?;
    let mut pending = Vec::with_capacity(prepared.len());
    let mut statement_bytes = prepared_bytes;
    for prepared in prepared {
        let encoded_key = prepared.key.as_encoded().to_vec();
        let current = workspace.entry(&encoded_key)?;
        current.validate(dependency, &prepared.encoded_handle)?;
        let current_row = current.row.as_ref().ok_or_else(corrupt_row)?;
        let updated_row = apply_assignment(plan, dependency, parameters, current_row)?;
        validate_key_columns_unchanged(dependency, current_row, &updated_row)?;
        let value = updated_row.encode_value(dependency)?;
        let mutation_bytes = usize_to_u64(prepared.key.len())?
            .checked_add(usize_to_u64(value.len())?)
            .ok_or_else(resource_limit)?;
        let updated_row_bytes = decoded_row_bytes(&updated_row)?;
        statement_bytes = statement_bytes
            .checked_add(mutation_bytes)
            .and_then(|bytes| bytes.checked_add(updated_row_bytes))
            .ok_or_else(resource_limit)?;
        let entry = CurrentRowEntry::new(
            dependency,
            &encoded_key,
            prepared.encoded_handle,
            Some(updated_row),
        )?;
        pending.push(PendingPut {
            key: prepared.key,
            encoded_key,
            value,
            entry: Some(entry),
            mutation_bytes,
        });
    }
    if pending.len() > usize::from(plan.mutation().maximum_rows())
        || statement_bytes > plan.bounds().maximum_workspace_bytes
    {
        return Err(resource_limit());
    }
    let replacements = pending
        .iter_mut()
        .map(|pending| {
            Ok((
                pending.encoded_key.clone(),
                pending.entry.take().ok_or(Error::RuntimeInvariant)?,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    let retained_bytes = workspace.validate_install(&replacements, 0)?;

    let mutation_count = pending.len();
    let mutation_bytes = pending.iter().try_fold(0_u64, |total, pending| {
        total
            .checked_add(pending.mutation_bytes)
            .ok_or_else(resource_limit)
    })?;
    let final_mutation_count = checked_usize_add(
        workspace.usage.mutation_count,
        mutation_count,
        MAX_TPCC_TRANSACTION_LOCKED_ROWS,
    )?;
    let final_mutation_bytes = checked_u64_add(
        workspace.usage.mutation_bytes,
        mutation_bytes,
        MAX_TPCC_RUN_WORKSPACE_BYTES,
    )?;
    for pending in pending {
        transaction.put(pending.key, pending.value)?;
        workspace.usage.mutation_count = workspace
            .usage
            .mutation_count
            .checked_add(1)
            .ok_or_else(resource_limit)?;
        workspace.usage.mutation_bytes = workspace
            .usage
            .mutation_bytes
            .checked_add(pending.mutation_bytes)
            .ok_or_else(resource_limit)?;
    }
    workspace.install(replacements, retained_bytes);
    debug_assert_eq!(workspace.usage.mutation_count, final_mutation_count);
    debug_assert_eq!(workspace.usage.mutation_bytes, final_mutation_bytes);

    TypedQueryResult::affected(
        plan,
        u64::try_from(mutation_count).map_err(|_| Error::RuntimeInvariant)?,
    )
}

struct PendingPut {
    key: Key,
    encoded_key: Vec<u8>,
    value: Vec<u8>,
    entry: Option<CurrentRowEntry>,
    mutation_bytes: u64,
}

struct PreparedLockKey {
    key: Key,
    encoded_handle: Vec<u8>,
    input_index: u16,
}

fn prepare_lock_keys(
    codec: TableGroupKeyCodec,
    plan: &LocalTpccPlan,
    dependency: &BoundCatalogDependency,
    handles: &[RowHandle],
) -> Result<(Vec<PreparedLockKey>, Vec<u16>, u64, u64)> {
    if handles.len() > usize::from(plan.lock().maximum_keys())
        || handles.len() > usize::from(u16::MAX)
    {
        return Err(resource_limit());
    }
    let mut prepared = Vec::with_capacity(handles.len());
    let mut prepared_bytes = usize_to_u64(
        handles
            .len()
            .checked_mul(size_of::<PreparedLockKey>() + size_of::<u16>())
            .ok_or_else(resource_limit)?,
    )?;
    for (input_index, handle) in handles.iter().enumerate() {
        let encoded_handle =
            encode_row_handle(&dependency.primary_columns, handle).map_err(map_codec_error)?;
        let key = codec
            .row_key(
                dependency.table_id,
                dependency.partition_id,
                &encoded_handle,
            )
            .map_err(map_codec_error)?;
        let owner = codec.decode_owner(&key).map_err(|_| corrupt_row())?;
        if !matches!(
            owner.kind(),
            KeyOwnerKind::Row {
                table_id,
                partition_id,
                encoded_handle: owner_handle,
            } if *table_id == dependency.table_id
                && *partition_id == dependency.partition_id
                && owner_handle == &encoded_handle
        ) {
            return Err(corrupt_row());
        }
        let handle_bytes = usize_to_u64(encoded_handle.capacity())?;
        prepared_bytes = prepared_bytes
            .checked_add(usize_to_u64(key.len())?)
            .and_then(|bytes| bytes.checked_add(handle_bytes))
            .ok_or_else(resource_limit)?;
        prepared.push(PreparedLockKey {
            key,
            encoded_handle,
            input_index: u16::try_from(input_index).map_err(|_| resource_limit())?,
        });
    }

    prepared.sort_unstable_by(|left, right| left.key.as_encoded().cmp(right.key.as_encoded()));
    let mut input_to_unique = vec![0_u16; handles.len()];
    let mut unique_index = 0_u16;
    for index in 0..prepared.len() {
        if index != 0 && prepared[index - 1].key != prepared[index].key {
            unique_index = unique_index.checked_add(1).ok_or_else(resource_limit)?;
        }
        input_to_unique[usize::from(prepared[index].input_index)] = unique_index;
    }
    prepared.dedup_by(|right, left| right.key == left.key);
    let request_bytes = prepared.iter().try_fold(0_u64, |bytes, prepared| {
        bytes
            .checked_add(usize_to_u64(prepared.key.len())?)
            .ok_or_else(resource_limit)
    })?;
    if prepared.len() > usize::from(plan.lock().maximum_keys())
        || prepared_bytes > plan.bounds().maximum_workspace_bytes
    {
        return Err(resource_limit());
    }
    Ok((prepared, input_to_unique, request_bytes, prepared_bytes))
}

fn validate_parameters(plan: &LocalTpccPlan, parameters: &TypedParameters) -> Result<()> {
    if parameters.layout() != plan.parameters()
        || parameters.values().len() != plan.bounds().parameter_count
    {
        return Err(Error::RuntimeInvariant);
    }
    Ok(())
}

fn validate_lock_shape(
    plan: &LocalTpccPlan,
    parameters: &TypedParameters,
    handles: &[RowHandle],
) -> Result<()> {
    let expected_operator = match plan.id() {
        TpccRunStatementId::NewOrderSelectDistrictForUpdate
        | TpccRunStatementId::PaymentSelectCustomerForUpdate
        | TpccRunStatementId::PaymentUpdateDistrict
        | TpccRunStatementId::PaymentUpdateWarehouse
        | TpccRunStatementId::DeliveryUpdateCustomer => {
            LocalAccessOperator::PrimaryPointLockCurrentValue
        }
        TpccRunStatementId::NewOrderSelectStock(_)
        | TpccRunStatementId::DeliveryUpdateOrders
        | TpccRunStatementId::DeliveryUpdateOrderLines => {
            LocalAccessOperator::PrimaryBatchLockCurrentValue
        }
        TpccRunStatementId::DeliverySelectNewOrderForUpdate => {
            LocalAccessOperator::PrimaryPointLockCurrentValue
        }
        _ => return Err(Error::RuntimeInvariant),
    };
    if !matches!(plan.lock(), LockPolicy::AcquireCurrentValue { .. })
        || !plan.operators().contains(&expected_operator)
    {
        return Err(Error::RuntimeInvariant);
    }

    match plan.id() {
        TpccRunStatementId::NewOrderSelectDistrictForUpdate => require_exact_handle(
            handles,
            &[parameter_int(parameters, 1)?, parameter_int(parameters, 0)?],
        ),
        TpccRunStatementId::NewOrderSelectStock(count) => {
            if handles.len() != usize::from(count.get()) {
                return Err(Error::RuntimeInvariant);
            }
            for (index, handle) in handles.iter().enumerate() {
                let offset = index * 2;
                require_handle(
                    handle,
                    &[
                        parameter_int(parameters, offset)?,
                        parameter_int(parameters, offset + 1)?,
                    ],
                )?;
            }
            Ok(())
        }
        TpccRunStatementId::PaymentSelectCustomerForUpdate => require_exact_handle(
            handles,
            &[
                parameter_int(parameters, 0)?,
                parameter_int(parameters, 1)?,
                parameter_int(parameters, 2)?,
            ],
        ),
        TpccRunStatementId::DeliverySelectNewOrderForUpdate => {
            if handles.len() > 1 {
                return Err(Error::RuntimeInvariant);
            }
            if let Some(handle) = handles.first() {
                let values = clustered_ints(handle)?;
                if values.len() != 3
                    || values[0] != parameter_int(parameters, 0)?
                    || values[1] != parameter_int(parameters, 1)?
                    || values[2] <= 0
                {
                    return Err(Error::RuntimeInvariant);
                }
            }
            Ok(())
        }
        TpccRunStatementId::PaymentUpdateDistrict
        | TpccRunStatementId::PaymentUpdateWarehouse
        | TpccRunStatementId::DeliveryUpdateCustomer
        | TpccRunStatementId::DeliveryUpdateOrders
        | TpccRunStatementId::DeliveryUpdateOrderLines => {
            validate_update_handles(plan, parameters, handles)
        }
        _ => Err(Error::RuntimeInvariant),
    }
}

fn validate_update_plan(plan: &LocalTpccPlan) -> Result<()> {
    if !matches!(plan.mutation(), MutationPolicy::Put { .. }) {
        return Err(Error::RuntimeInvariant);
    }
    match plan.id() {
        TpccRunStatementId::NewOrderUpdateDistrict
        | TpccRunStatementId::NewOrderUpdateStock
        | TpccRunStatementId::PaymentUpdateDistrict
        | TpccRunStatementId::PaymentUpdateWarehouse
        | TpccRunStatementId::PaymentUpdateCustomerWithData
        | TpccRunStatementId::PaymentUpdateCustomer
        | TpccRunStatementId::DeliveryUpdateOrders
        | TpccRunStatementId::DeliveryUpdateOrderLines
        | TpccRunStatementId::DeliveryUpdateCustomer => Ok(()),
        _ => Err(Error::RuntimeInvariant),
    }
}

fn validate_update_handles(
    plan: &LocalTpccPlan,
    parameters: &TypedParameters,
    handles: &[RowHandle],
) -> Result<()> {
    match plan.id() {
        TpccRunStatementId::NewOrderUpdateDistrict => require_exact_handle(
            handles,
            &[parameter_int(parameters, 2)?, parameter_int(parameters, 1)?],
        ),
        TpccRunStatementId::NewOrderUpdateStock => require_exact_handle(
            handles,
            &[parameter_int(parameters, 4)?, parameter_int(parameters, 3)?],
        ),
        TpccRunStatementId::PaymentUpdateDistrict => require_exact_handle(
            handles,
            &[parameter_int(parameters, 1)?, parameter_int(parameters, 2)?],
        ),
        TpccRunStatementId::PaymentUpdateWarehouse => {
            require_exact_handle(handles, &[parameter_int(parameters, 1)?])
        }
        TpccRunStatementId::PaymentUpdateCustomerWithData => require_exact_handle(
            handles,
            &[
                parameter_int(parameters, 3)?,
                parameter_int(parameters, 4)?,
                parameter_int(parameters, 5)?,
            ],
        ),
        TpccRunStatementId::PaymentUpdateCustomer => require_exact_handle(
            handles,
            &[
                parameter_int(parameters, 2)?,
                parameter_int(parameters, 3)?,
                parameter_int(parameters, 4)?,
            ],
        ),
        TpccRunStatementId::DeliveryUpdateOrders => {
            let expected = delivery_order_handles(parameters, 1)?;
            require_same_handle_set(handles, &expected)
        }
        TpccRunStatementId::DeliveryUpdateOrderLines => {
            if handles.len() > 150 {
                return Err(resource_limit());
            }
            let prefixes = delivery_order_handles(parameters, 1)?;
            let mut seen = BTreeMap::new();
            for handle in handles {
                let values = clustered_ints(handle)?;
                if values.len() != 4
                    || values[3] < 1
                    || values[3] > 15
                    || !prefixes.iter().any(|prefix| values[..3] == prefix[..])
                    || seen.insert(values, ()).is_some()
                {
                    return Err(Error::RuntimeInvariant);
                }
            }
            Ok(())
        }
        TpccRunStatementId::DeliveryUpdateCustomer => require_exact_handle(
            handles,
            &[
                parameter_int(parameters, 1)?,
                parameter_int(parameters, 2)?,
                parameter_int(parameters, 3)?,
            ],
        ),
        _ => Err(Error::RuntimeInvariant),
    }
}

fn delivery_order_handles(
    parameters: &TypedParameters,
    prefix_count: usize,
) -> Result<Vec<Vec<i64>>> {
    let mut handles = Vec::with_capacity(10);
    for tuple in 0..10 {
        let offset = prefix_count + tuple * 3;
        let warehouse_id = parameter_int(parameters, offset)?;
        let district_id = parameter_int(parameters, offset + 1)?;
        let order_id = parameter_int(parameters, offset + 2)?;
        if order_id != 0 {
            handles.push(vec![warehouse_id, district_id, order_id]);
        }
    }
    Ok(handles)
}

fn require_exact_handle(handles: &[RowHandle], expected: &[i64]) -> Result<()> {
    if handles.len() != 1 {
        return Err(Error::RuntimeInvariant);
    }
    require_handle(&handles[0], expected)
}

fn require_handle(handle: &RowHandle, expected: &[i64]) -> Result<()> {
    if clustered_ints(handle)? == expected {
        Ok(())
    } else {
        Err(Error::RuntimeInvariant)
    }
}

fn require_same_handle_set(handles: &[RowHandle], expected: &[Vec<i64>]) -> Result<()> {
    if handles.len() != expected.len() {
        return Err(Error::RuntimeInvariant);
    }
    let mut actual = handles
        .iter()
        .map(clustered_ints)
        .collect::<Result<Vec<_>>>()?;
    actual.sort_unstable();
    let mut expected = expected.to_vec();
    expected.sort_unstable();
    if actual == expected {
        Ok(())
    } else {
        Err(Error::RuntimeInvariant)
    }
}

fn clustered_ints(handle: &RowHandle) -> Result<Vec<i64>> {
    let RowHandle::Clustered(values) = handle else {
        return Err(Error::RuntimeInvariant);
    };
    values
        .iter()
        .map(|value| match value {
            Datum::Int(value) => Ok(*value),
            _ => Err(Error::RuntimeInvariant),
        })
        .collect()
}

fn apply_assignment(
    plan: &LocalTpccPlan,
    dependency: &BoundCatalogDependency,
    parameters: &TypedParameters,
    current: &DecodedRow,
) -> Result<DecodedRow> {
    let mut values = current.values().to_vec();
    match plan.id() {
        TpccRunStatementId::NewOrderUpdateDistrict => {
            let prior = parameter_int(parameters, 0)?;
            if row_int(current, dependency, "d_next_o_id")? != prior {
                return Err(invalid_value());
            }
            replace(
                &mut values,
                dependency,
                "d_next_o_id",
                Datum::Int(prior.checked_add(1).ok_or_else(invalid_value)?),
            )?;
        }
        TpccRunStatementId::NewOrderUpdateStock => {
            let order_quantity = parameter_int(parameters, 1)?;
            let mut expected_quantity = row_int(current, dependency, "s_quantity")?
                .checked_sub(order_quantity)
                .ok_or_else(invalid_value)?;
            if expected_quantity < 10 {
                expected_quantity = expected_quantity
                    .checked_add(91)
                    .ok_or_else(invalid_value)?;
            }
            if parameter_int(parameters, 0)? != expected_quantity {
                return Err(invalid_value());
            }
            replace(
                &mut values,
                dependency,
                "s_quantity",
                Datum::Int(expected_quantity),
            )?;
            replace(
                &mut values,
                dependency,
                "s_ytd",
                Datum::Int(
                    row_int(current, dependency, "s_ytd")?
                        .checked_add(order_quantity)
                        .ok_or_else(invalid_value)?,
                ),
            )?;
            replace(
                &mut values,
                dependency,
                "s_order_cnt",
                Datum::Int(
                    row_int(current, dependency, "s_order_cnt")?
                        .checked_add(1)
                        .ok_or_else(invalid_value)?,
                ),
            )?;
            replace(
                &mut values,
                dependency,
                "s_remote_cnt",
                Datum::Int(
                    row_int(current, dependency, "s_remote_cnt")?
                        .checked_add(parameter_int(parameters, 2)?)
                        .ok_or_else(invalid_value)?,
                ),
            )?;
        }
        TpccRunStatementId::PaymentUpdateDistrict => replace_decimal_add(
            &mut values,
            current,
            dependency,
            "d_ytd",
            parameter_decimal(parameters, 0)?,
        )?,
        TpccRunStatementId::PaymentUpdateWarehouse => replace_decimal_add(
            &mut values,
            current,
            dependency,
            "w_ytd",
            parameter_decimal(parameters, 0)?,
        )?,
        TpccRunStatementId::PaymentUpdateCustomerWithData => {
            apply_customer_payment(&mut values, current, dependency, parameters)?;
            replace(
                &mut values,
                dependency,
                "c_data",
                parameter_datum(parameters, 2)?.clone(),
            )?;
        }
        TpccRunStatementId::PaymentUpdateCustomer => {
            apply_customer_payment(&mut values, current, dependency, parameters)?;
        }
        TpccRunStatementId::DeliveryUpdateOrders => replace(
            &mut values,
            dependency,
            "o_carrier_id",
            parameter_datum(parameters, 0)?.clone(),
        )?,
        TpccRunStatementId::DeliveryUpdateOrderLines => replace(
            &mut values,
            dependency,
            "ol_delivery_d",
            parameter_datum(parameters, 0)?.clone(),
        )?,
        TpccRunStatementId::DeliveryUpdateCustomer => {
            replace_decimal_add(
                &mut values,
                current,
                dependency,
                "c_balance",
                parameter_decimal(parameters, 0)?,
            )?;
            replace(
                &mut values,
                dependency,
                "c_delivery_cnt",
                Datum::Int(
                    row_int(current, dependency, "c_delivery_cnt")?
                        .checked_add(1)
                        .ok_or_else(invalid_value)?,
                ),
            )?;
        }
        _ => return Err(Error::RuntimeInvariant),
    }
    DecodedRow::from_values(dependency, current.handle().clone(), values)
}

fn apply_customer_payment(
    values: &mut [Datum],
    current: &DecodedRow,
    dependency: &BoundCatalogDependency,
    parameters: &TypedParameters,
) -> Result<()> {
    replace_decimal_sub(
        values,
        current,
        dependency,
        "c_balance",
        parameter_decimal(parameters, 0)?,
    )?;
    replace_decimal_add(
        values,
        current,
        dependency,
        "c_ytd_payment",
        parameter_decimal(parameters, 1)?,
    )?;
    replace(
        values,
        dependency,
        "c_payment_cnt",
        Datum::Int(
            row_int(current, dependency, "c_payment_cnt")?
                .checked_add(1)
                .ok_or_else(invalid_value)?,
        ),
    )
}

fn replace_decimal_add(
    values: &mut [Datum],
    current: &DecodedRow,
    dependency: &BoundCatalogDependency,
    name: &'static str,
    parameter: Decimal,
) -> Result<()> {
    let current = row_decimal(current, dependency, name)?;
    let value = checked_decimal(&current + &parameter)?;
    replace(values, dependency, name, Datum::Decimal(value))
}

fn replace_decimal_sub(
    values: &mut [Datum],
    current: &DecodedRow,
    dependency: &BoundCatalogDependency,
    name: &'static str,
    parameter: Decimal,
) -> Result<()> {
    let current = row_decimal(current, dependency, name)?;
    let value = checked_decimal(&current - &parameter)?;
    replace(values, dependency, name, Datum::Decimal(value))
}

fn checked_decimal(value: DecimalResult<Decimal>) -> Result<Decimal> {
    match value {
        DecimalResult::Ok(value) => Ok(value),
        DecimalResult::Truncated(_) | DecimalResult::Overflow(_) => Err(invalid_value()),
    }
}

fn replace(
    values: &mut [Datum],
    dependency: &BoundCatalogDependency,
    name: &'static str,
    value: Datum,
) -> Result<()> {
    let column = column(dependency, name)?;
    let index = usize::from(
        column
            .ordinal
            .checked_sub(1)
            .ok_or(Error::RuntimeInvariant)?,
    );
    if dependency
        .row_columns
        .get(index)
        .is_none_or(|descriptor| descriptor.column_id() != column.object_id)
    {
        return Err(Error::RuntimeInvariant);
    }
    *values.get_mut(index).ok_or(Error::RuntimeInvariant)? = value;
    Ok(())
}

fn row_int(
    row: &DecodedRow,
    dependency: &BoundCatalogDependency,
    name: &'static str,
) -> Result<i64> {
    match row.value(dependency, column(dependency, name)?)? {
        Datum::Int(value) => Ok(*value),
        Datum::Null | Datum::Bytes(_) | Datum::Decimal(_) | Datum::DateTime(_) => {
            Err(corrupt_row())
        }
    }
}

fn row_decimal(
    row: &DecodedRow,
    dependency: &BoundCatalogDependency,
    name: &'static str,
) -> Result<Decimal> {
    match row.value(dependency, column(dependency, name)?)? {
        Datum::Decimal(value) => Ok(*value),
        Datum::Null | Datum::Bytes(_) | Datum::Int(_) | Datum::DateTime(_) => Err(corrupt_row()),
    }
}

fn column(dependency: &BoundCatalogDependency, name: &'static str) -> Result<BoundColumn> {
    dependency
        .columns
        .iter()
        .find(|column| column.name == name)
        .copied()
        .ok_or(Error::RuntimeInvariant)
}

fn parameter_datum(parameters: &TypedParameters, index: usize) -> Result<&Datum> {
    parameters
        .values()
        .get(index)
        .map(|parameter| parameter.datum())
        .ok_or(Error::RuntimeInvariant)
}

fn parameter_int(parameters: &TypedParameters, index: usize) -> Result<i64> {
    match parameter_datum(parameters, index)? {
        Datum::Int(value) => Ok(*value),
        _ => Err(Error::RuntimeInvariant),
    }
}

fn parameter_decimal(parameters: &TypedParameters, index: usize) -> Result<Decimal> {
    match parameter_datum(parameters, index)? {
        Datum::Decimal(value) => Ok(*value),
        _ => Err(Error::RuntimeInvariant),
    }
}

fn validate_key_columns_unchanged(
    dependency: &BoundCatalogDependency,
    current: &DecodedRow,
    updated: &DecodedRow,
) -> Result<()> {
    for column in &dependency.primary_columns {
        require_column_unchanged(dependency, current, updated, column.column_id())?;
    }
    for index in &dependency.secondary_indexes {
        for column_id in &index.column_ids {
            require_column_unchanged(dependency, current, updated, *column_id)?;
        }
    }
    Ok(())
}

fn require_column_unchanged(
    dependency: &BoundCatalogDependency,
    current: &DecodedRow,
    updated: &DecodedRow,
    column_id: u64,
) -> Result<()> {
    let index = dependency
        .row_columns
        .iter()
        .position(|column| column.column_id() == column_id)
        .ok_or(Error::RuntimeInvariant)?;
    if current.values().get(index) != updated.values().get(index) {
        return Err(Error::RuntimeInvariant);
    }
    Ok(())
}

fn decoded_row_bytes(row: &DecodedRow) -> Result<u64> {
    let mut bytes = usize_to_u64(size_of::<DecodedRow>())?
        .checked_add(usize_to_u64(size_of_val(row.values()))?)
        .ok_or_else(resource_limit)?;
    for value in row.values() {
        if let Datum::Bytes(value) = value {
            bytes = bytes
                .checked_add(usize_to_u64(value.capacity())?)
                .ok_or_else(resource_limit)?;
        }
    }
    if let RowHandle::Clustered(values) = row.handle() {
        bytes = bytes
            .checked_add(usize_to_u64(
                values
                    .capacity()
                    .checked_mul(size_of::<Datum>())
                    .ok_or_else(resource_limit)?,
            )?)
            .ok_or_else(resource_limit)?;
        for value in values {
            if let Datum::Bytes(value) = value {
                bytes = bytes
                    .checked_add(usize_to_u64(value.capacity())?)
                    .ok_or_else(resource_limit)?;
            }
        }
    }
    Ok(bytes)
}

fn checked_usize_add(current: usize, added: usize, maximum: usize) -> Result<usize> {
    let value = current.checked_add(added).ok_or_else(resource_limit)?;
    if value > maximum {
        return Err(resource_limit());
    }
    Ok(value)
}

fn checked_u64_add(current: u64, added: u64, maximum: u64) -> Result<u64> {
    let value = current.checked_add(added).ok_or_else(resource_limit)?;
    if value > maximum {
        return Err(resource_limit());
    }
    Ok(value)
}

fn usize_to_u64(value: usize) -> Result<u64> {
    u64::try_from(value).map_err(|_| resource_limit())
}

fn map_codec_error(error: crate::storage::table_group_codec::Error) -> Error {
    let kind = match error {
        crate::storage::table_group_codec::Error::EncodedLengthOverflow
        | crate::storage::table_group_codec::Error::KeyTooLong
        | crate::storage::table_group_codec::Error::ValueTooLong => RowErrorKind::ResourceLimit,
        _ => RowErrorKind::InvalidValue,
    };
    Error::Row { kind }
}

fn invalid_value() -> Error {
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
    Error::InvalidInput {
        class: ErrorClass::ResourceLimit,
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
    use txn_types::{KvPair, TimeStamp};

    use super::*;
    use crate::{
        embedded_sql::{
            catalog::snapshot::CatalogSnapshot,
            executor::CommitEvidence,
            tpcc::{
                run::inventory::NewOrderLineCount,
                schema::{TPCC_TABLES, table_schema},
            },
        },
        storage::{
            local_txn::{
                PessimisticLockBatchResult, PinnedTableGroup, PostApplyPinStatus, ScanRequest,
            },
            table_group_codec::{ColumnTypeTag, encode_row_value},
        },
    };

    #[derive(Clone, Debug)]
    struct LockTrace {
        keys: Vec<Vec<u8>>,
        primary: Vec<u8>,
        for_update_ts: TimeStamp,
        lock_ttl_millis: u64,
        wait_timeout_millis: Option<u64>,
    }

    struct FakeTransaction {
        group: PinnedTableGroup,
        start_ts: TimeStamp,
        lock_values: BTreeMap<Vec<u8>, Vec<u8>>,
        snapshot_values: BTreeMap<Vec<u8>, Vec<u8>>,
        lock_traces: Vec<LockTrace>,
        locked_keys: BTreeSet<Vec<u8>>,
        puts: BTreeMap<Vec<u8>, Vec<u8>>,
        get_count: usize,
        put_attempts: usize,
        fail_put_on: Option<usize>,
        reverse_lock_results: bool,
        lock_result_for_update_ts: Option<TimeStamp>,
        rollbacks: Arc<AtomicUsize>,
    }

    impl FakeTransaction {
        fn new(catalog: &CatalogSnapshot) -> Self {
            Self {
                group: PinnedTableGroup::for_test(1, 1, catalog.versions().metadata, 1),
                start_ts: TimeStamp::new(100),
                lock_values: BTreeMap::new(),
                snapshot_values: BTreeMap::new(),
                lock_traces: Vec::new(),
                locked_keys: BTreeSet::new(),
                puts: BTreeMap::new(),
                get_count: 0,
                put_attempts: 0,
                fail_put_on: None,
                reverse_lock_results: false,
                lock_result_for_update_ts: None,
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
            self.get_count += 1;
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
            let keys = request.encoded_keys_for_test();
            let primary = request.primary_key_for_test().as_encoded().to_vec();
            let mut values = keys
                .iter()
                .map(|key| self.lock_values.get(key).cloned())
                .collect::<Vec<_>>();
            if self.reverse_lock_results {
                values.reverse();
            }
            self.locked_keys.extend(keys.iter().cloned());
            self.lock_traces.push(LockTrace {
                keys,
                primary,
                for_update_ts: request.for_update_ts(),
                lock_ttl_millis: request.lock_ttl_millis(),
                wait_timeout_millis: request.wait_timeout_millis(),
            });
            let result = match self.lock_result_for_update_ts {
                Some(for_update_ts) => PessimisticLockBatchResult::for_test_with_for_update_ts(
                    &request,
                    values,
                    MAX_TPCC_RUN_WORKSPACE_BYTES,
                    for_update_ts,
                ),
                None => PessimisticLockBatchResult::for_test(
                    &request,
                    values,
                    MAX_TPCC_RUN_WORKSPACE_BYTES,
                ),
            }
            .map_err(|_| Error::RuntimeInvariant);
            Box::pin(futures::future::ready(result))
        }

        fn put(&mut self, key: Key, value: Vec<u8>) -> Result<()> {
            self.put_attempts += 1;
            if self.fail_put_on == Some(self.put_attempts) {
                return Err(Error::RuntimeInvariant);
            }
            self.puts.insert(key.as_encoded().to_vec(), value);
            Ok(())
        }

        fn insert(&mut self, _key: Key, _value: Vec<u8>) -> Result<()> {
            Err(Error::RuntimeInvariant)
        }

        fn delete(&mut self, _key: Key) -> Result<()> {
            Err(Error::RuntimeInvariant)
        }

        fn commit(self: Box<Self>) -> BoxFuture<'static, Result<CommitEvidence>> {
            Box::pin(futures::future::ready(
                if self.locked_keys == self.puts.keys().cloned().collect() {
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

    fn parameters<'a>(
        plan: &LocalTpccPlan,
        values: impl IntoIterator<Item = ValueInner<'a>>,
    ) -> TypedParameters {
        TypedParameters::own(plan.parameters(), values, 1024 * 1024).unwrap()
    }

    fn handle(values: &[i64]) -> RowHandle {
        RowHandle::clustered(values.iter().copied().map(Datum::Int).collect()).unwrap()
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
        (key.as_encoded().to_vec(), value)
    }

    fn decode_put(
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
            transaction.puts.get(key.as_encoded()).unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn fragmented_update_keys_use_the_transaction_fragment_codec() {
        let catalog = CatalogSnapshot::for_test_with_fragmented_tables(
            &TPCC_TABLES.iter().collect::<Vec<_>>(),
        );
        let plan = plan(&catalog, TpccRunStatementId::PaymentUpdateDistrict);
        let group = PinnedTableGroup::for_fragment_test(1, 1, 4, catalog.versions().metadata, 5);
        let codec = plan.catalog().data_codec(&group).unwrap();
        let dependency = &plan.dependencies()[0];

        let (prepared, ..) =
            prepare_lock_keys(codec, &plan, dependency, &[handle(&[1, 2])]).unwrap();
        assert_eq!(prepared.len(), 1);
        codec.decode_owner(&prepared[0].key).unwrap();
        TableGroupKeyCodec::for_fragment(1, 1, 0)
            .unwrap()
            .decode_owner(&prepared[0].key)
            .unwrap_err();
    }

    #[test]
    fn wait_then_update_uses_lock_current_value_without_snapshot_get() {
        let catalog = catalog();
        let plan = plan(&catalog, TpccRunStatementId::PaymentUpdateDistrict);
        let row_handle = handle(&[1, 2]);
        let (key, latest) = encoded_row(
            &plan,
            &row_handle,
            &[("d_ytd", Datum::Decimal(decimal("10.00")))],
        );
        let (_, stale) = encoded_row(
            &plan,
            &row_handle,
            &[("d_ytd", Datum::Decimal(decimal("1.00")))],
        );
        let mut transaction = FakeTransaction::new(&catalog);
        transaction.lock_values.insert(key.clone(), latest);
        transaction.snapshot_values.insert(key.clone(), stale);
        let parameters = parameters(
            &plan,
            [
                ValueInner::Bytes(b"2.00"),
                ValueInner::Int(1),
                ValueInner::Int(2),
            ],
        );
        let mut context = TpccTransactionContext::default();
        let mut workspace = CurrentValueWorkspace::default();

        let result = block_on(execute_update(
            &mut context,
            &mut transaction,
            &plan,
            &mut workspace,
            &parameters,
            0,
            std::slice::from_ref(&row_handle),
        ))
        .unwrap();
        assert_eq!(result.affected_rows(), 1);
        assert_eq!(transaction.get_count, 0);
        assert_eq!(transaction.lock_traces.len(), 1);
        let trace = &transaction.lock_traces[0];
        assert_eq!(trace.keys, vec![key.clone()]);
        assert_eq!(trace.primary, key);
        assert_eq!(trace.for_update_ts, TimeStamp::new(100));
        assert_eq!(trace.lock_ttl_millis, TPCC_LOCK_TTL_MILLIS);
        assert_eq!(
            trace.wait_timeout_millis,
            Some(TPCC_LOCK_WAIT_TIMEOUT_MILLIS)
        );
        let updated = decode_put(&transaction, &plan, &row_handle);
        assert_eq!(
            updated
                .value(
                    &plan.dependencies()[0],
                    column(&plan.dependencies()[0], "d_ytd").unwrap()
                )
                .unwrap(),
            &Datum::Decimal(decimal("12.00"))
        );
        assert_eq!(workspace.usage().mutation_count(), 1);
        assert!(workspace.usage().mutation_bytes() > 0);
        let retained_row_bytes = workspace
            .rows
            .values()
            .map(|entry| entry.retained_bytes)
            .sum::<u64>();
        let retained_primary_key_bytes = u64::try_from(
            workspace
                .primary_key
                .as_ref()
                .expect("lock acquisition installs the primary key")
                .len(),
        )
        .unwrap();
        assert_eq!(
            workspace.retained_bytes,
            retained_row_bytes + retained_primary_key_bytes
        );
        block_on(Box::new(transaction).commit()).unwrap();
    }

    #[test]
    fn existing_current_value_update_reuses_fixed_primary_without_relocking() {
        let catalog = catalog();
        let select = plan(
            &catalog,
            TpccRunStatementId::NewOrderSelectDistrictForUpdate,
        );
        let update = plan(&catalog, TpccRunStatementId::NewOrderUpdateDistrict);
        let row_handle = handle(&[1, 2]);
        let (key, value) = encoded_row(&update, &row_handle, &[("d_next_o_id", Datum::Int(3_001))]);
        let mut transaction = FakeTransaction::new(&catalog);
        transaction.lock_values.insert(key.clone(), value);
        let select_parameters = parameters(&select, [ValueInner::Int(2), ValueInner::Int(1)]);
        let update_parameters = parameters(
            &update,
            [
                ValueInner::Int(3_001),
                ValueInner::Int(2),
                ValueInner::Int(1),
            ],
        );
        let mut context = TpccTransactionContext::default();
        let mut workspace = CurrentValueWorkspace::default();

        let locked = block_on(lock_current_rows(
            &mut context,
            &mut transaction,
            &select,
            &mut workspace,
            &select_parameters,
            0,
            std::slice::from_ref(&row_handle),
        ))
        .unwrap();
        assert_eq!(locked.input_count(), 1);
        assert_eq!(locked.unique_key_count(), 1);
        assert!(locked.row_for_input(&workspace, 0).unwrap().is_some());
        block_on(execute_update(
            &mut context,
            &mut transaction,
            &update,
            &mut workspace,
            &update_parameters,
            0,
            std::slice::from_ref(&row_handle),
        ))
        .unwrap();

        assert_eq!(transaction.lock_traces.len(), 1);
        assert_eq!(transaction.lock_traces[0].primary, key);
        assert_eq!(transaction.get_count, 0);
        let updated = decode_put(&transaction, &update, &row_handle);
        assert_eq!(
            row_int(&updated, &update.dependencies()[0], "d_next_o_id").unwrap(),
            3_002
        );
        block_on(Box::new(transaction).commit()).unwrap();
    }

    #[test]
    fn duplicate_stock_inputs_lock_once_and_apply_repeated_updates_cumulatively() {
        let catalog = catalog();
        let select = plan(
            &catalog,
            TpccRunStatementId::NewOrderSelectStock(NewOrderLineCount::try_from(5).unwrap()),
        );
        let update = plan(&catalog, TpccRunStatementId::NewOrderUpdateStock);
        let handles = [
            handle(&[1, 2]),
            handle(&[1, 1]),
            handle(&[1, 2]),
            handle(&[1, 3]),
            handle(&[1, 1]),
        ];
        let mut transaction = FakeTransaction::new(&catalog);
        for row_handle in &handles {
            let (key, value) = encoded_row(
                &update,
                row_handle,
                &[
                    ("s_ytd", Datum::Int(0)),
                    ("s_order_cnt", Datum::Int(0)),
                    ("s_remote_cnt", Datum::Int(0)),
                ],
            );
            transaction.lock_values.insert(key, value);
        }
        let select_parameters = parameters(
            &select,
            [
                ValueInner::Int(1),
                ValueInner::Int(2),
                ValueInner::Int(1),
                ValueInner::Int(1),
                ValueInner::Int(1),
                ValueInner::Int(2),
                ValueInner::Int(1),
                ValueInner::Int(3),
                ValueInner::Int(1),
                ValueInner::Int(1),
            ],
        );
        let mut context = TpccTransactionContext::default();
        let mut workspace = CurrentValueWorkspace::default();
        let locked = block_on(lock_current_rows(
            &mut context,
            &mut transaction,
            &select,
            &mut workspace,
            &select_parameters,
            0,
            &handles,
        ))
        .unwrap();
        assert_eq!(locked.input_count(), 5);
        assert_eq!(locked.unique_key_count(), 3);
        assert_eq!(
            locked
                .row_for_input(&workspace, 0)
                .unwrap()
                .unwrap()
                .handle(),
            locked
                .row_for_input(&workspace, 2)
                .unwrap()
                .unwrap()
                .handle()
        );
        assert!(
            transaction.lock_traces[0]
                .keys
                .windows(2)
                .all(|keys| keys[0] < keys[1])
        );

        for (new_quantity, (index, row_handle)) in
            [91, 91, 90, 91, 90].iter().zip(handles.iter().enumerate())
        {
            let update_parameters = parameters(
                &update,
                [
                    ValueInner::Int(*new_quantity),
                    ValueInner::Int(1),
                    ValueInner::Int((index % 2) as i64),
                    ValueInner::Int(clustered_ints(row_handle).unwrap()[1]),
                    ValueInner::Int(1),
                ],
            );
            block_on(execute_update(
                &mut context,
                &mut transaction,
                &update,
                &mut workspace,
                &update_parameters,
                0,
                std::slice::from_ref(row_handle),
            ))
            .unwrap();
        }

        assert_eq!(transaction.lock_traces.len(), 1);
        assert_eq!(transaction.get_count, 0);
        let stock_two = decode_put(&transaction, &update, &handles[0]);
        assert_eq!(
            row_int(&stock_two, &update.dependencies()[0], "s_ytd").unwrap(),
            2
        );
        assert_eq!(
            row_int(&stock_two, &update.dependencies()[0], "s_order_cnt").unwrap(),
            2
        );
        assert_eq!(workspace.usage().input_key_count(), 5);
        assert_eq!(workspace.usage().unique_lock_key_count(), 3);
        assert_eq!(workspace.usage().lock_request_count(), 1);
        assert_eq!(workspace.usage().mutation_count(), 5);
        block_on(Box::new(transaction).commit()).unwrap();
    }

    #[test]
    fn batch_update_sorts_locks_and_preserves_order_index_columns() {
        let catalog = catalog();
        let plan = plan(&catalog, TpccRunStatementId::DeliveryUpdateOrders);
        let mut wire = vec![ValueInner::Int(7)];
        let mut handles = Vec::new();
        for district_id in 1..=10 {
            let order_id = if district_id == 2 || district_id == 9 {
                100 + district_id
            } else {
                0
            };
            wire.extend([
                ValueInner::Int(1),
                ValueInner::Int(district_id),
                ValueInner::Int(order_id),
            ]);
            if order_id != 0 {
                handles.push(handle(&[1, district_id, order_id]));
            }
        }
        handles.reverse();
        let parameters = parameters(&plan, wire);
        let mut transaction = FakeTransaction::new(&catalog);
        for row_handle in &handles {
            let (key, value) = encoded_row(
                &plan,
                row_handle,
                &[("o_c_id", Datum::Int(33)), ("o_carrier_id", Datum::Null)],
            );
            transaction.lock_values.insert(key, value);
        }
        let mut context = TpccTransactionContext::default();
        let mut workspace = CurrentValueWorkspace::default();

        let result = block_on(execute_update(
            &mut context,
            &mut transaction,
            &plan,
            &mut workspace,
            &parameters,
            0,
            &handles,
        ))
        .unwrap();
        assert_eq!(result.affected_rows(), 2);
        assert!(
            transaction.lock_traces[0]
                .keys
                .windows(2)
                .all(|keys| keys[0] < keys[1])
        );
        for row_handle in &handles {
            let updated = decode_put(&transaction, &plan, row_handle);
            assert_eq!(
                row_int(&updated, &plan.dependencies()[0], "o_carrier_id").unwrap(),
                7
            );
            assert_eq!(
                row_int(&updated, &plan.dependencies()[0], "o_c_id").unwrap(),
                33
            );
        }
        assert_eq!(plan.dependencies()[0].secondary_indexes.len(), 1);
        block_on(Box::new(transaction).commit()).unwrap();
    }

    #[test]
    fn payment_updates_reuse_one_primary_and_apply_bad_credit_assignments() {
        let catalog = catalog();
        let district = plan(&catalog, TpccRunStatementId::PaymentUpdateDistrict);
        let warehouse = plan(&catalog, TpccRunStatementId::PaymentUpdateWarehouse);
        let select_customer = plan(&catalog, TpccRunStatementId::PaymentSelectCustomerForUpdate);
        let update_customer = plan(&catalog, TpccRunStatementId::PaymentUpdateCustomerWithData);
        let district_handle = handle(&[1, 2]);
        let warehouse_handle = handle(&[1]);
        let customer_handle = handle(&[1, 2, 3]);
        let district_row = encoded_row(
            &district,
            &district_handle,
            &[("d_ytd", Datum::Decimal(decimal("10.00")))],
        );
        let warehouse_row = encoded_row(
            &warehouse,
            &warehouse_handle,
            &[("w_ytd", Datum::Decimal(decimal("20.00")))],
        );
        let customer_row = encoded_row(
            &update_customer,
            &customer_handle,
            &[
                ("c_first", Datum::Bytes(b"ALICE".to_vec())),
                ("c_balance", Datum::Decimal(decimal("100.00"))),
                ("c_ytd_payment", Datum::Decimal(decimal("10.00"))),
                ("c_payment_cnt", Datum::Int(2)),
                ("c_data", Datum::Bytes(b"old".to_vec())),
            ],
        );
        let mut transaction = FakeTransaction::new(&catalog);
        transaction.lock_result_for_update_ts = Some(TimeStamp::new(120));
        transaction
            .lock_values
            .extend([district_row, warehouse_row, customer_row]);
        let district_parameters = parameters(
            &district,
            [
                ValueInner::Bytes(b"2.00"),
                ValueInner::Int(1),
                ValueInner::Int(2),
            ],
        );
        let warehouse_parameters =
            parameters(&warehouse, [ValueInner::Bytes(b"3.00"), ValueInner::Int(1)]);
        let select_customer_parameters = parameters(
            &select_customer,
            [ValueInner::Int(1), ValueInner::Int(2), ValueInner::Int(3)],
        );
        let update_customer_parameters = parameters(
            &update_customer,
            [
                ValueInner::Bytes(b"5.00"),
                ValueInner::Bytes(b"5.00"),
                ValueInner::Bytes(b"new-data"),
                ValueInner::Int(1),
                ValueInner::Int(2),
                ValueInner::Int(3),
            ],
        );
        let mut context = TpccTransactionContext::default();
        let mut workspace = CurrentValueWorkspace::default();

        block_on(execute_update(
            &mut context,
            &mut transaction,
            &district,
            &mut workspace,
            &district_parameters,
            0,
            std::slice::from_ref(&district_handle),
        ))
        .unwrap();
        block_on(execute_update(
            &mut context,
            &mut transaction,
            &warehouse,
            &mut workspace,
            &warehouse_parameters,
            0,
            std::slice::from_ref(&warehouse_handle),
        ))
        .unwrap();
        block_on(lock_current_rows(
            &mut context,
            &mut transaction,
            &select_customer,
            &mut workspace,
            &select_customer_parameters,
            0,
            std::slice::from_ref(&customer_handle),
        ))
        .unwrap();
        block_on(execute_update(
            &mut context,
            &mut transaction,
            &update_customer,
            &mut workspace,
            &update_customer_parameters,
            0,
            std::slice::from_ref(&customer_handle),
        ))
        .unwrap();

        assert_eq!(transaction.lock_traces.len(), 3);
        let primary = transaction.lock_traces[0].primary.clone();
        assert!(
            transaction
                .lock_traces
                .iter()
                .all(|trace| trace.primary == primary)
        );
        assert_eq!(
            transaction.lock_traces[0].for_update_ts,
            TimeStamp::new(100)
        );
        assert!(
            transaction.lock_traces[1..]
                .iter()
                .all(|trace| trace.for_update_ts == TimeStamp::new(120))
        );
        let district_row = decode_put(&transaction, &district, &district_handle);
        assert_eq!(
            row_decimal(&district_row, &district.dependencies()[0], "d_ytd").unwrap(),
            decimal("12.00")
        );
        let warehouse_row = decode_put(&transaction, &warehouse, &warehouse_handle);
        assert_eq!(
            row_decimal(&warehouse_row, &warehouse.dependencies()[0], "w_ytd").unwrap(),
            decimal("23.00")
        );
        let customer_row = decode_put(&transaction, &update_customer, &customer_handle);
        let dependency = &update_customer.dependencies()[0];
        assert_eq!(
            row_decimal(&customer_row, dependency, "c_balance").unwrap(),
            decimal("95.00")
        );
        assert_eq!(
            row_decimal(&customer_row, dependency, "c_ytd_payment").unwrap(),
            decimal("15.00")
        );
        assert_eq!(
            row_int(&customer_row, dependency, "c_payment_cnt").unwrap(),
            3
        );
        assert_eq!(
            customer_row
                .value(dependency, column(dependency, "c_data").unwrap())
                .unwrap(),
            &Datum::Bytes(b"new-data".to_vec())
        );
        assert_eq!(
            customer_row
                .value(dependency, column(dependency, "c_first").unwrap())
                .unwrap(),
            &Datum::Bytes(b"ALICE".to_vec())
        );
        assert_eq!(dependency.secondary_indexes.len(), 1);
        block_on(Box::new(transaction).commit()).unwrap();
    }

    #[test]
    fn good_credit_customer_update_preserves_data_and_index_columns() {
        let catalog = catalog();
        let select = plan(&catalog, TpccRunStatementId::PaymentSelectCustomerForUpdate);
        let update = plan(&catalog, TpccRunStatementId::PaymentUpdateCustomer);
        let row_handle = handle(&[1, 2, 3]);
        let (key, value) = encoded_row(
            &update,
            &row_handle,
            &[
                ("c_first", Datum::Bytes(b"BOB".to_vec())),
                ("c_balance", Datum::Decimal(decimal("50.00"))),
                ("c_ytd_payment", Datum::Decimal(decimal("5.00"))),
                ("c_payment_cnt", Datum::Int(1)),
                ("c_data", Datum::Bytes(b"unchanged".to_vec())),
            ],
        );
        let mut transaction = FakeTransaction::new(&catalog);
        transaction.lock_values.insert(key, value);
        let select_parameters = parameters(
            &select,
            [ValueInner::Int(1), ValueInner::Int(2), ValueInner::Int(3)],
        );
        let update_parameters = parameters(
            &update,
            [
                ValueInner::Bytes(b"2.00"),
                ValueInner::Bytes(b"2.00"),
                ValueInner::Int(1),
                ValueInner::Int(2),
                ValueInner::Int(3),
            ],
        );
        let mut context = TpccTransactionContext::default();
        let mut workspace = CurrentValueWorkspace::default();
        block_on(lock_current_rows(
            &mut context,
            &mut transaction,
            &select,
            &mut workspace,
            &select_parameters,
            0,
            std::slice::from_ref(&row_handle),
        ))
        .unwrap();
        block_on(execute_update(
            &mut context,
            &mut transaction,
            &update,
            &mut workspace,
            &update_parameters,
            0,
            std::slice::from_ref(&row_handle),
        ))
        .unwrap();

        let updated = decode_put(&transaction, &update, &row_handle);
        let dependency = &update.dependencies()[0];
        assert_eq!(
            row_decimal(&updated, dependency, "c_balance").unwrap(),
            decimal("48.00")
        );
        assert_eq!(
            updated
                .value(dependency, column(dependency, "c_data").unwrap())
                .unwrap(),
            &Datum::Bytes(b"unchanged".to_vec())
        );
        assert_eq!(
            updated
                .value(dependency, column(dependency, "c_first").unwrap())
                .unwrap(),
            &Datum::Bytes(b"BOB".to_vec())
        );
        block_on(Box::new(transaction).commit()).unwrap();
    }

    #[test]
    fn delivery_order_line_and_customer_updates_use_complete_rows() {
        let catalog = catalog();
        let order_lines = plan(&catalog, TpccRunStatementId::DeliveryUpdateOrderLines);
        let customer = plan(&catalog, TpccRunStatementId::DeliveryUpdateCustomer);
        let line_handles = [handle(&[1, 2, 101, 1]), handle(&[1, 2, 101, 2])];
        let customer_handle = handle(&[1, 2, 3]);
        let mut transaction = FakeTransaction::new(&catalog);
        for row_handle in &line_handles {
            let (key, value) = encoded_row(
                &order_lines,
                row_handle,
                &[
                    ("ol_delivery_d", Datum::Null),
                    ("ol_amount", Datum::Decimal(decimal("4.50"))),
                ],
            );
            transaction.lock_values.insert(key, value);
        }
        let customer_row = encoded_row(
            &customer,
            &customer_handle,
            &[
                ("c_balance", Datum::Decimal(decimal("20.00"))),
                ("c_delivery_cnt", Datum::Int(4)),
            ],
        );
        transaction
            .lock_values
            .insert(customer_row.0, customer_row.1);

        let mut line_wire = vec![ValueInner::Bytes(b"2026-07-27 11:12:13")];
        for district_id in 1..=10 {
            line_wire.extend([
                ValueInner::Int(1),
                ValueInner::Int(district_id),
                ValueInner::Int(if district_id == 2 { 101 } else { 0 }),
            ]);
        }
        let line_parameters = parameters(&order_lines, line_wire);
        let customer_parameters = parameters(
            &customer,
            [
                ValueInner::Bytes(b"9.00"),
                ValueInner::Int(1),
                ValueInner::Int(2),
                ValueInner::Int(3),
            ],
        );
        let mut context = TpccTransactionContext::default();
        let mut workspace = CurrentValueWorkspace::default();
        block_on(execute_update(
            &mut context,
            &mut transaction,
            &order_lines,
            &mut workspace,
            &line_parameters,
            0,
            &line_handles,
        ))
        .unwrap();
        block_on(execute_update(
            &mut context,
            &mut transaction,
            &customer,
            &mut workspace,
            &customer_parameters,
            0,
            std::slice::from_ref(&customer_handle),
        ))
        .unwrap();

        assert_eq!(transaction.lock_traces.len(), 2);
        assert_eq!(
            transaction.lock_traces[0].primary,
            transaction.lock_traces[1].primary
        );
        for row_handle in &line_handles {
            let updated = decode_put(&transaction, &order_lines, row_handle);
            let dependency = &order_lines.dependencies()[0];
            assert_eq!(
                updated
                    .value(dependency, column(dependency, "ol_delivery_d").unwrap(),)
                    .unwrap(),
                &Datum::DateTime(datetime("2026-07-27 11:12:13"))
            );
            assert_eq!(
                row_decimal(&updated, dependency, "ol_amount").unwrap(),
                decimal("4.50")
            );
        }
        let updated = decode_put(&transaction, &customer, &customer_handle);
        let dependency = &customer.dependencies()[0];
        assert_eq!(
            row_decimal(&updated, dependency, "c_balance").unwrap(),
            decimal("29.00")
        );
        assert_eq!(row_int(&updated, dependency, "c_delivery_cnt").unwrap(), 5);
        block_on(Box::new(transaction).commit()).unwrap();
    }

    #[test]
    fn overflow_null_and_corrupt_current_rows_fail_before_put_and_require_rollback() {
        let catalog = catalog();
        let plan = plan(&catalog, TpccRunStatementId::PaymentUpdateDistrict);
        let row_handle = handle(&[1, 2]);
        let parameters = parameters(
            &plan,
            [
                ValueInner::Bytes(b"9999.99"),
                ValueInner::Int(1),
                ValueInner::Int(2),
            ],
        );

        for current_value in [
            Some(Datum::Decimal(decimal("9999999999.99"))),
            Some(Datum::Null),
            None,
        ] {
            let mut transaction = FakeTransaction::new(&catalog);
            let (key, value) = match current_value {
                Some(value) => encoded_row(&plan, &row_handle, &[("d_ytd", value)]),
                None => {
                    let (key, _) = encoded_row(&plan, &row_handle, &[]);
                    (key, vec![0xff])
                }
            };
            transaction.lock_values.insert(key, value);
            let rollbacks = Arc::clone(&transaction.rollbacks);
            let mut context = TpccTransactionContext::default();
            let mut workspace = CurrentValueWorkspace::default();
            let error = block_on(execute_update(
                &mut context,
                &mut transaction,
                &plan,
                &mut workspace,
                &parameters,
                0,
                std::slice::from_ref(&row_handle),
            ))
            .unwrap_err();
            assert!(matches!(
                error,
                Error::Row {
                    kind: RowErrorKind::InvalidValue | RowErrorKind::CorruptValue
                }
            ));
            assert!(transaction.puts.is_empty());
            block_on(execute_update(
                &mut context,
                &mut transaction,
                &plan,
                &mut workspace,
                &parameters,
                0,
                std::slice::from_ref(&row_handle),
            ))
            .unwrap_err();
            assert_eq!(transaction.lock_traces.len(), 1);
            block_on(Box::new(transaction).rollback()).unwrap();
            assert_eq!(rollbacks.load(Ordering::SeqCst), 1);
        }
    }

    #[test]
    fn reordered_lock_results_and_partial_put_failure_cannot_commit() {
        let catalog = catalog();
        let plan = plan(&catalog, TpccRunStatementId::DeliveryUpdateOrders);
        let mut wire = vec![ValueInner::Int(7)];
        let mut handles = Vec::new();
        for district_id in 1..=10 {
            let order_id = if district_id <= 2 {
                100 + district_id
            } else {
                0
            };
            wire.extend([
                ValueInner::Int(1),
                ValueInner::Int(district_id),
                ValueInner::Int(order_id),
            ]);
            if order_id != 0 {
                handles.push(handle(&[1, district_id, order_id]));
            }
        }
        let parameters = parameters(&plan, wire);

        let mut reordered = FakeTransaction::new(&catalog);
        reordered.reverse_lock_results = true;
        for row_handle in &handles {
            let (key, value) = encoded_row(&plan, row_handle, &[]);
            reordered.lock_values.insert(key, value);
        }
        let rollbacks = Arc::clone(&reordered.rollbacks);
        let mut context = TpccTransactionContext::default();
        let mut workspace = CurrentValueWorkspace::default();
        assert!(matches!(
            block_on(execute_update(
                &mut context,
                &mut reordered,
                &plan,
                &mut workspace,
                &parameters,
                0,
                &handles,
            )),
            Err(Error::Row {
                kind: RowErrorKind::CorruptValue
            })
        ));
        assert!(reordered.puts.is_empty());
        block_on(Box::new(reordered).rollback()).unwrap();
        assert_eq!(rollbacks.load(Ordering::SeqCst), 1);

        let mut partial = FakeTransaction::new(&catalog);
        partial.fail_put_on = Some(2);
        for row_handle in &handles {
            let (key, value) = encoded_row(&plan, row_handle, &[]);
            partial.lock_values.insert(key, value);
        }
        let rollbacks = Arc::clone(&partial.rollbacks);
        let mut context = TpccTransactionContext::default();
        let mut workspace = CurrentValueWorkspace::default();
        assert!(matches!(
            block_on(execute_update(
                &mut context,
                &mut partial,
                &plan,
                &mut workspace,
                &parameters,
                0,
                &handles,
            )),
            Err(Error::RuntimeInvariant)
        ));
        assert_eq!(partial.puts.len(), 1);
        assert_eq!(workspace.usage().mutation_count(), 1);
        assert!(workspace.usage().mutation_bytes() > 0);
        block_on(execute_update(
            &mut context,
            &mut partial,
            &plan,
            &mut workspace,
            &parameters,
            0,
            &handles,
        ))
        .unwrap_err();
        assert_eq!(partial.lock_traces.len(), 1);
        block_on(Box::new(partial).rollback()).unwrap();
        assert_eq!(rollbacks.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn lock_without_matching_put_is_rejected_at_commit() {
        let catalog = catalog();
        let select = plan(
            &catalog,
            TpccRunStatementId::NewOrderSelectStock(NewOrderLineCount::try_from(5).unwrap()),
        );
        let handles = (1..=5).map(|item| handle(&[1, item])).collect::<Vec<_>>();
        let mut transaction = FakeTransaction::new(&catalog);
        for row_handle in &handles {
            let (key, value) = encoded_row(&select, row_handle, &[]);
            transaction.lock_values.insert(key, value);
        }
        let parameters = parameters(
            &select,
            [
                ValueInner::Int(1),
                ValueInner::Int(1),
                ValueInner::Int(1),
                ValueInner::Int(2),
                ValueInner::Int(1),
                ValueInner::Int(3),
                ValueInner::Int(1),
                ValueInner::Int(4),
                ValueInner::Int(1),
                ValueInner::Int(5),
            ],
        );
        let mut context = TpccTransactionContext::default();
        let mut workspace = CurrentValueWorkspace::default();
        block_on(lock_current_rows(
            &mut context,
            &mut transaction,
            &select,
            &mut workspace,
            &parameters,
            0,
            &handles,
        ))
        .unwrap();

        assert!(matches!(
            block_on(Box::new(transaction).commit()),
            Err(Error::LocalTransactionInvariant)
        ));
    }
}
