// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Fixed streaming evaluators for the twelve frozen TPCC checks.

use std::{convert::TryFrom, mem::size_of};

use tidb_query_datatype::codec::mysql::{Decimal, Res};

use super::{
    CheckPlan, CheckPlanId, MAX_TPCC_CHECK_RESULT_ROWS, MAX_TPCC_WAREHOUSE_ID,
    cursor::{EncodedIndexEntry, EncodedRow, IndexCursor, ScanCursor},
};
use crate::{
    embedded_sql::{
        catalog::{
            records::{CatalogVisibility, TableBundle},
            snapshot::CatalogSnapshot,
        },
        error::{Error, Result},
        executor::{
            ExecutionTransaction, OutputValue, ParameterValue, QueryResult, QueryResultColumns,
        },
        plan::ResultColumnKind,
        tpcc::{
            insert::{primary_columns, table_columns},
            schema::{PrimaryHandleTemplate, TableSchema, table_schema},
        },
        types::{CatalogErrorKind, CheckErrorKind},
    },
    storage::table_group_codec::{
        ColumnDescriptor, Datum, KeyRange, RowHandle, TableGroupKeyCodec, decode_index_value,
        decode_row_handle, decode_row_value, decode_secondary_index_suffix, encode_key_datums,
        encode_row_handle,
    },
};

const DISTRICTS_PER_WAREHOUSE: usize = 10;
const CUSTOMERS_PER_DISTRICT: usize = 3_000;
const CUSTOMERS_PER_WAREHOUSE: usize = DISTRICTS_PER_WAREHOUSE * CUSTOMERS_PER_DISTRICT;

pub(crate) async fn execute(
    plan: &CheckPlan,
    snapshot: &CatalogSnapshot,
    transaction: &mut dyn ExecutionTransaction,
    parameters: &[ParameterValue],
    page_keys: usize,
    page_bytes: u64,
    workspace_bytes: u64,
) -> Result<QueryResult> {
    if !snapshot.matches_data_group(transaction.group()) {
        return Err(catalog_error(CatalogErrorKind::VersionConflict));
    }
    let limits = ScanLimits {
        page_keys,
        page_bytes,
        workspace_bytes,
    };
    let rows = match plan.id() {
        CheckPlanId::TpccCheck01 => check_01(snapshot, transaction, parameters, limits).await?,
        CheckPlanId::TpccCheck02 => check_02(snapshot, transaction, parameters, limits).await?,
        CheckPlanId::TpccCheck03 => check_03(snapshot, transaction, parameters, limits).await?,
        CheckPlanId::TpccCheck04 => check_04(snapshot, transaction, parameters, limits).await?,
        CheckPlanId::TpccCheck05 => check_05(snapshot, transaction, parameters, limits).await?,
        CheckPlanId::TpccCheck06 => check_06(snapshot, transaction, parameters, limits).await?,
        CheckPlanId::TpccCheck07 => check_07(snapshot, transaction, parameters, limits).await?,
        CheckPlanId::TpccCheck08 => check_08(snapshot, transaction, parameters, limits).await?,
        CheckPlanId::TpccCheck09 => check_09(snapshot, transaction, parameters, limits).await?,
        CheckPlanId::TpccCheck10 => check_10(snapshot, transaction, parameters, limits).await?,
        CheckPlanId::TpccCheck11 => check_11(snapshot, transaction, parameters, limits).await?,
        CheckPlanId::TpccCheck12 => check_12(snapshot, transaction, parameters, limits).await?,
    };

    let descriptor = plan.descriptor();
    if descriptor.maximum_result_rows > MAX_TPCC_CHECK_RESULT_ROWS
        || rows.len() > descriptor.maximum_result_rows
        || !matches!(
            plan.id(),
            CheckPlanId::TpccCheck02 | CheckPlanId::TpccCheck03
        ) && rows.len() != 1
        || rows.iter().any(|row| row.len() != 1)
        || rows.iter().any(|row| {
            !result_value_matches(
                descriptor.result.columns[0].kind,
                descriptor.result.columns[0].nullable,
                &row[0],
            )
        })
    {
        return Err(check_error(CheckErrorKind::InvalidResult));
    }

    Ok(QueryResult {
        affected_rows: 0,
        columns: QueryResultColumns::Static(descriptor.result.columns),
        rows,
    })
}

#[derive(Clone, Copy)]
struct ScanLimits {
    page_keys: usize,
    page_bytes: u64,
    workspace_bytes: u64,
}

fn split_merge_limits(limits: ScanLimits) -> Result<(ScanLimits, ScanLimits)> {
    let first_keys = limits.page_keys / 2;
    let second_keys = limits
        .page_keys
        .checked_sub(first_keys)
        .ok_or_else(resource_limit)?;
    let first_bytes = limits.page_bytes / 2;
    let second_bytes = limits
        .page_bytes
        .checked_sub(first_bytes)
        .ok_or_else(resource_limit)?;
    if first_keys == 0 || second_keys == 0 || first_bytes == 0 || second_bytes == 0 {
        return Err(resource_limit());
    }
    Ok((
        ScanLimits {
            page_keys: first_keys,
            page_bytes: first_bytes,
            workspace_bytes: limits.workspace_bytes,
        },
        ScanLimits {
            page_keys: second_keys,
            page_bytes: second_bytes,
            workspace_bytes: limits.workspace_bytes,
        },
    ))
}

struct RowTable<'a> {
    bundle: &'a TableBundle,
    schema: &'static TableSchema,
    columns: Vec<ColumnDescriptor>,
    primary_columns: Vec<ColumnDescriptor>,
}

impl<'a> RowTable<'a> {
    fn load(snapshot: &'a CatalogSnapshot, name: &'static str) -> Result<Self> {
        let schema = table_schema(name).ok_or(Error::RuntimeInvariant)?;
        let bundle = snapshot
            .table_by_name(name)
            .ok_or_else(|| catalog_error(CatalogErrorKind::MissingRecord))?;
        if bundle.visibility() != CatalogVisibility::Public
            || bundle.template().map_err(|_| corrupt_row())? != schema
            || bundle.semantic_ddl_digest() != schema.ddl_digest()
        {
            return Err(catalog_error(CatalogErrorKind::VersionConflict));
        }
        let columns = table_columns(bundle, schema)?;
        let primary_columns = primary_columns(schema, &columns);
        Ok(Self {
            bundle,
            schema,
            columns,
            primary_columns,
        })
    }

    fn warehouse_range(&self, codec: TableGroupKeyCodec, warehouse_id: i64) -> Result<KeyRange> {
        let warehouse_column = match self.schema.primary_handle {
            PrimaryHandleTemplate::Clustered(_) => self.primary_columns.first().copied(),
            PrimaryHandleTemplate::HiddenHistory {
                warehouse_column, ..
            } => self.columns.get(usize::from(warehouse_column) - 1).copied(),
        }
        .ok_or_else(invalid_result)?;
        codec
            .row_warehouse_range(
                self.bundle.table_id(),
                self.bundle.partition_id(),
                warehouse_column,
                warehouse_id,
            )
            .map_err(|_| invalid_result())
    }

    fn decode(&self, row: EncodedRow) -> Result<Vec<Datum>> {
        let hidden_history = matches!(
            self.schema.primary_handle,
            PrimaryHandleTemplate::HiddenHistory { .. }
        );
        let handle = decode_row_handle(&self.primary_columns, hidden_history, &row.encoded_handle)
            .map_err(|_| corrupt_row())?;
        let values = decode_row_value(self.bundle.versions().schema, &self.columns, &row.value)
            .map_err(|_| corrupt_row())?;
        match (self.schema.primary_handle, handle) {
            (PrimaryHandleTemplate::Clustered(ordinals), RowHandle::Clustered(handle_values))
                if ordinals.len() == handle_values.len()
                    && ordinals.iter().zip(&handle_values).all(|(ordinal, value)| {
                        values.get(usize::from(*ordinal) - 1) == Some(value)
                    }) =>
            {
                Ok(values)
            }
            (
                PrimaryHandleTemplate::HiddenHistory {
                    warehouse_column,
                    district_column,
                },
                RowHandle::HiddenHistory {
                    warehouse_id,
                    district_id,
                    ..
                },
            ) if values.get(usize::from(warehouse_column) - 1)
                == Some(&Datum::Int(warehouse_id))
                && values.get(usize::from(district_column) - 1)
                    == Some(&Datum::Int(district_id)) =>
            {
                Ok(values)
            }
            _ => Err(corrupt_row()),
        }
    }

    fn secondary_index<'table>(&'table self, name: &'static str) -> Result<RowIndex<'table, 'a>> {
        let position = self
            .schema
            .secondary_indexes
            .iter()
            .position(|index| index.name == name)
            .ok_or_else(|| catalog_error(CatalogErrorKind::MissingRecord))?;
        let template = self
            .schema
            .secondary_indexes
            .get(position)
            .ok_or_else(invalid_result)?;
        let index_id = self
            .bundle
            .secondary_index_ids()
            .nth(position)
            .ok_or_else(|| catalog_error(CatalogErrorKind::MissingRecord))?;
        if self.bundle.secondary_index_ids().count() != self.schema.secondary_indexes.len() {
            return Err(catalog_error(CatalogErrorKind::VersionConflict));
        }
        let columns = template
            .columns
            .iter()
            .map(|ordinal| {
                self.columns
                    .get(usize::from(*ordinal) - 1)
                    .copied()
                    .ok_or_else(invalid_result)
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(RowIndex {
            table: self,
            index_id,
            columns,
            column_ordinals: template.columns,
        })
    }
}

struct RowIndex<'table, 'snapshot> {
    table: &'table RowTable<'snapshot>,
    index_id: u64,
    columns: Vec<ColumnDescriptor>,
    column_ordinals: &'static [u8],
}

impl RowIndex<'_, '_> {
    fn value_prefix_range(&self, codec: TableGroupKeyCodec, values: &[Datum]) -> Result<KeyRange> {
        if values.is_empty() || values.len() > self.columns.len() {
            return Err(invalid_result());
        }
        let encoded = encode_key_datums(&self.columns[..values.len()], values)
            .map_err(|_| invalid_result())?;
        codec
            .secondary_index_value_prefix_range(
                self.table.bundle.table_id(),
                self.table.bundle.partition_id(),
                self.index_id,
                &encoded,
            )
            .map_err(|_| invalid_result())
    }

    async fn load_row(
        &self,
        transaction: &mut dyn ExecutionTransaction,
        codec: TableGroupKeyCodec,
        entry: EncodedIndexEntry,
    ) -> Result<Vec<Datum>> {
        decode_index_value(&entry.value).map_err(|_| corrupt_row())?;
        let hidden_history = matches!(
            self.table.schema.primary_handle,
            PrimaryHandleTemplate::HiddenHistory { .. }
        );
        let (index_values, handle) = decode_secondary_index_suffix(
            &self.columns,
            &self.table.primary_columns,
            hidden_history,
            &entry.encoded_suffix,
        )
        .map_err(|_| corrupt_row())?;
        let encoded_handle =
            encode_row_handle(&self.table.primary_columns, &handle).map_err(|_| corrupt_row())?;
        let row_key = codec
            .row_key(
                self.table.bundle.table_id(),
                self.table.bundle.partition_id(),
                &encoded_handle,
            )
            .map_err(|_| corrupt_row())?;
        let value = transaction.get(row_key).await?.ok_or_else(corrupt_row)?;
        let row = self.table.decode(EncodedRow {
            encoded_handle,
            value,
        })?;
        if self
            .column_ordinals
            .iter()
            .zip(&index_values)
            .any(|(ordinal, index_value)| row.get(usize::from(*ordinal) - 1) != Some(index_value))
        {
            return Err(corrupt_row());
        }
        Ok(row)
    }
}

async fn scan_rows<F>(
    transaction: &mut dyn ExecutionTransaction,
    codec: TableGroupKeyCodec,
    table: &RowTable<'_>,
    range: KeyRange,
    limits: ScanLimits,
    mut visitor: F,
) -> Result<()>
where
    F: FnMut(&[Datum]) -> Result<()>,
{
    let mut cursor = ScanCursor::new(
        codec,
        table.bundle.table_id(),
        table.bundle.partition_id(),
        range,
        limits.page_keys,
        limits.page_bytes,
    )?;
    while let Some(page) = cursor.next_page(transaction).await? {
        for row in page {
            let values = table.decode(row)?;
            visitor(&values)?;
        }
    }
    Ok(())
}

async fn scan_index_rows<F>(
    transaction: &mut dyn ExecutionTransaction,
    codec: TableGroupKeyCodec,
    index: &RowIndex<'_, '_>,
    range: KeyRange,
    limits: ScanLimits,
    mut visitor: F,
) -> Result<()>
where
    F: FnMut(&[Datum]) -> Result<()>,
{
    let mut cursor = IndexCursor::new(
        codec,
        index.table.bundle.table_id(),
        index.table.bundle.partition_id(),
        index.index_id,
        range,
        limits.page_keys,
        limits.page_bytes,
    )?;
    while let Some(page) = cursor.next_page(transaction).await? {
        for entry in page {
            let row = index.load_row(transaction, codec, entry).await?;
            visitor(&row)?;
        }
    }
    Ok(())
}

struct RowStream<'table, 'snapshot> {
    table: &'table RowTable<'snapshot>,
    cursor: ScanCursor,
    page: std::vec::IntoIter<EncodedRow>,
}

impl<'table, 'snapshot> RowStream<'table, 'snapshot> {
    fn new(
        codec: TableGroupKeyCodec,
        table: &'table RowTable<'snapshot>,
        range: KeyRange,
        limits: ScanLimits,
    ) -> Result<Self> {
        Ok(Self {
            table,
            cursor: ScanCursor::new(
                codec,
                table.bundle.table_id(),
                table.bundle.partition_id(),
                range,
                limits.page_keys,
                limits.page_bytes,
            )?,
            page: Vec::new().into_iter(),
        })
    }

    async fn next(
        &mut self,
        transaction: &mut dyn ExecutionTransaction,
    ) -> Result<Option<Vec<Datum>>> {
        loop {
            if let Some(row) = self.page.next() {
                return self.table.decode(row).map(Some);
            }
            let Some(page) = self.cursor.next_page(transaction).await? else {
                return Ok(None);
            };
            self.page = page.into_iter();
        }
    }
}

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
struct OrderKey {
    district_id: i64,
    order_id: i64,
}

fn order_key(row: &[Datum], warehouse_id: i64) -> Result<OrderKey> {
    require_integer(row, 2, warehouse_id)?;
    let district_id = required_integer(row, 1)?;
    district_slot(district_id)?;
    Ok(OrderKey {
        district_id,
        order_id: required_integer(row, 0)?,
    })
}

async fn next_order_key(
    rows: &mut RowStream<'_, '_>,
    transaction: &mut dyn ExecutionTransaction,
    warehouse_id: i64,
) -> Result<Option<OrderKey>> {
    rows.next(transaction)
        .await?
        .map(|row| order_key(&row, warehouse_id))
        .transpose()
}

#[derive(Clone, Copy)]
struct OrderLineGroup {
    key: OrderKey,
    count: i64,
    null_delivery_count: i64,
    non_null_delivery_count: i64,
    delivered_amount: Option<Decimal>,
}

struct OrderLineGroups<'table, 'snapshot> {
    rows: RowStream<'table, 'snapshot>,
    pending: Option<Vec<Datum>>,
    sum_delivered_amount: bool,
}

impl<'table, 'snapshot> OrderLineGroups<'table, 'snapshot> {
    fn new(rows: RowStream<'table, 'snapshot>) -> Self {
        Self {
            rows,
            pending: None,
            sum_delivered_amount: false,
        }
    }

    fn with_delivered_amount(rows: RowStream<'table, 'snapshot>) -> Self {
        Self {
            rows,
            pending: None,
            sum_delivered_amount: true,
        }
    }

    async fn next(
        &mut self,
        transaction: &mut dyn ExecutionTransaction,
        warehouse_id: i64,
    ) -> Result<Option<OrderLineGroup>> {
        let first = match self.pending.take() {
            Some(row) => row,
            None => match self.rows.next(transaction).await? {
                Some(row) => row,
                None => return Ok(None),
            },
        };
        let key = order_key(&first, warehouse_id)?;
        let mut group = OrderLineGroup {
            key,
            count: 0,
            null_delivery_count: 0,
            non_null_delivery_count: 0,
            delivered_amount: None,
        };
        add_order_line(&mut group, &first, self.sum_delivered_amount)?;

        while let Some(row) = self.rows.next(transaction).await? {
            let next_key = order_key(&row, warehouse_id)?;
            if next_key < key {
                return Err(corrupt_row());
            }
            if next_key != key {
                self.pending = Some(row);
                break;
            }
            add_order_line(&mut group, &row, self.sum_delivered_amount)?;
        }
        Ok(Some(group))
    }
}

fn add_order_line(
    group: &mut OrderLineGroup,
    row: &[Datum],
    sum_delivered_amount: bool,
) -> Result<()> {
    group.count = group.count.checked_add(1).ok_or_else(invalid_result)?;
    if nullable_datetime_is_null(row, 6)? {
        group.null_delivery_count = group
            .null_delivery_count
            .checked_add(1)
            .ok_or_else(invalid_result)?;
    } else {
        group.non_null_delivery_count = group
            .non_null_delivery_count
            .checked_add(1)
            .ok_or_else(invalid_result)?;
        if sum_delivered_amount {
            add_decimal(&mut group.delivered_amount, optional_decimal(row, 8)?)?;
        }
    }
    Ok(())
}

async fn check_01(
    snapshot: &CatalogSnapshot,
    transaction: &mut dyn ExecutionTransaction,
    parameters: &[ParameterValue],
    limits: ScanLimits,
) -> Result<Vec<Vec<OutputValue>>> {
    validate_workspace::<(Option<Decimal>, Option<Decimal>)>(limits.workspace_bytes)?;
    let warehouse_id = warehouse_parameter(parameters, 0)?;
    let codec = snapshot.data_codec(transaction.group())?;
    let district = RowTable::load(snapshot, "district")?;
    let warehouse = RowTable::load(snapshot, "warehouse")?;

    let mut district_sum = None;
    scan_rows(
        transaction,
        codec,
        &district,
        district.warehouse_range(codec, warehouse_id)?,
        limits,
        |row| {
            require_integer(row, 1, warehouse_id)?;
            add_decimal(&mut district_sum, optional_decimal(row, 9)?)
        },
    )
    .await?;

    let mut warehouse_max = None;
    scan_rows(
        transaction,
        codec,
        &warehouse,
        warehouse.warehouse_range(codec, warehouse_id)?,
        limits,
        |row| {
            require_integer(row, 0, warehouse_id)?;
            if let Some(value) = optional_decimal(row, 8)? {
                warehouse_max = Some(
                    warehouse_max.map_or(value, |current: Decimal| std::cmp::max(current, value)),
                );
            }
            Ok(())
        },
    )
    .await?;

    let value = match (district_sum, warehouse_max) {
        (Some(sum), Some(maximum)) => OutputValue::Decimal(checked_decimal(&sum - &maximum)?),
        _ => OutputValue::Null,
    };
    Ok(vec![vec![value]])
}

async fn check_02(
    snapshot: &CatalogSnapshot,
    transaction: &mut dyn ExecutionTransaction,
    parameters: &[ParameterValue],
    limits: ScanLimits,
) -> Result<Vec<Vec<OutputValue>>> {
    type Workspace = (
        [Option<i64>; DISTRICTS_PER_WAREHOUSE],
        [Option<i64>; DISTRICTS_PER_WAREHOUSE],
        [Option<i64>; DISTRICTS_PER_WAREHOUSE],
        [bool; DISTRICTS_PER_WAREHOUSE],
    );
    validate_workspace::<Workspace>(limits.workspace_bytes)?;
    let order_warehouse = warehouse_parameter(parameters, 0)?;
    let new_order_warehouse = warehouse_parameter(parameters, 1)?;
    let district_warehouse = warehouse_parameter(parameters, 2)?;
    let codec = snapshot.data_codec(transaction.group())?;
    let orders = RowTable::load(snapshot, "orders")?;
    let new_order = RowTable::load(snapshot, "new_order")?;
    let district = RowTable::load(snapshot, "district")?;

    let mut order_max = [None; DISTRICTS_PER_WAREHOUSE];
    scan_rows(
        transaction,
        codec,
        &orders,
        orders.warehouse_range(codec, order_warehouse)?,
        limits,
        |row| {
            require_integer(row, 2, order_warehouse)?;
            let slot = district_slot(required_integer(row, 1)?)?;
            update_maximum(&mut order_max[slot], required_integer(row, 0)?);
            Ok(())
        },
    )
    .await?;

    let mut new_order_max = [None; DISTRICTS_PER_WAREHOUSE];
    scan_rows(
        transaction,
        codec,
        &new_order,
        new_order.warehouse_range(codec, new_order_warehouse)?,
        limits,
        |row| {
            require_integer(row, 2, new_order_warehouse)?;
            let slot = district_slot(required_integer(row, 1)?)?;
            update_maximum(&mut new_order_max[slot], required_integer(row, 0)?);
            Ok(())
        },
    )
    .await?;

    let mut district_next = [None; DISTRICTS_PER_WAREHOUSE];
    let mut district_seen = [false; DISTRICTS_PER_WAREHOUSE];
    scan_rows(
        transaction,
        codec,
        &district,
        district.warehouse_range(codec, district_warehouse)?,
        limits,
        |row| {
            require_integer(row, 1, district_warehouse)?;
            let slot = district_slot(required_integer(row, 0)?)?;
            if std::mem::replace(&mut district_seen[slot], true) {
                return Err(corrupt_row());
            }
            district_next[slot] = optional_integer(row, 10)?;
            Ok(())
        },
    )
    .await?;

    let mut rows = Vec::with_capacity(DISTRICTS_PER_WAREHOUSE);
    for slot in 0..DISTRICTS_PER_WAREHOUSE {
        let (Some(order_max), Some(new_order_max)) = (order_max[slot], new_order_max[slot]) else {
            continue;
        };
        if !district_seen[slot] {
            continue;
        }
        let value = match district_next[slot] {
            Some(next_order_id) => {
                let expected = next_order_id.checked_sub(1).ok_or_else(invalid_result)?;
                let order_diff = expected.checked_sub(order_max).ok_or_else(invalid_result)?;
                let new_order_diff = expected
                    .checked_sub(new_order_max)
                    .ok_or_else(invalid_result)?;
                let order_square = order_diff
                    .checked_mul(order_diff)
                    .ok_or_else(invalid_result)?;
                let new_order_square = new_order_diff
                    .checked_mul(new_order_diff)
                    .ok_or_else(invalid_result)?;
                let sum = order_square
                    .checked_add(new_order_square)
                    .ok_or_else(invalid_result)?;
                let value = sum as f64;
                if !value.is_finite() {
                    return Err(invalid_result());
                }
                OutputValue::Double(value)
            }
            None => OutputValue::Null,
        };
        rows.push(vec![value]);
    }
    Ok(rows)
}

#[derive(Clone, Copy)]
struct MinMaxCount {
    minimum: i64,
    maximum: i64,
    count: i64,
}

async fn check_03(
    snapshot: &CatalogSnapshot,
    transaction: &mut dyn ExecutionTransaction,
    parameters: &[ParameterValue],
    limits: ScanLimits,
) -> Result<Vec<Vec<OutputValue>>> {
    validate_workspace::<[Option<MinMaxCount>; DISTRICTS_PER_WAREHOUSE]>(limits.workspace_bytes)?;
    let warehouse_id = warehouse_parameter(parameters, 0)?;
    let codec = snapshot.data_codec(transaction.group())?;
    let new_order = RowTable::load(snapshot, "new_order")?;
    let mut state: [Option<MinMaxCount>; DISTRICTS_PER_WAREHOUSE] = [None; DISTRICTS_PER_WAREHOUSE];
    scan_rows(
        transaction,
        codec,
        &new_order,
        new_order.warehouse_range(codec, warehouse_id)?,
        limits,
        |row| {
            require_integer(row, 2, warehouse_id)?;
            let slot = district_slot(required_integer(row, 1)?)?;
            let order_id = required_integer(row, 0)?;
            match &mut state[slot] {
                Some(state) => {
                    state.minimum = std::cmp::min(state.minimum, order_id);
                    state.maximum = std::cmp::max(state.maximum, order_id);
                    state.count = state.count.checked_add(1).ok_or_else(invalid_result)?;
                }
                entry @ None => {
                    *entry = Some(MinMaxCount {
                        minimum: order_id,
                        maximum: order_id,
                        count: 1,
                    });
                }
            }
            Ok(())
        },
    )
    .await?;

    let mut rows = Vec::with_capacity(DISTRICTS_PER_WAREHOUSE);
    for state in state.iter().flatten() {
        let diff = state
            .maximum
            .checked_sub(state.minimum)
            .and_then(|value| value.checked_add(1))
            .and_then(|value| value.checked_sub(state.count))
            .ok_or_else(invalid_result)?;
        rows.push(vec![OutputValue::Signed(diff)]);
    }
    Ok(rows)
}

#[derive(Clone, Copy, Default)]
struct OrderAggregate {
    seen: bool,
    line_count_sum: Option<i64>,
}

async fn check_04(
    snapshot: &CatalogSnapshot,
    transaction: &mut dyn ExecutionTransaction,
    parameters: &[ParameterValue],
    limits: ScanLimits,
) -> Result<Vec<Vec<OutputValue>>> {
    type Workspace = (
        [OrderAggregate; DISTRICTS_PER_WAREHOUSE],
        [i64; DISTRICTS_PER_WAREHOUSE],
    );
    validate_workspace::<Workspace>(limits.workspace_bytes)?;
    let line_warehouse = warehouse_parameter(parameters, 0)?;
    let order_warehouse = warehouse_parameter(parameters, 1)?;
    let codec = snapshot.data_codec(transaction.group())?;
    let order_line = RowTable::load(snapshot, "order_line")?;
    let orders = RowTable::load(snapshot, "orders")?;

    let mut line_counts = [0_i64; DISTRICTS_PER_WAREHOUSE];
    scan_rows(
        transaction,
        codec,
        &order_line,
        order_line.warehouse_range(codec, line_warehouse)?,
        limits,
        |row| {
            require_integer(row, 2, line_warehouse)?;
            let slot = district_slot(required_integer(row, 1)?)?;
            line_counts[slot] = line_counts[slot]
                .checked_add(1)
                .ok_or_else(invalid_result)?;
            Ok(())
        },
    )
    .await?;

    let mut order_aggregates = [OrderAggregate::default(); DISTRICTS_PER_WAREHOUSE];
    scan_rows(
        transaction,
        codec,
        &orders,
        orders.warehouse_range(codec, order_warehouse)?,
        limits,
        |row| {
            require_integer(row, 2, order_warehouse)?;
            let slot = district_slot(required_integer(row, 1)?)?;
            let aggregate = &mut order_aggregates[slot];
            aggregate.seen = true;
            if let Some(value) = optional_integer(row, 6)? {
                aggregate.line_count_sum = Some(match aggregate.line_count_sum {
                    Some(current) => current.checked_add(value).ok_or_else(invalid_result)?,
                    None => value,
                });
            }
            Ok(())
        },
    )
    .await?;

    let mut mismatches = 0_i64;
    let mut order_slot = next_order_slot(&order_aggregates, 0);
    let mut line_slot = next_line_slot(&line_counts, 0);
    while let (Some(order), Some(line)) = (order_slot, line_slot) {
        match order.cmp(&line) {
            std::cmp::Ordering::Less => {
                order_slot = next_order_slot(&order_aggregates, order + 1);
            }
            std::cmp::Ordering::Greater => {
                line_slot = next_line_slot(&line_counts, line + 1);
            }
            std::cmp::Ordering::Equal => {
                if order_aggregates[order]
                    .line_count_sum
                    .is_some_and(|sum| sum != line_counts[line])
                {
                    mismatches = mismatches.checked_add(1).ok_or_else(invalid_result)?;
                }
                order_slot = next_order_slot(&order_aggregates, order + 1);
                line_slot = next_line_slot(&line_counts, line + 1);
            }
        }
    }
    Ok(vec![vec![OutputValue::Signed(mismatches)]])
}

async fn check_05(
    snapshot: &CatalogSnapshot,
    transaction: &mut dyn ExecutionTransaction,
    parameters: &[ParameterValue],
    limits: ScanLimits,
) -> Result<Vec<Vec<OutputValue>>> {
    validate_workspace::<(Option<OrderKey>, Option<OrderKey>, i64)>(limits.workspace_bytes)?;
    let warehouse_id = warehouse_parameter(parameters, 0)?;
    let codec = snapshot.data_codec(transaction.group())?;
    let orders = RowTable::load(snapshot, "orders")?;
    let new_order = RowTable::load(snapshot, "new_order")?;
    let (order_limits, new_order_limits) = split_merge_limits(limits)?;
    let mut order_rows = RowStream::new(
        codec,
        &orders,
        orders.warehouse_range(codec, warehouse_id)?,
        order_limits,
    )?;
    let mut new_order_rows = RowStream::new(
        codec,
        &new_order,
        new_order.warehouse_range(codec, warehouse_id)?,
        new_order_limits,
    )?;
    let mut next_new_order = next_order_key(&mut new_order_rows, transaction, warehouse_id).await?;
    let mut mismatches = 0_i64;

    while let Some(row) = order_rows.next(transaction).await? {
        let key = order_key(&row, warehouse_id)?;
        while next_new_order.is_some_and(|new_order| new_order < key) {
            next_new_order = next_order_key(&mut new_order_rows, transaction, warehouse_id).await?;
        }
        let new_order_exists = next_new_order == Some(key);
        if new_order_exists {
            next_new_order = next_order_key(&mut new_order_rows, transaction, warehouse_id).await?;
        }
        let carrier_is_null = optional_integer(&row, 5)?.is_none();
        if (carrier_is_null && !new_order_exists) || (!carrier_is_null && new_order_exists) {
            mismatches = mismatches.checked_add(1).ok_or_else(invalid_result)?;
        }
    }
    Ok(vec![vec![OutputValue::Signed(mismatches)]])
}

async fn check_06(
    snapshot: &CatalogSnapshot,
    transaction: &mut dyn ExecutionTransaction,
    parameters: &[ParameterValue],
    limits: ScanLimits,
) -> Result<Vec<Vec<OutputValue>>> {
    validate_workspace::<(Option<OrderKey>, Option<OrderLineGroup>, i64)>(limits.workspace_bytes)?;
    let warehouse_id = warehouse_parameter(parameters, 0)?;
    let codec = snapshot.data_codec(transaction.group())?;
    let orders = RowTable::load(snapshot, "orders")?;
    let order_line = RowTable::load(snapshot, "order_line")?;
    let (order_limits, line_limits) = split_merge_limits(limits)?;
    let mut order_rows = RowStream::new(
        codec,
        &orders,
        orders.warehouse_range(codec, warehouse_id)?,
        order_limits,
    )?;
    let line_rows = RowStream::new(
        codec,
        &order_line,
        order_line.warehouse_range(codec, warehouse_id)?,
        line_limits,
    )?;
    let mut line_groups = OrderLineGroups::new(line_rows);
    let mut line_group = line_groups.next(transaction, warehouse_id).await?;
    let mut mismatches = 0_i64;

    while let Some(row) = order_rows.next(transaction).await? {
        let key = order_key(&row, warehouse_id)?;
        while line_group.is_some_and(|group| group.key < key) {
            line_group = line_groups.next(transaction, warehouse_id).await?;
        }
        if let Some(group) = line_group {
            if group.key == key {
                if optional_integer(&row, 6)?.is_some_and(|expected| expected != group.count) {
                    mismatches = mismatches.checked_add(1).ok_or_else(invalid_result)?;
                }
                line_group = line_groups.next(transaction, warehouse_id).await?;
            }
        }
    }
    Ok(vec![vec![OutputValue::Signed(mismatches)]])
}

async fn check_07(
    snapshot: &CatalogSnapshot,
    transaction: &mut dyn ExecutionTransaction,
    parameters: &[ParameterValue],
    limits: ScanLimits,
) -> Result<Vec<Vec<OutputValue>>> {
    validate_workspace::<(Option<OrderKey>, Option<OrderLineGroup>, i64)>(limits.workspace_bytes)?;
    let warehouse_id = warehouse_parameter(parameters, 0)?;
    let codec = snapshot.data_codec(transaction.group())?;
    let orders = RowTable::load(snapshot, "orders")?;
    let order_line = RowTable::load(snapshot, "order_line")?;
    let (order_limits, line_limits) = split_merge_limits(limits)?;
    let mut order_rows = RowStream::new(
        codec,
        &orders,
        orders.warehouse_range(codec, warehouse_id)?,
        order_limits,
    )?;
    let line_rows = RowStream::new(
        codec,
        &order_line,
        order_line.warehouse_range(codec, warehouse_id)?,
        line_limits,
    )?;
    let mut line_groups = OrderLineGroups::new(line_rows);
    let mut line_group = line_groups.next(transaction, warehouse_id).await?;
    let mut mismatches = 0_i64;

    while let Some(row) = order_rows.next(transaction).await? {
        let key = order_key(&row, warehouse_id)?;
        while line_group.is_some_and(|group| group.key < key) {
            line_group = line_groups.next(transaction, warehouse_id).await?;
        }
        if let Some(group) = line_group {
            if group.key == key {
                let count = if optional_integer(&row, 5)?.is_none() {
                    group.non_null_delivery_count
                } else {
                    group.null_delivery_count
                };
                mismatches = mismatches.checked_add(count).ok_or_else(invalid_result)?;
                line_group = line_groups.next(transaction, warehouse_id).await?;
            }
        }
    }
    Ok(vec![vec![OutputValue::Signed(mismatches)]])
}

async fn check_08(
    snapshot: &CatalogSnapshot,
    transaction: &mut dyn ExecutionTransaction,
    parameters: &[ParameterValue],
    limits: ScanLimits,
) -> Result<Vec<Vec<OutputValue>>> {
    validate_workspace::<(bool, bool, Option<Decimal>, Option<Decimal>)>(limits.workspace_bytes)?;
    let warehouse_id = warehouse_parameter(parameters, 0)?;
    let codec = snapshot.data_codec(transaction.group())?;
    let history = RowTable::load(snapshot, "history")?;
    let warehouse = RowTable::load(snapshot, "warehouse")?;

    let mut history_seen = false;
    let mut history_sum = None;
    scan_rows(
        transaction,
        codec,
        &history,
        history.warehouse_range(codec, warehouse_id)?,
        limits,
        |row| {
            require_integer(row, 4, warehouse_id)?;
            history_seen = true;
            add_decimal(&mut history_sum, optional_decimal(row, 6)?)
        },
    )
    .await?;

    let mut warehouse_seen = false;
    let mut warehouse_ytd = None;
    scan_rows(
        transaction,
        codec,
        &warehouse,
        warehouse.warehouse_range(codec, warehouse_id)?,
        limits,
        |row| {
            require_integer(row, 0, warehouse_id)?;
            if std::mem::replace(&mut warehouse_seen, true) {
                return Err(corrupt_row());
            }
            warehouse_ytd = optional_decimal(row, 8)?;
            Ok(())
        },
    )
    .await?;

    let mismatch = history_seen
        && warehouse_seen
        && matches!((warehouse_ytd, history_sum), (Some(ytd), Some(sum)) if ytd != sum);
    Ok(vec![vec![OutputValue::Signed(if mismatch {
        1
    } else {
        0
    })]])
}

#[derive(Clone, Copy, Default)]
struct DistrictDecimalAggregate {
    seen: bool,
    sum: Option<Decimal>,
}

async fn check_09(
    snapshot: &CatalogSnapshot,
    transaction: &mut dyn ExecutionTransaction,
    parameters: &[ParameterValue],
    limits: ScanLimits,
) -> Result<Vec<Vec<OutputValue>>> {
    type Workspace = (
        [DistrictDecimalAggregate; DISTRICTS_PER_WAREHOUSE],
        [DistrictDecimalAggregate; DISTRICTS_PER_WAREHOUSE],
    );
    validate_workspace::<Workspace>(limits.workspace_bytes)?;
    let history_warehouse = warehouse_parameter(parameters, 0)?;
    let district_warehouse = warehouse_parameter(parameters, 1)?;
    let codec = snapshot.data_codec(transaction.group())?;
    let district = RowTable::load(snapshot, "district")?;
    let history = RowTable::load(snapshot, "history")?;

    let mut district_ytd = [DistrictDecimalAggregate::default(); DISTRICTS_PER_WAREHOUSE];
    scan_rows(
        transaction,
        codec,
        &district,
        district.warehouse_range(codec, district_warehouse)?,
        limits,
        |row| {
            require_integer(row, 1, district_warehouse)?;
            let slot = district_slot(required_integer(row, 0)?)?;
            if std::mem::replace(&mut district_ytd[slot].seen, true) {
                return Err(corrupt_row());
            }
            add_decimal(&mut district_ytd[slot].sum, optional_decimal(row, 9)?)
        },
    )
    .await?;

    let mut history_amount = [DistrictDecimalAggregate::default(); DISTRICTS_PER_WAREHOUSE];
    scan_rows(
        transaction,
        codec,
        &history,
        history.warehouse_range(codec, history_warehouse)?,
        limits,
        |row| {
            require_integer(row, 4, history_warehouse)?;
            let slot = district_slot(required_integer(row, 3)?)?;
            history_amount[slot].seen = true;
            add_decimal(&mut history_amount[slot].sum, optional_decimal(row, 6)?)
        },
    )
    .await?;

    let mut mismatches = 0_i64;
    for slot in 0..DISTRICTS_PER_WAREHOUSE {
        let district = district_ytd[slot];
        let history = history_amount[slot];
        if district.seen
            && history.seen
            && matches!((district.sum, history.sum), (Some(left), Some(right)) if left != right)
        {
            mismatches = mismatches.checked_add(1).ok_or_else(invalid_result)?;
        }
    }
    Ok(vec![vec![OutputValue::Signed(mismatches)]])
}

const CUSTOMER_SEEN: u8 = 1;
const CUSTOMER_BALANCE_PRESENT: u8 = 1 << 1;
const CUSTOMER_OTHER_PRESENT: u8 = 1 << 2;
const CUSTOMER_DELIVERED_PRESENT: u8 = 1 << 3;

#[derive(Clone, Copy)]
struct CustomerAggregate {
    balance: Decimal,
    other: Decimal,
    delivered: Decimal,
    flags: u8,
}

impl Default for CustomerAggregate {
    fn default() -> Self {
        Self {
            balance: Decimal::from(0),
            other: Decimal::from(0),
            delivered: Decimal::from(0),
            flags: 0,
        }
    }
}

async fn check_10(
    snapshot: &CatalogSnapshot,
    transaction: &mut dyn ExecutionTransaction,
    parameters: &[ParameterValue],
    limits: ScanLimits,
) -> Result<Vec<Vec<OutputValue>>> {
    let order_warehouse = warehouse_parameter(parameters, 0)?;
    let history_customer_warehouse = warehouse_parameter(parameters, 1)?;
    let customer_warehouse = warehouse_parameter(parameters, 2)?;
    let codec = snapshot.data_codec(transaction.group())?;
    let customer = RowTable::load(snapshot, "customer")?;
    let orders = RowTable::load(snapshot, "orders")?;
    let order_line = RowTable::load(snapshot, "order_line")?;
    let history = RowTable::load(snapshot, "history")?;
    let mut customers = customer_workspace(limits.workspace_bytes)?;

    load_customer_aggregates(
        transaction,
        codec,
        &customer,
        customer_warehouse,
        limits,
        false,
        &mut customers,
    )
    .await?;
    accumulate_delivered_amounts(
        transaction,
        codec,
        &orders,
        &order_line,
        order_warehouse,
        limits,
        &mut customers,
    )
    .await?;
    accumulate_customer_history(
        transaction,
        codec,
        &history,
        history_customer_warehouse,
        limits,
        &mut customers,
    )
    .await?;

    let required = CUSTOMER_SEEN
        | CUSTOMER_BALANCE_PRESENT
        | CUSTOMER_OTHER_PRESENT
        | CUSTOMER_DELIVERED_PRESENT;
    let mut mismatches = 0_i64;
    for customer in customers {
        if customer.flags & required != required {
            continue;
        }
        let expected = checked_decimal(&customer.delivered - &customer.other)?;
        if customer.balance != expected {
            mismatches = mismatches.checked_add(1).ok_or_else(invalid_result)?;
        }
    }
    Ok(vec![vec![OutputValue::Signed(mismatches)]])
}

#[derive(Clone, Copy, Default)]
struct DistrictCount {
    seen: bool,
    count: i64,
}

async fn check_11(
    snapshot: &CatalogSnapshot,
    transaction: &mut dyn ExecutionTransaction,
    parameters: &[ParameterValue],
    limits: ScanLimits,
) -> Result<Vec<Vec<OutputValue>>> {
    type Workspace = (
        [DistrictCount; DISTRICTS_PER_WAREHOUSE],
        [DistrictCount; DISTRICTS_PER_WAREHOUSE],
        [DistrictCount; DISTRICTS_PER_WAREHOUSE],
    );
    validate_workspace::<Workspace>(limits.workspace_bytes)?;
    let warehouse_id = warehouse_parameter(parameters, 0)?;
    let codec = snapshot.data_codec(transaction.group())?;
    let orders = RowTable::load(snapshot, "orders")?;
    let new_order = RowTable::load(snapshot, "new_order")?;
    let customer = RowTable::load(snapshot, "customer")?;
    let mut order_counts = [DistrictCount::default(); DISTRICTS_PER_WAREHOUSE];
    let mut new_order_counts = [DistrictCount::default(); DISTRICTS_PER_WAREHOUSE];
    let mut customer_counts = [DistrictCount::default(); DISTRICTS_PER_WAREHOUSE];

    scan_rows(
        transaction,
        codec,
        &orders,
        orders.warehouse_range(codec, warehouse_id)?,
        limits,
        |row| add_district_count(row, 2, 1, warehouse_id, &mut order_counts),
    )
    .await?;
    scan_rows(
        transaction,
        codec,
        &new_order,
        new_order.warehouse_range(codec, warehouse_id)?,
        limits,
        |row| add_district_count(row, 2, 1, warehouse_id, &mut new_order_counts),
    )
    .await?;
    scan_rows(
        transaction,
        codec,
        &customer,
        customer.warehouse_range(codec, warehouse_id)?,
        limits,
        |row| add_district_count(row, 2, 1, warehouse_id, &mut customer_counts),
    )
    .await?;

    let mut mismatches = 0_i64;
    for slot in 0..DISTRICTS_PER_WAREHOUSE {
        if order_counts[slot].seen
            && new_order_counts[slot].seen
            && customer_counts[slot].seen
            && order_counts[slot]
                .count
                .checked_sub(2_100)
                .ok_or_else(invalid_result)?
                != new_order_counts[slot].count
        {
            mismatches = mismatches.checked_add(1).ok_or_else(invalid_result)?;
        }
    }
    Ok(vec![vec![OutputValue::Signed(mismatches)]])
}

async fn check_12(
    snapshot: &CatalogSnapshot,
    transaction: &mut dyn ExecutionTransaction,
    parameters: &[ParameterValue],
    limits: ScanLimits,
) -> Result<Vec<Vec<OutputValue>>> {
    let order_warehouse = warehouse_parameter(parameters, 0)?;
    let customer_warehouse = warehouse_parameter(parameters, 1)?;
    let codec = snapshot.data_codec(transaction.group())?;
    let customer = RowTable::load(snapshot, "customer")?;
    let orders = RowTable::load(snapshot, "orders")?;
    let order_line = RowTable::load(snapshot, "order_line")?;
    let mut customers = customer_workspace(limits.workspace_bytes)?;

    load_customer_aggregates(
        transaction,
        codec,
        &customer,
        customer_warehouse,
        limits,
        true,
        &mut customers,
    )
    .await?;
    accumulate_delivered_amounts(
        transaction,
        codec,
        &orders,
        &order_line,
        order_warehouse,
        limits,
        &mut customers,
    )
    .await?;

    let required = CUSTOMER_SEEN
        | CUSTOMER_BALANCE_PRESENT
        | CUSTOMER_OTHER_PRESENT
        | CUSTOMER_DELIVERED_PRESENT;
    let mut mismatches = 0_i64;
    for customer in customers {
        if customer.flags & required != required {
            continue;
        }
        let expected = checked_decimal(&customer.balance + &customer.other)?;
        if expected != customer.delivered {
            mismatches = mismatches.checked_add(1).ok_or_else(invalid_result)?;
        }
    }
    Ok(vec![vec![OutputValue::Signed(mismatches)]])
}

fn customer_workspace(limit: u64) -> Result<Vec<CustomerAggregate>> {
    if customer_workspace_bytes(CUSTOMERS_PER_WAREHOUSE)? > limit {
        return Err(resource_limit());
    }
    let mut customers = Vec::new();
    customers
        .try_reserve_exact(CUSTOMERS_PER_WAREHOUSE)
        .map_err(|_| resource_limit())?;
    if customer_workspace_bytes(customers.capacity())? > limit {
        return Err(resource_limit());
    }
    customers.resize(CUSTOMERS_PER_WAREHOUSE, CustomerAggregate::default());
    Ok(customers)
}

fn customer_workspace_bytes(capacity: usize) -> Result<u64> {
    size_of::<CustomerAggregate>()
        .checked_mul(capacity)
        .and_then(|bytes| bytes.checked_add(size_of::<Vec<CustomerAggregate>>()))
        .and_then(|bytes| u64::try_from(bytes).ok())
        .ok_or_else(resource_limit)
}

async fn load_customer_aggregates(
    transaction: &mut dyn ExecutionTransaction,
    codec: TableGroupKeyCodec,
    customer: &RowTable<'_>,
    warehouse_id: i64,
    limits: ScanLimits,
    include_ytd_payment: bool,
    state: &mut [CustomerAggregate],
) -> Result<()> {
    scan_rows(
        transaction,
        codec,
        customer,
        customer.warehouse_range(codec, warehouse_id)?,
        limits,
        |row| {
            require_integer(row, 2, warehouse_id)?;
            let slot = customer_slot(required_integer(row, 1)?, required_integer(row, 0)?)?;
            let customer = state.get_mut(slot).ok_or_else(invalid_result)?;
            if customer.flags & CUSTOMER_SEEN != 0 {
                return Err(corrupt_row());
            }
            customer.flags |= CUSTOMER_SEEN;
            if let Some(balance) = optional_decimal(row, 16)? {
                customer.balance = balance;
                customer.flags |= CUSTOMER_BALANCE_PRESENT;
            }
            if include_ytd_payment {
                if let Some(ytd_payment) = optional_decimal(row, 17)? {
                    customer.other = ytd_payment;
                    customer.flags |= CUSTOMER_OTHER_PRESENT;
                }
            }
            Ok(())
        },
    )
    .await
}

async fn accumulate_delivered_amounts(
    transaction: &mut dyn ExecutionTransaction,
    codec: TableGroupKeyCodec,
    orders: &RowTable<'_>,
    order_line: &RowTable<'_>,
    warehouse_id: i64,
    limits: ScanLimits,
    state: &mut [CustomerAggregate],
) -> Result<()> {
    let (order_limits, line_limits) = split_merge_limits(limits)?;
    let mut order_rows = RowStream::new(
        codec,
        orders,
        orders.warehouse_range(codec, warehouse_id)?,
        order_limits,
    )?;
    let line_rows = RowStream::new(
        codec,
        order_line,
        order_line.warehouse_range(codec, warehouse_id)?,
        line_limits,
    )?;
    let mut line_groups = OrderLineGroups::with_delivered_amount(line_rows);
    let mut line_group = line_groups.next(transaction, warehouse_id).await?;

    while let Some(row) = order_rows.next(transaction).await? {
        let key = order_key(&row, warehouse_id)?;
        while line_group.is_some_and(|group| group.key < key) {
            line_group = line_groups.next(transaction, warehouse_id).await?;
        }
        if let Some(group) = line_group {
            if group.key == key {
                if let (Some(customer_id), Some(amount)) =
                    (optional_integer(&row, 3)?, group.delivered_amount)
                {
                    let slot = customer_slot(key.district_id, customer_id)?;
                    add_customer_decimal(
                        state.get_mut(slot).ok_or_else(invalid_result)?,
                        amount,
                        CustomerDecimalField::Delivered,
                    )?;
                }
                line_group = line_groups.next(transaction, warehouse_id).await?;
            }
        }
    }
    Ok(())
}

async fn accumulate_customer_history(
    transaction: &mut dyn ExecutionTransaction,
    codec: TableGroupKeyCodec,
    history: &RowTable<'_>,
    customer_warehouse_id: i64,
    limits: ScanLimits,
    state: &mut [CustomerAggregate],
) -> Result<()> {
    let index = history.secondary_index("idx_h_c_w_id")?;
    let range = index.value_prefix_range(codec, &[Datum::Int(customer_warehouse_id)])?;
    scan_index_rows(transaction, codec, &index, range, limits, |row| {
        require_integer(row, 2, customer_warehouse_id)?;
        let slot = customer_slot(required_integer(row, 1)?, required_integer(row, 0)?)?;
        if let Some(amount) = optional_decimal(row, 6)? {
            add_customer_decimal(
                state.get_mut(slot).ok_or_else(invalid_result)?,
                amount,
                CustomerDecimalField::Other,
            )?;
        }
        Ok(())
    })
    .await
}

#[derive(Clone, Copy)]
enum CustomerDecimalField {
    Other,
    Delivered,
}

fn add_customer_decimal(
    customer: &mut CustomerAggregate,
    value: Decimal,
    field: CustomerDecimalField,
) -> Result<()> {
    let (target, flag) = match field {
        CustomerDecimalField::Other => (&mut customer.other, CUSTOMER_OTHER_PRESENT),
        CustomerDecimalField::Delivered => (&mut customer.delivered, CUSTOMER_DELIVERED_PRESENT),
    };
    if customer.flags & flag == 0 {
        *target = value;
        customer.flags |= flag;
    } else {
        *target = checked_decimal(&*target + &value)?;
    }
    Ok(())
}

fn add_district_count(
    row: &[Datum],
    warehouse_column: usize,
    district_column: usize,
    warehouse_id: i64,
    state: &mut [DistrictCount; DISTRICTS_PER_WAREHOUSE],
) -> Result<()> {
    require_integer(row, warehouse_column, warehouse_id)?;
    let slot = district_slot(required_integer(row, district_column)?)?;
    state[slot].seen = true;
    state[slot].count = state[slot]
        .count
        .checked_add(1)
        .ok_or_else(invalid_result)?;
    Ok(())
}

fn customer_slot(district_id: i64, customer_id: i64) -> Result<usize> {
    let district = district_slot(district_id)?;
    let customer = usize::try_from(customer_id.checked_sub(1).ok_or_else(corrupt_row)?)
        .map_err(|_| corrupt_row())?;
    if customer >= CUSTOMERS_PER_DISTRICT {
        return Err(corrupt_row());
    }
    district
        .checked_mul(CUSTOMERS_PER_DISTRICT)
        .and_then(|base| base.checked_add(customer))
        .filter(|slot| *slot < CUSTOMERS_PER_WAREHOUSE)
        .ok_or_else(corrupt_row)
}

fn next_order_slot(
    state: &[OrderAggregate; DISTRICTS_PER_WAREHOUSE],
    start: usize,
) -> Option<usize> {
    (start..DISTRICTS_PER_WAREHOUSE).find(|slot| state[*slot].seen)
}

fn next_line_slot(state: &[i64; DISTRICTS_PER_WAREHOUSE], start: usize) -> Option<usize> {
    (start..DISTRICTS_PER_WAREHOUSE).find(|slot| state[*slot] != 0)
}

fn warehouse_parameter(parameters: &[ParameterValue], index: usize) -> Result<i64> {
    let value = match parameters.get(index) {
        Some(ParameterValue::Signed(value)) => *value,
        Some(ParameterValue::Unsigned(value)) => {
            i64::try_from(*value).map_err(|_| invalid_parameter())?
        }
        _ => return Err(invalid_parameter()),
    };
    if !(1..=i64::try_from(MAX_TPCC_WAREHOUSE_ID).map_err(|_| invalid_result())?).contains(&value) {
        return Err(invalid_parameter());
    }
    Ok(value)
}

fn district_slot(district_id: i64) -> Result<usize> {
    let offset = district_id.checked_sub(1).ok_or_else(corrupt_row)?;
    let slot = usize::try_from(offset).map_err(|_| corrupt_row())?;
    if slot >= DISTRICTS_PER_WAREHOUSE {
        return Err(corrupt_row());
    }
    Ok(slot)
}

fn required_integer(row: &[Datum], index: usize) -> Result<i64> {
    match row.get(index) {
        Some(Datum::Int(value)) => Ok(*value),
        _ => Err(corrupt_row()),
    }
}

fn require_integer(row: &[Datum], index: usize, expected: i64) -> Result<()> {
    if required_integer(row, index)? == expected {
        Ok(())
    } else {
        Err(corrupt_row())
    }
}

fn optional_integer(row: &[Datum], index: usize) -> Result<Option<i64>> {
    match row.get(index) {
        Some(Datum::Int(value)) => Ok(Some(*value)),
        Some(Datum::Null) => Ok(None),
        _ => Err(corrupt_row()),
    }
}

fn optional_decimal(row: &[Datum], index: usize) -> Result<Option<Decimal>> {
    match row.get(index) {
        Some(Datum::Decimal(value)) => Ok(Some(*value)),
        Some(Datum::Null) => Ok(None),
        _ => Err(corrupt_row()),
    }
}

fn nullable_datetime_is_null(row: &[Datum], index: usize) -> Result<bool> {
    match row.get(index) {
        Some(Datum::DateTime(_)) => Ok(false),
        Some(Datum::Null) => Ok(true),
        _ => Err(corrupt_row()),
    }
}

fn add_decimal(total: &mut Option<Decimal>, value: Option<Decimal>) -> Result<()> {
    let Some(value) = value else {
        return Ok(());
    };
    *total = Some(match total {
        Some(current) => checked_decimal(&*current + &value)?,
        None => value,
    });
    Ok(())
}

fn checked_decimal(value: Res<Decimal>) -> Result<Decimal> {
    match value {
        Res::Ok(value) => Ok(value),
        Res::Truncated(_) | Res::Overflow(_) => Err(invalid_result()),
    }
}

fn update_maximum(current: &mut Option<i64>, candidate: i64) {
    *current = Some(current.map_or(candidate, |value| std::cmp::max(value, candidate)));
}

fn validate_workspace<T>(limit: u64) -> Result<()> {
    let bytes = u64::try_from(size_of::<T>()).map_err(|_| resource_limit())?;
    if bytes == 0 || bytes > limit {
        return Err(resource_limit());
    }
    Ok(())
}

fn result_value_matches(kind: ResultColumnKind, nullable: bool, value: &OutputValue) -> bool {
    match (kind, value) {
        (_, OutputValue::Null) => nullable,
        (ResultColumnKind::Decimal, OutputValue::Decimal(_))
        | (ResultColumnKind::Signed64, OutputValue::Signed(_)) => true,
        (ResultColumnKind::Double, OutputValue::Double(value)) => value.is_finite(),
        _ => false,
    }
}

fn catalog_error(kind: CatalogErrorKind) -> Error {
    Error::Catalog { kind }
}

fn check_error(kind: CheckErrorKind) -> Error {
    Error::Check { kind }
}

fn corrupt_row() -> Error {
    check_error(CheckErrorKind::CorruptRow)
}

fn invalid_parameter() -> Error {
    check_error(CheckErrorKind::InvalidParameter)
}

fn invalid_result() -> Error {
    check_error(CheckErrorKind::InvalidResult)
}

fn resource_limit() -> Error {
    check_error(CheckErrorKind::ResourceLimit)
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, str::FromStr, sync::Arc};

    use futures::{executor::block_on, future::BoxFuture};
    use tidb_query_datatype::{codec::mysql::Time, expr::EvalContext};
    use txn_types::{Key, KvPair, TimeStamp};

    use super::*;
    use crate::{
        embedded_sql::{
            executor::CommitEvidence,
            tpcc::schema::{PrimaryHandleTemplate, SqlType},
        },
        storage::{
            local_txn::{PinnedTableGroup, ScanRequest},
            table_group_codec::{
                encode_index_value, encode_row_handle, encode_row_value,
                encode_secondary_index_suffix,
            },
        },
    };

    struct FakeTransaction {
        group: PinnedTableGroup,
        rows: BTreeMap<Vec<u8>, Vec<u8>>,
        scan_requests: usize,
    }

    impl FakeTransaction {
        fn new(rows: BTreeMap<Vec<u8>, Vec<u8>>) -> Self {
            Self {
                group: PinnedTableGroup::for_test(1, 1, 1, 1),
                rows,
                scan_requests: 0,
            }
        }

        fn for_snapshot(snapshot: &CatalogSnapshot, rows: BTreeMap<Vec<u8>, Vec<u8>>) -> Self {
            Self {
                group: PinnedTableGroup::for_test(1, 1, snapshot.versions().metadata, 1),
                rows,
                scan_requests: 0,
            }
        }
    }

    impl ExecutionTransaction for FakeTransaction {
        fn start_ts(&self) -> TimeStamp {
            TimeStamp::new(1)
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
            let result = key
                .to_raw()
                .map_err(|_| Error::RuntimeInvariant)
                .map(|key| self.rows.get(&key).cloned());
            Box::pin(futures::future::ready(result))
        }

        fn scan(&mut self, request: ScanRequest) -> BoxFuture<'_, Result<Vec<KvPair>>> {
            self.scan_requests += 1;
            let start = match request.start_key.to_raw() {
                Ok(key) => key,
                Err(_) => return Box::pin(futures::future::ready(Err(Error::RuntimeInvariant))),
            };
            let end = match request.end_key.to_raw() {
                Ok(key) => key,
                Err(_) => return Box::pin(futures::future::ready(Err(Error::RuntimeInvariant))),
            };
            let mut rows = self
                .rows
                .iter()
                .filter(|(key, _)| {
                    key.as_slice() >= start.as_slice() && key.as_slice() < end.as_slice()
                })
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

    fn snapshot() -> Arc<CatalogSnapshot> {
        CatalogSnapshot::for_test_with_tables(&[
            table_schema("warehouse").unwrap(),
            table_schema("district").unwrap(),
            table_schema("orders").unwrap(),
            table_schema("new_order").unwrap(),
            table_schema("order_line").unwrap(),
            table_schema("history").unwrap(),
            table_schema("customer").unwrap(),
        ])
    }

    fn decimal(value: &str) -> Datum {
        Datum::Decimal(Decimal::from_str(value).unwrap())
    }

    fn default_value(column: crate::embedded_sql::tpcc::schema::ColumnTemplate) -> Datum {
        if column.nullable {
            return Datum::Null;
        }
        match column.sql_type {
            SqlType::Int => Datum::Int(1),
            SqlType::Decimal { .. } => Datum::Decimal(Decimal::from(0)),
            SqlType::DateTime => datetime_value(),
            SqlType::Char { .. } | SqlType::VarChar { .. } => Datum::Bytes(b"x".to_vec()),
        }
    }

    fn datetime_value() -> Datum {
        Datum::DateTime(
            Time::parse_datetime(&mut EvalContext::default(), "2026-07-25 08:00:00", 0, false)
                .unwrap(),
        )
    }

    fn insert_row(
        rows: &mut BTreeMap<Vec<u8>, Vec<u8>>,
        snapshot: &CatalogSnapshot,
        table_name: &'static str,
        overrides: &[(usize, Datum)],
    ) -> Vec<u8> {
        let schema = table_schema(table_name).unwrap();
        let values = row_values(schema, overrides);
        let PrimaryHandleTemplate::Clustered(ordinals) = schema.primary_handle else {
            panic!("test helper requires a clustered table")
        };
        let handle = RowHandle::clustered(
            ordinals
                .iter()
                .map(|ordinal| values[usize::from(*ordinal) - 1].clone())
                .collect(),
        )
        .unwrap();
        insert_values(rows, snapshot, schema, values, handle)
    }

    fn insert_history_row(
        rows: &mut BTreeMap<Vec<u8>, Vec<u8>>,
        snapshot: &CatalogSnapshot,
        row_ordinal: u16,
        overrides: &[(usize, Datum)],
    ) -> Vec<u8> {
        let schema = table_schema("history").unwrap();
        let values = row_values(schema, overrides);
        let PrimaryHandleTemplate::HiddenHistory {
            warehouse_column,
            district_column,
        } = schema.primary_handle
        else {
            panic!("history must use its hidden handle")
        };
        let warehouse_id = match values.get(usize::from(warehouse_column) - 1) {
            Some(Datum::Int(value)) => *value,
            _ => panic!("history warehouse must be an integer"),
        };
        let district_id = match values.get(usize::from(district_column) - 1) {
            Some(Datum::Int(value)) => *value,
            _ => panic!("history district must be an integer"),
        };
        let handle =
            RowHandle::hidden_history(warehouse_id, district_id, TimeStamp::new(1), row_ordinal)
                .unwrap();
        insert_values(rows, snapshot, schema, values, handle)
    }

    fn row_values(schema: &TableSchema, overrides: &[(usize, Datum)]) -> Vec<Datum> {
        let mut values = schema
            .columns
            .iter()
            .copied()
            .map(default_value)
            .collect::<Vec<_>>();
        for (index, value) in overrides {
            values[*index] = value.clone();
        }
        values
    }

    fn insert_values(
        rows: &mut BTreeMap<Vec<u8>, Vec<u8>>,
        snapshot: &CatalogSnapshot,
        schema: &TableSchema,
        values: Vec<Datum>,
        handle: RowHandle,
    ) -> Vec<u8> {
        let table = snapshot.table_by_name(schema.name).unwrap();
        let columns = table_columns(table, schema).unwrap();
        let primary_columns = primary_columns(schema, &columns);
        let encoded_handle = encode_row_handle(&primary_columns, &handle).unwrap();
        let key = snapshot
            .codec()
            .unwrap()
            .row_key(table.table_id(), table.partition_id(), &encoded_handle)
            .unwrap()
            .to_raw()
            .unwrap();
        let value = encode_row_value(table.versions().schema, &columns, &values).unwrap();
        assert!(rows.insert(key.clone(), value).is_none());

        let index_ids = table.secondary_index_ids().collect::<Vec<_>>();
        assert_eq!(schema.secondary_indexes.len(), index_ids.len());
        for (index, index_id) in schema.secondary_indexes.iter().zip(index_ids) {
            let index_columns = index
                .columns
                .iter()
                .map(|ordinal| columns[usize::from(*ordinal) - 1])
                .collect::<Vec<_>>();
            let index_values = index
                .columns
                .iter()
                .map(|ordinal| values[usize::from(*ordinal) - 1].clone())
                .collect::<Vec<_>>();
            let suffix = encode_secondary_index_suffix(
                &index_columns,
                &index_values,
                &primary_columns,
                &handle,
            )
            .unwrap();
            let index_key = snapshot
                .codec()
                .unwrap()
                .secondary_index_key(table.table_id(), table.partition_id(), index_id, &suffix)
                .unwrap()
                .to_raw()
                .unwrap();
            assert!(rows.insert(index_key, encode_index_value()).is_none());
        }
        key
    }

    fn populated_rows(snapshot: &CatalogSnapshot) -> BTreeMap<Vec<u8>, Vec<u8>> {
        let mut rows = BTreeMap::new();
        insert_row(
            &mut rows,
            snapshot,
            "warehouse",
            &[(0, Datum::Int(1)), (8, decimal("100.00"))],
        );
        insert_row(
            &mut rows,
            snapshot,
            "district",
            &[
                (0, Datum::Int(1)),
                (1, Datum::Int(1)),
                (9, decimal("40.00")),
                (10, Datum::Int(11)),
            ],
        );
        insert_row(
            &mut rows,
            snapshot,
            "district",
            &[
                (0, Datum::Int(2)),
                (1, Datum::Int(1)),
                (9, decimal("60.00")),
                (10, Datum::Int(21)),
            ],
        );

        for (district_id, order_id, line_count) in [(1, 9, 1), (1, 10, 2), (2, 20, 1)] {
            insert_row(
                &mut rows,
                snapshot,
                "orders",
                &[
                    (0, Datum::Int(order_id)),
                    (1, Datum::Int(district_id)),
                    (2, Datum::Int(1)),
                    (6, Datum::Int(line_count)),
                ],
            );
        }
        for (district_id, order_id) in [(1, 9), (1, 10), (2, 20)] {
            insert_row(
                &mut rows,
                snapshot,
                "new_order",
                &[
                    (0, Datum::Int(order_id)),
                    (1, Datum::Int(district_id)),
                    (2, Datum::Int(1)),
                ],
            );
        }
        for (district_id, order_id, line_number) in
            [(1, 9, 1), (1, 10, 1), (1, 10, 2), (2, 20, 1), (2, 20, 2)]
        {
            insert_row(
                &mut rows,
                snapshot,
                "order_line",
                &[
                    (0, Datum::Int(order_id)),
                    (1, Datum::Int(district_id)),
                    (2, Datum::Int(1)),
                    (3, Datum::Int(line_number)),
                ],
            );
        }
        insert_history_row(
            &mut rows,
            snapshot,
            0,
            &[
                (3, Datum::Int(1)),
                (4, Datum::Int(1)),
                (6, decimal("40.00")),
            ],
        );
        insert_history_row(
            &mut rows,
            snapshot,
            1,
            &[
                (3, Datum::Int(2)),
                (4, Datum::Int(1)),
                (6, decimal("60.00")),
            ],
        );
        rows
    }

    fn customer_check_rows(snapshot: &CatalogSnapshot) -> BTreeMap<Vec<u8>, Vec<u8>> {
        let mut rows = BTreeMap::new();
        insert_row(
            &mut rows,
            snapshot,
            "district",
            &[
                (0, Datum::Int(1)),
                (1, Datum::Int(1)),
                (9, decimal("40.00")),
            ],
        );
        insert_row(
            &mut rows,
            snapshot,
            "customer",
            &[
                (0, Datum::Int(1)),
                (1, Datum::Int(1)),
                (2, Datum::Int(1)),
                (16, decimal("10.00")),
                (17, decimal("40.00")),
            ],
        );
        insert_row(
            &mut rows,
            snapshot,
            "orders",
            &[
                (0, Datum::Int(1)),
                (1, Datum::Int(1)),
                (2, Datum::Int(1)),
                (3, Datum::Int(1)),
                (5, Datum::Int(1)),
                (6, Datum::Int(1)),
            ],
        );
        insert_row(
            &mut rows,
            snapshot,
            "new_order",
            &[(0, Datum::Int(1)), (1, Datum::Int(1)), (2, Datum::Int(1))],
        );
        insert_row(
            &mut rows,
            snapshot,
            "order_line",
            &[
                (0, Datum::Int(1)),
                (1, Datum::Int(1)),
                (2, Datum::Int(1)),
                (3, Datum::Int(1)),
                (6, datetime_value()),
                (8, decimal("50.00")),
            ],
        );
        insert_history_row(
            &mut rows,
            snapshot,
            0,
            &[
                (0, Datum::Int(1)),
                (1, Datum::Int(1)),
                (2, Datum::Int(1)),
                (3, Datum::Int(1)),
                (4, Datum::Int(1)),
                (6, decimal("40.00")),
            ],
        );
        rows
    }

    fn run(
        plan: CheckPlanId,
        snapshot: &CatalogSnapshot,
        transaction: &mut FakeTransaction,
        parameters: &[ParameterValue],
        page_keys: usize,
    ) -> Result<QueryResult> {
        run_with_workspace(
            plan,
            snapshot,
            transaction,
            parameters,
            page_keys,
            4 * 1024 * 1024,
        )
    }

    fn run_with_workspace(
        plan: CheckPlanId,
        snapshot: &CatalogSnapshot,
        transaction: &mut FakeTransaction,
        parameters: &[ParameterValue],
        page_keys: usize,
        workspace_bytes: u64,
    ) -> Result<QueryResult> {
        block_on(execute(
            &CheckPlan { id: plan },
            snapshot,
            transaction,
            parameters,
            page_keys,
            16 * 1024 * 1024,
            workspace_bytes,
        ))
    }

    #[test]
    fn checks_01_through_04_stream_exact_numeric_results() {
        let snapshot = snapshot();
        let rows = populated_rows(&snapshot);

        let mut check_01_txn = FakeTransaction::new(rows.clone());
        let check_01 = run(
            CheckPlanId::TpccCheck01,
            &snapshot,
            &mut check_01_txn,
            &[ParameterValue::Signed(1)],
            2,
        )
        .unwrap();
        assert_eq!(
            check_01.rows,
            vec![vec![OutputValue::Decimal(
                Decimal::from_str("0.00").unwrap()
            )]]
        );

        let mut check_02_txn = FakeTransaction::new(rows.clone());
        let check_02 = run(
            CheckPlanId::TpccCheck02,
            &snapshot,
            &mut check_02_txn,
            &[
                ParameterValue::Signed(1),
                ParameterValue::Unsigned(1),
                ParameterValue::Signed(1),
            ],
            2,
        )
        .unwrap();
        assert_eq!(
            check_02.rows,
            vec![
                vec![OutputValue::Double(0.0)],
                vec![OutputValue::Double(0.0)]
            ]
        );

        let mut check_03_txn = FakeTransaction::new(rows.clone());
        let check_03 = run(
            CheckPlanId::TpccCheck03,
            &snapshot,
            &mut check_03_txn,
            &[ParameterValue::Signed(1)],
            2,
        )
        .unwrap();
        assert_eq!(
            check_03.rows,
            vec![vec![OutputValue::Signed(0)], vec![OutputValue::Signed(0)]]
        );

        let mut check_04_txn = FakeTransaction::new(rows);
        let check_04 = run(
            CheckPlanId::TpccCheck04,
            &snapshot,
            &mut check_04_txn,
            &[ParameterValue::Signed(1), ParameterValue::Signed(1)],
            2,
        )
        .unwrap();
        assert_eq!(check_04.rows, vec![vec![OutputValue::Signed(1)]]);
        assert_eq!(check_04_txn.scan_requests, 5);
    }

    #[test]
    fn check_execution_accepts_public_tables_from_earlier_catalog_versions() {
        let snapshot = CatalogSnapshot::for_test_with_sequential_table_versions(&[
            table_schema("warehouse").unwrap(),
            table_schema("district").unwrap(),
            table_schema("orders").unwrap(),
            table_schema("new_order").unwrap(),
            table_schema("order_line").unwrap(),
            table_schema("history").unwrap(),
            table_schema("customer").unwrap(),
        ]);
        let rows = populated_rows(&snapshot);
        let mut transaction = FakeTransaction::for_snapshot(&snapshot, rows);

        let result = run(
            CheckPlanId::TpccCheck01,
            &snapshot,
            &mut transaction,
            &[ParameterValue::Signed(1)],
            2,
        )
        .unwrap();

        assert_eq!(
            result.rows,
            vec![vec![OutputValue::Decimal(
                Decimal::from_str("0.00").unwrap()
            )]]
        );
    }

    #[test]
    fn checks_05_through_08_stream_exact_numeric_results() {
        let snapshot = snapshot();
        let rows = populated_rows(&snapshot);

        for (plan, expected) in [
            (CheckPlanId::TpccCheck05, 0),
            (CheckPlanId::TpccCheck06, 1),
            (CheckPlanId::TpccCheck07, 0),
            (CheckPlanId::TpccCheck08, 0),
        ] {
            let mut transaction = FakeTransaction::new(rows.clone());
            assert_eq!(
                run(
                    plan,
                    &snapshot,
                    &mut transaction,
                    &[ParameterValue::Signed(1)],
                    2,
                )
                .unwrap()
                .rows,
                vec![vec![OutputValue::Signed(expected)]]
            );
        }
    }

    #[test]
    fn checks_05_through_08_preserve_left_join_and_null_semantics() {
        let snapshot = snapshot();
        let mut rows = BTreeMap::new();
        insert_row(
            &mut rows,
            &snapshot,
            "warehouse",
            &[(0, Datum::Int(1)), (8, Datum::Null)],
        );
        insert_history_row(
            &mut rows,
            &snapshot,
            0,
            &[(4, Datum::Int(1)), (6, decimal("50.00"))],
        );
        insert_row(
            &mut rows,
            &snapshot,
            "orders",
            &[
                (0, Datum::Int(1)),
                (1, Datum::Int(1)),
                (2, Datum::Int(1)),
                (5, Datum::Null),
                (6, Datum::Null),
            ],
        );
        insert_row(
            &mut rows,
            &snapshot,
            "orders",
            &[
                (0, Datum::Int(2)),
                (1, Datum::Int(1)),
                (2, Datum::Int(1)),
                (5, Datum::Int(1)),
                (6, Datum::Int(1)),
            ],
        );
        insert_row(
            &mut rows,
            &snapshot,
            "new_order",
            &[(0, Datum::Int(2)), (1, Datum::Int(1)), (2, Datum::Int(1))],
        );
        insert_row(
            &mut rows,
            &snapshot,
            "order_line",
            &[
                (0, Datum::Int(1)),
                (1, Datum::Int(1)),
                (2, Datum::Int(1)),
                (3, Datum::Int(1)),
                (6, datetime_value()),
            ],
        );
        insert_row(
            &mut rows,
            &snapshot,
            "order_line",
            &[
                (0, Datum::Int(2)),
                (1, Datum::Int(1)),
                (2, Datum::Int(1)),
                (3, Datum::Int(1)),
                (6, Datum::Null),
            ],
        );

        for (plan, expected) in [
            (CheckPlanId::TpccCheck05, 2),
            (CheckPlanId::TpccCheck06, 0),
            (CheckPlanId::TpccCheck07, 2),
            (CheckPlanId::TpccCheck08, 0),
        ] {
            let mut transaction = FakeTransaction::new(rows.clone());
            assert_eq!(
                run(
                    plan,
                    &snapshot,
                    &mut transaction,
                    &[ParameterValue::Signed(1)],
                    2,
                )
                .unwrap()
                .rows,
                vec![vec![OutputValue::Signed(expected)]]
            );
        }
    }

    #[test]
    fn checks_09_through_12_stream_exact_customer_and_district_results() {
        let snapshot = snapshot();
        let rows = customer_check_rows(&snapshot);

        for (plan, parameters, expected) in [
            (
                CheckPlanId::TpccCheck09,
                vec![ParameterValue::Signed(1), ParameterValue::Signed(1)],
                0,
            ),
            (
                CheckPlanId::TpccCheck10,
                vec![
                    ParameterValue::Signed(1),
                    ParameterValue::Signed(1),
                    ParameterValue::Signed(1),
                ],
                0,
            ),
            (CheckPlanId::TpccCheck11, vec![ParameterValue::Signed(1)], 1),
            (
                CheckPlanId::TpccCheck12,
                vec![ParameterValue::Signed(1), ParameterValue::Signed(1)],
                0,
            ),
        ] {
            let mut transaction = FakeTransaction::new(rows.clone());
            assert_eq!(
                run(plan, &snapshot, &mut transaction, &parameters, 2)
                    .unwrap()
                    .rows,
                vec![vec![OutputValue::Signed(expected)]]
            );
        }
    }

    #[test]
    fn customer_checks_preserve_sql_null_comparison_semantics() {
        let snapshot = snapshot();
        let mut rows = BTreeMap::new();
        insert_row(
            &mut rows,
            &snapshot,
            "customer",
            &[
                (0, Datum::Int(1)),
                (1, Datum::Int(1)),
                (2, Datum::Int(1)),
                (16, Datum::Null),
                (17, decimal("1.00")),
            ],
        );

        for (plan, parameters) in [
            (
                CheckPlanId::TpccCheck10,
                vec![
                    ParameterValue::Signed(1),
                    ParameterValue::Signed(1),
                    ParameterValue::Signed(1),
                ],
            ),
            (
                CheckPlanId::TpccCheck12,
                vec![ParameterValue::Signed(1), ParameterValue::Signed(1)],
            ),
        ] {
            let mut transaction = FakeTransaction::new(rows.clone());
            assert_eq!(
                run(plan, &snapshot, &mut transaction, &parameters, 4096)
                    .unwrap()
                    .rows,
                vec![vec![OutputValue::Signed(0)]]
            );
        }
    }

    #[test]
    fn customer_workspace_index_and_arithmetic_fail_closed() {
        let snapshot = snapshot();
        let workspace_bytes = customer_workspace_bytes(CUSTOMERS_PER_WAREHOUSE).unwrap();
        assert!(workspace_bytes <= 4 * 1024 * 1024);

        let mut workspace_transaction = FakeTransaction::new(customer_check_rows(&snapshot));
        assert!(matches!(
            run_with_workspace(
                CheckPlanId::TpccCheck10,
                &snapshot,
                &mut workspace_transaction,
                &[
                    ParameterValue::Signed(1),
                    ParameterValue::Signed(1),
                    ParameterValue::Signed(1),
                ],
                4096,
                workspace_bytes - 1,
            ),
            Err(Error::Check {
                kind: CheckErrorKind::ResourceLimit
            })
        ));

        let mut corrupt_rows = customer_check_rows(&snapshot);
        let history = RowTable::load(&snapshot, "history").unwrap();
        let index = history.secondary_index("idx_h_c_w_id").unwrap();
        let (start, end) = index
            .value_prefix_range(snapshot.codec().unwrap(), &[Datum::Int(1)])
            .unwrap()
            .into_bounds();
        let start = start.to_raw().unwrap();
        let end = end.to_raw().unwrap();
        let index_value = corrupt_rows
            .iter_mut()
            .find(|(key, _)| key.as_slice() >= start.as_slice() && key.as_slice() < end.as_slice())
            .map(|(_, value)| value)
            .unwrap();
        *index_value = vec![0];
        let mut corrupt_transaction = FakeTransaction::new(corrupt_rows);
        assert!(matches!(
            run(
                CheckPlanId::TpccCheck10,
                &snapshot,
                &mut corrupt_transaction,
                &[
                    ParameterValue::Signed(1),
                    ParameterValue::Signed(1),
                    ParameterValue::Signed(1),
                ],
                4096,
            ),
            Err(Error::Check {
                kind: CheckErrorKind::CorruptRow
            })
        ));

        let maximum = Decimal::from_str(
            "999999999999999999999999999999999999999999999999999999999999999999999999999999999",
        )
        .unwrap();
        assert!(matches!(
            checked_decimal(&maximum + &maximum),
            Err(Error::Check {
                kind: CheckErrorKind::InvalidResult
            })
        ));
    }

    #[test]
    fn check_05_page_workspace_and_check_08_malformed_history_fail_typed() {
        let snapshot = snapshot();
        let mut workspace_transaction = FakeTransaction::new(populated_rows(&snapshot));
        assert!(matches!(
            run_with_workspace(
                CheckPlanId::TpccCheck05,
                &snapshot,
                &mut workspace_transaction,
                &[ParameterValue::Signed(1)],
                4096,
                1,
            ),
            Err(Error::Check {
                kind: CheckErrorKind::ResourceLimit
            })
        ));

        let mut page_transaction = FakeTransaction::new(populated_rows(&snapshot));
        assert!(matches!(
            run(
                CheckPlanId::TpccCheck05,
                &snapshot,
                &mut page_transaction,
                &[ParameterValue::Signed(1)],
                1,
            ),
            Err(Error::Check {
                kind: CheckErrorKind::ResourceLimit
            })
        ));

        let mut corrupt_rows = BTreeMap::new();
        let key = insert_history_row(
            &mut corrupt_rows,
            &snapshot,
            0,
            &[(4, Datum::Int(1)), (6, decimal("1.00"))],
        );
        *corrupt_rows.get_mut(&key).unwrap() = vec![0];
        let mut corrupt_transaction = FakeTransaction::new(corrupt_rows);
        assert!(matches!(
            run(
                CheckPlanId::TpccCheck08,
                &snapshot,
                &mut corrupt_transaction,
                &[ParameterValue::Signed(1)],
                4096,
            ),
            Err(Error::Check {
                kind: CheckErrorKind::CorruptRow
            })
        ));
    }

    #[test]
    fn check_01_preserves_null_aggregate_and_single_row_shape() {
        let snapshot = snapshot();
        let mut rows = BTreeMap::new();
        insert_row(
            &mut rows,
            &snapshot,
            "warehouse",
            &[(0, Datum::Int(1)), (8, Datum::Null)],
        );
        insert_row(
            &mut rows,
            &snapshot,
            "district",
            &[(0, Datum::Int(1)), (1, Datum::Int(1)), (9, Datum::Null)],
        );
        let mut transaction = FakeTransaction::new(rows);
        assert_eq!(
            run(
                CheckPlanId::TpccCheck01,
                &snapshot,
                &mut transaction,
                &[ParameterValue::Signed(1)],
                4096,
            )
            .unwrap()
            .rows,
            vec![vec![OutputValue::Null]]
        );
    }

    #[test]
    fn corrupt_rows_and_checked_integer_overflow_fail_typed() {
        let snapshot = snapshot();
        let mut corrupt_rows = BTreeMap::new();
        let corrupt_key = insert_row(
            &mut corrupt_rows,
            &snapshot,
            "new_order",
            &[(0, Datum::Int(1)), (1, Datum::Int(1)), (2, Datum::Int(1))],
        );
        *corrupt_rows.get_mut(&corrupt_key).unwrap() = vec![0];
        let mut corrupt_transaction = FakeTransaction::new(corrupt_rows);
        assert!(matches!(
            run(
                CheckPlanId::TpccCheck03,
                &snapshot,
                &mut corrupt_transaction,
                &[ParameterValue::Signed(1)],
                4096,
            ),
            Err(Error::Check {
                kind: CheckErrorKind::CorruptRow
            })
        ));

        let mut overflow_rows = BTreeMap::new();
        insert_row(
            &mut overflow_rows,
            &snapshot,
            "district",
            &[
                (0, Datum::Int(1)),
                (1, Datum::Int(1)),
                (10, Datum::Int(i64::MAX)),
            ],
        );
        insert_row(
            &mut overflow_rows,
            &snapshot,
            "orders",
            &[
                (0, Datum::Int(i64::MIN)),
                (1, Datum::Int(1)),
                (2, Datum::Int(1)),
            ],
        );
        insert_row(
            &mut overflow_rows,
            &snapshot,
            "new_order",
            &[(0, Datum::Int(1)), (1, Datum::Int(1)), (2, Datum::Int(1))],
        );
        let mut overflow_transaction = FakeTransaction::new(overflow_rows);
        assert!(matches!(
            run(
                CheckPlanId::TpccCheck02,
                &snapshot,
                &mut overflow_transaction,
                &[
                    ParameterValue::Signed(1),
                    ParameterValue::Signed(1),
                    ParameterValue::Signed(1),
                ],
                4096,
            ),
            Err(Error::Check {
                kind: CheckErrorKind::InvalidResult
            })
        ));
    }
}
