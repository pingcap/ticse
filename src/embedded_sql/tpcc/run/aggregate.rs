// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Frozen local joins and bounded streaming aggregate state for TPCC run plans.

// The transaction coordinators consume these operators in later U7 steps.
#![allow(dead_code)]

use std::{convert::TryFrom, fmt, mem::size_of};

use tidb_query_datatype::codec::mysql::{Decimal, Res as DecimalResult};
use txn_types::TimeStamp;

use super::{
    index::SecondaryIndexPage,
    inventory::{LocalAccessOperator, TpccRunStatementId},
    plan::{BoundCatalogDependency, BoundColumn, LocalTpccPlan},
    range::PrimaryRangePage,
    read::{PrimaryBatchRead, PrimaryPointRead},
    value::{DecodedRow, ResultBuilder, TypedQueryResult},
};
use crate::{
    embedded_sql::{
        catalog::snapshot::CatalogIdentity,
        error::{Error, Result},
        types::{ErrorClass, RowErrorKind},
    },
    storage::table_group_codec::{Datum, RowHandle, encode_row_handle},
};

const DELIVERY_DISTRICT_COUNT: usize = 10;
const MAX_DELIVERY_ORDER_LINES: usize = DELIVERY_DISTRICT_COUNT * 15;
const MAX_CUSTOMERS_PER_DISTRICT: usize = 3_000;
const MAX_STOCK_LEVEL_ORDER_LINES: usize = 20 * 15;

/// Evaluates NO-01's only permitted point join and exact projection.
pub(crate) fn new_order_customer_warehouse_join(
    plan: &LocalTpccPlan,
    customer: &PrimaryPointRead,
    warehouse: &PrimaryPointRead,
) -> Result<TypedQueryResult> {
    validate_exact_plan(
        plan,
        TpccRunStatementId::NewOrderSelectCustomerWarehouse,
        &[
            LocalAccessOperator::PrimaryPointGet,
            LocalAccessOperator::LocalPointJoin,
        ],
        2,
    )?;
    if !customer.binding().matches_plan(plan)
        || !customer.binding().same_workspace(warehouse.binding())
        || customer.usage().input_key_count() != 1
        || customer.usage().storage_request_count() != 1
        || warehouse.usage().input_key_count() != 2
        || warehouse.usage().storage_request_count() != 2
        || customer.usage().request_bytes() > warehouse.usage().request_bytes()
        || customer.usage().returned_bytes() > warehouse.usage().returned_bytes()
        || customer.usage().decoded_bytes() > warehouse.usage().decoded_bytes()
    {
        return Err(Error::RuntimeInvariant);
    }
    project_new_order_rows(plan, customer.row(), warehouse.row())
}

fn project_new_order_rows(
    plan: &LocalTpccPlan,
    customer: Option<&DecodedRow>,
    warehouse: Option<&DecodedRow>,
) -> Result<TypedQueryResult> {
    let mut result = ResultBuilder::new(plan)?;
    let (Some(customer), Some(warehouse)) = (customer, warehouse) else {
        return Ok(result.finish());
    };
    let customer_dependency = &plan.dependencies()[0];
    let warehouse_dependency = &plan.dependencies()[1];
    if row_int(customer, customer_dependency, "c_w_id")?
        != row_int(warehouse, warehouse_dependency, "w_id")?
    {
        return Err(corrupt_row());
    }
    result.push(vec![
        row_value(customer, customer_dependency, "c_discount")?.clone(),
        row_value(customer, customer_dependency, "c_last")?.clone(),
        row_value(customer, customer_dependency, "c_credit")?.clone(),
        row_value(warehouse, warehouse_dependency, "w_tax")?.clone(),
    ])?;
    Ok(result.finish())
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct AggregateUsage {
    input_rows: usize,
    distinct_keys: usize,
    lookup_rows: usize,
    output_rows: usize,
    workspace_peak_bytes: u64,
}

impl AggregateUsage {
    pub(crate) fn input_rows(self) -> usize {
        self.input_rows
    }

    pub(crate) fn distinct_keys(self) -> usize {
        self.distinct_keys
    }

    pub(crate) fn lookup_rows(self) -> usize {
        self.lookup_rows
    }

    pub(crate) fn output_rows(self) -> usize {
        self.output_rows
    }

    pub(crate) fn workspace_peak_bytes(self) -> u64 {
        self.workspace_peak_bytes
    }
}

/// Streaming COUNT state for OS-01's bounded index-only customer scan.
pub(crate) struct CustomerCount {
    count: usize,
    maximum: usize,
    workspace_limit: u64,
    catalog_identity: CatalogIdentity,
    source_workspace_id: Option<u64>,
    source_start_ts: Option<TimeStamp>,
    source_accessed_rows: usize,
    failed: bool,
}

impl CustomerCount {
    pub(crate) fn new(plan: &LocalTpccPlan) -> Result<Self> {
        validate_exact_plan(
            plan,
            TpccRunStatementId::OrderStatusCountCustomersByLastName,
            &[
                LocalAccessOperator::SecondaryIndexPrefixScan,
                LocalAccessOperator::StreamingCount,
            ],
            1,
        )?;
        if usize::from(plan.bounds().maximum_accessed_rows) != MAX_CUSTOMERS_PER_DISTRICT {
            return Err(Error::RuntimeInvariant);
        }
        let workspace_limit = plan.bounds().maximum_workspace_bytes;
        if usize_to_u64(size_of::<Self>())? > workspace_limit {
            return Err(resource_limit());
        }
        Ok(Self {
            count: 0,
            maximum: MAX_CUSTOMERS_PER_DISTRICT,
            workspace_limit,
            catalog_identity: plan.catalog_identity().clone(),
            source_workspace_id: None,
            source_start_ts: None,
            source_accessed_rows: 0,
            failed: false,
        })
    }

    pub(crate) fn add_page(&mut self, page: &SecondaryIndexPage<'_>) -> Result<()> {
        let result = (|| {
            if self.failed
                || page.plan_id() != TpccRunStatementId::OrderStatusCountCustomersByLastName
                || page.catalog_identity() != &self.catalog_identity
                || self
                    .source_workspace_id
                    .is_some_and(|workspace_id| workspace_id != page.workspace_id())
            {
                return Err(Error::RuntimeInvariant);
            }
            let start_ts = page.start_ts().ok_or(Error::RuntimeInvariant)?;
            let usage = page.usage();
            let source_accessed_rows = self
                .source_accessed_rows
                .checked_add(page.entries().len())
                .ok_or_else(resource_limit)?;
            if self
                .source_start_ts
                .is_some_and(|expected| expected != start_ts)
                || usize::from(usage.accessed_entry_count()) != source_accessed_rows
            {
                return Err(Error::RuntimeInvariant);
            }
            validate_combined_workspace(
                self.workspace_limit,
                usize_to_u64(size_of::<Self>())?,
                usage.workspace_peak_bytes(),
            )?;
            self.source_workspace_id = Some(page.workspace_id());
            self.source_start_ts = Some(start_ts);
            self.add(page.entries().len())?;
            self.source_accessed_rows = source_accessed_rows;
            Ok(())
        })();
        self.finish_step(result)
    }

    fn add(&mut self, count: usize) -> Result<()> {
        let result = (|| {
            if self.failed {
                return Err(Error::RuntimeInvariant);
            }
            let next = self.count.checked_add(count).ok_or_else(resource_limit)?;
            if next > self.maximum {
                return Err(resource_limit());
            }
            self.count = next;
            Ok(())
        })();
        self.finish_step(result)
    }

    pub(crate) fn finish(mut self, plan: &LocalTpccPlan) -> Result<TypedQueryResult> {
        let result = (|| {
            validate_exact_plan(
                plan,
                TpccRunStatementId::OrderStatusCountCustomersByLastName,
                &[
                    LocalAccessOperator::SecondaryIndexPrefixScan,
                    LocalAccessOperator::StreamingCount,
                ],
                1,
            )?;
            if self.failed
                || self.workspace_limit != plan.bounds().maximum_workspace_bytes
                || &self.catalog_identity != plan.catalog_identity()
            {
                return Err(Error::RuntimeInvariant);
            }
            let mut result = ResultBuilder::new(plan)?;
            result.push(vec![Datum::Int(
                i64::try_from(self.count).map_err(|_| resource_limit())?,
            )])?;
            Ok(result.finish())
        })();
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    pub(crate) fn usage(&self) -> AggregateUsage {
        AggregateUsage {
            input_rows: self.count,
            output_rows: usize::from(!self.failed),
            workspace_peak_bytes: u64::try_from(size_of::<Self>()).unwrap_or(u64::MAX),
            ..AggregateUsage::default()
        }
    }

    fn finish_step<T>(&mut self, result: Result<T>) -> Result<T> {
        if result.is_err() {
            self.failed = true;
        }
        result
    }
}

impl fmt::Debug for CustomerCount {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CustomerCount")
            .field("count", &self.count)
            .field("failed", &self.failed)
            .finish()
    }
}

/// Fixed ten-district checked Decimal SUM state for DE-06.
pub(crate) struct DeliveryAmountSums {
    sums: [Option<Decimal>; DELIVERY_DISTRICT_COUNT],
    seen: [bool; DELIVERY_DISTRICT_COUNT],
    group_rows: [u8; DELIVERY_DISTRICT_COUNT],
    input_rows: usize,
    workspace_limit: u64,
    catalog_identity: CatalogIdentity,
    source_workspace_id: Option<u64>,
    source_start_ts: Option<TimeStamp>,
    source_accessed_rows: usize,
    failed: bool,
}

impl DeliveryAmountSums {
    pub(crate) fn new(plan: &LocalTpccPlan) -> Result<Self> {
        validate_exact_plan(
            plan,
            TpccRunStatementId::DeliverySumOrderLineAmounts,
            &[
                LocalAccessOperator::PrimaryPrefixScan,
                LocalAccessOperator::StreamingSum,
            ],
            1,
        )?;
        if usize::from(plan.bounds().maximum_accessed_rows) != MAX_DELIVERY_ORDER_LINES {
            return Err(Error::RuntimeInvariant);
        }
        let state_bytes = usize_to_u64(size_of::<Self>())?;
        if state_bytes > plan.bounds().maximum_workspace_bytes {
            return Err(resource_limit());
        }
        Ok(Self {
            sums: std::array::from_fn(|_| None),
            seen: [false; DELIVERY_DISTRICT_COUNT],
            group_rows: [0; DELIVERY_DISTRICT_COUNT],
            input_rows: 0,
            workspace_limit: plan.bounds().maximum_workspace_bytes,
            catalog_identity: plan.catalog_identity().clone(),
            source_workspace_id: None,
            source_start_ts: None,
            source_accessed_rows: 0,
            failed: false,
        })
    }

    pub(crate) fn add_page(
        &mut self,
        plan: &LocalTpccPlan,
        page: &PrimaryRangePage<'_>,
    ) -> Result<()> {
        self.bind_range_page(plan, page)?;
        for row in page.rows() {
            self.add_row(plan, row)?;
        }
        Ok(())
    }

    fn bind_range_page(&mut self, plan: &LocalTpccPlan, page: &PrimaryRangePage<'_>) -> Result<()> {
        let result = (|| {
            validate_delivery_plan(self, plan)?;
            let start_ts = page.start_ts().ok_or(Error::RuntimeInvariant)?;
            let usage = page.usage();
            let source_accessed_rows = self
                .source_accessed_rows
                .checked_add(page.rows().len())
                .ok_or_else(resource_limit)?;
            if page.plan_id() != plan.id()
                || page.catalog_identity() != &self.catalog_identity
                || self
                    .source_workspace_id
                    .is_some_and(|workspace_id| workspace_id != page.workspace_id())
                || self
                    .source_start_ts
                    .is_some_and(|expected| expected != start_ts)
                || usize::from(usage.accessed_row_count()) != source_accessed_rows
            {
                return Err(Error::RuntimeInvariant);
            }
            validate_combined_workspace(
                self.workspace_limit,
                usize_to_u64(size_of::<Self>())?,
                usage.workspace_peak_bytes(),
            )?;
            self.source_workspace_id = Some(page.workspace_id());
            self.source_start_ts = Some(start_ts);
            self.source_accessed_rows = source_accessed_rows;
            Ok(())
        })();
        self.finish_step(result)
    }

    fn add_row(&mut self, plan: &LocalTpccPlan, row: &DecodedRow) -> Result<()> {
        let result = (|| {
            validate_delivery_plan(self, plan)?;
            let next = self.input_rows.checked_add(1).ok_or_else(resource_limit)?;
            if next > MAX_DELIVERY_ORDER_LINES {
                return Err(resource_limit());
            }
            let dependency = &plan.dependencies()[0];
            let district_id = row_int(row, dependency, "ol_d_id")?;
            let slot = district_slot(district_id)?;
            let group_rows = self.group_rows[slot]
                .checked_add(1)
                .filter(|rows| *rows <= 15)
                .ok_or_else(resource_limit)?;
            let amount = match row_value(row, dependency, "ol_amount")? {
                Datum::Decimal(value) => Some(*value),
                Datum::Null => None,
                _ => return Err(corrupt_row()),
            };
            self.seen[slot] = true;
            self.group_rows[slot] = group_rows;
            if let Some(amount) = amount {
                self.sums[slot] = Some(match self.sums[slot].take() {
                    Some(current) => checked_decimal(&current + &amount)?,
                    None => amount,
                });
            }
            self.input_rows = next;
            Ok(())
        })();
        self.finish_step(result)
    }

    pub(crate) fn finish(mut self, plan: &LocalTpccPlan) -> Result<TypedQueryResult> {
        let result = (|| {
            validate_delivery_plan(&self, plan)?;
            let mut result = ResultBuilder::new(plan)?;
            for slot in 0..DELIVERY_DISTRICT_COUNT {
                if self.seen[slot] {
                    result.push(vec![
                        Datum::Int(i64::try_from(slot + 1).map_err(|_| resource_limit())?),
                        self.sums[slot].map(Datum::Decimal).unwrap_or(Datum::Null),
                    ])?;
                }
            }
            Ok(result.finish())
        })();
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    pub(crate) fn usage(&self) -> AggregateUsage {
        AggregateUsage {
            input_rows: self.input_rows,
            output_rows: self.seen.iter().filter(|seen| **seen).count(),
            workspace_peak_bytes: usize_to_u64(size_of::<Self>()).unwrap_or(u64::MAX),
            ..AggregateUsage::default()
        }
    }

    fn finish_step<T>(&mut self, result: Result<T>) -> Result<T> {
        if result.is_err() {
            self.failed = true;
        }
        result
    }
}

impl fmt::Debug for DeliveryAmountSums {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DeliveryAmountSums")
            .field("usage", &self.usage())
            .field("failed", &self.failed)
            .finish()
    }
}

/// Bounded SL-02 order-line distinct state and same-warehouse stock join.
pub(crate) struct StockLevelJoin {
    warehouse_id: i64,
    district_id: i64,
    first_order_id: i64,
    end_order_id: i64,
    threshold: i64,
    item_ids: Vec<i64>,
    order_rows: [u8; 20],
    input_rows: usize,
    workspace_limit: u64,
    catalog_identity: CatalogIdentity,
    source_workspace_id: Option<u64>,
    source_start_ts: Option<TimeStamp>,
    source_accessed_rows: usize,
    handles_built: bool,
    failed: bool,
}

impl StockLevelJoin {
    pub(crate) fn new(
        plan: &LocalTpccPlan,
        warehouse_id: i64,
        district_id: i64,
        end_order_id: i64,
        threshold: i64,
    ) -> Result<Self> {
        validate_stock_level_plan(plan)?;
        let first_order_id = end_order_id.checked_sub(20).ok_or_else(invalid_input)?;
        if warehouse_id <= 0
            || district_id <= 0
            || first_order_id <= 0
            || !(10..=20).contains(&threshold)
        {
            return Err(invalid_input());
        }
        let workspace_limit = plan.bounds().maximum_workspace_bytes;
        let item_bytes = MAX_STOCK_LEVEL_ORDER_LINES
            .checked_mul(size_of::<i64>())
            .ok_or_else(resource_limit)?;
        validate_combined_workspace(
            workspace_limit,
            usize_to_u64(size_of::<Self>())?,
            usize_to_u64(item_bytes)?,
        )?;
        Ok(Self {
            warehouse_id,
            district_id,
            first_order_id,
            end_order_id,
            threshold,
            item_ids: Vec::with_capacity(MAX_STOCK_LEVEL_ORDER_LINES),
            order_rows: [0; 20],
            input_rows: 0,
            workspace_limit,
            catalog_identity: plan.catalog_identity().clone(),
            source_workspace_id: None,
            source_start_ts: None,
            source_accessed_rows: 0,
            handles_built: false,
            failed: false,
        })
    }

    pub(crate) fn add_page(
        &mut self,
        plan: &LocalTpccPlan,
        page: &PrimaryRangePage<'_>,
    ) -> Result<()> {
        self.bind_range_page(plan, page)?;
        for row in page.rows() {
            self.add_order_line(plan, row)?;
        }
        Ok(())
    }

    fn bind_range_page(&mut self, plan: &LocalTpccPlan, page: &PrimaryRangePage<'_>) -> Result<()> {
        let result = (|| {
            self.validate(plan)?;
            let start_ts = page.start_ts().ok_or(Error::RuntimeInvariant)?;
            let usage = page.usage();
            let source_accessed_rows = self
                .source_accessed_rows
                .checked_add(page.rows().len())
                .ok_or_else(resource_limit)?;
            if page.plan_id() != plan.id()
                || page.catalog_identity() != &self.catalog_identity
                || self
                    .source_workspace_id
                    .is_some_and(|workspace_id| workspace_id != page.workspace_id())
                || self
                    .source_start_ts
                    .is_some_and(|expected| expected != start_ts)
                || usize::from(usage.accessed_row_count()) != source_accessed_rows
            {
                return Err(Error::RuntimeInvariant);
            }
            validate_combined_workspace(
                self.workspace_limit,
                self.usage().workspace_peak_bytes(),
                usage.workspace_peak_bytes(),
            )?;
            self.source_workspace_id = Some(page.workspace_id());
            self.source_start_ts = Some(start_ts);
            self.source_accessed_rows = source_accessed_rows;
            Ok(())
        })();
        self.finish_step(result)
    }

    fn add_order_line(&mut self, plan: &LocalTpccPlan, row: &DecodedRow) -> Result<()> {
        let result = (|| {
            self.validate(plan)?;
            if self.handles_built {
                return Err(Error::RuntimeInvariant);
            }
            let next = self.input_rows.checked_add(1).ok_or_else(resource_limit)?;
            if next > MAX_STOCK_LEVEL_ORDER_LINES {
                return Err(resource_limit());
            }
            let dependency = &plan.dependencies()[0];
            let warehouse_id = row_int(row, dependency, "ol_w_id")?;
            let district_id = row_int(row, dependency, "ol_d_id")?;
            let order_id = row_int(row, dependency, "ol_o_id")?;
            if warehouse_id != self.warehouse_id
                || district_id != self.district_id
                || order_id < self.first_order_id
                || order_id >= self.end_order_id
            {
                return Err(corrupt_row());
            }
            let order_slot = usize::try_from(
                order_id
                    .checked_sub(self.first_order_id)
                    .ok_or_else(corrupt_row)?,
            )
            .map_err(|_| corrupt_row())?;
            let order_rows = self.order_rows[order_slot]
                .checked_add(1)
                .filter(|rows| *rows <= 15)
                .ok_or_else(resource_limit)?;
            match row_value(row, dependency, "ol_i_id")? {
                Datum::Int(item_id) if *item_id > 0 => self.item_ids.push(*item_id),
                Datum::Null => {}
                _ => return Err(corrupt_row()),
            }
            self.order_rows[order_slot] = order_rows;
            self.input_rows = next;
            Ok(())
        })();
        self.finish_step(result)
    }

    pub(crate) fn stock_handles(&mut self, plan: &LocalTpccPlan) -> Result<Vec<RowHandle>> {
        let result = (|| {
            self.validate(plan)?;
            if self.handles_built {
                return Err(Error::RuntimeInvariant);
            }
            self.item_ids.sort_unstable();
            self.item_ids.dedup();
            let handles = self
                .item_ids
                .iter()
                .map(|item_id| {
                    RowHandle::clustered(vec![Datum::Int(self.warehouse_id), Datum::Int(*item_id)])
                        .map_err(|_| Error::RuntimeInvariant)
                })
                .collect::<Result<Vec<_>>>()?;
            let handle_bytes = handles
                .capacity()
                .checked_mul(size_of::<RowHandle>())
                .and_then(|bytes| {
                    self.item_ids
                        .len()
                        .checked_mul(2)
                        .and_then(|values| values.checked_mul(size_of::<Datum>()))
                        .and_then(|values| bytes.checked_add(values))
                })
                .ok_or_else(resource_limit)?;
            if self
                .usage()
                .workspace_peak_bytes()
                .checked_add(usize_to_u64(handle_bytes)?)
                .is_none_or(|bytes| bytes > self.workspace_limit)
            {
                return Err(resource_limit());
            }
            self.handles_built = true;
            Ok(handles)
        })();
        self.finish_step(result)
    }

    pub(crate) fn finish(
        mut self,
        plan: &LocalTpccPlan,
        stock_rows: &PrimaryBatchRead,
    ) -> Result<TypedQueryResult> {
        let result = (|| {
            self.validate(plan)?;
            if !self.handles_built
                || stock_rows.input_count() != self.item_ids.len()
                || stock_rows.unique_key_count() != self.item_ids.len()
            {
                return Err(Error::RuntimeInvariant);
            }
            let read_usage = stock_rows.usage();
            if !stock_rows.binding().matches_plan(plan)
                || self
                    .source_start_ts
                    .is_some_and(|start_ts| !stock_rows.binding().same_snapshot(start_ts))
                || read_usage.input_key_count() != self.item_ids.len()
                || read_usage.storage_request_count() != self.item_ids.len()
                || self
                    .input_rows
                    .checked_add(self.item_ids.len())
                    .is_none_or(|rows| rows > usize::from(plan.bounds().maximum_accessed_rows))
                || self
                    .usage()
                    .workspace_peak_bytes()
                    .checked_add(read_usage.workspace_peak_bytes())
                    .is_none_or(|bytes| bytes > self.workspace_limit)
            {
                return Err(Error::RuntimeInvariant);
            }
            let dependency = &plan.dependencies()[1];
            let mut count = 0_i64;
            for (index, expected_item_id) in self.item_ids.iter().enumerate() {
                let expected_handle = RowHandle::clustered(vec![
                    Datum::Int(self.warehouse_id),
                    Datum::Int(*expected_item_id),
                ])
                .map_err(|_| Error::RuntimeInvariant)?;
                let expected_handle =
                    encode_row_handle(&dependency.primary_columns, &expected_handle)
                        .map_err(|_| Error::RuntimeInvariant)?;
                if stock_rows.encoded_handle_for_input(index) != Some(expected_handle.as_slice()) {
                    return Err(Error::RuntimeInvariant);
                }
                let Some(row) = stock_rows.row_for_input(index) else {
                    continue;
                };
                count = add_low_stock_row(
                    count,
                    row,
                    dependency,
                    self.warehouse_id,
                    *expected_item_id,
                    self.threshold,
                )?;
            }
            let mut result = ResultBuilder::new(plan)?;
            result.push(vec![Datum::Int(count)])?;
            Ok(result.finish())
        })();
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    pub(crate) fn usage(&self) -> AggregateUsage {
        let item_bytes = self
            .item_ids
            .capacity()
            .checked_mul(size_of::<i64>())
            .and_then(|bytes| usize_to_u64(bytes).ok())
            .unwrap_or(u64::MAX);
        AggregateUsage {
            input_rows: self.input_rows,
            distinct_keys: if self.handles_built {
                self.item_ids.len()
            } else {
                0
            },
            workspace_peak_bytes: item_bytes
                .saturating_add(usize_to_u64(size_of::<Self>()).unwrap_or(u64::MAX)),
            ..AggregateUsage::default()
        }
    }

    fn validate(&self, plan: &LocalTpccPlan) -> Result<()> {
        validate_stock_level_plan(plan)?;
        if self.failed
            || self.workspace_limit != plan.bounds().maximum_workspace_bytes
            || &self.catalog_identity != plan.catalog_identity()
        {
            return Err(Error::RuntimeInvariant);
        }
        Ok(())
    }

    fn finish_step<T>(&mut self, result: Result<T>) -> Result<T> {
        if result.is_err() {
            self.failed = true;
        }
        result
    }
}

impl fmt::Debug for StockLevelJoin {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StockLevelJoin")
            .field("usage", &self.usage())
            .field("handles_built", &self.handles_built)
            .field("failed", &self.failed)
            .finish()
    }
}

fn validate_delivery_plan(state: &DeliveryAmountSums, plan: &LocalTpccPlan) -> Result<()> {
    validate_exact_plan(
        plan,
        TpccRunStatementId::DeliverySumOrderLineAmounts,
        &[
            LocalAccessOperator::PrimaryPrefixScan,
            LocalAccessOperator::StreamingSum,
        ],
        1,
    )?;
    if state.failed
        || state.workspace_limit != plan.bounds().maximum_workspace_bytes
        || &state.catalog_identity != plan.catalog_identity()
    {
        return Err(Error::RuntimeInvariant);
    }
    Ok(())
}

fn validate_stock_level_plan(plan: &LocalTpccPlan) -> Result<()> {
    validate_exact_plan(
        plan,
        TpccRunStatementId::StockLevelCountLowStock,
        &[
            LocalAccessOperator::PrimaryPrefixScan,
            LocalAccessOperator::StreamingDistinct,
            LocalAccessOperator::PrimaryBatchGet,
            LocalAccessOperator::LocalBatchJoin,
            LocalAccessOperator::StreamingCount,
        ],
        2,
    )?;
    if usize::from(plan.bounds().maximum_input_rows) != 20
        || usize::from(plan.bounds().maximum_accessed_rows) != 600
    {
        return Err(Error::RuntimeInvariant);
    }
    Ok(())
}

fn validate_exact_plan(
    plan: &LocalTpccPlan,
    id: TpccRunStatementId,
    operators: &[LocalAccessOperator],
    dependency_count: usize,
) -> Result<()> {
    if plan.id() != id
        || plan.operators() != operators
        || plan.dependencies().len() != dependency_count
        || plan.bounds().maximum_workspace_bytes == 0
    {
        return Err(Error::RuntimeInvariant);
    }
    Ok(())
}

fn add_low_stock_row(
    count: i64,
    row: &DecodedRow,
    dependency: &BoundCatalogDependency,
    warehouse_id: i64,
    item_id: i64,
    threshold: i64,
) -> Result<i64> {
    if row_int(row, dependency, "s_w_id")? != warehouse_id
        || row_int(row, dependency, "s_i_id")? != item_id
    {
        return Err(corrupt_row());
    }
    match row_value(row, dependency, "s_quantity")? {
        Datum::Int(quantity) if *quantity < threshold => {
            count.checked_add(1).ok_or_else(invalid_value)
        }
        Datum::Int(_) | Datum::Null => Ok(count),
        _ => Err(corrupt_row()),
    }
}

fn district_slot(district_id: i64) -> Result<usize> {
    let slot = usize::try_from(district_id.checked_sub(1).ok_or_else(corrupt_row)?)
        .map_err(|_| corrupt_row())?;
    if slot >= DELIVERY_DISTRICT_COUNT {
        return Err(corrupt_row());
    }
    Ok(slot)
}

fn row_value<'a>(
    row: &'a DecodedRow,
    dependency: &BoundCatalogDependency,
    name: &'static str,
) -> Result<&'a Datum> {
    row.value(dependency, column(dependency, name)?)
}

fn row_int(
    row: &DecodedRow,
    dependency: &BoundCatalogDependency,
    name: &'static str,
) -> Result<i64> {
    match row_value(row, dependency, name)? {
        Datum::Int(value) => Ok(*value),
        _ => Err(corrupt_row()),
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

fn checked_decimal(value: DecimalResult<Decimal>) -> Result<Decimal> {
    match value {
        DecimalResult::Ok(value) => Ok(value),
        DecimalResult::Truncated(_) | DecimalResult::Overflow(_) => Err(invalid_value()),
    }
}

fn usize_to_u64(value: usize) -> Result<u64> {
    u64::try_from(value).map_err(|_| resource_limit())
}

fn validate_combined_workspace(limit: u64, left: u64, right: u64) -> Result<()> {
    if left.checked_add(right).is_none_or(|bytes| bytes > limit) {
        return Err(resource_limit());
    }
    Ok(())
}

fn invalid_input() -> Error {
    Error::InvalidInput {
        class: ErrorClass::InvalidParameter,
    }
}

fn resource_limit() -> Error {
    Error::InvalidInput {
        class: ErrorClass::ResourceLimit,
    }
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

#[cfg(test)]
mod tests {
    use std::{str::FromStr, sync::Arc};

    use super::*;
    use crate::{
        embedded_sql::{
            catalog::snapshot::CatalogSnapshot,
            tpcc::{run::plan::BoundPrimaryHandle, schema::TPCC_TABLES},
        },
        storage::table_group_codec::ColumnTypeTag,
    };

    fn catalog() -> Arc<CatalogSnapshot> {
        CatalogSnapshot::for_test_with_tables(&TPCC_TABLES.iter().collect::<Vec<_>>())
    }

    fn plan(id: TpccRunStatementId) -> LocalTpccPlan {
        LocalTpccPlan::compile(id, catalog()).unwrap()
    }

    fn decimal(value: &str) -> Decimal {
        Decimal::from_str(value).unwrap()
    }

    fn row(dependency: &BoundCatalogDependency, overrides: &[(&str, Datum)]) -> DecodedRow {
        let values = dependency
            .row_columns
            .iter()
            .enumerate()
            .map(|(offset, descriptor)| {
                let name = TPCC_TABLES
                    .iter()
                    .find(|table| table.name == dependency.table.name())
                    .unwrap()
                    .columns[offset]
                    .name;
                overrides
                    .iter()
                    .find(|(candidate, _)| *candidate == name)
                    .map(|(_, value)| value.clone())
                    .unwrap_or_else(|| match descriptor.column_type().tag() {
                        ColumnTypeTag::Int => Datum::Int(1),
                        ColumnTypeTag::Decimal => Datum::Decimal(decimal("0.00")),
                        ColumnTypeTag::DateTime => Datum::Null,
                        ColumnTypeTag::Char | ColumnTypeTag::VarChar => Datum::Bytes(b"x".to_vec()),
                    })
            })
            .collect::<Vec<_>>();
        let handle = match &dependency.primary_handle {
            BoundPrimaryHandle::Clustered { column_ids } => RowHandle::clustered(
                column_ids
                    .iter()
                    .map(|column_id| {
                        let index = dependency
                            .row_columns
                            .iter()
                            .position(|column| column.column_id() == *column_id)
                            .unwrap();
                        values[index].clone()
                    })
                    .collect(),
            )
            .unwrap(),
            BoundPrimaryHandle::HiddenHistory { .. } => panic!("not used"),
        };
        DecodedRow::from_values(dependency, handle, values).unwrap()
    }

    #[test]
    fn point_join_projects_exact_rows_and_preserves_missing_inner_join() {
        let plan = plan(TpccRunStatementId::NewOrderSelectCustomerWarehouse);
        let customer = row(
            &plan.dependencies()[0],
            &[
                ("c_w_id", Datum::Int(7)),
                ("c_discount", Datum::Decimal(decimal("0.1234"))),
                ("c_last", Datum::Bytes(b"SMITH".to_vec())),
                ("c_credit", Datum::Bytes(b"GC".to_vec())),
            ],
        );
        let warehouse = row(
            &plan.dependencies()[1],
            &[
                ("w_id", Datum::Int(7)),
                ("w_tax", Datum::Decimal(decimal("0.0700"))),
            ],
        );

        let customer = PrimaryPointRead::for_test(&plan, 7, 1, Some(customer));
        let warehouse = PrimaryPointRead::for_test(&plan, 7, 2, Some(warehouse));
        let result = new_order_customer_warehouse_join(&plan, &customer, &warehouse).unwrap();
        assert_eq!(
            result.rows()[0].as_ref(),
            &[
                Datum::Decimal(decimal("0.1234")),
                Datum::Bytes(b"SMITH".to_vec()),
                Datum::Bytes(b"GC".to_vec()),
                Datum::Decimal(decimal("0.0700")),
            ]
        );
        assert!(
            new_order_customer_warehouse_join(
                &plan,
                &customer,
                &PrimaryPointRead::for_test(&plan, 7, 2, None),
            )
            .unwrap()
            .rows()
            .is_empty()
        );

        let wrong_warehouse = PrimaryPointRead::for_test(
            &plan,
            7,
            2,
            Some(row(&plan.dependencies()[1], &[("w_id", Datum::Int(8))])),
        );
        assert!(matches!(
            new_order_customer_warehouse_join(&plan, &customer, &wrong_warehouse),
            Err(Error::Row {
                kind: RowErrorKind::CorruptValue
            })
        ));

        let foreign_workspace = PrimaryPointRead::for_test(
            &plan,
            8,
            2,
            Some(row(
                &plan.dependencies()[1],
                &[
                    ("w_id", Datum::Int(7)),
                    ("w_tax", Datum::Decimal(decimal("0.0700"))),
                ],
            )),
        );
        assert!(matches!(
            new_order_customer_warehouse_join(&plan, &customer, &foreign_workspace),
            Err(Error::RuntimeInvariant)
        ));
    }

    #[test]
    fn customer_count_accepts_zero_and_three_thousand_but_poison_overflow() {
        let plan = plan(TpccRunStatementId::OrderStatusCountCustomersByLastName);
        let zero = CustomerCount::new(&plan).unwrap().finish(&plan).unwrap();
        assert_eq!(zero.rows()[0].as_ref(), &[Datum::Int(0)]);

        let mut maximum = CustomerCount::new(&plan).unwrap();
        maximum.add(MAX_CUSTOMERS_PER_DISTRICT).unwrap();
        assert_eq!(maximum.usage().input_rows(), MAX_CUSTOMERS_PER_DISTRICT);
        assert_eq!(
            maximum.finish(&plan).unwrap().rows()[0].as_ref(),
            &[Datum::Int(3_000)]
        );

        let mut overflow = CustomerCount::new(&plan).unwrap();
        overflow.add(MAX_CUSTOMERS_PER_DISTRICT).unwrap();
        assert!(matches!(
            overflow.add(1),
            Err(Error::InvalidInput {
                class: ErrorClass::ResourceLimit
            })
        ));
        assert!(matches!(overflow.add(0), Err(Error::RuntimeInvariant)));
    }

    #[test]
    fn delivery_sum_is_district_sorted_checked_and_preserves_null_group() {
        let plan = plan(TpccRunStatementId::DeliverySumOrderLineAmounts);
        let dependency = &plan.dependencies()[0];
        let district_two = row(
            dependency,
            &[
                ("ol_d_id", Datum::Int(2)),
                ("ol_amount", Datum::Decimal(decimal("1.25"))),
            ],
        );
        let district_two_again = row(
            dependency,
            &[
                ("ol_d_id", Datum::Int(2)),
                ("ol_amount", Datum::Decimal(decimal("2.75"))),
            ],
        );
        let district_one_null = row(
            dependency,
            &[("ol_d_id", Datum::Int(1)), ("ol_amount", Datum::Null)],
        );
        let mut sums = DeliveryAmountSums::new(&plan).unwrap();
        sums.add_row(&plan, &district_two).unwrap();
        sums.add_row(&plan, &district_two_again).unwrap();
        sums.add_row(&plan, &district_one_null).unwrap();
        assert_eq!(sums.usage().input_rows(), 3);
        let result = sums.finish(&plan).unwrap();
        assert_eq!(result.rows()[0].as_ref(), &[Datum::Int(1), Datum::Null]);
        assert_eq!(
            result.rows()[1].as_ref(),
            &[Datum::Int(2), Datum::Decimal(decimal("4.00"))]
        );
    }

    #[test]
    fn delivery_sum_rejects_invalid_district_and_one_hundred_fifty_first_row() {
        let plan = plan(TpccRunStatementId::DeliverySumOrderLineAmounts);
        let dependency = &plan.dependencies()[0];
        let valid = row(
            dependency,
            &[
                ("ol_d_id", Datum::Int(1)),
                ("ol_amount", Datum::Decimal(decimal("1.00"))),
            ],
        );
        let mut maximum = DeliveryAmountSums::new(&plan).unwrap();
        for district_id in 1..=10 {
            let row = row(
                dependency,
                &[
                    ("ol_d_id", Datum::Int(district_id)),
                    ("ol_amount", Datum::Decimal(decimal("1.00"))),
                ],
            );
            for _ in 0..15 {
                maximum.add_row(&plan, &row).unwrap();
            }
        }
        assert!(matches!(
            maximum.add_row(&plan, &valid),
            Err(Error::InvalidInput {
                class: ErrorClass::ResourceLimit
            })
        ));
        assert!(matches!(
            maximum.add_row(&plan, &valid),
            Err(Error::RuntimeInvariant)
        ));

        let invalid = row(dependency, &[("ol_d_id", Datum::Int(11))]);
        let mut sums = DeliveryAmountSums::new(&plan).unwrap();
        assert!(matches!(
            sums.add_row(&plan, &invalid),
            Err(Error::Row {
                kind: RowErrorKind::CorruptValue
            })
        ));
    }

    #[test]
    fn stock_level_deduplicates_items_and_counts_only_matching_low_stock() {
        let plan = plan(TpccRunStatementId::StockLevelCountLowStock);
        let order_line = &plan.dependencies()[0];
        let stock = &plan.dependencies()[1];
        let mut join = StockLevelJoin::new(&plan, 1, 2, 101, 15).unwrap();
        for (order_id, item_id) in [(81, 3), (81, 3), (100, 7), (90, 9)] {
            join.add_order_line(
                &plan,
                &row(
                    order_line,
                    &[
                        ("ol_w_id", Datum::Int(1)),
                        ("ol_d_id", Datum::Int(2)),
                        ("ol_o_id", Datum::Int(order_id)),
                        ("ol_i_id", Datum::Int(item_id)),
                    ],
                ),
            )
            .unwrap();
        }
        let handles = join.stock_handles(&plan).unwrap();
        assert_eq!(handles.len(), 3);
        assert_eq!(join.usage().distinct_keys(), 3);

        let rows = [
            Some(row(
                stock,
                &[
                    ("s_w_id", Datum::Int(1)),
                    ("s_i_id", Datum::Int(3)),
                    ("s_quantity", Datum::Int(14)),
                ],
            )),
            Some(row(
                stock,
                &[
                    ("s_w_id", Datum::Int(1)),
                    ("s_i_id", Datum::Int(7)),
                    ("s_quantity", Datum::Int(15)),
                ],
            )),
            None,
        ];
        let batch = PrimaryBatchRead::for_test(&plan, 1, &handles, rows.to_vec());
        let result = join.finish(&plan, &batch).unwrap();
        assert_eq!(result.rows()[0].as_ref(), &[Datum::Int(1)]);
    }

    #[test]
    fn stock_level_rejects_out_of_window_rows_and_replay_after_handles() {
        let plan = plan(TpccRunStatementId::StockLevelCountLowStock);
        let dependency = &plan.dependencies()[0];
        let mut join = StockLevelJoin::new(&plan, 1, 2, 101, 15).unwrap();
        let outside = row(
            dependency,
            &[
                ("ol_w_id", Datum::Int(1)),
                ("ol_d_id", Datum::Int(2)),
                ("ol_o_id", Datum::Int(80)),
                ("ol_i_id", Datum::Int(3)),
            ],
        );
        assert!(matches!(
            join.add_order_line(&plan, &outside),
            Err(Error::Row {
                kind: RowErrorKind::CorruptValue
            })
        ));
        assert!(matches!(
            join.stock_handles(&plan),
            Err(Error::RuntimeInvariant)
        ));

        assert!(matches!(
            StockLevelJoin::new(&plan, 1, 2, 20, 15),
            Err(Error::InvalidInput {
                class: ErrorClass::InvalidParameter
            })
        ));

        let mut maximum = StockLevelJoin::new(&plan, 1, 2, 101, 15).unwrap();
        for order_id in 81..101 {
            for item_id in 1..=15 {
                maximum
                    .add_order_line(
                        &plan,
                        &row(
                            dependency,
                            &[
                                ("ol_w_id", Datum::Int(1)),
                                ("ol_d_id", Datum::Int(2)),
                                ("ol_o_id", Datum::Int(order_id)),
                                ("ol_i_id", Datum::Int(item_id)),
                            ],
                        ),
                    )
                    .unwrap();
            }
        }
        let extra = row(
            dependency,
            &[
                ("ol_w_id", Datum::Int(1)),
                ("ol_d_id", Datum::Int(2)),
                ("ol_o_id", Datum::Int(81)),
                ("ol_i_id", Datum::Int(1)),
            ],
        );
        assert!(matches!(
            maximum.add_order_line(&plan, &extra),
            Err(Error::InvalidInput {
                class: ErrorClass::ResourceLimit
            })
        ));

        let mut join = StockLevelJoin::new(&plan, 1, 2, 101, 15).unwrap();
        join.stock_handles(&plan).unwrap();
        assert!(matches!(
            join.stock_handles(&plan),
            Err(Error::RuntimeInvariant)
        ));
    }
}
