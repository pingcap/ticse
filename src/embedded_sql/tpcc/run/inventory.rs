// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Frozen statement metadata for the pinned go-tpc TPCC run workload.
//!
//! This module deliberately contains no SQL AST, catalog snapshot, runtime
//! value, key, transaction, or execution capability. Later U7 stages consume
//! these closed descriptors after independently validating those inputs.

// Step 10 connects this inventory to the run parser and local-plan compiler.
// Until the prepared-statement integration step, production intentionally has
// no caller for these crate-private descriptors.
#![allow(dead_code)]

use std::{convert::TryFrom, fmt};

pub(crate) const TPCC_RUN_FAMILY_COUNT: usize = 33;
pub(crate) const TPCC_RUN_TEMPLATE_COUNT: usize = 63;
pub(crate) const MAX_TPCC_RUN_PARAMETERS: usize = 135;
pub(crate) const MAX_TPCC_RUN_RESULT_ROWS: usize = 3_000;
pub(crate) const MAX_TPCC_RUN_WORKSPACE_BYTES: u64 = 4 * 1024 * 1024;
pub(crate) const MAX_DELIVERY_LOCK_CANDIDATES: u16 = 16;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct TransactionResourceBounds {
    pub(crate) transaction: TransactionClass,
    pub(crate) maximum_statement_executions: u8,
    pub(crate) maximum_lock_keys: u16,
    pub(crate) maximum_mutations: u16,
}

pub(crate) const TPCC_TRANSACTION_RESOURCE_BOUNDS: [TransactionResourceBounds; 5] = [
    TransactionResourceBounds {
        transaction: TransactionClass::NewOrder,
        maximum_statement_executions: 23,
        maximum_lock_keys: 34,
        maximum_mutations: 34,
    },
    TransactionResourceBounds {
        transaction: TransactionClass::Payment,
        maximum_statement_executions: 9,
        maximum_lock_keys: 6,
        maximum_mutations: 6,
    },
    TransactionResourceBounds {
        transaction: TransactionClass::OrderStatus,
        maximum_statement_executions: 4,
        maximum_lock_keys: 0,
        maximum_mutations: 0,
    },
    TransactionResourceBounds {
        transaction: TransactionClass::Delivery,
        maximum_statement_executions: 25,
        maximum_lock_keys: 180,
        maximum_mutations: 180,
    },
    TransactionResourceBounds {
        transaction: TransactionClass::StockLevel,
        maximum_statement_executions: 2,
        maximum_lock_keys: 0,
        maximum_mutations: 0,
    },
];

const MIN_NEW_ORDER_LINE_COUNT: u8 = 5;
const MAX_NEW_ORDER_LINE_COUNT: u8 = 15;
const NEW_ORDER_LINE_COUNT_VARIANTS: usize =
    (MAX_NEW_ORDER_LINE_COUNT - MIN_NEW_ORDER_LINE_COUNT + 1) as usize;

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct NewOrderLineCount(u8);

impl NewOrderLineCount {
    pub(crate) const MIN: Self = Self(MIN_NEW_ORDER_LINE_COUNT);
    pub(crate) const MAX: Self = Self(MAX_NEW_ORDER_LINE_COUNT);

    pub(crate) const fn get(self) -> u8 {
        self.0
    }

    const fn index(self) -> usize {
        (self.0 - MIN_NEW_ORDER_LINE_COUNT) as usize
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct InvalidNewOrderLineCount;

impl TryFrom<u8> for NewOrderLineCount {
    type Error = InvalidNewOrderLineCount;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        if (MIN_NEW_ORDER_LINE_COUNT..=MAX_NEW_ORDER_LINE_COUNT).contains(&value) {
            Ok(Self(value))
        } else {
            Err(InvalidNewOrderLineCount)
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) enum TransactionClass {
    NewOrder,
    Payment,
    OrderStatus,
    Delivery,
    StockLevel,
}

#[derive(Clone, Copy, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) enum TpccRunStatementId {
    NewOrderSelectCustomerWarehouse,
    NewOrderSelectDistrictForUpdate,
    NewOrderUpdateDistrict,
    NewOrderInsertOrder,
    NewOrderInsertNewOrder,
    NewOrderSelectItems(NewOrderLineCount),
    NewOrderSelectStock(NewOrderLineCount),
    NewOrderUpdateStock,
    NewOrderInsertOrderLines(NewOrderLineCount),
    PaymentUpdateDistrict,
    PaymentSelectDistrict,
    PaymentUpdateWarehouse,
    PaymentSelectWarehouse,
    PaymentSelectCustomersByLastName,
    PaymentSelectCustomerForUpdate,
    PaymentSelectCustomerData,
    PaymentUpdateCustomerWithData,
    PaymentUpdateCustomer,
    PaymentInsertHistory,
    OrderStatusCountCustomersByLastName,
    OrderStatusSelectCustomerByLastName,
    OrderStatusSelectCustomerById,
    OrderStatusSelectLatestOrder,
    OrderStatusSelectOrderLines,
    DeliverySelectNewOrderForUpdate,
    DeliveryDeleteNewOrders,
    DeliveryUpdateOrders,
    DeliverySelectOrders,
    DeliveryUpdateOrderLines,
    DeliverySumOrderLineAmounts,
    DeliveryUpdateCustomer,
    StockLevelSelectDistrict,
    StockLevelCountLowStock,
}

const STATIC_STATEMENT_IDS: [TpccRunStatementId; 30] = [
    TpccRunStatementId::NewOrderSelectCustomerWarehouse,
    TpccRunStatementId::NewOrderSelectDistrictForUpdate,
    TpccRunStatementId::NewOrderUpdateDistrict,
    TpccRunStatementId::NewOrderInsertOrder,
    TpccRunStatementId::NewOrderInsertNewOrder,
    TpccRunStatementId::NewOrderUpdateStock,
    TpccRunStatementId::PaymentUpdateDistrict,
    TpccRunStatementId::PaymentSelectDistrict,
    TpccRunStatementId::PaymentUpdateWarehouse,
    TpccRunStatementId::PaymentSelectWarehouse,
    TpccRunStatementId::PaymentSelectCustomersByLastName,
    TpccRunStatementId::PaymentSelectCustomerForUpdate,
    TpccRunStatementId::PaymentSelectCustomerData,
    TpccRunStatementId::PaymentUpdateCustomerWithData,
    TpccRunStatementId::PaymentUpdateCustomer,
    TpccRunStatementId::PaymentInsertHistory,
    TpccRunStatementId::OrderStatusCountCustomersByLastName,
    TpccRunStatementId::OrderStatusSelectCustomerByLastName,
    TpccRunStatementId::OrderStatusSelectCustomerById,
    TpccRunStatementId::OrderStatusSelectLatestOrder,
    TpccRunStatementId::OrderStatusSelectOrderLines,
    TpccRunStatementId::DeliverySelectNewOrderForUpdate,
    TpccRunStatementId::DeliveryDeleteNewOrders,
    TpccRunStatementId::DeliveryUpdateOrders,
    TpccRunStatementId::DeliverySelectOrders,
    TpccRunStatementId::DeliveryUpdateOrderLines,
    TpccRunStatementId::DeliverySumOrderLineAmounts,
    TpccRunStatementId::DeliveryUpdateCustomer,
    TpccRunStatementId::StockLevelSelectDistrict,
    TpccRunStatementId::StockLevelCountLowStock,
];

const FAMILY_IDS: [TpccRunStatementId; TPCC_RUN_FAMILY_COUNT] = [
    TpccRunStatementId::NewOrderSelectCustomerWarehouse,
    TpccRunStatementId::NewOrderSelectDistrictForUpdate,
    TpccRunStatementId::NewOrderUpdateDistrict,
    TpccRunStatementId::NewOrderInsertOrder,
    TpccRunStatementId::NewOrderInsertNewOrder,
    TpccRunStatementId::NewOrderSelectItems(NewOrderLineCount::MIN),
    TpccRunStatementId::NewOrderSelectStock(NewOrderLineCount::MIN),
    TpccRunStatementId::NewOrderUpdateStock,
    TpccRunStatementId::NewOrderInsertOrderLines(NewOrderLineCount::MIN),
    TpccRunStatementId::PaymentUpdateDistrict,
    TpccRunStatementId::PaymentSelectDistrict,
    TpccRunStatementId::PaymentUpdateWarehouse,
    TpccRunStatementId::PaymentSelectWarehouse,
    TpccRunStatementId::PaymentSelectCustomersByLastName,
    TpccRunStatementId::PaymentSelectCustomerForUpdate,
    TpccRunStatementId::PaymentSelectCustomerData,
    TpccRunStatementId::PaymentUpdateCustomerWithData,
    TpccRunStatementId::PaymentUpdateCustomer,
    TpccRunStatementId::PaymentInsertHistory,
    TpccRunStatementId::OrderStatusCountCustomersByLastName,
    TpccRunStatementId::OrderStatusSelectCustomerByLastName,
    TpccRunStatementId::OrderStatusSelectCustomerById,
    TpccRunStatementId::OrderStatusSelectLatestOrder,
    TpccRunStatementId::OrderStatusSelectOrderLines,
    TpccRunStatementId::DeliverySelectNewOrderForUpdate,
    TpccRunStatementId::DeliveryDeleteNewOrders,
    TpccRunStatementId::DeliveryUpdateOrders,
    TpccRunStatementId::DeliverySelectOrders,
    TpccRunStatementId::DeliveryUpdateOrderLines,
    TpccRunStatementId::DeliverySumOrderLineAmounts,
    TpccRunStatementId::DeliveryUpdateCustomer,
    TpccRunStatementId::StockLevelSelectDistrict,
    TpccRunStatementId::StockLevelCountLowStock,
];

const NO_06_LABELS: [&str; NEW_ORDER_LINE_COUNT_VARIANTS] = [
    "NO-06-5", "NO-06-6", "NO-06-7", "NO-06-8", "NO-06-9", "NO-06-10", "NO-06-11", "NO-06-12",
    "NO-06-13", "NO-06-14", "NO-06-15",
];
const NO_07_LABELS: [&str; NEW_ORDER_LINE_COUNT_VARIANTS] = [
    "NO-07-5", "NO-07-6", "NO-07-7", "NO-07-8", "NO-07-9", "NO-07-10", "NO-07-11", "NO-07-12",
    "NO-07-13", "NO-07-14", "NO-07-15",
];
const NO_09_LABELS: [&str; NEW_ORDER_LINE_COUNT_VARIANTS] = [
    "NO-09-5", "NO-09-6", "NO-09-7", "NO-09-8", "NO-09-9", "NO-09-10", "NO-09-11", "NO-09-12",
    "NO-09-13", "NO-09-14", "NO-09-15",
];

impl TpccRunStatementId {
    pub(crate) const fn family_ids() -> &'static [Self; TPCC_RUN_FAMILY_COUNT] {
        &FAMILY_IDS
    }

    pub(crate) const fn static_ids() -> &'static [Self; 30] {
        &STATIC_STATEMENT_IDS
    }

    pub(crate) fn concrete_ids() -> ConcreteStatementIds {
        ConcreteStatementIds { next: 0 }
    }

    pub(crate) const fn transaction(self) -> TransactionClass {
        match self {
            Self::NewOrderSelectCustomerWarehouse
            | Self::NewOrderSelectDistrictForUpdate
            | Self::NewOrderUpdateDistrict
            | Self::NewOrderInsertOrder
            | Self::NewOrderInsertNewOrder
            | Self::NewOrderSelectItems(_)
            | Self::NewOrderSelectStock(_)
            | Self::NewOrderUpdateStock
            | Self::NewOrderInsertOrderLines(_) => TransactionClass::NewOrder,
            Self::PaymentUpdateDistrict
            | Self::PaymentSelectDistrict
            | Self::PaymentUpdateWarehouse
            | Self::PaymentSelectWarehouse
            | Self::PaymentSelectCustomersByLastName
            | Self::PaymentSelectCustomerForUpdate
            | Self::PaymentSelectCustomerData
            | Self::PaymentUpdateCustomerWithData
            | Self::PaymentUpdateCustomer
            | Self::PaymentInsertHistory => TransactionClass::Payment,
            Self::OrderStatusCountCustomersByLastName
            | Self::OrderStatusSelectCustomerByLastName
            | Self::OrderStatusSelectCustomerById
            | Self::OrderStatusSelectLatestOrder
            | Self::OrderStatusSelectOrderLines => TransactionClass::OrderStatus,
            Self::DeliverySelectNewOrderForUpdate
            | Self::DeliveryDeleteNewOrders
            | Self::DeliveryUpdateOrders
            | Self::DeliverySelectOrders
            | Self::DeliveryUpdateOrderLines
            | Self::DeliverySumOrderLineAmounts
            | Self::DeliveryUpdateCustomer => TransactionClass::Delivery,
            Self::StockLevelSelectDistrict | Self::StockLevelCountLowStock => {
                TransactionClass::StockLevel
            }
        }
    }

    pub(crate) const fn family_label(self) -> &'static str {
        match self {
            Self::NewOrderSelectCustomerWarehouse => "NO-01",
            Self::NewOrderSelectDistrictForUpdate => "NO-02",
            Self::NewOrderUpdateDistrict => "NO-03",
            Self::NewOrderInsertOrder => "NO-04",
            Self::NewOrderInsertNewOrder => "NO-05",
            Self::NewOrderSelectItems(_) => "NO-06-N",
            Self::NewOrderSelectStock(_) => "NO-07-N",
            Self::NewOrderUpdateStock => "NO-08",
            Self::NewOrderInsertOrderLines(_) => "NO-09-N",
            Self::PaymentUpdateDistrict => "PA-01",
            Self::PaymentSelectDistrict => "PA-02",
            Self::PaymentUpdateWarehouse => "PA-03",
            Self::PaymentSelectWarehouse => "PA-04",
            Self::PaymentSelectCustomersByLastName => "PA-05",
            Self::PaymentSelectCustomerForUpdate => "PA-06",
            Self::PaymentSelectCustomerData => "PA-07",
            Self::PaymentUpdateCustomerWithData => "PA-08",
            Self::PaymentUpdateCustomer => "PA-09",
            Self::PaymentInsertHistory => "PA-10",
            Self::OrderStatusCountCustomersByLastName => "OS-01",
            Self::OrderStatusSelectCustomerByLastName => "OS-02",
            Self::OrderStatusSelectCustomerById => "OS-03",
            Self::OrderStatusSelectLatestOrder => "OS-04",
            Self::OrderStatusSelectOrderLines => "OS-05",
            Self::DeliverySelectNewOrderForUpdate => "DE-01",
            Self::DeliveryDeleteNewOrders => "DE-02",
            Self::DeliveryUpdateOrders => "DE-03",
            Self::DeliverySelectOrders => "DE-04",
            Self::DeliveryUpdateOrderLines => "DE-05",
            Self::DeliverySumOrderLineAmounts => "DE-06",
            Self::DeliveryUpdateCustomer => "DE-07",
            Self::StockLevelSelectDistrict => "SL-01",
            Self::StockLevelCountLowStock => "SL-02",
        }
    }

    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::NewOrderSelectItems(count) => NO_06_LABELS[count.index()],
            Self::NewOrderSelectStock(count) => NO_07_LABELS[count.index()],
            Self::NewOrderInsertOrderLines(count) => NO_09_LABELS[count.index()],
            _ => self.family_label(),
        }
    }

    pub(crate) fn descriptor(self) -> StatementDescriptor {
        descriptor_for(self)
    }
}

impl fmt::Debug for TpccRunStatementId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.label())
    }
}

pub(crate) struct ConcreteStatementIds {
    next: usize,
}

impl Iterator for ConcreteStatementIds {
    type Item = TpccRunStatementId;

    fn next(&mut self) -> Option<Self::Item> {
        let ordinal = self.next;
        self.next += 1;
        concrete_statement_id(ordinal)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let remaining = TPCC_RUN_TEMPLATE_COUNT.saturating_sub(self.next);
        (remaining, Some(remaining))
    }
}

impl ExactSizeIterator for ConcreteStatementIds {}

fn concrete_statement_id(ordinal: usize) -> Option<TpccRunStatementId> {
    let dynamic = |offset: usize| {
        NewOrderLineCount::try_from(MIN_NEW_ORDER_LINE_COUNT + offset as u8)
            .expect("concrete TPCC inventory contains only valid NewOrder line counts")
    };
    Some(match ordinal {
        0 => TpccRunStatementId::NewOrderSelectCustomerWarehouse,
        1 => TpccRunStatementId::NewOrderSelectDistrictForUpdate,
        2 => TpccRunStatementId::NewOrderUpdateDistrict,
        3 => TpccRunStatementId::NewOrderInsertOrder,
        4 => TpccRunStatementId::NewOrderInsertNewOrder,
        5..=15 => TpccRunStatementId::NewOrderSelectItems(dynamic(ordinal - 5)),
        16..=26 => TpccRunStatementId::NewOrderSelectStock(dynamic(ordinal - 16)),
        27 => TpccRunStatementId::NewOrderUpdateStock,
        28..=38 => TpccRunStatementId::NewOrderInsertOrderLines(dynamic(ordinal - 28)),
        39 => TpccRunStatementId::PaymentUpdateDistrict,
        40 => TpccRunStatementId::PaymentSelectDistrict,
        41 => TpccRunStatementId::PaymentUpdateWarehouse,
        42 => TpccRunStatementId::PaymentSelectWarehouse,
        43 => TpccRunStatementId::PaymentSelectCustomersByLastName,
        44 => TpccRunStatementId::PaymentSelectCustomerForUpdate,
        45 => TpccRunStatementId::PaymentSelectCustomerData,
        46 => TpccRunStatementId::PaymentUpdateCustomerWithData,
        47 => TpccRunStatementId::PaymentUpdateCustomer,
        48 => TpccRunStatementId::PaymentInsertHistory,
        49 => TpccRunStatementId::OrderStatusCountCustomersByLastName,
        50 => TpccRunStatementId::OrderStatusSelectCustomerByLastName,
        51 => TpccRunStatementId::OrderStatusSelectCustomerById,
        52 => TpccRunStatementId::OrderStatusSelectLatestOrder,
        53 => TpccRunStatementId::OrderStatusSelectOrderLines,
        54 => TpccRunStatementId::DeliverySelectNewOrderForUpdate,
        55 => TpccRunStatementId::DeliveryDeleteNewOrders,
        56 => TpccRunStatementId::DeliveryUpdateOrders,
        57 => TpccRunStatementId::DeliverySelectOrders,
        58 => TpccRunStatementId::DeliveryUpdateOrderLines,
        59 => TpccRunStatementId::DeliverySumOrderLineAmounts,
        60 => TpccRunStatementId::DeliveryUpdateCustomer,
        61 => TpccRunStatementId::StockLevelSelectDistrict,
        62 => TpccRunStatementId::StockLevelCountLowStock,
        _ => return None,
    })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct GoTpcRunSourcePin {
    pub(crate) commit: &'static str,
    pub(crate) new_order_sha256: &'static str,
    pub(crate) payment_sha256: &'static str,
    pub(crate) order_status_sha256: &'static str,
    pub(crate) delivery_sha256: &'static str,
    pub(crate) stock_level_sha256: &'static str,
    pub(crate) workload_sha256: &'static str,
}

pub(crate) const GO_TPC_RUN_SOURCE_PIN: GoTpcRunSourcePin = GoTpcRunSourcePin {
    commit: "688d62f3be7ea6b68c2bb5fbbeb925bde681fb05",
    new_order_sha256: "e08c42327418e17afef3c09d5c70a4c05d589fade0865ec1c45dfa39e19a9a44",
    payment_sha256: "468e884081f4841c483c1e9e108276e19e3841b270317c2ee80839492b16202d",
    order_status_sha256: "1a6a8acfd7119fcfbc18a1bc049f6ba7300c55374a2a0b36d7282cd4f3b94705",
    delivery_sha256: "43df258c84239b8bfdcccfe3adad8cdeac12093a0c024ae119e9dd0807f56f62",
    stock_level_sha256: "5624c11048aae3e12a55b08956c11cf8aaadeab53898e48cb4346dd736928195",
    workload_sha256: "f0be33eae3330efecafb4ba40b8f880f99faea33c33e8febb7c3acbbca051f6b",
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ParameterType {
    SignedInt { minimum: i64, maximum: i64 },
    Decimal { precision: u8, scale: u8 },
    DateTime,
    Text { maximum_bytes: u16 },
}

impl ParameterType {
    pub(crate) const fn maximum_encoded_bytes(self) -> u64 {
        match self {
            Self::SignedInt { .. } | Self::Decimal { .. } => 8,
            Self::DateTime => 19,
            Self::Text { maximum_bytes } => maximum_bytes as u64,
        }
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) struct ParameterDescriptor {
    pub(crate) role: &'static str,
    pub(crate) parameter_type: ParameterType,
    pub(crate) nullable: bool,
}

impl ParameterDescriptor {
    const fn signed(role: &'static str, minimum: i64, maximum: i64) -> Self {
        Self {
            role,
            parameter_type: ParameterType::SignedInt { minimum, maximum },
            nullable: false,
        }
    }

    const fn decimal(role: &'static str, precision: u8, scale: u8) -> Self {
        Self {
            role,
            parameter_type: ParameterType::Decimal { precision, scale },
            nullable: false,
        }
    }

    const fn datetime(role: &'static str) -> Self {
        Self {
            role,
            parameter_type: ParameterType::DateTime,
            nullable: false,
        }
    }

    const fn text(role: &'static str, maximum_bytes: u16) -> Self {
        Self {
            role,
            parameter_type: ParameterType::Text { maximum_bytes },
            nullable: false,
        }
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) struct RepeatedParameterGroup {
    pub(crate) parameters: &'static [ParameterDescriptor],
    pub(crate) repetitions: u8,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) struct ParameterLayout {
    pub(crate) prefix: &'static [ParameterDescriptor],
    pub(crate) repeated: Option<RepeatedParameterGroup>,
}

impl ParameterLayout {
    const fn fixed(parameters: &'static [ParameterDescriptor]) -> Self {
        Self {
            prefix: parameters,
            repeated: None,
        }
    }

    const fn repeated(
        prefix: &'static [ParameterDescriptor],
        parameters: &'static [ParameterDescriptor],
        repetitions: u8,
    ) -> Self {
        Self {
            prefix,
            repeated: Some(RepeatedParameterGroup {
                parameters,
                repetitions,
            }),
        }
    }

    pub(crate) fn len(self) -> usize {
        self.prefix.len()
            + self.repeated.map_or(0, |group| {
                group.parameters.len() * usize::from(group.repetitions)
            })
    }

    pub(crate) fn parameter(self, index: usize) -> Option<ParameterDescriptor> {
        if let Some(parameter) = self.prefix.get(index) {
            return Some(*parameter);
        }
        let repeated_index = index.checked_sub(self.prefix.len())?;
        let group = self.repeated?;
        if repeated_index >= group.parameters.len() * usize::from(group.repetitions) {
            return None;
        }
        Some(group.parameters[repeated_index % group.parameters.len()])
    }

    pub(crate) fn maximum_encoded_bytes(self) -> u64 {
        (0..self.len())
            .map(|index| {
                self.parameter(index)
                    .expect("parameter layout length is authoritative")
                    .parameter_type
                    .maximum_encoded_bytes()
            })
            .sum()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ResultType {
    SignedInt,
    Decimal { precision: u8, scale: u8 },
    DateTime,
    Text { maximum_bytes: u16 },
}

impl ResultType {
    pub(crate) const fn maximum_encoded_bytes(self) -> u64 {
        match self {
            Self::SignedInt => 8,
            Self::Decimal { precision, .. } => precision as u64 + 2,
            Self::DateTime => 19,
            Self::Text { maximum_bytes } => maximum_bytes as u64,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ResultColumnDescriptor {
    pub(crate) name: &'static str,
    pub(crate) result_type: ResultType,
    pub(crate) nullable: bool,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) struct ResultMetadata {
    pub(crate) columns: &'static [ResultColumnDescriptor],
    pub(crate) maximum_rows: u16,
}

impl ResultMetadata {
    pub(crate) fn maximum_encoded_bytes(self) -> u64 {
        self.columns
            .iter()
            .map(|column| column.result_type.maximum_encoded_bytes())
            .sum::<u64>()
            * u64::from(self.maximum_rows)
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) enum TpccTable {
    Warehouse,
    District,
    Customer,
    History,
    NewOrder,
    Orders,
    OrderLine,
    Stock,
    Item,
}

impl TpccTable {
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Warehouse => "warehouse",
            Self::District => "district",
            Self::Customer => "customer",
            Self::History => "history",
            Self::NewOrder => "new_order",
            Self::Orders => "orders",
            Self::OrderLine => "order_line",
            Self::Stock => "stock",
            Self::Item => "item",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) enum TpccIndex {
    CustomerByName,
    HistoryByWarehouse,
    HistoryByCustomerWarehouse,
    OrderByCustomer,
}

impl TpccIndex {
    pub(crate) const fn table(self) -> TpccTable {
        match self {
            Self::CustomerByName => TpccTable::Customer,
            Self::HistoryByWarehouse | Self::HistoryByCustomerWarehouse => TpccTable::History,
            Self::OrderByCustomer => TpccTable::Orders,
        }
    }

    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::CustomerByName => "idx_customer",
            Self::HistoryByWarehouse => "idx_h_w_id",
            Self::HistoryByCustomerWarehouse => "idx_h_c_w_id",
            Self::OrderByCustomer => "idx_order",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct CatalogDependency {
    pub(crate) table: TpccTable,
    pub(crate) columns: &'static [&'static str],
    pub(crate) secondary_indexes: &'static [TpccIndex],
    pub(crate) requires_primary_handle: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum LocalAccessOperator {
    PrimaryPointGet,
    PrimaryPointLockCurrentValue,
    PrimaryPrefixScan,
    PrimaryBatchGet,
    PrimaryBatchLockCurrentValue,
    SecondaryIndexPrefixScan,
    RowLookup,
    LocalPointJoin,
    LocalBatchJoin,
    StreamingCount,
    StreamingDistinct,
    StreamingSum,
    CurrentValueFromObligation,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum LockPolicy {
    None,
    AcquireCurrentValue { maximum_keys: u16 },
    RequireExistingCurrentValue { maximum_keys: u16 },
    AcquireNotExists { maximum_keys: u16 },
}

impl LockPolicy {
    pub(crate) const fn maximum_keys(self) -> u16 {
        match self {
            Self::None => 0,
            Self::AcquireCurrentValue { maximum_keys }
            | Self::RequireExistingCurrentValue { maximum_keys }
            | Self::AcquireNotExists { maximum_keys } => maximum_keys,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum MutationPolicy {
    None,
    Insert {
        maximum_rows: u16,
        maximum_secondary_indexes: u16,
    },
    Put {
        maximum_rows: u16,
    },
    Delete {
        maximum_rows: u16,
    },
}

impl MutationPolicy {
    pub(crate) const fn maximum_rows(self) -> u16 {
        match self {
            Self::None => 0,
            Self::Insert { maximum_rows, .. }
            | Self::Put { maximum_rows }
            | Self::Delete { maximum_rows } => maximum_rows,
        }
    }

    pub(crate) const fn maximum_keys(self) -> u16 {
        match self {
            Self::None => 0,
            Self::Insert {
                maximum_rows,
                maximum_secondary_indexes,
            } => maximum_rows + maximum_secondary_indexes,
            Self::Put { maximum_rows } | Self::Delete { maximum_rows } => maximum_rows,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ExecutionRole {
    RequiredOnce,
    NewOrderLineLoop { minimum: u8, maximum: u8 },
    DeliveryDistrictLoop { iterations: u8 },
    DeliveryFoundOrderLoop { maximum: u8 },
    PaymentCustomerLookupBranch,
    PaymentCreditBranch,
    OrderStatusCustomerLookupBranch,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum WorkspaceClass {
    Point,
    SmallBatch,
    LargeBatch,
    CustomerScan,
}

impl WorkspaceClass {
    pub(crate) const fn maximum_bytes(self) -> u64 {
        match self {
            Self::Point => 64 * 1024,
            Self::SmallBatch => 256 * 1024,
            Self::LargeBatch => 1024 * 1024,
            Self::CustomerScan => MAX_TPCC_RUN_WORKSPACE_BYTES,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ResourceMetadata {
    pub(crate) maximum_input_rows: u16,
    pub(crate) maximum_accessed_rows: u16,
    pub(crate) maximum_lock_keys: u16,
    pub(crate) maximum_mutations: u16,
    pub(crate) workspace: WorkspaceClass,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) struct StatementDescriptor {
    pub(crate) id: TpccRunStatementId,
    pub(crate) transaction: TransactionClass,
    pub(crate) parameters: ParameterLayout,
    pub(crate) result: ResultMetadata,
    pub(crate) dependencies: &'static [CatalogDependency],
    pub(crate) local_access: &'static [LocalAccessOperator],
    pub(crate) lock: LockPolicy,
    pub(crate) mutation: MutationPolicy,
    pub(crate) resources: ResourceMetadata,
    pub(crate) execution_role: ExecutionRole,
}

impl fmt::Debug for StatementDescriptor {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("StatementDescriptor")
            .field(&self.id)
            .finish()
    }
}

const I32_MAX: i64 = i32::MAX as i64;
const WAREHOUSE_ID: ParameterDescriptor = ParameterDescriptor::signed("warehouse_id", 1, 100);
const DISTRICT_ID: ParameterDescriptor = ParameterDescriptor::signed("district_id", 1, 10);
const CUSTOMER_ID: ParameterDescriptor = ParameterDescriptor::signed("customer_id", 1, 3_000);
const ORDER_ID: ParameterDescriptor = ParameterDescriptor::signed("order_id", 1, I32_MAX);
const OPTIONAL_ORDER_ID: ParameterDescriptor = ParameterDescriptor::signed("order_id", 0, I32_MAX);
const ITEM_ID: ParameterDescriptor = ParameterDescriptor::signed("item_id", 1, 100_000);
const NEW_ORDER_LOOKUP_ITEM_ID: ParameterDescriptor =
    ParameterDescriptor::signed("item_id", -1, 100_000);
const LINE_NUMBER: ParameterDescriptor = ParameterDescriptor::signed("line_number", 1, 15);
const ORDER_QUANTITY: ParameterDescriptor = ParameterDescriptor::signed("quantity", 1, 10);
const STOCK_QUANTITY: ParameterDescriptor =
    ParameterDescriptor::signed("stock_quantity", 0, I32_MAX);
const BINARY_FLAG: ParameterDescriptor = ParameterDescriptor::signed("binary_flag", 0, 1);
const CARRIER_ID: ParameterDescriptor = ParameterDescriptor::signed("carrier_id", 1, 10);
const STOCK_THRESHOLD: ParameterDescriptor = ParameterDescriptor::signed("stock_threshold", 10, 20);
const PAYMENT_AMOUNT: ParameterDescriptor = ParameterDescriptor::decimal("amount", 6, 2);
const DELIVERY_AMOUNT: ParameterDescriptor = ParameterDescriptor::decimal("amount", 16, 2);
const ORDER_LINE_AMOUNT: ParameterDescriptor = ParameterDescriptor::decimal("amount", 6, 2);
const DATETIME: ParameterDescriptor = ParameterDescriptor::datetime("datetime");
const CUSTOMER_LAST: ParameterDescriptor = ParameterDescriptor::text("customer_last", 16);
const CUSTOMER_DATA: ParameterDescriptor = ParameterDescriptor::text("customer_data", 500);
const HISTORY_DATA: ParameterDescriptor = ParameterDescriptor::text("history_data", 24);
const DISTRICT_INFO: ParameterDescriptor = ParameterDescriptor::text("district_info", 24);

const NO_01_PARAMETERS: &[ParameterDescriptor] = &[WAREHOUSE_ID, DISTRICT_ID, CUSTOMER_ID];
const NO_02_PARAMETERS: &[ParameterDescriptor] = &[DISTRICT_ID, WAREHOUSE_ID];
const NO_03_PARAMETERS: &[ParameterDescriptor] = &[ORDER_ID, DISTRICT_ID, WAREHOUSE_ID];
const NO_04_PARAMETERS: &[ParameterDescriptor] = &[
    ORDER_ID,
    DISTRICT_ID,
    WAREHOUSE_ID,
    CUSTOMER_ID,
    DATETIME,
    ParameterDescriptor::signed("order_line_count", 5, 15),
    BINARY_FLAG,
];
const NO_05_PARAMETERS: &[ParameterDescriptor] = &[ORDER_ID, DISTRICT_ID, WAREHOUSE_ID];
const NO_06_REPEATED: &[ParameterDescriptor] = &[NEW_ORDER_LOOKUP_ITEM_ID];
const NO_07_REPEATED: &[ParameterDescriptor] = &[WAREHOUSE_ID, ITEM_ID];
const NO_08_PARAMETERS: &[ParameterDescriptor] = &[
    STOCK_QUANTITY,
    ORDER_QUANTITY,
    BINARY_FLAG,
    ITEM_ID,
    WAREHOUSE_ID,
];
const NO_09_REPEATED: &[ParameterDescriptor] = &[
    ORDER_ID,
    DISTRICT_ID,
    WAREHOUSE_ID,
    LINE_NUMBER,
    ITEM_ID,
    WAREHOUSE_ID,
    ORDER_QUANTITY,
    ORDER_LINE_AMOUNT,
    DISTRICT_INFO,
];
const PA_01_PARAMETERS: &[ParameterDescriptor] = &[PAYMENT_AMOUNT, WAREHOUSE_ID, DISTRICT_ID];
const PA_02_PARAMETERS: &[ParameterDescriptor] = &[WAREHOUSE_ID, DISTRICT_ID];
const PA_03_PARAMETERS: &[ParameterDescriptor] = &[PAYMENT_AMOUNT, WAREHOUSE_ID];
const PA_04_PARAMETERS: &[ParameterDescriptor] = &[WAREHOUSE_ID];
const PA_05_PARAMETERS: &[ParameterDescriptor] = &[WAREHOUSE_ID, DISTRICT_ID, CUSTOMER_LAST];
const PA_06_PARAMETERS: &[ParameterDescriptor] = &[WAREHOUSE_ID, DISTRICT_ID, CUSTOMER_ID];
const PA_07_PARAMETERS: &[ParameterDescriptor] = PA_06_PARAMETERS;
const PA_08_PARAMETERS: &[ParameterDescriptor] = &[
    PAYMENT_AMOUNT,
    PAYMENT_AMOUNT,
    CUSTOMER_DATA,
    WAREHOUSE_ID,
    DISTRICT_ID,
    CUSTOMER_ID,
];
const PA_09_PARAMETERS: &[ParameterDescriptor] = &[
    PAYMENT_AMOUNT,
    PAYMENT_AMOUNT,
    WAREHOUSE_ID,
    DISTRICT_ID,
    CUSTOMER_ID,
];
const PA_10_PARAMETERS: &[ParameterDescriptor] = &[
    DISTRICT_ID,
    WAREHOUSE_ID,
    CUSTOMER_ID,
    DISTRICT_ID,
    WAREHOUSE_ID,
    DATETIME,
    PAYMENT_AMOUNT,
    HISTORY_DATA,
];
const OS_CUSTOMER_PARAMETERS: &[ParameterDescriptor] = &[WAREHOUSE_ID, DISTRICT_ID, CUSTOMER_LAST];
const OS_CUSTOMER_ID_PARAMETERS: &[ParameterDescriptor] = &[WAREHOUSE_ID, DISTRICT_ID, CUSTOMER_ID];
const OS_ORDER_PARAMETERS: &[ParameterDescriptor] = &[WAREHOUSE_ID, DISTRICT_ID, ORDER_ID];
const DE_01_PARAMETERS: &[ParameterDescriptor] = &[WAREHOUSE_ID, DISTRICT_ID];
const DELIVERY_TUPLE: &[ParameterDescriptor] = &[WAREHOUSE_ID, DISTRICT_ID, OPTIONAL_ORDER_ID];
const DE_03_PREFIX: &[ParameterDescriptor] = &[CARRIER_ID];
const DE_05_PREFIX: &[ParameterDescriptor] = &[DATETIME];
const DE_07_PARAMETERS: &[ParameterDescriptor] =
    &[DELIVERY_AMOUNT, WAREHOUSE_ID, DISTRICT_ID, CUSTOMER_ID];
const SL_01_PARAMETERS: &[ParameterDescriptor] = &[WAREHOUSE_ID, DISTRICT_ID];
const SL_02_PARAMETERS: &[ParameterDescriptor] = &[
    WAREHOUSE_ID,
    DISTRICT_ID,
    ORDER_ID,
    ORDER_ID,
    WAREHOUSE_ID,
    STOCK_THRESHOLD,
];

const EMPTY_RESULT: &[ResultColumnDescriptor] = &[];
const NO_01_RESULT: &[ResultColumnDescriptor] = &[
    decimal_result("c_discount", 4, 4, true),
    text_result("c_last", 16, true),
    text_result("c_credit", 2, true),
    decimal_result("w_tax", 4, 4, true),
];
const NO_02_RESULT: &[ResultColumnDescriptor] = &[
    signed_result("d_next_o_id", true),
    decimal_result("d_tax", 4, 4, true),
];
const NO_06_RESULT: &[ResultColumnDescriptor] = &[
    decimal_result("i_price", 5, 2, true),
    text_result("i_name", 24, true),
    text_result("i_data", 50, true),
    signed_result("i_id", false),
];
const NO_07_RESULT: &[ResultColumnDescriptor] = &[
    signed_result("s_i_id", false),
    signed_result("s_quantity", true),
    text_result("s_data", 50, true),
    text_result("s_dist_01", 24, true),
    text_result("s_dist_02", 24, true),
    text_result("s_dist_03", 24, true),
    text_result("s_dist_04", 24, true),
    text_result("s_dist_05", 24, true),
    text_result("s_dist_06", 24, true),
    text_result("s_dist_07", 24, true),
    text_result("s_dist_08", 24, true),
    text_result("s_dist_09", 24, true),
    text_result("s_dist_10", 24, true),
];
const PA_02_RESULT: &[ResultColumnDescriptor] = &[
    text_result("d_street_1", 20, true),
    text_result("d_street_2", 20, true),
    text_result("d_city", 20, true),
    text_result("d_state", 2, true),
    text_result("d_zip", 9, true),
    text_result("d_name", 10, true),
];
const PA_04_RESULT: &[ResultColumnDescriptor] = &[
    text_result("w_street_1", 20, true),
    text_result("w_street_2", 20, true),
    text_result("w_city", 20, true),
    text_result("w_state", 2, true),
    text_result("w_zip", 9, true),
    text_result("w_name", 10, true),
];
const PA_05_RESULT: &[ResultColumnDescriptor] = &[signed_result("c_id", false)];
const PA_06_RESULT: &[ResultColumnDescriptor] = &[
    text_result("c_first", 16, true),
    text_result("c_middle", 2, true),
    text_result("c_last", 16, true),
    text_result("c_street_1", 20, true),
    text_result("c_street_2", 20, true),
    text_result("c_city", 20, true),
    text_result("c_state", 2, true),
    text_result("c_zip", 9, true),
    text_result("c_phone", 16, true),
    text_result("c_credit", 2, true),
    decimal_result("c_credit_lim", 12, 2, true),
    decimal_result("c_discount", 4, 4, true),
    decimal_result("c_balance", 12, 2, true),
    datetime_result("c_since", true),
];
const PA_07_RESULT: &[ResultColumnDescriptor] = &[text_result("c_data", 500, true)];
const OS_01_RESULT: &[ResultColumnDescriptor] = &[signed_result("namecnt", false)];
const OS_02_RESULT: &[ResultColumnDescriptor] = &[
    decimal_result("c_balance", 12, 2, true),
    text_result("c_first", 16, true),
    text_result("c_middle", 2, true),
    signed_result("c_id", false),
];
const OS_03_RESULT: &[ResultColumnDescriptor] = &[
    decimal_result("c_balance", 12, 2, true),
    text_result("c_first", 16, true),
    text_result("c_middle", 2, true),
    text_result("c_last", 16, true),
];
const OS_04_RESULT: &[ResultColumnDescriptor] = &[
    signed_result("o_id", false),
    signed_result("o_carrier_id", true),
    datetime_result("o_entry_d", true),
];
const OS_05_RESULT: &[ResultColumnDescriptor] = &[
    signed_result("ol_i_id", false),
    signed_result("ol_supply_w_id", true),
    signed_result("ol_quantity", true),
    decimal_result("ol_amount", 6, 2, true),
    datetime_result("ol_delivery_d", true),
];
const DE_01_RESULT: &[ResultColumnDescriptor] = &[signed_result("no_o_id", false)];
const DE_04_RESULT: &[ResultColumnDescriptor] = &[
    signed_result("o_d_id", false),
    signed_result("o_c_id", true),
];
const DE_06_RESULT: &[ResultColumnDescriptor] = &[
    signed_result("ol_d_id", false),
    decimal_result("sum(ol_amount)", 16, 2, true),
];
const SL_01_RESULT: &[ResultColumnDescriptor] = &[signed_result("d_next_o_id", true)];
const SL_02_RESULT: &[ResultColumnDescriptor] = &[signed_result("stock_count", false)];

const fn signed_result(name: &'static str, nullable: bool) -> ResultColumnDescriptor {
    ResultColumnDescriptor {
        name,
        result_type: ResultType::SignedInt,
        nullable,
    }
}

const fn decimal_result(
    name: &'static str,
    precision: u8,
    scale: u8,
    nullable: bool,
) -> ResultColumnDescriptor {
    ResultColumnDescriptor {
        name,
        result_type: ResultType::Decimal { precision, scale },
        nullable,
    }
}

const fn datetime_result(name: &'static str, nullable: bool) -> ResultColumnDescriptor {
    ResultColumnDescriptor {
        name,
        result_type: ResultType::DateTime,
        nullable,
    }
}

const fn text_result(
    name: &'static str,
    maximum_bytes: u16,
    nullable: bool,
) -> ResultColumnDescriptor {
    ResultColumnDescriptor {
        name,
        result_type: ResultType::Text { maximum_bytes },
        nullable,
    }
}

const WAREHOUSE_ALL: &[&str] = &[
    "w_id",
    "w_name",
    "w_street_1",
    "w_street_2",
    "w_city",
    "w_state",
    "w_zip",
    "w_tax",
    "w_ytd",
];
const DISTRICT_ALL: &[&str] = &[
    "d_id",
    "d_w_id",
    "d_name",
    "d_street_1",
    "d_street_2",
    "d_city",
    "d_state",
    "d_zip",
    "d_tax",
    "d_ytd",
    "d_next_o_id",
];
const CUSTOMER_ALL: &[&str] = &[
    "c_id",
    "c_d_id",
    "c_w_id",
    "c_first",
    "c_middle",
    "c_last",
    "c_street_1",
    "c_street_2",
    "c_city",
    "c_state",
    "c_zip",
    "c_phone",
    "c_since",
    "c_credit",
    "c_credit_lim",
    "c_discount",
    "c_balance",
    "c_ytd_payment",
    "c_payment_cnt",
    "c_delivery_cnt",
    "c_data",
];
const HISTORY_ALL: &[&str] = &[
    "h_c_id", "h_c_d_id", "h_c_w_id", "h_d_id", "h_w_id", "h_date", "h_amount", "h_data",
];
const NEW_ORDER_ALL: &[&str] = &["no_o_id", "no_d_id", "no_w_id"];
const ORDERS_ALL: &[&str] = &[
    "o_id",
    "o_d_id",
    "o_w_id",
    "o_c_id",
    "o_entry_d",
    "o_carrier_id",
    "o_ol_cnt",
    "o_all_local",
];
const ORDER_LINE_ALL: &[&str] = &[
    "ol_o_id",
    "ol_d_id",
    "ol_w_id",
    "ol_number",
    "ol_i_id",
    "ol_supply_w_id",
    "ol_delivery_d",
    "ol_quantity",
    "ol_amount",
    "ol_dist_info",
];
const STOCK_ALL: &[&str] = &[
    "s_i_id",
    "s_w_id",
    "s_quantity",
    "s_dist_01",
    "s_dist_02",
    "s_dist_03",
    "s_dist_04",
    "s_dist_05",
    "s_dist_06",
    "s_dist_07",
    "s_dist_08",
    "s_dist_09",
    "s_dist_10",
    "s_ytd",
    "s_order_cnt",
    "s_remote_cnt",
    "s_data",
];
const ITEM_SELECT: &[&str] = &["i_id", "i_price", "i_name", "i_data"];

const NO_01_DEPENDENCIES: &[CatalogDependency] = &[
    dependency(
        TpccTable::Customer,
        &[
            "c_id",
            "c_d_id",
            "c_w_id",
            "c_discount",
            "c_last",
            "c_credit",
        ],
        &[],
    ),
    dependency(TpccTable::Warehouse, &["w_id", "w_tax"], &[]),
];
const NO_02_DEPENDENCIES: &[CatalogDependency] = &[dependency(
    TpccTable::District,
    &["d_id", "d_w_id", "d_next_o_id", "d_tax"],
    &[],
)];
const DISTRICT_WRITE_DEPENDENCY: &[CatalogDependency] =
    &[dependency(TpccTable::District, DISTRICT_ALL, &[])];
const ORDER_INSERT_DEPENDENCY: &[CatalogDependency] = &[dependency(
    TpccTable::Orders,
    ORDERS_ALL,
    &[TpccIndex::OrderByCustomer],
)];
const NEW_ORDER_DEPENDENCY: &[CatalogDependency] =
    &[dependency(TpccTable::NewOrder, NEW_ORDER_ALL, &[])];
const ITEM_DEPENDENCY: &[CatalogDependency] = &[dependency(TpccTable::Item, ITEM_SELECT, &[])];
const STOCK_DEPENDENCY: &[CatalogDependency] = &[dependency(TpccTable::Stock, STOCK_ALL, &[])];
const ORDER_LINE_DEPENDENCY: &[CatalogDependency] =
    &[dependency(TpccTable::OrderLine, ORDER_LINE_ALL, &[])];
const DISTRICT_ADDRESS_DEPENDENCY: &[CatalogDependency] = &[dependency(
    TpccTable::District,
    &[
        "d_id",
        "d_w_id",
        "d_street_1",
        "d_street_2",
        "d_city",
        "d_state",
        "d_zip",
        "d_name",
    ],
    &[],
)];
const WAREHOUSE_WRITE_DEPENDENCY: &[CatalogDependency] =
    &[dependency(TpccTable::Warehouse, WAREHOUSE_ALL, &[])];
const WAREHOUSE_ADDRESS_DEPENDENCY: &[CatalogDependency] = &[dependency(
    TpccTable::Warehouse,
    &[
        "w_id",
        "w_street_1",
        "w_street_2",
        "w_city",
        "w_state",
        "w_zip",
        "w_name",
    ],
    &[],
)];
const CUSTOMER_INDEX_ID_DEPENDENCY: &[CatalogDependency] = &[dependency(
    TpccTable::Customer,
    &["c_id", "c_d_id", "c_w_id", "c_last", "c_first"],
    &[TpccIndex::CustomerByName],
)];
const CUSTOMER_WRITE_DEPENDENCY: &[CatalogDependency] = &[dependency(
    TpccTable::Customer,
    CUSTOMER_ALL,
    &[TpccIndex::CustomerByName],
)];
const CUSTOMER_DATA_DEPENDENCY: &[CatalogDependency] = &[dependency(
    TpccTable::Customer,
    &["c_id", "c_d_id", "c_w_id", "c_data"],
    &[],
)];
const HISTORY_INSERT_DEPENDENCY: &[CatalogDependency] = &[dependency(
    TpccTable::History,
    HISTORY_ALL,
    &[
        TpccIndex::HistoryByWarehouse,
        TpccIndex::HistoryByCustomerWarehouse,
    ],
)];
const CUSTOMER_COUNT_DEPENDENCY: &[CatalogDependency] = &[dependency(
    TpccTable::Customer,
    &["c_id", "c_d_id", "c_w_id", "c_last"],
    &[TpccIndex::CustomerByName],
)];
const CUSTOMER_STATUS_INDEX_DEPENDENCY: &[CatalogDependency] = &[dependency(
    TpccTable::Customer,
    &[
        "c_id",
        "c_d_id",
        "c_w_id",
        "c_last",
        "c_first",
        "c_middle",
        "c_balance",
    ],
    &[TpccIndex::CustomerByName],
)];
const CUSTOMER_STATUS_POINT_DEPENDENCY: &[CatalogDependency] = &[dependency(
    TpccTable::Customer,
    &[
        "c_id",
        "c_d_id",
        "c_w_id",
        "c_first",
        "c_middle",
        "c_last",
        "c_balance",
    ],
    &[],
)];
const LATEST_ORDER_DEPENDENCY: &[CatalogDependency] = &[dependency(
    TpccTable::Orders,
    &[
        "o_id",
        "o_d_id",
        "o_w_id",
        "o_c_id",
        "o_carrier_id",
        "o_entry_d",
    ],
    &[TpccIndex::OrderByCustomer],
)];
const ORDER_LINE_STATUS_DEPENDENCY: &[CatalogDependency] = &[dependency(
    TpccTable::OrderLine,
    &[
        "ol_o_id",
        "ol_d_id",
        "ol_w_id",
        "ol_i_id",
        "ol_supply_w_id",
        "ol_quantity",
        "ol_amount",
        "ol_delivery_d",
    ],
    &[],
)];
const ORDER_SELECT_DEPENDENCY: &[CatalogDependency] = &[dependency(
    TpccTable::Orders,
    &["o_id", "o_d_id", "o_w_id", "o_c_id"],
    &[],
)];
const ORDER_WRITE_DEPENDENCY: &[CatalogDependency] = &[dependency(
    TpccTable::Orders,
    ORDERS_ALL,
    &[TpccIndex::OrderByCustomer],
)];
const ORDER_LINE_SUM_DEPENDENCY: &[CatalogDependency] = &[dependency(
    TpccTable::OrderLine,
    &["ol_o_id", "ol_d_id", "ol_w_id", "ol_amount"],
    &[],
)];
const DISTRICT_NEXT_ORDER_DEPENDENCY: &[CatalogDependency] = &[dependency(
    TpccTable::District,
    &["d_id", "d_w_id", "d_next_o_id"],
    &[],
)];
const STOCK_LEVEL_DEPENDENCIES: &[CatalogDependency] = &[
    dependency(
        TpccTable::OrderLine,
        &["ol_o_id", "ol_d_id", "ol_w_id", "ol_i_id"],
        &[],
    ),
    dependency(TpccTable::Stock, &["s_i_id", "s_w_id", "s_quantity"], &[]),
];

const fn dependency(
    table: TpccTable,
    columns: &'static [&'static str],
    secondary_indexes: &'static [TpccIndex],
) -> CatalogDependency {
    CatalogDependency {
        table,
        columns,
        secondary_indexes,
        requires_primary_handle: true,
    }
}

const POINT_GET: &[LocalAccessOperator] = &[LocalAccessOperator::PrimaryPointGet];
const POINT_LOCK: &[LocalAccessOperator] = &[LocalAccessOperator::PrimaryPointLockCurrentValue];
const CURRENT_VALUE: &[LocalAccessOperator] = &[LocalAccessOperator::CurrentValueFromObligation];
const POINT_JOIN: &[LocalAccessOperator] = &[
    LocalAccessOperator::PrimaryPointGet,
    LocalAccessOperator::LocalPointJoin,
];
const PRIMARY_BATCH_GET: &[LocalAccessOperator] = &[LocalAccessOperator::PrimaryBatchGet];
const PRIMARY_BATCH_LOCK: &[LocalAccessOperator] =
    &[LocalAccessOperator::PrimaryBatchLockCurrentValue];
const PRIMARY_PREFIX_SCAN: &[LocalAccessOperator] = &[LocalAccessOperator::PrimaryPrefixScan];
const INDEX_SCAN: &[LocalAccessOperator] = &[LocalAccessOperator::SecondaryIndexPrefixScan];
const INDEX_SCAN_ROW_LOOKUP: &[LocalAccessOperator] = &[
    LocalAccessOperator::SecondaryIndexPrefixScan,
    LocalAccessOperator::RowLookup,
];
const INDEX_COUNT: &[LocalAccessOperator] = &[
    LocalAccessOperator::SecondaryIndexPrefixScan,
    LocalAccessOperator::StreamingCount,
];
const PREFIX_SUM: &[LocalAccessOperator] = &[
    LocalAccessOperator::PrimaryPrefixScan,
    LocalAccessOperator::StreamingSum,
];
const STOCK_LEVEL_ACCESS: &[LocalAccessOperator] = &[
    LocalAccessOperator::PrimaryPrefixScan,
    LocalAccessOperator::StreamingDistinct,
    LocalAccessOperator::PrimaryBatchGet,
    LocalAccessOperator::LocalBatchJoin,
    LocalAccessOperator::StreamingCount,
];
const NO_READ_ACCESS: &[LocalAccessOperator] = &[];

const fn result(columns: &'static [ResultColumnDescriptor], maximum_rows: u16) -> ResultMetadata {
    ResultMetadata {
        columns,
        maximum_rows,
    }
}

const fn resources(
    maximum_input_rows: u16,
    maximum_accessed_rows: u16,
    maximum_lock_keys: u16,
    maximum_mutations: u16,
    workspace: WorkspaceClass,
) -> ResourceMetadata {
    ResourceMetadata {
        maximum_input_rows,
        maximum_accessed_rows,
        maximum_lock_keys,
        maximum_mutations,
        workspace,
    }
}

#[allow(clippy::too_many_arguments)]
const fn descriptor(
    id: TpccRunStatementId,
    parameters: ParameterLayout,
    result: ResultMetadata,
    dependencies: &'static [CatalogDependency],
    local_access: &'static [LocalAccessOperator],
    lock: LockPolicy,
    mutation: MutationPolicy,
    resources: ResourceMetadata,
    execution_role: ExecutionRole,
) -> StatementDescriptor {
    StatementDescriptor {
        id,
        transaction: id.transaction(),
        parameters,
        result,
        dependencies,
        local_access,
        lock,
        mutation,
        resources,
        execution_role,
    }
}

fn descriptor_for(id: TpccRunStatementId) -> StatementDescriptor {
    use ExecutionRole::*;
    use LockPolicy::*;
    use TpccRunStatementId::*;
    use WorkspaceClass::*;

    let no_result = result(EMPTY_RESULT, 0);
    match id {
        NewOrderSelectCustomerWarehouse => descriptor(
            id,
            ParameterLayout::fixed(NO_01_PARAMETERS),
            result(NO_01_RESULT, 1),
            NO_01_DEPENDENCIES,
            POINT_JOIN,
            None,
            MutationPolicy::None,
            resources(1, 2, 0, 0, Point),
            RequiredOnce,
        ),
        NewOrderSelectDistrictForUpdate => descriptor(
            id,
            ParameterLayout::fixed(NO_02_PARAMETERS),
            result(NO_02_RESULT, 1),
            NO_02_DEPENDENCIES,
            POINT_LOCK,
            AcquireCurrentValue { maximum_keys: 1 },
            MutationPolicy::None,
            resources(1, 1, 1, 0, Point),
            RequiredOnce,
        ),
        NewOrderUpdateDistrict => descriptor(
            id,
            ParameterLayout::fixed(NO_03_PARAMETERS),
            no_result,
            DISTRICT_WRITE_DEPENDENCY,
            CURRENT_VALUE,
            RequireExistingCurrentValue { maximum_keys: 1 },
            MutationPolicy::Put { maximum_rows: 1 },
            resources(1, 1, 1, 1, Point),
            RequiredOnce,
        ),
        NewOrderInsertOrder => descriptor(
            id,
            ParameterLayout::fixed(NO_04_PARAMETERS),
            no_result,
            ORDER_INSERT_DEPENDENCY,
            NO_READ_ACCESS,
            AcquireNotExists { maximum_keys: 2 },
            MutationPolicy::Insert {
                maximum_rows: 1,
                maximum_secondary_indexes: 1,
            },
            resources(1, 0, 2, 2, Point),
            RequiredOnce,
        ),
        NewOrderInsertNewOrder => descriptor(
            id,
            ParameterLayout::fixed(NO_05_PARAMETERS),
            no_result,
            NEW_ORDER_DEPENDENCY,
            NO_READ_ACCESS,
            AcquireNotExists { maximum_keys: 1 },
            MutationPolicy::Insert {
                maximum_rows: 1,
                maximum_secondary_indexes: 0,
            },
            resources(1, 0, 1, 1, Point),
            RequiredOnce,
        ),
        NewOrderSelectItems(count) => descriptor(
            id,
            ParameterLayout::repeated(&[], NO_06_REPEATED, count.get()),
            result(NO_06_RESULT, u16::from(count.get())),
            ITEM_DEPENDENCY,
            PRIMARY_BATCH_GET,
            None,
            MutationPolicy::None,
            resources(
                u16::from(count.get()),
                u16::from(count.get()),
                0,
                0,
                SmallBatch,
            ),
            RequiredOnce,
        ),
        NewOrderSelectStock(count) => descriptor(
            id,
            ParameterLayout::repeated(&[], NO_07_REPEATED, count.get()),
            result(NO_07_RESULT, u16::from(count.get())),
            STOCK_DEPENDENCY,
            PRIMARY_BATCH_LOCK,
            AcquireCurrentValue {
                maximum_keys: u16::from(count.get()),
            },
            MutationPolicy::None,
            resources(
                u16::from(count.get()),
                u16::from(count.get()),
                u16::from(count.get()),
                0,
                SmallBatch,
            ),
            RequiredOnce,
        ),
        NewOrderUpdateStock => descriptor(
            id,
            ParameterLayout::fixed(NO_08_PARAMETERS),
            no_result,
            STOCK_DEPENDENCY,
            CURRENT_VALUE,
            RequireExistingCurrentValue { maximum_keys: 1 },
            MutationPolicy::Put { maximum_rows: 1 },
            resources(1, 1, 1, 1, Point),
            NewOrderLineLoop {
                minimum: MIN_NEW_ORDER_LINE_COUNT,
                maximum: MAX_NEW_ORDER_LINE_COUNT,
            },
        ),
        NewOrderInsertOrderLines(count) => descriptor(
            id,
            ParameterLayout::repeated(&[], NO_09_REPEATED, count.get()),
            no_result,
            ORDER_LINE_DEPENDENCY,
            NO_READ_ACCESS,
            AcquireNotExists {
                maximum_keys: u16::from(count.get()),
            },
            MutationPolicy::Insert {
                maximum_rows: u16::from(count.get()),
                maximum_secondary_indexes: 0,
            },
            resources(
                u16::from(count.get()),
                0,
                u16::from(count.get()),
                u16::from(count.get()),
                SmallBatch,
            ),
            RequiredOnce,
        ),
        PaymentUpdateDistrict => descriptor(
            id,
            ParameterLayout::fixed(PA_01_PARAMETERS),
            no_result,
            DISTRICT_WRITE_DEPENDENCY,
            POINT_LOCK,
            AcquireCurrentValue { maximum_keys: 1 },
            MutationPolicy::Put { maximum_rows: 1 },
            resources(1, 1, 1, 1, Point),
            RequiredOnce,
        ),
        PaymentSelectDistrict => descriptor(
            id,
            ParameterLayout::fixed(PA_02_PARAMETERS),
            result(PA_02_RESULT, 1),
            DISTRICT_ADDRESS_DEPENDENCY,
            POINT_GET,
            None,
            MutationPolicy::None,
            resources(1, 1, 0, 0, Point),
            RequiredOnce,
        ),
        PaymentUpdateWarehouse => descriptor(
            id,
            ParameterLayout::fixed(PA_03_PARAMETERS),
            no_result,
            WAREHOUSE_WRITE_DEPENDENCY,
            POINT_LOCK,
            AcquireCurrentValue { maximum_keys: 1 },
            MutationPolicy::Put { maximum_rows: 1 },
            resources(1, 1, 1, 1, Point),
            RequiredOnce,
        ),
        PaymentSelectWarehouse => descriptor(
            id,
            ParameterLayout::fixed(PA_04_PARAMETERS),
            result(PA_04_RESULT, 1),
            WAREHOUSE_ADDRESS_DEPENDENCY,
            POINT_GET,
            None,
            MutationPolicy::None,
            resources(1, 1, 0, 0, Point),
            RequiredOnce,
        ),
        PaymentSelectCustomersByLastName => descriptor(
            id,
            ParameterLayout::fixed(PA_05_PARAMETERS),
            result(PA_05_RESULT, 3_000),
            CUSTOMER_INDEX_ID_DEPENDENCY,
            INDEX_SCAN,
            None,
            MutationPolicy::None,
            resources(1, 3_000, 0, 0, CustomerScan),
            PaymentCustomerLookupBranch,
        ),
        PaymentSelectCustomerForUpdate => descriptor(
            id,
            ParameterLayout::fixed(PA_06_PARAMETERS),
            result(PA_06_RESULT, 1),
            CUSTOMER_WRITE_DEPENDENCY,
            POINT_LOCK,
            AcquireCurrentValue { maximum_keys: 1 },
            MutationPolicy::None,
            resources(1, 1, 1, 0, Point),
            RequiredOnce,
        ),
        PaymentSelectCustomerData => descriptor(
            id,
            ParameterLayout::fixed(PA_07_PARAMETERS),
            result(PA_07_RESULT, 1),
            CUSTOMER_DATA_DEPENDENCY,
            POINT_GET,
            None,
            MutationPolicy::None,
            resources(1, 1, 0, 0, Point),
            PaymentCreditBranch,
        ),
        PaymentUpdateCustomerWithData => descriptor(
            id,
            ParameterLayout::fixed(PA_08_PARAMETERS),
            no_result,
            CUSTOMER_WRITE_DEPENDENCY,
            CURRENT_VALUE,
            RequireExistingCurrentValue { maximum_keys: 1 },
            MutationPolicy::Put { maximum_rows: 1 },
            resources(1, 1, 1, 1, Point),
            PaymentCreditBranch,
        ),
        PaymentUpdateCustomer => descriptor(
            id,
            ParameterLayout::fixed(PA_09_PARAMETERS),
            no_result,
            CUSTOMER_WRITE_DEPENDENCY,
            CURRENT_VALUE,
            RequireExistingCurrentValue { maximum_keys: 1 },
            MutationPolicy::Put { maximum_rows: 1 },
            resources(1, 1, 1, 1, Point),
            PaymentCreditBranch,
        ),
        PaymentInsertHistory => descriptor(
            id,
            ParameterLayout::fixed(PA_10_PARAMETERS),
            no_result,
            HISTORY_INSERT_DEPENDENCY,
            NO_READ_ACCESS,
            AcquireNotExists { maximum_keys: 3 },
            MutationPolicy::Insert {
                maximum_rows: 1,
                maximum_secondary_indexes: 2,
            },
            resources(1, 0, 3, 3, Point),
            RequiredOnce,
        ),
        OrderStatusCountCustomersByLastName => descriptor(
            id,
            ParameterLayout::fixed(OS_CUSTOMER_PARAMETERS),
            result(OS_01_RESULT, 1),
            CUSTOMER_COUNT_DEPENDENCY,
            INDEX_COUNT,
            None,
            MutationPolicy::None,
            resources(1, 3_000, 0, 0, CustomerScan),
            OrderStatusCustomerLookupBranch,
        ),
        OrderStatusSelectCustomerByLastName => descriptor(
            id,
            ParameterLayout::fixed(OS_CUSTOMER_PARAMETERS),
            result(OS_02_RESULT, 3_000),
            CUSTOMER_STATUS_INDEX_DEPENDENCY,
            INDEX_SCAN_ROW_LOOKUP,
            None,
            MutationPolicy::None,
            resources(1, 3_000, 0, 0, CustomerScan),
            OrderStatusCustomerLookupBranch,
        ),
        OrderStatusSelectCustomerById => descriptor(
            id,
            ParameterLayout::fixed(OS_CUSTOMER_ID_PARAMETERS),
            result(OS_03_RESULT, 1),
            CUSTOMER_STATUS_POINT_DEPENDENCY,
            POINT_GET,
            None,
            MutationPolicy::None,
            resources(1, 1, 0, 0, Point),
            OrderStatusCustomerLookupBranch,
        ),
        OrderStatusSelectLatestOrder => descriptor(
            id,
            ParameterLayout::fixed(OS_CUSTOMER_ID_PARAMETERS),
            result(OS_04_RESULT, 1),
            LATEST_ORDER_DEPENDENCY,
            INDEX_SCAN_ROW_LOOKUP,
            None,
            MutationPolicy::None,
            resources(1, 1, 0, 0, Point),
            RequiredOnce,
        ),
        OrderStatusSelectOrderLines => descriptor(
            id,
            ParameterLayout::fixed(OS_ORDER_PARAMETERS),
            result(OS_05_RESULT, 15),
            ORDER_LINE_STATUS_DEPENDENCY,
            PRIMARY_PREFIX_SCAN,
            None,
            MutationPolicy::None,
            resources(1, 15, 0, 0, SmallBatch),
            RequiredOnce,
        ),
        DeliverySelectNewOrderForUpdate => descriptor(
            id,
            ParameterLayout::fixed(DE_01_PARAMETERS),
            result(DE_01_RESULT, 1),
            NEW_ORDER_DEPENDENCY,
            &[
                LocalAccessOperator::PrimaryPrefixScan,
                LocalAccessOperator::PrimaryPointLockCurrentValue,
            ],
            AcquireCurrentValue { maximum_keys: 1 },
            MutationPolicy::None,
            resources(1, MAX_DELIVERY_LOCK_CANDIDATES, 1, 0, Point),
            DeliveryDistrictLoop { iterations: 10 },
        ),
        DeliveryDeleteNewOrders => descriptor(
            id,
            ParameterLayout::repeated(&[], DELIVERY_TUPLE, 10),
            no_result,
            NEW_ORDER_DEPENDENCY,
            CURRENT_VALUE,
            RequireExistingCurrentValue { maximum_keys: 10 },
            MutationPolicy::Delete { maximum_rows: 10 },
            resources(10, 10, 10, 10, SmallBatch),
            RequiredOnce,
        ),
        DeliveryUpdateOrders => descriptor(
            id,
            ParameterLayout::repeated(DE_03_PREFIX, DELIVERY_TUPLE, 10),
            no_result,
            ORDER_WRITE_DEPENDENCY,
            PRIMARY_BATCH_LOCK,
            AcquireCurrentValue { maximum_keys: 10 },
            MutationPolicy::Put { maximum_rows: 10 },
            resources(10, 10, 10, 10, SmallBatch),
            RequiredOnce,
        ),
        DeliverySelectOrders => descriptor(
            id,
            ParameterLayout::repeated(&[], DELIVERY_TUPLE, 10),
            result(DE_04_RESULT, 10),
            ORDER_SELECT_DEPENDENCY,
            PRIMARY_BATCH_GET,
            None,
            MutationPolicy::None,
            resources(10, 10, 0, 0, SmallBatch),
            RequiredOnce,
        ),
        DeliveryUpdateOrderLines => descriptor(
            id,
            ParameterLayout::repeated(DE_05_PREFIX, DELIVERY_TUPLE, 10),
            no_result,
            ORDER_LINE_DEPENDENCY,
            &[
                LocalAccessOperator::PrimaryPrefixScan,
                LocalAccessOperator::PrimaryBatchLockCurrentValue,
            ],
            AcquireCurrentValue { maximum_keys: 150 },
            MutationPolicy::Put { maximum_rows: 150 },
            resources(10, 150, 150, 150, LargeBatch),
            RequiredOnce,
        ),
        DeliverySumOrderLineAmounts => descriptor(
            id,
            ParameterLayout::repeated(&[], DELIVERY_TUPLE, 10),
            result(DE_06_RESULT, 10),
            ORDER_LINE_SUM_DEPENDENCY,
            PREFIX_SUM,
            None,
            MutationPolicy::None,
            resources(10, 150, 0, 0, LargeBatch),
            RequiredOnce,
        ),
        DeliveryUpdateCustomer => descriptor(
            id,
            ParameterLayout::fixed(DE_07_PARAMETERS),
            no_result,
            CUSTOMER_WRITE_DEPENDENCY,
            POINT_LOCK,
            AcquireCurrentValue { maximum_keys: 1 },
            MutationPolicy::Put { maximum_rows: 1 },
            resources(1, 1, 1, 1, Point),
            DeliveryFoundOrderLoop { maximum: 10 },
        ),
        StockLevelSelectDistrict => descriptor(
            id,
            ParameterLayout::fixed(SL_01_PARAMETERS),
            result(SL_01_RESULT, 1),
            DISTRICT_NEXT_ORDER_DEPENDENCY,
            POINT_GET,
            None,
            MutationPolicy::None,
            resources(1, 1, 0, 0, Point),
            RequiredOnce,
        ),
        StockLevelCountLowStock => descriptor(
            id,
            ParameterLayout::fixed(SL_02_PARAMETERS),
            result(SL_02_RESULT, 1),
            STOCK_LEVEL_DEPENDENCIES,
            STOCK_LEVEL_ACCESS,
            None,
            MutationPolicy::None,
            resources(20, 600, 0, 0, LargeBatch),
            RequiredOnce,
        ),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;
    use crate::{
        embedded_sql::{
            config::{
                MAX_PARAMETER_BYTES, REQUIRED_TPCC_MUTATION_BYTES, REQUIRED_TPCC_MUTATIONS,
                TPCC_MAX_CONNECTIONS, TPCC_MAX_PARAMETERS, TPCC_MAX_PREPARED_STATEMENTS,
                TPCC_WORKLOAD_THREADS, TpccConfig,
            },
            tpcc::schema::{TPCC_TABLES, table_schema},
        },
        storage::config::{
            DEFAULT_LOCAL_TRANSACTION_CONCURRENCY, LocalTransactionConfig,
            MAX_LOCAL_TRANSACTION_CONCURRENCY,
        },
    };

    #[test]
    fn new_order_line_count_accepts_only_five_through_fifteen() {
        assert_eq!(
            NewOrderLineCount::try_from(4).unwrap_err(),
            InvalidNewOrderLineCount
        );
        for count in MIN_NEW_ORDER_LINE_COUNT..=MAX_NEW_ORDER_LINE_COUNT {
            assert_eq!(NewOrderLineCount::try_from(count).unwrap().get(), count);
        }
        assert_eq!(
            NewOrderLineCount::try_from(16).unwrap_err(),
            InvalidNewOrderLineCount
        );
    }

    #[test]
    fn inventory_has_exact_family_and_template_counts() {
        assert_eq!(
            TpccRunStatementId::family_ids().len(),
            TPCC_RUN_FAMILY_COUNT
        );
        assert_eq!(TpccRunStatementId::static_ids().len(), 30);

        let family_labels = TpccRunStatementId::family_ids()
            .iter()
            .map(|id| id.family_label())
            .collect::<BTreeSet<_>>();
        assert_eq!(family_labels.len(), TPCC_RUN_FAMILY_COUNT);

        let concrete = TpccRunStatementId::concrete_ids().collect::<Vec<_>>();
        assert_eq!(concrete.len(), TPCC_RUN_TEMPLATE_COUNT);
        assert_eq!(
            concrete
                .iter()
                .map(|id| id.label())
                .collect::<BTreeSet<_>>()
                .len(),
            TPCC_RUN_TEMPLATE_COUNT
        );
        assert_eq!(concrete.first().unwrap().label(), "NO-01");
        assert_eq!(concrete.last().unwrap().label(), "SL-02");

        let transaction_counts = [
            (TransactionClass::NewOrder, 9, 39),
            (TransactionClass::Payment, 10, 10),
            (TransactionClass::OrderStatus, 5, 5),
            (TransactionClass::Delivery, 7, 7),
            (TransactionClass::StockLevel, 2, 2),
        ];
        for (transaction, expected_families, expected_templates) in transaction_counts {
            assert_eq!(
                TpccRunStatementId::family_ids()
                    .iter()
                    .filter(|id| id.transaction() == transaction)
                    .count(),
                expected_families
            );
            assert_eq!(
                concrete
                    .iter()
                    .filter(|id| id.transaction() == transaction)
                    .count(),
                expected_templates
            );
        }
    }

    #[test]
    fn dynamic_families_have_exact_parameter_layouts() {
        for count in MIN_NEW_ORDER_LINE_COUNT..=MAX_NEW_ORDER_LINE_COUNT {
            let count = NewOrderLineCount::try_from(count).unwrap();
            assert_eq!(
                TpccRunStatementId::NewOrderSelectItems(count)
                    .descriptor()
                    .parameters
                    .len(),
                usize::from(count.get())
            );
            assert_eq!(
                TpccRunStatementId::NewOrderSelectStock(count)
                    .descriptor()
                    .parameters
                    .len(),
                usize::from(count.get()) * 2
            );
            assert_eq!(
                TpccRunStatementId::NewOrderInsertOrderLines(count)
                    .descriptor()
                    .parameters
                    .len(),
                usize::from(count.get()) * 9
            );
        }

        let maximum = TpccRunStatementId::concrete_ids()
            .map(|id| (id, id.descriptor().parameters.len()))
            .max_by_key(|(_, count)| *count)
            .unwrap();
        assert_eq!(maximum.0.label(), "NO-09-15");
        assert_eq!(maximum.1, MAX_TPCC_RUN_PARAMETERS);
    }

    #[test]
    fn every_descriptor_is_self_consistent_and_bounded() {
        for id in TpccRunStatementId::concrete_ids() {
            let descriptor = id.descriptor();
            assert_eq!(descriptor.id, id);
            assert_eq!(descriptor.transaction, id.transaction());
            assert!(!descriptor.dependencies.is_empty());
            assert!(descriptor.parameters.len() <= MAX_TPCC_RUN_PARAMETERS);
            assert!(descriptor.parameters.maximum_encoded_bytes() <= 1_024 * 1_024);
            assert!(usize::from(descriptor.result.maximum_rows) <= MAX_TPCC_RUN_RESULT_ROWS);
            assert!(descriptor.result.maximum_encoded_bytes() <= MAX_TPCC_RUN_WORKSPACE_BYTES);
            assert_eq!(
                descriptor.lock.maximum_keys(),
                descriptor.resources.maximum_lock_keys
            );
            assert_eq!(
                descriptor.mutation.maximum_keys(),
                descriptor.resources.maximum_mutations
            );
            assert!(descriptor.resources.workspace.maximum_bytes() <= MAX_TPCC_RUN_WORKSPACE_BYTES);
        }

        assert_eq!(
            TPCC_TRANSACTION_RESOURCE_BOUNDS,
            [
                TransactionResourceBounds {
                    transaction: TransactionClass::NewOrder,
                    maximum_statement_executions: 23,
                    maximum_lock_keys: 34,
                    maximum_mutations: 34,
                },
                TransactionResourceBounds {
                    transaction: TransactionClass::Payment,
                    maximum_statement_executions: 9,
                    maximum_lock_keys: 6,
                    maximum_mutations: 6,
                },
                TransactionResourceBounds {
                    transaction: TransactionClass::OrderStatus,
                    maximum_statement_executions: 4,
                    maximum_lock_keys: 0,
                    maximum_mutations: 0,
                },
                TransactionResourceBounds {
                    transaction: TransactionClass::Delivery,
                    maximum_statement_executions: 25,
                    maximum_lock_keys: 180,
                    maximum_mutations: 180,
                },
                TransactionResourceBounds {
                    transaction: TransactionClass::StockLevel,
                    maximum_statement_executions: 2,
                    maximum_lock_keys: 0,
                    maximum_mutations: 0,
                },
            ]
        );
    }

    #[test]
    fn descriptor_resource_maxima_are_attained_within_cross_layer_limits() {
        let descriptors = TpccRunStatementId::concrete_ids()
            .map(TpccRunStatementId::descriptor)
            .collect::<Vec<_>>();
        assert_eq!(descriptors.len(), TPCC_RUN_TEMPLATE_COUNT);
        assert_eq!(TPCC_WORKLOAD_THREADS, 16);
        assert_eq!(TPCC_MAX_CONNECTIONS, 33);
        assert_eq!(TPCC_MAX_PREPARED_STATEMENTS, 128);
        assert!(descriptors.len() <= TPCC_MAX_PREPARED_STATEMENTS);

        assert_eq!(
            descriptors
                .iter()
                .map(|descriptor| descriptor.parameters.len())
                .max(),
            Some(MAX_TPCC_RUN_PARAMETERS)
        );
        assert_eq!(MAX_TPCC_RUN_PARAMETERS, TPCC_MAX_PARAMETERS);
        assert!(descriptors.iter().all(|descriptor| {
            descriptor.parameters.maximum_encoded_bytes() <= MAX_PARAMETER_BYTES
        }));
        assert_eq!(
            descriptors
                .iter()
                .map(|descriptor| usize::from(descriptor.result.maximum_rows))
                .max(),
            Some(MAX_TPCC_RUN_RESULT_ROWS)
        );
        assert_eq!(
            descriptors
                .iter()
                .map(|descriptor| descriptor.resources.workspace.maximum_bytes())
                .max(),
            Some(MAX_TPCC_RUN_WORKSPACE_BYTES)
        );

        let maximum_transaction_locks = TPCC_TRANSACTION_RESOURCE_BOUNDS
            .iter()
            .map(|bounds| bounds.maximum_lock_keys)
            .max()
            .unwrap();
        let maximum_transaction_mutations = TPCC_TRANSACTION_RESOURCE_BOUNDS
            .iter()
            .map(|bounds| bounds.maximum_mutations)
            .max()
            .unwrap();
        assert_eq!(maximum_transaction_locks, 180);
        assert_eq!(maximum_transaction_mutations, 180);
        assert!(usize::from(maximum_transaction_mutations) <= REQUIRED_TPCC_MUTATIONS);
        assert_eq!(REQUIRED_TPCC_MUTATIONS, 4_096);
        assert_eq!(REQUIRED_TPCC_MUTATION_BYTES, 16 * 1024 * 1024);
        assert_eq!(DEFAULT_LOCAL_TRANSACTION_CONCURRENCY, TPCC_WORKLOAD_THREADS);
        const { assert!(TPCC_WORKLOAD_THREADS <= MAX_LOCAL_TRANSACTION_CONCURRENCY) };

        let tpcc = TpccConfig::default();
        let mut local_transaction = LocalTransactionConfig::default();
        local_transaction.max_mutations = REQUIRED_TPCC_MUTATIONS;
        assert_eq!(tpcc.scan_page_keys, 4_096);
        assert_eq!(tpcc.scan_page_bytes.0, 16 * 1024 * 1024);
        assert_eq!(local_transaction.max_scan_keys, tpcc.scan_page_keys);
        assert_eq!(local_transaction.max_scan_bytes, tpcc.scan_page_bytes);
        tpcc.validate_local_transaction(&local_transaction).unwrap();
    }

    #[test]
    fn every_catalog_dependency_resolves_to_the_frozen_schema() {
        assert_eq!(TPCC_TABLES.len(), 9);
        for id in TpccRunStatementId::concrete_ids() {
            for dependency in id.descriptor().dependencies {
                let schema = table_schema(dependency.table.name()).unwrap();
                assert!(dependency.requires_primary_handle);
                assert_eq!(
                    dependency.columns.iter().collect::<BTreeSet<_>>().len(),
                    dependency.columns.len(),
                    "{} has a duplicate column dependency",
                    id.label()
                );
                assert_eq!(
                    dependency
                        .secondary_indexes
                        .iter()
                        .collect::<BTreeSet<_>>()
                        .len(),
                    dependency.secondary_indexes.len(),
                    "{} has a duplicate index dependency",
                    id.label()
                );
                for column in dependency.columns {
                    assert!(
                        schema
                            .columns
                            .iter()
                            .any(|candidate| candidate.name == *column),
                        "{} has an invalid dependency",
                        id.label()
                    );
                }
                for index in dependency.secondary_indexes {
                    assert_eq!(index.table(), dependency.table);
                    assert!(
                        schema
                            .secondary_indexes
                            .iter()
                            .any(|candidate| candidate.name == index.name()),
                        "{} has an invalid index dependency",
                        id.label()
                    );
                }
            }
        }
    }

    #[test]
    fn inventory_contains_only_closed_local_access_operators() {
        let all_local_operators = [
            LocalAccessOperator::PrimaryPointGet,
            LocalAccessOperator::PrimaryPointLockCurrentValue,
            LocalAccessOperator::PrimaryPrefixScan,
            LocalAccessOperator::PrimaryBatchGet,
            LocalAccessOperator::PrimaryBatchLockCurrentValue,
            LocalAccessOperator::SecondaryIndexPrefixScan,
            LocalAccessOperator::RowLookup,
            LocalAccessOperator::LocalPointJoin,
            LocalAccessOperator::LocalBatchJoin,
            LocalAccessOperator::StreamingCount,
            LocalAccessOperator::StreamingDistinct,
            LocalAccessOperator::StreamingSum,
            LocalAccessOperator::CurrentValueFromObligation,
        ];

        for id in TpccRunStatementId::concrete_ids() {
            assert!(
                id.descriptor()
                    .local_access
                    .iter()
                    .all(|operator| all_local_operators.contains(operator))
            );
        }
    }

    #[test]
    fn fixed_labels_and_debug_output_do_not_retain_workload_data() {
        for id in TpccRunStatementId::concrete_ids() {
            assert_eq!(format!("{:?}", id), id.label());
            assert_eq!(
                format!("{:?}", id.descriptor()),
                format!("StatementDescriptor({})", id.label())
            );
        }

        let debug = format!(
            "{:?}{:?}",
            TpccRunStatementId::NewOrderInsertOrderLines(NewOrderLineCount::MAX).descriptor(),
            GO_TPC_RUN_SOURCE_PIN
        );
        for forbidden in [
            "INSERT INTO",
            "SELECT ",
            "customer_id",
            "warehouse",
            "region_id",
            "parameter_value",
        ] {
            assert!(!debug.contains(forbidden));
        }
    }

    #[test]
    fn source_pin_matches_the_frozen_go_tpc_checkout() {
        assert_eq!(
            GO_TPC_RUN_SOURCE_PIN.commit,
            "688d62f3be7ea6b68c2bb5fbbeb925bde681fb05"
        );
        let digests = [
            (
                GO_TPC_RUN_SOURCE_PIN.new_order_sha256,
                "e08c42327418e17afef3c09d5c70a4c05d589fade0865ec1c45dfa39e19a9a44",
            ),
            (
                GO_TPC_RUN_SOURCE_PIN.payment_sha256,
                "468e884081f4841c483c1e9e108276e19e3841b270317c2ee80839492b16202d",
            ),
            (
                GO_TPC_RUN_SOURCE_PIN.order_status_sha256,
                "1a6a8acfd7119fcfbc18a1bc049f6ba7300c55374a2a0b36d7282cd4f3b94705",
            ),
            (
                GO_TPC_RUN_SOURCE_PIN.delivery_sha256,
                "43df258c84239b8bfdcccfe3adad8cdeac12093a0c024ae119e9dd0807f56f62",
            ),
            (
                GO_TPC_RUN_SOURCE_PIN.stock_level_sha256,
                "5624c11048aae3e12a55b08956c11cf8aaadeab53898e48cb4346dd736928195",
            ),
            (
                GO_TPC_RUN_SOURCE_PIN.workload_sha256,
                "f0be33eae3330efecafb4ba40b8f880f99faea33c33e8febb7c3acbbca051f6b",
            ),
        ];
        for (digest, expected) in digests {
            assert_eq!(digest, expected);
            assert_eq!(digest.len(), 64);
            assert!(digest.bytes().all(|byte| byte.is_ascii_hexdigit()));
        }
    }
}
