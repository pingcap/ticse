// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Exact structured-AST inventory for the frozen go-tpc TPCC checks.
//!
//! This module recognizes only the twelve queries in go-tpc v1.0.12. It does
//! not expose a generic relational plan, retain client SQL, or own an execution
//! capability. The fixed check executor consumes only [`CheckPlanId`] plus the
//! immutable catalog snapshot retained by the prepared statement.

mod cursor;
mod execution;

use std::{collections::BTreeSet, sync::OnceLock};

pub(crate) use execution::execute;
use sqlparser::{
    ast::{ObjectName, Query, SetExpr, Statement, TableFactor, TableWithJoins},
    dialect::MySqlDialect,
    parser::Parser,
    tokenizer::Tokenizer,
};

use super::{normalize_identifier_tokens, schema::TPCC_TABLES};
use crate::embedded_sql::{
    catalog::{records::CatalogVisibility, snapshot::CatalogSnapshot},
    config::Config,
    error::{Error, Result},
    plan::{ParameterKind, ParameterMetadata, ResultColumn, ResultColumnKind, ResultMetadata},
    tpcc::schema::{TableSchema, table_schema},
    types::{CatalogErrorKind, CheckErrorKind, ErrorClass},
};

const PARSER_RECURSION_LIMIT: usize = 64;
pub(crate) const MAX_TPCC_WAREHOUSE_ID: u64 = 100;
pub(crate) const MAX_TPCC_CHECK_RESULT_ROWS: usize = 10;

const WAREHOUSE_PARAMETER: ParameterMetadata = ParameterMetadata {
    kind: ParameterKind::TpccWarehouseId,
    nullable: false,
    max_bytes: 3,
};
const PARAMETERS_1: &[ParameterMetadata] = &[WAREHOUSE_PARAMETER];
const PARAMETERS_2: &[ParameterMetadata] = &[WAREHOUSE_PARAMETER, WAREHOUSE_PARAMETER];
const PARAMETERS_3: &[ParameterMetadata] = &[
    WAREHOUSE_PARAMETER,
    WAREHOUSE_PARAMETER,
    WAREHOUSE_PARAMETER,
];

const RESULT_DIFF_DECIMAL: &[ResultColumn] = &[ResultColumn {
    name: "diff",
    kind: ResultColumnKind::Decimal,
    nullable: true,
}];
const RESULT_DIFF_DOUBLE: &[ResultColumn] = &[ResultColumn {
    name: "diff",
    kind: ResultColumnKind::Double,
    nullable: true,
}];
const RESULT_DIFF_SIGNED: &[ResultColumn] = &[ResultColumn {
    name: "diff",
    kind: ResultColumnKind::Signed64,
    nullable: true,
}];
const RESULT_COUNT: &[ResultColumn] = &[ResultColumn {
    name: "count(*)",
    kind: ResultColumnKind::Signed64,
    nullable: false,
}];
const RESULT_COUNT_CN: &[ResultColumn] = &[ResultColumn {
    name: "cn",
    kind: ResultColumnKind::Signed64,
    nullable: false,
}];

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) enum CheckPlanId {
    TpccCheck01,
    TpccCheck02,
    TpccCheck03,
    TpccCheck04,
    TpccCheck05,
    TpccCheck06,
    TpccCheck07,
    TpccCheck08,
    TpccCheck09,
    TpccCheck10,
    TpccCheck11,
    TpccCheck12,
}

impl CheckPlanId {
    const ALL: [Self; 12] = [
        Self::TpccCheck01,
        Self::TpccCheck02,
        Self::TpccCheck03,
        Self::TpccCheck04,
        Self::TpccCheck05,
        Self::TpccCheck06,
        Self::TpccCheck07,
        Self::TpccCheck08,
        Self::TpccCheck09,
        Self::TpccCheck10,
        Self::TpccCheck11,
        Self::TpccCheck12,
    ];

    pub(crate) fn index(self) -> usize {
        match self {
            Self::TpccCheck01 => 0,
            Self::TpccCheck02 => 1,
            Self::TpccCheck03 => 2,
            Self::TpccCheck04 => 3,
            Self::TpccCheck05 => 4,
            Self::TpccCheck06 => 5,
            Self::TpccCheck07 => 6,
            Self::TpccCheck08 => 7,
            Self::TpccCheck09 => 8,
            Self::TpccCheck10 => 9,
            Self::TpccCheck11 => 10,
            Self::TpccCheck12 => 11,
        }
    }

    pub(crate) fn descriptor(self) -> &'static CheckDescriptor {
        &CHECK_DESCRIPTORS[self.index()]
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum CheckTable {
    Warehouse,
    District,
    Customer,
    History,
    NewOrder,
    Orders,
    OrderLine,
}

impl CheckTable {
    fn schema(self) -> Option<&'static TableSchema> {
        let name = match self {
            Self::Warehouse => "warehouse",
            Self::District => "district",
            Self::Customer => "customer",
            Self::History => "history",
            Self::NewOrder => "new_order",
            Self::Orders => "orders",
            Self::OrderLine => "order_line",
        };
        table_schema(name)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PredicateShape {
    DistrictWarehouseYtd,
    DistrictOrderNewOrderMaxima,
    ContiguousNewOrderIds,
    OrderLineCountByDistrict,
    CarrierNewOrderNullState,
    OrderLineCountByOrder,
    DeliveryCarrierNullState,
    WarehouseHistoryYtd,
    DistrictHistoryYtd,
    CustomerBalanceDeliveredMinusHistory,
    DistrictOrderNewOrderCounts,
    CustomerBalancePaymentDelivered,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum GroupingShape {
    WarehouseDistrictSumMax,
    TwoDistrictMaxDerivedTables,
    DistrictNewOrderMinMaxCount,
    DistrictOrderAndLineDerivedCounts,
    None,
    OrderLineCountPerOrderDerived,
    WarehouseHistoryDerivedSum,
    DistrictAndHistoryDerivedSums,
    TwoCorrelatedCustomerAggregates,
    ThreeDistrictCountDerivedTables,
    OneCorrelatedCustomerAggregate,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum NullShape {
    AggregatePropagation,
    CarrierAndNewOrderSameNullState,
    MissingOrderLineCountDoesNotMatch,
    DeliveryAndCarrierOppositeNullState,
    CorrelatedAggregateSqlThreeValuedComparison,
    None,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ProjectionShape {
    DecimalDifferenceRows,
    PowerDifferenceRows,
    IntegerDifferenceRows,
    MismatchCount,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum OrderingShape {
    None,
    DerivedOrderLineKey,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum LimitShape {
    None,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct CheckDescriptor {
    pub(crate) id: CheckPlanId,
    pub(crate) parameters: &'static [ParameterMetadata],
    pub(crate) result: ResultMetadata,
    pub(crate) dependencies: &'static [CheckTable],
    pub(crate) predicate: PredicateShape,
    pub(crate) grouping: GroupingShape,
    pub(crate) nulls: NullShape,
    pub(crate) projection: ProjectionShape,
    pub(crate) ordering: OrderingShape,
    pub(crate) limit: LimitShape,
    pub(crate) maximum_result_rows: usize,
}

impl CheckDescriptor {
    fn validate(self) -> bool {
        let expected_parameters = match self.id {
            CheckPlanId::TpccCheck02 | CheckPlanId::TpccCheck10 => 3,
            CheckPlanId::TpccCheck04 | CheckPlanId::TpccCheck09 | CheckPlanId::TpccCheck12 => 2,
            _ => 1,
        };
        let expected_rows = match self.id {
            CheckPlanId::TpccCheck02 | CheckPlanId::TpccCheck03 => 10,
            _ => 1,
        };
        let unique_dependencies = self
            .dependencies
            .iter()
            .copied()
            .collect::<BTreeSet<_>>()
            .len()
            == self.dependencies.len();
        let exact_semantics = matches!(
            (
                self.id,
                self.predicate,
                self.grouping,
                self.nulls,
                self.projection,
                self.ordering,
                self.limit,
            ),
            (
                CheckPlanId::TpccCheck01,
                PredicateShape::DistrictWarehouseYtd,
                GroupingShape::WarehouseDistrictSumMax,
                NullShape::AggregatePropagation,
                ProjectionShape::DecimalDifferenceRows,
                OrderingShape::None,
                LimitShape::None,
            ) | (
                CheckPlanId::TpccCheck02,
                PredicateShape::DistrictOrderNewOrderMaxima,
                GroupingShape::TwoDistrictMaxDerivedTables,
                NullShape::AggregatePropagation,
                ProjectionShape::PowerDifferenceRows,
                OrderingShape::None,
                LimitShape::None,
            ) | (
                CheckPlanId::TpccCheck03,
                PredicateShape::ContiguousNewOrderIds,
                GroupingShape::DistrictNewOrderMinMaxCount,
                NullShape::AggregatePropagation,
                ProjectionShape::IntegerDifferenceRows,
                OrderingShape::None,
                LimitShape::None,
            ) | (
                CheckPlanId::TpccCheck04,
                PredicateShape::OrderLineCountByDistrict,
                GroupingShape::DistrictOrderAndLineDerivedCounts,
                NullShape::None,
                ProjectionShape::MismatchCount,
                OrderingShape::None,
                LimitShape::None,
            ) | (
                CheckPlanId::TpccCheck05,
                PredicateShape::CarrierNewOrderNullState,
                GroupingShape::None,
                NullShape::CarrierAndNewOrderSameNullState,
                ProjectionShape::MismatchCount,
                OrderingShape::None,
                LimitShape::None,
            ) | (
                CheckPlanId::TpccCheck06,
                PredicateShape::OrderLineCountByOrder,
                GroupingShape::OrderLineCountPerOrderDerived,
                NullShape::MissingOrderLineCountDoesNotMatch,
                ProjectionShape::MismatchCount,
                OrderingShape::DerivedOrderLineKey,
                LimitShape::None,
            ) | (
                CheckPlanId::TpccCheck07,
                PredicateShape::DeliveryCarrierNullState,
                GroupingShape::None,
                NullShape::DeliveryAndCarrierOppositeNullState,
                ProjectionShape::MismatchCount,
                OrderingShape::None,
                LimitShape::None,
            ) | (
                CheckPlanId::TpccCheck08,
                PredicateShape::WarehouseHistoryYtd,
                GroupingShape::WarehouseHistoryDerivedSum,
                NullShape::AggregatePropagation,
                ProjectionShape::MismatchCount,
                OrderingShape::None,
                LimitShape::None,
            ) | (
                CheckPlanId::TpccCheck09,
                PredicateShape::DistrictHistoryYtd,
                GroupingShape::DistrictAndHistoryDerivedSums,
                NullShape::AggregatePropagation,
                ProjectionShape::MismatchCount,
                OrderingShape::None,
                LimitShape::None,
            ) | (
                CheckPlanId::TpccCheck10,
                PredicateShape::CustomerBalanceDeliveredMinusHistory,
                GroupingShape::TwoCorrelatedCustomerAggregates,
                NullShape::CorrelatedAggregateSqlThreeValuedComparison,
                ProjectionShape::MismatchCount,
                OrderingShape::None,
                LimitShape::None,
            ) | (
                CheckPlanId::TpccCheck11,
                PredicateShape::DistrictOrderNewOrderCounts,
                GroupingShape::ThreeDistrictCountDerivedTables,
                NullShape::None,
                ProjectionShape::MismatchCount,
                OrderingShape::None,
                LimitShape::None,
            ) | (
                CheckPlanId::TpccCheck12,
                PredicateShape::CustomerBalancePaymentDelivered,
                GroupingShape::OneCorrelatedCustomerAggregate,
                NullShape::CorrelatedAggregateSqlThreeValuedComparison,
                ProjectionShape::MismatchCount,
                OrderingShape::None,
                LimitShape::None,
            )
        );

        self.parameters.len() == expected_parameters
            && self
                .parameters
                .iter()
                .all(|parameter| *parameter == WAREHOUSE_PARAMETER)
            && self.result.columns.len() == 1
            && self.maximum_result_rows == expected_rows
            && !self.dependencies.is_empty()
            && unique_dependencies
            && exact_semantics
    }
}

macro_rules! descriptor {
    (
        $id:ident,
        $parameters:expr,
        $result:expr,
        $dependencies:expr,
        $predicate:ident,
        $grouping:ident,
        $nulls:ident,
        $projection:ident,
        $ordering:ident,
        $rows:expr
    ) => {
        CheckDescriptor {
            id: CheckPlanId::$id,
            parameters: $parameters,
            result: ResultMetadata { columns: $result },
            dependencies: $dependencies,
            predicate: PredicateShape::$predicate,
            grouping: GroupingShape::$grouping,
            nulls: NullShape::$nulls,
            projection: ProjectionShape::$projection,
            ordering: OrderingShape::$ordering,
            limit: LimitShape::None,
            maximum_result_rows: $rows,
        }
    };
}

const CHECK_DESCRIPTORS: [CheckDescriptor; 12] = [
    descriptor!(
        TpccCheck01,
        PARAMETERS_1,
        RESULT_DIFF_DECIMAL,
        &[CheckTable::District, CheckTable::Warehouse],
        DistrictWarehouseYtd,
        WarehouseDistrictSumMax,
        AggregatePropagation,
        DecimalDifferenceRows,
        None,
        1
    ),
    descriptor!(
        TpccCheck02,
        PARAMETERS_3,
        RESULT_DIFF_DOUBLE,
        &[
            CheckTable::District,
            CheckTable::Orders,
            CheckTable::NewOrder
        ],
        DistrictOrderNewOrderMaxima,
        TwoDistrictMaxDerivedTables,
        AggregatePropagation,
        PowerDifferenceRows,
        None,
        10
    ),
    descriptor!(
        TpccCheck03,
        PARAMETERS_1,
        RESULT_DIFF_SIGNED,
        &[CheckTable::NewOrder],
        ContiguousNewOrderIds,
        DistrictNewOrderMinMaxCount,
        AggregatePropagation,
        IntegerDifferenceRows,
        None,
        10
    ),
    descriptor!(
        TpccCheck04,
        PARAMETERS_2,
        RESULT_COUNT,
        &[CheckTable::Orders, CheckTable::OrderLine],
        OrderLineCountByDistrict,
        DistrictOrderAndLineDerivedCounts,
        None,
        MismatchCount,
        None,
        1
    ),
    descriptor!(
        TpccCheck05,
        PARAMETERS_1,
        RESULT_COUNT,
        &[CheckTable::Orders, CheckTable::NewOrder],
        CarrierNewOrderNullState,
        None,
        CarrierAndNewOrderSameNullState,
        MismatchCount,
        None,
        1
    ),
    descriptor!(
        TpccCheck06,
        PARAMETERS_1,
        RESULT_COUNT,
        &[CheckTable::Orders, CheckTable::OrderLine],
        OrderLineCountByOrder,
        OrderLineCountPerOrderDerived,
        MissingOrderLineCountDoesNotMatch,
        MismatchCount,
        DerivedOrderLineKey,
        1
    ),
    descriptor!(
        TpccCheck07,
        PARAMETERS_1,
        RESULT_COUNT,
        &[CheckTable::Orders, CheckTable::OrderLine],
        DeliveryCarrierNullState,
        None,
        DeliveryAndCarrierOppositeNullState,
        MismatchCount,
        None,
        1
    ),
    descriptor!(
        TpccCheck08,
        PARAMETERS_1,
        RESULT_COUNT_CN,
        &[CheckTable::History, CheckTable::Warehouse],
        WarehouseHistoryYtd,
        WarehouseHistoryDerivedSum,
        AggregatePropagation,
        MismatchCount,
        None,
        1
    ),
    descriptor!(
        TpccCheck09,
        PARAMETERS_2,
        RESULT_COUNT,
        &[CheckTable::District, CheckTable::History],
        DistrictHistoryYtd,
        DistrictAndHistoryDerivedSums,
        AggregatePropagation,
        MismatchCount,
        None,
        1
    ),
    descriptor!(
        TpccCheck10,
        PARAMETERS_3,
        RESULT_COUNT,
        &[
            CheckTable::Customer,
            CheckTable::Orders,
            CheckTable::OrderLine,
            CheckTable::History
        ],
        CustomerBalanceDeliveredMinusHistory,
        TwoCorrelatedCustomerAggregates,
        CorrelatedAggregateSqlThreeValuedComparison,
        MismatchCount,
        None,
        1
    ),
    descriptor!(
        TpccCheck11,
        PARAMETERS_1,
        RESULT_COUNT,
        &[
            CheckTable::Orders,
            CheckTable::NewOrder,
            CheckTable::Customer
        ],
        DistrictOrderNewOrderCounts,
        ThreeDistrictCountDerivedTables,
        None,
        MismatchCount,
        None,
        1
    ),
    descriptor!(
        TpccCheck12,
        PARAMETERS_2,
        RESULT_COUNT,
        &[
            CheckTable::Customer,
            CheckTable::Orders,
            CheckTable::OrderLine
        ],
        CustomerBalancePaymentDelivered,
        OneCorrelatedCustomerAggregate,
        CorrelatedAggregateSqlThreeValuedComparison,
        MismatchCount,
        None,
        1
    ),
];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct CheckCandidate {
    id: CheckPlanId,
}

impl CheckCandidate {
    #[cfg(test)]
    pub(crate) fn id(self) -> CheckPlanId {
        self.id
    }

    pub(crate) fn descriptor(self) -> &'static CheckDescriptor {
        self.id.descriptor()
    }

    pub(crate) fn plan(self, snapshot: &CatalogSnapshot) -> Result<CheckPlan> {
        let descriptor = self.descriptor();
        if !descriptor.validate() {
            return Err(Error::RuntimeInvariant);
        }
        for dependency in descriptor.dependencies {
            let schema = dependency.schema().ok_or(Error::RuntimeInvariant)?;
            let table = snapshot
                .table_by_name(schema.name)
                .ok_or_else(|| catalog_error(CatalogErrorKind::MissingRecord))?;
            if table.visibility() != CatalogVisibility::Public
                || table
                    .template()
                    .map_err(|_| catalog_error(CatalogErrorKind::CorruptRecord))?
                    != schema
                || table.semantic_ddl_digest() != schema.ddl_digest()
            {
                return Err(catalog_error(CatalogErrorKind::VersionConflict));
            }
        }
        Ok(CheckPlan { id: self.id })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct CheckPlan {
    id: CheckPlanId,
}

impl CheckPlan {
    pub(crate) fn id(self) -> CheckPlanId {
        self.id
    }

    pub(crate) fn descriptor(self) -> &'static CheckDescriptor {
        self.id.descriptor()
    }
}

pub(crate) fn bind(
    query: &Query,
    config: &Config,
    next_parameter: &mut usize,
) -> Result<Option<CheckCandidate>> {
    let templates = canonical_queries()?;
    let Some(index) = templates.iter().position(|template| template == query) else {
        if query_relates_to_tpcc(query) {
            return Err(check_error(CheckErrorKind::UnsupportedPlan));
        }
        return Ok(None);
    };
    let id = CheckPlanId::ALL[index];
    let candidate = CheckCandidate { id };
    let descriptor = candidate.descriptor();
    if !descriptor.validate() {
        return Err(Error::RuntimeInvariant);
    }
    *next_parameter = next_parameter
        .checked_add(descriptor.parameters.len())
        .ok_or_else(resource_limit)?;
    if *next_parameter > config.max_parameters {
        return Err(resource_limit());
    }
    Ok(Some(candidate))
}

fn canonical_queries() -> Result<&'static [Query]> {
    static QUERIES: OnceLock<Option<Vec<Query>>> = OnceLock::new();
    QUERIES
        .get_or_init(|| CHECK_SQL.iter().map(|sql| parse_query(sql)).collect())
        .as_deref()
        .ok_or(Error::RuntimeInvariant)
}

fn parse_query(sql: &str) -> Option<Query> {
    let dialect = MySqlDialect {};
    let mut tokens = Tokenizer::new(&dialect, sql)
        .tokenize_with_location()
        .ok()?;
    normalize_identifier_tokens(&mut tokens);
    let statements = Parser::new(&dialect)
        .with_recursion_limit(PARSER_RECURSION_LIMIT)
        .with_tokens_with_locations(tokens)
        .parse_statements()
        .ok()?;
    let [Statement::Query(query)] = statements.as_slice() else {
        return None;
    };
    Some(query.as_ref().clone())
}

fn query_relates_to_tpcc(query: &Query) -> bool {
    match query.body.as_ref() {
        SetExpr::Select(select) => select.from.iter().any(table_with_joins_relates_to_tpcc),
        SetExpr::Query(query) => query_relates_to_tpcc(query),
        _ => false,
    }
}

fn table_with_joins_relates_to_tpcc(table: &TableWithJoins) -> bool {
    table_factor_relates_to_tpcc(&table.relation)
        || table
            .joins
            .iter()
            .any(|join| table_factor_relates_to_tpcc(&join.relation))
}

fn table_factor_relates_to_tpcc(table: &TableFactor) -> bool {
    match table {
        TableFactor::Table { name, .. } => object_name_is_tpcc_table(name),
        TableFactor::Derived { subquery, .. } => query_relates_to_tpcc(subquery),
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => table_with_joins_relates_to_tpcc(table_with_joins),
        _ => false,
    }
}

fn object_name_is_tpcc_table(name: &ObjectName) -> bool {
    let [part] = name.0.as_slice() else {
        return false;
    };
    let Some(identifier) = part.as_ident() else {
        return false;
    };
    TPCC_TABLES
        .iter()
        .any(|table| identifier.value == table.name)
}

fn check_error(kind: CheckErrorKind) -> Error {
    Error::Check { kind }
}

fn catalog_error(kind: CatalogErrorKind) -> Error {
    Error::Catalog { kind }
}

fn resource_limit() -> Error {
    Error::InvalidInput {
        class: ErrorClass::ResourceLimit,
    }
}

const CHECK_SQL: [&str; 12] = [
    "SELECT sum(d_ytd) - max(w_ytd) diff FROM district, warehouse WHERE d_w_id = w_id AND w_id = ? group by d_w_id",
    "SELECT POWER((d_next_o_id -1 - mo), 2) + POWER((d_next_o_id -1 - mno), 2) diff FROM district dis, (SELECT o_d_id,max(o_id) mo FROM orders WHERE o_w_id= ? GROUP BY o_d_id) q, (select no_d_id,max(no_o_id) mno from new_order where no_w_id= ? group by no_d_id) no where d_w_id = ? and q.o_d_id=dis.d_id and no.no_d_id=dis.d_id",
    "SELECT max(no_o_id)-min(no_o_id)+1 - count(*) diff from new_order where no_w_id = ? group by no_d_id",
    "SELECT count(*) FROM (SELECT o_d_id, SUM(o_ol_cnt) sm1, MAX(cn) as cn FROM orders,(SELECT ol_d_id, COUNT(*) cn FROM order_line WHERE ol_w_id = ? GROUP BY ol_d_id) ol WHERE o_w_id = ? AND ol_d_id=o_d_id GROUP BY o_d_id) t1 WHERE sm1<>cn",
    "SELECT count(*) FROM orders LEFT JOIN new_order ON (no_w_id=o_w_id AND o_d_id=no_d_id AND o_id=no_o_id) where o_w_id = ? and ((o_carrier_id IS NULL and no_o_id IS NULL) OR (o_carrier_id IS NOT NULL and no_o_id IS NOT NULL))",
    "SELECT COUNT(*) FROM (SELECT o_ol_cnt, order_line_count FROM orders LEFT JOIN (SELECT ol_w_id, ol_d_id, ol_o_id, count(*) order_line_count FROM order_line GROUP BY ol_w_id, ol_d_id, ol_o_id ORDER by ol_w_id, ol_d_id, ol_o_id) AS order_line ON orders.o_w_id = order_line.ol_w_id AND orders.o_d_id = order_line.ol_d_id AND orders.o_id = order_line.ol_o_id WHERE orders.o_w_id = ?) AS T WHERE T.o_ol_cnt != T.order_line_count",
    "SELECT count(*) FROM orders, order_line WHERE o_id=ol_o_id AND o_d_id=ol_d_id AND ol_w_id=o_w_id AND o_w_id = ? AND ((ol_delivery_d IS NULL and o_carrier_id IS NOT NULL) or (o_carrier_id IS NULL and ol_delivery_d IS NOT NULL))",
    "SELECT count(*) cn FROM (SELECT w_id,w_ytd,SUM(h_amount) sm FROM history,warehouse WHERE h_w_id=w_id and w_id = ? GROUP BY w_id) t1 WHERE w_ytd<>sm",
    "SELECT COUNT(*) FROM (select d_id,d_w_id,sum(d_ytd) s1 from district group by d_id,d_w_id) d,(select h_d_id,h_w_id,sum(h_amount) s2 from history WHERE h_w_id = ? group by h_d_id, h_w_id) h WHERE h_d_id=d_id AND d_w_id=h_w_id and d_w_id= ? and s1<>s2",
    "SELECT count(*) FROM (SELECT c.c_id, c.c_d_id, c.c_w_id, c.c_balance c1, (SELECT sum(ol_amount) FROM orders, order_line WHERE OL_W_ID=O_W_ID AND OL_D_ID = O_D_ID AND OL_O_ID = O_ID AND OL_DELIVERY_D IS NOT NULL AND O_W_ID=? AND O_D_ID=c.C_D_ID AND O_C_ID=c.C_ID) sm, (SELECT sum(h_amount) from history WHERE H_C_W_ID=? AND H_C_D_ID=c.C_D_ID AND H_C_ID=c.C_ID) smh FROM customer c WHERE c.c_w_id = ?) t WHERE c1<>sm-smh",
    "SELECT count(*) FROM (SELECT * FROM (SELECT o_w_id, o_d_id, count(*) order_count FROM orders GROUP BY o_w_id, o_d_id) orders JOIN (SELECT no_w_id, no_d_id, count(*) new_order_count FROM new_order GROUP BY no_w_id, no_d_id) new_order ON orders.o_w_id = new_order.no_w_id AND orders.o_d_id = new_order.no_d_id) order_new_order JOIN (SELECT c_w_id, c_d_id, count(*) customer_count FROM customer GROUP BY c_w_id, c_d_id) customer ON order_new_order.no_w_id = customer.c_w_id AND order_new_order.no_d_id = customer.c_d_id WHERE c_w_id = ? AND order_count - 2100 != new_order_count",
    "SELECT count(*) FROM (SELECT c.c_id, c.c_d_id, c.c_balance c1, c_ytd_payment, (SELECT sum(ol_amount) FROM orders, order_line WHERE OL_W_ID=O_W_ID AND OL_D_ID = O_D_ID AND OL_O_ID = O_ID AND OL_DELIVERY_D IS NOT NULL AND O_W_ID=? AND O_D_ID=c.C_D_ID AND O_C_ID=c.C_ID) sm FROM customer c WHERE c.c_w_id = ?) t1 WHERE c1+c_ytd_payment <> sm",
];

#[cfg(test)]
mod tests {
    use super::*;
    use crate::embedded_sql::{
        plan::{PhysicalPlan, prepare},
        tpcc::schema::TPCC_TABLES,
    };

    fn config() -> Config {
        let mut config = Config::default();
        config.max_sql_bytes.0 = 2 * 1024 * 1024;
        config
    }

    #[test]
    fn frozen_queries_bind_to_exact_complete_inventory() {
        let snapshot = CatalogSnapshot::for_test_with_sequential_table_versions(
            &TPCC_TABLES.iter().collect::<Vec<_>>(),
        );
        for (index, sql) in CHECK_SQL.iter().enumerate() {
            let mut template = prepare(sql, &config()).unwrap();
            let expected_id = CheckPlanId::ALL[index];
            let PhysicalPlan::UnboundTpccCheck(candidate) = template.plan else {
                panic!("expected unbound TPCC check")
            };
            assert_eq!(candidate.id(), expected_id);
            assert!(candidate.descriptor().validate());
            assert_eq!(template.parameters, expected_id.descriptor().parameters);
            assert_eq!(template.result, expected_id.descriptor().result);

            template.bind_catalog(snapshot.clone()).unwrap();
            let PhysicalPlan::TpccCheck(plan) = template.plan else {
                panic!("expected catalog-bound TPCC check")
            };
            assert_eq!(plan.id(), expected_id);
            assert_eq!(plan.descriptor(), expected_id.descriptor());
        }
    }

    #[test]
    fn case_backticks_and_optional_as_normalize_to_the_same_ast() {
        let normalized = "SELECT SUM(`d_ytd`) - MAX(`w_ytd`) AS `diff` FROM `district`, `warehouse` WHERE `d_w_id` = `w_id` AND `w_id` = ? GROUP BY `d_w_id`";
        let template = prepare(normalized, &config()).unwrap();
        assert!(matches!(
            template.plan,
            PhysicalPlan::UnboundTpccCheck(CheckCandidate {
                id: CheckPlanId::TpccCheck01
            })
        ));
    }

    #[test]
    fn every_semantic_near_miss_is_rejected_before_a_plan_exists() {
        let near_misses = [
            CHECK_SQL[0].replace("max(w_ytd)", "min(w_ytd)"),
            CHECK_SQL[1].replace(
                "POWER((d_next_o_id -1 - mo), 2)",
                "POWER((d_next_o_id -1 - mo), 3)",
            ),
            CHECK_SQL[2].replace("group by no_d_id", "group by no_w_id"),
            format!("{} LIMIT 1", CHECK_SQL[3]),
            CHECK_SQL[4].replace("LEFT JOIN", "JOIN"),
            CHECK_SQL[5].replace(
                "ORDER by ol_w_id, ol_d_id, ol_o_id",
                "ORDER by ol_d_id, ol_w_id, ol_o_id",
            ),
            CHECK_SQL[6].replace("ol_delivery_d IS NULL", "ol_delivery_d IS NOT NULL"),
            CHECK_SQL[7].replace("w_ytd<>sm", "w_ytd=sm"),
            CHECK_SQL[8].replace("d_w_id=h_w_id", "d_w_id<>h_w_id"),
            CHECK_SQL[9].replace("c1<>sm-smh", "c1=sm-smh"),
            CHECK_SQL[10].replace("2100", "2101"),
            CHECK_SQL[11].replace("c1+c_ytd_payment", "c1-c_ytd_payment"),
        ];
        for sql in near_misses {
            let error = prepare(&sql, &config()).unwrap_err();
            assert_eq!(error.class(), ErrorClass::UnsupportedStatement);
        }
    }

    #[test]
    fn catalog_binding_requires_every_exact_dependency() {
        let mut template = prepare(CHECK_SQL[9], &config()).unwrap();
        let partial = CatalogSnapshot::for_test_with_tables(&[
            table_schema("customer").unwrap(),
            table_schema("orders").unwrap(),
            table_schema("order_line").unwrap(),
        ]);
        assert!(matches!(
            template.bind_catalog(partial).unwrap_err(),
            Error::Catalog {
                kind: CatalogErrorKind::MissingRecord
            }
        ));
    }

    #[test]
    fn inventory_uses_only_the_frozen_warehouse_parameter_range() {
        assert_eq!(MAX_TPCC_WAREHOUSE_ID, 100);
        for id in CheckPlanId::ALL {
            assert!(id.descriptor().validate());
            assert!(id.descriptor().parameters.iter().all(|parameter| {
                parameter.kind == ParameterKind::TpccWarehouseId
                    && !parameter.nullable
                    && parameter.max_bytes == 3
            }));
        }
    }
}
