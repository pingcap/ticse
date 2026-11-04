// Copyright 2025 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{
    convert::TryFrom,
    ops::{BitAnd, BitOr, Not},
};

use codec::number::NumberDecoder;
use tidb_query_datatype::{FieldTypeAccessor, FieldTypeTp};
use tipb::ColumnInfo;

use super::TableMeta;
use crate::table::columnar::{is_unsigned, is_version_column};

#[derive(Debug, Default, Copy, Clone)]
pub enum FilterType {
    #[default]
    Unsupported = 0,

    // logical
    Not = 1,
    Or,
    And,
    // compare
    Equal,
    NotEqual,
    Greater,
    GreaterEqual,
    Less,
    LessEqual,

    In,
    NotIn,
    Like,
    NotLike,
    IsNull,
}

impl FilterType {
    fn new_from_sig(sig: tipb::ScalarFuncSig) -> Self {
        match sig {
            tipb::ScalarFuncSig::LtInt => FilterType::Less,
            tipb::ScalarFuncSig::LtReal => FilterType::Less,
            tipb::ScalarFuncSig::LtString => FilterType::Less,
            tipb::ScalarFuncSig::LtDecimal => FilterType::Less,
            tipb::ScalarFuncSig::LtTime => FilterType::Less,
            tipb::ScalarFuncSig::LtDuration => FilterType::Less,
            tipb::ScalarFuncSig::LtJson => FilterType::Less,

            tipb::ScalarFuncSig::LeInt => FilterType::LessEqual,
            tipb::ScalarFuncSig::LeReal => FilterType::LessEqual,
            tipb::ScalarFuncSig::LeString => FilterType::LessEqual,
            tipb::ScalarFuncSig::LeDecimal => FilterType::LessEqual,
            tipb::ScalarFuncSig::LeTime => FilterType::LessEqual,
            tipb::ScalarFuncSig::LeDuration => FilterType::LessEqual,
            tipb::ScalarFuncSig::LeJson => FilterType::LessEqual,

            tipb::ScalarFuncSig::GtInt => FilterType::Greater,
            tipb::ScalarFuncSig::GtReal => FilterType::Greater,
            tipb::ScalarFuncSig::GtString => FilterType::Greater,
            tipb::ScalarFuncSig::GtDecimal => FilterType::Greater,
            tipb::ScalarFuncSig::GtTime => FilterType::Greater,
            tipb::ScalarFuncSig::GtDuration => FilterType::Greater,
            tipb::ScalarFuncSig::GtJson => FilterType::Greater,

            tipb::ScalarFuncSig::GeInt => FilterType::GreaterEqual,
            tipb::ScalarFuncSig::GeReal => FilterType::GreaterEqual,
            tipb::ScalarFuncSig::GeString => FilterType::GreaterEqual,
            tipb::ScalarFuncSig::GeDecimal => FilterType::GreaterEqual,
            tipb::ScalarFuncSig::GeTime => FilterType::GreaterEqual,
            tipb::ScalarFuncSig::GeDuration => FilterType::GreaterEqual,
            tipb::ScalarFuncSig::GeJson => FilterType::GreaterEqual,

            tipb::ScalarFuncSig::EqInt => FilterType::Equal,
            tipb::ScalarFuncSig::EqReal => FilterType::Equal,
            tipb::ScalarFuncSig::EqString => FilterType::Equal,
            tipb::ScalarFuncSig::EqDecimal => FilterType::Equal,
            tipb::ScalarFuncSig::EqTime => FilterType::Equal,
            tipb::ScalarFuncSig::EqDuration => FilterType::Equal,
            tipb::ScalarFuncSig::EqJson => FilterType::Equal,

            tipb::ScalarFuncSig::NeInt => FilterType::NotEqual,
            tipb::ScalarFuncSig::NeReal => FilterType::NotEqual,
            tipb::ScalarFuncSig::NeString => FilterType::NotEqual,
            tipb::ScalarFuncSig::NeDecimal => FilterType::NotEqual,
            tipb::ScalarFuncSig::NeTime => FilterType::NotEqual,
            tipb::ScalarFuncSig::NeDuration => FilterType::NotEqual,
            tipb::ScalarFuncSig::NeJson => FilterType::NotEqual,

            tipb::ScalarFuncSig::LogicalAnd => FilterType::And,
            tipb::ScalarFuncSig::LogicalOr => FilterType::Or,

            tipb::ScalarFuncSig::UnaryNotDecimal => FilterType::Not,
            tipb::ScalarFuncSig::UnaryNotInt => FilterType::Not,
            tipb::ScalarFuncSig::UnaryNotReal => FilterType::Not,

            tipb::ScalarFuncSig::DecimalIsNull => FilterType::IsNull,
            tipb::ScalarFuncSig::DurationIsNull => FilterType::IsNull,
            tipb::ScalarFuncSig::RealIsNull => FilterType::IsNull,
            tipb::ScalarFuncSig::StringIsNull => FilterType::IsNull,
            tipb::ScalarFuncSig::TimeIsNull => FilterType::IsNull,
            tipb::ScalarFuncSig::IntIsNull => FilterType::IsNull,
            tipb::ScalarFuncSig::JsonIsNull => FilterType::IsNull,

            tipb::ScalarFuncSig::InInt => FilterType::In,
            tipb::ScalarFuncSig::InReal => FilterType::In,
            tipb::ScalarFuncSig::InString => FilterType::In,
            tipb::ScalarFuncSig::InDecimal => FilterType::In,
            tipb::ScalarFuncSig::InTime => FilterType::In,
            tipb::ScalarFuncSig::InDuration => FilterType::In,

            _ => FilterType::Unsupported,
        }
    }
}

// This is a pre-check for filter support type.
fn is_filter_support_type(field_type: FieldTypeTp) -> bool {
    match field_type {
        FieldTypeTp::Tiny
        | FieldTypeTp::Short
        | FieldTypeTp::Long
        | FieldTypeTp::LongLong
        | FieldTypeTp::Int24
        | FieldTypeTp::Year => true,
        // For these date-like types, they store UTC time and ignore time_zone
        FieldTypeTp::NewDate
        | FieldTypeTp::Date
        | FieldTypeTp::Duration
        | FieldTypeTp::DateTime
        | FieldTypeTp::Timestamp => true,
        // For these types, should take collation into consideration. Disable them.
        FieldTypeTp::VarChar
        | FieldTypeTp::Json
        | FieldTypeTp::TinyBlob
        | FieldTypeTp::MediumBlob
        | FieldTypeTp::LongBlob
        | FieldTypeTp::Blob
        | FieldTypeTp::VarString
        | FieldTypeTp::String => false,
        // Unknown.
        FieldTypeTp::TiDbVectorFloat32
        | FieldTypeTp::Unspecified
        | FieldTypeTp::NewDecimal
        | FieldTypeTp::Float
        | FieldTypeTp::Double
        | FieldTypeTp::Null
        | FieldTypeTp::Bit
        | FieldTypeTp::Enum
        | FieldTypeTp::Set
        | FieldTypeTp::Geometry => false,
    }
}

#[derive(Debug, Default, Clone)]
struct ParseCtx {
    columns: Vec<ColumnInfo>,
    // TODO: timezone info
}

#[derive(PartialEq)]
enum OperandType {
    Unknown = 0,
    Column,
    Literal,
}

fn parse_compare_expr(
    expr: &tipb::Expr,
    filter_type: FilterType,
    ctx: &ParseCtx,
) -> FilterOperator {
    if expr.get_children().len() != 2 && !matches!(filter_type, FilterType::In | FilterType::NotIn)
    {
        return FilterOperator::default();
    }
    let mut left_type = OperandType::Unknown;
    let mut right_type = OperandType::Unknown;
    // Only support `column` `op` `literal`, and `column` in (literal1, literal2,
    // ...) now.
    let is_timestamp_column = expr.get_children().iter().any(|child| {
        is_column_expr(child) && child.get_field_type().tp() == FieldTypeTp::Timestamp
    });
    let is_unsigned_column = expr.get_children().iter().any(|child| {
        if !is_column_expr(child) {
            return false;
        }
        get_column_info(child, ctx).is_some_and(is_unsigned)
    });
    let mut col_id = None;
    let mut values = vec![];
    let children_size = expr.get_children().len();
    for (i, child) in expr.get_children().iter().enumerate() {
        if is_column_expr(child) {
            let tp = child.get_field_type().tp();
            if !is_filter_support_type(tp) {
                return FilterOperator::default();
            }
            // Only support `column` in/not in (literal1, literal2, ...) now.
            if i != 0 && children_size != 2 {
                return FilterOperator::default();
            }
            let Some(column) = get_column_info(child, ctx) else {
                return FilterOperator::default();
            };
            col_id = Some(column.get_column_id());
            if i == 0 {
                left_type = OperandType::Column;
            } else if i == 1 {
                right_type = OperandType::Column;
            }
        } else if is_not_null_literal_expr(child) {
            // Min-max comparisons use the column's signedness. A signed negative
            // literal would become a large unsigned value, so retain the packs.
            if is_unsigned_column && child.get_tp() == tipb::ExprType::Int64 {
                let Ok(value) = child.get_val().read_i64() else {
                    return FilterOperator::default();
                };
                if value < 0 {
                    return FilterOperator::default();
                }
            }
            if let Some(val) = decode_literal_value(child) {
                if i == 0 {
                    left_type = OperandType::Literal;
                } else if i == 1 {
                    right_type = OperandType::Literal;
                }
                if is_timestamp_column {
                    let literal_type = child.get_field_type().tp();
                    if literal_type != FieldTypeTp::Timestamp
                        && literal_type != FieldTypeTp::DateTime
                    {
                        return FilterOperator::default();
                    }
                    // TODO: convert with timezone
                }
                values.push(val);
            } else {
                // Dropping an undecodable IN member could incorrectly prune a pack.
                return FilterOperator::default();
            }
        } else {
            return FilterOperator::default();
        }
    }
    if col_id.is_none() {
        return FilterOperator::default();
    }

    let is_normal_cmp = left_type == OperandType::Column && right_type == OperandType::Literal;
    let is_inverse_cmp = left_type == OperandType::Literal && right_type == OperandType::Column;
    if !is_normal_cmp && !is_inverse_cmp {
        return FilterOperator::default();
    }

    // Adjust the filter type by the direction of operands
    let mut filter_type_with_direction = filter_type;
    if is_inverse_cmp {
        match filter_type {
            FilterType::Greater => {
                filter_type_with_direction = FilterType::Less;
            }
            FilterType::GreaterEqual => {
                filter_type_with_direction = FilterType::LessEqual;
            }
            FilterType::Less => {
                filter_type_with_direction = FilterType::Greater;
            }
            FilterType::LessEqual => {
                filter_type_with_direction = FilterType::GreaterEqual;
            }
            _ => {}
        }
    }
    let compare = CompareOperator::new(col_id.unwrap(), values);
    FilterOperator::new_compare(filter_type_with_direction, compare)
}

fn parse_ti_expr(expr: &tipb::Expr, ctx: &ParseCtx) -> FilterOperator {
    assert!(is_function_expr(expr));
    let op_unsupported = FilterOperator::default();
    if is_agg_function_expr(expr) {
        return op_unsupported;
    }
    let filter_type = FilterType::new_from_sig(expr.get_sig());
    match filter_type {
        // Not/And/Or only support when the child is FunctionExpr, thus expr like `a and null` can
        // not do filter here. If later we want to support Not/And/Or do filter not only
        // FunctionExpr but also ColumnExpr and Literal, we must take a special
        // consideration about null value, due to we just ignore the null value in other filter(such
        // as equal, greater, etc.) Therefore, null value may bring some extra correctness
        // problem if we expand Not/And/Or filtering areas.
        FilterType::Not => {
            if expr.get_children().len() != 1 {
                return op_unsupported;
            }
            let child = &expr.get_children()[0];
            if !is_function_expr(child) {
                return op_unsupported;
            }
            FilterOperator::new(FilterType::Not, vec![parse_ti_expr(child, ctx)])
        }
        FilterType::And | FilterType::Or => {
            FilterOperator::new(filter_type, parse_children(expr, ctx))
        }
        FilterType::Equal
        | FilterType::NotEqual
        | FilterType::Greater
        | FilterType::GreaterEqual
        | FilterType::Less
        | FilterType::LessEqual
        | FilterType::In
        | FilterType::NotIn => parse_compare_expr(expr, filter_type, ctx),
        FilterType::IsNull => {
            // for IsNULL filter, we only support do filter when the child is ColumnExpr.
            // That is, we only do filter when the statement likes `where a is null`, but
            // not `where (a > 1) is null` because in other filter
            // calculation(like Equal/Less/LessEqual/Greater/GreateEqual/NotEqual), we just
            // make filter ignoring the null value. Therefore, if we support
            // IsNull with sub expr, there could be correctness problem.
            // For example, we have a table t(a int, b int), and the data is: (1, 2), (0,
            // null), (null, 1) and then we execute `select * from t where (a >
            // 1) is null`, we want to get (null, 1) but in RSResult (a > 1), we
            // will get the result RSResult::None, and then we think the result is the empty
            // set.
            if expr.get_children().len() != 1 {
                return op_unsupported;
            }
            let child = &expr.get_children()[0];
            if !is_column_expr(child) {
                return op_unsupported;
            }
            if !is_filter_support_type(child.get_field_type().tp()) {
                return op_unsupported;
            }
            let Some(column) = get_column_info(child, ctx) else {
                return op_unsupported;
            };
            let compare = CompareOperator::new(column.get_column_id(), vec![]);
            FilterOperator::new_compare(FilterType::IsNull, compare)
        }
        FilterType::Like | FilterType::NotLike | FilterType::Unsupported => op_unsupported,
    }
}

fn parse_children(expr: &tipb::Expr, ctx: &ParseCtx) -> Vec<FilterOperator> {
    expr.get_children()
        .iter()
        .map(|child| {
            if is_function_expr(child) {
                parse_ti_expr(child, ctx)
            } else {
                FilterOperator::default()
            }
        })
        .collect()
}

fn is_column_expr(expr: &tipb::Expr) -> bool {
    matches!(expr.get_tp(), tipb::ExprType::ColumnRef)
}

fn is_function_expr(expr: &tipb::Expr) -> bool {
    is_scalar_function_expr(expr) || is_agg_function_expr(expr) || is_window_function_expr(expr)
}

fn is_scalar_function_expr(expr: &tipb::Expr) -> bool {
    matches!(expr.get_tp(), tipb::ExprType::ScalarFunc)
}

fn is_agg_function_expr(expr: &tipb::Expr) -> bool {
    matches!(
        expr.get_tp(),
        tipb::ExprType::Count
            | tipb::ExprType::Sum
            | tipb::ExprType::Avg
            | tipb::ExprType::Min
            | tipb::ExprType::Max
            | tipb::ExprType::First
            | tipb::ExprType::GroupConcat
            | tipb::ExprType::AggBitAnd
            | tipb::ExprType::AggBitOr
            | tipb::ExprType::AggBitXor
            | tipb::ExprType::Std
            | tipb::ExprType::Stddev
            | tipb::ExprType::StddevPop
            | tipb::ExprType::StddevSamp
            | tipb::ExprType::VarPop
            | tipb::ExprType::VarSamp
            | tipb::ExprType::Variance
            | tipb::ExprType::JsonArrayAgg
            | tipb::ExprType::JsonObjectAgg
            | tipb::ExprType::ApproxCountDistinct
    )
}

fn is_window_function_expr(expr: &tipb::Expr) -> bool {
    matches!(
        expr.get_tp(),
        tipb::ExprType::RowNumber
            | tipb::ExprType::Rank
            | tipb::ExprType::DenseRank
            | tipb::ExprType::Lead
            | tipb::ExprType::Lag
            | tipb::ExprType::FirstValue
            | tipb::ExprType::LastValue
    )
}

fn is_not_null_literal_expr(expr: &tipb::Expr) -> bool {
    matches!(
        expr.get_tp(),
        tipb::ExprType::Int64
            | tipb::ExprType::Uint64
            | tipb::ExprType::Float32
            | tipb::ExprType::Float64
            | tipb::ExprType::String
            | tipb::ExprType::Bytes
            | tipb::ExprType::MysqlBit
            | tipb::ExprType::MysqlDecimal
            | tipb::ExprType::MysqlDuration
            | tipb::ExprType::MysqlEnum
            | tipb::ExprType::MysqlHex
            | tipb::ExprType::MysqlSet
            | tipb::ExprType::MysqlTime
            | tipb::ExprType::MysqlJson
            | tipb::ExprType::ValueList
            | tipb::ExprType::TiDbVectorFloat32
    )
}

// ColumnRef offsets come from the request, not a validated schema index.
fn get_column_info<'a>(expr: &tipb::Expr, ctx: &'a ParseCtx) -> Option<&'a ColumnInfo> {
    let col_offset = usize::try_from(expr.get_val().read_i64().ok()?).ok()?;
    ctx.columns.get(col_offset)
}

fn decode_literal_value(expr: &tipb::Expr) -> Option<Vec<u8>> {
    let mut val = expr.get_val();
    let res = match expr.get_tp() {
        tipb::ExprType::Int64 => val.read_i64().ok()?.to_le_bytes().to_vec(),
        tipb::ExprType::Uint64 => val.read_u64().ok()?.to_le_bytes().to_vec(),
        tipb::ExprType::Float32 => (val.read_f64().ok()?).to_le_bytes().to_vec(),
        tipb::ExprType::Float64 => val.read_f64().ok()?.to_le_bytes().to_vec(),
        tipb::ExprType::MysqlTime => val.read_u64().ok()?.to_le_bytes().to_vec(),
        tipb::ExprType::MysqlDuration => val.read_i64().ok()?.to_le_bytes().to_vec(),
        // String columns are unsupported. Raw strings cannot safely be compared
        // against the fixed-width numeric/temporal min-max values either.
        _ => return None,
    };
    Some(res)
}

#[derive(Debug, Default, Clone)]
pub struct FilterOperator {
    op: FilterType,
    children: Vec<FilterOperator>,
    compare: Option<CompareOperator>,
}

#[derive(Debug, Default, Clone)]
pub struct CompareOperator {
    col_id: i64,
    values: Vec<Vec<u8>>,
}

impl CompareOperator {
    fn new(col_id: i64, values: Vec<Vec<u8>>) -> Self {
        CompareOperator { col_id, values }
    }
}

#[derive(PartialEq, Debug)]
pub enum FilterOpResult {
    Unknown,
    Some,
    None,
}

impl BitAnd for FilterOpResult {
    type Output = Self;

    fn bitand(self, rhs: Self) -> Self::Output {
        if self == FilterOpResult::None || rhs == FilterOpResult::None {
            FilterOpResult::None
        } else {
            FilterOpResult::Some
        }
    }
}

impl BitOr for FilterOpResult {
    type Output = Self;

    fn bitor(self, rhs: Self) -> Self::Output {
        if self == FilterOpResult::None && rhs == FilterOpResult::None {
            FilterOpResult::None
        } else {
            FilterOpResult::Some
        }
    }
}

impl Not for FilterOpResult {
    type Output = Self;

    fn not(self) -> Self::Output {
        match self {
            FilterOpResult::None => FilterOpResult::Some,
            FilterOpResult::Some => FilterOpResult::None,
            FilterOpResult::Unknown => FilterOpResult::Unknown,
        }
    }
}

pub type FilterOpResults = Vec<FilterOpResult>;

impl FilterOperator {
    pub fn new(op: FilterType, children: Vec<FilterOperator>) -> Self {
        FilterOperator {
            op,
            children,
            compare: None,
        }
    }

    pub fn new_compare(op: FilterType, compare: CompareOperator) -> Self {
        FilterOperator {
            op,
            children: vec![],
            compare: Some(compare),
        }
    }

    pub(crate) fn rough_check(&self, table_meta: &TableMeta) -> FilterOpResults {
        let pack_num = table_meta.handle_column.pack_offsets.num_packs();
        let mut res = Vec::with_capacity(pack_num);
        for pack_idx in 0..pack_num {
            res.push(self.rough_check_pack(pack_idx, table_meta));
        }
        res
    }

    pub(crate) fn rough_check_pack(
        &self,
        pack_idx: usize,
        table_meta: &TableMeta,
    ) -> FilterOpResult {
        match self.op {
            FilterType::And => self.handle_logical_and(pack_idx, table_meta),
            FilterType::Or => self.handle_logical_or(pack_idx, table_meta),
            FilterType::Not => self.handle_logical_not(pack_idx, table_meta),
            FilterType::Equal
            | FilterType::NotEqual
            | FilterType::Less
            | FilterType::LessEqual
            | FilterType::Greater
            | FilterType::GreaterEqual
            | FilterType::In
            | FilterType::NotIn
            | FilterType::IsNull => self.handle_comparison(pack_idx, table_meta),
            _ => FilterOpResult::Unknown,
        }
    }

    #[inline]
    fn handle_logical_and(&self, pack_idx: usize, table_meta: &TableMeta) -> FilterOpResult {
        self.children
            .iter()
            .fold(FilterOpResult::Some, |res, child| {
                res & child.rough_check_pack(pack_idx, table_meta)
            })
    }

    #[inline]
    fn handle_logical_or(&self, pack_idx: usize, table_meta: &TableMeta) -> FilterOpResult {
        self.children
            .iter()
            .fold(FilterOpResult::None, |res, child| {
                res | child.rough_check_pack(pack_idx, table_meta)
            })
    }

    #[inline]
    fn handle_logical_not(&self, pack_idx: usize, table_meta: &TableMeta) -> FilterOpResult {
        let new_op = self.children[0].transform_not_op();
        new_op.rough_check_pack(pack_idx, table_meta)
    }

    fn transform_not_op(&self) -> FilterOperator {
        match self.op {
            FilterType::And => FilterOperator::new(
                FilterType::Or,
                self.children
                    .iter()
                    .map(|child| child.transform_not_op())
                    .collect(),
            ),
            FilterType::Or => FilterOperator::new(
                FilterType::And,
                self.children
                    .iter()
                    .map(|child| child.transform_not_op())
                    .collect(),
            ),
            FilterType::Not => FilterOperator::new(
                self.children[0].op,
                self.children[0]
                    .children
                    .iter()
                    .map(|child| child.transform_not_op())
                    .collect(),
            ),
            FilterType::Equal => FilterOperator::new_compare(
                FilterType::NotEqual,
                self.compare.as_ref().unwrap().clone(),
            ),
            FilterType::NotEqual => FilterOperator::new_compare(
                FilterType::Equal,
                self.compare.as_ref().unwrap().clone(),
            ),
            FilterType::Less => FilterOperator::new_compare(
                FilterType::GreaterEqual,
                self.compare.as_ref().unwrap().clone(),
            ),
            FilterType::LessEqual => FilterOperator::new_compare(
                FilterType::Greater,
                self.compare.as_ref().unwrap().clone(),
            ),
            FilterType::Greater => FilterOperator::new_compare(
                FilterType::LessEqual,
                self.compare.as_ref().unwrap().clone(),
            ),
            FilterType::GreaterEqual => FilterOperator::new_compare(
                FilterType::Less,
                self.compare.as_ref().unwrap().clone(),
            ),
            FilterType::In => FilterOperator::new_compare(
                FilterType::NotIn,
                self.compare.as_ref().unwrap().clone(),
            ),
            FilterType::NotIn => {
                FilterOperator::new_compare(FilterType::In, self.compare.as_ref().unwrap().clone())
            }
            FilterType::Like => FilterOperator::new_compare(
                FilterType::NotLike,
                self.compare.as_ref().unwrap().clone(),
            ),
            FilterType::NotLike => FilterOperator::new_compare(
                FilterType::Like,
                self.compare.as_ref().unwrap().clone(),
            ),
            _ => FilterOperator::default(),
        }
    }

    fn handle_comparison(&self, pack_idx: usize, table_meta: &TableMeta) -> FilterOpResult {
        let compare = self
            .compare
            .as_ref()
            .expect("operator must have compare data");
        let col_meta = if is_version_column(compare.col_id) {
            &table_meta.version_column
        } else {
            let Some(col_meta) = table_meta.columns.get(&(compare.col_id as i32)) else {
                // If the column is not exists in the table, we treat it as no min-max index.
                return FilterOpResult::Some;
            };
            col_meta
        };

        if let Some(min_max) = &col_meta.min_max {
            let result = match self.op {
                FilterType::Equal => min_max.check_equal(
                    pack_idx,
                    &compare.values[0],
                    col_meta.col_info.tp(),
                    is_unsigned(&col_meta.col_info),
                ),
                FilterType::NotEqual => min_max.check_not_equal(
                    pack_idx,
                    &compare.values[0],
                    col_meta.col_info.tp(),
                    is_unsigned(&col_meta.col_info),
                ),
                FilterType::Less => min_max.check_less(
                    pack_idx,
                    &compare.values[0],
                    col_meta.col_info.tp(),
                    is_unsigned(&col_meta.col_info),
                ),
                FilterType::LessEqual => min_max.check_less_equal(
                    pack_idx,
                    &compare.values[0],
                    col_meta.col_info.tp(),
                    is_unsigned(&col_meta.col_info),
                ),
                FilterType::Greater => min_max.check_greater(
                    pack_idx,
                    &compare.values[0],
                    col_meta.col_info.tp(),
                    is_unsigned(&col_meta.col_info),
                ),
                FilterType::GreaterEqual => min_max.check_greater_equal(
                    pack_idx,
                    &compare.values[0],
                    col_meta.col_info.tp(),
                    is_unsigned(&col_meta.col_info),
                ),
                FilterType::In => min_max.check_in(
                    pack_idx,
                    &compare.values,
                    col_meta.col_info.tp(),
                    is_unsigned(&col_meta.col_info),
                ),
                FilterType::NotIn => min_max.check_not_in(
                    pack_idx,
                    &compare.values,
                    col_meta.col_info.tp(),
                    is_unsigned(&col_meta.col_info),
                ),
                FilterType::IsNull => min_max.check_is_null(pack_idx),
                _ => unreachable!("Invalid filter type for comparison"),
            };

            if result {
                FilterOpResult::Some
            } else {
                FilterOpResult::None
            }
        } else {
            // load pack if has no min-max
            FilterOpResult::Some
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct TableScanCtx {
    table_scan: tipb::Executor,
    filter_conditions: Vec<tipb::Expr>,
}

impl TableScanCtx {
    pub fn new(table_scan: tipb::Executor, filter_conditions: Vec<tipb::Expr>) -> Self {
        TableScanCtx {
            table_scan,
            filter_conditions,
        }
    }

    pub fn is_empty_filter(&self) -> bool {
        self.filter_conditions.is_empty()
            && self
                .table_scan
                .get_tbl_scan()
                .get_pushed_down_filter_conditions()
                .is_empty()
            && self
                .table_scan
                .get_partition_table_scan()
                .get_pushed_down_filter_conditions()
                .is_empty()
    }

    pub fn to_filter_operator(&self) -> FilterOperator {
        let is_partition_scan = self.table_scan.get_tp() == tipb::ExecType::TypePartitionTableScan;
        let columns = if is_partition_scan {
            self.table_scan.get_partition_table_scan().get_columns()
        } else {
            self.table_scan.get_tbl_scan().get_columns()
        };
        let ctx = ParseCtx {
            columns: columns.to_vec(),
        };
        let mut children = vec![];
        for expr in &self.filter_conditions {
            if is_function_expr(expr) {
                children.push(parse_ti_expr(expr, &ctx));
            }
        }
        let pushed_down_filter_conditions = if is_partition_scan {
            self.table_scan
                .get_partition_table_scan()
                .get_pushed_down_filter_conditions()
        } else {
            self.table_scan
                .get_tbl_scan()
                .get_pushed_down_filter_conditions()
        };
        for expr in pushed_down_filter_conditions {
            if is_function_expr(expr) {
                children.push(parse_ti_expr(expr, &ctx));
            }
        }
        // TODO: handle ann_query
        if children.is_empty() {
            return FilterOperator::default();
        }
        debug!("to_filter_operator children: {:?}", children);
        FilterOperator::new(FilterType::And, children)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use codec::number::NumberEncoder;
    use tidb_query_datatype::FieldTypeFlag;
    use tipb::{Expr, ExprType, ScalarFuncSig};

    use super::*;
    use crate::table::columnar::{
        ColumnBuffer, ColumnMeta, HandleIndex, new_int_handle_column_info, new_version_column_info,
    };

    fn encode_i64(value: i64) -> Vec<u8> {
        let mut bytes = vec![];
        bytes.write_i64(value).unwrap();
        bytes
    }

    fn column_info(unsigned: bool) -> ColumnInfo {
        let mut column = ColumnInfo::default();
        column.set_column_id(42);
        column.as_mut_accessor().set_tp(FieldTypeTp::LongLong);
        if unsigned {
            column.as_mut_accessor().set_flag(FieldTypeFlag::UNSIGNED);
        }
        column
    }

    fn column_expr(payload: Vec<u8>) -> Expr {
        let mut column = literal(ExprType::ColumnRef, payload);
        column
            .mut_field_type()
            .as_mut_accessor()
            .set_tp(FieldTypeTp::LongLong);
        column
    }

    fn literal(tp: ExprType, payload: Vec<u8>) -> Expr {
        let mut expr = Expr::default();
        expr.set_tp(tp);
        expr.set_val(payload);
        expr
    }

    fn function(sig: ScalarFuncSig, children: Vec<Expr>) -> Expr {
        let mut expr = Expr::default();
        expr.set_tp(ExprType::ScalarFunc);
        expr.set_sig(sig);
        expr.set_children(children.into());
        expr
    }

    fn parse_scan(expr: Expr, column: ColumnInfo) -> FilterOperator {
        let mut executor = tipb::Executor::default();
        executor.set_tp(tipb::ExecType::TypeTableScan);
        executor.mut_tbl_scan().mut_columns().push(column);
        executor
            .mut_tbl_scan()
            .mut_pushed_down_filter_conditions()
            .push(expr);
        TableScanCtx::new(executor, vec![]).to_filter_operator()
    }

    // One indexed pack with values [10, 20] and no NULLs. This makes accidental
    // pruning observable, including an IN list whose undecodable tail was skipped.
    fn indexed_table(column: ColumnInfo) -> TableMeta {
        let mut column_meta = ColumnMeta::new(column, true);
        let min_max = column_meta.min_max.as_mut().unwrap();
        min_max.push_value(&10_i64.to_le_bytes());
        min_max.push_value(&20_i64.to_le_bytes());
        min_max.push_has_null(false);
        min_max.push_has_value(true);
        let mut handle_column = ColumnMeta::new(new_int_handle_column_info(), false);
        handle_column.pack_offsets.push(16, 2);
        TableMeta {
            table_id: 1,
            size: 0,
            handle_index: HandleIndex {
                buf: ColumnBuffer::new(0, 8, false),
            },
            handle_column: Arc::new(handle_column),
            version_column: Arc::new(ColumnMeta::new(new_version_column_info(), false)),
            columns: std::iter::once((42, Arc::new(column_meta))).collect(),
            max_version: None,
            pack_mvcc_stats: None,
        }
    }

    fn assert_unsupported_scan(expr: Expr, column: &ColumnInfo, meta: &TableMeta) {
        let operator = parse_scan(expr, column.clone());
        assert!(matches!(operator.children[0].op, FilterType::Unsupported));
        assert_ne!(operator.rough_check_pack(0, meta), FilterOpResult::None);
    }

    #[test]
    fn test_invalid_column_references_keep_packs() {
        let column = column_info(false);
        let meta = indexed_table(column.clone());
        let mut payloads: Vec<_> = (0..8).map(|len| vec![0; len]).collect();
        for offset in [-1, i64::MIN, 1, i64::MAX] {
            payloads.push(encode_i64(offset));
        }
        for payload in payloads {
            let col = column_expr(payload);
            for expr in [
                function(
                    ScalarFuncSig::EqInt,
                    vec![col.clone(), literal(ExprType::Int64, encode_i64(100))],
                ),
                function(ScalarFuncSig::IntIsNull, vec![col]),
            ] {
                assert_unsupported_scan(expr, &column, &meta);
            }
        }
    }

    #[test]
    fn test_invalid_literals_disable_comparison_pruning() {
        for unsigned in [false, true] {
            let column = column_info(unsigned);
            let meta = indexed_table(column.clone());
            for tp in [
                ExprType::Int64,
                ExprType::Uint64,
                ExprType::Float32,
                ExprType::Float64,
                ExprType::MysqlTime,
                ExprType::MysqlDuration,
                ExprType::String,
                ExprType::Bytes,
                ExprType::MysqlDecimal,
            ] {
                for len in 0..8 {
                    let invalid = literal(tp, vec![0; len]);
                    let col = column_expr(encode_i64(0));
                    for expr in [
                        function(ScalarFuncSig::EqInt, vec![col.clone(), invalid.clone()]),
                        // Keeping only 100 would incorrectly discard the [10, 20] pack.
                        function(
                            ScalarFuncSig::InInt,
                            vec![col, literal(ExprType::Int64, encode_i64(100)), invalid],
                        ),
                    ] {
                        assert_unsupported_scan(expr, &column, &meta);
                    }
                }
            }
        }
    }

    #[test]
    fn test_valid_filters_preserve_pruning() {
        let column = column_info(false);
        let meta = indexed_table(column.clone());
        let col = column_expr(encode_i64(0));
        let outside = literal(ExprType::Int64, encode_i64(100));
        for (sig, children, expected) in [
            (
                ScalarFuncSig::EqInt,
                vec![col.clone(), outside.clone()],
                FilterOpResult::None,
            ),
            (
                ScalarFuncSig::LtInt,
                vec![outside.clone(), col.clone()],
                FilterOpResult::None,
            ),
            (
                ScalarFuncSig::IntIsNull,
                vec![col.clone()],
                FilterOpResult::None,
            ),
            (
                ScalarFuncSig::InInt,
                vec![col, outside, literal(ExprType::Int64, encode_i64(10))],
                FilterOpResult::Some,
            ),
        ] {
            let operator = parse_scan(function(sig, children), column.clone());
            assert_eq!(operator.rough_check_pack(0, &meta), expected);
        }
        let unsigned = column_info(true);
        assert_unsupported_scan(
            function(
                ScalarFuncSig::GtInt,
                vec![
                    column_expr(encode_i64(0)),
                    literal(ExprType::Int64, encode_i64(-1)),
                ],
            ),
            &unsigned,
            &indexed_table(unsigned.clone()),
        );
    }
}
