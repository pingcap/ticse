// Copyright 2025 PingCAP, Inc.

use std::ops::{BitAnd, BitOr, Not};

use codec::number::NumberDecoder;
use tidb_query_datatype::{FieldTypeAccessor, FieldTypeTp};
use tipb::ColumnInfo;

use super::TableMeta;
use crate::table::columnar::{
    is_unsigned,
    trim_minmax::{TrimMinMaxIndex, TrimPredicateClass, decode_u64_le, is_supported_temporal_type},
};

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
    // enable trim minmax for temporal types pack pruning
    enable_trim_minmax: bool,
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
            col_id = Some(get_column_id(child, ctx));
            if i == 0 {
                left_type = OperandType::Column;
            } else if i == 1 {
                right_type = OperandType::Column;
            }
        } else if is_not_null_literal_expr(child) {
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
        .with_enable_trim_minmax(ctx.enable_trim_minmax)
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
                .with_enable_trim_minmax(ctx.enable_trim_minmax)
        }
        FilterType::And | FilterType::Or => {
            FilterOperator::new(filter_type, parse_children(expr, ctx))
                .with_enable_trim_minmax(ctx.enable_trim_minmax)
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
            let compare = CompareOperator::new(get_column_id(child, ctx), vec![]);
            FilterOperator::new_compare(FilterType::IsNull, compare)
                .with_enable_trim_minmax(ctx.enable_trim_minmax)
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

fn get_column_id(expr: &tipb::Expr, ctx: &ParseCtx) -> i64 {
    let col_offset = expr.get_val().read_i64().unwrap() as usize;
    ctx.columns[col_offset].get_column_id()
}

fn decode_literal_value(expr: &tipb::Expr) -> Option<Vec<u8>> {
    let mut val = expr.get_val();
    let res = match expr.get_tp() {
        tipb::ExprType::Int64 => val.read_i64().unwrap().to_le_bytes().to_vec(),
        tipb::ExprType::Uint64 => val.read_u64().unwrap().to_le_bytes().to_vec(),
        tipb::ExprType::Float32 => (val.read_f64().unwrap()).to_le_bytes().to_vec(),
        tipb::ExprType::Float64 => val.read_f64().unwrap().to_le_bytes().to_vec(),
        tipb::ExprType::String | tipb::ExprType::Bytes => val.to_vec(),
        tipb::ExprType::MysqlTime => val.read_u64().unwrap().to_le_bytes().to_vec(),
        tipb::ExprType::MysqlDuration => val.read_i64().unwrap().to_le_bytes().to_vec(),
        _ => return None,
    };
    Some(res)
}

#[derive(Debug, Clone)]
pub struct FilterOperator {
    op: FilterType,
    children: Vec<FilterOperator>,
    compare: Option<CompareOperator>,
    enable_trim_minmax: bool,
}

impl Default for FilterOperator {
    fn default() -> Self {
        Self {
            op: FilterType::Unsupported,
            children: vec![],
            compare: None,
            enable_trim_minmax: false,
        }
    }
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
        let enable_trim_minmax = children
            .first()
            .map(|child| child.enable_trim_minmax)
            .unwrap_or(false);
        FilterOperator {
            op,
            children,
            compare: None,
            enable_trim_minmax,
        }
    }

    pub fn new_compare(op: FilterType, compare: CompareOperator) -> Self {
        FilterOperator {
            op,
            children: vec![],
            compare: Some(compare),
            enable_trim_minmax: false,
        }
    }

    pub fn with_enable_trim_minmax(mut self, enabled: bool) -> Self {
        self.enable_trim_minmax = enabled;
        self
    }

    fn trim_predicate_class(&self) -> Option<TrimPredicateClass> {
        match self.op {
            FilterType::Equal | FilterType::In => Some(TrimPredicateClass::EqualityOrInOrBounded),
            FilterType::Greater | FilterType::GreaterEqual => {
                Some(TrimPredicateClass::LowerBounded)
            }
            FilterType::Less | FilterType::LessEqual => Some(TrimPredicateClass::UpperBounded),
            _ => None,
        }
    }

    fn trim_check(
        &self,
        trim: &TrimMinMaxIndex,
        pack_idx: usize,
        field_type: FieldTypeTp,
        is_unsigned_col: bool,
        values: &[Vec<u8>],
    ) -> bool {
        match self.op {
            FilterType::Equal => {
                trim.check_equal(pack_idx, &values[0], field_type, is_unsigned_col)
            }
            FilterType::Less => trim.check_less(pack_idx, &values[0], field_type, is_unsigned_col),
            FilterType::LessEqual => {
                trim.check_less_equal(pack_idx, &values[0], field_type, is_unsigned_col)
            }
            FilterType::Greater => {
                trim.check_greater(pack_idx, &values[0], field_type, is_unsigned_col)
            }
            FilterType::GreaterEqual => {
                trim.check_greater_equal(pack_idx, &values[0], field_type, is_unsigned_col)
            }
            FilterType::In => trim.check_in(pack_idx, values, field_type, is_unsigned_col),
            _ => false,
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
        let mut op = match self.op {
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
        };
        op.enable_trim_minmax = self.enable_trim_minmax;
        op
    }

    fn handle_comparison(&self, pack_idx: usize, table_meta: &TableMeta) -> FilterOpResult {
        let compare = self
            .compare
            .as_ref()
            .expect("operator must have compare data");
        let Some(col_meta) = table_meta.columns.get(&(compare.col_id as i32)) else {
            // If the column does not exist in the table, we treat it as no min-max index.
            return FilterOpResult::Some;
        };

        let field_type = FieldTypeTp::from_i32(col_meta.col_info.get_tp()).unwrap();
        let is_unsigned_col = is_unsigned(&col_meta.col_info);

        if self.enable_trim_minmax
            && is_supported_temporal_type(field_type)
            && self.trim_predicate_class().is_some()
        {
            // try to prune by TrimMinMaxIndex
            if let Some(trim) = &col_meta.trim_min_max {
                let packed_values: Vec<u64> = compare
                    .values
                    .iter()
                    .filter_map(|v| decode_u64_le(v))
                    .collect();
                if packed_values.len() == compare.values.len() {
                    if let Some(predicate_class) = self.trim_predicate_class() {
                        if trim.is_trim_eligible_values(&packed_values) {
                            let raw = self.trim_check(
                                trim,
                                pack_idx,
                                field_type,
                                is_unsigned_col,
                                &compare.values,
                            );
                            if raw {
                                return FilterOpResult::Some;
                            }
                            if trim.apply_none_correction(pack_idx, predicate_class) {
                                return FilterOpResult::Some;
                            }
                            return FilterOpResult::None;
                        }
                    }
                }
            }
        }

        // try to prune by MinMaxIndex
        if let Some(min_max) = &col_meta.min_max {
            let result = match self.op {
                FilterType::Equal => min_max.check_equal(
                    pack_idx,
                    &compare.values[0],
                    col_meta.col_info.tp(),
                    is_unsigned_col,
                ),
                FilterType::NotEqual => min_max.check_not_equal(
                    pack_idx,
                    &compare.values[0],
                    col_meta.col_info.tp(),
                    is_unsigned_col,
                ),
                FilterType::Less => min_max.check_less(
                    pack_idx,
                    &compare.values[0],
                    col_meta.col_info.tp(),
                    is_unsigned_col,
                ),
                FilterType::LessEqual => min_max.check_less_equal(
                    pack_idx,
                    &compare.values[0],
                    col_meta.col_info.tp(),
                    is_unsigned_col,
                ),
                FilterType::Greater => min_max.check_greater(
                    pack_idx,
                    &compare.values[0],
                    col_meta.col_info.tp(),
                    is_unsigned_col,
                ),
                FilterType::GreaterEqual => min_max.check_greater_equal(
                    pack_idx,
                    &compare.values[0],
                    col_meta.col_info.tp(),
                    is_unsigned_col,
                ),
                FilterType::In => min_max.check_in(
                    pack_idx,
                    &compare.values,
                    col_meta.col_info.tp(),
                    is_unsigned_col,
                ),
                FilterType::NotIn => min_max.check_not_in(
                    pack_idx,
                    &compare.values,
                    col_meta.col_info.tp(),
                    is_unsigned_col,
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
            FilterOpResult::Some
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct TableScanCtx {
    table_scan: tipb::Executor,
    filter_conditions: Vec<tipb::Expr>,
    enable_trim_minmax: bool,
}

impl TableScanCtx {
    pub fn new(table_scan: tipb::Executor, filter_conditions: Vec<tipb::Expr>) -> Self {
        TableScanCtx {
            table_scan,
            filter_conditions,
            enable_trim_minmax: false,
        }
    }

    pub fn with_enable_trim_minmax(mut self, enabled: bool) -> Self {
        self.enable_trim_minmax = enabled;
        self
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
            enable_trim_minmax: self.enable_trim_minmax,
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
            .with_enable_trim_minmax(self.enable_trim_minmax)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use codec::number::NumberEncoder;
    use schema::schema::StorageClassSpec;
    use tidb_query_datatype::{
        FieldTypeAccessor, FieldTypeFlag, FieldTypeTp, codec::mysql::time::Time, expr::EvalContext,
    };
    use tipb::ColumnInfo;

    use super::*;
    use crate::table::{
        columnar::{
            Block, ColumnarFile, ColumnarFileBuilder, ColumnarMetaCache, ColumnarTableBuildOptions,
            ColumnarTableBuilder, MAX_COLUMNAR_LEVEL, new_int_handle_column_info,
            new_version_column_info,
        },
        file::{File, InMemFile},
        schema_file::{Schema, SchemaBuf},
    };

    const DT_COL_ID: i64 = 1;

    fn packed_datetime(s: &str) -> u64 {
        let mut ctx = EvalContext::default();
        Time::parse_datetime(&mut ctx, s, 0, false)
            .unwrap()
            .to_packed_u64(&mut ctx)
            .unwrap()
    }

    fn datetime_schema(table_id: i64) -> Schema {
        let mut col = ColumnInfo::new();
        col.set_column_id(DT_COL_ID);
        col.set_tp(FieldTypeTp::DateTime as i32);
        col.set_flag(FieldTypeFlag::NOT_NULL.bits() as i32);
        Schema::new(SchemaBuf::new(
            table_id,
            new_int_handle_column_info(),
            new_version_column_info(),
            vec![col],
            vec![],
            DT_COL_ID,
            vec![],
            vec![],
            StorageClassSpec::default(),
            None,
        ))
    }

    fn push_row(block: &mut Block, handle: i64, ts: u64) {
        block.handles.push_value(&handle.to_le_bytes());
        block.versions.push_version(100, false);
        block.columns[0].push_value(&ts.to_le_bytes());
    }

    /// Three packs (2 rows each) on L2:
    /// - pack0 clean: in-range only
    /// - pack1 high: in-range + far-future sentinel
    /// - pack2 low: far-past sentinel + in-range
    fn build_outlier_fixture() -> (Schema, Arc<TableMeta>, [u64; 8]) {
        let schema = datetime_schema(1);
        let clean_lo = packed_datetime("2020-01-01 00:00:00");
        let clean_hi = packed_datetime("2024-06-15 12:00:00");
        let mid = packed_datetime("2022-06-01 00:00:00");
        let high_outlier = packed_datetime("2100-01-01 00:00:00");
        let low_outlier = packed_datetime("1800-01-01 00:00:00");
        let low_in_range = packed_datetime("2021-03-01 00:00:00");
        let ge_const = packed_datetime("2023-01-01 00:00:00");
        let le_const = packed_datetime("2019-01-01 00:00:00");

        let mut block = Block::new(&schema);
        push_row(&mut block, 1, clean_lo);
        push_row(&mut block, 2, clean_hi);
        push_row(&mut block, 3, mid);
        push_row(&mut block, 4, high_outlier);
        push_row(&mut block, 5, low_outlier);
        push_row(&mut block, 6, low_in_range);

        let table_meta = build_l2_table_meta(40, &schema, &block, 2);
        let trim = table_meta
            .columns
            .get(&(DT_COL_ID as i32))
            .unwrap()
            .trim_min_max
            .as_ref()
            .expect("outlier packs must write trim trailer");
        assert!(trim.has_value(0));
        assert!(!trim.has_trimmed_high(0) && !trim.has_trimmed_low(0));
        assert!(trim.has_trimmed_high(1));
        assert!(trim.has_trimmed_low(2));

        (
            schema,
            table_meta,
            [
                clean_lo,
                clean_hi,
                mid,
                high_outlier,
                low_outlier,
                low_in_range,
                ge_const,
                le_const,
            ],
        )
    }

    fn build_clean_only_table_meta() -> (Schema, Arc<TableMeta>) {
        let schema = datetime_schema(2);
        let mut block = Block::new(&schema);
        push_row(&mut block, 1, packed_datetime("2020-01-01 00:00:00"));
        push_row(&mut block, 2, packed_datetime("2024-06-15 12:00:00"));
        let table_meta = build_table_meta(41, &schema, &block, 2, MAX_COLUMNAR_LEVEL as u32);
        assert!(
            table_meta
                .columns
                .get(&(DT_COL_ID as i32))
                .unwrap()
                .trim_min_max
                .is_none(),
            "clean-only packs should skip trim trailer"
        );
        (schema, table_meta)
    }

    fn build_outliers_only_table_meta() -> (Schema, Arc<TableMeta>, u64, u64) {
        let schema = datetime_schema(3);
        let low_outlier = packed_datetime("1800-01-01 00:00:00");
        let high_outlier = packed_datetime("2100-01-01 00:00:00");
        let mut block = Block::new(&schema);
        push_row(&mut block, 1, low_outlier);
        push_row(&mut block, 2, high_outlier);
        let table_meta = build_table_meta(42, &schema, &block, 2, MAX_COLUMNAR_LEVEL as u32);
        let trim = table_meta
            .columns
            .get(&(DT_COL_ID as i32))
            .unwrap()
            .trim_min_max
            .as_ref()
            .expect("outliers-only pack must write trim trailer");
        assert!(!trim.has_value(0));
        assert!(trim.has_trimmed_low(0));
        assert!(trim.has_trimmed_high(0));
        (schema, table_meta, low_outlier, high_outlier)
    }

    fn build_table_meta(
        file_id: u64,
        schema: &Schema,
        block: &Block,
        pack_max_row_count: usize,
        level: u32,
    ) -> Arc<TableMeta> {
        let mut file_builder = ColumnarFileBuilder::new(file_id, Some(100.into()), None);
        let mut opts = ColumnarTableBuildOptions::default();
        opts.pack_max_row_count = pack_max_row_count;
        opts.pack_max_size = 1024 * 1024;
        let mut table_builder =
            ColumnarTableBuilder::new(schema.clone(), opts, None, file_id, level);
        let mut offset = 0;
        while offset < block.length() {
            let next_offset = table_builder.append_block(block, offset);
            assert!(next_offset > offset);
            offset = next_offset;
        }
        file_builder.add_table(table_builder);
        let (file_data, _) = file_builder.build();
        let file: Arc<dyn File> = Arc::new(InMemFile::new(file_id, file_data.into()));
        let columnar_file = ColumnarFile::open(file, None, ColumnarMetaCache::default()).unwrap();
        columnar_file.get_table(schema.table_id)
    }

    fn build_l2_table_meta(
        file_id: u64,
        schema: &Schema,
        block: &Block,
        pack_max_row_count: usize,
    ) -> Arc<TableMeta> {
        build_table_meta(
            file_id,
            schema,
            block,
            pack_max_row_count,
            MAX_COLUMNAR_LEVEL as u32,
        )
    }

    fn col_ref(schema: &Schema) -> tipb::Expr {
        let col_offset = schema
            .columns
            .iter()
            .position(|col| col.get_column_id() == DT_COL_ID)
            .unwrap() as i64;
        let mut col = tipb::Expr::default();
        col.set_tp(tipb::ExprType::ColumnRef);
        col.mut_val().write_i64(col_offset).unwrap();
        col.mut_field_type()
            .as_mut_accessor()
            .set_tp(FieldTypeTp::DateTime);
        col
    }

    fn time_literal(packed: u64) -> tipb::Expr {
        let mut value = tipb::Expr::default();
        value.set_tp(tipb::ExprType::MysqlTime);
        let mut buf = Vec::with_capacity(8);
        buf.write_u64(packed).unwrap();
        value.set_val(buf);
        value
            .mut_field_type()
            .as_mut_accessor()
            .set_tp(FieldTypeTp::DateTime);
        value
    }

    fn cmp_time_expr(schema: &Schema, sig: tipb::ScalarFuncSig, packed: u64) -> tipb::Expr {
        let mut cond = tipb::Expr::default();
        cond.set_tp(tipb::ExprType::ScalarFunc);
        cond.set_sig(sig);
        cond.mut_field_type()
            .as_mut_accessor()
            .set_tp(FieldTypeTp::LongLong);
        cond.mut_children().push(col_ref(schema));
        cond.mut_children().push(time_literal(packed));
        cond
    }

    fn in_time_expr(schema: &Schema, values: &[u64]) -> tipb::Expr {
        let mut cond = tipb::Expr::default();
        cond.set_tp(tipb::ExprType::ScalarFunc);
        cond.set_sig(tipb::ScalarFuncSig::InTime);
        cond.mut_field_type()
            .as_mut_accessor()
            .set_tp(FieldTypeTp::LongLong);
        cond.mut_children().push(col_ref(schema));
        for packed in values {
            cond.mut_children().push(time_literal(*packed));
        }
        cond
    }

    fn and_expr(left: tipb::Expr, right: tipb::Expr) -> tipb::Expr {
        let mut cond = tipb::Expr::default();
        cond.set_tp(tipb::ExprType::ScalarFunc);
        cond.set_sig(tipb::ScalarFuncSig::LogicalAnd);
        cond.mut_field_type()
            .as_mut_accessor()
            .set_tp(FieldTypeTp::LongLong);
        cond.mut_children().push(left);
        cond.mut_children().push(right);
        cond
    }

    fn filter_op(schema: &Schema, conds: Vec<tipb::Expr>, enable_trim: bool) -> FilterOperator {
        let mut table_scan = tipb::Executor::default();
        table_scan
            .mut_tbl_scan()
            .set_columns(schema.columns.clone().into());
        TableScanCtx::new(table_scan, conds)
            .with_enable_trim_minmax(enable_trim)
            .to_filter_operator()
    }

    fn assert_packs(op: &FilterOperator, table_meta: &TableMeta, expected: &[FilterOpResult]) {
        let got = op.rough_check(table_meta);
        assert_eq!(got, expected, "rough_check mismatch: got={got:?}");
    }

    #[test]
    fn test_trim_rough_check_eq_in_range() {
        let (schema, table_meta, vals) = build_outlier_fixture();
        let mid = vals[2];
        let op = filter_op(
            &schema,
            vec![cmp_time_expr(&schema, tipb::ScalarFuncSig::EqTime, mid)],
            true,
        );
        // pack0/1 contain mid in trim range; pack2 trim is only 2021.
        assert_packs(
            &op,
            &table_meta,
            &[
                FilterOpResult::Some,
                FilterOpResult::Some,
                FilterOpResult::None,
            ],
        );
    }

    #[test]
    fn test_trim_rough_check_ge_uses_trimmed_high_correction() {
        let (schema, table_meta, vals) = build_outlier_fixture();
        let ge_const = vals[6];
        let op = filter_op(
            &schema,
            vec![cmp_time_expr(
                &schema,
                tipb::ScalarFuncSig::GeTime,
                ge_const,
            )],
            true,
        );
        // pack0 max=2024 hit; pack1 trim miss + TRIMMED_HIGH correction; pack2 no high.
        assert_packs(
            &op,
            &table_meta,
            &[
                FilterOpResult::Some,
                FilterOpResult::Some,
                FilterOpResult::None,
            ],
        );
    }

    #[test]
    fn test_trim_rough_check_le_uses_trimmed_low_correction() {
        let (schema, table_meta, vals) = build_outlier_fixture();
        let le_const = vals[7];
        let op = filter_op(
            &schema,
            vec![cmp_time_expr(
                &schema,
                tipb::ScalarFuncSig::LeTime,
                le_const,
            )],
            true,
        );
        // pack0/1 no low outlier; pack2 trim miss + TRIMMED_LOW correction.
        assert_packs(
            &op,
            &table_meta,
            &[
                FilterOpResult::None,
                FilterOpResult::None,
                FilterOpResult::Some,
            ],
        );
    }

    #[test]
    fn test_trim_rough_check_eq_outside_e_falls_back_to_ordinary() {
        let (schema, table_meta, vals) = build_outlier_fixture();
        let high_outlier = vals[3];
        let op = filter_op(
            &schema,
            vec![cmp_time_expr(
                &schema,
                tipb::ScalarFuncSig::EqTime,
                high_outlier,
            )],
            true,
        );
        // Constant outside E => ordinary min-max; only pack1 retains the sentinel.
        assert_packs(
            &op,
            &table_meta,
            &[
                FilterOpResult::None,
                FilterOpResult::Some,
                FilterOpResult::None,
            ],
        );
    }

    #[test]
    fn test_trim_rough_check_between_retains_outlier_packs() {
        let (schema, table_meta, _) = build_outlier_fixture();
        let lo = packed_datetime("2020-01-01 00:00:00");
        let hi = packed_datetime("2024-12-31 00:00:00");
        let between = and_expr(
            cmp_time_expr(&schema, tipb::ScalarFuncSig::GeTime, lo),
            cmp_time_expr(&schema, tipb::ScalarFuncSig::LeTime, hi),
        );
        let op = filter_op(&schema, vec![between], true);
        assert_packs(
            &op,
            &table_meta,
            &[
                FilterOpResult::Some,
                FilterOpResult::Some,
                FilterOpResult::Some,
            ],
        );
    }

    #[test]
    fn test_trim_rough_check_between_high_pack_needs_correction() {
        let (schema, table_meta, _) = build_outlier_fixture();
        // Misses pack1 trim max (2022) on the lower bound, but TRIMMED_HIGH must
        // keep the pack for >= ; <= still hits trim.
        let between = and_expr(
            cmp_time_expr(
                &schema,
                tipb::ScalarFuncSig::GeTime,
                packed_datetime("2023-01-01 00:00:00"),
            ),
            cmp_time_expr(
                &schema,
                tipb::ScalarFuncSig::LeTime,
                packed_datetime("2024-12-31 00:00:00"),
            ),
        );
        let op = filter_op(&schema, vec![between], true);
        assert_packs(
            &op,
            &table_meta,
            &[
                FilterOpResult::Some, // pack0 max 2024
                FilterOpResult::Some, // pack1 correction on >=
                FilterOpResult::None, // pack2 max 2021, no high
            ],
        );
    }

    #[test]
    fn test_trim_rough_check_between_low_pack_needs_correction() {
        let (schema, table_meta, _) = build_outlier_fixture();
        let between = and_expr(
            cmp_time_expr(
                &schema,
                tipb::ScalarFuncSig::GeTime,
                packed_datetime("2018-01-01 00:00:00"),
            ),
            cmp_time_expr(
                &schema,
                tipb::ScalarFuncSig::LeTime,
                packed_datetime("2019-01-01 00:00:00"),
            ),
        );
        let op = filter_op(&schema, vec![between], true);
        assert_packs(
            &op,
            &table_meta,
            &[
                FilterOpResult::None, // pack0 min 2020
                FilterOpResult::None, // pack1 min 2022, no low
                FilterOpResult::Some, // pack2 TRIMMED_LOW correction on <=
            ],
        );
    }

    #[test]
    fn test_trim_rough_check_in_predicate() {
        let (schema, table_meta, vals) = build_outlier_fixture();
        let clean_lo = vals[0];
        let low_in_range = vals[5];
        let op = filter_op(
            &schema,
            vec![in_time_expr(&schema, &[clean_lo, low_in_range])],
            true,
        );
        // pack0 has clean_lo; pack1 trim={mid} misses both; pack2 has low_in_range.
        assert_packs(
            &op,
            &table_meta,
            &[
                FilterOpResult::Some,
                FilterOpResult::None,
                FilterOpResult::Some,
            ],
        );
    }

    #[test]
    fn test_trim_rough_check_in_mixed_eligibility_falls_back() {
        let (schema, table_meta, vals) = build_outlier_fixture();
        let high_outlier = vals[3];
        // 2025 is inside E and misses every trim range; 2100 is outside E.
        // Mixed eligibility must fall back to ordinary so pack1 (sentinel) is kept.
        let in_e_miss = packed_datetime("2025-06-01 00:00:00");
        let with_trim_mixed = filter_op(
            &schema,
            vec![in_time_expr(&schema, &[in_e_miss, high_outlier])],
            true,
        );
        assert_packs(
            &with_trim_mixed,
            &table_meta,
            &[
                FilterOpResult::None,
                FilterOpResult::Some,
                FilterOpResult::None,
            ],
        );

        // Control: eligible-only IN would prune pack1 via trim (no equality
        // correction).
        let eligible_only = filter_op(&schema, vec![in_time_expr(&schema, &[in_e_miss])], true);
        assert_packs(
            &eligible_only,
            &table_meta,
            &[
                FilterOpResult::None,
                FilterOpResult::None,
                FilterOpResult::None,
            ],
        );
    }

    #[test]
    fn test_trim_rough_check_between_fully_outside_can_prune() {
        let (schema, table_meta, _) = build_outlier_fixture();
        let between = and_expr(
            cmp_time_expr(
                &schema,
                tipb::ScalarFuncSig::GeTime,
                packed_datetime("2025-01-01 00:00:00"),
            ),
            cmp_time_expr(
                &schema,
                tipb::ScalarFuncSig::LeTime,
                packed_datetime("2026-01-01 00:00:00"),
            ),
        );
        let op = filter_op(&schema, vec![between], true);
        // Only pack1 can survive via TRIMMED_HIGH on >= ; pack0/2 prune.
        assert_packs(
            &op,
            &table_meta,
            &[
                FilterOpResult::None,
                FilterOpResult::Some,
                FilterOpResult::None,
            ],
        );
    }

    #[test]
    fn test_trim_rough_check_disabled_cannot_prune_inflated_ordinary() {
        let (schema, table_meta, _) = build_outlier_fixture();
        // 2025 is inside E and outside pack1 trim, but inside ordinary [2022,2100].
        let probe = packed_datetime("2025-01-01 00:00:00");
        let with_trim = filter_op(
            &schema,
            vec![cmp_time_expr(&schema, tipb::ScalarFuncSig::EqTime, probe)],
            true,
        );
        let without_trim = filter_op(
            &schema,
            vec![cmp_time_expr(&schema, tipb::ScalarFuncSig::EqTime, probe)],
            false,
        );
        assert_packs(
            &with_trim,
            &table_meta,
            &[
                FilterOpResult::None,
                FilterOpResult::None,
                FilterOpResult::None,
            ],
        );
        assert_packs(
            &without_trim,
            &table_meta,
            &[
                FilterOpResult::None,
                FilterOpResult::Some,
                FilterOpResult::None,
            ],
        );
    }

    #[test]
    fn test_trim_rough_check_clean_pack_without_trailer() {
        let (schema, table_meta) = build_clean_only_table_meta();
        let mid = packed_datetime("2022-06-01 00:00:00");
        let op = filter_op(
            &schema,
            vec![cmp_time_expr(&schema, tipb::ScalarFuncSig::EqTime, mid)],
            true,
        );
        // No trim trailer => ordinary min-max still retains the pack.
        assert_packs(&op, &table_meta, &[FilterOpResult::Some]);
    }

    #[test]
    fn test_trim_rough_check_outliers_only_pack() {
        let (schema, table_meta, _low, high_outlier) = build_outliers_only_table_meta();
        let in_e = packed_datetime("2022-06-01 00:00:00");

        // Equality / IN never correct via outliers => prune.
        let eq = filter_op(
            &schema,
            vec![cmp_time_expr(&schema, tipb::ScalarFuncSig::EqTime, in_e)],
            true,
        );
        assert_packs(&eq, &table_meta, &[FilterOpResult::None]);

        // One-sided range predicates keep the pack through TRIMMED_* correction.
        let ge = filter_op(
            &schema,
            vec![cmp_time_expr(
                &schema,
                tipb::ScalarFuncSig::GeTime,
                packed_datetime("2023-01-01 00:00:00"),
            )],
            true,
        );
        assert_packs(&ge, &table_meta, &[FilterOpResult::Some]);

        let le = filter_op(
            &schema,
            vec![cmp_time_expr(
                &schema,
                tipb::ScalarFuncSig::LeTime,
                packed_datetime("2019-01-01 00:00:00"),
            )],
            true,
        );
        assert_packs(&le, &table_meta, &[FilterOpResult::Some]);

        // Outside-E equality falls back to ordinary and retains the sentinel.
        let eq_outlier = filter_op(
            &schema,
            vec![cmp_time_expr(
                &schema,
                tipb::ScalarFuncSig::EqTime,
                high_outlier,
            )],
            true,
        );
        assert_packs(&eq_outlier, &table_meta, &[FilterOpResult::Some]);
    }

    #[test]
    fn test_trim_rough_check_level_below_l2_is_conservative() {
        let schema = datetime_schema(4);
        let mut block = Block::new(&schema);
        push_row(&mut block, 1, packed_datetime("2020-01-01 00:00:00"));
        push_row(&mut block, 2, packed_datetime("2100-01-01 00:00:00"));
        let table_meta = build_table_meta(43, &schema, &block, 2, 1);
        let col_meta = table_meta.columns.get(&(DT_COL_ID as i32)).unwrap();
        assert!(col_meta.min_max.is_none());
        assert!(col_meta.trim_min_max.is_none());

        let op = filter_op(
            &schema,
            vec![cmp_time_expr(
                &schema,
                tipb::ScalarFuncSig::EqTime,
                packed_datetime("2025-01-01 00:00:00"),
            )],
            true,
        );
        // No pack indexes on non-L2 => must not false-prune.
        assert_packs(&op, &table_meta, &[FilterOpResult::Some]);
    }
}
