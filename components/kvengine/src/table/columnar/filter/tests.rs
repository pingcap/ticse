// Copyright 2026 PingCAP, Inc.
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

fn parse_scan(
    expr: Expr,
    columns: Vec<ColumnInfo>,
    partition: bool,
    pushed: bool,
) -> FilterOperator {
    let mut executor = tipb::Executor::default();
    if partition {
        executor.set_tp(tipb::ExecType::TypePartitionTableScan);
        executor
            .mut_partition_table_scan()
            .set_columns(columns.into());
        if pushed {
            executor
                .mut_partition_table_scan()
                .mut_pushed_down_filter_conditions()
                .push(expr.clone());
        }
    } else {
        executor.set_tp(tipb::ExecType::TypeTableScan);
        executor.mut_tbl_scan().set_columns(columns.into());
        if pushed {
            executor
                .mut_tbl_scan()
                .mut_pushed_down_filter_conditions()
                .push(expr.clone());
        }
    }
    let conditions = if pushed { vec![] } else { vec![expr] };
    TableScanCtx::new(executor, conditions).to_filter_operator()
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

fn assert_unsupported_scan(expr: Expr, columns: Vec<ColumnInfo>, meta: &TableMeta) {
    for partition in [false, true] {
        for pushed in [false, true] {
            let operator = parse_scan(expr.clone(), columns.clone(), partition, pushed);
            assert_ne!(operator.rough_check(meta), vec![FilterOpResult::None]);
            assert!(matches!(operator.children[0].op, FilterType::Unsupported));
        }
    }
}

#[test]
fn test_invalid_column_references_keep_packs() {
    let mut payloads: Vec<_> = (0..8).map(|len| encode_i64(0)[..len].to_vec()).collect();
    for offset in [-1, i64::MIN, 1, i64::MAX] {
        payloads.push(encode_i64(offset));
    }
    for unsigned in [false, true] {
        let column = column_info(unsigned);
        let meta = indexed_table(column.clone());
        for payload in &payloads {
            let column_expr = column_expr(payload.clone());
            let value = literal(ExprType::Int64, encode_i64(100));
            for (sig, children) in [
                (
                    ScalarFuncSig::EqInt,
                    vec![column_expr.clone(), value.clone()],
                ),
                (ScalarFuncSig::EqInt, vec![value, column_expr.clone()]),
                (ScalarFuncSig::IntIsNull, vec![column_expr]),
            ] {
                assert_unsupported_scan(function(sig, children), vec![column.clone()], &meta);
            }
        }
        assert_unsupported_scan(
            function(ScalarFuncSig::IntIsNull, vec![column_expr(encode_i64(0))]),
            vec![],
            &meta,
        );
    }
}

#[test]
fn test_truncated_literals_keep_packs() {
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
        ] {
            for len in 0..8 {
                let truncated = literal(tp, vec![0; len]);
                let col = column_expr(encode_i64(0));
                for (sig, children) in [
                    (ScalarFuncSig::EqInt, vec![col.clone(), truncated.clone()]),
                    (ScalarFuncSig::EqInt, vec![truncated.clone(), col.clone()]),
                    (
                        ScalarFuncSig::InInt,
                        vec![col, literal(ExprType::Int64, encode_i64(100)), truncated],
                    ),
                ] {
                    assert_unsupported_scan(function(sig, children), vec![column.clone()], &meta);
                }
            }
        }
    }
}

#[test]
fn test_undecodable_in_list_member_disables_pruning() {
    let column = column_info(false);
    let meta = indexed_table(column.clone());
    let expr = function(
        ScalarFuncSig::InInt,
        vec![
            column_expr(encode_i64(0)),
            literal(ExprType::Int64, encode_i64(100)),
            literal(ExprType::MysqlDecimal, vec![]),
        ],
    );
    assert_unsupported_scan(expr, vec![column], &meta);
}

#[test]
fn test_string_literals_do_not_reach_numeric_min_max() {
    let column = column_info(false);
    let meta = indexed_table(column.clone());
    // String columns are unsupported by this pruning parser. Accepting a raw
    // string for a numeric column can feed a short buffer to field_cmp.
    for tp in [ExprType::String, ExprType::Bytes] {
        for len in [0, 1, 7, 8, 9] {
            let expr = function(
                ScalarFuncSig::EqInt,
                vec![column_expr(encode_i64(0)), literal(tp, vec![b'1'; len])],
            );
            assert_unsupported_scan(expr, vec![column.clone()], &meta);
        }
    }
}

#[test]
fn test_valid_numeric_literals_preserve_encoding() {
    for value in [i64::MIN, -1, 0, i64::MAX] {
        for tp in [ExprType::Int64, ExprType::MysqlDuration] {
            assert_eq!(
                decode_literal_value(&literal(tp, encode_i64(value))),
                Some(value.to_le_bytes().to_vec())
            );
        }
    }
    for value in [0, i64::MAX as u64 + 1, u64::MAX] {
        let mut payload = vec![];
        payload.write_u64(value).unwrap();
        for tp in [ExprType::Uint64, ExprType::MysqlTime] {
            assert_eq!(
                decode_literal_value(&literal(tp, payload.clone())),
                Some(value.to_le_bytes().to_vec())
            );
        }
    }
    for value in [-1.5_f64, 0.0, 3.25] {
        let mut payload = vec![];
        payload.write_f64(value).unwrap();
        for tp in [ExprType::Float32, ExprType::Float64] {
            assert_eq!(
                decode_literal_value(&literal(tp, payload.clone())),
                Some(value.to_le_bytes().to_vec())
            );
        }
    }
}

#[test]
fn test_valid_filters_preserve_pruning() {
    let column = column_info(false);
    let meta = indexed_table(column.clone());
    let mut other_column = column.clone();
    other_column.set_column_id(99);
    let columns = vec![other_column, column];
    let col = column_expr(encode_i64(1));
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
            ScalarFuncSig::GtInt,
            vec![outside.clone(), col.clone()],
            FilterOpResult::Some,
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
        for partition in [false, true] {
            for pushed in [false, true] {
                let op = parse_scan(
                    function(sig, children.clone()),
                    columns.clone(),
                    partition,
                    pushed,
                );
                assert_eq!(op.rough_check_pack(0, &meta), expected);
            }
        }
    }
}

#[test]
fn test_unknown_predicates_under_logical_operators_keep_packs() {
    let column = column_info(false);
    let meta = indexed_table(column.clone());
    let malformed = function(
        ScalarFuncSig::EqInt,
        vec![
            column_expr(vec![]),
            literal(ExprType::Int64, encode_i64(100)),
        ],
    );
    let matching = function(
        ScalarFuncSig::EqInt,
        vec![
            column_expr(encode_i64(0)),
            literal(ExprType::Int64, encode_i64(10)),
        ],
    );
    for (sig, children) in [
        (
            ScalarFuncSig::LogicalAnd,
            vec![matching.clone(), malformed.clone()],
        ),
        (ScalarFuncSig::LogicalOr, vec![matching, malformed.clone()]),
        (ScalarFuncSig::UnaryNotInt, vec![malformed]),
    ] {
        let op = parse_scan(function(sig, children), vec![column.clone()], false, true);
        assert_ne!(op.rough_check(&meta), vec![FilterOpResult::None]);
    }
    let unsigned = column_info(true);
    let expr = function(
        ScalarFuncSig::GtInt,
        vec![
            column_expr(encode_i64(0)),
            literal(ExprType::Int64, encode_i64(-1)),
        ],
    );
    assert_unsupported_scan(expr, vec![unsigned.clone()], &indexed_table(unsigned));
}
