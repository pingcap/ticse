// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cmp::Ordering,
    collections::HashMap,
    convert::{TryFrom, TryInto},
    sync::{Arc, Mutex},
    time::Instant,
};

use api_version::{ApiV1, ApiV2};
use async_trait::async_trait;
use chrono::{Datelike, TimeZone, Timelike, Utc};
use kvproto::{
    coprocessor::{KeyRange, Response},
    db9_coprocessor::{
        Db9AggregateMode, Db9BinaryOp, Db9ColumnRefExpr, Db9DagRequest, Db9Expr,
        Db9Expr_oneof_expr, Db9FuncCallExpr, Db9IndexInfo, Db9NamedExpr, Db9Null, Db9Row,
        Db9ScanKind, Db9SelectResponse, Db9TableInfo, Db9Type, Db9TypeKind, Db9UnaryExpr,
        Db9UnaryOp, Db9Value,
    },
    kvrpcpb,
};
use protobuf::Message;
use serde::Deserialize;
use tidb_query_common::{
    execute_stats::ExecSummary,
    storage::{
        FindRegionResult, Range, RegionStorageAccessor, StateRole, StubAccessor,
        scanner::{RangesScanner, RangesScannerOptions},
    },
    util::convert_to_prefix_next,
};
use tikv_alloc::trace::MemoryTraceGuard;
use tikv_util::{
    lru::LruCache,
    metrics::{NON_TXN_COMMAND_THROTTLE_TIME_COUNTER_VEC_STATIC, ThrottleType},
    quota_limiter::QuotaLimiter,
};
use txn_types::Key;

mod functions;

use self::functions::*;
use crate::{
    coprocessor::{
        Error, ReqContext, RequestHandler, Result, dag::TikvStorage, scan_limiter::ScanLimiterRef,
    },
    storage::{Snapshot, Statistics, Store, txn::CloudStore},
};

/// DB9 only has a unary response payload today, so streaming callers must be
/// rejected explicitly instead of falling through to the trait's panic default.
pub(crate) const STREAMING_DB9_DAG_UNSUPPORTED: &str =
    "streaming DB9 DAG requests are not supported";

const DB9_CODEC_VERSION: u32 = 1;
// Bound per-scalar allocations before the final row response-size check runs.
// This mirrors the default coprocessor max response size and prevents helpers
// such as repeat/lpad/rpad/format from constructing near-1GiB strings first.
const MAX_STRING_OUTPUT_BYTES: usize = 32 * 1024 * 1024;
const DATE_NEG_INFINITY_DAYS: i32 = i32::MIN;
const DATE_POS_INFINITY_DAYS: i32 = i32::MAX;
const DB9_DATA_PREFIX: &[u8] = b"d_";
const DB9_TABLE_DATA_PREFIX: &[u8] = b"t_";
const DB9_TABLE_INDEX_PREFIX: &[u8] = b"i_";
const INDEX_ENTRY_PK_SENTINEL: &[u8] = &[0x01];
const INDEX_SCAN_ROW_FETCH_REQUIRED: &str = "DB9 index scan requires row fetch for the engine MVP";
const INDEX_SCAN_ROW_FETCH_LOCAL_SI_ONLY: &str =
    "DB9 index scan row fetch only supports plain local SI requests";
const INDEX_SCAN_ROW_FETCH_FAILED: &str =
    "DB9 index scan row fetch returned no row; inconsistent index entries are not distinguished";
const TABLE_SCAN_REQUIRED: &str = "DB9 table scan kind is required for engine MVP";
const DB9_AGGREGATE_LIMIT_UNSUPPORTED: &str = "DB9 aggregate requests do not support LIMIT";
const DB9_AGGREGATE_PROJECTION_UNSUPPORTED: &str =
    "DB9 aggregate requests do not support projection lists";
const DB9_AGGREGATE_LOCAL_ONLY_UNSUPPORTED: &str =
    "DB9 aggregate requests are not supported by this codec surface";
const DB9_JSONB_BINARY_MAGIC: &[u8] = b"\0db9jb1";
const DB9_JSONB_TEXT_MAGIC: &[u8] = b"\0db9jb2";
const MAX_DB9_REGEX_CACHE_SIZE: usize = 256;

static DB9_REGEX_CACHE: std::sync::LazyLock<Mutex<LruCache<String, fancy_regex::Regex>>> =
    std::sync::LazyLock::new(|| Mutex::new(LruCache::with_capacity(MAX_DB9_REGEX_CACHE_SIZE)));

fn validate_codec_version(codec_version: u32) -> Result<()> {
    if codec_version != DB9_CODEC_VERSION {
        return Err(Error::Other(format!(
            "unsupported DB9 codec_version {}, expected {}",
            codec_version, DB9_CODEC_VERSION
        )));
    }
    Ok(())
}

fn db9_function_name_supported_by_surface(function_name: &str) -> bool {
    matches!(
        function_name,
        "__db9_between"
            | "__db9_bitand"
            | "__db9_bitnot"
            | "__db9_bitor"
            | "__db9_bitxor"
            | "__db9_eq_any"
            | "__db9_ilike"
            | "__db9_in_list"
            | "__db9_is_distinct_from"
            | "__db9_is_false"
            | "__db9_is_not_distinct_from"
            | "__db9_is_not_false"
            | "__db9_is_not_true"
            | "__db9_is_not_unknown"
            | "__db9_is_true"
            | "__db9_is_unknown"
            | "__db9_like"
            | "__db9_make_array"
            | "__db9_not_between"
            | "__db9_not_ilike"
            | "__db9_not_in_list"
            | "__db9_not_like"
            | "__db9_regex_match"
            | "__db9_regex_not_match"
            | "__db9_shl"
            | "__db9_shr"
            | "abs"
            | "acos"
            | "age"
            | "array_append"
            | "array_cat"
            | "array_length"
            | "array_lower"
            | "array_position"
            | "array_prepend"
            | "array_remove"
            | "array_upper"
            | "ascii"
            | "asin"
            | "atan"
            | "atan2"
            | "btrim"
            | "cardinality"
            | "cbrt"
            | "ceil"
            | "ceiling"
            | "char_length"
            | "character_length"
            | "chr"
            | "coalesce"
            | "cos"
            | "date"
            | "date_part"
            | "date_trunc"
            | "decode"
            | "degrees"
            | "digest"
            | "exp"
            | "extract"
            | "floor"
            | "hashtext"
            | "left"
            | "length"
            | "ln"
            | "log"
            | "log10"
            | "ltrim"
            | "make_date"
            | "make_interval"
            | "make_time"
            | "make_timestamp"
            | "md5"
            | "mod"
            | "nullif"
            | "pi"
            | "position"
            | "pow"
            | "power"
            | "radians"
            | "reverse"
            | "right"
            | "round"
            | "rtrim"
            | "sha256"
            | "sign"
            | "sin"
            | "split_part"
            | "sqrt"
            | "string_to_array"
            | "strpos"
            | "substr"
            | "substring"
            | "tan"
            | "to_char"
            | "to_timestamp"
            | "trim"
            | "trunc"
            | "width_bucket"
    )
}

fn db9_regex_pattern_arg(function_name: &str) -> Option<usize> {
    match function_name {
        "__db9_regex_match"
        | "__db9_regex_imatch"
        | "__db9_regex_not_match"
        | "__db9_regex_not_imatch"
        | "regexp_replace"
        | "regexp_match"
        | "regexp_matches"
        | "regexp_split_to_array" => Some(1),
        _ => None,
    }
}

fn db9_regex_flags_arg(function_name: &str) -> Option<usize> {
    match function_name {
        "regexp_replace" => Some(3),
        "regexp_match" | "regexp_matches" | "regexp_split_to_array" => Some(2),
        _ => None,
    }
}

fn db9_expr_text_constant(expr: &Db9Expr) -> Result<Option<String>> {
    let Some(Db9Expr_oneof_expr::Constant(constant)) = expr.expr.as_ref() else {
        return Ok(None);
    };
    match decode_wire_value(constant.get_value(), expr.get_return_type())? {
        StoredValue::Text(value) => Ok(Some(value)),
        StoredValue::Null => Ok(None),
        other => Err(Error::Other(format!(
            "DB9 expression expected TEXT constant, got {}",
            other.kind_name()
        ))),
    }
}

fn validate_db9_regex_request_surface(
    function_name: &str,
    func_call: &Db9FuncCallExpr,
) -> Result<()> {
    if let Some(pattern_index) = db9_regex_pattern_arg(function_name) {
        let pattern = func_call.get_args().get(pattern_index).ok_or_else(|| {
            Error::Other(format!(
                "DB9 regex function '{}' is missing pattern argument",
                function_name
            ))
        })?;
        let Some(pattern) = db9_expr_text_constant(pattern)? else {
            return Err(Error::Other(format!(
                "DB9 regex function '{}' requires a constant TEXT pattern for this codec surface",
                function_name
            )));
        };
        let flags = match db9_regex_flags_arg(function_name) {
            Some(flags_index) => match func_call.get_args().get(flags_index) {
                Some(flags) => {
                    let Some(flags) = db9_expr_text_constant(flags)? else {
                        return Err(Error::Other(format!(
                            "DB9 regex function '{}' requires constant TEXT flags for this codec surface",
                            function_name
                        )));
                    };
                    flags
                }
                None => String::new(),
            },
            None if function_name == "__db9_regex_imatch"
                || function_name == "__db9_regex_not_imatch" =>
            {
                "i".to_owned()
            }
            None => String::new(),
        };
        let reject_global = function_name != "regexp_replace";
        validate_db9_regex_pattern_surface(function_name, &pattern, &flags, reject_global)?;
    }
    Ok(())
}

fn validate_db9_function_request_surface(
    return_type: &Db9Type,
    func_call: &Db9FuncCallExpr,
    table: &Db9TableInfo,
) -> Result<()> {
    let function_name = func_call.get_function_name().to_ascii_lowercase();
    if !db9_function_name_supported_by_surface(&function_name) {
        return Err(Error::Other(format!(
            "DB9 function '{}' is not supported by this codec surface",
            function_name
        )));
    }
    validate_db9_function_signature_surface(return_type, &function_name, func_call)?;
    validate_db9_regex_request_surface(&function_name, func_call)?;
    for arg in func_call.get_args() {
        validate_db9_expr_request_surface(arg, table)?;
    }
    Ok(())
}

fn validate_db9_function_signature_surface(
    return_type: &Db9Type,
    function_name: &str,
    func_call: &Db9FuncCallExpr,
) -> Result<()> {
    match function_name {
        "date_part" | "extract" => {
            validate_db9_date_part_request_surface(function_name, return_type, func_call)
        }
        "date_trunc" => validate_db9_date_trunc_request_surface(return_type, func_call),
        "to_char" => validate_db9_to_char_request_surface(return_type, func_call),
        "mod" => validate_db9_mod_request_surface(return_type, func_call),
        _ if db9_function_signature_supported_by_surface(return_type, function_name, func_call) => {
            Ok(())
        }
        _ => Err(Error::Other(format!(
            "DB9 function '{}' signature is not supported by this codec surface",
            function_name
        ))),
    }
}

fn validate_db9_binary_request_surface(
    return_type: &Db9Type,
    binary: &kvproto::db9_coprocessor::Db9BinaryExpr,
    table: &Db9TableInfo,
) -> Result<()> {
    let left = binary.get_left();
    let right = binary.get_right();
    let left_type = left.get_return_type();
    let right_type = right.get_return_type();

    match binary.get_op() {
        Db9BinaryOp::Db9BinaryOpUnspecified => {
            return Err(Error::Other(
                "DB9 binary expression is missing operator".to_owned(),
            ));
        }
        Db9BinaryOp::Db9BinaryOpAnd | Db9BinaryOp::Db9BinaryOpOr => {
            if return_type.get_kind() != Db9TypeKind::Db9TypeKindBoolean {
                return Err(Error::Other(format!(
                    "DB9 binary expression return type {:?} does not match Db9TypeKindBoolean",
                    return_type.get_kind()
                )));
            }
            if left_type.get_kind() != Db9TypeKind::Db9TypeKindBoolean
                || right_type.get_kind() != Db9TypeKind::Db9TypeKindBoolean
            {
                return Err(Error::Other(format!(
                    "DB9 binary expression {:?} requires BOOLEAN operands on this codec surface",
                    binary.get_op()
                )));
            }
        }
        Db9BinaryOp::Db9BinaryOpEq | Db9BinaryOp::Db9BinaryOpNe => {
            if return_type.get_kind() != Db9TypeKind::Db9TypeKindBoolean {
                return Err(Error::Other(format!(
                    "DB9 binary expression return type {:?} does not match Db9TypeKindBoolean",
                    return_type.get_kind()
                )));
            }
            if !db9_equality_operand_types_supported(left_type, right_type) {
                return Err(Error::Other(format!(
                    "DB9 binary expression {:?} does not support {:?} and {:?} on this codec surface",
                    binary.get_op(),
                    left_type.get_kind(),
                    right_type.get_kind()
                )));
            }
        }
        Db9BinaryOp::Db9BinaryOpLt
        | Db9BinaryOp::Db9BinaryOpLe
        | Db9BinaryOp::Db9BinaryOpGt
        | Db9BinaryOp::Db9BinaryOpGe => {
            if return_type.get_kind() != Db9TypeKind::Db9TypeKindBoolean {
                return Err(Error::Other(format!(
                    "DB9 binary expression return type {:?} does not match Db9TypeKindBoolean",
                    return_type.get_kind()
                )));
            }
            if !db9_ordering_operand_types_supported(left_type, right_type) {
                return Err(Error::Other(format!(
                    "DB9 binary expression {:?} does not support {:?} and {:?} on this codec surface",
                    binary.get_op(),
                    left_type.get_kind(),
                    right_type.get_kind()
                )));
            }
        }
    }

    validate_db9_expr_request_surface(left, table)?;
    validate_db9_expr_request_surface(right, table)?;
    Ok(())
}

fn validate_db9_unary_request_surface(
    return_type: &Db9Type,
    unary: &Db9UnaryExpr,
    table: &Db9TableInfo,
) -> Result<()> {
    let operand = unary.get_operand();
    let operand_type = operand.get_return_type();

    match unary.get_op() {
        Db9UnaryOp::Db9UnaryOpUnspecified => {
            return Err(Error::Other(
                "DB9 unary expression is missing operator".to_owned(),
            ));
        }
        Db9UnaryOp::Db9UnaryOpNot => {
            if return_type.get_kind() != Db9TypeKind::Db9TypeKindBoolean {
                return Err(Error::Other(format!(
                    "DB9 unary expression return type {:?} does not match Db9TypeKindBoolean",
                    return_type.get_kind()
                )));
            }
            if operand_type.get_kind() != Db9TypeKind::Db9TypeKindBoolean {
                return Err(Error::Other(
                    "DB9 unary NOT requires BOOLEAN operand on this codec surface".to_owned(),
                ));
            }
        }
        Db9UnaryOp::Db9UnaryOpNeg | Db9UnaryOp::Db9UnaryOpPos => {
            if !db9_primitive_numeric_type_supported(operand_type) {
                return Err(Error::Other(format!(
                    "DB9 unary expression {:?} requires a primitive numeric operand on this codec surface",
                    unary.get_op()
                )));
            }
            if !db9_type_compatible(operand_type, return_type) {
                return Err(Error::Other(format!(
                    "DB9 unary expression return type {:?} does not match {:?}",
                    return_type.get_kind(),
                    operand_type.get_kind()
                )));
            }
        }
    }

    validate_db9_expr_request_surface(operand, table)?;
    Ok(())
}

fn db9_expr_type_kind(expr: &Db9Expr) -> Db9TypeKind {
    expr.get_return_type().get_kind()
}

fn db9_function_signature_supported_by_surface(
    return_type: &Db9Type,
    function_name: &str,
    func_call: &Db9FuncCallExpr,
) -> bool {
    let args = func_call.get_args();
    match function_name {
        "coalesce" => {
            !args.is_empty()
                && args
                    .iter()
                    .all(|arg| db9_type_compatible(arg.get_return_type(), return_type))
        }
        "nullif" => {
            args.len() == 2
                && db9_type_compatible(args[0].get_return_type(), return_type)
                && db9_equality_operand_types_supported(
                    args[0].get_return_type(),
                    args[1].get_return_type(),
                )
        }
        "reverse" => {
            args.len() == 1
                && db9_text_like_type_supported(args[0].get_return_type())
                && db9_text_like_type_supported(return_type)
        }
        "length" => {
            args.len() == 1
                && db9_length_input_type_supported(args[0].get_return_type())
                && return_type.get_kind() == Db9TypeKind::Db9TypeKindInt32
        }
        "char_length" | "character_length" => {
            args.len() == 1
                && db9_text_like_type_supported(args[0].get_return_type())
                && return_type.get_kind() == Db9TypeKind::Db9TypeKindInt32
        }
        "left" | "right" => {
            args.len() == 2
                && db9_text_like_type_supported(args[0].get_return_type())
                && args[1].get_return_type().get_kind() == Db9TypeKind::Db9TypeKindInt32
                && db9_text_like_type_supported(return_type)
        }
        "substring" | "substr" => {
            (2..=3).contains(&args.len())
                && db9_string_or_bytes_type_supported(args[0].get_return_type())
                && args[1].get_return_type().get_kind() == Db9TypeKind::Db9TypeKindInt32
                && args.get(2).is_none_or(|arg| {
                    arg.get_return_type().get_kind() == Db9TypeKind::Db9TypeKindInt32
                })
                && db9_same_string_family_return_type(args[0].get_return_type(), return_type)
        }
        "trim" | "btrim" | "ltrim" | "rtrim" => {
            (1..=2).contains(&args.len())
                && db9_text_like_type_supported(args[0].get_return_type())
                && args
                    .get(1)
                    .is_none_or(|arg| db9_text_like_type_supported(arg.get_return_type()))
                && db9_text_like_type_supported(return_type)
        }
        "ascii" => {
            args.len() == 1
                && db9_text_like_type_supported(args[0].get_return_type())
                && return_type.get_kind() == Db9TypeKind::Db9TypeKindInt32
        }
        "chr" => {
            args.len() == 1
                && args[0].get_return_type().get_kind() == Db9TypeKind::Db9TypeKindInt32
                && db9_text_like_type_supported(return_type)
        }
        "strpos" | "position" => {
            args.len() == 2
                && args
                    .iter()
                    .all(|arg| db9_text_like_type_supported(arg.get_return_type()))
                && return_type.get_kind() == Db9TypeKind::Db9TypeKindInt32
        }
        "split_part" => {
            args.len() == 3
                && db9_text_like_type_supported(args[0].get_return_type())
                && db9_text_like_type_supported(args[1].get_return_type())
                && args[2].get_return_type().get_kind() == Db9TypeKind::Db9TypeKindInt32
                && db9_text_like_type_supported(return_type)
        }
        "abs" => {
            args.len() == 1
                && db9_primitive_numeric_type_supported(args[0].get_return_type())
                && db9_primitive_numeric_type_supported(return_type)
        }
        "ceil" | "ceiling" | "floor" => {
            args.len() == 1
                && db9_primitive_numeric_type_supported(args[0].get_return_type())
                && return_type.get_kind() == Db9TypeKind::Db9TypeKindFloat64
        }
        "round" | "trunc" => {
            args.len() == 1
                && db9_primitive_numeric_type_supported(args[0].get_return_type())
                && return_type.get_kind() == Db9TypeKind::Db9TypeKindFloat64
        }
        "sqrt" | "exp" | "ln" | "log" | "log10" | "cbrt" | "degrees" | "radians" | "sin"
        | "cos" | "tan" | "atan" | "asin" | "acos" => {
            args.len() == 1
                && db9_float_math_type_supported(args[0].get_return_type())
                && return_type.get_kind() == Db9TypeKind::Db9TypeKindFloat64
        }
        "atan2" | "power" | "pow" => {
            args.len() == 2
                && args
                    .iter()
                    .all(|arg| db9_float_math_type_supported(arg.get_return_type()))
                && return_type.get_kind() == Db9TypeKind::Db9TypeKindFloat64
        }
        "sign" => {
            args.len() == 1
                && db9_numeric_type_supported(args[0].get_return_type())
                && db9_sign_return_type_supported(args[0].get_return_type(), return_type)
        }
        "pi" => args.is_empty() && return_type.get_kind() == Db9TypeKind::Db9TypeKindFloat64,
        "width_bucket" => {
            args.len() == 4
                && args[..3]
                    .iter()
                    .all(|arg| db9_numeric_type_supported(arg.get_return_type()))
                && db9_round_precision_type_supported(args[3].get_return_type())
                && return_type.get_kind() == Db9TypeKind::Db9TypeKindInt32
        }
        "hashtext" => {
            args.len() == 1
                && db9_text_like_type_supported(args[0].get_return_type())
                && return_type.get_kind() == Db9TypeKind::Db9TypeKindInt32
        }
        "date" => {
            args.len() == 1
                && db9_date_function_input_type_supported(args[0].get_return_type())
                && return_type.get_kind() == Db9TypeKind::Db9TypeKindDate
        }
        "age" => {
            args.len() == 2
                && args
                    .iter()
                    .all(|arg| db9_age_input_type_supported(arg.get_return_type()))
                && return_type.get_kind() == Db9TypeKind::Db9TypeKindInterval
        }
        "make_date" => {
            args.len() == 3
                && args
                    .iter()
                    .all(|arg| arg.get_return_type().get_kind() == Db9TypeKind::Db9TypeKindInt32)
                && return_type.get_kind() == Db9TypeKind::Db9TypeKindDate
        }
        "make_time" => {
            args.len() == 3
                && args[0].get_return_type().get_kind() == Db9TypeKind::Db9TypeKindInt32
                && args[1].get_return_type().get_kind() == Db9TypeKind::Db9TypeKindInt32
                && db9_primitive_numeric_type_supported(args[2].get_return_type())
                && return_type.get_kind() == Db9TypeKind::Db9TypeKindTime
        }
        "__db9_like" | "__db9_ilike" | "__db9_not_like" | "__db9_not_ilike" => {
            (2..=3).contains(&args.len())
                && db9_text_like_type_supported(args[0].get_return_type())
                && db9_text_like_type_supported(args[1].get_return_type())
                && args
                    .get(2)
                    .is_none_or(|arg| db9_text_like_type_supported(arg.get_return_type()))
                && return_type.get_kind() == Db9TypeKind::Db9TypeKindBoolean
        }
        "__db9_regex_match" | "__db9_regex_not_match" => {
            args.len() == 2
                && db9_text_like_type_supported(args[0].get_return_type())
                && db9_text_like_type_supported(args[1].get_return_type())
                && return_type.get_kind() == Db9TypeKind::Db9TypeKindBoolean
        }
        "__db9_between" | "__db9_not_between" => {
            args.len() == 3
                && db9_ordering_operand_types_supported(
                    args[0].get_return_type(),
                    args[1].get_return_type(),
                )
                && db9_ordering_operand_types_supported(
                    args[0].get_return_type(),
                    args[2].get_return_type(),
                )
                && return_type.get_kind() == Db9TypeKind::Db9TypeKindBoolean
        }
        "__db9_in_list" | "__db9_not_in_list" => {
            args.len() >= 2
                && args[1..].iter().all(|arg| {
                    db9_equality_operand_types_supported(
                        args[0].get_return_type(),
                        arg.get_return_type(),
                    )
                })
                && return_type.get_kind() == Db9TypeKind::Db9TypeKindBoolean
        }
        "__db9_eq_any" => {
            args.len() == 2
                && db9_one_dimensional_array_type_supported(args[0].get_return_type())
                && db9_array_eq_any_types_supported(
                    args[0].get_return_type(),
                    args[1].get_return_type(),
                )
                && return_type.get_kind() == Db9TypeKind::Db9TypeKindBoolean
        }
        "__db9_is_true"
        | "__db9_is_not_true"
        | "__db9_is_false"
        | "__db9_is_not_false"
        | "__db9_is_unknown"
        | "__db9_is_not_unknown" => {
            args.len() == 1
                && args[0].get_return_type().get_kind() == Db9TypeKind::Db9TypeKindBoolean
                && return_type.get_kind() == Db9TypeKind::Db9TypeKindBoolean
        }
        "__db9_is_distinct_from" | "__db9_is_not_distinct_from" => {
            args.len() == 2
                && db9_equality_operand_types_supported(
                    args[0].get_return_type(),
                    args[1].get_return_type(),
                )
                && return_type.get_kind() == Db9TypeKind::Db9TypeKindBoolean
        }
        "__db9_bitand" | "__db9_bitor" | "__db9_bitxor" => {
            args.len() == 2
                && db9_bitwise_operand_type_supported(args[0].get_return_type())
                && db9_type_compatible(args[0].get_return_type(), args[1].get_return_type())
                && db9_type_compatible(args[0].get_return_type(), return_type)
        }
        "__db9_shl" | "__db9_shr" => {
            args.len() == 2
                && db9_bitwise_operand_type_supported(args[0].get_return_type())
                // PostgreSQL shift signatures use int4 for the shift count.
                && args[1].get_return_type().get_kind() == Db9TypeKind::Db9TypeKindInt32
                && db9_type_compatible(args[0].get_return_type(), return_type)
        }
        "__db9_bitnot" => {
            args.len() == 1
                && db9_bitwise_operand_type_supported(args[0].get_return_type())
                && db9_type_compatible(args[0].get_return_type(), return_type)
        }
        "__db9_make_array" => {
            db9_array_type_supported(return_type)
                && args.iter().all(|arg| {
                    db9_array_element_type_matches(return_type, arg.get_return_type())
                        && db9_array_projection_type_supported(arg.get_return_type())
                })
        }
        "array_length" | "array_upper" | "array_lower" => {
            args.len() == 2
                && db9_array_type_supported(args[0].get_return_type())
                && db9_array_dimension_type_supported(args[1].get_return_type())
                && return_type.get_kind() == Db9TypeKind::Db9TypeKindInt32
        }
        "cardinality" => {
            args.len() == 1
                && db9_array_type_supported(args[0].get_return_type())
                && return_type.get_kind() == Db9TypeKind::Db9TypeKindInt32
        }
        "array_position" => {
            args.len() == 2
                && db9_one_dimensional_array_eq_type_supported(args[0].get_return_type())
                && db9_array_element_type_matches(
                    args[0].get_return_type(),
                    args[1].get_return_type(),
                )
                && return_type.get_kind() == Db9TypeKind::Db9TypeKindInt32
        }
        "array_cat" => {
            args.len() == 2
                && db9_same_one_dimensional_array_type(
                    args[0].get_return_type(),
                    args[1].get_return_type(),
                )
                && args[0].get_return_type() == return_type
        }
        "array_append" => {
            args.len() == 2
                && db9_one_dimensional_array_type_supported(args[0].get_return_type())
                && db9_array_element_type_matches(
                    args[0].get_return_type(),
                    args[1].get_return_type(),
                )
                && args[0].get_return_type() == return_type
        }
        "array_remove" => {
            args.len() == 2
                && db9_one_dimensional_array_eq_type_supported(args[0].get_return_type())
                && db9_array_element_type_matches(
                    args[0].get_return_type(),
                    args[1].get_return_type(),
                )
                && args[0].get_return_type() == return_type
        }
        "array_prepend" => {
            args.len() == 2
                && db9_one_dimensional_array_type_supported(args[1].get_return_type())
                && db9_array_element_type_matches(
                    args[1].get_return_type(),
                    args[0].get_return_type(),
                )
                && args[1].get_return_type() == return_type
        }
        "string_to_array" => {
            (2..=3).contains(&args.len())
                && db9_text_like_type_supported(args[0].get_return_type())
                && db9_text_like_type_supported(args[1].get_return_type())
                && args
                    .get(2)
                    .is_none_or(|arg| db9_text_like_type_supported(arg.get_return_type()))
                && db9_text_array_type_supported(return_type)
        }
        "md5" => {
            args.len() == 1
                && db9_hash_data_type_supported(args[0].get_return_type())
                && db9_text_like_type_supported(return_type)
        }
        "sha256" => {
            args.len() == 1
                && args[0].get_return_type().get_kind() == Db9TypeKind::Db9TypeKindBytes
                && return_type.get_kind() == Db9TypeKind::Db9TypeKindBytes
        }
        "digest" => {
            args.len() == 2
                && db9_hash_data_type_supported(args[0].get_return_type())
                && db9_text_like_type_supported(args[1].get_return_type())
                && return_type.get_kind() == Db9TypeKind::Db9TypeKindBytes
        }
        "decode" => {
            args.len() == 2
                && db9_text_like_type_supported(args[0].get_return_type())
                && db9_text_like_type_supported(args[1].get_return_type())
                && return_type.get_kind() == Db9TypeKind::Db9TypeKindBytes
        }
        _ => false,
    }
}

fn db9_text_like_type_supported(data_type: &Db9Type) -> bool {
    matches!(
        data_type.get_kind(),
        Db9TypeKind::Db9TypeKindText
            | Db9TypeKind::Db9TypeKindName
            | Db9TypeKind::Db9TypeKindVarchar
    )
}

fn db9_length_input_type_supported(data_type: &Db9Type) -> bool {
    db9_text_like_type_supported(data_type) || data_type.get_kind() == Db9TypeKind::Db9TypeKindBytes
}

fn db9_primitive_numeric_type_supported(data_type: &Db9Type) -> bool {
    matches!(
        data_type.get_kind(),
        Db9TypeKind::Db9TypeKindInt32
            | Db9TypeKind::Db9TypeKindInt64
            | Db9TypeKind::Db9TypeKindFloat64
    )
}

fn db9_numeric_type_supported(data_type: &Db9Type) -> bool {
    db9_primitive_numeric_type_supported(data_type)
        || data_type.get_kind() == Db9TypeKind::Db9TypeKindNumeric
}

fn db9_float_math_type_supported(data_type: &Db9Type) -> bool {
    db9_primitive_numeric_type_supported(data_type)
}

fn db9_sign_return_type_supported(input_type: &Db9Type, return_type: &Db9Type) -> bool {
    match input_type.get_kind() {
        Db9TypeKind::Db9TypeKindInt32
        | Db9TypeKind::Db9TypeKindInt64
        | Db9TypeKind::Db9TypeKindFloat64 => {
            return_type.get_kind() == Db9TypeKind::Db9TypeKindFloat64
        }
        Db9TypeKind::Db9TypeKindNumeric => {
            return_type.get_kind() == Db9TypeKind::Db9TypeKindNumeric
        }
        _ => false,
    }
}

fn db9_round_precision_type_supported(data_type: &Db9Type) -> bool {
    data_type.get_kind() == Db9TypeKind::Db9TypeKindInt32
}

fn db9_hash_data_type_supported(data_type: &Db9Type) -> bool {
    db9_text_like_type_supported(data_type) || data_type.get_kind() == Db9TypeKind::Db9TypeKindBytes
}

fn db9_bitwise_operand_type_supported(data_type: &Db9Type) -> bool {
    matches!(
        data_type.get_kind(),
        Db9TypeKind::Db9TypeKindInt32 | Db9TypeKind::Db9TypeKindInt64
    )
}

fn db9_age_input_type_supported(data_type: &Db9Type) -> bool {
    matches!(
        data_type.get_kind(),
        Db9TypeKind::Db9TypeKindDate | Db9TypeKind::Db9TypeKindTimestamp
    )
}

fn db9_date_function_input_type_supported(data_type: &Db9Type) -> bool {
    matches!(
        data_type.get_kind(),
        Db9TypeKind::Db9TypeKindDate | Db9TypeKind::Db9TypeKindTimestamp
    )
}

fn db9_string_or_bytes_type_supported(data_type: &Db9Type) -> bool {
    db9_text_like_type_supported(data_type) || data_type.get_kind() == Db9TypeKind::Db9TypeKindBytes
}

fn db9_same_string_family_return_type(input_type: &Db9Type, return_type: &Db9Type) -> bool {
    if input_type.get_kind() == Db9TypeKind::Db9TypeKindBytes {
        return return_type.get_kind() == Db9TypeKind::Db9TypeKindBytes;
    }
    db9_text_like_type_supported(return_type)
}

fn db9_array_elem_type(data_type: &Db9Type) -> Option<&Db9Type> {
    (data_type.get_kind() == Db9TypeKind::Db9TypeKindArray).then(|| data_type.get_elem_type())
}

fn db9_array_projection_type_supported(data_type: &Db9Type) -> bool {
    db9_text_like_type_supported(data_type)
        || matches!(
            data_type.get_kind(),
            Db9TypeKind::Db9TypeKindBoolean
                | Db9TypeKind::Db9TypeKindInt32
                | Db9TypeKind::Db9TypeKindInt64
                | Db9TypeKind::Db9TypeKindFloat64
                | Db9TypeKind::Db9TypeKindBytes
                | Db9TypeKind::Db9TypeKindTime
                | Db9TypeKind::Db9TypeKindDate
                | Db9TypeKind::Db9TypeKindTimestamp
                | Db9TypeKind::Db9TypeKindTimestamptz
                | Db9TypeKind::Db9TypeKindUuid
                | Db9TypeKind::Db9TypeKindJson
                | Db9TypeKind::Db9TypeKindJsonb
                | Db9TypeKind::Db9TypeKindNumeric
        )
        || db9_array_elem_type(data_type).is_some_and(db9_array_projection_type_supported)
}

fn db9_array_type_supported(data_type: &Db9Type) -> bool {
    db9_array_elem_type(data_type).is_some_and(db9_array_projection_type_supported)
}

fn db9_array_dimension_type_supported(data_type: &Db9Type) -> bool {
    data_type.get_kind() == Db9TypeKind::Db9TypeKindInt32
}

fn db9_text_array_type_supported(data_type: &Db9Type) -> bool {
    db9_array_elem_type(data_type).is_some_and(db9_text_like_type_supported)
}

fn db9_array_eq_type_supported(data_type: &Db9Type) -> bool {
    db9_array_elem_type(data_type).is_some_and(db9_array_eq_element_type_supported)
}

fn db9_array_eq_element_type_supported(data_type: &Db9Type) -> bool {
    db9_text_like_type_supported(data_type)
        || matches!(
            data_type.get_kind(),
            Db9TypeKind::Db9TypeKindBoolean
                | Db9TypeKind::Db9TypeKindInt32
                | Db9TypeKind::Db9TypeKindInt64
                | Db9TypeKind::Db9TypeKindFloat64
                | Db9TypeKind::Db9TypeKindBytes
                | Db9TypeKind::Db9TypeKindTime
                | Db9TypeKind::Db9TypeKindDate
                | Db9TypeKind::Db9TypeKindTimestamp
                | Db9TypeKind::Db9TypeKindTimestamptz
                | Db9TypeKind::Db9TypeKindUuid
                | Db9TypeKind::Db9TypeKindJsonb
                | Db9TypeKind::Db9TypeKindNumeric
        )
        || db9_array_elem_type(data_type).is_some_and(db9_array_eq_element_type_supported)
}

fn db9_type_compatible(left_type: &Db9Type, right_type: &Db9Type) -> bool {
    if db9_text_like_type_supported(left_type) && db9_text_like_type_supported(right_type) {
        return true;
    }
    match (
        db9_array_elem_type(left_type),
        db9_array_elem_type(right_type),
    ) {
        (Some(left_elem), Some(right_elem)) => db9_type_compatible(left_elem, right_elem),
        (None, None) => left_type.get_kind() == right_type.get_kind(),
        _ => false,
    }
}

fn db9_same_array_type(left_type: &Db9Type, right_type: &Db9Type) -> bool {
    matches!(
        (db9_array_elem_type(left_type), db9_array_elem_type(right_type)),
        (Some(left_elem), Some(right_elem)) if db9_type_compatible(left_elem, right_elem)
    )
}

fn db9_one_dimensional_array_type_supported(data_type: &Db9Type) -> bool {
    data_type.get_kind() == Db9TypeKind::Db9TypeKindArray
        && data_type.get_elem_type().get_kind() != Db9TypeKind::Db9TypeKindArray
        && db9_array_type_supported(data_type)
}

fn db9_one_dimensional_array_eq_type_supported(data_type: &Db9Type) -> bool {
    db9_one_dimensional_array_type_supported(data_type) && db9_array_eq_type_supported(data_type)
}

fn db9_same_one_dimensional_array_type(left_type: &Db9Type, right_type: &Db9Type) -> bool {
    db9_one_dimensional_array_type_supported(left_type)
        && db9_same_array_type(left_type, right_type)
}

fn db9_array_element_type_matches(array_type: &Db9Type, elem_type: &Db9Type) -> bool {
    db9_array_elem_type(array_type).is_some_and(|array_elem_type| array_elem_type == elem_type)
}

fn db9_array_eq_any_types_supported(array_type: &Db9Type, needle_type: &Db9Type) -> bool {
    db9_array_elem_type(array_type).is_some_and(|array_elem_type| {
        db9_equality_operand_types_supported(array_elem_type, needle_type)
    })
}

fn db9_same_temporal_compare_type_supported(left_type: &Db9Type, right_type: &Db9Type) -> bool {
    matches!(
        (left_type.get_kind(), right_type.get_kind()),
        (
            Db9TypeKind::Db9TypeKindTimestamp,
            Db9TypeKind::Db9TypeKindTimestamp
        ) | (
            Db9TypeKind::Db9TypeKindTimestamptz,
            Db9TypeKind::Db9TypeKindTimestamptz
        )
    )
}

fn db9_equality_operand_types_supported(left_type: &Db9Type, right_type: &Db9Type) -> bool {
    matches!(
        (left_type.get_kind(), right_type.get_kind()),
        (
            Db9TypeKind::Db9TypeKindBoolean,
            Db9TypeKind::Db9TypeKindBoolean
        ) | (Db9TypeKind::Db9TypeKindBytes, Db9TypeKind::Db9TypeKindBytes)
            | (Db9TypeKind::Db9TypeKindUuid, Db9TypeKind::Db9TypeKindUuid)
            | (Db9TypeKind::Db9TypeKindDate, Db9TypeKind::Db9TypeKindDate)
            | (Db9TypeKind::Db9TypeKindTime, Db9TypeKind::Db9TypeKindTime)
    ) || db9_primitive_numeric_type_supported(left_type)
        && db9_primitive_numeric_type_supported(right_type)
        || db9_text_like_type_supported(left_type) && db9_text_like_type_supported(right_type)
        || db9_same_temporal_compare_type_supported(left_type, right_type)
        || db9_same_array_type(left_type, right_type) && db9_array_eq_type_supported(left_type)
}

fn db9_ordering_operand_types_supported(left_type: &Db9Type, right_type: &Db9Type) -> bool {
    db9_primitive_numeric_type_supported(left_type)
        && db9_primitive_numeric_type_supported(right_type)
        || db9_text_like_type_supported(left_type) && db9_text_like_type_supported(right_type)
        || db9_same_temporal_compare_type_supported(left_type, right_type)
        || matches!(
            (left_type.get_kind(), right_type.get_kind()),
            (Db9TypeKind::Db9TypeKindDate, Db9TypeKind::Db9TypeKindDate)
                | (Db9TypeKind::Db9TypeKindTime, Db9TypeKind::Db9TypeKindTime)
        )
}

fn validate_db9_date_part_request_surface(
    function_name: &str,
    return_type: &Db9Type,
    func_call: &Db9FuncCallExpr,
) -> Result<()> {
    let expected_return = if function_name == "extract" {
        Db9TypeKind::Db9TypeKindNumeric
    } else {
        Db9TypeKind::Db9TypeKindFloat64
    };
    if return_type.get_kind() != expected_return {
        return Err(Error::Other(format!(
            "DB9 function '{}' return type {:?} does not match {:?}",
            function_name,
            return_type.get_kind(),
            expected_return
        )));
    }
    let args = func_call.get_args();
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' is not supported by this codec surface for {} arguments",
            function_name,
            args.len(),
        )));
    }
    let Some(field) = db9_expr_text_constant(&args[0])? else {
        return Err(Error::Other(format!(
            "DB9 function '{}' requires a constant TEXT field for this codec surface",
            function_name
        )));
    };
    let field = field.trim().to_ascii_lowercase();
    let source_kind = db9_expr_type_kind(&args[1]);
    let field_supported = match (function_name, source_kind) {
        ("extract", Db9TypeKind::Db9TypeKindTimestamp) => db9_temporal_date_part_field(&field),
        ("date_part", Db9TypeKind::Db9TypeKindTimestamp) => db9_temporal_date_part_field(&field),
        _ => {
            return Err(Error::Other(format!(
                "DB9 function '{}' does not support {:?} input on this codec surface",
                function_name, source_kind
            )));
        }
    };
    if !field_supported {
        return Err(Error::Other(format!(
            "DB9 function '{}' field '{}' is not supported by this codec surface",
            function_name, field
        )));
    }
    Ok(())
}

fn db9_temporal_date_part_field(field: &str) -> bool {
    matches!(
        field,
        "year"
            | "month"
            | "day"
            | "hour"
            | "minute"
            | "second"
            | "dow"
            | "doy"
            | "week"
            | "quarter"
            | "epoch"
    )
}

fn validate_db9_date_trunc_request_surface(
    return_type: &Db9Type,
    func_call: &Db9FuncCallExpr,
) -> Result<()> {
    if return_type.get_kind() != Db9TypeKind::Db9TypeKindTimestamp {
        return Err(Error::Other(format!(
            "DB9 function 'date_trunc' return type {:?} does not match Db9TypeKindTimestamp",
            return_type.get_kind()
        )));
    }
    let args = func_call.get_args();
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function 'date_trunc' is not supported by this codec surface for {} arguments",
            args.len()
        )));
    }
    let Some(field) = db9_expr_text_constant(&args[0])? else {
        return Err(Error::Other(
            "DB9 function 'date_trunc' requires a constant TEXT field for this codec surface"
                .to_owned(),
        ));
    };
    let field = field.trim().to_ascii_lowercase();
    if !matches!(
        field.as_str(),
        "year" | "month" | "day" | "hour" | "minute" | "second"
    ) {
        return Err(Error::Other(format!(
            "DB9 function 'date_trunc' field '{}' is not supported by this codec surface",
            field
        )));
    }
    let source_kind = db9_expr_type_kind(&args[1]);
    if source_kind != Db9TypeKind::Db9TypeKindTimestamp {
        return Err(Error::Other(format!(
            "DB9 function 'date_trunc' does not support {:?} input on this codec surface",
            source_kind
        )));
    }
    Ok(())
}

fn validate_db9_to_char_request_surface(
    return_type: &Db9Type,
    func_call: &Db9FuncCallExpr,
) -> Result<()> {
    if return_type.get_kind() != Db9TypeKind::Db9TypeKindText {
        return Err(Error::Other(format!(
            "DB9 function 'to_char' return type {:?} does not match Db9TypeKindText",
            return_type.get_kind()
        )));
    }
    let args = func_call.get_args();
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function 'to_char' is not supported by this codec surface for {} arguments",
            args.len()
        )));
    }
    let source_kind = db9_expr_type_kind(&args[0]);
    if source_kind != Db9TypeKind::Db9TypeKindTimestamp {
        return Err(Error::Other(format!(
            "DB9 function 'to_char' does not support {:?} input on this codec surface",
            source_kind
        )));
    }
    let Some(pattern) = db9_expr_text_constant(&args[1])? else {
        return Err(Error::Other(
            "DB9 function 'to_char' requires a constant TEXT pattern for this codec surface"
                .to_owned(),
        ));
    };
    if !db9_to_char_pattern_supported(&pattern) {
        return Err(Error::Other(format!(
            "DB9 function 'to_char' pattern '{}' is not supported by this codec surface",
            pattern
        )));
    }
    Ok(())
}

fn db9_to_char_pattern_supported(pattern: &str) -> bool {
    const TOKENS: [&str; 6] = ["HH24", "YYYY", "MM", "DD", "MI", "SS"];
    let mut i = 0;
    let mut in_quotes = false;
    while i < pattern.len() {
        let rest = &pattern[i..];
        if rest.starts_with('"') {
            in_quotes = !in_quotes;
            i += 1;
            continue;
        }
        if in_quotes {
            let ch = rest.chars().next().expect("non-empty pattern suffix");
            i += ch.len_utf8();
            continue;
        }
        if let Some(token) = TOKENS
            .iter()
            .find(|token| starts_with_to_char_token(rest, token))
        {
            i += token.len();
            continue;
        }
        let ch = rest.chars().next().expect("non-empty pattern suffix");
        if ch.is_ascii_whitespace()
            || matches!(
                ch,
                '-' | '/' | ':' | '.' | ',' | '_' | '(' | ')' | '[' | ']' | '+'
            )
        {
            i += ch.len_utf8();
            continue;
        }
        return false;
    }
    !in_quotes
}

fn starts_with_to_char_token(rest: &str, token: &str) -> bool {
    let rest = rest.as_bytes();
    let token = token.as_bytes();
    rest.len() >= token.len() && rest[..token.len()].eq_ignore_ascii_case(token)
}

fn validate_db9_mod_request_surface(
    return_type: &Db9Type,
    func_call: &Db9FuncCallExpr,
) -> Result<()> {
    let args = func_call.get_args();
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function 'mod' expects 2 args, got {}",
            args.len()
        )));
    }
    let left = db9_expr_type_kind(&args[0]);
    let right = db9_expr_type_kind(&args[1]);
    let expected_return = match (left, right) {
        (Db9TypeKind::Db9TypeKindInt32, Db9TypeKind::Db9TypeKindInt32) => {
            Db9TypeKind::Db9TypeKindInt32
        }
        (Db9TypeKind::Db9TypeKindInt32, Db9TypeKind::Db9TypeKindInt64)
        | (Db9TypeKind::Db9TypeKindInt64, Db9TypeKind::Db9TypeKindInt32)
        | (Db9TypeKind::Db9TypeKindInt64, Db9TypeKind::Db9TypeKindInt64) => {
            Db9TypeKind::Db9TypeKindInt64
        }
        _ => {
            return Err(Error::Other(format!(
                "DB9 function 'mod' does not support {:?} and {:?} on this codec surface",
                left, right
            )));
        }
    };
    let return_kind = return_type.get_kind();
    if return_kind != expected_return {
        return Err(Error::Other(format!(
            "DB9 function 'mod' return type {:?} does not match {:?}",
            return_kind, expected_return
        )));
    }
    Ok(())
}

fn db9_output_type_supported(data_type: &Db9Type) -> bool {
    matches!(
        data_type.get_kind(),
        Db9TypeKind::Db9TypeKindBoolean
            | Db9TypeKind::Db9TypeKindInt32
            | Db9TypeKind::Db9TypeKindInt64
            | Db9TypeKind::Db9TypeKindFloat64
            | Db9TypeKind::Db9TypeKindText
            | Db9TypeKind::Db9TypeKindBytes
            | Db9TypeKind::Db9TypeKindTimestamp
            | Db9TypeKind::Db9TypeKindTimestamptz
            | Db9TypeKind::Db9TypeKindInterval
            | Db9TypeKind::Db9TypeKindUuid
            | Db9TypeKind::Db9TypeKindArray
            | Db9TypeKind::Db9TypeKindJson
            | Db9TypeKind::Db9TypeKindJsonb
            | Db9TypeKind::Db9TypeKindTime
            | Db9TypeKind::Db9TypeKindDate
            | Db9TypeKind::Db9TypeKindNumeric
            | Db9TypeKind::Db9TypeKindName
            | Db9TypeKind::Db9TypeKindVarchar
            | Db9TypeKind::Db9TypeKindUserDefined
    )
}

fn validate_db9_output_type(data_type: &Db9Type) -> Result<()> {
    if !db9_output_type_supported(data_type) {
        return Err(Error::Other(format!(
            "DB9 output type {:?} is not supported by this codec surface",
            data_type.get_kind()
        )));
    }
    if data_type.get_kind() == Db9TypeKind::Db9TypeKindArray {
        validate_db9_output_type(data_type.get_elem_type())?;
    }
    Ok(())
}

fn db9_array_value_matches_elem_type(values: &[StoredValue], elem_type: &Db9Type) -> bool {
    values.iter().all(|value| match value {
        StoredValue::Null => true,
        StoredValue::Array(values) => {
            db9_array_value_matches_elem_type(values, db9_array_next_nested_elem_type(elem_type))
        }
        value => db9_stored_value_matches_type(value, elem_type),
    })
}

fn db9_stored_value_matches_type(value: &StoredValue, data_type: &Db9Type) -> bool {
    match value {
        StoredValue::Null => true,
        StoredValue::Boolean(_) => data_type.get_kind() == Db9TypeKind::Db9TypeKindBoolean,
        StoredValue::Int32(_) => data_type.get_kind() == Db9TypeKind::Db9TypeKindInt32,
        StoredValue::Int64(_) => data_type.get_kind() == Db9TypeKind::Db9TypeKindInt64,
        StoredValue::Float64(_) => data_type.get_kind() == Db9TypeKind::Db9TypeKindFloat64,
        StoredValue::Text(_) => db9_text_like_type_supported(data_type),
        StoredValue::Bytes(_) => data_type.get_kind() == Db9TypeKind::Db9TypeKindBytes,
        StoredValue::Timestamp(_) => matches!(
            data_type.get_kind(),
            Db9TypeKind::Db9TypeKindTimestamp | Db9TypeKind::Db9TypeKindTimestamptz
        ),
        StoredValue::Interval(_) => data_type.get_kind() == Db9TypeKind::Db9TypeKindInterval,
        StoredValue::Uuid(_) => data_type.get_kind() == Db9TypeKind::Db9TypeKindUuid,
        StoredValue::Array(values) => {
            data_type.get_kind() == Db9TypeKind::Db9TypeKindArray
                && db9_array_value_matches_elem_type(values, data_type.get_elem_type())
        }
        StoredValue::Vector(_) => false,
        StoredValue::Json(_) => data_type.get_kind() == Db9TypeKind::Db9TypeKindJson,
        StoredValue::Jsonb(_) => data_type.get_kind() == Db9TypeKind::Db9TypeKindJsonb,
        StoredValue::Time(_) => data_type.get_kind() == Db9TypeKind::Db9TypeKindTime,
        StoredValue::Date(_) => data_type.get_kind() == Db9TypeKind::Db9TypeKindDate,
        StoredValue::Numeric(_) => data_type.get_kind() == Db9TypeKind::Db9TypeKindNumeric,
        StoredValue::Tsvector(_) => data_type.get_kind() == Db9TypeKind::Db9TypeKindTsvector,
        StoredValue::Tsquery(_) => data_type.get_kind() == Db9TypeKind::Db9TypeKindTsquery,
    }
}

fn validate_db9_constant_request_surface(expr: &Db9Expr) -> Result<()> {
    validate_db9_output_type(expr.get_return_type())?;
    let Some(Db9Expr_oneof_expr::Constant(constant)) = expr.expr.as_ref() else {
        return Err(Error::Other(
            "DB9 constant expression is missing payload".to_owned(),
        ));
    };
    let decoded = decode_wire_value(constant.get_value(), expr.get_return_type())?;
    if db9_stored_value_matches_type(&decoded, expr.get_return_type()) {
        return Ok(());
    }
    Err(Error::Other(format!(
        "DB9 constant wire type {} does not match declared return type {:?}",
        decoded.kind_name(),
        expr.get_return_type().get_kind()
    )))
}

fn db9_column_ref_type<'a>(
    table: &'a Db9TableInfo,
    column_ref: &Db9ColumnRefExpr,
) -> Option<&'a Db9Type> {
    find_column_index(table, column_ref.get_column_name())
        .or_else(|| {
            let column_index = column_ref.get_column_index() as usize;
            table.get_columns().get(column_index).map(|_| column_index)
        })
        .map(|index| table.get_columns()[index].get_data_type())
}

fn validate_db9_column_ref_request_surface(
    expr: &Db9Expr,
    column_ref: &Db9ColumnRefExpr,
    table: &Db9TableInfo,
) -> Result<()> {
    validate_db9_output_type(expr.get_return_type())?;
    let Some(column_type) = db9_column_ref_type(table, column_ref) else {
        return Err(Error::Other(format!(
            "DB9 column reference '{}' at index {} does not exist in table metadata",
            column_ref.get_column_name(),
            column_ref.get_column_index()
        )));
    };
    if db9_type_compatible(expr.get_return_type(), column_type) {
        return Ok(());
    }
    Err(Error::Other(format!(
        "DB9 column reference '{}' declared return type {:?} does not match table column type {:?}",
        column_ref.get_column_name(),
        expr.get_return_type().get_kind(),
        column_type.get_kind()
    )))
}

fn validate_db9_expr_request_surface(expr: &Db9Expr, table: &Db9TableInfo) -> Result<()> {
    validate_db9_output_type(expr.get_return_type())?;
    match expr.expr.as_ref() {
        Some(Db9Expr_oneof_expr::Constant(_)) => validate_db9_constant_request_surface(expr),
        Some(Db9Expr_oneof_expr::ColumnRef(column_ref)) => {
            validate_db9_column_ref_request_surface(expr, column_ref, table)
        }
        Some(Db9Expr_oneof_expr::Binary(binary)) => {
            validate_db9_binary_request_surface(expr.get_return_type(), binary, table)
        }
        Some(Db9Expr_oneof_expr::Unary(unary)) => {
            validate_db9_unary_request_surface(expr.get_return_type(), unary, table)
        }
        Some(Db9Expr_oneof_expr::IsNull(is_null)) => {
            if expr.get_return_type().get_kind() != Db9TypeKind::Db9TypeKindBoolean {
                return Err(Error::Other(format!(
                    "DB9 IS NULL expression must return BOOLEAN, got {:?}",
                    expr.get_return_type().get_kind()
                )));
            }
            validate_db9_expr_request_surface(is_null.get_expr(), table)
        }
        Some(Db9Expr_oneof_expr::Cast(_)) => Err(Error::Other(
            "DB9 CAST expressions are not supported by this codec surface".to_owned(),
        )),
        Some(Db9Expr_oneof_expr::FuncCall(func_call)) => {
            validate_db9_function_request_surface(expr.get_return_type(), func_call, table)
        }
        None => Err(Error::Other("DB9 expression is missing payload".to_owned())),
    }
}

fn validate_db9_request_expression_surface(request: &Db9DagRequest) -> Result<()> {
    if request.has_selection() {
        validate_db9_expr_request_surface(request.get_selection(), request.get_table())?;
        if request.get_selection().get_return_type().get_kind() != Db9TypeKind::Db9TypeKindBoolean {
            return Err(Error::Other(format!(
                "DB9 selection expression must return BOOLEAN, got {:?}",
                request.get_selection().get_return_type().get_kind()
            )));
        }
    }
    if request.get_projections().is_empty() {
        for column in request.get_table().get_columns() {
            validate_db9_output_type(column.get_data_type())?;
        }
    }
    for projection in request.get_projections() {
        validate_db9_expr_request_surface(projection.get_expr(), request.get_table())?;
    }
    if request.has_aggregate() {
        return Err(Error::Other(
            DB9_AGGREGATE_LOCAL_ONLY_UNSUPPORTED.to_owned(),
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, Deserialize)]
#[cfg_attr(test, derive(serde::Serialize))]
struct StoredRow {
    values: Vec<StoredValue>,
}

#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[cfg_attr(test, derive(serde::Serialize))]
struct StoredIntervalValue {
    months: i32,
    millis: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[cfg_attr(test, derive(serde::Serialize))]
enum StoredDecimalSpecial {
    NegativeInfinity,
    Infinity,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[cfg_attr(test, derive(serde::Serialize))]
struct StoredDecimal {
    lo: u32,
    mid: u32,
    hi: u32,
    negative: bool,
    scale: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    special: Option<StoredDecimalSpecial>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[cfg_attr(test, derive(serde::Serialize))]
enum StoredValue {
    Null,
    Boolean(bool),
    Int32(i32),
    Int64(i64),
    Float64(f64),
    Text(String),
    Bytes(Vec<u8>),
    Timestamp(i64),
    Interval(StoredIntervalValue),
    Uuid([u8; 16]),
    Array(Vec<StoredValue>),
    Vector(Vec<f64>),
    Json(String),
    Jsonb(String),
    Time(i64),
    Date(i32),
    Numeric(StoredDecimal),
    Tsvector(String),
    Tsquery(String),
}

impl StoredValue {
    fn is_null(&self) -> bool {
        matches!(self, StoredValue::Null)
    }

    fn kind_name(&self) -> &'static str {
        match self {
            StoredValue::Null => "NULL",
            StoredValue::Boolean(_) => "BOOLEAN",
            StoredValue::Int32(_) => "INT32",
            StoredValue::Int64(_) => "INT64",
            StoredValue::Float64(_) => "FLOAT64",
            StoredValue::Text(_) => "TEXT",
            StoredValue::Bytes(_) => "BYTES",
            StoredValue::Timestamp(_) => "TIMESTAMP",
            StoredValue::Interval(_) => "INTERVAL",
            StoredValue::Uuid(_) => "UUID",
            StoredValue::Array(_) => "ARRAY",
            StoredValue::Vector(_) => "VECTOR",
            StoredValue::Json(_) => "JSON",
            StoredValue::Jsonb(_) => "JSONB",
            StoredValue::Time(_) => "TIME",
            StoredValue::Date(_) => "DATE",
            StoredValue::Numeric(_) => "NUMERIC",
            StoredValue::Tsvector(_) => "TSVECTOR",
            StoredValue::Tsquery(_) => "TSQUERY",
        }
    }

    fn as_sql_bool(&self) -> Result<Option<bool>> {
        match self {
            StoredValue::Null => Ok(None),
            StoredValue::Boolean(value) => Ok(Some(*value)),
            other => Err(Error::Other(format!(
                "DB9 expected BOOLEAN expression result, got {}",
                other.kind_name()
            ))),
        }
    }
}

#[derive(Debug, Default, Clone, Copy)]
struct Db9ExecStats {
    scanned_rows: u64,
    returned_rows: u64,
    read_bytes: usize,
    process_nanos: u64,
}

impl Db9ExecStats {
    fn executor_iterations(self, has_index_row_fetch: bool, has_selection: bool) -> u64 {
        let mut iterations = self.scanned_rows;
        if has_index_row_fetch {
            iterations = iterations.saturating_add(self.scanned_rows);
        }
        if has_selection {
            iterations = iterations.saturating_add(self.scanned_rows);
        }
        iterations
    }

    fn collect_executor_inputs(
        self,
        has_index_row_fetch: bool,
        has_selection: bool,
        dest: &mut kvrpcpb::ExecutorInputs,
    ) {
        if has_index_row_fetch {
            dest.set_tikv_coprocessor_executor_work_total_batch_index_scan(
                dest.get_tikv_coprocessor_executor_work_total_batch_index_scan()
                    + self.scanned_rows,
            );
            dest.set_tikv_coprocessor_executor_work_total_batch_table_scan(
                dest.get_tikv_coprocessor_executor_work_total_batch_table_scan()
                    + self.scanned_rows,
            );
        } else {
            dest.set_tikv_coprocessor_executor_work_total_batch_table_scan(
                dest.get_tikv_coprocessor_executor_work_total_batch_table_scan()
                    + self.scanned_rows,
            );
        }
        if has_selection {
            dest.set_tikv_coprocessor_executor_work_total_batch_selection(
                dest.get_tikv_coprocessor_executor_work_total_batch_selection() + self.scanned_rows,
            );
        }
    }

    fn collect_scan_summary(self, dest: &mut ExecSummary) {
        dest.time_processed_ns = self.process_nanos.min(usize::MAX as u64) as usize;
        dest.num_produced_rows = self.returned_rows.min(usize::MAX as u64) as usize;
        dest.num_iterations = self.scanned_rows.min(usize::MAX as u64) as usize;
    }
}

/// Minimal DB9 cop handler for the MVP table scan path.
pub struct Db9DagHandler<S: Snapshot, A = StubAccessor<CloudStore<S>>>
where
    A: RegionStorageAccessor<Storage = CloudStore<S>>,
{
    req: Db9DagRequest,
    scan_prefix: Vec<u8>,
    max_resp_size: u64,
    extra_storage_accessor: Option<A>,
    scan_limiter: Option<ScanLimiterRef>,
    quota_limiter: Arc<QuotaLimiter>,
    scanner_snap: Option<S>,
    row_fetch_snap: Option<S>,
    req_ctx: ReqContext,
    row_fetch_store: Option<CloudStore<S>>,
    scanner: Option<RangesScanner<TikvStorage<CloudStore<S>>, ApiV1>>,
    exec_stats: Db9ExecStats,
}

impl<S: Snapshot, A> Db9DagHandler<S, A>
where
    A: RegionStorageAccessor<Storage = CloudStore<S>>,
{
    pub fn new(
        req: Db9DagRequest,
        snap: S,
        req_ctx: &ReqContext,
        max_resp_size: u64,
        extra_storage_accessor: Option<A>,
        scan_limiter: Option<ScanLimiterRef>,
        quota_limiter: Arc<QuotaLimiter>,
    ) -> Result<Self> {
        Ok(Self {
            scan_prefix: expected_scan_prefix(&req)?,
            max_resp_size,
            extra_storage_accessor,
            scan_limiter,
            quota_limiter,
            req,
            scanner_snap: Some(snap.clone()),
            row_fetch_snap: Some(snap),
            req_ctx: req_ctx.clone(),
            row_fetch_store: None,
            scanner: None,
            exec_stats: Db9ExecStats::default(),
        })
    }

    fn validate_request(&self) -> Result<()> {
        validate_codec_version(self.req.get_codec_version())?;
        validate_db9_request_expression_surface(&self.req)?;
        match self.req.get_scan().get_kind() {
            Db9ScanKind::Db9ScanKindTable => self.validate_aggregate_request(),
            Db9ScanKind::Db9ScanKindIndex
            | Db9ScanKind::Db9ScanKindIndexRange
            | Db9ScanKind::Db9ScanKindIndexBoundedRange
            | Db9ScanKind::Db9ScanKindInList => {
                self.validate_index_scan_request()?;
                self.validate_aggregate_request()
            }
            _ => Err(Error::Other(TABLE_SCAN_REQUIRED.to_owned())),
        }
    }

    fn validate_index_scan_request(&self) -> Result<()> {
        if !self.req.get_scan().get_require_row_fetch() {
            return Err(Error::Other(INDEX_SCAN_ROW_FETCH_REQUIRED.to_owned()));
        }
        if self.req_ctx.context.get_isolation_level() != kvrpcpb::IsolationLevel::Si
            || self.req_ctx.context.get_stale_read()
            || self.req_ctx.context.get_replica_read()
        {
            return Err(Error::Other(INDEX_SCAN_ROW_FETCH_LOCAL_SI_ONLY.to_owned()));
        }
        find_index_info(&self.req)?;
        Ok(())
    }

    fn validate_aggregate_request(&self) -> Result<()> {
        if !self.req.has_aggregate() {
            return Ok(());
        }
        if self.req.has_limit() {
            return Err(Error::Other(DB9_AGGREGATE_LIMIT_UNSUPPORTED.to_owned()));
        }
        if !self.req.get_projections().is_empty() {
            return Err(Error::Other(
                DB9_AGGREGATE_PROJECTION_UNSUPPORTED.to_owned(),
            ));
        }

        let aggregate = self.req.get_aggregate();
        if aggregate.get_mode() != Db9AggregateMode::Db9AggregateModePartialOnly {
            return Err(Error::Other(format!(
                "DB9 aggregate mode {:?} is not supported",
                aggregate.get_mode()
            )));
        }
        for group_key in aggregate.get_group_keys() {
            validate_partial_group_key_expr(group_key)?;
        }
        if aggregate.get_aggregates().is_empty() {
            return Err(Error::Other(
                "DB9 aggregate request must include at least one aggregate".to_owned(),
            ));
        }

        for spec in aggregate.get_aggregates() {
            validate_partial_aggregate_spec(spec)?;
        }
        Ok(())
    }

    fn limit(&self) -> Result<Option<usize>> {
        if !self.req.has_limit() {
            return Ok(None);
        }
        usize::try_from(self.req.get_limit().get_limit())
            .map(Some)
            .map_err(|_| Error::Other("DB9 limit exceeds usize".to_owned()))
    }

    fn scanner(&mut self) -> Result<&mut RangesScanner<TikvStorage<CloudStore<S>>, ApiV1>> {
        if self.scanner.is_none() {
            let snap = self
                .scanner_snap
                .take()
                .ok_or_else(|| Error::Other("DB9 scanner was already initialized".to_owned()))?;
            let store = CloudStore::new(
                snap,
                self.req_ctx.txn_start_ts.into_inner(),
                self.req_ctx.bypass_locks.clone(),
                !self.req_ctx.context.get_not_fill_cache(),
            );
            self.scanner = Some(RangesScanner::new(RangesScannerOptions {
                storage: TikvStorage::new(store, false),
                ranges: self
                    .req_ctx
                    .ranges
                    .clone()
                    .into_iter()
                    .map(|range| Range::from_pb_range(range, false))
                    .collect(),
                scan_backward_in_range: self.req.get_scan().get_desc(),
                is_key_only: false,
            }));
        }
        Ok(self.scanner.as_mut().unwrap())
    }

    fn uses_index_row_fetch(&self) -> bool {
        matches!(
            self.req.get_scan().get_kind(),
            Db9ScanKind::Db9ScanKindIndex
                | Db9ScanKind::Db9ScanKindIndexRange
                | Db9ScanKind::Db9ScanKindIndexBoundedRange
                | Db9ScanKind::Db9ScanKindInList
        )
    }

    fn row_fetch_store(&mut self) -> Result<&mut CloudStore<S>> {
        if self.row_fetch_store.is_none() {
            let snap = self.row_fetch_snap.take().ok_or_else(|| {
                Error::Other("DB9 row fetch store was already initialized".to_owned())
            })?;
            self.row_fetch_store = Some(CloudStore::new(
                snap,
                self.req_ctx.txn_start_ts.into_inner(),
                self.req_ctx.bypass_locks.clone(),
                !self.req_ctx.context.get_not_fill_cache(),
            ));
        }
        Ok(self.row_fetch_store.as_mut().unwrap())
    }

    fn apply_exec_stats(&mut self, out: &Db9SelectResponse) {
        self.exec_stats.scanned_rows = out.get_stats().get_scanned_rows();
        self.exec_stats.returned_rows = out.get_stats().get_returned_rows();
    }

    async fn fetch_row_for_index_entry(
        &mut self,
        index_key: &[u8],
        index_value: &[u8],
    ) -> Result<Vec<u8>> {
        let table_row_key =
            build_table_row_key_from_index_entry(&self.req, index_key, index_value)?;
        let extra_storage_accessor = self.extra_storage_accessor.clone();
        let row_fetch_store = self.row_fetch_store()?;
        let (snapshot_row_key, row_bytes) = fetch_row_from_store_or_region_storage(
            row_fetch_store,
            extra_storage_accessor.as_ref(),
            &table_row_key,
        )
        .await?;
        row_bytes.ok_or_else(|| {
            let pk_bytes = extract_pk_bytes_from_index_entry(&self.req, index_key, index_value)
                .unwrap_or_default();
            Error::Other(format!(
                "{INDEX_SCAN_ROW_FETCH_FAILED}; db_id={} table_id={} index_id={} index_key={} index_value={} pk_bytes={} row_key={} snapshot_row_key={}",
                self.req.get_db_id(),
                self.req.get_table().get_table_id(),
                self.req.get_scan().get_index_id(),
                hex::encode(index_key),
                hex::encode(index_value),
                hex::encode(&pk_bytes),
                hex::encode(&table_row_key),
                hex::encode(&snapshot_row_key),
            ))
        })
    }
}

fn build_point_key_range(raw_key: &[u8]) -> KeyRange {
    let mut range = KeyRange::default();
    let mut end = raw_key.to_vec();
    convert_to_prefix_next(&mut end);
    range.set_start(raw_key.to_vec());
    range.set_end(end);
    range
}

fn fetch_row_from_store<S: Store>(
    store: &mut S,
    table_row_key: &[u8],
) -> Result<(Vec<u8>, Option<Vec<u8>>)> {
    let snapshot_row_key = store
        .get_kvengine_snap()
        .as_ref()
        .map(|snap| encode_snapshot_scoped_txn_raw_key(snap.get_start_key(), table_row_key))
        .unwrap_or_else(|| table_row_key.to_vec());
    let row_bytes = store.incremental_get(&Key::from_raw(&snapshot_row_key))?;
    Ok((snapshot_row_key, row_bytes))
}

async fn fetch_row_from_store_or_region_storage<S, A>(
    store: &mut S,
    accessor: Option<&A>,
    table_row_key: &[u8],
) -> Result<(Vec<u8>, Option<Vec<u8>>)>
where
    S: Store,
    A: RegionStorageAccessor,
    A::Storage: Store,
{
    let local = fetch_row_from_store(store, table_row_key)?;
    if local.1.is_some() || accessor.is_none() {
        return Ok(local);
    }
    fetch_row_from_region_storage(accessor.unwrap(), table_row_key).await
}

async fn fetch_row_from_region_storage<A>(
    accessor: &A,
    table_row_key: &[u8],
) -> Result<(Vec<u8>, Option<Vec<u8>>)>
where
    A: RegionStorageAccessor,
    A::Storage: Store,
{
    let key = Key::from_raw(table_row_key);
    let region = match accessor.find_region_by_key(key.as_encoded()).await {
        FindRegionResult::Found {
            region,
            role: StateRole::Leader,
        } => region,
        FindRegionResult::Found { region, role } => {
            return Err(Error::Other(format!(
                "DB9 row fetch requires local leader region access for row_key={}, found role {:?} in region {}",
                hex::encode(table_row_key),
                role,
                region.get_id(),
            )));
        }
        FindRegionResult::NotFound { next_region_start } => {
            return Err(Error::Other(format!(
                "DB9 row fetch could not locate a local region for row_key={}, next_region_start={}",
                hex::encode(table_row_key),
                next_region_start.map(hex::encode).unwrap_or_default(),
            )));
        }
    };

    let mut storage = accessor
        .get_local_region_storage(&region, &[build_point_key_range(table_row_key)])
        .await
        .map_err(Error::from)?;
    fetch_row_from_store(&mut storage, table_row_key)
}

async fn apply_scan_limiter(
    scan_limiter: Option<ScanLimiterRef>,
    batch_bytes: usize,
) -> Result<()> {
    if let Some(limiter) = scan_limiter {
        limiter.on_batch(batch_bytes).await.map_err(Error::from)?;
    }
    Ok(())
}

fn decode_stored_row(data: &[u8]) -> Result<StoredRow> {
    bincode::deserialize(data)
        .map_err(|err| Error::Other(format!("failed to decode DB9 row: {err}")))
}

fn encode_response_row(table: &Db9TableInfo, row: StoredRow) -> Result<Db9Row> {
    let mut out = Db9Row::default();
    // Old rows can still carry trailing values for columns that no longer
    // exist in the current schema, while rows written before an ADD COLUMN can
    // be shorter. Full-row responses must still match the current schema width.
    for (value, column) in row
        .values
        .into_iter()
        .chain(std::iter::repeat(StoredValue::Null))
        .zip(table.get_columns().iter())
    {
        out.mut_values()
            .push(encode_response_value(value, column.get_data_type())?);
    }
    Ok(out)
}

fn encode_projected_row(projections: &[Db9NamedExpr], values: Vec<StoredValue>) -> Result<Db9Row> {
    if values.len() != projections.len() {
        return Err(Error::Other(format!(
            "DB9 projected row width {} does not match projection width {}",
            values.len(),
            projections.len()
        )));
    }

    let mut out = Db9Row::default();
    for (value, projection) in values.into_iter().zip(projections.iter()) {
        out.mut_values().push(encode_response_value(
            value,
            projection.get_expr().get_return_type(),
        )?);
    }
    Ok(out)
}

fn db9_array_text_needs_quotes(value: &str) -> bool {
    value.is_empty()
        || value.eq_ignore_ascii_case("NULL")
        || value
            .chars()
            .any(|ch| matches!(ch, '{' | '}' | ',' | '"' | '\\') || ch.is_ascii_whitespace())
}

fn escape_db9_array_text(value: &str) -> String {
    value.replace('\\', "\\\\").replace('"', "\\\"")
}

fn stored_scalar_text(value: &StoredValue, data_type: &Db9Type) -> Result<String> {
    match (value, data_type.get_kind()) {
        (StoredValue::Uuid(bytes), Db9TypeKind::Db9TypeKindUuid) => {
            Ok(uuid::Uuid::from_bytes(*bytes).to_string())
        }
        (StoredValue::Json(value), Db9TypeKind::Db9TypeKindJson) => Ok(value.clone()),
        (StoredValue::Jsonb(value), Db9TypeKind::Db9TypeKindJsonb) => Ok(value.clone()),
        (StoredValue::Array(values), Db9TypeKind::Db9TypeKindArray) => {
            stored_array_text(values, data_type.get_elem_type(), 0)
        }
        (StoredValue::Numeric(value), Db9TypeKind::Db9TypeKindNumeric) => {
            Ok(stored_decimal_to_string(value))
        }
        (other, _) => stored_value_to_string(other),
    }
}

fn db9_array_next_nested_elem_type(elem_type: &Db9Type) -> &Db9Type {
    match elem_type.get_kind() {
        Db9TypeKind::Db9TypeKindArray => elem_type.get_elem_type(),
        _ => elem_type,
    }
}

fn array_text_recursion_depth_error() -> Error {
    Error::Other("array value is too deep".to_owned())
}

fn stored_array_element_text(
    value: &StoredValue,
    elem_type: &Db9Type,
    depth: usize,
) -> Result<String> {
    if depth >= MAX_ARRAY_RECURSION_DEPTH {
        return Err(array_text_recursion_depth_error());
    }

    if matches!(value, StoredValue::Null) {
        return Ok("NULL".to_owned());
    }

    if let StoredValue::Array(values) = value {
        return stored_array_text(
            values,
            db9_array_next_nested_elem_type(elem_type),
            depth + 1,
        );
    }

    let raw = stored_scalar_text(value, elem_type)?;
    if db9_array_text_needs_quotes(&raw) {
        Ok(format!("\"{}\"", escape_db9_array_text(&raw)))
    } else {
        Ok(raw)
    }
}

fn stored_array_text(values: &[StoredValue], elem_type: &Db9Type, depth: usize) -> Result<String> {
    if depth >= MAX_ARRAY_RECURSION_DEPTH {
        return Err(array_text_recursion_depth_error());
    }

    let rendered = values
        .iter()
        .map(|value| stored_array_element_text(value, elem_type, depth))
        .collect::<Result<Vec<_>>>()?;
    Ok(format!("{{{}}}", rendered.join(",")))
}

fn encode_response_value(value: StoredValue, data_type: &Db9Type) -> Result<Db9Value> {
    if !db9_stored_value_matches_type(&value, data_type) {
        return Err(Error::Other(format!(
            "DB9 response value type {} cannot be encoded as {:?}",
            value.kind_name(),
            data_type.get_kind()
        )));
    }

    let mut out = Db9Value::default();
    match value {
        StoredValue::Null => out.set_null_value(Db9Null::default()),
        StoredValue::Boolean(value) => out.set_bool_value(value),
        StoredValue::Int32(value) => out.set_int32_value(value),
        StoredValue::Int64(value) => out.set_int64_value(value),
        StoredValue::Float64(value) => out.set_float64_value(value),
        StoredValue::Text(value) => out.set_text_value(value),
        StoredValue::Bytes(value) => out.set_bytes_value(value),
        StoredValue::Timestamp(value) => match data_type.get_kind() {
            Db9TypeKind::Db9TypeKindTimestamp => out.set_timestamp_value(value),
            Db9TypeKind::Db9TypeKindTimestamptz => out.set_timestamptz_value(value),
            other => {
                return Err(Error::Other(format!(
                    "DB9 timestamp value cannot be encoded as {:?}",
                    other
                )));
            }
        },
        StoredValue::Time(value) => match data_type.get_kind() {
            Db9TypeKind::Db9TypeKindTime => out.set_int64_value(value),
            other => {
                return Err(Error::Other(format!(
                    "DB9 time value cannot be encoded as {:?}",
                    other
                )));
            }
        },
        StoredValue::Date(value) => match data_type.get_kind() {
            Db9TypeKind::Db9TypeKindDate => out.set_int32_value(value),
            other => {
                return Err(Error::Other(format!(
                    "DB9 date value cannot be encoded as {:?}",
                    other
                )));
            }
        },
        StoredValue::Interval(StoredIntervalValue { months, millis }) => match data_type.get_kind()
        {
            Db9TypeKind::Db9TypeKindInterval => {
                let mut interval = kvproto::db9_coprocessor::Db9IntervalValue::default();
                interval.set_months(months);
                interval.set_millis(millis);
                out.set_interval_value(interval);
            }
            other => {
                return Err(Error::Other(format!(
                    "DB9 interval value cannot be encoded as {:?}",
                    other
                )));
            }
        },
        StoredValue::Uuid(bytes) => match data_type.get_kind() {
            Db9TypeKind::Db9TypeKindUuid => {
                out.set_bytes_value(bytes.to_vec());
            }
            other => {
                return Err(Error::Other(format!(
                    "DB9 uuid value cannot be encoded as {:?}",
                    other
                )));
            }
        },
        StoredValue::Array(values) => match data_type.get_kind() {
            Db9TypeKind::Db9TypeKindArray => {
                out.set_text_value(stored_array_text(&values, data_type.get_elem_type(), 0)?);
            }
            other => {
                return Err(Error::Other(format!(
                    "DB9 array value cannot be encoded as {:?}",
                    other
                )));
            }
        },
        StoredValue::Vector(values) => {
            return Err(Error::Other(format!(
                "DB9 value type vector is not supported yet ({} elements)",
                values.len()
            )));
        }
        StoredValue::Json(value) => match data_type.get_kind() {
            Db9TypeKind::Db9TypeKindJson => out.set_text_value(value),
            other => {
                return Err(Error::Other(format!(
                    "DB9 json value cannot be encoded as {:?}",
                    other
                )));
            }
        },
        StoredValue::Jsonb(value) => match data_type.get_kind() {
            Db9TypeKind::Db9TypeKindJsonb => out.set_bytes_value(encode_jsonb_wire_bytes(&value)?),
            other => {
                return Err(Error::Other(format!(
                    "DB9 jsonb value cannot be encoded as {:?}",
                    other
                )));
            }
        },
        StoredValue::Numeric(value) => match data_type.get_kind() {
            Db9TypeKind::Db9TypeKindNumeric => out.set_text_value(stored_decimal_to_string(&value)),
            other => {
                return Err(Error::Other(format!(
                    "DB9 numeric value cannot be encoded as {:?}",
                    other
                )));
            }
        },
        StoredValue::Tsvector(_) => {
            return Err(Error::Other(
                "DB9 value type tsvector is not supported yet".to_owned(),
            ));
        }
        StoredValue::Tsquery(_) => {
            return Err(Error::Other(
                "DB9 value type tsquery is not supported yet".to_owned(),
            ));
        }
    }
    Ok(out)
}

fn decode_db9_array_text_item(raw: &str) -> Result<(String, bool)> {
    let trimmed = raw.trim();
    if !trimmed.starts_with('"') {
        return Ok((trimmed.to_owned(), false));
    }

    let Some(inner) = trimmed
        .strip_prefix('"')
        .and_then(|value| value.strip_suffix('"'))
    else {
        return Err(Error::Other(format!("invalid DB9 array literal '{}'", raw)));
    };

    let mut decoded = String::new();
    let mut escape_next = false;
    for ch in inner.chars() {
        if escape_next {
            decoded.push(ch);
            escape_next = false;
            continue;
        }
        if ch == '\\' {
            escape_next = true;
        } else {
            decoded.push(ch);
        }
    }
    if escape_next {
        decoded.push('\\');
    }

    Ok((decoded, true))
}

fn parse_db9_array_text_items(value: &str) -> Result<Vec<(String, bool)>> {
    let trimmed = value.trim();
    if !trimmed.starts_with('{') || !trimmed.ends_with('}') {
        return Err(Error::Other(format!(
            "invalid DB9 array literal '{}'",
            value
        )));
    }

    let inner = &trimmed[1..trimmed.len() - 1];
    if inner.is_empty() {
        return Ok(Vec::new());
    }

    let mut result = Vec::new();
    let mut current = String::new();
    let mut in_quotes = false;
    let mut escape_next = false;
    let mut brace_depth = 0usize;

    for ch in inner.chars() {
        if escape_next {
            current.push(ch);
            escape_next = false;
            continue;
        }

        if in_quotes {
            current.push(ch);
            match ch {
                '\\' => escape_next = true,
                '"' => in_quotes = false,
                _ => {}
            }
            continue;
        }

        match ch {
            '"' => {
                in_quotes = true;
                current.push(ch);
            }
            '{' => {
                brace_depth += 1;
                current.push(ch);
            }
            '}' => {
                if brace_depth == 0 {
                    return Err(Error::Other(format!(
                        "invalid DB9 array literal '{}'",
                        value
                    )));
                }
                brace_depth -= 1;
                current.push(ch);
            }
            ',' if brace_depth == 0 => {
                result.push(decode_db9_array_text_item(&current)?);
                current.clear();
            }
            other => current.push(other),
        }
    }

    if in_quotes || brace_depth != 0 {
        return Err(Error::Other(format!(
            "invalid DB9 array literal '{}'",
            value
        )));
    }

    if !current.is_empty() || inner.ends_with(',') {
        result.push(decode_db9_array_text_item(&current)?);
    }

    Ok(result)
}

fn parse_db9_time_micros(value: &str) -> Result<i64> {
    let parsed = chrono::NaiveTime::parse_from_str(value.trim(), "%H:%M:%S%.f")
        .or_else(|_| chrono::NaiveTime::parse_from_str(value.trim(), "%H:%M:%S"))
        .map_err(|_| Error::Other(format!("invalid DB9 time literal '{}'", value)))?;
    Ok(i64::from(parsed.num_seconds_from_midnight()) * 1_000_000
        + i64::from(parsed.nanosecond() / 1_000))
}

fn parse_db9_boolean_literal(value: &str) -> Result<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "t" | "true" | "1" | "yes" | "on" => Ok(true),
        "f" | "false" | "0" | "no" | "off" => Ok(false),
        _ => Err(Error::Other(format!(
            "invalid DB9 boolean literal '{}'",
            value
        ))),
    }
}

fn decode_text_array_item_value(value: &str, expected_type: &Db9Type) -> Result<StoredValue> {
    match expected_type.get_kind() {
        Db9TypeKind::Db9TypeKindBoolean => {
            Ok(StoredValue::Boolean(parse_db9_boolean_literal(value)?))
        }
        Db9TypeKind::Db9TypeKindInt32 => value
            .trim()
            .parse::<i32>()
            .map(StoredValue::Int32)
            .map_err(|_| Error::Other(format!("invalid DB9 integer literal '{}'", value))),
        Db9TypeKind::Db9TypeKindInt64 => value
            .trim()
            .parse::<i64>()
            .map(StoredValue::Int64)
            .map_err(|_| Error::Other(format!("invalid DB9 bigint literal '{}'", value))),
        Db9TypeKind::Db9TypeKindFloat64 => value
            .trim()
            .parse::<f64>()
            .map(StoredValue::Float64)
            .map_err(|_| Error::Other(format!("invalid DB9 double precision literal '{}'", value))),
        _ => decode_text_wire_value(value, expected_type),
    }
}

fn decode_text_wire_value(value: &str, expected_type: &Db9Type) -> Result<StoredValue> {
    match expected_type.get_kind() {
        Db9TypeKind::Db9TypeKindNumeric => Ok(StoredValue::Numeric(parse_stored_decimal(value)?)),
        Db9TypeKind::Db9TypeKindUuid => {
            let parsed = uuid::Uuid::parse_str(value.trim())
                .map_err(|_| Error::Other(format!("invalid DB9 uuid literal '{}'", value)))?;
            Ok(StoredValue::Uuid(*parsed.as_bytes()))
        }
        Db9TypeKind::Db9TypeKindJson => {
            serde_json::from_str::<serde_json::Value>(value).map_err(|err| {
                Error::Other(format!("invalid DB9 json literal '{}': {err}", value))
            })?;
            Ok(StoredValue::Json(value.to_owned()))
        }
        Db9TypeKind::Db9TypeKindJsonb => {
            let parsed: serde_json::Value = serde_json::from_str(value).map_err(|err| {
                Error::Other(format!("invalid DB9 jsonb literal '{}': {err}", value))
            })?;
            Ok(StoredValue::Jsonb(parsed.to_string()))
        }
        Db9TypeKind::Db9TypeKindArray => {
            let values = parse_db9_array_text_items(value)?
                .into_iter()
                .map(|(item, quoted)| {
                    if !quoted && item.eq_ignore_ascii_case("NULL") {
                        Ok(StoredValue::Null)
                    } else {
                        decode_text_array_item_value(&item, expected_type.get_elem_type())
                    }
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(StoredValue::Array(values))
        }
        Db9TypeKind::Db9TypeKindTime => Ok(StoredValue::Time(parse_db9_time_micros(value)?)),
        Db9TypeKind::Db9TypeKindDate => Ok(StoredValue::Date(parse_date_days(value)?)),
        Db9TypeKind::Db9TypeKindTimestamp | Db9TypeKind::Db9TypeKindTimestamptz => {
            Ok(StoredValue::Timestamp(parse_timestamp_millis(value)?))
        }
        Db9TypeKind::Db9TypeKindText
        | Db9TypeKind::Db9TypeKindName
        | Db9TypeKind::Db9TypeKindVarchar
        | Db9TypeKind::Db9TypeKindUserDefined => Ok(StoredValue::Text(value.to_owned())),
        other => Err(Error::Other(format!(
            "DB9 text wire value cannot be decoded as {:?}",
            other
        ))),
    }
}

fn encode_jsonb_wire_bytes(value: &str) -> Result<Vec<u8>> {
    serde_json::from_str::<serde_json::Value>(value)
        .map_err(|err| Error::Other(format!("invalid DB9 jsonb payload '{value}': {err}")))?;
    let mut encoded = Vec::with_capacity(DB9_JSONB_TEXT_MAGIC.len() + value.len());
    encoded.extend_from_slice(DB9_JSONB_TEXT_MAGIC);
    encoded.extend_from_slice(value.as_bytes());
    Ok(encoded)
}

fn decode_jsonb_wire_bytes(value: &[u8]) -> Result<String> {
    if let Some(payload) = value.strip_prefix(DB9_JSONB_TEXT_MAGIC) {
        let text = std::str::from_utf8(payload)
            .map_err(|err| Error::Other(format!("invalid DB9 jsonb text payload: {err}")))?;
        serde_json::from_str::<serde_json::Value>(text)
            .map_err(|err| Error::Other(format!("invalid DB9 jsonb payload '{text}': {err}")))?;
        return Ok(text.to_owned());
    }

    if let Some(payload) = value.strip_prefix(DB9_JSONB_BINARY_MAGIC) {
        let parsed: serde_json::Value = rmp_serde::from_slice(payload)
            .map_err(|err| Error::Other(format!("invalid DB9 jsonb binary payload: {err}")))?;
        return Ok(parsed.to_string());
    }

    let text = std::str::from_utf8(value)
        .map_err(|err| Error::Other(format!("invalid DB9 jsonb utf8 payload: {err}")))?;
    let parsed: serde_json::Value = serde_json::from_str(text)
        .map_err(|err| Error::Other(format!("invalid DB9 jsonb payload '{text}': {err}")))?;
    Ok(parsed.to_string())
}

fn encode_database_data_prefix(db_id: u64) -> Vec<u8> {
    let mut key = Vec::with_capacity(DB9_DATA_PREFIX.len() + 8 + 1);
    key.extend_from_slice(DB9_DATA_PREFIX);
    key.extend_from_slice(&db_id.to_be_bytes());
    key.push(b'_');
    key
}

fn encode_table_data_prefix(db_id: u64, table_id: u64) -> Vec<u8> {
    let mut key = encode_database_data_prefix(db_id);
    key.extend_from_slice(DB9_TABLE_DATA_PREFIX);
    key.extend_from_slice(&table_id.to_be_bytes());
    key.push(b'_');
    key
}

fn encode_table_data_key(db_id: u64, table_id: u64, row_key: &[u8]) -> Vec<u8> {
    let mut key = encode_table_data_prefix(db_id, table_id);
    key.extend_from_slice(row_key);
    key
}

fn encode_snapshot_scoped_txn_raw_key(snapshot_start_key: &[u8], raw_key: &[u8]) -> Vec<u8> {
    if let Some(prefix) = ApiV2::get_keyspace_prefix(snapshot_start_key) {
        let mut scoped_key = Vec::with_capacity(prefix.len() + raw_key.len());
        scoped_key.extend_from_slice(prefix);
        scoped_key.extend_from_slice(raw_key);
        scoped_key
    } else {
        raw_key.to_vec()
    }
}

fn encode_index_key_prefix(db_id: u64, table_id: u64, index_id: u64) -> Vec<u8> {
    let mut key = encode_database_data_prefix(db_id);
    key.extend_from_slice(DB9_TABLE_INDEX_PREFIX);
    key.extend_from_slice(&table_id.to_be_bytes());
    key.push(b'_');
    key.extend_from_slice(&index_id.to_be_bytes());
    key.push(b'_');
    key
}

fn expected_scan_prefix(request: &Db9DagRequest) -> Result<Vec<u8>> {
    match request.get_scan().get_kind() {
        Db9ScanKind::Db9ScanKindTable => Ok(encode_table_data_prefix(
            request.get_db_id(),
            request.get_table().get_table_id(),
        )),
        Db9ScanKind::Db9ScanKindIndex
        | Db9ScanKind::Db9ScanKindIndexRange
        | Db9ScanKind::Db9ScanKindIndexBoundedRange
        | Db9ScanKind::Db9ScanKindInList => {
            find_index_info(request)?;
            Ok(encode_index_key_prefix(
                request.get_db_id(),
                request.get_table().get_table_id(),
                request.get_scan().get_index_id(),
            ))
        }
        _ => Err(Error::Other(TABLE_SCAN_REQUIRED.to_owned())),
    }
}

#[cfg(test)]
pub(crate) fn test_encode_table_data_key(db_id: u64, table_id: u64, row_key: &[u8]) -> Vec<u8> {
    encode_table_data_key(db_id, table_id, row_key)
}

#[cfg(test)]
pub(crate) fn test_encode_snapshot_scoped_txn_raw_key(
    snapshot_start_key: &[u8],
    raw_key: &[u8],
) -> Vec<u8> {
    encode_snapshot_scoped_txn_raw_key(snapshot_start_key, raw_key)
}

#[cfg(test)]
pub(crate) fn test_encode_index_key(
    db_id: u64,
    table_id: u64,
    index_id: u64,
    values: Vec<TestStoredValue>,
    pk_bytes: Option<&[u8]>,
) -> Vec<u8> {
    let mut key = encode_index_key_prefix(db_id, table_id, index_id);
    for value in values {
        test_encode_index_value(value, &mut key);
    }
    if let Some(pk_bytes) = pk_bytes {
        key.push(INDEX_ENTRY_PK_SENTINEL[0]);
        key.extend_from_slice(pk_bytes);
    }
    key
}

#[cfg(test)]
pub(crate) fn test_encode_pk_bytes(values: Vec<TestStoredValue>) -> Vec<u8> {
    let mut out = Vec::new();
    for value in values {
        test_encode_index_value(value, &mut out);
    }
    out
}

#[cfg(test)]
pub(crate) fn test_prefix_end(prefix: &[u8]) -> Vec<u8> {
    encode_prefix_end(prefix)
}

#[cfg(test)]
#[allow(dead_code)]
#[derive(Debug, Clone)]
pub(crate) enum TestStoredValue {
    Null,
    Boolean(bool),
    Int32(i32),
    Int64(i64),
    Float64(f64),
    Timestamp(i64),
    Time(i64),
    Date(i32),
    Text(String),
    Bytes(Vec<u8>),
}

#[cfg(test)]
impl From<TestStoredValue> for StoredValue {
    fn from(value: TestStoredValue) -> Self {
        match value {
            TestStoredValue::Null => StoredValue::Null,
            TestStoredValue::Boolean(value) => StoredValue::Boolean(value),
            TestStoredValue::Int32(value) => StoredValue::Int32(value),
            TestStoredValue::Int64(value) => StoredValue::Int64(value),
            TestStoredValue::Float64(value) => StoredValue::Float64(value),
            TestStoredValue::Timestamp(value) => StoredValue::Timestamp(value),
            TestStoredValue::Time(value) => StoredValue::Time(value),
            TestStoredValue::Date(value) => StoredValue::Date(value),
            TestStoredValue::Text(value) => StoredValue::Text(value),
            TestStoredValue::Bytes(value) => StoredValue::Bytes(value),
        }
    }
}

#[cfg(test)]
pub(crate) fn test_encode_row(values: Vec<TestStoredValue>) -> Vec<u8> {
    let row = StoredRow {
        values: values.into_iter().map(StoredValue::from).collect(),
    };
    bincode::serialize(&row).expect("DB9 test row encoding should succeed")
}

#[cfg(test)]
fn test_encode_index_value(value: TestStoredValue, out: &mut Vec<u8>) {
    use tikv_util::codec::number::NumberEncoder;

    match value {
        TestStoredValue::Null => out.push(0x00),
        TestStoredValue::Boolean(value) => {
            out.push(0x01);
            out.push(u8::from(value));
        }
        TestStoredValue::Int32(value) => {
            out.push(0x01);
            out.extend_from_slice(&(((value as u32) ^ 0x8000_0000).to_be_bytes()));
        }
        TestStoredValue::Int64(value) => {
            out.push(0x01);
            out.encode_i64(value)
                .expect("DB9 test int64 encoding should succeed");
        }
        TestStoredValue::Float64(value) => {
            out.push(0x01);
            out.encode_f64(value)
                .expect("DB9 test float64 encoding should succeed");
        }
        TestStoredValue::Timestamp(_) => {
            panic!("DB9 test timestamp values are not supported in index keys");
        }
        TestStoredValue::Time(_) => {
            panic!("DB9 test time values are not supported in index keys");
        }
        TestStoredValue::Date(_) => {
            panic!("DB9 test date values are not supported in index keys");
        }
        TestStoredValue::Text(value) => {
            out.push(0x01);
            test_encode_db9_var_bytes_payload(value.as_bytes(), out);
        }
        TestStoredValue::Bytes(value) => {
            out.push(0x01);
            test_encode_db9_var_bytes_payload(&value, out);
        }
    }
}

#[cfg(test)]
fn test_encode_db9_var_bytes_payload(value: &[u8], out: &mut Vec<u8>) {
    out.push(u8::from(!value.is_empty()));
    if value.is_empty() {
        return;
    }

    let mut encoded = 0;
    for chunk in value.chunks(8) {
        out.extend_from_slice(chunk);
        if chunk.len() != 8 {
            out.resize(out.len() + (8 - chunk.len()), 0);
        }
        encoded += chunk.len();
        out.push(if encoded == value.len() {
            chunk.len() as u8
        } else {
            9
        });
    }
}

#[cfg(test)]
fn encode_prefix_end(prefix: &[u8]) -> Vec<u8> {
    let mut end = prefix.to_vec();
    for idx in (0..end.len()).rev() {
        if end[idx] != 0xFF {
            end[idx] = end[idx].wrapping_add(1);
            end.truncate(idx + 1);
            return end;
        }
    }

    let mut end = prefix.to_vec();
    end.push(0xFF);
    end
}

#[cfg(test)]
#[test]
fn snapshot_scoped_txn_raw_key_adds_keyspace_prefix_from_snapshot_bounds() {
    let raw_key = b"d_\0\0\0\0\0\0\0\x01_t_demo".to_vec();
    let snapshot_start_key = ApiV2::get_txn_keyspace_prefix(42);

    let scoped = encode_snapshot_scoped_txn_raw_key(&snapshot_start_key, &raw_key);

    let mut expected = snapshot_start_key;
    expected.extend_from_slice(&raw_key);
    assert_eq!(scoped, expected);
}

#[cfg(test)]
#[test]
fn snapshot_scoped_txn_raw_key_leaves_unprefixed_snapshots_unchanged() {
    let raw_key = b"d_\0\0\0\0\0\0\0\x01_t_demo".to_vec();

    let scoped = encode_snapshot_scoped_txn_raw_key(b"", &raw_key);

    assert_eq!(scoped, raw_key);
}

#[cfg(test)]
#[derive(Clone)]
struct FixtureRegionStorageAccessor {
    raw_key: Vec<u8>,
    region: kvproto::metapb::Region,
    original_region_id: Option<u64>,
    data: std::collections::BTreeMap<Key, Vec<u8>>,
}

#[cfg(test)]
#[async_trait]
impl RegionStorageAccessor for FixtureRegionStorageAccessor {
    type Storage = crate::storage::txn::FixtureStore;

    async fn find_region_by_key(&self, key: &[u8]) -> FindRegionResult {
        assert_eq!(key, Key::from_raw(&self.raw_key).as_encoded());
        FindRegionResult::with_found(self.region.clone(), StateRole::Leader)
    }

    async fn get_local_region_storage(
        &self,
        region: &kvproto::metapb::Region,
        key_ranges: &[KeyRange],
    ) -> tidb_query_common::storage::Result<Self::Storage> {
        assert_eq!(region.get_id(), self.region.get_id());
        assert_eq!(key_ranges.len(), 1);
        assert_eq!(key_ranges[0].get_start(), self.raw_key.as_slice());
        let mut end = self.raw_key.clone();
        convert_to_prefix_next(&mut end);
        assert_eq!(key_ranges[0].get_end(), end.as_slice());
        Ok(crate::storage::txn::FixtureStore::new(
            self.data
                .iter()
                .map(|(key, value)| (key.clone(), Ok(value.clone())))
                .collect(),
        ))
    }

    fn get_original_region_id(&self) -> Option<u64> {
        self.original_region_id
    }
}

#[cfg(test)]
#[test]
fn codec_version_zero_is_rejected() {
    let err = validate_codec_version(0).unwrap_err();
    assert!(
        err.to_string()
            .contains("unsupported DB9 codec_version 0, expected 1")
    );
    validate_codec_version(1).unwrap();
}

#[cfg(test)]
#[test]
fn row_fetch_uses_region_storage_accessor() {
    let raw_key = b"d_\0\0\0\0\0\0\0\x01_t_demo".to_vec();
    let mut data = std::collections::BTreeMap::new();
    data.insert(Key::from_raw(&raw_key), b"row".to_vec());
    let accessor = FixtureRegionStorageAccessor {
        raw_key: raw_key.clone(),
        region: kvproto::metapb::Region {
            id: 7,
            ..Default::default()
        },
        original_region_id: Some(7),
        data,
    };

    let (snapshot_row_key, row_bytes) =
        futures::executor::block_on(fetch_row_from_region_storage(&accessor, &raw_key)).unwrap();

    assert_eq!(snapshot_row_key, raw_key);
    assert_eq!(row_bytes, Some(b"row".to_vec()));
}

#[cfg(test)]
#[derive(Clone)]
struct PanicRegionStorageAccessor;

#[cfg(test)]
#[async_trait]
impl RegionStorageAccessor for PanicRegionStorageAccessor {
    type Storage = crate::storage::txn::FixtureStore;

    async fn find_region_by_key(&self, _key: &[u8]) -> FindRegionResult {
        panic!("unexpected region lookup for local row fetch hit");
    }

    async fn get_local_region_storage(
        &self,
        _region: &kvproto::metapb::Region,
        _key_ranges: &[KeyRange],
    ) -> tidb_query_common::storage::Result<Self::Storage> {
        panic!("unexpected region storage fetch for local row fetch hit");
    }
}

#[cfg(test)]
#[test]
fn row_fetch_prefers_local_store_before_region_storage() {
    let raw_key = b"d_\0\0\0\0\0\0\0\x01_t_demo".to_vec();
    let mut data = std::collections::BTreeMap::new();
    data.insert(Key::from_raw(&raw_key), Ok(b"row".to_vec()));
    let mut store = crate::storage::txn::FixtureStore::new(data);

    let (snapshot_row_key, row_bytes) =
        futures::executor::block_on(fetch_row_from_store_or_region_storage(
            &mut store,
            Some(&PanicRegionStorageAccessor),
            &raw_key,
        ))
        .unwrap();

    assert_eq!(snapshot_row_key, raw_key);
    assert_eq!(row_bytes, Some(b"row".to_vec()));
}

#[cfg(test)]
#[test]
fn row_fetch_allows_cross_region_storage_accessor() {
    let raw_key = b"d_\0\0\0\0\0\0\0\x01_t_demo".to_vec();
    let mut data = std::collections::BTreeMap::new();
    data.insert(Key::from_raw(&raw_key), b"row".to_vec());
    let accessor = FixtureRegionStorageAccessor {
        raw_key: raw_key.clone(),
        region: kvproto::metapb::Region {
            id: 8,
            ..Default::default()
        },
        original_region_id: Some(7),
        data,
    };

    let (snapshot_row_key, row_bytes) =
        futures::executor::block_on(fetch_row_from_region_storage(&accessor, &raw_key)).unwrap();

    assert_eq!(snapshot_row_key, raw_key);
    assert_eq!(row_bytes, Some(b"row".to_vec()));
}

#[cfg(test)]
#[test]
fn response_size_tracker_matches_protobuf_compute_size() {
    let mut response = Db9SelectResponse::default();
    response.mut_stats().set_scanned_keys(3);
    response.mut_stats().set_scanned_rows(2);
    response.mut_stats().set_decoded_rows(2);
    response.mut_stats().set_returned_rows(2);
    response.mut_warnings().push("warn-1".to_owned());
    response.mut_warnings().push("warn-2".to_owned());

    let mut tracker = Db9ResponseSizeTracker::with_response_metadata(&response);

    let mut first_value = Db9Value::default();
    first_value.set_text_value("alpha".to_owned());
    let mut first_row = Db9Row::default();
    first_row.mut_values().push(first_value);
    tracker.add_row(&first_row);
    response.mut_rows().push(first_row);

    let mut second_value = Db9Value::default();
    second_value.set_int64_value(42);
    let mut second_row = Db9Row::default();
    second_row.mut_values().push(second_value);
    tracker.add_row(&second_row);
    response.mut_rows().push(second_row);

    let total_size = tracker.total_size(&response);
    assert_eq!(total_size, response.compute_size() as u64);
    assert!(response.compute_size() as u64 > total_size - 1);
}

#[cfg(test)]
#[test]
fn response_size_tracker_incrementally_accounts_for_warnings() {
    let response = Db9SelectResponse::default();
    let mut tracker = Db9ResponseSizeTracker::with_response_metadata(&response);
    tracker.add_warning("warn-1");
    tracker.add_warning("warn-2");

    let expected = db9_length_delimited_field_size("warn-1".len() as u32)
        .saturating_add(db9_length_delimited_field_size("warn-2".len() as u32));
    assert_eq!(tracker.warnings_size, expected);
}

#[cfg(test)]
fn test_db9_grouped_count_request() -> Db9DagRequest {
    let mut request = Db9DagRequest::default();
    let mut aggregate = kvproto::db9_coprocessor::Db9AggregatePlan::default();
    aggregate.set_mode(Db9AggregateMode::Db9AggregateModePartialOnly);
    aggregate
        .mut_group_keys()
        .push(test_db9_column_expr(0, Db9TypeKind::Db9TypeKindInt64));

    let mut spec = kvproto::db9_coprocessor::Db9AggregateSpec::default();
    spec.set_function_name("COUNT".to_owned());
    spec.mut_partial_state_types()
        .push(test_db9_type(Db9TypeKind::Db9TypeKindInt64));
    aggregate.mut_aggregates().push(spec);

    request.set_aggregate(aggregate);
    request
}

#[cfg(test)]
#[test]
fn grouped_partial_aggregate_size_tracker_counts_rows_before_serialization() {
    let request = test_db9_grouped_count_request();
    let response = Db9SelectResponse::default();
    let response_size_tracker = Db9ResponseSizeTracker::with_response_metadata(&response);
    let mut grouped_size_tracker = GroupedPartialAggregateSizeTracker::default();
    let mut group_state = PartialAggregateGroupState::new(
        request.get_aggregate().get_aggregates(),
        vec![StoredValue::Int64(7)],
    )
    .unwrap();
    group_state.states = vec![PartialAggregateState::Count(3)];

    grouped_size_tracker
        .refresh_group(&request, &mut group_state)
        .unwrap();

    assert!(group_state.estimated_row_size > 0);
    assert_eq!(
        grouped_size_tracker.total_size(&response_size_tracker, &response),
        response_size_tracker
            .total_size(&response)
            .saturating_add(group_state.estimated_row_size)
    );
}

#[cfg(test)]
#[test]
fn grouped_partial_aggregate_size_tracker_replaces_prior_estimate_for_existing_group() {
    let request = test_db9_grouped_count_request();
    let response = Db9SelectResponse::default();
    let response_size_tracker = Db9ResponseSizeTracker::with_response_metadata(&response);
    let mut grouped_size_tracker = GroupedPartialAggregateSizeTracker::default();
    let mut group_state = PartialAggregateGroupState::new(
        request.get_aggregate().get_aggregates(),
        vec![StoredValue::Int64(7)],
    )
    .unwrap();

    group_state.states = vec![PartialAggregateState::Count(1)];
    grouped_size_tracker
        .refresh_group(&request, &mut group_state)
        .unwrap();

    group_state.states = vec![PartialAggregateState::Count(i64::MAX)];
    grouped_size_tracker
        .refresh_group(&request, &mut group_state)
        .unwrap();

    assert_eq!(
        grouped_size_tracker.estimated_rows_size,
        group_state.estimated_row_size
    );
    assert_eq!(
        grouped_size_tracker.total_size(&response_size_tracker, &response),
        response_size_tracker
            .total_size(&response)
            .saturating_add(group_state.estimated_row_size)
    );
}

#[cfg(test)]
#[test]
fn grouped_partial_aggregate_early_size_guard_uses_existing_error_contract() {
    let request = test_db9_grouped_count_request();
    let response = Db9SelectResponse::default();
    let response_size_tracker = Db9ResponseSizeTracker::with_response_metadata(&response);
    let mut grouped_size_tracker = GroupedPartialAggregateSizeTracker::default();
    let mut group_state = PartialAggregateGroupState::new(
        request.get_aggregate().get_aggregates(),
        vec![StoredValue::Int64(7)],
    )
    .unwrap();
    group_state.states = vec![PartialAggregateState::Count(3)];
    grouped_size_tracker
        .refresh_group(&request, &mut group_state)
        .unwrap();

    let response_size = grouped_size_tracker.total_size(&response_size_tracker, &response);
    let err = ensure_db9_response_size_within_limit(response_size, response_size.saturating_sub(1))
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("exceeds coprocessor max_resp_size"),
        "unexpected error: {}",
        err
    );
}

#[cfg(test)]
#[test]
fn partial_aggregate_int_states_report_overflow_instead_of_wrapping() {
    let table = test_db9_table(&[Db9TypeKind::Db9TypeKindInt64]);
    let row = StoredRow {
        values: vec![StoredValue::Int64(1)],
    };

    let count_spec = test_db9_aggregate_spec("COUNT", None, &[Db9TypeKind::Db9TypeKindInt64]);
    let mut count_state = PartialAggregateState::Count(i64::MAX);
    let err = count_state.update(&count_spec, &table, &row).unwrap_err();
    assert!(
        err.to_string().contains("COUNT partial state overflowed"),
        "unexpected error: {}",
        err
    );

    let sum_spec = test_db9_aggregate_spec(
        "SUM",
        Some(test_db9_column_expr(0, Db9TypeKind::Db9TypeKindInt64)),
        &[Db9TypeKind::Db9TypeKindInt64],
    );
    let mut sum_state = PartialAggregateState::SumInt64(Some(i64::MAX));
    let err = sum_state.update(&sum_spec, &table, &row).unwrap_err();
    assert!(
        err.to_string()
            .contains("SUM(int8) partial state overflowed"),
        "unexpected error: {}",
        err
    );

    let avg_spec = test_db9_aggregate_spec(
        "AVG",
        Some(test_db9_column_expr(0, Db9TypeKind::Db9TypeKindInt64)),
        &[
            Db9TypeKind::Db9TypeKindFloat64,
            Db9TypeKind::Db9TypeKindInt64,
        ],
    );
    let mut avg_state = PartialAggregateState::AvgFloat64 {
        sum: 0.0,
        count: i64::MAX,
    };
    let err = avg_state.update(&avg_spec, &table, &row).unwrap_err();
    assert!(
        err.to_string().contains("AVG partial count overflowed"),
        "unexpected error: {}",
        err
    );
}

#[cfg(test)]
fn test_db9_type(kind: Db9TypeKind) -> Db9Type {
    let mut data_type = Db9Type::default();
    data_type.set_kind(kind);
    data_type
}

#[cfg(test)]
fn test_db9_array_type(elem_kind: Db9TypeKind) -> Db9Type {
    let mut data_type = test_db9_type(Db9TypeKind::Db9TypeKindArray);
    data_type.set_elem_type(test_db9_type(elem_kind));
    data_type
}

#[cfg(test)]
fn test_db9_array_column_expr(index: u32, elem_kind: Db9TypeKind) -> Db9Expr {
    let mut expr = Db9Expr::default();
    expr.set_return_type(test_db9_array_type(elem_kind));
    let mut column = kvproto::db9_coprocessor::Db9ColumnRefExpr::default();
    column.set_column_index(index);
    column.set_column_name(format!("c{index}"));
    expr.set_column_ref(column);
    expr
}

#[cfg(test)]
fn test_db9_array_func_expr(
    function_name: &str,
    return_type: Db9Type,
    args: Vec<Db9Expr>,
) -> Db9Expr {
    let mut expr = Db9Expr::default();
    expr.set_return_type(return_type);
    expr.set_func_call(test_db9_func_call(function_name, args));
    expr
}

#[cfg(test)]
fn test_db9_text_const_expr(value: &str) -> Db9Expr {
    let mut expr = Db9Expr::default();
    expr.set_return_type(test_db9_type(Db9TypeKind::Db9TypeKindText));
    let mut constant = kvproto::db9_coprocessor::Db9ConstantExpr::default();
    let mut wire = Db9Value::default();
    wire.set_text_value(value.to_owned());
    constant.set_value(wire);
    expr.set_constant(constant);
    expr
}

#[cfg(test)]
fn test_db9_bool_const_expr(value: bool) -> Db9Expr {
    let mut expr = Db9Expr::default();
    expr.set_return_type(test_db9_type(Db9TypeKind::Db9TypeKindBoolean));
    let mut constant = kvproto::db9_coprocessor::Db9ConstantExpr::default();
    let mut wire = Db9Value::default();
    wire.set_bool_value(value);
    constant.set_value(wire);
    expr.set_constant(constant);
    expr
}

#[cfg(test)]
fn test_db9_int32_const_expr(value: i32) -> Db9Expr {
    let mut expr = Db9Expr::default();
    expr.set_return_type(test_db9_type(Db9TypeKind::Db9TypeKindInt32));
    let mut constant = kvproto::db9_coprocessor::Db9ConstantExpr::default();
    let mut wire = Db9Value::default();
    wire.set_int32_value(value);
    constant.set_value(wire);
    expr.set_constant(constant);
    expr
}

#[cfg(test)]
fn test_db9_float64_const_expr(value: f64) -> Db9Expr {
    let mut expr = Db9Expr::default();
    expr.set_return_type(test_db9_type(Db9TypeKind::Db9TypeKindFloat64));
    let mut constant = kvproto::db9_coprocessor::Db9ConstantExpr::default();
    let mut wire = Db9Value::default();
    wire.set_float64_value(value);
    constant.set_value(wire);
    expr.set_constant(constant);
    expr
}

#[cfg(test)]
fn test_db9_null_const_expr(kind: Db9TypeKind) -> Db9Expr {
    let mut expr = Db9Expr::default();
    expr.set_return_type(test_db9_type(kind));
    let mut constant = kvproto::db9_coprocessor::Db9ConstantExpr::default();
    let mut wire = Db9Value::default();
    wire.set_null_value(Db9Null::default());
    constant.set_value(wire);
    expr.set_constant(constant);
    expr
}

#[cfg(test)]
fn test_db9_numeric_const_expr(value: &str) -> Db9Expr {
    let mut expr = Db9Expr::default();
    expr.set_return_type(test_db9_type(Db9TypeKind::Db9TypeKindNumeric));
    let mut constant = kvproto::db9_coprocessor::Db9ConstantExpr::default();
    let mut wire = Db9Value::default();
    wire.set_text_value(value.to_owned());
    constant.set_value(wire);
    expr.set_constant(constant);
    expr
}

#[cfg(test)]
fn test_db9_timestamp_const_expr(value: i64) -> Db9Expr {
    let mut expr = Db9Expr::default();
    expr.set_return_type(test_db9_type(Db9TypeKind::Db9TypeKindTimestamp));
    let mut constant = kvproto::db9_coprocessor::Db9ConstantExpr::default();
    let mut wire = Db9Value::default();
    wire.set_timestamp_value(value);
    constant.set_value(wire);
    expr.set_constant(constant);
    expr
}

#[cfg(test)]
fn test_db9_date_const_expr(value: i32) -> Db9Expr {
    let mut expr = Db9Expr::default();
    expr.set_return_type(test_db9_type(Db9TypeKind::Db9TypeKindDate));
    let mut constant = kvproto::db9_coprocessor::Db9ConstantExpr::default();
    let mut wire = Db9Value::default();
    wire.set_int32_value(value);
    constant.set_value(wire);
    expr.set_constant(constant);
    expr
}

#[cfg(test)]
fn test_db9_func_call(function_name: &str, args: Vec<Db9Expr>) -> Db9FuncCallExpr {
    let mut func_call = Db9FuncCallExpr::default();
    func_call.set_function_name(function_name.to_owned());
    func_call.set_args(args.into());
    func_call
}

#[cfg(test)]
fn test_db9_func_expr(
    function_name: &str,
    return_kind: Db9TypeKind,
    args: Vec<Db9Expr>,
) -> Db9Expr {
    let mut expr = Db9Expr::default();
    expr.set_return_type(test_db9_type(return_kind));
    expr.set_func_call(test_db9_func_call(function_name, args));
    expr
}

#[cfg(test)]
fn test_db9_binary_expr(
    op: Db9BinaryOp,
    return_kind: Db9TypeKind,
    left: Db9Expr,
    right: Db9Expr,
) -> Db9Expr {
    let mut expr = Db9Expr::default();
    expr.set_return_type(test_db9_type(return_kind));
    let mut binary = kvproto::db9_coprocessor::Db9BinaryExpr::default();
    binary.set_left(left);
    binary.set_op(op);
    binary.set_right(right);
    expr.set_binary(binary);
    expr
}

#[cfg(test)]
fn test_db9_projection_request(expr: Db9Expr) -> Db9DagRequest {
    let mut request = Db9DagRequest::default();
    request.set_table(test_db9_table_for_expr(&expr));
    let mut projection = Db9NamedExpr::default();
    projection.set_output_name("out".to_owned());
    projection.set_expr(expr);
    request.mut_projections().push(projection);
    request
}

#[cfg(test)]
fn test_db9_table_for_expr(expr: &Db9Expr) -> Db9TableInfo {
    let mut columns = Vec::new();
    collect_test_db9_column_refs(expr, &mut columns);

    let mut table = Db9TableInfo::default();
    for (idx, column) in columns.into_iter().enumerate() {
        let (name, data_type) = column.unwrap_or_else(|| {
            (
                format!("c{idx}"),
                test_db9_type(Db9TypeKind::Db9TypeKindInt64),
            )
        });
        let mut column_info = kvproto::db9_coprocessor::Db9ColumnInfo::default();
        column_info.set_name(name);
        column_info.set_data_type(data_type);
        table.mut_columns().push(column_info);
    }
    table
}

#[cfg(test)]
fn collect_test_db9_column_refs(expr: &Db9Expr, columns: &mut Vec<Option<(String, Db9Type)>>) {
    match expr.expr.as_ref() {
        Some(Db9Expr_oneof_expr::ColumnRef(column_ref)) => {
            let index = column_ref.get_column_index() as usize;
            if columns.len() <= index {
                columns.resize_with(index + 1, || None);
            }
            columns[index].get_or_insert_with(|| {
                (
                    column_ref.get_column_name().to_owned(),
                    expr.get_return_type().clone(),
                )
            });
        }
        Some(Db9Expr_oneof_expr::Binary(binary)) => {
            collect_test_db9_column_refs(binary.get_left(), columns);
            collect_test_db9_column_refs(binary.get_right(), columns);
        }
        Some(Db9Expr_oneof_expr::Unary(unary)) => {
            collect_test_db9_column_refs(unary.get_operand(), columns);
        }
        Some(Db9Expr_oneof_expr::Cast(cast)) => {
            collect_test_db9_column_refs(cast.get_expr(), columns);
        }
        Some(Db9Expr_oneof_expr::FuncCall(func_call)) => {
            for arg in func_call.get_args() {
                collect_test_db9_column_refs(arg, columns);
            }
        }
        Some(Db9Expr_oneof_expr::IsNull(is_null)) => {
            collect_test_db9_column_refs(is_null.get_expr(), columns);
        }
        Some(Db9Expr_oneof_expr::Constant(_)) | None => {}
    }
}

#[cfg(test)]
#[test]
fn request_surface_rejects_leaf_type_confusion_before_execution() {
    let mut bad_constant = test_db9_text_const_expr("not-used");
    let mut constant = kvproto::db9_coprocessor::Db9ConstantExpr::default();
    let mut wire = Db9Value::default();
    wire.set_int64_value(7);
    constant.set_value(wire);
    bad_constant.set_constant(constant);

    let err = validate_db9_request_expression_surface(&test_db9_projection_request(bad_constant))
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("does not match declared return type"),
        "unexpected error: {}",
        err
    );

    let mut request =
        test_db9_projection_request(test_db9_column_expr(0, Db9TypeKind::Db9TypeKindText));
    request.set_table(test_db9_table(&[Db9TypeKind::Db9TypeKindInt64]));
    let err = validate_db9_request_expression_surface(&request).unwrap_err();
    assert!(
        err.to_string().contains("does not match table column type"),
        "unexpected error: {}",
        err
    );
}

#[cfg(test)]
#[test]
fn request_surface_rejects_unsupported_output_types_before_execution() {
    let mut full_row = Db9DagRequest::default();
    full_row.set_table(test_db9_table(&[Db9TypeKind::Db9TypeKindTsvector]));
    let err = validate_db9_request_expression_surface(&full_row).unwrap_err();
    assert!(
        err.to_string().contains("not supported"),
        "unexpected error: {}",
        err
    );

    let mut expr = test_db9_text_const_expr("a");
    expr.set_return_type(test_db9_type(Db9TypeKind::Db9TypeKindTsquery));
    let err =
        validate_db9_request_expression_surface(&test_db9_projection_request(expr)).unwrap_err();
    assert!(
        err.to_string().contains("not supported"),
        "unexpected error: {}",
        err
    );
}

#[cfg(test)]
#[test]
fn request_surface_rejects_is_null_return_type_mismatch() {
    let mut is_null_expr = Db9Expr::default();
    is_null_expr.set_return_type(test_db9_type(Db9TypeKind::Db9TypeKindText));
    let mut is_null = kvproto::db9_coprocessor::Db9IsNullExpr::default();
    is_null.set_expr(test_db9_text_const_expr("a"));
    is_null_expr.set_is_null(is_null);

    let err = validate_db9_request_expression_surface(&test_db9_projection_request(is_null_expr))
        .unwrap_err();
    assert!(
        err.to_string().contains("must return BOOLEAN"),
        "unexpected error: {}",
        err
    );
}

#[cfg(test)]
#[test]
fn request_surface_rejects_unpaired_functions_and_operators() {
    for (function_name, return_kind) in [
        ("lower", Db9TypeKind::Db9TypeKindText),
        ("upper", Db9TypeKind::Db9TypeKindText),
        ("concat", Db9TypeKind::Db9TypeKindText),
        ("concat_ws", Db9TypeKind::Db9TypeKindText),
        ("lpad", Db9TypeKind::Db9TypeKindText),
        ("format", Db9TypeKind::Db9TypeKindText),
        ("array_to_string", Db9TypeKind::Db9TypeKindText),
        ("encode", Db9TypeKind::Db9TypeKindText),
        ("jsonb_set", Db9TypeKind::Db9TypeKindJsonb),
        ("jsonb_insert", Db9TypeKind::Db9TypeKindJsonb),
        ("jsonb_strip_nulls", Db9TypeKind::Db9TypeKindJsonb),
        ("jsonb_exists", Db9TypeKind::Db9TypeKindBoolean),
        ("__db9_json_arrow", Db9TypeKind::Db9TypeKindJsonb),
        ("__db9_json_contains", Db9TypeKind::Db9TypeKindBoolean),
        ("__db9_array_contains", Db9TypeKind::Db9TypeKindBoolean),
        ("__db9_array_contained_by", Db9TypeKind::Db9TypeKindBoolean),
        ("__db9_array_overlap", Db9TypeKind::Db9TypeKindBoolean),
        ("regexp_replace", Db9TypeKind::Db9TypeKindText),
        ("regexp_match", Db9TypeKind::Db9TypeKindArray),
        ("regexp_matches", Db9TypeKind::Db9TypeKindArray),
        ("regexp_split_to_array", Db9TypeKind::Db9TypeKindArray),
        ("starts_with", Db9TypeKind::Db9TypeKindBoolean),
        ("to_hex", Db9TypeKind::Db9TypeKindText),
        ("random", Db9TypeKind::Db9TypeKindFloat64),
        ("clock_timestamp", Db9TypeKind::Db9TypeKindTimestamptz),
        ("gen_random_uuid", Db9TypeKind::Db9TypeKindUuid),
        ("uuid_generate_v4", Db9TypeKind::Db9TypeKindUuid),
        ("uuidv7", Db9TypeKind::Db9TypeKindUuid),
        ("db9_unknown_function", Db9TypeKind::Db9TypeKindText),
    ] {
        let return_type = match return_kind {
            Db9TypeKind::Db9TypeKindArray => test_db9_array_type(Db9TypeKind::Db9TypeKindText),
            _ => test_db9_type(return_kind),
        };
        let request = test_db9_projection_request(test_db9_array_func_expr(
            function_name,
            return_type,
            vec![],
        ));
        let err = validate_db9_request_expression_surface(&request).unwrap_err();
        assert!(
            err.to_string().contains(function_name),
            "unexpected error for {function_name}: {}",
            err
        );
        assert!(
            err.to_string()
                .contains("not supported by this codec surface"),
            "unexpected error for {function_name}: {}",
            err
        );
    }
}

#[cfg(test)]
#[test]
fn request_surface_rejects_malformed_supported_function_signatures() {
    for request in [
        test_db9_projection_request(test_db9_func_expr(
            "__db9_in_list",
            Db9TypeKind::Db9TypeKindBoolean,
            vec![test_db9_column_expr(0, Db9TypeKind::Db9TypeKindInt64)],
        )),
        test_db9_projection_request(test_db9_func_expr(
            "sign",
            Db9TypeKind::Db9TypeKindInt32,
            vec![test_db9_column_expr(0, Db9TypeKind::Db9TypeKindInt32)],
        )),
        test_db9_projection_request(test_db9_func_expr(
            "sqrt",
            Db9TypeKind::Db9TypeKindFloat64,
            vec![test_db9_column_expr(0, Db9TypeKind::Db9TypeKindNumeric)],
        )),
        test_db9_projection_request(test_db9_func_expr(
            "cbrt",
            Db9TypeKind::Db9TypeKindFloat64,
            vec![test_db9_column_expr(0, Db9TypeKind::Db9TypeKindNumeric)],
        )),
        test_db9_projection_request(test_db9_func_expr(
            "length",
            Db9TypeKind::Db9TypeKindInt32,
            vec![test_db9_column_expr(0, Db9TypeKind::Db9TypeKindUserDefined)],
        )),
        test_db9_projection_request(test_db9_func_expr(
            "width_bucket",
            Db9TypeKind::Db9TypeKindInt32,
            vec![
                test_db9_column_expr(0, Db9TypeKind::Db9TypeKindFloat64),
                test_db9_column_expr(1, Db9TypeKind::Db9TypeKindFloat64),
                test_db9_column_expr(2, Db9TypeKind::Db9TypeKindFloat64),
                test_db9_column_expr(3, Db9TypeKind::Db9TypeKindInt64),
            ],
        )),
    ] {
        let err = validate_db9_request_expression_surface(&request).unwrap_err();
        assert!(
            err.to_string().contains("signature is not supported"),
            "unexpected error: {}",
            err
        );
    }
}

#[cfg(test)]
#[test]
fn request_surface_rejects_json_array_equality_functions() {
    for function_name in ["array_position", "array_remove"] {
        let return_type = if function_name == "array_position" {
            test_db9_type(Db9TypeKind::Db9TypeKindInt32)
        } else {
            test_db9_array_type(Db9TypeKind::Db9TypeKindJson)
        };
        let request = test_db9_projection_request(test_db9_array_func_expr(
            function_name,
            return_type,
            vec![
                test_db9_array_column_expr(0, Db9TypeKind::Db9TypeKindJson),
                test_db9_column_expr(1, Db9TypeKind::Db9TypeKindJson),
            ],
        ));
        let err = validate_db9_request_expression_surface(&request).unwrap_err();
        assert!(
            err.to_string().contains("signature is not supported"),
            "unexpected error for {function_name}: {}",
            err
        );
    }

    for function_name in ["array_position", "array_remove"] {
        let return_type = if function_name == "array_position" {
            test_db9_type(Db9TypeKind::Db9TypeKindInt32)
        } else {
            test_db9_array_type(Db9TypeKind::Db9TypeKindJsonb)
        };
        let request = test_db9_projection_request(test_db9_array_func_expr(
            function_name,
            return_type,
            vec![
                test_db9_array_column_expr(0, Db9TypeKind::Db9TypeKindJsonb),
                test_db9_column_expr(1, Db9TypeKind::Db9TypeKindJsonb),
            ],
        ));
        validate_db9_request_expression_surface(&request).unwrap();
    }

    let array_append = test_db9_projection_request(test_db9_array_func_expr(
        "array_append",
        test_db9_array_type(Db9TypeKind::Db9TypeKindJson),
        vec![
            test_db9_array_column_expr(0, Db9TypeKind::Db9TypeKindJson),
            test_db9_column_expr(1, Db9TypeKind::Db9TypeKindJson),
        ],
    ));
    validate_db9_request_expression_surface(&array_append).unwrap();

    let array_to_string = test_db9_projection_request(test_db9_func_expr(
        "array_to_string",
        Db9TypeKind::Db9TypeKindText,
        vec![
            test_db9_array_column_expr(0, Db9TypeKind::Db9TypeKindJson),
            test_db9_column_expr(1, Db9TypeKind::Db9TypeKindText),
        ],
    ));
    let err = validate_db9_request_expression_surface(&array_to_string).unwrap_err();
    assert!(
        err.to_string()
            .contains("not supported by this codec surface"),
        "unexpected error: {}",
        err
    );
}

#[cfg(test)]
#[test]
fn request_surface_keeps_array_cat_to_one_dimensional_contract() {
    let int_array = test_db9_array_type(Db9TypeKind::Db9TypeKindInt32);
    let mut int_matrix = test_db9_type(Db9TypeKind::Db9TypeKindArray);
    int_matrix.set_elem_type(int_array.clone());

    let array_arg = test_db9_array_column_expr(0, Db9TypeKind::Db9TypeKindInt32);
    let mut matrix_arg = test_db9_column_expr(1, Db9TypeKind::Db9TypeKindArray);
    matrix_arg.set_return_type(int_matrix.clone());

    let one_dimensional = test_db9_projection_request(test_db9_array_func_expr(
        "array_cat",
        int_array.clone(),
        vec![array_arg.clone(), array_arg.clone()],
    ));
    validate_db9_request_expression_surface(&one_dimensional).unwrap();

    for args in [
        vec![array_arg.clone(), matrix_arg.clone()],
        vec![matrix_arg.clone(), array_arg.clone()],
        vec![matrix_arg.clone(), matrix_arg],
    ] {
        let request = test_db9_projection_request(test_db9_array_func_expr(
            "array_cat",
            int_matrix.clone(),
            args,
        ));
        let err = validate_db9_request_expression_surface(&request).unwrap_err();
        assert!(
            err.to_string().contains("signature is not supported"),
            "unexpected error: {}",
            err
        );
    }
}

#[cfg(test)]
#[test]
fn request_surface_rejects_multidimensional_array_element_helpers() {
    let int_array = test_db9_array_type(Db9TypeKind::Db9TypeKindInt32);
    let mut int_matrix = test_db9_type(Db9TypeKind::Db9TypeKindArray);
    int_matrix.set_elem_type(int_array.clone());

    let mut matrix_arg = test_db9_column_expr(0, Db9TypeKind::Db9TypeKindArray);
    matrix_arg.set_return_type(int_matrix.clone());
    let elem_arg = test_db9_array_column_expr(1, Db9TypeKind::Db9TypeKindInt32);

    for (function_name, return_type, args) in [
        (
            "array_position",
            test_db9_type(Db9TypeKind::Db9TypeKindInt32),
            vec![matrix_arg.clone(), elem_arg.clone()],
        ),
        (
            "array_remove",
            int_matrix.clone(),
            vec![matrix_arg.clone(), elem_arg.clone()],
        ),
        (
            "array_append",
            int_matrix.clone(),
            vec![matrix_arg.clone(), elem_arg.clone()],
        ),
        (
            "array_prepend",
            int_matrix.clone(),
            vec![elem_arg, matrix_arg],
        ),
    ] {
        let request =
            test_db9_projection_request(test_db9_array_func_expr(function_name, return_type, args));
        let err = validate_db9_request_expression_surface(&request).unwrap_err();
        assert!(
            err.to_string().contains("signature is not supported"),
            "unexpected error for {function_name}: {}",
            err
        );
    }
}

#[cfg(test)]
#[test]
fn request_surface_validates_sign_pg_return_contract() {
    let int_sign = test_db9_projection_request(test_db9_func_expr(
        "sign",
        Db9TypeKind::Db9TypeKindFloat64,
        vec![test_db9_column_expr(0, Db9TypeKind::Db9TypeKindInt32)],
    ));
    validate_db9_request_expression_surface(&int_sign).unwrap();

    let numeric_sign = test_db9_projection_request(test_db9_func_expr(
        "sign",
        Db9TypeKind::Db9TypeKindNumeric,
        vec![test_db9_column_expr(0, Db9TypeKind::Db9TypeKindNumeric)],
    ));
    validate_db9_request_expression_surface(&numeric_sign).unwrap();
}

#[cfg(test)]
#[test]
fn request_surface_accepts_pg_regex_backrefs_and_rejects_rust_named_captures() {
    let dynamic_pattern = test_db9_projection_request(test_db9_func_expr(
        "__db9_regex_match",
        Db9TypeKind::Db9TypeKindBoolean,
        vec![
            test_db9_column_expr(0, Db9TypeKind::Db9TypeKindText),
            test_db9_column_expr(1, Db9TypeKind::Db9TypeKindText),
        ],
    ));
    let err = validate_db9_request_expression_surface(&dynamic_pattern).unwrap_err();
    assert!(
        err.to_string().contains("constant TEXT pattern"),
        "unexpected error: {}",
        err
    );

    let pg_only_backref = test_db9_projection_request(test_db9_func_expr(
        "__db9_regex_match",
        Db9TypeKind::Db9TypeKindBoolean,
        vec![
            test_db9_column_expr(0, Db9TypeKind::Db9TypeKindText),
            test_db9_text_const_expr(r"(.)\1"),
        ],
    ));
    validate_db9_request_expression_surface(&pg_only_backref).unwrap();

    let rust_named_capture = test_db9_projection_request(test_db9_func_expr(
        "__db9_regex_match",
        Db9TypeKind::Db9TypeKindBoolean,
        vec![
            test_db9_column_expr(0, Db9TypeKind::Db9TypeKindText),
            test_db9_text_const_expr("(?P<x>a)"),
        ],
    ));
    let err = validate_db9_request_expression_surface(&rust_named_capture).unwrap_err();
    assert!(
        err.to_string().contains("invalid embedded option"),
        "unexpected error: {}",
        err
    );

    for pattern in ["[[:<:]]abc[[:>:]]", "^[[:alpha:]]$"] {
        let pg_posix_bracket_pattern = test_db9_projection_request(test_db9_func_expr(
            "__db9_regex_match",
            Db9TypeKind::Db9TypeKindBoolean,
            vec![
                test_db9_column_expr(0, Db9TypeKind::Db9TypeKindText),
                test_db9_text_const_expr(pattern),
            ],
        ));
        let err = validate_db9_request_expression_surface(&pg_posix_bracket_pattern).unwrap_err();
        assert!(
            err.to_string().contains("PostgreSQL bracket expression"),
            "unexpected error for pattern {pattern}: {}",
            err
        );
    }

    let imatch = test_db9_projection_request(test_db9_func_expr(
        "__db9_regex_imatch",
        Db9TypeKind::Db9TypeKindBoolean,
        vec![
            test_db9_column_expr(0, Db9TypeKind::Db9TypeKindText),
            test_db9_text_const_expr("[ae]"),
        ],
    ));
    let err = validate_db9_request_expression_surface(&imatch).unwrap_err();
    assert!(
        err.to_string()
            .contains("not supported by this codec surface"),
        "case-insensitive regex aliases must stay local until CSE matches PostgreSQL regex case arcs: {}",
        err
    );
}

#[cfg(test)]
#[test]
fn request_surface_rejects_cast_expressions() {
    let request = test_db9_projection_request(test_db9_cast_expr(
        test_db9_column_expr(0, Db9TypeKind::Db9TypeKindInt64),
        Db9TypeKind::Db9TypeKindText,
    ));
    let err = validate_db9_request_expression_surface(&request).unwrap_err();
    assert!(
        err.to_string().contains("CAST expressions"),
        "unexpected error: {}",
        err
    );
}

#[cfg(test)]
#[test]
fn request_surface_rejects_aggregate_requests() {
    let request = test_db9_grouped_count_request();
    let err = validate_db9_request_expression_surface(&request).unwrap_err();
    assert!(
        err.to_string()
            .contains("aggregate requests are not supported"),
        "unexpected error: {}",
        err
    );
}

#[cfg(test)]
#[test]
fn request_surface_validates_binary_expression_signatures() {
    let valid_and = test_db9_projection_request(test_db9_binary_expr(
        Db9BinaryOp::Db9BinaryOpAnd,
        Db9TypeKind::Db9TypeKindBoolean,
        test_db9_column_expr(0, Db9TypeKind::Db9TypeKindBoolean),
        test_db9_bool_const_expr(true),
    ));
    validate_db9_request_expression_surface(&valid_and).unwrap();

    let valid_text_equality = test_db9_projection_request(test_db9_binary_expr(
        Db9BinaryOp::Db9BinaryOpEq,
        Db9TypeKind::Db9TypeKindBoolean,
        test_db9_column_expr(0, Db9TypeKind::Db9TypeKindText),
        test_db9_text_const_expr("alpha"),
    ));
    validate_db9_request_expression_surface(&valid_text_equality).unwrap();

    let valid_numeric_ordering = test_db9_projection_request(test_db9_binary_expr(
        Db9BinaryOp::Db9BinaryOpLt,
        Db9TypeKind::Db9TypeKindBoolean,
        test_db9_column_expr(0, Db9TypeKind::Db9TypeKindInt32),
        test_db9_float64_const_expr(1.0),
    ));
    validate_db9_request_expression_surface(&valid_numeric_ordering).unwrap();

    let int_and = test_db9_projection_request(test_db9_binary_expr(
        Db9BinaryOp::Db9BinaryOpAnd,
        Db9TypeKind::Db9TypeKindBoolean,
        test_db9_column_expr(0, Db9TypeKind::Db9TypeKindInt32),
        test_db9_bool_const_expr(true),
    ));
    let err = validate_db9_request_expression_surface(&int_and).unwrap_err();
    assert!(
        err.to_string().contains("requires BOOLEAN operands"),
        "unexpected error: {}",
        err
    );

    let wrong_return = test_db9_projection_request(test_db9_binary_expr(
        Db9BinaryOp::Db9BinaryOpEq,
        Db9TypeKind::Db9TypeKindInt32,
        test_db9_column_expr(0, Db9TypeKind::Db9TypeKindInt32),
        test_db9_int32_const_expr(1),
    ));
    let err = validate_db9_request_expression_surface(&wrong_return).unwrap_err();
    assert!(
        err.to_string().contains("return type"),
        "unexpected error: {}",
        err
    );

    for kind in [Db9TypeKind::Db9TypeKindJson, Db9TypeKind::Db9TypeKindJsonb] {
        let request = test_db9_projection_request(test_db9_binary_expr(
            Db9BinaryOp::Db9BinaryOpEq,
            Db9TypeKind::Db9TypeKindBoolean,
            test_db9_column_expr(0, kind),
            test_db9_column_expr(1, kind),
        ));
        let err = validate_db9_request_expression_surface(&request).unwrap_err();
        assert!(
            err.to_string().contains("does not support"),
            "unexpected error for {kind:?}: {}",
            err
        );
    }

    let json_array_type = test_db9_array_type(Db9TypeKind::Db9TypeKindJson);
    let mut left_json_array = test_db9_column_expr(0, Db9TypeKind::Db9TypeKindArray);
    left_json_array.set_return_type(json_array_type.clone());
    let mut right_json_array = test_db9_column_expr(1, Db9TypeKind::Db9TypeKindArray);
    right_json_array.set_return_type(json_array_type);
    let json_array_equality = test_db9_projection_request(test_db9_binary_expr(
        Db9BinaryOp::Db9BinaryOpEq,
        Db9TypeKind::Db9TypeKindBoolean,
        left_json_array,
        right_json_array,
    ));
    let err = validate_db9_request_expression_surface(&json_array_equality).unwrap_err();
    assert!(
        err.to_string().contains("does not support"),
        "unexpected error: {}",
        err
    );

    let bool_ordering = test_db9_projection_request(test_db9_binary_expr(
        Db9BinaryOp::Db9BinaryOpLt,
        Db9TypeKind::Db9TypeKindBoolean,
        test_db9_column_expr(0, Db9TypeKind::Db9TypeKindBoolean),
        test_db9_bool_const_expr(true),
    ));
    let err = validate_db9_request_expression_surface(&bool_ordering).unwrap_err();
    assert!(
        err.to_string().contains("does not support"),
        "unexpected error: {}",
        err
    );

    let array_ordering = test_db9_projection_request(test_db9_binary_expr(
        Db9BinaryOp::Db9BinaryOpLt,
        Db9TypeKind::Db9TypeKindBoolean,
        test_db9_array_column_expr(0, Db9TypeKind::Db9TypeKindInt32),
        test_db9_array_column_expr(1, Db9TypeKind::Db9TypeKindInt32),
    ));
    let err = validate_db9_request_expression_surface(&array_ordering).unwrap_err();
    assert!(
        err.to_string().contains("does not support"),
        "unexpected error: {}",
        err
    );

    let missing_operator = test_db9_projection_request(test_db9_binary_expr(
        Db9BinaryOp::Db9BinaryOpUnspecified,
        Db9TypeKind::Db9TypeKindBoolean,
        test_db9_column_expr(0, Db9TypeKind::Db9TypeKindBoolean),
        test_db9_bool_const_expr(true),
    ));
    let err = validate_db9_request_expression_surface(&missing_operator).unwrap_err();
    assert!(
        err.to_string().contains("missing operator"),
        "unexpected error: {}",
        err
    );
}

#[cfg(test)]
#[test]
fn request_surface_validates_unary_operand_types() {
    let valid = test_db9_projection_request(test_db9_unary_expr(
        Db9UnaryOp::Db9UnaryOpNot,
        Db9TypeKind::Db9TypeKindBoolean,
        test_db9_bool_const_expr(true),
    ));
    validate_db9_request_expression_surface(&valid).unwrap();

    let valid_neg = test_db9_projection_request(test_db9_unary_expr(
        Db9UnaryOp::Db9UnaryOpNeg,
        Db9TypeKind::Db9TypeKindInt32,
        test_db9_int32_const_expr(1),
    ));
    validate_db9_request_expression_surface(&valid_neg).unwrap();

    let valid_pos = test_db9_projection_request(test_db9_unary_expr(
        Db9UnaryOp::Db9UnaryOpPos,
        Db9TypeKind::Db9TypeKindFloat64,
        test_db9_float64_const_expr(1.0),
    ));
    validate_db9_request_expression_surface(&valid_pos).unwrap();

    let invalid_not = test_db9_projection_request(test_db9_unary_expr(
        Db9UnaryOp::Db9UnaryOpNot,
        Db9TypeKind::Db9TypeKindBoolean,
        test_db9_int32_const_expr(1),
    ));
    let err = validate_db9_request_expression_surface(&invalid_not).unwrap_err();
    assert!(
        err.to_string().contains("requires BOOLEAN operand"),
        "unexpected error: {}",
        err
    );

    let invalid_not_return = test_db9_projection_request(test_db9_unary_expr(
        Db9UnaryOp::Db9UnaryOpNot,
        Db9TypeKind::Db9TypeKindInt32,
        test_db9_bool_const_expr(true),
    ));
    let err = validate_db9_request_expression_surface(&invalid_not_return).unwrap_err();
    assert!(
        err.to_string().contains("return type"),
        "unexpected error: {}",
        err
    );

    let invalid_neg = test_db9_projection_request(test_db9_unary_expr(
        Db9UnaryOp::Db9UnaryOpNeg,
        Db9TypeKind::Db9TypeKindInt32,
        test_db9_text_const_expr("x"),
    ));
    let err = validate_db9_request_expression_surface(&invalid_neg).unwrap_err();
    assert!(
        err.to_string().contains("primitive numeric operand"),
        "unexpected error: {}",
        err
    );

    let invalid_neg_return = test_db9_projection_request(test_db9_unary_expr(
        Db9UnaryOp::Db9UnaryOpNeg,
        Db9TypeKind::Db9TypeKindFloat64,
        test_db9_int32_const_expr(1),
    ));
    let err = validate_db9_request_expression_surface(&invalid_neg_return).unwrap_err();
    assert!(
        err.to_string().contains("return type"),
        "unexpected error: {}",
        err
    );

    let missing_operator = test_db9_projection_request(test_db9_unary_expr(
        Db9UnaryOp::Db9UnaryOpUnspecified,
        Db9TypeKind::Db9TypeKindInt32,
        test_db9_int32_const_expr(1),
    ));
    let err = validate_db9_request_expression_surface(&missing_operator).unwrap_err();
    assert!(
        err.to_string().contains("missing operator"),
        "unexpected error: {}",
        err
    );
}

#[cfg(test)]
#[test]
fn request_surface_validates_temporal_pushdown_contract() {
    for request in [
        test_db9_projection_request(test_db9_func_expr(
            "extract",
            Db9TypeKind::Db9TypeKindNumeric,
            vec![
                test_db9_text_const_expr("year"),
                test_db9_column_expr(0, Db9TypeKind::Db9TypeKindTimestamp),
            ],
        )),
        test_db9_projection_request(test_db9_func_expr(
            "date_part",
            Db9TypeKind::Db9TypeKindFloat64,
            vec![
                test_db9_text_const_expr("dow"),
                test_db9_column_expr(0, Db9TypeKind::Db9TypeKindTimestamp),
            ],
        )),
        test_db9_projection_request(test_db9_func_expr(
            "date_trunc",
            Db9TypeKind::Db9TypeKindTimestamp,
            vec![
                test_db9_text_const_expr(" hour "),
                test_db9_column_expr(0, Db9TypeKind::Db9TypeKindTimestamp),
            ],
        )),
        test_db9_projection_request(test_db9_func_expr(
            "to_char",
            Db9TypeKind::Db9TypeKindText,
            vec![
                test_db9_column_expr(0, Db9TypeKind::Db9TypeKindTimestamp),
                test_db9_text_const_expr("YYYY-MM-DD HH24:MI:SS"),
            ],
        )),
        test_db9_projection_request(test_db9_func_expr(
            "to_char",
            Db9TypeKind::Db9TypeKindText,
            vec![
                test_db9_column_expr(0, Db9TypeKind::Db9TypeKindTimestamp),
                test_db9_text_const_expr(r#"YYYY-MM-DD"T"HH24:MI:SS"Z""#),
            ],
        )),
        test_db9_projection_request(test_db9_func_expr(
            "age",
            Db9TypeKind::Db9TypeKindInterval,
            vec![
                test_db9_column_expr(0, Db9TypeKind::Db9TypeKindTimestamp),
                test_db9_timestamp_const_expr(1_704_067_200_000),
            ],
        )),
        test_db9_projection_request(test_db9_func_expr(
            "date",
            Db9TypeKind::Db9TypeKindDate,
            vec![test_db9_column_expr(0, Db9TypeKind::Db9TypeKindTimestamp)],
        )),
    ] {
        validate_db9_request_expression_surface(&request).unwrap();
    }

    let bad_return = test_db9_projection_request(test_db9_func_expr(
        "date_part",
        Db9TypeKind::Db9TypeKindInt64,
        vec![
            test_db9_text_const_expr("epoch"),
            test_db9_column_expr(0, Db9TypeKind::Db9TypeKindInterval),
        ],
    ));
    let err = validate_db9_request_expression_surface(&bad_return).unwrap_err();
    assert!(
        err.to_string().contains("return type"),
        "unexpected error: {}",
        err
    );

    let interval_date_part = test_db9_projection_request(test_db9_func_expr(
        "date_part",
        Db9TypeKind::Db9TypeKindFloat64,
        vec![
            test_db9_text_const_expr("epoch"),
            test_db9_column_expr(0, Db9TypeKind::Db9TypeKindInterval),
        ],
    ));
    let err = validate_db9_request_expression_surface(&interval_date_part).unwrap_err();
    assert!(
        err.to_string().contains("does not support"),
        "unexpected error: {}",
        err
    );

    let timestamptz_date_part = test_db9_projection_request(test_db9_func_expr(
        "date_part",
        Db9TypeKind::Db9TypeKindFloat64,
        vec![
            test_db9_text_const_expr("epoch"),
            test_db9_column_expr(0, Db9TypeKind::Db9TypeKindTimestamptz),
        ],
    ));
    let err = validate_db9_request_expression_surface(&timestamptz_date_part).unwrap_err();
    assert!(
        err.to_string().contains("does not support"),
        "unexpected error: {}",
        err
    );

    let timestamptz_date = test_db9_projection_request(test_db9_func_expr(
        "date",
        Db9TypeKind::Db9TypeKindDate,
        vec![test_db9_column_expr(0, Db9TypeKind::Db9TypeKindTimestamptz)],
    ));
    let err = validate_db9_request_expression_surface(&timestamptz_date).unwrap_err();
    assert!(
        err.to_string().contains("signature is not supported"),
        "unexpected error: {}",
        err
    );

    let text_date = test_db9_projection_request(test_db9_func_expr(
        "date",
        Db9TypeKind::Db9TypeKindDate,
        vec![test_db9_column_expr(0, Db9TypeKind::Db9TypeKindText)],
    ));
    let err = validate_db9_request_expression_surface(&text_date).unwrap_err();
    assert!(
        err.to_string().contains("signature is not supported"),
        "unexpected error: {}",
        err
    );

    for request in [
        test_db9_projection_request(test_db9_func_expr(
            "age",
            Db9TypeKind::Db9TypeKindInterval,
            vec![
                test_db9_column_expr(0, Db9TypeKind::Db9TypeKindTimestamptz),
                test_db9_timestamp_const_expr(1_704_067_200_000),
            ],
        )),
        test_db9_projection_request(test_db9_func_expr(
            "age",
            Db9TypeKind::Db9TypeKindInterval,
            vec![
                test_db9_column_expr(0, Db9TypeKind::Db9TypeKindText),
                test_db9_column_expr(1, Db9TypeKind::Db9TypeKindText),
            ],
        )),
        test_db9_projection_request(test_db9_func_expr(
            "age",
            Db9TypeKind::Db9TypeKindInterval,
            vec![
                test_db9_column_expr(0, Db9TypeKind::Db9TypeKindTimestamp),
                test_db9_column_expr(1, Db9TypeKind::Db9TypeKindTimestamptz),
            ],
        )),
        test_db9_projection_request(test_db9_func_expr(
            "age",
            Db9TypeKind::Db9TypeKindInterval,
            vec![
                test_db9_column_expr(0, Db9TypeKind::Db9TypeKindTimestamptz),
                test_db9_column_expr(1, Db9TypeKind::Db9TypeKindTimestamp),
            ],
        )),
    ] {
        let err = validate_db9_request_expression_surface(&request).unwrap_err();
        assert!(
            err.to_string().contains("signature is not supported"),
            "unexpected error: {}",
            err
        );
    }

    for request in [
        test_db9_projection_request(test_db9_func_expr(
            "make_time",
            Db9TypeKind::Db9TypeKindTime,
            vec![
                test_db9_column_expr(0, Db9TypeKind::Db9TypeKindInt32),
                test_db9_column_expr(1, Db9TypeKind::Db9TypeKindInt32),
                test_db9_column_expr(2, Db9TypeKind::Db9TypeKindNumeric),
            ],
        )),
        test_db9_projection_request(test_db9_func_expr(
            "make_timestamp",
            Db9TypeKind::Db9TypeKindTimestamp,
            vec![
                test_db9_column_expr(0, Db9TypeKind::Db9TypeKindInt32),
                test_db9_column_expr(1, Db9TypeKind::Db9TypeKindInt32),
                test_db9_column_expr(2, Db9TypeKind::Db9TypeKindInt32),
                test_db9_column_expr(3, Db9TypeKind::Db9TypeKindInt32),
                test_db9_column_expr(4, Db9TypeKind::Db9TypeKindInt32),
                test_db9_column_expr(5, Db9TypeKind::Db9TypeKindNumeric),
            ],
        )),
        test_db9_projection_request(test_db9_func_expr(
            "make_interval",
            Db9TypeKind::Db9TypeKindInterval,
            vec![
                test_db9_column_expr(0, Db9TypeKind::Db9TypeKindInt32),
                test_db9_column_expr(1, Db9TypeKind::Db9TypeKindInt32),
                test_db9_column_expr(2, Db9TypeKind::Db9TypeKindInt32),
                test_db9_column_expr(3, Db9TypeKind::Db9TypeKindInt32),
                test_db9_column_expr(4, Db9TypeKind::Db9TypeKindInt32),
                test_db9_column_expr(5, Db9TypeKind::Db9TypeKindInt32),
                test_db9_column_expr(6, Db9TypeKind::Db9TypeKindNumeric),
            ],
        )),
        test_db9_projection_request(test_db9_func_expr(
            "to_timestamp",
            Db9TypeKind::Db9TypeKindTimestamptz,
            vec![test_db9_column_expr(0, Db9TypeKind::Db9TypeKindNumeric)],
        )),
    ] {
        let err = validate_db9_request_expression_surface(&request).unwrap_err();
        assert!(
            err.to_string().contains("signature is not supported"),
            "unexpected error: {}",
            err
        );
    }

    let unsupported_extract_interval = test_db9_projection_request(test_db9_func_expr(
        "extract",
        Db9TypeKind::Db9TypeKindNumeric,
        vec![
            test_db9_text_const_expr("epoch"),
            test_db9_column_expr(0, Db9TypeKind::Db9TypeKindInterval),
        ],
    ));
    let err = validate_db9_request_expression_surface(&unsupported_extract_interval).unwrap_err();
    assert!(
        err.to_string().contains("does not support"),
        "unexpected error: {}",
        err
    );

    let unsupported_date_part_field = test_db9_projection_request(test_db9_func_expr(
        "date_part",
        Db9TypeKind::Db9TypeKindFloat64,
        vec![
            test_db9_text_const_expr("timezone"),
            test_db9_column_expr(0, Db9TypeKind::Db9TypeKindTimestamp),
        ],
    ));
    let err = validate_db9_request_expression_surface(&unsupported_date_part_field).unwrap_err();
    assert!(
        err.to_string().contains("field 'timezone'"),
        "unexpected error: {}",
        err
    );

    let unsupported_date_trunc_field = test_db9_projection_request(test_db9_func_expr(
        "date_trunc",
        Db9TypeKind::Db9TypeKindTimestamp,
        vec![
            test_db9_text_const_expr("week"),
            test_db9_column_expr(0, Db9TypeKind::Db9TypeKindTimestamp),
        ],
    ));
    let err = validate_db9_request_expression_surface(&unsupported_date_trunc_field).unwrap_err();
    assert!(
        err.to_string().contains("field 'week'"),
        "unexpected error: {}",
        err
    );

    let unsupported_to_char_pattern = test_db9_projection_request(test_db9_func_expr(
        "to_char",
        Db9TypeKind::Db9TypeKindText,
        vec![
            test_db9_column_expr(0, Db9TypeKind::Db9TypeKindTimestamp),
            test_db9_text_const_expr("YYYY Mon DD"),
        ],
    ));
    let err = validate_db9_request_expression_surface(&unsupported_to_char_pattern).unwrap_err();
    assert!(
        err.to_string().contains("pattern"),
        "unexpected error: {}",
        err
    );

    let lowercase_to_char_pattern = test_db9_projection_request(test_db9_func_expr(
        "to_char",
        Db9TypeKind::Db9TypeKindText,
        vec![
            test_db9_column_expr(0, Db9TypeKind::Db9TypeKindTimestamp),
            test_db9_text_const_expr("yyyy-mm-dd hh24:mi:ss"),
        ],
    ));
    validate_db9_request_expression_surface(&lowercase_to_char_pattern)
        .expect("lowercase to_char pattern should be accepted");

    let unsupported_to_char_bare_t = test_db9_projection_request(test_db9_func_expr(
        "to_char",
        Db9TypeKind::Db9TypeKindText,
        vec![
            test_db9_column_expr(0, Db9TypeKind::Db9TypeKindTimestamp),
            test_db9_text_const_expr("YYYY-MM-DDTHH24:MI:SS"),
        ],
    ));
    let err = validate_db9_request_expression_surface(&unsupported_to_char_bare_t).unwrap_err();
    assert!(
        err.to_string().contains("pattern"),
        "unexpected error: {}",
        err
    );

    let unsupported_to_char_source = test_db9_projection_request(test_db9_func_expr(
        "to_char",
        Db9TypeKind::Db9TypeKindText,
        vec![
            test_db9_column_expr(0, Db9TypeKind::Db9TypeKindDate),
            test_db9_text_const_expr("YYYY-MM-DD"),
        ],
    ));
    let err = validate_db9_request_expression_surface(&unsupported_to_char_source).unwrap_err();
    assert!(
        err.to_string().contains("does not support"),
        "unexpected error: {}",
        err
    );
}

#[cfg(test)]
#[test]
fn request_surface_validates_mod_signatures() {
    let mixed_width = test_db9_projection_request(test_db9_func_expr(
        "mod",
        Db9TypeKind::Db9TypeKindInt64,
        vec![
            test_db9_column_expr(0, Db9TypeKind::Db9TypeKindInt32),
            test_db9_column_expr(1, Db9TypeKind::Db9TypeKindInt64),
        ],
    ));
    validate_db9_request_expression_surface(&mixed_width).unwrap();

    let mixed_width_wrong_return = test_db9_projection_request(test_db9_func_expr(
        "mod",
        Db9TypeKind::Db9TypeKindInt32,
        vec![
            test_db9_column_expr(0, Db9TypeKind::Db9TypeKindInt32),
            test_db9_column_expr(1, Db9TypeKind::Db9TypeKindInt64),
        ],
    ));
    let err = validate_db9_request_expression_surface(&mixed_width_wrong_return).unwrap_err();
    assert!(
        err.to_string().contains("return type"),
        "unexpected error: {}",
        err
    );

    let numeric = test_db9_projection_request(test_db9_func_expr(
        "mod",
        Db9TypeKind::Db9TypeKindNumeric,
        vec![
            test_db9_column_expr(0, Db9TypeKind::Db9TypeKindNumeric),
            test_db9_column_expr(1, Db9TypeKind::Db9TypeKindNumeric),
        ],
    ));
    let err = validate_db9_request_expression_surface(&numeric).unwrap_err();
    assert!(
        err.to_string().contains("does not support"),
        "unexpected error: {}",
        err
    );

    let float64 = test_db9_projection_request(test_db9_func_expr(
        "mod",
        Db9TypeKind::Db9TypeKindFloat64,
        vec![
            test_db9_column_expr(0, Db9TypeKind::Db9TypeKindFloat64),
            test_db9_column_expr(1, Db9TypeKind::Db9TypeKindFloat64),
        ],
    ));
    let err = validate_db9_request_expression_surface(&float64).unwrap_err();
    assert!(
        err.to_string().contains("does not support"),
        "unexpected error: {}",
        err
    );

    let wrong_return = test_db9_projection_request(test_db9_func_expr(
        "mod",
        Db9TypeKind::Db9TypeKindInt64,
        vec![
            test_db9_column_expr(0, Db9TypeKind::Db9TypeKindInt32),
            test_db9_column_expr(1, Db9TypeKind::Db9TypeKindInt32),
        ],
    ));
    let err = validate_db9_request_expression_surface(&wrong_return).unwrap_err();
    assert!(
        err.to_string().contains("return type"),
        "unexpected error: {}",
        err
    );

    let supported_int64 = test_db9_projection_request(test_db9_func_expr(
        "mod",
        Db9TypeKind::Db9TypeKindInt64,
        vec![
            test_db9_column_expr(0, Db9TypeKind::Db9TypeKindInt64),
            test_db9_column_expr(1, Db9TypeKind::Db9TypeKindInt64),
        ],
    ));
    validate_db9_request_expression_surface(&supported_int64).unwrap();
}

#[cfg(test)]
#[test]
fn request_surface_validates_shift_signatures() {
    for function_name in ["__db9_shl", "__db9_shr"] {
        let supported_int32 = test_db9_projection_request(test_db9_func_expr(
            function_name,
            Db9TypeKind::Db9TypeKindInt32,
            vec![
                test_db9_column_expr(0, Db9TypeKind::Db9TypeKindInt32),
                test_db9_column_expr(1, Db9TypeKind::Db9TypeKindInt32),
            ],
        ));
        validate_db9_request_expression_surface(&supported_int32).unwrap();

        let supported_int64 = test_db9_projection_request(test_db9_func_expr(
            function_name,
            Db9TypeKind::Db9TypeKindInt64,
            vec![
                test_db9_column_expr(0, Db9TypeKind::Db9TypeKindInt64),
                test_db9_column_expr(1, Db9TypeKind::Db9TypeKindInt32),
            ],
        ));
        validate_db9_request_expression_surface(&supported_int64).unwrap();

        for (return_kind, left_kind, right_kind) in [
            (
                Db9TypeKind::Db9TypeKindInt32,
                Db9TypeKind::Db9TypeKindInt32,
                Db9TypeKind::Db9TypeKindInt64,
            ),
            (
                Db9TypeKind::Db9TypeKindInt64,
                Db9TypeKind::Db9TypeKindInt64,
                Db9TypeKind::Db9TypeKindInt64,
            ),
        ] {
            let unsupported_count = test_db9_projection_request(test_db9_func_expr(
                function_name,
                return_kind,
                vec![
                    test_db9_column_expr(0, left_kind),
                    test_db9_column_expr(1, right_kind),
                ],
            ));
            let err = validate_db9_request_expression_surface(&unsupported_count).unwrap_err();
            assert!(
                err.to_string().contains("signature"),
                "unexpected error: {}",
                err
            );
        }

        let wrong_return = test_db9_projection_request(test_db9_func_expr(
            function_name,
            Db9TypeKind::Db9TypeKindInt32,
            vec![
                test_db9_column_expr(0, Db9TypeKind::Db9TypeKindInt64),
                test_db9_column_expr(1, Db9TypeKind::Db9TypeKindInt32),
            ],
        ));
        let err = validate_db9_request_expression_surface(&wrong_return).unwrap_err();
        assert!(
            err.to_string().contains("signature"),
            "unexpected error: {}",
            err
        );
    }
}

#[cfg(test)]
fn test_db9_column_expr(index: u32, kind: Db9TypeKind) -> Db9Expr {
    let mut expr = Db9Expr::default();
    expr.set_return_type(test_db9_type(kind));
    let mut column = kvproto::db9_coprocessor::Db9ColumnRefExpr::default();
    column.set_column_index(index);
    column.set_column_name(format!("c{index}"));
    expr.set_column_ref(column);
    expr
}

#[cfg(test)]
fn test_db9_cast_expr(expr: Db9Expr, target_kind: Db9TypeKind) -> Db9Expr {
    let mut out = Db9Expr::default();
    out.set_return_type(test_db9_type(target_kind));
    let mut cast = kvproto::db9_coprocessor::Db9CastExpr::default();
    cast.set_expr(expr);
    cast.set_target_type(test_db9_type(target_kind));
    out.set_cast(cast);
    out
}

#[cfg(test)]
fn test_db9_unary_expr(op: Db9UnaryOp, return_kind: Db9TypeKind, operand: Db9Expr) -> Db9Expr {
    let mut out = Db9Expr::default();
    out.set_return_type(test_db9_type(return_kind));
    let mut unary = Db9UnaryExpr::default();
    unary.set_op(op);
    unary.set_operand(operand);
    out.set_unary(unary);
    out
}

#[cfg(test)]
fn test_db9_aggregate_spec(
    function_name: &str,
    arg: Option<Db9Expr>,
    partial_state_kinds: &[Db9TypeKind],
) -> kvproto::db9_coprocessor::Db9AggregateSpec {
    let mut spec = kvproto::db9_coprocessor::Db9AggregateSpec::default();
    spec.set_function_name(function_name.to_owned());
    if let Some(arg) = arg {
        spec.set_arg(arg);
    }
    for kind in partial_state_kinds {
        spec.mut_partial_state_types().push(test_db9_type(*kind));
    }
    spec
}

#[cfg(test)]
fn test_db9_table(columns: &[Db9TypeKind]) -> Db9TableInfo {
    let mut table = Db9TableInfo::default();
    for (idx, kind) in columns.iter().enumerate() {
        let mut column = kvproto::db9_coprocessor::Db9ColumnInfo::default();
        column.set_name(format!("c{idx}"));
        column.set_data_type(test_db9_type(*kind));
        table.mut_columns().push(column);
    }
    table
}

#[cfg(test)]
fn test_db9_named_table(columns: &[(&str, Db9TypeKind)]) -> Db9TableInfo {
    let mut table = Db9TableInfo::default();
    for (name, kind) in columns.iter() {
        let mut column = kvproto::db9_coprocessor::Db9ColumnInfo::default();
        column.set_name((*name).to_owned());
        column.set_data_type(test_db9_type(*kind));
        table.mut_columns().push(column);
    }
    table
}

#[cfg(test)]
#[test]
fn encode_response_row_allows_short_physical_rows() {
    let row = StoredRow {
        values: vec![StoredValue::Int64(7)],
    };
    let encoded = encode_response_row(
        &test_db9_table(&[Db9TypeKind::Db9TypeKindInt64, Db9TypeKind::Db9TypeKindText]),
        row,
    )
    .unwrap();

    assert_eq!(encoded.get_values().len(), 2);
    assert_eq!(encoded.get_values()[0].get_int64_value(), 7);
    assert!(encoded.get_values()[1].has_null_value());
}

#[cfg(test)]
#[test]
fn encode_response_row_ignores_stale_trailing_values_from_old_wide_rows() {
    let row = StoredRow {
        values: vec![
            StoredValue::Int64(7),
            StoredValue::Text("alpha".to_owned()),
            StoredValue::Boolean(true),
        ],
    };
    let encoded = encode_response_row(
        &test_db9_table(&[Db9TypeKind::Db9TypeKindInt64, Db9TypeKind::Db9TypeKindText]),
        row,
    )
    .unwrap();

    assert_eq!(encoded.get_values().len(), 2);
    assert_eq!(encoded.get_values()[0].get_int64_value(), 7);
    assert_eq!(encoded.get_values()[1].get_text_value(), "alpha");
}

#[cfg(test)]
#[test]
fn encode_response_value_supports_timestamp_and_timestamptz() {
    let timestamp = encode_response_value(
        StoredValue::Timestamp(1_700_000_000_000),
        &test_db9_type(Db9TypeKind::Db9TypeKindTimestamp),
    )
    .unwrap();
    assert!(timestamp.has_timestamp_value());
    assert_eq!(timestamp.get_timestamp_value(), 1_700_000_000_000);

    let timestamptz = encode_response_value(
        StoredValue::Timestamp(1_700_000_000_001),
        &test_db9_type(Db9TypeKind::Db9TypeKindTimestamptz),
    )
    .unwrap();
    assert!(timestamptz.has_timestamptz_value());
    assert_eq!(timestamptz.get_timestamptz_value(), 1_700_000_000_001);

    let time = encode_response_value(
        StoredValue::Time(3_723_004_005),
        &test_db9_type(Db9TypeKind::Db9TypeKindTime),
    )
    .unwrap();
    assert!(time.has_int64_value());
    assert_eq!(time.get_int64_value(), 3_723_004_005);

    let date = encode_response_value(
        StoredValue::Date(19_724),
        &test_db9_type(Db9TypeKind::Db9TypeKindDate),
    )
    .unwrap();
    assert!(date.has_int32_value());
    assert_eq!(date.get_int32_value(), 19_724);

    let interval = encode_response_value(
        StoredValue::Interval(StoredIntervalValue {
            months: 2,
            millis: 90_061_000,
        }),
        &test_db9_type(Db9TypeKind::Db9TypeKindInterval),
    )
    .unwrap();
    assert!(interval.has_interval_value());
    assert_eq!(interval.get_interval_value().get_months(), 2);
    assert_eq!(interval.get_interval_value().get_millis(), 90_061_000);
}

#[cfg(test)]
#[test]
fn encode_response_value_rejects_declared_type_mismatches() {
    let int_as_text = encode_response_value(
        StoredValue::Int64(7),
        &test_db9_type(Db9TypeKind::Db9TypeKindText),
    )
    .unwrap_err();
    assert!(
        int_as_text.to_string().contains("cannot be encoded as"),
        "unexpected error: {}",
        int_as_text
    );

    let bytes_as_text = encode_response_value(
        StoredValue::Bytes(b"abc".to_vec()),
        &test_db9_type(Db9TypeKind::Db9TypeKindText),
    )
    .unwrap_err();
    assert!(
        bytes_as_text.to_string().contains("cannot be encoded as"),
        "unexpected error: {}",
        bytes_as_text
    );

    let mut int_array_type = test_db9_type(Db9TypeKind::Db9TypeKindArray);
    int_array_type.set_elem_type(test_db9_type(Db9TypeKind::Db9TypeKindInt64));
    let text_as_int_array = encode_response_value(
        StoredValue::Array(vec![StoredValue::Text("x".to_owned())]),
        &int_array_type,
    )
    .unwrap_err();
    assert!(
        text_as_int_array
            .to_string()
            .contains("cannot be encoded as"),
        "unexpected error: {}",
        text_as_int_array
    );

    let nested_text_as_int_array = encode_response_value(
        StoredValue::Array(vec![StoredValue::Array(vec![StoredValue::Text(
            "x".to_owned(),
        )])]),
        &int_array_type,
    )
    .unwrap_err();
    assert!(
        nested_text_as_int_array
            .to_string()
            .contains("cannot be encoded as"),
        "unexpected error: {}",
        nested_text_as_int_array
    );
}

#[cfg(test)]
#[test]
fn encode_response_value_preserves_multidimensional_array_shape_for_flat_declared_type() {
    let mut array_type = test_db9_type(Db9TypeKind::Db9TypeKindArray);
    array_type.set_elem_type(test_db9_type(Db9TypeKind::Db9TypeKindInt32));

    let encoded = encode_response_value(
        StoredValue::Array(vec![
            StoredValue::Array(vec![StoredValue::Int32(1), StoredValue::Int32(2)]),
            StoredValue::Array(vec![StoredValue::Int32(3), StoredValue::Int32(4)]),
        ]),
        &array_type,
    )
    .unwrap();

    assert!(encoded.has_text_value());
    assert_eq!(encoded.get_text_value(), "{{1,2},{3,4}}");
}

#[cfg(test)]
#[test]
fn encode_response_value_preserves_multidimensional_array_shape_for_nested_declared_type() {
    let mut inner_array_type = test_db9_type(Db9TypeKind::Db9TypeKindArray);
    inner_array_type.set_elem_type(test_db9_type(Db9TypeKind::Db9TypeKindInt32));

    let mut outer_array_type = test_db9_type(Db9TypeKind::Db9TypeKindArray);
    outer_array_type.set_elem_type(inner_array_type);

    let encoded = encode_response_value(
        StoredValue::Array(vec![
            StoredValue::Array(vec![StoredValue::Int32(1), StoredValue::Int32(2)]),
            StoredValue::Array(vec![StoredValue::Int32(3), StoredValue::Int32(4)]),
        ]),
        &outer_array_type,
    )
    .unwrap();

    assert!(encoded.has_text_value());
    assert_eq!(encoded.get_text_value(), "{{1,2},{3,4}}");
}

#[cfg(test)]
#[test]
fn decode_wire_value_supports_temporal_types() {
    let timestamp_type = test_db9_type(Db9TypeKind::Db9TypeKindTimestamp);
    let mut timestamp = Db9Value::default();
    timestamp.set_timestamp_value(1_700_000_000_000);
    assert_eq!(
        decode_wire_value(&timestamp, &timestamp_type).unwrap(),
        StoredValue::Timestamp(1_700_000_000_000)
    );

    let timestamptz_type = test_db9_type(Db9TypeKind::Db9TypeKindTimestamptz);
    let mut timestamptz = Db9Value::default();
    timestamptz.set_timestamptz_value(1_700_000_000_001);
    assert_eq!(
        decode_wire_value(&timestamptz, &timestamptz_type).unwrap(),
        StoredValue::Timestamp(1_700_000_000_001)
    );

    let time_type = test_db9_type(Db9TypeKind::Db9TypeKindTime);
    let mut time = Db9Value::default();
    time.set_int64_value(3_723_004_005);
    assert_eq!(
        decode_wire_value(&time, &time_type).unwrap(),
        StoredValue::Time(3_723_004_005)
    );

    let date_type = test_db9_type(Db9TypeKind::Db9TypeKindDate);
    let mut date = Db9Value::default();
    date.set_int32_value(19_724);
    assert_eq!(
        decode_wire_value(&date, &date_type).unwrap(),
        StoredValue::Date(19_724)
    );

    let interval_type = test_db9_type(Db9TypeKind::Db9TypeKindInterval);
    let mut interval = Db9Value::default();
    let mut interval_value = kvproto::db9_coprocessor::Db9IntervalValue::default();
    interval_value.set_months(2);
    interval_value.set_millis(90_061_000);
    interval.set_interval_value(interval_value);
    assert_eq!(
        decode_wire_value(&interval, &interval_type).unwrap(),
        StoredValue::Interval(StoredIntervalValue {
            months: 2,
            millis: 90_061_000,
        })
    );
}

#[cfg(test)]
#[test]
fn decode_wire_value_supports_numeric_text_constants() {
    let numeric_type = test_db9_type(Db9TypeKind::Db9TypeKindNumeric);
    let mut numeric = Db9Value::default();
    numeric.set_text_value("5.5".to_owned());
    assert_eq!(
        decode_wire_value(&numeric, &numeric_type).unwrap(),
        StoredValue::Numeric(StoredDecimal {
            lo: 55,
            mid: 0,
            hi: 0,
            negative: false,
            scale: 1,
            special: None,
        })
    );
}

#[cfg(test)]
#[test]
fn decode_wire_value_supports_numeric_infinity_text_constants() {
    let numeric_type = test_db9_type(Db9TypeKind::Db9TypeKindNumeric);

    let mut positive = Db9Value::default();
    positive.set_text_value("Infinity".to_owned());
    assert_eq!(
        decode_wire_value(&positive, &numeric_type).unwrap(),
        StoredValue::Numeric(stored_decimal_infinity(false))
    );

    let mut negative = Db9Value::default();
    negative.set_text_value("-Infinity".to_owned());
    assert_eq!(
        decode_wire_value(&negative, &numeric_type).unwrap(),
        StoredValue::Numeric(stored_decimal_infinity(true))
    );
}

#[cfg(test)]
#[test]
fn parse_db9_array_text_items_preserves_quoted_empty_final_element() {
    assert_eq!(
        parse_db9_array_text_items("{\"\"}").unwrap(),
        vec![(String::new(), true)]
    );
}

#[cfg(test)]
#[test]
fn parse_db9_array_text_items_preserves_nested_array_shape() {
    assert_eq!(
        parse_db9_array_text_items("{{1,2},{3,4}}").unwrap(),
        vec![("{1,2}".to_owned(), false), ("{3,4}".to_owned(), false),]
    );
}

#[cfg(test)]
#[test]
fn decode_wire_value_preserves_quoted_empty_array_text_elements() {
    let mut array_type = test_db9_type(Db9TypeKind::Db9TypeKindArray);
    array_type.set_elem_type(test_db9_type(Db9TypeKind::Db9TypeKindText));

    let mut array_wire = Db9Value::default();
    array_wire.set_text_value("{\"\"}".to_owned());
    assert_eq!(
        decode_wire_value(&array_wire, &array_type).unwrap(),
        StoredValue::Array(vec![StoredValue::Text(String::new())])
    );
}

#[cfg(test)]
#[test]
fn decode_wire_value_preserves_nested_array_text_elements() {
    let mut inner_array_type = test_db9_type(Db9TypeKind::Db9TypeKindArray);
    inner_array_type.set_elem_type(test_db9_type(Db9TypeKind::Db9TypeKindInt32));
    let mut outer_array_type = test_db9_type(Db9TypeKind::Db9TypeKindArray);
    outer_array_type.set_elem_type(inner_array_type);

    let mut array_wire = Db9Value::default();
    array_wire.set_text_value("{{1,2},{3,4}}".to_owned());
    assert_eq!(
        decode_wire_value(&array_wire, &outer_array_type).unwrap(),
        StoredValue::Array(vec![
            StoredValue::Array(vec![StoredValue::Int32(1), StoredValue::Int32(2)]),
            StoredValue::Array(vec![StoredValue::Int32(3), StoredValue::Int32(4)]),
        ])
    );
}

#[cfg(test)]
#[test]
fn decode_wire_value_preserves_quoted_whitespace_array_text_elements() {
    let mut array_type = test_db9_type(Db9TypeKind::Db9TypeKindArray);
    array_type.set_elem_type(test_db9_type(Db9TypeKind::Db9TypeKindText));

    let mut array_wire = Db9Value::default();
    array_wire.set_text_value("{\"  hi  \"}".to_owned());
    assert_eq!(
        decode_wire_value(&array_wire, &array_type).unwrap(),
        StoredValue::Array(vec![StoredValue::Text("  hi  ".to_owned())])
    );
}

#[cfg(test)]
#[test]
fn uuid_and_jsonb_wire_values_use_bytes_payloads() {
    let uuid = encode_response_value(
        StoredValue::Uuid([0x33; 16]),
        &test_db9_type(Db9TypeKind::Db9TypeKindUuid),
    )
    .unwrap();
    assert!(uuid.has_bytes_value());
    assert_eq!(uuid.get_bytes_value(), [0x33; 16]);

    let jsonb = encode_response_value(
        StoredValue::Jsonb("{\"a\":1}".to_owned()),
        &test_db9_type(Db9TypeKind::Db9TypeKindJsonb),
    )
    .unwrap();
    assert!(jsonb.has_bytes_value());
    assert!(jsonb.get_bytes_value().starts_with(DB9_JSONB_TEXT_MAGIC));
    assert_eq!(
        decode_jsonb_wire_bytes(jsonb.get_bytes_value()).unwrap(),
        "{\"a\":1}"
    );

    let jsonb_numeric = encode_response_value(
        StoredValue::Jsonb(r#"{"n":9007199254740993.123456789}"#.to_owned()),
        &test_db9_type(Db9TypeKind::Db9TypeKindJsonb),
    )
    .unwrap();
    assert!(
        jsonb_numeric
            .get_bytes_value()
            .starts_with(DB9_JSONB_TEXT_MAGIC)
    );
    assert_eq!(
        decode_jsonb_wire_bytes(jsonb_numeric.get_bytes_value()).unwrap(),
        r#"{"n":9007199254740993.123456789}"#
    );

    let mut uuid_wire = Db9Value::default();
    uuid_wire.set_bytes_value([0x44; 16].to_vec());
    assert_eq!(
        decode_wire_value(&uuid_wire, &test_db9_type(Db9TypeKind::Db9TypeKindUuid)).unwrap(),
        StoredValue::Uuid([0x44; 16])
    );

    let mut jsonb_wire = Db9Value::default();
    jsonb_wire.set_bytes_value(encode_jsonb_wire_bytes("{\"b\":2,\"a\":1}").unwrap());
    assert_eq!(
        decode_wire_value(&jsonb_wire, &test_db9_type(Db9TypeKind::Db9TypeKindJsonb)).unwrap(),
        StoredValue::Jsonb("{\"b\":2,\"a\":1}".to_owned())
    );
}

#[cfg(test)]
#[test]
fn decode_wire_value_accepts_legacy_utf8_jsonb_bytes() {
    let mut jsonb_wire = Db9Value::default();
    jsonb_wire.set_bytes_value(b"{\"b\":2,\"a\":1}".to_vec());
    let expected_jsonb = serde_json::from_str::<serde_json::Value>("{\"b\":2,\"a\":1}")
        .unwrap()
        .to_string();
    assert_eq!(
        decode_wire_value(&jsonb_wire, &test_db9_type(Db9TypeKind::Db9TypeKindJsonb)).unwrap(),
        StoredValue::Jsonb(expected_jsonb)
    );
}

#[cfg(test)]
#[test]
fn encoding_and_hashing_functions_match_expected_outputs() {
    assert_eq!(
        eval_md5_function("md5", vec![StoredValue::Text("hello".to_owned())]).unwrap(),
        StoredValue::Text("5d41402abc4b2a76b9719d911017c592".to_owned())
    );
    assert_eq!(
        eval_md5_function("md5", vec![StoredValue::Null]).unwrap(),
        StoredValue::Null
    );
    assert_eq!(
        eval_sha256_function("sha256", vec![StoredValue::Bytes(b"hello".to_vec())]).unwrap(),
        StoredValue::Bytes(
            hex::decode("2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824")
                .unwrap()
        )
    );
    assert_eq!(
        eval_sha256_function("sha256", vec![StoredValue::Null]).unwrap(),
        StoredValue::Null
    );
    assert_eq!(
        eval_digest_function(
            "digest",
            vec![
                StoredValue::Text("hello".to_owned()),
                StoredValue::Text("sha256".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Bytes(
            hex::decode("2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824")
                .unwrap()
        )
    );
    assert_eq!(
        eval_encode_function(
            "encode",
            vec![
                StoredValue::Bytes(b"hello".to_vec()),
                StoredValue::Text("base64".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Text("aGVsbG8=".to_owned())
    );
    assert_eq!(
        eval_encode_function(
            "encode",
            vec![
                StoredValue::Bytes(vec![0xde, 0xad, 0xbe, 0xef]),
                StoredValue::Text("hex".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Text("deadbeef".to_owned())
    );
    assert_eq!(
        eval_encode_function(
            "encode",
            vec![
                StoredValue::Bytes(vec![b'a', b'\\', 0xff]),
                StoredValue::Text("escape".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Text("a\\\\\\377".to_owned())
    );
}

#[cfg(test)]
#[test]
fn decode_function_supports_base64_hex_and_escape() {
    assert_eq!(
        eval_decode_function(
            "decode",
            vec![
                StoredValue::Text("aGVsbG8=".to_owned()),
                StoredValue::Text("base64".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Bytes(b"hello".to_vec())
    );
    assert_eq!(
        eval_decode_function(
            "decode",
            vec![
                StoredValue::Text("deadbeef".to_owned()),
                StoredValue::Text("hex".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Bytes(vec![0xde, 0xad, 0xbe, 0xef])
    );
    assert_eq!(
        eval_decode_function(
            "decode",
            vec![
                StoredValue::Text("AB CD".to_owned()),
                StoredValue::Text("hex".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Bytes(vec![0xab, 0xcd])
    );
    assert_eq!(
        eval_decode_function(
            "decode",
            vec![
                StoredValue::Text(" 61\n62\t63\r".to_owned()),
                StoredValue::Text("hex".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Bytes(b"abc".to_vec())
    );
    assert_eq!(
        eval_decode_function(
            "decode",
            vec![
                StoredValue::Text("a\\\\\\377".to_owned()),
                StoredValue::Text("escape".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Bytes(vec![b'a', b'\\', 0xff])
    );
}

#[cfg(test)]
#[test]
fn stored_value_to_string_uses_pg_hex_bytea_text() {
    assert_eq!(
        stored_value_to_string(&StoredValue::Bytes(vec![0xde, 0xad, 0xbe, 0xef])).unwrap(),
        "\\xdeadbeef"
    );
}

#[cfg(test)]
#[test]
fn stored_value_to_string_formats_temporal_values_as_sql_text() {
    assert_eq!(
        stored_value_to_string(&StoredValue::Timestamp(1_700_000_000_000)).unwrap(),
        "2023-11-14 22:13:20"
    );
    assert_eq!(
        stored_value_to_string(&StoredValue::Timestamp(1_700_000_000_123)).unwrap(),
        "2023-11-14 22:13:20.123000"
    );
    assert_eq!(
        stored_value_to_string(&StoredValue::Time(3_723_004_005)).unwrap(),
        "01:02:03.004005"
    );
    assert_eq!(
        stored_value_to_string(&StoredValue::Date(19_724)).unwrap(),
        "2024-01-02"
    );
    assert_eq!(
        stored_value_to_string(&StoredValue::Date(DATE_POS_INFINITY_DAYS)).unwrap(),
        "infinity"
    );
    assert_eq!(
        stored_value_to_string(&StoredValue::Date(DATE_NEG_INFINITY_DAYS)).unwrap(),
        "-infinity"
    );
    assert_eq!(
        stored_value_to_string(&StoredValue::Interval(StoredIntervalValue {
            months: 14,
            millis: 90_061_000,
        }))
        .unwrap(),
        "1 year 2 mons 1 day 01:01:01"
    );
}

#[cfg(test)]
#[test]
fn stored_value_to_string_formats_float_special_values_as_pg_text() {
    assert_eq!(
        stored_value_to_string(&StoredValue::Float64(f64::INFINITY)).unwrap(),
        "Infinity"
    );
    assert_eq!(
        stored_value_to_string(&StoredValue::Float64(f64::NEG_INFINITY)).unwrap(),
        "-Infinity"
    );
    assert_eq!(
        stored_value_to_string(&StoredValue::Float64(f64::NAN)).unwrap(),
        "NaN"
    );
}

#[cfg(test)]
#[test]
fn stored_value_to_string_formats_numeric_infinity_as_pg_text() {
    assert_eq!(
        stored_value_to_string(&StoredValue::Numeric(stored_decimal_infinity(false))).unwrap(),
        "Infinity"
    );
    assert_eq!(
        stored_value_to_string(&StoredValue::Numeric(stored_decimal_infinity(true))).unwrap(),
        "-Infinity"
    );
}

#[cfg(test)]
#[test]
fn regex_functions_support_basic_cases() {
    assert_eq!(
        eval_regex_predicate_function(
            "__db9_regex_imatch",
            vec![
                StoredValue::Text("Hello".to_owned()),
                StoredValue::Text("he".to_owned()),
            ],
            true,
            false,
        )
        .unwrap(),
        StoredValue::Boolean(true)
    );
    assert_eq!(
        eval_regex_predicate_function(
            "__db9_regex_match",
            vec![
                StoredValue::Text("a\nb".to_owned()),
                StoredValue::Text("a.b".to_owned()),
            ],
            false,
            false,
        )
        .unwrap(),
        StoredValue::Boolean(true)
    );
    assert_eq!(
        eval_regexp_replace_function(
            "regexp_replace",
            vec![
                StoredValue::Text("hello hello".to_owned()),
                StoredValue::Text("hello".to_owned()),
                StoredValue::Text("hi".to_owned()),
                StoredValue::Text("g".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Text("hi hi".to_owned())
    );
    assert_eq!(
        eval_regexp_matches_function(
            "regexp_matches",
            vec![
                StoredValue::Text("abc123xyz".to_owned()),
                StoredValue::Text("(\\d+)".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Array(vec![StoredValue::Text("123".to_owned())])
    );
    assert_eq!(
        eval_regexp_split_to_array_function(
            "regexp_split_to_array",
            vec![
                StoredValue::Text("a,b,c".to_owned()),
                StoredValue::Text(",".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Array(vec![
            StoredValue::Text("a".to_owned()),
            StoredValue::Text("b".to_owned()),
            StoredValue::Text("c".to_owned()),
        ])
    );
}

#[cfg(test)]
#[test]
fn operator_internal_functions_match_pg_semantics() {
    assert_eq!(
        eval_like_function(
            "__db9_like",
            vec![
                StoredValue::Text("A_20".to_owned()),
                StoredValue::Text("A\\_20".to_owned()),
            ],
            false,
            false,
        )
        .unwrap(),
        StoredValue::Boolean(true)
    );
    assert_eq!(
        eval_like_function(
            "__db9_ilike",
            vec![
                StoredValue::Text("A%Twenty".to_owned()),
                StoredValue::Text("a\\%twenty".to_owned()),
            ],
            true,
            false,
        )
        .unwrap(),
        StoredValue::Boolean(true)
    );
    assert_eq!(
        eval_like_function(
            "__db9_like",
            vec![
                StoredValue::Text("A_20".to_owned()),
                StoredValue::Text("A\\_20".to_owned()),
                StoredValue::Text(String::new()),
            ],
            false,
            false,
        )
        .unwrap(),
        StoredValue::Boolean(false)
    );
    assert_eq!(
        eval_like_function(
            "__db9_ilike",
            vec![
                StoredValue::Text("Hello".to_owned()),
                StoredValue::Text("he%".to_owned()),
            ],
            true,
            false,
        )
        .unwrap(),
        StoredValue::Boolean(true)
    );
    assert_eq!(
        eval_between_function(
            "__db9_between",
            vec![
                StoredValue::Int32(20),
                StoredValue::Int32(10),
                StoredValue::Int32(30),
            ],
            false,
        )
        .unwrap(),
        StoredValue::Boolean(true)
    );
    assert_eq!(
        eval_in_list_function(
            "__db9_not_in_list",
            vec![
                StoredValue::Int32(20),
                StoredValue::Int32(10),
                StoredValue::Null,
            ],
            true,
        )
        .unwrap(),
        StoredValue::Null
    );
    assert_eq!(
        eval_is_test_function(
            "__db9_is_unknown",
            vec![StoredValue::Null],
            InternalIsTestKind::Unknown,
            false,
        )
        .unwrap(),
        StoredValue::Boolean(true)
    );
    assert_eq!(
        eval_is_distinct_from_function(
            "__db9_is_not_distinct_from",
            vec![StoredValue::Null, StoredValue::Null],
            true,
        )
        .unwrap(),
        StoredValue::Boolean(true)
    );
}

#[cfg(test)]
#[test]
fn bitwise_internal_functions_match_pg_semantics() {
    assert_eq!(
        eval_bitwise_binary_function(
            "__db9_bitand",
            vec![StoredValue::Int32(6), StoredValue::Int32(3)],
            "AND",
            |a, b| a & b,
        )
        .unwrap(),
        StoredValue::Int32(2)
    );
    assert_eq!(
        eval_shift_function(
            "__db9_shl",
            vec![StoredValue::Int64(3), StoredValue::Int32(2)],
            "<<",
            true,
        )
        .unwrap(),
        StoredValue::Int64(12)
    );
    assert_eq!(
        eval_bitwise_not_function("__db9_bitnot", vec![StoredValue::Int32(1)]).unwrap(),
        StoredValue::Int32(!1)
    );
    assert_eq!(
        eval_shift_function(
            "__db9_shl",
            vec![StoredValue::Int32(1), StoredValue::Int32(31)],
            "<<",
            true,
        )
        .unwrap(),
        StoredValue::Int32(1_i32 << 31)
    );
    assert_eq!(
        eval_shift_function(
            "__db9_shl",
            vec![StoredValue::Int64(1), StoredValue::Int32(63)],
            "<<",
            true,
        )
        .unwrap(),
        StoredValue::Int64(1_i64 << 63)
    );
    assert_eq!(
        eval_shift_function(
            "__db9_shl",
            vec![StoredValue::Int32(1), StoredValue::Int32(32)],
            "<<",
            true,
        )
        .unwrap(),
        StoredValue::Int32(0)
    );
    assert_eq!(
        eval_shift_function(
            "__db9_shl",
            vec![StoredValue::Int32(1), StoredValue::Int32(33)],
            "<<",
            true,
        )
        .unwrap(),
        StoredValue::Int32(0)
    );
    assert_eq!(
        eval_shift_function(
            "__db9_shr",
            vec![StoredValue::Int32(-1), StoredValue::Int32(32)],
            ">>",
            false,
        )
        .unwrap(),
        StoredValue::Int32(0)
    );
    assert!(
        eval_shift_function(
            "__db9_shl",
            vec![StoredValue::Int64(42), StoredValue::Int32(-1)],
            "<<",
            true,
        )
        .unwrap_err()
        .to_string()
        .contains("shift count out of range")
    );
    assert!(
        eval_shift_function(
            "__db9_shl",
            vec![StoredValue::Int32(1), StoredValue::Int32(-1)],
            "<<",
            true,
        )
        .unwrap_err()
        .to_string()
        .contains("shift count out of range")
    );
    assert_eq!(
        eval_shift_function(
            "__db9_shr",
            vec![StoredValue::Int64(1), StoredValue::Int32(64)],
            ">>",
            false,
        )
        .unwrap(),
        StoredValue::Int64(0)
    );
}

#[cfg(test)]
#[test]
fn json_functions_support_basic_cases() {
    let high_precision_numeric =
        StoredValue::Numeric(parse_stored_decimal("9007199254740993.123456789").unwrap());

    assert_eq!(
        stored_value_to_json(&high_precision_numeric)
            .unwrap()
            .to_string(),
        "9007199254740993.123456789"
    );
    assert_eq!(
        stored_value_to_json(&StoredValue::Numeric(stored_decimal_infinity(false)))
            .unwrap()
            .to_string(),
        r#""Infinity""#
    );
    assert_eq!(
        stored_value_to_json(&StoredValue::Numeric(stored_decimal_infinity(true)))
            .unwrap()
            .to_string(),
        r#""-Infinity""#
    );
    assert_eq!(
        eval_json_build_object_function(
            "json_build_object",
            vec![
                StoredValue::Text("b".to_owned()),
                StoredValue::Int32(2),
                StoredValue::Text("a".to_owned()),
                StoredValue::Int32(1),
            ],
            false,
        )
        .unwrap(),
        StoredValue::Json(r#"{"b" : 2, "a" : 1}"#.to_owned())
    );
    assert_eq!(
        eval_json_build_array_function(
            "json_build_array",
            vec![StoredValue::Int32(1), StoredValue::Text("hello".to_owned())],
            false,
        )
        .unwrap(),
        StoredValue::Json(r#"[1, "hello"]"#.to_owned())
    );
    assert_eq!(
        eval_to_json_function("to_json", vec![high_precision_numeric.clone()], false).unwrap(),
        StoredValue::Json("9007199254740993.123456789".to_owned())
    );
    assert_eq!(
        eval_to_json_function("to_jsonb", vec![high_precision_numeric.clone()], true).unwrap(),
        StoredValue::Jsonb("9007199254740993.123456789".to_owned())
    );
    assert_eq!(
        eval_to_json_function(
            "to_json",
            vec![StoredValue::Timestamp(1_700_000_000_000)],
            false
        )
        .unwrap(),
        StoredValue::Json("\"2023-11-14 22:13:20\"".to_owned())
    );
    assert_eq!(
        eval_to_json_function("to_jsonb", vec![StoredValue::Time(3_723_004_005)], true).unwrap(),
        StoredValue::Jsonb("\"01:02:03.004005\"".to_owned())
    );
    assert_eq!(
        eval_to_json_function("to_json", vec![StoredValue::Float64(f64::NAN)], false).unwrap(),
        StoredValue::Json("\"NaN\"".to_owned())
    );
    assert_eq!(
        eval_to_json_function("to_jsonb", vec![StoredValue::Float64(f64::INFINITY)], true,)
            .unwrap(),
        StoredValue::Jsonb("\"Infinity\"".to_owned())
    );
    assert_eq!(
        eval_to_json_function(
            "to_json",
            vec![StoredValue::Float64(f64::NEG_INFINITY)],
            false,
        )
        .unwrap(),
        StoredValue::Json("\"-Infinity\"".to_owned())
    );
    assert_eq!(
        eval_to_json_function(
            "to_json",
            vec![StoredValue::Numeric(stored_decimal_infinity(false))],
            false,
        )
        .unwrap(),
        StoredValue::Json("\"Infinity\"".to_owned())
    );
    assert_eq!(
        eval_to_json_function(
            "to_jsonb",
            vec![StoredValue::Numeric(stored_decimal_infinity(true))],
            true,
        )
        .unwrap(),
        StoredValue::Jsonb("\"-Infinity\"".to_owned())
    );
    assert_eq!(
        eval_json_build_object_function(
            "jsonb_build_object",
            vec![
                StoredValue::Text("n".to_owned()),
                high_precision_numeric.clone()
            ],
            true,
        )
        .unwrap(),
        StoredValue::Jsonb(r#"{"n": 9007199254740993.123456789}"#.to_owned())
    );
    assert_eq!(
        eval_json_build_object_function(
            "jsonb_build_object",
            vec![
                StoredValue::Text("b".to_owned()),
                StoredValue::Int32(1),
                StoredValue::Text("a".to_owned()),
                StoredValue::Int32(2),
                StoredValue::Text("b".to_owned()),
                StoredValue::Int32(3),
            ],
            true,
        )
        .unwrap(),
        StoredValue::Jsonb(r#"{"a": 2, "b": 3}"#.to_owned())
    );
    assert_eq!(
        eval_json_build_array_function(
            "jsonb_build_array",
            vec![high_precision_numeric.clone()],
            true,
        )
        .unwrap(),
        StoredValue::Jsonb("[9007199254740993.123456789]".to_owned())
    );
    assert_eq!(
        eval_json_build_array_function(
            "jsonb_build_array",
            vec![StoredValue::Numeric(stored_decimal_infinity(false))],
            true,
        )
        .unwrap(),
        StoredValue::Jsonb(r#"["Infinity"]"#.to_owned())
    );
    assert_eq!(
        eval_row_to_json_function(
            "row_to_json",
            vec![StoredValue::Array(vec![high_precision_numeric])],
        )
        .unwrap(),
        StoredValue::Json(r#"{"f1":9007199254740993.123456789}"#.to_owned())
    );
    assert_eq!(
        eval_row_to_json_function(
            "row_to_json",
            vec![StoredValue::Array(vec![StoredValue::Timestamp(
                1_700_000_000_000
            )])],
        )
        .unwrap(),
        StoredValue::Json(r#"{"f1":"2023-11-14 22:13:20"}"#.to_owned())
    );
    assert_eq!(
        eval_json_pretty_function(
            "jsonb_pretty",
            vec![StoredValue::Jsonb(
                r#"{"b":2,"a":{"y":2,"x":1}}"#.to_owned()
            )],
        )
        .unwrap(),
        StoredValue::Text(
            "{\n    \"a\": {\n        \"x\": 1,\n        \"y\": 2\n    },\n    \"b\": 2\n}"
                .to_owned()
        )
    );
    assert_eq!(
        eval_json_extract_path_text_function(
            "jsonb_extract_path_text",
            vec![
                StoredValue::Jsonb(r#"{"b":2,"a":{"y":2,"x":1}}"#.to_owned()),
                StoredValue::Text("a".to_owned()),
            ],
            true,
        )
        .unwrap(),
        StoredValue::Text(r#"{"x": 1, "y": 2}"#.to_owned())
    );
    assert_eq!(
        eval_json_extract_path_function(
            "jsonb_extract_path",
            vec![
                StoredValue::Jsonb(r#"{"b":2,"a":{"y":2,"x":1}}"#.to_owned()),
                StoredValue::Text("a".to_owned()),
            ],
            true,
        )
        .unwrap(),
        StoredValue::Jsonb(r#"{"x": 1, "y": 2}"#.to_owned())
    );
    assert_eq!(
        eval_json_exists_any_function(
            "jsonb_exists_any",
            vec![
                StoredValue::Jsonb(r#"{"a":1,"b":2}"#.to_owned()),
                StoredValue::Array(vec![
                    StoredValue::Text("z".to_owned()),
                    StoredValue::Text("a".to_owned()),
                ]),
            ],
        )
        .unwrap(),
        StoredValue::Boolean(true)
    );
    assert_eq!(
        eval_jsonb_set_function(
            "jsonb_set",
            vec![
                StoredValue::Jsonb("[1,2]".to_owned()),
                StoredValue::Array(vec![StoredValue::Text("2".to_owned())]),
                StoredValue::Int32(42),
            ],
        )
        .unwrap(),
        StoredValue::Jsonb("[1, 2, 42]".to_owned())
    );
    assert_eq!(
        eval_json_exists_any_function(
            "jsonb_exists_any",
            vec![
                StoredValue::Jsonb(r#"{"a":1}"#.to_owned()),
                StoredValue::Array(vec![StoredValue::Null, StoredValue::Text("a".to_owned()),]),
            ],
        )
        .unwrap(),
        StoredValue::Boolean(true)
    );
    assert_eq!(
        eval_json_exists_all_function(
            "jsonb_exists_all",
            vec![
                StoredValue::Jsonb(r#"{"a":1}"#.to_owned()),
                StoredValue::Array(vec![StoredValue::Null, StoredValue::Text("a".to_owned()),]),
            ],
        )
        .unwrap(),
        StoredValue::Boolean(true)
    );
    let err = eval_json_exists_any_function(
        "jsonb_exists_any",
        vec![
            StoredValue::Jsonb(r#"{"a":1}"#.to_owned()),
            StoredValue::Array(vec![StoredValue::Array(vec![StoredValue::Text(
                "x".to_owned(),
            )])]),
        ],
    )
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("DB9 string formatting for ARRAY is not supported yet")
    );
    let err = eval_json_exists_all_function(
        "jsonb_exists_all",
        vec![
            StoredValue::Jsonb(r#"{"a":1}"#.to_owned()),
            StoredValue::Array(vec![StoredValue::Array(vec![StoredValue::Text(
                "x".to_owned(),
            )])]),
        ],
    )
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("DB9 string formatting for ARRAY is not supported yet")
    );
    assert_eq!(
        eval_row_to_json_function(
            "row_to_json",
            vec![StoredValue::Array(vec![
                StoredValue::Int32(1),
                StoredValue::Text("x".to_owned()),
            ])],
        )
        .unwrap(),
        StoredValue::Json(r#"{"f1":1,"f2":"x"}"#.to_owned())
    );
}

#[cfg(test)]
#[test]
fn json_internal_operators_match_pg_text_outputs() {
    assert_eq!(
        eval_json_access_function(
            "__db9_json_arrow",
            vec![
                StoredValue::Json(r#"{"b":2,"a":{"y":2,"x":1}}"#.to_owned()),
                StoredValue::Text("a".to_owned()),
            ],
            InternalJsonAccessOp::Arrow,
        )
        .unwrap(),
        StoredValue::Json(r#"{"y":2,"x":1}"#.to_owned())
    );
    assert_eq!(
        eval_json_access_function(
            "__db9_json_hash_arrow",
            vec![
                StoredValue::Json(r#"{"b":2,"a":{"y":2,"x":1}}"#.to_owned()),
                StoredValue::Text("{a}".to_owned()),
            ],
            InternalJsonAccessOp::HashArrow,
        )
        .unwrap(),
        StoredValue::Json(r#"{"y":2,"x":1}"#.to_owned())
    );
    assert_eq!(
        eval_json_access_function(
            "__db9_json_long_arrow",
            vec![
                StoredValue::Jsonb(r#"{"b":2,"a":{"y":2,"x":1}}"#.to_owned()),
                StoredValue::Text("a".to_owned()),
            ],
            InternalJsonAccessOp::LongArrow,
        )
        .unwrap(),
        StoredValue::Text(r#"{"x": 1, "y": 2}"#.to_owned())
    );
    assert_eq!(
        eval_json_access_function(
            "__db9_json_arrow",
            vec![
                StoredValue::Jsonb(r#"{"b":2,"a":{"y":2,"x":1}}"#.to_owned()),
                StoredValue::Text("a".to_owned()),
            ],
            InternalJsonAccessOp::Arrow,
        )
        .unwrap(),
        StoredValue::Jsonb(r#"{"x": 1, "y": 2}"#.to_owned())
    );
    assert_eq!(
        eval_json_access_function(
            "__db9_json_hash_arrow",
            vec![
                StoredValue::Jsonb(r#"{"b":2,"a":{"y":2,"x":1}}"#.to_owned()),
                StoredValue::Text("{a}".to_owned()),
            ],
            InternalJsonAccessOp::HashArrow,
        )
        .unwrap(),
        StoredValue::Jsonb(r#"{"x": 1, "y": 2}"#.to_owned())
    );
    assert_eq!(
        eval_json_access_function(
            "__db9_json_arrow",
            vec![
                StoredValue::Jsonb(r#"{"n":9007199254740993.123456789}"#.to_owned()),
                StoredValue::Text("n".to_owned()),
            ],
            InternalJsonAccessOp::Arrow,
        )
        .unwrap(),
        StoredValue::Jsonb("9007199254740993.123456789".to_owned())
    );
    assert_eq!(
        eval_json_access_function(
            "__db9_json_long_arrow",
            vec![
                StoredValue::Jsonb(r#"{"n":9007199254740993.123456789}"#.to_owned()),
                StoredValue::Text("n".to_owned()),
            ],
            InternalJsonAccessOp::LongArrow,
        )
        .unwrap(),
        StoredValue::Text("9007199254740993.123456789".to_owned())
    );
    assert_eq!(
        eval_json_access_function(
            "__db9_json_hash_minus",
            vec![
                StoredValue::Jsonb("[1,2,3]".to_owned()),
                StoredValue::Text("{1}".to_owned()),
            ],
            InternalJsonAccessOp::HashMinus,
        )
        .unwrap(),
        StoredValue::Jsonb("[1, 3]".to_owned())
    );
    assert!(
        eval_json_access_function(
            "__db9_json_hash_minus",
            vec![
                StoredValue::Json(r#"{"a":1,"b":2}"#.to_owned()),
                StoredValue::Text("{a}".to_owned()),
            ],
            InternalJsonAccessOp::HashMinus,
        )
        .unwrap_err()
        .to_string()
        .contains("requires jsonb input for #-")
    );
    assert_eq!(
        eval_json_access_function(
            "__db9_json_hash_minus",
            vec![
                StoredValue::Jsonb(r#"{"a":9007199254740993.123456789,"b":1}"#.to_owned()),
                StoredValue::Text("{b}".to_owned()),
            ],
            InternalJsonAccessOp::HashMinus,
        )
        .unwrap(),
        StoredValue::Jsonb(r#"{"a": 9007199254740993.123456789}"#.to_owned())
    );
    assert_eq!(
        eval_json_contains_function(
            "__db9_json_contains",
            vec![
                StoredValue::Jsonb(r#"{"a":1,"b":2}"#.to_owned()),
                StoredValue::Jsonb(r#"{"a":1}"#.to_owned()),
            ],
            false,
        )
        .unwrap(),
        StoredValue::Boolean(true)
    );
    assert_eq!(
        eval_json_contains_function(
            "__db9_json_contains",
            vec![
                StoredValue::Jsonb("[1,2,3]".to_owned()),
                StoredValue::Jsonb("1".to_owned()),
            ],
            false,
        )
        .unwrap(),
        StoredValue::Boolean(true)
    );
    assert_eq!(
        eval_json_contains_function(
            "__db9_json_contains",
            vec![
                StoredValue::Jsonb("[18446744073709551616]".to_owned()),
                StoredValue::Jsonb("18446744073709551617".to_owned()),
            ],
            false,
        )
        .unwrap(),
        StoredValue::Boolean(false)
    );
    assert_eq!(
        eval_json_contains_function(
            "__db9_json_contained_by",
            vec![
                StoredValue::Jsonb("1".to_owned()),
                StoredValue::Jsonb("[1,2,3]".to_owned()),
            ],
            true,
        )
        .unwrap(),
        StoredValue::Boolean(true)
    );
    assert_eq!(
        eval_json_contains_function(
            "__db9_json_contains",
            vec![
                StoredValue::Jsonb(r#"[{"a":1,"b":2}]"#.to_owned()),
                StoredValue::Jsonb(r#"{"a":1}"#.to_owned()),
            ],
            false,
        )
        .unwrap(),
        StoredValue::Boolean(true)
    );
    assert_eq!(
        eval_json_contains_function(
            "__db9_json_contains",
            vec![
                StoredValue::Jsonb(r#"[{"a":1,"b":2}]"#.to_owned()),
                StoredValue::Jsonb(r#"[{"a":1}]"#.to_owned()),
            ],
            false,
        )
        .unwrap(),
        StoredValue::Boolean(true)
    );
    assert_eq!(
        eval_json_contains_function(
            "__db9_json_contains",
            vec![
                StoredValue::Jsonb("[[1,2]]".to_owned()),
                StoredValue::Jsonb("[1,2]".to_owned()),
            ],
            false,
        )
        .unwrap(),
        StoredValue::Boolean(false)
    );
    assert_eq!(
        eval_json_contains_function(
            "__db9_json_contains",
            vec![
                StoredValue::Jsonb("[[1,2]]".to_owned()),
                StoredValue::Jsonb("[[1]]".to_owned()),
            ],
            false,
        )
        .unwrap(),
        StoredValue::Boolean(true)
    );
}

#[cfg(test)]
#[test]
fn json_contains_array_inputs_treat_nulls_as_equal() {
    assert_eq!(
        eval_json_contains_function(
            "__db9_json_contains",
            vec![
                StoredValue::Array(vec![StoredValue::Int32(1), StoredValue::Null]),
                StoredValue::Array(vec![StoredValue::Null]),
            ],
            false,
        )
        .unwrap(),
        StoredValue::Boolean(true)
    );
    assert_eq!(
        eval_json_contains_function(
            "__db9_json_contained_by",
            vec![
                StoredValue::Array(vec![StoredValue::Null]),
                StoredValue::Array(vec![StoredValue::Int32(1), StoredValue::Null]),
            ],
            true,
        )
        .unwrap(),
        StoredValue::Boolean(true)
    );
}

#[cfg(test)]
#[test]
fn array_internal_operators_match_pg_edge_cases() {
    assert_eq!(
        eval_array_contains_function(
            "__db9_array_contains",
            vec![
                StoredValue::Array(vec![
                    StoredValue::Array(vec![StoredValue::Int32(1), StoredValue::Int32(2)]),
                    StoredValue::Array(vec![StoredValue::Int32(3), StoredValue::Int32(4)]),
                ]),
                StoredValue::Array(vec![StoredValue::Int32(2), StoredValue::Int32(3)]),
            ],
            false,
        )
        .unwrap(),
        StoredValue::Boolean(true)
    );
    assert_eq!(
        eval_array_contains_function(
            "__db9_array_contained_by",
            vec![
                StoredValue::Array(vec![StoredValue::Int32(2), StoredValue::Int32(3)]),
                StoredValue::Array(vec![
                    StoredValue::Array(vec![StoredValue::Int32(1), StoredValue::Int32(2)]),
                    StoredValue::Array(vec![StoredValue::Int32(3), StoredValue::Int32(4)]),
                ]),
            ],
            true,
        )
        .unwrap(),
        StoredValue::Boolean(true)
    );
    assert_eq!(
        eval_array_contains_function(
            "__db9_array_contains",
            vec![
                StoredValue::Array(vec![StoredValue::Int32(1), StoredValue::Null]),
                StoredValue::Array(vec![StoredValue::Null]),
            ],
            false,
        )
        .unwrap(),
        StoredValue::Boolean(false)
    );
    assert_eq!(
        eval_array_overlap_function(
            "__db9_array_overlap",
            vec![
                StoredValue::Array(vec![
                    StoredValue::Array(vec![StoredValue::Int32(1), StoredValue::Int32(2)]),
                    StoredValue::Array(vec![StoredValue::Int32(3), StoredValue::Int32(4)]),
                ]),
                StoredValue::Array(vec![StoredValue::Int32(2), StoredValue::Int32(9)]),
            ],
        )
        .unwrap(),
        StoredValue::Boolean(true)
    );
    assert_eq!(
        eval_array_overlap_function(
            "__db9_array_overlap",
            vec![
                StoredValue::Array(vec![StoredValue::Null]),
                StoredValue::Array(vec![StoredValue::Null]),
            ],
        )
        .unwrap(),
        StoredValue::Boolean(false)
    );
    assert_eq!(
        eval_array_contains_function(
            "__db9_array_contains",
            vec![
                StoredValue::Null,
                StoredValue::Array(vec![StoredValue::Int32(1)])
            ],
            false,
        )
        .unwrap(),
        StoredValue::Null
    );
    assert_eq!(
        eval_array_contains_function(
            "__db9_array_contained_by",
            vec![
                StoredValue::Array(vec![StoredValue::Int32(1)]),
                StoredValue::Null
            ],
            true,
        )
        .unwrap(),
        StoredValue::Null
    );
    assert_eq!(
        eval_array_overlap_function(
            "__db9_array_overlap",
            vec![
                StoredValue::Null,
                StoredValue::Array(vec![StoredValue::Int32(1)])
            ],
        )
        .unwrap(),
        StoredValue::Null
    );
}

#[cfg(test)]
#[test]
fn json_object_matches_pg_edge_cases() {
    assert_eq!(
        eval_json_object_function(
            "jsonb_object",
            vec![StoredValue::Array(vec![
                StoredValue::Text("a".to_owned()),
                StoredValue::Text("1".to_owned()),
                StoredValue::Text("b".to_owned()),
                StoredValue::Text("2".to_owned()),
            ])],
            true,
        )
        .unwrap(),
        StoredValue::Jsonb(r#"{"a": "1", "b": "2"}"#.to_owned())
    );
    assert_eq!(
        eval_json_object_function(
            "json_object",
            vec![
                StoredValue::Array(vec![
                    StoredValue::Text("a".to_owned()),
                    StoredValue::Text("b".to_owned()),
                ]),
                StoredValue::Array(vec![StoredValue::Text("1".to_owned()), StoredValue::Null,]),
            ],
            false,
        )
        .unwrap(),
        StoredValue::Json(r#"{"a" : "1", "b" : null}"#.to_owned())
    );
    assert_eq!(
        eval_json_object_function(
            "jsonb_object",
            vec![StoredValue::Array(vec![
                StoredValue::Text("a".to_owned()),
                StoredValue::Text("1".to_owned()),
                StoredValue::Text("b".to_owned()),
            ])],
            true,
        )
        .unwrap_err()
        .to_string(),
        "array must have even number of elements"
    );
    assert_eq!(
        eval_json_object_function(
            "jsonb_object",
            vec![
                StoredValue::Array(vec![
                    StoredValue::Text("a".to_owned()),
                    StoredValue::Text("b".to_owned()),
                ]),
                StoredValue::Array(vec![StoredValue::Text("1".to_owned())]),
            ],
            true,
        )
        .unwrap_err()
        .to_string(),
        "mismatched array dimensions"
    );
    assert_eq!(
        eval_json_object_function(
            "jsonb_object",
            vec![
                StoredValue::Array(vec![StoredValue::Text("a".to_owned()), StoredValue::Null,]),
                StoredValue::Array(vec![
                    StoredValue::Text("1".to_owned()),
                    StoredValue::Text("2".to_owned()),
                ]),
            ],
            true,
        )
        .unwrap_err()
        .to_string(),
        "null value not allowed for object key"
    );
}

#[cfg(test)]
#[test]
fn jsonb_strip_nulls_matches_pg_edge_cases() {
    assert_eq!(
        eval_jsonb_strip_nulls_function(
            "jsonb_strip_nulls",
            vec![StoredValue::Jsonb(
                r#"{"a":1,"b":null,"c":{"d":null,"e":2},"f":[1,null,{"g":null,"h":3}]}"#.to_owned(),
            )],
        )
        .unwrap(),
        StoredValue::Jsonb(r#"{"a": 1, "c": {"e": 2}, "f": [1, null, {"h": 3}]}"#.to_owned())
    );
    assert_eq!(
        eval_jsonb_strip_nulls_function(
            "jsonb_strip_nulls",
            vec![
                StoredValue::Jsonb(r#"[1,null,{"a":null,"b":2}]"#.to_owned()),
                StoredValue::Boolean(true),
            ],
        )
        .unwrap(),
        StoredValue::Jsonb(r#"[1, {"b": 2}]"#.to_owned())
    );
    assert_eq!(
        eval_jsonb_strip_nulls_function(
            "jsonb_strip_nulls",
            vec![
                StoredValue::Jsonb(r#"[1,null,{"a":null,"b":2}]"#.to_owned()),
                StoredValue::Boolean(false),
            ],
        )
        .unwrap(),
        StoredValue::Jsonb(r#"[1, null, {"b": 2}]"#.to_owned())
    );
    assert_eq!(
        eval_jsonb_strip_nulls_function(
            "jsonb_strip_nulls",
            vec![StoredValue::Jsonb("[1]".to_owned()), StoredValue::Null],
        )
        .unwrap(),
        StoredValue::Null
    );
}

#[cfg(test)]
#[test]
fn jsonb_insert_matches_pg_edge_cases() {
    assert_eq!(
        eval_jsonb_insert_function(
            "jsonb_insert",
            vec![
                StoredValue::Jsonb(r#"{"a":[1,2]}"#.to_owned()),
                StoredValue::Array(vec![
                    StoredValue::Text("a".to_owned()),
                    StoredValue::Text("1".to_owned()),
                ]),
                StoredValue::Jsonb("9".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Jsonb(r#"{"a": [1, 9, 2]}"#.to_owned())
    );
    assert_eq!(
        eval_jsonb_insert_function(
            "jsonb_insert",
            vec![
                StoredValue::Jsonb(r#"{"a":[1,2]}"#.to_owned()),
                StoredValue::Array(vec![
                    StoredValue::Text("a".to_owned()),
                    StoredValue::Text("1".to_owned()),
                ]),
                StoredValue::Jsonb("9".to_owned()),
                StoredValue::Boolean(true),
            ],
        )
        .unwrap(),
        StoredValue::Jsonb(r#"{"a": [1, 2, 9]}"#.to_owned())
    );
    assert_eq!(
        eval_jsonb_insert_function(
            "jsonb_insert",
            vec![
                StoredValue::Jsonb(r#"{"a":[1,2]}"#.to_owned()),
                StoredValue::Array(vec![
                    StoredValue::Text("a".to_owned()),
                    StoredValue::Text("-99".to_owned()),
                ]),
                StoredValue::Jsonb("9".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Jsonb(r#"{"a": [9, 1, 2]}"#.to_owned())
    );
    assert_eq!(
        eval_jsonb_insert_function(
            "jsonb_insert",
            vec![
                StoredValue::Jsonb(r#"{"a":{}}"#.to_owned()),
                StoredValue::Array(vec![
                    StoredValue::Text("a".to_owned()),
                    StoredValue::Text("b".to_owned()),
                    StoredValue::Text("c".to_owned()),
                ]),
                StoredValue::Jsonb("2".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Jsonb(r#"{"a": {}}"#.to_owned())
    );
    assert_eq!(
        eval_jsonb_insert_function(
            "jsonb_insert",
            vec![
                StoredValue::Jsonb(r#"{"aa":0,"b":[1]}"#.to_owned()),
                StoredValue::Array(vec![
                    StoredValue::Text("b".to_owned()),
                    StoredValue::Text("1".to_owned()),
                ]),
                StoredValue::Jsonb("2".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Jsonb(r#"{"b": [1, 2], "aa": 0}"#.to_owned())
    );
    assert_eq!(
        eval_jsonb_insert_function(
            "jsonb_insert",
            vec![
                StoredValue::Jsonb(r#"{"a":{"b":1}}"#.to_owned()),
                StoredValue::Array(vec![
                    StoredValue::Text("a".to_owned()),
                    StoredValue::Text("b".to_owned()),
                ]),
                StoredValue::Jsonb("2".to_owned()),
            ],
        )
        .unwrap_err()
        .to_string(),
        "cannot replace existing key\nHINT:  Try using the function jsonb_set to replace key value."
    );
    assert_eq!(
        eval_jsonb_insert_function(
            "jsonb_insert",
            vec![
                StoredValue::Jsonb("1".to_owned()),
                StoredValue::Array(vec![StoredValue::Text("0".to_owned())]),
                StoredValue::Jsonb("2".to_owned()),
            ],
        )
        .unwrap_err()
        .to_string(),
        "cannot set path in scalar"
    );
}

#[cfg(test)]
#[test]
fn json_hash_path_operators_preserve_text_array_and_null_path_semantics() {
    assert_eq!(
        eval_json_access_function(
            "__db9_json_hash_arrow",
            vec![
                StoredValue::Json(r#"{"a,b":{"c":1}}"#.to_owned()),
                StoredValue::Text(r#"{ "a,b" , c }"#.to_owned()),
            ],
            InternalJsonAccessOp::HashArrow,
        )
        .unwrap(),
        StoredValue::Json("1".to_owned())
    );
    assert_eq!(
        eval_json_access_function(
            "__db9_json_hash_long_arrow",
            vec![
                StoredValue::Jsonb(r#"{"a":1}"#.to_owned()),
                StoredValue::Null,
            ],
            InternalJsonAccessOp::HashLongArrow,
        )
        .unwrap(),
        StoredValue::Null
    );
    assert_eq!(
        eval_json_access_function(
            "__db9_json_hash_minus",
            vec![
                StoredValue::Jsonb(r#"{"a":1}"#.to_owned()),
                StoredValue::Text("{NULL}".to_owned()),
            ],
            InternalJsonAccessOp::HashMinus,
        )
        .unwrap(),
        StoredValue::Null
    );
}

#[cfg(test)]
#[test]
fn jsonb_set_matches_pg_sql_null_strictness() {
    assert_eq!(
        eval_jsonb_set_function(
            "jsonb_set",
            vec![
                StoredValue::Jsonb(r#"{"a":1}"#.to_owned()),
                StoredValue::Null,
                StoredValue::Jsonb("42".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Null
    );
    assert_eq!(
        eval_jsonb_set_function(
            "jsonb_set",
            vec![
                StoredValue::Jsonb(r#"{"a":1}"#.to_owned()),
                StoredValue::Array(vec![StoredValue::Text("a".to_owned())]),
                StoredValue::Null,
            ],
        )
        .unwrap(),
        StoredValue::Null
    );
    assert_eq!(
        eval_jsonb_set_function(
            "jsonb_set",
            vec![
                StoredValue::Jsonb(r#"{"a":1}"#.to_owned()),
                StoredValue::Array(vec![StoredValue::Text("b".to_owned())]),
                StoredValue::Jsonb("42".to_owned()),
                StoredValue::Null,
            ],
        )
        .unwrap(),
        StoredValue::Null
    );
    assert_eq!(
        eval_jsonb_set_function(
            "jsonb_set",
            vec![
                StoredValue::Jsonb(r#"{"a":1}"#.to_owned()),
                StoredValue::Array(vec![StoredValue::Null]),
                StoredValue::Jsonb("42".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Null
    );
    assert_eq!(
        eval_jsonb_set_function(
            "jsonb_set",
            vec![
                StoredValue::Jsonb(r#"{"a,b":1}"#.to_owned()),
                StoredValue::Text(r#"{a\,b}"#.to_owned()),
                StoredValue::Jsonb("42".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Jsonb(r#"{"a,b": 42}"#.to_owned())
    );
    assert_eq!(
        eval_jsonb_set_function(
            "jsonb_set",
            vec![
                StoredValue::Jsonb(r#"{"aa":1,"b":2}"#.to_owned()),
                StoredValue::Array(vec![StoredValue::Text("b".to_owned())]),
                StoredValue::Jsonb("9".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Jsonb(r#"{"b": 9, "aa": 1}"#.to_owned())
    );
    assert_eq!(
        eval_jsonb_insert_function(
            "jsonb_insert",
            vec![
                StoredValue::Jsonb(r#"{"a,b":[1]}"#.to_owned()),
                StoredValue::Text(r#"{a\,b,1}"#.to_owned()),
                StoredValue::Jsonb("2".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Jsonb(r#"{"a,b": [1, 2]}"#.to_owned())
    );
    assert_eq!(
        eval_jsonb_insert_function(
            "jsonb_insert",
            vec![
                StoredValue::Jsonb(r#"{"a":[1]}"#.to_owned()),
                StoredValue::Array(vec![StoredValue::Text("a".to_owned()), StoredValue::Null,]),
                StoredValue::Jsonb("2".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Null
    );
    assert_eq!(
        eval_jsonb_set_function(
            "jsonb_set",
            vec![
                StoredValue::Jsonb(r#"{"a":1}"#.to_owned()),
                StoredValue::Text("'{a}'".to_owned()),
                StoredValue::Jsonb("42".to_owned()),
            ],
        )
        .unwrap_err()
        .to_string(),
        "invalid text[] path literal"
    );
}

#[cfg(test)]
#[test]
fn jsonb_set_empty_path_returns_original_value() {
    assert_eq!(
        eval_jsonb_set_function(
            "jsonb_set",
            vec![
                StoredValue::Jsonb(r#"{"a":1}"#.to_owned()),
                StoredValue::Array(vec![]),
                StoredValue::Jsonb("2".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Jsonb(r#"{"a": 1}"#.to_owned())
    );
    assert_eq!(
        eval_jsonb_set_function(
            "jsonb_set",
            vec![
                StoredValue::Jsonb("[1,2,3]".to_owned()),
                StoredValue::Array(vec![]),
                StoredValue::Jsonb("2".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Jsonb("[1, 2, 3]".to_owned())
    );
    assert_eq!(
        eval_jsonb_set_function(
            "jsonb_set",
            vec![
                StoredValue::Jsonb("1".to_owned()),
                StoredValue::Array(vec![]),
                StoredValue::Jsonb("2".to_owned()),
            ],
        )
        .unwrap_err()
        .to_string(),
        "cannot set path in scalar"
    );
    assert_eq!(
        eval_jsonb_set_function(
            "jsonb_set",
            vec![
                StoredValue::Jsonb(r#"{"a":[1,2,3]}"#.to_owned()),
                StoredValue::Array(vec![
                    StoredValue::Text("a".to_owned()),
                    StoredValue::Text("x".to_owned()),
                ]),
                StoredValue::Jsonb("42".to_owned()),
            ],
        )
        .unwrap_err()
        .to_string(),
        r#"path element at position 2 is not an integer: "x""#
    );
}

#[cfg(test)]
#[test]
fn array_functions_match_pg_edge_cases() {
    assert_eq!(
        eval_array_cat_function("array_cat", vec![StoredValue::Null, StoredValue::Null]).unwrap(),
        StoredValue::Null
    );
    assert_eq!(
        eval_array_cat_function(
            "array_cat",
            vec![StoredValue::Array(vec![]), StoredValue::Null],
        )
        .unwrap(),
        StoredValue::Array(vec![])
    );
    assert_eq!(
        eval_array_cat_function(
            "array_cat",
            vec![
                StoredValue::Null,
                StoredValue::Array(vec![StoredValue::Int32(1), StoredValue::Int32(2)]),
            ],
        )
        .unwrap(),
        StoredValue::Array(vec![StoredValue::Int32(1), StoredValue::Int32(2)])
    );
    assert_eq!(
        eval_array_cat_function(
            "array_cat",
            vec![
                StoredValue::Array(vec![StoredValue::Int32(1)]),
                StoredValue::Int32(3),
            ],
        )
        .unwrap_err()
        .to_string(),
        "function array_cat(integer[], integer) does not exist"
    );
    assert_eq!(
        eval_array_cat_function(
            "array_cat",
            vec![
                StoredValue::Array(vec![StoredValue::Null]),
                StoredValue::Int32(3)
            ],
        )
        .unwrap_err()
        .to_string(),
        "function array_cat(text[], integer) does not exist"
    );
    assert_eq!(
        eval_array_cat_function(
            "array_cat",
            vec![
                StoredValue::Array(vec![StoredValue::Int32(1)]),
                StoredValue::Array(vec![StoredValue::Int64(2)]),
            ],
        )
        .unwrap(),
        StoredValue::Array(vec![StoredValue::Int32(1), StoredValue::Int64(2)])
    );
    assert_eq!(
        eval_array_cat_function(
            "array_cat",
            vec![
                StoredValue::Array(vec![StoredValue::Int32(1), StoredValue::Int32(2)]),
                StoredValue::Array(vec![
                    StoredValue::Array(vec![StoredValue::Int32(3), StoredValue::Int32(4)]),
                    StoredValue::Array(vec![StoredValue::Int32(5), StoredValue::Int32(6)]),
                ]),
            ],
        )
        .unwrap(),
        StoredValue::Array(vec![
            StoredValue::Array(vec![StoredValue::Int32(1), StoredValue::Int32(2)]),
            StoredValue::Array(vec![StoredValue::Int32(3), StoredValue::Int32(4)]),
            StoredValue::Array(vec![StoredValue::Int32(5), StoredValue::Int32(6)]),
        ])
    );
    assert_eq!(
        eval_array_cat_function(
            "array_cat",
            vec![
                StoredValue::Array(vec![
                    StoredValue::Array(vec![StoredValue::Int32(3), StoredValue::Int32(4)]),
                    StoredValue::Array(vec![StoredValue::Int32(5), StoredValue::Int32(6)]),
                ]),
                StoredValue::Array(vec![StoredValue::Int32(1), StoredValue::Int32(2)]),
            ],
        )
        .unwrap(),
        StoredValue::Array(vec![
            StoredValue::Array(vec![StoredValue::Int32(3), StoredValue::Int32(4)]),
            StoredValue::Array(vec![StoredValue::Int32(5), StoredValue::Int32(6)]),
            StoredValue::Array(vec![StoredValue::Int32(1), StoredValue::Int32(2)]),
        ])
    );
    assert_eq!(
        eval_array_cat_function(
            "array_cat",
            vec![
                StoredValue::Array(vec![StoredValue::Int32(1)]),
                StoredValue::Array(vec![
                    StoredValue::Array(vec![StoredValue::Int32(2)]),
                    StoredValue::Array(vec![StoredValue::Int32(3)]),
                ]),
            ],
        )
        .unwrap(),
        StoredValue::Array(vec![
            StoredValue::Array(vec![StoredValue::Int32(1)]),
            StoredValue::Array(vec![StoredValue::Int32(2)]),
            StoredValue::Array(vec![StoredValue::Int32(3)]),
        ])
    );
    assert_eq!(
        eval_array_cat_function(
            "array_cat",
            vec![
                StoredValue::Array(vec![]),
                StoredValue::Array(vec![
                    StoredValue::Array(vec![StoredValue::Int32(1), StoredValue::Int32(2)]),
                    StoredValue::Array(vec![StoredValue::Int32(3), StoredValue::Int32(4)]),
                ]),
            ],
        )
        .unwrap(),
        StoredValue::Array(vec![
            StoredValue::Array(vec![StoredValue::Int32(1), StoredValue::Int32(2)]),
            StoredValue::Array(vec![StoredValue::Int32(3), StoredValue::Int32(4)]),
        ])
    );
    assert_eq!(
        eval_array_cat_function(
            "array_cat",
            vec![
                StoredValue::Array(vec![
                    StoredValue::Array(vec![StoredValue::Int32(1), StoredValue::Int32(2)]),
                    StoredValue::Array(vec![StoredValue::Int32(3), StoredValue::Int32(4)]),
                ]),
                StoredValue::Array(vec![
                    StoredValue::Array(vec![
                        StoredValue::Int32(5),
                        StoredValue::Int32(6),
                        StoredValue::Int32(7)
                    ]),
                    StoredValue::Array(vec![
                        StoredValue::Int32(8),
                        StoredValue::Int32(9),
                        StoredValue::Int32(10)
                    ]),
                ]),
            ],
        )
        .unwrap_err()
        .to_string(),
        "cannot concatenate incompatible arrays"
    );
    assert_eq!(
        eval_array_position_function(
            "array_position",
            vec![
                StoredValue::Array(vec![
                    StoredValue::Array(vec![StoredValue::Int32(1), StoredValue::Int32(2)]),
                    StoredValue::Array(vec![StoredValue::Int32(3), StoredValue::Int32(4)]),
                ]),
                StoredValue::Int32(1),
            ],
        )
        .unwrap_err()
        .to_string(),
        "searching for elements in multidimensional arrays is not supported"
    );
    assert_eq!(
        eval_array_remove_function(
            "array_remove",
            vec![
                StoredValue::Array(vec![
                    StoredValue::Array(vec![StoredValue::Int32(1), StoredValue::Int32(2)]),
                    StoredValue::Array(vec![StoredValue::Int32(3), StoredValue::Int32(4)]),
                ]),
                StoredValue::Int32(1),
            ],
        )
        .unwrap_err()
        .to_string(),
        "removing elements from multidimensional arrays is not supported"
    );
    assert_eq!(
        eval_array_append_function(
            "array_append",
            vec![
                StoredValue::Array(vec![
                    StoredValue::Array(vec![StoredValue::Int32(1), StoredValue::Int32(2)]),
                    StoredValue::Array(vec![StoredValue::Int32(3), StoredValue::Int32(4)]),
                ]),
                StoredValue::Int32(5),
            ],
        )
        .unwrap_err()
        .to_string(),
        "argument must be empty or one-dimensional array"
    );
    assert_eq!(
        eval_array_prepend_function(
            "array_prepend",
            vec![
                StoredValue::Int32(5),
                StoredValue::Array(vec![
                    StoredValue::Array(vec![StoredValue::Int32(1), StoredValue::Int32(2)]),
                    StoredValue::Array(vec![StoredValue::Int32(3), StoredValue::Int32(4)]),
                ]),
            ],
        )
        .unwrap_err()
        .to_string(),
        "argument must be empty or one-dimensional array"
    );
    assert_eq!(
        eval_array_position_function(
            "array_position",
            vec![
                StoredValue::Array(vec![
                    StoredValue::Int32(1),
                    StoredValue::Null,
                    StoredValue::Int32(2),
                ]),
                StoredValue::Null,
            ],
        )
        .unwrap(),
        StoredValue::Int32(2)
    );
    assert_eq!(
        eval_eq_any_function(
            "__db9_eq_any",
            vec![
                StoredValue::Array(vec![StoredValue::Int32(1), StoredValue::Null]),
                StoredValue::Int32(1),
            ],
        )
        .unwrap(),
        StoredValue::Boolean(true)
    );
    assert_eq!(
        eval_eq_any_function(
            "__db9_eq_any",
            vec![
                StoredValue::Array(vec![StoredValue::Null, StoredValue::Int32(2)]),
                StoredValue::Int32(1),
            ],
        )
        .unwrap(),
        StoredValue::Null
    );
    assert_eq!(
        eval_eq_any_function(
            "__db9_eq_any",
            vec![
                StoredValue::Array(vec![StoredValue::Null]),
                StoredValue::Null,
            ],
        )
        .unwrap(),
        StoredValue::Null
    );
    assert_eq!(
        eval_eq_any_function(
            "__db9_eq_any",
            vec![StoredValue::Array(vec![]), StoredValue::Null],
        )
        .unwrap(),
        StoredValue::Boolean(false)
    );
    assert_eq!(
        eval_array_remove_function(
            "array_remove",
            vec![
                StoredValue::Array(vec![
                    StoredValue::Int32(1),
                    StoredValue::Null,
                    StoredValue::Int32(2),
                    StoredValue::Null,
                ]),
                StoredValue::Null,
            ],
        )
        .unwrap(),
        StoredValue::Array(vec![StoredValue::Int32(1), StoredValue::Int32(2)])
    );
    assert_eq!(
        eval_string_to_array_function(
            "string_to_array",
            vec![
                StoredValue::Text("abc".to_owned()),
                StoredValue::Text(String::new()),
            ],
        )
        .unwrap(),
        StoredValue::Array(vec![StoredValue::Text("abc".to_owned())])
    );
    assert_eq!(
        eval_string_to_array_function(
            "string_to_array",
            vec![StoredValue::Text("abc".to_owned()), StoredValue::Null],
        )
        .unwrap(),
        StoredValue::Array(vec![
            StoredValue::Text("a".to_owned()),
            StoredValue::Text("b".to_owned()),
            StoredValue::Text("c".to_owned()),
        ])
    );
    assert_eq!(
        eval_string_to_array_function(
            "string_to_array",
            vec![
                StoredValue::Text(String::new()),
                StoredValue::Text(",".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Array(vec![])
    );
    assert_eq!(
        eval_string_to_array_function(
            "string_to_array",
            vec![
                StoredValue::Text(String::new()),
                StoredValue::Text(",".to_owned()),
                StoredValue::Text(String::new()),
            ],
        )
        .unwrap(),
        StoredValue::Array(vec![StoredValue::Null])
    );
    assert_eq!(
        eval_string_to_array_function(
            "string_to_array",
            vec![
                StoredValue::Text(String::new()),
                StoredValue::Text(String::new()),
            ],
        )
        .unwrap(),
        StoredValue::Array(vec![])
    );
    assert_eq!(
        eval_string_to_array_function(
            "string_to_array",
            vec![StoredValue::Text(String::new()), StoredValue::Null],
        )
        .unwrap(),
        StoredValue::Array(vec![])
    );
    assert_eq!(
        eval_string_to_array_function(
            "string_to_array",
            vec![
                StoredValue::Text("abc".to_owned()),
                StoredValue::Null,
                StoredValue::Text("b".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Array(vec![
            StoredValue::Text("a".to_owned()),
            StoredValue::Null,
            StoredValue::Text("c".to_owned()),
        ])
    );
    assert_eq!(
        eval_string_to_array_function(
            "string_to_array",
            vec![
                StoredValue::Text("abc".to_owned()),
                StoredValue::Text(String::new()),
                StoredValue::Text("abc".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Array(vec![StoredValue::Null])
    );

    let mut inner_array_type = test_db9_type(Db9TypeKind::Db9TypeKindArray);
    inner_array_type.set_elem_type(test_db9_type(Db9TypeKind::Db9TypeKindInt32));
    let mut outer_array_type = test_db9_type(Db9TypeKind::Db9TypeKindArray);
    outer_array_type.set_elem_type(inner_array_type);
    let mut nested_array_expr = Db9Expr::default();
    nested_array_expr.set_return_type(outer_array_type);
    assert_eq!(
        eval_array_to_string_function(
            "array_to_string",
            &[nested_array_expr],
            vec![
                StoredValue::Array(vec![
                    StoredValue::Array(vec![StoredValue::Int32(1), StoredValue::Int32(2)]),
                    StoredValue::Array(vec![
                        StoredValue::Null,
                        StoredValue::Int32(3),
                        StoredValue::Int32(4),
                    ]),
                ]),
                StoredValue::Text(",".to_owned()),
                StoredValue::Text("NULL".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Text("1,2,NULL,3,4".to_owned())
    );
}

#[cfg(test)]
#[test]
fn temporal_values_support_equality_and_ordering() {
    assert_eq!(
        values_equal(
            &StoredValue::Timestamp(1_700_000_000_000),
            &StoredValue::Timestamp(1_700_000_000_000),
        )
        .unwrap(),
        Some(true)
    );
    assert_eq!(
        compare_values(
            &StoredValue::Timestamp(1_700_000_000_000),
            &StoredValue::Timestamp(1_700_000_000_001),
        )
        .unwrap(),
        Some(Ordering::Less)
    );
    assert_eq!(
        values_equal(&StoredValue::Date(19_724), &StoredValue::Date(19_724)).unwrap(),
        Some(true)
    );
    assert_eq!(
        compare_values(&StoredValue::Date(19_724), &StoredValue::Date(19_725)).unwrap(),
        Some(Ordering::Less)
    );
    assert_eq!(
        values_equal(&StoredValue::Time(10), &StoredValue::Time(10)).unwrap(),
        Some(true)
    );
    assert_eq!(
        compare_values(&StoredValue::Time(10), &StoredValue::Time(11)).unwrap(),
        Some(Ordering::Less)
    );
}

#[cfg(test)]
#[test]
fn jsonb_equality_uses_pg_semantics_for_object_order_and_numbers() {
    assert_eq!(
        values_equal(
            &StoredValue::Jsonb(r#"{"a":1,"b":2}"#.to_owned()),
            &StoredValue::Jsonb(r#"{"b":2,"a":1}"#.to_owned()),
        )
        .unwrap(),
        Some(true)
    );
    assert_eq!(
        values_equal(
            &StoredValue::Jsonb(r#"{"a":[1,{"b":1.0}]}"#.to_owned()),
            &StoredValue::Jsonb(r#"{"a":[1,{"b":1}]}"#.to_owned()),
        )
        .unwrap(),
        Some(true)
    );
    assert_eq!(
        values_equal(
            &StoredValue::Jsonb("18446744073709551616".to_owned()),
            &StoredValue::Jsonb("18446744073709551615".to_owned()),
        )
        .unwrap(),
        Some(false)
    );
    assert_eq!(
        values_equal(
            &StoredValue::Jsonb("18446744073709551616".to_owned()),
            &StoredValue::Jsonb("18446744073709551617".to_owned()),
        )
        .unwrap(),
        Some(false)
    );
    assert_eq!(
        values_equal(
            &StoredValue::Jsonb("9007199254740992.0000000000000000001".to_owned()),
            &StoredValue::Jsonb("9007199254740992.0000000000000000002".to_owned()),
        )
        .unwrap(),
        Some(false)
    );
    assert_eq!(
        values_equal(
            &StoredValue::Jsonb(r#"{"a":[1.0,{"b":2}]}"#.to_owned()),
            &StoredValue::Jsonb(r#"{"a":[1,{"b":2.0}]}"#.to_owned()),
        )
        .unwrap(),
        Some(true)
    );
}

#[cfg(test)]
#[test]
fn string_functions_propagate_null_args() {
    assert_eq!(
        eval_trim_function(
            "btrim",
            vec![StoredValue::Text("  Bravo  ".to_owned()), StoredValue::Null],
            TrimSide::Both,
        )
        .unwrap(),
        StoredValue::Null
    );
    assert_eq!(
        eval_strpos_function(
            "strpos",
            vec![StoredValue::Text("Bravo".to_owned()), StoredValue::Null],
        )
        .unwrap(),
        StoredValue::Null
    );
}

#[cfg(test)]
#[test]
fn round_and_trunc_follow_supported_pg_float8_surface() {
    assert_eq!(
        eval_round_function("round", vec![StoredValue::Float64(2.5)]).unwrap(),
        StoredValue::Float64(2.0)
    );
    assert_eq!(
        eval_round_function("round", vec![StoredValue::Float64(3.5)]).unwrap(),
        StoredValue::Float64(4.0)
    );
    assert_eq!(
        eval_round_function("round", vec![StoredValue::Float64(-2.5)]).unwrap(),
        StoredValue::Float64(-2.0)
    );
    assert_eq!(
        eval_round_function("round", vec![StoredValue::Float64(-3.5)]).unwrap(),
        StoredValue::Float64(-4.0)
    );
    assert_eq!(
        eval_round_function("round", vec![StoredValue::Int32(20)]).unwrap(),
        StoredValue::Float64(20.0)
    );
    assert_eq!(
        eval_trunc_function("trunc", vec![StoredValue::Float64(20.6)]).unwrap(),
        StoredValue::Float64(20.0)
    );
    assert_eq!(
        eval_trunc_function("trunc", vec![StoredValue::Int64(20)]).unwrap(),
        StoredValue::Float64(20.0)
    );
    assert_eq!(
        eval_round_function("round", vec![StoredValue::Float64(20.6), StoredValue::Null])
            .unwrap_err()
            .to_string(),
        "DB9 function 'round' expects 1 args, got 2"
    );
}

#[cfg(test)]
#[test]
fn datetime_functions_evaluate_timestamp_inputs() {
    let timestamp = 1_704_198_896_000;

    assert_eq!(
        eval_date_part_function(
            "date_part",
            vec![
                StoredValue::Text("day".to_owned()),
                StoredValue::Timestamp(timestamp),
            ],
        )
        .unwrap(),
        StoredValue::Float64(2.0)
    );
    assert_eq!(
        eval_date_part_function(
            "date_part",
            vec![
                StoredValue::Text(" day ".to_owned()),
                StoredValue::Timestamp(timestamp),
            ],
        )
        .unwrap(),
        StoredValue::Float64(2.0)
    );
    assert_eq!(
        eval_date_part_function(
            "date_part",
            vec![
                StoredValue::Text("second".to_owned()),
                StoredValue::Timestamp(1_704_198_896_789),
            ],
        )
        .unwrap(),
        StoredValue::Float64(56.789)
    );
    assert_eq!(
        eval_date_part_function(
            "extract",
            vec![
                StoredValue::Text("second".to_owned()),
                StoredValue::Timestamp(1_704_198_896_789),
            ],
        )
        .unwrap(),
        StoredValue::Numeric(parse_stored_decimal("56.789000").unwrap())
    );
    let one_bc_timestamp = chrono::NaiveDate::from_ymd_opt(0, 1, 1)
        .unwrap()
        .and_hms_opt(0, 0, 0)
        .unwrap()
        .and_utc()
        .timestamp_millis();
    assert_eq!(
        eval_date_part_function(
            "date_part",
            vec![
                StoredValue::Text("year".to_owned()),
                StoredValue::Timestamp(one_bc_timestamp),
            ],
        )
        .unwrap(),
        StoredValue::Float64(-1.0)
    );
    assert_eq!(
        eval_date_part_function(
            "extract",
            vec![
                StoredValue::Text("year".to_owned()),
                StoredValue::Timestamp(one_bc_timestamp),
            ],
        )
        .unwrap(),
        StoredValue::Numeric(parse_stored_decimal("-1").unwrap())
    );
    assert_eq!(
        eval_date_part_function(
            "date_part",
            vec![
                StoredValue::Text("year".to_owned()),
                StoredValue::Timestamp(i64::MAX),
            ],
        )
        .unwrap(),
        StoredValue::Float64(f64::INFINITY)
    );
    assert_eq!(
        eval_date_part_function(
            "date_part",
            vec![
                StoredValue::Text("epoch".to_owned()),
                StoredValue::Timestamp(i64::MIN),
            ],
        )
        .unwrap(),
        StoredValue::Float64(f64::NEG_INFINITY)
    );
    assert_eq!(
        eval_date_part_function(
            "date_part",
            vec![
                StoredValue::Text("month".to_owned()),
                StoredValue::Timestamp(i64::MAX),
            ],
        )
        .unwrap(),
        StoredValue::Null
    );
    assert_eq!(
        eval_date_part_function(
            "extract",
            vec![
                StoredValue::Text("year".to_owned()),
                StoredValue::Timestamp(i64::MAX),
            ],
        )
        .unwrap(),
        StoredValue::Numeric(stored_decimal_infinity(false))
    );
    assert_eq!(
        eval_date_part_function(
            "extract",
            vec![
                StoredValue::Text("epoch".to_owned()),
                StoredValue::Timestamp(i64::MIN),
            ],
        )
        .unwrap(),
        StoredValue::Numeric(stored_decimal_infinity(true))
    );
    assert_eq!(
        eval_date_part_function(
            "extract",
            vec![
                StoredValue::Text("quarter".to_owned()),
                StoredValue::Timestamp(i64::MIN),
            ],
        )
        .unwrap(),
        StoredValue::Null
    );
    assert_eq!(
        eval_date_trunc_function(
            "date_trunc",
            vec![
                StoredValue::Text("hour".to_owned()),
                StoredValue::Timestamp(timestamp),
            ],
        )
        .unwrap(),
        StoredValue::Timestamp(1_704_196_800_000)
    );
    assert_eq!(
        eval_date_trunc_function(
            "date_trunc",
            vec![
                StoredValue::Text(" hour ".to_owned()),
                StoredValue::Timestamp(timestamp),
            ],
        )
        .unwrap(),
        StoredValue::Timestamp(1_704_196_800_000)
    );
    assert_eq!(
        eval_date_trunc_function(
            "date_trunc",
            vec![
                StoredValue::Text("day".to_owned()),
                StoredValue::Timestamp(i64::MAX),
            ],
        )
        .unwrap(),
        StoredValue::Timestamp(i64::MAX)
    );
    assert_eq!(
        eval_date_trunc_function(
            "date_trunc",
            vec![
                StoredValue::Text("second".to_owned()),
                StoredValue::Timestamp(i64::MIN),
            ],
        )
        .unwrap(),
        StoredValue::Timestamp(i64::MIN)
    );
    assert_eq!(
        eval_date_function("date", vec![StoredValue::Timestamp(timestamp)]).unwrap(),
        StoredValue::Date(19_724)
    );
    assert_eq!(
        eval_date_function("date", vec![StoredValue::Timestamp(i64::MAX)]).unwrap(),
        StoredValue::Date(DATE_POS_INFINITY_DAYS)
    );
    assert_eq!(
        eval_date_function("date", vec![StoredValue::Timestamp(i64::MIN)]).unwrap(),
        StoredValue::Date(DATE_NEG_INFINITY_DAYS)
    );
    assert_eq!(
        eval_date_function("date", vec![StoredValue::Text("2024-01-02".to_owned())]).unwrap(),
        StoredValue::Date(19_724)
    );
    assert_eq!(
        eval_make_date_function(
            "make_date",
            vec![
                StoredValue::Int32(2024),
                StoredValue::Int32(1),
                StoredValue::Int32(2),
            ],
        )
        .unwrap(),
        StoredValue::Date(19_724)
    );
    assert_eq!(
        eval_make_time_function(
            "make_time",
            vec![
                StoredValue::Int32(8),
                StoredValue::Int32(15),
                StoredValue::Float64(23.5),
            ],
        )
        .unwrap(),
        StoredValue::Time(29_723_500_000)
    );
    assert_eq!(
        eval_make_time_function(
            "make_time",
            vec![
                StoredValue::Int32(0),
                StoredValue::Int32(0),
                StoredValue::Float64(60.0),
            ],
        )
        .unwrap(),
        StoredValue::Time(60_000_000)
    );
    assert_eq!(
        eval_make_time_function(
            "make_time",
            vec![
                StoredValue::Int32(0),
                StoredValue::Int32(0),
                StoredValue::Float64(59.9999995),
            ],
        )
        .unwrap(),
        StoredValue::Time(60_000_000)
    );
    assert_eq!(
        eval_make_time_function(
            "make_time",
            vec![
                StoredValue::Int32(0),
                StoredValue::Int32(0),
                StoredValue::Float64(0.0000005),
            ],
        )
        .unwrap(),
        StoredValue::Time(0)
    );
    assert_eq!(
        eval_make_time_function(
            "make_time",
            vec![
                StoredValue::Int32(0),
                StoredValue::Int32(0),
                StoredValue::Float64(0.0000025),
            ],
        )
        .unwrap(),
        StoredValue::Time(2)
    );
    assert_eq!(
        eval_make_time_function(
            "make_time",
            vec![
                StoredValue::Int32(23),
                StoredValue::Int32(59),
                StoredValue::Float64(60.0),
            ],
        )
        .unwrap(),
        StoredValue::Time(86_400_000_000)
    );
    assert_eq!(
        eval_make_time_function(
            "make_time",
            vec![
                StoredValue::Int32(24),
                StoredValue::Int32(0),
                StoredValue::Float64(0.0),
            ],
        )
        .unwrap(),
        StoredValue::Time(86_400_000_000)
    );
    assert_eq!(
        eval_make_time_function(
            "make_time",
            vec![
                StoredValue::Int32(0),
                StoredValue::Int32(0),
                StoredValue::Float64(-0.0000005),
            ],
        )
        .unwrap(),
        StoredValue::Time(0)
    );
    eval_make_time_function(
        "make_time",
        vec![
            StoredValue::Int32(0),
            StoredValue::Int32(0),
            StoredValue::Float64(-0.0000006),
        ],
    )
    .unwrap_err();
    eval_make_time_function(
        "make_time",
        vec![
            StoredValue::Int32(24),
            StoredValue::Int32(0),
            StoredValue::Float64(0.000001),
        ],
    )
    .unwrap_err();
    eval_make_time_function(
        "make_time",
        vec![
            StoredValue::Int32(0),
            StoredValue::Int32(60),
            StoredValue::Float64(0.0),
        ],
    )
    .unwrap_err();
    assert!(
        eval_make_time_function(
            "make_time",
            vec![
                StoredValue::Int32(25),
                StoredValue::Int32(0),
                StoredValue::Float64(0.0),
            ],
        )
        .unwrap_err()
        .to_string()
        .contains("field value out of range")
    );
    assert!(
        eval_make_time_function(
            "make_time",
            vec![
                StoredValue::Int32(0),
                StoredValue::Int32(0),
                StoredValue::Float64(-1.0),
            ],
        )
        .unwrap_err()
        .to_string()
        .contains("field value out of range")
    );
    assert!(
        eval_make_time_function(
            "make_time",
            vec![
                StoredValue::Int32(0),
                StoredValue::Int32(0),
                StoredValue::Float64(f64::NAN),
            ],
        )
        .unwrap_err()
        .to_string()
        .contains("field value out of range")
    );
    let expected_timestamp = chrono::NaiveDate::from_ymd_opt(2024, 1, 2)
        .unwrap()
        .and_hms_micro_opt(8, 15, 23, 500_000)
        .unwrap()
        .and_utc()
        .timestamp_millis();
    assert_eq!(
        eval_make_timestamp_function(
            "make_timestamp",
            vec![
                StoredValue::Int32(2024),
                StoredValue::Int32(1),
                StoredValue::Int32(2),
                StoredValue::Int32(8),
                StoredValue::Int32(15),
                StoredValue::Float64(23.5),
            ],
        )
        .unwrap(),
        StoredValue::Timestamp(expected_timestamp)
    );
    let carried_timestamp = chrono::NaiveDate::from_ymd_opt(2024, 1, 2)
        .unwrap()
        .and_hms_micro_opt(0, 0, 0, 0)
        .unwrap()
        .and_utc()
        .timestamp_millis();
    assert_eq!(
        eval_make_timestamp_function(
            "make_timestamp",
            vec![
                StoredValue::Int32(2024),
                StoredValue::Int32(1),
                StoredValue::Int32(1),
                StoredValue::Int32(23),
                StoredValue::Int32(59),
                StoredValue::Float64(59.9999995),
            ],
        )
        .unwrap(),
        StoredValue::Timestamp(carried_timestamp)
    );
    assert_eq!(
        eval_make_timestamp_function(
            "make_timestamp",
            vec![
                StoredValue::Int32(2024),
                StoredValue::Int32(1),
                StoredValue::Int32(1),
                StoredValue::Int32(24),
                StoredValue::Int32(0),
                StoredValue::Float64(0.0),
            ],
        )
        .unwrap(),
        StoredValue::Timestamp(carried_timestamp)
    );
    eval_make_timestamp_function(
        "make_timestamp",
        vec![
            StoredValue::Int32(2024),
            StoredValue::Int32(1),
            StoredValue::Int32(1),
            StoredValue::Int32(24),
            StoredValue::Int32(0),
            StoredValue::Float64(0.000001),
        ],
    )
    .unwrap_err();
    assert!(
        eval_make_timestamp_function(
            "make_timestamp",
            vec![
                StoredValue::Int32(2024),
                StoredValue::Int32(1),
                StoredValue::Int32(1),
                StoredValue::Int32(0),
                StoredValue::Int32(0),
                StoredValue::Float64(f64::NAN),
            ],
        )
        .unwrap_err()
        .to_string()
        .contains("field value out of range")
    );
    eval_make_timestamp_function(
        "make_timestamp",
        vec![
            StoredValue::Int32(2024),
            StoredValue::Int32(1),
            StoredValue::Int32(1),
            StoredValue::Int32(0),
            StoredValue::Int32(60),
            StoredValue::Float64(0.0),
        ],
    )
    .unwrap_err();
    let expected_timestamptz = Utc
        .timestamp_opt(1_704_187_323, 500_000_000)
        .single()
        .unwrap()
        .timestamp_millis();
    assert_eq!(
        eval_to_timestamp_function("to_timestamp", vec![StoredValue::Float64(1_704_187_323.5)],)
            .unwrap(),
        StoredValue::Timestamp(expected_timestamptz)
    );
    assert_eq!(
        eval_to_timestamp_function("to_timestamp", vec![StoredValue::Float64(f64::INFINITY)])
            .unwrap(),
        StoredValue::Timestamp(i64::MAX)
    );
    assert_eq!(stored_timestamp_to_string(i64::MAX), "infinity");
    assert_eq!(
        eval_to_timestamp_function(
            "to_timestamp",
            vec![StoredValue::Float64(f64::NEG_INFINITY)]
        )
        .unwrap(),
        StoredValue::Timestamp(i64::MIN)
    );
    assert_eq!(stored_timestamp_to_string(i64::MIN), "-infinity");
    assert!(
        eval_to_timestamp_function("to_timestamp", vec![StoredValue::Float64(f64::NAN)])
            .unwrap_err()
            .to_string()
            .contains("timestamp cannot be NaN")
    );
    assert!(
        eval_to_timestamp_function("to_timestamp", vec![StoredValue::Float64(1.0e20)])
            .unwrap_err()
            .to_string()
            .contains("timestamp out of range")
    );
    assert_eq!(
        eval_make_interval_function(
            "make_interval",
            vec![
                StoredValue::Int32(1),
                StoredValue::Int32(2),
                StoredValue::Int32(0),
                StoredValue::Int32(3),
                StoredValue::Int32(4),
                StoredValue::Int32(5),
                StoredValue::Float64(6.5),
            ],
        )
        .unwrap(),
        StoredValue::Interval(StoredIntervalValue {
            months: 14,
            millis: 273_906_500,
        })
    );
    assert_eq!(
        eval_date_part_function(
            "date_part",
            vec![
                StoredValue::Text("epoch".to_owned()),
                StoredValue::Interval(StoredIntervalValue {
                    months: 0,
                    millis: 273_906_500,
                }),
            ],
        )
        .unwrap(),
        StoredValue::Float64(273_906.5)
    );
    assert_eq!(
        eval_date_part_function(
            "date_part",
            vec![
                StoredValue::Text("second".to_owned()),
                StoredValue::Interval(StoredIntervalValue {
                    months: 0,
                    millis: 273_906_500,
                }),
            ],
        )
        .unwrap(),
        StoredValue::Float64(6.5)
    );
    assert_eq!(
        eval_date_part_function(
            "extract",
            vec![
                StoredValue::Text("second".to_owned()),
                StoredValue::Interval(StoredIntervalValue {
                    months: 0,
                    millis: 273_906_500,
                }),
            ],
        )
        .unwrap(),
        StoredValue::Numeric(parse_stored_decimal("6.500000").unwrap())
    );
    assert_eq!(
        eval_date_part_function(
            "date_part",
            vec![
                StoredValue::Text("epoch".to_owned()),
                StoredValue::Interval(StoredIntervalValue {
                    months: 12,
                    millis: 0,
                }),
            ],
        )
        .unwrap(),
        StoredValue::Float64(31_557_600.0)
    );
    assert_eq!(
        eval_age_function(
            "age",
            vec![
                StoredValue::Timestamp(timestamp),
                StoredValue::Text("2024-01-01 00:00:00".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Interval(StoredIntervalValue {
            months: 0,
            millis: 131_696_000,
        })
    );
    assert_eq!(
        eval_age_function(
            "age",
            vec![
                StoredValue::Timestamp(i64::MAX),
                StoredValue::Timestamp(timestamp),
            ],
        )
        .unwrap(),
        StoredValue::Interval(stored_interval_infinity(false))
    );
    assert_eq!(
        eval_age_function(
            "age",
            vec![
                StoredValue::Timestamp(timestamp),
                StoredValue::Timestamp(i64::MAX),
            ],
        )
        .unwrap(),
        StoredValue::Interval(stored_interval_infinity(true))
    );
    assert_eq!(
        eval_age_function(
            "age",
            vec![
                StoredValue::Timestamp(i64::MIN),
                StoredValue::Timestamp(i64::MAX),
            ],
        )
        .unwrap(),
        StoredValue::Interval(stored_interval_infinity(true))
    );
    let err = eval_age_function(
        "age",
        vec![
            StoredValue::Timestamp(i64::MAX),
            StoredValue::Timestamp(i64::MAX),
        ],
    )
    .unwrap_err();
    assert!(err.to_string().contains("interval is out of range"));
    assert_eq!(
        eval_to_char_function(
            "to_char",
            vec![
                StoredValue::Timestamp(timestamp),
                StoredValue::Text("YYYY-MM-DD HH24:MI:SS".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Text("2024-01-02 12:34:56".to_owned())
    );
    assert_eq!(
        eval_to_char_function(
            "to_char",
            vec![
                StoredValue::Timestamp(timestamp),
                StoredValue::Text("yyyy-mm-dd hh24:mi:ss".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Text("2024-01-02 12:34:56".to_owned())
    );
    assert_eq!(
        eval_to_char_function(
            "to_char",
            vec![
                StoredValue::Date(19_724),
                StoredValue::Text("YYYY-MM-DD".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Text("2024-01-02".to_owned())
    );
    let one_bc_timestamp = chrono::NaiveDate::from_ymd_opt(0, 1, 1)
        .unwrap()
        .and_hms_opt(0, 0, 0)
        .unwrap()
        .and_utc()
        .timestamp_millis();
    assert_eq!(
        eval_to_char_function(
            "to_char",
            vec![
                StoredValue::Timestamp(one_bc_timestamp),
                StoredValue::Text("YYYY-MM-DD".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Text("0001-01-01".to_owned())
    );
    assert_eq!(
        eval_to_char_function(
            "to_char",
            vec![
                StoredValue::Timestamp(i64::MAX),
                StoredValue::Text("YYYY".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Text("infinity".to_owned())
    );
    assert_eq!(
        eval_to_char_function(
            "to_char",
            vec![
                StoredValue::Timestamp(i64::MIN),
                StoredValue::Text("YYYY".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Text("-infinity".to_owned())
    );
    assert_eq!(
        eval_to_char_function(
            "to_char",
            vec![
                StoredValue::Date(DATE_POS_INFINITY_DAYS),
                StoredValue::Text("YYYY".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Text("infinity".to_owned())
    );
    assert_eq!(
        eval_to_char_function(
            "to_char",
            vec![
                StoredValue::Date(DATE_NEG_INFINITY_DAYS),
                StoredValue::Text("YYYY".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Text("-infinity".to_owned())
    );
    assert_eq!(
        eval_to_char_function(
            "to_char",
            vec![
                StoredValue::Text("2024-01-02 08:15:23".to_owned()),
                StoredValue::Text("YYYY-MM-DD HH24:MI:SS".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Text("2024-01-02 08:15:23".to_owned())
    );
    assert_eq!(
        eval_to_char_function(
            "to_char",
            vec![
                StoredValue::Timestamp(timestamp),
                StoredValue::Text(r#"YYYY-MM-DD"T"HH24:MI:SS"Z""#.to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Text("2024-01-02T12:34:56Z".to_owned())
    );
    assert_eq!(
        eval_to_char_function(
            "to_char",
            vec![
                StoredValue::Timestamp(timestamp),
                StoredValue::Text(r#""YYYY" YYYY"#.to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Text("YYYY 2024".to_owned())
    );
    assert_eq!(
        eval_to_char_function(
            "to_char",
            vec![
                StoredValue::Timestamp(timestamp),
                StoredValue::Text(r#"YYYY"-"MM"-"DD"#.to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Text("2024-01-02".to_owned())
    );
    assert_eq!(
        eval_to_char_function(
            "to_char",
            vec![
                StoredValue::Timestamp(timestamp),
                StoredValue::Text(r#"YYYY"ab""cd"MM"#.to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Text(r#"2024ab"cd01"#.to_owned())
    );
}

#[cfg(test)]
#[test]
fn make_date_and_timestamp_use_postgresql_sql_year_semantics() {
    let year_zero_date_err = eval_make_date_function(
        "make_date",
        vec![
            StoredValue::Int32(0),
            StoredValue::Int32(1),
            StoredValue::Int32(1),
        ],
    )
    .unwrap_err()
    .to_string();
    assert!(year_zero_date_err.contains("date field value out of range"));

    let year_zero_timestamp_err = eval_make_timestamp_function(
        "make_timestamp",
        vec![
            StoredValue::Int32(0),
            StoredValue::Int32(1),
            StoredValue::Int32(1),
            StoredValue::Int32(0),
            StoredValue::Int32(0),
            StoredValue::Float64(0.0),
        ],
    )
    .unwrap_err()
    .to_string();
    assert!(year_zero_timestamp_err.contains("date field value out of range"));

    let one_bc_date = chrono::NaiveDate::from_ymd_opt(0, 1, 1).unwrap();
    assert_eq!(
        eval_make_date_function(
            "make_date",
            vec![
                StoredValue::Int32(-1),
                StoredValue::Int32(1),
                StoredValue::Int32(1),
            ],
        )
        .unwrap(),
        StoredValue::Date(naive_date_to_days(one_bc_date).unwrap())
    );

    let forty_four_bc_date = chrono::NaiveDate::from_ymd_opt(-43, 3, 15).unwrap();
    assert_eq!(
        eval_make_date_function(
            "make_date",
            vec![
                StoredValue::Int32(-44),
                StoredValue::Int32(3),
                StoredValue::Int32(15),
            ],
        )
        .unwrap(),
        StoredValue::Date(naive_date_to_days(forty_four_bc_date).unwrap())
    );

    let one_bc_timestamp = one_bc_date
        .and_hms_micro_opt(0, 0, 0, 0)
        .unwrap()
        .and_utc()
        .timestamp_millis();
    assert_eq!(
        eval_make_timestamp_function(
            "make_timestamp",
            vec![
                StoredValue::Int32(-1),
                StoredValue::Int32(1),
                StoredValue::Int32(1),
                StoredValue::Int32(0),
                StoredValue::Int32(0),
                StoredValue::Float64(0.0),
            ],
        )
        .unwrap(),
        StoredValue::Timestamp(one_bc_timestamp)
    );

    let invalid_date_err = eval_make_timestamp_function(
        "make_timestamp",
        vec![
            StoredValue::Int32(2024),
            StoredValue::Int32(2),
            StoredValue::Int32(30),
            StoredValue::Int32(0),
            StoredValue::Int32(0),
            StoredValue::Float64(0.0),
        ],
    )
    .unwrap_err()
    .to_string();
    assert!(invalid_date_err.contains("date field value out of range"));

    let invalid_time_err = eval_make_timestamp_function(
        "make_timestamp",
        vec![
            StoredValue::Int32(2024),
            StoredValue::Int32(1),
            StoredValue::Int32(1),
            StoredValue::Int32(24),
            StoredValue::Int32(0),
            StoredValue::Float64(0.000001),
        ],
    )
    .unwrap_err()
    .to_string();
    assert!(invalid_time_err.contains("time field value out of range"));
}

#[cfg(test)]
#[test]
fn interval_epoch_uses_postgresql_symbolic_month_semantics() {
    fn interval_epoch_seconds(months: i32, millis: i64) -> f64 {
        match eval_date_part_function(
            "date_part",
            vec![
                StoredValue::Text("epoch".to_owned()),
                StoredValue::Interval(StoredIntervalValue { months, millis }),
            ],
        )
        .unwrap()
        {
            StoredValue::Float64(value) => value,
            other => panic!("expected epoch to be float64, got {:?}", other),
        }
    }

    assert_eq!(interval_epoch_seconds(1, 0), 2_592_000.0);
    assert_eq!(interval_epoch_seconds(11, 0), 28_512_000.0);
    assert_eq!(interval_epoch_seconds(12, 0), 31_557_600.0);
    assert_eq!(interval_epoch_seconds(13, 0), 34_149_600.0);
    assert_eq!(interval_epoch_seconds(-1, 0), -2_592_000.0);
    assert_eq!(interval_epoch_seconds(-13, 0), -34_149_600.0);

    let mixed_interval = eval_make_interval_function(
        "make_interval",
        vec![
            StoredValue::Int32(2),
            StoredValue::Int32(3),
            StoredValue::Int32(0),
            StoredValue::Int32(1),
            StoredValue::Int32(2),
            StoredValue::Int32(3),
            StoredValue::Float64(4.0),
        ],
    )
    .unwrap();
    assert_eq!(
        eval_date_part_function(
            "date_part",
            vec![StoredValue::Text("epoch".to_owned()), mixed_interval],
        )
        .unwrap(),
        StoredValue::Float64(70_984_984.0)
    );
}

#[cfg(test)]
#[test]
fn cast_expr_supports_text_and_identity_targets() {
    let table = test_db9_table(&[Db9TypeKind::Db9TypeKindInt32]);
    let row = StoredRow {
        values: vec![StoredValue::Int32(42)],
    };
    let cast_to_text = test_db9_cast_expr(
        test_db9_column_expr(0, Db9TypeKind::Db9TypeKindInt32),
        Db9TypeKind::Db9TypeKindText,
    );
    assert_eq!(
        eval_expr(&cast_to_text, &table, &row).unwrap(),
        StoredValue::Text("42".to_owned())
    );

    let identity_cast = test_db9_cast_expr(
        test_db9_func_expr(
            "date_part",
            Db9TypeKind::Db9TypeKindFloat64,
            vec![
                test_db9_text_const_expr("epoch"),
                test_db9_func_expr(
                    "make_interval",
                    Db9TypeKind::Db9TypeKindInterval,
                    vec![
                        test_db9_int32_const_expr(0),
                        test_db9_int32_const_expr(0),
                        test_db9_int32_const_expr(0),
                        test_db9_int32_const_expr(2),
                        test_db9_int32_const_expr(3),
                        test_db9_int32_const_expr(4),
                        test_db9_numeric_const_expr("5.5"),
                    ],
                ),
            ],
        ),
        Db9TypeKind::Db9TypeKindFloat64,
    );
    assert_eq!(
        eval_expr(
            &identity_cast,
            &test_db9_table(&[]),
            &StoredRow { values: vec![] }
        )
        .unwrap(),
        StoredValue::Float64(183_845.5)
    );
}

#[cfg(test)]
#[test]
fn interval_datetime_functions_cover_defaults_nulls_and_reverse_order() {
    assert_eq!(
        eval_make_interval_function("make_interval", vec![]).unwrap(),
        StoredValue::Interval(StoredIntervalValue {
            months: 0,
            millis: 0,
        })
    );
    assert_eq!(
        eval_make_interval_function(
            "make_interval",
            vec![
                StoredValue::Int32(1),
                StoredValue::Int32(2),
                StoredValue::Int32(0),
                StoredValue::Int32(3),
                StoredValue::Int32(4),
                StoredValue::Int32(5),
                StoredValue::Null,
            ],
        )
        .unwrap(),
        StoredValue::Null
    );
    assert_eq!(
        eval_age_function(
            "age",
            vec![
                StoredValue::Text("2024-01-01 00:00:00".to_owned()),
                StoredValue::Text("2024-02-01 00:00:00".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Interval(StoredIntervalValue {
            months: -1,
            millis: 0,
        })
    );
    assert_eq!(
        eval_age_function(
            "age",
            vec![
                StoredValue::Null,
                StoredValue::Text("2024-02-01 00:00:00".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Null
    );
    assert_eq!(
        eval_age_function(
            "age",
            vec![
                StoredValue::Text("2024-05-01 08:00:00".to_owned()),
                StoredValue::Text("2024-03-15 12:34:56.789".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Interval(StoredIntervalValue {
            months: 1,
            millis: 1_452_303_211,
        })
    );
}

#[cfg(test)]
#[test]
fn function_call_aliases_dispatch_to_existing_scalar_evaluators() {
    let table = test_db9_table(&[]);
    let row = StoredRow { values: vec![] };
    let timestamp = 1_704_198_896_000;

    assert_eq!(
        eval_function_call(
            &test_db9_func_call(
                "substr",
                vec![
                    test_db9_text_const_expr("  Bravo  "),
                    test_db9_int32_const_expr(3),
                    test_db9_int32_const_expr(5),
                ],
            ),
            &table,
            &row,
        )
        .unwrap(),
        StoredValue::Text("Bravo".to_owned())
    );
    assert_eq!(
        eval_function_call(
            &test_db9_func_call("trim", vec![test_db9_text_const_expr("  Bravo  ")]),
            &table,
            &row,
        )
        .unwrap(),
        StoredValue::Text("Bravo".to_owned())
    );
    assert_eq!(
        eval_function_call(
            &test_db9_func_call(
                "position",
                vec![
                    test_db9_text_const_expr("  Bravo  "),
                    test_db9_text_const_expr("Bravo"),
                ],
            ),
            &table,
            &row,
        )
        .unwrap(),
        StoredValue::Int32(3)
    );
    assert_eq!(
        eval_function_call(
            &test_db9_func_call("ceiling", vec![test_db9_float64_const_expr(-20.6)]),
            &table,
            &row,
        )
        .unwrap(),
        StoredValue::Float64(-20.0)
    );
    assert_eq!(
        eval_function_call(
            &test_db9_func_call(
                "extract",
                vec![
                    test_db9_text_const_expr("day"),
                    test_db9_timestamp_const_expr(timestamp),
                ],
            ),
            &table,
            &row,
        )
        .unwrap(),
        StoredValue::Numeric(parse_stored_decimal("2").unwrap())
    );
    assert_eq!(
        eval_function_call(
            &test_db9_func_call("date", vec![test_db9_date_const_expr(19_725)]),
            &table,
            &row,
        )
        .unwrap(),
        StoredValue::Date(19_725)
    );
    assert_eq!(
        eval_function_call(
            &test_db9_func_call(
                "make_date",
                vec![
                    test_db9_int32_const_expr(2024),
                    test_db9_int32_const_expr(1),
                    test_db9_int32_const_expr(2),
                ],
            ),
            &table,
            &row,
        )
        .unwrap(),
        StoredValue::Date(19_724)
    );
    assert_eq!(
        eval_function_call(
            &test_db9_func_call(
                "make_time",
                vec![
                    test_db9_int32_const_expr(8),
                    test_db9_int32_const_expr(15),
                    test_db9_float64_const_expr(23.5),
                ],
            ),
            &table,
            &row,
        )
        .unwrap(),
        StoredValue::Time(29_723_500_000)
    );
    let expected_timestamp = chrono::NaiveDate::from_ymd_opt(2024, 1, 2)
        .unwrap()
        .and_hms_micro_opt(8, 15, 23, 500_000)
        .unwrap()
        .and_utc()
        .timestamp_millis();
    assert_eq!(
        eval_function_call(
            &test_db9_func_call(
                "make_timestamp",
                vec![
                    test_db9_int32_const_expr(2024),
                    test_db9_int32_const_expr(1),
                    test_db9_int32_const_expr(2),
                    test_db9_int32_const_expr(8),
                    test_db9_int32_const_expr(15),
                    test_db9_float64_const_expr(23.5),
                ],
            ),
            &table,
            &row,
        )
        .unwrap(),
        StoredValue::Timestamp(expected_timestamp)
    );
    let expected_timestamptz = Utc
        .timestamp_opt(1_704_187_323, 500_000_000)
        .single()
        .unwrap()
        .timestamp_millis();
    assert_eq!(
        eval_function_call(
            &test_db9_func_call(
                "to_timestamp",
                vec![test_db9_float64_const_expr(1_704_187_323.5)],
            ),
            &table,
            &row,
        )
        .unwrap(),
        StoredValue::Timestamp(expected_timestamptz)
    );
}

#[cfg(test)]
#[test]
fn lower_upper_use_pg_simple_unicode_case_mapping() {
    let table = test_db9_table(&[]);
    let row = StoredRow { values: vec![] };

    assert_eq!(
        eval_function_call(
            &test_db9_func_call("lower", vec![test_db9_text_const_expr("\u{0130}\u{03A3}")],),
            &table,
            &row,
        )
        .unwrap(),
        StoredValue::Text("i\u{03C3}".to_owned())
    );
    assert_eq!(
        eval_function_call(
            &test_db9_func_call(
                "upper",
                vec![test_db9_text_const_expr("\u{00DF}\u{FB03}\u{03C3}")],
            ),
            &table,
            &row,
        )
        .unwrap(),
        StoredValue::Text("\u{00DF}\u{FB03}\u{03A3}".to_owned())
    );
    assert_eq!(
        eval_function_call(
            &test_db9_func_call(
                "initcap",
                vec![test_db9_text_const_expr(
                    "\u{0130}\u{00DF} \u{0149} \u{FB03} \u{03C3}\u{03A3}",
                )],
            ),
            &table,
            &row,
        )
        .unwrap(),
        StoredValue::Text("\u{0130}\u{00DF} \u{0149} \u{FB03} \u{03A3}\u{03C3}".to_owned())
    );
}

#[cfg(test)]
#[test]
fn extended_string_functions_match_server_semantics() {
    assert_eq!(
        eval_concat_function(vec![
            StoredValue::Text("a".to_owned()),
            StoredValue::Null,
            StoredValue::Int32(7),
        ])
        .unwrap(),
        StoredValue::Text("a7".to_owned())
    );
    assert_eq!(
        eval_concat_ws_function(vec![
            StoredValue::Text("|".to_owned()),
            StoredValue::Text("alpha".to_owned()),
            StoredValue::Null,
            StoredValue::Int32(7),
        ])
        .unwrap(),
        StoredValue::Text("alpha|7".to_owned())
    );
    assert_eq!(
        eval_concat_ws_function(vec![
            StoredValue::Int32(7),
            StoredValue::Text("alpha".to_owned()),
            StoredValue::Null,
            StoredValue::Bytes(vec![0xde, 0xad]),
        ])
        .unwrap(),
        StoredValue::Text("alpha7\\xdead".to_owned())
    );
    assert_eq!(
        eval_pad_function(
            "lpad",
            vec![
                StoredValue::Text("Bravo".to_owned()),
                StoredValue::Int32(8),
                StoredValue::Text("xy".to_owned()),
            ],
            PadSide::Left,
        )
        .unwrap(),
        StoredValue::Text("xyxBravo".to_owned())
    );
    assert_eq!(
        eval_repeat_function(
            "repeat",
            vec![StoredValue::Text("ab".to_owned()), StoredValue::Int32(2)],
        )
        .unwrap(),
        StoredValue::Text("abab".to_owned())
    );
    assert_eq!(
        eval_replace_function(
            "replace",
            vec![
                StoredValue::Text("Bravo".to_owned()),
                StoredValue::Text("av".to_owned()),
                StoredValue::Text("_".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Text("Br_o".to_owned())
    );
    assert_eq!(
        eval_initcap_function("initcap", vec![StoredValue::Text("hello-world".to_owned())],)
            .unwrap(),
        StoredValue::Text("Hello-World".to_owned())
    );
    assert_eq!(
        eval_split_part_function(
            "split_part",
            vec![
                StoredValue::Text("a-Bravo-c".to_owned()),
                StoredValue::Text("-".to_owned()),
                StoredValue::Int32(2),
            ],
        )
        .unwrap(),
        StoredValue::Text("Bravo".to_owned())
    );
    assert_eq!(
        eval_split_part_function(
            "split_part",
            vec![
                StoredValue::Text("a,b,c,d".to_owned()),
                StoredValue::Text(",".to_owned()),
                StoredValue::Int64(-2),
            ],
        )
        .unwrap(),
        StoredValue::Text("c".to_owned())
    );
    assert_eq!(
        eval_split_part_function(
            "split_part",
            vec![
                StoredValue::Text("abc".to_owned()),
                StoredValue::Text(String::new()),
                StoredValue::Int32(1),
            ],
        )
        .unwrap(),
        StoredValue::Text("abc".to_owned())
    );
    assert_eq!(
        eval_split_part_function(
            "split_part",
            vec![
                StoredValue::Text("abc".to_owned()),
                StoredValue::Text(String::new()),
                StoredValue::Int32(2),
            ],
        )
        .unwrap(),
        StoredValue::Text(String::new())
    );
    assert_eq!(
        eval_split_part_function(
            "split_part",
            vec![
                StoredValue::Text("abc".to_owned()),
                StoredValue::Text(String::new()),
                StoredValue::Int32(-1),
            ],
        )
        .unwrap(),
        StoredValue::Text("abc".to_owned())
    );
    let err = eval_split_part_function(
        "split_part",
        vec![
            StoredValue::Text("a,b,c".to_owned()),
            StoredValue::Text(",".to_owned()),
            StoredValue::Int32(0),
        ],
    )
    .unwrap_err();
    assert!(err.to_string().contains("field position must not be zero"));
    assert_eq!(
        eval_translate_function(
            "translate",
            vec![
                StoredValue::Text("bravo".to_owned()),
                StoredValue::Text("ab".to_owned()),
                StoredValue::Text("12".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Text("2r1vo".to_owned())
    );
    assert_eq!(
        eval_quote_ident_function(
            "quote_ident",
            vec![StoredValue::Text("Mixed Name".to_owned())],
        )
        .unwrap(),
        StoredValue::Text("\"Mixed Name\"".to_owned())
    );
    assert_eq!(
        eval_quote_literal_function("quote_literal", vec![StoredValue::Text("it's".to_owned())],)
            .unwrap(),
        StoredValue::Text("'it''s'".to_owned())
    );
    assert_eq!(
        eval_quote_nullable_function("quote_nullable", vec![StoredValue::Null]).unwrap(),
        StoredValue::Text("NULL".to_owned())
    );
    assert_eq!(
        eval_overlay_function(
            "overlay",
            vec![
                StoredValue::Text("Bravo".to_owned()),
                StoredValue::Text("ZZ".to_owned()),
                StoredValue::Int32(2),
                StoredValue::Int32(2),
            ],
        )
        .unwrap(),
        StoredValue::Text("BZZvo".to_owned())
    );
    assert_eq!(
        eval_format_function(vec![
            StoredValue::Text("%s:%L:%I".to_owned()),
            StoredValue::Int32(7),
            StoredValue::Text("it's".to_owned()),
            StoredValue::Text("odd name".to_owned()),
        ])
        .unwrap(),
        StoredValue::Text("7:'it''s':\"odd name\"".to_owned())
    );
}

#[cfg(test)]
#[test]
fn quote_ident_rejects_non_text_values() {
    let err = eval_quote_ident_function("quote_ident", vec![StoredValue::Int32(7)]).unwrap_err();
    assert!(err.to_string().contains("quote_ident(integer)"));
}

#[cfg(test)]
#[test]
fn extended_math_functions_match_server_semantics() {
    assert_eq!(
        eval_trunc_function("trunc", vec![StoredValue::Float64(8.75)]).unwrap(),
        StoredValue::Float64(8.0)
    );
    assert_eq!(
        eval_round_function("round", vec![StoredValue::Int32(8)]).unwrap(),
        StoredValue::Float64(8.0)
    );
    assert_eq!(
        eval_mod_function("mod", vec![StoredValue::Int64(27), StoredValue::Int64(4)]).unwrap(),
        StoredValue::Int64(3)
    );
    assert_eq!(
        eval_mod_function(
            "mod",
            vec![StoredValue::Int32(i32::MIN), StoredValue::Int32(-1)],
        )
        .unwrap(),
        StoredValue::Int32(0)
    );
    assert_eq!(
        eval_mod_function(
            "mod",
            vec![StoredValue::Int64(i64::MIN), StoredValue::Int64(-1)],
        )
        .unwrap(),
        StoredValue::Int64(0)
    );
    assert_eq!(
        eval_mod_function(
            "mod",
            vec![StoredValue::Int64(i64::MIN), StoredValue::Int32(-1)],
        )
        .unwrap(),
        StoredValue::Int64(0)
    );
    let err =
        eval_mod_function("mod", vec![StoredValue::Int64(5), StoredValue::Int64(0)]).unwrap_err();
    assert!(err.to_string().contains("division by zero"));
    let float_mod = eval_mod_function(
        "mod",
        vec![StoredValue::Float64(5.0), StoredValue::Float64(2.0)],
    )
    .unwrap_err();
    assert!(float_mod.to_string().contains("does not support"));
    assert_eq!(
        eval_mod_function("mod", vec![StoredValue::Null, StoredValue::Int64(3)]).unwrap(),
        StoredValue::Null
    );
    assert_eq!(
        eval_mod_function("mod", vec![StoredValue::Int32(7), StoredValue::Int64(3)]).unwrap(),
        StoredValue::Int64(1)
    );
    assert_eq!(
        eval_mod_function("mod", vec![StoredValue::Int64(7), StoredValue::Int32(3)]).unwrap(),
        StoredValue::Int64(1)
    );
    let mixed_zero =
        eval_mod_function("mod", vec![StoredValue::Int32(7), StoredValue::Int64(0)]).unwrap_err();
    assert!(mixed_zero.to_string().contains("division by zero"));
    assert_eq!(
        eval_mod_function(
            "mod",
            vec![StoredValue::Int64(i64::MIN), StoredValue::Int32(-1)],
        )
        .unwrap(),
        StoredValue::Int64(0)
    );
    let numeric_mod = eval_mod_function(
        "mod",
        vec![
            StoredValue::Numeric(StoredDecimal {
                lo: 7,
                mid: 0,
                hi: 0,
                negative: false,
                scale: 0,
                special: None,
            }),
            StoredValue::Numeric(StoredDecimal {
                lo: 3,
                mid: 0,
                hi: 0,
                negative: false,
                scale: 0,
                special: None,
            }),
        ],
    )
    .unwrap_err();
    assert!(numeric_mod.to_string().contains("does not support"));
    assert_eq!(
        eval_sign_function("sign", vec![StoredValue::Int32(-7)]).unwrap(),
        StoredValue::Float64(-1.0)
    );
    assert_eq!(
        eval_sign_function("sign", vec![StoredValue::Int64(0)]).unwrap(),
        StoredValue::Float64(0.0)
    );
    assert_eq!(
        eval_sign_function("sign", vec![StoredValue::Float64(2.5)]).unwrap(),
        StoredValue::Float64(1.0)
    );
    assert_eq!(
        eval_pi_function("pi", vec![]).unwrap(),
        StoredValue::Float64(std::f64::consts::PI)
    );

    let sqrt = eval_float64_unary_math_function("sqrt", vec![StoredValue::Int32(16)], |value| {
        value.sqrt()
    })
    .unwrap();
    let cbrt = eval_float64_unary_math_function("cbrt", vec![StoredValue::Int32(8)], pg_like_cbrt)
        .unwrap();
    let power =
        eval_power_function("power", vec![StoredValue::Int32(2), StoredValue::Int32(3)]).unwrap();
    let exp =
        eval_float64_unary_math_function("exp", vec![StoredValue::Int32(0)], |value| value.exp())
            .unwrap();
    let ln =
        eval_float64_unary_math_function("ln", vec![StoredValue::Int32(1)], |value| value.ln())
            .unwrap();
    let log10 = eval_float64_unary_math_function("log10", vec![StoredValue::Int32(100)], |value| {
        value.log10()
    })
    .unwrap();
    let degrees = eval_float64_unary_math_function(
        "degrees",
        vec![StoredValue::Float64(std::f64::consts::PI)],
        |value| value.to_degrees(),
    )
    .unwrap();
    let radians =
        eval_float64_unary_math_function("radians", vec![StoredValue::Int32(180)], |value| {
            value.to_radians()
        })
        .unwrap();
    let asin = eval_float64_unary_math_function("asin", vec![StoredValue::Float64(0.0)], |value| {
        value.asin()
    })
    .unwrap();
    let acos = eval_float64_unary_math_function("acos", vec![StoredValue::Float64(1.0)], |value| {
        value.acos()
    })
    .unwrap();
    let atan = eval_float64_unary_math_function("atan", vec![StoredValue::Float64(0.0)], |value| {
        value.atan()
    })
    .unwrap();
    let atan2 = eval_atan2_function(
        "atan2",
        vec![StoredValue::Float64(1.0), StoredValue::Float64(1.0)],
    )
    .unwrap();
    let hashtext =
        eval_hashtext_function("hashtext", vec![StoredValue::Text("hello".to_owned())]).unwrap();
    let width_bucket = eval_width_bucket_function(
        "width_bucket",
        vec![
            StoredValue::Float64(5.0),
            StoredValue::Float64(0.0),
            StoredValue::Float64(10.0),
            StoredValue::Int32(5),
        ],
    )
    .unwrap();

    let assert_float = |value: StoredValue, expected: f64| match value {
        StoredValue::Float64(value) => assert!((value - expected).abs() < 1e-12),
        other => panic!("expected FLOAT64 result, got {:?}", other),
    };

    assert_float(sqrt, 4.0);
    assert_float(cbrt, 2.0);
    assert_float(power, 8.0);
    assert_float(exp, 1.0);
    assert_float(ln, 0.0);
    assert_float(log10, 2.0);
    assert_float(degrees, 180.0);
    assert_float(radians, std::f64::consts::PI);
    assert_float(asin, 0.0);
    assert_float(acos, 0.0);
    assert_float(atan, 0.0);
    assert_float(atan2, std::f64::consts::FRAC_PI_4);
    assert_eq!(hashtext, StoredValue::Int32(-1_870_292_951));
    assert_eq!(width_bucket, StoredValue::Int32(3));
    assert_eq!(
        eval_width_bucket_function(
            "width_bucket",
            vec![
                StoredValue::Float64(f64::INFINITY),
                StoredValue::Float64(0.0),
                StoredValue::Float64(10.0),
                StoredValue::Int32(4),
            ],
        )
        .unwrap(),
        StoredValue::Int32(5)
    );
    assert_eq!(
        eval_width_bucket_function(
            "width_bucket",
            vec![
                StoredValue::Float64(f64::NEG_INFINITY),
                StoredValue::Float64(0.0),
                StoredValue::Float64(10.0),
                StoredValue::Int32(4),
            ],
        )
        .unwrap(),
        StoredValue::Int32(0)
    );
    let width_bucket_overflow = eval_width_bucket_function(
        "width_bucket",
        vec![
            StoredValue::Float64(10.0),
            StoredValue::Float64(0.0),
            StoredValue::Float64(1.0),
            StoredValue::Int32(i32::MAX),
        ],
    )
    .unwrap_err();
    assert!(
        width_bucket_overflow
            .to_string()
            .contains("integer out of range")
    );
    assert_eq!(
        eval_width_bucket_function(
            "width_bucket",
            vec![
                StoredValue::Numeric(parse_stored_decimal("9007199254740993").unwrap()),
                StoredValue::Numeric(parse_stored_decimal("9007199254740992").unwrap()),
                StoredValue::Numeric(parse_stored_decimal("9007199254740994").unwrap()),
                StoredValue::Int32(2),
            ],
        )
        .unwrap(),
        StoredValue::Int32(2)
    );
}

#[cfg(test)]
#[test]
fn math_domain_errors_match_db9_local_contract() {
    let sqrt_err = eval_sqrt_function("sqrt", vec![StoredValue::Float64(-1.0)]).unwrap_err();
    assert!(
        sqrt_err
            .to_string()
            .contains("cannot take square root of a negative number")
    );

    let ln_err = eval_ln_function("ln", vec![StoredValue::Float64(-1.0)]).unwrap_err();
    assert!(
        ln_err
            .to_string()
            .contains("cannot take logarithm of a negative number")
    );

    let ln_zero_err = eval_ln_function("ln", vec![StoredValue::Float64(0.0)]).unwrap_err();
    assert!(
        ln_zero_err
            .to_string()
            .contains("cannot take logarithm of zero")
    );

    let log10_err = eval_log10_function("log10", vec![StoredValue::Float64(0.0)]).unwrap_err();
    assert!(
        log10_err
            .to_string()
            .contains("cannot take logarithm of zero")
    );

    let asin_err = eval_asin_function("asin", vec![StoredValue::Float64(2.0)]).unwrap_err();
    assert!(asin_err.to_string().contains("input is out of range"));
    let asin_inf_err =
        eval_asin_function("asin", vec![StoredValue::Float64(f64::INFINITY)]).unwrap_err();
    assert!(asin_inf_err.to_string().contains("input is out of range"));
    match eval_asin_function("asin", vec![StoredValue::Float64(f64::NAN)]).unwrap() {
        StoredValue::Float64(value) => assert!(value.is_nan()),
        other => panic!("expected NaN float64 result, got {:?}", other),
    }

    let acos_err = eval_acos_function("acos", vec![StoredValue::Float64(-2.0)]).unwrap_err();
    assert!(acos_err.to_string().contains("input is out of range"));
    let acos_neg_inf_err =
        eval_acos_function("acos", vec![StoredValue::Float64(f64::NEG_INFINITY)]).unwrap_err();
    assert!(
        acos_neg_inf_err
            .to_string()
            .contains("input is out of range")
    );

    let exp_numeric_err = eval_exp_function(
        "exp",
        vec![StoredValue::Numeric(parse_stored_decimal("1000").unwrap())],
    )
    .unwrap_err();
    assert!(
        exp_numeric_err
            .to_string()
            .contains("value overflows numeric format")
    );

    let exp_float_err = eval_exp_function("exp", vec![StoredValue::Float64(1000.0)]).unwrap_err();
    assert!(
        exp_float_err
            .to_string()
            .contains("value overflows numeric format")
    );
    assert_eq!(
        eval_exp_function("exp", vec![StoredValue::Float64(f64::INFINITY)]).unwrap(),
        StoredValue::Float64(f64::INFINITY)
    );

    let power_domain_err = eval_power_function(
        "power",
        vec![StoredValue::Float64(-1.0), StoredValue::Float64(0.5)],
    )
    .unwrap_err();
    assert!(
        power_domain_err
            .to_string()
            .contains("a negative number raised to a non-integer power yields a complex result")
    );
    let power_negative_infinity_domain_err = eval_power_function(
        "power",
        vec![
            StoredValue::Float64(f64::NEG_INFINITY),
            StoredValue::Float64(0.5),
        ],
    )
    .unwrap_err();
    assert!(
        power_negative_infinity_domain_err
            .to_string()
            .contains("a negative number raised to a non-integer power yields a complex result")
    );
    let power_zero_negative_err = eval_power_function(
        "power",
        vec![StoredValue::Float64(0.0), StoredValue::Float64(-1.0)],
    )
    .unwrap_err();
    assert!(
        power_zero_negative_err
            .to_string()
            .contains("zero raised to a negative power is undefined")
    );

    let power_overflow_err = eval_power_function(
        "power",
        vec![StoredValue::Float64(10.0), StoredValue::Float64(400.0)],
    )
    .unwrap_err();
    assert!(
        power_overflow_err
            .to_string()
            .contains("value overflows numeric format")
    );
    assert_eq!(
        eval_power_function(
            "power",
            vec![
                StoredValue::Float64(f64::INFINITY),
                StoredValue::Float64(2.0)
            ],
        )
        .unwrap(),
        StoredValue::Float64(f64::INFINITY)
    );

    let power_ok = eval_power_function(
        "power",
        vec![StoredValue::Float64(-2.0), StoredValue::Float64(3.0)],
    )
    .unwrap();
    match power_ok {
        StoredValue::Float64(value) => assert!((value + 8.0).abs() < 1e-12),
        other => panic!("expected float64 power result, got {:?}", other),
    }

    let width_bucket_nan_err = eval_width_bucket_function(
        "width_bucket",
        vec![
            StoredValue::Float64(f64::NAN),
            StoredValue::Float64(0.0),
            StoredValue::Float64(10.0),
            StoredValue::Int32(4),
        ],
    )
    .unwrap_err();
    assert!(
        width_bucket_nan_err
            .to_string()
            .contains("operand, lower bound, and upper bound cannot be NaN")
    );

    let width_bucket_infinite_bound_err = eval_width_bucket_function(
        "width_bucket",
        vec![
            StoredValue::Float64(1.0),
            StoredValue::Float64(f64::NEG_INFINITY),
            StoredValue::Float64(10.0),
            StoredValue::Int32(4),
        ],
    )
    .unwrap_err();
    assert!(
        width_bucket_infinite_bound_err
            .to_string()
            .contains("lower and upper bounds must be finite")
    );

    let width_bucket_count_err = eval_width_bucket_function(
        "width_bucket",
        vec![
            StoredValue::Float64(1.0),
            StoredValue::Float64(0.0),
            StoredValue::Float64(10.0),
            StoredValue::Int32(0),
        ],
    )
    .unwrap_err();
    assert!(
        width_bucket_count_err
            .to_string()
            .contains("count must be greater than zero")
    );

    let width_bucket_equal_bound_err = eval_width_bucket_function(
        "width_bucket",
        vec![
            StoredValue::Float64(1.0),
            StoredValue::Float64(10.0),
            StoredValue::Float64(10.0),
            StoredValue::Int32(4),
        ],
    )
    .unwrap_err();
    assert!(
        width_bucket_equal_bound_err
            .to_string()
            .contains("lower bound cannot equal upper bound")
    );
}

#[cfg(test)]
#[test]
fn between_uses_three_valued_logic() {
    assert_eq!(
        eval_between_function(
            "__db9_between",
            vec![
                StoredValue::Int32(5),
                StoredValue::Null,
                StoredValue::Int32(3)
            ],
            false,
        )
        .unwrap(),
        StoredValue::Boolean(false)
    );
    assert_eq!(
        eval_between_function(
            "__db9_between",
            vec![
                StoredValue::Int32(5),
                StoredValue::Null,
                StoredValue::Int32(10)
            ],
            false,
        )
        .unwrap(),
        StoredValue::Null
    );
}

#[cfg(test)]
#[test]
fn json_extract_path_supports_array_indexes() {
    assert_eq!(
        eval_json_extract_path_function(
            "json_extract_path",
            vec![
                StoredValue::Json(r#"{"a":[10,20,30]}"#.to_owned()),
                StoredValue::Text("a".to_owned()),
                StoredValue::Text("1".to_owned()),
            ],
            false,
        )
        .unwrap(),
        StoredValue::Json("20".to_owned())
    );
    assert_eq!(
        eval_json_extract_path_text_function(
            "json_extract_path_text",
            vec![
                StoredValue::Jsonb(r#"{"a":[10,20,30]}"#.to_owned()),
                StoredValue::Text("a".to_owned()),
                StoredValue::Text("-1".to_owned()),
            ],
            true,
        )
        .unwrap(),
        StoredValue::Text("30".to_owned())
    );
}

#[cfg(test)]
#[test]
fn schema_evolved_column_refs_evaluate_to_null() {
    let table = test_db9_named_table(&[
        ("id", Db9TypeKind::Db9TypeKindInt64),
        ("name", Db9TypeKind::Db9TypeKindText),
    ]);
    let row = StoredRow {
        values: vec![StoredValue::Int64(7)],
    };
    let mut expr = Db9Expr::default();
    expr.set_return_type(test_db9_type(Db9TypeKind::Db9TypeKindText));
    let mut column_ref = kvproto::db9_coprocessor::Db9ColumnRefExpr::default();
    column_ref.set_column_index(1);
    column_ref.set_column_name("name".to_owned());
    expr.set_column_ref(column_ref);

    assert_eq!(eval_expr(&expr, &table, &row).unwrap(), StoredValue::Null);
}

#[cfg(test)]
#[test]
fn schema_evolved_missing_columns_work_in_filters() {
    let table = test_db9_named_table(&[
        ("id", Db9TypeKind::Db9TypeKindInt64),
        ("name", Db9TypeKind::Db9TypeKindText),
    ]);
    let row = StoredRow {
        values: vec![StoredValue::Int64(7)],
    };
    let mut column_expr = Db9Expr::default();
    column_expr.set_return_type(test_db9_type(Db9TypeKind::Db9TypeKindText));
    let mut column_ref = kvproto::db9_coprocessor::Db9ColumnRefExpr::default();
    column_ref.set_column_index(1);
    column_ref.set_column_name("name".to_owned());
    column_expr.set_column_ref(column_ref);

    let mut filter = Db9Expr::default();
    filter.set_return_type(test_db9_type(Db9TypeKind::Db9TypeKindBoolean));
    let mut is_null = kvproto::db9_coprocessor::Db9IsNullExpr::default();
    is_null.set_expr(column_expr);
    filter.set_is_null(is_null);

    assert!(row_matches_selection(&filter, &table, &row).unwrap());
}

#[cfg(test)]
#[test]
fn column_refs_follow_logical_table_mapping_before_wire_ordinal() {
    let table = test_db9_named_table(&[
        ("id", Db9TypeKind::Db9TypeKindInt64),
        ("name", Db9TypeKind::Db9TypeKindText),
    ]);
    let row = StoredRow {
        values: vec![StoredValue::Int64(7), StoredValue::Text("alice".to_owned())],
    };
    let mut expr = Db9Expr::default();
    expr.set_return_type(test_db9_type(Db9TypeKind::Db9TypeKindText));
    let mut column_ref = kvproto::db9_coprocessor::Db9ColumnRefExpr::default();
    column_ref.set_column_index(0);
    column_ref.set_column_name("name".to_owned());
    expr.set_column_ref(column_ref);

    assert_eq!(
        eval_expr(&expr, &table, &row).unwrap(),
        StoredValue::Text("alice".to_owned())
    );
}

#[cfg(test)]
#[test]
fn abs_errors_on_min_signed_values() {
    let row = StoredRow { values: vec![] };
    let table = test_db9_table(&[]);

    let mut int32_call = Db9FuncCallExpr::default();
    int32_call.set_function_name("abs".to_owned());
    int32_call
        .mut_args()
        .push(test_db9_int32_const_expr(i32::MIN));
    assert_eq!(
        eval_function_call(&int32_call, &table, &row)
            .unwrap_err()
            .to_string(),
        "integer out of range"
    );

    let mut int64_call = Db9FuncCallExpr::default();
    int64_call.set_function_name("abs".to_owned());
    let mut int64_arg = Db9Expr::default();
    int64_arg.set_return_type(test_db9_type(Db9TypeKind::Db9TypeKindInt64));
    let mut constant = kvproto::db9_coprocessor::Db9ConstantExpr::default();
    let mut value = Db9Value::default();
    value.set_int64_value(i64::MIN);
    constant.set_value(value);
    int64_arg.set_constant(constant);
    int64_call.mut_args().push(int64_arg);
    assert_eq!(
        eval_function_call(&int64_call, &table, &row)
            .unwrap_err()
            .to_string(),
        "bigint out of range"
    );
}

#[cfg(test)]
#[test]
fn special_forms_short_circuit_guarded_domain_errors() {
    let row = StoredRow { values: vec![] };
    let table = test_db9_table(&[]);

    let coalesce = test_db9_func_call(
        "coalesce",
        vec![
            test_db9_text_const_expr("safe"),
            test_db9_cast_expr(
                test_db9_func_expr(
                    "sqrt",
                    Db9TypeKind::Db9TypeKindFloat64,
                    vec![test_db9_float64_const_expr(-1.0)],
                ),
                Db9TypeKind::Db9TypeKindText,
            ),
        ],
    );
    assert_eq!(
        eval_function_call(&coalesce, &table, &row).unwrap(),
        StoredValue::Text("safe".to_owned())
    );

    let row_with_text = StoredRow {
        values: vec![StoredValue::Text("safe".to_owned())],
    };
    let table_with_text = test_db9_table(&[Db9TypeKind::Db9TypeKindText]);
    let coalesce_with_runtime_guard = test_db9_func_call(
        "coalesce",
        vec![
            test_db9_column_expr(0, Db9TypeKind::Db9TypeKindText),
            test_db9_func_expr(
                "chr",
                Db9TypeKind::Db9TypeKindText,
                vec![test_db9_int32_const_expr(-1)],
            ),
        ],
    );
    let err = eval_function_call(
        &coalesce_with_runtime_guard,
        &table_with_text,
        &row_with_text,
    )
    .unwrap_err();
    assert_eq!(err.to_string(), "character number must be positive");

    let coalesce_with_nested_fold_error = test_db9_func_call(
        "coalesce",
        vec![
            test_db9_column_expr(0, Db9TypeKind::Db9TypeKindText),
            test_db9_func_expr(
                "left",
                Db9TypeKind::Db9TypeKindText,
                vec![
                    test_db9_column_expr(0, Db9TypeKind::Db9TypeKindText),
                    test_db9_func_expr(
                        "abs",
                        Db9TypeKind::Db9TypeKindInt32,
                        vec![test_db9_int32_const_expr(i32::MIN)],
                    ),
                ],
            ),
        ],
    );
    let err = eval_function_call(
        &coalesce_with_nested_fold_error,
        &table_with_text,
        &row_with_text,
    )
    .unwrap_err();
    assert_eq!(err.to_string(), "integer out of range");

    let in_list_with_runtime_match = test_db9_func_call(
        "__db9_in_list",
        vec![
            test_db9_column_expr(0, Db9TypeKind::Db9TypeKindText),
            test_db9_text_const_expr("safe"),
            test_db9_func_expr(
                "chr",
                Db9TypeKind::Db9TypeKindText,
                vec![test_db9_int32_const_expr(-1)],
            ),
        ],
    );
    let err = eval_function_call(
        &in_list_with_runtime_match,
        &table_with_text,
        &row_with_text,
    )
    .unwrap_err();
    assert_eq!(err.to_string(), "character number must be positive");

    fn sqrt_domain_error_predicate() -> Db9Expr {
        let mut binary = kvproto::db9_coprocessor::Db9BinaryExpr::default();
        binary.set_left(test_db9_func_expr(
            "sqrt",
            Db9TypeKind::Db9TypeKindFloat64,
            vec![test_db9_float64_const_expr(-1.0)],
        ));
        binary.set_op(Db9BinaryOp::Db9BinaryOpGt);
        binary.set_right(test_db9_float64_const_expr(0.0));

        let mut expr = Db9Expr::default();
        expr.set_return_type(test_db9_type(Db9TypeKind::Db9TypeKindBoolean));
        expr.set_binary(binary);
        expr
    }

    let mut and_binary = kvproto::db9_coprocessor::Db9BinaryExpr::default();
    and_binary.set_left(test_db9_bool_const_expr(false));
    and_binary.set_op(Db9BinaryOp::Db9BinaryOpAnd);
    and_binary.set_right(sqrt_domain_error_predicate());
    let mut and_expr = Db9Expr::default();
    and_expr.set_return_type(test_db9_type(Db9TypeKind::Db9TypeKindBoolean));
    and_expr.set_binary(and_binary);
    assert_eq!(
        eval_expr(&and_expr, &table, &row).unwrap(),
        StoredValue::Boolean(false)
    );

    let mut or_binary = kvproto::db9_coprocessor::Db9BinaryExpr::default();
    or_binary.set_left(test_db9_bool_const_expr(true));
    or_binary.set_op(Db9BinaryOp::Db9BinaryOpOr);
    or_binary.set_right(sqrt_domain_error_predicate());
    let mut or_expr = Db9Expr::default();
    or_expr.set_return_type(test_db9_type(Db9TypeKind::Db9TypeKindBoolean));
    or_expr.set_binary(or_binary);
    assert_eq!(
        eval_expr(&or_expr, &table, &row).unwrap(),
        StoredValue::Boolean(true)
    );

    let bool_table = test_db9_table(&[Db9TypeKind::Db9TypeKindBoolean]);
    let runtime_and = test_db9_binary_expr(
        Db9BinaryOp::Db9BinaryOpAnd,
        Db9TypeKind::Db9TypeKindBoolean,
        test_db9_column_expr(0, Db9TypeKind::Db9TypeKindBoolean),
        sqrt_domain_error_predicate(),
    );
    let err = eval_expr(
        &runtime_and,
        &bool_table,
        &StoredRow {
            values: vec![StoredValue::Boolean(false)],
        },
    )
    .unwrap_err();
    assert_eq!(
        err.to_string(),
        "cannot take square root of a negative number"
    );

    let runtime_or = test_db9_binary_expr(
        Db9BinaryOp::Db9BinaryOpOr,
        Db9TypeKind::Db9TypeKindBoolean,
        test_db9_column_expr(0, Db9TypeKind::Db9TypeKindBoolean),
        sqrt_domain_error_predicate(),
    );
    let err = eval_expr(
        &runtime_or,
        &bool_table,
        &StoredRow {
            values: vec![StoredValue::Boolean(true)],
        },
    )
    .unwrap_err();
    assert_eq!(
        err.to_string(),
        "cannot take square root of a negative number"
    );

    let between_false = test_db9_func_call(
        "__db9_between",
        vec![
            test_db9_int32_const_expr(1),
            test_db9_int32_const_expr(10),
            test_db9_func_expr(
                "sqrt",
                Db9TypeKind::Db9TypeKindFloat64,
                vec![test_db9_float64_const_expr(-1.0)],
            ),
        ],
    );
    assert_eq!(
        eval_function_call(&between_false, &table, &row).unwrap(),
        StoredValue::Boolean(false)
    );

    let not_between_true = test_db9_func_call(
        "__db9_not_between",
        vec![
            test_db9_int32_const_expr(1),
            test_db9_int32_const_expr(10),
            test_db9_func_expr(
                "sqrt",
                Db9TypeKind::Db9TypeKindFloat64,
                vec![test_db9_float64_const_expr(-1.0)],
            ),
        ],
    );
    assert_eq!(
        eval_function_call(&not_between_true, &table, &row).unwrap(),
        StoredValue::Boolean(true)
    );

    let between_high_error = test_db9_func_call(
        "__db9_between",
        vec![
            test_db9_int32_const_expr(20),
            test_db9_int32_const_expr(10),
            test_db9_func_expr(
                "sqrt",
                Db9TypeKind::Db9TypeKindFloat64,
                vec![test_db9_float64_const_expr(-1.0)],
            ),
        ],
    );
    assert_eq!(
        eval_function_call(&between_high_error, &table, &row)
            .unwrap_err()
            .to_string(),
        "cannot take square root of a negative number"
    );

    let null_low_high_error = test_db9_func_call(
        "__db9_between",
        vec![
            test_db9_int32_const_expr(1),
            test_db9_null_const_expr(Db9TypeKind::Db9TypeKindInt32),
            test_db9_func_expr(
                "sqrt",
                Db9TypeKind::Db9TypeKindFloat64,
                vec![test_db9_float64_const_expr(-1.0)],
            ),
        ],
    );
    assert_eq!(
        eval_function_call(&null_low_high_error, &table, &row)
            .unwrap_err()
            .to_string(),
        "cannot take square root of a negative number"
    );

    let null_value_high_error = test_db9_func_call(
        "__db9_between",
        vec![
            test_db9_null_const_expr(Db9TypeKind::Db9TypeKindInt32),
            test_db9_int32_const_expr(10),
            test_db9_func_expr(
                "sqrt",
                Db9TypeKind::Db9TypeKindFloat64,
                vec![test_db9_float64_const_expr(-1.0)],
            ),
        ],
    );
    assert_eq!(
        eval_function_call(&null_value_high_error, &table, &row)
            .unwrap_err()
            .to_string(),
        "cannot take square root of a negative number"
    );

    let float_table = test_db9_table(&[Db9TypeKind::Db9TypeKindFloat64]);
    let negative_float_row = StoredRow {
        values: vec![StoredValue::Float64(-1.0)],
    };
    let runtime_sqrt_predicate = test_db9_binary_expr(
        Db9BinaryOp::Db9BinaryOpGt,
        Db9TypeKind::Db9TypeKindBoolean,
        test_db9_func_expr(
            "sqrt",
            Db9TypeKind::Db9TypeKindFloat64,
            vec![test_db9_column_expr(0, Db9TypeKind::Db9TypeKindFloat64)],
        ),
        test_db9_float64_const_expr(0.0),
    );
    let and_false = test_db9_binary_expr(
        Db9BinaryOp::Db9BinaryOpAnd,
        Db9TypeKind::Db9TypeKindBoolean,
        runtime_sqrt_predicate.clone(),
        test_db9_bool_const_expr(false),
    );
    assert_eq!(
        eval_expr(&and_false, &float_table, &negative_float_row).unwrap(),
        StoredValue::Boolean(false)
    );
    let or_true = test_db9_binary_expr(
        Db9BinaryOp::Db9BinaryOpOr,
        Db9TypeKind::Db9TypeKindBoolean,
        runtime_sqrt_predicate,
        test_db9_bool_const_expr(true),
    );
    assert_eq!(
        eval_expr(&or_true, &float_table, &negative_float_row).unwrap(),
        StoredValue::Boolean(true)
    );
}

#[cfg(test)]
#[test]
fn unary_minus_errors_on_min_signed_values() {
    let row = StoredRow { values: vec![] };
    let table = test_db9_table(&[]);

    let mut int32_expr = Db9Expr::default();
    int32_expr.set_return_type(test_db9_type(Db9TypeKind::Db9TypeKindInt32));
    let mut int32_unary = kvproto::db9_coprocessor::Db9UnaryExpr::default();
    int32_unary.set_op(Db9UnaryOp::Db9UnaryOpNeg);
    int32_unary.set_operand(test_db9_int32_const_expr(i32::MIN));
    int32_expr.set_unary(int32_unary);
    assert_eq!(
        eval_expr(&int32_expr, &table, &row)
            .unwrap_err()
            .to_string(),
        "integer out of range"
    );

    let mut int64_expr = Db9Expr::default();
    int64_expr.set_return_type(test_db9_type(Db9TypeKind::Db9TypeKindInt64));
    let mut int64_unary = kvproto::db9_coprocessor::Db9UnaryExpr::default();
    int64_unary.set_op(Db9UnaryOp::Db9UnaryOpNeg);
    let mut int64_operand = Db9Expr::default();
    int64_operand.set_return_type(test_db9_type(Db9TypeKind::Db9TypeKindInt64));
    let mut constant = kvproto::db9_coprocessor::Db9ConstantExpr::default();
    let mut value = Db9Value::default();
    value.set_int64_value(i64::MIN);
    constant.set_value(value);
    int64_operand.set_constant(constant);
    int64_unary.set_operand(int64_operand);
    int64_expr.set_unary(int64_unary);
    assert_eq!(
        eval_expr(&int64_expr, &table, &row)
            .unwrap_err()
            .to_string(),
        "bigint out of range"
    );
}

#[cfg(test)]
#[test]
fn int_float_comparisons_remain_exact_above_f64_precision_limit() {
    let large = 9_007_199_254_740_993_i64;
    let rounded = 9_007_199_254_740_992_f64;

    assert_eq!(
        values_equal(&StoredValue::Int64(large), &StoredValue::Float64(rounded)).unwrap(),
        Some(false)
    );
    assert_eq!(
        compare_values(&StoredValue::Int64(large), &StoredValue::Float64(rounded)).unwrap(),
        Some(Ordering::Greater)
    );
    assert_eq!(
        compare_values(&StoredValue::Float64(rounded), &StoredValue::Int64(large)).unwrap(),
        Some(Ordering::Less)
    );
}

#[cfg(test)]
#[test]
fn float_nan_comparisons_match_pg_like_semantics() {
    let nan1 = f64::from_bits(0x7ff8_0000_0000_0001);
    let nan2 = f64::from_bits(0x7ff8_0000_0000_0002);

    assert_eq!(
        values_equal(&StoredValue::Float64(nan1), &StoredValue::Float64(nan2)).unwrap(),
        Some(true)
    );
    assert_eq!(
        compare_values(&StoredValue::Float64(nan1), &StoredValue::Float64(nan2)).unwrap(),
        Some(Ordering::Equal)
    );
    assert_eq!(
        compare_values(&StoredValue::Float64(1.0), &StoredValue::Float64(nan1)).unwrap(),
        Some(Ordering::Less)
    );
    assert_eq!(
        compare_values(&StoredValue::Float64(nan1), &StoredValue::Float64(1.0)).unwrap(),
        Some(Ordering::Greater)
    );
    assert_eq!(
        compare_values(&StoredValue::Int64(1), &StoredValue::Float64(nan1)).unwrap(),
        Some(Ordering::Less)
    );
    assert_eq!(
        compare_values(&StoredValue::Float64(nan1), &StoredValue::Int64(1)).unwrap(),
        Some(Ordering::Greater)
    );
}

fn find_index_info(request: &Db9DagRequest) -> Result<&Db9IndexInfo> {
    request
        .get_table()
        .get_indexes()
        .iter()
        .find(|index| index.get_index_id() == request.get_scan().get_index_id())
        .ok_or_else(|| {
            Error::Other(format!(
                "DB9 index metadata missing for index_id={}",
                request.get_scan().get_index_id()
            ))
        })
}

fn find_column_type<'a>(table: &'a Db9TableInfo, column_name: &str) -> Result<&'a Db9Type> {
    table
        .get_columns()
        .iter()
        .find(|column| column.get_name() == column_name)
        .map(|column| column.get_data_type())
        .ok_or_else(|| {
            Error::Other(format!(
                "DB9 column metadata missing for indexed column '{}'",
                column_name
            ))
        })
}

fn find_column_index(table: &Db9TableInfo, column_name: &str) -> Option<usize> {
    table
        .get_columns()
        .iter()
        .position(|column| column.get_name() == column_name)
}

fn encoded_db9_value_len(encoded: &[u8], data_type: &Db9Type) -> Result<usize> {
    if encoded.is_empty() {
        return Err(Error::Other(
            "DB9 index entry is truncated while decoding key columns".to_owned(),
        ));
    }
    if encoded[0] == 0x00 {
        return Ok(1);
    }

    let payload = &encoded[1..];
    let payload_len = match data_type.get_kind() {
        Db9TypeKind::Db9TypeKindBoolean => 1,
        Db9TypeKind::Db9TypeKindInt32 | Db9TypeKind::Db9TypeKindDate => 4,
        Db9TypeKind::Db9TypeKindInt64
        | Db9TypeKind::Db9TypeKindFloat64
        | Db9TypeKind::Db9TypeKindTimestamp
        | Db9TypeKind::Db9TypeKindTimestamptz
        | Db9TypeKind::Db9TypeKindTime => 8,
        Db9TypeKind::Db9TypeKindInterval => 12,
        Db9TypeKind::Db9TypeKindText
        | Db9TypeKind::Db9TypeKindBytes
        | Db9TypeKind::Db9TypeKindUuid
        | Db9TypeKind::Db9TypeKindJson
        | Db9TypeKind::Db9TypeKindJsonb
        | Db9TypeKind::Db9TypeKindName
        | Db9TypeKind::Db9TypeKindVarchar
        | Db9TypeKind::Db9TypeKindUserDefined
        | Db9TypeKind::Db9TypeKindTsvector
        | Db9TypeKind::Db9TypeKindTsquery => encoded_db9_var_bytes_payload_len(payload)?,
        Db9TypeKind::Db9TypeKindNumeric => 32,
        Db9TypeKind::Db9TypeKindArray => {
            return Err(Error::Other(format!(
                "DB9 index key decoding does not support {:?} index columns yet",
                data_type.get_kind()
            )));
        }
        Db9TypeKind::Db9TypeKindUnspecified => {
            return Err(Error::Other(
                "DB9 indexed column type is unspecified".to_owned(),
            ));
        }
    };

    Ok(1 + payload_len)
}

fn encoded_db9_var_bytes_payload_len(encoded: &[u8]) -> Result<usize> {
    const DB9_BYTES_CHUNK_SIZE: usize = 8;
    const DB9_BYTES_CHUNK_UNIT_SIZE: usize = DB9_BYTES_CHUNK_SIZE + 1;

    let Some(&presence_marker) = encoded.first() else {
        return Err(Error::Other(
            "DB9 variable-length index value is truncated".to_owned(),
        ));
    };

    match presence_marker {
        0 => Ok(1),
        1 => {
            let mut offset = 1;
            loop {
                let chunk_end = offset + DB9_BYTES_CHUNK_UNIT_SIZE;
                let chunk = encoded.get(offset..chunk_end).ok_or_else(|| {
                    Error::Other("DB9 variable-length index value is truncated".to_owned())
                })?;

                match chunk[DB9_BYTES_CHUNK_SIZE] {
                    1..=8 => return Ok(chunk_end),
                    9 => offset = chunk_end,
                    marker => {
                        return Err(Error::Other(format!(
                            "DB9 variable-length index value has invalid chunk marker {}",
                            marker
                        )));
                    }
                }
            }
        }
        marker => Err(Error::Other(format!(
            "DB9 variable-length index value has invalid presence marker {}",
            marker
        ))),
    }
}

fn scan_visible_prefix_len<'a>(
    expected_prefix: &[u8],
    scanned_key: &'a [u8],
) -> Result<(&'a [u8], usize)> {
    let visible_key = visible_scanned_key(scanned_key);

    if visible_key.starts_with(expected_prefix) {
        return Ok((visible_key, expected_prefix.len()));
    }

    Err(Error::Other(format!(
        "DB9 scan returned key with unexpected prefix: expected_prefix={} scanned_key={}",
        hex::encode(expected_prefix),
        hex::encode(scanned_key),
    )))
}

fn scan_key_matches_prefix(expected_prefix: &[u8], scanned_key: &[u8]) -> bool {
    visible_scanned_key(scanned_key).starts_with(expected_prefix)
}

fn visible_scanned_key(scanned_key: &[u8]) -> &[u8] {
    if let Some(prefix) = ApiV2::get_keyspace_prefix(scanned_key) {
        &scanned_key[prefix.len()..]
    } else {
        scanned_key
    }
}

fn extract_pk_bytes_from_index_entry(
    request: &Db9DagRequest,
    index_key: &[u8],
    index_value: &[u8],
) -> Result<Vec<u8>> {
    if !index_value.is_empty() && index_value != INDEX_ENTRY_PK_SENTINEL {
        return Ok(index_value.to_vec());
    }

    let table = request.get_table();
    let index = find_index_info(request)?;
    let index_prefix = encode_index_key_prefix(
        request.get_db_id(),
        table.get_table_id(),
        index.get_index_id(),
    );
    let (visible_key, mut offset) = scan_visible_prefix_len(&index_prefix, index_key)?;

    for column_name in index.get_columns() {
        let data_type = find_column_type(table, column_name)?;
        offset += encoded_db9_value_len(&visible_key[offset..], data_type)?;
    }

    if visible_key.get(offset) != Some(&INDEX_ENTRY_PK_SENTINEL[0]) {
        return Err(Error::Other(format!(
            "DB9 index entry missing PK separator for table_id={} index_id={}",
            table.get_table_id(),
            index.get_index_id()
        )));
    }

    Ok(visible_key[offset + 1..].to_vec())
}

fn build_table_row_key_from_index_entry(
    request: &Db9DagRequest,
    index_key: &[u8],
    index_value: &[u8],
) -> Result<Vec<u8>> {
    let pk_bytes = extract_pk_bytes_from_index_entry(request, index_key, index_value)?;
    Ok(encode_table_data_key(
        request.get_db_id(),
        request.get_table().get_table_id(),
        &pk_bytes,
    ))
}

fn row_matches_selection(
    selection: &Db9Expr,
    table: &Db9TableInfo,
    row: &StoredRow,
) -> Result<bool> {
    match eval_expr(selection, table, row)?.as_sql_bool()? {
        Some(value) => Ok(value),
        None => Ok(false),
    }
}

fn project_row(request: &Db9DagRequest, row: &StoredRow) -> Result<Db9Row> {
    if request.get_projections().is_empty() {
        return encode_response_row(request.get_table(), row.clone());
    }

    let values = request
        .get_projections()
        .iter()
        .map(|projection| eval_expr(projection.get_expr(), request.get_table(), row))
        .collect::<Result<Vec<_>>>()?;
    encode_projected_row(request.get_projections(), values)
}

#[derive(Debug, Clone)]
enum PartialAggregateState {
    Count(i64),
    SumInt64(Option<i64>),
    SumFloat64(Option<f64>),
    Min(StoredValue),
    Max(StoredValue),
    BoolAnd(Option<bool>),
    BoolOr(Option<bool>),
    AvgFloat64 { sum: f64, count: i64 },
}

fn partial_state_layout_kinds(
    spec: &kvproto::db9_coprocessor::Db9AggregateSpec,
) -> Vec<Db9TypeKind> {
    spec.get_partial_state_types()
        .iter()
        .map(Db9Type::get_kind)
        .collect()
}

fn validate_partial_aggregate_spec(
    spec: &kvproto::db9_coprocessor::Db9AggregateSpec,
) -> Result<()> {
    let layout = partial_state_layout_kinds(spec);
    match spec.get_function_name().to_ascii_uppercase().as_str() {
        "COUNT" if layout == [Db9TypeKind::Db9TypeKindInt64] => Ok(()),
        "SUM"
            if matches!(
                layout.as_slice(),
                [Db9TypeKind::Db9TypeKindInt64] | [Db9TypeKind::Db9TypeKindFloat64]
            ) =>
        {
            Ok(())
        }
        "MIN" | "MAX"
            if layout.len() == 1 && !matches!(layout[0], Db9TypeKind::Db9TypeKindUnspecified) =>
        {
            Ok(())
        }
        "BOOL_AND" | "BOOL_OR" | "EVERY" if layout == [Db9TypeKind::Db9TypeKindBoolean] => Ok(()),
        "AVG"
            if layout
                == [
                    Db9TypeKind::Db9TypeKindFloat64,
                    Db9TypeKind::Db9TypeKindInt64,
                ] =>
        {
            Ok(())
        }
        other => Err(Error::Other(format!(
            "DB9 aggregate '{}' with partial state layout {:?} is not supported yet",
            other, layout
        ))),
    }
}

fn partial_group_key_type_supported(data_type: &Db9Type) -> bool {
    matches!(
        data_type.get_kind(),
        Db9TypeKind::Db9TypeKindBoolean
            | Db9TypeKind::Db9TypeKindInt32
            | Db9TypeKind::Db9TypeKindInt64
            | Db9TypeKind::Db9TypeKindDate
            | Db9TypeKind::Db9TypeKindTime
            | Db9TypeKind::Db9TypeKindTimestamp
            | Db9TypeKind::Db9TypeKindTimestamptz
    )
}

fn validate_partial_group_key_expr(expr: &Db9Expr) -> Result<()> {
    if !partial_group_key_type_supported(expr.get_return_type()) {
        return Err(Error::Other(format!(
            "DB9 aggregate GROUP BY key type {:?} is not supported yet",
            expr.get_return_type().get_kind()
        )));
    }
    Ok(())
}

fn encode_stored_group_key_value(buf: &mut Vec<u8>, value: &StoredValue) -> Result<()> {
    match value {
        StoredValue::Null => buf.push(0),
        StoredValue::Boolean(value) => {
            buf.push(1);
            buf.push(u8::from(*value));
        }
        StoredValue::Int32(value) => {
            buf.push(2);
            buf.extend_from_slice(&value.to_le_bytes());
        }
        StoredValue::Int64(value) => {
            buf.push(3);
            buf.extend_from_slice(&value.to_le_bytes());
        }
        StoredValue::Timestamp(value) => {
            buf.push(4);
            buf.extend_from_slice(&value.to_le_bytes());
        }
        StoredValue::Time(value) => {
            buf.push(5);
            buf.extend_from_slice(&value.to_le_bytes());
        }
        StoredValue::Date(value) => {
            buf.push(6);
            buf.extend_from_slice(&value.to_le_bytes());
        }
        other => {
            return Err(Error::Other(format!(
                "DB9 aggregate GROUP BY key does not support {}",
                other.kind_name()
            )));
        }
    }
    Ok(())
}

fn encode_stored_group_key(values: &[StoredValue]) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(values.len() * 16 + 8);
    out.extend_from_slice(&(values.len() as u64).to_le_bytes());
    for value in values {
        encode_stored_group_key_value(&mut out, value)?;
    }
    Ok(out)
}

impl PartialAggregateState {
    fn new(spec: &kvproto::db9_coprocessor::Db9AggregateSpec) -> Result<Self> {
        validate_partial_aggregate_spec(spec)?;
        match spec.get_function_name().to_ascii_uppercase().as_str() {
            "COUNT" => Ok(Self::Count(0)),
            "SUM" => {
                let kind = spec.get_partial_state_types()[0].get_kind();
                match kind {
                    Db9TypeKind::Db9TypeKindInt64 => Ok(Self::SumInt64(None)),
                    Db9TypeKind::Db9TypeKindFloat64 => Ok(Self::SumFloat64(None)),
                    _ => Err(Error::Other(format!(
                        "DB9 SUM partial state kind {:?} is not supported",
                        kind
                    ))),
                }
            }
            "MIN" => Ok(Self::Min(StoredValue::Null)),
            "MAX" => Ok(Self::Max(StoredValue::Null)),
            "BOOL_AND" | "EVERY" => Ok(Self::BoolAnd(None)),
            "BOOL_OR" => Ok(Self::BoolOr(None)),
            "AVG" => Ok(Self::AvgFloat64 { sum: 0.0, count: 0 }),
            other => Err(Error::Other(format!(
                "DB9 aggregate '{}' is not supported yet",
                other
            ))),
        }
    }

    fn update(
        &mut self,
        spec: &kvproto::db9_coprocessor::Db9AggregateSpec,
        table: &Db9TableInfo,
        row: &StoredRow,
    ) -> Result<()> {
        let value = if spec.has_arg() {
            eval_expr(spec.get_arg(), table, row)?
        } else {
            StoredValue::Int32(1)
        };

        match self {
            Self::Count(total) => {
                if !value.is_null() {
                    *total = total.checked_add(1).ok_or_else(|| {
                        Error::Other("DB9 COUNT partial state overflowed".to_owned())
                    })?;
                }
                Ok(())
            }
            Self::SumInt64(total) => match value {
                StoredValue::Null => Ok(()),
                StoredValue::Int32(value) => {
                    *total = Some(
                        total
                            .unwrap_or(0)
                            .checked_add(i64::from(value))
                            .ok_or_else(|| {
                                Error::Other("DB9 SUM(int8) partial state overflowed".to_owned())
                            })?,
                    );
                    Ok(())
                }
                StoredValue::Int64(value) => {
                    *total = Some(total.unwrap_or(0).checked_add(value).ok_or_else(|| {
                        Error::Other("DB9 SUM(int8) partial state overflowed".to_owned())
                    })?);
                    Ok(())
                }
                other => Err(Error::Other(format!(
                    "DB9 SUM(int8) does not support {} input",
                    other.kind_name()
                ))),
            },
            Self::SumFloat64(total) => match value {
                StoredValue::Null => Ok(()),
                StoredValue::Int32(value) => {
                    *total = Some(total.unwrap_or(0.0) + f64::from(value));
                    Ok(())
                }
                StoredValue::Int64(value) => {
                    *total = Some(total.unwrap_or(0.0) + value as f64);
                    Ok(())
                }
                StoredValue::Float64(value) => {
                    *total = Some(total.unwrap_or(0.0) + value);
                    Ok(())
                }
                other => Err(Error::Other(format!(
                    "DB9 SUM(float8) does not support {} input",
                    other.kind_name()
                ))),
            },
            Self::Min(current) => {
                if value.is_null() {
                    return Ok(());
                }
                if current.is_null()
                    || matches!(compare_values(&value, current)?, Some(Ordering::Less))
                {
                    *current = value;
                }
                Ok(())
            }
            Self::Max(current) => {
                if value.is_null() {
                    return Ok(());
                }
                if current.is_null()
                    || matches!(compare_values(&value, current)?, Some(Ordering::Greater))
                {
                    *current = value;
                }
                Ok(())
            }
            Self::BoolAnd(current) => match value {
                StoredValue::Null => Ok(()),
                StoredValue::Boolean(value) => {
                    *current = Some(current.unwrap_or(true) && value);
                    Ok(())
                }
                other => Err(Error::Other(format!(
                    "DB9 BOOL_AND does not support {} input",
                    other.kind_name()
                ))),
            },
            Self::BoolOr(current) => match value {
                StoredValue::Null => Ok(()),
                StoredValue::Boolean(value) => {
                    *current = Some(current.unwrap_or(false) || value);
                    Ok(())
                }
                other => Err(Error::Other(format!(
                    "DB9 BOOL_OR does not support {} input",
                    other.kind_name()
                ))),
            },
            Self::AvgFloat64 { sum, count } => match value {
                StoredValue::Null => Ok(()),
                StoredValue::Int32(value) => {
                    *sum += f64::from(value);
                    *count = count.checked_add(1).ok_or_else(|| {
                        Error::Other("DB9 AVG partial count overflowed".to_owned())
                    })?;
                    Ok(())
                }
                StoredValue::Int64(value) => {
                    *sum += value as f64;
                    *count = count.checked_add(1).ok_or_else(|| {
                        Error::Other("DB9 AVG partial count overflowed".to_owned())
                    })?;
                    Ok(())
                }
                StoredValue::Float64(value) => {
                    *sum += value;
                    *count = count.checked_add(1).ok_or_else(|| {
                        Error::Other("DB9 AVG partial count overflowed".to_owned())
                    })?;
                    Ok(())
                }
                other => Err(Error::Other(format!(
                    "DB9 AVG(float8) does not support {} input",
                    other.kind_name()
                ))),
            },
        }
    }

    fn into_partial_values(self) -> Vec<StoredValue> {
        match self {
            Self::Count(total) => vec![StoredValue::Int64(total)],
            Self::SumInt64(total) => {
                vec![total.map(StoredValue::Int64).unwrap_or(StoredValue::Null)]
            }
            Self::SumFloat64(total) => {
                vec![total.map(StoredValue::Float64).unwrap_or(StoredValue::Null)]
            }
            Self::Min(value) | Self::Max(value) => vec![value],
            Self::BoolAnd(value) | Self::BoolOr(value) => {
                vec![value.map(StoredValue::Boolean).unwrap_or(StoredValue::Null)]
            }
            Self::AvgFloat64 { sum, count } => {
                let sum = if count == 0 {
                    StoredValue::Null
                } else {
                    StoredValue::Float64(sum)
                };
                vec![sum, StoredValue::Int64(count)]
            }
        }
    }
}

struct PartialAggregateGroupState {
    group_values: Vec<StoredValue>,
    states: Vec<PartialAggregateState>,
    estimated_row_size: u64,
}

impl PartialAggregateGroupState {
    fn new(
        aggregate_specs: &[kvproto::db9_coprocessor::Db9AggregateSpec],
        group_values: Vec<StoredValue>,
    ) -> Result<Self> {
        Ok(Self {
            group_values,
            states: aggregate_specs
                .iter()
                .map(PartialAggregateState::new)
                .collect::<Result<Vec<_>>>()?,
            estimated_row_size: 0,
        })
    }
}

fn encode_partial_aggregate_row(
    request: &Db9DagRequest,
    states: Vec<PartialAggregateState>,
) -> Result<Db9Row> {
    encode_partial_aggregate_group_row(request, &[], states)
}

fn encode_partial_aggregate_group_row(
    request: &Db9DagRequest,
    group_values: &[StoredValue],
    states: Vec<PartialAggregateState>,
) -> Result<Db9Row> {
    let aggregate = request.get_aggregate();
    if group_values.len() != aggregate.get_group_keys().len() {
        return Err(Error::Other(format!(
            "DB9 partial aggregate group width {} does not match request width {}",
            group_values.len(),
            aggregate.get_group_keys().len()
        )));
    }
    if states.len() != aggregate.get_aggregates().len() {
        return Err(Error::Other(format!(
            "DB9 partial aggregate state width {} does not match request width {}",
            states.len(),
            aggregate.get_aggregates().len()
        )));
    }

    let mut values = group_values.to_vec();
    values.extend(
        states
            .into_iter()
            .flat_map(PartialAggregateState::into_partial_values),
    );
    let mut expected_types = Vec::new();
    for group_key in aggregate.get_group_keys() {
        expected_types.push(group_key.get_return_type());
    }
    for spec in aggregate.get_aggregates() {
        expected_types.extend(spec.get_partial_state_types().iter());
    }
    if values.len() != expected_types.len() {
        return Err(Error::Other(format!(
            "DB9 partial aggregate encoded {} values for {} state types",
            values.len(),
            expected_types.len()
        )));
    }
    let named_exprs = expected_types
        .iter()
        .enumerate()
        .map(|(idx, data_type)| {
            let mut expr = Db9NamedExpr::default();
            expr.set_output_name(format!("partial_state_{}", idx));
            expr.set_expr({
                let mut inner = Db9Expr::default();
                inner.set_return_type((*data_type).clone());
                inner
            });
            expr
        })
        .collect::<Vec<_>>();
    encode_projected_row(&named_exprs, values)
}

fn partial_aggregate_group_row_field_size(
    request: &Db9DagRequest,
    group_values: &[StoredValue],
    states: &[PartialAggregateState],
) -> Result<u64> {
    let row = encode_partial_aggregate_group_row(request, group_values, states.to_vec())?;
    Ok(db9_length_delimited_field_size(row.compute_size()))
}

#[derive(Default)]
struct GroupedPartialAggregateSizeTracker {
    estimated_rows_size: u64,
}

impl GroupedPartialAggregateSizeTracker {
    fn refresh_group(
        &mut self,
        request: &Db9DagRequest,
        group_state: &mut PartialAggregateGroupState,
    ) -> Result<()> {
        let previous = group_state.estimated_row_size;
        let current = partial_aggregate_group_row_field_size(
            request,
            &group_state.group_values,
            &group_state.states,
        )?;
        group_state.estimated_row_size = current;
        self.estimated_rows_size = self
            .estimated_rows_size
            .saturating_sub(previous)
            .saturating_add(current);
        Ok(())
    }

    fn total_size(
        &self,
        response_size_tracker: &Db9ResponseSizeTracker,
        response: &Db9SelectResponse,
    ) -> u64 {
        response_size_tracker
            .total_size(response)
            .saturating_add(self.estimated_rows_size)
    }
}

fn resolve_column_ref(
    table: &Db9TableInfo,
    row: &StoredRow,
    column_ref: &Db9ColumnRefExpr,
) -> StoredValue {
    let logical_index = find_column_index(table, column_ref.get_column_name())
        .unwrap_or(column_ref.get_column_index() as usize);
    row.values
        .get(logical_index)
        .cloned()
        .unwrap_or(StoredValue::Null)
}

fn eval_expr(expr: &Db9Expr, table: &Db9TableInfo, row: &StoredRow) -> Result<StoredValue> {
    match expr.expr.as_ref() {
        Some(Db9Expr_oneof_expr::Constant(constant)) => {
            decode_wire_value(constant.get_value(), expr.get_return_type())
        }
        Some(Db9Expr_oneof_expr::ColumnRef(column_ref)) => {
            Ok(resolve_column_ref(table, row, column_ref))
        }
        Some(Db9Expr_oneof_expr::Binary(binary)) => eval_binary(
            binary.get_left(),
            binary.get_op(),
            binary.get_right(),
            table,
            row,
        ),
        Some(Db9Expr_oneof_expr::Unary(unary)) => {
            let value = eval_expr(unary.get_operand(), table, row)?;
            match unary.get_op() {
                Db9UnaryOp::Db9UnaryOpNot => Ok(sql_bool(value.as_sql_bool()?.map(|value| !value))),
                Db9UnaryOp::Db9UnaryOpNeg => match value {
                    StoredValue::Int32(value) => value
                        .checked_neg()
                        .map(StoredValue::Int32)
                        .ok_or_else(|| Error::Other("integer out of range".to_owned())),
                    StoredValue::Int64(value) => value
                        .checked_neg()
                        .map(StoredValue::Int64)
                        .ok_or_else(|| Error::Other("bigint out of range".to_owned())),
                    StoredValue::Float64(value) => Ok(StoredValue::Float64(-value)),
                    StoredValue::Null => Ok(StoredValue::Null),
                    other => Err(Error::Other(format!(
                        "DB9 unary negation does not support {}",
                        other.kind_name()
                    ))),
                },
                Db9UnaryOp::Db9UnaryOpPos => Ok(value),
                Db9UnaryOp::Db9UnaryOpUnspecified => Err(Error::Other(
                    "DB9 unary expression is missing operator".to_owned(),
                )),
            }
        }
        Some(Db9Expr_oneof_expr::IsNull(is_null)) => {
            let value = eval_expr(is_null.get_expr(), table, row)?;
            let is_null_value = value.is_null();
            Ok(StoredValue::Boolean(if is_null.get_negated() {
                !is_null_value
            } else {
                is_null_value
            }))
        }
        Some(Db9Expr_oneof_expr::Cast(cast)) => eval_cast_expr(cast, table, row),
        Some(Db9Expr_oneof_expr::FuncCall(func_call)) => eval_function_call(func_call, table, row),
        None => Err(Error::Other("DB9 expression is missing payload".to_owned())),
    }
}

fn eval_cast_expr(
    cast: &kvproto::db9_coprocessor::Db9CastExpr,
    table: &Db9TableInfo,
    row: &StoredRow,
) -> Result<StoredValue> {
    let value = eval_expr(cast.get_expr(), table, row)?;
    if matches!(value, StoredValue::Null) {
        return Ok(StoredValue::Null);
    }

    match (cast.get_target_type().get_kind(), value) {
        (
            Db9TypeKind::Db9TypeKindText
            | Db9TypeKind::Db9TypeKindName
            | Db9TypeKind::Db9TypeKindVarchar
            | Db9TypeKind::Db9TypeKindUserDefined,
            value,
        ) => Ok(StoredValue::Text(stored_value_to_string(&value)?)),
        (Db9TypeKind::Db9TypeKindBoolean, value @ StoredValue::Boolean(_))
        | (Db9TypeKind::Db9TypeKindInt32, value @ StoredValue::Int32(_))
        | (Db9TypeKind::Db9TypeKindInt64, value @ StoredValue::Int64(_))
        | (Db9TypeKind::Db9TypeKindFloat64, value @ StoredValue::Float64(_))
        | (Db9TypeKind::Db9TypeKindBytes, value @ StoredValue::Bytes(_))
        | (Db9TypeKind::Db9TypeKindTimestamp, value @ StoredValue::Timestamp(_))
        | (Db9TypeKind::Db9TypeKindTimestamptz, value @ StoredValue::Timestamp(_))
        | (Db9TypeKind::Db9TypeKindInterval, value @ StoredValue::Interval(_))
        | (Db9TypeKind::Db9TypeKindUuid, value @ StoredValue::Uuid(_))
        | (Db9TypeKind::Db9TypeKindArray, value @ StoredValue::Array(_))
        | (Db9TypeKind::Db9TypeKindJson, value @ StoredValue::Json(_))
        | (Db9TypeKind::Db9TypeKindJsonb, value @ StoredValue::Jsonb(_))
        | (Db9TypeKind::Db9TypeKindTime, value @ StoredValue::Time(_))
        | (Db9TypeKind::Db9TypeKindDate, value @ StoredValue::Date(_))
        | (Db9TypeKind::Db9TypeKindNumeric, value @ StoredValue::Numeric(_))
        | (Db9TypeKind::Db9TypeKindTsvector, value @ StoredValue::Tsvector(_))
        | (Db9TypeKind::Db9TypeKindTsquery, value @ StoredValue::Tsquery(_)) => Ok(value),
        (target, value) => Err(Error::Other(format!(
            "DB9 cast to {:?} from {} is not implemented yet",
            target,
            value.kind_name()
        ))),
    }
}

fn eval_between_function_call(
    function_name: &str,
    func_call: &Db9FuncCallExpr,
    table: &Db9TableInfo,
    row: &StoredRow,
    negated: bool,
) -> Result<StoredValue> {
    let args = func_call.get_args();
    if args.len() != 3 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 3 args, got {}",
            function_name,
            args.len()
        )));
    }

    let value = eval_expr(&args[0], table, row)?;
    let low = eval_expr(&args[1], table, row)?;
    let ge_low = match compare_values(&value, &low)? {
        Some(Ordering::Greater | Ordering::Equal) => Some(true),
        Some(Ordering::Less) => Some(false),
        None => None,
    };

    // PostgreSQL lowers BETWEEN to left-to-right boolean comparisons, so the
    // upper bound is skipped once the lower comparison already determines the
    // result.
    if matches!(ge_low, Some(false)) {
        return Ok(StoredValue::Boolean(negated));
    }

    let high = eval_expr(&args[2], table, row)?;
    let le_high = match compare_values(&value, &high)? {
        Some(Ordering::Less | Ordering::Equal) => Some(true),
        Some(Ordering::Greater) => Some(false),
        None => None,
    };
    let result = match (ge_low, le_high) {
        (_, Some(false)) => Some(false),
        (Some(true), Some(true)) => Some(true),
        _ => None,
    };

    match result {
        Some(result) => Ok(StoredValue::Boolean(if negated { !result } else { result })),
        None => Ok(StoredValue::Null),
    }
}

fn eval_function_call(
    func_call: &Db9FuncCallExpr,
    table: &Db9TableInfo,
    row: &StoredRow,
) -> Result<StoredValue> {
    let function_name = func_call.get_function_name().to_ascii_lowercase();
    if function_name == "coalesce" {
        db9_precheck_coalesce_fold_candidates(func_call.get_args(), table, row)?;

        for arg in func_call.get_args() {
            let value = eval_expr(arg, table, row)?;
            if !value.is_null() {
                return Ok(value);
            }
        }
        return Ok(StoredValue::Null);
    }

    if function_name == "__db9_between" {
        return eval_between_function_call(&function_name, func_call, table, row, false);
    }
    if function_name == "__db9_not_between" {
        return eval_between_function_call(&function_name, func_call, table, row, true);
    }

    let args = func_call
        .get_args()
        .iter()
        .map(|arg| eval_expr(arg, table, row))
        .collect::<Result<Vec<_>>>()?;

    match function_name.as_str() {
        "lower" => eval_unary_function(&function_name, args, |value| match value {
            StoredValue::Text(text) => map_text_case_checked(&text, CaseMapping::Lower),
            other => Ok(other),
        }),
        "upper" => eval_unary_function(&function_name, args, |value| match value {
            StoredValue::Text(text) => map_text_case_checked(&text, CaseMapping::Upper),
            other => Ok(other),
        }),
        "length" | "char_length" | "character_length" => {
            eval_unary_function(&function_name, args, |value| match value {
                StoredValue::Text(text) => Ok(StoredValue::Int32(text.chars().count() as i32)),
                StoredValue::Bytes(bytes) => Ok(StoredValue::Int32(bytes.len() as i32)),
                _ => Ok(StoredValue::Null),
            })
        }
        "concat" => eval_concat_function(args),
        "concat_ws" => eval_concat_ws_function(args),
        "left" => eval_left_function(&function_name, args),
        "right" => eval_right_function(&function_name, args),
        "abs" => eval_unary_function(&function_name, args, |value| match value {
            StoredValue::Int32(value) => value
                .checked_abs()
                .map(StoredValue::Int32)
                .ok_or_else(|| Error::Other("integer out of range".to_owned())),
            StoredValue::Int64(value) => value
                .checked_abs()
                .map(StoredValue::Int64)
                .ok_or_else(|| Error::Other("bigint out of range".to_owned())),
            StoredValue::Float64(value) => Ok(StoredValue::Float64(value.abs())),
            _ => Ok(StoredValue::Null),
        }),
        "nullif" => {
            if args.len() != 2 {
                return Err(Error::Other(format!(
                    "DB9 function '{}' expects 2 args, got {}",
                    function_name,
                    args.len()
                )));
            }
            if matches!(values_equal(&args[0], &args[1])?, Some(true)) {
                Ok(StoredValue::Null)
            } else {
                let mut iter = args.into_iter();
                Ok(iter.next().unwrap())
            }
        }
        "substring" | "substr" => eval_substring_function(&function_name, args),
        "trim" | "btrim" => eval_trim_function(&function_name, args, TrimSide::Both),
        "ltrim" => eval_trim_function(&function_name, args, TrimSide::Leading),
        "rtrim" => eval_trim_function(&function_name, args, TrimSide::Trailing),
        "lpad" => eval_pad_function(&function_name, args, PadSide::Left),
        "rpad" => eval_pad_function(&function_name, args, PadSide::Right),
        "repeat" => eval_repeat_function(&function_name, args),
        "replace" => eval_replace_function(&function_name, args),
        "reverse" => eval_reverse_function(&function_name, args),
        "initcap" => eval_initcap_function(&function_name, args),
        "ascii" => eval_ascii_function(&function_name, args),
        "chr" => eval_chr_function(&function_name, args),
        "strpos" | "position" => eval_strpos_function(&function_name, args),
        "split_part" => eval_split_part_function(&function_name, args),
        "translate" => eval_translate_function(&function_name, args),
        "quote_ident" => eval_quote_ident_function(&function_name, args),
        "quote_literal" => eval_quote_literal_function(&function_name, args),
        "quote_nullable" => eval_quote_nullable_function(&function_name, args),
        "__db9_make_array" => eval_make_array_function(args),
        "__db9_like" => eval_like_function(&function_name, args, false, false),
        "__db9_ilike" => eval_like_function(&function_name, args, true, false),
        "__db9_not_like" => eval_like_function(&function_name, args, false, true),
        "__db9_not_ilike" => eval_like_function(&function_name, args, true, true),
        "__db9_between" => eval_between_function(&function_name, args, false),
        "__db9_not_between" => eval_between_function(&function_name, args, true),
        "__db9_in_list" => eval_in_list_function(&function_name, args, false),
        "__db9_not_in_list" => eval_in_list_function(&function_name, args, true),
        "__db9_is_true" => {
            eval_is_test_function(&function_name, args, InternalIsTestKind::True, false)
        }
        "__db9_is_not_true" => {
            eval_is_test_function(&function_name, args, InternalIsTestKind::True, true)
        }
        "__db9_is_false" => {
            eval_is_test_function(&function_name, args, InternalIsTestKind::False, false)
        }
        "__db9_is_not_false" => {
            eval_is_test_function(&function_name, args, InternalIsTestKind::False, true)
        }
        "__db9_is_unknown" => {
            eval_is_test_function(&function_name, args, InternalIsTestKind::Unknown, false)
        }
        "__db9_is_not_unknown" => {
            eval_is_test_function(&function_name, args, InternalIsTestKind::Unknown, true)
        }
        "__db9_is_distinct_from" => eval_is_distinct_from_function(&function_name, args, false),
        "__db9_is_not_distinct_from" => eval_is_distinct_from_function(&function_name, args, true),
        "__db9_bitand" => eval_bitwise_binary_function(&function_name, args, "AND", |a, b| a & b),
        "__db9_bitor" => eval_bitwise_binary_function(&function_name, args, "OR", |a, b| a | b),
        "__db9_bitxor" => eval_bitwise_binary_function(&function_name, args, "XOR", |a, b| a ^ b),
        "__db9_shl" => eval_shift_function(&function_name, args, "<<", true),
        "__db9_shr" => eval_shift_function(&function_name, args, ">>", false),
        "__db9_bitnot" => eval_bitwise_not_function(&function_name, args),
        "__db9_regex_match" => eval_regex_predicate_function(&function_name, args, false, false),
        "__db9_regex_imatch" => eval_regex_predicate_function(&function_name, args, true, false),
        "__db9_regex_not_match" => eval_regex_predicate_function(&function_name, args, false, true),
        "__db9_regex_not_imatch" => eval_regex_predicate_function(&function_name, args, true, true),
        "md5" => eval_md5_function(&function_name, args),
        "sha256" => eval_sha256_function(&function_name, args),
        "digest" => eval_digest_function(&function_name, args),
        "encode" => eval_encode_function(&function_name, args),
        "decode" => eval_decode_function(&function_name, args),
        "__db9_json_arrow" => {
            eval_json_access_function(&function_name, args, InternalJsonAccessOp::Arrow)
        }
        "__db9_json_long_arrow" => {
            eval_json_access_function(&function_name, args, InternalJsonAccessOp::LongArrow)
        }
        "__db9_json_hash_arrow" => {
            eval_json_access_function(&function_name, args, InternalJsonAccessOp::HashArrow)
        }
        "__db9_json_hash_long_arrow" => {
            eval_json_access_function(&function_name, args, InternalJsonAccessOp::HashLongArrow)
        }
        "__db9_json_hash_minus" => {
            eval_json_access_function(&function_name, args, InternalJsonAccessOp::HashMinus)
        }
        "__db9_array_contains" => eval_array_contains_function(&function_name, args, false),
        "__db9_array_contained_by" => eval_array_contains_function(&function_name, args, true),
        "__db9_array_overlap" => eval_array_overlap_function(&function_name, args),
        "__db9_json_contains" => eval_json_contains_function(&function_name, args, false),
        "__db9_json_contained_by" => eval_json_contains_function(&function_name, args, true),
        "json_array_length" => eval_json_array_length_function(&function_name, args),
        "jsonb_array_length" => eval_json_array_length_function(&function_name, args),
        "json_typeof" => eval_json_typeof_function(&function_name, args),
        "jsonb_typeof" => eval_json_typeof_function(&function_name, args),
        "json_build_object" => eval_json_build_object_function(&function_name, args, false),
        "jsonb_build_object" => eval_json_build_object_function(&function_name, args, true),
        "json_build_array" => eval_json_build_array_function(&function_name, args, false),
        "jsonb_build_array" => eval_json_build_array_function(&function_name, args, true),
        "json_object" => eval_json_object_function(&function_name, args, false),
        "jsonb_object" => eval_json_object_function(&function_name, args, true),
        "json_extract_path" => eval_json_extract_path_function(&function_name, args, false),
        "jsonb_extract_path" => eval_json_extract_path_function(&function_name, args, true),
        "json_extract_path_text" => {
            eval_json_extract_path_text_function(&function_name, args, false)
        }
        "jsonb_extract_path_text" => {
            eval_json_extract_path_text_function(&function_name, args, true)
        }
        "jsonb_pretty" => eval_json_pretty_function(&function_name, args),
        "to_json" => eval_to_json_function(&function_name, args, false),
        "to_jsonb" => eval_to_json_function(&function_name, args, true),
        "row_to_json" => eval_row_to_json_function(&function_name, args),
        "jsonb_set" | "json_set" => eval_jsonb_set_function(&function_name, args),
        "jsonb_strip_nulls" => eval_jsonb_strip_nulls_function(&function_name, args),
        "jsonb_insert" => eval_jsonb_insert_function(&function_name, args),
        "jsonb_exists" => eval_json_exists_function(&function_name, args),
        "jsonb_exists_any" => eval_json_exists_any_function(&function_name, args),
        "jsonb_exists_all" => eval_json_exists_all_function(&function_name, args),
        "regexp_replace" => eval_regexp_replace_function(&function_name, args),
        "regexp_match" | "regexp_matches" => eval_regexp_matches_function(&function_name, args),
        "regexp_split_to_array" => eval_regexp_split_to_array_function(&function_name, args),
        "array_length" => eval_array_length_function(&function_name, args),
        "array_upper" => eval_array_upper_function(&function_name, args),
        "array_lower" => eval_array_lower_function(&function_name, args),
        "cardinality" => eval_cardinality_function(&function_name, args),
        "array_position" => eval_array_position_function(&function_name, args),
        "__db9_eq_any" => eval_eq_any_function(&function_name, args),
        "array_cat" => eval_array_cat_function(&function_name, args),
        "array_append" => eval_array_append_function(&function_name, args),
        "array_prepend" => eval_array_prepend_function(&function_name, args),
        "array_remove" => eval_array_remove_function(&function_name, args),
        "array_to_string" => {
            eval_array_to_string_function(&function_name, func_call.get_args(), args)
        }
        "string_to_array" => eval_string_to_array_function(&function_name, args),
        "overlay" => eval_overlay_function(&function_name, args),
        "format" => eval_format_function(args),
        "ceil" | "ceiling" => eval_unary_function(&function_name, args, |value| match value {
            StoredValue::Float64(value) => Ok(StoredValue::Float64(value.ceil())),
            StoredValue::Int32(value) => Ok(StoredValue::Float64((value as f64).ceil())),
            StoredValue::Int64(value) => Ok(StoredValue::Float64((value as f64).ceil())),
            _ => Ok(StoredValue::Null),
        }),
        "floor" => eval_unary_function(&function_name, args, |value| match value {
            StoredValue::Float64(value) => Ok(StoredValue::Float64(value.floor())),
            StoredValue::Int32(value) => Ok(StoredValue::Float64((value as f64).floor())),
            StoredValue::Int64(value) => Ok(StoredValue::Float64((value as f64).floor())),
            _ => Ok(StoredValue::Null),
        }),
        "trunc" => eval_trunc_function(&function_name, args),
        "sqrt" => eval_sqrt_function(&function_name, args),
        "cbrt" => {
            eval_float64_checked_unary_math_function(&function_name, args, checked_float_cbrt)
        }
        "power" | "pow" => eval_power_function(&function_name, args),
        "exp" => eval_exp_function(&function_name, args),
        "ln" => eval_ln_function(&function_name, args),
        "log" | "log10" => eval_log10_function(&function_name, args),
        "mod" => eval_mod_function(&function_name, args),
        "sign" => eval_sign_function(&function_name, args),
        "degrees" => {
            eval_float64_checked_unary_math_function(&function_name, args, checked_float_degrees)
        }
        "radians" => {
            eval_float64_checked_unary_math_function(&function_name, args, checked_float_radians)
        }
        "sin" => eval_float64_checked_unary_math_function(&function_name, args, |value| {
            checked_float_trig(value, f64::sin, true)
        }),
        "cos" => eval_float64_checked_unary_math_function(&function_name, args, |value| {
            checked_float_trig(value, f64::cos, true)
        }),
        "tan" => eval_float64_checked_unary_math_function(&function_name, args, |value| {
            checked_float_trig(value, f64::tan, false)
        }),
        "asin" => eval_asin_function(&function_name, args),
        "acos" => eval_acos_function(&function_name, args),
        "atan" => eval_float64_unary_math_function(&function_name, args, |value| value.atan()),
        "atan2" => eval_atan2_function(&function_name, args),
        "hashtext" => eval_hashtext_function(&function_name, args),
        "width_bucket" => eval_width_bucket_function(&function_name, args),
        "pi" => eval_pi_function(&function_name, args),
        "round" => eval_round_function(&function_name, args),
        "date" => eval_date_function(&function_name, args),
        "age" => eval_age_function(&function_name, args),
        "make_interval" => eval_make_interval_function(&function_name, args),
        "make_date" => eval_make_date_function(&function_name, args),
        "make_time" => eval_make_time_function(&function_name, args),
        "make_timestamp" => eval_make_timestamp_function(&function_name, args),
        "to_timestamp" => eval_to_timestamp_function(&function_name, args),
        "to_char" => eval_to_char_function(&function_name, args),
        "date_part" | "extract" => eval_date_part_function(&function_name, args),
        "date_trunc" => eval_date_trunc_function(&function_name, args),
        _ => Err(Error::Other(format!(
            "DB9 function '{}' is not supported yet",
            func_call.get_function_name()
        ))),
    }
}

#[derive(Clone, Copy)]
enum TrimSide {
    Both,
    Leading,
    Trailing,
}

#[derive(Clone, Copy)]
enum PadSide {
    Left,
    Right,
}

#[derive(Clone, Copy)]
enum InternalIsTestKind {
    True,
    False,
    Unknown,
}

#[derive(Clone, Copy)]
enum InternalJsonAccessOp {
    Arrow,
    LongArrow,
    HashArrow,
    HashLongArrow,
    HashMinus,
}

fn eval_unary_function<F>(
    function_name: &str,
    mut args: Vec<StoredValue>,
    f: F,
) -> Result<StoredValue>
where
    F: FnOnce(StoredValue) -> Result<StoredValue>,
{
    if args.len() != 1 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 1 arg, got {}",
            function_name,
            args.len()
        )));
    }
    f(args.pop().unwrap())
}

fn stored_value_to_string(value: &StoredValue) -> Result<String> {
    match value {
        StoredValue::Null => Ok("NULL".to_owned()),
        StoredValue::Boolean(value) => Ok(value.to_string()),
        StoredValue::Int32(value) => Ok(value.to_string()),
        StoredValue::Int64(value) => Ok(value.to_string()),
        StoredValue::Float64(value) => Ok(float64_to_pg_text(*value)),
        StoredValue::Text(value) => Ok(value.clone()),
        StoredValue::Bytes(value) => Ok(format!("\\x{}", hex::encode(value))),
        StoredValue::Timestamp(value) => Ok(stored_timestamp_to_string(*value)),
        StoredValue::Time(value) => Ok(stored_time_to_string(*value)),
        StoredValue::Date(value) => Ok(stored_date_to_string(*value)),
        StoredValue::Interval(value) => Ok(stored_interval_to_string(value)),
        StoredValue::Uuid(value) => Ok(uuid::Uuid::from_bytes(*value).to_string()),
        StoredValue::Json(value) | StoredValue::Jsonb(value) => Ok(value.clone()),
        StoredValue::Numeric(value) => Ok(stored_decimal_to_string(value)),
        other => Err(Error::Other(format!(
            "DB9 string formatting for {} is not supported yet",
            other.kind_name()
        ))),
    }
}

fn float64_to_pg_text(value: f64) -> String {
    if value.is_nan() {
        "NaN".to_owned()
    } else if value == f64::INFINITY {
        "Infinity".to_owned()
    } else if value == f64::NEG_INFINITY {
        "-Infinity".to_owned()
    } else {
        value.to_string()
    }
}

fn stored_timestamp_to_string(value: i64) -> String {
    if value == i64::MAX {
        return "infinity".to_owned();
    }
    if value == i64::MIN {
        return "-infinity".to_owned();
    }

    let seconds = value.div_euclid(1000);
    let millis = value.rem_euclid(1000) as u32;
    let nanos = millis * 1_000_000;
    let Some(naive) = chrono::NaiveDateTime::from_timestamp_opt(seconds, nanos) else {
        return value.to_string();
    };
    let dt = chrono::DateTime::<Utc>::from_utc(naive, Utc);
    if millis == 0 {
        dt.format("%Y-%m-%d %H:%M:%S").to_string()
    } else {
        dt.format("%Y-%m-%d %H:%M:%S%.6f").to_string()
    }
}

fn stored_time_to_string(value: i64) -> String {
    let total_secs = value / 1_000_000;
    let hours = total_secs / 3600;
    let mins = (total_secs % 3600) / 60;
    let secs = total_secs % 60;
    let micros = value % 1_000_000;
    if micros > 0 {
        format!("{hours:02}:{mins:02}:{secs:02}.{micros:06}")
    } else {
        format!("{hours:02}:{mins:02}:{secs:02}")
    }
}

fn stored_date_to_string(days: i32) -> String {
    if days == DATE_POS_INFINITY_DAYS {
        return "infinity".to_owned();
    }
    if days == DATE_NEG_INFINITY_DAYS {
        return "-infinity".to_owned();
    }

    let epoch =
        chrono::NaiveDate::from_ymd_opt(1970, 1, 1).expect("unix epoch date should always exist");
    epoch
        .checked_add_signed(chrono::Duration::days(i64::from(days)))
        .map(|date| date.format("%Y-%m-%d").to_string())
        .unwrap_or_else(|| days.to_string())
}

fn stored_interval_to_string(interval: &StoredIntervalValue) -> String {
    if *interval == stored_interval_infinity(false) {
        return "infinity".to_owned();
    }
    if *interval == stored_interval_infinity(true) {
        return "-infinity".to_owned();
    }

    let mut parts = Vec::new();
    if interval.months != 0 {
        let years = interval.months / 12;
        let months = interval.months % 12;
        if years != 0 {
            parts.push(format!(
                "{} year{}",
                years,
                if years.abs() != 1 { "s" } else { "" }
            ));
        }
        if months != 0 {
            parts.push(format!(
                "{} mon{}",
                months,
                if months.abs() != 1 { "s" } else { "" }
            ));
        }
    }

    let days = interval.millis / (1000 * 60 * 60 * 24);
    let remaining = interval.millis % (1000 * 60 * 60 * 24);
    if days != 0 {
        parts.push(format!(
            "{} day{}",
            days,
            if days.abs() != 1 { "s" } else { "" }
        ));
    }
    if remaining != 0 || parts.is_empty() {
        let negative = remaining < 0;
        let abs_remaining = remaining.unsigned_abs();
        let hours = abs_remaining / (1000_u64 * 60 * 60);
        let mins = (abs_remaining % (1000_u64 * 60 * 60)) / (1000_u64 * 60);
        let secs = (abs_remaining % (1000_u64 * 60)) / 1000_u64;
        let millis = abs_remaining % 1000_u64;
        let sign = if negative { "-" } else { "" };
        if millis == 0 {
            parts.push(format!("{sign}{hours:02}:{mins:02}:{secs:02}"));
        } else {
            let mut fraction = format!("{millis:03}");
            while fraction.ends_with('0') {
                fraction.pop();
            }
            parts.push(format!("{sign}{hours:02}:{mins:02}:{secs:02}.{fraction}"));
        }
    }

    parts.join(" ")
}

fn stored_interval_infinity(negative: bool) -> StoredIntervalValue {
    if negative {
        StoredIntervalValue {
            months: i32::MIN,
            millis: i64::MIN,
        }
    } else {
        StoredIntervalValue {
            months: i32::MAX,
            millis: i64::MAX,
        }
    }
}

fn stored_value_pg_display_name(value: &StoredValue) -> &'static str {
    match value {
        StoredValue::Boolean(_) => "boolean",
        StoredValue::Int32(_) => "integer",
        StoredValue::Int64(_) => "bigint",
        StoredValue::Float64(_) => "double precision",
        StoredValue::Text(_) => "text",
        StoredValue::Bytes(_) => "bytea",
        StoredValue::Timestamp(_) => "timestamp",
        StoredValue::Uuid(_) => "uuid",
        StoredValue::Json(_) => "json",
        StoredValue::Jsonb(_) => "jsonb",
        StoredValue::Array(_) => "array",
        StoredValue::Time(_) => "time",
        StoredValue::Date(_) => "date",
        StoredValue::Interval(_) => "interval",
        StoredValue::Numeric(_) => "numeric",
        _ => "unknown",
    }
}

fn stored_value_to_naive_datetime(
    function_name: &str,
    value: &StoredValue,
) -> Result<chrono::NaiveDateTime> {
    match value {
        StoredValue::Timestamp(ts) => Utc
            .timestamp_millis_opt(*ts)
            .single()
            .ok_or_else(|| {
                Error::Other(format!(
                    "DB9 function '{}' received invalid timestamp",
                    function_name
                ))
            })
            .map(|dt| dt.naive_utc()),
        StoredValue::Date(days) => {
            let ts = date_days_to_timestamp_millis(*days)?;
            Utc.timestamp_millis_opt(ts)
                .single()
                .ok_or_else(|| {
                    Error::Other(format!(
                        "DB9 function '{}' received invalid date",
                        function_name
                    ))
                })
                .map(|dt| dt.naive_utc())
        }
        StoredValue::Text(text) => {
            let ts = parse_timestamp_millis(text)?;
            Utc.timestamp_millis_opt(ts)
                .single()
                .ok_or_else(|| {
                    Error::Other(format!(
                        "DB9 function '{}' received invalid timestamp text",
                        function_name
                    ))
                })
                .map(|dt| dt.naive_utc())
        }
        other => Err(Error::Other(format!(
            "DB9 function '{}' cannot interpret {} as timestamp",
            function_name,
            stored_value_pg_display_name(other)
        ))),
    }
}

fn days_in_month(year: i32, month: u32) -> Result<u32> {
    let first_of_next = if month == 12 {
        chrono::NaiveDate::from_ymd_opt(year + 1, 1, 1)
    } else {
        chrono::NaiveDate::from_ymd_opt(year, month + 1, 1)
    }
    .ok_or_else(|| Error::Other("invalid DB9 year/month".to_owned()))?;
    let last_of_month = first_of_next - chrono::Duration::days(1);
    Ok(last_of_month.day())
}

fn age_interval(
    function_name: &str,
    left: chrono::NaiveDateTime,
    right: chrono::NaiveDateTime,
) -> Result<StoredIntervalValue> {
    let (left_year, left_month, left_day, left_hour, left_min, left_sec, left_usec) =
        datetime_fields(left);
    let (right_year, right_month, right_day, right_hour, right_min, right_sec, right_usec) =
        datetime_fields(right);

    let reverse = left < right;
    let mut years = left_year - right_year;
    let mut months = left_month - right_month;
    let mut days = left_day - right_day;
    let mut hours = left_hour - right_hour;
    let mut minutes = left_min - right_min;
    let mut seconds = left_sec - right_sec;
    let mut usecs = left_usec - right_usec;

    if reverse {
        years = -years;
        months = -months;
        days = -days;
        hours = -hours;
        minutes = -minutes;
        seconds = -seconds;
        usecs = -usecs;
    }

    while usecs < 0 {
        usecs += 1_000_000;
        seconds -= 1;
    }
    while seconds < 0 {
        seconds += 60;
        minutes -= 1;
    }
    while minutes < 0 {
        minutes += 60;
        hours -= 1;
    }
    while hours < 0 {
        hours += 24;
        days -= 1;
    }
    while days < 0 {
        let borrow_days = if reverse {
            days_in_month(left_year, left_month as u32)?
        } else {
            days_in_month(right_year, right_month as u32)?
        };
        days += borrow_days as i32;
        months -= 1;
    }
    while months < 0 {
        months += 12;
        years -= 1;
    }

    if reverse {
        years = -years;
        months = -months;
        days = -days;
        hours = -hours;
        minutes = -minutes;
        seconds = -seconds;
        usecs = -usecs;
    }

    let total_months = years
        .checked_mul(12)
        .and_then(|value| value.checked_add(months))
        .ok_or_else(|| {
            Error::Other(format!(
                "DB9 function '{}' interval is out of range",
                function_name
            ))
        })?;
    let millis = age_submonth_millis(function_name, days, hours, minutes, seconds, usecs)?;
    Ok(StoredIntervalValue {
        months: total_months,
        millis,
    })
}

fn datetime_fields(dt: chrono::NaiveDateTime) -> (i32, i32, i32, i32, i32, i32, i32) {
    (
        dt.year(),
        dt.month() as i32,
        dt.day() as i32,
        dt.hour() as i32,
        dt.minute() as i32,
        dt.second() as i32,
        dt.and_utc().timestamp_subsec_micros() as i32,
    )
}

fn age_submonth_millis(
    function_name: &str,
    days: i32,
    hours: i32,
    minutes: i32,
    seconds: i32,
    usecs: i32,
) -> Result<i64> {
    const MILLIS_PER_DAY: i64 = 24 * 60 * 60 * 1000;
    const MILLIS_PER_HOUR: i64 = 60 * 60 * 1000;
    const MILLIS_PER_MINUTE: i64 = 60 * 1000;
    const MILLIS_PER_SECOND: i64 = 1000;

    let day_millis = i64::from(days).checked_mul(MILLIS_PER_DAY).ok_or_else(|| {
        Error::Other(format!(
            "DB9 function '{}' interval is out of range",
            function_name
        ))
    })?;
    let hour_millis = i64::from(hours)
        .checked_mul(MILLIS_PER_HOUR)
        .ok_or_else(|| {
            Error::Other(format!(
                "DB9 function '{}' interval is out of range",
                function_name
            ))
        })?;
    let minute_millis = i64::from(minutes)
        .checked_mul(MILLIS_PER_MINUTE)
        .ok_or_else(|| {
            Error::Other(format!(
                "DB9 function '{}' interval is out of range",
                function_name
            ))
        })?;
    let second_millis = i64::from(seconds)
        .checked_mul(MILLIS_PER_SECOND)
        .ok_or_else(|| {
            Error::Other(format!(
                "DB9 function '{}' interval is out of range",
                function_name
            ))
        })?;
    let usec_millis = i64::from(usecs / 1000);

    day_millis
        .checked_add(hour_millis)
        .and_then(|value| value.checked_add(minute_millis))
        .and_then(|value| value.checked_add(second_millis))
        .and_then(|value| value.checked_add(usec_millis))
        .ok_or_else(|| {
            Error::Other(format!(
                "DB9 function '{}' interval is out of range",
                function_name
            ))
        })
}

fn stored_decimal_mantissa(decimal: &StoredDecimal) -> u128 {
    u128::from(decimal.lo) | (u128::from(decimal.mid) << 32) | (u128::from(decimal.hi) << 64)
}

fn stored_decimal_infinity(negative: bool) -> StoredDecimal {
    let special = if negative {
        StoredDecimalSpecial::NegativeInfinity
    } else {
        StoredDecimalSpecial::Infinity
    };
    StoredDecimal {
        lo: 0,
        mid: 0,
        hi: 0,
        negative,
        scale: 0,
        special: Some(special),
    }
}

fn stored_decimal_special_value(decimal: &StoredDecimal) -> Option<StoredDecimalSpecial> {
    decimal.special
}

fn stored_decimal_special_to_string(special: StoredDecimalSpecial) -> &'static str {
    match special {
        StoredDecimalSpecial::NegativeInfinity => "-Infinity",
        StoredDecimalSpecial::Infinity => "Infinity",
    }
}

fn stored_decimal_special_to_f64(special: StoredDecimalSpecial) -> f64 {
    match special {
        StoredDecimalSpecial::NegativeInfinity => f64::NEG_INFINITY,
        StoredDecimalSpecial::Infinity => f64::INFINITY,
    }
}

fn max_stored_decimal_mantissa() -> u128 {
    u128::from(u32::MAX) | (u128::from(u32::MAX) << 32) | (u128::from(u32::MAX) << 64)
}

fn parse_stored_decimal(value: &str) -> Result<StoredDecimal> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(Error::Other("invalid DB9 numeric literal ''".to_owned()));
    }

    let (negative, unsigned) = match trimmed.as_bytes()[0] {
        b'+' => (false, &trimmed[1..]),
        b'-' => (true, &trimmed[1..]),
        _ => (false, trimmed),
    };
    if unsigned.is_empty() {
        return Err(Error::Other(format!(
            "invalid DB9 numeric literal '{value}'"
        )));
    }
    if unsigned.eq_ignore_ascii_case("Infinity") {
        return Ok(stored_decimal_infinity(negative));
    }

    let (int_part, frac_part) = match unsigned.split_once('.') {
        Some((int_part, frac_part)) => (int_part, frac_part),
        None => (unsigned, ""),
    };
    if (!int_part.is_empty() && !int_part.chars().all(|ch| ch.is_ascii_digit()))
        || (!frac_part.is_empty() && !frac_part.chars().all(|ch| ch.is_ascii_digit()))
        || (int_part.is_empty() && frac_part.is_empty())
    {
        return Err(Error::Other(format!(
            "invalid DB9 numeric literal '{value}'"
        )));
    }

    let mut digits = String::with_capacity(int_part.len() + frac_part.len());
    digits.push_str(int_part);
    digits.push_str(frac_part);
    if digits.is_empty() {
        digits.push('0');
    }
    let scale = frac_part.len() as u32;
    let digits = digits.trim_start_matches('0');
    let mantissa = if digits.is_empty() {
        0
    } else {
        digits
            .parse::<u128>()
            .map_err(|_| Error::Other(format!("invalid DB9 numeric literal '{value}'")))?
    };
    if mantissa > max_stored_decimal_mantissa() {
        return Err(Error::Other(format!(
            "DB9 numeric literal '{value}' is out of range"
        )));
    }

    Ok(StoredDecimal {
        lo: mantissa as u32,
        mid: (mantissa >> 32) as u32,
        hi: (mantissa >> 64) as u32,
        negative: negative && mantissa != 0,
        scale,
        special: None,
    })
}

fn stored_decimal_to_string(decimal: &StoredDecimal) -> String {
    if let Some(special) = stored_decimal_special_value(decimal) {
        return stored_decimal_special_to_string(special).to_owned();
    }

    let mantissa = stored_decimal_mantissa(decimal);
    let mut digits = mantissa.to_string();
    if decimal.scale > 0 {
        let scale = decimal.scale as usize;
        if digits.len() <= scale {
            let zeros = "0".repeat(scale + 1 - digits.len());
            digits = format!("{zeros}{digits}");
        }
        let split = digits.len() - scale;
        digits.insert(split, '.');
    }
    if decimal.negative && mantissa != 0 {
        format!("-{digits}")
    } else {
        digits
    }
}

fn stored_decimal_is_zero(decimal: &StoredDecimal) -> bool {
    stored_decimal_special_value(decimal).is_none() && stored_decimal_mantissa(decimal) == 0
}

fn stored_decimal_to_f64(decimal: &StoredDecimal) -> Result<f64> {
    if let Some(special) = stored_decimal_special_value(decimal) {
        return Ok(stored_decimal_special_to_f64(special));
    }

    stored_decimal_to_string(decimal)
        .parse::<f64>()
        .map_err(|_| Error::Other("DB9 numeric value is out of range for f64".to_owned()))
}

fn normalize_decimal_parts(decimal: &StoredDecimal) -> (bool, String, String) {
    let mut rendered = stored_decimal_to_string(decimal);
    let mut negative = false;
    if let Some(rest) = rendered.strip_prefix('-') {
        negative = true;
        rendered = rest.to_owned();
    }

    let (int_part_raw, frac_part_raw) = rendered.split_once('.').unwrap_or((rendered.as_str(), ""));
    let int_part = int_part_raw.trim_start_matches('0');
    let int_part = if int_part.is_empty() { "0" } else { int_part };
    let frac_part = frac_part_raw.trim_end_matches('0');
    if int_part == "0" && frac_part.is_empty() {
        negative = false;
    }
    (negative, int_part.to_owned(), frac_part.to_owned())
}

fn compare_decimal_parts(left: &str, right: &str) -> Ordering {
    match left.len().cmp(&right.len()) {
        Ordering::Equal => left.cmp(right),
        other => other,
    }
}

fn compare_stored_decimals(left: &StoredDecimal, right: &StoredDecimal) -> Ordering {
    match (
        stored_decimal_special_value(left),
        stored_decimal_special_value(right),
    ) {
        (Some(left), Some(right)) => {
            return stored_decimal_special_to_f64(left)
                .partial_cmp(&stored_decimal_special_to_f64(right))
                .expect("numeric infinity values are comparable");
        }
        (Some(StoredDecimalSpecial::NegativeInfinity), None)
        | (None, Some(StoredDecimalSpecial::Infinity)) => return Ordering::Less,
        (Some(StoredDecimalSpecial::Infinity), None)
        | (None, Some(StoredDecimalSpecial::NegativeInfinity)) => return Ordering::Greater,
        (None, None) => {}
    }

    let (left_negative, left_int, left_frac) = normalize_decimal_parts(left);
    let (right_negative, right_int, right_frac) = normalize_decimal_parts(right);

    if left_negative != right_negative {
        return if left_negative {
            Ordering::Less
        } else {
            Ordering::Greater
        };
    }

    let magnitude = compare_decimal_parts(&left_int, &right_int).then_with(|| {
        let width = left_frac.len().max(right_frac.len());
        let mut left_frac_padded = left_frac.clone();
        left_frac_padded.extend(std::iter::repeat_n('0', width - left_frac.len()));
        let mut right_frac_padded = right_frac.clone();
        right_frac_padded.extend(std::iter::repeat_n('0', width - right_frac.len()));
        left_frac_padded.cmp(&right_frac_padded)
    });

    if left_negative {
        magnitude.reverse()
    } else {
        magnitude
    }
}

fn compare_array_elements(left: &StoredValue, right: &StoredValue) -> Result<Ordering> {
    if left.is_null() && right.is_null() {
        return Ok(Ordering::Equal);
    }
    if left.is_null() {
        return Ok(Ordering::Less);
    }
    if right.is_null() {
        return Ok(Ordering::Greater);
    }
    compare_values(left, right)?.ok_or_else(|| {
        Error::Other(format!(
            "DB9 cannot order-compare {} with {}",
            left.kind_name(),
            right.kind_name()
        ))
    })
}

fn numeric_value_as_f64(value: StoredValue) -> Result<Option<f64>> {
    match value {
        StoredValue::Null => Ok(None),
        StoredValue::Int32(value) => Ok(Some(value as f64)),
        StoredValue::Int64(value) => Ok(Some(value as f64)),
        StoredValue::Float64(value) => Ok(Some(value)),
        StoredValue::Numeric(value) => Ok(Some(stored_decimal_to_f64(&value)?)),
        _ => Ok(None),
    }
}

fn numeric_value_as_f64_named(
    function_name: &str,
    field_name: &str,
    value: StoredValue,
) -> Result<Option<f64>> {
    match value {
        StoredValue::Null => Ok(None),
        StoredValue::Int32(value) => Ok(Some(value as f64)),
        StoredValue::Int64(value) => Ok(Some(value as f64)),
        StoredValue::Float64(value) => Ok(Some(value)),
        StoredValue::Numeric(value) => Ok(Some(stored_decimal_to_f64(&value)?)),
        other => Err(Error::Other(format!(
            "DB9 function '{}' {} must be numeric, got {}",
            function_name,
            field_name,
            stored_value_pg_display_name(&other)
        ))),
    }
}

fn numeric_value_as_f64_strict(
    function_name: &str,
    field_name: &str,
    value: StoredValue,
) -> Result<Option<f64>> {
    match value {
        StoredValue::Null => Ok(None),
        StoredValue::Int32(value) => Ok(Some(value as f64)),
        StoredValue::Int64(value) => Ok(Some(value as f64)),
        StoredValue::Float64(value) => Ok(Some(value)),
        StoredValue::Numeric(value) => Ok(Some(stored_decimal_to_f64(&value)?)),
        other => Err(Error::Other(format!(
            "DB9 function '{}' {} must be numeric, got {}",
            function_name,
            field_name,
            stored_value_pg_display_name(&other)
        ))),
    }
}

fn integer_value_as_i32(
    function_name: &str,
    field_name: &str,
    value: StoredValue,
) -> Result<Option<i32>> {
    match value {
        StoredValue::Null => Ok(None),
        StoredValue::Int32(value) => Ok(Some(value)),
        StoredValue::Int64(value) => i32::try_from(value).map(Some).map_err(|_| {
            Error::Other(format!(
                "DB9 function '{}' {} is out of range for int4",
                function_name, field_name
            ))
        }),
        other => Err(Error::Other(format!(
            "DB9 function '{}' {} must be integer, got {}",
            function_name,
            field_name,
            stored_value_pg_display_name(&other)
        ))),
    }
}

fn interval_field_i32(
    function_name: &str,
    field_name: &str,
    value: Option<&StoredValue>,
) -> Result<Option<i32>> {
    match value {
        None => Ok(Some(0)),
        Some(value) => integer_value_as_i32(function_name, field_name, value.clone()),
    }
}

fn split_seconds_field(function_name: &str, seconds: f64) -> Result<i64> {
    if !seconds.is_finite() {
        return Err(Error::Other(format!(
            "DB9 function '{}' second field value out of range",
            function_name
        )));
    }

    let micros = pg_round_to_microseconds(seconds);
    if !(0..=60_000_000).contains(&micros) {
        return Err(Error::Other(format!(
            "DB9 function '{}' second field value out of range",
            function_name
        )));
    }
    Ok(micros)
}

fn time_fields_to_micros(
    function_name: &str,
    field_prefix: &str,
    hour: i32,
    minute: i32,
    second: f64,
) -> Result<i64> {
    // Matches PostgreSQL make_time/make_timestamp overflow checks: boundary
    // values such as 24:00:00 and rounded 60 seconds are accepted only when the
    // total is within one day; arbitrary negative or overflowed fields are not
    // normalized.
    if !(0..=24).contains(&hour) || !(0..60).contains(&minute) {
        return Err(Error::Other(format!(
            "DB9 function '{}' {} field value out of range",
            function_name, field_prefix
        )));
    }
    let second_micros = split_seconds_field(function_name, second)?;
    i64::from(hour)
        .checked_mul(3_600_000_000)
        .and_then(|value| value.checked_add(i64::from(minute) * 60_000_000))
        .and_then(|value| value.checked_add(second_micros))
        .ok_or_else(|| {
            Error::Other(format!(
                "DB9 function '{}' {} field value out of range",
                function_name, field_prefix
            ))
        })
}

fn pg_round_to_microseconds(seconds: f64) -> i64 {
    (seconds * 1_000_000.0).round_ties_even() as i64
}

fn checked_add_interval_millis(
    function_name: &str,
    total: i64,
    units: i64,
    unit_millis: i64,
    field_name: &str,
) -> Result<i64> {
    let delta = units.checked_mul(unit_millis).ok_or_else(|| {
        Error::Other(format!(
            "DB9 function '{}' {} overflowed",
            function_name, field_name
        ))
    })?;
    total.checked_add(delta).ok_or_else(|| {
        Error::Other(format!(
            "DB9 function '{}' {} overflowed",
            function_name, field_name
        ))
    })
}

fn seconds_to_interval_millis(function_name: &str, seconds: f64) -> Result<i64> {
    let millis = (seconds * 1000.0).trunc();
    if millis < i64::MIN as f64 || millis > i64::MAX as f64 {
        return Err(Error::Other(format!(
            "DB9 function '{}' secs overflowed",
            function_name
        )));
    }
    Ok(millis as i64)
}

fn parse_timestamp_millis(value: &str) -> Result<i64> {
    let trimmed = value.trim();
    if trimmed.eq_ignore_ascii_case("infinity") {
        return Ok(i64::MAX);
    }
    if trimmed.eq_ignore_ascii_case("-infinity") {
        return Ok(i64::MIN);
    }

    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(trimmed) {
        return Ok(dt.timestamp_millis());
    }

    {
        use chrono::DateTime;

        let tz_formats = [
            "%Y-%m-%d %H:%M:%S%.f%:z",
            "%Y-%m-%d %H:%M:%S%:z",
            "%Y-%m-%d %H:%M:%S%.f %:z",
            "%Y-%m-%d %H:%M:%S %:z",
            "%Y-%m-%dT%H:%M:%S%.f%:z",
            "%Y-%m-%dT%H:%M:%S%:z",
            "%Y-%m-%dT%H:%M:%S%.f %:z",
            "%Y-%m-%dT%H:%M:%S %:z",
            "%Y-%m-%d %H:%M:%S%.f%z",
            "%Y-%m-%d %H:%M:%S%z",
            "%Y-%m-%d %H:%M:%S%.f %z",
            "%Y-%m-%d %H:%M:%S %z",
            "%Y-%m-%dT%H:%M:%S%.f%z",
            "%Y-%m-%dT%H:%M:%S%z",
            "%Y-%m-%dT%H:%M:%S%.f %z",
            "%Y-%m-%dT%H:%M:%S %z",
        ];

        for fmt in &tz_formats {
            if let Ok(dt) = DateTime::parse_from_str(trimmed, fmt) {
                return Ok(dt.timestamp_millis());
            }
        }

        if trimmed.len() >= 3 {
            let bytes = trimmed.as_bytes();
            let len = bytes.len();
            let sign = bytes[len - 3];
            let d1 = bytes[len - 2];
            let d2 = bytes[len - 1];
            if matches!(sign, b'+' | b'-') && d1.is_ascii_digit() && d2.is_ascii_digit() {
                let normalized = format!("{trimmed}:00");
                for fmt in &tz_formats {
                    if let Ok(dt) = DateTime::parse_from_str(&normalized, fmt) {
                        return Ok(dt.timestamp_millis());
                    }
                }
            }
        }
    }

    let formats = [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%d",
        "%Y/%m/%d %H:%M:%S",
        "%Y/%m/%d",
    ];
    for fmt in &formats {
        if let Ok(dt) = chrono::NaiveDateTime::parse_from_str(trimmed, fmt) {
            return Ok(Utc.from_utc_datetime(&dt).timestamp_millis());
        }
    }
    if let Ok(date) = chrono::NaiveDate::parse_from_str(trimmed, "%Y-%m-%d") {
        let datetime = date
            .and_hms_opt(0, 0, 0)
            .ok_or_else(|| Error::Other("failed to construct DB9 datetime from date".to_owned()))?;
        return Ok(Utc.from_utc_datetime(&datetime).timestamp_millis());
    }

    Err(Error::Other(format!(
        "invalid DB9 timestamp literal '{value}'"
    )))
}

fn check_output_byte_size(byte_len: usize) -> Result<()> {
    if byte_len > MAX_STRING_OUTPUT_BYTES {
        return Err(Error::Other("requested length too large".to_owned()));
    }
    Ok(())
}

fn push_str_checked(out: &mut String, value: &str) -> Result<()> {
    check_output_byte_size(out.len().saturating_add(value.len()))?;
    out.push_str(value);
    Ok(())
}

fn push_char_checked(out: &mut String, value: char) -> Result<()> {
    check_output_byte_size(out.len().saturating_add(value.len_utf8()))?;
    out.push(value);
    Ok(())
}

fn simple_unicode_lower_char(ch: char) -> char {
    ch.to_lowercase().next().unwrap_or(ch)
}

fn simple_unicode_upper_char(ch: char) -> char {
    let mut mapped = ch.to_uppercase();
    match (mapped.next(), mapped.next()) {
        (Some(single), None) => single,
        _ => ch,
    }
}

enum CaseMapping {
    Lower,
    Upper,
}

fn map_text_case_checked(text: &str, mapping: CaseMapping) -> Result<StoredValue> {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        match mapping {
            CaseMapping::Lower => push_char_checked(&mut out, simple_unicode_lower_char(ch))?,
            CaseMapping::Upper => push_char_checked(&mut out, simple_unicode_upper_char(ch))?,
        }
    }
    Ok(StoredValue::Text(out))
}

fn check_pad_output_size(
    base_len: usize,
    needed: usize,
    fill: &str,
    fill_chars: &[char],
) -> Result<()> {
    if fill_chars.is_empty() {
        return Ok(());
    }
    let full_cycles = needed / fill_chars.len();
    let remaining = needed % fill_chars.len();
    let partial_bytes: usize = fill_chars[..remaining].iter().map(|ch| ch.len_utf8()).sum();
    let fill_bytes = full_cycles
        .saturating_mul(fill.len())
        .saturating_add(partial_bytes);
    check_output_byte_size(base_len.saturating_add(fill_bytes))
}

fn format_argument(value: &StoredValue, specifier: char) -> Result<String> {
    match specifier {
        's' => match value {
            StoredValue::Null => Ok(String::new()),
            other => stored_value_to_string(other),
        },
        'I' => match value {
            StoredValue::Null => Err(Error::Other(
                "null values cannot be formatted as an SQL identifier".to_owned(),
            )),
            StoredValue::Text(text) => quote_ident_string(text),
            other => quote_ident_string(&stored_value_to_string(other)?),
        },
        'L' => match value {
            StoredValue::Null => Ok("NULL".to_owned()),
            StoredValue::Text(text) => quote_literal_string(text),
            other => quote_literal_string(&stored_value_to_string(other)?),
        },
        _ => Err(format_specifier_error(specifier)),
    }
}

fn format_specifier_error(specifier: char) -> Error {
    Error::Other(format!(
        "unrecognized format() type specifier \"{specifier}\"\nHINT:  For a single \"%\" use \"%%\"."
    ))
}

fn quote_literal_string(value: &str) -> Result<String> {
    let mut escaped_len = 0usize;
    let mut has_backslash = false;
    for ch in value.chars() {
        escaped_len = escaped_len.saturating_add(match ch {
            '\'' => 2,
            '\\' => {
                has_backslash = true;
                2
            }
            _ => ch.len_utf8(),
        });
    }

    let quote_prefix_len: usize = if has_backslash { 2 } else { 1 };
    let output_len = quote_prefix_len
        .saturating_add(escaped_len)
        .saturating_add(1);
    check_output_byte_size(output_len)?;

    let mut out = String::with_capacity(output_len);
    if has_backslash {
        out.push('E');
    }
    out.push('\'');
    for ch in value.chars() {
        match ch {
            '\'' => out.push_str("''"),
            '\\' => out.push_str("\\\\"),
            _ => out.push(ch),
        }
    }
    out.push('\'');
    Ok(out)
}

fn quote_ident_string(ident: &str) -> Result<String> {
    let needs_quote = ident.is_empty() || !is_simple_unquoted_ident(ident) || is_sql_keyword(ident);
    if !needs_quote {
        check_output_byte_size(ident.len())?;
        return Ok(ident.to_owned());
    }

    let escaped_len = ident.chars().fold(0usize, |len, ch| {
        len.saturating_add(if ch == '"' { 2 } else { ch.len_utf8() })
    });
    let output_len = escaped_len.saturating_add(2);
    check_output_byte_size(output_len)?;

    let mut out = String::with_capacity(output_len);
    out.push('"');
    for ch in ident.chars() {
        if ch == '"' {
            out.push_str("\"\"");
        } else {
            out.push(ch);
        }
    }
    out.push('"');
    Ok(out)
}

fn is_simple_unquoted_ident(ident: &str) -> bool {
    let mut chars = ident.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !(first.is_ascii_lowercase() || first == '_') {
        return false;
    }
    chars.all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '_' || ch == '$')
}

fn is_sql_keyword(ident: &str) -> bool {
    PG_NON_UNRESERVED_KEYWORDS
        .iter()
        .any(|keyword| ident.eq_ignore_ascii_case(keyword))
}

static PG_NON_UNRESERVED_KEYWORDS: &[&str] = &[
    "ALL",
    "ANALYSE",
    "ANALYZE",
    "AND",
    "ANY",
    "ARRAY",
    "AS",
    "ASC",
    "ASYMMETRIC",
    "AUTHORIZATION",
    "BETWEEN",
    "BIGINT",
    "BINARY",
    "BIT",
    "BOOLEAN",
    "BOTH",
    "CASE",
    "CAST",
    "CHAR",
    "CHARACTER",
    "CHECK",
    "COALESCE",
    "COLLATE",
    "COLLATION",
    "COLUMN",
    "CONCURRENTLY",
    "CONSTRAINT",
    "CREATE",
    "CROSS",
    "CURRENT_CATALOG",
    "CURRENT_DATE",
    "CURRENT_ROLE",
    "CURRENT_SCHEMA",
    "CURRENT_TIME",
    "CURRENT_TIMESTAMP",
    "CURRENT_USER",
    "DEC",
    "DECIMAL",
    "DEFAULT",
    "DEFERRABLE",
    "DESC",
    "DISTINCT",
    "DO",
    "ELSE",
    "END",
    "EXCEPT",
    "EXISTS",
    "EXTRACT",
    "FALSE",
    "FETCH",
    "FLOAT",
    "FOR",
    "FOREIGN",
    "FREEZE",
    "FROM",
    "FULL",
    "GRANT",
    "GREATEST",
    "GROUP",
    "GROUPING",
    "HAVING",
    "ILIKE",
    "IN",
    "INITIALLY",
    "INNER",
    "INOUT",
    "INT",
    "INTEGER",
    "INTERSECT",
    "INTERVAL",
    "INTO",
    "IS",
    "ISNULL",
    "JOIN",
    "JSON",
    "JSON_ARRAY",
    "JSON_ARRAYAGG",
    "JSON_EXISTS",
    "JSON_OBJECT",
    "JSON_OBJECTAGG",
    "JSON_QUERY",
    "JSON_SCALAR",
    "JSON_SERIALIZE",
    "JSON_TABLE",
    "JSON_VALUE",
    "LATERAL",
    "LEADING",
    "LEAST",
    "LEFT",
    "LIKE",
    "LIMIT",
    "LOCALTIME",
    "LOCALTIMESTAMP",
    "MERGE_ACTION",
    "NATIONAL",
    "NATURAL",
    "NCHAR",
    "NONE",
    "NORMALIZE",
    "NOT",
    "NOTNULL",
    "NULL",
    "NULLIF",
    "NUMERIC",
    "OFFSET",
    "ON",
    "ONLY",
    "OR",
    "ORDER",
    "OUT",
    "OUTER",
    "OVERLAPS",
    "OVERLAY",
    "PLACING",
    "POSITION",
    "PRECISION",
    "PRIMARY",
    "REAL",
    "REFERENCES",
    "RETURNING",
    "RIGHT",
    "ROW",
    "SELECT",
    "SESSION_USER",
    "SETOF",
    "SIMILAR",
    "SMALLINT",
    "SOME",
    "SUBSTRING",
    "SYMMETRIC",
    "SYSTEM_USER",
    "TABLE",
    "TABLESAMPLE",
    "THEN",
    "TIME",
    "TIMESTAMP",
    "TO",
    "TRAILING",
    "TREAT",
    "TRIM",
    "TRUE",
    "UNION",
    "UNIQUE",
    "USER",
    "USING",
    "VALUES",
    "VARCHAR",
    "VARIADIC",
    "VERBOSE",
    "WHEN",
    "WHERE",
    "WINDOW",
    "WITH",
    "XMLATTRIBUTES",
    "XMLCONCAT",
    "XMLELEMENT",
    "XMLEXISTS",
    "XMLFOREST",
    "XMLNAMESPACES",
    "XMLPARSE",
    "XMLPI",
    "XMLROOT",
    "XMLSERIALIZE",
    "XMLTABLE",
];

fn eval_binary(
    left: &Db9Expr,
    op: Db9BinaryOp,
    right: &Db9Expr,
    table: &Db9TableInfo,
    row: &StoredRow,
) -> Result<StoredValue> {
    if let Some(value) = db9_bool_fold_short_circuit_value(left, op, right, table, row)? {
        return Ok(value);
    }

    let left = eval_expr(left, table, row)?;
    match op {
        Db9BinaryOp::Db9BinaryOpAnd => {
            let left_bool = left.as_sql_bool()?;
            if matches!(left_bool, Some(false)) {
                return Ok(StoredValue::Boolean(false));
            }
            let right = eval_expr(right, table, row)?;
            return Ok(sql_bool(sql_and(left_bool, right.as_sql_bool()?)));
        }
        Db9BinaryOp::Db9BinaryOpOr => {
            let left_bool = left.as_sql_bool()?;
            if matches!(left_bool, Some(true)) {
                return Ok(StoredValue::Boolean(true));
            }
            let right = eval_expr(right, table, row)?;
            return Ok(sql_bool(sql_or(left_bool, right.as_sql_bool()?)));
        }
        _ => {}
    }

    let right = eval_expr(right, table, row)?;

    let result = match op {
        Db9BinaryOp::Db9BinaryOpEq => sql_bool(values_equal(&left, &right)?),
        Db9BinaryOp::Db9BinaryOpNe => sql_bool(values_equal(&left, &right)?.map(|value| !value)),
        Db9BinaryOp::Db9BinaryOpLt => {
            sql_bool(compare_values(&left, &right)?.map(|ord| ord == Ordering::Less))
        }
        Db9BinaryOp::Db9BinaryOpLe => sql_bool(
            compare_values(&left, &right)?
                .map(|ord| matches!(ord, Ordering::Less | Ordering::Equal)),
        ),
        Db9BinaryOp::Db9BinaryOpGt => {
            sql_bool(compare_values(&left, &right)?.map(|ord| ord == Ordering::Greater))
        }
        Db9BinaryOp::Db9BinaryOpGe => sql_bool(
            compare_values(&left, &right)?
                .map(|ord| matches!(ord, Ordering::Greater | Ordering::Equal)),
        ),
        Db9BinaryOp::Db9BinaryOpAnd | Db9BinaryOp::Db9BinaryOpOr => unreachable!(),
        Db9BinaryOp::Db9BinaryOpUnspecified => {
            return Err(Error::Other(
                "DB9 binary expression is missing operator".to_owned(),
            ));
        }
    };

    Ok(result)
}

fn sql_bool(value: Option<bool>) -> StoredValue {
    match value {
        Some(value) => StoredValue::Boolean(value),
        None => StoredValue::Null,
    }
}

fn sql_and(left: Option<bool>, right: Option<bool>) -> Option<bool> {
    match (left, right) {
        (Some(false), _) | (_, Some(false)) => Some(false),
        (Some(true), Some(true)) => Some(true),
        _ => None,
    }
}

fn sql_or(left: Option<bool>, right: Option<bool>) -> Option<bool> {
    match (left, right) {
        (Some(true), _) | (_, Some(true)) => Some(true),
        (Some(false), Some(false)) => Some(false),
        _ => None,
    }
}

fn db9_expr_is_fold_candidate(expr: &Db9Expr) -> bool {
    match expr.expr.as_ref() {
        Some(Db9Expr_oneof_expr::Constant(_)) => true,
        Some(Db9Expr_oneof_expr::ColumnRef(_)) | None => false,
        Some(Db9Expr_oneof_expr::Binary(binary)) => {
            db9_expr_is_fold_candidate(binary.get_left())
                && db9_expr_is_fold_candidate(binary.get_right())
        }
        Some(Db9Expr_oneof_expr::Unary(unary)) => db9_expr_is_fold_candidate(unary.get_operand()),
        Some(Db9Expr_oneof_expr::IsNull(is_null)) => db9_expr_is_fold_candidate(is_null.get_expr()),
        Some(Db9Expr_oneof_expr::Cast(cast)) => db9_expr_is_fold_candidate(cast.get_expr()),
        Some(Db9Expr_oneof_expr::FuncCall(func_call)) => {
            func_call.get_args().iter().all(db9_expr_is_fold_candidate)
        }
    }
}

fn db9_precheck_fold_candidates(
    expr: &Db9Expr,
    table: &Db9TableInfo,
    row: &StoredRow,
) -> Result<()> {
    if db9_expr_is_fold_candidate(expr) {
        eval_expr(expr, table, row)?;
        return Ok(());
    }

    match expr.expr.as_ref() {
        Some(Db9Expr_oneof_expr::Binary(binary))
            if matches!(
                binary.get_op(),
                Db9BinaryOp::Db9BinaryOpAnd | Db9BinaryOp::Db9BinaryOpOr
            ) =>
        {
            let _ = db9_bool_fold_short_circuit_value(
                binary.get_left(),
                binary.get_op(),
                binary.get_right(),
                table,
                row,
            )?;
            Ok(())
        }
        Some(Db9Expr_oneof_expr::Binary(binary)) => {
            db9_precheck_fold_candidates(binary.get_left(), table, row)?;
            db9_precheck_fold_candidates(binary.get_right(), table, row)
        }
        Some(Db9Expr_oneof_expr::Unary(unary)) => {
            db9_precheck_fold_candidates(unary.get_operand(), table, row)
        }
        Some(Db9Expr_oneof_expr::IsNull(is_null)) => {
            db9_precheck_fold_candidates(is_null.get_expr(), table, row)
        }
        Some(Db9Expr_oneof_expr::Cast(cast)) => {
            db9_precheck_fold_candidates(cast.get_expr(), table, row)
        }
        Some(Db9Expr_oneof_expr::FuncCall(func_call)) => {
            if func_call
                .get_function_name()
                .eq_ignore_ascii_case("coalesce")
            {
                db9_precheck_coalesce_fold_candidates(func_call.get_args(), table, row)
            } else {
                for arg in func_call.get_args() {
                    db9_precheck_fold_candidates(arg, table, row)?;
                }
                Ok(())
            }
        }
        Some(Db9Expr_oneof_expr::Constant(_)) | Some(Db9Expr_oneof_expr::ColumnRef(_)) | None => {
            Ok(())
        }
    }
}

fn db9_precheck_coalesce_fold_candidates(
    args: &[Db9Expr],
    table: &Db9TableInfo,
    row: &StoredRow,
) -> Result<()> {
    for arg in args {
        if db9_expr_is_fold_candidate(arg) {
            let value = eval_expr(arg, table, row)?;
            if !value.is_null() {
                break;
            }
        } else {
            db9_precheck_fold_candidates(arg, table, row)?;
        }
    }
    Ok(())
}

fn db9_bool_fold_short_circuit_value(
    left: &Db9Expr,
    op: Db9BinaryOp,
    right: &Db9Expr,
    table: &Db9TableInfo,
    row: &StoredRow,
) -> Result<Option<StoredValue>> {
    if !matches!(op, Db9BinaryOp::Db9BinaryOpAnd | Db9BinaryOp::Db9BinaryOpOr) {
        return Ok(None);
    }
    if let Some(value) = db9_bool_fold_arg(left, op, table, row)? {
        return Ok(Some(value));
    }
    db9_bool_fold_arg(right, op, table, row)
}

fn db9_bool_fold_arg(
    expr: &Db9Expr,
    op: Db9BinaryOp,
    table: &Db9TableInfo,
    row: &StoredRow,
) -> Result<Option<StoredValue>> {
    if let Some(Db9Expr_oneof_expr::Binary(binary)) = expr.expr.as_ref() {
        if binary.get_op() == op {
            return db9_bool_fold_short_circuit_value(
                binary.get_left(),
                op,
                binary.get_right(),
                table,
                row,
            );
        }
    }

    if db9_expr_is_fold_candidate(expr) {
        let value = eval_expr(expr, table, row)?;
        let value_bool = value.as_sql_bool()?;
        let determines = matches!(
            (op, value_bool),
            (Db9BinaryOp::Db9BinaryOpAnd, Some(false)) | (Db9BinaryOp::Db9BinaryOpOr, Some(true))
        );
        return Ok(determines.then_some(value));
    }

    db9_precheck_fold_candidates(expr, table, row)?;
    Ok(None)
}

fn values_equal(left: &StoredValue, right: &StoredValue) -> Result<Option<bool>> {
    if left.is_null() || right.is_null() {
        return Ok(None);
    }

    let value = match (left, right) {
        (StoredValue::Boolean(left), StoredValue::Boolean(right)) => left == right,
        (StoredValue::Int32(left), StoredValue::Int32(right)) => left == right,
        (StoredValue::Int32(left), StoredValue::Int64(right)) => i64::from(*left) == *right,
        (StoredValue::Int64(left), StoredValue::Int32(right)) => *left == i64::from(*right),
        (StoredValue::Int64(left), StoredValue::Int64(right)) => left == right,
        (StoredValue::Int32(left), StoredValue::Float64(right)) => {
            int_float_equal(i64::from(*left), *right)?
        }
        (StoredValue::Float64(left), StoredValue::Int32(right)) => {
            int_float_equal(i64::from(*right), *left)?
        }
        (StoredValue::Int64(left), StoredValue::Float64(right)) => int_float_equal(*left, *right)?,
        (StoredValue::Float64(left), StoredValue::Int64(right)) => int_float_equal(*right, *left)?,
        (StoredValue::Float64(left), StoredValue::Float64(right)) => {
            compare_float64_pg(*left, *right) == Ordering::Equal
        }
        (StoredValue::Text(left), StoredValue::Text(right)) => left == right,
        (StoredValue::Bytes(left), StoredValue::Bytes(right)) => left == right,
        (StoredValue::Timestamp(left), StoredValue::Timestamp(right)) => left == right,
        (StoredValue::Time(left), StoredValue::Time(right)) => left == right,
        (StoredValue::Date(left), StoredValue::Date(right)) => left == right,
        (StoredValue::Uuid(left), StoredValue::Uuid(right)) => left == right,
        (StoredValue::Json(left), StoredValue::Json(right)) => left == right,
        (StoredValue::Jsonb(left), StoredValue::Jsonb(right)) => jsonb_values_equal(left, right)?,
        (StoredValue::Numeric(left), StoredValue::Numeric(right)) => {
            compare_stored_decimals(left, right) == Ordering::Equal
        }
        (StoredValue::Array(left), StoredValue::Array(right)) => array_values_equal(left, right)?,
        _ => {
            return Err(Error::Other(format!(
                "DB9 cannot compare {} with {}",
                left.kind_name(),
                right.kind_name()
            )));
        }
    };

    Ok(Some(value))
}

fn compare_values(left: &StoredValue, right: &StoredValue) -> Result<Option<Ordering>> {
    if left.is_null() || right.is_null() {
        return Ok(None);
    }

    let ordering = match (left, right) {
        (StoredValue::Boolean(left), StoredValue::Boolean(right)) => left.cmp(right),
        (StoredValue::Int32(left), StoredValue::Int32(right)) => left.cmp(right),
        (StoredValue::Int32(left), StoredValue::Int64(right)) => i64::from(*left).cmp(right),
        (StoredValue::Int64(left), StoredValue::Int32(right)) => left.cmp(&i64::from(*right)),
        (StoredValue::Int64(left), StoredValue::Int64(right)) => left.cmp(right),
        (StoredValue::Int32(left), StoredValue::Float64(right)) => {
            compare_int64_and_float64(i64::from(*left), *right)?
        }
        (StoredValue::Float64(left), StoredValue::Int32(right)) => {
            compare_int64_and_float64(i64::from(*right), *left)?.reverse()
        }
        (StoredValue::Int64(left), StoredValue::Float64(right)) => {
            compare_int64_and_float64(*left, *right)?
        }
        (StoredValue::Float64(left), StoredValue::Int64(right)) => {
            compare_int64_and_float64(*right, *left)?.reverse()
        }
        (StoredValue::Float64(left), StoredValue::Float64(right)) => {
            compare_float64_pg(*left, *right)
        }
        (StoredValue::Text(left), StoredValue::Text(right)) => left.cmp(right),
        (StoredValue::Bytes(left), StoredValue::Bytes(right)) => left.cmp(right),
        (StoredValue::Timestamp(left), StoredValue::Timestamp(right)) => left.cmp(right),
        (StoredValue::Time(left), StoredValue::Time(right)) => left.cmp(right),
        (StoredValue::Date(left), StoredValue::Date(right)) => left.cmp(right),
        (StoredValue::Uuid(left), StoredValue::Uuid(right)) => left.cmp(right),
        (StoredValue::Numeric(left), StoredValue::Numeric(right)) => {
            compare_stored_decimals(left, right)
        }
        (StoredValue::Array(left), StoredValue::Array(right)) => {
            let min_len = left.len().min(right.len());
            let mut ordering = Ordering::Equal;
            for idx in 0..min_len {
                ordering = compare_array_elements(&left[idx], &right[idx])?;
                if ordering != Ordering::Equal {
                    break;
                }
            }
            if ordering == Ordering::Equal {
                left.len().cmp(&right.len())
            } else {
                ordering
            }
        }
        _ => {
            return Err(Error::Other(format!(
                "DB9 cannot order-compare {} with {}",
                left.kind_name(),
                right.kind_name()
            )));
        }
    };

    Ok(Some(ordering))
}

fn int_float_equal(left: i64, right: f64) -> Result<bool> {
    if right.is_nan() {
        return Ok(false);
    }
    Ok(compare_int64_and_float64(left, right)? == Ordering::Equal)
}

fn compare_float64_pg(left: f64, right: f64) -> Ordering {
    match (left.is_nan(), right.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        (false, false) => left
            .partial_cmp(&right)
            .expect("non-NaN floats must be comparable"),
    }
}

fn compare_int64_and_float64(left: i64, right: f64) -> Result<Ordering> {
    if right.is_nan() {
        return Ok(Ordering::Less);
    }
    if right.is_infinite() {
        return Ok(if right.is_sign_positive() {
            Ordering::Less
        } else {
            Ordering::Greater
        });
    }
    if right == 0.0 {
        return Ok(left.cmp(&0));
    }

    let left_is_negative = left < 0;
    let right_is_negative = right.is_sign_negative();
    if left_is_negative != right_is_negative {
        return Ok(if left_is_negative {
            Ordering::Less
        } else {
            Ordering::Greater
        });
    }

    let magnitude_ordering = compare_uint64_and_positive_float64(left.unsigned_abs(), right.abs());
    Ok(if left_is_negative {
        magnitude_ordering.reverse()
    } else {
        magnitude_ordering
    })
}

fn compare_uint64_and_positive_float64(left: u64, right: f64) -> Ordering {
    let bits = right.to_bits();
    let exponent_bits = ((bits >> 52) & 0x7ff) as i32;
    let mantissa = bits & ((1_u64 << 52) - 1);
    let (significand, exponent) = if exponent_bits == 0 {
        (mantissa, 1 - 1023 - 52)
    } else {
        ((1_u64 << 52) | mantissa, exponent_bits - 1023 - 52)
    };

    if exponent >= 0 {
        if exponent > 11 {
            return Ordering::Less;
        }
        let right_int = (significand as u128) << exponent as u32;
        return (left as u128).cmp(&right_int);
    }

    let shift = (-exponent) as u32;
    if shift > 63 {
        return if left == 0 {
            Ordering::Less
        } else {
            Ordering::Greater
        };
    }

    ((left as u128) << shift).cmp(&(significand as u128))
}

fn decode_wire_value(value: &Db9Value, expected_type: &Db9Type) -> Result<StoredValue> {
    if value.has_null_value() || value.kind.is_none() {
        return Ok(StoredValue::Null);
    }
    if value.has_bool_value() {
        return Ok(StoredValue::Boolean(value.get_bool_value()));
    }
    if value.has_int32_value() {
        return Ok(match expected_type.get_kind() {
            Db9TypeKind::Db9TypeKindDate => StoredValue::Date(value.get_int32_value()),
            _ => StoredValue::Int32(value.get_int32_value()),
        });
    }
    if value.has_int64_value() {
        return Ok(match expected_type.get_kind() {
            Db9TypeKind::Db9TypeKindTimestamp | Db9TypeKind::Db9TypeKindTimestamptz => {
                StoredValue::Timestamp(value.get_int64_value())
            }
            Db9TypeKind::Db9TypeKindTime => StoredValue::Time(value.get_int64_value()),
            _ => StoredValue::Int64(value.get_int64_value()),
        });
    }
    if value.has_float64_value() {
        return Ok(StoredValue::Float64(value.get_float64_value()));
    }
    if value.has_text_value() {
        return decode_text_wire_value(value.get_text_value(), expected_type);
    }
    if value.has_bytes_value() {
        return match expected_type.get_kind() {
            Db9TypeKind::Db9TypeKindUuid => {
                let raw = value.get_bytes_value();
                let bytes: [u8; 16] = raw.try_into().map_err(|_| {
                    Error::Other(format!("invalid DB9 uuid payload length {}", raw.len()))
                })?;
                Ok(StoredValue::Uuid(bytes))
            }
            Db9TypeKind::Db9TypeKindJsonb => Ok(StoredValue::Jsonb(decode_jsonb_wire_bytes(
                value.get_bytes_value(),
            )?)),
            _ => Ok(StoredValue::Bytes(value.get_bytes_value().to_vec())),
        };
    }
    if value.has_timestamp_value() {
        return Ok(StoredValue::Timestamp(value.get_timestamp_value()));
    }
    if value.has_timestamptz_value() {
        return Ok(StoredValue::Timestamp(value.get_timestamptz_value()));
    }
    if value.has_interval_value() {
        let interval = value.get_interval_value();
        return Ok(StoredValue::Interval(StoredIntervalValue {
            months: interval.get_months(),
            millis: interval.get_millis(),
        }));
    }
    Err(Error::Other(
        "DB9 constant contains an unsupported wire value".to_owned(),
    ))
}

fn timestamp_millis_to_date_days(ts_millis: i64) -> Result<i32> {
    if ts_millis == i64::MAX {
        return Ok(DATE_POS_INFINITY_DAYS);
    }
    if ts_millis == i64::MIN {
        return Ok(DATE_NEG_INFINITY_DAYS);
    }

    let dt = Utc
        .timestamp_millis_opt(ts_millis)
        .single()
        .ok_or_else(|| Error::Other("invalid DB9 timestamp value".to_owned()))?;
    naive_date_to_days(dt.date_naive())
}

fn parse_date_days(value: &str) -> Result<i32> {
    let trimmed = value.trim();
    if trimmed.eq_ignore_ascii_case("infinity") {
        return Ok(DATE_POS_INFINITY_DAYS);
    }
    if trimmed.eq_ignore_ascii_case("-infinity") {
        return Ok(DATE_NEG_INFINITY_DAYS);
    }

    let date = chrono::NaiveDate::parse_from_str(trimmed, "%Y-%m-%d")
        .map_err(|_| Error::Other(format!("invalid DB9 date literal '{value}'")))?;
    naive_date_to_days(date)
}

fn date_days_to_timestamp_millis(days: i32) -> Result<i64> {
    if days == DATE_POS_INFINITY_DAYS {
        return Ok(i64::MAX);
    }
    if days == DATE_NEG_INFINITY_DAYS {
        return Ok(i64::MIN);
    }

    let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1)
        .ok_or_else(|| Error::Other("failed to construct DB9 date epoch".to_owned()))?;
    let date = epoch
        .checked_add_signed(chrono::Duration::days(i64::from(days)))
        .ok_or_else(|| Error::Other("DB9 date is out of supported range".to_owned()))?;
    Ok(Utc
        .from_utc_datetime(
            &date
                .and_hms_opt(0, 0, 0)
                .ok_or_else(|| Error::Other("failed to construct DB9 datetime".to_owned()))?,
        )
        .timestamp_millis())
}

fn naive_date_to_days(date: chrono::NaiveDate) -> Result<i32> {
    let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1)
        .ok_or_else(|| Error::Other("failed to construct DB9 date epoch".to_owned()))?;
    let days = date.signed_duration_since(epoch).num_days();
    i32::try_from(days).map_err(|_| Error::Other("DB9 date is out of supported range".to_owned()))
}

fn db9_length_delimited_field_size(payload_size: u32) -> u64 {
    1 + protobuf::rt::compute_raw_varint32_size(payload_size) as u64 + payload_size as u64
}

#[derive(Default)]
struct Db9ResponseSizeTracker {
    rows_size: u64,
    warnings_size: u64,
}

impl Db9ResponseSizeTracker {
    fn with_response_metadata(response: &Db9SelectResponse) -> Self {
        let mut tracker = Self {
            rows_size: 0,
            warnings_size: 0,
        };
        for warning in response.get_warnings() {
            tracker.add_warning(warning);
        }
        tracker
    }

    fn add_row(&mut self, row: &Db9Row) {
        self.rows_size = self
            .rows_size
            .saturating_add(db9_length_delimited_field_size(row.compute_size()));
    }

    fn add_warning(&mut self, warning: &str) {
        self.warnings_size = self
            .warnings_size
            .saturating_add(db9_length_delimited_field_size(warning.len() as u32));
    }

    fn total_size(&self, response: &Db9SelectResponse) -> u64 {
        self.rows_size
            .saturating_add(db9_stats_field_size(response.get_stats()))
            .saturating_add(self.warnings_size)
    }
}

fn db9_stats_field_size(stats: &kvproto::db9_coprocessor::Db9ExecStats) -> u64 {
    let stats_size = stats.compute_size();
    if stats_size == 0 {
        0
    } else {
        db9_length_delimited_field_size(stats_size)
    }
}

fn ensure_db9_response_size_within_limit(response_size: u64, max_resp_size: u64) -> Result<()> {
    if response_size > max_resp_size {
        return Err(Error::Other(format!(
            "DB9 response size {} exceeds coprocessor max_resp_size {}",
            response_size, max_resp_size,
        )));
    }
    Ok(())
}

#[async_trait]
impl<S: Snapshot, A> RequestHandler for Db9DagHandler<S, A>
where
    A: RegionStorageAccessor<Storage = CloudStore<S>> + Send + Sync,
{
    async fn handle_request(&mut self) -> Result<MemoryTraceGuard<Response>> {
        let begin = Instant::now();
        let mut sample = self.quota_limiter.new_sample(true);
        let (cpu_time, result) = sample.observe_cpu_async(self.handle_request_inner()).await;
        sample.add_cpu_time(cpu_time);
        if self.exec_stats.read_bytes > 0 {
            sample.add_read_bytes(self.exec_stats.read_bytes);
        }
        let quota_delay = self.quota_limiter.consume_sample(sample, true).await;
        if !quota_delay.is_zero() {
            NON_TXN_COMMAND_THROTTLE_TIME_COUNTER_VEC_STATIC
                .get(ThrottleType::dag)
                .inc_by(quota_delay.as_micros() as u64);
        }
        self.exec_stats.process_nanos = begin.elapsed().as_nanos().min(u64::MAX as u128) as u64;

        result
    }

    async fn handle_streaming_request(&mut self) -> Result<(Option<Response>, bool)> {
        self.handle_streaming_request_inner().await
    }

    fn collect_scan_statistics(&mut self, dest: &mut Statistics) {
        if let Some(row_fetch_store) = &mut self.row_fetch_store {
            dest.add(&row_fetch_store.incremental_get_take_statistics());
        }
        if let Some(scanner) = &mut self.scanner {
            scanner.collect_storage_stats(dest);
        }
    }

    fn collect_scan_summary(&mut self, dest: &mut ExecSummary) {
        self.exec_stats.collect_scan_summary(dest);
    }

    fn collect_executor_inputs(&self, dest: &mut kvrpcpb::ExecutorInputs) {
        self.exec_stats.collect_executor_inputs(
            self.uses_index_row_fetch(),
            self.req.has_selection(),
            dest,
        );
    }

    fn collect_executor_iterations(&self) -> u64 {
        self.exec_stats
            .executor_iterations(self.uses_index_row_fetch(), self.req.has_selection())
    }
}

impl<S: Snapshot, A> Db9DagHandler<S, A>
where
    A: RegionStorageAccessor<Storage = CloudStore<S>>,
{
    async fn handle_request_inner(&mut self) -> Result<MemoryTraceGuard<Response>> {
        self.validate_request()?;
        if self.req.has_aggregate() {
            return self.handle_partial_aggregate_request().await;
        }
        let limit = self.limit()?;
        let mut out = Db9SelectResponse::default();
        let mut response_size_tracker = Db9ResponseSizeTracker::with_response_metadata(&out);
        let uses_index_row_fetch = self.uses_index_row_fetch();

        if matches!(limit, Some(0)) {
            let data = out
                .write_to_bytes()
                .map_err(|err| Error::Other(format!("failed to encode DB9 response: {err}")))?;
            let mut resp = Response::default();
            resp.set_data(data);
            self.apply_exec_stats(&out);
            return Ok(resp.into());
        }

        while limit.is_none_or(|limit| out.get_rows().len() < limit) {
            let next = {
                let scanner = self.scanner()?;
                scanner.next().await.map_err(Error::from)
            };
            let Some(kv) = next? else {
                break;
            };
            let kv_bytes = kv.key().len().saturating_add(kv.value().len());
            let mut batch_bytes = kv_bytes;
            self.exec_stats.read_bytes = self.exec_stats.read_bytes.saturating_add(kv_bytes);

            if !scan_key_matches_prefix(&self.scan_prefix, kv.key()) {
                apply_scan_limiter(self.scan_limiter.clone(), batch_bytes).await?;
                continue;
            }

            {
                let stats = out.mut_stats();
                stats.set_scanned_keys(stats.get_scanned_keys() + 1);
            }

            let row_bytes = if uses_index_row_fetch {
                let row_fetch = self.fetch_row_for_index_entry(kv.key(), kv.value()).await;
                let row_bytes = row_fetch?;
                let stats = out.mut_stats();
                stats.set_scanned_rows(stats.get_scanned_rows() + 1);
                batch_bytes = batch_bytes.saturating_add(row_bytes.len());
                self.exec_stats.read_bytes =
                    self.exec_stats.read_bytes.saturating_add(row_bytes.len());
                row_bytes
            } else {
                let stats = out.mut_stats();
                stats.set_scanned_rows(stats.get_scanned_rows() + 1);
                kv.value().to_vec()
            };

            let row = decode_stored_row(&row_bytes)?;
            {
                let stats = out.mut_stats();
                stats.set_decoded_rows(stats.get_decoded_rows() + 1);
            }
            self.apply_exec_stats(&out);

            if self.req.has_selection()
                && !row_matches_selection(self.req.get_selection(), self.req.get_table(), &row)?
            {
                apply_scan_limiter(self.scan_limiter.clone(), batch_bytes).await?;
                continue;
            }

            let projected_row = project_row(&self.req, &row)?;
            response_size_tracker.add_row(&projected_row);
            out.mut_rows().push(projected_row);
            let stats = out.mut_stats();
            stats.set_returned_rows(stats.get_returned_rows() + 1);
            self.apply_exec_stats(&out);
            apply_scan_limiter(self.scan_limiter.clone(), batch_bytes).await?;
            let response_size = response_size_tracker.total_size(&out);
            ensure_db9_response_size_within_limit(response_size, self.max_resp_size)?;
        }

        let data = out
            .write_to_bytes()
            .map_err(|err| Error::Other(format!("failed to encode DB9 response: {err}")))?;
        let mut resp = Response::default();
        resp.set_data(data);
        self.apply_exec_stats(&out);
        Ok(resp.into())
    }

    async fn handle_partial_aggregate_request(&mut self) -> Result<MemoryTraceGuard<Response>> {
        let aggregate_specs = self.req.get_aggregate().get_aggregates().to_vec();
        let group_key_exprs = self.req.get_aggregate().get_group_keys().to_vec();
        let mut states = if group_key_exprs.is_empty() {
            Some(
                aggregate_specs
                    .iter()
                    .map(PartialAggregateState::new)
                    .collect::<Result<Vec<_>>>()?,
            )
        } else {
            None
        };
        let mut groups: HashMap<Vec<u8>, PartialAggregateGroupState> = HashMap::new();
        let mut grouped_size_tracker = GroupedPartialAggregateSizeTracker::default();
        let mut out = Db9SelectResponse::default();
        let mut response_size_tracker = Db9ResponseSizeTracker::with_response_metadata(&out);
        let uses_index_row_fetch = self.uses_index_row_fetch();

        loop {
            let next = {
                let scanner = self.scanner()?;
                scanner.next().await.map_err(Error::from)
            };
            let Some(kv) = next? else {
                break;
            };
            let mut batch_bytes = kv.key().len().saturating_add(kv.value().len());
            self.exec_stats.read_bytes = self.exec_stats.read_bytes.saturating_add(batch_bytes);

            if !scan_key_matches_prefix(&self.scan_prefix, kv.key()) {
                apply_scan_limiter(self.scan_limiter.clone(), batch_bytes).await?;
                continue;
            }

            {
                let stats = out.mut_stats();
                stats.set_scanned_keys(stats.get_scanned_keys() + 1);
            }

            let row_bytes = if uses_index_row_fetch {
                let row_bytes = self.fetch_row_for_index_entry(kv.key(), kv.value()).await?;
                let stats = out.mut_stats();
                stats.set_scanned_rows(stats.get_scanned_rows() + 1);
                batch_bytes = batch_bytes.saturating_add(row_bytes.len());
                row_bytes
            } else {
                let stats = out.mut_stats();
                stats.set_scanned_rows(stats.get_scanned_rows() + 1);
                kv.value().to_vec()
            };
            self.exec_stats.read_bytes = self.exec_stats.read_bytes.saturating_add(
                batch_bytes.saturating_sub(kv.key().len().saturating_add(kv.value().len())),
            );

            let row = decode_stored_row(&row_bytes)?;
            {
                let stats = out.mut_stats();
                stats.set_decoded_rows(stats.get_decoded_rows() + 1);
            }
            self.apply_exec_stats(&out);

            if self.req.has_selection()
                && !row_matches_selection(self.req.get_selection(), self.req.get_table(), &row)?
            {
                apply_scan_limiter(self.scan_limiter.clone(), batch_bytes).await?;
                continue;
            }

            if let Some(states) = states.as_mut() {
                for (state, spec) in states.iter_mut().zip(aggregate_specs.iter()) {
                    state.update(spec, self.req.get_table(), &row)?;
                }
            } else {
                let group_values = group_key_exprs
                    .iter()
                    .map(|expr| eval_expr(expr, self.req.get_table(), &row))
                    .collect::<Result<Vec<_>>>()?;
                let group_key = encode_stored_group_key(&group_values)?;
                if !groups.contains_key(&group_key) {
                    let group_state =
                        PartialAggregateGroupState::new(&aggregate_specs, group_values.clone())?;
                    groups.insert(group_key.clone(), group_state);
                }
                let group_state = groups.get_mut(&group_key).ok_or_else(|| {
                    Error::Other("DB9 aggregate group state is missing".to_owned())
                })?;
                for (state, spec) in group_state.states.iter_mut().zip(aggregate_specs.iter()) {
                    state.update(spec, self.req.get_table(), &row)?;
                }
                grouped_size_tracker.refresh_group(&self.req, group_state)?;
            }
            apply_scan_limiter(self.scan_limiter.clone(), batch_bytes).await?;
            let response_size = grouped_size_tracker.total_size(&response_size_tracker, &out);
            ensure_db9_response_size_within_limit(response_size, self.max_resp_size)?;
        }

        if let Some(states) = states {
            let row = encode_partial_aggregate_row(&self.req, states)?;
            response_size_tracker.add_row(&row);
            out.mut_rows().push(row);
            let stats = out.mut_stats();
            stats.set_returned_rows(stats.get_returned_rows() + 1);
            self.apply_exec_stats(&out);
            let response_size = response_size_tracker.total_size(&out);
            ensure_db9_response_size_within_limit(response_size, self.max_resp_size)?;
        } else {
            for group_state in groups.into_values() {
                let row = encode_partial_aggregate_group_row(
                    &self.req,
                    &group_state.group_values,
                    group_state.states,
                )?;
                response_size_tracker.add_row(&row);
                out.mut_rows().push(row);
                let stats = out.mut_stats();
                stats.set_returned_rows(stats.get_returned_rows() + 1);
                self.apply_exec_stats(&out);
                let response_size = response_size_tracker.total_size(&out);
                ensure_db9_response_size_within_limit(response_size, self.max_resp_size)?;
            }
        }

        if out.get_rows().is_empty() {
            self.apply_exec_stats(&out);
        } else {
            let response_size = response_size_tracker.total_size(&out);
            ensure_db9_response_size_within_limit(response_size, self.max_resp_size)?;
        }

        let data = out
            .write_to_bytes()
            .map_err(|err| Error::Other(format!("failed to encode DB9 response: {err}")))?;
        let mut resp = Response::default();
        resp.set_data(data);
        self.apply_exec_stats(&out);
        Ok(resp.into())
    }

    async fn handle_streaming_request_inner(&mut self) -> Result<(Option<Response>, bool)> {
        Err(Error::Other(STREAMING_DB9_DAG_UNSUPPORTED.to_owned()))
    }
}
