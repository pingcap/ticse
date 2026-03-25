// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{cmp::Ordering, convert::TryFrom};

use api_version::ApiV1;
use async_trait::async_trait;
use kvproto::{
    coprocessor::Response,
    db9_coprocessor::{
        Db9BinaryOp, Db9DagRequest, Db9Expr, Db9Expr_oneof_expr, Db9Null, Db9Row, Db9ScanKind,
        Db9SelectResponse, Db9UnaryOp, Db9Value,
    },
};
use protobuf::Message;
use serde::Deserialize;
use tidb_query_common::storage::{
    scanner::{RangesScanner, RangesScannerOptions},
    Range,
};
use tikv_alloc::trace::MemoryTraceGuard;

use crate::{
    coprocessor::{dag::TikvStorage, Error, ReqContext, RequestHandler, Result},
    storage::{txn::CloudStore, Snapshot, Statistics},
};

/// DB9 only has a unary response payload today, so streaming callers must be
/// rejected explicitly instead of falling through to the trait's panic default.
pub(crate) const STREAMING_DB9_DAG_UNSUPPORTED: &str =
    "streaming DB9 DAG requests are not supported";

const DB9_CODEC_VERSION: u32 = 1;
#[cfg(test)]
const DB9_DATA_PREFIX: &[u8] = b"d_";
#[cfg(test)]
const DB9_TABLE_DATA_PREFIX: &[u8] = b"t_";
const INDEX_SCAN_NOT_IMPLEMENTED: &str = "DB9 index scan kinds are not implemented yet";
const TABLE_SCAN_REQUIRED: &str = "DB9 table scan kind is required for engine MVP";

#[derive(Debug, Clone, Deserialize)]
#[cfg_attr(test, derive(serde::Serialize))]
struct StoredRow {
    values: Vec<StoredValue>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[cfg_attr(test, derive(serde::Serialize))]
struct StoredIntervalValue {
    months: i32,
    millis: i64,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[cfg_attr(test, derive(serde::Serialize))]
struct StoredDecimal {
    lo: u32,
    mid: u32,
    hi: u32,
    negative: bool,
    scale: u32,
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

/// Minimal DB9 cop handler for the MVP table scan path.
pub struct Db9DagHandler<S: Snapshot> {
    req: Db9DagRequest,
    snap: Option<S>,
    req_ctx: ReqContext,
    scanner: Option<RangesScanner<TikvStorage<CloudStore<S>>, ApiV1>>,
}

impl<S: Snapshot> Db9DagHandler<S> {
    pub fn new(req: Db9DagRequest, snap: S, req_ctx: &ReqContext) -> Result<Self> {
        Ok(Self {
            req,
            snap: Some(snap),
            req_ctx: req_ctx.clone(),
            scanner: None,
        })
    }

    fn validate_request(&self) -> Result<()> {
        if self.req.get_codec_version() > DB9_CODEC_VERSION {
            return Err(Error::Other(format!(
                "unsupported DB9 codec_version {}",
                self.req.get_codec_version()
            )));
        }
        match self.req.get_scan().get_kind() {
            Db9ScanKind::Db9ScanKindTable => Ok(()),
            Db9ScanKind::Db9ScanKindIndex
            | Db9ScanKind::Db9ScanKindIndexRange
            | Db9ScanKind::Db9ScanKindIndexBoundedRange
            | Db9ScanKind::Db9ScanKindInList => {
                Err(Error::Other(INDEX_SCAN_NOT_IMPLEMENTED.to_owned()))
            }
            _ => Err(Error::Other(TABLE_SCAN_REQUIRED.to_owned())),
        }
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
                .snap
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
}

fn decode_stored_row(data: &[u8]) -> Result<StoredRow> {
    bincode::deserialize(data)
        .map_err(|err| Error::Other(format!("failed to decode DB9 row: {err}")))
}

fn encode_response_row(row: StoredRow) -> Result<Db9Row> {
    let mut out = Db9Row::default();
    for value in row.values {
        out.mut_values().push(encode_response_value(value)?);
    }
    Ok(out)
}

fn encode_projected_row(values: Vec<StoredValue>) -> Result<Db9Row> {
    let mut out = Db9Row::default();
    for value in values {
        out.mut_values().push(encode_response_value(value)?);
    }
    Ok(out)
}

fn encode_response_value(value: StoredValue) -> Result<Db9Value> {
    let mut out = Db9Value::default();
    match value {
        StoredValue::Null => out.set_null_value(Db9Null::default()),
        StoredValue::Boolean(value) => out.set_bool_value(value),
        StoredValue::Int32(value) => out.set_int32_value(value),
        StoredValue::Int64(value) => out.set_int64_value(value),
        StoredValue::Float64(value) => out.set_float64_value(value),
        StoredValue::Text(value) => out.set_text_value(value),
        StoredValue::Bytes(value) => out.set_bytes_value(value),
        StoredValue::Timestamp(_) => {
            return Err(Error::Other(
                "DB9 value type timestamp is not supported yet".to_owned(),
            ));
        }
        StoredValue::Interval(StoredIntervalValue { months, millis }) => {
            return Err(Error::Other(format!(
                "DB9 value type interval is not supported yet ({months} months, {millis} millis)"
            )));
        }
        StoredValue::Uuid(_) => {
            return Err(Error::Other(
                "DB9 value type uuid is not supported yet".to_owned(),
            ));
        }
        StoredValue::Array(values) => {
            return Err(Error::Other(format!(
                "DB9 value type array is not supported yet ({} elements)",
                values.len()
            )));
        }
        StoredValue::Vector(values) => {
            return Err(Error::Other(format!(
                "DB9 value type vector is not supported yet ({} elements)",
                values.len()
            )));
        }
        StoredValue::Json(_) => {
            return Err(Error::Other(
                "DB9 value type json is not supported yet".to_owned(),
            ));
        }
        StoredValue::Jsonb(_) => {
            return Err(Error::Other(
                "DB9 value type jsonb is not supported yet".to_owned(),
            ));
        }
        StoredValue::Time(_) => {
            return Err(Error::Other(
                "DB9 value type time is not supported yet".to_owned(),
            ));
        }
        StoredValue::Date(_) => {
            return Err(Error::Other(
                "DB9 value type date is not supported yet".to_owned(),
            ));
        }
        StoredValue::Numeric(StoredDecimal {
            lo,
            mid,
            hi,
            negative,
            scale,
        }) => {
            return Err(Error::Other(format!(
                "DB9 value type numeric is not supported yet (lo={lo}, mid={mid}, hi={hi}, negative={negative}, scale={scale})"
            )));
        }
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

#[cfg(test)]
fn encode_database_data_prefix(db_id: u64) -> Vec<u8> {
    let mut key = Vec::with_capacity(DB9_DATA_PREFIX.len() + 8 + 1);
    key.extend_from_slice(DB9_DATA_PREFIX);
    key.extend_from_slice(&db_id.to_be_bytes());
    key.push(b'_');
    key
}

#[cfg(test)]
pub(crate) fn test_encode_table_data_key(db_id: u64, table_id: u64, row_key: &[u8]) -> Vec<u8> {
    let mut key = encode_database_data_prefix(db_id);
    key.extend_from_slice(DB9_TABLE_DATA_PREFIX);
    key.extend_from_slice(&table_id.to_be_bytes());
    key.push(b'_');
    key.extend_from_slice(row_key);
    key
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

fn row_matches_selection(selection: &Db9Expr, row: &StoredRow) -> Result<bool> {
    match eval_expr(selection, row)?.as_sql_bool()? {
        Some(value) => Ok(value),
        None => Ok(false),
    }
}

fn project_row(request: &Db9DagRequest, row: &StoredRow) -> Result<Db9Row> {
    if request.get_projections().is_empty() {
        return encode_response_row(row.clone());
    }

    let values = request
        .get_projections()
        .iter()
        .map(|projection| eval_expr(projection.get_expr(), row))
        .collect::<Result<Vec<_>>>()?;
    encode_projected_row(values)
}

fn eval_expr(expr: &Db9Expr, row: &StoredRow) -> Result<StoredValue> {
    match expr.expr.as_ref() {
        Some(Db9Expr_oneof_expr::Constant(constant)) => decode_wire_value(constant.get_value()),
        Some(Db9Expr_oneof_expr::ColumnRef(column_ref)) => row
            .values
            .get(column_ref.get_column_index() as usize)
            .cloned()
            .ok_or_else(|| {
                Error::Other(format!(
                    "DB9 column index {} is out of bounds for row width {}",
                    column_ref.get_column_index(),
                    row.values.len()
                ))
            }),
        Some(Db9Expr_oneof_expr::Binary(binary)) => {
            eval_binary(binary.get_left(), binary.get_op(), binary.get_right(), row)
        }
        Some(Db9Expr_oneof_expr::Unary(unary)) => {
            let value = eval_expr(unary.get_operand(), row)?;
            match unary.get_op() {
                Db9UnaryOp::Db9UnaryOpNot => Ok(sql_bool(value.as_sql_bool()?.map(|value| !value))),
                Db9UnaryOp::Db9UnaryOpNeg => match value {
                    StoredValue::Int32(value) => Ok(StoredValue::Int32(value.saturating_neg())),
                    StoredValue::Int64(value) => Ok(StoredValue::Int64(value.saturating_neg())),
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
            let value = eval_expr(is_null.get_expr(), row)?;
            let is_null_value = value.is_null();
            Ok(StoredValue::Boolean(if is_null.get_negated() {
                !is_null_value
            } else {
                is_null_value
            }))
        }
        Some(Db9Expr_oneof_expr::Cast(_)) => Err(Error::Other(
            "DB9 cast pushdown is not implemented yet".to_owned(),
        )),
        Some(Db9Expr_oneof_expr::FuncCall(_)) => Err(Error::Other(
            "DB9 function pushdown is not implemented yet".to_owned(),
        )),
        None => Err(Error::Other("DB9 expression is missing payload".to_owned())),
    }
}

fn eval_binary(
    left: &Db9Expr,
    op: Db9BinaryOp,
    right: &Db9Expr,
    row: &StoredRow,
) -> Result<StoredValue> {
    let left = eval_expr(left, row)?;
    let right = eval_expr(right, row)?;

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
        Db9BinaryOp::Db9BinaryOpAnd => sql_bool(sql_and(left.as_sql_bool()?, right.as_sql_bool()?)),
        Db9BinaryOp::Db9BinaryOpOr => sql_bool(sql_or(left.as_sql_bool()?, right.as_sql_bool()?)),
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
        (StoredValue::Int32(left), StoredValue::Float64(right)) => (*left as f64) == *right,
        (StoredValue::Float64(left), StoredValue::Int32(right)) => *left == (*right as f64),
        (StoredValue::Int64(left), StoredValue::Float64(right)) => (*left as f64) == *right,
        (StoredValue::Float64(left), StoredValue::Int64(right)) => *left == (*right as f64),
        (StoredValue::Float64(left), StoredValue::Float64(right)) => left == right,
        (StoredValue::Text(left), StoredValue::Text(right)) => left == right,
        (StoredValue::Bytes(left), StoredValue::Bytes(right)) => left == right,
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
        (StoredValue::Int32(left), StoredValue::Float64(right)) => (*left as f64)
            .partial_cmp(right)
            .ok_or_else(|| Error::Other("DB9 float comparison failed".to_owned()))?,
        (StoredValue::Float64(left), StoredValue::Int32(right)) => left
            .partial_cmp(&(*right as f64))
            .ok_or_else(|| Error::Other("DB9 float comparison failed".to_owned()))?,
        (StoredValue::Int64(left), StoredValue::Float64(right)) => (*left as f64)
            .partial_cmp(right)
            .ok_or_else(|| Error::Other("DB9 float comparison failed".to_owned()))?,
        (StoredValue::Float64(left), StoredValue::Int64(right)) => left
            .partial_cmp(&(*right as f64))
            .ok_or_else(|| Error::Other("DB9 float comparison failed".to_owned()))?,
        (StoredValue::Float64(left), StoredValue::Float64(right)) => left
            .partial_cmp(right)
            .ok_or_else(|| Error::Other("DB9 float comparison failed".to_owned()))?,
        (StoredValue::Text(left), StoredValue::Text(right)) => left.cmp(right),
        (StoredValue::Bytes(left), StoredValue::Bytes(right)) => left.cmp(right),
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

fn decode_wire_value(value: &Db9Value) -> Result<StoredValue> {
    if value.has_null_value() || value.kind.is_none() {
        return Ok(StoredValue::Null);
    }
    if value.has_bool_value() {
        return Ok(StoredValue::Boolean(value.get_bool_value()));
    }
    if value.has_int32_value() {
        return Ok(StoredValue::Int32(value.get_int32_value()));
    }
    if value.has_int64_value() {
        return Ok(StoredValue::Int64(value.get_int64_value()));
    }
    if value.has_float64_value() {
        return Ok(StoredValue::Float64(value.get_float64_value()));
    }
    if value.has_text_value() {
        return Ok(StoredValue::Text(value.get_text_value().to_owned()));
    }
    if value.has_bytes_value() {
        return Ok(StoredValue::Bytes(value.get_bytes_value().to_vec()));
    }
    Err(Error::Other(
        "DB9 constant contains an unsupported wire value".to_owned(),
    ))
}

#[async_trait]
impl<S: Snapshot> RequestHandler for Db9DagHandler<S> {
    async fn handle_request(&mut self) -> Result<MemoryTraceGuard<Response>> {
        self.validate_request()?;

        let limit = self.limit()?;
        let mut out = Db9SelectResponse::default();

        if matches!(limit, Some(0)) {
            let data = box_try!(out.write_to_bytes());
            let mut resp = Response::default();
            resp.set_data(data);
            return Ok(resp.into());
        }

        while limit.map_or(true, |limit| out.get_rows().len() < limit) {
            let Some(kv) = self.scanner()?.next().await? else {
                break;
            };

            {
                let stats = out.mut_stats();
                stats.set_scanned_keys(stats.get_scanned_keys() + 1);
                stats.set_scanned_rows(stats.get_scanned_rows() + 1);
            }

            let row = decode_stored_row(kv.value())?;
            {
                let stats = out.mut_stats();
                stats.set_decoded_rows(stats.get_decoded_rows() + 1);
            }

            if self.req.has_selection() && !row_matches_selection(self.req.get_selection(), &row)? {
                continue;
            }

            out.mut_rows().push(project_row(&self.req, &row)?);
            let stats = out.mut_stats();
            stats.set_returned_rows(stats.get_returned_rows() + 1);
        }

        let data = box_try!(out.write_to_bytes());
        let mut resp = Response::default();
        resp.set_data(data);
        Ok(resp.into())
    }

    async fn handle_streaming_request(&mut self) -> Result<(Option<Response>, bool)> {
        Err(Error::Other(STREAMING_DB9_DAG_UNSUPPORTED.to_owned()))
    }

    fn collect_scan_statistics(&mut self, dest: &mut Statistics) {
        if let Some(scanner) = &mut self.scanner {
            scanner.collect_storage_stats(dest);
        }
    }
}
