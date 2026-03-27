// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{cmp::Ordering, convert::TryFrom};

use api_version::{ApiV1, ApiV2};
use async_trait::async_trait;
use chrono::{Datelike, TimeZone, Timelike, Utc};
use kvproto::{
    coprocessor::Response,
    db9_coprocessor::{
        Db9BinaryOp, Db9DagRequest, Db9Expr, Db9Expr_oneof_expr, Db9FuncCallExpr, Db9IndexInfo,
        Db9NamedExpr, Db9Null, Db9Row, Db9ScanKind, Db9SelectResponse, Db9TableInfo, Db9Type,
        Db9TypeKind, Db9UnaryOp, Db9Value,
    },
};
use protobuf::Message;
use serde::Deserialize;
use tidb_query_common::storage::{
    Range,
    scanner::{RangesScanner, RangesScannerOptions},
};
use tikv_alloc::trace::MemoryTraceGuard;
use txn_types::Key;

use crate::{
    coprocessor::{
        Error, ReqContext, RequestHandler, Result,
        dag::TikvStorage,
        metrics::{
            DB9_COP_EVAL_ERRORS, DB9_COP_REQUESTS, DB9_COP_ROWS_RETURNED, DB9_COP_ROWS_SCANNED,
        },
    },
    storage::{Snapshot, Statistics, Store, txn::CloudStore},
};

/// DB9 only has a unary response payload today, so streaming callers must be
/// rejected explicitly instead of falling through to the trait's panic default.
pub(crate) const STREAMING_DB9_DAG_UNSUPPORTED: &str =
    "streaming DB9 DAG requests are not supported";

const DB9_CODEC_VERSION: u32 = 1;
const DB9_DATA_PREFIX: &[u8] = b"d_";
const DB9_TABLE_DATA_PREFIX: &[u8] = b"t_";
const DB9_TABLE_INDEX_PREFIX: &[u8] = b"i_";
const INDEX_ENTRY_PK_SENTINEL: &[u8] = &[0x01];
const INDEX_SCAN_ROW_FETCH_REQUIRED: &str = "DB9 index scan requires row fetch for the engine MVP";
const TABLE_SCAN_REQUIRED: &str = "DB9 table scan kind is required for engine MVP";
const DB9_REQ_LABEL_SELECT: &str = "db9_select";
const DB9_REQ_LABEL_INDEX: &str = "db9_index";
const DB9_REQ_LABEL_UNKNOWN: &str = "db9_unknown";
const DB9_REQ_STATUS_OK: &str = "ok";
const DB9_REQ_STATUS_ERROR: &str = "error";

#[derive(Debug, Clone, Copy)]
struct Db9MetricContext {
    req_label: &'static str,
    db_id: u64,
    table_id: u64,
    index_id: u64,
    scan_kind: Db9ScanKind,
}

impl Db9MetricContext {
    fn from_request(request: &Db9DagRequest) -> Self {
        Self {
            req_label: db9_metric_req_label(request.get_scan().get_kind()),
            db_id: request.get_db_id(),
            table_id: request.get_table().get_table_id(),
            index_id: request.get_scan().get_index_id(),
            scan_kind: request.get_scan().get_kind(),
        }
    }

    fn unknown() -> Self {
        Self {
            req_label: DB9_REQ_LABEL_UNKNOWN,
            db_id: 0,
            table_id: 0,
            index_id: 0,
            scan_kind: Db9ScanKind::Db9ScanKindUnspecified,
        }
    }
}

fn db9_metric_req_label(scan_kind: Db9ScanKind) -> &'static str {
    if matches!(
        scan_kind,
        Db9ScanKind::Db9ScanKindIndex
            | Db9ScanKind::Db9ScanKindIndexRange
            | Db9ScanKind::Db9ScanKindIndexBoundedRange
            | Db9ScanKind::Db9ScanKindInList
    ) {
        DB9_REQ_LABEL_INDEX
    } else {
        DB9_REQ_LABEL_SELECT
    }
}

fn observe_db9_request_result(metric_ctx: &Db9MetricContext, status: &str) {
    DB9_COP_REQUESTS
        .with_label_values(&[metric_ctx.req_label, status])
        .inc();
}

fn observe_db9_row_totals(metric_ctx: &Db9MetricContext, scanned_rows: u64, returned_rows: u64) {
    if scanned_rows > 0 {
        DB9_COP_ROWS_SCANNED
            .with_label_values(&[metric_ctx.req_label])
            .inc_by(scanned_rows);
    }
    if returned_rows > 0 {
        DB9_COP_ROWS_RETURNED
            .with_label_values(&[metric_ctx.req_label])
            .inc_by(returned_rows);
    }
}

fn observe_db9_eval_error(metric_ctx: &Db9MetricContext, stage: &str, err: &Error) {
    if !matches!(err, Error::Other(_)) {
        return;
    }

    DB9_COP_EVAL_ERRORS
        .with_label_values(&[metric_ctx.req_label, stage])
        .inc();
    warn!(
        "DB9 cop request failed";
        "req" => metric_ctx.req_label,
        "stage" => stage,
        "db_id" => metric_ctx.db_id,
        "table_id" => metric_ctx.table_id,
        "index_id" => metric_ctx.index_id,
        "scan_kind" => ?metric_ctx.scan_kind,
        "error" => %err,
    );
}

fn record_db9_eval_error<T>(
    metric_ctx: &Db9MetricContext,
    stage: &str,
    result: Result<T>,
) -> Result<T> {
    result.map_err(|err| {
        observe_db9_eval_error(metric_ctx, stage, &err);
        err
    })
}

pub(crate) fn observe_db9_request_parse_error(err: &Error) {
    let metric_ctx = Db9MetricContext::unknown();
    observe_db9_request_result(&metric_ctx, DB9_REQ_STATUS_ERROR);
    observe_db9_eval_error(&metric_ctx, "decode_request", err);
}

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
    metric_ctx: Db9MetricContext,
    scanner_snap: Option<S>,
    row_fetch_snap: Option<S>,
    req_ctx: ReqContext,
    row_fetch_store: Option<CloudStore<S>>,
    scanner: Option<RangesScanner<TikvStorage<CloudStore<S>>, ApiV1>>,
}

impl<S: Snapshot> Db9DagHandler<S> {
    pub fn new(req: Db9DagRequest, snap: S, req_ctx: &ReqContext) -> Result<Self> {
        Ok(Self {
            metric_ctx: Db9MetricContext::from_request(&req),
            req,
            scanner_snap: Some(snap.clone()),
            row_fetch_snap: Some(snap),
            req_ctx: req_ctx.clone(),
            row_fetch_store: None,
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
            | Db9ScanKind::Db9ScanKindInList => self.validate_index_scan_request(),
            _ => Err(Error::Other(TABLE_SCAN_REQUIRED.to_owned())),
        }
    }

    fn validate_index_scan_request(&self) -> Result<()> {
        if !self.req.get_scan().get_require_row_fetch() {
            return Err(Error::Other(INDEX_SCAN_ROW_FETCH_REQUIRED.to_owned()));
        }
        find_index_info(&self.req)?;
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

    async fn fetch_row_for_index_entry(
        &mut self,
        index_key: &[u8],
        index_value: &[u8],
    ) -> Result<Vec<u8>> {
        let table_row_key =
            build_table_row_key_from_index_entry(&self.req, index_key, index_value)?;
        let (snapshot_row_key, row_bytes) = {
            let row_fetch_store = self.row_fetch_store()?;
            let snapshot_row_key = row_fetch_store
                .get_kvengine_snap()
                .as_ref()
                .map(|snap| {
                    encode_snapshot_scoped_txn_raw_key(snap.get_start_key(), &table_row_key)
                })
                .unwrap_or_else(|| table_row_key.clone());
            let row_bytes = row_fetch_store.incremental_get(&Key::from_raw(&snapshot_row_key))?;
            (snapshot_row_key, row_bytes)
        };
        row_bytes.ok_or_else(|| {
                let pk_bytes = extract_pk_bytes_from_index_entry(&self.req, index_key, index_value)
                    .unwrap_or_default();
                Error::Other(format!(
                    "DB9 index entry resolved to missing table row for db_id={} table_id={} index_id={} index_key={} index_value={} pk_bytes={} row_key={} snapshot_row_key={}",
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

fn decode_stored_row(data: &[u8]) -> Result<StoredRow> {
    bincode::deserialize(data)
        .map_err(|err| Error::Other(format!("failed to decode DB9 row: {err}")))
}

fn encode_response_row(table: &Db9TableInfo, row: StoredRow) -> Result<Db9Row> {
    if row.values.len() > table.get_columns().len() {
        return Err(Error::Other(format!(
            "DB9 full-row projection width {} exceeds table schema width {}",
            row.values.len(),
            table.get_columns().len()
        )));
    }

    let mut out = Db9Row::default();
    for (value, column) in row.values.into_iter().zip(table.get_columns().iter()) {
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

fn encode_response_value(value: StoredValue, data_type: &Db9Type) -> Result<Db9Value> {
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

fn encode_database_data_prefix(db_id: u64) -> Vec<u8> {
    let mut key = Vec::with_capacity(DB9_DATA_PREFIX.len() + 8 + 1);
    key.extend_from_slice(DB9_DATA_PREFIX);
    key.extend_from_slice(&db_id.to_be_bytes());
    key.push(b'_');
    key
}

fn encode_table_data_key(db_id: u64, table_id: u64, row_key: &[u8]) -> Vec<u8> {
    let mut key = encode_database_data_prefix(db_id);
    key.extend_from_slice(DB9_TABLE_DATA_PREFIX);
    key.extend_from_slice(&table_id.to_be_bytes());
    key.push(b'_');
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
fn test_db9_type(kind: Db9TypeKind) -> Db9Type {
    let mut data_type = Db9Type::default();
    data_type.set_kind(kind);
    data_type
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
fn test_db9_func_call(function_name: &str, args: Vec<Db9Expr>) -> Db9FuncCallExpr {
    let mut func_call = Db9FuncCallExpr::default();
    func_call.set_function_name(function_name.to_owned());
    func_call.set_args(args.into());
    func_call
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

    assert_eq!(encoded.get_values().len(), 1);
    assert_eq!(encoded.get_values()[0].get_int64_value(), 7);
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
}

#[cfg(test)]
#[test]
fn decode_wire_value_supports_timestamp_and_timestamptz() {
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
}

#[cfg(test)]
#[test]
fn timestamp_values_support_equality_and_ordering() {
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
fn round_with_null_precision_returns_null() {
    assert_eq!(
        eval_round_function("round", vec![StoredValue::Float64(20.6), StoredValue::Null]).unwrap(),
        StoredValue::Null
    );
    assert_eq!(
        eval_round_function("round", vec![StoredValue::Float64(20.6)]).unwrap(),
        StoredValue::Float64(21.0)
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
}

#[cfg(test)]
#[test]
fn function_call_aliases_dispatch_to_existing_scalar_evaluators() {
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
            &row,
        )
        .unwrap(),
        StoredValue::Text("Bravo".to_owned())
    );
    assert_eq!(
        eval_function_call(
            &test_db9_func_call("trim", vec![test_db9_text_const_expr("  Bravo  ")]),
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
            &row,
        )
        .unwrap(),
        StoredValue::Int32(3)
    );
    assert_eq!(
        eval_function_call(
            &test_db9_func_call("ceiling", vec![test_db9_float64_const_expr(-20.6)]),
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
            &row,
        )
        .unwrap(),
        StoredValue::Float64(2.0)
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
    let visible_key = if let Some(prefix) = ApiV2::get_keyspace_prefix(scanned_key) {
        &scanned_key[prefix.len()..]
    } else {
        scanned_key
    };

    if visible_key.starts_with(expected_prefix) {
        return Ok((visible_key, expected_prefix.len()));
    }

    for trimmed in 1..expected_prefix.len() {
        let visible_prefix = &expected_prefix[trimmed..];
        if visible_key.starts_with(visible_prefix) {
            return Ok((visible_key, visible_prefix.len()));
        }
    }

    Err(Error::Other(format!(
        "DB9 scan returned key with unexpected prefix: expected_prefix={} scanned_key={}",
        hex::encode(expected_prefix),
        hex::encode(scanned_key),
    )))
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

fn row_matches_selection(selection: &Db9Expr, row: &StoredRow) -> Result<bool> {
    match eval_expr(selection, row)?.as_sql_bool()? {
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
        .map(|projection| eval_expr(projection.get_expr(), row))
        .collect::<Result<Vec<_>>>()?;
    encode_projected_row(request.get_projections(), values)
}

fn eval_expr(expr: &Db9Expr, row: &StoredRow) -> Result<StoredValue> {
    match expr.expr.as_ref() {
        Some(Db9Expr_oneof_expr::Constant(constant)) => {
            decode_wire_value(constant.get_value(), expr.get_return_type())
        }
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
        Some(Db9Expr_oneof_expr::FuncCall(func_call)) => eval_function_call(func_call, row),
        None => Err(Error::Other("DB9 expression is missing payload".to_owned())),
    }
}

fn eval_function_call(func_call: &Db9FuncCallExpr, row: &StoredRow) -> Result<StoredValue> {
    let args = func_call
        .get_args()
        .iter()
        .map(|arg| eval_expr(arg, row))
        .collect::<Result<Vec<_>>>()?;
    let function_name = func_call.get_function_name().to_ascii_lowercase();

    match function_name.as_str() {
        "lower" => eval_unary_function(&function_name, args, |value| match value {
            StoredValue::Text(text) => Ok(StoredValue::Text(text.to_lowercase())),
            other => Ok(other),
        }),
        "upper" => eval_unary_function(&function_name, args, |value| match value {
            StoredValue::Text(text) => Ok(StoredValue::Text(text.to_uppercase())),
            other => Ok(other),
        }),
        "length" | "char_length" | "character_length" => {
            eval_unary_function(&function_name, args, |value| match value {
                StoredValue::Text(text) => Ok(StoredValue::Int32(text.chars().count() as i32)),
                StoredValue::Bytes(bytes) => Ok(StoredValue::Int32(bytes.len() as i32)),
                _ => Ok(StoredValue::Null),
            })
        }
        "abs" => eval_unary_function(&function_name, args, |value| match value {
            StoredValue::Int32(value) => Ok(StoredValue::Int32(value.abs())),
            StoredValue::Int64(value) => Ok(StoredValue::Int64(value.abs())),
            StoredValue::Float64(value) => Ok(StoredValue::Float64(value.abs())),
            _ => Ok(StoredValue::Null),
        }),
        "coalesce" => Ok(args
            .into_iter()
            .find(|value| !value.is_null())
            .unwrap_or(StoredValue::Null)),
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
        "strpos" | "position" => eval_strpos_function(&function_name, args),
        "ceil" | "ceiling" => eval_unary_function(&function_name, args, |value| match value {
            StoredValue::Float64(value) => Ok(StoredValue::Float64(value.ceil())),
            StoredValue::Int32(value) => Ok(StoredValue::Int32(value)),
            StoredValue::Int64(value) => Ok(StoredValue::Int64(value)),
            _ => Ok(StoredValue::Null),
        }),
        "floor" => eval_unary_function(&function_name, args, |value| match value {
            StoredValue::Float64(value) => Ok(StoredValue::Float64(value.floor())),
            StoredValue::Int32(value) => Ok(StoredValue::Int32(value)),
            StoredValue::Int64(value) => Ok(StoredValue::Int64(value)),
            _ => Ok(StoredValue::Null),
        }),
        "round" => eval_round_function(&function_name, args),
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

fn eval_trim_function(
    function_name: &str,
    args: Vec<StoredValue>,
    side: TrimSide,
) -> Result<StoredValue> {
    if !(1..=2).contains(&args.len()) {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 1 or 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let value = iter.next().unwrap();
    let chars_to_trim = iter.next();

    let StoredValue::Text(text) = value else {
        return Ok(StoredValue::Null);
    };

    let char_set = match chars_to_trim {
        None => None,
        Some(StoredValue::Null) => return Ok(StoredValue::Null),
        Some(StoredValue::Text(chars)) => {
            Some(chars.chars().collect::<std::collections::HashSet<_>>())
        }
        Some(_) => return Ok(StoredValue::Null),
    };

    let trimmed = match (side, char_set) {
        (TrimSide::Both, Some(char_set)) => text.trim_matches(|c| char_set.contains(&c)).to_owned(),
        (TrimSide::Leading, Some(char_set)) => text
            .trim_start_matches(|c| char_set.contains(&c))
            .to_owned(),
        (TrimSide::Trailing, Some(char_set)) => {
            text.trim_end_matches(|c| char_set.contains(&c)).to_owned()
        }
        (TrimSide::Both, None) => text.trim().to_owned(),
        (TrimSide::Leading, None) => text.trim_start().to_owned(),
        (TrimSide::Trailing, None) => text.trim_end().to_owned(),
    };

    Ok(StoredValue::Text(trimmed))
}

fn eval_substring_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if !(2..=3).contains(&args.len()) {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 or 3 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let value = iter.next().unwrap();
    let from_value = iter.next().unwrap();
    let for_value = iter.next();

    let StoredValue::Text(text) = value else {
        return Ok(StoredValue::Null);
    };

    if matches!(from_value, StoredValue::Text(_)) && for_value.is_none() {
        return Err(Error::Other(format!(
            "DB9 function '{}' regex mode is not supported yet",
            function_name
        )));
    }

    let start = match substring_position_arg(&from_value)? {
        Some(value) => value,
        None => return Ok(StoredValue::Null),
    };
    let len = match for_value {
        Some(StoredValue::Null) => return Ok(StoredValue::Null),
        Some(StoredValue::Int32(value)) => Some(value.max(0) as u64),
        Some(StoredValue::Int64(value)) => Some(value.max(0) as u64),
        Some(_) => None,
        None => None,
    };

    let start = start.saturating_sub(1) as usize;
    let chars: Vec<char> = text.chars().collect();
    let out = if let Some(len) = len {
        chars.iter().skip(start).take(len as usize).collect()
    } else {
        chars.iter().skip(start).collect()
    };
    Ok(StoredValue::Text(out))
}

fn substring_position_arg(value: &StoredValue) -> Result<Option<u64>> {
    match value {
        StoredValue::Null => Ok(None),
        StoredValue::Int32(value) => Ok(Some((*value).max(0) as u64)),
        StoredValue::Int64(value) => Ok(Some((*value).max(0) as u64)),
        StoredValue::Text(_) => Err(Error::Other(
            "DB9 substring regex mode is not supported yet".to_owned(),
        )),
        _ => Ok(Some(0)),
    }
}

fn eval_strpos_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let haystack = iter.next().unwrap();
    let needle = iter.next().unwrap();

    let StoredValue::Text(haystack) = haystack else {
        return Ok(StoredValue::Null);
    };
    let StoredValue::Text(needle) = needle else {
        return Ok(StoredValue::Null);
    };

    match haystack.find(&needle) {
        Some(pos) => Ok(StoredValue::Int32(
            (haystack[..pos].chars().count() + 1) as i32,
        )),
        None => Ok(StoredValue::Int32(0)),
    }
}

fn eval_round_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if !(1..=2).contains(&args.len()) {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 1 or 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let value = iter.next().unwrap();
    let precision = match iter.next() {
        None => 0,
        Some(StoredValue::Null) => return Ok(StoredValue::Null),
        Some(StoredValue::Int32(value)) => value,
        Some(StoredValue::Int64(value)) => value as i32,
        Some(_) => return Ok(StoredValue::Null),
    };

    match value {
        StoredValue::Float64(value) => {
            let factor = 10_f64.powi(precision);
            Ok(StoredValue::Float64((value * factor).round() / factor))
        }
        StoredValue::Int32(value) => Ok(StoredValue::Int32(value)),
        StoredValue::Int64(value) => Ok(StoredValue::Int64(value)),
        _ => Ok(StoredValue::Null),
    }
}

fn eval_date_part_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let field = match iter.next().unwrap() {
        StoredValue::Text(value) => value.to_uppercase(),
        StoredValue::Null => return Ok(StoredValue::Null),
        _ => return Ok(StoredValue::Null),
    };
    let timestamp = match iter.next().unwrap() {
        StoredValue::Timestamp(value) => value,
        StoredValue::Null => return Ok(StoredValue::Null),
        _ => return Ok(StoredValue::Null),
    };

    let dt = Utc
        .timestamp_millis_opt(timestamp)
        .single()
        .ok_or_else(|| Error::Other("invalid DB9 timestamp value".to_owned()))?;

    let out = match field.as_str() {
        "YEAR" => dt.year() as f64,
        "MONTH" => dt.month() as f64,
        "DAY" => dt.day() as f64,
        "HOUR" => dt.hour() as f64,
        "MINUTE" => dt.minute() as f64,
        "SECOND" => dt.second() as f64,
        "DOW" => dt.weekday().num_days_from_sunday() as f64,
        "DOY" => dt.ordinal() as f64,
        "WEEK" => dt.iso_week().week() as f64,
        "QUARTER" => ((dt.month() - 1) / 3 + 1) as f64,
        "EPOCH" => timestamp as f64 / 1000.0,
        _ => {
            return Err(Error::Other(format!(
                "DB9 function '{}' does not support field '{}'",
                function_name, field
            )));
        }
    };

    Ok(StoredValue::Float64(out))
}

fn eval_date_trunc_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let field = match iter.next().unwrap() {
        StoredValue::Text(value) => value.to_lowercase(),
        StoredValue::Null => return Ok(StoredValue::Null),
        _ => return Ok(StoredValue::Null),
    };
    let timestamp = match iter.next().unwrap() {
        StoredValue::Timestamp(value) => value,
        StoredValue::Null => return Ok(StoredValue::Null),
        _ => return Ok(StoredValue::Null),
    };

    if field == "second" {
        return Ok(StoredValue::Timestamp(timestamp.div_euclid(1000) * 1000));
    }

    let dt = Utc
        .timestamp_millis_opt(timestamp)
        .single()
        .ok_or_else(|| Error::Other("invalid DB9 timestamp value".to_owned()))?;

    let truncated = match field.as_str() {
        "year" => chrono::NaiveDate::from_ymd_opt(dt.year(), 1, 1)
            .ok_or_else(|| Error::Other("failed to truncate DB9 timestamp to year".to_owned()))?
            .and_hms_opt(0, 0, 0)
            .ok_or_else(|| Error::Other("failed to truncate DB9 timestamp to year".to_owned()))?
            .and_utc(),
        "month" => chrono::NaiveDate::from_ymd_opt(dt.year(), dt.month(), 1)
            .ok_or_else(|| Error::Other("failed to truncate DB9 timestamp to month".to_owned()))?
            .and_hms_opt(0, 0, 0)
            .ok_or_else(|| Error::Other("failed to truncate DB9 timestamp to month".to_owned()))?
            .and_utc(),
        "day" => chrono::NaiveDate::from_ymd_opt(dt.year(), dt.month(), dt.day())
            .ok_or_else(|| Error::Other("failed to truncate DB9 timestamp to day".to_owned()))?
            .and_hms_opt(0, 0, 0)
            .ok_or_else(|| Error::Other("failed to truncate DB9 timestamp to day".to_owned()))?
            .and_utc(),
        "hour" => chrono::NaiveDate::from_ymd_opt(dt.year(), dt.month(), dt.day())
            .ok_or_else(|| Error::Other("failed to truncate DB9 timestamp to hour".to_owned()))?
            .and_hms_opt(dt.hour(), 0, 0)
            .ok_or_else(|| Error::Other("failed to truncate DB9 timestamp to hour".to_owned()))?
            .and_utc(),
        "minute" => chrono::NaiveDate::from_ymd_opt(dt.year(), dt.month(), dt.day())
            .ok_or_else(|| Error::Other("failed to truncate DB9 timestamp to minute".to_owned()))?
            .and_hms_opt(dt.hour(), dt.minute(), 0)
            .ok_or_else(|| Error::Other("failed to truncate DB9 timestamp to minute".to_owned()))?
            .and_utc(),
        _ => {
            return Err(Error::Other(format!(
                "DB9 function '{}' does not support field '{}'",
                function_name, field
            )));
        }
    };

    Ok(StoredValue::Timestamp(truncated.timestamp_millis()))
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
        (StoredValue::Timestamp(left), StoredValue::Timestamp(right)) => left == right,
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
        (StoredValue::Timestamp(left), StoredValue::Timestamp(right)) => left.cmp(right),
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

fn decode_wire_value(value: &Db9Value, expected_type: &Db9Type) -> Result<StoredValue> {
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
        return Ok(match expected_type.get_kind() {
            Db9TypeKind::Db9TypeKindTimestamp | Db9TypeKind::Db9TypeKindTimestamptz => {
                StoredValue::Timestamp(value.get_int64_value())
            }
            _ => StoredValue::Int64(value.get_int64_value()),
        });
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
    if value.has_timestamp_value() {
        return Ok(StoredValue::Timestamp(value.get_timestamp_value()));
    }
    if value.has_timestamptz_value() {
        return Ok(StoredValue::Timestamp(value.get_timestamptz_value()));
    }
    Err(Error::Other(
        "DB9 constant contains an unsupported wire value".to_owned(),
    ))
}

#[async_trait]
impl<S: Snapshot> RequestHandler for Db9DagHandler<S> {
    async fn handle_request(&mut self) -> Result<MemoryTraceGuard<Response>> {
        match self.handle_request_inner().await {
            Ok(resp) => {
                observe_db9_request_result(&self.metric_ctx, DB9_REQ_STATUS_OK);
                Ok(resp)
            }
            Err(err) => {
                observe_db9_request_result(&self.metric_ctx, DB9_REQ_STATUS_ERROR);
                Err(err)
            }
        }
    }

    async fn handle_streaming_request(&mut self) -> Result<(Option<Response>, bool)> {
        match self.handle_streaming_request_inner().await {
            Ok(resp) => {
                observe_db9_request_result(&self.metric_ctx, DB9_REQ_STATUS_OK);
                Ok(resp)
            }
            Err(err) => {
                observe_db9_request_result(&self.metric_ctx, DB9_REQ_STATUS_ERROR);
                Err(err)
            }
        }
    }

    fn collect_scan_statistics(&mut self, dest: &mut Statistics) {
        if let Some(row_fetch_store) = &mut self.row_fetch_store {
            dest.add(&row_fetch_store.incremental_get_take_statistics());
        }
        if let Some(scanner) = &mut self.scanner {
            scanner.collect_storage_stats(dest);
        }
    }
}

impl<S: Snapshot> Db9DagHandler<S> {
    async fn handle_request_inner(&mut self) -> Result<MemoryTraceGuard<Response>> {
        record_db9_eval_error(&self.metric_ctx, "validate", self.validate_request())?;

        let limit = record_db9_eval_error(&self.metric_ctx, "limit", self.limit())?;
        let mut out = Db9SelectResponse::default();
        let uses_index_row_fetch = self.uses_index_row_fetch();

        if matches!(limit, Some(0)) {
            let data = record_db9_eval_error(
                &self.metric_ctx,
                "encode_response",
                out.write_to_bytes()
                    .map_err(|err| Error::Other(format!("failed to encode DB9 response: {err}"))),
            )?;
            let mut resp = Response::default();
            resp.set_data(data);
            return Ok(resp.into());
        }

        while limit.map_or(true, |limit| out.get_rows().len() < limit) {
            let next = {
                let scanner = self.scanner()?;
                scanner.next().await.map_err(Error::from)
            };
            let Some(kv) = record_db9_eval_error(&self.metric_ctx, "scan", next)? else {
                break;
            };

            {
                let stats = out.mut_stats();
                stats.set_scanned_keys(stats.get_scanned_keys() + 1);
            }

            let row_bytes = if uses_index_row_fetch {
                let row_fetch = self.fetch_row_for_index_entry(kv.key(), kv.value()).await;
                let row_bytes = record_db9_eval_error(&self.metric_ctx, "row_fetch", row_fetch)?;
                let stats = out.mut_stats();
                stats.set_scanned_rows(stats.get_scanned_rows() + 1);
                row_bytes
            } else {
                let stats = out.mut_stats();
                stats.set_scanned_rows(stats.get_scanned_rows() + 1);
                kv.value().to_vec()
            };

            let row = record_db9_eval_error(
                &self.metric_ctx,
                "decode_row",
                decode_stored_row(&row_bytes),
            )?;
            {
                let stats = out.mut_stats();
                stats.set_decoded_rows(stats.get_decoded_rows() + 1);
            }

            if self.req.has_selection()
                && !record_db9_eval_error(
                    &self.metric_ctx,
                    "selection",
                    row_matches_selection(self.req.get_selection(), &row),
                )?
            {
                continue;
            }

            out.mut_rows().push(record_db9_eval_error(
                &self.metric_ctx,
                "projection",
                project_row(&self.req, &row),
            )?);
            let stats = out.mut_stats();
            stats.set_returned_rows(stats.get_returned_rows() + 1);
        }

        observe_db9_row_totals(
            &self.metric_ctx,
            out.get_stats().get_scanned_rows(),
            out.get_stats().get_returned_rows(),
        );
        let data = record_db9_eval_error(
            &self.metric_ctx,
            "encode_response",
            out.write_to_bytes()
                .map_err(|err| Error::Other(format!("failed to encode DB9 response: {err}"))),
        )?;
        let mut resp = Response::default();
        resp.set_data(data);
        Ok(resp.into())
    }

    async fn handle_streaming_request_inner(&mut self) -> Result<(Option<Response>, bool)> {
        let err = Error::Other(STREAMING_DB9_DAG_UNSUPPORTED.to_owned());
        observe_db9_eval_error(&self.metric_ctx, "streaming", &err);
        Err(err)
    }
}
