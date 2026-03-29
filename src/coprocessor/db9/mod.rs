// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cmp::Ordering,
    collections::HashMap,
    convert::{TryFrom, TryInto},
};

use api_version::{ApiV1, ApiV2};
use async_trait::async_trait;
use chrono::{Datelike, TimeZone, Timelike, Utc};
use kvproto::{
    coprocessor::Response,
    db9_coprocessor::{
        Db9AggregateMode, Db9BinaryOp, Db9CastExpr, Db9DagRequest, Db9Expr, Db9Expr_oneof_expr,
        Db9FuncCallExpr, Db9IndexInfo, Db9NamedExpr, Db9Null, Db9Row, Db9ScanKind,
        Db9SelectResponse, Db9TableInfo, Db9Type, Db9TypeKind, Db9UnaryOp, Db9Value,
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
const MAX_STRING_OUTPUT_BYTES: usize = 1_073_741_823; // 1GB - 1
const DB9_DATA_PREFIX: &[u8] = b"d_";
const DB9_TABLE_DATA_PREFIX: &[u8] = b"t_";
const DB9_TABLE_INDEX_PREFIX: &[u8] = b"i_";
const INDEX_ENTRY_PK_SENTINEL: &[u8] = &[0x01];
const INDEX_SCAN_ROW_FETCH_REQUIRED: &str = "DB9 index scan requires row fetch for the engine MVP";
const TABLE_SCAN_REQUIRED: &str = "DB9 table scan kind is required for engine MVP";
const DB9_AGGREGATE_LIMIT_UNSUPPORTED: &str = "DB9 aggregate requests do not support LIMIT";
const DB9_AGGREGATE_PROJECTION_UNSUPPORTED: &str =
    "DB9 aggregate requests do not support projection lists";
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
    let mut cast = Db9CastExpr::default();
    cast.set_expr(expr);
    cast.set_target_type(test_db9_type(target_kind));
    out.set_cast(cast);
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
fn test_db9_aggregate_request(
    specs: Vec<kvproto::db9_coprocessor::Db9AggregateSpec>,
) -> Db9DagRequest {
    test_db9_grouped_aggregate_request(vec![], specs)
}

#[cfg(test)]
fn test_db9_grouped_aggregate_request(
    group_keys: Vec<Db9Expr>,
    specs: Vec<kvproto::db9_coprocessor::Db9AggregateSpec>,
) -> Db9DagRequest {
    let mut request = Db9DagRequest::default();
    let mut aggregate = kvproto::db9_coprocessor::Db9AggregatePlan::default();
    aggregate.set_mode(Db9AggregateMode::Db9AggregateModePartialOnly);
    aggregate.set_group_keys(group_keys.into());
    aggregate.set_aggregates(specs.into());
    request.set_aggregate(aggregate);
    request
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
fn encode_response_value_supports_temporal_types() {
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
        })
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
    assert_eq!(
        eval_date_function("date", vec![StoredValue::Timestamp(timestamp)]).unwrap(),
        StoredValue::Date(19_724)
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
                StoredValue::Date(19_724),
                StoredValue::Text("YYYY-MM-DD".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Text("2024-01-02".to_owned())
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
}

#[cfg(test)]
#[test]
fn cast_expr_supports_text_and_identity_targets() {
    let row = StoredRow {
        values: vec![StoredValue::Int32(42)],
    };
    let cast_to_text = test_db9_cast_expr(
        test_db9_column_expr(0, Db9TypeKind::Db9TypeKindInt32),
        Db9TypeKind::Db9TypeKindText,
    );
    assert_eq!(
        eval_expr(&cast_to_text, &row).unwrap(),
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
        eval_expr(&identity_cast, &StoredRow { values: vec![] }).unwrap(),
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
    assert_eq!(
        eval_function_call(
            &test_db9_func_call("date", vec![test_db9_date_const_expr(19_725)]),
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
            &row,
        )
        .unwrap(),
        StoredValue::Timestamp(expected_timestamptz)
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
        eval_trunc_function(
            "trunc",
            vec![StoredValue::Float64(8.75), StoredValue::Int32(1)],
        )
        .unwrap(),
        StoredValue::Float64(8.7)
    );
    assert_eq!(
        eval_mod_function("mod", vec![StoredValue::Int64(27), StoredValue::Int64(4)]).unwrap(),
        StoredValue::Int64(3)
    );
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
        row: &StoredRow,
    ) -> Result<()> {
        let value = if spec.has_arg() {
            eval_expr(spec.get_arg(), row)?
        } else {
            StoredValue::Int32(1)
        };

        match self {
            Self::Count(total) => {
                if !value.is_null() {
                    *total += 1;
                }
                Ok(())
            }
            Self::SumInt64(total) => match value {
                StoredValue::Null => Ok(()),
                StoredValue::Int32(value) => {
                    *total = Some(total.unwrap_or(0) + i64::from(value));
                    Ok(())
                }
                StoredValue::Int64(value) => {
                    *total = Some(total.unwrap_or(0) + value);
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
                    *count += 1;
                    Ok(())
                }
                StoredValue::Int64(value) => {
                    *sum += value as f64;
                    *count += 1;
                    Ok(())
                }
                StoredValue::Float64(value) => {
                    *sum += value;
                    *count += 1;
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

    let mut out = Db9Row::default();
    for (value, data_type) in values.into_iter().zip(expected_types.into_iter()) {
        out.mut_values()
            .push(encode_response_value(value, data_type)?);
    }
    Ok(out)
}

#[cfg(test)]
#[test]
fn partial_aggregate_states_encode_partial_row_layout() {
    let count_spec = test_db9_aggregate_spec(
        "count",
        Some(test_db9_column_expr(0, Db9TypeKind::Db9TypeKindInt64)),
        &[Db9TypeKind::Db9TypeKindInt64],
    );
    let sum_spec = test_db9_aggregate_spec(
        "sum",
        Some(test_db9_column_expr(0, Db9TypeKind::Db9TypeKindInt64)),
        &[Db9TypeKind::Db9TypeKindInt64],
    );
    let avg_spec = test_db9_aggregate_spec(
        "avg",
        Some(test_db9_column_expr(1, Db9TypeKind::Db9TypeKindFloat64)),
        &[
            Db9TypeKind::Db9TypeKindFloat64,
            Db9TypeKind::Db9TypeKindInt64,
        ],
    );
    let specs = vec![count_spec.clone(), sum_spec.clone(), avg_spec.clone()];
    let mut states = specs
        .iter()
        .map(PartialAggregateState::new)
        .collect::<Result<Vec<_>>>()
        .unwrap();
    let rows = vec![
        StoredRow {
            values: vec![StoredValue::Int64(5), StoredValue::Float64(1.5)],
        },
        StoredRow {
            values: vec![StoredValue::Null, StoredValue::Float64(2.5)],
        },
    ];

    for row in &rows {
        for (state, spec) in states.iter_mut().zip(specs.iter()) {
            state.update(spec, row).unwrap();
        }
    }

    let encoded = encode_partial_aggregate_row(&test_db9_aggregate_request(specs), states).unwrap();

    assert_eq!(encoded.get_values().len(), 4);
    assert_eq!(encoded.get_values()[0].get_int64_value(), 1);
    assert_eq!(encoded.get_values()[1].get_int64_value(), 5);
    assert_eq!(encoded.get_values()[2].get_float64_value(), 4.0);
    assert_eq!(encoded.get_values()[3].get_int64_value(), 2);
}

#[cfg(test)]
#[test]
fn partial_aggregate_spec_validation_rejects_invalid_avg_layout() {
    let spec = test_db9_aggregate_spec(
        "avg",
        Some(test_db9_column_expr(0, Db9TypeKind::Db9TypeKindFloat64)),
        &[Db9TypeKind::Db9TypeKindInt64, Db9TypeKind::Db9TypeKindInt64],
    );

    let err = validate_partial_aggregate_spec(&spec).unwrap_err();

    assert!(err.to_string().contains("AVG"));
    assert!(err.to_string().contains("not supported yet"));
}

#[cfg(test)]
#[test]
fn partial_aggregate_bool_states_encode_nullable_results() {
    let bool_and_spec = test_db9_aggregate_spec(
        "bool_and",
        Some(test_db9_column_expr(0, Db9TypeKind::Db9TypeKindBoolean)),
        &[Db9TypeKind::Db9TypeKindBoolean],
    );
    let bool_or_spec = test_db9_aggregate_spec(
        "bool_or",
        Some(test_db9_column_expr(0, Db9TypeKind::Db9TypeKindBoolean)),
        &[Db9TypeKind::Db9TypeKindBoolean],
    );
    let every_spec = test_db9_aggregate_spec(
        "every",
        Some(test_db9_column_expr(1, Db9TypeKind::Db9TypeKindBoolean)),
        &[Db9TypeKind::Db9TypeKindBoolean],
    );
    let specs = vec![
        bool_and_spec.clone(),
        bool_or_spec.clone(),
        every_spec.clone(),
    ];
    let mut states = specs
        .iter()
        .map(PartialAggregateState::new)
        .collect::<Result<Vec<_>>>()
        .unwrap();
    let rows = vec![
        StoredRow {
            values: vec![StoredValue::Boolean(true), StoredValue::Null],
        },
        StoredRow {
            values: vec![StoredValue::Boolean(false), StoredValue::Boolean(true)],
        },
    ];

    for row in &rows {
        for (state, spec) in states.iter_mut().zip(specs.iter()) {
            state.update(spec, row).unwrap();
        }
    }

    let encoded = encode_partial_aggregate_row(&test_db9_aggregate_request(specs), states).unwrap();

    assert_eq!(encoded.get_values().len(), 3);
    assert!(!encoded.get_values()[0].get_bool_value());
    assert!(encoded.get_values()[1].get_bool_value());
    assert!(encoded.get_values()[2].get_bool_value());
}

#[cfg(test)]
#[test]
fn partial_aggregate_group_row_prepends_group_keys() {
    let count_spec = test_db9_aggregate_spec(
        "count",
        Some(test_db9_column_expr(1, Db9TypeKind::Db9TypeKindInt64)),
        &[Db9TypeKind::Db9TypeKindInt64],
    );
    let request = test_db9_grouped_aggregate_request(
        vec![test_db9_column_expr(0, Db9TypeKind::Db9TypeKindInt32)],
        vec![count_spec.clone()],
    );
    let mut states = vec![PartialAggregateState::new(&count_spec).unwrap()];
    let row = StoredRow {
        values: vec![StoredValue::Int32(7), StoredValue::Int64(11)],
    };
    states[0].update(&count_spec, &row).unwrap();

    let encoded =
        encode_partial_aggregate_group_row(&request, &[StoredValue::Int32(7)], states).unwrap();

    assert_eq!(encoded.get_values().len(), 2);
    assert_eq!(encoded.get_values()[0].get_int32_value(), 7);
    assert_eq!(encoded.get_values()[1].get_int64_value(), 1);
}

#[cfg(test)]
#[test]
fn stored_group_key_encoding_rejects_unsupported_types() {
    let err = encode_stored_group_key(&[StoredValue::Text("x".to_owned())]).unwrap_err();
    assert!(
        err.to_string()
            .contains("GROUP BY key does not support TEXT")
    );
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
        Some(Db9Expr_oneof_expr::Cast(cast)) => eval_cast_expr(cast, row),
        Some(Db9Expr_oneof_expr::FuncCall(func_call)) => eval_function_call(func_call, row),
        None => Err(Error::Other("DB9 expression is missing payload".to_owned())),
    }
}

fn eval_cast_expr(cast: &Db9CastExpr, row: &StoredRow) -> Result<StoredValue> {
    let value = eval_expr(cast.get_expr(), row)?;
    eval_cast_value(value, cast.get_target_type())
}

fn eval_cast_value(value: StoredValue, target_type: &Db9Type) -> Result<StoredValue> {
    if value.is_null() {
        return Ok(StoredValue::Null);
    }

    match target_type.get_kind() {
        Db9TypeKind::Db9TypeKindText
        | Db9TypeKind::Db9TypeKindName
        | Db9TypeKind::Db9TypeKindVarchar => Ok(StoredValue::Text(stored_value_to_string(&value)?)),
        kind if stored_value_matches_type_kind(&value, kind) => Ok(value),
        other => Err(Error::Other(format!(
            "DB9 cast to {:?} is not implemented yet",
            other
        ))),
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
        "concat" => eval_concat_function(args),
        "concat_ws" => eval_concat_ws_function(args),
        "left" => eval_left_function(&function_name, args),
        "right" => eval_right_function(&function_name, args),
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
        "overlay" => eval_overlay_function(&function_name, args),
        "format" => eval_format_function(args),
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
        "trunc" | "truncate" => eval_trunc_function(&function_name, args),
        "sqrt" => eval_float64_unary_math_function(&function_name, args, |value| value.sqrt()),
        "cbrt" => eval_float64_unary_math_function(&function_name, args, pg_like_cbrt),
        "power" | "pow" => eval_power_function(&function_name, args),
        "exp" => eval_float64_unary_math_function(&function_name, args, |value| value.exp()),
        "ln" => eval_float64_unary_math_function(&function_name, args, |value| value.ln()),
        "log" | "log10" => {
            eval_float64_unary_math_function(&function_name, args, |value| value.log10())
        }
        "mod" => eval_mod_function(&function_name, args),
        "sign" => eval_sign_function(&function_name, args),
        "degrees" => {
            eval_float64_unary_math_function(&function_name, args, |value| value.to_degrees())
        }
        "radians" => {
            eval_float64_unary_math_function(&function_name, args, |value| value.to_radians())
        }
        "sin" => eval_float64_unary_math_function(&function_name, args, |value| value.sin()),
        "cos" => eval_float64_unary_math_function(&function_name, args, |value| value.cos()),
        "tan" => eval_float64_unary_math_function(&function_name, args, |value| value.tan()),
        "asin" => eval_float64_unary_math_function(&function_name, args, |value| value.asin()),
        "acos" => eval_float64_unary_math_function(&function_name, args, |value| value.acos()),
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

fn eval_concat_function(args: Vec<StoredValue>) -> Result<StoredValue> {
    let mut result = String::new();
    for value in args {
        match value {
            StoredValue::Null => {}
            StoredValue::Text(text) => result.push_str(&text),
            other => result.push_str(&stored_value_to_string(&other)?),
        }
        check_output_byte_size(result.len())?;
    }
    Ok(StoredValue::Text(result))
}

fn eval_concat_ws_function(args: Vec<StoredValue>) -> Result<StoredValue> {
    let mut iter = args.into_iter();
    let separator = match iter.next() {
        Some(StoredValue::Text(value)) => value,
        Some(StoredValue::Null) => return Ok(StoredValue::Null),
        Some(_) | None => String::new(),
    };

    let mut result = String::new();
    let mut first = true;
    for value in iter {
        let rendered = match value {
            StoredValue::Null => continue,
            StoredValue::Text(text) => text,
            other => stored_value_to_string(&other)?,
        };
        if !first {
            result.push_str(&separator);
        }
        result.push_str(&rendered);
        check_output_byte_size(result.len())?;
        first = false;
    }

    Ok(StoredValue::Text(result))
}

fn eval_left_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let StoredValue::Text(text) = iter.next().unwrap() else {
        return Ok(StoredValue::Null);
    };
    let len = match iter.next().unwrap() {
        StoredValue::Int32(value) => value.max(0) as usize,
        StoredValue::Int64(value) => usize::try_from(value.max(0)).unwrap_or(usize::MAX),
        _ => return Ok(StoredValue::Null),
    };

    Ok(StoredValue::Text(text.chars().take(len).collect()))
}

fn eval_right_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let StoredValue::Text(text) = iter.next().unwrap() else {
        return Ok(StoredValue::Null);
    };
    let len = match iter.next().unwrap() {
        StoredValue::Int32(value) => value.max(0) as usize,
        StoredValue::Int64(value) => usize::try_from(value.max(0)).unwrap_or(usize::MAX),
        _ => return Ok(StoredValue::Null),
    };

    let chars: Vec<char> = text.chars().collect();
    let start = chars.len().saturating_sub(len);
    Ok(StoredValue::Text(chars[start..].iter().collect()))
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

fn eval_pad_function(
    function_name: &str,
    args: Vec<StoredValue>,
    side: PadSide,
) -> Result<StoredValue> {
    if !(2..=3).contains(&args.len()) {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 or 3 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let StoredValue::Text(text) = iter.next().unwrap() else {
        return Ok(StoredValue::Null);
    };
    let len = match iter.next().unwrap() {
        StoredValue::Int32(value) => value.max(0) as usize,
        StoredValue::Int64(value) => usize::try_from(value.max(0)).unwrap_or(usize::MAX),
        _ => return Ok(StoredValue::Null),
    };
    let fill = match iter.next() {
        Some(StoredValue::Text(value)) => value,
        _ => " ".to_owned(),
    };

    let char_count = text.chars().count();
    if char_count >= len {
        let byte_len: usize = text.chars().take(len).map(|ch| ch.len_utf8()).sum();
        check_output_byte_size(byte_len)?;
        return Ok(StoredValue::Text(text.chars().take(len).collect()));
    }

    let fill_chars: Vec<char> = fill.chars().collect();
    if fill_chars.is_empty() {
        return Ok(StoredValue::Text(text));
    }

    let needed = len - char_count;
    check_pad_output_size(text.len(), needed, &fill, &fill_chars)?;

    let mut padding = String::new();
    for idx in 0..needed {
        padding.push(fill_chars[idx % fill_chars.len()]);
    }

    let result = match side {
        PadSide::Left => format!("{padding}{text}"),
        PadSide::Right => format!("{text}{padding}"),
    };
    Ok(StoredValue::Text(result))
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

fn eval_repeat_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let StoredValue::Text(text) = iter.next().unwrap() else {
        return Ok(StoredValue::Null);
    };
    let count = match iter.next().unwrap() {
        StoredValue::Int32(value) => value.max(0) as usize,
        StoredValue::Int64(value) => usize::try_from(value.max(0)).unwrap_or(usize::MAX),
        _ => return Ok(StoredValue::Null),
    };
    let output_len = text.len().saturating_mul(count);
    check_output_byte_size(output_len)?;
    Ok(StoredValue::Text(text.repeat(count)))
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

fn eval_replace_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() != 3 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 3 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let StoredValue::Text(text) = iter.next().unwrap() else {
        return Ok(StoredValue::Null);
    };
    let from = match iter.next().unwrap() {
        StoredValue::Text(value) => value,
        _ => return Ok(StoredValue::Text(text)),
    };
    let to = match iter.next().unwrap() {
        StoredValue::Text(value) => value,
        _ => String::new(),
    };

    Ok(StoredValue::Text(text.replace(&from, &to)))
}

fn eval_reverse_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    eval_unary_function(function_name, args, |value| match value {
        StoredValue::Text(text) => Ok(StoredValue::Text(text.chars().rev().collect())),
        _ => Ok(StoredValue::Null),
    })
}

fn eval_initcap_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    eval_unary_function(function_name, args, |value| match value {
        StoredValue::Text(text) => {
            let mut result = String::with_capacity(text.len());
            let mut capitalize_next = true;
            for ch in text.chars() {
                if ch.is_whitespace() || !ch.is_alphanumeric() {
                    capitalize_next = true;
                    result.push(ch);
                } else if capitalize_next {
                    result.extend(ch.to_uppercase());
                    capitalize_next = false;
                } else {
                    result.extend(ch.to_lowercase());
                }
            }
            Ok(StoredValue::Text(result))
        }
        _ => Ok(StoredValue::Null),
    })
}

fn eval_ascii_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    eval_unary_function(function_name, args, |value| match value {
        StoredValue::Text(text) => Ok(text
            .chars()
            .next()
            .map(|ch| StoredValue::Int32(ch as i32))
            .unwrap_or(StoredValue::Int32(0))),
        _ => Ok(StoredValue::Null),
    })
}

fn eval_chr_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    eval_unary_function(function_name, args, |value| match value {
        StoredValue::Int32(code) => char::from_u32(code as u32)
            .map(|ch| StoredValue::Text(ch.to_string()))
            .ok_or_else(|| Error::Other(format!("Invalid character code: {code}"))),
        StoredValue::Int64(code) => char::from_u32(code as u32)
            .map(|ch| StoredValue::Text(ch.to_string()))
            .ok_or_else(|| Error::Other(format!("Invalid character code: {code}"))),
        _ => Ok(StoredValue::Null),
    })
}

fn eval_split_part_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() != 3 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 3 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let StoredValue::Text(text) = iter.next().unwrap() else {
        return Ok(StoredValue::Null);
    };
    let StoredValue::Text(delimiter) = iter.next().unwrap() else {
        return Ok(StoredValue::Null);
    };
    let field_num = match iter.next().unwrap() {
        StoredValue::Int32(value) => value,
        StoredValue::Int64(value) => value as i32,
        _ => return Ok(StoredValue::Null),
    };
    if field_num <= 0 {
        return Ok(StoredValue::Text(String::new()));
    }

    let parts: Vec<&str> = text.split(&delimiter).collect();
    let index = (field_num - 1) as usize;
    Ok(StoredValue::Text(
        parts.get(index).copied().unwrap_or("").to_owned(),
    ))
}

fn eval_translate_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() != 3 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 3 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let StoredValue::Text(text) = iter.next().unwrap() else {
        return Ok(StoredValue::Null);
    };
    let from = match iter.next().unwrap() {
        StoredValue::Text(value) => value,
        _ => return Ok(StoredValue::Text(text)),
    };
    let to = match iter.next().unwrap() {
        StoredValue::Text(value) => value,
        _ => String::new(),
    };

    let from_chars: Vec<char> = from.chars().collect();
    let to_chars: Vec<char> = to.chars().collect();
    let result: String = text
        .chars()
        .filter_map(|ch| {
            if let Some(position) = from_chars.iter().position(|candidate| *candidate == ch) {
                to_chars.get(position).copied()
            } else {
                Some(ch)
            }
        })
        .collect();
    Ok(StoredValue::Text(result))
}

fn eval_quote_ident_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    let value = match args.as_slice() {
        [StoredValue::Text(text)] => text.as_str(),
        [StoredValue::Null] => return Ok(StoredValue::Null),
        [other] => {
            return Err(Error::Other(format!(
                "function {}({}) does not exist",
                function_name,
                stored_value_pg_display_name(other)
            )));
        }
        _ => {
            return Err(Error::Other(format!(
                "DB9 function '{}' expects 1 arg, got {}",
                function_name,
                args.len()
            )));
        }
    };
    Ok(StoredValue::Text(quote_ident_string(value)))
}

fn eval_quote_literal_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    let value = match args.as_slice() {
        [StoredValue::Null] => return Ok(StoredValue::Null),
        [StoredValue::Text(text)] => quote_literal_string(text),
        [other] => quote_literal_string(&stored_value_to_string(other)?),
        _ => {
            return Err(Error::Other(format!(
                "DB9 function '{}' expects 1 arg, got {}",
                function_name,
                args.len()
            )));
        }
    };
    Ok(StoredValue::Text(value))
}

fn eval_quote_nullable_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    let value = match args.as_slice() {
        [] | [StoredValue::Null] => "NULL".to_owned(),
        [StoredValue::Text(text)] => quote_literal_string(text),
        [other] => quote_literal_string(&stored_value_to_string(other)?),
        _ => {
            return Err(Error::Other(format!(
                "DB9 function '{}' expects 1 arg, got {}",
                function_name,
                args.len()
            )));
        }
    };
    Ok(StoredValue::Text(value))
}

fn eval_overlay_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if !(3..=4).contains(&args.len()) {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 3 or 4 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let base = match iter.next().unwrap() {
        StoredValue::Null => return Ok(StoredValue::Null),
        StoredValue::Text(value) => value,
        _ => return Ok(StoredValue::Null),
    };
    let placing = match iter.next().unwrap() {
        StoredValue::Null => return Ok(StoredValue::Null),
        StoredValue::Text(value) => value,
        _ => return Ok(StoredValue::Null),
    };
    let start = match iter.next().unwrap() {
        StoredValue::Int32(value) => i64::from(value),
        StoredValue::Int64(value) => value,
        StoredValue::Null => return Ok(StoredValue::Null),
        _ => return Ok(StoredValue::Null),
    };
    let count = match iter.next() {
        Some(StoredValue::Int32(value)) => Some(i64::from(value.max(0))),
        Some(StoredValue::Int64(value)) => Some(value.max(0)),
        Some(StoredValue::Null) => return Ok(StoredValue::Null),
        Some(_) => return Ok(StoredValue::Null),
        None => None,
    };

    let start = (start - 1).max(0) as usize;
    let replacement_len = placing.chars().count();
    let count = count
        .map(|value| usize::try_from(value).unwrap_or(usize::MAX))
        .unwrap_or(replacement_len);

    let chars: Vec<char> = base.chars().collect();
    let mut result = String::new();
    result.extend(chars.iter().take(start));
    result.push_str(&placing);
    result.extend(chars.iter().skip(start.saturating_add(count)));
    check_output_byte_size(result.len())?;
    Ok(StoredValue::Text(result))
}

fn eval_format_function(args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.is_empty() {
        return Ok(StoredValue::Null);
    }

    let format_string = match &args[0] {
        StoredValue::Text(value) => value.clone(),
        StoredValue::Null => return Ok(StoredValue::Null),
        other => stored_value_to_string(other)?,
    };
    let format_args = &args[1..];
    let mut next_arg_index = 0usize;
    let mut out = String::with_capacity(format_string.len() + format_args.len() * 8);
    let chars: Vec<char> = format_string.chars().collect();
    let mut idx = 0usize;

    while idx < chars.len() {
        if chars[idx] != '%' {
            out.push(chars[idx]);
            idx += 1;
            continue;
        }

        idx += 1;
        if idx >= chars.len() {
            return Err(Error::Other(
                "unterminated format() type specifier".to_owned(),
            ));
        }
        if chars[idx] == '%' {
            out.push('%');
            idx += 1;
            continue;
        }

        let mut positional = None;
        let positional_start = idx;
        while idx < chars.len() && chars[idx].is_ascii_digit() {
            idx += 1;
        }
        if idx < chars.len() && chars[idx] == '$' && idx > positional_start {
            let argument_index: usize = chars[positional_start..idx]
                .iter()
                .collect::<String>()
                .parse()
                .map_err(|_| Error::Other("invalid format() argument index".to_owned()))?;
            if argument_index == 0 {
                return Err(Error::Other(
                    "format() argument index starts at 1".to_owned(),
                ));
            }
            positional = Some(argument_index - 1);
            idx += 1;
        } else {
            idx = positional_start;
        }

        let mut left_align = false;
        if idx < chars.len() && chars[idx] == '-' {
            left_align = true;
            idx += 1;
        }

        let width_start = idx;
        while idx < chars.len() && chars[idx].is_ascii_digit() {
            idx += 1;
        }
        let width = if idx > width_start {
            Some(
                chars[width_start..idx]
                    .iter()
                    .collect::<String>()
                    .parse::<usize>()
                    .map_err(|_| Error::Other("invalid format() width".to_owned()))?,
            )
        } else {
            None
        };

        if idx < chars.len() && chars[idx] == '.' {
            return Err(format_specifier_error('.'));
        }
        if idx >= chars.len() {
            return Err(Error::Other(
                "unterminated format() type specifier".to_owned(),
            ));
        }

        let specifier = chars[idx];
        idx += 1;
        if !matches!(specifier, 's' | 'I' | 'L') {
            return Err(format_specifier_error(specifier));
        }

        let argument_index = match positional {
            Some(value) => {
                next_arg_index = value.saturating_add(1);
                value
            }
            None => {
                let value = next_arg_index;
                next_arg_index += 1;
                value
            }
        };
        let argument = format_args
            .get(argument_index)
            .ok_or_else(|| Error::Other("too few arguments for format()".to_owned()))?;
        let mut rendered = format_argument(argument, specifier)?;

        if let Some(width) = width {
            let rendered_len = rendered.chars().count();
            if rendered_len < width {
                let padding = " ".repeat(width - rendered_len);
                if left_align {
                    rendered.push_str(&padding);
                } else {
                    rendered = format!("{padding}{rendered}");
                }
            }
        }

        out.push_str(&rendered);
        check_output_byte_size(out.len())?;
    }

    Ok(StoredValue::Text(out))
}

fn eval_trunc_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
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
            Ok(StoredValue::Float64((value * factor).trunc() / factor))
        }
        StoredValue::Int32(value) => Ok(StoredValue::Int32(value)),
        StoredValue::Int64(value) => Ok(StoredValue::Int64(value)),
        _ => Ok(StoredValue::Null),
    }
}

fn eval_float64_unary_math_function<F>(
    function_name: &str,
    args: Vec<StoredValue>,
    f: F,
) -> Result<StoredValue>
where
    F: FnOnce(f64) -> f64,
{
    eval_unary_function(function_name, args, |value| {
        match numeric_value_as_f64(value)? {
            Some(value) => Ok(StoredValue::Float64(f(value))),
            None => Ok(StoredValue::Null),
        }
    })
}

fn pg_like_cbrt(value: f64) -> f64 {
    if value == 0.0 {
        0.0
    } else {
        value.signum() * ((value.abs().ln() / 3.0).exp())
    }
}

fn eval_power_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let base = numeric_value_as_f64(iter.next().unwrap())?;
    let exponent = numeric_value_as_f64(iter.next().unwrap())?;
    match (base, exponent) {
        (Some(base), Some(exponent)) => Ok(StoredValue::Float64(base.powf(exponent))),
        _ => Ok(StoredValue::Null),
    }
}

fn eval_mod_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let left = iter.next().unwrap();
    let right = iter.next().unwrap();

    match (left, right) {
        (StoredValue::Int32(left), StoredValue::Int32(right)) if right != 0 => {
            Ok(StoredValue::Int32(left % right))
        }
        (StoredValue::Int64(left), StoredValue::Int64(right)) if right != 0 => {
            Ok(StoredValue::Int64(left % right))
        }
        (StoredValue::Float64(left), StoredValue::Float64(right)) => {
            Ok(StoredValue::Float64(left % right))
        }
        _ => Ok(StoredValue::Null),
    }
}

fn eval_sign_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() != 1 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 1 arg, got {}",
            function_name,
            args.len()
        )));
    }

    match args.into_iter().next().unwrap() {
        StoredValue::Int32(value) => Ok(StoredValue::Float64(if value > 0 {
            1
        } else if value < 0 {
            -1
        } else {
            0
        } as f64)),
        StoredValue::Int64(value) => Ok(StoredValue::Float64(if value > 0 {
            1
        } else if value < 0 {
            -1
        } else {
            0
        } as f64)),
        StoredValue::Float64(value) => Ok(StoredValue::Float64(if value > 0.0 {
            1.0
        } else if value < 0.0 {
            -1.0
        } else {
            0.0
        })),
        StoredValue::Numeric(value) => {
            let sign = if stored_decimal_is_zero(&value) {
                "0"
            } else if value.negative {
                "-1"
            } else {
                "1"
            };
            Ok(StoredValue::Numeric(parse_stored_decimal(sign)?))
        }
        _ => Ok(StoredValue::Null),
    }
}

fn eval_atan2_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let y = numeric_value_as_f64(iter.next().unwrap())?;
    let x = numeric_value_as_f64(iter.next().unwrap())?;
    match (y, x) {
        (Some(y), Some(x)) => Ok(StoredValue::Float64(y.atan2(x))),
        _ => Ok(StoredValue::Null),
    }
}

fn eval_hashtext_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    eval_unary_function(function_name, args, |value| {
        let text = match value {
            StoredValue::Text(text) => text,
            StoredValue::Null => return Ok(StoredValue::Null),
            _ => return Ok(StoredValue::Null),
        };
        Ok(StoredValue::Int32(pg_hash_bytes(text.as_bytes()) as i32))
    })
}

fn pg_hash_mix(a: &mut u32, b: &mut u32, c: &mut u32) {
    *a = a.wrapping_sub(*c);
    *a ^= c.rotate_left(4);
    *c = c.wrapping_add(*b);
    *b = b.wrapping_sub(*a);
    *b ^= a.rotate_left(6);
    *a = a.wrapping_add(*c);
    *c = c.wrapping_sub(*b);
    *c ^= b.rotate_left(8);
    *b = b.wrapping_add(*a);
    *a = a.wrapping_sub(*c);
    *a ^= c.rotate_left(16);
    *c = c.wrapping_add(*b);
    *b = b.wrapping_sub(*a);
    *b ^= a.rotate_left(19);
    *a = a.wrapping_add(*c);
    *c = c.wrapping_sub(*b);
    *c ^= b.rotate_left(4);
    *b = b.wrapping_add(*a);
}

fn pg_hash_final(a: &mut u32, b: &mut u32, c: &mut u32) {
    *c ^= *b;
    *c = c.wrapping_sub(b.rotate_left(14));
    *a ^= *c;
    *a = a.wrapping_sub(c.rotate_left(11));
    *b ^= *a;
    *b = b.wrapping_sub(a.rotate_left(25));
    *c ^= *b;
    *c = c.wrapping_sub(b.rotate_left(16));
    *a ^= *c;
    *a = a.wrapping_sub(c.rotate_left(4));
    *b ^= *a;
    *b = b.wrapping_sub(a.rotate_left(14));
    *c ^= *b;
    *c = c.wrapping_sub(b.rotate_left(24));
}

fn pg_hash_bytes(bytes: &[u8]) -> u32 {
    let len = bytes.len() as u32;
    let mut a = 0x9e37_79b9_u32.wrapping_add(len).wrapping_add(3_923_095);
    let mut b = a;
    let mut c = a;
    let mut offset = 0usize;
    let mut remaining = bytes.len();

    while remaining >= 12 {
        a = a.wrapping_add(u32::from_le_bytes(
            bytes[offset..offset + 4].try_into().unwrap(),
        ));
        b = b.wrapping_add(u32::from_le_bytes(
            bytes[offset + 4..offset + 8].try_into().unwrap(),
        ));
        c = c.wrapping_add(u32::from_le_bytes(
            bytes[offset + 8..offset + 12].try_into().unwrap(),
        ));
        pg_hash_mix(&mut a, &mut b, &mut c);
        offset += 12;
        remaining -= 12;
    }

    let tail = &bytes[offset..];
    match remaining {
        11 => c = c.wrapping_add((tail[10] as u32) << 24),
        _ => {}
    }
    match remaining {
        10 | 11 => c = c.wrapping_add((tail[9] as u32) << 16),
        _ => {}
    }
    match remaining {
        9..=11 => c = c.wrapping_add((tail[8] as u32) << 8),
        _ => {}
    }
    match remaining {
        8..=11 => b = b.wrapping_add((tail[7] as u32) << 24),
        _ => {}
    }
    match remaining {
        7..=11 => b = b.wrapping_add((tail[6] as u32) << 16),
        _ => {}
    }
    match remaining {
        6..=11 => b = b.wrapping_add((tail[5] as u32) << 8),
        _ => {}
    }
    match remaining {
        5..=11 => b = b.wrapping_add(tail[4] as u32),
        _ => {}
    }
    match remaining {
        4..=11 => a = a.wrapping_add((tail[3] as u32) << 24),
        _ => {}
    }
    match remaining {
        3..=11 => a = a.wrapping_add((tail[2] as u32) << 16),
        _ => {}
    }
    match remaining {
        2..=11 => a = a.wrapping_add((tail[1] as u32) << 8),
        _ => {}
    }
    if remaining >= 1 {
        a = a.wrapping_add(tail[0] as u32);
    }

    pg_hash_final(&mut a, &mut b, &mut c);
    c
}

fn eval_width_bucket_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() != 4 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 4 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let operand = numeric_value_as_f64_strict(function_name, "operand", iter.next().unwrap())?;
    let low = numeric_value_as_f64_strict(function_name, "lower_bound", iter.next().unwrap())?;
    let high = numeric_value_as_f64_strict(function_name, "upper_bound", iter.next().unwrap())?;
    let count = integer_value_as_i32(function_name, "count", iter.next().unwrap())?;
    let (Some(operand), Some(low), Some(high), Some(count)) = (operand, low, high, count) else {
        return Ok(StoredValue::Null);
    };

    if !operand.is_finite() || !low.is_finite() || !high.is_finite() {
        return Err(Error::Other(format!(
            "DB9 function '{}' arguments must be finite",
            function_name
        )));
    }
    if count <= 0 {
        return Err(Error::Other(format!(
            "DB9 function '{}' count must be greater than zero",
            function_name
        )));
    }
    if low == high {
        return Err(Error::Other(format!(
            "DB9 function '{}' lower_bound and upper_bound must not be equal",
            function_name
        )));
    }

    let count_f64 = f64::from(count);
    let bucket = if low < high {
        if operand < low {
            0
        } else if operand >= high {
            count + 1
        } else {
            ((operand - low) * count_f64 / (high - low)).floor() as i32 + 1
        }
    } else if operand > low {
        0
    } else if operand <= high {
        count + 1
    } else {
        ((low - operand) * count_f64 / (low - high)).floor() as i32 + 1
    };

    Ok(StoredValue::Int32(bucket))
}

fn eval_pi_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if !args.is_empty() {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 0 args, got {}",
            function_name,
            args.len()
        )));
    }
    Ok(StoredValue::Float64(std::f64::consts::PI))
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
    let out = match iter.next().unwrap() {
        StoredValue::Timestamp(timestamp) => {
            let dt = Utc
                .timestamp_millis_opt(timestamp)
                .single()
                .ok_or_else(|| Error::Other("invalid DB9 timestamp value".to_owned()))?;

            match field.as_str() {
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
            }
        }
        StoredValue::Interval(interval) => {
            extract_interval_date_part(function_name, &field, &interval)?
        }
        StoredValue::Null => return Ok(StoredValue::Null),
        _ => return Ok(StoredValue::Null),
    };

    Ok(StoredValue::Float64(out))
}

fn eval_date_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    eval_unary_function(function_name, args, |value| match value {
        StoredValue::Null => Ok(StoredValue::Null),
        StoredValue::Date(value) => Ok(StoredValue::Date(value)),
        StoredValue::Timestamp(value) => {
            timestamp_millis_to_date_days(value).map(StoredValue::Date)
        }
        StoredValue::Text(value) => parse_date_days(&value).map(StoredValue::Date),
        other => Err(Error::Other(format!(
            "DB9 function '{}' cannot convert {} to date",
            function_name,
            stored_value_pg_display_name(&other)
        ))),
    })
}

fn eval_make_date_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() != 3 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 3 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let year = integer_value_as_i32(function_name, "year", iter.next().unwrap())?;
    let month = integer_value_as_i32(function_name, "month", iter.next().unwrap())?;
    let day = integer_value_as_i32(function_name, "day", iter.next().unwrap())?;
    let (Some(year), Some(month), Some(day)) = (year, month, day) else {
        return Ok(StoredValue::Null);
    };

    let date =
        chrono::NaiveDate::from_ymd_opt(year, month as u32, day as u32).ok_or_else(|| {
            Error::Other(format!(
                "DB9 function '{}' date field value out of range",
                function_name
            ))
        })?;
    naive_date_to_days(date).map(StoredValue::Date)
}

fn eval_make_time_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() != 3 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 3 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let hour = integer_value_as_i32(function_name, "hour", iter.next().unwrap())?;
    let minute = integer_value_as_i32(function_name, "minute", iter.next().unwrap())?;
    let second = numeric_value_as_f64_strict(function_name, "second", iter.next().unwrap())?;
    let (Some(hour), Some(minute), Some(second)) = (hour, minute, second) else {
        return Ok(StoredValue::Null);
    };

    let (whole_seconds, micros) = split_seconds_field(function_name, second)?;
    let time = chrono::NaiveTime::from_hms_micro_opt(
        hour as u32,
        minute as u32,
        whole_seconds as u32,
        micros,
    )
    .ok_or_else(|| {
        Error::Other(format!(
            "DB9 function '{}' time field value out of range",
            function_name
        ))
    })?;
    Ok(StoredValue::Time(
        i64::from(time.num_seconds_from_midnight()) * 1_000_000
            + i64::from(time.nanosecond() / 1000),
    ))
}

fn eval_make_timestamp_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    if args.len() != 6 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 6 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let year = integer_value_as_i32(function_name, "year", iter.next().unwrap())?;
    let month = integer_value_as_i32(function_name, "month", iter.next().unwrap())?;
    let day = integer_value_as_i32(function_name, "day", iter.next().unwrap())?;
    let hour = integer_value_as_i32(function_name, "hour", iter.next().unwrap())?;
    let minute = integer_value_as_i32(function_name, "minute", iter.next().unwrap())?;
    let second = numeric_value_as_f64_strict(function_name, "second", iter.next().unwrap())?;
    let (Some(year), Some(month), Some(day), Some(hour), Some(minute), Some(second)) =
        (year, month, day, hour, minute, second)
    else {
        return Ok(StoredValue::Null);
    };

    let (whole_seconds, micros) = split_seconds_field(function_name, second)?;
    let timestamp = chrono::NaiveDate::from_ymd_opt(year, month as u32, day as u32)
        .and_then(|date| {
            date.and_hms_micro_opt(hour as u32, minute as u32, whole_seconds as u32, micros)
        })
        .ok_or_else(|| {
            Error::Other(format!(
                "DB9 function '{}' timestamp field value out of range",
                function_name
            ))
        })?;
    Ok(StoredValue::Timestamp(
        timestamp.and_utc().timestamp_millis(),
    ))
}

fn eval_to_timestamp_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() != 1 {
        return Err(Error::Other(format!(
            "DB9 function '{}' text+format form is not supported yet",
            function_name
        )));
    }

    let epoch_seconds =
        numeric_value_as_f64_strict(function_name, "epoch", args.into_iter().next().unwrap())?;
    let Some(epoch_seconds) = epoch_seconds else {
        return Ok(StoredValue::Null);
    };
    if !epoch_seconds.is_finite() {
        return Err(Error::Other(format!(
            "DB9 function '{}' epoch must be finite",
            function_name
        )));
    }

    let seconds = epoch_seconds.floor();
    let nanos = ((epoch_seconds - seconds) * 1_000_000_000.0).trunc() as u32;
    let dt = Utc
        .timestamp_opt(seconds as i64, nanos)
        .single()
        .ok_or_else(|| {
            Error::Other(format!(
                "DB9 function '{}' timestamp is out of range",
                function_name
            ))
        })?;
    Ok(StoredValue::Timestamp(dt.timestamp_millis()))
}

fn eval_make_interval_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() > 7 {
        return Err(Error::Other(format!(
            "DB9 function '{}' accepts at most 7 args, got {}",
            function_name,
            args.len()
        )));
    }

    let years = interval_field_i32(function_name, "years", args.get(0))?;
    let months = interval_field_i32(function_name, "months", args.get(1))?;
    let weeks = interval_field_i32(function_name, "weeks", args.get(2))?;
    let days = interval_field_i32(function_name, "days", args.get(3))?;
    let hours = interval_field_i32(function_name, "hours", args.get(4))?;
    let mins = interval_field_i32(function_name, "mins", args.get(5))?;
    let (Some(years), Some(months), Some(weeks), Some(days), Some(hours), Some(mins)) =
        (years, months, weeks, days, hours, mins)
    else {
        return Ok(StoredValue::Null);
    };

    let seconds = if args.len() >= 7 {
        let Some(value) = numeric_value_as_f64_named(function_name, "secs", args[6].clone())?
        else {
            return Ok(StoredValue::Null);
        };
        if !value.is_finite() {
            return Err(Error::Other(format!(
                "DB9 function '{}' secs must be finite",
                function_name
            )));
        }
        value
    } else {
        0.0
    };

    let months = years
        .checked_mul(12)
        .and_then(|value| value.checked_add(months))
        .ok_or_else(|| {
            Error::Other(format!(
                "DB9 function '{}' month fields overflowed",
                function_name
            ))
        })?;

    let mut millis = 0_i64;
    millis = checked_add_interval_millis(
        function_name,
        millis,
        i64::from(weeks),
        7 * 24 * 60 * 60 * 1000,
        "weeks",
    )?;
    millis = checked_add_interval_millis(
        function_name,
        millis,
        i64::from(days),
        24 * 60 * 60 * 1000,
        "days",
    )?;
    millis = checked_add_interval_millis(
        function_name,
        millis,
        i64::from(hours),
        60 * 60 * 1000,
        "hours",
    )?;
    millis =
        checked_add_interval_millis(function_name, millis, i64::from(mins), 60 * 1000, "mins")?;
    millis = millis
        .checked_add(seconds_to_interval_millis(function_name, seconds)?)
        .ok_or_else(|| Error::Other(format!("DB9 function '{}' secs overflowed", function_name)))?;

    Ok(StoredValue::Interval(StoredIntervalValue {
        months,
        millis,
    }))
}

fn eval_age_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    if args.iter().any(StoredValue::is_null) {
        return Ok(StoredValue::Null);
    }

    let end_ts = stored_value_to_naive_datetime(function_name, &args[0])?;
    let start_ts = stored_value_to_naive_datetime(function_name, &args[1])?;

    Ok(StoredValue::Interval(age_interval(
        function_name,
        end_ts,
        start_ts,
    )?))
}

fn eval_to_char_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let value = iter.next().unwrap();
    let pattern = match iter.next().unwrap() {
        StoredValue::Text(value) => value,
        StoredValue::Null => return Ok(StoredValue::Null),
        other => {
            return Err(Error::Other(format!(
                "DB9 function '{}' format must be text, got {}",
                function_name,
                stored_value_pg_display_name(&other)
            )));
        }
    };

    if matches!(value, StoredValue::Null) {
        return Ok(StoredValue::Null);
    }

    let dt = stored_value_to_naive_datetime(function_name, &value)?;
    let chrono_pattern = pattern
        .replace("HH24", "%H")
        .replace("YYYY", "%Y")
        .replace("MM", "%m")
        .replace("DD", "%d")
        .replace("MI", "%M")
        .replace("SS", "%S");
    Ok(StoredValue::Text(dt.format(&chrono_pattern).to_string()))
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

fn stored_value_to_string(value: &StoredValue) -> Result<String> {
    match value {
        StoredValue::Null => Ok("NULL".to_owned()),
        StoredValue::Boolean(value) => Ok(value.to_string()),
        StoredValue::Int32(value) => Ok(value.to_string()),
        StoredValue::Int64(value) => Ok(value.to_string()),
        StoredValue::Float64(value) => Ok(value.to_string()),
        StoredValue::Text(value) => Ok(value.clone()),
        StoredValue::Bytes(value) => Ok(format!("{value:?}")),
        StoredValue::Timestamp(value) => Ok(value.to_string()),
        StoredValue::Numeric(value) => Ok(stored_decimal_to_string(value)),
        other => Err(Error::Other(format!(
            "DB9 string formatting for {} is not supported yet",
            other.kind_name()
        ))),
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
        StoredValue::Time(_) => "time",
        StoredValue::Date(_) => "date",
        StoredValue::Interval(_) => "interval",
        StoredValue::Numeric(_) => "numeric",
        _ => "unknown",
    }
}

fn stored_value_matches_type_kind(value: &StoredValue, kind: Db9TypeKind) -> bool {
    matches!(
        (value, kind),
        (StoredValue::Boolean(_), Db9TypeKind::Db9TypeKindBoolean)
            | (StoredValue::Int32(_), Db9TypeKind::Db9TypeKindInt32)
            | (StoredValue::Int64(_), Db9TypeKind::Db9TypeKindInt64)
            | (StoredValue::Float64(_), Db9TypeKind::Db9TypeKindFloat64)
            | (StoredValue::Text(_), Db9TypeKind::Db9TypeKindText)
            | (StoredValue::Text(_), Db9TypeKind::Db9TypeKindName)
            | (StoredValue::Text(_), Db9TypeKind::Db9TypeKindVarchar)
            | (StoredValue::Timestamp(_), Db9TypeKind::Db9TypeKindTimestamp)
            | (StoredValue::Time(_), Db9TypeKind::Db9TypeKindTime)
            | (StoredValue::Date(_), Db9TypeKind::Db9TypeKindDate)
            | (StoredValue::Interval(_), Db9TypeKind::Db9TypeKindInterval)
            | (StoredValue::Numeric(_), Db9TypeKind::Db9TypeKindNumeric)
    )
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
    })
}

fn stored_decimal_to_string(decimal: &StoredDecimal) -> String {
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
    stored_decimal_mantissa(decimal) == 0
}

fn stored_decimal_to_f64(decimal: &StoredDecimal) -> Result<f64> {
    stored_decimal_to_string(decimal)
        .parse::<f64>()
        .map_err(|_| Error::Other("DB9 numeric value is out of range for f64".to_owned()))
}

fn extract_interval_date_part(
    function_name: &str,
    field: &str,
    interval: &StoredIntervalValue,
) -> Result<f64> {
    const MILLIS_PER_MINUTE: i64 = 60 * 1000;
    const MILLIS_PER_HOUR: i64 = 60 * MILLIS_PER_MINUTE;
    const MILLIS_PER_DAY: i64 = 24 * MILLIS_PER_HOUR;

    let days = interval.millis / MILLIS_PER_DAY;
    let remaining_after_days = interval.millis % MILLIS_PER_DAY;
    let hours = remaining_after_days / MILLIS_PER_HOUR;
    let remaining_after_hours = remaining_after_days % MILLIS_PER_HOUR;
    let minutes = remaining_after_hours / MILLIS_PER_MINUTE;
    let remaining_after_minutes = remaining_after_hours % MILLIS_PER_MINUTE;
    let seconds = remaining_after_minutes as f64 / 1000.0;

    match field {
        "YEAR" => Ok((interval.months / 12) as f64),
        "MONTH" => Ok((interval.months % 12) as f64),
        "DAY" => Ok(days as f64),
        "HOUR" => Ok(hours as f64),
        "MINUTE" => Ok(minutes as f64),
        "SECOND" => Ok(seconds),
        "EPOCH" => {
            let approx_millis = i64::from(interval.months) * 30 * MILLIS_PER_DAY + interval.millis;
            Ok(approx_millis as f64 / 1000.0)
        }
        _ => Err(Error::Other(format!(
            "DB9 function '{}' does not support field '{}'",
            function_name, field
        ))),
    }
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

fn split_seconds_field(function_name: &str, seconds: f64) -> Result<(i32, u32)> {
    if !seconds.is_finite() || !(0.0..60.0).contains(&seconds) {
        return Err(Error::Other(format!(
            "DB9 function '{}' second field value out of range",
            function_name
        )));
    }

    let whole_seconds = seconds.trunc() as i32;
    let micros = ((seconds - f64::from(whole_seconds)) * 1_000_000.0).trunc() as u32;
    Ok((whole_seconds, micros))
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
            StoredValue::Text(text) => Ok(quote_ident_string(text)),
            other => Ok(quote_ident_string(&stored_value_to_string(other)?)),
        },
        'L' => match value {
            StoredValue::Null => Ok("NULL".to_owned()),
            StoredValue::Text(text) => Ok(quote_literal_string(text)),
            other => Ok(quote_literal_string(&stored_value_to_string(other)?)),
        },
        _ => Err(format_specifier_error(specifier)),
    }
}

fn format_specifier_error(specifier: char) -> Error {
    Error::Other(format!(
        "unrecognized format() type specifier \"{specifier}\"\nHINT:  For a single \"%\" use \"%%\"."
    ))
}

fn quote_literal_string(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

fn quote_ident_string(ident: &str) -> String {
    let needs_quote = ident.is_empty() || !is_simple_unquoted_ident(ident) || is_sql_keyword(ident);
    if needs_quote {
        format!("\"{}\"", ident.replace('"', "\"\""))
    } else {
        ident.to_owned()
    }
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
    let upper = ident.to_ascii_uppercase();
    PG_NON_UNRESERVED_KEYWORDS
        .binary_search(&upper.as_str())
        .is_ok()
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
        (StoredValue::Time(left), StoredValue::Time(right)) => left == right,
        (StoredValue::Date(left), StoredValue::Date(right)) => left == right,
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
        (StoredValue::Time(left), StoredValue::Time(right)) => left.cmp(right),
        (StoredValue::Date(left), StoredValue::Date(right)) => left.cmp(right),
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
        return Ok(match expected_type.get_kind() {
            Db9TypeKind::Db9TypeKindNumeric => {
                StoredValue::Numeric(parse_stored_decimal(value.get_text_value())?)
            }
            _ => StoredValue::Text(value.get_text_value().to_owned()),
        });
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
    let dt = Utc
        .timestamp_millis_opt(ts_millis)
        .single()
        .ok_or_else(|| Error::Other("invalid DB9 timestamp value".to_owned()))?;
    naive_date_to_days(dt.date_naive())
}

fn parse_date_days(value: &str) -> Result<i32> {
    let date = chrono::NaiveDate::parse_from_str(value.trim(), "%Y-%m-%d")
        .map_err(|_| Error::Other(format!("invalid DB9 date literal '{value}'")))?;
    naive_date_to_days(date)
}

fn date_days_to_timestamp_millis(days: i32) -> Result<i64> {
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

        if self.req.has_aggregate() {
            return self.handle_partial_aggregate_request().await;
        }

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

    async fn handle_partial_aggregate_request(&mut self) -> Result<MemoryTraceGuard<Response>> {
        let aggregate_specs = self
            .req
            .get_aggregate()
            .get_aggregates()
            .iter()
            .cloned()
            .collect::<Vec<_>>();
        let group_key_exprs = self
            .req
            .get_aggregate()
            .get_group_keys()
            .iter()
            .cloned()
            .collect::<Vec<_>>();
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
        let mut out = Db9SelectResponse::default();
        let uses_index_row_fetch = self.uses_index_row_fetch();

        loop {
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

            if let Some(states) = states.as_mut() {
                for (state, spec) in states.iter_mut().zip(aggregate_specs.iter()) {
                    record_db9_eval_error(&self.metric_ctx, "aggregate", state.update(spec, &row))?;
                }
            } else {
                let group_values = group_key_exprs
                    .iter()
                    .map(|expr| eval_expr(expr, &row))
                    .collect::<Result<Vec<_>>>()
                    .map_err(|err| {
                        observe_db9_eval_error(&self.metric_ctx, "group_key", &err);
                        err
                    })?;
                let group_key = record_db9_eval_error(
                    &self.metric_ctx,
                    "group_key_encode",
                    encode_stored_group_key(&group_values),
                )?;
                if !groups.contains_key(&group_key) {
                    let group_state = record_db9_eval_error(
                        &self.metric_ctx,
                        "group_state_init",
                        PartialAggregateGroupState::new(&aggregate_specs, group_values.clone()),
                    )?;
                    groups.insert(group_key.clone(), group_state);
                }
                let group_state = groups.get_mut(&group_key).ok_or_else(|| {
                    Error::Other("DB9 aggregate group state is missing".to_owned())
                })?;
                for (state, spec) in group_state.states.iter_mut().zip(aggregate_specs.iter()) {
                    record_db9_eval_error(&self.metric_ctx, "aggregate", state.update(spec, &row))?;
                }
            }
        }

        if let Some(states) = states {
            out.mut_rows().push(record_db9_eval_error(
                &self.metric_ctx,
                "aggregate_projection",
                encode_partial_aggregate_row(&self.req, states),
            )?);
        } else {
            for group_state in groups.into_values() {
                out.mut_rows().push(record_db9_eval_error(
                    &self.metric_ctx,
                    "aggregate_projection",
                    encode_partial_aggregate_group_row(
                        &self.req,
                        &group_state.group_values,
                        group_state.states,
                    ),
                )?);
            }
        }
        let returned_rows = out.get_rows().len() as u64;
        let stats = out.mut_stats();
        stats.set_returned_rows(returned_rows);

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
