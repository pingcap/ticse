// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cmp::Ordering,
    collections::HashMap,
    convert::{TryFrom, TryInto},
    sync::Arc,
    time::Instant,
};

use api_version::{ApiV1, ApiV2};
use async_trait::async_trait;
use chrono::{Datelike, TimeZone, Timelike, Utc};
use kvproto::{
    coprocessor::{KeyRange, Response},
    db9_coprocessor::{
        Db9AggregateMode, Db9BinaryOp, Db9CastExpr, Db9DagRequest, Db9Expr, Db9Expr_oneof_expr,
        Db9FuncCallExpr, Db9IndexInfo, Db9NamedExpr, Db9Null, Db9Row, Db9ScanKind,
        Db9SelectResponse, Db9TableInfo, Db9Type, Db9TypeKind, Db9UnaryOp, Db9Value,
    },
    kvrpcpb,
};
use protobuf::Message;
use serde::Deserialize;
use tidb_query_common::{
    execute_stats::ExecSummary,
    storage::{
        scanner::{RangesScanner, RangesScannerOptions},
        FindRegionResult, Range, RegionStorageAccessor, StateRole, StubAccessor,
    },
    util::convert_to_prefix_next,
};
use tikv_alloc::trace::MemoryTraceGuard;
use tikv_util::{
    metrics::{ThrottleType, NON_TXN_COMMAND_THROTTLE_TIME_COUNTER_VEC_STATIC},
    quota_limiter::QuotaLimiter,
};
use txn_types::Key;

use crate::{
    coprocessor::{
        dag::TikvStorage, scan_limiter::ScanLimiterRef, Error, ReqContext, RequestHandler, Result,
    },
    storage::{txn::CloudStore, Snapshot, Statistics, Store},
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
const INDEX_SCAN_ROW_FETCH_LOCAL_SI_ONLY: &str =
    "DB9 index scan row fetch only supports plain local SI requests";
const INDEX_SCAN_CROSS_REGION_UNSUPPORTED: &str =
    "DB9 index scan does not support cross-region row fetch";
const INDEX_SCAN_SOURCE_REGION_ROW_FETCH_FAILED: &str = "DB9 index scan source-region row fetch returned no row; cross-region row fetch is unsupported and inconsistent index entries are not distinguished";
const TABLE_SCAN_REQUIRED: &str = "DB9 table scan kind is required for engine MVP";
const DB9_AGGREGATE_LIMIT_UNSUPPORTED: &str = "DB9 aggregate requests do not support LIMIT";
const DB9_AGGREGATE_PROJECTION_UNSUPPORTED: &str =
    "DB9 aggregate requests do not support projection lists";
const DB9_JSONB_BINARY_MAGIC: &[u8] = b"\0db9jb1";
const MAX_DB9_REGEX_CACHE_SIZE: usize = 256;
const DB9_SQRT_NEGATIVE_MESSAGE: &str = "cannot take square root of a negative number";
const DB9_LOG_NEGATIVE_MESSAGE: &str = "cannot take logarithm of a negative number";
const DB9_LOG_ZERO_MESSAGE: &str = "cannot take logarithm of zero";
const DB9_POWER_COMPLEX_MESSAGE: &str =
    "a negative number raised to a non-integer power yields a complex result";
const DB9_POWER_ZERO_NEGATIVE_MESSAGE: &str = "zero raised to a negative power is undefined";

static DB9_REGEX_CACHE: std::sync::LazyLock<dashmap::DashMap<String, regex::Regex>> =
    std::sync::LazyLock::new(dashmap::DashMap::new);

fn validate_codec_version(codec_version: u32) -> Result<()> {
    if codec_version != DB9_CODEC_VERSION {
        return Err(Error::Other(format!(
            "unsupported DB9 codec_version {}, expected {}",
            codec_version, DB9_CODEC_VERSION
        )));
    }
    Ok(())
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
                "{INDEX_SCAN_SOURCE_REGION_ROW_FETCH_FAILED}; db_id={} table_id={} index_id={} index_key={} index_value={} pk_bytes={} row_key={} snapshot_row_key={}",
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
        } => {
            if let Some(original_region_id) = accessor.get_original_region_id() {
                if region.get_id() != original_region_id {
                    return Err(Error::Other(format!(
                        "{INDEX_SCAN_CROSS_REGION_UNSUPPORTED}: original_region_id={} target_region_id={} row_key={}",
                        original_region_id,
                        region.get_id(),
                        hex::encode(table_row_key),
                    )));
                }
            }
            region
        }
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
            stored_array_text(values, data_type.get_elem_type())
        }
        (StoredValue::Numeric(value), Db9TypeKind::Db9TypeKindNumeric) => {
            Ok(stored_decimal_to_string(value))
        }
        (other, _) => stored_value_to_string(other),
    }
}

fn stored_array_text(values: &[StoredValue], elem_type: &Db9Type) -> Result<String> {
    let rendered = values
        .iter()
        .map(|value| {
            if matches!(value, StoredValue::Null) {
                return Ok("NULL".to_owned());
            }
            let raw = stored_scalar_text(value, elem_type)?;
            if db9_array_text_needs_quotes(&raw) {
                Ok(format!("\"{}\"", escape_db9_array_text(&raw)))
            } else {
                Ok(raw)
            }
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(format!("{{{}}}", rendered.join(",")))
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
                out.set_text_value(stored_array_text(&values, data_type.get_elem_type())?);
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
        StoredValue::Numeric(StoredDecimal {
            lo,
            mid,
            hi,
            negative,
            scale,
        }) => match data_type.get_kind() {
            Db9TypeKind::Db9TypeKindNumeric => {
                out.set_text_value(stored_decimal_to_string(&StoredDecimal {
                    lo,
                    mid,
                    hi,
                    negative,
                    scale,
                }))
            }
            other => {
                return Err(Error::Other(format!(
                    "DB9 numeric value cannot be encoded as {:?} (lo={lo}, mid={mid}, hi={hi}, negative={negative}, scale={scale})",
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
    let mut quoted = false;
    let mut escape_next = false;

    for ch in inner.chars() {
        if escape_next {
            current.push(ch);
            escape_next = false;
            continue;
        }

        match ch {
            '\\' if in_quotes => escape_next = true,
            '"' => {
                if !in_quotes && current.trim().is_empty() {
                    quoted = true;
                }
                in_quotes = !in_quotes;
            }
            ',' if !in_quotes => {
                result.push((current.trim().to_owned(), quoted));
                current.clear();
                quoted = false;
            }
            other => current.push(other),
        }
    }

    if !current.is_empty() || inner.ends_with(',') || quoted {
        result.push((current.trim().to_owned(), quoted));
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
                        decode_text_wire_value(&item, expected_type.get_elem_type())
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
    let parsed: serde_json::Value = serde_json::from_str(value)
        .map_err(|err| Error::Other(format!("invalid DB9 jsonb payload '{value}': {err}")))?;
    let payload = rmp_serde::to_vec(&parsed)
        .map_err(|err| Error::Other(format!("failed to serialize DB9 jsonb payload: {err}")))?;
    let mut encoded = Vec::with_capacity(DB9_JSONB_BINARY_MAGIC.len() + payload.len());
    encoded.extend_from_slice(DB9_JSONB_BINARY_MAGIC);
    encoded.extend_from_slice(&payload);
    Ok(encoded)
}

fn decode_jsonb_wire_bytes(value: &[u8]) -> Result<String> {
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
    assert!(err
        .to_string()
        .contains("unsupported DB9 codec_version 0, expected 1"));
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
fn row_fetch_rejects_cross_region_storage_accessor() {
    let raw_key = b"d_\0\0\0\0\0\0\0\x01_t_demo".to_vec();
    let accessor = FixtureRegionStorageAccessor {
        raw_key: raw_key.clone(),
        region: kvproto::metapb::Region {
            id: 8,
            ..Default::default()
        },
        original_region_id: Some(7),
        data: Default::default(),
    };

    let err = futures::executor::block_on(fetch_row_from_region_storage(&accessor, &raw_key))
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("DB9 index scan does not support cross-region row fetch"),
        "unexpected err: {}",
        err
    );
}

#[cfg(test)]
#[test]
fn response_size_tracker_matches_protobuf_compute_size() {
    let mut response = Db9SelectResponse::default();
    response.mut_stats().set_scanned_keys(3);
    response.mut_stats().set_scanned_rows(2);
    response.mut_stats().set_decoded_rows(2);
    response.mut_stats().set_returned_rows(2);

    let mut tracker = Db9ResponseSizeTracker::default();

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
fn test_db9_int64_const_expr(value: i64) -> Db9Expr {
    let mut expr = Db9Expr::default();
    expr.set_return_type(test_db9_type(Db9TypeKind::Db9TypeKindInt64));
    let mut constant = kvproto::db9_coprocessor::Db9ConstantExpr::default();
    let mut wire = Db9Value::default();
    wire.set_int64_value(value);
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
fn parse_db9_array_text_items_preserves_quoted_empty_final_element() {
    assert_eq!(
        parse_db9_array_text_items("{\"\"}").unwrap(),
        vec![(String::new(), true)]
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
    assert!(jsonb.get_bytes_value().starts_with(DB9_JSONB_BINARY_MAGIC));
    assert_eq!(
        decode_jsonb_wire_bytes(jsonb.get_bytes_value()).unwrap(),
        "{\"a\":1}"
    );

    let mut uuid_wire = Db9Value::default();
    uuid_wire.set_bytes_value([0x44; 16].to_vec());
    assert_eq!(
        decode_wire_value(&uuid_wire, &test_db9_type(Db9TypeKind::Db9TypeKindUuid)).unwrap(),
        StoredValue::Uuid([0x44; 16])
    );

    let mut jsonb_wire = Db9Value::default();
    jsonb_wire.set_bytes_value(encode_jsonb_wire_bytes("{\"b\":2,\"a\":1}").unwrap());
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
        eval_sha256_function("sha256", vec![StoredValue::Text("hello".to_owned())]).unwrap(),
        StoredValue::Bytes(
            hex::decode("2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824")
                .unwrap()
        )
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
                StoredValue::Text("QQ=Q".to_owned()),
                StoredValue::Text("base64".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Bytes(vec![b'A'])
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
fn encoding_and_hashing_functions_preserve_pg_error_surface() {
    assert_eq!(
        eval_decode_function(
            "decode",
            vec![
                StoredValue::Text("zz".to_owned()),
                StoredValue::Text("hex".to_owned()),
            ],
        )
        .unwrap_err()
        .to_string(),
        "invalid hexadecimal digit: \"z\""
    );
    assert_eq!(
        eval_decode_function(
            "decode",
            vec![
                StoredValue::Text("f".to_owned()),
                StoredValue::Text("hex".to_owned()),
            ],
        )
        .unwrap_err()
        .to_string(),
        "invalid hexadecimal data: odd number of digits"
    );
    assert_eq!(
        eval_decode_function(
            "decode",
            vec![
                StoredValue::Text("\\x61".to_owned()),
                StoredValue::Text("hex".to_owned()),
            ],
        )
        .unwrap_err()
        .to_string(),
        "invalid hexadecimal digit: \"\\\\\""
    );
    assert_eq!(
        eval_decode_function(
            "decode",
            vec![
                StoredValue::Text("***".to_owned()),
                StoredValue::Text("base64".to_owned()),
            ],
        )
        .unwrap_err()
        .to_string(),
        "invalid symbol \"*\" found while decoding base64 sequence"
    );
    assert_eq!(
        eval_decode_function(
            "decode",
            vec![
                StoredValue::Text("QQ=".to_owned()),
                StoredValue::Text("base64".to_owned()),
            ],
        )
        .unwrap_err()
        .to_string(),
        "invalid base64 end sequence"
    );
    assert_eq!(
        eval_decode_function(
            "decode",
            vec![
                StoredValue::Text("Q=Q=".to_owned()),
                StoredValue::Text("base64".to_owned()),
            ],
        )
        .unwrap_err()
        .to_string(),
        "unexpected \"=\" while decoding base64 sequence"
    );
    assert_eq!(
        eval_encode_function(
            "encode",
            vec![
                StoredValue::Text("hello".to_owned()),
                StoredValue::Text("bogus".to_owned()),
            ],
        )
        .unwrap_err()
        .to_string(),
        "unrecognized encoding: \"bogus\""
    );
    assert_eq!(
        eval_encode_function(
            "encode",
            vec![
                StoredValue::Text("hello".to_owned()),
                StoredValue::Text(" hex ".to_owned()),
            ],
        )
        .unwrap_err()
        .to_string(),
        "unrecognized encoding: \" hex \""
    );
    assert_eq!(
        eval_decode_function(
            "decode",
            vec![
                StoredValue::Text("616263".to_owned()),
                StoredValue::Text(" hex ".to_owned()),
            ],
        )
        .unwrap_err()
        .to_string(),
        "unrecognized encoding: \" hex \""
    );
    assert_eq!(
        eval_decode_function(
            "decode",
            vec![
                StoredValue::Text("***".to_owned()),
                StoredValue::Text(" BASE64 ".to_owned()),
            ],
        )
        .unwrap_err()
        .to_string(),
        "unrecognized encoding: \" BASE64 \""
    );
    assert_eq!(
        eval_digest_function(
            "digest",
            vec![
                StoredValue::Text("hello".to_owned()),
                StoredValue::Text("bogus".to_owned()),
            ],
        )
        .unwrap_err()
        .to_string(),
        "Cannot use \"bogus\": No such hash algorithm"
    );
    assert_eq!(
        eval_digest_function(
            "digest",
            vec![
                StoredValue::Text("hello".to_owned()),
                StoredValue::Text(" sha256 ".to_owned()),
            ],
        )
        .unwrap_err()
        .to_string(),
        "Cannot use \" sha256 \": No such hash algorithm"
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
        eval_regexp_match_function(
            "regexp_match",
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
    assert_eq!(
        eval_regex_predicate_function(
            "__db9_regex_match",
            vec![
                StoredValue::Text("abc".to_owned()),
                StoredValue::Text("[".to_owned()),
            ],
            false,
            false,
        )
        .unwrap_err()
        .to_string(),
        "invalid regular expression: brackets [] not balanced"
    );
    assert_eq!(
        eval_regexp_replace_function(
            "regexp_replace",
            vec![
                StoredValue::Text("abc".to_owned()),
                StoredValue::Text("a".to_owned()),
                StoredValue::Text("x".to_owned()),
                StoredValue::Text("z".to_owned()),
            ],
        )
        .unwrap_err()
        .to_string(),
        "invalid regular expression option: \"z\""
    );
    assert_eq!(
        eval_regexp_match_function(
            "regexp_match",
            vec![
                StoredValue::Text("ab".to_owned()),
                StoredValue::Text("a b".to_owned()),
                StoredValue::Text("g".to_owned()),
            ],
        )
        .unwrap_err()
        .to_string(),
        "regexp_match() does not support the \"global\" option"
    );
    assert_eq!(
        eval_regexp_replace_function(
            "regexp_replace",
            vec![
                StoredValue::Text("abc".to_owned()),
                StoredValue::Text("([".to_owned()),
                StoredValue::Null,
            ],
        )
        .unwrap(),
        StoredValue::Null
    );
    assert_eq!(
        eval_regexp_replace_function(
            "regexp_replace",
            vec![
                StoredValue::Text("Ab".to_owned()),
                StoredValue::Text("a b".to_owned()),
                StoredValue::Text("X".to_owned()),
                StoredValue::Text("ix".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Text("X".to_owned())
    );
    assert_eq!(
        eval_regexp_split_to_array_function(
            "regexp_split_to_array",
            vec![StoredValue::Text("a,b".to_owned()), StoredValue::Null],
        )
        .unwrap(),
        StoredValue::Null
    );
    assert_eq!(
        eval_regexp_split_to_array_function(
            "regexp_split_to_array",
            vec![
                StoredValue::Text("a,b".to_owned()),
                StoredValue::Text("([".to_owned()),
                StoredValue::Null,
            ],
        )
        .unwrap(),
        StoredValue::Null
    );
    assert_eq!(
        eval_regexp_split_to_array_function(
            "regexp_split_to_array",
            vec![
                StoredValue::Text("Ab".to_owned()),
                StoredValue::Text("a b".to_owned()),
                StoredValue::Text("ix".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Array(vec![
            StoredValue::Text(String::new()),
            StoredValue::Text(String::new()),
        ])
    );
    assert_eq!(
        eval_regexp_split_to_array_function(
            "regexp_split_to_array",
            vec![
                StoredValue::Text("ab".to_owned()),
                StoredValue::Text("a b".to_owned()),
                StoredValue::Text("g".to_owned()),
            ],
        )
        .unwrap_err()
        .to_string(),
        "regexp_split_to_array() does not support the \"global\" option"
    );
}

#[cfg(test)]
#[test]
fn operator_internal_functions_match_pg_semantics() {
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
    let err = eval_shift_function(
        "__db9_shl",
        vec![StoredValue::Int32(1), StoredValue::Int32(32)],
        "<<",
        true,
    )
    .unwrap_err();
    assert!(err.to_string().contains("shift count 32 out of range"));
}

#[cfg(test)]
#[test]
fn json_functions_support_basic_cases() {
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
        StoredValue::Jsonb("[1,2,42]".to_owned())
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
            "__db9_json_hash_minus",
            vec![
                StoredValue::Jsonb("[1,2,3]".to_owned()),
                StoredValue::Text("{1}".to_owned()),
            ],
            InternalJsonAccessOp::HashMinus,
        )
        .unwrap(),
        StoredValue::Jsonb("[1,3]".to_owned())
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
}

#[cfg(test)]
#[test]
fn array_functions_match_pg_edge_cases() {
    let mut text_array_arg = Db9Expr::default();
    let mut text_array_type = test_db9_type(Db9TypeKind::Db9TypeKindArray);
    text_array_type.set_elem_type(test_db9_type(Db9TypeKind::Db9TypeKindText));
    text_array_arg.set_return_type(text_array_type);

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
        eval_array_to_string_function(
            "array_to_string",
            &[text_array_arg.clone()],
            vec![
                StoredValue::Array(vec![
                    StoredValue::Text("a".to_owned()),
                    StoredValue::Null,
                    StoredValue::Text("b".to_owned()),
                ]),
                StoredValue::Null,
            ],
        )
        .unwrap(),
        StoredValue::Null
    );
    assert_eq!(
        eval_array_to_string_function(
            "array_to_string",
            &[text_array_arg],
            vec![
                StoredValue::Array(vec![
                    StoredValue::Text("a".to_owned()),
                    StoredValue::Null,
                    StoredValue::Text("b".to_owned()),
                ]),
                StoredValue::Text(",".to_owned()),
                StoredValue::Null,
            ],
        )
        .unwrap(),
        StoredValue::Text("a,b".to_owned())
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
            &test_db9_func_call(
                "starts_with",
                vec![
                    test_db9_text_const_expr("alphabet"),
                    test_db9_text_const_expr("alpha"),
                ],
            ),
            &row,
        )
        .unwrap(),
        StoredValue::Boolean(true)
    );
    assert_eq!(
        eval_function_call(
            &test_db9_func_call("to_hex", vec![test_db9_int64_const_expr(-1)]),
            &row,
        )
        .unwrap(),
        StoredValue::Text("ffffffffffffffff".to_owned())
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
        eval_to_hex_function("to_hex", vec![StoredValue::Int32(42)]).unwrap(),
        StoredValue::Text("2a".to_owned())
    );
    assert_eq!(
        eval_to_hex_function("to_hex", vec![StoredValue::Int32(-1)]).unwrap(),
        StoredValue::Text("ffffffff".to_owned())
    );
    assert_eq!(
        eval_to_hex_function("to_hex", vec![StoredValue::Int64(2_147_483_648)]).unwrap(),
        StoredValue::Text("80000000".to_owned())
    );
    assert_eq!(
        eval_to_hex_function("to_hex", vec![StoredValue::Int64(-1)]).unwrap(),
        StoredValue::Text("ffffffffffffffff".to_owned())
    );
    assert_eq!(
        eval_to_hex_function("to_hex", vec![StoredValue::Null]).unwrap(),
        StoredValue::Null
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
        eval_replace_function(
            "replace",
            vec![
                StoredValue::Text("Bravo".to_owned()),
                StoredValue::Null,
                StoredValue::Text("_".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Null
    );
    assert_eq!(
        eval_trim_function(
            "trim",
            vec![StoredValue::Text("\tBravo\t".to_owned())],
            TrimSide::Both,
        )
        .unwrap(),
        StoredValue::Text("\tBravo\t".to_owned())
    );
    assert_eq!(
        eval_trim_function(
            "ltrim",
            vec![StoredValue::Text("\tBravo".to_owned())],
            TrimSide::Leading,
        )
        .unwrap(),
        StoredValue::Text("\tBravo".to_owned())
    );
    assert_eq!(
        eval_trim_function(
            "rtrim",
            vec![StoredValue::Text("Bravo\t".to_owned())],
            TrimSide::Trailing,
        )
        .unwrap(),
        StoredValue::Text("Bravo\t".to_owned())
    );
    assert_eq!(
        eval_trim_function(
            "trim",
            vec![StoredValue::Text(" Bravo ".to_owned())],
            TrimSide::Both,
        )
        .unwrap(),
        StoredValue::Text("Bravo".to_owned())
    );
    assert_eq!(
        eval_replace_function(
            "replace",
            vec![
                StoredValue::Text("Bravo".to_owned()),
                StoredValue::Text("av".to_owned()),
                StoredValue::Null,
            ],
        )
        .unwrap(),
        StoredValue::Null
    );
    assert_eq!(
        eval_initcap_function("initcap", vec![StoredValue::Text("hello-world".to_owned())],)
            .unwrap(),
        StoredValue::Text("Hello-World".to_owned())
    );
    assert_eq!(
        eval_left_function(
            "left",
            vec![
                StoredValue::Text("hello".to_owned()),
                StoredValue::Int32(-2)
            ],
        )
        .unwrap(),
        StoredValue::Text("hel".to_owned())
    );
    assert_eq!(
        eval_right_function(
            "right",
            vec![
                StoredValue::Text("hello".to_owned()),
                StoredValue::Int64(-2)
            ],
        )
        .unwrap(),
        StoredValue::Text("llo".to_owned())
    );
    assert_eq!(
        eval_left_function(
            "left",
            vec![
                StoredValue::Text("hello".to_owned()),
                StoredValue::Int32(-99)
            ],
        )
        .unwrap(),
        StoredValue::Text(String::new())
    );
    assert_eq!(
        eval_right_function(
            "right",
            vec![
                StoredValue::Text("hello".to_owned()),
                StoredValue::Int32(-99)
            ],
        )
        .unwrap(),
        StoredValue::Text(String::new())
    );
    assert_eq!(
        eval_substring_function(
            "substring",
            vec![
                StoredValue::Text("abc".to_owned()),
                StoredValue::Int32(0),
                StoredValue::Int32(3),
            ],
        )
        .unwrap(),
        StoredValue::Text("ab".to_owned())
    );
    assert_eq!(
        eval_substring_function(
            "substring",
            vec![
                StoredValue::Text("abc".to_owned()),
                StoredValue::Int32(-1),
                StoredValue::Int32(4),
            ],
        )
        .unwrap(),
        StoredValue::Text("ab".to_owned())
    );
    let substring_err = eval_substring_function(
        "substring",
        vec![
            StoredValue::Text("abc".to_owned()),
            StoredValue::Int32(2),
            StoredValue::Int32(-1),
        ],
    )
    .unwrap_err();
    assert!(substring_err
        .to_string()
        .contains("negative substring length not allowed"));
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
        eval_translate_function(
            "translate",
            vec![
                StoredValue::Text("bravo".to_owned()),
                StoredValue::Null,
                StoredValue::Text("12".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Null
    );
    assert_eq!(
        eval_translate_function(
            "translate",
            vec![
                StoredValue::Text("bravo".to_owned()),
                StoredValue::Text("ab".to_owned()),
                StoredValue::Null,
            ],
        )
        .unwrap(),
        StoredValue::Null
    );
    assert_eq!(
        eval_chr_function("chr", vec![StoredValue::Int32(65)]).unwrap(),
        StoredValue::Text("A".to_owned())
    );
    assert_eq!(
        eval_chr_function("chr", vec![StoredValue::Int32(0)])
            .unwrap_err()
            .to_string(),
        "null character not permitted"
    );
    assert_eq!(
        eval_chr_function("chr", vec![StoredValue::Int32(-1)])
            .unwrap_err()
            .to_string(),
        "character number must be positive"
    );
    assert_eq!(
        eval_chr_function("chr", vec![StoredValue::Int64(1_114_112)])
            .unwrap_err()
            .to_string(),
        "requested character too large for encoding: 1114112"
    );
    assert_eq!(
        eval_strpos_function(
            "strpos",
            vec![StoredValue::Text("banana".to_owned()), StoredValue::Null],
        )
        .unwrap(),
        StoredValue::Null
    );
    assert_eq!(
        eval_starts_with_function(
            "starts_with",
            vec![
                StoredValue::Text("alphabet".to_owned()),
                StoredValue::Text("alpha".to_owned()),
            ],
        )
        .unwrap(),
        StoredValue::Boolean(true)
    );
    assert_eq!(
        eval_starts_with_function(
            "starts_with",
            vec![StoredValue::Text("alphabet".to_owned()), StoredValue::Null],
        )
        .unwrap(),
        StoredValue::Null
    );
    assert_eq!(
        eval_trim_function(
            "btrim",
            vec![StoredValue::Text("xyBravo".to_owned()), StoredValue::Null],
            TrimSide::Both,
        )
        .unwrap(),
        StoredValue::Null
    );
    assert_eq!(
        eval_pad_function(
            "lpad",
            vec![
                StoredValue::Text("Bravo".to_owned()),
                StoredValue::Int32(8),
                StoredValue::Null,
            ],
            PadSide::Left,
        )
        .unwrap(),
        StoredValue::Null
    );
    assert_eq!(
        eval_overlay_function(
            "overlay",
            vec![
                StoredValue::Text("abcdef".to_owned()),
                StoredValue::Text("Z".to_owned()),
                StoredValue::Int32(2),
                StoredValue::Int32(-1),
            ],
        )
        .unwrap(),
        StoredValue::Text("aZabcdef".to_owned())
    );
    let overlay_err = eval_overlay_function(
        "overlay",
        vec![
            StoredValue::Text("abcdef".to_owned()),
            StoredValue::Text("Z".to_owned()),
            StoredValue::Int32(0),
        ],
    )
    .unwrap_err();
    assert!(overlay_err
        .to_string()
        .contains("negative substring length not allowed"));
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
    let err =
        eval_mod_function("mod", vec![StoredValue::Int64(5), StoredValue::Int64(0)]).unwrap_err();
    assert!(err.to_string().contains("division by zero"));
    assert_eq!(
        eval_sqrt_function("sqrt", vec![StoredValue::Float64(-1.0)])
            .unwrap_err()
            .to_string(),
        DB9_SQRT_NEGATIVE_MESSAGE
    );
    assert_eq!(
        eval_logarithm_function("ln", vec![StoredValue::Int32(0)], |value| value.ln())
            .unwrap_err()
            .to_string(),
        DB9_LOG_ZERO_MESSAGE
    );
    assert_eq!(
        eval_power_function(
            "power",
            vec![StoredValue::Float64(-1.0), StoredValue::Float64(0.5)],
        )
        .unwrap_err()
        .to_string(),
        DB9_POWER_COMPLEX_MESSAGE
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

#[cfg(test)]
#[test]
fn schema_evolved_column_refs_evaluate_to_null() {
    let row = StoredRow {
        values: vec![StoredValue::Int64(7)],
    };
    let mut expr = Db9Expr::default();
    expr.set_return_type(test_db9_type(Db9TypeKind::Db9TypeKindText));
    let mut column_ref = kvproto::db9_coprocessor::Db9ColumnRefExpr::default();
    column_ref.set_column_index(1);
    column_ref.set_column_name("name".to_owned());
    expr.set_column_ref(column_ref);

    assert_eq!(eval_expr(&expr, &row).unwrap(), StoredValue::Null);
}

#[cfg(test)]
#[test]
fn schema_evolved_missing_columns_work_in_filters() {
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

    assert!(row_matches_selection(&filter, &row).unwrap());
}

#[cfg(test)]
#[test]
fn abs_saturates_min_signed_values() {
    let row = StoredRow { values: vec![] };
    let mut call = Db9FuncCallExpr::default();
    call.set_function_name("abs".to_owned());
    let mut arg = Db9Expr::default();
    arg.set_return_type(test_db9_type(Db9TypeKind::Db9TypeKindInt64));
    let mut constant = kvproto::db9_coprocessor::Db9ConstantExpr::default();
    let mut value = Db9Value::default();
    value.set_int64_value(i64::MIN);
    constant.set_value(value);
    arg.set_constant(constant);
    call.mut_args().push(arg);

    assert_eq!(
        eval_function_call(&call, &row).unwrap(),
        StoredValue::Int64(i64::MAX)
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
    assert!(err
        .to_string()
        .contains("GROUP BY key does not support TEXT"));
}

fn eval_expr(expr: &Db9Expr, row: &StoredRow) -> Result<StoredValue> {
    match expr.expr.as_ref() {
        Some(Db9Expr_oneof_expr::Constant(constant)) => {
            decode_wire_value(constant.get_value(), expr.get_return_type())
        }
        Some(Db9Expr_oneof_expr::ColumnRef(column_ref)) => Ok(row
            .values
            .get(column_ref.get_column_index() as usize)
            .cloned()
            .unwrap_or(StoredValue::Null)),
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
            StoredValue::Int32(value) => Ok(StoredValue::Int32(value.saturating_abs())),
            StoredValue::Int64(value) => Ok(StoredValue::Int64(value.saturating_abs())),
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
        "starts_with" => eval_starts_with_function(&function_name, args),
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
        "regexp_match" => eval_regexp_match_function(&function_name, args),
        "md5" => eval_md5_function(&function_name, args),
        "sha256" => eval_sha256_function(&function_name, args),
        "digest" => eval_digest_function(&function_name, args),
        "encode" => eval_encode_function(&function_name, args),
        "decode" => eval_decode_function(&function_name, args),
        "to_hex" => eval_to_hex_function(&function_name, args),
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
        "jsonb_exists" => eval_json_exists_function(&function_name, args),
        "jsonb_exists_any" => eval_json_exists_any_function(&function_name, args),
        "jsonb_exists_all" => eval_json_exists_all_function(&function_name, args),
        "regexp_replace" => eval_regexp_replace_function(&function_name, args),
        "regexp_matches" => eval_regexp_matches_function(&function_name, args),
        "regexp_split_to_array" => eval_regexp_split_to_array_function(&function_name, args),
        "array_length" => eval_array_length_function(&function_name, args),
        "array_upper" => eval_array_upper_function(&function_name, args),
        "array_lower" => eval_array_lower_function(&function_name, args),
        "cardinality" => eval_cardinality_function(&function_name, args),
        "array_position" => eval_array_position_function(&function_name, args),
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
        "sqrt" => eval_sqrt_function(&function_name, args),
        "cbrt" => eval_float64_unary_math_function(&function_name, args, pg_like_cbrt),
        "power" | "pow" => eval_power_function(&function_name, args),
        "exp" => eval_float64_unary_math_function(&function_name, args, |value| value.exp()),
        "ln" => eval_logarithm_function(&function_name, args, |value| value.ln()),
        "log" | "log10" => eval_logarithm_function(&function_name, args, |value| value.log10()),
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

#[derive(Clone, Copy)]
enum InternalIsTestKind {
    True,
    False,
    Unknown,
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
        StoredValue::Int32(value) => i64::from(value),
        StoredValue::Int64(value) => value,
        _ => return Ok(StoredValue::Null),
    };
    let chars: Vec<char> = text.chars().collect();
    let result = if len >= 0 {
        let keep = usize::try_from(len).unwrap_or(usize::MAX).min(chars.len());
        chars[..keep].iter().collect()
    } else {
        let trim = usize::try_from(len.unsigned_abs()).unwrap_or(usize::MAX);
        let keep = chars.len().saturating_sub(trim);
        chars[..keep].iter().collect()
    };

    Ok(StoredValue::Text(result))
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
        StoredValue::Int32(value) => i64::from(value),
        StoredValue::Int64(value) => value,
        _ => return Ok(StoredValue::Null),
    };

    let chars: Vec<char> = text.chars().collect();
    let start = if len >= 0 {
        let keep = usize::try_from(len).unwrap_or(usize::MAX);
        chars.len().saturating_sub(keep)
    } else {
        usize::try_from(len.unsigned_abs())
            .unwrap_or(usize::MAX)
            .min(chars.len())
    };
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
        (TrimSide::Both, None) => text.trim_matches(' ').to_owned(),
        (TrimSide::Leading, None) => text.trim_start_matches(' ').to_owned(),
        (TrimSide::Trailing, None) => text.trim_end_matches(' ').to_owned(),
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
        Some(StoredValue::Null) => return Ok(StoredValue::Null),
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
        Some(StoredValue::Int32(value)) => Some(i64::from(value)),
        Some(StoredValue::Int64(value)) => Some(value),
        Some(_) => None,
        None => None,
    };
    if let Some(len) = len {
        if len < 0 {
            return Err(Error::Other(
                "negative substring length not allowed".to_owned(),
            ));
        }
    }

    let out = substring_text_positional(&text, start, len);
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

fn substring_position_arg(value: &StoredValue) -> Result<Option<i64>> {
    match value {
        StoredValue::Null => Ok(None),
        StoredValue::Int32(value) => Ok(Some(i64::from(*value))),
        StoredValue::Int64(value) => Ok(Some(*value)),
        StoredValue::Text(_) => Err(Error::Other(
            "DB9 substring regex mode is not supported yet".to_owned(),
        )),
        _ => Ok(Some(0)),
    }
}

fn substring_text_positional(text: &str, start: i64, len: Option<i64>) -> String {
    let chars: Vec<char> = text.chars().collect();
    let start_idx = if start <= 1 {
        0
    } else {
        usize::try_from(start.saturating_sub(1)).unwrap_or(usize::MAX)
    };

    match len {
        Some(len) if len <= 0 => String::new(),
        Some(len) if start <= 0 => {
            let adjusted = len.saturating_add(start).saturating_sub(1);
            if adjusted <= 0 {
                String::new()
            } else {
                chars
                    .iter()
                    .take(usize::try_from(adjusted).unwrap_or(usize::MAX))
                    .collect()
            }
        }
        Some(len) => chars
            .iter()
            .skip(start_idx)
            .take(usize::try_from(len).unwrap_or(usize::MAX))
            .collect(),
        None => chars.iter().skip(start_idx).collect(),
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

fn eval_starts_with_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let StoredValue::Text(haystack) = iter.next().unwrap() else {
        return Ok(StoredValue::Null);
    };
    let StoredValue::Text(prefix) = iter.next().unwrap() else {
        return Ok(StoredValue::Null);
    };
    Ok(StoredValue::Boolean(haystack.starts_with(&prefix)))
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
        StoredValue::Null => return Ok(StoredValue::Null),
        StoredValue::Text(value) => value,
        _ => return Ok(StoredValue::Text(text)),
    };
    let to = match iter.next().unwrap() {
        StoredValue::Null => return Ok(StoredValue::Null),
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
        StoredValue::Int32(code) => chr_from_code(i64::from(code)),
        StoredValue::Int64(code) => chr_from_code(code),
        _ => Ok(StoredValue::Null),
    })
}

fn eval_to_hex_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    match args.as_slice() {
        [StoredValue::Int32(value)] => Ok(StoredValue::Text(format!("{:x}", *value as u32))),
        [StoredValue::Int64(value)] => Ok(StoredValue::Text(format!("{:x}", *value as u64))),
        [StoredValue::Null] | [] => Ok(StoredValue::Null),
        [other] => Err(Error::Other(format!(
            "function {}({}) does not exist",
            function_name,
            stored_value_pg_display_name(other)
        ))),
        _ => Err(Error::Other(format!(
            "DB9 function '{}' expects 1 arg, got {}",
            function_name,
            args.len()
        ))),
    }
}

fn chr_from_code(code: i64) -> Result<StoredValue> {
    if code < 0 {
        return Err(Error::Other("character number must be positive".to_owned()));
    }
    if code == 0 {
        return Err(Error::Other("null character not permitted".to_owned()));
    }

    let codepoint = u32::try_from(code).map_err(|_| {
        Error::Other(format!(
            "requested character too large for encoding: {code}"
        ))
    })?;
    let ch = char::from_u32(codepoint).ok_or_else(|| {
        Error::Other(format!(
            "requested character too large for encoding: {code}"
        ))
    })?;
    Ok(StoredValue::Text(ch.to_string()))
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
        StoredValue::Int32(value) => i64::from(value),
        StoredValue::Int64(value) => value,
        _ => return Ok(StoredValue::Null),
    };
    Ok(StoredValue::Text(split_part_impl(
        &text, &delimiter, field_num,
    )?))
}

fn split_part_impl(text: &str, delimiter: &str, field_num: i64) -> Result<String> {
    if field_num == 0 {
        return Err(Error::Other("field position must not be zero".to_owned()));
    }
    if delimiter.is_empty() {
        return Ok(if field_num == 1 || field_num == -1 {
            text.to_owned()
        } else {
            String::new()
        });
    }

    let parts: Vec<&str> = text.split(delimiter).collect();
    let index = if field_num > 0 {
        field_num - 1
    } else {
        (parts.len() as i64).saturating_add(field_num)
    };
    Ok(if index < 0 {
        String::new()
    } else {
        parts.get(index as usize).copied().unwrap_or("").to_owned()
    })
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
        StoredValue::Null => return Ok(StoredValue::Null),
        StoredValue::Text(value) => value,
        _ => return Ok(StoredValue::Text(text)),
    };
    let to = match iter.next().unwrap() {
        StoredValue::Null => return Ok(StoredValue::Null),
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

fn get_or_compile_db9_regex(pattern: &str) -> Result<regex::Regex> {
    if let Some(re) = DB9_REGEX_CACHE.get(pattern) {
        return Ok(re.clone());
    }

    let re = regex::Regex::new(pattern)
        .map_err(|err| Error::Other(invalid_regular_expression_message(&err)))?;
    if DB9_REGEX_CACHE.len() < MAX_DB9_REGEX_CACHE_SIZE {
        DB9_REGEX_CACHE.insert(pattern.to_owned(), re.clone());
    }
    Ok(re)
}

fn summarize_regex_error(err: &regex::Error) -> String {
    let text = err.to_string();
    let last_line = text
        .lines()
        .rev()
        .find(|line| !line.trim().is_empty())
        .unwrap_or(text.as_str())
        .trim();
    match last_line.strip_prefix("error: ").unwrap_or(last_line) {
        "unclosed group" => "parentheses () not balanced".to_owned(),
        "unclosed character class" => "brackets [] not balanced".to_owned(),
        other => other.to_owned(),
    }
}

fn invalid_regular_expression_message(err: &regex::Error) -> String {
    format!("invalid regular expression: {}", summarize_regex_error(err))
}

fn invalid_regex_option_error(flag: char) -> Error {
    Error::Other(format!(
        "invalid regular expression option: \"{}\"",
        flag.escape_default()
    ))
}

fn unsupported_global_regex_option_error(function_name: &str) -> Error {
    Error::Other(format!(
        "{function_name}() does not support the \"global\" option"
    ))
}

fn normalize_pg_regex_inline_flags(
    flags: &str,
    allow_global: bool,
    function_name: &str,
) -> Result<String> {
    let mut case_insensitive = false;
    let mut ignore_whitespace = false;
    for flag in flags.chars() {
        match flag {
            'i' => case_insensitive = true,
            'x' => ignore_whitespace = true,
            'g' if allow_global => {}
            'g' => return Err(unsupported_global_regex_option_error(function_name)),
            _ => return Err(invalid_regex_option_error(flag)),
        }
    }
    let mut inline_flags = String::new();
    if case_insensitive {
        inline_flags.push('i');
    }
    if ignore_whitespace {
        inline_flags.push('x');
    }
    Ok(inline_flags)
}

fn regex_arg_text(value: StoredValue) -> Result<Option<String>> {
    match value {
        StoredValue::Null => Ok(None),
        StoredValue::Text(value) => Ok(Some(value)),
        other => Ok(Some(stored_value_to_string(&other)?)),
    }
}

fn db9_like_match(
    source: &str,
    pattern: &str,
    escape_char: Option<char>,
    case_insensitive: bool,
) -> bool {
    if case_insensitive {
        return db9_like_match_impl(&source.to_lowercase(), &pattern.to_lowercase(), escape_char);
    }
    db9_like_match_impl(source, pattern, escape_char)
}

fn db9_like_match_impl(source: &str, pattern: &str, escape_char: Option<char>) -> bool {
    #[inline]
    fn next_char_at(value: &str, idx: usize) -> Option<(char, usize)> {
        let ch = value[idx..].chars().next()?;
        Some((ch, idx + ch.len_utf8()))
    }

    let mut source_idx = 0usize;
    let mut pattern_idx = 0usize;
    let mut backtrack_pattern: Option<usize> = None;
    let mut backtrack_source = 0usize;

    while source_idx < source.len() {
        if pattern_idx < pattern.len() {
            let (pattern_ch, pattern_next) =
                next_char_at(pattern, pattern_idx).expect("pattern_idx < len");

            if escape_char.is_some_and(|escape| pattern_ch == escape) {
                if let Some((literal, pattern_after)) = next_char_at(pattern, pattern_next) {
                    if let Some((source_ch, source_next)) = next_char_at(source, source_idx) {
                        if source_ch == literal {
                            source_idx = source_next;
                            pattern_idx = pattern_after;
                            continue;
                        }
                    }
                } else if let Some((source_ch, source_next)) = next_char_at(source, source_idx) {
                    let escape = escape_char.expect("checked is_some");
                    if source_ch == escape {
                        source_idx = source_next;
                        pattern_idx = pattern_next;
                        continue;
                    }
                }
            } else if pattern_ch == '%' {
                let mut pattern_after = pattern_next;
                while pattern_after < pattern.len() {
                    let (next_pattern_ch, next_next) =
                        next_char_at(pattern, pattern_after).expect("pattern_after < len");
                    if next_pattern_ch != '%' {
                        break;
                    }
                    pattern_after = next_next;
                }
                backtrack_pattern = Some(pattern_after);
                backtrack_source = source_idx;
                pattern_idx = pattern_after;
                continue;
            } else if pattern_ch == '_' {
                if let Some((_source_ch, source_next)) = next_char_at(source, source_idx) {
                    source_idx = source_next;
                    pattern_idx = pattern_next;
                    continue;
                }
            } else if let Some((source_ch, source_next)) = next_char_at(source, source_idx) {
                if source_ch == pattern_ch {
                    source_idx = source_next;
                    pattern_idx = pattern_next;
                    continue;
                }
            }
        }

        if let Some(pattern_after_percent) = backtrack_pattern {
            if backtrack_source < source.len() {
                let (_source_ch, source_next) =
                    next_char_at(source, backtrack_source).expect("backtrack_source < len");
                backtrack_source = source_next;
                source_idx = backtrack_source;
                pattern_idx = pattern_after_percent;
                continue;
            }
        }

        return false;
    }

    while pattern_idx < pattern.len() {
        let (pattern_ch, pattern_next) = next_char_at(pattern, pattern_idx).expect("pattern_idx");
        if pattern_ch == '%' {
            pattern_idx = pattern_next;
            continue;
        }
        if escape_char.is_some_and(|escape| pattern_ch == escape) && pattern_next == pattern.len() {
            return true;
        }
        return false;
    }

    true
}

fn eval_like_function(
    function_name: &str,
    args: Vec<StoredValue>,
    case_insensitive: bool,
    negate: bool,
) -> Result<StoredValue> {
    if !(2..=3).contains(&args.len()) {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 or 3 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let Some(source) = regex_arg_text(iter.next().unwrap())? else {
        return Ok(StoredValue::Null);
    };
    let Some(pattern) = regex_arg_text(iter.next().unwrap())? else {
        return Ok(StoredValue::Null);
    };
    let escape_char = match iter.next() {
        Some(value) => {
            let Some(escape) = regex_arg_text(value)? else {
                return Ok(StoredValue::Null);
            };
            escape.chars().next()
        }
        None => None,
    };

    let matched = db9_like_match(&source, &pattern, escape_char, case_insensitive);
    Ok(StoredValue::Boolean(if negate {
        !matched
    } else {
        matched
    }))
}

fn eval_between_function(
    function_name: &str,
    args: Vec<StoredValue>,
    negated: bool,
) -> Result<StoredValue> {
    if args.len() != 3 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 3 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let value = iter.next().unwrap();
    let low = iter.next().unwrap();
    let high = iter.next().unwrap();

    if value.is_null() || low.is_null() || high.is_null() {
        return Ok(StoredValue::Null);
    }

    let ge_low = matches!(
        compare_values(&value, &low)?,
        Some(Ordering::Greater | Ordering::Equal)
    );
    let le_high = matches!(
        compare_values(&value, &high)?,
        Some(Ordering::Less | Ordering::Equal)
    );
    let result = ge_low && le_high;
    Ok(StoredValue::Boolean(if negated { !result } else { result }))
}

fn eval_in_list_function(
    function_name: &str,
    args: Vec<StoredValue>,
    negated: bool,
) -> Result<StoredValue> {
    if args.is_empty() {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects at least 1 arg, got 0",
            function_name
        )));
    }

    let mut iter = args.into_iter();
    let value = iter.next().unwrap();
    let list = iter.collect::<Vec<_>>();

    if list.is_empty() {
        return Ok(StoredValue::Boolean(negated));
    }
    if value.is_null() {
        return Ok(StoredValue::Null);
    }

    let mut has_null = false;
    for item in list {
        match values_equal(&value, &item)? {
            Some(true) => {
                return Ok(StoredValue::Boolean(!negated));
            }
            Some(false) => {}
            None => has_null = true,
        }
    }

    if has_null {
        Ok(StoredValue::Null)
    } else {
        Ok(StoredValue::Boolean(negated))
    }
}

fn eval_is_test_function(
    function_name: &str,
    args: Vec<StoredValue>,
    test: InternalIsTestKind,
    negated: bool,
) -> Result<StoredValue> {
    if args.len() != 1 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 1 arg, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let value = iter.next().unwrap();
    let result = match test {
        InternalIsTestKind::True => matches!(value, StoredValue::Boolean(true)),
        InternalIsTestKind::False => matches!(value, StoredValue::Boolean(false)),
        InternalIsTestKind::Unknown => value.is_null(),
    };

    Ok(StoredValue::Boolean(if negated { !result } else { result }))
}

fn eval_is_distinct_from_function(
    function_name: &str,
    args: Vec<StoredValue>,
    negated: bool,
) -> Result<StoredValue> {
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

    let not_distinct = match (&left, &right) {
        (StoredValue::Null, StoredValue::Null) => true,
        (StoredValue::Null, _) | (_, StoredValue::Null) => false,
        _ => matches!(values_equal(&left, &right)?, Some(true)),
    };

    Ok(StoredValue::Boolean(if negated {
        not_distinct
    } else {
        !not_distinct
    }))
}

fn stored_value_to_i64(value: &StoredValue) -> Option<i64> {
    match value {
        StoredValue::Int32(value) => Some(i64::from(*value)),
        StoredValue::Int64(value) => Some(*value),
        _ => None,
    }
}

fn eval_bitwise_binary_function(
    function_name: &str,
    args: Vec<StoredValue>,
    op_name: &str,
    op_fn: fn(i64, i64) -> i64,
) -> Result<StoredValue> {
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

    if left.is_null() || right.is_null() {
        return Ok(StoredValue::Null);
    }

    let both_i32 = matches!(
        (&left, &right),
        (StoredValue::Int32(_), StoredValue::Int32(_))
    );
    let left_value = stored_value_to_i64(&left).ok_or_else(|| {
        Error::Other(format!(
            "DB9 bitwise {} not supported for {}",
            op_name,
            left.kind_name()
        ))
    })?;
    let right_value = stored_value_to_i64(&right).ok_or_else(|| {
        Error::Other(format!(
            "DB9 bitwise {} not supported for {}",
            op_name,
            right.kind_name()
        ))
    })?;

    let result = op_fn(left_value, right_value);
    if both_i32 {
        Ok(StoredValue::Int32(result as i32))
    } else {
        Ok(StoredValue::Int64(result))
    }
}

fn eval_shift_function(
    function_name: &str,
    args: Vec<StoredValue>,
    op_name: &str,
    is_left: bool,
) -> Result<StoredValue> {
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

    if left.is_null() || right.is_null() {
        return Ok(StoredValue::Null);
    }

    let shift = stored_value_to_i64(&right).ok_or_else(|| {
        Error::Other(format!(
            "DB9 bitwise {} not supported for {}",
            op_name,
            right.kind_name()
        ))
    })?;

    match left {
        StoredValue::Int32(value) => {
            if !(0..32).contains(&shift) {
                return Err(Error::Other(format!(
                    "shift count {} out of range for integer",
                    shift
                )));
            }
            let shift = shift as u32;
            let result = if is_left {
                value.checked_shl(shift).unwrap()
            } else {
                value.checked_shr(shift).unwrap()
            };
            Ok(StoredValue::Int32(result))
        }
        StoredValue::Int64(value) => {
            if !(0..64).contains(&shift) {
                return Err(Error::Other(format!(
                    "shift count {} out of range for bigint",
                    shift
                )));
            }
            let shift = shift as u32;
            let result = if is_left {
                value.checked_shl(shift).unwrap()
            } else {
                value.checked_shr(shift).unwrap()
            };
            Ok(StoredValue::Int64(result))
        }
        other => Err(Error::Other(format!(
            "DB9 bitwise {} not supported for {}",
            op_name,
            other.kind_name()
        ))),
    }
}

fn eval_bitwise_not_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() != 1 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 1 arg, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    match iter.next().unwrap() {
        StoredValue::Null => Ok(StoredValue::Null),
        StoredValue::Int32(value) => Ok(StoredValue::Int32(!value)),
        StoredValue::Int64(value) => Ok(StoredValue::Int64(!value)),
        other => Err(Error::Other(format!(
            "DB9 bitwise NOT not supported for {}",
            other.kind_name()
        ))),
    }
}

fn build_db9_regex_with_options(
    pattern: String,
    flags: &str,
    allow_global: bool,
    function_name: &str,
) -> Result<regex::Regex> {
    let inline_flags = normalize_pg_regex_inline_flags(flags, allow_global, function_name)?;
    let pattern = if inline_flags.is_empty() {
        pattern
    } else {
        format!("(?{inline_flags}){pattern}")
    };
    get_or_compile_db9_regex(&pattern)
}

fn build_db9_regex(pattern: String, flags: &str) -> Result<regex::Regex> {
    build_db9_regex_with_options(pattern, flags, true, "regexp_matches")
}

fn build_db9_split_regex(
    pattern: String,
    flags: &str,
    function_name: &str,
) -> Result<regex::Regex> {
    build_db9_regex_with_options(pattern, flags, false, function_name)
}

fn array_element_matches(left: &StoredValue, right: &StoredValue) -> Result<bool> {
    if left.is_null() && right.is_null() {
        return Ok(true);
    }
    Ok(matches!(values_equal(left, right)?, Some(true)))
}

fn array_dimension_arg(value: Option<StoredValue>) -> Option<i32> {
    match value {
        Some(StoredValue::Int32(value)) => Some(value),
        Some(StoredValue::Int64(value)) => i32::try_from(value).ok(),
        None => Some(1),
        _ => None,
    }
}

fn eval_make_array_function(args: Vec<StoredValue>) -> Result<StoredValue> {
    Ok(StoredValue::Array(args))
}

fn eval_regex_predicate_function(
    function_name: &str,
    args: Vec<StoredValue>,
    case_insensitive: bool,
    negate: bool,
) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let Some(source) = regex_arg_text(iter.next().unwrap())? else {
        return Ok(StoredValue::Null);
    };
    let Some(pattern) = regex_arg_text(iter.next().unwrap())? else {
        return Ok(StoredValue::Null);
    };
    let flags = if case_insensitive { "i" } else { "" };
    let regex = build_db9_regex(pattern, flags)?;
    let matched = regex.is_match(&source);
    Ok(StoredValue::Boolean(if negate {
        !matched
    } else {
        matched
    }))
}

fn eval_regexp_replace_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    if !(3..=4).contains(&args.len()) {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 3 or 4 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let Some(source) = regex_arg_text(iter.next().unwrap())? else {
        return Ok(StoredValue::Null);
    };
    let Some(pattern) = regex_arg_text(iter.next().unwrap())? else {
        return Ok(StoredValue::Null);
    };
    let replacement = match iter.next().unwrap() {
        StoredValue::Null => return Ok(StoredValue::Null),
        StoredValue::Text(value) => value,
        other => stored_value_to_string(&other)?,
    };
    let flags = match iter.next() {
        Some(StoredValue::Text(value)) => value,
        Some(StoredValue::Null) => return Ok(StoredValue::Null),
        Some(other) => stored_value_to_string(&other)?,
        None => String::new(),
    };
    let regex = build_db9_regex(pattern, &flags)?;
    let result = if flags.contains('g') {
        regex
            .replace_all(&source, replacement.as_str())
            .into_owned()
    } else {
        regex.replace(&source, replacement.as_str()).into_owned()
    };
    Ok(StoredValue::Text(result))
}

fn eval_regexp_matches_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    if !(2..=3).contains(&args.len()) {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 or 3 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let Some(source) = regex_arg_text(iter.next().unwrap())? else {
        return Ok(StoredValue::Null);
    };
    let Some(pattern) = regex_arg_text(iter.next().unwrap())? else {
        return Ok(StoredValue::Null);
    };
    let flags = match iter.next() {
        Some(StoredValue::Text(value)) => value,
        Some(StoredValue::Null) => return Ok(StoredValue::Null),
        Some(other) => stored_value_to_string(&other)?,
        None => String::new(),
    };
    let regex = build_db9_regex(pattern, &flags)?;
    let Some(captures) = regex.captures(&source) else {
        return Ok(StoredValue::Null);
    };

    let matches = captures
        .iter()
        .skip(if captures.len() > 1 { 1 } else { 0 })
        .map(|matched| match matched {
            Some(matched) => StoredValue::Text(matched.as_str().to_owned()),
            None => StoredValue::Null,
        })
        .collect::<Vec<_>>();
    if matches.is_empty() {
        if let Some(matched) = captures.get(0) {
            Ok(StoredValue::Array(vec![StoredValue::Text(
                matched.as_str().to_owned(),
            )]))
        } else {
            Ok(StoredValue::Null)
        }
    } else {
        Ok(StoredValue::Array(matches))
    }
}

fn eval_regexp_match_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if !(2..=3).contains(&args.len()) {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 or 3 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let Some(source) = regex_arg_text(iter.next().unwrap())? else {
        return Ok(StoredValue::Null);
    };
    let Some(pattern) = regex_arg_text(iter.next().unwrap())? else {
        return Ok(StoredValue::Null);
    };
    let flags = match iter.next() {
        Some(StoredValue::Text(value)) => value,
        Some(StoredValue::Null) => return Ok(StoredValue::Null),
        Some(other) => stored_value_to_string(&other)?,
        None => String::new(),
    };
    let regex = build_db9_split_regex(pattern, &flags, "regexp_match")?;
    let Some(captures) = regex.captures(&source) else {
        return Ok(StoredValue::Null);
    };

    let matches = captures
        .iter()
        .skip(if captures.len() > 1 { 1 } else { 0 })
        .map(|matched| match matched {
            Some(matched) => StoredValue::Text(matched.as_str().to_owned()),
            None => StoredValue::Null,
        })
        .collect::<Vec<_>>();
    if matches.is_empty() {
        if let Some(matched) = captures.get(0) {
            Ok(StoredValue::Array(vec![StoredValue::Text(
                matched.as_str().to_owned(),
            )]))
        } else {
            Ok(StoredValue::Null)
        }
    } else {
        Ok(StoredValue::Array(matches))
    }
}

fn eval_regexp_split_to_array_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    if !(2..=3).contains(&args.len()) {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 or 3 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let Some(source) = regex_arg_text(iter.next().unwrap())? else {
        return Ok(StoredValue::Null);
    };
    let Some(pattern) = regex_arg_text(iter.next().unwrap())? else {
        return Ok(StoredValue::Null);
    };
    let flags = match iter.next() {
        Some(StoredValue::Text(value)) => value,
        Some(StoredValue::Null) => return Ok(StoredValue::Null),
        Some(other) => stored_value_to_string(&other)?,
        None => String::new(),
    };
    let regex = build_db9_split_regex(pattern, &flags, "regexp_split_to_array")?;
    Ok(StoredValue::Array(
        regex
            .split(&source)
            .map(|part| StoredValue::Text(part.to_owned()))
            .collect(),
    ))
}

fn eval_array_length_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let array = match iter.next().unwrap() {
        StoredValue::Array(values) => values,
        StoredValue::Null => return Ok(StoredValue::Null),
        _ => return Ok(StoredValue::Null),
    };
    let Some(dim) = array_dimension_arg(iter.next()) else {
        return Ok(StoredValue::Null);
    };
    if dim == 1 {
        Ok(StoredValue::Int32(array.len() as i32))
    } else {
        Ok(StoredValue::Null)
    }
}

fn eval_array_upper_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let array = match iter.next().unwrap() {
        StoredValue::Array(values) => values,
        StoredValue::Null => return Ok(StoredValue::Null),
        _ => return Ok(StoredValue::Null),
    };
    let Some(dim) = array_dimension_arg(iter.next()) else {
        return Ok(StoredValue::Null);
    };
    if dim == 1 && !array.is_empty() {
        Ok(StoredValue::Int32(array.len() as i32))
    } else {
        Ok(StoredValue::Null)
    }
}

fn eval_array_lower_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let array = match iter.next().unwrap() {
        StoredValue::Array(values) => values,
        StoredValue::Null => return Ok(StoredValue::Null),
        _ => return Ok(StoredValue::Null),
    };
    let Some(dim) = array_dimension_arg(iter.next()) else {
        return Ok(StoredValue::Null);
    };
    if dim == 1 && !array.is_empty() {
        Ok(StoredValue::Int32(1))
    } else {
        Ok(StoredValue::Null)
    }
}

fn eval_cardinality_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    eval_unary_function(function_name, args, |value| match value {
        StoredValue::Array(values) => Ok(StoredValue::Int32(values.len() as i32)),
        _ => Ok(StoredValue::Null),
    })
}

fn eval_array_position_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let array = match iter.next().unwrap() {
        StoredValue::Array(values) => values,
        StoredValue::Null => return Ok(StoredValue::Null),
        _ => return Ok(StoredValue::Null),
    };
    let needle = iter.next().unwrap();
    for (index, value) in array.iter().enumerate() {
        if array_element_matches(value, &needle)? {
            return Ok(StoredValue::Int32((index + 1) as i32));
        }
    }
    Ok(StoredValue::Null)
}

fn eval_array_cat_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut result = Vec::new();
    for arg in args {
        match arg {
            StoredValue::Array(values) => result.extend(values),
            StoredValue::Null => {}
            _ => return Ok(StoredValue::Null),
        }
    }
    Ok(StoredValue::Array(result))
}

fn eval_array_append_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let mut array = match iter.next().unwrap() {
        StoredValue::Array(values) => values,
        StoredValue::Null => Vec::new(),
        _ => return Ok(StoredValue::Null),
    };
    array.push(iter.next().unwrap());
    Ok(StoredValue::Array(array))
}

fn eval_array_prepend_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let value = iter.next().unwrap();
    let mut array = match iter.next().unwrap() {
        StoredValue::Array(values) => values,
        StoredValue::Null => Vec::new(),
        _ => return Ok(StoredValue::Null),
    };
    array.insert(0, value);
    Ok(StoredValue::Array(array))
}

fn eval_array_remove_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let array = match iter.next().unwrap() {
        StoredValue::Array(values) => values,
        StoredValue::Null => return Ok(StoredValue::Null),
        _ => return Ok(StoredValue::Null),
    };
    let needle = iter.next().unwrap();
    let mut result = Vec::with_capacity(array.len());
    for value in array {
        if !array_element_matches(&value, &needle)? {
            result.push(value);
        }
    }
    Ok(StoredValue::Array(result))
}

fn eval_array_to_string_function(
    function_name: &str,
    arg_exprs: &[Db9Expr],
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    if !(2..=3).contains(&args.len()) {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 or 3 args, got {}",
            function_name,
            args.len()
        )));
    }

    let elem_type = arg_exprs
        .first()
        .map(|arg| arg.get_return_type().get_elem_type())
        .ok_or_else(|| {
            Error::Other(format!(
                "DB9 function '{}' is missing array arg",
                function_name
            ))
        })?;

    let mut iter = args.into_iter();
    let array = match iter.next().unwrap() {
        StoredValue::Array(values) => values,
        StoredValue::Null => return Ok(StoredValue::Null),
        _ => return Ok(StoredValue::Null),
    };
    let delimiter = match iter.next().unwrap() {
        StoredValue::Text(value) => value,
        StoredValue::Null => return Ok(StoredValue::Null),
        other => stored_value_to_string(&other)?,
    };
    let null_text = iter
        .next()
        .map(|value| -> Result<Option<String>> {
            match value {
                StoredValue::Text(value) => Ok(Some(value)),
                StoredValue::Null => Ok(None),
                other => Ok(Some(stored_value_to_string(&other)?)),
            }
        })
        .transpose()?
        .flatten();

    let parts = array
        .into_iter()
        .map(|value| match value {
            StoredValue::Null => Ok(null_text.clone()),
            other => stored_scalar_text(&other, elem_type).map(Some),
        })
        .filter_map(|value| match value {
            Ok(Some(value)) => Some(Ok(value)),
            Ok(None) => None,
            Err(err) => Some(Err(err)),
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(StoredValue::Text(parts.join(&delimiter)))
}

fn eval_string_to_array_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    if !(2..=3).contains(&args.len()) {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 or 3 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let text = match iter.next().unwrap() {
        StoredValue::Text(value) => value,
        StoredValue::Null => return Ok(StoredValue::Null),
        other => stored_value_to_string(&other)?,
    };
    if text.is_empty() {
        return Ok(StoredValue::Array(Vec::new()));
    }
    let delimiter = match iter.next().unwrap() {
        StoredValue::Text(value) => Some(value),
        StoredValue::Null => None,
        other => Some(stored_value_to_string(&other)?),
    };
    let null_text = iter
        .next()
        .map(|value| -> Result<Option<String>> {
            match value {
                StoredValue::Text(value) => Ok(Some(value)),
                StoredValue::Null => Ok(None),
                other => Ok(Some(stored_value_to_string(&other)?)),
            }
        })
        .transpose()?
        .flatten();

    let parts = match delimiter {
        None => text
            .chars()
            .map(|ch| StoredValue::Text(ch.to_string()))
            .collect(),
        Some(delimiter) if delimiter.is_empty() => vec![StoredValue::Text(text)],
        Some(delimiter) => text
            .split(&delimiter)
            .map(|part| {
                if null_text
                    .as_ref()
                    .is_some_and(|null_text| part == null_text)
                {
                    StoredValue::Null
                } else {
                    StoredValue::Text(part.to_owned())
                }
            })
            .collect(),
    };
    Ok(StoredValue::Array(parts))
}

fn bytea_encode_escape(bytes: &[u8]) -> String {
    if bytes.iter().all(|&b| b != 0x00 && b != b'\\' && b < 0x80) {
        return unsafe { String::from_utf8_unchecked(bytes.to_vec()) };
    }

    let mut out = Vec::with_capacity(bytes.len().saturating_mul(4));
    for &b in bytes {
        match b {
            b'\\' => out.extend_from_slice(b"\\\\"),
            0x00 | 0x80..=0xff => {
                out.push(b'\\');
                out.push(b'0' + ((b >> 6) & 0x07));
                out.push(b'0' + ((b >> 3) & 0x07));
                out.push(b'0' + (b & 0x07));
            }
            _ => out.push(b),
        }
    }
    unsafe { String::from_utf8_unchecked(out) }
}

fn bytea_decode_escape(input: &str) -> Result<Vec<u8>> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut idx = 0usize;
    while idx < bytes.len() {
        match bytes[idx] {
            b'\\' => {
                let next = bytes
                    .get(idx + 1)
                    .copied()
                    .ok_or_else(|| Error::Other("invalid DB9 escape bytea literal".to_owned()))?;
                if next == b'\\' {
                    out.push(b'\\');
                    idx += 2;
                    continue;
                }
                let octal = bytes
                    .get(idx + 1..idx + 4)
                    .ok_or_else(|| Error::Other("invalid DB9 escape bytea literal".to_owned()))?;
                if !octal.iter().all(|b| matches!(b, b'0'..=b'7')) {
                    return Err(Error::Other("invalid DB9 escape bytea literal".to_owned()));
                }
                let value = (octal[0] - b'0') << 6 | (octal[1] - b'0') << 3 | (octal[2] - b'0');
                out.push(value);
                idx += 4;
            }
            other => {
                out.push(other);
                idx += 1;
            }
        }
    }
    Ok(out)
}

fn eval_md5_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    eval_unary_function(function_name, args, |value| {
        let bytes = match value {
            StoredValue::Text(value) => value.into_bytes(),
            StoredValue::Bytes(value) => value,
            other => stored_value_to_string(&other)?.into_bytes(),
        };
        Ok(StoredValue::Text(format!("{:x}", md5::compute(bytes))))
    })
}

fn eval_sha256_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    use sha2::{Digest, Sha256};

    eval_unary_function(function_name, args, |value| {
        let bytes = match value {
            StoredValue::Text(value) => value.into_bytes(),
            StoredValue::Bytes(value) => value,
            other => stored_value_to_string(&other)?.into_bytes(),
        };
        Ok(StoredValue::Bytes(Sha256::digest(bytes).to_vec()))
    })
}

fn pg_quoted_symbol(ch: char) -> String {
    format!("\"{}\"", ch.escape_default())
}

fn pg_quoted_symbol_str(value: &str) -> String {
    format!("\"{}\"", value.escape_default())
}

fn pg_unknown_encoding_error(fmt: &str) -> Error {
    Error::Other(format!(
        "unrecognized encoding: {}",
        pg_quoted_symbol_str(fmt)
    ))
}

fn pg_unknown_digest_algorithm_error(algorithm: &str) -> Error {
    Error::Other(format!(
        "Cannot use {}: No such hash algorithm",
        pg_quoted_symbol_str(algorithm)
    ))
}

fn pg_base64_value(ch: char) -> Option<u8> {
    match ch {
        'A'..='Z' => Some(ch as u8 - b'A'),
        'a'..='z' => Some(ch as u8 - b'a' + 26),
        '0'..='9' => Some(ch as u8 - b'0' + 52),
        '+' => Some(62),
        '/' => Some(63),
        _ => None,
    }
}

fn pg_decode_base64(data: &str) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(data.len() * 3 / 4);
    let mut buf = 0_u32;
    let mut pos = 0;
    let mut end = 0;

    for ch in data.chars() {
        match ch {
            ' ' | '\t' | '\n' | '\r' => continue,
            '=' => {
                if end == 0 {
                    if pos == 2 {
                        end = 1;
                    } else if pos == 3 {
                        end = 2;
                    } else {
                        return Err(Error::Other(
                            "unexpected \"=\" while decoding base64 sequence".to_owned(),
                        ));
                    }
                }
                buf <<= 6;
            }
            _ => {
                let value = pg_base64_value(ch).ok_or_else(|| {
                    Error::Other(format!(
                        "invalid symbol {} found while decoding base64 sequence",
                        pg_quoted_symbol(ch)
                    ))
                })?;
                buf = (buf << 6) + u32::from(value);
            }
        }

        pos += 1;
        if pos == 4 {
            out.push(((buf >> 16) & 255) as u8);
            if end == 0 || end > 1 {
                out.push(((buf >> 8) & 255) as u8);
            }
            if end == 0 || end > 2 {
                out.push((buf & 255) as u8);
            }
            buf = 0;
            pos = 0;
        }
    }

    if pos != 0 {
        return Err(Error::Other("invalid base64 end sequence".to_owned()));
    }

    Ok(out)
}

fn pg_decode_hex_error(err: hex::FromHexError) -> Error {
    match err {
        hex::FromHexError::InvalidHexCharacter { c, .. } => Error::Other(format!(
            "invalid hexadecimal digit: {}",
            pg_quoted_symbol(c)
        )),
        hex::FromHexError::OddLength => {
            Error::Other("invalid hexadecimal data: odd number of digits".to_owned())
        }
        hex::FromHexError::InvalidStringLength => {
            Error::Other("invalid hexadecimal data: invalid string length".to_owned())
        }
    }
}

fn eval_encode_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let data = match iter.next().unwrap() {
        StoredValue::Null => return Ok(StoredValue::Null),
        StoredValue::Bytes(value) => value,
        StoredValue::Text(value) => value.into_bytes(),
        other => stored_value_to_string(&other)?.into_bytes(),
    };
    let fmt = match iter.next().unwrap() {
        StoredValue::Null => return Ok(StoredValue::Null),
        StoredValue::Text(value) => value,
        other => stored_value_to_string(&other)?,
    };

    let out = if fmt.eq_ignore_ascii_case("base64") {
        base64::encode(&data)
    } else if fmt.eq_ignore_ascii_case("hex") {
        hex::encode(&data)
    } else if fmt.eq_ignore_ascii_case("escape") {
        bytea_encode_escape(&data)
    } else {
        return Err(pg_unknown_encoding_error(&fmt));
    };
    Ok(StoredValue::Text(out))
}

fn eval_decode_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let data = match iter.next().unwrap() {
        StoredValue::Null => return Ok(StoredValue::Null),
        StoredValue::Text(value) => value,
        other => stored_value_to_string(&other)?,
    };
    let fmt = match iter.next().unwrap() {
        StoredValue::Null => return Ok(StoredValue::Null),
        StoredValue::Text(value) => value,
        other => stored_value_to_string(&other)?,
    };

    let out = if fmt.eq_ignore_ascii_case("base64") {
        pg_decode_base64(&data)?
    } else if fmt.eq_ignore_ascii_case("hex") {
        let trimmed = data.trim();
        hex::decode(trimmed).map_err(pg_decode_hex_error)?
    } else if fmt.eq_ignore_ascii_case("escape") {
        bytea_decode_escape(&data)?
    } else {
        return Err(pg_unknown_encoding_error(&fmt));
    };
    Ok(StoredValue::Bytes(out))
}

#[derive(Clone, Copy)]
enum InternalJsonAccessOp {
    Arrow,
    LongArrow,
    HashArrow,
    HashLongArrow,
    HashMinus,
}

fn eval_digest_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let data = match iter.next().unwrap() {
        StoredValue::Null => return Ok(StoredValue::Null),
        StoredValue::Bytes(value) => value,
        StoredValue::Text(value) => value.into_bytes(),
        other => stored_value_to_string(&other)?.into_bytes(),
    };
    let algorithm = match iter.next().unwrap() {
        StoredValue::Null => return Ok(StoredValue::Null),
        StoredValue::Text(value) => value,
        other => stored_value_to_string(&other)?,
    };
    let algorithm_lower = algorithm.to_ascii_lowercase();

    let digest = match algorithm_lower.as_str() {
        "md5" => md5::compute(&data).0.to_vec(),
        "sha1" => {
            use sha1::{Digest as Sha1Digest, Sha1};
            Sha1::digest(&data).to_vec()
        }
        "sha224" => {
            use sha2::{Digest, Sha224};
            Sha224::digest(&data).to_vec()
        }
        "sha256" => {
            use sha2::{Digest, Sha256};
            Sha256::digest(&data).to_vec()
        }
        "sha384" => {
            use sha2::{Digest, Sha384};
            Sha384::digest(&data).to_vec()
        }
        "sha512" => {
            use sha2::{Digest, Sha512};
            Sha512::digest(&data).to_vec()
        }
        _ => return Err(pg_unknown_digest_algorithm_error(&algorithm)),
    };

    Ok(StoredValue::Bytes(digest))
}

fn stored_value_to_json(value: &StoredValue) -> serde_json::Value {
    match value {
        StoredValue::Null => serde_json::Value::Null,
        StoredValue::Boolean(value) => serde_json::Value::Bool(*value),
        StoredValue::Int32(value) => serde_json::Value::Number(serde_json::Number::from(*value)),
        StoredValue::Int64(value) => serde_json::Value::Number(serde_json::Number::from(*value)),
        StoredValue::Float64(value) => serde_json::Number::from_f64(*value)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        StoredValue::Text(value) => serde_json::Value::String(value.clone()),
        StoredValue::Json(value) | StoredValue::Jsonb(value) => {
            serde_json::from_str(value).unwrap_or_else(|_| serde_json::Value::String(value.clone()))
        }
        StoredValue::Array(values) => {
            serde_json::Value::Array(values.iter().map(stored_value_to_json).collect())
        }
        StoredValue::Timestamp(value) => {
            serde_json::Value::Number(serde_json::Number::from(*value))
        }
        StoredValue::Uuid(bytes) => {
            serde_json::Value::String(uuid::Uuid::from_bytes(*bytes).to_string())
        }
        StoredValue::Bytes(value) => {
            serde_json::Value::String(format!("\\x{}", hex::encode(value)))
        }
        StoredValue::Interval(value) => serde_json::Value::String(stored_interval_to_string(value)),
        StoredValue::Vector(values) => serde_json::Value::Array(
            values
                .iter()
                .filter_map(|value| serde_json::Number::from_f64(*value))
                .map(serde_json::Value::Number)
                .collect(),
        ),
        StoredValue::Time(value) => serde_json::Value::Number(serde_json::Number::from(*value)),
        StoredValue::Date(value) => serde_json::Value::String(stored_date_to_string(*value)),
        StoredValue::Numeric(value) => {
            let rendered = stored_decimal_to_string(value);
            if let Ok(parsed) = rendered.parse::<i64>() {
                return serde_json::Value::Number(serde_json::Number::from(parsed));
            }
            if let Ok(parsed) = rendered.parse::<u64>() {
                return serde_json::Value::Number(serde_json::Number::from(parsed));
            }
            if let Ok(parsed) = rendered.parse::<f64>() {
                if let Some(number) = serde_json::Number::from_f64(parsed) {
                    return serde_json::Value::Number(number);
                }
            }
            serde_json::Value::String(rendered)
        }
        StoredValue::Tsvector(value) | StoredValue::Tsquery(value) => {
            serde_json::Value::String(value.clone())
        }
    }
}

fn render_json_text_pg_from_stored_value(value: &StoredValue) -> String {
    match value {
        StoredValue::Json(value) => value.clone(),
        StoredValue::Jsonb(value) => format_jsonb_pg_str(value),
        StoredValue::Array(values) => render_json_text_pg_array(values),
        other => stored_value_to_json(other).to_string(),
    }
}

fn render_json_text_pg_array(values: &[StoredValue]) -> String {
    let rendered: Vec<String> = values
        .iter()
        .map(render_json_text_pg_from_stored_value)
        .collect();
    format!("[{}]", rendered.join(", "))
}

fn stored_interval_to_string(interval: &StoredIntervalValue) -> String {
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

fn stored_date_to_string(days: i32) -> String {
    let epoch =
        chrono::NaiveDate::from_ymd_opt(1970, 1, 1).expect("unix epoch date should always exist");
    epoch
        .checked_add_signed(chrono::Duration::days(i64::from(days)))
        .map(|date| date.format("%Y-%m-%d").to_string())
        .unwrap_or_else(|| days.to_string())
}

fn format_jsonb_pg(value: &serde_json::Value) -> String {
    let mut out = String::new();
    write_jsonb_pg(&mut out, value);
    out
}

fn format_jsonb_pg_str(raw: &str) -> String {
    match serde_json::from_str::<serde_json::Value>(raw) {
        Ok(value) => format_jsonb_pg(&value),
        Err(_) => raw.to_owned(),
    }
}

fn sorted_jsonb_object_items(
    values: &serde_json::Map<String, serde_json::Value>,
) -> Vec<(&String, &serde_json::Value)> {
    use std::cmp::Ordering;

    let mut items: Vec<(&String, &serde_json::Value)> = values.iter().collect();
    items.sort_by(
        |(left_key, _), (right_key, _)| match left_key.len().cmp(&right_key.len()) {
            Ordering::Equal => left_key.cmp(right_key),
            other => other,
        },
    );
    items
}

fn write_jsonb_pg(out: &mut String, value: &serde_json::Value) {
    match value {
        serde_json::Value::Null => out.push_str("null"),
        serde_json::Value::Bool(value) => out.push_str(if *value { "true" } else { "false" }),
        serde_json::Value::Number(value) => out.push_str(&value.to_string()),
        serde_json::Value::String(value) => {
            if let Ok(escaped) = serde_json::to_string(value) {
                out.push_str(&escaped);
            } else {
                out.push_str("\"\"");
            }
        }
        serde_json::Value::Array(values) => {
            out.push('[');
            for (index, item) in values.iter().enumerate() {
                if index > 0 {
                    out.push_str(", ");
                }
                write_jsonb_pg(out, item);
            }
            out.push(']');
        }
        serde_json::Value::Object(values) => {
            use std::cmp::Ordering;

            let mut items: Vec<(&String, &serde_json::Value)> = values.iter().collect();
            items.sort_by(|(left_key, _), (right_key, _)| {
                match left_key.len().cmp(&right_key.len()) {
                    Ordering::Equal => left_key.cmp(right_key),
                    other => other,
                }
            });

            out.push('{');
            for (index, (key, value)) in items.into_iter().enumerate() {
                if index > 0 {
                    out.push_str(", ");
                }
                if let Ok(escaped_key) = serde_json::to_string(key) {
                    out.push_str(&escaped_key);
                } else {
                    out.push_str("\"\"");
                }
                out.push_str(": ");
                write_jsonb_pg(out, value);
            }
            out.push('}');
        }
    }
}

fn format_jsonb_pretty_pg(value: &serde_json::Value) -> String {
    let mut out = String::new();
    write_jsonb_pretty_pg(&mut out, value, 0);
    out
}

fn write_jsonb_pretty_indent(out: &mut String, depth: usize) {
    for _ in 0..depth {
        out.push_str("    ");
    }
}

fn write_jsonb_pretty_pg(out: &mut String, value: &serde_json::Value, depth: usize) {
    match value {
        serde_json::Value::Array(values) => {
            if values.is_empty() {
                out.push_str("[]");
                return;
            }

            out.push_str("[\n");
            for (index, item) in values.iter().enumerate() {
                write_jsonb_pretty_indent(out, depth + 1);
                write_jsonb_pretty_pg(out, item, depth + 1);
                if index + 1 < values.len() {
                    out.push(',');
                }
                out.push('\n');
            }
            write_jsonb_pretty_indent(out, depth);
            out.push(']');
        }
        serde_json::Value::Object(values) => {
            if values.is_empty() {
                out.push_str("{}");
                return;
            }

            out.push_str("{\n");
            let items = sorted_jsonb_object_items(values);
            for (index, (key, value)) in items.iter().enumerate() {
                write_jsonb_pretty_indent(out, depth + 1);
                if let Ok(escaped_key) = serde_json::to_string(key) {
                    out.push_str(&escaped_key);
                } else {
                    out.push_str("\"\"");
                }
                out.push_str(": ");
                write_jsonb_pretty_pg(out, value, depth + 1);
                if index + 1 < items.len() {
                    out.push(',');
                }
                out.push('\n');
            }
            write_jsonb_pretty_indent(out, depth);
            out.push('}');
        }
        _ => write_jsonb_pg(out, value),
    }
}

fn jsonb_contains(container: &serde_json::Value, containee: &serde_json::Value) -> bool {
    match (container, containee) {
        (serde_json::Value::Object(container_obj), serde_json::Value::Object(containee_obj)) => {
            containee_obj.iter().all(|(key, containee_value)| {
                container_obj
                    .get(key)
                    .is_some_and(|container_value| jsonb_contains(container_value, containee_value))
            })
        }
        (serde_json::Value::Array(container_arr), serde_json::Value::Array(containee_arr)) => {
            containee_arr.iter().all(|containee_elem| {
                container_arr
                    .iter()
                    .any(|container_elem| jsonb_contains(container_elem, containee_elem))
            })
        }
        _ => jsonb_scalar_eq(container, containee),
    }
}

fn jsonb_exists(json: &serde_json::Value, key: &str) -> bool {
    match json {
        serde_json::Value::Object(values) => values.contains_key(key),
        serde_json::Value::Array(values) => values
            .iter()
            .any(|value| matches!(value, serde_json::Value::String(candidate) if candidate == key)),
        _ => false,
    }
}

fn jsonb_exists_any<'a, I>(json: &serde_json::Value, keys: I) -> bool
where
    I: IntoIterator<Item = &'a str>,
{
    match json {
        serde_json::Value::Object(values) => keys.into_iter().any(|key| values.contains_key(key)),
        serde_json::Value::Array(values) => keys.into_iter().any(|key| {
            values.iter().any(
                |value| matches!(value, serde_json::Value::String(candidate) if candidate == key),
            )
        }),
        _ => false,
    }
}

fn jsonb_exists_all<'a, I>(json: &serde_json::Value, keys: I) -> bool
where
    I: IntoIterator<Item = &'a str>,
{
    match json {
        serde_json::Value::Object(values) => keys.into_iter().all(|key| values.contains_key(key)),
        serde_json::Value::Array(values) => keys.into_iter().all(|key| {
            values.iter().any(
                |value| matches!(value, serde_json::Value::String(candidate) if candidate == key),
            )
        }),
        _ => false,
    }
}

fn jsonb_scalar_eq(left: &serde_json::Value, right: &serde_json::Value) -> bool {
    match (left, right) {
        (serde_json::Value::Number(left), serde_json::Value::Number(right)) => {
            json_number_eq(left, right)
        }
        _ => left == right,
    }
}

fn json_number_eq(left: &serde_json::Number, right: &serde_json::Number) -> bool {
    if let (Some(left), Some(right)) = (left.as_i64(), right.as_i64()) {
        return left == right;
    }
    if let (Some(left), Some(right)) = (left.as_u64(), right.as_u64()) {
        return left == right;
    }
    if let (Some(left), Some(right)) = (left.as_i64(), right.as_u64()) {
        return left >= 0 && (left as u64) == right;
    }
    if let (Some(left), Some(right)) = (left.as_u64(), right.as_i64()) {
        return right >= 0 && left == (right as u64);
    }

    let (Some(left_f64), Some(right_f64)) = (left.as_f64(), right.as_f64()) else {
        return false;
    };

    if let Some(value) = left.as_i64() {
        return json_float_equals_i64(right_f64, value);
    }
    if let Some(value) = right.as_i64() {
        return json_float_equals_i64(left_f64, value);
    }
    if let Some(value) = left.as_u64() {
        return json_float_equals_u64(right_f64, value);
    }
    if let Some(value) = right.as_u64() {
        return json_float_equals_u64(left_f64, value);
    }

    left_f64 == right_f64
}

fn json_float_equals_i64(value: f64, int_value: i64) -> bool {
    if !value.is_finite() || value.fract() != 0.0 {
        return false;
    }
    if value < (i64::MIN as f64) || value > (i64::MAX as f64) {
        return false;
    }
    (value as i64) == int_value
}

fn json_float_equals_u64(value: f64, int_value: u64) -> bool {
    if !value.is_finite() || value.fract() != 0.0 {
        return false;
    }
    if value < 0.0 || value > (u64::MAX as f64) {
        return false;
    }
    (value as u64) == int_value
}

fn parse_pg_text_array_literal(value: &str) -> Result<Vec<String>> {
    let trimmed = value.trim();
    if trimmed.starts_with('{') && trimmed.ends_with('}') && trimmed.len() >= 2 {
        let inner = &trimmed[1..trimmed.len() - 1];
        if inner.is_empty() {
            return Ok(Vec::new());
        }
        return Ok(inner
            .split(',')
            .map(|part| part.trim().trim_matches('"').to_owned())
            .collect());
    }
    Ok(vec![trimmed.to_owned()])
}

fn json_path_from_stored_value(path: &StoredValue) -> Result<Vec<String>> {
    match path {
        StoredValue::Array(values) => values
            .iter()
            .map(|value| match value {
                StoredValue::Text(value) => Ok(value.clone()),
                other => stored_value_to_string(other),
            })
            .collect(),
        StoredValue::Text(value) => parse_pg_text_array_literal(value),
        StoredValue::Null => Ok(Vec::new()),
        other => Err(Error::Other(format!(
            "DB9 JSON path must be text[] or array literal, got {}",
            other.kind_name()
        ))),
    }
}

fn json_get_path<'a>(
    mut current: &'a serde_json::Value,
    path: &[String],
) -> Option<&'a serde_json::Value> {
    for key in path {
        match current {
            serde_json::Value::Object(values) => current = values.get(key)?,
            serde_json::Value::Array(values) => {
                let index: i64 = key.parse().ok()?;
                let index = if index < 0 {
                    (values.len() as i64 + index) as usize
                } else {
                    index as usize
                };
                current = values.get(index)?;
            }
            _ => return None,
        }
    }
    Some(current)
}

fn json_delete_path(current: &mut serde_json::Value, path: &[String]) -> bool {
    if path.is_empty() {
        return false;
    }
    if path.len() == 1 {
        let key = &path[0];
        match current {
            serde_json::Value::Object(values) => values.remove(key).is_some(),
            serde_json::Value::Array(values) => {
                if let Ok(index) = key.parse::<i64>() {
                    let index = if index < 0 {
                        values.len() as i64 + index
                    } else {
                        index
                    };
                    if index >= 0 && (index as usize) < values.len() {
                        values.remove(index as usize);
                        return true;
                    }
                }
                false
            }
            _ => false,
        }
    } else {
        let key = &path[0];
        match current {
            serde_json::Value::Object(values) => values
                .get_mut(key)
                .is_some_and(|child| json_delete_path(child, &path[1..])),
            serde_json::Value::Array(values) => {
                let Ok(index) = key.parse::<i64>() else {
                    return false;
                };
                let index = if index < 0 {
                    values.len() as i64 + index
                } else {
                    index
                };
                if index >= 0 && (index as usize) < values.len() {
                    json_delete_path(&mut values[index as usize], &path[1..])
                } else {
                    false
                }
            }
            _ => false,
        }
    }
}

fn json_text_output(value: &serde_json::Value, jsonb_text: bool) -> StoredValue {
    match value {
        serde_json::Value::Null => StoredValue::Null,
        serde_json::Value::String(value) => StoredValue::Text(value.clone()),
        other => StoredValue::Text(if jsonb_text {
            format_jsonb_pg(other)
        } else {
            other.to_string()
        }),
    }
}

fn eval_json_access_function(
    function_name: &str,
    args: Vec<StoredValue>,
    operator: InternalJsonAccessOp,
) -> Result<StoredValue> {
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

    let (json_str, jsonb_input) = match left {
        StoredValue::Text(value) | StoredValue::Json(value) => (value, false),
        StoredValue::Jsonb(value) => (value, true),
        StoredValue::Null => return Ok(StoredValue::Null),
        other => {
            return Err(Error::Other(format!(
                "DB9 function '{}' requires json/jsonb input, got {}",
                function_name,
                other.kind_name()
            )));
        }
    };

    let mut json_value: serde_json::Value = serde_json::from_str(&json_str).map_err(|err| {
        Error::Other(format!(
            "DB9 function '{}' received invalid JSON input: {err}",
            function_name
        ))
    })?;

    match operator {
        InternalJsonAccessOp::HashArrow
        | InternalJsonAccessOp::HashLongArrow
        | InternalJsonAccessOp::HashMinus => {
            let path = json_path_from_stored_value(&right)?;
            match operator {
                InternalJsonAccessOp::HashArrow => Ok(match json_get_path(&json_value, &path) {
                    Some(value) => {
                        if jsonb_input {
                            StoredValue::Jsonb(value.to_string())
                        } else {
                            StoredValue::Json(value.to_string())
                        }
                    }
                    None => StoredValue::Null,
                }),
                InternalJsonAccessOp::HashLongArrow => {
                    Ok(match json_get_path(&json_value, &path) {
                        Some(value) => json_text_output(value, jsonb_input),
                        None => StoredValue::Null,
                    })
                }
                InternalJsonAccessOp::HashMinus => {
                    json_delete_path(&mut json_value, &path);
                    Ok(StoredValue::Jsonb(json_value.to_string()))
                }
                _ => unreachable!(),
            }
        }
        InternalJsonAccessOp::Arrow | InternalJsonAccessOp::LongArrow => {
            if right.is_null() {
                return Ok(StoredValue::Null);
            }

            let accessed = match right {
                StoredValue::Text(key) => json_value.get(&key),
                StoredValue::Int32(index) => {
                    if let Some(values) = json_value.as_array() {
                        let index = if index < 0 {
                            (values.len() as i32 + index) as usize
                        } else {
                            index as usize
                        };
                        values.get(index)
                    } else {
                        None
                    }
                }
                StoredValue::Int64(index) => {
                    if let Some(values) = json_value.as_array() {
                        let index = if index < 0 {
                            (values.len() as i64 + index) as usize
                        } else {
                            index as usize
                        };
                        values.get(index)
                    } else {
                        None
                    }
                }
                other => {
                    return Err(Error::Other(format!(
                        "DB9 function '{}' JSON key must be text or integer, got {}",
                        function_name,
                        other.kind_name()
                    )));
                }
            };

            match accessed {
                None => Ok(StoredValue::Null),
                Some(value) => match operator {
                    InternalJsonAccessOp::Arrow => Ok(if jsonb_input {
                        StoredValue::Jsonb(value.to_string())
                    } else {
                        StoredValue::Json(value.to_string())
                    }),
                    InternalJsonAccessOp::LongArrow => Ok(json_text_output(value, jsonb_input)),
                    _ => unreachable!(),
                },
            }
        }
    }
}

fn eval_json_contains_function(
    function_name: &str,
    args: Vec<StoredValue>,
    contained_by: bool,
) -> Result<StoredValue> {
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

    if left.is_null() || right.is_null() {
        return Ok(StoredValue::Null);
    }

    if let (StoredValue::Array(left_values), StoredValue::Array(right_values)) = (&left, &right) {
        let (container, containee) = if contained_by {
            (right_values, left_values)
        } else {
            (left_values, right_values)
        };
        for candidate in containee {
            let mut found = false;
            for value in container.iter() {
                if matches!(values_equal(value, candidate)?, Some(true)) {
                    found = true;
                    break;
                }
            }
            if !found {
                return Ok(StoredValue::Boolean(false));
            }
        }
        return Ok(StoredValue::Boolean(true));
    }

    let parse_json = |value: StoredValue| -> Result<serde_json::Value> {
        let raw = match value {
            StoredValue::Text(value) | StoredValue::Json(value) | StoredValue::Jsonb(value) => {
                value
            }
            other => {
                return Err(Error::Other(format!(
                    "DB9 function '{}' requires json/jsonb input, got {}",
                    function_name,
                    other.kind_name()
                )));
            }
        };
        serde_json::from_str(&raw).map_err(|err| {
            Error::Other(format!(
                "DB9 function '{}' received invalid JSON input: {err}",
                function_name
            ))
        })
    };

    let left_json = parse_json(left)?;
    let right_json = parse_json(right)?;
    let result = if contained_by {
        jsonb_contains(&right_json, &left_json)
    } else {
        jsonb_contains(&left_json, &right_json)
    };
    Ok(StoredValue::Boolean(result))
}

fn eval_json_array_length_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    let json_str = match args.into_iter().next() {
        Some(StoredValue::Text(value))
        | Some(StoredValue::Json(value))
        | Some(StoredValue::Jsonb(value)) => value,
        Some(StoredValue::Null) | None => return Ok(StoredValue::Null),
        Some(other) => {
            return Err(Error::Other(format!(
                "DB9 function '{}' requires json/jsonb argument, got {}",
                function_name,
                other.kind_name()
            )));
        }
    };

    let json_value: serde_json::Value = serde_json::from_str(&json_str).map_err(|err| {
        Error::Other(format!(
            "DB9 function '{}' received invalid JSON input: {err}",
            function_name
        ))
    })?;
    match json_value {
        serde_json::Value::Array(values) => Ok(StoredValue::Int32(values.len() as i32)),
        _ => Err(Error::Other(format!(
            "DB9 function '{}' cannot get array length of a non-array",
            function_name
        ))),
    }
}

fn eval_json_typeof_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    let json_str = match args.into_iter().next() {
        Some(StoredValue::Text(value))
        | Some(StoredValue::Json(value))
        | Some(StoredValue::Jsonb(value)) => value,
        Some(StoredValue::Null) | None => return Ok(StoredValue::Null),
        Some(other) => {
            return Err(Error::Other(format!(
                "DB9 function '{}' requires json/jsonb argument, got {}",
                function_name,
                other.kind_name()
            )));
        }
    };

    let json_value: serde_json::Value = serde_json::from_str(&json_str).map_err(|err| {
        Error::Other(format!(
            "DB9 function '{}' received invalid JSON input: {err}",
            function_name
        ))
    })?;
    let type_name = match json_value {
        serde_json::Value::Null => "null",
        serde_json::Value::Bool(_) => "boolean",
        serde_json::Value::Number(_) => "number",
        serde_json::Value::String(_) => "string",
        serde_json::Value::Array(_) => "array",
        serde_json::Value::Object(_) => "object",
    };
    Ok(StoredValue::Text(type_name.to_owned()))
}

fn eval_json_build_object_function(
    function_name: &str,
    args: Vec<StoredValue>,
    jsonb_output: bool,
) -> Result<StoredValue> {
    if !args.len().is_multiple_of(2) {
        return Err(Error::Other(format!(
            "DB9 function '{}' argument list must have even number of elements",
            function_name
        )));
    }

    let mut object = serde_json::Map::new();
    let mut json_pairs = Vec::with_capacity(args.len() / 2);
    for (index, chunk) in args.chunks(2).enumerate() {
        if matches!(chunk[0], StoredValue::Null) {
            return Err(Error::Other(format!(
                "DB9 function '{}' argument {}: key must not be null",
                function_name,
                index * 2 + 1
            )));
        }

        let key = match &chunk[0] {
            StoredValue::Text(value) => value.clone(),
            other => stored_value_to_string(other)?,
        };
        let value = stored_value_to_json(&chunk[1]);
        if jsonb_output {
            object.insert(key, value);
        } else {
            json_pairs.push(format!(
                "{} : {}",
                serde_json::Value::String(key),
                render_json_text_pg_from_stored_value(&chunk[1])
            ));
        }
    }

    if jsonb_output {
        Ok(StoredValue::Jsonb(
            serde_json::Value::Object(object).to_string(),
        ))
    } else {
        Ok(StoredValue::Json(format!("{{{}}}", json_pairs.join(", "))))
    }
}

fn eval_json_build_array_function(
    _function_name: &str,
    args: Vec<StoredValue>,
    jsonb_output: bool,
) -> Result<StoredValue> {
    Ok(if jsonb_output {
        let values = args
            .into_iter()
            .map(|value| stored_value_to_json(&value))
            .collect();
        StoredValue::Jsonb(serde_json::Value::Array(values).to_string())
    } else {
        StoredValue::Json(render_json_text_pg_array(&args))
    })
}

fn eval_json_extract_path_function(
    function_name: &str,
    args: Vec<StoredValue>,
    jsonb_output: bool,
) -> Result<StoredValue> {
    let mut iter = args.into_iter();
    let json_str = match iter.next() {
        Some(StoredValue::Text(value))
        | Some(StoredValue::Json(value))
        | Some(StoredValue::Jsonb(value)) => value,
        Some(StoredValue::Null) | None => return Ok(StoredValue::Null),
        Some(other) => {
            return Err(Error::Other(format!(
                "DB9 function '{}' requires json/jsonb argument, got {}",
                function_name,
                other.kind_name()
            )));
        }
    };

    let mut json_value: serde_json::Value = serde_json::from_str(&json_str).map_err(|err| {
        Error::Other(format!(
            "DB9 function '{}' received invalid JSON input: {err}",
            function_name
        ))
    })?;

    for path_part in iter {
        let key = match path_part {
            StoredValue::Text(value) => value,
            other => stored_value_to_string(&other)?,
        };
        json_value = match json_value.get(&key) {
            Some(value) => value.clone(),
            None => return Ok(StoredValue::Null),
        };
    }

    Ok(if jsonb_output {
        StoredValue::Jsonb(json_value.to_string())
    } else {
        StoredValue::Json(json_value.to_string())
    })
}

fn eval_json_extract_path_text_function(
    function_name: &str,
    args: Vec<StoredValue>,
    jsonb_text: bool,
) -> Result<StoredValue> {
    let mut iter = args.into_iter();
    let json_str = match iter.next() {
        Some(StoredValue::Text(value))
        | Some(StoredValue::Json(value))
        | Some(StoredValue::Jsonb(value)) => value,
        Some(StoredValue::Null) | None => return Ok(StoredValue::Null),
        Some(other) => {
            return Err(Error::Other(format!(
                "DB9 function '{}' requires json/jsonb argument, got {}",
                function_name,
                other.kind_name()
            )));
        }
    };

    let mut json_value: serde_json::Value = serde_json::from_str(&json_str).map_err(|err| {
        Error::Other(format!(
            "DB9 function '{}' received invalid JSON input: {err}",
            function_name
        ))
    })?;

    for path_part in iter {
        let key = match path_part {
            StoredValue::Text(value) => value,
            other => stored_value_to_string(&other)?,
        };
        json_value = match json_value.get(&key) {
            Some(value) => value.clone(),
            None => return Ok(StoredValue::Null),
        };
    }

    Ok(json_text_output(&json_value, jsonb_text))
}

fn eval_json_pretty_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    let json_str = match args.into_iter().next() {
        Some(StoredValue::Text(value))
        | Some(StoredValue::Json(value))
        | Some(StoredValue::Jsonb(value)) => value,
        Some(StoredValue::Null) | None => return Ok(StoredValue::Null),
        Some(other) => {
            return Err(Error::Other(format!(
                "DB9 function '{}' requires json/jsonb argument, got {}",
                function_name,
                other.kind_name()
            )));
        }
    };
    let json_value: serde_json::Value = serde_json::from_str(&json_str).map_err(|err| {
        Error::Other(format!(
            "DB9 function '{}' received invalid JSON input: {err}",
            function_name
        ))
    })?;
    Ok(StoredValue::Text(format_jsonb_pretty_pg(&json_value)))
}

fn eval_to_json_function(
    function_name: &str,
    args: Vec<StoredValue>,
    jsonb_output: bool,
) -> Result<StoredValue> {
    if args.len() != 1 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 1 arg, got {}",
            function_name,
            args.len()
        )));
    }

    let rendered = stored_value_to_json(&args[0]).to_string();
    Ok(if jsonb_output {
        StoredValue::Jsonb(rendered)
    } else {
        StoredValue::Json(rendered)
    })
}

fn eval_row_to_json_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() != 1 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 1 arg, got {}",
            function_name,
            args.len()
        )));
    }

    match &args[0] {
        StoredValue::Null => Ok(StoredValue::Null),
        StoredValue::Array(values) => {
            let mut object = serde_json::Map::new();
            for (index, value) in values.iter().enumerate() {
                object.insert(format!("f{}", index + 1), stored_value_to_json(value));
            }
            Ok(StoredValue::Json(
                serde_json::Value::Object(object).to_string(),
            ))
        }
        other => Ok(StoredValue::Json(stored_value_to_json(other).to_string())),
    }
}

fn parse_jsonb_set_text_path(path: &str) -> Result<Vec<StoredValue>> {
    let mut path = path.trim();
    if path.len() >= 2 && path.starts_with('\'') && path.ends_with('\'') {
        path = &path[1..path.len() - 1];
    }
    if !path.starts_with('{') || !path.ends_with('}') {
        return Err(Error::Other("invalid text[] path literal".to_owned()));
    }

    let inner = &path[1..path.len() - 1];
    if inner.is_empty() {
        return Ok(Vec::new());
    }

    let mut elements = Vec::new();
    let mut current = String::new();
    let mut in_quotes = false;
    let mut escape_next = false;

    for ch in inner.chars() {
        if escape_next {
            current.push(ch);
            escape_next = false;
            continue;
        }
        match ch {
            '\\' if in_quotes => {
                current.push(ch);
                escape_next = true;
            }
            '"' => {
                current.push(ch);
                in_quotes = !in_quotes;
            }
            ',' if !in_quotes => {
                elements.push(current);
                current = String::new();
            }
            _ => current.push(ch),
        }
    }
    if in_quotes {
        return Err(Error::Other("invalid text[] path literal".to_owned()));
    }
    elements.push(current);

    let mut path_elems = Vec::with_capacity(elements.len());
    for element in elements {
        let element = element.trim();
        if element.len() >= 2 && element.starts_with('"') && element.ends_with('"') {
            path_elems.push(StoredValue::Text(
                element[1..element.len() - 1].replace("\\\"", "\""),
            ));
        } else if element.eq_ignore_ascii_case("NULL") {
            path_elems.push(StoredValue::Null);
        } else {
            path_elems.push(StoredValue::Text(element.to_owned()));
        }
    }
    Ok(path_elems)
}

fn eval_jsonb_set_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    let mut iter = args.into_iter();
    let json_str = match iter.next() {
        Some(StoredValue::Text(value))
        | Some(StoredValue::Json(value))
        | Some(StoredValue::Jsonb(value)) => value,
        Some(StoredValue::Null) | None => return Ok(StoredValue::Null),
        Some(other) => {
            return Err(Error::Other(format!(
                "DB9 function '{}' requires json/jsonb as first argument, got {}",
                function_name,
                other.kind_name()
            )));
        }
    };
    let path = match iter.next() {
        Some(StoredValue::Array(values)) => values,
        Some(StoredValue::Text(value)) => parse_jsonb_set_text_path(&value)?,
        Some(other) => {
            return Err(Error::Other(format!(
                "DB9 function '{}' requires array path as second argument, got {}",
                function_name,
                other.kind_name()
            )));
        }
        None => {
            return Err(Error::Other(format!(
                "DB9 function '{}' requires array path as second argument",
                function_name
            )));
        }
    };
    let new_value = match iter.next() {
        Some(StoredValue::Text(value))
        | Some(StoredValue::Json(value))
        | Some(StoredValue::Jsonb(value)) => {
            serde_json::from_str(&value).unwrap_or(serde_json::Value::String(value))
        }
        Some(StoredValue::Int32(value)) => serde_json::Value::Number(value.into()),
        Some(StoredValue::Int64(value)) => serde_json::Value::Number(value.into()),
        Some(StoredValue::Boolean(value)) => serde_json::Value::Bool(value),
        Some(StoredValue::Null) => serde_json::Value::Null,
        Some(other) => serde_json::Value::String(stored_value_to_string(&other)?),
        None => {
            return Err(Error::Other(format!(
                "DB9 function '{}' requires new value as third argument",
                function_name
            )));
        }
    };
    let create_missing = match iter.next() {
        Some(StoredValue::Boolean(value)) => value,
        Some(_) | None => true,
    };

    let mut json_value: serde_json::Value = serde_json::from_str(&json_str).map_err(|err| {
        Error::Other(format!(
            "DB9 function '{}' received invalid JSON input: {err}",
            function_name
        ))
    })?;

    fn set_at_path(
        value: &mut serde_json::Value,
        path: &[StoredValue],
        new_value: serde_json::Value,
        create_missing: bool,
    ) -> Result<bool> {
        if path.is_empty() {
            return Ok(false);
        }
        let key = match &path[0] {
            StoredValue::Text(value) => value.clone(),
            other => stored_value_to_string(other)?,
        };
        match value {
            serde_json::Value::Object(values) => {
                if path.len() == 1 {
                    if create_missing || values.contains_key(&key) {
                        values.insert(key, new_value);
                        return Ok(true);
                    }
                } else if let Some(child) = values.get_mut(&key) {
                    return set_at_path(child, &path[1..], new_value, create_missing);
                }
            }
            serde_json::Value::Array(values) => {
                let raw_index = key.parse::<isize>().map_err(|_| {
                    Error::Other(format!("invalid input syntax for type integer: \"{key}\""))
                })?;
                let index = if raw_index >= 0 {
                    Some(raw_index as usize)
                } else {
                    let abs = raw_index.unsigned_abs();
                    if abs <= values.len() {
                        Some(values.len() - abs)
                    } else {
                        None
                    }
                };
                if path.len() == 1 {
                    if let Some(index) = index {
                        if index < values.len() {
                            values[index] = new_value;
                            return Ok(true);
                        }
                    }
                    if create_missing {
                        if raw_index < 0 && index.is_none() {
                            values.insert(0, new_value);
                        } else {
                            values.push(new_value);
                        }
                        return Ok(true);
                    }
                } else if let Some(index) = index {
                    if index < values.len() {
                        return set_at_path(
                            &mut values[index],
                            &path[1..],
                            new_value,
                            create_missing,
                        );
                    }
                }
            }
            _ => {}
        }
        Ok(false)
    }

    for (index, value) in path.iter().enumerate() {
        if matches!(value, StoredValue::Null) {
            return Err(Error::Other(format!(
                "path element at position {} is null",
                index + 1
            )));
        }
    }

    if path.is_empty() {
        if matches!(
            json_value,
            serde_json::Value::Null
                | serde_json::Value::Bool(_)
                | serde_json::Value::Number(_)
                | serde_json::Value::String(_)
        ) {
            return Err(Error::Other("cannot set path in scalar".to_owned()));
        }
        return Ok(StoredValue::Jsonb(json_str));
    }

    let original_json = json_value.clone();
    if set_at_path(&mut json_value, &path, new_value, create_missing)? {
        Ok(StoredValue::Jsonb(json_value.to_string()))
    } else {
        Ok(StoredValue::Jsonb(original_json.to_string()))
    }
}

fn eval_json_exists_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let json_str = match iter.next().unwrap() {
        StoredValue::Text(value) | StoredValue::Json(value) | StoredValue::Jsonb(value) => value,
        StoredValue::Null => return Ok(StoredValue::Null),
        other => stored_value_to_string(&other)?,
    };
    let key = match iter.next().unwrap() {
        StoredValue::Text(value) => value,
        StoredValue::Null => return Ok(StoredValue::Null),
        other => stored_value_to_string(&other)?,
    };

    let json_value: serde_json::Value = serde_json::from_str(&json_str).map_err(|err| {
        Error::Other(format!(
            "DB9 function '{}' received invalid JSON input: {err}",
            function_name
        ))
    })?;
    Ok(StoredValue::Boolean(jsonb_exists(&json_value, &key)))
}

fn eval_json_exists_any_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let json_str = match iter.next().unwrap() {
        StoredValue::Text(value) | StoredValue::Json(value) | StoredValue::Jsonb(value) => value,
        StoredValue::Null => return Ok(StoredValue::Null),
        other => stored_value_to_string(&other)?,
    };
    let keys = iter.next().unwrap();

    let json_value: serde_json::Value = serde_json::from_str(&json_str).map_err(|err| {
        Error::Other(format!(
            "DB9 function '{}' received invalid JSON input: {err}",
            function_name
        ))
    })?;

    let exists_any = match keys {
        StoredValue::Array(values) => {
            if values
                .iter()
                .all(|value| matches!(value, StoredValue::Null | StoredValue::Text(_)))
            {
                jsonb_exists_any(
                    &json_value,
                    values.iter().filter_map(|value| match value {
                        StoredValue::Text(value) => Some(value.as_str()),
                        _ => None,
                    }),
                )
            } else {
                values.iter().any(|value| {
                    if let StoredValue::Null = value {
                        return false;
                    }
                    match value {
                        StoredValue::Text(value) => jsonb_exists(&json_value, value),
                        other => stored_value_to_string(other)
                            .map(|value| jsonb_exists(&json_value, &value))
                            .unwrap_or(false),
                    }
                })
            }
        }
        StoredValue::Null => return Ok(StoredValue::Null),
        other => jsonb_exists(&json_value, &stored_value_to_string(&other)?),
    };

    Ok(StoredValue::Boolean(exists_any))
}

fn eval_json_exists_all_function(
    function_name: &str,
    args: Vec<StoredValue>,
) -> Result<StoredValue> {
    if args.len() != 2 {
        return Err(Error::Other(format!(
            "DB9 function '{}' expects 2 args, got {}",
            function_name,
            args.len()
        )));
    }

    let mut iter = args.into_iter();
    let json_str = match iter.next().unwrap() {
        StoredValue::Text(value) | StoredValue::Json(value) | StoredValue::Jsonb(value) => value,
        StoredValue::Null => return Ok(StoredValue::Null),
        other => stored_value_to_string(&other)?,
    };
    let keys = iter.next().unwrap();

    let json_value: serde_json::Value = serde_json::from_str(&json_str).map_err(|err| {
        Error::Other(format!(
            "DB9 function '{}' received invalid JSON input: {err}",
            function_name
        ))
    })?;

    let exists_all = match keys {
        StoredValue::Array(values) => {
            if values
                .iter()
                .all(|value| matches!(value, StoredValue::Null | StoredValue::Text(_)))
            {
                jsonb_exists_all(
                    &json_value,
                    values.iter().filter_map(|value| match value {
                        StoredValue::Text(value) => Some(value.as_str()),
                        _ => None,
                    }),
                )
            } else {
                values.iter().all(|value| {
                    if let StoredValue::Null = value {
                        return true;
                    }
                    match value {
                        StoredValue::Text(value) => jsonb_exists(&json_value, value),
                        other => stored_value_to_string(other)
                            .map(|value| jsonb_exists(&json_value, &value))
                            .unwrap_or(false),
                    }
                })
            }
        }
        StoredValue::Null => return Ok(StoredValue::Null),
        other => jsonb_exists(&json_value, &stored_value_to_string(&other)?),
    };

    Ok(StoredValue::Boolean(exists_all))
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
        Some(StoredValue::Int32(value)) => Some(i64::from(value)),
        Some(StoredValue::Int64(value)) => Some(value),
        Some(StoredValue::Null) => return Ok(StoredValue::Null),
        Some(_) => return Ok(StoredValue::Null),
        None => None,
    };
    if start <= 0 {
        return Err(Error::Other(
            "negative substring length not allowed".to_owned(),
        ));
    }

    let result = if start > 0 {
        let replacement_len = i64::try_from(placing.chars().count()).unwrap_or(i64::MAX);
        let count = count.unwrap_or(replacement_len);
        let prefix = substring_text_positional(&base, 1, Some(start.saturating_sub(1)));
        let suffix = substring_text_positional(&base, start.saturating_add(count), None);
        let mut result = String::with_capacity(prefix.len() + placing.len() + suffix.len());
        result.push_str(&prefix);
        result.push_str(&placing);
        result.push_str(&suffix);
        result
    } else {
        let start = usize::try_from(start.saturating_sub(1).max(0)).unwrap_or(usize::MAX);
        let replacement_len = placing.chars().count();
        let count = count
            .map(|value| usize::try_from(value.max(0)).unwrap_or(usize::MAX))
            .unwrap_or(replacement_len);

        let chars: Vec<char> = base.chars().collect();
        let mut result = String::new();
        result.extend(chars.iter().take(start));
        result.push_str(&placing);
        result.extend(chars.iter().skip(start.saturating_add(count)));
        result
    };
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

fn logarithm_domain_error(value: f64) -> Error {
    Error::Other(
        if value == 0.0 {
            DB9_LOG_ZERO_MESSAGE
        } else {
            DB9_LOG_NEGATIVE_MESSAGE
        }
        .to_owned(),
    )
}

fn power_domain_error(base: f64, exponent: f64) -> Option<Error> {
    if base == 0.0 && exponent < 0.0 {
        return Some(Error::Other(DB9_POWER_ZERO_NEGATIVE_MESSAGE.to_owned()));
    }
    if base < 0.0 && exponent.fract() != 0.0 {
        return Some(Error::Other(DB9_POWER_COMPLEX_MESSAGE.to_owned()));
    }
    None
}

fn eval_sqrt_function(function_name: &str, args: Vec<StoredValue>) -> Result<StoredValue> {
    eval_unary_function(function_name, args, |value| {
        match numeric_value_as_f64(value)? {
            Some(value) if value < 0.0 => Err(Error::Other(DB9_SQRT_NEGATIVE_MESSAGE.to_owned())),
            Some(value) => Ok(StoredValue::Float64(value.sqrt())),
            None => Ok(StoredValue::Null),
        }
    })
}

fn eval_logarithm_function<F>(
    function_name: &str,
    args: Vec<StoredValue>,
    f: F,
) -> Result<StoredValue>
where
    F: FnOnce(f64) -> f64,
{
    eval_unary_function(function_name, args, |value| {
        match numeric_value_as_f64(value)? {
            Some(value) if value <= 0.0 => Err(logarithm_domain_error(value)),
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
        (Some(base), Some(exponent)) => {
            if let Some(err) = power_domain_error(base, exponent) {
                return Err(err);
            }
            Ok(StoredValue::Float64(base.powf(exponent)))
        }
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
        (StoredValue::Int32(_), StoredValue::Int32(0))
        | (StoredValue::Int64(_), StoredValue::Int64(0))
        | (StoredValue::Float64(_), StoredValue::Float64(0.0)) => {
            Err(Error::Other("division by zero".to_owned()))
        }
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
        StoredValue::Int32(value) => Ok(StoredValue::Float64(match value.cmp(&0) {
            std::cmp::Ordering::Greater => 1.0,
            std::cmp::Ordering::Less => -1.0,
            std::cmp::Ordering::Equal => 0.0,
        })),
        StoredValue::Int64(value) => Ok(StoredValue::Float64(match value.cmp(&0) {
            std::cmp::Ordering::Greater => 1.0,
            std::cmp::Ordering::Less => -1.0,
            std::cmp::Ordering::Equal => 0.0,
        })),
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
    if remaining == 11 {
        c = c.wrapping_add((tail[10] as u32) << 24);
    }
    if remaining >= 10 {
        c = c.wrapping_add((tail[9] as u32) << 16);
    }
    if remaining >= 9 {
        c = c.wrapping_add((tail[8] as u32) << 8);
    }
    if remaining >= 8 {
        b = b.wrapping_add((tail[7] as u32) << 24);
    }
    if remaining >= 7 {
        b = b.wrapping_add((tail[6] as u32) << 16);
    }
    if remaining >= 6 {
        b = b.wrapping_add((tail[5] as u32) << 8);
    }
    if remaining >= 5 {
        b = b.wrapping_add(tail[4] as u32);
    }
    if remaining >= 4 {
        a = a.wrapping_add((tail[3] as u32) << 24);
    }
    if remaining >= 3 {
        a = a.wrapping_add((tail[2] as u32) << 16);
    }
    if remaining >= 2 {
        a = a.wrapping_add((tail[1] as u32) << 8);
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

    let years = interval_field_i32(function_name, "years", args.first())?;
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
        StoredValue::Bytes(value) => Ok(format!("\\x{}", hex::encode(value))),
        StoredValue::Timestamp(value) => Ok(value.to_string()),
        StoredValue::Uuid(value) => Ok(uuid::Uuid::from_bytes(*value).to_string()),
        StoredValue::Json(value) | StoredValue::Jsonb(value) => Ok(value.clone()),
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
            | (StoredValue::Uuid(_), Db9TypeKind::Db9TypeKindUuid)
            | (StoredValue::Json(_), Db9TypeKind::Db9TypeKindJson)
            | (StoredValue::Jsonb(_), Db9TypeKind::Db9TypeKindJsonb)
            | (StoredValue::Array(_), Db9TypeKind::Db9TypeKindArray)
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
        (StoredValue::Int32(left), StoredValue::Float64(right)) => {
            int_float_equal(i64::from(*left), *right)?
        }
        (StoredValue::Float64(left), StoredValue::Int32(right)) => {
            int_float_equal(i64::from(*right), *left)?
        }
        (StoredValue::Int64(left), StoredValue::Float64(right)) => int_float_equal(*left, *right)?,
        (StoredValue::Float64(left), StoredValue::Int64(right)) => int_float_equal(*right, *left)?,
        (StoredValue::Float64(left), StoredValue::Float64(right)) => left == right,
        (StoredValue::Text(left), StoredValue::Text(right)) => left == right,
        (StoredValue::Bytes(left), StoredValue::Bytes(right)) => left == right,
        (StoredValue::Timestamp(left), StoredValue::Timestamp(right)) => left == right,
        (StoredValue::Time(left), StoredValue::Time(right)) => left == right,
        (StoredValue::Date(left), StoredValue::Date(right)) => left == right,
        (StoredValue::Uuid(left), StoredValue::Uuid(right)) => left == right,
        (StoredValue::Json(left), StoredValue::Json(right)) => left == right,
        (StoredValue::Jsonb(left), StoredValue::Jsonb(right)) => left == right,
        (StoredValue::Numeric(left), StoredValue::Numeric(right)) => {
            compare_stored_decimals(left, right) == Ordering::Equal
        }
        (StoredValue::Array(left), StoredValue::Array(right)) => {
            if left.len() != right.len() {
                false
            } else {
                let mut equal = true;
                for (left, right) in left.iter().zip(right.iter()) {
                    if !array_element_matches(left, right)? {
                        equal = false;
                        break;
                    }
                }
                equal
            }
        }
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
        (StoredValue::Float64(left), StoredValue::Float64(right)) => left
            .partial_cmp(right)
            .ok_or_else(|| Error::Other("DB9 float comparison failed".to_owned()))?,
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

fn compare_int64_and_float64(left: i64, right: f64) -> Result<Ordering> {
    if right.is_nan() {
        return Err(Error::Other("DB9 float comparison failed".to_owned()));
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

fn db9_length_delimited_field_size(payload_size: u32) -> u64 {
    1 + protobuf::rt::compute_raw_varint32_size(payload_size) as u64 + payload_size as u64
}

#[derive(Default)]
struct Db9ResponseSizeTracker {
    rows_size: u64,
}

impl Db9ResponseSizeTracker {
    fn add_row(&mut self, row: &Db9Row) {
        self.rows_size = self
            .rows_size
            .saturating_add(db9_length_delimited_field_size(row.compute_size()));
    }

    fn total_size(&self, response: &Db9SelectResponse) -> u64 {
        self.rows_size
            .saturating_add(db9_stats_field_size(response.get_stats()))
            .saturating_add(db9_warning_fields_size(response))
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

fn db9_warning_fields_size(response: &Db9SelectResponse) -> u64 {
    response
        .get_warnings()
        .iter()
        .map(|warning| db9_length_delimited_field_size(warning.len() as u32))
        .sum()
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
        let mut response_size_tracker = Db9ResponseSizeTracker::default();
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
                let row_fetch = self.fetch_row_for_index_entry(kv.key(), kv.value()).await;
                let row_bytes = row_fetch?;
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

            if self.req.has_selection() && !row_matches_selection(self.req.get_selection(), &row)? {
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
            if response_size > self.max_resp_size {
                return Err(Error::Other(format!(
                    "DB9 response size {} exceeds coprocessor max_resp_size {}",
                    response_size, self.max_resp_size,
                )));
            }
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
        let mut out = Db9SelectResponse::default();
        let mut response_size_tracker = Db9ResponseSizeTracker::default();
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

            if self.req.has_selection() && !row_matches_selection(self.req.get_selection(), &row)? {
                apply_scan_limiter(self.scan_limiter.clone(), batch_bytes).await?;
                continue;
            }

            if let Some(states) = states.as_mut() {
                for (state, spec) in states.iter_mut().zip(aggregate_specs.iter()) {
                    state.update(spec, &row)?;
                }
            } else {
                let group_values = group_key_exprs
                    .iter()
                    .map(|expr| eval_expr(expr, &row))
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
                    state.update(spec, &row)?;
                }
            }
            apply_scan_limiter(self.scan_limiter.clone(), batch_bytes).await?;
        }

        if let Some(states) = states {
            let row = encode_partial_aggregate_row(&self.req, states)?;
            response_size_tracker.add_row(&row);
            out.mut_rows().push(row);
            let stats = out.mut_stats();
            stats.set_returned_rows(stats.get_returned_rows() + 1);
            self.apply_exec_stats(&out);
            let response_size = response_size_tracker.total_size(&out);
            if response_size > self.max_resp_size {
                return Err(Error::Other(format!(
                    "DB9 response size {} exceeds coprocessor max_resp_size {}",
                    response_size, self.max_resp_size,
                )));
            }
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
                if response_size > self.max_resp_size {
                    return Err(Error::Other(format!(
                        "DB9 response size {} exceeds coprocessor max_resp_size {}",
                        response_size, self.max_resp_size,
                    )));
                }
            }
        }

        if out.get_rows().is_empty() {
            self.apply_exec_stats(&out);
        } else {
            let response_size = response_size_tracker.total_size(&out);
            if response_size > self.max_resp_size {
                return Err(Error::Other(format!(
                    "DB9 response size {} exceeds coprocessor max_resp_size {}",
                    response_size, self.max_resp_size,
                )));
            }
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
