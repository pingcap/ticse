// Copyright 2026 PingCAP, Inc.

use std::{cmp::Ordering, convert::TryFrom, sync::Arc, time::Instant};

use api_version::{ActiveLayout, ApiV1};
use async_trait::async_trait;
use kvproto::{
    coprocessor::{KeyRange, Response},
    db9_coprocessor::{
        Db9BinaryOp, Db9ColumnRefExpr, Db9DagRequest, Db9Expr, Db9Expr_oneof_expr, Db9FuncCallExpr,
        Db9IndexInfo, Db9NamedExpr, Db9Null, Db9Row, Db9ScanKind, Db9SelectResponse, Db9TableInfo,
        Db9Type, Db9TypeKind, Db9UnaryOp, Db9Value,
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
    metrics::{NON_TXN_COMMAND_THROTTLE_TIME_COUNTER_VEC_STATIC, ThrottleType},
    quota_limiter::QuotaLimiter,
};
use txn_types::Key;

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
    api_v3_txn_prefix: Option<Vec<u8>>,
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
            api_v3_txn_prefix: api_v3_txn_prefix_from_context(&req_ctx.context),
            row_fetch_store: None,
            scanner: None,
            exec_stats: Db9ExecStats::default(),
        })
    }

    fn validate_request(&self) -> Result<()> {
        validate_codec_version(self.req.get_codec_version())?;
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
        if self.req_ctx.context.get_isolation_level() != kvrpcpb::IsolationLevel::Si
            || self.req_ctx.context.get_stale_read()
            || self.req_ctx.context.get_replica_read()
        {
            return Err(Error::Other(INDEX_SCAN_ROW_FETCH_LOCAL_SI_ONLY.to_owned()));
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
    // exist in the current schema; full-row projection should return the
    // current schema prefix instead of erroring.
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
    if let Some(prefix) = ActiveLayout::get_keyspace_prefix(snapshot_start_key) {
        let mut scoped_key = Vec::with_capacity(prefix.len() + raw_key.len());
        scoped_key.extend_from_slice(prefix);
        scoped_key.extend_from_slice(raw_key);
        scoped_key
    } else {
        raw_key.to_vec()
    }
}

fn api_v3_txn_prefix_from_context(ctx: &kvrpcpb::Context) -> Option<Vec<u8>> {
    if ctx.get_api_version() != kvrpcpb::ApiVersion::V3 {
        return None;
    }
    ActiveLayout::identity_from_context(ctx)
        .ok()
        .map(ActiveLayout::txn_keyspace_prefix)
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
    let snapshot_start_key = ActiveLayout::txn_keyspace_prefix(
        api_version::KeyspaceIdentity::from_keyspace_id(42)
            .expect("keyspace id must fit in 24 bits"),
    );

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
#[test]
fn visible_scanned_key_strips_explicit_api_v3_prefix() {
    let prefix = [b'x', 0, 0, 0, 81, 0, 0, 12];
    let mut scanned_key = prefix.to_vec();
    scanned_key.extend_from_slice(b"d_user_key");

    assert_eq!(
        visible_scanned_key_with_prefix(&scanned_key, Some(&prefix)),
        b"d_user_key"
    );
}

#[cfg(test)]
#[test]
fn visible_scanned_key_strips_repeated_explicit_api_v3_prefix() {
    let prefix = [b'x', 0x10, 0, 7];
    let mut scanned_key = prefix.to_vec();
    scanned_key.extend_from_slice(&prefix);
    scanned_key.extend_from_slice(b"d_user_key");

    assert_eq!(
        visible_scanned_key_with_prefix(&scanned_key, Some(&prefix)),
        b"d_user_key"
    );
}

#[cfg(test)]
#[test]
fn visible_scanned_key_keeps_other_api_v3_keyspace_physical() {
    let expected_prefix = [b'x', 0, 0, 0, 81, 0, 0, 12];
    let other_prefix = [b'x', 0, 0, 0, 81, 0, 0, 13];
    let mut scanned_key = other_prefix.to_vec();
    scanned_key.extend_from_slice(b"d_user_key");

    assert_eq!(
        visible_scanned_key_with_prefix(&scanned_key, Some(&expected_prefix)),
        scanned_key.as_slice()
    );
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
fn test_db9_type(kind: Db9TypeKind) -> Db9Type {
    let mut data_type = Db9Type::default();
    data_type.set_kind(kind);
    data_type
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

    assert_eq!(encoded.get_values().len(), 1);
    assert_eq!(encoded.get_values()[0].get_int64_value(), 7);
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
        eval_function_call(&call, &test_db9_table(&[]), &row).unwrap(),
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
    visible_scanned_key_with_prefix(scanned_key, None)
}

fn visible_scanned_key_with_prefix<'a>(
    scanned_key: &'a [u8],
    expected_prefix: Option<&[u8]>,
) -> &'a [u8] {
    if let Some(prefix) = expected_prefix {
        let mut visible_key = scanned_key;
        for _ in 0..4 {
            if !visible_key.starts_with(prefix) {
                break;
            }
            visible_key = &visible_key[prefix.len()..];
        }
        return visible_key;
    }
    if let Some(prefix) = ActiveLayout::get_keyspace_prefix(scanned_key) {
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
            let value = eval_expr(is_null.get_expr(), table, row)?;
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
        Some(Db9Expr_oneof_expr::FuncCall(func_call)) => eval_function_call(func_call, table, row),
        None => Err(Error::Other("DB9 expression is missing payload".to_owned())),
    }
}

fn eval_function_call(
    func_call: &Db9FuncCallExpr,
    table: &Db9TableInfo,
    row: &StoredRow,
) -> Result<StoredValue> {
    let args = func_call
        .get_args()
        .iter()
        .map(|arg| eval_expr(arg, table, row))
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
        _ => Err(Error::Other(format!(
            "DB9 function '{}' is not supported yet",
            func_call.get_function_name()
        ))),
    }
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
    table: &Db9TableInfo,
    row: &StoredRow,
) -> Result<StoredValue> {
    let left = eval_expr(left, table, row)?;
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
            let visible_key =
                visible_scanned_key_with_prefix(kv.key(), self.api_v3_txn_prefix.as_deref());

            if !scan_key_matches_prefix(&self.scan_prefix, visible_key) {
                apply_scan_limiter(self.scan_limiter.clone(), batch_bytes).await?;
                continue;
            }

            {
                let stats = out.mut_stats();
                stats.set_scanned_keys(stats.get_scanned_keys() + 1);
            }

            let row_bytes = if uses_index_row_fetch {
                let row_fetch = self
                    .fetch_row_for_index_entry(visible_key, kv.value())
                    .await;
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
