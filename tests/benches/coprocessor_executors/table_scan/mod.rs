// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

pub mod fixture;
mod util;

use std::{env, sync::Arc, thread, time::Duration};

use api_version::ApiV2;
use cloud_server::mock_kv_engine::TestKvEngine;
use criterion::{black_box, measurement::Measurement, BatchSize};
use futures::executor::block_on;
use kvengine::{test_engine::KEYSPACE_ID, Engine as KvEngine, WRITE_CF};
use kvproto::{coprocessor::KeyRange, kvrpcpb};
use rfstore::store::RegionSnapshot;
use test_coprocessor::{ColumnBuilder, Table, TableBuilder, TYPE_LONG, TYPE_VAR_CHAR};
use test_storage::SyncTestStorage;
use tidb_query_datatype::{
    codec::{table as table_codec, Datum},
    expr::{EvalConfig, EvalContext},
};
use tidb_query_executors::{interface::*, BatchTableScanExecutor};
use tikv::{
    coprocessor::dag::TikvStorage,
    server::gc_worker::GcConfig,
    storage::{lock_manager::MockLockManager, txn::CloudStore, Statistics, TestStorageBuilder},
};
use txn_types::{Key, Mutation, TimeStamp, TsSet};

use crate::util::{scan_bencher::ScanBencher, store::*, BenchCase};

const ROWS: usize = 5000;
const KVENGINE_SEEK_HEAVY_ROWS: usize = 1024 * 1024;
const KVENGINE_SEEK_HEAVY_LOAD_BATCH_ROWS: usize = 1024;
const KVENGINE_SEEK_HEAVY_PAYLOAD_BYTES: usize = 95;
const KVENGINE_SEEK_HEAVY_SCAN_ROWS: usize = 7;
const KVENGINE_SEEK_HEAVY_STRIDE_ROWS: usize = 8;
const KVENGINE_SEEK_HEAVY_BATCH_SIZE: usize = 1024;

type KvengineBenchStore = CloudStore<RegionSnapshot>;
type KvengineBenchWriteStore = SyncTestStorage<TestKvEngine, ApiV2>;

/// 1 interested column, which is PK (which is in the key)
///
/// This kind of scanner is used in SQLs like SELECT COUNT(*).
fn bench_table_scan_primary_key<M>(b: &mut criterion::Bencher<'_, M>, input: &Input<M>)
where
    M: Measurement,
{
    let (table, store) = fixture::table_with_2_columns(ROWS);
    input.0.bench(
        b,
        &[table["id"].as_column_info()],
        &[table.get_record_range_all()],
        &store,
        (),
    );
}

/// 1 interested column, at the front of each row. Each row contains 100
/// columns.
///
/// This kind of scanner is used in SQLs like `SELECT COUNT(column)`.
fn bench_table_scan_datum_front<M>(b: &mut criterion::Bencher<'_, M>, input: &Input<M>)
where
    M: Measurement,
{
    let (table, store) = fixture::table_with_multi_columns(ROWS, 100);
    input.0.bench(
        b,
        &[table["col0"].as_column_info()],
        &[table.get_record_range_all()],
        &store,
        (),
    );
}

/// 2 interested columns, at the front of each row. Each row contains 100
/// columns.
fn bench_table_scan_datum_multi_front<M>(b: &mut criterion::Bencher<'_, M>, input: &Input<M>)
where
    M: Measurement,
{
    let (table, store) = fixture::table_with_multi_columns(ROWS, 100);
    input.0.bench(
        b,
        &[
            table["col0"].as_column_info(),
            table["col1"].as_column_info(),
        ],
        &[table.get_record_range_all()],
        &store,
        (),
    );
}

/// 1 interested column, at the end of each row. Each row contains 100 columns.
fn bench_table_scan_datum_end<M>(b: &mut criterion::Bencher<'_, M>, input: &Input<M>)
where
    M: Measurement,
{
    let (table, store) = fixture::table_with_multi_columns(ROWS, 100);
    input.0.bench(
        b,
        &[table["col99"].as_column_info()],
        &[table.get_record_range_all()],
        &store,
        (),
    );
}

/// 100 interested columns, all columns in the row are interested (i.e. there
/// are totally 100 columns in the row).
fn bench_table_scan_datum_all<M>(b: &mut criterion::Bencher<'_, M>, input: &Input<M>)
where
    M: Measurement,
{
    let (table, store) = fixture::table_with_multi_columns(ROWS, 100);
    input.0.bench(
        b,
        &table.columns_info(),
        &[table.get_record_range_all()],
        &store,
        (),
    );
}

/// 3 columns in the row and the last column is very long but only PK is
/// interested.
fn bench_table_scan_long_datum_primary_key<M>(b: &mut criterion::Bencher<'_, M>, input: &Input<M>)
where
    M: Measurement,
{
    let (table, store) = fixture::table_with_long_column(ROWS);
    input.0.bench(
        b,
        &[table["id"].as_column_info()],
        &[table.get_record_range_all()],
        &store,
        (),
    );
}

/// 3 columns in the row and the last column is very long but a short column is
/// interested.
fn bench_table_scan_long_datum_normal<M>(b: &mut criterion::Bencher<'_, M>, input: &Input<M>)
where
    M: Measurement,
{
    let (table, store) = fixture::table_with_long_column(ROWS);
    input.0.bench(
        b,
        &[table["foo"].as_column_info()],
        &[table.get_record_range_all()],
        &store,
        (),
    );
}

/// 3 columns in the row and the last column is very long and the long column is
/// interested.
fn bench_table_scan_long_datum_long<M>(b: &mut criterion::Bencher<'_, M>, input: &Input<M>)
where
    M: Measurement,
{
    let (table, store) = fixture::table_with_long_column(ROWS);
    input.0.bench(
        b,
        &[table["bar"].as_column_info()],
        &[table.get_record_range_all()],
        &store,
        (),
    );
}

/// 3 columns in the row and the last column is very long and the all columns
/// are interested.
fn bench_table_scan_long_datum_all<M>(b: &mut criterion::Bencher<'_, M>, input: &Input<M>)
where
    M: Measurement,
{
    let (table, store) = fixture::table_with_long_column(ROWS);
    input.0.bench(
        b,
        &[
            table["id"].as_column_info(),
            table["foo"].as_column_info(),
            table["bar"].as_column_info(),
        ],
        &[table.get_record_range_all()],
        &store,
        (),
    );
}

/// 1 interested column, but the column is missing from each row (i.e. it's
/// default value is used instead). Each row contains totally 10 columns.
fn bench_table_scan_datum_absent<M>(b: &mut criterion::Bencher<'_, M>, input: &Input<M>)
where
    M: Measurement,
{
    let (table, store) = fixture::table_with_missing_column(ROWS, 10);
    input.0.bench(
        b,
        &[table["col0"].as_column_info()],
        &[table.get_record_range_all()],
        &store,
        (),
    );
}

/// 1 interested column, but the column is missing from each row (i.e. it's
/// default value is used instead). Each row contains totally 100 columns.
fn bench_table_scan_datum_absent_large_row<M>(b: &mut criterion::Bencher<'_, M>, input: &Input<M>)
where
    M: Measurement,
{
    let (table, store) = fixture::table_with_missing_column(ROWS, 100);
    input.0.bench(
        b,
        &[table["col0"].as_column_info()],
        &[table.get_record_range_all()],
        &store,
        (),
    );
}

/// 1 interested column, which is PK. However the range given are point ranges.
fn bench_table_scan_point_range<M>(b: &mut criterion::Bencher<'_, M>, input: &Input<M>)
where
    M: Measurement,
{
    let (table, store) = fixture::table_with_2_columns(ROWS);

    let mut ranges = vec![];
    for i in 0..=1024 {
        ranges.push(table.get_record_range_one(i));
    }

    input
        .0
        .bench(b, &[table["id"].as_column_info()], &ranges, &store, ());
}

struct KvengineTableScanFixture {
    store: KvengineBenchWriteStore,
}

fn bench_table_scan_kvengine_seek_heavy_primary_key<M>(c: &mut criterion::Criterion<M>)
where
    M: Measurement,
{
    let mut group = c.benchmark_group("table_scan_kvengine_seek_heavy_primary_key");
    group.bench_function("KvEngine/batch/next=1024", |b| {
        let rows = parse_env(
            "TIKV_BENCH_KVENGINE_TABLE_SCAN_ROWS",
            KVENGINE_SEEK_HEAVY_ROWS,
        );
        let payload_bytes = parse_env(
            "TIKV_BENCH_KVENGINE_TABLE_SCAN_PAYLOAD_BYTES",
            KVENGINE_SEEK_HEAVY_PAYLOAD_BYTES,
        );
        let table = table_with_payload();
        let fixture = build_kvengine_fixture(&table, rows, payload_bytes);
        let columns = vec![table["id"].as_column_info()];
        let ranges = build_seek_heavy_ranges(&table, rows);
        let total_scan_rows = seek_heavy_scan_row_count(rows);
        assert!(
            total_scan_rows > 1,
            "kvengine seek-heavy bench needs at least two scan rows, got {}",
            total_scan_rows
        );
        let expected_batch_rows = (total_scan_rows - 1).min(KVENGINE_SEEK_HEAVY_BATCH_SIZE);

        b.iter_batched_ref(
            || build_kvengine_executor(&fixture, &columns, &ranges),
            |executor| {
                let batch = black_box(block_on(
                    executor.next_batch(KVENGINE_SEEK_HEAVY_BATCH_SIZE),
                ));
                assert_kvengine_bench_batch(
                    &batch,
                    expected_batch_rows,
                    "kvengine seek-heavy sample batch",
                );
                black_box(batch.logical_rows.len());
                let _ = black_box(batch.is_drained);
            },
            BatchSize::SmallInput,
        );
    });
    group.finish();
}

fn table_with_payload() -> Table {
    let id = ColumnBuilder::new()
        .col_type(TYPE_LONG)
        .primary_key(true)
        .build();
    let foo = ColumnBuilder::new().col_type(TYPE_LONG).build();
    let payload = ColumnBuilder::new().col_type(TYPE_VAR_CHAR).build();
    TableBuilder::new()
        .add_col("id", id)
        .add_col("foo", foo)
        .add_col("payload", payload)
        .build()
}

fn build_seek_heavy_ranges(table: &Table, rows: usize) -> Vec<KeyRange> {
    let mut ranges = Vec::with_capacity(rows.div_ceil(KVENGINE_SEEK_HEAVY_STRIDE_ROWS));
    for start in (0..rows).step_by(KVENGINE_SEEK_HEAVY_STRIDE_ROWS) {
        let end = rows.min(start + KVENGINE_SEEK_HEAVY_SCAN_ROWS);
        let mut range = table.get_record_range(start as i64, end as i64 - 1);
        range.set_start(api_v2_table_key(range.get_start().to_vec()));
        range.set_end(api_v2_table_key(range.get_end().to_vec()));
        ranges.push(range);
    }
    ranges
}

fn seek_heavy_scan_row_count(rows: usize) -> usize {
    (0..rows)
        .step_by(KVENGINE_SEEK_HEAVY_STRIDE_ROWS)
        .map(|start| rows.min(start + KVENGINE_SEEK_HEAVY_SCAN_ROWS) - start)
        .sum()
}

fn build_kvengine_fixture(
    table: &Table,
    rows: usize,
    payload_bytes: usize,
) -> KvengineTableScanFixture {
    let engine = TestKvEngine::new_default_api_v2().unwrap();
    let storage =
        TestStorageBuilder::<_, _, ApiV2>::from_engine_and_lock_mgr(engine, MockLockManager::new())
            .build()
            .unwrap();
    let store =
        SyncTestStorage::<TestKvEngine, ApiV2>::from_storage(0, storage, GcConfig::default())
            .unwrap();
    let mut ts = 2;
    for batch_start in (0..rows).step_by(KVENGINE_SEEK_HEAVY_LOAD_BATCH_ROWS) {
        let batch_end = rows.min(batch_start + KVENGINE_SEEK_HEAVY_LOAD_BATCH_ROWS);
        let kvs: Vec<_> = (batch_start..batch_end)
            .map(|row| {
                (
                    api_v2_table_key(table_codec::encode_row_key(table.id, row as i64)),
                    encoded_row_value(table, row, payload_bytes),
                )
            })
            .collect();
        let primary = kvs[0].0.clone();
        let keys: Vec<_> = kvs.iter().map(|(key, _)| Key::from_raw(key)).collect();
        let mutations = kvs
            .into_iter()
            .map(|(key, value)| Mutation::make_put(Key::from_raw(&key), value))
            .collect();
        let start_ts = TimeStamp::new(ts);
        let commit_ts = TimeStamp::new(ts + 1);
        store
            .prewrite(api_v2_context(), mutations, primary, start_ts)
            .unwrap();
        store
            .commit(api_v2_context(), keys, start_ts, commit_ts)
            .unwrap();
        ts += 2;
    }
    let engine = store.get_engine();
    wait_for_kvengine_write_table(&engine.engine);
    KvengineTableScanFixture { store }
}

fn api_v2_context() -> kvrpcpb::Context {
    let mut ctx = kvrpcpb::Context::default();
    ctx.set_api_version(kvrpcpb::ApiVersion::V2);
    ctx.set_keyspace_id(KEYSPACE_ID);
    ctx
}

fn api_v2_table_key(key: Vec<u8>) -> Vec<u8> {
    let mut prefixed_key = ApiV2::get_txn_keyspace_prefix(KEYSPACE_ID);
    prefixed_key.extend_from_slice(&key);
    prefixed_key
}

fn wait_for_kvengine_write_table(engine: &KvEngine) {
    let has_write_table = || {
        let stats = engine.get_shard_stat(1);
        stats.l0_cf_table_size[WRITE_CF] > 0
            || stats.cfs[WRITE_CF]
                .levels
                .iter()
                .any(|level| level.num_tables > 0)
    };
    for _ in 0..300 {
        if has_write_table() {
            return;
        }
        thread::sleep(Duration::from_millis(100));
    }
    let stats = engine.get_shard_stat(1);
    let levels: Vec<_> = stats.cfs[WRITE_CF]
        .levels
        .iter()
        .map(|level| (level.level, level.num_tables, level.data_size))
        .collect();
    panic!(
        "kvengine WRITE CF table is not ready: flushed={}, mem_table_count={}, mem_table_size={}, l0_table_count={}, write_l0_size={}, levels={:?}",
        stats.flushed,
        stats.mem_table_count,
        stats.mem_table_size,
        stats.l0_table_count,
        stats.l0_cf_table_size[WRITE_CF],
        levels,
    );
}

fn build_kvengine_executor(
    fixture: &KvengineTableScanFixture,
    columns: &[tipb::ColumnInfo],
    ranges: &[KeyRange],
) -> Box<dyn BatchExecutor<StorageStats = Statistics>> {
    let mut table_scan = tipb::TableScan::default();
    table_scan.set_columns(columns.to_vec().into());
    let kvengine_snap = fixture
        .store
        .get_engine()
        .engine
        .get_snap_access(1)
        .unwrap();
    let store = KvengineBenchStore::new_with_kvengine_snap(
        kvengine_snap,
        u64::MAX,
        TsSet::default(),
        Default::default(),
        false,
        false,
    );
    let mut executor = BatchTableScanExecutor::<_, ApiV2>::new(
        black_box(TikvStorage::new(store, false)),
        black_box(Arc::new(EvalConfig::default())),
        black_box(table_scan),
        black_box(ranges.to_vec()),
        None,
    )
    .unwrap();
    let warmup_batch = block_on(executor.next_batch(1));
    assert_kvengine_bench_batch(&warmup_batch, 1, "kvengine seek-heavy warmup batch");
    Box::new(executor)
}

fn assert_kvengine_bench_batch(batch: &BatchExecuteResult, expected_rows: usize, context: &str) {
    if let Err(err) = &batch.is_drained {
        panic!("{} failed: {:?}", context, err);
    }
    assert_eq!(
        batch.logical_rows.len(),
        expected_rows,
        "{} returned unexpected row count",
        context
    );
}

fn encoded_row_value(table: &Table, row: usize, payload_bytes: usize) -> Vec<u8> {
    let mut cols = vec![
        (table["id"].id, Datum::I64(row as i64)),
        (table["foo"].id, Datum::I64(row as i64)),
        (
            table["payload"].id,
            Datum::Bytes(payload_for_row(row, payload_bytes)),
        ),
    ];
    cols.sort_by_key(|(id, _)| *id);
    let ids: Vec<_> = cols.iter().map(|(id, _)| *id).collect();
    let values: Vec<_> = cols.into_iter().map(|(_, value)| value).collect();
    table_codec::encode_row(&mut EvalContext::default(), values, &ids).unwrap()
}

fn payload_for_row(row: usize, payload_bytes: usize) -> Vec<u8> {
    let mut seed = row as u64 ^ 0x9e37_79b9_7f4a_7c15;
    let mut payload = Vec::with_capacity(payload_bytes);
    for _ in 0..payload_bytes {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        payload.push(b'a' + (seed % 26) as u8);
    }
    payload
}

fn parse_env<T>(name: &str, default: T) -> T
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    match env::var(name) {
        Ok(value) => value
            .parse::<T>()
            .unwrap_or_else(|err| panic!("invalid {}={}: {}", name, value, err)),
        Err(_) => default,
    }
}

#[derive(Clone)]
struct Input<M>(Box<dyn ScanBencher<util::TableScanParam, M>>)
where
    M: Measurement + 'static;

impl<M> Input<M>
where
    M: Measurement + 'static,
{
    pub fn new<T: ScanBencher<util::TableScanParam, M> + 'static>(b: T) -> Self {
        Self(Box::new(b))
    }
}

impl<M> std::fmt::Display for Input<M>
where
    M: Measurement + 'static,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0.name())
    }
}

pub fn bench<M>(c: &mut criterion::Criterion<M>)
where
    M: Measurement + 'static,
{
    let mut inputs = vec![
        Input::new(util::BatchTableScanNext1024Bencher::<MemStore>::new()),
        Input::new(util::TableScanDagBencher::<RocksStore>::new(false, ROWS)),
        Input::new(util::TableScanDagBencher::<RocksStore>::new(true, ROWS)),
    ];
    if crate::util::bench_level() >= 2 {
        let mut additional_inputs = vec![
            Input::new(util::BatchTableScanNext1024Bencher::<RocksStore>::new()),
            Input::new(util::TableScanDagBencher::<MemStore>::new(false, ROWS)),
            Input::new(util::TableScanDagBencher::<MemStore>::new(true, ROWS)),
        ];
        inputs.append(&mut additional_inputs);
    }

    let mut cases = vec![
        BenchCase::new("table_scan_primary_key", bench_table_scan_primary_key),
        BenchCase::new("table_scan_long_datum_all", bench_table_scan_long_datum_all),
        BenchCase::new(
            "table_scan_datum_absent_large_row",
            bench_table_scan_datum_absent_large_row,
        ),
    ];
    if crate::util::bench_level() >= 1 {
        let mut additional_cases = vec![
            BenchCase::new("table_scan_datum_front", bench_table_scan_datum_front),
            BenchCase::new("table_scan_datum_all", bench_table_scan_datum_all),
            BenchCase::new("table_scan_point_range", bench_table_scan_point_range),
        ];
        cases.append(&mut additional_cases);
    }
    if crate::util::bench_level() >= 2 {
        let mut additional_cases = vec![
            BenchCase::new(
                "table_scan_datum_multi_front",
                bench_table_scan_datum_multi_front,
            ),
            BenchCase::new("table_scan_datum_end", bench_table_scan_datum_end),
            BenchCase::new(
                "table_scan_long_datum_primary_key",
                bench_table_scan_long_datum_primary_key,
            ),
            BenchCase::new(
                "table_scan_long_datum_normal",
                bench_table_scan_long_datum_normal,
            ),
            BenchCase::new(
                "table_scan_long_datum_long",
                bench_table_scan_long_datum_long,
            ),
            BenchCase::new("table_scan_datum_absent", bench_table_scan_datum_absent),
        ];
        cases.append(&mut additional_cases);
    }

    cases.sort();
    for case in cases {
        let mut group = c.benchmark_group(case.get_name());
        for input in inputs.iter() {
            group.bench_with_input(
                criterion::BenchmarkId::from_parameter(input),
                input,
                case.get_fn(),
            ); // TODO: add parameter for each bench
        }
        group.finish();
    }

    bench_table_scan_kvengine_seek_heavy_primary_key(c);
}
