// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{env, sync::Arc, thread, time::Duration};

use api_version::ApiV2;
use cloud_server::mock_kv_engine::TestKvEngine;
use criterion::{BatchSize, black_box, measurement::Measurement};
use futures::executor::block_on;
use kvengine::{Engine as KvEngine, WRITE_CF, test_engine::KEYSPACE_ID};
use kvproto::{coprocessor::KeyRange, kvrpcpb};
use rfstore::store::RegionSnapshot;
use test_coprocessor::{ColumnBuilder, TYPE_LONG, TYPE_VAR_CHAR, Table, TableBuilder};
use tidb_query_common::storage::scanner::ScanRescheduleOptions;
use tidb_query_datatype::{
    codec::{Datum, table as table_codec},
    expr::{EvalConfig, EvalContext},
};
use tidb_query_executors::{BatchTableScanExecutor, interface::*};
use tikv::{
    coprocessor::dag::TikvStorage,
    storage::{
        PrewriteResult, Statistics, Storage, TestStorageBuilder, TxnStatus,
        config::StorageRuntimeConfig,
        lock_manager::MockLockManager,
        txn::{CloudStore, commands},
    },
};
use tikv_util::wait_op;
use txn_types::{Key, Mutation, TimeStamp, TsSet};

const HEAVY_SEEK_ROWS: usize = 1024 * 1024;
const HEAVY_SEEK_LOAD_BATCH_ROWS: usize = 1024;
const HEAVY_SEEK_PAYLOAD_BYTES: usize = 95;
const HEAVY_SEEK_SCAN_ROWS: usize = 7;
const HEAVY_SEEK_STRIDE_ROWS: usize = 8;
const HEAVY_SEEK_BATCH_SIZE: usize = 1024;

type KvengineBenchStore = CloudStore<RegionSnapshot>;
type KvengineBenchWriteStore = Storage<TestKvEngine, MockLockManager, ApiV2>;

struct KvengineTableScanFixture {
    store: KvengineBenchWriteStore,
}

pub fn bench<M>(c: &mut criterion::Criterion<M>)
where
    M: Measurement,
{
    let mut group = c.benchmark_group("table_scan_kvengine_heavy_seek_primary_key");
    group.bench_function("KvEngine/batch/next=1024", |b| {
        let rows = parse_env("TIKV_BENCH_KVENGINE_TABLE_SCAN_ROWS", HEAVY_SEEK_ROWS);
        let payload_bytes = parse_env(
            "TIKV_BENCH_KVENGINE_TABLE_SCAN_PAYLOAD_BYTES",
            HEAVY_SEEK_PAYLOAD_BYTES,
        );
        let table = table_with_payload();
        let fixture = build_kvengine_fixture(&table, rows, payload_bytes);
        let columns = vec![table["id"].as_column_info()];
        let ranges = build_heavy_seek_ranges(&table, rows);
        let total_scan_rows = heavy_seek_scan_row_count(rows);
        assert!(
            total_scan_rows > 1,
            "kvengine heavy-seek bench needs at least two scan rows, got {}",
            total_scan_rows
        );
        let expected_batch_rows = (total_scan_rows - 1).min(HEAVY_SEEK_BATCH_SIZE);

        b.iter_batched_ref(
            || build_kvengine_executor(&fixture, &columns, &ranges),
            |executor| {
                let batch = black_box(block_on(executor.next_batch(HEAVY_SEEK_BATCH_SIZE)));
                assert_kvengine_bench_batch(&batch, expected_batch_rows, "kvengine heavy-seek");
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

fn build_heavy_seek_ranges(table: &Table, rows: usize) -> Vec<KeyRange> {
    let mut ranges = Vec::with_capacity(rows.div_ceil(HEAVY_SEEK_STRIDE_ROWS));
    for start in (0..rows).step_by(HEAVY_SEEK_STRIDE_ROWS) {
        let end = rows.min(start + HEAVY_SEEK_SCAN_ROWS);
        let mut range = table.get_record_range(start as i64, end as i64 - 1);
        range.set_start(api_v2_table_key(range.get_start().to_vec()));
        range.set_end(api_v2_table_key(range.get_end().to_vec()));
        ranges.push(range);
    }
    ranges
}

fn heavy_seek_scan_row_count(rows: usize) -> usize {
    (0..rows)
        .step_by(HEAVY_SEEK_STRIDE_ROWS)
        .map(|start| rows.min(start + HEAVY_SEEK_SCAN_ROWS) - start)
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
    let store = storage;
    let mut ts = 2;
    for batch_start in (0..rows).step_by(HEAVY_SEEK_LOAD_BATCH_ROWS) {
        let batch_end = rows.min(batch_start + HEAVY_SEEK_LOAD_BATCH_ROWS);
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
        sync_prewrite(&store, api_v2_context(), mutations, primary, start_ts).unwrap();
        sync_commit(&store, api_v2_context(), keys, start_ts, commit_ts).unwrap();
        ts += 2;
    }
    let engine = store.get_engine();
    wait_for_kvengine_write_table(&engine.engine);
    KvengineTableScanFixture { store }
}

fn sync_prewrite(
    store: &KvengineBenchWriteStore,
    ctx: kvrpcpb::Context,
    mutations: Vec<Mutation>,
    primary: Vec<u8>,
    start_ts: TimeStamp,
) -> tikv::storage::Result<PrewriteResult> {
    wait_op!(|cb| store.sched_txn_command(
        commands::Prewrite::with_context(mutations, primary, start_ts, ctx),
        cb,
    ))
    .unwrap()
}

fn sync_commit(
    store: &KvengineBenchWriteStore,
    ctx: kvrpcpb::Context,
    keys: Vec<Key>,
    start_ts: TimeStamp,
    commit_ts: TimeStamp,
) -> tikv::storage::Result<TxnStatus> {
    wait_op!(|cb| store.sched_txn_command(
        commands::Commit::new(keys, start_ts, commit_ts, false, false, ctx),
        cb,
    ))
    .unwrap()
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
    let region_snapshot = RegionSnapshot::from_snapshot(kvengine_snap.clone(), None, None);
    let store = KvengineBenchStore::new(
        region_snapshot,
        u64::MAX,
        TsSet::default(),
        TsSet::default(),
        false,
        false,
        StorageRuntimeConfig::default(),
    );
    let mut executor = BatchTableScanExecutor::<_, ApiV2>::new(
        black_box(TikvStorage::new(store, false)),
        black_box(Arc::new(EvalConfig::default())),
        black_box(table_scan),
        black_box(ranges.to_vec()),
        Some(kvengine_snap),
        None,
        true,
        ScanRescheduleOptions::default(),
    )
    .unwrap();
    let warmup_batch = block_on(executor.next_batch(1));
    assert_kvengine_bench_batch(&warmup_batch, 1, "kvengine heavy-seek warmup");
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
