// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{env, sync::Arc};

use api_version::ApiV2;
use cloud_server::mock_kv_engine::TestKvEngine;
use criterion::{BatchSize, black_box, measurement::Measurement};
use futures::executor::block_on;
use kvengine::test_engine::KEYSPACE_ID;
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
use tikv_alloc::CopRequestMemoryTracker;
use tikv_util::wait_op;
use txn_types::{Key, Mutation, TimeStamp, TsSet};

const REQUEST_ROW_COUNTS: [usize; 6] = [100, 200, 500, 1000, 5000, 10000];
const REQUEST_LOAD_BATCH_ROWS: usize = 1024;
const REQUEST_PAYLOAD_BYTES: usize = 95;
const REQUEST_BATCH_SIZE: usize = 1024;

type KvengineBenchStore = CloudStore<RegionSnapshot>;
type KvengineBenchWriteStore = Storage<TestKvEngine, MockLockManager, ApiV2>;

struct KvengineTableScanFixture {
    store: KvengineBenchWriteStore,
}

pub fn bench<M>(c: &mut criterion::Criterion<M>)
where
    M: Measurement,
{
    let mut group = c.benchmark_group("table_scan_kvengine_request_memory_tracking");
    for rows in REQUEST_ROW_COUNTS {
        for request_memory_tracking_enabled in [false, true] {
            group.bench_function(
                format!(
                    "KvEngine/rows={rows}/request_memory_tracking={request_memory_tracking_enabled}"
                ),
                |b| bench_kvengine_request(b, rows, request_memory_tracking_enabled),
            );
        }
    }
    group.finish();
}

fn bench_kvengine_request<M: Measurement>(
    b: &mut criterion::Bencher<'_, M>,
    rows: usize,
    request_memory_tracking_enabled: bool,
) {
    let previous_tracking_enabled =
        tidb_query_datatype::codec::batch::copr_memory_tracking_enabled();
    tidb_query_datatype::codec::batch::set_copr_memory_tracking_enabled(
        request_memory_tracking_enabled,
    );
    {
        let payload_bytes = parse_env(
            "TIKV_BENCH_KVENGINE_TABLE_SCAN_PAYLOAD_BYTES",
            REQUEST_PAYLOAD_BYTES,
        );
        let table = table_with_payload();
        let fixture = build_kvengine_fixture(&table, rows, payload_bytes);
        let columns = vec![table["id"].as_column_info()];
        let ranges = build_scan_ranges(&table, rows);

        b.iter_batched_ref(
            || {
                build_kvengine_executor(
                    &fixture,
                    &columns,
                    &ranges,
                    request_memory_tracking_enabled,
                )
            },
            |executor| {
                let mut scanned_rows = 0;
                loop {
                    let batch = black_box(block_on(executor.next_batch(REQUEST_BATCH_SIZE)));
                    scanned_rows += batch.logical_rows.len();
                    black_box(scanned_rows);
                    if assert_kvengine_bench_batch(&batch, "kvengine request") {
                        break;
                    }
                }
                assert_eq!(
                    scanned_rows, rows,
                    "kvengine request returned unexpected rows"
                );
            },
            BatchSize::SmallInput,
        );
    }
    tidb_query_datatype::codec::batch::set_copr_memory_tracking_enabled(previous_tracking_enabled);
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

fn build_scan_ranges(table: &Table, rows: usize) -> Vec<KeyRange> {
    assert!(
        rows > 0,
        "kvengine request benchmark needs at least one row"
    );
    let mut range = table.get_record_range(0, rows as i64 - 1);
    range.set_start(api_v2_table_key(range.get_start().to_vec()));
    range.set_end(api_v2_table_key(range.get_end().to_vec()));
    vec![range]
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
    for batch_start in (0..rows).step_by(REQUEST_LOAD_BATCH_ROWS) {
        let batch_end = rows.min(batch_start + REQUEST_LOAD_BATCH_ROWS);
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

fn build_kvengine_executor(
    fixture: &KvengineTableScanFixture,
    columns: &[tipb::ColumnInfo],
    ranges: &[KeyRange],
    request_memory_tracking_enabled: bool,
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
    let mut eval_config = EvalConfig::default();
    if request_memory_tracking_enabled {
        eval_config.cop_request_memory_tracker =
            Some(Arc::new(CopRequestMemoryTracker::new(KEYSPACE_ID)));
    }
    let executor = BatchTableScanExecutor::<_, ApiV2>::new(
        black_box(TikvStorage::new(store, false)),
        black_box(Arc::new(eval_config)),
        black_box(table_scan),
        black_box(ranges.to_vec()),
        Some(kvengine_snap),
        true,
        ScanRescheduleOptions::default(),
    )
    .unwrap();
    Box::new(executor)
}

fn assert_kvengine_bench_batch(batch: &BatchExecuteResult, context: &str) -> bool {
    if let Err(err) = &batch.is_drained {
        panic!("{} failed: {:?}", context, err);
    }
    !batch.is_drained.as_ref().unwrap().is_remain()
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
