// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
    thread,
};

use kvengine::{
    dfs::{DFSConfig, S3Fs},
    table::table::Row,
    SnapAccess,
};
use kvproto::{
    coprocessor::{self as coppb, Request},
    kvrpcpb::{Context, Mutation},
};
use protobuf::Message;
use rfstore::store::RegionSnapshot;
use test_cloud_server::{client::ClusterClient, ServerCluster};
use test_coprocessor::{
    next_id, offset_for_column, Column, ColumnBuilder, DagChunkSpliter, DagSelect, Table,
    TableBuilder, TYPE_LONG, TYPE_VAR_CHAR,
};
use tidb_query_datatype::{
    codec::{datum, table, Datum},
    expr::EvalContext,
};
use tikv::coprocessor::{RemoteAnalysisRequest, REQ_TYPE_ANALYZE, REQ_TYPE_CHECKSUM, REQ_TYPE_DAG};
use tikv_util::{config::ReadableSize, info, quota_limiter::QuotaLimiter};
use tipb::{
    AnalyzeColumnsReq, AnalyzeReq, AnalyzeType, ChecksumRequest, Chunk, Executor, Expr, ExprType,
    ScalarFuncSig, SelectResponse,
};

use crate::alloc_node_id;

const FLAG_IGNORE_TRUNCATE: u64 = 1;
const FLAG_TRUNCATE_AS_WARNING: u64 = 1 << 1;

// sort_by sorts the `$v`(a vector of `Vec<Datum>`) by the $index elements in
/// `Vec<Datum>`
macro_rules! sort_by {
    ($v:ident, $index:expr, $t:ident) => {
        $v.sort_by(|a, b| match (&a[$index], &b[$index]) {
            (Datum::Null, Datum::Null) => std::cmp::Ordering::Equal,
            (Datum::$t(a), Datum::$t(b)) => a.cmp(&b),
            (Datum::Null, _) => std::cmp::Ordering::Less,
            (_, Datum::Null) => std::cmp::Ordering::Greater,
            _ => unreachable!(),
        });
    };
}

// FIXME: The break points don't work and so the test fails.
pub struct ProductTable(test_coprocessor::Table);

// FIXME: We don't create the indexes etc. nor store in the proper table format.
impl ProductTable {
    pub fn new() -> ProductTable {
        let id = ColumnBuilder::new()
            .col_type(TYPE_LONG)
            .primary_key(true)
            .build();
        let idx_id = next_id();
        let name = ColumnBuilder::new()
            .col_type(TYPE_VAR_CHAR)
            .index_key(idx_id)
            .build();
        let count = ColumnBuilder::new()
            .col_type(TYPE_LONG)
            .index_key(idx_id)
            .build();
        let table = TableBuilder::new()
            .add_col("id", id)
            .add_col("name", name)
            .add_col("count", count)
            .build();
        ProductTable(table)
    }
}

impl Default for ProductTable {
    fn default() -> Self {
        Self::new()
    }
}

impl std::ops::Deref for ProductTable {
    type Target = Table;

    fn deref(&self) -> &Table {
        &self.0
    }
}

#[cfg(test)]
struct Breakpoint {
    // tx: Sender<()>,
    // rx: Receiver<()>,
}

#[cfg(test)]
impl Breakpoint {
    // pub fn new(name: &str) -> Self {
    // assert!(fail::has_failpoints());
    // let (tx_0, rx_0) = mpsc::bounded::<()>(1);
    // let (tx_1, rx_1) = mpsc::bounded::<()>(1);

    // let breakpoint = {
    // move || {
    // let _ = tx_0.send(());
    // let _ = rx_1.recv();
    // }
    // };

    // fail::cfg_callback(name, breakpoint).unwrap();

    // Self { tx: tx_1, rx: rx_0 }
    // }

    // pub fn wait(&self, timeout_in_secs: u64) {
    // FIXME: This times out and crashes because the failpoints don't work for some
    // reason.
    // self.rx
    // .recv_timeout(Duration::from_secs(timeout_in_secs))
    // .unwrap();
    // }

    // pub fn resume(&self) {
    // let _ = self.tx.send(());
    // }

    fn list() {
        for (failpoint, __) in fail::list() {
            println!("failpoint: {}", failpoint);
        }
    }
}

fn check_chunk_datum_count(chunks: &[Chunk], datum_limit: usize) {
    let mut iter = chunks.iter();
    let res = iter.any(|x| datum::decode(&mut x.get_rows_data()).unwrap().len() != datum_limit);
    if res {
        assert!(iter.next().is_none());
    }
}

#[cfg(test)]
fn insert_rows(client: &mut ClusterClient, start: usize, end: usize) {
    client.put_kv(start..end, i_to_key, i_to_val);
}

#[cfg(test)]
fn create_cluster<F>(update_conf: F) -> (u16, ServerCluster)
where
    F: Fn(u16, &mut tikv::config::TikvConfig),
{
    let node_id = alloc_node_id();

    (node_id, ServerCluster::new(vec![node_id], update_conf))
}

#[cfg(test)]
fn fetch_snapshot(
    client: &mut ClusterClient,
    start_ts: u64,
    key_ranges: coppb::KeyRange,
) -> (Vec<u8>, Vec<u8>, kvproto::kvrpcpb::Context) {
    match client.get_memtable_snapshot(None, start_ts, vec![key_ranges]) {
        Ok((row_data, change_set_data, ctx)) => (row_data, change_set_data, ctx),
        Err(e) => panic!("get_memtable_snapshot failed: {}", e),
    }
}

#[cfg(test)]
fn i_to_key(i: usize) -> Vec<u8> {
    format!("key_{:03}", i).into_bytes()
}

#[cfg(test)]
fn i_to_val(i: usize) -> Vec<u8> {
    format!("val_{:03}", i).into_bytes().repeat(100)
}

#[cfg(test)]
fn create_ranges(start: usize, end: usize) -> coppb::KeyRange {
    let mut range = coppb::KeyRange::default();

    range.set_start(i_to_key(start).to_vec());
    range.set_end(i_to_key(end).to_vec());

    range
}

#[cfg(test)]
fn print(row_data: &Vec<u8>, change_set_data: &[u8], ctx: &kvproto::kvrpcpb::Context) {
    let rows: Vec<Row> = bincode::deserialize(row_data.as_slice()).unwrap();
    let mut change_set = kvenginepb::ChangeSet::default();
    change_set.merge_from_bytes(change_set_data).unwrap();

    info!("Number of rows: {}", rows.len());
    for row in rows {
        info!(
            "{:?} : {:?} => {:?}",
            std::str::from_utf8(&row.key).unwrap(),
            row.user_meta,
            std::str::from_utf8(&row.value).unwrap()
        );
    }
    info!("changeset: {:?}, ctx: {:?}", change_set, ctx);
}

#[cfg(test)]
fn load_dfs_config() -> DFSConfig {
    let mut dfs_config = DFSConfig::default();

    // dfs_config.s3_endpoint = "local".to_owned();
    dfs_config.s3_endpoint = "http://192.168.1.2:8900".to_owned();

    dfs_config.prefix = "cse".to_owned();
    dfs_config.s3_key_id = "minioadmin".to_owned();
    dfs_config.s3_secret_key = "minioadmin".to_owned();
    dfs_config.s3_bucket = "cse".to_owned();
    dfs_config.s3_region = "local".to_owned();

    dfs_config.zstd_compression_level = "3".to_string();

    info!("using DFSConfig: {:?}", dfs_config);

    dfs_config
}

#[test]
fn test_basic() {
    test_util::init_log_for_test();

    let (_, mut cluster) = create_cluster(|_, conf| {
        conf.rocksdb.writecf.write_buffer_size = tikv_util::config::ReadableSize::kb(256)
    });
    let mut client = cluster.new_client();

    insert_rows(&mut client, 0, 100);

    let key_ranges = create_ranges(10, 15);
    let (rows, change_set, ctx) = fetch_snapshot(&mut client, 100, key_ranges);

    print(&rows, &change_set, &ctx);

    cluster.stop();
}

#[test]
fn test_lock_conflict() {
    test_util::init_log_for_test();

    let (_, mut cluster) = create_cluster(|_, conf| {
        conf.rocksdb.writecf.write_buffer_size = tikv_util::config::ReadableSize::kb(256)
    });

    // let breakpoint = Breakpoint::new("kv_commit");

    {
        let mut client = cluster.new_client();

        let t = thread::spawn(move || {
            insert_rows(&mut client, 0, 100);
        });

        // FIXME: Until crate::fail works we have to skip the lock test.
        let _ = t.join();
    }

    let mut client = cluster.new_client();

    // breakpoint.wait(1);

    // match client.get_memtable_snapshot(100, ranges.clone()) {
    // Ok((..)) => panic!("Should not succeed"),
    // Err(e) => println!("get_memtable_snapshot failed: {}", e),
    // }

    // breakpoint.resume();

    let key_ranges = create_ranges(50, 55);
    let (rows, change_set, ctx) = fetch_snapshot(&mut client, 100, key_ranges);

    print(&rows, &change_set, &ctx);

    cluster.stop();

    Breakpoint::list();
}

#[test]
fn test_analyze_and_checksum() {
    test_util::init_log_for_test();

    let dfs_config = load_dfs_config();

    let (_, mut cluster) = create_cluster(|_, conf| {
        // conf.rocksdb.writecf.write_buffer_size =
        // tikv_util::config::ReadableSize::kb(256);
        conf.dfs = dfs_config.clone();
    });

    let _pd_client = cluster.get_pd_client();
    let mut client = cluster.new_client();

    for i in (0..5000).step_by(1000) {
        insert_rows(&mut client, i, i + 1000);
        info!("inserted {} rows", i + 1000);
    }

    let key_range = create_ranges(10, 20);
    let (rows, change_set, ctx) = fetch_snapshot(&mut client, 100, key_range);

    print(&rows, &change_set, &ctx);

    let dfs = Arc::new(kvengine::dfs::S3Fs::new(
        dfs_config.prefix,
        dfs_config.s3_endpoint,
        dfs_config.s3_key_id,
        dfs_config.s3_secret_key,
        dfs_config.s3_region,
        dfs_config.s3_bucket,
    ));

    let f = async {
        let t = ProductTable::new();
        let mut col_req = tipb::AnalyzeColumnsReq::default();
        col_req.set_columns_info(t.columns_info().into());

        let mut analy_req = tipb::AnalyzeReq::default();
        analy_req.set_tp(tipb::AnalyzeType::TypeColumn);
        analy_req.set_col_req(col_req);

        let mut req = coppb::Request::default();
        req.set_context(Default::default());
        req.set_start_ts(200);

        let key_ranges = vec![t.get_record_range(10, 20)];
        let (smallest_key, biggest_key) = (key_ranges[0].start.clone(), key_ranges[0].end.clone());

        req.set_ranges(key_ranges.into());
        req.set_tp(REQ_TYPE_ANALYZE);
        req.set_data(analy_req.write_to_bytes().unwrap());

        let mut remote_req = RemoteAnalysisRequest::default();
        remote_req.req_bytes = req.get_data().to_vec();

        let snap_access = SnapAccess::construct_snapshot(
            dfs.clone(),
            smallest_key,
            biggest_key,
            &rows,
            &change_set,
        )
        .await;
        let snap = rfstore::store::RegionSnapshot::from_snapshot(snap_access);
        let (tx, rx) = tokio::sync::oneshot::channel();

        std::thread::spawn(move || {
            let f = tikv::coprocessor::parse_request_and_handle_remote_cop::<RegionSnapshot>(
                req,
                None,
                std::time::Duration::default(),
                QuotaLimiter::default().into(),
                snap,
            );
            let result = futures::executor::block_on(f);
            tx.send(result).unwrap();
        });

        match rx.await.unwrap() {
            Ok(data) => info!("Analyze Ok: {:?}", data),
            Err(e) => panic!("Analyze failed: {:?}!", e),
        }
    };

    futures::executor::block_on(f);

    let f = async {
        let t = ProductTable::new();
        let checksum = tipb::ChecksumRequest::default();
        let mut req = coppb::Request::default();
        req.set_context(ctx);
        req.set_start_ts(200);

        let key_ranges = vec![t.get_record_range(20, 30)];
        let (smallest_key, biggest_key) = (key_ranges[0].start.clone(), key_ranges[0].end.clone());

        req.set_ranges(key_ranges.into());
        req.set_tp(REQ_TYPE_CHECKSUM);
        req.set_data(checksum.write_to_bytes().unwrap());

        let snap_access = SnapAccess::construct_snapshot(
            dfs.clone(),
            smallest_key,
            biggest_key,
            &rows,
            &change_set,
        )
        .await;
        let snap = rfstore::store::RegionSnapshot::from_snapshot(snap_access);
        let (tx, rx) = tokio::sync::oneshot::channel();

        std::thread::spawn(move || {
            let f = tikv::coprocessor::parse_request_and_handle_remote_cop::<RegionSnapshot>(
                req,
                None,
                std::time::Duration::default(),
                QuotaLimiter::default().into(),
                snap,
            );
            let result = futures::executor::block_on(f);
            tx.send(result).unwrap();
        });

        match rx.await.unwrap() {
            Ok(data) => info!("Checksum Ok: {:?}", data),
            Err(e) => panic!("Checksum failed: {:?}!", e),
        }
    };

    futures::executor::block_on(f);

    cluster.stop();
}

#[test]
fn test_stack_guard() {
    test_util::init_log_for_test();

    let rows = vec![
        (1, Some("v:0"), 1),
        (2, Some("v:4"), 1),
        (3, Some("v:5"), 1),
        (4, Some("v:3"), 1),
        (5, Some("v:1"), 1),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);

    dag_test.insert(&rows);

    let req = {
        let mut expr = Expr::default();
        for _ in 0..101 {
            let mut e = Expr::default();
            e.mut_children().push(expr);
            expr = e;
        }
        let mut e = Executor::default();
        e.mut_selection().mut_conditions().push(expr);
        let mut dag = tipb::DagRequest::default();
        dag.mut_executors().push(e);
        let mut req = coppb::Request::default();
        req.set_tp(REQ_TYPE_DAG);
        req.set_data(dag.write_to_bytes().unwrap());
        req
    };

    let select_key_range = dag_test.get_key_range_all();
    let snapshot = dag_test.fetch_snapshot(100, vec![select_key_range]);
    let quota_limiter = Arc::new(QuotaLimiter::default());
    match dag_test.execute(snapshot, quota_limiter, req) {
        Ok(_) => panic!("Should fail"),
        Err(e) => info!("E: {}", e),
    }

    dag_test.shutdown();
}

#[test]
fn test_select_all_scan() {
    test_util::init_log_for_test();

    let rows = vec![
        (1, Some("v:1"), 1),
        (2, Some("v:2"), 1),
        (3, Some("v:3"), 1),
        (4, Some("v:4"), 1),
        (5, Some("v:5"), 1),
        (6, Some("v:6"), 1),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);

    dag_test.insert(&rows);

    let select_key_range = dag_test.get_key_range_all();
    let snapshot = dag_test.fetch_snapshot(100, vec![select_key_range]);

    let req = {
        DagSelect::from(&product)
            .output_offsets(Some(vec![0, 1, 2]))
            .key_ranges(vec![dag_test.get_key_range_all()])
            .build_with_start_ts(dag_test.client.get_ts())
    };

    let quota_limiter = Arc::new(QuotaLimiter::default());
    quota_limiter.set_read_bandwidth_limit(ReadableSize::kb(1), true);

    let cop_resp = match dag_test.execute(snapshot, quota_limiter.clone(), req) {
        Ok(resp) => resp,
        Err(e) => panic!("{}", e),
    };

    let mut resp = tipb::SelectResponse::default();
    resp.merge_from_bytes(cop_resp.get_data()).unwrap();

    let mut total_chunk_size = 0;
    for chunk in resp.get_chunks() {
        total_chunk_size += chunk.get_rows_data().len();
    }

    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 3);
    for (row, (id, name, cnt)) in spliter.zip(rows) {
        let name_datum = name.map(|s| s.as_bytes()).into();
        let expected_encoded = datum::encode_value(
            &mut EvalContext::default(),
            &[Datum::I64(id), name_datum, cnt.into()],
        )
        .unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), &row).unwrap();
        assert_eq!(result_encoded, &*expected_encoded);
    }
    assert_eq!(
        quota_limiter.total_read_bytes_consumed(true),
        total_chunk_size
    ); // the consume_sample is called due to read bytes quota

    dag_test.shutdown();
}

#[test]
fn test_batch_row_limit() {
    test_util::init_log_for_test();

    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:4"), 3),
        (4, Some("name:3"), 1),
        (5, Some("name:1"), 4),
    ];

    let batch_row_limit = 3;
    let chunk_datum_limit = batch_row_limit * 3; // we have 3 fields.
    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);

    dag_test.insert(&rows);

    // let mut cfg = Config::default();
    // cfg.end_point_batch_row_limit = batch_row_limit;

    let req = DagSelect::from(&product).build();

    let mut resp = dag_test.select_all(req);

    check_chunk_datum_count(resp.get_chunks(), chunk_datum_limit);

    let splitter = DagChunkSpliter::new(resp.take_chunks().into(), 3);

    for (row, (id, name, count)) in splitter.zip(rows) {
        let name_datum = name.map(|s| s.as_bytes()).into();
        let expected_encoded = datum::encode_value(
            &mut EvalContext::default(),
            &[Datum::I64(id), name_datum, count.into()],
        )
        .unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), &row).unwrap();
        assert_eq!(result_encoded, &*expected_encoded);
    }

    dag_test.shutdown();
}

// FIXME: Relies on: parse_and_handle_unary_request
// #[test]
// fn test_scan_detail() {
// test_util::init_log_for_test();

// let rows = vec![
// (1, Some("name:0"), 2),
// (2, Some("name:4"), 3),
// (4, Some("name:3"), 1),
// (5, Some("name:1"), 4),
// ];

// let product = ProductTable::new();
// let mut dag_test = DagTest::new(&product);

// dag_test.insert(&rows);

// let mut cfg = Config::default();
// cfg.end_point_batch_row_limit = 50;

// let reqs = vec![
// DagSelect::from(&product).build(),
// DagSelect::from_index(&product, &product["name"]).build(),
// ];

// for mut req in reqs {
// req.mut_context().set_record_scan_stat(true);
// req.mut_context().set_record_time_stat(true);

// let select_key_range = dag_test.get_key_range_all();
// let snapshot = dag_test.fetch_snapshot(100, vec![select_key_range]);

// snapshot.print_to_info();

// let quota_limiter = Arc::new(QuotaLimiter::default());
// FIXME: This will not work, we need to call: parse_and_handle_unary_request
// let cop_resp = match dag_test.execute(snapshot, quota_limiter, req) {
// Ok(resp) => resp,
// Err(e) => panic!("{}", e),
// };

// assert!(cop_resp.get_exec_details().has_time_detail());
// let scan_detail = cop_resp.get_exec_details().get_scan_detail();
// Values would occur in data cf are inlined in write cf.
// assert_eq!(scan_detail.get_write().get_total(), 5);
// assert_eq!(scan_detail.get_write().get_processed(), 4);
// assert_eq!(scan_detail.get_lock().get_total(), 1);

// assert!(cop_resp.get_exec_details_v2().has_time_detail());
// let scan_detail_v2 = cop_resp.get_exec_details_v2().get_scan_detail_v2();
// assert_eq!(scan_detail_v2.get_total_versions(), 5);
// assert_eq!(scan_detail_v2.get_processed_versions(), 4);
// assert!(scan_detail_v2.get_processed_versions_size() > 0);
// }
// }

#[test]
fn test_group_by() {
    test_util::init_log_for_test();

    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:2"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:1"), 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);

    dag_test.insert(&rows);

    // for dag
    let req = DagSelect::from(&product)
        .group_by(&[&product["name"]])
        .output_offsets(Some(vec![0]))
        .build();

    let mut resp = dag_test.select_all(req);

    // should only have name:0, name:2 and name:1
    let mut row_count = 0;
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 1);
    let mut results = spliter.collect::<Vec<Vec<Datum>>>();
    sort_by!(results, 0, Bytes);
    for (row, name) in results.iter().zip(&[b"name:0", b"name:1", b"name:2"]) {
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &[Datum::Bytes(name.to_vec())])
                .unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), row).unwrap();
        assert_eq!(result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, 3);

    dag_test.shutdown();
}

#[test]
fn test_aggr_count() {
    test_util::init_log_for_test();

    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 4),
        (7, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);

    dag_test.insert(&rows);

    let exp = vec![
        (Datum::Null, 1),
        (Datum::Bytes(b"name:0".to_vec()), 2),
        (Datum::Bytes(b"name:3".to_vec()), 1),
        (Datum::Bytes(b"name:5".to_vec()), 2),
    ];

    // for dag
    let req = DagSelect::from(&product)
        .count(&product["count"])
        .group_by(&[&product["name"]])
        .output_offsets(Some(vec![0, 1]))
        .build();

    let mut resp = dag_test.select_all(req);

    let mut row_count = 0;
    let exp_len = exp.len();
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 2);
    let mut results = spliter.collect::<Vec<Vec<Datum>>>();
    sort_by!(results, 1, Bytes);
    for (row, (name, cnt)) in results.iter().zip(exp) {
        let expected_datum = vec![Datum::U64(cnt), name];
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &expected_datum).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, exp_len);

    let exp = vec![
        (vec![Datum::Null, Datum::I64(4)], 1),
        (vec![Datum::Bytes(b"name:0".to_vec()), Datum::I64(1)], 1),
        (vec![Datum::Bytes(b"name:0".to_vec()), Datum::I64(2)], 1),
        (vec![Datum::Bytes(b"name:3".to_vec()), Datum::I64(3)], 1),
        (vec![Datum::Bytes(b"name:5".to_vec()), Datum::I64(4)], 2),
    ];

    // for dag
    let req = DagSelect::from(&product)
        .count(&product["id"])
        .group_by(&[&product["name"], &product["count"]])
        .build();

    let mut resp = dag_test.select_all(req);

    let mut row_count = 0;
    let exp_len = exp.len();
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 3);
    let mut results = spliter.collect::<Vec<Vec<Datum>>>();
    sort_by!(results, 1, Bytes);
    for (row, (gk_data, cnt)) in results.iter().zip(exp) {
        let mut expected_datum = vec![Datum::U64(cnt)];
        expected_datum.extend_from_slice(gk_data.as_slice());
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &expected_datum).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, exp_len);

    dag_test.shutdown();
}

#[test]
fn test_aggr_first() {
    test_util::init_log_for_test();

    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (3, Some("name:5"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 4),
        (7, None, 4),
        (8, None, 5),
        (9, Some("name:5"), 5),
        (10, None, 6),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);

    dag_test.insert(&rows);

    let exp = vec![
        (Datum::Null, 7),
        (Datum::Bytes(b"name:0".to_vec()), 1),
        (Datum::Bytes(b"name:3".to_vec()), 2),
        (Datum::Bytes(b"name:5".to_vec()), 3),
    ];

    // for dag
    let req = DagSelect::from(&product)
        .first(&product["id"])
        .group_by(&[&product["name"]])
        .output_offsets(Some(vec![0, 1]))
        .build();

    let mut resp = dag_test.select_all(req);

    let mut row_count = 0;
    let exp_len = exp.len();
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 2);
    let mut results = spliter.collect::<Vec<Vec<Datum>>>();
    sort_by!(results, 1, Bytes);
    for (row, (name, id)) in results.iter().zip(exp) {
        let expected_datum = vec![Datum::I64(id), name];
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &expected_datum).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, exp_len);

    let exp = vec![
        (5, Datum::Null),
        (6, Datum::Null),
        (2, Datum::Bytes(b"name:0".to_vec())),
        (1, Datum::Bytes(b"name:0".to_vec())),
        (3, Datum::Bytes(b"name:3".to_vec())),
        (4, Datum::Bytes(b"name:5".to_vec())),
    ];

    // for dag
    let req = DagSelect::from(&product)
        .first(&product["name"])
        .group_by(&[&product["count"]])
        .output_offsets(Some(vec![0, 1]))
        .build();

    let mut resp = dag_test.select_all(req);

    let mut row_count = 0;
    let exp_len = exp.len();
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 2);
    let mut results = spliter.collect::<Vec<Vec<Datum>>>();
    sort_by!(results, 0, Bytes);
    for (row, (count, name)) in results.iter().zip(exp) {
        let expected_datum = vec![name, Datum::I64(count)];
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &expected_datum).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, exp_len);

    dag_test.shutdown();
}

#[test]
fn test_aggr_avg() {
    test_util::init_log_for_test();

    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 4),
        (7, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);

    dag_test.insert(&rows);

    Insert::new(&mut dag_test.client, &product)
        .set(&product["id"], Datum::I64(8))
        .set(&product["name"], Datum::Bytes(b"name:4".to_vec()))
        .set(&product["count"], Datum::Null)
        .execute();

    let exp = vec![
        (Datum::Null, (Datum::Dec(4.into()), 1)),
        (Datum::Bytes(b"name:0".to_vec()), (Datum::Dec(3.into()), 2)),
        (Datum::Bytes(b"name:3".to_vec()), (Datum::Dec(3.into()), 1)),
        (Datum::Bytes(b"name:4".to_vec()), (Datum::Null, 0)),
        (Datum::Bytes(b"name:5".to_vec()), (Datum::Dec(8.into()), 2)),
    ];

    // for dag
    let req = DagSelect::from(&product)
        .avg(&product["count"])
        .group_by(&[&product["name"]])
        .build();

    let mut resp = dag_test.select_all(req);

    let mut row_count = 0;
    let exp_len = exp.len();
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 3);
    let mut results = spliter.collect::<Vec<Vec<Datum>>>();
    sort_by!(results, 2, Bytes);
    for (row, (name, (sum, cnt))) in results.iter().zip(exp) {
        let expected_datum = vec![Datum::U64(cnt), sum, name];
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &expected_datum).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, exp_len);

    dag_test.shutdown();
}

#[test]
fn test_aggr_sum() {
    test_util::init_log_for_test();

    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 4),
        (7, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);

    dag_test.insert(&rows);

    let exp = vec![
        (Datum::Null, 4),
        (Datum::Bytes(b"name:0".to_vec()), 3),
        (Datum::Bytes(b"name:3".to_vec()), 3),
        (Datum::Bytes(b"name:5".to_vec()), 8),
    ];
    // for dag
    let req = DagSelect::from(&product)
        .sum(&product["count"])
        .group_by(&[&product["name"]])
        .output_offsets(Some(vec![0, 1]))
        .build();
    let mut resp = dag_test.select_all(req);
    let mut row_count = 0;
    let exp_len = exp.len();
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 2);
    let mut results = spliter.collect::<Vec<Vec<Datum>>>();
    sort_by!(results, 1, Bytes);
    for (row, (name, cnt)) in results.iter().zip(exp) {
        let expected_datum = vec![Datum::Dec(cnt.into()), name];
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &expected_datum).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, exp_len);
}

#[test]
fn test_aggr_extra() {
    test_util::init_log_for_test();

    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 5),
        (7, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);

    dag_test.insert(&rows);

    for &(id, name) in &[(8, b"name:5"), (9, b"name:6")] {
        Insert::new(&mut dag_test.client, &product)
            .set(&product["id"], Datum::I64(id))
            .set(&product["name"], Datum::Bytes(name.to_vec()))
            .set(&product["count"], Datum::Null)
            .execute();
    }

    let exp = vec![
        (Datum::Null, Datum::I64(4), Datum::I64(4)),
        (
            Datum::Bytes(b"name:0".to_vec()),
            Datum::I64(2),
            Datum::I64(1),
        ),
        (
            Datum::Bytes(b"name:3".to_vec()),
            Datum::I64(3),
            Datum::I64(3),
        ),
        (
            Datum::Bytes(b"name:5".to_vec()),
            Datum::I64(5),
            Datum::I64(4),
        ),
        (Datum::Bytes(b"name:6".to_vec()), Datum::Null, Datum::Null),
    ];

    // for dag
    let req = DagSelect::from(&product)
        .max(&product["count"])
        .min(&product["count"])
        .group_by(&[&product["name"]])
        .build();

    let mut resp = dag_test.select_all(req);

    let mut row_count = 0;
    let exp_len = exp.len();
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 3);
    let mut results = spliter.collect::<Vec<Vec<Datum>>>();
    sort_by!(results, 2, Bytes);
    for (row, (name, max, min)) in results.iter().zip(exp) {
        let expected_datum = vec![max, min, name];
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &expected_datum).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), row).unwrap();
        assert_eq!(result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, exp_len);
}

#[test]
fn test_aggr_bit_ops() {
    test_util::init_log_for_test();

    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 5),
        (7, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);

    dag_test.insert(&rows);

    for &(id, name) in &[(8, b"name:5"), (9, b"name:6")] {
        Insert::new(&mut dag_test.client, &product)
            .set(&product["id"], Datum::I64(id))
            .set(&product["name"], Datum::Bytes(name.to_vec()))
            .set(&product["count"], Datum::Null)
            .execute();
    }

    let exp = vec![
        (Datum::Null, Datum::I64(4), Datum::I64(4), Datum::I64(4)),
        (
            Datum::Bytes(b"name:0".to_vec()),
            Datum::I64(0),
            Datum::I64(3),
            Datum::I64(3),
        ),
        (
            Datum::Bytes(b"name:3".to_vec()),
            Datum::I64(3),
            Datum::I64(3),
            Datum::I64(3),
        ),
        (
            Datum::Bytes(b"name:5".to_vec()),
            Datum::I64(4),
            Datum::I64(5),
            Datum::I64(1),
        ),
        (
            Datum::Bytes(b"name:6".to_vec()),
            Datum::I64(-1),
            Datum::I64(0),
            Datum::I64(0),
        ),
    ];

    // for dag
    let req = DagSelect::from(&product)
        .bit_and(&product["count"])
        .bit_or(&product["count"])
        .bit_xor(&product["count"])
        .group_by(&[&product["name"]])
        .output_offsets(Some(vec![0, 1, 2, 3]))
        .build();
    let mut resp = dag_test.select_all(req);
    let mut row_count = 0;
    let exp_len = exp.len();
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 4);
    let mut results = spliter.collect::<Vec<Vec<Datum>>>();
    sort_by!(results, 3, Bytes);
    for (row, (name, bitand, bitor, bitxor)) in results.iter().zip(exp) {
        let expected_datum = vec![bitand, bitor, bitxor, name];
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &expected_datum).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), row).unwrap();
        assert_eq!(result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, exp_len);
}

#[test]
fn test_order_by_column() {
    test_util::init_log_for_test();

    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:6"), 4),
        (6, Some("name:5"), 4),
        (7, Some("name:4"), 4),
        (8, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);

    dag_test.insert(&rows);

    let exp = vec![
        (8, None, 4),
        (7, Some("name:4"), 4),
        (6, Some("name:5"), 4),
        (5, Some("name:6"), 4),
        (2, Some("name:3"), 3),
    ];

    // for dag
    let req = DagSelect::from(&product)
        .order_by(&product["count"], true)
        .order_by(&product["name"], false)
        .limit(5)
        .build();
    let mut resp = dag_test.select_all(req);
    let mut row_count = 0;
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 3);
    for (row, (id, name, cnt)) in spliter.zip(exp) {
        let name_datum = name.map(|s| s.as_bytes()).into();
        let expected_encoded = datum::encode_value(
            &mut EvalContext::default(),
            &[i64::from(id).into(), name_datum, i64::from(cnt).into()],
        )
        .unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), &row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, 5);
}

// FIXME: Range error
#[test]
fn test_order_by_pk_with_select_from_index() {
    test_util::init_log_for_test();

    let mut rows = vec![
        (8, Some("name:0"), 2),
        (7, Some("name:3"), 3),
        (6, Some("name:0"), 1),
        (5, Some("name:6"), 4),
        (4, Some("name:5"), 4),
        (3, Some("name:4"), 4),
        (2, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);

    dag_test.insert(&rows);

    let expect: Vec<_> = rows.drain(..5).collect();

    // for dag
    let req = DagSelect::from_index(&product, &product["name"])
        .order_by(&product["id"], true)
        .limit(5)
        .build();
    let mut resp = dag_test.select_all(req);
    let mut row_count = 0;
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 3);
    for (row, (id, name, cnt)) in spliter.zip(expect) {
        let name_datum = name.map(|s| s.as_bytes()).into();
        let expected_encoded = datum::encode_value(
            &mut EvalContext::default(),
            &[name_datum, cnt.into(), id.into()],
        )
        .unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), &row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, 5);
}

#[test]
fn test_limit() {
    test_util::init_log_for_test();

    let mut rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 4),
        (7, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);

    dag_test.insert(&rows);

    let expect: Vec<_> = rows.drain(..5).collect();
    // for dag
    let req = DagSelect::from(&product).limit(5).build();
    let mut resp = dag_test.select_all(req);
    let mut row_count = 0;
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 3);
    for (row, (id, name, cnt)) in spliter.zip(expect) {
        let name_datum = name.map(|s| s.as_bytes()).into();
        let expected_encoded = datum::encode_value(
            &mut EvalContext::default(),
            &[id.into(), name_datum, cnt.into()],
        )
        .unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), &row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, 5);
}

#[test]
fn test_reverse() {
    test_util::init_log_for_test();

    let mut rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 4),
        (7, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.insert(&rows);

    rows.reverse();

    let expect: Vec<_> = rows.drain(..5).collect();

    // for dag
    let req = DagSelect::from(&product)
        .limit(5)
        .order_by(&product["id"], true)
        .build();
    let mut resp = dag_test.select_all(req);
    let mut row_count = 0;
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 3);
    for (row, (id, name, cnt)) in spliter.zip(expect) {
        let name_datum = name.map(|s| s.as_bytes()).into();
        let expected_encoded = datum::encode_value(
            &mut EvalContext::default(),
            &[id.into(), name_datum, cnt.into()],
        )
        .unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), &row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, 5);
}

// FIXME: Range error
#[test]
fn test_index() {
    test_util::init_log_for_test();

    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 4),
        (7, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.insert(&rows);

    // for dag
    let req = DagSelect::from_index(&product, &product["id"]).build();
    let mut resp = dag_test.select_all(req);
    let mut row_count = 0;
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 1);
    for (row, (id, ..)) in spliter.zip(rows) {
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &[id.into()]).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), &row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, 6);
}

// FIXME: Range error
#[test]
fn test_index_reverse_limit() {
    test_util::init_log_for_test();

    let mut rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 4),
        (7, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.insert(&rows);

    rows.reverse();
    let expect: Vec<_> = rows.drain(..5).collect();

    // for dag
    let req = DagSelect::from_index(&product, &product["id"])
        .limit(5)
        .order_by(&product["id"], true)
        .build();

    let mut resp = dag_test.select_all(req);
    let mut row_count = 0;
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 1);
    for (row, (id, ..)) in spliter.zip(expect) {
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &[id.into()]).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), &row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, 5);
}

#[test]
fn test_limit_oom() {
    test_util::init_log_for_test();

    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 4),
        (7, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.insert(&rows);

    // for dag
    let req = DagSelect::from_index(&product, &product["id"])
        .limit(100000000)
        .build();
    let mut resp = dag_test.select_all(req);
    let mut row_count = 0;
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 1);
    for (row, (id, ..)) in spliter.zip(rows) {
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &[id.into()]).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), &row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, 6);
}

// #[test]
// fn test_del_select() {
// let mut rows = vec![
// (1, Some("name:0"), 2),
// (2, Some("name:3"), 3),
// (4, Some("name:0"), 1),
// (5, Some("name:5"), 4),
// (6, Some("name:5"), 4),
// (7, None, 4),
// ];
//
// let product = ProductTable::new();
// let mut dag_test = DagTest::new(&product);
// dag_test.insert(&rows);
//
// let (id, name, cnt) = rows.remove(3);
// let name_datum = name.map(|s| s.as_bytes()).into();

// Delete::new(&mut dag_test.client, &product)
// .execute(id, vec![id.into(), name_datum, cnt.into()]);

// for dag
// let mut req = DagSelect::from_index(&product, &product["id"]).build();
// req.mut_context().set_record_scan_stat(true);

// let resp = dag_test.execute_select_all_generic(req);
// let mut sel_resp = tipb::SelectResponse::default();
// sel_resp.merge_from_bytes(resp.get_data()).unwrap();

// let spliter = DagChunkSpliter::new(sel_resp.take_chunks().into(), 1);
// let mut row_count = 0;
// for _ in spliter {
// row_count += 1;
// }
// assert_eq!(row_count, 5);

// assert!(resp.get_exec_details_v2().has_time_detail());
// let scan_detail_v2 = resp.get_exec_details_v2().get_scan_detail_v2();
// assert_eq!(scan_detail_v2.get_total_versions(), 8);
// assert_eq!(scan_detail_v2.get_processed_versions(), 5);
// assert!(scan_detail_v2.get_processed_versions_size() > 0);
// }

// FIXME: RangeError
#[test]
fn test_index_group_by() {
    test_util::init_log_for_test();

    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:2"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:1"), 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);
    dag_test.insert(&rows);

    // for dag
    let req = DagSelect::from_index(&product, &product["name"])
        .group_by(&[&product["name"]])
        .output_offsets(Some(vec![0]))
        .build();

    let mut resp = dag_test.select_all(req);

    // should only have name:0, name:2 and name:1
    let mut row_count = 0;
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 1);
    let mut results = spliter.collect::<Vec<Vec<Datum>>>();
    sort_by!(results, 0, Bytes);
    for (row, name) in results.iter().zip(&[b"name:0", b"name:1", b"name:2"]) {
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &[Datum::Bytes(name.to_vec())])
                .unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, 3);
}

// FIXME: RangeError
#[test]
fn test_index_aggr_count() {
    test_util::init_log_for_test();

    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 4),
        (7, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);

    dag_test.insert(&rows);

    // for dag
    let req = DagSelect::from_index(&product, &product["name"])
        .count(&product["id"])
        .output_offsets(Some(vec![0]))
        .build();
    let mut resp = dag_test.select_all(req);
    let mut spliter = DagChunkSpliter::new(resp.take_chunks().into(), 1);
    let expected_encoded = datum::encode_value(
        &mut EvalContext::default(),
        &[Datum::U64(rows.len() as u64)],
    )
    .unwrap();
    let ret_data = spliter.next();
    assert_eq!(ret_data.is_some(), true);
    let result_encoded =
        datum::encode_value(&mut EvalContext::default(), &ret_data.unwrap()).unwrap();
    assert_eq!(&*result_encoded, &*expected_encoded);
    assert_eq!(spliter.next().is_none(), true);

    let exp = vec![
        (Datum::Null, 1),
        (Datum::Bytes(b"name:0".to_vec()), 2),
        (Datum::Bytes(b"name:3".to_vec()), 1),
        (Datum::Bytes(b"name:5".to_vec()), 2),
    ];
    // for dag
    let req = DagSelect::from_index(&product, &product["name"])
        .count(&product["id"])
        .group_by(&[&product["name"]])
        .output_offsets(Some(vec![0, 1]))
        .build();
    resp = dag_test.select_all(req);
    let mut row_count = 0;
    let exp_len = exp.len();
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 2);
    let mut results = spliter.collect::<Vec<Vec<Datum>>>();
    sort_by!(results, 1, Bytes);
    for (row, (name, cnt)) in results.iter().zip(exp) {
        let expected_datum = vec![Datum::U64(cnt), name];
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &expected_datum).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, exp_len);

    let exp = vec![
        (vec![Datum::Null, Datum::I64(4)], 1),
        (vec![Datum::Bytes(b"name:0".to_vec()), Datum::I64(1)], 1),
        (vec![Datum::Bytes(b"name:0".to_vec()), Datum::I64(2)], 1),
        (vec![Datum::Bytes(b"name:3".to_vec()), Datum::I64(3)], 1),
        (vec![Datum::Bytes(b"name:5".to_vec()), Datum::I64(4)], 2),
    ];
    let req = DagSelect::from_index(&product, &product["name"])
        .count(&product["id"])
        .group_by(&[&product["name"], &product["count"]])
        .build();
    resp = dag_test.select_all(req);
    let mut row_count = 0;
    let exp_len = exp.len();
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 3);
    let mut results = spliter.collect::<Vec<Vec<Datum>>>();
    sort_by!(results, 1, Bytes);
    for (row, (gk_data, cnt)) in results.iter().zip(exp) {
        let mut expected_datum = vec![Datum::U64(cnt)];
        expected_datum.extend_from_slice(gk_data.as_slice());
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &expected_datum).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, exp_len);
}

// FIXME: RangeError
#[test]
fn test_index_aggr_first() {
    test_util::init_log_for_test();

    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 4),
        (7, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);

    dag_test.insert(&rows);

    let exp = vec![
        (Datum::Null, 7),
        (Datum::Bytes(b"name:0".to_vec()), 4),
        (Datum::Bytes(b"name:3".to_vec()), 2),
        (Datum::Bytes(b"name:5".to_vec()), 5),
    ];
    // for dag
    let req = DagSelect::from_index(&product, &product["name"])
        .first(&product["id"])
        .group_by(&[&product["name"]])
        .output_offsets(Some(vec![0, 1]))
        .build();
    let mut resp = dag_test.select_all(req);
    let mut row_count = 0;
    let exp_len = exp.len();
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 2);
    let mut results = spliter.collect::<Vec<Vec<Datum>>>();
    sort_by!(results, 1, Bytes);
    for (row, (name, id)) in results.iter().zip(exp) {
        let expected_datum = vec![Datum::I64(id), name];
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &expected_datum).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), row).unwrap();

        assert_eq!(
            &*result_encoded, &*expected_encoded,
            "exp: {:?}, got: {:?}",
            expected_datum, row
        );
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, exp_len);
}

// FIXME: Range error
#[test]
fn test_index_aggr_avg() {
    test_util::init_log_for_test();

    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 4),
        (7, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);

    dag_test.insert(&rows);

    Insert::new(&mut dag_test.client, &product)
        .set(&product["id"], Datum::I64(8))
        .set(&product["name"], Datum::Bytes(b"name:4".to_vec()))
        .set(&product["count"], Datum::Null)
        .execute();

    let exp = vec![
        (Datum::Null, (Datum::Dec(4.into()), 1)),
        (Datum::Bytes(b"name:0".to_vec()), (Datum::Dec(3.into()), 2)),
        (Datum::Bytes(b"name:3".to_vec()), (Datum::Dec(3.into()), 1)),
        (Datum::Bytes(b"name:4".to_vec()), (Datum::Null, 0)),
        (Datum::Bytes(b"name:5".to_vec()), (Datum::Dec(8.into()), 2)),
    ];
    // for dag
    let req = DagSelect::from_index(&product, &product["name"])
        .avg(&product["count"])
        .group_by(&[&product["name"]])
        .build();
    let mut resp = dag_test.select_all(req);
    let mut row_count = 0;
    let exp_len = exp.len();
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 3);
    let mut results = spliter.collect::<Vec<Vec<Datum>>>();
    sort_by!(results, 2, Bytes);
    for (row, (name, (sum, cnt))) in results.iter().zip(exp) {
        let expected_datum = vec![Datum::U64(cnt), sum, name];
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &expected_datum).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, exp_len);
}

#[test]
fn test_index_aggr_sum() {
    test_util::init_log_for_test();

    let rows = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 4),
        (7, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = DagTest::new(&product);

    dag_test.insert(&rows);

    let exp = vec![
        (Datum::Null, 4),
        (Datum::Bytes(b"name:0".to_vec()), 3),
        (Datum::Bytes(b"name:3".to_vec()), 3),
        (Datum::Bytes(b"name:5".to_vec()), 8),
    ];
    // for dag
    let req = DagSelect::from_index(&product, &product["name"])
        .sum(&product["count"])
        .group_by(&[&product["name"]])
        .output_offsets(Some(vec![0, 1]))
        .build();
    let mut resp = dag_test.select_all(req);
    let mut row_count = 0;
    let exp_len = exp.len();
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 2);
    let mut results = spliter.collect::<Vec<Vec<Datum>>>();
    sort_by!(results, 1, Bytes);
    for (row, (name, cnt)) in results.iter().zip(exp) {
        let expected_datum = vec![Datum::Dec(cnt.into()), name];
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &expected_datum).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, exp_len);
}

#[test]
fn test_index_aggr_extre() {
    let data = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 5),
        (7, None, 4),
    ];

    let product = ProductTable::new();
    let mut dag_test = init_with_data(&product, &data);

    for &(id, name) in &[(8, b"name:5"), (9, b"name:6")] {
        Insert::new(&mut dag_test.client, &product)
            .set(&product["id"], Datum::I64(id))
            .set(&product["name"], Datum::Bytes(name.to_vec()))
            .set(&product["count"], Datum::Null)
            .execute();
    }

    let exp = vec![
        (Datum::Null, Datum::I64(4), Datum::I64(4)),
        (
            Datum::Bytes(b"name:0".to_vec()),
            Datum::I64(2),
            Datum::I64(1),
        ),
        (
            Datum::Bytes(b"name:3".to_vec()),
            Datum::I64(3),
            Datum::I64(3),
        ),
        (
            Datum::Bytes(b"name:5".to_vec()),
            Datum::I64(5),
            Datum::I64(4),
        ),
        (Datum::Bytes(b"name:6".to_vec()), Datum::Null, Datum::Null),
    ];
    // for dag
    let req = DagSelect::from_index(&product, &product["name"])
        .max(&product["count"])
        .min(&product["count"])
        .group_by(&[&product["name"]])
        .build();
    let mut resp = handle_select(&mut dag_test, req);
    let mut row_count = 0;
    let exp_len = exp.len();
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 3);
    let mut results = spliter.collect::<Vec<Vec<Datum>>>();
    sort_by!(results, 2, Bytes);
    for (row, (name, max, min)) in results.iter().zip(exp) {
        let expected_datum = vec![max, min, name];
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &expected_datum).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, exp_len);
}

// FIXME: Error - Unable to decode column reference offset from the request
#[test]
fn test_where() {
    use tidb_query_datatype::{
        codec::row::v2::encoder_for_test::ScalarValueEncoder, FieldTypeAccessor, FieldTypeTp,
    };

    let data = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:4"), 3),
        (4, Some("name:3"), 1),
        (5, Some("name:1"), 4),
    ];

    let product = ProductTable::new();
    let mut endpoint = init_with_data(&product, &data);
    let cols = product.columns_info();
    let cond = {
        let mut col = Expr::default();
        col.set_tp(tipb::ExprType::ColumnRef);
        let count_offset = test_coprocessor::offset_for_column(&cols, product["count"].id);
        col.mut_val().encode_i64(count_offset).unwrap();
        col.mut_field_type()
            .as_mut_accessor()
            .set_tp(FieldTypeTp::LongLong);

        let mut value = Expr::default();
        value.set_tp(tipb::ExprType::String);
        value.set_val(String::from("2").into_bytes());
        value
            .mut_field_type()
            .as_mut_accessor()
            .set_tp(FieldTypeTp::VarString);

        let mut right = Expr::default();
        right.set_tp(tipb::ExprType::ScalarFunc);
        right.set_sig(tipb::ScalarFuncSig::CastStringAsInt);
        right
            .mut_field_type()
            .as_mut_accessor()
            .set_tp(FieldTypeTp::LongLong);
        right.mut_children().push(value);

        let mut cond = Expr::default();
        cond.set_tp(tipb::ExprType::ScalarFunc);
        cond.set_sig(tipb::ScalarFuncSig::LtInt);
        cond.mut_field_type()
            .as_mut_accessor()
            .set_tp(FieldTypeTp::LongLong);
        cond.mut_children().push(col);
        cond.mut_children().push(right);
        cond
    };

    let req = DagSelect::from(&product).where_expr(cond).build();
    let mut resp = handle_select(&mut endpoint, req);
    let mut spliter = DagChunkSpliter::new(resp.take_chunks().into(), 3);
    let row = spliter.next().unwrap();
    let (id, name, cnt) = data[2];
    let name_datum = name.map(|s| s.as_bytes()).into();
    let expected_encoded = datum::encode_value(
        &mut EvalContext::default(),
        &[Datum::I64(id), name_datum, cnt.into()],
    )
    .unwrap();
    let result_encoded = datum::encode_value(&mut EvalContext::default(), &row).unwrap();
    assert_eq!(&*result_encoded, &*expected_encoded);
    assert_eq!(spliter.next().is_none(), true);
}

// FIXME: Unable to decode column reference offset from the request
#[test]
fn test_handle_truncate() {
    use tidb_query_datatype::{
        codec::row::v2::encoder_for_test::ScalarValueEncoder, FieldTypeAccessor, FieldTypeTp,
    };

    let data = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:4"), 3),
        (4, Some("name:3"), 1),
        (5, Some("name:1"), 4),
    ];

    let product = ProductTable::new();
    let mut endpoint = init_with_data(&product, &data);
    let cols = product.columns_info();
    let cases = vec![
        {
            // count > "2x"
            let mut col = Expr::default();
            col.set_tp(ExprType::ColumnRef);
            col.mut_field_type()
                .as_mut_accessor()
                .set_tp(FieldTypeTp::LongLong);
            let count_offset = offset_for_column(&cols, product["count"].id);
            col.mut_val().encode_i64(count_offset).unwrap();

            // "2x" will be truncated.
            let mut value = Expr::default();
            value
                .mut_field_type()
                .as_mut_accessor()
                .set_tp(FieldTypeTp::String);
            value.set_tp(ExprType::String);
            value.set_val(String::from("2x").into_bytes());

            let mut right = Expr::default();
            right
                .mut_field_type()
                .as_mut_accessor()
                .set_tp(FieldTypeTp::LongLong);
            right.set_tp(ExprType::ScalarFunc);
            right.set_sig(ScalarFuncSig::CastStringAsInt);
            right.mut_children().push(value);

            let mut cond = Expr::default();
            cond.mut_field_type()
                .as_mut_accessor()
                .set_tp(FieldTypeTp::LongLong);
            cond.set_tp(ExprType::ScalarFunc);
            cond.set_sig(ScalarFuncSig::LtInt);
            cond.mut_children().push(col);
            cond.mut_children().push(right);
            cond
        },
        {
            // id
            let mut col_id = Expr::default();
            col_id
                .mut_field_type()
                .as_mut_accessor()
                .set_tp(FieldTypeTp::LongLong);
            col_id.set_tp(ExprType::ColumnRef);
            let id_offset = offset_for_column(&cols, product["id"].id);
            col_id.mut_val().encode_i64(id_offset).unwrap();

            // "3x" will be truncated.
            let mut value = Expr::default();
            value
                .mut_field_type()
                .as_mut_accessor()
                .set_tp(FieldTypeTp::String);
            value.set_tp(ExprType::String);
            value.set_val(String::from("3x").into_bytes());

            let mut int_3 = Expr::default();
            int_3
                .mut_field_type()
                .as_mut_accessor()
                .set_tp(FieldTypeTp::LongLong);
            int_3.set_tp(ExprType::ScalarFunc);
            int_3.set_sig(ScalarFuncSig::CastStringAsInt);
            int_3.mut_children().push(value);

            // count
            let mut col_count = Expr::default();
            col_count
                .mut_field_type()
                .as_mut_accessor()
                .set_tp(FieldTypeTp::LongLong);
            col_count.set_tp(ExprType::ColumnRef);
            let count_offset = offset_for_column(&cols, product["count"].id);
            col_count.mut_val().encode_i64(count_offset).unwrap();

            // "3x" + count
            let mut plus = Expr::default();
            plus.mut_field_type()
                .as_mut_accessor()
                .set_tp(FieldTypeTp::LongLong);
            plus.set_tp(ExprType::ScalarFunc);
            plus.set_sig(ScalarFuncSig::PlusInt);
            plus.mut_children().push(int_3);
            plus.mut_children().push(col_count);

            // id = "3x" + count
            let mut cond = Expr::default();
            cond.mut_field_type()
                .as_mut_accessor()
                .set_tp(FieldTypeTp::LongLong);
            cond.set_tp(ExprType::ScalarFunc);
            cond.set_sig(ScalarFuncSig::EqInt);
            cond.mut_children().push(col_id);
            cond.mut_children().push(plus);
            cond
        },
    ];

    for cond in cases {
        // Ignore truncate error.
        let req = DagSelect::from(&product)
            .where_expr(cond.clone())
            .build_with(Context::default(), &[FLAG_IGNORE_TRUNCATE]);
        let resp = handle_select(&mut endpoint, req);
        assert!(!resp.has_error());
        assert!(resp.get_warnings().is_empty());

        // truncate as warning
        let req = DagSelect::from(&product)
            .where_expr(cond.clone())
            .build_with(Context::default(), &[FLAG_TRUNCATE_AS_WARNING]);
        let mut resp = handle_select(&mut endpoint, req);
        assert!(!resp.has_error());
        assert!(!resp.get_warnings().is_empty());
        // check data
        let mut spliter = DagChunkSpliter::new(resp.take_chunks().into(), 3);
        let row = spliter.next().unwrap();
        let (id, name, cnt) = data[2];
        let name_datum = name.map(|s| s.as_bytes()).into();
        let expected_encoded = datum::encode_value(
            &mut EvalContext::default(),
            &[Datum::I64(id), name_datum, cnt.into()],
        )
        .unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), &row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        assert_eq!(spliter.next().is_none(), true);

        // Do NOT ignore truncate error.
        let req = DagSelect::from(&product).where_expr(cond.clone()).build();
        let resp = handle_select(&mut endpoint, req);
        assert!(resp.has_error());
        assert!(resp.get_warnings().is_empty());
    }
}

#[test]
fn test_default_val() {
    let mut data = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:3"), 3),
        (4, Some("name:0"), 1),
        (5, Some("name:5"), 4),
        (6, Some("name:5"), 4),
        (7, None, 4),
    ];

    let product = ProductTable::new();
    let added = ColumnBuilder::new()
        .col_type(TYPE_LONG)
        .default(Datum::I64(3))
        .build();
    let mut tbl = TableBuilder::new()
        .add_col("id", product["id"].clone())
        .add_col("name", product["name"].clone())
        .add_col("count", product["count"].clone())
        .add_col("added", added)
        .build();
    tbl.id = product.id;

    let mut endpoint = init_with_data(&product, &data);
    let expect: Vec<_> = data.drain(..5).collect();
    let req = DagSelect::from(&tbl).limit(5).build();
    let mut resp = handle_select(&mut endpoint, req);
    let mut row_count = 0;
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 4);
    for (row, (id, name, cnt)) in spliter.zip(expect) {
        let name_datum = name.map(|s| s.as_bytes()).into();
        let expected_encoded = datum::encode_value(
            &mut EvalContext::default(),
            &[id.into(), name_datum, cnt.into(), Datum::I64(3)],
        )
        .unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), &row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, 5);
}

#[test]
fn test_output_offsets() {
    let data = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:4"), 3),
        (4, Some("name:3"), 1),
        (5, Some("name:1"), 4),
    ];

    let product = ProductTable::new();
    let mut endpoint = init_with_data(&product, &data);

    let req = DagSelect::from(&product)
        .output_offsets(Some(vec![1]))
        .build();
    let mut resp = handle_select(&mut endpoint, req);
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 1);
    for (row, (_, name, _)) in spliter.zip(data) {
        let name_datum = name.map(|s| s.as_bytes()).into();
        let expected_encoded =
            datum::encode_value(&mut EvalContext::default(), &[name_datum]).unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), &row).unwrap();
        assert_eq!(&*result_encoded, &*expected_encoded);
    }
}

// FIXME: This is a unary test, not implemented yet
//#[test]
// fn test_key_is_locked_for_primary() {
// let data = vec![
//(1, Some("name:0"), 2),
//(2, Some("name:4"), 3),
//(4, Some("name:3"), 1),
//(5, Some("name:1"), 4),
//];

// let product = ProductTable::new();
// let (closures, mut endpoint) = init_data_with_no_commit(&product, &data);
//
// let req = DagSelect::from(&product).build();
// let resp = handle_request(&mut endpoint, req);
// assert!(resp.get_data().is_empty(), "{:?}", resp);
// assert!(resp.has_locked(), "{:?}", resp);
//}

// FIXME: This is a unary test, not implemented yet
//#[test]
// fn test_key_is_locked_for_index() {
// let data = vec![
//(1, Some("name:0"), 2),
//(2, Some("name:4"), 3),
//(4, Some("name:3"), 1),
//(5, Some("name:1"), 4),
//];
// let product = ProductTable::new();
// let (closures, mut endpoint) = init_data_with_no_commit(&product, &data);

// let req = DagSelect::from_index(&product, &product["name"]).build();
// let resp = handle_request(&mut endpoint, req);
// assert!(resp.get_data().is_empty(), "{:?}", resp);
// assert!(resp.has_locked(), "{:?}", resp);
//}

#[test]
fn test_output_counts() {
    let data = vec![
        (1, Some("name:0"), 2),
        (2, Some("name:4"), 3),
        (4, Some("name:3"), 1),
        (5, Some("name:1"), 4),
    ];

    let product = ProductTable::new();
    let mut endpoint = init_with_data(&product, &data);

    let req = DagSelect::from(&product).build();
    let resp = handle_select(&mut endpoint, req);
    assert_eq!(resp.get_output_counts(), &[data.len() as i64]);
}

// FIXME: Unknown issue
#[test]
fn test_rc_read() {
    let data = vec![
        (1, Some("name:1"), 1), // no lock
        (2, Some("name:2"), 2), // no lock
        (3, Some("name:3"), 3), // update lock
        (4, Some("name:4"), 4), // delete lock
    ];

    let product = ProductTable::new();
    let dag_test = init_with_data(&product, &data);
    let expected_data = vec![
        (1, Some("name:1"), 1),
        (2, Some("name:22"), 2),
        (3, Some("name:3"), 3),
        (4, Some("name:4"), 4),
    ];

    // uncommitted lock to be ignored
    let (_prewrites0, _dag_test0) = init_data_with_no_commit(&product, &[(3, Some("name:33"), 3)]);

    // committed lock to be read
    let mut dag_test1 = init_with_data(&product, &expected_data[1..2]);

    // delete and lock row 3
    Delete::new(&mut dag_test1.client, dag_test1.table).execute(
        data[3].0,
        vec![
            data[3].0.into(),
            data[3].1.map(|s| s.as_bytes()).into(),
            data[3].2.into(),
        ],
    );

    let mut ctx = Context::default();
    ctx.set_isolation_level(kvproto::kvrpcpb::IsolationLevel::Rc);
    let ranges = vec![product.get_record_range(1, 4)];

    let mut req = DagSelect::from(&product).build_with(ctx.clone(), &[0]);
    req.set_start_ts(u64::MAX - 1);
    req.set_ranges(ranges.into());

    let mut resp = handle_select(&mut dag_test1, req);
    let mut row_count = 0;
    let spliter = DagChunkSpliter::new(resp.take_chunks().into(), 3);
    for (row, (id, name, cnt)) in spliter.zip(expected_data.clone()) {
        let name_datum = name.map(|s| s.as_bytes()).into();
        let expected_encoded = datum::encode_value(
            &mut EvalContext::default(),
            &[Datum::I64(id), name_datum, cnt.into()],
        )
        .unwrap();
        let result_encoded = datum::encode_value(&mut EvalContext::default(), &row).unwrap();
        assert_eq!(result_encoded, &*expected_encoded);
        row_count += 1;
    }
    assert_eq!(row_count, expected_data.len());
}

pub struct Insert<'a> {
    client: &'a mut ClusterClient,
    table: &'a Table,
    values: BTreeMap<i64, Datum>,
}

impl<'a> Insert<'a> {
    pub fn new(client: &'a mut ClusterClient, table: &'a Table) -> Self {
        Self {
            client,
            table,
            values: BTreeMap::new(),
        }
    }

    #[must_use]
    pub fn set(mut self, col: &Column, value: tidb_query_datatype::codec::Datum) -> Self {
        assert!(self.table.column_by_id(col.id).is_some());
        self.values.insert(col.id, value);
        self
    }

    fn prewrite(&mut self) -> (txn_types::TimeStamp, Vec<Mutation>, i64) {
        let handle = self
            .values
            .get(&self.table.handle_id)
            .cloned()
            .unwrap_or_else(|| Datum::I64(next_id()));

        let key = table::encode_row_key(self.table.id, handle.i64());
        let keys: Vec<_> = self.values.keys().cloned().collect();
        let values: Vec<_> = self.values.values().cloned().collect();
        let value = table::encode_row(&mut EvalContext::default(), values, &keys).unwrap();
        let mut mutations = vec![];
        let mut m = Mutation::default();

        m.set_op(kvproto::kvrpcpb::Op::Put);
        m.set_key(key.to_vec());
        m.set_value(value.to_vec());

        mutations.push(m);

        for (&id, idxs) in &self.table.idxs {
            let mut v: Vec<_> = idxs.iter().map(|id| self.values[id].clone()).collect();

            v.push(handle.clone());

            let encoded = datum::encode_key(&mut EvalContext::default(), &v).unwrap();
            let idx_key = table::encode_index_seek_key(self.table.id, id, &encoded);
            let mut m = Mutation::default();

            m.set_op(kvproto::kvrpcpb::Op::Put);
            m.set_key(idx_key.to_vec());
            m.set_value(vec![0]);

            mutations.push(m);
        }

        let start_ts = self.client.get_ts();
        self.client
            .kv_prewrite(mutations.to_owned(), key.to_vec(), start_ts);
        (start_ts, mutations, handle.i64())
    }

    fn execute(mut self) -> i64 {
        let (start_ts, mutations, handle) = self.prewrite();
        self.client.put_table_rows_commit(start_ts, &mutations);
        handle
    }
}

#[cfg(test)]
pub struct Delete<'a> {
    client: &'a mut ClusterClient,
    table: &'a Table,
}

#[cfg(test)]
impl<'a> Delete<'a> {
    pub fn new(client: &'a mut ClusterClient, table: &'a Table) -> Self {
        Delete { client, table }
    }

    pub fn execute(&mut self, id: i64, row: Vec<Datum>) {
        let values: HashMap<_, _> = self
            .table
            .columns
            .iter()
            .map(|(_, col)| col.id)
            .zip(row)
            .collect();

        let key = table::encode_row_key(self.table.id, id);
        let mut mutations = vec![];
        let mut m = Mutation::default();

        m.set_op(kvproto::kvrpcpb::Op::Del);
        m.set_key(key.to_vec());
        mutations.push(m);

        for (&idx_id, idx_cols) in &self.table.idxs {
            let mut v: Vec<_> = idx_cols.iter().map(|id| values[id].clone()).collect();

            v.push(Datum::I64(id));

            let encoded = datum::encode_key(&mut EvalContext::default(), &v).unwrap();
            let idx_key = table::encode_index_seek_key(self.table.id, idx_id, &encoded);

            let mut m = Mutation::default();

            m.set_op(kvproto::kvrpcpb::Op::Del);
            m.set_key(idx_key.to_vec());

            mutations.push(m);
        }

        let pk = key;
        self.client.del_table_rows(&mutations, &pk);
    }
}

#[cfg(test)]
#[derive(Debug, Clone)]
struct DagTestSnapshot {
    key_ranges: Vec<coppb::KeyRange>,
    memtable_rows: Vec<u8>,
    cs: Vec<u8>,
    _ctx: kvproto::kvrpcpb::Context,
}

impl DagTestSnapshot {
    pub fn get_smallest_biggest_key(&self) -> (Vec<u8>, Vec<u8>) {
        let mut smallest_key = vec![];
        let mut biggest_key = vec![];

        for key_range in &self.key_ranges {
            if smallest_key.is_empty() || smallest_key > key_range.start {
                smallest_key = key_range.start.clone();
            }
            if biggest_key.is_empty() || biggest_key > key_range.end {
                biggest_key = key_range.end.clone();
            }
        }
        (smallest_key, biggest_key)
    }

    fn print_to_info(&self) {
        let rows: Vec<Row> = bincode::deserialize(self.memtable_rows.as_slice()).unwrap();
        let mut change_set = kvenginepb::ChangeSet::default();
        change_set.merge_from_bytes(&self.cs).unwrap();
        info!(
            "changeset: {:?}, ctx: {:?}, rows.len: {}",
            self.cs,
            self._ctx,
            rows.len()
        );
        for row in rows {
            info!(
                "{:?} : {:?} => {:?}",
                row.key,
                row.user_meta,
                std::str::from_utf8(&row.value).unwrap()
            );
        }
    }
}

#[cfg(test)]
struct DagTest<'a> {
    dfs_cfg: DFSConfig,
    pub table: &'a ProductTable,
    cluster: ServerCluster,
    pub client: ClusterClient,
}

#[cfg(test)]
impl<'a> DagTest<'a> {
    pub fn new(table: &'a ProductTable) -> Self {
        let dfs_cfg = Self::load_dfs_config();
        let (_, cluster) = Self::create_cluster(|_, conf| {
            conf.dfs = dfs_cfg.clone();
        });
        let client = cluster.new_client();

        Self {
            dfs_cfg,
            table,
            cluster,
            client,
        }
    }

    fn load_dfs_config() -> DFSConfig {
        let mut dfs_config = DFSConfig::default();

        // dfs_config.s3_endpoint = "local".to_owned();
        dfs_config.s3_endpoint = "http://192.168.1.2:8900".to_owned();

        dfs_config.prefix = "cse".to_owned();
        dfs_config.s3_key_id = "minioadmin".to_owned();
        dfs_config.s3_secret_key = "minioadmin".to_owned();
        dfs_config.s3_bucket = "cse".to_owned();
        dfs_config.s3_region = "local".to_owned();

        dfs_config.zstd_compression_level = "3".to_string();

        info!("using DFSConfig: {:?}", dfs_config);

        dfs_config
    }

    pub fn insert_prewrite(
        &mut self,
        rows: &[(i64, std::option::Option<&str>, i64)],
    ) -> Vec<(txn_types::TimeStamp, Vec<Mutation>)> {
        let mut prewrites = vec![];
        let table = &self.table;
        for (k, v, c) in rows {
            let (start_ts, mutations, _) = Insert::new(&mut self.client, &self.table)
                .set(&table["id"], Datum::I64(*k))
                .set(&table["name"], v.map(str::as_bytes).into())
                .set(&table["count"], Datum::I64(*c))
                .prewrite();
            prewrites.push((start_ts, mutations.to_owned()));
        }
        prewrites
    }

    pub fn insert(&mut self, rows: &[(i64, std::option::Option<&str>, i64)]) {
        let table = &self.table;
        for (k, v, c) in rows {
            Insert::new(&mut self.client, &self.table)
                .set(&table["id"], Datum::I64(*k))
                .set(&table["name"], v.map(str::as_bytes).into())
                .set(&table["count"], Datum::I64(*c))
                .execute();
        }
    }

    pub fn get_key_range(&self, start: i64, end: i64) -> coppb::KeyRange {
        self.table.get_record_range(start, end)
    }

    pub fn get_key_range_all(&self) -> coppb::KeyRange {
        self.table.get_record_range_all()
    }

    fn create_cluster<F>(update_conf: F) -> (u16, ServerCluster)
    where
        F: Fn(u16, &mut tikv::config::TikvConfig),
    {
        let node_id = alloc_node_id();

        (node_id, ServerCluster::new(vec![node_id], update_conf))
    }

    fn fetch_snapshot(
        &mut self,
        start_ts: u64,
        key_ranges: Vec<coppb::KeyRange>,
    ) -> DagTestSnapshot {
        match self
            .client
            .get_memtable_snapshot(None, start_ts, key_ranges.clone())
        {
            Ok((memtable_rows, cs, ctx)) => DagTestSnapshot {
                key_ranges,
                memtable_rows,
                cs,
                _ctx: ctx,
            },
            Err(e) => panic!("get_memtable_snapshot failed: {}", e),
        }
    }

    fn execute_select_all_generic(&mut self, req: Request) -> kvproto::coprocessor::Response {
        let select_key_range = self.get_key_range_all();
        let snapshot = self.fetch_snapshot(100, vec![select_key_range]);
        let quota_limiter = Arc::new(QuotaLimiter::default());
        match self.execute(snapshot.clone(), quota_limiter.clone(), req) {
            Ok(resp) => resp,
            Err(e) => panic!("{}", e),
        }
    }

    fn select_all(&mut self, req: Request) -> tipb::SelectResponse {
        let cop_resp = self.execute_select_all_generic(req);
        let mut resp = tipb::SelectResponse::default();
        resp.merge_from_bytes(cop_resp.get_data()).unwrap();
        resp
    }

    pub fn get_dfs(&self) -> Arc<S3Fs> {
        Arc::new(kvengine::dfs::S3Fs::new(
            self.dfs_cfg.prefix.clone(),
            self.dfs_cfg.s3_endpoint.clone(),
            self.dfs_cfg.s3_key_id.clone(),
            self.dfs_cfg.s3_secret_key.clone(),
            self.dfs_cfg.s3_region.clone(),
            self.dfs_cfg.s3_bucket.clone(),
        ))
    }

    pub fn execute(
        &self,
        snapshot: DagTestSnapshot,
        quota_limiter: Arc<QuotaLimiter>,
        req: Request,
    ) -> Result<coppb::Response, tikv::coprocessor::Error> {
        let (smallest_key, biggest_key) = snapshot.get_smallest_biggest_key();

        let f = async {
            let snap_access = SnapAccess::construct_snapshot(
                self.get_dfs(),
                smallest_key,
                biggest_key,
                &snapshot.memtable_rows,
                &snapshot.cs,
            )
            .await;
            let snap = rfstore::store::RegionSnapshot::from_snapshot(snap_access);
            let (tx, rx) = tokio::sync::oneshot::channel();

            std::thread::spawn(move || {
                let f = tikv::coprocessor::parse_request_and_handle_remote_cop::<RegionSnapshot>(
                    req,
                    None,
                    std::time::Duration::new(1, 0),
                    quota_limiter,
                    snap,
                );
                let result = futures::executor::block_on(f);
                tx.send(result).unwrap();
            });

            match rx.await.unwrap() {
                Ok(mut data) => Ok(data.consume()),
                Err(e) => Err(e),
            }
        };
        futures::executor::block_on(f)
    }

    fn shutdown(&mut self) {
        self.cluster.stop();
    }
}

fn handle_request(dag_test: &mut DagTest<'_>, req: Request) -> kvproto::coprocessor::Response {
    dag_test.execute_select_all_generic(req)
}

fn handle_select(dag_test: &mut DagTest<'_>, req: Request) -> tipb::SelectResponse {
    dag_test.select_all(req)
}

fn init_data_with_no_commit<'a>(
    tbl: &'a ProductTable,
    vals: &[(i64, Option<&str>, i64)],
) -> (Vec<(txn_types::TimeStamp, Vec<Mutation>)>, DagTest<'a>) {
    test_util::init_log_for_test();
    let mut dag_test = DagTest::new(tbl);
    let prewrites = dag_test.insert_prewrite(vals);
    (prewrites, dag_test)
}

fn init_with_data<'a>(tbl: &'a ProductTable, vals: &[(i64, Option<&str>, i64)]) -> DagTest<'a> {
    test_util::init_log_for_test();
    let mut dag_test = DagTest::new(tbl);
    dag_test.insert(vals);
    dag_test
}
