// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{cmp, collections::BTreeMap, sync::Arc, thread};

use kvengine::{
    dfs::{DFSConfig, S3Fs},
    table::table::Row,
    SnapAccess,
};
use kvproto::coprocessor::{self as coppb, Request};
use protobuf::Message;
use rfstore::store::RegionSnapshot;
use test_cloud_server::{client::ClusterClient, ServerCluster};
use test_coprocessor::{
    next_id, Column, ColumnBuilder, DagChunkSpliter, DagSelect, Table, TableBuilder, TYPE_LONG,
    TYPE_VAR_CHAR,
};
use tidb_query_datatype::{
    codec::{datum, Datum},
    expr::EvalContext,
};
use tikv::coprocessor::{RemoteAnalysisRequest, REQ_TYPE_ANALYZE, REQ_TYPE_CHECKSUM, REQ_TYPE_DAG};
use tikv_util::{config::ReadableSize, info, quota_limiter::QuotaLimiter};
use tipb::{Chunk, Executor, Expr};

use crate::alloc_node_id;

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

    pub fn execute(self) -> i64 {
        let handle = self
            .values
            .get(&self.table.handle_id)
            .cloned()
            .unwrap_or_else(|| Datum::I64(next_id()));

        let key = tidb_query_datatype::codec::table::encode_row_key(self.table.id, handle.i64());
        let keys: Vec<_> = self.values.keys().cloned().collect();
        let values: Vec<_> = self.values.values().cloned().collect();
        let value = tidb_query_datatype::codec::table::encode_row(
            &mut EvalContext::default(),
            values,
            &keys,
        )
        .unwrap();
        let mut mutations = vec![];
        let mut m = kvproto::kvrpcpb::Mutation::default();

        m.set_op(kvproto::kvrpcpb::Op::Put);
        m.set_key(key.to_vec());
        m.set_value(value.to_vec());

        mutations.push(m);

        for (&id, idxs) in &self.table.idxs {
            let mut v: Vec<_> = idxs.iter().map(|id| self.values[id].clone()).collect();

            v.push(handle.clone());

            let encoded = datum::encode_key(&mut EvalContext::default(), &v).unwrap();
            let idx_key = tidb_query_datatype::codec::table::encode_index_seek_key(
                self.table.id,
                id,
                &encoded,
            );
            let mut m = kvproto::kvrpcpb::Mutation::default();

            m.set_op(kvproto::kvrpcpb::Op::Put);
            m.set_key(idx_key.to_vec());
            m.set_value(vec![0]);

            mutations.push(m);
        }

        let pk = key;
        let _ = self.client.put_table_rows(&mutations, &pk);
        handle.i64()
    }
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

    pub fn insert(&mut self, rows: &Vec<(i64, Option<&str>, i64)>) {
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

    fn select_all(&mut self, req: Request) -> tipb::SelectResponse {
        let select_key_range = self.get_key_range_all();
        let snapshot = self.fetch_snapshot(100, vec![select_key_range]);
        let quota_limiter = Arc::new(QuotaLimiter::default());
        let cop_resp = match self.execute(snapshot.clone(), quota_limiter.clone(), req) {
            Ok(resp) => resp,
            Err(e) => panic!("{}", e),
        };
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
