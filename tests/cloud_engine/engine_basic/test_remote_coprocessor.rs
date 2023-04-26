// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{sync::Arc, thread};

use kvengine::{dfs::DFSConfig, SnapAccess, table::Row};
use kvproto::coprocessor as coppb;
use protobuf::Message;
use rfstore::store::RegionSnapshot;
use test_cloud_server::{client::ClusterClient, ServerCluster};
use tikv::coprocessor::{RemoteAnalysisRequest, REQ_TYPE_ANALYZE, REQ_TYPE_CHECKSUM, REQ_TYPE_DAG};
use tikv_util::info;

// use tikv_util::mpsc::{self, Receiver, Sender};
use crate::alloc_node_id;

// FIXME: The break points don't work and so the test fails.
pub struct SimpleTable(test_coprocessor::Table);

// FIXME: We don't create the indexes etc. nor store in the proper table format.
impl SimpleTable {
    pub fn new() -> SimpleTable {
        let k = test_coprocessor::ColumnBuilder::new()
            .col_type(test_coprocessor::TYPE_LONG)
            .primary_key(true)
            .build();
        let v = test_coprocessor::ColumnBuilder::new()
            .col_type(test_coprocessor::TYPE_VAR_CHAR)
            .build();
        let table = test_coprocessor::TableBuilder::new()
            .add_col("k", k)
            .add_col("v", v)
            .build();
        SimpleTable(table)
    }
}

impl Default for SimpleTable {
    fn default() -> Self {
        Self::new()
    }
}

impl std::ops::Deref for SimpleTable {
    type Target = test_coprocessor::Table;

    fn deref(&self) -> &test_coprocessor::Table {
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
    key_ranges: &Vec<coppb::KeyRange>,
) -> (Vec<Row>, kvenginepb::ChangeSet, kvproto::kvrpcpb::Context) {
    // FIXME: Get rid of this copy
    let mut k_ranges = vec![];
    k_ranges.clone_from(key_ranges);
    match client.get_memtable_snapshot(None, start_ts, k_ranges.to_vec()) {
        Ok((rows, change_set_data, ctx)) => {
            let rows: Vec<Row> = bincode::deserialize(rows.as_slice()).unwrap();
            let mut change_set = kvenginepb::ChangeSet::default();
            change_set.merge_from_bytes(&change_set_data).unwrap();
            (rows, change_set, ctx)
        }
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
fn create_ranges(start: usize, end: usize) -> Vec<coppb::KeyRange> {
    let mut range = coppb::KeyRange::default();

    range.set_start(i_to_key(start).to_vec());
    range.set_end(i_to_key(end).to_vec());

    vec![range]
}

#[cfg(test)]
fn print(rows: &Vec<Row>, change_set: &kvenginepb::ChangeSet, ctx: &kvproto::kvrpcpb::Context) {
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
    let (rows, change_set, ctx) = fetch_snapshot(&mut client, 100, &key_ranges);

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
    let (rows, change_set, ctx) = fetch_snapshot(&mut client, 100, &key_ranges);

    print(&rows, &change_set, &ctx);

    cluster.stop();

    Breakpoint::list();
}

#[test]
fn test_build_cloud_store() {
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

    let key_ranges = create_ranges(10, 20);
    let (rows, change_set, ctx) = fetch_snapshot(&mut client, 100, &key_ranges);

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
        let t = SimpleTable::new();
        let mut col_req = tipb::AnalyzeColumnsReq::default();
        col_req.set_columns_info(t.columns_info().into());

        let mut analy_req = tipb::AnalyzeReq::default();
        analy_req.set_tp(tipb::AnalyzeType::TypeColumn);
        analy_req.set_col_req(col_req);

        let mut req = coppb::Request::default();
        req.set_context(Default::default());
        req.set_start_ts(200);

        let ranges = vec![t.get_record_range(10, 20)];

        req.set_ranges(ranges.into());
        req.set_tp(REQ_TYPE_ANALYZE);
        req.set_data(analy_req.write_to_bytes().unwrap());

        let mut remote_req = RemoteAnalysisRequest::default();
        remote_req.req_bytes = req.get_data().to_vec();

        let snap_access = SnapAccess::from_change_set(dfs.clone(), change_set.clone()).await;
        let snap = RegionSnapshot::from_snapshot(snap_access);
        let (tx, rx) = tokio::sync::oneshot::channel();

        std::thread::spawn(move || {
            let f = tikv::coprocessor::parse_request_and_handle_remote_cop::<RegionSnapshot>(
                req,
                None,
                std::time::Duration::default(),
                tikv_util::quota_limiter::QuotaLimiter::default().into(),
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
        let t = SimpleTable::new();
        let checksum = tipb::ChecksumRequest::default();
        let mut req = coppb::Request::default();
        req.set_context(ctx);
        req.set_start_ts(200);

        let ranges = vec![t.get_record_range(10, 20)];

        req.set_ranges(ranges.into());
        req.set_tp(REQ_TYPE_CHECKSUM);
        req.set_data(checksum.write_to_bytes().unwrap());

        let snap_access = SnapAccess::from_change_set(dfs.clone(), change_set.clone()).await;
        let snap = RegionSnapshot::from_snapshot(snap_access);
        let (tx, rx) = tokio::sync::oneshot::channel();

        std::thread::spawn(move || {
            let f = tikv::coprocessor::parse_request_and_handle_remote_cop::<RegionSnapshot>(
                req,
                None,
                std::time::Duration::default(),
                tikv_util::quota_limiter::QuotaLimiter::default().into(),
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

    // FIXME: Copied from endpoint.rs:test_stack_guard
    use tipb::{Executor, Expr};

    let f = async {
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

        let snap_access = SnapAccess::from_change_set(dfs.clone(), change_set.clone()).await;
        let snap = RegionSnapshot::from_snapshot(snap_access);
        let (tx, rx) = tokio::sync::oneshot::channel();

        std::thread::spawn(move || {
            let f = tikv::coprocessor::parse_request_and_handle_remote_cop::<RegionSnapshot>(
                req,
                None,
                std::time::Duration::default(),
                tikv_util::quota_limiter::QuotaLimiter::default().into(),
                snap,
            );
            let result = futures::executor::block_on(f);
            tx.send(result).unwrap();
        });

        match rx.await.unwrap() {
            Ok(data) => panic!("DAG Ok: {:?}", data),
            Err(e) => info!("DAG failed: {}", e),
        }
    };

    futures::executor::block_on(f);

    // FIXME: Copied from endpoint.rs:test_outdated_request
    let f = async {
        let req = {
            let t = SimpleTable::new();
            let dag = test_coprocessor::DagSelect::from(&t)
                .group_by(&[&t["v"]])
                .output_offsets(Some(vec![0]))
                .build();
            dag
        };

        let snap_access = SnapAccess::from_change_set(dfs.clone(), change_set.clone()).await;
        let snap = RegionSnapshot::from_snapshot(snap_access);
        let (tx, rx) = tokio::sync::oneshot::channel();

        std::thread::spawn(move || {
            let f = tikv::coprocessor::parse_request_and_handle_remote_cop::<RegionSnapshot>(
                req,
                None,
                std::time::Duration::default(),
                tikv_util::quota_limiter::QuotaLimiter::default().into(),
                snap,
            );
            let result = futures::executor::block_on(f);
            tx.send(result).unwrap();
        });

        match rx.await.unwrap() {
            Ok(data) => info!("DAG-select Ok: {:?}", data),
            Err(e) => panic!("DAG-select failed: {}", e),
        }
    };

    futures::executor::block_on(f);

    cluster.stop();
}
