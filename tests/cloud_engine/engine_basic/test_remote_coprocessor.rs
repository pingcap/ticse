// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::thread;
use pd_client::PdClient;
use kvproto::coprocessor as coppb;
use protobuf::Message;
use rfstore::store::RegionSnapshot;
use serde::{Deserialize, Serialize};
use test_cloud_server::{client::ClusterClient, ServerCluster};
use tikv::coprocessor::RemoteAnalysisRequest;
use tikv_util::{info, time::Instant};
use kvengine::{
    dfs,
    dfs::{DFSConfig, Dfs, S3Fs},
    SnapAccess,
};
use std::sync::Arc;
// use tikv_util::mpsc::{self, Receiver, Sender};
use super::*;
use crate::alloc_node_id;

// FIXME: The break points don't work and so the test fails.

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

// FIXME: This should be defined in a common file
#[derive(Serialize, Deserialize, Debug)]
pub struct Row {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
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
fn fetch_snapshot(client: &mut ClusterClient, start_ts: u64, key_ranges: Vec<coppb::KeyRange>,) -> (Vec<Row>, kvenginepb::ChangeSet, kvproto::kvrpcpb::Context) {
    match client.get_memtable_snapshot(start_ts, key_ranges) {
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
            "{:?} => {:?}",
            std::str::from_utf8(&row.key).unwrap(),
            std::str::from_utf8(&row.value).unwrap()
        );
    }
    info!("changeset: {:?}, ctx: {:?}", change_set, ctx);
}

#[cfg(test)]
fn load_dfs_config() -> DFSConfig {
    let mut dfs_config = DFSConfig::default();


    // dfs_config.s3_endpoint = "local".to_owned();
    dfs_config.s3_endpoint = "http://localhost:8900".to_owned();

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
        let  mut client = cluster.new_client();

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
fn test_build_cloud_store() {
    test_util::init_log_for_test();

    let dfs_config = load_dfs_config();

    let (_, mut cluster) = create_cluster(|_, conf| {
        // conf.rocksdb.writecf.write_buffer_size = tikv_util::config::ReadableSize::kb(256);
        conf.dfs = dfs_config.clone();
    });

    let _pd_client = cluster.get_pd_client();
    let mut client = cluster.new_client();

    for i in (0..5000).step_by(1000) {
        insert_rows(&mut client,  i, i + 1000);
        info!("inserted {} rows", i + 1000);
    }

    let key_ranges = create_ranges(10, 20);
    let (rows, change_set, ctx) = fetch_snapshot(&mut client, 100, key_ranges);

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
        let remote_req = RemoteAnalysisRequest::default();

        let mut col_req = AnalyzeColumnsReq::default();
        col_req.set_columns_info(product.columns_info().into());
        let mut analy_req = AnalyzeReq::default();
        analy_req.set_tp(AnalyzeType::TypeColumn);
        analy_req.set_col_req(col_req);
        let mut req = Request::default();
        req.set_context(ctx.clone());
        req.set_start_ts(read_ts.into_inner());
        req.set_ranges(ranges.clone().into());
        req.set_tp(REQ_TYPE_ANALYZE);
        req.set_data(analy_req.write_to_bytes().unwrap());
        let resp = handle_request(&endpoint, req);
        assert!(!resp.get_data().is_empty());
        assert!(!resp.has_locked(), "{:?}", resp);

        let snap_access = SnapAccess::from_change_set(dfs, change_set).await;
        let snap = RegionSnapshot::from_snapshot(snap_access);
        let (tx, rx) = tokio::sync::oneshot::channel();

        std::thread::spawn(move || {
            let result =
                tikv::coprocessor::parse_request_and_remote_analyze::<RegionSnapshot>(remote_req, snap);
            tx.send(result).unwrap();
        });

        match rx.await.unwrap() {
            Ok(data) => info!("Analyze Ok: {:?}", data),
            Err(e) => panic!("Analyze failed: {:?}!", e),
        }
    };

    futures::executor::block_on(f);

    cluster.stop();
}
