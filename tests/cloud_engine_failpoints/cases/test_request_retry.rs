// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{
    fs,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::Duration,
};

use kvengine::table::{get_local_dir, sstable::new_filename};
use kvproto::kvrpcpb::{BatchGetRequest, GetRequest, ScanRequest};
use protobuf::Message;
use test_cloud_server::{ServerCluster, alloc_node_id, must_wait};
use tikv_util::config::{ReadableDuration, ReadableSize};

use super::FailpointGuard;

fn key(i: usize) -> Vec<u8> {
    let mut key = api_version::ApiV2::get_txn_keyspace_prefix(1);
    key.extend_from_slice(format!("key{i:04}").as_bytes());
    key
}
fn value(i: usize) -> Vec<u8> {
    vec![(i % 251) as u8; 1024]
}

enum ReadRequest {
    Get,
    BatchGet,
    Scan { reversed: bool },
    Dag,
}

// Suspend an actual RPC after it captured a view, then unlink the retired
// peer's files without waiting for the periodic GC timer.
fn run_retired_read_retry(request: ReadRequest) {
    let cop = matches!(request, ReadRequest::Dag);
    let scan = matches!(request, ReadRequest::Scan { .. } | ReadRequest::Dag);
    let batch = matches!(request, ReadRequest::BatchGet);
    let reversed = matches!(request, ReadRequest::Scan { reversed: true });
    let key: fn(usize) -> Vec<u8> = if cop { row_key } else { key };
    let value: fn(usize) -> Vec<u8> = if cop { row_value } else { value };
    let count = if cop { 3000 } else { 100 };
    let nodes = (0..3).map(|_| alloc_node_id()).collect();
    let mut cluster = ServerCluster::new(nodes, |_, cfg| {
        // The blocking failpoint must not occupy a gRPC completion queue:
        // that queue also receives the Raft messages needed to remove the peer.
        cfg.storage.enable_get_in_read_pool = true;
        cfg.raft_store.local_file_gc_tick_interval = ReadableDuration::hours(1);
        cfg.raft_store.local_file_gc_timeout = ReadableDuration::hours(1);
        cfg.storage.block_cache.capacity = Some(ReadableSize(0).into());
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();
    client.split_keyspace(1);
    client.put_kv(0..count, key, value);
    let read_ts = client.get_ts().into_inner();
    // Every retry must retain read_ts, including old versions behind newer puts.
    client.put_kv(0..count, key, |_| b"newer".to_vec());
    let region_id = client.get_region_id(&key(0));
    cluster.flush_memtable(region_id).unwrap();
    assert!(cluster.wait_for_memtable_flushed(region_id, Duration::from_secs(20)));
    let pd = cluster.get_pd_client();
    pd.disable_default_operator();
    let region = client.get_region_by_key(&key(0));
    let old_peer = region.peers[(region.leader_idx + 1) % region.peers.len()].clone();
    let old_node = cluster.get_server_node_id(old_peer.store_id).unwrap();
    let kv = cluster.get_kvengine(old_node);
    must_wait(
        || {
            kv.get_snap_access(region_id)
                .is_some_and(|s| !s.get_all_sst_files().is_empty())
        },
        20,
        || "follower flush".to_owned(),
    );
    let files = kv.get_snap_access(region_id).unwrap().get_all_sst_files();
    let mut context = client.new_rpc_ctx(region_id, &key(0)).unwrap();
    context.set_peer(old_peer.clone());
    context.set_replica_read(true);
    let rpc = client.get_kv_client(old_peer.store_id);
    let expected_cop_data = if cop {
        let leader_ctx = client.new_rpc_ctx(region_id, &key(0)).unwrap();
        let leader_rpc = client.get_kv_client(leader_ctx.get_peer().get_store_id());
        let response = leader_rpc
            .coprocessor(&cop_request(leader_ctx, read_ts))
            .unwrap();
        assert!(
            !response.has_region_error() && response.get_other_error().is_empty(),
            "{:?}",
            response
        );
        let mut select = tipb::SelectResponse::default();
        select.merge_from_bytes(response.get_data()).unwrap();
        assert!(!select.has_error(), "{:?}", select.get_error());
        assert!(!select.get_chunks().is_empty());
        Some(response.get_data().to_vec())
    } else {
        None
    };
    let (hit_tx, hit_rx) = mpsc::channel();
    let (resume_tx, resume_rx) = mpsc::channel();
    let resume_rx = Mutex::new(resume_rx);
    let fired = Arc::new(AtomicBool::new(false));
    let fired_in_hook = fired.clone();
    let hook = if scan {
        "cloud_store_before_write_iter_next"
    } else {
        "cloud_store_before_fallible_get"
    };
    let get_calls = AtomicUsize::new(0);
    let guard = FailpointGuard::new().cfg_callback(hook, move || {
        // The first batch key has already produced a value when the second
        // lookup pauses; a Region error must discard that buffered value too.
        if batch && get_calls.fetch_add(1, Ordering::SeqCst) == 0 {
            return;
        }
        if !fired_in_hook.swap(true, Ordering::SeqCst) {
            hit_tx.send(()).unwrap();
            resume_rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(60))
                .unwrap();
        }
    });
    let request_thread = thread::spawn(move || {
        if cop {
            let response = rpc.coprocessor(&cop_request(context, read_ts)).unwrap();
            assert!(
                response.get_region_error().has_region_not_found(),
                "{:?}",
                response
            );
            assert!(
                response.get_data().is_empty(),
                "failed DAG exposed partial rows"
            );
        } else if batch {
            let response = rpc.kv_batch_get(&batch_request(context, read_ts)).unwrap();
            assert!(
                response.get_region_error().has_region_not_found(),
                "{:?}",
                response
            );
            assert!(
                response.get_pairs().is_empty(),
                "failed batch exposed partial keys"
            );
        } else if scan {
            let mut req = ScanRequest::default();
            req.set_context(context);
            req.set_version(read_ts);
            req.set_limit(200);
            req.set_reverse(reversed);
            req.set_start_key(key(if reversed { 100 } else { 0 }));
            req.set_end_key(key(if reversed { 0 } else { 100 }));
            let resp = rpc.kv_scan(&req).unwrap();
            assert!(resp.get_region_error().has_region_not_found(), "{:?}", resp);
            assert!(
                resp.get_pairs().is_empty(),
                "failed RPC exposed a partial result"
            );
        } else {
            let mut req = GetRequest::default();
            req.set_context(context);
            req.set_version(read_ts);
            req.set_key(key(50));
            let resp = rpc.kv_get(&req).unwrap();
            assert!(resp.get_region_error().has_region_not_found(), "{:?}", resp);
            assert!(resp.get_value().is_empty());
        }
    });
    hit_rx.recv_timeout(Duration::from_secs(30)).unwrap();
    pd.remove_peer(region_id, old_peer);
    must_wait(
        || kv.get_shard(region_id).is_none(),
        20,
        || "old peer removal".to_owned(),
    );
    for id in files {
        let path = new_filename(id, get_local_dir(&kv.opts.local_dirs, id).as_path());
        match fs::remove_file(path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => panic!("{}", e),
        }
        kv.remove_fd_cache(id);
    }
    resume_tx.send(()).unwrap();
    request_thread.join().unwrap();
    drop(guard);
    assert!(fired.load(Ordering::SeqCst));

    // Reroute using fresh Region metadata; preserve timestamp and bounds.
    let context = client.new_rpc_ctx(region_id, &key(0)).unwrap();
    let rpc = client.get_kv_client(context.get_peer().get_store_id());
    if cop {
        let response = rpc.coprocessor(&cop_request(context, read_ts)).unwrap();
        assert!(
            !response.has_region_error() && response.get_other_error().is_empty(),
            "{:?}",
            response
        );
        assert_eq!(response.get_data(), expected_cop_data.unwrap());
    } else if batch {
        let response = rpc.kv_batch_get(&batch_request(context, read_ts)).unwrap();
        assert!(
            !response.has_region_error() && !response.has_error(),
            "{:?}",
            response
        );
        assert_eq!(response.get_pairs().len(), 100);
        for (i, pair) in response.get_pairs().iter().enumerate() {
            assert!(!pair.has_error(), "{:?}", pair);
            assert_eq!(pair.get_key(), key(i));
            assert_eq!(pair.get_value(), value(i));
        }
    } else if scan {
        let mut req = ScanRequest::default();
        req.set_context(context);
        req.set_version(read_ts);
        req.set_limit(200);
        req.set_reverse(reversed);
        req.set_start_key(key(if reversed { 100 } else { 0 }));
        req.set_end_key(key(if reversed { 0 } else { 100 }));
        let resp = rpc.kv_scan(&req).unwrap();
        assert!(!resp.has_region_error(), "{:?}", resp);
        assert_eq!(resp.get_pairs().len(), 100);
        for (pos, pair) in resp.get_pairs().iter().enumerate() {
            let i = if reversed { 99 - pos } else { pos };
            assert!(!pair.has_error(), "{:?}", pair);
            assert_eq!(pair.get_key(), key(i));
            assert_eq!(pair.get_value(), value(i));
        }
    } else {
        let mut req = GetRequest::default();
        req.set_context(context);
        req.set_key(key(50));
        req.set_version(read_ts);
        let resp = rpc.kv_get(&req).unwrap();
        assert!(!resp.has_region_error() && !resp.has_error(), "{:?}", resp);
        assert_eq!(resp.get_value(), value(50));
    }
    cluster.stop();
}

#[test]
fn test_retired_get_retries_with_original_timestamp() {
    run_retired_read_retry(ReadRequest::Get);
}
#[test]
fn test_retired_scan_discards_partial_output_and_retries() {
    run_retired_read_retry(ReadRequest::Scan { reversed: false });
}
#[test]
fn test_retired_reverse_scan_retries_without_duplicates() {
    run_retired_read_retry(ReadRequest::Scan { reversed: true });
}

#[test]
fn test_current_file_loss_is_an_error_without_routing_retry() {
    let node = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node], |_, cfg| {
        cfg.storage.block_cache.capacity = Some(ReadableSize(0).into());
        cfg.raft_store.local_file_gc_tick_interval = ReadableDuration::hours(1);
        cfg.raft_store.local_file_gc_timeout = ReadableDuration::hours(1);
    });
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client();
    client.split_keyspace(1);
    client.put_kv(0..100, key, value);
    let region = client.get_region_id(&key(0));
    cluster.flush_memtable(region).unwrap();
    assert!(cluster.wait_for_memtable_flushed(region, Duration::from_secs(20)));
    let kv = cluster.get_kvengine(node);
    let snapshot = kv.get_snap_access(region).unwrap();
    assert!(!snapshot.is_retired_read_view());
    let files: Vec<_> = snapshot
        .get_all_sst_files()
        .into_iter()
        .map(|id| {
            let path = new_filename(id, get_local_dir(&kv.opts.local_dirs, id).as_path());
            let bytes = fs::read(&path).unwrap();
            fs::remove_file(&path).unwrap();
            kv.remove_fd_cache(id);
            (path, bytes)
        })
        .collect();
    assert!(!files.is_empty());
    let context = client.new_rpc_ctx(region, &key(50)).unwrap();
    let rpc = client.get_kv_client(context.get_peer().get_store_id());
    let mut request = GetRequest::default();
    request.set_context(context);
    request.set_key(key(50));
    request.set_version(client.get_ts().into_inner());
    // Repeating the request never turns an active-file loss into retry success.
    for _ in 0..2 {
        let response = rpc.kv_get(&request).unwrap();
        assert!(!response.has_region_error(), "{:?}", response);
        assert!(response.has_error(), "{:?}", response);
        assert!(response.get_value().is_empty());
    }
    for (path, bytes) in files {
        fs::write(path, bytes).unwrap();
    }
    let response = rpc.kv_get(&request).unwrap();
    assert!(
        !response.has_region_error() && !response.has_error(),
        "{:?}",
        response
    );
    assert_eq!(response.get_value(), value(50));
    cluster.stop();
}

fn row_key(i: usize) -> Vec<u8> {
    let schema =
        test_cloud_server::copr::build_schema("create table t42 (c1 int, c2 varchar, pk(c1))");
    test_cloud_server::copr::build_row_key(
        1,
        &schema,
        &mut tidb_query_datatype::expr::EvalContext::default(),
        i,
    )
}

fn row_value(i: usize) -> Vec<u8> {
    let schema =
        test_cloud_server::copr::build_schema("create table t42 (c1 int, c2 varchar, pk(c1))");
    test_cloud_server::copr::build_row_val(
        &schema,
        &mut tidb_query_datatype::expr::EvalContext::default(),
        i,
    )
}

fn cop_request(context: kvproto::kvrpcpb::Context, ts: u64) -> kvproto::coprocessor::Request {
    let schema =
        test_cloud_server::copr::build_schema("create table t42 (c1 int, c2 varchar, pk(c1))");
    let dag = test_cloud_server::copr::build_dag("select c1, c2 from t42", &schema);
    let mut request = kvproto::coprocessor::Request::default();
    request.set_context(context);
    request.set_tp(tikv::coprocessor::REQ_TYPE_DAG);
    request.set_start_ts(ts);
    request.set_data(dag.write_to_bytes().unwrap());
    let mut range = kvproto::coprocessor::KeyRange::default();
    range.set_start(row_key(0));
    range.set_end(row_key(3000));
    request.set_ranges(vec![range].into());
    request
}

#[test]
fn test_retired_dag_request_discards_partial_output_and_retries() {
    run_retired_read_retry(ReadRequest::Dag);
}

fn batch_request(context: kvproto::kvrpcpb::Context, ts: u64) -> BatchGetRequest {
    let mut request = BatchGetRequest::default();
    request.set_context(context);
    request.set_version(ts);
    request.set_keys((0..100).map(key).collect::<Vec<_>>().into());
    request
}

#[test]
fn test_retired_batch_get_discards_partial_keys_and_retries() {
    run_retired_read_retry(ReadRequest::BatchGet);
}
