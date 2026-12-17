// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2026 PingCAP, Inc.

use std::{
    sync::{Mutex, mpsc},
    thread,
    time::Duration,
};

use api_version::ApiV2;
use kvengine::{LOCK_CF, SnapAccess};
use kvproto::kvrpcpb::{GetRequest, Op, ResolveLockRequest};
use test_cloud_server::{
    ServerCluster, alloc_node_id,
    client::{ClusterClient, TxnMutations},
    util::Mutation,
};
use tikv::storage::{Scanner, config::StorageRuntimeConfig, txn::CloudStoreScanner};
use tikv_util::config::ReadableSize;
use txn_types::{Key, TimeStamp, TsSet};

use super::FailpointGuard;

const KEYSPACE_ID: u32 = 42;
const PRIMARY_KEYSPACE_ID: u32 = 43;

fn key(index: usize) -> Vec<u8> {
    let mut key = ApiV2::get_txn_keyspace_prefix(KEYSPACE_ID);
    key.extend_from_slice(format!("key{index:02}").as_bytes());
    key
}

fn put(key: Vec<u8>, value: Vec<u8>) -> Mutation {
    let mut mutation = Mutation::default();
    mutation.set_op(Op::Put);
    mutation.set_key(key);
    mutation.set_value(value);
    mutation
}

fn committed_value(index: usize) -> Vec<u8> {
    // Exceed the old per-value cache threshold as well as exercising small keys.
    vec![index as u8; 256 * 1024]
}

fn new_cluster(desc: bool) -> (ServerCluster, ClusterClient, u16) {
    let node_id = alloc_node_id();
    let cluster = ServerCluster::new(vec![node_id], |_, config| {
        // Keep locks in the shared writable memtable until the explicit resolve.
        config.rocksdb.writecf.write_buffer_size = ReadableSize::mb(16);
    });
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client();
    client.split_keyspace(KEYSPACE_ID);
    client.split_keyspace(PRIMARY_KEYSPACE_ID);

    // Immutable old versions park the merged cursor inside the second range.
    // There is no key between the first range and the second range's first row.
    client
        .kv_mutate(
            [0, 2, 3, 4, 5, 6, 7, 8, 9]
                .iter()
                .copied()
                .map(|index| put(key(index), b"old".to_vec()))
                .collect(),
        )
        .unwrap();
    let region_id = client.get_region_id(&key(2));
    cluster.flush_memtable(region_id).unwrap();
    // The writable Write child stays beyond the second range. Commits inserted
    // behind this positioned child cannot be discovered by cursor reuse.
    client
        .kv_mutate(vec![put(key(if desc { 0 } else { 9 }), b"beyond".to_vec())])
        .unwrap();
    (cluster, client, node_id)
}

fn prewrite_committed_pair(client: &mut ClusterClient, put_index: usize) -> (TimeStamp, TimeStamp) {
    let mut primary_key = ApiV2::get_txn_keyspace_prefix(PRIMARY_KEYSPACE_ID);
    primary_key.extend_from_slice(format!("primary{put_index}").as_bytes());
    let primary = put(primary_key.clone(), b"primary".to_vec());
    let mut delete = Mutation::default();
    delete.set_op(Op::Del);
    delete.set_key(key(put_index + 1));
    let start_ts = client.get_ts();
    client
        .kv_prewrite(
            primary_key.into(),
            None,
            TxnMutations::from_normal(vec![
                primary.clone(),
                put(key(put_index), committed_value(put_index)),
                delete,
            ]),
            start_ts,
        )
        .unwrap();
    let proposed_commit_ts = client.get_ts();
    let commit_ts = client
        .kv_commit(
            TxnMutations::from_normal(vec![primary]),
            start_ts,
            proposed_commit_ts,
            false,
        )
        .unwrap();
    (start_ts, commit_ts)
}

fn resolve_pair(client: &mut ClusterClient, put_index: usize, txn: (TimeStamp, TimeStamp)) {
    let region_id = client.get_region_id(&key(put_index));
    let context = client.new_rpc_ctx(region_id, &key(put_index)).unwrap();
    let rpc = client.get_kv_client(context.get_peer().get_store_id());
    let mut request = ResolveLockRequest::default();
    request.set_context(context);
    request.set_start_version(txn.0.into_inner());
    request.set_commit_version(txn.1.into_inner());
    request.set_keys(vec![key(put_index), key(put_index + 1)].into());
    request.set_is_async(false);
    let response = rpc.kv_resolve_lock(&request).unwrap();
    assert!(!response.has_region_error(), "{:?}", response);
    assert!(!response.has_error(), "{:?}", response);
}

fn snapshot_with_future_lock(
    cluster: &ServerCluster,
    client: &mut ClusterClient,
    node_id: u16,
    read_ts: TimeStamp,
    desc: bool,
) -> SnapAccess {
    // Park Lock CF on a newer, ignored lock when the first range ends. After
    // advancing past it, the second range must not retain a resolved target's
    // old lock value just because the iterator was already positioned there.
    let future_key = key(if desc { 8 } else { 1 });
    let future_start_ts = client.get_ts();
    assert!(future_start_ts > read_ts);
    client
        .kv_prewrite(
            future_key.clone().into(),
            None,
            TxnMutations::from_normal(vec![put(future_key, b"future".to_vec())]),
            future_start_ts,
        )
        .unwrap();
    let region_id = client.get_region_id(&key(2));
    cluster
        .get_kvengine(node_id)
        .get_snap_access(region_id)
        .unwrap()
}

fn pause_once(name: &'static str) -> (mpsc::Receiver<()>, mpsc::SyncSender<()>, FailpointGuard) {
    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let (resume_tx, resume_rx) = mpsc::sync_channel(1);
    let resume_rx = Mutex::new(Some(resume_rx));
    let guard = FailpointGuard::new().cfg_callback(name, move || {
        let Some(resume_rx) = resume_rx.lock().unwrap().take() else {
            return;
        };
        if entered_tx.send(()).is_ok() {
            // Dropping the sender also releases the scanner on test failure.
            match resume_rx.recv_timeout(Duration::from_secs(30)) {
                Ok(()) | Err(mpsc::RecvTimeoutError::Disconnected) => {}
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    panic!("timed out resuming failpoint {}", name);
                }
            }
        }
    });
    (entered_rx, resume_tx, guard)
}

fn rows(scanner: &mut CloudStoreScanner) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut rows = Vec::new();
    while let Some((key, value)) = scanner.next().unwrap() {
        rows.push((key.into_raw().unwrap(), value));
    }
    rows
}

fn expected_rows(desc: bool, put_indices: &[usize]) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut expected = (2..9)
        .filter(|index| !put_indices.contains(&(index - 1)))
        .map(|index| {
            let value = if put_indices.contains(&index) {
                committed_value(index)
            } else {
                b"old".to_vec()
            };
            (key(index), value)
        })
        .collect::<Vec<_>>();
    if desc {
        expected.reverse();
    }
    expected
}

fn assert_scan_rows(actual: &[(Vec<u8>, Vec<u8>)], desc: bool, put_indices: &[usize]) {
    let expected = expected_rows(desc, put_indices);
    // Keep assertion output small even when a large cached value is wrong.
    assert_eq!(
        actual.iter().map(|(key, _)| key).collect::<Vec<_>>(),
        expected.iter().map(|(key, _)| key).collect::<Vec<_>>(),
        "unexpected scan keys, desc={desc}"
    );
    for ((key, actual), (_, expected)) in actual.iter().zip(&expected) {
        assert!(
            actual == expected,
            "unexpected value for key {:?}, desc={}",
            key,
            desc
        );
    }
}

fn scanner_at_second_range(
    snap: SnapAccess,
    read_ts: TimeStamp,
    desc: bool,
    txns: &[(TimeStamp, TimeStamp)],
) -> CloudStoreScanner {
    let (lower, upper) = if desc { (9, 10) } else { (0, 1) };
    let mut scanner = CloudStoreScanner::new(
        snap,
        desc,
        false,
        TsSet::Empty,
        TsSet::from_u64s(txns.iter().map(|txn| txn.0.into_inner()).collect()),
        read_ts.into_inner(),
        Some(Key::from_raw(&key(lower))),
        Some(Key::from_raw(&key(upper))),
        false,
        true,
        false,
        StorageRuntimeConfig::default(),
    )
    .unwrap();
    assert_eq!(rows(&mut scanner), vec![(key(lower), b"old".to_vec())]);
    assert_eq!(scanner.take_statistics().write.seek, 1);
    assert!(
        scanner
            .reset_range(
                desc,
                false,
                Some(Key::from_raw(&key(2))),
                Some(Key::from_raw(&key(9))),
            )
            .unwrap()
    );
    scanner
}

fn assert_point_reads(
    client: &mut ClusterClient,
    read_ts: TimeStamp,
    expected: &[(Vec<u8>, Vec<u8>)],
) {
    for index in 2..9 {
        let region_id = client.get_region_id(&key(index));
        let context = client.new_rpc_ctx(region_id, &key(index)).unwrap();
        let rpc = client.get_kv_client(context.get_peer().get_store_id());
        let mut request = GetRequest::default();
        request.set_context(context);
        request.set_key(key(index));
        request.set_version(read_ts.into_inner());
        let response = rpc.kv_get(&request).unwrap();
        assert!(!response.has_region_error(), "{:?}", response);
        assert!(!response.has_error(), "{:?}", response);
        let value = expected.iter().find(|(k, _)| *k == key(index));
        assert_eq!(response.get_not_found(), value.is_none());
        if let Some((_, value)) = value {
            assert!(
                response.get_value() == value,
                "unexpected point value at key {}",
                index
            );
        }
    }
}

#[test]
fn test_cloud_store_cached_committed_locks_survive_resolve_after_range_reuse() {
    for desc in [false, true] {
        let (mut cluster, mut client, node_id) = new_cluster(desc);
        let txns = [
            prewrite_committed_pair(&mut client, 2),
            prewrite_committed_pair(&mut client, 4),
        ];
        let read_ts = client.get_ts();
        let snap = snapshot_with_future_lock(&cluster, &mut client, node_id, read_ts, desc);
        let mut scanner = scanner_at_second_range(snap.clone(), read_ts, desc, &txns);

        // This hook fires only if Write CF actually reused its old cursor.
        let (entered, resume, _guard) = pause_once("cloud_store_write_cursor_reused");
        let scan = thread::spawn(move || {
            let actual = rows(&mut scanner);
            (actual, scanner.take_statistics())
        });
        entered.recv_timeout(Duration::from_secs(30)).unwrap();
        for (put_index, txn) in [2, 4].iter().copied().zip(txns) {
            resolve_pair(&mut client, put_index, txn);
            for index in [put_index, put_index + 1] {
                assert_eq!(
                    snap.get(
                        LOCK_CF,
                        &key(index),
                        snap.get_mem_table_snap_version().into_inner()
                    )
                    .unwrap()
                    .value_len(),
                    0,
                    "the live writable lock must really disappear"
                );
            }
        }
        resume.send(()).unwrap();
        let (actual, stats) = scan.join().unwrap();
        assert_scan_rows(&actual, desc, &[2, 4]);
        assert_eq!(stats.write.seek, 0);
        assert_eq!(stats.lock.readthrough_used, 4);
        assert_point_reads(&mut client, read_ts, &actual);
        cluster.stop();
    }
}

#[test]
fn test_cloud_store_reused_range_checks_locks_before_positioning_writes() {
    for desc in [false, true] {
        let (mut cluster, mut client, node_id) = new_cluster(desc);
        let txn = prewrite_committed_pair(&mut client, 2);
        let read_ts = client.get_ts();
        let snap = snapshot_with_future_lock(&cluster, &mut client, node_id, read_ts, desc);
        let mut scanner = scanner_at_second_range(snap, read_ts, desc, &[txn]);

        // A Write set_range incorrectly moved before begin_scan would reuse
        // the old cursor before this resolve inserts records behind it.
        let (entered, resume, _guard) = pause_once("cloud_store_before_lock_scan");
        let scan = thread::spawn(move || {
            let actual = rows(&mut scanner);
            (actual, scanner.take_statistics())
        });
        entered.recv_timeout(Duration::from_secs(30)).unwrap();
        resolve_pair(&mut client, 2, txn);
        resume.send(()).unwrap();
        let (actual, stats) = scan.join().unwrap();
        assert_scan_rows(&actual, desc, &[2]);
        assert_eq!(stats.write.seek, 1);
        assert_eq!(stats.lock.readthrough, 0);
        assert_point_reads(&mut client, read_ts, &actual);
        cluster.stop();
    }
}

#[test]
fn test_cloud_store_scan_keeps_order_across_concurrent_resolves() {
    for desc in [false, true] {
        let (mut cluster, mut client, node_id) = new_cluster(desc);
        let put_indices = if desc { [6, 4, 2] } else { [2, 4, 6] };
        let txns = put_indices.map(|index| prewrite_committed_pair(&mut client, index));
        let read_ts = client.get_ts();
        let snap = snapshot_with_future_lock(&cluster, &mut client, node_id, read_ts, desc);
        let mut scanner = scanner_at_second_range(snap, read_ts, desc, &txns);

        // Keep the first transaction out of the lock cache, the second in
        // both cache and Write CF, and the third cached across Write iteration.
        let (before_scan, resume_scan, _before_guard) = pause_once("cloud_store_before_lock_scan");
        let (after_cache, resume_cache, _cache_guard) = pause_once("cloud_store_after_lock_scan");
        let (during_write, resume_write, _write_guard) =
            pause_once("cloud_store_before_write_iter_next");
        let scan = thread::spawn(move || {
            let actual = rows(&mut scanner);
            (actual, scanner.take_statistics())
        });
        before_scan.recv_timeout(Duration::from_secs(30)).unwrap();
        resolve_pair(&mut client, put_indices[0], txns[0]);
        resume_scan.send(()).unwrap();
        after_cache.recv_timeout(Duration::from_secs(30)).unwrap();
        resolve_pair(&mut client, put_indices[1], txns[1]);
        resume_cache.send(()).unwrap();
        during_write.recv_timeout(Duration::from_secs(30)).unwrap();
        resolve_pair(&mut client, put_indices[2], txns[2]);
        resume_write.send(()).unwrap();
        let (actual, stats) = scan.join().unwrap();
        assert_scan_rows(&actual, desc, &[2, 4, 6]);
        assert_eq!(stats.lock.readthrough_used, 4);
        assert_point_reads(&mut client, read_ts, &actual);
        cluster.stop();
    }
}
