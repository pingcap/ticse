// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{thread, time::Duration};

use bytes::Bytes;
use kvproto::kvrpcpb;
use test_cloud_server::{
    client::{ClusterClient, TxnMutations},
    util::Mutation,
    ServerCluster,
};
use tikv_util::time::Instant;

use crate::{alloc_node_id_vec, i_to_key, i_to_val};

#[test]
fn test_resolve_lock() {
    test_util::init_log_for_test();
    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, _| {});
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();
    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    // Split to test for resolve locks on multiple regions.
    let split_keys = [5, 15, 33, 35];
    for i in split_keys {
        client.split(&i_to_key(i));
    }
    cluster.wait_pd_region_min_count(split_keys.len() + 1);

    // Test for kv_prewrite.
    {
        let mut mutations = vec![];
        for i in 0..10 {
            mutations.push(Mutation {
                key: Bytes::from(i_to_key(i)),
                value: Bytes::from(i_to_val(i)),
                op: kvrpcpb::Op::Put,
                assertion: kvrpcpb::Assertion::None,
            });
        }
        let start_ts = client.get_ts();
        // prewrite but no commit.
        let txn_muts = TxnMutations::from_normal(mutations);
        client
            .kv_prewrite_with_retry(txn_muts.primary(), None, txn_muts, start_ts)
            .expect("kv_prewrite");

        // prewrite should meet locks of previous prewrite.
        client.put_kv(0..20, i_to_key, i_to_val);
        client.verify_data_with_ref_store();
    }

    // Test for kv_get.
    {
        let mut mutations = vec![];
        for i in 30..40 {
            mutations.push(Mutation {
                key: Bytes::from(i_to_key(i)),
                value: Bytes::from(i_to_val(i)),
                op: kvrpcpb::Op::Put,
                assertion: kvrpcpb::Assertion::None,
            });
        }
        let start_ts = client.get_ts();
        let put_time = Instant::now();
        let txn_muts = TxnMutations::from_normal(mutations);
        client
            .kv_prewrite_with_retry(txn_muts.primary(), None, txn_muts.clone(), start_ts)
            .expect("kv_prewrite");

        let mut client1 = cluster.new_client();
        let handle = thread::spawn(move || {
            // `get_key` should wait until committed, and get the committed value.
            let (val, _) = client1.must_get_key(&i_to_key(35), put_time);
            assert_eq!(val, i_to_val(35));
        });

        thread::sleep(Duration::from_secs(1));
        let commit_ts = client.get_ts();
        client
            .kv_commit(txn_muts, start_ts, commit_ts, false)
            .expect("kv_commit");

        handle.join().unwrap();
        client.verify_data_with_ref_store();
    }

    cluster.stop();
}

fn send_async_region_resolve_lock(
    client: &mut ClusterClient,
    representative_key: &[u8],
    start_ts: u64,
    commit_ts: Option<u64>,
) {
    let region = client.get_region_by_key(representative_key);
    let ctx = client.new_rpc_ctx(region.id, representative_key).unwrap();
    let kv_client = client.get_kv_client(ctx.get_peer().get_store_id());

    let txn_info = kvrpcpb::TxnInfo {
        txn: start_ts,
        status: commit_ts.unwrap_or_default(),
        ..Default::default()
    };
    let mut req = kvrpcpb::ResolveLockRequest::default();
    req.set_context(ctx);
    req.set_is_async(true);
    req.set_txn_infos(vec![txn_info].into());

    let resp = kv_client.kv_resolve_lock(&req).unwrap();
    assert!(
        !resp.has_region_error() && !resp.has_error(),
        "resp {:?}",
        resp
    );
}

fn wait_until_no_locks_in_range(client: &mut ClusterClient, start_key: &[u8], end_key: &[u8]) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let max_ts = client.get_ts();
        let locks = client
            .kv_scan_lock(start_key, end_key, max_ts, 100)
            .expect("scan_lock should succeed");
        if locks.is_empty() {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "locks are not cleared before timeout: {:?}",
            locks
        );
        thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn test_async_region_resolve_lock_merges_requests() {
    test_util::init_log_for_test();
    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, _| {});
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();
    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    let key_commit = i_to_key(1);
    let key_rollback = i_to_key(2);
    let key_pending = i_to_key(3);

    let start_ts_commit = client.get_ts();
    let commit_ts = client.get_ts();
    let commit_txn = TxnMutations::from_normal(vec![Mutation {
        key: Bytes::from(key_commit.clone()),
        value: Bytes::from(i_to_val(1)),
        op: kvrpcpb::Op::Put,
        assertion: kvrpcpb::Assertion::None,
    }]);
    client
        .kv_prewrite_with_retry(commit_txn.primary(), None, commit_txn, start_ts_commit)
        .expect("kv_prewrite");

    let start_ts_rollback = client.get_ts();
    let rollback_txn = TxnMutations::from_normal(vec![Mutation {
        key: Bytes::from(key_rollback.clone()),
        value: Bytes::from(i_to_val(2)),
        op: kvrpcpb::Op::Put,
        assertion: kvrpcpb::Assertion::None,
    }]);
    client
        .kv_prewrite_with_retry(
            rollback_txn.primary(),
            None,
            rollback_txn,
            start_ts_rollback,
        )
        .expect("kv_prewrite");

    let start_ts_pending = client.get_ts();
    let pending_txn = TxnMutations::from_normal(vec![Mutation {
        key: Bytes::from(key_pending.clone()),
        value: Bytes::from(i_to_val(3)),
        op: kvrpcpb::Op::Put,
        assertion: kvrpcpb::Assertion::None,
    }]);
    client
        .kv_prewrite_with_retry(pending_txn.primary(), None, pending_txn, start_ts_pending)
        .expect("kv_prewrite");

    let max_ts = client.get_ts();
    let locks = client
        .kv_scan_lock(&i_to_key(0), &i_to_key(10), max_ts, 100)
        .expect("scan_lock should succeed");
    assert_eq!(locks.len(), 3, "should find three locks before resolve");

    send_async_region_resolve_lock(
        &mut client,
        &key_commit,
        start_ts_commit.into_inner(),
        Some(commit_ts.into_inner()),
    );
    send_async_region_resolve_lock(
        &mut client,
        &key_rollback,
        start_ts_rollback.into_inner(),
        None,
    );

    // `scan_lock` uses a half-open key range [start_key, end_key), so this
    // waits for the commit and rollback transactions but excludes key_pending.
    wait_until_no_locks_in_range(&mut client, &i_to_key(0), &i_to_key(3));

    // Verify LOCK CF directly: only the transaction that was not included in
    // the async resolve requests should still have a lock.
    let max_ts = client.get_ts();
    let locks = client
        .kv_scan_lock(&i_to_key(0), &i_to_key(10), max_ts, 100)
        .expect("scan_lock should succeed");
    assert_eq!(locks.len(), 1, "only the unresolved txn should remain");
    assert_eq!(
        locks[0].get_key(),
        key_pending,
        "the remaining lock should be on the txn without resolve request"
    );
    assert_eq!(
        locks[0].get_lock_version(),
        start_ts_pending.into_inner(),
        "the remaining lock should belong to the txn without resolve request"
    );

    // Verify user-visible MVCC results as a supplement to the LOCK CF check
    // above. `get_key_version` observes committed writes, not remaining locks.
    assert_eq!(
        client
            .get_key_version(&key_commit, u64::MAX)
            .expect("get committed key should succeed"),
        Some(i_to_val(1))
    );
    assert_eq!(
        client
            .get_key_version(&key_rollback, u64::MAX)
            .expect("get rolled back key should succeed"),
        None
    );
    assert_eq!(
        client
            .get_key_version(&key_pending, u64::MAX)
            .expect("get unresolved key should succeed"),
        None
    );

    cluster.stop();
}
