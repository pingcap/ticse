// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{thread, time::Duration};

use bytes::Bytes;
use kvproto::kvrpcpb;
use test_cloud_server::{
    ServerCluster,
    client::{PrewriteExt, TxnMutations},
    util::Mutation,
};
use tikv_util::time::Instant;
use txn_types::WriteType;

use super::helper::*;
use crate::{alloc_node_id_vec, i_to_key, i_to_val};

#[test]
fn test_resolve_lock() {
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
                ..Default::default()
            });
        }
        let start_ts = client.get_ts();
        // prewrite but no commit.
        let txn_muts = TxnMutations::from_normal(mutations);
        client
            .kv_prewrite(txn_muts.primary(), None, txn_muts, start_ts)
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
                ..Default::default()
            });
        }
        let start_ts = client.get_ts();
        let put_time = Instant::now();
        let txn_muts = TxnMutations::from_normal(mutations);
        client
            .kv_prewrite(txn_muts.primary(), None, txn_muts.clone(), start_ts)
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

#[test]
fn test_resolve_lock_batch_handles_multiple_shared_holders_on_same_key() {
    test_util::init_log_for_test();
    let mut cluster = ServerCluster::new(alloc_node_id_vec(1), |_, _| {});
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client();
    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    let key = i_to_key(40);
    let pk1 = i_to_key(41);
    let pk2 = i_to_key(42);

    let start_ts_1 = client.get_ts();
    let for_update_ts_1 = client.get_ts();
    client
        .kv_pessimistic_lock(
            pk1.clone().into(),
            vec![pk1.clone().into()],
            start_ts_1,
            3000,
            for_update_ts_1,
            None,
        )
        .unwrap();
    client
        .kv_shared_pessimistic_lock(
            pk1.clone().into(),
            vec![key.clone().into()],
            start_ts_1,
            3000,
            for_update_ts_1,
            None,
        )
        .unwrap();
    let mut txn_1 = client.begin_transaction(Some(start_ts_1));
    client
        .kv_prewrite_ext(
            pk1.clone().into(),
            Some(&vec![key.clone().into()]),
            TxnMutations::from_normal(vec![
                new_lock_mutation(pk1.clone()),
                new_shared_lock_mutation(key.clone()),
            ]),
            &mut txn_1,
            PrewriteExt {
                for_update_ts: for_update_ts_1,
                ..Default::default()
            },
        )
        .unwrap();

    let start_ts_2 = client.get_ts();
    let for_update_ts_2 = client.get_ts();
    client
        .kv_pessimistic_lock(
            pk2.clone().into(),
            vec![pk2.clone().into()],
            start_ts_2,
            3000,
            for_update_ts_2,
            None,
        )
        .unwrap();
    client
        .kv_shared_pessimistic_lock(
            pk2.clone().into(),
            vec![key.clone().into()],
            start_ts_2,
            3000,
            for_update_ts_2,
            None,
        )
        .unwrap();
    let mut txn_2 = client.begin_transaction(Some(start_ts_2));
    client
        .kv_prewrite_ext(
            pk2.clone().into(),
            Some(&vec![key.clone().into()]),
            TxnMutations::from_normal(vec![
                new_lock_mutation(pk2.clone()),
                new_shared_lock_mutation(key.clone()),
            ]),
            &mut txn_2,
            PrewriteExt {
                for_update_ts: for_update_ts_2,
                ..Default::default()
            },
        )
        .unwrap();

    let commit_ts_1 = client.get_ts();
    let rollback_ts_2 = txn_types::TimeStamp::zero();
    client
        .kv_resolve_lock_batch(
            &key,
            &[(start_ts_1, commit_ts_1), (start_ts_2, rollback_ts_2)],
        )
        .unwrap();

    must_unlocked(&mut client, &key);
    must_written_with_properties(&mut client, &key, start_ts_1, commit_ts_1, WriteType::Lock);
    must_written_with_properties(
        &mut client,
        &key,
        start_ts_2,
        start_ts_2,
        WriteType::Rollback,
    );

    cluster.stop();
}

#[test]
fn test_resolve_lock_mixed_put_primary_and_shared_secondary() {
    test_util::init_log_for_test();
    let mut cluster = ServerCluster::new(alloc_node_id_vec(1), |_, _| {});
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client();
    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    let primary_key = i_to_key(50);
    let shared_key = i_to_key(51);
    let value = vec![b'v'; 512];

    let start_ts = client.get_ts();
    let for_update_ts = client.get_ts();
    client
        .kv_pessimistic_lock(
            primary_key.clone().into(),
            vec![primary_key.clone().into()],
            start_ts,
            3000,
            for_update_ts,
            None,
        )
        .unwrap();
    client
        .kv_shared_pessimistic_lock(
            primary_key.clone().into(),
            vec![shared_key.clone().into()],
            start_ts,
            3000,
            for_update_ts,
            None,
        )
        .unwrap();

    let mut txn = client.begin_transaction(Some(start_ts));
    client
        .kv_prewrite_ext(
            primary_key.clone().into(),
            Some(&vec![shared_key.clone().into()]),
            TxnMutations::from_normal(vec![
                new_put_mutation(primary_key.clone(), value),
                new_shared_lock_mutation(shared_key.clone()),
            ]),
            &mut txn,
            PrewriteExt {
                for_update_ts,
                ..Default::default()
            },
        )
        .unwrap();

    let commit_ts = client.get_ts();
    client
        .kv_resolve_lock_batch(&primary_key, &[(start_ts, commit_ts)])
        .unwrap();

    must_unlocked(&mut client, &primary_key);
    must_unlocked(&mut client, &shared_key);
    must_written_with_properties(
        &mut client,
        &primary_key,
        start_ts,
        commit_ts,
        WriteType::Put,
    );
    must_written_with_properties(
        &mut client,
        &shared_key,
        start_ts,
        commit_ts,
        WriteType::Lock,
    );

    cluster.stop();
}

#[test]
fn test_resolve_lock_mixed_delete_primary_and_shared_secondary() {
    test_util::init_log_for_test();
    let mut cluster = ServerCluster::new(alloc_node_id_vec(1), |_, _| {});
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client();
    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    let primary_key = i_to_key(52);
    let shared_key = i_to_key(53);

    let start_ts = client.get_ts();
    let for_update_ts = client.get_ts();
    client
        .kv_pessimistic_lock(
            primary_key.clone().into(),
            vec![primary_key.clone().into()],
            start_ts,
            3000,
            for_update_ts,
            None,
        )
        .unwrap();
    client
        .kv_shared_pessimistic_lock(
            primary_key.clone().into(),
            vec![shared_key.clone().into()],
            start_ts,
            3000,
            for_update_ts,
            None,
        )
        .unwrap();

    let mut txn = client.begin_transaction(Some(start_ts));
    client
        .kv_prewrite_ext(
            primary_key.clone().into(),
            Some(&vec![shared_key.clone().into()]),
            TxnMutations::from_normal(vec![
                new_delete_mutation(primary_key.clone()),
                new_shared_lock_mutation(shared_key.clone()),
            ]),
            &mut txn,
            PrewriteExt {
                for_update_ts,
                ..Default::default()
            },
        )
        .unwrap();

    let commit_ts = client.get_ts();
    client
        .kv_resolve_lock_batch(&primary_key, &[(start_ts, commit_ts)])
        .unwrap();

    must_unlocked(&mut client, &primary_key);
    must_unlocked(&mut client, &shared_key);
    must_written_with_properties(
        &mut client,
        &primary_key,
        start_ts,
        commit_ts,
        WriteType::Delete,
    );
    must_written_with_properties(
        &mut client,
        &shared_key,
        start_ts,
        commit_ts,
        WriteType::Lock,
    );

    cluster.stop();
}
