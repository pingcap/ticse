// Copyright 2025 PingCAP, Inc.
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

use std::time::Duration;

use kvproto::kvrpcpb;
use test_cloud_server::{
    ServerCluster,
    client::{ClusterClient, PrewriteExt, TxnMutations},
};
use tikv::storage::txn_protocol::TXN_PROTOCOL_VERSION_SHARED_LOCK;
use tikv_util::time::Instant;
use txn_types::{LockType, TimeStamp, WriteType};

use super::helper::*;
use crate::{alloc_node_id_vec, i_to_key, i_to_val};

fn new_check_txn_status_cluster() -> (ServerCluster, ClusterClient) {
    let cluster = ServerCluster::new(alloc_node_id_vec(1), |_, cfg| {
        cfg.pessimistic_txn.pipelined = false;
    });
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client();
    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);
    (cluster, client)
}

fn acquire_shared_pessimistic_secondary(
    client: &mut ClusterClient,
    primary_key: &[u8],
    shared_key: &[u8],
) -> (TimeStamp, TimeStamp) {
    client.set_txn_protocol_version(TXN_PROTOCOL_VERSION_SHARED_LOCK);
    let start_ts = client.get_ts();
    let for_update_ts = client.get_ts();
    let (_, key_errors) = client
        .kv_pessimistic_lock(
            primary_key.to_vec().into(),
            vec![primary_key.to_vec().into()],
            start_ts,
            3000,
            for_update_ts,
            None,
        )
        .unwrap();
    assert!(
        key_errors.is_empty(),
        "primary lock failed: {:?}",
        key_errors
    );
    let (_, key_errors) = client
        .kv_shared_pessimistic_lock(
            primary_key.to_vec().into(),
            vec![shared_key.to_vec().into()],
            start_ts,
            3000,
            for_update_ts,
            None,
        )
        .unwrap();
    assert!(
        key_errors.is_empty(),
        "shared lock failed: {:?}",
        key_errors
    );
    (start_ts, for_update_ts)
}

fn shared_lock_holders(client: &mut ClusterClient, key: &[u8]) -> Vec<kvrpcpb::LockInfo> {
    let mut end_key = key.to_vec();
    end_key.push(0);
    let locks = client
        .kv_scan_lock(key, &end_key, TimeStamp::max(), 10)
        .unwrap();
    assert_eq!(locks.len(), 1, "expected one shared lock on {:?}", key);
    let lock = &locks[0];
    assert_eq!(lock.get_key(), key);
    assert_eq!(lock.get_lock_type(), kvrpcpb::Op::SharedLock);
    let mut holders = lock.get_shared_lock_infos().to_vec();
    holders.sort_by_key(|holder| holder.get_lock_version());
    holders
}

#[test]
fn test_verify_is_primary() {
    let mut cluster = ServerCluster::new(alloc_node_id_vec(1), |_, _| {});
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client();
    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    let key = i_to_key(1);
    let primary = i_to_key(2);
    let value = i_to_val(3);
    let start_ts = client.get_ts();

    // Test with pessimistic lock
    let res = client
        .kv_pessimistic_lock(
            primary.clone().into(),
            vec![primary.clone().into(), key.clone().into()],
            start_ts,
            20000,
            start_ts,
            None,
        )
        .expect("pessimistic lock should succeed");
    println!("res: {:?}", res);
    // Verify the lock exists with correct properties
    // sleep 1s
    std::thread::sleep(Duration::from_secs(1));
    let _ =
        must_locked_with_properties(&mut client, &key, &primary, start_ts, LockType::Pessimistic);

    // Check txn status with verify_is_primary=true should fail with PrimaryMismatch
    let result = client.kv_check_txn_status(
        &key, start_ts, start_ts, start_ts, true, false, false, false,
    );
    assert!(result.unwrap().get_error().has_primary_mismatch());

    let mut txn = client.begin_transaction(Some(start_ts));
    // Convert pessimistic lock to prewrite
    client
        .kv_prewrite_ext(
            primary.to_vec().into(),
            Some(&vec![key.to_vec().into()]),
            TxnMutations::from_normal(vec![
                new_put_mutation(primary.to_vec(), value.to_vec()),
                new_put_mutation(key.to_vec(), value.to_vec()),
            ]),
            &mut txn,
            PrewriteExt {
                for_update_ts: start_ts,
                ..Default::default()
            },
        )
        .expect("pessimistic prewrite should succeed");

    // Verify the lock exists with correct properties after prewrite
    let _ = must_locked_with_properties(&mut client, &key, &primary, start_ts, LockType::Put);

    // Check txn status with verify_is_primary=true should still fail with
    // PrimaryMismatch
    let result = client.kv_check_txn_status(
        &key, start_ts, start_ts, start_ts, true, false, false, false,
    );
    assert!(result.unwrap().get_error().has_primary_mismatch());

    client.verify_data_with_ref_store();
    cluster.stop();
}

#[test]
fn test_check_txn_status_rejects_shared_secondary_lock() {
    test_util::init_log_for_test();
    let mut cluster = ServerCluster::new(alloc_node_id_vec(1), |_, _| {});
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client();
    client.set_txn_protocol_version(TXN_PROTOCOL_VERSION_SHARED_LOCK);
    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    let shared_key = i_to_key(10);
    let primary = i_to_key(11);
    let start_ts = client.get_ts();
    let for_update_ts = client.get_ts();

    client
        .kv_pessimistic_lock(
            primary.clone().into(),
            vec![primary.clone().into()],
            start_ts,
            3000,
            for_update_ts,
            None,
        )
        .unwrap();
    client
        .kv_shared_pessimistic_lock(
            primary.clone().into(),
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
            primary.clone().into(),
            Some(&vec![shared_key.clone().into()]),
            TxnMutations::from_normal(vec![
                new_lock_mutation(primary.clone()),
                new_shared_lock_mutation(shared_key.clone()),
            ]),
            &mut txn,
            PrewriteExt {
                for_update_ts,
                ..Default::default()
            },
        )
        .unwrap();

    let current_ts = client.get_ts();
    let result = client.kv_check_txn_status(
        &shared_key,
        start_ts,
        start_ts,
        current_ts,
        true,
        false,
        false,
        false,
    );
    assert!(result.unwrap().get_error().has_primary_mismatch());

    cluster.stop();
}

#[test]
fn test_check_txn_status_committed_primary_with_unrelated_shared_lock() {
    test_util::init_log_for_test();
    let (mut cluster, mut client) = new_check_txn_status_cluster();

    let primary = i_to_key(20);
    let secondary = i_to_key(21);
    let other_primary = i_to_key(22);
    let another_primary = i_to_key(23);
    let value = i_to_val(24);

    // Commit only A's primary, leaving its secondary for lock resolution.
    let start_ts = client.get_ts();
    client
        .kv_prewrite(
            primary.clone().into(),
            None,
            TxnMutations::from_normal(vec![
                new_put_mutation(primary.clone(), value.clone()),
                new_put_mutation(secondary.clone(), value.clone()),
            ]),
            start_ts,
        )
        .unwrap();
    let requested_commit_ts = client.get_ts();
    let commit_ts = client
        .kv_commit(
            TxnMutations::from_normal(vec![new_put_mutation(primary.clone(), vec![])]),
            start_ts,
            requested_commit_ts,
            false,
        )
        .unwrap();

    // B acquires a shared lock on the committed primary using a different primary.
    let (other_start_ts, _) =
        acquire_shared_pessimistic_secondary(&mut client, &other_primary, &primary);

    let (another_start_ts, _) =
        acquire_shared_pessimistic_secondary(&mut client, &another_primary, &primary);

    let holders_before = shared_lock_holders(&mut client, &primary);
    assert_eq!(holders_before.len(), 2);
    assert_eq!(
        holders_before[0].get_lock_version(),
        other_start_ts.into_inner()
    );
    assert_eq!(holders_before[0].get_primary_lock(), other_primary);
    assert_eq!(
        holders_before[1].get_lock_version(),
        another_start_ts.into_inner()
    );
    assert_eq!(holders_before[1].get_primary_lock(), another_primary);

    let current_ts = client.get_ts();
    let response = client
        .kv_check_txn_status(
            &primary,
            start_ts,
            other_start_ts,
            current_ts,
            false,
            false,
            false,
            false,
        )
        .unwrap();
    assert!(
        !response.has_error(),
        "unexpected status error: {:?}",
        response
    );
    assert_eq!(response.get_commit_version(), commit_ts.into_inner());

    client
        .kv_resolve_lock_batch(&secondary, &[(start_ts, commit_ts)])
        .unwrap();
    must_written_with_properties(&mut client, &secondary, start_ts, commit_ts, WriteType::Put);
    assert_eq!(
        client
            .must_get_key_version(&secondary, u64::MAX, Instant::now())
            .0,
        value
    );
    assert_eq!(shared_lock_holders(&mut client, &primary), holders_before);

    cluster.stop();
}

#[test]
fn test_check_txn_status_rolled_back_primary_with_later_shared_lock_commits() {
    test_util::init_log_for_test();
    let (mut cluster, mut client) = new_check_txn_status_cluster();

    let primary = i_to_key(30);
    let other_primary = i_to_key(31);
    let later_primary = i_to_key(32);

    // A rolls back its primary before B takes a shared lock on the same key.
    let rolled_back_ts = client.get_ts();
    client
        .kv_prewrite(
            primary.clone().into(),
            None,
            TxnMutations::from_normal(vec![new_put_mutation(primary.clone(), i_to_val(30))]),
            rolled_back_ts,
        )
        .unwrap();
    client
        .kv_rollback(
            TxnMutations::from_normal(vec![new_put_mutation(primary.clone(), vec![])]),
            rolled_back_ts,
        )
        .unwrap();

    let (other_start_ts, for_update_ts) =
        acquire_shared_pessimistic_secondary(&mut client, &other_primary, &primary);
    let holders_before = shared_lock_holders(&mut client, &primary);
    assert_eq!(holders_before.len(), 1);

    let current_ts = client.get_ts();
    let response = client
        .kv_check_txn_status(
            &primary,
            rolled_back_ts,
            other_start_ts,
            current_ts,
            false,
            false,
            false,
            false,
        )
        .unwrap();
    assert!(
        !response.has_error(),
        "unexpected status error: {:?}",
        response
    );
    assert_eq!(response.get_commit_version(), 0);
    assert_eq!(response.get_lock_ttl(), 0);
    assert_eq!(response.get_action(), kvrpcpb::Action::NoAction);
    assert_eq!(shared_lock_holders(&mut client, &primary), holders_before);

    // Promote B's shared holder to prewrite Lock and confirm it is still rejected
    // as a primary for B while A's rollback remains visible.
    let mut txn = client.begin_transaction(Some(other_start_ts));
    client
        .kv_prewrite_ext(
            other_primary.clone().into(),
            Some(&vec![primary.clone().into()]),
            TxnMutations::from_normal(vec![
                new_lock_mutation(other_primary.clone()),
                new_shared_lock_mutation(primary.clone()),
            ]),
            &mut txn,
            PrewriteExt {
                for_update_ts,
                ..Default::default()
            },
        )
        .unwrap();
    let promoted_holders = shared_lock_holders(&mut client, &primary);
    assert_eq!(promoted_holders.len(), 1);
    assert_eq!(promoted_holders[0].get_lock_type(), kvrpcpb::Op::Lock);
    assert_eq!(
        promoted_holders[0].get_lock_version(),
        other_start_ts.into_inner()
    );

    let current_ts = client.get_ts();
    let holder_response = client
        .kv_check_txn_status(
            &primary,
            other_start_ts,
            other_start_ts,
            current_ts,
            false,
            false,
            false,
            false,
        )
        .unwrap();
    assert!(holder_response.get_error().has_primary_mismatch());
    let rolled_back_response = client
        .kv_check_txn_status(
            &primary,
            rolled_back_ts,
            other_start_ts,
            current_ts,
            false,
            false,
            false,
            false,
        )
        .unwrap();
    assert!(
        !rolled_back_response.has_error(),
        "unexpected status error: {:?}",
        rolled_back_response
    );
    assert_eq!(rolled_back_response.get_commit_version(), 0);
    assert_eq!(rolled_back_response.get_lock_ttl(), 0);
    assert_eq!(rolled_back_response.get_action(), kvrpcpb::Action::NoAction);
    assert_eq!(shared_lock_holders(&mut client, &primary), promoted_holders);

    // B commits, then C takes the key. A's rollback record must still win.
    let requested_commit_ts = client.get_ts();
    client
        .kv_commit(
            TxnMutations::from_normal(vec![
                new_lock_mutation(other_primary.clone()),
                new_shared_lock_mutation(primary.clone()),
            ]),
            other_start_ts,
            requested_commit_ts,
            false,
        )
        .unwrap();
    let (later_start_ts, _) =
        acquire_shared_pessimistic_secondary(&mut client, &later_primary, &primary);
    let later_holders = shared_lock_holders(&mut client, &primary);
    assert_eq!(later_holders.len(), 1);
    assert_eq!(later_holders[0].get_primary_lock(), later_primary);
    let current_ts = client.get_ts();
    let response = client
        .kv_check_txn_status(
            &primary,
            rolled_back_ts,
            later_start_ts,
            current_ts,
            false,
            false,
            false,
            false,
        )
        .unwrap();
    assert!(
        !response.has_error(),
        "unexpected status error: {:?}",
        response
    );
    assert_eq!(response.get_commit_version(), 0);
    assert_eq!(response.get_lock_ttl(), 0);
    assert_eq!(response.get_action(), kvrpcpb::Action::NoAction);
    must_written_with_properties(
        &mut client,
        &primary,
        rolled_back_ts,
        rolled_back_ts,
        WriteType::Rollback,
    );
    assert_eq!(shared_lock_holders(&mut client, &primary), later_holders);

    cluster.stop();
}

#[test]
fn test_check_txn_status_missing_primary_with_unrelated_shared_lock() {
    test_util::init_log_for_test();
    let (mut cluster, mut client) = new_check_txn_status_cluster();

    let primary = i_to_key(40);
    let other_primary = i_to_key(41);
    let later_primary = i_to_key(42);
    let missing_ts = client.get_ts();
    let (other_start_ts, for_update_ts) =
        acquire_shared_pessimistic_secondary(&mut client, &other_primary, &primary);
    let holders_before = shared_lock_holders(&mut client, &primary);
    assert_eq!(holders_before.len(), 1);

    // Missing A is reported without writing a rollback when rollback is disabled.
    let current_ts = client.get_ts();
    let response = client
        .kv_check_txn_status(
            &primary,
            missing_ts,
            other_start_ts,
            current_ts,
            false,
            false,
            false,
            false,
        )
        .unwrap();
    assert!(
        response.get_error().has_txn_not_found(),
        "expected TxnNotFound, got {:?}",
        response
    );
    must_not_written(&mut client, &primary, missing_ts);
    assert_eq!(shared_lock_holders(&mut client, &primary), holders_before);

    // Pessimistic resolution does nothing, even when rollback_if_not_exist is set.
    let response = client
        .kv_check_txn_status(
            &primary,
            missing_ts,
            other_start_ts,
            current_ts,
            true,
            false,
            true,
            false,
        )
        .unwrap();
    assert!(
        !response.has_error(),
        "unexpected status error: {:?}",
        response
    );
    assert_eq!(
        response.get_action(),
        kvrpcpb::Action::LockNotExistDoNothing
    );
    must_not_written(&mut client, &primary, missing_ts);
    assert_eq!(shared_lock_holders(&mut client, &primary), holders_before);

    // Normal resolution writes a protected rollback for A without changing B.
    let response = client
        .kv_check_txn_status(
            &primary,
            missing_ts,
            other_start_ts,
            current_ts,
            true,
            false,
            false,
            false,
        )
        .unwrap();
    assert!(
        !response.has_error(),
        "unexpected status error: {:?}",
        response
    );
    assert_eq!(response.get_action(), kvrpcpb::Action::LockNotExistRollback);
    must_written_with_properties(
        &mut client,
        &primary,
        missing_ts,
        missing_ts,
        WriteType::Rollback,
    );
    assert_eq!(shared_lock_holders(&mut client, &primary), holders_before);

    // B commits a shared Lock on the same key after A's protected rollback.
    let mut txn = client.begin_transaction(Some(other_start_ts));
    client
        .kv_prewrite_ext(
            other_primary.clone().into(),
            Some(&vec![primary.clone().into()]),
            TxnMutations::from_normal(vec![
                new_lock_mutation(other_primary.clone()),
                new_shared_lock_mutation(primary.clone()),
            ]),
            &mut txn,
            PrewriteExt {
                for_update_ts,
                ..Default::default()
            },
        )
        .unwrap();
    let requested_commit_ts = client.get_ts();
    client
        .kv_commit(
            TxnMutations::from_normal(vec![
                new_lock_mutation(other_primary.clone()),
                new_shared_lock_mutation(primary.clone()),
            ]),
            other_start_ts,
            requested_commit_ts,
            false,
        )
        .unwrap();
    must_written_with_properties(
        &mut client,
        &primary,
        missing_ts,
        missing_ts,
        WriteType::Rollback,
    );

    // C acquires a new shared lock; A remains rolled back and C is unchanged.
    let (later_start_ts, _) =
        acquire_shared_pessimistic_secondary(&mut client, &later_primary, &primary);
    let later_holders = shared_lock_holders(&mut client, &primary);
    assert_eq!(later_holders.len(), 1);
    assert_eq!(later_holders[0].get_primary_lock(), later_primary);
    let current_ts = client.get_ts();
    let response = client
        .kv_check_txn_status(
            &primary,
            missing_ts,
            later_start_ts,
            current_ts,
            false,
            false,
            false,
            false,
        )
        .unwrap();
    assert!(
        !response.has_error(),
        "unexpected status error: {:?}",
        response
    );
    assert_eq!(response.get_commit_version(), 0);
    assert_eq!(response.get_lock_ttl(), 0);
    assert_eq!(response.get_action(), kvrpcpb::Action::NoAction);
    must_written_with_properties(
        &mut client,
        &primary,
        missing_ts,
        missing_ts,
        WriteType::Rollback,
    );
    assert_eq!(shared_lock_holders(&mut client, &primary), later_holders);

    cluster.stop();
}
