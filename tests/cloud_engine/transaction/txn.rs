// Copyright 2025 PingCAP, Inc.

use kvproto::kvrpcpb::{self, Assertion};
use test_cloud_server::{ServerCluster, client::TxnMutations};
use txn_types::LockType;

use super::{
    helper::{must_locked_with_properties, new_delete_mutation, new_put_mutation},
    util::{PessimisticAction, *},
};
use crate::{alloc_node_id_vec, i_to_key, i_to_val};

#[test]
fn test_committed_secondary_scan_returns_puts_and_hides_deleted_rows() {
    test_util::init_log_for_test();
    let mut cluster = ServerCluster::new(alloc_node_id_vec(1), |_, _| {});
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client();
    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    let primary = i_to_key(1);
    let updated = i_to_key(10);
    let deleted = i_to_key(11);
    let inserted = i_to_key(12);
    let end = i_to_key(13);
    let old_value = i_to_val(1);
    let new_value = vec![b'v'; 1024];

    // Existing WRITE_CF values make treating committed locks as bypassed
    // locks observably wrong for both an update and a deletion.
    let seed = TxnMutations::from_normal(vec![
        new_put_mutation(updated.clone(), old_value.clone()),
        new_put_mutation(deleted.clone(), old_value),
    ]);
    let seed_start = client.get_ts();
    client
        .kv_prewrite(updated.clone().into(), None, seed.clone(), seed_start)
        .unwrap();
    let seed_commit = client.get_ts();
    client
        .kv_commit(seed, seed_start, seed_commit, false)
        .unwrap();

    let primary_mutation = new_put_mutation(primary.clone(), i_to_val(3));
    let mutations = TxnMutations::from_normal(vec![
        primary_mutation.clone(),
        new_put_mutation(updated.clone(), new_value.clone()),
        new_delete_mutation(deleted.clone()),
        new_put_mutation(inserted.clone(), new_value.clone()),
    ]);
    let start_ts = client.get_ts();
    client
        .kv_prewrite(primary.clone().into(), None, mutations, start_ts)
        .unwrap();
    let commit_ts = client.get_ts();
    client
        .kv_commit(
            TxnMutations::from_normal(vec![primary_mutation]),
            start_ts,
            commit_ts,
            false,
        )
        .unwrap();

    let retained_locks = [
        (&updated, LockType::Put),
        (&deleted, LockType::Delete),
        (&inserted, LockType::Put),
    ];
    for (key, lock_type) in &retained_locks {
        must_locked_with_properties(&mut client, key, &primary, start_ts, *lock_type);
    }

    // Send raw RPCs so no client resolver can hide missing server support by
    // physically committing the secondary locks before retrying the read.
    let read_ts = client.get_ts();
    let region = client.get_region_by_key(&updated);
    let mut ctx = client.new_rpc_ctx(region.id, &updated).unwrap();
    ctx.set_committed_locks(vec![start_ts.into_inner()]);
    let kv_client = client.get_kv_client(ctx.get_peer().get_store_id());
    for (key, expected) in [
        (&updated, Some(&new_value)),
        (&deleted, None),
        (&inserted, Some(&new_value)),
    ] {
        let mut request = kvrpcpb::GetRequest::default();
        request.set_context(ctx.clone());
        request.set_key(key.clone());
        request.set_version(read_ts.into_inner());
        let response = kv_client.kv_get(&request).unwrap();
        assert!(
            !response.has_region_error() && !response.has_error(),
            "{:?}",
            response
        );
        assert_eq!(response.get_not_found(), expected.is_none());
        assert_eq!(
            response.get_value(),
            expected.map_or(&[][..], |value| value.as_slice())
        );
    }
    let mut request = kvrpcpb::BatchGetRequest::default();
    request.set_context(ctx.clone());
    request.set_keys(vec![updated.clone(), deleted.clone(), inserted.clone()].into());
    request.set_version(read_ts.into_inner());
    let response = kv_client.kv_batch_get(&request).unwrap();
    assert!(!response.has_region_error(), "{:?}", response);
    let mut pairs = response
        .get_pairs()
        .iter()
        .map(|pair| {
            assert!(!pair.has_error(), "{:?}", pair);
            (pair.get_key().to_vec(), pair.get_value().to_vec())
        })
        .collect::<Vec<_>>();
    pairs.sort();
    assert_eq!(
        pairs,
        vec![
            (updated.clone(), new_value.clone()),
            (inserted.clone(), new_value.clone())
        ]
    );

    // The same retained locks still conflict without proof, and a snapshot
    // older than their transaction must keep seeing the old committed value.
    let mut request = kvrpcpb::GetRequest::default();
    let mut unproven_ctx = ctx.clone();
    unproven_ctx.clear_committed_locks();
    request.set_context(unproven_ctx);
    request.set_key(updated.clone());
    request.set_version(read_ts.into_inner());
    let response = kv_client.kv_get(&request).unwrap();
    assert!(
        !response.has_region_error() && response.get_error().has_locked(),
        "{:?}",
        response
    );
    request.set_context(ctx.clone());
    request.set_version(seed_commit.into_inner());
    let response = kv_client.kv_get(&request).unwrap();
    assert!(
        !response.has_region_error() && !response.has_error(),
        "{:?}",
        response
    );
    assert_eq!(response.get_value(), i_to_val(1));

    for reverse in [false, true] {
        for key_only in [false, true] {
            let mut request = kvrpcpb::ScanRequest::default();
            request.set_context(ctx.clone());
            request.set_start_key(if reverse {
                end.clone()
            } else {
                updated.clone()
            });
            request.set_end_key(if reverse {
                updated.clone()
            } else {
                end.clone()
            });
            request.set_version(read_ts.into_inner());
            request.set_limit(10);
            request.set_reverse(reverse);
            request.set_key_only(key_only);
            let response = kv_client.kv_scan(&request).unwrap();
            assert!(
                !response.has_region_error() && !response.has_error(),
                "committed secondary scan failed: reverse={}, key_only={}, {:?}",
                reverse,
                key_only,
                response
            );
            let mut expected_keys = vec![updated.clone(), inserted.clone()];
            if reverse {
                expected_keys.reverse();
            }
            assert_eq!(response.get_pairs().len(), expected_keys.len());
            for (pair, expected_key) in response.get_pairs().iter().zip(expected_keys) {
                assert!(
                    !pair.has_error(),
                    "committed secondary read failed: {:?}",
                    pair
                );
                assert_eq!(pair.get_key(), expected_key);
                assert_eq!(
                    pair.get_value(),
                    if key_only {
                        &[][..]
                    } else {
                        new_value.as_slice()
                    }
                );
            }
        }
    }

    // Success must come from visibility of the committed transaction, not
    // physical cleanup that happened to race with this test.
    for (key, lock_type) in &retained_locks {
        must_locked_with_properties(&mut client, key, &primary, start_ts, *lock_type);
    }
    cluster.stop();
}

#[test]
fn test_no_conflict() {
    let cases = vec![
        case!(get!(10); ok!()),
        case!(lock!(10, 10); ok!()),
        case!(prewrite!(10); ok!()),
        case!(commit!(10, 15); fail!()),
    ];
    run_test_cases(cases);
}

#[test]
fn test_write_write_conflict() {
    let cases = vec![
        case!(prewrite!(10), prewrite!(20); fail!()),
        case!(prewrite!(10), lock!(20, 20); fail!()),
        case!(prewrite!(10, expire), check_txn_status!(10, 20, 20), prewrite!(20); ok!()),
        case!(prewrite!(10, expire), check_txn_status!(10, 20, 20), lock!(20, 20); ok!()),
        case!(lock!(10, 10), prewrite!(20); fail!()),
        case!(lock!(10, 10), lock!(20, 20); fail!()),
        case!(lock!(10, 10), check_txn_status!(10, 20000, 20000), prewrite!(20000); fail!()),
        case!(lock!(10, 10), check_txn_status!(10, 20050, 20050), prewrite!(20050); ok!()),
        case!(lock!(10, 10), check_txn_status!(10, 20050, 20050), lock!(20050, 20050); ok!()),
        case!(prewrite!(10), commit!(10, 20), prewrite!(20); ok!()),
        case!(prewrite!(10), commit!(10, 20), prewrite!(25); ok!()),
        case!(prewrite!(10), commit!(10, 20), prewrite!(15); fail!()),
        // This does work, different from the above case.
        case!(prewrite!(10), commit!(10, 20), lock!(20, 20); ok!()),
        case!(prewrite!(10), commit!(10, 20), lock!(25, 25); ok!()),
        case!(prewrite!(10), commit!(10, 20), lock!(15, 25); ok!()),
        case!(prewrite!(10), commit!(10, 20), lock!(15, 15); fail!()),
        // rollback doesn't protect
        case!(prewrite!(10), rollback!(10), prewrite!(20); ok!()),
        case!(prewrite!(10), rollback!(10), prewrite!(5); ok!()),
        case!(prewrite!(10, expire), check_txn_status!(10, 15, 15), prewrite!(20); ok!()),
        case!(prewrite!(10), rollback!(10), lock!(20, 20); ok!()),
        case!(prewrite!(10), rollback!(10), lock!(5, 5); ok!()),
        case!(prewrite!(10, expire), check_txn_status!(10, 15, 15), lock!(20, 20); ok!()),
        case!(prewrite!(10, expire), check_txn_status!(10, 15, 15), lock!(14, 20); ok!()),
        // ROLLBACK records are not in WRITE CF any more.
        // This is different from classic TiKV. Rollback records don't result in write conflict.
        // case!(prewrite!(10, expire), check_txn_status!(10, 15, 15), prewrite!(5); fail!()),
        // case!(prewrite!(10, expire), check_txn_status!(10, 15, 15), lock!(5, 5); ok!()),
    ];
    run_test_cases(cases);
}

#[test]
fn test_read_write_conflict() {
    let cases = vec![
        case!(prewrite!(10), get!(5); ok!()),
        case!(prewrite!(10), get!(10); ok!()),
        case!(prewrite!(10), get!(20); fail!()),
        case!(prewrite!(10), check_txn_status!(10, 20, 20), get!(20); ok!()),
        case!(prewrite!(10), check_txn_status!(10, 20, 20), commit!(10, 25); ok!()),
        // pessimistic locks don't block read
        case!(lock!(10, 15), get!(5); ok!()),
        case!(lock!(10, 15), get!(10); ok!()),
        case!(lock!(10, 15), get!(16); ok!()),
    ];
    run_test_cases(cases);
}

#[test]
fn test_snapshot_read() {
    let v1 = i_to_val(1);
    let v2 = i_to_val(2);
    let cases = vec![
        case!(prewrite!(10).value(&v1), commit!(10, 20), prewrite!(30).value(&v2), commit!(30, 40), get!(10).value(&[]); ok!()),
        case!(prewrite!(10).value(&v1), commit!(10, 20), prewrite!(30).value(&v2), commit!(30, 40), get!(20).value(&v1); ok!()),
        case!(prewrite!(10).value(&v1), commit!(10, 20), prewrite!(30).value(&v2), commit!(30, 40), get!(30).value(&v1); ok!()),
        case!(prewrite!(10).value(&v1), commit!(10, 20), prewrite!(30).value(&v2), commit!(30, 40), get!(40).value(&v2); ok!()),
        case!(prewrite!(10).value(&v1), commit!(10, 20), prewrite!(30).value(&v2), commit!(30, 40), get!(50).value(&v2); ok!()),
    ];
    run_test_cases(cases);
}

#[test]
fn test_idempotency() {
    let cases = vec![
        case!(prewrite!(10), prewrite!(10); ok!()),
        case!(prewrite!(10), rollback!(10), prewrite!(10); fail!()),
        // duplicate prewrite & commit does not overwrite
        case!(prewrite!(10), commit!(10, 20), prewrite!(10), commit!(10, 30), get!(20); ok!()),
        case!(lock!(10, 10), lock!(10, 10); ok!()),
        case!(lock!(10, 10), pessimistic_prewrite!(10, 10); ok!()),
        case!(lock!(10, 10), pessimistic_prewrite!(10, 10), lock!(10, 10); fail!()),
        case!(prewrite!(10), commit!(10, 20), commit!(10, 30), get!(20); ok!()),
        case!(lock!(10, 10), pessimistic_prewrite!(10, 10), commit!(10, 20), lock!(10, 10); fail!()),
    ];
    run_test_cases(cases);
}

#[test]
fn test_assertions() {
    let cases = vec![
        case!(prewrite!(10).assert(Assertion::NotExist); ok!()),
        case!(prewrite!(30).assert(Assertion::Exist); fail!()),
        case!(prewrite!(50), commit!(50, 55), prewrite!(60).assert(Assertion::NotExist); fail!()),
        case!(prewrite!(70), commit!(70, 75), prewrite!(80).assert(Assertion::Exist); ok!()),
        case!(prewrite!(90), commit!(90, 95), prewrite!(100).delete(), commit!(100, 105), prewrite!(110).assert(Assertion::Exist); fail!()),
        // deletion is treated as not exist
        case!(prewrite!(120), commit!(120, 125), prewrite!(130).delete(), commit!(130, 135), prewrite!(140).assert(Assertion::NotExist); ok!()),
        case!(prewrite!(150), commit!(150, 155), prewrite!(160).delete().assert(Assertion::Exist); ok!()),
        case!(prewrite!(170).delete().assert(Assertion::NotExist); ok!()),
        case!(prewrite!(180).delete().assert(Assertion::Exist); fail!()),
        // None should always succeed
        case!(prewrite!(190).assert(Assertion::None); ok!()),
        case!(prewrite!(200), commit!(200, 205), prewrite!(210).assert(Assertion::None); ok!()),
    ];
    run_test_cases(cases);
}
