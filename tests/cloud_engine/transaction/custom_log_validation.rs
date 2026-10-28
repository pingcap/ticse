// Copyright 2026 PingCAP, Inc.

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use engine_traits::CF_LOCK;
use futures::{FutureExt, StreamExt};
use kvproto::{kvrpcpb::*, tikvpb::TikvClient};
use test_cloud_server::{ServerCluster, client::ClusterClient};
use tikv_kv::{Engine, Modify, WriteData, WriteEvent};
use txn_types::{
    Key, Lock, LockType, OldValue, ReqType, TimeStamp, TxnExtra, TxnExtraScheduler, WriteType,
};

use super::helper::{
    get_mvcc_info, must_locked_with_properties, must_unlocked, must_written_with_properties,
};
use crate::{alloc_node_id_vec, i_to_key};

fn cluster() -> (ServerCluster, ClusterClient) {
    let cluster = ServerCluster::new(alloc_node_id_vec(1), |_, cfg| {
        cfg.pessimistic_txn.pipelined = false;
    });
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client();
    client.split_keyspace(api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap());
    (cluster, client)
}

fn rpc_for(client: &mut ClusterClient, key: &[u8]) -> (Context, TikvClient) {
    let region = client.get_region_by_key(key);
    let ctx = client.new_rpc_ctx(region.id, key).unwrap();
    let rpc = client.get_kv_client(ctx.get_peer().get_store_id());
    (ctx, rpc)
}

fn mutation(key: &[u8], op: Op, value: &[u8]) -> Mutation {
    let mut mutation = Mutation::default();
    mutation.set_key(key.to_vec());
    mutation.set_op(op);
    mutation.set_value(value.to_vec());
    mutation
}

fn prewrite(client: &mut ClusterClient, key: &[u8], start: TimeStamp) {
    prewrite_value(client, key, start, b"value");
}

fn prewrite_value(client: &mut ClusterClient, key: &[u8], start: TimeStamp, value: &[u8]) {
    let (ctx, rpc) = rpc_for(client, key);
    let mut req = PrewriteRequest::default();
    req.set_context(ctx);
    req.set_start_version(start.into_inner());
    req.set_min_commit_ts(start.next().into_inner());
    req.set_primary_lock(key.to_vec());
    req.set_lock_ttl(3000);
    req.set_mutations(vec![mutation(key, Op::Put, value)].into());
    let resp = rpc.kv_prewrite(&req).unwrap();
    assert!(
        !resp.has_region_error() && resp.get_errors().is_empty(),
        "{:?}",
        resp
    );
}

#[test]
fn test_custom_log_validation_prewrite_commit_matrix() {
    let (mut cluster, mut client) = cluster();
    let mut number = 1;
    // Ordinary optimistic/pessimistic 2PC, async commit and 1PC.
    for pessimistic in [false, true] {
        for protocol in 0..3 {
            for op in [Op::Put, Op::Del, Op::Lock] {
                for length in [16, 512] {
                    let keys = [i_to_key(number), i_to_key(number + 1)];
                    number += 2;
                    let value = if op == Op::Put {
                        vec![42; length]
                    } else {
                        vec![]
                    };
                    let start = client.get_ts();
                    if pessimistic {
                        let (_, errors) = client
                            .kv_pessimistic_lock(
                                keys[0].clone().into(),
                                keys.iter().cloned().map(Into::into).collect(),
                                start,
                                3000,
                                start,
                                None,
                            )
                            .unwrap();
                        assert!(errors.is_empty(), "{:?}", errors);
                    }
                    let (ctx, rpc) = rpc_for(&mut client, &keys[0]);
                    let mut req = PrewriteRequest::default();
                    req.set_context(ctx.clone());
                    req.set_start_version(start.into_inner());
                    req.set_primary_lock(keys[0].clone());
                    req.set_lock_ttl(3000);
                    req.set_txn_size(2);
                    req.set_mutations(keys.iter().map(|k| mutation(k, op, &value)).collect());
                    if pessimistic {
                        req.set_for_update_ts(start.into_inner());
                        req.set_pessimistic_actions(vec![
                                PrewriteRequestPessimisticAction::DoPessimisticCheck;
                                2
                            ]);
                    }
                    req.set_try_one_pc(protocol == 2);
                    if protocol == 1 {
                        req.set_use_async_commit(true);
                        req.set_secondaries(vec![keys[1].clone()].into());
                    }
                    let resp = rpc.kv_prewrite(&req).unwrap();
                    assert!(
                        !resp.has_region_error() && resp.get_errors().is_empty(),
                        "pessimistic={}, protocol={}, op={:?}, {:?}",
                        pessimistic,
                        protocol,
                        op,
                        resp
                    );
                    let commit = if protocol == 2 {
                        assert_ne!(resp.get_one_pc_commit_ts(), 0, "{:?}", resp);
                        resp.get_one_pc_commit_ts()
                    } else {
                        // Retrying an accepted prewrite remains supported.
                        let retry = rpc.kv_prewrite(&req).unwrap();
                        assert!(
                            !retry.has_region_error() && retry.get_errors().is_empty(),
                            "{:?}",
                            retry
                        );
                        let commit = client.get_ts().into_inner().max(resp.get_min_commit_ts());
                        let mut req = CommitRequest::default();
                        req.set_context(ctx);
                        req.set_start_version(start.into_inner());
                        req.set_commit_version(commit);
                        req.set_keys(keys.to_vec().into());
                        for _ in 0..2 {
                            let resp = rpc.kv_commit(&req).unwrap();
                            assert!(!resp.has_region_error() && !resp.has_error(), "{:?}", resp);
                        }
                        commit
                    };
                    for key in &keys {
                        must_unlocked(&mut client, key);
                        let ty = match op {
                            Op::Put => WriteType::Put,
                            Op::Del => WriteType::Delete,
                            _ => WriteType::Lock,
                        };
                        must_written_with_properties(&mut client, key, start, commit, ty);
                        assert_eq!(
                            get_mvcc_info(&mut client, key).unwrap().get_writes().len(),
                            1
                        );
                        let (ctx, rpc) = rpc_for(&mut client, key);
                        let mut get = GetRequest::default();
                        get.set_context(ctx);
                        get.set_key(key.clone());
                        get.set_version(commit + 1);
                        let resp = rpc.kv_get(&get).unwrap();
                        assert!(!resp.has_region_error() && !resp.has_error(), "{:?}", resp);
                        assert_eq!(resp.get_value(), value.as_slice());
                    }
                }
            }
        }
    }
    // Reopen the actual engine/WAL after all successful writes.
    let node = cluster.get_nodes()[0];
    cluster.restart_node(node, Duration::from_millis(10), false, |_, _| {});
    client = cluster.new_client();
    for id in 1..number {
        let info = get_mvcc_info(&mut client, &i_to_key(id)).unwrap();
        assert!(!info.has_lock());
        assert_eq!(info.get_writes().len(), 1);
    }
    cluster.stop();
}

#[test]
fn test_custom_log_validation_rollback_and_resolve_lock_states() {
    let (mut cluster, mut client) = cluster();
    let mut number = 1;
    let mut expected = vec![];
    for resolve in [false, true] {
        for state in 0..3 {
            for copies in [1, 2, 8] {
                let mut key = i_to_key(number);
                number += 1;
                key.resize(258, b'x');
                let start = client.get_ts();
                let lock_ts = if state == 2 { client.get_ts() } else { start };
                if state != 0 {
                    let value = vec![42; if copies == 8 { 512 } else { 5 }];
                    prewrite_value(&mut client, &key, lock_ts, &value);
                }
                let (ctx, rpc) = rpc_for(&mut client, &key);
                for _ in 0..2 {
                    if resolve {
                        let mut req = ResolveLockRequest::default();
                        req.set_context(ctx.clone());
                        req.set_start_version(start.into_inner());
                        req.set_keys(vec![key.clone(); copies].into());
                        let resp = rpc.kv_resolve_lock(&req).unwrap();
                        assert!(!resp.has_region_error() && !resp.has_error(), "{:?}", resp);
                    } else {
                        let mut req = BatchRollbackRequest::default();
                        req.set_context(ctx.clone());
                        req.set_start_version(start.into_inner());
                        req.set_keys(vec![key.clone(); copies].into());
                        let resp = rpc.kv_batch_rollback(&req).unwrap();
                        assert!(!resp.has_region_error() && !resp.has_error(), "{:?}", resp);
                    }
                }
                must_written_with_properties(&mut client, &key, start, start, WriteType::Rollback);
                assert_eq!(
                    get_mvcc_info(&mut client, &key).unwrap().get_writes().len(),
                    1
                );
                expected.push((key.clone(), start, lock_ts, state == 2));
                if state == 2 {
                    must_locked_with_properties(&mut client, &key, &key, lock_ts, LockType::Put);
                } else {
                    must_unlocked(&mut client, &key);
                }
            }
        }
    }
    let node = cluster.get_nodes()[0];
    cluster.restart_node(node, Duration::from_millis(10), false, |_, _| {});
    client = cluster.new_client();
    for (key, start, lock_ts, foreign_lock) in expected {
        must_written_with_properties(&mut client, &key, start, start, WriteType::Rollback);
        if foreign_lock {
            must_locked_with_properties(&mut client, &key, &key, lock_ts, LockType::Put);
        } else {
            must_unlocked(&mut client, &key);
        }
    }
    cluster.stop();
}

#[test]
fn test_custom_log_validation_insert_and_check_not_exists() {
    let (mut cluster, mut client) = cluster();
    for (index, op) in [Op::Insert, Op::CheckNotExists].iter().copied().enumerate() {
        let key = i_to_key(index + 1);
        let start = client.get_ts();
        let (ctx, rpc) = rpc_for(&mut client, &key);
        let mut req = PrewriteRequest::default();
        req.set_context(ctx.clone());
        req.set_start_version(start.into_inner());
        req.set_primary_lock(key.clone());
        req.set_lock_ttl(3000);
        req.set_mutations(vec![mutation(&key, op, b"value")].into());
        let resp = rpc.kv_prewrite(&req).unwrap();
        assert!(
            !resp.has_region_error() && resp.get_errors().is_empty(),
            "{:?}",
            resp
        );
        if op == Op::CheckNotExists {
            assert!(
                get_mvcc_info(&mut client, &key)
                    .is_none_or(|info| !info.has_lock() && info.get_writes().is_empty())
            );
        } else {
            let commit = client.get_ts();
            let mut req = CommitRequest::default();
            req.set_context(ctx);
            req.set_start_version(start.into_inner());
            req.set_commit_version(commit.into_inner());
            req.set_keys(vec![key.clone()].into());
            let resp = rpc.kv_commit(&req).unwrap();
            assert!(!resp.has_region_error() && !resp.has_error(), "{:?}", resp);
            must_written_with_properties(&mut client, &key, start, commit, WriteType::Put);
        }
    }
    cluster.stop();
}

#[test]
fn test_custom_log_validation_check_status_and_region_resolve() {
    let (mut cluster, mut client) = cluster();
    // Missing primary, live lock/min_commit_ts push, and expired primary.
    for state in 0..3 {
        let key = i_to_key(state + 1);
        let start = client.get_ts();
        if state != 0 {
            prewrite_value(&mut client, &key, start, &[42; 512]);
        }
        let current = if state == 2 {
            TimeStamp::new(start.into_inner() + (4000 << 18))
        } else {
            start
        };
        let resp = client
            .kv_check_txn_status(
                &key,
                start,
                start.next(),
                current,
                true,
                false,
                false,
                false,
            )
            .unwrap();
        assert!(!resp.has_error(), "{:?}", resp);
        if state == 1 {
            assert!(resp.get_lock_ttl() > 0);
            assert_eq!(resp.get_action(), Action::MinCommitTsPushed);
            let lock = must_locked_with_properties(&mut client, &key, &key, start, LockType::Put);
            assert_eq!(lock.get_short_value(), &[42; 512]);
        } else {
            must_unlocked(&mut client, &key);
            must_written_with_properties(&mut client, &key, start, start, WriteType::Rollback);
            let retry = client
                .kv_check_txn_status(
                    &key,
                    start,
                    start.next(),
                    current,
                    true,
                    false,
                    false,
                    false,
                )
                .unwrap();
            assert!(
                !retry.has_error() && retry.get_lock_ttl() == 0 && retry.get_commit_version() == 0,
                "{:?}",
                retry
            );
        }
    }
    let committed = i_to_key(10);
    let rolled_back = i_to_key(11);
    let commit_start = client.get_ts();
    let rollback_start = client.get_ts();
    prewrite(&mut client, &committed, commit_start);
    prewrite(&mut client, &rolled_back, rollback_start);
    let commit = client.get_ts();
    client
        .kv_resolve_lock_batch(
            &committed,
            &[(commit_start, commit), (rollback_start, TimeStamp::zero())],
        )
        .unwrap();
    must_unlocked(&mut client, &committed);
    must_unlocked(&mut client, &rolled_back);
    must_written_with_properties(
        &mut client,
        &committed,
        commit_start,
        commit,
        WriteType::Put,
    );
    must_written_with_properties(
        &mut client,
        &rolled_back,
        rollback_start,
        rollback_start,
        WriteType::Rollback,
    );
    let resp = client
        .kv_check_txn_status(
            &committed,
            commit_start,
            commit,
            commit,
            true,
            false,
            false,
            false,
        )
        .unwrap();
    assert!(!resp.has_error(), "{:?}", resp);
    assert_eq!(resp.get_commit_version(), commit.into_inner());
    cluster.stop();
}

struct CountTxnExtras(AtomicUsize);

impl TxnExtraScheduler for CountTxnExtras {
    fn schedule(&self, _: TxnExtra) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn test_custom_log_encoding_errors_do_not_propose() {
    let (mut cluster, mut client) = cluster();
    let key = i_to_key(1);
    let start = client.get_ts();
    let (ctx, rpc) = rpc_for(&mut client, &key);
    let node = cluster.get_nodes()[0];
    let mut engine = cluster.get_raft_kv(node).unwrap();
    let extras = Arc::new(CountTxnExtras(AtomicUsize::new(0)));
    engine.set_txn_extra_scheduler(extras.clone());
    let raft = cluster.get_rfengine(node);
    let before = raft.get_last_index(ctx.get_peer().id);
    let mut bytes = Lock::new(
        LockType::Put,
        key.clone(),
        start,
        3000,
        Some(vec![42; 16]),
        TimeStamp::zero(),
        0,
        TimeStamp::zero(),
    )
    .to_bytes();
    bytes.pop();
    let mut invalid =
        WriteData::from_modifies(vec![Modify::Put(CF_LOCK, Key::from_raw(&key), bytes)]);
    invalid.set_req_type(ReqType::Prewrite);
    invalid
        .extra
        .old_values
        .insert(Key::from_raw(&key).append_ts(start), (OldValue::None, None));
    for data in [invalid, WriteData::default()] {
        let mut events = engine.async_write(&ctx, data, WriteEvent::ALL_EVENTS, None, None);
        let event = events
            .next()
            .now_or_never()
            .expect("write should fail before proposal")
            .unwrap();
        assert!(matches!(event, WriteEvent::Finished(Err(_))));
    }
    assert_eq!(raft.get_last_index(ctx.get_peer().id), before);
    assert_eq!(extras.0.load(Ordering::SeqCst), 0);
    prewrite(&mut client, &key, start);
    let mut commit = CommitRequest::default();
    commit.set_context(ctx);
    commit.set_start_version(start.into_inner());
    commit.set_commit_version(client.get_ts().into_inner());
    commit.set_keys(vec![key.clone()].into());
    let resp = rpc.kv_commit(&commit).unwrap();
    assert!(!resp.has_region_error() && !resp.has_error(), "{:?}", resp);
    must_unlocked(&mut client, &key);
    cluster.stop();
}
