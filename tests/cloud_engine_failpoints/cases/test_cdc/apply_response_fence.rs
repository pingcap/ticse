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
    sync::{Arc, Condvar, Mutex, mpsc},
    thread,
    time::{Duration, Instant},
};

use cdc::recv_timeout;
use futures::{SinkExt, executor::block_on};
use grpcio::{ChannelBuilder, ClientDuplexReceiver, ClientDuplexSender, EnvBuilder, WriteFlags};
use kvproto::{
    cdcpb::{
        ChangeDataClient, ChangeDataEvent, ChangeDataRequest, ChangeDataRequestRegister,
        EventLogType,
    },
    kvrpcpb::{Mutation as KvMutation, Op, PrewriteRequest},
};
use pd_client::PdClient;
use test_cloud_server::{
    ServerCluster, alloc_node_id,
    client::{ClusterClient, Error as ClientError, PrewriteExt, TxnMutations},
    own_threads,
    util::Mutation,
};
use tikv_util::config::{ReadableDuration, ReadableSize};

use crate::cases::{FailpointGuard, i_to_key, i_to_val};

const HOOK_TIMEOUT: Duration = Duration::from_secs(10);
const CALLBACK_PENDING_WINDOW: Duration = Duration::from_millis(500);

struct PausedFailpoint {
    gate: Arc<(Mutex<bool>, Condvar)>,
    _guard: FailpointGuard,
}

impl PausedFailpoint {
    fn release(&self) {
        let (released, wake) = &*self.gate;
        *released.lock().unwrap() = true;
        wake.notify_all();
    }
}

impl Drop for PausedFailpoint {
    fn drop(&mut self) {
        self.release();
    }
}

// Unlike cfg_notify_once, this blocks every concurrent hitter until release.
fn cfg_notify_all(name: &'static str) -> (mpsc::Receiver<()>, PausedFailpoint) {
    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let gate = Arc::new((Mutex::new(false), Condvar::new()));
    let callback_gate = Arc::clone(&gate);
    let guard = FailpointGuard::new().cfg_callback(name, move || {
        let _ = entered_tx.try_send(());
        let (released, wake) = &*callback_gate;
        let mut released = released.lock().unwrap();
        while !*released {
            released = wake.wait(released).unwrap();
        }
    });
    (
        entered_rx,
        PausedFailpoint {
            gate,
            _guard: guard,
        },
    )
}

struct EventFeed {
    _request_tx: ClientDuplexSender<ChangeDataRequest>,
    _response_rx: ClientDuplexReceiver<ChangeDataEvent>,
}

struct TestEnv {
    cluster: ServerCluster,
    client: ClusterClient,
    node_id: u16,
    region_id: u64,
}

impl TestEnv {
    fn new() -> Self {
        let node_id = alloc_node_id();
        let cluster = ServerCluster::new(vec![node_id], |_, cfg| {
            cfg.cdc.enable = true;
            cfg.storage.check_backup_ts = false;
            cfg.raft_store.maintenance_tick_interval = ReadableDuration::hours(1);
            cfg.coprocessor.region_split_size = ReadableSize::gb(1);
        });
        cluster.wait_region_replicated(&[], 1);
        let mut client = cluster.new_client();
        let region_id = client.get_region_id(&i_to_key(0));
        let shard = cluster.get_kvengine(node_id).get_shard(region_id).unwrap();
        let flush_shard = shard.clone();
        let (flush_tx, flush_rx) = mpsc::channel();
        let warmup = FailpointGuard::new().cfg_callback("before_cdc_flush_apply", move || {
            let _ = flush_tx.send(flush_shard.get_write_sequence());
        });
        // Replication only checks shard creation. Apply a write to establish
        // the current term before CDC registration. Without a subscription,
        // its callback precedes the terminal flush, so also wait until that
        // flush has passed the hook we will use for the transaction under test.
        client.put_kv(0..1, i_to_key, i_to_val);
        let warmup_sequence = shard.get_write_sequence();
        let deadline = Instant::now() + HOOK_TIMEOUT;
        loop {
            let sequence = flush_rx
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .expect("warmup did not reach before_cdc_flush_apply");
            if sequence >= warmup_sequence {
                break;
            }
        }
        drop(warmup);
        Self {
            cluster,
            client,
            node_id,
            region_id,
        }
    }

    fn subscribe(&mut self) -> EventFeed {
        let region = self.client.get_region_by_id(self.region_id);
        let server_addr = self
            .cluster
            .get_node_config(self.node_id)
            .server
            .addr
            .clone();
        let env = Arc::new(EnvBuilder::new().cq_count(1).build());
        let channel = ChannelBuilder::new(env)
            .keepalive_time(Duration::from_secs(1))
            .keepalive_timeout(Duration::from_secs(1))
            .connect(&server_addr);
        let cdc = ChangeDataClient::new(channel);
        let (mut request_tx, mut response_rx) = cdc.event_feed().unwrap();

        let request_id = 1;
        let mut request = ChangeDataRequest::default();
        request.set_region_id(self.region_id);
        request.set_request_id(request_id);
        request.set_region_epoch(region.epoch);
        request.set_checkpoint_ts(0);
        request
            .mut_header()
            .set_cluster_id(self.cluster.get_pd_client().get_cluster_id().unwrap());
        request.set_register(ChangeDataRequestRegister::new());
        block_on(request_tx.send((request, WriteFlags::default()))).unwrap();

        let deadline = Instant::now() + HOOK_TIMEOUT;
        loop {
            assert!(
                Instant::now() < deadline,
                "CDC subscription did not reach Initialized"
            );
            let Some(response) = recv_timeout(&mut response_rx, Duration::from_secs(1)).unwrap()
            else {
                continue;
            };
            let response = response.expect("CDC event feed failed");
            for event in response.get_events() {
                if event.get_region_id() != self.region_id || event.get_request_id() != request_id {
                    continue;
                }
                assert!(!event.has_error(), "CDC registration failed: {:?}", event);
                if event
                    .get_entries()
                    .get_entries()
                    .iter()
                    .any(|row| row.get_type() == EventLogType::Initialized)
                {
                    return EventFeed {
                        _request_tx: request_tx,
                        _response_rx: response_rx,
                    };
                }
            }
        }
    }
}

fn put_mutations(key: Vec<u8>, value: Vec<u8>) -> TxnMutations {
    TxnMutations::from_normal(vec![Mutation {
        key: key.into(),
        value: value.into(),
        op: Op::Put,
        ..Default::default()
    }])
}

#[test]
fn test_cdc_apply_response_fence_prewrite() {
    // Start a subscribed single-node cluster and prepare two prewrites.
    let mut env = TestEnv::new();
    let _feed = env.subscribe();
    let first_key = i_to_key(1);
    let second_key = i_to_key(2);
    let first_ts = env.client.get_ts();
    let second_ts = env.client.get_ts();

    // Pause the first prewrite before the CDC flush and submit it.
    let (before_entered, before) = cfg_notify_all("before_cdc_flush_apply");
    let (first_tx, first_rx) = mpsc::sync_channel(1);
    let mut first_client = env.client.clone();
    let first = thread::spawn(move || {
        let mutations = put_mutations(first_key, i_to_val(1));
        let result = first_client.kv_prewrite(mutations.primary(), None, mutations, first_ts);
        first_tx.send(result).unwrap();
    });

    // Confirm its callback remains pending at the flush entry.
    before_entered
        .recv_timeout(HOOK_TIMEOUT)
        .expect("prewrite did not reach before_cdc_flush_apply");
    let first_before_result = first_rx.recv_timeout(CALLBACK_PENDING_WINDOW);
    let first_blocked_before = matches!(first_before_result, Err(mpsc::RecvTimeoutError::Timeout));

    // Advance the first prewrite and pause after its CDC batch is accepted.
    let (after_entered, after) = cfg_notify_all("after_cdc_multibatch_enqueue");
    before.release();
    after_entered
        .recv_timeout(HOOK_TIMEOUT)
        .expect("CDC MultiBatch was not accepted");
    let first_after_result = if first_blocked_before {
        first_rx.recv_timeout(CALLBACK_PENDING_WINDOW)
    } else {
        first_before_result
    };
    let first_blocked_after = matches!(first_after_result, Err(mpsc::RecvTimeoutError::Timeout));

    // Submit a second prewrite while the first fence is held.
    let (second_started_tx, second_started_rx) = mpsc::sync_channel(1);
    let (second_tx, second_rx) = mpsc::sync_channel(1);
    let mut second_client = env.client.clone();
    let second = thread::spawn(move || {
        second_started_tx.send(()).unwrap();
        let mutations = put_mutations(second_key, i_to_val(2));
        let result = second_client.kv_prewrite(mutations.primary(), None, mutations, second_ts);
        second_tx.send(result).unwrap();
    });
    second_started_rx.recv_timeout(HOOK_TIMEOUT).unwrap();

    // Confirm the second callback queues behind the fence.
    let second_blocked = matches!(
        second_rx.recv_timeout(CALLBACK_PENDING_WINDOW),
        Err(mpsc::RecvTimeoutError::Timeout)
    );

    // Release the fence and collect both prewrite results.
    after.release();
    let first_result = match first_after_result {
        Ok(result) => result,
        Err(mpsc::RecvTimeoutError::Timeout) => first_rx.recv_timeout(HOOK_TIMEOUT).unwrap(),
        Err(mpsc::RecvTimeoutError::Disconnected) => panic!("first prewrite thread disconnected"),
    };
    let second_result = second_rx.recv_timeout(HOOK_TIMEOUT).unwrap();
    first.join().unwrap();
    second.join().unwrap();
    before.release();
    after.release();
    drop(before);
    drop(after);
    env.cluster.stop();

    // Verify both fenced prewrites complete successfully.
    first_result.expect("first prewrite failed");
    second_result.expect("second prewrite failed");
    assert!(
        first_blocked_before,
        "prewrite callback completed before entering the CDC flush"
    );
    assert!(
        first_blocked_after,
        "prewrite callback completed before CDC MultiBatch acceptance"
    );
    assert!(
        second_blocked,
        "second prewrite was not queued behind the fence"
    );
}

#[test]
fn test_cdc_apply_response_fence_one_pc() {
    // Start a subscribed cluster and build a 1PC prewrite request.
    let mut env = TestEnv::new();
    let _feed = env.subscribe();
    let key = i_to_key(10);
    let start_ts = env.client.get_ts();
    let context = env
        .client
        .new_rpc_ctx(env.region_id, &key)
        .expect("missing region context");
    let tikv = env.client.get_kv_client(context.get_peer().get_store_id());
    let mut request = PrewriteRequest::default();
    request.set_context(context);
    request.mut_mutations().push(KvMutation {
        key: key.clone(),
        value: i_to_val(10),
        op: Op::Put,
        ..Default::default()
    });
    request.set_primary_lock(key);
    request.set_start_version(start_ts.into_inner());
    request.set_lock_ttl(3000);
    request.set_try_one_pc(true);

    // Pause the request before the CDC flush and submit it.
    let (before_entered, before) = cfg_notify_all("before_cdc_flush_apply");
    let (result_tx, result_rx) = mpsc::sync_channel(1);
    let worker = thread::spawn(move || result_tx.send(tikv.kv_prewrite(&request)).unwrap());
    before_entered.recv_timeout(HOOK_TIMEOUT).unwrap();

    // Confirm the 1PC callback remains pending at the flush entry.
    let blocked_before = matches!(
        result_rx.recv_timeout(CALLBACK_PENDING_WINDOW),
        Err(mpsc::RecvTimeoutError::Timeout)
    );

    // Advance the request and pause after its CDC batch is accepted.
    let (after_entered, after) = cfg_notify_all("after_cdc_multibatch_enqueue");
    before.release();
    after_entered.recv_timeout(HOOK_TIMEOUT).unwrap();

    // Confirm the callback remains pending until the accepted batch is flushed.
    let blocked_after = matches!(
        result_rx.recv_timeout(CALLBACK_PENDING_WINDOW),
        Err(mpsc::RecvTimeoutError::Timeout)
    );

    // Release the fence and collect the 1PC response.
    after.release();
    let response = result_rx.recv_timeout(HOOK_TIMEOUT).unwrap().unwrap();
    worker.join().unwrap();
    drop(before);
    drop(after);
    env.cluster.stop();

    // Verify the request succeeds through 1PC without falling back to 2PC.
    assert!(blocked_before, "1PC callback passed the CDC flush entry");
    assert!(blocked_after, "1PC callback preceded MultiBatch acceptance");
    assert!(
        !response.has_region_error(),
        "1PC region error: {:?}",
        response
    );
    assert!(
        response.get_errors().is_empty(),
        "1PC key error: {:?}",
        response
    );
    assert!(response.get_one_pc_commit_ts() > 0, "1PC fell back to 2PC");
}

#[test]
fn test_cdc_apply_response_fence_no_subscription() {
    // The pause holds apply's thread. On a shared worker, that is also where
    // the response's task waits, as the callback has just woken it there.
    let _own_threads = own_threads();
    // Start an unsubscribed cluster and pause the terminal CDC flush.
    let mut env = TestEnv::new();
    let key = i_to_key(20);
    let start_ts = env.client.get_ts();
    let (before_entered, before) = cfg_notify_all("before_cdc_flush_apply");
    let (result_tx, result_rx) = mpsc::sync_channel(1);
    let mut client = env.client.clone();

    // Submit a prewrite without registering a CDC event feed.
    let worker = thread::spawn(move || {
        let mutations = put_mutations(key, i_to_val(20));
        result_tx
            .send(client.kv_prewrite(mutations.primary(), None, mutations, start_ts))
            .unwrap();
    });

    before_entered
        .recv_timeout(HOOK_TIMEOUT)
        .expect("terminal apply flush did not reach the observer");
    // Without a subscription the pass must not defer the callback merely
    // because a coprocessor host exists: the callback completes while the
    // terminal flush is still paused.
    let result = result_rx.recv_timeout(HOOK_TIMEOUT);

    // Release the paused flush and stop the cluster.
    before.release();
    worker.join().unwrap();
    drop(before);
    env.cluster.stop();

    // Verify the unfenced prewrite completes successfully.
    result
        .expect("unsubscribed prewrite callback waited for the terminal flush")
        .expect("unsubscribed prewrite failed");
}

#[test]
fn test_cdc_apply_response_fence_failed_prewrite() {
    // Start a subscribed cluster and prepare two prewrites for the same key.
    let mut env = TestEnv::new();
    let _feed = env.subscribe();
    let key = i_to_key(30);
    let first_ts = env.client.get_ts();
    let second_ts = env.client.get_ts();

    // Fence and submit the first successful prewrite.
    let (before_entered, before) = cfg_notify_all("before_cdc_flush_apply");
    let (first_tx, first_rx) = mpsc::sync_channel(1);
    let mut first_client = env.client.clone();
    let first_key = key.clone();
    let first = thread::spawn(move || {
        let mutations = put_mutations(first_key, i_to_val(30));
        first_tx
            .send(first_client.kv_prewrite(mutations.primary(), None, mutations, first_ts))
            .unwrap();
    });
    before_entered.recv_timeout(HOOK_TIMEOUT).unwrap();

    // Confirm the successful prewrite waits for the CDC flush.
    assert!(
        matches!(
            first_rx.recv_timeout(CALLBACK_PENDING_WINDOW),
            Err(mpsc::RecvTimeoutError::Timeout)
        ),
        "successful prewrite was not fenced"
    );

    // Release the fence and leave the first lock in place.
    before.release();
    first_rx.recv_timeout(HOOK_TIMEOUT).unwrap().unwrap();
    first.join().unwrap();
    drop(before);

    // Submit a conflicting prewrite while observing the flush failpoint.
    let (_failed_hook_entered, failed_hook) = cfg_notify_all("before_cdc_flush_apply");
    let (failed_tx, failed_rx) = mpsc::sync_channel(1);
    let mut failed_client = env.client.clone();
    let failed = thread::spawn(move || {
        let mutations = put_mutations(key, i_to_val(31));
        let mut transaction = failed_client.begin_transaction(Some(second_ts));
        let result = failed_client.kv_prewrite_ext(
            mutations.primary(),
            None,
            mutations,
            &mut transaction,
            PrewriteExt::no_resolve_lock(),
        );
        failed_tx.send(result).unwrap();
    });
    // A lock conflict is rejected by the storage layer before raft propose,
    // so the error never participates in an apply pass or its flush.
    let failed_result = failed_rx
        .recv_timeout(HOOK_TIMEOUT)
        .expect("failed prewrite waited for the CDC fence");

    // Release the unused hook and stop the cluster.
    failed_hook.release();
    failed.join().unwrap();
    drop(failed_hook);
    env.cluster.stop();

    // Verify the conflicting prewrite returns the expected lock error.
    match failed_result.expect_err("conflicting prewrite unexpectedly succeeded") {
        ClientError::KeyErrors(errors) => {
            assert_eq!(errors.len(), 1);
            assert!(
                errors[0].has_locked(),
                "unexpected key error: {:?}",
                errors[0]
            );
        }
        error => panic!("expected KeyIsLocked, got {:?}", error),
    }
}

#[test]
fn test_cdc_apply_response_fence_commit() {
    // Start a subscribed cluster and prewrite the transaction to commit.
    let mut env = TestEnv::new();
    let _feed = env.subscribe();
    let key = i_to_key(40);
    let start_ts = env.client.get_ts();
    let commit_ts = env.client.get_ts();

    let mutations = put_mutations(key, i_to_val(40));
    env.client
        .kv_prewrite(mutations.primary(), None, mutations.clone(), start_ts)
        .expect("setup prewrite failed");

    // Pause the terminal CDC flush and submit the commit.
    // Commit is not a prewrite-class command: the selective fence released
    // its callback immediately, while the pass-level policy holds it until
    // the terminal observer flush.
    let (before_entered, before) = cfg_notify_all("before_cdc_flush_apply");
    let (result_tx, result_rx) = mpsc::sync_channel(1);
    let mut client = env.client.clone();
    let worker = thread::spawn(move || {
        result_tx
            .send(client.kv_commit(mutations, start_ts, commit_ts, false))
            .unwrap();
    });

    // Confirm the commit callback waits for the terminal flush.
    before_entered
        .recv_timeout(HOOK_TIMEOUT)
        .expect("commit did not reach the terminal CDC flush");
    assert!(
        matches!(
            result_rx.recv_timeout(CALLBACK_PENDING_WINDOW),
            Err(mpsc::RecvTimeoutError::Timeout)
        ),
        "commit callback completed before the terminal CDC flush"
    );

    // Release the flush and verify the commit completes successfully.
    before.release();
    result_rx
        .recv_timeout(HOOK_TIMEOUT)
        .expect("commit did not complete after the terminal CDC flush")
        .expect("commit failed");
    worker.join().unwrap();
    drop(before);
    env.cluster.stop();
}
