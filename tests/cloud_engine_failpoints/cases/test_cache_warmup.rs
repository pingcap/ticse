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
    sync::{
        Arc, Barrier,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use kvengine::cache_warmup::{WarmupBudget, WarmupMode};
use test_cloud_server::{alloc_node_id, alloc_node_id_vec, must_wait};

use super::FailpointGuard;
#[path = "../../cache_warmup_support/mod.rs"]
mod support;

fn replay_budget() -> WarmupBudget {
    WarmupBudget {
        read_bytes: 16 << 20,
        read_operations: 4096,
        memory_bytes: 16 << 20,
        cache_bytes: 16 << 20,
        bytes_per_second: 64 << 20,
        timeout: Duration::from_secs(2),
    }
}

#[test]
fn test_cache_warmup_startup_timeout_allows_leader_return_during_blocked_read() {
    let (mut cluster, node, region, _) = support::setup(alloc_node_id_vec(3));
    let target = cluster.leader_of_region(region).unwrap();
    let source = cluster.get_other_peer(region).unwrap();
    cluster.transfer_leader(region, source.clone());
    cluster.stop_node(node);

    // Hold the real startup worker in IO, with a shortened five-minute deadline.
    let (entered_tx, entered_rx) = mpsc::channel();
    let release = Arc::new(Barrier::new(2));
    let worker_release = release.clone();
    let guard = FailpointGuard::new()
        .cfg("cache_warmup_startup_timeout", "return(3000)")
        .cfg_callback("cache_warmup_before_read", move || {
            entered_tx.send(()).unwrap();
            worker_release.wait();
        });
    cluster.start_node(node, |_, _| {});
    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let engine = cluster.get_kvengine(node);
    assert!(!engine.cache_warmup_ready());
    cluster
        .get_pd_client_ext()
        .transfer_leader(region, target.clone(), vec![]);
    thread::sleep(Duration::from_millis(100));
    assert_eq!(cluster.leader_of_region(region).unwrap(), source);

    // The current leader still serves writes; timeout releases transfers even
    // though the warmup read has not returned.
    let mut client = cluster.new_client();
    client.put_kv(64..65, support::key, |_| vec![42; 1024]);
    must_wait(
        || engine.cache_warmup_ready(),
        5,
        || "warmup gate did not expire".to_owned(),
    );
    cluster.transfer_leader(region, target);
    assert_eq!(
        client.get_key_version(&support::key(64), u64::MAX).unwrap(),
        Some(vec![42; 1024])
    );
    release.wait();
    drop(guard);
    cluster.stop();
}

#[test]
fn test_cache_warmup_timeout_keeps_slot_until_blocked_read_exits() {
    let (mut cluster, node, _, manifest) = support::setup(vec![alloc_node_id()]);
    let engine = cluster.get_kvengine(node);
    let publications = Arc::new(AtomicUsize::new(0));
    let publication_count = publications.clone();
    let _publication_guard =
        FailpointGuard::new().cfg_callback("cache_warmup_before_publish", move || {
            publication_count.fetch_add(1, Ordering::SeqCst);
        });
    for shutdown in [false, true] {
        let (entered_tx, entered_rx) = mpsc::channel();
        let release = Arc::new(Barrier::new(2));
        let worker_release = release.clone();
        let guard = FailpointGuard::new().cfg_callback("cache_warmup_before_read", move || {
            entered_tx.send(()).unwrap();
            worker_release.wait();
        });
        let mut budget = replay_budget();
        if !shutdown {
            budget.timeout = Duration::from_millis(100);
        }
        let caller = engine.clone();
        let plan = manifest.clone();
        let job = thread::spawn(move || {
            caller
                .replay_cache_warmup(plan, WarmupMode::QuickCache, budget)
                .unwrap()
        });
        entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let started = Instant::now();
        if shutdown {
            // Closing the node must not join the blocked warmup worker.
            cluster.stop_node(node);
            assert!(started.elapsed() < Duration::from_secs(5));
            release.wait();
        }
        let report = job.join().unwrap();
        assert_eq!(report.inserted_items, 0);
        if !shutdown {
            assert!(started.elapsed() < Duration::from_secs(1));
            assert!(report.timed_out && report.worker_running);
            engine
                .replay_cache_warmup(manifest.clone(), WarmupMode::QuickCache, replay_budget())
                .unwrap_err();
            // Only actual worker exit may release admission for another replay.
            release.wait();
        }
        drop(guard);
        if !shutdown {
            must_wait(
                || {
                    engine
                        .replay_cache_warmup(manifest.clone(), WarmupMode::OsOnly, replay_budget())
                        .is_ok()
                },
                5,
                || "warmup worker did not release its slot".to_owned(),
            );
        }
        assert_eq!(publications.load(Ordering::SeqCst), 0);
    }
    cluster.stop();
}
