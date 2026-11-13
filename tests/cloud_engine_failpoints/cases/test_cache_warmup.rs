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
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use test_cloud_server::{alloc_node_id_vec, must_wait};

use super::FailpointGuard;
#[path = "../../cache_warmup_support/mod.rs"]
mod support;

#[test]
fn test_cache_warmup_startup_timeout_allows_leader_return_during_blocked_read() {
    let (mut cluster, node, region, _) = support::setup(alloc_node_id_vec(3), 1);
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
    // Shutdown also proceeds without joining the blocked startup worker.
    let stopped = Instant::now();
    cluster.stop_node(node);
    assert!(stopped.elapsed() < Duration::from_secs(5));
    release.wait();
    drop(guard);
    cluster.stop();
}

#[test]
fn test_cache_warmup_other_worker_progresses_during_blocked_read() {
    let (mut cluster, node, _, manifest) = support::setup(alloc_node_id_vec(1), 2);
    assert!(manifest.capture.selected_filters > 1);
    cluster.stop_node(node);
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let release_rx = std::sync::Mutex::new(release_rx);
    let blocked = AtomicBool::new(false);
    let guard = FailpointGuard::new().cfg_callback("cache_warmup_before_read", move || {
        if !blocked.swap(true, Ordering::SeqCst) {
            entered_tx.send(()).unwrap();
            release_rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .unwrap();
        }
    });
    cluster.start_node(node, |_, _| {});
    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let engine = cluster.get_kvengine(node);
    // Inspect the cache without issuing foreground reads that could fill it.
    must_wait(
        || engine.capture_cache_warmup().capture.selected_blocks > 0,
        5,
        || "other SSTs did not warm while one worker was blocked".to_owned(),
    );
    release_tx.send(()).unwrap();
    drop(guard);
    cluster.stop();
}
