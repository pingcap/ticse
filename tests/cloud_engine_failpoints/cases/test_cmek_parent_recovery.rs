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
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use api_version::ApiV2;
use cloud_encryption::{KeyspaceEncryptionConfig, KmsRequestMode};
use kvproto::{
    metapb::{Peer, Region},
    raft_serverpb::RaftMessage,
};
use pd_client::PdClient;
use test_rfstore::{Cluster, NodeCluster, Simulator, must_get_equal, new_node_cluster};
use tikv_util::HandyRwLock;
use txn_types::Key;

use super::{FailpointGuard, new_security_config};

fn key(keyspace_id: u32, suffix: &[u8]) -> Vec<u8> {
    let mut key = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    key.extend_from_slice(suffix);
    key
}

fn wait_until(context: &str, mut ready: impl FnMut() -> bool) {
    for _ in 0..1000 {
        if ready() {
            return;
        }
        thread::sleep(Duration::from_millis(20));
    }
    panic!("timed out waiting for {}", context);
}

fn new_cmek_cluster(count: usize) -> Cluster<NodeCluster> {
    let mut cluster = new_node_cluster(0, count);
    cluster.cfg.security = new_security_config();
    cluster.cfg.raft_store.apply_batch_system.pool_size = 1;
    cluster.cfg.raft_store.maintenance_tick_interval =
        tikv_util::config::ReadableDuration::millis(100);
    cluster.pd_client.disable_default_operator();
    for (keyspace_id, cmek_id) in [(1, "cmek-6702-disabled"), (2, "cmek-6702-healthy")] {
        cluster
            .pd_client
            .set_keyspace_encryption(
                keyspace_id,
                KeyspaceEncryptionConfig {
                    enabled: true,
                    vendor: Some("test".to_owned()),
                    cmek_id: Some(cmek_id.to_owned()),
                    ..Default::default()
                },
            )
            .unwrap();
    }
    cluster.run();

    // Give each tenant its own encrypted Region and finish the initial flush.
    for keyspace_id in 1..=3 {
        let boundary = key(keyspace_id, b"");
        let region = cluster.get_region(Key::from_raw(&boundary).as_encoded());
        cluster.must_split(&region, Key::from_raw(&boundary).as_encoded());
    }
    wait_until("tenant initial flushes on all replicas", || {
        (1..=count as u64).all(|store_id| {
            (1..=2).all(|keyspace_id| {
                let region = cluster.get_region(&key(keyspace_id, b"a"));
                cluster
                    .get_engine(store_id)
                    .get_shard(region.id)
                    .is_some_and(|shard| shard.get_initial_flushed())
            })
        })
    });
    cluster
}

fn peer_on_store(region: &Region, store: u64) -> Peer {
    region
        .peers
        .iter()
        .find(|p| p.store_id == store)
        .unwrap()
        .clone()
}

fn assert_healthy_keyspace(cluster: &mut Cluster<NodeCluster>) {
    let start = Instant::now();
    let k = key(2, b"isolation");
    wait_until("healthy keyspace write", || {
        match cluster.put(&k, b"healthy") {
            Ok(()) => true,
            Err(error) => {
                assert!(error.has_server_is_busy(), "{:?}", error);
                false
            }
        }
    });
    assert_eq!(cluster.must_get(&k).unwrap(), b"healthy");
    assert!(start.elapsed() < Duration::from_secs(1));
}

fn flush_region(cluster: &Cluster<NodeCluster>, store: u64, region: &Region) {
    let mut builder = rfstore::store::CustomBuilder::new();
    builder.set_switch_mem_table(0);
    let mut request = test_rfstore::new_write_request(
        region.id,
        region.get_region_epoch().clone(),
        builder.build(),
    );
    request.mut_header().set_peer(peer_on_store(region, store));
    let response = cluster
        .call_command_on_node(store, request, Duration::from_secs(3))
        .unwrap();
    assert!(!response.get_header().has_error(), "{:?}", response);
}

fn init_failpoints() -> FailpointGuard {
    test_util::init_log_for_test();
    FailpointGuard::new()
        .cfg("test_cmek_disabled_key", "off")
        .cfg("test_cmek_decrypt_delay_ms", "off")
        .cfg("test_cmek_decrypt_started", "off")
        .cfg("parent_recovery_after_snapshot", "off")
        .cfg("kvengine_flush_normal", "off")
        .cfg("kvengine_flush_initial", "off")
}

#[rstest::rstest]
#[case::regular(false)]
#[case::split_parent(true)]
fn test_cmek_recovery_isolates_disabled_keyspace(#[case] split: bool) {
    let _failpoints = init_failpoints();
    let mut cluster = new_cmek_cluster(1);
    let left = key(1, b"a");
    let right = key(1, b"z");
    let parent = cluster.get_region(&left);
    fail::cfg("kvengine_flush_normal", "return").unwrap();
    fail::cfg("kvengine_flush_initial", "return").unwrap();
    cluster.must_put(&left, b"left");
    cluster.must_put(&right, b"right");
    cluster.must_put(&key(2, b"ack"), b"healthy-ack");
    if split {
        cluster.must_split(&parent, Key::from_raw(&key(1, b"m")).as_encoded());
    }
    let regions = if split {
        vec![cluster.get_region(&left), cluster.get_region(&right)]
    } else {
        vec![parent.clone()]
    };
    let raft = cluster.get_raft_engine(1);
    let target = rfstore::store::load_peer_raft_state(
        &raft,
        regions[0].peers[0].id,
        regions[0].get_region_epoch().version,
    )
    .unwrap()
    .get_last_preprocessed_index();
    for region in &regions {
        let meta = rfstore::store::load_engine_meta(&raft, 1, region.peers[0].id).unwrap();
        assert_eq!(meta.parent.is_some(), split);
        assert!(meta.all_files().is_empty());
    }
    cluster.stop_node(1);
    let (entered_tx, entered_rx) = mpsc::channel();
    fail::cfg_callback("test_cmek_decrypt_started", move || {
        let _ = entered_tx.send(Instant::now());
    })
    .unwrap();
    fail::cfg(
        "test_cmek_decrypt_delay_ms",
        "return(cmek-6702-disabled,6000)",
    )
    .unwrap();
    fail::cfg("test_cmek_disabled_key", "return(cmek-6702-disabled)").unwrap();

    // Repeated cold startup must retain the acknowledged logs while another
    // tenant serves requests before the first slow KMS attempt completes.
    for attempt in 0..if split { 2 } else { 1 } {
        let start = Instant::now();
        cluster.run_node(1).unwrap();
        assert!(
            start.elapsed() < Duration::from_secs(if split { 10 } else { 3 }),
            "startup took {:?}",
            start.elapsed(),
        );
        let kms_started =
            (attempt == 0).then(|| entered_rx.recv_timeout(Duration::from_secs(3)).unwrap());
        let engine = cluster.get_engine(1);
        for region in &regions {
            let shard = engine.get_shard(region.id).unwrap();
            assert!(matches!(
                shard.try_new_snap_access_with_mode(KmsRequestMode::Background),
                Err(kvengine::Error::EncryptionKeyUnavailable(_))
            ));
            if split {
                assert!(!shard.get_initial_flushed());
            } else {
                assert!(shard.get_write_sequence() < target);
            }
        }
        assert_healthy_keyspace(&mut cluster);
        if let Some(kms_started) = kms_started {
            assert!(kms_started.elapsed() < Duration::from_secs(6));
        }
        if split {
            assert!(cluster.get_raft_engine(1).has_dependents(parent.id));
        }
        if split && attempt == 0 {
            // The next restart tests an already disabled key. The first restart
            // above independently proves service during the slow first request.
            fail::remove("test_cmek_decrypt_delay_ms");
            cluster.stop_node(1);
        }
    }

    // Resolving the key cannot open a child before complete parent replay.
    if split {
        fail::cfg("parent_recovery_after_snapshot", "return").unwrap();
    }
    fail::remove("test_cmek_disabled_key");
    fail::remove("test_cmek_decrypt_delay_ms");
    let engine = cluster.get_engine(1);
    wait_until("tenant key ready", || {
        engine
            .get_shard(regions[0].id)
            .unwrap()
            .get_encryption_state()
            .resolve_ready_key()
            .is_ok()
    });
    if split {
        for region in &regions {
            let shard = engine.get_shard(region.id).unwrap();
            assert!(matches!(
                shard.try_new_snap_access(),
                Err(kvengine::Error::EncryptionKeyUnavailable(_))
            ));
            assert!(!shard.get_initial_flushed());
        }
        assert_healthy_keyspace(&mut cluster);
        fail::remove("parent_recovery_after_snapshot");
    }
    fail::remove("kvengine_flush_normal");
    fail::remove("kvengine_flush_initial");
    wait_until("complete tenant recovery", || {
        regions.iter().all(|region| {
            let shard = engine.get_shard(region.id).unwrap();
            shard
                .try_new_snap_access_with_mode(KmsRequestMode::Background)
                .is_ok()
                && (if split {
                    shard.get_initial_flushed()
                } else {
                    shard.get_write_sequence() >= target
                })
        })
    });
    assert_eq!(cluster.must_get(&left).unwrap(), b"left");
    assert_eq!(cluster.must_get(&right).unwrap(), b"right");
    cluster.must_put(&left, b"after-recovery");
    for region in &regions {
        flush_region(&cluster, 1, region);
    }
    wait_until("durable recovered SSTs", || {
        regions.iter().all(|region| {
            rfstore::store::load_engine_meta(&cluster.get_raft_engine(1), 1, region.peers[0].id)
                .is_some_and(|meta| meta.parent.is_none() && !meta.all_files().is_empty())
        })
    });

    // A second restart must use the persisted recovery result.
    cluster.stop_node(1);
    cluster.run_node(1).unwrap();
    let engine = cluster.get_engine(1);
    // Resolve cold keys without reading blocks. Raft reads must still wait for
    // their applied-index fence before observing the replayed writes.
    for region in &regions {
        engine
            .get_shard(region.id)
            .unwrap()
            .try_new_snap_access()
            .unwrap();
    }
    assert_eq!(cluster.must_get(&left).unwrap(), b"after-recovery");
    assert_eq!(cluster.must_get(&right).unwrap(), b"right");
    let healthy = cluster.get_region(&key(2, b"ack"));
    engine
        .get_shard(healthy.id)
        .unwrap()
        .try_new_snap_access()
        .unwrap();
    assert_eq!(cluster.must_get(&key(2, b"ack")).unwrap(), b"healthy-ack");
    assert_healthy_keyspace(&mut cluster);
}

struct ParentRecoveryCluster {
    cluster: Cluster<NodeCluster>,
    parent: Region,
    children: [Region; 2],
    left_key: Vec<u8>,
    right_key: Vec<u8>,
}

fn new_parent_recovery_cluster() -> ParentRecoveryCluster {
    let mut cluster = new_cmek_cluster(3);
    let left_key = key(1, b"a");
    let right_key = key(1, b"z");
    let parent = cluster.get_region(&left_key);
    let leader = peer_on_store(&parent, 2);
    cluster.must_transfer_leader(parent.id, leader);

    // All replicas need the parent logs until split initial flush is durable.
    fail::cfg("kvengine_flush_normal", "return").unwrap();
    fail::cfg("kvengine_flush_initial", "return").unwrap();
    cluster.must_put(&left_key, b"left-before-split");
    cluster.must_put(&right_key, b"right-before-split");
    cluster.must_split(&parent, Key::from_raw(&key(1, b"m")).as_encoded());
    let children = [
        cluster.get_region(&left_key),
        cluster.get_region(&right_key),
    ];
    wait_until("follower split apply", || {
        children.iter().all(|child| {
            cluster
                .get_engine(1)
                .get_shard(child.id)
                .is_some_and(|shard| shard.ver == child.get_region_epoch().version)
        })
    });

    // Only the restarted follower loses cached keys. The leader keeps its ready
    // key.
    cluster.stop_node(1);
    fail::cfg("test_cmek_disabled_key", "return(cmek-6702-disabled)").unwrap();
    cluster.run_node(1).unwrap();
    ParentRecoveryCluster {
        cluster,
        parent,
        children,
        left_key,
        right_key,
    }
}

fn finish_leader_initial_flush(cluster: &Cluster<NodeCluster>, children: &[Region]) {
    fail::remove("kvengine_flush_normal");
    fail::remove("kvengine_flush_initial");
    wait_until("leader initial flush metadata", || {
        let raft = cluster.get_raft_engine(2);
        children.iter().all(|child| {
            let peer_id = peer_on_store(child, 2).id;
            rfstore::store::load_engine_meta(&raft, 2, peer_id)
                .is_some_and(|meta| meta.parent.is_none())
        })
    });
}

fn destroy_follower(cluster: &mut Cluster<NodeCluster>, region: &Region) {
    let mut msg = RaftMessage::default();
    msg.set_region_id(region.id);
    msg.set_from_peer(peer_on_store(region, 2));
    msg.set_to_peer(peer_on_store(region, 1));
    msg.set_region_epoch(region.get_region_epoch().clone());
    msg.mut_region_epoch().conf_ver += 1;
    msg.set_is_tombstone(true);
    cluster.sim.wl().send_raft_msg(msg).unwrap();
    wait_until("follower removal", || {
        cluster.get_engine(1).get_shard(region.id).is_none()
    });
}

#[rstest::rstest]
#[case::recover(false)]
#[case::destroy(true)]
fn test_cmek_parent_logs_released_after_inheritance_or_destroy(#[case] destroy: bool) {
    let _failpoints = init_failpoints();
    let ParentRecoveryCluster {
        mut cluster,
        parent,
        children,
        left_key,
        right_key,
    } = new_parent_recovery_cluster();
    finish_leader_initial_flush(&cluster, &children);
    let engine = cluster.get_engine(1);
    let raft = cluster.get_raft_engine(1);

    // A healthy leader's initial flush must not free a recovering follower's logs.
    for _ in 0..5 {
        assert!(raft.has_dependents(parent.id));
        assert!(children.iter().all(|child| {
            engine
                .get_shard(child.id)
                .unwrap()
                .try_new_snap_access()
                .is_err()
        }));
        assert_healthy_keyspace(&mut cluster);
        thread::sleep(Duration::from_millis(100));
    }
    if destroy {
        let mut children_to_remove = children.to_vec();
        children_to_remove.sort_by_key(|child| child.id == parent.id);
        for child in &children_to_remove {
            destroy_follower(&mut cluster, child);
        }
        assert!(
            children
                .iter()
                .all(|child| engine.get_shard(child.id).is_none())
        );
    } else {
        fail::remove("test_cmek_disabled_key");
        wait_until("follower inheritance and initial flush", || {
            children.iter().all(|child| {
                let shard = engine.get_shard(child.id).unwrap();
                shard.try_new_snap_access().is_ok() && shard.get_initial_flushed()
            })
        });
        must_get_equal(&engine, children[0].id, &left_key, b"left-before-split");
        must_get_equal(&engine, children[1].id, &right_key, b"right-before-split");
    }
    wait_until("obsolete parent dependencies released", || {
        !raft.has_dependents(parent.id)
    });
    assert_healthy_keyspace(&mut cluster);
}
