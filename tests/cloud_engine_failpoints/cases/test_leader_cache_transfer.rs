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

use std::time::{Duration, Instant};

use api_version::ApiV2;
use test_cloud_server::alloc_node_id_vec;

fn key(i: usize) -> Vec<u8> {
    let mut key = ApiV2::get_keyspace_prefix_by_id(42);
    key.extend_from_slice(format!("key{i:06}").as_bytes());
    key
}

#[test]
fn test_leader_cache_transfer_retarget_and_timeout_during_burst() {
    use kvproto::metapb::{Peer, Region};
    use pd_client::PdClient;
    use test_cloud_server::{ServerCluster, ServerClusterBuilder};
    use test_pd_client::PdWrapper;
    use test_raftstore::{new_admin_request, new_transfer_leader_cmd};
    use tikv_util::codec::bytes::encode_bytes;

    let (_certs, tls) = test_cloud_server::util::loopback_tls_config();
    let pd = PdWrapper::new_test(0, &tls, None);
    let mut cluster = ServerClusterBuilder::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.security.ca_path = tls.ca_path.clone();
        cfg.security.cert_path = tls.cert_path.clone();
        cfg.security.key_path = tls.key_path.clone();
        cfg.kvengine.leader_transfer_cache_concurrency = 1;
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    })
    .pd(pd)
    .build_ext();
    let mut client = cluster.new_client();
    client.split_keyspaces(42..50);
    let pd = cluster.get_pd_client();
    let regions: Vec<_> = (42..50)
        .map(|ks| {
            let key = ApiV2::get_keyspace_prefix_by_id(ks);
            cluster.wait_region_replicated(&key, 3);
            pd.get_region(&encode_bytes(&key)).unwrap()
        })
        .collect();
    let r = &regions[0];
    let source = cluster.leader_of_region(r.id).unwrap();
    let targets: Vec<_> = r
        .peers
        .iter()
        .filter(|p| p.id != source.id)
        .cloned()
        .collect();
    fn move_once(cluster: &ServerCluster, region: &Region, from: &Peer, to: &Peer) {
        let mut cmd = new_admin_request(
            region.id,
            region.get_region_epoch(),
            new_transfer_leader_cmd(to.clone()),
        );
        cmd.mut_header().set_peer(from.clone());
        let resp = cluster.send_raft_command(cmd).unwrap();
        assert!(!resp.get_header().has_error(), "{:?}", resp.get_header());
    }
    let peer_on = |r: &Region, store| {
        r.peers
            .iter()
            .find(|p| p.store_id == store)
            .unwrap()
            .clone()
    };
    for region in &regions[1..] {
        cluster.transfer_leader(region.id, peer_on(region, source.store_id));
    }

    // PD repeats the command, then changes targets while the first follower is
    // paused.
    let events = |event| {
        rfstore::store::metrics::LEADER_CACHE_EVENTS
            .with_label_values(&[event])
            .get()
    };
    let preparations = events("started");
    let lock_key = key(1);
    let lock_region = client.get_region_by_key(&lock_key);
    let (entered, guard) = super::cfg_notify_once("leader_cache_before_pull");
    move_once(&cluster, r, &source, &targets[0]);
    let rt = cluster.get_dfs().unwrap();
    let wait_for_pull = |entered: tokio::sync::oneshot::Receiver<_>| {
        rt.get_runtime().block_on(async {
            tokio::time::timeout(Duration::from_secs(3), entered)
                .await
                .unwrap()
                .unwrap()
        })
    };
    let resume = wait_for_pull(entered);
    move_once(&cluster, r, &source, &targets[0]);
    client.put_kv(0..1, key, |_| vec![42]);
    let ts = client.get_ts();
    let (_, errors) = client
        .kv_pessimistic_lock(
            lock_key.clone().into(),
            vec![lock_key.clone().into()],
            ts,
            5000,
            ts,
            None,
        )
        .unwrap();
    assert!(errors.is_empty());
    let (persisted, _) =
        test_cloud_server::util::scan_locks_from_storage(&cluster, &lock_region, None, None, 1);
    assert!(persisted.is_empty());
    assert_eq!(cluster.leader_of_region(r.id).unwrap(), source);
    move_once(&cluster, r, &source, &targets[1]);
    assert!(cluster.wait_leader(r.id, targets[1].clone(), Duration::from_secs(3)));
    let _ = resume.send(());
    drop(guard);
    // The new target applied the lock fence. Neither the duplicate command nor
    // the fence acknowledgement started another preparation.
    client.must_locked_with_properties(&lock_key, &lock_key, ts, txn_types::LockType::Pessimistic);
    assert_eq!(events("started") - preparations, 2);
    assert_eq!(
        client.get_key_version(&key(0), u64::MAX).unwrap(),
        Some(vec![42])
    );

    // Hold one live preparation on a Store with one permit. A burst from that
    // Store must finish on a single command per Region, including the timed-out
    // one.
    cluster.transfer_leader(r.id, source.clone());
    let (entered, burst_guard) = super::cfg_notify_once("leader_cache_before_pull");
    let busy_before = events("source_busy");
    let timeouts_before = events("timeout");
    let started = Instant::now();
    move_once(&cluster, r, &source, &targets[0]);
    let resume = wait_for_pull(entered);
    for region in &regions[1..] {
        move_once(
            &cluster,
            region,
            &peer_on(region, source.store_id),
            &peer_on(region, targets[0].store_id),
        );
    }
    for region in &regions {
        assert!(cluster.wait_leader(
            region.id,
            peer_on(region, targets[0].store_id),
            Duration::from_secs(3)
        ));
    }
    let elapsed = started.elapsed();
    assert!(elapsed >= kvengine::cache_transfer::TIMEOUT);
    let skipped = events("source_busy") - busy_before;
    assert!(skipped > 0);
    assert_eq!(events("timeout") - timeouts_before, 1);
    let _ = resume.send(());
    println!(
        "{} leader transfers completed in {:?} with one blocked pull and {skipped} source-busy fallbacks",
        regions.len(),
        elapsed
    );
    drop(burst_guard);

    // Lose the target during its pull. The quorum must accept a single prewrite
    // after timeout, and a restart with warming disabled must allow the same move.
    let target = &targets[1];
    let node = cluster.get_server_node_id(target.store_id).unwrap();
    let mut writer = cluster.new_client();
    let ctx = writer.new_rpc_ctx(r.id, &key(2)).unwrap();
    assert_eq!(ctx.get_peer(), &targets[0]);
    let timeouts = events("timeout");
    let (entered, guard) = super::cfg_notify_once("leader_cache_before_pull");
    move_once(&cluster, r, &targets[0], target);
    let resume = wait_for_pull(entered);
    std::thread::scope(|scope| {
        scope.spawn(move || {
            assert!(test_cloud_server::try_wait(
                || events("timeout") > timeouts,
                3
            ));
            let resp = super::prewrite_once(&mut writer, key(2));
            assert!(
                !resp.has_region_error() && resp.errors.is_empty(),
                "{:?}",
                resp
            );
            drop(resume);
        });
        cluster.stop_node_force(node, true);
    });
    drop(guard);
    cluster.start_node(node, |_, cfg| {
        cfg.kvengine.leader_transfer_cache_concurrency = 0
    });
    cluster.transfer_leader(r.id, target.clone());
    cluster.transfer_leader(r.id, targets[0].clone());

    // Lose the source while its successor is preparing. The two surviving
    // voters must elect a leader and serve a committed value with the pull paused.
    let (entered, _guard) = super::cfg_notify_once("leader_cache_before_pull");
    let failed = &targets[0];
    move_once(&cluster, r, failed, &source);
    let resume = wait_for_pull(entered);
    let node = cluster.get_server_node_id(failed.store_id).unwrap();
    cluster.stop_node_force(node, true);
    test_cloud_server::must_wait(
        || {
            cluster
                .leader_of_region(r.id)
                .is_some_and(|p| p.store_id != failed.store_id)
        },
        15,
        || "waiting for a surviving voter to become leader".to_owned(),
    );
    assert_eq!(
        client.get_key_version(&key(0), u64::MAX).unwrap(),
        Some(vec![42])
    );
    let _ = resume.send(());
}
