// Copyright 2026 PingCAP, Inc.

use std::time::{Duration, Instant};

use keys::{raw_end_key, raw_start_key};
use kvproto::metapb::Region;
use pd_client::PdClient;
use rfstore::{
    RaftStoreRouter,
    store::{Callback, CasualMessage, load_engine_meta, rlog::CustomBuilder},
};
use test_raftstore::{new_request, sleep_ms};
use test_rfstore::{
    Cluster, NodeCluster, Simulator, must_get_equal, must_get_none, new_node_cluster,
};
use tikv_util::HandyRwLock;

use super::{FailpointGuard, cfg_notify_once};

fn switch_memtable(cluster: &mut Cluster<NodeCluster>, region: &Region) {
    let leader = cluster.leader_of_region(region.get_id()).unwrap();
    let mut request = new_request(
        region.get_id(),
        region.get_region_epoch().clone(),
        vec![],
        false,
    );
    request.mut_header().set_peer(leader);
    let mut builder = CustomBuilder::new();
    builder.set_switch_mem_table(1);
    request.set_custom_request(builder.build());
    let response = cluster
        .call_command(request, Duration::from_secs(5))
        .unwrap();
    assert!(!response.get_header().has_error(), "{:?}", response);
}

fn wait_obligation_count(cluster: &Cluster<NodeCluster>, store_id: u64, expected: usize) {
    let start = Instant::now();
    loop {
        let snapshot = cluster
            .get_engine(store_id)
            .normal_flush_obligation_snapshot();
        if snapshot.generations == expected {
            return;
        }
        assert!(
            start.elapsed() < Duration::from_secs(15),
            "normal-flush obligations did not reach {}: {:?}",
            expected,
            snapshot,
        );
        sleep_ms(10);
    }
}

#[test]
fn test_normal_flush_obligation_rebuilds_across_restart() {
    let mut cluster = new_node_cluster(0, 1);
    cluster.run();
    let flush_failure = FailpointGuard::new().cfg("kvengine_flush_normal", "return");

    cluster.must_put(b"restart-obligation", &vec![b'x'; 4096]);
    let region = cluster.pd_client.get_region(b"restart-obligation").unwrap();
    let region_id = region.get_id();
    switch_memtable(&mut cluster, &region);
    wait_obligation_count(&cluster, 1, 1);
    let before = cluster.get_engine(1).normal_flush_obligation_snapshot();
    assert_eq!(before.known_generations, 1, "{:?}", before);

    cluster.stop_node(1);
    cluster.run_node(1).unwrap();
    wait_obligation_count(&cluster, 1, 1);
    let after = cluster.get_engine(1).normal_flush_obligation_snapshot();
    assert_eq!(after.known_generations, 1, "{:?}", after);
    assert_ne!(
        before.entries[0].incarnation, after.entries[0].incarnation,
        "restart must rebuild under a fresh process-local incarnation"
    );
    must_get_equal(
        &cluster.get_engine(1),
        region_id,
        b"restart-obligation",
        &vec![b'x'; 4096],
    );
    drop(flush_failure);
    wait_obligation_count(&cluster, 1, 0);
}

#[test]
fn test_restore_shard_fences_stale_normal_flush_completion() {
    let mut cluster = new_node_cluster(0, 1);
    cluster.run();
    let pd = cluster.pd_client.clone();

    cluster.must_put(b"baseline", b"kept");
    let region = pd.get_region(b"baseline").unwrap();
    let leader = cluster.leader_of_region(region.get_id()).unwrap();
    let previous_data_sequence = load_engine_meta(
        &cluster.get_raft_engine(1),
        leader.get_store_id(),
        leader.get_id(),
    )
    .unwrap()
    .data_sequence;
    switch_memtable(&mut cluster, &region);
    wait_obligation_count(&cluster, 1, 0);
    let started = Instant::now();
    let baseline = loop {
        let metadata = load_engine_meta(
            &cluster.get_raft_engine(1),
            leader.get_store_id(),
            leader.get_id(),
        )
        .unwrap();
        if metadata.data_sequence > previous_data_sequence {
            let change_set = metadata.to_change_set();
            if !change_set.get_snapshot().get_l0_creates().is_empty() {
                break change_set;
            }
        }
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "normal flush metadata did not cross its durable data sequence"
        );
        sleep_ms(10);
    };

    let (flush_started, pause_guard) = cfg_notify_once("kvengine_flush_normal");
    cluster.must_put(b"removed-by-restore", b"stale");
    let region = pd.get_region(b"removed-by-restore").unwrap();
    switch_memtable(&mut cluster, &region);
    let resume_stale_flush = flush_started.blocking_recv().unwrap();
    wait_obligation_count(&cluster, 1, 1);

    let mut restore = baseline;
    let snapshot = restore.take_snapshot();
    restore.set_restore_shard(snapshot);
    let restore_shard = restore.mut_restore_shard();
    restore_shard.set_outer_start(raw_start_key(&region));
    restore_shard.set_outer_end(raw_end_key(&region));
    restore_shard.mut_schema_meta().set_restore_version(1);
    let (sender, receiver) = std::sync::mpsc::channel();
    let callback = Callback::write(Box::new(move |response| {
        sender.send(response.response).unwrap();
    }));
    cluster
        .sim
        .rl()
        .get_router(leader.get_store_id())
        .unwrap()
        .send_casual_msg(
            region.get_id(),
            CasualMessage::RestoreShard {
                cs: restore,
                expected_conf_ver: Some(region.get_region_epoch().get_conf_ver()),
                callback,
            },
        );
    let response = receiver.recv_timeout(Duration::from_secs(15)).unwrap();
    assert!(!response.get_header().has_error(), "{:?}", response);
    wait_obligation_count(&cluster, 1, 0);

    // Hold a generation on the replacement incarnation while the old flush
    // completion arrives. The stale token must not release the new debt.
    drop(pause_guard);
    let retry_guard = FailpointGuard::new().cfg("kvengine_flush_normal", "return");
    cluster.must_put(b"replacement-generation", b"new");
    let restored_region = pd.get_region(b"replacement-generation").unwrap();
    switch_memtable(&mut cluster, &restored_region);
    wait_obligation_count(&cluster, 1, 1);
    let replacement = cluster.get_engine(1).normal_flush_obligation_snapshot();
    let replacement_incarnation = replacement.entries[0].incarnation;

    let (stale_result, stale_result_guard) = cfg_notify_once("kvengine_flush_discard_stale_result");
    resume_stale_flush.send(()).unwrap();
    let resume_stale_result = stale_result.blocking_recv().unwrap();
    resume_stale_result.send(()).unwrap();
    drop(stale_result_guard);
    let after_stale = cluster.get_engine(1).normal_flush_obligation_snapshot();
    assert_eq!(after_stale.generations, 1, "{:?}", after_stale);
    assert_eq!(
        after_stale.entries[0].incarnation, replacement_incarnation,
        "stale completion changed replacement obligation"
    );

    drop(retry_guard);
    wait_obligation_count(&cluster, 1, 0);
    must_get_equal(
        &cluster.get_engine(1),
        restored_region.get_id(),
        b"baseline",
        b"kept",
    );
    must_get_none(
        &cluster.get_engine(1),
        restored_region.get_id(),
        b"removed-by-restore",
    );
    must_get_equal(
        &cluster.get_engine(1),
        restored_region.get_id(),
        b"replacement-generation",
        b"new",
    );
}
