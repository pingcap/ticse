// Copyright 2026 PingCAP, Inc.

use std::{
    sync::{Arc, Mutex, mpsc},
    thread,
    time::Duration,
};

use raft::StateRole;
use raftstore::coprocessor::{
    BoxRoleObserver, Coprocessor, CoprocessorHost, ObserverContext, RoleChange, RoleObserver,
};
use test_pd_client::PdClientExt;
use test_raftstore::{new_peer, new_region_leader_cmd, new_status_request};
use test_rfstore::*;
use tikv_util::{HandyRwLock, config::ReadableDuration, debug};

enum FailureType<'a> {
    Partition(&'a [u64], &'a [u64]),
    Reboot(&'a [u64]),
}

#[derive(Clone)]
struct PreCandidateNotifier {
    node_id: u64,
    notifier: Arc<Mutex<mpsc::Sender<u64>>>,
}

impl Coprocessor for PreCandidateNotifier {}

impl RoleObserver for PreCandidateNotifier {
    fn on_role_change(&self, _: &mut ObserverContext<'_>, rc: &RoleChange) {
        if rc.state == StateRole::PreCandidate {
            let _ = self.notifier.lock().unwrap().send(self.node_id);
        }
    }
}

/// Register an in-process observer on each node that signals when a peer
/// enters `StateRole::PreCandidate` (the first step of a PreVote round). This
/// is deterministic on slow CI because the observer fires synchronously inside
/// the raft tick handler — no transport, no queue, no race. The channel
/// returns the node_id of the peer that transitioned so callers can filter by
/// partition. Must be installed before `cluster.run()` because coprocessor
/// hosts are created during `run_node`.
fn attach_prevote_notifier<T: Simulator>(cluster: &mut Cluster<T>) -> mpsc::Receiver<u64> {
    let (tx, rx) = mpsc::channel();
    let tx = Arc::new(Mutex::new(tx));
    cluster.sim.wl().post_create_coprocessor_host(Box::new(
        move |node_id, host: &mut CoprocessorHost| {
            let notifier = PreCandidateNotifier {
                node_id,
                notifier: tx.clone(),
            };
            host.registry
                .register_role_observer(1, BoxRoleObserver::new(notifier));
        },
    ));
    rx
}

/// Wait for a PreCandidate signal from any peer in `expected` within `timeout`.
/// Signals from peers outside `expected` are ignored. Returns `true` if a
/// matching signal arrived, `false` if the timeout elapsed.
fn wait_for_prevote(rx: &mpsc::Receiver<u64>, expected: &[u64], timeout: Duration) -> bool {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        let remaining = match deadline.checked_duration_since(std::time::Instant::now()) {
            Some(d) => d,
            None => return false,
        };
        match rx.recv_timeout(remaining) {
            Ok(node_id) if expected.contains(&node_id) => return true,
            Ok(_) => continue,
            Err(_) => return false,
        }
    }
}

// Validate that prevote is used in elections after partition or reboot of some
// nodes.
fn test_prevote<T: Simulator>(
    cluster: &mut Cluster<T>,
    failure_type: FailureType<'_>,
    leader_after_failure_id: impl Into<Option<u64>>,
    detect_during_failure: impl Into<Option<(&'static [u64], bool)>>,
    detect_during_recovery: impl Into<Option<(&'static [u64], bool)>>,
) {
    cluster.cfg.raft_store.prevote = true;
    // Disable hibernate so partitioned peers keep ticking and reach the
    // election timeout that triggers PreCandidate. Without this, rfstore's
    // default hibernate-after-idle behavior can stop the raft tick on
    // partitioned peers before they detect the lost leader.
    cluster.cfg.raft_store.hibernate_regions = false;
    // To stable the test, we use a large election timeout to make
    // leader's readiness get handle within an election timeout
    configure_for_lease_read(cluster, Some(20), Some(10));

    let leader_id = 1;
    let detect_during_failure = detect_during_failure.into();
    let detect_during_recovery = detect_during_recovery.into();

    // Install the PreCandidate observer before run_node so every store sees it.
    let rx = attach_prevote_notifier(cluster);

    cluster.run();
    cluster.pd_client.disable_default_operator();

    cluster.must_transfer_leader(1, new_peer(leader_id, 1));
    cluster.must_put(b"k1", b"v1");

    // Drain any signals from setup (initial election, leader transfer).
    while rx.try_recv().is_ok() {}

    match failure_type {
        FailureType::Partition(majority, minority) => {
            cluster.partition(majority.to_vec(), minority.to_vec());
        }
        FailureType::Reboot(peers) => {
            peers.iter().for_each(|&peer| cluster.stop_node(peer));
        }
    };

    if let Some((expected_peers, should_detect)) = detect_during_failure {
        // For positive cases we need a generous budget because rfstore election
        // can take a long time on slow CI. For negative cases we only need long
        // enough to be confident no signal will arrive.
        let timeout = if should_detect {
            Duration::from_secs(120)
        } else {
            Duration::from_secs(5)
        };
        let received = wait_for_prevote(&rx, expected_peers, timeout);
        debug!("Done with failure prevote notifier, got {:?}", received);
        assert_eq!(
            received, should_detect,
            "Expected PreCandidate from {:?} during failure: {}, got {}",
            expected_peers, should_detect, received,
        );
    }

    // Let the cluster recover.
    match failure_type {
        FailureType::Partition(..) => {
            cluster.clear_send_filters();
        }
        FailureType::Reboot(peers) => {
            cluster.clear_send_filters();
            peers.iter().for_each(|&peer| {
                cluster.run_node(peer).unwrap();
            });
        }
    };

    // Drain any post-recovery initial signals (recovering nodes re-enter
    // PreCandidate on rejoin) so the recovery assertion only observes the
    // window after the explicit leader transfer.
    while rx.try_recv().is_ok() {}

    if let Some(leader_id) = leader_after_failure_id.into() {
        cluster.must_transfer_leader(1, new_peer(leader_id, 1));
    };

    if let Some((expected_peers, should_detect)) = detect_during_recovery {
        let timeout = if should_detect {
            Duration::from_secs(120)
        } else {
            Duration::from_secs(5)
        };
        let received = wait_for_prevote(&rx, expected_peers, timeout);
        debug!("Done with recovery prevote notifier, got {:?}", received);
        assert_eq!(
            received, should_detect,
            "Expected PreCandidate from {:?} during recovery: {}, got {}",
            expected_peers, should_detect, received,
        );
    };

    cluster.must_put(b"k3", b"v3");
    assert_eq!(cluster.must_get(b"k1"), Some(b"v1".to_vec()));
}

#[test]
fn test_prevote_partition_leader_in_majority_detect_in_majority() {
    let mut cluster = new_node_cluster(0, 5);
    // The leader (peer 1) is in the majority; it stays leader and does NOT
    // enter PreCandidate. Listen only on peer 1 to avoid false positives from
    // the cut-off minority.
    test_prevote(
        &mut cluster,
        FailureType::Partition(&[1, 2, 3], &[4, 5]),
        None,
        (&[1u64][..], false),
        (&[1u64][..], false),
    );
}

#[test]
fn test_prevote_partition_leader_in_majority_detect_in_minority() {
    let mut cluster = new_node_cluster(0, 5);
    // The minority [4, 5] is cut off; one of them enters PreCandidate.
    test_prevote(
        &mut cluster,
        FailureType::Partition(&[1, 2, 3], &[4, 5]),
        None,
        (&[4u64, 5][..], true),
        None,
    );
}

#[test]
fn test_prevote_partition_leader_in_minority_detect_in_majority() {
    let mut cluster = new_node_cluster(0, 5);
    // The majority [3, 4, 5] elects a new leader via PreVote.
    test_prevote(
        &mut cluster,
        FailureType::Partition(&[1, 2], &[3, 4, 5]),
        None,
        (&[3u64, 4, 5][..], true),
        None,
    );
}

#[test]
fn test_prevote_partition_leader_in_minority_detect_in_minority() {
    let mut cluster = new_node_cluster(0, 5);
    // Overlapping partition: the leader's side [1, 2, 3] retains majority;
    // peers 4 and 5 are isolated from the leader and campaign.
    test_prevote(
        &mut cluster,
        FailureType::Partition(&[1, 2, 3], &[3, 4, 5]),
        None,
        (&[4u64, 5][..], true),
        None,
    );
}

#[test]
fn test_prevote_reboot_majority_followers() {
    let mut cluster = new_node_cluster(0, 5);
    // After rebooting [3, 4, 5], the surviving peers [1, 2] lose quorum and
    // attempt PreVote.
    test_prevote(
        &mut cluster,
        FailureType::Reboot(&[3, 4, 5]),
        1,
        (&[1u64, 2][..], true),
        None,
    );
}

#[test]
fn test_prevote_reboot_minority_followers() {
    let mut cluster = new_node_cluster(0, 5);
    // Rebooting only the minority [4, 5] leaves [1, 2, 3] healthy; peer 2
    // keeps following the leader and no PreCandidate transition should fire.
    test_prevote(
        &mut cluster,
        FailureType::Reboot(&[4, 5]),
        None,
        (&[2u64][..], false),
        (&[2u64][..], false),
    );
}

// Test isolating a minority of the cluster and make sure that the remove
// themselves.
#[test]
fn test_pair_isolated() {
    let mut cluster = new_node_cluster(0, 5);
    cluster.cfg.raft_store.max_leader_missing_duration = ReadableDuration::millis(3000);
    cluster.cfg.raft_store.abnormal_leader_missing_duration = ReadableDuration::millis(1500);
    cluster.cfg.raft_store.peer_stale_state_check_interval = ReadableDuration::millis(1000);
    let pd_client = Arc::clone(&cluster.pd_client);

    // Given some nodes A, B, C, D, E, we partition the cluster such that D, E are
    // isolated from the rest.
    cluster.run();
    pd_client.disable_default_operator();

    let region = 1;
    // Choose a predictable leader so we don't accidentally partition the leader.
    cluster.must_transfer_leader(region, new_peer(1, 1));
    cluster.partition(vec![1, 2, 3], vec![4, 5]);

    // Then, add a policy to PD that it should ask the Raft leader to remove the
    // peer from the group.
    pd_client.must_remove_peer(region, new_peer(4, 4));
    pd_client.must_remove_peer(region, new_peer(5, 5));

    // Verify the nodes have self removed.
    cluster.must_remove_region(4, region);
    cluster.must_remove_region(5, region);
}

#[test]
fn test_isolated_follower_leader_does_not_change() {
    let mut cluster = new_node_cluster(0, 5);
    cluster.run();
    cluster.must_transfer_leader(1, new_peer(1, 1));
    cluster.must_put(b"k1", b"v1");
    let region_status = new_status_request(1, new_peer(1, 1), new_region_leader_cmd());
    let resp = cluster
        .call_command(region_status.clone(), Duration::from_secs(5))
        .unwrap();
    let term = resp.get_header().get_current_term();
    // Isolate peer5.
    cluster.partition(vec![1, 2, 3, 4], vec![5]);
    let election_timeout = cluster.cfg.raft_store.raft_base_tick_interval.0
        * cluster.cfg.raft_store.raft_election_timeout_ticks as u32;
    // Peer5 should not increase its term.
    thread::sleep(election_timeout * 2);
    // Now peer5 can send messages to others
    cluster.clear_send_filters();
    thread::sleep(election_timeout * 2);
    cluster.must_put(b"k1", b"v1");
    // Peer1 is still the leader.
    let leader = cluster.leader_of_region(1);
    assert_eq!(leader, Some(new_peer(1, 1)));
    // And the term is not changed.
    let resp = cluster
        .call_command(region_status, Duration::from_secs(5))
        .unwrap();
    let current_term = resp.get_header().get_current_term();
    assert_eq!(term, current_term);
}

#[test]
#[ignore = "See: https://github.com/tidbcloud/cloud-storage-engine/issues/2441"]
// skipped due to current implementation of rfstore.
fn test_create_peer_from_pre_vote() {
    let mut cluster: Cluster<NodeCluster> = new_node_cluster(0, 2);
    cluster.cfg.raft_store.prevote = true;
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();

    let rx = attach_prevote_notifier(&mut cluster);
    let r1 = cluster.run_conf_change();
    cluster.must_put(b"k1", b"v1");
    cluster.add_send_filter(IsolationFilterFactory::new(2));
    pd_client.must_add_peer(r1, new_peer(2, 2));

    if rx.recv_timeout(Duration::from_secs(3)).is_err() {
        panic!("peer 1 should send pre vote");
    }

    // The peer 2 should be created.
    cluster.clear_send_filters();
    must_get_equal(&cluster.get_engine(2), r1, b"k1", b"v1");
}
