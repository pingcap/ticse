// Copyright 2017 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::Duration,
};

use error_code::ErrorCodeExt;
use futures::executor::block_on;
use grpcio::{EnvBuilder, Error as GrpcError, RpcStatus, RpcStatusCode};
use kvproto::{metapb, pdpb};
use native_br::{backup, error::Error as BackupError};
use pd_client::{Error as PdError, Feature, PdClient, PdConnector, RegionStat, RpcClient};
use raftstore::store;
use security::{SecurityConfig, SecurityManager};
use test_pd::{Server as MockServer, mocker::*, util::*};
use tikv_util::config::ReadableDuration;
use tokio::runtime::Builder;
use txn_types::TimeStamp;

#[test]
fn test_retry_rpc_client() {
    let eps_count = 1;
    let mut server = MockServer::new(eps_count);
    let eps = server.bind_addrs();
    let m_eps = eps.clone();
    let mgr = Arc::new(SecurityManager::new(&SecurityConfig::default()).unwrap());
    let m_mgr = mgr.clone();
    server.stop();
    let child = thread::spawn(move || {
        let cfg = new_config(m_eps);
        RpcClient::new(&cfg, None, m_mgr).unwrap();
    });
    thread::sleep(Duration::from_millis(500));
    server.start(&mgr, eps);
    child.join().unwrap();
}

#[test]
fn test_rpc_client() {
    let eps_count = 1;
    let server = MockServer::new(eps_count);
    let eps = server.bind_addrs();

    let client = new_client(eps.clone(), None);
    assert_ne!(client.get_cluster_id().unwrap(), 0);

    let store_id = client.alloc_id().unwrap();
    let mut store = metapb::Store::default();
    store.set_id(store_id);
    debug!("bootstrap store {:?}", store);

    let peer_id = client.alloc_id().unwrap();
    let mut peer = metapb::Peer::default();
    peer.set_id(peer_id);
    peer.set_store_id(store_id);

    let region_id = client.alloc_id().unwrap();
    let mut region = metapb::Region::default();
    region.set_id(region_id);
    region.mut_peers().push(peer.clone());
    debug!("bootstrap region {:?}", region);

    client
        .bootstrap_cluster(store.clone(), region.clone())
        .unwrap();
    assert_eq!(client.is_cluster_bootstrapped().unwrap(), true);

    let tmp_stores = client.get_all_stores(false).unwrap();
    assert_eq!(tmp_stores.len(), 1);
    assert_eq!(tmp_stores[0], store);

    let tmp_store = client.get_store(store_id).unwrap();
    assert_eq!(tmp_store.get_id(), store.get_id());

    let region_key = region.get_start_key();
    let tmp_region = client.get_region(region_key).unwrap();
    assert_eq!(tmp_region.get_id(), region.get_id());

    let region_info = client.get_region_info(region_key).unwrap();
    assert_eq!(region_info.region, region);
    assert_eq!(region_info.leader, None);

    let tmp_region = block_on(client.get_region_by_id(region_id))
        .unwrap()
        .unwrap();
    assert_eq!(tmp_region.get_id(), region.get_id());

    let ts = block_on(client.get_tso()).unwrap();
    assert_ne!(ts, TimeStamp::zero());

    let ts100 = block_on(client.batch_get_tso(100)).unwrap();
    assert_eq!(ts.logical() + 100, ts100.logical());

    let mut prev_id = 0;
    for _ in 0..100 {
        let client = new_client(eps.clone(), None);
        let alloc_id = client.alloc_id().unwrap();
        assert!(alloc_id > prev_id);
        prev_id = alloc_id;
    }

    let poller = Builder::new_multi_thread()
        .thread_name(thd_name!("poller"))
        .worker_threads(1)
        .build()
        .unwrap();
    let (tx, rx) = mpsc::channel();
    let f = client.handle_region_heartbeat_response(
        1,
        Box::new(move |resp| {
            let _ = tx.send(resp);
        }),
    );
    poller.spawn(f);
    poller.spawn(client.region_heartbeat(
        store::RAFT_INIT_LOG_TERM,
        region.clone(),
        peer.clone(),
        RegionStat::default(),
        None,
        None,
    ));
    rx.recv_timeout(Duration::from_secs(3)).unwrap();

    let region_info = client.get_region_info(region_key).unwrap();
    assert_eq!(region_info.region, region);
    assert_eq!(region_info.leader.unwrap(), peer);

    block_on(client.store_heartbeat(
        pdpb::StoreStats::default(),
        None, // store_report
        None,
    ))
    .unwrap();
    block_on(client.ask_batch_split(metapb::Region::default(), 1, pdpb::SplitReason::Admin))
        .unwrap();
    block_on(client.report_batch_split(vec![metapb::Region::default(), metapb::Region::default()]))
        .unwrap();

    let region_info = client.get_region_info(region_key).unwrap();
    client.scatter_region(region_info).unwrap();
}

#[test]
fn test_connect_follower() {
    let connect_leader_fp = "connect_leader";
    let server = MockServer::new(2);
    let eps = server.bind_addrs();
    let mut cfg = new_config(eps);

    // test switch
    cfg.enable_forwarding = false;
    let mgr = Arc::new(SecurityManager::new(&SecurityConfig::default()).unwrap());
    let client1 = RpcClient::new(&cfg, None, mgr).unwrap();
    fail::cfg(connect_leader_fp, "return").unwrap();
    // RECONNECT_INTERVAL_SEC is 1s.
    thread::sleep(Duration::from_secs(1));
    let res = format!("{}", client1.alloc_id().unwrap_err());
    let err = format!(
        "{}",
        PdError::Grpc(GrpcError::RpcFailure(RpcStatus::with_message(
            RpcStatusCode::UNAVAILABLE,
            "".to_string(),
        )))
    );
    assert_eq!(res, err);

    cfg.enable_forwarding = true;
    let mgr = Arc::new(SecurityManager::new(&SecurityConfig::default()).unwrap());
    let client = RpcClient::new(&cfg, None, mgr).unwrap();
    // RECONNECT_INTERVAL_SEC is 1s.
    thread::sleep(Duration::from_secs(1));
    let leader_addr = client1.get_leader().get_client_urls()[0].clone();
    let res = format!("{}", client.alloc_id().unwrap_err());
    let err = format!(
        "{}",
        PdError::Grpc(GrpcError::RpcFailure(RpcStatus::with_message(
            RpcStatusCode::UNAVAILABLE,
            leader_addr,
        )))
    );
    assert_eq!(res, err);

    fail::remove(connect_leader_fp);
}

#[test]
fn test_get_tombstone_stores() {
    let eps_count = 1;
    let server = MockServer::new(eps_count);
    let eps = server.bind_addrs();
    let client = new_client(eps, None);

    let mut all_stores = vec![];
    let store_id = client.alloc_id().unwrap();
    let mut store = metapb::Store::default();
    store.set_id(store_id);
    let region_id = client.alloc_id().unwrap();
    let mut region = metapb::Region::default();
    region.set_id(region_id);
    client.bootstrap_cluster(store.clone(), region).unwrap();

    all_stores.push(store);
    assert_eq!(client.is_cluster_bootstrapped().unwrap(), true);
    let s = client.get_all_stores(false).unwrap();
    assert_eq!(s, all_stores);

    // Add tombstone store.
    let mut store99 = metapb::Store::default();
    store99.set_id(99);
    store99.set_state(metapb::StoreState::Tombstone);
    server.default_handler().add_store(store99.clone());

    // do not include tombstone.
    let s = client.get_all_stores(true).unwrap();
    assert_eq!(s, all_stores);

    all_stores.push(store99.clone());
    all_stores.sort_by_key(|a| a.get_id());
    // include tombstone, there should be 2 stores.
    let mut s = client.get_all_stores(false).unwrap();
    s.sort_by_key(|a| a.get_id());
    assert_eq!(s, all_stores);

    // Add another tombstone store.
    let mut store199 = store99;
    store199.set_id(199);
    server.default_handler().add_store(store199.clone());

    all_stores.push(store199);
    all_stores.sort_by_key(|a| a.get_id());
    let mut s = client.get_all_stores(false).unwrap();
    s.sort_by_key(|a| a.get_id());
    assert_eq!(s, all_stores);

    client.get_store(store_id).unwrap();
    client.get_store(99).unwrap_err();
    client.get_store(199).unwrap_err();
}

#[test]
fn test_get_tombstone_store() {
    let eps_count = 1;
    let server = MockServer::new(eps_count);
    let eps = server.bind_addrs();
    let client = new_client(eps, None);

    let mut all_stores = vec![];
    let store_id = client.alloc_id().unwrap();
    let mut store = metapb::Store::default();
    store.set_id(store_id);
    let region_id = client.alloc_id().unwrap();
    let mut region = metapb::Region::default();
    region.set_id(region_id);
    client.bootstrap_cluster(store.clone(), region).unwrap();

    all_stores.push(store);
    assert_eq!(client.is_cluster_bootstrapped().unwrap(), true);
    let s = client.get_all_stores(false).unwrap();
    assert_eq!(s, all_stores);

    // Add tombstone store.
    let mut store99 = metapb::Store::default();
    store99.set_id(99);
    store99.set_state(metapb::StoreState::Tombstone);
    server.default_handler().add_store(store99.clone());

    let r = block_on(client.get_store_async(99));
    assert_eq!(r.unwrap_err().error_code(), error_code::pd::STORE_TOMBSTONE);
}

#[test]
fn test_reboot() {
    let eps_count = 1;
    let server = MockServer::with_case(eps_count, Arc::new(AlreadyBootstrapped));
    let eps = server.bind_addrs();
    let client = new_client(eps, None);

    assert!(!client.is_cluster_bootstrapped().unwrap());

    match client.bootstrap_cluster(metapb::Store::default(), metapb::Region::default()) {
        Err(PdError::ClusterBootstrapped(_)) => (),
        _ => {
            panic!("failed, should return ClusterBootstrapped");
        }
    }
}

#[test]
fn test_validate_endpoints() {
    let eps_count = 3;
    let server = MockServer::with_case(eps_count, Arc::new(Split::new()));
    let env = Arc::new(
        EnvBuilder::new()
            .cq_count(1)
            .name_prefix(thd_name!("test-pd"))
            .build(),
    );
    let eps = server.bind_addrs();

    let mgr = Arc::new(SecurityManager::new(&SecurityConfig::default()).unwrap());
    let connector = PdConnector::new(env, mgr);
    assert!(block_on(connector.validate_endpoints(&new_config(eps), false)).is_err());
}

#[test]
fn test_validate_endpoints_retry() {
    let eps_count = 3;
    let server = MockServer::with_case(eps_count, Arc::new(Split::new()));
    let env = Arc::new(
        EnvBuilder::new()
            .cq_count(1)
            .name_prefix(thd_name!("test-pd"))
            .build(),
    );
    let mut eps = server.bind_addrs();
    let mock_port = 65535;
    eps.insert(0, ("127.0.0.1".to_string(), mock_port));
    eps.pop();
    let mgr = Arc::new(SecurityManager::new(&SecurityConfig::default()).unwrap());
    let connector = PdConnector::new(env, mgr);
    assert!(block_on(connector.validate_endpoints(&new_config(eps), false)).is_err());
}

fn test_retry<F: Fn(&RpcClient)>(func: F) {
    let eps_count = 1;
    // Retry mocker returns `Err(_)` for most request, here two thirds are `Err(_)`.
    let retry = Arc::new(Retry::new(3));
    let server = MockServer::with_case(eps_count, retry);
    let eps = server.bind_addrs();

    let client = new_client(eps, None);

    for _ in 0..3 {
        func(&client);
    }
}

#[test]
fn test_retry_async() {
    let r#async = |client: &RpcClient| {
        block_on(client.get_region_by_id(1)).unwrap();
    };
    test_retry(r#async);
}

#[test]
fn test_retry_sync() {
    let sync = |client: &RpcClient| {
        client.get_store(1).unwrap();
    };
    test_retry(sync)
}

fn test_not_retry<F: Fn(&RpcClient)>(func: F) {
    let eps_count = 1;
    // NotRetry mocker returns Ok() with error header first, and next returns Ok()
    // without any error header.
    let not_retry = Arc::new(NotRetry::new());
    let server = MockServer::with_case(eps_count, not_retry);
    let eps = server.bind_addrs();

    let client = new_client(eps, None);

    func(&client);
}

#[test]
fn test_not_retry_async() {
    let r#async = |client: &RpcClient| {
        block_on(client.get_region_by_id(1)).unwrap_err();
    };
    test_not_retry(r#async);
}

#[test]
fn test_not_retry_sync() {
    let sync = |client: &RpcClient| {
        client.get_store(1).unwrap_err();
    };
    test_not_retry(sync);
}

#[test]
fn test_watch_keyspaces_reports_unsupported_pd() {
    use futures::StreamExt;

    // The legacy mock serves PD RPCs but has no Keyspace service.
    let server = MockServer::new(1);
    let client = new_client(server.bind_addrs(), None);
    assert_ne!(client.get_cluster_id().unwrap(), 0);
    let mut stream = block_on(client.watch_keyspaces()).unwrap();
    assert!(matches!(
        block_on(stream.next()),
        Some(Err(PdError::Incompatible))
    ));
}

#[test]
fn test_incompatible_version() {
    let incompatible = Arc::new(Incompatible);
    let server = MockServer::with_case(1, incompatible);
    let eps = server.bind_addrs();

    let client = new_client(eps, None);

    let resp =
        block_on(client.ask_batch_split(metapb::Region::default(), 2, pdpb::SplitReason::Admin));
    assert_eq!(
        resp.unwrap_err().to_string(),
        PdError::Incompatible.to_string()
    );
}

fn restart_leader(mgr: SecurityManager) {
    let mgr = Arc::new(mgr);
    // Service has only one GetMembersResponse, so the leader never changes.
    let mut server =
        MockServer::<Service>::with_configuration(&mgr, vec![("127.0.0.1".to_owned(), 0); 3], None);
    let eps = server.bind_addrs();

    let client = new_client(eps.clone(), Some(Arc::clone(&mgr)));
    // Put a region.
    let store_id = client.alloc_id().unwrap();
    let mut store = metapb::Store::default();
    store.set_id(store_id);

    let peer_id = client.alloc_id().unwrap();
    let mut peer = metapb::Peer::default();
    peer.set_id(peer_id);
    peer.set_store_id(store_id);

    let region_id = client.alloc_id().unwrap();
    let mut region = metapb::Region::default();
    region.set_id(region_id);
    region.mut_peers().push(peer);
    client.bootstrap_cluster(store, region.clone()).unwrap();

    let region = block_on(client.get_region_by_id(region.get_id()))
        .unwrap()
        .unwrap();

    // Stop servers and restart them again.
    server.stop();
    server.start(&mgr, eps);

    // The GLOBAL_RECONNECT_INTERVAL is 0.1s so sleeps 0.2s here.
    thread::sleep(Duration::from_millis(200));

    let region = block_on(client.get_region_by_id(region.get_id())).unwrap();
    assert_eq!(region.unwrap().get_id(), region_id);
}

#[test]
fn test_restart_leader_insecure() {
    let mgr = SecurityManager::new(&SecurityConfig::default()).unwrap();
    restart_leader(mgr)
}

#[test]
fn test_restart_leader_secure() {
    let security_cfg = test_util::new_security_cfg(None);
    let mgr = SecurityManager::new(&security_cfg).unwrap();
    restart_leader(mgr)
}

#[test]
fn test_change_leader_async() {
    let eps_count = 3;
    let server = MockServer::with_case(eps_count, Arc::new(LeaderChange::new()));
    let eps = server.bind_addrs();

    let counter = Arc::new(AtomicUsize::new(0));
    let client = new_client(eps, None);
    let counter1 = Arc::clone(&counter);
    client.handle_reconnect(Box::new(move || {
        counter1.fetch_add(1, Ordering::SeqCst);
    }));
    let leader = client.get_leader();

    for _ in 0..5 {
        let region = block_on(client.get_region_by_id(1));
        region.ok();

        let new = client.get_leader();
        if new != leader {
            assert!(counter.load(Ordering::SeqCst) >= 1);
            return;
        }
        thread::sleep(LeaderChange::get_leader_interval());
    }

    panic!("failed, leader should changed");
}

#[test]
fn test_pd_client_ok_when_cluster_not_ready() {
    let pd_client_cluster_id_zero = "cluster_id_is_not_ready";
    let server = MockServer::with_case(3, Arc::new(AlreadyBootstrapped));
    let eps = server.bind_addrs();

    let client = new_client(eps, None);
    fail::cfg(pd_client_cluster_id_zero, "return()").unwrap();
    // wait 100ms to let client load member.
    thread::sleep(Duration::from_millis(101));
    assert_eq!(client.reconnect().is_err(), true);
    fail::remove(pd_client_cluster_id_zero);
}

#[test]
fn test_pd_client_heartbeat_send_failed() {
    let pd_client_send_fail_fp = "region_heartbeat_send_failed";
    fail::cfg(pd_client_send_fail_fp, "return()").unwrap();
    let server = MockServer::with_case(1, Arc::new(AlreadyBootstrapped));
    let eps = server.bind_addrs();

    let client = new_client(eps, None);
    let poller = Builder::new_multi_thread()
        .thread_name(thd_name!("poller"))
        .worker_threads(1)
        .build()
        .unwrap();
    let (tx, rx) = mpsc::channel();
    let f = client.handle_region_heartbeat_response(
        1,
        Box::new(move |resp| tx.send(resp).unwrap_or_default()),
    );
    poller.spawn(f);

    let heartbeat_send_fail = |ok| {
        let mut region = metapb::Region::default();
        region.set_id(1);
        poller.spawn(client.region_heartbeat(
            store::RAFT_INIT_LOG_TERM,
            region,
            metapb::Peer::default(),
            RegionStat::default(),
            None,
            None,
        ));
        let rsp = rx.recv_timeout(Duration::from_millis(100));
        if ok {
            assert!(rsp.is_ok());
            assert_eq!(rsp.unwrap().get_region_id(), 1);
        } else {
            rsp.unwrap_err();
        }

        let region = block_on(client.get_region_by_id(1));
        if ok {
            assert!(region.is_ok());
            let r = region.unwrap();
            assert!(r.is_some());
            assert_eq!(1, r.unwrap().get_id());
        } else {
            region.unwrap_err();
        }
    };
    // send fail if network is block.
    heartbeat_send_fail(false);
    fail::remove(pd_client_send_fail_fp);
    // send success after network recovered.
    heartbeat_send_fail(true);
}

#[test]
fn test_region_heartbeat_on_leader_change() {
    let eps_count = 3;
    let server = MockServer::with_case(eps_count, Arc::new(LeaderChange::new()));
    let eps = server.bind_addrs();

    let client = new_client(eps, None);
    let poller = Builder::new_multi_thread()
        .thread_name(thd_name!("poller"))
        .worker_threads(1)
        .build()
        .unwrap();
    let (tx, rx) = mpsc::channel();
    let f = client.handle_region_heartbeat_response(
        1,
        Box::new(move |resp| {
            tx.send(resp).unwrap();
        }),
    );
    poller.spawn(f);
    let region = metapb::Region::default();
    let peer = metapb::Peer::default();
    let stat = RegionStat::default();
    poller.spawn(client.region_heartbeat(
        store::RAFT_INIT_LOG_TERM,
        region.clone(),
        peer.clone(),
        stat.clone(),
        None,
        None,
    ));
    rx.recv_timeout(LeaderChange::get_leader_interval())
        .unwrap();

    let heartbeat_on_leader_change = |count| {
        let mut leader = client.get_leader();
        for _ in 0..count {
            loop {
                let _ = block_on(client.get_region_by_id(1));
                let new = client.get_leader();
                if leader != new {
                    leader = new;
                    info!("leader changed!");
                    break;
                }
                thread::sleep(LeaderChange::get_leader_interval());
            }
        }
        poller.spawn(client.region_heartbeat(
            store::RAFT_INIT_LOG_TERM,
            region.clone(),
            peer.clone(),
            stat.clone(),
            None,
            None,
        ));
        rx.recv_timeout(LeaderChange::get_leader_interval())
            .unwrap();
    };

    // Change PD leader once then heartbeat PD.
    heartbeat_on_leader_change(1);

    // Change PD leader twice without update the heartbeat sender, then heartbeat
    // PD.
    heartbeat_on_leader_change(2);
}

#[test]
fn test_periodical_update() {
    let eps_count = 3;
    let server = MockServer::with_case(eps_count, Arc::new(LeaderChange::new()));
    let eps = server.bind_addrs();

    let counter = Arc::new(AtomicUsize::new(0));
    let client = new_client_with_update_interval(eps, None, ReadableDuration::secs(3));
    let counter1 = Arc::clone(&counter);
    client.handle_reconnect(Box::new(move || {
        counter1.fetch_add(1, Ordering::SeqCst);
    }));
    let leader = client.get_leader();

    for _ in 0..5 {
        let new = client.get_leader();
        if new != leader {
            assert!(counter.load(Ordering::SeqCst) >= 1);
            return;
        }
        thread::sleep(LeaderChange::get_leader_interval());
    }

    panic!("failed, leader should changed");
}

#[test]
fn test_cluster_version() {
    let server = MockServer::<Service>::new(3);
    let eps = server.bind_addrs();

    let feature_a = Feature::require(0, 0, 1);
    let feature_b = Feature::require(5, 0, 0);
    let feature_c = Feature::require(5, 0, 1);

    let client = new_client(eps, None);
    let feature_gate = client.feature_gate();
    assert!(!feature_gate.can_enable(feature_a));

    let emit_heartbeat = || {
        let req = pdpb::StoreStats::default();
        block_on(client.store_heartbeat(req, /* store_report= */ None, None)).unwrap();
    };

    let set_cluster_version = |version: &str| {
        let h = server.default_handler();
        h.set_cluster_version(version.to_owned());
    };

    // Empty version string will be treated as invalid.
    emit_heartbeat();
    assert!(!feature_gate.can_enable(feature_a));

    // Explicitly invalid version string.
    set_cluster_version("invalid-version");
    emit_heartbeat();
    assert!(!feature_gate.can_enable(feature_a));

    // Correct version string.
    set_cluster_version("5.0.0");
    emit_heartbeat();
    assert!(feature_gate.can_enable(feature_a));
    assert!(feature_gate.can_enable(feature_b));
    assert!(!feature_gate.can_enable(feature_c));

    // Version can't go backwards.
    set_cluster_version("4.99");
    emit_heartbeat();
    assert!(feature_gate.can_enable(feature_b));
    assert!(!feature_gate.can_enable(feature_c));

    // After reconnect the version should be still accessable.
    // The GLOBAL_RECONNECT_INTERVAL is 0.1s so sleeps 0.2s here.
    thread::sleep(Duration::from_millis(200));
    client.reconnect().unwrap();
    assert!(feature_gate.can_enable(feature_b));
    assert!(!feature_gate.can_enable(feature_c));

    // Version can go forwards.
    set_cluster_version("5.0.1");
    emit_heartbeat();
    assert!(feature_gate.can_enable(feature_c));
}

#[test]
fn test_update_service_gc_safepoint() {
    let server = MockServer::new(1);
    let eps = server.bind_addrs();

    let client = new_client(eps, None);
    let update_gc_safepoint = |x| {
        block_on(client.update_service_safe_point("test".to_owned(), x, Duration::from_secs(1)))
    };

    #[track_caller]
    fn assert_is_unsafe_safepoint(res: pd_client::Result<()>, current_min: u64, safe_point: u64) {
        match res {
            Err(pd_client::Error::UnsafeServiceGcSafePoint {
                requested,
                current_minimal,
            }) => {
                assert_eq!(requested.into_inner(), safe_point);
                assert_eq!(current_minimal.into_inner(), current_min);
            }
            _ => panic!("the error is {:?}", res),
        }
    }
    update_gc_safepoint(42.into()).unwrap();
    assert_is_unsafe_safepoint(update_gc_safepoint(41.into()), 42, 41);
    update_gc_safepoint(43.into()).unwrap();
    assert_is_unsafe_safepoint(update_gc_safepoint(42.into()), 43, 42);
}

struct GlobalGcBarrierCase<F> {
    reply: F,
    native_requests: Mutex<Vec<pdpb::SetGlobalGcBarrierRequest>>,
    legacy_requests: Mutex<Vec<pdpb::UpdateServiceGcSafePointRequest>>,
    legacy_gc_safe_point: Option<u64>,
    legacy_get_calls: AtomicUsize,
    legacy_min_safe_point: Option<u64>,
}

impl<F> GlobalGcBarrierCase<F>
where
    F: Fn(
        &pdpb::SetGlobalGcBarrierRequest,
        usize,
    ) -> Option<test_pd::Result<pdpb::SetGlobalGcBarrierResponse>>,
{
    fn new(reply: F) -> Self {
        Self {
            reply,
            native_requests: Mutex::default(),
            legacy_requests: Mutex::default(),
            legacy_gc_safe_point: None,
            legacy_get_calls: AtomicUsize::new(0),
            legacy_min_safe_point: None,
        }
    }

    fn assert_call_counts(&self, native: usize, legacy_get: usize, legacy_update: usize) {
        assert_eq!(self.native_requests.lock().unwrap().len(), native);
        assert_eq!(self.legacy_get_calls.load(Ordering::SeqCst), legacy_get);
        assert_eq!(self.legacy_requests.lock().unwrap().len(), legacy_update);
    }

    fn assert_native_request(&self, index: usize, cluster_id: u64, ts: u64, ttl: i64) {
        let requests = self.native_requests.lock().unwrap();
        let req = &requests[index];
        assert_eq!(req.get_header().get_cluster_id(), cluster_id);
        assert_eq!(req.get_barrier_id(), "native_br");
        assert_eq!(req.get_barrier_ts(), ts);
        assert_eq!(req.get_ttl_seconds(), ttl);
    }
}

impl<F> PdMocker for GlobalGcBarrierCase<F>
where
    F: Fn(
            &pdpb::SetGlobalGcBarrierRequest,
            usize,
        ) -> Option<test_pd::Result<pdpb::SetGlobalGcBarrierResponse>>
        + Send
        + Sync,
{
    fn set_global_gc_barrier(
        &self,
        req: &pdpb::SetGlobalGcBarrierRequest,
    ) -> Option<test_pd::Result<pdpb::SetGlobalGcBarrierResponse>> {
        let mut requests = self.native_requests.lock().unwrap();
        let index = requests.len();
        requests.push(req.clone());
        (self.reply)(req, index)
    }

    fn get_gc_safe_point(
        &self,
        _: &pdpb::GetGcSafePointRequest,
    ) -> Option<test_pd::Result<pdpb::GetGcSafePointResponse>> {
        self.legacy_get_calls.fetch_add(1, Ordering::SeqCst);
        let mut resp = pdpb::GetGcSafePointResponse::default();
        resp.set_safe_point(self.legacy_gc_safe_point?);
        Some(Ok(resp))
    }

    fn update_service_gc_safe_point(
        &self,
        req: &pdpb::UpdateServiceGcSafePointRequest,
    ) -> Option<test_pd::Result<pdpb::UpdateServiceGcSafePointResponse>> {
        self.legacy_requests.lock().unwrap().push(req.clone());
        let mut resp = pdpb::UpdateServiceGcSafePointResponse::default();
        let min_safe_point = self
            .legacy_min_safe_point
            .map_or(req.get_safe_point(), |floor| {
                floor.max(req.get_safe_point())
            });
        resp.set_min_safe_point(min_safe_point);
        resp.set_ttl(req.get_ttl());
        resp.set_service_id(req.get_service_id().to_vec());
        Some(Ok(resp))
    }
}

fn barrier_response(
    req: &pdpb::SetGlobalGcBarrierRequest,
    ts: u64,
) -> pdpb::SetGlobalGcBarrierResponse {
    let mut resp = pdpb::SetGlobalGcBarrierResponse::default();
    resp.mut_header()
        .set_cluster_id(req.get_header().get_cluster_id());
    let info = resp.mut_new_barrier_info();
    info.set_barrier_id(req.get_barrier_id().to_owned());
    info.set_barrier_ts(ts);
    info.set_ttl_seconds(req.get_ttl_seconds());
    resp
}

#[test]
fn test_set_global_gc_barrier_wire_round_trip() {
    let case = Arc::new(GlobalGcBarrierCase::new(|req, _| {
        Some(Ok(barrier_response(req, req.get_barrier_ts().max(42))))
    }));
    let server = MockServer::with_case(1, case.clone());
    let client = new_client(server.bind_addrs(), None);
    let cluster_id = client.get_cluster_id().unwrap();

    for (index, (ts, ttl, encoded_ttl)) in [
        (0, Duration::from_millis(1), 1),
        (43, Duration::new(1, 1), 2),
        (44, Duration::from_secs(43200), 43200),
    ]
    .iter()
    .copied()
    .enumerate()
    {
        let selected =
            block_on(client.set_global_gc_barrier("native_br".to_owned(), ts.into(), ttl)).unwrap();
        assert_eq!(selected.into_inner(), ts.max(42));
        case.assert_native_request(index, cluster_id, ts, encoded_ttl);
        case.assert_call_counts(index + 1, 0, 0);
    }

    assert!(matches!(
        backup::update_gc_barrier(&client, 41),
        Err(BackupError::BackupError(msg)) if msg.contains("returned timestamp")
    ));
    case.assert_native_request(3, cluster_id, 41, 43200);
    case.assert_call_counts(4, 0, 0);
}

#[test]
fn test_set_global_gc_barrier_unimplemented_falls_back_to_legacy() {
    for gc_safe_point in [0, 42] {
        let mut case = GlobalGcBarrierCase::new(|_, _| None);
        case.legacy_gc_safe_point = Some(gc_safe_point);
        let case = Arc::new(case);
        let server = MockServer::with_case(1, case.clone());
        let client = new_client(server.bind_addrs(), None);
        let cluster_id = client.get_cluster_id().unwrap();

        let err = block_on(client.set_global_gc_barrier(
            "native_br".to_owned(),
            TimeStamp::zero(),
            Duration::from_secs(43200),
        ))
        .unwrap_err();
        assert!(matches!(err, PdError::Incompatible));
        case.assert_call_counts(1, 0, 0);

        assert_eq!(backup::init_gc_barrier(&client).unwrap(), gc_safe_point);
        case.assert_call_counts(2, 1, 1);
        backup::update_gc_barrier(&client, 43).unwrap();
        case.assert_call_counts(3, 1, 2);

        case.assert_native_request(0, cluster_id, 0, 43200);
        case.assert_native_request(1, cluster_id, 0, 43200);
        case.assert_native_request(2, cluster_id, 43, 43200);
        for (req, ts) in case
            .legacy_requests
            .lock()
            .unwrap()
            .iter()
            .zip([gc_safe_point, 43])
        {
            assert_eq!(req.get_header().get_cluster_id(), cluster_id);
            assert_eq!(req.get_service_id(), b"native_br");
            assert_eq!(req.get_safe_point(), ts);
            assert_eq!(req.get_ttl(), 43200);
        }
    }
}

#[test]
fn test_set_global_gc_barrier_legacy_timestamp_rejection_falls_back_only_at_init() {
    const FLOOR: u64 = 42;
    const MESSAGE: &str = "[PD:gc:ErrGlobalGCBarrierTSBehindTxnSafePoint] behind txn safe point";
    let mut case = GlobalGcBarrierCase::new(|req, _| {
        let ts = req.get_barrier_ts();
        let mut resp = barrier_response(req, ts);
        if ts < FLOOR {
            resp.clear_new_barrier_info();
            let err = resp.mut_header().mut_error();
            err.set_type(pdpb::ErrorType::Unknown);
            err.set_message(MESSAGE.to_owned());
        }
        Some(Ok(resp))
    });
    case.legacy_gc_safe_point = Some(FLOOR);
    let case = Arc::new(case);
    let server = MockServer::with_case(1, case.clone());
    let client = new_client(server.bind_addrs(), None);
    let cluster_id = client.get_cluster_id().unwrap();

    assert_eq!(backup::init_gc_barrier(&client).unwrap(), FLOOR);
    case.assert_native_request(0, cluster_id, 0, 43200);
    case.assert_call_counts(1, 1, 1);
    {
        let requests = case.legacy_requests.lock().unwrap();
        let req = &requests[0];
        assert_eq!(req.get_service_id(), b"native_br");
        assert_eq!(req.get_safe_point(), FLOOR);
        assert_eq!(req.get_ttl(), 43200);
    }

    assert!(matches!(
        backup::update_gc_barrier(&client, FLOOR - 1),
        Err(BackupError::PdError(PdError::GlobalGcBarrierBehindTxnSafePoint { requested, message }))
            if requested.into_inner() == FLOOR - 1 && message == MESSAGE
    ));
    case.assert_native_request(1, cluster_id, FLOOR - 1, 43200);
    case.assert_call_counts(2, 1, 1);
}

#[test]
fn test_set_global_gc_barrier_switches_to_native_after_leader_change() {
    for init in [true, false] {
        let mut case = GlobalGcBarrierCase::new(|req, index| {
            if index == 0 {
                None
            } else {
                Some(Ok(barrier_response(req, req.get_barrier_ts().max(45))))
            }
        });
        case.legacy_gc_safe_point = Some(42);
        case.legacy_min_safe_point = Some(45);
        let case = Arc::new(case);
        let server = MockServer::with_case(1, case.clone());
        let client = new_client(server.bind_addrs(), None);

        // The old leader lacks the native RPC; leader change happens before the legacy
        // fallback reaches PD, and the new Nextgen PD enforces the shared floor.
        if init {
            assert_eq!(backup::init_gc_barrier(&client).unwrap(), 45);
            case.assert_call_counts(1, 1, 2);
            let requests = case.legacy_requests.lock().unwrap();
            assert_eq!(requests[0].get_service_id(), b"native_br");
            assert_eq!(requests[0].get_safe_point(), 42);
            assert_eq!(requests[1].get_service_id(), b"native_br");
            assert_eq!(requests[1].get_safe_point(), 45);
        } else {
            backup::update_gc_barrier(&client, 45).unwrap();
            case.assert_call_counts(1, 0, 1);
            let requests = case.legacy_requests.lock().unwrap();
            assert_eq!(requests[0].get_service_id(), b"native_br");
            assert_eq!(requests[0].get_safe_point(), 45);
        }

        // The next call tries the native RPC again and succeeds without legacy
        // fallback.
        let ts = if init {
            assert_eq!(backup::init_gc_barrier(&client).unwrap(), 45);
            0
        } else {
            backup::update_gc_barrier(&client, 45).unwrap();
            45
        };
        case.assert_call_counts(2, usize::from(init), if init { 2 } else { 1 });
        let cluster_id = client.get_cluster_id().unwrap();
        case.assert_native_request(0, cluster_id, ts, 43200);
        case.assert_native_request(1, cluster_id, ts, 43200);
    }
}

#[test]
fn test_set_global_gc_barrier_incompatible_version_falls_back_to_legacy() {
    let request_ts = TimeStamp::from(42);
    let case = Arc::new(GlobalGcBarrierCase::new(|_, _| {
        let mut resp = pdpb::SetGlobalGcBarrierResponse::default();
        let err = resp.mut_header().mut_error();
        err.set_type(pdpb::ErrorType::IncompatibleVersion);
        err.set_message("[PD:gc:ErrGlobalGCBarrierTSUnsafe] incompatible version".to_owned());
        Some(Ok(resp))
    }));
    let server = MockServer::with_case(1, case.clone());
    let client = new_client(server.bind_addrs(), None);

    let result = block_on(client.set_global_gc_barrier(
        "native_br".to_owned(),
        request_ts,
        Duration::from_secs(43200),
    ));
    assert!(matches!(result, Err(PdError::Incompatible)));
    case.assert_call_counts(1, 0, 0);

    backup::update_gc_barrier(&client, request_ts.into_inner()).unwrap();
    case.assert_call_counts(2, 0, 1);
    assert_eq!(
        case.legacy_requests.lock().unwrap()[0].get_safe_point(),
        request_ts.into_inner(),
    );
}

#[test]
fn test_set_global_gc_barrier_header_errors_do_not_fall_back_or_retry() {
    let request_ts = TimeStamp::from(42);
    for (error_type, message) in [
        (
            Some(pdpb::ErrorType::Unknown),
            "[PD:gc:ErrGlobalGCBarrierTSUnsafe] unsafe ts",
        ),
        (
            Some(pdpb::ErrorType::Unknown),
            "[PD:gc:ErrGlobalGCBarrierTSBehindTxnSafePoint] behind txn safe point",
        ),
        (Some(pdpb::ErrorType::Unknown), "ordinary unknown"),
        (None, "lacks new_barrier_info"),
    ] {
        let case = Arc::new(GlobalGcBarrierCase::new(move |_, _| {
            let mut resp = pdpb::SetGlobalGcBarrierResponse::default();
            if let Some(error_type) = error_type {
                let err = resp.mut_header().mut_error();
                err.set_type(error_type);
                err.set_message(message.to_owned());
            }
            Some(Ok(resp))
        }));
        let server = MockServer::with_case(1, case.clone());
        let client = new_client(server.bind_addrs(), None);

        let result = backup::update_gc_barrier(&client, request_ts.into_inner());
        let Err(BackupError::PdError(err)) = result else {
            panic!("expected PD error, got {:?}", result);
        };
        match (error_type, err) {
            (
                Some(pdpb::ErrorType::Unknown),
                PdError::UnsafeGlobalGcBarrier {
                    requested,
                    message: actual,
                },
            ) => {
                assert_eq!(requested, request_ts);
                assert!(message.starts_with("[PD:gc:ErrGlobalGCBarrierTSUnsafe]"));
                assert_eq!(actual, message);
            }
            (
                Some(pdpb::ErrorType::Unknown),
                PdError::GlobalGcBarrierBehindTxnSafePoint {
                    requested,
                    message: actual,
                },
            ) => {
                assert_eq!(requested, request_ts);
                assert!(message.starts_with("[PD:gc:ErrGlobalGCBarrierTSBehindTxnSafePoint]"));
                assert_eq!(actual, message);
            }
            (None, PdError::Other(err)) => assert!(err.to_string().contains(message)),
            (Some(pdpb::ErrorType::Unknown), PdError::Other(err))
                if message == "ordinary unknown" =>
            {
                assert!(err.to_string().contains(message));
            }
            (_, err) => panic!(
                "unexpected error for {:?} {:?}: {:?}",
                error_type, message, err
            ),
        }
        case.assert_native_request(
            0,
            client.get_cluster_id().unwrap(),
            request_ts.into_inner(),
            43200,
        );
        case.assert_call_counts(1, 0, 0);
    }
}

#[test]
fn test_set_global_gc_barrier_retries_transient_transport_error() {
    let case = Arc::new(GlobalGcBarrierCase::new(|req, index| {
        if index == 0 {
            Some(Err("transient".into()))
        } else {
            Some(Ok(barrier_response(req, req.get_barrier_ts())))
        }
    }));
    let server = MockServer::with_case(1, case.clone());
    let client = new_client(server.bind_addrs(), None);

    backup::update_gc_barrier(&client, 42).unwrap();
    case.assert_call_counts(2, 0, 0);
    for index in 0..2 {
        case.assert_native_request(index, client.get_cluster_id().unwrap(), 42, 43200);
    }
}

#[test]
fn test_set_global_gc_barrier_retry_exhaustion_is_not_an_unsafe_rejection() {
    // MockServer maps handler errors to UNKNOWN. Serve UNAVAILABLE directly.
    #[derive(Clone)]
    struct UnavailableBarrierPd {
        members: Arc<Service>,
        barrier_calls: Arc<AtomicUsize>,
    }

    impl pdpb::Pd for UnavailableBarrierPd {
        fn get_members(
            &mut self,
            ctx: grpcio::RpcContext<'_>,
            req: pdpb::GetMembersRequest,
            sink: grpcio::UnarySink<pdpb::GetMembersResponse>,
        ) {
            let response = self.members.get_members(&req).unwrap().unwrap();
            ctx.spawn(async move {
                let _ = sink.success(response).await;
            });
        }

        fn set_global_gc_barrier(
            &mut self,
            ctx: grpcio::RpcContext<'_>,
            _: pdpb::SetGlobalGcBarrierRequest,
            sink: grpcio::UnarySink<pdpb::SetGlobalGcBarrierResponse>,
        ) {
            self.barrier_calls.fetch_add(1, Ordering::SeqCst);
            ctx.spawn(async move {
                let _ = sink.fail(RpcStatus::new(RpcStatusCode::UNAVAILABLE)).await;
            });
        }
    }

    let members = Arc::new(Service::default());
    let barrier_calls = Arc::new(AtomicUsize::new(0));
    let service = pdpb::create_pd(UnavailableBarrierPd {
        members: members.clone(),
        barrier_calls: barrier_calls.clone(),
    });
    let mut server = grpcio::ServerBuilder::new(Arc::new(EnvBuilder::new().cq_count(1).build()))
        .bind("127.0.0.1", 0)
        .register_service(service)
        .build()
        .unwrap();
    let addr = server.bind_addrs().next().unwrap();
    members.set_endpoints(vec![format!("{}:{}", addr.0, addr.1)]);
    let endpoints = vec![(addr.0.clone(), addr.1)];
    server.start();
    let client = new_client(endpoints, None);

    let err = backup::update_gc_barrier(&client, 42).unwrap_err();
    assert!(matches!(
        &err,
        BackupError::PdError(PdError::Other(message))
            if message.to_string().ends_with("request retry exceeds limit")
    ));
    assert!(!backup::is_unsafe_backup_ts(&err));
    assert!(barrier_calls.load(Ordering::SeqCst) > 1);
}
