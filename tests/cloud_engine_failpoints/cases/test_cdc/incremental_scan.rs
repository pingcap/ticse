// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use bytes::Bytes;
use cdc::recv_timeout;
use futures::{SinkExt, executor::block_on};
use grpcio::{
    ChannelBuilder, ClientDuplexReceiver, ClientDuplexSender, EnvBuilder, Environment, WriteFlags,
};
use hyper::Method;
use kvproto::cdcpb::{
    ChangeDataClient, ChangeDataEvent, ChangeDataRequest, ChangeDataRequestRegister, EventLogType,
};
use pd_client::PdClient;
use security::{RestfulClient, SecurityConfig, SecurityManager};
use test_cloud_server::{ServerCluster, alloc_node_id, must_wait};
use tikv::config::TikvConfig;
use tikv_util::{config::ReadableDuration, future::block_on_timeout};

use crate::cases::{FailpointGuard, cfg_notify_once, i_to_key, i_to_val};

const ENTRY_COUNT: usize = 1_000;
const ENTRIES_PER_FLUSH: usize = 100;
/// Hit once per local file GC pass, after the pass chose its lifetime.
const GC_PASS_FAILPOINT: &str = "gc_kv_files_before_collect_file_ids";

fn list_sst_files(config: &TikvConfig) -> Vec<PathBuf> {
    let mut dirs = Vec::with_capacity(1 + config.kvengine.extra_dirs.len());
    dirs.push(Path::new(&config.storage.data_dir).join("db"));
    dirs.extend(config.kvengine.extra_dirs.iter().map(PathBuf::from));

    let mut files = Vec::new();
    for dir in dirs {
        files.extend(
            std::fs::read_dir(&dir)
                .unwrap_or_else(|err| {
                    panic!("failed to read kvengine directory {:?}: {}", dir, err)
                })
                .filter_map(|entry| entry.ok())
                .map(|entry| entry.path())
                .filter(|path| path.extension().is_some_and(|ext| ext == "sst")),
        );
    }
    files
}

#[test]
fn test_cdc_incremental_scan_times_out_before_reading_gc_files() {
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, cfg| {
        cfg.cdc.enable = true;
        cfg.storage.check_backup_ts = false;
        cfg.raft_store.peer_long_check_interval = ReadableDuration::millis(100);
        cfg.raft_store.local_file_gc_timeout = ReadableDuration::millis(200);
        cfg.raft_store.local_file_gc_tick_interval = ReadableDuration::millis(100);
    });

    // Keep all flushed SSTs in L0 until the CDC scanner has captured its
    // snapshot. This makes every path collected below an input of the
    // compaction that is resumed later.
    let _compact_guard = FailpointGuard::new().cfg("kvengine_compact", "return");
    let mut client = cluster.new_client();
    let region_id = client.get_region_id(&i_to_key(0));
    for start in (0..ENTRY_COUNT).step_by(ENTRIES_PER_FLUSH) {
        client.put_kv(start..start + ENTRIES_PER_FLUSH, i_to_key, i_to_val);
        cluster.flush_memtable(region_id).unwrap();
        assert!(
            cluster.wait_for_memtable_flushed(region_id, Duration::from_secs(10)),
            "memtable was not flushed for entries starting at {}",
            start
        );
    }

    let kv = cluster.get_kvengine(node_id);
    must_wait(
        || kv.get_shard_stat(region_id).compaction_score > 1.0,
        10,
        || "test setup did not create enough L0 SSTs for compaction".to_owned(),
    );

    let (scan_started, _scan_guard) = cfg_notify_once("cdc_incremental_scan_start");
    let region = client.get_region_by_id(region_id);
    let server_addr = cluster.get_node_config(node_id).server.addr.clone();
    let env = Arc::new(EnvBuilder::new().cq_count(1).build());
    let channel = ChannelBuilder::new(env)
        .keepalive_time(Duration::from_secs(1))
        .keepalive_timeout(Duration::from_secs(1))
        .connect(&server_addr);
    let cdc = ChangeDataClient::new(channel);
    let (mut req_tx, mut resp_rx) = cdc.event_feed().unwrap();

    let mut req = ChangeDataRequest::default();
    req.set_region_id(region_id);
    req.set_request_id(1);
    req.set_region_epoch(region.epoch);
    req.set_checkpoint_ts(0);
    req.mut_header()
        .set_cluster_id(cluster.get_pd_client().get_cluster_id().unwrap());
    req.set_register(ChangeDataRequestRegister::new());
    block_on(req_tx.send((req, WriteFlags::default()))).unwrap();

    // The failpoint is after CloudDeltaScanner and its iterators are created,
    // but before Iterator::set_range reads the first data block.
    let resume_scan = block_on_timeout(scan_started, Duration::from_secs(10))
        .expect("CDC scanner did not reach cdc_incremental_scan_start")
        .expect("CDC scanner failpoint callback was dropped");
    let old_ssts = list_sst_files(cluster.get_node_config(node_id));
    assert!(!old_ssts.is_empty(), "test setup did not create local SSTs");

    // Replace the scanner's SSTs, then wait until local GC has both evicted
    // their FdCache entries and removed every old path.
    fail::remove("kvengine_compact");
    must_wait(
        || old_ssts.iter().all(|path| !path.exists()),
        20,
        || {
            let remaining = old_ssts
                .iter()
                .filter(|path| path.exists())
                .collect::<Vec<_>>();
            format!("local GC did not remove old compaction inputs: {remaining:?}")
        },
    );

    // The scan timeout is two thirds of the local GC lifetime. On resuming, the
    // scanner must check its deadline and send Congested before Iterator::set_range
    // is allowed to reopen the removed paths.
    resume_scan.send(()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        assert!(
            Instant::now() < deadline,
            "CDC incremental scan did not return a timeout error"
        );
        let Some(event) = recv_timeout(&mut resp_rx, Duration::from_secs(1)).unwrap() else {
            continue;
        };
        let event = event.expect("CDC event feed failed");
        for event in event.get_events() {
            assert_eq!(event.get_region_id(), region_id);
            assert_eq!(event.get_request_id(), 1);
            if event.has_error() {
                assert!(
                    event.get_error().has_congested(),
                    "CDC incremental scan returned an unexpected error: {:?}",
                    event.get_error()
                );
                cluster.stop();
                return;
            }
            if let Some(row) = event.get_entries().get_entries().first() {
                panic!(
                    "incremental scan emitted {:?} after timing out",
                    row.get_type()
                );
            }
        }
    }
}

/// How a CDC incremental scan ended.
#[derive(Debug, PartialEq)]
enum ScanOutcome {
    Initialized,
    Congested,
}

fn update_local_file_gc_timeout(status_addr: String, timeout: &str) {
    let security_mgr = Arc::new(SecurityManager::new(&SecurityConfig::default()).unwrap());
    let rt = tokio::runtime::Runtime::new().unwrap();
    let change = HashMap::from([(
        "raftstore.local-file-gc-timeout".to_owned(),
        timeout.to_owned(),
    )]);
    rt.block_on(async move {
        RestfulClient::new(
            "local-file-gc-timeout-config",
            vec![status_addr],
            security_mgr,
        )
        .unwrap()
        .request(
            "config",
            Method::POST,
            Some(Bytes::from(serde_json::to_vec(&change).unwrap())),
        )
        .await
        .unwrap();
    });
}

/// Waits until at least `passes` local file GC passes have started after this
/// call. Passes run one at a time, so only the first observed pass may have
/// started before the call; it is not counted.
fn wait_for_gc_passes(passes: usize) {
    let started = Arc::new(AtomicUsize::new(0));
    let counter = started.clone();
    let _guard = FailpointGuard::new().cfg_callback(GC_PASS_FAILPOINT, move || {
        counter.fetch_add(1, Ordering::SeqCst);
    });
    must_wait(
        || started.load(Ordering::SeqCst) > passes,
        10,
        || format!("local file GC did not run {passes} passes"),
    );
}

/// A CDC incremental scan held right before its first scan batch.
struct HeldScan {
    resume: tokio::sync::oneshot::Sender<()>,
    // The gRPC environment and client must outlive the event feed stream.
    _env: Arc<Environment>,
    _cdc: ChangeDataClient,
    _req_tx: ClientDuplexSender<ChangeDataRequest>,
    resp_rx: ClientDuplexReceiver<ChangeDataEvent>,
    _scan_guard: FailpointGuard,
}

impl HeldScan {
    /// Registers a CDC downstream for `region_id` and waits until its
    /// incremental scan has taken its snapshot and is held.
    fn start(cluster: &ServerCluster, node_id: u16, region_id: u64) -> Self {
        let (scan_started, scan_guard) = cfg_notify_once("cdc_incremental_scan_start");
        let mut client = cluster.new_client();
        let region = client.get_region_by_id(region_id);
        let server_addr = cluster.get_node_config(node_id).server.addr.clone();
        let env = Arc::new(EnvBuilder::new().cq_count(1).build());
        let channel = ChannelBuilder::new(env.clone()).connect(&server_addr);
        let cdc = ChangeDataClient::new(channel);
        let (mut req_tx, resp_rx) = cdc.event_feed().unwrap();

        let mut req = ChangeDataRequest::default();
        req.set_region_id(region_id);
        req.set_request_id(1);
        req.set_region_epoch(region.epoch);
        req.set_checkpoint_ts(0);
        req.mut_header()
            .set_cluster_id(cluster.get_pd_client().get_cluster_id().unwrap());
        req.set_register(ChangeDataRequestRegister::new());
        block_on(req_tx.send((req, WriteFlags::default()))).unwrap();

        let resume = block_on_timeout(scan_started, Duration::from_secs(10))
            .expect("CDC scanner did not reach cdc_incremental_scan_start")
            .expect("CDC scanner failpoint callback was dropped");
        Self {
            resume,
            _env: env,
            _cdc: cdc,
            _req_tx: req_tx,
            resp_rx,
            _scan_guard: scan_guard,
        }
    }

    /// Resumes the scan and returns how it ended.
    fn resume(mut self) -> ScanOutcome {
        self.resume.send(()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            assert!(
                Instant::now() < deadline,
                "CDC incremental scan did not finish"
            );
            let Some(event) = recv_timeout(&mut self.resp_rx, Duration::from_secs(1)).unwrap()
            else {
                continue;
            };
            let event = event.expect("CDC event feed failed");
            for event in event.get_events() {
                if event.has_error() {
                    assert!(
                        event.get_error().has_congested(),
                        "CDC incremental scan returned an unexpected error: {:?}",
                        event.get_error()
                    );
                    return ScanOutcome::Congested;
                }
                let rows = event.get_entries().get_entries();
                if rows
                    .iter()
                    .any(|row| row.get_type() == EventLogType::Initialized)
                {
                    return ScanOutcome::Initialized;
                }
            }
        }
    }
}

/// Registers a CDC downstream for `region_id`, holds its incremental scan for
/// `pause` right before the first scan batch, and returns how the scan ended.
fn run_paused_incremental_scan(
    cluster: &ServerCluster,
    node_id: u16,
    region_id: u64,
    pause: Duration,
) -> ScanOutcome {
    let scan = HeldScan::start(cluster, node_id, region_id);
    std::thread::sleep(pause);
    scan.resume()
}

fn configure_cdc_with_gc_timeout(gc_timeout: ReadableDuration) -> impl Fn(u16, &mut TikvConfig) {
    move |_, cfg| {
        cfg.cdc.enable = true;
        cfg.storage.check_backup_ts = false;
        cfg.raft_store.peer_long_check_interval = ReadableDuration::millis(100);
        cfg.raft_store.local_file_gc_timeout = gc_timeout;
        cfg.raft_store.local_file_gc_tick_interval = ReadableDuration::millis(100);
    }
}

#[test]
fn test_cdc_incremental_scan_timeout_follows_online_local_file_gc_timeout() {
    // The startup GC timeout gives scans a 200ms deadline, and the scan below
    // is held for longer than that. The new GC timeout gives scans a deadline
    // far beyond the hold.
    let startup_gc_timeout = ReadableDuration::millis(300);
    let new_gc_timeout = ReadableDuration::secs(15);
    let scan_pause = Duration::from_secs(1);

    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(
        vec![node_id],
        configure_cdc_with_gc_timeout(startup_gc_timeout),
    );
    let mut client = cluster.new_client();
    client.put_kv(0..10, i_to_key, i_to_val);
    let region_id = client.get_region_id(&i_to_key(0));

    // With the startup value, the held scan exceeds its deadline.
    assert_eq!(
        run_paused_incremental_scan(&cluster, node_id, region_id, scan_pause),
        ScanOutcome::Congested
    );

    // After an online increase and the GC pass that starts enforcing it, a new
    // scan uses the new deadline.
    update_local_file_gc_timeout(cluster.status_addr(node_id), &new_gc_timeout.to_string());
    wait_for_gc_passes(2);
    let online_outcome = run_paused_incremental_scan(&cluster, node_id, region_id, scan_pause);
    cluster.stop();

    // A fresh start with the new value is the expected behavior.
    let node_id = alloc_node_id();
    let mut cluster =
        ServerCluster::new(vec![node_id], configure_cdc_with_gc_timeout(new_gc_timeout));
    let mut client = cluster.new_client();
    client.put_kv(0..10, i_to_key, i_to_val);
    let region_id = client.get_region_id(&i_to_key(0));
    let cold_start_outcome = run_paused_incremental_scan(&cluster, node_id, region_id, scan_pause);
    cluster.stop();

    assert_eq!(cold_start_outcome, ScanOutcome::Initialized);
    assert_eq!(online_outcome, cold_start_outcome);
}

#[test]
fn test_cdc_incremental_scan_keeps_short_deadline_during_short_gc_pass() {
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(
        vec![node_id],
        configure_cdc_with_gc_timeout(ReadableDuration::millis(300)),
    );
    let mut client = cluster.new_client();
    client.put_kv(0..10, i_to_key, i_to_val);
    let region_id = client.get_region_id(&i_to_key(0));
    let scan_pause = Duration::from_secs(1);

    // Hold a GC pass that already chose the short lifetime, then increase it.
    let (gc_pass_started, gc_pass_guard) = cfg_notify_once(GC_PASS_FAILPOINT);
    let resume_gc_pass = block_on_timeout(gc_pass_started, Duration::from_secs(10))
        .expect("local file GC did not start a pass")
        .expect("local file GC failpoint callback was dropped");
    update_local_file_gc_timeout(cluster.status_addr(node_id), "15s");

    // The held pass may still remove files with the short lifetime, so a scan
    // admitted now keeps the short deadline.
    assert_eq!(
        run_paused_incremental_scan(&cluster, node_id, region_id, scan_pause),
        ScanOutcome::Congested
    );

    // Once a later pass enforces the increase, new scans use it.
    resume_gc_pass.send(()).unwrap();
    drop(gc_pass_guard);
    wait_for_gc_passes(2);
    assert_eq!(
        run_paused_incremental_scan(&cluster, node_id, region_id, scan_pause),
        ScanOutcome::Initialized
    );
    cluster.stop();
}

#[test]
fn test_cdc_incremental_scan_times_out_after_gc_lifetime_decrease_and_reincrease() {
    let node_id = alloc_node_id();
    let startup_gc_timeout = ReadableDuration::millis(200);
    // The longest value debug test configs keep (see `Config::validate`). The
    // waits below take a few seconds, well inside its 20s scan deadline, and
    // the elapsed-time check at the end rules out expiry under it.
    let long_gc_timeout = ReadableDuration::secs(30);
    let mut cluster = ServerCluster::new(
        vec![node_id],
        configure_cdc_with_gc_timeout(startup_gc_timeout),
    );
    let status_addr = cluster.status_addr(node_id);

    // Keep flushed SSTs in L0 so the held scan's snapshot references them.
    let _compact_guard = FailpointGuard::new().cfg("kvengine_compact", "return");
    let mut client = cluster.new_client();
    let region_id = client.get_region_id(&i_to_key(0));
    for start in (0..ENTRY_COUNT).step_by(ENTRIES_PER_FLUSH) {
        client.put_kv(start..start + ENTRIES_PER_FLUSH, i_to_key, i_to_val);
        cluster.flush_memtable(region_id).unwrap();
        assert!(
            cluster.wait_for_memtable_flushed(region_id, Duration::from_secs(10)),
            "memtable was not flushed for entries starting at {}",
            start
        );
    }
    let kv = cluster.get_kvengine(node_id);
    must_wait(
        || kv.get_shard_stat(region_id).compaction_score > 1.0,
        10,
        || "test setup did not create enough L0 SSTs for compaction".to_owned(),
    );

    // Start the scan under an enforced long lifetime.
    update_local_file_gc_timeout(status_addr.clone(), &long_gc_timeout.to_string());
    wait_for_gc_passes(2);
    let before_scan = Instant::now();
    let scan = HeldScan::start(&cluster, node_id, region_id);
    let old_ssts = list_sst_files(cluster.get_node_config(node_id));
    assert!(!old_ssts.is_empty(), "test setup did not create local SSTs");

    // Retire the scan's SSTs, then decrease the lifetime until GC removes them.
    fail::remove("kvengine_compact");
    update_local_file_gc_timeout(status_addr.clone(), &startup_gc_timeout.to_string());
    must_wait(
        || old_ssts.iter().all(|path| !path.exists()),
        5,
        || "local GC did not remove old compaction inputs".to_owned(),
    );

    // Increase the lifetime again. The scan must still observe the decrease and
    // stop before reopening the removed paths.
    update_local_file_gc_timeout(status_addr, &long_gc_timeout.to_string());
    wait_for_gc_passes(2);
    assert_eq!(scan.resume(), ScanOutcome::Congested);
    // Rule out a timeout under the long lifetime.
    assert!(
        before_scan.elapsed() < long_gc_timeout.0 * 2 / 3,
        "the scan ran into its long deadline"
    );
    cluster.stop();
}
