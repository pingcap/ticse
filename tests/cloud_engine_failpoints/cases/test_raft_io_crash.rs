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

//! Exercise a synchronous WAL error and death before notification in a process
//! per voter. The coordinator owns mock PD, object storage and the reference
//! KV.
use std::{
    env, fs,
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    process::{Child, Command},
    thread,
    time::Duration,
};

use cloud_server::{TikvServer, setup::CommandLineOverrides};
use futures::{FutureExt, executor::block_on};
use grpcio::CallOption;
use kvproto::kvrpcpb::{GetRequest, Mutation, Op, PrewriteRequest};
use pd_client::PdClient;
use test_cloud_server::{
    ServerClusterBuilder, alloc_node_id_vec, new_test_config, oss::prepare_dfs, try_wait,
};
use test_pd_client::PdClientExt;
use tikv::config::TikvConfig;
use tikv_util::config::{ReadableDuration, ReadableSize};

use super::FailpointGuard;

const CONFIG: &str = "RAFT_IO_CHILD_CONFIG";

// Only invoked by StoreProcess. Keep the test harness in the child so the
// failpoint is in the same binary as the test, without needing a server build.
#[test]
#[ignore = "subprocess entry point for the three-voter crash test"]
fn run_store() {
    let file = PathBuf::from(env::var_os(CONFIG).unwrap());
    let config: TikvConfig = toml::from_str(&fs::read_to_string(&file).unwrap()).unwrap();
    let expected = (
        i64::from(config.raft_store.io_worker_keyspace_fairness),
        config.raft_store.raft_worker_max_batch_size.0 as i64,
    );
    // Arm the synchronous writer only on the selected MVCC persist. Other
    // voters and startup/background writes must continue to succeed.
    let inject = file.with_extension("inject");
    let _inject = FailpointGuard::new().cfg_callback("rfstore_before_mvcc_persist", move || {
        if inject.exists() {
            check_io_config(expected);
            fail::cfg("rfengine::sync_write_error", "return").unwrap();
            fs::write(inject.with_extension("attempt"), []).unwrap();
        }
    });
    let armed = file.with_extension("armed");
    let hit = file.with_extension("hit");
    let _guard =
        FailpointGuard::new().cfg_callback("rfstore_after_mvcc_persist_before_notify", move || {
            if armed.exists() {
                check_io_config(expected);
                fs::write(&hit, []).unwrap();
                // Do not let a spurious wake advance to the notification.
                loop {
                    thread::park();
                }
            }
        });
    let mut server = TikvServer::new(config, CommandLineOverrides::default());
    server.run();
    // EOF if the coordinator exits unexpectedly.
    let mut buf = String::new();
    std::io::stdin().read_line(&mut buf).unwrap();
}

fn check_io_config(expected: (i64, i64)) {
    use rfstore::store::metrics::{IO_FAIR_ENABLED, IO_PERSIST_BATCH_TARGET_BYTES};
    assert_eq!(
        (IO_FAIR_ENABLED.get(), IO_PERSIST_BATCH_TARGET_BYTES.get()),
        expected
    );
}

struct StoreProcess(Child, PathBuf);

impl StoreProcess {
    fn start(file: &Path) -> Self {
        let child = Command::new(env::current_exe().unwrap())
            .args(["--ignored", "--exact", "cases::test_raft_io_crash::run_store", "--nocapture"])
            .env(CONFIG, file)
            // TikvServer sets up its own logger and panic hook.
            .env_remove("CI")
            .env_remove("LOG_FILE")
            .env_remove("PANIC_ABORT")
            .stdin(std::process::Stdio::piped())
            .current_dir(file.parent().unwrap())
            .spawn()
            .unwrap();
        Self(child, file.with_extension("log"))
    }
}

impl Drop for StoreProcess {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
        if thread::panicking() {
            let log = fs::read(&self.1).unwrap_or_default();
            eprintln!(
                "{:?} last messages: {}",
                self.1,
                String::from_utf8_lossy(&log[log.len().saturating_sub(4096)..])
            );
        }
    }
}

#[rstest::rstest]
#[case::leader(true)]
#[case::follower(false)]
fn test_kill_after_persist_before_notify(
    #[case] kill_leader: bool,
    #[values(false, true)] fairness_enabled: bool,
    #[values(ReadableSize(1), ReadableSize::kb(512), ReadableSize::mb(1))] batch_size: ReadableSize,
) {
    crash_voter(
        kill_leader,
        fairness_enabled,
        batch_size,
        Fault::KillAfterPersist,
    );
}

#[rstest::rstest]
#[case::leader(true)]
#[case::follower(false)]
fn test_sync_write_error_stops_store(
    #[case] fail_leader: bool,
    #[values(false, true)] fairness_enabled: bool,
    #[values(ReadableSize(1), ReadableSize::kb(512), ReadableSize::mb(1))] batch_size: ReadableSize,
) {
    crash_voter(
        fail_leader,
        fairness_enabled,
        batch_size,
        Fault::SyncWriteError,
    );
}

enum Fault {
    KillAfterPersist,
    SyncWriteError,
}

fn crash_voter(kill_leader: bool, fairness_enabled: bool, batch_size: ReadableSize, fault: Fault) {
    let (_objects, _server, dfs) = prepare_dfs("raft-io-crash");
    let mut cluster = ServerClusterBuilder::new(vec![], |_, _| {})
        .pd_server_cnt(1)
        .build();
    let pd = cluster.get_pd_client();
    // Explicitly add voters in order. A concurrent automatic operator may
    // choose a not-yet-started process during initial snapshot transfer.
    pd.disable_default_operator();
    let mut nodes = vec![];
    for id in alloc_node_id_vec(3) {
        let mut cfg = new_test_config(cluster.data_dir(), id, 3, 0.1);
        cfg.pd.endpoints = cluster.pd_endpoints().to_vec();
        cfg.dfs = dfs.clone();
        cfg.raft_store.io_worker_keyspace_fairness = fairness_enabled;
        cfg.raft_store.raft_worker_max_batch_size = batch_size;
        cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::secs(60);
        cfg.raft_store.disk_hang_timeout = None;
        cfg.rfengine.target_file_size = ReadableSize::mb(16);
        cfg.rfengine.rlog_file_size = ReadableSize(rfengine::engine::MIN_RLOG_FILE_SIZE);
        let file = cluster.data_dir().join(format!("{id}.toml"));
        cfg.log.file.filename = file.with_extension("log").display().to_string();
        fs::write(&file, toml::to_string(&cfg).unwrap()).unwrap();
        let process = StoreProcess::start(&file);
        cluster.add_external_voter(&cfg.server.addr, nodes.len() + 1);
        nodes.push((cfg.server.addr, file, process));
    }
    let stores = pd.get_all_stores(false).unwrap();
    cluster.connect_external_stores(&stores);
    let mut client = cluster.new_client();
    let key = b"xcrash-trigger";
    let region = client.get_region_by_key(key);
    let peer = |addr: &str| {
        let store = stores.iter().find(|s| s.address == addr).unwrap();
        region
            .peers
            .iter()
            .find(|p| p.store_id == store.id)
            .unwrap()
            .clone()
    };
    let is_leader = |id: u64| {
        block_on(pd.get_region_leader_by_id(region.id))
            .is_ok_and(|r| r.is_some_and(|(_, p)| p.store_id == id))
    };
    let transfer = |p: kvproto::metapb::Peer| {
        if is_leader(p.store_id) {
            return;
        }
        pd.transfer_leader(region.id, p.clone(), vec![p.clone()]);
        assert!(try_wait(|| is_leader(p.store_id), 30));
    };
    let target = peer(&nodes[0].0);
    // PD lists externally started voters before they finish installing
    // their snapshots. Drive both future survivors through leadership so
    // neither still needs the original leader to bootstrap after the fault.
    transfer(target.clone());
    client.put_kv(0..4, super::i_to_key, super::i_to_val);
    for index in [2, 1] {
        let voter = peer(&nodes[index].0);
        transfer(voter.clone());
        let mut reader = cluster.new_client();
        assert_eq!(reader.verify_data_with_ref_store(), (4, 0));
        assert!(is_leader(voter.store_id));
    }
    let leader = if kill_leader {
        target.clone()
    } else {
        peer(&nodes[1].0)
    };
    transfer(leader.clone());
    let mut client = cluster.new_client();
    client.put_kv(4..8, super::i_to_key, super::i_to_val);

    // A successful write proves only a quorum. Before arming the one-shot
    // prewrite, require each actual peer to read the last committed setup
    // key. A stale leader hint or a still-pending follower cannot satisfy it.
    let probe = super::i_to_key(7);
    let mut get = GetRequest::default();
    get.set_context(client.new_rpc_ctx(region.id, &probe).unwrap());
    get.set_key(probe);
    get.set_version(client.get_ts().into_inner());
    let expected = super::i_to_val(7);
    for (addr, ..) in &nodes {
        let voter = peer(addr);
        let rpc = client.get_kv_client(voter.store_id);
        get.mut_context().set_peer(voter.clone());
        get.mut_context().set_replica_read(voter != leader);
        assert!(
            try_wait(
                || rpc
                    .kv_get_opt(&get, CallOption::default().timeout(Duration::from_secs(2)))
                    .is_ok_and(|r| !r.has_region_error()
                        && !r.has_error()
                        && r.get_value() == expected),
                30,
            ),
            "voter {} did not apply the setup transaction",
            voter.store_id
        );
    }
    let (_, file, process) = &mut nodes[0];
    let mut client = cluster.new_client();
    let ctx = client.new_rpc_ctx(region.id, key).unwrap();
    assert_eq!(ctx.get_peer(), &leader);
    assert!(is_leader(leader.store_id));
    let rpc = client.get_kv_client(ctx.get_peer().store_id);
    // This in-flight prewrite has no promised outcome. Only acknowledged
    // transactions belong to the reference set.
    let mut mutation = Mutation::default();
    mutation.set_key(key.to_vec());
    mutation.set_op(Op::Put);
    mutation.set_value(b"in-flight".to_vec());
    let mut req = PrewriteRequest::default();
    req.set_context(ctx);
    req.set_primary_lock(key.to_vec());
    req.set_start_version(client.get_ts().into_inner());
    req.set_lock_ttl(10_000);
    req.mut_mutations().push(mutation);
    let arm = file.with_extension(match fault {
        Fault::KillAfterPersist => "armed",
        Fault::SyncWriteError => "inject",
    });
    fs::write(&arm, []).unwrap();
    let pending = rpc.kv_prewrite_async(&req).unwrap();
    match fault {
        Fault::KillAfterPersist => {
            assert!(
                try_wait(|| file.with_extension("hit").exists(), 20),
                "prewrite did not reach the post-persist cut: {:?}",
                pending.now_or_never()
            );
            assert!(is_leader(req.get_context().get_peer().store_id));
            process.0.kill().unwrap();
            assert_eq!(process.0.wait().unwrap().signal(), Some(libc::SIGKILL));
        }
        Fault::SyncWriteError => {
            assert!(
                try_wait(|| process.0.try_wait().unwrap().is_some(), 30),
                "prewrite did not trigger fail-stop: {:?}",
                pending.now_or_never()
            );
            assert!(file.with_extension("attempt").exists());
            assert_eq!(process.0.wait().unwrap().code(), Some(1));
            let log = fs::read(&process.1).unwrap();
            assert!(
                String::from_utf8_lossy(&log).contains("injected synchronous WAL write failure")
            );
        }
    }
    fs::remove_file(arm).unwrap();

    // Force quorum progress during the outage. The original node must then
    // catch up, win leadership and serve both generations from its original disk.
    assert!(try_wait(
        || nodes[1..].iter().any(|n| is_leader(peer(&n.0).store_id)),
        30
    ));
    let mut client = cluster.new_client();
    client.put_kv(8..16, super::i_to_key, super::i_to_val);
    let (_, file, process) = &mut nodes[0];
    *process = StoreProcess::start(file);
    transfer(target);
    let mut client = cluster.new_client();
    assert_eq!(client.verify_data_with_ref_store(), (16, 0));
    client.put_kv(16..17, super::i_to_key, super::i_to_val);
    assert_eq!(client.verify_data_with_ref_store(), (17, 0));
}
