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

//! Rolling process upgrade on original disks, using two explicitly supplied
//! binaries.
use std::{
    fs,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use futures::executor::block_on;
use nix::{
    sys::signal::{Signal, kill},
    unistd::Pid,
};
use tikv_util::config::{ReadableDuration, ReadableSize};

use super::*;
use crate::{alloc_node_id_vec, oss::prepare_dfs};

struct Processes(Vec<Option<Child>>);

struct BackgroundWriter {
    running: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<crate::client::ClusterClient>>,
}

impl BackgroundWriter {
    fn finish(mut self) -> crate::client::ClusterClient {
        self.running.store(false, Ordering::Release);
        self.handle.take().unwrap().join().unwrap()
    }
}

impl Drop for BackgroundWriter {
    fn drop(&mut self) {
        self.running.store(false, Ordering::Release);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}
impl Processes {
    fn stop(&mut self, index: usize) {
        let mut child = self.0[index].take().unwrap();
        kill(Pid::from_raw(child.id() as i32), Signal::SIGTERM).unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                assert!(status.success(), "{}", status);
                break;
            }
            if Instant::now() > deadline {
                child.kill().unwrap();
                child.wait().unwrap();
                panic!("TiKV process did not exit");
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}
impl Drop for Processes {
    fn drop(&mut self) {
        for child in self.0.iter_mut().flatten() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn start(binary: &Path, config: &Path, log: &Path) -> Child {
    Command::new(binary)
        .arg("--config")
        .arg(config)
        .arg("--log-file")
        .arg(log)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap()
}

// c8871780ff predates Raft log export, L0 compression, per-keyspace IA cache
// isolation and columnar GC. Only strip known keys for the legacy binary.
fn write_config(path: &Path, cfg: &TikvConfig, legacy: bool) {
    let mut config = toml::Value::try_from(cfg).unwrap();
    if legacy {
        let raft = config.get_mut("raftstore").unwrap().as_table_mut().unwrap();
        for name in [
            "io-worker-keyspace-fairness",
            "raft-log-export-compression-type",
            "raft-log-export-pending-size-limit",
            "raft-log-export-region-size-limit",
        ] {
            raft.remove(name);
        }
        let kv = config.get_mut("kvengine").unwrap().as_table_mut().unwrap();
        kv.remove("enable-l0-lz4-compression");
        kv.remove("enable-columnar-gc");
        kv.get_mut("ia")
            .unwrap()
            .as_table_mut()
            .unwrap()
            .remove("keyspace-isolation");
    }
    fs::write(path, toml::to_string(&config).unwrap()).unwrap();
}

#[test]
#[ignore = "requires RAFT_IO_UPGRADE_OLD_BIN and RAFT_IO_UPGRADE_NEW_BIN"]
fn test_raft_io_rolling_upgrade_and_original_disk_rollback() {
    let old = PathBuf::from(std::env::var("RAFT_IO_UPGRADE_OLD_BIN").unwrap());
    let new = PathBuf::from(std::env::var("RAFT_IO_UPGRADE_NEW_BIN").unwrap());
    assert_ne!(
        fs::canonicalize(&old).unwrap(),
        fs::canonicalize(&new).unwrap()
    );
    let work_dir = std::env::var_os("RAFT_IO_UPGRADE_EVIDENCE_DIR").map(PathBuf::from);
    let temporary = tempfile::tempdir().unwrap();
    let work = work_dir.as_deref().unwrap_or_else(|| temporary.path());
    fs::create_dir_all(work).unwrap();
    let (_objects, _server, dfs) = prepare_dfs("raft-io-upgrade");
    let mut cluster = ServerClusterBuilder::new(vec![], |_, _| {})
        .pd_server_cnt(1)
        .build();
    let pd = cluster.get_pd_client();
    let ids = alloc_node_id_vec(3);
    let mut configs = vec![];
    let mut files = vec![];
    for &id in &ids {
        let mut cfg = new_test_config(cluster.data_dir(), id, 3, 0.1);
        cfg.pd.endpoints = cluster.pd.endpoints().unwrap().to_vec();
        cfg.dfs = dfs.clone();
        cfg.rfengine.target_file_size = ReadableSize::mb(16);
        cfg.rfengine.rlog_file_size = ReadableSize(rfengine::engine::MIN_RLOG_FILE_SIZE);
        cfg.raft_store.io_worker_keyspace_fairness = false;
        cfg.raft_store.raft_worker_max_batch_size = ReadableSize::kb(512);
        cfg.raft_store.disk_hang_timeout = None;
        cfg.raft_store.cold_region.policy = rfstore::store::ColdRegionPolicy::Disabled;
        cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::secs(60);
        let file = work.join(format!("{id}.toml"));
        write_config(&file, &cfg, true);
        configs.push(cfg);
        files.push(file);
    }
    pd.disable_default_operator();
    let mut processes = Processes(vec![None, None, None]);
    for (index, &id) in ids.iter().enumerate() {
        processes.0[index] = Some(start(
            &old,
            &files[index],
            &work.join(format!("old-{id}.log")),
        ));
        cluster.add_external_voter(&configs[index].server.addr, index + 1);
    }
    let stores = pd.get_all_stores(false).unwrap();
    cluster.connect_external_stores(&stores);
    let mut client = cluster.new_client();
    client.put_kv(
        0..20,
        |i| format!("xupgrade-{i:03}").into_bytes(),
        |i| format!("before-{i}").into_bytes(),
    );
    client.split(b"xupgrade-010");
    cluster.wait_region_replicated(b"xupgrade-000", 3);
    cluster.wait_region_replicated(b"xupgrade-019", 3);

    let running = Arc::new(AtomicBool::new(true));
    let mut writer = cluster.new_client();
    let keep_writing = running.clone();
    let write_gate = Arc::new(Mutex::new(()));
    let writer_gate = write_gate.clone();
    let handle = std::thread::spawn(move || {
        let mut generation = 0u64;
        while keep_writing.load(Ordering::Acquire) {
            let _guard = writer_gate.lock().unwrap();
            writer.put_kv(
                0..20,
                |i| format!("xupgrade-{i:03}").into_bytes(),
                |i| format!("generation-{generation}-{i}").into_bytes(),
            );
            generation += 1;
            drop(_guard);
            std::thread::sleep(Duration::from_millis(20));
        }
        writer
    });
    // Stop and join the writer before the processes and mock PD on all exits.
    let background = BackgroundWriter {
        running: running.clone(),
        handle: Some(handle),
    };
    for (stage, binary, fair) in [
        ("upgrade", new.as_path(), false),
        ("fair", new.as_path(), true),
        ("disable", new.as_path(), false),
        ("rollback", old.as_path(), false),
    ] {
        for index in 0..3 {
            processes.stop(index);
            configs[index].raft_store.io_worker_keyspace_fairness = fair;
            write_config(&files[index], &configs[index], stage == "rollback");
            let check = Command::new(binary)
                .arg("--config-check")
                .arg("--config")
                .arg(&files[index])
                .output()
                .unwrap();
            assert!(
                check.status.success(),
                "{stage}: {}",
                String::from_utf8_lossy(&check.stderr)
            );
            processes.0[index] = Some(start(
                binary,
                &files[index],
                &work.join(format!("{stage}-{}.log", ids[index])),
            ));
            let leader_store = stores
                .iter()
                .find(|s| s.address == configs[index].server.addr)
                .unwrap()
                .id;
            for key in [b"xupgrade-000".as_slice(), b"xupgrade-019".as_slice()] {
                let region = client.get_region_by_key(key);
                let peer = region
                    .peers
                    .iter()
                    .find(|p| p.store_id == leader_store)
                    .unwrap()
                    .clone();
                pd.transfer_leader(region.id, peer.clone(), vec![peer.clone()]);
                assert!(
                    try_wait(
                        || {
                            block_on(pd.get_region_leader_by_id(region.id)).is_ok_and(|leader| {
                                leader.is_some_and(|(_, leader)| leader == peer)
                            })
                        },
                        30
                    ),
                    "leader transfer after process recovery failed"
                );
            }
            {
                let _guard = write_gate.lock().unwrap();
                assert_eq!(client.verify_data_with_ref_store(), (20, 0));
            }
            println!(
                "{stage}: node={} store={leader_store} leader and data verified",
                ids[index]
            );
        }
    }
    running.store(false, Ordering::Release);
    let mut writer = background.finish();
    assert_eq!(writer.verify_data_with_ref_store(), (20, 0));
    // Reopen every original disk once more under the old version.
    for index in 0..3 {
        processes.stop(index);
        processes.0[index] = Some(start(
            &old,
            &files[index],
            &work.join(format!("reopen-{}.log", ids[index])),
        ));
    }
    let mut reader = cluster.new_client();
    reader.put_kv(
        20..40,
        |i| format!("xupgrade-{i:03}").into_bytes(),
        |i| format!("after-{i}").into_bytes(),
    );
    assert_eq!(reader.verify_data_with_ref_store(), (40, 0));
    for index in 0..3 {
        processes.stop(index);
    }
}
