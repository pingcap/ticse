// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{fs, ops, path::PathBuf, process, process::Command, sync::Arc};

use dashmap::DashMap;
use serde_derive::Serialize;
use tempfile::TempDir;

const PD_PORT_ENV_KEY: &str = "PD_PORT";
const PD_PORT_DEFAULT: u16 = 2379;
const TIDB_PORT_ENV_KEY: &str = "TIDB_PORT";
const TIDB_PORT_DEFAULT: u16 = 4000;
const TIDB_STATUS_PORT_ENV_KEY: &str = "TIDB_STATUS_PORT";
const TIDB_STATUS_PORT_DEFAULT: u16 = 10080;

#[derive(Clone)]
pub struct TidbCluster {
    inner: Arc<TidbClusterCore>,
}

impl ops::Deref for TidbCluster {
    type Target = TidbClusterCore;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl TidbCluster {
    pub fn new(pd_bin: PathBuf, tidb_bin: PathBuf, pre_alloc_keyspaces: u16) -> Self {
        let base_path = tempfile::Builder::new().prefix("tc_").tempdir().unwrap();
        let pd_port_base = std::env::var(PD_PORT_ENV_KEY)
            .map(|s| s.parse().unwrap())
            .unwrap_or(PD_PORT_DEFAULT);
        let tidb_port_base = std::env::var(TIDB_PORT_ENV_KEY)
            .map(|s| s.parse().unwrap())
            .unwrap_or(TIDB_PORT_DEFAULT);
        let tidb_status_port_base = std::env::var(TIDB_STATUS_PORT_ENV_KEY)
            .map(|s| s.parse().unwrap())
            .unwrap_or(TIDB_STATUS_PORT_DEFAULT);
        let inner = TidbClusterCore {
            pd_bin,
            tidb_bin,
            data_path: base_path,
            pd_port_base,
            pd_procs: DashMap::new(),
            pre_alloc_keyspaces,
            tidb_port_base,
            tidb_status_port_base,
            tidb_procs: DashMap::new(),
        };

        Self {
            inner: Arc::new(inner),
        }
    }
}

pub struct TidbClusterCore {
    pd_bin: PathBuf,
    tidb_bin: PathBuf,
    data_path: TempDir,

    pd_port_base: u16,
    pd_procs: DashMap<u16 /* idx */, process::Child>,
    pre_alloc_keyspaces: u16,

    tidb_port_base: u16,
    tidb_status_port_base: u16,
    tidb_procs: DashMap<u16 /* idx */, process::Child>,
}

impl TidbClusterCore {
    pub fn start_pd(&self, idx: u16) {
        let data_dir = self.data_path.path().join(format!("pd-{idx}"));
        let log_file = self.data_path.path().join(format!("pd-{idx}.log"));
        let (client_port, peer_port) = self.pd_port(idx);

        let config_file = self.data_path.path().join(format!("pd-{idx}.toml"));
        let config = PdConfig {
            keyspace: PdConfigKeyspace {
                pre_alloc: (1..=self.pre_alloc_keyspaces)
                    .map(|i| Self::keyspace_name(i))
                    .collect(),
            },
            ..Default::default()
        };
        let toml = toml::to_string(&config).unwrap();
        fs::write(&config_file, toml).unwrap();

        let mut cmd = Command::new(&self.pd_bin);
        cmd.arg(format!("--name=pd-{}", idx))
            .arg(format!("--data-dir={}", data_dir.display()))
            .arg(format!("--log-file={}", log_file.display()))
            .arg(format!("--client-urls=http://127.0.0.1:{}", client_port))
            .arg(format!("--peer-urls=http://127.0.0.1:{}", peer_port))
            .arg(format!("--config={}", config_file.display()));
        let child = cmd.spawn().unwrap();
        let old = self.pd_procs.insert(idx, child);
        assert!(old.is_none(), "pd-{} already started", idx);
    }

    pub fn stop_pd(&self, idx: u16) {
        let (_, mut child) = self.pd_procs.remove(&idx).unwrap();
        // TODO: graceful kill
        child.kill().unwrap_or_else(|err| {
            panic!("pd-{} has exited unexpectedly: {}", idx, err);
        });
    }

    pub fn pd_endpoints(&self) -> Vec<String> {
        self.pd_procs
            .iter()
            .map(|kv| {
                let idx = *kv.key();
                let (client_port, _) = self.pd_port(idx);
                format!("http://127.0.0.1:{client_port}")
            })
            .collect()
    }

    fn pd_port(&self, idx: u16) -> (u16 /* client_port */, u16 /* peer_port */) {
        let client_port = self.pd_port_base + idx * 10;
        (client_port, client_port + 1)
    }

    fn tidb_port(&self, idx: u16) -> (u16 /* port */, u16 /* status_port */) {
        (self.tidb_port_base + idx, self.tidb_status_port_base + idx)
    }

    fn keyspace_name(idx: u16) -> String {
        format!("ks{idx}")
    }

    pub fn start_tidb(&self, idx: u16) {
        let pd_endpoints = self.pd_endpoints().join(",");
        let log_file = self.data_path.path().join(format!("tidb-{idx}.log"));
        let slow_log_file = self.data_path.path().join(format!("tidb-slow-{idx}.log"));
        let (port, status_port) = self.tidb_port(idx);

        let config_file = self.data_path.path().join(format!("tidb-{idx}.toml"));
        let config = TidbConfig {
            keyspace_name: Self::keyspace_name(idx),
        };
        let toml = toml::to_string(&config).unwrap();
        fs::write(&config_file, toml).unwrap();

        let mut cmd = Command::new(&self.tidb_bin);
        cmd.arg("-L=info")
            .arg("--store=tikv")
            .arg(format!("--path={}", pd_endpoints))
            .arg(format!("--port={}", port))
            .arg(format!("--status={}", status_port))
            .arg(format!("--log-file={}", log_file.display()))
            .arg(format!("--log-slow-query={}", slow_log_file.display()))
            .arg(format!("--config={}", config_file.display()));
        let child = cmd.spawn().unwrap();
        let old = self.tidb_procs.insert(idx, child);
        assert!(old.is_none(), "tidb-{} already started", idx);
    }

    pub fn stop_tidb(&self, idx: u16) {
        let (_, mut child) = self.tidb_procs.remove(&idx).unwrap();
        child.kill().unwrap_or_else(|err| {
            panic!("tidb-{} has exited unexpectedly: {}", idx, err);
        })
    }

    pub fn stop_all_tidb(&self) {
        let tidb_procs = self
            .tidb_procs
            .iter()
            .map(|kv| *kv.key())
            .collect::<Vec<_>>();
        for idx in tidb_procs {
            self.stop_tidb(idx);
        }
    }

    pub fn stop_all_pd(&self) {
        let pd_procs = self.pd_procs.iter().map(|kv| *kv.key()).collect::<Vec<_>>();
        for idx in pd_procs {
            self.stop_pd(idx);
        }
    }
}

#[derive(Default, Serialize)]
#[serde(rename_all = "kebab-case")]
struct PdConfig {
    replication: PdConfigReplication,
    keyspace: PdConfigKeyspace,
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
struct PdConfigReplication {
    max_replicas: usize,
}

impl Default for PdConfigReplication {
    fn default() -> Self {
        Self { max_replicas: 3 }
    }
}

#[derive(Default, Serialize)]
#[serde(rename_all = "kebab-case")]
struct PdConfigKeyspace {
    pre_alloc: Vec<String>,
}

#[derive(Default, Serialize)]
#[serde(rename_all = "kebab-case")]
struct TidbConfig {
    keyspace_name: String,
}
