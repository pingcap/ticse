// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    fs,
    path::PathBuf,
    process::{self, Command, Stdio},
};

use dashmap::DashMap;
use kvengine::dfs::DFSConfig;
use serde_derive::Serialize;
use tikv_util::info;

pub struct TikvWorkers {
    bin_path: PathBuf,
    data_path: PathBuf,
    role: String, // cop-worker/tikv-worker/schema-manager/..
    servers: DashMap<u16 /* idx */, process::Child>,
}

impl TikvWorkers {
    pub fn new(bin_path: PathBuf, data_path: PathBuf, role: String) -> Self {
        Self {
            bin_path,
            data_path,
            role,
            servers: DashMap::new(),
        }
    }

    pub fn start(&self, idx: u16, dfs: DFSConfig, pd_endpoints: &[String]) {
        let data_dir = self
            .data_path
            .join(format!("tikv-worker-{}-{}", self.role, idx));
        let log_file = self
            .data_path
            .join(format!("tikv-worker-{}-{}.log", self.role, idx));
        let config_file = self
            .data_path
            .join(format!("tikv-worker-{}-{}.toml", self.role, idx));

        let config = TikvWorkerConfig {
            dfs,
            schema_manager: SchemaManagerConfig {
                dir: data_dir.to_str().unwrap().to_owned(),
                ..Default::default()
            },
        };
        let config_toml = toml::to_string(&config).unwrap();
        fs::write(&config_file, config_toml).unwrap();

        let mut cmd = Command::new(&self.bin_path);
        cmd.arg(format!("--config {}", config_file.display()))
            .arg(format!("--pd-endpoints {}", pd_endpoints.join(",")))
            .arg(format!("--log-file {}", log_file.display()));
        cmd.stdout(Stdio::null()).stderr(Stdio::null());
        info!("start tikv-worker"; "cmd" => ?cmd, "role" => &self.role);
        let child = cmd.spawn().unwrap();
        let old = self.servers.insert(idx, child);
        assert!(
            old.is_none(),
            "tikv-worker-{}-{} already started",
            self.role,
            idx
        );
    }

    pub fn stop(&self, idx: u16) {
        let (_, mut child) = self.servers.remove(&idx).unwrap();
        // TODO: gracefully kill by SIGINT
        child.kill().unwrap_or_else(|err| {
            panic!("TiFlash-{} has exited unexpectedly: {}", idx, err);
        })
    }

    pub fn stop_all(&self) {
        let all = self.get_all_indexes();
        for idx in all {
            self.stop(idx);
        }
    }

    fn get_all_indexes(&self) -> Vec<u16> {
        self.servers.iter().map(|kv| *kv.key()).collect::<Vec<_>>()
    }
}

#[derive(Default, Serialize)]
#[serde(rename_all = "snake_case")]
struct TikvWorkerConfig {
    dfs: DFSConfig,
    schema_manager: SchemaManagerConfig,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
struct SchemaManagerConfig {
    dir: String,
    schema_refresh_threshold: u64,
    enabled: bool,
    keyspace_refresh_interval: String,
}

impl Default for SchemaManagerConfig {
    fn default() -> Self {
        Self {
            dir: "".to_owned(),
            schema_refresh_threshold: 1,
            enabled: true,
            keyspace_refresh_interval: "3s".to_owned(),
        }
    }
}
