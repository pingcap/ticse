// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    fs,
    path::PathBuf,
    process,
    process::{Command, ExitStatus},
    sync::Arc,
    time::Duration,
};

use dashmap::DashMap;
use hyper::Method;
use nix::sys::signal::Signal;
use security::{RestfulClient, SecurityConfig, SecurityManager};
use tikv::config::TikvConfig;
use tikv_util::{box_err, info};

use crate::{
    new_test_config,
    tidb::{check_binary, send_signal_to_child},
    try_wait_result_async,
};

pub struct TikvServers {
    bin_path: PathBuf,
    data_path: PathBuf,
    working_path: PathBuf,
    nodes_count: usize,
    security_mgr: Arc<SecurityManager>,
    confs: HashMap<u16 /* node_id */, TikvConfig>,
    children: DashMap<u16 /* node_id */, process::Child>,
}

impl TikvServers {
    pub fn new(
        bin_path: PathBuf,
        data_path: PathBuf,
        working_path: PathBuf,
        nodes_count: usize,
        security_conf: &SecurityConfig,
    ) -> Self {
        check_binary("tikv_server", &bin_path);
        let security_mgr = Arc::new(SecurityManager::new(security_conf).unwrap());
        Self {
            bin_path,
            data_path,
            working_path,
            nodes_count,
            security_mgr,
            confs: Default::default(),
            children: Default::default(),
        }
    }

    pub fn configs(&self) -> &HashMap<u16 /* node_id */, TikvConfig> {
        &self.confs
    }

    pub fn start_node<F>(&mut self, node_id: u16, update_conf: F)
    where
        F: Fn(u16, &mut TikvConfig),
    {
        let mut config = if let Some(config) = self.confs.remove(&node_id) {
            config
        } else {
            new_test_config(&self.data_path, node_id, self.nodes_count)
        };
        update_conf(node_id, &mut config);
        self.confs.insert(node_id, config.clone());

        fs::create_dir_all(&config.storage.data_dir).unwrap();

        let log_file = self.working_path.join(format!("tikv-{node_id}.log"));
        let config_file = self.working_path.join(format!("tikv-{node_id}.toml"));
        let toml = toml::to_string(&config).unwrap();
        fs::write(&config_file, toml).unwrap();

        let mut cmd = Command::new(&self.bin_path);
        cmd.arg(format!("--config={}", config_file.display()))
            .arg(format!("--log-file={}", log_file.display()));
        info!("start tikv-server"; "cmd" => ?cmd);
        let child = cmd.spawn().unwrap();
        let old = self.children.insert(node_id, child);
        assert!(old.is_none(), "tikv-{} already started", node_id);
    }

    pub fn stop_node(&self, node_id: u16) -> ExitStatus {
        let (_, mut child) = self.children.remove(&node_id).unwrap();
        send_signal_to_child(&child, Signal::SIGTERM).unwrap();
        child.wait().unwrap()
    }

    pub fn get_all_nodes(&self) -> Vec<u16> {
        self.children.iter().map(|r| *r.key()).collect()
    }

    pub fn get_status_client(&self, node_id: u16) -> StatusClient {
        let endpoint = self.confs.get(&node_id).unwrap().server.status_addr.clone();
        StatusClient::new(endpoint, self.security_mgr.clone())
    }

    pub async fn must_healthy(&self, node_id: u16, timeout: Duration) {
        let cli = self.get_status_client(node_id);
        try_wait_result_async(
            || {
                let cli = cli.clone();
                Box::pin(async move {
                    match cli.status().await {
                        Ok(_) => Ok(()),
                        Err(err) => {
                            let err = Err(format!("check TiKV status failed: {err:?}"));
                            info!("{err:?}");
                            err
                        }
                    }
                })
            },
            timeout.as_secs() as usize,
        )
        .await
        .unwrap_or_else(|err| panic!("wait TiKV-{} healthy timeout: {:?}", node_id, err));
        info!("TiKV-{node_id} is ready");
    }

    pub async fn must_all_healthy(&self) {
        let all_nodes = self.get_all_nodes();
        for node_id in all_nodes {
            self.must_healthy(node_id, Duration::from_secs(10)).await;
        }
    }
}

const STATUS_PATH: &str = "status";

/// TidbControl provides access to HTTP APIs of TiDB, which are not included in
/// gRPC interface. It's also expected to act like the tool `tidb-ctl`.
#[derive(Clone)]
pub struct StatusClient {
    client: RestfulClient,
}

impl StatusClient {
    pub fn new(endpoint: String, security_mgr: Arc<SecurityManager>) -> Self {
        let client = RestfulClient::new("tikv-status-cli", vec![endpoint], security_mgr).unwrap();
        Self { client }
    }

    pub async fn status(&self) -> crate::tidb::Result<()> {
        let resp = self.client.request(STATUS_PATH, Method::GET, None).await;
        match resp {
            Ok(status) => {
                info!("tikv-status-cli: status: {:?}", status);
                Ok(())
            }
            Err(e) => Err(box_err!("tikv-status-cli: check status failed: {:?}", e)),
        }
    }
}
