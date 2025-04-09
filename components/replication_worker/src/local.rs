// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    fs,
    path::PathBuf,
    process::{Child, Command},
    sync::Arc,
};
use async_trait::async_trait;
use kvproto::{
    metapb,
    metapb::{NodeState, RegionEpoch},
};
use nix::{
    sys::signal::{kill, Signal},
    unistd::Pid,
};
use pd_client::PdClient;
use resolved_ts::Resolver;
use tikv_util::info;

use crate::{worker::new_task_pd_client, ReplicationWorkerConfig, TaskService, TaskStates, Result};

pub(crate) struct TaskLocalService {
    keyspace_id: u32,
    data_dir: PathBuf,
    conf: ReplicationWorkerConfig,
    pub(crate) states: TaskStates,
    pd_client: Option<Arc<dyn PdClient>>,
    resolver: Resolver,
}

impl TaskLocalService {
    pub(crate) fn new(
        keyspace_id: u32,
        data_dir: PathBuf,
        conf: &ReplicationWorkerConfig,
        states: TaskStates,
    ) -> Self {
        let pd_client: Option<Arc<dyn PdClient>> = if !states.pd_url.is_empty() {
            Some(new_task_pd_client(states.pd_url.clone()))
        } else {
            None
        };
        Self {
            keyspace_id,
            data_dir,
            conf: conf.clone(),
            states,
            pd_client,
            resolver: Resolver::new(0),
        }
    }

    fn start_local_pd(&self) -> Child {
        let name = format!("pd-{}", self.keyspace_id);
        let data_dir = self.data_dir.join(&name);
        fs::create_dir_all(&data_dir).unwrap();
        let log_file = self.data_dir.join(format!("{}.log", name));
        let initial_cluster = format!("pd={}", self.local_pd_peer_url());
        let config_file = self.data_dir.join(format!("{}.toml", name));
        fs::write(&config_file, crate::worker::PD_CONFIG).unwrap();
        let mut cmd = Command::new(&self.conf.pd_bin_path);
        cmd.arg("--name=pd")
            .arg(format!("--data-dir={}", data_dir.display()))
            .arg(format!("--log-file={}", log_file.display()))
            .arg(format!(
                "--client-urls={}",
                local_proc_url(self.local_pd_client_port()),
            ))
            .arg(format!("--peer-urls={}", self.local_pd_peer_url()))
            .arg(format!("--initial-cluster={}", initial_cluster))
            .arg(format!("--config={}", config_file.display()));
        info!("start pd-server"; "cmd" => ?cmd);
        cmd.spawn().unwrap()
    }

    fn start_local_cdc(&self, cdc_addr: &str, pd_url: &str) -> Child {
        let keyspace_id = self.keyspace_id;
        let data_dir = self.data_dir.join(format!("cdc-{keyspace_id}"));
        let log_file = self.data_dir.join(format!("cdc-{keyspace_id}.log"));
        let mut cmd = Command::new(&self.conf.cdc_bin_path);
        cmd.arg("server")
            .arg(format!("--addr={}", cdc_addr))
            .arg(format!("--log-file={}", log_file.display()))
            .arg(format!("--data-dir={}", data_dir.display()))
            .arg(format!("--pd={}", pd_url));
        info!("start cdc-server"; "cmd" => ?cmd);
        cmd.spawn().unwrap()
    }

    fn local_pd_peer_port(&self) -> u16 {
        self.conf.base_port + 1000 + self.keyspace_id as u16
    }

    fn local_pd_client_port(&self) -> u16 {
        self.conf.base_port + self.keyspace_id as u16
    }

    fn local_pd_peer_url(&self) -> String {
        local_proc_url(self.local_pd_peer_port())
    }

    fn local_cdc_server_port(&self) -> u16 {
        self.conf.base_port + 2000 + self.keyspace_id as u16
    }

    fn local_cdc_server_addr(&self) -> String {
        format!("127.0.0.1:{}", self.local_cdc_server_port())
    }

    fn start_local_tidb(&self) -> Child {
        let mut cmd = Command::new(&self.conf.tidb_bin_path);
        let keyspace_id = self.keyspace_id;
        let log_file = self.data_dir.join(format!("tidb-{keyspace_id}.log"));
        cmd.arg(format!("--P={}", self.local_tidb_port()))
            .arg(format!("--log-file={}", log_file.display()))
            .arg("--store=unistore")
            .arg(format!("--status={}", self.local_tidb_status_port()));
        info!("start local tidb-server"; "cmd" => ?cmd);
        cmd.spawn().unwrap()
    }

    fn local_tidb_port(&self) -> u16 {
        self.conf.base_port + 3000 + self.keyspace_id as u16
    }

    fn local_tidb_status_port(&self) -> u16 {
        self.conf.base_port + 4000 + self.keyspace_id as u16
    }

    fn kill_process(&self, pid: i32) -> Result<()> {
        if pid > 0 {
            let pid = Pid::from_raw(pid);
            kill(pid, Signal::SIGTERM)?;
        }
        Ok(())
    }
}

#[async_trait]
impl TaskService for TaskLocalService {
    async fn start(&mut self) -> Result<()> {
        let pd_child = self.start_local_pd();
        let pd_url = local_proc_url(self.local_pd_client_port());
        let pd_client = new_task_pd_client(pd_url.clone());
        let mut store = metapb::Store::new();
        store.set_id(self.conf.merged_engine.merged_store_id);
        store.set_node_state(NodeState::Serving);
        store.set_address(self.conf.grpc_addr.clone());
        store.set_version("7.5.0".to_string());
        let mut initial_region = metapb::Region::new();
        initial_region.set_id(1);
        let mut initial_peer = metapb::Peer::new();
        initial_peer.set_id(1);
        initial_peer.set_store_id(self.conf.merged_engine.merged_store_id);
        initial_region.set_peers(vec![initial_peer].into());
        let mut initial_epoch = RegionEpoch::new();
        initial_epoch.set_version(1);
        initial_epoch.set_conf_ver(1);
        initial_region.set_region_epoch(initial_epoch);
        pd_client.bootstrap_cluster(store, initial_region).unwrap();
        self.pd_client = Some(pd_client);
        let cdc_addr = self.local_cdc_server_addr();
        let cdc_process = self.start_local_cdc(&cdc_addr, &pd_url);
        let tidb_process = self.start_local_tidb();
        self.states.pd_url = pd_url;
        self.states.cdc_addr = cdc_addr;
        self.states.tidb_port = Some(self.local_tidb_port());
        self.states.pd_pid = pd_child.id() as i32;
        self.states.cdc_pid = cdc_process.id() as i32;
        self.states.tidb_pid = tidb_process.id() as i32;
        Ok(())
    }

    async fn destroy(&mut self) -> Result<()> {
        self.kill_process(self.states.pd_pid)?;
        self.kill_process(self.states.cdc_pid)?;
        if self.states.tidb_pid > 0 {
            self.kill_process(self.states.tidb_pid)?;
        }
        Ok(())
    }

    fn get_states(&self) -> &TaskStates {
        &self.states
    }

    fn get_states_mut(&mut self) -> &mut TaskStates {
        &mut self.states
    }

    fn get_pd_client(&self) -> Arc<dyn PdClient> {
        self.pd_client.as_ref().unwrap().clone()
    }

    fn get_resolver(&mut self) -> &mut Resolver {
        &mut self.resolver
    }
}

fn local_proc_addr(port: u16) -> String {
    format!("127.0.0.1:{}", port)
}

fn local_proc_url(port: u16) -> String {
    format!("http://{}", local_proc_addr(port))
}
