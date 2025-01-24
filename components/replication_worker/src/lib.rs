// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    fs,
    path::PathBuf,
    process::{Child, Command},
    sync::Arc,
};

use kvengine::dfs::{Dfs, S3Fs};
use merged_engine::{MergedEngine, MergedEngineConfig, MergedEngineContext};
use native_br::common::get_latest_backup_meta;
use pd_client::PdClient;
use security::SecurityConfig;
use serde_derive::{Deserialize, Serialize};
use tidb_query_datatype::codec::table::encode_row_key_prefix;
use tikv_util::{codec, info};

#[derive(Clone, Debug)]
pub struct ReplicationTask {
    pub keyspace_id: u32,
    pub table_ids: Vec<i64>,
    pub start_ts: u64,
}

impl ReplicationTask {
    pub fn new(keyspace_id: u32, table_ids: Vec<i64>, start_ts: u64) -> Self {
        ReplicationTask {
            keyspace_id,
            table_ids,
            start_ts,
        }
    }

    fn to_key_ranges(&self) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut key_ranges = vec![];
        let mut buf = api_version::ApiV2::get_keyspace_prefix_by_id(self.keyspace_id);
        let key_prefix_len = buf.len();
        buf.push(b'm');
        let schema_start = codec::bytes::encode_bytes(&buf);
        buf.truncate(key_prefix_len);
        buf.push(b'n');
        let schema_end = codec::bytes::encode_bytes(&buf);
        key_ranges.push((schema_start, schema_end));
        for &table_id in self.table_ids.iter() {
            buf.truncate(key_prefix_len);
            buf.extend_from_slice(&encode_row_key_prefix(table_id));
            let range_start = codec::bytes::encode_bytes(&buf);
            buf.truncate(key_prefix_len);
            buf.extend_from_slice(&encode_row_key_prefix(table_id + 1));
            let range_end = codec::bytes::encode_bytes(&buf);
            key_ranges.push((range_start, range_end));
        }
        key_ranges
    }
}

struct TaskProcess {
    task: ReplicationTask,
    key_ranges: Vec<(Vec<u8>, Vec<u8>)>,
    pd_process: Child,
    pd_addr: String,
    cdc_process: Child,
}

pub struct ReplicationWorker {
    data_dir: PathBuf,
    ctx: MergedEngineContext,
    config: ReplicationConfig,
    merged_engine: Option<MergedEngine>,

    tasks: HashMap<u32, TaskProcess>,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug, Default)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct ReplicationConfig {
    // used for local mode.
    pub pd_bin_path: String,
    pub cdc_bin_path: String,
    pub base_port: u16,

    // used for test.
    pub tidb_bin_path: String,

    // used for k8s mode.
    pub pd_sts_name: String,
    pub cdc_sts_name: String,

    pub merged_engine: MergedEngineConfig,
}

impl ReplicationConfig {
    pub fn override_from_env(&mut self) {
        Self::env_or_default("PD_BIN_PATH", &mut self.pd_bin_path);
        Self::env_or_default("CDC_BIN_PATH", &mut self.cdc_bin_path);
        Self::env_or_default("TIDB_BIN_PATH", &mut self.tidb_bin_path);
        Self::env_or_default("PD_STS_NAME", &mut self.pd_sts_name);
        Self::env_or_default("CDC_STS_NAME", &mut self.cdc_sts_name);
    }

    fn env_or_default(name: &str, val: &mut String) {
        if let Ok(v) = std::env::var(name) {
            *val = v;
        }
    }
}

impl ReplicationWorker {
    pub fn new(
        pd: Arc<dyn PdClient>,
        fs: Arc<S3Fs>,
        data_dir: String,
        security: SecurityConfig,
        config: ReplicationConfig,
    ) -> Self {
        let data_dir = PathBuf::from(data_dir);
        let merged_engine_dir = data_dir.join("merged_engine");
        let master_key = fs.get_runtime().block_on(security.new_master_key());
        let ctx = MergedEngineContext {
            pd,
            fs,
            local_dir: merged_engine_dir,
            security_config: Arc::new(security),
            config: config.merged_engine.clone(),
            master_key,
        };
        Self {
            data_dir,
            config,
            ctx,
            merged_engine: None,
            tasks: HashMap::new(),
        }
    }

    pub fn handle_new_task(&mut self, task: ReplicationTask) {
        if self.merged_engine.is_none() {
            let cluster_id = self.ctx.pd.get_cluster_id().unwrap();
            let runtime = self.ctx.fs.get_runtime();
            let cluster_backup = runtime
                .block_on(get_latest_backup_meta(&self.ctx.fs, cluster_id))
                .unwrap();
            self.merged_engine = Some(MergedEngine::new(self.ctx.clone(), cluster_backup));
        }
        let task_process = self.new_task_process(&task);
        self.tasks.insert(task.keyspace_id, task_process);
    }

    fn new_task_process(&mut self, task: &ReplicationTask) -> TaskProcess {
        let pd_process = self.start_local_pd(task.keyspace_id);
        let cdc_process = self.start_local_cdc(task.keyspace_id);
        TaskProcess {
            task: task.clone(),
            key_ranges: task.to_key_ranges(),
            pd_process,
            pd_addr: self.local_pd_client_addr(task.keyspace_id),
            cdc_process,
        }
    }

    fn start_local_pd(&mut self, keyspace_id: u32) -> Child {
        let data_dir = self.data_dir.join(format!("pd-{keyspace_id}"));
        let log_file = self.data_dir.join(format!("pd-{keyspace_id}.log"));
        let initial_cluster = format!(
            "pd=http://127.0.0.1:{}",
            self.local_pd_peer_port(keyspace_id)
        );
        let config_file = self.data_dir.join(format!("pd-{keyspace_id}.toml"));
        fs::write(&config_file, PD_CONFIG).unwrap();
        let mut cmd = Command::new(&self.config.pd_bin_path);
        cmd.arg(format!("--data-dir={}", data_dir.display()))
            .arg(format!("--log-file={}", log_file.display()))
            .arg(format!(
                "--client-urls={}",
                self.local_pd_client_addr(keyspace_id)
            ))
            .arg(format!(
                "--peer-urls={}",
                self.local_pd_peer_addr(keyspace_id)
            ))
            .arg(format!("--initial-cluster={}", initial_cluster))
            .arg(format!("--config={}", config_file.display()));
        info!("start pd-server"; "cmd" => ?cmd);
        cmd.spawn().unwrap()
    }

    fn local_pd_client_port(&self, keyspace_id: u32) -> u16 {
        self.config.base_port + keyspace_id as u16
    }

    fn local_pd_client_addr(&self, keyspace_id: u32) -> String {
        format!(
            "http://127.0.0.1:{}",
            self.local_pd_client_port(keyspace_id)
        )
    }

    fn local_pd_peer_port(&self, keyspace_id: u32) -> u16 {
        self.config.base_port + 1000 + keyspace_id as u16
    }

    fn local_pd_peer_addr(&self, keyspace_id: u32) -> String {
        format!("http://127.0.0.1:{}", self.local_pd_peer_port(keyspace_id))
    }

    fn start_local_cdc(&mut self, keyspace_id: u32) -> Child {
        let data_dir = self.data_dir.join(format!("cdc-{keyspace_id}"));
        let log_file = self.data_dir.join(format!("cdc-{keyspace_id}.log"));
        let mut cmd = Command::new(&self.config.cdc_bin_path);
        cmd.arg("server")
            .arg(format!(
                "--addr={}",
                self.local_cdc_server_addr(keyspace_id)
            ))
            .arg(format!("--log-file={}", log_file.display()))
            .arg(format!("--data-dir={}", data_dir.display()))
            .arg(format!("--pd={}", self.local_pd_client_addr(keyspace_id)));
        info!("start cdc-server"; "cmd" => ?cmd);
        cmd.spawn().unwrap()
    }

    fn local_cdc_server_port(&self, keyspace_id: u32) -> u16 {
        self.config.base_port + 2000 + keyspace_id as u16
    }

    fn local_cdc_server_addr(&self, keyspace_id: u32) -> String {
        format!(
            "http://127.0.0.1:{}",
            self.local_cdc_server_port(keyspace_id)
        )
    }
}

const PD_CONFIG: &str = r#"
[replication]
max-replicas = 1
"#;
