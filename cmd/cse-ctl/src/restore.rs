// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use clap::{Args, Subcommand};
use cloud_server::TiKVServer;
use etcd_client::{Compare, CompareOp, Txn, TxnOp};
use grpcio::{EnvBuilder, Environment};
use kvengine::dfs::{DFSConfig, DFS, S3FS};
use pd_client::PdClient;
use protobuf::Message;
use raft_log_engine::RaftEngineConfig;
use rfenginepb::ClusterBackupMeta;
use security::{SecurityConfig, SecurityManager};
use slog_global::{error, info};
use tempdir::TempDir;
use tikv::config::TiKvConfig;

use crate::{
    common::{
        create_pd_client, generate_etcd_connect_opt, get_keyspace_range,
        send_request_to_pd_restful, KeyspaceMeta,
    },
    restore::Commands::{Keyspace, Tikv, PD},
};

const PD_ROOT_PATH: &str = "/pd";
const PD_CLUSTER_ID_PATH: &str = "/pd/cluster_id";
const MAX_TXN_OPTS: usize = 128; // Default configuration in etcd server.

#[derive(Args)]
pub struct RestoreCommand {
    #[clap(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Restore TiKV raft store data.
    Tikv(RestoreTiKVArgs),
    /// Restore PD meta data.
    PD(RestorePDArgs),
    /// Restore Keyspace data.
    Keyspace(RestoreKeyspaceArgs),
}

#[derive(Args)]
struct RestoreTiKVArgs {
    /// The path of the config file.
    #[clap(long)]
    pub config: PathBuf,
    /// The name of the backup file.
    #[clap(long)]
    pub name: String,
    /// The local path to load store files.
    #[clap(long)]
    pub path: String,
    /// The store id to restore.
    #[clap(long)]
    pub store_id: u64,
}

#[derive(Args)]
struct RestorePDArgs {
    /// The path of the config file.
    #[clap(long)]
    pub config: PathBuf,
    /// The name of the backup file.
    #[clap(long)]
    pub name: String,
}

#[derive(Args)]
struct RestoreKeyspaceArgs {
    /// The path of the config file.
    #[clap(long)]
    pub config: PathBuf,
    /// The name of the backup file.
    #[clap(long)]
    pub name: String,
    /// The keyspace to restore.
    #[clap(long)]
    pub keyspace_name: String,
    /// The local working path for temporary files during restore.
    #[clap(long)]
    pub working_path: Option<String>,
}

pub(crate) fn execute_restore_command(cmd: RestoreCommand) {
    match cmd.command {
        Tikv(args) => execute_restore_tikv(args),
        PD(args) => execute_restore_pd(args),
        Keyspace(args) => execute_restore_keyspace(args),
    }
}

fn execute_restore_tikv(args: RestoreTiKVArgs) {
    let result = std::fs::read(args.config);
    if result.is_err() {
        error!("failed to read config file {:?}", result.unwrap_err());
        return;
    }
    let data = result.unwrap();
    let config: RestoreConfig = toml::from_slice(&data).unwrap();
    let (cluster_backup, s3fs) = get_cluster_backup_meta(&config, args.name);
    if args.store_id > 0 {
        rfengine::restore(
            Arc::new(s3fs),
            &cluster_backup,
            args.store_id,
            &PathBuf::from(&args.path),
        );
    }
}

fn execute_restore_pd(args: RestorePDArgs) {
    let result = std::fs::read(args.config);
    if result.is_err() {
        panic!("failed to read config file {:?}", result.unwrap_err());
    }
    let data = result.unwrap();
    let config: RestoreConfig = toml::from_slice(&data).unwrap();
    let (cluster_backup, _) = get_cluster_backup_meta(&config, args.name);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(restore_pd_keyspace_meta(&config, &cluster_backup));
}

fn execute_restore_keyspace(args: RestoreKeyspaceArgs) {
    let config: RestoreConfig = match std::fs::read(args.config) {
        Ok(data) => toml::from_slice(&data).unwrap(),
        Err(err) => {
            error!("failed to read config file {:?}", err);
            return;
        }
    };
    let working_path = match args.working_path {
        Some(p) => TempDir::new_in(p, "tenant-restore"),
        None => TempDir::new("tenant-restore"),
    }
    .unwrap();
    let path = working_path.into_path();

    let pd_client = Arc::new(create_pd_client(&config.security, &config.pd));

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()
        .unwrap();

    let keyspace_query = format!("pd/api/v2/keyspaces/{}", args.keyspace_name);
    let keyspace_id = match runtime.block_on(send_request_to_pd_restful(
        keyspace_query,
        &config.pd,
        &config.security,
    )) {
        Ok(resp) => {
            let keyspace: KeyspaceMeta = serde_json::from_slice(&resp).unwrap();
            info!("keyspace: {:?}", keyspace);
            keyspace.id
        }
        Err(err) => {
            error!("query keyspace error: {}", err);
            return;
        }
    };
    let (start_key, end_key) = get_keyspace_range(keyspace_id);
    info!("keyspace range: [{:?}, {:?})", start_key, end_key);

    let (cluster_backup, s3fs) = get_cluster_backup_meta(&config, args.name);
    let dfs = Arc::new(s3fs);
    let cluster = RestoreCluster::new(&cluster_backup, path, pd_client, dfs);

    // flush mem-table to S3
    // let mut tasks = Vec::with_capacity(cluster_backup.stores.len());
    // for store in &cluster_backup.stores {
    //     let cluster_backup = cluster_backup.clone();
    //     let pd_client = pd_client.clone();
    //     let path = working_path.path().join(store.get_store_id().to_string());
    //     tasks.push(runtime.spawn(flush_keyspace_mem_table(
    //         store.get_store_id(),
    //         cluster_backup,
    //         s3fs.clone(),
    //         pd_client,
    //         path,
    //     )));
    // }
    //
    // runtime.block_on(futures::future::join_all(tasks));

    // replace peers

    // truncate ts

    // untag deleted S3 files
}

fn get_cluster_backup_meta(config: &RestoreConfig, name: String) -> (ClusterBackupMeta, S3FS) {
    let dfs_conf = config.dfs.clone();
    let backup_key = format!("{}/backup/{}", dfs_conf.prefix, name);
    let s3fs = S3FS::new(
        dfs_conf.prefix,
        dfs_conf.s3_endpoint,
        dfs_conf.s3_key_id,
        dfs_conf.s3_secret_key,
        dfs_conf.s3_region,
        dfs_conf.s3_bucket,
    );
    let runtime = s3fs.get_runtime();
    let data = runtime.block_on(s3fs.get_object(backup_key, name)).unwrap();
    let mut cluster_backup = ClusterBackupMeta::new();
    cluster_backup.merge_from_bytes(&data).unwrap();
    println!(
        "Restore cluster_id {}, alloc_id {}, backup_ts {}, safe_ts {}, store cnt {}",
        cluster_backup.cluster_id,
        cluster_backup.alloc_id,
        cluster_backup.backup_ts,
        cluster_backup.safe_ts,
        cluster_backup.stores.len()
    );
    (cluster_backup, s3fs)
}

// Mainly ref `recoverFromNewPDCluster` in `pd-recover`.
async fn restore_pd_keyspace_meta(config: &RestoreConfig, meta: &ClusterBackupMeta) {
    let option = generate_etcd_connect_opt(&config.security).unwrap();
    let mut etcd_client = etcd_client::Client::connect(&config.pd.endpoints, Some(option))
        .await
        .unwrap();
    let mut txn_opts = Vec::with_capacity(4);
    let root_path = format!("{}/{}", PD_ROOT_PATH, meta.cluster_id);
    // recover cluster_id
    txn_opts.push(TxnOp::put(
        PD_CLUSTER_ID_PATH.as_bytes().to_vec(),
        meta.cluster_id.to_be_bytes().to_vec(),
        None,
    ));
    // recover alloc id
    let alloc_id_path = format!("{}/{}", root_path, "alloc_id");
    txn_opts.push(TxnOp::put(
        alloc_id_path.as_bytes().to_vec(),
        meta.alloc_id.to_be_bytes().to_vec(),
        None,
    ));
    // recover meta of cluster
    let cluster_raft_path = format!("{}/{}", root_path, "raft");
    let cluster_meta = kvproto::metapb::Cluster {
        id: meta.cluster_id,
        ..Default::default()
    };
    txn_opts.push(TxnOp::put(
        cluster_raft_path.as_bytes().to_vec(),
        cluster_meta.write_to_bytes().unwrap(),
        None,
    ));
    // set raft bootstrap time
    let raft_bootstrap_time_path = format!(
        "{}/{}/{}",
        cluster_raft_path, "status", "raft_bootstrap_time"
    );
    let cur_nano = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64;
    txn_opts.push(TxnOp::put(
        raft_bootstrap_time_path.as_bytes().to_vec(),
        cur_nano.to_be_bytes().to_vec(),
        None,
    ));
    let resp = etcd_client
        .txn(
            Txn::new()
                .when(
                    &[Compare::create_revision(
                        cluster_raft_path,
                        CompareOp::Equal,
                        0,
                    )][..],
                )
                .and_then(txn_opts),
        )
        .await
        .unwrap();
    if !resp.succeeded() {
        panic!(
            "Failed to restore pd keyspace meta, please JUST start new pd-server(s) without tikv nodes."
        );
    }
    // recover key space meta
    let meta_cnt = meta.keyspace_meta.len();
    let mut txn_opts = Vec::with_capacity(std::cmp::min(meta_cnt, MAX_TXN_OPTS));
    let mut idx = 0;
    for (key, value) in &meta.keyspace_meta {
        txn_opts.push(TxnOp::put(key.to_owned(), value.to_owned(), None));
        idx += 1;
        if txn_opts.len() == MAX_TXN_OPTS || idx == meta_cnt {
            // There is no batch put interface now, use txn to do batch.
            let batch_cnt = txn_opts.len();
            let resp = etcd_client
                .txn(Txn::new().and_then(txn_opts))
                .await
                .unwrap();
            if !resp.succeeded() {
                panic!(
                    "Fail to restore pd meta, cur idx {} batch {} total {}",
                    idx - batch_cnt,
                    batch_cnt,
                    meta_cnt
                );
            }
            txn_opts = Vec::with_capacity(std::cmp::min(meta_cnt - idx, MAX_TXN_OPTS));
        }
    }
    info!(
        "Restore PD {} meta data(revision: {}) of cluster {} successfully",
        meta_cnt, meta.meta_revision, meta.cluster_id
    );
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug, Default)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct RestoreConfig {
    pub pd: pd_client::Config,
    pub security: SecurityConfig,
    pub dfs: DFSConfig,
}

struct RestoreCluster {
    // store_id -> server.
    servers: HashMap<u64, TiKVServer>,
    path: PathBuf,
    pd_client: Arc<dyn PdClient>,
    dfs: Arc<S3FS>,
    env: Arc<Environment>,
    security_mgr: Arc<SecurityManager>,
}

impl RestoreCluster {
    pub fn new(
        cluster_backup: &ClusterBackupMeta,
        path: PathBuf,
        pd_client: Arc<dyn PdClient>,
        dfs: Arc<S3FS>,
    ) -> RestoreCluster {
        let mut cluster = Self {
            servers: HashMap::default(),
            path,
            pd_client,
            dfs,
            env: Arc::new(EnvBuilder::new().cq_count(2).build()),
            security_mgr: Arc::new(SecurityManager::new(&Default::default()).unwrap()),
        };
        for store in &cluster_backup.stores {
            cluster.setup_store(store.get_store_id(), cluster_backup);
        }
        cluster
    }

    pub fn setup_store(&mut self, store_id: u64, cluster_backup: &ClusterBackupMeta) {
        let store_path = self.path.join(store_id.to_string());
        let raft_config = RaftEngineConfig::default();
        let raft_db_path = store_path.join("raft");
        rfengine::restore(
            self.dfs.clone(),
            cluster_backup,
            store_id,
            raft_db_path.as_path(),
        );

        let config = self.new_config(store_path.as_path(), raft_db_path.as_path());
        let mut server = TiKVServer::setup(
            config,
            self.security_mgr.clone(),
            self.env.clone(),
            self.pd_client.clone(),
            self.dfs.clone(),
        );
        self.servers.insert(store_id, server);
    }

    fn new_config(&self, base_dir: &Path, raft_db_path: &Path) -> TiKvConfig {
        let mut config = TiKvConfig::default();
        config.storage.data_dir = base_dir.to_str().unwrap().to_string();
        config.raft_store.raftdb_path = raft_db_path.to_str().unwrap().to_string();
        config.dfs.zstd_compression_level = "3".to_string();
        // config.raft_engine.mut_config().dir = ;
        // config.dfs = dfs_config.clone();
        config
    }

    pub fn flush_mem_table(&mut self, store_id: u64) {
        let server = self.servers.get_mut(&store_id).unwrap();
        let rf_engine = server.get_raft_engine();
        rf_engine.get_last_index()
        let kv_engine = server.get_kv_engine();
        let region_peers = rf_engine.get_region_peer_map();
        for (region_id, peer_id) in region_peers {
            if region_id == 0
                continue;
        }
        kv_engine
    }
}

// async fn flush_keyspace_mem_table(
//     store_id: u64,
//     cluster_backup: ClusterBackupMeta,
//     s3fs: S3FS,
//     pd_client: Arc<dyn PdClient>,
//     path: PathBuf,
// ) {
//     let engines = init_raw_engines(pd_client, s3fs, path);
// }
