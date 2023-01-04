// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::Arc,
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use clap::{Args, Subcommand};
use cloud_server::TiKVServer;
use etcd_client::{Compare, CompareOp, Txn, TxnOp};
use kvengine::{
    dfs::{DFSConfig, DFS, S3FS},
    IDVer, ShardStats, ShardTag,
};
use pd_client::PdClient;
use protobuf::Message;
use rfenginepb::ClusterBackupMeta;
use rfstore::store::{Engines, StoreMsg, StoreMsg::GenerateEngineChangeSet};
use security::SecurityConfig;
use slog_global::{error, info};
use tempdir::TempDir;
use tikv::config::TiKvConfig;
use tikv_util::{mpsc, time::Instant};

use crate::{
    common::{
        create_pd_client, generate_etcd_connect_opt, get_keyspace_range,
        send_request_to_pd_restful, KeyspaceMeta,
    },
    restore::Commands::{Keyspace, Tikv, PD},
    unsafe_recover::collect_prefix_regions,
};

const PD_ROOT_PATH: &str = "/pd";
const PD_CLUSTER_ID_PATH: &str = "/pd/cluster_id";
const PD_KEYSPACE_PATH: &str = "/pd/api/v2/keyspaces";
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
    #[clap(long, default_value = "")]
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
    #[clap(long, default_value = "")]
    pub config: PathBuf,
    /// The name of the backup file.
    #[clap(long)]
    pub name: String,
    /// PD endpoints, use `,` to separate multiple PDs
    #[clap(long, default_value_t = String::new())]
    pub pd: String,
    /// Path of file that contains list of trusted SSL CAs
    #[clap(long, default_value = "")]
    pub cacert: PathBuf,
    /// Path of file that contains X509 certificate in PEM format
    #[clap(long, default_value = "")]
    pub cert: PathBuf,
    /// Path of file that contains X509 key in PEM format
    #[clap(long, default_value = "")]
    pub key: PathBuf,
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
        Keyspace(args) => execute_restore_keyspace(args).expect("restore keyspace"),
    }
}

fn execute_restore_tikv(args: RestoreTiKVArgs) {
    let config = get_restore_tikv_config_from_args(&args);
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
    let config = get_restore_pd_config_from_args(&args);
    let (cluster_backup, _) = get_cluster_backup_meta(&config, args.name);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(restore_pd_keyspace_meta(&config, &cluster_backup));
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

fn get_restore_pd_config_from_args(args: &RestorePDArgs) -> RestoreConfig {
    let mut config = RestoreConfig::default();
    if args.config.exists() {
        let data = std::fs::read(args.config.clone()).expect("failed to read config file");
        config = toml::from_slice(&data).unwrap();
    }
    // override from args and ENV
    if !args.pd.is_empty() {
        config.pd.endpoints = args.pd.split(',').map(|x| x.to_owned()).collect();
    }
    if args.cacert.exists() {
        config.security.ca_path = args.cacert.to_str().unwrap().to_owned();
    }
    if args.cert.exists() {
        config.security.cert_path = args.cert.to_str().unwrap().to_owned();
    }
    if args.key.exists() {
        config.security.key_path = args.key.to_str().unwrap().to_owned();
    }
    config.dfs.override_from_env();
    config
}

fn get_restore_tikv_config_from_args(args: &RestoreTiKVArgs) -> RestoreConfig {
    let mut config = RestoreConfig::default();
    if args.config.exists() {
        let data = std::fs::read(args.config.clone()).expect("failed to read config file");
        config = toml::from_slice(&data).unwrap();
    }
    config.dfs.override_from_env();
    config
}

type RestoreResult<T> = std::result::Result<T, String>;

fn execute_restore_keyspace(args: RestoreKeyspaceArgs) -> RestoreResult<()> {
    let config: RestoreConfig = match std::fs::read(args.config) {
        Ok(data) => toml::from_slice(&data).unwrap(),
        Err(err) => {
            let err_msg = format!("failed to read config file {err:?}");
            error!("{}", err_msg);
            return Err(err_msg);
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

    let keyspace_query = format!("{PD_KEYSPACE_PATH}/{}", args.keyspace_name);
    let keyspace_id = match runtime.block_on(send_request_to_pd_restful(
        keyspace_query,
        None,
        &config.pd,
        &config.security,
    )) {
        Ok(resp) => {
            let keyspace: KeyspaceMeta = serde_json::from_slice(&resp).unwrap();
            info!("keyspace: {:?}", keyspace);
            keyspace.id
        }
        Err(err) => {
            let err_msg = format!("query keyspace error: {err:?}");
            error!("{}", err_msg);
            return Err(err_msg);
        }
    };
    let (start_key, end_key) = get_keyspace_range(keyspace_id);
    info!("keyspace range: [{:?}, {:?})", start_key, end_key);

    let (cluster_backup, s3fs) = get_cluster_backup_meta(&config, args.name);
    let dfs = Arc::new(s3fs);
    let cluster = RestoreCluster::new(&cluster_backup, path, pd_client, dfs, &start_key);

    // flush mem-table to S3
    cluster.flush_mem_table()?;

    // replace peers

    // truncate ts

    // untag deleted S3 files

    Ok(())
}

#[derive(Clone, Debug)]
struct Leader {
    pub region_id: u64,
    pub store_id: u64,
    pub peer_id: u64,
    pub ver: u64,
}

struct RestoreCluster {
    path: PathBuf,
    pd_client: Arc<dyn PdClient>,
    dfs: Arc<S3FS>,

    // store_id -> store.
    stores: HashMap<u64, Engines>,
    // region_id -> Leader.
    leaders: HashMap<u64, Leader>,
    // store_id -> region id of leaders.
    store_leaders: HashMap<u64, Vec<u64>>,
}

impl RestoreCluster {
    pub fn new(
        cluster_backup: &ClusterBackupMeta,
        path: PathBuf,
        pd_client: Arc<dyn PdClient>,
        dfs: Arc<S3FS>,
        keyspace_prefix: &[u8],
    ) -> RestoreCluster {
        let mut cluster = Self {
            path,
            pd_client,
            dfs,
            stores: Default::default(),
            leaders: Default::default(),
            store_leaders: Default::default(),
        };
        for store in &cluster_backup.stores {
            cluster.setup_store(store.get_store_id(), cluster_backup);
        }
        cluster.find_leader(keyspace_prefix);
        cluster
    }

    pub fn setup_store(&mut self, store_id: u64, cluster_backup: &ClusterBackupMeta) {
        let store_path = self.path.join(store_id.to_string());
        let raft_db_path = store_path.join("raft");
        rfengine::restore(
            self.dfs.clone(),
            cluster_backup,
            store_id,
            raft_db_path.as_path(),
        );

        let config = self.new_config(store_path.as_path(), raft_db_path.as_path());
        let store = TiKVServer::setup_raw_engines(config, self.pd_client.clone(), self.dfs.clone());

        let (_, store_receiver) = store.meta_change_channel.lock().unwrap().take().unwrap();
        let meta_applier = MetaApplier::new(store.kv.clone(), store_receiver);
        thread::spawn(move || {
            meta_applier.run();
        });

        self.stores.insert(store_id, store);
    }

    fn new_config(&self, base_dir: &Path, raft_db_path: &Path) -> TiKvConfig {
        let mut config = TiKvConfig::default();
        config.storage.data_dir = base_dir.to_str().unwrap().to_string();
        config.raft_store.raftdb_path = raft_db_path.to_str().unwrap().to_string();
        config.dfs.zstd_compression_level = "3".to_string();
        config.rocksdb.max_background_jobs = 2;
        config.rocksdb.max_sub_compactions = 1;
        config
    }

    fn find_leader(&mut self, keyspace_prefix: &[u8]) {
        for (store_id, store) in &self.stores {
            let peers = collect_prefix_regions(&store.raft, keyspace_prefix);
            for peer in peers {
                let mut leader = Leader {
                    region_id: peer.1,
                    store_id: *store_id,
                    peer_id: peer.0,
                    ver: peer.2,
                };
                self.leaders
                    .entry(leader.region_id)
                    .and_modify(|old| {
                        if old.ver < leader.ver {
                            std::mem::swap(old, &mut leader);
                        }
                    })
                    .or_insert(leader);
            }
        }
        info!("leaders: {:?}", self.leaders);

        for (region_id, leader) in &self.leaders {
            self.store_leaders
                .entry(leader.store_id)
                .and_modify(|leaders| leaders.push(*region_id))
                .or_insert_with(|| vec![*region_id]);
        }
        info!("store_leaders: {:?}", self.store_leaders);
    }

    pub fn flush_mem_table(&self) -> RestoreResult<()> {
        for (store_id, regions) in &self.store_leaders {
            // TODO: run in parallel.
            self.flush_store_mem_table(*store_id, regions)?;
        }

        for (store_id, regions) in &self.store_leaders {
            self.wait_for_mem_table_flush(*store_id, regions, Duration::from_secs(30))?;

            let store = self.stores.get(store_id).unwrap();
            let stats: Vec<_> = regions
                .iter()
                .map(|region_id| store.kv.get_shard_stat(*region_id))
                .filter(|stats| stats.active)
                .collect();
            info!("after flush_mem_table: store_id: {}, {:?}", store_id, stats);
        }

        Ok(())
    }

    fn flush_store_mem_table(&self, store_id: u64, regions: &Vec<u64>) -> RestoreResult<()> {
        let store = self.stores.get(&store_id).unwrap();
        for region_id in regions {
            let leader = self.leaders.get(region_id).unwrap();
            let exec_log_idx = store.raft.get_last_index(leader.peer_id);
            // peer without raft log applied should not have mem-table ?
            if exec_log_idx.is_some() {
                let shard = store.kv.get_shard(*region_id).unwrap();
                store.kv.flush_mem_table(&shard);
            }
        }

        Ok(())
    }

    fn wait_for_mem_table_flush(
        &self,
        store_id: u64,
        regions: &[u64],
        timeout: Duration,
    ) -> RestoreResult<()> {
        let is_flushed =
            |stats: &ShardStats| stats.mem_table_size == 0 && stats.mem_table_count == 1;

        let store = self.stores.get(&store_id).unwrap();
        let begin = Instant::now_coarse();
        while begin.saturating_elapsed() < timeout {
            let done = regions
                .iter()
                .map(|region_id| store.kv.get_shard_stat(*region_id))
                .all(|stats| is_flushed(&stats));
            if done {
                return Ok(());
            }
            std::thread::sleep(Duration::from_millis(500));
        }

        let stats: Vec<_> = regions
            .iter()
            .map(|region_id| store.kv.get_shard_stat(*region_id))
            .filter(|stats| !is_flushed(stats))
            .collect();
        error!("wait_for_mem_table_flush timeout, stats: {:?}", stats);
        Err("wait_for_mem_table_flush timeout".to_string())
    }
}

struct MetaApplier {
    engine: kvengine::Engine,
    store_rx: mpsc::Receiver<StoreMsg>,
}

impl MetaApplier {
    fn new(engine: kvengine::Engine, store_rx: mpsc::Receiver<StoreMsg>) -> Self {
        Self { engine, store_rx }
    }

    fn run(&self) {
        loop {
            let msg = match self.store_rx.recv() {
                Ok(msg) => msg,
                Err(err) => {
                    error!("applier recv task error: {:?}", err);
                    return;
                }
            };
            match msg {
                GenerateEngineChangeSet(mut cs) => {
                    let tag =
                        ShardTag::new(self.engine.get_engine_id(), IDVer::from_change_set(&cs));
                    let shard = self.engine.get_shard(cs.shard_id).unwrap();
                    let seq = shard.get_write_sequence();
                    cs.set_sequence(seq);
                    info!("{} apply change set: {:?}", tag, cs);

                    self.engine.meta_committed(&cs, false);
                    match self
                        .engine
                        .prepare_change_set(cs, false)
                        .and_then(|cs| self.engine.apply_change_set(cs))
                    {
                        Ok(()) => info!("{} apply change set succeed", tag),
                        Err(err) => error!("{} apply change set failed: {:?}", tag, err),
                    }
                }
                _ => {
                    error!("unexpected msg");
                }
            }
        }
    }
}
