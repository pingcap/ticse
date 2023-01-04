// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::Arc,
    thread,
    time::Duration,
};

use cloud_server::TiKVServer;
use kvengine::{dfs::S3FS, IDVer, ShardStats, ShardTag};
use pd_client::PdClient;
use rfenginepb::ClusterBackupMeta;
use rfstore::store::{Engines, StoreMsg, StoreMsg::GenerateEngineChangeSet};
use slog_global::{error, info};
use tempdir::TempDir;
use tikv::config::TiKvConfig;
use tikv_util::{mpsc, time::Instant};

use crate::{
    common::{create_pd_client, get_keyspace_range, send_request_to_pd_restful, KeyspaceMeta},
    restore::{get_cluster_backup_meta, RestoreConfig, RestoreKeyspaceArgs},
    unsafe_recover::collect_prefix_regions,
};

const PD_KEYSPACE_PATH: &str = "/pd/api/v2/keyspaces";

type RestoreResult<T> = std::result::Result<T, String>;

pub(crate) fn execute_restore_keyspace(args: RestoreKeyspaceArgs) -> RestoreResult<()> {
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
