// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::Arc,
    thread,
    time::Duration,
};

use cloud_server::TiKVServer;
use itertools::Itertools;
use kvengine::{dfs::S3FS, IDVer, ShardStats, ShardTag};
use kvenginepb as pb;
use pd_client::PdClient;
use rfengine::RfEngine;
use rfenginepb::ClusterBackupMeta;
use rfstore::store::{Engines, StoreMsg, StoreMsg::GenerateEngineChangeSet};
use slog_global::{debug, error};
use tempdir::TempDir;
use tikv::config::TiKvConfig;
use tikv_util::{box_err, mpsc, time::Instant};

use crate::{
    common::create_pd_client,
    pd_control::{get_keyspace_range, PdControl},
    restore::{get_cluster_backup_meta, RestoreConfig, RestoreKeyspaceArgs},
    unsafe_recover::load_engine_meta,
};

const WORKING_PATH_PREFIX: &str = "tenant-restore";
const ZSTD_COMPRESSION_LEVEL: &str = "5"; // The same as ZSTD_COMPRESSION_LEVEL_FOR_REMOTE.

type RestoreResult<T> = std::result::Result<T, Box<dyn std::error::Error + Sync + Send>>;

pub(crate) fn execute_restore_keyspace(args: RestoreKeyspaceArgs) {
    let keyspace = args.keyspace_name.clone();
    match execute_restore_keyspace_impl(args) {
        Ok(()) => {
            println!("Restore tenant {} succeed", keyspace);
        }
        Err(err) => {
            eprintln!("Restore tenant {} error: {:?}", keyspace, err);
        }
    }
}

fn execute_restore_keyspace_impl(args: RestoreKeyspaceArgs) -> RestoreResult<()> {
    let config: RestoreConfig = match std::fs::read(args.config) {
        Ok(data) => toml::from_slice(&data).unwrap(),
        Err(err) => {
            return Err(box_err!("failed to read config file {:?}", err));
        }
    };
    let working_dir = match args.working_path {
        Some(p) => TempDir::new_in(p, WORKING_PATH_PREFIX),
        None => TempDir::new(WORKING_PATH_PREFIX),
    }
    .unwrap();
    let working_path = working_dir.into_path();

    let pd_client = Arc::new(create_pd_client(&config.security, &config.pd));
    let pd_control = PdControl::new(config.pd.clone(), config.security.clone());

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()
        .unwrap();

    let keyspace_id = {
        let keyspace = runtime.block_on(pd_control.get_keyspace_by_name(&args.keyspace_name))?;
        keyspace.id
    };
    let (keyspace_start, keyspace_end) = get_keyspace_range(keyspace_id);
    println!(
        "Start restore tenant {} from backup <{}>, tenant id:{} range:[{:?},{:?})",
        args.keyspace_name, args.name, keyspace_id, keyspace_start, keyspace_end
    );

    let (cluster_backup, s3fs) = get_cluster_backup_meta(&config, args.name);
    let dfs = Arc::new(s3fs);
    let cluster = BackupCluster::new(&cluster_backup, working_path, pd_client, dfs, keyspace_id)?;
    println!(
        "Restore {} shards from backup",
        cluster.get_all_shards().len()
    );

    // flush mem-table to S3
    let flush_cnt = cluster.flush_mem_table()?;
    println!("Flush mem-table for {} shards", flush_cnt);

    // remove replicas on TiFlash

    // restore shards

    // truncate ts

    // untag deleted S3 files

    Ok(())
}

#[derive(Debug, Default)]
struct BackupShard {
    pub region_id: u64,
    pub store_id: u64,
    pub peer_id: u64,
    pub meta: pb::ChangeSet,
}

impl BackupShard {
    pub fn ver(&self) -> u64 {
        self.meta.shard_ver
    }

    pub fn start(&self) -> &[u8] {
        self.meta.get_snapshot().get_start()
    }

    pub fn end(&self) -> &[u8] {
        self.meta.get_snapshot().get_end()
    }
}

struct BackupCluster {
    path: PathBuf,
    pd_client: Arc<dyn PdClient>,
    dfs: Arc<S3FS>,
    keyspace_id: u32,
    keyspace_prefix: Vec<u8>,

    // store_id -> store.
    stores: HashMap<u64, Engines>,
    // region_id -> shard.
    shards: HashMap<u64, BackupShard>,
    // store_id -> Vec<shard_id>.
    store_shards: HashMap<u64, Vec<u64>>,
    // shard_id sorted by start_key.
    sorted_shards: Vec<u64>,
}

impl BackupCluster {
    pub fn new(
        cluster_meta: &ClusterBackupMeta,
        path: PathBuf,
        pd_client: Arc<dyn PdClient>,
        dfs: Arc<S3FS>,
        keyspace_id: u32,
    ) -> RestoreResult<BackupCluster> {
        let (keyspace_prefix, _) = get_keyspace_range(keyspace_id);
        let mut cluster = Self {
            path,
            pd_client,
            dfs,
            keyspace_id,
            keyspace_prefix,
            shards: Default::default(),
            stores: Default::default(),
            store_shards: Default::default(),
            sorted_shards: Default::default(),
        };
        for store in &cluster_meta.stores {
            cluster.setup_store(store.get_store_id(), cluster_meta);
        }
        cluster.load_shards()?;
        Ok(cluster)
    }

    fn setup_store(&mut self, store_id: u64, cluster_backup: &ClusterBackupMeta) {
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
        config.dfs.zstd_compression_level = ZSTD_COMPRESSION_LEVEL.to_string();
        config.rocksdb.max_background_jobs = 2;
        config.rocksdb.max_sub_compactions = 1;
        config
    }

    fn collect_prefix_shards(store_id: u64, rf: &RfEngine, prefix: &[u8]) -> Vec<BackupShard> {
        let region_peers = rf.get_region_peer_map();
        let mut prefix_shards = vec![];
        for (region_id, peer_id) in region_peers {
            if region_id == 0 {
                continue;
            }
            let meta = load_engine_meta(rf, peer_id);
            assert_eq!(region_id, meta.shard_id);
            let snap = meta.get_snapshot();
            if snap.get_start().starts_with(prefix) {
                let shard = BackupShard {
                    region_id,
                    store_id,
                    peer_id,
                    meta,
                };
                prefix_shards.push(shard);
            }
        }
        prefix_shards
    }

    fn load_shards(&mut self) -> RestoreResult<()> {
        for (store_id, store) in &self.stores {
            let shards = Self::collect_prefix_shards(*store_id, &store.raft, &self.keyspace_prefix);
            for mut shard in shards {
                self.shards
                    .entry(shard.region_id)
                    .and_modify(|old| {
                        if old.ver() < shard.ver() {
                            std::mem::swap(old, &mut shard);
                        }
                    })
                    .or_insert(shard);
            }
        }
        debug!("BackupCluster.load_shards: {:?}", self.shards);

        for (region_id, shard) in &self.shards {
            self.store_shards
                .entry(shard.store_id)
                .and_modify(|ids| ids.push(*region_id))
                .or_insert_with(|| vec![*region_id]);
        }

        self.sorted_shards = self
            .shards
            .values()
            .sorted_by(|a, b| Ord::cmp(a.start(), b.start()))
            .map(|x| x.region_id)
            .collect();
        debug!("BackupCluster.sorted_shards: {:?}", self.sorted_shards);

        self.verify_shards()
    }

    fn verify_shards(&self) -> RestoreResult<()> {
        let (start, end) = get_keyspace_range(self.keyspace_id);
        if self.sorted_shards.is_empty() {
            return Err(box_err!("no shard"));
        }

        let first_shard = self.get_sorted_shard(0);
        let last_shard = self.get_sorted_shard(self.sorted_shards.len() - 1);
        if first_shard.start() != start {
            return Err(box_err!(
                "start key of first region not match: {:?}",
                first_shard
            ));
        }
        if last_shard.end() != end {
            return Err(box_err!(
                "end key of last region not match: {:?}",
                last_shard
            ));
        }

        for shards_id in self.sorted_shards.windows(2) {
            let left = self.get_shard(shards_id[0]).unwrap();
            let right = self.get_shard(shards_id[1]).unwrap();
            if left.end() != right.start() {
                return Err(box_err!(
                    "region boundary not match: {:?}, {:?}",
                    left,
                    right
                ));
            }
        }

        Ok(())
    }

    fn get_sorted_shard(&self, sorted_idx: usize) -> &BackupShard {
        self.get_shard(self.sorted_shards[sorted_idx]).unwrap()
    }

    pub fn get_shard(&self, shard_id: u64) -> Option<&BackupShard> {
        self.shards.get(&shard_id)
    }

    pub fn get_all_shards(&self) -> &HashMap<u64, BackupShard> {
        &self.shards
    }

    // Return number of flushed shards.
    pub fn flush_mem_table(&self) -> RestoreResult<usize> {
        let mut flush_cnt = 0_usize;
        for (store_id, shards_id) in &self.store_shards {
            // TODO: run in parallel.
            self.flush_store_mem_table(*store_id, shards_id)?;
            flush_cnt += 1;
        }

        for (store_id, regions) in &self.store_shards {
            self.wait_for_mem_table_flush(*store_id, regions, Duration::from_secs(30))?;
        }

        Ok(flush_cnt)
    }

    fn flush_store_mem_table(&self, store_id: u64, shards_id: &Vec<u64>) -> RestoreResult<usize> {
        let store = self.stores.get(&store_id).unwrap();
        let mut flush_cnt = 0_usize;
        for shard_id in shards_id {
            let shard = self.get_shard(*shard_id).unwrap();
            let exec_log_idx = store.raft.get_last_index(shard.peer_id);
            // shard without raft log applied should not have mem-table ?
            if exec_log_idx.is_some() {
                let engine_shard = store.kv.get_shard(*shard_id).unwrap();
                store.kv.flush_mem_table_for_restore(&engine_shard);
                flush_cnt += 1;
            }
        }

        Ok(flush_cnt)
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
        Err(box_err!("wait_for_mem_table_flush timeout"))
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
                    debug!("{} apply change set: {:?}", tag, cs);

                    self.engine.meta_committed(&cs, false);
                    match self
                        .engine
                        .prepare_change_set(cs, false)
                        .and_then(|cs| self.engine.apply_change_set(cs))
                    {
                        Ok(()) => debug!("{} apply change set succeed", tag),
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
