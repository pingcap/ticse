// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cmp,
    collections::{BTreeMap, HashMap, HashSet},
    fmt, mem,
    path::{Path, PathBuf},
    sync::{Arc, RwLock},
    thread,
    time::Duration,
};

use bytes::Bytes;
use cloud_server::TiKVServer;
use file_system::{IORateLimitMode, IORateLimiter};
use itertools::Itertools;
use kvengine::{dfs::S3FS, FileMeta, IDVer, ShardMeta, ShardStats, ShardTag};
use kvenginepb as pb;
use pd_client::PdClient;
use rfengine::RfEngine;
use rfenginepb::ClusterBackupMeta;
use rfstore::store::StoreMsg;
use slog_global::{debug, error, warn};
use tempdir::TempDir;
use tikv::{config::TiKvConfig, storage::mvcc::Key};
use tikv_util::{box_err, mpsc, time::Instant, HandyRwLock};

use crate::{
    common::{create_pd_client, load_rf_engine_meta, RawRegion},
    pd_control::{get_keyspace_range, PdControl},
    restore::{get_cluster_backup_meta, RestoreConfig, RestoreKeyspaceArgs},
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

    let pd_client: Arc<dyn PdClient> = Arc::new(create_pd_client(&config.security, &config.pd));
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
    let mut cluster = BackupCluster::new(
        &cluster_backup,
        working_path,
        pd_client.clone(),
        dfs,
        keyspace_id,
    )?;
    println!("Restore {} shards from backup", cluster.shards_count());

    // flush mem-table to S3
    // NOTE: `cluster.shards` is NOT available before `flush_mem_table` finished.
    let flush_cnt = cluster.flush_mem_table()?;
    println!("Flush mem-table for {} shards", flush_cnt);

    // trim over bound shards
    // TODO: trim over bound in `distribute_tables_to_target_regions` to avoid unnecessary trimming.
    let trimmed_shards_cnt = cluster.trim_over_bound_shards()?;
    println!("Trim {} over bound shards", trimmed_shards_cnt);

    // gather tables
    let backup_tables = cluster.gather_tables();
    let tables_cnt = backup_tables.len();
    println!("Gather {} SSTables", tables_cnt,);

    // distribute tables to target regions
    let target_regions = runtime.block_on(get_target_regions(
        &pd_client,
        &keyspace_start,
        &keyspace_end,
    ))?;
    let target_shards = distribute_tables_to_target_regions(backup_tables, target_regions);
    println!(
        "Distribute {} SSTables to {} target regions",
        tables_cnt,
        target_shards.len(),
    );

    // restore shards

    // truncate ts

    // untag deleted S3 files

    Ok(())
}

#[derive(Default, Clone)]
struct BackupShard {
    pub region_id: u64,
    pub store_id: u64,
    pub peer_id: u64,
    pub need_flush_mem_table: bool,
    pub meta: ShardMeta,
    pub(crate) raw_meta: Option<pb::ChangeSet>, // used for kv engine recovery only.
}

impl fmt::Debug for BackupShard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BackupShard")
            .field("region_id", &self.region_id)
            .field("store_id", &self.store_id)
            .field("peer_id", &self.peer_id)
            .field("need_flush_mem_table", &self.need_flush_mem_table)
            .field("meta", &self.meta.to_change_set())
            .field("raw_meta", &self.raw_meta)
            .finish()
    }
}

#[cfg(test)]
impl PartialEq for BackupShard {
    fn eq(&self, other: &Self) -> bool {
        self.region_id == other.region_id
            && self.store_id == other.store_id
            && self.peer_id == other.peer_id
            && self.need_flush_mem_table == other.need_flush_mem_table
            && self.meta.to_change_set() == other.meta.to_change_set()
            && self.raw_meta == other.raw_meta
    }
}

impl BackupShard {
    pub fn ver(&self) -> u64 {
        self.meta.ver
    }

    pub fn start(&self) -> &[u8] {
        &self.meta.start
    }

    pub fn end(&self) -> &[u8] {
        &self.meta.end
    }

    pub fn data_sequence(&self) -> u64 {
        self.meta.data_sequence
    }

    pub fn is_data_newer(&self, rhs: &Self) -> bool {
        self.compare_data_version(rhs).is_gt()
    }

    pub fn compare_data_version(&self, rhs: &Self) -> cmp::Ordering {
        Ord::cmp(&self.ver(), &rhs.ver())
            .then_with(|| Ord::cmp(&self.data_sequence(), &rhs.data_sequence()))
    }
}

struct BackupTableMeta {
    pub id: u64,
    pub version: u64,

    // NOTE: `file_meta.biggest` is EXCLUSIVE, to access uniformly with `shard.end()` by `end` method.
    file_meta: FileMeta,
    // `Some` when over bound, otherwise `None`.
    start: Option<Bytes>,
    end: Option<Bytes>,
}

impl BackupTableMeta {
    pub fn new(shard: &BackupShard, file_id: u64, original_meta: &FileMeta) -> Self {
        let version = shard.meta.base_version + shard.meta.seq;

        let mut exclusive_biggest = original_meta.biggest.to_vec();
        exclusive_biggest.push(0u8);
        let file_meta = FileMeta {
            cf: original_meta.cf,
            level: original_meta.level,
            smallest: original_meta.smallest.clone(),
            biggest: exclusive_biggest.into(),
        };

        let start = if file_meta.smallest < shard.start() {
            Some(shard.start().to_vec().into())
        } else {
            None
        };
        let end = if file_meta.biggest > shard.end() {
            Some(shard.end().to_vec().into())
        } else {
            None
        };

        BackupTableMeta {
            id: file_id,
            file_meta,
            version,
            start,
            end,
        }
    }

    pub fn start(&self) -> &[u8] {
        self.start
            .as_ref()
            .unwrap_or(&self.file_meta.smallest)
            .as_ref()
    }

    // NOTE: `end` is exclusive.
    pub fn end(&self) -> &[u8] {
        self.end
            .as_ref()
            .unwrap_or(&self.file_meta.biggest)
            .as_ref()
    }

    pub fn smallest(&self) -> &[u8] {
        self.file_meta.smallest.as_ref()
    }

    pub fn inclusive_biggest(&self) -> &[u8] {
        let len = self.file_meta.biggest.len();
        &self.file_meta.biggest[..len - 1]
    }
}

type BackupTableMetaMap = BTreeMap<Vec<u8>, Vec<BackupTableMeta>>;

struct BackupCluster {
    path: PathBuf,
    pd_client: Arc<dyn PdClient>,
    dfs: Arc<S3FS>,
    keyspace_id: u32,
    keyspace_prefix: Vec<u8>,

    // store_id -> rf_engine.
    raft_engines: HashMap<u64, RfEngine>,
    // store_id -> kv_engine
    kv_engines: HashMap<u64, kvengine::Engine>,

    // region_id -> shard.
    shards: HashMap<u64, BackupShard>,
    // store_id -> Vec<shard_id>.
    store_shards: HashMap<u64, Vec<u64>>,
    // shard_id sorted by start_key.
    sorted_shards: Vec<u64>,
    // store_id -> Vec<shard_id> if shard_id need `flush_mem_table`.
    shards_need_flush: HashMap<u64, Vec<u64>>,

    meta_applier: Option<Arc<MetaApplier>>,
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
            raft_engines: Default::default(),
            kv_engines: Default::default(),
            store_shards: Default::default(),
            sorted_shards: Default::default(),
            shards_need_flush: Default::default(),
            meta_applier: None,
        };

        let mut store_configs = HashMap::with_capacity(cluster_meta.stores.len());

        for store in &cluster_meta.stores {
            let store_id = store.get_store_id();
            let store_config = cluster.generate_store_config(store_id);
            store_configs.insert(store_id, store_config);

            cluster.setup_raft_engine(
                store_id,
                cluster_meta,
                store_configs.get(&store_id).unwrap(),
            )?;
        }
        cluster.load_shards()?;

        let stores_id: Vec<_> = cluster.get_all_stores_id().collect();
        for store_id in stores_id {
            cluster.setup_kv_engine(store_id, store_configs.get(&store_id).unwrap())?;
        }
        Ok(cluster)
    }

    fn setup_raft_engine(
        &mut self,
        store_id: u64,
        cluster_backup: &ClusterBackupMeta,
        conf: &TiKvConfig,
    ) -> RestoreResult<()> {
        rfengine::restore(
            self.dfs.clone(),
            cluster_backup,
            store_id,
            Path::new(&conf.raft_store.raftdb_path),
        );

        let rf_engine = TiKVServer::init_raft_engine(conf)?;
        self.raft_engines.insert(store_id, rf_engine);
        Ok(())
    }

    fn take_raw_metas(&mut self, store_id: u64) -> HashMap<u64, pb::ChangeSet> {
        let shards = self.store_shards.get(&store_id).unwrap().to_owned();
        let mut raw_metas = HashMap::with_capacity(shards.len());
        for shard_id in shards {
            raw_metas.insert(
                shard_id,
                self.get_shard_mut(shard_id)
                    .unwrap()
                    .raw_meta
                    .take()
                    .unwrap(),
            );
        }
        raw_metas
    }

    fn setup_kv_engine(&mut self, store_id: u64, conf: &TiKvConfig) -> RestoreResult<()> {
        let rf_engine = self.raft_engines.get(&store_id).unwrap();
        let recoverer = rfstore::store::RecoverHandler::new(rf_engine.clone());

        let shards_need_flush = self.shards_need_flush.get(&store_id).unwrap().to_owned();
        let raw_metas = self.take_raw_metas(store_id);
        let meta_iter = MetaIterator::new(store_id, shards_need_flush, raw_metas);

        let io_rate_limiter = Arc::new(IORateLimiter::new(IORateLimitMode::WriteOnly, true, true));
        io_rate_limiter.set_io_rate_limit(conf.storage.io_rate_limit.max_bytes_per_sec.0 as usize);

        let (kv_engine, _, receiver) = TiKVServer::init_kv_engine(
            self.pd_client.clone(),
            conf,
            self.dfs.clone(),
            io_rate_limiter,
            meta_iter,
            recoverer,
        )?;

        // Move shards to meta_applier to apply meta change in `flush_mem_table`.
        // Move back after flush finished.
        let shards = mem::take(&mut self.shards);
        let meta_applier = Arc::new(MetaApplier::new(kv_engine.clone(), shards, receiver));
        self.meta_applier = Some(meta_applier.clone());
        thread::spawn(move || {
            meta_applier.run();
        });

        self.kv_engines.insert(store_id, kv_engine);
        Ok(())
    }

    fn generate_store_config(&self, store_id: u64) -> TiKvConfig {
        let store_path = self.path.join(store_id.to_string());
        let rf_engine_path = store_path.join("raft");

        let mut config = TiKvConfig::default();
        config.storage.data_dir = store_path.to_str().unwrap().to_string();
        config.raft_store.raftdb_path = rf_engine_path.to_str().unwrap().to_string();
        config.dfs.zstd_compression_level = ZSTD_COMPRESSION_LEVEL.to_string();
        config.rocksdb.max_background_jobs = 2;
        config.rocksdb.max_sub_compactions = 1;

        TiKVServer::init_config(config).get_current()
    }

    fn collect_prefix_shards(store_id: u64, rf: &RfEngine, prefix: &[u8]) -> Vec<BackupShard> {
        let region_peers = rf.get_region_peer_map();
        let mut prefix_shards = vec![];
        for (region_id, peer_id) in region_peers {
            if region_id == 0 {
                continue;
            }
            let meta = match load_rf_engine_meta(rf, peer_id) {
                Some(meta) => meta,
                None => {
                    warn!(
                        "region {} peer {} has no rf_engine meta",
                        region_id, peer_id
                    );
                    continue;
                }
            };
            assert_eq!(region_id, meta.shard_id);

            let snap = meta.get_snapshot();
            let need_flush_mem_table = rf.get_last_index(peer_id).map_or(false, |last_idx| {
                assert!(last_idx >= snap.get_data_sequence());
                last_idx > snap.get_data_sequence()
            });
            if snap.get_start().starts_with(prefix) {
                let shard = BackupShard {
                    region_id,
                    store_id,
                    peer_id,
                    need_flush_mem_table,
                    meta: ShardMeta::new(rf.get_engine_id(), &meta),
                    raw_meta: Some(meta),
                };
                prefix_shards.push(shard);
            }
        }
        prefix_shards
    }

    fn load_shards(&mut self) -> RestoreResult<()> {
        let all_shards =
            HashMap::from_iter(self.raft_engines.iter().map(|(store_id, rf_engine)| {
                (
                    *store_id,
                    Self::collect_prefix_shards(*store_id, rf_engine, &self.keyspace_prefix),
                )
            }));

        let (mut leader_shards, mut sorted_shards_id) = Self::get_leader_shards(all_shards)?;
        self.shards = mem::take(&mut leader_shards);
        self.sorted_shards = mem::take(&mut sorted_shards_id);
        debug!("BackupCluster.load_shards: {:?}", self.shards);
        debug!("BackupCluster.sorted_shards: {:?}", self.sorted_shards);

        for (shard_id, shard) in &self.shards {
            self.store_shards
                .entry(shard.store_id)
                .and_modify(|ids| ids.push(*shard_id))
                .or_insert_with(|| vec![*shard_id]);
        }

        for (&store_id, shards) in &self.store_shards {
            let shards_need_flush = shards
                .iter()
                .filter(|&&shard_id| self.get_shard(shard_id).unwrap().need_flush_mem_table)
                .copied()
                .collect();
            self.shards_need_flush.insert(store_id, shards_need_flush);
        }

        self.verify_shards()
    }

    fn get_leader_shards(
        all_shards: HashMap<u64, Vec<BackupShard>>,
    ) -> RestoreResult<(
        HashMap<u64, BackupShard>, /* shard_id -> BackupShard */
        Vec<u64>,                  /* Vec<shard_id> sorted by BackupShard.start() */
    )> {
        // Assume 3 replicas here.
        let shards_cnt = all_shards.values().map(|x| x.len()).sum::<usize>() / 3;
        // leader_shards: shard_id -> BackupShard.
        let mut leader_shards = HashMap::with_capacity(shards_cnt);

        for mut shard in all_shards.into_values().flatten() {
            leader_shards
                .entry(shard.region_id)
                .and_modify(|old| {
                    if shard.is_data_newer(old) {
                        std::mem::swap(old, &mut shard);
                    }
                })
                .or_insert(shard);
        }

        let mut sorted_shards: Vec<u64> = leader_shards
            .values()
            .sorted_by(|a, b| {
                Ord::cmp(a.start(), b.start()).then_with(|| a.compare_data_version(b).reverse())
            })
            .map(|x| x.region_id)
            .collect();

        // Handle overlapping shards.
        // Shards overlap will happen when some followers had not finished split or merge.
        if sorted_shards.len() > 1 {
            let mut shards_to_remove: HashSet<u64> = HashSet::default();

            'outer: for i in 0..sorted_shards.len() - 1 {
                let left = leader_shards.get(&sorted_shards[i]).unwrap();
                if shards_to_remove.contains(&left.region_id) {
                    continue;
                }

                'inner: for j in i + 1..sorted_shards.len() {
                    let right = leader_shards.get(&sorted_shards[j]).unwrap();
                    if shards_to_remove.contains(&right.region_id) {
                        continue 'inner;
                    }
                    if right.start() >= left.end() {
                        continue 'outer;
                    }

                    match Ord::cmp(&left.ver(), &right.ver()) {
                        cmp::Ordering::Equal => {
                            return Err(box_err!(
                                "overlapping shards should not have same version, left:{:?}, right:{:?}",
                                left,
                                right
                            ));
                        }
                        cmp::Ordering::Less => {
                            shards_to_remove.insert(left.region_id);
                            continue 'outer;
                        }
                        cmp::Ordering::Greater => {
                            shards_to_remove.insert(right.region_id);
                            continue 'inner;
                        }
                    }
                }
            }

            if !shards_to_remove.is_empty() {
                for shard_id in &shards_to_remove {
                    leader_shards.remove(shard_id);
                }
                sorted_shards.retain(|shard_id| !shards_to_remove.contains(shard_id));
            }
        }

        Ok((leader_shards, sorted_shards))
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

    pub fn get_shard_mut(&mut self, shard_id: u64) -> Option<&mut BackupShard> {
        self.shards.get_mut(&shard_id)
    }

    pub fn shards_count(&self) -> usize {
        self.sorted_shards.len()
    }

    #[inline]
    fn get_all_stores_id(&self) -> impl ExactSizeIterator<Item = u64> + '_ {
        self.store_shards.keys().copied()
    }

    pub fn flush_mem_table(&mut self) -> RestoreResult<usize /* number of flushed shards */> {
        let mut flush_cnt = 0_usize;
        for store_id in self.get_all_stores_id() {
            let shards_id = self.shards_need_flush.get(&store_id).unwrap();
            // TODO: run in parallel.
            flush_cnt += self.flush_store_mem_table(store_id, shards_id)?;
        }

        for store_id in self.get_all_stores_id() {
            self.check_mem_table_flushed(store_id, Duration::from_secs(30))?;
        }

        // Take back from meta_applier.
        let mut shards = self.meta_applier.as_ref().unwrap().take_shards().unwrap();
        self.shards = mem::take(&mut shards);

        // TODO: remove after integration tests are added.
        for &shard_id in self.shards_need_flush.values().flatten() {
            debug!(
                "after flush_mem_table: {:?}",
                self.get_shard(shard_id).unwrap()
            );
        }

        Ok(flush_cnt)
    }

    fn flush_store_mem_table(
        &self,
        store_id: u64,
        shards_id: &[u64],
    ) -> RestoreResult<usize /* number of flushed shards */> {
        let kv_engine = self.kv_engines.get(&store_id).unwrap();
        for shard_id in shards_id {
            let engine_shard = kv_engine.get_shard(*shard_id).unwrap();
            kv_engine.flush_mem_table_for_restore(&engine_shard);
        }

        Ok(shards_id.len())
    }

    fn check_mem_table_flushed(&self, store_id: u64, timeout: Duration) -> RestoreResult<()> {
        let is_flushed =
            |stats: &ShardStats| stats.mem_table_size == 0 && stats.mem_table_count == 1;

        let kv_engine = self.kv_engines.get(&store_id).unwrap();
        let begin = Instant::now_coarse();
        while begin.saturating_elapsed() < timeout {
            let done = kv_engine
                .get_all_shard_stats()
                .into_iter()
                .all(|stats| is_flushed(&stats));
            if done {
                return Ok(());
            }
            thread::sleep(Duration::from_millis(500));
        }

        let stats: Vec<_> = kv_engine
            .get_all_shard_stats()
            .into_iter()
            .filter(|stats| !is_flushed(stats))
            .collect();
        error!("wait_for_mem_table_flush timeout, stats: {:?}", stats);
        Err(box_err!("wait_for_mem_table_flush timeout"))
    }

    pub fn gather_tables(&self) -> BackupTableMetaMap {
        Self::gather_tables_impl(&self.shards)
    }

    fn gather_tables_impl(shards: &HashMap<u64, BackupShard>) -> BackupTableMetaMap {
        let mut backup_tables = BackupTableMetaMap::new();
        for shard in shards.values() {
            for (&file_id, original_meta) in shard.meta.all_files() {
                let table = BackupTableMeta::new(shard, file_id, original_meta);
                if backup_tables.contains_key(table.start()) {
                    backup_tables.get_mut(table.start()).unwrap().push(table);
                } else {
                    backup_tables.insert(table.start().to_vec(), vec![table]);
                }
            }
        }

        for tables in backup_tables.values_mut() {
            tables.sort_by(|a, b| Ord::cmp(a.end(), b.end()))
        }

        backup_tables
    }

    fn trim_over_bound(&mut self, shard_id: u64) -> RestoreResult<()> {
        let shard = self.get_shard(shard_id).unwrap();
        let kvengine = &self.kv_engines.get(&shard.store_id).unwrap();

        let res_cs = kvengine.trim_over_bound_by_meta(&shard.meta)?;
        if res_cs.has_trim_over_bound() {
            let shard = self.get_shard_mut(shard_id).unwrap();
            debug!(
                "before trim_over_bound: {:?}, table change: {:?}",
                shard,
                res_cs.get_trim_over_bound()
            );
            shard.meta.apply_change_set(&res_cs);
            debug!("after apply_trim_over_bound: {:?}", shard);
        }

        Ok(())
    }

    pub fn trim_over_bound_shards(
        &mut self,
    ) -> RestoreResult<usize /* number of trimmed shards */> {
        let mut trim_shards_cnt = 0_usize;
        let mut unique_shards = HashSet::new();
        let shards_id: Vec<_> = self.shards.keys().copied().collect();
        for shard_id in shards_id {
            if unique_shards.contains(&shard_id) {
                continue;
            }
            unique_shards.insert(shard_id);

            // TODO: Run in parallel.
            self.trim_over_bound(shard_id)?;
            trim_shards_cnt += 1;
        }

        Ok(trim_shards_cnt)
    }
}

struct MetaApplier {
    engine: kvengine::Engine,
    shards: RwLock<Option<HashMap<u64, BackupShard>>>,
    store_rx: mpsc::Receiver<StoreMsg>,
}

impl MetaApplier {
    fn new(
        engine: kvengine::Engine,
        shards: HashMap<u64, BackupShard>,
        store_rx: mpsc::Receiver<StoreMsg>,
    ) -> Self {
        Self {
            engine,
            shards: RwLock::new(Some(shards)),
            store_rx,
        }
    }

    pub fn take_shards(&self) -> Option<HashMap<u64, BackupShard>> {
        self.shards.wl().take()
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
                StoreMsg::GenerateEngineChangeSet(mut cs) => {
                    let tag =
                        ShardTag::new(self.engine.get_engine_id(), IDVer::from_change_set(&cs));
                    let engine_shard = self.engine.get_shard(cs.shard_id).unwrap();
                    let seq = cmp::max(
                        engine_shard.get_write_sequence(),
                        engine_shard.get_meta_sequence(),
                    ) + 1;
                    cs.set_sequence(seq);
                    debug!("{} apply change set: {:?}", tag, cs);

                    {
                        let mut shards = self.shards.wl();
                        if let Some(shards) = shards.as_mut() {
                            let shard = shards.get_mut(&cs.shard_id).unwrap();
                            shard.meta.apply_change_set(&cs);
                        } else {
                            panic!(
                                "MetaApplier: changeset is lost due to shards map had be taken: {:?}",
                                cs
                            );
                        }
                    }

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

struct MetaIterator {
    store_id: u64,
    shards: Vec<u64>,
    raw_metas: HashMap<u64, pb::ChangeSet>,
}

impl MetaIterator {
    pub fn new(store_id: u64, shards: Vec<u64>, raw_metas: HashMap<u64, pb::ChangeSet>) -> Self {
        Self {
            store_id,
            shards,
            raw_metas,
        }
    }
}

impl kvengine::MetaIterator for MetaIterator {
    fn iterate<F>(&self, mut f: F) -> kvengine::Result<()>
    where
        F: FnMut(kvenginepb::ChangeSet),
    {
        for shard_id in &self.shards {
            f(self.raw_metas.get(shard_id).unwrap().to_owned());
        }
        Ok(())
    }

    fn engine_id(&self) -> u64 {
        self.store_id
    }
}

async fn get_target_regions(
    pd_client: &Arc<dyn PdClient>,
    start_key: &[u8],
    end_key: &[u8],
) -> RestoreResult<Vec<RawRegion>> {
    let encoded_start_key = Key::from_raw(start_key).into_encoded();
    let encoded_end_key = Key::from_raw(end_key).into_encoded();

    let mut regions = vec![];
    let mut next_key = encoded_start_key.clone();
    while next_key < encoded_end_key {
        let region = pd_client.get_region_async(&next_key).await?;
        next_key = region.get_end_key().to_vec();
        regions.push(region.into());
    }
    debug!("target_regions: {:?}", regions);

    verify_regions_boundary(start_key, end_key, &regions)?;
    Ok(regions)
}

fn verify_regions_boundary(
    start_key: &[u8],
    end_key: &[u8],
    regions: &[RawRegion],
) -> RestoreResult<()> {
    if regions.is_empty() {
        return Err(box_err!("no region"));
    }

    let first_region = regions.first().unwrap();
    let last_region = regions.last().unwrap();
    if first_region.get_start_key() != start_key {
        return Err(box_err!(
            "unexpected start key of first region: {:?}",
            first_region
        ));
    } else if last_region.get_end_key() != end_key {
        return Err(box_err!(
            "unexpected end key of last region: {:?}",
            last_region
        ));
    }

    for region in regions.windows(2) {
        if region[0].get_end_key() != region[1].get_start_key() {
            return Err(box_err!(
                "region boundary not match: {:?}, {:?}",
                region[0],
                region[1]
            ));
        }
    }

    Ok(())
}

// `start`: inclusive, `end`: exclusive.
fn gather_tables_in_range<'a>(
    backup_tables: &'a BackupTableMetaMap,
    start: &[u8],
    end: &[u8],
) -> Vec<&'a BackupTableMeta> {
    let mut result = vec![];
    // Search table.start() < end.
    for (_start, tables) in backup_tables.range(..end.to_vec()) {
        for table in tables.iter().rev() {
            // Search table.end() > start.
            if table.end() > start {
                result.push(table);
            } else {
                break;
            }
        }
    }
    result
}

fn distribute_tables_to_target_regions(
    backup_tables: BackupTableMetaMap,
    regions: Vec<RawRegion>,
) -> Vec<ShardMeta> {
    let mut result = Vec::with_capacity(regions.len());
    for mut region in regions {
        let mut meta = ShardMeta::default();
        meta.id = region.id;
        meta.ver = region.epoch.version;
        meta.start = region.take_start_key();
        meta.end = region.take_end_key();

        let region_tables = gather_tables_in_range(&backup_tables, &meta.start, &meta.end);
        for table in region_tables {
            // TODO: check & trim over bound here, and run in parallel.
            meta.add_file(
                table.id,
                table.file_meta.cf as i32,
                table.file_meta.level as u32,
                table.smallest(),
                table.inclusive_biggest(),
            );

            if meta.base_version < table.version {
                meta.base_version = table.version;
            }
        }

        result.push(meta);
    }
    result
}

#[cfg(test)]
mod tests {
    use std::collections::{hash_map::Entry, BTreeMap};

    use super::*;

    #[test]
    fn test_get_leader_shards() {
        let make_backup_shard = |tuple: (
            u64,  /* shard_id */
            u64,  /* ver */
            &str, /* start */
            &str, /* end */
        )|
         -> BackupShard {
            let mut shard = BackupShard::default();
            shard.region_id = tuple.0;
            shard.meta.ver = tuple.1;
            shard.meta.start = tuple.2.as_bytes().to_vec();
            shard.meta.end = tuple.3.as_bytes().to_vec();
            shard
        };

        let make_store_shards =
            |all_shards: &mut HashMap<u64, Vec<BackupShard>>,
             store_id: u64,
             shards: Vec<(u64, u64, &str, &str)>| {
                for shard_tuple in shards {
                    let shard = make_backup_shard(shard_tuple);
                    match all_shards.entry(store_id) {
                        Entry::Occupied(o) => {
                            o.into_mut().push(shard);
                        }
                        Entry::Vacant(v) => {
                            v.insert(vec![shard]);
                        }
                    }
                }
            };

        let cases = vec![
            (
                vec![(1, 100, "00", "01")], // store0: Vec<(shard_id, ver, start, end)>
                vec![(1, 100, "00", "01")], // store1
                vec![(1, 100, "00", "01")], // store2
                Some(vec![(1, 100, "00", "01")]), // expected Option<Vec<(shard_id, ver, start, end)>>
            ),
            (
                vec![(1, 100, "00", "01"), (2, 200, "01", "02")],
                vec![(1, 100, "00", "01"), (2, 200, "01", "02")],
                vec![(1, 100, "00", "01"), (2, 200, "01", "02")],
                Some(vec![(1, 100, "00", "01"), (2, 200, "01", "02")]),
            ),
            (
                vec![(1, 100, "00", "01"), (2, 200, "01", "02")],
                vec![(1, 201, "00", "02")], // merge from shard 1 & 2
                vec![(1, 100, "00", "01"), (2, 200, "01", "02")],
                Some(vec![(1, 201, "00", "02")]),
            ),
            (
                vec![(1, 100, "00", "01"), (2, 200, "01", "02")],
                vec![(2, 201, "00", "02")], // merge from shard 1 & 2
                vec![(1, 100, "00", "01"), (2, 200, "01", "02")],
                Some(vec![(2, 201, "00", "02")]),
            ),
            (
                vec![(1, 101, "00", "01"), (2, 101, "01", "02")], // split from shard 1
                vec![(1, 100, "00", "02")],
                vec![(1, 100, "00", "02")],
                Some(vec![(1, 101, "00", "01"), (2, 101, "01", "02")]),
            ),
            (
                vec![(2, 100, "01", "02")],
                vec![(1, 100, "00", "01")],
                vec![(3, 100, "02", "03")],
                Some(vec![
                    (1, 100, "00", "01"),
                    (2, 100, "01", "02"),
                    (3, 100, "02", "03"),
                ]),
            ),
            (
                vec![(1, 100, "00", "01")],
                vec![(2, 100, "00", "02")], // error as overlapping with same ver
                vec![(1, 100, "00", "01")],
                None,
            ),
            #[cfg_attr(rustfmt, rustfmt_skip)]
            (
                vec![(1, 100, "00", "01"), (2, 100, "01", "03"), (3, 100, "03", "04"), (4, 100, "04", "06"), (7, 102, "06", "07"), (8, 102, "07", "08")],
                vec![(1, 100, "00", "01"), (2, 101, "01", "02"), (3, 101, "02", "04"), (4, 100, "04", "05"), (5, 100, "05", "08")],
                vec![(1, 100, "00", "01"), (2, 100, "01", "03"), (3, 100, "03", "04"), (5, 101, "04", "06"), (6, 101, "06", "07")],
                Some(vec![
                    (1, 100, "00", "01"), (2, 101, "01", "02"), (3, 101, "02", "04"), (5, 101, "04", "06"), (7, 102, "06", "07"), (8, 102, "07", "08"),
                ]),
            ),
        ];

        for (case_idx, (store0, store1, store2, expected)) in cases.into_iter().enumerate() {
            let mut all_shards = HashMap::default();
            make_store_shards(&mut all_shards, 0, store0);
            make_store_shards(&mut all_shards, 1, store1);
            make_store_shards(&mut all_shards, 2, store2);

            let res = BackupCluster::get_leader_shards(all_shards);
            if let Some(expected) = expected {
                let expected_sorted_shards: Vec<u64> = expected.iter().map(|x| x.0).collect();
                let expected_shards: HashMap<u64, BackupShard> =
                    HashMap::from_iter(expected.into_iter().map(|x| (x.0, make_backup_shard(x))));

                let (shards, sorted_shards) = res.unwrap();
                assert_eq!(
                    BTreeMap::from_iter(shards.into_iter()),
                    BTreeMap::from_iter(expected_shards.into_iter()),
                    "case: {}",
                    case_idx
                );
                assert_eq!(sorted_shards, expected_sorted_shards, "case: {}", case_idx);
            } else {
                assert!(res.is_err(), "case: {}", case_idx);
            }
        }
    }

    #[test]
    fn test_gather_and_distribute_tables() {
        let mut shard1 = make_shard(1, b"000", b"001");
        let file101 = make_and_add_file(&mut shard1, 101, 0, 1, b"000", b"000");

        let mut shard2 = make_shard(2, b"001", b"003");
        let file201 = make_and_add_file(&mut shard2, 201, 0, 0, b"000", b"001");
        let file202 = make_and_add_file(&mut shard2, 202, 0, 1, b"001", b"003");
        let _file203 = make_and_add_file(&mut shard2, 203, 1, 1, b"002", b"003");

        let exclusive006 = [b'0', b'0', b'6', 0u8];
        let mut shard3 = make_shard(3, b"003", &exclusive006);
        let _file301 = make_and_add_file(&mut shard3, 301, 0, 1, b"003", b"006");

        let shards =
            HashMap::from_iter(vec![(1, shard1.clone()), (2, shard2.clone()), (3, shard3)]);
        let all_tables = BackupCluster::gather_tables_impl(&shards);
        assert_eq!(all_tables.len(), 4);

        {
            let tables = all_tables.get(b"000".as_slice()).unwrap();
            assert_eq!(tables.len(), 1);
            verify_table(&tables[0], &shard1, &file101, false, false);
        }
        {
            let tables = all_tables.get(b"001".as_slice()).unwrap();
            assert_eq!(tables.len(), 2);
            verify_table(&tables[0], &shard2, &file201, true, false);
            verify_table(&tables[1], &shard2, &file202, false, true);
        }

        verify_tables(&gather_tables_in_range(&all_tables, b"000", b"001"), &[101]);
        verify_tables(
            &gather_tables_in_range(&all_tables, b"000", b"002"),
            &[101, 201, 202],
        );
        verify_tables(
            &gather_tables_in_range(&all_tables, b"000", b"003"),
            &[101, 201, 202, 203],
        );
        verify_tables(
            &gather_tables_in_range(&all_tables, b"001", b"002"),
            &[201, 202],
        );
        verify_tables(
            &gather_tables_in_range(&all_tables, b"001", &exclusive006),
            &[201, 202, 203, 301],
        );
    }

    fn make_shard(shard_id: u64, start: &[u8], end: &[u8]) -> BackupShard {
        let mut meta = ShardMeta::default();
        meta.start = start.to_vec();
        meta.end = end.to_vec();

        let mut shard = BackupShard::default();
        shard.region_id = shard_id;
        shard.meta = meta;
        shard
    }

    fn make_and_add_file(
        shard: &mut BackupShard,
        file_id: u64,
        cf: i8,
        level: u8,
        smallest: &[u8],
        biggest: &[u8],
    ) -> FileMeta {
        let file = FileMeta {
            cf,
            level,
            smallest: smallest.to_vec().into(),
            biggest: biggest.to_vec().into(),
        };
        shard.meta.add_file(
            file_id,
            file.cf as i32,
            file.level as u32,
            &file.smallest,
            &file.biggest,
        );
        file
    }

    fn verify_table(
        table: &BackupTableMeta,
        shard: &BackupShard,
        file: &FileMeta,
        smallest_over_bound: bool,
        biggest_over_bound: bool,
    ) {
        assert_eq!(table.file_meta.smallest, file.smallest);
        assert_eq!(table.start.is_some(), smallest_over_bound);
        if smallest_over_bound {
            assert_eq!(table.start(), shard.start());
        } else {
            assert_eq!(table.start(), file.smallest);
        }

        let mut exclusive_biggest = file.biggest.to_vec();
        exclusive_biggest.push(0u8);
        assert_eq!(table.file_meta.biggest, exclusive_biggest);
        assert_eq!(table.inclusive_biggest(), file.biggest);
        assert_eq!(table.end.is_some(), biggest_over_bound);
        if biggest_over_bound {
            assert_eq!(table.end(), shard.end());
        } else {
            assert_eq!(table.end(), exclusive_biggest);
        }
    }

    fn verify_tables(tables: &[&BackupTableMeta], expect_file_ids: &[u64]) {
        let mut file_ids: Vec<_> = tables.iter().map(|t| t.id).collect();
        file_ids.sort();
        assert_eq!(file_ids, expect_file_ids);
    }
}
