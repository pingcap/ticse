// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    borrow::Cow,
    cmp,
    collections::{BTreeMap, HashMap, HashSet},
    default::Default,
    fmt, mem,
    ops::Deref,
    path::{Path, PathBuf},
    str::FromStr,
    sync::{atomic, atomic::AtomicBool, Arc, RwLock},
    thread,
    time::Duration,
};

use chrono::Local;
use cloud_server::TiKVServer;
use crossbeam::channel::RecvTimeoutError;
use file_system::{IORateLimitMode, IORateLimiter};
use http::{Request, Uri};
use hyper::Body;
use itertools::Itertools;
use kvengine::{dfs::S3FS, FileMeta, IDVer, ShardMeta, ShardStats, ShardTag};
use kvenginepb as pb;
use pd_client::PdClient;
use protobuf::Message;
use rfengine::RfEngine;
use rfenginepb::ClusterBackupMeta;
use rfstore::store::StoreMsg;
use slog_global::{debug, error, info, warn};
use tempdir::TempDir;
use tikv::{config::TiKvConfig, storage::mvcc::Key};
use tikv_util::{box_err, mpsc, time::Instant, HandyRwLock};
use tokio::runtime::Runtime;

use crate::{
    common::{
        create_pd_client, load_peer_raft_state, load_rf_engine_meta, send_request_to_store,
        RawRegion,
    },
    pd_control::{get_keyspace_range, PdControl},
    restore::{get_cluster_backup_meta, RestoreConfig, RestoreKeyspaceArgs},
};

const WORKING_PATH_PREFIX: &str = "tenant-restore";
const ZSTD_COMPRESSION_LEVEL: &str = "5"; // The same as ZSTD_COMPRESSION_LEVEL_FOR_REMOTE.

const REQUEST_RESTORE_SNAPSHOT_RETRY_LIMIT: usize = 10;

type RestoreResult<T> = std::result::Result<T, Box<dyn std::error::Error + Sync + Send>>;

pub(crate) fn execute_restore_keyspace(args: RestoreKeyspaceArgs) {
    match execute_restore_keyspace_impl(&args) {
        Ok(()) => {
            println!(
                "[{}] Restore tenant {} succeed",
                Local::now().to_rfc3339(),
                args.keyspace_name
            );
        }
        Err(err) => {
            eprintln!(
                "[{}] Restore tenant {} error: {:?}",
                Local::now().to_rfc3339(),
                args.keyspace_name,
                err
            );
        }
    }
}

fn execute_restore_keyspace_impl(args: &RestoreKeyspaceArgs) -> RestoreResult<()> {
    let config: RestoreConfig = match std::fs::read(&args.config) {
        Ok(data) => toml::from_slice(&data).unwrap(),
        Err(err) => {
            return Err(box_err!("failed to read config file {:?}", err));
        }
    };

    let pd_client: Arc<dyn PdClient> = Arc::new(create_pd_client(&config.security, &config.pd));
    let keyspace = {
        let pd_control = PdControl::new(config.pd.clone(), config.security.clone());
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(pd_control.get_keyspace_by_name(&args.keyspace_name))?
    };
    assert_eq!(args.keyspace_name, keyspace.name);

    restore_keyspace(
        keyspace.id,
        &args.name,
        args.working_path.as_deref(),
        &config,
        pd_client,
    )
}

pub fn restore_keyspace(
    keyspace_id: u32,
    backup_name: &str,
    working_path: Option<&str>,
    config: &RestoreConfig,
    pd_client: Arc<dyn PdClient>,
) -> RestoreResult<()> {
    let working_dir = match working_path {
        Some(p) => TempDir::new_in(p, WORKING_PATH_PREFIX),
        None => TempDir::new(WORKING_PATH_PREFIX),
    }
    .unwrap();
    let working_path = working_dir.into_path();

    let (keyspace_start, keyspace_end) = get_keyspace_range(keyspace_id);
    println!(
        "[{}] Start restore tenant {} from backup <{}>, tenant id:{} range:[{:?},{:?})",
        Local::now().to_rfc3339(),
        keyspace_id,
        backup_name,
        keyspace_id,
        keyspace_start,
        keyspace_end
    );

    let (cluster_backup, s3fs) = get_cluster_backup_meta(config, backup_name.to_owned());

    let thread_cnt = 8 + cluster_backup.get_stores().len(); // each store need one thread for meta listener.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(thread_cnt)
        .enable_all()
        .build()
        .unwrap();

    let dfs = Arc::new(s3fs);
    let mut cluster = BackupCluster::new(
        &cluster_backup,
        working_path,
        pd_client.clone(),
        dfs,
        keyspace_id,
        &runtime,
    )?;
    println!(
        "[{}] Restore {} shards from backup",
        Local::now().to_rfc3339(),
        cluster.shards_count()
    );

    // trigger initial flush & flush mem-table to S3
    // NOTE: `cluster.shards.meta` is NOT available before `flush_shards` finished.
    let flush_cnt = cluster.flush_shards()?;
    println!("[{}] Flush {} shards", Local::now().to_rfc3339(), flush_cnt);

    // trim over bound shards
    let trimmed_shards_cnt = cluster.trim_over_bound_shards()?;
    println!(
        "[{}] Trim {} over bound shards",
        Local::now().to_rfc3339(),
        trimmed_shards_cnt
    );

    // gather sstables
    let sstables = cluster.gather_sstables();
    let sstables_cnt = sstables.len();
    println!(
        "[{}] Gather {} SSTables",
        Local::now().to_rfc3339(),
        sstables_cnt
    );

    // distribute tables to target regions
    let target_regions = runtime.block_on(get_target_regions(
        &pd_client,
        &keyspace_start,
        &keyspace_end,
    ))?;
    let target_shards = distribute_sstables_to_target_regions(sstables, target_regions);
    println!(
        "[{}] Distribute {} SSTables to {} target regions",
        Local::now().to_rfc3339(),
        sstables_cnt,
        target_shards.len(),
    );

    // TODO: remove replicas on TiFlash
    // TODO: retry on EpochNotMatch from `get_target_regions`.
    let snapshots = cluster.generate_snapshots(target_shards);
    let snapshots_count = snapshots.len();
    restore_snapshots(&runtime, pd_client, snapshots)?;
    println!(
        "[{}] Restore {snapshots_count} regions",
        Local::now().to_rfc3339()
    );

    // truncate ts

    // untag deleted S3 files

    Ok(())
}

#[derive(Default, Clone)]
struct BackupShard {
    pub region_id: u64,
    pub store_id: u64,
    pub peer_id: u64,
    pub need_flush: bool,
    pub meta: Option<ShardMeta>,
    pub(crate) raw_meta: Option<pb::ChangeSet>, // used for kv engine recovery only.
    raft_state: (u64, u64),                     // (raft term, raft committed index)
}

impl fmt::Debug for BackupShard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BackupShard")
            .field("tag", &format!("{}", self.tag()))
            .field("region_id", &self.region_id)
            .field("store_id", &self.store_id)
            .field("peer_id", &self.peer_id)
            .field("need_flush", &self.need_flush)
            .field("meta", &self.to_change_set())
            .field("raw_meta", &self.raw_meta)
            .field("raft_state", &self.raft_state)
            .finish()
    }
}

#[cfg(test)]
impl PartialEq for BackupShard {
    fn eq(&self, other: &Self) -> bool {
        self.region_id == other.region_id
            && self.store_id == other.store_id
            && self.peer_id == other.peer_id
            && self.need_flush == other.need_flush
            && self.to_change_set() == other.to_change_set()
            && self.raw_meta == other.raw_meta
            && self.raft_state == other.raft_state
    }
}

impl BackupShard {
    pub fn tag(&self) -> ShardTag {
        ShardTag::new(
            self.store_id,
            IDVer::new(self.region_id, self.meta.as_ref().map_or(0, |m| m.ver)),
        )
    }

    pub fn ver(&self) -> u64 {
        self.meta().ver
    }

    pub fn start(&self) -> &[u8] {
        &self.meta().start
    }

    pub fn end(&self) -> &[u8] {
        &self.meta().end
    }

    pub fn data_sequence(&self) -> u64 {
        self.meta().data_sequence
    }

    pub fn meta(&self) -> &ShardMeta {
        self.meta.as_ref().unwrap()
    }

    pub fn mut_meta(&mut self) -> &mut ShardMeta {
        self.meta.as_mut().unwrap()
    }

    pub fn to_change_set(&self) -> Option<pb::ChangeSet> {
        self.meta.as_ref().map(|m| m.to_change_set())
    }

    pub fn compare_raft_progress(&self, rhs: &Self) -> cmp::Ordering {
        // Compare (term, committed index, applied index) here.
        Ord::cmp(&self.raft_state, &rhs.raft_state)
            .then_with(|| Ord::cmp(&self.data_sequence(), &rhs.data_sequence()))
    }
}

struct BackupSSTableMeta {
    pub id: u64,
    pub version: u64,
    pub file_meta: FileMeta,
}

impl Deref for BackupSSTableMeta {
    type Target = FileMeta;
    fn deref(&self) -> &Self::Target {
        &self.file_meta
    }
}

impl BackupSSTableMeta {
    pub fn new(shard: &BackupShard, file_id: u64, file_meta: &FileMeta) -> Self {
        Self {
            id: file_id,
            version: shard.meta().base_version + shard.meta().seq,
            file_meta: file_meta.clone(),
        }
    }
}

type BackupSSTableMetaMap = BTreeMap<
    Vec<u8>,                /* BackupSSTableMeta.smallest */
    Vec<BackupSSTableMeta>, /* order by BackupSSTableMeta.biggest */
>;

#[derive(Default)]
struct ShutdownMark(AtomicBool);

impl ShutdownMark {
    pub fn shutdown(&self) {
        self.0.store(true, atomic::Ordering::Release);
    }

    pub fn is_shutdown(&self) -> bool {
        self.0.load(atomic::Ordering::Acquire)
    }
}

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
    // Vec<shard_id> sorted by start_key.
    sorted_shards: Vec<u64>,
    // store_id -> Vec<shard_id>.
    shards_need_flush: HashMap<u64, Vec<u64>>,

    meta_applier: Option<Arc<MetaApplier>>,

    shutdown_mark: Arc<ShutdownMark>,
}

impl Drop for BackupCluster {
    fn drop(&mut self) {
        self.stop_engines();
    }
}

impl BackupCluster {
    pub fn new(
        cluster_meta: &ClusterBackupMeta,
        path: PathBuf,
        pd_client: Arc<dyn PdClient>,
        dfs: Arc<S3FS>,
        keyspace_id: u32,
        runtime: &Runtime,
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
            shutdown_mark: Arc::new(ShutdownMark::default()),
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

        let meta_applier = Arc::new(MetaApplier::default());
        cluster.meta_applier = Some(meta_applier.clone());
        let shutdown_mark = cluster.shutdown_mark.clone();
        runtime.spawn_blocking(move || {
            meta_applier.run(shutdown_mark);
        });

        let stores_id: Vec<_> = cluster.get_all_stores_id().collect();
        for store_id in stores_id {
            cluster.setup_kv_engine(store_id, store_configs.get(&store_id).unwrap(), runtime)?;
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
            None, // TODO: pass `Some(keyspace_id)` in.
        );

        let rf_engine = TiKVServer::init_raft_engine(conf)?;
        self.raft_engines.insert(store_id, rf_engine);
        Ok(())
    }

    // Take all raw metas to release memory.
    fn take_raw_metas(&mut self, store_id: u64) -> HashMap<u64, pb::ChangeSet> {
        let shards = self.store_shards.get(&store_id).unwrap().to_owned();
        let mut raw_metas = HashMap::with_capacity(shards.len());
        for shard_id in shards {
            if self.get_shard_mut(shard_id).is_none() {
                panic!(
                    "shard_id {} not found, store_shards: {:?}, shards: {:?}",
                    shard_id, self.store_shards, self.shards,
                );
            }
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

    fn take_metas_need_flush(&mut self, store_id: u64) -> Vec<(u64 /* shard_id */, ShardMeta)> {
        let shards = self.shards_need_flush.get(&store_id).unwrap().to_owned();
        let mut metas = Vec::with_capacity(shards.len());
        for shard_id in shards {
            metas.push((
                shard_id,
                self.get_shard_mut(shard_id).unwrap().meta.take().unwrap(),
            ));
        }
        metas
    }

    fn put_metas_back(&mut self, metas: HashMap<u64 /* shard_id */, ShardMeta>) {
        for (shard_id, meta) in metas {
            let shard = self.get_shard_mut(shard_id).unwrap();
            let old = shard.meta.replace(meta);
            assert!(old.is_none());
        }
    }

    fn setup_kv_engine(
        &mut self,
        store_id: u64,
        conf: &TiKvConfig,
        runtime: &Runtime,
    ) -> RestoreResult<()> {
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

        // Move metas to meta_applier for `flush_shards`.
        // And move back after flush finished, to detect unexpected meta change.
        let metas = self.take_metas_need_flush(store_id);
        let meta_applier = self.meta_applier.clone().unwrap();
        meta_applier.insert_kv_engine(store_id, kv_engine.clone());
        meta_applier.insert_metas(metas);
        let mark = self.shutdown_mark.clone();
        runtime.spawn_blocking(move || {
            while !mark.is_shutdown() {
                match receiver.recv_timeout(Duration::from_secs(1)) {
                    Ok(msg) => meta_applier.send(store_id, msg),
                    Err(RecvTimeoutError::Timeout) => continue,
                    Err(RecvTimeoutError::Disconnected) => {
                        info!("kvengine meta listener channel disconnected");
                        return;
                    }
                }
            }
        });

        self.kv_engines.insert(store_id, kv_engine);
        Ok(())
    }

    fn stop_engines(&mut self) {
        let raft_engines = mem::take(&mut self.raft_engines);
        for rf in raft_engines.into_values() {
            rf.stop_worker();
            drop(rf);
        }
        let kv_engines = mem::take(&mut self.kv_engines);
        for kv in kv_engines.into_values() {
            drop(kv);
        }
        self.shutdown_mark.shutdown();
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
            if snap.get_start().starts_with(prefix) {
                let raft_last_index = rf.get_last_index(peer_id);
                let need_flush_mem_table = raft_last_index.map_or(false, |last_idx| {
                    assert!(last_idx >= snap.get_data_sequence());
                    last_idx > snap.get_data_sequence()
                });
                let need_initial_flush = meta.has_parent();

                let raft_state = load_peer_raft_state(rf, peer_id, meta.shard_ver).unwrap();
                let hs = raft_state.get_hard_state();

                let shard = BackupShard {
                    region_id,
                    store_id,
                    peer_id,
                    need_flush: need_flush_mem_table || need_initial_flush,
                    meta: Some(ShardMeta::new(rf.get_engine_id(), &meta)),
                    raw_meta: Some(meta),
                    raft_state: (hs.term, hs.commit),
                };
                debug!("collect_prefix_shard: {:?}", shard);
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
                .filter(|&&shard_id| self.get_shard(shard_id).unwrap().need_flush)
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
                    if shard.compare_raft_progress(old).is_gt() {
                        std::mem::swap(old, &mut shard);
                    }
                })
                .or_insert(shard);
        }

        let mut sorted_shards: Vec<u64> = leader_shards
            .values()
            .sorted_by(|a, b| {
                Ord::cmp(a.start(), b.start()).then_with(|| a.compare_raft_progress(b).reverse())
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

    pub fn flush_shards(&mut self) -> RestoreResult<usize /* number of flushed shards */> {
        let mut flush_cnt = 0_usize;
        for store_id in self.get_all_stores_id() {
            let shards_id = self.shards_need_flush.get(&store_id).unwrap();
            // TODO: run in parallel.
            flush_cnt += self.flush_shards_for_store(store_id, shards_id)?;
        }

        for store_id in self.get_all_stores_id() {
            self.check_flushed(store_id, Duration::from_secs(30))?;
        }

        // Take back from meta_applier.
        let metas = self.meta_applier.as_ref().unwrap().take_metas();
        self.put_metas_back(metas);

        // TODO: remove after integration tests are added.
        for &shard_id in self.shards_need_flush.values().flatten() {
            debug!(
                "after flush_shards: {:?}",
                self.get_shard(shard_id).unwrap()
            );
        }

        Ok(flush_cnt)
    }

    fn flush_shards_for_store(
        &self,
        store_id: u64,
        shards_id: &[u64],
    ) -> RestoreResult<usize /* number of flushed shards */> {
        let kv_engine = self.kv_engines.get(&store_id).unwrap();
        for shard_id in shards_id {
            let engine_shard = kv_engine.get_shard(*shard_id).unwrap();
            kv_engine.flush_shard_for_restore(&engine_shard);
        }

        Ok(shards_id.len())
    }

    fn check_flushed(&self, store_id: u64, timeout: Duration) -> RestoreResult<()> {
        let is_flushed = |stats: &ShardStats| {
            stats.flushed && stats.mem_table_size == 0 && stats.mem_table_count == 1
        };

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

    pub fn gather_sstables(&self) -> BackupSSTableMetaMap {
        Self::gather_sstables_impl(&self.shards)
    }

    fn gather_sstables_impl(shards: &HashMap<u64, BackupShard>) -> BackupSSTableMetaMap {
        let mut sstables = BackupSSTableMetaMap::new();
        for shard in shards.values() {
            for (&file_id, file_meta) in shard.meta().all_files() {
                let table = BackupSSTableMeta::new(shard, file_id, file_meta);
                if sstables.contains_key(table.smallest.as_ref()) {
                    sstables
                        .get_mut(table.smallest.as_ref())
                        .unwrap()
                        .push(table);
                } else {
                    sstables.insert(table.smallest.to_vec(), vec![table]);
                }
            }
        }

        for tables in sstables.values_mut() {
            tables.sort_by(|a, b| Ord::cmp(&a.biggest, &b.biggest))
        }

        sstables
    }

    fn trim_over_bound(&mut self, shard_id: u64) -> RestoreResult<bool /* has_trim_over_bound */> {
        let shard = self.get_shard(shard_id).unwrap();
        let kvengine = self.kv_engines.get(&shard.store_id).unwrap();

        let res_cs = kvengine.trim_over_bound_by_meta(shard.meta())?;
        if res_cs.has_trim_over_bound() {
            let shard = self.get_shard_mut(shard_id).unwrap();
            debug!(
                "before trim_over_bound: {:?}, table change: {:?}",
                shard,
                res_cs.get_trim_over_bound()
            );
            shard.mut_meta().apply_change_set(&res_cs);
            debug!("after apply_trim_over_bound: {:?}", shard);
            Ok(true)
        } else {
            Ok(false)
        }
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
            if self.trim_over_bound(shard_id)? {
                trim_shards_cnt += 1;
            }
        }

        Ok(trim_shards_cnt)
    }

    pub fn generate_snapshots(&mut self, target_shards: Vec<ShardMeta>) -> Vec<pb::ChangeSet> {
        target_shards
            .into_iter()
            .map(|meta| {
                let mut cs = meta.to_change_set();
                let snap = cs.take_snapshot();
                cs.set_restore_shard(snap);
                cs
            })
            .collect()
    }
}

struct MetaApplier {
    engines: RwLock<HashMap<u64 /* store_id */, kvengine::Engine>>,
    metas: RwLock<Option<HashMap<u64 /* shard_id */, ShardMeta>>>,
    store_rx: mpsc::Receiver<(u64 /* store_id */, StoreMsg)>,
    store_tx: mpsc::Sender<(u64 /* store_id */, StoreMsg)>,
}

impl Default for MetaApplier {
    fn default() -> Self {
        Self::new()
    }
}

impl MetaApplier {
    fn new() -> Self {
        let (store_tx, store_rx) = tikv_util::mpsc::unbounded();
        Self {
            engines: RwLock::new(HashMap::default()),
            metas: RwLock::new(Some(HashMap::default())),
            store_rx,
            store_tx,
        }
    }

    pub fn insert_kv_engine(&self, store_id: u64, engine: kvengine::Engine) {
        self.engines.wl().insert(store_id, engine);
    }

    pub fn insert_metas(&self, metas: Vec<(u64 /*shard_id*/, ShardMeta)>) {
        self.metas.wl().as_mut().unwrap().extend(metas.into_iter());
    }

    pub fn send(&self, store_id: u64, msg: StoreMsg) {
        self.store_tx.send((store_id, msg)).unwrap()
    }

    pub fn take_metas(&self) -> HashMap<u64, ShardMeta> {
        self.metas.wl().take().unwrap()
    }

    fn run(&self, mark: Arc<ShutdownMark>) {
        'outer: while !mark.is_shutdown() {
            let (store_id, msg) = match self.store_rx.recv_timeout(Duration::from_secs(1)) {
                Ok(m) => m,
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => {
                    info!("MetaApplier: store_rx disconnected");
                    return;
                }
            };
            let guard = self.engines.rl();
            let engine = guard.get(&store_id).unwrap();
            match msg {
                StoreMsg::GenerateEngineChangeSet(mut cs) => {
                    let tag = ShardTag::new(engine.get_engine_id(), IDVer::from_change_set(&cs));
                    let engine_shard = engine.get_shard(cs.shard_id).unwrap();
                    let seq = cmp::max(
                        engine_shard.get_write_sequence(),
                        engine_shard.get_meta_sequence(),
                    ) + 1;
                    cs.set_sequence(seq);
                    debug!("{} apply change set: {:?}", tag, cs);

                    {
                        let mut metas = self.metas.wl();
                        if let Some(metas) = metas.as_mut() {
                            let meta = metas.get_mut(&cs.shard_id).unwrap();
                            meta.apply_change_set(&cs);
                        } else {
                            if cs.has_compaction() {
                                debug!("MetaApplier: ignore changeset: {:?}", cs);
                                engine.meta_committed(&cs, true);
                                continue 'outer;
                            }
                            panic!(
                                "MetaApplier: changeset is lost due to meta map had be taken: {:?}",
                                cs
                            );
                        }
                    }

                    engine.meta_committed(&cs, false);
                    match engine
                        .prepare_change_set(cs, false)
                        .and_then(|cs| engine.apply_change_set(cs))
                    {
                        Ok(()) => debug!("MetaApplier apply change set for {} succeed", tag),
                        Err(err) => {
                            error!("MetaApplier apply change set for {} failed: {:?}", tag, err)
                        }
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

// range: [start, end)
fn gather_sstables_in_range<'a>(
    sstables: &'a BackupSSTableMetaMap,
    start: &[u8],
    end: &[u8],
) -> Vec<&'a BackupSSTableMeta> {
    let mut result = vec![];
    // Search table.smallest < end.
    for (_smallest, tables) in sstables.range(..end.to_vec()) {
        // Search table.biggest >= start.
        // Iterate reversely as tables are ordered by biggest.
        for table in tables.iter().rev() {
            if table.biggest >= start {
                result.push(table);
            } else {
                break;
            }
        }
    }
    result
}

fn distribute_sstables_to_target_regions(
    sstables: BackupSSTableMetaMap,
    regions: Vec<RawRegion>,
) -> Vec<ShardMeta> {
    let mut result = Vec::with_capacity(regions.len());
    for mut region in regions {
        let mut meta = ShardMeta::default();
        meta.id = region.id;
        meta.ver = region.epoch.version;
        meta.start = region.take_start_key();
        meta.end = region.take_end_key();

        let region_tables = gather_sstables_in_range(&sstables, &meta.start, &meta.end);
        for table in region_tables {
            meta.add_file(
                table.id,
                table.file_meta.cf as i32,
                table.file_meta.level as u32,
                &table.smallest,
                &table.biggest,
            );

            if meta.base_version < table.version {
                meta.base_version = table.version;
            }
        }

        result.push(meta);
    }
    result
}

fn restore_snapshots(
    runtime: &Runtime,
    pd_client: Arc<dyn PdClient>,
    snapshots: Vec<pb::ChangeSet>,
) -> RestoreResult<()> {
    let mut handles = Vec::with_capacity(snapshots.len());
    for snap in snapshots {
        let pd_client = pd_client.clone();
        let task = async move { request_restore_snapshot(pd_client, &snap).await };
        handles.push(runtime.spawn(task));
    }

    let errors: Vec<_> = runtime
        .block_on(futures::future::join_all(handles))
        .into_iter()
        .filter_map(|x| x.unwrap().err())
        .collect();
    if !errors.is_empty() {
        Err(box_err!("{:?}", errors))
    } else {
        Ok(())
    }
}

async fn request_restore_snapshot(
    pd_client: Arc<dyn PdClient>,
    cs: &pb::ChangeSet,
) -> RestoreResult<()> {
    let post_data = Cow::from(cs.write_to_bytes().unwrap());
    let mut err = None;
    'retry: for i in 0..REQUEST_RESTORE_SNAPSHOT_RETRY_LIMIT {
        let (region, leader) = match pd_client.get_region_leader_by_id(cs.shard_id).await? {
            Some((region, leader)) => (region, leader),
            None => {
                let err_msg = format!("no leader of region {}", cs.shard_id);
                warn!("{}", err_msg);
                err = box_err!(err_msg);
                tokio::time::sleep(Duration::from_millis(1000)).await;
                continue 'retry;
            }
        };

        let region_ver = region.get_region_epoch().get_version();
        let shard_ver = cs.get_shard_ver();
        if region_ver != shard_ver {
            return Err(box_err!(
                "region version not match (region.ver {}, cs.ver {}), try again",
                region_ver,
                shard_ver
            ));
        }

        let store = pd_client.get_store_async(leader.get_store_id()).await?;
        let tag = ShardTag::new(store.get_id(), IDVer::new(cs.shard_id, cs.shard_ver));

        let uri =
            Uri::from_str(&format!("http://{}/restore-shard", &store.status_address)).unwrap();
        let req = Request::post(uri)
            .body(Body::from(post_data.clone()))
            .unwrap();
        match send_request_to_store(req, &store).await {
            Ok(_resp) => {
                debug!("{} request_restore_snapshot succeed", tag);
                return Ok(());
            }
            Err(e) => {
                let err_msg = format!("{} request_restore_snapshot #{i} error: {:?}", tag, e);
                warn!("{}", err_msg);
                err = box_err!(err_msg);
                tokio::time::sleep(Duration::from_millis(1000)).await;
                continue 'retry;
            }
        }
    }
    Err(err.expect("there must be error"))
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
            shard.meta = Some(ShardMeta::default());
            shard.mut_meta().ver = tuple.1;
            shard.mut_meta().start = tuple.2.as_bytes().to_vec();
            shard.mut_meta().end = tuple.3.as_bytes().to_vec();
            // Use `ver` as raft log index, assume that the newer ver, the faster raft progress.
            shard.raft_state = (10, shard.ver());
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
    fn test_gather_sstables() {
        let mut shard1 = make_shard(1, b"000", b"001");
        make_and_add_file(&mut shard1, 101, 0, 1, b"000", b"000");

        let mut shard2 = make_shard(2, b"001", b"003");
        make_and_add_file(&mut shard2, 201, 0, 0, b"001", b"001");
        make_and_add_file(&mut shard2, 202, 0, 1, b"001", b"002");
        make_and_add_file(&mut shard2, 203, 1, 1, b"002", b"002");

        let mut shard3 = make_shard(3, b"003", b"008");
        make_and_add_file(&mut shard3, 301, 0, 1, b"003", b"006");
        make_and_add_file(&mut shard3, 302, 0, 1, b"006", b"007");
        make_and_add_file(&mut shard3, 303, 1, 1, b"006", b"006");

        let shards =
            HashMap::from_iter(vec![(1, shard1.clone()), (2, shard2.clone()), (3, shard3)]);
        let sstables = BackupCluster::gather_sstables_impl(&shards);
        assert_eq!(sstables.len(), 5);

        verify_sstables(&gather_sstables_in_range(&sstables, b"000", b"001"), &[101]);
        verify_sstables(
            &gather_sstables_in_range(&sstables, b"000", b"002"),
            &[101, 201, 202],
        );
        verify_sstables(
            &gather_sstables_in_range(&sstables, b"000", b"003"),
            &[101, 201, 202, 203],
        );
        verify_sstables(
            &gather_sstables_in_range(&sstables, b"001", b"002"),
            &[201, 202],
        );
        verify_sstables(
            &gather_sstables_in_range(&sstables, &append_zero(b"001"), &append_zero(b"006")),
            &[202, 203, 301, 302, 303],
        );
    }

    fn make_shard(shard_id: u64, start: &[u8], end: &[u8]) -> BackupShard {
        let mut meta = ShardMeta::default();
        meta.start = start.to_vec();
        meta.end = end.to_vec();

        let mut shard = BackupShard::default();
        shard.region_id = shard_id;
        shard.meta = Some(meta);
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
        shard.mut_meta().add_file(
            file_id,
            file.cf as i32,
            file.level as u32,
            &file.smallest,
            &file.biggest,
        );
        file
    }

    fn verify_sstables(sstables: &[&BackupSSTableMeta], expected_file_ids: &[u64]) {
        let mut file_ids: Vec<_> = sstables.iter().map(|t| t.id).collect();
        file_ids.sort();
        assert_eq!(file_ids, expected_file_ids);
    }

    fn append_zero(key: &[u8]) -> Vec<u8> {
        let mut res = key.to_vec();
        res.push(0);
        res
    }
}
