// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    borrow::Cow,
    cmp,
    collections::{HashMap, HashSet},
    default::Default,
    mem,
    path::{Path, PathBuf},
    str::FromStr,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    thread,
    time::Duration,
};

use cloud_server::TiKVServer;
use file_system::{IORateLimitMode, IORateLimiter};
use http::{Request, Uri};
use hyper::Body;
use itertools::Itertools;
use kvengine::{dfs::S3FS, IDVer, ShardStats, ShardTag};
use kvenginepb as pb;
use kvproto::metapb::Region;
use pd_client::PdClient;
use protobuf::Message;
use rfengine::RfEngine;
use rfenginepb::ClusterBackupMeta;
use rfstore::store::StoreMsg;
use slog_global::{debug, error, info, warn};
use tempdir::TempDir;
use tikv::{config::TiKvConfig, storage::mvcc::Key};
use tikv_util::{box_err, mpsc, time::Instant};
use tokio::runtime::Runtime;

use crate::{
    common::{create_pd_client, send_request_to_store},
    pd_control::{get_keyspace_range, PdControl},
    restore::{get_cluster_backup_meta, RestoreConfig, RestoreKeyspaceArgs},
    unsafe_recover::load_engine_meta,
};

const WORKING_PATH_PREFIX: &str = "tenant-restore";
const ZSTD_COMPRESSION_LEVEL: &str = "5"; // The same as ZSTD_COMPRESSION_LEVEL_FOR_REMOTE.

const REQUEST_RESTORE_SNAPSHOT_RETRY_LIMIT: usize = 10;

type RestoreResult<T> = std::result::Result<T, Box<dyn std::error::Error + Sync + Send>>;

pub(crate) fn execute_restore_keyspace(args: RestoreKeyspaceArgs) -> RestoreResult<()> {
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
        info!("keyspace: {:?}", keyspace);
        keyspace.id
    };
    let (keyspace_start, keyspace_end) = get_keyspace_range(keyspace_id);
    info!("keyspace range: [{:?},{:?})", keyspace_start, keyspace_end);

    let (cluster_backup, s3fs) = get_cluster_backup_meta(&config, args.name);
    let dfs = Arc::new(s3fs);
    let mut cluster = BackupCluster::new(
        &cluster_backup,
        working_path,
        pd_client.clone(),
        dfs,
        keyspace_id,
    )?;

    // flush mem-table to S3
    cluster.flush_mem_table()?;

    // get backup shards ready
    let target_regions = runtime.block_on(get_target_regions(
        &pd_client,
        &keyspace_start,
        &keyspace_end,
    ))?;
    info!("target_regions: {:?}", target_regions);

    let aligned_regions = cluster.rearrange_shards(target_regions)?;
    info!("aligned_regions: {:?}", aligned_regions);

    // TODO: remove replicas on TiFlash
    // TODO: retry on EpochNotMatch from `get_target_regions`.
    let snapshots = cluster.take_shards_and_generate_snapshots(aligned_regions);
    restore_snapshots(&runtime, pd_client, snapshots)?;

    // truncate ts

    // untag deleted S3 files

    Ok(())
}

#[derive(Debug, Default)]
struct BackupShard {
    pub region_id: u64,
    pub store_id: u64,
    pub _peer_id: u64,
    pub need_flush_mem_table: bool,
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

    pub fn is_newer(&self, rhs: &Self) -> bool {
        self.ver() > rhs.ver()
            || (self.ver() == rhs.ver()
                && self.meta.get_snapshot().get_data_sequence()
                    > rhs.meta.get_snapshot().get_data_sequence())
    }
}

#[derive(Debug, PartialEq)]
struct AlignedRegion {
    target_region: Region,
    backup_shards_id: Vec<u64>,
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
    // shard_id sorted by start_key.
    sorted_shards: Vec<u64>,

    // To generate shard id for local merge.
    next_shard_id: AtomicU64,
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
            next_shard_id: Default::default(),
        };

        for store in &cluster_meta.stores {
            cluster.setup_raft_engine(store.get_store_id(), cluster_meta)?;
        }
        cluster.load_shards()?;

        for store_id in cluster.get_all_stores_id() {
            cluster.setup_kv_engine(store_id)?;
        }
        Ok(cluster)
    }

    fn next_shard_id(&self) -> u64 {
        self.next_shard_id.fetch_add(1, Ordering::Release)
    }

    fn get_store_path(&self, store_id: u64) -> PathBuf {
        self.path.join(store_id.to_string())
    }

    fn setup_raft_engine(
        &mut self,
        store_id: u64,
        cluster_backup: &ClusterBackupMeta,
    ) -> RestoreResult<()> {
        let store_path = self.get_store_path(store_id);
        let raft_db_path = store_path.join("raft");
        rfengine::restore(
            self.dfs.clone(),
            cluster_backup,
            store_id,
            raft_db_path.as_path(),
            false, // load_raft_log = false, as we don't need peer replication.
        );

        let conf = self.new_config(store_path.as_path());
        let wal_size = conf.rfengine.target_file_size.0 as usize;
        let compression_threshold = conf.rfengine.batch_compression_threshold.0 as usize;

        let rf_engine = RfEngine::open(raft_db_path.as_path(), wal_size, compression_threshold)?;
        self.raft_engines.insert(store_id, rf_engine);
        Ok(())
    }

    fn setup_kv_engine(&mut self, store_id: u64) -> RestoreResult<()> {
        let rf_engine = match self.raft_engines.get(&store_id) {
            Some(rf_engine) => rf_engine,
            None => return Ok(()),
        };

        let store_path = self.get_store_path(store_id);
        let config = TiKVServer::init_config(self.new_config(store_path.as_path())).get_current();
        let kv_opts = TiKVServer::init_kv_engine_options(&config);
        let opts = Arc::new(kv_opts);

        let recoverer = rfstore::store::RecoverHandler::new(rf_engine.clone());
        let meta_iter = MetaIterator::new(store_id, self);
        let id_allocator = Arc::new(cloud_server::PdIDAllocator {
            pd: self.pd_client.clone(),
        });
        let io_rate_limiter = Arc::new(IORateLimiter::new(IORateLimitMode::WriteOnly, true, true));
        io_rate_limiter
            .set_io_rate_limit(config.storage.io_rate_limit.max_bytes_per_sec.0 as usize);
        let (sender, receiver) = tikv_util::mpsc::unbounded();
        let meta_change_listener = Box::new(rfstore::store::MetaChangeListener { sender });

        let kv_engine = kvengine::Engine::open(
            self.dfs.clone(),
            opts,
            meta_iter,
            recoverer,
            id_allocator,
            meta_change_listener,
            io_rate_limiter,
        )
        .unwrap();

        let meta_applier = MetaApplier::new(kv_engine.clone(), receiver);
        thread::spawn(move || {
            meta_applier.run();
        });

        self.kv_engines.insert(store_id, kv_engine);
        Ok(())
    }

    pub(crate) fn get_shards_need_flush_mem_table(&self, store_id: u64) -> Vec<u64> {
        self.store_shards
            .get(&store_id)
            .map_or(vec![], |shards_id| {
                shards_id
                    .iter()
                    .filter(|shard_id| self.get_shard(**shard_id).unwrap().need_flush_mem_table)
                    .copied()
                    .collect()
            })
    }

    fn new_config(&self, base_dir: &Path) -> TiKvConfig {
        let mut config = TiKvConfig::default();
        config.storage.data_dir = base_dir.to_str().unwrap().to_string();
        config.dfs.zstd_compression_level = ZSTD_COMPRESSION_LEVEL.to_string();
        config.rocksdb.max_background_jobs = 2;
        config.rocksdb.max_sub_compactions = 1;
        config
    }

    fn collect_prefix_shards(store_id: u64, rf: &RfEngine, prefix: &[u8]) -> Vec<BackupShard> {
        let region_peers = rf.get_region_peer_map();
        let mut prefix_shards = Vec::with_capacity(region_peers.len());
        for (region_id, peer_id) in region_peers {
            if region_id == 0 {
                continue;
            }
            let meta = load_engine_meta(rf, peer_id);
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
                    _peer_id: peer_id,
                    need_flush_mem_table,
                    meta,
                };
                prefix_shards.push(shard);
            }
        }
        prefix_shards
    }

    fn load_shards(&mut self) -> RestoreResult<()> {
        let mut max_shard_id = 0u64;
        for (store_id, rf_engine) in &self.raft_engines {
            let shards = Self::collect_prefix_shards(*store_id, rf_engine, &self.keyspace_prefix);
            for mut shard in shards {
                max_shard_id = cmp::max(max_shard_id, shard.region_id);
                self.shards
                    .entry(shard.region_id)
                    .and_modify(|old| {
                        if shard.is_newer(old) {
                            std::mem::swap(old, &mut shard);
                        }
                    })
                    .or_insert(shard);
            }
        }
        info!("load_shards: {:?}", self.shards);

        self.next_shard_id
            .store(max_shard_id + 1, Ordering::Relaxed);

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
        info!("sorted_shards: {:?}", self.sorted_shards);

        self.verify_shards()
    }

    fn insert_merged_shard(&mut self, shard: BackupShard) {
        assert!(self.get_shard(shard.region_id).is_none());

        let region_id = shard.region_id;
        self.store_shards
            .entry(shard.store_id)
            .and_modify(|ids| ids.push(region_id))
            .or_insert_with(|| vec![region_id]);
        self.shards.insert(region_id, shard);

        // Do NOT insert `sorted_shards` as the new merged shard overlap with existing shards.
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

    #[inline]
    fn get_all_stores_id(&self) -> impl ExactSizeIterator<Item = u64> + '_ {
        self.store_shards.keys().copied()
    }

    // Return number of flushed shards.
    pub fn flush_mem_table(&self) -> RestoreResult<usize> {
        let mut flush_cnt = 0_usize;
        for store_id in self.get_all_stores_id() {
            let shards_id = self.get_shards_need_flush_mem_table(store_id);
            // TODO: run in parallel.
            self.flush_store_mem_table(store_id, &shards_id)?;
            flush_cnt += 1;
        }

        for store_id in self.get_all_stores_id() {
            self.check_mem_table_flushed(store_id, Duration::from_secs(30))?;
        }

        Ok(())
    }

    fn flush_store_mem_table(&self, store_id: u64, shards_id: &Vec<u64>) -> RestoreResult<usize> {
        let kv_engine = self.kv_engines.get(&store_id).unwrap();
        let mut flush_cnt = 0_usize;
        for shard_id in shards_id {
            let shard = self.get_shard(*shard_id).unwrap();
            if !shard.need_flush_mem_table {
                continue;
            }
            let engine_shard = kv_engine.get_shard(*shard_id).unwrap();
            kv_engine.flush_mem_table_for_restore(&engine_shard);
            flush_cnt += 1;
        }

        Ok(())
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

    // NOTE: `sorted_backup_shards_id` & `sorted_target_regions` must be sorted by start_key.
    fn align_regions_impl(
        sorted_backup_shards_id: &[u64],
        backup_shards: &HashMap<u64, BackupShard>,
        sorted_target_regions: Vec<Region>,
    ) -> Vec<AlignedRegion> {
        let mut aligned_regions = Vec::with_capacity(sorted_target_regions.len());
        let mut idx = 0;

        let key_in_shard =
            |key: &[u8], shard: &BackupShard| key >= shard.start() && key < shard.end();

        let get_backup_shard =
            |idx: usize| backup_shards.get(&sorted_backup_shards_id[idx]).unwrap();

        for target_region in sorted_target_regions {
            // Check overlapping with previous backup_region.
            if idx > 0 && key_in_shard(target_region.get_start_key(), get_backup_shard(idx - 1)) {
                idx -= 1;
            }

            let mut aligned_shards_id = vec![];
            while idx < sorted_backup_shards_id.len()
                && get_backup_shard(idx).start() < target_region.get_end_key()
            {
                aligned_shards_id.push(sorted_backup_shards_id[idx]);
                idx += 1;
            }

            aligned_regions.push(AlignedRegion {
                target_region,
                backup_shards_id: aligned_shards_id,
            });
        }

        aligned_regions
    }

    fn get_aligned_regions(&self, target_regions: Vec<Region>) -> Vec<AlignedRegion> {
        let target_regions_count = target_regions.len();
        let start_key = target_regions.first().unwrap().get_start_key().to_vec();
        let end_key = target_regions.last().unwrap().get_end_key().to_vec();

        let aligned_regions =
            Self::align_regions_impl(&self.sorted_shards, &self.shards, target_regions);

        assert_eq!(target_regions_count, aligned_regions.len());
        let first_shard_id = *aligned_regions
            .first()
            .unwrap()
            .backup_shards_id
            .first()
            .unwrap();
        assert_eq!(self.get_shard(first_shard_id).unwrap().start(), start_key);
        let last_shard_id = *aligned_regions
            .last()
            .unwrap()
            .backup_shards_id
            .last()
            .unwrap();
        assert_eq!(self.get_shard(last_shard_id).unwrap().end(), end_key);

        aligned_regions
    }

    fn apply_trim_over_bound(shard: &mut BackupShard, mut tc: pb::TableChange) {
        let snap = shard.meta.mut_snapshot();

        // Group files by level.
        let mut grouped = HashMap::new();
        for deleted in tc.take_table_deletes().into_iter() {
            grouped
                .entry(deleted.get_level() == 0)
                .or_insert_with(|| (Vec::new(), Vec::new()))
                .0
                .push(deleted.get_id());
        }
        for created in tc.take_table_creates().into_iter() {
            grouped
                .entry(created.get_level() == 0)
                .or_insert_with(|| (Vec::new(), Vec::new()))
                .1
                .push(created);
        }

        for (is_l0, (deletes, creates)) in grouped {
            if is_l0 {
                if !deletes.is_empty() {
                    let new_l0 = snap
                        .take_l0_creates()
                        .into_iter()
                        .filter(|t| !deletes.contains(&t.id))
                        .collect();
                    snap.set_l0_creates(new_l0);
                }
                for mut t in creates {
                    snap.mut_l0_creates().push(pb::L0Create {
                        id: t.id,
                        smallest: t.take_smallest(),
                        biggest: t.take_biggest(),
                        ..Default::default()
                    });
                }
            } else {
                if !deletes.is_empty() {
                    let new_cfs = snap
                        .take_table_creates()
                        .into_iter()
                        .filter(|t| !deletes.contains(&t.id))
                        .collect();
                    snap.set_table_creates(new_cfs);
                }
                for t in creates {
                    snap.mut_table_creates().push(t);
                }
            }
        }
    }

    fn trim_over_bound(&mut self, shard_id: u64) -> RestoreResult<()> {
        let shard = self.get_shard(shard_id).unwrap();
        let kvengine = &self.stores.get(&shard.store_id).unwrap().kv;

        let mut res_cs = kvengine.trim_snapshot_over_bound(&shard.meta)?;
        if res_cs.has_trim_over_bound() {
            let shard = self.get_shard_mut(shard_id).unwrap();
            info!(
                "before trim_over_bound: {:?}, table change: {:?}",
                shard,
                res_cs.get_trim_over_bound()
            );
            Self::apply_trim_over_bound(shard, res_cs.take_trim_over_bound());
            info!("after apply_trim_over_bound: {:?}", shard);
        }

        Ok(())
    }

    fn trim_over_bound_shards(
        &mut self,
        aligned_regions: &mut [AlignedRegion],
    ) -> RestoreResult<()> {
        let mut unique_shards = HashSet::new();
        for region in aligned_regions
            .iter()
            .filter(|x| x.backup_shards_id.len() > 1)
        {
            for shard_id in &region.backup_shards_id {
                if unique_shards.contains(shard_id) {
                    continue;
                }
                unique_shards.insert(*shard_id);

                // TODO: Run in parallel.
                self.trim_over_bound(*shard_id)?;
            }
        }

        Ok(())
    }

    fn local_merge_shards(&mut self, shards_id: &[u64]) -> RestoreResult<BackupShard> {
        // Merge other shards to shards_id[0].
        let first_shard = self.get_shard(*shards_id.first().unwrap()).unwrap();
        let last_shard = self.get_shard(*shards_id.last().unwrap()).unwrap();

        let region_id = self.next_shard_id();
        let mut new_shard = BackupShard {
            region_id,
            store_id: first_shard.store_id,
            peer_id: first_shard.peer_id,
            meta: first_shard.meta.clone(),
        };
        let new_snap = new_shard.meta.mut_snapshot();

        let mut mem_tbl_ver = new_snap.get_base_version() + first_shard.meta.get_sequence();
        let mut shard_ver = first_shard.ver();

        let mut do_merge = |source: &BackupShard| {
            let source_snap = source.meta.get_snapshot();
            shard_ver = cmp::max(shard_ver, source.ver());
            mem_tbl_ver = cmp::max(
                mem_tbl_ver,
                source_snap.get_base_version() + source.meta.get_sequence(),
            );
            for l0_tbls in source_snap.get_l0_creates() {
                new_snap.mut_l0_creates().push(l0_tbls.clone());
            }
            for tbl in source_snap.get_table_creates() {
                new_snap.mut_table_creates().push(tbl.clone());
            }
        };
        shards_id
            .iter()
            .skip(1)
            .for_each(|shard_id| do_merge(self.get_shard(*shard_id).unwrap()));

        new_snap.set_end(last_shard.end().to_vec());
        new_snap.set_base_version(mem_tbl_ver - first_shard.meta.get_sequence());
        new_shard.meta.set_shard_id(region_id);
        // `shard_ver` is not necessary for restore, but just stay the same as region merge.
        new_shard.meta.set_shard_ver(shard_ver + 1);

        Ok(new_shard)
    }

    pub fn rearrange_shards(
        &mut self,
        target_regions: Vec<Region>,
    ) -> RestoreResult<Vec<AlignedRegion>> {
        let mut aligned_regions = self.get_aligned_regions(target_regions);
        info!("aligned_regions: {:?}", aligned_regions);

        self.trim_over_bound_shards(&mut aligned_regions)?;

        for aligned_region in aligned_regions
            .iter_mut()
            .filter(|x| x.backup_shards_id.len() > 1)
        {
            let merged_shard = self.local_merge_shards(&aligned_region.backup_shards_id)?;

            info!(
                "local_merge_shards: {:?} merge into {:?}",
                aligned_region.backup_shards_id, merged_shard
            );
            aligned_region.backup_shards_id = vec![merged_shard.region_id];
            self.insert_merged_shard(merged_shard);
        }

        Ok(aligned_regions)
    }

    pub fn take_shards_and_generate_snapshots(
        &mut self,
        aligned_regions: Vec<AlignedRegion>,
    ) -> Vec<pb::ChangeSet> {
        let mut snapshots = Vec::with_capacity(aligned_regions.len());
        for r in aligned_regions {
            let target_region = r.target_region;

            assert_eq!(r.backup_shards_id.len(), 1);
            let shard = self.get_shard_mut(r.backup_shards_id[0]).unwrap();
            assert_eq!(shard.start(), target_region.get_start_key());
            assert_eq!(shard.end(), target_region.get_end_key());

            let mut cs = mem::take(&mut shard.meta);
            let snap = cs.take_snapshot();
            cs.set_restore_shard(snap);
            cs.shard_id = target_region.get_id();
            cs.shard_ver = target_region.get_region_epoch().get_version();

            snapshots.push(cs);
        }

        snapshots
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
                StoreMsg::GenerateEngineChangeSet(mut cs) => {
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

struct MetaIterator<'a> {
    store_id: u64,
    cluster: &'a BackupCluster,
}

impl<'a> MetaIterator<'a> {
    pub fn new(store_id: u64, cluster: &'a BackupCluster) -> Self {
        Self { store_id, cluster }
    }
}

impl<'a> kvengine::MetaIterator for MetaIterator<'a> {
    fn iterate<F>(&self, mut f: F) -> kvengine::Result<()>
    where
        F: FnMut(kvenginepb::ChangeSet),
    {
        for shard_id in self.cluster.get_shards_need_flush_mem_table(self.store_id) {
            let shard = self.cluster.get_shard(shard_id).unwrap();
            f(shard.meta.to_owned());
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
) -> RestoreResult<Vec<Region>> {
    let encoded_start_key = Key::from_raw(start_key).into_encoded();
    let encoded_end_key = Key::from_raw(end_key).into_encoded();

    let mut regions = vec![];
    let mut next_key = encoded_start_key.clone();
    while next_key < encoded_end_key {
        let mut region = pd_client.get_region_async(&next_key).await?;
        next_key = region.get_end_key().to_vec();

        let raw_start_key = Key::from_encoded(region.take_start_key()).into_raw()?;
        let raw_end_key = Key::from_encoded(region.take_end_key()).into_raw()?;
        region.set_start_key(raw_start_key);
        region.set_end_key(raw_end_key);
        regions.push(region);
    }

    verify_regions_boundary(start_key, end_key, &regions)?;
    Ok(regions)
}

fn verify_regions_boundary(
    start_key: &[u8],
    end_key: &[u8],
    regions: &[Region],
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

    Ok(())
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
                info!("{} request_restore_snapshot succeed", tag);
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
    use super::*;

    #[test]
    fn test_align_regions() {
        let cases = vec![
            // backup_regions, target_regions, align_regions_id
            (vec![0, 10], vec![0, 10], vec![vec![0]]),
            (vec![0, 5, 10], vec![0, 5, 10], vec![vec![0], vec![5]]),
            (
                vec![0, 3, 6, 10],
                vec![0, 5, 10],
                vec![vec![0, 3], vec![3, 6]],
            ),
            (
                vec![0, 5, 10],
                vec![0, 3, 6, 10],
                vec![vec![0], vec![0, 5], vec![5]],
            ),
            #[cfg_attr(rustfmt, rustfmt_skip)]
            (
                vec![   0,       2,                4,       6, 7, 8, 9, 10],
                vec![   0,       2,       3,       4,       6,          10],
                vec![vec![0], vec![2], vec![2], vec![4], vec![6,7,8,9]],
            ),
        ];

        let make_regions = |keys: Vec<u64>| -> Vec<Region> {
            let mut regions = Vec::with_capacity(keys.len() - 1);
            for w in keys.as_slice().windows(2) {
                regions.push(Region {
                    id: w[0],
                    start_key: w[0].to_be_bytes().to_vec(),
                    end_key: w[1].to_be_bytes().to_vec(),
                    ..Default::default()
                });
            }

            regions
        };

        let make_backup_shards = |regions: Vec<Region>| {
            let mut shards = HashMap::with_capacity(regions.len());
            let mut shards_id = Vec::with_capacity(regions.len());
            for mut r in regions {
                let mut shard = BackupShard::default();
                shard.region_id = r.id;
                shard.meta.mut_snapshot().set_start(r.take_start_key());
                shard.meta.mut_snapshot().set_end(r.take_end_key());

                shards_id.push(shard.region_id);
                shards.insert(shard.region_id, shard);
            }

            (shards, shards_id)
        };

        for (case_idx, (backup_shards_key, target_regions_key, expected_regions_id)) in
            cases.into_iter().enumerate()
        {
            let backup_regions = make_regions(backup_shards_key);
            let (backup_shards, backup_shards_id) = make_backup_shards(backup_regions);

            let target_regions = make_regions(target_regions_key);

            let mut expected = Vec::with_capacity(target_regions.len());
            for (i, target_region) in target_regions.clone().into_iter().enumerate() {
                expected.push(AlignedRegion {
                    target_region,
                    backup_shards_id: expected_regions_id[i].clone(),
                });
            }

            let aligned_regions = BackupCluster::align_regions_impl(
                &backup_shards_id,
                &backup_shards,
                target_regions,
            );
            assert_eq!(aligned_regions, expected, "case: {}", case_idx);
        }
    }
}
