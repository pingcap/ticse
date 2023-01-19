// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cmp,
    cmp::Ordering,
    collections::{HashMap, HashSet},
    mem,
    path::{Path, PathBuf},
    sync::Arc,
    thread,
    time::Duration,
};

use cloud_server::TiKVServer;
use file_system::{IORateLimitMode, IORateLimiter};
use itertools::Itertools;
use kvengine::{dfs::S3FS, IDVer, ShardStats, ShardTag};
use kvenginepb as pb;
use pd_client::PdClient;
use rfengine::RfEngine;
use rfenginepb::ClusterBackupMeta;
use rfstore::store::StoreMsg;
use slog_global::{debug, error, warn};
use tempdir::TempDir;
use tikv::config::TiKvConfig;
use tikv_util::{box_err, mpsc, time::Instant};

use crate::{
    common,
    common::create_pd_client,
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

#[derive(Debug, Default, PartialEq)]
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

    pub fn seq(&self) -> u64 {
        self.meta.get_snapshot().get_data_sequence()
    }

    pub fn is_data_newer(&self, rhs: &Self) -> bool {
        self.compare_data_version(rhs).is_gt()
    }

    pub fn compare_data_version(&self, rhs: &Self) -> Ordering {
        Ord::cmp(&self.ver(), &rhs.ver()).then_with(|| Ord::cmp(&self.seq(), &rhs.seq()))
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
            raft_engines: Default::default(),
            kv_engines: Default::default(),
            store_shards: Default::default(),
            sorted_shards: Default::default(),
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

    fn setup_kv_engine(&mut self, store_id: u64, conf: &TiKvConfig) -> RestoreResult<()> {
        let rf_engine = self.raft_engines.get(&store_id).unwrap();
        let recoverer = rfstore::store::RecoverHandler::new(rf_engine.clone());
        let meta_iter = MetaIterator::new(store_id, self);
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
            let meta = match common::load_rf_engine_meta(rf, peer_id) {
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
                        Ordering::Equal => {
                            return Err(box_err!(
                                "overlapping shards should not have same version, left:{:?}, right:{:?}",
                                left,
                                right
                            ));
                        }
                        Ordering::Less => {
                            shards_to_remove.insert(left.region_id);
                            continue 'outer;
                        }
                        Ordering::Greater => {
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

    pub fn get_all_shards(&self) -> &HashMap<u64, BackupShard> {
        &self.shards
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
            flush_cnt += self.flush_store_mem_table(store_id, &shards_id)?;
        }

        for store_id in self.get_all_stores_id() {
            self.check_mem_table_flushed(store_id, Duration::from_secs(30))?;
        }

        Ok(flush_cnt)
    }

    fn flush_store_mem_table(&self, store_id: u64, shards_id: &[u64]) -> RestoreResult<usize> {
        let kv_engine = self.kv_engines.get(&store_id).unwrap();
        let mut flush_cnt = 0_usize;
        for shard_id in shards_id {
            let shard = self.get_shard(*shard_id).unwrap();
            assert!(shard.need_flush_mem_table);
            let engine_shard = kv_engine.get_shard(*shard_id).unwrap();
            kv_engine.flush_mem_table_for_restore(&engine_shard);
            flush_cnt += 1;
        }

        Ok(flush_cnt)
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
            std::thread::sleep(Duration::from_millis(500));
        }

        let stats: Vec<_> = kv_engine
            .get_all_shard_stats()
            .into_iter()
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
                StoreMsg::GenerateEngineChangeSet(mut cs) => {
                    let tag =
                        ShardTag::new(self.engine.get_engine_id(), IDVer::from_change_set(&cs));
                    let shard = self.engine.get_shard(cs.shard_id).unwrap();
                    let seq = cmp::max(shard.get_write_sequence(), shard.get_meta_sequence()) + 1;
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
            shard.meta.shard_ver = tuple.1;
            shard
                .meta
                .mut_snapshot()
                .set_start(tuple.2.as_bytes().to_vec());
            shard
                .meta
                .mut_snapshot()
                .set_end(tuple.3.as_bytes().to_vec());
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
}
