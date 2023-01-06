// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    borrow::Cow,
    collections::HashMap,
    default::Default,
    mem,
    path::{Path, PathBuf},
    str::FromStr,
    sync::Arc,
    thread,
    time::Duration,
};

use cloud_server::TiKVServer;
use http::{Request, Uri};
use hyper::Body;
use itertools::Itertools;
use kvengine::{dfs::S3FS, IDVer, ShardStats, ShardTag};
use kvenginepb::ChangeSet;
use kvproto::metapb::{Peer, Region, RegionEpoch};
use pd_client::PdClient;
use protobuf::Message;
use rfengine::RfEngine;
use rfenginepb::ClusterBackupMeta;
use rfstore::store::{Engines, StoreMsg, StoreMsg::GenerateEngineChangeSet};
use slog_global::{error, info};
use tempdir::TempDir;
use tikv::{config::TiKvConfig, storage::mvcc::Key};
use tikv_client::transaction::Client as TiKVClient;
use tikv_util::{box_err, mpsc, time::Instant};
use tokio::runtime::Runtime;

use crate::{
    common::{
        create_pd_client, get_keyspace_range, send_request_to_pd_restful, send_request_to_store,
        KeyspaceMeta,
    },
    restore::{get_cluster_backup_meta, RestoreConfig, RestoreKeyspaceArgs},
    unsafe_recover::load_engine_meta,
};

const PD_KEYSPACE_PATH: &str = "/pd/api/v2/keyspaces";
const PD_OPERATOR_PATH: &str = "/pd/api/v1/operators";

const MERGE_REGION_TIMEOUT: Duration = Duration::from_secs(30);
const REQUEST_RESTORE_SNAPSHOT_RETRY_LIMIT: usize = 30;

type RestoreResult<T> = std::result::Result<T, Box<dyn std::error::Error + Sync + Send>>;

pub(crate) fn execute_restore_keyspace(args: RestoreKeyspaceArgs) -> RestoreResult<()> {
    let config: RestoreConfig = match std::fs::read(args.config) {
        Ok(data) => toml::from_slice(&data).unwrap(),
        Err(err) => {
            let err_msg = format!("failed to read config file {err:?}");
            error!("{}", err_msg);
            return Err(box_err!(err_msg));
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

    let tikv_client = Arc::new({
        let tikv_client_config = if config.security.ca_path.is_empty() {
            tikv_client::Config::default()
        } else {
            tikv_client::Config::default().with_security(
                config.security.ca_path.clone(),
                config.security.cert_path.clone(),
                config.security.key_path.clone(),
            )
        };
        let tikv_client = runtime.block_on(TiKVClient::new_with_config(
            config.pd.endpoints.clone(),
            tikv_client_config,
            Some(slog_global::get_global().new(slog::o!())),
        ))?;
        tikv_client
    });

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
            return Err(box_err!(err_msg));
        }
    };
    let (start_key, end_key) = get_keyspace_range(keyspace_id);
    info!("keyspace range: [{:?}, {:?})", start_key, end_key);

    let (cluster_backup, s3fs) = get_cluster_backup_meta(&config, args.name);
    let dfs = Arc::new(s3fs);
    let mut cluster =
        BackupCluster::new(&cluster_backup, path, pd_client.clone(), dfs, keyspace_id)?;

    // flush mem-table to S3
    cluster.flush_mem_table()?;

    // replace peers
    // let stores = {
    //     let store_vec = get_all_stores_except_tiflash(pd_client.as_ref()).unwrap();
    //     let mut stores = HashMap::new();
    //     for store in store_vec {
    //         stores.insert(store.id, store);
    //     }
    //     Arc::new(stores)
    // };
    // let mut handles = vec![];
    // // let (tx, rx) = std::sync::mpsc::sync_channel(cnt);
    // for (store_id, regions) in cluster.get_store_leaders() {
    //     for region_id in regions {
    //         let stores = stores.clone();
    //         handles.push(runtime.spawn(replace_peers(pd_client.clone(), stores, *region_id)));
    //         break;
    //     }
    // }
    // let errors: Vec<_> = runtime
    //     .block_on(futures::future::join_all(handles))
    //     .into_iter()
    //     .filter_map(|x| x.unwrap().err())
    //     .collect();
    // if !errors.is_empty() {
    //     return Err(box_err!(errors.first().unwrap()));
    // }

    let expected_split_keys = cluster.get_split_keys();
    info!("expected_split_keys: {:?}", expected_split_keys);

    let new_regions = runtime.block_on(rearrange_regions(
        &config,
        &runtime,
        pd_client.clone(),
        tikv_client,
        start_key,
        end_key,
        expected_split_keys,
        false,
    ))?;
    let snapshots = cluster.generate_snapshots(&new_regions);
    restore_snapshots(&runtime, pd_client, snapshots)?;

    // truncate ts

    // untag deleted S3 files

    Ok(())
}

#[derive(Debug)]
struct BackupShard {
    pub region_id: u64,
    pub store_id: u64,
    pub peer_id: u64,
    pub meta: ChangeSet,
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

    // pub fn get_store_leaders(&self) -> &HashMap<u64, Vec<u64>> {
    //     &self.store_leaders
    // }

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
        config.dfs.zstd_compression_level = "3".to_string();
        config.rocksdb.max_background_jobs = 2;
        config.rocksdb.max_sub_compactions = 1;
        config
    }

    fn load_shards(&mut self) -> RestoreResult<()> {
        for (store_id, store) in &self.stores {
            let shards = collect_prefix_shards(*store_id, &store.raft, &self.keyspace_prefix);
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
        info!("shards: {:?}", self.shards);

        for (region_id, shard) in &self.shards {
            self.store_shards
                .entry(shard.store_id)
                .and_modify(|leaders| leaders.push(*region_id))
                .or_insert_with(|| vec![*region_id]);
        }
        info!("store_leaders: {:?}", self.store_shards);

        self.sorted_shards = self
            .shards
            .values()
            .sorted_by(|a, b| Ord::cmp(a.start(), b.start()))
            .map(|x| x.region_id)
            .collect();
        info!("sorted_shards: {:?}", self.sorted_shards);

        self.verify_shards()
    }

    fn verify_shards(&self) -> RestoreResult<()> {
        let (start, end) = get_keyspace_range(self.keyspace_id);
        if self.sorted_shards.is_empty() {
            Err(box_err!("no shard"))
        } else {
            let first_shard = self.get_sorted_shard(0);
            let last_shard = self.get_sorted_shard(self.sorted_shards.len() - 1);
            if first_shard.start() != start {
                Err(box_err!(
                    "start key of first region not match: {:?}",
                    first_shard
                ))
            } else if last_shard.end() != end {
                Err(box_err!(
                    "end key of last region not match: {:?}",
                    last_shard
                ))
            } else {
                Ok(())
            }
        }
    }

    fn get_sorted_shard(&self, idx: usize) -> &BackupShard {
        self.shards.get(&self.sorted_shards[idx]).unwrap()
    }

    pub fn flush_mem_table(&self) -> RestoreResult<()> {
        for (store_id, regions) in &self.store_shards {
            // TODO: run in parallel.
            self.flush_store_mem_table(*store_id, regions)?;
        }

        for (store_id, regions) in &self.store_shards {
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
            let leader = self.shards.get(region_id).unwrap();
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
        Err(box_err!("wait_for_mem_table_flush timeout"))
    }

    pub fn get_split_keys(&self) -> Vec<Vec<u8>> {
        let mut split_keys = Vec::with_capacity(self.sorted_shards.len() - 1);
        for (i, region_id) in self.sorted_shards.iter().enumerate() {
            if i > 0 {
                split_keys.push(self.shards.get(region_id).unwrap().start().to_vec());
            }
        }
        split_keys
    }

    pub fn generate_snapshots(&mut self, new_regions: &[Region]) -> Vec<ChangeSet> {
        assert_eq!(self.sorted_shards.len(), new_regions.len());

        let mut snapshots = Vec::with_capacity(self.sorted_shards.len());
        for (i, region_id) in self.sorted_shards.iter().enumerate() {
            let shard = self.shards.get_mut(region_id).unwrap();
            let new_region = new_regions.get(i).unwrap();
            assert_eq!(shard.start(), new_region.get_start_key());
            assert_eq!(shard.end(), new_region.get_end_key());

            let mut cs = ChangeSet::default();
            mem::swap(&mut cs, &mut shard.meta);
            let snap = cs.take_snapshot();
            cs.set_restore_shard(snap);
            cs.shard_id = new_region.get_id();
            cs.shard_ver = new_region.get_region_epoch().get_version();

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

fn collect_prefix_shards(store_id: u64, rf: &RfEngine, prefix: &[u8]) -> Vec<BackupShard> {
    let region_peers = rf.get_region_peer_map();
    let mut prefix_shards = vec![];
    for (region_id, peer_id) in region_peers {
        if region_id == 0 {
            continue;
        }
        let engine_meta = load_engine_meta(rf, peer_id);
        assert_eq!(region_id, engine_meta.shard_id);
        let snap = engine_meta.get_snapshot();
        if snap.get_start().starts_with(prefix) {
            let peer = BackupShard {
                region_id,
                store_id,
                peer_id,
                meta: engine_meta,
            };
            prefix_shards.push(peer);
        }
    }
    prefix_shards
}

// async fn refresh_region(pd_client: &Arc<RpcClient>, region: &mut Region) -> RestoreResult<()> {
//     match pd_client.get_region_by_id(region.get_id()).await? {
//         Some(r) => {
//             *region = r;
//             Ok(())
//         }
//         None => Err(box_err!("region {} not found", region.get_id())),
//     }
// }
//
// async fn replace_peers(
//     pd_client: Arc<RpcClient>,
//     stores: Arc<HashMap<u64, Store>>,
//     region_id: u64,
// ) -> RestoreResult<()> {
//     remove_all_peers(&pd_client, stores, region_id).await?;
//
//     Ok(())
// }
//
// async fn remove_all_peers(
//     pd_client: &Arc<RpcClient>,
//     stores: Arc<HashMap<u64, Store>>,
//     region_id: u64,
// ) -> RestoreResult<()> {
//     let cluster_id = pd_client.get_cluster_id().map_err(|e| format!("{:?}", e))?;
//     let mut region = Region::default();
//     region.set_id(region_id);
//     refresh_region(pd_client, &mut region).await?;
//
//     let retry_cnt = region.get_peers().len() * 3;
//     'retry: for i in 0..retry_cnt {
//         let region_clone = region.clone();
//         if region_clone.get_peers().is_empty() {
//             break;
//         }
//
//         for peer in region_clone.get_peers() {
//             info!(
//                 "prepare to remove_peer, follower: {:?}, region: {:?}",
//                 peer, region,
//             );
//             let store = stores.get(&peer.get_store_id()).unwrap();
//             let res = request_remove_peer(cluster_id, store, &region).await;
//             refresh_region(&pd_client, &mut region).await?;
//             if let Err(e) = res {
//                 warn!("remove_peer (follower) error: {:?}", e);
//                 // continue 'retry;
//             }
//         }
//         tokio::time::sleep(Duration::from_millis(100)).await;
//     }
//     Ok(())
// }
//
// async fn request_remove_peer(cluster_id: u64, store: &Store, region: &Region) -> RestoreResult<()> {
//     let uri = Uri::from_str(&format!("http://{}/remove-peer", &store.status_address)).unwrap();
//     let req = RemovePeerRequest {
//         cluster_id,
//         region_id: region.get_id(),
//         conf_ver: region.get_region_epoch().get_conf_ver(),
//         version: region.get_region_epoch().get_version(),
//     };
//     let json_string = serde_json::to_string(&req).unwrap();
//     let http_req = Request::post(uri).body(Body::from(json_string)).unwrap();
//     match send_request_to_store(http_req, store).await {
//         Ok(resp) => {
//             info!(
//                 "request_remove_peer succeed, req: {:?}, resp: {:?}",
//                 req, resp
//             );
//             Ok(())
//         }
//         Err(e) => Err(box_err!(e)),
//     }
// }
//
// #[derive(Default, Serialize, Deserialize, Debug)]
// #[serde(default)]
// #[serde(rename_all = "kebab-case")]
// struct RemovePeerRequest {
//     pub cluster_id: u64,
//     pub region_id: u64,
//     pub conf_ver: u64,
//     pub version: u64,
// }

async fn rearrange_regions(
    config: &RestoreConfig,
    runtime: &Runtime,
    pd_client: Arc<dyn PdClient>,
    tikv_client: Arc<TiKVClient>,
    start_key: Vec<u8>,
    end_key: Vec<u8>,
    expected_split_keys: Vec<Vec<u8>>,
    is_regions_equal: bool,
) -> RestoreResult<Vec<Region>> {
    let encoded_start_key = Key::from_raw(&start_key).into_encoded();
    let encoded_end_key = Key::from_raw(&end_key).into_encoded();

    // TODO: remove shard ?
    tikv_client
        .unsafe_destroy_range(start_key.clone(), end_key.clone())
        .await?;

    let old_regions = {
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

        verify_regions_match_keyspace_boundary(&start_key, &end_key, &regions)?;
        regions
    };

    // Wait for unsafe_destroy_range to complete.
    // TODO: add `delete_prefixes` to /kvengine and check.
    tokio::time::sleep(Duration::from_secs(3)).await;

    // TODO: verify `old_regions` distributions and skip merge & split when they are equal.
    let new_regions = if is_regions_equal {
        old_regions
    } else {
        merge_regions(runtime, config, &pd_client, &old_regions).await?;
        split_regions(&tikv_client, &start_key, expected_split_keys).await?
    };

    info!("new regions: {:?}", new_regions);

    Ok(new_regions)
}

fn verify_regions_match_keyspace_boundary(
    start_key: &[u8],
    end_key: &[u8],
    regions: &[Region],
) -> RestoreResult<()> {
    for r in regions {
        info!(
            "original region: {}: [{:?},{:?})",
            r.get_id(),
            r.get_start_key(),
            r.get_end_key()
        );
    }

    if regions.is_empty() {
        Err(box_err!("no region"))
    } else {
        let first_region = regions.first().unwrap();
        let last_region = regions.last().unwrap();
        if first_region.get_start_key() != start_key {
            Err(box_err!(
                "unexpected start key of first region: {:?}",
                first_region
            ))
        } else if last_region.get_end_key() != end_key {
            Err(box_err!(
                "unexpected end key of last region: {:?}",
                last_region
            ))
        } else {
            Ok(())
        }
    }
}

async fn split_regions(
    tikv_client: &Arc<TiKVClient>,
    #[allow(clippy::ptr_arg)] start_key: &Vec<u8>,
    expected_split_keys: Vec<Vec<u8>>,
) -> RestoreResult<Vec<Region>> {
    tikv_client
        .split_region_with_retry(start_key, expected_split_keys, false)
        .await?
        .into_iter()
        .map(|mut r| {
            let start_key = Key::from_encoded(r.take_start_key()).into_raw()?;
            let end_key = Key::from_encoded(r.take_end_key()).into_raw()?;

            let mut region = Region::default();
            region.set_id(r.get_id());
            region.set_start_key(start_key);
            region.set_end_key(end_key);
            region.set_region_epoch(RegionEpoch {
                conf_ver: r.get_region_epoch().get_conf_ver(),
                version: r.get_region_epoch().get_version(),
                ..Default::default()
            });

            for p in r.take_peers().into_iter() {
                let peer = Peer {
                    id: p.get_id(),
                    store_id: p.get_store_id(),
                    // `role` is not necessary.
                    ..Default::default()
                };
                region.mut_peers().push(peer);
            }

            Ok(region)
        })
        .collect()
}

// TODO: make merge_regions parallel. It's slow now.
async fn merge_regions(
    _runtime: &Runtime,
    config: &RestoreConfig,
    pd_client: &Arc<dyn PdClient>,
    regions: &[Region],
) -> RestoreResult<()> {
    if regions.len() <= 1 {
        return Ok(());
    }
    let mut target_region_id = 0;
    let mut target_region = Region::default();
    for (i, region) in regions.iter().enumerate() {
        if i == 0 {
            target_region_id = region.get_id();
            target_region = region.clone();
            continue;
        }

        merge_region(config, region.get_id(), target_region_id).await?;

        let begin = Instant::now_coarse();
        let mut ok = false;
        while begin.saturating_elapsed() < MERGE_REGION_TIMEOUT {
            let new_region = pd_client.get_region_async(region.get_start_key()).await;
            if new_region.is_ok() && new_region.as_ref().unwrap().get_id() == target_region_id {
                ok = true;
                break;
            }
            info!("wait region merge, current: {:?}", new_region);
            tokio::time::sleep(Duration::from_millis(1000)).await;
        }

        if !ok {
            return Err(box_err!(
                "merge region timeout, source_region: {:?}, target_region: {:?}",
                region,
                target_region
            ));
        }
    }

    Ok(())
}

async fn merge_region(
    config: &RestoreConfig,
    source_region_id: u64,
    target_region_id: u64,
) -> RestoreResult<()> {
    let req = MergeRegionRequest::new(source_region_id, target_region_id);
    let json_string = serde_json::to_vec(&req).unwrap();
    match send_request_to_pd_restful(
        PD_OPERATOR_PATH.to_string(),
        Some(json_string),
        &config.pd,
        &config.security,
    )
    .await
    {
        Ok(_) => Ok(()),
        Err(err) => {
            let err_msg = format!("add operator merge-region error: {err}");
            error!("{}", err_msg);
            Err(box_err!(err_msg))
        }
    }
}

#[derive(Default, Serialize, Deserialize, Debug)]
#[serde(default)]
struct MergeRegionRequest {
    pub name: String,
    pub source_region_id: u64,
    pub target_region_id: u64,
}

impl MergeRegionRequest {
    pub fn new(source_region_id: u64, target_region_id: u64) -> Self {
        Self {
            name: "merge-region".to_string(),
            source_region_id,
            target_region_id,
        }
    }
}

fn restore_snapshots(
    runtime: &Runtime,
    pd_client: Arc<dyn PdClient>,
    snapshots: Vec<ChangeSet>,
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
    cs: &ChangeSet,
) -> RestoreResult<()> {
    let post_data = cs.write_to_bytes().unwrap();
    let post_data = Cow::from(post_data);
    let mut error = None;
    'retry: for i in 0..REQUEST_RESTORE_SNAPSHOT_RETRY_LIMIT {
        let (_region, leader) = match pd_client.get_region_leader_by_id(cs.shard_id).await? {
            Some((region, leader)) => (region, leader),
            None => {
                let err_msg = format!("no leader of region {}", cs.shard_id);
                error!("{}", err_msg);
                error = box_err!(err_msg);
                tokio::time::sleep(Duration::from_millis(1000)).await;
                continue 'retry;
            }
        };
        let store = pd_client.get_store_async(leader.get_store_id()).await?;
        let uri =
            Uri::from_str(&format!("http://{}/restore-shard", &store.status_address)).unwrap();
        let req = Request::post(uri)
            .body(Body::from(post_data.clone()))
            .unwrap();
        match send_request_to_store(req, &store).await {
            Ok(_resp) => {
                info!("[{}] request_restore_snapshot succeed", cs.shard_id);
                return Ok(());
            }
            Err(e) => {
                let err_msg = format!(
                    "[{}] request_restore_snapshot #{i} error: {:?}",
                    cs.shard_id, e
                );
                error!("{}", err_msg);
                error = box_err!(err_msg);
                tokio::time::sleep(Duration::from_millis(1000)).await;
                continue 'retry;
            }
        }
    }
    Err(error.expect("must has error"))
}
