// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{path::PathBuf, str::FromStr, sync::mpsc::SyncSender, time::Duration};

use bytes::Bytes;
use clap::Args;
use futures::executor::block_on;
use http::{Request, Uri};
use hyper::Body;
use kvengine::dfs::{self, DFSConfig, S3FS};
use kvproto::metapb::Store;
use pd_client::PdClient;
use protobuf::Message;
use rfenginepb::{ClusterBackupMeta, StoreBackupMeta};
use security::SecurityConfig;
use slog_global::{error, info, warn};

use crate::common::{create_pd_client, send_request_to_store};
const INCREMENTAL_BACKUP_INTERVAL: u64 = 30; // seconds.
const BACKUP_FOLDER_FORMAT: &str = "%Y%m%d";

#[derive(Args)]
pub struct BackupArgs {
    /// The path of the config file.
    #[clap(long)]
    pub config: PathBuf,
    /// The name of the backup file, if empty, a system generated name will be used.
    #[clap(long, default_value_t = String::new())]
    pub name: String,
    /// Incremental backup or full backup.
    #[clap(long)]
    pub incremental: bool,
    /// Incremental backup interval, in seconds.
    #[clap(long, default_value_t = INCREMENTAL_BACKUP_INTERVAL)]
    pub interval: u64,
}

fn backup_file_name(prefix: String, name: String, backup_ts: u64) -> String {
    if name.is_empty() {
        let folder = format!(
            "backup/{}",
            chrono::Local::now().format(BACKUP_FOLDER_FORMAT)
        );
        format!("{}/{}/{}.meta", prefix, folder, backup_ts)
    } else {
        format!("{}/backup/{}", prefix, name)
    }
}

pub(crate) fn execute_backup(args: BackupArgs) {
    let result = std::fs::read(args.config);
    if result.is_err() {
        error!("failed to read config file {:?}", result.unwrap_err());
        return;
    }
    let data = result.unwrap();
    let config: BackupConfig = toml::from_slice(&data).unwrap();
    if args.incremental {
        execute_incremental_backup(config, args.name, Duration::from_secs(args.interval))
    } else {
        execute_full_backup(config, args.name)
    }
}

fn execute_incremental_backup(config: BackupConfig, name: String, interval: Duration) {
    if !name.is_empty() {
        error!("Don't support non-empty name for incremental backup.");
        return;
    }
    let mut cluster_backup_meta = ClusterBackupMeta::new();
    loop {
        match backup_cluster(config.clone(), true, name.clone(), cluster_backup_meta) {
            Ok(meta) => {
                cluster_backup_meta = meta;
            }
            Err(e) => {
                warn!(
                    "Incremental backup fails, restart full backup, err: {:?}",
                    e
                );
                // If incremental backup fails, restart full backup automatically.
                match backup_cluster(
                    config.clone(),
                    false,
                    name.clone(),
                    ClusterBackupMeta::new(),
                ) {
                    Ok(meta) => cluster_backup_meta = meta,
                    Err(e) => {
                        error!("Full backup still fail {:?}", e);
                        return;
                    }
                }
            }
        }
        std::thread::sleep(interval)
    }
}

fn execute_full_backup(config: BackupConfig, name: String) {
    if let Err(e) = backup_cluster(config, false, name, ClusterBackupMeta::new()) {
        error!("Full backup fail, {:?}", e)
    }
}

fn backup_cluster(
    config: BackupConfig,
    incremental: bool,
    name: String,
    mut cluster_backup_meta: ClusterBackupMeta,
) -> Result<ClusterBackupMeta, String> {
    let pd_client = create_pd_client(&config.security, &config.pd);
    let stores = pd_client.get_all_stores(true).unwrap();
    let backup_ts = block_on(pd_client.get_tso()).unwrap().into_inner();
    let cluster_id = pd_client.get_cluster_id().unwrap();

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()
        .unwrap();

    let dfs_conf = config.dfs.clone();
    let s3fs = S3FS::new(
        dfs_conf.prefix,
        dfs_conf.s3_endpoint,
        dfs_conf.s3_key_id,
        dfs_conf.s3_secret_key,
        dfs_conf.s3_region,
        dfs_conf.s3_bucket,
    );
    // If input backup meta is invalid, get latest from s3.
    if incremental && cluster_backup_meta.cluster_id != cluster_id {
        match runtime.block_on(get_latest_backup_meta(&s3fs, cluster_id)) {
            Ok(meta) => cluster_backup_meta = meta,
            Err(e) => {
                return Err(format!("Fail to get full backup meta: {:?}", e));
            }
        }
        if !check_incremental_backup(&cluster_backup_meta, &stores) {
            return Err(
                "Cannot execute incremental backup, please backup full firstly".to_string(),
            );
        }
    }
    cluster_backup_meta.set_backup_ts(backup_ts);
    cluster_backup_meta.set_cluster_id(cluster_id);
    let num_stores = stores.len();
    let (tx, rx) = std::sync::mpsc::sync_channel(num_stores);
    for store in stores {
        let tx = tx.clone();
        let uri =
            Uri::from_str(&format!("http://{}/rfengine/backup", &store.status_address)).unwrap();
        let config = get_backup_config(&cluster_backup_meta, cluster_id, store.id, incremental);
        info!("Start backup with config {:?}", config);
        let json_string = serde_json::to_string(&config).unwrap();
        let req = Request::post(uri).body(Body::from(json_string)).unwrap();
        runtime.spawn(request_backup_store(req, store, tx));
    }
    let mut errs = vec![];
    for _ in 0..num_stores {
        match rx.recv().unwrap() {
            Ok(store_backup_meta) => {
                if !incremental {
                    cluster_backup_meta.mut_stores().push(store_backup_meta);
                } else {
                    // For incremental backup, only WAL is backed up.
                    // Append new WAL chunks to original StoreBackupMeta.
                    if append_store_wal_chunk(&mut cluster_backup_meta, &store_backup_meta)
                        .is_none()
                    {
                        errs.push(format!(
                            "cannot find store {} to update",
                            store_backup_meta.store_id
                        ));
                    }
                }
            }
            Err(err) => {
                errs.push(err);
            }
        }
    }
    if errs.len() > 0 {
        error!("backup errors {:?}", errs);
        if errs.len() > config.tolerate_err {
            return Err(format!("backup errors {:?}", errs));
        }
    }
    let alloc_id = pd_client.alloc_id().unwrap();
    let safe_ts = runtime.block_on(pd_client.get_gc_safe_point()).unwrap();
    if safe_ts > backup_ts {
        return Err(format!(
            "safe ts {} is greater than backup ts {}",
            safe_ts, backup_ts
        ));
    }
    cluster_backup_meta.set_alloc_id(alloc_id);
    cluster_backup_meta.set_safe_ts(safe_ts);
    info!(
        "cluster backup cluster_id:{}, backup_ts:{}, alloc_id:{}, safe_ts:{}, num_stores:{}",
        cluster_backup_meta.cluster_id,
        cluster_backup_meta.backup_ts,
        cluster_backup_meta.alloc_id,
        cluster_backup_meta.safe_ts,
        cluster_backup_meta.get_stores().len(),
    );
    let backup_key = backup_file_name(config.dfs.prefix, name, backup_ts);
    let backup_data = Bytes::from(cluster_backup_meta.write_to_bytes().unwrap());
    runtime
        .block_on(s3fs.put_object(backup_key.clone(), backup_data, backup_key.clone()))
        .unwrap();
    info!("finished build backup file {}", backup_key);
    Ok(cluster_backup_meta)
}

fn append_store_wal_chunk(
    cluster_backup_meta: &mut ClusterBackupMeta,
    store_backup_meta: &StoreBackupMeta,
) -> Option<u64> {
    let store = cluster_backup_meta
        .mut_stores()
        .iter_mut()
        .find(|s| s.store_id == store_backup_meta.store_id);
    store.map(|s| {
        for chunk in &store_backup_meta.wal_chunks {
            s.mut_wal_chunks().push(chunk.clone());
        }
        s.store_id
    })
}

fn get_backup_config(
    backup_meta: &ClusterBackupMeta,
    cluster_id: u64,
    store_id: u64,
    incremental: bool,
) -> rfengine::BackupConfig {
    let mut config = rfengine::BackupConfig {
        cluster_id,
        store_id,
        incremental,
        wal_epoch: 0,
        start_offset: 0,
    };
    if incremental {
        let store_meta = backup_meta
            .get_stores()
            .iter()
            .find(|s| s.get_store_id() == store_id)
            .unwrap(); // store id existence is checked in check_incremental_backup
        let last_wal = store_meta.get_wal_chunks().last().unwrap();
        config.wal_epoch = last_wal.epoch;
        config.start_offset = last_wal.get_end_off();
    }
    config
}

async fn get_all_backup_files(s3fs: &S3FS) -> dfs::Result<Vec<String>> {
    let mut files = vec![];
    let mut start_key = format!(
        "backup/{}",
        chrono::Local::now().format(BACKUP_FOLDER_FORMAT)
    );
    let prefix = format!("{}/{}", s3fs.get_prefix(), start_key);
    loop {
        match s3fs.list(&start_key).await {
            Ok((backup_files, mut more)) => {
                for file in backup_files {
                    if !file.starts_with(&prefix) {
                        more = false;
                        break;
                    }
                    files.push(file);
                }
                if !more {
                    break;
                }
                start_key = files.last().unwrap().clone();
            }
            Err(e) => {
                return Err(e);
            }
        }
    }
    return Ok(files);
}

// If backup exist, return the latest one, else create a new ClusterBackupMeta.
async fn get_latest_backup_meta(s3fs: &S3FS, cluster_id: u64) -> dfs::Result<ClusterBackupMeta> {
    match get_all_backup_files(s3fs).await {
        Ok(files) => {
            let mut meta = ClusterBackupMeta::new();
            let mut last_file = "".to_string();
            for file_key in files {
                let object = s3fs.get_object(file_key.clone(), file_key.clone()).await?;
                let mut temp_meta = ClusterBackupMeta::new();
                temp_meta.merge_from_bytes(&object).unwrap();
                if cluster_id == temp_meta.cluster_id && temp_meta.backup_ts > meta.backup_ts {
                    meta = temp_meta;
                    last_file = file_key;
                }
            }
            if meta.cluster_id == 0 {
                return Err(dfs::Error::Io(format!(
                    "No backup meta file of cluster {}",
                    cluster_id
                )));
            }
            info!(
                "Get cluster {} latest backup meta {}, store cnt {}",
                meta.cluster_id,
                last_file,
                meta.stores.len()
            );
            Ok(meta)
        }
        Err(e) => Err(e),
    }
}

fn check_incremental_backup(backup_meta: &ClusterBackupMeta, stores: &Vec<Store>) -> bool {
    if backup_meta.stores.len() != stores.len() {
        error!(
            "Current store count {} is different with last backup {}",
            stores.len(),
            backup_meta.stores.len()
        );
        return false;
    }
    for store in &backup_meta.stores {
        if !stores.iter().any(|s| s.get_id() == store.get_store_id()) {
            error!("Stores have changed after last backup, cannot start incremental backup");
            return false;
        }
    }
    true
}

pub(crate) async fn request_backup_store(
    req: Request<Body>,
    store: Store,
    tx: SyncSender<Result<StoreBackupMeta, String>>,
) {
    match send_request_to_store(req, store).await {
        Ok(resp) => {
            let mut store_backup_meta = StoreBackupMeta::default();
            store_backup_meta.merge_from_bytes(&resp).unwrap();
            tx.send(Ok(store_backup_meta)).unwrap()
        }
        Err(e) => tx.send(Err(e)).unwrap(),
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug, Default)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct BackupConfig {
    pub pd: pd_client::Config,
    pub security: SecurityConfig,
    pub dfs: DFSConfig,
    pub tolerate_err: usize,
}

#[cfg(test)]
mod tests {
    use kvproto::metapb::Store;
    use rfenginepb::{ClusterBackupMeta, StoreBackupMeta, WalChunk};

    use super::{append_store_wal_chunk, check_incremental_backup};

    #[test]
    fn test_append_store_wal_chunk() {
        let mut cluster_meta = ClusterBackupMeta::new();
        let mut store_meta = StoreBackupMeta::new();
        let store_id = 1;
        let wal_chunk_cnt = 3;
        store_meta.set_store_id(store_id);
        for i in 0..wal_chunk_cnt {
            store_meta.mut_wal_chunks().push(WalChunk {
                epoch: 1,
                start_off: i * 10,
                end_off: i * 20,
                ..Default::default()
            });
        }
        // cluster_meta is empty, store is not found
        assert_eq!(None, append_store_wal_chunk(&mut cluster_meta, &store_meta));
        cluster_meta.mut_stores().push(StoreBackupMeta {
            store_id,
            ..Default::default()
        });
        cluster_meta.mut_stores().push(StoreBackupMeta {
            store_id: store_id + 1,
            ..Default::default()
        });
        assert_eq!(
            Some(store_id),
            append_store_wal_chunk(&mut cluster_meta, &store_meta)
        );
        let store = cluster_meta
            .stores
            .iter()
            .find(|s| s.store_id == store_id)
            .unwrap();
        assert_eq!(store.wal_chunks.len(), wal_chunk_cnt as usize);
        let mut i = 0;
        for chunk in store.wal_chunks.iter() {
            assert_eq!(chunk.start_off, i * 10);
            assert_eq!(chunk.end_off, i * 20);
            i += 1;
        }
    }

    #[test]
    fn test_check_incremental_backup() {
        let mut meta = ClusterBackupMeta::new();
        let mut stores = vec![];
        for i in 0..3 {
            stores.push(Store {
                id: i,
                ..Default::default()
            });
        }
        assert!(!check_incremental_backup(&meta, &stores));

        for i in 0..3 {
            meta.mut_stores().push(StoreBackupMeta {
                store_id: i + 1,
                ..Default::default()
            });
        }
        assert!(!check_incremental_backup(&meta, &stores));

        meta.clear_stores();
        for i in 0..3 {
            meta.mut_stores().push(StoreBackupMeta {
                store_id: i,
                ..Default::default()
            });
        }
        assert!(check_incremental_backup(&meta, &stores));
    }
}
