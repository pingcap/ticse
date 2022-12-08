// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{path::PathBuf, str::FromStr, sync::mpsc::SyncSender};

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
use slog_global::{error, info};

use crate::common::{create_pd_client, send_request_to_store};

#[derive(Args)]
pub struct BackupArgs {
    /// The path of the config file.
    #[clap(long)]
    pub config: PathBuf,
    /// The name of the backup file, if empty, a system generated name will be used.
    #[clap(long)]
    pub name: String,
    /// Incremental backup or full backup.
    #[clap(long)]
    pub incremental: bool,
}

pub(crate) fn execute_backup(args: BackupArgs) {
    let result = std::fs::read(args.config);
    if result.is_err() {
        error!("failed to read config file {:?}", result.unwrap_err());
        return;
    }
    let data = result.unwrap();
    let config: BackupConfig = toml::from_slice(&data).unwrap();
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
    let mut cluster_backup_meta = ClusterBackupMeta::new();
    if args.incremental {
        match runtime.block_on(get_last_backup_meta(&s3fs, cluster_id)) {
            Ok(meta) => cluster_backup_meta = meta,
            Err(e) => {
                error!("Fail to get full backup meta: {:?}", e);
                return;
            }
        }
        if !check_incremental_backup(&cluster_backup_meta, &stores) {
            return;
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
        let config =
            get_backup_config(&cluster_backup_meta, cluster_id, store.id, args.incremental);
        let json_string = serde_json::to_string(&config).unwrap();
        let req = Request::post(uri).body(Body::from(json_string)).unwrap();
        runtime.spawn(request_backup_store(req, store, tx));
    }
    let mut errs = vec![];
    for _ in 0..num_stores {
        match rx.recv().unwrap() {
            Ok(store_backup_meta) => {
                if !args.incremental {
                    cluster_backup_meta.mut_stores().push(store_backup_meta);
                } else {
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
            return;
        }
    }
    let alloc_id = pd_client.alloc_id().unwrap();
    let safe_ts = runtime.block_on(pd_client.get_gc_safe_point()).unwrap();
    if safe_ts > backup_ts {
        error!(
            "safe ts {} is greater than backup ts {}",
            safe_ts, backup_ts
        );
        return;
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
    let backup_key = if args.name.is_empty() {
        format!("{}/backup/{}.meta", config.dfs.prefix, backup_ts)
    } else {
        format!("{}/backup/{}", config.dfs.prefix, &args.name)
    };
    let backup_data = Bytes::from(cluster_backup_meta.write_to_bytes().unwrap());
    runtime
        .block_on(s3fs.put_object(backup_key.clone(), backup_data, backup_key.clone()))
        .unwrap();
    info!("finished build backup file {}", backup_key);
}

fn append_store_wal_chunk(
    cluster_backup_meta: &mut ClusterBackupMeta,
    store_backup_meta: &StoreBackupMeta,
) -> Option<u64> {
    cluster_backup_meta.mut_stores().iter_mut().find_map(|s| {
        if s.store_id == store_backup_meta.store_id {
            for chunk in &store_backup_meta.wal_chunks {
                s.mut_wal_chunks().push(chunk.clone());
            }
        }
        Some(s.store_id)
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
        config.wal_epoch = store_meta.get_wal_chunks().last().unwrap().epoch;
        config.start_offset = store_meta
            .get_wal_chunks()
            .last()
            .map_or(0, |c| c.get_end_off());
    }
    config
}

async fn get_all_backup_files(s3fs: &S3FS) -> dfs::Result<Vec<String>> {
    let mut files = vec![];
    let mut start_key = "backup";
    loop {
        match s3fs.list(start_key).await {
            Ok((mut backup_files, more)) => {
                files.append(&mut backup_files);
                if !more {
                    break;
                }
                start_key = &files.last().unwrap();
            }
            Err(e) => {
                return Err(e);
            }
        }
    }
    return Ok(files);
}

// If backup exist, return the latest one, else create a new ClusterBackupMeta.
async fn get_last_backup_meta(s3fs: &S3FS, cluster_id: u64) -> dfs::Result<ClusterBackupMeta> {
    match get_all_backup_files(s3fs).await {
        Ok(files) => {
            let mut meta = ClusterBackupMeta::new();
            for file in files {
                let file_key = format!("{}/backup/{}", s3fs.prefix, file);
                let object = s3fs.get_object(file_key, file).await?;
                let mut temp_meta = ClusterBackupMeta::new();
                temp_meta.merge_from_bytes(&object).unwrap();
                if cluster_id == temp_meta.cluster_id && temp_meta.backup_ts > meta.backup_ts {
                    meta = temp_meta;
                }
            }
            if meta.cluster_id == 0 {
                return Err(dfs::Error::Io(format!(
                    "No backup meta file of cluster {}",
                    cluster_id
                )));
            }
            info!(
                "Get last cluster {} backup meta, store cnt {}",
                meta.cluster_id,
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
