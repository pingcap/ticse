// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashSet, path::PathBuf, sync::Arc, time::Duration};

use chrono::NaiveDate;
use kvengine::dfs::{self, DFSConfig, Dfs, ListObjectContent, S3Fs, STORAGE_CLASS_STANDARD_IA};
use kvproto::keyspacepb::{KeyspaceMeta, KeyspaceState};
use pd_client::PdClient;
use protobuf::Message;
use security::SecurityConfig;
use tikv_util::{error, info, time::Instant, warn};

use crate::{
    backup::{IncrementalBackupFile, INCREMENTAL_BACKUP_FOLDER_FORMAT},
    common::create_pd_client,
    error::Error,
    restore::get_cluster_backup_meta,
    restore_keyspace::BackupCluster,
};

pub fn archive_with_cfg(config: ArchiveConfig) {
    let pd_client = Arc::new(create_pd_client(&config.security, &config.pd));
    let dfs_conf = config.dfs.clone();
    let s3fs = Arc::new(S3Fs::new(
        dfs_conf.prefix,
        dfs_conf.s3_endpoint,
        dfs_conf.s3_key_id,
        dfs_conf.s3_secret_key,
        dfs_conf.s3_region,
        dfs_conf.s3_bucket,
    ));
    if let Err(e) = archive_cluster_backup(config, pd_client, s3fs) {
        error!("failed to archive cluster backup, err {:?}", e)
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug, Default)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct ArchiveConfig {
    pub pd: pd_client::Config,
    pub security: SecurityConfig,
    pub dfs: DFSConfig,
    pub data_dir: String,
    pub max_archive_file_size: u64,
    pub start_archive_duration: Duration,
    pub expiration_date: String,
    pub dry_run: bool,
}

pub fn archive_cluster_backup(
    config: ArchiveConfig,
    pd_client: Arc<dyn PdClient>,
    s3fs: Arc<S3Fs>,
) -> Result<(), Error> {
    let cluster_id = pd_client.get_cluster_id()?;
    let expiration_date = NaiveDate::parse_from_str(
        config.expiration_date.as_str(),
        INCREMENTAL_BACKUP_FOLDER_FORMAT,
    )
    .ok();
    if expiration_date.is_none() {
        return Err(Error::ServerError("expiration date is none".to_string()));
    }
    let start_archive_duration = chrono::Duration::from_std(config.start_archive_duration).unwrap();
    let end_archive_date = (chrono::Utc::now() - start_archive_duration).date_naive();
    if expiration_date.unwrap() >= end_archive_date {
        return Err(Error::ServerError(
            "start archive duration is invalid".to_string(),
        ));
    }
    let begin_archive_date = expiration_date
        .unwrap()
        .checked_add_days(chrono::Days::new(1))
        .unwrap();
    let mut backup_date = end_archive_date;
    info!(
        "archive from begin date {} to end date {}",
        begin_archive_date, end_archive_date,
    );
    let path = PathBuf::from(&config.data_dir).join("stores");
    let mut new = HashSet::default();
    loop {
        if backup_date < begin_archive_date {
            break;
        }
        let runtime = s3fs.get_runtime();
        let (backups, _) = runtime.block_on(get_daily_incremental_backups(
            &s3fs,
            &backup_date,
            usize::MAX,
        ))?;
        info!(
            "get incremental backups {} on {}",
            backups.len(),
            backup_date
        );
        if backups.is_empty() {
            break;
        }
        let mut archived = false;
        for backup_object in backups {
            let backup = backup_object.back_file;
            let file_name = backup.name().to_string();
            if !archived {
                match get_cluster_backup_files(
                    pd_client.clone(),
                    s3fs.clone(),
                    cluster_id,
                    file_name.clone(),
                    path.to_path_buf(),
                    config.security.clone(),
                ) {
                    Ok(files) => {
                        if !files.is_empty() {
                            archive_backup_meta(
                                config.clone(),
                                s3fs.clone(),
                                backup_object.object,
                            )?;
                            if !new.is_empty() {
                                let deleted = get_sorted_deleted_files(&files, &new);
                                info!("get deleted files {} on {}", deleted.len(), backup_date);
                                // TODO: archive deleted files
                            }
                            new = files;
                            archived = true;
                        }
                    }
                    Err(e) => {
                        warn!("failed to get backup files {}, err {}", file_name, e);
                    }
                };
            } else {
                let full_path = backup.full_path(&s3fs.get_prefix());
                info!("delete backup meta {}", full_path);
                if !config.dry_run {
                    runtime.block_on(s3fs.delete_object(full_path, file_name))?;
                }
            }
        }
        std::fs::remove_dir_all(&path).unwrap();
        if !archived {
            return Err(Error::ServerError(format!(
                "failed to archive cluster on {}",
                backup_date,
            )));
        }
        backup_date -= chrono::Duration::days(1);
    }
    Ok(())
}

fn get_sorted_deleted_files(old: &HashSet<u64>, new: &HashSet<u64>) -> Vec<u64> {
    let mut deleted: Vec<u64> = old.iter().filter(|x| !new.contains(*x)).copied().collect();
    deleted.sort();
    deleted
}

fn archive_backup_meta(
    config: ArchiveConfig,
    s3fs: Arc<S3Fs>,
    object: ListObjectContent,
) -> Result<(), Error> {
    if object.storage_class != STORAGE_CLASS_STANDARD_IA {
        info!("archive backup meta {}", object.key);
        if !config.dry_run {
            let empty_tagging = dfs::Tagging::default();
            s3fs.get_runtime().block_on(s3fs.copy_object(
                object.key.clone(),
                object.key,
                Some(&empty_tagging),
                Some(STORAGE_CLASS_STANDARD_IA),
            ))?;
        }
    }
    Ok(())
}

fn get_cluster_backup_files(
    pd_client: Arc<dyn PdClient>,
    s3fs: Arc<S3Fs>,
    cluster_id: u64,
    backup_name: String,
    path: PathBuf,
    security_conf: SecurityConfig,
) -> Result<HashSet<u64>, Error> {
    let cluster_backup = get_cluster_backup_meta(&s3fs, backup_name.clone());
    if cluster_backup.cluster_id != cluster_id {
        return Err(Error::ServerError(format!(
            "cluster id not match, pd cluster id {}, meta cluster id {}",
            cluster_id, cluster_backup.cluster_id,
        )));
    }
    let start_time = Instant::now();
    let mut keyspace_ids = vec![];
    for (k, v) in &cluster_backup.keyspace_meta {
        let key_str = String::from_utf8_lossy(k);
        if key_str.contains("/keyspaces/meta/") {
            let mut keyspace_meta = KeyspaceMeta::default();
            let res = keyspace_meta.merge_from_bytes(v);
            if res.is_ok() && keyspace_meta.state == KeyspaceState::Enabled {
                keyspace_ids.push(keyspace_meta.id);
            }
        }
    }
    info!("keyspace ids {}", keyspace_ids.len());
    if keyspace_ids.is_empty() {
        return Err(Error::ServerError("keyspace ids is empty".to_string()));
    }
    let keyspace_id = keyspace_ids[0];
    let mut cluster = BackupCluster::new(
        &cluster_backup,
        path,
        pd_client.clone(),
        s3fs,
        security_conf,
        keyspace_id,
        keyspace_id,
        cluster_backup.backup_ts,
        true,
    )?;
    let mut all_files = HashSet::new();
    for keyspace_id in keyspace_ids {
        match cluster.reset_keyspace(&cluster_backup, keyspace_id, keyspace_id) {
            Ok(_) => {}
            Err(e) => {
                return Err(Error::ServerError(format!(
                    "failed to reset keyspace {}, err {}",
                    keyspace_id, e
                )));
            }
        };
        let files = cluster.get_all_shard_files();
        info!("keyspace id {} files {}", keyspace_id, files.len());
        all_files.extend(files.into_iter());
    }
    drop(cluster);
    info!(
        "backup {} all_files {} takes {:?}",
        backup_name,
        all_files.len(),
        start_time.saturating_elapsed()
    );
    Ok(all_files)
}

#[derive(Clone, Debug)]
struct BackupObject {
    object: ListObjectContent,
    back_file: IncrementalBackupFile,
}
impl BackupObject {
    fn new(object: ListObjectContent) -> Self {
        let key = object.key.clone();
        Self {
            object,
            back_file: IncrementalBackupFile::try_from_full_path(&key).unwrap(),
        }
    }
}
/// Return full path of daily incremental backups in S3.
async fn get_daily_incremental_backups(
    s3fs: &S3Fs,
    date: &chrono::NaiveDate,
    max_count: usize,
) -> dfs::Result<(Vec<BackupObject>, bool)> {
    let mut files = Vec::with_capacity(std::cmp::min(max_count, 1000));
    let mut start_key = "".to_string();
    let prefix = format!("backup/{}/", date.format(INCREMENTAL_BACKUP_FOLDER_FORMAT));
    let mut reach_limit = false;
    loop {
        match s3fs.list(&start_key, Some(&prefix), None).await {
            Ok((backup_files, more, next_start_after)) => {
                let mut inc_files = backup_files
                    .into_iter()
                    .map(|f| BackupObject::new(f))
                    .collect::<Vec<_>>();
                files.append(&mut inc_files);
                if files.len() > max_count {
                    files.truncate(max_count);
                    reach_limit = true;
                }
                if reach_limit || !more {
                    break;
                }
                start_key = next_start_after.unwrap();
            }
            Err(e) => {
                return Err(e);
            }
        }
    }
    Ok((files, reach_limit))
}
