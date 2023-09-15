// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::time::Duration;

use chrono::NaiveDate;
use kvengine::dfs::{self, DFSConfig, Dfs, ListObjectContent, S3Fs, STORAGE_CLASS_STANDARD_IA};
use pd_client::PdClient;
use security::SecurityConfig;
use tikv_util::{error, info};

use crate::{
    backup::{IncrementalBackupFile, INCREMENTAL_BACKUP_FOLDER_FORMAT},
    common::create_pd_client,
    error::Error,
    restore::get_cluster_backup_meta,
};

pub fn archive_with_cfg(config: ArchiveConfig) {
    let pd_client = create_pd_client(&config.security, &config.pd);
    let dfs_conf = config.dfs.clone();
    let s3fs = S3Fs::new(
        dfs_conf.prefix,
        dfs_conf.s3_endpoint,
        dfs_conf.s3_key_id,
        dfs_conf.s3_secret_key,
        dfs_conf.s3_region,
        dfs_conf.s3_bucket,
    );
    if let Err(e) = archive_cluster_backup_meta(config, &pd_client, &s3fs) {
        error!("archive fail, {:?}", e)
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug, Default)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct ArchiveConfig {
    pub pd: pd_client::Config,
    pub security: SecurityConfig,
    pub dfs: DFSConfig,
    pub archive_interval: Duration,
    pub expiration_date: String,
    pub non_debug_mode: bool,
}

pub fn archive_cluster_backup_meta(
    config: ArchiveConfig,
    pd_client: &dyn PdClient,
    s3fs: &S3Fs,
) -> Result<(), Error> {
    let cluster_id = pd_client.get_cluster_id()?;
    let expiration_date = NaiveDate::parse_from_str(
        config.expiration_date.as_str(),
        INCREMENTAL_BACKUP_FOLDER_FORMAT,
    )
    .ok();

    let archive_interval = chrono::Duration::from_std(config.archive_interval).unwrap();
    let end_archive_time = chrono::Utc::now() - archive_interval - chrono::Duration::days(1);
    if expiration_date.is_none() || expiration_date.unwrap() >= end_archive_time.date_naive() {
        return Err(Error::ServerError(
            "start archive time is none or invalid".to_string(),
        ));
    }
    let start_archive_time = expiration_date
        .unwrap()
        .checked_add_days(chrono::Days::new(1))
        .unwrap();
    let mut backup_date = end_archive_time.date_naive();
    info!(
        "start archive time {}, end archive time {}",
        start_archive_time,
        end_archive_time.date_naive(),
    );
    loop {
        if backup_date < start_archive_time {
            break;
        }
        let runtime = s3fs.get_runtime();
        let (backups, _, first_object) = runtime.block_on(get_daily_incremental_backups(
            s3fs,
            &backup_date,
            usize::MAX,
        ))?;
        info!(
            "get incremental backups {} by date {}",
            backups.len(),
            backup_date
        );
        if backups.is_empty() {
            return Err(Error::MetaNotFound(cluster_id));
        }
        if let Some(file) = first_object {
            if file.storage_class != STORAGE_CLASS_STANDARD_IA {
                info!("archive backup meta {}", file.key);
                if config.non_debug_mode {
                    let empty_tagging = dfs::Tagging::default();
                    runtime.block_on(s3fs.copy_object(
                        file.key.clone(),
                        file.key,
                        Some(&empty_tagging),
                        Some(STORAGE_CLASS_STANDARD_IA),
                    ))?;
                }
            }
        }
        if let Some(backup) = backups.first() {
            let meta = get_cluster_backup_meta(s3fs, backup.name().to_string());
            if meta.cluster_id != cluster_id {
                return Err(Error::ServerError(format!(
                    "cluster id not match, pd cluster id {}, meta cluster id {}",
                    cluster_id, meta.cluster_id,
                )));
            }
        }
        if backups.len() == 1 {
            break;
        }
        for i in 1..backups.len() {
            let full_path = backups[i].full_path(&s3fs.get_prefix());
            info!("delete backup meta {}", full_path);
            if config.non_debug_mode {
                let file_name = backups[i].name().to_string();
                runtime.block_on(s3fs.delete_object(full_path, file_name))?;
            }
        }
        backup_date -= chrono::Duration::days(1);
    }
    Ok(())
}

/// Return full path of daily incremental backups in S3.
pub async fn get_daily_incremental_backups(
    s3fs: &S3Fs,
    date: &chrono::NaiveDate,
    max_count: usize,
) -> dfs::Result<(Vec<IncrementalBackupFile>, bool, Option<ListObjectContent>)> {
    let mut files = Vec::with_capacity(std::cmp::min(max_count, 1000));
    let mut start_key = "".to_string();
    let prefix = format!("backup/{}/", date.format(INCREMENTAL_BACKUP_FOLDER_FORMAT));
    let mut reach_limit = false;
    let mut first_object: Option<ListObjectContent> = None;
    loop {
        match s3fs.list(&start_key, Some(&prefix), None).await {
            Ok((backup_files, more, next_start_after)) => {
                if first_object.is_none() && !backup_files.is_empty() {
                    first_object = backup_files.first().cloned()
                }
                let mut inc_files = backup_files
                    .into_iter()
                    .filter_map(|f| IncrementalBackupFile::try_from_full_path(&f.key))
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
    Ok((files, reach_limit, first_object))
}
