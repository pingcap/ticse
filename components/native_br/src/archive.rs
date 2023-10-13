// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashSet, path::PathBuf, sync::Arc, time::Duration};

use bstr::ByteSlice;
use bytes::{Buf, BufMut, Bytes};
use chrono::NaiveDate;
use kvengine::dfs::{self, DFSConfig, Dfs, Options, S3Fs, STORAGE_CLASS_GLACIER_IR};
use kvproto::keyspacepb::{KeyspaceMeta, KeyspaceState};
use pd_client::PdClient;
use protobuf::Message;
use rfenginepb::ClusterBackupMeta;
use security::SecurityConfig;
use tikv_util::{error, info, time::Instant};

use crate::{
    backup::{IncrementalBackupFile, INCREMENTAL_BACKUP_FOLDER_FORMAT},
    common::create_pd_client,
    error::Error,
    restore::get_cluster_backup_meta_and_file,
    restore_keyspace::BackupCluster,
};

pub const ARCHIVE_INDEX_FORMAT_V1: u32 = 1;

// Object address format:
//
// +---------------------------------+
// |         package id: u32         |
// +---------------------------------+
// |           offset: u64           |
// +---------------------------------+
// |           length: u64           |
// +---------------------------------+
//
// Archive index format:
//
// +---------------------------------+
// |          version: u32           |
// +---------------------------------+
// |   backup meta object address    |
// +---------------------------------+
// |      num of file ids: u32       |
// +---------------------------------+
// |            file id 1            |
// +---------------------------------+
// |            file id 2            |
// +---------------------------------+
// |             ...                 |
// +---------------------------------+
// |            file id n            |
// +---------------------------------+
// |       sst object address 1      |
// +---------------------------------+
// |       sst object address 2      |
// +---------------------------------+
// |             ...                 |
// +---------------------------------+
// |       sst object address n      |
// +---------------------------------+
//
// Archive package format:
//
// +---------------------------------+
// |          object file 1          |
// +---------------------------------+
// |          object file 2          |
// +---------------------------------+
// |             ...                 |
// +---------------------------------+
// |          object file n          |
// +---------------------------------+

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
    let mut new: Option<HashSet<u64>> = None;
    loop {
        if backup_date < begin_archive_date {
            break;
        }
        let old = archive_backup_files(
            config.clone(),
            pd_client.clone(),
            s3fs.clone(),
            cluster_id,
            path.clone(),
            backup_date,
            new,
        )?;
        new = Some(old);
        std::fs::remove_dir_all(&path).unwrap();
        backup_date -= chrono::Duration::days(1);
    }
    Ok(())
}

fn archive_backup_files(
    config: ArchiveConfig,
    pd_client: Arc<dyn PdClient>,
    s3fs: Arc<S3Fs>,
    cluster_id: u64,
    path: PathBuf,
    backup_date: NaiveDate,
    new: Option<HashSet<u64>>,
) -> Result<HashSet<u64>, Error> {
    let runtime = s3fs.get_runtime();
    let (backups, _) = runtime.block_on(get_daily_incremental_backups(&s3fs, &backup_date, 1))?;
    if backups.is_empty() {
        return Err(Error::ServerError(format!(
            "failed to get first backup meta on {}",
            backup_date,
        )));
    }
    let back_file = backups.first().unwrap();
    let file_name = back_file.name().to_string();
    let (cluster_backup, meta_file_data) =
        get_cluster_backup_meta_and_file(&s3fs, file_name.clone());
    let files = get_cluster_backup_files(
        pd_client.clone(),
        s3fs.clone(),
        cluster_id,
        file_name,
        cluster_backup,
        path,
        config.security.clone(),
    )?;
    if let Some(new) = new {
        let deleted = get_sorted_deleted_files(&files, &new);
        info!("get deleted files {} on {}", deleted.len(), backup_date);
        if !config.dry_run {
            let format_date = backup_date
                .format(INCREMENTAL_BACKUP_FOLDER_FORMAT)
                .to_string();
            let mut writer = ArchiveWriter::new(
                config.max_archive_file_size,
                s3fs.clone(),
                format_date,
                meta_file_data,
            );
            for file_id in deleted {
                writer.append(file_id);
            }
            writer.finish();
        }
    }
    Ok(files)
}

fn get_sorted_deleted_files(old: &HashSet<u64>, new: &HashSet<u64>) -> Vec<u64> {
    let mut deleted: Vec<u64> = old.iter().filter(|x| !new.contains(*x)).copied().collect();
    deleted.sort();
    deleted
}

fn get_cluster_backup_files(
    pd_client: Arc<dyn PdClient>,
    s3fs: Arc<S3Fs>,
    cluster_id: u64,
    backup_name: String,
    cluster_backup: ClusterBackupMeta,
    path: PathBuf,
    security_conf: SecurityConfig,
) -> Result<HashSet<u64>, Error> {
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

/// Return full path of daily incremental backups in S3.
async fn get_daily_incremental_backups(
    s3fs: &S3Fs,
    date: &chrono::NaiveDate,
    max_count: usize,
) -> dfs::Result<(Vec<IncrementalBackupFile>, bool)> {
    let mut files = Vec::with_capacity(std::cmp::min(max_count, 1000));
    let mut start_key = "".to_string();
    let prefix = format!("backup/{}/", date.format(INCREMENTAL_BACKUP_FOLDER_FORMAT));
    let mut reach_limit = false;
    loop {
        match s3fs.list(&start_key, Some(&prefix), None).await {
            Ok((backup_files, more, next_start_after)) => {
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
    Ok((files, reach_limit))
}

#[derive(Default, Clone, Copy, Debug)]
pub struct ObjectAddress {
    pub package_id: u32,
    pub offset: u64,
    pub length: u64,
}

impl ObjectAddress {
    fn new(package_id: u32, offset: u64, length: u64) -> Self {
        Self {
            package_id,
            offset,
            length,
        }
    }

    fn marshal(&self, mut buf: &mut [u8]) {
        buf.put_u32_le(self.package_id);
        buf.put_u64_le(self.offset);
        buf.put_u64_le(self.length);
    }

    fn unmarshal(mut buf: &[u8]) -> Self {
        let package_id = buf.get_u32_le();
        let offset = buf.get_u64_le();
        let length = buf.get_u64_le();
        Self {
            package_id,
            offset,
            length,
        }
    }
}

#[derive(Default)]
struct ArchiveIndex {
    meta_address: ObjectAddress,
    sst_file_ids: Vec<u64>,
    sst_addresses: Vec<ObjectAddress>,
}

#[allow(dead_code)]
impl ArchiveIndex {
    fn new(meta_address: ObjectAddress) -> Self {
        Self {
            meta_address,
            sst_file_ids: Vec::new(),
            sst_addresses: Vec::new(),
        }
    }

    fn append(&mut self, file_id: u64, file_address: ObjectAddress) {
        self.sst_file_ids.push(file_id);
        self.sst_addresses.push(file_address);
    }

    fn marshal(&self, mut buf: &mut [u8]) {
        let num_file_ids = self.sst_file_ids.len();
        buf.put_u32_le(ARCHIVE_INDEX_FORMAT_V1);
        self.meta_address.marshal(buf);
        buf.put_u32_le(num_file_ids as u32);
        for i in 0..num_file_ids {
            buf.put_u64_le(self.sst_file_ids[i]);
        }
        for i in 0..num_file_ids {
            self.sst_addresses[i].marshal(buf);
        }
    }

    fn unmarshal(mut buf: &[u8]) -> Result<Self, Error> {
        let version = buf.get_u32_le();
        if version != ARCHIVE_INDEX_FORMAT_V1 {
            return Err(Error::ServerError(format!(
                "version is not match, got {}, expect {}",
                version, ARCHIVE_INDEX_FORMAT_V1
            )));
        }
        let meta_address = ObjectAddress::unmarshal(buf);
        let num_file_ids = buf.get_u32_le();
        let mut sst_file_ids = Vec::new();
        for _i in 0..num_file_ids {
            sst_file_ids.push(buf.get_u64_le());
        }
        let mut sst_addresses = Vec::new();
        for _i in 0..num_file_ids {
            sst_addresses.push(ObjectAddress::unmarshal(buf));
        }
        Ok(Self {
            meta_address,
            sst_file_ids,
            sst_addresses,
        })
    }
}

struct ArchiveWriter {
    max_size: u64,
    package_id: u32,
    index: ArchiveIndex,
    buf: Vec<u8>,
    s3fs: Arc<S3Fs>,
    date: String,
}

impl ArchiveWriter {
    pub fn new(max_size: u64, s3fs: Arc<S3Fs>, date: String, meta_data: Bytes) -> Self {
        let package_id: u32 = 0;
        let mut buf = Vec::new();
        let meta_address = ObjectAddress::new(package_id, buf.len() as u64, meta_data.len() as u64);
        buf.extend_from_slice(meta_data.as_bytes());
        Self {
            max_size,
            package_id,
            index: ArchiveIndex::new(meta_address),
            buf,
            s3fs,
            date,
        }
    }

    fn append(&mut self, file_id: u64) {
        if self.should_rotate() {
            self.rotate();
        }
        let runtime = self.s3fs.get_runtime();
        let sst_data = runtime
            .block_on(self.s3fs.read_file(file_id, Options::new(0, 0)))
            .unwrap();
        self.index.append(
            file_id,
            ObjectAddress::new(
                self.package_id,
                self.buf.len() as u64,
                sst_data.len() as u64,
            ),
        );
        self.buf.extend_from_slice(sst_data.as_bytes());
    }

    fn should_rotate(&self) -> bool {
        self.buf.len() as u64 > self.max_size
    }

    fn rotate(&mut self) {
        if self.buf.is_empty() {
            return;
        }
        let runtime = self.s3fs.get_runtime();
        let key = archive_package_key(self.s3fs.get_prefix(), self.date.clone(), self.package_id);
        let data = Bytes::from(self.buf.to_vec());
        runtime
            .block_on(self.s3fs.put_object_with_options(
                key.clone(),
                data,
                key.clone(),
                None,
                Some(STORAGE_CLASS_GLACIER_IR),
            ))
            .unwrap();
        info!("cluster archive package {} on {}", key, self.date.clone());
        self.package_id += 1;
        self.buf.truncate(0);
    }

    fn finish(&mut self) {
        self.rotate();
        self.index.marshal(self.buf.as_mut_slice());
        let runtime = self.s3fs.get_runtime();
        let key = archive_index_key(self.s3fs.get_prefix(), self.date.clone());
        let data = Bytes::from(self.buf.to_vec());
        runtime
            .block_on(self.s3fs.put_object(key.clone(), data, key.clone()))
            .unwrap();
        info!("cluster archive index {} on {}", key, self.date.clone());
    }
}

pub fn archive_index_key(prefix: String, date: String) -> String {
    format!("{}/archive/index/{}.idx", prefix, date)
}

pub fn archive_package_key(prefix: String, date: String, package_id: u32) -> String {
    format!(
        "{}/archive/package/{}/{:08x}.pack",
        prefix, date, package_id
    )
}
