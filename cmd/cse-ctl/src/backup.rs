// Copyright 2022 PingCAP, Inc.

use std::{path::PathBuf, time::Duration};

use chrono::{DateTime, NaiveDateTime, Utc};
use clap::Args;
use kvengine::dfs::{DFSConfig, new_dfs_from_config};
use native_br::{
    backup::{
        BackupConfig, execute_lightweight_backup, execute_lightweight_backup_after_target_ts,
    },
    common::get_all_incremental_backups,
};
use rfengine::parse_delayed_to_epoch_from_snapshot_key;
use tikv::storage::mvcc::TimeStamp;
use tikv_util::info;
const BACKUP_INTERVAL: u64 = 30; // seconds.

#[derive(Args)]
pub struct BackupArgs {
    /// The path of the config file.
    #[clap(long, default_value = "")]
    pub config: PathBuf,
    /// The name of the backup file, if empty, a system generated name will be
    /// used.
    #[clap(long, default_value_t = String::new())]
    pub name: String,
    /// Backup interval, interval set to 0 means only backup once.
    #[clap(long, default_value_t = BACKUP_INTERVAL)]
    pub interval: u64,
    /// Run one base lightweight backup after this physical time.
    ///
    /// Accepts RFC3339, or UTC time in the format `YYYY-MM-DD HH:MM:SS`.
    #[clap(long, default_value_t = String::new())]
    pub backup_at: String,
    /// PD endpoints, use `,` to separate multiple PDs
    #[clap(long, default_value_t = String::new())]
    pub pd: String,
    /// Path of file that contains list of trusted SSL CAs
    #[clap(long, default_value = "")]
    pub cacert: PathBuf,
    /// Path of file that contains X509 certificate in PEM format
    #[clap(long, default_value = "")]
    pub cert: PathBuf,
    /// Path of file that contains X509 key in PEM format
    #[clap(long, default_value = "")]
    pub key: PathBuf,
    /// The tolerate num of stores' backup failure.
    #[clap(long, default_value_t = 0)]
    pub tolerate_err: usize,
}

pub fn execute_backup(args: BackupArgs) {
    let config: BackupConfig = get_backup_config_from_args(&args);
    info!("Begin backup with config {:?}", config);
    if !args.backup_at.is_empty() {
        let target_ts = parse_backup_at(&args.backup_at)
            .unwrap_or_else(|err| panic!("failed to parse backup-at: {err}"));
        if let Err(e) = execute_lightweight_backup_after_target_ts(config, args.name, target_ts) {
            panic!(
                "failed to execute one-time lightweight backup after physical time, err {:?}",
                e
            )
        }
        return;
    }
    if let Err(e) =
        execute_lightweight_backup(config, args.name, Duration::from_secs(args.interval))
    {
        panic!("failed to execute lightweight backup, err {:?}", e)
    }
}

fn get_backup_config_from_args(args: &BackupArgs) -> BackupConfig {
    let mut config = BackupConfig::default();
    if args.config.exists() {
        let data = std::fs::read(args.config.clone()).expect("failed to read config file");
        config = toml::from_slice(&data).unwrap();
    }
    // override from args and ENV
    if !args.pd.is_empty() {
        config.pd.endpoints = args.pd.split(',').map(|x| x.to_owned()).collect();
    }
    if args.cacert.exists() {
        config.security.ca_path = args.cacert.to_str().unwrap().to_owned();
    }
    if args.cert.exists() {
        config.security.cert_path = args.cert.to_str().unwrap().to_owned();
    }
    if args.key.exists() {
        config.security.key_path = args.key.to_str().unwrap().to_owned();
    }
    if args.tolerate_err > 0 {
        config.tolerate_err = args.tolerate_err;
    }
    config.dfs.override_from_env();
    config.security.override_from_env();
    config
}

fn parse_backup_at(value: &str) -> Result<u64, String> {
    let target_time = if let Ok(time) = DateTime::parse_from_rfc3339(value) {
        time.with_timezone(&Utc)
    } else {
        NaiveDateTime::parse_from_str(value, START_TIME_FORMAT)
            .map(|time| DateTime::<Utc>::from_naive_utc_and_offset(time, Utc))
            .map_err(|err| {
                format!("{err}; expected RFC3339 or UTC time with format {START_TIME_FORMAT:?}")
            })?
    };

    let target_secs = target_time.timestamp();
    if target_secs < 0 {
        return Err(format!(
            "backup target physical time must be after Unix epoch, got {target_time}"
        ));
    }
    let target_millis = (target_secs as u64)
        .checked_mul(1000)
        .and_then(|millis| {
            millis.checked_add(u64::from(target_time.timestamp_subsec_nanos()).div_ceil(1_000_000))
        })
        .ok_or_else(|| format!("backup target physical time is too large, got {target_time}"))?;
    if target_millis == 0 {
        return Err(format!(
            "backup target physical time must be after Unix epoch, got {target_time}"
        ));
    }
    if target_millis > TimeStamp::max().physical() {
        return Err(format!(
            "backup target physical time is too large, got {target_time}"
        ));
    }
    Ok(TimeStamp::compose(target_millis, 0).into_inner())
}

#[derive(Args)]
pub struct ShowBackupArgs {
    /// The path of the config file.
    #[clap(long, default_value = "")]
    pub config: PathBuf,
    /// The name of the backup file.
    #[clap(long)]
    pub name: String,
    /// Enable verbose mode.
    #[clap(long)]
    pub verbose: bool,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug, Default)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct ShowBackupConfig {
    pub dfs: DFSConfig,
}

pub fn execute_show_backup(args: ShowBackupArgs) {
    let mut config = ShowBackupConfig::default();
    if args.config.exists() {
        let data = std::fs::read(args.config.clone()).expect("failed to read config file");
        config = toml::from_slice(&data).unwrap();
    }
    config.dfs.override_from_env();

    let dfs = new_dfs_from_config(config.dfs.clone());

    let cluster_backup =
        native_br::restore::get_cluster_backup_meta(dfs.as_ref(), args.name.clone());

    show_backup_summary(&cluster_backup, &args.name, 0);

    if args.verbose {
        for store in &cluster_backup.stores {
            println!();
            println!("[Store {}]", store.store_id);
            if cluster_backup.is_lightweight {
                let object_storage = dfs.clone();
                let snap_key = rfengine::find_latest_snapshot(
                    object_storage.clone(),
                    &config.dfs.prefix,
                    store.store_id,
                    store.epoch,
                )
                .unwrap();
                let snap_delayed_to_epoch =
                    parse_delayed_to_epoch_from_snapshot_key(snap_key.as_deref())
                        .unwrap_or_default();
                println!(
                    "  Backup epoch: {}, latest snapshot epoch: {}, offset: {}, {} epoch need to replay",
                    store.epoch,
                    snap_delayed_to_epoch,
                    store.offset,
                    store.epoch - snap_delayed_to_epoch
                );
                // Get latest snapshot epoch
            } else {
                println!("legacy backup not supported");
            }
        }
    }
}

pub fn show_backup_summary(
    cluster_backup: &rfenginepb::ClusterBackupMeta,
    backup_name: &str,
    indent: usize,
) {
    let indent = " ".repeat(indent);

    let store_ids = cluster_backup
        .get_stores()
        .iter()
        .map(|store| store.get_store_id())
        .collect::<Vec<_>>();
    let peers_count = cluster_backup
        .get_stores()
        .iter()
        .map(|store| store.get_manifest().get_peers().len())
        .sum::<usize>();
    let keyspaces_count = cluster_backup.keyspace_meta.len();
    let is_lightweight = cluster_backup.is_lightweight;

    println!("{}[Backup {}]", indent, backup_name);
    println!("{}  cluster_id: {}", indent, cluster_backup.cluster_id);
    println!("{}  backup_ts: {}", indent, cluster_backup.backup_ts);
    println!("{}  safe_ts: {}", indent, cluster_backup.safe_ts);
    println!("{}  stores: {:?}", indent, store_ids);
    println!("{}  peers count: {}", indent, peers_count);
    println!("{}  alloc_id: {}", indent, cluster_backup.alloc_id);
    println!("{}  keyspaces count: {}", indent, keyspaces_count);
    println!("{}  lightweight: {}", indent, is_lightweight);
}

pub fn show_packed_backup_summary(
    packed_backup_meta: &kvenginepb::PackedBackup,
    backup_name: &str,
    indent: usize,
) -> bool {
    let indent = " ".repeat(indent);
    println!("{}[Packed Backup {}]", indent, backup_name);
    println!("{}  cluster_id: {}", indent, packed_backup_meta.cluster_id);
    println!("{}  backup_ts: {}", indent, packed_backup_meta.backup_ts);
    println!("{}  safe_ts: {}", indent, packed_backup_meta.safe_ts);
    println!(
        "{}  resolved_ts: {}",
        indent, packed_backup_meta.resolved_ts
    );
    println!(
        "{}  keyspace_name: {}",
        indent, packed_backup_meta.keyspace_name
    );
    println!(
        "{}  keyspace_size: {}",
        indent, packed_backup_meta.keyspace_size
    );
    if !packed_backup_meta.unpacked {
        println!(
            "{}  !!!! This backup CANNOT be recovered before you `unpack` it.",
            indent
        );
        return false;
    }
    println!(
        "{}  unpacked_from: {}",
        indent, packed_backup_meta.unpacked_from
    );
    true
}

const START_TIME_FORMAT: &str = "%Y-%m-%d %H:%M:%S";

#[derive(Args)]
pub struct ShowBackupListArgs {
    /// The path of the config file.
    #[clap(long, default_value = "")]
    pub config: PathBuf,
    /// The start time (UTC) of backup to list from, format: YYYY-MM-DD
    /// HH:MM:SS.
    #[clap(long, default_value = "")]
    pub start: String,
    /// The count limit of backup list.
    #[clap(long, default_value = "50")]
    pub limit: usize,
}

pub fn execute_show_backup_list(args: ShowBackupListArgs) {
    let mut config = ShowBackupConfig::default();
    if args.config.exists() {
        let data = std::fs::read(args.config.clone()).expect("failed to read config file");
        config = toml::from_slice(&data).unwrap();
    }
    config.dfs.override_from_env();

    let dfs = new_dfs_from_config(config.dfs);
    let rt = dfs.get_runtime();

    let start = if args.start.is_empty() {
        Utc::now() - chrono::Duration::hours(1)
    } else {
        let start = NaiveDateTime::parse_from_str(&args.start, START_TIME_FORMAT)
            .expect("failed to parse start time");
        DateTime::<Utc>::from_naive_utc_and_offset(start, Utc)
    };

    let (backups, has_more) = rt
        .block_on(get_all_incremental_backups(
            dfs.as_ref(),
            &start.date_naive(),
            Some(&start.time()),
            args.limit,
        ))
        .expect("failed to get all incremental backups");
    println!("[Backup list]");
    for f in backups {
        println!("  {}", f.name());
    }
    println!("has_more: {}", has_more);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_backup_at_rfc3339() {
        let parsed = parse_backup_at("2023-03-21T19:22:33+08:00").unwrap();
        let expected =
            NaiveDateTime::parse_from_str("2023-03-21 11:22:33", START_TIME_FORMAT).unwrap();
        let expected = DateTime::<Utc>::from_naive_utc_and_offset(expected, Utc);
        let ts = TimeStamp::from(parsed);
        assert_eq!(ts.physical(), expected.timestamp_millis() as u64);
        assert_eq!(ts.logical(), 0);
    }

    #[test]
    fn test_parse_backup_at_utc_time() {
        let parsed = parse_backup_at("2023-03-21 11:22:33").unwrap();
        let expected =
            NaiveDateTime::parse_from_str("2023-03-21 11:22:33", START_TIME_FORMAT).unwrap();
        let expected = DateTime::<Utc>::from_naive_utc_and_offset(expected, Utc);
        let ts = TimeStamp::from(parsed);
        assert_eq!(ts.physical(), expected.timestamp_millis() as u64);
        assert_eq!(ts.logical(), 0);
    }

    #[test]
    fn test_parse_backup_at_ceil_to_millis() {
        let parsed = parse_backup_at("2023-03-21T11:22:33.001001Z").unwrap();
        let ts = TimeStamp::from(parsed);
        assert_eq!(ts.physical(), 1_679_397_753_002);
        assert_eq!(ts.logical(), 0);
    }

    #[test]
    fn test_parse_backup_at_rejects_invalid_time() {
        let err = parse_backup_at("2023/03/21 11:22:33").unwrap_err();
        assert!(err.contains("expected RFC3339"));
    }

    #[test]
    fn test_parse_backup_at_rejects_pre_epoch_time() {
        let err = parse_backup_at("1969-12-31T23:59:59Z").unwrap_err();
        assert!(err.contains("must be after Unix epoch"));
    }
}
