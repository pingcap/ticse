// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{path::PathBuf, result::Result as StdResult, sync::Arc, thread, time::Duration};

use clap::Args;
use kvengine::dfs::{DFSConfig, FileType, new_dfs_from_config};
use native_br::{
    common::{DFS_GC_MIN_START_TIME_SAFE_INTERVAL, create_pd_client},
    dfs_gc::{GcOptions, run_gc},
};
use security::SecurityConfig;
use tikv_util::{config::ReadableDuration, error};

/// DFS GC Rules:
///
/// * For files with last modified time later than (now -
///   `start_time_safe_interval`), do nothing.
///
/// * For files IN USED: If it's removed, retain it. Also write a warning in
///   logs.
///
/// * For files NOT in used:
///
///   1. The file will be removed if it's NOT removed.
///
///   2. The file will be permanently removed when:
///
///   2a. The file IS removed, and,
///
///   2b. `gc_lifetime` is configured, and,
///
///   2c. the duration since file last modified is longer than
///   `gc_lifetime`.
///
/// NOTE:
///
/// * `gc_lifetime` MUST NOT be set for production environment, in which files
///   are recycled by S3 lifecycle.
///
/// * A file is "removed" when it's in "STANDARD_IA" storage class or tagged
///   with "delete=true".
///
/// DFSGC arguments
#[derive(Args)]
pub struct DfsGcArgs {
    /// The path of the config file.
    #[clap(long, default_value = "")]
    pub config: PathBuf,

    /// GC after the start file prefix string.
    #[clap(long)]
    pub start: Option<String>,

    /// GC lifetime in duration string (see `ReadableDuration`).
    ///
    /// WARNING: will permanently remove files if this argument is set. Should
    /// be used for test environment ONLY.
    #[clap(long)]
    pub gc_lifetime: Option<ReadableDuration>,

    /// Loop interval, in seconds. Don't loop if not set.
    #[clap(long)]
    pub interval: Option<u64>,

    /// Concurrently do s3 requests.
    #[clap(long, default_value = "50")]
    pub concurrency: usize,

    /// Start time safe interval, in duration string (see `ReadableDuration`).
    /// GC `start_time` = now() - `start-time-safe-interval`.
    /// Production requires at least 30 minutes; 1 hour is recommended.
    /// Test profiles that set `gc-lifetime` may use a shorter interval.
    #[clap(long, default_value = "1h")]
    pub start_time_safe_interval: ReadableDuration,

    /// File types whitelist, only files with these file types will be GCed.
    /// Use `,` to separate multiple file types.
    /// E.g. "sst,txn,blob,col,schema,vec".
    #[clap(long, value_delimiter = ',', default_value = "sst")]
    pub file_types_whitelist: Vec<String>,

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

    /// Move removed files to STANDARD_IA storage class.
    /// If false, removed files will keep their current storage class.
    #[clap(long, default_value = "false")]
    pub removed_files_to_ia: bool,
}

fn convert_file_types(file_types: &[String]) -> StdResult<Vec<FileType>, String> {
    file_types.iter().map(|s| s.as_str().try_into()).collect()
}

pub(crate) fn execute_dfsgc(arg: DfsGcArgs) {
    let config = DfsGcConfig::from_args(&arg);
    let start_time_safe_interval = Duration::from(arg.start_time_safe_interval);
    validate_config(&config, start_time_safe_interval);

    let start_after = arg.start.unwrap_or_default();
    let pd_client = Arc::new(create_pd_client(&config.security, &config.pd));
    let dfs = new_dfs_from_config(config.dfs);
    if let Some(s3fs) = (dfs.as_ref() as &dyn std::any::Any).downcast_ref::<kvengine::dfs::S3Fs>() {
        s3fs.set_removed_files_to_ia(arg.removed_files_to_ia);
    }
    let progress_file_path = PathBuf::from(format!("{}/{}", &config.data_dir, "dfsgc.progress"));

    let file_types_whitelist =
        convert_file_types(&arg.file_types_whitelist).expect("invalid file types whitelist");

    loop {
        let result = run_gc(
            pd_client.clone(),
            dfs.clone(),
            progress_file_path.clone(),
            GcOptions {
                gc_lifetime: config.gc_lifetime,
                concurrency: arg.concurrency,
                file_types_whitelist: file_types_whitelist.clone(),
                start_after: start_after.clone(),
                start_time_safe_interval,
                protect_packed_backups: false,
            },
        );

        if let Some(interval) = &arg.interval {
            if let Err(err) = result {
                error!("execute gc error, try again: {:?}", err);
            }
            thread::sleep(Duration::from_secs(*interval));
        } else {
            if let Err(err) = result {
                error!("execute gc error: {:?}", err);
                std::process::exit(1);
            }
            break;
        }
    }
}

fn validate_config(config: &DfsGcConfig, start_time_safe_interval: Duration) {
    if config.gc_lifetime.is_some() {
        let s3_endpoint = url::Url::parse(&config.dfs.s3_endpoint).expect("parse dfs.s3_endpoint");
        // Assume that in test environment (e.g. minio) s3 endpoint must be configured
        // with port.
        assert!(
            s3_endpoint.port().is_some(),
            "gc_lifetime should be used on test environment only (dfs.s3_endpoint: {:?})",
            config.dfs.s3_endpoint
        );
        return;
    }

    assert!(
        start_time_safe_interval >= DFS_GC_MIN_START_TIME_SAFE_INTERVAL,
        "start_time_safe_interval must be at least {:?} in production",
        DFS_GC_MIN_START_TIME_SAFE_INTERVAL
    );
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug, Default)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct DfsGcConfig {
    pub pd: pd_client::Config,
    pub security: SecurityConfig,
    pub dfs: DFSConfig,

    // If the task is not finished, a progress file is stored in the data dir, the next run
    // will load the progress and continue the task.
    pub data_dir: String,

    pub gc_lifetime: Option<Duration>,
}

impl DfsGcConfig {
    pub fn from_args(args: &DfsGcArgs) -> Self {
        let mut config = Self::default();
        if args.config.exists() {
            let data = std::fs::read(args.config.as_path()).expect("failed to read config file");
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
        config.dfs.override_from_env();
        config.security.override_from_env();

        if config.data_dir.is_empty() {
            config.data_dir = ".".to_string();
        }

        config.gc_lifetime = args.gc_lifetime.map(Into::into);
        config
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[should_panic(expected = "start_time_safe_interval must be at least")]
    fn test_validate_config_rejects_short_interval_in_production() {
        validate_config(
            &DfsGcConfig::default(),
            DFS_GC_MIN_START_TIME_SAFE_INTERVAL - Duration::from_secs(1),
        );
    }

    #[test]
    fn test_validate_config_accepts_minimum_interval_in_production() {
        validate_config(&DfsGcConfig::default(), DFS_GC_MIN_START_TIME_SAFE_INTERVAL);
    }

    #[test]
    fn test_validate_config_accepts_short_interval_in_test_profile() {
        let mut config = DfsGcConfig::default();
        config.gc_lifetime = Some(Duration::from_secs(1));
        config.dfs.s3_endpoint = "http://127.0.0.1:9000".to_owned();

        validate_config(&config, Duration::from_secs(1));
    }
}
