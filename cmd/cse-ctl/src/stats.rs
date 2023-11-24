// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashSet,
    fmt,
    fmt::{Debug, Formatter},
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};

use bytes::Buf;
use chrono::DateTime;
use clap::Args;
use engine_traits::GetObjectOptions;
use kvengine::{
    dfs,
    dfs::{DFSConfig, Dfs, S3Fs},
};
use kvproto::metapb::Store;
use native_br::{
    common::{create_pd_client, get_all_stores_except_tiflash},
    error::{Error, Result},
};
use pd_client::RpcClient;
use security::{GetSecurityManager, SecurityConfig, SecurityManager};
use tikv_util::{box_err, error, info};
use tokio::sync::{mpsc::Sender, Semaphore};

#[derive(Args)]
pub struct StatsArgs {
    /// The path of the config file.
    #[clap(long, default_value = "")]
    pub config: PathBuf,

    /// Concurrently do s3 requests.
    #[clap(long, default_value = "50")]
    pub concurrency: usize,
    /// Stats all files.
    #[clap(long)]
    pub all: bool,
    /// Stats SST files.
    #[clap(long)]
    pub sst: bool,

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
}

pub(crate) fn execute_stats(arg: StatsArgs) {
    let config = StatsConfig::from_args(&arg);

    let pd_client = Arc::new(create_pd_client(&config.security, &config.pd));
    let s3fs = S3Fs::new(
        config.dfs.prefix,
        config.dfs.s3_endpoint,
        config.dfs.s3_key_id,
        config.dfs.s3_secret_key,
        config.dfs.s3_region,
        config.dfs.s3_bucket,
    );

    let mut stats_worker = StatsWorker::new(pd_client, s3fs, arg.concurrency, arg.all, arg.sst);

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut stats = || -> Result<()> {
        if stats_worker.all {
            if stats_worker.sst {
                runtime.block_on(stats_worker.stats_all_sst_files())?;
                return Ok(());
            }
            runtime.block_on(stats_worker.stats_all_files())?;
            return Ok(());
        }
        stats_worker.collect_valid_files()?;
        runtime.block_on(stats_worker.stats_in_used_files())?;
        Ok(())
    };
    if let Err(err) = stats() {
        error!("execute stats error, try again: {:?}", err);
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug, Default)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct StatsConfig {
    pub pd: pd_client::Config,
    pub security: SecurityConfig,
    pub dfs: DFSConfig,
}

impl StatsConfig {
    pub fn from_args(args: &StatsArgs) -> Self {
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
        config.security.master_key.override_from_env();

        config
    }
}

#[derive(Clone)]
struct StatsWorker {
    pd: Arc<RpcClient>,
    s3fs: S3Fs,
    valid_files: Arc<HashSet<u64>>,
    concurrency: usize,
    all: bool,
    sst: bool,
}

#[derive(Default)]
struct ObjectStat {
    checked: usize,
    in_a_day: usize,
    in_a_week: usize,
    in_a_month: usize,
    in_three_months: usize,
    more_than_three_months: usize,
}

impl fmt::Display for ObjectStat {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} files checked, {} files in a day, {} in a week, {} files in a month, {} files in three months, {} files more than three months",
            self.checked,
            self.in_a_day,
            self.in_a_week,
            self.in_a_month,
            self.in_three_months,
            self.more_than_three_months,
        )
    }
}

impl StatsWorker {
    fn new(pd: Arc<RpcClient>, s3fs: S3Fs, concurrency: usize, all: bool, sst: bool) -> Self {
        Self {
            pd,
            s3fs,
            valid_files: Arc::new(HashSet::default()),
            concurrency,
            all,
            sst,
        }
    }

    fn collect_valid_files(&mut self) -> Result<()> {
        let all_stores = get_all_stores_except_tiflash(self.pd.as_ref())?;
        let start_time = Instant::now();
        let stores_len = all_stores.len();
        let (tx, rx) = std::sync::mpsc::sync_channel(stores_len);
        for store in all_stores {
            let tx = tx.clone();
            let security_mgr = self.pd.get_security_mgr().clone();
            self.s3fs.get_runtime().spawn(async move {
                // Send failed when receive error from following `rx.recv()` and close the
                // channel. So it can be ignored.
                let _ = tx.send(Self::get_store_files(store, security_mgr).await);
            });
        }
        let mut valid_files = HashSet::default();
        for _ in 0..stores_len {
            let store_files_ids = rx.recv().unwrap()?;
            for (_, region_file_ids) in store_files_ids {
                valid_files.extend(region_file_ids.into_iter());
            }
        }
        let elapsed = start_time.elapsed();
        info!(
            "collect {} valid files from {} stores in {:?}",
            valid_files.len(),
            stores_len,
            elapsed
        );
        // If all peers of a region are moved during the collection, it is possible that
        // some files are not collected, cause data lost.
        // As it takes time to move peer, we concurrently collect the store files to
        // make the the collection faster and assume it takes at least 30s to
        // move all peers.
        if elapsed >= Duration::from_secs(30) {
            return Err(box_err!(
                "duration of collect_valid_files exceed 30s: elapsed {:?}",
                elapsed
            ));
        }

        self.valid_files = Arc::new(valid_files);
        Ok(())
    }

    async fn get_store_files(
        store: Store,
        security_mgr: Arc<SecurityManager>,
    ) -> Result<Vec<(u64, Vec<u64>)>> {
        let uri = security_mgr.build_uri(format!("{}/kvengine/files", &store.status_address))?;
        let client = security_mgr.http_client(hyper::Client::builder())?;
        let resp = client
            .get(uri)
            .await
            .map_err(|e| Error::Other(box_err!("get_store_files error {:?}", e)))?;
        let body = hyper::body::to_bytes(resp.into_body()).await.unwrap();
        Ok(serde_json::from_slice(body.chunk()).unwrap())
    }

    async fn stats_all_files(&self) -> Result<()> {
        let mut stat = ObjectStat::default();
        let mut start_after = String::default();
        loop {
            info!("loop start: {}", start_after);
            let (files, _, next_start_after) =
                self.s3fs.list(start_after.as_str(), None, None).await?;
            info!("listed {} files", files.len());
            for obj in files {
                let last_modified: DateTime<chrono::Utc> =
                    DateTime::parse_from_rfc3339(&obj.last_modified)
                        .expect("parse last_modified")
                        .into();
                let duration = chrono::Utc::now() - last_modified;
                if duration < chrono::Duration::days(1) {
                    stat.in_a_day += 1;
                } else if duration < chrono::Duration::days(7) {
                    stat.in_a_week += 1;
                } else if duration < chrono::Duration::days(30) {
                    stat.in_a_month += 1;
                } else if duration < chrono::Duration::days(90) {
                    stat.in_three_months += 1;
                } else {
                    stat.more_than_three_months += 1;
                }
                stat.checked += 1;
            }
            if let Some(next_start_after) = next_start_after {
                start_after = next_start_after;
            } else {
                break;
            }
        }
        info!("finished: all files valid, {}", stat);
        Ok(())
    }

    async fn stats_all_sst_files(&self) -> Result<()> {
        let (tx, mut rx) =
            tokio::sync::mpsc::channel::<(String, Result<ObjectStat>)>(self.concurrency);
        let sema = Arc::new(Semaphore::new(self.concurrency));

        let mut stat = ObjectStat::default();

        for idx in 0u8..=255 {
            let prefix = format!("{:02x}/", idx);
            self.spawn_stats_all_sst_files_with_prefix(prefix, tx.clone(), sema.clone());
        }
        for _ in 0u8..=255 {
            let (prefix, result) = rx.recv().await.unwrap();
            if let Err(e) = result {
                error!("{} result error: {:?}", prefix, e);
                return Err(e);
            }
            let stat_with_prefix = result.unwrap();
            stat.in_a_day += stat_with_prefix.in_a_day;
            stat.in_a_week += stat_with_prefix.in_a_week;
            stat.in_a_month += stat_with_prefix.in_a_month;
            stat.in_three_months += stat_with_prefix.in_three_months;
            stat.more_than_three_months += stat_with_prefix.more_than_three_months;
            stat.checked += stat_with_prefix.checked;
        }

        info!("finished: all sst files valid, {}", stat);
        Ok(())
    }

    fn spawn_stats_all_sst_files_with_prefix(
        &self,
        prefix: String,
        tx: Sender<(String, Result<ObjectStat>)>,
        sema: Arc<Semaphore>,
    ) {
        let stats_worker = self.clone();
        self.s3fs.get_runtime().spawn(async move {
            let permit = sema.acquire().await.unwrap();
            let res = stats_worker
                .stats_all_sst_files_with_prefix(prefix.clone())
                .await;
            drop(permit);
            let _ = tx.send((prefix, res)).await;
            Ok::<(), String>(())
        });
    }

    async fn stats_all_sst_files_with_prefix(&self, prefix: String) -> Result<ObjectStat> {
        let mut stat = ObjectStat::default();
        let mut start_after = "".to_string();
        loop {
            info!("loop start: {}", start_after);
            let (files, _, next_start_after) = self
                .s3fs
                .list(start_after.as_str(), Some(&prefix), None)
                .await
                .map_err(|e| Error::DfsError(e))?;
            info!("listed {} files", files.len());
            let file_objs = files
                .into_iter()
                .filter_map(|obj| {
                    if self.sst {
                        self.s3fs.try_parse_file_id(&obj.key).map(|_file_id| obj)
                    } else {
                        Some(obj)
                    }
                })
                .collect::<Vec<_>>();
            for obj in file_objs {
                let last_modified: DateTime<chrono::Utc> =
                    DateTime::parse_from_rfc3339(&obj.last_modified)
                        .expect("parse last_modified")
                        .into();
                let duration = chrono::Utc::now() - last_modified;
                if duration < chrono::Duration::days(1) {
                    stat.in_a_day += 1;
                } else if duration < chrono::Duration::days(7) {
                    stat.in_a_week += 1;
                } else if duration < chrono::Duration::days(30) {
                    stat.in_a_month += 1;
                } else if duration < chrono::Duration::days(90) {
                    stat.in_three_months += 1;
                } else {
                    stat.more_than_three_months += 1;
                }
                stat.checked += 1;
            }
            if let Some(next_start_after) = next_start_after {
                start_after = next_start_after;
            } else {
                break;
            }
        }
        info!(
            "finished: all sst files with prefix {} valid, {}",
            prefix, stat
        );
        Ok(stat)
    }

    async fn stats_in_used_files(&self) -> Result<()> {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<(u64, Result<Option<dfs::ObjectContent>>)>(
            self.concurrency,
        );
        let sema = Arc::new(Semaphore::new(self.concurrency));

        let mut stat = ObjectStat::default();

        for file_id in self.valid_files.iter() {
            self.spawn_head_file_task(tx.clone(), sema.clone(), *file_id);
        }
        for _ in 0..self.valid_files.len() {
            let (file_id, result) = rx.recv().await.unwrap();
            if let Err(e) = result {
                error!("{} result error: {:?}", file_id, e);
                return Err(e);
            }
            if let Some(obj) = result.unwrap() {
                info!(
                    "file_id {}, key {}, last_modified {}, storage_class {}, length {}",
                    file_id, obj.key, obj.last_modified, obj.storage_class, obj.length
                );
                let last_modified: DateTime<chrono::Utc> =
                    DateTime::parse_from_rfc2822(&obj.last_modified)
                        .expect("parse last_modified")
                        .into();
                let duration = chrono::Utc::now() - last_modified;
                if duration < chrono::Duration::days(1) {
                    stat.in_a_day += 1;
                } else if duration < chrono::Duration::days(7) {
                    stat.in_a_week += 1;
                } else if duration < chrono::Duration::days(30) {
                    stat.in_a_month += 1;
                } else if duration < chrono::Duration::days(90) {
                    stat.in_three_months += 1;
                } else {
                    stat.more_than_three_months += 1;
                }
            }
            stat.checked += 1;
        }

        info!(
            "finished: {} in used files valid, {}",
            self.valid_files.len(),
            stat
        );
        Ok(())
    }

    fn spawn_head_file_task(
        &self,
        tx: Sender<(u64, Result<Option<dfs::ObjectContent>>)>,
        sema: Arc<Semaphore>,
        file_id: u64,
    ) {
        let stats_worker = self.clone();
        self.s3fs.get_runtime().spawn(async move {
            let permit = sema.acquire().await.unwrap();
            let res = stats_worker
                .s3fs
                .head_object(
                    stats_worker.s3fs.file_key(file_id),
                    file_id.to_string(),
                    GetObjectOptions::default(),
                )
                .await
                .map_err(|e| Error::DfsError(e));
            drop(permit);
            let _ = tx.send((file_id, res)).await;
            Ok::<(), String>(())
        });
    }
}
