// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    collections::HashSet,
    fmt,
    fmt::{Debug, Formatter},
    fs,
    path::PathBuf,
    result::Result as StdResult,
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

use chrono::DateTime;
use clap::Args;
use engine_traits::ListObjectContent;
use kvengine::{
    dfs,
    dfs::{DFSConfig, Dfs, FileType, new_dfs_from_config, try_parse_all_file_id},
};
use kvproto::metapb::Store;
use native_br::{
    common::{DFS_GC_MIN_START_TIME_SAFE_INTERVAL, create_pd_client},
    error::{Error, Result},
};
use pd_client::{PdClient, util::get_all_stores_except_tiflash};
use rfstore::store::file_refs::{GC_FILE_REFERENCES_VERSION, GcFileReferences};
use security::{SecurityConfig, SecurityManager};
use tikv_util::{box_err, config::ReadableDuration, error, info, warn};
use tokio::sync::{Mutex, Semaphore, mpsc::Sender};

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
    let start_time_safe_interval = chrono::Duration::from_std(start_time_safe_interval).unwrap();
    let progress_file_path = PathBuf::from(format!("{}/{}", &config.data_dir, "dfsgc.progress"));

    let file_types_whitelist =
        convert_file_types(&arg.file_types_whitelist).expect("invalid file types whitelist");

    let mut gc_worker = GcWorker::new(
        pd_client,
        dfs,
        progress_file_path,
        config.gc_lifetime,
        arg.concurrency,
        file_types_whitelist,
    );

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    loop {
        let mut gc = || -> Result<()> {
            // `start_time` should be acquired before `collect_valid_files`, and skip GC on
            // SST files modified after `start_time`.
            // Subtract by `start_time_safe_interval` to tolerate clock drift, and deal with
            // situations such as SST files are created long before applied to kvengine.
            let start_time = chrono::Utc::now() - start_time_safe_interval;

            runtime.block_on(gc_worker.remove_garbage_files(start_after.clone(), start_time))?;
            Ok(())
        };

        if let Some(interval) = &arg.interval {
            if let Err(err) = gc() {
                error!("execute gc error, try again: {:?}", err);
            }
            thread::sleep(Duration::from_secs(*interval));
        } else {
            if let Err(err) = gc() {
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

#[derive(Clone)]
struct GcWorker {
    pd: Arc<dyn PdClient>,
    dfs: Arc<dyn Dfs>,
    progress_file_path: PathBuf,
    valid_files: Arc<HashSet<u64>>,
    gc_lifetime: Option<chrono::Duration>,
    concurrency: usize,
    file_types_whitelist: Vec<FileType>,
}

#[derive(Default)]
struct GcStat {
    checked: usize,
    removed: usize,
    permanently_removed: usize,
    in_used_and_removed: usize,
    retained: usize,
}

impl fmt::Display for GcStat {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} files checked, {} files removed, {} files permanently removed, {} files in-used but removed, {} files retained",
            self.checked,
            self.removed,
            self.permanently_removed,
            self.in_used_and_removed,
            self.retained,
        )
    }
}

#[derive(Debug)]
struct S3Object {
    pub file_id: u64,
    pub ftype: FileType,
    pub key: String,
    pub last_modified: DateTime<chrono::Utc>,
    pub storage_class: String,
    pub size: u64, // in bytes.
}

impl S3Object {
    pub fn from_list_object_content(file_id: u64, ftype: FileType, obj: ListObjectContent) -> Self {
        Self {
            file_id,
            ftype,
            key: obj.key,
            last_modified: DateTime::parse_from_rfc3339(&obj.last_modified)
                .expect("parse last_modified")
                .into(),
            storage_class: obj.storage_class,
            size: obj.size,
        }
    }
}

impl GcWorker {
    fn new(
        pd: Arc<dyn PdClient>,
        dfs: Arc<dyn Dfs>,
        progress_file_path: PathBuf,
        gc_lifetime: Option<Duration>,
        concurrency: usize,
        file_types_whitelist: Vec<FileType>,
    ) -> Self {
        Self {
            pd,
            dfs,
            progress_file_path,
            valid_files: Arc::new(HashSet::default()),
            gc_lifetime: gc_lifetime.map(|d| chrono::Duration::from_std(d).unwrap()),
            concurrency,
            file_types_whitelist,
        }
    }

    fn collect_valid_files(&mut self) -> Result<()> {
        let all_stores = get_all_stores_except_tiflash(self.pd.as_ref())?;
        let start_time = Instant::now();
        let stores_len = all_stores.len();
        let mut store_ids: Vec<_> = all_stores.iter().map(Store::get_id).collect();
        store_ids.sort_unstable();
        if stores_len == 0 {
            return Err(box_err!("no stores available for DFS reference collection"));
        }
        let cluster_id = self.pd.get_cluster_id()?;
        let (tx, rx) = std::sync::mpsc::sync_channel(stores_len);
        for store in all_stores {
            let tx = tx.clone();
            let security_mgr = self.pd.get_security_mgr().clone();
            let self_immutable_gc = self.dfs.immutable_gc_enabled();
            self.dfs.get_runtime().spawn(async move {
                // Send failed when receive error from following `rx.recv()` and close the
                // channel. So it can be ignored.
                let _ = tx.send(
                    Self::get_store_files(store, cluster_id, security_mgr, self_immutable_gc).await,
                );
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

        let mut current_ids: Vec<_> = get_all_stores_except_tiflash(self.pd.as_ref())?
            .iter()
            .map(Store::get_id)
            .collect();
        current_ids.sort_unstable();
        if store_ids != current_ids {
            return Err(box_err!(
                "store membership changed during DFS reference collection"
            ));
        }
        self.valid_files = Arc::new(valid_files);
        Ok(())
    }

    async fn get_store_files(
        store: Store,
        cluster_id: u64,
        security_mgr: Arc<SecurityManager>,
        immutable_gc: bool,
    ) -> Result<Vec<(u64, Vec<u64>)>> {
        let uri =
            security_mgr.build_uri(format!("{}/kvengine/gc_file_refs", &store.status_address))?;
        let client = security_mgr.http_client(hyper::Client::builder())?;
        let resp = client
            .get(uri)
            .await
            .map_err(|e| Error::Other(box_err!("get_store_files error {:?}", e)))?;
        if !resp.status().is_success() {
            return Err(box_err!(
                "DFS reference collection rejected by store {}: {}",
                store.get_id(),
                resp.status()
            ));
        }
        let body = hyper::body::to_bytes(resp.into_body())
            .await
            .map_err(|err| {
                Error::Other(box_err!(
                    "read DFS references for store {}: {}",
                    store.get_id(),
                    err
                ))
            })?;
        let refs: GcFileReferences =
            serde_json::from_slice(&body).map_err(|err| Error::Other(box_err!(err)))?;
        if refs.immutable_gc != immutable_gc {
            return Err(box_err!(
                "DFS immutable GC mode mismatch on store {}",
                store.get_id()
            ));
        }
        validate_store_file_references(&body, cluster_id, store.get_id())
    }

    async fn remove_garbage_files(
        &mut self,
        mut start_after: String,
        start_time: DateTime<chrono::Utc>,
    ) -> Result<()> {
        if let Ok(data) = fs::read_to_string(self.progress_file_path.as_path()) {
            let state_start_after = data;
            if start_after < state_start_after {
                info!(
                    "update start_after {} to {} from state file",
                    start_after, state_start_after
                );
                start_after = state_start_after;
            }
        }
        info!(
            "start remove garbage files after {}, start_time {}, gc lifetime {:?}",
            start_after, start_time, self.gc_lifetime
        );

        let (tx, mut rx) = tokio::sync::mpsc::channel::<(u64, Result<()>)>(self.concurrency);
        let sema = Arc::new(Semaphore::new(self.concurrency));

        let stat = Arc::new(Mutex::new(GcStat::default()));
        loop {
            info!("loop start: {}", start_after);
            let (files, _, next_start_after) =
                self.dfs.list(start_after.as_str(), None, None).await?;
            let files_len = files.len();
            let file_objs = files
                .into_iter()
                .filter_map(|obj| {
                    try_parse_all_file_id(&obj.key)
                        .map(|(file_id, ftype)| {
                            S3Object::from_list_object_content(file_id, ftype, obj)
                        })
                        .filter(|obj| obj.last_modified < start_time)
                })
                .collect::<Vec<_>>();

            info!(
                "listed {} files, {} after filtered",
                files_len,
                file_objs.len()
            );
            // Capture candidate physical keys BEFORE the reference snapshot.
            // A new publisher creates a different immutable key; an old round
            // (including requests replayed after a crash) cannot touch it.
            self.collect_valid_files()?;
            let mut objs_len = 0;
            for s3_obj in file_objs {
                let in_whitelist = self.file_types_whitelist.contains(&s3_obj.ftype);
                if !in_whitelist {
                    continue;
                }

                objs_len += 1;
                self.spawn_remove_file_task(
                    tx.clone(),
                    stat.clone(),
                    sema.clone(),
                    s3_obj,
                    start_time,
                );
            }

            let mut first_error = None;
            for _ in 0..objs_len {
                let (file_id, exec_result) = rx.recv().await.unwrap();
                if let Err(e) = exec_result {
                    error!("{} exec_result error: {:?}", file_id, e);
                    if first_error.is_none() {
                        first_error = Some(e);
                    }
                }
                stat.lock().await.checked += 1;
            }
            // Do not leave tasks from an aborted page running in a subsequent
            // round, and do not advance the crash-resume cursor on failure.
            if let Some(error) = first_error {
                return Err(error);
            }

            if let Some(next_start_after) = next_start_after {
                start_after = next_start_after;
                fs::write(self.progress_file_path.as_path(), start_after.as_bytes()).unwrap();
            } else {
                break;
            }
        }
        if self.progress_file_path.exists() {
            fs::remove_file(self.progress_file_path.as_path()).unwrap();
        }

        info!(
            "finished: {} files valid, {}",
            self.valid_files.len(),
            stat.lock().await
        );
        Ok(())
    }

    fn spawn_remove_file_task(
        &self,
        tx: Sender<(u64, Result<()>)>,
        mut stat: Arc<Mutex<GcStat>>,
        sema: Arc<Semaphore>,
        s3_obj: S3Object,
        start_time: DateTime<chrono::Utc>,
    ) {
        let gc_worker = self.clone();
        self.dfs.get_runtime().spawn(async move {
            let permit = sema.acquire().await.unwrap();
            let exec_result = if !gc_worker.valid_files.contains(&s3_obj.file_id) {
                gc_worker
                    .remove_garbage_file(&s3_obj, &start_time, &mut stat)
                    .await
            } else {
                match gc_worker.is_file_removed(&s3_obj).await {
                    Ok(true) => {
                        warn!("{} in-used but removed: {:?}", s3_obj.file_id, s3_obj);
                        stat.lock().await.in_used_and_removed += 1;
                        let retain = gc_worker.dfs.retain_file(&s3_obj.key).await;
                        if let Err(e) = retain {
                            Err(Error::DfsError(e))
                        } else {
                            info!("{} is retained", s3_obj.file_id);
                            stat.lock().await.retained += 1;
                            Ok(())
                        }
                    }
                    Ok(_) => Ok(()),
                    Err(e) => Err(e),
                }
            };
            drop(permit);
            let _ = tx.send((s3_obj.file_id, exec_result)).await;
        });
    }

    fn is_storage_class_for_remove(storage_class: &str) -> bool {
        storage_class == dfs::STORAGE_CLASS_STANDARD_IA
            || storage_class == dfs::OSS_STORAGE_CLASS_IA
    }

    async fn is_file_removed(&self, s3_obj: &S3Object) -> Result<bool> {
        Ok(Self::is_storage_class_for_remove(&s3_obj.storage_class)
            || self.dfs.is_removed(&s3_obj.key).await?)
    }

    async fn remove_garbage_file(
        &self,
        s3_obj: &S3Object,
        start_time: &DateTime<chrono::Utc>,
        stat: &mut Arc<Mutex<GcStat>>,
    ) -> Result<()> {
        let opts = dfs::Options::default().with_type(s3_obj.ftype);
        let removed = match self.is_file_removed(s3_obj).await {
            Ok(removed) => removed,
            Err(e) => {
                error!("{} check is_file_removed failed: {:?}", s3_obj.file_id, e);
                return Err(e);
            }
        };

        if !removed {
            if self.dfs.immutable_gc_enabled() {
                self.dfs.mark_gc_object(&s3_obj.key, s3_obj.size).await?;
            } else {
                self.dfs
                    .remove(s3_obj.file_id, Some(s3_obj.size), opts)
                    .await;
            }
            stat.lock().await.removed += 1;
            info!(
                "{}.{} ({}) is removed",
                s3_obj.file_id, s3_obj.ftype, &s3_obj.key
            );
        } else if let Some(gc_lifetime) = self.gc_lifetime {
            let duration = *start_time - s3_obj.last_modified;

            if duration > gc_lifetime {
                let removal = if self.dfs.immutable_gc_enabled() {
                    // Production always delegates physical expiry to lifecycle.
                    // The CLI's physical deletion is for test endpoints only.
                    self.dfs.permanently_remove_gc_object(&s3_obj.key).await
                } else {
                    self.dfs.permanently_remove(s3_obj.file_id, opts).await
                };
                if let Err(err) = removal {
                    warn!("{} permanently_remove error: {:?}", s3_obj.file_id, err);
                    return Err(Error::DfsError(err));
                } else {
                    info!(
                        "{}.{} ({}) is permanently removed, removed at {} ({:.2} min)",
                        s3_obj.file_id,
                        s3_obj.ftype,
                        &s3_obj.key,
                        s3_obj.last_modified,
                        duration.num_seconds() as f64 / 60.0
                    );
                    stat.lock().await.permanently_removed += 1;
                }
            }
        }
        Ok(())
    }
}

// Fail closed before any mark/delete task is scheduled. Do not fall back to
// /kvengine/files on old stores: a missing capability is not an empty
// inventory.
fn validate_store_file_references(
    body: &[u8],
    cluster_id: u64,
    store_id: u64,
) -> Result<Vec<(u64, Vec<u64>)>> {
    let refs: GcFileReferences = serde_json::from_slice(body).map_err(|err| {
        Error::Other(box_err!(
            "invalid DFS references from store {}: {}",
            store_id,
            err
        ))
    })?;
    if refs.version != GC_FILE_REFERENCES_VERSION
        || refs.cluster_id != cluster_id
        || refs.store_id != store_id
    {
        return Err(box_err!(
            "DFS reference identity/version mismatch for cluster {} store {}: version {}, cluster {}, store {}",
            cluster_id,
            store_id,
            refs.version,
            refs.cluster_id,
            refs.store_id
        ));
    }
    if refs.gc_fenced {
        return Err(box_err!(
            "DFS GC is fenced by LogOnly peer references on store {}; no objects may be marked or deleted",
            store_id
        ));
    }
    Ok(refs.files)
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

    #[test]
    fn test_witness_gc_requires_complete_identity_bound_unfenced_inventory() {
        let mut refs = GcFileReferences {
            version: GC_FILE_REFERENCES_VERSION,
            cluster_id: 123,
            store_id: 456,
            gc_fenced: false,
            immutable_gc: false,
            files: vec![(1, vec![10, 20])],
        };
        let bytes = serde_json::to_vec(&refs).unwrap();
        assert_eq!(
            validate_store_file_references(&bytes, 123, 456).unwrap(),
            refs.files
        );
        // Stale identity, unsupported formats and old /files responses must
        // abort the collection phase rather than authorize an empty mark set.
        validate_store_file_references(&bytes, 123, 457).unwrap_err();
        validate_store_file_references(&bytes, 124, 456).unwrap_err();
        validate_store_file_references(b"[[1,[10]]]", 123, 456).unwrap_err();
        validate_store_file_references(b"{}", 123, 456).unwrap_err();
        refs.version += 1;
        validate_store_file_references(&serde_json::to_vec(&refs).unwrap(), 123, 456).unwrap_err();
        refs.version = GC_FILE_REFERENCES_VERSION;
        refs.gc_fenced = true;
        let error = validate_store_file_references(&serde_json::to_vec(&refs).unwrap(), 123, 456)
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("no objects may be marked or deleted")
        );
    }

    #[test]
    fn test_witness_immutable_gc_reclaims_garbage_during_writes_and_restart() {
        test_util::init_log_for_test();
        use bytes::Bytes;
        use test_cloud_server::{ServerCluster, alloc_node_id_vec, oss::prepare_dfs};
        use test_pd_client::PdClientExt;
        use tikv_util::store::new_witness_peer;

        fn run_round(worker: &mut GcWorker, runtime: &tokio::runtime::Runtime) {
            let started = Instant::now();
            loop {
                match runtime.block_on(worker.remove_garbage_files(
                    String::new(),
                    chrono::Utc::now() + chrono::Duration::hours(1),
                )) {
                    Ok(()) => return,
                    Err(error) => {
                        assert!(
                            error.to_string().contains("503 Service Unavailable"),
                            "{error:?}"
                        );
                        assert!(
                            started.elapsed() < Duration::from_secs(15),
                            "inventory did not stabilize: {error:?}"
                        );
                        std::thread::sleep(Duration::from_millis(10));
                    }
                }
            }
        }

        let (_dir, _oss, mut dfs_config) = prepare_dfs("witness-concurrent-gc");
        dfs_config.immutable_gc = true;
        let nodes = alloc_node_id_vec(3);
        let mut cluster = ServerCluster::new(nodes.clone(), |_, cfg| {
            cfg.dfs = dfs_config.clone();
            cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::millis(20);
        });
        cluster.wait_region_replicated(&[], 3);
        let pd = cluster.get_pd_client();
        pd.disable_default_operator();
        let region = pd.get_region(&[]).unwrap();
        let witness_store = cluster.get_store_id(nodes[2]);
        let old = region
            .get_peers()
            .iter()
            .find(|peer| peer.get_store_id() == witness_store)
            .unwrap()
            .clone();
        pd.must_remove_peer(region.get_id(), old);
        pd.must_add_peer(
            region.get_id(),
            new_witness_peer(witness_store, pd.alloc_id().unwrap()),
        );
        let mut client = cluster.new_client();
        client.put_kv(
            0..10,
            |i| format!("xkey_{i:08}").into_bytes(),
            |_| b"value".to_vec(),
        );
        cluster.flush_memtable(region.get_id()).unwrap();
        assert!(cluster.wait_for_memtable_flushed(region.get_id(), Duration::from_secs(15)));
        let dfs = new_dfs_from_config(dfs_config);
        let garbage = pd.alloc_id().unwrap();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime
            .block_on(dfs.create(
                garbage,
                Bytes::from_static(b"garbage"),
                dfs::Options::default(),
            ))
            .unwrap();
        runtime
            .block_on(dfs.protect_gc_reference(garbage, FileType::Sst))
            .unwrap();
        let garbage_key = dfs.file_key(garbage, FileType::Sst);
        let progress = tempfile::tempdir().unwrap();
        let mut worker = GcWorker::new(
            cluster.get_pure_pd_client(),
            dfs.clone(),
            progress.path().join("gc.progress"),
            None,
            4,
            vec![FileType::Sst],
        );
        // Run the actual GC worker while writes, metadata persistence and log
        // truncation continue. A witness does not fence unrelated garbage.
        let mut other = worker.clone();
        other.progress_file_path = progress.path().join("other-gc.progress");
        std::thread::scope(|scope| {
            scope.spawn(|| {
                for batch in 1..4 {
                    client.put_kv(
                        batch * 10..batch * 10 + 10,
                        |i| format!("xkey_{i:08}").into_bytes(),
                        |_| b"value".to_vec(),
                    );
                }
            });
            scope.spawn(move || {
                let runtime = tokio::runtime::Runtime::new().unwrap();
                for _ in 0..3 {
                    run_round(&mut other, &runtime);
                }
            });
            for _ in 0..3 {
                run_round(&mut worker, &runtime);
            }
        });
        // Physical expiry follows the two concurrent marking collectors.
        worker.gc_lifetime = Some(chrono::Duration::zero());
        run_round(&mut worker, &runtime);
        assert!(
            !runtime
                .block_on(dfs.exist(garbage_key.clone(), garbage_key))
                .unwrap()
        );
        cluster.restart_node(nodes[2], Duration::from_millis(10), true, |_, _| {});
        run_round(&mut worker, &runtime);
        let inventory = rfstore::store::file_refs::collect_gc_file_references(
            &cluster.get_kvengine(nodes[2]),
            &cluster.get_rfengine(nodes[2]),
        )
        .unwrap();
        assert!(!inventory.gc_fenced);
        assert!(inventory.immutable_gc);
        for (_, ids) in inventory.files {
            for id in ids {
                // This test only writes row SSTs; verify the shared baseline
                // remains available after W's force restart and subsequent GC.
                assert!(
                    runtime
                        .block_on(dfs.exists(id, dfs::Options::default()))
                        .unwrap()
                );
            }
        }
    }

    #[test]
    fn test_immutable_gc_crash_child() {
        use protobuf::Message;
        let Ok(directory) = std::env::var("CSE_IMMUTABLE_GC_CRASH_DIR") else {
            return;
        };
        let directory = PathBuf::from(directory);
        let config: DFSConfig =
            serde_json::from_slice(&fs::read(directory.join("dfs.json")).unwrap()).unwrap();
        let dfs = new_dfs_from_config(config);
        let raft = rfengine::RfEngine::open(
            &directory.join("raft"),
            &rfengine::RfEngineConfig::default(),
            None,
            None,
        )
        .unwrap();
        let mut capability = rfengine::WriteBatch::new();
        capability.set_state(0, 0, 0, rfengine::IMMUTABLE_DFS_GC_REQUIRED_KEY, &[1]);
        raft.write(capability).unwrap();
        let mut cs = kvenginepb::ChangeSet::default();
        cs.set_shard_id(1);
        cs.mut_snapshot()
            .mut_l0_creates()
            .push(kvenginepb::L0Create {
                id: 420,
                ..Default::default()
            });
        dfs.get_runtime()
            .block_on(dfs.protect_gc_reference(420, FileType::Sst))
            .unwrap();
        if std::env::var("CSE_IMMUTABLE_GC_CRASH_PHASE").unwrap() == "after-persist" {
            let mut wb = rfengine::WriteBatch::new();
            wb.set_state(
                1,
                1,
                0,
                rfengine::KV_ENGINE_META_KEY,
                &cs.write_to_bytes().unwrap(),
            );
            raft.write(wb).unwrap();
        }
        // Neither DFS cache nor rfengine gets a graceful shutdown.
        std::process::exit(86);
    }

    #[test]
    fn test_immutable_gc_recovers_marked_reference_after_process_crash() {
        use bytes::Bytes;
        use test_cloud_server::oss::prepare_dfs;
        let (_dir, _oss, mut config) = prepare_dfs("immutable-crash");
        config.immutable_gc = true;
        let runtime = tokio::runtime::Runtime::new().unwrap();
        for phase in ["before-persist", "after-persist"] {
            let config = DFSConfig {
                prefix: format!("{}/{}", config.prefix, phase),
                ..config.clone()
            };
            let directory = tempfile::tempdir().unwrap();
            fs::write(
                directory.path().join("dfs.json"),
                serde_json::to_vec(&config).unwrap(),
            )
            .unwrap();
            let dfs = new_dfs_from_config(config.clone());
            runtime
                .block_on(dfs.create(
                    420,
                    Bytes::from_static(b"baseline"),
                    dfs::Options::default(),
                ))
                .unwrap();
            let canonical = dfs.file_key(420, FileType::Sst);
            runtime.block_on(dfs.mark_gc_object(&canonical, 8)).unwrap();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "dfsgc::tests::test_immutable_gc_crash_child",
                    "--nocapture",
                ])
                .env("CSE_IMMUTABLE_GC_CRASH_DIR", directory.path())
                .env("CSE_IMMUTABLE_GC_CRASH_PHASE", phase)
                .output()
                .unwrap();
            assert_eq!(
                output.status.code(),
                Some(86),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            // Expire the old key, then start both engines without any cache.
            runtime
                .block_on(dfs.permanently_remove_gc_object(&canonical))
                .unwrap();
            let reopened = new_dfs_from_config(config.clone());
            let raft = rfengine::RfEngine::open(
                &directory.path().join("raft"),
                &rfengine::RfEngineConfig::default(),
                None,
                None,
            )
            .unwrap();
            assert!(
                raft.get_state(0, rfengine::IMMUTABLE_DFS_GC_REQUIRED_KEY)
                    .is_some()
            );
            assert_eq!(
                raft.get_state(1, rfengine::KV_ENGINE_META_KEY).is_some(),
                phase == "after-persist"
            );
            assert_eq!(
                runtime
                    .block_on(reopened.read_file(420, dfs::Options::default()))
                    .unwrap(),
                b"baseline"[..]
            );
        }
    }
}
