// Copyright 2022 PingCAP, Inc.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    time::{Duration, Instant as StdInstant, SystemTime, UNIX_EPOCH},
};

use bytes::Bytes;
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Utc};
use fail::fail_point;
use futures::{StreamExt, compat::Stream01CompatExt, executor::block_on, future};
use http::Request;
use hyper::Body;
use kvengine::dfs::{DFSConfig, new_dfs_from_config};
use kvproto::metapb::Store;
use pd_client::{PdClient, util::get_all_stores_except_tiflash};
use protobuf::Message;
use regex::Regex;
use rfenginepb::{ClusterBackupMeta, StoreBackupMeta};
use security::{HttpClient, SecurityConfig, SecurityManager};
use slog_global::{error, info, warn};
use tikv::storage::mvcc::TimeStamp;
use tikv_util::{backoff, config::ReadableDuration, time::Instant, timer::GLOBAL_TIMER_HANDLE};

use crate::{
    common::{
        INCREMENTAL_BACKUP_FILE_NAME_FORMAT, INCREMENTAL_BACKUP_FOLDER_FORMAT, create_pd_client,
        get_latest_backup_meta, send_request_to_store,
    },
    error::{Error, SharedError},
    metrics::NATIVE_BR_BACKUP_MISSING_COMMIT_RECORD,
    pd_meta::{PdMetaProvider, backup_pd_keyspace_meta},
};

const BACKUP_GC_SERVICE_NAME: &str = "native_br";
// `BACKUP_SERVICE_SAFEPOINT_TTL` should not be too long, as failure of backup
// will block GC.
const BACKUP_SERVICE_SAFEPOINT_TTL: Duration = Duration::from_secs(12 * 60 * 60); // 12 hour.
const TARGET_TIME_BACKUP_GC_SERVICE_NAME: &str = "native_br_target_time";
const TARGET_TIME_BACKUP_TS_RETRY_INTERVAL: Duration = Duration::from_millis(100);
const TARGET_TIME_BACKUP_TS_RETRY_MAX_INTERVAL: Duration = Duration::from_secs(1);
const DFS_WORKER_READY_RETRY_INTERVAL: Duration = Duration::from_secs(1);
const BACKUP_TS_WAIT_REQUEST_TIMEOUT_MARGIN: Duration = Duration::from_secs(1);
const TARGET_TIME_BACKUP_DFS_WORKER_RESTORE_ERR_DETAIL: &str =
    "failed to restore DFS worker state after target-time backup";
const TARGET_TIME_BACKUP_GC_SAFE_POINT_REMOVE_ERR_DETAIL: &str =
    "failed to remove target-time GC safe point after target-time backup";

pub const BACKUP_TS_WAIT_TIMEOUT_DEFAULT: ReadableDuration = ReadableDuration::secs(30);
pub const BACKUP_TS_TTL_DEFAULT: ReadableDuration = ReadableDuration::secs(60);

pub type Result<T> = std::result::Result<T, Error>;
pub type SharedResult<T> = std::result::Result<T, SharedError>;
#[derive(Clone, Copy, PartialEq, Debug)]
pub enum BackupType {
    Full,
    Incremental,
    Lightweight,
}

fn new_backup_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .thread_name("backup-cluster")
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

fn remove_target_time_backup_gc_safe_point(
    runtime: &tokio::runtime::Runtime,
    pd_client: &dyn PdClient,
) -> Result<()> {
    runtime.block_on(update_service_safe_point_with_ttl_async(
        pd_client,
        TARGET_TIME_BACKUP_GC_SERVICE_NAME,
        TimeStamp::max().into_inner(),
        Duration::ZERO,
    ))
}

/// Generate full path `/<prefix>/backup/<name>`.
/// When `name` is empty, `backup_ts` must be some.
pub fn backup_file_full_path(prefix: String, name: String, backup_ts: Option<u64>) -> String {
    let name = if name.is_empty() {
        IncrementalBackupFile::from_backup_ts(backup_ts.unwrap()).into_name()
    } else {
        name
    };
    // If `name` is absolute path here, the result simply be `name`.
    // Which is almost impossible to be expected.
    let name = name.trim_matches('/');
    // Use `Path` to handle path separators.
    Path::new(&prefix)
        .join("backup")
        .join(name)
        .to_str()
        .unwrap()
        .to_string()
}

/// Generate full path `<prefix>/packed_backup/<name>`.
pub fn packed_backup_prefixed(prefix: &str, name: &str) -> String {
    let rel_prefix = prefix.trim_matches('/');
    let rel_name = name.trim_matches('/');
    format!("{rel_prefix}/packed_backup/{rel_name}")
}

pub fn execute_incremental_backup(
    config: BackupConfig,
    name: String,
    interval: Duration,
) -> Result<()> {
    if !name.is_empty() {
        return Err(Error::BackupError(
            "Don't support non-empty name for incremental backup.".to_string(),
        ));
    }

    if interval.is_zero() {
        return Err(Error::BackupError(
            "Interval must be positive for incremental backup. Use full or lightweight instead to backup once.".to_string(),
        ));
    }

    let duration = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let gap = interval.as_secs() - duration.as_secs() % interval.as_secs();
    let start_time = StdInstant::now()
        .checked_add(Duration::from_secs(gap))
        .unwrap();
    let mut interval = GLOBAL_TIMER_HANDLE.interval(start_time, interval).compat();
    let pd_client = create_pd_client(&config.security, &config.pd);
    let mut cluster_backup_meta = None;
    while let Some(Ok(_)) = block_on(interval.next()) {
        match backup_cluster(
            config.clone(),
            BackupType::Incremental,
            name.clone(),
            &pd_client,
            cluster_backup_meta.clone(),
        ) {
            Ok((_, meta)) => {
                cluster_backup_meta = Some(meta);
            }
            Err(e) => {
                // For other errors, retry incremental backup later.
                if need_full_backup(&e) {
                    warn!("Incremental backup fails {:?}, fallback to full backup", e);
                    // If incremental backup fails, restart full backup automatically.
                    match backup_cluster(
                        config.clone(),
                        BackupType::Full,
                        name.clone(),
                        &pd_client,
                        None,
                    ) {
                        Ok((_, meta)) => cluster_backup_meta = Some(meta),
                        Err(e) => {
                            return Err(Error::BackupError(format!(
                                "Full backup still fail {:?}",
                                e
                            )));
                        }
                    }
                } else {
                    warn!("Incremental backup fails {:?}, retry later", e);
                }
            }
        }
    }
    Ok(())
}

pub fn execute_full_backup(config: BackupConfig, name: String) -> Result<()> {
    // TODO: Set safepoint before backup and delete it after backup.
    let pd_client = create_pd_client(&config.security, &config.pd);
    backup_cluster(config, BackupType::Full, name, &pd_client, None).map(|_| ())
}
// Backup once if interval is 0.
pub fn execute_lightweight_backup(
    config: BackupConfig,
    name: String,
    interval: Duration,
) -> Result<()> {
    let pd_client = create_pd_client(&config.security, &config.pd);

    // Once lightweight backup.
    if interval.is_zero() {
        return backup_cluster(config, BackupType::Lightweight, name, &pd_client, None).map(|_| ());
    }

    // Cron lightweight backup.
    let duration = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let gap = interval.as_secs() - duration.as_secs() % interval.as_secs();
    let start_time = StdInstant::now()
        .checked_add(Duration::from_secs(gap))
        .unwrap();
    let mut interval = GLOBAL_TIMER_HANDLE.interval(start_time, interval).compat();
    let mut cluster_backup_meta = None;
    while let Some(Ok(_)) = block_on(interval.next()) {
        match backup_cluster(
            config.clone(),
            BackupType::Lightweight,
            name.clone(),
            &pd_client,
            cluster_backup_meta.clone(),
        ) {
            Ok((path, meta)) => {
                info!("lightweight backup succeed"; "path" => path, "meta" => %meta);
                cluster_backup_meta = Some(meta);
            }
            Err(e) => {
                error!("lightweight backup fail, {:?}", e);
            }
        }
    }
    Ok(())
}

/// Executes a one-time base lightweight backup after the given target TSO.
///
/// The target TSO is first protected by a target-time GC service safe point,
/// and DFS workers are enabled before waiting for the first PD TSO greater than
/// it. Store backup still uses the lightweight RPC, while cluster backup
/// metadata is full/base and does not inherit from the latest backup.
pub fn execute_lightweight_backup_after_target_ts(
    config: BackupConfig,
    name: String,
    target_ts: u64,
) -> Result<()> {
    if config.tolerate_err > 0 {
        return Err(Error::BackupError(
            "target-time backup does not support tolerated store backup failures".to_owned(),
        ));
    }
    let runtime = new_backup_runtime();
    let pd_client = create_pd_client(&config.security, &config.pd);
    let target_safe_point = target_ts.checked_sub(1).ok_or_else(|| {
        Error::BackupError(format!(
            "backup target ts must be greater than zero, got {target_ts}"
        ))
    })?;
    let current_ts = runtime.block_on(get_backup_ts_async(&pd_client))?;
    ensure_target_time_backup_within_gc_safe_point_ttl(current_ts, target_ts)?;
    // PD rejects installing a service safe point below the current GC safe
    // point. Since the requested safe point is `target_ts - 1`, this single RPC
    // both installs the temporary fence and verifies that GC is before target.
    runtime.block_on(update_service_safe_point_with_ttl_async(
        &pd_client,
        TARGET_TIME_BACKUP_GC_SERVICE_NAME,
        target_safe_point,
        BACKUP_SERVICE_SAFEPOINT_TTL,
    ))?;
    info!("update service safe point before target-time backup";
        "name" => &name,
        "target_ts" => target_ts,
        "target_safe_point" => target_safe_point);
    let dfs_worker_state = match prepare_dfs_workers_before_target_time_backup(
        &runtime, &config, &pd_client,
    ) {
        Ok(state) => state,
        Err(err) => {
            if let Err(remove_err) = remove_target_time_backup_gc_safe_point(&runtime, &pd_client) {
                return Err(Error::BackupError(format!(
                    "{err}; additionally failed to remove target-time backup GC safe point: {remove_err}"
                )));
            }
            return Err(err);
        }
    };
    let backup_result = run_target_time_backup_with_ready_dfs_workers(
        &runtime,
        config.clone(),
        name,
        &pd_client,
        target_ts,
    );
    let disable_result = dfs_worker_state
        .restore_dfs_workers_after_target_time_backup(&runtime, &config, &pd_client);
    let remove_result = remove_target_time_backup_gc_safe_point(&runtime, &pd_client);
    let disable_err = disable_result.as_ref().err();
    let remove_err = remove_result.as_ref().err();
    let cleanup_failed = disable_err.is_some() || remove_err.is_some();
    let (backup_ts, path, meta) = match backup_result {
        Ok((backup_ts, path, meta)) => {
            if cleanup_failed {
                let detail = format!(
                    "{TARGET_TIME_BACKUP_DFS_WORKER_RESTORE_ERR_DETAIL}: {disable_err:?}; \
                     {TARGET_TIME_BACKUP_GC_SAFE_POINT_REMOVE_ERR_DETAIL}: {remove_err:?}"
                );
                error!("target-time backup succeeded but cleanup failed";
                    "backup_path" => &path,
                    "detail" => &detail,
                    "disable_err" => ?disable_err,
                    "remove_err" => ?remove_err);
                return Err(Error::BackupPartialSuccess {
                    backup_path: path,
                    detail,
                });
            }
            Ok((backup_ts, path, meta))
        }
        Err(err) => {
            if cleanup_failed {
                error!("failed to clean up after failed target-time backup";
                    "backup_err" => ?err,
                    "disable_err" => ?disable_err,
                    "remove_err" => ?remove_err);
            }
            Err(err)
        }
    }?;
    info!("one-time lightweight backup after target TSO succeed";
        "backup_ts" => backup_ts,
        "path" => path,
        "meta" => %meta);
    Ok(())
}

fn run_target_time_backup_with_ready_dfs_workers(
    runtime: &tokio::runtime::Runtime,
    config: BackupConfig,
    name: String,
    pd_client: &dyn PdClient,
    target_ts: u64,
) -> Result<(u64, String, ClusterBackupMeta)> {
    info!("waiting for backup ts after target TSO";
        "name" => &name,
        "target_ts" => target_ts);
    let backup_ts = runtime.block_on(wait_backup_ts_after_target(pd_client, target_ts))?;
    let (path, meta) = backup_cluster_with_ts_inner(
        runtime,
        config,
        BackupType::Full,
        name,
        pd_client,
        backup_ts,
        None,
        BackupClusterOptions {
            post_store_backup_hook: Some(flush_dfs_workers_after_target_time_backup),
            force_backup_ts_barrier: true,
            ..Default::default()
        },
    )?;
    Ok((backup_ts, path, meta))
}

pub fn update_service_safe_point(pd_client: &dyn PdClient, safepoint: u64) -> Result<()> {
    block_on(update_service_safe_point_async(pd_client, safepoint))
}

async fn update_service_safe_point_async(pd_client: &dyn PdClient, safepoint: u64) -> Result<()> {
    update_service_safe_point_with_ttl_async(
        pd_client,
        BACKUP_GC_SERVICE_NAME,
        safepoint,
        BACKUP_SERVICE_SAFEPOINT_TTL,
    )
    .await
}

async fn update_service_safe_point_with_ttl_async(
    pd_client: &dyn PdClient,
    service_id: &str,
    safepoint: u64,
    ttl: Duration,
) -> Result<()> {
    pd_client
        .update_service_safe_point(service_id.to_owned(), TimeStamp::from(safepoint), ttl)
        .await
        .map_err(|err| {
            let err = Error::PdError(err);
            error!("fail to update gc service safepoint";
                "service_id" => service_id,
                "safepoint" => safepoint,
                "err" => ?err);
            err
        })
}

pub fn get_backup_ts(pd_client: &dyn PdClient) -> Result<u64> {
    block_on(get_backup_ts_async(pd_client))
}

async fn get_backup_ts_async(pd_client: &dyn PdClient) -> Result<u64> {
    match pd_client.get_min_tso().await {
        Ok(ts) => Ok(ts.into_inner()),
        Err(e) => {
            if pd_client::grpc_error_is_unimplemented(&e) {
                info!("get_min_tso is unimplemented, fall back to get_tso");
                Ok(pd_client.get_tso().await?.into_inner())
            } else {
                Err(e.into())
            }
        }
    }
}

async fn wait_backup_ts_after_target(pd_client: &dyn PdClient, target_ts: u64) -> Result<u64> {
    loop {
        let backup_ts = get_backup_ts_async(pd_client).await?;
        if backup_ts > target_ts {
            return Ok(backup_ts);
        }
        tokio::time::sleep(target_time_backup_ts_retry_interval(backup_ts, target_ts)).await;
    }
}

fn ensure_target_time_backup_within_gc_safe_point_ttl(
    current_ts: u64,
    target_ts: u64,
) -> Result<()> {
    let current_physical = TimeStamp::from(current_ts).physical();
    let target_physical = TimeStamp::from(target_ts).physical();
    let Some(wait_millis) = target_physical.checked_sub(current_physical) else {
        return Ok(());
    };
    if u128::from(wait_millis) >= BACKUP_SERVICE_SAFEPOINT_TTL.as_millis() {
        return Err(Error::BackupError(format!(
            "backup target time is too far in the future: target_ts {target_ts}, current_ts {current_ts}, physical wait {wait_millis}ms exceeds target-time GC safepoint TTL {BACKUP_SERVICE_SAFEPOINT_TTL:?}"
        )));
    }
    Ok(())
}

fn target_time_backup_ts_retry_interval(current_ts: u64, target_ts: u64) -> Duration {
    let current_physical = TimeStamp::from(current_ts).physical();
    let target_physical = TimeStamp::from(target_ts).physical();
    let Some(remaining_millis) = target_physical.checked_sub(current_physical) else {
        return TARGET_TIME_BACKUP_TS_RETRY_INTERVAL;
    };
    let remaining = Duration::from_millis(remaining_millis);
    remaining.clamp(
        TARGET_TIME_BACKUP_TS_RETRY_INTERVAL,
        TARGET_TIME_BACKUP_TS_RETRY_MAX_INTERVAL,
    )
}

type PostStoreBackupHook =
    fn(&tokio::runtime::Runtime, &BackupConfig, &dyn PdClient, &ClusterBackupMeta) -> Result<()>;

#[derive(Clone, Copy, Default)]
struct BackupClusterOptions<'a> {
    pd_meta_provider: Option<&'a dyn PdMetaProvider>,
    post_store_backup_hook: Option<PostStoreBackupHook>,
    force_backup_ts_barrier: bool,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct TargetTimeBackupDfsWorkerState {
    enabled_by_store_id: BTreeMap<u64, bool>,
}

impl TargetTimeBackupDfsWorkerState {
    fn record_dfs_worker_status(
        &mut self,
        store_id: u64,
        status: &rfengine::service_worker::DfsWorkerStatus,
    ) {
        self.enabled_by_store_id
            .entry(store_id)
            .or_insert(status.enabled);
    }

    fn initially_disabled_store_ids(&self) -> BTreeSet<u64> {
        self.enabled_by_store_id
            .iter()
            .filter_map(|(store_id, enabled)| (!enabled).then_some(*store_id))
            .collect()
    }

    fn restore_dfs_workers_after_target_time_backup(
        &self,
        runtime: &tokio::runtime::Runtime,
        config: &BackupConfig,
        pd_client: &dyn PdClient,
    ) -> Result<()> {
        let store_ids = self.initially_disabled_store_ids();
        if store_ids.is_empty() {
            info!("leave DFS workers enabled after target-time backup");
            return Ok(());
        }
        info!("restoring disabled DFS workers after target-time backup";
            "stores" => ?store_ids);
        disable_dfs_workers_after_target_time_backup(runtime, config, pd_client, &store_ids)
    }
}

fn prepare_dfs_workers_before_target_time_backup(
    runtime: &tokio::runtime::Runtime,
    config: &BackupConfig,
    pd_client: &dyn PdClient,
) -> Result<TargetTimeBackupDfsWorkerState> {
    runtime.block_on(async {
        let security_mgr = pd_client.get_security_mgr();
        let client = security_mgr.http_client(hyper::Client::builder())?;
        let mut state = TargetTimeBackupDfsWorkerState::default();
        if let Err(err) = enable_dfs_workers_before_target_time_backup_async(
            config,
            pd_client,
            security_mgr.as_ref(),
            &client,
            &mut state,
        )
        .await
        {
            let store_ids = state.initially_disabled_store_ids();
            if !store_ids.is_empty() {
                if let Err(disable_err) = set_current_dfs_workers_enabled_for_target_time_backup(
                    config,
                    pd_client,
                    security_mgr.as_ref(),
                    &client,
                    false,
                    &store_ids,
                )
                .await
                {
                    error!("failed to disable DFS workers after prepare failure";
                        "prepare_err" => ?err,
                        "disable_err" => ?disable_err);
                }
            }
            return Err(err);
        }
        Ok(state)
    })
}

async fn enable_dfs_workers_before_target_time_backup_async(
    config: &BackupConfig,
    pd_client: &dyn PdClient,
    security_mgr: &SecurityManager,
    client: &HttpClient,
    state: &mut TargetTimeBackupDfsWorkerState,
) -> Result<()> {
    let start_time = Instant::now_coarse();
    let mut last_status = None;

    while let Some(remaining) = remaining_timeout(start_time, config.timeout.0) {
        let stores = match get_all_stores_except_tiflash(pd_client) {
            Ok(stores) if !stores.is_empty() => stores,
            Ok(_) => {
                last_status = Some("no TiKV stores found".to_owned());
                tokio::time::sleep(DFS_WORKER_READY_RETRY_INTERVAL.min(remaining)).await;
                continue;
            }
            Err(err) => {
                last_status = Some(err.to_string());
                tokio::time::sleep(DFS_WORKER_READY_RETRY_INTERVAL.min(remaining)).await;
                continue;
            }
        };

        let request_timeout = dfs_worker_request_timeout(config.timeout.0, remaining);
        let status_results = future::join_all(stores.iter().map(|store| async move {
            (
                store.id,
                get_dfs_worker_status(store, security_mgr, client, request_timeout).await,
            )
        }))
        .await;

        let mut all_ready = true;
        let mut stores_to_enable = BTreeSet::new();
        let mut statuses = Vec::with_capacity(stores.len() * 2);
        for (store_id, status) in status_results {
            match status {
                Ok(status) => {
                    state.record_dfs_worker_status(store_id, &status);
                    if !status.enabled {
                        stores_to_enable.insert(store_id);
                    }
                    all_ready &= dfs_worker_status_ready(&status);
                    statuses.push(format!("{store_id}: {status:?}"));
                }
                Err(err) => {
                    all_ready = false;
                    statuses.push(format!("{store_id}: {err}"));
                }
            }
        }
        if all_ready {
            info!("DFS workers are ready for target-time backup"; "statuses" => ?statuses);
            return Ok(());
        }

        // SetEnabled returns before DFS worker initialization finishes; observe
        // healthy/running in the next polling round.
        if !stores_to_enable.is_empty() {
            let results = future::join_all(
                stores
                    .iter()
                    .filter(|store| stores_to_enable.contains(&store.id))
                    .map(|store| async move {
                        (
                            store.id,
                            set_dfs_worker_enabled(
                                store,
                                security_mgr,
                                client,
                                true,
                                request_timeout,
                            )
                            .await,
                        )
                    }),
            )
            .await;
            for (store_id, res) in results {
                match res {
                    Ok(()) => statuses.push(format!("{store_id}: enabled")),
                    Err(err) => statuses.push(format!("{store_id}: enable failed: {err}")),
                }
            }
        }

        last_status = Some(format!("{statuses:?}"));
        tokio::time::sleep(DFS_WORKER_READY_RETRY_INTERVAL.min(remaining)).await;
    }

    Err(Error::BackupError(format!(
        "timed out enabling DFS workers before backup: {}",
        last_status.unwrap_or_else(|| "status was not queried".to_owned())
    )))
}

fn flush_dfs_workers_after_target_time_backup(
    runtime: &tokio::runtime::Runtime,
    config: &BackupConfig,
    pd_client: &dyn PdClient,
    cluster_backup_meta: &ClusterBackupMeta,
) -> Result<()> {
    ensure_no_missing_commit_record_for_target_time_backup(cluster_backup_meta)?;
    let expected_store_ids = cluster_backup_meta
        .stores
        .iter()
        .map(|store| store.store_id)
        .collect::<BTreeSet<_>>();
    if expected_store_ids.is_empty() {
        return Ok(());
    }

    runtime.block_on(flush_dfs_workers_after_target_time_backup_async(
        config,
        pd_client,
        &expected_store_ids,
    ))
}

fn ensure_no_missing_commit_record_for_target_time_backup(
    cluster_backup_meta: &ClusterBackupMeta,
) -> Result<()> {
    let stores = cluster_backup_meta
        .get_stores()
        .iter()
        .filter_map(|store| store.has_missing_commit_record.then_some(store.store_id))
        .collect::<Vec<_>>();
    if stores.is_empty() {
        return Ok(());
    }
    Err(Error::BackupError(format!(
        "target-time backup has missing commit record on stores: {stores:?}"
    )))
}

async fn flush_dfs_workers_after_target_time_backup_async(
    config: &BackupConfig,
    pd_client: &dyn PdClient,
    expected_store_ids: &BTreeSet<u64>,
) -> Result<()> {
    let security_mgr = pd_client.get_security_mgr();
    let client = security_mgr.http_client(hyper::Client::builder())?;
    let start_time = Instant::now_coarse();
    let mut last_status = None;
    let mut flushed_store_ids = BTreeSet::new();

    while let Some(remaining) = remaining_timeout(start_time, config.timeout.0) {
        let stores = match get_all_stores_except_tiflash(pd_client) {
            Ok(stores) => stores,
            Err(err) => {
                last_status = Some(err.to_string());
                tokio::time::sleep(DFS_WORKER_READY_RETRY_INTERVAL.min(remaining)).await;
                continue;
            }
        };
        let (pending_stores, missing_store_ids) =
            pending_target_time_backup_stores(expected_store_ids, stores, &flushed_store_ids);
        if pending_stores.is_empty() && missing_store_ids.is_empty() {
            info!("flushed DFS workers after target-time backup";
                "stores" => ?expected_store_ids,
                "flushed_store_ids" => ?flushed_store_ids);
            return Ok(());
        }

        let request_timeout = dfs_worker_request_timeout(config.timeout.0, remaining);
        let security_mgr = security_mgr.as_ref();
        let client = &client;
        let results = future::join_all(pending_stores.iter().map(|store| async move {
            (
                store.id,
                flush_dfs_worker(store, security_mgr, client, request_timeout).await,
            )
        }))
        .await;

        let mut all_flushed = missing_store_ids.is_empty();
        let mut statuses = Vec::with_capacity(results.len() + missing_store_ids.len());
        for store_id in missing_store_ids {
            statuses.push(format!("{store_id}: store not found"));
        }
        for (store_id, res) in results {
            match res {
                Ok(()) => {
                    flushed_store_ids.insert(store_id);
                    statuses.push(format!("{store_id}: flushed"));
                }
                Err(err) => {
                    all_flushed = false;
                    statuses.push(format!("{store_id}: {err}"));
                }
            }
        }
        if all_flushed {
            info!("flushed DFS workers after target-time backup";
                "stores" => ?expected_store_ids,
                "flushed_store_ids" => ?flushed_store_ids);
            return Ok(());
        }

        last_status = Some(format!("{statuses:?}"));
        tokio::time::sleep(DFS_WORKER_READY_RETRY_INTERVAL.min(remaining)).await;
    }

    Err(Error::BackupError(format!(
        "timed out flushing DFS workers after backup: {}",
        last_status.unwrap_or_else(|| "flush was not requested".to_owned())
    )))
}

fn pending_target_time_backup_stores(
    expected_store_ids: &BTreeSet<u64>,
    stores: Vec<Store>,
    completed_store_ids: &BTreeSet<u64>,
) -> (Vec<Store>, Vec<u64>) {
    let mut pending_stores = Vec::new();
    let mut current_pending_store_ids = BTreeSet::new();
    for store in stores {
        if !expected_store_ids.contains(&store.id) || completed_store_ids.contains(&store.id) {
            continue;
        }
        current_pending_store_ids.insert(store.id);
        pending_stores.push(store);
    }

    let missing_store_ids = expected_store_ids
        .iter()
        .copied()
        .filter(|store_id| {
            !completed_store_ids.contains(store_id) && !current_pending_store_ids.contains(store_id)
        })
        .collect();

    (pending_stores, missing_store_ids)
}

fn disable_dfs_workers_after_target_time_backup(
    runtime: &tokio::runtime::Runtime,
    config: &BackupConfig,
    pd_client: &dyn PdClient,
    store_ids: &BTreeSet<u64>,
) -> Result<()> {
    runtime.block_on(async {
        let security_mgr = pd_client.get_security_mgr();
        let client = security_mgr.http_client(hyper::Client::builder())?;
        set_current_dfs_workers_enabled_for_target_time_backup(
            config,
            pd_client,
            security_mgr.as_ref(),
            &client,
            false,
            store_ids,
        )
        .await
    })
}

async fn set_current_dfs_workers_enabled_for_target_time_backup(
    config: &BackupConfig,
    pd_client: &dyn PdClient,
    security_mgr: &SecurityManager,
    client: &HttpClient,
    enabled: bool,
    target_store_ids: &BTreeSet<u64>,
) -> Result<()> {
    if target_store_ids.is_empty() {
        return Ok(());
    }
    let start_time = Instant::now_coarse();
    let mut last_status = None;
    let mut updated_store_ids = BTreeSet::new();

    while let Some(remaining) = remaining_timeout(start_time, config.timeout.0) {
        let stores = match get_all_stores_except_tiflash(pd_client) {
            Ok(stores) => stores,
            Err(err) => {
                last_status = Some(err.to_string());
                tokio::time::sleep(DFS_WORKER_READY_RETRY_INTERVAL.min(remaining)).await;
                continue;
            }
        };
        let (pending_stores, missing_store_ids) =
            pending_target_time_backup_stores(target_store_ids, stores, &updated_store_ids);
        if pending_stores.is_empty() && missing_store_ids.is_empty() {
            info!("set DFS workers state for target-time backup";
                "enabled" => enabled,
                "target_store_ids" => ?target_store_ids,
                "updated_store_ids" => ?updated_store_ids);
            return Ok(());
        }

        let request_timeout = dfs_worker_request_timeout(config.timeout.0, remaining);
        let results = future::join_all(pending_stores.iter().map(|store| async move {
            (
                store.id,
                set_dfs_worker_enabled(store, security_mgr, client, enabled, request_timeout).await,
            )
        }))
        .await;

        let mut all_updated = missing_store_ids.is_empty();
        let mut statuses = Vec::with_capacity(results.len() + missing_store_ids.len());
        for store_id in missing_store_ids {
            statuses.push(format!("{store_id}: store not found"));
        }
        for (store_id, res) in results {
            match res {
                Ok(()) => {
                    updated_store_ids.insert(store_id);
                    statuses.push(format!("{store_id}: updated"));
                }
                Err(err) => {
                    all_updated = false;
                    statuses.push(format!("{store_id}: {err}"));
                }
            }
        }
        if all_updated {
            info!("set DFS workers state for target-time backup";
                "enabled" => enabled,
                "target_store_ids" => ?target_store_ids,
                "updated_store_ids" => ?updated_store_ids);
            return Ok(());
        }

        last_status = Some(format!("{statuses:?}"));
        tokio::time::sleep(DFS_WORKER_READY_RETRY_INTERVAL.min(remaining)).await;
    }

    Err(Error::BackupError(format!(
        "timed out setting DFS workers enabled={enabled}: {}",
        last_status.unwrap_or_else(|| "request was not sent".to_owned())
    )))
}

async fn set_dfs_worker_enabled(
    store: &Store,
    security_mgr: &SecurityManager,
    client: &HttpClient,
    enabled: bool,
    timeout: Duration,
) -> Result<()> {
    let uri = security_mgr
        .build_uri(format!("{}/config", store.status_address))
        .map_err(|err| {
            Error::BackupError(format!(
                "failed to build config URI for store {}: {}",
                store.id, err
            ))
        })?;
    let request = Request::post(uri)
        .body(Body::from(
            serde_json::to_vec(&serde_json::json!({"rfengine.lightweight-backup": enabled}))
                .unwrap(),
        ))
        .map_err(|err| {
            Error::BackupError(format!(
                "failed to build config request for store {}: {}",
                store.id, err
            ))
        })?;
    send_request_to_store(request, store, client, timeout).await?;
    Ok(())
}

async fn get_dfs_worker_status(
    store: &Store,
    security_mgr: &SecurityManager,
    client: &HttpClient,
    timeout: Duration,
) -> Result<rfengine::service_worker::DfsWorkerStatus> {
    let uri = security_mgr
        .build_uri(format!("{}/rfengine/dfs_worker", store.status_address))
        .map_err(|err| {
            Error::BackupError(format!(
                "failed to build DFS worker status URI for store {}: {}",
                store.id, err
            ))
        })?;
    let request = Request::get(uri).body(Body::empty()).map_err(|err| {
        Error::BackupError(format!(
            "failed to build DFS worker status request for store {}: {}",
            store.id, err
        ))
    })?;
    let (_, body) = send_request_to_store(request, store, client, timeout).await?;
    serde_json::from_slice(&body).map_err(|err| {
        Error::BackupError(format!(
            "failed to decode DFS worker status for store {}: {}",
            store.id, err
        ))
    })
}

async fn flush_dfs_worker(
    store: &Store,
    security_mgr: &SecurityManager,
    client: &HttpClient,
    timeout: Duration,
) -> Result<()> {
    let uri = security_mgr
        .build_uri(format!("{}/rfengine/flush_wal", store.status_address))
        .map_err(|err| {
            Error::BackupError(format!(
                "failed to build DFS worker flush URI for store {}: {}",
                store.id, err
            ))
        })?;
    let request = Request::post(uri).body(Body::empty()).map_err(|err| {
        Error::BackupError(format!(
            "failed to build DFS worker flush request for store {}: {}",
            store.id, err
        ))
    })?;
    send_request_to_store(request, store, client, timeout).await?;
    Ok(())
}

fn dfs_worker_status_ready(status: &rfengine::service_worker::DfsWorkerStatus) -> bool {
    status.enabled && status.running && status.healthy
}

fn dfs_worker_request_timeout(configured_timeout: Duration, remaining: Duration) -> Duration {
    let half_timeout = configured_timeout / 2;
    if half_timeout.is_zero() {
        remaining
    } else {
        remaining.min(half_timeout)
    }
}

fn store_backup_request_timeout(config: &BackupConfig, force_backup_ts_barrier: bool) -> Duration {
    let backup_timeout = config.timeout.0 / 2;
    if force_backup_ts_barrier {
        config
            .backup_ts_wait_timeout
            .0
            .saturating_add(backup_timeout)
            .saturating_add(BACKUP_TS_WAIT_REQUEST_TIMEOUT_MARGIN)
    } else {
        backup_timeout
    }
}

fn store_backup_retry_timeout(config: &BackupConfig, force_backup_ts_barrier: bool) -> Duration {
    if force_backup_ts_barrier {
        config
            .timeout
            .0
            .saturating_add(config.backup_ts_wait_timeout.0)
            .saturating_add(BACKUP_TS_WAIT_REQUEST_TIMEOUT_MARGIN)
    } else {
        config.timeout.0
    }
}

fn remaining_timeout(start_time: Instant, timeout: Duration) -> Option<Duration> {
    timeout
        .checked_sub(start_time.saturating_elapsed())
        .filter(|remaining| !remaining.is_zero())
}

// return backup file key(full path) and ClusterBackupMeta
pub fn backup_cluster(
    config: BackupConfig,
    backup_type: BackupType,
    name: String,
    pd_client: &dyn PdClient,
    last_backup_meta: Option<ClusterBackupMeta>,
) -> Result<(String, ClusterBackupMeta)> {
    let backup_ts = get_backup_ts(pd_client)?;
    let ret = backup_cluster_with_ts(
        config,
        backup_type,
        name,
        pd_client,
        backup_ts,
        last_backup_meta,
    )?;
    // Incremental backup keeps running in production env, so we only update service
    // safepoint when backup succeed. Therefore the first backup cannot be used as
    // we don't set safepoint before backup for logical simplicity.
    update_service_safe_point(pd_client, backup_ts)?;
    Ok(ret)
}

pub fn backup_cluster_with_ts(
    config: BackupConfig,
    backup_type: BackupType,
    name: String,
    pd_client: &dyn PdClient,
    backup_ts: u64,
    last_backup_meta: Option<ClusterBackupMeta>,
) -> Result<(String, ClusterBackupMeta)> {
    backup_cluster_with_ts_and_pd_meta_provider(
        config,
        backup_type,
        name,
        pd_client,
        backup_ts,
        last_backup_meta,
        None,
    )
}

pub fn backup_cluster_with_ts_and_pd_meta_provider(
    config: BackupConfig,
    backup_type: BackupType,
    name: String,
    pd_client: &dyn PdClient,
    backup_ts: u64,
    last_backup_meta: Option<ClusterBackupMeta>,
    pd_meta_provider: Option<&dyn PdMetaProvider>,
) -> Result<(String, ClusterBackupMeta)> {
    let runtime = new_backup_runtime();
    backup_cluster_with_ts_inner(
        &runtime,
        config,
        backup_type,
        name,
        pd_client,
        backup_ts,
        last_backup_meta,
        BackupClusterOptions {
            pd_meta_provider,
            ..Default::default()
        },
    )
}

fn backup_cluster_with_ts_inner(
    runtime: &tokio::runtime::Runtime,
    config: BackupConfig,
    backup_type: BackupType,
    name: String,
    pd_client: &dyn PdClient,
    backup_ts: u64,
    last_backup_meta: Option<ClusterBackupMeta>,
    options: BackupClusterOptions<'_>,
) -> Result<(String, ClusterBackupMeta)> {
    let begin = Instant::now();
    let mut stores = get_all_stores_except_tiflash(pd_client)?;
    let cluster_id = pd_client.get_cluster_id()?;

    let dfs_conf = config.dfs.clone();
    let dfs = new_dfs_from_config(dfs_conf);
    let mut cluster_backup_meta = ClusterBackupMeta::new();
    let last_backup_meta = if matches!(
        backup_type,
        BackupType::Incremental | BackupType::Lightweight
    ) {
        last_backup_meta.or_else(|| {
            match runtime.block_on(get_latest_backup_meta(dfs.as_ref(), cluster_id)) {
                Ok(latest) => Some(latest),
                Err(err) => {
                    warn!("get latest backup meta failed"; "err" => ?err);
                    None
                }
            }
        })
    } else {
        None
    };
    if let Some(mut last_backup_meta) = last_backup_meta {
        // Incremental backup of keyspace meta.
        cluster_backup_meta.set_meta_revision(last_backup_meta.meta_revision);
        cluster_backup_meta.set_keyspace_meta(last_backup_meta.take_keyspace_meta());
    }
    cluster_backup_meta.set_backup_ts(backup_ts);
    cluster_backup_meta.set_cluster_id(cluster_id);
    cluster_backup_meta.set_is_lightweight(true);

    runtime.block_on(backup_pd_keyspace_meta(
        &config,
        &mut cluster_backup_meta,
        options.pd_meta_provider,
    ))?;

    let start_time = Instant::now_coarse();
    let mut bo = backoff::ExponentialBackoff::new(
        Duration::from_secs(1),
        Duration::from_secs(10),
        usize::MAX,
    );
    let retry_timeout = store_backup_retry_timeout(&config, options.force_backup_ts_barrier);
    let tolerated_err_stores = loop {
        match runtime.block_on(backup_stores(
            &config,
            backup_ts,
            pd_client,
            stores.clone(),
            store_backup_request_timeout(&config, options.force_backup_ts_barrier),
            &mut cluster_backup_meta,
            options.force_backup_ts_barrier,
        )) {
            Ok(tolerated_err_stores) => {
                break tolerated_err_stores;
            }
            Err(err) => {
                if start_time.saturating_elapsed() > retry_timeout {
                    return Err(err);
                }
                let next_delay = bo.next_delay();
                if next_delay.is_err() {
                    return Err(err);
                }
                if let Error::BackupErrorOnStores(_, missing_stores) = err {
                    stores = missing_stores;
                }
                std::thread::sleep(next_delay.unwrap());
            }
        }
    };

    if let Some(post_store_backup_hook) = options.post_store_backup_hook {
        post_store_backup_hook(runtime, &config, pd_client, &cluster_backup_meta)?;
    }

    let alloc_id = pd_client.alloc_id()?;
    let safe_ts = runtime.block_on(pd_client.get_gc_safe_point())?;
    if safe_ts > backup_ts {
        return Err(Error::TsError(safe_ts, backup_ts));
    }
    cluster_backup_meta.set_alloc_id(alloc_id);
    cluster_backup_meta.set_safe_ts(safe_ts);
    cluster_backup_meta.set_tolerated_err(tolerated_err_stores.len() as u32);
    cluster_backup_meta
        .set_tolerated_err_stores(tolerated_err_stores.into_iter().map(|s| s.id).collect());

    let backup_key = backup_file_full_path(dfs.get_prefix(), name, Some(backup_ts));
    let backup_data = Bytes::from(cluster_backup_meta.write_to_bytes().unwrap());
    runtime
        .block_on(dfs.put_object(backup_key.clone(), backup_data, backup_key.clone()))
        .map_err(|err| {
            error!("failed to write cluster backup meta";
                "backup" => &backup_key,
                "err" => ?err);
            Error::DfsError(err)
        })?;

    let stores_has_missing_commit_record = cluster_backup_meta
        .get_stores()
        .iter()
        .filter_map(|s| s.has_missing_commit_record.then_some(s.store_id))
        .collect::<Vec<_>>();
    if !stores_has_missing_commit_record.is_empty() {
        NATIVE_BR_BACKUP_MISSING_COMMIT_RECORD.inc();
        warn!("backup cluster: has missing commit record";
            "backup" => &backup_key, "stores" => ?stores_has_missing_commit_record);
    }

    info!(
        "cluster backup cluster_id:{}, backup_ts:{}, alloc_id:{}, safe_ts:{}, num_stores:{}, tolerance_errors:{}, path:{}",
        cluster_backup_meta.cluster_id,
        cluster_backup_meta.backup_ts,
        cluster_backup_meta.alloc_id,
        cluster_backup_meta.safe_ts,
        cluster_backup_meta.get_stores().len(),
        cluster_backup_meta.get_tolerated_err(),
        backup_key,
    );
    info!("backup done"; "takes" => ?begin.saturating_elapsed(), "backup_type" => ?backup_type);
    Ok((backup_key, cluster_backup_meta))
}

async fn backup_stores(
    config: &BackupConfig,
    backup_ts: u64,
    pd_client: &dyn PdClient,
    stores: Vec<Store>,
    timeout: Duration,
    cluster_backup_meta: &mut ClusterBackupMeta,
    force_backup_ts_barrier: bool,
) -> Result<Vec<Store> /* tolerated_err_stores */> {
    // Target-time base backups must stay strict even if an internal caller
    // bypasses the public entry point that rejects tolerated store failures.
    let tolerate_err = if force_backup_ts_barrier {
        0
    } else {
        config.tolerate_err
    };
    let mut tasks = tokio::task::JoinSet::new();
    let cluster_id = cluster_backup_meta.cluster_id;
    debug_assert!(cluster_id > 0);
    for store in stores {
        let rf_config = get_rf_backup_config(
            cluster_id,
            store.id,
            backup_ts,
            config,
            force_backup_ts_barrier,
        );
        let security_mgr = pd_client.get_security_mgr();
        let task = async move {
            let res = backup_store(rf_config, &store, &security_mgr, timeout).await;
            (store, res)
        };
        tasks.spawn(task);
    }

    let mut error_stores = vec![];
    let mut errors = vec![];
    while let Some(res) = tasks.join_next().await {
        let (store, res) =
            res.map_err(|e| Error::BackupError(format!("backup stores: join task failed: {e:?}")))?;
        match res {
            Ok(store_backup_meta) => {
                if force_backup_ts_barrier && store_backup_meta.has_missing_commit_record {
                    let err = Error::BackupError(format!(
                        "store {} reported missing commit records after forced backup-ts barrier",
                        store.id
                    ));
                    warn!("backup store returned invalid meta"; "store" => store.id, "err" => ?err);
                    error_stores.push(store);
                    errors.push(err);
                } else {
                    merge_store_backup_meta(cluster_backup_meta, store_backup_meta);
                }
            }
            Err(err) => {
                warn!("backup store failed"; "store" => store.id, "err" => ?err);
                error_stores.push(store);
                errors.push(err);
            }
        }
    }

    let stores = get_all_stores_except_tiflash(pd_client)?;
    if let Err(missing_stores) = check_backup_meta_intact(cluster_backup_meta, stores) {
        for store in missing_stores {
            if !error_stores.iter().any(|s| s.id == store.id) {
                error_stores.push(store);
            }
        }
    }

    if error_stores.is_empty() {
        Ok(error_stores)
    } else {
        let store_ids = error_stores.iter().map(|s| s.id).collect::<Vec<_>>();
        if error_stores.len() <= tolerate_err {
            info!("backup stores: tolerated error: {}", error_stores.len();
                "error_stores" => ?store_ids, "errors" => ?errors);
            Ok(error_stores)
        } else {
            warn!("backup stores: not intact"; "error_stores" => ?store_ids, "errors" => ?errors);
            Err(Error::BackupErrorOnStores(errors, error_stores))
        }
    }
}

async fn backup_store(
    config: rfengine::BackupConfig,
    store: &Store,
    security_mgr: &SecurityManager,
    timeout: Duration,
) -> Result<StoreBackupMeta> {
    fail_point!("native_br::backup_store");

    let uri = security_mgr
        .build_uri(format!("{}/rfengine/backup", &store.status_address))
        .unwrap();
    info!("Start backup store with config {:?}", config);
    let json_string = serde_json::to_string(&config).unwrap();
    let req = Request::post(uri.clone())
        .body(Body::from(json_string.clone()))
        .unwrap();
    let client = security_mgr.http_client(hyper::Client::builder())?;
    let res = match send_request_to_store(req, store, &client, timeout).await {
        Ok((_, resp)) => {
            let mut store_backup_meta = StoreBackupMeta::default();
            store_backup_meta.merge_from_bytes(&resp).unwrap();
            Ok(store_backup_meta)
        }
        Err(Error::HttpError(_, err_msg))
            if err_msg.contains(rfengine::RFENGINE_DFS_WORKER_UNHEALTHY_ERR_MSG) =>
        {
            Err(Error::RfengineDfsWorkerUnhealthy(err_msg))
        }
        Err(e) => Err(e),
    };

    fail_point!("native_br::backup_store::ret");
    res
}

fn merge_store_backup_meta(
    cluster_backup_meta: &mut ClusterBackupMeta,
    store_backup_meta: StoreBackupMeta,
) {
    // remove the old one and add the new one.
    if let Some(index) = cluster_backup_meta
        .stores
        .iter()
        .position(|s| s.store_id == store_backup_meta.store_id)
    {
        cluster_backup_meta.stores.remove(index);
    }
    cluster_backup_meta.mut_stores().push(store_backup_meta);
}

fn get_rf_backup_config(
    cluster_id: u64,
    store_id: u64,
    backup_ts: u64,
    cfg: &BackupConfig,
    force_backup_ts_barrier: bool,
) -> rfengine::BackupConfig {
    let backup_ts_opt =
        (force_backup_ts_barrier || !cfg.backup_delay.is_zero()).then_some(backup_ts);
    rfengine::BackupConfig {
        cluster_id,
        store_id,
        wal_epoch: 0,
        start_offset: 0,
        lightweight: true,
        backup_ts: backup_ts_opt,
        backup_ts_wait_secs: Some(cfg.backup_ts_wait_timeout.0.as_secs()),
        backup_ts_ttl_secs: Some(cfg.backup_ts_ttl.0.as_secs()),
        force_backup_ts_barrier,
    }
}

fn check_backup_meta_intact(
    backup_meta: &ClusterBackupMeta,
    stores: Vec<Store>,
) -> std::result::Result<(), Vec<Store> /* missing_stores */> {
    let missing_stores = stores
        .into_iter()
        .filter(|s| {
            !backup_meta
                .stores
                .iter()
                .any(|s_meta| s_meta.store_id == s.id)
        })
        .collect::<Vec<_>>();
    if missing_stores.is_empty() {
        Ok(())
    } else {
        Err(missing_stores)
    }
}

pub fn need_full_backup(err: &Error) -> bool {
    matches!(err, Error::TopoChanged(_) | Error::MetaNotFound(_))
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct BackupConfig {
    pub pd: pd_client::Config,
    pub security: SecurityConfig,
    pub dfs: DFSConfig,
    // When `force_backup_ts_barrier` is used, tolerated store failures are
    // forced to 0 regardless of this value.
    pub tolerate_err: usize,
    pub timeout: ReadableDuration,
    pub backup_delay: ReadableDuration,
    pub backup_ts_wait_timeout: ReadableDuration,
    pub backup_ts_ttl: ReadableDuration,
    pub backup_pd_meta_watch_cache_enabled: bool,
    pub backup_pd_meta_watch_cache_progress_timeout: ReadableDuration,
    #[cfg(feature = "testexport")]
    pub skip_keyspace_meta: bool,
}

impl Default for BackupConfig {
    fn default() -> Self {
        Self {
            pd: pd_client::Config::default(),
            security: SecurityConfig::default(),
            dfs: DFSConfig::default(),
            tolerate_err: 0,
            timeout: ReadableDuration::secs(30),
            backup_delay: ReadableDuration::ZERO,
            backup_ts_wait_timeout: BACKUP_TS_WAIT_TIMEOUT_DEFAULT,
            backup_ts_ttl: BACKUP_TS_TTL_DEFAULT,
            backup_pd_meta_watch_cache_enabled: false,
            backup_pd_meta_watch_cache_progress_timeout: ReadableDuration::secs(2),
            #[cfg(feature = "testexport")]
            skip_keyspace_meta: false,
        }
    }
}

/// Incremental Backup ID, name, and S3 path
///
/// Backup ID (`backup_id`) is the UNIX timestamp when the backup is created.
///
/// Backup Name is in the format of "YYYYmmdd/HHMMSS.meta", in which "YYYYmmdd"
/// & "HHMMSS" are the UTC data & time respectively, when the backup is created.
///
/// Backup S3 path is `/<s3_prefix>/backup/{{backup_name}}`.
///
/// Manual backups without name also follow this rule.

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IncrementalBackupFile {
    name: String,
    created_at: DateTime<Utc>,
}

impl IncrementalBackupFile {
    pub fn from_datetime(utc: DateTime<Utc>) -> Self {
        let name = Self::generate_name_from_utc(&utc);
        Self {
            name,
            created_at: utc,
        }
    }

    pub fn from_backup_ts(backup_ts: u64) -> Self {
        let physical_seconds = TimeStamp::from(backup_ts).physical() / 1000; // Unit of physical is millisecond.
        let datetime = NaiveDateTime::from_timestamp_opt(physical_seconds as i64, 0).unwrap();
        let utc = DateTime::<Utc>::from_naive_utc_and_offset(datetime, Utc);
        Self::from_datetime(utc)
    }

    pub fn try_from_full_path(path: &str) -> Option<Self> {
        lazy_static::lazy_static! {
            static ref RE: Regex = Regex::new(r"/backup/([0-9]{8})/([0-9]{6})\.meta$").unwrap();
        }
        let caps = RE.captures(path)?;
        let date = NaiveDate::parse_from_str(&caps[1], INCREMENTAL_BACKUP_FOLDER_FORMAT).ok()?;
        let time = NaiveTime::parse_from_str(&caps[2], INCREMENTAL_BACKUP_FILE_NAME_FORMAT).ok()?;
        let datetime = NaiveDateTime::new(date, time);
        let utc = DateTime::<Utc>::from_naive_utc_and_offset(datetime, Utc);
        Some(Self::from_datetime(utc))
    }

    pub fn from_id(backup_id: u64) -> Self {
        let datetime = NaiveDateTime::from_timestamp_opt(backup_id as i64, 0).unwrap();
        let utc = DateTime::<Utc>::from_naive_utc_and_offset(datetime, Utc);
        Self::from_datetime(utc)
    }

    pub fn id(&self) -> u64 {
        self.created_at.timestamp() as u64
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn into_name(self) -> String {
        self.name
    }

    pub fn created_at(&self) -> &DateTime<Utc> {
        &self.created_at
    }

    // `/<s3_prefix>/backup/{{backup_name}}`
    pub fn full_path(&self, s3_prefix: &str) -> String {
        Path::new(s3_prefix)
            .join("backup")
            .join(&self.name)
            .to_str()
            .unwrap()
            .to_string()
    }

    fn generate_name_from_utc(utc: &DateTime<Utc>) -> String {
        format!(
            "{}/{}.meta",
            utc.format(INCREMENTAL_BACKUP_FOLDER_FORMAT),
            utc.format(INCREMENTAL_BACKUP_FILE_NAME_FORMAT)
        )
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, convert::Infallible, net::TcpListener};

    use chrono::{DateTime, NaiveDateTime, Utc};
    use hyper::{
        Response, Server,
        service::{make_service_fn, service_fn},
    };
    use rfenginepb::{ChangeSet, ClusterBackupMeta, StoreBackupMeta, WalChunk};
    use security::GetSecurityManager;
    use test_cloud_server::oss::prepare_dfs;
    use test_pd_client::TestPdClient;

    use super::*;
    use crate::pd_meta::PdMetaSnapshot;

    struct EmptyPdMetaProvider;

    impl PdMetaProvider for EmptyPdMetaProvider {
        fn snapshot(&self, _timeout: Duration) -> Result<PdMetaSnapshot> {
            Ok(PdMetaSnapshot {
                revision: 1,
                kvs: HashMap::new(),
            })
        }
    }

    fn store_with_id(store_id: u64) -> Store {
        Store {
            id: store_id,
            ..Default::default()
        }
    }

    fn dfs_worker_status(enabled: bool) -> rfengine::service_worker::DfsWorkerStatus {
        rfengine::service_worker::DfsWorkerStatus {
            enabled,
            running: enabled,
            healthy: enabled,
        }
    }

    fn bootstrapped_test_pd_client(cluster_id: u64) -> TestPdClient {
        let pd_client = TestPdClient::new(cluster_id, false);
        pd_client.set_bootstrap(true);
        pd_client
    }

    fn backup_ts_for_test() -> u64 {
        TimeStamp::compose(1_000, 0).into_inner()
    }

    fn fail_after_store_backup(
        _runtime: &tokio::runtime::Runtime,
        _config: &BackupConfig,
        _pd_client: &dyn PdClient,
        _cluster_backup_meta: &ClusterBackupMeta,
    ) -> Result<()> {
        Err(Error::BackupError(
            "injected post-store hook failure".to_owned(),
        ))
    }

    fn spawn_store_backup_server(
        store_meta: StoreBackupMeta,
    ) -> (
        Store,
        tokio::sync::oneshot::Sender<()>,
        tokio::task::JoinHandle<std::result::Result<(), hyper::Error>>,
    ) {
        let store_id = store_meta.store_id;
        let body = Bytes::from(store_meta.write_to_bytes().unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let make_service = make_service_fn(move |_| {
            let body = body.clone();
            async move {
                Ok::<_, Infallible>(service_fn(move |_req| {
                    let body = body.clone();
                    async move {
                        Ok::<_, Infallible>(
                            Response::builder()
                                .header("content-type", "application/protobuf")
                                .body(Body::from(body))
                                .unwrap(),
                        )
                    }
                }))
            }
        });
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        let server = Server::from_tcp(listener)
            .unwrap()
            .serve(make_service)
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.await;
            });
        let handle = tokio::spawn(server);
        let store = Store {
            id: store_id,
            status_address: addr.to_string(),
            ..Default::default()
        };
        (store, shutdown_tx, handle)
    }

    #[test]
    fn test_target_time_backup_dfs_worker_state_tracks_initially_disabled_stores() {
        let mut state = TargetTimeBackupDfsWorkerState::default();
        state.record_dfs_worker_status(1, &dfs_worker_status(false));
        state.record_dfs_worker_status(2, &dfs_worker_status(true));
        state.record_dfs_worker_status(1, &dfs_worker_status(true));

        assert_eq!(state.initially_disabled_store_ids(), BTreeSet::from([1]));
    }

    #[test]
    fn test_pending_target_time_backup_stores_skips_completed_store() {
        let expected_store_ids = [1, 2].into_iter().collect::<BTreeSet<_>>();
        let completed_store_ids = [1].into_iter().collect::<BTreeSet<_>>();

        let (pending, missing) = pending_target_time_backup_stores(
            &expected_store_ids,
            vec![store_with_id(1), store_with_id(2), store_with_id(3)],
            &completed_store_ids,
        );

        assert_eq!(
            pending.iter().map(|store| store.id).collect::<Vec<_>>(),
            vec![2]
        );
        assert!(missing.is_empty());
    }

    #[test]
    fn test_pending_target_time_backup_stores_reports_missing_incomplete_store() {
        let expected_store_ids = [1, 2].into_iter().collect::<BTreeSet<_>>();
        let completed_store_ids = [1].into_iter().collect::<BTreeSet<_>>();

        let (pending, missing) = pending_target_time_backup_stores(
            &expected_store_ids,
            Vec::new(),
            &completed_store_ids,
        );

        assert!(pending.is_empty());
        assert_eq!(missing, vec![2]);
    }

    #[test]
    fn test_pending_target_time_backup_stores_allows_completed_store_to_disappear() {
        let expected_store_ids = [1].into_iter().collect::<BTreeSet<_>>();
        let completed_store_ids = [1].into_iter().collect::<BTreeSet<_>>();

        let (pending, missing) = pending_target_time_backup_stores(
            &expected_store_ids,
            Vec::new(),
            &completed_store_ids,
        );

        assert!(pending.is_empty());
        assert!(missing.is_empty());
    }

    #[test]
    fn test_ensure_no_missing_commit_record_for_target_time_backup() {
        let mut cluster_meta = ClusterBackupMeta::new();
        let mut store_meta = StoreBackupMeta::new();
        store_meta.set_store_id(1);
        cluster_meta.mut_stores().push(store_meta);

        ensure_no_missing_commit_record_for_target_time_backup(&cluster_meta).unwrap();

        let mut store_meta = StoreBackupMeta::new();
        store_meta.set_store_id(2);
        store_meta.set_has_missing_commit_record(true);
        cluster_meta.mut_stores().push(store_meta);

        let err = ensure_no_missing_commit_record_for_target_time_backup(&cluster_meta)
            .expect_err("missing commit record should fail target-time backup");
        match err {
            Error::BackupError(msg) => assert!(msg.contains('2'), "{msg}"),
            err => panic!("unexpected error: {err:?}"),
        }
    }

    #[test]
    fn test_partial_success_error_message_contains_path_and_detail() {
        let err = Error::BackupPartialSuccess {
            backup_path: "backup/target/meta".to_owned(),
            detail: TARGET_TIME_BACKUP_DFS_WORKER_RESTORE_ERR_DETAIL.to_owned(),
        };
        let err_msg = err.to_string();

        assert!(err_msg.contains("backup/target/meta"));
        assert!(err_msg.contains(TARGET_TIME_BACKUP_DFS_WORKER_RESTORE_ERR_DETAIL));
    }

    #[tokio::test]
    async fn test_restore_dfs_worker_reports_missing_target_store() {
        let pd_client = bootstrapped_test_pd_client(1);
        let security_mgr = pd_client.get_security_mgr();
        let client = security_mgr.http_client(hyper::Client::builder()).unwrap();
        let config = BackupConfig {
            timeout: ReadableDuration::millis(10),
            ..Default::default()
        };
        let target_store_ids = [1].into_iter().collect::<BTreeSet<_>>();

        let err = set_current_dfs_workers_enabled_for_target_time_backup(
            &config,
            &pd_client,
            security_mgr.as_ref(),
            &client,
            false,
            &target_store_ids,
        )
        .await
        .expect_err("missing target store should fail DFS worker restore");

        match err {
            Error::BackupError(msg) => assert!(msg.contains("store not found"), "{msg}"),
            err => panic!("unexpected error: {err:?}"),
        }
    }

    #[test]
    fn test_backup_cluster_returns_dfs_error_when_meta_write_fails() {
        let (_temp_dir, mut oss, mut dfs_config) = prepare_dfs("test_backup_meta_write_failure_");
        dfs_config.read_only = true;
        let pd_client = bootstrapped_test_pd_client(1);
        let runtime = new_backup_runtime();
        let config = BackupConfig {
            dfs: dfs_config,
            ..Default::default()
        };

        let err = backup_cluster_with_ts_inner(
            &runtime,
            config,
            BackupType::Full,
            String::new(),
            &pd_client,
            backup_ts_for_test(),
            None,
            BackupClusterOptions {
                pd_meta_provider: Some(&EmptyPdMetaProvider),
                ..Default::default()
            },
        )
        .expect_err("read-only DFS should fail metadata publication");

        match err {
            Error::DfsError(kvengine::dfs::Error::ReadOnly) => {}
            err => panic!("unexpected error: {err:?}"),
        }
        oss.shutdown();
    }

    #[test]
    fn test_backup_cluster_does_not_publish_meta_when_post_store_hook_fails() {
        let (_temp_dir, mut oss, dfs_config) = prepare_dfs("test_backup_hook_failure_");
        let dfs = new_dfs_from_config(dfs_config.clone());
        let pd_client = bootstrapped_test_pd_client(1);
        let runtime = new_backup_runtime();
        let config = BackupConfig {
            dfs: dfs_config,
            ..Default::default()
        };

        let err = backup_cluster_with_ts_inner(
            &runtime,
            config,
            BackupType::Full,
            String::new(),
            &pd_client,
            backup_ts_for_test(),
            None,
            BackupClusterOptions {
                pd_meta_provider: Some(&EmptyPdMetaProvider),
                post_store_backup_hook: Some(fail_after_store_backup),
                ..Default::default()
            },
        )
        .expect_err("post-store hook failure should abort metadata publication");

        match err {
            Error::BackupError(msg) => assert!(msg.contains("injected post-store hook failure")),
            err => panic!("unexpected error: {err:?}"),
        }
        let (objects, ..) = dfs
            .get_runtime()
            .block_on(dfs.list("", Some("backup/"), None))
            .unwrap();
        assert!(objects.is_empty(), "published objects: {objects:?}");
        oss.shutdown();
    }

    #[tokio::test]
    async fn test_backup_stores_force_barrier_rejects_missing_commit_record() {
        let mut store_meta = StoreBackupMeta::new();
        store_meta.set_store_id(1);
        store_meta.set_has_missing_commit_record(true);
        let (store, shutdown_tx, server) = spawn_store_backup_server(store_meta);
        let pd_client = bootstrapped_test_pd_client(1);
        let config = BackupConfig::default();

        let mut normal_cluster_meta = ClusterBackupMeta::new();
        normal_cluster_meta.set_cluster_id(1);
        let tolerated_err_stores = backup_stores(
            &config,
            backup_ts_for_test(),
            &pd_client,
            vec![store.clone()],
            Duration::from_secs(5),
            &mut normal_cluster_meta,
            false,
        )
        .await
        .unwrap();
        assert!(tolerated_err_stores.is_empty());
        assert_eq!(normal_cluster_meta.stores.len(), 1);
        assert!(normal_cluster_meta.stores[0].has_missing_commit_record);

        let forced_config = BackupConfig {
            tolerate_err: 1,
            ..Default::default()
        };
        let mut forced_cluster_meta = ClusterBackupMeta::new();
        forced_cluster_meta.set_cluster_id(1);
        let err = backup_stores(
            &forced_config,
            backup_ts_for_test(),
            &pd_client,
            vec![store],
            Duration::from_secs(5),
            &mut forced_cluster_meta,
            true,
        )
        .await
        .expect_err("forced backup-ts barrier should reject missing commit records");
        assert!(forced_cluster_meta.stores.is_empty());
        match err {
            Error::BackupErrorOnStores(errors, stores) => {
                assert_eq!(stores.len(), 1);
                assert_eq!(stores[0].id, 1);
                assert!(
                    errors
                        .iter()
                        .any(|err| err.to_string().contains("missing commit records"))
                );
            }
            err => panic!("unexpected error: {err:?}"),
        }
        let _ = shutdown_tx.send(());
        server.await.unwrap().unwrap();
    }

    #[test]
    fn test_merge_store_backup_meta() {
        let mut cluster_meta = ClusterBackupMeta::new();
        let mut store_meta = StoreBackupMeta::new();
        let store_id = 1;
        let wal_chunk_cnt = 3;
        store_meta.set_store_id(store_id);
        store_meta.set_manifest(ChangeSet::default());
        for i in 0..wal_chunk_cnt {
            store_meta.mut_wal_chunks().push(WalChunk {
                epoch: 1,
                start_off: i * 10,
                end_off: i * 20,
                ..Default::default()
            });
        }
        // cluster_meta is empty, store meta has manifest, it is added.
        merge_store_backup_meta(&mut cluster_meta, store_meta.clone());
        assert_eq!(cluster_meta.stores.len(), 1);
        assert_eq!(cluster_meta.stores.last().unwrap().clone(), store_meta);

        // Add a new store meta
        store_meta.set_store_id(store_id + 1);
        merge_store_backup_meta(&mut cluster_meta, store_meta.clone());
        assert_eq!(cluster_meta.stores.len(), 2);
        assert_eq!(cluster_meta.stores.last().unwrap().clone(), store_meta);

        store_meta.set_store_id(store_id);
        for chunk in store_meta.mut_wal_chunks().iter_mut() {
            chunk.epoch = 2;
        }
        // replace the old one.
        merge_store_backup_meta(&mut cluster_meta, store_meta.clone());
        assert_eq!(cluster_meta.stores.len(), 2);
        assert_eq!(cluster_meta.stores.last().unwrap().clone(), store_meta);
    }

    #[test]
    fn test_incremental_backup_file() {
        let datetime =
            NaiveDateTime::parse_from_str("2023-03-21 11:22:33", "%Y-%m-%d %H:%M:%S").unwrap();
        let utc = DateTime::<Utc>::from_naive_utc_and_offset(datetime, Utc);

        let backup = IncrementalBackupFile::from_datetime(utc);
        assert_eq!(backup.name(), "20230321/112233.meta");
        assert_eq!(backup.id(), 1679397753);
        let full_path = backup.full_path("cse-local");
        assert_eq!(&full_path, "cse-local/backup/20230321/112233.meta");
        assert_eq!(
            full_path,
            backup_file_full_path("cse-local".to_owned(), backup.name.to_owned(), None)
        );

        let backup1 = IncrementalBackupFile::try_from_full_path(&full_path).unwrap();
        assert_eq!(backup, backup1);

        let backup2 = IncrementalBackupFile::from_id(backup.id());
        assert_eq!(backup, backup2);

        let backup_ts = TimeStamp::compose(datetime.timestamp_millis() as u64, 0);
        let backup3 = IncrementalBackupFile::from_backup_ts(backup_ts.into_inner());
        assert_eq!(backup, backup3);
    }

    #[test]
    fn test_target_time_backup_ts_retry_interval() {
        let current_ts = TimeStamp::compose(1_000, 0).into_inner();
        let far_target_ts = TimeStamp::compose(61_000, 0).into_inner();
        assert_eq!(
            target_time_backup_ts_retry_interval(current_ts, far_target_ts),
            TARGET_TIME_BACKUP_TS_RETRY_MAX_INTERVAL
        );

        let near_target_ts = TimeStamp::compose(1_500, 0).into_inner();
        assert_eq!(
            target_time_backup_ts_retry_interval(current_ts, near_target_ts),
            Duration::from_millis(500)
        );

        let almost_reached_target_ts = TimeStamp::compose(1_001, 0).into_inner();
        assert_eq!(
            target_time_backup_ts_retry_interval(current_ts, almost_reached_target_ts),
            TARGET_TIME_BACKUP_TS_RETRY_INTERVAL
        );

        let same_physical_target_ts = TimeStamp::compose(1_000, 1).into_inner();
        assert_eq!(
            target_time_backup_ts_retry_interval(current_ts, same_physical_target_ts),
            TARGET_TIME_BACKUP_TS_RETRY_INTERVAL
        );

        let past_target_ts = TimeStamp::compose(999, 0).into_inner();
        assert_eq!(
            target_time_backup_ts_retry_interval(current_ts, past_target_ts),
            TARGET_TIME_BACKUP_TS_RETRY_INTERVAL
        );
    }

    #[test]
    fn test_target_time_backup_rejects_target_outside_gc_safe_point_ttl() {
        let current_ts = TimeStamp::compose(1_000, 0).into_inner();
        let ttl_millis = BACKUP_SERVICE_SAFEPOINT_TTL.as_millis() as u64;

        let past_target_ts = TimeStamp::compose(999, 0).into_inner();
        ensure_target_time_backup_within_gc_safe_point_ttl(current_ts, past_target_ts).unwrap();

        let within_ttl_target_ts = TimeStamp::compose(1_000 + ttl_millis - 1, 0).into_inner();
        ensure_target_time_backup_within_gc_safe_point_ttl(current_ts, within_ttl_target_ts)
            .unwrap();

        let outside_ttl_target_ts = TimeStamp::compose(1_000 + ttl_millis, 0).into_inner();
        let err =
            ensure_target_time_backup_within_gc_safe_point_ttl(current_ts, outside_ttl_target_ts)
                .expect_err("target outside GC safepoint TTL should be rejected");
        match err {
            Error::BackupError(msg) => {
                assert!(msg.contains("too far in the future"), "{msg}");
                assert!(msg.contains("target-time GC safepoint TTL"), "{msg}");
            }
            err => panic!("unexpected error: {err:?}"),
        }
    }

    #[test]
    fn test_get_rf_backup_config_requires_backup_ts_for_target_time_backup() {
        let backup_ts = 42;
        let cfg = BackupConfig::default();

        let normal_backup_config = get_rf_backup_config(1, 2, backup_ts, &cfg, false);
        assert_eq!(normal_backup_config.backup_ts, None);
        assert!(!normal_backup_config.force_backup_ts_barrier);

        let target_time_backup_config = get_rf_backup_config(1, 2, backup_ts, &cfg, true);
        assert_eq!(target_time_backup_config.backup_ts, Some(backup_ts));
        assert!(target_time_backup_config.force_backup_ts_barrier);
    }

    #[test]
    fn test_get_rf_backup_config_keeps_backup_delay_barrier() {
        let backup_ts = 42;
        let cfg = BackupConfig {
            backup_delay: ReadableDuration::secs(1),
            ..Default::default()
        };

        let backup_config = get_rf_backup_config(1, 2, backup_ts, &cfg, false);
        assert_eq!(backup_config.backup_ts, Some(backup_ts));
        assert!(!backup_config.force_backup_ts_barrier);
    }

    #[test]
    fn test_store_backup_request_timeout_includes_backup_ts_wait_for_force_barrier() {
        let cfg = BackupConfig {
            timeout: ReadableDuration::secs(30),
            backup_ts_wait_timeout: ReadableDuration::secs(20),
            ..Default::default()
        };

        assert_eq!(
            store_backup_request_timeout(&cfg, false),
            Duration::from_secs(15)
        );
        assert_eq!(
            store_backup_request_timeout(&cfg, true),
            Duration::from_secs(36)
        );
    }

    #[test]
    fn test_store_backup_retry_timeout_includes_backup_ts_wait_for_force_barrier() {
        let cfg = BackupConfig {
            timeout: ReadableDuration::secs(30),
            backup_ts_wait_timeout: ReadableDuration::secs(20),
            ..Default::default()
        };

        assert_eq!(
            store_backup_retry_timeout(&cfg, false),
            Duration::from_secs(30)
        );
        assert_eq!(
            store_backup_retry_timeout(&cfg, true),
            Duration::from_secs(51)
        );
    }

    #[test]
    fn test_get_latest_backup_meta() {
        test_util::init_log_for_test();

        let (_temp_dir, mut oss, dfs_config) = prepare_dfs("test");
        let dfs = new_dfs_from_config(dfs_config);
        let pd_client = TestPdClient::new(1, false);

        // Use cluster_id to distinguish with different backup meta.
        const CLUSTER_ID_INCREMENTAL: u64 = 1;
        const CLUSTER_ID_MANUAL: u64 = 2;

        let prefix = dfs.get_prefix();
        dfs.get_runtime().block_on(async {
            {
                let backup_ts = pd_client.get_tso().await.unwrap().into_inner();
                let mut backup_meta = ClusterBackupMeta::new();
                backup_meta.set_cluster_id(CLUSTER_ID_INCREMENTAL);
                let backup_key =
                    backup_file_full_path(prefix.clone(), "".to_string(), Some(backup_ts));
                let backup_data = Bytes::from(backup_meta.write_to_bytes().unwrap());
                dfs.put_object(backup_key.clone(), backup_data, backup_key)
                    .await
                    .unwrap();
            }

            {
                // Write manual backup file named as "check_table".
                // See https://github.com/tidbcloud/cloud-storage-engine/issues/867.
                let mut backup_meta = ClusterBackupMeta::new();
                backup_meta.set_cluster_id(CLUSTER_ID_MANUAL);
                let backup_key =
                    backup_file_full_path(prefix.clone(), "check_table".to_string(), None);
                let backup_data = Bytes::from(backup_meta.write_to_bytes().unwrap());
                dfs.put_object(backup_key.clone(), backup_data, backup_key)
                    .await
                    .unwrap();
            }

            // `check_table` will be the latest one if we don't filter incremental backup
            // metas.
            let (objects, ..) = dfs.list("", Some("backup/"), None).await.unwrap();
            assert_eq!(objects.len(), 2);
            assert_eq!(
                objects.last().unwrap().key,
                format!("{}/backup/check_table", prefix)
            );

            let _ = get_latest_backup_meta(dfs.as_ref(), CLUSTER_ID_INCREMENTAL)
                .await
                .unwrap();
        });

        oss.shutdown();
    }
}
