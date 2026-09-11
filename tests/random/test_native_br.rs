// Copyright 2023 PingCAP, Inc.

use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    thread::{JoinHandle, sleep},
    time::Duration,
};

use api_version::ApiV2;
use cloud_worker::native_br::{
    RestoreProgressResponse, RestoreState, test_utils::NativeBrSvcClient,
};
use engine_traits::ObjectCache;
use kvengine::dfs::{self, Dfs, new_dfs_from_config};
use native_br::{
    backup::BackupConfig,
    backup_worker, committed_log,
    error::Error,
    limiter::ThroughputLimiter,
    restore::{RestoreConfig, get_cluster_backup_meta, get_cluster_backup_meta_async},
    restore_keyspace::{self, ReportRestoreStepTrait, RestoreStep},
    rfengine_cache::RfEngineCache,
};
use pd_client::{PdClient, pd_control::PdControl};
use rand::{Rng, seq::IteratorRandom};
use rfenginepb::CommittedLogBackupMeta;
use security::SecurityManager;
use test_cloud_server::{
    client::ClusterClient,
    keyspace::{ClusterKeyspaceClient, KeyspaceBackup, KeyspaceManager},
    try_wait_result,
};
use test_pd_client::TestPdClient;
use tikv_util::{box_err, config::ReadableDuration, info, time::Instant, warn};
use tokio::runtime::Runtime;
use txn_types::Key;

use crate::{
    BACKUP_COUNTER, BACKUP_TOLERATED_ERR_COUNTER, BROKEN_BACKUP_COUNTER,
    COMMITTED_LOG_BACKUP_COUNTER, COMMITTED_LOG_RESTORE_COUNTER, ONLINE_SNAPSHOT_RESTORE_COUNTER,
    RESTORE_COUNTER, RESTORE_TOLERATED_ERR_COUNTER, create_new_keyspace, remaining_timeout,
};

const FETCH_WAL_TIMEOUT: ReadableDuration = ReadableDuration::secs(30);
// Use small duration to cover scene of error tolerance more easily.
const FETCH_WAL_TIMEOUT_TOLERATE_ERR: ReadableDuration = ReadableDuration::secs(1);
const RFENGINE_HTTP_ERROR_RETRY_TIMES: usize = 20;
const ONLINE_SNAPSHOT_CAPTURE_STEP: &str = "capture online snapshot";
const ONLINE_SNAPSHOT_STATUS_POLL_INTERVAL: Duration = Duration::from_millis(100);
const MIN_COMMITTED_LOG_BACKUPS: usize = 2;
const MAX_COMMITTED_LOG_BACKUPS: usize = 5;
const COMMITTED_LOG_BACKUP_TIMEOUT: Duration = Duration::from_secs(90);
const COMMITTED_LOG_BACKUP_INTERVAL: Duration = Duration::from_secs(2);
const COMMITTED_LOG_BACKUP_POLL_INTERVAL: Duration = Duration::from_millis(100);
static ONLINE_SNAPSHOT_RESTORE_TASK_ID: AtomicU64 = AtomicU64::new(1);

async fn list_committed_log_backup_names(dfs: &dyn Dfs) -> dfs::Result<HashSet<String>> {
    let prefix = "committed_log_backup/";
    let mut start_after = String::new();
    let mut names = HashSet::new();
    loop {
        let (objects, _, next_start_after) = dfs.list(&start_after, Some(prefix), None).await?;
        names.extend(objects.into_iter().filter_map(|object| {
            object
                .key
                .rsplit_once(prefix)
                .map(|(_, name)| name.to_owned())
                .filter(|name| name.ends_with(".meta"))
        }));
        let Some(next_start_after) = next_start_after else {
            break;
        };
        start_after = next_start_after;
    }
    Ok(names)
}

pub(crate) fn create_periodic_committed_log_backups(
    runtime: &Runtime,
    backup_config: BackupConfig,
    pd_client: Arc<dyn PdClient>,
    dfs: &dyn Dfs,
    keyspace_id: u32,
    min_backup_count: usize,
    timeout: Duration,
) -> Vec<(String, CommittedLogBackupMeta)> {
    let start = Instant::now();
    let (keyspace_start, _) = ApiV2::get_keyspace_range_by_id(keyspace_id);
    let keyspace_start = Key::from_raw_maybe_unbounded(&keyspace_start)
        .map(Key::into_encoded)
        .unwrap_or_default();
    let existing = loop {
        match runtime.block_on(list_committed_log_backup_names(dfs)) {
            Ok(names) => break names,
            Err(err) => {
                assert!(
                    start.saturating_elapsed() < timeout,
                    "failed to list existing committed-log backups within {:?}: {:?}",
                    timeout,
                    err,
                );
                sleep(COMMITTED_LOG_BACKUP_POLL_INTERVAL);
            }
        }
    };
    runtime
        .block_on(committed_log::set_export_enabled(
            pd_client.as_ref(),
            keyspace_id,
            true,
            timeout,
        ))
        .unwrap();
    let mut backup_worker = backup_worker::BackupWorker::new_with_periodic_backup(
        backup_config,
        pd_client,
        backup_worker::PeriodicBackup::CommittedLog {
            keyspace_id,
            interval: COMMITTED_LOG_BACKUP_INTERVAL,
        },
        Duration::from_secs(1),
    );
    let mut backups = HashMap::new();
    loop {
        if let Ok(names) = runtime.block_on(list_committed_log_backup_names(dfs)) {
            for name in names.difference(&existing) {
                if backups.contains_key(name) {
                    continue;
                }
                if let Ok(meta) = committed_log::load_committed_log_backup_meta(dfs, name) {
                    // Other workloads publish backups into the same directory.
                    if meta
                        .regions
                        .first()
                        .is_none_or(|r| r.start_key != keyspace_start)
                    {
                        continue;
                    }
                    backups.insert(name.clone(), meta);
                }
            }
        }
        if backups.len() >= min_backup_count {
            backup_worker.stop();
            let mut backups = backups.into_iter().collect::<Vec<_>>();
            backups.sort_unstable_by(|(lhs_name, lhs_meta), (rhs_name, rhs_meta)| {
                lhs_meta
                    .backup_ts
                    .cmp(&rhs_meta.backup_ts)
                    .then_with(|| lhs_name.cmp(rhs_name))
            });
            return backups;
        }
        if start.saturating_elapsed() >= timeout {
            backup_worker.stop();
            panic!(
                "periodic committed-log backup for keyspace {} produced {} manifests within {:?}, expected at least {}",
                keyspace_id,
                backups.len(),
                timeout,
                min_backup_count,
            );
        }
        sleep(COMMITTED_LOG_BACKUP_POLL_INTERVAL);
    }
}

pub(crate) fn spawn_committed_log_restore(
    pd_client: Arc<TestPdClient>,
    mut client: ClusterKeyspaceClient,
    br_client: NativeBrSvcClient,
    restore_config: RestoreConfig,
    keyspace_manager: KeyspaceManager,
    dfs: Arc<dyn Dfs>,
    enable_cmek: bool,
    timeout: Duration,
) -> JoinHandle<()> {
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .thread_name("committed-log-restore")
            .build()
            .unwrap();
        let _runtime_guard = runtime.enter();
        let backup_config = BackupConfig {
            dfs: restore_config.dfs.clone(),
            security: restore_config.security.clone(),
            tolerate_err: 0,
            skip_keyspace_meta: true,
            ..Default::default()
        };
        let reporter = Arc::new(DummyStepReporter::default());
        let mut restored_keyspaces = HashSet::new();
        let mut rng = rand::thread_rng();
        let start_time = Instant::now();

        while let Some(remaining) = remaining_timeout(start_time, timeout) {
            sleep(Duration::from_secs(rng.gen_range(0..5)).min(remaining));
            if remaining_timeout(start_time, timeout).is_none() {
                break;
            }

            let keyspace_id = keyspace_manager
                .ref_stores()
                .all_keyspace_ids()
                .into_iter()
                .filter(|keyspace_id| !ApiV2::is_default_keyspace(*keyspace_id))
                .filter(|keyspace_id| !restored_keyspaces.contains(keyspace_id))
                .filter(|keyspace_id| {
                    keyspace_manager
                        .ref_stores()
                        .dump(*keyspace_id)
                        .values()
                        .any(Option::is_some)
                })
                .choose(&mut rng);
            let Some(keyspace_id) = keyspace_id else {
                sleep(Duration::from_millis(500).min(remaining));
                continue;
            };

            let lock = keyspace_manager.get_keyspace_lock(keyspace_id);
            let _guard = runtime.block_on(lock.mutex_lock());
            let source_ref_store = keyspace_manager.ref_stores().dump(keyspace_id);
            let source_records = source_ref_store
                .values()
                .filter(|value| value.is_some())
                .count();
            if source_records == 0 {
                continue;
            }
            info!("committed-log restore workload start"; "keyspace_id" => keyspace_id);
            let source_key_bytes = source_ref_store
                .iter()
                .filter(|(_, value)| value.is_some())
                .map(|(key, _)| key.len())
                .sum::<usize>();
            let source_value_bytes = source_ref_store
                .values()
                .filter_map(|value| value.as_ref())
                .map(Vec::len)
                .sum::<usize>();

            let min_backup_count =
                rng.gen_range(MIN_COMMITTED_LOG_BACKUPS..=MAX_COMMITTED_LOG_BACKUPS);
            // Exercise control changes while topology changes and restarts continue.
            // The keyspace lock keeps other backup callers out of the stopped window.
            if crate::env_switch_opt("COMMITTED_LOG_EXPORT_TOGGLE", 0) {
                for enabled in [true, false, true] {
                    sleep(Duration::from_millis(rng.gen_range(0..=500)));
                    let region_ids = br_client
                        .set_committed_log_export_enabled(keyspace_id, enabled)
                        .unwrap();
                    assert!(!region_ids.is_empty());
                    info!("random committed-log export control applied";
                        "keyspace_id" => keyspace_id, "enabled" => enabled,
                        "region_ids" => ?region_ids);
                    if !enabled {
                        let err = br_client
                            .create_committed_log_backup(keyspace_id)
                            .unwrap_err();
                        assert!(err.to_string().contains("409 Conflict"), "{:?}", err);
                        assert!(err.to_string().contains("Stopped"), "{:?}", err);
                        info!("random stopped committed-log backup rejected";
                            "keyspace_id" => keyspace_id, "error" => ?err);
                    }
                }
            }
            let backups = create_periodic_committed_log_backups(
                &runtime,
                backup_config.clone(),
                pd_client.clone(),
                dfs.as_ref(),
                keyspace_id,
                min_backup_count,
                COMMITTED_LOG_BACKUP_TIMEOUT,
            );
            COMMITTED_LOG_BACKUP_COUNTER.fetch_add(backups.len(), Ordering::Relaxed);
            let (backup_name, last_backup) = backups.last().unwrap();
            let backup_name = backup_name.clone();
            let mut expected = keyspace_manager.backup_keyspace(keyspace_id, last_backup.backup_ts);
            expected.backup_name = Some(backup_name.clone());
            let (target_keyspace_id, target_lock_guard) = runtime.block_on(create_new_keyspace(
                &pd_client,
                &keyspace_manager,
                dfs.as_ref(),
                0,
                0.0,
                enable_cmek,
                true,
            ));
            let _target_lock_guard = target_lock_guard.unwrap();
            assert_ne!(target_keyspace_id, keyspace_id);

            let restored = committed_log::restore_keyspace_from_committed_log(
                keyspace_id,
                target_keyspace_id,
                &backup_name,
                None,
                committed_log::CommittedLogRestoreContext {
                    dfs: dfs.clone(),
                    config: restore_config.clone(),
                    pd_client: pd_client.clone(),
                    pd_control: None,
                    master_key: None,
                    limiter: None,
                },
                &runtime,
                reporter.clone(),
            )
            .unwrap();
            assert_eq!(restored.keyspace_id, keyspace_id);
            assert_eq!(restored.target_keyspace_id, target_keyspace_id);

            let tag = format!("committed-log[{keyspace_id}->{target_keyspace_id}][{backup_name}]");
            keyspace_manager.restore_keyspace(&tag, expected, target_keyspace_id);
            // TiDB skips dropped ranges; scanning them causes false positives.
            let verify_res = try_wait_result(
                || {
                    let verify_res = runtime.block_on(
                        client.verify_keyspace_and_skip_destroyed_ranges(target_keyspace_id),
                    );
                    if verify_res.is_err() {
                        warn!(
                            "{} verify_keyspace_with_ref_store failed (after restore): {:?}",
                            tag, verify_res
                        );
                    }
                    verify_res
                },
                10,
            );
            if verify_res.is_err() {
                panic!(
                    "{} verify_keyspace_with_ref_store (after restore): {:?}",
                    tag, verify_res
                );
            }
            let verified_records = verify_res.unwrap();
            assert_eq!(verified_records, source_records);
            restored_keyspaces.insert(keyspace_id);
            restored_keyspaces.insert(target_keyspace_id);
            COMMITTED_LOG_RESTORE_COUNTER.fetch_add(1, Ordering::Relaxed);
            info!(
                "committed-log restore success";
                "source_keyspace" => keyspace_id,
                "target_keyspace" => target_keyspace_id,
                "backup_count" => backups.len(),
                "records" => verified_records,
                "key_bytes" => source_key_bytes,
                "value_bytes" => source_value_bytes,
                "restore_bytes" => restored.restore_bytes,
                "elapsed" => ?start_time.saturating_elapsed(),
            );
        }

        info!(
            "committed-log restore thread exit";
            "restored_keyspaces" => ?restored_keyspaces,
        );
    })
}

pub(crate) fn do_restore_keyspace(
    pd_client: Arc<dyn PdClient>,
    pd_control: Option<PdControl>,
    runtime: &Runtime,
    config: RestoreConfig,
    keyspace: u32,
    target_keyspace: u32,
    backup_name: &str,
    truncate_ts: u64,
    reporter: Arc<dyn ReportRestoreStepTrait>,
    object_cache: Option<ObjectCache>,
    limiter: Option<Arc<ThroughputLimiter>>,
    rfengine_cache: Option<RfEngineCache>,
) -> native_br::Result<restore_keyspace::RestoredKeyspace> {
    let dfs_config = config.dfs.clone();
    let dfs = new_dfs_from_config(dfs_config);
    if let Some(rf_cache) = &rfengine_cache {
        rf_cache.fill_cache(backup_name, truncate_ts, object_cache.clone())?;
    }
    restore_keyspace::restore_keyspace(
        keyspace,
        target_keyspace,
        backup_name,
        None,
        dfs,
        config,
        pd_client,
        pd_control,
        runtime,
        Some(truncate_ts),
        None,
        reporter,
        object_cache,
        limiter,
        rfengine_cache,
    )
}

fn do_restore_keyspace_from_online_snapshot(
    br_client: &NativeBrSvcClient,
    runtime: &Runtime,
    keyspace_manager: &KeyspaceManager,
    source_keyspace: u32,
    target_keyspace: u32,
    restore_id: u64,
    timeout: Duration,
) -> crate::Result<(RestoreProgressResponse, KeyspaceBackup)> {
    let source_name = keyspace_manager
        .get_keyspace_meta(source_keyspace)
        .unwrap()
        .name();
    let target_name = keyspace_manager
        .get_keyspace_meta(target_keyspace)
        .unwrap()
        .name();

    // Quiesce source test workloads only until tikv-api has chosen branch_ts.
    // The production capture and restore continue after this guard is released.
    let source_lock = keyspace_manager.get_keyspace_lock(source_keyspace);
    let mut source_guard = Some(runtime.block_on(source_lock.mutex_lock()));
    let mut expected = keyspace_manager.backup_keyspace(source_keyspace, 0);

    runtime.block_on(br_client.restore_keyspace_from_online_snapshot(
        restore_id,
        source_name,
        target_name.clone(),
    ))?;

    let start = Instant::now();
    while start.saturating_elapsed() < timeout {
        let progress =
            runtime.block_on(br_client.get_restore_progress(restore_id, target_name.clone()))?;
        let capture_started = progress.progress.step == ONLINE_SNAPSHOT_CAPTURE_STEP
            || progress.progress.progress > 10
            || progress.status == RestoreState::Succeed;
        if capture_started {
            // All source writes that committed before branch_ts are now reflected
            // in `expected`; later writes are truncated from the branch.
            drop(source_guard.take());
        }

        match progress.status {
            RestoreState::Succeed => {
                if progress.restore_ts == 0 {
                    return Err(box_err!(
                        "online snapshot restore {} succeeded without restore_ts",
                        restore_id
                    ));
                }
                expected.backup_ts = progress.restore_ts;
                return Ok((progress, expected));
            }
            RestoreState::Error => {
                return Err(box_err!(
                    "online snapshot restore {} failed: {}",
                    restore_id,
                    progress.error
                ));
            }
            RestoreState::Pending | RestoreState::Init | RestoreState::Running => {}
        }
        sleep(ONLINE_SNAPSHOT_STATUS_POLL_INTERVAL);
    }

    Err(box_err!(
        "online snapshot restore {} did not finish within {:?}",
        restore_id,
        timeout
    ))
}

pub(crate) fn spawn_backup(
    client: ClusterClient,
    keyspace_manager: KeyspaceManager,
    config: BackupConfig,
    backup_worker: Arc<backup_worker::BackupWorker>,
    dfs: Arc<dyn Dfs>,
    interval: Duration,
    timeout: Duration,
) -> tokio::task::JoinHandle<()> {
    let dfs = dfs.clone();
    tokio::spawn(async move {
        let start_time = Instant::now();
        let mut last_backup_time = start_time;
        while start_time.saturating_elapsed() < timeout {
            // Note:
            // 1. Backup for RefStore of single keyspace to avoid global locking.
            // 2. The backup of TiKV is still for the whole cluster.
            // 3. As the keyspace of backup determines the keyspace to restore, we pick the
            //    random keyspace uniformly, to generate the scenario that some big
            //    keyspaces are never restored.
            let keyspace_id = {
                let mut rng = rand::thread_rng();
                keyspace_manager.get_uniform_random_keyspace(&mut rng)
            };

            let lock = keyspace_manager.get_keyspace_lock(keyspace_id);
            let guard = lock.mutex_lock().await;
            let backup_ts = client.get_ts().into_inner();
            let mut keyspace_backup = keyspace_manager.backup_keyspace(keyspace_id, backup_ts);
            // Downgrade to shared lock, to enable write workloads on the keyspace, but
            // block restore workload.
            // As in scene of restoration, `truncate_ts` cannot truncate the extra restored
            // data after `backup_ts`.
            // See https://github.com/tidbcloud/cloud-storage-engine/issues/1094.
            let shared_guard = guard.downgrade();

            let backup_res = match backup_worker.instant_backup().await {
                Ok(backup_res) => backup_res,
                Err(err) if is_backup_error_retryable(&err) => {
                    warn!("backup failed, retry: {:?}", err);
                    continue;
                }
                Err(err) => {
                    panic!("backup failed: {:?}", err);
                }
            };

            keyspace_backup.backup_name = Some(backup_res.backup_file.name().to_string());
            keyspace_manager.add_backup(keyspace_backup);
            drop(shared_guard);

            let backup_meta = get_cluster_backup_meta_async(
                dfs.as_ref(),
                backup_res.backup_file.name().to_string(),
            )
            .await;
            info!(
                "instant backup success, keyspace {}, res {:?}, backup_meta {:?}",
                keyspace_id, backup_res, backup_meta,
            );

            BACKUP_COUNTER.fetch_add(1, Ordering::SeqCst);

            assert!(backup_meta.tolerated_err as usize <= config.tolerate_err);
            if backup_meta.tolerated_err > 0 {
                BACKUP_TOLERATED_ERR_COUNTER
                    .fetch_add(backup_meta.tolerated_err as usize, Ordering::Relaxed);
            }

            let backup_elapsed = last_backup_time.saturating_elapsed();
            // No less than 1 second to avoid generating the same backup name.
            let sleep_time = interval
                .saturating_sub(backup_elapsed)
                .max(Duration::from_millis(1100));
            tokio::time::sleep(sleep_time).await;
            last_backup_time = Instant::now();
        }
        info!("backup thread exit");
    })
}

// `Error::HttpError` is retryable even thought `tolerate_err` > 0, as there are
// chances that backup is performed across the restart of more than one store.
fn is_backup_error_retryable(err: &Error) -> bool {
    match err {
        Error::MetaNotFound(_)
        | Error::HttpRequestError(_)
        | Error::RfengineDfsWorkerUnhealthy(_) => true,
        Error::BackupErrorOnStores(errs, _) => errs.iter().all(|e| is_backup_error_retryable(e)),
        Error::SharedError(err) => is_backup_error_retryable(err.inner()),
        _ => false,
    }
}

pub(crate) fn check_br(online_snapshot_restore_ratio: f64) {
    let total_backup_count = BACKUP_COUNTER.load(Ordering::SeqCst);
    let total_restore_count = RESTORE_COUNTER.load(Ordering::SeqCst);
    let online_snapshot_restore_count = ONLINE_SNAPSHOT_RESTORE_COUNTER.load(Ordering::SeqCst);

    assert!(
        // The total_backup_count is unstable and lower than expected.
        // TODO: investigate the reason.
        total_backup_count > 0,
        "backup count too small: {}",
        total_backup_count
    );
    assert!(
        total_restore_count > 0,
        "restore count too small: {}",
        total_restore_count
    );
    if online_snapshot_restore_ratio == 1.0 {
        assert!(
            online_snapshot_restore_count > 0,
            "online snapshot restore was not exercised when its ratio is 1"
        );
    }
}

pub(crate) fn check_committed_log_restore() {
    let backup_count = COMMITTED_LOG_BACKUP_COUNTER.load(Ordering::SeqCst);
    let restore_count = COMMITTED_LOG_RESTORE_COUNTER.load(Ordering::SeqCst);
    assert!(
        restore_count > 1,
        "committed-log restore count too small: {}",
        restore_count
    );
    assert!(
        backup_count >= restore_count * MIN_COMMITTED_LOG_BACKUPS,
        "committed-log backup count {} is too small for {} restores",
        backup_count,
        restore_count
    );
}

struct OnlineSnapshotSourceGuard {
    source_keyspace: u32,
    active_sources: Arc<Mutex<HashSet<u32>>>,
}

impl OnlineSnapshotSourceGuard {
    fn try_acquire(active_sources: Arc<Mutex<HashSet<u32>>>, source_keyspace: u32) -> Option<Self> {
        if !active_sources.lock().unwrap().insert(source_keyspace) {
            return None;
        }
        Some(Self {
            source_keyspace,
            active_sources,
        })
    }
}

impl Drop for OnlineSnapshotSourceGuard {
    fn drop(&mut self) {
        let removed = self
            .active_sources
            .lock()
            .unwrap()
            .remove(&self.source_keyspace);
        debug_assert!(removed);
    }
}

pub(crate) fn spawn_restore_keyspace(
    pd_client: Arc<TestPdClient>,
    pd_control: Option<PdControl>,
    mut client: ClusterKeyspaceClient,
    restore_config: RestoreConfig,
    keyspace_manager: KeyspaceManager,
    dfs: Arc<dyn Dfs>,
    _enable_oss_chaos: bool,
    object_cache: Option<ObjectCache>,
    limiter: Option<Arc<ThroughputLimiter>>,
    enable_cmek: bool,
    timeout: Duration,
    rfengine_cache: Option<RfEngineCache>,
    tikv_worker_endpoints: Vec<String>,
    security_manager: Arc<SecurityManager>,
    online_snapshot_restore_ratio: f64,
    active_online_snapshot_sources: Arc<Mutex<HashSet<u32>>>,
) -> JoinHandle<()> {
    let dfs = dfs.clone();
    std::thread::spawn(move || {
        assert!((0.0..=1.0).contains(&online_snapshot_restore_ratio));
        let mut rng = rand::thread_rng();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .thread_name("restore-keyspace")
            .build()
            .unwrap();
        let reporter = Arc::new(DummyStepReporter::default());
        let br_client = NativeBrSvcClient::new(
            pd_client.get_cluster_id().unwrap(),
            tikv_worker_endpoints,
            security_manager,
        )
        .unwrap();

        let start_time = Instant::now();
        sleep(Duration::from_secs(3));
        'next_restore: while let Some(remaining) = remaining_timeout(start_time, timeout) {
            let backup = match keyspace_manager.get_random_backup(&mut rng) {
                Some(backup) => backup,
                None => {
                    sleep(Duration::from_millis(500).min(remaining));
                    continue;
                }
            };
            if let Some(rf_cache) = &rfengine_cache {
                rf_cache.register_keyspace(backup.keyspace_id, backup.backup_ts);
            }

            let source_keyspace = backup.keyspace_id;
            let online_snapshot =
                source_keyspace > 0 && rng.gen_bool(online_snapshot_restore_ratio);
            let online_snapshot_source_guard = if online_snapshot {
                let Some(guard) = OnlineSnapshotSourceGuard::try_acquire(
                    active_online_snapshot_sources.clone(),
                    source_keyspace,
                ) else {
                    sleep(Duration::from_millis(100).min(remaining));
                    continue;
                };
                Some(guard)
            } else {
                None
            };
            let branching = online_snapshot || (source_keyspace > 0 && rng.gen_bool(0.5));
            let (target_keyspace, target_keyspace_lock_guard) = if branching {
                let (new_keyspace, lock_guard) = runtime.block_on(create_new_keyspace(
                    &pd_client,
                    &keyspace_manager,
                    dfs.as_ref(),
                    0,
                    0.0,
                    enable_cmek,
                    true,
                ));
                assert!(lock_guard.is_some());
                info!(
                    "branching restore, create new keyspace";
                    "online_snapshot" => online_snapshot,
                    "source_keyspace" => source_keyspace,
                    "target_keyspace" => new_keyspace,
                );
                (new_keyspace, lock_guard)
            } else {
                (source_keyspace, None)
            };
            let backup_name = backup.backup_name().to_string();
            let backup_meta = (!online_snapshot)
                .then(|| get_cluster_backup_meta(dfs.as_ref(), backup_name.clone()));
            let tag = if online_snapshot {
                format!("{}->{}[online-snapshot]", source_keyspace, target_keyspace)
            } else {
                format!("{}->{}[{}]", source_keyspace, target_keyspace, backup_name)
            };

            let mut config = restore_config.clone();
            if let Some(backup_meta) = &backup_meta {
                config.timeout_fetch_wal =
                    if config.tolerate_err > backup_meta.tolerated_err as usize {
                        FETCH_WAL_TIMEOUT_TOLERATE_ERR
                    } else {
                        FETCH_WAL_TIMEOUT
                    };
            }
            let tolerated_err_limit = config.tolerate_err;
            let online_restore_id = online_snapshot
                .then(|| ONLINE_SNAPSHOT_RESTORE_TASK_ID.fetch_add(1, Ordering::Relaxed));

            let mut restored_keyspace = None;
            'inner_retry: for retry in 0..RFENGINE_HTTP_ERROR_RETRY_TIMES {
                let Some(remaining) = remaining_timeout(start_time, timeout) else {
                    break 'next_restore;
                };
                let _guard = target_keyspace_lock_guard.is_none().then(|| {
                    let lock = keyspace_manager.get_keyspace_lock(target_keyspace);
                    runtime.block_on(lock.mutex_lock())
                });

                // The process of destroying ranges is not determined. So skip verifying the
                // destroying ranges. A failed online attempt may have restored a
                // partial target, so only verify its initial empty state.
                if !online_snapshot || retry == 0 {
                    runtime
                        .block_on(client.verify_keyspace_and_skip_destroyed_ranges(target_keyspace))
                        .unwrap_or_else(|err| {
                            panic!(
                                "{} verify_keyspace_with_ref_store (before restore): {:?}",
                                tag, err
                            )
                        });
                }

                if online_snapshot {
                    let restore_id = online_restore_id.unwrap();
                    match do_restore_keyspace_from_online_snapshot(
                        &br_client,
                        &runtime,
                        &keyspace_manager,
                        source_keyspace,
                        target_keyspace,
                        restore_id,
                        remaining,
                    ) {
                        Ok((progress, expected)) => {
                            restored_keyspace = Some(restore_keyspace::RestoredKeyspace {
                                keyspace_id: source_keyspace,
                                target_keyspace_id: target_keyspace,
                                ts: progress.restore_ts,
                                restore_bytes: progress.restore_bytes,
                                resolved_ts: progress.restore_ts.into(),
                                ..Default::default()
                            });
                            keyspace_manager.restore_keyspace(&tag, expected, target_keyspace);
                        }
                        Err(err) => {
                            warn!(
                                "online snapshot attempt failed, retry from the beginning";
                                "tag" => &tag,
                                "restore_id" => restore_id,
                                "retry" => retry,
                                "err" => ?err,
                            );
                            let Some(remaining) = remaining_timeout(start_time, timeout) else {
                                break 'next_restore;
                            };
                            sleep(Duration::from_millis(250).min(remaining));
                            continue 'inner_retry;
                        }
                    }
                } else {
                    restored_keyspace = match do_restore_keyspace(
                        pd_client.clone(),
                        pd_control.clone(),
                        &runtime,
                        config.clone(),
                        source_keyspace,
                        target_keyspace,
                        &backup_name,
                        backup.backup_ts,
                        reporter.clone(),
                        object_cache.clone(),
                        limiter.clone(),
                        rfengine_cache.clone(),
                    ) {
                        Ok(res) => Some(res),
                        Err(Error::BackupEmptyForKeyspace(_)) => {
                            // Empty backup will happen on newly created keyspace. Retry.
                            warn!("{} backup is empty, retry", tag);
                            continue 'next_restore;
                        }
                        Err(Error::WalChunkIntegrityError(msg)) => {
                            // TODO: retry on next backup.
                            warn!(
                                "{} backup is broken: WAL chunk integrity error ({}), retry",
                                tag, msg
                            );
                            // TODO: assert!(enable_oss_chaos);
                            BROKEN_BACKUP_COUNTER.fetch_add(1, Ordering::SeqCst);
                            continue 'next_restore;
                        }
                        Err(Error::RejectReplayRestore) => {
                            warn!("{} backup is rejected for replay restore, retry", tag);
                            continue 'next_restore;
                        }
                        Err(Error::RfengineHttpRequestError(err)) => {
                            // We would still meet `RfengineHttpError` even thought `tolerate_err` >
                            // 0, as there are chances that restoration
                            // is performed across the restart of
                            // more than one store.
                            warn!("{} meet RfengineHttpError, retry", tag; "err" => ?err);
                            continue 'inner_retry;
                        }
                        Err(Error::SpitRegionsError(err)) => {
                            // `split_regions_with_retry` is not stable itself. Retry.
                            // TODO: improve the stability of `split_regions_with_retry`, and remove
                            // this retry.
                            warn!("{} meet SpitRegionsError, retry", tag; "err" => ?err);
                            continue 'inner_retry;
                        }
                        Err(err) => panic!("{} restore failed: {:?}", tag, err),
                    };
                    keyspace_manager.restore_keyspace(&tag, backup.clone(), target_keyspace);
                }

                // To find data corruption early, and generate read workload as well.
                // The retry should not be necessary.
                // TODO: Remove the retry after verification issue is addressed.
                let verify_res = try_wait_result(
                    || {
                        let verify_res = runtime.block_on(
                            client.verify_keyspace_and_skip_destroyed_ranges(target_keyspace),
                        );
                        if verify_res.is_err() {
                            warn!(
                                "{} verify_keyspace_with_ref_store failed (after restore): {:?}",
                                tag, verify_res
                            );
                        }
                        verify_res
                    },
                    10,
                );
                if verify_res.is_err() {
                    info!("{} backup_meta: {:?}", tag, backup_meta);
                    panic!(
                        "{} verify_keyspace_with_ref_store (after restore): {:?}",
                        tag, verify_res
                    );
                }

                break;
            }
            drop(target_keyspace_lock_guard);
            let restored_keyspace = restored_keyspace.unwrap_or_else(|| {
                panic!("{} restore retry limit exceeded", tag);
            });
            info!("{} restore keyspace success", tag; "res" => ?restored_keyspace);
            RESTORE_COUNTER.fetch_add(1, Ordering::Relaxed);
            if online_snapshot {
                ONLINE_SNAPSHOT_RESTORE_COUNTER.fetch_add(1, Ordering::Relaxed);
            }

            assert!(restored_keyspace.tolerated_err <= tolerated_err_limit);
            if restored_keyspace.tolerated_err > 0 {
                RESTORE_TOLERATED_ERR_COUNTER
                    .fetch_add(restored_keyspace.tolerated_err, Ordering::Relaxed);
            }
            drop(online_snapshot_source_guard);

            let Some(remaining) = remaining_timeout(start_time, timeout) else {
                break;
            };
            sleep(Duration::from_secs(rng.gen_range(0..10)).min(remaining));
        }
        info!("restore keyspace thread exit");
    })
}

#[derive(Default)]
pub(crate) struct DummyStepReporter {}

impl ReportRestoreStepTrait for DummyStepReporter {
    fn report_step(&self, _step: RestoreStep) {}
}
