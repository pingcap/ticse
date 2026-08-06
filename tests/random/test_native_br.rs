// Copyright 2023 PingCAP, Inc.

use std::{
    sync::{Arc, RwLock, atomic::Ordering},
    thread::{JoinHandle, sleep},
    time::Duration,
};

use chrono::{TimeZone, Utc};
use cloud_worker::native_br::{
    RestoreState,
    test_utils::NativeBrSvcClient,
    v1x::{DurabilityMode, SlowBackupResponse, TaskState},
};
use kvengine::dfs::Dfs;
use native_br::{
    backup::IncrementalBackupFile,
    restore::{get_cluster_backup_meta, get_cluster_backup_meta_async},
};
use pd_client::PdClient;
use rand::Rng;
use test_cloud_server::{
    client::ClusterClient,
    keyspace::{ClusterKeyspaceClient, KeyspaceBackup, KeyspaceManager},
    try_wait_result,
};
use test_pd_client::TestPdClient;
use tikv::storage::mvcc::TimeStamp;
use tikv_util::{info, time::Instant, warn};
use tokio::sync::{OwnedRwLockReadGuard, RwLock as AsyncRwLock};

use crate::{
    BACKUP_COUNTER, BACKUP_TOLERATED_ERR_COUNTER, BROKEN_BACKUP_COUNTER, RESTORE_COUNTER,
    RESTORE_TOLERATED_ERR_COUNTER, SLOW_BACKUP_COUNTER, create_new_keyspace, remaining_timeout,
};

const RFENGINE_HTTP_ERROR_RETRY_TIMES: usize = 20;
const BACKUP_BOUNDARY_LEAD_SECONDS: u64 = 2;
const SLOW_BACKUP_TASK_TIMEOUT: Duration = Duration::from_secs(150);

async fn capture_keyspace_backup(
    client: &ClusterClient,
    keyspace_manager: &KeyspaceManager,
    keyspace_id: u32,
) -> (KeyspaceBackup, OwnedRwLockReadGuard<()>) {
    let lock = keyspace_manager.get_keyspace_lock(keyspace_id);
    let guard = lock.mutex_lock().await;

    // The HTTP restore API represents a PiTR boundary in milliseconds and rebuilds
    // the TSO with logical=0. Capture the reference state on an exact future-second
    // boundary so the reconstructed TSO is strictly after all earlier writes. The
    // whole-second boundary also guarantees backup-name lookup cannot select a file
    // created before the requested point within the same second.
    let now = client.get_ts();
    let boundary_physical = (now.physical() / 1_000 + BACKUP_BOUNDARY_LEAD_SECONDS) * 1_000;
    while client.get_ts().physical() < boundary_physical {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let backup_ts = TimeStamp::compose(boundary_physical, 0).into_inner();
    let keyspace_backup = keyspace_manager.backup_keyspace(keyspace_id, backup_ts);

    // Let writes continue after the captured PiTR point while keeping restores of
    // this keyspace blocked until the cluster backup is durable.
    (keyspace_backup, guard.downgrade())
}

pub(crate) fn spawn_backup(
    client: ClusterClient,
    keyspace_manager: KeyspaceManager,
    br_client: Arc<NativeBrSvcClient>,
    dfs: Arc<dyn Dfs>,
    br_mode_lock: Arc<AsyncRwLock<()>>,
    tolerate_err: usize,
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

            let _br_mode_guard = br_mode_lock.clone().read_owned().await;
            let (mut keyspace_backup, shared_guard) =
                capture_keyspace_backup(&client, &keyspace_manager, keyspace_id).await;

            let backup_res = match br_client.create_lightweight_backup_async().await {
                Ok(backup_res) => backup_res,
                Err(err) => {
                    warn!("backup API failed, retry: {:?}", err);
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    continue;
                }
            };

            keyspace_backup.backup_name = Some(backup_res.backup_name.clone());
            keyspace_manager.add_backup(keyspace_backup);
            drop(shared_guard);

            let backup_meta =
                get_cluster_backup_meta_async(dfs.as_ref(), backup_res.backup_name.clone()).await;
            info!(
                "instant backup success, keyspace {}, res {:?}, backup_meta {:?}",
                keyspace_id, backup_res, backup_meta,
            );

            BACKUP_COUNTER.fetch_add(1, Ordering::SeqCst);

            assert!(backup_meta.tolerated_err as usize <= tolerate_err);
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

pub(crate) fn check_br() {
    let total_backup_count = BACKUP_COUNTER.load(Ordering::SeqCst);
    let total_slow_backup_count = SLOW_BACKUP_COUNTER.load(Ordering::SeqCst);
    let total_restore_count = RESTORE_COUNTER.load(Ordering::SeqCst);

    assert!(
        // The total_backup_count is unstable and lower than expected.
        // TODO: investigate the reason.
        total_backup_count > 0,
        "backup count too small: {}",
        total_backup_count
    );
    assert!(
        total_slow_backup_count > 0,
        "slow backup count too small: {}",
        total_slow_backup_count
    );
    assert!(
        total_restore_count > 0,
        "restore count too small: {}",
        total_restore_count
    );
}

async fn set_dfs_worker_enabled(
    br_client: &NativeBrSvcClient,
    enabled: bool,
    timeout: Duration,
) -> Result<(), String> {
    let start = Instant::now();
    let mut last_err = None;
    while start.saturating_elapsed() < timeout {
        match br_client.set_dfs_worker_enabled(enabled).await {
            Ok(status) => {
                info!("set DFS worker state"; "enabled" => enabled, "status" => ?status);
                return Ok(());
            }
            Err(err) => {
                warn!("set DFS worker state failed, retry";
                    "enabled" => enabled, "err" => ?err);
                last_err = Some(err.to_string());
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }
    Err(last_err.unwrap_or_else(|| "timed out before sending request".to_owned()))
}

async fn run_slow_backup(
    br_client: &NativeBrSvcClient,
    task_id: u64,
    timeout: Duration,
) -> Result<SlowBackupResponse, String> {
    br_client
        .slow_backup(task_id)
        .await
        .map_err(|err| err.to_string())?;

    let start = Instant::now();
    while start.saturating_elapsed() < timeout {
        let task = br_client
            .get_task_status(task_id)
            .await
            .map_err(|err| err.to_string())?;
        match task.state() {
            TaskState::Done { info } => {
                return serde_json::from_value(info.clone()).map_err(|err| err.to_string());
            }
            TaskState::Error { error } => return Err(error.clone()),
            _ => tokio::time::sleep(Duration::from_millis(500)).await,
        }
    }
    Err(format!("slow backup task {task_id} timed out"))
}

pub(crate) fn spawn_slow_backup(
    pd_client: Arc<TestPdClient>,
    client: ClusterClient,
    br_client: Arc<NativeBrSvcClient>,
    keyspace_manager: KeyspaceManager,
    dfs: Arc<dyn Dfs>,
    br_mode_lock: Arc<AsyncRwLock<()>>,
    schedule_lock: Arc<RwLock<()>>,
    tolerate_err: usize,
    interval: Duration,
    timeout: Duration,
) -> JoinHandle<()> {
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .thread_name("slow-backup")
            .build()
            .unwrap();
        let start = Instant::now();
        sleep(Duration::from_secs(3));

        while let Some(remaining) = remaining_timeout(start, timeout) {
            // Keep store restarts out of the disabled window and keep regular backup or
            // restore requests from racing with the on-demand durability transition.
            let _schedule_guard = schedule_lock.read().unwrap();
            let _br_mode_guard = runtime.block_on(br_mode_lock.clone().write_owned());

            if let Err(err) = runtime.block_on(set_dfs_worker_enabled(
                br_client.as_ref(),
                false,
                Duration::from_secs(30).min(remaining),
            )) {
                warn!("disable DFS workers failed, skip slow backup"; "err" => err);
                // The cluster endpoint can return a partial result without rollback.
                // Restore the default state before this workload releases its locks.
                runtime
                    .block_on(set_dfs_worker_enabled(
                        br_client.as_ref(),
                        true,
                        Duration::from_secs(30),
                    ))
                    .unwrap_or_else(|enable_err| {
                        panic!(
                            "re-enable DFS workers after partial disable failed: {}",
                            enable_err
                        )
                    });
                continue;
            }

            let keyspace_id = {
                let mut rng = rand::thread_rng();
                keyspace_manager.get_uniform_random_keyspace(&mut rng)
            };
            let (mut keyspace_backup, shared_guard) = runtime.block_on(capture_keyspace_backup(
                &client,
                &keyspace_manager,
                keyspace_id,
            ));
            let task_id = pd_client.alloc_id().unwrap();
            let backup_result = if remaining_timeout(start, timeout).is_some() {
                // A submitted task must reach a final state before DFS workers are
                // re-enabled, even when the workload deadline expires in the meantime.
                runtime.block_on(run_slow_backup(
                    br_client.as_ref(),
                    task_id,
                    SLOW_BACKUP_TASK_TIMEOUT,
                ))
            } else {
                Err("workload deadline reached before submitting slow backup".to_owned())
            };

            // Always restore the normal DFS-worker state before releasing other BR
            // workloads, including when the slow backup itself failed.
            runtime
                .block_on(set_dfs_worker_enabled(
                    br_client.as_ref(),
                    true,
                    Duration::from_secs(30),
                ))
                .unwrap_or_else(|err| panic!("re-enable DFS workers failed: {}", err));

            match backup_result {
                Ok(response) => {
                    assert_eq!(response.durability_mode, DurabilityMode::OnDemand);
                    let backup_file = IncrementalBackupFile::try_from_full_path(&response.path)
                        .unwrap_or_else(|| {
                            panic!(
                                "invalid slow backup path returned by TikvApi: {}",
                                response.path
                            )
                        });
                    keyspace_backup.backup_name = Some(backup_file.name().to_owned());
                    let backup_meta =
                        get_cluster_backup_meta(dfs.as_ref(), backup_file.into_name());
                    assert!(backup_meta.tolerated_err as usize <= tolerate_err);
                    if backup_meta.tolerated_err > 0 {
                        BACKUP_TOLERATED_ERR_COUNTER
                            .fetch_add(backup_meta.tolerated_err as usize, Ordering::Relaxed);
                    }
                    keyspace_manager.add_backup(keyspace_backup);
                    BACKUP_COUNTER.fetch_add(1, Ordering::SeqCst);
                    SLOW_BACKUP_COUNTER.fetch_add(1, Ordering::SeqCst);
                    info!("slow backup success";
                        "keyspace" => keyspace_id, "task_id" => task_id,
                        "response" => ?response, "backup_meta" => ?backup_meta);
                }
                Err(err) => warn!("slow backup failed, retry later";
                    "keyspace" => keyspace_id, "task_id" => task_id, "err" => err),
            }
            drop(shared_guard);

            let Some(remaining) = remaining_timeout(start, timeout) else {
                break;
            };
            sleep(interval.min(remaining));
        }
        info!("slow backup thread exit");
    })
}

pub(crate) fn spawn_restore_keyspace(
    pd_client: Arc<TestPdClient>,
    mut client: ClusterKeyspaceClient,
    br_client: Arc<NativeBrSvcClient>,
    keyspace_manager: KeyspaceManager,
    dfs: Arc<dyn Dfs>,
    br_mode_lock: Arc<AsyncRwLock<()>>,
    tolerate_err: usize,
    enable_cmek: bool,
    timeout: Duration,
) -> JoinHandle<()> {
    let dfs = dfs.clone();
    std::thread::spawn(move || {
        let mut rng = rand::thread_rng();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .thread_name("restore-keyspace")
            .build()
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
            let point_in_time = Utc
                .timestamp_millis_opt(TimeStamp::from(backup.backup_ts).physical() as i64)
                .single()
                .expect("backup timestamp is outside chrono's range");
            if Utc::now()
                .signed_duration_since(point_in_time)
                .num_seconds()
                < 1
            {
                sleep(Duration::from_secs(1).min(remaining));
                continue;
            }

            let source_keyspace = backup.keyspace_id;
            let branching = source_keyspace > 0 && rng.gen_bool(0.5);
            // Keep the BR mode lock ahead of the target keyspace lock. Slow backup
            // takes the locks in the same order, so branching restore must not keep
            // the newly created keyspace locked while waiting for BR mode.
            let _br_mode_guard = runtime.block_on(br_mode_lock.clone().read_owned());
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
                    "branching restore {}->{}, create new keyspace",
                    source_keyspace, new_keyspace
                );
                (new_keyspace, lock_guard)
            } else {
                (source_keyspace, None)
            };
            let backup_name = backup.backup_name().to_string();
            let backup_meta = get_cluster_backup_meta(dfs.as_ref(), backup_name.clone());
            let tag = format!("{}->{}[{}]", source_keyspace, target_keyspace, backup_name);
            let source_keyspace_name = keyspace_manager
                .get_keyspace_meta(source_keyspace)
                .unwrap()
                .name();
            let target_keyspace_name = keyspace_manager
                .get_keyspace_meta(target_keyspace)
                .unwrap()
                .name();
            let restore_id = pd_client.alloc_id().unwrap();

            // TODO: test without blocking write workloads.
            let mut restored_keyspace = None;
            let mut restore_started = false;
            'inner_retry: for _ in 0..RFENGINE_HTTP_ERROR_RETRY_TIMES {
                if !restore_started && remaining_timeout(start_time, timeout).is_none() {
                    break 'next_restore;
                }
                let _guard = target_keyspace_lock_guard.is_none().then(|| {
                    let lock = keyspace_manager.get_keyspace_lock(target_keyspace);
                    runtime.block_on(lock.mutex_lock())
                });

                // The process of destroying ranges is not determined. So skip verifying the
                // destroying ranges.
                runtime
                    .block_on(client.verify_keyspace_and_skip_destroyed_ranges(target_keyspace))
                    .unwrap_or_else(|err| {
                        panic!(
                            "{} verify_keyspace_with_ref_store (before restore): {:?}",
                            tag, err
                        )
                    });

                // Do not start another restore after the workload deadline. Once a task is
                // accepted, however, it must be driven to a final state and reflected in the
                // RefStore even if the deadline expires while the asynchronous task runs.
                if !restore_started && remaining_timeout(start_time, timeout).is_none() {
                    break 'next_restore;
                }

                // Always use PiTR so writes can resume immediately after the reference-state
                // boundary is captured. The dedicated TikvApi performs the protective instant
                // backup and owns the complete restore task.
                let source = branching.then(|| source_keyspace_name.clone());
                match runtime.block_on(br_client.restore_keyspace_to_point_in_time_from(
                    restore_id,
                    target_keyspace_name.clone(),
                    source,
                    point_in_time,
                )) {
                    Ok(progress) => {
                        restore_started = true;
                        info!("{} create restore task: {:?}", tag, progress);
                    }
                    Err(err) => {
                        warn!("{} create restore task failed, retry: {:?}", tag, err);
                        sleep(Duration::from_millis(500));
                        continue 'inner_retry;
                    }
                }

                loop {
                    let progress = match runtime.block_on(
                        br_client.get_restore_progress(restore_id, target_keyspace_name.clone()),
                    ) {
                        Ok(progress) => progress,
                        Err(err) => {
                            warn!("{} query restore task failed, retry: {:?}", tag, err);
                            sleep(Duration::from_millis(500));
                            continue;
                        }
                    };
                    match progress.status {
                        RestoreState::Succeed => {
                            restored_keyspace = Some(progress);
                            break;
                        }
                        RestoreState::Error => {
                            let err = &progress.error;
                            if err.contains("BackupEmptyForKeyspace") {
                                warn!("{} backup is empty, retry another backup", tag);
                                continue 'next_restore;
                            }
                            if err.contains("WalChunkIntegrityError") {
                                warn!("{} backup has a WAL integrity error, retry another backup", tag;
                                    "err" => err);
                                BROKEN_BACKUP_COUNTER.fetch_add(1, Ordering::SeqCst);
                                continue 'next_restore;
                            }
                            if err.contains("RejectReplayRestore") {
                                warn!("{} backup is rejected for replay restore", tag);
                                continue 'next_restore;
                            }
                            if is_retryable_restore_error(err) {
                                warn!("{} restore failed transiently, retry", tag; "err" => err);
                                sleep(Duration::from_millis(500));
                                continue 'inner_retry;
                            }
                            panic!("{} restore failed: {}", tag, err);
                        }
                        _ => sleep(Duration::from_millis(500)),
                    }
                }

                keyspace_manager.restore_keyspace(&tag, backup.clone(), target_keyspace);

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
                panic!("{} RfengineHttpError retry limit exceeded", tag);
            });
            info!("{} restore keyspace success", tag; "res" => ?restored_keyspace);
            RESTORE_COUNTER.fetch_add(1, Ordering::Relaxed);

            assert!(restored_keyspace.tolerated_err <= tolerate_err);
            if restored_keyspace.tolerated_err > 0 {
                RESTORE_TOLERATED_ERR_COUNTER
                    .fetch_add(restored_keyspace.tolerated_err, Ordering::Relaxed);
            }

            let Some(remaining) = remaining_timeout(start_time, timeout) else {
                break;
            };
            sleep(Duration::from_secs(rng.gen_range(0..10)).min(remaining));
        }
        info!("restore keyspace thread exit");
    })
}

fn is_retryable_restore_error(err: &str) -> bool {
    [
        "RfengineHttpRequestError",
        "SpitRegionsError",
        "RfengineDfsWorkerUnhealthy",
        "HttpRequestError",
        "BackupErrorOnStores",
        "MetaNotFound",
        "BackupTaskConflict",
    ]
    .iter()
    .any(|kind| err.contains(kind))
}

#[test]
fn test_backup_task_conflict_is_retryable() {
    assert!(is_retryable_restore_error("BackupTaskConflict"));
}
