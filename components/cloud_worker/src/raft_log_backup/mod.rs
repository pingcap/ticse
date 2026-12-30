// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Backup scheduling and GC protection from PD keyspace config.

use std::{
    collections::HashMap,
    future::Future,
    mem,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use native_br::{
    error::{Error, Result},
    gc::SERVICE_SAFE_POINT_TTL,
    metrics::{
        RAFT_LOG_BACKUP_KEYSPACE_DURATION_SECONDS, RAFT_LOG_BACKUP_MANIFEST_GC,
        RAFT_LOG_BACKUP_MANIFESTS,
    },
    raft_log_backup::RaftLogBackupClient,
};
use pd_client::{PdClient, keyspace_config::KeyspaceConfigProvider};
use rfstore::store::raft_log_backup::policy::BackupPolicy;
use tikv_util::{DeferContext, backoff::ExponentialBackoff, error, warn};
use tokio::{
    runtime::Handle,
    task::JoinHandle,
    time::{Instant, sleep, sleep_until},
};

const GC_REFRESH_INTERVAL: Duration = Duration::from_secs(60 * 60);
const MANIFEST_GC_INTERVAL: Duration = Duration::from_secs(60 * 60);

/// Owns automatic backup scheduling and GC protection from PD policy.
pub struct RaftLogBackupController {
    task: JoinHandle<()>,
}

impl RaftLogBackupController {
    /// Starts scheduling from PD keyspace metadata and future changes.
    pub fn new(
        runtime: &Handle,
        pd_client: Arc<dyn PdClient>,
        client: RaftLogBackupClient,
    ) -> Self {
        let config = Arc::new(KeyspaceConfigProvider::default());
        let watch_config = config.clone().run(pd_client.clone());
        let manage_tasks =
            manage_keyspace_tasks(BackupPolicy::new(config), pd_client, Arc::new(client));
        let task = runtime.spawn(async move {
            tokio::select! {
                _ = watch_config => warn!("raft-log backup keyspace config provider exited unexpectedly"),
                _ = manage_tasks => {}
            }
        });
        Self { task }
    }
}

impl Drop for RaftLogBackupController {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn manage_keyspace_tasks(
    policy: BackupPolicy,
    pd_client: Arc<dyn PdClient>,
    client: Arc<RaftLogBackupClient>,
) {
    let mut config_changes = policy.subscribe();
    let mut tasks = HashMap::new();
    loop {
        let enabled_keyspaces = policy.enabled_keyspaces();
        tasks.retain(|keyspace_id, _| enabled_keyspaces.contains(keyspace_id));
        for keyspace_id in enabled_keyspaces {
            tasks.entry(keyspace_id).or_insert_with(|| {
                let runner = KeyspaceBackupRunner::new(
                    keyspace_id,
                    policy.clone(),
                    pd_client.clone(),
                    client.clone(),
                );
                let task = tokio::spawn(runner.run());
                DeferContext::new(move || task.abort())
            });
        }
        if let Err(err) = config_changes.changed().await {
            warn!("raft-log backup manager lost its keyspace config watch"; "err" => ?err);
            return;
        }
    }
}

struct KeyspaceBackupRunner {
    keyspace_id: u32,
    policy: BackupPolicy,
    pd_client: Arc<dyn PdClient>,
    client: Arc<RaftLogBackupClient>,
    checkpoint_id: String,
}

struct BackupSchedule {
    last_backup_at: Instant,
    retry_at: Instant,
    backoff: ExponentialBackoff,
    backups_since_snapshot_request: u64,
    next_manifest_gc: Option<Instant>,
    manifest_count: usize,
}

impl BackupSchedule {
    // Each runner contributes to one worker-wide gauge without a keyspace label.
    fn set_manifest_count(&mut self, count: usize) {
        RAFT_LOG_BACKUP_MANIFESTS.add(count as i64 - self.manifest_count as i64);
        self.manifest_count = count;
    }
}

impl Drop for BackupSchedule {
    fn drop(&mut self) {
        self.set_manifest_count(0);
    }
}

impl KeyspaceBackupRunner {
    fn new(
        keyspace_id: u32,
        policy: BackupPolicy,
        pd_client: Arc<dyn PdClient>,
        client: Arc<RaftLogBackupClient>,
    ) -> Self {
        Self {
            keyspace_id,
            policy,
            pd_client,
            client,
            checkpoint_id: format!("raft_log_backup_{:032x}", rand::random::<u128>()),
        }
    }

    async fn run(self) {
        let last_safe_backup_ts = AtomicU64::new(self.load_initial_gc_safe_point().await);
        let backups = async {
            let mut config_changes = self.policy.subscribe();
            let started_at = Instant::now();
            let mut schedule = BackupSchedule {
                last_backup_at: started_at,
                retry_at: started_at,
                backoff: retry_backoff(),
                backups_since_snapshot_request: 0,
                next_manifest_gc: None,
                manifest_count: 0,
            };
            loop {
                let next_backup = self
                    .reconcile_backup(&mut schedule, &last_safe_backup_ts)
                    .await;
                let changed = match next_backup {
                    Some(backup) => tokio::select! {
                        changed = config_changes.changed() => changed,
                        _ = sleep_until(schedule.next_manifest_gc.map_or(backup, |gc| gc.min(backup))) => continue,
                    },
                    None => config_changes.changed().await,
                };
                if let Err(err) = changed {
                    warn!("raft-log backup runner lost its keyspace config watch";
                        "keyspace_id" => self.keyspace_id, "checkpoint_id" => &self.checkpoint_id,
                        "err" => ?err);
                    break;
                }
            }
        };
        tokio::join!(backups, self.renew_gc_safe_point(&last_safe_backup_ts));
    }

    async fn reconcile_backup(
        &self,
        schedule: &mut BackupSchedule,
        last_safe_backup_ts: &AtomicU64,
    ) -> Option<Instant> {
        let keyspace_id = self.keyspace_id;
        let interval = self.policy.backup_interval(keyspace_id)?;
        let now = Instant::now();
        let backup_at = (schedule.last_backup_at + interval).max(schedule.retry_at);
        let retention = self.policy.backup_retention(keyspace_id);
        let gc_due = match schedule.next_manifest_gc {
            Some(next) => now >= next,
            None => retention.is_some() || now >= backup_at,
        };
        if gc_due {
            let gc = self.client.gc_manifests(keyspace_id, retention);
            let retained = match time_keyspace_operation("manifest_gc", gc).await {
                Ok(retained) => {
                    RAFT_LOG_BACKUP_MANIFEST_GC
                        .with_label_values(&["success"])
                        .inc();
                    retained
                }
                Err(err) => {
                    // A partially completed sweep may have removed the last manifest.
                    RAFT_LOG_BACKUP_MANIFEST_GC
                        .with_label_values(&["error"])
                        .inc();
                    warn!("raft-log manifest GC failed"; "keyspace_id" => keyspace_id, "err" => ?err);
                    0
                }
            };
            schedule.set_manifest_count(retained);
            schedule.next_manifest_gc = Some(Instant::now() + MANIFEST_GC_INTERVAL);
        }
        if Instant::now() < backup_at {
            return Some(backup_at);
        }

        // The count can grow indefinitely while periodic refresh is disabled.
        let backup_count = schedule.backups_since_snapshot_request.saturating_add(1);
        let periodic_refresh = self
            .policy
            .initial_snapshot_interval(keyspace_id)
            .is_some_and(|interval| backup_count >= interval.get());
        // Store export state can outlive the last manifest. Its segments may
        // already have been reclaimed, even for an idle Region.
        let force_generate_initial_snapshot = schedule.manifest_count == 0 || periodic_refresh;
        let backup = self.backup(last_safe_backup_ts, force_generate_initial_snapshot);
        if let Err(err) = time_keyspace_operation("backup", backup).await {
            warn!("raft-log backup failed"; "keyspace_id" => keyspace_id, "err" => ?err);
            let delay = schedule.backoff.next_delay().unwrap();
            schedule.retry_at = Instant::now() + delay;
            return Some(schedule.retry_at);
        }

        schedule.last_backup_at = Instant::now();
        schedule.retry_at = schedule.last_backup_at;
        schedule.backoff = retry_backoff();
        schedule.set_manifest_count(schedule.manifest_count + 1);
        schedule.backups_since_snapshot_request = if periodic_refresh { 0 } else { backup_count };
        Some(schedule.last_backup_at + interval)
    }

    async fn backup(
        &self,
        last_safe_backup_ts: &AtomicU64,
        force_generate_initial_snapshot: bool,
    ) -> Result<()> {
        let keyspace_id = self.keyspace_id;
        let pd_gc_safe_point = self.client.keyspace_gc_safe_point(keyspace_id).await?;
        // PD can advance past the renewal target if the service safe point expires.
        let previous_safe_backup_ts =
            last_safe_backup_ts.fetch_max(pd_gc_safe_point, Ordering::Relaxed);
        if pd_gc_safe_point > previous_safe_backup_ts {
            error!("raft-log backup GC safe point advanced beyond the retention timestamp";
                "keyspace_id" => keyspace_id,
                "last_safe_backup_ts" => previous_safe_backup_ts,
                "pd_gc_safe_point" => pd_gc_safe_point);
        }
        // A timestamp allocated by the default TSO group can be ahead of the source
        // group.
        let backup_ts = self.pd_client.get_min_tso().await?.into_inner();
        let retained_ts = previous_safe_backup_ts.max(pd_gc_safe_point);
        if backup_ts <= retained_ts {
            return Err(Error::BackupError(format!(
                "minimum TSO {backup_ts} has not advanced past the retained timestamp {retained_ts}"
            )));
        }
        self.client
            .backup(keyspace_id, backup_ts, force_generate_initial_snapshot)
            .await?;
        last_safe_backup_ts.store(backup_ts, Ordering::Relaxed);
        Ok(())
    }

    async fn load_initial_gc_safe_point(&self) -> u64 {
        let mut backoff = retry_backoff();
        loop {
            match self.client.keyspace_gc_safe_point(self.keyspace_id).await {
                Ok(safe_point) => return safe_point,
                Err(err) => {
                    warn!("failed to read initial raft-log backup GC safe point";
                        "keyspace_id" => self.keyspace_id, "err" => ?err);
                    sleep(backoff.next_delay().unwrap()).await;
                }
            }
        }
    }

    async fn renew_gc_safe_point(&self, last_safe_backup_ts: &AtomicU64) {
        let mut backoff = retry_backoff();
        loop {
            let safe_point = last_safe_backup_ts.load(Ordering::Relaxed);
            let result = self
                .pd_client
                .update_keyspace_service_safe_point(
                    self.keyspace_id,
                    self.checkpoint_id.clone(),
                    safe_point.into(),
                    SERVICE_SAFE_POINT_TTL,
                )
                .await;
            let delay = match result {
                Ok(_) => {
                    backoff = retry_backoff();
                    GC_REFRESH_INTERVAL
                }
                Err(err) => {
                    warn!("failed to renew raft-log backup GC safe point";
                        "keyspace_id" => self.keyspace_id, "checkpoint_id" => &self.checkpoint_id,
                        "safe_point" => safe_point, "err" => ?err);
                    backoff.next_delay().unwrap()
                }
            };
            sleep(delay).await;
        }
    }
}

impl Drop for KeyspaceBackupRunner {
    fn drop(&mut self) {
        if self.policy.backup_interval(self.keyspace_id).is_some() {
            // Preserve GC protection across a worker handoff until the TTL expires.
            return;
        }
        let runtime = match Handle::try_current() {
            Ok(runtime) => runtime,
            Err(err) => {
                // Runtime shutdown can drop tasks without an active runtime context.
                warn!("raft-log backup GC safe point cleanup skipped without an active runtime";
                    "keyspace_id" => self.keyspace_id, "checkpoint_id" => &self.checkpoint_id,
                    "err" => ?err);
                return;
            }
        };
        let keyspace_id = self.keyspace_id;
        let checkpoint_id = mem::take(&mut self.checkpoint_id);
        let pd_client = self.pd_client.clone();
        let cleanup_task = runtime.spawn(async move {
            let mut backoff = retry_backoff();
            while let Err(err) = pd_client
                .remove_keyspace_service_safe_point(keyspace_id, checkpoint_id.clone())
                .await
            {
                warn!("failed to remove raft-log backup GC safe point";
                    "keyspace_id" => keyspace_id, "checkpoint_id" => &checkpoint_id,
                    "err" => ?err);
                sleep(backoff.next_delay().unwrap()).await;
            }
        });
        drop(cleanup_task);
    }
}

async fn time_keyspace_operation<T>(
    operation: &'static str,
    task: impl Future<Output = Result<T>>,
) -> Result<T> {
    let start = Instant::now();
    let result = task.await;
    let outcome = if result.is_ok() { "success" } else { "error" };
    RAFT_LOG_BACKUP_KEYSPACE_DURATION_SECONDS
        .with_label_values(&[operation, outcome])
        .observe(start.elapsed().as_secs_f64());
    result
}

fn retry_backoff() -> ExponentialBackoff {
    ExponentialBackoff::new(Duration::from_secs(1), Duration::from_secs(60), usize::MAX)
}

#[cfg(test)]
mod tests {
    use futures::{StreamExt, stream};
    use kvengine::dfs::InMemFs;
    use kvproto::keyspacepb::KeyspaceMeta;
    use pd_client::{KeyspacesStream, PdFuture};
    use rfstore::store::raft_log_backup::policy::RAFT_LOG_BACKUP_INTERVAL;
    use security::GetSecurityManager;
    use tokio::{sync::mpsc, time::timeout};

    use super::*;

    struct GcRemovalProbe(mpsc::UnboundedSender<u32>);

    impl GetSecurityManager for GcRemovalProbe {}

    impl PdClient for GcRemovalProbe {
        fn get_cluster_id(&self) -> pd_client::Result<u64> {
            Ok(1)
        }

        fn watch_keyspaces(&self) -> PdFuture<KeyspacesStream> {
            let mut enabled = KeyspaceMeta::default();
            enabled.set_id(1);
            enabled
                .config
                .insert(RAFT_LOG_BACKUP_INTERVAL.to_owned(), "10s".to_owned());
            let stream = stream::iter([Ok(vec![enabled])])
                .chain(stream::pending())
                .boxed();
            Box::pin(async move { Ok(stream) })
        }

        fn remove_keyspace_service_safe_point(&self, keyspace_id: u32, _: String) -> PdFuture<u64> {
            self.0.send(keyspace_id).unwrap();
            Box::pin(async { Ok(0) })
        }
    }

    #[test]
    fn test_runner_drop_removes_gc_safe_point_only_for_disabled_backup() {
        let (removals, mut removed) = mpsc::unbounded_channel();
        let pd_client = Arc::new(GcRemovalProbe(removals));
        let client = Arc::new(
            RaftLogBackupClient::new(
                pd_client.clone(),
                Arc::new(InMemFs::new()),
                Default::default(),
            )
            .unwrap(),
        );
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(async {
                let config = Arc::new(KeyspaceConfigProvider::default());
                let policy = BackupPolicy::new(config.clone());
                let mut applied = policy.subscribe();
                let watch_config = tokio::spawn(config.run(pd_client.clone()));
                applied.changed().await.unwrap();
                for keyspace_id in [1, 2] {
                    drop(KeyspaceBackupRunner::new(
                        keyspace_id,
                        policy.clone(),
                        pd_client.clone(),
                        client.clone(),
                    ));
                }

                assert_eq!(
                    timeout(Duration::from_secs(1), removed.recv())
                        .await
                        .unwrap(),
                    Some(2)
                );
                timeout(Duration::from_secs(1), removed.recv())
                    .await
                    .expect_err("drop must preserve the safe point while backup is enabled");
                watch_config.abort();
            });
    }
}
