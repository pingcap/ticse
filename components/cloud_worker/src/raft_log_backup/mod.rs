// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Backup scheduling and GC protection from PD keyspace config.

use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use native_br::{error::Result, gc::SERVICE_SAFE_POINT_TTL, raft_log_backup::RaftLogBackupClient};
use pd_client::{PdClient, PdFuture, keyspace_config::KeyspaceConfigProvider};
use rfstore::store::raft_log_backup::policy::BackupPolicy;
use tikv_util::{backoff::ExponentialBackoff, warn};
use tokio::{runtime::Handle, task::JoinHandle, time::sleep};
use tokio_util::sync::CancellationToken;

const GC_REFRESH_INTERVAL: Duration = Duration::from_secs(60 * 60);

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
        let manage_tasks = manage_keyspace_tasks(
            BackupPolicy::new(config.clone()),
            Arc::new(KeyspaceTaskRunner {
                pd_client: pd_client.clone(),
                client,
            }),
        );
        let watch_config = config.run(pd_client);
        let task = runtime.spawn(async move {
            tokio::select! {
                _ = watch_config => {}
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

async fn manage_keyspace_tasks(policy: BackupPolicy, task_runner: Arc<KeyspaceTaskRunner>) {
    let mut config_changes = policy.subscribe();
    let mut stop_guards = HashMap::new();
    loop {
        let enabled_keyspaces = policy.enabled_keyspaces();
        stop_guards.retain(|keyspace_id, _| enabled_keyspaces.contains(keyspace_id));
        for keyspace_id in enabled_keyspaces {
            stop_guards.entry(keyspace_id).or_insert_with(|| {
                spawn_managed_keyspace_task(keyspace_id, policy.clone(), task_runner.clone())
                    .drop_guard()
            });
        }
        if config_changes.changed().await.is_err() {
            return;
        }
    }
}

fn spawn_managed_keyspace_task(
    keyspace_id: u32,
    policy: BackupPolicy,
    task_runner: Arc<KeyspaceTaskRunner>,
) -> CancellationToken {
    let stop = CancellationToken::new();
    let task_stop = stop.clone();
    drop(tokio::spawn(async move {
        let mut gc_barrier = GcBarrier {
            keyspace_id,
            checkpoint_id: format!("raft_log_backup_{:032x}", rand::random::<u128>()),
            pending_renewal: None,
        };
        tokio::select! {
            biased;
            _ = task_stop.cancelled() => {}
            _ = task_runner.run_keyspace(keyspace_id, &policy, &mut gc_barrier) => {}
        }
        gc_barrier.release(task_runner.pd_client.as_ref()).await;
    }));
    stop
}

struct KeyspaceTaskRunner {
    pd_client: Arc<dyn PdClient>,
    client: RaftLogBackupClient,
}

impl KeyspaceTaskRunner {
    async fn run_keyspace(
        &self,
        keyspace_id: u32,
        policy: &BackupPolicy,
        gc_barrier: &mut GcBarrier,
    ) {
        let last_safe_backup_ts =
            AtomicU64::new(self.load_initial_gc_safe_point(keyspace_id).await);
        tokio::join!(
            self.run_backups(keyspace_id, &last_safe_backup_ts, policy),
            gc_barrier.renew(self.pd_client.as_ref(), &last_safe_backup_ts),
        );
    }

    async fn load_initial_gc_safe_point(&self, keyspace_id: u32) -> u64 {
        let mut backoff = retry_backoff();
        loop {
            match self.client.keyspace_gc_safe_point(keyspace_id).await {
                Ok(safe_point) => return safe_point,
                Err(err) => {
                    warn!("failed to read initial raft-log backup GC safe point";
                        "keyspace_id" => keyspace_id, "err" => ?err);
                    sleep(backoff.next_delay().unwrap()).await;
                }
            }
        }
    }

    async fn run_backups(
        &self,
        keyspace_id: u32,
        last_safe_backup_ts: &AtomicU64,
        policy: &BackupPolicy,
    ) {
        let mut config_changes = policy.subscribe();
        loop {
            let Some(interval) = policy.backup_interval(keyspace_id) else {
                // A rapid re-enable can supersede removal before the
                // lifecycle manager observes it.
                if config_changes.changed().await.is_err() {
                    return;
                }
                continue;
            };
            let mut delay = interval;
            let mut backoff = retry_backoff();
            loop {
                tokio::select! {
                    biased;
                    changed = config_changes.wait_for(|_| policy.backup_interval(keyspace_id) != Some(interval)) => {
                        if changed.is_err() {
                            return;
                        }
                        break;
                    }
                    _ = sleep(delay) => {}
                }
                delay = match self.backup_keyspace(keyspace_id, last_safe_backup_ts).await {
                    Ok(()) => {
                        backoff = retry_backoff();
                        interval
                    }
                    Err(err) => {
                        warn!("raft-log backup failed"; "keyspace_id" => keyspace_id, "err" => ?err);
                        backoff.next_delay().unwrap()
                    }
                };
            }
        }
    }

    async fn backup_keyspace(
        &self,
        keyspace_id: u32,
        last_safe_backup_ts: &AtomicU64,
    ) -> Result<()> {
        let pd_gc_safe_point = self.client.keyspace_gc_safe_point(keyspace_id).await?;
        let previous_safe_backup_ts = last_safe_backup_ts.swap(pd_gc_safe_point, Ordering::Relaxed);
        if pd_gc_safe_point != previous_safe_backup_ts {
            warn!("raft-log backup GC safe point differs from the last safe backup timestamp";
                "keyspace_id" => keyspace_id,
                "last_safe_backup_ts" => previous_safe_backup_ts,
                "pd_gc_safe_point" => pd_gc_safe_point);
        }
        let backup_ts = self.pd_client.get_tso().await?.into_inner();
        self.client.backup(keyspace_id, backup_ts, false).await?;
        last_safe_backup_ts.store(backup_ts, Ordering::Relaxed);
        Ok(())
    }
}

struct GcBarrier {
    keyspace_id: u32,
    checkpoint_id: String,
    pending_renewal: Option<PdFuture<u64>>,
}

impl GcBarrier {
    async fn renew(&mut self, pd_client: &dyn PdClient, last_safe_backup_ts: &AtomicU64) {
        let mut backoff = retry_backoff();
        loop {
            let safe_point = last_safe_backup_ts.load(Ordering::Relaxed);
            let renewal = pd_client.update_keyspace_service_safe_point(
                self.keyspace_id,
                self.checkpoint_id.clone(),
                safe_point.into(),
                SERVICE_SAFE_POINT_TTL,
            );
            let result = self.pending_renewal.insert(renewal).await;
            self.pending_renewal = None;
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

    async fn release(self, pd_client: &dyn PdClient) {
        // Cancellation can drop the runner during an RPC. Finish that renewal
        // before removing the barrier so it cannot recreate the barrier later.
        if let Some(renewal) = self.pending_renewal {
            let _ = renewal.await;
        }
        let mut backoff = retry_backoff();
        while let Err(err) = pd_client
            .remove_keyspace_service_safe_point(self.keyspace_id, self.checkpoint_id.clone())
            .await
        {
            warn!("failed to remove raft-log backup GC safe point";
                "keyspace_id" => self.keyspace_id, "checkpoint_id" => &self.checkpoint_id,
                "err" => ?err);
            sleep(backoff.next_delay().unwrap()).await;
        }
    }
}

fn retry_backoff() -> ExponentialBackoff {
    ExponentialBackoff::new(Duration::from_secs(1), Duration::from_secs(60), usize::MAX)
}
