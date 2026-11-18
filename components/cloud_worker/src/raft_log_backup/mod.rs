// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Backup scheduling from PD keyspace config.

use std::{collections::HashMap, future::Future, sync::Arc, time::Duration};

use futures::{StreamExt, stream::FuturesUnordered};
use native_br::{error::Result, gc::GcService, raft_log_backup::RaftLogBackupClient};
use pd_client::{PdClient, keyspace_config::KeyspaceConfigProvider};
use rfstore::store::raft_log_backup::policy::BackupPolicy;
use tikv_util::{backoff::ExponentialBackoff, warn};
use tokio::{
    runtime::Handle,
    sync::{Semaphore, watch},
    time::Instant,
};
use tokio_util::time::{DelayQueue, delay_queue::Key};

const MAX_CONCURRENT_REQUESTS: usize = 8;
const GC_SERVICE_NAME: &str = "raft_log_backup";
const GC_REFRESH_INTERVAL: Duration = Duration::from_secs(60 * 60);

/// Owns automatic backup scheduling. PD metadata is the policy source.
/// Dropping the controller stops scheduling and preserves service-safe-point
/// TTLs.
pub struct RaftLogBackupController {
    task: tokio::task::JoinHandle<()>,
}

impl RaftLogBackupController {
    /// Starts scheduling from PD keyspace metadata and future changes.
    pub fn new(
        runtime: &Handle,
        pd_client: Arc<dyn PdClient>,
        client: RaftLogBackupClient,
    ) -> Self {
        let config = Arc::new(KeyspaceConfigProvider::default());
        let schedule = run(
            BackupPolicy::new(config.clone()),
            config.subscribe(),
            pd_client.clone(),
            client,
        );
        let watch = config.run(pd_client);
        let task = runtime.spawn(async move {
            tokio::select! {
                _ = watch => {}
                _ = schedule => {}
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

struct ScheduledBackup {
    // None relinquishes management after in-flight work and GC cleanup finish.
    interval: Option<Duration>,
    safe_ts: Option<u64>,
    next_backup: Instant,
    next_refresh: Instant,
    in_flight: bool,
    timer: Option<Key>,
    backoff: ExponentialBackoff,
}

impl ScheduledBackup {
    fn new(interval: Duration) -> Self {
        Self {
            interval: Some(interval),
            safe_ts: None,
            next_backup: Instant::now() + interval,
            next_refresh: Instant::now(),
            in_flight: false,
            timer: None,
            backoff: Self::backoff(),
        }
    }

    fn backoff() -> ExponentialBackoff {
        ExponentialBackoff::new(Duration::from_secs(1), Duration::from_secs(60), usize::MAX)
    }

    fn action(&self) -> Action {
        if self.interval.is_none() {
            return Action::Release;
        }
        if self.safe_ts.is_none() {
            return Action::Pin;
        }
        if self.next_backup <= Instant::now() {
            return Action::Backup;
        }
        Action::Refresh
    }

    fn next_delay(&self) -> Duration {
        if self.interval.is_none() || self.safe_ts.is_none() {
            return Duration::ZERO;
        }
        self.next_backup
            .min(self.next_refresh)
            .saturating_duration_since(Instant::now())
    }

    fn schedule(&mut self, queue: &mut DelayQueue<u32>, keyspace: u32, delay: Duration) {
        if let Some(timer) = self.timer.take() {
            queue.remove(&timer);
        }
        self.timer = Some(queue.insert(keyspace, delay));
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Action {
    Pin,
    Backup,
    Refresh,
    Release,
}

async fn run(
    policy: BackupPolicy,
    mut config_changes: watch::Receiver<()>,
    pd_client: Arc<dyn PdClient>,
    client: RaftLogBackupClient,
) {
    config_changes.mark_changed();
    let permits = Semaphore::new(MAX_CONCURRENT_REQUESTS);
    let mut backups = HashMap::<u32, ScheduledBackup>::new();
    let mut queue = DelayQueue::new();
    let mut requests = FuturesUnordered::new();
    loop {
        tokio::select! {
            changed = config_changes.changed() => {
                if changed.is_err() {
                    return;
                }
                let desired = policy.intervals();
                for (&keyspace, backup) in &mut backups {
                    if desired.contains_key(&keyspace) || backup.interval.take().is_none() {
                        continue;
                    }
                    if !backup.in_flight {
                        backup.schedule(&mut queue, keyspace, Duration::ZERO);
                    }
                }
                for (&keyspace, &interval) in desired.iter() {
                    let backup = match backups.entry(keyspace) {
                        std::collections::hash_map::Entry::Occupied(entry) => {
                            let backup = entry.into_mut();
                            if backup.interval == Some(interval) {
                                continue;
                            }
                            backup.interval = Some(interval);
                            backup.next_backup = Instant::now() + interval;
                            backup.backoff = ScheduledBackup::backoff();
                            backup
                        }
                        std::collections::hash_map::Entry::Vacant(entry) => {
                            entry.insert(ScheduledBackup::new(interval))
                        }
                    };
                    // Serialize each keyspace even across removal and re-addition
                    // while a previous request is still running.
                    if !backup.in_flight {
                        backup.schedule(&mut queue, keyspace, backup.next_delay());
                    }
                }
            }
            Some(expired) = queue.next(), if !queue.is_empty() => {
                let keyspace = expired.into_inner();
                let backup = backups.get_mut(&keyspace).unwrap();
                backup.timer = None;
                let action = backup.action();
                let mut safe_ts = backup.safe_ts;
                backup.in_flight = true;
                let pd_client = pd_client.as_ref();
                let client = &client;
                let permits = &permits;
                requests.push(async move {
                    let result = execute(
                        action, keyspace, &mut safe_ts, pd_client,
                        client, permits,
                    ).await;
                    (keyspace, action, safe_ts, result)
                });
            }
            Some((keyspace, action, safe_ts, result)) = requests.next(), if !requests.is_empty() => {
                let backup = backups.get_mut(&keyspace).unwrap();
                backup.in_flight = false;
                backup.safe_ts = safe_ts;
                if result.is_ok() && backup.interval.is_none() && safe_ts.is_none() {
                    backups.remove(&keyspace);
                    continue;
                }
                let delay = match result {
                    Ok(()) => {
                        backup.next_refresh = Instant::now() + GC_REFRESH_INTERVAL;
                        match action {
                            Action::Pin => {}
                            Action::Backup => {
                                if let Some(interval) = backup.interval {
                                    backup.next_backup = Instant::now() + interval;
                                }
                            }
                            Action::Refresh | Action::Release => {}
                        }
                        backup.backoff = ScheduledBackup::backoff();
                        backup.next_delay()
                    }
                    Err(err) => {
                        warn!("raft-log backup request failed"; "keyspace" => keyspace, "err" => ?err);
                        backup.backoff.next_delay().unwrap()
                    }
                };
                backup.schedule(&mut queue, keyspace, delay);
            }
        }
    }
}

/// Keeps GC pinned while waiting for admission or a slow backup. Renewal is
/// independent of the concurrency limit on Store and backup requests.
async fn renew_while<T>(
    pd: &dyn PdClient,
    keyspace: u32,
    safe_ts: u64,
    request: impl Future<Output = Result<T>>,
) -> Result<T> {
    let gc = GcService::Keyspace {
        name: GC_SERVICE_NAME,
        keyspace_id: keyspace,
    };
    let mut refresh =
        tokio::time::interval_at(Instant::now() + GC_REFRESH_INTERVAL, GC_REFRESH_INTERVAL);
    tokio::pin!(request);
    loop {
        tokio::select! {
            result = &mut request => return result,
            _ = refresh.tick() => {
                match gc.update(pd, safe_ts).await {
                    Ok(()) => {}
                    // A TTL overrun can lose the retained history. Stop the
                    // request instead of accepting a gap in backup continuity.
                    Err(err @ native_br::error::Error::PdError(
                        pd_client::Error::UnsafeServiceGcSafePoint { .. },
                    )) => return Err(err),
                    Err(err) => {
                        warn!("raft-log backup GC renewal failed"; "keyspace" => keyspace, "safe_ts" => safe_ts, "err" => ?err);
                        refresh.reset_after(Duration::from_secs(1));
                    }
                }
            }
        }
    }
}

async fn execute(
    action: Action,
    keyspace: u32,
    safe_ts: &mut Option<u64>,
    pd: &dyn PdClient,
    client: &RaftLogBackupClient,
    permits: &Semaphore,
) -> Result<()> {
    let gc = GcService::Keyspace {
        name: GC_SERVICE_NAME,
        keyspace_id: keyspace,
    };
    match action {
        Action::Pin => {
            *safe_ts = Some(gc.pin(pd).await?);
            return Ok(());
        }
        Action::Release => {
            gc.remove(pd).await?;
            *safe_ts = None;
            return Ok(());
        }
        Action::Refresh => return gc.update(pd, safe_ts.unwrap()).await,
        Action::Backup => {}
    }
    let boundary = safe_ts.unwrap();
    gc.update(pd, boundary).await?;
    let request = async {
        let _permit = permits.acquire().await.unwrap();
        let backup_ts = pd.get_tso().await?.into_inner();
        client.backup(keyspace, backup_ts, false).await?;
        Ok(backup_ts)
    };
    let backup_ts = renew_while(pd, keyspace, boundary, request).await?;
    // Publish success is the only event that advances retained history.
    *safe_ts = Some(backup_ts);
    gc.update(pd, backup_ts).await
}

#[cfg(test)]
mod testing;

#[cfg(test)]
mod tests {
    use native_br::gc::SERVICE_SAFE_POINT_TTL;

    use super::{testing::GcProbe, *};

    #[tokio::test(start_paused = true)]
    async fn test_gc_renews_while_admission_is_blocked_and_backup_fails() {
        let pd = GcProbe::default();
        pd.respond_on(
            2,
            Err(pd_client::Error::Other("temporary PD failure".into())),
        );
        let permits = Semaphore::new(0);
        let request = async {
            let _permit = permits.acquire().await.unwrap();
            Err::<(), _>(native_br::error::Error::Stopped)
        };
        let unblock = async {
            tokio::time::sleep(SERVICE_SAFE_POINT_TTL + GC_REFRESH_INTERVAL).await;
            permits.add_permits(1);
        };
        let (result, ()) = tokio::join!(renew_while(&pd, 42, 100, request), unblock);
        result.unwrap_err();
        let updates = pd.updates();
        assert!(updates.len() >= 13);
        assert!(updates.iter().all(|renewal| renewal.keyspace == 42
            && renewal.service == GC_SERVICE_NAME
            && renewal.safe_point == 100
            && renewal.ttl == SERVICE_SAFE_POINT_TTL));
    }

    #[tokio::test(start_paused = true)]
    async fn test_gc_boundary_loss_stops_pending_backup() {
        let pd = GcProbe::default();
        let request = std::future::pending::<Result<()>>();
        let lose_protection = async {
            tokio::time::sleep(GC_REFRESH_INTERVAL).await;
            // An expired service barrier lets GC collect the requested history.
            pd.respond_on(
                pd.updates().len() + 1,
                Err(pd_client::Error::UnsafeServiceGcSafePoint {
                    requested: 100.into(),
                    current_minimal: 200.into(),
                }),
            );
        };
        let (result, ()) = tokio::join!(renew_while(&pd, 42, 100, request), lose_protection);
        assert!(matches!(
            result,
            Err(native_br::error::Error::PdError(
                pd_client::Error::UnsafeServiceGcSafePoint { .. },
            )),
        ));
        assert!(pd.updates().iter().all(|renewal| renewal.keyspace == 42
            && renewal.service == GC_SERVICE_NAME
            && renewal.safe_point == 100));
    }

    #[tokio::test(start_paused = true)]
    async fn test_interval_changes_preserve_gc_renewal_deadline() {
        let mut backup = ScheduledBackup::new(SERVICE_SAFE_POINT_TTL);
        backup.safe_ts = Some(100);
        backup.next_refresh = Instant::now() + GC_REFRESH_INTERVAL;
        tokio::time::advance(GC_REFRESH_INTERVAL).await;
        backup.interval = Some(SERVICE_SAFE_POINT_TTL * 2);
        backup.next_backup = Instant::now() + SERVICE_SAFE_POINT_TTL * 2;
        assert_eq!(backup.next_delay(), Duration::ZERO);
        assert_eq!(backup.action(), Action::Refresh);
    }

    #[tokio::test]
    async fn test_readded_policy_repins_gc_after_in_flight_release() {
        let mut backup = ScheduledBackup::new(Duration::from_secs(300));
        backup.safe_ts = Some(100);
        backup.interval = None;
        assert_eq!(backup.action(), Action::Release);
        // Re-add while the release request is running, then finish the release.
        backup.interval = Some(Duration::from_secs(300));
        backup.safe_ts = None;
        assert_eq!(backup.next_delay(), Duration::ZERO);
        assert_eq!(backup.action(), Action::Pin);
    }
}
