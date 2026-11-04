// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Config-driven export control and backup scheduling for managed keyspaces.

use std::{collections::HashMap, future::Future, sync::Arc, time::Duration};

use futures::{StreamExt, stream::FuturesUnordered};
use native_br::{
    backup_worker::BackupWorkerHandle, error::Result, gc::GcService,
    raft_group_backup::RaftGroupBackupClient,
};
use pd_client::PdClient;
use tikv_util::{backoff::ExponentialBackoff, config::ReadableDuration, warn};
use tokio::{
    runtime::Handle,
    sync::{Semaphore, watch},
    time::Instant,
};
use tokio_util::time::{DelayQueue, delay_queue::Key};

const MAX_CONCURRENT_REQUESTS: usize = 8;
const GC_SERVICE_NAME: &str = "raft_group_backup";
const GC_REFRESH_INTERVAL: Duration = Duration::from_secs(60 * 60);

/// A managed keyspace. A zero interval disables export; a positive interval
/// enables export and periodically creates a backup.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub struct RaftGroupBackup {
    pub keyspace: u32,
    pub interval: ReadableDuration,
}

impl RaftGroupBackup {
    /// Indexes policies by keyspace, rejecting duplicate ownership entries.
    pub fn intervals(exports: &[Self]) -> std::result::Result<HashMap<u32, Duration>, String> {
        let mut intervals = HashMap::with_capacity(exports.len());
        for export in exports {
            if intervals
                .insert(export.keyspace, export.interval.0)
                .is_some()
            {
                return Err(format!(
                    "duplicate raft-group-backup keyspace {}",
                    export.keyspace
                ));
            }
        }
        Ok(intervals)
    }
}

/// Reconciles configuration changes and schedules backups through a shared
/// worker. Removing a keyspace relinquishes management and cancels future
/// backups, leaving its TiKV export mode unchanged. In-flight requests may
/// finish. Dropping the controller stops scheduling.
pub struct RaftGroupBackupController {
    desired: watch::Sender<HashMap<u32, Duration>>,
}

impl RaftGroupBackupController {
    /// Starts an idle controller on the supplied runtime. The client owns
    /// request timeouts and retries; failed reconciles use per-keyspace
    /// backoff.
    pub fn new(
        runtime: &Handle,
        client: RaftGroupBackupClient,
        pd_client: Arc<dyn PdClient>,
        backup_worker: BackupWorkerHandle,
    ) -> Self {
        let (desired, receiver) = watch::channel(HashMap::new());
        runtime.spawn(run(receiver, Arc::new(client), pd_client, backup_worker));
        Self { desired }
    }

    /// Replaces desired policy atomically. Unchanged keyspaces retain their
    /// timers and mode; pending changes coalesce to the latest policy.
    pub fn update(&self, exports: &[RaftGroupBackup]) -> std::result::Result<(), String> {
        let desired = RaftGroupBackup::intervals(exports)?;
        self.desired.send_if_modified(|current| {
            if *current == desired {
                return false;
            }
            *current = desired;
            true
        });
        Ok(())
    }
}

struct ManagedExport {
    // None relinquishes management after in-flight work and GC cleanup finish.
    interval: Option<Duration>,
    safe_ts: Option<u64>,
    next_backup: Instant,
    next_refresh: Instant,
    enabled: Option<bool>,
    in_flight: bool,
    timer: Option<Key>,
    backoff: ExponentialBackoff,
}

impl ManagedExport {
    fn new(interval: Duration) -> Self {
        Self {
            interval: Some(interval),
            safe_ts: None,
            next_backup: Instant::now() + interval,
            next_refresh: Instant::now(),
            enabled: None,
            in_flight: false,
            timer: None,
            backoff: Self::backoff(),
        }
    }

    fn backoff() -> ExponentialBackoff {
        ExponentialBackoff::new(Duration::from_secs(1), Duration::from_secs(60), usize::MAX)
    }

    fn needs_control(&self, enabled: bool) -> bool {
        self.enabled != Some(enabled) || (enabled && self.safe_ts.is_none())
    }

    fn action(&self) -> Action {
        let Some(interval) = self.interval else {
            return Action::Release;
        };
        let enabled = !interval.is_zero();
        if self.needs_control(enabled) {
            return Action::SetEnabled(enabled);
        }
        if !enabled {
            return Action::Release;
        }
        if self.next_backup <= Instant::now() {
            return Action::Backup;
        }
        Action::Refresh
    }

    fn next_delay(&self) -> Option<Duration> {
        let Some(interval) = self.interval else {
            return Some(Duration::ZERO);
        };
        if self.needs_control(!interval.is_zero()) {
            return Some(Duration::ZERO);
        }
        if interval.is_zero() {
            return self.safe_ts.map(|_| Duration::ZERO);
        }
        Some(
            self.next_backup
                .min(self.next_refresh)
                .saturating_duration_since(Instant::now()),
        )
    }

    fn schedule(&mut self, queue: &mut DelayQueue<u32>, keyspace: u32, delay: Option<Duration>) {
        if let Some(timer) = self.timer.take() {
            queue.remove(&timer);
        }
        self.timer = delay.map(|delay| queue.insert(keyspace, delay));
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Action {
    SetEnabled(bool),
    Backup,
    Refresh,
    Release,
}

async fn run(
    mut desired: watch::Receiver<HashMap<u32, Duration>>,
    client: Arc<RaftGroupBackupClient>,
    pd_client: Arc<dyn PdClient>,
    backup_worker: BackupWorkerHandle,
) {
    let permits = Arc::new(Semaphore::new(MAX_CONCURRENT_REQUESTS));
    let mut exports = HashMap::<u32, ManagedExport>::new();
    let mut queue = DelayQueue::new();
    let mut requests = FuturesUnordered::new();
    loop {
        tokio::select! {
            changed = desired.changed() => {
                if changed.is_err() {
                    return;
                }
                let desired = desired.borrow_and_update();
                for (&keyspace, export) in &mut exports {
                    if !desired.contains_key(&keyspace) {
                        export.interval = None;
                        if !export.in_flight {
                            export.schedule(&mut queue, keyspace, Some(Duration::ZERO));
                        }
                    }
                }
                for (&keyspace, &interval) in desired.iter() {
                    let export = match exports.entry(keyspace) {
                        std::collections::hash_map::Entry::Occupied(entry) => {
                            let export = entry.into_mut();
                            if export.interval == Some(interval) {
                                continue;
                            }
                            export.interval = Some(interval);
                            export.next_backup = Instant::now() + interval;
                            export.backoff = ManagedExport::backoff();
                            export
                        }
                        std::collections::hash_map::Entry::Vacant(entry) => {
                            entry.insert(ManagedExport::new(interval))
                        }
                    };
                    // Serialize each keyspace even across removal and re-addition
                    // while a previous request is still running.
                    if !export.in_flight {
                        export.schedule(&mut queue, keyspace, export.next_delay());
                    }
                }
            }
            Some(expired) = queue.next(), if !queue.is_empty() => {
                let keyspace = expired.into_inner();
                let export = exports.get_mut(&keyspace).unwrap();
                export.timer = None;
                let action = export.action();
                let mut safe_ts = export.safe_ts;
                export.in_flight = true;
                let client = client.clone();
                let pd_client = pd_client.clone();
                let backup_worker = backup_worker.clone();
                let permits = permits.clone();
                requests.push(async move {
                    let result = execute(
                        action, keyspace, &mut safe_ts, &client, pd_client.as_ref(),
                        &backup_worker, &permits,
                    ).await;
                    (keyspace, action, safe_ts, result)
                });
            }
            Some((keyspace, action, safe_ts, result)) = requests.next(), if !requests.is_empty() => {
                let export = exports.get_mut(&keyspace).unwrap();
                export.in_flight = false;
                export.safe_ts = safe_ts;
                if result.is_ok() && export.interval.is_none() && safe_ts.is_none() {
                    exports.remove(&keyspace);
                    continue;
                }
                let delay = match result {
                    Ok(()) => {
                        export.next_refresh = Instant::now() + GC_REFRESH_INTERVAL;
                        match action {
                            Action::SetEnabled(enabled) => export.enabled = Some(enabled),
                            Action::Backup => {
                                if let Some(interval) = export.interval {
                                    export.next_backup = Instant::now() + interval;
                                }
                            }
                            Action::Refresh | Action::Release => {}
                        }
                        export.backoff = ManagedExport::backoff();
                        export.next_delay()
                    }
                    Err(err) => {
                        warn!("raft-group backup request failed"; "keyspace" => keyspace, "err" => ?err);
                        if let Action::SetEnabled(_) = action {
                            // A failed range request may have changed only part
                            // of the keyspace, so reassert the latest desired mode.
                            export.enabled = None;
                        }
                        Some(export.backoff.next_delay().unwrap())
                    }
                };
                export.schedule(&mut queue, keyspace, delay);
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
                        warn!("raft-group backup GC renewal failed"; "keyspace" => keyspace, "safe_ts" => safe_ts, "err" => ?err);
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
    client: &RaftGroupBackupClient,
    pd: &dyn PdClient,
    backup_worker: &BackupWorkerHandle,
    permits: &Semaphore,
) -> Result<()> {
    let gc = GcService::Keyspace {
        name: GC_SERVICE_NAME,
        keyspace_id: keyspace,
    };
    if matches!(action, Action::SetEnabled(true)) && safe_ts.is_none() {
        *safe_ts = Some(gc.pin(pd).await?);
    } else if matches!(action, Action::SetEnabled(true) | Action::Backup) {
        gc.update(pd, safe_ts.unwrap()).await?;
    }
    if matches!(action, Action::Release) {
        gc.remove(pd).await?;
        *safe_ts = None;
        return Ok(());
    }
    if matches!(action, Action::Refresh) {
        return gc.update(pd, safe_ts.unwrap()).await;
    }
    let request = async {
        let _permit = permits.acquire().await.unwrap();
        match action {
            Action::SetEnabled(enabled) => {
                client.set_export_enabled(keyspace, enabled).await?;
                Ok(None)
            }
            Action::Backup => {
                let backup = backup_worker
                    .instant_raft_group_backup(keyspace, false)
                    .await?;
                Ok(Some(backup.backup_ts))
            }
            Action::Refresh | Action::Release => unreachable!(),
        }
    };
    let backup_ts = match *safe_ts {
        Some(ts) => renew_while(pd, keyspace, ts, request).await?,
        None => request.await?,
    };
    if matches!(action, Action::SetEnabled(false)) {
        // Also remove a barrier inherited from a previous controller process.
        gc.remove(pd).await?;
        *safe_ts = None;
        return Ok(());
    }
    if let Some(backup_ts) = backup_ts {
        // Publish success is the only event that advances the retained history.
        *safe_ts = Some(backup_ts);
        gc.update(pd, backup_ts).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use native_br::gc::SERVICE_SAFE_POINT_TTL;
    use pd_client::PdFuture;
    use security::{GetSecurityManager, SecurityManager};
    use txn_types::TimeStamp;

    use super::*;

    struct GcState {
        boundary: u64,
        updates: Vec<(u64, Duration)>,
        fail_at: Option<usize>,
    }

    struct TestPd(Mutex<GcState>);

    impl TestPd {
        fn new(boundary: u64) -> Self {
            Self(Mutex::new(GcState {
                boundary,
                updates: Vec::new(),
                fail_at: None,
            }))
        }
    }

    impl GetSecurityManager for TestPd {
        fn get_security_mgr(&self) -> Arc<SecurityManager> {
            Arc::default()
        }
    }

    impl PdClient for TestPd {
        fn update_keyspace_service_safe_point(
            &self,
            keyspace: u32,
            name: String,
            safe_point: TimeStamp,
            ttl: Duration,
        ) -> PdFuture<u64> {
            assert_eq!(keyspace, 42);
            assert_eq!(name, GC_SERVICE_NAME);
            let mut state = self.0.lock().unwrap();
            state.updates.push((safe_point.into_inner(), ttl));
            let result = if state.fail_at == Some(state.updates.len()) {
                Err(pd_client::Error::Other("temporary PD failure".into()))
            } else if safe_point.into_inner() < state.boundary {
                Err(pd_client::Error::UnsafeServiceGcSafePoint {
                    requested: safe_point,
                    current_minimal: state.boundary.into(),
                })
            } else {
                state.boundary = safe_point.into_inner();
                Ok(state.boundary)
            };
            Box::pin(std::future::ready(result))
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_gc_renews_while_admission_is_blocked_and_backup_fails() {
        let pd = TestPd::new(100);
        pd.0.lock().unwrap().fail_at = Some(2);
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
        let state = pd.0.lock().unwrap();
        assert!(state.updates.len() >= 13);
        assert!(
            state
                .updates
                .iter()
                .all(|&(ts, ttl)| ts == 100 && ttl == SERVICE_SAFE_POINT_TTL)
        );
        assert_eq!(state.boundary, 100);
    }

    #[tokio::test(start_paused = true)]
    async fn test_gc_boundary_loss_stops_pending_backup() {
        let pd = TestPd::new(100);
        let request = std::future::pending::<Result<()>>();
        let lose_protection = async {
            tokio::time::sleep(GC_REFRESH_INTERVAL).await;
            pd.0.lock().unwrap().boundary = 200;
        };
        let (result, ()) = tokio::join!(renew_while(&pd, 42, 100, request), lose_protection);
        assert!(matches!(
            result,
            Err(native_br::error::Error::PdError(
                pd_client::Error::UnsafeServiceGcSafePoint { .. },
            )),
        ));
        assert!(
            pd.0.lock()
                .unwrap()
                .updates
                .iter()
                .all(|&(ts, _)| ts == 100)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_interval_changes_preserve_gc_renewal_deadline() {
        let mut export = ManagedExport::new(SERVICE_SAFE_POINT_TTL);
        export.enabled = Some(true);
        export.safe_ts = Some(100);
        export.next_refresh = Instant::now() + GC_REFRESH_INTERVAL;
        tokio::time::advance(GC_REFRESH_INTERVAL).await;
        export.interval = Some(SERVICE_SAFE_POINT_TTL * 2);
        export.next_backup = Instant::now() + SERVICE_SAFE_POINT_TTL * 2;
        assert_eq!(export.next_delay(), Some(Duration::ZERO));
        assert_eq!(export.action(), Action::Refresh);
    }

    #[tokio::test]
    async fn test_readded_policy_repins_gc_after_in_flight_release() {
        let mut export = ManagedExport::new(Duration::from_secs(300));
        export.enabled = Some(true);
        export.safe_ts = Some(100);
        export.interval = None;
        assert_eq!(export.action(), Action::Release);
        // Re-add while the release request is running, then finish the release.
        export.interval = Some(Duration::from_secs(300));
        export.safe_ts = None;
        assert_eq!(export.next_delay(), Some(Duration::ZERO));
        assert_eq!(export.action(), Action::SetEnabled(true));
    }
}
