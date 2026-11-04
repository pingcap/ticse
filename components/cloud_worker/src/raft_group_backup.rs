// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Config-driven export control and backup scheduling for managed keyspaces.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use futures::{StreamExt, stream::FuturesUnordered};
use native_br::{backup_worker::BackupWorkerHandle, raft_group_backup::RaftGroupBackupClient};
use tikv_util::{backoff::ExponentialBackoff, config::ReadableDuration, warn};
use tokio::{runtime::Handle, sync::watch};
use tokio_util::time::{DelayQueue, delay_queue::Key};

const MAX_CONCURRENT_REQUESTS: usize = 8;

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
        backup_worker: BackupWorkerHandle,
    ) -> Self {
        let (desired, receiver) = watch::channel(HashMap::new());
        runtime.spawn(run(receiver, Arc::new(client), backup_worker));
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
    interval: Duration,
    enabled: Option<bool>,
    timer: Option<Key>,
    backoff: ExponentialBackoff,
}

impl ManagedExport {
    fn new(interval: Duration) -> Self {
        Self {
            interval,
            enabled: None,
            timer: None,
            backoff: Self::backoff(),
        }
    }

    fn backoff() -> ExponentialBackoff {
        ExponentialBackoff::new(Duration::from_secs(1), Duration::from_secs(60), usize::MAX)
    }

    fn needs_control(&self) -> bool {
        self.enabled != Some(!self.interval.is_zero())
    }

    fn next_delay(&self) -> Option<Duration> {
        if self.needs_control() {
            return Some(Duration::ZERO);
        }
        (!self.interval.is_zero()).then_some(self.interval)
    }

    fn schedule(&mut self, queue: &mut DelayQueue<u32>, keyspace: u32, delay: Option<Duration>) {
        if let Some(timer) = self.timer.take() {
            queue.remove(&timer);
        }
        self.timer = delay.map(|delay| queue.insert(keyspace, delay));
    }
}

#[derive(Clone, Copy)]
enum Action {
    SetEnabled(bool),
    Backup,
}

async fn run(
    mut desired: watch::Receiver<HashMap<u32, Duration>>,
    client: Arc<RaftGroupBackupClient>,
    backup_worker: BackupWorkerHandle,
) {
    let mut exports = HashMap::<u32, ManagedExport>::new();
    let mut queue = DelayQueue::new();
    let mut in_flight = HashSet::new();
    let mut requests = FuturesUnordered::new();
    loop {
        tokio::select! {
            changed = desired.changed() => {
                if changed.is_err() {
                    return;
                }
                let desired = desired.borrow_and_update();
                exports.retain(|keyspace, export| {
                    if desired.contains_key(keyspace) {
                        return true;
                    }
                    export.schedule(&mut queue, *keyspace, None);
                    false
                });
                for (&keyspace, &interval) in desired.iter() {
                    let export = match exports.entry(keyspace) {
                        std::collections::hash_map::Entry::Occupied(entry) => {
                            let export = entry.into_mut();
                            if export.interval == interval {
                                continue;
                            }
                            export.interval = interval;
                            export.backoff = ManagedExport::backoff();
                            export
                        }
                        std::collections::hash_map::Entry::Vacant(entry) => {
                            entry.insert(ManagedExport::new(interval))
                        }
                    };
                    // Serialize each keyspace even across removal and re-addition
                    // while a previous request is still running.
                    if !in_flight.contains(&keyspace) {
                        export.schedule(&mut queue, keyspace, export.next_delay());
                    }
                }
            }
            Some(expired) = queue.next(), if !queue.is_empty() && requests.len() < MAX_CONCURRENT_REQUESTS => {
                let keyspace = expired.into_inner();
                let export = exports.get_mut(&keyspace).unwrap();
                export.timer = None;
                let action = if export.needs_control() {
                    Action::SetEnabled(!export.interval.is_zero())
                } else {
                    Action::Backup
                };
                in_flight.insert(keyspace);
                let client = client.clone();
                let backup_worker = backup_worker.clone();
                requests.push(async move {
                    let result = match action {
                        Action::SetEnabled(enabled) => {
                            client.set_export_enabled(keyspace, enabled).await.map(|_| ())
                        }
                        Action::Backup => {
                            backup_worker.instant_raft_group_backup(keyspace, false).await.map(|_| ())
                        }
                    };
                    (keyspace, action, result)
                });
            }
            Some((keyspace, action, result)) = requests.next(), if !requests.is_empty() => {
                in_flight.remove(&keyspace);
                let Some(export) = exports.get_mut(&keyspace) else {
                    continue;
                };
                let delay = match result {
                    Ok(()) => {
                        if let Action::SetEnabled(enabled) = action {
                            export.enabled = Some(enabled);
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
