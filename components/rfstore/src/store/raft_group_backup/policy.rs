// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2026 PingCAP, Inc.

//! Backup configuration derived from PD's keyspace metadata stream.

use std::{collections::HashMap, sync::Arc, time::Duration};

use arc_swap::ArcSwap;
use futures::TryStreamExt;
use kvproto::keyspacepb::KeyspaceMeta;
use pd_client::PdClient;
use tikv_util::config::ReadableDuration;
use tokio::{runtime::Handle, sync::watch};

/// A positive duration enables export and schedules automatic backup.
/// Missing or zero disables both.
pub const RAFT_GROUP_BACKUP_INTERVAL: &str = "raft_group_backup_interval";
/// Backup intervals indexed by keyspace ID.
pub type BackupIntervals = HashMap<u32, Duration>;

struct PolicyState {
    intervals: ArcSwap<BackupIntervals>,
    changes: watch::Sender<Arc<BackupIntervals>>,
}
impl Default for PolicyState {
    fn default() -> Self {
        let intervals = Arc::new(HashMap::new());
        let (changes, _) = watch::channel(intervals.clone());
        Self {
            intervals: ArcSwap::from(intervals),
            changes,
        }
    }
}
impl PolicyState {
    fn replace(&self, intervals: BackupIntervals) {
        if **self.intervals.load() == intervals {
            return;
        }
        let intervals = Arc::new(intervals);
        self.intervals.store(intervals.clone());
        self.changes.send_replace(intervals);
    }

    fn apply(&self, keyspaces: Vec<KeyspaceMeta>, initial: bool) {
        // Each new stream starts with a complete image. Later batches are deltas.
        let mut intervals = if initial {
            HashMap::new()
        } else {
            (**self.intervals.load()).clone()
        };
        for meta in keyspaces {
            match backup_interval(&meta) {
                Some(interval) => {
                    intervals.insert(meta.get_id(), interval);
                }
                None => {
                    intervals.remove(&meta.get_id());
                }
            }
        }
        self.replace(intervals);
    }
}

/// Owns the PD subscription and parsed backup intervals. Region queries read
/// only the immutable map; reconnecting replaces it with PD's full first batch.
#[cfg_attr(test, derive(Default))]
pub struct BackupPolicy {
    state: Arc<PolicyState>,
    task: Option<tokio::task::JoinHandle<()>>,
}
impl BackupPolicy {
    /// Subscribes to keyspace metadata and reconnects after stream failure.
    pub fn new(runtime: &Handle, pd_client: Arc<dyn PdClient>) -> Self {
        let state = Arc::new(PolicyState::default());
        let worker_state = state.clone();
        let task = runtime.spawn(async move {
            loop {
                let result = async {
                    let mut stream = pd_client.watch_keyspaces().await?;
                    let mut initial = true;
                    while let Some(keyspaces) = stream.try_next().await? {
                        worker_state.apply(keyspaces, initial);
                        initial = false;
                    }
                    Ok::<(), pd_client::Error>(())
                }.await;
                if let Err(error) = result {
                    tikv_util::warn!("keyspace backup configuration watch failed"; "error" => ?error);
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
        Self {
            state,
            task: Some(task),
        }
    }

    /// Checks export policy with an allocation-free immutable map lookup.
    pub fn export_enabled(&self, id: u32) -> bool {
        self.state.intervals.load().contains_key(&id)
    }

    /// Subscribes to parsed intervals and future policy changes.
    pub fn subscribe(&self) -> watch::Receiver<Arc<BackupIntervals>> {
        self.state.changes.subscribe()
    }
}
impl Drop for BackupPolicy {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

fn backup_interval(meta: &KeyspaceMeta) -> Option<Duration> {
    let value = meta.config.get(RAFT_GROUP_BACKUP_INTERVAL)?;
    match value.parse::<ReadableDuration>() {
        Ok(interval) => (!interval.0.is_zero()).then_some(interval.0),
        Err(error) => {
            tikv_util::warn!("invalid keyspace backup interval";
                "keyspace_id" => meta.get_id(), "value" => value, "error" => %error);
            None
        }
    }
}

#[cfg(test)]
impl BackupPolicy {
    pub(crate) fn update(&self, updates: impl IntoIterator<Item = (u32, Option<Duration>)>) {
        let mut intervals = (**self.state.intervals.load()).clone();
        for (id, interval) in updates {
            if let Some(interval) = interval {
                intervals.insert(id, interval);
            } else {
                intervals.remove(&id);
            }
        }
        self.state.replace(intervals);
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::VecDeque, sync::Mutex};

    use futures::{StreamExt, channel::mpsc};
    use pd_client::{KeyspaceWatchStream, PdFuture};
    use security::GetSecurityManager;

    use super::*;

    struct Source {
        streams: Mutex<VecDeque<KeyspaceWatchStream>>,
    }
    impl GetSecurityManager for Source {}
    impl PdClient for Source {
        fn watch_keyspaces(&self) -> PdFuture<KeyspaceWatchStream> {
            let stream = self.streams.lock().unwrap().pop_front().unwrap();
            Box::pin(async move { Ok(stream) })
        }
    }

    fn meta(id: u32, interval: Option<&str>) -> KeyspaceMeta {
        let mut meta = KeyspaceMeta::default();
        meta.set_id(id);
        if let Some(interval) = interval {
            meta.config
                .insert(RAFT_GROUP_BACKUP_INTERVAL.to_owned(), interval.to_owned());
        }
        meta
    }

    async fn wait(policy: &BackupPolicy, keyspace: u32, enabled: bool) {
        tokio::time::timeout(Duration::from_secs(3), async {
            while policy.export_enabled(keyspace) != enabled {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn test_initial_image_and_config_updates() {
        let (changes, stream) = mpsc::unbounded();
        changes
            .unbounded_send(Ok(vec![meta(1, Some("5m"))]))
            .unwrap();
        let source = Arc::new(Source {
            streams: Mutex::new(VecDeque::from([stream.boxed()])),
        });
        let policy = BackupPolicy::new(&Handle::current(), source);
        wait(&policy, 1, true).await;
        for (interval, enabled) in [
            (Some("0s"), false),
            (Some("2s"), true),
            (None, false),
            (Some("5m"), true),
            (Some("invalid"), false),
        ] {
            changes.unbounded_send(Ok(vec![meta(1, interval)])).unwrap();
            wait(&policy, 1, enabled).await;
        }
    }

    #[tokio::test]
    async fn test_reconnect_replaces_old_image() {
        let (changes, first) = mpsc::unbounded();
        let (new_changes, second) = mpsc::unbounded();
        changes
            .unbounded_send(Ok(vec![meta(1, Some("5m"))]))
            .unwrap();
        new_changes
            .unbounded_send(Ok(vec![meta(2, Some("2s"))]))
            .unwrap();
        let source = Arc::new(Source {
            streams: Mutex::new(VecDeque::from([first.boxed(), second.boxed()])),
        });
        let policy = BackupPolicy::new(&Handle::current(), source);
        wait(&policy, 1, true).await;
        changes
            .unbounded_send(Err(pd_client::Error::ChannelDrop))
            .unwrap();
        wait(&policy, 2, true).await;
        assert!(!policy.export_enabled(1));
        new_changes
            .unbounded_send(Ok(vec![meta(3, Some("3s"))]))
            .unwrap();
        wait(&policy, 3, true).await;
        assert!(policy.export_enabled(2));
    }

    #[tokio::test]
    async fn test_unrelated_config_changes_preserve_scheduling_view() {
        let (changes, stream) = mpsc::unbounded();
        changes
            .unbounded_send(Ok(vec![meta(1, Some("5m"))]))
            .unwrap();
        let source = Arc::new(Source {
            streams: Mutex::new(VecDeque::from([stream.boxed()])),
        });
        let policy = BackupPolicy::new(&Handle::current(), source);
        wait(&policy, 1, true).await;
        let receiver = policy.subscribe();
        let mut unrelated = meta(1, Some("5m"));
        unrelated
            .config
            .insert("other".to_owned(), "value".to_owned());
        changes
            .unbounded_send(Ok(vec![unrelated, meta(2, None)]))
            .unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(!receiver.has_changed().unwrap());
    }
}
