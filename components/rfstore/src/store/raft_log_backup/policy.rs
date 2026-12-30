// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Raft-log backup eligibility and intervals derived from keyspace config.

use std::{collections::HashSet, num::NonZeroU64, sync::Arc, time::Duration};

use pd_client::keyspace_config::KeyspaceConfigProvider;
use tikv_util::config::ReadableDuration;
use tokio::sync::watch;

/// A positive duration enables export and schedules automatic backup.
/// Missing, invalid, or zero disables both.
pub const RAFT_LOG_BACKUP_INTERVAL: &str = "raft_log_backup_interval";

/// A positive duration enables expiration of Raft-log manifests for this
/// keyspace.
pub const RAFT_LOG_BACKUP_RETENTION: &str = "raft_log_backup_retention";

/// A positive count sets how many scheduled backups elapse between initial
/// snapshot refresh requests. Missing, invalid, or zero disables the requests.
pub const RAFT_LOG_BACKUP_INITIAL_SNAPSHOT_INTERVAL: &str =
    "raft_log_backup_initial_snapshot_interval";

/// A view of Raft-log backup configuration after the provider's initial sync.
#[derive(Clone)]
#[cfg_attr(test, derive(Default))]
pub struct BackupPolicy {
    config: Arc<KeyspaceConfigProvider>,
}

impl BackupPolicy {
    /// Reads backup settings from the shared keyspace config provider.
    pub fn new(config: Arc<KeyspaceConfigProvider>) -> Self {
        Self { config }
    }

    /// Subscribes to PD keyspace config changes. Read the current policy
    /// after a notification, since updates can coalesce.
    pub fn subscribe(&self) -> watch::Receiver<()> {
        self.config.subscribe()
    }

    /// Returns whether the synced config enables export for this keyspace.
    pub fn export_enabled(&self, keyspace_id: u32) -> bool {
        self.backup_interval(keyspace_id).is_some()
    }

    /// Returns the backup interval when the synced policy enables this
    /// keyspace.
    pub fn backup_interval(&self, keyspace_id: u32) -> Option<Duration> {
        if !self.config.is_synced() {
            return None;
        }
        self.config
            .get(keyspace_id, RAFT_LOG_BACKUP_INTERVAL)
            .as_deref()
            .and_then(parse_positive_duration)
    }

    /// Missing, invalid, or zero retention leaves manifests untouched.
    pub fn backup_retention(&self, keyspace_id: u32) -> Option<Duration> {
        self.config
            .get(keyspace_id, RAFT_LOG_BACKUP_RETENTION)
            .as_deref()
            .and_then(parse_positive_duration)
    }

    /// Returns the synced initial snapshot refresh interval in backup counts.
    pub fn initial_snapshot_interval(&self, keyspace_id: u32) -> Option<NonZeroU64> {
        if !self.config.is_synced() {
            return None;
        }
        self.config
            .get(keyspace_id, RAFT_LOG_BACKUP_INITIAL_SNAPSHOT_INTERVAL)?
            .parse()
            .ok()
    }

    /// Returns the keyspaces currently enabled for Raft-log backup.
    pub fn enabled_keyspaces(&self) -> HashSet<u32> {
        if !self.config.is_synced() {
            return HashSet::new();
        }
        self.config
            .get_map()
            .into_iter()
            .filter_map(|(keyspace_id, config)| {
                parse_positive_duration(config.get(RAFT_LOG_BACKUP_INTERVAL)?).map(|_| keyspace_id)
            })
            .collect()
    }
}

fn parse_positive_duration(value: &str) -> Option<Duration> {
    let interval = value.parse::<ReadableDuration>().ok()?.0;
    (!interval.is_zero()).then_some(interval)
}

#[cfg(any(test, feature = "testexport"))]
pub(crate) use tests::keyspace_config_for_test;

#[cfg(any(test, feature = "testexport"))]
mod tests {
    use std::sync::Mutex;

    use futures::{FutureExt, StreamExt, stream};
    use kvproto::keyspacepb::KeyspaceMeta;
    use pd_client::{KeyspacesStream, PdClient, PdFuture};
    use security::GetSecurityManager;

    use super::*;

    struct Source(Mutex<Option<KeyspacesStream>>);
    impl GetSecurityManager for Source {}
    impl PdClient for Source {
        fn watch_keyspaces(&self) -> PdFuture<KeyspacesStream> {
            let stream = self.0.lock().unwrap().take().unwrap();
            Box::pin(async move { Ok(stream) })
        }
    }

    fn meta(id: u32, interval: Option<&str>) -> KeyspaceMeta {
        let mut meta = KeyspaceMeta::default();
        meta.set_id(id);
        if let Some(interval) = interval {
            meta.config
                .insert(RAFT_LOG_BACKUP_INTERVAL.to_owned(), interval.to_owned());
        }
        meta
    }

    pub(crate) fn keyspace_config_for_test(
        ids: impl IntoIterator<Item = u32>,
    ) -> Arc<KeyspaceConfigProvider> {
        let metas = ids.into_iter().map(|id| meta(id, Some("5m"))).collect();
        let initial = stream::iter([Ok(metas)]).chain(stream::pending()).boxed();
        let source = Arc::new(Source(Mutex::new(Some(initial))));
        let config = Arc::new(KeyspaceConfigProvider::default());
        assert!(config.clone().run(source).now_or_never().is_none());
        assert!(config.is_synced());
        config
    }

    #[cfg(test)]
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
        let (changes, stream) = futures::channel::mpsc::unbounded();
        changes
            .unbounded_send(Ok(vec![meta(1, Some("5m"))]))
            .unwrap();
        let source = Arc::new(Source(Mutex::new(Some(stream.boxed()))));
        let config = Arc::new(KeyspaceConfigProvider::default());
        let policy = BackupPolicy::new(config.clone());
        assert!(!policy.export_enabled(1));
        assert!(policy.enabled_keyspaces().is_empty());
        let mut watch = tokio::task::JoinSet::new();
        watch.spawn(config.run(source));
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
    async fn test_unrelated_config_changes_preserve_scheduling_view() {
        let (changes, stream) = futures::channel::mpsc::unbounded();
        changes
            .unbounded_send(Ok(vec![meta(1, Some("5m"))]))
            .unwrap();
        let source = Arc::new(Source(Mutex::new(Some(stream.boxed()))));
        let config = Arc::new(KeyspaceConfigProvider::default());
        let policy = BackupPolicy::new(config.clone());
        let mut changes_applied = policy.subscribe();
        let mut watch = tokio::task::JoinSet::new();
        watch.spawn(config.run(source));
        changes_applied.changed().await.unwrap();
        let mut unrelated = meta(1, Some("5m"));
        unrelated
            .config
            .insert("other".to_owned(), "value".to_owned());
        changes
            .unbounded_send(Ok(vec![unrelated, meta(2, None)]))
            .unwrap();
        tokio::time::timeout(Duration::from_secs(3), changes_applied.changed())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(policy.enabled_keyspaces(), HashSet::from([1]));
        assert_eq!(policy.backup_interval(1), Some(Duration::from_secs(300)));
    }
}
