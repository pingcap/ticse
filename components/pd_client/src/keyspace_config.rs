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

//! Keeps keyspace config in sync with PD.
//!
//! PD's `WatchKeyspaces` stream first returns the metadata of every keyspace,
//! then the metadata of each keyspace that changes. PD never deletes keyspace
//! metadata (a dropped keyspace becomes `TOMBSTONE`). Each new stream replaces
//! the view with its first response, then upserts the later batches.

use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use futures::{Stream, StreamExt, compat::Future01CompatExt};
use kvproto::keyspacepb::{KeyspaceMeta, KeyspaceState};
use rand::Rng;
use tikv_util::{info, timer::GLOBAL_TIMER_HANDLE, warn};
use tokio::sync::watch;

use crate::{Error, PdClient, Result};

/// Each subscription makes PD load every keyspace, so retries back off
/// exponentially from this delay, with jitter, up to `MAX_RETRY_DELAY`.
#[cfg(not(test))]
const MIN_RETRY_DELAY: Duration = Duration::from_secs(1);
#[cfg(test)]
const MIN_RETRY_DELAY: Duration = Duration::from_millis(10);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(30);
/// A watch that lasts this long resets the backoff.
const STABLE_WATCH_DURATION: Duration = Duration::from_secs(30);

#[derive(Default)]
struct KeyspaceConfigState {
    /// Raw non-empty config of each keyspace as reported by PD.
    configs: HashMap<u32, HashMap<String, String>>,
    /// Keyspace IDs currently reported as `Archived` or `Tombstone`.
    retired: HashSet<u32>,
}

/// Keyspace config synced from PD. Each TiKV runs one provider, and components
/// read the config through it.
///
/// Raw non-empty configs are preserved regardless of keyspace state so
/// consumers like Raft-log backup keep seeing configured policies until PD
/// clears them. Retired (`Archived` or `Tombstone`) keyspace IDs are tracked
/// separately for consumers that must exclude retired keyspaces.
pub struct KeyspaceConfigProvider {
    state: RwLock<KeyspaceConfigState>,
    synced: AtomicBool,
    changes: watch::Sender<()>,
}

impl Default for KeyspaceConfigProvider {
    fn default() -> Self {
        let (changes, _) = watch::channel(());
        Self {
            state: RwLock::default(),
            synced: AtomicBool::default(),
            changes,
        }
    }
}

impl KeyspaceConfigProvider {
    /// Whether a full keyspace list has been received. Before that, a missing
    /// value does not mean the keyspace leaves the key unset. It stays true
    /// while the watch reconnects, and values keep their last known state.
    pub fn is_synced(&self) -> bool {
        self.synced.load(Ordering::Acquire)
    }

    /// Returns the value of `key` in the config of `keyspace_id`, or `None` if
    /// the keyspace does not set it.
    pub fn get(&self, keyspace_id: u32, key: &str) -> Option<String> {
        self.state
            .read()
            .unwrap()
            .configs
            .get(&keyspace_id)?
            .get(key)
            .cloned()
    }

    /// Clones the current keyspace config map.
    pub fn get_map(&self) -> HashMap<u32, HashMap<String, String>> {
        self.state.read().unwrap().configs.clone()
    }

    /// Clones the raw keyspace config map together with retired keyspace IDs.
    pub fn get_map_and_retired(&self) -> (HashMap<u32, HashMap<String, String>>, HashSet<u32>) {
        let state = self.state.read().unwrap();
        (state.configs.clone(), state.retired.clone())
    }

    /// Signals each applied PD batch. Subscribers can read the latest config
    /// after a notification since batches can coalesce.
    pub fn subscribe(&self) -> watch::Receiver<()> {
        self.changes.subscribe()
    }

    /// Watch keyspace metadata from PD, reconnecting after a failed or ended
    /// stream. Drop the future to stop watching.
    ///
    /// # Panics
    ///
    /// Panics if PD does not support the watch. The config could never become
    /// synced, and components that read it must not silently run without it.
    pub async fn run(self: Arc<Self>, pd_client: Arc<dyn PdClient>) {
        let mut failures = 0;
        loop {
            let started_at = Instant::now();
            let result = match pd_client.watch_keyspaces().await {
                Ok(stream) => self.apply_stream(stream).await,
                Err(err) => Err(err),
            };
            match result {
                Ok(()) => info!("watch keyspaces stream ended"),
                Err(Error::Incompatible) => {
                    panic!("PD does not support WatchKeyspaces, which keyspace config needs")
                }
                Err(err) => warn!("watch keyspaces failed"; "err" => ?err),
            }
            if started_at.elapsed() >= STABLE_WATCH_DURATION {
                failures = 0;
            }
            failures += 1;
            let _ = GLOBAL_TIMER_HANDLE
                .delay(Instant::now() + retry_delay(failures))
                .compat()
                .await;
        }
    }

    /// Apply responses until the stream fails or ends.
    async fn apply_stream<S>(&self, mut stream: S) -> Result<()>
    where
        S: Stream<Item = Result<Vec<KeyspaceMeta>>> + Unpin,
    {
        let mut initial = true;
        while let Some(metas) = stream.next().await {
            self.apply(&metas?, initial);
            initial = false;
        }
        Ok(())
    }

    fn apply(&self, metas: &[KeyspaceMeta], initial: bool) {
        let mut state = self.state.write().unwrap();
        if initial {
            state.configs.clear();
            state.retired.clear();
        }
        for meta in metas {
            let id = meta.get_id();
            let retired = matches!(
                meta.get_state(),
                KeyspaceState::Archived | KeyspaceState::Tombstone
            );
            if retired {
                state.retired.insert(id);
            } else {
                state.retired.remove(&id);
            }
            let config = meta.get_config();
            if config.is_empty() {
                state.configs.remove(&id);
            } else {
                state.configs.insert(id, config.clone());
            }
        }
        if !self.synced.swap(true, Ordering::AcqRel) {
            info!("keyspace config synced"; "keyspaces" => state.configs.len());
        }
        drop(state);
        self.changes.send_replace(());
    }
}

fn retry_delay(failures: u32) -> Duration {
    let delay = (MIN_RETRY_DELAY * (1 << failures.min(5))).min(MAX_RETRY_DELAY);
    delay.mul_f64(rand::thread_rng().gen_range(0.8..1.2))
}

#[cfg(test)]
mod tests {
    use std::{
        panic::{AssertUnwindSafe, catch_unwind},
        sync::Mutex,
    };

    use futures::{executor::block_on, stream};
    use grpcio::{RpcStatus, RpcStatusCode};

    use super::*;
    use crate::{KeyspacesStream, PdFuture};

    /// Serves one prepared stream per subscription, then reports that PD does
    /// not support the watch.
    struct MockPd(Mutex<Vec<Vec<Result<Vec<KeyspaceMeta>>>>>);

    impl security::GetSecurityManager for MockPd {}

    impl PdClient for MockPd {
        fn watch_keyspaces(&self) -> PdFuture<KeyspacesStream> {
            let mut streams = self.0.lock().unwrap();
            let result = if streams.is_empty() {
                Err(Error::Incompatible)
            } else {
                Ok(Box::pin(stream::iter(streams.remove(0))) as KeyspacesStream)
            };
            Box::pin(async move { result })
        }
    }

    fn unavailable() -> Error {
        Error::Grpc(grpcio::Error::RpcFailure(RpcStatus::new(
            RpcStatusCode::UNAVAILABLE,
        )))
    }

    fn meta(id: u32, config: &[(&str, &str)]) -> KeyspaceMeta {
        let mut meta = KeyspaceMeta::default();
        meta.set_id(id);
        for &(key, value) in config {
            meta.mut_config().insert(key.to_string(), value.to_string());
        }
        meta
    }

    #[test]
    fn test_keyspace_config_replaces_config_of_changed_keyspaces() {
        let provider = KeyspaceConfigProvider::default();
        assert!(!provider.is_synced());

        // The full list keeps only keyspaces with a non-empty config.
        let full = vec![
            meta(1, &[("ratio", "0.5"), ("other", "x")]),
            meta(2, &[]),
            meta(3, &[("ratio", "0.2")]),
        ];
        block_on(provider.apply_stream(stream::iter(vec![Ok(full)]))).unwrap();
        assert!(provider.is_synced());
        assert_eq!(provider.get(1, "ratio").as_deref(), Some("0.5"));
        assert_eq!(provider.get(1, "other").as_deref(), Some("x"));
        assert_eq!(provider.state.read().unwrap().configs.len(), 2);

        // A change replaces the config of only the listed keyspaces.
        let change = vec![meta(1, &[("ratio", "0.1")]), meta(3, &[])];
        provider.apply(&change, false);
        assert_eq!(provider.get(1, "ratio").as_deref(), Some("0.1"));
        assert_eq!(provider.get(1, "other"), None);
        assert_eq!(provider.get(3, "ratio"), None);
        assert_eq!(provider.state.read().unwrap().configs.len(), 1);
    }

    #[test]
    fn test_keyspace_config_stops_applying_at_stream_error() {
        let provider = KeyspaceConfigProvider::default();
        let responses = vec![
            Ok(vec![meta(1, &[("ratio", "0.5")])]),
            Err(unavailable()),
            Ok(vec![meta(1, &[("ratio", "0.1")])]),
        ];
        let result = block_on(provider.apply_stream(stream::iter(responses)));
        assert!(matches!(result, Err(Error::Grpc(_))));
        assert_eq!(provider.get(1, "ratio").as_deref(), Some("0.5"));
    }

    #[test]
    fn test_keyspace_config_reconnects_and_reloads_full_list() {
        // The first watch fails after its full list. The reconnected watch
        // clears keyspace 1's config and omits keyspace 3 from the full list.
        let pd = MockPd(Mutex::new(vec![
            vec![
                Ok(vec![
                    meta(1, &[("ratio", "0.5")]),
                    meta(3, &[("ratio", "0.3")]),
                ]),
                Err(unavailable()),
            ],
            vec![Ok(vec![meta(1, &[]), meta(2, &[("ratio", "0.2")])])],
        ]));
        let provider = Arc::new(KeyspaceConfigProvider::default());
        // `run` panics once the mock reports that the watch is unsupported.
        let run = provider.clone().run(Arc::new(pd));
        catch_unwind(AssertUnwindSafe(|| block_on(run))).unwrap_err();
        assert!(provider.is_synced());
        assert_eq!(provider.get(1, "ratio"), None);
        assert_eq!(provider.get(2, "ratio").as_deref(), Some("0.2"));
        assert_eq!(provider.get(3, "ratio"), None);
    }

    fn meta_with_state(id: u32, state: KeyspaceState, config: &[(&str, &str)]) -> KeyspaceMeta {
        let mut meta = meta(id, config);
        meta.set_state(state);
        meta
    }

    #[test]
    fn test_keyspace_config_tracks_retired_without_dropping_raw_config() {
        let provider = KeyspaceConfigProvider::default();

        // Initial snapshot records Archived and Tombstone keyspaces in
        // `retired` while preserving raw configs (e.g. raft_log_backup_interval)
        // for consumers that still need them.
        let full = vec![
            meta_with_state(1, KeyspaceState::Enabled, &[("ia_cache_ratio", "0")]),
            meta_with_state(
                2,
                KeyspaceState::Disabled,
                &[
                    ("ia_cache_ratio", "0.2"),
                    ("raft_log_backup_interval", "10s"),
                ],
            ),
            meta_with_state(
                3,
                KeyspaceState::Archived,
                &[
                    ("ia_cache_ratio", "0.3"),
                    ("raft_log_backup_interval", "10s"),
                ],
            ),
            meta_with_state(
                4,
                KeyspaceState::Tombstone,
                &[
                    ("ia_cache_ratio", "0.4"),
                    ("raft_log_backup_interval", "10s"),
                ],
            ),
        ];
        provider.apply(&full, true);
        let (configs, retired) = provider.get_map_and_retired();
        assert_eq!(provider.get_map(), configs);
        assert_eq!(configs.len(), 4);
        assert!(retired.contains(&3));
        assert!(retired.contains(&4));
        assert!(!retired.contains(&1));
        assert!(!retired.contains(&2));
        assert_eq!(
            provider.get(3, "raft_log_backup_interval").as_deref(),
            Some("10s")
        );
        assert_eq!(
            provider.get(4, "raft_log_backup_interval").as_deref(),
            Some("10s")
        );

        // Incremental updates track newly retired keyspaces while keeping raw
        // configs until PD explicitly clears them.
        provider.apply(
            &[
                meta_with_state(1, KeyspaceState::Tombstone, &[("ia_cache_ratio", "0")]),
                meta_with_state(
                    2,
                    KeyspaceState::Archived,
                    &[("raft_log_backup_interval", "10s")],
                ),
                meta_with_state(4, KeyspaceState::Tombstone, &[]),
            ],
            false,
        );
        let (_, retired) = provider.get_map_and_retired();
        assert!(retired.contains(&1));
        assert!(retired.contains(&2));
        assert!(retired.contains(&3));
        assert!(retired.contains(&4));
        assert_eq!(
            provider.get(2, "raft_log_backup_interval").as_deref(),
            Some("10s")
        );
        assert_eq!(provider.get(4, "raft_log_backup_interval"), None);
    }

    #[test]
    #[should_panic(expected = "PD does not support WatchKeyspaces")]
    fn test_keyspace_config_panics_without_pd_support() {
        let provider = Arc::new(KeyspaceConfigProvider::default());
        block_on(provider.run(Arc::new(MockPd(Mutex::new(Vec::new())))));
    }
}
