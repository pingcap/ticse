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

//! Keeps selected keyspace config entries in sync with PD.
//!
//! PD's `WatchKeyspaces` stream first returns the metadata of every keyspace,
//! then the metadata of each keyspace that changes. PD never deletes keyspace
//! metadata (a dropped keyspace becomes `TOMBSTONE`), so every response is an
//! upsert. A new stream after an error starts with the full list again.

use std::{
    collections::HashMap,
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use futures::{Stream, StreamExt, compat::Future01CompatExt};
use kvproto::keyspacepb::KeyspaceMeta;
use rand::Rng;
use tikv_util::{info, timer::GLOBAL_TIMER_HANDLE, warn};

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

/// Values of registered keyspace config keys, synced from PD.
///
/// Only keyspaces that set at least one registered key are stored, so memory
/// does not grow with the number of keyspaces in the cluster.
pub struct KeyspaceConfigWatcher {
    keys: Vec<String>,
    /// Registered entries of each keyspace that sets one.
    configs: RwLock<HashMap<u32, HashMap<String, String>>>,
    synced: AtomicBool,
}

impl KeyspaceConfigWatcher {
    /// Keep the entries of `keys`; other keyspace config entries are ignored.
    pub fn new(keys: Vec<String>) -> Self {
        Self {
            keys,
            configs: RwLock::new(HashMap::new()),
            synced: AtomicBool::new(false),
        }
    }

    /// Whether a full keyspace list has been received. Before that, a missing
    /// value does not mean the keyspace leaves the key unset. It stays true
    /// while the watch reconnects, and values keep their last known state.
    pub fn is_synced(&self) -> bool {
        self.synced.load(Ordering::Acquire)
    }

    /// Returns the value of the registered `key` for `keyspace_id`, or `None`
    /// if the keyspace does not set it.
    pub fn get(&self, keyspace_id: u32, key: &str) -> Option<String> {
        self.configs
            .read()
            .unwrap()
            .get(&keyspace_id)?
            .get(key)
            .cloned()
    }

    /// Watch keyspace metadata from PD, reconnecting after a failed or ended
    /// stream. Returns if PD does not support the watch; the config then
    /// never becomes synced. Drop the future to stop watching.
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
                    warn!("PD does not support watching keyspaces");
                    return;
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
        while let Some(metas) = stream.next().await {
            self.apply(&metas?);
        }
        Ok(())
    }

    fn apply(&self, metas: &[KeyspaceMeta]) {
        let mut configs = self.configs.write().unwrap();
        for meta in metas {
            let config: HashMap<_, _> = self
                .keys
                .iter()
                .filter_map(|key| Some((key.clone(), meta.get_config().get(key)?.clone())))
                .collect();
            if config.is_empty() {
                configs.remove(&meta.get_id());
            } else {
                configs.insert(meta.get_id(), config);
            }
        }
        if !self.synced.swap(true, Ordering::AcqRel) {
            info!("keyspace config synced"; "keyspaces" => configs.len());
        }
    }
}

fn retry_delay(failures: u32) -> Duration {
    let delay = (MIN_RETRY_DELAY * (1 << failures.min(5))).min(MAX_RETRY_DELAY);
    delay.mul_f64(rand::thread_rng().gen_range(0.8..1.2))
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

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
    fn test_keyspace_config_keeps_registered_keys_of_changed_keyspaces() {
        let watcher = KeyspaceConfigWatcher::new(vec!["ratio".to_string()]);
        assert!(!watcher.is_synced());

        // The full list keeps only keyspaces that set a registered key.
        let full = vec![
            meta(1, &[("ratio", "0.5"), ("other", "x")]),
            meta(2, &[("other", "y")]),
            meta(3, &[("ratio", "0.2")]),
        ];
        block_on(watcher.apply_stream(stream::iter(vec![Ok(full)]))).unwrap();
        assert!(watcher.is_synced());
        assert_eq!(watcher.get(1, "ratio").as_deref(), Some("0.5"));
        assert_eq!(watcher.get(1, "other"), None);
        assert_eq!(watcher.configs.read().unwrap().len(), 2);

        // A change updates or removes only the listed keyspaces.
        let change = vec![meta(1, &[("ratio", "0.1")]), meta(3, &[])];
        block_on(watcher.apply_stream(stream::iter(vec![Ok(change)]))).unwrap();
        assert_eq!(watcher.get(1, "ratio").as_deref(), Some("0.1"));
        assert_eq!(watcher.get(3, "ratio"), None);
        assert_eq!(watcher.configs.read().unwrap().len(), 1);
    }

    #[test]
    fn test_keyspace_config_stops_applying_at_stream_error() {
        let watcher = KeyspaceConfigWatcher::new(vec!["ratio".to_string()]);
        let responses = vec![
            Ok(vec![meta(1, &[("ratio", "0.5")])]),
            Err(unavailable()),
            Ok(vec![meta(1, &[("ratio", "0.1")])]),
        ];
        let result = block_on(watcher.apply_stream(stream::iter(responses)));
        assert!(matches!(result, Err(Error::Grpc(_))));
        assert_eq!(watcher.get(1, "ratio").as_deref(), Some("0.5"));
    }

    #[test]
    fn test_keyspace_config_reconnects_and_reloads_full_list() {
        // The first watch fails after its full list. The reconnected watch
        // lists keyspace 1 without the key, which was cleared in the gap.
        let pd = MockPd(Mutex::new(vec![
            vec![Ok(vec![meta(1, &[("ratio", "0.5")])]), Err(unavailable())],
            vec![Ok(vec![meta(1, &[]), meta(2, &[("ratio", "0.2")])])],
        ]));
        let watcher = Arc::new(KeyspaceConfigWatcher::new(vec!["ratio".to_string()]));
        // `run` returns once the mock reports that the watch is unsupported.
        block_on(watcher.clone().run(Arc::new(pd)));
        assert!(watcher.is_synced());
        assert_eq!(watcher.get(1, "ratio"), None);
        assert_eq!(watcher.get(2, "ratio").as_deref(), Some("0.2"));
    }

    #[test]
    fn test_keyspace_config_never_syncs_without_pd_support() {
        let watcher = Arc::new(KeyspaceConfigWatcher::new(vec!["ratio".to_string()]));
        block_on(
            watcher
                .clone()
                .run(Arc::new(MockPd(Mutex::new(Vec::new())))),
        );
        assert!(!watcher.is_synced());
    }
}
