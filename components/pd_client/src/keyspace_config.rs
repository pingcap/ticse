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

/// Keyspace config synced from PD. Each TiKV runs one provider, and components
/// read the config through it.
///
/// Only keyspaces with a non-empty config are stored.
#[derive(Default)]
pub struct KeyspaceConfigProvider {
    /// Config of each keyspace that has one.
    configs: RwLock<HashMap<u32, HashMap<String, String>>>,
    synced: AtomicBool,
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
        self.configs
            .read()
            .unwrap()
            .get(&keyspace_id)?
            .get(key)
            .cloned()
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
        while let Some(metas) = stream.next().await {
            self.apply(&metas?);
        }
        Ok(())
    }

    fn apply(&self, metas: &[KeyspaceMeta]) {
        let mut configs = self.configs.write().unwrap();
        for meta in metas {
            if meta.get_config().is_empty() {
                configs.remove(&meta.get_id());
            } else {
                configs.insert(meta.get_id(), meta.get_config().clone());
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
        assert_eq!(provider.configs.read().unwrap().len(), 2);

        // A change replaces the config of only the listed keyspaces.
        let change = vec![meta(1, &[("ratio", "0.1")]), meta(3, &[])];
        block_on(provider.apply_stream(stream::iter(vec![Ok(change)]))).unwrap();
        assert_eq!(provider.get(1, "ratio").as_deref(), Some("0.1"));
        assert_eq!(provider.get(1, "other"), None);
        assert_eq!(provider.get(3, "ratio"), None);
        assert_eq!(provider.configs.read().unwrap().len(), 1);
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
        // lists keyspace 1 without the key, which was cleared in the gap.
        let pd = MockPd(Mutex::new(vec![
            vec![Ok(vec![meta(1, &[("ratio", "0.5")])]), Err(unavailable())],
            vec![Ok(vec![meta(1, &[]), meta(2, &[("ratio", "0.2")])])],
        ]));
        let provider = Arc::new(KeyspaceConfigProvider::default());
        // `run` panics once the mock reports that the watch is unsupported.
        let run = provider.clone().run(Arc::new(pd));
        catch_unwind(AssertUnwindSafe(|| block_on(run))).unwrap_err();
        assert!(provider.is_synced());
        assert_eq!(provider.get(1, "ratio"), None);
        assert_eq!(provider.get(2, "ratio").as_deref(), Some("0.2"));
    }

    #[test]
    #[should_panic(expected = "PD does not support WatchKeyspaces")]
    fn test_keyspace_config_panics_without_pd_support() {
        let provider = Arc::new(KeyspaceConfigProvider::default());
        block_on(provider.run(Arc::new(MockPd(Mutex::new(Vec::new())))));
    }
}
