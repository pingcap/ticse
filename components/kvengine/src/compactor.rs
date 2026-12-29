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

use std::time::Duration;

use tokio::{sync::watch, time::Instant};

/// How long a worker must be unreachable without a break before its
/// registration is removed. Shorter outages keep the worker, because it might
/// not register again for minutes.
pub(crate) const UNREACHABLE_LIMIT: Duration = Duration::from_secs(7 * 60);

/// Failures in a row that removing an unreachable worker also takes, since two
/// isolated failures can be `UNREACHABLE_LIMIT` apart.
const MIN_UNREACHABLE_FAILURES: u32 = 3;

/// A remote compaction endpoint selected for a request.
#[derive(Default, Eq, PartialEq, Hash, Clone)]
pub struct RemoteCompactor {
    pub(crate) remote_url: String,
    pub(crate) permanent: bool,
}

impl RemoteCompactor {
    /// Creates an endpoint. Only configured endpoints are permanent.
    pub fn new(remote_url: String, permanent: bool) -> Self {
        Self {
            remote_url,
            permanent,
        }
    }
}

/// A worker registration and its reachability, shared by all jobs.
struct Registration {
    endpoint: RemoteCompactor,
    registered_at: Instant,
    /// End of the last counted attempt, or `registered_at`.
    last_result: Instant,
    /// Start of the first failed attempt since the last contact.
    unreachable_since: Option<Instant>,
    /// Failed attempts since the last contact.
    failures: u32,
}

impl Registration {
    fn new(url: String) -> Self {
        let now = Instant::now();
        Self {
            endpoint: RemoteCompactor::new(url, false),
            registered_at: now,
            last_result: now,
            unreachable_since: None,
            failures: 0,
        }
    }
}

/// Tracks the configured endpoint, worker registrations, and rotation order.
pub struct RemoteCompactors {
    configured: RemoteCompactor,
    registered: Vec<Registration>,
    index: usize,
    /// Notified after each change that may remove an endpoint.
    removals: watch::Sender<()>,
}

impl RemoteCompactors {
    /// Starts with the configured URL (empty if unset) and no registrations.
    pub fn new(remote_url: String) -> Self {
        Self {
            configured: RemoteCompactor::new(remote_url, true),
            registered: Vec::new(),
            index: 0,
            removals: watch::Sender::new(()),
        }
    }

    pub(crate) fn subscribe_removals(&self) -> watch::Receiver<()> {
        self.removals.subscribe()
    }

    pub(crate) fn set_configured(&mut self, url: String) -> bool {
        if self.configured.remote_url == url {
            return false;
        }
        self.configured = RemoteCompactor::new(url, true);
        self.index = 0;
        self.removals.send_replace(());
        true
    }

    pub(crate) fn configured(&self) -> Option<&RemoteCompactor> {
        (!self.configured.remote_url.is_empty()).then_some(&self.configured)
    }

    pub(crate) fn register(&mut self, url: String) -> bool {
        if url.is_empty() || self.registration(&url).is_some() {
            return false;
        }
        info!(
            "add remote compactor {}, total {}",
            url,
            self.registered.len() + 1
        );
        self.registered.push(Registration::new(url));
        true
    }

    /// Removes only the registration, even if the configured URL matches.
    pub(crate) fn deregister(&mut self, url: &str) -> bool {
        let before = self.registered.len();
        self.registered
            .retain(|entry| entry.endpoint.remote_url != url);
        if self.registered.len() == before {
            return false;
        }
        info!(
            "delete remote compactor {}, total {}",
            url,
            self.registered.len()
        );
        self.removals.send_replace(());
        true
    }

    /// Restarts the unreachable clock of the worker.
    pub(crate) fn record_contact(&mut self, url: &str) {
        if let Some(entry) = self.registration(url) {
            entry.last_result = Instant::now();
            entry.unreachable_since = None;
            entry.failures = 0;
        }
    }

    /// Records that an attempt begun at `started` could not reach the worker,
    /// and removes its registration once the worker is unreachable for too
    /// long.
    ///
    /// An attempt that began before the last result is not counted. It either
    /// ran alongside a counted attempt, or began before the worker answered or
    /// registered again. Configured workers are never removed.
    pub(crate) fn record_unreachable(&mut self, url: &str, started: Instant) {
        if self.configured.remote_url == url {
            return;
        }
        let Some(entry) = self.registration(url) else {
            return;
        };
        if started < entry.last_result {
            return;
        }
        entry.last_result = Instant::now();
        entry.failures += 1;
        let unreachable = entry.unreachable_since.get_or_insert(started).elapsed();
        if entry.failures >= MIN_UNREACHABLE_FAILURES && unreachable >= UNREACHABLE_LIMIT {
            warn!("remote compactor {} unreachable for {:?}", url, unreachable);
            self.deregister(url);
        }
    }

    /// Removes the registration, unless the worker registered again after the
    /// failed attempt began at `started`.
    pub(crate) fn evict(&mut self, url: &str, started: Instant) {
        if self
            .registration(url)
            .is_some_and(|entry| entry.registered_at <= started)
        {
            self.deregister(url);
        }
    }

    fn registration(&mut self, url: &str) -> Option<&mut Registration> {
        self.registered
            .iter_mut()
            .find(|entry| entry.endpoint.remote_url == url)
    }

    pub(crate) fn urls(&self) -> Vec<String> {
        self.eligible()
            .map(|entry| entry.remote_url.clone())
            .collect()
    }

    pub(crate) fn has_eligible_compactor(&self) -> bool {
        self.eligible().next().is_some()
    }

    pub(crate) fn is_eligible(&self, url: &str) -> bool {
        self.eligible().any(|entry| entry.remote_url == url)
    }

    /// Uses the preferred endpoint if it is still eligible, or rotates.
    pub(crate) fn select(
        &mut self,
        preferred: Option<&RemoteCompactor>,
    ) -> Option<RemoteCompactor> {
        if let Some(current) = preferred.and_then(|preferred| {
            self.eligible()
                .find(|entry| entry.remote_url == preferred.remote_url)
        }) {
            return Some(current.clone());
        }
        let count = self.eligible().count();
        if count == 0 {
            return None;
        }
        self.index += 1;
        if self.index >= count {
            self.index = 0;
        }
        self.eligible().nth(self.index).cloned()
    }

    /// Rotates to an endpoint other than `url`, unless it is the only one.
    pub(crate) fn select_other(&mut self, url: &str) -> Option<RemoteCompactor> {
        let next = self.select(None)?;
        if next.remote_url == url {
            self.select(None)
        } else {
            Some(next)
        }
    }

    fn eligible(&self) -> impl Iterator<Item = &RemoteCompactor> {
        self.configured().into_iter().chain(
            self.registered
                .iter()
                .map(|entry| &entry.endpoint)
                .filter(move |entry| entry.remote_url != self.configured.remote_url),
        )
    }
}

#[cfg(test)]
mod tests {
    use tokio::time::advance;

    use super::*;

    const URL: &str = "http://worker/compact";

    // Fails an attempt that takes 10 s, and returns whether the worker is still
    // listed.
    async fn fail_attempt(routes: &mut RemoteCompactors) -> bool {
        let started = Instant::now();
        advance(Duration::from_secs(10)).await;
        routes.record_unreachable(URL, started);
        routes.is_eligible(URL)
    }

    #[tokio::test(start_paused = true)]
    async fn test_unreachable_worker_is_evicted_after_limit_without_contact() {
        let mut routes = RemoteCompactors::new(String::new());
        assert!(routes.register(URL.into()));

        // Time alone is not enough. Attempts that run side by side count once.
        let started = Instant::now();
        advance(Duration::from_secs(10)).await;
        for _ in 0..5 {
            routes.record_unreachable(URL, started);
        }
        advance(UNREACHABLE_LIMIT).await;
        assert!(fail_attempt(&mut routes).await);

        // A contact restarts the clock and the count, also for an attempt that began
        // before it.
        let started = Instant::now();
        routes.record_contact(URL);
        advance(Duration::from_secs(1)).await;
        routes.record_contact(URL);
        routes.record_unreachable(URL, started);
        let first_failure = Instant::now();
        assert!(fail_attempt(&mut routes).await);
        assert!(fail_attempt(&mut routes).await);

        // Another registration of a listed worker changes nothing.
        assert!(!routes.register(URL.into()));
        advance(UNREACHABLE_LIMIT - first_failure.elapsed() - Duration::from_secs(11)).await;
        assert!(fail_attempt(&mut routes).await);
        assert!(!fail_attempt(&mut routes).await);
    }

    #[tokio::test(start_paused = true)]
    async fn test_late_failure_does_not_evict_new_registration() {
        let mut routes = RemoteCompactors::new(String::new());
        assert!(routes.register(URL.into()));
        assert!(fail_attempt(&mut routes).await);
        assert!(fail_attempt(&mut routes).await);
        advance(UNREACHABLE_LIMIT).await;

        // This attempt would evict the old registration.
        let started = Instant::now();
        advance(Duration::from_secs(5)).await;
        assert!(routes.deregister(URL));
        assert!(routes.register(URL.into()));
        routes.record_unreachable(URL, started);
        routes.evict(URL, started);
        assert!(routes.is_eligible(URL));

        // The late failure left no trace in the new registration either.
        assert!(fail_attempt(&mut routes).await);
        advance(UNREACHABLE_LIMIT).await;
        assert!(fail_attempt(&mut routes).await);
        assert!(!fail_attempt(&mut routes).await);
    }

    #[tokio::test(start_paused = true)]
    async fn test_configured_worker_is_not_evicted() {
        let mut routes = RemoteCompactors::new(URL.into());
        assert!(routes.register(URL.into()));
        for _ in 0..3 {
            advance(UNREACHABLE_LIMIT).await;
            assert!(fail_attempt(&mut routes).await);
        }
        // The registration is still there once the address is no longer configured.
        assert!(routes.set_configured(String::new()));
        assert!(routes.is_eligible(URL));
    }

    #[test]
    fn test_select_other_avoids_worker_unless_it_is_the_only_one() {
        let mut routes = RemoteCompactors::new(URL.into());
        assert_eq!(routes.select_other(URL).unwrap().remote_url, URL);
        assert!(routes.register("http://other/compact".into()));
        for _ in 0..3 {
            assert_ne!(routes.select_other(URL).unwrap().remote_url, URL);
        }
        routes.set_configured(String::new());
        assert!(routes.deregister("http://other/compact"));
        assert!(routes.select_other(URL).is_none());
    }

    #[test]
    fn test_remote_retry_rechecks_endpoints_after_route_updates() {
        let first = "http://worker-a/compact";
        let replacement = "http://worker-b/compact";
        let mut routes = RemoteCompactors::new(first.into());
        let previously_selected = routes.select(None).unwrap();
        assert_eq!(previously_selected.remote_url, first);
        assert!(routes.set_configured(replacement.into()));
        assert_eq!(
            routes
                .select(Some(&previously_selected))
                .unwrap()
                .remote_url,
            replacement,
        );
        assert!(routes.register(replacement.into()));
        assert_eq!(routes.urls(), [replacement]);
        assert!(routes.deregister(replacement));
        assert_eq!(routes.urls(), [replacement]);
        assert!(routes.register(replacement.into()));
        assert!(routes.set_configured(String::new()));
        let selected = routes.select(Some(&previously_selected)).unwrap();
        assert_eq!(selected.remote_url, replacement);
        assert!(!selected.permanent);
        assert!(routes.deregister(replacement));
        assert!(!routes.deregister(replacement));
        assert!(routes.urls().is_empty());
        assert!(routes.select(Some(&selected)).is_none());
    }
}
