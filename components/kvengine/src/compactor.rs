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

/// While there are other workers, an unreachable one gets one job per interval.
/// These jobs notice its recovery, or remove it in the end.
const PROBE_INTERVAL: Duration = Duration::from_secs(30);

/// Once no worker has been reachable for this long, a job falls back to a local
/// compaction after its first failure. About as long as the retries of one job.
pub(crate) const LOCAL_FALLBACK_AFTER: Duration = Duration::from_secs(90);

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
    /// When the worker may get another job if it is unreachable.
    next_probe: Instant,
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
            next_probe: now,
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
        self.rotate(None)
    }

    /// Rotates to an endpoint other than `url`, unless it is the only one.
    pub(crate) fn select_other(&mut self, url: &str) -> Option<RemoteCompactor> {
        self.rotate(Some(url))
    }

    /// Takes the next endpoint in turn. `avoided` comes last, and unreachable
    /// workers that are not due for a probe come after the others.
    fn rotate(&mut self, avoided: Option<&str>) -> Option<RemoteCompactor> {
        let now = Instant::now();
        let candidates: Vec<_> = self.eligible().collect();
        let index = (1..=candidates.len())
            .map(|step| (self.index + step) % candidates.len())
            .min_by_key(|&index| {
                let url = candidates[index].remote_url.as_str();
                (avoided == Some(url), self.is_held_back(url, now))
            })?;
        let next = candidates[index].clone();
        self.index = index;
        // Set when handing out the worker, so that parallel jobs share one probe.
        if let Some(entry) = self.registration(&next.remote_url) {
            entry.next_probe = now + PROBE_INTERVAL;
        }
        Some(next)
    }

    fn is_held_back(&self, url: &str, now: Instant) -> bool {
        self.registered.iter().any(|entry| {
            entry.endpoint.remote_url == url
                && entry.unreachable_since.is_some()
                && now < entry.next_probe
        })
    }

    /// Whether no endpoint is left that was reachable within `duration`. A
    /// configured endpoint has no unreachable clock and counts as reachable.
    pub(crate) fn all_unreachable_for(&self, duration: Duration) -> bool {
        self.configured().is_none()
            && self.registered.iter().all(|entry| {
                entry
                    .unreachable_since
                    .is_some_and(|since| since.elapsed() >= duration)
            })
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

    #[tokio::test(start_paused = true)]
    async fn test_unreachable_worker_gets_one_job_per_probe_interval() {
        let healthy = "http://healthy/compact";
        let mut routes = RemoteCompactors::new(String::new());
        assert!(routes.register(URL.into()));
        assert!(routes.register(healthy.into()));
        let jobs_for_worker = |routes: &mut RemoteCompactors| {
            (0..10)
                .filter(|_| routes.select(None).unwrap().remote_url == URL)
                .count()
        };
        assert_eq!(jobs_for_worker(&mut routes), 5);

        assert!(fail_attempt(&mut routes).await);
        assert_eq!(jobs_for_worker(&mut routes), 0);
        for _ in 0..3 {
            advance(PROBE_INTERVAL).await;
            assert_eq!(jobs_for_worker(&mut routes), 1);
            assert!(fail_attempt(&mut routes).await);
        }

        // A contact ends the restriction at once.
        routes.record_contact(URL);
        assert_eq!(jobs_for_worker(&mut routes), 5);

        // Without a reachable worker, they take turns as usual.
        assert!(fail_attempt(&mut routes).await);
        routes.record_unreachable(healthy, Instant::now());
        assert_eq!(jobs_for_worker(&mut routes), 5);
        assert!(!routes.all_unreachable_for(Duration::from_secs(1)));
        advance(Duration::from_secs(1)).await;
        assert!(routes.all_unreachable_for(Duration::from_secs(1)));
        assert!(routes.set_configured("http://configured/compact".into()));
        assert!(!routes.all_unreachable_for(Duration::from_secs(1)));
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
