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

use tokio::sync::watch;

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

/// Tracks the configured endpoint, worker registrations, and rotation order.
pub struct RemoteCompactors {
    configured: RemoteCompactor,
    registered: Vec<RemoteCompactor>,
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
        if url.is_empty() || self.registered.iter().any(|entry| entry.remote_url == url) {
            return false;
        }
        info!(
            "add remote compactor {}, total {}",
            url,
            self.registered.len() + 1
        );
        self.registered.push(RemoteCompactor::new(url, false));
        true
    }

    /// Removes only the registration, even if the configured URL matches.
    pub(crate) fn deregister(&mut self, url: &str) -> bool {
        let before = self.registered.len();
        self.registered.retain(|entry| entry.remote_url != url);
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

    fn eligible(&self) -> impl Iterator<Item = &RemoteCompactor> {
        self.configured().into_iter().chain(
            self.registered
                .iter()
                .filter(move |entry| entry.remote_url != self.configured.remote_url),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::RemoteCompactors;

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
