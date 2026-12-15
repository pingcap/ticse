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

use std::collections::HashSet;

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
}

impl RemoteCompactors {
    /// Starts with the configured URL (empty if unset) and no registrations.
    pub fn new(remote_url: String) -> Self {
        Self {
            configured: RemoteCompactor::new(remote_url, true),
            registered: Vec::new(),
            index: 0,
        }
    }

    pub(crate) fn set_configured(&mut self, url: String) -> bool {
        if self.configured.remote_url == url {
            return false;
        }
        self.configured = RemoteCompactor::new(url, true);
        self.index = 0;
        true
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
        true
    }

    pub(crate) fn urls(&self) -> Vec<String> {
        self.eligible()
            .map(|entry| entry.remote_url.clone())
            .collect()
    }

    /// Rechecks the preferred endpoint and rotates past URLs that rejected this
    /// request. Other requests can still use those URLs and advance the cursor.
    pub(crate) fn select(
        &mut self,
        preferred: Option<&RemoteCompactor>,
        excluded_urls: &HashSet<String>,
    ) -> Option<RemoteCompactor> {
        let available = || {
            self.eligible()
                .enumerate()
                .filter(|(_, entry)| !excluded_urls.contains(&entry.remote_url))
        };
        if let Some((_, current)) = preferred.and_then(|preferred| {
            available().find(|(_, entry)| entry.remote_url == preferred.remote_url)
        }) {
            return Some(current.clone());
        }
        let (index, next) = available()
            .find(|(index, _)| *index > self.index)
            .or_else(|| available().next())?;
        let next = next.clone();
        self.index = index;
        Some(next)
    }

    fn eligible(&self) -> impl Iterator<Item = &RemoteCompactor> {
        let configured = (!self.configured.remote_url.is_empty()).then_some(&self.configured);
        configured.into_iter().chain(
            self.registered
                .iter()
                .filter(move |entry| entry.remote_url != self.configured.remote_url),
        )
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::RemoteCompactors;

    #[test]
    fn test_remote_retry_rechecks_endpoints_after_route_updates() {
        let first = "http://worker-a/compact";
        let replacement = "http://worker-b/compact";
        let mut routes = RemoteCompactors::new(first.into());
        let excluded = HashSet::new();
        let previously_selected = routes.select(None, &excluded).unwrap();
        assert_eq!(previously_selected.remote_url, first);
        assert!(routes.set_configured(replacement.into()));
        assert_eq!(
            routes
                .select(Some(&previously_selected), &excluded)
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
        let selected = routes
            .select(Some(&previously_selected), &excluded)
            .unwrap();
        assert_eq!(selected.remote_url, replacement);
        assert!(!selected.permanent);
        assert!(routes.deregister(replacement));
        assert!(!routes.deregister(replacement));
        assert!(routes.urls().is_empty());
        assert!(routes.select(Some(&selected), &excluded).is_none());
    }

    #[test]
    fn test_retry_skips_incompatible_url_across_route_updates() {
        let old = "http://worker-v3/compact";
        let new = "http://worker-v4/compact";
        let mut routes = RemoteCompactors::new(old.into());
        let first = routes.select(None, &HashSet::new()).unwrap();
        let excluded = HashSet::from([first.remote_url.clone()]);

        // A 501 applies to this request even if the URL becomes a registration.
        routes.register(old.into());
        routes.set_configured(new.into());
        let retry = routes.select(Some(&first), &excluded).unwrap();
        assert_eq!(retry.remote_url, new);
        assert_eq!(
            routes.select(None, &HashSet::new()).unwrap().remote_url,
            old
        );
        assert_eq!(routes.select(None, &excluded).unwrap().remote_url, new);
        routes.set_configured(String::new());
        assert!(routes.select(Some(&retry), &excluded).is_none());
    }
}
