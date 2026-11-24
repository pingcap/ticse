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

use std::{
    collections::VecDeque,
    sync::Mutex,
    time::{Duration, Instant},
};

/// The maximum number of lifetime changes kept. Changes only happen on online
/// config updates, so the limit is rarely reached.
const MAX_LIFETIME_CHANGES: usize = 64;

/// The local file lifetime that the GC worker publishes to readers that use
/// retired local files without pinning them, such as CDC incremental scans.
///
/// The GC worker publishes a longer lifetime only when it starts enforcing it,
/// and a shorter lifetime before it starts enforcing it. A reader that started
/// at `t` is therefore safe as long as it stays within `min_since(t)` of the
/// time its files were retired.
pub struct LocalFileGcLifetime {
    /// Published lifetimes in publication order. The first entry is the
    /// startup lifetime.
    changes: Mutex<VecDeque<(Instant, Duration)>>,
}

impl LocalFileGcLifetime {
    pub fn new(startup_lifetime: Duration) -> Self {
        Self {
            changes: Mutex::new(VecDeque::from([(Instant::now(), startup_lifetime)])),
        }
    }

    /// Publishes `lifetime` as the current lifetime. Publishing the current
    /// lifetime again is a no-op.
    pub fn publish(&self, lifetime: Duration) {
        let mut changes = self.changes.lock().unwrap();
        if changes.back().map(|(_, current)| *current) == Some(lifetime) {
            return;
        }
        if changes.len() >= MAX_LIFETIME_CHANGES {
            // Merge the two oldest entries into the smaller lifetime. Readers
            // that started before the second entry only get a shorter, safe
            // lifetime.
            let (start, first) = changes.pop_front().unwrap();
            let (_, second) = changes.pop_front().unwrap();
            changes.push_front((start, first.min(second)));
        }
        changes.push_back((Instant::now(), lifetime));
    }

    /// Returns the minimum lifetime published since `start`, including the
    /// lifetime that was current at `start`. A lifetime published at exactly
    /// `start` counts as published after it. Once old entries are merged, a
    /// `start` within the merged span may get an earlier, shorter lifetime.
    /// Both cases only err on the short side.
    pub fn min_since(&self, start: Instant) -> Duration {
        let changes = self.changes.lock().unwrap();
        let mut current_at_start = None;
        let mut min_after_start: Option<Duration> = None;
        for (published_at, lifetime) in changes.iter() {
            if *published_at < start {
                current_at_start = Some(*lifetime);
            } else {
                min_after_start = Some(min_after_start.map_or(*lifetime, |min| min.min(*lifetime)));
            }
        }
        match (current_at_start, min_after_start) {
            (Some(current), Some(min)) => current.min(min),
            (Some(lifetime), None) | (None, Some(lifetime)) => lifetime,
            (None, None) => unreachable!("the startup lifetime is never removed"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SHORT: Duration = Duration::from_secs(30);
    const LONG: Duration = Duration::from_secs(90);

    /// Returns an instant strictly after every lifetime published so far.
    fn instant_after_publications() -> Instant {
        std::thread::sleep(Duration::from_millis(1));
        let now = Instant::now();
        std::thread::sleep(Duration::from_millis(1));
        now
    }

    #[test]
    fn test_min_since_returns_lifetime_current_at_start() {
        let lifetime = LocalFileGcLifetime::new(SHORT);
        lifetime.publish(LONG);
        let start = instant_after_publications();

        assert_eq!(lifetime.min_since(start), LONG);
    }

    #[test]
    fn test_min_since_keeps_decrease_after_reincrease() {
        let lifetime = LocalFileGcLifetime::new(SHORT);
        lifetime.publish(LONG);
        let start = instant_after_publications();
        lifetime.publish(SHORT);
        lifetime.publish(LONG);

        assert_eq!(lifetime.min_since(start), SHORT);
    }

    #[test]
    fn test_min_since_before_increase_returns_previous_lifetime() {
        let lifetime = LocalFileGcLifetime::new(SHORT);
        let start = instant_after_publications();
        lifetime.publish(LONG);

        assert_eq!(lifetime.min_since(start), SHORT);
        assert_eq!(lifetime.min_since(instant_after_publications()), LONG);
    }

    #[test]
    fn test_publish_beyond_limit_merges_oldest_into_shorter_lifetime() {
        let lifetime = LocalFileGcLifetime::new(SHORT);
        let start = instant_after_publications();
        for i in 0..MAX_LIFETIME_CHANGES * 2 {
            lifetime.publish(LONG + Duration::from_secs(i as u64));
        }

        assert_eq!(lifetime.changes.lock().unwrap().len(), MAX_LIFETIME_CHANGES);
        assert_eq!(lifetime.min_since(start), SHORT);
    }
}
