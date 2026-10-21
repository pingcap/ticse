// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! A bounded exploration history. Only the enclosing controller can change R;
//! this observer never changes cut, guarantee, stall, or memory-recovery rules.

use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

/// Retains at most five disjoint IO health/demand windows for one Store.
#[derive(Default)]
pub struct Exploration {
    windows: VecDeque<(Instant, bool, bool, bool)>,
}
impl Exploration {
    /// Discard exploration evidence without changing credit or controller
    /// actions.
    pub fn clear(&mut self) {
        self.windows.clear();
    }

    /// Called once per completed disjoint IO window, never per sampler tick.
    pub fn observe(&mut self, now: Instant, healthy: bool, binding: bool, partition_binding: bool) {
        if self.windows.back().is_some_and(|(last, ..)| {
            now.saturating_duration_since(*last) > Duration::from_millis(1500)
        }) {
            self.clear();
        }
        self.windows.push_back((
            now,
            healthy,
            healthy && binding,
            healthy && partition_binding,
        ));
        while self.windows.len() > 5 {
            self.windows.pop_front();
        }
    }

    /// Four healthy windows, three with executable credit demand, and two
    /// fresh healthy final windows. An isolated Hold cannot erase prior health.
    pub fn ready(&self, now: Instant) -> bool {
        self.health_ready(now) && self.demand() >= 3
    }

    /// The same low-water health history, using private or elastic credit
    /// demand instead of Store-wide utilization. The controller additionally
    /// requires a memory-regulated Store with real pending work.
    pub fn partition_ready(&self, now: Instant) -> bool {
        self.health_ready(now) && self.partition_demand() >= 3
    }

    fn health_ready(&self, now: Instant) -> bool {
        self.windows.len() == 5
            && self.healthy() >= 4
            && self
                .windows
                .iter()
                .rev()
                .take(2)
                .all(|(_, healthy, ..)| *healthy)
            && self.windows.back().is_some_and(|(at, ..)| {
                now.saturating_duration_since(*at) <= Duration::from_millis(500)
            })
    }
    /// Number of completed IO windows retained for diagnostics.
    pub fn len(&self) -> usize {
        self.windows.len()
    }
    /// Count of healthy retained windows.
    pub fn healthy(&self) -> usize {
        self.windows
            .iter()
            .filter(|(_, healthy, ..)| *healthy)
            .count()
    }
    /// Count of healthy retained windows with executable credit-bound demand.
    pub fn demand(&self) -> usize {
        self.windows
            .iter()
            .filter(|(_, _, binding, _)| *binding)
            .count()
    }
    /// Count of healthy retained windows with private or elastic credit demand.
    pub fn partition_demand(&self) -> usize {
        self.windows
            .iter()
            .filter(|(_, _, _, binding)| *binding)
            .count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn test_isolated_hold_requires_two_new_healthy_windows() {
        let now = Instant::now();
        let mut history = Exploration::default();
        for second in 1..=5 {
            history.observe(now + Duration::from_secs(second), second != 4, true, true);
        }
        assert!(!history.ready(now + Duration::from_secs(5)));
        history.observe(now + Duration::from_secs(6), true, true, true);
        assert!(history.ready(now + Duration::from_secs(6)));
        assert!(!history.ready(now + Duration::from_secs(7)));
    }
    #[test]
    fn test_missing_windows_and_unbound_demand_cannot_explore() {
        let now = Instant::now();
        let mut history = Exploration::default();
        for second in 1..=5 {
            history.observe(now + Duration::from_secs(second), true, false, false);
        }
        assert!(!history.ready(now + Duration::from_secs(5)));
        history.observe(now + Duration::from_secs(7), true, true, true);
        assert_eq!(history.len(), 1);
        history.clear();
        assert_eq!(history.len(), 0);
    }
    #[test]
    fn test_partition_demand_uses_the_same_bounded_health_history() {
        let now = Instant::now();
        let mut history = Exploration::default();
        for second in 1..=5 {
            history.observe(now + Duration::from_secs(second), true, false, true);
        }
        assert!(history.partition_ready(now + Duration::from_secs(5)));
        assert!(!history.ready(now + Duration::from_secs(5)));
        assert!(!history.partition_ready(now + Duration::from_secs(6)));
        history.clear();
        history.observe(now + Duration::from_secs(6), true, false, true);
        assert!(!history.partition_ready(now + Duration::from_secs(6)));
        assert_eq!(history.partition_demand(), 1);
    }
}
