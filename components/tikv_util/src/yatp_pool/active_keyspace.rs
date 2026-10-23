// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2026 PingCAP, Inc.

//! Bounded scheduling groups for the keyspace fair queue.
//!
//! Giving every keyspace its own fair-queue group makes scheduling cost grow
//! with the number of keyspaces that sent a request recently, which does not
//! scale to nodes that host a very large number of keyspaces.
//!
//! [`ActiveKeyspaceClassifier`] bounds the group count instead. At most `K`
//! heavy keyspaces own a dedicated group, and every other keyspace is routed
//! by hash into one of `K / 2` shared lanes. A long-tail keyspace whose share
//! of recent usage reaches `1 / K` is promoted out of its lane. Long-tail
//! keyspaces keep no state of their own: their usage is sampled through the
//! lane that schedules them.
//!
//! The lane count must stay below `K`. A keyspace inside a lane cannot use
//! more than the lane's fair share, so with `K` or more lanes a heavy
//! keyspace could be capped below the promotion threshold as soon as one
//! active keyspace is busy. See `doc/features/large-scale-keyspace-fairness.md`
//! for the full design.

use std::{
    cmp::Reverse,
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use arc_swap::ArcSwap;
use crossbeam::{queue::ArrayQueue, utils::CachePadded};
use parking_lot::Mutex;
use prometheus::{IntCounter, IntGauge};

use super::metrics::{
    YATP_POOL_FAIR_QUEUE_ACTIVE_KEYSPACE_COUNT_GAUGE_VEC,
    YATP_POOL_FAIR_QUEUE_KEYSPACE_PROMOTIONS_COUNTER_VEC,
    YATP_POOL_FAIR_QUEUE_KEYSPACE_REPLACEMENTS_COUNTER_VEC,
    YATP_POOL_FAIR_QUEUE_LANE_TASK_MIGRATIONS_COUNTER_VEC,
    YATP_POOL_FAIR_QUEUE_USAGE_SAMPLES_DROPPED_COUNTER_VEC,
};
use crate::time::Instant;

/// Scheduling group of a keyspace task in the keyspace fair queue.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum KeyspaceGroupKey {
    /// A keyspace with its own virtual-time ledger.
    Keyspace(u32),
    /// A shared lane for long-tail keyspaces, selected by keyspace hash.
    Lane(u16),
}

/// Measured usage represented by one long-tail usage sample.
const USAGE_SAMPLE_QUANTUM_US: u64 = 1_000;
/// Capacity of the long-tail usage sample queue, drained once per tick.
const USAGE_SAMPLE_CAPACITY: usize = 16 * 1024;
/// Interval between membership decisions.
const CLASSIFY_INTERVAL: Duration = Duration::from_secs(1);

/// Prometheus handles of one pool's active set.
pub(crate) struct ActiveKeyspaceMetrics {
    active_keyspace_count: IntGauge,
    promotions: IntCounter,
    replacements: IntCounter,
    pub(crate) lane_task_migrations: IntCounter,
    dropped_usage_samples: IntCounter,
}

impl ActiveKeyspaceMetrics {
    pub(crate) fn new(pool_name: &str) -> Self {
        let labels = [pool_name];
        Self {
            active_keyspace_count: YATP_POOL_FAIR_QUEUE_ACTIVE_KEYSPACE_COUNT_GAUGE_VEC
                .with_label_values(&labels),
            promotions: YATP_POOL_FAIR_QUEUE_KEYSPACE_PROMOTIONS_COUNTER_VEC
                .with_label_values(&labels),
            replacements: YATP_POOL_FAIR_QUEUE_KEYSPACE_REPLACEMENTS_COUNTER_VEC
                .with_label_values(&labels),
            lane_task_migrations: YATP_POOL_FAIR_QUEUE_LANE_TASK_MIGRATIONS_COUNTER_VEC
                .with_label_values(&labels),
            dropped_usage_samples: YATP_POOL_FAIR_QUEUE_USAGE_SAMPLES_DROPPED_COUNTER_VEC
                .with_label_values(&labels),
        }
    }
}

/// Decides which keyspaces own dedicated fair-queue groups.
///
/// Routing and usage recording are lock-free: they read the current active
/// set through an [`ArcSwap`] snapshot. Membership changes only in
/// [`ActiveKeyspaceClassifier::tick_if_due`], at most once per
/// [`CLASSIFY_INTERVAL`]:
///
/// * A long-tail keyspace whose sampled usage in the last window is at least `1
///   / K` of the total is promoted.
/// * When the active set is full, a candidate replaces the active keyspace with
///   the lowest usage, but only if that usage is below half the promotion
///   threshold. An evicted keyspace must grow back to the threshold before it
///   is promoted again, which keeps a 2x gap against flapping.
/// * Active keyspaces are never demoted otherwise. A keyspace that became light
///   keeps its dedicated group, which is no less fair than a lane, until its
///   slot is needed.
pub(crate) struct ActiveKeyspaceClassifier {
    /// Maximum number of active keyspaces, `K`.
    max_active: usize,
    /// Cumulative measured usage of long-tail keyspaces in each lane.
    lane_used_us: Box<[CachePadded<AtomicU64>]>,
    /// Current active set, replaced as a whole when membership changes.
    active: ArcSwap<ActiveSnapshot>,
    /// Long-tail usage samples `(keyspace_id, quanta)` since the last tick.
    usage_samples: ArrayQueue<(u32, u16)>,
    /// Origin of the coarse clock used to rate-limit ticks.
    clock_origin: Instant,
    /// Milliseconds after `clock_origin` when the last tick started.
    last_tick_ms: AtomicU64,
    /// State owned by the running tick.
    tick_state: Mutex<TickState>,
    metrics: ActiveKeyspaceMetrics,
}

/// Active keyspaces, sorted by keyspace id.
#[derive(Default)]
struct ActiveSnapshot {
    members: Vec<Arc<ActiveKeyspace>>,
}

impl ActiveSnapshot {
    #[inline]
    fn get(&self, keyspace_id: u32) -> Option<&ActiveKeyspace> {
        self.members
            .binary_search_by_key(&keyspace_id, |member| member.keyspace_id)
            .ok()
            .map(|index| self.members[index].as_ref())
    }
}

struct ActiveKeyspace {
    keyspace_id: u32,
    /// Measured usage since the last tick.
    used_us: AtomicU64,
}

impl ActiveKeyspace {
    fn new(keyspace_id: u32) -> Self {
        Self {
            keyspace_id,
            used_us: AtomicU64::new(0),
        }
    }
}

struct TickState {
    last_tick_at: Instant,
    /// Lane usage counters observed by the previous tick.
    last_lane_used_us: Vec<u64>,
    /// Long-tail usage aggregated from samples, reused across ticks to avoid
    /// reallocating.
    tail_used_us: HashMap<u32, u64>,
}

impl ActiveKeyspaceClassifier {
    /// Creates a classifier with at most `max_active` active keyspaces and
    /// `max_active / 2` shared lanes.
    pub(crate) fn new(max_active: usize, metrics: ActiveKeyspaceMetrics) -> Self {
        assert!(
            max_active >= 2,
            "active keyspace set needs at least one shared lane"
        );
        let lane_count = max_active / 2;
        assert!(lane_count <= u16::MAX as usize);
        let clock_origin = Instant::now_coarse();
        metrics.active_keyspace_count.set(0);
        Self {
            max_active,
            lane_used_us: (0..lane_count)
                .map(|_| CachePadded::new(AtomicU64::new(0)))
                .collect(),
            active: ArcSwap::from_pointee(ActiveSnapshot::default()),
            usage_samples: ArrayQueue::new(USAGE_SAMPLE_CAPACITY),
            clock_origin,
            last_tick_ms: AtomicU64::new(0),
            tick_state: Mutex::new(TickState {
                last_tick_at: clock_origin,
                last_lane_used_us: vec![0; lane_count],
                tail_used_us: HashMap::default(),
            }),
            metrics,
        }
    }

    /// Returns the group that schedules `keyspace_id` now.
    #[inline]
    pub(crate) fn route(&self, keyspace_id: u32) -> KeyspaceGroupKey {
        if self.active.load().get(keyspace_id).is_some() {
            KeyspaceGroupKey::Keyspace(keyspace_id)
        } else {
            KeyspaceGroupKey::Lane(self.lane_of(keyspace_id))
        }
    }

    /// Records measured usage of one poll of `keyspace_id`.
    ///
    /// Active keyspaces are counted exactly. Long-tail usage is added to the
    /// keyspace's lane, and every whole [`USAGE_SAMPLE_QUANTUM_US`] crossed by
    /// the lane counter is attributed to the keyspace whose poll crossed it.
    /// A keyspace is therefore sampled in proportion to its usage without
    /// keeping a counter of its own.
    pub(crate) fn record_usage(&self, keyspace_id: u32, used_us: u64) {
        if used_us == 0 {
            return;
        }
        if let Some(active) = self.active.load().get(keyspace_id) {
            active.used_us.fetch_add(used_us, Ordering::Relaxed);
            return;
        }
        let lane = &self.lane_used_us[self.lane_of(keyspace_id) as usize];
        let prev_used_us = lane.fetch_add(used_us, Ordering::Relaxed);
        let quanta = (prev_used_us + used_us) / USAGE_SAMPLE_QUANTUM_US
            - prev_used_us / USAGE_SAMPLE_QUANTUM_US;
        if quanta > 0 {
            let quanta = quanta.min(u16::MAX as u64) as u16;
            if self.usage_samples.push((keyspace_id, quanta)).is_err() {
                self.metrics.dropped_usage_samples.inc();
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn metrics_for_test(&self) -> &ActiveKeyspaceMetrics {
        &self.metrics
    }

    /// Records task slices moved from a lane to a promoted keyspace's group.
    pub(crate) fn on_lane_tasks_migrated(&self, count: usize) {
        self.metrics.lane_task_migrations.inc_by(count as u64);
    }

    /// Updates membership if [`CLASSIFY_INTERVAL`] has elapsed since the last
    /// tick.
    ///
    /// `on_promote(keyspace_id, lane)` runs for each promoted keyspace before
    /// the new active set is published, so tasks routed to the keyspace's new
    /// group never observe it before the caller prepares it.
    pub(crate) fn tick_if_due(&self, on_promote: impl FnMut(u32, u16)) {
        let now = Instant::now_coarse();
        let now_ms = now.saturating_duration_since(self.clock_origin).as_millis() as u64;
        let last_tick_ms = self.last_tick_ms.load(Ordering::Relaxed);
        if now_ms.saturating_sub(last_tick_ms) < CLASSIFY_INTERVAL.as_millis() as u64 {
            return;
        }
        if self
            .last_tick_ms
            .compare_exchange(last_tick_ms, now_ms, Ordering::Relaxed, Ordering::Relaxed)
            .is_err()
        {
            return;
        }
        let Some(mut state) = self.tick_state.try_lock() else {
            return;
        };
        let window = now.saturating_duration_since(state.last_tick_at);
        state.last_tick_at = now;
        self.tick(&mut state, window, on_promote);
    }

    /// Runs one tick over `window` regardless of the classify interval.
    #[cfg(test)]
    pub(crate) fn tick_with_window(&self, window: Duration, on_promote: impl FnMut(u32, u16)) {
        let mut state = self.tick_state.lock();
        self.tick(&mut state, window, on_promote);
    }

    fn tick(&self, state: &mut TickState, window: Duration, mut on_promote: impl FnMut(u32, u16)) {
        let snapshot = self.active.load_full();
        let members: Vec<(u32, u64)> = snapshot
            .members
            .iter()
            .map(|member| {
                (
                    member.keyspace_id,
                    member.used_us.swap(0, Ordering::Relaxed),
                )
            })
            .collect();
        let mut total_used_us: u64 = members.iter().map(|(_, used_us)| used_us).sum();
        for (lane, last_used_us) in self
            .lane_used_us
            .iter()
            .zip(state.last_lane_used_us.iter_mut())
        {
            let used_us = lane.load(Ordering::Relaxed);
            total_used_us += used_us.saturating_sub(*last_used_us);
            *last_used_us = used_us;
        }
        state.tail_used_us.clear();
        while let Some((keyspace_id, quanta)) = self.usage_samples.pop() {
            *state.tail_used_us.entry(keyspace_id).or_default() +=
                u64::from(quanta) * USAGE_SAMPLE_QUANTUM_US;
        }

        // Count at least one fully busy worker, so that a nearly idle pool
        // does not promote keyspaces whose usage is tiny in absolute terms.
        let total_used_us = total_used_us.max(window.as_micros() as u64);
        let threshold_us = total_used_us.div_ceil(self.max_active as u64);
        let candidates = state
            .tail_used_us
            .iter()
            // A keyspace promoted during this window can still have samples
            // from before its promotion.
            .filter(|(keyspace_id, _)| snapshot.get(**keyspace_id).is_none())
            .map(|(keyspace_id, used_us)| (*keyspace_id, *used_us))
            .collect();
        let plan = plan_membership(&members, candidates, threshold_us, self.max_active);
        if plan.promoted.is_empty() {
            return;
        }

        let mut new_members: Vec<_> = snapshot
            .members
            .iter()
            .filter(|member| !plan.evicted.contains(&member.keyspace_id))
            .cloned()
            .collect();
        for &keyspace_id in &plan.promoted {
            on_promote(keyspace_id, self.lane_of(keyspace_id));
            new_members.push(Arc::new(ActiveKeyspace::new(keyspace_id)));
        }
        new_members.sort_unstable_by_key(|member| member.keyspace_id);
        let active_keyspace_count = new_members.len();
        self.active.store(Arc::new(ActiveSnapshot {
            members: new_members,
        }));

        self.metrics.promotions.inc_by(plan.promoted.len() as u64);
        self.metrics.replacements.inc_by(plan.evicted.len() as u64);
        self.metrics
            .active_keyspace_count
            .set(active_keyspace_count as i64);
        info!(
            "keyspace fair queue active set changed";
            "promoted" => ?plan.promoted,
            "evicted" => ?plan.evicted,
            "promotion_threshold_us" => threshold_us,
            "window_used_us" => total_used_us,
            "active_keyspace_count" => active_keyspace_count,
        );
    }

    #[inline]
    fn lane_of(&self, keyspace_id: u32) -> u16 {
        // Multiplicative hashing spreads consecutively allocated keyspace ids
        // across lanes.
        let hash = keyspace_id.wrapping_mul(0x9E37_79B9) >> 16;
        (hash as usize % self.lane_used_us.len()) as u16
    }
}

/// Membership changes decided for one classify window.
#[derive(Debug, Default, PartialEq)]
struct MembershipPlan {
    promoted: Vec<u32>,
    evicted: Vec<u32>,
}

/// Decides membership changes from the usage observed in one window.
///
/// `members` holds every active keyspace and `candidates` holds long-tail
/// keyspaces, each with its usage in the window. Candidates at or above
/// `threshold_us` are admitted heaviest first while the set has free slots.
/// Once full, a candidate replaces the lightest member only if that member's
/// usage is below half of `threshold_us`.
fn plan_membership(
    members: &[(u32, u64)],
    mut candidates: Vec<(u32, u64)>,
    threshold_us: u64,
    max_active: usize,
) -> MembershipPlan {
    candidates.retain(|(_, used_us)| *used_us >= threshold_us);
    // Ties break by keyspace id so that decisions are deterministic.
    candidates.sort_unstable_by_key(|&(keyspace_id, used_us)| (Reverse(used_us), keyspace_id));

    let mut members = members.to_vec();
    let mut plan = MembershipPlan::default();
    for (keyspace_id, used_us) in candidates {
        if members.len() < max_active {
            members.push((keyspace_id, used_us));
            plan.promoted.push(keyspace_id);
            continue;
        }
        let (lightest_index, &(lightest_keyspace_id, lightest_used_us)) = members
            .iter()
            .enumerate()
            .min_by_key(|(_, (keyspace_id, used_us))| (*used_us, *keyspace_id))
            .expect("a full active set is not empty");
        // The condition does not depend on the candidate, so lighter
        // candidates cannot replace anyone either.
        if lightest_used_us.saturating_mul(2) >= threshold_us {
            break;
        }
        plan.evicted.push(lightest_keyspace_id);
        plan.promoted.push(keyspace_id);
        members[lightest_index] = (keyspace_id, used_us);
    }
    plan
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    const WINDOW: Duration = Duration::from_secs(1);

    fn new_test_classifier(max_active: usize) -> ActiveKeyspaceClassifier {
        ActiveKeyspaceClassifier::new(
            max_active,
            ActiveKeyspaceMetrics::new("test-active-keyspace-classifier"),
        )
    }

    /// Runs one tick over `window` and returns the `(keyspace_id, lane)` pairs
    /// passed to the promotion callback.
    fn tick(classifier: &ActiveKeyspaceClassifier, window: Duration) -> Vec<(u32, u16)> {
        let mut promoted = vec![];
        classifier.tick_with_window(window, |keyspace_id, lane| {
            promoted.push((keyspace_id, lane))
        });
        promoted
    }

    fn active_keyspaces(classifier: &ActiveKeyspaceClassifier) -> Vec<u32> {
        classifier
            .active
            .load()
            .members
            .iter()
            .map(|member| member.keyspace_id)
            .collect()
    }

    #[test]
    fn test_route_spreads_long_tail_keyspaces_across_stable_lanes() {
        let classifier = new_test_classifier(16);
        assert_eq!(classifier.lane_used_us.len(), 8);

        // Consecutively allocated keyspace ids must use every lane, and a
        // keyspace must always map to the same lane.
        let lanes: HashSet<_> = (0..1_000)
            .map(|keyspace_id| {
                let group = classifier.route(keyspace_id);
                assert_eq!(group, classifier.route(keyspace_id));
                group
            })
            .collect();
        assert_eq!(lanes.len(), 8);
        assert!(
            lanes
                .iter()
                .all(|group| matches!(group, KeyspaceGroupKey::Lane(lane) if *lane < 8))
        );
    }

    #[test]
    fn test_tail_usage_is_sampled_once_per_quantum() {
        let classifier = new_test_classifier(16);

        // Ten 100us polls cross exactly one 1ms quantum of the lane counter.
        for _ in 0..10 {
            classifier.record_usage(7, 100);
        }
        assert_eq!(classifier.usage_samples.pop(), Some((7, 1)));
        assert_eq!(classifier.usage_samples.pop(), None);

        // A long poll crosses several quanta at once.
        classifier.record_usage(7, 3_500);
        assert_eq!(classifier.usage_samples.pop(), Some((7, 3)));
    }

    #[test]
    fn test_tail_usage_samples_are_dropped_when_queue_is_full() {
        let classifier = new_test_classifier(16);
        let dropped_before = classifier.metrics.dropped_usage_samples.get();

        for _ in 0..USAGE_SAMPLE_CAPACITY + 3 {
            classifier.record_usage(7, USAGE_SAMPLE_QUANTUM_US);
        }
        assert_eq!(classifier.usage_samples.len(), USAGE_SAMPLE_CAPACITY);
        assert_eq!(
            classifier.metrics.dropped_usage_samples.get() - dropped_before,
            3
        );
    }

    #[test]
    fn test_heavy_keyspace_is_promoted_and_then_counted_exactly() {
        let classifier = new_test_classifier(16);
        let heavy_lane = classifier.lane_of(1);

        // One heavy keyspace and many light ones share the window. Only the
        // heavy keyspace reaches 1/16 of the total usage.
        classifier.record_usage(1, 900_000);
        for keyspace_id in 100..1_100 {
            classifier.record_usage(keyspace_id, 100);
        }
        assert_eq!(tick(&classifier, WINDOW), vec![(1, heavy_lane)]);
        assert_eq!(active_keyspaces(&classifier), vec![1]);
        assert_eq!(classifier.route(1), KeyspaceGroupKey::Keyspace(1));

        // After promotion, usage goes to the keyspace's own counter rather
        // than to its former lane.
        let lane_used_us = classifier.lane_used_us[heavy_lane as usize].load(Ordering::Relaxed);
        classifier.record_usage(1, 12_345);
        assert_eq!(
            classifier.lane_used_us[heavy_lane as usize].load(Ordering::Relaxed),
            lane_used_us
        );
        assert_eq!(
            classifier
                .active
                .load()
                .get(1)
                .unwrap()
                .used_us
                .load(Ordering::Relaxed),
            12_345
        );
    }

    #[test]
    fn test_idle_pool_does_not_promote_light_keyspaces() {
        let classifier = new_test_classifier(16);

        // A keyspace that is the only user of an idle pool still uses far less
        // than 1/16 of one busy worker, so it stays in its lane.
        classifier.record_usage(1, 50_000);
        assert!(tick(&classifier, WINDOW).is_empty());
        assert!(active_keyspaces(&classifier).is_empty());
        assert!(matches!(classifier.route(1), KeyspaceGroupKey::Lane(_)));

        // The same usage over a short window does count.
        classifier.record_usage(1, 50_000);
        assert_eq!(tick(&classifier, Duration::from_millis(100)).len(), 1);
    }

    #[test]
    fn test_full_active_set_replaces_only_idle_members() {
        let classifier = new_test_classifier(4);

        // Fill the active set with four equally heavy keyspaces.
        for keyspace_id in 1..=4 {
            classifier.record_usage(keyspace_id, 500_000);
        }
        assert_eq!(tick(&classifier, WINDOW).len(), 4);
        assert_eq!(active_keyspaces(&classifier), vec![1, 2, 3, 4]);

        // While every member stays busy, a new heavy keyspace above the
        // promotion threshold still cannot replace any of them.
        for keyspace_id in 1..=4 {
            classifier.record_usage(keyspace_id, 500_000);
        }
        classifier.record_usage(5, 1_000_000);
        assert!(tick(&classifier, WINDOW).is_empty());
        assert_eq!(active_keyspaces(&classifier), vec![1, 2, 3, 4]);

        // Once keyspace 3 goes idle, the new heavy keyspace replaces it.
        for keyspace_id in [1, 2, 4] {
            classifier.record_usage(keyspace_id, 500_000);
        }
        classifier.record_usage(5, 1_000_000);
        assert_eq!(tick(&classifier, WINDOW), vec![(5, classifier.lane_of(5))]);
        assert_eq!(active_keyspaces(&classifier), vec![1, 2, 4, 5]);
        assert!(matches!(classifier.route(3), KeyspaceGroupKey::Lane(_)));
    }

    #[test]
    fn test_plan_membership_admits_heaviest_candidates_first() {
        // Two free slots: the two heaviest candidates above the threshold win.
        let plan = plan_membership(&[(1, 900)], vec![(7, 100), (8, 300), (9, 200)], 150, 3);
        assert_eq!(
            plan,
            MembershipPlan {
                promoted: vec![8, 9],
                evicted: vec![],
            }
        );
    }

    #[test]
    fn test_plan_membership_keeps_a_2x_gap_before_replacing() {
        // The lightest member uses exactly half the threshold: not replaced.
        let plan = plan_membership(&[(1, 900), (2, 50)], vec![(7, 1_000)], 100, 2);
        assert_eq!(plan, MembershipPlan::default());

        // Below half the threshold, the heaviest candidate replaces it and the
        // next candidate stops at the now heavier lightest member.
        let plan = plan_membership(&[(1, 900), (2, 49)], vec![(7, 1_000), (8, 120)], 100, 2);
        assert_eq!(
            plan,
            MembershipPlan {
                promoted: vec![7],
                evicted: vec![2],
            }
        );
    }
}
