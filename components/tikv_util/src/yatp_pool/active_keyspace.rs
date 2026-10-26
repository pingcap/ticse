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
use crossbeam::utils::CachePadded;
use parking_lot::Mutex;
use prometheus::{IntCounter, IntGauge};
use rand::{Rng, thread_rng};

use super::metrics::{
    YATP_POOL_FAIR_QUEUE_ACTIVE_KEYSPACE_COUNT_GAUGE_VEC,
    YATP_POOL_FAIR_QUEUE_KEYSPACE_PROMOTIONS_COUNTER_VEC,
    YATP_POOL_FAIR_QUEUE_KEYSPACE_REPLACEMENTS_COUNTER_VEC,
    YATP_POOL_FAIR_QUEUE_LANE_TASK_MIGRATIONS_COUNTER_VEC,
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
/// Number of long-tail sample records retained per classify window.
const USAGE_SAMPLE_CAPACITY: usize = 1_024;
/// Interval between membership decisions.
const CLASSIFY_INTERVAL: Duration = Duration::from_secs(1);

/// Prometheus handles of one pool's active set.
pub(crate) struct ActiveKeyspaceMetrics {
    active_keyspace_count: IntGauge,
    promotions: IntCounter,
    replacements: IntCounter,
    pub(crate) lane_task_migrations: IntCounter,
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
        }
    }
}

/// Decides which keyspaces own dedicated fair-queue groups.
///
/// Routing and active usage recording read the current active set through an
/// [`ArcSwap`] snapshot. Tail samples use fixed slots with atomic writes;
/// tick switches reservoirs before waiting for old sample writers. Membership
/// changes only in [`ActiveKeyspaceClassifier::tick_if_due`], at most once per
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
    /// Reservoir of long-tail usage samples since the last tick.
    usage_samples: ArcSwap<UsageReservoir>,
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
    /// Empty buffer swapped with the live reservoir at the next tick.
    usage_samples: Arc<UsageReservoir>,
}

/// Approximately samples weighted records from one classify window.
///
/// Algorithm R selects records with probability
/// `min(1, USAGE_SAMPLE_CAPACITY / seen_samples)`. Concurrent stores to the
/// same slot can finish out of input order; this potential bias is accepted for
/// approximate hotspot classification to keep sample writes lock-free.
/// Records can represent different amounts of usage, so aggregation keeps their
/// quanta and scales the sum by the inverse retention probability.
struct UsageReservoir {
    /// High 32 bits: keyspace id. Low 32 bits: nonzero quanta, capped at
    /// u32::MAX (about 49.7 days). Zero denotes an empty slot.
    samples: Box<[AtomicU64]>,
    seen_samples: AtomicU64,
}

impl UsageReservoir {
    fn new() -> Self {
        Self {
            samples: (0..USAGE_SAMPLE_CAPACITY)
                .map(|_| AtomicU64::new(0))
                .collect(),
            seen_samples: AtomicU64::new(0),
        }
    }

    /// Records one weighted sample.
    fn record(&self, keyspace_id: u32, quanta: u64, rng: &mut impl Rng) {
        let number = self.seen_samples.fetch_add(1, Ordering::Relaxed) + 1;
        // This admits the new record with probability capacity / seen_samples
        // and, when admitted, replaces a uniformly chosen retained record.
        let index = if number <= USAGE_SAMPLE_CAPACITY as u64 {
            number - 1
        } else {
            rng.gen_range(0..number)
        };
        if index < USAGE_SAMPLE_CAPACITY as u64 {
            let quanta = quanta.min(u64::from(u32::MAX));
            let sample = (u64::from(keyspace_id) << 32) | quanta;
            self.samples[index as usize].store(sample, Ordering::Relaxed);
        }
    }

    /// Waits for producers of a retired window before aggregating it.
    /// New producers already use the other buffer, so they do not wait here.
    fn aggregate_window(window: &mut Arc<Self>, used_us: &mut HashMap<u32, u64>) {
        loop {
            if let Some(window) = Arc::get_mut(window) {
                window.aggregate_into(used_us);
                return;
            }
            std::thread::yield_now();
        }
    }

    /// Aggregates the window's estimated usage and reuses the empty buffer.
    fn aggregate_into(&mut self, used_us: &mut HashMap<u32, u64>) {
        used_us.clear();
        let seen_samples = std::mem::take(self.seen_samples.get_mut());
        let retained = seen_samples.min(USAGE_SAMPLE_CAPACITY as u64);
        for slot in self.samples.iter_mut().take(retained as usize) {
            let sample = std::mem::take(slot.get_mut());
            let keyspace_id = (sample >> 32) as u32;
            let quanta = u64::from(sample as u32);
            *used_us.entry(keyspace_id).or_default() += quanta * USAGE_SAMPLE_QUANTUM_US;
        }
        if seen_samples > retained {
            for used_us in used_us.values_mut() {
                // Widen before multiplying so the estimate need not fit in
                // u64 until after dividing by the retained sample count.
                *used_us =
                    (u128::from(*used_us) * u128::from(seen_samples) / u128::from(retained)) as u64;
            }
        }
    }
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
            usage_samples: ArcSwap::from_pointee(UsageReservoir::new()),
            clock_origin,
            last_tick_ms: AtomicU64::new(0),
            tick_state: Mutex::new(TickState {
                last_tick_at: clock_origin,
                last_lane_used_us: vec![0; lane_count],
                tail_used_us: HashMap::default(),
                usage_samples: Arc::new(UsageReservoir::new()),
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
    /// Reservoir selection covers the whole window instead of only its start.
    /// Quantum-crossing attribution and concurrent sample stores remain
    /// order-dependent.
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
            let mut rng = thread_rng();
            self.usage_samples
                .load()
                .record(keyspace_id, quanta, &mut rng);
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
        // Every producer holds its window's ArcSwap guard through recording.
        // Switch windows, then wait for those guards before reading the old
        // window's count and samples. Both buffers keep their fixed slots.
        state.usage_samples = self.usage_samples.swap(state.usage_samples.clone());
        UsageReservoir::aggregate_window(&mut state.usage_samples, &mut state.tail_used_us);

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
    use std::{collections::HashSet, sync::mpsc};

    use rand::{SeedableRng, rngs::StdRng};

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

    fn retained_samples(reservoir: &UsageReservoir) -> Vec<(u32, u64)> {
        reservoir
            .samples
            .iter()
            .filter_map(|slot| {
                let sample = slot.load(Ordering::Relaxed);
                (sample != 0).then_some(((sample >> 32) as u32, u64::from(sample as u32)))
            })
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
        assert_eq!(
            retained_samples(&classifier.usage_samples.load()),
            vec![(7, 1)]
        );

        // A long poll crosses several quanta at once.
        classifier.record_usage(7, 3_500);
        assert_eq!(
            retained_samples(&classifier.usage_samples.load()),
            vec![(7, 1), (7, 3)]
        );
    }

    #[test]
    fn test_usage_reservoir_scales_usage_and_reuses_packed_slots() {
        let mut reservoir = UsageReservoir::new();
        let mut rng = StdRng::seed_from_u64(1);
        let sample_count = USAGE_SAMPLE_CAPACITY * 4;
        for _ in 0..sample_count {
            reservoir.record(7, 3, &mut rng);
        }
        assert_eq!(retained_samples(&reservoir).len(), USAGE_SAMPLE_CAPACITY);
        let mut used_us = HashMap::default();
        reservoir.aggregate_into(&mut used_us);
        assert_eq!(
            used_us,
            HashMap::from([(7, sample_count as u64 * 3 * USAGE_SAMPLE_QUANTUM_US)])
        );
        assert!(retained_samples(&reservoir).is_empty());

        // Reusing the buffer resets its weights and scaling. Packed ids must
        // retain all bits, and oversized weights must saturate without spilling.
        let max_quanta = u64::from(u32::MAX);
        reservoir.record(0, 1, &mut rng);
        reservoir.record(u32::MAX, max_quanta, &mut rng);
        reservoir.record(6, max_quanta + 1, &mut rng);
        reservoir.aggregate_into(&mut used_us);
        assert_eq!(
            used_us,
            HashMap::from([
                (0, USAGE_SAMPLE_QUANTUM_US),
                (u32::MAX, max_quanta * USAGE_SAMPLE_QUANTUM_US),
                (6, max_quanta * USAGE_SAMPLE_QUANTUM_US),
            ])
        );
    }

    #[test]
    fn test_usage_reservoir_samples_early_and_late_records_uniformly() {
        let reservoir = UsageReservoir::new();
        let mut rng = StdRng::seed_from_u64(2);
        let records_per_keyspace = USAGE_SAMPLE_CAPACITY * 8;
        for keyspace_id in [1, 2] {
            for _ in 0..records_per_keyspace {
                reservoir.record(keyspace_id, 1, &mut rng);
            }
        }
        let early_samples = retained_samples(&reservoir)
            .iter()
            .filter(|&&(keyspace_id, _)| keyspace_id == 1)
            .count();
        // Both halves of the input should occupy about half of the reservoir.
        // Use a fixed seed and allow ample room for sampling variance.
        assert!((448..=576).contains(&early_samples), "{}", early_samples);
    }

    #[test]
    fn test_heavy_keyspace_arriving_after_reservoir_fills_is_promoted() {
        let classifier = new_test_classifier(2);
        for _ in 0..USAGE_SAMPLE_CAPACITY {
            classifier.record_usage(1, USAGE_SAMPLE_QUANTUM_US);
        }
        // A 64-worker window overflows the reservoir. Scaling must let a
        // keyspace arriving after the initial fill reach the promotion threshold.
        for _ in 0..64_000 {
            classifier.record_usage(2, USAGE_SAMPLE_QUANTUM_US);
        }
        assert_eq!(tick(&classifier, WINDOW), vec![(2, 0)]);
        assert_eq!(classifier.route(1), KeyspaceGroupKey::Lane(0));
        assert_eq!(classifier.route(2), KeyspaceGroupKey::Keyspace(2));
    }

    #[test]
    fn test_usage_reservoir_window_switch_keeps_in_flight_writers() {
        let live = Arc::new(ArcSwap::from_pointee(UsageReservoir::new()));
        let (entered_tx, entered_rx) = mpsc::channel();
        let (proceed_tx, proceed_rx) = mpsc::channel();
        let producer = {
            let live = live.clone();
            std::thread::spawn(move || {
                let window = live.load();
                entered_tx.send(()).unwrap();
                proceed_rx.recv().unwrap();
                window.record(7, 1, &mut StdRng::seed_from_u64(1));
            })
        };

        entered_rx.recv().unwrap();
        let mut retired = live.swap(Arc::new(UsageReservoir::new()));
        assert!(Arc::get_mut(&mut retired).is_none());
        // New records proceed in the new window while the old writer pauses.
        live.load().record(8, 2, &mut StdRng::seed_from_u64(2));
        proceed_tx.send(()).unwrap();
        producer.join().unwrap();

        let mut used_us = HashMap::default();
        UsageReservoir::aggregate_window(&mut retired, &mut used_us);
        assert_eq!(used_us, HashMap::from([(7, USAGE_SAMPLE_QUANTUM_US)]));
        retired = live.swap(retired);
        UsageReservoir::aggregate_window(&mut retired, &mut used_us);
        assert_eq!(used_us, HashMap::from([(8, 2 * USAGE_SAMPLE_QUANTUM_US)]));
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
