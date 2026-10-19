// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Bounded Store memory observations exchanged outside the Raft state machine.
//! They constrain new foreground admission only; committed work must drain.

use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use kvproto::raft_serverpb::RaftMessage;
use lazy_static::lazy_static;
use prometheus::{IntCounterVec, IntGaugeVec, register_int_counter_vec, register_int_gauge_vec};

/// Observation cadence, independent of Raft's heartbeat/base tick interval.
pub const MEMORY_SAMPLE_INTERVAL: Duration = Duration::from_millis(100);
const REPORT_INTERVAL: Duration = Duration::from_millis(250);
const MAX_SAMPLE_AGE: Duration = Duration::from_secs(3);
const ACTIVE_STORE_TTL: Duration = Duration::from_secs(30);
const MAX_ACTIVE_STORES: usize = 4096;
const MAX_PENDING_REQUESTS: usize = 16;
const ENVELOPE_PREFIX: &[u8] = b"TIKV-AC-MEM\0\x01";

lazy_static! {
    static ref LOCAL_MEMORY: IntGaugeVec = register_int_gauge_vec!(
        "tikv_storage_write_admission_follower_memory_bytes",
        "Store retained memtable capacity estimate and configured boundaries; independent of admission mode",
        &["kind"]
    )
    .unwrap();
    static ref FEEDBACK_EVENTS: IntCounterVec = register_int_counter_vec!(
        "tikv_storage_write_admission_follower_feedback_total",
        "Store memory control envelopes: accepted/rejected reports, subscriptions and cache limits",
        &["event"]
    )
    .unwrap();
    static ref FEEDBACK_STORES: IntGaugeVec = register_int_gauge_vec!(
        "tikv_storage_write_admission_follower_feedback_stores",
        "Active Store memory feedback: interested destinations, subscriptions, fresh and unknown observations",
        &["state"]
    )
    .unwrap();
}

/// Actual retained memtable allocation estimate and configured Store limits.
/// This is neither a hard allocator quota nor total process RSS.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StoreMemoryPressure {
    pub memtable_bytes: u64,
    pub soft_limit_bytes: u64,
    pub hard_limit_bytes: u64,
    pub process_memory_pressure: bool,
}

/// A producer epoch advances only when memory is sampled, never on retransmit.
#[derive(Clone, Debug)]
pub struct LocalMemoryPressure {
    pub boot_generation: u64,
    pub epoch: u64,
    pub age: Duration,
    /// Missing or expired observations are Unknown, not evidence of recovery.
    pub sample: Option<StoreMemoryPressure>,
}

/// One destination Store's observation, usable only for its current replicas.
#[derive(Clone, Debug)]
pub struct RemoteMemoryPressure {
    pub store_id: u64,
    pub boot_generation: u64,
    pub epoch: u64,
    pub age: Duration,
    pub sample: Option<StoreMemoryPressure>,
}

/// Non-consuming snapshot; unrelated destinations never become Store-wide cuts.
#[derive(Clone, Debug)]
pub struct FollowerPressureSnapshot {
    pub local: LocalMemoryPressure,
    pub remote: Vec<RemoteMemoryPressure>,
}

#[derive(Clone, Debug)]
struct LocalObservation {
    epoch: u64,
    observed_at: Instant,
    sample: StoreMemoryPressure,
}

#[derive(Debug)]
struct RequestState {
    last_interest: Instant,
    sent: VecDeque<(u64, Instant)>,
    // A retired boot cannot answer requests issued after its replacement.
    // Keep its tombstone until all requests it could have seen expire.
    retired_boots: VecDeque<(u64, u64)>,
    remote: Option<RemoteObservation>,
}

#[derive(Debug)]
struct RemoteObservation {
    boot_generation: u64,
    epoch: u64,
    request_epoch: u64,
    received_at: Instant,
    age_at_receipt: Duration,
    sample: StoreMemoryPressure,
}

#[derive(Debug)]
struct Subscription {
    subscriber_boot: u64,
    request_epoch: u64,
    last_request: Instant,
    last_report: Option<Instant>,
}

#[derive(Debug, Default)]
struct FeedbackState {
    store_id: u64,
    local: Option<LocalObservation>,
    next_request_epoch: u64,
    requests: HashMap<u64, RequestState>,
    subscribers: HashMap<u64, Subscription>,
    last_prune: Option<Instant>,
}

#[derive(Debug)]
struct FeedbackInner {
    boot_generation: u64,
    state: Mutex<FeedbackState>,
}

/// Shared by one engine's foreground admission, transport, and memory sampler.
/// State is proportional to active destination Stores, not Regions or requests.
#[derive(Clone, Debug)]
pub struct FollowerPressureFeedback(Arc<FeedbackInner>);

impl Default for FollowerPressureFeedback {
    fn default() -> Self {
        Self(Arc::new(FeedbackInner {
            boot_generation: rand::random::<u64>().max(1),
            state: Mutex::default(),
        }))
    }
}

impl FollowerPressureFeedback {
    /// Installs identity after bootstrap, before Raft transport starts.
    pub fn initialize_store(&self, store_id: u64) {
        assert_ne!(store_id, 0);
        let mut state = self.0.state.lock().unwrap();
        assert!(state.store_id == 0 || state.store_id == store_id);
        state.store_id = store_id;
    }

    /// Publishes a fresh O(1) memory read. Repeated network sends retain its
    /// age.
    pub fn record_local(&self, sample: StoreMemoryPressure, now: Instant) {
        for (kind, bytes) in [
            ("memtable", sample.memtable_bytes),
            ("soft_limit", sample.soft_limit_bytes),
            ("hard_limit", sample.hard_limit_bytes),
        ] {
            LOCAL_MEMORY
                .with_label_values(&[kind])
                .set(bytes.min(i64::MAX as u64) as i64);
        }
        let mut state = self.0.state.lock().unwrap();
        let epoch = state.local.as_ref().map_or(1, |local| {
            local.epoch.checked_add(1).expect("memory epoch exhausted")
        });
        state.local = Some(LocalObservation {
            epoch,
            observed_at: now,
            sample,
        });
    }

    /// Refreshes interest using the request Region's *current* replica Stores.
    /// Pending requests must call this too, so stopping grants cannot stop
    /// health refresh. No per-Region state or cross-Store quota is created
    /// here.
    pub fn observe_replica_stores(&self, stores: &[u64], now: Instant) {
        let mut state = self.0.state.lock().unwrap();
        state.prune(now);
        for store_id in stores.iter().copied() {
            if store_id == 0 || store_id == state.store_id {
                continue;
            }
            if let Some(request) = state.requests.get_mut(&store_id) {
                request.last_interest = now;
            } else if state.requests.len() < MAX_ACTIVE_STORES {
                state.requests.insert(
                    store_id,
                    RequestState {
                        last_interest: now,
                        sent: VecDeque::new(),
                        retired_boots: VecDeque::new(),
                        remote: None,
                    },
                );
            } else {
                FEEDBACK_EVENTS.with_label_values(&["interest_limit"]).inc();
            }
        }
    }

    /// Returns current observations without making an old producer epoch fresh.
    pub fn snapshot(&self, now: Instant) -> FollowerPressureSnapshot {
        let mut state = self.0.state.lock().unwrap();
        state.prune(now);
        let (epoch, age, sample) = state
            .local
            .as_ref()
            .map_or((0, Duration::MAX, None), |local| {
                let age = now.saturating_duration_since(local.observed_at);
                (
                    local.epoch,
                    age,
                    (age <= MAX_SAMPLE_AGE).then_some(local.sample),
                )
            });
        let remote: Vec<_> = state
            .requests
            .iter()
            .map(|(store_id, request)| {
                let mut report = RemoteMemoryPressure {
                    store_id: *store_id,
                    boot_generation: 0,
                    epoch: 0,
                    age: Duration::MAX,
                    sample: None,
                };
                if let Some(observation) = &request.remote {
                    report.boot_generation = observation.boot_generation;
                    report.epoch = observation.epoch;
                    report.age = observation
                        .age_at_receipt
                        .saturating_add(now.saturating_duration_since(observation.received_at));
                    report.sample = (report.age <= MAX_SAMPLE_AGE).then_some(observation.sample);
                }
                report
            })
            .collect();
        let fresh = remote
            .iter()
            .filter(|report| report.sample.is_some())
            .count();
        for (kind, count) in [
            ("interested", state.requests.len()),
            ("subscribed", state.subscribers.len()),
            ("fresh", fresh),
            ("unknown", remote.len() - fresh),
        ] {
            FEEDBACK_STORES.with_label_values(&[kind]).set(count as i64);
        }
        FollowerPressureSnapshot {
            local: LocalMemoryPressure {
                boot_generation: self.0.boot_generation,
                epoch,
                age,
                sample,
            },
            remote,
        }
    }

    /// Builds bounded Store-merged control messages on the sampler's timer.
    /// The caller only enqueues them; delivery never gates ACK, apply, or
    /// flush.
    pub fn messages_to_send(&self, now: Instant) -> Vec<RaftMessage> {
        let mut state = self.0.state.lock().unwrap();
        state.prune(now);
        if state.store_id == 0 {
            return Vec::new();
        }
        let store_id = state.store_id;
        let mut next_epoch = state.next_request_epoch;
        let mut messages = Vec::new();
        for (destination, request) in &mut state.requests {
            if request
                .sent
                .back()
                .is_some_and(|(_, sent)| now.saturating_duration_since(*sent) < REPORT_INTERVAL)
            {
                continue;
            }
            next_epoch = next_epoch
                .checked_add(1)
                .expect("subscription epoch exhausted");
            request.sent.push_back((next_epoch, now));
            while request.sent.len() > MAX_PENDING_REQUESTS {
                request.sent.pop_front();
            }
            if let Some((oldest_request, _)) = request.sent.front() {
                request
                    .retired_boots
                    .retain(|(_, through)| *through >= *oldest_request);
            }
            messages.push(make_message(
                store_id,
                *destination,
                Envelope::Subscribe {
                    subscriber_boot: self.0.boot_generation,
                    request_epoch: next_epoch,
                },
            ));
            FEEDBACK_EVENTS.with_label_values(&["subscribe_sent"]).inc();
        }
        state.next_request_epoch = next_epoch;
        let local = state.local.clone();
        if let Some(local) = local {
            for (destination, subscription) in &mut state.subscribers {
                if subscription
                    .last_report
                    .is_some_and(|last| now.saturating_duration_since(last) < REPORT_INTERVAL)
                {
                    continue;
                }
                subscription.last_report = Some(now);
                messages.push(make_message(
                    store_id,
                    *destination,
                    Envelope::Report {
                        subscriber_boot: subscription.subscriber_boot,
                        request_epoch: subscription.request_epoch,
                        producer_boot: self.0.boot_generation,
                        producer_epoch: local.epoch,
                        sample_age: now.saturating_duration_since(local.observed_at),
                        sample: local.sample,
                    },
                ));
                FEEDBACK_EVENTS.with_label_values(&["report_sent"]).inc();
            }
        }
        messages
    }

    /// Consumes only the versioned outer-transport envelope. Ordinary Raft
    /// messages (including heartbeat/read-index contexts) are untouched. An
    /// invalid matching envelope is dropped rather than entering the Raft FSM.
    pub fn handle_message(&self, message: &RaftMessage, now: Instant) -> bool {
        if message.get_region_id() != 0 || !message.get_extra_ctx().starts_with(ENVELOPE_PREFIX) {
            return false;
        }
        let mut state = self.0.state.lock().unwrap();
        let source = message.get_from_peer().get_store_id();
        if source == 0
            || source == state.store_id
            || message.get_to_peer().get_store_id() != state.store_id
            || message.has_message()
            || message.has_extra_msg()
        {
            FEEDBACK_EVENTS
                .with_label_values(&["invalid_envelope"])
                .inc();
            return true;
        }
        state.prune(now);
        match Envelope::decode(message.get_extra_ctx()) {
            Some(Envelope::Subscribe {
                subscriber_boot,
                request_epoch,
            }) => {
                if let Some(subscription) = state.subscribers.get_mut(&source) {
                    if subscription.subscriber_boot == subscriber_boot
                        && request_epoch <= subscription.request_epoch
                    {
                        return true;
                    }
                    subscription.subscriber_boot = subscriber_boot;
                    subscription.request_epoch = request_epoch;
                    subscription.last_request = now;
                } else if state.subscribers.len() < MAX_ACTIVE_STORES {
                    state.subscribers.insert(
                        source,
                        Subscription {
                            subscriber_boot,
                            request_epoch,
                            last_request: now,
                            last_report: None,
                        },
                    );
                } else {
                    FEEDBACK_EVENTS
                        .with_label_values(&["subscriber_limit"])
                        .inc();
                }
                FEEDBACK_EVENTS
                    .with_label_values(&["subscribe_received"])
                    .inc();
            }
            Some(Envelope::Report {
                subscriber_boot,
                request_epoch,
                producer_boot,
                producer_epoch,
                sample_age,
                sample,
            }) => {
                if subscriber_boot != self.0.boot_generation {
                    FEEDBACK_EVENTS
                        .with_label_values(&["old_subscriber_boot"])
                        .inc();
                    return true;
                }
                let Some(request) = state.requests.get_mut(&source) else {
                    FEEDBACK_EVENTS
                        .with_label_values(&["unsolicited_report"])
                        .inc();
                    return true;
                };
                let Some(sent_at) = request
                    .sent
                    .iter()
                    .find(|(epoch, _)| *epoch == request_epoch)
                    .map(|(_, at)| *at)
                else {
                    FEEDBACK_EVENTS
                        .with_label_values(&["expired_request"])
                        .inc();
                    return true;
                };
                if request
                    .retired_boots
                    .iter()
                    .any(|(boot, _)| *boot == producer_boot)
                {
                    FEEDBACK_EVENTS
                        .with_label_values(&["retired_producer_boot"])
                        .inc();
                    return true;
                }
                if let Some(previous) = &request.remote {
                    if request_epoch < previous.request_epoch
                        || (producer_boot == previous.boot_generation
                            && producer_epoch <= previous.epoch)
                        || (producer_boot != previous.boot_generation
                            && request_epoch <= previous.request_epoch)
                    {
                        FEEDBACK_EVENTS
                            .with_label_values(&["old_producer_epoch"])
                            .inc();
                        return true;
                    }
                    if producer_boot != previous.boot_generation {
                        request
                            .retired_boots
                            .push_back((previous.boot_generation, request.sent.back().unwrap().0));
                    }
                }
                // The entire request round trip is a conservative bound on
                // transport delay; no synchronized clocks are required.
                request.remote = Some(RemoteObservation {
                    boot_generation: producer_boot,
                    epoch: producer_epoch,
                    request_epoch,
                    received_at: now,
                    age_at_receipt: sample_age
                        .saturating_add(now.saturating_duration_since(sent_at)),
                    sample,
                });
                FEEDBACK_EVENTS
                    .with_label_values(&["report_accepted"])
                    .inc();
            }
            None => FEEDBACK_EVENTS
                .with_label_values(&["invalid_envelope"])
                .inc(),
        }
        true
    }
}

impl FeedbackState {
    fn prune(&mut self, now: Instant) {
        if self
            .last_prune
            .is_some_and(|last| now.saturating_duration_since(last) < Duration::from_secs(1))
        {
            return;
        }
        self.last_prune = Some(now);
        self.requests.retain(|_, request| {
            now.saturating_duration_since(request.last_interest) <= ACTIVE_STORE_TTL
        });
        self.subscribers.retain(|_, subscription| {
            now.saturating_duration_since(subscription.last_request) <= ACTIVE_STORE_TTL
        });
    }
}

#[derive(Debug)]
enum Envelope {
    Subscribe {
        subscriber_boot: u64,
        request_epoch: u64,
    },
    Report {
        subscriber_boot: u64,
        request_epoch: u64,
        producer_boot: u64,
        producer_epoch: u64,
        sample_age: Duration,
        sample: StoreMemoryPressure,
    },
}

impl Envelope {
    fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(ENVELOPE_PREFIX.len() + 80);
        bytes.extend_from_slice(ENVELOPE_PREFIX);
        let mut push = |value: u64| bytes.extend_from_slice(&value.to_le_bytes());
        match self {
            Self::Subscribe {
                subscriber_boot,
                request_epoch,
            } => {
                push(0);
                push(*subscriber_boot);
                push(*request_epoch);
            }
            Self::Report {
                subscriber_boot,
                request_epoch,
                producer_boot,
                producer_epoch,
                sample_age,
                sample,
            } => {
                push(1);
                push(*subscriber_boot);
                push(*request_epoch);
                push(*producer_boot);
                push(*producer_epoch);
                push(sample_age.as_millis().min(u64::MAX as u128) as u64);
                push(sample.memtable_bytes);
                push(sample.soft_limit_bytes);
                push(sample.hard_limit_bytes);
                push(u64::from(sample.process_memory_pressure));
            }
        }
        bytes
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        let payload = bytes.strip_prefix(ENVELOPE_PREFIX)?;
        let mut values = payload.chunks_exact(8);
        if !values.remainder().is_empty() {
            return None;
        }
        let mut next = || {
            let mut bytes = [0; 8];
            bytes.copy_from_slice(values.next()?);
            Some(u64::from_le_bytes(bytes))
        };
        let kind = next()?;
        let subscriber_boot = next()?;
        let request_epoch = next()?;
        if subscriber_boot == 0 || request_epoch == 0 {
            return None;
        }
        let envelope = match kind {
            0 => Self::Subscribe {
                subscriber_boot,
                request_epoch,
            },
            1 => {
                let producer_boot = next()?;
                let producer_epoch = next()?;
                if producer_boot == 0 || producer_epoch == 0 {
                    return None;
                }
                let sample_age = Duration::from_millis(next()?);
                let memtable_bytes = next()?;
                let soft_limit_bytes = next()?;
                let hard_limit_bytes = next()?;
                let process_memory_pressure = match next()? {
                    0 => false,
                    1 => true,
                    _ => return None,
                };
                Self::Report {
                    subscriber_boot,
                    request_epoch,
                    producer_boot,
                    producer_epoch,
                    sample_age,
                    sample: StoreMemoryPressure {
                        memtable_bytes,
                        soft_limit_bytes,
                        hard_limit_bytes,
                        process_memory_pressure,
                    },
                }
            }
            _ => return None,
        };
        next().is_none().then_some(envelope)
    }
}

fn make_message(source: u64, destination: u64, envelope: Envelope) -> RaftMessage {
    let mut message = RaftMessage::default();
    message.mut_from_peer().set_store_id(source);
    message.mut_to_peer().set_store_id(destination);
    message.set_extra_ctx(envelope.encode());
    message
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pressure(bytes: u64) -> StoreMemoryPressure {
        StoreMemoryPressure {
            memtable_bytes: bytes,
            soft_limit_bytes: 100,
            hard_limit_bytes: 140,
            process_memory_pressure: false,
        }
    }

    fn exchange(
        leader: &FollowerPressureFeedback,
        follower: &FollowerPressureFeedback,
        now: Instant,
    ) -> RaftMessage {
        let subscriptions = leader.messages_to_send(now);
        assert_eq!(subscriptions.len(), 1);
        assert!(follower.handle_message(&subscriptions[0], now));
        let reports = follower.messages_to_send(now);
        assert_eq!(reports.len(), 1);
        assert!(leader.handle_message(&reports[0], now));
        reports[0].clone()
    }

    #[test]
    fn test_retransmit_does_not_refresh_producer_age() {
        let leader = FollowerPressureFeedback::default();
        let follower = FollowerPressureFeedback::default();
        leader.initialize_store(1);
        follower.initialize_store(2);
        let now = Instant::now();
        leader.observe_replica_stores(&[1, 2], now);
        follower.record_local(pressure(110), now);
        exchange(&leader, &follower, now);
        let later = now + MAX_SAMPLE_AGE + REPORT_INTERVAL;
        leader.observe_replica_stores(&[2], later);
        exchange(&leader, &follower, later);
        let snapshot = leader.snapshot(later);
        assert_eq!(snapshot.remote[0].epoch, 1);
        assert_eq!(snapshot.remote[0].age, MAX_SAMPLE_AGE + REPORT_INTERVAL);
        assert!(snapshot.remote[0].sample.is_none());
    }

    #[test]
    fn test_restart_rejects_old_reports_and_accepts_fresh_epoch() {
        let leader = FollowerPressureFeedback::default();
        let follower = FollowerPressureFeedback::default();
        leader.initialize_store(1);
        follower.initialize_store(2);
        let now = Instant::now();
        leader.observe_replica_stores(&[2], now);
        follower.record_local(pressure(110), now);
        let old_report = exchange(&leader, &follower, now);

        let restarted = FollowerPressureFeedback::default();
        restarted.initialize_store(2);
        let later = now + REPORT_INTERVAL;
        restarted.record_local(pressure(60), later);
        exchange(&leader, &restarted, later);
        assert!(leader.handle_message(&old_report, later));
        let snapshot = leader.snapshot(later);
        assert_eq!(snapshot.remote[0].sample, Some(pressure(60)));
        assert_eq!(snapshot.remote[0].epoch, 1);
    }

    #[test]
    fn test_subscriptions_refresh_without_new_foreground_grants() {
        let leader = FollowerPressureFeedback::default();
        let follower = FollowerPressureFeedback::default();
        leader.initialize_store(1);
        follower.initialize_store(2);
        let now = Instant::now();
        leader.observe_replica_stores(&[2], now);
        follower.record_local(pressure(120), now);
        exchange(&leader, &follower, now);
        let later = now + REPORT_INTERVAL;
        follower.record_local(pressure(50), later);
        exchange(&leader, &follower, later);
        assert_eq!(leader.snapshot(later).remote[0].sample, Some(pressure(50)));
    }

    #[test]
    fn test_unrelated_and_malformed_messages_do_not_reach_raft() {
        let feedback = FollowerPressureFeedback::default();
        feedback.initialize_store(1);
        let now = Instant::now();
        let mut message = make_message(
            2,
            1,
            Envelope::Subscribe {
                subscriber_boot: 3,
                request_epoch: 1,
            },
        );
        message.set_region_id(42);
        assert!(!feedback.handle_message(&message, now));
        message.set_region_id(0);
        message.mut_extra_ctx().push(0);
        assert!(feedback.handle_message(&message, now));
        assert!(feedback.messages_to_send(now).is_empty());
    }

    #[test]
    fn test_old_destinations_expire_and_unobserved_store_stays_unknown() {
        let feedback = FollowerPressureFeedback::default();
        feedback.initialize_store(1);
        let now = Instant::now();
        feedback.observe_replica_stores(&[1, 2, 2, 0], now);
        let snapshot = feedback.snapshot(now);
        assert_eq!(snapshot.remote.len(), 1);
        assert_eq!(snapshot.remote[0].store_id, 2);
        assert!(snapshot.remote[0].sample.is_none());
        assert!(
            feedback
                .snapshot(now + ACTIVE_STORE_TTL + Duration::from_millis(1))
                .remote
                .is_empty()
        );
    }

    #[test]
    fn test_multiple_leaders_receive_one_report_per_store_subscription() {
        let first = FollowerPressureFeedback::default();
        let second = FollowerPressureFeedback::default();
        let follower = FollowerPressureFeedback::default();
        first.initialize_store(1);
        second.initialize_store(3);
        follower.initialize_store(2);
        let now = Instant::now();
        for leader in [&first, &second] {
            // Many pending Regions sharing the destination use one interest.
            leader.observe_replica_stores(&[2, 2, 2], now);
            leader.observe_replica_stores(&[2], now);
            let subscriptions = leader.messages_to_send(now);
            assert_eq!(subscriptions.len(), 1);
            assert!(follower.handle_message(&subscriptions[0], now));
        }
        follower.record_local(pressure(120), now);
        let reports = follower.messages_to_send(now);
        assert_eq!(reports.len(), 2);
        for report in reports {
            let leader = if report.get_to_peer().get_store_id() == 1 {
                &first
            } else {
                &second
            };
            assert!(leader.handle_message(&report, now));
            assert_eq!(leader.snapshot(now).remote[0].sample, Some(pressure(120)));
        }
    }

    #[test]
    fn test_delayed_previous_boot_cannot_replace_restart_observation() {
        let leader = FollowerPressureFeedback::default();
        let follower = FollowerPressureFeedback::default();
        leader.initialize_store(1);
        follower.initialize_store(2);
        let now = Instant::now();
        leader.observe_replica_stores(&[2], now);
        follower.record_local(pressure(120), now);
        exchange(&leader, &follower, now);

        let later = now + REPORT_INTERVAL;
        let subscription = leader.messages_to_send(later).pop().unwrap();
        follower.handle_message(&subscription, later);
        follower.record_local(pressure(130), later);
        let delayed_old_report = follower.messages_to_send(later).pop().unwrap();

        let restarted = FollowerPressureFeedback::default();
        restarted.initialize_store(2);
        restarted.record_local(pressure(50), later);
        restarted.handle_message(&subscription, later);
        let fresh_report = restarted.messages_to_send(later).pop().unwrap();
        leader.handle_message(&fresh_report, later);
        leader.handle_message(&delayed_old_report, later);
        assert_eq!(leader.snapshot(later).remote[0].sample, Some(pressure(50)));
    }

    #[test]
    fn test_out_of_order_producer_epochs_do_not_replace_newer_sample() {
        let leader = FollowerPressureFeedback::default();
        let follower = FollowerPressureFeedback::default();
        leader.initialize_store(1);
        follower.initialize_store(2);
        let now = Instant::now();
        leader.observe_replica_stores(&[2], now);
        follower.record_local(pressure(120), now);
        let old_report = exchange(&leader, &follower, now);
        let later = now + REPORT_INTERVAL;
        follower.record_local(pressure(60), later);
        exchange(&leader, &follower, later);
        leader.handle_message(&old_report, later);
        let snapshot = leader.snapshot(later);
        assert_eq!(snapshot.remote[0].sample, Some(pressure(60)));
        assert_eq!(snapshot.remote[0].epoch, 2);
    }

    #[test]
    fn test_restart_with_slow_round_trip_does_not_require_latest_subscription() {
        let leader = FollowerPressureFeedback::default();
        let old_follower = FollowerPressureFeedback::default();
        leader.initialize_store(1);
        old_follower.initialize_store(2);
        let now = Instant::now();
        leader.observe_replica_stores(&[2], now);
        old_follower.record_local(pressure(120), now);
        exchange(&leader, &old_follower, now);

        let second = leader
            .messages_to_send(now + REPORT_INTERVAL)
            .pop()
            .unwrap();
        let third = leader
            .messages_to_send(now + REPORT_INTERVAL * 2)
            .pop()
            .unwrap();
        old_follower.handle_message(&third, now + REPORT_INTERVAL * 2);
        old_follower.record_local(pressure(130), now + REPORT_INTERVAL * 2);
        let delayed_old = old_follower
            .messages_to_send(now + REPORT_INTERVAL * 2)
            .pop()
            .unwrap();

        let restarted = FollowerPressureFeedback::default();
        restarted.initialize_store(2);
        restarted.record_local(pressure(50), now + REPORT_INTERVAL * 2);
        restarted.handle_message(&second, now + REPORT_INTERVAL * 2);
        let report = restarted
            .messages_to_send(now + REPORT_INTERVAL * 2)
            .pop()
            .unwrap();
        let received = now + REPORT_INTERVAL * 3;
        assert_eq!(leader.messages_to_send(received).len(), 1);
        leader.handle_message(&report, received);
        assert_eq!(
            leader.snapshot(received).remote[0].sample,
            Some(pressure(50))
        );
        // This old boot saw a newer challenge than the accepted new boot.
        leader.handle_message(&delayed_old, received);
        assert_eq!(
            leader.snapshot(received).remote[0].sample,
            Some(pressure(50))
        );
    }

    #[test]
    fn test_retired_boot_memory_is_bounded_by_pending_subscription_window() {
        let leader = FollowerPressureFeedback::default();
        leader.initialize_store(1);
        let now = Instant::now();
        leader.observe_replica_stores(&[2], now);
        for incarnation in 0..40 {
            let at = now + REPORT_INTERVAL * incarnation;
            let follower = FollowerPressureFeedback::default();
            follower.initialize_store(2);
            follower.record_local(pressure(50), at);
            exchange(&leader, &follower, at);
            let state = leader.0.state.lock().unwrap();
            let request = &state.requests[&2];
            assert!(request.retired_boots.len() <= MAX_PENDING_REQUESTS);
            assert!(request.sent.len() <= MAX_PENDING_REQUESTS);
        }
    }
}
