// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Bounded, process-local Raft IO observations. Physical persistence is counted
//! once per call, independently of opt-in request diagnostics.

use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

const SLICE: Duration = Duration::from_millis(100);
const SLICES: usize = 11;
const BINS: usize = 64;

/// Fixed logarithmic histogram. Quantiles are conservative bucket upper bounds
/// (25% resolution); the final bucket retains its actual maximum.
#[derive(Clone, Copy, Debug)]
pub struct IoHistogram {
    bins: [u64; BINS],
    pub count: u64,
    pub max: f64,
}

impl Default for IoHistogram {
    fn default() -> Self {
        Self {
            bins: [0; BINS],
            count: 0,
            max: 0.0,
        }
    }
}

impl IoHistogram {
    fn observe(&mut self, value: f64) {
        let index = if value <= 1.0 {
            0
        } else {
            (value.log(1.25).ceil() as usize).min(BINS - 1)
        };
        self.bins[index] += 1;
        self.count += 1;
        self.max = self.max.max(value);
    }

    fn merge(&mut self, other: Self) {
        for (a, b) in self.bins.iter_mut().zip(other.bins) {
            *a += b;
        }
        self.count += other.count;
        self.max = self.max.max(other.max);
    }

    /// Returns a bucket upper bound; an empty distribution is unavailable.
    pub fn quantile(&self, fraction: f64) -> Option<f64> {
        if self.count == 0 {
            return None;
        }
        let rank = (self.count as f64 * fraction).ceil().max(1.0) as u64;
        let mut count = 0;
        for (index, &n) in self.bins.iter().enumerate() {
            count += n;
            if count >= rank {
                return Some(1.25_f64.powi(index as i32).min(self.max));
            }
        }
        Some(self.max)
    }

    /// Returns the lower boundary of the quantile's bucket. A pressure decision
    /// must use this bound: the upper bound can exceed a threshold even when
    /// every observation in that bucket is below it. The first bucket has a
    /// zero lower bound; the last bucket remains conservative after overflow.
    pub fn quantile_lower_bound(&self, fraction: f64) -> Option<f64> {
        if self.count == 0 {
            return None;
        }
        let rank = (self.count as f64 * fraction).ceil().max(1.0) as u64;
        let mut count = 0;
        for (index, &n) in self.bins.iter().enumerate() {
            count += n;
            if count >= rank {
                return Some(if index == 0 {
                    0.0
                } else {
                    1.25_f64.powi(index as i32 - 1)
                });
            }
        }
        None
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct Slice {
    epoch: u64,
    persist: IoHistogram,
    bytes: IoHistogram,
    channel: IoHistogram,
    pending: IoHistogram,
    classes: [IoHistogram; 4],
}

/// One trailing second of completed 100 ms slices plus live outstanding work.
/// Latency histograms use microseconds, size histograms use encoded bytes.
#[derive(Clone, Copy, Debug)]
pub struct RaftIoSample {
    pub generation: u64,
    pub observed_at: Instant,
    pub elapsed: Duration,
    pub persist: IoHistogram,
    pub bytes: IoHistogram,
    pub channel: IoHistogram,
    pub pending: IoHistogram,
    pub size_classes: [IoHistogram; 4],
    pub queued_units: usize,
    pub queued_bytes: usize,
    pub oldest_age: Duration,
    pub active_persist_age: Duration,
    /// All envelopes up to this sequence have finished. An action can wait for
    /// its old-work watermark without requiring a continuously busy queue to
    /// empty.
    pub completed_through: u64,
    pub submitted_through: u64,
}

#[derive(Debug)]
struct State {
    start: Instant,
    observed_at: Instant,
    slices: [Slice; SLICES],
    next_id: u64,
    outstanding: BTreeMap<u64, Instant>,
    queued_units: usize,
    queued_bytes: usize,
    active_persist: Option<Instant>,
    batching_pause: Option<(Instant, Instant)>,
}

impl Default for State {
    fn default() -> Self {
        let now = Instant::now();
        Self {
            start: now,
            observed_at: now,
            slices: [Slice::default(); SLICES],
            next_id: 0,
            outstanding: BTreeMap::new(),
            queued_units: 0,
            queued_bytes: 0,
            active_persist: None,
            batching_pause: None,
        }
    }
}

impl State {
    fn epoch(&self, now: Instant) -> u64 {
        (now.saturating_duration_since(self.start).as_nanos() / SLICE.as_nanos()) as u64 + 1
    }

    fn slice(&mut self, now: Instant) -> &mut Slice {
        self.observed_at = self.observed_at.max(now);
        let epoch = self.epoch(now);
        let slice = &mut self.slices[epoch as usize % SLICES];
        if slice.epoch != epoch {
            *slice = Slice {
                epoch,
                ..Slice::default()
            };
        }
        slice
    }

    fn pressure_age(&self, from: Instant, to: Instant) -> Duration {
        let overlap = self.batching_pause.map_or(Duration::ZERO, |(start, end)| {
            to.min(end).saturating_duration_since(from.max(start))
        });
        to.saturating_duration_since(from).saturating_sub(overlap)
    }

    fn snapshot(&self, now: Instant) -> RaftIoSample {
        let epoch = self.epoch(now);
        let mut merged = Slice::default();
        for slice in &self.slices {
            if slice.epoch != 0 && slice.epoch < epoch && epoch - slice.epoch <= 10 {
                merged.persist.merge(slice.persist);
                merged.bytes.merge(slice.bytes);
                merged.channel.merge(slice.channel);
                merged.pending.merge(slice.pending);
                for (a, b) in merged.classes.iter_mut().zip(slice.classes) {
                    a.merge(b);
                }
            }
        }
        let oldest = self.outstanding.first_key_value();
        RaftIoSample {
            generation: epoch - 1,
            observed_at: self.observed_at,
            elapsed: now.saturating_duration_since(self.start),
            persist: merged.persist,
            bytes: merged.bytes,
            channel: merged.channel,
            pending: merged.pending,
            size_classes: merged.classes,
            queued_units: self.queued_units,
            queued_bytes: self.queued_bytes,
            oldest_age: oldest.map_or(Duration::ZERO, |(_, start)| self.pressure_age(*start, now)),
            active_persist_age: self
                .active_persist
                .map_or(Duration::ZERO, |start| now.saturating_duration_since(start)),
            completed_through: oldest.map_or(self.next_id, |(id, _)| id - 1),
            submitted_through: self.next_id,
        }
    }
}

/// One observer per Store. Producers register before channel send; the IO
/// worker records reception, selection and physical persistence. Read-only
/// snapshots never refresh producer timestamps or consume another sampler's
/// data.
#[derive(Clone, Debug, Default)]
pub struct RaftIoFeedback(Arc<Mutex<State>>);

/// Shared lifetime of an envelope, retained until its last selected unit ends.
#[derive(Clone, Debug)]
pub struct RaftIoTicket(Arc<Ticket>);

#[derive(Debug)]
struct Ticket {
    source: RaftIoFeedback,
    id: u64,
    start: Instant,
    received: AtomicBool,
}

impl RaftIoFeedback {
    /// Register an entire channel envelope once, after preparation and before
    /// send.
    pub fn start(&self, units: usize, bytes: usize) -> RaftIoTicket {
        let mut state = self.0.lock().unwrap();
        let now = Instant::now();
        state.next_id = state
            .next_id
            .checked_add(1)
            .expect("Raft IO sequence exhausted");
        let id = state.next_id;
        state.outstanding.insert(id, now);
        state.queued_units += units;
        state.queued_bytes += bytes;
        state.observed_at = now;
        RaftIoTicket(Arc::new(Ticket {
            source: self.clone(),
            id,
            start: now,
            received: AtomicBool::new(false),
        }))
    }

    /// Record one unit's selection. Pending includes only receive-to-selection;
    /// channel is recorded once per envelope, regardless of its split unit
    /// count.
    pub fn select(&self, received_at: Instant, bytes: usize) {
        let mut state = self.0.lock().unwrap();
        let now = Instant::now();
        let age = state.pressure_age(received_at, now).as_secs_f64() * 1e6;
        state.slice(now).pending.observe(age);
        state.queued_units -= 1;
        state.queued_bytes -= bytes;
    }

    /// Announce the actual physical persist call, before entering the engine.
    pub fn begin_persist(&self) {
        self.0.lock().unwrap().active_persist = Some(Instant::now());
    }

    /// Record each physical call exactly once, using its encoded output size.
    pub fn finish_persist(&self, duration: Duration, bytes: usize) {
        let mut state = self.0.lock().unwrap();
        let slice = state.slice(Instant::now());
        let micros = duration.as_secs_f64() * 1e6;
        slice.persist.observe(micros);
        slice.bytes.observe(bytes as f64);
        let class = if bytes <= 64 * 1024 {
            0
        } else if bytes <= 256 * 1024 {
            1
        } else if bytes <= 1024 * 1024 {
            2
        } else {
            3
        };
        slice.classes[class].observe(micros);
        state.active_persist = None;
    }

    /// Discount only overlap with the consumer's most recent announced sleep.
    pub fn record_batching_pause(&self, duration: Duration) {
        let now = Instant::now();
        self.0.lock().unwrap().batching_pause = Some((now, now + duration));
    }

    /// Read completed-window histograms and live ages without changing
    /// freshness.
    pub fn sample(&self, now: Instant) -> RaftIoSample {
        self.0.lock().unwrap().snapshot(now)
    }
}

impl RaftIoTicket {
    /// Deduplicate channel reception across all units of this envelope.
    pub fn receive(&self, now: Instant) {
        if !self.0.received.swap(true, Ordering::Relaxed) {
            let mut state = self.0.source.0.lock().unwrap();
            let age = state.pressure_age(self.0.start, now).as_secs_f64() * 1e6;
            state.slice(now).channel.observe(age);
        }
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        let mut state = self.source.0.lock().unwrap();
        state.outstanding.remove(&self.id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_quantile_bounds_do_not_turn_bucket_rounding_into_pressure() {
        let mut histogram = IoHistogram::default();
        assert!(histogram.quantile_lower_bound(0.99).is_none());
        for _ in 0..200 {
            histogram.observe(950.0);
        }
        // A larger outlier makes the upper bound exceed 1 ms although the
        // actual P99 is 950 us. Pressure is unconfirmed; recovery stays strict.
        histogram.observe(2_000.0);
        assert!(histogram.quantile(0.99).unwrap() > 1_000.0);
        assert!(histogram.quantile_lower_bound(0.99).unwrap() < 1_000.0);

        let mut histogram = IoHistogram::default();
        for _ in 0..200 {
            histogram.observe(1_100.0);
        }
        // Capping the upper bound at the observed maximum must not change the
        // bucket's lower bound, which confirms pressure at this threshold.
        assert_eq!(histogram.quantile(0.99), Some(1_100.0));
        assert!(histogram.quantile_lower_bound(0.99).unwrap() > 1_000.0);
    }

    #[test]
    fn test_physical_windows_expire_and_do_not_refresh_source_time() {
        let mut state = State::default();
        let now = state.start;
        for _ in 0..200 {
            state.slice(now).persist.observe(300.0);
        }
        let sample = state.snapshot(now + SLICE);
        assert_eq!(sample.persist.count, 200);
        assert!(sample.persist.quantile(0.99).unwrap() >= 300.0);
        assert_eq!(sample.observed_at, now);
        assert_eq!(state.snapshot(now + SLICE * 11).persist.count, 0);
    }

    #[test]
    fn test_envelope_channel_is_deduplicated_and_split_work_retains_watermark() {
        let source = RaftIoFeedback::default();
        let ticket = source.start(2, 100);
        let other = ticket.clone();
        let at = Instant::now();
        ticket.receive(at);
        other.receive(at);
        source.select(at, 40);
        drop(ticket);
        let sample = source.sample(at + SLICE);
        assert_eq!(sample.channel.count, 1);
        assert_eq!(sample.queued_units, 1);
        assert_eq!(sample.queued_bytes, 60);
        assert_eq!(sample.completed_through, 0);
        source.select(at, 60);
        drop(other);
        assert_eq!(source.sample(at + SLICE).completed_through, 1);
    }

    #[test]
    fn test_live_age_keeps_stalls_visible_and_only_discounts_last_pause() {
        let mut state = State::default();
        let at = state.start;
        state.next_id = 2;
        state.outstanding.insert(1, at);
        state.outstanding.insert(2, at + SLICE);
        state.batching_pause = Some((at, at + Duration::from_millis(1)));
        let sample = state.snapshot(at + SLICE * 2);
        assert_eq!(sample.persist.count, 0);
        assert_eq!(sample.oldest_age, Duration::from_millis(199));
        state.outstanding.remove(&1);
        assert_eq!(state.snapshot(at + SLICE * 2).completed_through, 1);
    }
}
