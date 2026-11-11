// Copyright 2026 PingCAP, Inc.

//! Opt-in diagnostics for the PR #6763 read-pool experiment.
//! Set `TIKV_READPOOL_LATENCY_TRACE=1` before starting TiKV. Gate overlap is
//! overlap with observed Pending retry windows, not exclusive causal gate wait.

use std::{
    cell::RefCell,
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use lazy_static::lazy_static;
use prometheus::{Histogram, HistogramVec, IntCounter, IntCounterVec};

const HISTORY_LIMIT: usize = 8192;

lazy_static! {
    static ref ENABLED: bool = std::env::var("TIKV_READPOOL_LATENCY_TRACE")
        .is_ok_and(|value| value == "1");
    static ref DURATIONS: HistogramVec = prometheus::register_histogram_vec!(
        "tikv_readpool_trace_duration_seconds",
        "Diagnostic per-dispatch or per-poll durations; gate_retry_overlap is not exclusive gate wait",
        &["keyspace", "task_type", "stage"],
        vec![
            0.000001, 0.000004, 0.000016, 0.000064, 0.000125, 0.00025,
            0.0005, 0.001, 0.0015, 0.002, 0.003, 0.004, 0.006, 0.008,
            0.01, 0.02, 0.05, 0.1, 1.0,
        ]
    ).unwrap();
    static ref EVENTS: IntCounterVec = prometheus::register_int_counter_vec!(
        "tikv_readpool_trace_events_total",
        "Diagnostic checkpoint and gate-history events",
        &["keyspace", "task_type", "event"]
    ).unwrap();
    static ref GATE_HISTORY: Mutex<GateHistory> = Mutex::new(GateHistory::default());
}

/// Whether this process has opted into the diagnostic instrumentation.
#[inline]
pub fn enabled() -> bool {
    *ENABLED
}

#[derive(Default)]
struct GateHistory {
    intervals: VecDeque<(Instant, Instant)>,
    evicted_through: Option<Instant>,
}

/// Records an enforced global-gate Pending result and its retry deadline.
/// Overlapping workers' retry windows are merged rather than added together.
pub fn gate_pending(retry_at: Instant) {
    if !enabled() {
        return;
    }
    let mut history = GATE_HISTORY.lock().unwrap();
    let now = Instant::now();
    if retry_at <= now {
        return;
    }
    if let Some(last) = history.intervals.back_mut() {
        if now <= last.1 {
            last.1 = last.1.max(retry_at);
            return;
        }
    }
    history.intervals.push_back((now, retry_at));
    if history.intervals.len() > HISTORY_LIMIT {
        history.evicted_through = history.intervals.pop_front().map(|interval| interval.1);
    }
}

fn gate_overlap(start: Instant, end: Instant) -> Option<Duration> {
    let history = GATE_HISTORY.lock().unwrap();
    if history.evicted_through.is_some_and(|oldest| start < oldest) {
        return None;
    }
    let mut overlap = Duration::ZERO;
    for &(left, right) in history.intervals.iter().rev() {
        if right <= start {
            break;
        }
        overlap += right.min(end).saturating_duration_since(left.max(start));
    }
    Some(overlap)
}

struct TraceMetrics {
    queue: Histogram,
    gate_overlap: Histogram,
    outside_gate: Histogram,
    cpu: Histogram,
    wall: Histogram,
    check_gap: Histogram,
    yield_overrun: Histogram,
    aggregation_total: Histogram,
    aggregation_max: Histogram,
    checks: IntCounter,
    yields: IntCounter,
    history_misses: IntCounter,
}

impl TraceMetrics {
    fn get(keyspace: u32, task_type: u8) -> Arc<Self> {
        METRICS.with(|cache| {
            cache
                .borrow_mut()
                .entry((keyspace, task_type))
                .or_insert_with(|| {
                    let keyspace = keyspace.to_string();
                    let task_type = task_type.to_string();
                    let duration =
                        |stage| DURATIONS.with_label_values(&[&keyspace, &task_type, stage]);
                    let event = |name| EVENTS.with_label_values(&[&keyspace, &task_type, name]);
                    Arc::new(Self {
                        queue: duration("queue_wait"),
                        gate_overlap: duration("gate_retry_overlap"),
                        outside_gate: duration("queue_outside_gate_retry"),
                        cpu: duration("poll_cpu"),
                        wall: duration("poll_wall"),
                        check_gap: duration("max_checkpoint_gap"),
                        yield_overrun: duration("yield_check_overrun"),
                        aggregation_total: duration("aggregation_total"),
                        aggregation_max: duration("aggregation_max_batch"),
                        checks: event("time_slice_check"),
                        yields: event("time_slice_exhausted"),
                        history_misses: event("gate_history_miss"),
                    })
                })
                .clone()
        })
    }
}

struct PollTrace {
    metrics: Arc<TraceMetrics>,
    started_at: Instant,
    queued_at: Option<Instant>,
    dispatched_at: Instant,
    last_check: Instant,
    max_gap: Duration,
    checks: u64,
    yields: u64,
    max_overrun: Duration,
    aggregation_total: Duration,
    aggregation_max: Duration,
}

thread_local! {
    static METRICS: RefCell<HashMap<(u32, u8), Arc<TraceMetrics>>> = RefCell::new(HashMap::new());
    static POLL: RefCell<Option<PollTrace>> = const { RefCell::new(None) };
}

/// Starts diagnostics for one synchronous Future::poll invocation. Only the
/// first poll in a dispatch supplies `queued_at`, avoiding duplicate waits.
pub fn begin_poll(
    keyspace: u32,
    task_type: u8,
    started_at: Instant,
    queued_at: Option<Instant>,
    dispatched_at: Instant,
) {
    POLL.with(|slot| {
        *slot.borrow_mut() = Some(PollTrace {
            metrics: TraceMetrics::get(keyspace, task_type),
            started_at,
            queued_at,
            dispatched_at,
            last_check: started_at,
            max_gap: Duration::ZERO,
            checks: 0,
            yields: 0,
            max_overrun: Duration::ZERO,
            aggregation_total: Duration::ZERO,
            aggregation_max: Duration::ZERO,
        });
    });
}

/// Records a cooperative time-slice check without changing its decision.
pub fn checkpoint(now: Instant, overrun: Option<Duration>) {
    if !enabled() {
        return;
    }
    POLL.with(|slot| {
        if let Some(trace) = slot.borrow_mut().as_mut() {
            trace.max_gap = trace
                .max_gap
                .max(now.saturating_duration_since(trace.last_check));
            trace.last_check = now;
            trace.checks += 1;
            if let Some(overrun) = overrun {
                trace.yields += 1;
                trace.max_overrun = trace.max_overrun.max(overrun);
            }
        }
    });
}

/// Adds one synchronous aggregation batch, which cannot cross a poll boundary.
pub fn aggregation_batch(duration: Duration) {
    POLL.with(|slot| {
        if let Some(trace) = slot.borrow_mut().as_mut() {
            trace.aggregation_total += duration;
            trace.aggregation_max = trace.aggregation_max.max(duration);
        }
    });
}

/// Publishes after the existing poll timers have stopped. Checkpoint gaps
/// include the final segment after the last check, including completing polls.
pub fn finish_poll(cpu: Duration, wall: Duration) {
    let trace = POLL.with(|slot| slot.borrow_mut().take());
    let Some(trace) = trace else { return };
    let metrics = &trace.metrics;
    metrics.cpu.observe(cpu.as_secs_f64());
    metrics.wall.observe(wall.as_secs_f64());
    let final_gap = (trace.started_at + wall).saturating_duration_since(trace.last_check);
    metrics
        .check_gap
        .observe(trace.max_gap.max(final_gap).as_secs_f64());
    metrics.checks.inc_by(trace.checks);
    metrics.yields.inc_by(trace.yields);
    if trace.yields > 0 {
        metrics
            .yield_overrun
            .observe(trace.max_overrun.as_secs_f64());
    }
    if !trace.aggregation_total.is_zero() {
        metrics
            .aggregation_total
            .observe(trace.aggregation_total.as_secs_f64());
        metrics
            .aggregation_max
            .observe(trace.aggregation_max.as_secs_f64());
    }
    if let Some(queued_at) = trace.queued_at {
        let wait = trace.dispatched_at.saturating_duration_since(queued_at);
        metrics.queue.observe(wait.as_secs_f64());
        match gate_overlap(queued_at, trace.dispatched_at) {
            Some(overlap) => {
                metrics.gate_overlap.observe(overlap.as_secs_f64());
                metrics
                    .outside_gate
                    .observe(wait.saturating_sub(overlap).as_secs_f64());
            }
            None => metrics.history_misses.inc(),
        }
    }
}
