// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Opt-in diagnostics for work that prevents the shared peer channel being
//! drained. These observations never participate in admission or worker
//! scheduling.

use std::{
    cell::{Cell, RefCell},
    collections::HashMap,
    time::{Duration, Instant},
};

use cpu_time::ThreadTime;
use lazy_static::lazy_static;
use prometheus::{Histogram, HistogramVec, exponential_buckets, register_histogram_vec};

lazy_static! {
    static ref WORK_DURATION: HistogramVec = register_histogram_vec!(
        "rfstore_peer_worker_work_duration_seconds",
        "Opt-in peer worker wall/CPU time and their nonnegative gap; scopes can be nested; gap includes blocking and descheduling",
        &["worker", "stage", "kind", "clock"],
        exponential_buckets(0.000005, 2.0, 21).unwrap()
    ).unwrap();
}

type MetricCache = HashMap<(&'static str, &'static str), [Histogram; 3]>;
thread_local! {
    static WORKER: Cell<&'static str> = const { Cell::new("main") };
    static METRICS: RefCell<MetricCache> = RefCell::default();
}

/// Called once on auxiliary worker startup, before creating any cached handles.
pub(super) fn mark_aux_worker() {
    WORKER.with(|worker| worker.set("aux"));
}

/// Classify engine completion work without adding Region or file labels.
pub(super) fn change_set_kind(cs: &kvenginepb::ChangeSet) -> &'static str {
    if cs.has_flush() {
        "flush"
    } else if cs.has_compaction() {
        "compaction"
    } else {
        "other"
    }
}

/// Measures one synchronous scope on its originating OS thread. Clock sampling
/// and series creation are skipped unless IO diagnostic keyspaces are
/// configured. The gap is not OS runnable wait: locks and blocking calls also
/// contribute.
pub(super) struct WorkTimer {
    wall: Instant,
    cpu: ThreadTime,
    metrics: [Histogram; 3],
}

impl WorkTimer {
    pub(super) fn start(enabled: bool, stage: &'static str, kind: &'static str) -> Option<Self> {
        if !enabled {
            return None;
        }
        let metrics = METRICS.with(|cache| {
            cache
                .borrow_mut()
                .entry((stage, kind))
                .or_insert_with(|| {
                    WORKER.with(|worker| {
                        ["wall", "cpu", "gap"].map(|clock| {
                            WORK_DURATION.with_label_values(&[worker.get(), stage, kind, clock])
                        })
                    })
                })
                .clone()
        });
        Some(Self {
            cpu: ThreadTime::now(),
            wall: Instant::now(),
            metrics,
        })
    }

    fn observe(metrics: &[Histogram; 3], wall: Duration, cpu: Duration) {
        for (metric, duration) in metrics.iter().zip([wall, cpu, wall.saturating_sub(cpu)]) {
            metric.observe(duration.as_secs_f64());
        }
    }
}

impl Drop for WorkTimer {
    fn drop(&mut self) {
        let wall = self.wall.elapsed();
        let cpu = self.cpu.elapsed();
        Self::observe(&self.metrics, wall, cpu);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_disabled_work_timer_creates_no_metric_series() {
        let before = METRICS.with(|cache| cache.borrow().len());
        assert!(WorkTimer::start(false, "disabled_test", "none").is_none());
        assert_eq!(METRICS.with(|cache| cache.borrow().len()), before);
    }

    #[test]
    fn test_work_timer_counts_scopes_and_clamps_clock_gap() {
        let metrics = ["wall", "cpu", "gap"]
            .map(|clock| WORK_DURATION.with_label_values(&["main", "timer_test", "none", clock]));
        WorkTimer::observe(&metrics, Duration::from_millis(3), Duration::from_millis(1));
        WorkTimer::observe(&metrics, Duration::from_millis(1), Duration::from_millis(2));
        for metric in &metrics {
            assert_eq!(metric.get_sample_count(), 2);
        }
        assert_eq!(metrics[0].get_sample_sum(), 0.004);
        assert_eq!(metrics[1].get_sample_sum(), 0.003);
        assert_eq!(metrics[2].get_sample_sum(), 0.002);
    }

    #[test]
    fn test_change_set_work_kind_distinguishes_completions() {
        let mut cs = kvenginepb::ChangeSet::default();
        assert_eq!(change_set_kind(&cs), "other");
        cs.mut_flush();
        assert_eq!(change_set_kind(&cs), "flush");
        cs.clear_flush();
        cs.mut_compaction();
        assert_eq!(change_set_kind(&cs), "compaction");
    }
}
