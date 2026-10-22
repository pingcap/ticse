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
    static ref APPLY_SUBMIT_DURATION: HistogramVec = register_histogram_vec!(
        "rfstore_peer_worker_apply_submit_duration_seconds",
        "Opt-in apply submission wall time classified by OS context switches during the synchronous scope; voluntary includes blocking or yielding",
        &["worker", "kind", "switch_class"],
        exponential_buckets(0.000005, 2.0, 21).unwrap()
    ).unwrap();
}

#[derive(Clone)]
struct ScopeMetrics {
    time: [Histogram; 3],
    switches: Option<[Histogram; 4]>,
}

type MetricCache = HashMap<(&'static str, &'static str), ScopeMetrics>;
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
    metrics: ScopeMetrics,
    switches: Option<ContextSwitches>,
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
                    WORKER.with(|worker| ScopeMetrics {
                        time: ["wall", "cpu", "gap"].map(|clock| {
                            WORK_DURATION.with_label_values(&[worker.get(), stage, kind, clock])
                        }),
                        switches: (stage == "apply_submit").then(|| {
                            ["none", "voluntary", "involuntary", "mixed"].map(|class| {
                                APPLY_SUBMIT_DURATION.with_label_values(&[
                                    worker.get(),
                                    kind,
                                    class,
                                ])
                            })
                        }),
                    })
                })
                .clone()
        });
        let switches = if metrics.switches.is_some() {
            ContextSwitches::capture()
        } else {
            None
        };
        Some(Self {
            switches,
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
        let switches = self
            .switches
            .and_then(|before| ContextSwitches::capture().map(|after| before.classify(after)));
        Self::observe(&self.metrics.time, wall, cpu);
        if let (Some(metrics), Some(class)) = (&self.metrics.switches, switches) {
            metrics[class].observe(wall.as_secs_f64());
        }
    }
}

/// These counters are read only for the three apply-submit diagnostic scopes.
/// A voluntary switch can be blocking or yielding; it is not a mutex trace.
#[derive(Clone, Copy)]
struct ContextSwitches {
    voluntary: libc::c_long,
    involuntary: libc::c_long,
}

impl ContextSwitches {
    #[cfg(target_os = "linux")]
    fn capture() -> Option<Self> {
        let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
        // SAFETY: RUSAGE_THREAD writes the complete rusage on success. It observes
        // only the calling thread and neither changes scheduling nor waits for a task.
        if unsafe { libc::getrusage(libc::RUSAGE_THREAD, usage.as_mut_ptr()) } != 0 {
            return None;
        }
        // SAFETY: the successful call above initialized the output.
        let usage = unsafe { usage.assume_init() };
        Some(Self {
            voluntary: usage.ru_nvcsw,
            involuntary: usage.ru_nivcsw,
        })
    }

    #[cfg(not(target_os = "linux"))]
    fn capture() -> Option<Self> {
        None
    }

    fn classify(self, after: Self) -> usize {
        match (
            after.voluntary > self.voluntary,
            after.involuntary > self.involuntary,
        ) {
            (false, false) => 0,
            (true, false) => 1,
            (false, true) => 2,
            (true, true) => 3,
        }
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

    #[cfg(target_os = "linux")]
    #[test]
    fn test_thread_switch_counters_are_available_and_monotonic() {
        let before = ContextSwitches::capture().unwrap();
        let after = ContextSwitches::capture().unwrap();
        assert!(after.voluntary >= before.voluntary);
        assert!(after.involuntary >= before.involuntary);
    }

    #[test]
    fn test_scope_switch_class_distinguishes_blocking_and_preemption() {
        let before = ContextSwitches {
            voluntary: 10,
            involuntary: 20,
        };
        assert_eq!(before.classify(before), 0);
        assert_eq!(
            before.classify(ContextSwitches {
                voluntary: 11,
                ..before
            }),
            1
        );
        assert_eq!(
            before.classify(ContextSwitches {
                involuntary: 21,
                ..before
            }),
            2
        );
        assert_eq!(
            before.classify(ContextSwitches {
                voluntary: 11,
                involuntary: 21
            }),
            3
        );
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
