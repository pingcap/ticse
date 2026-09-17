// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2026 PingCAP, Inc.

//! Per-task execution observations, independent of queue policy and RPC
//! lifetime.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use super::{KeyspaceInnerMetricsHandle, YatpDispatchContext};

/// Caches a task's metric handles and distinguishes submission from later
/// dispatches. Immediate repolls within one dispatch do not add queue samples.
pub struct KeyspaceTaskObserver {
    metrics: Arc<KeyspaceInnerMetricsHandle>,
    submitted_at: Option<Instant>,
    last_dispatch: Option<Instant>,
}

impl KeyspaceTaskObserver {
    /// Starts observation before submitting a task to the pool.
    pub fn new(metrics: Arc<KeyspaceInnerMetricsHandle>) -> Self {
        Self {
            metrics,
            submitted_at: Some(Instant::now()),
            last_dispatch: None,
        }
    }

    /// Records first-poll or enqueue-to-dispatch delay. Suspended time before
    /// enqueue is excluded from resume samples, including I/O and latch waits.
    pub fn on_poll_start(&mut self) {
        YatpDispatchContext::with_tls(|ctx| {
            self.record_dispatch(
                Instant::now(),
                ctx.map(YatpDispatchContext::dispatch_id),
                ctx.and_then(YatpDispatchContext::ready_to_dispatch_duration),
            );
        });
    }

    fn record_dispatch(&mut self, now: Instant, dispatch: Option<Instant>, wait: Option<Duration>) {
        if let Some(submitted_at) = self.submitted_at.take() {
            self.metrics
                .observe_schedule_wait(true, now.saturating_duration_since(submitted_at));
        } else if dispatch.is_some() && dispatch != self.last_dispatch {
            if let Some(wait) = wait {
                self.metrics.observe_schedule_wait(false, wait);
            }
        }
        self.last_dispatch = dispatch;
    }

    /// Records the actual synchronous poll interval, including polls after an
    /// early RPC response. Call exactly once for each completed poll.
    pub fn observe_poll(&self, cpu_time: Duration, wall_time: Duration) {
        self.metrics.observe_task_slice_cpu_duration(cpu_time);
        self.metrics.observe_task_wall_time(wall_time);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::yatp_pool::{create_keyspace_metrics, metrics::*};

    fn exported_keyspace_series(pool: &str, keyspace: &str) -> usize {
        prometheus::gather()
            .iter()
            .filter(|family| family.get_name().starts_with("tikv_yatp_pool_keyspace_"))
            .flat_map(|family| family.get_metric())
            .filter(|metric| {
                let labels = metric.get_label();
                labels
                    .iter()
                    .any(|label| label.get_name() == "name" && label.get_value() == pool)
                    && labels.iter().any(|label| {
                        label.get_name() == "keyspace_id" && label.get_value() == keyspace
                    })
            })
            .count()
    }

    #[test]
    fn test_task_metrics_cleanup_preserves_pending_tasks_and_unregisters_all_series() {
        const NAME: &str = "task-metrics-cleanup";
        let registry = create_keyspace_metrics(NAME);
        let pending = KeyspaceTaskObserver::new(registry.get_keyspace_metrics(1));
        pending.observe_poll(Duration::from_micros(1), Duration::from_micros(2));
        drop(KeyspaceTaskObserver::new(registry.get_keyspace_metrics(2)));
        assert_eq!(exported_keyspace_series(NAME, "1"), 9);
        assert_eq!(exported_keyspace_series(NAME, "2"), 9);
        let now = crate::yatp_pool::now_coarse_secs() + 700;
        assert_eq!(registry.clear_inactive_keyspace_metrics(now, 600), 1);
        assert_eq!(exported_keyspace_series(NAME, "1"), 9);
        assert_eq!(exported_keyspace_series(NAME, "2"), 0);
        drop(pending);
        assert_eq!(registry.clear_inactive_keyspace_metrics(now, 600), 1);
        assert_eq!(exported_keyspace_series(NAME, "1"), 0);
        let recreated = registry.get_keyspace_metrics(1);
        assert_eq!(exported_keyspace_series(NAME, "1"), 9);
        assert_eq!(
            YATP_POOL_KEYSPACE_TASK_WALL_TIME_COUNTER_VEC
                .with_label_values(&[NAME, "1"])
                .get(),
            0.0
        );
        recreated.observe_task_wall_time(Duration::from_micros(1));
        assert_eq!(
            YATP_POOL_KEYSPACE_TASK_SLICE_WALL_DURATION_HISTOGRAM_VEC
                .with_label_values(&[NAME, "1"])
                .get_sample_count(),
            1
        );
    }

    #[test]
    fn test_task_metrics_distinguish_dispatch_from_poll_and_exclude_suspension() {
        const NAME: &str = "task-metrics-dispatch";
        let registry = create_keyspace_metrics(NAME);
        let mut observer = KeyspaceTaskObserver::new(registry.get_keyspace_metrics(17));
        let start = observer.submitted_at.unwrap();
        let first = start + Duration::from_millis(2);
        observer.record_dispatch(first, Some(first), Some(Duration::from_millis(1)));
        observer.observe_poll(Duration::from_micros(30), Duration::from_micros(50));
        // Several immediate repolls are still one dispatch.
        observer.record_dispatch(
            first + Duration::from_millis(1),
            Some(first),
            Some(Duration::from_millis(1)),
        );
        observer.observe_poll(Duration::from_micros(20), Duration::from_micros(40));
        // A long I/O suspension must not appear in resume queue wait.
        let resumed = first + Duration::from_secs(10);
        observer.record_dispatch(resumed, Some(resumed), Some(Duration::from_millis(3)));
        observer.observe_poll(Duration::from_micros(10), Duration::from_micros(30));
        let first_wait = YATP_POOL_KEYSPACE_TASK_SCHEDULE_WAIT_HISTOGRAM_VEC.with_label_values(&[
            NAME,
            "17",
            "first_poll",
        ]);
        let resume_wait = YATP_POOL_KEYSPACE_TASK_SCHEDULE_WAIT_HISTOGRAM_VEC
            .with_label_values(&[NAME, "17", "resume"]);
        assert_eq!(first_wait.get_sample_count(), 1);
        assert_eq!(first_wait.get_sample_sum(), 0.002);
        assert_eq!(resume_wait.get_sample_count(), 1);
        assert_eq!(resume_wait.get_sample_sum(), 0.003);
        let wall = YATP_POOL_KEYSPACE_TASK_SLICE_WALL_DURATION_HISTOGRAM_VEC
            .with_label_values(&[NAME, "17"]);
        assert_eq!(wall.get_sample_count(), 3);
        assert!((wall.get_sample_sum() - 0.00012).abs() < 1e-12);
        assert_eq!(
            wall.get_sample_sum(),
            YATP_POOL_KEYSPACE_TASK_WALL_TIME_COUNTER_VEC
                .with_label_values(&[NAME, "17"])
                .get()
        );
    }
}
