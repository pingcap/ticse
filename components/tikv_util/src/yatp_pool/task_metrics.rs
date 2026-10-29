// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2026 PingCAP, Inc.

//! Per-task execution observations, independent of queue policy and RPC
//! lifetime.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use super::{KeyspaceInnerMetricsHandle, YatpDispatchContext};

/// Caches a task's metric handles and accumulates active wall time until it
/// finishes. Immediate repolls within one dispatch do not add queue samples.
pub struct KeyspaceTaskObserver {
    metrics: Arc<KeyspaceInnerMetricsHandle>,
    last_dispatch: Option<Instant>,
    active_wall_time: Duration,
}

impl KeyspaceTaskObserver {
    /// Starts observation for one task. Dropping an unfinished observer does
    /// not add a completed-task sample; its poll usage remains in the counter.
    pub fn new(metrics: Arc<KeyspaceInnerMetricsHandle>) -> Self {
        Self {
            metrics,
            last_dispatch: None,
            active_wall_time: Duration::ZERO,
        }
    }

    /// Records enqueue-to-dispatch delay once for each dispatch, including the
    /// first. Suspended time before enqueue is excluded, including I/O waits.
    pub fn on_poll_start(&mut self) {
        YatpDispatchContext::with_tls(|ctx| {
            self.record_dispatch(
                ctx.map(YatpDispatchContext::dispatch_id),
                ctx.and_then(YatpDispatchContext::ready_to_dispatch_duration),
            );
        });
    }

    fn record_dispatch(&mut self, dispatch: Option<Instant>, wait: Option<Duration>) {
        if dispatch.is_some() && dispatch != self.last_dispatch {
            if let Some(wait) = wait {
                self.metrics.observe_dispatch_wait(wait);
            }
        }
        self.last_dispatch = dispatch;
    }

    /// Records one completed poll, including polls after an early RPC response.
    /// Set `finished` only for `Poll::Ready`; queued and suspended intervals
    /// must not be included in `wall_time`. Do not call after the task
    /// finishes.
    pub fn on_poll_end(&mut self, cpu_time: Duration, wall_time: Duration, finished: bool) {
        self.metrics.observe_task_slice_cpu_duration(cpu_time);
        self.metrics.observe_task_wall_time(wall_time);
        self.active_wall_time += wall_time;
        if finished {
            self.metrics
                .observe_task_active_wall_duration(self.active_wall_time);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::yatp_pool::{KeyspaceMetricsKey, create_keyspace_metrics, metrics::*};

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
        let mut pending = KeyspaceTaskObserver::new(
            registry.get_keyspace_metrics(KeyspaceMetricsKey::Keyspace(1)),
        );
        pending.on_poll_end(Duration::from_micros(1), Duration::from_micros(2), false);
        drop(KeyspaceTaskObserver::new(
            registry.get_keyspace_metrics(KeyspaceMetricsKey::Keyspace(2)),
        ));
        assert_eq!(exported_keyspace_series(NAME, "1"), 7);
        assert_eq!(exported_keyspace_series(NAME, "2"), 7);
        let now = crate::yatp_pool::now_coarse_secs() + 700;
        assert_eq!(registry.clear_inactive_keyspace_metrics(now, 600), 1);
        assert_eq!(exported_keyspace_series(NAME, "1"), 7);
        assert_eq!(exported_keyspace_series(NAME, "2"), 0);
        drop(pending);
        assert_eq!(registry.clear_inactive_keyspace_metrics(now, 600), 1);
        assert_eq!(exported_keyspace_series(NAME, "1"), 0);
        let recreated = registry.get_keyspace_metrics(KeyspaceMetricsKey::Keyspace(1));
        assert_eq!(exported_keyspace_series(NAME, "1"), 7);
        assert_eq!(
            YATP_POOL_KEYSPACE_TASK_WALL_TIME_COUNTER_VEC
                .with_label_values(&[NAME, "1"])
                .get(),
            0.0
        );
        let mut completed = KeyspaceTaskObserver::new(recreated);
        completed.on_poll_end(Duration::ZERO, Duration::from_micros(1), true);
        assert_eq!(
            YATP_POOL_KEYSPACE_TASK_ACTIVE_WALL_DURATION_HISTOGRAM_VEC
                .with_label_values(&[NAME, "1"])
                .get_sample_count(),
            1
        );
    }

    #[test]
    fn test_dispatch_wait_includes_first_dispatch_but_excludes_suspension_and_repolls() {
        const NAME: &str = "task-metrics-dispatch";
        let registry = create_keyspace_metrics(NAME);
        let mut observer = KeyspaceTaskObserver::new(
            registry.get_keyspace_metrics(KeyspaceMetricsKey::Keyspace(17)),
        );
        let first = Instant::now();
        observer.record_dispatch(Some(first), Some(Duration::from_millis(1)));
        // Several immediate repolls are still one dispatch.
        observer.record_dispatch(Some(first), Some(Duration::from_millis(1)));
        // A long I/O suspension must not appear in queue wait after wakeup.
        let resumed = first + Duration::from_secs(10);
        observer.record_dispatch(Some(resumed), Some(Duration::from_millis(3)));
        let wait =
            YATP_POOL_KEYSPACE_TASK_DISPATCH_WAIT_HISTOGRAM_VEC.with_label_values(&[NAME, "17"]);
        assert_eq!(wait.get_sample_count(), 2);
        assert_eq!(wait.get_sample_sum(), 0.004);
    }

    #[test]
    fn test_completed_task_wall_time_sums_polls_and_excludes_suspension() {
        const NAME: &str = "task-metrics-active-wall";
        let registry = create_keyspace_metrics(NAME);
        let mut observer = KeyspaceTaskObserver::new(
            registry.get_keyspace_metrics(KeyspaceMetricsKey::Keyspace(17)),
        );
        let wall = YATP_POOL_KEYSPACE_TASK_ACTIVE_WALL_DURATION_HISTOGRAM_VEC
            .with_label_values(&[NAME, "17"]);
        let counter =
            YATP_POOL_KEYSPACE_TASK_WALL_TIME_COUNTER_VEC.with_label_values(&[NAME, "17"]);
        let first = Instant::now();
        observer.record_dispatch(Some(first), Some(Duration::from_millis(1)));
        observer.on_poll_end(Duration::from_micros(30), Duration::from_micros(50), false);
        observer.on_poll_end(Duration::from_micros(20), Duration::from_micros(40), false);
        assert_eq!(wall.get_sample_count(), 0);
        assert!((counter.get() - 0.00009).abs() < 1e-12);
        observer.record_dispatch(Some(first + Duration::from_secs(10)), Some(Duration::ZERO));
        observer.on_poll_end(Duration::from_micros(10), Duration::from_micros(30), true);
        drop(observer);
        assert_eq!(wall.get_sample_count(), 1);
        assert!((wall.get_sample_sum() - 0.00012).abs() < 1e-12);
        assert!((wall.get_sample_sum() - counter.get()).abs() < 1e-12);
    }

    #[test]
    fn test_cancelled_task_keeps_poll_usage_without_completed_task_sample() {
        const NAME: &str = "task-metrics-cancelled";
        let registry = create_keyspace_metrics(NAME);
        let mut observer = KeyspaceTaskObserver::new(
            registry.get_keyspace_metrics(KeyspaceMetricsKey::Keyspace(17)),
        );
        observer.on_poll_end(Duration::from_micros(10), Duration::from_micros(30), false);
        drop(observer);
        assert_eq!(
            YATP_POOL_KEYSPACE_TASK_ACTIVE_WALL_DURATION_HISTOGRAM_VEC
                .with_label_values(&[NAME, "17"])
                .get_sample_count(),
            0
        );
        assert_eq!(
            YATP_POOL_KEYSPACE_TASK_WALL_TIME_COUNTER_VEC
                .with_label_values(&[NAME, "17"])
                .get(),
            0.00003
        );
    }
}
