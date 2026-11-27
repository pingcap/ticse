// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2026 PingCAP, Inc.

//! Per-task execution observations, independent of queue policy and RPC
//! lifetime.

use std::{
    sync::{Arc, Weak},
    time::{Duration, Instant},
};

use super::{
    KeyspaceInnerMetricsHandle, KeyspaceMetrics, KeyspaceMetricsKey, YatpDispatchContext,
    YatpKeyspaceFairQueue,
};

/// Caches a task's metric handles and accumulates active wall time until it
/// finishes. Immediate repolls within one dispatch do not add queue samples.
pub struct KeyspaceTaskObserver {
    metrics: WeakKeyspaceMetricsHandle,
    last_dispatch: Option<Instant>,
    active_wall_time: Duration,
}

impl KeyspaceTaskObserver {
    /// Starts observation for one task. Dropping an unfinished observer does
    /// not add a completed-task sample; its poll usage remains in the counter.
    pub fn new(
        keyspace_metrics: Arc<KeyspaceMetrics>,
        keyspace_id: u32,
        resolve_key: KeyspaceMetricsKeyResolver,
    ) -> Self {
        Self::from_handle(WeakKeyspaceMetricsHandle::new(
            keyspace_metrics,
            keyspace_id,
            resolve_key,
        ))
    }

    #[cfg(test)]
    fn new_with_key_refresh_interval(
        keyspace_metrics: Arc<KeyspaceMetrics>,
        keyspace_id: u32,
        resolve_key: KeyspaceMetricsKeyResolver,
        key_refresh_interval: Duration,
    ) -> Self {
        Self::from_handle(WeakKeyspaceMetricsHandle::with_key_refresh_interval(
            keyspace_metrics,
            keyspace_id,
            resolve_key,
            key_refresh_interval,
        ))
    }

    fn from_handle(mut metrics: WeakKeyspaceMetricsHandle) -> Self {
        // Register the metrics target when the task is spawned.
        let _ = metrics.get();
        Self {
            metrics,
            last_dispatch: None,
            active_wall_time: Duration::ZERO,
        }
    }

    /// Resolves the metrics handle on demand so a suspended task does not keep
    /// an inactive keyspace's Prometheus series alive.
    fn metrics(&mut self) -> Arc<KeyspaceInnerMetricsHandle> {
        self.metrics.get()
    }

    /// Records enqueue-to-dispatch delay once for each dispatch, including the
    /// first. Suspended time before enqueue is excluded, including I/O waits.
    pub fn on_poll_start(&mut self) {
        let (dispatch, wait) = YatpDispatchContext::with_tls(|ctx| {
            (
                ctx.map(YatpDispatchContext::dispatch_id),
                ctx.and_then(YatpDispatchContext::ready_to_dispatch_duration),
            )
        });
        self.record_dispatch(dispatch, wait);
    }

    fn record_dispatch(&mut self, dispatch: Option<Instant>, wait: Option<Duration>) {
        if dispatch.is_some() && dispatch != self.last_dispatch {
            if let Some(wait) = wait {
                self.metrics().observe_dispatch_wait(wait);
            }
        }
        self.last_dispatch = dispatch;
    }

    /// Records one completed poll, including polls after an early RPC response.
    /// Set `finished` only for `Poll::Ready`; queued and suspended intervals
    /// must not be included in `wall_time`. Do not call after the task
    /// finishes.
    pub fn on_poll_end(&mut self, cpu_time: Duration, wall_time: Duration, finished: bool) {
        let metrics = self.metrics();
        metrics.observe_task_slice_cpu_duration(cpu_time);
        metrics.observe_task_wall_time(wall_time);
        self.active_wall_time += wall_time;
        if finished {
            metrics.observe_task_active_wall_duration(self.active_wall_time);
        }
    }
}

/// Resolves the current metrics target for a keyspace ID.
///
/// The target can change as active-set routing promotes or demotes a
/// keyspace, so callers should invoke the resolver again after its cached
/// result expires.
pub type KeyspaceMetricsKeyResolver = Arc<dyn Fn(u32) -> KeyspaceMetricsKey + Send + Sync>;

const METRICS_KEY_REFRESH_INTERVAL: Duration = Duration::from_secs(1);

/// Weakly caches and resolves a keyspace's metrics handle on demand.
///
/// `get` always returns a strong handle. Internally the previous handle is
/// cached only weakly, so a suspended task does not keep an inactive
/// keyspace's Prometheus series alive. A cleaned-up handle is recreated by the
/// registry on the next call. The routing target is refreshed at most once per
/// second; callers only provide the stable keyspace ID.
pub struct WeakKeyspaceMetricsHandle {
    keyspace_metrics: Arc<KeyspaceMetrics>,
    keyspace_id: u32,
    resolve_key: KeyspaceMetricsKeyResolver,
    key_cache: Option<(KeyspaceMetricsKey, Instant)>,
    key_refresh_interval: Duration,
    cached: Option<(KeyspaceMetricsKey, Weak<KeyspaceInnerMetricsHandle>)>,
}

/// Builds a resolver from a keyspace fair queue's current routing state.
///
/// Without a fair queue every keyspace owns its metrics target. With active
/// sets enabled, the queue maps long-tail keyspaces to the shared `tail`
/// target.
pub fn keyspace_metrics_key_resolver(
    fair_queue: Option<Arc<YatpKeyspaceFairQueue>>,
) -> KeyspaceMetricsKeyResolver {
    Arc::new(move |keyspace_id| match fair_queue.as_ref() {
        Some(queue) => queue.metrics_key(keyspace_id),
        None => KeyspaceMetricsKey::Keyspace(keyspace_id),
    })
}

impl WeakKeyspaceMetricsHandle {
    /// Creates a weakly cached handle for `keyspace_id`.
    ///
    /// The resolver is called lazily and its result is cached for one second.
    pub fn new(
        keyspace_metrics: Arc<KeyspaceMetrics>,
        keyspace_id: u32,
        resolve_key: KeyspaceMetricsKeyResolver,
    ) -> Self {
        Self::with_key_refresh_interval(
            keyspace_metrics,
            keyspace_id,
            resolve_key,
            METRICS_KEY_REFRESH_INTERVAL,
        )
    }

    fn with_key_refresh_interval(
        keyspace_metrics: Arc<KeyspaceMetrics>,
        keyspace_id: u32,
        resolve_key: KeyspaceMetricsKeyResolver,
        key_refresh_interval: Duration,
    ) -> Self {
        Self {
            keyspace_metrics,
            keyspace_id,
            resolve_key,
            key_cache: None,
            key_refresh_interval,
            cached: None,
        }
    }

    /// Returns the stable keyspace identity carried by this handle.
    pub fn keyspace_id(&self) -> u32 {
        self.keyspace_id
    }

    /// Returns the handle for the current metrics routing target.
    pub fn get(&mut self) -> Arc<KeyspaceInnerMetricsHandle> {
        self.get_at(Instant::now())
    }

    fn get_at(&mut self, now: Instant) -> Arc<KeyspaceInnerMetricsHandle> {
        let metrics_key = match self.key_cache {
            Some((metrics_key, resolved_at))
                if now.saturating_duration_since(resolved_at) < self.key_refresh_interval =>
            {
                metrics_key
            }
            _ => {
                let metrics_key = (self.resolve_key)(self.keyspace_id);
                self.key_cache = Some((metrics_key, now));
                metrics_key
            }
        };

        if let Some((cached_key, cached)) = &self.cached {
            if *cached_key == metrics_key {
                if let Some(metrics) = cached.upgrade() {
                    return metrics;
                }
            }
        }

        let metrics = self.keyspace_metrics.get_keyspace_metrics(metrics_key);
        self.cached = Some((metrics_key, Arc::downgrade(&metrics)));
        metrics
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};

    use super::*;
    use crate::yatp_pool::{KeyspaceMetricsKey, create_keyspace_metrics, metrics::*};

    fn identity_resolver() -> KeyspaceMetricsKeyResolver {
        Arc::new(|keyspace_id| KeyspaceMetricsKey::Keyspace(keyspace_id))
    }

    fn observer(registry: &Arc<KeyspaceMetrics>, keyspace_id: u32) -> KeyspaceTaskObserver {
        KeyspaceTaskObserver::new(registry.clone(), keyspace_id, identity_resolver())
    }

    #[test]
    fn test_weak_metrics_handle_recreates_removed_handle() {
        let registry = create_keyspace_metrics("lazy-keyspace-metrics-recreate", |_| None);
        let mut metrics = WeakKeyspaceMetricsHandle::new(registry.clone(), 1, identity_resolver());
        assert_eq!(metrics.keyspace_id(), 1);

        let first = metrics.get();
        assert_eq!(Arc::strong_count(&first), 2);
        drop(first);

        assert_eq!(
            registry.clear_inactive_keyspace_metrics(crate::yatp_pool::now_coarse_secs() + 1, 0),
            1
        );
        let recreated = metrics.get();
        assert_eq!(Arc::strong_count(&recreated), 2);
    }

    #[test]
    fn test_weak_metrics_handle_follows_key_changes() {
        let registry = create_keyspace_metrics("lazy-keyspace-metrics-key-change", |_| None);
        let current_key = Arc::new(AtomicU32::new(1));
        let resolve_count = Arc::new(AtomicUsize::new(0));
        let resolver: KeyspaceMetricsKeyResolver = {
            let current_key = current_key.clone();
            let resolve_count = resolve_count.clone();
            Arc::new(move |keyspace_id| {
                resolve_count.fetch_add(1, Ordering::SeqCst);
                if current_key.load(Ordering::SeqCst) == 1 {
                    KeyspaceMetricsKey::Keyspace(keyspace_id)
                } else {
                    KeyspaceMetricsKey::Tail
                }
            })
        };
        let base = Instant::now();
        let mut metrics = WeakKeyspaceMetricsHandle::with_key_refresh_interval(
            registry,
            1,
            resolver,
            Duration::from_secs(1),
        );

        let keyspace = metrics.get_at(base);
        let keyspace_cached = metrics.get_at(base + Duration::from_millis(500));
        assert!(Arc::ptr_eq(&keyspace_cached, &keyspace));
        assert_eq!(resolve_count.load(Ordering::SeqCst), 1);

        current_key.store(2, Ordering::SeqCst);
        let tail = metrics.get_at(base + Duration::from_secs(2));
        assert!(!Arc::ptr_eq(&keyspace, &tail));
        assert_eq!(resolve_count.load(Ordering::SeqCst), 2);

        current_key.store(1, Ordering::SeqCst);
        let keyspace_again = metrics.get_at(base + Duration::from_secs(3));
        assert!(!Arc::ptr_eq(&keyspace_again, &tail));
        assert!(Arc::ptr_eq(&keyspace_again, &keyspace));
    }

    #[test]
    fn test_long_task_metrics_follow_keyspace_route_changes() {
        const NAME: &str = "task-metrics-route-change";
        let registry = create_keyspace_metrics(NAME, |_| None);
        let current_route = Arc::new(AtomicU32::new(1));
        let resolver: KeyspaceMetricsKeyResolver = {
            let current_route = current_route.clone();
            Arc::new(move |keyspace_id| {
                if current_route.load(Ordering::SeqCst) == 1 {
                    KeyspaceMetricsKey::Keyspace(keyspace_id)
                } else {
                    KeyspaceMetricsKey::Tail
                }
            })
        };
        let mut observer = KeyspaceTaskObserver::new_with_key_refresh_interval(
            registry,
            1,
            resolver,
            Duration::from_millis(20),
        );
        let keyspace_samples = || {
            YATP_POOL_KEYSPACE_TASK_SLICE_CPU_DURATION_HISTOGRAM_VEC
                .with_label_values(&[NAME, "1"])
                .get_sample_count()
        };
        let tail_samples = || {
            YATP_POOL_KEYSPACE_TASK_SLICE_CPU_DURATION_HISTOGRAM_VEC
                .with_label_values(&[NAME, "tail"])
                .get_sample_count()
        };

        observer.on_poll_end(Duration::from_micros(10), Duration::from_micros(20), false);
        assert_eq!(keyspace_samples(), 1);
        assert_eq!(tail_samples(), 0);

        // A long-running task is demoted from its dedicated keyspace into a
        // shared lane. The next poll after the refresh interval records to
        // `tail`.
        current_route.store(2, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(30));
        observer.on_poll_end(Duration::from_micros(10), Duration::from_micros(20), false);
        assert_eq!(keyspace_samples(), 1);
        assert_eq!(tail_samples(), 1);

        // Promotion back to a dedicated keyspace switches the records back.
        current_route.store(1, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(30));
        observer.on_poll_end(Duration::from_micros(10), Duration::from_micros(20), true);
        assert_eq!(keyspace_samples(), 2);
        assert_eq!(tail_samples(), 1);
    }

    fn exported_keyspace_series(pool: &str, keyspace: &str) -> usize {
        prometheus::gather()
            .iter()
            .filter(|family| {
                let name = family.get_name();
                name.starts_with("tikv_yatp_pool_keyspace_") || name.starts_with("tikv_rpc_worker_")
            })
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
    fn test_task_metrics_cleanup_removes_suspended_task_series_and_recreates() {
        const NAME: &str = "task-metrics-cleanup";
        // Seven generic series and two stream poll-CPU series are created eagerly.
        const EAGER_SERIES: usize = 7 + 2;
        let registry = create_keyspace_metrics(NAME, |_| None);
        let mut pending = observer(&registry, 1);
        pending.on_poll_end(Duration::from_micros(1), Duration::from_micros(2), false);
        drop(observer(&registry, 2));
        assert_eq!(exported_keyspace_series(NAME, "1"), EAGER_SERIES);
        assert_eq!(exported_keyspace_series(NAME, "2"), EAGER_SERIES);
        registry
            .get_keyspace_metrics(KeyspaceMetricsKey::Keyspace(1))
            .observe_rpc_worker_poll_cpu_duration(
                RpcTaskMetricType::RemoteCopDecode,
                Duration::from_micros(3),
            );
        assert_eq!(exported_keyspace_series(NAME, "1"), EAGER_SERIES + 1);
        let now = crate::yatp_pool::now_coarse_secs() + 700;
        // A suspended task only keeps a weak handle, so both keyspaces are
        // removable.
        assert_eq!(registry.clear_inactive_keyspace_metrics(now, 600), 2);
        assert_eq!(exported_keyspace_series(NAME, "1"), 0);
        assert_eq!(exported_keyspace_series(NAME, "2"), 0);
        // The next poll of the suspended task recreates the metrics target.
        pending.on_poll_end(Duration::ZERO, Duration::from_micros(1), true);
        assert_eq!(exported_keyspace_series(NAME, "1"), EAGER_SERIES);
        assert_eq!(
            YATP_POOL_KEYSPACE_TASK_WALL_TIME_COUNTER_VEC
                .with_label_values(&[NAME, "1"])
                .get(),
            0.000001
        );
        assert_eq!(
            YATP_POOL_KEYSPACE_TASK_ACTIVE_WALL_DURATION_HISTOGRAM_VEC
                .with_label_values(&[NAME, "1"])
                .get_sample_count(),
            1
        );
        assert!(
            (YATP_POOL_KEYSPACE_TASK_ACTIVE_WALL_DURATION_HISTOGRAM_VEC
                .with_label_values(&[NAME, "1"])
                .get_sample_sum()
                - 0.000003)
                .abs()
                < 1e-12
        );
    }

    #[test]
    fn test_dispatch_wait_includes_first_dispatch_but_excludes_suspension_and_repolls() {
        const NAME: &str = "task-metrics-dispatch";
        let registry = create_keyspace_metrics(NAME, |_| None);
        let mut observer = observer(&registry, 17);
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
        let registry = create_keyspace_metrics(NAME, |_| None);
        let mut observer = observer(&registry, 17);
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
        let registry = create_keyspace_metrics(NAME, |_| None);
        let mut observer = observer(&registry, 17);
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
