// Copyright 2026 PingCAP, Inc.

//! Keyspace-fair RPC task submission backed by the storage read pool.

use std::{future::Future, sync::Arc};

use kvproto::kvrpcpb::CommandPri;
use rand::prelude::*;
pub use tikv_util::yatp_pool::RpcTaskMetricType;
use tikv_util::yatp_pool::{
    KeyspaceMetrics, KeyspaceMetricsKeyResolver, WeakKeyspaceMetricsHandle,
};

use crate::read_pool::{
    FairCpuTaskType, ReadPoolError, ReadPoolHandle, ReadPoolTaskOptions, TaskDispatchProfile,
    TaskPollProfile, YatpPollEventTracker,
};

/// The kind of work performed by an RPC worker task.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RpcTaskType {
    /// Receives and decodes requests from a long-lived RPC stream.
    StreamRecv,
    /// Encodes and sends responses to a long-lived RPC stream.
    StreamSend,
}

impl RpcTaskType {
    fn metric_type(self) -> RpcTaskMetricType {
        match self {
            Self::StreamRecv => RpcTaskMetricType::StreamRecv,
            Self::StreamSend => RpcTaskMetricType::StreamSend,
        }
    }

    fn fair_cpu_task_type(self) -> FairCpuTaskType {
        match self {
            Self::StreamRecv | Self::StreamSend => FairCpuTaskType::RpcBatchCommandsStream,
        }
    }
}

/// Observes the CPU time consumed by each poll of an RPC worker task.
struct RpcPollCpuObserver {
    metrics: Option<WeakKeyspaceMetricsHandle>,
    task_type: RpcTaskMetricType,
}

impl YatpPollEventTracker for RpcPollCpuObserver {
    fn on_poll_start(&mut self, _profile: &TaskDispatchProfile) {}

    fn on_poll_end(&mut self, _task_finished: bool, profile: &TaskPollProfile) {
        let Some(metrics) = self.metrics.as_mut() else {
            return;
        };

        // The weak handle resolves the routing target on demand, so it follows
        // active-set demotion without pinning the keyspace's metrics.
        metrics
            .get()
            .observe_rpc_poll_cpu_duration(self.task_type, profile.cpu_time);
    }
}

/// Submits RPC processing tasks to the storage read pool.
///
/// The handle is cheap to clone and can be shared by every code path that
/// offloads RPC work (for example, the `BatchCommands` service and remote
/// coprocessor dispatch). It does not own any worker threads; the read pool
/// owner controls their lifecycle and admission limits.
#[derive(Clone)]
pub struct RpcWorkerPoolHandle {
    read_pool: ReadPoolHandle,
    keyspace_metrics: Option<(Arc<KeyspaceMetrics>, KeyspaceMetricsKeyResolver)>,
}

impl RpcWorkerPoolHandle {
    /// Creates a handle that submits tasks to the given read pool.
    pub fn new(read_pool: ReadPoolHandle) -> Self {
        let keyspace_metrics = read_pool.keyspace_metrics().map(|metrics| {
            let read_pool = read_pool.clone();
            (
                metrics.clone(),
                Arc::new(move |keyspace_id| read_pool.keyspace_metrics_key(keyspace_id))
                    as KeyspaceMetricsKeyResolver,
            )
        });
        Self {
            read_pool,
            keyspace_metrics,
        }
    }

    /// Spawns an RPC task on the read pool at the given priority.
    ///
    /// The read pool maps the priority to a queue level; `Normal` uses an
    /// automatically adjusted level. When the read pool has keyspace fairness
    /// enabled, the task is admitted through the fair global CPU gate so its
    /// codec CPU is charged against the global read CPU budget and yielded
    /// cooperatively at checkpoints.
    pub fn spawn<F>(
        &self,
        keyspace_id: u32,
        task_type: RpcTaskType,
        priority: CommandPri,
        future: F,
    ) -> Result<(), ReadPoolError>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let task_id = thread_rng().next_u64();
        // No request deadline applies to these long-lived stream tasks; the
        // gate charges their CPU but never bypasses them on a deadline.
        // RPC stream tasks are not tied to a single request, so the request
        // tracker must not observe them.
        // Pin long-lived stream tasks to the normal level (1) instead of
        // letting the multilevel queue demote them as their running time
        // accumulates over the stream's lifetime.
        let observer = RpcPollCpuObserver {
            metrics: self
                .keyspace_metrics
                .as_ref()
                .map(|(metrics, resolve_key)| {
                    WeakKeyspaceMetricsHandle::new(
                        metrics.clone(),
                        keyspace_id,
                        resolve_key.clone(),
                    )
                }),
            task_type: task_type.metric_type(),
        };
        let options = ReadPoolTaskOptions::default()
            .with_fair_cpu_admission(task_type.fair_cpu_task_type(), None)
            // A stream multiplexes many requests, so it must not inherit or
            // update a single request's tracker.
            .without_tracker()
            // The stream is RPC transport work rather than a read task. It
            // therefore must not consume the read pool's task admission slots
            // or inflate the read-task running count. This keeps admission
            // behavior consistent with streams staying on the gRPC CQ when
            // read-pool RPC processing is disabled.
            .without_task_limit()
            // Keep the stream at the normal level for its full lifetime.
            // Multilevel demotion is intended for accumulating read CPU, not
            // for long-lived stream tasks that are usually suspended on I/O.
            .with_fixed_level()
            .with_poll_tracker_observer(Box::new(observer));
        self.read_pool
            .spawn_with_options(future, priority, keyspace_id, task_id, options)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{Arc, mpsc},
        time::{Duration, Instant},
    };

    use futures::channel::oneshot;
    use kvproto::kvrpcpb::CommandPri;
    use raftstore::store::{ReadStats, WriteStats};
    use resource_control::{CpuThrottleConfig, CpuThrottleManager, ReadLimiter};
    use tikv_util::yatp_pool::{KeyspaceQueuePolicy, RpcTaskMetricType};
    use trace_event::types::TraceContext;
    use tracker::{
        GLOBAL_TRACKERS, INVALID_TRACKER_TOKEN, RequestInfo, Tracker, clear_tls_tracker_token,
        get_tls_trace_ctx, get_tls_tracker_token, set_tls_trace_ctx, set_tls_tracker_token,
    };

    use super::{RpcTaskType, RpcWorkerPoolHandle};
    use crate::{
        config::{FairnessConfig, UnifiedReadPoolConfig},
        read_pool::{FairCpuTaskType, build_keyspace_fair_read_pool, build_yatp_read_pool},
        storage::{TestEngineBuilder, kv::FlowStatsReporter},
    };

    const RPC_POLL_CPU_METRIC: &str = "tikv_yatp_pool_keyspace_rpc_poll_cpu_duration_seconds";
    const TEST_KEYSPACE_ID: u32 = 0;

    #[derive(Clone)]
    struct DummyReporter;

    impl FlowStatsReporter for DummyReporter {
        fn report_read_stats(&self, _read_stats: ReadStats) {}
        fn report_write_stats(&self, _write_stats: WriteStats) {}
    }

    fn fair_global_cpu_read_limiter(global_cpu_us: u64) -> (ReadLimiter, Arc<CpuThrottleManager>) {
        let mut resource_config = resource_control::Config::default();
        resource_config.enabled = true;
        resource_config.cpu_throttle.enabled = true;
        let read_limiter = ReadLimiter::new(resource_config);

        let mut cpu_config = CpuThrottleConfig::default();
        cpu_config.enabled = true;
        cpu_config.refill_interval_ms = 60_000;
        cpu_config.estimated_cpu_per_request_us = global_cpu_us;
        let manager = Arc::new(CpuThrottleManager::new(
            cpu_config,
            global_cpu_us,
            std::collections::HashMap::new(),
        ));
        read_limiter.set_cpu_throttle_manager(manager.clone());
        (read_limiter, manager)
    }

    fn test_read_pool_config(max_tasks_per_keyspace: usize) -> UnifiedReadPoolConfig {
        UnifiedReadPoolConfig {
            min_thread_count: 1,
            max_thread_count: 1,
            max_tasks_per_worker: 10,
            auto_adjust_pool_size: false,
            enable_yatp_keyspace_metrics: true,
            keyspace_fairness: FairnessConfig {
                enabled: true,
                max_read_cpu_ratio: 0.0,
                use_wall_time: false,
                slice_precharge_us: 0,
                max_tasks_per_keyspace,
                ..Default::default()
            },
            ..Default::default()
        }
    }

    /// Returns how many polls were recorded for one RPC task metric series.
    fn rpc_poll_sample_count(
        pool_name: &str,
        keyspace_id: u32,
        task_type: RpcTaskMetricType,
    ) -> u64 {
        rpc_poll_sample_count_for_label(pool_name, &keyspace_id.to_string(), task_type)
    }

    fn rpc_poll_sample_count_for_label(
        pool_name: &str,
        keyspace_label: &str,
        task_type: RpcTaskMetricType,
    ) -> u64 {
        prometheus::gather()
            .into_iter()
            .find(|family| family.get_name() == RPC_POLL_CPU_METRIC)
            .and_then(|family| {
                family.get_metric().iter().find_map(|metric| {
                    let labels = metric.get_label();
                    let matches = |key: &str, value: &str| {
                        labels
                            .iter()
                            .any(|label| label.get_name() == key && label.get_value() == value)
                    };
                    (matches("name", pool_name)
                        && matches("keyspace_id", keyspace_label)
                        && matches("type", task_type.label()))
                    .then(|| metric.get_histogram().get_sample_count())
                })
            })
            .unwrap_or(0)
    }

    #[test]
    fn test_rpc_task_type_mappings() {
        assert_eq!(
            RpcTaskType::StreamRecv.metric_type(),
            RpcTaskMetricType::StreamRecv
        );
        assert_eq!(
            RpcTaskType::StreamSend.metric_type(),
            RpcTaskMetricType::StreamSend
        );
        for task_type in [RpcTaskType::StreamRecv, RpcTaskType::StreamSend] {
            assert_eq!(
                task_type.fair_cpu_task_type(),
                FairCpuTaskType::RpcBatchCommandsStream
            );
        }
        assert_eq!(FairCpuTaskType::RpcBatchCommandsStream as u8, 8);
    }

    #[test]
    fn test_spawn_runs_task_and_records_poll_cpu_per_task_type() {
        let pool_name = "test-rpc-worker-pool-rpc-poll-cpu";
        let pool = build_keyspace_fair_read_pool(
            pool_name,
            &test_read_pool_config(10),
            KeyspaceQueuePolicy::Multilevel,
        );
        let handle = RpcWorkerPoolHandle::new(pool.handle());

        for task_type in [RpcTaskType::StreamRecv, RpcTaskType::StreamSend] {
            let (done_tx, done_rx) = mpsc::channel();
            handle
                .spawn(
                    TEST_KEYSPACE_ID,
                    task_type,
                    CommandPri::Normal,
                    async move {
                        done_tx.send(()).unwrap();
                    },
                )
                .unwrap();

            done_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("RPC worker task did not run");

            let metric_type = task_type.metric_type();
            let deadline = Instant::now() + Duration::from_secs(5);
            while rpc_poll_sample_count(pool_name, TEST_KEYSPACE_ID, metric_type) == 0 {
                assert!(
                    Instant::now() < deadline,
                    "no poll cpu samples recorded for {}",
                    metric_type.label(),
                );
                std::thread::sleep(Duration::from_millis(5));
            }
        }
    }

    #[test]
    fn test_spawn_records_rpc_poll_cpu_to_active_set_tail() {
        let pool_name = "test-rpc-worker-pool-active-set-tail";
        let mut config = test_read_pool_config(10);
        config.keyspace_fairness.max_active_keyspaces = 2;
        let pool =
            build_keyspace_fair_read_pool(pool_name, &config, KeyspaceQueuePolicy::Multilevel);
        let rpc_pool = RpcWorkerPoolHandle::new(pool.handle());

        let (done_tx, done_rx) = mpsc::channel();
        rpc_pool
            .spawn(
                61,
                RpcTaskType::StreamRecv,
                CommandPri::Normal,
                async move {
                    done_tx.send(()).unwrap();
                },
            )
            .unwrap();
        done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("RPC worker task did not run");

        let deadline = Instant::now() + Duration::from_secs(5);
        while rpc_poll_sample_count_for_label(pool_name, "tail", RpcTaskMetricType::StreamRecv) == 0
        {
            assert!(
                Instant::now() < deadline,
                "RPC poll CPU was not recorded to the active-set tail lane"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn test_spawn_runs_in_read_pool_poll_context() {
        let pool = build_keyspace_fair_read_pool(
            "test-rpc-worker-pool-poll-context",
            &test_read_pool_config(10),
            KeyspaceQueuePolicy::Multilevel,
        );
        let rpc_pool = RpcWorkerPoolHandle::new(pool.handle());

        for task_type in [RpcTaskType::StreamRecv, RpcTaskType::StreamSend] {
            let (observed_tx, observed_rx) = mpsc::channel();
            rpc_pool
                .spawn(
                    TEST_KEYSPACE_ID,
                    task_type,
                    CommandPri::Normal,
                    async move {
                        observed_tx
                            .send(tikv_util::task_reschedule::is_reschedule_context_active())
                            .unwrap();
                    },
                )
                .unwrap();
            assert!(
                observed_rx
                    .recv_timeout(Duration::from_secs(5))
                    .expect("RPC worker task did not run"),
                "{:?} did not run inside a read-pool poll",
                task_type
            );
        }
    }

    #[test]
    fn test_spawn_bypasses_read_task_limits() {
        let pool_name = "test-rpc-worker-pool-bypass-task-limit";
        let pool = build_keyspace_fair_read_pool(
            pool_name,
            &test_read_pool_config(1),
            KeyspaceQueuePolicy::Multilevel,
        );
        let read_pool = pool.handle();
        let rpc_pool = RpcWorkerPoolHandle::new(read_pool.clone());

        // Keep one long-lived RPC task pending in the keyspace. It must not
        // consume the single read-task permit or running-task slot.
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = oneshot::channel();
        rpc_pool
            .spawn(
                TEST_KEYSPACE_ID,
                RpcTaskType::StreamRecv,
                CommandPri::Normal,
                async move {
                    started_tx.send(()).unwrap();
                    let _ = release_rx.await;
                },
            )
            .unwrap();
        started_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("long-lived RPC task did not start");

        // A normal read task must still be admitted for the same keyspace.
        read_pool
            .spawn(async {}, CommandPri::Normal, TEST_KEYSPACE_ID, 2)
            .unwrap();

        release_tx.send(()).unwrap();
    }

    #[test]
    fn test_stream_spawn_when_read_task_limit_is_full() {
        let pool_name = "test-rpc-worker-pool-full-read-admission";
        let pool = build_keyspace_fair_read_pool(
            pool_name,
            &test_read_pool_config(1),
            KeyspaceQueuePolicy::Multilevel,
        );
        let read_pool = pool.handle();
        let rpc_pool = RpcWorkerPoolHandle::new(read_pool.clone());

        let (read_started_tx, read_started_rx) = mpsc::channel();
        let (release_read_tx, release_read_rx) = oneshot::channel();
        read_pool
            .spawn(
                async move {
                    read_started_tx.send(()).unwrap();
                    let _ = release_read_rx.await;
                },
                CommandPri::Normal,
                TEST_KEYSPACE_ID,
                1,
            )
            .unwrap();
        read_started_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("read task did not occupy the keyspace limit");

        let (rpc_started_tx, rpc_started_rx) = mpsc::channel();
        let result = rpc_pool.spawn(
            TEST_KEYSPACE_ID,
            RpcTaskType::StreamRecv,
            CommandPri::Normal,
            async move {
                rpc_started_tx.send(()).unwrap();
            },
        );
        if let Err(err) = result {
            release_read_tx.send(()).unwrap();
            panic!(
                "RPC stream should not be rejected by read admission: {:?}",
                err
            );
        }
        rpc_started_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("RPC stream did not run while read admission was full");

        release_read_tx.send(()).unwrap();
    }

    #[test]
    fn test_spawn_charges_global_cpu_throttle() {
        const KEYSPACE_ID: u32 = 41;
        const GLOBAL_CPU_US: u64 = 10_000_000;
        let engine = TestEngineBuilder::new().build().unwrap();
        let (read_limiter, manager) = fair_global_cpu_read_limiter(GLOBAL_CPU_US);
        let pool = build_yatp_read_pool(
            &test_read_pool_config(10),
            DummyReporter,
            engine,
            Some(read_limiter),
        );
        let read_pool = pool.handle();
        assert!(read_pool.uses_fair_global_cpu_gate());
        let rpc_pool = RpcWorkerPoolHandle::new(read_pool);
        assert_eq!(manager.global_available(), GLOBAL_CPU_US);

        let (finished_tx, finished_rx) = mpsc::channel();
        rpc_pool
            .spawn(
                KEYSPACE_ID,
                RpcTaskType::StreamRecv,
                CommandPri::Normal,
                async move {
                    let timer = Instant::now();
                    while timer.elapsed() < Duration::from_millis(2) {
                        std::hint::black_box(());
                    }
                    finished_tx.send(()).unwrap();
                },
            )
            .unwrap();
        finished_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("RPC worker task did not finish");

        // The permit reconciles the measured poll CPU after the task finishes.
        let deadline = Instant::now() + Duration::from_secs(5);
        while manager.global_available() == GLOBAL_CPU_US {
            assert!(
                Instant::now() < deadline,
                "RPC task CPU was not charged to the global throttle"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(manager.global_available() < GLOBAL_CPU_US);
        assert_eq!(manager.global_debt(), 0);
    }

    #[test]
    fn test_spawn_does_not_inherit_request_tracker() {
        let pool = build_keyspace_fair_read_pool(
            "test-rpc-worker-pool-untracked",
            &test_read_pool_config(10),
            KeyspaceQueuePolicy::Multilevel,
        );
        let rpc_pool = RpcWorkerPoolHandle::new(pool.handle());
        let tracker = GLOBAL_TRACKERS.insert(Tracker::new(RequestInfo {
            task_id: 7,
            ..Default::default()
        }));
        set_tls_tracker_token(tracker);

        let (observed_tx, observed_rx) = mpsc::channel();
        let result = rpc_pool.spawn(
            TEST_KEYSPACE_ID,
            RpcTaskType::StreamRecv,
            CommandPri::Normal,
            async move {
                observed_tx.send(get_tls_tracker_token()).unwrap();
            },
        );
        clear_tls_tracker_token();
        result.unwrap();

        assert_eq!(
            observed_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("RPC worker task did not run"),
            INVALID_TRACKER_TOKEN
        );
        let metrics = GLOBAL_TRACKERS
            .with_tracker(tracker, |tracker| tracker.metrics.read_pool.clone())
            .expect("test tracker should exist");
        assert_eq!(metrics.poll_count, 0);
        assert_eq!(metrics.dispatch_count, 0);
        GLOBAL_TRACKERS.remove(tracker);
    }

    #[test]
    fn test_spawn_scopes_tls_between_tasks() {
        let pool = build_keyspace_fair_read_pool(
            "test-rpc-worker-pool-tls-scope",
            &test_read_pool_config(10),
            KeyspaceQueuePolicy::Multilevel,
        );
        let rpc_pool = RpcWorkerPoolHandle::new(pool.handle());
        let request_tracker = GLOBAL_TRACKERS.insert(Tracker::new(RequestInfo {
            task_id: 8,
            ..Default::default()
        }));
        let request_trace_ctx = TraceContext::from_proto(b"rpc-worker", 1);
        let expected_trace_ctx = TraceContext::default();

        let (finished_tx, finished_rx) = mpsc::channel();
        rpc_pool
            .spawn(
                TEST_KEYSPACE_ID,
                RpcTaskType::StreamRecv,
                CommandPri::Normal,
                async move {
                    set_tls_tracker_token(request_tracker);
                    set_tls_trace_ctx(request_trace_ctx);
                    finished_tx.send(()).unwrap();
                },
            )
            .unwrap();
        finished_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("first RPC worker task did not finish");

        let (observed_tx, observed_rx) = mpsc::channel();
        rpc_pool
            .spawn(
                TEST_KEYSPACE_ID,
                RpcTaskType::StreamRecv,
                CommandPri::Normal,
                async move {
                    observed_tx
                        .send((get_tls_tracker_token(), get_tls_trace_ctx()))
                        .unwrap();
                },
            )
            .unwrap();
        let (observed_tracker, observed_trace_ctx) = observed_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("second RPC worker task did not finish");
        assert_eq!(observed_tracker, INVALID_TRACKER_TOKEN);
        assert_eq!(observed_trace_ctx.trace_id, expected_trace_ctx.trace_id);
        assert_eq!(
            observed_trace_ctx.control_flags(),
            expected_trace_ctx.control_flags()
        );

        GLOBAL_TRACKERS.remove(request_tracker);
    }

    #[test]
    fn test_spawn_reports_fairness_vt() {
        const NOISY_KEYSPACE_ID: u32 = 51;
        const VICTIM_KEYSPACE_ID: u32 = 52;
        let pool = build_keyspace_fair_read_pool(
            "test-rpc-worker-pool-fairness-vt",
            &test_read_pool_config(10),
            KeyspaceQueuePolicy::Multilevel,
        );
        let rpc_pool = RpcWorkerPoolHandle::new(pool.handle());

        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let (finished_tx, finished_rx) = mpsc::channel();
        rpc_pool
            .spawn(
                NOISY_KEYSPACE_ID,
                RpcTaskType::StreamRecv,
                CommandPri::Normal,
                async move {
                    started_tx.send(()).unwrap();
                    let timer = Instant::now();
                    while timer.elapsed() < Duration::from_millis(50) {
                        std::hint::black_box(());
                    }
                    release_rx
                        .recv_timeout(Duration::from_secs(5))
                        .expect("fairness setup did not release the noisy task");
                    finished_tx.send(()).unwrap();
                },
            )
            .unwrap();
        started_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("noisy RPC worker task did not start");

        // Queue a second task for the keyspace that just consumed CPU, then a
        // victim task. The charged keyspace must yield to the victim.
        let (order_tx, order_rx) = mpsc::channel();
        let noisy_order_tx = order_tx.clone();
        rpc_pool
            .spawn(
                NOISY_KEYSPACE_ID,
                RpcTaskType::StreamRecv,
                CommandPri::Normal,
                async move {
                    noisy_order_tx.send("noisy").unwrap();
                },
            )
            .unwrap();
        rpc_pool
            .spawn(
                VICTIM_KEYSPACE_ID,
                RpcTaskType::StreamSend,
                CommandPri::Normal,
                async move {
                    order_tx.send("victim").unwrap();
                },
            )
            .unwrap();
        release_tx.send(()).unwrap();

        finished_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("noisy RPC worker task did not finish");
        assert_eq!(
            order_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("queued RPC worker task did not run"),
            "victim"
        );
        assert_eq!(
            order_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("queued RPC worker task did not run"),
            "noisy"
        );
    }

    #[test]
    fn test_spawn_initializes_task_local_and_isolates_tasks() {
        const FIRST_REGION_ID: u64 = 11;
        const SECOND_REGION_ID: u64 = 22;
        let pool = build_keyspace_fair_read_pool(
            "test-rpc-worker-pool-task-local",
            &test_read_pool_config(10),
            KeyspaceQueuePolicy::Multilevel,
        );
        let rpc_pool = RpcWorkerPoolHandle::new(pool.handle());

        let (first_started_tx, first_started_rx) = mpsc::channel();
        let (resume_first_tx, resume_first_rx) = oneshot::channel();
        let (observed_tx, observed_rx) = mpsc::channel();
        let first_observed_tx = observed_tx.clone();
        rpc_pool
            .spawn(
                TEST_KEYSPACE_ID,
                RpcTaskType::StreamRecv,
                CommandPri::Normal,
                async move {
                    assert_eq!(tikv_util::get_current_region(), 0);
                    tikv_util::set_current_region(FIRST_REGION_ID);
                    first_started_tx.send(()).unwrap();
                    resume_first_rx.await.unwrap();
                    first_observed_tx
                        .send(("first", tikv_util::get_current_region()))
                        .unwrap();
                },
            )
            .unwrap();
        first_started_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("first RPC worker task did not start");

        rpc_pool
            .spawn(
                TEST_KEYSPACE_ID,
                RpcTaskType::StreamSend,
                CommandPri::Normal,
                async move {
                    observed_tx
                        .send(("second_initial", tikv_util::get_current_region()))
                        .unwrap();
                    tikv_util::set_current_region(SECOND_REGION_ID);
                    observed_tx
                        .send(("second", tikv_util::get_current_region()))
                        .unwrap();
                },
            )
            .unwrap();
        assert_eq!(
            observed_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("second RPC worker task did not start"),
            ("second_initial", 0)
        );
        assert_eq!(
            observed_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("second RPC worker task did not finish"),
            ("second", SECOND_REGION_ID)
        );

        resume_first_tx.send(()).unwrap();
        assert_eq!(
            observed_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("first RPC worker task did not resume"),
            ("first", FIRST_REGION_ID)
        );
    }
}
