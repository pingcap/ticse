// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! RPC submission backends, poll accounting, and strong submission handles.

use std::{
    future::Future,
    sync::{Arc, atomic::AtomicBool},
    time::Duration,
};

use kvproto::kvrpcpb::CommandPri;
use rand::prelude::*;
use resource_control::{
    CpuType, Metric, Resource, ResourceEvent, ResourcePublisher, Scope, Severity,
};
use thiserror::Error;
use tikv_util::yatp_pool::{
    KeyspaceMetrics, KeyspaceMetricsKeyResolver, RpcTaskMetricType, WeakKeyspaceMetricsHandle,
};

use super::codec::{CodecHandle, KeyspaceContextRegistry};
use crate::{
    read_pool::{
        FairCpuTaskType, ReadPoolError, ReadPoolHandle, ReadPoolTaskOptions, TaskDispatchProfile,
        TaskPollProfile, YatpPollEventTracker,
    },
    server::config::RpcWorkerRuntimeConfig,
};

/// Classifies RPC work for CPU admission and per-task metrics.
///
/// Transport tasks and codec tasks have separate fairness classes. Codec
/// strategies decide which messages need worker execution.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RpcTaskType {
    /// Receives an RPC stream and performs its inline decoding.
    StreamRecv,
    /// Sends an RPC stream and performs its inline encoding.
    StreamSend,
    /// Classifies server-side decoding submitted as a separate task.
    ServerDecode,
    /// Classifies server-side encoding submitted as a separate task.
    ServerEncode,
    /// Decodes a response from a remote coprocessor worker.
    RemoteCopDecode,
}

impl RpcTaskType {
    #[inline]
    pub(super) fn metric_type(self) -> RpcTaskMetricType {
        match self {
            Self::StreamRecv => RpcTaskMetricType::StreamRecv,
            Self::StreamSend => RpcTaskMetricType::StreamSend,
            Self::ServerDecode => RpcTaskMetricType::ServerDecode,
            Self::ServerEncode => RpcTaskMetricType::ServerEncode,
            Self::RemoteCopDecode => RpcTaskMetricType::RemoteCopDecode,
        }
    }

    #[inline]
    fn fair_cpu_task_type(self) -> FairCpuTaskType {
        match self {
            Self::StreamRecv | Self::StreamSend => FairCpuTaskType::RpcBatchCommandsStream,
            Self::ServerDecode | Self::ServerEncode | Self::RemoteCopDecode => {
                FairCpuTaskType::Codec
            }
        }
    }

    #[inline]
    pub(super) fn is_codec_task_type(self) -> bool {
        self.metric_type().is_codec()
    }
}

/// Publishes read-pool CPU usage to the keyspace that owns the RPC work.
#[derive(Clone)]
pub struct KeyspaceCpuPublisher {
    /// The originating request's keyspace.
    pub keyspace_id: u32,
    /// The Resource Control publisher used by the originating request.
    pub publisher: Arc<dyn ResourcePublisher>,
}

/// Attributes worker poll CPU to RPC metrics and, when enabled, Resource
/// Control.
struct RpcWorkerPollCpuObserver {
    metrics: Option<WeakKeyspaceMetricsHandle>,
    task_type: RpcTaskMetricType,
    cpu_publisher: Option<KeyspaceCpuPublisher>,
    cpu_time: Duration,
}

impl YatpPollEventTracker for RpcWorkerPollCpuObserver {
    fn on_poll_start(&mut self, _profile: &TaskDispatchProfile) {}

    fn on_poll_end(&mut self, _task_finished: bool, profile: &TaskPollProfile) {
        if self.cpu_publisher.is_some() {
            self.cpu_time += profile.cpu_time;
        }
        let Some(metrics) = self.metrics.as_mut() else {
            return;
        };

        // Resolve the current metrics target without pinning an inactive
        // keyspace's metrics across active-set changes.
        metrics
            .get()
            .observe_rpc_worker_poll_cpu_duration(self.task_type, profile.cpu_time);
    }
}

impl Drop for RpcWorkerPollCpuObserver {
    fn drop(&mut self) {
        if self.cpu_time.is_zero() {
            return;
        }
        // The caller can finish before the worker, for example on timeout.
        if let Some(cpu_publisher) = &self.cpu_publisher {
            cpu_publisher
                .publisher
                .publish(ResourceEvent::CollectMetric(Metric {
                    resource: Resource::Cpu {
                        cpu_type: CpuType::UnifiedReadPool,
                        cpu_time: self.cpu_time.as_secs_f64(),
                    },
                    scope: Scope::Keyspace {
                        keyspace_id: cpu_publisher.keyspace_id,
                    },
                    severity: Severity::Normal,
                }));
        }
    }
}

/// Strong ownership of RPC submission state, independent of worker ownership.
///
/// Clone shares one inner allocation. Tasks needing codec dispatch should keep
/// a [`CodecHandle`] instead of this handle to avoid retaining their own queue.
pub struct RpcWorkerPoolHandle<P: RpcWorkerPool = ReadPoolHandle>(Arc<RpcWorkerPoolInner<P>>);

impl<P: RpcWorkerPool> Clone for RpcWorkerPoolHandle<P> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<P: RpcWorkerPool> RpcWorkerPoolHandle<P> {
    /// Shares the backend and initializes codec admission from online config.
    /// This handle does not own worker threads or shut down the read pool.
    pub fn new(read_pool: P, config: &RpcWorkerRuntimeConfig) -> Self {
        Self(Arc::new(RpcWorkerPoolInner {
            read_pool,
            keyspace_context_registry: KeyspaceContextRegistry::new(config.clone()),
            close_detected: Arc::new(AtomicBool::new(false)),
        }))
    }

    /// Submits work immediately using the task's RPC fairness class and fixed
    /// priority level. Ordinary read-task limits and tracker inheritance are
    /// bypassed. Missing task IDs are generated; submission errors are
    /// returned.
    #[inline]
    pub fn spawn<F>(
        &self,
        keyspace_id: u32,
        task_type: RpcTaskType,
        priority: CommandPri,
        task_id: Option<u64>,
        future: F,
    ) -> Result<(), RpcWorkerError>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.0
            .spawn(keyspace_id, task_type, priority, task_id, None, future)
    }

    /// Creates weak dispatch access while sharing admission and metric state.
    /// The metrics resolver retains only routing state, not the task queue.
    pub fn codec_handle(&self) -> CodecHandle<P> {
        CodecHandle::new(
            Arc::downgrade(&self.0),
            self.0.keyspace_context_registry.clone(),
            self.0.read_pool.keyspace_metrics().cloned(),
            self.0.read_pool.get_metrics_key_resolver(),
            self.0.close_detected.clone(),
        )
    }
}

/// Task submission and metrics access required by the RPC worker dispatcher.
///
/// Worker lifetime and shutdown remain the backend owner's responsibility.
/// The dispatcher uses static dispatch to avoid boxing each submitted future.
pub trait RpcWorkerPool: Send + Sync + 'static {
    /// Submits a task, choosing backend-specific scheduling and tracking
    /// options and resolving a missing task ID internally. The optional CPU
    /// publisher reports CPU measured on this worker to Resource Control.
    fn spawn<F>(
        &self,
        keyspace_id: u32,
        task_type: RpcTaskType,
        priority: CommandPri,
        task_id: Option<u64>,
        cpu_publisher: Option<KeyspaceCpuPublisher>,
        future: F,
    ) -> Result<(), RpcWorkerError>
    where
        F: Future<Output = ()> + Send + 'static;

    /// Returns the backend's optional per-keyspace metrics registry.
    fn keyspace_metrics(&self) -> Option<&Arc<KeyspaceMetrics>>;

    /// Returns metric routing state without retaining the backend or its queue.
    /// Codec handles keep this resolver across asynchronous waits.
    fn get_metrics_key_resolver(&self) -> KeyspaceMetricsKeyResolver;
}

impl RpcWorkerPool for ReadPoolHandle {
    fn spawn<F>(
        &self,
        keyspace_id: u32,
        task_type: RpcTaskType,
        priority: CommandPri,
        task_id: Option<u64>,
        cpu_publisher: Option<KeyspaceCpuPublisher>,
        future: F,
    ) -> Result<(), RpcWorkerError>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let task_id = task_id.unwrap_or_else(|| thread_rng().next_u64());
        // Record RPC metrics by task class and keyspace without inheriting a
        // request tracker. A remote codec can also report its own CPU usage.
        let observer = RpcWorkerPollCpuObserver {
            metrics: get_keyspace_metrics(
                keyspace_id,
                self.keyspace_metrics(),
                self.get_metrics_key_resolver(),
            ),
            task_type: task_type.metric_type(),
            cpu_publisher,
            cpu_time: Duration::ZERO,
        };
        let options = ReadPoolTaskOptions::default()
            .with_fair_cpu_admission(task_type.fair_cpu_task_type(), None)
            // Avoid inheriting a tracker from the submitting thread.
            .without_tracker()
            // RPC transport and codec admission are separate from read-task slots.
            .without_task_limit()
            // Preserve the priority level across I/O and codec-admission waits.
            .with_fixed_level()
            .with_poll_tracker_observer(Box::new(observer));
        ReadPoolHandle::spawn_with_options(self, future, priority, keyspace_id, task_id, options)
            .map_err(RpcWorkerError::from)
    }

    fn keyspace_metrics(&self) -> Option<&Arc<KeyspaceMetrics>> {
        ReadPoolHandle::keyspace_metrics(self)
    }

    fn get_metrics_key_resolver(&self) -> KeyspaceMetricsKeyResolver {
        ReadPoolHandle::get_metrics_key_resolver(self)
    }
}

/// Submission state shared by strong handles and upgraded codec handles.
/// Never retain this state across codec admission or worker-result waits.
pub(super) struct RpcWorkerPoolInner<P: RpcWorkerPool = ReadPoolHandle> {
    read_pool: P,
    keyspace_context_registry: KeyspaceContextRegistry,
    close_detected: Arc<AtomicBool>,
}

// Clone Arc<RpcWorkerPoolInner> instead of the inner value so strong and weak
// handles share one allocation and lifetime. Cloning the inner into a new Arc
// could make existing Weak handles expire while the cloned state is still in
// use.
static_assertions::assert_not_impl_any!(RpcWorkerPoolInner: Clone);

impl<P: RpcWorkerPool> RpcWorkerPoolInner<P> {
    /// Submits an RPC task and returns the submission result synchronously.
    #[inline]
    pub(super) fn spawn<F>(
        &self,
        keyspace_id: u32,
        task_type: RpcTaskType,
        priority: CommandPri,
        task_id: Option<u64>,
        cpu_publisher: Option<KeyspaceCpuPublisher>,
        future: F,
    ) -> Result<(), RpcWorkerError>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.read_pool.spawn(
            keyspace_id,
            task_type,
            priority,
            task_id,
            cpu_publisher,
            future,
        )
    }
}

/// RPC task submission, cancellation, and codec dispatch errors.
#[derive(Debug, Error)]
pub enum RpcWorkerError {
    /// A worker did not produce its result, with the cause or a fallback
    /// reason.
    #[error("RPC worker task cancelled: {0}")]
    Cancelled(String),

    /// Invalid dispatch arguments or an underlying read-pool submission
    /// failure.
    #[error("Internal RPC worker error: {0}")]
    Internal(String),
}

impl From<ReadPoolError> for RpcWorkerError {
    fn from(err: ReadPoolError) -> Self {
        match err {
            ReadPoolError::Canceled(err) => Self::Cancelled(err.to_string()),
            err => Self::Internal(err.to_string()),
        }
    }
}

impl From<RpcWorkerError> for grpcio::Error {
    fn from(err: RpcWorkerError) -> Self {
        // Worker cancellation represents unavailable server-side work; the RPC
        // caller need not have requested cancellation.
        let code = match &err {
            RpcWorkerError::Cancelled(_) => grpcio::RpcStatusCode::UNAVAILABLE,
            RpcWorkerError::Internal(_) => grpcio::RpcStatusCode::INTERNAL,
        };
        Self::RpcFailure(grpcio::RpcStatus::with_message(code, err.to_string()))
    }
}

/// Creates a lazily resolved metrics handle without retaining submission state.
pub(super) fn get_keyspace_metrics(
    keyspace_id: u32,
    metrics: Option<&Arc<KeyspaceMetrics>>,
    metrics_key_resolver: KeyspaceMetricsKeyResolver,
) -> Option<WeakKeyspaceMetricsHandle> {
    let metrics = metrics?;
    Some(WeakKeyspaceMetricsHandle::new(
        metrics.clone(),
        keyspace_id,
        metrics_key_resolver,
    ))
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

    use super::{RpcTaskType, RpcWorkerPool, RpcWorkerPoolHandle};
    use crate::{
        config::{FairnessConfig, UnifiedReadPoolConfig},
        read_pool::{FairCpuTaskType, build_keyspace_fair_read_pool, build_yatp_read_pool},
        storage::{TestEngineBuilder, kv::FlowStatsReporter},
    };

    const RPC_WORKER_POLL_CPU_METRIC: &str = "tikv_rpc_worker_poll_cpu_duration_seconds";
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

    #[test]
    fn test_read_pool_backend_executes_codec_tasks_with_rpc_poll_context() {
        let owner = build_keyspace_fair_read_pool(
            "test-rpc-worker-backend-codec",
            &test_read_pool_config(1),
            KeyspaceQueuePolicy::Multilevel,
        );
        let backend = owner.handle();
        assert!(Arc::ptr_eq(
            RpcWorkerPool::keyspace_metrics(&backend).unwrap(),
            backend.keyspace_metrics().unwrap()
        ));
        assert_eq!(
            RpcWorkerPool::get_metrics_key_resolver(&backend)(42),
            backend.get_metrics_key_resolver()(42)
        );
        let caller = std::thread::current().id();
        for (kind, priority, id) in [
            (RpcTaskType::ServerDecode, CommandPri::Low, Some(99)),
            (RpcTaskType::ServerEncode, CommandPri::High, None),
        ] {
            let (tx, rx) = mpsc::channel();
            RpcWorkerPool::spawn(&backend, 42, kind, priority, id, None, async move {
                tx.send((
                    std::thread::current().id(),
                    tikv_util::task_reschedule::is_reschedule_context_active(),
                    tracker::get_tls_tracker_token(),
                ))
                .unwrap();
            })
            .unwrap();
            let (worker, context, token) = rx.recv_timeout(Duration::from_secs(5)).unwrap();
            assert_ne!(worker, caller);
            assert!(context);
            assert_eq!(token, tracker::INVALID_TRACKER_TOKEN);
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
            .find(|family| family.get_name() == RPC_WORKER_POLL_CPU_METRIC)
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
        for (task_type, metric_type, fair_cpu_type, is_codec) in [
            (
                RpcTaskType::StreamRecv,
                RpcTaskMetricType::StreamRecv,
                FairCpuTaskType::RpcBatchCommandsStream,
                false,
            ),
            (
                RpcTaskType::StreamSend,
                RpcTaskMetricType::StreamSend,
                FairCpuTaskType::RpcBatchCommandsStream,
                false,
            ),
            (
                RpcTaskType::ServerDecode,
                RpcTaskMetricType::ServerDecode,
                FairCpuTaskType::Codec,
                true,
            ),
            (
                RpcTaskType::ServerEncode,
                RpcTaskMetricType::ServerEncode,
                FairCpuTaskType::Codec,
                true,
            ),
        ] {
            assert_eq!(task_type.metric_type(), metric_type);
            assert_eq!(task_type.fair_cpu_task_type(), fair_cpu_type);
            assert_eq!(task_type.is_codec_task_type(), is_codec);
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
        let handle = RpcWorkerPoolHandle::new(pool.handle(), &Default::default());

        for task_type in [RpcTaskType::StreamRecv, RpcTaskType::StreamSend] {
            let (done_tx, done_rx) = mpsc::channel();
            handle
                .spawn(
                    TEST_KEYSPACE_ID,
                    task_type,
                    CommandPri::Normal,
                    None,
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
        let rpc_pool = RpcWorkerPoolHandle::new(pool.handle(), &Default::default());

        let (done_tx, done_rx) = mpsc::channel();
        rpc_pool
            .spawn(
                61,
                RpcTaskType::StreamRecv,
                CommandPri::Normal,
                None,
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
        let rpc_pool = RpcWorkerPoolHandle::new(pool.handle(), &Default::default());

        for task_type in [RpcTaskType::StreamRecv, RpcTaskType::StreamSend] {
            let (observed_tx, observed_rx) = mpsc::channel();
            rpc_pool
                .spawn(
                    TEST_KEYSPACE_ID,
                    task_type,
                    CommandPri::Normal,
                    None,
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
        let rpc_pool = RpcWorkerPoolHandle::new(read_pool.clone(), &Default::default());

        // Keep one long-lived RPC task pending in the keyspace. It must not
        // consume the single read-task permit or running-task slot.
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = oneshot::channel();
        rpc_pool
            .spawn(
                TEST_KEYSPACE_ID,
                RpcTaskType::StreamRecv,
                CommandPri::Normal,
                None,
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
        let rpc_pool = RpcWorkerPoolHandle::new(read_pool.clone(), &Default::default());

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
            None,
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
        let rpc_pool = RpcWorkerPoolHandle::new(read_pool, &Default::default());
        assert_eq!(manager.global_available(), GLOBAL_CPU_US);

        let (finished_tx, finished_rx) = mpsc::channel();
        rpc_pool
            .spawn(
                KEYSPACE_ID,
                RpcTaskType::StreamRecv,
                CommandPri::Normal,
                None,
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
        let rpc_pool = RpcWorkerPoolHandle::new(pool.handle(), &Default::default());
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
            None,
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
        let rpc_pool = RpcWorkerPoolHandle::new(pool.handle(), &Default::default());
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
                None,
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
                None,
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
        let rpc_pool = RpcWorkerPoolHandle::new(pool.handle(), &Default::default());

        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let (finished_tx, finished_rx) = mpsc::channel();
        rpc_pool
            .spawn(
                NOISY_KEYSPACE_ID,
                RpcTaskType::StreamRecv,
                CommandPri::Normal,
                None,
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
                None,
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
                None,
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
        let rpc_pool = RpcWorkerPoolHandle::new(pool.handle(), &Default::default());

        let (first_started_tx, first_started_rx) = mpsc::channel();
        let (resume_first_tx, resume_first_rx) = oneshot::channel();
        let (observed_tx, observed_rx) = mpsc::channel();
        let first_observed_tx = observed_tx.clone();
        rpc_pool
            .spawn(
                TEST_KEYSPACE_ID,
                RpcTaskType::StreamRecv,
                CommandPri::Normal,
                None,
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
                None,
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
