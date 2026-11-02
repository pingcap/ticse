// Copyright 2026 PingCAP, Inc.

//! Keyspace-fair RPC task submission backed by the storage read pool.

use std::{
    future::Future,
    sync::{Arc, Weak},
};

use kvproto::kvrpcpb::CommandPri;
use rand::prelude::*;
pub use tikv_util::yatp_pool::RpcTaskMetricType;
use tikv_util::yatp_pool::{KeyspaceInnerMetricsHandle, KeyspaceMetrics, KeyspaceMetricsKey};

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
    keyspace_metrics: Option<Arc<KeyspaceMetrics>>,
    read_pool: ReadPoolHandle,
    keyspace_id: u32,
    task_type: RpcTaskMetricType,
    cached: Option<(KeyspaceMetricsKey, Weak<KeyspaceInnerMetricsHandle>)>,
}

impl YatpPollEventTracker for RpcPollCpuObserver {
    fn on_poll_start(&mut self, _profile: &TaskDispatchProfile) {}

    fn on_poll_end(&mut self, _task_finished: bool, profile: &TaskPollProfile) {
        let Some(keyspace_metrics) = &self.keyspace_metrics else {
            return;
        };

        // Resolve the metrics target per poll so a long-lived stream follows
        // active-set demotion to the shared tail lane. The handle is cached
        // only as a weak reference: it neither keeps the keyspace alive while
        // the stream is suspended nor pins it to a stale metrics target.
        let metrics_key = self.read_pool.keyspace_metrics_key(self.keyspace_id);
        let metrics = match &self.cached {
            Some((cached_key, weak)) if *cached_key == metrics_key => weak.upgrade(),
            _ => None,
        };
        let metrics = match metrics {
            Some(metrics) => metrics,
            None => {
                let metrics = keyspace_metrics.get_keyspace_metrics(metrics_key);
                self.cached = Some((metrics_key, Arc::downgrade(&metrics)));
                metrics
            }
        };
        metrics.observe_rpc_poll_cpu_duration(self.task_type, profile.cpu_time);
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
    keyspace_metrics: Option<Arc<KeyspaceMetrics>>,
}

impl RpcWorkerPoolHandle {
    /// Creates a handle that submits tasks to the given read pool.
    pub fn new(read_pool: ReadPoolHandle) -> Self {
        let keyspace_metrics = read_pool.keyspace_metrics().cloned();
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
            keyspace_metrics: self.keyspace_metrics.clone(),
            read_pool: self.read_pool.clone(),
            keyspace_id,
            task_type: task_type.metric_type(),
            cached: None,
        };
        let options = ReadPoolTaskOptions::default()
            .with_fair_cpu_admission(task_type.fair_cpu_task_type(), None)
            .without_tracker()
            .with_fixed_level()
            .with_poll_tracker_observer(Box::new(observer));
        self.read_pool
            .spawn_with_options(future, priority, keyspace_id, task_id, options)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::mpsc,
        time::{Duration, Instant},
    };

    use futures::channel::oneshot;
    use kvproto::kvrpcpb::CommandPri;
    use tikv_util::yatp_pool::{KeyspaceQueuePolicy, RpcTaskMetricType};

    use super::{RpcTaskType, RpcWorkerPoolHandle};
    use crate::{
        config::{FairnessConfig, UnifiedReadPoolConfig},
        read_pool::{FairCpuTaskType, ReadPoolError, build_keyspace_fair_read_pool},
    };

    const RPC_POLL_CPU_METRIC: &str = "tikv_yatp_pool_keyspace_rpc_poll_cpu_duration_seconds";
    const TEST_KEYSPACE_ID: u32 = 0;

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
        let keyspace_label = keyspace_id.to_string();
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
                        && matches("keyspace_id", &keyspace_label)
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
    fn test_spawn_reports_keyspace_full_rejection() {
        let pool_name = "test-rpc-worker-pool-keyspace-full";
        let pool = build_keyspace_fair_read_pool(
            pool_name,
            &test_read_pool_config(1),
            KeyspaceQueuePolicy::Multilevel,
        );
        let read_pool = pool.handle();
        let rpc_pool = RpcWorkerPoolHandle::new(read_pool.clone());

        // Occupy the only permit of this keyspace with a task that stays
        // pending until the test releases it.
        let (release_tx, release_rx) = oneshot::channel();
        let (done_tx, done_rx) = mpsc::channel();
        read_pool
            .spawn(
                async move {
                    let _ = release_rx.await;
                    let _ = done_tx.send(());
                },
                CommandPri::Normal,
                TEST_KEYSPACE_ID,
                1,
            )
            .unwrap();

        let err = rpc_pool
            .spawn(
                TEST_KEYSPACE_ID,
                RpcTaskType::StreamRecv,
                CommandPri::Normal,
                async {},
            )
            .unwrap_err();
        assert!(
            matches!(err, ReadPoolError::UnifiedReadPoolFull),
            "unexpected rejection: {:?}",
            err
        );

        release_tx.send(()).unwrap();
        done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("pending read-pool task did not finish");
    }
}
