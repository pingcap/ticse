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

use super::*;

struct CodecGuardMetrics {
    pool_name: String,
    handle: Arc<KeyspaceInnerMetricsHandle>,
}

impl CodecGuardMetrics {
    fn new() -> Self {
        // Separate labels keep these tests independent when run in parallel.
        static NEXT_ID: AtomicUsize = AtomicUsize::new(0);
        let pool_name = format!(
            "test-codec-guard-{}",
            NEXT_ID.fetch_add(1, Ordering::Relaxed)
        );
        let handle = create_keyspace_metrics(&pool_name)
            .get_keyspace_metrics(KeyspaceMetricsKey::Keyspace(42));
        Self { pool_name, handle }
    }

    fn samples(&self, name: &str, task: Option<RpcTaskMetricType>) -> (u64, f64) {
        prometheus::gather()
            .into_iter()
            .find(|family| family.get_name() == name)
            .and_then(|family| {
                family.get_metric().iter().find_map(|metric| {
                    let matches = |key: &str, value: &str| {
                        metric
                            .get_label()
                            .iter()
                            .any(|label| label.get_name() == key && label.get_value() == value)
                    };
                    (matches("name", &self.pool_name)
                        && matches("keyspace_id", "42")
                        && task.is_none_or(|task| matches("type", task.label())))
                    .then(|| {
                        let histogram = metric.get_histogram();
                        (histogram.get_sample_count(), histogram.get_sample_sum())
                    })
                })
            })
            .unwrap_or_default()
    }

    fn assert_waits(&self, count: u64) {
        assert_eq!(
            self.samples(
                "tikv_rpc_worker_heavy_codec_permit_wait_duration_seconds",
                None
            )
            .0,
            count,
            "{}: completed permit waits",
            self.pool_name,
        );
    }

    fn assert_bytes(&self, task: RpcTaskMetricType, count: u64, bytes: f64) {
        assert_eq!(
            self.samples("tikv_rpc_worker_heavy_codec_bytes", Some(task)),
            (count, bytes),
            "{}: {} bytes",
            self.pool_name,
            task.label(),
        );
    }

    fn assert_untouched(&self) {
        self.assert_waits(0);
        for task in [
            RpcTaskMetricType::ServerDecode,
            RpcTaskMetricType::ServerEncode,
        ] {
            self.assert_bytes(task, 0, 0.0);
        }
    }

    fn assert_processed(&self, task: RpcTaskMetricType, bytes: usize, waits: u64) {
        self.assert_waits(waits);
        for kind in [
            RpcTaskMetricType::ServerDecode,
            RpcTaskMetricType::ServerEncode,
        ] {
            let (count, sum) = if kind == task {
                (1, bytes as f64)
            } else {
                (0, 0.0)
            };
            self.assert_bytes(kind, count, sum);
        }
    }
}

#[test]
fn test_codec_guard_returns_result_without_a_collector() {
    for (task, metric) in [
        (RpcTaskType::ServerDecode, RpcTaskMetricType::ServerDecode),
        (RpcTaskType::ServerEncode, RpcTaskMetricType::ServerEncode),
    ] {
        for bytes in [0, 8] {
            let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
            let metrics = CodecGuardMetrics::new();
            let guard = CodecGuard::new(
                task,
                7,
                semaphore.clone(),
                None,
                Some(metrics.handle.clone()),
            );
            assert!(!guard.is_async());
            let result = guard
                .codec(None, |input| {
                    assert_eq!(semaphore.in_use(), 1);
                    metrics.assert_untouched();
                    (input * 2, bytes)
                })
                .now_or_never()
                .unwrap()
                .unwrap();
            assert_eq!(result, Some((14, bytes)));
            assert_eq!(semaphore.in_use(), 0);
            assert_eq!(semaphore.waiting(), 0);
            metrics.assert_processed(metric, bytes, 0);
        }
    }
}

#[test]
fn test_codec_guard_sends_one_result_to_its_collector() {
    for (task, metric) in [
        (RpcTaskType::ServerDecode, RpcTaskMetricType::ServerDecode),
        (RpcTaskType::ServerEncode, RpcTaskMetricType::ServerEncode),
    ] {
        for bytes in [0, 8] {
            let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
            let metrics = CodecGuardMetrics::new();
            let (tx, mut rx) = unbounded_channel();
            let guard = CodecGuard::new(
                task,
                7,
                semaphore.clone(),
                Some(tx),
                Some(metrics.handle.clone()),
            );
            assert!(guard.is_async());
            let result = guard
                .codec(None, |input| {
                    assert_eq!(semaphore.in_use(), 1);
                    metrics.assert_untouched();
                    (input * 2, bytes)
                })
                .now_or_never()
                .unwrap()
                .unwrap();
            assert!(result.is_none());
            assert_eq!(rx.try_recv().unwrap().unwrap(), (14, bytes));
            assert!(matches!(rx.try_recv(), Err(TryRecvError::Disconnected)));
            assert_eq!(semaphore.in_use(), 0);
            metrics.assert_processed(metric, bytes, 0);
        }
    }
}

#[test]
fn test_codec_guard_waits_for_capacity_then_delivers_result() {
    for with_collector in [false, true] {
        let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
        let (held, _) = semaphore.acquire().now_or_never().unwrap();
        let metrics = CodecGuardMetrics::new();
        let calls = AtomicUsize::new(0);
        let (tx, mut rx) = unbounded_channel();
        let guard = CodecGuard::new(
            RpcTaskType::ServerDecode,
            7,
            semaphore.clone(),
            with_collector.then_some(tx),
            Some(metrics.handle.clone()),
        );
        let mut codec = Box::pin(guard.codec(None, |input| {
            calls.fetch_add(1, Ordering::Relaxed);
            assert_eq!(semaphore.in_use(), 1);
            metrics.assert_waits(1);
            metrics.assert_bytes(RpcTaskMetricType::ServerDecode, 0, 0.0);
            (input * 2, 8)
        }));
        assert!(codec.as_mut().now_or_never().is_none());
        assert!(codec.as_mut().now_or_never().is_none());
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        assert_eq!(semaphore.waiting(), 1);
        metrics.assert_untouched();

        drop(held);
        let result = codec.as_mut().now_or_never().unwrap().unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        if with_collector {
            assert!(result.is_none());
            assert_eq!(rx.try_recv().unwrap().unwrap(), (14, 8));
        } else {
            assert_eq!(result, Some((14, 8)));
        }
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Disconnected)));
        assert_eq!(semaphore.waiting(), 0);
        assert_eq!(semaphore.in_use(), 0);
        metrics.assert_processed(RpcTaskMetricType::ServerDecode, 8, 1);
    }
}

#[test]
fn test_codec_guard_drop_reports_cancellation_once() {
    let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
    let metrics = CodecGuardMetrics::new();
    let drops = Arc::new(AtomicUsize::new(0));
    let (tx, mut rx) = unbounded_channel();
    let guard = CodecGuard::<_, usize>::new(
        RpcTaskType::ServerDecode,
        DropSpy(drops.clone()),
        semaphore.clone(),
        Some(tx),
        Some(metrics.handle.clone()),
    );
    drop(guard);
    assert!(matches!(
        rx.try_recv().unwrap(),
        Err(RpcWorkerError::Cancelled(_))
    ));
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Disconnected)));
    assert_eq!(semaphore.in_use(), 0);
    assert_eq!(semaphore.waiting(), 0);
    assert_eq!(drops.load(Ordering::Relaxed), 1);
    metrics.assert_untouched();
}

#[test]
fn test_codec_guard_dropped_during_admission_releases_its_waiter() {
    for with_collector in [false, true] {
        let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
        let (held, _) = semaphore.acquire().now_or_never().unwrap();
        let metrics = CodecGuardMetrics::new();
        let drops = Arc::new(AtomicUsize::new(0));
        let (tx, mut rx) = unbounded_channel();
        let guard = CodecGuard::<_, usize>::new(
            RpcTaskType::ServerDecode,
            DropSpy(drops.clone()),
            semaphore.clone(),
            with_collector.then_some(tx),
            Some(metrics.handle.clone()),
        );
        let mut codec = Box::pin(guard.codec(None, |_| panic!("cancelled codec must not execute")));
        assert!(codec.as_mut().now_or_never().is_none());
        assert_eq!(semaphore.waiting(), 1);
        assert_eq!(drops.load(Ordering::Relaxed), 0);
        metrics.assert_untouched();

        drop(codec);
        if with_collector {
            assert!(matches!(
                rx.try_recv().unwrap(),
                Err(RpcWorkerError::Cancelled(_))
            ));
        }
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Disconnected)));
        assert_eq!(semaphore.waiting(), 0);
        assert_eq!(semaphore.in_use(), 1);
        drop(held);
        assert_eq!(semaphore.in_use(), 0);
        assert_eq!(drops.load(Ordering::Relaxed), 1);
        metrics.assert_untouched();
    }
}

#[test]
fn test_codec_guard_skips_execution_when_its_collector_closes() {
    for occupied in [false, true] {
        let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
        let metrics = CodecGuardMetrics::new();
        let drops = Arc::new(AtomicUsize::new(0));
        let held = occupied.then(|| semaphore.acquire().now_or_never().unwrap().0);
        let (tx, rx) = unbounded_channel();
        let guard = CodecGuard::<_, usize>::new(
            RpcTaskType::ServerDecode,
            DropSpy(drops.clone()),
            semaphore.clone(),
            Some(tx),
            Some(metrics.handle.clone()),
        );
        let mut codec = Box::pin(guard.codec(None, |_| panic!("closed collector must skip codec")));
        if occupied {
            assert!(codec.as_mut().now_or_never().is_none());
            assert_eq!(semaphore.waiting(), 1);
            assert_eq!(drops.load(Ordering::Relaxed), 0);
        }

        // Cover closure during a wait and closure with a ready permit.
        drop(rx);
        assert!(matches!(
            codec.as_mut().now_or_never().unwrap(),
            Err(RpcWorkerError::Cancelled(_))
        ));
        assert_eq!(semaphore.waiting(), 0);
        assert_eq!(semaphore.in_use(), usize::from(occupied));
        drop(held);
        assert_eq!(semaphore.in_use(), 0);
        assert_eq!(drops.load(Ordering::Relaxed), 1);
        metrics.assert_untouched();
    }
}

#[test]
fn test_codec_guard_remove_collector_disarms_cancellation_and_retains_input() {
    let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
    let metrics = CodecGuardMetrics::new();
    let drops = Arc::new(AtomicUsize::new(0));
    let (tx, mut rx) = unbounded_channel();
    let mut guard = CodecGuard::<_, usize>::new(
        RpcTaskType::ServerDecode,
        DropSpy(drops.clone()),
        semaphore.clone(),
        Some(tx),
        Some(metrics.handle.clone()),
    );
    guard.remove_collector();
    assert!(!guard.is_async());
    assert_eq!(drops.load(Ordering::Relaxed), 0);
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Disconnected)));
    assert_eq!(semaphore.in_use(), 0);
    assert_eq!(semaphore.waiting(), 0);
    metrics.assert_untouched();
    drop(guard);
    assert_eq!(drops.load(Ordering::Relaxed), 1);
}

#[test]
fn test_codec_guard_prefers_closure_when_a_waiting_permit_becomes_ready() {
    let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
    let (held, _) = semaphore.acquire().now_or_never().unwrap();
    let metrics = CodecGuardMetrics::new();
    let drops = Arc::new(AtomicUsize::new(0));
    let (tx, rx) = unbounded_channel();
    let guard = CodecGuard::<_, usize>::new(
        RpcTaskType::ServerDecode,
        DropSpy(drops.clone()),
        semaphore.clone(),
        Some(tx),
        Some(metrics.handle.clone()),
    );
    let mut codec = Box::pin(guard.codec(None, |_| panic!("closed collector must skip codec")));
    assert!(codec.as_mut().now_or_never().is_none());
    assert_eq!(semaphore.waiting(), 1);

    // Both branches are ready on the next poll, after admission registered a
    // waiter.
    drop(held);
    drop(rx);
    assert!(matches!(
        codec.as_mut().now_or_never().unwrap(),
        Err(RpcWorkerError::Cancelled(_))
    ));
    assert_eq!(semaphore.waiting(), 0);
    assert_eq!(semaphore.in_use(), 0);
    assert_eq!(drops.load(Ordering::Relaxed), 1);
    metrics.assert_untouched();
    let (permit, wait) = semaphore.acquire().now_or_never().unwrap();
    assert!(wait.is_none());
    drop(permit);
    assert_eq!(semaphore.in_use(), 0);
}

#[test]
fn test_codec_guard_dropped_before_poll_reports_cancellation() {
    let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
    let metrics = CodecGuardMetrics::new();
    let drops = Arc::new(AtomicUsize::new(0));
    let (tx, mut rx) = unbounded_channel();
    let guard = CodecGuard::<_, usize>::new(
        RpcTaskType::ServerDecode,
        DropSpy(drops.clone()),
        semaphore.clone(),
        Some(tx),
        Some(metrics.handle.clone()),
    );
    let codec = guard.codec(None, |_| panic!("unpolled codec must not execute"));
    assert_eq!(drops.load(Ordering::Relaxed), 0);
    drop(codec);
    assert_eq!(drops.load(Ordering::Relaxed), 1);
    assert!(matches!(
        rx.try_recv().unwrap(),
        Err(RpcWorkerError::Cancelled(_))
    ));
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Disconnected)));
    assert_eq!(semaphore.waiting(), 0);
    assert_eq!(semaphore.in_use(), 0);
    metrics.assert_untouched();
}

#[test]
fn test_codec_guard_records_processed_bytes_when_delivery_fails() {
    // A failed send drops its output synchronously while execution still owns its
    // permit.
    struct Output {
        semaphore: CodecSemaphore,
        _drop_spy: DropSpy,
    }
    impl Drop for Output {
        fn drop(&mut self) {
            assert_eq!(self.semaphore.in_use(), 1);
        }
    }

    let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
    let metrics = CodecGuardMetrics::new();
    let input_drops = Arc::new(AtomicUsize::new(0));
    let output_drops = Arc::new(AtomicUsize::new(0));
    let (tx, mut rx) = unbounded_channel();
    let guard = CodecGuard::new(
        RpcTaskType::ServerEncode,
        DropSpy(input_drops.clone()),
        semaphore.clone(),
        Some(tx),
        Some(metrics.handle.clone()),
    );
    let result = guard
        .codec(None, |input| {
            assert_eq!(semaphore.in_use(), 1);
            drop(input);
            rx.close();
            (
                Output {
                    semaphore: semaphore.clone(),
                    _drop_spy: DropSpy(output_drops.clone()),
                },
                8,
            )
        })
        .now_or_never()
        .unwrap();
    assert!(matches!(result, Err(RpcWorkerError::Cancelled(_))));
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Disconnected)));
    assert_eq!(input_drops.load(Ordering::Relaxed), 1);
    assert_eq!(output_drops.load(Ordering::Relaxed), 1);
    assert_eq!(semaphore.waiting(), 0);
    assert_eq!(semaphore.in_use(), 0);
    metrics.assert_processed(RpcTaskMetricType::ServerEncode, 8, 0);
}

#[test]
fn test_codec_guard_transfers_output_ownership_to_its_collector() {
    for receive in [false, true] {
        let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
        let input_drops = Arc::new(AtomicUsize::new(0));
        let output_drops = Arc::new(AtomicUsize::new(0));
        let (tx, mut rx) = unbounded_channel();
        let guard = CodecGuard::new(
            RpcTaskType::ServerEncode,
            DropSpy(input_drops.clone()),
            semaphore.clone(),
            Some(tx),
            None,
        );
        assert!(
            guard
                .codec(None, |input| {
                    drop(input);
                    (DropSpy(output_drops.clone()), 8)
                })
                .now_or_never()
                .unwrap()
                .unwrap()
                .is_none()
        );
        assert_eq!(input_drops.load(Ordering::Relaxed), 1);
        assert_eq!(output_drops.load(Ordering::Relaxed), 0);
        assert_eq!(semaphore.in_use(), 0);
        if receive {
            let output = rx.try_recv().unwrap().unwrap();
            drop(rx);
            assert_eq!(output_drops.load(Ordering::Relaxed), 0);
            drop(output);
        } else {
            drop(rx);
        }
        assert_eq!(output_drops.load(Ordering::Relaxed), 1);
    }
}

#[cfg(panic = "unwind")]
#[test]
fn test_codec_guard_unwinding_releases_capacity_without_recording_bytes() {
    for occupied in [false, true] {
        let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
        let held = occupied.then(|| semaphore.acquire().now_or_never().unwrap().0);
        let metrics = CodecGuardMetrics::new();
        let drops = Arc::new(AtomicUsize::new(0));
        let (tx, mut rx) = unbounded_channel();
        let guard = CodecGuard::<_, usize>::new(
            RpcTaskType::ServerDecode,
            DropSpy(drops.clone()),
            semaphore.clone(),
            Some(tx),
            Some(metrics.handle.clone()),
        );
        let mut codec = Box::pin(
            AssertUnwindSafe(guard.codec(None, |_input| {
                assert_eq!(semaphore.in_use(), 1);
                panic!("test codec panic");
            }))
            .catch_unwind(),
        );
        if occupied {
            assert!(codec.as_mut().now_or_never().is_none());
            assert_eq!(semaphore.waiting(), 1);
        }
        drop(held);
        let panic = codec
            .as_mut()
            .now_or_never()
            .unwrap()
            .expect_err("codec must panic");
        assert_eq!(panic.downcast_ref::<&str>(), Some(&"test codec panic"));
        assert_eq!(drops.load(Ordering::Relaxed), 1);
        assert_eq!(semaphore.in_use(), 0);
        assert_eq!(semaphore.waiting(), 0);
        metrics.assert_waits(u64::from(occupied));
        metrics.assert_bytes(RpcTaskMetricType::ServerDecode, 0, 0.0);
        metrics.assert_bytes(RpcTaskMetricType::ServerEncode, 0, 0.0);
        // Input was consumed before the panic, so Drop closes the channel without a
        // cancellation reply.
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Disconnected)));
    }
}
