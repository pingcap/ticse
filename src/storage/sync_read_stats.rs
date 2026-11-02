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

use std::{
    cell::RefCell,
    mem,
    sync::{Arc, Weak},
    time::{Duration, Instant},
};

use collections::HashMap;
use parking_lot::Mutex;
use raftstore::store::{FlowStatsReporter, ReadStats, util::build_key_range};
use tikv_util::worker::Worker;
use txn_types::Key;

use super::kv::Statistics;

const REPORT_INTERVAL: Duration = Duration::from_secs(1);

thread_local! {
    // Each reporter has a separate buffer on each execution thread. A weak
    // owner prevents a long-lived RPC thread from retaining a stopped reporter.
    static BUFFERS: RefCell<ThreadBuffers> = RefCell::default();
}

#[derive(Default)]
struct ThreadBuffers {
    // A caller thread normally serves one Storage reporter. Keep that buffer
    // directly accessible without hashing on every Get.
    current: Option<CachedBuffer>,
    others: HashMap<usize, CachedBuffer>,
}

struct CachedBuffer {
    owner: Weak<Collector>,
    buffer: Arc<Mutex<ReadWindow>>,
}

impl ThreadBuffers {
    #[cold]
    fn select(&mut self, collector: &Arc<Collector>) {
        if let Some(previous) = self
            .current
            .take()
            .filter(|cached| cached.owner.strong_count() != 0)
        {
            self.others
                .insert(previous.owner.as_ptr() as usize, previous);
        }
        self.others
            .retain(|_, cached| cached.owner.strong_count() != 0);
        let id = Arc::as_ptr(collector) as usize;
        let cached = self.others.remove(&id).unwrap_or_else(|| {
            let mut registry = collector.registry.lock();
            // Include the current collector window even when this execution
            // thread first reports just before the next tick.
            let buffer = Arc::new(Mutex::new(ReadWindow::new(registry.start)));
            registry.buffers.push(buffer.clone());
            CachedBuffer {
                owner: Arc::downgrade(collector),
                buffer,
            }
        });
        self.current = Some(cached);
    }
}

struct ReadWindow {
    stats: ReadStats,
    start: Instant,
}

impl ReadWindow {
    fn new(start: Instant) -> Self {
        Self {
            stats: ReadStats::default(),
            start,
        }
    }

    fn take(&mut self, now: Instant) -> Option<(ReadStats, Duration)> {
        let interval = now.saturating_duration_since(self.start);
        if interval.is_zero() {
            return None;
        }
        // Advance empty windows too, so an idle period does not dilute the
        // first observation after the thread becomes active again.
        self.start = now;
        if self.stats.is_empty() {
            return None;
        }
        Some((mem::take(&mut self.stats), interval))
    }
}

struct BufferRegistry {
    buffers: Vec<Arc<Mutex<ReadWindow>>>,
    start: Instant,
}

struct Collector {
    registry: Mutex<BufferRegistry>,
    report: Box<dyn Fn(ReadStats) + Send + Sync>,
}

impl Collector {
    fn flush(&self) {
        let mut reports = Vec::new();
        {
            let mut registry = self.registry.lock();
            registry.buffers.retain(|buffer| {
                // Only swapping the map and its time boundary holds up a
                // producer. Rate normalization and reporting happen below.
                let (report, retain) = {
                    let mut window = buffer.lock();
                    let report = window.take(Instant::now());
                    // The registry is the sole owner after the producer thread
                    // exits. Drain its final observations before removing it.
                    let retain = Arc::strong_count(buffer) > 1 || !window.stats.is_empty();
                    (report, retain)
                };
                if let Some(report) = report {
                    reports.push(report);
                }
                retain
            });
            registry.start = Instant::now();
        }
        for (mut stats, interval) in reports {
            stats.set_report_interval(interval);
            (self.report)(stats);
        }
    }
}

/// Batches caller-thread Get observations without requiring another request
/// to flush them. Clones of Storage share one reporter and timer worker.
pub(super) struct SyncReadStatsReporter {
    collector: Arc<Collector>,
    worker: Worker,
}

impl SyncReadStatsReporter {
    /// Starts the periodic collector shared by this Storage's clones.
    pub fn new<R: FlowStatsReporter>(reporter: R) -> Self {
        Self::with_interval(reporter, REPORT_INTERVAL)
    }

    fn with_interval<R: FlowStatsReporter>(reporter: R, interval: Duration) -> Self {
        let collector = Arc::new(Collector {
            registry: Mutex::new(BufferRegistry {
                buffers: Vec::new(),
                start: Instant::now(),
            }),
            report: Box::new(move |stats| reporter.report_read_stats(stats)),
        });
        let worker = Worker::new("sync-read-stats");
        // Timer wakers can outlive a stopped worker. Keep the reporting sink
        // owned by Storage so shutdown releases it after the final flush.
        let timer_collector = Arc::downgrade(&collector);
        worker.spawn_interval_task_with_delay(interval, interval, move || {
            if let Some(collector) = timer_collector.upgrade() {
                collector.flush();
            }
        });
        Self { collector, worker }
    }

    /// Commits one complete observation on the thread that executed the read.
    /// Snapshot failures have no flow, but retain the existing attempted-query
    /// accounting. Caller-thread bucket reporting remains disabled.
    #[inline]
    pub fn record_get(
        &self,
        region_id: u64,
        key: &Key,
        sample_range: bool,
        statistics: Option<&Statistics>,
    ) {
        let range =
            sample_range.then(|| build_key_range(key.as_encoded(), key.as_encoded(), false));
        BUFFERS.with(|buffers| {
            let mut buffers = buffers.borrow_mut();
            if buffers
                .current
                .as_ref()
                .is_none_or(|cached| cached.owner.as_ptr() != Arc::as_ptr(&self.collector))
            {
                buffers.select(&self.collector);
            }
            let mut window = buffers.current.as_ref().unwrap().buffer.lock();
            window.stats.add_get(
                region_id,
                range,
                statistics.map(|stats| (&stats.write.flow_stats, &stats.data.flow_stats)),
            );
        });
    }
}

impl Drop for SyncReadStatsReporter {
    fn drop(&mut self) {
        // Stop and join the timer before the final flush, so there is only one
        // consumer and the reporter stays alive until all batches are handed off.
        self.worker.stop();
        self.collector.flush();
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{Barrier, mpsc},
        thread,
    };

    use kvproto::pdpb::QueryKind;
    use raftstore::store::WriteStats;

    use super::*;

    #[derive(Clone)]
    struct Reporter(mpsc::Sender<ReadStats>);

    impl FlowStatsReporter for Reporter {
        fn report_read_stats(&self, stats: ReadStats) {
            let _ = self.0.send(stats);
        }

        fn report_write_stats(&self, _: WriteStats) {}
    }

    fn new_reporter(interval: Duration) -> (SyncReadStatsReporter, mpsc::Receiver<ReadStats>) {
        let (tx, rx) = mpsc::channel();
        (
            SyncReadStatsReporter::with_interval(Reporter(tx), interval),
            rx,
        )
    }

    fn statistics() -> Statistics {
        let mut stats = Statistics::default();
        stats.write.flow_stats.read_keys = 1;
        stats.write.flow_stats.read_bytes = 128;
        stats.data.flow_stats.read_keys = 2;
        stats.data.flow_stats.read_bytes = 256;
        stats
    }

    #[test]
    fn test_reports_single_get_without_another_request() {
        let (reporter, rx) = new_reporter(Duration::from_millis(20));
        reporter.record_get(42, &Key::from_raw(b"a"), false, Some(&statistics()));
        let stats = rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let region = &stats.region_infos[&42];
        assert_eq!(region.query_stats.get_read_query_num(), 1);
        assert_eq!(region.flow.read_keys, 3);
        assert_eq!(region.flow.read_bytes, 384);
        assert!(region.key_ranges.is_empty());
        assert!(stats.region_buckets.is_empty());
        assert_eq!(
            rx.recv_timeout(Duration::from_millis(60)).unwrap_err(),
            mpsc::RecvTimeoutError::Timeout
        );
    }

    #[test]
    fn test_concurrent_flush_keeps_complete_observations() {
        const THREADS: usize = 4;
        const GETS: usize = 2_000;
        let (reporter, rx) = new_reporter(Duration::from_secs(60));
        let reporter = Arc::new(reporter);
        let barrier = Arc::new(Barrier::new(THREADS + 1));
        let handles: Vec<_> = (0..THREADS)
            .map(|i| {
                let reporter = reporter.clone();
                let barrier = barrier.clone();
                thread::spawn(move || {
                    let key = Key::from_raw(b"a");
                    let statistics = statistics();
                    barrier.wait();
                    for _ in 0..GETS {
                        reporter.record_get(i as u64, &key, i % 2 == 0, Some(&statistics));
                    }
                })
            })
            .collect();
        barrier.wait();
        while handles.iter().any(|handle| !handle.is_finished()) {
            reporter.collector.flush();
            thread::yield_now();
        }
        for handle in handles {
            handle.join().unwrap();
        }
        reporter.collector.flush();
        let mut total = 0;
        for stats in rx.try_iter() {
            for (region_id, region) in &stats.region_infos {
                let queries = region.query_stats.get_read_query_num();
                assert_eq!(!region.key_ranges.is_empty(), region_id % 2 == 0);
                assert_eq!(region.flow.read_keys as u64, queries * 3);
                assert_eq!(region.flow.read_bytes as u64, queries * 384);
                total += queries;
            }
        }
        assert_eq!(total, (THREADS * GETS) as u64);
        assert!(reporter.collector.registry.lock().buffers.is_empty());
    }

    #[test]
    fn test_shutdown_flushes_remaining_observations() {
        let (reporter, rx) = new_reporter(Duration::from_secs(60));
        reporter.record_get(42, &Key::from_raw(b"a"), true, None);
        drop(reporter);
        let stats = rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let region = &stats.region_infos[&42];
        assert_eq!(region.query_stats.get_read_query_num(), 1);
        assert_eq!(region.flow.read_bytes, 0);
        assert_eq!(region.key_ranges.len(), 1);
        assert_eq!(rx.try_recv().unwrap_err(), mpsc::TryRecvError::Disconnected);
    }

    #[test]
    fn test_reporters_on_same_thread_do_not_mix_observations() {
        let (first, first_rx) = new_reporter(Duration::from_secs(60));
        let (second, second_rx) = new_reporter(Duration::from_secs(60));
        let key = Key::from_raw(b"a");
        first.record_get(1, &key, false, Some(&statistics()));
        second.record_get(2, &key, false, None);
        first.record_get(1, &key, false, Some(&statistics()));
        assert_eq!(first.collector.registry.lock().buffers.len(), 1);
        assert_eq!(second.collector.registry.lock().buffers.len(), 1);
        drop(first);
        drop(second);
        let first = first_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let second = second_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(first.region_infos.len(), 1);
        assert_eq!(second.region_infos.len(), 1);
        assert_eq!(first.region_infos[&1].query_stats.get_read_query_num(), 2);
        assert_eq!(first.region_infos[&1].flow.read_bytes, 768);
        assert_eq!(second.region_infos[&2].flow.read_bytes, 0);
    }

    #[test]
    fn test_empty_and_zero_length_windows() {
        let mut window = ReadWindow::new(Instant::now());
        let start = window.start;
        window.stats.add_query_count(42, QueryKind::Get, 1);
        assert!(window.take(start).is_none());
        let (stats, interval) = window.take(start + Duration::from_secs(1)).unwrap();
        assert_eq!(stats.region_infos[&42].query_stats.get_read_query_num(), 1);
        assert_eq!(interval, Duration::from_secs(1));
        assert!(window.take(start + Duration::from_secs(10)).is_none());
        window.stats.add_query_count(42, QueryKind::Get, 1);
        let (_, interval) = window.take(start + Duration::from_secs(11)).unwrap();
        assert_eq!(interval, Duration::from_secs(1));
    }

    #[test]
    fn test_late_registration_uses_current_reporting_window() {
        let (reporter, rx) = new_reporter(Duration::from_secs(60));
        let start = Instant::now() - Duration::from_secs(1);
        reporter.collector.registry.lock().start = start;
        reporter.record_get(42, &Key::from_raw(b"a"), false, None);
        assert_eq!(
            reporter.collector.registry.lock().buffers[0].lock().start,
            start
        );
        reporter.collector.flush();
        let stats = rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(stats.region_infos[&42].get_read_qps() <= 1);
    }
}
