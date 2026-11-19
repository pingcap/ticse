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
    sync::{Arc, atomic::AtomicBool},
    time::{Duration, Instant},
};

use parking_lot::Mutex;
use prometheus::{
    Gauge, GaugeVec, IntCounterVec, IntGauge, register_gauge, register_gauge_vec,
    register_int_counter_vec, register_int_gauge,
};

const SLOW_WAIT: Duration = Duration::from_millis(50);
const PHASES: [&str; 2] = ["first", "resume"];

pub(super) static ENABLED: AtomicBool = AtomicBool::new(false);

#[derive(Clone, Copy, Default)]
pub(super) struct DispatchWait {
    count: u64,
    measured: u64,
    slow: u64,
    pub(super) max: Option<Duration>,
}

impl DispatchWait {
    fn record(&mut self, wait: Option<Duration>) {
        self.count += 1;
        if let Some(wait) = wait {
            self.measured += 1;
            self.slow += u64::from(wait > SLOW_WAIT);
            self.max = self.max.max(Some(wait));
        }
    }

    fn merge(&mut self, other: Self) {
        self.count += other.count;
        self.measured += other.measured;
        self.slow += other.slow;
        self.max = self.max.max(other.max);
    }
}

#[derive(Default)]
pub(super) struct WorkerDispatch {
    started_at: Option<Instant>,
    waits: [DispatchWait; PHASES.len()],
}

impl WorkerDispatch {
    pub(super) fn record(&mut self, first: bool, wait: Option<Duration>) {
        self.waits[usize::from(!first)].record(wait);
    }
}

#[derive(Default)]
pub(super) struct DispatchSample {
    pub(super) in_flight: Option<i64>,
    pub(super) waits: [DispatchWait; PHASES.len()],
    active: i64,
    oldest: Option<Instant>,
}

impl DispatchSample {
    pub(super) fn merge_worker(&mut self, now: Instant, worker: &mut WorkerDispatch) {
        self.retire_worker(worker);
        // A worker can start a dispatch while the sampler is visiting others.
        if let Some(start) = worker.started_at.filter(|start| *start <= now) {
            self.active += 1;
            self.oldest = Some(self.oldest.map_or(start, |old| start.min(old)));
        }
    }

    pub(super) fn retire_worker(&mut self, worker: &mut WorkerDispatch) {
        for (total, worker) in self.waits.iter_mut().zip(&mut worker.waits) {
            total.merge(std::mem::take(worker));
        }
    }

    pub(super) fn publish(&self, now: Instant, peaks: [Option<Duration>; PHASES.len()]) {
        let Some(in_flight) = self.in_flight else {
            return;
        };
        READ_POOL_TASKS.set(in_flight);
        ACTIVE_WORKERS.set(self.active);
        OLDEST_DISPATCH.set(
            self.oldest
                .map_or(f64::NAN, |start| now.duration_since(start).as_secs_f64()),
        );
        for (index, phase) in PHASES.iter().enumerate() {
            let wait = self.waits[index];
            let labels = &[*phase];
            DISPATCHES.with_label_values(labels).inc_by(wait.count);
            MEASURED.with_label_values(labels).inc_by(wait.measured);
            SLOW.with_label_values(labels).inc_by(wait.slow);
            MAX_WAIT
                .with_label_values(labels)
                .set(seconds_or_nan(wait.max));
            PEAK_WAIT
                .with_label_values(labels)
                .set(seconds_or_nan(peaks[index]));
        }
    }
}

fn seconds_or_nan(value: Option<Duration>) -> f64 {
    value.map_or(f64::NAN, |duration| duration.as_secs_f64())
}

/// Marks a worker as occupied across the entire YATP dispatch, including any
/// immediate repolls and synchronous waits inside the task.
pub(crate) struct ActiveDispatch(Arc<Mutex<WorkerDispatch>>);

impl ActiveDispatch {
    pub(super) fn start(state: &Arc<Mutex<WorkerDispatch>>, now: Instant) -> Self {
        state.lock().started_at = Some(now);
        Self(Arc::clone(state))
    }
}

impl Drop for ActiveDispatch {
    fn drop(&mut self) {
        self.0.lock().started_at = None;
    }
}

lazy_static::lazy_static! {
    static ref READ_POOL_TASKS: IntGauge = register_int_gauge!(
        "tikv_read_pool_sample_in_flight_tasks",
        "Tracked in-flight tasks at the latest CPU sampling boundary."
    ).unwrap();
    static ref ACTIVE_WORKERS: IntGauge = register_int_gauge!(
        "tikv_read_pool_dispatching_workers",
        "Workers inside a YATP dispatch at the latest CPU sampling boundary."
    ).unwrap();
    static ref OLDEST_DISPATCH: Gauge = register_gauge!(
        "tikv_read_pool_oldest_active_dispatch_seconds",
        "Wall time since the oldest dispatch that was active at the latest sample."
    ).unwrap();
    static ref DISPATCHES: IntCounterVec = register_int_counter_vec!(
        "tikv_read_pool_dispatches_total",
        "Read pool YATP dispatches, excluding immediate repolls.",
        &["phase"]
    ).unwrap();
    static ref MEASURED: IntCounterVec = register_int_counter_vec!(
        "tikv_read_pool_dispatch_wait_samples_total",
        "Read pool YATP dispatches with a known enqueue timestamp.",
        &["phase"]
    ).unwrap();
    static ref SLOW: IntCounterVec = register_int_counter_vec!(
        "tikv_read_pool_slow_dispatches_total",
        "Read pool YATP dispatches that waited more than 50 ms.",
        &["phase"]
    ).unwrap();
    static ref MAX_WAIT: GaugeVec = register_gauge_vec!(
        "tikv_read_pool_dispatch_wait_max_seconds",
        "Maximum measured enqueue-to-dispatch wait in the latest sampling interval.",
        &["phase"]
    ).unwrap();
    static ref PEAK_WAIT: GaugeVec = register_gauge_vec!(
        "tikv_read_pool_dispatch_wait_peak_seconds",
        "Maximum measured enqueue-to-dispatch wait over the last 60 seconds.",
        &["phase"]
    ).unwrap();
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    use super::*;

    #[test]
    fn dispatch_wait_ranges_and_active_workers_survive_window_rollover() {
        let state = Arc::new(Mutex::new(WorkerDispatch::default()));
        let start = Instant::now();
        let guard = ActiveDispatch::start(&state, start);
        state.lock().record(true, Some(Duration::ZERO));
        state.lock().record(false, Some(Duration::from_millis(547)));
        state.lock().record(false, None);

        let mut sample = DispatchSample::default();
        sample.merge_worker(start + Duration::from_secs(1), &mut state.lock());
        assert_eq!(sample.active, 1);
        assert_eq!(sample.oldest, Some(start));
        let [first, resume] = sample.waits;
        assert_eq!(
            (first.count, first.measured, first.slow, first.max),
            (1, 1, 0, Some(Duration::ZERO))
        );
        assert_eq!(
            (resume.count, resume.measured, resume.slow, resume.max),
            (2, 1, 1, Some(Duration::from_millis(547)))
        );

        drop(guard);
        let mut next = DispatchSample::default();
        next.merge_worker(start + Duration::from_secs(2), &mut state.lock());
        assert_eq!(next.active, 0);
        assert!(
            next.waits
                .iter()
                .all(|wait| wait.count == 0 && wait.max.is_none())
        );
    }

    #[test]
    fn yatp_dispatch_samples_wait_and_skips_immediate_repolls() {
        use std::{future::poll_fn, sync::mpsc, task::Poll, thread};

        use yatp::{
            queue::Extras,
            task::future::{TaskCell, yield_to_scheduler},
        };

        use crate::{
            metrics::worker_cpu::{
                WorkerPool, enable_read_pool_dispatch_sampling, linux::current_worker_dispatch,
                register_worker, unregister_worker,
            },
            yatp_pool::{DefaultTicker, YatpDispatchContext, YatpPoolBuilder},
        };

        let timeout = Duration::from_secs(5);
        enable_read_pool_dispatch_sampling();
        for fair in [false, true] {
            let (state_tx, state_rx) = mpsc::channel();
            let mut builder = YatpPoolBuilder::new(DefaultTicker);
            builder
                .name_prefix("dispatch-sampling-test")
                .thread_count(1, 1, 1)
                .after_start(move || {
                    register_worker(WorkerPool::Read);
                    state_tx.send(current_worker_dispatch()).unwrap();
                })
                .before_stop(unregister_worker);
            let pool = if fair {
                builder.build_keyspace_fair_pool(None).0
            } else {
                builder.build_multi_level_pool()
            };
            let state = state_rx.recv_timeout(timeout).unwrap();
            let remote = pool.remote();
            let (blocker_tx, blocker_rx) = mpsc::channel();
            let (release_tx, release_rx) = mpsc::channel();
            let (done_tx, done_rx) = mpsc::channel();
            remote.spawn(TaskCell::new(
                async move {
                    blocker_tx.send(()).unwrap();
                    release_rx.recv_timeout(timeout).unwrap();
                },
                Extras::new_multilevel(1, None),
            ));
            blocker_rx.recv_timeout(timeout).unwrap();
            let mut occupied = DispatchSample::default();
            occupied.merge_worker(Instant::now(), &mut state.lock());
            assert_eq!(occupied.active, 1);

            remote.spawn(TaskCell::new(
                async move {
                    let mut first_poll = true;
                    poll_fn(|cx| {
                        YatpDispatchContext::with_tls(|ctx| {
                            ctx.unwrap().observe_read_pool_wait(first_poll);
                        });
                        if std::mem::replace(&mut first_poll, false) {
                            cx.waker().wake_by_ref();
                            Poll::Pending
                        } else {
                            Poll::Ready(())
                        }
                    })
                    .await;
                    yield_to_scheduler().await;
                    YatpDispatchContext::with_tls(|ctx| {
                        ctx.unwrap().observe_read_pool_wait(false);
                    });
                    done_tx.send(()).unwrap();
                },
                Extras::new_multilevel(2, None),
            ));
            thread::sleep(SLOW_WAIT + Duration::from_millis(10));
            release_tx.send(()).unwrap();
            done_rx.recv_timeout(timeout).unwrap();

            let mut sample = DispatchSample::default();
            sample.merge_worker(Instant::now(), &mut state.lock());
            let [first, resume] = sample.waits;
            assert_eq!((first.count, first.measured, first.slow), (1, 1, 1));
            assert!(first.max.unwrap() > SLOW_WAIT);
            assert_eq!((resume.count, resume.measured), (1, 1));
        }
    }

    #[test]
    fn unwinding_a_dispatch_clears_worker_occupancy() {
        let state = Arc::new(Mutex::new(WorkerDispatch::default()));
        let result = catch_unwind(AssertUnwindSafe(|| {
            let _guard = ActiveDispatch::start(&state, Instant::now());
            panic!("simulate unwind in a task");
        }));
        assert!(result.is_err());
        assert!(state.lock().started_at.is_none());
    }
}
