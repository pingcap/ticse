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

use std::time::{Duration, Instant};

#[cfg(target_os = "linux")]
mod dispatch;
#[cfg(target_os = "linux")]
pub(crate) use self::dispatch::ActiveDispatch;

#[cfg(not(target_os = "linux"))]
pub(crate) struct ActiveDispatch;

/// Worker pools included in TiKV's process-wide CPU sampler.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkerPool {
    Read,
    Scheduler,
    Grpc,
}

/// Registers the current thread for CPU sampling until it exits or unregisters.
pub fn register_worker(pool: WorkerPool) {
    #[cfg(target_os = "linux")]
    linux::register_worker(pool);
    #[cfg(not(target_os = "linux"))]
    let _ = pool;
}

/// Stops sampling the current thread before its native thread identity is
/// freed.
pub fn unregister_worker() {
    #[cfg(target_os = "linux")]
    linux::unregister_worker();
}

/// Samples process and worker CPU on an existing background worker.
pub fn sample_worker_cpu(period: Duration, cpu_quota: f64, read_pool_in_flight: Option<i64>) {
    #[cfg(target_os = "linux")]
    linux::sample(period, cpu_quota, read_pool_in_flight);
    #[cfg(not(target_os = "linux"))]
    let _ = (period, cpu_quota, read_pool_in_flight);
}

/// Enables read-pool dispatch observation for this TiKV process.
pub fn enable_read_pool_dispatch_sampling() {
    #[cfg(target_os = "linux")]
    dispatch::ENABLED.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// Whether the read-pool dispatch sampler is configured for this process.
#[inline]
pub fn read_pool_dispatch_sampling_enabled() -> bool {
    #[cfg(target_os = "linux")]
    return dispatch::ENABLED.load(std::sync::atomic::Ordering::Relaxed);
    #[cfg(not(target_os = "linux"))]
    false
}

pub(crate) fn begin_read_pool_dispatch(start: Instant) -> Option<ActiveDispatch> {
    #[cfg(target_os = "linux")]
    return linux::begin_read_pool_dispatch(start);
    #[cfg(not(target_os = "linux"))]
    {
        let _ = start;
        None
    }
}

pub(crate) fn record_read_pool_dispatch(first: bool, wait: Option<Duration>) {
    #[cfg(target_os = "linux")]
    linux::record_read_pool_dispatch(first, wait);
    #[cfg(not(target_os = "linux"))]
    let _ = (first, wait);
}

#[cfg(target_os = "linux")]
mod linux {
    use std::{
        cell::RefCell,
        collections::VecDeque,
        convert::TryFrom,
        sync::{Arc, LazyLock},
        time::{Duration, Instant, SystemTime, UNIX_EPOCH},
    };

    use parking_lot::Mutex;
    use prometheus::{
        GaugeVec, HistogramVec, IntCounterVec, IntGaugeVec, register_gauge_vec,
        register_histogram_vec, register_int_counter_vec, register_int_gauge_vec,
    };

    use super::{
        WorkerPool,
        dispatch::{ActiveDispatch, DispatchSample, WorkerDispatch},
        read_pool_dispatch_sampling_enabled,
    };
    use crate::sys::cpu_time::cpu_time;

    const WINDOW: Duration = Duration::from_secs(60);
    const WORKER_CPU_BUCKETS: [f64; 14] = [
        0.01, 0.05, 0.10, 0.20, 0.30, 0.40, 0.50, 0.60, 0.75, 0.80, 0.85, 0.90, 0.95, 1.00,
    ];
    // Leave room for timer jitter after four 250 ms ticks. The maximum
    // permitted interval matches the one-second sampler's gap rule.
    const HISTOGRAM_MIN_INTERVAL: Duration = Duration::from_millis(875);
    const HISTOGRAM_MAX_INTERVAL: Duration = Duration::from_millis(1500);
    const BUSY_RATIO: f64 = 0.90;
    const SCOPE_COUNT: usize = 4;
    const PROCESS: usize = SCOPE_COUNT - 1;
    const SCOPES: [&str; SCOPE_COUNT] =
        ["unified-read-pool", "scheduler", "grpc-server", "process"];

    impl WorkerPool {
        fn index(self) -> usize {
            match self {
                Self::Read => 0,
                Self::Scheduler => 1,
                Self::Grpc => 2,
            }
        }
    }

    static SAMPLER: LazyLock<Mutex<Sampler>> = LazyLock::new(Mutex::default);

    thread_local! {
        static WORKER: RefCell<Option<Registration>> = const { RefCell::new(None) };
    }

    struct Registration {
        id: u64,
        pool: usize,
        dispatch: Option<Arc<Mutex<WorkerDispatch>>>,
    }

    impl Drop for Registration {
        fn drop(&mut self) {
            let mut sampler = SAMPLER.lock();
            sampler.workers.retain(|worker| worker.id != self.id);
            if let Some(dispatch) = &self.dispatch {
                sampler
                    .retired_dispatches
                    .retire_worker(&mut dispatch.lock());
            }
            sampler.membership_changed[self.pool] = true;
        }
    }

    pub(super) fn register_worker(pool: WorkerPool) {
        unregister_worker();
        let mut clock = 0;
        // This obtains the clock for the calling thread while it is alive. Reads
        // and deregistration are serialized so a reused TID cannot supply a delta.
        let result = unsafe { libc::pthread_getcpuclockid(libc::pthread_self(), &mut clock) };
        let dispatch =
            (pool == WorkerPool::Read).then(|| Arc::new(Mutex::new(WorkerDispatch::default())));
        let pool = pool.index();
        let id = {
            let mut sampler = SAMPLER.lock();
            let id = sampler.next_id;
            sampler.next_id += 1;
            sampler.membership_changed[pool] = true;
            sampler.workers.push(Worker {
                id,
                pool,
                clock: (result == 0).then_some(clock),
                previous: None,
                histogram_baseline: None,
                dispatch: dispatch.clone(),
            });
            id
        };
        WORKER.with(|worker| *worker.borrow_mut() = Some(Registration { id, pool, dispatch }));
    }

    pub(super) fn unregister_worker() {
        WORKER.with(|worker| drop(worker.borrow_mut().take()));
    }

    pub(super) fn begin_read_pool_dispatch(start: Instant) -> Option<ActiveDispatch> {
        if !read_pool_dispatch_sampling_enabled() {
            return None;
        }
        WORKER.with(|worker| {
            let worker = worker.borrow();
            let dispatch = worker.as_ref()?.dispatch.as_ref()?;
            Some(ActiveDispatch::start(dispatch, start))
        })
    }

    pub(super) fn record_read_pool_dispatch(first: bool, wait: Option<Duration>) {
        WORKER.with(|worker| {
            if let Some(dispatch) = worker
                .borrow()
                .as_ref()
                .and_then(|worker| worker.dispatch.as_ref())
            {
                dispatch.lock().record(first, wait);
            }
        });
    }

    #[cfg(test)]
    pub(super) fn current_worker_dispatch() -> Arc<Mutex<WorkerDispatch>> {
        WORKER.with(|worker| worker.borrow().as_ref().unwrap().dispatch.clone().unwrap())
    }

    fn thread_cpu(clock: libc::clockid_t) -> Option<Duration> {
        let mut time = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        if unsafe { libc::clock_gettime(clock, &mut time) } != 0 {
            return None;
        }
        Some(Duration::new(
            u64::try_from(time.tv_sec).ok()?,
            u32::try_from(time.tv_nsec).ok()?,
        ))
    }

    struct Worker {
        id: u64,
        pool: usize,
        clock: Option<libc::clockid_t>,
        previous: Option<Duration>,
        histogram_baseline: Option<Duration>,
        dispatch: Option<Arc<Mutex<WorkerDispatch>>>,
    }

    fn cpu_ratio(
        previous: &mut Option<Duration>,
        current: Option<Duration>,
        elapsed: Duration,
        valid_interval: bool,
    ) -> Option<f64> {
        let before = std::mem::replace(previous, current)?;
        if !valid_interval {
            return None;
        }
        Some(current?.checked_sub(before)?.as_secs_f64() / elapsed.as_secs_f64())
    }

    fn histogram_interval(
        previous: &mut Option<Instant>,
        end: Instant,
        period: Duration,
    ) -> Option<Duration> {
        let elapsed = previous.map_or(Duration::ZERO, |before| end - before);
        if previous.is_some() && period < Duration::from_secs(1) && elapsed < HISTOGRAM_MIN_INTERVAL
        {
            return None;
        }
        *previous = Some(end);
        Some(elapsed)
    }

    #[derive(Clone, Copy, Default)]
    struct Usage {
        cores: f64,
        capacity: f64,
        busiest_worker: f64,
        busy_workers: usize,
        registered_workers: usize,
        sampled_workers: usize,
        complete: bool,
    }

    struct Sample {
        end: Instant,
        end_unix: f64,
        elapsed: Duration,
        usage: [Usage; SCOPE_COUNT],
        dispatch: DispatchSample,
    }

    #[derive(Clone, Copy)]
    struct Burst {
        start_unix: f64,
        end_unix: f64,
        duration: Duration,
        peak: f64,
    }

    #[derive(Default)]
    struct Timeline {
        samples: VecDeque<Sample>,
        active: [bool; SCOPE_COUNT],
        burst: [Option<Burst>; SCOPE_COUNT],
    }

    impl Timeline {
        /// Keeps at most 60 seconds of samples. The lower bound also skips
        /// catch-up ticks from a delayed timer, so capacity is bounded.
        fn record(&mut self, sample: Sample) -> [bool; SCOPE_COUNT] {
            let started = std::array::from_fn(|index| {
                let usage = sample.usage[index];
                let busy = usage.complete
                    && usage.capacity > 0.0
                    && usage.cores >= usage.capacity * BUSY_RATIO;
                let started = busy && !self.active[index];
                self.active[index] = busy;
                if started {
                    self.burst[index] = Some(Burst {
                        start_unix: sample.end_unix - sample.elapsed.as_secs_f64(),
                        end_unix: sample.end_unix,
                        duration: sample.elapsed,
                        peak: usage.cores,
                    });
                } else if busy {
                    let burst = self.burst[index].as_mut().unwrap();
                    burst.end_unix = sample.end_unix;
                    burst.duration += sample.elapsed;
                    burst.peak = burst.peak.max(usage.cores);
                }
                started
            });
            while self
                .samples
                .front()
                .is_some_and(|old| sample.end.duration_since(old.end) >= WINDOW)
            {
                self.samples.pop_front();
            }
            self.samples.push_back(sample);
            started
        }

        fn peak(&self, scope: usize) -> Option<(f64, f64)> {
            self.samples
                .iter()
                .filter(|sample| sample.usage[scope].complete)
                .map(|sample| (sample.usage[scope].cores, sample.end_unix))
                .max_by(|a, b| a.0.total_cmp(&b.0))
        }
    }

    #[derive(Default)]
    struct Sampler {
        previous_end: Option<Instant>,
        previous_process_cpu: Option<Duration>,
        histogram_end: Option<Instant>,
        workers: Vec<Worker>,
        next_id: u64,
        membership_changed: [bool; SCOPE_COUNT - 1],
        timeline: Timeline,
        retired_dispatches: DispatchSample,
    }

    pub(super) fn sample(period: Duration, cpu_quota: f64, read_pool_in_flight: Option<i64>) {
        let mut sampler = SAMPLER.lock();
        let Some(started) = sampler.sample(period, cpu_quota, read_pool_in_flight) else {
            return;
        };
        let sample = sampler.timeline.samples.back().unwrap();
        for (index, scope) in SCOPES.iter().copied().enumerate() {
            publish(
                scope,
                sample,
                index,
                sampler.timeline.peak(index),
                sampler.timeline.burst[index],
                started[index],
            );
        }
        let peaks = std::array::from_fn(|phase| {
            sampler
                .timeline
                .samples
                .iter()
                .filter_map(|sample| sample.dispatch.waits[phase].max)
                .max()
        });
        sample.dispatch.publish(sample.end, peaks);
    }

    impl Sampler {
        fn sample(
            &mut self,
            period: Duration,
            cpu_quota: f64,
            read_pool_in_flight: Option<i64>,
        ) -> Option<[bool; SCOPE_COUNT]> {
            let end = Instant::now();
            let elapsed = self.previous_end.map_or(Duration::ZERO, |prev| end - prev);
            if self.previous_end.is_some() && elapsed < period.mul_f64(0.75) {
                return None;
            }
            self.previous_end = Some(end);
            let end_unix = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .ok()?
                .as_secs_f64();
            let valid_interval = !elapsed.is_zero() && elapsed <= period.mul_f64(1.5);
            let histogram_elapsed = histogram_interval(&mut self.histogram_end, end, period);
            let mut usage = [Usage::default(); SCOPE_COUNT];
            let mut dispatch = std::mem::take(&mut self.retired_dispatches);
            dispatch.in_flight = read_pool_in_flight;
            for worker in &mut self.workers {
                if let Some(state) = &worker.dispatch {
                    dispatch.merge_worker(end, &mut state.lock());
                }
                let pool = &mut usage[worker.pool];
                pool.registered_workers += 1;
                let current = worker.clock.and_then(thread_cpu);
                let ratio = cpu_ratio(&mut worker.previous, current, elapsed, valid_interval);
                if let Some(ratio) = ratio {
                    pool.cores += ratio;
                    pool.sampled_workers += 1;
                    pool.busiest_worker = pool.busiest_worker.max(ratio);
                    pool.busy_workers += usize::from(ratio > BUSY_RATIO);
                } else {
                    worker.histogram_baseline = None;
                }
                if let Some(histogram_elapsed) = histogram_elapsed {
                    let observed = cpu_ratio(
                        &mut worker.histogram_baseline,
                        current,
                        histogram_elapsed,
                        !histogram_elapsed.is_zero() && histogram_elapsed <= HISTOGRAM_MAX_INTERVAL,
                    );
                    let labels = &[SCOPES[worker.pool]];
                    if let Some(ratio) = observed {
                        WORKER_CPU_USAGE.with_label_values(labels).observe(ratio);
                    } else if !histogram_elapsed.is_zero() {
                        WORKER_CPU_MISSING.with_label_values(labels).inc();
                    }
                }
            }
            for (pool, changed) in usage.iter_mut().zip(&mut self.membership_changed) {
                let membership_changed = std::mem::take(changed);
                pool.complete = valid_interval
                    && pool.registered_workers != 0
                    && pool.registered_workers == pool.sampled_workers
                    && !membership_changed;
                pool.capacity = cpu_quota.min(pool.registered_workers as f64);
            }
            usage[PROCESS].capacity = cpu_quota;
            if let Some(cores) = cpu_ratio(
                &mut self.previous_process_cpu,
                cpu_time().ok(),
                elapsed,
                valid_interval,
            ) {
                usage[PROCESS].cores = cores;
                usage[PROCESS].complete = true;
            }
            let started = self.timeline.record(Sample {
                end,
                end_unix,
                elapsed,
                usage,
                dispatch,
            });
            Some(started)
        }
    }

    lazy_static::lazy_static! {
        static ref WORKER_CPU_USAGE: HistogramVec = register_histogram_vec!(
            "tikv_worker_cpu_usage_ratio",
            "CPU usage observations from one-second worker intervals, including idle worker samples.",
            &["pool"],
            WORKER_CPU_BUCKETS.to_vec()
        ).unwrap();
        static ref WORKER_CPU_MISSING: IntCounterVec = register_int_counter_vec!(
            "tikv_worker_cpu_samples_missing_total",
            "Unavailable one-second CPU samples for registered workers.",
            &["pool"]
        ).unwrap();
        static ref CPU_CORES: GaugeVec = register_gauge_vec!(
            "tikv_cpu_sample_cores", "CPU cores in the latest sampling interval.", &["pool"]
        ).unwrap();
        static ref CPU_CAPACITY: GaugeVec = register_gauge_vec!(
            "tikv_cpu_sample_capacity_cores", "CPU capacity used for burst detection.", &["pool"]
        ).unwrap();
        static ref CPU_SAMPLE_TIMESTAMP: GaugeVec = register_gauge_vec!(
            "tikv_cpu_sample_timestamp_seconds", "Unix time of the latest sampling interval end.", &["pool"]
        ).unwrap();
        static ref CPU_SAMPLE_COMPLETE: IntGaugeVec = register_int_gauge_vec!(
            "tikv_cpu_sample_complete", "Whether CPU coverage for the latest interval was complete.", &["pool"]
        ).unwrap();
        static ref CPU_SAMPLE_WORKERS: IntGaugeVec = register_int_gauge_vec!(
            "tikv_cpu_sample_workers", "Worker counts for the latest interval.", &["pool", "state"]
        ).unwrap();
        static ref CPU_SAMPLE_BUSIEST_WORKER: GaugeVec = register_gauge_vec!(
            "tikv_cpu_sample_busiest_worker_ratio", "Highest worker CPU ratio in the latest interval.", &["pool"]
        ).unwrap();
        static ref CPU_PEAK: GaugeVec = register_gauge_vec!(
            "tikv_cpu_peak_cores", "Maximum CPU cores over complete intervals in the last 60 seconds.", &["pool"]
        ).unwrap();
        static ref CPU_PEAK_TIMESTAMP: GaugeVec = register_gauge_vec!(
            "tikv_cpu_peak_timestamp_seconds", "Unix time at the end of the interval producing the 60-second peak.", &["pool"]
        ).unwrap();
        static ref CPU_BURSTS: IntCounterVec = register_int_counter_vec!(
            "tikv_cpu_bursts_total", "Number of CPU bursts detected from complete sampling intervals.", &["pool"]
        ).unwrap();
        static ref CPU_BURST_TIMESTAMP: GaugeVec = register_gauge_vec!(
            "tikv_cpu_burst_timestamp_seconds", "Unix start and latest covered end of the most recent CPU burst.", &["pool", "boundary"]
        ).unwrap();
        static ref CPU_BURST_DURATION: GaugeVec = register_gauge_vec!(
            "tikv_cpu_burst_duration_seconds", "Duration of the most recent CPU burst.", &["pool"]
        ).unwrap();
        static ref CPU_BURST_PEAK: GaugeVec = register_gauge_vec!(
            "tikv_cpu_burst_peak_cores", "Peak CPU cores in the most recent CPU burst.", &["pool"]
        ).unwrap();
    }

    fn publish(
        scope: &str,
        sample: &Sample,
        index: usize,
        peak: Option<(f64, f64)>,
        burst: Option<Burst>,
        burst_started: bool,
    ) {
        let labels = &[scope];
        let usage = sample.usage[index];
        CPU_SAMPLE_TIMESTAMP
            .with_label_values(labels)
            .set(sample.end_unix);
        CPU_SAMPLE_COMPLETE
            .with_label_values(labels)
            .set(i64::from(usage.complete));
        CPU_CORES.with_label_values(labels).set(if usage.complete {
            usage.cores
        } else {
            f64::NAN
        });
        CPU_CAPACITY.with_label_values(labels).set(usage.capacity);
        if index != PROCESS {
            for (state, count) in [
                ("registered", usage.registered_workers),
                ("sampled", usage.sampled_workers),
                ("above_90_percent", usage.busy_workers),
            ] {
                CPU_SAMPLE_WORKERS
                    .with_label_values(&[scope, state])
                    .set(count as i64);
            }
            CPU_SAMPLE_BUSIEST_WORKER
                .with_label_values(labels)
                .set(if usage.sampled_workers > 0 {
                    usage.busiest_worker
                } else {
                    f64::NAN
                });
        }
        let (cores, timestamp) = peak.unwrap_or((f64::NAN, f64::NAN));
        CPU_PEAK.with_label_values(labels).set(cores);
        CPU_PEAK_TIMESTAMP.with_label_values(labels).set(timestamp);
        if let Some(burst) = burst {
            CPU_BURST_DURATION
                .with_label_values(labels)
                .set(burst.duration.as_secs_f64());
            CPU_BURST_PEAK.with_label_values(labels).set(burst.peak);
            CPU_BURST_TIMESTAMP
                .with_label_values(&[scope, "start"])
                .set(burst.start_unix);
            CPU_BURST_TIMESTAMP
                .with_label_values(&[scope, "end"])
                .set(burst.end_unix);
        }
        if burst_started {
            CPU_BURSTS.with_label_values(labels).inc();
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn peak_survives_a_scrape_and_gaps_split_bursts() {
            let mut timeline = Timeline::default();
            let start = Instant::now();
            for second in 1..=15 {
                let mut usage = [Usage::default(); SCOPE_COUNT];
                usage[0] = Usage {
                    capacity: 12.0,
                    cores: if (4..=6).contains(&second) || second == 8 {
                        12.0
                    } else {
                        0.0
                    },
                    complete: second != 7,
                    ..Usage::default()
                };
                let started = timeline.record(Sample {
                    end: start + Duration::from_secs(second),
                    end_unix: second as f64,
                    elapsed: Duration::from_secs(1),
                    usage,
                    dispatch: DispatchSample::default(),
                });
                assert_eq!(started[0], second == 4 || second == 8);
                if second == 6 {
                    let burst = timeline.burst[0].unwrap();
                    assert_eq!(
                        (burst.start_unix, burst.end_unix, burst.duration.as_secs()),
                        (3.0, 6.0, 3)
                    );
                }
            }
            assert_eq!(timeline.peak(0), Some((12.0, 8.0)));
            timeline.record(Sample {
                end: start + Duration::from_secs(68),
                end_unix: 68.0,
                elapsed: Duration::from_secs(53),
                usage: [Usage::default(); SCOPE_COUNT],
                dispatch: DispatchSample::default(),
            });
            assert_eq!(timeline.peak(0), Some((0.0, 15.0)));
        }

        #[test]
        fn histogram_uses_one_worker_observation_per_second() {
            use prometheus::{Histogram, HistogramOpts};

            for period in [Duration::from_millis(250), Duration::from_secs(1)] {
                let histogram = Histogram::with_opts(
                    HistogramOpts::new("worker_cpu_usage_ratio", "Worker CPU")
                        .buckets(WORKER_CPU_BUCKETS.to_vec()),
                )
                .unwrap();
                let start = Instant::now();
                let mut prev = None;
                let mut baseline = None;
                let mut previous = None;
                let mut missing = 0;
                let steps = (Duration::from_secs(15).as_millis() / period.as_millis()) as u32;
                for tick in 0..=steps {
                    let elapsed = tick * period;
                    let current = Some(elapsed.min(Duration::from_secs(3)));
                    if cpu_ratio(&mut previous, current, period, tick != 0).is_none() {
                        baseline = None;
                    }
                    if let Some(interval) = histogram_interval(&mut prev, start + elapsed, period) {
                        let ratio =
                            cpu_ratio(&mut baseline, current, interval, !interval.is_zero());
                        if let Some(ratio) = ratio {
                            for _ in 0..12 {
                                histogram.observe(ratio);
                            }
                        } else if !interval.is_zero() {
                            missing += 1;
                        }
                    }
                }
                use prometheus::core::Collector;
                let families = histogram.collect();
                let metrics = families[0].get_metric()[0].get_histogram();
                let at_most_ninety_percent = metrics
                    .get_bucket()
                    .iter()
                    .find(|bucket| bucket.get_upper_bound() == 0.90)
                    .unwrap()
                    .get_cumulative_count();
                assert_eq!(metrics.get_sample_count(), 180);
                assert_eq!(metrics.get_sample_count() - at_most_ninety_percent, 36);
                assert_eq!(missing, 0);
            }
        }

        #[test]
        fn gaps_and_reset_counters_reestablish_baselines() {
            let seconds = Duration::from_secs;
            let mut previous = None;
            assert_eq!(
                cpu_ratio(&mut previous, Some(seconds(1)), seconds(1), true),
                None
            );
            assert_eq!(
                cpu_ratio(&mut previous, Some(seconds(2)), seconds(1), true),
                Some(1.0)
            );
            assert_eq!(cpu_ratio(&mut previous, None, seconds(1), true), None);
            assert_eq!(
                cpu_ratio(&mut previous, Some(seconds(3)), seconds(1), true),
                None
            );
            assert_eq!(
                cpu_ratio(&mut previous, Some(seconds(4)), seconds(2), false),
                None
            );
            assert_eq!(
                cpu_ratio(&mut previous, Some(seconds(1)), seconds(1), true),
                None
            );
            assert_eq!(
                cpu_ratio(&mut previous, Some(seconds(1)), seconds(1), true),
                Some(0.0)
            );
        }
    }
}
