// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    ops::{Add, Deref, Sub},
    sync::{
        atomic::{AtomicU64, Ordering::Relaxed},
        Arc,
    },
    time::{Duration, Instant},
};

use dashmap::DashMap;
use tikv_util::info;

use crate::{Config, ReadSubscriber};

const MAX_WAIT_TIME_INTERVAL: Duration = Duration::from_millis(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[allow(dead_code)]
pub enum Action {
    None,
    ScaleOut,
    Throttle,
    Reject,
}

#[derive(Clone)]
pub struct ReadLimiter {
    pub(crate) core: Arc<ReadLimiterCore>,
}

pub struct ReadLimiterCore {
    pub(crate) timeout_secs: AtomicU64,
    pub(crate) stats_secs: AtomicU64,
    pub(crate) subscriber: ReadSubscriber,
    pub(crate) keyspace_limiters: DashMap<u32, (Instant, KeyspaceReadLimiter)>,
}

impl Deref for ReadLimiter {
    type Target = ReadLimiterCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl ReadLimiterCore {
    pub fn new(subscriber: ReadSubscriber, config: Config) -> Self {
        let timeout = config.limiter_timeout.0;
        let stats_interval = config.limiter_stats_interval.0;
        Self {
            timeout_secs: AtomicU64::new(timeout.as_secs()),
            stats_secs: AtomicU64::new(stats_interval.as_secs()),
            subscriber,
            keyspace_limiters: DashMap::new(),
        }
    }
}

impl ReadLimiter {
    pub fn new(subscriber: ReadSubscriber, config: Config) -> Self {
        Self {
            core: Arc::new(ReadLimiterCore::new(subscriber, config)),
        }
    }

    pub fn update_timeout(&self, timeout: Duration) {
        self.timeout_secs.store(timeout.as_secs(), Relaxed);
    }

    pub fn update_stats_interval(&self, stats_interval: Duration) {
        self.stats_secs.store(stats_interval.as_secs(), Relaxed);
    }

    pub fn get_limiter(&self, keyspace_id: u32) -> Option<KeyspaceReadLimiter> {
        if let Some(stats) = self.subscriber.take(keyspace_id) {
            let cpu_speed_limit = if stats.read_cpu_time_ms < u32::MAX {
                stats.read_cpu_time_ms as f64
            } else {
                f64::INFINITY
            };
            let bytes_speed_limit = if stats.read_bytes < u64::MAX {
                stats.read_bytes as f64
            } else {
                f64::INFINITY
            };
            let mut keyspace_limiter: Option<KeyspaceReadLimiter> = None;
            self.keyspace_limiters
                .entry(keyspace_id)
                .and_modify(|(ts, keyspace_read_limiter)| {
                    *ts = Instant::now();
                    keyspace_read_limiter.set_speed_limit(cpu_speed_limit, bytes_speed_limit);
                    keyspace_read_limiter.update_stats_secs(self.stats_secs.load(Relaxed));
                    keyspace_limiter = Some(keyspace_read_limiter.clone());
                })
                .or_insert_with(|| {
                    let keyspace_read_limiter =
                        KeyspaceReadLimiter::new(self.stats_secs.load(Relaxed));
                    keyspace_read_limiter.set_speed_limit(cpu_speed_limit, bytes_speed_limit);
                    keyspace_limiter = Some(keyspace_read_limiter.clone());
                    (Instant::now(), keyspace_read_limiter)
                });
            return keyspace_limiter;
        }
        if let Some((ts, keyspace_read_limiter)) =
            self.keyspace_limiters.get(&keyspace_id).map(|v| v.clone())
        {
            if ts.elapsed().as_secs() < self.timeout_secs.load(Relaxed) {
                Some(keyspace_read_limiter.clone())
            } else {
                self.keyspace_limiters.remove(&keyspace_id);
                None
            }
        } else {
            None
        }
    }
}

#[derive(Clone)]
pub struct KeyspaceReadLimiter {
    core: Arc<KeyspaceReadLimiterCore>,
}

pub struct KeyspaceReadLimiterCore {
    cpu_limiter: tikv_util::time::Limiter,
    bytes_limiter: tikv_util::time::Limiter,
    counter: AtomicU64,
    start: Instant,
    allowed_micros: AtomicU64,
    last_micros: AtomicU64,
    stats_secs: AtomicU64,
}

impl Deref for KeyspaceReadLimiter {
    type Target = KeyspaceReadLimiterCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl KeyspaceReadLimiterCore {
    pub fn new(stats_secs: u64) -> Self {
        let cpu_limiter = <tikv_util::time::Limiter>::builder(f64::INFINITY).build();
        let bytes_limiter = <tikv_util::time::Limiter>::builder(f64::INFINITY).build();
        let start = Instant::now();
        Self {
            cpu_limiter,
            bytes_limiter,
            counter: AtomicU64::new(0),
            start,
            allowed_micros: AtomicU64::new(0),
            last_micros: AtomicU64::new(0),
            stats_secs: AtomicU64::new(stats_secs),
        }
    }
}

impl Default for KeyspaceReadLimiter {
    fn default() -> Self {
        Self::new(1)
    }
}

impl KeyspaceReadLimiter {
    pub fn new(stats_secs: u64) -> Self {
        Self {
            core: Arc::new(KeyspaceReadLimiterCore::new(stats_secs)),
        }
    }

    pub(crate) fn get_instant(&self, micros: u64) -> Instant {
        self.start.add(Duration::from_micros(micros))
    }

    pub(crate) fn get_micros(&self, instant: Instant) -> u64 {
        instant.duration_since(self.start).as_micros() as u64
    }

    pub(crate) fn update_allowed_time<F>(&self, update: F) -> Duration
    where
        F: Fn(Instant) -> (Option<Instant>, Duration),
    {
        let mut allowed_micros = self.allowed_micros.load(Relaxed);
        loop {
            let allowed_time = self.get_instant(allowed_micros);
            let (new_allowed_time, dur) = update(allowed_time);
            let Some(new_allowed_time) = new_allowed_time else {
                return dur;
            };
            let new_allowed_micros = self.get_micros(new_allowed_time);
            match self.allowed_micros.compare_exchange(
                allowed_micros,
                new_allowed_micros,
                Relaxed,
                Relaxed,
            ) {
                Ok(_) => {
                    return dur;
                }
                Err(current) => {
                    allowed_micros = current;
                }
            }
        }
    }

    pub fn take_wait_time(&self) -> Duration {
        let update = |allowed_time: Instant| {
            let now = Instant::now();
            let dur = allowed_time.duration_since(now);
            if dur < MAX_WAIT_TIME_INTERVAL {
                return (None, dur);
            }
            let new_allowed_time = now;
            (Some(new_allowed_time), dur)
        };
        self.update_allowed_time(update)
    }

    pub fn wait_time(&self) -> Duration {
        let update = |allowed_time: Instant| {
            let now = Instant::now();
            let dur = allowed_time.duration_since(now);
            if dur < MAX_WAIT_TIME_INTERVAL {
                return (None, dur);
            };
            let new_allowed_time = allowed_time.sub(MAX_WAIT_TIME_INTERVAL);
            (Some(new_allowed_time), MAX_WAIT_TIME_INTERVAL)
        };
        self.update_allowed_time(update)
    }

    pub fn consume(&self, cpu_time_ms: usize, bytes: usize) {
        let dur = self
            .cpu_limiter
            .consume_duration(cpu_time_ms)
            .max(self.bytes_limiter.consume_duration(bytes));
        self.counter.fetch_add(1, Relaxed);

        let update = |allowed_time: Instant| {
            let now = Instant::now();
            let new_allowed_time = if allowed_time.duration_since(now).is_zero() {
                now.add(dur)
            } else {
                allowed_time.add(dur)
            };
            (Some(new_allowed_time), dur)
        };
        self.update_allowed_time(update);
    }

    pub fn unconsume(&self, cpu_time_ms: usize, bytes: usize) {
        self.cpu_limiter.unconsume(cpu_time_ms);
        self.bytes_limiter.unconsume(bytes);
    }

    pub fn is_unlimited(&self) -> bool {
        self.cpu_limiter.speed_limit() == f64::INFINITY
            && self.bytes_limiter.speed_limit() == f64::INFINITY
    }

    pub fn total_consumed(&self) -> (usize /* cpu */, usize /* bytes */) {
        (
            self.cpu_limiter.total_bytes_consumed(),
            self.bytes_limiter.total_bytes_consumed(),
        )
    }

    pub fn speed_limit(&self) -> (f64 /* cpu */, f64 /* bytes */) {
        (
            self.cpu_limiter.speed_limit(),
            self.bytes_limiter.speed_limit(),
        )
    }

    pub fn set_speed_limit(&self, cpu_speed_limit: f64, bytes_speed_limit: f64) {
        self.cpu_limiter.set_speed_limit(cpu_speed_limit);
        self.bytes_limiter.set_speed_limit(bytes_speed_limit);
        self.update_statistics();
    }

    fn update_statistics(&self) {
        let last_time = self.get_instant(self.last_micros.load(Relaxed));
        let dur = last_time.elapsed();
        if dur < Duration::from_secs(self.stats_secs.load(Relaxed)) {
            return;
        }
        self.last_micros
            .store(self.get_micros(Instant::now()), Relaxed);
        let total_cpu_time_ms = self.cpu_limiter.total_bytes_consumed();
        let total_bytes = self.bytes_limiter.total_bytes_consumed();
        self.cpu_limiter.reset_statistics();
        self.bytes_limiter.reset_statistics();
        let count = self.counter.load(Relaxed) as f64;
        self.counter.store(0, Relaxed);
        if count == 0.0 {
            return;
        }
        let cpu_rate = total_cpu_time_ms as f64 / dur.as_secs_f64();
        let bytes_rate = total_bytes as f64 / dur.as_secs_f64();
        let cpu_per_req = total_cpu_time_ms as f64 / count;
        let bytes_per_req = total_bytes as f64 / count;
        info!("resource control update_statistics dur {:?}", dur;
            "total_cpu_time_ms" => total_cpu_time_ms,
            "total_bytes" => total_bytes,
            "count" => count,
            "cpu_rate" => cpu_rate,
            "bytes_rate" => bytes_rate,
            "cpu_per_req" => cpu_per_req,
            "bytes_per_req" => bytes_per_req,
        );
    }

    pub fn update_stats_secs(&self, stats_secs: u64) {
        self.stats_secs.store(stats_secs, Relaxed);
    }
}
