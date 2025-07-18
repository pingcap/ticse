// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{HashMap, VecDeque},
    ops::Add,
    sync::{
        atomic::{AtomicUsize, Ordering::Relaxed},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

use crate::{ReadSubscriber, BUCKETS, REQUEST_WAIT_HISTOGRAM_VEC};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[allow(dead_code)]
pub enum Action {
    None,
    ScaleOut,
    Throttle,
    Reject,
}

pub trait Limiter: Send + Sync {
    fn update_quota(&mut self, quota: u64);
    fn allow(&mut self, amount: u64) -> bool;
}

// https://en.wikipedia.org/wiki/Token_bucket
pub struct TokenBucket {
    capacity: u64,
    tokens: f64,
    refill_rate: f64, // tokens per second
    last_refill: Instant,
}

impl TokenBucket {
    #[allow(dead_code)]
    pub fn new(capacity: u64, refill_rate: f64) -> Self {
        TokenBucket {
            capacity,
            tokens: capacity as f64,
            refill_rate,
            last_refill: Instant::now(),
        }
    }

    fn refill(&mut self) {
        let now = Instant::now();
        let elapsed = now.duration_since(self.last_refill).as_secs_f64();
        let new_tokens = self.refill_rate * elapsed;
        self.tokens = (self.tokens + new_tokens).min(self.capacity as f64);
        self.last_refill = now;
    }
}

impl Limiter for TokenBucket {
    fn update_quota(&mut self, quota: u64) {
        self.capacity = quota;
    }

    fn allow(&mut self, amount: u64) -> bool {
        self.refill();
        if self.tokens >= amount as f64 {
            self.tokens -= amount as f64;
            true
        } else {
            false
        }
    }
}

// https://en.wikipedia.org/wiki/Leaky_bucket
pub struct LeakyBucket {
    capacity: u64,
    remaining: f64,
    leak_rate: f64, // tokens per second
    last_check: Instant,
}

impl LeakyBucket {
    #[allow(dead_code)]
    pub fn new(capacity: u64, leak_rate: f64) -> Self {
        LeakyBucket {
            capacity,
            remaining: 0.0,
            leak_rate,
            last_check: Instant::now(),
        }
    }

    fn leak(&mut self) {
        let now = Instant::now();
        let elapsed = now.duration_since(self.last_check).as_secs_f64();
        let leaked = self.leak_rate * elapsed;
        self.remaining = (self.remaining - leaked).max(0.0);
        self.last_check = now;
    }
}

impl Limiter for LeakyBucket {
    fn update_quota(&mut self, quota: u64) {
        self.capacity = quota;
    }

    fn allow(&mut self, amount: u64) -> bool {
        self.leak();
        if self.remaining + amount as f64 <= self.capacity as f64 {
            self.remaining += amount as f64;
            true
        } else {
            false
        }
    }
}

// The Sliding Window is a time-based method used to control the rate at which
// requests can be made within a specific time window.
pub struct SlidingWindow {
    window_size: Duration,
    max_requests: u64,
    requests: VecDeque<Instant>,
}

impl SlidingWindow {
    #[allow(dead_code)]
    pub fn new(window_size: Duration, max_requests: u64) -> Self {
        SlidingWindow {
            window_size,
            max_requests,
            requests: VecDeque::new(),
        }
    }
}

impl Limiter for SlidingWindow {
    fn update_quota(&mut self, quota: u64) {
        self.max_requests = quota;
    }

    fn allow(&mut self, _amount: u64) -> bool {
        let now = Instant::now();
        while let Some(&front) = self.requests.front() {
            if now.duration_since(front) > self.window_size {
                self.requests.pop_front();
            } else {
                break;
            }
        }
        if self.requests.len() < self.max_requests as usize {
            self.requests.push_back(now);
            true
        } else {
            false
        }
    }
}

pub struct WriteLimiter {
    pub global_limiter: Arc<Mutex<dyn Limiter>>,
    pub keyspace_limiters: Mutex<HashMap<u32, Box<dyn Limiter>>>,
    pub region_limiters: Mutex<HashMap<u64, Box<dyn Limiter>>>,
}

impl WriteLimiter {
    pub fn new() -> Self {
        Self {
            global_limiter: Arc::new(Mutex::new(LeakyBucket::new(5000, 1000.0))),
            keyspace_limiters: Mutex::new(HashMap::new()),
            region_limiters: Mutex::new(HashMap::new()),
        }
    }
}

impl Default for WriteLimiter {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Clone)]
pub struct ReadLimiter {
    pub timeout_secs: Arc<AtomicUsize>,
    pub subscriber: Arc<ReadSubscriber>,
    pub keyspace_limiters: Vec<Arc<Mutex<HashMap<u32, (Instant, KeyspaceReadLimiter)>>>>,
}

impl ReadLimiter {
    pub fn new(subscriber: Arc<ReadSubscriber>, timeout_secs: usize) -> Self {
        let mut buckets = Vec::with_capacity(BUCKETS);
        for _ in 0..BUCKETS {
            buckets.push(Arc::new(Mutex::new(HashMap::new())));
        }
        Self {
            timeout_secs: Arc::new(AtomicUsize::new(timeout_secs)),
            subscriber,
            keyspace_limiters: buckets,
        }
    }

    fn bucket_index(&self, keyspace_id: u32) -> usize {
        keyspace_id as usize % BUCKETS
    }

    pub fn update_timeout_secs(&self, timeout_secs: usize) {
        self.timeout_secs.store(timeout_secs, Relaxed);
    }

    pub fn get_limiter(&self, keyspace_id: u32) -> Option<KeyspaceReadLimiter> {
        let mut keyspace_limiters = self.keyspace_limiters[self.bucket_index(keyspace_id)]
            .lock()
            .unwrap();
        if let Some(stats) = self.subscriber.take(keyspace_id) {
            let cpu_speed_limit = stats.read_cpu_time_ms as f64;
            let bytes_speed_limit = stats.read_bytes as f64;
            keyspace_limiters
                .entry(keyspace_id)
                .and_modify(|(ts, keyspace_read_limiter)| {
                    *ts = Instant::now();
                    keyspace_read_limiter.set_speed_limit(cpu_speed_limit, bytes_speed_limit);
                })
                .or_insert_with(|| {
                    let keyspace_read_limiter = KeyspaceReadLimiter::new();
                    keyspace_read_limiter.set_speed_limit(cpu_speed_limit, bytes_speed_limit);
                    (Instant::now(), keyspace_read_limiter)
                });
        }
        if let Some((ts, keyspace_read_limiter)) = keyspace_limiters.get(&keyspace_id) {
            if ts.elapsed().as_secs() < self.timeout_secs.load(Relaxed) as u64 {
                Some(keyspace_read_limiter.clone())
            } else {
                keyspace_limiters.remove(&keyspace_id);
                None
            }
        } else {
            None
        }
    }
}

#[derive(Clone)]
pub struct KeyspaceReadLimiter {
    cpu_limiter: Arc<tikv_util::time::Limiter>,
    bytes_limiter: Arc<tikv_util::time::Limiter>,
    allowed_time: Arc<Mutex<Instant>>,
}

impl Default for KeyspaceReadLimiter {
    fn default() -> Self {
        Self::new()
    }
}

impl KeyspaceReadLimiter {
    pub fn new() -> Self {
        let cpu_limiter = Arc::new(<tikv_util::time::Limiter>::builder(f64::INFINITY).build());
        let bytes_limiter = Arc::new(<tikv_util::time::Limiter>::builder(f64::INFINITY).build());
        Self {
            cpu_limiter,
            bytes_limiter,
            allowed_time: Arc::new(Mutex::new(Instant::now())),
        }
    }

    pub fn wait_time(&self) -> Duration {
        let mut allowed_time = self.allowed_time.lock().unwrap();
        let now = Instant::now();
        let dur = allowed_time.duration_since(now);
        *allowed_time = now;
        REQUEST_WAIT_HISTOGRAM_VEC
            .with_label_values(&["read"])
            .observe(dur.as_secs_f64());
        dur
    }

    pub fn consume(&self, cpu_time_ms: usize, bytes: usize) {
        let dur = self
            .cpu_limiter
            .consume_duration(cpu_time_ms)
            .max(self.bytes_limiter.consume_duration(bytes));
        let mut allowed_time = self.allowed_time.lock().unwrap();
        *allowed_time = Instant::now().add(dur);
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
    }
}

#[cfg(test)]
mod tests {
    use std::thread::sleep;

    use super::*;

    #[test]
    fn test_token_bucket_basic() {
        let mut bucket = TokenBucket::new(10, 10.0);
        assert!(bucket.allow(5));
        assert!(bucket.allow(5));
        assert!(!bucket.allow(1));
        sleep(Duration::from_secs(1));
        assert!(bucket.allow(1));
    }

    #[test]
    fn test_leaky_bucket_basic() {
        let mut bucket = LeakyBucket::new(10, 10.0);
        assert!(bucket.allow(5));
        assert!(bucket.allow(5));
        assert!(!bucket.allow(1));
        sleep(Duration::from_secs(1));
        assert!(bucket.allow(1));
    }

    #[test]
    fn test_sliding_window() {
        let mut limiter = SlidingWindow::new(Duration::from_millis(10), 2);
        assert!(limiter.allow(1));
        assert!(limiter.allow(1));
        assert!(!limiter.allow(1));
        sleep(Duration::from_millis(11));
        assert!(limiter.allow(1));
    }
}
