// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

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
