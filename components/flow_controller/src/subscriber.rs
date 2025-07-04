// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use crate::{
    limiter::{LeakyBucket, Limiter, SlidingWindow, TokenBucket},
    stats::{GlobalLiteStats, GlobalStats, RegionStats, UsageStats},
    Event, Resource, Scope,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Action {
    None,
    ScaleOut,
    Throttle,
    Reject,
}

#[async_trait::async_trait]
pub trait Subscriber: Send + Sync {
    fn name(&self) -> String;
    async fn on_event(&self, event: &Event);
}

pub const WRITE: &'static str = "write";

pub struct WriteLimiterSubscriber {
    pub name: String,
    pub stats: Arc<Mutex<GlobalLiteStats>>,
    pub global_limiter: Arc<Mutex<dyn Limiter>>,
    pub keyspace_limiters: Mutex<HashMap<u32, Box<dyn Limiter>>>,
    pub region_limiters: Mutex<HashMap<u64, Box<dyn Limiter>>>,
}

impl WriteLimiterSubscriber {
    pub fn new() -> Self {
        Self {
            stats: Arc::new(Mutex::new(GlobalLiteStats::default())),
            name: WRITE.to_string(),
            global_limiter: Arc::new(Mutex::new(LeakyBucket::new(5000, 1000.0))),
            keyspace_limiters: Mutex::new(HashMap::new()),
            region_limiters: Mutex::new(HashMap::new()),
        }
    }

    pub fn get(&self, keyspace_id: u32) -> UsageStats {
        let mut stats = self.stats.lock().unwrap();
        stats.keyspaces.entry(keyspace_id).or_default().usage
    }
}

#[async_trait::async_trait]
impl Subscriber for WriteLimiterSubscriber {
    fn name(&self) -> String {
        self.name.clone()
    }
    async fn on_event(&self, event: &Event) {
        if let Scope::Region {
            keyspace_id,
            region_id,
        } = event.scope
        {
            let mut usage_stats = UsageStats::default();
            match event.resource {
                Resource::Write { bytes } => {}
                Resource::MemTable { bytes } => {
                    usage_stats.mem_table_bytes = bytes;
                }
                Resource::L0Table { bytes } => {
                    usage_stats.l0_table_bytes = bytes;
                }
                _ => {}
            }

            let mut stats = self.stats.lock().unwrap();
        }
    }
}

const READ: &'static str = "read";

pub struct ReadLimiterSubscriber {
    pub name: String,
    pub global_limiter: Arc<Mutex<dyn Limiter>>,
    pub keyspace_limiters: Mutex<HashMap<u32, Box<dyn Limiter>>>,
    pub region_limiters: Mutex<HashMap<u64, Box<dyn Limiter>>>,
}

impl ReadLimiterSubscriber {
    pub fn new() -> Self {
        Self {
            name: READ.to_string(),
            global_limiter: Arc::new(Mutex::new(LeakyBucket::new(5000, 1000.0))),
            keyspace_limiters: Mutex::new(HashMap::new()),
            region_limiters: Mutex::new(HashMap::new()),
        }
    }
}

#[async_trait::async_trait]
impl Subscriber for ReadLimiterSubscriber {
    fn name(&self) -> String {
        self.name.clone()
    }
    async fn on_event(&self, event: &Event) {
        if let Scope::Region {
            keyspace_id,
            region_id,
        } = event.scope
        {
            match event.resource {
                Resource::Read { bytes, .. } => {}
                _ => {}
            }
        }
    }
}
