// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use crate::{
    limiter::{LeakyBucket, Limiter, SlidingWindow, TokenBucket},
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

#[derive(Default)]
pub struct UsageStats {
    pub pending_compact_wal: u8,
    pub mem_table_bytes: u64,
    pub l0_table_bytes: u64,
}

#[derive(Default)]
pub struct RegionStats {
    pub usage: UsageStats,
}

#[derive(Default)]
pub struct KeyspaceStats {
    pub regions: HashMap<u64, VecDeque<(Instant, RegionStats)>>,
    pub usage: UsageStats,
    pub quota: u64,
}

#[derive(Default)]
pub struct GlobalStats {
    pub keyspaces: HashMap<u32, KeyspaceStats>,
    pub window_size: Duration,
}

impl UsageStats {
    pub fn add(&mut self, other: &UsageStats) {
        self.pending_compact_wal += other.pending_compact_wal;
        self.mem_table_bytes += other.mem_table_bytes;
        self.l0_table_bytes += other.l0_table_bytes;
    }
    pub fn subtract(&mut self, other: &UsageStats) {
        self.pending_compact_wal -= other.pending_compact_wal;
        self.mem_table_bytes -= other.mem_table_bytes;
        self.l0_table_bytes -= other.l0_table_bytes;
    }
}

const WRITE: &'static str = "write";

pub struct WriteLimiterSubscriber {
    pub name: String,
    pub stats: Mutex<GlobalStats>,
    pub global_limiter: Arc<Mutex<dyn Limiter>>,
    pub keyspace_limiters: Mutex<HashMap<u32, Box<dyn Limiter>>>,
    pub region_limiters: Mutex<HashMap<u64, Box<dyn Limiter>>>,
}

impl WriteLimiterSubscriber {
    pub fn new(window_size: Duration) -> Self {
        let mut stats = GlobalStats::default();
        stats.window_size = window_size;
        Self {
            stats: Mutex::new(stats),
            name: WRITE.to_string(),
            global_limiter: Arc::new(Mutex::new(LeakyBucket::new(5000, 1000.0))),
            keyspace_limiters: Mutex::new(HashMap::new()),
            region_limiters: Mutex::new(HashMap::new()),
        }
    }

    pub fn redistribute_quota(stats: &mut GlobalStats) {
        // Todo: redistribute quota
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
            let mut stats = self.stats.lock().unwrap();
            let mut keyspace = stats.keyspaces.entry(keyspace_id).or_default();
            let mut regions = keyspace.regions.entry(region_id).or_default();

            let now = Instant::now();
            while let Some((ts, region_stats)) = regions.front() {
                if now.duration_since(*ts) > stats.window_size {
                    regions.pop_front();
                    keyspace.usage.subtract(&region_stats.usage);
                } else {
                    break;
                }
            }
            let mut region_stats = RegionStats::default();
            match event.resource {
                Resource::Write { bytes } => {}
                Resource::MemTable { bytes } => {
                    region_stats.usage.mem_table_bytes = bytes;
                }
                Resource::L0Table { bytes } => {
                    region_stats.usage.l0_table_bytes = bytes;
                }
                _ => {}
            }
            keyspace
                .regions
                .entry(region_id)
                .or_insert(|| {
                    let v = VecDeque::default();
                    v.push_back((now, region_stats));
                    v
                })
                .push_back((now, region_stats));
            keyspace.usage.add(&region_stats.usage);

            Self::redistribute_quota(&mut stats);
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
