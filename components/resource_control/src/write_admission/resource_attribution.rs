// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};

use dashmap::DashMap;

use super::HottestResource;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct KeyspaceAttribution {
    pub scheduler_key_count: u64,
    pub raft_msg_count: u64,
    pub wal_write_bytes: u64,
    pub apply_memtable_key_count: u64,
    pub memtable_bytes: u64,
}

#[derive(Debug)]
pub struct ResourceAttributionCollector {
    counters: DashMap<HottestResource, Arc<ResourceCounters>>,
    top_n: AtomicU64,
}

impl ResourceAttributionCollector {
    pub fn new(top_n: usize) -> Self {
        let counters = DashMap::new();
        for resource in HottestResource::all() {
            counters.insert(resource, Arc::new(ResourceCounters::default()));
        }
        ResourceAttributionCollector {
            counters,
            top_n: AtomicU64::new(top_n as u64),
        }
    }

    pub fn record(&self, resource: HottestResource, keyspace_id: u32, amount: u64) {
        if amount == 0 {
            return;
        }
        let counters = self.counters_for(resource);
        let _guard = counters
            .update_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let entry = counters
            .per_keyspace
            .entry(keyspace_id)
            .or_insert_with(|| AtomicU64::new(0));
        entry.fetch_add(amount, Ordering::AcqRel);
        counters.total.fetch_add(amount, Ordering::AcqRel);
    }

    pub fn share(&self, resource: HottestResource, keyspace_id: u32) -> f64 {
        let counters = self.counters_for(resource);
        let _guard = counters
            .update_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let total = counters.total.load(Ordering::Acquire);
        if total == 0 {
            return 0.0;
        }
        let value = counters
            .per_keyspace
            .get(&keyspace_id)
            .map(|entry| entry.load(Ordering::Acquire))
            .unwrap_or(0);
        value as f64 / total as f64
    }

    pub fn top_k(&self, resource: HottestResource, k: usize) -> Vec<(u32, u64)> {
        let counters = self.counters_for(resource);
        let _guard = counters
            .update_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut values: Vec<_> = counters
            .per_keyspace
            .iter()
            .map(|entry| (*entry.key(), entry.load(Ordering::Acquire)))
            .filter(|(_, value)| *value > 0)
            .collect();
        values.sort_by(|left, right| right.1.cmp(&left.1).then_with(|| left.0.cmp(&right.0)));
        values.truncate(k);
        values
    }

    pub fn decay(&self, decay_factor: f64) {
        let decay_factor = decay_factor.clamp(0.0, 1.0);
        for entry in self.counters.iter() {
            let counters = entry.value();
            let _guard = counters
                .update_lock
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let mut total = 0u64;
            let mut zeroed_keyspaces = Vec::new();
            for keyspace in counters.per_keyspace.iter() {
                let old = keyspace.load(Ordering::Acquire);
                let new = (old as f64 * decay_factor) as u64;
                if new == 0 {
                    zeroed_keyspaces.push(*keyspace.key());
                } else {
                    keyspace.store(new, Ordering::Release);
                    total = total.saturating_add(new);
                }
            }
            for keyspace_id in zeroed_keyspaces {
                counters.per_keyspace.remove(&keyspace_id);
            }
            counters.total.store(total, Ordering::Release);
        }
    }

    pub fn update_top_n(&self, top_n: usize) {
        self.top_n.store(top_n as u64, Ordering::Release);
    }

    pub fn top_n(&self) -> usize {
        self.top_n.load(Ordering::Acquire) as usize
    }

    fn counters_for(&self, resource: HottestResource) -> Arc<ResourceCounters> {
        self.counters
            .get(&resource)
            .map(|entry| Arc::clone(entry.value()))
            .unwrap_or_else(|| {
                let counters = Arc::new(ResourceCounters::default());
                self.counters.insert(resource, Arc::clone(&counters));
                counters
            })
    }
}

impl Default for ResourceAttributionCollector {
    fn default() -> Self {
        ResourceAttributionCollector::new(10)
    }
}

#[derive(Debug, Default)]
pub struct ResourceCounters {
    per_keyspace: DashMap<u32, AtomicU64>,
    total: AtomicU64,
    update_lock: Mutex<()>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decay_prunes_zeroed_entries_and_recomputes_total() {
        let collector = ResourceAttributionCollector::new(10);
        collector.record(HottestResource::SchedulerCpu, 1, 1);
        collector.record(HottestResource::SchedulerCpu, 2, 10);

        collector.decay(0.5);

        assert_eq!(
            collector.top_k(HottestResource::SchedulerCpu, 10),
            vec![(2, 5)]
        );
        assert_eq!(collector.share(HottestResource::SchedulerCpu, 1), 0.0);
        assert_eq!(collector.share(HottestResource::SchedulerCpu, 2), 1.0);
    }
}
