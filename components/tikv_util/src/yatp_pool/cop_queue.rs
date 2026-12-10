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

//! Ready queues below the existing outer virtual-time keyspace scheduler.

use std::{
    array,
    collections::{HashMap, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicI64, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use super::{
    KeyspaceFairTaskCell,
    cop_fairness::{Class, CopFairnessConfig, CopRequest, Digest},
};

type Clock = Arc<AtomicI64>;
type LeafKey = (u64, bool);
const PRECHARGE_US: i64 = 1000;

pub(super) struct Dispatch {
    group: Clock,
    digest: Clock,
    share: i64,
    heavy_cpu: Option<Arc<AtomicU64>>,
}

impl Dispatch {
    fn weighted(&self, us: i64) -> i64 {
        us.saturating_mul(1000) / self.share
    }
    fn reserve(group: Clock, digest: Clock, share: i64, heavy_cpu: Option<Arc<AtomicU64>>) -> Self {
        let d = Self {
            group,
            digest,
            share,
            heavy_cpu,
        };
        d.add(PRECHARGE_US);
        d
    }
    fn add(&self, us: i64) {
        self.group.fetch_add(self.weighted(us), Ordering::Relaxed);
        self.digest.fetch_add(us, Ordering::Relaxed);
    }
    pub(super) fn account(&self, cpu: Duration) {
        let us = cpu.as_micros().min(i64::MAX as u128) as i64;
        self.add(us);
        if let Some(used) = &self.heavy_cpu {
            used.fetch_add(us as u64, Ordering::Relaxed);
        }
    }
}

impl Drop for Dispatch {
    fn drop(&mut self) {
        self.add(-PRECHARGE_US);
    }
}

struct Leaf {
    queues: [VecDeque<(Instant, KeyspaceFairTaskCell)>; 3],
    digest: Option<Arc<Digest>>,
    fallback_class: Class,
    clock: Clock,
    oldest: Instant,
}

impl Leaf {
    fn class(&self) -> Class {
        if self.fallback_class == Class::Heavy {
            Class::Heavy
        } else {
            self.digest
                .as_ref()
                .map_or(self.fallback_class, |d| d.class())
        }
    }
    fn service(&self, class: Class) -> &Clock {
        self.digest
            .as_ref()
            .map_or(&self.clock, |d| &d.service[class.index()])
    }
    fn oldest(&self) -> Option<Instant> {
        self.queues
            .iter()
            .filter_map(|q| q.front().map(|task| task.0))
            .min()
    }
}

struct TenantQueue {
    leaves: HashMap<LeafKey, Leaf>,
    clocks: [Clock; 3],
    digest_floor: [i64; 3],
    floor: i64,
    active: [bool; 3],
    heavy_share: i64,
    initial_share: i64,
    minimum_share: i64,
    heavy_cpu: Arc<AtomicU64>,
    target: Duration,
    share_metric: prometheus::Histogram,
    last_control: Instant,
    delayed: u8,
    quiet: u8,
}

impl TenantQueue {
    fn new(config: CopFairnessConfig, now: Instant, share_metric: prometheus::Histogram) -> Self {
        Self {
            leaves: HashMap::new(),
            clocks: Default::default(),
            digest_floor: [0; 3],
            floor: 0,
            active: [false; 3],
            heavy_share: i64::from(config.initial_heavy_cpu_percent) * 10,
            initial_share: i64::from(config.initial_heavy_cpu_percent) * 10,
            minimum_share: i64::from(config.min_heavy_cpu_percent) * 10,
            heavy_cpu: Default::default(),
            target: config.normal_wait_target.0,
            share_metric,
            last_control: now,
            delayed: 0,
            quiet: 0,
        }
    }
    fn push(&mut self, task: KeyspaceFairTaskCell, level: usize, request: Option<&CopRequest>) {
        let (slot, digest, class, forced) = match request {
            Some(r) => (
                r.digest.as_ref().map_or(0, |d| d.slot),
                r.digest.clone(),
                r.class(),
                r.forced_heavy(),
            ),
            None => (1, None, Class::Normal, false),
        };
        let now = Instant::now();
        let floor = self.digest_floor[class.index()];
        let leaf = self.leaves.entry((slot, forced)).or_insert_with(|| Leaf {
            queues: array::from_fn(|_| VecDeque::new()),
            digest,
            fallback_class: if forced { Class::Heavy } else { class },
            clock: Arc::new(AtomicI64::new(floor)),
            oldest: now,
        });
        leaf.service(class).fetch_max(floor, Ordering::Relaxed);
        leaf.queues[level].push_back((now, task));
    }
    fn control(&mut self, oldest_normal: Option<Instant>, now: Instant) {
        if now.duration_since(self.last_control) < Duration::from_secs(1) {
            return;
        }
        self.last_control = now;
        let ran = self.heavy_cpu.swap(0, Ordering::Relaxed) > 0;
        if oldest_normal.is_some_and(|t| now.duration_since(t) > self.target) {
            self.quiet = 0;
            self.delayed = if ran {
                self.delayed.saturating_add(1)
            } else {
                0
            };
            if self.delayed >= 2 {
                self.heavy_share = (self.heavy_share - 50).max(self.minimum_share);
            }
        } else {
            self.delayed = 0;
            self.quiet = self.quiet.saturating_add(1);
            if self.quiet >= 3 {
                self.heavy_share = (self.heavy_share + 25).min(self.initial_share);
            }
        }
        self.share_metric.observe(self.heavy_share as f64 / 1000.0);
    }

    fn pop(&mut self, level: usize, now: Instant) -> KeyspaceFairTaskCell {
        // Only ready digests are scanned. Their number is bounded at admission.
        let mut candidates: [Option<(i64, Instant, LeafKey)>; 3] = [None; 3];
        let mut oldest_normal = None;
        for (&key, leaf) in &self.leaves {
            let class = leaf.class();
            if class == Class::Normal {
                oldest_normal =
                    Some(oldest_normal.map_or(leaf.oldest, |t: Instant| t.min(leaf.oldest)));
            }
            let candidate = (
                leaf.service(class)
                    .load(Ordering::Relaxed)
                    .max(self.digest_floor[class.index()]),
                leaf.oldest,
                key,
            );
            let best = &mut candidates[class.index()];
            if best.is_none_or(|prev| candidate < prev) {
                *best = Some(candidate);
            }
        }
        self.control(oldest_normal, now);
        for (i, candidate) in candidates.iter().enumerate() {
            if candidate.is_some() && !self.active[i] {
                self.clocks[i].fetch_max(self.floor, Ordering::Relaxed);
            }
            self.active[i] = candidate.is_some();
        }
        let (class, (service, _, key)) = candidates
            .iter()
            .enumerate()
            .filter_map(|(i, c)| c.map(|c| (i, c)))
            .min_by_key(|(i, (_, time, _))| (self.clocks[*i].load(Ordering::Relaxed), *time))
            .unwrap();
        self.floor = self.floor.max(self.clocks[class].load(Ordering::Relaxed));
        self.digest_floor[class] = self.digest_floor[class].max(service);
        let share = [875 - self.heavy_share, 125, self.heavy_share][class];
        let heavy_cpu = (class == Class::Heavy.index()).then(|| self.heavy_cpu.clone());
        let leaf = self.leaves.get_mut(&key).unwrap();
        let (_, mut task) = (level..level + 3)
            .find_map(|l| leaf.queues[l % 3].pop_front())
            .unwrap();
        let digest_clock = leaf
            .service([Class::Normal, Class::Probe, Class::Heavy][class])
            .clone();
        digest_clock.fetch_max(service, Ordering::Relaxed);
        task.cop_dispatch = Some(Dispatch::reserve(
            self.clocks[class].clone(),
            digest_clock,
            share,
            heavy_cpu,
        ));
        if let Some(t) = leaf.oldest() {
            leaf.oldest = t;
        } else {
            self.leaves.remove(&key);
        }
        task
    }
}

/// Bounded by queued tasks. A shared lane rotates its ready keyspaces without
/// merging their digest histories or charging one tenant for another's work.
pub(super) struct ReadyQueue {
    tenants: HashMap<u32, TenantQueue>,
    active: VecDeque<u32>,
    config: CopFairnessConfig,
    share_metric: prometheus::Histogram,
}

impl ReadyQueue {
    pub(super) fn new(config: CopFairnessConfig, share_metric: prometheus::Histogram) -> Self {
        Self {
            tenants: HashMap::new(),
            active: VecDeque::new(),
            config,
            share_metric,
        }
    }
    pub(super) fn push(
        &mut self,
        tenant: u32,
        cell: KeyspaceFairTaskCell,
        level: usize,
        request: Option<&CopRequest>,
    ) {
        let active = &mut self.active;
        let config = self.config;
        let metric = &self.share_metric;
        let q = self.tenants.entry(tenant).or_insert_with(|| {
            active.push_back(tenant);
            TenantQueue::new(config, Instant::now(), metric.clone())
        });
        q.push(cell, level, request);
    }
    pub(super) fn pop(&mut self, level: usize) -> Option<KeyspaceFairTaskCell> {
        let id = self.active.pop_front()?;
        let q = self.tenants.get_mut(&id).unwrap();
        let task = q.pop(level, Instant::now());
        if q.leaves.is_empty() {
            self.tenants.remove(&id);
        } else {
            self.active.push_back(id);
        }
        Some(task)
    }
}

#[cfg(test)]
mod tests {
    use yatp::{
        queue::{Extras, TaskCell as _},
        task::future::TaskCell,
    };

    use super::*;
    use crate::yatp_pool::{
        KeyspaceGroupKey,
        cop_fairness::{CopFairness, CopFairnessConfig, CopFairnessMode, CopLimits},
    };

    fn cell(id: u64) -> KeyspaceFairTaskCell {
        KeyspaceFairTaskCell::new(
            TaskCell::new(std::future::pending(), Extras::new_multilevel(id, None)),
            KeyspaceGroupKey::Keyspace(1),
            0,
        )
    }

    #[test]
    fn test_cop_fairness_cpu_shares_borrowing_and_digest_rotation() {
        for digests in [10, 100] {
            let c = Arc::new(CopFairness::new(
                CopFairnessConfig {
                    mode: CopFairnessMode::Observe,
                    ..Default::default()
                },
                "ready-queue",
            ));
            let admit = |digest| {
                c.admit(
                    1,
                    digest,
                    None,
                    0,
                    CopLimits {
                        inflight: 4096,
                        waiting: 4096,
                        executing: 16,
                        bytes: 1024,
                    },
                )
                .unwrap()
            };
            for _ in 0..3 {
                admit(Some([201; 32])).complete();
            }
            let mut tickets = vec![admit(Some([201; 32])), admit(None)];
            for d in 0..digests {
                let r = admit(Some([d; 32]));
                r.observe_scan(0, 40_000);
                tickets.push(r);
            }
            let mut queue = ReadyQueue::new(
                CopFairnessConfig {
                    normal_wait_target: crate::config::ReadableDuration::secs(3600),
                    ..c.config
                },
                c.share_metric(),
            );
            for (i, r) in tickets.iter().enumerate() {
                queue.push(1, cell(i as u64), 0, Some(r));
            }
            let mut counts = vec![0; tickets.len()];
            for _ in 0..8000 {
                let mut task = queue.pop(0).unwrap();
                let i = task.task_cell.mut_extras().task_id() as usize;
                task.cop_dispatch
                    .take()
                    .unwrap()
                    .account(Duration::from_micros(1000));
                counts[i] += 1;
                queue.push(1, task, 0, Some(&tickets[i]));
            }
            assert!((1797..=1803).contains(&counts[0]));
            assert!((997..=1003).contains(&counts[1]));
            let heavy = &counts[2..];
            assert!(heavy.iter().max().unwrap() - heavy.iter().min().unwrap() <= 2);
            let mut queue = ReadyQueue::new(c.config, c.share_metric());
            for i in 0..64 {
                queue.push(1, cell(i), 0, Some(&tickets[2]));
            }
            for i in 0..64 {
                let mut task = queue.pop(0).unwrap();
                assert_eq!(task.task_cell.mut_extras().task_id(), i);
                task.cop_dispatch
                    .take()
                    .unwrap()
                    .account(Duration::from_millis(2));
            }
            assert!(queue.pop(0).is_none());
        }
    }

    #[test]
    fn test_cop_fairness_sustained_normal_delay_reduces_and_recovers_heavy_share() {
        let start = Instant::now();
        let c = CopFairness::new(CopFairnessConfig::default(), "control");
        let mut queue = TenantQueue::new(c.config, start, c.share_metric());
        for second in 1..=2 {
            queue.heavy_cpu.store(100, Ordering::Relaxed);
            queue.control(Some(start), start + Duration::from_secs(second));
        }
        assert_eq!(queue.heavy_share, 600);
        for second in 3..=6 {
            queue.control(None, start + Duration::from_secs(second));
        }
        assert_eq!(queue.heavy_share, 650);
    }
}
