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
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Instant,
};

use prometheus::{
    Gauge, Opts, Registry,
    core::{Collector, Desc},
    proto::MetricFamily,
};

#[derive(Default)]
pub(crate) struct CompactionDemand {
    pending: Mutex<(usize, Option<Instant>)>,
    running: AtomicUsize,
}

impl CompactionDemand {
    pub(super) fn publish_pending(&self, count: usize, oldest: Option<Instant>) {
        *self.pending.lock().unwrap() = (count, oldest);
    }

    pub(super) fn remote_dispatched(&self) -> RemoteRequestGuard<'_> {
        self.running.fetch_add(1, Ordering::Relaxed);
        RemoteRequestGuard(self)
    }

    fn sample(&self, now: Instant) -> [f64; 3] {
        let (count, oldest) = *self.pending.lock().unwrap();
        [
            count as f64,
            oldest.map_or(0.0, |since| {
                now.saturating_duration_since(since).as_secs_f64()
            }),
            self.running.load(Ordering::Relaxed) as f64,
        ]
    }

    pub(crate) fn register(self: &Arc<Self>, registry: &Registry) {
        let gauges = [
            (
                "tikv_server_pending_tasks",
                "Compactions queued for remote capacity",
            ),
            (
                "tikv_server_pending_tasks_oldest_age_seconds",
                "Age of the oldest compaction queued for remote capacity",
            ),
            (
                "tikv_server_running_tasks",
                "Remote compaction requests in flight from this store",
            ),
        ]
        .map(|(name, help)| {
            Gauge::with_opts(Opts::new(name, help).const_label("workload_type", "compaction"))
                .unwrap()
        });
        registry
            .register(Box::new(DemandCollector {
                demand: self.clone(),
                gauges,
                scrape: Mutex::new(()),
            }))
            .unwrap();
    }
}

pub(super) struct RemoteRequestGuard<'a>(&'a CompactionDemand);

impl Drop for RemoteRequestGuard<'_> {
    fn drop(&mut self) {
        self.0.running.fetch_sub(1, Ordering::Relaxed);
    }
}

struct DemandCollector {
    demand: Arc<CompactionDemand>,
    gauges: [Gauge; 3],
    // Do not let one scrape overwrite another scrape's gauge values.
    scrape: Mutex<()>,
}

impl Collector for DemandCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.gauges.iter().flat_map(Collector::desc).collect()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let _scrape = self.scrape.lock().unwrap();
        self.gauges
            .iter()
            .zip(self.demand.sample(Instant::now()))
            .flat_map(|(gauge, value)| {
                gauge.set(value);
                gauge.collect()
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_compaction_demand_ages_at_scrape_time() {
        let demand = CompactionDemand::default();
        let now = Instant::now();
        assert_eq!(demand.sample(now), [0.0; 3]);
        demand.publish_pending(2, Some(now));
        let request = demand.remote_dispatched();
        assert_eq!(
            demand.sample(now + std::time::Duration::from_secs(61)),
            [2.0, 61.0, 1.0]
        );
        drop(request);
        demand.publish_pending(0, None);
        assert_eq!(demand.sample(now), [0.0; 3]);
    }
}
