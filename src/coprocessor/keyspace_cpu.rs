// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{ops::Deref, sync::Arc};

use collections::HashMap;
use lazy_static::lazy_static;
use parking_lot::Mutex;
use prometheus::{
    IntCounterVec, Opts,
    core::{Collector, Desc},
    local::LocalIntCounter,
    proto::MetricFamily,
};
use tikv_util::time::{Duration, Instant};

// the duration that keyspace cpu count not updated will be removed.
const EVICT_STALE_METRIC_DUR: Duration = Duration::from_secs(600);

lazy_static! {
    static ref KEY_SPACE_CPU_COLLECTOR: KeyspaceCpuCollector = KeyspaceCpuCollector::new();
}

pub fn register_keyspace_cpu_metric() {
    if let Err(e) = prometheus::register(Box::new(KEY_SPACE_CPU_COLLECTOR.clone())) {
        tikv_util::warn!("register keyspace cpu metrics failed"; "err" => ?e);
    }
}

pub fn get_keyspace_cpu_local_metric(keyspace_id: u32) -> LocalIntCounter {
    let id_str = format!("{}", keyspace_id);
    KEY_SPACE_CPU_COLLECTOR
        .metrics
        .get_metric_with_label_values(&[&id_str])
        .unwrap()
        .local()
}

struct LastestCpu {
    cpu_us: u64,
    updated_at: Instant,
}

#[derive(Clone)]
struct KeyspaceCpuCollector {
    inner: Arc<KeyspaceCpuCollectorInner>,
}

impl Deref for KeyspaceCpuCollector {
    type Target = KeyspaceCpuCollectorInner;
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

struct KeyspaceCpuCollectorInner {
    metrics: IntCounterVec,
    // keyspace --> lastest_update_value used for eviction.
    latest_stats: Mutex<HashMap<u32, LastestCpu>>,
}

impl KeyspaceCpuCollector {
    fn new() -> Self {
        let metrics = IntCounterVec::new(
            Opts::new(
                "tikv_coprocessor_keyspace_handle_duration_total",
                "Keyspace coprocessor CPU time in micro seconds.",
            ),
            &["keyspace_id"],
        )
        .unwrap();
        Self {
            inner: Arc::new(KeyspaceCpuCollectorInner {
                metrics,
                latest_stats: Mutex::default(),
            }),
        }
    }
}

impl Collector for KeyspaceCpuCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.metrics.desc()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let mut lastest_stats = self.latest_stats.lock();
        let metrics = self.metrics.collect();
        let now = Instant::now_coarse();
        for mf in &metrics {
            for m in mf.get_metric() {
                let label = &m.get_label()[0];
                assert_eq!(label.get_name(), "keyspace_id");
                let total_cpu = m.get_counter().get_value() as u64;
                let keyspace_id: u32 = label.get_value().parse().unwrap();
                if let Some(v) = lastest_stats.get_mut(&keyspace_id) {
                    if v.cpu_us < total_cpu {
                        v.cpu_us = total_cpu;
                        v.updated_at = now;
                    }
                } else {
                    lastest_stats.insert(
                        keyspace_id,
                        LastestCpu {
                            cpu_us: total_cpu,
                            updated_at: now,
                        },
                    );
                }
            }
        }

        // remove outdate metrics labels.
        lastest_stats.retain(|id, stat| {
            let expired = now.saturating_duration_since(stat.updated_at) >= EVICT_STALE_METRIC_DUR;
            if expired {
                let id_str = format!("{}", *id);
                let _ = self.metrics.remove_label_values(&[&id_str]);
            }
            !expired
        });

        metrics
    }
}
