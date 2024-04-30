// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use rand::Rng;
use tikv_util::{
    info,
    sys::{get_global_memory_usage, SysQuota},
    time::InstantExt,
};

const WAIT_MIN_MILLIS: u64 = 100;
const SAMPLE_TTL: Duration = Duration::from_secs(60);

#[derive(Clone)]
pub(crate) struct CopLimiter {
    core: Arc<Mutex<CopLimiterCore>>,
    high_mem_usage: u64,
    wait_max_millis: u64,
}

impl CopLimiter {
    pub(crate) fn new(high_mem_ratio: f64, wait_max_duration: Duration) -> Self {
        let mem_limit = SysQuota::memory_limit_in_bytes();
        let high_mem_usage = (mem_limit as f64 * high_mem_ratio) as u64;
        let wait_max_millis =
            std::cmp::max(wait_max_duration.as_millis() as u64, WAIT_MIN_MILLIS * 2);
        Self {
            core: Arc::new(Mutex::new(CopLimiterCore {
                samples: VecDeque::new(),
                keyspace_throughputs: HashMap::new(),
                total_throughput: 0,
            })),
            high_mem_usage,
            wait_max_millis,
        }
    }
}

struct CopLimiterCore {
    samples: VecDeque<CopStatSample>,
    keyspace_throughputs: HashMap<u32, u64>,
    total_throughput: u64,
}

#[derive(Copy, Clone)]
struct CopStatSample {
    keyspace_id: u32,
    resp_size: u64,
    finished_at: Instant,
}

impl CopLimiter {
    pub(crate) fn add_sample(&self, keyspace_id: u32, resp_size: u64, finished_at: Instant) {
        let cop_stat_sample = CopStatSample {
            keyspace_id,
            resp_size,
            finished_at,
        };
        let mut core = self.core.lock().unwrap();
        core.samples.push_front(cop_stat_sample);
        let entry = core
            .keyspace_throughputs
            .entry(cop_stat_sample.keyspace_id)
            .or_insert(0);
        *entry += cop_stat_sample.resp_size;
        core.total_throughput += cop_stat_sample.resp_size;
        while let Some(&back) = core.samples.back() {
            let sample_elapsed = finished_at.saturating_duration_since(back.finished_at);
            if sample_elapsed > SAMPLE_TTL {
                let entry = core
                    .keyspace_throughputs
                    .get_mut(&back.keyspace_id)
                    .unwrap();
                *entry -= back.resp_size;
                if *entry == 0 {
                    core.keyspace_throughputs.remove(&back.keyspace_id);
                }
                core.total_throughput -= back.resp_size;
                core.samples.pop_front();
            } else {
                break;
            }
        }
    }

    fn is_high_throughput(&self, keyspace_id: u32) -> bool {
        let core = self.core.lock().unwrap();
        let throughput = core
            .keyspace_throughputs
            .get(&keyspace_id)
            .cloned()
            .unwrap_or(0);
        let avg_throughput = core.total_throughput / core.keyspace_throughputs.len() as u64;
        throughput >= avg_throughput
    }

    pub(crate) async fn wait_for_high_mem_usage(
        &self,
        keyspace_id: u32,
        timeout: Duration,
    ) -> bool {
        let usage = get_global_memory_usage();
        if usage < self.high_mem_usage {
            return true;
        }
        if !self.is_high_throughput(keyspace_id) {
            return true;
        }
        let start = Instant::now();
        while start.saturating_elapsed() < timeout {
            // random sleep to avoid thundering herd
            let wait_millis = rand::thread_rng().gen_range(WAIT_MIN_MILLIS..self.wait_max_millis);
            let wait_dur = Duration::from_millis(wait_millis);
            info!(
                "wait for memory high usage";
                "keyspace_id" => keyspace_id,
                "wait_dur" => ?wait_dur,
                "mem_usage" => usage,
            );
            tokio::time::sleep(wait_dur).await;
            if get_global_memory_usage() < self.high_mem_usage {
                return true;
            }
        }
        info!(
            "wait memory high usage timeout";
            "keyspace_id" => keyspace_id,
        );
        false
    }
}
