// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, AtomicUsize},
};

use anyhow::{Context, Result, ensure};
use prometheus::IntGauge;
use resource_control::{CpuThrottleConfig, CpuThrottleManager, ReadLimiter};
use tikv::read_pool::{FairGlobalCpuAdmissionController, ReadPool, ReadPoolHandle};
use tikv_util::yatp_pool::{
    DefaultTicker, FairQueueAdmissionController, KeyspaceMetrics, YatpPoolBuilder,
};

use crate::config::{FairGlobalCpuAdmissionConfig, ReadPoolConfig};

pub struct SimulatorReadPool {
    read_pool: ReadPool,
}

impl SimulatorReadPool {
    pub fn new(config: &ReadPoolConfig, keyspace_metrics: Arc<KeyspaceMetrics>) -> Result<Self> {
        let mut builder = YatpPoolBuilder::new(DefaultTicker);
        builder
            .name_prefix("yatp-sim")
            .thread_count(config.workers, config.workers, config.workers)
            .keyspace_metrics(Some(keyspace_metrics.clone()));

        let fair_global_cpu_admission_controller =
            build_fair_global_cpu_admission_controller(&config.fair_global_cpu_admission)?;
        let (pool, keyspace_fair_queue) = if config.keyspace_fairness.enabled {
            let controller = fair_global_cpu_admission_controller
                .as_ref()
                .map(|controller| controller.clone() as Arc<dyn FairQueueAdmissionController>);
            let (pool, queue) = builder.build_keyspace_fair_pool(controller);
            (pool, Some(queue))
        } else {
            ensure!(
                fair_global_cpu_admission_controller.is_none(),
                "fair global CPU admission requires keyspace fairness"
            );
            (builder.build_multi_level_pool(), None)
        };

        // ReadPool requires these gauges for internal bookkeeping. They are
        // deliberately unregistered because they are not part of the
        // simulator report.
        let running_tasks = IntGauge::new(
            "yatp_sim_internal_running_tasks",
            "Internal YATP simulator running task count",
        )?;
        let running_threads = IntGauge::new(
            "yatp_sim_internal_running_threads",
            "Internal YATP simulator running thread count",
        )?;
        let read_pool = ReadPool::Yatp {
            pool,
            keyspace_fair_queue,
            fairness_use_wall_time: Arc::new(AtomicBool::new(
                config.keyspace_fairness.use_wall_time,
            )),
            fairness_slice_precharge_us: Arc::new(AtomicU64::new(
                config.keyspace_fairness.slice_precharge_us,
            )),
            keyspace_metrics: Some(keyspace_metrics),
            running_tasks,
            running_threads,
            max_tasks: Arc::new(AtomicUsize::new(usize::MAX)),
            keyspace_task_limiter: None,
            pool_size: Arc::new(AtomicUsize::new(config.workers)),
            fair_global_cpu_admission_controller,
        };
        Ok(Self { read_pool })
    }

    pub fn handle(&self) -> ReadPoolHandle {
        self.read_pool.handle()
    }

    pub fn shutdown(self) {
        self.read_pool.shutdown();
    }
}

fn build_fair_global_cpu_admission_controller(
    config: &FairGlobalCpuAdmissionConfig,
) -> Result<Option<Arc<FairGlobalCpuAdmissionController>>> {
    if !config.enabled {
        return Ok(None);
    }

    let refill_interval_ms = u64::try_from(config.refill_interval.0.as_millis())
        .context("fair global CPU refill interval is too large")?;
    let mut cpu_config = CpuThrottleConfig::default();
    cpu_config.enabled = true;
    cpu_config.refill_interval_ms = refill_interval_ms;
    let manager = Arc::new(CpuThrottleManager::new(
        cpu_config,
        config.global_cpu_quota_us()?,
        std::collections::HashMap::new(),
    ));

    let mut resource_config = resource_control::Config::default();
    resource_config.enabled = true;
    resource_config.read_enabled = true;
    resource_config.cpu_throttle.enabled = true;
    resource_config.cpu_throttle.refill_interval = config.refill_interval;
    let read_limiter = ReadLimiter::new(resource_config);
    read_limiter.set_cpu_throttle_manager(manager.clone());

    Ok(Some(Arc::new(FairGlobalCpuAdmissionController::new(
        manager,
        read_limiter,
    ))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::KeyspaceMetricStore;

    #[test]
    fn test_pool_installs_fair_global_cpu_admission_controller() {
        let mut config = ReadPoolConfig::default();
        config.workers = 1;
        config.keyspace_fairness.enabled = true;
        config.fair_global_cpu_admission.enabled = true;
        config.fair_global_cpu_admission.max_cpu_cores = 0.5;
        config.fair_global_cpu_admission.refill_interval =
            tikv_util::config::ReadableDuration::millis(10);

        let metric_store = KeyspaceMetricStore::new().unwrap();
        let pool = SimulatorReadPool::new(&config, metric_store.keyspace_metrics()).unwrap();
        assert!(pool.handle().uses_fair_global_cpu_gate());
        pool.shutdown();
    }

    #[test]
    fn test_pool_skips_fair_global_cpu_admission_controller_when_disabled() {
        let mut config = ReadPoolConfig::default();
        config.workers = 1;
        config.keyspace_fairness.enabled = true;

        let metric_store = KeyspaceMetricStore::new().unwrap();
        let pool = SimulatorReadPool::new(&config, metric_store.keyspace_metrics()).unwrap();
        assert!(!pool.handle().uses_fair_global_cpu_gate());
        pool.shutdown();
    }
}
