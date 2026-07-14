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

use crate::config::{CpuAdmissionMode, GlobalCpuAdmissionConfig, ReadPoolConfig};

pub struct SimulatorReadPool {
    read_pool: ReadPool,
    legacy_read_limiter: Option<ReadLimiter>,
}

impl SimulatorReadPool {
    pub fn new(
        config: &ReadPoolConfig,
        keyspace_count: usize,
        keyspace_metrics: Arc<KeyspaceMetrics>,
    ) -> Result<Self> {
        let mut builder = YatpPoolBuilder::new(DefaultTicker);
        builder
            .name_prefix("yatp-sim")
            .thread_count(config.workers, config.workers, config.workers)
            .keyspace_metrics(Some(keyspace_metrics.clone()));

        let (fair_global_cpu_admission_controller, legacy_read_limiter) =
            build_cpu_admission(config, keyspace_count)?;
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
            pool_size: Arc::new(AtomicUsize::new(config.workers)),
            fair_global_cpu_admission_controller,
        };
        Ok(Self {
            read_pool,
            legacy_read_limiter,
        })
    }

    pub fn handle(&self) -> ReadPoolHandle {
        self.read_pool.handle()
    }

    pub fn legacy_read_limiter(&self) -> Option<ReadLimiter> {
        self.legacy_read_limiter.clone()
    }

    pub fn shutdown(self) {
        self.read_pool.shutdown();
    }
}

fn build_cpu_admission(
    read_pool_config: &ReadPoolConfig,
    keyspace_count: usize,
) -> Result<(
    Option<Arc<FairGlobalCpuAdmissionController>>,
    Option<ReadLimiter>,
)> {
    if read_pool_config.cpu_admission_mode == CpuAdmissionMode::Disabled {
        return Ok((None, None));
    }
    let config: &GlobalCpuAdmissionConfig = &read_pool_config.global_cpu_admission;

    let refill_interval_ms = u64::try_from(config.refill_interval.0.as_millis())
        .context("fair global CPU refill interval is too large")?;
    let cpu_config = CpuThrottleConfig {
        enabled: true,
        refill_interval_ms,
        burst_window_ms: u64::try_from(config.burst_window.0.as_millis())
            .context("global CPU burst window is too large")?,
        enforce_global_limit: true,
        enable_runtime_token_management: true,
        runtime_check_interval_us: config.admit_interval_us,
        per_allocation_us: config.admit_interval_us.saturating_mul(2),
        estimated_cpu_per_request_us: config.admit_interval_us,
        ..Default::default()
    };
    let global_refill_rate_us = config.global_cpu_refill_rate_us()?;
    let keyspace_quotas = if read_pool_config.cpu_admission_mode == CpuAdmissionMode::LegacyGlobal {
        (1..=keyspace_count)
            .map(|id| Ok((u32::try_from(id)?, global_refill_rate_us)))
            .collect::<Result<std::collections::HashMap<_, _>>>()?
    } else {
        std::collections::HashMap::new()
    };
    let manager = Arc::new(CpuThrottleManager::new(
        cpu_config,
        global_refill_rate_us,
        keyspace_quotas,
    ));

    let mut resource_config = resource_control::Config {
        enabled: true,
        read_enabled: true,
        dry_run: config.dry_run,
        ..Default::default()
    };
    resource_config.cpu_throttle.enabled = true;
    resource_config.cpu_throttle.refill_interval = config.refill_interval;
    resource_config.cpu_throttle.burst_window = config.burst_window;
    let read_limiter = ReadLimiter::new(resource_config);
    read_limiter.set_cpu_throttle_manager(manager.clone());

    match read_pool_config.cpu_admission_mode {
        CpuAdmissionMode::FairGlobal => Ok((
            Some(Arc::new(FairGlobalCpuAdmissionController::new(
                manager,
                read_limiter,
            ))),
            None,
        )),
        CpuAdmissionMode::LegacyGlobal => Ok((None, Some(read_limiter))),
        CpuAdmissionMode::Disabled => unreachable!(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::KeyspaceMetricStore;

    #[test]
    fn test_pool_installs_fair_global_cpu_admission_controller() {
        let mut config = ReadPoolConfig {
            workers: 1,
            ..Default::default()
        };
        config.keyspace_fairness.enabled = true;
        config.cpu_admission_mode = CpuAdmissionMode::FairGlobal;
        config.global_cpu_admission.max_cpu_cores = 0.5;
        config.global_cpu_admission.refill_interval =
            tikv_util::config::ReadableDuration::millis(10);
        config.global_cpu_admission.burst_window = tikv_util::config::ReadableDuration::millis(100);

        let metric_store = KeyspaceMetricStore::new().unwrap();
        let pool = SimulatorReadPool::new(&config, 1, metric_store.keyspace_metrics()).unwrap();
        assert!(pool.handle().uses_fair_global_cpu_gate());
        pool.shutdown();
    }

    #[test]
    fn test_pool_skips_fair_global_cpu_admission_controller_when_disabled() {
        let mut config = ReadPoolConfig {
            workers: 1,
            ..Default::default()
        };
        config.keyspace_fairness.enabled = true;

        let metric_store = KeyspaceMetricStore::new().unwrap();
        let pool = SimulatorReadPool::new(&config, 1, metric_store.keyspace_metrics()).unwrap();
        assert!(!pool.handle().uses_fair_global_cpu_gate());
        assert!(pool.legacy_read_limiter().is_none());
        pool.shutdown();
    }

    #[test]
    fn test_pool_installs_legacy_global_cpu_admission() {
        let mut config = ReadPoolConfig {
            workers: 1,
            cpu_admission_mode: CpuAdmissionMode::LegacyGlobal,
            ..Default::default()
        };
        config.global_cpu_admission.max_cpu_cores = 0.5;
        config.global_cpu_admission.refill_interval =
            tikv_util::config::ReadableDuration::millis(10);

        let metric_store = KeyspaceMetricStore::new().unwrap();
        let pool = SimulatorReadPool::new(&config, 1, metric_store.keyspace_metrics()).unwrap();
        assert!(!pool.handle().uses_fair_global_cpu_gate());
        assert!(pool.legacy_read_limiter().is_some());
        pool.shutdown();
    }
}
