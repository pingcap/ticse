// Copyright 2025 PingCAP, Inc.

use std::sync::{Arc, Mutex};

use tikv_util::{info, sys::SysQuota, warn};

use crate::{
    Config, CpuThrottleConfig, CpuType, ReadLimiter, ResourceEvent, ResourceType, Severity,
    SeverityThreshold, TotalCpuMonitor, TransferLeaderLimiter,
    metrics::{CPU_USAGE_MONITOR_GLOBAL, CPU_USAGE_MONITOR_KEYSPACE, keyspace_label},
    usage::{KeyspaceInstantUsages, Usages},
};

#[async_trait::async_trait]
pub trait ResourceSubscriber: Send + Sync {
    fn on_event(&mut self, event: &ResourceEvent);
}

pub struct ReadSubscriberData {
    pub(crate) config: Config,
    pub(crate) max_cpu_time: f64,
    pub(crate) global_cpu_ratio: f64,
    pub(crate) read_limiter: ReadLimiter,
    pub(crate) cpu_throttle_manager: Option<Arc<crate::CpuThrottleManager>>,
}

impl ReadSubscriberData {
    pub fn new(read_limiter: ReadLimiter, config: Config) -> Self {
        let mut subscriber = ReadSubscriberData {
            config: config.clone(),
            max_cpu_time: Default::default(),
            global_cpu_ratio: 0.0,
            read_limiter,
            cpu_throttle_manager: None,
        };
        subscriber.update_config(&config);
        subscriber
    }

    pub fn set_cpu_throttle_manager(&mut self, manager: Arc<crate::CpuThrottleManager>) {
        self.cpu_throttle_manager = Some(manager);
    }

    pub fn update_config(&mut self, new_config: &Config) {
        let window_secs = new_config.window_size.as_secs_f64();
        let cpu_cores = SysQuota::cpu_cores_quota().max(1.0);
        self.max_cpu_time = cpu_cores * new_config.max_read_cpu_ratio * window_secs;
        if self.config.dry_run != new_config.dry_run {
            if let (true, Some(manager)) = (
                self.config.dry_run && !new_config.dry_run,
                self.cpu_throttle_manager.as_ref(),
            ) {
                manager.reset_fair_global_cpu_after_dry_run();
            }
            self.read_limiter.update_dry_run(new_config.dry_run);
        }
        if let Some(ref manager) = self.cpu_throttle_manager {
            let old_cpu = &self.config.cpu_throttle;
            let new_cpu = &new_config.cpu_throttle;
            let old_cpu_throttle_enabled = self.config.get_cpu_throttle_enabled();
            let new_cpu_throttle_enabled = new_config.get_cpu_throttle_enabled();
            let old_tenant_cap_enabled = old_cpu.tenant_max_cpu_ratio > 0.0;
            let new_tenant_cap_enabled = new_cpu.tenant_max_cpu_ratio > 0.0;

            // Disable first so all following settings changes happen while
            // request admission is bypassed. Enabling is published last.
            if old_cpu_throttle_enabled && !new_cpu_throttle_enabled {
                manager.update_enabled(false);
            }

            if self.config.debug != new_config.debug {
                manager.update_debug(new_config.debug);
            }

            if self.config.max_read_cpu_ratio != new_config.max_read_cpu_ratio {
                let refill_interval_ms = manager.refill_interval_ms();
                let global_cpu_us = (cpu_cores
                    * new_config.max_read_cpu_ratio
                    * refill_interval_ms as f64
                    * 1000.0) as u64;
                // Keep this before update_enabled(true): enabling replaces the
                // buckets and intentionally sizes the fresh lifecycle from
                // the base refill rate updated here.
                manager.update_global_cpu_budget(global_cpu_us);
            }

            if old_tenant_cap_enabled && !new_tenant_cap_enabled {
                manager.update_tenant_max_cpu_ratio(0.0);
            }

            if old_cpu.tenant_cap_idle_ttl != new_cpu.tenant_cap_idle_ttl {
                manager.update_tenant_cap_idle_ttl(new_cpu.tenant_cap_idle_ttl.as_millis());
            }

            if old_cpu.enable_dynamic_adjustment != new_cpu.enable_dynamic_adjustment
                || old_cpu.high_watermark != new_cpu.high_watermark
                || old_cpu.low_watermark != new_cpu.low_watermark
                || old_tenant_cap_enabled != new_tenant_cap_enabled
            {
                manager.update_dynamic_adjustment(
                    new_cpu.enable_dynamic_adjustment,
                    new_cpu.high_watermark,
                    new_cpu.low_watermark,
                );
            }

            if old_cpu.low_priority_dag_global_enabled != new_cpu.low_priority_dag_global_enabled
                || old_cpu.low_priority_dag_global_ratio != new_cpu.low_priority_dag_global_ratio
                || old_tenant_cap_enabled != new_tenant_cap_enabled
            {
                manager.update_low_priority_dag_settings(
                    new_cpu.low_priority_dag_global_enabled,
                    new_cpu.low_priority_dag_global_ratio,
                );
            }

            if old_cpu.enable_fair_allocation != new_cpu.enable_fair_allocation
                || old_cpu.fair_allocation_threshold != new_cpu.fair_allocation_threshold
                || old_tenant_cap_enabled != new_tenant_cap_enabled
            {
                manager.update_fair_allocation(
                    new_cpu.enable_fair_allocation,
                    new_cpu.fair_allocation_threshold,
                );
            }

            if old_cpu.enforce_global_limit != new_cpu.enforce_global_limit
                || old_tenant_cap_enabled != new_tenant_cap_enabled
            {
                manager.update_enforce_global_limit(new_cpu.enforce_global_limit);
            }

            if old_cpu.enable_pd_service_limit != new_cpu.enable_pd_service_limit
                || old_cpu_throttle_enabled != new_cpu_throttle_enabled
                || old_tenant_cap_enabled != new_tenant_cap_enabled
                || self.config.max_read_cpu_ratio != new_config.max_read_cpu_ratio
                || old_cpu.pd_service_limit_fetch_interval
                    != new_cpu.pd_service_limit_fetch_interval
                || old_cpu.pd_service_limit_request_timeout
                    != new_cpu.pd_service_limit_request_timeout
                || old_cpu.pd_override_config != new_cpu.pd_override_config
                || old_cpu.keyspace_cpu_quotas != new_cpu.keyspace_cpu_quotas
            {
                // Push the latest PD config into the resident fetcher *before*
                // flipping the enabled flag, so the first fetch after a
                // cap -> PD service_limit transition uses fresh config rather
                // than startup-time values.
                self.read_limiter
                    .reconfigure_service_limit_fetcher(&new_config.to_cpu_throttle_config());
                manager.update_pd_service_limit_enabled(
                    new_cpu.enable_pd_service_limit && !new_tenant_cap_enabled,
                );
            }

            if old_cpu.enable_burst != new_cpu.enable_burst
                || old_cpu.burst_threshold != new_cpu.burst_threshold
                || old_cpu.keyspace_burst_enabled != new_cpu.keyspace_burst_enabled
                || old_tenant_cap_enabled != new_tenant_cap_enabled
            {
                let keyspace_burst_enabled = CpuThrottleConfig::parse_keyspace_burst_enabled(
                    &new_cpu.keyspace_burst_enabled,
                );
                manager.update_burst_settings(
                    new_cpu.enable_burst,
                    new_cpu.burst_threshold,
                    keyspace_burst_enabled,
                );
            }

            if (new_tenant_cap_enabled || !old_tenant_cap_enabled)
                && old_cpu.tenant_max_cpu_ratio != new_cpu.tenant_max_cpu_ratio
            {
                manager.update_tenant_max_cpu_ratio(new_cpu.tenant_max_cpu_ratio);
            }

            if old_cpu.keyspace_cpu_quotas != new_cpu.keyspace_cpu_quotas {
                let refill_interval_ms = manager.refill_interval_ms();
                let quotas = CpuThrottleConfig::parse_keyspace_quotas(
                    &new_cpu.keyspace_cpu_quotas,
                    refill_interval_ms,
                );
                manager.update_config_keyspace_quotas(quotas);
            }

            if old_cpu.refill_interval != new_cpu.refill_interval {
                warn!(
                    "[CPU throttle] refill-interval change requires restart to take effect";
                    "old" => ?old_cpu.refill_interval,
                    "new" => ?new_cpu.refill_interval,
                );
            }
            if old_cpu.burst_window != new_cpu.burst_window {
                warn!(
                    "[CPU throttle] burst-window change requires restart to take effect";
                    "old" => ?old_cpu.burst_window,
                    "new" => ?new_cpu.burst_window,
                );
            }

            if !old_cpu_throttle_enabled && new_cpu_throttle_enabled {
                manager.update_enabled(true);
                if manager.pd_service_limit_enabled() {
                    // `reconfigure` wakes the resident fetcher before enable is
                    // published. Wake it again after publication so even a
                    // fetcher that consumed the first wake while dormant starts
                    // the first eligible fetch promptly.
                    self.read_limiter.wake_service_limit_fetcher();
                }
            }
        }
        self.config = new_config.clone()
    }

    pub fn on_usages(&mut self, usages: &Usages) {
        match usages {
            Usages::Global { usages } => {
                let cpu_time = usages.cpu_time();

                let read_pool_cpu_ratio = cpu_time / self.max_cpu_time;

                // Warn if CPU ratio exceeds 1.0 (CPU time exceeded max expected)
                if read_pool_cpu_ratio > 1.0 {
                    tikv_util::warn!(
                        "Global CPU ratio exceeded 1.0";
                        "cpu_time" => cpu_time,
                        "max_cpu_time" => self.max_cpu_time,
                        "ratio" => read_pool_cpu_ratio,
                        "resource_type" => ?usages.resource_type,
                    );
                }

                // Save the global CPU ratio for later use in Keyspace events
                self.global_cpu_ratio = read_pool_cpu_ratio;
                info!(
                    "read subscriber on_usages Global {:?} {:?} cpu_time {} max_cpu_time {} read_pool_cpu_ratio {}",
                    usages.resource_type,
                    usages.total(),
                    cpu_time,
                    self.max_cpu_time,
                    read_pool_cpu_ratio,
                );

                // Update CPU usage gauge metric
                CPU_USAGE_MONITOR_GLOBAL.set(read_pool_cpu_ratio);

                // Update CPU throttle manager with global CPU ratio
                if let Some(ref manager) = self.cpu_throttle_manager {
                    // Only update global ratio, preserve existing keyspace ratios
                    // The keyspace ratios will be updated when we receive Keyspace usages
                    manager.update_global_ratio(read_pool_cpu_ratio);
                    manager.adjust_refill_rates();
                }
            }
            Usages::Keyspace { usages } => {
                if self.config.debug {
                    info!(
                        "read subscriber on_usages Keyspace {:?} {:?}",
                        usages.resource_type,
                        usages.total(),
                    );
                }

                if let ResourceType::Cpu {
                    cpu_type: CpuType::UnifiedReadPool,
                } = usages.resource_type
                {
                    self.on_keyspace_cpu_usages(usages);
                }
            }
        };
    }

    fn on_keyspace_cpu_usages(&mut self, usages: &KeyspaceInstantUsages) {
        if let Some(ref manager) = self.cpu_throttle_manager {
            let mut keyspace_ratios = std::collections::HashMap::new();

            for (keyspace_id, keyspace_usage) in &usages.usages {
                let keyspace_cpu_time = keyspace_usage.cpu_time();
                let keyspace_cpu_ratio = if self.max_cpu_time > 0.0 {
                    keyspace_cpu_time / self.max_cpu_time
                } else {
                    0.0
                };

                if keyspace_cpu_ratio > 1.0 {
                    warn!(
                        "Keyspace CPU ratio exceeded 1.0";
                        "keyspace_id" => keyspace_id,
                        "cpu_time" => keyspace_cpu_time,
                        "max_cpu_time" => self.max_cpu_time,
                        "ratio" => keyspace_cpu_ratio,
                    );
                }

                keyspace_ratios.insert(*keyspace_id, keyspace_cpu_ratio);

                let keyspace_label = keyspace_label(*keyspace_id);
                CPU_USAGE_MONITOR_KEYSPACE
                    .with_label_values(&[keyspace_label.as_ref()])
                    .set(keyspace_cpu_ratio);
            }

            manager.update_usage(self.global_cpu_ratio, keyspace_ratios);
            manager.adjust_refill_rates();
        }
    }
}

#[derive(Clone)]
pub struct ReadSubscriber {
    pub(crate) data: Arc<Mutex<ReadSubscriberData>>,
}

impl ReadSubscriber {
    pub fn new(read_limiter: ReadLimiter, config: Config) -> Self {
        let mut subscriber = ReadSubscriber {
            data: Arc::new(Mutex::new(ReadSubscriberData::new(
                read_limiter,
                config.clone(),
            ))),
        };
        subscriber.update_config(&config);
        subscriber
    }

    pub fn update_config(&mut self, config: &Config) {
        let mut data = self.data.lock().unwrap();
        data.update_config(config);
    }

    pub fn on_usages(&mut self, usages: &Usages) {
        let mut data = self.data.lock().unwrap();
        data.on_usages(usages);
    }

    pub fn set_cpu_throttle_manager(&mut self, manager: Arc<crate::CpuThrottleManager>) {
        let mut data = self.data.lock().unwrap();
        data.set_cpu_throttle_manager(manager);
    }
}

#[async_trait::async_trait]
impl ResourceSubscriber for ReadSubscriber {
    fn on_event(&mut self, event: &ResourceEvent) {
        match event {
            ResourceEvent::DispatchUsages(usages) => {
                self.on_usages(usages);
            }
            ResourceEvent::UpdateConfig(config) => self.update_config(config),
            _ => {}
        }
    }
}

pub struct TotalCpuSubscriberData {
    cpu_cores: f64,
    monitor: Arc<TotalCpuMonitor>,
    enabled: bool,
}

impl TotalCpuSubscriberData {
    pub fn new(monitor: Arc<TotalCpuMonitor>, config: Config) -> Self {
        let mut subscriber = Self {
            cpu_cores: SysQuota::cpu_cores_quota().max(1.0),
            monitor,
            enabled: config.enabled,
        };
        subscriber.update_config(&config);
        subscriber
    }

    fn update_config(&mut self, config: &Config) {
        self.monitor
            .set_max_staleness(config.stats_interval.0.saturating_mul(2));
        if self.enabled && !config.enabled {
            self.monitor.clear();
        }
        self.enabled = config.enabled;
    }

    fn on_usages(&mut self, usages: &Usages) {
        let Usages::Global { usages } = usages else {
            return;
        };
        let interval = usages.usages.duration().as_secs_f64();
        if interval <= 0.0 {
            self.monitor.clear();
            return;
        }
        let total_cpu_ratio = usages.cpu_time() / (self.cpu_cores * interval);
        self.monitor.set_ratio(total_cpu_ratio);
    }
}

#[derive(Clone)]
pub struct TotalCpuSubscriber {
    pub(crate) data: Arc<Mutex<TotalCpuSubscriberData>>,
}

impl TotalCpuSubscriber {
    pub fn new(monitor: Arc<TotalCpuMonitor>, config: Config) -> Self {
        Self {
            data: Arc::new(Mutex::new(TotalCpuSubscriberData::new(monitor, config))),
        }
    }
}

#[async_trait::async_trait]
impl ResourceSubscriber for TotalCpuSubscriber {
    fn on_event(&mut self, event: &ResourceEvent) {
        match event {
            ResourceEvent::DispatchUsages(usages) => self.data.lock().unwrap().on_usages(usages),
            ResourceEvent::UpdateConfig(config) => {
                self.data.lock().unwrap().update_config(config);
            }
            _ => {}
        }
    }
}

pub struct TransferLeaderSubscriberData {
    pub(crate) config: Config,
    pub(crate) max_transfer_leader: u64,
    pub(crate) severity_threshold: SeverityThreshold,
    #[allow(dead_code)]
    pub(crate) transfer_leader_severity: Severity,
    pub(crate) usages: KeyspaceInstantUsages,
    pub(crate) transfer_leader_limiter: TransferLeaderLimiter,
}

impl TransferLeaderSubscriberData {
    pub fn new(transfer_leader_limiter: TransferLeaderLimiter, config: Config) -> Self {
        let mut subscriber = TransferLeaderSubscriberData {
            config: config.clone(),
            max_transfer_leader: Default::default(),
            severity_threshold: Default::default(),
            transfer_leader_severity: Default::default(),
            usages: Default::default(),
            transfer_leader_limiter,
        };
        subscriber.update_config(&config);
        subscriber
    }

    pub fn update_config(&mut self, new_config: &Config) {
        let window_secs = new_config.window_size.as_secs_f64();
        self.max_transfer_leader =
            (new_config.max_read_bytes_per_core_per_second.0 as f64 * window_secs) as u64;
        self.severity_threshold = SeverityThreshold::from_config(new_config);
        if self.config.get_transfer_leader_enabled() != new_config.get_transfer_leader_enabled() {
            self.transfer_leader_limiter
                .update_enabled(new_config.get_transfer_leader_enabled());
        }
        if self.config.limiter_stats_interval != new_config.limiter_stats_interval {
            self.transfer_leader_limiter
                .update_stats_interval(new_config.limiter_stats_interval.0);
        }
        if self.config.max_transfer_leader_per_second != new_config.max_transfer_leader_per_second {
            self.transfer_leader_limiter
                .update_limit(new_config.max_transfer_leader_per_second);
        }
        self.config = new_config.clone()
    }

    pub fn on_usages(&mut self, usages: &Usages) {
        // TODO: Collect metrics affected by transfer leader to dynamically adjust the
        // transfer leader speed.
        match usages {
            Usages::Global { usages } => {
                info!(
                    "transfer leader subscriber on_usages Global {:?} {:?}",
                    usages.resource_type,
                    usages.total(),
                );
            }
            Usages::Keyspace { usages } => {
                self.usages = usages.clone();
                info!(
                    "transfer leader subscriber on_usages Keyspace {:?} {:?}",
                    usages.resource_type,
                    usages.total(),
                );
            }
        };
        self.transfer_leader_limiter
            .update_limit(self.max_transfer_leader);
    }
}

#[derive(Clone)]
pub struct TransferLeaderSubscriber {
    pub(crate) data: Arc<Mutex<TransferLeaderSubscriberData>>,
}

impl TransferLeaderSubscriber {
    pub fn new(transfer_leader_limiter: TransferLeaderLimiter, config: Config) -> Self {
        let mut subscriber = TransferLeaderSubscriber {
            data: Arc::new(Mutex::new(TransferLeaderSubscriberData::new(
                transfer_leader_limiter,
                config.clone(),
            ))),
        };
        subscriber.update_config(&config);
        subscriber
    }

    pub fn update_config(&mut self, config: &Config) {
        let mut data = self.data.lock().unwrap();
        data.update_config(config);
    }

    pub fn on_usages(&mut self, usages: &Usages) {
        let mut data = self.data.lock().unwrap();
        data.on_usages(usages);
    }
}

#[async_trait::async_trait]
impl ResourceSubscriber for TransferLeaderSubscriber {
    fn on_event(&mut self, event: &ResourceEvent) {
        match event {
            ResourceEvent::DispatchUsages(usages) => {
                self.on_usages(usages);
            }
            ResourceEvent::UpdateConfig(config) => self.update_config(config),
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::Arc,
        time::{Duration, Instant},
    };

    use pd_client::PdClient;
    use security::{GetSecurityManager, SecurityManager};

    use super::*;
    use crate::{
        CpuThrottleManager, ResourceValue, ServiceLimitFetcher,
        usage::{GlobalInstantUsages, InstantUsage, InstantUsages},
    };

    struct NoopPdClient;

    impl GetSecurityManager for NoopPdClient {
        fn get_security_mgr(&self) -> Arc<SecurityManager> {
            Arc::new(SecurityManager::default())
        }
    }

    impl PdClient for NoopPdClient {}

    fn build_global_cpu_usages(
        cpu_type: CpuType,
        first: (Instant, f64),
        second: (Instant, f64),
    ) -> Usages {
        Usages::Global {
            usages: GlobalInstantUsages {
                resource_type: ResourceType::Cpu { cpu_type },
                usages: InstantUsages {
                    usages: vec![
                        InstantUsage {
                            instant: first.0,
                            usage: ResourceValue::CpuTime { value: first.1 },
                        },
                        InstantUsage {
                            instant: second.0,
                            usage: ResourceValue::CpuTime { value: second.1 },
                        },
                    ],
                },
            },
        }
    }

    #[test]
    fn test_total_cpu_subscriber_updates_monitor_ratio() {
        let monitor = Arc::new(TotalCpuMonitor::default());
        let mut subscriber = TotalCpuSubscriber::new(monitor.clone(), Config::default());
        let start = Instant::now();
        let end = start + Duration::from_secs(2);
        let cpu_cores = SysQuota::cpu_cores_quota().max(1.0);
        let expected_ratio = 0.5;
        let cpu_delta = cpu_cores * 2.0 * expected_ratio;
        subscriber.on_event(&ResourceEvent::DispatchUsages(build_global_cpu_usages(
            CpuType::Total,
            (start, 10.0),
            (end, 10.0 + cpu_delta),
        )));
        let ratio = monitor.ratio().unwrap();
        assert!(
            (ratio - expected_ratio).abs() < 1e-6,
            "expected ratio {expected_ratio}, got {ratio}"
        );
    }

    #[test]
    fn test_total_cpu_subscriber_clears_monitor_only_when_disabled() {
        let monitor = Arc::new(TotalCpuMonitor::default());
        let mut config = Config::default();
        config.enabled = true;
        let mut subscriber = TotalCpuSubscriber::new(monitor.clone(), config.clone());
        monitor.set_ratio(0.42);

        config.enabled = false;
        subscriber.on_event(&ResourceEvent::UpdateConfig(config.clone()));
        assert!(monitor.ratio().is_none());

        monitor.set_ratio(0.24);
        subscriber.on_event(&ResourceEvent::UpdateConfig(config));
        assert_eq!(monitor.ratio(), Some(0.24));
    }

    #[test]
    fn test_total_cpu_monitor_returns_none_when_ratio_is_stale() {
        let monitor = TotalCpuMonitor::default();
        monitor.set_max_staleness(Duration::ZERO);
        monitor.set_ratio(0.42);
        std::thread::sleep(Duration::from_millis(1));
        assert!(monitor.ratio().is_none());
    }

    #[test]
    fn test_tenant_cap_hot_update_rewrites_config_quota_before_removal() {
        let keyspace_id = 991002;
        let mut old_config = Config::default();
        old_config.enabled = true;
        old_config.cpu_throttle.enabled = true;
        old_config.cpu_throttle.enforce_global_limit = true;
        old_config.cpu_throttle.enable_pd_service_limit = false;
        old_config.cpu_throttle.keyspace_cpu_quotas = format!("{keyspace_id}:1000");

        let read_limiter = ReadLimiter::new(old_config.clone());
        let mut data = ReadSubscriberData::new(read_limiter, old_config.clone());
        let manager = Arc::new(CpuThrottleManager::new(
            old_config.to_cpu_throttle_config(),
            200_000,
            old_config.to_cpu_throttle_config().keyspace_cpu_us(),
        ));
        data.set_cpu_throttle_manager(manager.clone());

        let mut new_config = old_config;
        new_config.cpu_throttle.keyspace_cpu_quotas.clear();
        new_config.cpu_throttle.tenant_max_cpu_ratio = 0.4;

        data.update_config(&new_config);

        let expected_quota = (SysQuota::cpu_cores_quota().max(1.0) * 0.4 * 100.0 * 1000.0) as u64;
        assert_eq!(
            manager.keyspace_available(keyspace_id),
            Some(expected_quota)
        );
    }

    #[test]
    fn test_effective_cpu_throttle_switch_and_global_budget_hot_update() {
        let old_config = Config::default();
        let read_limiter = ReadLimiter::new(old_config.clone());
        let manager = Arc::new(CpuThrottleManager::new(
            old_config.to_cpu_throttle_config(),
            100_000,
            std::collections::HashMap::new(),
        ));
        read_limiter.set_cpu_throttle_manager(manager.clone());
        let fetcher = ServiceLimitFetcher::new_for_test(
            Arc::new(NoopPdClient),
            manager.clone(),
            old_config.to_cpu_throttle_config(),
        );
        read_limiter.set_service_limit_fetcher(fetcher.clone());
        let mut data = ReadSubscriberData::new(read_limiter.clone(), old_config.clone());
        data.set_cpu_throttle_manager(manager.clone());

        assert!(!manager.is_enabled());
        assert!(!read_limiter.is_cpu_throttle_enabled());

        let mut resource_only = old_config.clone();
        resource_only.enabled = true;
        data.update_config(&resource_only);
        assert!(!manager.is_enabled());

        let mut cpu_enabled = resource_only;
        cpu_enabled.cpu_throttle.enabled = true;
        data.update_config(&cpu_enabled);
        assert!(manager.is_enabled());
        assert!(read_limiter.is_cpu_throttle_enabled());
        assert_eq!(
            fetcher.wake_generation_for_test(),
            2,
            "reconfigure wake must be followed by a post-enable wake"
        );

        let mut ratio_updated = cpu_enabled;
        ratio_updated.max_read_cpu_ratio = 0.25;
        data.update_config(&ratio_updated);
        let expected_global_cpu_us = (SysQuota::cpu_cores_quota().max(1.0)
            * ratio_updated.max_read_cpu_ratio
            * manager.refill_interval_ms() as f64
            * 1000.0) as u64;
        assert_eq!(manager.global_refill_rate(), expected_global_cpu_us);

        let mut resource_disabled = ratio_updated;
        resource_disabled.enabled = false;
        data.update_config(&resource_disabled);
        assert!(!manager.is_enabled());
        assert!(!read_limiter.is_cpu_throttle_enabled());
    }
}
