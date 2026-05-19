// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    ops::{Deref, DerefMut},
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

use tikv_util::info;

use crate::{
    AtomicDuration, Config, CpuType, GlobalInstantUsages, HottestResource, Metric, PressureMonitor,
    PressureSignals, PressureSnapshot, ResourceEvent, ResourceSubscriber, ResourceType,
    ResourceUsage, Scope, TimeUnit, Usages, WriteAdmissionController, WritePressureSource,
};

#[async_trait::async_trait]
pub trait ResourceHub: Send + Sync {
    fn register_subscriber(
        &self,
        resource_type: ResourceType,
        subscriber: Box<dyn ResourceSubscriber>,
    );
    fn on_events(&self, events: &[ResourceEvent]) -> bool /* stop */;
}

#[derive(Clone)]
pub struct EventHub {
    pub(crate) core: Arc<EventHubCore>,
}

pub struct EventHubCore {
    pub(crate) enabled: AtomicBool,
    pub(crate) dry_run: AtomicBool,
    pub(crate) debug: AtomicBool,
    pub(crate) stopped: AtomicBool,
    pub(crate) stats_interval: AtomicDuration,
    pub(crate) data: RwLock<EventHubData>,
}

impl EventHubCore {
    pub(crate) fn new(config: Config, usage: ResourceUsage) -> Self {
        Self {
            enabled: AtomicBool::from(config.enabled),
            dry_run: AtomicBool::from(config.dry_run),
            debug: AtomicBool::from(config.debug),
            stopped: AtomicBool::from(false),
            stats_interval: AtomicDuration::new(config.stats_interval.0, TimeUnit::Millisecond),
            data: RwLock::new(EventHubData::new(config, usage)),
        }
    }
}

impl Deref for EventHub {
    type Target = EventHubCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

pub struct EventHubData {
    pub(crate) config: Config,
    pub(crate) whitelist_keyspace_ids: Vec<u32>,
    pub(crate) ignore_keyspace_ids: Vec<u32>,
    pub(crate) usage: ResourceUsage,
    pub(crate) subscribers: HashMap<ResourceType, Vec<Box<dyn ResourceSubscriber>>>,
    pub(crate) metrics: Option<Vec<Metric>>,
    pub(crate) write_pressure: Option<WritePressureRuntime>,
}

pub(crate) struct WritePressureRuntime {
    controller: Option<WriteAdmissionController>,
    monitor: PressureMonitor,
    pressure_source: Arc<dyn WritePressureSource>,
    last_debug_log: Option<Instant>,
}

impl WritePressureRuntime {
    fn new(
        config: &crate::WriteAdmissionConfig,
        controller: Option<WriteAdmissionController>,
        pressure_source: Arc<dyn WritePressureSource>,
    ) -> Self {
        Self {
            controller,
            monitor: PressureMonitor::new(config.budget_pressure_window),
            pressure_source,
            last_debug_log: None,
        }
    }
}

impl EventHubData {
    pub(crate) fn new(config: Config, usage: ResourceUsage) -> Self {
        let whitelist_keyspace_ids =
            serde_json::from_str::<Vec<u32>>(&config.whitelist_keyspace_ids).unwrap_or_default();
        let ignore_keyspace_ids =
            serde_json::from_str::<Vec<u32>>(&config.ignore_keyspace_ids).unwrap_or_default();
        Self {
            config: config.clone(),
            whitelist_keyspace_ids,
            ignore_keyspace_ids,
            usage,
            subscribers: HashMap::new(),
            metrics: Some(Vec::new()),
            write_pressure: None,
        }
    }

    pub(crate) fn get_keyspace_usage(
        &self,
        resource_type: ResourceType,
        keyspace_id: u32,
    ) -> Option<GlobalInstantUsages> {
        self.usage.get_keyspace_usage(resource_type, keyspace_id)
    }

    fn allow(&mut self, keyspace_id: u32) -> bool {
        if !self.whitelist_keyspace_ids.is_empty()
            && !self.whitelist_keyspace_ids.contains(&keyspace_id)
        {
            return false;
        }
        !self.ignore_keyspace_ids.contains(&keyspace_id)
    }

    fn collect_metric(&mut self, metric: &Metric) {
        let keyspace_id = match metric.scope {
            Scope::Region {
                keyspace_id,
                region_id: _,
            } => Some(keyspace_id),
            Scope::Keyspace { keyspace_id } => Some(keyspace_id),
            Scope::Global => None,
        };

        if let Some(keyspace_id) = keyspace_id {
            if !self.allow(keyspace_id) {
                return;
            }
        }
        self.usage.on_metric(metric);
    }

    fn should_collect_for_write_pressure(&self, metric: &Metric) -> bool {
        if !self.config.write_admission.pressure_monitor_enabled {
            return false;
        }
        matches!(metric.scope, Scope::Global)
            && matches!(
                metric.resource.resource_type(),
                ResourceType::Cpu {
                    cpu_type: CpuType::Scheduler | CpuType::RaftWorker | CpuType::Apply,
                }
            )
    }

    fn dispatch_usages(&mut self, usages: &Usages) {
        let resource_type = match usages {
            Usages::Global { usages } => usages.resource_type,
            Usages::Keyspace { usages } => usages.resource_type,
        };

        if let Some(subscribers) = self.subscribers.get_mut(&resource_type) {
            for sub in subscribers {
                sub.on_event(&ResourceEvent::DispatchUsages(usages.clone()));
            }
        }
    }

    fn dispatch_config(&mut self, config: &Config) {
        for (_, subscribers) in self.subscribers.iter_mut() {
            for sub in subscribers {
                sub.on_event(&ResourceEvent::UpdateConfig(config.clone()));
            }
        }
    }

    fn dispatch(&mut self, resource_event: &ResourceEvent) {
        match resource_event {
            ResourceEvent::DispatchUsages(usages) => {
                self.dispatch_usages(usages);
            }
            ResourceEvent::UpdateConfig(config) => self.dispatch_config(config),
            _ => {}
        };
    }

    fn collect_metrics(&mut self, metrics: &[Metric]) {
        if metrics.is_empty() {
            return;
        }
        for metric in metrics {
            self.collect_metric(metric);
        }
    }

    fn on_tick(&mut self) {
        self.usage.on_tick();
        let (global_usages, keyspace_usages) = self.usage.usage();
        for usages in global_usages.iter() {
            self.dispatch_usages(&Usages::Global {
                usages: usages.clone(),
            });
        }
        for usages in keyspace_usages.iter() {
            self.dispatch_usages(&Usages::Keyspace {
                usages: usages.clone(),
            });
        }
        self.tick_write_pressure(&global_usages);
    }

    fn tick_write_pressure(&mut self, global_usages: &[GlobalInstantUsages]) {
        let Some(runtime) = self.write_pressure.as_mut() else {
            return;
        };
        let config = self.config.to_write_admission_config();
        if runtime.monitor.window_size() != config.budget_pressure_window {
            runtime
                .monitor
                .update_window_size(config.budget_pressure_window);
        }
        let signals = if config.pressure_monitor_enabled {
            let mut signals = runtime.pressure_source.sample(&config);
            merge_cpu_pressure_signals(&mut signals, global_usages);
            signals
        } else {
            PressureSignals::unavailable()
        };
        if let Some(controller) = &runtime.controller {
            controller.tick_with_pressure(signals);
            return;
        }
        let snapshot = runtime.monitor.observe(signals);
        log_pressure_snapshot_if_needed(runtime, &snapshot, &config);
    }
}

fn log_pressure_snapshot_if_needed(
    runtime: &mut WritePressureRuntime,
    snapshot: &PressureSnapshot,
    config: &crate::WriteAdmissionConfig,
) {
    if !pressure_debug_log_due(runtime, config) {
        return;
    }
    let hottest_resource = snapshot
        .hottest()
        .map(HottestResource::as_str)
        .unwrap_or("unavailable");
    info!(
        "[write admission] pressure debug snapshot";
        "smoothed_pressure" => snapshot.smoothed_pressure,
        "hottest_resource" => hottest_resource,
        "has_available_signal" => snapshot.has_available_signal,
        "raw_scheduler_cpu" => snapshot.raw_signals.scheduler_cpu,
        "raw_raft_worker_cpu" => snapshot.raw_signals.raft_worker_cpu,
        "raw_wal_pressure" => snapshot.raw_signals.wal_pressure,
        "raw_apply_worker_cpu" => snapshot.raw_signals.apply_worker_cpu,
        "raw_memtable_pressure" => snapshot.raw_signals.memtable_pressure,
        "smoothed_scheduler_cpu" => snapshot.smoothed_signals.scheduler_cpu,
        "smoothed_raft_worker_cpu" => snapshot.smoothed_signals.raft_worker_cpu,
        "smoothed_wal_pressure" => snapshot.smoothed_signals.wal_pressure,
        "smoothed_apply_worker_cpu" => snapshot.smoothed_signals.apply_worker_cpu,
        "smoothed_memtable_pressure" => snapshot.smoothed_signals.memtable_pressure,
        "available_scheduler_cpu" => snapshot.available_signals.scheduler_cpu,
        "available_raft_worker_cpu" => snapshot.available_signals.raft_worker_cpu,
        "available_wal_pressure" => snapshot.available_signals.wal_pressure,
        "available_apply_worker_cpu" => snapshot.available_signals.apply_worker_cpu,
        "available_memtable_pressure" => snapshot.available_signals.memtable_pressure,
    );
}

fn pressure_debug_log_due(
    runtime: &mut WritePressureRuntime,
    config: &crate::WriteAdmissionConfig,
) -> bool {
    if !config.pressure_monitor_enabled || !config.debug {
        return false;
    }
    let now = Instant::now();
    let due = match runtime.last_debug_log {
        None => true,
        // Skip when the previous log is too recent. Also skip when the clock
        // appears to have moved backwards (`checked_duration_since` returns
        // None) so we don't double-fire after a clock adjustment.
        Some(last) => now
            .checked_duration_since(last)
            .is_some_and(|elapsed| elapsed >= Duration::from_secs(1)),
    };
    if due {
        runtime.last_debug_log = Some(now);
    }
    due
}

fn merge_cpu_pressure_signals(
    signals: &mut PressureSignals,
    global_usages: &[GlobalInstantUsages],
) {
    for usages in global_usages {
        match usages.resource_type {
            ResourceType::Cpu {
                cpu_type: CpuType::Scheduler,
            } => {
                if let Some(pressure) = cpu_pressure(usages) {
                    signals.scheduler_cpu =
                        merge_collected_pressure(signals.scheduler_cpu, pressure);
                }
            }
            ResourceType::Cpu {
                cpu_type: CpuType::RaftWorker,
            } => {
                if let Some(pressure) = cpu_pressure(usages) {
                    signals.raft_worker_cpu =
                        merge_collected_pressure(signals.raft_worker_cpu, pressure);
                }
            }
            ResourceType::Cpu {
                cpu_type: CpuType::Apply,
            } => {
                if let Some(pressure) = cpu_pressure(usages) {
                    signals.apply_worker_cpu =
                        merge_collected_pressure(signals.apply_worker_cpu, pressure);
                }
            }
            _ => {}
        }
    }
}

fn merge_collected_pressure(existing: f64, collected: f64) -> f64 {
    if existing.is_nan() {
        collected
    } else {
        existing.max(collected)
    }
}

fn cpu_pressure(usages: &GlobalInstantUsages) -> Option<f64> {
    let duration_secs = usages.usages.duration().as_secs_f64();
    if duration_secs <= 0.0 {
        return None;
    }
    let max_cpu_time = duration_secs * usages.cpu_capacity().unwrap_or(1.0).max(1.0);
    if max_cpu_time <= 0.0 {
        return None;
    }
    Some((usages.cpu_time() / max_cpu_time).clamp(0.0, 1.0))
}

fn cpu_pressure(usages: &GlobalInstantUsages) -> Option<f64> {
    let duration_secs = usages.usages.duration().as_secs_f64();
    if duration_secs <= 0.0 {
        return None;
    }
    let max_cpu_time = duration_secs * usages.cpu_capacity().unwrap_or(1.0).max(1.0);
    if max_cpu_time <= 0.0 {
        return None;
    }
    Some((usages.cpu_time() / max_cpu_time).clamp(0.0, 1.0))
}

impl EventHub {
    pub(crate) fn new(config: Config, usage: ResourceUsage) -> Self {
        Self {
            core: Arc::new(EventHubCore::new(config, usage)),
        }
    }

    pub(crate) fn get_enabled(&self) -> bool {
        self.enabled.load(Relaxed)
    }

    pub(crate) fn get_dry_run(&self) -> bool {
        self.dry_run.load(Relaxed)
    }

    pub(crate) fn get_debug(&self) -> bool {
        self.debug.load(Relaxed)
    }

    pub(crate) fn get_stopped(&self) -> bool {
        self.stopped.load(Relaxed)
    }

    pub(crate) fn get_stats_interval(&self) -> Duration {
        self.stats_interval.load()
    }

    pub(crate) fn set_write_pressure_runtime(&self, pressure_source: Arc<dyn WritePressureSource>) {
        self.set_write_admission_runtime(None, pressure_source);
    }

    pub(crate) fn set_write_admission_runtime(
        &self,
        controller: Option<WriteAdmissionController>,
        pressure_source: Arc<dyn WritePressureSource>,
    ) {
        let mut data = self.data.write().unwrap();
        let config = data.config.to_write_admission_config();
        pressure_source.update_recording_enabled(config.pressure_monitor_enabled);
        data.write_pressure = Some(WritePressureRuntime::new(
            &config,
            controller,
            pressure_source,
        ));
    }

    pub(crate) fn write_admission_controller(&self) -> Option<WriteAdmissionController> {
        let data = self.data.read().unwrap();
        data.write_pressure
            .as_ref()
            .and_then(|runtime| runtime.controller.clone())
    }

    #[allow(dead_code)]
    pub(crate) fn get_keyspace_usage(
        &self,
        resource_type: ResourceType,
        keyspace_id: u32,
    ) -> Option<GlobalInstantUsages> {
        let data = self.data.read().unwrap();
        data.get_keyspace_usage(resource_type, keyspace_id)
    }

    fn update_config(&self, new_config: &Config, data: &mut EventHubData) {
        let mut config = data.config.clone();
        if config.enabled != new_config.enabled {
            config.enabled = new_config.enabled;
            self.enabled.store(config.enabled, Relaxed);
        }
        if config.dry_run != new_config.dry_run {
            config.dry_run = new_config.dry_run;
            self.dry_run.store(config.dry_run, Relaxed);
        }
        if config.debug != new_config.debug {
            config.debug = new_config.debug;
            self.debug.store(config.debug, Relaxed);
        }
        if config.window_size != new_config.window_size {
            config.window_size = new_config.window_size;
            data.usage.update_window_size(config.window_size.0);
        }
        if config.stats_interval != new_config.stats_interval {
            config.stats_interval = new_config.stats_interval;
            self.stats_interval.store(config.stats_interval.0);
        }
        if config.whitelist_keyspace_ids != new_config.whitelist_keyspace_ids {
            config.whitelist_keyspace_ids = new_config.whitelist_keyspace_ids.clone();
            data.whitelist_keyspace_ids =
                serde_json::from_str::<Vec<u32>>(&config.whitelist_keyspace_ids)
                    .unwrap_or_default();
        }
        if config.ignore_keyspace_ids != new_config.ignore_keyspace_ids {
            config.ignore_keyspace_ids = new_config.ignore_keyspace_ids.clone();
            data.ignore_keyspace_ids =
                serde_json::from_str::<Vec<u32>>(&config.ignore_keyspace_ids).unwrap_or_default();
        }
        if config.smoothing_factor != new_config.smoothing_factor {
            config.smoothing_factor = new_config.smoothing_factor;
            data.usage.update_smoothing_factor(config.smoothing_factor);
        }
        if config.active_quota_ratio != new_config.active_quota_ratio {
            config.active_quota_ratio = new_config.active_quota_ratio;
            data.usage
                .update_active_quota_ratio(config.active_quota_ratio);
        }
        if config.min_quota_ratio != new_config.min_quota_ratio {
            config.min_quota_ratio = new_config.min_quota_ratio;
            data.usage.update_min_quota_ratio(config.min_quota_ratio);
        }
        if config.severity_stressed_factor != new_config.severity_stressed_factor {
            config.severity_stressed_factor = new_config.severity_stressed_factor;
            data.usage.severity_stressed_factor = config.severity_stressed_factor;
        }
        if config.severity_critical_factor != new_config.severity_critical_factor {
            config.severity_critical_factor = new_config.severity_critical_factor;
            data.usage.severity_critical_factor = config.severity_critical_factor;
        }
        if config.severity_exhausted_factor != new_config.severity_exhausted_factor {
            config.severity_exhausted_factor = new_config.severity_exhausted_factor;
            data.usage.severity_exhausted_factor = config.severity_exhausted_factor;
        }
        if config.severity_threshold_stressed != new_config.severity_threshold_stressed {
            config.severity_threshold_stressed = new_config.severity_threshold_stressed;
            data.usage.severity_threshold.stressed = config.severity_threshold_stressed;
        }
        if config.severity_threshold_critical != new_config.severity_threshold_critical {
            config.severity_threshold_critical = new_config.severity_threshold_critical;
            data.usage.severity_threshold.critical = config.severity_threshold_critical;
        }
        if config.severity_threshold_exhausted != new_config.severity_threshold_exhausted {
            config.severity_threshold_exhausted = new_config.severity_threshold_exhausted;
            data.usage.severity_threshold.exhausted = config.severity_threshold_exhausted;
        }
        let old_pressure_monitor_enabled = config.write_admission.pressure_monitor_enabled;
        config.write_admission = new_config.write_admission.clone();

        let new_pressure_monitor_enabled = config.write_admission.pressure_monitor_enabled;
        if old_pressure_monitor_enabled != new_pressure_monitor_enabled {
            if let Some(runtime) = data.write_pressure.as_ref() {
                runtime
                    .pressure_source
                    .update_recording_enabled(new_pressure_monitor_enabled);
                runtime.monitor.reset();
            }
        }
        if let Some(runtime) = data.write_pressure.as_mut() {
            if let Some(controller) = &runtime.controller {
                if let Err(err) = controller.update_config(&config.to_write_admission_config()) {
                    info!(
                        "[write admission] skip invalid online config update";
                        "error" => %err
                    );
                }
            }
        }
        data.config = config;
    }

    fn handle_event(
        &self,
        metrics: &mut Vec<Metric>,
        event: &ResourceEvent,
        data: &mut EventHubData,
    ) -> bool /* stop */ {
        match event {
            ResourceEvent::CollectMetric(metric) => {
                if !self.enabled.load(Relaxed) && !data.should_collect_for_write_pressure(metric) {
                    return false;
                }
                metrics.push(*metric);
            }
            ResourceEvent::DispatchUsages(_usages) => {
                if !self.enabled.load(Relaxed) {
                    return false;
                }
                data.dispatch(event);
            }
            ResourceEvent::UpdateConfig(config) => {
                info!("resource control event hub update config {:?}", config);
                self.update_config(config, data);
                data.dispatch(event);
            }
            ResourceEvent::Tick => {
                if !metrics.is_empty() {
                    data.collect_metrics(metrics);
                    metrics.clear();
                }
                if self.get_debug() {
                    info!("resource control event hub tick");
                }
                data.on_tick();
            }
            ResourceEvent::Stop => {
                self.stopped.store(true, Relaxed);
                info!("resource control event hub stop");
                return true;
            }
        }
        false
    }
}

#[async_trait::async_trait]
impl ResourceHub for EventHub {
    fn register_subscriber(
        &self,
        resource_type: ResourceType,
        subscriber: Box<dyn ResourceSubscriber>,
    ) {
        let mut data = self.data.write().unwrap();
        data.subscribers
            .entry(resource_type)
            .or_default()
            .push(subscriber);
    }

    fn on_events(&self, events: &[ResourceEvent]) -> bool /* stop */ {
        if self.get_debug() {
            info!("resource control on events {} ", events.len());
        }
        let mut guard = self.data.write().unwrap();
        let data = guard.deref_mut();
        let mut metrics = data.metrics.take().unwrap_or_default();
        for event in events {
            let stop = self.handle_event(&mut metrics, event, data);
            if stop {
                return true;
            }
        }
        data.collect_metrics(&metrics);
        metrics.clear();
        data.metrics = Some(metrics);
        false
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc, Mutex,
            atomic::{AtomicUsize, Ordering},
        },
        time::{Duration, Instant},
    };

    use tikv_util::config::ReadableDuration;

    use super::*;
    use crate::{
        Resource, ResourceValue, Severity,
        usage::{InstantUsage, InstantUsages},
    };

    fn data_with_write_pressure_runtime(
        config: Config,
        pressure_source: Arc<dyn WritePressureSource>,
    ) -> EventHubData {
        let usage = ResourceUsage::new(config.clone());
        let mut data = EventHubData::new(config.clone(), usage);
        data.write_pressure = Some(WritePressureRuntime::new(
            &config.to_write_admission_config(),
            None,
            pressure_source,
        ));
        data
    }

    struct RecordingStatePressureSource {
        states: Arc<Mutex<Vec<bool>>>,
    }

    impl WritePressureSource for RecordingStatePressureSource {
        fn sample(&self, _config: &crate::WriteAdmissionConfig) -> PressureSignals {
            PressureSignals::unavailable()
        }

        fn update_recording_enabled(&self, enabled: bool) {
            self.states
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(enabled);
        }
    }

    #[test]
    fn write_pressure_monitor_ticks_when_resource_control_is_disabled() {
        let mut config = Config::default();
        config.enabled = false;
        config.stats_interval = ReadableDuration(Duration::from_millis(1));
        config.write_admission.enabled = false;
        config.write_admission.pressure_monitor_enabled = true;
        config.write_admission.debug = false;
        let sample_count = Arc::new(AtomicUsize::new(0));
        let sample_count_clone = Arc::clone(&sample_count);
        let pressure_source: Arc<dyn WritePressureSource> =
            Arc::new(move |_config: &crate::WriteAdmissionConfig| {
                sample_count_clone.fetch_add(1, Ordering::SeqCst);
                PressureSignals::new(f64::NAN, f64::NAN, 0.75, f64::NAN, f64::NAN)
            });
        let mut data = data_with_write_pressure_runtime(config, pressure_source);

        data.on_tick();

        assert_eq!(sample_count.load(Ordering::SeqCst), 1);
        let runtime = data.write_pressure.as_ref().unwrap();
        assert!(runtime.monitor.smoothed_pressure() > 0.0);
    }

    #[test]
    fn write_pressure_monitor_can_be_disabled_independently() {
        let mut config = Config::default();
        config.write_admission.pressure_monitor_enabled = false;
        config.write_admission.debug = true;
        let sample_count = Arc::new(AtomicUsize::new(0));
        let sample_count_clone = Arc::clone(&sample_count);
        let pressure_source: Arc<dyn WritePressureSource> =
            Arc::new(move |_config: &crate::WriteAdmissionConfig| {
                sample_count_clone.fetch_add(1, Ordering::SeqCst);
                PressureSignals::new(f64::NAN, f64::NAN, 1.0, f64::NAN, f64::NAN)
            });
        let mut data = data_with_write_pressure_runtime(config, pressure_source);

        data.on_tick();

        assert_eq!(sample_count.load(Ordering::SeqCst), 0);
        let runtime = data.write_pressure.as_ref().unwrap();
        assert_eq!(runtime.monitor.smoothed_pressure(), 0.0);
        assert!(!runtime.monitor.has_available_signal());
    }

    #[test]
    fn write_pressure_runtime_updates_producer_recording_gate() {
        let mut config = Config::default();
        config.write_admission.pressure_monitor_enabled = false;
        let usage = ResourceUsage::new(config.clone());
        let event_hub = EventHub::new(config.clone(), usage);
        let states = Arc::new(Mutex::new(Vec::new()));
        event_hub.set_write_pressure_runtime(Arc::new(RecordingStatePressureSource {
            states: Arc::clone(&states),
        }));

        assert_eq!(
            *states
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
            vec![false]
        );

        let mut data = event_hub.data.write().unwrap();
        let runtime = data.write_pressure.as_ref().unwrap();
        runtime.monitor.observe(PressureSignals::new(
            0.9,
            f64::NAN,
            f64::NAN,
            f64::NAN,
            f64::NAN,
        ));
        assert!(runtime.monitor.has_available_signal());

        let mut new_config = config.clone();
        new_config.write_admission.pressure_monitor_enabled = true;
        event_hub.update_config(&new_config, &mut data);
        assert_eq!(
            *states
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
            vec![false, true]
        );
        let runtime = data.write_pressure.as_ref().unwrap();
        assert!(!runtime.monitor.has_available_signal());
        runtime.monitor.observe(PressureSignals::new(
            0.7,
            f64::NAN,
            f64::NAN,
            f64::NAN,
            f64::NAN,
        ));
        assert!(runtime.monitor.has_available_signal());

        let mut disabled_config = new_config;
        disabled_config.write_admission.pressure_monitor_enabled = false;
        event_hub.update_config(&disabled_config, &mut data);
        assert_eq!(
            *states
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
            vec![false, true, false]
        );
        let runtime = data.write_pressure.as_ref().unwrap();
        assert!(!runtime.monitor.has_available_signal());
    }

    #[test]
    fn write_pressure_keeps_cpu_metrics_when_resource_control_is_disabled() {
        let mut config = Config::default();
        config.enabled = false;
        config.write_admission.pressure_monitor_enabled = true;
        let usage = ResourceUsage::new(config.clone());
        let event_hub = EventHub::new(config, usage);
        let mut data = event_hub.data.write().unwrap();
        let mut metrics = Vec::new();
        let event = ResourceEvent::CollectMetric(Metric {
            resource: Resource::Cpu {
                cpu_type: CpuType::RaftWorker,
                cpu_time: 1.0,
            },
            scope: Scope::Global,
            severity: Severity::Normal,
        });

        assert!(!event_hub.handle_event(&mut metrics, &event, &mut data));
        assert_eq!(metrics.len(), 1);

        data.config.write_admission.pressure_monitor_enabled = false;
        assert!(!event_hub.handle_event(&mut metrics, &event, &mut data));
        assert_eq!(metrics.len(), 1);
    }

    #[test]
    fn merge_cpu_pressure_sets_scheduler_raft_and_apply_from_cpu_usage() {
        let mut signals = PressureSignals::unavailable();
        let now = Instant::now();
        let usages = [
            GlobalInstantUsages {
                resource_type: ResourceType::Cpu {
                    cpu_type: CpuType::Scheduler,
                },
                usages: InstantUsages {
                    usages: vec![
                        InstantUsage {
                            instant: now,
                            usage: ResourceValue::CpuTimeWithCapacity {
                                value: 0.0,
                                capacity: 2.0,
                            },
                        },
                        InstantUsage {
                            instant: now + Duration::from_millis(100),
                            usage: ResourceValue::CpuTimeWithCapacity {
                                value: 0.01,
                                capacity: 2.0,
                            },
                        },
                    ],
                },
            },
            GlobalInstantUsages {
                resource_type: ResourceType::Cpu {
                    cpu_type: CpuType::RaftWorker,
                },
                usages: InstantUsages {
                    usages: vec![
                        InstantUsage {
                            instant: now,
                            usage: ResourceValue::CpuTimeWithCapacity {
                                value: 0.0,
                                capacity: 4.0,
                            },
                        },
                        InstantUsage {
                            instant: now + Duration::from_millis(100),
                            usage: ResourceValue::CpuTimeWithCapacity {
                                value: 0.02,
                                capacity: 4.0,
                            },
                        },
                    ],
                },
            },
            GlobalInstantUsages {
                resource_type: ResourceType::Cpu {
                    cpu_type: CpuType::Apply,
                },
                usages: InstantUsages {
                    usages: vec![
                        InstantUsage {
                            instant: now,
                            usage: ResourceValue::CpuTimeWithCapacity {
                                value: 0.0,
                                capacity: 8.0,
                            },
                        },
                        InstantUsage {
                            instant: now + Duration::from_millis(100),
                            usage: ResourceValue::CpuTimeWithCapacity {
                                value: 0.03,
                                capacity: 8.0,
                            },
                        },
                    ],
                },
            },
        ];

        merge_cpu_pressure_signals(&mut signals, &usages);

        assert!(signals.scheduler_cpu > 0.0);
        assert!(signals.raft_worker_cpu > 0.0);
        assert!(signals.apply_worker_cpu > 0.0);
        assert!(signals.wal_pressure.is_nan());
        assert!(signals.memtable_pressure.is_nan());
    }

    #[test]
    fn cpu_pressure_uses_collected_pool_capacity() {
        let now = Instant::now();
        let usages = GlobalInstantUsages {
            resource_type: ResourceType::Cpu {
                cpu_type: CpuType::RaftWorker,
            },
            usages: InstantUsages {
                usages: vec![
                    InstantUsage {
                        instant: now,
                        usage: ResourceValue::CpuTimeWithCapacity {
                            value: 0.0,
                            capacity: 4.0,
                        },
                    },
                    InstantUsage {
                        instant: now + Duration::from_secs(1),
                        usage: ResourceValue::CpuTimeWithCapacity {
                            value: 2.0,
                            capacity: 4.0,
                        },
                    },
                ],
            },
        };

        assert_eq!(cpu_pressure(&usages), Some(0.5));
    }
}
