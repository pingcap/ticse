// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use lazy_static::lazy_static;
use online_config::{ConfigChange, ConfigManager, OnlineConfig};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tikv_util::{config::VersionTrack, info};

const DEFAULT_DETECT_TIMES: u64 = 10;
const DEFAULT_SAMPLE_THRESHOLD: u64 = 100;
pub(crate) const DEFAULT_SAMPLE_NUM: usize = 20;
// Keep sampling work close to the defaults. At both limits, the first ready
// collection evaluates at most 2 * 64 * 64 * 20 candidate/range pairs.
const MAX_SAMPLE_NUM: usize = 64;
const MAX_DETECT_TIMES: u64 = 20;
const DEFAULT_QPS_THRESHOLD: usize = 3000;
const DEFAULT_BYTE_THRESHOLD: usize = 30 * 1024 * 1024;

// We get balance score by
// abs(sample.left-sample.right)/(sample.right+sample.left). It will be used to
// measure left and right balance
const DEFAULT_SPLIT_BALANCE_SCORE: f64 = 0.8;
// We get contained score by
// sample.contained/(sample.right+sample.left+sample.contained). It will be used
// to avoid to split regions requested by range.
const DEFAULT_SPLIT_CONTAINED_SCORE: f64 = 0.5;

// If the `split_balance_score` and `split_contained_score` above could not be
// satisfied, we will try to split the region according to its CPU load,
// then these parameters below will start to work.
// When the gRPC poll thread CPU usage (over the past `detect_times` seconds by
// default) is higher than gRPC poll thread count *
// `DEFAULT_GRPC_THREAD_CPU_OVERLOAD_THRESHOLD_RATIO`, the CPU-based split won't
// be triggered no matter if the
// `DEFAULT_UNIFIED_READ_POOL_THREAD_CPU_OVERLOAD_THRESHOLD_RATIO` and
// `REGION_CPU_OVERLOAD_THRESHOLD_RATIO` are exceeded to prevent from increasing
// the gRPC poll CPU usage.
const DEFAULT_GRPC_THREAD_CPU_OVERLOAD_THRESHOLD_RATIO: f64 = 0.5;
// When the Unified Read Pool thread CPU usage is higher than Unified Read Pool
// thread count *
// `DEFAULT_UNIFIED_READ_POOL_THREAD_CPU_OVERLOAD_THRESHOLD_RATIO`,
// the CPU-based split will try to check and record the top hot CPU region.
// This is not the effective global read CPU budget (`max_read_cpu_ratio`).
const DEFAULT_UNIFIED_READ_POOL_THREAD_CPU_OVERLOAD_THRESHOLD_RATIO: f64 = 0.4;
// When the Unified Read Pool is hot and the region's CPU usage reaches
// `REGION_CPU_OVERLOAD_THRESHOLD_RATIO` as a percentage of the Unified Read
// Pool, it will be added into the hot region list and may be split later as the
// top hot CPU region.
pub const REGION_CPU_OVERLOAD_THRESHOLD_RATIO: f64 = 0.25;

lazy_static! {
    static ref SPLIT_CONFIG: Mutex<Option<Arc<VersionTrack<SplitConfig>>>> = Mutex::new(None);
}

static LOAD_BASED_SPLIT_ENABLED: AtomicBool = AtomicBool::new(false);

/// Returns whether read producers should enable load-based split telemetry,
/// including deferred query accounting and per-request key-range tagging.
#[inline]
pub fn is_load_based_split_enabled() -> bool {
    LOAD_BASED_SPLIT_ENABLED.load(Ordering::Relaxed)
}

fn publish_split_config(split_config: &Arc<VersionTrack<SplitConfig>>) {
    *SPLIT_CONFIG.lock() = Some(split_config.clone());
    LOAD_BASED_SPLIT_ENABLED.store(
        split_config.value().enable_load_based_split,
        Ordering::Relaxed,
    );
}

pub fn get_sample_num() -> usize {
    let config = SPLIT_CONFIG.lock();
    let Some(config) = config.as_ref() else {
        return DEFAULT_SAMPLE_NUM;
    };
    let config = config.value();
    if config.enable_load_based_split {
        config.sample_num
    } else {
        // ReadStats is also used by always-on PD accounting. Dormant load-split
        // settings must not control its per-Region producer allocation.
        DEFAULT_SAMPLE_NUM
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, OnlineConfig)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct SplitConfig {
    /// Master switch for load-based region split. When false, no load-based
    /// split is scheduled. Region CPU collection can remain active for PD
    /// heartbeat observability.
    pub enable_load_based_split: bool,
    pub qps_threshold: usize,
    pub split_balance_score: f64,
    pub split_contained_score: f64,
    pub detect_times: u64,
    pub sample_num: usize,
    pub sample_threshold: u64,
    pub byte_threshold: usize,
    #[doc(hidden)]
    pub grpc_thread_cpu_overload_threshold_ratio: f64,
    #[doc(hidden)]
    pub unified_read_pool_thread_cpu_overload_threshold_ratio: f64,
    pub region_cpu_overload_threshold_ratio: f64,
    // deprecated.
    #[online_config(skip)]
    #[doc(hidden)]
    #[serde(skip_serializing)]
    pub size_threshold: Option<usize>,
    // deprecated.
    #[online_config(skip)]
    #[doc(hidden)]
    #[serde(skip_serializing)]
    pub key_threshold: Option<usize>,
}

impl Default for SplitConfig {
    fn default() -> SplitConfig {
        SplitConfig {
            enable_load_based_split: false,
            qps_threshold: DEFAULT_QPS_THRESHOLD,
            split_balance_score: DEFAULT_SPLIT_BALANCE_SCORE,
            split_contained_score: DEFAULT_SPLIT_CONTAINED_SCORE,
            detect_times: DEFAULT_DETECT_TIMES,
            sample_num: DEFAULT_SAMPLE_NUM,
            sample_threshold: DEFAULT_SAMPLE_THRESHOLD,
            byte_threshold: DEFAULT_BYTE_THRESHOLD,
            grpc_thread_cpu_overload_threshold_ratio:
                DEFAULT_GRPC_THREAD_CPU_OVERLOAD_THRESHOLD_RATIO,
            unified_read_pool_thread_cpu_overload_threshold_ratio:
                DEFAULT_UNIFIED_READ_POOL_THREAD_CPU_OVERLOAD_THRESHOLD_RATIO,
            region_cpu_overload_threshold_ratio: REGION_CPU_OVERLOAD_THRESHOLD_RATIO,
            size_threshold: None, // deprecated.
            key_threshold: None,  // deprecated.
        }
    }
}

impl SplitConfig {
    pub fn validate(&self) -> std::result::Result<(), Box<dyn std::error::Error>> {
        if !(1..=MAX_SAMPLE_NUM).contains(&self.sample_num) {
            return Err(format!(
                "sample_num should be between 1 and {} for load-base-split.",
                MAX_SAMPLE_NUM
            )
            .into());
        }
        if !(1..=MAX_DETECT_TIMES).contains(&self.detect_times) {
            return Err(format!(
                "detect_times should be between 1 and {} for load-base-split.",
                MAX_DETECT_TIMES
            )
            .into());
        }
        if self.enable_load_based_split
            && (!(0.0..=1.0).contains(&self.split_balance_score)
                || !(0.0..=1.0).contains(&self.split_contained_score))
        {
            return Err(
                ("split_balance_score or split_contained_score should be between 0 and 1.").into(),
            );
        }
        if self.qps_threshold > 0 && self.sample_num >= self.qps_threshold {
            return Err(
                ("sample_num should be less than qps_threshold for load-base-split.").into(),
            );
        }
        if self.enable_load_based_split
            && (!(0.0..=1.0).contains(&self.grpc_thread_cpu_overload_threshold_ratio)
                || !(0.0..=1.0)
                    .contains(&self.unified_read_pool_thread_cpu_overload_threshold_ratio)
                || !(0.0..=1.0).contains(&self.region_cpu_overload_threshold_ratio))
        {
            return Err(("threshold ratio should be between 0 and 1.").into());
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct SplitConfigManager(pub Arc<VersionTrack<SplitConfig>>);

impl SplitConfigManager {
    pub fn new(split_config: Arc<VersionTrack<SplitConfig>>) -> Self {
        publish_split_config(&split_config);
        Self(split_config)
    }
}

impl Default for SplitConfigManager {
    fn default() -> Self {
        let split_config = Arc::new(VersionTrack::new(SplitConfig::default()));
        publish_split_config(&split_config);
        Self(split_config)
    }
}

impl ConfigManager for SplitConfigManager {
    fn dispatch(
        &mut self,
        change: ConfigChange,
    ) -> std::result::Result<(), Box<dyn std::error::Error>> {
        {
            let change = change.clone();
            self.0
                .update(move |cfg: &mut SplitConfig| cfg.update(change))?;
        }
        LOAD_BASED_SPLIT_ENABLED.store(self.0.value().enable_load_based_split, Ordering::Relaxed);
        info!(
            "load base split config changed";
            "change" => ?change,
        );
        Ok(())
    }

    fn dry_run(&self, change: &ConfigChange) -> ConfigChange {
        // The auto split controller tracks the shared config on every tick.
        change.clone()
    }
}

impl std::ops::Deref for SplitConfigManager {
    type Target = Arc<VersionTrack<SplitConfig>>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use online_config::{ConfigChange, ConfigManager, ConfigValue};
    use tikv_util::config::VersionTrack;

    use crate::store::{
        SplitConfig, SplitConfigManager,
        worker::split_config::{
            DEFAULT_SAMPLE_NUM, MAX_DETECT_TIMES, MAX_SAMPLE_NUM, get_sample_num,
            is_load_based_split_enabled,
        },
    };

    #[test]
    fn test_split_config_rejects_nan_ratios_when_enabled() {
        for set_nan in [
            (|cfg: &mut SplitConfig| cfg.split_balance_score = f64::NAN) as fn(&mut SplitConfig),
            |cfg| cfg.split_contained_score = f64::NAN,
            |cfg| cfg.grpc_thread_cpu_overload_threshold_ratio = f64::NAN,
            |cfg| cfg.unified_read_pool_thread_cpu_overload_threshold_ratio = f64::NAN,
            |cfg| cfg.region_cpu_overload_threshold_ratio = f64::NAN,
        ] {
            let mut cfg = SplitConfig {
                enable_load_based_split: true,
                ..SplitConfig::default()
            };
            set_nan(&mut cfg);
            assert!(cfg.validate().is_err());
            cfg.enable_load_based_split = false;
            cfg.validate().unwrap();
        }
    }

    #[test]
    fn test_static_var_after_config_change() {
        let mut split_config = SplitConfig::default();
        split_config.sample_num = 30;
        let mut cfg_manager = SplitConfigManager::new(Arc::new(VersionTrack::new(split_config)));

        assert!(!is_load_based_split_enabled());
        assert_eq!(get_sample_num(), DEFAULT_SAMPLE_NUM);

        let mut config_change = ConfigChange::new();
        config_change.insert(String::from("sample_num"), ConfigValue::Usize(50));
        cfg_manager.dispatch(config_change).unwrap();

        assert_eq!(get_sample_num(), DEFAULT_SAMPLE_NUM);

        let mut config_change = ConfigChange::new();
        config_change.insert(
            String::from("enable_load_based_split"),
            ConfigValue::Bool(true),
        );
        cfg_manager.dispatch(config_change).unwrap();
        assert!(is_load_based_split_enabled());
        assert_eq!(get_sample_num(), 50);

        let mut config_change = ConfigChange::new();
        config_change.insert(
            String::from("enable_load_based_split"),
            ConfigValue::Bool(false),
        );
        cfg_manager.dispatch(config_change).unwrap();
        assert!(!is_load_based_split_enabled());
        assert_eq!(get_sample_num(), DEFAULT_SAMPLE_NUM);
    }

    #[test]
    fn test_validate_sampling_limits() {
        let mut config = SplitConfig {
            qps_threshold: 0,
            ..Default::default()
        };

        config.sample_num = 0;
        assert!(config.validate().is_err());

        config.sample_num = MAX_SAMPLE_NUM + 1;
        assert!(config.validate().is_err());

        config.sample_num = MAX_SAMPLE_NUM;
        config.validate().unwrap();

        config.detect_times = 0;
        assert!(config.validate().is_err());

        config.detect_times = MAX_DETECT_TIMES + 1;
        assert!(config.validate().is_err());

        config.detect_times = MAX_DETECT_TIMES;
        config.validate().unwrap();

        // Keep the base behavior: sample_threshold is not a retained-window cap.
        config.sample_num = DEFAULT_SAMPLE_NUM;
        config.detect_times = 10;
        config.sample_threshold = 300;
        config.validate().unwrap();
    }
}
