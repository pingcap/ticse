// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    convert::TryFrom,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use lazy_static::lazy_static;
use online_config::{ConfigChange, ConfigManager, OnlineConfig};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tikv_util::{config::VersionTrack, info};

const DEFAULT_DETECT_TIMES: u64 = 10;
const DEFAULT_SAMPLE_THRESHOLD: u64 = 100;
pub(crate) const DEFAULT_SAMPLE_NUM: usize = 20;
// Item-count limits, not global byte limits. Key payloads, spare Vec capacity,
// producer threads, and active Regions add memory beyond these counts.
// 1024 leaves more than 50x tuning room over the default per-round reservoir.
const MAX_SAMPLE_NUM: usize = 1024;
// 4096 leaves more than 20x tuning room over the default 20 * 10 history while
// bounding both a Region's retained sample items and split-key selection work.
// `Recorder::collect` can compare up to 2 * sample_num candidate keys with
// sample_num * detect_times retained ranges. Benchmark before raising either
// limit.
const MAX_RECORDED_SAMPLES_PER_REGION: usize = 4096;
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

/// Returns whether read producers should defer query accounting for load-based
/// split.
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
        if self.detect_times == 0 {
            return Err("detect_times must be greater than 0 for load-base-split.".into());
        }
        let recorded_sample_num = usize::try_from(self.detect_times)
            .ok()
            .and_then(|detect_times| self.sample_num.checked_mul(detect_times));
        let recorded_sample_num = match recorded_sample_num {
            Some(sample_num) if sample_num <= MAX_RECORDED_SAMPLES_PER_REGION => sample_num,
            _ => {
                return Err(format!(
                    "sample_num * detect_times should not exceed {} for load-base-split.",
                    MAX_RECORDED_SAMPLES_PER_REGION
                )
                .into());
            }
        };
        if self.sample_threshold > recorded_sample_num as u64 {
            return Err(
                "sample_threshold should not exceed sample_num * detect_times for load-base-split."
                    .into(),
            );
        }
        if self.split_balance_score > 1.0
            || self.split_balance_score < 0.0
            || self.split_contained_score > 1.0
            || self.split_contained_score < 0.0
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
        if self.grpc_thread_cpu_overload_threshold_ratio > 1.0
            || self.grpc_thread_cpu_overload_threshold_ratio < 0.0
            || self.unified_read_pool_thread_cpu_overload_threshold_ratio > 1.0
            || self.unified_read_pool_thread_cpu_overload_threshold_ratio < 0.0
            || self.region_cpu_overload_threshold_ratio > 1.0
            || self.region_cpu_overload_threshold_ratio < 0.0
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
            self.0.update(
                move |cfg: &mut SplitConfig| -> std::result::Result<_, Box<dyn std::error::Error>> {
                    // ConfigController validates before acquiring its commit lock, so
                    // another update can make that snapshot stale. Validate the combined
                    // value while holding VersionTrack's write lock.
                    let mut candidate = cfg.clone();
                    candidate.update(change)?;
                    if candidate.enable_load_based_split {
                        candidate.validate()?;
                    }
                    *cfg = candidate;
                    Ok(())
                },
            )?;
        }
        LOAD_BASED_SPLIT_ENABLED.store(self.0.value().enable_load_based_split, Ordering::Relaxed);
        info!(
            "load base split config changed";
            "change" => ?change,
        );
        Ok(())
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
            DEFAULT_DETECT_TIMES, DEFAULT_SAMPLE_NUM, MAX_RECORDED_SAMPLES_PER_REGION,
            MAX_SAMPLE_NUM, get_sample_num, is_load_based_split_enabled,
        },
    };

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

        let mut config_change = ConfigChange::new();
        config_change.insert(String::from("sample_num"), ConfigValue::Usize(usize::MAX));
        cfg_manager.dispatch(config_change).unwrap();
        assert_eq!(cfg_manager.value().sample_num, usize::MAX);

        let mut config_change = ConfigChange::new();
        config_change.insert(
            String::from("enable_load_based_split"),
            ConfigValue::Bool(true),
        );
        let err = cfg_manager.dispatch(config_change).unwrap_err().to_string();
        assert!(err.contains("sample_num should be between"));

        let current = cfg_manager.value();
        assert!(!current.enable_load_based_split);
        assert_eq!(current.sample_num, usize::MAX);
    }

    #[test]
    fn test_validate_sampling_memory_budget() {
        let mut config = SplitConfig {
            qps_threshold: 0,
            ..Default::default()
        };

        config.sample_num = 0;
        assert!(config.validate().is_err());

        config.sample_num = MAX_SAMPLE_NUM + 1;
        assert!(config.validate().is_err());

        config.sample_num = MAX_SAMPLE_NUM;
        config.detect_times = (MAX_RECORDED_SAMPLES_PER_REGION / MAX_SAMPLE_NUM) as u64;
        config.validate().unwrap();

        config.detect_times += 1;
        assert!(config.validate().is_err());

        config.sample_num = 1;
        config.detect_times = 0;
        assert!(config.validate().is_err());

        config.detect_times = u64::MAX;
        assert!(config.validate().is_err());

        config.sample_num = DEFAULT_SAMPLE_NUM;
        config.detect_times = DEFAULT_DETECT_TIMES;
        config.sample_threshold = (DEFAULT_SAMPLE_NUM as u64) * DEFAULT_DETECT_TIMES;
        config.validate().unwrap();

        config.sample_threshold += 1;
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_online_update_validates_current_sampling_budget() {
        let split_config = SplitConfig {
            enable_load_based_split: true,
            qps_threshold: 0,
            sample_num: 400,
            detect_times: 10,
            ..Default::default()
        };
        split_config.validate().unwrap();
        let config = Arc::new(VersionTrack::new(split_config));
        let mut cfg_manager = SplitConfigManager(config);
        let before_rejected_update = cfg_manager.value().clone();

        let mut config_change = ConfigChange::new();
        config_change.insert(String::from("detect_times"), ConfigValue::U64(200));
        let err = cfg_manager.dispatch(config_change).unwrap_err().to_string();
        assert!(err.contains("sample_num * detect_times should not exceed"));

        let current = cfg_manager.value();
        assert_eq!(&*current, &before_rejected_update);
    }
}
