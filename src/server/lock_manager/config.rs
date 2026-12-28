// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    error::Error,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use online_config::{ConfigChange, ConfigManager, ConfigValue, OnlineConfig};
use serde::de::{Deserialize, Deserializer, IntoDeserializer};
use tikv_util::config::{ReadableDuration, ReadableSize};

use super::{
    deadlock::Scheduler as DeadlockScheduler, waiter_manager::Scheduler as WaiterMgrScheduler,
};
use crate::storage::txn::AtomicInMemoryPessimisticLockSetting;

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug, OnlineConfig)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct Config {
    #[serde(deserialize_with = "readable_duration_or_u64")]
    pub wait_for_lock_timeout: ReadableDuration,
    #[serde(deserialize_with = "readable_duration_or_u64")]
    pub wake_up_delay_duration: ReadableDuration,
    /// Whether to enable the pipelined pessimistic lock feature.
    pub pipelined: bool,

    /// Whether to enable in-memory pessimistic locking when `pipelined` is
    /// true. None enables automatically at cluster version 26.3.11; explicit
    /// true retains the historical 6.0.0 requirement. Explicit false stays
    /// disabled.
    pub in_memory: Option<bool>,
    /// Max in-memory pessimistic lock size per region.
    pub in_memory_peer_size_limit: ReadableSize,
    /// Max in-memory pessimistic lock size per TiKV instance.
    pub in_memory_instance_size_limit: ReadableSize,
}

// u64 is for backward compatibility since v3.x uses it.
fn readable_duration_or_u64<'de, D>(deserializer: D) -> Result<ReadableDuration, D::Error>
where
    D: Deserializer<'de>,
    D::Error: serde::de::Error,
{
    use serde_json::Value;

    let v = Value::deserialize(deserializer)?;
    match v {
        Value::String(s) => ReadableDuration::deserialize(s.into_deserializer()),
        Value::Number(n) => n
            .as_u64()
            .map(ReadableDuration::millis)
            .ok_or_else(|| serde::de::Error::custom(format!("expect unsigned integer: {}", n))),
        other => Err(serde::de::Error::custom(format!(
            "expect ReadableDuration or unsigned integer: {}",
            other
        ))),
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            wait_for_lock_timeout: ReadableDuration::millis(1000),
            wake_up_delay_duration: ReadableDuration::millis(20),
            pipelined: true,
            in_memory: None,
            in_memory_peer_size_limit: ReadableSize::kb(512),
            in_memory_instance_size_limit: ReadableSize::mb(100),
        }
    }
}

impl Config {
    pub fn validate(&mut self) -> Result<(), Box<dyn Error>> {
        // The queue treats a delay truncated to zero milliseconds as cancellation.
        if self.wake_up_delay_duration != ReadableDuration::ZERO
            && self.wake_up_delay_duration.as_millis() == 0
        {
            return Err(
                "pessimistic-txn.wake-up-delay-duration must be zero or at least 1ms".into(),
            );
        }
        if self.wait_for_lock_timeout.as_millis() == 0 {
            return Err("pessimistic-txn.wait-for-lock-timeout can not be 0".into());
        }
        Ok(())
    }
}

pub struct LockManagerConfigManager {
    pub waiter_mgr_scheduler: WaiterMgrScheduler,
    pub detector_scheduler: DeadlockScheduler,
    pub pipelined: Arc<AtomicBool>,
    pub in_memory: Arc<AtomicInMemoryPessimisticLockSetting>,
    pub wake_up_delay_duration_ms: Arc<AtomicU64>,
    pub in_memory_peer_size_limit: Arc<AtomicU64>,
    pub in_memory_instance_size_limit: Arc<AtomicU64>,
}

impl LockManagerConfigManager {
    pub fn new(
        waiter_mgr_scheduler: WaiterMgrScheduler,
        detector_scheduler: DeadlockScheduler,
        pipelined: Arc<AtomicBool>,
        in_memory: Arc<AtomicInMemoryPessimisticLockSetting>,
        wake_up_delay_duration_ms: Arc<AtomicU64>,
        in_memory_peer_size_limit: Arc<AtomicU64>,
        in_memory_instance_size_limit: Arc<AtomicU64>,
    ) -> Self {
        LockManagerConfigManager {
            waiter_mgr_scheduler,
            detector_scheduler,
            pipelined,
            in_memory,
            wake_up_delay_duration_ms,
            in_memory_peer_size_limit,
            in_memory_instance_size_limit,
        }
    }
}

impl ConfigManager for LockManagerConfigManager {
    fn dispatch(&mut self, mut change: ConfigChange) -> Result<(), Box<dyn Error>> {
        if let Some(p) = change.remove("wait_for_lock_timeout").map(Into::into) {
            self.waiter_mgr_scheduler.change_config(Some(p));
            self.detector_scheduler.change_ttl(p.into());
        }
        if let Some(p) = change
            .remove("wake_up_delay_duration")
            .map(ReadableDuration::from)
        {
            info!(
                "Waiter manager config changed";
                "wake_up_delay_duration" => %p,
            );
            self.wake_up_delay_duration_ms
                .store(p.as_millis(), Ordering::Relaxed);
        }
        if let Some(p) = change.remove("pipelined").map(Into::into) {
            self.pipelined.store(p, Ordering::Relaxed);
        }
        if let Some(value) = change.remove("in_memory") {
            let setting = match value {
                ConfigValue::None => None,
                value => Some(bool::from(value)),
            };
            self.in_memory.store(setting.into());
        }
        if let Some(p) = change
            .remove("in_memory_peer_size_limit")
            .map(ReadableSize::from)
        {
            self.in_memory_peer_size_limit.store(p.0, Ordering::Relaxed);
        }
        if let Some(p) = change
            .remove("in_memory_instance_size_limit")
            .map(ReadableSize::from)
        {
            self.in_memory_instance_size_limit
                .store(p.0, Ordering::Relaxed);
        }
        Ok(())
    }

    fn dry_run(&self, change: &ConfigChange) -> ConfigChange {
        // Atomics are read on every use. `wait_for_lock_timeout` goes to the
        // waiter manager and deadlock detector, whose queues are unbounded and
        // reject tasks only after they stop.
        change.clone()
    }
}

#[cfg(test)]
mod tests {
    use online_config::OnlineConfig;

    use super::Config;

    #[test]
    fn test_in_memory_config_round_trip() {
        #[derive(Default, Deserialize)]
        #[serde(default, rename_all = "kebab-case")]
        struct LegacyConfig {
            in_memory: bool,
        }

        for setting in [None, Some(false), Some(true)] {
            let input = setting.map_or_else(String::new, |v| format!("in-memory = {v}"));
            let config: Config = toml::from_str(&input).unwrap();
            assert_eq!(config.in_memory, setting);
            let encoded = toml::to_string(&config).unwrap();
            assert_eq!(toml::from_str::<Config>(&encoded).unwrap(), config);
            assert_eq!(encoded.contains("in-memory ="), setting.is_some());
            assert_eq!(
                toml::from_str::<LegacyConfig>(&encoded).unwrap().in_memory,
                setting.unwrap_or(false)
            );
            let expected = serde_json::to_value(setting).unwrap();
            for json in [
                serde_json::to_value(&config).unwrap(),
                serde_json::to_value(config.get_encoder()).unwrap(),
            ] {
                assert_eq!(json.get("in-memory"), Some(&expected));
            }
        }
    }

    #[test]
    fn test_config_deserialize() {
        let conf = r#"
        enabled = false
        wait-for-lock-timeout = "10ms"
        wake-up-delay-duration = 100
        pipelined = false
        in-memory = false
        in-memory-peer-size-limit = "512KiB"
        in-memory-instance-size-limit = "100MiB"
        "#;

        let config: Config = toml::from_str(conf).unwrap();
        assert_eq!(config.wait_for_lock_timeout.as_millis(), 10);
        assert_eq!(config.wake_up_delay_duration.as_millis(), 100);
        assert_eq!(config.pipelined, false);
        assert_eq!(config.in_memory, Some(false));
        assert_eq!(config.in_memory_peer_size_limit.0, 512 << 10);
        assert_eq!(config.in_memory_instance_size_limit.0, 100 << 20);
    }
}
