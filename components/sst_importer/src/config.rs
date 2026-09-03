// Copyright 2018 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{error::Error, result::Result};

use tikv_util::{
    config::{ReadableDuration, cpu_tier_for_default_config},
    sys::SysQuota,
};

const CPU_CORES_PER_IMPORT_THREAD: usize = 2;
const MAX_DEFAULT_IMPORT_THREADS: usize = 8;

fn default_num_threads(cpu_cores_quota: f64) -> usize {
    cpu_tier_for_default_config(cpu_cores_quota, CPU_CORES_PER_IMPORT_THREAD)
        .clamp(1, MAX_DEFAULT_IMPORT_THREADS)
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct Config {
    /// Number of threads that handle import RPC requests.
    ///
    /// The default follows the nominal 2-core CPU tier after restoring the core
    /// reserved for sidecars, clamped to [1, 8].
    pub num_threads: usize,
    pub stream_channel_window: usize,
    /// The timeout for going back into normal mode from import mode.
    ///
    /// Default is 10m.
    pub import_mode_timeout: ReadableDuration,
    /// the ratio of system memory used for import.
    pub memory_use_ratio: f64,
}

impl Default for Config {
    fn default() -> Config {
        Config {
            num_threads: default_num_threads(SysQuota::cpu_cores_quota()),
            stream_channel_window: 128,
            import_mode_timeout: ReadableDuration::minutes(10),
            memory_use_ratio: 0.3,
        }
    }
}

impl Config {
    pub fn validate(&mut self) -> Result<(), Box<dyn Error>> {
        let default_cfg = Config::default();
        if self.num_threads == 0 {
            warn!(
                "import.num_threads can not be 0, change it to {}",
                default_cfg.num_threads
            );
            self.num_threads = default_cfg.num_threads;
        }
        if self.stream_channel_window == 0 {
            warn!(
                "import.stream_channel_window can not be 0, change it to {}",
                default_cfg.stream_channel_window
            );
            self.stream_channel_window = default_cfg.stream_channel_window;
        }
        if self.memory_use_ratio > 0.5 || self.memory_use_ratio < 0.0 {
            warn!(
                "import.mem_ratio should belong to [0.0, 0.5], change it to {}",
                default_cfg.memory_use_ratio,
            );
            self.memory_use_ratio = default_cfg.memory_use_ratio;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_num_threads() {
        assert_eq!(
            Config::default().num_threads,
            default_num_threads(SysQuota::cpu_cores_quota())
        );

        for (cpu_cores, expected) in [(3.0, 2), (7.0, 4), (15.0, 8), (31.0, 8)] {
            assert_eq!(
                default_num_threads(cpu_cores),
                expected,
                "CPU quota: {cpu_cores}"
            );
        }

        assert_eq!(default_num_threads(0.5), 1);
        assert_eq!(default_num_threads(128.0), 8);
    }
}
