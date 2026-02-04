// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{path::PathBuf, time::Duration};

use anyhow::Result;
use serde::{Deserialize, Serialize};

/// Configuration for minimal stress test.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct StressConfig {
    /// Total test duration (control process).
    #[serde(with = "duration_secs", alias = "duration_secs")]
    pub duration: Duration,

    /// Number of worker threads.
    pub threads: u32,

    /// Number of keys per thread.
    pub key_range: u64,

    /// Fixed value size in bytes.
    pub value_size: usize,

    /// Minimum interval between crashes.
    #[serde(with = "duration_secs", alias = "min_blackbox_interval_secs")]
    pub min_blackbox_interval: Duration,

    /// Maximum interval between crashes.
    #[serde(with = "duration_secs", alias = "max_blackbox_interval_secs")]
    pub max_blackbox_interval: Duration,

    /// Base directory for all stress test data.
    ///
    /// Contains: logs, cluster/, pending/, refstore/, report/
    pub base_dir: PathBuf,

    /// Initial seed for the stress test run.
    pub init_seed: Option<u64>,

    /// Workload seed passed to workers for deterministic operation sequences.
    pub workload_seed: u64,

    /// Enable blob table.
    pub enable_blob: bool,

    /// Interval between local file GC ticks.
    #[serde(with = "duration_secs", alias = "local_file_gc_interval_secs")]
    pub local_file_gc_interval: Duration,

    /// Age threshold for local file GC.
    #[serde(with = "duration_secs", alias = "local_file_gc_timeout_secs")]
    pub local_file_gc_timeout: Duration,
}

impl Default for StressConfig {
    fn default() -> Self {
        Self {
            duration: Duration::from_secs(300),
            threads: 4,
            key_range: 10_000,
            value_size: 1024,
            min_blackbox_interval: Duration::from_secs(5),
            max_blackbox_interval: Duration::from_secs(15),
            base_dir: PathBuf::from("/tmp/stress_test"),
            init_seed: None,
            workload_seed: 0,
            enable_blob: false,
            local_file_gc_interval: Duration::from_secs(60),
            local_file_gc_timeout: Duration::from_secs(300),
        }
    }
}

impl StressConfig {
    /// Directory for TiKV cluster data.
    pub fn cluster_dir(&self) -> PathBuf {
        self.base_dir.join("cluster")
    }

    /// Directory for RefStore data.
    pub fn refstore_dir(&self) -> PathBuf {
        self.base_dir.join("refstore")
    }

    /// Directory for pending operation files.
    pub fn pending_dir(&self) -> PathBuf {
        self.base_dir.join("pending")
    }

    /// Directory for logs.
    pub fn logs_dir(&self) -> PathBuf {
        self.base_dir.join("logs")
    }

    /// Directory for reports.
    pub fn report_dir(&self) -> PathBuf {
        self.base_dir.join("report")
    }

    pub fn validate(&self) -> Result<()> {
        if self.threads == 0 {
            anyhow::bail!("threads must be >= 1");
        }
        if self.key_range == 0 {
            anyhow::bail!("key_range must be >= 1");
        }
        if self.value_size == 0 {
            anyhow::bail!("value_size must be >= 1");
        }
        if self.min_blackbox_interval > self.max_blackbox_interval {
            anyhow::bail!(
                "min_blackbox_interval must be <= max_blackbox_interval: min={:?}, max={:?}",
                self.min_blackbox_interval,
                self.max_blackbox_interval
            );
        }
        if self.local_file_gc_interval.is_zero() {
            anyhow::bail!("local_file_gc_interval must be > 0");
        }
        if self.local_file_gc_timeout.is_zero() {
            anyhow::bail!("local_file_gc_timeout must be > 0");
        }
        if self.local_file_gc_timeout < self.local_file_gc_interval {
            anyhow::bail!(
                "local_file_gc_timeout must be >= local_file_gc_interval: timeout={:?}, interval={:?}",
                self.local_file_gc_timeout,
                self.local_file_gc_interval
            );
        }
        Ok(())
    }

    /// Parse config from command line arguments.
    ///
    /// Accepts `--key=value` format after `--` separator.
    pub fn from_args() -> Self {
        let args = stress_args_from_cmdline();
        let mut config = Self::default();

        for arg in &args {
            if let Some((key, value)) = arg.split_once('=') {
                match key {
                    "duration" => {
                        if let Ok(secs) = value.parse::<u64>() {
                            config.duration = Duration::from_secs(secs);
                        }
                    }
                    "threads" => {
                        if let Ok(n) = value.parse::<u32>() {
                            config.threads = n;
                        }
                    }
                    "key_range" => {
                        if let Ok(n) = value.parse::<u64>() {
                            config.key_range = n;
                        }
                    }
                    "value_size" => {
                        if let Ok(n) = value.parse::<usize>() {
                            config.value_size = n;
                        }
                    }
                    "crash_interval" => {
                        if let Ok(secs) = value.parse::<u64>() {
                            config.min_blackbox_interval =
                                Duration::from_secs(secs.saturating_sub(5));
                            config.max_blackbox_interval =
                                Duration::from_secs(secs.saturating_add(5));
                        }
                    }
                    "min_blackbox_interval" => {
                        if let Ok(secs) = value.parse::<u64>() {
                            config.min_blackbox_interval = Duration::from_secs(secs);
                        }
                    }
                    "max_blackbox_interval" => {
                        if let Ok(secs) = value.parse::<u64>() {
                            config.max_blackbox_interval = Duration::from_secs(secs);
                        }
                    }
                    "base_dir" => {
                        config.base_dir = PathBuf::from(value);
                    }
                    "init_seed" | "seed" => {
                        if let Ok(s) = value.parse::<u64>() {
                            config.init_seed = Some(s);
                        }
                    }
                    "workload_seed" => {
                        if let Ok(s) = value.parse::<u64>() {
                            config.workload_seed = s;
                        }
                    }
                    "enable_blob" => {
                        if let Some(flag) = parse_bool_arg(value) {
                            config.enable_blob = flag;
                        }
                    }
                    "local_file_gc_interval" | "local_file_gc_interval_secs" => {
                        if let Ok(secs) = value.parse::<u64>() {
                            config.local_file_gc_interval = Duration::from_secs(secs);
                        }
                    }
                    "local_file_gc_timeout" | "local_file_gc_timeout_secs" => {
                        if let Ok(secs) = value.parse::<u64>() {
                            config.local_file_gc_timeout = Duration::from_secs(secs);
                        }
                    }
                    _ => {}
                }
            }
        }

        config
    }

    /// Build a reproduction command string for logging.
    pub fn reproduction_command(&self) -> String {
        let init_seed = self.init_seed.unwrap_or(0);
        format!(
            "./scripts/stress-test -- \
             --init_seed={} --duration={} --threads={} --key_range={} --value_size={} \
             --min_blackbox_interval={} --max_blackbox_interval={} --enable_blob={}",
            init_seed,
            self.duration.as_secs(),
            self.threads,
            self.key_range,
            self.value_size,
            self.min_blackbox_interval.as_secs(),
            self.max_blackbox_interval.as_secs(),
            self.enable_blob
        )
    }
}

mod duration_secs {
    use std::time::Duration;

    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S>(duration: &Duration, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_u64(duration.as_secs())
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Duration, D::Error>
    where
        D: Deserializer<'de>,
    {
        let secs = u64::deserialize(deserializer)?;
        Ok(Duration::from_secs(secs))
    }
}

fn normalize_arg(arg: &str) -> String {
    arg.strip_prefix("--").unwrap_or(arg).to_string()
}

/// Collect stress test arguments from command line.
///
/// With `harness = false`, args are passed directly to the binary.
/// Accepts `--key=value` format.
pub fn stress_args_from_cmdline() -> Vec<String> {
    let args: Vec<String> = std::env::args().collect();

    args.iter()
        .skip(1)
        .filter(|a| a.starts_with("--") && a.contains('='))
        .map(|a| normalize_arg(a))
        .collect()
}

fn parse_bool_arg(value: &str) -> Option<bool> {
    match value {
        "1" => Some(true),
        "0" => Some(false),
        _ => value.parse::<bool>().ok(),
    }
}
