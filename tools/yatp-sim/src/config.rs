// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashSet,
    fs,
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use tikv_util::config::ReadableDuration;

const MAX_SLICE_PRECHARGE_US: u64 = 1_000_000;
const YATP_SIM_ROOT: &str = env!("CARGO_MANIFEST_DIR");

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct SimulatorConfig {
    #[serde(default)]
    pub scenario_id: Option<String>,
    #[serde(default)]
    pub paired_mode: Option<CpuAdmissionMode>,
    #[serde(default = "default_simulation_duration")]
    pub duration: ReadableDuration,
    #[serde(default = "zero_duration")]
    pub warmup_duration: ReadableDuration,
    #[serde(default = "default_stats_print_interval")]
    pub stats_print_interval: ReadableDuration,
    #[serde(default = "default_random_seed")]
    pub random_seed: u64,
    #[serde(default = "default_true")]
    pub drain_on_stop: bool,
    #[serde(default = "default_cooldown_duration")]
    pub cooldown_duration: ReadableDuration,
    #[serde(default = "default_report_path")]
    pub report_path: PathBuf,
    #[serde(default = "default_summary_path")]
    pub summary_path: PathBuf,
    #[serde(default)]
    pub read_pool: ReadPoolConfig,
    pub keyspace_groups: Vec<KeyspaceGroupConfig>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct ReadPoolConfig {
    #[serde(default = "default_workers")]
    pub workers: usize,
    #[serde(default)]
    pub keyspace_fairness: KeyspaceFairnessConfig,
    #[serde(default)]
    pub cpu_admission_mode: CpuAdmissionMode,
    #[serde(default)]
    pub global_cpu_admission: GlobalCpuAdmissionConfig,
}

impl Default for ReadPoolConfig {
    fn default() -> Self {
        Self {
            workers: default_workers(),
            keyspace_fairness: KeyspaceFairnessConfig::default(),
            cpu_admission_mode: CpuAdmissionMode::Disabled,
            global_cpu_admission: GlobalCpuAdmissionConfig::default(),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct KeyspaceFairnessConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_true")]
    pub use_wall_time: bool,
    #[serde(default)]
    pub slice_precharge_us: u64,
}

impl Default for KeyspaceFairnessConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            use_wall_time: true,
            slice_precharge_us: 0,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct GlobalCpuAdmissionConfig {
    #[serde(default)]
    pub dry_run: bool,
    #[serde(default = "default_max_cpu_cores")]
    pub max_cpu_cores: f64,
    #[serde(default = "default_cpu_refill_interval")]
    pub refill_interval: ReadableDuration,
    #[serde(default = "default_cpu_burst_window")]
    pub burst_window: ReadableDuration,
    #[serde(default = "default_admit_interval_us")]
    pub admit_interval_us: u64,
    #[serde(default = "default_admission_request_timeout")]
    pub request_timeout: ReadableDuration,
}

impl Default for GlobalCpuAdmissionConfig {
    fn default() -> Self {
        Self {
            dry_run: false,
            max_cpu_cores: default_max_cpu_cores(),
            refill_interval: default_cpu_refill_interval(),
            burst_window: default_cpu_burst_window(),
            admit_interval_us: default_admit_interval_us(),
            request_timeout: default_admission_request_timeout(),
        }
    }
}

impl GlobalCpuAdmissionConfig {
    /// Returns the global CPU tokens refilled in one interval.
    pub fn global_cpu_refill_rate_us(&self) -> Result<u64> {
        ensure!(
            self.max_cpu_cores.is_finite() && self.max_cpu_cores > 0.0,
            "read-pool.global-cpu-admission.max-cpu-cores must be finite and greater than zero"
        );
        let refill_us = u64::try_from(self.refill_interval.0.as_micros())
            .context("read-pool.global-cpu-admission.refill-interval is too large")?;
        let quota_us = self.max_cpu_cores * refill_us as f64;
        ensure!(
            quota_us.is_finite() && quota_us >= 1.0 && quota_us <= u64::MAX as f64,
            "read-pool.global-cpu-admission max CPU produces an invalid refill rate"
        );
        Ok(quota_us as u64)
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum CpuAdmissionMode {
    #[default]
    Disabled,
    FairGlobal,
    LegacyGlobal,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct KeyspaceGroupConfig {
    pub name: String,
    #[serde(default = "default_group_count")]
    pub count: usize,
    #[serde(default)]
    pub tasks: Vec<TaskConfig>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct TaskConfig {
    pub name: String,
    pub arrival_mode: ArrivalMode,
    #[serde(default)]
    pub qps: Option<f64>,
    pub concurrency: usize,
    pub task_cpu_us: u64,
    #[serde(default)]
    pub task_cpu_jitter_us: u64,
    pub slice_cpu_us: u64,
    #[serde(default)]
    pub slice_cpu_jitter_us: u64,
    #[serde(default)]
    pub blocking_wall_us: u64,
    #[serde(default)]
    pub blocking_wall_jitter_us: u64,
    #[serde(default)]
    pub priority: Priority,
    #[serde(default = "zero_duration")]
    pub start_time: ReadableDuration,
    #[serde(default = "zero_duration")]
    pub duration: ReadableDuration,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum ArrivalMode {
    OpenLoop,
    ClosedLoop,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Priority {
    High,
    #[default]
    Normal,
    Low,
}

impl SimulatorConfig {
    pub fn keyspace_count(&self) -> usize {
        self.keyspace_groups.iter().map(|group| group.count).sum()
    }

    pub fn load(path: &Path) -> Result<Self> {
        let path = resolve_config_path(path);
        let source = fs::read_to_string(&path)
            .with_context(|| format!("failed to read config {}", path.display()))?;
        let config: Self = toml::from_str(&source)
            .with_context(|| format!("failed to parse config {}", path.display()))?;
        config.validate()?;
        Ok(config)
    }

    #[cfg(test)]
    fn parse(source: &str) -> Result<Self> {
        let config: Self = toml::from_str(source)?;
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<()> {
        ensure!(
            self.duration.0 > Duration::ZERO,
            "duration must be greater than zero"
        );
        ensure!(
            self.warmup_duration.0 < self.duration.0,
            "warmup-duration must be shorter than duration"
        );
        ensure!(
            self.stats_print_interval.0 > Duration::ZERO,
            "stats-print-interval must be greater than zero"
        );
        ensure!(
            !self.report_path.as_os_str().is_empty(),
            "report-path must not be empty"
        );
        ensure!(
            !self.summary_path.as_os_str().is_empty(),
            "summary-path must not be empty"
        );
        ensure!(
            self.report_path != self.summary_path,
            "report-path and summary-path must be different"
        );
        ensure!(
            self.read_pool.workers > 0,
            "read-pool.workers must be greater than zero"
        );
        ensure!(
            self.read_pool.keyspace_fairness.slice_precharge_us <= MAX_SLICE_PRECHARGE_US,
            "read-pool.keyspace-fairness.slice-precharge-us must not exceed {MAX_SLICE_PRECHARGE_US}"
        );
        let admission = &self.read_pool.global_cpu_admission;
        ensure!(
            admission.refill_interval.0 >= Duration::from_millis(1),
            "read-pool.global-cpu-admission.refill-interval must be at least 1ms"
        );
        ensure!(
            admission.refill_interval.0 <= admission.burst_window.0,
            "read-pool.global-cpu-admission.refill-interval must not exceed burst-window"
        );
        ensure!(
            admission.admit_interval_us > 0,
            "read-pool.global-cpu-admission.admit-interval-us must be greater than zero"
        );
        ensure!(
            admission.request_timeout.0 > Duration::ZERO,
            "read-pool.global-cpu-admission.request-timeout must be greater than zero"
        );
        admission.global_cpu_refill_rate_us()?;
        match self.read_pool.cpu_admission_mode {
            CpuAdmissionMode::FairGlobal => ensure!(
                self.read_pool.keyspace_fairness.enabled,
                "fair-global CPU admission requires keyspace fairness"
            ),
            CpuAdmissionMode::LegacyGlobal => ensure!(
                !self.read_pool.keyspace_fairness.enabled,
                "legacy-global CPU admission requires keyspace fairness to be disabled"
            ),
            CpuAdmissionMode::Disabled => {}
        }
        ensure!(
            !self.keyspace_groups.is_empty(),
            "at least one keyspace group is required"
        );

        let mut group_names = HashSet::new();
        let mut total_keyspaces = 0usize;
        let mut total_task_classes = 0usize;
        for group in &self.keyspace_groups {
            ensure!(
                !group.name.trim().is_empty(),
                "keyspace group name must not be empty"
            );
            ensure!(
                group_names.insert(group.name.as_str()),
                "duplicate keyspace group name {:?}",
                group.name
            );
            ensure!(
                group.count > 0,
                "keyspace group {:?} count must be greater than zero",
                group.name
            );
            total_keyspaces = total_keyspaces
                .checked_add(group.count)
                .context("total keyspace count overflows usize")?;

            let mut task_names = HashSet::new();
            for task in &group.tasks {
                total_task_classes += 1;
                ensure!(
                    !task.name.trim().is_empty(),
                    "task name in group {:?} must not be empty",
                    group.name
                );
                ensure!(
                    task_names.insert(task.name.as_str()),
                    "duplicate task name {:?} in group {:?}",
                    task.name,
                    group.name
                );
                self.validate_task(group, task)?;
            }
        }

        ensure!(
            total_keyspaces <= u32::MAX as usize,
            "total keyspace count must not exceed {}",
            u32::MAX
        );
        ensure!(
            total_task_classes > 0,
            "at least one task class is required"
        );
        Ok(())
    }

    fn validate_task(&self, group: &KeyspaceGroupConfig, task: &TaskConfig) -> Result<()> {
        let field = |name: &str| {
            format!(
                "keyspace-groups[{}].tasks[{}].{name}",
                group.name, task.name
            )
        };

        ensure!(
            task.concurrency > 0,
            "{} must be greater than zero",
            field("concurrency")
        );
        ensure!(
            task.task_cpu_us > 0,
            "{} must be greater than zero",
            field("task-cpu-us")
        );
        ensure!(
            task.slice_cpu_us > 0,
            "{} must be greater than zero",
            field("slice-cpu-us")
        );
        checked_jitter_upper(
            task.task_cpu_us,
            task.task_cpu_jitter_us,
            &field("task-cpu-jitter-us"),
        )?;
        checked_jitter_upper(
            task.slice_cpu_us,
            task.slice_cpu_jitter_us,
            &field("slice-cpu-jitter-us"),
        )?;
        checked_jitter_upper(
            task.blocking_wall_us,
            task.blocking_wall_jitter_us,
            &field("blocking-wall-jitter-us"),
        )?;

        ensure!(
            task.start_time.0 < self.duration.0,
            "{} must be shorter than the global duration",
            field("start-time")
        );
        let active_duration = self.task_active_duration(task)?;
        ensure!(
            active_duration > Duration::ZERO,
            "{} has an empty active window",
            field("duration")
        );

        match task.arrival_mode {
            ArrivalMode::OpenLoop => {
                let qps = task
                    .qps
                    .context(format!("{} is required in open-loop mode", field("qps")))?;
                ensure!(
                    qps.is_finite() && qps > 0.0,
                    "{} must be finite and greater than zero",
                    field("qps")
                );
                let offered = qps * active_duration.as_secs_f64();
                ensure!(
                    offered.is_finite() && offered < u64::MAX as f64,
                    "{} produces too many arrivals for its active window",
                    field("qps")
                );
            }
            ArrivalMode::ClosedLoop => {
                ensure!(
                    task.qps.is_none(),
                    "{} is not valid in closed-loop mode",
                    field("qps")
                );
            }
        }
        Ok(())
    }

    pub fn task_end_time(&self, task: &TaskConfig) -> Result<Duration> {
        if task.duration.0 == Duration::ZERO {
            return Ok(self.duration.0);
        }
        Ok(task
            .start_time
            .0
            .checked_add(task.duration.0)
            .context("task start-time plus duration overflows")?
            .min(self.duration.0))
    }

    fn task_active_duration(&self, task: &TaskConfig) -> Result<Duration> {
        self.task_end_time(task)?
            .checked_sub(task.start_time.0)
            .context("task active window is invalid")
    }
}

fn resolve_config_path(path: &Path) -> PathBuf {
    if path.is_absolute() || path.exists() {
        return path.to_owned();
    }
    Path::new(YATP_SIM_ROOT).join(path)
}

fn checked_jitter_upper(base: u64, jitter: u64, field: &str) -> Result<u64> {
    base.checked_add(jitter)
        .with_context(|| format!("{field} makes the sampled value overflow u64"))
}

fn default_simulation_duration() -> ReadableDuration {
    ReadableDuration::minutes(1)
}

fn default_random_seed() -> u64 {
    1
}

fn default_stats_print_interval() -> ReadableDuration {
    ReadableDuration::secs(1)
}

fn default_cooldown_duration() -> ReadableDuration {
    ReadableDuration::secs(5)
}

fn default_report_path() -> PathBuf {
    PathBuf::from("target/yatp-sim/report.html")
}

fn default_summary_path() -> PathBuf {
    PathBuf::from("target/yatp-sim/summary.json")
}

fn default_workers() -> usize {
    4
}

fn default_max_cpu_cores() -> f64 {
    4.0
}

fn default_cpu_refill_interval() -> ReadableDuration {
    ReadableDuration::millis(100)
}

fn default_cpu_burst_window() -> ReadableDuration {
    ReadableDuration::millis(100)
}

fn default_admit_interval_us() -> u64 {
    1_000
}

fn default_admission_request_timeout() -> ReadableDuration {
    ReadableDuration::hours(1)
}

fn default_group_count() -> usize {
    1
}

fn default_true() -> bool {
    true
}

fn zero_duration() -> ReadableDuration {
    ReadableDuration::ZERO
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINIMAL_CLOSED_LOOP: &str = r#"
[[keyspace-groups]]
name = "test"

[[keyspace-groups.tasks]]
name = "read"
arrival-mode = "closed-loop"
concurrency = 2
task-cpu-us = 100
slice-cpu-us = 10
"#;

    #[test]
    fn test_defaults() {
        let config = SimulatorConfig::parse(MINIMAL_CLOSED_LOOP).unwrap();
        assert_eq!(config.duration, ReadableDuration::minutes(1));
        assert_eq!(config.warmup_duration, ReadableDuration::ZERO);
        assert_eq!(config.stats_print_interval, ReadableDuration::secs(1));
        assert_eq!(config.random_seed, 1);
        assert!(config.drain_on_stop);
        assert_eq!(config.cooldown_duration, ReadableDuration::secs(5));
        assert_eq!(
            config.report_path,
            PathBuf::from("target/yatp-sim/report.html")
        );
        assert_eq!(
            config.summary_path,
            PathBuf::from("target/yatp-sim/summary.json")
        );
        assert_eq!(config.read_pool.workers, 4);
        assert!(!config.read_pool.keyspace_fairness.enabled);
        assert!(config.read_pool.keyspace_fairness.use_wall_time);
        assert_eq!(
            config.read_pool.cpu_admission_mode,
            CpuAdmissionMode::Disabled
        );
        let admission = &config.read_pool.global_cpu_admission;
        assert!(!admission.dry_run);
        assert_eq!(admission.max_cpu_cores, 4.0);
        assert_eq!(admission.refill_interval, ReadableDuration::millis(100));
        assert_eq!(admission.burst_window, ReadableDuration::millis(100));
        assert_eq!(admission.admit_interval_us, 1_000);
        assert_eq!(admission.request_timeout, ReadableDuration::hours(1));
        assert_eq!(admission.global_cpu_refill_rate_us().unwrap(), 400_000);

        let task = &config.keyspace_groups[0].tasks[0];
        assert_eq!(task.task_cpu_jitter_us, 0);
        assert_eq!(task.slice_cpu_jitter_us, 0);
        assert_eq!(task.blocking_wall_us, 0);
        assert_eq!(task.blocking_wall_jitter_us, 0);
        assert_eq!(task.priority, Priority::Normal);
        assert_eq!(task.start_time, ReadableDuration::ZERO);
        assert_eq!(task.duration, ReadableDuration::ZERO);
    }

    #[test]
    fn test_open_loop_requires_qps() {
        let source = MINIMAL_CLOSED_LOOP.replace("closed-loop", "open-loop");
        let error = SimulatorConfig::parse(&source).unwrap_err().to_string();
        assert!(
            error.contains("qps is required in open-loop mode"),
            "{error}"
        );
    }

    #[test]
    fn test_closed_loop_rejects_qps() {
        let source = MINIMAL_CLOSED_LOOP.replace("concurrency = 2", "qps = 10\nconcurrency = 2");
        let error = SimulatorConfig::parse(&source).unwrap_err().to_string();
        assert!(
            error.contains("qps is not valid in closed-loop mode"),
            "{error}"
        );
    }

    #[test]
    fn test_unknown_fields_are_rejected() {
        let source = format!("unknown-field = true\n{MINIMAL_CLOSED_LOOP}");
        let error = format!("{:#}", SimulatorConfig::parse(&source).unwrap_err());
        assert!(error.contains("unknown field"), "{error}");
    }

    #[test]
    fn test_cooldown_duration_can_be_disabled() {
        let source = format!("cooldown-duration = \"0s\"\n{MINIMAL_CLOSED_LOOP}");
        let config = SimulatorConfig::parse(&source).unwrap();
        assert_eq!(config.cooldown_duration, ReadableDuration::ZERO);
    }

    #[test]
    fn test_fair_global_cpu_admission_requires_keyspace_fairness() {
        let source =
            format!("[read-pool]\ncpu-admission-mode = \"fair-global\"\n\n{MINIMAL_CLOSED_LOOP}");
        let error = SimulatorConfig::parse(&source).unwrap_err().to_string();
        assert!(error.contains("requires keyspace fairness"), "{error}");
    }

    #[test]
    fn test_fair_global_cpu_admission_computes_global_quota() {
        let source = format!(
            "[read-pool]\ncpu-admission-mode = \"fair-global\"\n\n[read-pool.keyspace-fairness]\nenabled = true\n\n[read-pool.global-cpu-admission]\nmax-cpu-cores = 2.5\nrefill-interval = \"20ms\"\nburst-window = \"100ms\"\nadmit-interval-us = 250\nrequest-timeout = \"5s\"\n\n{MINIMAL_CLOSED_LOOP}"
        );
        let config = SimulatorConfig::parse(&source).unwrap();
        let admission = &config.read_pool.global_cpu_admission;
        assert_eq!(
            config.read_pool.cpu_admission_mode,
            CpuAdmissionMode::FairGlobal
        );
        assert_eq!(admission.global_cpu_refill_rate_us().unwrap(), 50_000);
        assert_eq!(admission.admit_interval_us, 250);
        assert_eq!(admission.request_timeout, ReadableDuration::secs(5));
    }

    #[test]
    fn test_fair_global_cpu_admission_validates_limits_and_intervals() {
        for field in [
            "max-cpu-cores = 0",
            "refill-interval = \"0us\"",
            "refill-interval = \"101ms\"\nburst-window = \"100ms\"",
            "admit-interval-us = 0",
            "request-timeout = \"0s\"",
        ] {
            let source =
                format!("[read-pool.global-cpu-admission]\n{field}\n\n{MINIMAL_CLOSED_LOOP}");
            assert!(SimulatorConfig::parse(&source).is_err(), "accepted {field}");
        }
    }

    #[test]
    fn test_report_and_summary_paths_must_differ() {
        let source =
            format!("report-path = \"result\"\nsummary-path = \"result\"\n{MINIMAL_CLOSED_LOOP}");
        let error = SimulatorConfig::parse(&source).unwrap_err().to_string();
        assert!(
            error.contains("report-path and summary-path must be different"),
            "{error}"
        );
    }

    #[test]
    fn test_task_duration_is_clamped_to_global_duration() {
        let source = format!(
            "duration = \"10s\"\n{}",
            MINIMAL_CLOSED_LOOP.replace(
                "slice-cpu-us = 10",
                "slice-cpu-us = 10\nstart-time = \"8s\"\nduration = \"5s\"",
            )
        );
        let config = SimulatorConfig::parse(&source).unwrap();
        let task = &config.keyspace_groups[0].tasks[0];
        assert_eq!(config.task_end_time(task).unwrap(), Duration::from_secs(10));
    }

    #[test]
    fn test_example_configs_are_valid_and_use_distinct_outputs() {
        let fairness_on =
            SimulatorConfig::parse(include_str!("../configs/fairness-on.toml")).unwrap();
        let fairness_off =
            SimulatorConfig::parse(include_str!("../configs/fairness-off.toml")).unwrap();

        assert!(fairness_on.read_pool.keyspace_fairness.enabled);
        assert!(!fairness_off.read_pool.keyspace_fairness.enabled);
        assert_ne!(fairness_on.report_path, fairness_off.report_path);
        assert_ne!(fairness_on.summary_path, fairness_off.summary_path);
    }

    #[test]
    fn test_config_path_falls_back_to_yatp_sim_root() {
        let path = resolve_config_path(Path::new("configs/fairness-on.toml"));
        let expected = Path::new(YATP_SIM_ROOT).join("configs/fairness-on.toml");
        assert_eq!(
            fs::canonicalize(path).unwrap(),
            fs::canonicalize(expected).unwrap()
        );

        let missing = Path::new("configs/config-that-does-not-exist.toml");
        assert_eq!(
            resolve_config_path(missing),
            Path::new(YATP_SIM_ROOT).join(missing)
        );
    }

    #[test]
    fn test_absolute_config_path_is_unchanged() {
        let path = Path::new(YATP_SIM_ROOT).join("configs/fairness-on.toml");
        assert_eq!(resolve_config_path(&path), path);
    }
}
