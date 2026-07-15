// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{fmt::Write as _, fs, path::PathBuf};

use anyhow::{Context, Result, ensure};
use serde::Serialize;
use tikv_util::config::ReadableDuration;

use crate::{
    config::{CpuAdmissionMode, SimulatorConfig},
    metrics::{MetricsWindow, ReportData, TaskDescriptor},
};

const PAIRED_INDEX_PATH: &str = "target/yatp-sim/matrix/paired-index.json";
const PAIRED_REPORT_PATH: &str = "target/yatp-sim/matrix/paired-report.html";

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
struct PairedReport {
    schema_version: u32,
    scenarios: Vec<PairedScenarioReport>,
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
struct PairedScenarioReport {
    scenario_id: String,
    fairness_enabled: ModeSummary,
    fairness_disabled: ModeSummary,
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
struct ModeSummary {
    mode: CpuAdmissionMode,
    summary_path: PathBuf,
    combined_qps: f64,
    task_cpu_cores: f64,
    submitted: u64,
    completed: u64,
    suppressed: u64,
    cancelled: u64,
    victim: WorkloadSummary,
    offender: WorkloadSummary,
    offender_burst_victim: Option<WorkloadSummary>,
    qps_per_cpu_core: Option<f64>,
    cpu_cap_ratio: Option<f64>,
    token_retry_count: u64,
    token_wait_seconds: f64,
    request_timeout_count: u64,
    worst_task_p95_seconds: Option<f64>,
    worst_task_p99_seconds: Option<f64>,
    fair_queue_wait_p99_seconds: Option<f64>,
    combined_qps_vs_100ms: Option<f64>,
    task_cpu_vs_100ms: Option<f64>,
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
struct WorkloadSummary {
    qps: f64,
    task_cpu_cores: f64,
    p95_seconds: Option<f64>,
    p99_seconds: Option<f64>,
}

#[derive(Clone, Copy, Debug)]
enum Sweep {
    DryRun(bool),
    MaxCpu(f64),
    RefillMs(u64),
    AdmissionUs(u64),
    BurstMs(u64),
    Keyspaces(usize),
}

#[derive(Clone, Copy, Debug)]
struct Scenario {
    id: &'static str,
    sweep: Sweep,
}

const SCENARIOS: &[Scenario] = &[
    Scenario {
        id: "enforcement",
        sweep: Sweep::DryRun(false),
    },
    Scenario {
        id: "dry-run",
        sweep: Sweep::DryRun(true),
    },
    Scenario {
        id: "max-cpu-3_6",
        sweep: Sweep::MaxCpu(3.6),
    },
    Scenario {
        id: "max-cpu-2_8",
        sweep: Sweep::MaxCpu(2.8),
    },
    Scenario {
        id: "max-cpu-2_0",
        sweep: Sweep::MaxCpu(2.0),
    },
    Scenario {
        id: "max-cpu-1_6",
        sweep: Sweep::MaxCpu(1.6),
    },
    Scenario {
        id: "refill-100ms",
        sweep: Sweep::RefillMs(100),
    },
    Scenario {
        id: "refill-50ms",
        sweep: Sweep::RefillMs(50),
    },
    Scenario {
        id: "refill-20ms",
        sweep: Sweep::RefillMs(20),
    },
    Scenario {
        id: "refill-10ms",
        sweep: Sweep::RefillMs(10),
    },
    Scenario {
        id: "refill-5ms",
        sweep: Sweep::RefillMs(5),
    },
    Scenario {
        id: "refill-1ms",
        sweep: Sweep::RefillMs(1),
    },
    Scenario {
        id: "admission-1000us",
        sweep: Sweep::AdmissionUs(1_000),
    },
    Scenario {
        id: "admission-250us",
        sweep: Sweep::AdmissionUs(250),
    },
    Scenario {
        id: "admission-50us",
        sweep: Sweep::AdmissionUs(50),
    },
    Scenario {
        id: "admission-1us",
        sweep: Sweep::AdmissionUs(1),
    },
    Scenario {
        id: "burst-20ms",
        sweep: Sweep::BurstMs(20),
    },
    Scenario {
        id: "burst-50ms",
        sweep: Sweep::BurstMs(50),
    },
    Scenario {
        id: "burst-100ms",
        sweep: Sweep::BurstMs(100),
    },
    Scenario {
        id: "burst-200ms",
        sweep: Sweep::BurstMs(200),
    },
    Scenario {
        id: "keyspaces-2",
        sweep: Sweep::Keyspaces(2),
    },
    Scenario {
        id: "keyspaces-32",
        sweep: Sweep::Keyspaces(32),
    },
    Scenario {
        id: "keyspaces-128",
        sweep: Sweep::Keyspaces(128),
    },
];

pub fn paired_configs(base: &SimulatorConfig) -> Result<Vec<SimulatorConfig>> {
    let mut configs = Vec::with_capacity(SCENARIOS.len() * 2);
    for scenario in SCENARIOS {
        for mode in [CpuAdmissionMode::FairGlobal, CpuAdmissionMode::LegacyGlobal] {
            let mut config = base.clone();
            config.scenario_id = Some(scenario.id.to_owned());
            config.paired_mode = Some(mode);
            config.read_pool.cpu_admission_mode = mode;
            config.read_pool.keyspace_fairness.enabled = mode == CpuAdmissionMode::FairGlobal;
            apply_sweep(&mut config, scenario.sweep)?;
            let mode_name = match mode {
                CpuAdmissionMode::FairGlobal => "fairness-enabled",
                CpuAdmissionMode::LegacyGlobal => "fairness-disabled",
                CpuAdmissionMode::Disabled => unreachable!(),
            };
            let basename = format!("{}-{mode_name}", scenario.id);
            config.report_path = PathBuf::from(format!("target/yatp-sim/matrix/{basename}.html"));
            config.summary_path = PathBuf::from(format!("target/yatp-sim/matrix/{basename}.json"));
            configs.push(config);
        }
    }
    Ok(configs)
}

pub fn write_paired_report(reports: &[ReportData]) -> Result<()> {
    ensure!(
        reports.len() == SCENARIOS.len() * 2,
        "paired matrix produced an unexpected report count"
    );
    let mut scenarios = Vec::with_capacity(SCENARIOS.len());
    for pair in reports.chunks_exact(2) {
        let scenario_id = pair[0]
            .config
            .scenario_id
            .clone()
            .context("paired report is missing scenario ID")?;
        ensure!(
            pair[1].config.scenario_id.as_deref() == Some(scenario_id.as_str()),
            "paired reports have mismatched scenario IDs"
        );
        ensure!(
            pair[0].config.paired_mode == Some(CpuAdmissionMode::FairGlobal)
                && pair[1].config.paired_mode == Some(CpuAdmissionMode::LegacyGlobal),
            "paired reports are missing fair/legacy modes"
        );
        scenarios.push(PairedScenarioReport {
            scenario_id,
            fairness_enabled: ModeSummary::new(&pair[0]),
            fairness_disabled: ModeSummary::new(&pair[1]),
        });
    }

    let baseline = scenarios
        .iter()
        .find(|scenario| scenario.scenario_id == "refill-100ms")
        .context("paired matrix is missing the 100ms refill baseline")?;
    let fair_baseline = (
        baseline.fairness_enabled.combined_qps,
        baseline.fairness_enabled.task_cpu_cores,
    );
    let legacy_baseline = (
        baseline.fairness_disabled.combined_qps,
        baseline.fairness_disabled.task_cpu_cores,
    );
    for scenario in &mut scenarios {
        scenario.fairness_enabled.set_baseline(fair_baseline);
        scenario.fairness_disabled.set_baseline(legacy_baseline);
    }

    let report = PairedReport {
        schema_version: 1,
        scenarios,
    };
    let json = serde_json::to_string_pretty(&report)?;
    let parent = std::path::Path::new(PAIRED_INDEX_PATH)
        .parent()
        .context("paired index path has no parent")?;
    fs::create_dir_all(parent)?;
    fs::write(PAIRED_INDEX_PATH, &json)?;
    fs::write(PAIRED_REPORT_PATH, render_paired_html(&report)?)?;
    println!("wrote paired matrix index to {PAIRED_INDEX_PATH}");
    println!("wrote paired matrix report to {PAIRED_REPORT_PATH}");
    Ok(())
}

impl ModeSummary {
    fn new(report: &ReportData) -> Self {
        let measurement = &report.summary.measurement;
        let mode = report
            .config
            .paired_mode
            .unwrap_or(CpuAdmissionMode::Disabled);
        let fair_token_retry_count = measurement
            .keyspaces
            .iter()
            .filter_map(|keyspace| keyspace.fair_queue_task_slice_waits.as_ref())
            .map(|waits| waits.count)
            .sum();
        let fair_token_wait_seconds = measurement
            .keyspaces
            .iter()
            .filter_map(|keyspace| keyspace.fair_queue_task_slice_wait_seconds.as_ref())
            .map(|wait| wait.sum)
            .sum();
        let task_cpu_cores = measurement
            .tasks
            .iter()
            .map(|task| task.task_poll_cpu_cores)
            .sum();
        let combined_qps = measurement
            .tasks
            .iter()
            .map(|task| task.throughput_qps)
            .sum();
        Self {
            mode,
            summary_path: report.config.summary_path.clone(),
            combined_qps,
            task_cpu_cores,
            submitted: measurement.tasks.iter().map(|task| task.submitted).sum(),
            completed: measurement.tasks.iter().map(|task| task.completed).sum(),
            suppressed: measurement.tasks.iter().map(|task| task.suppressed).sum(),
            cancelled: measurement.tasks.iter().map(|task| task.cancelled).sum(),
            victim: summarize_group(measurement, "victim"),
            offender: summarize_group(measurement, "noisy"),
            offender_burst_victim: offender_burst_phase(report)
                .map(|phase| summarize_group(phase, "victim")),
            qps_per_cpu_core: ratio(combined_qps, task_cpu_cores),
            cpu_cap_ratio: ratio(
                task_cpu_cores,
                report.config.read_pool.global_cpu_admission.max_cpu_cores,
            ),
            token_retry_count: if mode == CpuAdmissionMode::FairGlobal {
                fair_token_retry_count
            } else {
                report
                    .cpu_admission
                    .initial_retry_count
                    .saturating_add(report.cpu_admission.runtime_allocation_count)
            },
            token_wait_seconds: if mode == CpuAdmissionMode::FairGlobal {
                fair_token_wait_seconds
            } else {
                report.cpu_admission.initial_wait_seconds
                    + report.cpu_admission.runtime_wait_seconds
            },
            request_timeout_count: report.cpu_admission.request_timeout_count,
            worst_task_p95_seconds: max_task_latency(measurement, |task| {
                task.task_latency_seconds.p95
            }),
            worst_task_p99_seconds: max_task_latency(measurement, |task| {
                task.task_latency_seconds.p99
            }),
            fair_queue_wait_p99_seconds: measurement
                .keyspaces
                .iter()
                .filter_map(|keyspace| {
                    keyspace
                        .fair_queue_task_slice_wait_seconds
                        .as_ref()
                        .and_then(|wait| wait.p99)
                })
                .reduce(f64::max),
            combined_qps_vs_100ms: None,
            task_cpu_vs_100ms: None,
        }
    }

    fn set_baseline(&mut self, baseline: (f64, f64)) {
        self.combined_qps_vs_100ms = ratio(self.combined_qps, baseline.0);
        self.task_cpu_vs_100ms = ratio(self.task_cpu_cores, baseline.1);
    }
}

fn offender_burst_phase(report: &ReportData) -> Option<&MetricsWindow> {
    report
        .summary
        .workload_phases
        .iter()
        .find(|phase| is_offender_burst_phase(&report.task_runtimes, &phase.active_runtime_ids))
        .map(|phase| &phase.metrics)
}

fn is_offender_burst_phase(task_runtimes: &[TaskDescriptor], active_runtime_ids: &[usize]) -> bool {
    let mut found_burst = false;
    for task in task_runtimes
        .iter()
        .filter(|task| task.group_name == "noisy" && task.task_name == "burst")
    {
        found_burst = true;
        if !active_runtime_ids.contains(&task.runtime_id) {
            return false;
        }
    }
    found_burst
}

fn summarize_group(measurement: &MetricsWindow, group_name: &str) -> WorkloadSummary {
    let tasks = measurement
        .tasks
        .iter()
        .filter(|task| task.group_name == group_name);
    WorkloadSummary {
        qps: tasks.clone().map(|task| task.throughput_qps).sum(),
        task_cpu_cores: tasks.clone().map(|task| task.task_poll_cpu_cores).sum(),
        p95_seconds: tasks
            .clone()
            .filter_map(|task| task.task_latency_seconds.p95)
            .reduce(f64::max),
        p99_seconds: tasks
            .filter_map(|task| task.task_latency_seconds.p99)
            .reduce(f64::max),
    }
}

fn max_task_latency(
    measurement: &MetricsWindow,
    latency: impl Fn(&crate::metrics::TaskMetricsReport) -> Option<f64>,
) -> Option<f64> {
    measurement
        .tasks
        .iter()
        .filter_map(latency)
        .reduce(f64::max)
}

fn ratio(value: f64, baseline: f64) -> Option<f64> {
    (baseline > 0.0).then_some(value / baseline)
}

fn render_paired_html(report: &PairedReport) -> Result<String> {
    let mut html = String::from(
        "<!doctype html><meta charset=\"utf-8\"><title>YATP paired matrix</title>\
         <style>body{font-family:sans-serif;margin:24px}table{border-collapse:collapse}\
         th,td{border:1px solid #ccc;padding:6px 9px;text-align:right}\
         th:first-child,td:first-child{text-align:left}</style>\
         <h1>YATP fairness enabled / disabled paired matrix</h1><table><thead><tr>\
         <th>Scenario</th><th>Fair QPS</th><th>Legacy QPS</th><th>Fair QPS / 100ms</th>\
         <th>Legacy QPS / 100ms</th><th>Fair CPU</th><th>Legacy CPU</th>\
         <th>Fair victim P99</th><th>Legacy victim P99</th><th>Fair offender P99</th>\
         <th>Legacy offender P99</th><th>Fair burst victim P95</th>\
         <th>Legacy burst victim P95</th><th>Fair burst victim P99</th>\
         <th>Legacy burst victim P99</th><th>Fair QPS/core</th><th>Legacy QPS/core</th>\
         <th>Fair token retries</th><th>Legacy token retries</th><th>Fair token wait</th>\
         <th>Legacy token wait</th><th>Fair queue wait P99</th>\
         </tr></thead><tbody>",
    );
    for scenario in &report.scenarios {
        write!(
            html,
            "<tr><td>{}</td><td>{:.2}</td><td>{:.2}</td><td>{}</td><td>{}</td>\
             <td>{:.3}</td><td>{:.3}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td>\
             <td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td>\
             <td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>",
            scenario.scenario_id,
            scenario.fairness_enabled.combined_qps,
            scenario.fairness_disabled.combined_qps,
            display_optional(scenario.fairness_enabled.combined_qps_vs_100ms),
            display_optional(scenario.fairness_disabled.combined_qps_vs_100ms),
            scenario.fairness_enabled.task_cpu_cores,
            scenario.fairness_disabled.task_cpu_cores,
            display_optional(scenario.fairness_enabled.victim.p99_seconds),
            display_optional(scenario.fairness_disabled.victim.p99_seconds),
            display_optional(scenario.fairness_enabled.offender.p99_seconds),
            display_optional(scenario.fairness_disabled.offender.p99_seconds),
            display_optional(
                scenario
                    .fairness_enabled
                    .offender_burst_victim
                    .as_ref()
                    .and_then(|summary| summary.p95_seconds),
            ),
            display_optional(
                scenario
                    .fairness_disabled
                    .offender_burst_victim
                    .as_ref()
                    .and_then(|summary| summary.p95_seconds),
            ),
            display_optional(
                scenario
                    .fairness_enabled
                    .offender_burst_victim
                    .as_ref()
                    .and_then(|summary| summary.p99_seconds),
            ),
            display_optional(
                scenario
                    .fairness_disabled
                    .offender_burst_victim
                    .as_ref()
                    .and_then(|summary| summary.p99_seconds),
            ),
            display_optional(scenario.fairness_enabled.qps_per_cpu_core),
            display_optional(scenario.fairness_disabled.qps_per_cpu_core),
            scenario.fairness_enabled.token_retry_count,
            scenario.fairness_disabled.token_retry_count,
            display_optional(Some(scenario.fairness_enabled.token_wait_seconds)),
            display_optional(Some(scenario.fairness_disabled.token_wait_seconds)),
            display_optional(scenario.fairness_enabled.fair_queue_wait_p99_seconds),
        )?;
    }
    html.push_str("</tbody></table>");
    Ok(html)
}

fn display_optional(value: Option<f64>) -> String {
    value.map_or_else(|| "N/A".to_owned(), |value| format!("{value:.3}"))
}

fn apply_sweep(config: &mut SimulatorConfig, sweep: Sweep) -> Result<()> {
    let admission = &mut config.read_pool.global_cpu_admission;
    match sweep {
        Sweep::DryRun(value) => admission.dry_run = value,
        Sweep::MaxCpu(value) => admission.max_cpu_cores = value,
        Sweep::RefillMs(value) => admission.refill_interval = ReadableDuration::millis(value),
        Sweep::AdmissionUs(value) => admission.admit_interval_us = value,
        Sweep::BurstMs(value) => {
            admission.burst_window = ReadableDuration::millis(value);
            if admission.refill_interval.0 > admission.burst_window.0 {
                admission.refill_interval = admission.burst_window;
            }
        }
        Sweep::Keyspaces(count) => set_total_keyspaces(config, count)?,
    }
    Ok(())
}

fn set_total_keyspaces(config: &mut SimulatorConfig, count: usize) -> Result<()> {
    ensure!(
        count >= config.keyspace_groups.len(),
        "keyspace sweep is smaller than group count"
    );
    for group in &mut config.keyspace_groups {
        group.count = 1;
    }
    config.keyspace_groups[0].count += count - config.keyspace_groups.len();
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    #[test]
    fn every_matrix_scenario_has_an_identical_mode_twin() {
        let base = SimulatorConfig::load(std::path::Path::new("configs/fairness-on.toml")).unwrap();
        let configs = paired_configs(&base).unwrap();
        let mut pairs: BTreeMap<String, Vec<CpuAdmissionMode>> = BTreeMap::new();
        for config in &configs {
            pairs
                .entry(config.scenario_id.clone().unwrap())
                .or_default()
                .push(config.paired_mode.unwrap());
        }
        assert_eq!(pairs.len(), SCENARIOS.len());
        for modes in pairs.values() {
            assert_eq!(
                modes,
                &[CpuAdmissionMode::FairGlobal, CpuAdmissionMode::LegacyGlobal]
            );
        }

        for pair in configs.chunks_exact(2) {
            let mut fair = pair[0].clone();
            let mut legacy = pair[1].clone();
            fair.read_pool.cpu_admission_mode = CpuAdmissionMode::Disabled;
            legacy.read_pool.cpu_admission_mode = CpuAdmissionMode::Disabled;
            fair.read_pool.keyspace_fairness.enabled = false;
            legacy.read_pool.keyspace_fairness.enabled = false;
            fair.paired_mode = None;
            legacy.paired_mode = None;
            fair.report_path = PathBuf::new();
            legacy.report_path = PathBuf::new();
            fair.summary_path = PathBuf::new();
            legacy.summary_path = PathBuf::new();
            assert_eq!(
                serde_json::to_value(fair).unwrap(),
                serde_json::to_value(legacy).unwrap(),
                "paired scenario parameters drifted"
            );
        }
    }

    #[test]
    fn identifies_phase_with_all_offender_burst_runtimes() {
        let task = |runtime_id, group_name: &str, task_name: &str| TaskDescriptor {
            runtime_id,
            keyspace_id: runtime_id as u32,
            keyspace_name: format!("keyspace-{runtime_id}"),
            group_name: group_name.to_owned(),
            group_instance: 1,
            task_name: task_name.to_owned(),
        };
        let tasks = vec![
            task(0, "noisy", "normal"),
            task(1, "noisy", "burst"),
            task(2, "noisy", "burst"),
            task(3, "victim", "normal"),
        ];

        assert!(!is_offender_burst_phase(&tasks, &[0, 1, 3]));
        assert!(is_offender_burst_phase(&tasks, &[0, 1, 2, 3]));
        assert!(!is_offender_burst_phase(&tasks[..1], &[0]));
    }
}
