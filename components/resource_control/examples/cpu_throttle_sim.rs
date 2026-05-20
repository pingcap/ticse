// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    env, fs,
    hint::black_box,
    path::{Path, PathBuf},
    sync::Arc,
    thread,
    thread::JoinHandle,
    time::{Duration, Instant},
};

use chrono::Local;
use cpu_time::ThreadTime;
use crossbeam::channel::{Receiver, RecvTimeoutError, Sender};
use resource_control::{CpuThrottleManager, CpuTokenHandle, ReadLimiter};
use serde_derive::Deserialize;
use tikv_util::config::ReadableDuration;

type Interval = ReadableDuration;

const GENERATOR_TICK_INTERVAL: Duration = Duration::from_millis(100);

#[derive(Clone, Debug)]
struct SimConfig {
    rc: resource_control::Config,
    duration: Interval,
    stats_print_interval: Interval,
    report_path: String,
    worker_threads: usize,
    rpc_slice_us: u64,
    keyspace_groups: Vec<KeyspaceGroupConfig>,
}

impl Default for SimConfig {
    fn default() -> Self {
        let mut rc = resource_control::Config::default();
        rc.enabled = true;
        rc.read_enabled = true;
        rc.cpu_throttle.enabled = true;
        rc.cpu_throttle.enable_burst = true;
        rc.cpu_throttle.enable_fair_allocation = true;
        rc.cpu_throttle.enable_dynamic_adjustment = true;

        SimConfig {
            rc,
            duration: ReadableDuration::hours(1),
            stats_print_interval: ReadableDuration::secs(1),
            report_path: "report.html".to_string(),
            worker_threads: 1,
            rpc_slice_us: 100,
            keyspace_groups: vec![
                KeyspaceGroupConfig {
                    name: "group-a".to_string(),
                    count: 1,
                    tasks: vec![TaskConfig::default()],
                },
                KeyspaceGroupConfig {
                    name: "group-b".to_string(),
                    count: 1,
                    tasks: vec![TaskConfig::default()],
                },
            ],
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default, rename_all = "kebab-case")]
struct FileConfig {
    #[serde(rename = "resource_control", alias = "resource-control")]
    resource_control: resource_control::Config,
    duration: Interval,
    #[serde(alias = "stats_print_interval")]
    stats_print_interval: Interval,
    #[serde(alias = "report_path")]
    report_path: String,
    #[serde(alias = "worker_threads")]
    worker_threads: usize,
    #[serde(alias = "rpc_slice_us")]
    rpc_slice_us: u64,
    #[serde(alias = "keyspace_groups")]
    keyspace_groups: Vec<KeyspaceGroupConfig>,
}

impl Default for FileConfig {
    fn default() -> Self {
        let cfg = SimConfig::default();
        FileConfig {
            resource_control: cfg.rc,
            duration: cfg.duration,
            stats_print_interval: cfg.stats_print_interval,
            report_path: cfg.report_path,
            worker_threads: cfg.worker_threads,
            rpc_slice_us: cfg.rpc_slice_us,
            keyspace_groups: cfg.keyspace_groups,
        }
    }
}

impl From<FileConfig> for SimConfig {
    fn from(value: FileConfig) -> Self {
        let mut cfg = SimConfig {
            rc: value.resource_control,
            duration: value.duration,
            stats_print_interval: value.stats_print_interval,
            report_path: value.report_path,
            worker_threads: value.worker_threads,
            rpc_slice_us: value.rpc_slice_us,
            keyspace_groups: value.keyspace_groups,
        };
        cfg.normalize();
        cfg
    }
}

impl SimConfig {
    fn normalize(&mut self) {
        if self.duration.0.is_zero() {
            self.duration = ReadableDuration::secs(1);
        }
        if self.stats_print_interval.0.is_zero() {
            self.stats_print_interval = ReadableDuration::secs(1);
        }
        if self.report_path.is_empty() {
            self.report_path = "report.html".to_string();
        }
        self.worker_threads = self.worker_threads.max(1);
        self.rpc_slice_us = self.rpc_slice_us.max(1);
        assert!(
            !self.keyspace_groups.is_empty(),
            "at least one keyspace group is required"
        );

        let mut seen = HashMap::new();
        for group in &self.keyspace_groups {
            if !group.name.is_empty() {
                assert!(
                    seen.insert(group.name.as_str(), ()).is_none(),
                    "duplicate keyspace group name {}",
                    group.name
                );
            }
            assert!(
                group.count > 0,
                "keyspace group count must be greater than 0"
            );
            let mut task_names = HashMap::new();
            for task in &group.tasks {
                assert!(
                    task.concurrency > 0,
                    "task concurrency must be greater than 0"
                );
                if !task.name.is_empty() {
                    assert!(
                        task_names.insert(task.name.as_str(), ()).is_none(),
                        "duplicate task name {} in keyspace group {}",
                        task.name,
                        group.name
                    );
                }
            }
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default, rename_all = "kebab-case")]
struct KeyspaceGroupConfig {
    name: String,
    count: usize,
    tasks: Vec<TaskConfig>,
}

impl Default for KeyspaceGroupConfig {
    fn default() -> Self {
        KeyspaceGroupConfig {
            name: String::new(),
            count: 1,
            tasks: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default, rename_all = "kebab-case")]
struct TaskConfig {
    name: String,
    qps: f64,
    concurrency: usize,
    #[serde(alias = "cpu_ms")]
    cpu_ms: u64,
    #[serde(alias = "start_time")]
    start_time: Interval,
    duration: Interval,
}

impl Default for TaskConfig {
    fn default() -> Self {
        TaskConfig {
            name: String::new(),
            qps: 1000.0,
            concurrency: 1,
            cpu_ms: 50,
            start_time: ReadableDuration::ZERO,
            duration: ReadableDuration::ZERO,
        }
    }
}

#[derive(Debug)]
struct SQLTask {
    group_index: usize,
    task_index: usize,
    keyspace_id: u32,
    group_name: String,
    task_name: String,
    remaining_cpu_us: u64,
    arrival: Option<Instant>,
    deadline: Instant,
    throttle_wait_started_at: Option<Instant>,
    non_throttle_wait_started_at: Option<Instant>,
    throttle_wait: Duration,
    schedule_wait: Duration,
}

struct RpcSlice {
    task: SQLTask,
    cpu_us: u64,
    handle: CpuTokenHandle,
}

struct SqlTaskGenerator {
    groups: Vec<KeyspaceGroupRuntime>,
    start: Instant,
    last_gen: Instant,
}

struct KeyspaceGroupRuntime {
    name: String,
    keyspace_ids: Vec<u32>,
    tasks: Vec<TaskRuntime>,
}

struct TaskRuntime {
    config: TaskConfig,
    generation_credit: f64,
    in_flight_sql: usize,
    next_keyspace_index: usize,
    started: bool,
    stopped: bool,
}

struct CompletedSqlTask {
    group_index: usize,
    task_index: usize,
    group_name: String,
    task_name: String,
    latency: Duration,
    throttle_wait: Duration,
    schedule_wait: Duration,
}

struct CpuUsageSample {
    group_name: String,
    task_name: String,
    cpu_us: u64,
}

impl SqlTaskGenerator {
    fn new(cfg: &SimConfig) -> Self {
        let now = Instant::now();
        let mut next_keyspace_id = 1u32;
        SqlTaskGenerator {
            groups: cfg
                .keyspace_groups
                .iter()
                .enumerate()
                .map(|(group_index, group)| {
                    let first_keyspace_id = next_keyspace_id;
                    next_keyspace_id += group.count as u32;
                    KeyspaceGroupRuntime {
                        name: display_name(&group.name, group_index),
                        keyspace_ids: (first_keyspace_id..next_keyspace_id).collect(),
                        tasks: group
                            .tasks
                            .iter()
                            .enumerate()
                            .map(|(task_index, config)| {
                                let mut config = config.clone();
                                config.name = display_name(&config.name, task_index);
                                TaskRuntime {
                                    config,
                                    generation_credit: 0.0,
                                    in_flight_sql: 0,
                                    next_keyspace_index: 0,
                                    started: false,
                                    stopped: false,
                                }
                            })
                            .collect(),
                    }
                })
                .collect(),
            start: now,
            last_gen: now,
        }
    }

    fn generate(&mut self, now: Instant) -> Vec<SQLTask> {
        let tick = now.saturating_duration_since(self.last_gen);
        let mut tasks = Vec::new();
        let tick_secs = tick.as_secs_f64();
        let elapsed = now.saturating_duration_since(self.start);
        for (group_index, group) in self.groups.iter_mut().enumerate() {
            for (task_index, task) in group.tasks.iter_mut().enumerate() {
                if !task.is_active(&group.name, elapsed) {
                    continue;
                }

                task.generation_credit +=
                    task.config.qps * group.keyspace_ids.len() as f64 * tick_secs;
                while task.generation_credit >= 1.0 {
                    task.generation_credit -= 1.0;
                    if task.in_flight_sql >= task.config.concurrency {
                        continue;
                    }

                    task.in_flight_sql += 1;
                    let keyspace_id = group.keyspace_ids[task.next_keyspace_index];
                    task.next_keyspace_index =
                        (task.next_keyspace_index + 1) % group.keyspace_ids.len();
                    tasks.push(SQLTask {
                        group_index,
                        task_index,
                        keyspace_id,
                        group_name: group.name.clone(),
                        task_name: task.config.name.clone(),
                        remaining_cpu_us: task.config.cpu_ms * 1000,
                        arrival: None,
                        deadline: now + Duration::from_secs(3600),
                        throttle_wait_started_at: None,
                        non_throttle_wait_started_at: None,
                        throttle_wait: Duration::ZERO,
                        schedule_wait: Duration::ZERO,
                    });
                }
            }
        }
        self.last_gen = now;
        tasks
    }

    fn record_completed(&mut self, completed: CompletedSqlTask) {
        if let Some(task) = self
            .groups
            .get_mut(completed.group_index)
            .and_then(|group| group.tasks.get_mut(completed.task_index))
        {
            task.in_flight_sql = task.in_flight_sql.saturating_sub(1);
        }
    }
}

fn display_name(name: &str, index: usize) -> String {
    if name.is_empty() {
        index.to_string()
    } else {
        name.to_string()
    }
}

mod stats {
    use super::*;

    const TABLE_SEPARATOR_LEN: usize = 168;

    pub struct Stats {
        start_at: Instant,
        last_print_at: Instant,
        print_interval: Duration,
        next_print_at: Instant,
        worker_threads: usize,
        cpu_us: u64,
        task_cpu_us: BTreeMap<(String, String), u64>,
        latency_us: BTreeMap<(String, String), Vec<u64>>,
        throttle_wait_us: BTreeMap<(String, String), Vec<u64>>,
        schedule_wait_us: BTreeMap<(String, String), Vec<u64>>,
        series: BTreeMap<(String, String), Vec<StatsSample>>,
        table_rows: Vec<StatsTableRow>,
    }

    struct StatsSample {
        time_secs: f64,
        cpu: f64,
        qps: f64,
        avg_ms: f64,
        throttle_ms: f64,
        schedule_ms: f64,
        p50_ms: f64,
        p80_ms: f64,
        p99_ms: f64,
        p999_ms: f64,
    }

    struct StatsTableRow {
        window_start_secs: f64,
        window_end_secs: f64,
        interval_secs: f64,
        worker_cpu_cores: f64,
        worker_cpu_ratio: f64,
        group_name: String,
        task_name: String,
        cpu: f64,
        qps: f64,
        avg_ms: f64,
        throttle_ms: f64,
        schedule_ms: f64,
        p50_ms: f64,
        p80_ms: f64,
        p99_ms: f64,
        p999_ms: f64,
    }

    #[derive(Clone, Copy)]
    enum Metric {
        Qps,
        Cpu,
        AvgMs,
        ThrottleMs,
        ScheduleMs,
        P50Ms,
        P80Ms,
        P99Ms,
        P999Ms,
    }

    impl Stats {
        pub fn new(print_interval: Duration, worker_threads: usize) -> Self {
            let now = Instant::now();
            Stats {
                start_at: now,
                last_print_at: now,
                print_interval,
                next_print_at: now + print_interval,
                worker_threads,
                cpu_us: 0,
                task_cpu_us: BTreeMap::new(),
                latency_us: BTreeMap::new(),
                throttle_wait_us: BTreeMap::new(),
                schedule_wait_us: BTreeMap::new(),
                series: BTreeMap::new(),
                table_rows: Vec::new(),
            }
        }

        pub fn record_cpu_usage(&mut self, sample: CpuUsageSample) {
            self.cpu_us = self.cpu_us.saturating_add(sample.cpu_us);
            *self
                .task_cpu_us
                .entry((sample.group_name, sample.task_name))
                .or_default() += sample.cpu_us;
        }

        pub fn record_completed(
            &mut self,
            group_name: &str,
            task_name: &str,
            latency: Duration,
            throttle_wait: Duration,
            schedule_wait: Duration,
        ) {
            let latency_us = latency.as_micros() as u64;
            let key = (group_name.to_string(), task_name.to_string());
            self.latency_us
                .entry(key.clone())
                .or_default()
                .push(latency_us);
            self.throttle_wait_us
                .entry(key.clone())
                .or_default()
                .push(throttle_wait.as_micros() as u64);
            self.schedule_wait_us
                .entry(key)
                .or_default()
                .push(schedule_wait.as_micros() as u64);
        }

        pub fn maybe_print(&mut self, now: Instant) {
            if now >= self.next_print_at {
                self.print_and_reset(now);
            }
        }

        pub fn write_html_report(&self, report_path: &str) {
            write_html_report(report_path, &self.series, &self.table_rows);
        }

        pub fn flush(&mut self, now: Instant) {
            if !self.latency_us.is_empty() || self.cpu_us > 0 {
                self.print_and_reset(now);
            }
        }

        fn print_and_reset(&mut self, now: Instant) {
            if self.latency_us.is_empty() && self.cpu_us == 0 {
                self.last_print_at = now;
                self.next_print_at = now + self.print_interval;
                return;
            }

            let window_start = self
                .last_print_at
                .saturating_duration_since(self.start_at)
                .as_secs_f64();
            let window_end = now.saturating_duration_since(self.start_at).as_secs_f64();
            let window_secs = now
                .saturating_duration_since(self.last_print_at)
                .as_secs_f64()
                .max(f64::EPSILON);
            let cpu_cores = self.cpu_us as f64 / 1_000_000.0 / window_secs;
            let cpu_ratio = cpu_cores / self.worker_threads as f64 * 100.0;
            println!();
            println!(
                "[{}] stats window [{:.1}s, {:.1}s), interval {:.1}s, worker_cpu {:.2} cores ({:.1}% of {} workers)",
                format_elapsed(now.saturating_duration_since(self.start_at)),
                window_start,
                window_end,
                window_secs,
                cpu_cores,
                cpu_ratio,
                self.worker_threads
            );
            println!(
                "{:<8} {:<10} {:<8} {:<10} {:<12} {:<12} {:<12} {:<10} {:<10} {:<10} {:<10}",
                "group",
                "task",
                "cpu%",
                "qps",
                "avg_ms",
                "avg_thro_ms",
                "avg_sched_ms",
                "p50_ms",
                "p80_ms",
                "p99_ms",
                "p999_ms"
            );
            println!("{}", "-".repeat(TABLE_SEPARATOR_LEN));

            let mut keys: Vec<_> = self
                .latency_us
                .keys()
                .chain(self.task_cpu_us.keys())
                .chain(self.throttle_wait_us.keys())
                .chain(self.schedule_wait_us.keys())
                .cloned()
                .collect();
            keys.sort();
            keys.dedup();
            for (group_name, task_name) in keys {
                let latencies = self
                    .latency_us
                    .entry((group_name.clone(), task_name.clone()))
                    .or_default();
                latencies.sort_unstable();
                let task_cpu_us = self
                    .task_cpu_us
                    .get(&(group_name.clone(), task_name.clone()))
                    .copied()
                    .unwrap_or_default();
                let task_cpu = task_cpu_us as f64 / 1_000_000.0 / window_secs * 100.0;
                let count = latencies.len() as f64;
                let qps = count / window_secs;
                let avg_ms = if latencies.is_empty() {
                    0.0
                } else {
                    latencies.iter().sum::<u64>() as f64 / count / 1000.0
                };
                let throttle_ms = avg_ms_for(
                    self.throttle_wait_us
                        .get(&(group_name.clone(), task_name.clone())),
                );
                let schedule_ms = avg_ms_for(
                    self.schedule_wait_us
                        .get(&(group_name.clone(), task_name.clone())),
                );
                let p50_ms = percentile(latencies, 0.50) as f64 / 1000.0;
                let p80_ms = percentile(latencies, 0.80) as f64 / 1000.0;
                let p99_ms = percentile(latencies, 0.99) as f64 / 1000.0;
                let p999_ms = percentile(latencies, 0.999) as f64 / 1000.0;
                self.series
                    .entry((group_name.clone(), task_name.clone()))
                    .or_default()
                    .push(StatsSample {
                        time_secs: window_end,
                        cpu: task_cpu,
                        qps,
                        avg_ms,
                        throttle_ms,
                        schedule_ms,
                        p50_ms,
                        p80_ms,
                        p99_ms,
                        p999_ms,
                    });
                self.table_rows.push(StatsTableRow {
                    window_start_secs: window_start,
                    window_end_secs: window_end,
                    interval_secs: window_secs,
                    worker_cpu_cores: cpu_cores,
                    worker_cpu_ratio: cpu_ratio,
                    group_name: group_name.clone(),
                    task_name: task_name.clone(),
                    cpu: task_cpu,
                    qps,
                    avg_ms,
                    throttle_ms,
                    schedule_ms,
                    p50_ms,
                    p80_ms,
                    p99_ms,
                    p999_ms,
                });
                println!(
                    "{:<8} {:<10} {:<8.1} {:<10.2} {:<12.2} {:<12.2} {:<12.2} {:<10.2} {:<10.2} {:<10.2} {:<10.2}",
                    group_name,
                    task_name,
                    task_cpu,
                    qps,
                    avg_ms,
                    throttle_ms,
                    schedule_ms,
                    p50_ms,
                    p80_ms,
                    p99_ms,
                    p999_ms,
                );
            }

            self.latency_us.clear();
            self.throttle_wait_us.clear();
            self.schedule_wait_us.clear();
            self.task_cpu_us.clear();
            self.cpu_us = 0;
            self.last_print_at = now;
            self.next_print_at = now + self.print_interval;
        }
    }

    fn write_html_report(
        report_path: &str,
        series: &BTreeMap<(String, String), Vec<StatsSample>>,
        table_rows: &[StatsTableRow],
    ) {
        let metrics = [
            Metric::Cpu,
            Metric::Qps,
            Metric::AvgMs,
            Metric::ThrottleMs,
            Metric::ScheduleMs,
            Metric::P50Ms,
            Metric::P80Ms,
            Metric::P99Ms,
            Metric::P999Ms,
        ];
        let chart_sections = metrics
            .iter()
            .map(|metric| render_chart_section(*metric))
            .collect::<String>();
        let stats_table = render_stats_table(table_rows);
        let chart_script = render_chart_script(series, &metrics);

        let html = format!(
            "<!doctype html><html><head><meta charset=\"utf-8\"><title>CPU Throttle Simulation Report</title><script src=\"https://cdn.jsdelivr.net/npm/chart.js\"></script><style>body{{font-family:-apple-system,BlinkMacSystemFont,\"Segoe UI\",sans-serif;margin:32px;color:#1f2933}}h1{{margin-bottom:24px}}section{{margin:0 0 36px}}h2{{font-size:18px;margin:0 0 10px}}.chart-wrap{{height:320px;border:1px solid #d8dee4;padding:16px;background:#fff}}.table-wrap{{overflow:auto;border:1px solid #d8dee4;background:#fff}}table{{border-collapse:collapse;width:100%;font-size:13px}}th,td{{border:1px solid #d8dee4;padding:6px 8px;text-align:left;white-space:nowrap}}th{{background:#f6f8fa}}</style></head><body><h1>CPU Throttle Simulation Report</h1>{}{}{}</body></html>",
            chart_sections, stats_table, chart_script
        );
        let report_path = resolve_report_path(report_path);
        if let Some(parent) = report_path.parent() {
            fs::create_dir_all(parent).unwrap_or_else(|err| {
                panic!(
                    "failed to create report directory {}: {err}",
                    parent.display()
                );
            });
        }
        fs::write(&report_path, html).unwrap_or_else(|err| {
            panic!("failed to write report {}: {err}", report_path.display());
        });
        let report_path =
            fs::canonicalize(&report_path).unwrap_or_else(|_| report_path.to_path_buf());
        println!("wrote report to {}", report_path.display());
    }

    fn resolve_report_path(report_path: &str) -> PathBuf {
        let report_path = Path::new(report_path);
        let report_path = if report_path.is_absolute() {
            report_path.to_path_buf()
        } else {
            cargo_target_dir()
                .unwrap_or_else(|| PathBuf::from("target"))
                .join(report_path)
        };

        timestamped_report_path(&report_path)
    }

    fn timestamped_report_path(report_path: &Path) -> PathBuf {
        let timestamp = report_timestamp();
        let stem = report_path
            .file_stem()
            .and_then(|stem| stem.to_str())
            .unwrap_or("report");
        let extension = report_path
            .extension()
            .and_then(|extension| extension.to_str())
            .unwrap_or("html");
        let file_name = if extension.is_empty() {
            format!("{stem}-{timestamp}")
        } else {
            format!("{stem}-{timestamp}.{extension}")
        };

        let mut timestamped_path = report_path.to_path_buf();
        timestamped_path.set_file_name(file_name);
        timestamped_path
    }

    fn report_timestamp() -> String {
        Local::now().format("%Y%m%d-%H%M%S").to_string()
    }

    fn cargo_target_dir() -> Option<PathBuf> {
        let current_exe = env::current_exe().ok()?;
        current_exe
            .ancestors()
            .find(|path| path.file_name().is_some_and(|name| name == "target"))
            .map(Path::to_path_buf)
    }

    fn render_chart_section(metric: Metric) -> String {
        format!(
            "<section><h2>{}</h2><div class=\"chart-wrap\"><canvas id=\"{}\"></canvas></div></section>",
            escape_html(metric_title(metric)),
            metric_id(metric)
        )
    }

    fn render_stats_table(rows: &[StatsTableRow]) -> String {
        if rows.is_empty() {
            return "<section><h2>Stats Table</h2><p>No stats were collected.</p></section>"
                .to_string();
        }

        let mut grouped_rows: BTreeMap<(&str, &str), Vec<&StatsTableRow>> = BTreeMap::new();
        for row in rows {
            grouped_rows
                .entry((&row.group_name, &row.task_name))
                .or_default()
                .push(row);
        }

        let tables = grouped_rows
            .iter()
            .map(|((group_name, task_name), rows)| {
                let body = rows
                    .iter()
                    .map(|row| render_stats_table_row(row))
                    .collect::<String>();
                format!(
                    "<h3>{}/{}</h3><div class=\"table-wrap\"><table><thead>{}</thead><tbody>{}</tbody></table></div>",
                    escape_html(group_name),
                    escape_html(task_name),
                    render_stats_table_header(),
                    body
                )
            })
            .collect::<String>();

        format!("<section><h2>Stats Tables</h2>{}</section>", tables)
    }

    fn render_stats_table_header() -> &'static str {
        "<tr><th>window</th><th>interval_s</th><th>worker_cpu_cores</th><th>worker_cpu%</th><th>cpu%</th><th>qps</th><th>avg_ms</th><th>avg_thro_ms</th><th>avg_sched_ms</th><th>p50_ms</th><th>p80_ms</th><th>p99_ms</th><th>p999_ms</th></tr>"
    }

    fn render_stats_table_row(row: &StatsTableRow) -> String {
        format!(
            "<tr><td>[{:.1}s, {:.1}s)</td><td>{:.1}</td><td>{:.2}</td><td>{:.1}</td><td>{:.1}</td><td>{:.2}</td><td>{:.2}</td><td>{:.2}</td><td>{:.2}</td><td>{:.2}</td><td>{:.2}</td><td>{:.2}</td><td>{:.2}</td></tr>",
            row.window_start_secs,
            row.window_end_secs,
            row.interval_secs,
            row.worker_cpu_cores,
            row.worker_cpu_ratio,
            row.cpu,
            row.qps,
            row.avg_ms,
            row.throttle_ms,
            row.schedule_ms,
            row.p50_ms,
            row.p80_ms,
            row.p99_ms,
            row.p999_ms
        )
    }

    fn render_chart_script(
        series: &BTreeMap<(String, String), Vec<StatsSample>>,
        metrics: &[Metric],
    ) -> String {
        const COLORS: [&str; 10] = [
            "#2563eb", "#dc2626", "#16a34a", "#9333ea", "#ea580c", "#0891b2", "#be123c", "#4f46e5",
            "#65a30d", "#93370d",
        ];
        let mut configs = String::new();
        for metric in metrics {
            let datasets = series
                .iter()
                .enumerate()
                .map(|(index, ((group_name, task_name), samples))| {
                    let data = samples
                        .iter()
                        .map(|sample| {
                            format!(
                                "{{x:{:.3},y:{:.3}}}",
                                sample.time_secs,
                                metric_value(sample, *metric)
                            )
                        })
                        .collect::<Vec<_>>()
                        .join(",");
                    format!(
                        "{{label:\"{}\",borderColor:\"{}\",backgroundColor:\"{}\",data:[{}],pointRadius:2,borderWidth:2,tension:0.15}}",
                        escape_js_string(&format!("{group_name}/{task_name}")),
                        COLORS[index % COLORS.len()],
                        COLORS[index % COLORS.len()],
                        data
                    )
                })
                .collect::<Vec<_>>()
                .join(",");
            configs.push_str(&format!(
                "createLineChart(\"{}\",\"{}\",\"{}\",\"{}\",[{}]);",
                metric_id(*metric),
                escape_js_string(metric_title(*metric)),
                escape_js_string(metric_y_label(*metric)),
                escape_js_string(metric_unit(*metric)),
                datasets
            ));
        }

        format!(
            "<script>
const verticalHoverLine = {{
  id: \"verticalHoverLine\",
  afterDraw: function(chart) {{
    const active = chart.tooltip && chart.tooltip.getActiveElements
      ? chart.tooltip.getActiveElements()
      : [];
    if (!active.length) return;

    const ctx = chart.ctx;
    const x = active[0].element.x;
    const area = chart.chartArea;
    ctx.save();
    ctx.beginPath();
    ctx.setLineDash([5, 5]);
    ctx.moveTo(x, area.top);
    ctx.lineTo(x, area.bottom);
    ctx.lineWidth = 1;
    ctx.strokeStyle = \"rgba(31, 41, 55, 0.45)\";
    ctx.stroke();
    ctx.restore();
  }}
}};

function createLineChart(id, title, yLabel, unit, datasets) {{
  new Chart(document.getElementById(id), {{
    type: \"line\",
    data: {{ datasets: datasets }},
    plugins: [verticalHoverLine],
    options: {{
      responsive: true,
      maintainAspectRatio: false,
      parsing: false,
      interaction: {{ mode: \"nearest\", axis: \"x\", intersect: false }},
      plugins: {{
        legend: {{
          position: \"bottom\",
          onClick: function(event, legendItem, legend) {{
            const chart = legend.chart;
            const clickedIndex = legendItem.datasetIndex;
            const visibleIndexes = chart.data.datasets
              .map(function(_, index) {{ return chart.isDatasetVisible(index) ? index : -1; }})
              .filter(function(index) {{ return index >= 0; }});
            const onlyClickedVisible = visibleIndexes.length === 1 && visibleIndexes[0] === clickedIndex;

            chart.data.datasets.forEach(function(_, index) {{
              chart.setDatasetVisibility(index, onlyClickedVisible || index === clickedIndex);
            }});
            chart.update();
          }}
        }},
        tooltip: {{
          enabled: true,
          mode: \"nearest\",
          intersect: false,
          callbacks: {{
            title: function(items) {{
              if (!items.length) return \"\";
              return \"time \" + Number(items[0].parsed.x).toFixed(1) + \"s\";
            }},
            label: function(item) {{
              return item.dataset.label + \": \" + Number(item.parsed.y).toFixed(2) + unit;
            }}
          }}
        }}
      }},
      scales: {{
        x: {{
          type: \"linear\",
          title: {{ display: true, text: \"time (s)\" }},
          ticks: {{ callback: function(value) {{ return value + \"s\"; }} }}
        }},
        y: {{
          beginAtZero: true,
          title: {{ display: true, text: yLabel }}
        }}
      }}
    }}
  }});
}}
{}</script>",
            configs
        )
    }

    fn metric_id(metric: Metric) -> &'static str {
        match metric {
            Metric::Cpu => "chart-cpu",
            Metric::Qps => "chart-qps",
            Metric::AvgMs => "chart-avg-ms",
            Metric::ThrottleMs => "chart-throttle-ms",
            Metric::ScheduleMs => "chart-schedule-ms",
            Metric::P50Ms => "chart-p50-ms",
            Metric::P80Ms => "chart-p80-ms",
            Metric::P99Ms => "chart-p99-ms",
            Metric::P999Ms => "chart-p999-ms",
        }
    }

    fn metric_y_label(metric: Metric) -> &'static str {
        match metric {
            Metric::Cpu => "% of single CPU",
            Metric::Qps => "QPS",
            Metric::AvgMs
            | Metric::ThrottleMs
            | Metric::ScheduleMs
            | Metric::P50Ms
            | Metric::P80Ms
            | Metric::P99Ms
            | Metric::P999Ms => "ms",
        }
    }

    fn metric_unit(metric: Metric) -> &'static str {
        match metric {
            Metric::Cpu => "%",
            Metric::Qps => " QPS",
            Metric::AvgMs
            | Metric::ThrottleMs
            | Metric::ScheduleMs
            | Metric::P50Ms
            | Metric::P80Ms
            | Metric::P99Ms
            | Metric::P999Ms => "ms",
        }
    }

    fn metric_title(metric: Metric) -> &'static str {
        match metric {
            Metric::Cpu => "CPU (% of single CPU)",
            Metric::Qps => "QPS",
            Metric::AvgMs => "Average Latency (ms)",
            Metric::ThrottleMs => "Average Throttle Wait (ms)",
            Metric::ScheduleMs => "Average Schedule Wait (ms)",
            Metric::P50Ms => "P50 Latency (ms)",
            Metric::P80Ms => "P80 Latency (ms)",
            Metric::P99Ms => "P99 Latency (ms)",
            Metric::P999Ms => "P999 Latency (ms)",
        }
    }

    fn metric_value(sample: &StatsSample, metric: Metric) -> f64 {
        match metric {
            Metric::Cpu => sample.cpu,
            Metric::Qps => sample.qps,
            Metric::AvgMs => sample.avg_ms,
            Metric::ThrottleMs => sample.throttle_ms,
            Metric::ScheduleMs => sample.schedule_ms,
            Metric::P50Ms => sample.p50_ms,
            Metric::P80Ms => sample.p80_ms,
            Metric::P99Ms => sample.p99_ms,
            Metric::P999Ms => sample.p999_ms,
        }
    }

    fn escape_html(value: &str) -> String {
        value
            .replace('&', "&amp;")
            .replace('<', "&lt;")
            .replace('>', "&gt;")
            .replace('"', "&quot;")
            .replace('\'', "&#39;")
    }

    fn escape_js_string(value: &str) -> String {
        value
            .replace('\\', "\\\\")
            .replace('"', "\\\"")
            .replace('\n', "\\n")
            .replace('\r', "\\r")
    }

    fn format_elapsed(duration: Duration) -> String {
        let mut secs = duration.as_secs();
        let hours = secs / 3600;
        secs %= 3600;
        let minutes = secs / 60;
        secs %= 60;

        if hours > 0 {
            format!("{hours}h{minutes}m{secs}s")
        } else if minutes > 0 {
            format!("{minutes}m{secs}s")
        } else {
            format!("{secs}s")
        }
    }
}

fn percentile(sorted: &[u64], p: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[idx]
}

fn avg_ms_for(values: Option<&Vec<u64>>) -> f64 {
    let Some(values) = values else {
        return 0.0;
    };
    if values.is_empty() {
        return 0.0;
    }
    values.iter().sum::<u64>() as f64 / values.len() as f64 / 1000.0
}

fn duration_from_nanos_saturating(nanos: u128) -> Duration {
    Duration::from_nanos(nanos.min(u64::MAX as u128) as u64)
}

impl TaskRuntime {
    fn is_active(&mut self, group_name: &str, elapsed: Duration) -> bool {
        let start = self.config.start_time.0;
        if elapsed < start {
            return false;
        }

        if !self.started {
            self.started = true;
            println!(
                "start task group={} task={} qps={} cpu_ms={} at {}ms",
                group_name,
                self.config.name,
                self.config.qps,
                self.config.cpu_ms,
                elapsed.as_millis()
            );
        }

        if !self.config.duration.0.is_zero() {
            let stop = start + self.config.duration.0;
            if elapsed >= stop {
                if !self.stopped {
                    self.stopped = true;
                    println!(
                        "stop task group={} task={} at {}ms",
                        group_name,
                        self.config.name,
                        elapsed.as_millis()
                    );
                }
                return false;
            }
        }

        true
    }
}

struct YieldTask {
    task: SQLTask,
    cpu_us: u64,
}

enum SchedulerMessage {
    NewTask(SQLTask),
    YieldTask(YieldTask),
    Stop,
}

struct SchedulerLoop {
    rpc_slice_us: u64,
    manager: Arc<CpuThrottleManager>,
    read_limiter: ReadLimiter,
    waiting: VecDeque<SQLTask>,
    in_flight: usize,
    stopping: bool,
    cpu_window: VecDeque<(Instant, u32, u64)>,
    max_cpu_time_us: f64,
    usage_window: Duration,
    next_retry_at: Instant,
    retry_interval: Duration,
    next_feedback_at: Instant,
    feedback_interval: Duration,
    completed_tx: Sender<CompletedSqlTask>,
    cpu_usage_tx: Sender<CpuUsageSample>,
    scheduler_rx: Receiver<SchedulerMessage>,
    worker_tx: Sender<RpcSlice>,
}

impl SchedulerLoop {
    fn new(
        cfg: &SimConfig,
        scheduler_rx: Receiver<SchedulerMessage>,
        worker_tx: Sender<RpcSlice>,
        completed_tx: Sender<CompletedSqlTask>,
        cpu_usage_tx: Sender<CpuUsageSample>,
    ) -> Self {
        let rc_cfg = cfg.rc.clone();
        let cpu_cfg = rc_cfg.to_cpu_throttle_config();
        let refill_interval_ms = cpu_cfg.refill_interval_ms;
        let global_cpu_us = (cfg.worker_threads as f64
            * rc_cfg.max_read_cpu_ratio
            * refill_interval_ms as f64
            * 1000.0) as u64;
        let keyspace_count: usize = cfg.keyspace_groups.iter().map(|group| group.count).sum();
        let per_keyspace_quota_us = (global_cpu_us / keyspace_count as u64).max(1);
        let mut keyspace_cpu_us = HashMap::new();
        let mut next_keyspace_id = 1u32;
        for group in &cfg.keyspace_groups {
            for keyspace_id in next_keyspace_id..next_keyspace_id + group.count as u32 {
                keyspace_cpu_us.insert(keyspace_id, per_keyspace_quota_us);
            }
            next_keyspace_id += group.count as u32;
        }

        let manager = Arc::new(CpuThrottleManager::new(
            cpu_cfg,
            global_cpu_us,
            keyspace_cpu_us,
        ));
        let usage_window = rc_cfg.window_size.0;
        let max_cpu_time_us =
            cfg.worker_threads as f64 * rc_cfg.max_read_cpu_ratio * usage_window.as_micros() as f64;
        let retry_interval = Duration::from_millis(refill_interval_ms.max(1));
        let feedback_interval = rc_cfg.stats_interval.0;
        let now = Instant::now();
        let read_limiter = ReadLimiter::new(rc_cfg);
        read_limiter.set_cpu_throttle_manager(manager.clone());

        Self {
            rpc_slice_us: cfg.rpc_slice_us,
            manager,
            read_limiter,
            waiting: VecDeque::with_capacity(1024),
            in_flight: 0,
            stopping: false,
            cpu_window: VecDeque::with_capacity(1024),
            max_cpu_time_us,
            usage_window,
            next_retry_at: now + retry_interval,
            retry_interval,
            next_feedback_at: now + feedback_interval,
            feedback_interval,
            completed_tx,
            cpu_usage_tx,
            scheduler_rx,
            worker_tx,
        }
    }

    fn loop_once(&mut self) -> bool {
        let timeout = self.next_tick_timeout(Instant::now());
        match self.scheduler_rx.recv_timeout(timeout) {
            Ok(SchedulerMessage::NewTask(task)) => {
                if self.stopping {
                    return self.in_flight > 0;
                }
                self.try_schedule(task, self.rpc_slice_us)
            }
            Ok(SchedulerMessage::YieldTask(YieldTask { task, cpu_us })) => {
                self.in_flight = self.in_flight.saturating_sub(1);
                self.record_cpu_usage(&task, cpu_us);
                if task.remaining_cpu_us == 0 {
                    let _ = self.completed_tx.send(CompletedSqlTask {
                        group_index: task.group_index,
                        task_index: task.task_index,
                        group_name: task.group_name,
                        task_name: task.task_name,
                        latency: task
                            .arrival
                            .map(|arrival| arrival.elapsed())
                            .unwrap_or_default(),
                        throttle_wait: task.throttle_wait,
                        schedule_wait: task.schedule_wait,
                    });
                } else if !self.stopping {
                    self.try_schedule(task, self.rpc_slice_us)
                }
            }
            Ok(SchedulerMessage::Stop) => {
                self.stopping = true;
                self.waiting.clear();
            }
            Err(RecvTimeoutError::Disconnected) => return false,
            Err(RecvTimeoutError::Timeout) => {}
        }
        self.run_periodic_tasks(Instant::now());
        if self.stopping && self.in_flight == 0 {
            return false;
        }
        true
    }

    fn run_loop(mut self) {
        loop {
            if !self.loop_once() {
                break;
            }
        }
    }

    fn try_schedule(&mut self, mut task: SQLTask, cpu_us: u64) {
        if task.remaining_cpu_us == 0 {
            return;
        }
        let cpu_us = cpu_us.min(task.remaining_cpu_us);

        if Instant::now() > task.deadline {
            return;
        }

        match self
            .read_limiter
            .try_allocate_cpu(task.keyspace_id, cpu_us, task.deadline)
        {
            Ok(handle) => {
                if let Some(wait_started_at) = task.throttle_wait_started_at.take() {
                    task.throttle_wait += wait_started_at.elapsed();
                    task.non_throttle_wait_started_at = Some(Instant::now());
                }
                self.in_flight += 1;
                self.worker_tx
                    .send(RpcSlice {
                        task,
                        cpu_us,
                        handle,
                    })
                    .unwrap();
            }
            Err(_) => {
                let now = Instant::now();
                if let Some(wait_started_at) = task.non_throttle_wait_started_at.take() {
                    task.schedule_wait += now.saturating_duration_since(wait_started_at);
                }
                task.throttle_wait_started_at.get_or_insert(now);
                self.waiting.push_back(task);
            }
        }
    }

    fn retry_waiting_tasks(&mut self) {
        let mut retry_count = self.waiting.len();
        while retry_count > 0 {
            retry_count -= 1;
            let Some(task) = self.waiting.pop_front() else {
                break;
            };
            self.try_schedule(task, self.rpc_slice_us);
        }
    }

    fn run_periodic_tasks(&mut self, now: Instant) {
        if now >= self.next_retry_at {
            self.retry_waiting_tasks();
            self.next_retry_at = now + self.retry_interval;
        }
        if now >= self.next_feedback_at {
            self.update_cpu_feedback(now);
            self.next_feedback_at = now + self.feedback_interval;
        }
    }

    fn next_tick_timeout(&self, now: Instant) -> Duration {
        self.next_retry_at
            .min(self.next_feedback_at)
            .saturating_duration_since(now)
    }

    fn record_cpu_usage(&mut self, task: &SQLTask, cpu_us: u64) {
        self.cpu_window
            .push_back((Instant::now(), task.keyspace_id, cpu_us));
        let _ = self.cpu_usage_tx.send(CpuUsageSample {
            group_name: task.group_name.clone(),
            task_name: task.task_name.clone(),
            cpu_us,
        });
    }

    fn update_cpu_feedback(&mut self, now: Instant) {
        while self.cpu_window.front().is_some_and(|(instant, ..)| {
            now.saturating_duration_since(*instant) > self.usage_window
        }) {
            self.cpu_window.pop_front();
        }

        let mut global_cpu_us = 0u64;
        let mut keyspace_cpu_us = HashMap::new();
        for (_, keyspace_id, cpu_us) in &self.cpu_window {
            global_cpu_us = global_cpu_us.saturating_add(*cpu_us);
            *keyspace_cpu_us.entry(*keyspace_id).or_insert(0u64) += *cpu_us;
        }
        let global_ratio = global_cpu_us as f64 / self.max_cpu_time_us;
        let keyspace_ratios = keyspace_cpu_us
            .into_iter()
            .map(|(keyspace_id, cpu_us)| (keyspace_id, cpu_us as f64 / self.max_cpu_time_us))
            .collect();
        self.manager.update_usage(global_ratio, keyspace_ratios);
        self.manager.adjust_refill_rates();
    }

    fn spawn(self) -> JoinHandle<()> {
        thread::spawn(move || self.run_loop())
    }
}

struct CPUWorker;

impl CPUWorker {
    fn burn_cpu(cpu_us: u64) {
        if cpu_us == 0 {
            return;
        }

        let start = ThreadTime::now();
        let target = Duration::from_micros(cpu_us);
        let mut value = cpu_us ^ 0x9e37_79b9_7f4a_7c15;

        while start.elapsed() < target {
            for _ in 0..256 {
                value = value
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .rotate_left(17)
                    ^ 0xa076_1d64_78bd_642f;
                black_box(value);
            }
        }

        black_box(value);
    }

    fn spawn(
        threads: usize,
        rx: Receiver<RpcSlice>,
        tx: Sender<SchedulerMessage>,
    ) -> Vec<JoinHandle<()>> {
        (0..threads)
            .map(|_| {
                let rx = rx.clone();
                let tx = tx.clone();
                thread::spawn(move || {
                    loop {
                        let RpcSlice {
                            mut task,
                            mut cpu_us,
                            handle,
                        } = match rx.recv_timeout(Duration::from_millis(100)) {
                            Ok(slice) => slice,
                            Err(RecvTimeoutError::Timeout) => continue,
                            Err(RecvTimeoutError::Disconnected) => return,
                        };
                        if let Some(wait_started_at) = task.non_throttle_wait_started_at.take() {
                            task.schedule_wait += wait_started_at.elapsed();
                        }
                        let start = ThreadTime::now();
                        Self::burn_cpu(cpu_us);
                        cpu_us = start.elapsed().as_micros() as u64;
                        handle.record_actual_usage(cpu_us);

                        if task.remaining_cpu_us > cpu_us {
                            task.remaining_cpu_us -= cpu_us;
                            task.non_throttle_wait_started_at = Some(Instant::now());
                        } else {
                            task.remaining_cpu_us = 0;
                        }

                        if cpu_us > handle.allocated() {
                            let _ = handle.allocate_more(cpu_us - handle.allocated());
                        }
                        drop(handle);
                        if tx
                            .send(SchedulerMessage::YieldTask(YieldTask { task, cpu_us }))
                            .is_err()
                        {
                            return;
                        }
                    }
                })
            })
            .collect()
    }
}

struct SQLProcessPool {
    scheduler_tx: Sender<SchedulerMessage>,
    completed_rx: Receiver<CompletedSqlTask>,
    cpu_usage_rx: Receiver<CpuUsageSample>,
    scheduler_handle: Option<JoinHandle<()>>,
    worker_handles: Vec<JoinHandle<()>>,
    stats: stats::Stats,
}

impl SQLProcessPool {
    pub fn new(cfg: &SimConfig) -> Self {
        let (worker_tx, worker_rx) = crossbeam::channel::unbounded();
        let (scheduler_tx, scheduler_rx) = crossbeam::channel::unbounded();
        let (completed_tx, completed_rx) = crossbeam::channel::unbounded();
        let (cpu_usage_tx, cpu_usage_rx) = crossbeam::channel::unbounded();
        let worker_handles = CPUWorker::spawn(cfg.worker_threads, worker_rx, scheduler_tx.clone());
        let scheduler_loop =
            SchedulerLoop::new(&cfg, scheduler_rx, worker_tx, completed_tx, cpu_usage_tx);
        let scheduler_handle = scheduler_loop.spawn();
        Self {
            scheduler_tx,
            completed_rx,
            cpu_usage_rx,
            scheduler_handle: Some(scheduler_handle),
            worker_handles,
            stats: stats::Stats::new(cfg.stats_print_interval.0, cfg.worker_threads),
        }
    }

    pub fn schedule(&mut self, tasks: Vec<SQLTask>, duration: Duration) {
        if tasks.is_empty() {
            return;
        }

        let step_nanos = duration.as_nanos() / tasks.len() as u128;
        let step = duration_from_nanos_saturating(step_nanos);
        let last_index = tasks.len().saturating_sub(1);
        for (index, mut task) in tasks.into_iter().enumerate() {
            let now = Instant::now();
            task.arrival = Some(now);
            task.non_throttle_wait_started_at = Some(now);
            self.scheduler_tx
                .send(SchedulerMessage::NewTask(task))
                .unwrap();
            if index != last_index && !step.is_zero() {
                thread::sleep(step);
            }
        }
    }

    pub fn drain_completed(&mut self) -> Vec<CompletedSqlTask> {
        for sample in self.cpu_usage_rx.try_iter() {
            self.stats.record_cpu_usage(sample);
        }
        let completed: Vec<_> = self.completed_rx.try_iter().collect();
        for task in &completed {
            self.stats.record_completed(
                &task.group_name,
                &task.task_name,
                task.latency,
                task.throttle_wait,
                task.schedule_wait,
            );
        }
        self.stats.maybe_print(Instant::now());
        completed
    }

    pub fn finish(mut self, report_path: &str) {
        let _ = self.scheduler_tx.send(SchedulerMessage::Stop);
        let _ = self.scheduler_handle.take().unwrap().join();
        let _ = self.drain_completed();
        for handle in self.worker_handles.drain(..) {
            let _ = handle.join();
        }
        self.stats.flush(Instant::now());
        self.stats.write_html_report(report_path);
    }
}

fn load_config() -> SimConfig {
    let path = env::args_os()
        .nth(1)
        .map(PathBuf::from)
        .unwrap_or_else(default_config_path);
    let content = fs::read_to_string(&path)
        .unwrap_or_else(|err| panic!("failed to read config file {}: {err}", path.display()));
    let file_config: FileConfig = toml::from_str(&content)
        .unwrap_or_else(|err| panic!("failed to parse config file {}: {err}", path.display()));
    file_config.into()
}

fn default_config_path() -> PathBuf {
    let example_config_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("examples")
        .join("config.toml");
    if example_config_path.exists() {
        return example_config_path;
    }

    PathBuf::from("config.toml")
}

fn main() {
    let cfg = load_config();
    let mut generator = SqlTaskGenerator::new(&cfg);
    let mut pool = SQLProcessPool::new(&cfg);

    let start = Instant::now();
    let end = start + cfg.duration.0;
    while Instant::now() < end {
        let loop_start = Instant::now();
        for completed in pool.drain_completed() {
            generator.record_completed(completed);
        }
        let tasks = generator.generate(Instant::now());
        if !tasks.is_empty() {
            pool.schedule(tasks, GENERATOR_TICK_INTERVAL);
        }
        let elapsed = loop_start.elapsed();
        if elapsed < GENERATOR_TICK_INTERVAL {
            thread::sleep(GENERATOR_TICK_INTERVAL - elapsed);
        }
    }
    pool.finish(&cfg.report_path);
}
