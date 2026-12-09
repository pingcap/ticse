// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2026 PingCAP, Inc.

//! CPU-load scenarios that compare the unified read pool's keyspace fairness
//! modes as the number of keyspaces grows.
//!
//! Each scenario runs one heavy keyspace that keeps every worker busy with
//! CPU-bound tasks, plus an open-loop stream of short tasks spread over many
//! light keyspaces. Every light keyspace sends a request before measurement
//! starts, as on a node that serves many tenants. The scenarios measure:
//!
//! * pool efficiency: CPU work completed per worker-second, which drops when
//!   scheduling itself becomes expensive;
//! * light-task latency from spawn to completion, which shows whether the heavy
//!   keyspace delays everyone else;
//! * heavy-keyspace throughput, which shows that fairness stays
//!   work-conserving.
//!
//! They measure wall-clock behavior and take about a minute, so they are
//! ignored by default. Run them with:
//!
//! ```text
//! cargo test -p tikv --lib read_pool::keyspace_fairness_load_tests -- --ignored --nocapture
//! ```

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use futures::executor::block_on;
use kvproto::kvrpcpb::CommandPri;
use raftstore::store::{ReadStats, WriteStats};

use super::{
    KeyspaceQueuePolicy, ReadPool, ReadPoolHandle, build_keyspace_fair_read_pool,
    build_yatp_read_pool,
};
use crate::{
    config::{FairnessConfig, UnifiedReadPoolConfig},
    storage::{TestEngineBuilder, kv::FlowStatsReporter},
};

const WORKERS: usize = 4;
const MAX_ACTIVE_KEYSPACES: usize = 16;
const HEAVY_KEYSPACE_ID: u32 = 0x00FF_FFFF;
/// Concurrent closed-loop clients of the heavy keyspace, enough to keep a
/// deep queue behind every worker.
const HEAVY_CLIENTS: usize = 64;
const HEAVY_TASK_CPU: Duration = Duration::from_millis(2);
const LIGHT_TASK_CPU: Duration = Duration::from_micros(100);
const LIGHT_TASKS_PER_SEC: u32 = 1_000;
/// CPU burned between two cooperative checkpoints.
const BURN_CHUNK: Duration = Duration::from_micros(50);
/// Covers the active set's first classification tick.
const WARMUP: Duration = Duration::from_secs(2);
const MEASURE: Duration = Duration::from_secs(4);

#[derive(Clone)]
struct DummyReporter;

impl FlowStatsReporter for DummyReporter {
    fn report_read_stats(&self, _read_stats: ReadStats) {}
    fn report_write_stats(&self, _write_stats: WriteStats) {}
}

#[derive(Clone, Copy, PartialEq)]
enum Scheduler {
    /// The YATP multilevel pool without keyspace fairness.
    NoFairness,
    /// Keyspace fairness with one group per keyspace.
    PerKeyspaceGroups,
    /// Keyspace fairness with a bounded active set and shared lanes.
    ActiveSet,
}

struct Scenario {
    name: &'static str,
    scheduler: Scheduler,
    light_keyspaces: u32,
}

struct LatencySummary {
    count: usize,
    p50: Duration,
    p99: Duration,
    p999: Duration,
}

impl LatencySummary {
    fn new(mut latencies: Vec<Duration>) -> Self {
        assert!(!latencies.is_empty(), "no light task finished");
        latencies.sort_unstable();
        let percentile =
            |q: f64| latencies[((latencies.len() as f64 * q) as usize).min(latencies.len() - 1)];
        Self {
            count: latencies.len(),
            p50: percentile(0.50),
            p99: percentile(0.99),
            p999: percentile(0.999),
        }
    }
}

struct Report {
    name: &'static str,
    light_keyspaces: u32,
    groups: Option<usize>,
    active_keyspaces: Option<i64>,
    /// CPU work completed per worker-second in the measurement window.
    efficiency: f64,
    heavy_tasks_per_sec: f64,
    light: LatencySummary,
}

fn build_pool(scheduler: Scheduler) -> ReadPool {
    let mut config = UnifiedReadPoolConfig {
        min_thread_count: WORKERS,
        max_thread_count: WORKERS,
        ..Default::default()
    };
    if scheduler != Scheduler::NoFairness {
        config.keyspace_fairness = FairnessConfig {
            enabled: true,
            max_active_keyspaces: if scheduler == Scheduler::ActiveSet {
                MAX_ACTIVE_KEYSPACES
            } else {
                0
            },
            ..Default::default()
        };
    }
    let engine = TestEngineBuilder::new().build().unwrap();
    build_yatp_read_pool(&config, DummyReporter, engine, None)
}

/// Burns `cpu` of busy-loop time, reaching a cooperative checkpoint after
/// every chunk. Time spent queued after a yield does not count.
async fn burn_cpu(cpu: Duration) {
    let mut burned = Duration::ZERO;
    while burned < cpu {
        let chunk_start = Instant::now();
        while chunk_start.elapsed() < BURN_CHUNK {
            std::hint::spin_loop();
        }
        burned += chunk_start.elapsed();
        tikv_util::cooperative_checkpoint().await;
    }
}

fn light_keyspace_id(index: u32) -> u32 {
    index + 1
}

/// Sends one trivial request from every light keyspace and waits for all of
/// them, so that the pool has seen every keyspace recently.
fn touch_light_keyspaces(handle: &ReadPoolHandle, light_keyspaces: u32) {
    let (tx, rx) = mpsc::channel();
    for index in 0..light_keyspaces {
        let tx = tx.clone();
        handle
            .spawn(
                async move {
                    let _ = tx.send(());
                },
                CommandPri::Normal,
                light_keyspace_id(index),
                u64::from(index),
            )
            .unwrap();
    }
    for _ in 0..light_keyspaces {
        rx.recv_timeout(Duration::from_secs(120)).unwrap();
    }
}

fn active_keyspace_count(pool_name: &str) -> Option<i64> {
    prometheus::gather()
        .iter()
        .find(|family| family.get_name() == "tikv_yatp_pool_fair_queue_active_keyspace_count")?
        .get_metric()
        .iter()
        .find(|metric| {
            metric
                .get_label()
                .iter()
                .any(|label| label.get_name() == "name" && label.get_value() == pool_name)
        })
        .map(|metric| metric.get_gauge().get_value() as i64)
}

fn run_scenario(scenario: &Scenario) -> Report {
    let pool = build_pool(scenario.scheduler);
    // The release branch's builder assigns a unique name to each test pool.
    let pool_name = match &pool {
        ReadPool::Yatp { running_tasks, .. } => prometheus::core::Metric::metric(running_tasks)
            .get_label()
            .iter()
            .find(|label| label.get_name() == "name")
            .unwrap()
            .get_value()
            .to_owned(),
        _ => unreachable!(),
    };
    let handle = pool.handle();
    touch_light_keyspaces(&handle, scenario.light_keyspaces);

    let start = Instant::now();
    let measure_start = start + WARMUP;
    let measure_end = measure_start + MEASURE;
    let in_window = move |at: Instant| at >= measure_start && at < measure_end;

    // The heavy keyspace keeps a deep queue of CPU-bound tasks.
    let heavy_done = Arc::new(AtomicU64::new(0));
    let heavy_clients: Vec<_> = (0..HEAVY_CLIENTS)
        .map(|client| {
            let handle = handle.clone();
            let heavy_done = heavy_done.clone();
            thread::spawn(move || {
                let mut task_id = (client as u64) << 32;
                while Instant::now() < measure_end {
                    task_id += 1;
                    block_on(handle.spawn_handle(
                        burn_cpu(HEAVY_TASK_CPU),
                        CommandPri::Normal,
                        HEAVY_KEYSPACE_ID,
                        task_id,
                    ))
                    .unwrap();
                    if in_window(Instant::now()) {
                        heavy_done.fetch_add(1, Ordering::Relaxed);
                    }
                }
            })
        })
        .collect();

    // Light keyspaces send short tasks at a fixed rate, round-robin.
    let light_results = Arc::new(Mutex::new(Vec::new()));
    let interval = Duration::from_secs(1) / LIGHT_TASKS_PER_SEC;
    let mut light_spawned = 0;
    for index in 0u32.. {
        let scheduled_at = start + interval * index;
        if scheduled_at >= measure_end {
            break;
        }
        if let Some(wait) = scheduled_at.checked_duration_since(Instant::now()) {
            thread::sleep(wait);
        }
        let light_results = light_results.clone();
        handle
            .spawn(
                async move {
                    burn_cpu(LIGHT_TASK_CPU).await;
                    let latency = scheduled_at.elapsed();
                    light_results.lock().unwrap().push((scheduled_at, latency));
                },
                CommandPri::Normal,
                light_keyspace_id(index % scenario.light_keyspaces),
                u64::from(index),
            )
            .unwrap();
        light_spawned += 1;
    }
    for client in heavy_clients {
        client.join().unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(30);
    while light_results.lock().unwrap().len() < light_spawned {
        assert!(Instant::now() < deadline, "light tasks did not finish");
        thread::sleep(Duration::from_millis(10));
    }

    let light_latencies: Vec<_> = light_results
        .lock()
        .unwrap()
        .iter()
        .filter(|(scheduled_at, _)| in_window(*scheduled_at))
        .map(|(_, latency)| *latency)
        .collect();
    let heavy_done = heavy_done.load(Ordering::Relaxed);
    let completed_cpu =
        HEAVY_TASK_CPU * heavy_done as u32 + LIGHT_TASK_CPU * light_latencies.len() as u32;
    let groups = match &pool {
        ReadPool::Yatp {
            keyspace_fair_queue: Some(queue),
            ..
        } => Some(queue.group_count()),
        _ => None,
    };
    Report {
        name: scenario.name,
        light_keyspaces: scenario.light_keyspaces,
        groups,
        active_keyspaces: active_keyspace_count(&pool_name),
        efficiency: completed_cpu.as_secs_f64() / (WORKERS as f64 * MEASURE.as_secs_f64()),
        heavy_tasks_per_sec: heavy_done as f64 / MEASURE.as_secs_f64(),
        light: LatencySummary::new(light_latencies),
    }
}

fn print_reports(reports: &[Report]) {
    println!(
        "{:<26} {:>9} {:>7} {:>7} {:>10} {:>9} {:>7} {:>10} {:>10} {:>10}",
        "scenario",
        "keyspaces",
        "groups",
        "active",
        "efficiency",
        "heavy/s",
        "light",
        "light p50",
        "light p99",
        "light p999",
    );
    let format_option = |value: Option<String>| value.unwrap_or_else(|| "-".to_owned());
    for report in reports {
        println!(
            "{:<26} {:>9} {:>7} {:>7} {:>10.3} {:>9.0} {:>7} {:>10.2?} {:>10.2?} {:>10.2?}",
            report.name,
            report.light_keyspaces,
            format_option(report.groups.map(|groups| groups.to_string())),
            format_option(report.active_keyspaces.map(|active| active.to_string())),
            report.efficiency,
            report.heavy_tasks_per_sec,
            report.light.count,
            report.light.p50,
            report.light.p99,
            report.light.p999,
        );
    }
}

#[test]
#[ignore = "Eight-worker CPU contention; run with --ignored --nocapture"]
fn test_cop_fairness_cpu_shares_with_many_scan_digests() {
    use std::sync::atomic::AtomicBool;

    use cpu_time::ThreadTime;
    use tikv_util::{
        config::ReadableDuration,
        yatp_pool::cop_fairness::{CopFairnessConfig, CopFairnessMode},
    };

    for (label, policy) in [
        ("local", KeyspaceQueuePolicy::Multilevel),
        ("worker", KeyspaceQueuePolicy::Fifo),
    ] {
        for digests in [10usize, 100] {
            let cfg = UnifiedReadPoolConfig {
                min_thread_count: 8,
                max_thread_count: 8,
                keyspace_fairness: FairnessConfig {
                    enabled: true,
                    cop: CopFairnessConfig {
                        mode: CopFairnessMode::Enforce,
                        cpu_threshold: ReadableDuration::secs(3600),
                        normal_wait_target: ReadableDuration::secs(3600),
                        max_waiting: 2048,
                        ..Default::default()
                    },
                    ..Default::default()
                },
                ..Default::default()
            };
            let pool =
                build_keyspace_fair_read_pool(&format!("scan-{label}-{digests}"), &cfg, policy);
            let handle = pool.handle();
            let controller = handle.cop_fairness().unwrap();
            let admit = |digest| {
                controller
                    .admit(1, digest, None, 0, handle.local_cop_limits(1 << 30))
                    .unwrap()
            };
            for _ in 0..3 {
                admit(Some([200; 32])).complete();
            }
            for d in 0..digests {
                admit(Some([d as u8; 32])).observe_scan(0, 40_000);
            }
            let stop = Arc::new(AtomicBool::new(false));
            let cpu = Arc::new([AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0)]);
            let (done, drained) = mpsc::channel();
            // Hold aggregate load constant while changing the number of heavy templates.
            for id in 0..132 {
                let (class, fingerprint) = match id {
                    0..16 => (0, Some([200; 32])),
                    16..32 => (1, None),
                    _ => (2, Some([((id - 32) % digests) as u8; 32])),
                };
                let ticket = admit(fingerprint);
                let options = super::ReadPoolTaskOptions::default().with_cop_request(Some(ticket));
                let stop = stop.clone();
                let cpu = cpu.clone();
                let done = done.clone();
                handle
                    .spawn_with_options(
                        async move {
                            while !stop.load(Ordering::Relaxed) {
                                let us = {
                                    let start = ThreadTime::now();
                                    while start.elapsed() < Duration::from_micros(400) {
                                        std::hint::spin_loop();
                                    }
                                    start.elapsed().as_micros() as u64
                                };
                                cpu[class].fetch_add(us, Ordering::Relaxed);
                                yatp::task::future::reschedule().await;
                            }
                            done.send(()).unwrap();
                        },
                        CommandPri::Normal,
                        1,
                        id as u64,
                        options,
                    )
                    .unwrap();
            }
            drop(done);
            let snapshot = || std::array::from_fn::<_, 3, _>(|i| cpu[i].load(Ordering::Relaxed));
            thread::sleep(Duration::from_millis(400));
            let before = snapshot();
            thread::sleep(Duration::from_secs(2));
            let after = snapshot();
            stop.store(true, Ordering::Relaxed);
            for _ in 0..132 {
                drained.recv_timeout(Duration::from_secs(15)).unwrap();
            }
            let delta = std::array::from_fn::<_, 3, _>(|i| after[i] - before[i]);
            let total = delta.iter().sum::<u64>() as f64;
            let fractions = delta.map(|t| t as f64 / total);
            println!("{label} {digests} digests, normal/probe/heavy CPU: {fractions:.3?}");
            for (actual, expected) in fractions.iter().zip([0.225, 0.125, 0.65]) {
                assert!((actual - expected).abs() < 0.07);
            }
        }
    }
}

#[test]
#[ignore = "CPU load scenarios; run manually with --ignored --nocapture"]
fn test_active_set_keeps_fairness_and_throughput_with_many_keyspaces() {
    let scenarios = [
        Scenario {
            name: "no-fairness",
            scheduler: Scheduler::NoFairness,
            light_keyspaces: 16,
        },
        Scenario {
            name: "per-keyspace-groups-16",
            scheduler: Scheduler::PerKeyspaceGroups,
            light_keyspaces: 16,
        },
        Scenario {
            name: "per-keyspace-groups-10k",
            scheduler: Scheduler::PerKeyspaceGroups,
            light_keyspaces: 10_000,
        },
        Scenario {
            name: "active-set-16",
            scheduler: Scheduler::ActiveSet,
            light_keyspaces: 16,
        },
        Scenario {
            name: "active-set-10k",
            scheduler: Scheduler::ActiveSet,
            light_keyspaces: 10_000,
        },
        Scenario {
            name: "active-set-100k",
            scheduler: Scheduler::ActiveSet,
            light_keyspaces: 100_000,
        },
    ];
    let reports: Vec<_> = scenarios.iter().map(run_scenario).collect();
    print_reports(&reports);

    let report = |name: &str| reports.iter().find(|report| report.name == name).unwrap();
    let no_fairness = report("no-fairness");
    let small_scale_baselines = [report("per-keyspace-groups-16"), report("active-set-16")];
    for many in [report("active-set-10k"), report("active-set-100k")] {
        // The group count stays bounded and the heavy keyspace is isolated in
        // its own group.
        let max_groups = MAX_ACTIVE_KEYSPACES + MAX_ACTIVE_KEYSPACES / 2;
        assert!(many.groups.unwrap() <= max_groups, "{}", many.name);
        assert!(many.active_keyspaces.unwrap() >= 1, "{}", many.name);

        // Many keyspaces do not regress throughput or tail latency compared
        // with fair scheduling of a few keyspaces.
        for baseline in small_scale_baselines {
            assert!(
                many.efficiency >= baseline.efficiency * 0.9,
                "{} efficiency {:.3} regressed from {} {:.3}",
                many.name,
                many.efficiency,
                baseline.name,
                baseline.efficiency,
            );
            assert!(
                many.light.p99 <= baseline.light.p99 * 2 + Duration::from_millis(2),
                "{} light p99 {:?} regressed from {} {:?}",
                many.name,
                many.light.p99,
                baseline.name,
                baseline.light.p99,
            );
        }

        // Fair scheduling keeps the heavy keyspace from delaying light ones,
        // while the heavy keyspace still uses the capacity they leave idle.
        assert!(
            many.light.p99 * 3 <= no_fairness.light.p99,
            "{} light p99 {:?} is not much lower than without fairness {:?}",
            many.name,
            many.light.p99,
            no_fairness.light.p99,
        );
        assert!(
            many.heavy_tasks_per_sec >= no_fairness.heavy_tasks_per_sec * 0.8,
            "{} heavy throughput {:.0}/s dropped from {:.0}/s without fairness",
            many.name,
            many.heavy_tasks_per_sec,
            no_fairness.heavy_tasks_per_sec,
        );
    }
}
