// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

mod util;

use std::time::Duration;

use criterion::Criterion;
use test_cloud_server::alloc_node_id;

use crate::util::{BenchmarkFixture, Case, SectionMeasurement, Workload};

const DATA_COUNT: usize = 1 << 16;
const DEFERRED_CALLBACK_METRIC: &str = "tikv_rfstore_apply_cdc_deferred_callback_duration_seconds";

fn main() {
    test_util::init_log_for_test();

    let smoke = smoke_mode();
    let data_count = if smoke { 64 } else { DATA_COUNT };
    let mut criterion = Criterion::default()
        .warm_up_time(if smoke {
            Duration::from_millis(100)
        } else {
            Duration::from_secs(3)
        })
        .measurement_time(if smoke {
            Duration::from_millis(250)
        } else {
            Duration::from_secs(10)
        })
        .configure_from_args();

    for case in Case::ALL {
        for workload in Workload::ALL {
            let mut fixture = BenchmarkFixture::new(alloc_node_id(), case, data_count);
            benchmark_case(&mut criterion, &mut fixture, case, workload);
        }
    }
    criterion.final_summary();
}

fn smoke_mode() -> bool {
    std::env::var_os("CDC_FENCE_BENCH_SMOKE").is_some()
        || std::env::args().any(|arg| arg == "--test")
}

fn benchmark_case(
    criterion: &mut Criterion,
    fixture: &mut BenchmarkFixture,
    case: Case,
    workload: Workload,
) {
    let name = format!("{}_{}", case.name(), workload.name());
    print_deferred_callback_metric_snapshot(&name, "before");
    let mut measurements = Vec::new();
    let mut group = criterion.benchmark_group("cdc_apply_fence");
    group.throughput(criterion::Throughput::Elements(1));
    group.bench_function(name.clone(), |bencher| {
        bencher.iter_custom(|iterations| {
            let measurement = fixture.run_section(workload, iterations);
            let elapsed = measurement.elapsed;
            measurements.push(measurement);
            elapsed
        });
    });
    group.finish();

    print_report(&name, &measurements);
    print_deferred_callback_metric_snapshot(&name, "after");
}

fn print_deferred_callback_metric_snapshot(case: &str, phase: &str) {
    let metrics = tikv_util::metrics::dump(false);
    let mut found = false;
    for sample in metrics
        .lines()
        .filter(|line| line.starts_with(DEFERRED_CALLBACK_METRIC))
    {
        found = true;
        println!("cdc_apply_fence_metric case={case} phase={phase} sample={sample}");
    }
    if !found {
        println!("cdc_apply_fence_metric case={case} phase={phase} status=absent");
    }
}

fn print_report(name: &str, measurements: &[SectionMeasurement]) {
    let operation_count = measurements
        .iter()
        .map(|measurement| measurement.operations)
        .sum::<u64>();
    let elapsed = measurements
        .iter()
        .map(|measurement| measurement.elapsed)
        .sum::<Duration>();
    let mut prewrite_samples = measurements
        .iter()
        .flat_map(|measurement| measurement.prewrite_latencies.iter().copied())
        .collect::<Vec<_>>();
    let mut commit_samples = measurements
        .iter()
        .flat_map(|measurement| measurement.commit_latencies.iter().copied())
        .collect::<Vec<_>>();

    prewrite_samples.sort_unstable();
    commit_samples.sort_unstable();
    let throughput = operation_count as f64 / elapsed.as_secs_f64();
    println!(
        "cdc_apply_fence case={} \
         prewrite_response_p50_us={} prewrite_response_p95_us={} prewrite_response_p99_us={} \
         commit_response_p50_us={} commit_response_p95_us={} commit_response_p99_us={} \
         throughput_ops_per_sec={throughput:.2} throughput_unit=transactions \
         prewrite_samples={} commit_samples={}",
        name,
        percentile_us(&prewrite_samples, 50),
        percentile_us(&prewrite_samples, 95),
        percentile_us(&prewrite_samples, 99),
        percentile_us(&commit_samples, 50),
        percentile_us(&commit_samples, 95),
        percentile_us(&commit_samples, 99),
        prewrite_samples.len(),
        commit_samples.len(),
    );
}

fn percentile_us(samples: &[Duration], percentile: usize) -> String {
    if samples.is_empty() {
        return "na".to_owned();
    }
    format!(
        "{:.3}",
        nearest_rank(samples, percentile).as_secs_f64() * 1_000_000.0
    )
}

fn nearest_rank(samples: &[Duration], percentile: usize) -> Duration {
    assert!(
        !samples.is_empty(),
        "benchmark did not collect latency samples"
    );
    let rank = (samples.len() * percentile).div_ceil(100);
    samples[rank.saturating_sub(1)]
}
