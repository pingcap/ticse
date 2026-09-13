// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

mod util;

use std::time::Duration;

use criterion::Criterion;
use test_cloud_server::alloc_node_id;

use crate::util::{BenchmarkFixture, Case, SectionMeasurement};

const DATA_COUNT: usize = 1 << 16;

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

    for case in [
        Case::CdcDisabled,
        Case::CdcEnabledNoQualifying,
        Case::CdcEnabledPrewriteHeavy,
    ] {
        let mut fixture = BenchmarkFixture::new(alloc_node_id(), case, data_count);
        benchmark_case(&mut criterion, &mut fixture, case);
    }
    criterion.final_summary();
}

fn smoke_mode() -> bool {
    std::env::var_os("CDC_FENCE_BENCH_SMOKE").is_some()
        || std::env::args().any(|arg| arg == "--test")
}

fn benchmark_case(criterion: &mut Criterion, fixture: &mut BenchmarkFixture, case: Case) {
    let mut measurements = Vec::new();
    let mut group = criterion.benchmark_group("cdc_apply_fence");
    group.throughput(criterion::Throughput::Elements(1));
    group.bench_function(case.name(), |bencher| {
        bencher.iter_custom(|iterations| {
            let measurement = fixture.run_section(case, iterations);
            let elapsed = measurement.elapsed;
            measurements.push(measurement);
            elapsed
        });
    });
    group.finish();

    print_report(case, &measurements);
}

fn print_report(case: Case, measurements: &[SectionMeasurement]) {
    let operation_count = measurements
        .iter()
        .map(|measurement| measurement.operations)
        .sum::<u64>();
    let elapsed = measurements
        .iter()
        .map(|measurement| measurement.elapsed)
        .sum::<Duration>();
    let fence_cuts = measurements
        .iter()
        .map(|measurement| measurement.fence_cuts)
        .sum::<u64>();
    let mut latency_samples = measurements
        .iter()
        .flat_map(|measurement| measurement.latencies.iter().copied())
        .collect::<Vec<_>>();

    latency_samples.sort_unstable();
    let p50 = nearest_rank(&latency_samples, 50);
    let p95 = nearest_rank(&latency_samples, 95);
    let p99 = nearest_rank(&latency_samples, 99);
    let throughput = operation_count as f64 / elapsed.as_secs_f64();
    println!(
        "cdc_apply_fence case={} throughput_ops_per_sec={throughput:.2} p50_us={:.3} p95_us={:.3} p99_us={:.3} fence_cut_delta={} expected_fence_cuts~={}",
        case.name(),
        p50.as_secs_f64() * 1_000_000.0,
        p95.as_secs_f64() * 1_000_000.0,
        p99.as_secs_f64() * 1_000_000.0,
        fence_cuts,
        case.expected_fence_cuts(operation_count),
    );
}

fn nearest_rank(samples: &[Duration], percentile: usize) -> Duration {
    assert!(
        !samples.is_empty(),
        "benchmark did not collect latency samples"
    );
    let rank = (samples.len() * percentile).div_ceil(100);
    samples[rank.saturating_sub(1)]
}
