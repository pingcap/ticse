// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

mod util;

use std::time::Duration;

use criterion::Criterion;

use crate::util::{
    bench_batch_case, bench_single_key_case, bench_single_key_strategy, build_batch_cases,
    build_single_key_cases, build_strategy_cases, MODES,
};

fn main() {
    let single_key_cases = build_single_key_cases();
    let batch_cases = build_batch_cases();
    let strategy_cases = build_strategy_cases();

    for case in &single_key_cases {
        println!(
            "extra_cf_pruning benchmark case {}: {}",
            case.name, case.preflight
        );
    }
    for case in &batch_cases {
        println!(
            "extra_cf_pruning benchmark case {}: {}",
            case.name, case.preflight
        );
    }
    for case in &strategy_cases {
        println!(
            "extra_cf_strategy benchmark case {}: {}",
            case.name, case.preflight
        );
    }

    let mut criterion = Criterion::default()
        .measurement_time(Duration::from_secs(5))
        .sample_size(20)
        .configure_from_args();
    bench_single_key_cases(&mut criterion, &single_key_cases);
    bench_batch_cases(&mut criterion, &batch_cases);
    bench_strategy_cases(&mut criterion, &strategy_cases);
    criterion.final_summary();
}

fn bench_single_key_cases(c: &mut Criterion, cases: &[util::SingleKeyBenchCase]) {
    let mut group = c.benchmark_group("extra_cf_conflict_single_key");
    for case in cases {
        for mode in MODES {
            group.bench_function(format!("{}/mode:{}", case.name, mode.label), |b| {
                bench_single_key_case(b, case, mode)
            });
        }
    }
    group.finish();
}

fn bench_batch_cases(c: &mut Criterion, cases: &[util::BatchBenchCase]) {
    let mut group = c.benchmark_group("extra_cf_conflict_sorted_batch");
    for case in cases {
        for mode in MODES {
            group.bench_function(format!("{}/mode:{}", case.name, mode.label), |b| {
                bench_batch_case(b, case, mode)
            });
        }
    }
    group.finish();
}

fn bench_strategy_cases(c: &mut Criterion, cases: &[util::SingleKeyBenchCase]) {
    let mut group = c.benchmark_group("extra_cf_conflict_strategy");
    for case in cases {
        for mode in MODES {
            group.bench_function(format!("{}/mode:{}", case.name, mode.label), |b| {
                bench_single_key_strategy(b, case, mode)
            });
        }
    }
    group.finish();
}
