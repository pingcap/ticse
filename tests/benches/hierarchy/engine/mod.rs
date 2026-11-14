// Copyright 2018 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use criterion::{BatchSize, Bencher, Criterion, black_box};
use engine_traits::CF_DEFAULT;
use test_util::KvGenerator;
use tikv::storage::kv::{BTreeEngine, Engine, Snapshot};
use txn_types::{Key, Value};

use super::{BenchConfig, DEFAULT_ITERATIONS, DEFAULT_KV_GENERATOR_SEED, EngineFactory};

fn bench_engine_put<F: EngineFactory<BTreeEngine>>(
    bencher: &mut Bencher<'_>,
    config: &BenchConfig<F>,
) {
    let engine = config.engine_factory.build();
    bencher.iter_batched(
        || {
            KvGenerator::with_seed(
                config.key_length,
                config.value_length,
                DEFAULT_KV_GENERATOR_SEED,
            )
            .generate(DEFAULT_ITERATIONS)
            .iter()
            .map(|(key, value)| (Key::from_raw(key), value.clone()))
            .collect::<Vec<(Key, Value)>>()
        },
        |test_kvs| {
            for (key, value) in test_kvs {
                engine.put_unversioned(CF_DEFAULT, black_box(key), black_box(value));
            }
        },
        BatchSize::SmallInput,
    );
}

fn bench_engine_snapshot<F: EngineFactory<BTreeEngine>>(
    bencher: &mut Bencher<'_>,
    config: &BenchConfig<F>,
) {
    let mut engine = config.engine_factory.build();
    bencher.iter(|| {
        black_box(&mut engine)
            .snapshot(black_box(Default::default()))
            .unwrap()
    });
}

// exclude snapshot
fn bench_engine_get<F: EngineFactory<BTreeEngine>>(
    bencher: &mut Bencher<'_>,
    config: &BenchConfig<F>,
) {
    let mut engine = config.engine_factory.build();
    let test_kvs: Vec<Key> = KvGenerator::with_seed(
        config.key_length,
        config.value_length,
        DEFAULT_KV_GENERATOR_SEED,
    )
    .generate(DEFAULT_ITERATIONS)
    .iter()
    .map(|(key, _)| Key::from_raw(key))
    .collect();

    bencher.iter_batched(
        || {
            let snap = engine.snapshot(Default::default()).unwrap();
            (snap, &test_kvs)
        },
        |(snap, test_kvs)| {
            for key in test_kvs {
                black_box(snap.get(key).unwrap());
            }
        },
        BatchSize::SmallInput,
    );
}

pub fn bench_engine<F: EngineFactory<BTreeEngine>>(c: &mut Criterion, configs: &[BenchConfig<F>]) {
    let mut group = c.benchmark_group("engine");
    for config in configs {
        group.bench_with_input(
            format!("get(exclude snapshot)/{:?}", config),
            config,
            bench_engine_get,
        );
        // Fixture insertion bypasses Engine write dispatch; keep a separate
        // series from the old generic put benchmark.
        group.bench_with_input(
            format!("fixture_put/{:?}", config),
            config,
            bench_engine_put,
        );
        group.bench_with_input(
            format!("snapshot/{:?}", config),
            config,
            bench_engine_snapshot,
        );
    }
    group.finish();
}
