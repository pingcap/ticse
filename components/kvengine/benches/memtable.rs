// Copyright 2026 PingCAP, Inc.

#![feature(test)]

use std::time::Duration;

use criterion::{BatchSize, BenchmarkId, Criterion, Throughput, black_box};
use kvengine::{
    LOCK_CF, WRITE_CF,
    table::{
        BIT_DELETE, InnerKey,
        memtable::{CfTable, WriteBatch},
    },
};

const ENTRY_COUNT: usize = 20_000;
const MEMORY_PROFILE_ROUNDS: usize = 10;

#[derive(Clone, Copy)]
enum Backend {
    Arena,
    Crossbeam,
}

impl Backend {
    fn name(self) -> &'static str {
        match self {
            Self::Arena => "arena",
            Self::Crossbeam => "crossbeam",
        }
    }

    fn new_table(self) -> CfTable {
        CfTable::with_crossbeam_memtable_for_test(matches!(self, Self::Crossbeam))
    }
}

fn keys() -> Vec<[u8; 8]> {
    (0..ENTRY_COUNT as u64).map(u64::to_be_bytes).collect()
}

fn shuffled_keys() -> Vec<[u8; 8]> {
    let mut keys = keys();
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    for index in (1..keys.len()).rev() {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        keys.swap(index, state as usize % (index + 1));
    }
    keys
}

fn write_batch(keys: &[[u8; 8]], value_size: usize) -> WriteBatch {
    let value = vec![b'x'; value_size];
    let mut batch = WriteBatch::new();
    for key in keys {
        batch.put(InnerKey::from_inner_buf(key), 0, &[], 1, &value);
    }
    batch
}

fn repeated_version_batch(keys: &[[u8; 8]], value_size: usize) -> WriteBatch {
    const VERSIONS_PER_KEY: u64 = 10;

    let value = vec![b'x'; value_size];
    let mut batch = WriteBatch::new();
    for version in 1..=VERSIONS_PER_KEY {
        for key in &keys[..ENTRY_COUNT / VERSIONS_PER_KEY as usize] {
            batch.put(InnerKey::from_inner_buf(key), 0, &[], version, &value);
        }
    }
    batch
}

fn populated_table(backend: Backend, keys: &[[u8; 8]], value_size: usize) -> CfTable {
    let table = backend.new_table();
    let mut batch = write_batch(keys, value_size);
    table.get_cf(WRITE_CF).put_batch(&mut batch, None, WRITE_CF);
    table
}

fn allocator_stats() -> [usize; 3] {
    let stats = tikv_alloc::fetch_stats()
        .expect("failed to fetch allocator stats")
        .expect("jemalloc stats are unavailable");
    let read = |name| {
        stats
            .iter()
            .find_map(|(stat, value)| (*stat == name).then_some(*value))
            .unwrap()
    };
    [read("allocated"), read("active"), read("resident")]
}

fn print_memory_stats(label: &str, baseline: [usize; 3], accounted_memory: Option<u64>) {
    let current = allocator_stats();
    let delta_mib =
        |index| (current[index] as i128 - baseline[index] as i128) as f64 / (1024 * 1024) as f64;
    println!(
        "{label}: allocated={:.2}MiB active={:.2}MiB resident={:.2}MiB accounted_memory={}",
        delta_mib(0),
        delta_mib(1),
        delta_mib(2),
        accounted_memory.map_or_else(|| "n/a".to_owned(), |size| format!("{size}B")),
    );
}

fn memory_profile_batch(delete_start: Option<u64>, insert_start: Option<u64>) -> WriteBatch {
    let value = [b'x'; 256];
    let mut batch = WriteBatch::new();
    if let Some(start) = delete_start {
        for key in start..start + ENTRY_COUNT as u64 {
            batch.put(
                InnerKey::from_inner_buf(&key.to_be_bytes()),
                BIT_DELETE,
                &[],
                1,
                &[],
            );
        }
    }
    if let Some(start) = insert_start {
        for key in start..start + ENTRY_COUNT as u64 {
            batch.put(
                InnerKey::from_inner_buf(&key.to_be_bytes()),
                0,
                &[],
                1,
                &value,
            );
        }
    }
    batch
}

fn run_memory_profile(backend: Backend) {
    let table = backend.new_table();
    let baseline = allocator_stats();
    let accounted_memory = || table.memory_usage();

    let mut batch = memory_profile_batch(None, Some(0));
    table.get_cf(LOCK_CF).put_batch(&mut batch, None, LOCK_CF);
    drop(batch);
    print_memory_stats("populated", baseline, Some(accounted_memory()));

    for round in 0..MEMORY_PROFILE_ROUNDS {
        let old_start = round as u64 * ENTRY_COUNT as u64;
        let new_start = (round + 1) as u64 * ENTRY_COUNT as u64;
        let mut batch = memory_profile_batch(Some(old_start), Some(new_start));
        table.get_cf(LOCK_CF).put_batch(&mut batch, None, LOCK_CF);
        drop(batch);
        print_memory_stats(
            &format!("round-{}", round + 1),
            baseline,
            Some(accounted_memory()),
        );
    }

    let current_start = MEMORY_PROFILE_ROUNDS as u64 * ENTRY_COUNT as u64;
    let mut batch = memory_profile_batch(Some(current_start), None);
    table.get_cf(LOCK_CF).put_batch(&mut batch, None, LOCK_CF);
    drop(batch);
    print_memory_stats("drained", baseline, Some(accounted_memory()));
    drop(table);
    print_memory_stats("dropped", baseline, None);
}

fn main() {
    let memory_profile_backend = std::env::args().find_map(|argument| match argument.as_str() {
        "memory-profile-arena" => Some(Backend::Arena),
        "memory-profile-crossbeam" => Some(Backend::Crossbeam),
        _ => None,
    });
    if let Some(backend) = memory_profile_backend {
        run_memory_profile(backend);
        return;
    }

    let mut criterion = Criterion::default()
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(3))
        .sample_size(20)
        .configure_from_args();
    let ordered_keys = keys();
    let shuffled_keys = shuffled_keys();

    for value_size in [16, 256, 4096] {
        let mut group = criterion.benchmark_group(format!("memtable/write_batch/{value_size}"));
        group.throughput(Throughput::Elements(ENTRY_COUNT as u64));
        group.bench_function("build", |bencher| {
            bencher.iter_with_large_drop(|| write_batch(&ordered_keys, value_size));
        });
        group.finish();
    }

    for (order, keys) in [
        ("ordered", ordered_keys.as_slice()),
        ("shuffled", shuffled_keys.as_slice()),
    ] {
        for value_size in [16, 256, 4096] {
            let mut group =
                criterion.benchmark_group(format!("memtable/write/{order}/{value_size}"));
            group.throughput(Throughput::Elements(ENTRY_COUNT as u64));
            for backend in [Backend::Arena, Backend::Crossbeam] {
                group.bench_with_input(
                    BenchmarkId::from_parameter(backend.name()),
                    &backend,
                    |bencher, backend| {
                        bencher.iter_batched(
                            || (backend.new_table(), write_batch(keys, value_size)),
                            |(table, mut batch)| {
                                table.get_cf(WRITE_CF).put_batch(&mut batch, None, WRITE_CF);
                                (table, batch)
                            },
                            BatchSize::LargeInput,
                        );
                    },
                );
            }
            group.finish();
        }
    }

    let value_size = 256;
    let mut group = criterion.benchmark_group("memtable/write/repeated_versions/256");
    group.throughput(Throughput::Elements(ENTRY_COUNT as u64));
    for backend in [Backend::Arena, Backend::Crossbeam] {
        group.bench_with_input(
            BenchmarkId::from_parameter(backend.name()),
            &backend,
            |bencher, backend| {
                bencher.iter_batched(
                    || {
                        (
                            backend.new_table(),
                            repeated_version_batch(&ordered_keys, value_size),
                        )
                    },
                    |(table, mut batch)| {
                        table.get_cf(WRITE_CF).put_batch(&mut batch, None, WRITE_CF);
                        (table, batch)
                    },
                    BatchSize::LargeInput,
                );
            },
        );
    }
    group.finish();

    let mut group = criterion.benchmark_group("memtable/drop/256");
    group.throughput(Throughput::Elements(ENTRY_COUNT as u64));
    for backend in [Backend::Arena, Backend::Crossbeam] {
        group.bench_with_input(
            BenchmarkId::from_parameter(backend.name()),
            &backend,
            |bencher, backend| {
                bencher.iter_batched(
                    || populated_table(*backend, &ordered_keys, value_size),
                    drop,
                    BatchSize::LargeInput,
                );
            },
        );
    }
    group.finish();

    let mut group = criterion.benchmark_group("memtable/read");
    group.throughput(Throughput::Elements(ENTRY_COUNT as u64));
    for backend in [Backend::Arena, Backend::Crossbeam] {
        let table = populated_table(backend, &ordered_keys, value_size);

        group.bench_function(BenchmarkId::new("point_get", backend.name()), |bencher| {
            bencher.iter(|| {
                let mut value_owner = Vec::new();
                for key in &ordered_keys {
                    let value = table.get_cf(WRITE_CF).get(
                        InnerKey::from_inner_buf(key),
                        u64::MAX,
                        &mut value_owner,
                    );
                    black_box(value.get_value());
                    value_owner.clear();
                }
            });
        });

        group.bench_function(BenchmarkId::new("scan", backend.name()), |bencher| {
            bencher.iter(|| {
                let mut iterator = table.get_cf(WRITE_CF).new_iterator(false);
                iterator.rewind();
                while iterator.valid() {
                    black_box(iterator.key());
                    black_box(iterator.value());
                    iterator.next();
                }
            });
        });

        group.bench_function(
            BenchmarkId::new("scan_reverse", backend.name()),
            |bencher| {
                bencher.iter(|| {
                    let mut iterator = table.get_cf(WRITE_CF).new_iterator(true);
                    iterator.rewind();
                    while iterator.valid() {
                        black_box(iterator.key());
                        black_box(iterator.value());
                        iterator.next();
                    }
                });
            },
        );
    }
    group.finish();

    criterion.final_summary();
}
