// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use bytes::Bytes;
use criterion::{BatchSize, BenchmarkId, Criterion, Throughput, black_box};
use kvengine::table::sstable::{BlockCache, BlockCacheKey, BlockCacheType};

#[derive(Clone)]
struct BytesWeighter;

#[derive(Clone)]
enum BaselineItem {
    Block(Bytes),
    // Keep the enum layout and dispatch comparable to the production cache
    // before entry-level data block Arcs were introduced.
    #[allow(dead_code)]
    Filter(Arc<()>),
    #[allow(dead_code)]
    Index(Arc<()>),
}

impl BaselineItem {
    fn block(self) -> Bytes {
        match self {
            BaselineItem::Block(block) => block,
            BaselineItem::Filter(_) | BaselineItem::Index(_) => unreachable!(),
        }
    }
}

impl quick_cache::Weighter<BlockCacheKey, BaselineItem> for BytesWeighter {
    fn weight(&self, _key: &BlockCacheKey, value: &BaselineItem) -> u64 {
        let payload_size = match value {
            BaselineItem::Block(block) => block.len(),
            BaselineItem::Filter(_) | BaselineItem::Index(_) => 0,
        };
        (std::mem::size_of::<BlockCacheKey>() + std::mem::size_of::<BaselineItem>() + payload_size)
            as u64
    }
}

type BaselineCache = quick_cache::sync::Cache<BlockCacheKey, BaselineItem, BytesWeighter>;

fn new_baseline_cache(capacity: u64, estimated_items: usize) -> BaselineCache {
    quick_cache::sync::Cache::with_weighter(estimated_items, capacity, BytesWeighter)
}

fn benchmark_hits(c: &mut Criterion) {
    let mut group = c.benchmark_group("block_cache_hit");
    for block_size in [4 * 1024, 16 * 1024, 64 * 1024] {
        let capacity = (block_size * 128) as u64;
        let key = BlockCacheKey::new(1, 1);

        let baseline = new_baseline_cache(capacity, 128);
        baseline.insert(key, BaselineItem::Block(Bytes::from(vec![1; block_size])));
        group.bench_with_input(
            BenchmarkId::new("bytes_baseline", block_size),
            &block_size,
            |b, _| {
                b.iter(|| {
                    let block = baseline.get(black_box(&key)).unwrap().block();
                    black_box(block[0]);
                });
            },
        );

        let pinned = BlockCache::new(BlockCacheType::Quick, capacity, block_size);
        drop(
            pinned
                .try_get_with(key, || Ok(Bytes::from(vec![1; block_size])))
                .unwrap(),
        );
        group.bench_with_input(
            BenchmarkId::new("entry_arc", block_size),
            &block_size,
            |b, _| {
                b.iter(|| {
                    let block = pinned.get(black_box(&key)).unwrap();
                    black_box(block.as_slice()[0]);
                });
            },
        );
    }
    group.finish();
}

fn benchmark_hit_rates(c: &mut Criterion) {
    const BLOCK_SIZE: usize = 4 * 1024;
    const HOT_KEYS: usize = 100;
    let capacity = (BLOCK_SIZE * HOT_KEYS * 2) as u64;
    let mut group = c.benchmark_group("block_cache_hit_rate");

    for hit_rate in [10usize, 30, 50, 70, 90, 95, 99] {
        let baseline = new_baseline_cache(capacity, HOT_KEYS * 2);
        let pinned = BlockCache::new(BlockCacheType::Quick, capacity, BLOCK_SIZE);
        for offset in 0..HOT_KEYS {
            let key = BlockCacheKey::new(1, offset as u32);
            baseline.insert(
                key,
                BaselineItem::Block(Bytes::from(vec![offset as u8; BLOCK_SIZE])),
            );
            drop(
                pinned
                    .try_get_with(key, || Ok(Bytes::from(vec![offset as u8; BLOCK_SIZE])))
                    .unwrap(),
            );
        }

        let baseline_request = AtomicUsize::new(0);
        group.bench_with_input(
            BenchmarkId::new("bytes_baseline", hit_rate),
            &hit_rate,
            |b, &hit_rate| {
                b.iter(|| {
                    let request = baseline_request.fetch_add(1, Ordering::Relaxed);
                    let is_hit = request % 100 < hit_rate;
                    let key = if is_hit {
                        BlockCacheKey::new(1, (request % HOT_KEYS) as u32)
                    } else {
                        BlockCacheKey::new(2, request as u32)
                    };
                    let block = baseline
                        .get(&key)
                        .map(BaselineItem::block)
                        .unwrap_or_else(|| Bytes::from(vec![black_box(0); BLOCK_SIZE]));
                    black_box(block[0]);
                });
            },
        );

        let pinned_request = AtomicUsize::new(0);
        group.bench_with_input(
            BenchmarkId::new("entry_arc", hit_rate),
            &hit_rate,
            |b, &hit_rate| {
                b.iter(|| {
                    let request = pinned_request.fetch_add(1, Ordering::Relaxed);
                    let is_hit = request % 100 < hit_rate;
                    let key = if is_hit {
                        BlockCacheKey::new(1, (request % HOT_KEYS) as u32)
                    } else {
                        BlockCacheKey::new(2, request as u32)
                    };
                    if let Some(block) = pinned.get(&key) {
                        black_box(block.as_slice()[0]);
                    } else {
                        let block = Bytes::from(vec![black_box(0); BLOCK_SIZE]);
                        black_box(block[0]);
                    }
                });
            },
        );
    }
    group.finish();
}

fn benchmark_retained_entry(c: &mut Criterion) {
    const BLOCK_SIZE: usize = 64 * 1024;
    const CAPACITY: u64 = (BLOCK_SIZE * 4) as u64;
    let key = BlockCacheKey::new(1, 1);
    let mut group = c.benchmark_group("block_cache_retained_entry");

    group.bench_function("bytes_baseline_reloads", |b| {
        b.iter_batched(
            || {
                let loads = Arc::new(AtomicUsize::new(0));
                let cache = new_baseline_cache(CAPACITY, 4);
                let first = cache
                    .get_or_insert_with(&key, || {
                        loads.fetch_add(1, Ordering::Relaxed);
                        Ok::<_, ()>(BaselineItem::Block(Bytes::from(vec![1; BLOCK_SIZE])))
                    })
                    .unwrap()
                    .block();
                (cache, first, loads)
            },
            |(cache, first, loads)| {
                cache.set_capacity(0);
                cache.set_capacity(CAPACITY);
                let second = cache
                    .get_or_insert_with(&key, || {
                        loads.fetch_add(1, Ordering::Relaxed);
                        Ok::<_, ()>(BaselineItem::Block(Bytes::from(vec![1; BLOCK_SIZE])))
                    })
                    .unwrap()
                    .block();
                black_box(first);
                black_box(second);
                assert_eq!(loads.load(Ordering::Relaxed), 2);
            },
            BatchSize::SmallInput,
        );
    });

    group.bench_function("entry_arc_reuses", |b| {
        b.iter_batched(
            || {
                let loads = Arc::new(AtomicUsize::new(0));
                let cache = BlockCache::new(BlockCacheType::Quick, CAPACITY, BLOCK_SIZE);
                let first = cache
                    .try_get_with(key, || {
                        loads.fetch_add(1, Ordering::Relaxed);
                        Ok(Bytes::from(vec![1; BLOCK_SIZE]))
                    })
                    .unwrap();
                (cache, first, loads)
            },
            |(cache, first, loads)| {
                cache.set_capacity(0).unwrap();
                cache.set_capacity(CAPACITY).unwrap();
                let second = cache
                    .try_get_with(key, || {
                        loads.fetch_add(1, Ordering::Relaxed);
                        Ok(Bytes::from(vec![1; BLOCK_SIZE]))
                    })
                    .unwrap();
                black_box(first.as_slice());
                black_box(second.as_slice());
                assert_eq!(loads.load(Ordering::Relaxed), 1);
            },
            BatchSize::SmallInput,
        );
    });
    group.finish();
}

fn baseline_concurrent_hits(
    cache: &Arc<BaselineCache>,
    key: BlockCacheKey,
    operations: u64,
    threads: usize,
) {
    std::thread::scope(|scope| {
        for thread_index in 0..threads {
            let thread_operations = operations / threads as u64
                + u64::from((thread_index as u64) < operations % threads as u64);
            scope.spawn(move || {
                for _ in 0..thread_operations {
                    let block = cache.get(&key).unwrap().block();
                    black_box(block[0]);
                }
            });
        }
    });
}

fn pinned_concurrent_hits(cache: &BlockCache, key: BlockCacheKey, operations: u64, threads: usize) {
    std::thread::scope(|scope| {
        for thread_index in 0..threads {
            let thread_operations = operations / threads as u64
                + u64::from((thread_index as u64) < operations % threads as u64);
            scope.spawn(move || {
                for _ in 0..thread_operations {
                    let block = cache.get(&key).unwrap();
                    black_box(block.as_slice()[0]);
                }
            });
        }
    });
}

fn benchmark_concurrent_hits(c: &mut Criterion) {
    const BLOCK_SIZE: usize = 4 * 1024;
    const CAPACITY: u64 = (BLOCK_SIZE * 128) as u64;
    let key = BlockCacheKey::new(1, 1);
    let mut group = c.benchmark_group("block_cache_concurrent_hit");

    for threads in [1usize, 8, 32] {
        group.throughput(Throughput::Elements(1));

        let baseline = Arc::new(new_baseline_cache(CAPACITY, 128));
        baseline.insert(key, BaselineItem::Block(Bytes::from(vec![1; BLOCK_SIZE])));
        group.bench_with_input(
            BenchmarkId::new("bytes_baseline", threads),
            &threads,
            |b, &threads| {
                b.iter_custom(|operations| {
                    let start = Instant::now();
                    baseline_concurrent_hits(&baseline, key, operations, threads);
                    start.elapsed()
                });
            },
        );

        let pinned = BlockCache::new(BlockCacheType::Quick, CAPACITY, BLOCK_SIZE);
        drop(
            pinned
                .try_get_with(key, || Ok(Bytes::from(vec![1; BLOCK_SIZE])))
                .unwrap(),
        );
        group.bench_with_input(
            BenchmarkId::new("entry_arc", threads),
            &threads,
            |b, &threads| {
                b.iter_custom(|operations| {
                    let start = Instant::now();
                    pinned_concurrent_hits(&pinned, key, operations, threads);
                    start.elapsed()
                });
            },
        );
    }
    group.finish();
}

fn main() {
    let mut criterion = Criterion::default()
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(2))
        .sample_size(10)
        .configure_from_args();
    benchmark_hits(&mut criterion);
    benchmark_hit_rates(&mut criterion);
    benchmark_retained_entry(&mut criterion);
    benchmark_concurrent_hits(&mut criterion);
    criterion.final_summary();
}
