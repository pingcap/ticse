// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Measures the cold `Engine::open` path used by native BR's ad-hoc KVEngine.
//! Fixture construction, dependency setup, engine shutdown, and temp-dir
//! cleanup are outside the measured duration. Set `RECOVERY_CONCURRENCY` to
//! compare additive work (`1`) with the production default (`64` at most).

use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use async_trait::async_trait;
use bytes::Bytes;
use cloud_encryption::MasterKey;
use criterion::{BenchmarkId, Criterion, SamplingMode, Throughput};
use file_system::IoRateLimiter;
use kvengine::{
    Engine, IdAllocator, KvEngineConfig, LOCK_CF, MetaChangeListener, MetaIterator, Options,
    RecoverHandler, Result, Shard, ShardMeta,
    dfs::{self, Dfs, FileType, InMemFs},
    limiter::StoreLimiter,
    table::{ChecksumType, InnerKey, NO_COMPRESSION, Value, sstable::Builder},
    util::new_table_create_pb,
};
use kvenginepb::{ChangeSet, Snapshot};
use security::SecurityManager;
use tempfile::TempDir;
use tikv_util::config::AbsoluteOrPercentSize;

const KIB: usize = 1024;
const MIB: usize = 1024 * KIB;
const VALUE_SIZE: usize = 4 * KIB;
const BLOCK_SIZE: usize = 64 * KIB;

#[derive(Clone)]
struct Fixture {
    fs: Arc<InMemFs>,
    changes: Arc<Vec<ChangeSet>>,
    total_sst_bytes: u64,
}

impl Fixture {
    fn new(shard_count: usize, sst_count_per_shard: usize, target_bytes_per_sst: usize) -> Self {
        let fs = Arc::new(InMemFs::new());
        let mut changes = Vec::with_capacity(shard_count);
        let mut total_sst_bytes = 0;

        for shard_index in 0..shard_count {
            let shard_id = shard_index as u64 + 1;
            let mut snapshot = new_snapshot(shard_id, shard_index as u64);
            for sst_index in 0..sst_count_per_shard {
                let file_id = 1_000_000 + shard_id * 1_000 + sst_index as u64;
                let (data, table) = build_sst(
                    file_id,
                    shard_index as u64,
                    sst_index as u64,
                    target_bytes_per_sst,
                );
                total_sst_bytes += data.len() as u64;
                fs.get_runtime()
                    .block_on(fs.create(
                        file_id,
                        data,
                        dfs::Options::default().with_type(FileType::Sst),
                    ))
                    .unwrap();
                snapshot.mut_table_creates().push(table);
            }

            let mut change = ChangeSet::new();
            change.set_shard_id(shard_id);
            change.set_shard_ver(1);
            change.set_sequence(1);
            change.set_snapshot(snapshot);
            changes.push(change);
        }

        Self {
            fs,
            changes: Arc::new(changes),
            total_sst_bytes,
        }
    }

    fn meta_iter(&self) -> FixtureMetaIter {
        FixtureMetaIter {
            changes: Arc::clone(&self.changes),
        }
    }
}

fn new_snapshot(shard_id: u64, shard_index: u64) -> Snapshot {
    let mut snapshot = Snapshot::new();
    snapshot.set_base_version(1);
    snapshot.set_outer_start((shard_index << 48).to_be_bytes().to_vec());
    snapshot.set_outer_end(((shard_index + 1) << 48).to_be_bytes().to_vec());
    snapshot.mut_properties().set_shard_id(shard_id);
    snapshot
}

fn build_sst(
    file_id: u64,
    shard_index: u64,
    sst_index: u64,
    target_bytes: usize,
) -> (Bytes, kvenginepb::TableCreate) {
    let mut builder = Builder::new(
        file_id,
        BLOCK_SIZE,
        NO_COMPRESSION,
        0,
        ChecksumType::Crc32,
        None,
    );
    let value_bytes = vec![0x5a; VALUE_SIZE];
    let encoded_value = Value::encode_buf(0, &[], 1, &value_bytes);
    let value = Value::decode(&encoded_value);
    let mut entry_index = 0_u64;
    while builder.estimated_size() < target_bytes {
        let key = ((shard_index << 48) | (sst_index << 32) | entry_index).to_be_bytes();
        builder
            .add(InnerKey::from_inner_buf(&key), &value, None)
            .unwrap();
        entry_index += 1;
    }

    let mut data = Vec::with_capacity(target_bytes);
    let result = builder.finish(0, &mut data).unwrap();
    let table = new_table_create_pb(
        file_id,
        1,
        // Native BR always materializes LOCK_CF SSTs while rebuilding the
        // ad-hoc engine, even when IA is forced for eligible WRITE_CF SSTs.
        LOCK_CF as i32,
        result.smallest,
        result.biggest,
        result.meta_offset,
    );
    (Bytes::from(data), table)
}

#[derive(Clone)]
struct FixtureMetaIter {
    changes: Arc<Vec<ChangeSet>>,
}

impl MetaIterator for FixtureMetaIter {
    fn iterate<F>(&mut self, mut f: F) -> Result<()>
    where
        F: FnMut(ChangeSet),
    {
        for change in self.changes.iter() {
            f(change.clone());
        }
        Ok(())
    }

    fn engine_id(&self) -> u64 {
        1
    }
}

#[derive(Clone)]
struct NoopRecoverer;

impl RecoverHandler for NoopRecoverer {
    fn recover(
        &self,
        _engine: &Engine,
        _shard: &Arc<Shard>,
        _meta: &ShardMeta,
        _is_parent: bool,
    ) -> Result<()> {
        Ok(())
    }
}

#[derive(Clone)]
struct NoopMetaChangeListener;

impl MetaChangeListener for NoopMetaChangeListener {
    fn on_change_set(&self, _change: ChangeSet) {}
}

struct BenchIdAllocator(AtomicU64);

#[async_trait]
impl IdAllocator for BenchIdAllocator {
    fn alloc_id(&self, count: usize) -> Result<Vec<u64>> {
        let start = self.0.fetch_add(count as u64, Ordering::Relaxed);
        Ok((start..start + count as u64).collect())
    }

    async fn alloc_id_async(&self, count: usize) -> Result<Vec<u64>> {
        self.alloc_id(count)
    }
}

fn bench_fixture(bencher: &mut criterion::Bencher<'_>, fixture: &Fixture, options: Arc<Options>) {
    bencher.iter_custom(|iterations| {
        let mut measured = Duration::ZERO;
        for _ in 0..iterations {
            let local_dir = TempDir::new().unwrap();
            let mut run_options = Options::default();
            run_options.local_dirs = vec![local_dir.path().to_path_buf()];
            run_options.max_block_cache_size = options.max_block_cache_size;
            run_options.for_restore = options.for_restore;
            run_options.dfs_load_memory_limit = options.dfs_load_memory_limit;
            run_options.dfs_load_concurrency_per_request = options.dfs_load_concurrency_per_request;
            run_options.txn_file_worker_pool_size = options.txn_file_worker_pool_size;
            run_options.ia = options.ia.clone();
            let run_options = Arc::new(run_options);
            let mut meta_iter = fixture.meta_iter();
            let fs = fixture.fs.clone();
            let config = KvEngineConfig::default();
            let id_allocator = Arc::new(BenchIdAllocator(AtomicU64::new(10_000_000)));
            let meta_change_listener = Box::new(NoopMetaChangeListener);
            let rate_limiter = Arc::new(IoRateLimiter::new_for_test());
            let store_limiter = Arc::new(StoreLimiter::dummy());
            let master_key = MasterKey::new(&[1; 32]);
            let security_manager = Arc::new(SecurityManager::default());

            let start = Instant::now();
            let engine = Engine::open(
                fs,
                run_options,
                config,
                &mut meta_iter,
                NoopRecoverer,
                id_allocator,
                meta_change_listener,
                rate_limiter,
                store_limiter,
                None,
                master_key,
                security_manager,
                true,
            )
            .unwrap();
            measured += start.elapsed();

            engine.close();
            drop(engine);
        }
        measured
    });
}

fn bench_case(
    group: &mut criterion::BenchmarkGroup<'_, criterion::measurement::WallTime>,
    id: BenchmarkId,
    shard_count: usize,
    sst_count_per_shard: usize,
    target_bytes_per_sst: usize,
    options: Arc<Options>,
) {
    let target_total_bytes =
        shard_count as u64 * sst_count_per_shard as u64 * target_bytes_per_sst as u64;
    group.throughput(Throughput::Bytes(target_total_bytes));
    let mut fixture = None;
    group.bench_function(id, move |bencher| {
        let fixture = fixture.get_or_insert_with(|| {
            let fixture = Fixture::new(shard_count, sst_count_per_shard, target_bytes_per_sst);
            eprintln!(
                "rebuild fixture: shards={shard_count}, ssts_per_shard={sst_count_per_shard}, target_bytes_per_sst={target_bytes_per_sst}, actual_total_sst_bytes={}",
                fixture.total_sst_bytes
            );
            fixture
        });
        bench_fixture(bencher, fixture, Arc::clone(&options))
    });
}

fn bench_options(enable_ia: bool) -> Arc<Options> {
    let mut options = Options::default();
    options.for_restore = true;
    options.dfs_load_memory_limit = 1024 * MIB as u64;
    options.dfs_load_concurrency_per_request = 16;
    options.txn_file_worker_pool_size = 16;
    if enable_ia {
        options.ia.mem_cap = AbsoluteOrPercentSize::Percent(5.0);
        options.ia.disk_cap = AbsoluteOrPercentSize::Percent(20.0);
        options.ia.force_ia = true;
        options.ia.dynamic_capacity = true;
    }
    Arc::new(options)
}

fn main() {
    let mut criterion = Criterion::default()
        .sample_size(10)
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(3))
        .configure_from_args();
    let options = bench_options(true);

    // Rebuild writes and syncs cold local files. Flat sampling keeps the same
    // iteration count in every sample instead of increasing dirty-IO pressure
    // across Criterion's linear samples.
    let mut group = criterion.benchmark_group("rebuild_constant_config");
    group.sampling_mode(SamplingMode::Flat);
    bench_case(
        &mut group,
        BenchmarkId::new("ia_disabled", 0),
        0,
        0,
        0,
        bench_options(false),
    );
    group.finish();

    let mut group = criterion.benchmark_group("rebuild_empty_shards");
    group.sampling_mode(SamplingMode::Flat);
    for shard_count in [0, 1, 8, 32, 64, 128] {
        bench_case(
            &mut group,
            BenchmarkId::new("empty", shard_count),
            shard_count,
            0,
            0,
            Arc::clone(&options),
        );
    }
    group.finish();

    let mut group = criterion.benchmark_group("rebuild_sst_size");
    group.sampling_mode(SamplingMode::Flat);
    for sst_bytes in [64 * KIB, 256 * KIB, MIB, 4 * MIB, 16 * MIB] {
        bench_case(
            &mut group,
            BenchmarkId::new("one_shard", sst_bytes),
            1,
            1,
            sst_bytes,
            Arc::clone(&options),
        );
    }
    group.finish();

    let mut group = criterion.benchmark_group("rebuild_shards_1m_sst");
    group.sampling_mode(SamplingMode::Flat);
    for shard_count in [1, 4, 16, 64] {
        bench_case(
            &mut group,
            BenchmarkId::new("one_sst_per_shard", shard_count),
            shard_count,
            1,
            MIB,
            Arc::clone(&options),
        );
    }
    group.finish();

    let mut group = criterion.benchmark_group("rebuild_fixed_16m_total");
    group.sampling_mode(SamplingMode::Flat);
    for shard_count in [1, 4, 16, 64] {
        bench_case(
            &mut group,
            BenchmarkId::new("one_sst_per_shard", shard_count),
            shard_count,
            1,
            16 * MIB / shard_count,
            Arc::clone(&options),
        );
    }
    group.finish();

    let mut group = criterion.benchmark_group("rebuild_sst_count_fixed_16m_total");
    group.sampling_mode(SamplingMode::Flat);
    for sst_count in [1, 4, 16, 64] {
        bench_case(
            &mut group,
            BenchmarkId::new("one_shard", sst_count),
            1,
            sst_count,
            16 * MIB / sst_count,
            Arc::clone(&options),
        );
    }
    group.finish();

    criterion.final_summary();
}
