// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    collections::{HashMap, LinkedList},
    env, fmt,
    fmt::{Debug, Display, Formatter},
    iter::{FromIterator, Iterator},
    ops::Deref,
    path::{Path, PathBuf},
    str::FromStr,
    sync::{
        Arc, Mutex, MutexGuard, OnceLock, RwLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread,
    time::Duration,
};

use bytes::BufMut;
use cloud_encryption::{EncryptionKeyManager, MasterKey};
use collections::HashSet;
use crossbeam::channel::RecvTimeoutError;
use dashmap::DashMap;
use fail::fail_point;
use file_system::IoRateLimiter;
use fslock;
use security::SecurityManager;
use slog_global::info;
use tikv_util::{
    HandyRwLock, box_err,
    config::{AbsoluteOrPercentSize, ReadableSize},
    memory::{MemoryLimiter, MemoryLimiterGuard},
    mpsc,
    rolling_retriever::RollingRetriever,
    spawn_anonymous_thread_with,
    sys::{disk, thread::StdThreadBuildWrapper},
    time::{Instant, monotonic_raw_now, timespec_to_ns},
};
use txn_chunk_manager::with_pool_size;
use txn_types::{ClusterGcStates, TimeStamp};

use crate::{
    apply::ChangeSet,
    config::PerKeyspaceConfig,
    context::{IaCtx, PrepareType},
    disk_sync_progress::LocalDiskSyncProgressRegistration,
    ia::manager::IaManager,
    limiter::{DfsCacheMemoryRejection, DfsLoadLimiter, StoreLimiter},
    meta::{LegacyIngestLevelSnapshot, ShardMeta},
    metrics::{CompactionMetrics, ENGINE_FREE_MEM_BYTES_HISTOGRAM, PREPARE_COUNTER_VEC},
    table::{
        BoundedDataSet, DataBound, InnerKey, SnapVersion, ZSTD_COMPRESSION,
        columnar::ColumnarMetaCache,
        file::FdCache,
        memtable::{CfTable, CfTableCore},
        schema_file::SchemaFile,
        sstable::{BlockCache, BlockFormat, MAGIC_NUMBER, builder::FormatBuilder, parse_file_id},
        tiny_meta::{MetaPackReader, MetaPackScheduler},
    },
    txn_chunk_manager::{TxnChunkManager, TxnChunkManagerConfig, parse_txn_chunk_id},
    util::{new_blob_create_pb, new_l0_create_pb, new_table_create_pb},
    value_cache::ValueCache,
    *,
};

const CRITICAL_LOW_SPACE_AVAILABLE_PERCENT: u64 = 5;
const PERCENT_DENOMINATOR: u64 = 100;
const LEGACY_INGEST_L0_APPLY_WAIT_INTERVAL: Duration = Duration::from_millis(100);
const LEGACY_INGEST_L0_APPLY_WAIT_TIMEOUT: Duration = Duration::from_secs(30);

// Retired entries keep old shards alive and can pin substantial memory.
// Registry mutations are rare, so prioritize reclamation latency over batching
// throughput.
const SHARD_REGISTRY_RECLAIM_BATCH_SIZE: usize = 1;

#[derive(Clone)]
pub struct Engine {
    pub core: Arc<EngineCore>,
    pub(crate) meta_change_listener: Box<dyn MetaChangeListener>,
}

impl Deref for Engine {
    type Target = EngineCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl Debug for Engine {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        // TODO: complete debug info.
        let cnt = self.shards.len();
        let str = format!("num_shards: {}", cnt);
        f.write_str(&str)
    }
}

impl Engine {
    #[inline]
    pub fn db_dirs(&self) -> &[PathBuf] {
        &self.core.opts.local_dirs
    }

    /// Returns per-local-dir sync-progress trackers for fail-fast probing.
    #[inline]
    pub fn local_disk_sync_progress_targets(&self) -> Vec<(PathBuf, Arc<AtomicU64>)> {
        self.core.local_disk_sync_progress_targets()
    }

    /// Returns the block format selected for newly created WRITE_CF blocks.
    pub fn block_format(&self) -> BlockFormat {
        self.core.opts.block_format()
    }

    // By default, the no WALs for KvEngine.
    #[inline]
    pub fn wal_dir(&self) -> Option<&Path> {
        None
    }
}

const FILE_LOCK_SLOTS: usize = 1024;

/// LoadTableFilterFn is used to filter tables which are not necessary to load
/// from DFS to local disks during restoration.
pub type LoadTableFilterFn =
    Arc<dyn Fn(u64 /* shard_id */, &FileMeta) -> bool + Send + Sync + 'static>;

impl Engine {
    #[allow(deprecated)]
    pub fn open(
        fs: Arc<dyn dfs::Dfs>,
        opts: Arc<Options>,
        config: KvEngineConfig,
        meta_iter: &mut impl MetaIterator,
        recoverer: impl RecoverHandler + 'static,
        id_allocator: Arc<dyn IdAllocator>,
        meta_change_listener: Box<dyn MetaChangeListener>,
        rate_limiter: Arc<IoRateLimiter>,
        store_limiter: Arc<StoreLimiter>,
        ks_gc_sp_map: Option<Arc<DashMap<u32, u64>>>,
        master_key: MasterKey,
        security_mgr: Arc<SecurityManager>,
        set_loaded: bool,
    ) -> Result<Engine> {
        info!("open KVEngine");
        let lock_path = opts.local_dirs[0].join("LOCK");
        let mut x = fslock::LockFile::open(&lock_path).ctx("engine.open.open_lockfile")?;
        x.lock().ctx("engine.open.lock")?;

        let mut max_capacity = opts.max_block_cache_size as usize;
        if max_capacity < 512 * opts.table_builder_options.block_size {
            max_capacity = 512 * opts.table_builder_options.block_size;
        }
        let cache = BlockCache::new(
            config.block_cache_type,
            max_capacity as u64,
            opts.table_builder_options.block_size,
        );
        let fd_cache = FdCache::new(config.fd_cache_capacity);
        let meta_fd_cache = FdCache::new(config.fd_cache_capacity);
        let value_cache = if !config.value_cache_capacity.is_zero() {
            Some(ValueCache::new(
                config.value_cache_capacity.as_memory_size(),
                config.value_cache_double_check,
            ))
        } else {
            None
        };
        let columnar_meta_cache =
            ColumnarMetaCache::new(config.columnar_meta_cache_capacity.as_memory_size());
        let (flush_tx, flush_rx) = mpsc::unbounded();
        let (compact_tx, compact_rx) = mpsc::unbounded();
        let (free_tx, free_rx) = mpsc::unbounded();
        let compression_lvl = opts.table_builder_options.compression_lvl;
        let checksum_type = config.checksum_type;
        let allow_fallback_local = opts.allow_fallback_local;
        let file_locks = (0..FILE_LOCK_SLOTS).map(|_| Mutex::new(())).collect();
        let per_keyspace_configs = Arc::new(config.get_per_keyspace_configs());
        let txn_chunk_mgr = TxnChunkManager::new(
            opts.local_dirs.iter().map(|dir| dir.join("txn")).collect(),
            fs.clone(),
            cache.clone(),
            Some(fd_cache.clone()),
            with_pool_size(opts.txn_file_worker_pool_size),
            TxnChunkManagerConfig::default(),
        );
        let ia_ctx = create_ia_ctx(opts.clone(), fs.clone(), meta_fd_cache.clone());
        let (metas, files_in_blacklist) =
            tikv_util::init_task_local_sync(|| EngineCore::read_meta(meta_iter))?;
        let encryption_key_manager = Arc::new(EncryptionKeyManager::new());
        let dfs_load_limiter = DfsLoadLimiter::new(&config, &opts);
        let core = EngineCore {
            engine_id: AtomicU64::new(meta_iter.engine_id()),
            shards: papaya::HashMap::builder()
                .collector(seize::Collector::new().batch_size(SHARD_REGISTRY_RECLAIM_BATCH_SIZE))
                .build(),
            keyspace_shards: DashMap::new(),
            opts: opts.clone(),
            per_keyspace_configs,
            l0_flush_compression: config.l0_flush_compression(),
            flush_tx,
            compact_tx,
            compaction_metrics: Default::default(),
            fs: fs.clone(),
            cache,
            fd_cache,
            value_cache,
            columnar_meta_cache: columnar_meta_cache.clone(),
            comp_client: CompactionClient::new(
                fs.clone(),
                opts.remote_compactor_addr.clone(),
                compression_lvl,
                checksum_type,
                allow_fallback_local,
                id_allocator.clone(),
                master_key.clone(),
                encryption_key_manager.clone(),
                security_mgr,
                opts.local_dirs.clone(),
                opts.for_restore,
                columnar_meta_cache,
            ),
            id_allocator,
            managed_safe_ts: AtomicU64::new(0),
            rate_limiter,
            store_limiter,
            free_tx,
            loaded: AtomicBool::new(false),
            file_locks,
            retired_files: Mutex::default(),
            files_in_blacklist: Arc::new(files_in_blacklist),
            shutting_down: AtomicBool::new(false),
            ks_safepoint_v2: ks_gc_sp_map,
            cluster_gc_states: GcStatesCache::new(opts.enable_watch_gc_states),
            master_key,
            encryption_key_manager,
            txn_chunk_mgr,
            ia_ctx,
            schema_files: Arc::new(DashMap::new()),
            dfs_load_limiter,
            available_space_bytes: AtomicU64::new(u64::MAX),
            local_disk_sync_progress: OnceLock::new(),
            worker_handles: Default::default(),
            meta_pack_scheduler: recoverer.meta_pack_scheduler().cloned(),
            file_gc_compaction_trigger_limiter: FileGcCompactionTriggerLimiter::new(),
        };
        let en = Engine {
            core: Arc::new(core),
            meta_change_listener,
        };

        info!("engine load {} shards", metas.len());
        tikv_util::init_task_local_sync(|| en.load_shards(metas, recoverer, None))?;
        en.restore_ia_segment_keyspaces()?;
        en.encryption_key_manager
            .try_set_legacy_mode_from_global_master_key(&en.master_key);
        if set_loaded {
            en.set_loaded();
        }
        let flush_en = en.clone();
        en.add_worker_handle(
            thread::Builder::new()
                .name("flush".to_string())
                .spawn_wrapper(move || {
                    flush_en.run_flush_worker(flush_rx);
                })
                .unwrap(),
        );
        if !opts.for_restore {
            // Disable compaction for restore, as some tables are not loaded from DFS.
            let compact_en = en.clone();
            en.add_worker_handle(
                thread::Builder::new()
                    .name("compaction".to_string())
                    .spawn_wrapper(move || {
                        compact_en.run_compaction(compact_rx);
                    })
                    .unwrap(),
            );
        } else {
            warn!("compaction is disabled");
        }
        en.add_worker_handle(
            thread::Builder::new()
                .name("free-mem".to_string())
                .spawn_wrapper(move || {
                    free_mem(free_rx);
                })
                .unwrap(),
        );
        Ok(en)
    }

    // This method is also used by native-br for cluster restore.
    pub fn load_shards(
        &self,
        metas: HashMap<u64, ShardMeta>,
        recoverer: impl RecoverHandler + 'static,
        load_table_filter: Option<LoadTableFilterFn>,
    ) -> Result<()> {
        if metas.is_empty() {
            return Ok(());
        };

        let start_time = Instant::now_coarse();
        info!("load_shards: start load parents");
        let mut parents = HashMap::new();
        for meta in metas.values() {
            if let Some(parent) = &meta.parent {
                let id_ver = IdVer::new(parent.id, parent.ver);
                if !parents.contains_key(&id_ver) {
                    info!("load parent of {}", meta.tag());
                    tikv_util::set_current_region(id_ver.id);
                    let parent_shard = Arc::new(self.load_parent_shard(
                        parent,
                        load_table_filter.clone(),
                        recoverer.meta_pack_reader(),
                    )?);

                    // Ingest the parent shard before recovery, as recoverer depends on the shard
                    // existing in kvengine.
                    let normal_shard = self.insert_shard(parent_shard.clone());
                    recoverer.recover(self, &parent_shard, parent, true)?;
                    parents.insert(IdVer::new(parent.id, parent.ver), parent_shard);
                    // Do not keep the parent in the engine as we only use the parent's mem-table
                    // for children.
                    if let Some(normal_shard) = normal_shard {
                        self.insert_shard(normal_shard);
                    } else {
                        self.remove_shard(parent.id);
                    }
                }
            }
        }

        let concurrency = usize::from_str(&env::var("RECOVERY_CONCURRENCY").unwrap_or_default())
            .unwrap_or_else(|_| std::cmp::min(num_cpus::get() * 8, 64));
        let load_shards_time = Instant::now_coarse();
        info!("load_shards: start"; "shards" => metas.len(), "concurrency" => concurrency);
        let (token_tx, token_rx) = tikv_util::mpsc::bounded(concurrency);
        for _ in 0..concurrency {
            token_tx.send(true).unwrap();
        }
        for meta in metas.values() {
            tikv_util::set_current_region(meta.id);
            let meta = meta.clone();
            let engine = self.clone();
            let recoverer = recoverer.clone();
            let token_tx = token_tx.clone();
            token_rx.recv().unwrap();
            let parent_shard = meta.parent.as_ref().map(|parent_meta| {
                parents
                    .get(&IdVer::new(parent_meta.id, parent_meta.ver))
                    .cloned()
                    .unwrap()
            });
            let load_table_filter = load_table_filter.clone();
            spawn_anonymous_thread_with!(move || {
                tikv_util::set_current_region(meta.id);
                let shard = engine
                    .load_and_ingest_shard(&meta, load_table_filter, recoverer.meta_pack_reader())
                    .unwrap();
                if let Some(parent) = parent_shard {
                    shard.add_parent_data(parent)
                }
                recoverer.recover(&engine, &shard, &meta, false).unwrap();
                token_tx.send(true).unwrap();
            });
        }
        for _ in 0..concurrency {
            token_rx.recv().unwrap();
        }

        let end_time = Instant::now_coarse();
        let load_parents_dur = load_shards_time.saturating_duration_since(start_time);
        let total_dur = end_time.saturating_duration_since(start_time);
        PREPARE_COUNTER_VEC
            .load_parent_shards
            .inc_by(parents.len() as u64);
        PREPARE_COUNTER_VEC.load_shards.inc_by(metas.len() as u64);
        info!("load_shards: finished";
            "shards" => metas.len(),
            "parents" => parents.len(),
            "takes" => ?total_dur,
            "load_parents" => ?load_parents_dur,
        );
        Ok(())
    }

    pub fn set_loaded(&self) {
        self.loaded.store(true, Ordering::Relaxed);
    }

    // This method is used for merged_engine to prepare remote files on adding
    // keyspace.
    pub fn prepare_shards(&self, metas: &collections::HashMap<u64, ShardMeta>) -> Result<()> {
        if metas.is_empty() {
            return Ok(());
        };

        let concurrency = usize::from_str(&env::var("RECOVERY_CONCURRENCY").unwrap_or_default())
            .unwrap_or_else(|_| std::cmp::min(num_cpus::get() * 4, 64));
        let concurrency = std::cmp::max(1, std::cmp::min(concurrency, metas.len()));
        info!("prepare concurrency {}", concurrency);
        let (result_tx, result_rx) = tikv_util::mpsc::bounded(concurrency);
        let mut msg_count = 0;

        let mut prepare_meta = |meta: &ShardMeta| -> Result<()> {
            let engine = self.clone();
            let result_tx = result_tx.clone();
            let cs = meta.to_change_set();
            let prepare_type = FilePrepareType::from_shard_meta(meta);
            let task = move || -> Result<()> {
                tikv_util::set_current_region(cs.shard_id);
                // Not using tiny meta as it's designed for start up by now.
                // And it's unlikely that tiny meta existed in this scenario.
                engine.prepare_change_set(
                    cs,
                    PrepareOpts {
                        prepare_type,
                        ..Default::default()
                    },
                )?;
                Ok(())
            };
            spawn_anonymous_thread_with!(move || {
                let _ = result_tx.send(tikv_util::init_task_local_sync(task));
            });
            if msg_count < concurrency {
                msg_count += 1;
            } else {
                result_rx.recv().unwrap()?;
            }
            Ok(())
        };

        let mut parents = collections::HashSet::default();
        for meta in metas.values() {
            if let Some(parent) = &meta.parent {
                let id_ver = IdVer::new(parent.id, parent.ver);
                if !parents.contains(&id_ver) {
                    prepare_meta(parent.as_ref())?;
                    parents.insert(id_ver);
                }
            }

            prepare_meta(meta)?;
        }
        for _ in 0..msg_count {
            result_rx.recv().unwrap()?;
        }
        Ok(())
    }

    /// Should close engine explicitly if engine is not useful anymore but
    /// process is still running.
    pub fn close(&self) {
        info!(
            "Close kvengine {} and stop the background worker, core ref count {}",
            self.get_engine_id(),
            Arc::strong_count(&self.core)
        );
        self.shutting_down.store(true, Ordering::Release);
        if !self.opts.for_restore {
            self.compact_tx.send(CompactMsg::Stop).unwrap();
        }
        self.flush_tx.send(FlushMsg::Stop).unwrap();
        self.free_tx.send(FreeMemMsg::Stop).unwrap();

        self.join_workers();
    }

    /// Publishes memtable bytes sampled starting at `observed_at`.
    ///
    /// Capture the monotonic time with `Instant::now()` before the scan, not at
    /// publication: slow statistics work must not make an older sample fresh.
    pub fn update_memtables_usage(&self, size: u64, observed_at: Instant) {
        let tag = ShardTag::new(self.get_engine_id(), IdVer::default());
        self.store_limiter.update_store_usage_at(
            &tag,
            size,
            observed_at,
            tikv_util::sys::memory_usage_over_throttling_level,
        );
    }

    /// Refreshes the Store limiter from live and GC-retained memtable usage.
    ///
    /// This deliberately avoids disk inspection and per-file statistics so a
    /// foreground controller can refresh memory pressure independently of the
    /// slower storage-statistics task. If the shard IDs or versions no longer
    /// match, or a shard is busy replacing its data, keep the previous
    /// observation and its timestamp.
    pub fn refresh_store_memtable_pressure(&self) {
        let observed_at = Instant::now();
        let versions = self.collect_shard_id_vers();
        let mut usage = 0u64;
        for id_ver in &versions {
            let Some(shard) = self
                .get_shard(id_ver.id)
                .filter(|shard| shard.ver == id_ver.ver)
            else {
                return;
            };
            let Ok(data) = shard.data.try_read() else {
                return;
            };
            for memtable in &data.mem_tbls {
                usage = usage.saturating_add(memtable.memory_usage());
            }
        }
        // Read the retirement charge before rechecking the live set. If a
        // scanned shard was transferred to GC, discard the overlapping sample.
        let retired_usage = match self.retired_files.try_lock() {
            Ok(retired) => retired.memory_usage.used(),
            Err(_) => return,
        };
        let shards = self.shards.pin();
        if versions.iter().any(|id_ver| {
            shards
                .get(&id_ver.id)
                .is_none_or(|shard| shard.ver != id_ver.ver)
        }) || versions.len() != shards.len()
        {
            return;
        }
        drop(shards);
        self.update_memtables_usage(usage.saturating_add(retired_usage), observed_at);
    }

    /// Returns the hard limit of the memory usage of memtables.
    pub fn memtables_quota(&self) -> u64 {
        self.store_limiter.resource_max_limit()
    }

    /// Tries to reserve DFS memory for an opportunistic cache read.
    ///
    /// The returned guard must outlive every buffer allocated for the read.
    /// Cache reads use spare process-memory headroom independent of required
    /// engine loads. Burst admission reserves the complete required-load quota
    /// in its headroom check; cache reads are rejected instead of waiting or
    /// bypassing accounting.
    pub fn try_acquire_dfs_cache_memory(
        &self,
        file_size: u64,
    ) -> std::result::Result<MemoryLimiterGuard, DfsCacheMemoryRejection> {
        self.dfs_load_limiter.try_acquire_cache_memory(file_size)
    }
}

/// The shard IDs of a keyspace.
///
/// Each keyspace has its own lock, so operations on different keyspaces never
/// contend. Readers take a snapshot and don't hold the lock while processing
/// the shards, which can be thousands for a large keyspace.
type KeyspaceShardIds = RwLock<HashSet<u64 /* shard_id */>>;

/// Snapshots awaiting enumeration by the local GC worker.
pub(crate) struct RetiredShards {
    // Linked nodes avoid copying a growing backlog while a Raft worker holds
    // the lock. Tokens remain charged after the worker takes this queue.
    shards: LinkedList<RetiredShard>,
    pub(crate) memory_usage: MemoryLimiter,
    notify: Option<Box<dyn Fn() + Send + Sync>>,
}

struct RetiredShard {
    at: Instant,
    // Field order releases the snapshot before its accounting token.
    data: ShardData,
    _memory: MemoryLimiterGuard,
}

impl Default for RetiredShards {
    fn default() -> Self {
        Self {
            shards: LinkedList::new(),
            // Accounting only: retirement must never wait for admission.
            memory_usage: MemoryLimiter::new(u64::MAX, None),
            notify: None,
        }
    }
}

impl RetiredShards {
    fn notify(&self) {
        if !self.shards.is_empty() {
            if let Some(notify) = &self.notify {
                notify();
            }
        }
    }
}

pub struct EngineCore {
    pub(crate) engine_id: AtomicU64,
    pub(crate) shards: papaya::HashMap<u64, Arc<Shard>>,
    pub(crate) keyspace_shards: DashMap<u32 /* keyspace id */, Arc<KeyspaceShardIds>>,
    pub opts: Arc<Options>,
    pub per_keyspace_configs: Arc<HashMap<u32, PerKeyspaceConfig>>,
    /// SST compression type for memtable flushes, independent of compaction.
    pub(crate) l0_flush_compression: u8,
    pub(crate) flush_tx: mpsc::Sender<FlushMsg>,
    pub(crate) compact_tx: mpsc::Sender<CompactMsg>,
    pub(crate) compaction_metrics: Mutex<CompactionMetrics>,
    pub fs: Arc<dyn dfs::Dfs>,
    pub(crate) cache: BlockCache,
    pub(crate) fd_cache: FdCache,
    pub(crate) value_cache: Option<ValueCache>,
    pub(crate) columnar_meta_cache: ColumnarMetaCache,
    pub comp_client: CompactionClient,
    pub(crate) id_allocator: Arc<dyn IdAllocator>,
    pub(crate) managed_safe_ts: AtomicU64,
    pub(crate) rate_limiter: Arc<IoRateLimiter>,
    pub(crate) store_limiter: Arc<StoreLimiter>,
    pub(crate) free_tx: mpsc::Sender<FreeMemMsg>,
    pub(crate) loaded: AtomicBool,
    pub(crate) file_locks: Vec<Mutex<()>>,
    pub(crate) retired_files: Mutex<RetiredShards>,
    pub(crate) shutting_down: AtomicBool,
    #[deprecated(note = "Legacy code kept for fallback.")]
    pub(crate) ks_safepoint_v2: Option<Arc<DashMap<u32, u64>>>,
    pub(crate) cluster_gc_states: GcStatesCache,
    pub(crate) master_key: MasterKey,
    pub(crate) encryption_key_manager: Arc<EncryptionKeyManager>,
    pub(crate) txn_chunk_mgr: TxnChunkManager,
    pub(crate) ia_ctx: IaCtx,
    pub(crate) files_in_blacklist: Arc<HashSet<u64>>,
    pub(crate) schema_files: Arc<DashMap<u64, SchemaFile>>,
    pub(crate) dfs_load_limiter: DfsLoadLimiter,
    pub(crate) meta_pack_scheduler: Option<MetaPackScheduler>,
    pub(crate) available_space_bytes: AtomicU64, // Set during store usage update.
    pub(crate) local_disk_sync_progress: OnceLock<Vec<LocalDiskSyncProgressRegistration>>,
    pub(crate) worker_handles: Mutex<Vec<thread::JoinHandle<()>>>,
    pub(crate) file_gc_compaction_trigger_limiter: FileGcCompactionTriggerLimiter,
}

impl Drop for EngineCore {
    fn drop(&mut self) {
        info!("Drop kvengine {:?} core ", self.get_engine_id());
    }
}

impl EngineCore {
    pub fn set_engine_id(&self, engine_id: u64) {
        self.engine_id.store(engine_id, Ordering::Release);
    }

    pub fn get_engine_id(&self) -> u64 {
        self.engine_id.load(Ordering::Acquire)
    }

    pub fn local_disk_sync_progress_targets(&self) -> Vec<(PathBuf, Arc<AtomicU64>)> {
        self.local_disk_sync_progress
            .get_or_init(|| {
                let mut seen_dirs = HashSet::default();
                self.opts
                    .local_dirs
                    .iter()
                    .filter(|dir| seen_dirs.insert((*dir).clone()))
                    .cloned()
                    .map(LocalDiskSyncProgressRegistration::new)
                    .collect()
            })
            .iter()
            .map(|registration| {
                (
                    registration.dir().to_path_buf(),
                    registration.last_sync_success_at_millis(),
                )
            })
            .collect()
    }

    /// Per-node rate limit for file-level GC compaction triggers. Returns true
    /// and claims the window when a trigger is allowed; `0` disables the limit.
    pub fn try_trigger_file_gc_compaction(&self) -> bool {
        let interval_ns = self.opts.file_gc_compaction_min_interval_ns();
        let now_ns = timespec_to_ns(monotonic_raw_now());
        self.file_gc_compaction_trigger_limiter
            .try_trigger(now_ns, interval_ns)
    }

    /// Peek whether a trigger is within the per-node rate-limit window without
    /// claiming it, so the tick can skip the candidate scan when a trigger
    /// could not run anyway.
    pub fn is_file_gc_compaction_trigger_rate_limited(&self) -> bool {
        let interval_ns = self.opts.file_gc_compaction_min_interval_ns();
        let now_ns = timespec_to_ns(monotonic_raw_now());
        self.file_gc_compaction_trigger_limiter
            .is_rate_limited(now_ns, interval_ns)
    }

    pub fn block_cache_capacity(&self) -> Option<u64> {
        self.cache.capacity()
    }

    pub fn set_block_cache_capacity(&self, mut capacity: u64) -> Result<()> {
        let min_capacity = 512 * self.opts.table_builder_options.block_size as u64;
        if capacity < min_capacity {
            capacity = min_capacity;
        }
        self.cache
            .set_capacity(capacity)
            .map_err(|err| box_err!("{}", err))
    }

    // This method is also used by native-br for cluster restore.
    pub fn read_meta(
        meta_iter: &mut impl MetaIterator,
    ) -> Result<(HashMap<u64, ShardMeta>, HashSet<u64>)> {
        let mut metas = HashMap::new();
        let mut files_in_blacklist = HashSet::default();
        let engine_id = meta_iter.engine_id();
        meta_iter.iterate(|cs| {
            let meta = ShardMeta::new(engine_id, &cs);
            metas.insert(meta.id, meta);
        })?;

        meta_iter
            .take_files_in_blacklist()
            .into_iter()
            .for_each(|id| {
                files_in_blacklist.insert(id);
            });
        Ok((metas, files_in_blacklist))
    }

    /// Load shard from meta and ingest to the engine.
    fn load_and_ingest_shard(
        &self,
        meta: &ShardMeta,
        table_filter: Option<LoadTableFilterFn>,
        meta_pack_reader: Option<&MetaPackReader>,
    ) -> Result<Arc<Shard>> {
        if let Some(shard) = self.get_shard(meta.id) {
            let write_seq = shard.get_write_sequence();
            if shard.ver == meta.ver && write_seq >= meta.data_sequence {
                info!("{} load and ingest shard: skipped", meta.tag();
                    "write_seq" => write_seq, "data_seq" => meta.data_sequence);
                return Ok(shard);
            }
        }
        info!("load and ingest shard {}", meta.tag());
        // Encryption key is not necessary for change set of snapshot.
        let change_set = self.prepare_change_set(
            meta.to_change_set(),
            PrepareOpts {
                prepare_type: FilePrepareType::from_shard_meta(meta),
                table_filter,
                meta_pack_reader,
                ..Default::default()
            },
        )?;
        self.ingest(change_set, false)?;
        let shard = self.get_shard(meta.id);
        Ok(shard.unwrap())
    }

    /// Load parent shard for recovery.
    /// The shard is not ingested to the engine.
    fn load_parent_shard(
        &self,
        meta: &ShardMeta,
        table_filter: Option<LoadTableFilterFn>,
        meta_pack_reader: Option<&MetaPackReader>,
    ) -> Result<Shard> {
        info!("load parent shard {}", meta.tag());
        // Encryption key is not necessary for change set of snapshot.
        let change_set = self.prepare_change_set(
            meta.to_change_set(),
            PrepareOpts {
                prepare_type: FilePrepareType::from_shard_meta(meta),
                table_filter,
                meta_pack_reader,
                ..Default::default()
            },
        )?;
        let shard = self.new_shard_from_change_set(change_set);
        shard.refresh_states();
        Ok(shard)
    }

    fn new_shard_from_change_set(&self, cs: ChangeSet) -> Shard {
        let engine_id = self.engine_id.load(Ordering::Acquire);
        let shard = Shard::new_for_ingest(
            engine_id,
            &cs,
            self.opts.clone(),
            &self.master_key,
            self.encryption_key_manager.clone(),
        );
        let data = shard.get_data();
        info!(
            "ingest shard {} mem_table_snap_version {}, inner_key_off {}, change {:?}",
            shard.tag(),
            shard.load_mem_table_snap_version(),
            data.inner_key_off,
            &cs,
        );
        let mut builder = ShardDataBuilder::new(data);
        let prepare_type = if self.opts.ignore_columnar_table_load {
            PrepareType::SstOnly
        } else {
            PrepareType::All
        };
        create_snapshot_tables(
            &mut builder,
            cs.get_snapshot(),
            &cs,
            self.opts.for_restore,
            prepare_type,
        );
        // schema_file_id may be 0 after the columnar removed.
        let schema_file = cs.get_schema_file();
        if let Some(schema_file) = schema_file.as_ref() {
            debug_assert_ne!(schema_file.get_file_id(), 0);
            // `schema_files` is used as a cache during preparation.
            self.schema_files
                .insert(schema_file.get_file_id(), schema_file.clone());
        }
        builder.set_schema(
            cs.get_schema_version(),
            cs.get_restore_version(),
            schema_file,
        );
        builder.set_unloaded_tbls(cs.unloaded_tables);
        shard.set_data(builder.build());
        shard
    }

    pub fn ingest(&self, cs: ChangeSet, active: bool) -> Result<()> {
        let shard = Arc::new(self.new_shard_from_change_set(cs));
        shard.set_active(active);
        // A collector can observe the new version as soon as it is published.
        shard.refresh_states();
        self.insert_keyspace_shard(shard.keyspace_id, shard.id);
        let shards = self.shards.pin();
        shards.update_or_insert(shard.id, |old| {
            let mut old_mem_tbls = old.get_data().mem_tbls.clone();
            let old_total_seq = old.get_write_sequence() + old.get_meta_sequence();
            let new_total_seq = shard.get_write_sequence() + shard.get_meta_sequence();
            // It's possible that the new version shard has the same write_sequence and meta
            // sequence, so we need to compare shard version first.
            if shard.ver > old.ver || new_total_seq > old_total_seq {
                for mem_tbl in old_mem_tbls.drain(..) {
                    self.send_free_mem_msg(FreeMemMsg::FreeMem(mem_tbl));
                }
                shard.clone()
            } else {
                info!(
                        "ingest shard {} found old shard {} already exists with higher or equal sequence, skip insert",
                        shard.tag(), old.tag();
                        "new_write_seq" => shard.get_write_sequence(),
                        "new_meta_seq" => shard.get_meta_sequence(),
                        "old_write_seq" => old.get_write_sequence(),
                        "old_meta_seq" => old.get_meta_sequence(),
                    );
                old.clone()
            }
        }, shard.clone());
        fail_point!("after_ingest_shard_publish");
        self.schedule_shard_compactions(&shard);
        Ok(())
    }

    /// Returns a snapshot after requiring its encryption key to be ready.
    ///
    /// This unchecked legacy API panics if the key cannot be made ready. New
    /// callers should prefer [`Self::try_get_snap_access`] so they can
    /// return an error instead; existing callers will be migrated gradually.
    pub fn get_snap_access(&self, id: u64) -> Option<SnapAccess> {
        self.get_shard(id).map(|shard| shard.new_snap_access())
    }

    /// Returns a snapshot for the specified shard version after requiring its
    /// encryption key to be ready.
    ///
    /// This try API returns encryption-key readiness failures to the caller
    /// instead of panicking.
    pub fn try_get_snap_access(&self, id: u64, ver: u64) -> Result<Option<SnapAccess>> {
        self.try_get_snap_access_inner(id, Some(ver), None)
    }

    /// Captures a local read snapshot with the engine's value cache. CDC has
    /// already checked the region epoch and passes no shard version.
    pub fn try_get_read_snapshot(&self, id: u64, ver: Option<u64>) -> Result<Option<SnapAccess>> {
        self.try_get_snap_access_inner(id, ver, self.value_cache.as_ref())
    }

    fn try_get_snap_access_inner(
        &self,
        id: u64,
        ver: Option<u64>,
        value_cache: Option<&ValueCache>,
    ) -> Result<Option<SnapAccess>> {
        let Some(shard) = self.get_shard(id) else {
            return Ok(None);
        };
        if ver.is_some_and(|ver| shard.ver != ver) {
            return Ok(None);
        }
        SnapAccess::new_with_value_cache(&shard, value_cache.cloned()).map(Some)
    }

    pub fn get_shard(&self, id: u64) -> Option<Arc<Shard>> {
        let shards = self.shards.pin();
        shards.get(&id).cloned()
    }

    /// Get all levels' files metadata for a specific CF for testing.
    /// Returns a vector indexed by level (1-based), each containing files:
    /// (file_id, smallest_key, biggest_key). Index 0 is reserved for L0
    /// (not used in current implementation), index 1 for L1, etc.
    #[cfg(any(test, feature = "testexport"))]
    pub fn get_cf_levels_files(
        &self,
        shard_id: u64,
        cf: usize,
    ) -> Vec<Vec<(u64, bytes::Bytes, bytes::Bytes)>> {
        let shard = self.get_shard(shard_id).unwrap();
        let shard_cf = &shard.data.rl().cfs[cf];
        // Allocate space for all levels (levels are 1-indexed, so we need max_level + 1
        // slots)
        let max_level = shard_cf.levels.iter().map(|lh| lh.level).max().unwrap_or(0);
        let mut levels_files = vec![vec![]; max_level + 1];

        for level_handler in &shard_cf.levels {
            let files: Vec<_> = level_handler
                .tables
                .iter()
                .map(|tbl| {
                    let smallest = tbl.smallest().to_vec();
                    let biggest = tbl.biggest().to_vec();
                    (
                        tbl.id(),
                        bytes::Bytes::from(smallest),
                        bytes::Bytes::from(biggest),
                    )
                })
                .collect();

            levels_files[level_handler.level] = files;
        }

        levels_files
    }

    /// Iterate over shards.
    pub fn shards(&self) -> impl Iterator<Item = Arc<Shard>> + '_ {
        let ids = self.get_all_shard_id_vers();
        ids.into_iter().filter_map(move |iv| self.get_shard(iv.id))
    }

    /// Returns the number of loaded shards.
    #[inline]
    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }

    pub fn get_shard_with_ver(&self, shard_id: u64, shard_ver: u64) -> Result<Arc<Shard>> {
        let shard = self.get_shard(shard_id).ok_or(Error::ShardNotFound)?;
        if shard.ver != shard_ver {
            warn!(
                "shard {} version not match, request {}",
                shard.tag(),
                shard_ver,
            );
            return Err(Error::ShardNotMatch);
        }
        Ok(shard)
    }

    pub fn remove_shard(&self, shard_id: u64) -> bool {
        if let Some(shard) = self.retire_shard(shard_id) {
            if let Some(shards) = self.keyspace_shard_ids(shard.keyspace_id) {
                shards.wl().remove(&shard_id);
            }

            self.encryption_key_manager
                .deregister_current_key_for_shard(shard_id);
            return true;
        }
        false
    }

    pub fn remove_keyspace_shards(&self, keyspace_id: u32) -> Option<Vec<u64>> {
        let (_, shards) = self.keyspace_shards.remove(&keyspace_id)?;
        let shard_ids: Vec<u64> = shards.rl().iter().copied().collect();

        for shard_id in &shard_ids {
            self.retire_shard(*shard_id);
        }
        Some(shard_ids)
    }

    // Publish removal and its snapshot atomically relative to the GC drain.
    fn retire_shard(&self, shard_id: u64) -> Option<Arc<Shard>> {
        let mut retired = self.retired_files.lock().unwrap();
        let shard = self.shards.pin().remove(&shard_id).cloned()?;
        fail_point!("after_remove_shard_before_retire_files");
        let was_empty = retired.shards.is_empty();
        // ShardData is an Arc clone; file enumeration and object destruction
        // happen on the GC worker after it releases this lock.
        let data = shard.get_data();
        // Each memtable reads local counters and cached txn sizes; no file walk.
        let bytes = data.mem_tbls.iter().map(|table| table.memory_usage()).sum();
        let memory = retired.memory_usage.charge(bytes);
        retired.shards.push_back(RetiredShard {
            at: Instant::now_coarse(),
            data,
            _memory: memory,
        });
        if was_empty {
            retired.notify();
        }
        Some(shard)
    }

    /// Installs the single GC worker's nonblocking notification callback.
    /// Called under the retirement mutex; the callback must not call the
    /// engine. Also wakes the worker for snapshots retired before worker
    /// startup.
    pub fn set_retired_file_notifier(&self, notify: impl Fn() + Send + Sync + 'static) {
        let mut retired = self.retired_files.lock().unwrap();
        retired.notify = Some(Box::new(notify));
        retired.notify();
    }

    /// Takes the pending snapshots, enumerating IDs lazily outside the mutex.
    /// The single GC worker must retain the returned IDs for the grace period.
    /// Full GC must collect live files before calling this to cover concurrent
    /// removal. Each snapshot is released as its IDs are enumerated.
    pub fn take_retired_file_ids(&self) -> impl Iterator<Item = (Instant, Box<[u64]>)> {
        let shards = std::mem::take(&mut self.retired_files.lock().unwrap().shards);
        shards.into_iter().map(|retired| {
            fail_point!("before_enumerate_retired_shard");
            let ids = retired
                .data
                .get_all_files_with_type()
                .into_iter()
                .map(|(_, id)| id)
                .collect();
            // Drop the snapshot and token together after enumeration, or when
            // an unconsumed iterator is dropped.
            (retired.at, ids)
        })
    }

    pub fn insert_shard(&self, shard: Arc<Shard>) -> Option<Arc<Shard>> {
        let shard_id = shard.id;
        let keyspace_id = shard.keyspace_id;
        self.insert_keyspace_shard(keyspace_id, shard_id);
        let shards = self.shards.pin();
        let old_shard = shards.insert(shard_id, shard).cloned();
        drop(shards);
        if let Some(old_shard) = &old_shard {
            if old_shard.keyspace_id != keyspace_id {
                if let Some(shards) = self.keyspace_shard_ids(old_shard.keyspace_id) {
                    shards.wl().remove(&shard_id);
                }
            }
        }
        old_shard
    }

    pub fn insert_shard_and_refresh(&self, shard: Arc<Shard>) {
        // Refresh states before insert. Otherwise, Peer::update_buckets will get
        // incorrect estimated size.
        // Ref: https://github.com/tidbcloud/cloud-storage-engine/issues/4769
        shard.refresh_states();
        self.insert_shard(shard.clone());
        // Trigger compact after insert. Otherwise, compaction may fail to get the new
        // shard.
        self.try_trigger_compact(&shard);
    }

    // `insert_keyspace_shard` is used by `insert_shard` and using entry to insert
    // shard in `split` and `ingest`.
    pub fn insert_keyspace_shard(&self, keyspace_id: u32, shard_id: u64) {
        let shards = match self.keyspace_shard_ids(keyspace_id) {
            Some(shards) => shards,
            None => self.keyspace_shards.entry(keyspace_id).or_default().clone(),
        };
        shards.wl().insert(shard_id);
    }

    /// Returns a snapshot of the shard IDs of the keyspace.
    pub fn get_keyspace_shards(&self, keyspace_id: u32) -> Option<Vec<u64>> {
        let shards = self.keyspace_shard_ids(keyspace_id)?;
        let shard_ids = shards.rl().iter().copied().collect();
        Some(shard_ids)
    }

    /// Clones the keyspace entry so the map lock is released before the
    /// keyspace lock is taken.
    fn keyspace_shard_ids(&self, keyspace_id: u32) -> Option<Arc<KeyspaceShardIds>> {
        self.keyspace_shards
            .get(&keyspace_id)
            .map(|r| r.value().clone())
    }

    pub fn get_files_in_blacklist(&self) -> Arc<HashSet<u64>> {
        self.files_in_blacklist.clone()
    }

    pub fn size(&self) -> u64 {
        let shards = self.shards.pin();
        shards
            .iter()
            .map(|(_, v)| v.estimated_size.load(Ordering::Relaxed) + 1)
            .reduce(|x, y| x + y)
            .unwrap_or(0)
    }

    pub(crate) fn trigger_flush(&self, shard: &Shard) -> Result<()> {
        if !shard.is_active() {
            return Ok(());
        }
        if !shard.get_initial_flushed() {
            return self.trigger_initial_flush(shard);
        }
        let data = shard.get_data();
        let mut mem_tbls = data.mem_tbls.clone();
        let mut tasks = Vec::with_capacity(mem_tbls.len() - 1);
        let block_format = self.opts.block_format();
        while let Some(mem_tbl) = mem_tbls.pop() {
            // writable mem-table's version is 0.
            if mem_tbl.get_snap_version().is_not_zero() {
                tasks.push(FlushTask::new_normal(shard, mem_tbl, block_format));
            }
        }
        if !tasks.is_empty() {
            // Send all flush tasks in one message to avoid interleaving with clear.
            // See https://github.com/tidbcloud/cloud-storage-engine/issues/1764.
            self.send_flush_msg(FlushMsg::Tasks(tasks));
        }
        Ok(())
    }

    fn trigger_initial_flush(&self, shard: &Shard) -> Result<()> {
        let mut mem_tbls = vec![];
        let data = shard.get_data();
        if !data.unloaded_tbls.is_empty() {
            let msg = format!(
                "{} trigger_initial_flush: shard has unloaded tables",
                shard.tag()
            );
            error!("{}", msg; "unloaded_tables" => ?data.unloaded_tbls.keys());
            return Err(box_err!("{}", msg));
        }
        // A newly split shard's meta_sequence is an in-mem state until initial flush.
        let data_sequence = shard.get_meta_sequence();
        let base_version = shard.get_base_version();
        let snap_version = SnapVersion::new(base_version, data_sequence);
        let mut max_ts = shard.get_sst_max_ts();
        let mut properties: Option<kvenginepb::Properties> = None;
        for mem_tbl in &data.mem_tbls.as_slice()[1..] {
            debug!(
                "trigger initial flush check mem table snap version {}, size {}",
                mem_tbl.get_snap_version(),
                mem_tbl.size(),
            );
            if mem_tbl.get_snap_version() <= snap_version {
                if properties.is_none() {
                    // To persist properties of first mem-table.
                    properties = Some(mem_tbl.get_properties().unwrap_or_default());
                    info!("{} trigger_initial_flush with properties", shard.tag();
                        "props" => ?properties,
                        "data_seq" => data_sequence,
                        "base_ver" => base_version);
                }
                if mem_tbl.has_data_in_bound(shard.data_bound())? {
                    max_ts = std::cmp::max(max_ts, mem_tbl.data_max_ts());
                    mem_tbls.push(mem_tbl.clone());
                }
            }
        }
        let columnar_table_ids = data.columnar_table_ids.clone();
        let block_format = self.opts.block_format();
        self.send_flush_msg(FlushMsg::Tasks(vec![FlushTask::new_initial(
            shard,
            InitialFlush {
                mem_tbls,
                base_version,
                data_sequence,
                shard_data: data,
                columnar_table_ids,
                max_ts,
                properties,
            },
            block_format,
        )]));
        Ok(())
    }

    /// Returns an owned LSM layout for legacy ingest level selection.
    ///
    /// Raft preprocess updates `ShardMeta` before the asynchronous apply path
    /// installs the corresponding tables in `ShardData`. Once apply reaches
    /// the metadata snapshot, use one current `ShardData` snapshot for both L0
    /// and L1+ so a later compaction cannot mix two different layouts.
    fn wait_for_legacy_ingest_l0_apply(
        &self,
        shard_id: u64,
        shard_ver: u64,
        meta: &ShardMeta,
        timeout: Duration,
    ) -> Result<(Arc<Shard>, LegacyIngestLevelSnapshot)> {
        let wait_start = Instant::now_coarse();
        let mut logged_wait = false;
        loop {
            let shard = self.get_shard_with_ver(shard_id, shard_ver)?;
            // apply_change_set installs ShardData before publishing meta_seq.
            // Read the sequence first so an observed sequence at or beyond
            // `meta.seq` guarantees that this later snapshot includes that
            // apply boundary.
            let applied_meta_seq = shard.get_meta_sequence();
            if applied_meta_seq >= meta.seq {
                let shard_data = shard.get_data();
                let level_snapshot = LegacyIngestLevelSnapshot::from_shard_data(&shard_data);
                return Ok((shard, level_snapshot));
            }

            if wait_start.saturating_elapsed() >= timeout {
                warn!(
                    "{} legacy ingest L0 apply wait timed out, fall back to ShardMeta ranges",
                    shard.tag();
                    "timeout" => ?timeout,
                    "shard_meta_seq" => applied_meta_seq,
                    "expected_meta_seq" => meta.seq,
                );
                return Ok((shard, LegacyIngestLevelSnapshot::from_shard_meta(meta)));
            }

            if !logged_wait {
                info!(
                    "{} wait for legacy ingest L0 flush apply",
                    shard.tag();
                    "shard_meta_seq" => applied_meta_seq,
                    "expected_meta_seq" => meta.seq,
                );
                logged_wait = true;
            }
            thread::sleep(LEGACY_INGEST_L0_APPLY_WAIT_INTERVAL);
        }
    }

    /// Build engine SSTs for the restore path that ingests legacy `RocksDB`
    /// data (sole caller: `convert_sst`). The source writes one version per
    /// user key, so finishing an SST purely by size never splits a key across
    /// files — file-level GC compaction depends on this, since it drops a
    /// single same-level file's reclaimable data without a boundary check.
    pub fn build_ingest_files(
        &self,
        shard_id: u64,
        shard_ver: u64,
        iter: &mut dyn table::Iterator,
        ingest_id: Vec<u8>,
        meta: ShardMeta,
        block_format: BlockFormat,
    ) -> Result<kvenginepb::ChangeSet> {
        let (shard, level_snapshot) = self.wait_for_legacy_ingest_l0_apply(
            shard_id,
            shard_ver,
            &meta,
            LEGACY_INGEST_L0_APPLY_WAIT_TIMEOUT,
        )?;
        let snap_version = shard.load_mem_table_snap_version();
        let mut cs = new_change_set(shard_id, shard_ver);
        let ingest_files = cs.mut_ingest_files();
        ingest_files
            .mut_properties()
            .mut_keys()
            .push(INGEST_ID_KEY.to_string());
        ingest_files.mut_properties().mut_values().push(ingest_id);
        let opts = dfs::Options::default().with_shard(shard_id, shard_ver);
        let (tx, rx) = tikv_util::mpsc::unbounded();
        let mut tbl_cnt = 0;
        let block_size = self.opts.table_builder_options.block_size;
        let max_table_size = self.opts.table_builder_options.max_table_size;
        let zstd_compression_lvl = self.opts.table_builder_options.compression_lvl;
        let checksum_type = self.comp_client.checksum_type;
        let mut builder = FormatBuilder::new(
            block_format,
            0,
            block_size,
            ZSTD_COMPRESSION,
            zstd_compression_lvl,
            checksum_type,
            shard.try_get_encryption_key()?,
        );
        let mut fids = vec![];

        for (id, smallest, biggest, table_meta_off) in meta.get_blob_files() {
            let blob_create =
                new_blob_create_pb(id, smallest.to_vec(), biggest.to_vec(), table_meta_off);
            warn!("ingest blob file: {}, {:?}, {:?}", id, smallest, biggest);
            ingest_files.mut_blob_creates().push(blob_create);
        }

        // Tracks the previous output SST's biggest user key, to assert the cut
        // never splits a key's versions across two files (see fn doc).
        #[cfg(debug_assertions)]
        let mut prev_file_biggest: Option<Vec<u8>> = None;
        iter.rewind()?;
        while iter.valid() {
            if fids.is_empty() {
                fids = self.id_allocator.alloc_id(10)?;
            }
            let id = fids.pop().unwrap();
            builder.reset(id);
            while iter.valid() {
                builder.add(iter.key(), &iter.value(), None)?;
                iter.next()?;
                // Cut by size only — safe because the source is single-version
                // per key (see fn doc); a cut never splits a key's versions.
                if builder.estimated_size() > max_table_size || !iter.valid() {
                    info!("builder estimated_size {}", builder.estimated_size());
                    let mut buf = Vec::with_capacity(builder.estimated_size());
                    let res = builder.finish(0, &mut buf)?;
                    #[cfg(debug_assertions)]
                    {
                        debug_assert!(
                            prev_file_biggest.as_deref() != Some(res.smallest.as_slice()),
                            "a user key's versions must not span two output SSTs"
                        );
                        prev_file_biggest = Some(res.biggest.clone());
                    }
                    let level = level_snapshot.get_ingest_level(DataBound::new(
                        InnerKey::from_inner_buf(&res.smallest),
                        InnerKey::from_inner_buf(&res.biggest),
                        true,
                    ));
                    if level == 0 {
                        let mut offsets = vec![buf.len() as u32; NUM_CFS];
                        offsets[0] = 0;
                        for offset in offsets {
                            buf.put_u32_le(offset);
                        }
                        buf.put_u64_le(snap_version.into_inner());
                        buf.put_u32_le(NUM_CFS as u32);
                        buf.put_u32_le(MAGIC_NUMBER);
                        let l0_create =
                            new_l0_create_pb(id, res.smallest, res.biggest, buf.len() as u32);
                        ingest_files.mut_l0_creates().push(l0_create);
                    } else {
                        let tbl_create = new_table_create_pb(
                            id,
                            level,
                            0,
                            res.smallest,
                            res.biggest,
                            res.meta_offset,
                        );
                        ingest_files.mut_table_creates().push(tbl_create);
                    }
                    tbl_cnt += 1;
                    let fs = self.fs.clone();
                    let atx = tx.clone();
                    self.fs.get_runtime().spawn(async move {
                        if let Err(err) = fs.create(id, buf.into(), opts).await {
                            atx.send(Err(err)).unwrap();
                        } else {
                            atx.send(Ok(())).unwrap();
                        }
                    });
                    break;
                }
            }
        }
        let mut errs = vec![];
        for _ in 0..tbl_cnt {
            if let Err(err) = rx.recv().unwrap() {
                errs.push(err)
            }
        }
        if !errs.is_empty() {
            return Err(errs.pop().unwrap().into());
        }
        Ok(cs)
    }

    /// Attribute restored IA segments to the keyspaces of the loaded shards.
    /// Preserve all references so shared files can use spare capacity on
    /// restart.
    fn restore_ia_segment_keyspaces(&self) -> Result<()> {
        let IaCtx::Enabled(mgr, _) = &self.ia_ctx else {
            return Ok(());
        };
        if !mgr.keyspace_isolation_enabled() {
            return Ok(());
        }
        let files = self
            .get_all_shard_id_vers()
            .into_iter()
            .filter_map(|id_ver| self.get_shard(id_ver.id))
            .flat_map(|shard| {
                let keyspace_id = shard.keyspace_id;
                shard
                    .get_all_files()
                    .into_iter()
                    .map(move |id| (id, keyspace_id))
            });
        mgr.restore_segment_keyspaces(files)?;
        Ok(())
    }

    // get_all_shard_id_vers collects all the id and vers of the engine.
    // To prevent the shard change during the iteration, we iterate twice and make
    // sure there is no change during the iteration.
    // Use this method first, then get each shard by id to reduce lock contention.
    pub fn get_all_shard_id_vers(&self) -> Vec<IdVer> {
        loop {
            let id_vers = self.collect_shard_id_vers();
            let id_vers_set = HashSet::<_>::from_iter(id_vers.iter());
            let recheck = self.collect_shard_id_vers();
            if recheck.len() == id_vers_set.len()
                && recheck.iter().all(|id_ver| id_vers_set.contains(id_ver))
            {
                return id_vers;
            }
        }
    }

    // Use `get_all_shard_id_vers` first.
    pub fn collect_shard_id_vers(&self) -> Vec<IdVer> {
        let shards = self.shards.pin();
        shards
            .iter()
            .map(|(_, x)| IdVer::new(x.id, x.ver))
            .collect()
    }

    // "Safely" collects all shards of the engine.
    // To prevent missing shard newly split during the iteration, we retry until
    // no version change is observed. Split safety relies on `Engine::split`
    // inserting brand-new shard ids before it replaces the old shard id; rfstore
    // keeps that order by appending the old region last before `build_split_pb`
    // serializes the split metadata.
    // Return error when the shard set keeps changing and the retry budget is
    // exhausted.
    // Do NOT use in hot path as it's an expensive operation.
    pub fn safe_collect_all_shards(&self) -> Result<collections::HashMap<u64, Arc<Shard>>> {
        use std::collections::hash_map::Entry;

        let mut collected: collections::HashMap<u64, Arc<Shard>> = self
            .shards
            .pin()
            .iter()
            .map(|(id, shard)| (*id, shard.clone()))
            .collect();
        let mut retry_count = 0;
        'OUTER: loop {
            for (id, shard) in self.shards.pin().iter() {
                match collected.entry(*id) {
                    Entry::Occupied(mut e) => {
                        if e.get().ver != shard.ver {
                            check_safe_collect_all_shards_retry(
                                &mut retry_count,
                                *id,
                                e.get().ver,
                                shard.ver,
                            )?;
                            e.insert(shard.clone());
                            continue 'OUTER;
                        }
                    }
                    Entry::Vacant(e) => {
                        e.insert(shard.clone());
                    }
                }
            }
            return Ok(collected);
        }
    }

    // get shards has compaction priority, return Vec<(shard_id, keyspace_id)>.
    pub fn get_pending_compaction_shards(&self) -> Vec<(u64, u32)> {
        let id_vers = self.get_all_shard_id_vers();
        id_vers
            .iter()
            .filter_map(|id_ver| {
                let shard = self.get_shard(id_ver.id)?;
                let priority = shard.compaction_priority.rl();
                if priority.is_none() {
                    return None;
                }
                Some((id_ver.id, shard.keyspace_id))
            })
            .collect()
    }

    pub fn unblock_keyspace_compaction(&self) {
        self.send_compact_msg(CompactMsg::UnblockKeyspace);
    }

    // Track pending (newly created) files from a changeset that have been
    // preprocessed but not yet applied. This helps prevent mistakenly deleting
    // files that are still being processed.
    //
    // Note: Some old files may also be tracked (e.g., files that are moved down
    // during compaction), but it's harmless —— no correctness or performance
    // affects.
    pub fn track_unapplied_pending_files(
        &self,
        shard_id: u64,
        seq: u64,
        file_type: PendingFileType,
        file_ids: &HashMap<u64, FileMeta>,
    ) {
        if file_ids.is_empty() {
            return;
        }

        let Some(shard) = self.get_shard(shard_id) else {
            // Shard may not exist due to concurrent operations (e.g., region split/merge/
            // destroy happened after prepare_change_set started but before we reach here).
            // This is safe to ignore - the subsequent apply_change_set will fail with
            // ShardNotFound, which is the expected behavior for destroyed regions.
            return;
        };
        let mut pending_files = shard.unapplied_pending_files.lock().unwrap();
        pending_files.insert(
            seq,
            PendingFileInfo {
                file_type,
                file_ids: file_ids.keys().cloned().collect(),
            },
        );
    }

    // Similar to track_unapplied_pending_files, but used to track txn files.
    pub fn track_unapplied_pending_files_txn_file(
        &self,
        shard_id: u64,
        seq: u64,
        file_type: PendingFileType,
        file_ids: Vec<u64>,
    ) {
        if file_ids.is_empty() {
            return;
        }

        let Some(shard) = self.get_shard(shard_id) else {
            // Safe to ignore if shard doesn't exist. See track_unapplied_pending_files
            // for detailed explanation.
            return;
        };
        let mut pending_files = shard.unapplied_pending_files.lock().unwrap();
        pending_files.insert(
            seq,
            PendingFileInfo {
                file_type,
                file_ids,
            },
        );
    }

    // Cleanup unapplied pending files
    pub fn cleanup_unapplied_pending_files(
        &self,
        shard: &Shard,
        seq: u64,
        file_type: PendingFileType,
    ) {
        let mut pending_files = shard.unapplied_pending_files.lock().unwrap();
        if pending_files.is_empty() {
            return;
        }
        fail_point!("before_cleanup_unapplied_pending_files", |_| {});

        pending_files.retain(|s, info| {
            let keep = *s > seq || info.file_type != file_type;
            if !keep {
                debug!(
                    "cleanup unapplied pending files: seq {} -> files: {:?}",
                    s, info.file_ids
                );
            }
            keep
        });
    }

    // meta_committed should be called when a change set is committed in the raft
    // group.
    // Return `None` when the shard is not found.
    pub fn meta_committed(&self, cs: &kvenginepb::ChangeSet, rejected: bool) -> Option<()> {
        if cs.has_flush() || cs.has_initial_flush() {
            if rejected {
                self.send_flush_msg(FlushMsg::Clear(cs.shard_id));
                let shard = self.get_shard(cs.shard_id)?;
                if let Err(err) = self.trigger_flush(&shard) {
                    warn!("{} trigger_flush error: {:?}", shard.tag(), err);
                }
            } else {
                let snap_version = change_set_snap_version(cs);
                let id_ver = IdVer::new(cs.shard_id, cs.shard_ver);
                self.send_flush_msg(FlushMsg::Committed((id_ver, snap_version)));
            }
        }
        if rejected
            && (cs.has_compaction()
                || cs.has_destroy_range()
                || cs.has_truncate_ts()
                || cs.has_trim_over_bound()
                || cs.has_major_compaction()
                || cs.has_columnar_compaction()
                || cs.has_update_vector_index()
                || cs.has_fts_update())
        {
            // This compaction may be conflicted with initial flush, so we have to trigger
            // next compaction if needed.
            let shard = self.get_shard(cs.shard_id)?;
            if crate::meta::is_columnar_l2_gc(cs.get_columnar_compaction()) {
                // Replicated entries lack the task ID. The local proposal
                // callback releases the matching GC on rejection.
                return Some(());
            }
            shard.set_compacting(false);
            // Notify the compaction runner otherwise the shard can't be compacted any more.
            self.send_compact_msg(CompactMsg::Applied(IdVer::new(cs.shard_id, cs.shard_ver)));
            self.refresh_shard_states(&shard);
        }
        Some(())
    }

    /// Release only the matching attempt and proposal phase. Fence failures
    /// schedule a refresh on the apply thread.
    pub fn reject_pending_columnar_gc(&self, id_ver: IdVer, task_id: u64, proposed: bool) -> bool {
        let Ok(shard) = self.get_shard_with_ver(id_ver.id, id_ver.ver) else {
            return false;
        };
        let released = shard.take_pending_columnar_gc(task_id, proposed, || {
            shard.set_compacting(false);
            self.send_compact_msg(CompactMsg::Applied(id_ver));
        });
        if released && proposed {
            self.refresh_shard_states(&shard);
        }
        released
    }

    pub fn set_shard_active(&self, shard_id: u64, active: bool) {
        if let Some(shard) = self.get_shard(shard_id) {
            info!("shard {} set active {}", shard.tag(), active);
            shard.set_active(active);

            // Shard will become active from a previous active state, without an inactive
            // state in between. So always clear the flags.
            shard.set_pending_columnar_gc(None);
            shard.set_compacting(false);
            self.send_flush_msg(FlushMsg::Clear(shard_id));
            self.send_compact_msg(CompactMsg::Clear(IdVer::new(shard.id, shard.ver)));

            if active {
                self.refresh_shard_states(&shard);
                if let Err(err) = self.trigger_flush(&shard) {
                    warn!("{} trigger_flush error: {:?}", shard.tag(), err);
                }
            }
        }
    }

    pub fn refresh_shard_states(&self, shard: &Shard) {
        shard.refresh_states();
        self.schedule_shard_compactions(shard);
    }

    // Publish the shard before scheduling work that looks it up by ID.
    pub(crate) fn schedule_shard_compactions(&self, shard: &Shard) {
        self.schedule_blob_inline_compaction(shard);
        self.try_trigger_compact(shard);
    }

    /// Queue eligible work using the priority already published by the shard.
    pub fn try_trigger_compact(&self, shard: &Shard) {
        fail::fail_point!("before_engine_trigger_compact", |_| ());
        if shard.ready_to_compact()
            && shard.get_compaction_priority().is_some_and(|pri| {
                !matches!(pri, CompactionPriority::ColumnarMajor { .. })
                    || self.opts.build_columnar()
            })
        {
            self.trigger_compact(shard.id_ver());
        }
    }

    /// Replace the configured route used for subsequent compaction attempts.
    pub fn set_remote_compactor_addr(&self, url: String) {
        if self.comp_client.set_configured_compactor(url) {
            self.send_compact_msg(CompactMsg::RouteChanged);
        }
    }

    /// Register an independent endpoint for remote compaction.
    pub fn register_remote_compactor(&self, url: String) {
        if self.comp_client.add_remote_compactor(url) {
            self.send_compact_msg(CompactMsg::RouteChanged);
        }
    }

    /// Remove a worker registration and reschedule work using the remaining
    /// routes.
    pub fn deregister_remote_compactor(&self, url: &str) {
        if self.comp_client.remove_registered_compactor(url) {
            self.send_compact_msg(CompactMsg::RouteChanged);
        }
    }

    /// Get the compacting status of a shard.
    /// Returns None if shard not found, otherwise returns the compacting
    /// status.
    #[cfg(any(test, feature = "testexport"))]
    pub fn is_shard_compacting(&self, shard_id: u64) -> Option<bool> {
        self.get_shard(shard_id).map(|shard| shard.is_compacting())
    }

    pub fn trigger_compact(&self, id_ver: IdVer) {
        self.send_compact_msg(CompactMsg::Compact(id_ver));
    }

    #[inline]
    pub fn pause_compaction(&self, id_ver: IdVer, seq: u64) {
        self.send_compact_msg(CompactMsg::Pause { id_ver, seq });
    }

    pub fn get_cache_size(&self) -> u64 {
        self.cache.weighted_size()
    }

    // lock_file is used to prevent race between local file gc and
    // prepare_change_set.
    pub fn lock_file(&self, file_id: u64) -> MutexGuard<'_, ()> {
        let idx = file_id as usize % FILE_LOCK_SLOTS;
        self.file_locks[idx].lock().unwrap()
    }

    pub(crate) fn send_compact_msg(&self, msg: CompactMsg) {
        if self.opts.for_restore {
            return;
        }
        if let Err(e) = self.compact_tx.send(msg) {
            assert!(self.shutting_down.load(Ordering::Acquire));
            info!(
                "Engine {} is shutting down, cannot send compact msg {:?}",
                self.get_engine_id(),
                e
            );
        }
    }

    pub(crate) fn send_flush_msg(&self, msg: FlushMsg) {
        if let Err(e) = self.flush_tx.send(msg) {
            assert!(self.shutting_down.load(Ordering::Acquire));
            info!(
                "Engine {} is shutting down, cannot send flush msg {:?}",
                self.get_engine_id(),
                e
            );
        }
    }

    pub(crate) fn send_free_mem_msg(&self, msg: FreeMemMsg) {
        if let Err(e) = self.free_tx.send(msg) {
            assert!(self.shutting_down.load(Ordering::Acquire));
            info!(
                "Engine {} is shutting down, cannot send free mem msg {:?}",
                self.get_engine_id(),
                e
            );
        }
    }

    pub fn get_master_key(&self) -> MasterKey {
        self.master_key.clone()
    }

    pub fn get_dfs(&self) -> Arc<dyn dfs::Dfs> {
        self.fs.clone()
    }

    pub fn get_encryption_key_manager(&self) -> Arc<EncryptionKeyManager> {
        self.encryption_key_manager.clone()
    }

    pub fn is_ia_enabled(&self) -> bool {
        self.ia_ctx.is_enabled()
    }

    pub fn ia_ctx(&self) -> &IaCtx {
        &self.ia_ctx
    }

    /// Returns the per-store limiter used by storage-class transition
    /// materialization.
    pub fn transition_limiter(&self) -> crate::ia::transition::TransitionLimiter {
        self.ia_ctx.transition_limiter()
    }

    pub fn get_txn_chunk_manager(&self) -> TxnChunkManager {
        self.txn_chunk_mgr.clone()
    }

    pub fn get_keyspace_config(&self, keyspace_id: u32) -> Option<&PerKeyspaceConfig> {
        self.per_keyspace_configs.get(&keyspace_id)
    }

    /// Returns the kvengine available disk space recorded by the latest store
    /// usage update.
    pub fn available_space(&self) -> u64 {
        self.available_space_bytes.load(Ordering::Relaxed)
    }

    /// Checks ingest and restore admission against the latest disk statistics.
    pub fn is_low_space(&self) -> bool {
        fail::fail_point!("engine_is_low_space", |_| true);

        is_low_space(
            disk::get_disk_capacity(),
            self.available_space(),
            self.opts.low_space_threshold,
            self.opts.low_space_threshold_max,
        )
    }

    /// Returns whether kvengine local disk space is critically low.
    ///
    /// This independent guard turns true when the latest recorded available
    /// space is below 5% of capacity, without an absolute-size cap.
    pub fn is_critical_low_space(&self) -> bool {
        fail::fail_point!("engine_is_critical_low_space", |_| true);

        is_critical_low_space(disk::get_disk_capacity(), self.available_space())
    }

    pub fn set_available_space(&self, bytes: u64) {
        self.available_space_bytes.store(bytes, Ordering::Relaxed);
    }

    pub fn remove_fd_cache(&self, file_id: u64) {
        self.fd_cache.remove(file_id);
    }

    pub fn remove_schema_file(&self, file_id: u64) {
        self.schema_files.remove(&file_id);
    }

    fn add_worker_handle(&self, handle: thread::JoinHandle<()>) {
        self.worker_handles.lock().unwrap().push(handle);
    }

    fn join_workers(&self) {
        let handles = self
            .worker_handles
            .lock()
            .unwrap()
            .drain(..)
            .collect::<Vec<_>>();
        for handle in handles {
            if let Err(e) = handle.join() {
                warn!("Failed to join worker thread: {:?}", e);
            }
        }
    }
}

#[derive(Copy, Clone, Default)]
pub struct ShardTag {
    pub engine_id: u64,
    pub id_ver: IdVer,
}

impl ShardTag {
    pub fn new(engine_id: u64, id_ver: IdVer) -> Self {
        Self { engine_id, id_ver }
    }

    pub fn from_comp_req(req: &CompactionRequest) -> Self {
        Self {
            engine_id: req.engine_id,
            id_ver: IdVer::new(req.shard_id, req.shard_ver),
        }
    }

    // Get `engine_id` from first peer when it is None.
    pub fn from_region(engine_id: Option<u64>, region: &kvproto::metapb::Region) -> Self {
        let engine_id = engine_id.unwrap_or_else(|| {
            region
                .get_peers()
                .first()
                .map(|p| p.store_id)
                .unwrap_or_default()
        });
        Self::new(
            engine_id,
            IdVer::new(region.id, region.get_region_epoch().version),
        )
    }

    pub fn with_region_version(mut self, region_ver: u64) -> Self {
        self.id_ver.ver = region_ver;
        self
    }

    pub fn from_pb_ctx(ctx: &kvproto::kvrpcpb::Context) -> Self {
        Self::new(
            ctx.get_peer().store_id,
            IdVer::new(ctx.region_id, ctx.get_region_epoch().version),
        )
    }
}

impl Display for ShardTag {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}:{}:{}",
            self.engine_id, self.id_ver.id, self.id_ver.ver
        )
    }
}

impl Debug for ShardTag {
    #[inline]
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct IdVer {
    pub id: u64,
    pub ver: u64,
}

impl fmt::Display for IdVer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.id, self.ver)
    }
}

impl IdVer {
    pub fn new(id: u64, ver: u64) -> Self {
        Self { id, ver }
    }

    pub fn from_change_set(cs: &kvenginepb::ChangeSet) -> Self {
        Self::new(cs.shard_id, cs.shard_ver)
    }
}

pub fn new_sst_filename(file_id: u64) -> PathBuf {
    PathBuf::from(format!("{:016x}.sst", file_id))
}

pub fn new_tmp_filename(file_id: u64, tmp_id: u64) -> PathBuf {
    PathBuf::from(format!("{:016x}.{}.tmp", file_id, tmp_id))
}

pub fn new_blob_filename(file_id: u64) -> PathBuf {
    PathBuf::from(format!("{:016x}{}", file_id, BLOB_FILE_SUFFIX))
}

pub fn new_encryption_dict_filename(file_id: u64) -> PathBuf {
    PathBuf::from(format!("{:016x}.encdict", file_id))
}

pub fn new_schema_filename(file_id: u64) -> PathBuf {
    PathBuf::from(format!("{:016x}.schema", file_id))
}

pub fn new_columnar_filename(file_id: u64) -> PathBuf {
    PathBuf::from(format!("{:016x}.col", file_id))
}

pub fn new_vector_index_filename(file_id: u64) -> PathBuf {
    PathBuf::from(format!("{:016x}.vec", file_id))
}

pub fn new_fts_packed_filename(file_id: u64) -> PathBuf {
    PathBuf::from(format!("{:016x}.ftspack", file_id))
}

pub fn new_fts_dedicated_filename(file_id: u64) -> PathBuf {
    PathBuf::from(format!("{:016x}.ftsded", file_id))
}

/// Parse file_id from path by parsing the filename.
///
/// This function attempts to parse file_id from various file types:
/// - SST files: `{file_id}.sst`
/// - Blob files: `{file_id}.blob`
/// - Columnar files: `{file_id}.col`
/// - Schema files: `{file_id}.schema`
/// - Vector index files: `{file_id}.vec`
/// - Txn chunk files: `{file_id}.txn`
/// - Tmp files: `{file_id}.tmp` or `{chunk_id}.{tmp_id}.tmp` (for txn chunks)
///
/// Returns None if the file_id cannot be parsed (e.g., for importer files).
/// Importer files use a different format
/// `{uuid}_{region_id}_{conf_ver}_{version}_{cf}.sst`
///
/// Note: For files created by kvengine, the format is guaranteed to be
/// `{:016x}.{suffix}`, but this function gracefully handles unexpected files by
/// returning None instead of panicking.
pub fn parse_file_id_from_path(path: &std::path::Path) -> Option<u64> {
    let filename = path.file_name()?.to_str()?;

    // Try txn chunk parsing for .txn and .tmp files
    if filename.ends_with(TXN_FILE_SUFFIX) || filename.ends_with(TEMP_FILE_SUFFIX) {
        if let Some(id) = parse_txn_chunk_id(filename) {
            return Some(id);
        }
    }

    // Try SST-specific parser
    if filename.ends_with(SST_FILE_SUFFIX) {
        if let Ok(id) = parse_file_id(path) {
            return Some(id);
        }
    }

    // Try generic suffix parsing for remaining types
    // Note: TEMP_FILE_SUFFIX is already handled above, so we don't include it here
    [
        BLOB_FILE_SUFFIX,
        COLUMNAR_FILE_SUFFIX,
        VECTOR_INDEX_FILE_SUFFIX,
        SCHEMA_FILE_SUFFIX,
    ]
    .iter()
    .find(|&&suffix| filename.ends_with(suffix))
    .and_then(|&suffix| parse_file_id_from_suffix(path, suffix))
}

/// Parse file id from file name with a given suffix.
///
/// Filename format: `{file_id}.{suffix}` where file_id is hex-encoded
/// (typically 16 chars).
///
/// Returns None if the file_id cannot be parsed.
fn parse_file_id_from_suffix(path: &std::path::Path, suffix: &str) -> Option<u64> {
    let name = path.file_name()?.to_str()?;

    if !name.ends_with(suffix) {
        return None;
    }

    let digit_part = &name[..name.len() - suffix.len()];
    u64::from_str_radix(digit_part, 16).ok()
}

const FREE_MEM_RECV_TIMEOUT: Duration = Duration::from_secs(5);

// pub for testing.
pub enum FreeMemMsg {
    /// Free CfTable
    FreeMem(CfTable),
    /// Stop the free mem background worker
    Stop,
}

// pub for testing.
pub fn free_mem(free_rx: mpsc::Receiver<FreeMemMsg>) {
    let mut tables: collections::HashMap<*const CfTableCore, CfTable> = HashMap::default();

    fn free_table(tbl: &CfTable) {
        for txn_file in tbl.get_cf(WRITE_CF).get_txn_files() {
            txn_file.expire_ttl_cache();
        }

        ENGINE_FREE_MEM_BYTES_HISTOGRAM.observe(tbl.skip_list_size() as f64);
    }
    fn check_and_free_mem(tables: &mut collections::HashMap<*const CfTableCore, CfTable>) {
        tables.retain(|_, tbl| {
            if Arc::strong_count(&tbl.core) == 1 {
                free_table(tbl);
                return false;
            }
            true
        });
    }

    loop {
        let msg = if tables.is_empty() {
            // No tables to free, block until a message is received.
            match free_rx.recv() {
                Ok(msg) => msg,
                Err(_) => {
                    info!("Engine free mem worker channel disconnected, stopping");
                    return;
                }
            }
        } else {
            // There are tables to check, use timeout.
            match free_rx.recv_timeout(FREE_MEM_RECV_TIMEOUT) {
                Ok(msg) => msg,
                Err(RecvTimeoutError::Timeout) => {
                    check_and_free_mem(&mut tables);
                    continue;
                }
                Err(RecvTimeoutError::Disconnected) => {
                    info!("Engine free mem worker channel disconnected, stopping");
                    return;
                }
            }
        };

        match msg {
            FreeMemMsg::FreeMem(tbl) => {
                // Check the waiting tables on every message, as the timeout above may
                // never be reached. A waiting table keeps its transaction chunk files
                // on disk.
                check_and_free_mem(&mut tables);
                if Arc::strong_count(&tbl.core) == 1 {
                    free_table(&tbl);
                } else {
                    let ptr = Arc::as_ptr(&tbl.core);
                    tables.insert(ptr, tbl);
                }
            }
            FreeMemMsg::Stop => {
                drop(tables);
                info!("Engine free mem worker receive stop msg and stop now");
                return;
            }
        }
    }
}

fn create_ia_ctx(opts: Arc<Options>, fs: Arc<dyn dfs::Dfs>, meta_fd_cache: FdCache) -> IaCtx {
    if !opts.ia.disk_cap.is_zero() {
        let segment_paths = opts
            .local_dirs
            .iter()
            .map(|p| p.join("ia/segment"))
            .collect();
        for segment_path in &segment_paths {
            std::fs::create_dir_all(segment_path).unwrap();
        }
        let meta_paths = opts
            .local_dirs
            .iter()
            .map(|p| p.join("ia/meta"))
            .collect::<Vec<_>>();
        for meta_path in &meta_paths {
            std::fs::create_dir_all(meta_path).unwrap();
        }
        let opts = opts.ia.to_manager_options(segment_paths).unwrap();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .thread_name("ia")
            .build()
            .unwrap();
        let ia_mgr = IaManager::new(opts, fs, Some(meta_fd_cache), runtime.into()).unwrap();
        IaCtx::Enabled(ia_mgr, Arc::new(meta_paths))
    } else {
        IaCtx::disabled(&opts.ia)
    }
}

const SAFE_COLLECT_ALL_SHARDS_MAX_RETRIES: usize = 20;

#[inline]
fn check_safe_collect_all_shards_retry(
    retry_count: &mut usize,
    shard_id: u64,
    old_ver: u64,
    new_ver: u64,
) -> Result<()> {
    if *retry_count >= SAFE_COLLECT_ALL_SHARDS_MAX_RETRIES {
        return Err(Error::Other(box_err!(
            "safe_collect_all_shards exceeded max retries {}, shard {} version changed from {} to {}",
            SAFE_COLLECT_ALL_SHARDS_MAX_RETRIES,
            shard_id,
            old_ver,
            new_ver
        )));
    }
    *retry_count += 1;
    Ok(())
}

/// Checks ingest and restore admission using the current disk capacity.
///
/// Space is low only when it is strictly below both configured thresholds.
/// Percentage thresholds are recalculated after online expansion.
pub fn is_low_space(
    capacity: u64,
    available: u64,
    threshold: AbsoluteOrPercentSize,
    max_threshold: ReadableSize,
) -> bool {
    available < threshold.absolute(capacity).min(max_threshold.0)
}

fn is_critical_low_space(capacity: u64, available: u64) -> bool {
    if capacity == 0 {
        return false;
    }

    available * PERCENT_DENOMINATOR < capacity * CRITICAL_LOW_SPACE_AVAILABLE_PERCENT
}

/// The fields needed to resolve a watched scope's GC boundary.
pub(crate) struct WatchedGcState {
    pub is_keyspace_level_gc: bool,
    pub gc_safe_point: TimeStamp,
}

/// Startup fixes both the publisher and missing-scope read policy.
pub(crate) enum GcStatesCache {
    Watch(DashMap<u32, WatchedGcState>),
    Polling {
        states: RollingRetriever<Arc<ClusterGcStates>>,
        fallback_to_legacy: AtomicBool,
    },
}

impl GcStatesCache {
    /// Constructs the cache and read policy for the engine's lifetime.
    pub fn new(watch: bool) -> Self {
        if watch {
            Self::Watch(DashMap::new())
        } else {
            Self::Polling {
                states: RollingRetriever::new_with(|| {
                    Arc::new(ClusterGcStates::new(Default::default(), Instant::now()))
                }),
                fallback_to_legacy: AtomicBool::new(false),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[rstest::rstest]
    #[case::arena(false)]
    #[case::crossbeam(true)]
    fn test_retired_memory_token_follows_snapshot_lifetime(#[case] crossbeam: bool) {
        let (engine, _) = crate::test_engine::new_test_engine_opt_with_custom_options(
            false,
            crate::test_engine::DEF_BLOCK_SIZE,
            "",
            |opts| opts.enable_crossbeam_memtable = crossbeam,
        );
        let shard = engine.get_shard(1).unwrap();
        let table = shard.get_writable_mem_table();
        let mut batch = crate::table::memtable::WriteBatch::new();
        batch.put(InnerKey::from_inner_buf(b"key"), 0, &[], 1, b"value");
        table.get_cf(WRITE_CF).put_batch(&mut batch, None, WRITE_CF);
        let bytes = table.memory_usage();
        let usage = || {
            engine.refresh_store_memtable_pressure();
            let sampled = engine.store_limiter.pressure_snapshot().unwrap().usage;
            assert_eq!(
                sampled,
                engine.collect_store_usage_stats().mem_tables_memory_usage
            );
            sampled
        };
        assert!(bytes > 0);
        assert_eq!(usage(), bytes);

        // Removal transfers the live charge; repeated removal adds nothing.
        assert!(engine.remove_shard(1));
        assert!(!engine.remove_shard(1));
        assert_eq!(engine.collect_store_usage_stats().num_shards, 0);
        assert_eq!(usage(), bytes);
        engine.insert_shard(shard.clone());
        assert!(engine.remove_shard(1));
        assert_eq!(usage(), bytes * 2);

        // Shared snapshots keep separate charges across handoff and enumeration.
        let mut retired = engine.take_retired_file_ids();
        assert!(engine.retired_files.lock().unwrap().shards.is_empty());
        assert_eq!(usage(), bytes * 2);
        let ids = retired.next().unwrap();
        assert_eq!(usage(), bytes);

        // New arrivals and the worker-owned batch use the same counter.
        engine.insert_shard(shard);
        assert!(engine.remove_shard(1));
        assert_eq!(usage(), bytes * 2);
        drop(retired);
        assert_eq!(usage(), bytes);
        drop(engine.take_retired_file_ids());
        assert_eq!(usage(), 0);
        // Readers and enumerated IDs can outlive GC's memory charge.
        assert_eq!(table.memory_usage(), bytes);
        drop(ids);
    }

    #[test]
    fn test_retired_file_ids_capture_snapshot_and_release_after_enumeration() {
        let (engine, _) = crate::test_engine::new_test_engine();
        crate::test_engine::install_lock_cf_test_table(&engine, 9001, &[(1, b"value".to_vec())]);
        let shard = engine.get_shard(1).unwrap();
        let old_data = Arc::downgrade(&shard.get_data().core);
        let old_memtable = Arc::downgrade(&shard.get_data().get_writable_mem_table().core);
        assert!(engine.remove_shard(1));
        engine.insert_shard(shard);
        crate::test_engine::install_lock_cf_test_table(&engine, 9002, &[(1, b"new".to_vec())]);
        let shard = engine.get_shard(1).unwrap();
        let mut builder = crate::shard::ShardDataBuilder::new(shard.get_data());
        builder.set_mem_tbls(vec![CfTable::new()]);
        shard.set_data(builder.build());
        assert!(old_data.upgrade().is_some());
        assert!(old_memtable.upgrade().is_some());
        let mut retired = engine.take_retired_file_ids();
        // Draining moves the snapshot out of the shared lock without releasing it.
        assert!(old_data.upgrade().is_some());
        let (_, ids) = retired.next().unwrap();
        assert_eq!(&*ids, &[9001]);
        assert!(old_data.upgrade().is_none());
        assert!(old_memtable.upgrade().is_none());
        assert!(retired.next().is_none());
        assert!(engine.take_retired_file_ids().next().is_none());
    }

    #[test]
    fn test_ia_enabled_with_zero_mem_capacity() {
        let dir = tempfile::tempdir().unwrap();
        let mut opts = Options::default();
        opts.local_dirs = vec![dir.path().to_path_buf()];
        opts.ia.mem_cap = 0_u64.into();
        opts.ia.disk_cap = (1_u64 << 20).into();
        opts.ia.dynamic_capacity = false;
        let mut opts = Arc::new(opts);
        let fs = Arc::new(dfs::InMemFs::new());

        let ctx = create_ia_ctx(opts.clone(), fs.clone(), FdCache::new(16));
        assert!(ctx.is_enabled());
        drop(ctx);

        Arc::get_mut(&mut opts).unwrap().ia.disk_cap = 0_u64.into();
        assert!(!create_ia_ctx(opts, fs, FdCache::new(16)).is_enabled());
    }

    #[test]
    fn test_refresh_store_memtable_pressure_tracks_live_writes() {
        let (engine, _applier) = crate::test_engine::new_test_engine();
        let old_scan_started = Instant::now();
        let old_stats = engine.collect_store_usage_stats();
        engine.refresh_store_memtable_pressure();
        let before = engine.store_limiter.pressure_snapshot().unwrap();

        let mut wb = WriteBatch::new(1);
        wb.set_sequence(2);
        wb.put(WRITE_CF, b"pressure", &[1; 4096], 0, &[], 1);
        engine.write(&mut wb, &[]);
        engine.refresh_store_memtable_pressure();
        let after = engine.store_limiter.pressure_snapshot().unwrap();

        assert!(after.usage > before.usage);
        assert_eq!(
            after.usage,
            engine.collect_store_usage_stats().mem_tables_memory_usage
        );
        // The test engine deliberately disables enforcement. Refreshing its
        // source observation must not silently turn throttling on.
        assert!(after.speed_limit.is_infinite());
        assert!(!engine.store_limiter.enabled());

        // Reproduce the slow statistics task publishing its old memory sample
        // after a newer foreground refresh. Its scan time must stay attached.
        engine.update_memtables_usage(old_stats.mem_tables_memory_usage, old_scan_started);
        let retained = engine.store_limiter.pressure_snapshot().unwrap();
        assert_eq!(retained.usage, after.usage);
        assert_eq!(retained.observed_at, after.observed_at);
    }

    #[test]
    fn test_refresh_store_memtable_pressure_skips_busy_shard() {
        let (engine, _applier) = crate::test_engine::new_test_engine();
        engine.refresh_store_memtable_pressure();
        let before = engine.store_limiter.pressure_snapshot().unwrap();

        let mut wb = WriteBatch::new(1);
        wb.set_sequence(2);
        wb.put(WRITE_CF, b"pressure", &[1; 4096], 0, &[], 1);
        engine.write(&mut wb, &[]);
        let shard = engine.get_shard(1).unwrap();
        {
            let _changing_data = shard.data.write().unwrap();
            engine.refresh_store_memtable_pressure();
        }

        let after = engine.store_limiter.pressure_snapshot().unwrap();
        assert_eq!(after.observed_at, before.observed_at);
        assert_eq!(after.usage, before.usage);

        engine.refresh_store_memtable_pressure();
        assert!(engine.store_limiter.pressure_snapshot().unwrap().usage > before.usage);
    }

    #[test]
    fn test_refresh_store_memtable_pressure_skips_busy_retirement() {
        let (engine, _) = crate::test_engine::new_test_engine();
        engine.refresh_store_memtable_pressure();
        let before = engine.store_limiter.pressure_snapshot().unwrap();

        let _retiring = engine.retired_files.lock().unwrap();
        engine.refresh_store_memtable_pressure();
        assert_eq!(
            engine
                .store_limiter
                .pressure_snapshot()
                .unwrap()
                .observed_at,
            before.observed_at
        );
    }

    #[test]
    fn test_parse_file_id_from_path_supports_blob() {
        assert_eq!(
            parse_file_id_from_path(std::path::Path::new("deadbeefdeadbeef.blob")),
            Some(0xdeadbeefdeadbeef)
        );
    }

    #[test]
    fn test_keyspace_shards_returns_detached_snapshot() {
        let (engine, _) = crate::test_engine::new_test_engine();
        assert!(engine.get_keyspace_shards(7).is_none());
        engine.insert_keyspace_shard(7, 100);
        engine.insert_keyspace_shard(7, 101);
        engine.insert_keyspace_shard(8, 200);

        let mut shard_ids = engine.get_keyspace_shards(7).unwrap();
        shard_ids.sort_unstable();
        assert_eq!(shard_ids, vec![100, 101]);
        // Later updates don't change a taken snapshot.
        engine.insert_keyspace_shard(7, 102);
        assert_eq!(shard_ids.len(), 2);

        let mut removed = engine.remove_keyspace_shards(7).unwrap();
        removed.sort_unstable();
        assert_eq!(removed, vec![100, 101, 102]);
        assert!(engine.get_keyspace_shards(7).is_none());
        assert_eq!(engine.get_keyspace_shards(8).unwrap(), vec![200]);
    }

    #[test]
    fn test_low_space_requires_both_thresholds() {
        let threshold = AbsoluteOrPercentSize::Percent(10.);
        let max_threshold = ReadableSize::gb(200);
        let gb = |value| ReadableSize::gb(value).0;

        assert!(is_low_space(gb(1000), gb(99), threshold, max_threshold));
        assert!(!is_low_space(gb(1000), gb(100), threshold, max_threshold));
        assert!(!is_low_space(gb(1000), gb(150), threshold, max_threshold));
        assert!(is_low_space(gb(4000), gb(199), threshold, max_threshold));
        assert!(!is_low_space(gb(4000), gb(200), threshold, max_threshold));
        assert!(!is_low_space(gb(4000), gb(250), threshold, max_threshold));
        assert!(!is_low_space(0, 0, threshold, max_threshold));
    }

    #[test]
    fn test_low_space_thresholds_are_independently_configurable() {
        let capacity = ReadableSize::gb(4000).0;
        let available = ReadableSize::gb(250).0;
        let threshold = AbsoluteOrPercentSize::Percent(10.);

        assert!(!is_low_space(
            capacity,
            available,
            threshold,
            ReadableSize::gb(200)
        ));
        assert!(is_low_space(
            capacity,
            available,
            threshold,
            ReadableSize::gb(300)
        ));
        assert!(!is_low_space(
            capacity,
            available,
            AbsoluteOrPercentSize::Percent(5.),
            ReadableSize::gb(300),
        ));
        assert!(!is_low_space(capacity, 0, threshold, ReadableSize(0)));
    }

    #[test]
    fn test_low_space_percentage_tracks_disk_expansion() {
        let threshold = AbsoluteOrPercentSize::Percent(10.);
        let max_threshold = ReadableSize::gb(200);
        let available = ReadableSize::gb(150).0;

        assert!(!is_low_space(
            ReadableSize::gb(1024).0,
            available,
            threshold,
            max_threshold
        ));
        assert!(is_low_space(
            ReadableSize::gb(2048).0,
            available,
            threshold,
            max_threshold
        ));
    }

    #[test]
    fn test_low_space_absolute_threshold_respects_configured_cap() {
        let threshold = AbsoluteOrPercentSize::Abs(ReadableSize::gb(300));
        let available = ReadableSize::gb(250).0;
        assert!(!is_low_space(
            0,
            available,
            threshold,
            ReadableSize::gb(200)
        ));
        assert!(is_low_space(0, available, threshold, ReadableSize::gb(400)));
        assert!(!is_low_space(
            0,
            ReadableSize::gb(300).0,
            threshold,
            ReadableSize::gb(400)
        ));
        assert!(!is_low_space(
            1000,
            0,
            AbsoluteOrPercentSize::default(),
            ReadableSize::gb(200)
        ));
    }

    #[test]
    fn test_critical_low_space() {
        assert!(!is_critical_low_space(0, 0));
        assert!(is_critical_low_space(1000, 49));
        assert!(!is_critical_low_space(1000, 50));
        assert!(!is_critical_low_space(1000, 51));
    }

    #[test]
    fn test_free_mem() {
        let (free_tx, free_rx) = mpsc::unbounded();
        let handle = std::thread::spawn(move || {
            free_mem(free_rx);
        });

        let tbl1 = CfTable::new();
        free_tx.send(FreeMemMsg::FreeMem(tbl1)).unwrap();

        // Delay drop.
        let tbl2 = CfTable::new();
        free_tx.send(FreeMemMsg::FreeMem(tbl2.clone())).unwrap();

        // A table with 2 Arc in free mem thread can not be released, until one of them
        // exceeds lifetime.
        let tbl3 = CfTable::new();
        let tbl3_clone = tbl3.clone();
        assert_eq!(Arc::as_ptr(&tbl3.core), Arc::as_ptr(&tbl3_clone.core));
        free_tx.send(FreeMemMsg::FreeMem(tbl3_clone)).unwrap();
        free_tx.send(FreeMemMsg::FreeMem(tbl3)).unwrap();

        std::thread::sleep(Duration::from_secs(1));
        drop(tbl2);

        let start_time = Instant::now_coarse();
        loop {
            let free_cnt = ENGINE_FREE_MEM_BYTES_HISTOGRAM.get_sample_count();
            if free_cnt == 3 {
                break;
            }

            if start_time.saturating_elapsed() > Duration::from_secs(10) {
                panic!("timeout: free counter: {}", free_cnt);
            }
            std::thread::sleep(Duration::from_millis(200));
        }

        // A formerly shared table is released while unshared tables keep arriving, so
        // the worker never waits long enough for its timeout.
        let shared = CfTable::new();
        let released = Arc::downgrade(&shared.core);
        // The second handle keeps the table shared until the worker has stored it.
        free_tx.send(FreeMemMsg::FreeMem(shared.clone())).unwrap();
        free_tx.send(FreeMemMsg::FreeMem(shared)).unwrap();
        let start_time = Instant::now_coarse();
        while released.strong_count() > 0 {
            assert!(
                start_time.saturating_elapsed() < Duration::from_secs(10),
                "the formerly shared table was not released"
            );
            free_tx.send(FreeMemMsg::FreeMem(CfTable::new())).unwrap();
            std::thread::sleep(Duration::from_millis(100));
        }

        free_tx.send(FreeMemMsg::Stop).unwrap();
        handle.join().unwrap();
    }

    #[test]
    fn test_safe_collect_all_shards_retry() {
        let mut retry_count = SAFE_COLLECT_ALL_SHARDS_MAX_RETRIES;
        let result = check_safe_collect_all_shards_retry(&mut retry_count, 1, 1, 2);
        assert!(result.is_err());
        assert_eq!(retry_count, SAFE_COLLECT_ALL_SHARDS_MAX_RETRIES);

        let mut retry_count = SAFE_COLLECT_ALL_SHARDS_MAX_RETRIES - 1;
        check_safe_collect_all_shards_retry(&mut retry_count, 1, 1, 2).unwrap();
        assert_eq!(retry_count, SAFE_COLLECT_ALL_SHARDS_MAX_RETRIES);
    }

    fn pending_legacy_ingest_l0_meta(shard: &Shard, l0_id: u64) -> ShardMeta {
        let mut meta = ShardMeta::default();
        meta.id = shard.id;
        meta.ver = shard.ver;
        meta.seq = shard.get_meta_sequence() + 1;
        let l0_create = new_l0_create_pb(l0_id, b"1000".to_vec(), b"2000".to_vec(), 1024);
        meta.add_file(l0_id, FileMeta::from_l0_table(&l0_create));
        meta
    }

    fn legacy_ingest_test_l0(id: u64) -> table::sstable::L0Table {
        let mut builder =
            table::sstable::L0Builder::new(id, 1024, 1.into(), table::ChecksumType::Crc32c, None);
        for key in [b"1000".as_slice(), b"2000"] {
            builder
                .add(
                    WRITE_CF,
                    InnerKey::from_inner_buf(key),
                    &table::Value::new_with_version(b"value", 1),
                    None,
                )
                .unwrap();
        }
        let (_, l0_data) = builder.finish().unwrap();
        table::sstable::L0Table::new(
            Arc::new(table::file::InMemFile::new(id, l0_data)),
            BlockCache::None,
            false,
            EncryptionState::Disabled,
        )
        .unwrap()
        .unwrap()
    }

    #[test]
    fn test_wait_for_legacy_ingest_l0_apply() {
        let (engine, _) = crate::test_engine::new_test_engine();
        let shard = engine.get_shard(1).unwrap();
        let shard_ver = shard.ver;

        let l0 = legacy_ingest_test_l0(100);

        let mut meta = ShardMeta::default();
        meta.id = shard.id;
        meta.ver = shard_ver;
        meta.seq = shard.get_meta_sequence() + 1;
        meta.add_file(l0.id(), FileMeta::from_l0_table(&l0.to_l0_create()));

        let apply_shard = shard.clone();
        let apply_seq = meta.seq;
        let apply = thread::spawn(move || {
            thread::sleep(Duration::from_millis(10));
            let mut data_builder = ShardDataBuilder::new(apply_shard.get_data());
            data_builder.set_l0_tbls(vec![l0]);
            apply_shard.set_data(data_builder.build());
            store_u64(&apply_shard.meta_seq, apply_seq);
        });

        let (_, level_snapshot) = engine
            .wait_for_legacy_ingest_l0_apply(shard.id, shard_ver, &meta, Duration::from_secs(1))
            .unwrap();
        apply.join().unwrap();
        assert_eq!(
            level_snapshot.get_ingest_level(DataBound::new(
                InnerKey::from_inner_buf(b"1500"),
                InnerKey::from_inner_buf(b"1600"),
                true,
            )),
            0
        );
    }

    #[test]
    fn test_wait_for_legacy_ingest_l0_apply_waits_for_stale_l0_removal() {
        let (engine, _) = crate::test_engine::new_test_engine();
        let shard = engine.get_shard(1).unwrap();

        let mut data_builder = ShardDataBuilder::new(shard.get_data());
        data_builder.set_l0_tbls(vec![legacy_ingest_test_l0(100)]);
        shard.set_data(data_builder.build());

        let mut meta = ShardMeta::default();
        meta.id = shard.id;
        meta.ver = shard.ver;
        meta.seq = shard.get_meta_sequence() + 1;

        let apply_shard = shard.clone();
        let apply_seq = meta.seq;
        let apply = thread::spawn(move || {
            thread::sleep(Duration::from_millis(10));
            let mut data_builder = ShardDataBuilder::new(apply_shard.get_data());
            data_builder.set_l0_tbls(vec![]);
            apply_shard.set_data(data_builder.build());
            store_u64(&apply_shard.meta_seq, apply_seq);
        });

        let (_, level_snapshot) = engine
            .wait_for_legacy_ingest_l0_apply(shard.id, shard.ver, &meta, Duration::from_secs(1))
            .unwrap();
        apply.join().unwrap();
        assert_eq!(
            level_snapshot.get_ingest_level(DataBound::new(
                InnerKey::from_inner_buf(b"1500"),
                InnerKey::from_inner_buf(b"1600"),
                true,
            )),
            WRITE_CF_BOTTOM_LEVEL
        );
    }

    #[test]
    fn test_wait_for_legacy_ingest_l0_apply_uses_newer_compacted_layout() {
        let (engine, _) = crate::test_engine::new_test_engine();
        let shard = engine.get_shard(1).unwrap();
        let meta = pending_legacy_ingest_l0_meta(&shard, 100);
        let compacted_l1 = table::sstable::test_util::build_test_table_with_kvs(&[
            ("1000".to_owned(), "value".to_owned()),
            ("2000".to_owned(), "value".to_owned()),
        ]);

        let apply_shard = shard.clone();
        let apply_seq = meta.seq + 1;
        let apply = thread::spawn(move || {
            thread::sleep(Duration::from_millis(10));
            let mut write_cf_builder = ShardCfBuilder::new(WRITE_CF);
            write_cf_builder.add_table(compacted_l1, 1);
            let mut data_builder = ShardDataBuilder::new(apply_shard.get_data());
            data_builder.set_l0_tbls(vec![]);
            data_builder.set_cfs([
                write_cf_builder.build(),
                ShardCf::new(LOCK_CF),
                ShardCf::new(EXTRA_CF),
            ]);
            apply_shard.set_data(data_builder.build());
            store_u64(&apply_shard.meta_seq, apply_seq);
        });

        let (_, level_snapshot) = engine
            .wait_for_legacy_ingest_l0_apply(shard.id, shard.ver, &meta, Duration::from_secs(1))
            .unwrap();
        apply.join().unwrap();
        assert_eq!(
            level_snapshot.get_ingest_level(DataBound::new(
                InnerKey::from_inner_buf(b"1500"),
                InnerKey::from_inner_buf(b"1600"),
                true,
            )),
            0
        );
        assert_eq!(
            level_snapshot.get_ingest_level(DataBound::new(
                InnerKey::from_inner_buf(b"3000"),
                InnerKey::from_inner_buf(b"4000"),
                true,
            )),
            1
        );
    }

    #[test]
    fn test_wait_for_legacy_ingest_l0_apply_falls_back_after_timeout() {
        let (engine, _) = crate::test_engine::new_test_engine();
        let shard = engine.get_shard(1).unwrap();
        let meta = pending_legacy_ingest_l0_meta(&shard, 100);

        let (_, level_snapshot) = engine
            .wait_for_legacy_ingest_l0_apply(shard.id, shard.ver, &meta, Duration::ZERO)
            .unwrap();
        assert_eq!(
            level_snapshot.get_ingest_level(DataBound::new(
                InnerKey::from_inner_buf(b"1500"),
                InnerKey::from_inner_buf(b"1600"),
                true,
            )),
            0
        );
    }
}
