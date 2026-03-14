// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    default::Default,
    fs,
    ops::Deref,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicI64, AtomicU64, Ordering},
    },
    time::Duration,
};

use bytes::{Buf, Bytes};
use cloud_encryption::EncryptionKey;
use dashmap::{DashMap, mapref::entry::Entry};
use fail::fail_point;
use futures::executor::block_on;
use regex::Regex;
use tikv_util::{
    box_err,
    config::ReadableDuration,
    sys::thread::ThreadBuildWrapper,
    time::Instant,
    worker_pool::{WorkerPool, WorkerPoolHandle},
};
use tokio::sync::{OwnedRwLockWriteGuard, RwLock};

use crate::{
    Error, Result, dfs,
    dfs::{Dfs, FileType},
    error::IoContext,
    table,
    table::{
        TxnCtx, TxnFile, TxnFileId,
        file::{FdCache, InMemFile, LocalFile},
        get_local_dir,
        sstable::BlockCache,
        txn_file::TxnChunk,
    },
};

const READ_DFS_CONCURRENCY: usize = 4;
const TXN_CHUNK_LOCK_WARN_THRESHOLD: Duration = Duration::from_secs(1);

#[derive(Clone)]
struct TxnChunkWriteLockHolder {
    op: &'static str,
    stage: &'static str,
    region_id: u64,
    thread_name: String,
    acquired_at: Instant,
    stage_entered_at: Instant,
}

impl TxnChunkWriteLockHolder {
    fn new(op: &'static str, stage: &'static str) -> Self {
        let now = Instant::now_coarse();
        Self {
            op,
            stage,
            region_id: tikv_util::get_current_region(),
            thread_name: std::thread::current()
                .name()
                .unwrap_or("<unnamed>")
                .to_owned(),
            acquired_at: now,
            stage_entered_at: now,
        }
    }
}

struct TxnChunkWriteLockTraceGuard {
    holders: Arc<DashMap<u64, TxnChunkWriteLockHolder>>,
    chunk_id: u64,
}

impl TxnChunkWriteLockTraceGuard {
    fn new(
        holders: Arc<DashMap<u64, TxnChunkWriteLockHolder>>,
        chunk_id: u64,
        op: &'static str,
        stage: &'static str,
    ) -> Self {
        let holder = TxnChunkWriteLockHolder::new(op, stage);
        if let Some(prev_holder) = holders.insert(chunk_id, holder.clone()) {
            debug!(
                "txn chunk write lock holder overwritten";
                "chunk_id" => chunk_id,
                "prev_op" => prev_holder.op,
                "prev_stage" => prev_holder.stage,
                "prev_region_id" => prev_holder.region_id,
                "prev_thread" => prev_holder.thread_name,
            );
        }
        Self { holders, chunk_id }
    }

    fn set_stage(&self, stage: &'static str) {
        if let Some(mut holder) = self.holders.get_mut(&self.chunk_id) {
            let stage_held = holder.stage_entered_at.saturating_elapsed();
            if stage_held >= TXN_CHUNK_LOCK_WARN_THRESHOLD {
                warn!(
                    "txn chunk write lock stage held too long";
                    "chunk_id" => self.chunk_id,
                    "op" => holder.op,
                    "stage" => holder.stage,
                    "next_stage" => stage,
                    "region_id" => holder.region_id,
                    "thread" => holder.thread_name.as_str(),
                    "stage_held" => ?stage_held,
                    "held" => ?holder.acquired_at.saturating_elapsed(),
                );
            }
            holder.stage = stage;
            holder.stage_entered_at = Instant::now_coarse();
        }
    }
}

impl Drop for TxnChunkWriteLockTraceGuard {
    fn drop(&mut self) {
        if let Some((_, holder)) = self.holders.remove(&self.chunk_id) {
            let held = holder.acquired_at.saturating_elapsed();
            if held >= TXN_CHUNK_LOCK_WARN_THRESHOLD {
                let stage_held = holder.stage_entered_at.saturating_elapsed();
                warn!(
                    "txn chunk write lock held too long";
                    "chunk_id" => self.chunk_id,
                    "op" => holder.op,
                    "stage" => holder.stage,
                    "region_id" => holder.region_id,
                    "thread" => holder.thread_name,
                    "stage_held" => ?stage_held,
                    "held" => ?held,
                );
            }
        }
    }
}

struct TrackedTxnChunkWriteGuard {
    guard: OwnedRwLockWriteGuard<Option<TxnChunkEntryData>>,
    trace_guard: TxnChunkWriteLockTraceGuard,
}

impl TrackedTxnChunkWriteGuard {
    fn new(
        guard: OwnedRwLockWriteGuard<Option<TxnChunkEntryData>>,
        trace_guard: TxnChunkWriteLockTraceGuard,
    ) -> Self {
        Self { guard, trace_guard }
    }

    fn set_stage(&self, stage: &'static str) {
        self.trace_guard.set_stage(stage);
    }
}

impl Deref for TrackedTxnChunkWriteGuard {
    type Target = Option<TxnChunkEntryData>;

    fn deref(&self) -> &Self::Target {
        self.guard.deref()
    }
}

impl std::ops::DerefMut for TrackedTxnChunkWriteGuard {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.guard.deref_mut()
    }
}

#[derive(Clone)]
pub struct TxnChunkManager {
    core: Arc<TxnChunkManagerCore>,
}

impl TxnChunkManager {
    pub fn new(
        local_paths: Vec<PathBuf>,
        dfs: Arc<dyn Dfs>,
        cache: BlockCache,
        fd_cache: Option<FdCache>,
        worker_pool: WorkerPool,
        config: TxnChunkManagerConfig,
    ) -> Self {
        info!("create txn chunk manager"; "worker_pool" => ?worker_pool);
        let txn_chunks = Arc::new(DashMap::new());
        let write_lock_holders = Arc::new(DashMap::new());
        if local_paths.is_empty() {
            worker_pool
                .handle()
                .spawn(run_gc_worker(txn_chunks.clone(), config));
        }
        let manager = Self {
            core: Arc::new(TxnChunkManagerCore {
                local_paths,
                dfs,
                txn_chunks,
                write_lock_holders,
                cache,
                fd_cache,
                worker_pool,
            }),
        };
        manager.init().unwrap();
        manager
    }
}

impl Deref for TxnChunkManager {
    type Target = TxnChunkManagerCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct TxnChunkManagerConfig {
    // For memory based only.
    pub gc_interval: ReadableDuration,
    pub gc_ttl: ReadableDuration,
}

impl Default for TxnChunkManagerConfig {
    fn default() -> Self {
        Self {
            gc_interval: ReadableDuration::minutes(1),
            gc_ttl: ReadableDuration::minutes(10),
        }
    }
}

pub fn with_pool_size(pool_size: usize) -> WorkerPool {
    WorkerPool::from(
        tokio::runtime::Builder::new_multi_thread()
            .thread_name("txn-chunk-worker")
            .worker_threads(1) // for gc worker.
            .max_blocking_threads(pool_size)
            .enable_all()
            .with_sys_hooks()
            .build()
            .unwrap(),
    )
}

// Memory based if `local_path` is None.
// TODO: unify the process of file-based & memory-based to eliminate duplicated
// codes.
pub struct TxnChunkManagerCore {
    local_paths: Vec<PathBuf>,
    dfs: Arc<dyn Dfs>,
    txn_chunks: Arc<DashMap<u64, TxnChunkEntry>>,
    write_lock_holders: Arc<DashMap<u64, TxnChunkWriteLockHolder>>,
    cache: BlockCache,
    // fd_cache is None in tikv-worker
    fd_cache: Option<FdCache>,
    worker_pool: WorkerPool,
}

struct TxnChunkEntryData {
    chunk: TxnChunk,
    prepare_time_secs: AtomicI64,
}

impl TxnChunkEntryData {
    fn new(chunk: TxnChunk) -> Self {
        Self::new_with(chunk, Instant::now_coarse())
    }

    fn new_with(chunk: TxnChunk, time: Instant) -> Self {
        Self {
            chunk,
            prepare_time_secs: AtomicI64::new(time.second()),
        }
    }

    #[inline]
    fn touch(&self) {
        self.touch_with(Instant::now_coarse());
    }

    #[inline]
    fn touch_with(&self, time: Instant) {
        self.prepare_time_secs
            .fetch_max(time.second(), Ordering::Relaxed);
    }

    #[inline]
    pub fn prepare_time(&self) -> Instant {
        Instant::from_timespec_second_coarse(self.prepare_time_secs.load(Ordering::Relaxed))
    }
}

#[derive(Clone)]
struct TxnChunkEntry {
    chunk_data: Arc<RwLock<Option<TxnChunkEntryData>>>,
}

impl Default for TxnChunkEntry {
    fn default() -> Self {
        Self {
            chunk_data: Arc::new(RwLock::new(None)),
        }
    }
}

impl TxnChunkManagerCore {
    fn init(&self) -> Result<()> {
        for local_path in &self.local_paths {
            if !local_path.exists() {
                fs::create_dir_all(local_path).ctx("txn_chunk_mgr.init.create_dir")?;
            }
            if local_path.is_dir() {
                let read_dir = fs::read_dir(local_path).ctx("txn_chunk_mgr.init.read_dir")?;
                let now = Instant::now_coarse();
                for entry in read_dir.flatten() {
                    let file_name = entry.file_name();
                    if let Some(txn_file_id) = parse_txn_chunk_id(file_name.to_str().unwrap()) {
                        // We don't have the encryption key here, we can do nothing but skip the
                        // encrypted files.
                        // As the number of encrypted files is expected to be small, this should be
                        // fine.
                        let txn_chunk = match self.load_txn_chunk(txn_file_id, entry.path(), None) {
                            Ok(txn_chunk) => txn_chunk,
                            Err(Error::TableError(table::Error::NeedEncryptionKey { .. })) => {
                                continue;
                            }
                            Err(err) => return Err(err),
                        };
                        let files_entry = self.txn_chunks.entry(txn_file_id).or_default().clone();
                        let mut guard = block_on(files_entry.chunk_data.write());
                        *guard = Some(TxnChunkEntryData::new_with(txn_chunk, now))
                    }
                }
            }
        }
        Ok(())
    }

    pub fn worker_pool(&self) -> WorkerPoolHandle {
        self.worker_pool.handle()
    }

    fn track_write_lock(
        &self,
        chunk_id: u64,
        op: &'static str,
        stage: &'static str,
    ) -> TxnChunkWriteLockTraceGuard {
        TxnChunkWriteLockTraceGuard::new(self.write_lock_holders.clone(), chunk_id, op, stage)
    }

    fn log_write_lock_wait(&self, op: &'static str, chunk_id: u64, wait: Duration) {
        if wait < TXN_CHUNK_LOCK_WARN_THRESHOLD {
            return;
        }
        if let Some(holder) = self.write_lock_holders.get(&chunk_id) {
            warn!(
                "txn chunk write lock wait too long";
                "op" => op,
                "chunk_id" => chunk_id,
                "wait" => ?wait,
                "holder_op" => holder.op,
                "holder_stage" => holder.stage,
                "holder_region_id" => holder.region_id,
                "holder_thread" => holder.thread_name.as_str(),
                "holder_stage_held" => ?holder.stage_entered_at.saturating_elapsed(),
                "holder_held" => ?holder.acquired_at.saturating_elapsed(),
            );
            return;
        }
        warn!(
            "txn chunk write lock wait too long";
            "op" => op,
            "chunk_id" => chunk_id,
            "wait" => ?wait,
            "holder_op" => "<none>",
        );
    }

    fn log_read_wait(&self, chunk_id: u64, wait: Duration, event: &'static str) {
        if let Some(holder) = self.write_lock_holders.get(&chunk_id) {
            let held = holder.acquired_at.saturating_elapsed();
            if event == "wait_begin"
                || held >= TXN_CHUNK_LOCK_WARN_THRESHOLD
                || wait >= TXN_CHUNK_LOCK_WARN_THRESHOLD
            {
                warn!(
                    "txn chunk read waits for write lock";
                    "chunk_id" => chunk_id,
                    "event" => event,
                    "wait" => ?wait,
                    "holder_op" => holder.op,
                    "holder_stage" => holder.stage,
                    "holder_region_id" => holder.region_id,
                    "holder_thread" => holder.thread_name.as_str(),
                    "holder_stage_held" => ?holder.stage_entered_at.saturating_elapsed(),
                    "holder_held" => ?held,
                );
            }
            return;
        }
        if wait >= TXN_CHUNK_LOCK_WARN_THRESHOLD {
            warn!(
                "txn chunk read waits for write lock";
                "chunk_id" => chunk_id,
                "event" => event,
                "wait" => ?wait,
                "holder_op" => "<none>",
            );
        }
    }

    pub fn prepare(
        &self,
        txn_chunk_id: u64,
        encryption_key: Option<EncryptionKey>,
    ) -> Result<TxnChunk> {
        let entry = self.txn_chunks.entry(txn_chunk_id).or_default().clone();
        let lock_wait_start = Instant::now_coarse();
        let mut guard = block_on(entry.chunk_data.write());
        self.log_write_lock_wait(
            "prepare",
            txn_chunk_id,
            lock_wait_start.saturating_elapsed(),
        );
        let trace_guard = self.track_write_lock(txn_chunk_id, "prepare", "acquired");
        if let Some(txn_chunk) = guard.as_mut() {
            trace_guard.set_stage("cache_hit");
            txn_chunk.touch();
            return Ok(txn_chunk.chunk.clone());
        }

        if let Some(local_file_path) = self.local_file_path(txn_chunk_id) {
            if local_file_path.exists() {
                trace_guard.set_stage("load_local");
                let txn_chunk =
                    self.load_txn_chunk(txn_chunk_id, local_file_path, encryption_key)?;
                *guard = Some(TxnChunkEntryData::new(txn_chunk.clone()));
                return Ok(txn_chunk);
            }
        }

        trace_guard.set_stage("read_dfs");
        let runtime = self.dfs.get_runtime();
        let opts = dfs::Options::default().with_type(FileType::TxnChunk);
        let file_data = runtime.block_on(self.dfs.read_file(txn_chunk_id, opts))?;

        let txn_chunk = if self.get_local_path(txn_chunk_id).is_some() {
            trace_guard.set_stage("write_tmp");
            let local_file_path = self.local_file_path(txn_chunk_id).unwrap();
            self.write_and_rename_tmp_to_txn_file(
                txn_chunk_id,
                file_data.chunk(),
                "txn_chunk_mgr.prepare.write_tmp",
                "txn_chunk.prepare.rename",
            )?;
            trace_guard.set_stage("load_local_after_dfs");
            self.load_txn_chunk(txn_chunk_id, local_file_path, encryption_key)?
        } else {
            trace_guard.set_stage("in_mem");
            let file = InMemFile::new(txn_chunk_id, file_data);
            TxnChunk::new(Arc::new(file), self.cache.clone(), encryption_key)?
        };
        trace_guard.set_stage("ready");
        *guard = Some(TxnChunkEntryData::new(txn_chunk.clone()));
        Ok(txn_chunk)
    }

    pub fn prepare_txn_chunks(
        &self,
        mut txn_chunks_id: Vec<u64>,
        encryption_key: Option<EncryptionKey>,
    ) -> Result<()> {
        // Sort to avoid deadlocks.
        txn_chunks_id.sort();
        info!("prepare txn chunks: {:?}", txn_chunks_id);

        let (tx, rx) = tikv_util::mpsc::bounded::<(
            u64,
            crate::dfs::Result<Bytes>,
            TrackedTxnChunkWriteGuard,
        )>(READ_DFS_CONCURRENCY);
        let runtime = self.dfs.get_runtime();
        let mut msg_count: usize = 0;
        let now = Instant::now_coarse();
        for chunk_id in txn_chunks_id {
            let entry = self.txn_chunks.entry(chunk_id).or_default().clone();
            let lock_wait_start = Instant::now_coarse();
            let guard = block_on(entry.chunk_data.write_owned());
            self.log_write_lock_wait(
                "prepare_txn_chunks",
                chunk_id,
                lock_wait_start.saturating_elapsed(),
            );
            let trace_guard = self.track_write_lock(chunk_id, "prepare_txn_chunks", "acquired");
            let mut guard = TrackedTxnChunkWriteGuard::new(guard, trace_guard);
            if guard.is_some() {
                guard.set_stage("cache_hit");
                let txn_chunk = guard.as_mut().unwrap();
                txn_chunk.touch_with(now);
                continue;
            }

            if let Some(local_file_path) = self.local_file_path(chunk_id) {
                if local_file_path.exists() {
                    guard.set_stage("load_local");
                    let txn_chunk =
                        self.load_txn_chunk(chunk_id, local_file_path, encryption_key.clone())?;
                    *guard = Some(TxnChunkEntryData::new(txn_chunk));
                    continue;
                }
            }

            let dfs = self.dfs.clone();
            let tx = tx.clone();
            runtime.spawn(async move {
                guard.set_stage("read_dfs");
                let opts = dfs::Options::default().with_type(FileType::TxnChunk);
                let file_data = dfs.read_file(chunk_id, opts).await;
                guard.set_stage("send_result");
                if let Err(err) = tx.send((chunk_id, file_data, guard)) {
                    // Error should happen only when prepare_txn_chunks exit with error.
                    warn!("prepare_txn_chunks: send error: {:?}", err; "chunk_id" => chunk_id);
                }
            });
            msg_count += 1;

            if msg_count >= READ_DFS_CONCURRENCY {
                self.recv_txn_chunk_file_data(&rx, encryption_key.clone())?;
                msg_count -= 1;
            }
        }
        for _ in 0..msg_count {
            self.recv_txn_chunk_file_data(&rx, encryption_key.clone())?;
        }
        Ok(())
    }

    fn recv_txn_chunk_file_data(
        &self,
        rx: &tikv_util::mpsc::Receiver<(u64, crate::dfs::Result<Bytes>, TrackedTxnChunkWriteGuard)>,
        encryption_key: Option<EncryptionKey>,
    ) -> Result<()> {
        let (chunk_id, file_data, mut guard) = rx.recv().unwrap();
        guard.set_stage("recv_result");
        let file_data = file_data.map_err(|err| -> Error {
            box_err!("read_txn_chunk failed: {:?}, chunk_id {}", err, chunk_id)
        })?;
        let txn_chunk = if self.get_local_path(chunk_id).is_some() {
            let local_file_path = self.local_file_path(chunk_id).unwrap();
            if !local_file_path.exists() {
                guard.set_stage("write_tmp");
                self.write_and_rename_tmp_to_txn_file(
                    chunk_id,
                    file_data.chunk(),
                    "txn_chunk_mgr.recv_chunk.write_tmp",
                    "txn_chunk_mgr.recv_chunk.rename",
                )?;
            }
            guard.set_stage("load_local");
            self.load_txn_chunk(chunk_id, local_file_path, encryption_key)?
        } else {
            guard.set_stage("in_mem");
            let file = InMemFile::new(chunk_id, file_data);
            TxnChunk::new(Arc::new(file), self.cache.clone(), encryption_key)?
        };
        guard.set_stage("ready");
        *guard = Some(TxnChunkEntryData::new(txn_chunk));
        Ok(())
    }

    fn load_txn_chunk(
        &self,
        txn_chunk_id: u64,
        path: PathBuf,
        encryption_key: Option<EncryptionKey>,
    ) -> Result<TxnChunk> {
        let file = LocalFile::open_ext(txn_chunk_id, path, None, self.fd_cache.clone(), false)?;
        let txn_chunk = TxnChunk::new(Arc::new(file), self.cache.clone(), encryption_key)?;
        Ok(txn_chunk)
    }

    pub fn write_local_chunk(&self, chunk_id: u64, file_data: Bytes) -> Result<()> {
        if self.local_paths.is_empty() {
            return Err(Error::Other(box_err!("local_dirs is empty")));
        }
        let local_file_path = self.local_file_path(chunk_id).unwrap();
        if !local_file_path.exists() {
            self.write_and_rename_tmp_to_txn_file(
                chunk_id,
                file_data.chunk(),
                "write_local_chunk",
                "rename_local_chunk",
            )?;
        }
        Ok(())
    }

    pub fn read_local_chunk(&self, chunk_id: u64, check_exists_only: bool) -> Result<Bytes> {
        if self.local_paths.is_empty() {
            return Err(Error::Other(box_err!("local_dirs is empty")));
        }
        let local_file_path = self.local_file_path(chunk_id).unwrap();
        if check_exists_only {
            let _ =
                fs::metadata(local_file_path).table_ctx(chunk_id, "read_local_chunk.metadata")?;
            Ok(Bytes::new())
        } else {
            let data = fs::read(local_file_path).table_ctx(chunk_id, "read_local_chunk.read")?;
            Ok(data.into())
        }
    }

    pub fn local_chunk_size(&self, chunk_id: u64) -> Result<u64> {
        if self.local_paths.is_empty() {
            return Err(Error::Other(box_err!("local_dirs is empty")));
        }
        let local_file_path = self.local_file_path(chunk_id).unwrap();
        let meta =
            fs::metadata(local_file_path).table_ctx(chunk_id, "local_chunk_size.metadata")?;
        Ok(meta.len())
    }

    pub fn all_chunks_exists(&self, chunk_ids: &[u64]) -> bool {
        let now = Instant::now_coarse();
        for chunk_id in chunk_ids {
            if let Some(entry) = self.txn_chunks.get(chunk_id) {
                if let Ok(guard) = entry.value().chunk_data.try_read() {
                    match guard.as_ref() {
                        Some(chunk_data) => chunk_data.touch_with(now),
                        None => {
                            // load chunk failed.
                            return false;
                        }
                    }
                } else {
                    // The chunk is loading by another thread.
                    return false;
                }
            } else {
                return false;
            }
        }
        true
    }

    pub fn get(&self, txn_chunk_id: u64) -> Option<TxnChunk> {
        let entry = self.txn_chunks.get(&txn_chunk_id)?.clone();
        if let Ok(guard) = entry.chunk_data.try_read() {
            return guard.as_ref().map(|x| x.chunk.clone());
        }

        self.log_read_wait(txn_chunk_id, Duration::default(), "wait_begin");
        let wait_start = Instant::now_coarse();
        let guard = block_on(entry.chunk_data.read());
        self.log_read_wait(txn_chunk_id, wait_start.saturating_elapsed(), "wait_end");
        guard.as_ref().map(|x| x.chunk.clone())
    }

    fn remove_chunk_file(&self, txn_chunk_id: u64) -> Result<()> {
        if let Some(path) = self.local_file_path(txn_chunk_id) {
            if let Some(cache) = self.fd_cache.as_ref() {
                cache.remove(txn_chunk_id)
            }
            let res = fs::remove_file(&path);
            match &res {
                Ok(()) => info!("remove chunk file"; "id" => txn_chunk_id, "path" => ?path),
                Err(err) => {
                    warn!("remove chunk file failed"; "id" => txn_chunk_id, "path" => ?path, "err" => ?err)
                }
            }
            res.table_ctx(txn_chunk_id, "txn_chunk.remove")?;
        }
        Ok(())
    }

    // NOTE: used by test & TiFlash proxy.
    pub fn unsafe_remove(&self, txn_chunk_id: u64) -> bool {
        let _ = self.remove_chunk_file(txn_chunk_id);
        self.txn_chunks.remove(&txn_chunk_id).is_some()
    }

    pub fn gc_chunk_file(&self, txn_chunk_id: u64, timeout: Duration, store_id: u64) -> bool {
        match self.txn_chunks.entry(txn_chunk_id) {
            Entry::Vacant(_entry) => {
                warn!("{} gc: chunk file is leak", store_id; "id" => txn_chunk_id);
                let _ = self.remove_chunk_file(txn_chunk_id);
                true
            }
            Entry::Occupied(entry) => {
                let chunk_data = entry.get().chunk_data.clone();
                let Ok(mut guard) = chunk_data.try_write() else {
                    return false;
                };
                let trace_guard = self.track_write_lock(txn_chunk_id, "gc_chunk_file", "acquired");
                if Arc::strong_count(&chunk_data) > 2 {
                    // 2: entry + guard.
                    // Another thread has cloned the `chunk_data` and is waiting for the lock.
                    trace_guard.set_stage("has_waiters");
                    return false;
                }
                let to_remove = match guard.as_ref() {
                    Some(x) => x.prepare_time().saturating_elapsed() >= timeout,
                    None => {
                        warn!("{} gc: chunk file is leak", store_id; "id" => txn_chunk_id);
                        true
                    }
                };
                if to_remove {
                    trace_guard.set_stage("remove_chunk_file");
                    let _ = self.remove_chunk_file(txn_chunk_id);
                    *guard = None;

                    // The safety to remove the entry:
                    // 1. No other thread is holding the entry of `txn_chunks`, as `entry` has the
                    //    write lock.
                    // 2. Threads has cloned the `chunk_data` but waiting for lock of `chunk_data`
                    //    must result in `Arc::strong_count(&chunk_data) > 2`.
                    entry.remove();
                    debug_assert_eq!(Arc::strong_count(&chunk_data), 1);
                }
                to_remove
            }
        }
    }

    fn local_file_path(&self, txn_chunk_id: u64) -> Option<PathBuf> {
        let local_dir = self.get_local_path(txn_chunk_id)?;
        Some(local_dir.join(format!("{:016x}.txn", txn_chunk_id)))
    }

    fn get_local_path(&self, txn_chunk_id: u64) -> Option<&PathBuf> {
        if self.local_paths.is_empty() {
            return None;
        }
        Some(get_local_dir(&self.local_paths, txn_chunk_id))
    }

    fn write_and_rename_tmp_to_txn_file(
        &self,
        chunk_id: u64,
        file_data: &[u8],
        write_ctx: &'static str,
        rename_ctx: &'static str,
    ) -> Result<()> {
        let local_path = self.get_local_path(chunk_id).unwrap();
        let txn_file_tmp_path = local_path.join(Self::tmp_file_name(chunk_id));
        fs::write(&txn_file_tmp_path, file_data).table_ctx(chunk_id, write_ctx)?;

        fail_point!("before_rename_tmp_to_txn");

        let local_file_path = self.local_file_path(chunk_id).unwrap();
        fs::rename(&txn_file_tmp_path, local_file_path).table_ctx(chunk_id, rename_ctx)?;
        Ok(())
    }

    // `encryption_key` is required only when `is_prepared` is false.
    pub fn load_txn_file_from_ref(
        &self,
        shard_id: u64,
        shard_ver: u64,
        txn_file_ref: &kvenginepb::TxnFileRef,
        is_prepared: bool,
        encryption_key: Option<EncryptionKey>,
    ) -> Result<TxnFile> {
        let mut chunks = Vec::with_capacity(txn_file_ref.chunk_ids.len());
        for &chunk_id in &txn_file_ref.chunk_ids {
            let txn_chunk = if !is_prepared {
                self.prepare(chunk_id, encryption_key.clone())?
            } else {
                // The chunk may be removed by `unsafe_remove` in some use cases even if it is
                // prepared. If the chunk is not prepared, give a chance to prepare it.
                self.get(chunk_id)
                    .or_else(|| self.prepare(chunk_id, encryption_key.clone()).ok())
                    .ok_or_else(|| -> Error {
                        box_err!("txn chunk is not prepared, chunk_id {}", chunk_id)
                    })?
            };
            chunks.push(txn_chunk);
        }
        let txn_ctx = TxnCtx::from_txn_file_ref(txn_file_ref);
        let txn_file_id = TxnFileId::new(shard_id, shard_ver, txn_file_ref.start_ts);
        Ok(TxnFile::new(txn_file_id, chunks, txn_ctx)?)
    }

    pub fn load_txn_files_from_refs(
        &self,
        shard_id: u64,
        shard_ver: u64,
        txn_file_refs: &[kvenginepb::TxnFileRef],
        encryption_key: Option<EncryptionKey>,
    ) -> Result<Vec<TxnFile>> {
        let txn_chunks_id = txn_file_refs
            .iter()
            .flat_map(|txn_file_ref| txn_file_ref.chunk_ids.iter())
            .copied()
            .collect::<Vec<_>>();
        self.prepare_txn_chunks(txn_chunks_id, encryption_key.clone())?;
        txn_file_refs
            .iter()
            .map(|txn_file_ref| {
                self.load_txn_file_from_ref(
                    shard_id,
                    shard_ver,
                    txn_file_ref,
                    true,
                    encryption_key.clone(),
                )
            })
            .collect()
    }

    fn tmp_file_name(chunk_id: u64) -> String {
        lazy_static::lazy_static! {
            static ref TMP_FILE_ID: AtomicU64 = AtomicU64::default();
        }
        let tmp_id = TMP_FILE_ID.fetch_add(1, Ordering::Relaxed);
        format!("{}.{}.tmp", chunk_id, tmp_id)
    }
}

pub fn parse_txn_chunk_id(txn_chunk_name: &str) -> Option<u64> {
    lazy_static::lazy_static! {
        static ref RE: Regex = Regex::new(r"([0-9a-fA-F]{16})\.txn$").unwrap();
    }
    let caps = RE.captures(txn_chunk_name)?;
    let chunk_id = u64::from_str_radix(&caps[1], 16).unwrap();
    Some(chunk_id)
}

async fn run_gc_worker(
    txn_chunks: Arc<DashMap<u64, TxnChunkEntry>>,
    config: TxnChunkManagerConfig,
) {
    info!("run gc worker"; "config" => ?config);
    loop {
        tokio::time::sleep(config.gc_interval.0).await;
        let chunk_ids: Vec<_> = txn_chunks.iter().map(|x| *x.key()).collect();

        let mut expired_count = 0;
        let mut expired_size = 0;
        let total_count = chunk_ids.len();
        let mut total_size = 0;
        let now = Instant::now_coarse();
        for chunk_id in chunk_ids {
            let (is_expired, size) =
                gc_single_txn_chunk(&txn_chunks, chunk_id, config.gc_ttl.0, now).await;
            total_size += size;
            if is_expired {
                expired_count += 1;
                expired_size += size;
            }
        }

        if total_count > 0 {
            info!(
                "run gc worker: total: {total_count}/{total_size}, expired: {expired_count}/{expired_size} (count/size)"
            );
        }
    }
}

async fn gc_single_txn_chunk(
    txn_chunks: &DashMap<u64, TxnChunkEntry>,
    chunk_id: u64,
    ttl: Duration,
    now: Instant,
) -> (bool /* is_expired */, u64 /* size */) {
    let Some(entry_ref) = txn_chunks.get(&chunk_id) else {
        return (false, 0);
    };
    let entry = entry_ref.clone();
    drop(entry_ref); // Release the lock. Otherwise, it will cause deadlock when remove entry.
    let txn_chunk = entry.chunk_data.read().await;
    let (is_expired, size) = txn_chunk.as_ref().map_or((true, 0), |x| {
        (
            now.saturating_duration_since(x.prepare_time()) >= ttl,
            x.chunk.size() as u64,
        )
    });
    if is_expired {
        txn_chunks.remove(&chunk_id);
    }
    (is_expired, size)
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use tempfile::TempDir;

    use super::*;
    use crate::{
        dfs::InMemFs,
        table::{InnerKey, OP_PUT, TxnChunkBuilder, sstable::BlockCacheType},
    };

    #[rstest]
    #[case(Some(TempDir::new().unwrap()))]
    #[case::in_mem(None)]
    fn test_txn_chunk_manager(#[case] tmp_dir: Option<TempDir>) {
        ::test_util::init_log_for_test();
        let local_paths = tmp_dir
            .as_ref()
            .map(|dir| vec![dir.path().to_path_buf()])
            .unwrap_or_default();
        let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
        let cache = BlockCache::new(BlockCacheType::Quick, 1024 * 1024, 4 * 1024);
        let txn_chunk_manager = TxnChunkManager::new(
            local_paths.clone(),
            dfs.clone(),
            cache.clone(),
            None,
            with_pool_size(2),
            TxnChunkManagerConfig::default(),
        );
        let runtime = dfs.get_runtime();
        let opts = dfs::Options::default().with_type(FileType::TxnChunk);
        for chunk_id in 1u64..=6 {
            let buf = make_txn_chunk(chunk_id);
            runtime
                .block_on(dfs.create(chunk_id, buf.into(), opts))
                .unwrap();
        }

        for chunk_id in 1u64..=3 {
            txn_chunk_manager.prepare(chunk_id, None).unwrap();
            assert!(txn_chunk_manager.get(chunk_id).is_some());
        }
        txn_chunk_manager
            .prepare_txn_chunks(vec![4, 5, 6], None)
            .unwrap();
        assert!(txn_chunk_manager.all_chunks_exists(&[4, 5, 6]));

        txn_chunk_manager.unsafe_remove(1);
        assert!(txn_chunk_manager.get(1).is_none());
        drop(txn_chunk_manager);

        let txn_chunk_manager = TxnChunkManager::new(
            local_paths.clone(),
            dfs,
            cache,
            None,
            with_pool_size(2),
            TxnChunkManagerConfig::default(),
        );
        if !local_paths.is_empty() {
            // After process restart, the remained txn chunks are all loaded.
            assert!(txn_chunk_manager.get(1).is_none());
            assert!(txn_chunk_manager.all_chunks_exists(&[2, 3]));
        } else {
            assert!(!txn_chunk_manager.all_chunks_exists(&[2, 3]));
        }
    }

    #[test]
    fn test_gc() {
        ::test_util::init_log_for_test();
        let temp_dir = TempDir::new().unwrap();
        let local_path = temp_dir.path();

        let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
        let cache = BlockCache::new(BlockCacheType::None, 0, 0);
        let mgr = TxnChunkManager::new(
            vec![local_path.to_path_buf()],
            dfs,
            cache,
            None,
            with_pool_size(2),
            TxnChunkManagerConfig::default(),
        );

        let chunk1 = make_txn_chunk(1);
        let chunk1_path = mgr.local_file_path(1).unwrap();
        fs::write(&chunk1_path, &chunk1).unwrap();
        mgr.init().unwrap();
        mgr.get(1).unwrap();

        // Not timeout yet:
        assert!(!mgr.gc_chunk_file(1, Duration::from_secs(60), 1));
        mgr.get(1).unwrap();

        // Timeout:
        assert!(mgr.gc_chunk_file(1, Duration::from_secs(0), 1));
        assert!(mgr.get(1).is_none());

        // Leak:
        fs::write(&chunk1_path, &chunk1).unwrap();
        assert!(chunk1_path.try_exists().unwrap());
        assert!(mgr.get(1).is_none());
        assert!(mgr.gc_chunk_file(1, Duration::from_secs(60), 1));
        assert!(!chunk1_path.try_exists().unwrap());

        // Test for `all_chunks_exists`:
        fs::write(&chunk1_path, &chunk1).unwrap();
        mgr.init().unwrap();
        std::thread::sleep(Duration::from_secs(3));
        assert!(mgr.all_chunks_exists(&[1]));
        assert!(!mgr.gc_chunk_file(1, Duration::from_secs(1), 1));
        mgr.get(1).unwrap();
    }

    fn make_txn_chunk(chunk_id: u64) -> Vec<u8> {
        let mut chunk_builder = TxnChunkBuilder::new(chunk_id, 64, None);
        for i in 0..100 {
            let key = format!("{:02}/{:02}", chunk_id, i);
            chunk_builder.add_entry(
                InnerKey::from_outer_key(key.as_bytes()),
                OP_PUT,
                key.as_bytes(),
            );
        }
        let mut buf = vec![];
        chunk_builder.finish(&mut buf);
        buf
    }
}
