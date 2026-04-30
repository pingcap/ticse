// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    borrow::Cow,
    cmp::min,
    collections::{HashMap, VecDeque},
    fs,
    fs::File,
    io::{BufReader, Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU32, AtomicUsize, Ordering},
        Arc, RwLock,
    },
    thread,
    thread::JoinHandle,
    time::{Duration, Instant as StdInstant},
};

use arc_swap::ArcSwap;
use byteorder::{ByteOrder, LittleEndian};
use bytes::{BufMut, Bytes, BytesMut};
use engine_traits::ObjectStorage;
use file_system::IoRateLimiter;
use kvengine::dfs::S3Fs;
use protobuf::Message;
use rfenginepb::{
    KeySpaceBackupMeta, RaftLogBackupFile, RaftLogFile, StoreBackupMeta, StoreRaftLogBackupMeta,
    WalChunk,
};
use slog_global::*;
use tikv_util::{
    backoff,
    mpsc::{Receiver, Sender},
    sys::thread::StdThreadBuildWrapper,
    time::Instant,
    DFS_WORKER_THREAD_NAME,
};

use crate::{
    compact::SubCompactionPool,
    manifest::{Manifest, PeerFile},
    metrics::{RFENGINE_BACKUP_COUNTER, RFENGINE_BACKUP_DURATION_HISTOGRAM},
    write_batch::PeerBatch,
    *,
};

const MAX_WAL_CHUNK_SIZE: u64 = 128 * 1024 * 1024;

// Maximum size of snapshot. This size is determined by maximum object size of
// S3, which is 5 GiB.
const MAX_SNAPSHOT_SIZE: u64 = 4500 * 1024 * 1024; // 4.5 GiB

const COMPACT_RETRY_TIMES: usize = 30;

pub(crate) struct WorkerHandle {
    pub(crate) task_sender: Sender<Task>,
    pub(crate) handle: Option<JoinHandle<()>>,
}

struct WeightedPeerBatch {
    peer_batch: PeerBatch,
    estimated_size: usize,
}

enum RetryWaitOutcome {
    RetryNow,
    Closed,
}

fn build_sub_batches_for_compaction(
    peer_batches: Vec<PeerBatch>,
    compaction_batch_size: usize,
) -> Vec<Vec<PeerBatch>> {
    if peer_batches.is_empty() {
        return vec![];
    }

    let peer_batch_count = peer_batches.len();
    let compaction_batch_size = compaction_batch_size.max(1);
    let sub_batch_count = peer_batch_count.div_ceil(compaction_batch_size);

    // Keep the old compact-worker behavior: even if a decoded/cached peer batch
    // still carries raft logs already covered by `truncated_idx`, trim them
    // before we estimate work or write new `.rlog` files. Compute the encoded
    // size in the same pass so weighted planning does not need to walk the peer
    // batches repeatedly.
    let mut weighted_peer_batches = Vec::with_capacity(peer_batch_count);
    for mut peer_batch in peer_batches {
        peer_batch.truncate(peer_batch.truncated_idx);
        weighted_peer_batches.push(WeightedPeerBatch {
            estimated_size: peer_batch.encoded_len(),
            peer_batch,
        });
    }

    if sub_batch_count <= 1 {
        return vec![
            weighted_peer_batches
                .into_iter()
                .map(|weighted| weighted.peer_batch)
                .collect(),
        ];
    }

    // Keep the configured peer-count cap, but balance the actual work by
    // encoded bytes so a few large peers are less likely to dominate the tail
    // of one epoch.
    weighted_peer_batches.sort_unstable_by(|lhs, rhs| {
        rhs.estimated_size
            .cmp(&lhs.estimated_size)
            .then_with(|| lhs.peer_batch.peer_id.cmp(&rhs.peer_batch.peer_id))
    });

    // Distribute the largest peer batches first in round-robin order. This is
    // simpler to review than maintaining a heap, while still spreading large
    // peers across different sub-batches. Because `sub_batch_count` is derived
    // from `ceil(total_peers / compaction_batch_size)`, round-robin assignment
    // also keeps every sub-batch within the configured peer-count cap.
    let mut sub_batches = (0..sub_batch_count).map(|_| Vec::new()).collect::<Vec<_>>();
    for (idx, weighted_peer_batch) in weighted_peer_batches.into_iter().enumerate() {
        sub_batches[idx % sub_batch_count].push(weighted_peer_batch.peer_batch);
    }

    sub_batches
        .into_iter()
        .filter(|batch| !batch.is_empty())
        .collect()
}

#[allow(unused)]
pub(crate) struct BgServiceWorker {
    dir: PathBuf,
    manifest: Manifest,
    task_rx: Receiver<Task>,
    snap_task_handle: Option<
        JoinHandle<
            std::result::Result<
                u32,           // epoch_id
                (u32, String), // epoch_id, err
            >,
        >,
    >,
    compacted_epoch: Arc<AtomicU32>,
    s3fs: Option<Arc<S3Fs>>,
    last_snap_epoch_id: u32,

    // Used to cache small rlogs to reduce disk IO when taking snapshot.
    rlog_cache: Arc<RwLock<RlogCache>>,
    rlog_compression_type: CompressionType,
    healthy: Healthy,

    rate_limiter: Arc<IoRateLimiter>,
    // track the number of pending compaction tasks with cached WriteBatch
    // to control the memory usage of cached WriteBatch.
    pending_compact_wb_count: Arc<AtomicUsize>,
    // Size limit (bytes) for splitting rlog files during WAL
    // compaction.
    rlog_file_size: u32,
    // Shared per-peer Rlog files; see `RfEngineCore::peer_rlog_files`.
    peer_rlog_files: Arc<ArcSwap<HashMap<u64, VecDeque<PeerFile>>>>,
    // Pool for scheduling intra-epoch sub-compactions.
    sub_compaction_pool: SubCompactionPool,
    compaction_batch_size: usize,
    deferred_tasks: VecDeque<Task>,
    shutdown_requested: bool,

    statistic: Arc<DfsMeter>,
}

impl BgServiceWorker {
    pub(crate) fn new(
        dir: PathBuf,
        task_rx: Receiver<Task>,
        manifest: Manifest,
        compacted_epoch: Arc<AtomicU32>,
        lightweight_backup_cfg: Option<&LightweightBackupConfig>,
        s3fs: Option<Arc<S3Fs>>,
        healthy: Healthy,
        rate_limiter: Arc<IoRateLimiter>,
        pending_compact_wb_count: Arc<AtomicUsize>,
        rlog_file_size: u32,
        peer_rlog_files: Arc<ArcSwap<HashMap<u64, VecDeque<PeerFile>>>>,
        sub_compaction_pool: SubCompactionPool,
        compaction_batch_size: usize,
        statistic: Arc<DfsMeter>,
    ) -> Self {
        // Create new thread for object storage worker if lightweight backup enabled.
        let (rlog_cache, compress_type) = if let Some(config) = lightweight_backup_cfg {
            (
                Arc::new(RwLock::from(RlogCache::new(
                    config.rlog_cache_capacity,
                    config.rlog_cache_size_threshold,
                ))),
                config.rlog_compression_type,
            )
        } else {
            (
                Arc::new(RwLock::from(RlogCache::none())),
                CompressionType::NoCompression,
            )
        };
        Self {
            dir,
            manifest,
            task_rx,
            snap_task_handle: None,
            compacted_epoch,
            s3fs,
            last_snap_epoch_id: 0,
            rlog_cache,
            rlog_compression_type: compress_type,
            healthy,
            rate_limiter,
            pending_compact_wb_count,
            rlog_file_size,
            peer_rlog_files,
            sub_compaction_pool,
            compaction_batch_size,
            deferred_tasks: VecDeque::new(),
            shutdown_requested: false,
            statistic,
        }
    }

    pub(crate) fn is_lightweight_enabled(&self) -> bool {
        self.s3fs.is_some()
    }

    pub(crate) fn run(&mut self) {
        while let Some(task) = self.next_task() {
            match task {
                Task::Compact {
                    epoch_id,
                    compact_wb,
                    require_snapshot,
                    attempt,
                } => self.handle_compact(epoch_id, compact_wb, require_snapshot, attempt),
                Task::HeavyBackup(task) => self.handle_heavy_backup(task),
                Task::Snapshot => {
                    self.handle_snapshot();
                }
                Task::Close { force } => {
                    self.handle_close(force);
                    return;
                }
            }
            if self.shutdown_requested {
                return;
            }
        }
    }

    fn next_task(&mut self) -> Option<Task> {
        if let Some(task) = self.deferred_tasks.pop_front() {
            Some(task)
        } else {
            self.task_rx.recv().ok()
        }
    }

    fn join_snapshot_task(&mut self) {
        if let Some(snap_handle) = self.snap_task_handle.take() {
            let _ = snap_handle.join().unwrap();
        }
    }

    fn handle_close(&mut self, force: bool) {
        self.shutdown_requested = true;
        self.deferred_tasks.clear();
        self.join_snapshot_task();
        if force {
            warn!(
                "{}: force close waits for the current epoch boundary before shutdown",
                self.manifest.get_engine_id()
            );
        }
        self.sub_compaction_pool.shutdown();
    }

    fn handle_heavy_backup(&mut self, task: BackupTask) {
        if task.config.incremental {
            self.incremental_backup(task);
        } else {
            self.full_backup(task);
        }
    }

    fn release_compact_wb_slot(&self, has_wb: bool) {
        if has_wb {
            self.pending_compact_wb_count.fetch_sub(1, Ordering::SeqCst);
        }
    }

    fn handle_compact_retry_exhausted(
        &mut self,
        epoch_id: u32,
        attempt: usize,
        has_wb: bool,
        err: &Error,
    ) -> ! {
        // Keep the cached-WB budget aligned with the epoch boundary even on the
        // failure path. Otherwise a retry-exhausted epoch would leak one slot
        // until process restart.
        self.release_compact_wb_slot(has_wb);
        self.healthy
            .set_unhealthy(epoch_id, "compact retry exhausted");
        panic!(
            "compact epoch {} retry times exceeded at attempt {}: {:?}",
            epoch_id, attempt, err
        );
    }

    fn wait_retry_delay(&mut self, delay: Duration) -> RetryWaitOutcome {
        let deadline = StdInstant::now() + delay;
        loop {
            let now = StdInstant::now();
            if now >= deadline {
                return RetryWaitOutcome::RetryNow;
            }
            match self
                .task_rx
                .recv_timeout(deadline.saturating_duration_since(now))
            {
                Ok(task @ Task::Compact { .. }) => {
                    // Preserve single in-flight epoch ordering: later compact
                    // tasks must not overtake the retrying epoch, so keep them
                    // in a local FIFO until this epoch reaches a terminal
                    // outcome.
                    self.deferred_tasks.push_back(task);
                }
                Ok(task @ Task::HeavyBackup(_)) => {
                    // Heavy backup derives its WAL epoch from the manifest
                    // state. Running it while an earlier epoch is still
                    // retrying can observe a stale manifest and miss deferred
                    // WAL epochs. Keep it behind the retrying epoch in FIFO
                    // order, the same as later compactions.
                    self.deferred_tasks.push_back(task);
                }
                Ok(Task::Snapshot) => self.handle_snapshot(),
                Ok(Task::Close { force }) => {
                    self.handle_close(force);
                    return RetryWaitOutcome::Closed;
                }
                Err(_) => return RetryWaitOutcome::RetryNow,
            }
        }
    }

    fn handle_compact(
        &mut self,
        epoch_id: u32,
        compact_wb: Option<WriteBatch>,
        take_snapshot: bool,
        attempt: usize,
    ) {
        info!("handle compact {}", epoch_id; "attempt" => attempt);
        let has_wb = compact_wb.is_some();
        let engine_id = self.manifest.get_engine_id();
        let mut next_batch = compact_wb;
        let mut back_off = backoff::ExponentialBackoff::new(
            Duration::from_secs(5),
            Duration::from_secs(60),
            COMPACT_RETRY_TIMES,
        );
        let mut current_attempt = attempt;
        loop {
            match self.compact(epoch_id, next_batch.take(), current_attempt) {
                Ok(_) => break,
                Err(err) => {
                    error!(
                        "{}: failed to compact epoch {} attempt {} {:?}",
                        engine_id, epoch_id, current_attempt, err
                    );
                    if current_attempt >= COMPACT_RETRY_TIMES {
                        self.handle_compact_retry_exhausted(
                            epoch_id,
                            current_attempt,
                            has_wb,
                            &err,
                        );
                    }
                    let delay = back_off.next_delay().unwrap();
                    current_attempt += 1;
                    warn!(
                        "{}: retry compact after backoff", engine_id;
                        "epoch_id" => epoch_id,
                        "retry_attempt" => current_attempt,
                        "delay" => ?delay,
                    );
                    if matches!(self.wait_retry_delay(delay), RetryWaitOutcome::Closed) {
                        self.release_compact_wb_slot(has_wb);
                        return;
                    }
                }
            }
        }
        self.release_compact_wb_slot(has_wb);

        if self.manifest.should_snapshot() || take_snapshot {
            self.handle_snapshot();
        }
    }

    fn handle_snapshot(&mut self) {
        if !self.is_lightweight_enabled() {
            return;
        }
        self.snapshot_backup();
    }

    #[cfg(test)]
    fn check_async_compact_wb(&self, epoch_id: u32, wb: &WriteBatch) {
        let wb_disk = self.load_wal(epoch_id).unwrap();
        assert_eq!(wb.peers.len(), wb_disk.peers.len());
        for (id, peer_data) in &wb.peers {
            let Some(peer_disk) = wb_disk.peers.get(id) else {
                panic!("[epoch {}] peer {} not found in disk", epoch_id, *id);
            };

            if peer_data.meta != peer_disk.meta {
                panic!(
                    "[epoch {}] peer {} meta mismatch: mem: {:?}, disk: {:?}",
                    epoch_id, *id, peer_data.meta, peer_disk.meta
                );
            }

            if peer_data.raft_logs.len() != peer_disk.raft_logs.len() {
                panic!(
                    "[epoch {}] peer {} raft logs length mismatch: mem: {}, disk: {}",
                    epoch_id,
                    *id,
                    peer_data.raft_logs.len(),
                    peer_disk.raft_logs.len(),
                );
            }

            for (log_mem, log_disk) in peer_data.raft_logs.iter().zip(&peer_disk.raft_logs) {
                if log_mem != log_disk {
                    panic!(
                        "[epoch {}] peer {} raft logs mismatch: mem: {:?}, disk: {:?}",
                        epoch_id, *id, log_mem, log_disk,
                    );
                }
            }
        }
    }

    fn load_wal(&self, epoch_id: u32) -> Result<WriteBatch> {
        let mut batch = WriteBatch::default();
        let mut it = WalIterator::new(&self.dir, epoch_id)?;
        it.iterate_batch(|data, _| {
            iterate_peer_batch(data, |region_batch| {
                batch.merge_peer(region_batch);
            });
        })?;
        Ok(batch)
    }

    fn compact(
        &mut self,
        epoch_id: u32,
        compact_wb: Option<WriteBatch>,
        attempt: usize,
    ) -> Result<()> {
        let timer = Instant::now_coarse();
        let engine_id = self.manifest.get_engine_id();
        let batch = if let Some(wb) = compact_wb {
            // only verify in memory WriteBatch with disk file in test environment.
            #[cfg(test)]
            self.check_async_compact_wb(epoch_id, &wb);
            wb
        } else {
            self.load_wal(epoch_id)?
        };

        let peer_batches = batch.into_vector();
        let peer_count = peer_batches.len();
        // One epoch is still published serially on BgServiceWorker. Only the
        // per-peer file generation work inside that epoch is parallelized.
        let sub_batches =
            build_sub_batches_for_compaction(peer_batches, self.compaction_batch_size);

        let mut result = self.sub_compaction_pool.compact_epoch(
            self.dir.as_path(),
            engine_id,
            self.rate_limiter.clone(),
            self.rlog_cache.clone(),
            self.rlog_file_size,
            epoch_id,
            sub_batches,
        )?;

        fail::fail_point!("rfengine::compact_before_sync_dir");
        file_system::sync_dir(self.dir.as_path())?;

        let mut change_set = rfenginepb::ChangeSet::default();
        change_set.set_epoch_id(epoch_id);
        for meta in result.metas.drain(..) {
            change_set.mut_peers().push(meta);
        }
        self.manifest.handle_compaction(change_set)?;

        fail::fail_point!("rfengine::compact_after_manifest_persist");

        self.peer_rlog_files
            .store(Arc::new(self.manifest.peer_rlog_files()));

        let duration = timer.saturating_elapsed();
        info!(
            "{}: compact wal", engine_id;
            "generated_files" => result.generated_files,
            "cached_files" => result.cached_files,
            "cache_size" => self.rlog_cache.read().unwrap().cache_size(),
            "takes" => ?duration,
            "sum of peer" => peer_count,
            "pending_tasks" => self.task_rx.len(),
            "attempt" => attempt,
        );
        ENGINE_COMPACT_WAL_DURATION_HISTOGRAM.observe(duration.as_secs_f64());
        self.compacted_epoch.store(epoch_id, Ordering::SeqCst);
        Ok(())
    }

    fn snapshot_backup(&mut self) {
        self.try_join_snap_task();
        let engine_id = self.manifest.get_engine_id();
        if self.has_unfinished_snap_task() {
            self.healthy
                .set_unhealthy(self.manifest.epoch_id, "snapshot task unfinished");
            warn!("{}: snapshot task unfinished", engine_id);
        }
        if !self.healthy.check_healthy(self.manifest.epoch_id) {
            warn!("{}: skip unhealthy snapshot backup", engine_id);
            return;
        }
        let timer = Instant::now_coarse();
        info!("{}: start snapshot task", engine_id);
        let mut backup_meta = StoreBackupMeta::default();
        backup_meta.set_store_id(engine_id);

        let manifest = self.manifest.to_change_set(true); // Exclude tombstone peers.
        let rlog_obj_res = self.backup_raft_log_files(&manifest, &mut backup_meta, true);
        if rlog_obj_res.is_err() {
            warn!(
                "{}: create snapshot rlog file failed {:?}",
                engine_id,
                rlog_obj_res.unwrap_err()
            );
            self.healthy
                .set_unhealthy(self.manifest.epoch_id, "create snapshot rlog");
            return;
        }
        let rlog_obj = rlog_obj_res.unwrap();
        // manifest epoch id already increased by 1.
        let epoch_id = manifest.get_epoch_id();
        backup_meta.set_manifest(manifest);
        let duration = timer.saturating_elapsed();
        info!(
            "snapshot backup write file size: {}, raft meta offset {}, takes {:?}",
            rlog_obj.1.len(),
            backup_meta.raft_meta_start_off,
            duration,
        );
        ENGINE_TAKE_SNAPSHOT_DURATION_HISTOGRAM.observe(duration.as_secs_f64());

        // Also need snapshot backup_meta.
        let meta_key = snapshot_store_meta_key(engine_id, epoch_id);
        let meta_data = backup_meta.write_to_bytes().unwrap();
        let meta_obj = (meta_key, Bytes::from(meta_data));

        // `rlog_obj` should be written to DFS at the end, as we scan for latest
        // snapshot by the rlog object.
        // See https://github.com/tidbcloud/cloud-storage-engine/issues/1840.
        let s3fs = self.s3fs.as_ref().unwrap().clone();
        // We use the same DFS_WORKER_THREAD_NAME thread name to make panic mark file
        // work.
        let stat = self.statistic.clone();
        let snap_task_handle = thread::Builder::new()
            .name(DFS_WORKER_THREAD_NAME.into())
            .spawn_wrapper(move || {
                for obj in [meta_obj, rlog_obj] {
                    let length = obj.1.len();
                    if let Err(err) = s3fs.put_objects(vec![obj]) {
                        error!("{} put snapshot object failed", engine_id; "err" => ?err, "epoch" => epoch_id);
                        return Err((epoch_id, err));
                    }
                    stat.observe_request(length as u64);
                }
                Ok(epoch_id)
            })
            .unwrap();
        self.snap_task_handle = Some(snap_task_handle);
    }

    fn try_join_snap_task(&mut self) {
        if self
            .snap_task_handle
            .as_ref()
            .map(|h| h.is_finished())
            .unwrap_or_default()
        {
            let handle = self.snap_task_handle.take().unwrap();
            match handle.join().unwrap() {
                Ok(epoch_id) => {
                    self.last_snap_epoch_id = epoch_id;
                }
                Err((epoch_id, err)) => {
                    self.healthy.set_unhealthy(epoch_id, "join snapshot task");
                    let engine_id = self.manifest.get_engine_id();
                    error!("{} joined snapshot task failed {:?}", engine_id, err);
                }
            }
        }
    }

    fn has_unfinished_snap_task(&self) -> bool {
        self.snap_task_handle
            .as_ref()
            .map(|h| !h.is_finished())
            .unwrap_or_default()
    }

    fn full_backup(&mut self, task: BackupTask) {
        let engine_id = self.manifest.get_engine_id();
        info!("{}: start backup task", engine_id);
        let ob_start_time = Instant::now();
        let wal_epoch = self.manifest.epoch_id + 1;
        let mut objects = vec![];
        let mut backup_meta = StoreBackupMeta::default();
        backup_meta.set_store_id(engine_id);
        match self.backup_wal(&mut backup_meta, wal_epoch, 0, task.file_off) {
            Ok(mut objs) => objects.append(&mut objs),
            Err(e) => {
                return backup_callback(
                    task,
                    Err(format!("backup wal failed {:?}", e)),
                    "full_fail",
                    ob_start_time,
                );
            }
        }
        let manifest = self.manifest.to_change_set(true); // Exclude tombstone peers.
        match self.backup_raft_log_files(&manifest, &mut backup_meta, false) {
            Ok(obj) => objects.push(obj),
            Err(e) => {
                return backup_callback(
                    task,
                    Err(format!("backup raft log failed {:?}", e)),
                    "full_fail",
                    ob_start_time,
                );
            }
        }
        backup_meta.set_manifest(manifest);
        let total_size: usize = objects.iter().map(|(_, data)| data.len()).sum();
        info!(
            "backup write file count: {}, size: {}, raft meta offset {}",
            objects.len(),
            total_size,
            backup_meta.raft_meta_start_off,
        );
        // Starts a background task in case the object storage is slow and blocking WAL
        // compaction.
        thread::spawn(move || {
            if let Err(err) = task.object_storage.put_objects(objects) {
                return backup_callback(task, Err(err), "full_fail", ob_start_time);
            }
            backup_callback(task, Ok(backup_meta), "full_success", ob_start_time);
        });
    }

    fn get_keyspace_id_from_peer(store_id: u64, peer_meta: &rfenginepb::PeerMeta) -> u32 {
        match utils::get_keyspace_id_from_peer(peer_meta) {
            Some(keyspace_id) => keyspace_id,
            None => {
                if peer_meta.peer_id != 0 || peer_meta.region_id != 0 {
                    warn!(
                        "{}: get unknown keyspace id peer: {:?}",
                        store_id, peer_meta
                    );
                    debug_assert!(
                        false,
                        "{}: unknown keyspace id peer: {:?}",
                        store_id, peer_meta
                    );
                }
                0
            }
        }
    }

    // Aggregate all raft logs into one file by keyspace id.
    fn backup_raft_log_files(
        &mut self,
        manifest: &rfenginepb::ChangeSet,
        store_meta: &mut StoreBackupMeta,
        is_snapshot: bool,
    ) -> Result<(String, Bytes)> {
        let store_id = self.manifest.get_engine_id();
        // keyspace_id -> Vec<(peer_id, RaftLogFile)>
        let mut keyspace_map: HashMap<u32, Vec<(u64, &RaftLogFile)>> = HashMap::default();
        let mut raft_log_size = 0;
        for peer in manifest.get_peers() {
            let peer_id = peer.get_peer_id();
            let keyspace_id = Self::get_keyspace_id_from_peer(store_id, peer);
            let peer_files = peer.get_files();
            let mut files = Vec::with_capacity(peer_files.len());
            for f in peer_files {
                files.push((peer_id, f));

                let rlog_size = if let Some(rlog_size) =
                    self.rlog_cache.read().unwrap().get_rlog_size(peer_id, f)
                {
                    rlog_size
                } else {
                    let file_name =
                        raft_log_file_name(&self.dir, peer_id, f.first_index, f.last_index);
                    fs::metadata(file_name)?.len() as usize
                };
                raft_log_size += rlog_size;

                if raft_log_size as u64 > MAX_SNAPSHOT_SIZE {
                    // The size is limited by maximum size of S3 objects (5 GiB).
                    // The alternative solution is to split the snapshot to multiple chunks. But as
                    // we (will) have flow control on WAL size, exceeds the limitation should be
                    // rare.
                    return Err(Error::SnapshotOversize(raft_log_size as u64));
                }
            }
            keyspace_map
                .entry(keyspace_id)
                .and_modify(|k| k.append(&mut files))
                .or_insert_with(|| files);
        }
        let object_key = if is_snapshot {
            snapshot_rlog_key(store_id, manifest.get_epoch_id())
        } else {
            store_raft_log_file_key(store_id, manifest.get_epoch_id())
        };
        // Reserve 10MB for `rlog_meta`, which should be enough in most scenarios.
        let mut object = BytesMut::with_capacity(raft_log_size + 10 * 1024 * 1024);
        let mut rlog_meta = StoreRaftLogBackupMeta::default();
        rlog_meta.mut_header().version = 2;
        rlog_meta
            .mut_header()
            .set_compression_type(self.rlog_compression_type.to());

        // Aggregate the raft log data with keyspace id.
        let (mut total_file_cnt, mut cached_file_cnt, mut cached_file_size) = (0, 0, 0);
        for (keyspace_id, files) in keyspace_map {
            let mut keyspace_meta = KeySpaceBackupMeta::default();
            keyspace_meta.keyspace_id = keyspace_id;
            for (peer_id, file) in files {
                let rlog_cache = self.rlog_cache.read().unwrap();
                let data = if let Some(data) = rlog_cache.get_rlog_data(peer_id, file) {
                    cached_file_cnt += 1;
                    cached_file_size += data.len();
                    Cow::from(data)
                } else {
                    let file_name =
                        raft_log_file_name(&self.dir, peer_id, file.first_index, file.last_index);
                    let data = fs::read(file_name)?;
                    {
                        // Free the lock to update the rlog_cache with new cache.
                        drop(rlog_cache);
                        self.rlog_cache
                            .write()
                            .unwrap()
                            .add_rlog(peer_id, file, &data);
                    }
                    Cow::from(data)
                };
                let compressed_data = match self.rlog_compression_type {
                    CompressionType::Lz4Compression => {
                        let mut chunk = Vec::with_capacity(data.len());
                        compress_lz4(&data, &mut chunk)?;
                        Cow::Owned(chunk)
                    }
                    _ => Cow::Borrowed(data.as_ref()),
                };
                let mut backup_file = RaftLogBackupFile::default();
                backup_file.peer_id = peer_id;
                backup_file.start_off = object.len() as u64;
                object.put_slice(compressed_data.as_ref());
                backup_file.end_off = object.len() as u64;
                backup_file.first_index = file.first_index;
                backup_file.last_index = file.last_index;
                keyspace_meta.mut_files().push(backup_file);

                total_file_cnt += 1;
            }
            rlog_meta.mut_raft_logs().insert(keyspace_id, keyspace_meta);
        }

        info!("{}: backup raft log files", store_id;
            "total_file" => total_file_cnt, "total_size" => object.len(),
            "cached_file" => cached_file_cnt, "cached_size" => cached_file_size);

        store_meta.raft_meta_start_off = object.len() as u64;
        let meta = rlog_meta.write_to_bytes().unwrap();
        object.put_slice(&meta);

        Ok((object_key, object.freeze()))
    }

    fn backup_wal(
        &mut self,
        backup_meta: &mut StoreBackupMeta,
        wal_epoch: u32,
        start_off: u64,
        end_off: u64,
    ) -> Result<Vec<(String, Bytes)>> {
        let wal_file_name = wal_file_name(&self.dir, wal_epoch);
        let mut wal_file = fs::File::open(wal_file_name)?;
        let mut chunks = vec![];
        let mut total_size = 0;
        let backup_size = end_off - start_off;
        while total_size < backup_size {
            let chunk_size = min(MAX_WAL_CHUNK_SIZE, backup_size - total_size);
            let chunk = vec![0u8; chunk_size as usize];
            chunks.push(chunk);
            total_size += chunk_size;
        }
        let mut objects = vec![];
        let mut offset = start_off;
        if offset > 0 {
            wal_file.seek(SeekFrom::Start(offset))?;
        }
        for mut chunk in chunks.drain(..) {
            wal_file.read_exact(chunk.as_mut_slice())?;
            let mut wal_chunk = WalChunk::default();
            wal_chunk.set_epoch(wal_epoch);
            wal_chunk.set_start_off(offset);
            wal_chunk.set_end_off(offset + chunk.len() as u64);
            let wal_key = wal_file_key(
                backup_meta.get_store_id(),
                wal_chunk.get_epoch(),
                wal_chunk.get_start_off(),
                wal_chunk.get_end_off(),
            );
            backup_meta.mut_wal_chunks().push(wal_chunk);
            offset += chunk.len() as u64;
            objects.push((wal_key, Bytes::from(chunk)));
        }
        Ok(objects)
    }

    fn incremental_backup(&mut self, mut task: BackupTask) {
        let engine_id = self.manifest.get_engine_id();
        let wal_epoch = self.manifest.epoch_id + 1;
        // If epoch is not matched, fallback to full backup.
        if wal_epoch != task.config.wal_epoch {
            warn!(
                "Fallback to full backup as wal epoch changed, cur: {}, input:{}",
                wal_epoch, task.config.wal_epoch
            );
            task.config.incremental = false;
            task.config.start_offset = 0;
            return self.full_backup(task);
        }
        let ob_start_time = Instant::now();
        if task.file_off < task.config.start_offset {
            let msg = format!(
                "WAL offset invalid, current {}, given start {}",
                task.file_off, task.config.start_offset
            );
            return backup_callback(task, Err(msg), "incr_fail", ob_start_time);
        }
        info!(
            "Engine {} start incremental backup task, epoch {}",
            engine_id, wal_epoch
        );
        let mut backup_meta = StoreBackupMeta::default();
        backup_meta.set_store_id(engine_id);
        let mut objects = vec![];
        match self.backup_wal(
            &mut backup_meta,
            wal_epoch,
            task.config.start_offset,
            task.file_off,
        ) {
            Ok(mut objs) => objects.append(&mut objs),
            Err(e) => {
                return backup_callback(
                    task,
                    Err(format!("Backup WAL failed {:?}", e)),
                    "incr_fail",
                    ob_start_time,
                );
            }
        }
        let total_size: usize = objects.iter().map(|(_, data)| data.len()).sum();
        info!(
            "incremental backup read file count: {}, size: {}",
            objects.len(),
            total_size
        );
        // Starts a background task in case the object storage is slow and blocking WAL
        // compaction.
        thread::spawn(move || {
            if let Err(err) = task.object_storage.put_objects(objects) {
                return backup_callback(task, Err(err), "incr_fail", ob_start_time);
            }
            backup_callback(task, Ok(backup_meta), "incr_success", ob_start_time);
        });
    }
}

/// Returns raft logs within a target index range from a given rlog file.
///
/// - `dir`: rlog file directory
/// - `peer_id`: rlog peer id
/// - `file_first_idx`: rlog file first index
/// - `file_last_idx`: rlog file last index
/// - `start_idx`: start index of the target range (inclusive)
/// - `end_idx`: end index of the target range (inclusive)
pub(crate) fn fetch_entries_from_rlog(
    dir: &Path,
    peer_id: u64,
    file_first_idx: u64,
    file_last_idx: u64,
    start_idx: u64, // inclusive
    end_idx: u64,   // inclusive
) -> Result<Vec<RaftLogOp>> {
    if start_idx > end_idx {
        return Ok(Vec::new());
    }
    if start_idx < file_first_idx || end_idx > file_last_idx {
        return Err(Error::Other(format!(
            "peer {} index range [{}, {}] out of file range [{}, {}]",
            peer_id, start_idx, end_idx, file_first_idx, file_last_idx
        )));
    }

    // See format in Worker::write_raft_log_files
    let file = File::open(raft_log_file_name(
        dir,
        peer_id,
        file_first_idx,
        file_last_idx,
    ))?;
    let mut reader = BufReader::new(file);

    // Step 1: read rlog header.
    let mut header_buf = [0u8; RlogHeader::len()];
    reader.read_exact(&mut header_buf)?;
    let header = RlogHeader::decode(&header_buf)?;

    // Step 2: read end offsets.
    let mut end_offs_buf = vec![0u8; 4 * header.count as usize];
    reader.read_exact(&mut end_offs_buf)?;
    let end_offs: Vec<u32> = end_offs_buf
        .chunks_exact(4)
        .map(LittleEndian::read_u32)
        .collect();
    for i in 1..header.count as usize {
        debug_assert!(
            end_offs[i - 1] < end_offs[i],
            "corrupted rlog file, peer {}, file range [{},{}], \
            end offset[{}]={} > {}",
            peer_id,
            file_first_idx,
            file_last_idx,
            i - 1,
            end_offs[i - 1],
            end_offs[i]
        );
    }

    // Helper function to get the start and end offsets of a log entry.
    let entry_offsets = |log_idx: u64| -> (usize, usize) {
        let i = (log_idx - file_first_idx) as usize;
        (
            if i == 0 { 0 } else { end_offs[i - 1] as usize },
            end_offs[i] as usize,
        )
    };

    // Step 3: read and decode the raft log entries.
    // RaftLogFile format:
    // RlogHeader + [end_offsets] + [RaftLogOp] + [RaftLogOp] + ...
    let (buf_start, _) = entry_offsets(start_idx);
    reader.seek(SeekFrom::Start(
        (RlogHeader::len() + 4 * header.count as usize + buf_start) as u64,
    ))?;

    let mut result = Vec::with_capacity((end_idx - start_idx + 1) as usize);
    let mut log_buf: Vec<u8> = Vec::new();
    for log_idx in start_idx..=end_idx {
        let (log_start, log_end) = entry_offsets(log_idx);
        let len = log_end - log_start;
        log_buf.resize(len, 0);
        reader.read_exact(&mut log_buf)?;
        let (log_bytes, checksum_bytes) = log_buf.split_at(len - 4);
        let checksum = LittleEndian::read_u32(checksum_bytes);
        let actual_checksum = crc32c::crc32c(log_bytes);
        if checksum != actual_checksum {
            return Err(Error::Other(format!(
                "rlog checksum mismatch, peer {}, file range [{},{}], \
                idx {}, expected {:x}, actual {:x}",
                peer_id, file_first_idx, file_last_idx, log_idx, checksum, actual_checksum
            )));
        }
        let entry = RaftLogOp::decode(log_bytes);
        result.push(entry);
    }
    Ok(result)
}

pub(crate) fn wal_file_name(dir: &Path, epoch_id: u32) -> PathBuf {
    let idx = epoch_to_idx(epoch_id);
    dir.join(format!("{}.wal", idx))
}

// Compact workflow:
// 1. ServiceWorker rotates the WAL and sends `Task::Compact`.
// 2. BgServiceWorker loads or reuses the WriteBatch, splits it into
//    sub-batches, and runs those sub-batches in parallel via
//    `SubCompactionPool`.
// 3. BgServiceWorker waits for every sub-batch of the current epoch to finish,
//    then applies the manifest change and advances `compacted_epoch`.
// 4. Only one epoch is in-flight on the bg worker at a time, so publication and
//    memory budgeting stay serialized at the epoch boundary.
pub enum Task {
    Compact {
        epoch_id: u32,
        // cache write batch for compact.
        compact_wb: Option<WriteBatch>,
        // Normally, a snapshot will be taken and uploaded to DFS every `EPOCH_SNAPSHOT_LEN`
        // epoches. When this set, will upload a snapshot immediately.
        require_snapshot: bool,
        attempt: usize,
    },
    HeavyBackup(BackupTask),
    Close {
        force: bool,
    },
    Snapshot,
}

#[derive(Default, Debug, Serialize, Deserialize)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
// If incremental is true, backup the same `epoch` WAL from the `start_offset`
pub struct BackupConfig {
    pub cluster_id: u64,
    pub store_id: u64,
    pub incremental: bool,
    pub wal_epoch: u32,
    pub start_offset: u64,
    pub lightweight: bool,
    pub backup_ts: Option<u64>,
    pub backup_ts_wait_secs: Option<u64>,
    pub backup_ts_ttl_secs: Option<u64>,
}

// Ref `BACKUP_TS_WAIT_TIMEOUT_DEFAULT` & `BACKUP_TS_TTL_DEFAULT` in
// `native_br`.
const BACKUP_TS_WAIT_SECS_DEFAULT: u64 = 30;
const BACKUP_TS_TTL_SECS_DEFAULT: u64 = 60;

impl BackupConfig {
    pub fn backup_ts_wait_timeout(&self) -> Duration {
        Duration::from_secs(
            self.backup_ts_wait_secs
                .unwrap_or(BACKUP_TS_WAIT_SECS_DEFAULT),
        )
    }

    pub fn backup_ts_ttl(&self) -> Duration {
        Duration::from_secs(
            self.backup_ts_ttl_secs
                .unwrap_or(BACKUP_TS_TTL_SECS_DEFAULT),
        )
    }
}

pub struct BackupTask {
    pub object_storage: Box<dyn ObjectStorage>,
    pub callback: Box<dyn FnOnce(std::result::Result<StoreBackupMeta, String>) + Send>,
    pub(crate) file_off: u64,
    pub(crate) config: BackupConfig,
}

impl BackupTask {
    pub fn new(
        object_storage: Box<dyn ObjectStorage>,
        callback: Box<dyn FnOnce(std::result::Result<StoreBackupMeta, String>) + Send>,
        config: BackupConfig,
    ) -> Self {
        Self {
            file_off: 0,
            object_storage,
            callback,
            config,
        }
    }

    pub fn is_lightweight(&self) -> bool {
        self.config.lightweight
    }
}

pub(crate) fn backup_callback(
    task: BackupTask,
    ret: std::result::Result<StoreBackupMeta, String>,
    label: &str,
    ob_start_time: Instant,
) {
    RFENGINE_BACKUP_COUNTER.with_label_values(&[label]).inc();
    if ret.is_ok() {
        RFENGINE_BACKUP_DURATION_HISTOGRAM
            .with_label_values(&[label])
            .observe(ob_start_time.saturating_elapsed_secs());
    }
    (task.callback)(ret);
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        fs, iter,
        panic::{self, AssertUnwindSafe},
        sync::{
            atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering as AtomicOrdering},
            Arc as StdArc,
        },
    };

    use bytes::Buf;
    use engine_traits::{GetObjectOptions, ListObjectContent, ObjectStorage};
    use kvproto::raft_serverpb::RegionLocalState;
    use protobuf::Message;
    use rand::{distributions::Alphanumeric, Rng};
    use rfenginepb::{ChangeSet, PeerState, StoreBackupMeta, StoreRaftLogBackupMeta};
    use tikv_util::defer;

    use super::*;
    use crate::{
        compact::write_raft_log_files,
        dfs_worker,
        log_batch::{RaftLogOp, RaftLogs},
        manifest::{persist_change_set, Manifest},
        raft_log_file_name, region_state_key, store_raft_log_file_key,
        test_util::{get_txn_endkey_prefix, get_txn_startkey_prefix, init_logger},
        write_batch::PeerBatch,
        BgServiceWorker, RfEngine, RfEngineConfig, WalWriter, WriterType,
    };

    const RANDOM_STR_MAX_LEN: usize = 1024;

    struct DummyObjectStorage;

    impl ObjectStorage for DummyObjectStorage {
        fn put_objects(&self, _: Vec<(String, Bytes)>) -> std::result::Result<(), String> {
            Ok(())
        }

        fn get_objects(
            &self,
            _: Vec<(String, GetObjectOptions)>,
            _: Option<&engine_traits::ObjectCacheWithHook>,
        ) -> std::result::Result<Vec<(String, Bytes)>, String> {
            Ok(vec![])
        }

        fn list_objects(
            &self,
            _: &str,
            _: Option<&str>,
            _: Option<u32>,
        ) -> std::result::Result<(Vec<ListObjectContent>, Option<String>), String> {
            Ok((vec![], None))
        }
    }

    fn generate_random_str() -> Vec<u8> {
        let mut rng = rand::thread_rng();
        let len = rng.gen::<usize>() % RANDOM_STR_MAX_LEN + 1;
        iter::repeat(())
            .map(|()| rng.sample(Alphanumeric))
            .take(len)
            .collect()
    }

    fn new_peer_batch_with_payload(
        peer_id: u64,
        region_id: u64,
        log_count: usize,
        payload_len: usize,
    ) -> PeerBatch {
        let mut peer_batch = PeerBatch::new(peer_id, region_id);
        for index in 1..=log_count {
            peer_batch.append_raft_log(RaftLogOp {
                index: index as u64,
                term: index as u32,
                e_type: 1,
                context: 0,
                data: vec![b'x'; payload_len].into(),
            });
        }
        peer_batch
    }

    fn write_keyspace_state(peer_meta: &mut rfenginepb::PeerMeta, keyspace: u32) {
        let mut state = PeerState::default();
        // mock a fake keyspace epoch version.
        let region_epoch = 10;
        state.key = region_state_key(region_epoch - 1).to_vec();
        let mut local_stat = RegionLocalState::default();
        local_stat.mut_region().start_key = get_txn_startkey_prefix(keyspace - 1).to_vec();
        local_stat.mut_region().end_key = get_txn_endkey_prefix(keyspace - 1).to_vec();
        state.value = local_stat.write_to_bytes().unwrap();
        peer_meta.mut_states().push(state.clone());

        state.key = region_state_key(region_epoch).to_vec();
        local_stat.mut_region().start_key = get_txn_startkey_prefix(keyspace).to_vec();
        local_stat.mut_region().end_key = get_txn_endkey_prefix(keyspace).to_vec();
        state.value = local_stat.write_to_bytes().unwrap();
        peer_meta.mut_states().push(state);
    }

    #[rstest::rstest]
    #[case(false, false)]
    #[case::with_cache(true, false)]
    #[case::with_cache_and_compress(true, true)]
    fn test_backup_raft_log_files(#[case] with_cache: bool, #[case] with_compress: bool) {
        init_logger();
        let tmp_dir = tempfile::tempdir().unwrap();
        let tmp_path = tmp_dir.path();
        defer!(fs::remove_dir_all(tmp_path).unwrap());
        let (_tx, rx) = tikv_util::mpsc::unbounded();
        let engine_id = 999;
        let manifest = Manifest::open(tmp_path, AtomicU64::new(engine_id).into()).unwrap();
        let rate_limiter = Arc::new(IoRateLimiter::new_for_test());
        let mut worker = BgServiceWorker::new(
            tmp_path.to_path_buf(),
            rx,
            manifest,
            AtomicU32::new(0).into(),
            None,
            None,
            dfs_worker::Healthy::default(),
            rate_limiter,
            Arc::new(AtomicUsize::default()),
            u32::MAX,
            Arc::new(ArcSwap::default()),
            SubCompactionPool::new(1),
            1,
            Arc::default(),
        );
        worker.rlog_cache = Arc::new(RwLock::from(if with_cache {
            RlogCache::new(RANDOM_STR_MAX_LEN * 80, RANDOM_STR_MAX_LEN / 2)
        } else {
            RlogCache::none()
        }));
        worker.rlog_compression_type = if with_compress {
            CompressionType::Lz4Compression
        } else {
            CompressionType::NoCompression
        };

        let epoch = 990;
        let mut cs = ChangeSet::new();
        cs.epoch_id = epoch;
        let mut peer_rlog_files = HashMap::new();
        let mut total_file_cnt = 0;
        let mut cached_file_cnt = 0;
        for i in 100..203 {
            // peers
            let peer_id = i;
            let mut meta_pb = rfenginepb::PeerMeta::new();
            meta_pb.set_peer_id(peer_id);
            meta_pb.set_region_id(peer_id * 2);
            meta_pb.set_truncated_index(i * 10);
            let keyspace = (peer_id / 5) as u32;
            write_keyspace_state(&mut meta_pb, keyspace);
            let mut files = vec![];
            for j in 0..10 {
                // files
                let mut raft_log_file = rfenginepb::RaftLogFile::default();
                let first_index = j * 100 + 1;
                let last_index = (j + 1) * 100;
                raft_log_file.set_first_index(first_index);
                raft_log_file.set_last_index(last_index);
                let file_name = raft_log_file_name(tmp_path, peer_id, first_index, last_index);
                let content = generate_random_str();
                fs::write(file_name, &content).unwrap();
                let is_cached =
                    worker
                        .rlog_cache
                        .write()
                        .unwrap()
                        .add_rlog(peer_id, &raft_log_file, &content);
                cached_file_cnt += is_cached as usize;
                meta_pb.mut_files().push(raft_log_file);
                files.push(content);
                total_file_cnt += 1;
            }
            peer_rlog_files.insert(peer_id, files);
            cs.mut_peers().push(meta_pb);
        }
        assert!(!with_cache || cached_file_cnt > 0);
        let mut store_meta = StoreBackupMeta::default();
        let (key, object) = worker
            .backup_raft_log_files(&cs, &mut store_meta, false)
            .unwrap();
        let raft_file_key = store_raft_log_file_key(engine_id, epoch);
        assert_eq!(raft_file_key, key);
        let mut raft_meta = StoreRaftLogBackupMeta::default();
        let size = object.len();
        let meta_bytes = &object.chunk()[store_meta.raft_meta_start_off as usize..size];
        raft_meta.merge_from_bytes(meta_bytes).unwrap();
        assert_eq!(raft_meta.get_header().version, 2);
        let header = raft_meta.get_header();
        if with_compress {
            assert_eq!(header.compression_type, 1);
        } else {
            assert_eq!(header.compression_type, 0);
        };

        let mut ret_file_cnt = 0;
        for (keyspace_id, keyspace_data) in raft_meta.take_raft_logs() {
            assert_eq!(keyspace_id, keyspace_data.get_keyspace_id());
            for file in keyspace_data.get_files() {
                let peer_id = file.peer_id;
                assert_eq!(keyspace_id as u64, peer_id / 5);
                let data = if with_compress {
                    decompress_lz4(&object.chunk()[file.start_off as usize..file.end_off as usize])
                        .unwrap()
                } else {
                    object.chunk()[file.start_off as usize..file.end_off as usize].to_vec()
                };
                let rlog_files = peer_rlog_files[&peer_id].clone();
                let idx = ((file.first_index - 1) / 100) as usize;
                let file_data = rlog_files[idx].clone();
                assert_eq!(
                    file_data.len(),
                    data.len(),
                    "peer id {}, index {}-{}",
                    peer_id,
                    file.first_index,
                    file.last_index
                );
                assert_eq!(
                    &file_data, &data,
                    "peer id {}, index {}-{}",
                    peer_id, file.first_index, file.last_index
                );
                ret_file_cnt += 1;
            }
        }
        assert_eq!(ret_file_cnt, total_file_cnt);
    }

    fn generate_rlog_files(
        worker: &mut BgServiceWorker,
        raft_logs: &mut RaftLogs,
        peer_id: u64,
        region_id: u64,
        first_index: u64,
        last_index: u64,
    ) -> (rfenginepb::RaftLogFile, bool /* is_cached */) {
        let mut peer_batch = PeerBatch::new(peer_id, region_id);
        for index in first_index..=last_index {
            let op = RaftLogOp {
                index,
                term: index as u32,
                e_type: 1,
                context: 2,
                data: generate_random_str().into(),
            };
            peer_batch.append_raft_log(op.clone());
            raft_logs.append(op);
        }
        let rlog_epoch = 3;
        let files = write_raft_log_files(
            worker.dir.as_path(),
            worker.manifest.get_engine_id(),
            worker.rate_limiter.clone(),
            worker.rlog_cache.clone(),
            worker.rlog_file_size,
            peer_batch,
            rlog_epoch,
        )
        .unwrap();
        assert!(files.len() == 1);
        let written = files.into_iter().next().unwrap();
        let file = written.meta;
        let is_cached = written.is_cached;
        assert!(file.last_term == last_index as u32);
        assert!(file.epoch_id == rlog_epoch);
        (file, is_cached)
    }

    #[rstest::rstest]
    #[case(false, false)]
    #[case::with_cache(true, false)]
    #[case::with_cache_and_compress(true, true)]
    fn test_backup_and_load_raft_log_files(#[case] with_cache: bool, #[case] with_compress: bool) {
        init_logger();
        let tmp_dir = tempfile::tempdir().unwrap();
        let tmp_path = tmp_dir.path();
        defer!(fs::remove_dir_all(tmp_path).unwrap());
        let (_tx, rx) = tikv_util::mpsc::unbounded();
        let engine_id = 1999;
        let manifest = Manifest::open(tmp_path, AtomicU64::new(engine_id).into()).unwrap();
        let rate_limiter = Arc::new(IoRateLimiter::new_for_test());
        let mut worker = BgServiceWorker::new(
            tmp_path.to_path_buf(),
            rx,
            manifest,
            AtomicU32::new(0).into(),
            None,
            None,
            dfs_worker::Healthy::default(),
            rate_limiter,
            Arc::new(AtomicUsize::default()),
            u32::MAX,
            Arc::new(ArcSwap::default()),
            SubCompactionPool::new(1),
            2,
            Arc::default(),
        );
        worker.rlog_cache = Arc::new(RwLock::from(if with_cache {
            RlogCache::new(RANDOM_STR_MAX_LEN * 100 * 5, RANDOM_STR_MAX_LEN * 100 / 2)
        } else {
            RlogCache::none()
        }));
        worker.rlog_compression_type = if with_compress {
            CompressionType::Lz4Compression
        } else {
            CompressionType::NoCompression
        };

        let mut cs = ChangeSet::new();
        let mut peer_data_map = HashMap::new();
        let peers_range = 100..150;
        let mut total_file_cnt = 0;
        let mut cached_file_cnt = 0;
        for i in peers_range.clone() {
            let peer_id = i;
            let region_id = peer_id * 2;
            let mut meta_pb = rfenginepb::PeerMeta::new();
            meta_pb.set_peer_id(peer_id);
            meta_pb.set_region_id(region_id);
            meta_pb.set_truncated_index(0);
            let keyspace_id = i as u32 / 10;
            write_keyspace_state(&mut meta_pb, keyspace_id);
            let mut peer_raft_log = RaftLogs::default();
            for j in 0..10 {
                let first_index = j * 100 + 1;
                let last_index = (j + 1) * 100;
                let (raft_log_file, is_cached) = generate_rlog_files(
                    &mut worker,
                    &mut peer_raft_log,
                    peer_id,
                    region_id,
                    first_index,
                    last_index,
                );
                meta_pb.mut_files().push(raft_log_file);
                total_file_cnt += 1;
                cached_file_cnt += is_cached as usize;
            }
            cs.mut_peers().push(meta_pb);
            cs.epoch_id += 1;
            peer_data_map.insert(peer_id, peer_raft_log);
        }
        assert!(!with_cache || cached_file_cnt > 0);

        // 1. backup
        let mut store_meta = StoreBackupMeta::default();
        let (key, object) = worker
            .backup_raft_log_files(&cs, &mut store_meta, false)
            .unwrap();
        let raft_file_key = store_raft_log_file_key(engine_id, cs.epoch_id);
        assert_eq!(raft_file_key, key);

        let mut raft_meta = StoreRaftLogBackupMeta::default();
        let size = object.len();
        let meta_bytes = &object.chunk()[store_meta.raft_meta_start_off as usize..size];
        raft_meta.merge_from_bytes(meta_bytes).unwrap();
        assert_eq!(raft_meta.get_header().version, 2);
        let header = raft_meta.get_header();
        if with_compress {
            assert_eq!(header.compression_type, 1);
        } else {
            assert_eq!(header.compression_type, 0);
        };
        // 2. restore to new dir
        let tmp_dir2 = tempfile::tempdir().unwrap();
        let tmp_path2 = tmp_dir2.path();
        defer!(fs::remove_dir_all(tmp_path2).unwrap());
        // restore raft log files by keyspace
        let mut restore_file_cnt = 0;
        for (keyspace_id, keyspace_data) in raft_meta.take_raft_logs() {
            assert_eq!(keyspace_id, keyspace_data.get_keyspace_id());
            for file in keyspace_data.get_files() {
                let peer_id = file.peer_id;
                assert_eq!(peer_id / 10, keyspace_id as u64);
                let data = if with_compress {
                    decompress_lz4(&object.chunk()[file.start_off as usize..file.end_off as usize])
                        .unwrap()
                } else {
                    object.chunk()[file.start_off as usize..file.end_off as usize].to_vec()
                };
                let file_name =
                    raft_log_file_name(tmp_path2, peer_id, file.first_index, file.last_index);
                fs::write(file_name, data).unwrap();
                restore_file_cnt += 1;
            }
        }
        assert_eq!(total_file_cnt, restore_file_cnt);
        // restore manifest file
        let manifest = Manifest::open(tmp_path2, AtomicU64::new(engine_id).into()).unwrap();
        persist_change_set(&manifest.file, 0, &cs).unwrap();

        // 3. open RfEngine with restored dir.
        let wal_size = 4 * 1024 * 1024;
        let mut cfg = RfEngineConfig::new(wal_size);
        cfg.batch_compression_threshold = tikv_util::config::ReadableSize(1024);
        // Hack wal file to let RfEngine::open pass.
        let mut wal_writer = WalWriter::new(
            tmp_path2,
            AtomicU64::new(engine_id).into(),
            &cfg,
            AtomicU32::new(cs.epoch_id + 1).into(),
            WriterType::Sync,
        );
        wal_writer.open_file(cs.epoch_id + 1, 0).unwrap();
        // checksum inner should succeeds.
        let engine = RfEngine::open(tmp_path2, &cfg, None, None).unwrap();
        // 4. Check peer data, restored data should be same with previous one.
        for peer_id in peers_range {
            let cache_peer_data = peer_data_map.get(&peer_id).unwrap();
            for index in 1..=1000 {
                let entry1 = cache_peer_data.get(index);
                let entry2 = engine.get_raft_entry(peer_id, index);
                assert_eq!(entry1, entry2);
            }
        }
    }

    #[test]
    fn test_get_keyspace_id_from_peer() {
        init_logger();
        let mut peer_meta = rfenginepb::PeerMeta::default();
        assert_eq!(BgServiceWorker::get_keyspace_id_from_peer(1, &peer_meta), 0);
        write_keyspace_state(&mut peer_meta, 100);
        write_keyspace_state(&mut peer_meta, 200);
        assert_eq!(
            BgServiceWorker::get_keyspace_id_from_peer(1, &peer_meta),
            200
        );
    }

    #[test]
    fn test_handle_close_shuts_down_idle_pool() {
        init_logger();
        let tmp_dir = tempfile::tempdir().unwrap();
        let tmp_path = tmp_dir.path();
        defer!(fs::remove_dir_all(tmp_path).unwrap());
        let (_tx, rx) = tikv_util::mpsc::unbounded();

        let manifest = Manifest::open(tmp_path, AtomicU64::new(1).into()).unwrap();
        let compacted_epoch = Arc::new(AtomicU32::new(0));
        let mut worker = BgServiceWorker::new(
            tmp_path.to_path_buf(),
            rx,
            manifest,
            compacted_epoch.clone(),
            None,
            None,
            dfs_worker::Healthy::default(),
            Arc::new(IoRateLimiter::new_for_test()),
            Arc::new(AtomicUsize::default()),
            u32::MAX,
            Arc::new(ArcSwap::default()),
            SubCompactionPool::new(1),
            1,
            Arc::default(),
        );
        worker.handle_close(false);
        assert_eq!(worker.manifest.epoch_id, 0);
        assert_eq!(compacted_epoch.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn test_wait_retry_delay_defers_later_compacts() {
        init_logger();
        let tmp_dir = tempfile::tempdir().unwrap();
        let tmp_path = tmp_dir.path();
        defer!(fs::remove_dir_all(tmp_path).unwrap());
        let (tx, rx) = tikv_util::mpsc::unbounded();

        let manifest = Manifest::open(tmp_path, AtomicU64::new(1).into()).unwrap();
        let mut worker = BgServiceWorker::new(
            tmp_path.to_path_buf(),
            rx,
            manifest,
            AtomicU32::new(0).into(),
            None,
            None,
            dfs_worker::Healthy::default(),
            Arc::new(IoRateLimiter::new_for_test()),
            Arc::new(AtomicUsize::default()),
            u32::MAX,
            Arc::new(ArcSwap::default()),
            SubCompactionPool::new(1),
            1,
            Arc::default(),
        );
        tx.send(Task::Compact {
            epoch_id: 7,
            compact_wb: None,
            require_snapshot: false,
            attempt: 0,
        })
        .unwrap();

        assert!(matches!(
            worker.wait_retry_delay(Duration::from_millis(1)),
            RetryWaitOutcome::RetryNow
        ));
        assert_eq!(worker.deferred_tasks.len(), 1);
        match worker.deferred_tasks.pop_front().unwrap() {
            Task::Compact {
                epoch_id,
                compact_wb,
                require_snapshot,
                attempt,
            } => {
                assert_eq!(epoch_id, 7);
                assert!(compact_wb.is_none());
                assert!(!require_snapshot);
                assert_eq!(attempt, 0);
            }
            _ => panic!("unexpected deferred task variant"),
        }
    }

    #[test]
    fn test_wait_retry_delay_processes_close() {
        init_logger();
        let tmp_dir = tempfile::tempdir().unwrap();
        let tmp_path = tmp_dir.path();
        defer!(fs::remove_dir_all(tmp_path).unwrap());
        let (tx, rx) = tikv_util::mpsc::unbounded();

        let manifest = Manifest::open(tmp_path, AtomicU64::new(1).into()).unwrap();
        let mut worker = BgServiceWorker::new(
            tmp_path.to_path_buf(),
            rx,
            manifest,
            AtomicU32::new(0).into(),
            None,
            None,
            dfs_worker::Healthy::default(),
            Arc::new(IoRateLimiter::new_for_test()),
            Arc::new(AtomicUsize::default()),
            u32::MAX,
            Arc::new(ArcSwap::default()),
            SubCompactionPool::new(1),
            1,
            Arc::default(),
        );
        tx.send(Task::Close { force: true }).unwrap();

        assert!(matches!(
            worker.wait_retry_delay(Duration::from_secs(1)),
            RetryWaitOutcome::Closed
        ));
        assert!(worker.shutdown_requested);
    }

    #[test]
    fn test_wait_retry_delay_defers_heavy_backup() {
        init_logger();
        let tmp_dir = tempfile::tempdir().unwrap();
        let tmp_path = tmp_dir.path();
        defer!(fs::remove_dir_all(tmp_path).unwrap());
        let (tx, rx) = tikv_util::mpsc::unbounded();

        let manifest = Manifest::open(tmp_path, AtomicU64::new(1).into()).unwrap();
        let mut worker = BgServiceWorker::new(
            tmp_path.to_path_buf(),
            rx,
            manifest,
            AtomicU32::new(0).into(),
            None,
            None,
            dfs_worker::Healthy::default(),
            Arc::new(IoRateLimiter::new_for_test()),
            Arc::new(AtomicUsize::default()),
            u32::MAX,
            Arc::new(ArcSwap::default()),
            SubCompactionPool::new(1),
            1,
            Arc::default(),
        );
        let callback_called = StdArc::new(AtomicBool::new(false));
        let callback_flag = callback_called.clone();
        tx.send(Task::HeavyBackup(BackupTask::new(
            Box::new(DummyObjectStorage),
            Box::new(move |_| {
                callback_flag.store(true, AtomicOrdering::SeqCst);
            }),
            BackupConfig::default(),
        )))
        .unwrap();

        assert!(matches!(
            worker.wait_retry_delay(Duration::from_millis(1)),
            RetryWaitOutcome::RetryNow
        ));
        assert!(!callback_called.load(AtomicOrdering::SeqCst));
        assert_eq!(worker.deferred_tasks.len(), 1);
        match worker.deferred_tasks.pop_front().unwrap() {
            Task::HeavyBackup(_) => {}
            _ => panic!("unexpected deferred task variant"),
        }
    }

    #[test]
    fn test_handle_compact_retry_exhausted_cleans_up_cached_wb_slot() {
        init_logger();
        let tmp_dir = tempfile::tempdir().unwrap();
        let (_tx, rx) = tikv_util::mpsc::unbounded();
        let pending_compact_wb_count = Arc::new(AtomicUsize::new(1));

        let manifest = Manifest::open(tmp_dir.path(), AtomicU64::new(1).into()).unwrap();
        let mut worker = BgServiceWorker::new(
            tmp_dir.path().to_path_buf(),
            rx,
            manifest,
            Arc::new(AtomicU32::new(0)),
            None,
            None,
            dfs_worker::Healthy::default(),
            Arc::new(IoRateLimiter::new_for_test()),
            pending_compact_wb_count.clone(),
            u32::MAX,
            Arc::new(ArcSwap::default()),
            SubCompactionPool::new(1),
            1,
            Arc::default(),
        );

        let result = panic::catch_unwind(AssertUnwindSafe(|| {
            worker.handle_compact_retry_exhausted(
                42,
                COMPACT_RETRY_TIMES,
                true,
                &Error::Other("injected failure".to_owned()),
            );
        }));
        assert!(result.is_err());
        assert_eq!(pending_compact_wb_count.load(Ordering::SeqCst), 0);
        assert!(!worker.healthy.is_healthy(42));
    }

    #[test]
    fn test_build_sub_batches_balances_skewed_peer_sizes() {
        let heavy_peers =
            (1..=3).map(|peer_id| new_peer_batch_with_payload(peer_id, peer_id * 10, 64, 512));
        let small_peers =
            (101..=103).map(|peer_id| new_peer_batch_with_payload(peer_id, peer_id * 10, 2, 32));
        let peer_batches = heavy_peers.chain(small_peers).collect();

        let sub_batches = build_sub_batches_for_compaction(peer_batches, 2);

        assert_eq!(sub_batches.len(), 3);
        for sub_batch in &sub_batches {
            assert!(sub_batch.len() <= 2);
            assert_eq!(
                sub_batch
                    .iter()
                    .filter(|peer_batch| peer_batch.peer_id <= 3)
                    .count(),
                1
            );
        }
    }

    #[test]
    fn test_build_sub_batches_trims_logs_covered_by_truncated_idx() {
        let mut peer_batch = new_peer_batch_with_payload(1, 10, 8, 16);
        peer_batch.meta.truncated_idx = 5;

        let sub_batches = build_sub_batches_for_compaction(vec![peer_batch], 2);

        assert_eq!(sub_batches.len(), 1);
        assert_eq!(sub_batches[0].len(), 1);
        let trimmed = &sub_batches[0][0];
        assert_eq!(trimmed.truncated_idx, 5);
        assert_eq!(trimmed.raft_logs.front().map(|log| log.index), Some(6));
        assert_eq!(trimmed.raft_logs.back().map(|log| log.index), Some(8));
        assert_eq!(trimmed.raft_logs.len(), 3);
    }

    #[test]
    fn test_fetch_entries_from_rlog() {
        init_logger();
        let tmp_dir = tempfile::tempdir().unwrap();
        let tmp_path = tmp_dir.path();
        defer!(fs::remove_dir_all(tmp_path).unwrap());
        let (_tx, rx) = tikv_util::mpsc::unbounded();

        let manifest = Manifest::open(tmp_path, AtomicU64::new(1).into()).unwrap();
        let rate_limiter = Arc::new(IoRateLimiter::new_for_test());
        let mut worker = BgServiceWorker::new(
            tmp_path.to_path_buf(),
            rx,
            manifest,
            AtomicU32::new(0).into(),
            None,
            None,
            dfs_worker::Healthy::default(),
            rate_limiter,
            Arc::new(AtomicUsize::default()),
            u32::MAX,
            Arc::new(ArcSwap::default()),
            SubCompactionPool::new(1),
            2,
            Arc::default(),
        );

        let peer_id = 1001;
        let (raft_log_file, _) = generate_rlog_files(
            &mut worker,
            &mut RaftLogs::default(),
            peer_id,
            1000, // region id
            10,   // first_index
            20,   // last_index
        );

        for (start_idx, end_idx, expected_len) in vec![
            // Success cases
            (11, 10, Ok(0)),
            (10, 10, Ok(1)),
            (15, 15, Ok(1)),
            (20, 20, Ok(1)),
            (15, 19, Ok(5)),
            (10, 15, Ok(6)),
            (10, 20, Ok(11)),
            // Failure cases
            (9, 9, Err(())),
            (21, 21, Err(())),
            (9, 10, Err(())),
            (10, 21, Err(())),
            (9, 21, Err(())),
        ] {
            let result = fetch_entries_from_rlog(
                tmp_path,
                peer_id,
                raft_log_file.first_index,
                raft_log_file.last_index,
                start_idx,
                end_idx,
            );
            match expected_len {
                Ok(expected_len) => {
                    let logs = result.expect("expected success");
                    assert_eq!(logs.len(), expected_len);
                    for (i, entry) in logs.iter().enumerate() {
                        let expected_idx = start_idx + i as u64;
                        assert_eq!(entry.index, expected_idx);
                        assert_eq!(entry.term, expected_idx as u32);
                    }
                }
                Err(_) => {
                    result.unwrap_err();
                }
            }
        }
    }

    #[test]
    fn test_raft_log_file_size_limit() {
        init_logger();
        let tmp_dir = tempfile::tempdir().unwrap();
        let tmp_path = tmp_dir.path();
        defer!(fs::remove_dir_all(tmp_path).unwrap());
        let (_tx, rx) = tikv_util::mpsc::unbounded();

        let manifest = Manifest::open(tmp_path, AtomicU64::new(1).into()).unwrap();
        let worker = BgServiceWorker::new(
            tmp_path.to_path_buf(),
            rx,
            manifest,
            AtomicU32::new(0).into(),
            None,
            None,
            dfs_worker::Healthy::default(),
            Arc::new(IoRateLimiter::new_for_test()),
            Arc::new(AtomicUsize::default()),
            10 * 1024, // rlog_file_size: 10KB
            Arc::new(ArcSwap::default()),
            SubCompactionPool::new(1),
            1,
            Arc::default(),
        );

        let mut peer_batch = PeerBatch::new(1, 1000);
        for index in 1..=30 {
            let op = RaftLogOp {
                index,
                term: index as u32,
                e_type: 1,
                context: 2,
                data: "a".repeat(1000).into(), // 1000 bytes
            };
            peer_batch.append_raft_log(op.clone());
        }
        let rlog_epoch = 3;
        let files = write_raft_log_files(
            worker.dir.as_path(),
            worker.manifest.get_engine_id(),
            worker.rate_limiter.clone(),
            worker.rlog_cache.clone(),
            worker.rlog_file_size,
            peer_batch,
            rlog_epoch,
        )
        .unwrap();
        // Check that there should be 3 rlog files, each with 10 entries.
        assert_eq!(files.len(), 3);
        for (i, written) in files.iter().enumerate() {
            assert_eq!(written.meta.first_index, (i as u64) * 10 + 1);
            assert_eq!(written.meta.last_index, (i as u64 + 1) * 10);
            assert_eq!(written.meta.last_term, written.meta.last_index as u32);
            assert_eq!(written.meta.epoch_id, rlog_epoch);
        }

        // Test that if a single raft entry exceeds the size limit, an
        // error will be returned.
        let mut peer_batch = PeerBatch::new(1, 1000);
        peer_batch.append_raft_log(RaftLogOp {
            index: 1,
            term: 1,
            e_type: 1,
            context: 2,
            data: "a".repeat(20 * 1024).into(), // 20KB
        });
        let files = write_raft_log_files(
            worker.dir.as_path(),
            worker.manifest.get_engine_id(),
            worker.rate_limiter.clone(),
            worker.rlog_cache.clone(),
            worker.rlog_file_size,
            peer_batch,
            rlog_epoch,
        )
        .unwrap();
        assert_eq!(files.len(), 1);
    }
}
