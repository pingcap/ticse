// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.
use core::ops::Bound::*;
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    fmt::{Display, Formatter},
    fs::File,
    path::{Path, PathBuf},
    sync::{Arc, RwLock},
};

use bytes::BufMut;
use file_system::IoRateLimiter;
use tikv_util::{
    mpsc::Sender,
    sys::SysQuota,
    time::Instant,
    warn,
    worker::{Builder, Runnable, Scheduler, Worker},
    yatp_pool::FuturePool,
};

use crate::{
    bg_service_worker::Task as BgServiceTask, raft_log_file_name, write_batch::PeerBatch,
    RaftLogOp, Result, RlogCache, RlogHeader,
};

/// Tasks submitted to the sub-compaction worker pool.
///
/// - `Start` informs the runner that a new compaction has started and how many
///   sub-compaction units (peer groups) should be expected. The runner will
///   keep internal counters and aggregate results until all sub-units finish.
/// - `Compaction` carries the actual per-peer batches that should be compacted
///   (flush .rlog files). Those are executed on the `FuturePool` provided by
///   the `Worker` and produce `PeerMeta` entries that will be merged later.
/// - `UpdateConfig` updates the configs (thread_count) of the `FuturePool`
///   provided by the `Worker`.
/// - `Close` requests shutdown; graceful close expects all current
///   sub-compactions to be drained before the task is issued, while force close
///   cancels any remaining bookkeeping.
pub(crate) enum SubCompactionTask {
    Start {
        epoch_id: u32,
        peer_count: u64,
        attempt: usize,
    },
    Compaction {
        epoch_id: u32,
        attempt: usize,
        peer_batches: Vec<PeerBatch>,
        rescheduler: Option<Scheduler<SubCompactionTask>>,
    },
    #[allow(unused)]
    UpdateConfig {
        thread_count: usize,
    },
    Close {
        notifier: Sender<u64>,
        force: bool,
    },
}

impl Display for SubCompactionTask {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match *self {
            SubCompactionTask::Start {
                epoch_id,
                peer_count,
                attempt,
            } => {
                write!(
                    f,
                    "StartCompaction epoch={} peer_count={} attempt={}",
                    epoch_id, peer_count, attempt
                )
            }
            SubCompactionTask::Compaction {
                epoch_id,
                attempt,
                ref peer_batches,
                ..
            } => {
                write!(
                    f,
                    "Compaction epoch={} peer_batches_len={} attempt={}",
                    epoch_id,
                    peer_batches.len(),
                    attempt
                )
            }
            SubCompactionTask::UpdateConfig { thread_count } => {
                write!(f, "Update compaction pool size {}", thread_count)
            }
            SubCompactionTask::Close { force, .. } => {
                write!(f, "Close compaction pool force={}", force)
            }
        }
    }
}

pub(crate) struct SubCompactionPool {
    // Notifier used for returning `CompactFinished` to BgServiceWorker.
    notifier: Sender<BgServiceTask>,
    worker: Worker,
}

impl SubCompactionPool {
    pub(crate) fn new(notifier: Sender<BgServiceTask>, thread_count: usize) -> Self {
        let worker = Builder::new("sub-compact-wkr")
            .thread_count(thread_count)
            .thread_count_limits(1, SysQuota::cpu_cores_quota() as usize)
            .create();
        Self { notifier, worker }
    }

    /// Create a scheduler for `SubCompactionTask` that is bound to the
    /// sub-compaction worker pool. The scheduler encapsulates a
    /// `SubCompactionRunner` which receives `SubCompactionTask` items and
    /// runs them on the worker pool.
    ///
    /// Parameters:
    /// - `dir`: target directory where flushed .rlog files will be written.
    /// - `target_file_size`: maximum size for individual rlog files created by
    ///   sub-compaction.
    /// - `rate_limiter`: IO rate limiter used when writing files.
    /// - `rlog_cache`: shared cache to optionally keep small rlogs in memory.
    pub(crate) fn create_scheduler(
        &self,
        // Configurations for flushing sub-compaction rlogs.
        dir: PathBuf,          // target directory of compaction
        target_file_size: u32, // Max size limited to 4GiB
        rate_limiter: Arc<IoRateLimiter>,
        rlog_cache: Arc<RwLock<RlogCache>>,
    ) -> Scheduler<SubCompactionTask> {
        let runner = SubCompactionRunner::new(
            self.notifier.clone(),
            self.worker.pool(),
            dir,
            target_file_size,
            rate_limiter,
            rlog_cache,
        );
        self.worker.start("sub-compact-wkr", runner)
    }
}

struct SubCompactionRunner {
    router: Sender<BgServiceTask>,
    pool: FuturePool,

    dir: PathBuf,
    target_file_size: u32,
    rate_limiter: Arc<IoRateLimiter>,
    rlog_cache: Arc<RwLock<RlogCache>>,
    pending_ctx: Arc<RwLock<PendingContext>>,
}

#[derive(Clone)]
struct PendingContext {
    /// Pending sub compaction tasks with the ascending order by epoch_id.
    ///
    /// Key => epoch_id
    /// Value => pending state for the epoch.
    pending_tasks: BTreeMap<u32, PendingEpoch>,
    pending_peer_metas: HashMap<u32, Vec<rfenginepb::PeerMeta>>,
}

#[derive(Clone, Copy)]
struct PendingEpoch {
    started_at: Instant,
    remaining_peers: u64,
    generated_files: u64,
    cached_files: u64,
    attempt: usize,
    failed: bool,
}

impl SubCompactionRunner {
    pub fn new(
        router: Sender<BgServiceTask>,
        pool: FuturePool,
        dir: PathBuf,
        target_file_size: u32,
        rate_limiter: Arc<IoRateLimiter>,
        rlog_cache: Arc<RwLock<RlogCache>>,
    ) -> Self {
        Self {
            router,
            pool,
            dir,
            target_file_size,
            rate_limiter,
            rlog_cache,
            pending_ctx: Arc::new(RwLock::from(PendingContext {
                pending_peer_metas: HashMap::new(),
                pending_tasks: BTreeMap::new(),
            })),
        }
    }

    /// Checking whether the pending subcompactions whose `epoch_id` less than
    /// the given one are still in progress.
    fn has_pending_sub_compactions(&self, less_than_epoch_id: u32) -> bool {
        let ctx = self.pending_ctx.read().unwrap();
        ctx.pending_tasks
            .range((Unbounded, Excluded(&less_than_epoch_id)))
            .count()
            > 0
    }

    fn handle_compaction_start(&self, epoch_id: u32, sub_compactions: u64, attempt: usize) {
        // Fast-path checks under a read lock to avoid unnecessary write lock.
        {
            let ctx = self.pending_ctx.read().unwrap();
            if let Some(state) = ctx.pending_tasks.get(&epoch_id) {
                // Ignore duplicate or stale starts. A larger attempt replaces
                // the failed state for the same epoch.
                if state.attempt > attempt || (state.attempt == attempt && !state.failed) {
                    return;
                }
            }
        }

        // If there are zero subcompactions expected, immediately notify the
        // router that compaction is finished with empty results.
        if sub_compactions == 0 {
            let _ = self.router.send(BgServiceTask::CompactFinished {
                ts: Instant::now(),
                epoch_id,
                attempt,
                metas: vec![],
                generated_files: 0,
                cached_files: 0,
            });
            return;
        }

        // Otherwise initialize tracking state under a write lock. The
        // `pending_tasks` counter tracks how many subcompactions are expected
        // and `pending_peer_metas` accumulates PeerMeta results from subtasks.
        let mut ctx = self.pending_ctx.write().unwrap();
        ctx.pending_tasks.insert(
            epoch_id,
            PendingEpoch {
                started_at: Instant::now(),
                remaining_peers: sub_compactions,
                generated_files: 0,
                cached_files: 0,
                attempt,
                failed: false,
            },
        );
        ctx.pending_peer_metas.insert(epoch_id, Vec::new());
    }

    fn handle_sub_compaction(
        &self,
        epoch_id: u32,
        attempt: usize,
        peer_batches: Vec<PeerBatch>,
        rescheduler: Option<Scheduler<SubCompactionTask>>,
    ) {
        // If there are pending subcompactions for earlier epochs, re-enqueue this
        // task to preserve ordering.
        if self.has_pending_sub_compactions(epoch_id) {
            if let Some(sched) = rescheduler {
                let next_rescheduler = Some(sched.clone());
                let _ = sched.schedule_force(SubCompactionTask::Compaction {
                    epoch_id,
                    attempt,
                    peer_batches,
                    rescheduler: next_rescheduler,
                });
                return;
            }
        }
        let dir = self.dir.clone();
        let rate_limiter = self.rate_limiter.clone();
        let target_file_size = self.target_file_size;
        let rlog_cache = self.rlog_cache.clone();
        let pending_ctx = self.pending_ctx.clone();
        let router = self.router.clone();
        // Spawn an async task to handle this subcompaction batch.
        self.pool
            .spawn(async move {
                let batch_size = peer_batches.len();
                let compaction_result =
                    (|| -> Result<Option<(Vec<rfenginepb::PeerMeta>, u64, u64)>> {
                        // Validate the given task.
                        {
                            let ctx = pending_ctx.read().unwrap();
                            let Some(state) = ctx.pending_tasks.get(&epoch_id) else {
                                return Ok(None);
                            };
                            if state.attempt != attempt || state.failed {
                                return Ok(None);
                            }
                            assert!(state.remaining_peers > 0);
                            assert!(ctx.pending_peer_metas.contains_key(&epoch_id));
                        }

                        let mut generated_files = 0;
                        let mut cached_files = 0;
                        let mut peer_meta_batch = Vec::with_capacity(batch_size);
                        // Execute compaction for the given peer.
                        for peer_batch in peer_batches {
                            let mut peer_meta_pb = rfenginepb::PeerMeta::default();
                            peer_meta_pb.set_peer_id(peer_batch.peer_id);
                            peer_meta_pb.set_region_id(peer_batch.meta.region_id);
                            peer_meta_pb.set_truncated_index(peer_batch.truncated_idx);
                            for (k, v) in &peer_batch.meta.states {
                                let mut state_pb = rfenginepb::PeerState::new();
                                state_pb.set_key(k.to_vec());
                                state_pb.set_value(v.to_vec());
                                peer_meta_pb.mut_states().push(state_pb);
                            }
                            if !peer_batch.raft_logs.is_empty() {
                                let files = write_raft_log_files(
                                    dir.as_path(),
                                    rate_limiter.clone(),
                                    rlog_cache.clone(),
                                    target_file_size,
                                    peer_batch,
                                    epoch_id,
                                )?;
                                for (file, is_cached) in files {
                                    peer_meta_pb.mut_files().push(file);
                                    generated_files += 1;
                                    cached_files += is_cached as u64;
                                }
                            }
                            peer_meta_batch.push(peer_meta_pb);
                        }
                        Ok(Some((peer_meta_batch, generated_files, cached_files)))
                    })();
                let Some((peer_meta_batch, generated_files, cached_files)) =
                    (match compaction_result {
                        Ok(result) => result,
                        Err(err) => {
                            let mut ctx = pending_ctx.write().unwrap();
                            if let Some(state) = ctx.pending_tasks.get_mut(&epoch_id)
                                && state.attempt == attempt
                                && !state.failed
                            {
                                state.failed = true;
                                let _ = router.send(BgServiceTask::CompactFailed {
                                    epoch_id,
                                    attempt,
                                    err: format!("{:?}", err),
                                });
                            }
                            return Ok::<(), crate::Error>(());
                        }
                    })
                else {
                    return Ok::<(), crate::Error>(());
                };
                // After finishing the flush for this batch, update the shared
                // pending context under a write lock: decrement the remaining
                // subtask counter and append the collected PeerMeta results.
                let mut ctx = pending_ctx.write().unwrap();
                let Some(entry) = ctx.pending_tasks.get_mut(&epoch_id) else {
                    return Ok::<(), crate::Error>(());
                };
                if entry.attempt != attempt || entry.failed {
                    return Ok::<(), crate::Error>(());
                }
                entry.remaining_peers -= batch_size as u64;
                entry.generated_files += generated_files;
                entry.cached_files += cached_files;
                let remaining = entry.remaining_peers;
                let ts = entry.started_at;
                let total_generated_files = entry.generated_files;
                let total_cached_files = entry.cached_files;
                ctx.pending_peer_metas
                    .get_mut(&epoch_id)
                    .unwrap()
                    .extend(peer_meta_batch);

                // If no subtask remains, finalize the compaction by persisting
                // the directory (sync) and sending `CompactFinished` to the
                // BgServiceWorker. The `pending_tasks` and `pending_peer_metas`
                // entries are removed to free memory.
                if remaining == 0 {
                    let _ = file_system::sync_dir(dir.as_path());

                    let _ = ctx.pending_tasks.remove(&epoch_id).unwrap();
                    let metas = ctx.pending_peer_metas.remove(&epoch_id).unwrap();
                    let _ = router.send(BgServiceTask::CompactFinished {
                        ts,
                        epoch_id,
                        attempt,
                        metas,
                        generated_files: total_generated_files,
                        cached_files: total_cached_files,
                    });
                }
                Ok(())
            })
            .unwrap_or_else(|e| {
                warn!(
                    "failed to handle sub compaction of epoch: {}, err: {:?}",
                    epoch_id, e
                );
            })
    }

    fn handle_update_config(&self, thread_count: usize) {
        self.pool.scale_pool_size(thread_count);
    }

    fn handle_close(&self, notifier: Sender<u64>, force: bool) {
        let (pending_epochs, pending_peers, failed_epochs) = {
            let ctx = self.pending_ctx.read().unwrap();
            let pending_epochs = ctx.pending_tasks.len();
            let pending_peers = ctx
                .pending_tasks
                .values()
                .map(|state| state.remaining_peers)
                .sum::<u64>();
            let failed_epochs = ctx
                .pending_tasks
                .values()
                .filter(|state| state.failed)
                .count();
            (pending_epochs, pending_peers, failed_epochs)
        };
        if force && pending_epochs > 0 {
            let mut ctx = self.pending_ctx.write().unwrap();
            ctx.pending_tasks.clear();
            ctx.pending_peer_metas.clear();
            drop(ctx);
            warn!(
                "cancel pending sub compactions on close";
                "pending_epochs" => pending_epochs,
                "pending_peers" => pending_peers,
                "failed_epochs" => failed_epochs,
            );
        } else if !force && pending_epochs > 0 {
            warn!(
                "closing sub compaction pool with pending tasks";
                "pending_epochs" => pending_epochs,
                "pending_peers" => pending_peers,
                "failed_epochs" => failed_epochs,
            );
        }
        // Return a flag to the receiver.
        let _ = notifier.send(0);
        self.pool.shutdown();
    }
}

impl Runnable for SubCompactionRunner {
    type Task = SubCompactionTask;

    fn run(&mut self, task: Self::Task) {
        match task {
            SubCompactionTask::Start {
                epoch_id,
                peer_count,
                attempt,
            } => {
                self.handle_compaction_start(epoch_id, peer_count, attempt);
            }
            SubCompactionTask::Compaction {
                epoch_id,
                attempt,
                peer_batches,
                rescheduler,
            } => {
                self.handle_sub_compaction(epoch_id, attempt, peer_batches, rescheduler);
            }
            SubCompactionTask::UpdateConfig { thread_count } => {
                self.handle_update_config(thread_count);
            }
            SubCompactionTask::Close { notifier, force } => self.handle_close(notifier, force),
        }
    }
}

const WRITE_RLOG_BATCH_SIZE: usize = 256 * 1024;

fn write_raft_log_file(
    dir: &Path,
    rate_limiter: Arc<IoRateLimiter>,
    rlog_cache: Arc<RwLock<RlogCache>>,
    peer_id: u64,
    epoch_id: u32,
    raft_logs: &VecDeque<RaftLogOp>,
    start_idx: usize,
    count: usize,
) -> Result<(rfenginepb::RaftLogFile, bool /* is_cached */)> {
    let first = raft_logs[start_idx].index;
    let last = raft_logs[start_idx + count - 1].index;
    let last_term = raft_logs[start_idx + count - 1].term;
    let filename = raft_log_file_name(dir, peer_id, first, last);

    let mut buf: Vec<u8> = vec![];
    let header = RlogHeader::new(count as u32);
    header.encode_to(&mut buf);

    // Write index first to make the file addressable.
    let mut log_end_off = 0;
    for idx in start_idx..(start_idx + count) {
        let rlog = &raft_logs[idx];
        log_end_off += rlog.encoded_len() as u32 + 4 /* checksum */;
        buf.put_u32_le(log_end_off);
    }

    // Payload + checksums
    for idx in start_idx..(start_idx + count) {
        let rlog = &raft_logs[idx];
        let origin_len = buf.len();
        rlog.encode_to(&mut buf);
        let checksum = crc32c::crc32c(&buf[origin_len..]);
        buf.put_u32_le(checksum);
    }
    let mut file = File::create(filename)?;
    // Flush the relevant rlogs with the given batch size.
    file_system::write_all_with_rate_limiter(
        &mut file,
        &buf,
        &rate_limiter,
        WRITE_RLOG_BATCH_SIZE,
    )?;
    // Sync the last batch.
    file.sync_data()?;
    let mut file = rfenginepb::RaftLogFile::default();
    file.first_index = first;
    file.last_index = last;
    file.last_term = last_term;
    file.epoch_id = epoch_id;

    let is_cached = rlog_cache.write().unwrap().add_rlog(peer_id, &file, &buf);
    Ok((file, is_cached))
}

// rfenginepb::RaftLogFile format: RlogHeader + [endoffset] +
// [RaftLogOp + checksum]
pub(crate) fn write_raft_log_files(
    dir: &Path,
    rate_limiter: Arc<IoRateLimiter>,
    rlog_cache: Arc<RwLock<RlogCache>>,
    rlog_file_size: u32, // Max size is limited to 4GiB
    peer_batch: PeerBatch,
    epoch_id: u32,
) -> Result<Vec<(rfenginepb::RaftLogFile, bool /* is_cached */)>> {
    let PeerBatch {
        peer_id, raft_logs, ..
    } = peer_batch;
    let mut res = Vec::new();
    let mut i = 0;
    // Split raft logs into multiple files if the raft log offset
    // exceeds size limit.
    while i < raft_logs.len() {
        let mut count = 0;
        let mut log_end_off: u32 = 0;
        while i + count < raft_logs.len() {
            let op = &raft_logs[i + count];
            let size = (op.encoded_len() as u32) + 4 /* checksum */;
            if let Some(new_off) = log_end_off.checked_add(size)
                && new_off <= rlog_file_size
            {
                log_end_off = new_off;
                count += 1;
            } else {
                break;
            }
        }
        if count == 0 {
            // If even one entry would exceeds `rlog_file_size`,
            // allow at least one raft log. In practice this case
            // should not occur, since a raft entry is capped by
            // `raft_entry_max_size` (default 8MB) and the
            // configured `rlog_file_size` should be >= 16MB.
            count = 1;
        }
        let (meta, is_cached) = write_raft_log_file(
            dir,
            rate_limiter.clone(),
            rlog_cache.clone(),
            peer_id,
            epoch_id,
            &raft_logs,
            i,
            count,
        )?;
        res.push((meta, is_cached));
        i += count;
    }
    Ok(res)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use raft_proto::eraftpb::EntryType;
    use tempfile::tempdir;
    use tikv_util::{mpsc::unbounded, worker::Builder};

    use super::*;
    use crate::test_util::new_raft_entry;

    #[test]
    fn test_handle_update_config() {
        let tmp_dir = tempfile::tempdir().unwrap();
        let tmp_path = tmp_dir.path();
        let rate_limiter = Arc::new(IoRateLimiter::new_for_test());
        let rlog_cache = Arc::new(RwLock::new(RlogCache::none()));
        let (tx, _) = unbounded();

        let subcompaction_pool = SubCompactionPool::new(tx, 1);
        assert_eq!(subcompaction_pool.worker.pool_size(), 1);
        let subcompaction_scheduler = subcompaction_pool.create_scheduler(
            tmp_path.to_path_buf(),
            1024,
            rate_limiter,
            rlog_cache,
        );

        subcompaction_scheduler
            .schedule(SubCompactionTask::UpdateConfig { thread_count: 2 })
            .unwrap();
        std::thread::sleep(Duration::from_millis(50));
        assert_eq!(subcompaction_pool.worker.pool_size(), 2);
    }

    #[test]
    fn test_handle_compaction_start_with_zero_subcompactions() {
        let (tx, rx) = unbounded();
        let worker = Builder::new("test-subcompaction").thread_count(1).create();
        let pool = worker.pool();
        let dir = tempdir().unwrap();
        let rate_limiter = Arc::new(IoRateLimiter::new_for_test());
        let rlog_cache = Arc::new(RwLock::new(RlogCache::none()));

        let runner = SubCompactionRunner::new(
            tx.clone(),
            pool,
            dir.path().to_path_buf(),
            1024 * 1024,
            rate_limiter,
            rlog_cache,
        );

        // Start compaction with 0 subcompactions should immediately emit
        // CompactFinished
        runner.handle_compaction_start(42, 0, 0);
        assert!(!runner.has_pending_sub_compactions(42));
        // Since this compaction task has 0 subcompaction tasks, so there should be
        // no pending compaction tasks.
        assert!(!runner.has_pending_sub_compactions(43));
        // receive the notification
        let task = rx.recv().expect("should receive a BgServiceTask");
        match task {
            BgServiceTask::CompactFinished {
                epoch_id,
                attempt,
                metas,
                generated_files,
                cached_files,
                ..
            } => {
                assert_eq!(epoch_id, 42);
                assert_eq!(attempt, 0);
                assert!(metas.is_empty());
                assert_eq!(generated_files, 0);
                assert_eq!(cached_files, 0);
            }
            _ => panic!("unexpected bg task"),
        }
    }

    #[test]
    fn test_handle_sub_compaction_flow() {
        let (tx, rx) = unbounded();
        let worker = Builder::new("test-subcompaction-pool")
            .thread_count(2)
            .create();
        let pool = worker.pool();
        let dir = tempdir().unwrap();
        let rate_limiter = Arc::new(IoRateLimiter::new_for_test());
        let rlog_cache = Arc::new(RwLock::new(RlogCache::none()));

        let runner = SubCompactionRunner::new(
            tx.clone(),
            pool,
            dir.path().to_path_buf(),
            1024 * 1024,
            rate_limiter,
            rlog_cache,
        );

        let epoch_id = 100;

        // Prepare two simple peer batches without raft_logs to avoid IO.
        let mut pb1 = PeerBatch::new(1, 11);
        let mut pb2 = PeerBatch::new(2, 22);
        let mut logs = vec![];
        for i in 1..=10 {
            let log = RaftLogOp::new(&new_raft_entry(EntryType::EntryNormal, 1, i, b"data", 0));
            logs.push(log.clone());
            pb1.append_raft_log(log.clone());
            pb2.append_raft_log(log);
        }
        assert_eq!(pb1.raft_logs, logs);

        // Start compaction with 2 subcompactions expected.
        runner.handle_compaction_start(epoch_id, 2, 0);

        // Submit two subcompactions. They should be executed on pool threads.
        runner.handle_sub_compaction(epoch_id, 0, vec![pb1], None);
        runner.handle_sub_compaction(epoch_id, 0, vec![pb2], None);

        // Wait for the CompactFinished message; allow some time for async tasks.
        let task = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("should receive CompactFinished");
        match task {
            BgServiceTask::CompactFinished {
                epoch_id: got_epoch,
                attempt,
                metas,
                generated_files,
                cached_files,
                ..
            } => {
                assert_eq!(got_epoch, epoch_id);
                assert_eq!(attempt, 0);
                // Two peer metas should be merged from two subcompactions
                assert_eq!(metas.len(), 2);
                // A new raft log should be created.
                assert_eq!(generated_files, 2);
                assert_eq!(cached_files, 0);
            }
            _ => panic!("unexpected bg task"),
        }
    }

    #[test]
    fn test_handle_concurrent_compactions() {
        let dir = tempdir().unwrap();
        let rate_limiter = Arc::new(IoRateLimiter::new_for_test());
        let rlog_cache = Arc::new(RwLock::new(RlogCache::none()));
        let (tx, rx) = unbounded();
        let subcompaction_pool = SubCompactionPool::new(tx, 4);
        assert_eq!(subcompaction_pool.worker.pool_size(), 4);

        let scheduler = subcompaction_pool.create_scheduler(
            dir.path().to_path_buf(),
            1024 * 1024,
            rate_limiter,
            rlog_cache,
        );

        let epoch_id = 100;

        // Prepare two simple peer batches without raft_logs to avoid IO.
        let mut pb1 = PeerBatch::new(1, 11);
        let mut pb2 = PeerBatch::new(2, 22);
        let mut logs = vec![];
        for i in 1..=10 {
            let log = RaftLogOp::new(&new_raft_entry(EntryType::EntryNormal, 1, i, b"data", 0));
            logs.push(log.clone());
            pb1.append_raft_log(log.clone());
            pb2.append_raft_log(log);
        }
        assert_eq!(pb1.raft_logs, logs);
        // Prepare another peer batch for a new epoch.
        let mut pb3 = PeerBatch::new(1, 22);
        for i in 11..=20 {
            let log = RaftLogOp::new(&new_raft_entry(EntryType::EntryNormal, 1, i, b"data", 0));
            pb3.append_raft_log(log);
        }

        // Scheduling concurrent compaction tasks on two continous epoch_ids.
        //
        // For epoch_id == 100, starts compaction with 2 subcompactions.
        // For epoch == 101, starts compaction with 1 subcompaction.
        scheduler
            .schedule(SubCompactionTask::Start {
                epoch_id,
                peer_count: 2,
                attempt: 0,
            })
            .unwrap();
        scheduler
            .schedule(SubCompactionTask::Compaction {
                epoch_id,
                attempt: 0,
                peer_batches: vec![pb1],
                rescheduler: Some(scheduler.clone()),
            })
            .unwrap();
        // Before scheduling the remaining subcompaction task on epoch_id == 100,
        // enqueue a new subcompaction of epoch_id == 101.
        scheduler
            .schedule(SubCompactionTask::Start {
                epoch_id: epoch_id + 1,
                peer_count: 1,
                attempt: 0,
            })
            .unwrap();
        // Submit remaining tasks.
        scheduler
            .schedule(SubCompactionTask::Compaction {
                epoch_id,
                attempt: 0,
                peer_batches: vec![pb2],
                rescheduler: Some(scheduler.clone()),
            })
            .unwrap();
        scheduler
            .schedule(SubCompactionTask::Compaction {
                epoch_id: epoch_id + 1,
                attempt: 0,
                peer_batches: vec![pb3],
                rescheduler: Some(scheduler.clone()),
            })
            .unwrap();

        // Wait for the CompactFinished message; allow some time for async tasks.
        // For epoch == 100.
        match rx
            .recv_timeout(Duration::from_secs(5))
            .expect("should receive CompactFinished")
        {
            BgServiceTask::CompactFinished {
                epoch_id: got_epoch,
                attempt,
                metas,
                generated_files,
                cached_files,
                ..
            } => {
                assert_eq!(got_epoch, epoch_id);
                assert_eq!(attempt, 0);
                // Two peer metas should be merged from two subcompactions
                assert_eq!(metas.len(), 2);
                // A new raft log should be created.
                assert_eq!(generated_files, 2);
                assert_eq!(cached_files, 0);
            }
            _ => panic!("unexpected bg task"),
        }
        // For epoch == 101.
        match rx
            .recv_timeout(Duration::from_secs(5))
            .expect("should receive CompactFinished")
        {
            BgServiceTask::CompactFinished {
                epoch_id: got_epoch,
                attempt,
                metas,
                generated_files,
                cached_files,
                ..
            } => {
                assert_eq!(got_epoch, epoch_id + 1);
                assert_eq!(attempt, 0);
                assert_eq!(metas.len(), 1);
                // A new raft log should be created.
                assert_eq!(generated_files, 1);
                assert_eq!(cached_files, 0);
            }
            _ => panic!("unexpected bg task"),
        }
    }

    #[test]
    fn test_handle_close_preserves_pending_epoch() {
        let (tx, _rx) = unbounded();
        let worker = Builder::new("test-subcompaction-close")
            .thread_count(1)
            .create();
        let pool = worker.pool();
        let dir = tempdir().unwrap();
        let rate_limiter = Arc::new(IoRateLimiter::new_for_test());
        let rlog_cache = Arc::new(RwLock::new(RlogCache::none()));

        let runner = SubCompactionRunner::new(
            tx,
            pool,
            dir.path().to_path_buf(),
            1024 * 1024,
            rate_limiter,
            rlog_cache,
        );

        runner.handle_compaction_start(42, 1, 0);
        {
            let mut ctx = runner.pending_ctx.write().unwrap();
            let state = ctx.pending_tasks.get_mut(&42).unwrap();
            state.failed = true;
            assert_eq!(state.remaining_peers, 1);
            assert!(ctx.pending_peer_metas.contains_key(&42));
        }

        let (close_tx, close_rx) = unbounded();
        runner.handle_close(close_tx, false);
        assert_eq!(close_rx.recv_timeout(Duration::from_secs(1)).unwrap(), 0);

        let ctx = runner.pending_ctx.read().unwrap();
        assert_eq!(ctx.pending_tasks.len(), 1);
        assert_eq!(ctx.pending_peer_metas.len(), 1);
    }

    #[test]
    fn test_handle_force_close_clears_failed_pending_epoch() {
        let (tx, _rx) = unbounded();
        let worker = Builder::new("test-subcompaction-force-close")
            .thread_count(1)
            .create();
        let pool = worker.pool();
        let dir = tempdir().unwrap();
        let rate_limiter = Arc::new(IoRateLimiter::new_for_test());
        let rlog_cache = Arc::new(RwLock::new(RlogCache::none()));

        let runner = SubCompactionRunner::new(
            tx,
            pool,
            dir.path().to_path_buf(),
            1024 * 1024,
            rate_limiter,
            rlog_cache,
        );

        runner.handle_compaction_start(42, 1, 0);
        {
            let mut ctx = runner.pending_ctx.write().unwrap();
            let state = ctx.pending_tasks.get_mut(&42).unwrap();
            state.failed = true;
            assert_eq!(state.remaining_peers, 1);
            assert!(ctx.pending_peer_metas.contains_key(&42));
        }

        let (close_tx, close_rx) = unbounded();
        runner.handle_close(close_tx, true);
        assert_eq!(close_rx.recv_timeout(Duration::from_secs(1)).unwrap(), 0);

        let ctx = runner.pending_ctx.read().unwrap();
        assert!(ctx.pending_tasks.is_empty());
        assert!(ctx.pending_peer_metas.is_empty());
    }
}
