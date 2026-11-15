// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    future::Future,
    sync::Arc,
};

use futures::{FutureExt, StreamExt, future::BoxFuture, stream::FuturesUnordered};
use kvengine::ShardMeta;
use kvproto::metapb;
use rfenginepb::RegionMeta;
use rfstore::store::{
    Pool, Replayer,
    peer_storage::{decode_snap_data, encode_snap_data},
};

use super::{
    SHARD_META_ENGINE_ID, decode_error_source,
    manifest::region_meta_matches_region,
    source::{ReplayBatch, ReplayInput},
};
use crate::{
    error::{Error, RaftLogBackupError, Result},
    restore_keyspace::SnapshotNoopRecovery,
};

/// Identifies one submission within a replay session.
pub type BatchId = u64;

/// Replay progress last reported by a Region worker. The export retains
/// the source identity and target; its snapshot describes the current file
/// layout and properties. Once the Region reaches its target, tail memtables
/// remain in the session's engine.
pub struct RegionProgress {
    pub consumed_index: u64,
    pub region_meta: RegionMeta,
}

enum RegionExecution {
    Ready(Replayer),
    Running,
}

enum ReplayWork {
    Preprocess(ReplayInput),
    Tail(ReplayInput),
    BeginTail,
    FinishTail,
}

struct ReplayRegion {
    execution: RegionExecution,
    pending: VecDeque<(BatchId, ReplayWork)>,
    progress: RegionProgress,
}

struct PendingBatch {
    remaining: usize,
    // Replay submissions retain their source until every input is consumed.
    // Snapshot loads have no archive batch to retain.
    _batch: Option<ReplayBatch>,
}

enum ReplayCompletion {
    Loaded {
        batch_id: BatchId,
        regions: HashMap<u64, ReplayRegion>,
    },
    Applied {
        region_id: u64,
        batch_id: BatchId,
        replayer: Replayer,
        result: Result<()>,
    },
}

/// Cooperatively replays explicitly submitted batches. Region workers own their
/// replayers exclusively and return them after finite work. The caller controls
/// admission and decides when the reported Region states satisfy its goal.
pub struct ReplaySession {
    // Drop the pool first, joining workers before releasing batch traces or
    // Region state. The engine itself remains owned by the caller.
    pool: Pool,
    engine: kvengine::Engine,
    // A reserved ID has no Region state until its snapshot load completes.
    regions: HashMap<u64, Option<ReplayRegion>>,
    tasks: FuturesUnordered<BoxFuture<'static, Result<ReplayCompletion>>>,
    batches: HashMap<BatchId, PendingBatch>,
    completed: VecDeque<BatchId>,
    next_batch_id: BatchId,
    failed: bool,
    // Workers hold the empty engine's handles; the pool joins them before
    // this directory is removed.
    _raft_dir: tempfile::TempDir,
}

impl ReplaySession {
    /// Creates an empty session. The engine must be reserved for this session's
    /// Regions and stay open until the session is dropped.
    pub fn new(engine: kvengine::Engine, worker_threads: usize) -> Result<Self> {
        let raft_dir = tempfile::Builder::new()
            .prefix("raft-group-replay")
            .tempdir()
            .map_err(|err| Error::Other(Box::new(err)))?;
        let mut raft_config = rfengine::RfEngineConfig::default();
        raft_config.disable_compaction = true;
        let raft = rfengine::RfEngine::open(raft_dir.path(), &raft_config, None, None)
            .map_err(|err| Error::Other(Box::new(err)))?;
        Ok(Self {
            pool: Pool::new(engine.clone(), raft, worker_threads),
            engine,
            regions: HashMap::new(),
            tasks: FuturesUnordered::new(),
            batches: HashMap::new(),
            completed: VecDeque::new(),
            next_batch_id: 0,
            failed: false,
            _raft_dir: raft_dir,
        })
    }

    /// Submits initial snapshots for new Regions as one batch. Loading uses the
    /// existing workers alongside submitted replay work. Collect its completion
    /// before submitting inputs for these Regions. Region IDs must be new to
    /// the session, including IDs reserved by earlier loads. Shards already
    /// loaded from these snapshots by the restore cluster are reused. Snapshot
    /// references must be materialized to inline data before submission.
    pub fn load(&mut self, region_metas: Vec<RegionMeta>) -> Result<BatchId> {
        self.ensure_healthy()?;
        let mut region_ids = HashSet::with_capacity(region_metas.len());
        for region_meta in &region_metas {
            let id = region_meta.region_id;
            if self.regions.contains_key(&id) || !region_ids.insert(id) {
                return Err(RaftLogBackupError::InvalidReplayState(format!(
                    "duplicate region {id}"
                ))
                .into());
            }
        }
        let batch_id = self.next_batch_id;
        self.next_batch_id += 1;
        let engine = self.engine.clone();
        self.spawn(async move {
            let mut prepared = HashMap::with_capacity(region_metas.len());
            for region_meta in region_metas {
                let (region, meta) = validate_export(&region_meta)?;
                let region_id = region_meta.region_id;
                prepared.insert(region_id, (region_meta, region, meta));
            }
            let metas = prepared
                .iter()
                .filter(|(id, _)| engine.get_shard(**id).is_none())
                .map(|(&id, (_, _, meta))| (id, meta.clone()))
                .collect();
            engine.load_shards(
                metas,
                SnapshotNoopRecovery,
                Some(Arc::new(|_, _, table| table.has_locks())),
            )?;
            let regions = prepared
                .into_iter()
                .map(|(id, (mut region_meta, region, mut meta))| {
                    let snapshot_index = region_meta.get_state().get_initial_snapshot().index;
                    let shard = engine.get_shard_with_ver(meta.id, meta.ver)?;
                    meta.engine_id = engine.get_engine_id();
                    // Normalize self-contained snapshots even when the input
                    // already covers its target.
                    region_meta
                        .mut_state()
                        .mut_initial_snapshot()
                        .set_snapshot_data(
                            encode_snap_data(&region, &meta.to_change_set()).to_vec(),
                        );
                    let replayer = Replayer::new(
                        &engine,
                        region,
                        shard,
                        meta,
                        region_meta.get_state().exported_index,
                    )?;
                    Ok((
                        id,
                        ReplayRegion {
                            execution: RegionExecution::Ready(replayer),
                            pending: VecDeque::new(),
                            progress: RegionProgress {
                                consumed_index: snapshot_index,
                                region_meta,
                            },
                        },
                    ))
                })
                .collect::<Result<HashMap<_, _>>>()?;
            Ok(ReplayCompletion::Loaded { batch_id, regions })
        })?;
        self.regions
            .extend(region_ids.into_iter().map(|id| (id, None)));
        self.batches.insert(
            batch_id,
            PendingBatch {
                remaining: 1,
                _batch: None,
            },
        );
        Ok(batch_id)
    }

    /// Submits metadata-bearing blocks in each Region's publication order.
    pub fn submit_preprocess(&mut self, batch: ReplayBatch) -> Result<BatchId> {
        self.submit_work(batch, ReplayWork::Preprocess)
    }

    /// Submits ordinary blocks above the persisted index selected by
    /// preprocessing.
    pub fn submit_tail(&mut self, batch: ReplayBatch) -> Result<BatchId> {
        self.submit_work(batch, ReplayWork::Tail)
    }

    fn submit_work(
        &mut self,
        mut batch: ReplayBatch,
        work: fn(ReplayInput) -> ReplayWork,
    ) -> Result<BatchId> {
        self.ensure_healthy()?;
        for region_id in batch.regions() {
            if self.region(region_id).is_none() {
                return Err(RaftLogBackupError::InvalidReplayState(format!(
                    "batch contains unloaded region {region_id}"
                ))
                .into());
            }
        }
        let batch_id = self.next_batch_id;
        self.next_batch_id += 1;
        let inputs = batch.take_inputs();
        let remaining = inputs.len();
        self.batches.insert(
            batch_id,
            PendingBatch {
                remaining,
                _batch: Some(batch),
            },
        );
        if remaining == 0 {
            self.completed.push_back(batch_id);
        }
        for (region_id, input) in inputs {
            self.regions
                .get_mut(&region_id)
                .unwrap()
                .as_mut()
                .unwrap()
                .pending
                .push_back((batch_id, work(input)));
            self.dispatch_region(region_id)?;
        }
        Ok(batch_id)
    }

    /// Loads each Region's retained SST snapshot after preprocessing completes.
    pub async fn begin_tail(&mut self) -> Result<()> {
        self.tail_barrier(|| ReplayWork::BeginTail).await
    }

    /// Applies retained metadata entries and checks every Region's final
    /// coverage.
    pub async fn finish_tail(&mut self) -> Result<()> {
        self.tail_barrier(|| ReplayWork::FinishTail).await
    }

    async fn tail_barrier(&mut self, work: fn() -> ReplayWork) -> Result<()> {
        self.ensure_healthy()?;
        assert_eq!(self.pending_batches(), 0);
        let batch_id = self.next_batch_id;
        self.next_batch_id += 1;
        let region_ids: Vec<_> = self.regions.keys().copied().collect();
        if region_ids.is_empty() {
            return Ok(());
        }
        self.batches.insert(
            batch_id,
            PendingBatch {
                remaining: region_ids.len(),
                _batch: None,
            },
        );
        for region_id in region_ids {
            self.regions
                .get_mut(&region_id)
                .unwrap()
                .as_mut()
                .unwrap()
                .pending
                .push_back((batch_id, work()));
            self.dispatch_region(region_id)?;
        }
        self.next_completed().await?;
        Ok(())
    }

    /// Advances submitted work until one batch completes. Errors are returned
    /// immediately, even while other Regions or downloads remain pending.
    /// Cancelling this wait preserves all work and progress in the session.
    /// Call only when `pending_batches()` is nonzero.
    ///
    /// # Panics
    /// Panics if a healthy session has no pending batches.
    pub async fn next_completed(&mut self) -> Result<BatchId> {
        self.ensure_healthy()?;
        loop {
            if let Some(batch_id) = self.completed.pop_front() {
                self.batches.remove(&batch_id).unwrap();
                return Ok(batch_id);
            }
            let completion = self
                .tasks
                .next()
                .await
                .expect("pending replay batch must have a task or a queued completion");
            let completion = match completion {
                Ok(completion) => completion,
                Err(err) => {
                    self.failed = true;
                    return Err(err);
                }
            };
            let (batch_id, applied_region) = match completion {
                ReplayCompletion::Loaded { batch_id, regions } => {
                    self.regions
                        .extend(regions.into_iter().map(|(id, region)| (id, Some(region))));
                    (batch_id, None)
                }
                ReplayCompletion::Applied {
                    region_id,
                    batch_id,
                    replayer,
                    result,
                } => {
                    let region = self.regions.get_mut(&region_id).unwrap().as_mut().unwrap();
                    region.progress.consumed_index = replayer.consumed_index();
                    let snapshot = replayer.snapshot();
                    let state = region.progress.region_meta.mut_state();
                    let mut dependencies = state.take_dependency_objects().into_vec();
                    dependencies.retain(|dependency| dependency.index > snapshot.index);
                    state.set_dependency_objects(dependencies.into());
                    state.set_initial_snapshot(snapshot);
                    region.execution = RegionExecution::Ready(replayer);
                    if let Err(err) = result {
                        self.failed = true;
                        return Err(err);
                    }
                    (batch_id, Some(region_id))
                }
            };
            let batch = self.batches.get_mut(&batch_id).unwrap();
            batch.remaining -= 1;
            if batch.remaining == 0 {
                self.completed.push_back(batch_id);
            }
            if let Some(region_id) = applied_region {
                self.dispatch_region(region_id)?;
            }
        }
    }

    /// Counts load and replay submissions whose completion has not been
    /// collected.
    pub fn pending_batches(&self) -> usize {
        self.batches.len()
    }

    /// Borrows loaded Regions' latest execution and metadata states.
    pub fn regions(&self) -> impl Iterator<Item = &RegionProgress> + '_ {
        self.regions
            .values()
            .filter_map(|region| region.as_ref().map(|region| &region.progress))
    }

    /// Borrows the latest reported progress for one loaded Region.
    pub fn region(&self, region_id: u64) -> Option<&RegionProgress> {
        self.regions
            .get(&region_id)?
            .as_ref()
            .map(|region| &region.progress)
    }

    fn ensure_healthy(&self) -> Result<()> {
        if self.failed {
            return Err(RaftLogBackupError::InvalidReplayState(
                "replay session has failed".to_owned(),
            )
            .into());
        }
        Ok(())
    }

    fn dispatch_region(&mut self, region_id: u64) -> Result<()> {
        let region = self.regions.get_mut(&region_id).unwrap().as_mut().unwrap();
        if matches!(region.execution, RegionExecution::Running) || region.pending.is_empty() {
            return Ok(());
        }
        let RegionExecution::Ready(mut replayer) =
            std::mem::replace(&mut region.execution, RegionExecution::Running)
        else {
            unreachable!();
        };
        let (batch_id, work) = region.pending.pop_front().unwrap();
        self.spawn(async move {
            let result = match work {
                ReplayWork::Preprocess(input) => {
                    let first = input.block.first_index;
                    let last = input.block.last_index;
                    match input.decode() {
                        Ok(entries) => replayer
                            .preprocess_block(entries, first, last)
                            .await
                            .map_err(Error::from),
                        Err(err) => Err(err),
                    }
                }
                ReplayWork::Tail(input) => input
                    .decode()
                    .and_then(|entries| replayer.replay_tail_block(entries).map_err(Error::from)),
                ReplayWork::BeginTail => replayer.begin_tail().map_err(Error::from),
                ReplayWork::FinishTail => replayer.finish_tail().map_err(Error::from),
            };
            Ok(ReplayCompletion::Applied {
                region_id,
                batch_id,
                replayer,
                result,
            })
        })
    }

    fn spawn(
        &mut self,
        work: impl Future<Output = Result<ReplayCompletion>> + Send + 'static,
    ) -> Result<()> {
        let task = self.pool.spawn(work);
        match task {
            Ok(task) => self.tasks.push(async move { task.await? }.boxed()),
            Err(err) => {
                self.failed = true;
                return Err(err.into());
            }
        }
        Ok(())
    }
}

pub(super) fn validate_export(region_meta: &RegionMeta) -> Result<(metapb::Region, ShardMeta)> {
    let region_id = region_meta.region_id;
    let state = region_meta.get_state();
    if !state.has_initial_snapshot() || !state.get_initial_snapshot().has_snapshot_data() {
        return Err(RaftLogBackupError::InvalidArchive(format!(
            "region {region_id} has no initial_snapshot"
        ))
        .into());
    }
    let initial_snapshot = state.get_initial_snapshot();
    let (region, change_set) =
        decode_snap_data(initial_snapshot.get_snapshot_data()).map_err(|source| {
            RaftLogBackupError::Decode {
                context: format!("initial_snapshot for region {region_id}"),
                source: decode_error_source(source),
            }
        })?;
    let mut meta = ShardMeta::new(SHARD_META_ENGINE_ID, &change_set);
    if meta.data_sequence != initial_snapshot.index {
        return Err(RaftLogBackupError::InvalidArchive(format!(
            "region {region_id} snapshot index {} differs from data sequence {}",
            initial_snapshot.index, meta.data_sequence,
        ))
        .into());
    }
    if !region_meta_matches_region(region_meta, &region) {
        return Err(RaftLogBackupError::InvalidArchive(format!(
            "region {region_id} has mismatched backup metadata"
        ))
        .into());
    }
    // Initial snapshots are self-contained. Their source lineage is only needed
    // to reconstruct unflushed children and is outside this restore's input.
    meta.parent = None;
    Ok((region, meta))
}
