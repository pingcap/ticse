// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
};

use futures::{
    Stream, StreamExt, TryStreamExt,
    channel::{mpsc, oneshot},
    future::try_join_all,
};
use kvengine::{ShardMeta, dfs::Dfs};
use kvproto::metapb;
use rfenginepb::{RaftLogSegmentBlockRefEntryType as BlockEntryType, RegionMeta};
use rfstore::store::{Replayer, peer_storage::decode_snap_data};
use tikv_util::sys::thread::ThreadBuildWrapper;
use tokio::{
    runtime::{Builder, Runtime},
    sync::Semaphore,
};

use super::{
    SHARD_META_ENGINE_ID, decode_error_source,
    manifest::region_meta_matches_region,
    source::{BlockRead, replay_target},
};
use crate::error::{Error, RaftLogBackupError, Result};

/// One Region's consumed position and checkpoint metadata. The checkpoint
/// describes persisted files; replayed tail memtables remain in the engine.
pub struct RegionProgress {
    pub consumed_index: u64,
    pub region_meta: RegionMeta,
}

enum ReplayMessage {
    Block(BlockRead),
    Current(oneshot::Sender<RegionProgress>),
}

/// Owns the sender that keeps one Region actor's mailbox open.
struct ReplayHandle {
    sender: mpsc::UnboundedSender<ReplayMessage>,
}

impl ReplayHandle {
    fn send(&self, message: ReplayMessage) -> Result<()> {
        self.sender.unbounded_send(message).map_err(|_| {
            RaftLogBackupError::InvalidReplayState("Region replay actor stopped".into()).into()
        })
    }

    fn current(&self) -> Result<oneshot::Receiver<RegionProgress>> {
        let (sender, receiver) = oneshot::channel();
        self.send(ReplayMessage::Current(sender))?;
        Ok(receiver)
    }
}

#[derive(Debug, PartialEq)]
enum ReplayPhase {
    Preprocess,
    Tail,
    Complete,
}

/// Owns one Region's input ordering and the transition from preprocessing to
/// tail replay. Ordinary descriptors remain unread until the SST layout is
/// final.
struct ReplayRegion {
    replayer: Replayer,
    region_meta: RegionMeta,
    order: RegionReadOrder,
    phase: ReplayPhase,
    ordinary: Vec<BlockRead>,
    dfs: Arc<dyn Dfs>,
    permits: Arc<Semaphore>,
}

impl ReplayRegion {
    fn new(
        engine: kvengine::Engine,
        raft: rfengine::RfEngine,
        region_meta: RegionMeta,
        permits: Arc<Semaphore>,
    ) -> Result<Self> {
        let (region, meta) = validate_export(&region_meta)?;
        let target = replay_target(&region_meta)?;
        let replayer = Replayer::new(&engine, raft, region, meta, target)?;
        let phase = if replayer.consumed_index() >= target {
            ReplayPhase::Complete
        } else {
            ReplayPhase::Preprocess
        };
        Ok(Self {
            order: RegionReadOrder::new(replayer.consumed_index()),
            phase,
            replayer,
            region_meta,
            ordinary: Vec::new(),
            dfs: engine.fs.clone(),
            permits,
        })
    }

    async fn block(&mut self, read: BlockRead) -> Result<()> {
        match read.block.entry_type {
            BlockEntryType::Preprocess => {
                if self.phase == ReplayPhase::Preprocess {
                    self.ordered_block(read).await?;
                }
            }
            BlockEntryType::Ordinary => match self.phase {
                ReplayPhase::Preprocess => self.ordinary.push(read),
                ReplayPhase::Tail => self.ordered_block(read).await?,
                ReplayPhase::Complete => {}
            },
            BlockEntryType::Invalid => {
                return Err(RaftLogBackupError::InvalidArchive(
                    "invalid block entry type".to_owned(),
                )
                .into());
            }
        }
        self.advance().await
    }

    /// Publication ranges cover both block classes, including empty payloads.
    /// Reaching the captured target therefore advances each phase locally.
    async fn advance(&mut self) -> Result<()> {
        let target = self.region_meta.get_state().replay_index();
        if self.phase == ReplayPhase::Preprocess && self.order.covered_index >= target {
            self.replayer.begin_tail().await?;
            self.phase = ReplayPhase::Tail;
            self.order = RegionReadOrder::new(self.replayer.consumed_index());
            for read in std::mem::take(&mut self.ordinary) {
                self.ordered_block(read).await?;
            }
        }
        if self.phase == ReplayPhase::Tail && self.order.covered_index >= target {
            self.replayer.finish_tail().await?;
            self.phase = ReplayPhase::Complete;
        }
        Ok(())
    }

    /// EOF detects a truncated input stream; it never drives replay work.
    fn check_complete(&self) -> Result<()> {
        if self.phase == ReplayPhase::Complete {
            return Ok(());
        }
        let region_id = self.region_meta.region_id;
        self.order.check_pending(region_id)?;
        Err(RaftLogBackupError::IncompleteBackup(format!(
            "Region {region_id} has incomplete {:?} coverage at {}, target {}",
            self.phase,
            self.order.covered_index,
            self.region_meta.get_state().replay_index(),
        ))
        .into())
    }

    async fn ordered_block(&mut self, read: BlockRead) -> Result<()> {
        if let Some(read) = self.order.admit(read) {
            self.apply_block(read).await?;
        }
        while let Some(read) = self.order.next_pending() {
            self.apply_block(read).await?;
        }
        Ok(())
    }

    async fn apply_block(&mut self, mut read: BlockRead) -> Result<()> {
        if read.block.last_payload_index <= self.replayer.consumed_index() {
            read.block.compressed_length = 0;
        }
        // Hold admission through decoding and apply, so downloaded bytes share
        // the same bound as in-flight I/O across all Region actors.
        let _permit = self.permits.acquire().await.unwrap();
        let data = read.download(self.dfs.as_ref()).await?;
        let entries = read.decode(&data)?;
        drop(data);
        match read.block.entry_type {
            BlockEntryType::Preprocess => {
                self.replayer.preprocess_block(
                    entries,
                    read.block.first_index,
                    read.block.last_index,
                )?;
            }
            BlockEntryType::Ordinary => self.replayer.replay_tail_block(entries).await?,
            BlockEntryType::Invalid => unreachable!("block class checked before admission"),
        }
        Ok(())
    }

    /// Captures the current phase's position and file layout without advancing
    /// replay, sealing input, or changing the actor's state.
    fn current(&self) -> RegionProgress {
        let mut region_meta = self.region_meta.clone();
        let consumed_index = self.replayer.consumed_index();
        let state = region_meta.mut_state();
        if state.get_initial_snapshot().index >= state.replay_index() {
            return RegionProgress {
                consumed_index,
                region_meta,
            };
        }
        let snapshot = self.replayer.snapshot();
        let mut dependencies = state.take_dependency_objects().into_vec();
        dependencies.retain(|dependency| dependency.index > snapshot.index);
        state.set_dependency_objects(dependencies.into());
        state.set_initial_snapshot(snapshot);
        RegionProgress {
            consumed_index,
            region_meta,
        }
    }
}

/// Routes descriptors to Region actors and collects their final states. Actors
/// own loading, download admission, replay phases and coverage validation.
pub struct ReplaySession {
    // Drop mailboxes and join the runtime before releasing the scratch engine.
    regions: HashMap<u64, ReplayHandle>,
    runtime: Runtime,
    raft: rfengine::RfEngine,
    errors: mpsc::UnboundedReceiver<Error>,
    _raft_dir: tempfile::TempDir,
}

impl ReplaySession {
    /// Starts the replay runtime from the synchronous restore path.
    /// `file_concurrency` bounds downloads through apply.
    pub fn new(
        engine: kvengine::Engine,
        region_metas: Vec<RegionMeta>,
        worker_threads: usize,
        file_concurrency: usize,
    ) -> Result<Self> {
        let mut ids = HashSet::with_capacity(region_metas.len());
        for meta in &region_metas {
            if !ids.insert(meta.region_id) {
                return Err(RaftLogBackupError::InvalidReplayState(format!(
                    "duplicate region {}",
                    meta.region_id
                ))
                .into());
            }
        }
        let raft_dir = tempfile::Builder::new()
            .prefix("raft-group-replay")
            .tempdir()
            .map_err(|err| Error::Other(Box::new(err)))?;
        let mut raft_config = rfengine::RfEngineConfig::default();
        raft_config.disable_compaction = true;
        let raft = rfengine::RfEngine::open(raft_dir.path(), &raft_config, None, None)
            .map_err(|err| Error::Other(Box::new(err)))?;
        let runtime = Builder::new_multi_thread()
            .worker_threads(worker_threads.max(1))
            .thread_name("raft-log-backup-replay")
            .thread_stack_size(10 << 20)
            .enable_all()
            .with_sys_hooks()
            .build()
            .map_err(|err| Error::Other(Box::new(err)))?;
        let permits = Arc::new(Semaphore::new(file_concurrency.max(1)));
        let (errors, receiver) = mpsc::unbounded();
        let mut session = Self {
            regions: HashMap::new(),
            runtime,
            raft,
            errors: receiver,
            _raft_dir: raft_dir,
        };
        for region_meta in region_metas {
            let region_id = region_meta.region_id;
            let (sender, mut messages) = mpsc::unbounded();
            let engine = engine.clone();
            let raft = session.raft.clone();
            let permits = permits.clone();
            let errors = errors.clone();
            session
                .runtime
                .spawn(tikv_util::init_task_local(async move {
                    tikv_util::set_current_region(region_id);
                    let mut region = match ReplayRegion::new(engine, raft, region_meta, permits) {
                        Ok(region) => region,
                        Err(err) => {
                            let _ = errors.unbounded_send(err);
                            return;
                        }
                    };
                    while let Some(message) = messages.next().await {
                        match message {
                            ReplayMessage::Block(read) => {
                                if let Err(err) = region.block(read).await {
                                    let _ = errors.unbounded_send(err);
                                    return;
                                }
                            }
                            ReplayMessage::Current(sender) => {
                                let _ = sender.send(region.current());
                            }
                        }
                    }
                    if let Err(err) = region.check_complete() {
                        let _ = errors.unbounded_send(err);
                    }
                }));
            session.regions.insert(region_id, ReplayHandle { sender });
        }
        Ok(session)
    }

    /// Drives the descriptor stream and joins the Region actors before
    /// returning. Call from the synchronous restore path.
    pub fn replay(
        mut self,
        blocks: impl Stream<Item = Result<BlockRead>>,
    ) -> Result<Vec<RegionProgress>> {
        self.runtime.block_on(Self::route_blocks(
            &mut self.regions,
            &mut self.errors,
            blocks,
        ))
    }

    async fn route_blocks(
        regions: &mut HashMap<u64, ReplayHandle>,
        errors: &mut mpsc::UnboundedReceiver<Error>,
        blocks: impl Stream<Item = Result<BlockRead>>,
    ) -> Result<Vec<RegionProgress>> {
        let replay = async {
            futures::pin_mut!(blocks);
            while let Some(read) = blocks.try_next().await? {
                let id = read.block.region_id;
                let region = regions.get(&id).ok_or_else(|| {
                    RaftLogBackupError::InvalidReplayState(format!("input for unknown region {id}"))
                })?;
                region.send(ReplayMessage::Block(read))?;
            }
            let receivers = regions
                .drain()
                .map(|(_, region)| region.current())
                .collect::<Result<Vec<_>>>()?;
            try_join_all(receivers)
                .await
                .map_err(|err| Error::Other(Box::new(err)))
        };
        let result = tokio::select! {
            biased;
            Some(err) = errors.next() => return Err(err),
            result = replay => result,
        };
        // An actor reports its failure before closing its mailbox or reply.
        // If that closure wins the select race, preserve the original error.
        let progress = result.map_err(|err| errors.try_recv().unwrap_or(err))?;
        // A Current reply only describes state. Wait for all actors to check
        // input EOF before reporting a successful complete restore.
        if let Some(err) = errors.next().await {
            return Err(err);
        }
        Ok(progress)
    }
}

/// Tracks contiguous ranges admitted to download for one Region. Only metadata
/// beyond a missing prefix is retained; replay still validates the entries.
struct RegionReadOrder {
    covered_index: u64,
    // No pending range contains another, so both starts and ends increase.
    pending: BTreeMap<u64, BlockRead>,
}

impl RegionReadOrder {
    fn new(covered_index: u64) -> Self {
        Self {
            covered_index,
            pending: BTreeMap::new(),
        }
    }

    /// Admits a contiguous block, skips covered input, or defers a gap.
    fn admit(&mut self, read: BlockRead) -> Option<BlockRead> {
        if *read.log_range.end() <= self.covered_index {
            return None;
        }
        if *read.log_range.start() > self.covered_index + 1 {
            self.defer(read);
            return None;
        }
        self.advance(*read.log_range.end());
        Some(read)
    }

    /// Keeps only ranges that extend the pending coverage.
    fn defer(&mut self, read: BlockRead) {
        let start = *read.log_range.start();
        let end = *read.log_range.end();
        if self
            .pending
            .range(..=start)
            .next_back()
            .is_some_and(|(_, previous)| *previous.log_range.end() >= end)
        {
            return;
        }
        while let Some((&covered_start, previous)) = self.pending.range(start..).next() {
            if *previous.log_range.end() > end {
                break;
            }
            self.pending.remove(&covered_start);
        }
        self.pending.insert(start, read);
    }

    /// Chooses the furthest-reaching range whose missing prefix is covered.
    fn next_pending(&mut self) -> Option<BlockRead> {
        let next_index = self.covered_index.checked_add(1)?;
        let (&start, _) = self.pending.range(..=next_index).next_back()?;
        let read = self.pending.remove(&start).unwrap();
        self.advance(*read.log_range.end());
        Some(read)
    }

    /// Extends the contiguous prefix and releases covered waiting ranges.
    fn advance(&mut self, index: u64) {
        self.covered_index = index;
        while let Some(entry) = self.pending.first_entry() {
            if *entry.get().log_range.end() > index {
                return;
            }
            entry.remove();
        }
    }

    /// At input EOF, deferred descriptors prove that a prefix is still missing.
    /// The replayer separately verifies the final consumed index.
    fn check_pending(&self, region_id: u64) -> Result<()> {
        let Some((&first_index, _)) = self.pending.first_key_value() else {
            return Ok(());
        };
        Err(RaftLogBackupError::IncompleteBackup(format!(
            "Region {region_id} has an index hole: expected {}, next block starts at {first_index}",
            self.covered_index + 1,
        ))
        .into())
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
