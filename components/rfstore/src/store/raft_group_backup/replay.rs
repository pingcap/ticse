// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{cell::RefCell, collections::VecDeque, future::Future, sync::Arc};

use bytes::Buf;
use kvengine::{Engine, FilePrepareType, PrepareOpts, Shard, ShardMeta};
use kvproto::metapb;
use protobuf::Message;
use raft_proto::eraftpb;
use rfenginepb::InitialSnapshot;
use slog_global::info;
use tikv_util::{
    time::Instant,
    yatp_pool::{DefaultTicker, FuturePool, YatpPoolBuilder},
};

use crate::store::{
    Applier as RfApplier, ApplyContext, ApplyMsg, ApplyMsgs, Config, MsgApply, PreprocessContext,
    PreprocessRef, PreprocessScene, RaftApplyState, TERM_KEY,
    metrics::{
        NATIVE_BR_RAFT_GROUP_BACKUP_REGION_ENTRY_COUNT,
        NATIVE_BR_RAFT_GROUP_BACKUP_REGION_KV_BYTES, NATIVE_BR_RAFT_GROUP_BACKUP_REGION_KV_COUNT,
        NATIVE_BR_RAFT_GROUP_BACKUP_REGION_RAFT_BYTES,
        NATIVE_BR_RAFT_GROUP_BACKUP_REGION_REPLAY_DURATION_SECONDS,
    },
    peer::get_preprocess_cmd,
    peer_storage::encode_snap_data,
    recovery_log::prepare_txn_file_ref,
    rlog,
};

thread_local! {
    static REPLAY_CONTEXT: RefCell<Option<ReplayContext>> = const { RefCell::new(None) };
}

struct ReplayContext {
    apply: ApplyContext,
    raft: rfengine::RfEngine,
    cfg: Config,
}

/// Buffers consecutive committed Raft entries.
#[derive(Default)]
struct RaftLogBuffer {
    entries: VecDeque<eraftpb::Entry>,
}

impl RaftLogBuffer {
    fn push(&mut self, entry: eraftpb::Entry) {
        debug_assert!(
            self.entries
                .back()
                .is_none_or(|last| last.index + 1 == entry.index)
        );
        self.entries.push_back(entry);
    }

    fn discard_through(&mut self, index: u64) {
        let count = self.entries.partition_point(|entry| entry.index <= index);
        self.entries.drain(..count);
        // An idle Region should release the allocation of a much larger tail.
        if self.entries.len() <= self.entries.capacity() / 4 {
            self.entries.shrink_to_fit();
        }
    }

    fn take(&mut self) -> VecDeque<eraftpb::Entry> {
        std::mem::take(&mut self.entries)
    }
}

/// Applies finite batches of committed Raft entries to an initialized KVEngine.
///
/// Duplicate indexes are skipped, while an index greater than the next
/// expected index fails as a hole. Every selected index is consumed even when
/// it has no logical KV mutation.
pub struct Replayer {
    region: Applier,
    source_region: metapb::Region,
    tail: RaftLogBuffer,
}

impl Replayer {
    /// Creates a direct replayer for a shard that has already loaded its
    /// raft-group backup initial_snapshot.
    pub fn new(
        engine: &Engine,
        mut region: metapb::Region,
        shard: Arc<Shard>,
        meta: ShardMeta,
        exported_index: u64,
    ) -> kvengine::Result<Self> {
        let store_id = engine.get_engine_id();
        let region_id = shard.id;
        if region.get_id() != region_id
            || region.get_region_epoch().get_version() != shard.ver
            || meta.id != region_id
            || meta.ver != shard.ver
        {
            return Err(kvengine::Error::ErrOpen(format!(
                "raft-group backup replay target does not match shard {}:{}",
                region_id, shard.ver
            )));
        }
        let initial_snapshot_index = shard.get_write_sequence();
        let initial_snapshot_term = shard.get_property(TERM_KEY).unwrap().get_u64_le();
        let sequence = Progress::new(initial_snapshot_index, exported_index);
        let stats = ReplayStats::new(
            &region,
            store_id,
            initial_snapshot_index,
            initial_snapshot_term,
            exported_index,
        );
        let stats = if sequence.is_complete() {
            stats.observe(0, 0);
            None
        } else {
            Some(stats)
        };
        let source_region = region.clone();
        let mut peer = metapb::Peer::default();
        peer.set_id(region_id);
        peer.set_store_id(store_id);
        region.set_peers(vec![peer].into());
        Ok(Self {
            region: Applier {
                shard,
                // ShardMeta::clone shares mutable properties. Source cleanup
                // must not clear delete prefixes for the retained target SSTs.
                logical_meta: (!sequence.is_complete())
                    .then(|| ShardMeta::new(meta.engine_id, &meta.to_change_set())),
                meta,
                region: Some(region),
                store_id,
                applier: None,
                sequence,
                final_term: initial_snapshot_term,
                stats,
            },
            source_region,
            tail: RaftLogBuffer::default(),
        })
    }

    fn region_id(&self) -> u64 {
        self.region.shard.id
    }

    /// Applies one finite batch on a raft-group backup replay pool worker.
    /// Accumulates durable metadata and the unpersisted tail across batches.
    /// At the target index, loads the resulting SSTs and replays the tail into
    /// the caller's engine for the normal restore flush.
    pub fn replay_entries(&mut self, entries: Vec<eraftpb::Entry>) -> kvengine::Result<()> {
        tikv_util::set_current_region(self.region_id());
        if self.region.sequence.is_complete() {
            return Ok(());
        }
        with_replay_context(|ctx| self.replay_with_context(ctx, entries))
    }

    fn replay_with_context(
        &mut self,
        ctx: &mut ReplayContext,
        entries: Vec<eraftpb::Entry>,
    ) -> kvengine::Result<()> {
        for mut entry in entries {
            if !self
                .region
                .sequence
                .should_apply(self.region_id(), entry.index)?
            {
                continue;
            }
            self.region.stats.as_mut().unwrap().record_entry(&entry);
            self.region.preprocess_entry(ctx, &mut entry)?;
            self.region.final_term = entry.term;
            self.tail.push(entry);
        }
        // REVIEW CAREFULLY: source hard-limit switches have no Raft entry of
        // their own, and their flush records can arrive in later batches after
        // additional writes. As in recovery, load persisted metadata first and
        // replay only entries above data_sequence. Switching at the flush record
        // would discard writes between the source switch and that record.
        self.tail.discard_through(self.region.meta.data_sequence);
        if !self.region.sequence.is_complete() {
            return Ok(());
        }
        let tail = self.tail.take();
        self.region.load_snapshot(&ctx.apply)?;
        self.region.replay_tail(&mut ctx.apply, tail)?;
        self.region.finalize(&mut ctx.apply)
    }

    /// Returns the consumed Raft position, including entries without KV writes.
    pub fn consumed_index(&self) -> u64 {
        self.region.sequence.consumed_index
    }

    /// Captures the current file layout and properties. The snapshot index is
    /// the persisted data sequence; tail memtables still belong to the engine.
    pub fn snapshot(&self) -> InitialSnapshot {
        let mut snapshot = InitialSnapshot::new();
        snapshot.index = self.region.meta.data_sequence;
        snapshot.set_snapshot_data(
            encode_snap_data(&self.source_region, &self.region.meta.to_change_set()).to_vec(),
        );
        snapshot
    }
}

fn with_replay_context<T>(f: impl FnOnce(&mut ReplayContext) -> T) -> T {
    REPLAY_CONTEXT.with_borrow_mut(|ctx| {
        f(ctx
            .as_mut()
            .expect("raft-group backup replay task must run on its replay pool"))
    })
}

fn init_replay_context(engine: Engine, raft: rfengine::RfEngine) {
    REPLAY_CONTEXT.with_borrow_mut(|ctx| {
        assert!(
            ctx.is_none(),
            "raft-group backup replay context already initialized"
        );
        *ctx = Some(ReplayContext {
            apply: ApplyContext::new(engine, None, None, None),
            raft,
            cfg: Config::default(),
        });
    });
}

fn destroy_replay_context() {
    REPLAY_CONTEXT.with_borrow_mut(|ctx| {
        assert!(
            ctx.take().is_some(),
            "raft-group backup replay context is not initialized"
        );
    });
}

/// Owns workers initialized with the replay engine's apply context. Dropping
/// the pool cancels queued work and joins workers before replay resources drop.
pub struct Pool {
    pool: FuturePool,
}

impl Pool {
    /// Creates the workers used for snapshot loading, decoding, and replay.
    /// `raft` is an empty scratch engine required by preprocessing; this pool
    /// never applies or persists metadata or Raft entries to it.
    pub fn new(engine: Engine, raft: rfengine::RfEngine, concurrency: usize) -> Self {
        let concurrency = concurrency.max(1);
        let pool = YatpPoolBuilder::new(DefaultTicker)
            .name_prefix("raft-group-backup-replay")
            .stack_size(10 << 20)
            .thread_count(1, concurrency, concurrency)
            .after_start(move || init_replay_context(engine.clone(), raft.clone()))
            .before_stop(destroy_replay_context)
            .build_future_pool();
        Self { pool }
    }

    /// Submits finite work and returns its result. Dropping the result future
    /// leaves the work owned by this pool until it completes or the pool drops.
    pub fn spawn<F>(
        &self,
        work: F,
    ) -> kvengine::Result<impl Future<Output = kvengine::Result<F::Output>> + Send + use<F>>
    where
        F: Future + Send + 'static,
        F::Output: Send,
    {
        let handle = self
            .pool
            .spawn_handle(work)
            .map_err(|err| kvengine::Error::Other(Box::new(err)))?;
        Ok(async move {
            handle
                .await
                .map_err(|err| kvengine::Error::Other(Box::new(err)))
        })
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        self.pool.shutdown();
    }
}

/// Owns one Region's metadata while applying source entries in order.
struct Applier {
    shard: Arc<Shard>,
    logical_meta: Option<ShardMeta>,
    meta: ShardMeta,
    region: Option<metapb::Region>,
    store_id: u64,
    applier: Option<RfApplier>,
    sequence: Progress,
    final_term: u64,
    stats: Option<ReplayStats>,
}

impl Applier {
    fn preprocess_entry(
        &mut self,
        ctx: &mut ReplayContext,
        entry: &mut eraftpb::Entry,
    ) -> kvengine::Result<()> {
        let region = self.region.as_mut().unwrap();
        let mut peer = region.peers[0].clone();
        // This scene filters topology commands before preprocessing. Their
        // peer/merge bookkeeping is unused and need not survive this call.
        let mut preprocess = PreprocessRef {
            region,
            preprocessed_region: &mut None,
            peer: &mut peer,
            shard_meta: &mut self.logical_meta,
            raft_state: &mut Default::default(),
            raft_hard_state: Default::default(),
            is_leader: false,
            preprocessed_index: &mut self.sequence.consumed_index,
            last_committed_split_idx: &mut 0,
            pending_truncate: &mut None,
            pending_merge_state: &mut None,
            want_rollback_merge_peers: &mut Default::default(),
            learner_skip_idx: &mut 0,
            encryption_state: &mut Default::default(),
        };
        let mut preprocess_ctx = PreprocessContext {
            store_id: self.store_id,
            raft: &ctx.raft,
            raft_wb: &mut rfengine::WriteBatch::new(),
            remove_dependents: &mut Vec::new(),
            apply_msgs: &mut ApplyMsgs::default(),
            cfg: &ctx.cfg,
            destroying: &mut Default::default(),
            scene: PreprocessScene::RaftGroupReplay {
                target_meta: &mut self.meta,
            },
        };
        preprocess
            .preprocess_raft_group_entry(&mut preprocess_ctx, entry)
            .map_err(|err| kvengine::Error::ErrOpen(err.to_string()))
    }

    fn load_snapshot(&mut self, ctx: &ApplyContext) -> kvengine::Result<()> {
        let snapshot = ctx.engine.prepare_change_set(
            self.meta.to_change_set(),
            PrepareOpts {
                prepare_type: FilePrepareType::from_shard_meta(&self.meta),
                table_filter: Some(Arc::new(|_, table| table.has_locks())),
                ..Default::default()
            },
        )?;
        ctx.engine.ingest(snapshot, false)?;
        self.logical_meta = None;
        self.shard = ctx.engine.get_shard_with_ver(self.meta.id, self.meta.ver)?;
        let apply_state = RaftApplyState::new(
            self.meta.data_sequence,
            self.shard.get_property(TERM_KEY).unwrap().get_u64_le(),
        );
        self.applier = Some(RfApplier::new_for_recover(
            self.store_id,
            self.region.take().unwrap(),
            self.shard.try_new_snap_access()?,
            apply_state,
        ));
        Ok(())
    }

    fn replay_tail(
        &mut self,
        ctx: &mut ApplyContext,
        entries: VecDeque<eraftpb::Entry>,
    ) -> kvengine::Result<()> {
        let mut batch = Vec::new();
        for entry in entries {
            let txn_file_ref = get_preprocess_cmd(&entry).and_then(|request| {
                let custom = rlog::get_custom_log(&request)?;
                custom
                    .is_txn_file_ref()
                    .then(|| custom.get_txn_file_ref().unwrap())
            });
            if let Some(txn_file_ref) = txn_file_ref {
                // Apply preceding property changes before resolving this file's
                // encryption state. Keep recovery's Result-based preparation.
                self.apply_entries(ctx, std::mem::take(&mut batch))?;
                prepare_txn_file_ref(
                    &ctx.engine,
                    &txn_file_ref,
                    self.applier.as_ref().unwrap().current_encryption_state(),
                )?;
            }
            batch.push(entry);
        }
        self.apply_entries(ctx, batch)
    }

    fn apply_entries(
        &mut self,
        ctx: &mut ApplyContext,
        entries: Vec<eraftpb::Entry>,
    ) -> kvengine::Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let applier = self.applier.as_mut().unwrap();
        let written_bytes = applier.metrics.written_bytes;
        let written_keys = applier.metrics.written_keys;
        applier.handle_msg(
            ctx,
            ApplyMsg::Apply {
                start: std::time::Instant::now(),
                apply: MsgApply::new_for_replication(entries),
            },
        );
        applier.metrics.written_bytes += written_bytes;
        applier.metrics.written_keys += written_keys;
        // Offline replay has no Peer or maintenance loop to retry an
        // unavailable encryption key.
        if let Some(index) = applier.encryption_paused_index() {
            return Err(kvengine::Error::EncryptionKeyUnavailable(format!(
                "raft-group backup replay paused at index {index}"
            )));
        }
        Ok(())
    }

    fn finalize(&mut self, ctx: &mut ApplyContext) -> kvengine::Result<()> {
        let index = self.sequence.consumed_index;
        let mut write_batch = ctx.get_engine_wb(self.shard.id);
        write_batch.set_sequence(index);
        write_batch.set_property(TERM_KEY, &self.final_term.to_le_bytes());
        ctx.engine.write_checked(&mut write_batch, &[])?;
        drop(write_batch);
        self.shard.update_write_sequence_on_recover(index);

        self.meta
            .set_property(TERM_KEY, &self.final_term.to_le_bytes());
        // Lock-only TxnFileRef commands update properties without writing an SST.
        if let Some(txn_file_ref) = self.shard.get_property(kvengine::TXN_FILE_REF) {
            self.meta
                .set_property_bytes(kvengine::TXN_FILE_REF, txn_file_ref);
        }
        let applier = self.applier.take().unwrap();
        self.stats
            .take()
            .unwrap()
            .observe(applier.metrics.written_bytes, applier.metrics.written_keys);
        Ok(())
    }
}

struct Progress {
    consumed_index: u64,
    exported_index: u64,
}

impl Progress {
    fn new(initial_snapshot_index: u64, exported_index: u64) -> Self {
        Self {
            consumed_index: initial_snapshot_index,
            exported_index,
        }
    }

    fn should_apply(&self, region_id: u64, index: u64) -> kvengine::Result<bool> {
        if index > self.exported_index || index <= self.consumed_index {
            return Ok(false);
        }
        if index > self.consumed_index + 1 {
            return Err(kvengine::Error::ErrOpen(format!(
                "raft-group backup Region {} has an index hole: expected {}, got {}",
                region_id,
                self.consumed_index + 1,
                index
            )));
        }
        Ok(true)
    }

    fn is_complete(&self) -> bool {
        self.consumed_index >= self.exported_index
    }
}

struct ReplayStats {
    span_id: u64,
    start: Instant,
    entry_count: usize,
    raft_bytes: usize,
    completed: bool,
}

impl ReplayStats {
    fn new(
        region: &metapb::Region,
        store_id: u64,
        initial_snapshot_index: u64,
        initial_snapshot_term: u64,
        exported_index: u64,
    ) -> Self {
        let span_id = rand::random::<u64>();
        info!("raft-group backup region replay started";
            "span_id" => format_args!("r{span_id:016x}"),
            "region" => ?region,
            "store_id" => store_id,
            "initial_snapshot_index" => initial_snapshot_index,
            "initial_snapshot_term" => initial_snapshot_term,
            "exported_index" => exported_index);
        Self {
            span_id,
            start: Instant::now(),
            entry_count: 0,
            raft_bytes: 0,
            completed: false,
        }
    }

    fn record_entry(&mut self, entry: &eraftpb::Entry) {
        self.entry_count += 1;
        self.raft_bytes += entry.compute_size() as usize;
    }

    fn observe(mut self, kv_bytes: u64, kv_count: u64) {
        NATIVE_BR_RAFT_GROUP_BACKUP_REGION_REPLAY_DURATION_SECONDS
            .observe(self.start.saturating_elapsed_secs());
        NATIVE_BR_RAFT_GROUP_BACKUP_REGION_ENTRY_COUNT.observe(self.entry_count as f64);
        NATIVE_BR_RAFT_GROUP_BACKUP_REGION_KV_BYTES.observe(kv_bytes as f64);
        NATIVE_BR_RAFT_GROUP_BACKUP_REGION_KV_COUNT.observe(kv_count as f64);
        NATIVE_BR_RAFT_GROUP_BACKUP_REGION_RAFT_BYTES.observe(self.raft_bytes as f64);
        self.completed = true;
        info!("raft-group backup region replay finished";
            "span_id" => format_args!("r{:016x}", self.span_id),
            "duration_seconds" => self.start.saturating_elapsed_secs(),
            "entry_count" => self.entry_count,
            "raft_bytes" => self.raft_bytes,
            "kv_bytes" => kv_bytes,
            "kv_count" => kv_count);
    }
}

impl Drop for ReplayStats {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        info!("raft-group backup region replay aborted";
            "span_id" => format_args!("r{:016x}", self.span_id),
            "duration_seconds" => self.start.saturating_elapsed_secs(),
            "entry_count" => self.entry_count,
            "raft_bytes" => self.raft_bytes);
    }
}

#[cfg(test)]
mod tests {
    use kvengine::test_engine;

    use super::*;
    use crate::store::peer_storage::decode_snap_data;

    struct ReplayContextGuard;

    impl Drop for ReplayContextGuard {
        fn drop(&mut self) {
            destroy_replay_context();
        }
    }

    fn empty_entry(index: u64, term: u64) -> eraftpb::Entry {
        let mut entry = eraftpb::Entry::default();
        entry.index = index;
        entry.term = term;
        entry
    }

    fn replay_fixture(exported_index: u64) -> (test_engine::TestEngine, Replayer, Arc<Shard>) {
        let (test_engine, _) = test_engine::new_test_engine();
        let engine = test_engine.engine.clone();
        let shard = engine.get_shard(1).unwrap();
        engine.set_shard_active(shard.id, false);
        shard.set_property(TERM_KEY, &1_u64.to_le_bytes());

        let mut region = metapb::Region::default();
        region.set_id(shard.id);
        region.mut_region_epoch().set_version(shard.ver);
        let mut peer = metapb::Peer::default();
        peer.set_id(1);
        peer.set_store_id(engine.get_engine_id());
        region.set_peers(vec![peer].into());
        let mut meta = ShardMeta::new(engine.get_engine_id(), &test_engine::new_initial_cs(false));
        meta.set_property(TERM_KEY, &1_u64.to_le_bytes());
        let replayer = Replayer::new(&engine, region, shard.clone(), meta, exported_index).unwrap();
        (test_engine, replayer, shard)
    }

    fn custom_entry(
        index: u64,
        kind: rlog::CustomRaftLogType,
        build: impl FnOnce(&mut rlog::CustomBuilder),
    ) -> eraftpb::Entry {
        let mut builder = rlog::CustomBuilder::new();
        builder.set_type(kind);
        build(&mut builder);
        let mut request = kvproto::raft_cmdpb::RaftCmdRequest::default();
        request.mut_header().mut_region_epoch().set_version(1);
        request.set_custom_request(builder.build());
        let mut entry = empty_entry(index, 3);
        entry.set_data(request.write_to_bytes().unwrap().into());
        entry
    }

    #[test]
    fn test_replay_applies_tail_and_records_final_term() {
        use kvengine::test_engine::{SnapshotTestData, new_test_lock};
        use rlog::CustomRaftLogType::{Commit, OnePc, Prewrite};

        let committed = new_test_lock(b"committed", 20, b"committed value");
        let pending = new_test_lock(b"pending", 40, b"pending value");
        // Historical topology entries retain their positions without changing the
        // Region.
        let mut rollback = kvproto::raft_cmdpb::RaftCmdRequest::default();
        rollback.mut_header().mut_region_epoch().version = 1;
        rollback
            .mut_admin_request()
            .set_cmd_type(kvproto::raft_cmdpb::AdminCmdType::RollbackMerge);
        rollback.mut_admin_request().mut_rollback_merge().commit = 1;
        let mut topology = empty_entry(6, 4);
        topology.context = crate::store::peer::ProposalContext::PRE_PROCESS
            .to_vec()
            .into();
        topology.data = rollback.write_to_bytes().unwrap().into();
        let history = [
            custom_entry(1, OnePc, |log| {
                log.append_one_pc(b"k", b"old value", false, false, 1, 11)
            }),
            custom_entry(2, Prewrite, |log| {
                log.append_lock(b"committed", &committed.to_bytes())
            }),
            custom_entry(3, Commit, |log| log.append_commit(b"committed", 30)),
            custom_entry(4, OnePc, |log| {
                log.append_one_pc(b"k", b"new value", false, false, 4, 14)
            }),
            custom_entry(5, Prewrite, |log| {
                log.append_lock(b"pending", &pending.to_bytes())
            }),
            topology,
        ];
        let mut expected = SnapshotTestData::default();
        expected.put(b"k", 11, b"old value");
        expected.put(b"k", 14, b"new value");
        expected.put(b"committed", 30, b"committed value");
        expected.lock(b"pending", &pending.to_bytes());

        let (engine, mut replayer, shard) = replay_fixture(6);
        let raft_dir = tempfile::tempdir().unwrap();
        let mut config = rfengine::RfEngineConfig::default();
        config.disable_compaction = true;
        let raft = rfengine::RfEngine::open(raft_dir.path(), &config, None, None).unwrap();
        init_replay_context(engine.engine.clone(), raft);
        let _ctx = ReplayContextGuard;
        replayer.replay_entries(history.into()).unwrap();
        assert_eq!(replayer.consumed_index(), 6);
        let snapshot = replayer.snapshot();
        let (_, metadata) = decode_snap_data(snapshot.get_snapshot_data()).unwrap();
        let meta = ShardMeta::new(engine.get_engine_id(), &metadata);
        assert_eq!(meta.get_property(TERM_KEY).unwrap().get_u64_le(), 4);
        expected.verify(&engine, &[shard.id]);
    }
}
