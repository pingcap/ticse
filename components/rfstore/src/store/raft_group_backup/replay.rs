// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{cell::RefCell, future::Future, sync::Arc};

use bytes::Buf;
use kvengine::{Engine, Shard, ShardMeta};
use kvenginepb::ChangeSet;
use kvproto::metapb;
use protobuf::Message;
use raft_proto::eraftpb;
use rfenginepb::InitialSnapshot;
use slog_global::info;
use tikv_util::{
    time::Instant,
    yatp_pool::{DefaultTicker, FuturePool, YatpPoolBuilder},
};
use trace_event::types::TraceContext;

use crate::store::{
    Applier, ApplyContext, ApplyLogError, RaftApplyState, TERM_KEY, is_change_set_affect_mem_table,
    is_property_change_set,
    metrics::{
        NATIVE_BR_COMMITTED_LOG_REGION_ENTRY_COUNT, NATIVE_BR_COMMITTED_LOG_REGION_KV_BYTES,
        NATIVE_BR_COMMITTED_LOG_REGION_KV_COUNT, NATIVE_BR_COMMITTED_LOG_REGION_RAFT_BYTES,
        NATIVE_BR_COMMITTED_LOG_REGION_REPLAY_DURATION_SECONDS,
    },
    peer_storage::encode_snap_data,
    raft_group_backup::exporting,
    recovery_log::{prepare_txn_file_ref, recover_change_set},
    rlog,
};

const REPLAY_FLUSH_BYTES: u64 = 256 * 1024 * 1024;

thread_local! {
    static COMMITTED_LOG_REPLAY_CONTEXT: RefCell<Option<ApplyContext>> = const { RefCell::new(None) };
}

fn replay_flush_bytes() -> u64 {
    fail::fail_point!("committed_log_replay_flush_bytes", |value| {
        value.unwrap().parse().unwrap()
    });
    REPLAY_FLUSH_BYTES
}

/// One Region to replay from a committed-log initial_snapshot.
pub struct CommittedLogReplayTarget {
    region: metapb::Region,
    shard: Arc<Shard>,
    meta: ShardMeta,
    exported_index: u64,
}

impl CommittedLogReplayTarget {
    /// Creates a replay target whose shard has already loaded its
    /// initial_snapshot.
    pub fn new(
        region: metapb::Region,
        shard: Arc<Shard>,
        meta: ShardMeta,
        exported_index: u64,
    ) -> Self {
        Self {
            region,
            shard,
            meta,
            exported_index,
        }
    }
}

/// Applies finite batches of committed Raft entries to an initialized KVEngine.
///
/// Duplicate indexes are skipped, while an index greater than the next
/// expected index fails as a hole. Every selected index is consumed even when
/// it has no logical KV mutation.
pub struct CommittedLogReplayer {
    region: CommittedLogReplayApplier,
    flush_bytes: u64,
    source_region: metapb::Region,
    flushed_snapshot: Option<InitialSnapshot>,
}

impl CommittedLogReplayer {
    /// Creates a direct replayer for a shard that has already loaded its
    /// committed-log initial_snapshot.
    pub fn new(engine: Engine, mut target: CommittedLogReplayTarget) -> kvengine::Result<Self> {
        let store_id = engine.get_engine_id();
        let region_id = target.shard.id;
        if target.region.get_id() != region_id
            || target.region.get_region_epoch().get_version() != target.shard.ver
            || target.meta.id != region_id
            || target.meta.ver != target.shard.ver
        {
            return Err(kvengine::Error::ErrOpen(format!(
                "committed-log replay target does not match shard {}:{}",
                region_id, target.shard.ver
            )));
        }
        let initial_snapshot_index = target.shard.get_write_sequence();
        let initial_snapshot_term = target.shard.get_property(TERM_KEY).unwrap().get_u64_le();
        let sequence =
            CommittedLogReplaySequence::new(initial_snapshot_index, target.exported_index);
        let stats = CommittedLogReplayStats::new(
            &target.region,
            store_id,
            initial_snapshot_index,
            initial_snapshot_term,
            target.exported_index,
        );
        let stats = if sequence.is_complete() {
            stats.observe(0, 0);
            None
        } else {
            Some(stats)
        };
        let source_region = target.region.clone();
        let mut peer = metapb::Peer::default();
        peer.set_id(region_id);
        peer.set_store_id(store_id);
        target.region.set_peers(vec![peer].into());
        Ok(Self {
            region: CommittedLogReplayApplier {
                shard: target.shard,
                meta: target.meta,
                region: Some(target.region),
                store_id,
                applier: None,
                sequence,
                final_term: initial_snapshot_term,
                bytes_at_last_flush: 0,
                stats,
            },
            flush_bytes: replay_flush_bytes(),
            source_region,
            flushed_snapshot: None,
        })
    }

    /// Returns whether the Region reached its exported index.
    pub fn is_complete(&self) -> bool {
        self.region.sequence.is_complete()
    }

    fn region_id(&self) -> u64 {
        self.region.shard.id
    }

    /// Applies one finite batch on a committed-log replay pool worker.
    /// Includes the existing synchronous flushes and retains ownership on
    /// error.
    pub fn replay_entries(&mut self, entries: Vec<eraftpb::Entry>) -> kvengine::Result<()> {
        tikv_util::set_current_region(self.region_id());
        for entry in entries {
            self.replay_entry(&entry)?;
        }
        Ok(())
    }

    /// Returns the consumed Raft position, including entries without KV writes.
    pub fn consumed_index(&self) -> u64 {
        self.region.sequence.consumed_index
    }

    /// Takes the latest snapshot produced by a successful flush since the last
    /// call. The snapshot is frozen before subsequent entries can mutate
    /// metadata.
    pub fn take_flushed_snapshot(&mut self) -> Option<InitialSnapshot> {
        self.flushed_snapshot.take()
    }

    fn replay_entry(&mut self, entry: &eraftpb::Entry) -> kvengine::Result<()> {
        with_replay_context(|ctx| {
            let was_complete = self.region.sequence.is_complete();
            self.region.replay_entry(ctx, entry)?;
            if !was_complete && self.region.sequence.is_complete() {
                self.region.finalize(ctx)?;
            } else if self.region.applier.as_ref().is_some_and(|applier| {
                applier
                    .metrics
                    .written_bytes
                    .saturating_sub(self.region.bytes_at_last_flush)
                    >= self.flush_bytes
            }) {
                self.region.flush(ctx)?;
            } else {
                return Ok(());
            }
            let mut snapshot = InitialSnapshot::default();
            snapshot.index = self.consumed_index();
            snapshot.snapshot_data =
                encode_snap_data(&self.source_region, &self.region.meta.to_change_set()).to_vec();
            self.flushed_snapshot = Some(snapshot);
            Ok(())
        })
    }
}

fn with_replay_context<T>(f: impl FnOnce(&mut ApplyContext) -> T) -> T {
    COMMITTED_LOG_REPLAY_CONTEXT.with_borrow_mut(|ctx| {
        f(ctx
            .as_mut()
            .expect("committed-log replay task must run on its replay pool"))
    })
}

fn init_replay_context(engine: Engine) {
    COMMITTED_LOG_REPLAY_CONTEXT.with_borrow_mut(|ctx| {
        assert!(
            ctx.is_none(),
            "committed-log replay context already initialized"
        );
        *ctx = Some(ApplyContext::new(engine, None, None, None));
    });
}

fn destroy_replay_context() {
    COMMITTED_LOG_REPLAY_CONTEXT.with_borrow_mut(|ctx| {
        assert!(
            ctx.take().is_some(),
            "committed-log replay context is not initialized"
        );
    });
}

/// Owns workers initialized with the replay engine's apply context. Dropping
/// the pool cancels queued work and joins workers before replay resources drop.
pub struct CommittedLogReplayPool {
    pool: FuturePool,
}

impl CommittedLogReplayPool {
    /// Creates the workers used for snapshot loading, decoding, and replay.
    pub fn new(engine: Engine, concurrency: usize) -> Self {
        let concurrency = concurrency.max(1);
        let pool = YatpPoolBuilder::new(DefaultTicker)
            .name_prefix("committed-log-replay")
            .stack_size(10 << 20)
            .thread_count(1, concurrency, concurrency)
            .after_start(move || init_replay_context(engine.clone()))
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

impl Drop for CommittedLogReplayPool {
    fn drop(&mut self) {
        self.pool.shutdown();
    }
}

/// Owns one Region's logical metadata and synchronous physical flushes while
/// replay is paused at an entry boundary. Source log sequences stay unchanged.
struct CommittedLogReplayApplier {
    shard: Arc<Shard>,
    meta: ShardMeta,
    region: Option<metapb::Region>,
    store_id: u64,
    applier: Option<Applier>,
    sequence: CommittedLogReplaySequence,
    final_term: u64,
    bytes_at_last_flush: u64,
    stats: Option<CommittedLogReplayStats>,
}

impl CommittedLogReplayApplier {
    fn replay_entry(
        &mut self,
        ctx: &mut ApplyContext,
        entry: &eraftpb::Entry,
    ) -> kvengine::Result<()> {
        if !self
            .sequence
            .should_apply(self.shard.id, entry.get_index())?
        {
            return Ok(());
        }

        if self.applier.is_none() {
            let snap = self.shard.try_new_snap_access()?;
            let apply_state = RaftApplyState::new(self.sequence.consumed_index, self.final_term);
            self.applier = Some(Applier::new_for_recover(
                self.store_id,
                self.region.take().unwrap(),
                snap,
                apply_state,
            ));
        }
        let applier = self.applier.as_mut().unwrap();
        self.stats.as_mut().unwrap().record_entry(entry);
        ctx.exec_log_index = entry.get_index();
        ctx.exec_log_term = entry.get_term();
        self.final_term = ctx.exec_log_term;
        applier.apply_state.applied_index = ctx.exec_log_index;
        applier.apply_state.applied_index_term = ctx.exec_log_term;
        self.replay_logical_entry(ctx, entry)?;
        self.sequence.advance();
        Ok(())
    }

    fn replay_logical_entry(
        &mut self,
        ctx: &mut ApplyContext,
        entry: &eraftpb::Entry,
    ) -> kvengine::Result<()> {
        if entry.data.is_empty() || entry.entry_type != eraftpb::EntryType::EntryNormal {
            return Ok(());
        }

        let applier = self.applier.as_mut().unwrap();
        let request = applier
            .parse_cmd(entry)
            .map_err(|err| kvengine::Error::EncryptionKeyUnavailable(err.to_string()))?;
        if request.get_header().get_region_epoch().version != self.shard.ver
            || request.has_admin_request()
        {
            return Ok(());
        }
        let Some(custom) = rlog::get_custom_log(&request) else {
            return Ok(());
        };
        match custom.get_type() {
            rlog::CustomRaftLogType::EngineMeta => {
                if !should_replay_logical_change_set(&custom.get_change_set().unwrap())? {
                    return Ok(());
                }
            }
            rlog::CustomRaftLogType::SwitchMemTable
            | rlog::CustomRaftLogType::TriggerTrimOverBound => return Ok(()),
            _ => {}
        }

        let encryption_state = applier.current_encryption_state();
        if custom.is_txn_file_ref() {
            prepare_txn_file_ref(
                &ctx.engine,
                &custom.get_txn_file_ref().unwrap(),
                encryption_state.clone(),
            )?;
        }
        let change_set = if custom.get_type() == rlog::CustomRaftLogType::EngineMeta {
            let change_set = custom.get_change_set().unwrap();
            let encryption_key = if is_property_change_set(&change_set) {
                None
            } else {
                encryption_state
                    .resolve_ready_key()
                    .map_err(|err| kvengine::Error::EncryptionKeyUnavailable(err.to_string()))?
            };
            Some(recover_change_set(
                ctx,
                entry,
                &self.meta,
                encryption_key.as_ref(),
                &custom,
                None,
            )?)
        } else {
            None
        };
        let replayed_change_set = change_set.clone();
        if change_set
            .as_ref()
            .is_none_or(is_change_set_affect_mem_table)
        {
            applier
                .exec_custom_log_may_pause(ctx, TraceContext::default(), &custom, change_set)
                .map_err(committed_log_apply_error)?;
        }
        if let Some(mut change_set) = replayed_change_set {
            if change_set.property_key == exporting::EXPORT_CONTROL_KEY {
                self.meta
                    .set_property(&change_set.property_key, &change_set.property_value);
            }
            change_set.set_sequence(ctx.exec_log_index);
            if !self.meta.is_duplicated_change_set(&mut change_set) {
                self.meta.apply_change_set(&change_set);
            }
        }
        fail::fail_point!("committed_log_replay_command_applied");
        Ok(())
    }

    fn flush(&mut self, ctx: &mut ApplyContext) -> kvengine::Result<()> {
        if self.applier.is_none() {
            return Ok(());
        }
        let span_id = self.stats.as_ref().unwrap().span_id;
        let start = Instant::now();
        info!("committed-log region flush started";
            "span_id" => format_args!("r{span_id:016x}"),
            "index" => self.sequence.consumed_index,
            "final" => self.sequence.is_complete());
        let result = self.flush_inner(ctx);
        info!("committed-log region flush finished";
            "span_id" => format_args!("r{span_id:016x}"),
            "duration_seconds" => start.saturating_elapsed_secs(),
            "error" => ?result.as_ref().err());
        result
    }

    fn flush_inner(&mut self, ctx: &mut ApplyContext) -> kvengine::Result<()> {
        let Some(applier) = self.applier.as_mut() else {
            return Ok(());
        };
        let index = self.sequence.consumed_index;
        let mut write_batch = ctx.get_engine_wb(self.shard.id);
        write_batch.set_sequence(index);
        write_batch.set_property(TERM_KEY, &self.final_term.to_le_bytes());
        ctx.engine.write_checked(&mut write_batch, &[])?;
        drop(write_batch);
        self.shard.update_write_sequence_on_recover(index);

        // Cached read state must not pin the memtables we are about to flush.
        applier.snap.take();
        applier.lock_cache.clear();
        ctx.engine
            .flush_shard_for_replay(&self.shard, &mut self.meta)?;
        self.meta
            .set_property(TERM_KEY, &self.final_term.to_le_bytes());
        // A lock-only TxnFileRef can update shard properties without producing
        // an SST flush. Its chunk references must survive engine replacement.
        if let Some(txn_file_ref) = self.shard.get_property(kvengine::TXN_FILE_REF) {
            self.meta
                .set_property_bytes(kvengine::TXN_FILE_REF, txn_file_ref);
        }
        self.bytes_at_last_flush = applier.metrics.written_bytes;
        Ok(())
    }

    fn finalize(&mut self, ctx: &mut ApplyContext) -> kvengine::Result<()> {
        if self.stats.is_none() {
            return Ok(());
        }
        let (written_bytes, written_keys) = self
            .applier
            .as_ref()
            .map(|applier| (applier.metrics.written_bytes, applier.metrics.written_keys))
            .unwrap_or_default();
        self.flush(ctx)?;
        self.applier.take();
        self.region.take();
        self.stats
            .take()
            .unwrap()
            .observe(written_bytes, written_keys);
        Ok(())
    }
}

struct CommittedLogReplaySequence {
    consumed_index: u64,
    exported_index: u64,
}

impl CommittedLogReplaySequence {
    fn new(initial_snapshot_index: u64, exported_index: u64) -> Self {
        Self {
            consumed_index: initial_snapshot_index,
            exported_index,
        }
    }

    fn should_apply(&self, region_id: u64, index: u64) -> kvengine::Result<bool> {
        if self.is_complete() || index > self.exported_index || index <= self.consumed_index {
            return Ok(false);
        }
        if index > self.consumed_index + 1 {
            return Err(kvengine::Error::ErrOpen(format!(
                "committed-log Region {} has an index hole: expected {}, got {}",
                region_id,
                self.consumed_index + 1,
                index
            )));
        }
        Ok(true)
    }

    fn advance(&mut self) {
        self.consumed_index += 1;
    }

    fn is_complete(&self) -> bool {
        self.consumed_index >= self.exported_index
    }
}

fn committed_log_apply_error(error: ApplyLogError) -> kvengine::Error {
    match error {
        ApplyLogError::EncryptionPause(pause) => {
            kvengine::Error::EncryptionKeyUnavailable(format!("{:?}", pause))
        }
        ApplyLogError::Error(error) => kvengine::Error::ErrOpen(error.to_string()),
    }
}

fn should_replay_logical_change_set(change_set: &ChangeSet) -> kvengine::Result<bool> {
    if is_property_change_set(change_set) || change_set.has_ingest_files() {
        return Ok(true);
    }
    // An initial_snapshot is published only after initial flush and already
    // contains its physical layout. The corresponding Raft record can still sort
    // after the initial_snapshot's data sequence, so treat it like other
    // physical-only changes.
    if change_set.has_snapshot()
        || change_set.has_split()
        || change_set.get_shard_delete()
        || change_set.has_parent()
        || change_set.has_restore_shard()
    {
        return Err(kvengine::Error::ErrOpen(format!(
            "committed-log replay contains a topology change set: {:?}",
            change_set
        )));
    }
    Ok(false)
}

struct CommittedLogReplayStats {
    span_id: u64,
    start: Instant,
    entry_count: usize,
    raft_bytes: usize,
    completed: bool,
}

impl CommittedLogReplayStats {
    fn new(
        region: &metapb::Region,
        store_id: u64,
        initial_snapshot_index: u64,
        initial_snapshot_term: u64,
        exported_index: u64,
    ) -> Self {
        let span_id = rand::random::<u64>();
        info!("committed-log region replay started";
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
        NATIVE_BR_COMMITTED_LOG_REGION_REPLAY_DURATION_SECONDS
            .observe(self.start.saturating_elapsed_secs());
        NATIVE_BR_COMMITTED_LOG_REGION_ENTRY_COUNT.observe(self.entry_count as f64);
        NATIVE_BR_COMMITTED_LOG_REGION_KV_BYTES.observe(kv_bytes as f64);
        NATIVE_BR_COMMITTED_LOG_REGION_KV_COUNT.observe(kv_count as f64);
        NATIVE_BR_COMMITTED_LOG_REGION_RAFT_BYTES.observe(self.raft_bytes as f64);
        self.completed = true;
        info!("committed-log region replay finished";
            "span_id" => format_args!("r{:016x}", self.span_id),
            "duration_seconds" => self.start.saturating_elapsed_secs(),
            "entry_count" => self.entry_count,
            "raft_bytes" => self.raft_bytes,
            "kv_bytes" => kv_bytes,
            "kv_count" => kv_count);
    }
}

impl Drop for CommittedLogReplayStats {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        info!("committed-log region replay aborted";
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

    fn replay_fixture(
        exported_index: u64,
    ) -> (test_engine::TestEngine, CommittedLogReplayer, Arc<Shard>) {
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
        let target = CommittedLogReplayTarget::new(region, shard.clone(), meta, exported_index);
        let replayer = CommittedLogReplayer::new(engine.clone(), target).unwrap();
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
    fn test_replay_dataset_is_independent_of_flush_boundaries() {
        use kvengine::test_engine::{SnapshotTestData, new_test_lock};
        use rlog::CustomRaftLogType::{Commit, OnePc, Prewrite};

        let committed = new_test_lock(b"committed", 20, b"committed value");
        let pending = new_test_lock(b"pending", 40, b"pending value");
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
            empty_entry(6, 4),
        ];
        let mut expected = SnapshotTestData::default();
        expected.put(b"k", 11, b"old value");
        expected.put(b"k", 14, b"new value");
        expected.put(b"committed", 30, b"committed value");
        expected.lock(b"pending", &pending.to_bytes());

        for flush_bytes in [1, u64::MAX] {
            let (engine, mut replayer, shard) = replay_fixture(6);
            init_replay_context(engine.engine.clone());
            let ctx = ReplayContextGuard;
            replayer.flush_bytes = flush_bytes;
            let old_memtable = Arc::downgrade(&shard.get_writable_mem_table().core);
            replayer.replay_entry(&history[0]).unwrap();

            // Pinned flushed data would accumulate throughout a long replay.
            if flush_bytes == 1 {
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
                while old_memtable.strong_count() != 0 && std::time::Instant::now() < deadline {
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
                assert_eq!(old_memtable.strong_count(), 0);
            }
            for entry in &history[1..] {
                replayer.replay_entry(entry).unwrap();
            }
            let exported = replayer.take_flushed_snapshot().unwrap();
            assert_eq!(exported.index, 6);
            let (_, snapshot) = decode_snap_data(&exported.snapshot_data).unwrap();
            drop(replayer);
            let dfs = engine.get_dfs().clone();
            let master_key = engine.get_master_key();
            drop(shard);
            drop(ctx);
            drop(engine);
            expected.verify_snapshots(dfs, master_key, &[snapshot]);
        }
    }
}
