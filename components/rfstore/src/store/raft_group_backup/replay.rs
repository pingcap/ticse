// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{cell::RefCell, sync::Arc};

use bytes::Buf;
use futures::{Stream, TryStreamExt, future::try_join_all};
use kvengine::{Engine, Shard, ShardMeta};
use kvenginepb::ChangeSet;
use kvproto::metapb;
use protobuf::Message;
use raft_proto::eraftpb;
use slog_global::info;
use tikv_util::{
    defer,
    time::Instant,
    yatp_pool::{DefaultTicker, YatpPoolBuilder},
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

/// Streams committed Raft entries directly into an initialized KVEngine.
///
/// Duplicate indexes are skipped, while an index greater than the next
/// expected index fails as a hole. Every selected index is consumed even when
/// it has no logical KV mutation.
pub struct CommittedLogReplayer {
    region: CommittedLogReplayApplier,
    flush_bytes: u64,
}

impl CommittedLogReplayer {
    /// Creates a direct replayer for a shard that has already loaded its
    /// committed-log initial_snapshot.
    pub fn new(engine: Engine, target: CommittedLogReplayTarget) -> kvengine::Result<Self> {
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
        })
    }

    /// Returns whether the Region reached its exported index.
    pub fn is_complete(&self) -> bool {
        self.region.sequence.is_complete()
    }

    fn region_id(&self) -> u64 {
        self.region.shard.id
    }

    async fn run(
        mut self,
        batches: impl Stream<Item = kvengine::Result<Vec<eraftpb::Entry>>>,
    ) -> kvengine::Result<ShardMeta> {
        futures::pin_mut!(batches);
        while let Some(entries) = batches.try_next().await? {
            tikv_util::set_current_region(self.region_id());
            for entry in entries {
                self.replay_entry(&entry)?;
            }
            yatp::task::future::reschedule().await;
        }
        tikv_util::set_current_region(self.region_id());
        self.finish()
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
            }
            Ok(())
        })
    }

    fn finish(mut self) -> kvengine::Result<ShardMeta> {
        with_replay_context(|ctx| {
            self.region.sequence.ensure_complete(self.region.shard.id)?;
            self.region.finalize(ctx)?;
            Ok(self.region.meta)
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

/// Replays each Region's ordered stream in one YATP task. Workers reuse their
/// apply contexts; EOF verifies each target index before returning metadata.
/// Input streams are polled on the worker, allowing deferred decoding there.
/// Dropping this future shuts down the pool and cancels pending tasks.
pub async fn replay_committed_logs<S>(
    engine: Engine,
    concurrency: usize,
    regions: impl IntoIterator<Item = (CommittedLogReplayer, S)>,
) -> kvengine::Result<Vec<ShardMeta>>
where
    S: Stream<Item = kvengine::Result<Vec<eraftpb::Entry>>> + Send + 'static,
{
    let concurrency = concurrency.max(1);
    let pool = YatpPoolBuilder::new(DefaultTicker)
        .name_prefix("committed-log-replay")
        .stack_size(10 << 20)
        .thread_count(1, concurrency, concurrency)
        .after_start(move || init_replay_context(engine.clone()))
        .before_stop(destroy_replay_context)
        .build_future_pool();
    defer!(pool.shutdown());
    try_join_all(regions.into_iter().map(|(replay, batches)| async {
        let handle = pool
            .spawn_handle(replay.run(batches))
            .map_err(|err| kvengine::Error::Other(Box::new(err)))?;
        handle
            .await
            .map_err(|err| kvengine::Error::Other(Box::new(err)))?
    }))
    .await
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
            let apply_state = RaftApplyState::new(self.sequence.next_index - 1, self.final_term);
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
            "index" => if self.sequence.is_complete() {
                self.sequence.exported_index
            } else {
                self.sequence.next_index - 1
            },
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
        let index = if self.sequence.is_complete() {
            self.sequence.exported_index
        } else {
            self.sequence.next_index - 1
        };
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
    next_index: u64,
    exported_index: u64,
    complete: bool,
}

impl CommittedLogReplaySequence {
    fn new(initial_snapshot_index: u64, exported_index: u64) -> Self {
        Self {
            next_index: initial_snapshot_index.saturating_add(1),
            exported_index,
            complete: initial_snapshot_index >= exported_index,
        }
    }

    fn should_apply(&self, region_id: u64, index: u64) -> kvengine::Result<bool> {
        if self.complete || index > self.exported_index || index < self.next_index {
            return Ok(false);
        }
        if index > self.next_index {
            return Err(kvengine::Error::ErrOpen(format!(
                "committed-log Region {} has an index hole: expected {}, got {}",
                region_id, self.next_index, index
            )));
        }
        Ok(true)
    }

    fn advance(&mut self) {
        if self.next_index == self.exported_index {
            self.complete = true;
            return;
        }
        self.next_index += 1;
    }

    fn is_complete(&self) -> bool {
        self.complete
    }

    fn ensure_complete(&self, region_id: u64) -> kvengine::Result<()> {
        if self.is_complete() {
            return Ok(());
        }
        Err(kvengine::Error::ErrOpen(format!(
            "committed-log Region {} is incomplete: expected index {}, exported index {}",
            region_id, self.next_index, self.exported_index
        )))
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
    ) -> (
        test_engine::TestEngine,
        CommittedLogReplayer,
        Arc<Shard>,
        ReplayContextGuard,
    ) {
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
        init_replay_context(engine);
        (test_engine, replayer, shard, ReplayContextGuard)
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

        for flush_bytes in [1, u64::MAX] {
            let (engine, mut replayer, shard, _ctx) = replay_fixture(6);
            replayer.flush_bytes = flush_bytes;
            let old_memtable = Arc::downgrade(&shard.get_writable_mem_table().core);
            let mut expected = SnapshotTestData::default();
            expected.put(b"k", 11, b"old value");
            expected.put(b"k", 14, b"new value");
            expected.put(b"committed", 30, b"committed value");
            replayer
                .replay_entry(&custom_entry(1, OnePc, |log| {
                    log.append_one_pc(b"k", b"old value", false, false, 1, 11);
                }))
                .unwrap();

            // Retaining the old memtable here would accumulate flushed data for
            // the entire replay, even when final data reads remain correct.
            if flush_bytes == 1 {
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
                while old_memtable.strong_count() != 0 && std::time::Instant::now() < deadline {
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
                assert_eq!(old_memtable.strong_count(), 0);
            }

            let lock = new_test_lock(b"committed", 20, b"committed value");
            replayer
                .replay_entry(&custom_entry(2, Prewrite, |log| {
                    log.append_lock(b"committed", &lock.to_bytes());
                }))
                .unwrap();
            replayer
                .replay_entry(&custom_entry(3, Commit, |log| {
                    log.append_commit(b"committed", 30);
                }))
                .unwrap();
            replayer
                .replay_entry(&custom_entry(4, OnePc, |log| {
                    log.append_one_pc(b"k", b"new value", false, false, 4, 14);
                }))
                .unwrap();
            let pending = new_test_lock(b"pending", 40, b"pending value");
            expected.lock(b"pending", &pending.to_bytes());
            replayer
                .replay_entry(&custom_entry(5, Prewrite, |log| {
                    log.append_lock(b"pending", &pending.to_bytes());
                }))
                .unwrap();
            replayer.replay_entry(&empty_entry(6, 4)).unwrap();
            let snapshot = replayer.finish().unwrap().to_change_set();
            let dfs = engine.get_dfs().clone();
            let master_key = engine.get_master_key();
            drop(shard);
            drop(_ctx);
            drop(engine);
            expected.verify_snapshots(dfs, master_key, &[snapshot]);
        }
    }
}
