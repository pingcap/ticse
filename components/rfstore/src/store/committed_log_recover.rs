// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{cell::RefCell, sync::Arc};

use bytes::Buf;
use kvengine::{Engine, Shard, ShardMeta};
use kvenginepb::ChangeSet;
use kvproto::metapb;
use protobuf::Message;
use raft_proto::eraftpb;
use slog_global::info;
use tikv_util::{
    time::Instant,
    yatp_pool::{DefaultTicker, FuturePool, YatpPoolBuilder},
};
use trace_event::types::TraceContext;

use super::{
    Applier, ApplyContext, ApplyLogError, RaftApplyState, TERM_KEY, is_change_set_affect_mem_table,
    is_property_change_set,
    metrics::{
        NATIVE_BR_COMMITTED_LOG_REGION_ENTRY_COUNT, NATIVE_BR_COMMITTED_LOG_REGION_KV_BYTES,
        NATIVE_BR_COMMITTED_LOG_REGION_KV_COUNT, NATIVE_BR_COMMITTED_LOG_REGION_RAFT_BYTES,
        NATIVE_BR_COMMITTED_LOG_REGION_REPLAY_DURATION_SECONDS,
    },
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

/// One Region to replay from a committed-log baseline.
pub struct CommittedLogReplayTarget {
    region: metapb::Region,
    shard: Arc<Shard>,
    meta: ShardMeta,
    exported_index: u64,
}

impl CommittedLogReplayTarget {
    /// Creates a replay target whose shard has already loaded its baseline.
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
    /// committed-log baseline.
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
        let baseline_index = target.shard.get_write_sequence();
        if baseline_index > target.exported_index {
            return Err(kvengine::Error::ErrOpen(format!(
                "committed-log Region {} baseline index {} exceeds exported index {}",
                region_id, baseline_index, target.exported_index
            )));
        }
        let baseline_term = target.shard.get_property(TERM_KEY).unwrap().get_u64_le();
        let sequence = CommittedLogReplaySequence::new(baseline_index, target.exported_index);
        let stats = CommittedLogReplayStats::new(
            &target.region,
            store_id,
            baseline_index,
            baseline_term,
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
                final_term: baseline_term,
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

/// Result of applying one data file to one Region.
pub enum CommittedLogReplayTaskResult {
    /// The Region needs entries from later data files.
    Pending {
        /// The Region whose state is returned.
        region_id: u64,
        /// The state to submit with that Region's next batch.
        replay: CommittedLogReplayer,
    },
    /// The Region reached its exported index and was finalized.
    Finished(ShardMeta),
}

/// YATP pool whose workers each own one reusable committed-log apply context.
pub struct CommittedLogReplayPool {
    pool: FuturePool,
}

impl CommittedLogReplayPool {
    /// Creates a bounded replay pool over one shared KVEngine.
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

    /// Applies one Region's entries and returns its state through a task
    /// future.
    pub async fn replay(
        &self,
        mut replay: CommittedLogReplayer,
        entries: Vec<eraftpb::Entry>,
    ) -> kvengine::Result<CommittedLogReplayTaskResult> {
        let region_id = replay.region_id();
        let handle = self
            .pool
            .spawn_handle(async move {
                tikv_util::set_current_region(region_id);
                for entry in entries {
                    replay.replay_entry(&entry)?;
                }
                if replay.is_complete() {
                    return Ok(CommittedLogReplayTaskResult::Finished(replay.finish()?));
                }
                Ok(CommittedLogReplayTaskResult::Pending { region_id, replay })
            })
            .map_err(|err| kvengine::Error::Other(Box::new(err)))?;
        handle
            .await
            .map_err(|err| kvengine::Error::Other(Box::new(err)))?
    }

    /// Verifies and finalizes a Region after the input stream ends.
    pub async fn finish(&self, replay: CommittedLogReplayer) -> kvengine::Result<ShardMeta> {
        let region_id = replay.region_id();
        let handle = self
            .pool
            .spawn_handle(async move {
                tikv_util::set_current_region(region_id);
                replay.finish()
            })
            .map_err(|err| kvengine::Error::Other(Box::new(err)))?;
        handle
            .await
            .map_err(|err| kvengine::Error::Other(Box::new(err)))?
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
            if change_set.property_key == super::export_control::EXPORT_CONTROL_KEY {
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
    fn new(baseline_index: u64, exported_index: u64) -> Self {
        Self {
            next_index: baseline_index.saturating_add(1),
            exported_index,
            complete: baseline_index == exported_index,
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
    // A baseline is published only after initial flush and already contains its
    // physical layout. The corresponding Raft record can still sort after the
    // baseline's data sequence, so treat it like other physical-only changes.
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
        baseline_index: u64,
        baseline_term: u64,
        exported_index: u64,
    ) -> Self {
        let span_id = rand::random::<u64>();
        info!("committed-log region replay started";
            "span_id" => format_args!("r{span_id:016x}"),
            "region" => ?region,
            "store_id" => store_id,
            "baseline_index" => baseline_index,
            "baseline_term" => baseline_term,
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

    fn custom_entry(index: u64, mut builder: rlog::CustomBuilder) -> eraftpb::Entry {
        let mut request = kvproto::raft_cmdpb::RaftCmdRequest::default();
        request.mut_header().mut_region_epoch().set_version(1);
        request.set_custom_request(builder.build());
        let mut entry = empty_entry(index, 3);
        entry.set_data(request.write_to_bytes().unwrap().into());
        entry
    }

    fn write_entry(index: u64) -> eraftpb::Entry {
        let mut builder = rlog::CustomBuilder::new();
        builder.set_type(rlog::CustomRaftLogType::OnePc);
        builder.append_one_pc(b"k", &[b'x'; 256], false, false, index, index + 10);
        custom_entry(index, builder)
    }

    #[test]
    fn test_replayer_consumes_empty_entries_and_skips_duplicate_index() {
        let (_engine, mut replayer, shard, _ctx) = replay_fixture(2);

        replayer.replay_entry(&empty_entry(1, 3)).unwrap();
        replayer.replay_entry(&empty_entry(1, 9)).unwrap();
        replayer.replay_entry(&empty_entry(2, 4)).unwrap();
        assert!(replayer.is_complete());
        replayer.finish().unwrap();
        assert_eq!(shard.get_write_sequence(), 2);
        let mut term = shard.get_property(TERM_KEY).unwrap();
        assert_eq!(term.get_u64_le(), 4);
    }

    #[test]
    fn test_replay_flush_preserves_sequences_and_releases_memtables() {
        let (_engine, mut replayer, shard, _ctx) = replay_fixture(4);
        replayer.flush_bytes = 1;
        let old_memtable = Arc::downgrade(&shard.get_writable_mem_table().core);

        // Flush a complete entry without taking the next source log sequence.
        replayer.replay_entry(&write_entry(1)).unwrap();
        assert_eq!(shard.get_write_sequence(), 1);
        assert_eq!(shard.get_meta_sequence(), 1);
        assert_eq!(shard.get_writable_mem_table_state().0, 0);
        assert_eq!(replayer.region.meta.data_sequence, 1);
        assert!(replayer.region.applier.as_ref().unwrap().snap.is_none());
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while old_memtable.strong_count() != 0 && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert_eq!(old_memtable.strong_count(), 0);

        // A property at the immediately following index must still take effect.
        let mut change_set = kvengine::new_change_set(1, 1);
        change_set.set_property_key(kvengine::DEL_PREFIXES_KEY.to_owned());
        change_set.set_property_value(b"z".to_vec());
        let mut builder = rlog::CustomBuilder::new();
        builder.set_change_set(&change_set);
        replayer.replay_entry(&custom_entry(2, builder)).unwrap();
        assert!(shard.get_property(kvengine::DEL_PREFIXES_KEY).is_some());
        assert_eq!(replayer.region.meta.seq, 2);

        // Flush again, then consume an empty tail while retaining both versions.
        replayer.replay_entry(&write_entry(3)).unwrap();
        replayer.replay_entry(&empty_entry(4, 5)).unwrap();
        let meta = replayer.finish().unwrap();
        assert_eq!(meta.seq, 2);
        assert_eq!(meta.data_sequence, 3);
        assert_eq!(
            meta.to_change_set().get_snapshot().get_l0_creates().len(),
            2
        );
        assert_eq!(shard.get_write_sequence(), 4);
        assert_eq!(shard.get_meta_sequence(), 1);
        assert_eq!(shard.get_property(TERM_KEY).unwrap().get_u64_le(), 5);
        let snap = shard.try_new_snap_access().unwrap();
        for ts in [11, 13] {
            assert_eq!(
                snap.get(kvengine::WRITE_CF, b"k", ts).get_value(),
                &[b'x'; 256]
            );
        }
    }

    #[test]
    fn test_replay_commits_lock_after_flush() {
        let (_engine, mut replayer, shard, _ctx) = replay_fixture(2);
        replayer.flush_bytes = 1;
        let lock = txn_types::Lock::new(
            txn_types::LockType::Put,
            b"k".to_vec(),
            5.into(),
            3000,
            Some(b"value".to_vec()),
            txn_types::TimeStamp::zero(),
            1,
            txn_types::TimeStamp::zero(),
        );
        let mut builder = rlog::CustomBuilder::new();
        builder.set_type(rlog::CustomRaftLogType::Prewrite);
        builder.append_lock(b"k", &lock.to_bytes());
        replayer.replay_entry(&custom_entry(1, builder)).unwrap();
        assert_eq!(shard.get_writable_mem_table_state().0, 0);
        assert!(
            replayer
                .region
                .applier
                .as_ref()
                .unwrap()
                .lock_cache
                .is_empty()
        );

        // Commit must reload the flushed lock after the cached snapshot is released.
        let mut builder = rlog::CustomBuilder::new();
        builder.set_type(rlog::CustomRaftLogType::Commit);
        builder.append_commit(b"k", 10);
        replayer.replay_entry(&custom_entry(2, builder)).unwrap();
        let meta = replayer.finish().unwrap();
        assert_eq!(meta.data_sequence, 2);
        let snap = shard.try_new_snap_access().unwrap();
        assert_eq!(snap.get(kvengine::WRITE_CF, b"k", 10).get_value(), b"value");
        assert!(snap.get(kvengine::LOCK_CF, b"k", 0).is_value_empty());
    }

    #[test]
    fn test_replay_flushes_below_threshold_tail() {
        let (_engine, mut replayer, shard, _ctx) = replay_fixture(2);
        replayer.replay_entry(&write_entry(1)).unwrap();
        assert!(shard.get_writable_mem_table_state().0 > 0);
        assert_eq!(replayer.region.meta.data_sequence, 0);
        replayer.replay_entry(&empty_entry(2, 4)).unwrap();
        assert_eq!(shard.get_writable_mem_table_state().0, 0);
        let meta = replayer.finish().unwrap();
        assert_eq!(meta.data_sequence, 2);
        assert_eq!(meta.seq, 1);
    }

    #[test]
    fn test_replay_sequence_skips_duplicate_indexes() {
        let mut sequence = CommittedLogReplaySequence::new(5, 7);
        assert!(!sequence.should_apply(1, 5).unwrap());
        assert!(sequence.should_apply(1, 6).unwrap());
        sequence.advance();
        assert!(!sequence.should_apply(1, 6).unwrap());
        assert!(sequence.should_apply(1, 7).unwrap());
        sequence.advance();
        sequence.ensure_complete(1).unwrap();
    }

    #[test]
    fn test_replay_sequence_rejects_index_hole() {
        let sequence = CommittedLogReplaySequence::new(5, 8);
        let error = sequence.should_apply(1, 7).unwrap_err();
        assert!(error.to_string().contains("expected 6, got 7"));
    }

    #[test]
    fn test_replay_sequence_rejects_missing_tail() {
        let sequence = CommittedLogReplaySequence::new(5, 8);
        assert!(!sequence.should_apply(1, 9).unwrap());
        let error = sequence.ensure_complete(1).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("expected index 6, exported index 8")
        );
    }

    #[test]
    fn test_logical_replay_classifies_engine_meta_changes() {
        let mut property = ChangeSet::new();
        property.set_property_key("property".to_owned());
        assert!(should_replay_logical_change_set(&property).unwrap());

        let mut initial_flush = ChangeSet::new();
        initial_flush.mut_initial_flush();
        assert!(!should_replay_logical_change_set(&initial_flush).unwrap());

        let mut snapshot = ChangeSet::new();
        snapshot.mut_snapshot();
        should_replay_logical_change_set(&snapshot).unwrap_err();
    }
}
