// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{cell::RefCell, future::Future, sync::Arc};

use bytes::Buf;
use kvengine::{Engine, FilePrepareType, PrepareOpts, Shard, ShardMeta};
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
    Applier as RfApplier, ApplyContext, ApplyLogError, RaftApplyState, TERM_KEY,
    is_change_set_affect_mem_table, is_property_change_set,
    metrics::{
        NATIVE_BR_RAFT_GROUP_BACKUP_REGION_ENTRY_COUNT,
        NATIVE_BR_RAFT_GROUP_BACKUP_REGION_KV_BYTES, NATIVE_BR_RAFT_GROUP_BACKUP_REGION_KV_COUNT,
        NATIVE_BR_RAFT_GROUP_BACKUP_REGION_RAFT_BYTES,
        NATIVE_BR_RAFT_GROUP_BACKUP_REGION_REPLAY_DURATION_SECONDS,
    },
    peer::get_preprocess_cmd,
    peer_storage::encode_snap_data,
    raft_group_backup::exporting,
    recovery_log::{prepare_txn_file_ref, recover_change_set},
    rlog,
};

thread_local! {
    static REPLAY_CONTEXT: RefCell<Option<ApplyContext>> = const { RefCell::new(None) };
}

/// Applies finite batches of committed Raft entries to an initialized KVEngine.
///
/// Duplicate indexes are skipped, while an index greater than the next
/// expected index fails as a hole. Every selected index is consumed even when
/// it has no logical KV mutation.
pub struct Replayer {
    region: Applier,
    source_region: metapb::Region,
    tail: Vec<eraftpb::Entry>,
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
                meta,
                region: Some(region),
                store_id,
                applier: None,
                sequence,
                final_term: initial_snapshot_term,
                stats,
            },
            source_region,
            tail: Vec::new(),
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
        for entry in entries {
            if !self
                .region
                .sequence
                .should_apply(self.region_id(), entry.index)?
            {
                continue;
            }
            self.region.preprocess_entry(&entry)?;
            self.region.stats.as_mut().unwrap().record_entry(&entry);
            self.region.final_term = entry.term;
            self.region.sequence.advance();
            self.tail.push(entry);
        }
        // REVIEW CAREFULLY: source hard-limit switches have no Raft entry of
        // their own, and their flush records can arrive in later batches after
        // additional writes. As in recovery, load persisted metadata first and
        // replay only entries above data_sequence. Switching at the flush record
        // would discard writes between the source switch and that record.
        let data_sequence = self.region.meta.data_sequence;
        self.tail.retain(|entry| entry.index > data_sequence);
        if !self.region.sequence.is_complete() {
            return Ok(());
        }
        with_replay_context(|ctx| {
            self.region.load_snapshot(ctx)?;
            for entry in std::mem::take(&mut self.tail) {
                self.region.replay_entry(ctx, &entry)?;
            }
            self.region.finalize(ctx)
        })
    }

    /// Returns the consumed Raft position, including entries without KV writes.
    pub fn consumed_index(&self) -> u64 {
        self.region.sequence.consumed_index
    }

    /// Captures the current file layout and properties. The snapshot index is
    /// the persisted data sequence; tail memtables still belong to the engine.
    pub fn snapshot(&self) -> InitialSnapshot {
        InitialSnapshot {
            index: self.region.meta.data_sequence,
            snapshot_data: encode_snap_data(&self.source_region, &self.region.meta.to_change_set())
                .to_vec(),
            ..Default::default()
        }
    }
}

fn with_replay_context<T>(f: impl FnOnce(&mut ApplyContext) -> T) -> T {
    REPLAY_CONTEXT.with_borrow_mut(|ctx| {
        f(ctx
            .as_mut()
            .expect("raft-group backup replay task must run on its replay pool"))
    })
}

fn init_replay_context(engine: Engine) {
    REPLAY_CONTEXT.with_borrow_mut(|ctx| {
        assert!(
            ctx.is_none(),
            "raft-group backup replay context already initialized"
        );
        *ctx = Some(ApplyContext::new(engine, None, None, None));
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
    pub fn new(engine: Engine, concurrency: usize) -> Self {
        let concurrency = concurrency.max(1);
        let pool = YatpPoolBuilder::new(DefaultTicker)
            .name_prefix("raft-group-backup-replay")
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

impl Drop for Pool {
    fn drop(&mut self) {
        self.pool.shutdown();
    }
}

/// Owns one Region's metadata while applying source entries in order.
struct Applier {
    shard: Arc<Shard>,
    meta: ShardMeta,
    region: Option<metapb::Region>,
    store_id: u64,
    applier: Option<RfApplier>,
    sequence: Progress,
    final_term: u64,
    stats: Option<ReplayStats>,
}

impl Applier {
    fn preprocess_entry(&mut self, entry: &eraftpb::Entry) -> kvengine::Result<()> {
        let Some(request) = get_preprocess_cmd(entry) else {
            return Ok(());
        };
        if request.get_header().get_region_epoch().version != self.shard.ver
            || request.has_admin_request()
        {
            return Ok(());
        }
        let Some(custom) = rlog::get_custom_log(&request) else {
            return Ok(());
        };
        if custom.get_type() != rlog::CustomRaftLogType::EngineMeta {
            return Ok(());
        }
        let mut change_set = custom.get_change_set().unwrap();
        if !should_replay_change_set(&change_set)? {
            return Ok(());
        }
        change_set.sequence = entry.index;
        if change_set.shard_ver != self.meta.ver
            || self.meta.is_duplicated_change_set(&mut change_set)
        {
            return Ok(());
        }
        exporting::prepare_export_control(&mut change_set, &self.meta, entry.index);
        self.meta.apply_change_set(&change_set);
        Ok(())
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
        self.shard = ctx.engine.get_shard_with_ver(self.meta.id, self.meta.ver)?;
        let apply_state = RaftApplyState::new(
            self.shard.get_write_sequence(),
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

    fn replay_entry(
        &mut self,
        ctx: &mut ApplyContext,
        entry: &eraftpb::Entry,
    ) -> kvengine::Result<()> {
        let applier = self.applier.as_mut().unwrap();
        ctx.exec_log_index = entry.get_index();
        ctx.exec_log_term = entry.get_term();
        applier.apply_state.applied_index = ctx.exec_log_index;
        applier.apply_state.applied_index_term = ctx.exec_log_term;
        if entry.data.is_empty() || entry.entry_type != eraftpb::EntryType::EntryNormal {
            return Ok(());
        }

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
        if custom.get_type() == rlog::CustomRaftLogType::TriggerTrimOverBound {
            return Ok(());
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
            if !should_replay_change_set(&change_set)? {
                return Ok(());
            }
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
        if change_set
            .as_ref()
            .is_none_or(is_change_set_affect_mem_table)
        {
            applier
                .exec_custom_log_may_pause(ctx, TraceContext::default(), &custom, change_set)
                .map_err(map_apply_error)?;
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

    fn advance(&mut self) {
        self.consumed_index += 1;
    }

    fn is_complete(&self) -> bool {
        self.consumed_index >= self.exported_index
    }
}

fn map_apply_error(error: ApplyLogError) -> kvengine::Error {
    match error {
        ApplyLogError::EncryptionPause(pause) => {
            kvengine::Error::EncryptionKeyUnavailable(format!("{:?}", pause))
        }
        ApplyLogError::Error(error) => kvengine::Error::ErrOpen(error.to_string()),
    }
}

fn should_replay_change_set(change_set: &ChangeSet) -> kvengine::Result<bool> {
    if is_property_change_set(change_set) || change_set.has_ingest_files() || change_set.has_flush()
    {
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
            "raft-group backup replay contains a topology change set: {:?}",
            change_set
        )));
    }
    Ok(false)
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
    fn test_replay_preserves_unflushed_tail_and_final_term() {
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

        let (engine, mut replayer, shard) = replay_fixture(6);
        init_replay_context(engine.engine.clone());
        let _ctx = ReplayContextGuard;
        replayer.replay_entries(history.into()).unwrap();
        assert_eq!(replayer.consumed_index(), 6);
        let snapshot = replayer.snapshot();
        assert_eq!(snapshot.index, 0);
        let (_, metadata) = decode_snap_data(&snapshot.snapshot_data).unwrap();
        let meta = ShardMeta::new(engine.get_engine_id(), &metadata);
        assert_eq!(meta.get_property(TERM_KEY).unwrap().get_u64_le(), 4);
        assert!(metadata.get_snapshot().get_l0_creates().is_empty());
        expected.verify(&engine, &[shard.id]);
    }
}
