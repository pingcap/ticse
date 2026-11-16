// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cell::RefCell,
    collections::{HashMap, HashSet, VecDeque},
    convert::TryFrom,
    future::Future,
    sync::Arc,
};

use bytes::Buf;
use futures::{StreamExt, TryStreamExt, stream};
use kvengine::{
    Engine, FilePrepareType, LoadTableFilterFn, PrepareOpts, Shard, ShardMeta,
    dfs::{FileType, Options as DfsOptions},
    table::{
        BoundedDataSet, ChecksumType, SnapVersion, add_property,
        sstable::{
            FOOTER_SIZE, Footer, L0Table, MAGIC_NUMBER_SPLIT_L0, PROP_KEY_SNAP_VERSION,
            parse_prop_data,
        },
    },
    util::new_l0_create_pb,
};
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
    PreprocessRef, PreprocessScene, PreprocessWrites, RaftApplyState, TERM_KEY,
    metrics::{
        NATIVE_BR_RAFT_LOG_BACKUP_REGION_ENTRY_COUNT, NATIVE_BR_RAFT_LOG_BACKUP_REGION_RAFT_BYTES,
        NATIVE_BR_RAFT_LOG_BACKUP_REGION_REPLAY_DURATION_SECONDS,
        NATIVE_BR_RAFT_LOG_BACKUP_REGION_WRITTEN_BYTES,
        NATIVE_BR_RAFT_LOG_BACKUP_REGION_WRITTEN_KEYS,
    },
    peer::{get_preprocess_cmd, needs_preprocess},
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

/// Buffers ordered committed Raft entries.
#[derive(Default)]
struct RaftLogBuffer {
    entries: VecDeque<eraftpb::Entry>,
}

impl RaftLogBuffer {
    fn push(&mut self, entry: eraftpb::Entry) {
        debug_assert!(
            self.entries
                .back()
                .is_none_or(|last| last.index < entry.index)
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
    /// raft-log backup initial_snapshot.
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
                "raft-log backup replay target does not match shard {}:{}",
                region_id, shard.ver
            )));
        }
        let initial_snapshot_index = shard.get_write_sequence();
        let initial_snapshot_term = shard.get_property(TERM_KEY).unwrap().get_u64_le();
        let sequence = Progress::new(initial_snapshot_index, exported_index);
        let mut stats = ReplayStats::new(
            &region,
            store_id,
            initial_snapshot_index,
            initial_snapshot_term,
            exported_index,
        );
        if sequence.is_complete() {
            stats.observe(0, 0);
        }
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
                pending_ingest: None,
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

    /// Preprocesses a classified block. Its directory certifies the complete
    /// publication range, while only metadata-bearing entries are materialized.
    /// Ingest rewrites run on the DFS runtime; awaiting them releases the
    /// replay worker while preserving this Region's entry order.
    pub async fn preprocess_block(
        &mut self,
        entries: Vec<eraftpb::Entry>,
        first_index: u64,
        last_index: u64,
    ) -> kvengine::Result<()> {
        if self.region.sequence.is_complete() || last_index <= self.consumed_index() {
            return Ok(());
        }
        let next = self.consumed_index() + 1;
        if first_index > next || first_index > last_index {
            return Err(kvengine::Error::ErrOpen(format!(
                "raft-log backup Region {} has an index hole: expected {}, block {}..={}",
                self.region_id(),
                next,
                first_index,
                last_index,
            )));
        }
        let mut previous = None;
        for mut entry in entries {
            // Corrupt classified blocks must not silently advance coverage.
            if entry.index < first_index
                || entry.index > last_index
                || previous.is_some_and(|index| entry.index <= index)
                || !needs_preprocess(&entry)
            {
                return Err(kvengine::Error::ErrOpen(
                    "invalid preprocessing block".into(),
                ));
            }
            previous = Some(entry.index);
            if entry.index <= self.consumed_index()
                || entry.index > self.region.sequence.exported_index
            {
                continue;
            }
            self.region.stats.record_entry(&entry);
            tikv_util::set_current_region(self.region_id());
            with_replay_context(|ctx| self.region.preprocess_entry(ctx, &mut entry))?;
            self.region.prepare_ingest().await?;
            self.tail.push(entry);
        }
        let end = last_index.min(self.region.sequence.exported_index);
        self.region.sequence.consumed_index = end;
        self.tail.discard_through(self.region.meta.data_sequence);
        Ok(())
    }

    /// Loads the preprocessed SST layout and exposes the first required tail
    /// index. Call only after all preprocessing publications have completed.
    pub fn begin_tail(&mut self) -> kvengine::Result<()> {
        if !self.region.sequence.is_complete() {
            return Err(kvengine::Error::ErrOpen(format!(
                "incomplete preprocessing for Region {} at {}",
                self.region_id(),
                self.consumed_index(),
            )));
        }
        if self.region.stats.completed {
            return Ok(());
        }
        with_replay_context(|ctx| {
            // Flush records can follow a source memtable switch and later writes.
            // Replay starts above the final persisted layout, not at the flush record.
            self.region.sequence.consumed_index = self.region.meta.data_sequence;
            self.region.load_snapshot(&ctx.apply)?;
            if self.region.sequence.is_complete() {
                self.region.final_term = self
                    .region
                    .shard
                    .get_property(TERM_KEY)
                    .unwrap()
                    .get_u64_le();
                self.region.finalize(&mut ctx.apply)?;
            }
            Ok(())
        })
    }

    /// Merges ordinary entries with the retained, sanitized preprocessing tail.
    /// Each resulting Raft index is checked before normal apply.
    pub fn replay_tail_block(&mut self, entries: Vec<eraftpb::Entry>) -> kvengine::Result<()> {
        if self.region.sequence.is_complete() {
            return Ok(());
        }
        tikv_util::set_current_region(self.region_id());
        with_replay_context(|ctx| {
            let mut merged = VecDeque::with_capacity(entries.len());
            for entry in entries {
                if entry.index > self.consumed_index()
                    && entry.index <= self.region.sequence.exported_index
                {
                    self.region.stats.record_entry(&entry);
                }
                while self
                    .tail
                    .entries
                    .front()
                    .is_some_and(|pending| pending.index <= entry.index)
                {
                    merged.push_back(self.tail.entries.pop_front().unwrap());
                }
                merged.push_back(entry);
            }
            self.apply_tail_batch(ctx, merged)
        })
    }

    /// Applies any remaining preprocessing entries and verifies final coverage.
    pub fn finish_tail(&mut self) -> kvengine::Result<()> {
        if self.region.sequence.is_complete() {
            return Ok(());
        }
        with_replay_context(|ctx| {
            let tail = self.tail.take();
            self.apply_tail_batch(ctx, tail)?;
            if !self.region.sequence.is_complete() {
                return Err(kvengine::Error::ErrOpen(format!(
                    "incomplete tail for Region {} at {}",
                    self.region_id(),
                    self.consumed_index(),
                )));
            }
            Ok(())
        })
    }

    fn apply_tail_batch(
        &mut self,
        ctx: &mut ReplayContext,
        mut entries: VecDeque<eraftpb::Entry>,
    ) -> kvengine::Result<()> {
        // Replicas may publish overlapping committed ranges. Drop only their
        // duplicate prefix and the suffix beyond the selected backup target.
        let start = entries.partition_point(|entry| entry.index <= self.consumed_index());
        entries.drain(..start);
        let end =
            entries.partition_point(|entry| entry.index <= self.region.sequence.exported_index);
        entries.truncate(end);
        for entry in &entries {
            // Corrupt class payloads can repeat an index across the two classes.
            if !self
                .region
                .sequence
                .should_apply(self.region_id(), entry.index)?
            {
                return Err(kvengine::Error::ErrOpen("duplicate tail entry".into()));
            }
            self.region.sequence.consumed_index = entry.index;
            self.region.final_term = entry.term;
        }
        self.region.replay_tail(&mut ctx.apply, entries)?;
        if self.region.sequence.is_complete() {
            self.region.finalize(&mut ctx.apply)?;
        }
        Ok(())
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

// Replay owns the CF selection policy. The engine only receives the resulting
// synchronous predicate, after every required footer read has succeeded.
fn lock_table_filter(engine: &Engine, meta: &ShardMeta) -> kvengine::Result<LoadTableFilterFn> {
    let known: HashMap<_, _> = engine
        .get_shard(meta.id)
        .into_iter()
        .flat_map(|shard| shard.loaded_l0_tables())
        .map(|table| (table.id(), table.get_cf(kvengine::LOCK_CF).is_some()))
        .collect();
    let files = meta
        .all_files()
        .iter()
        .filter(|(_, file)| file.file_type == FileType::Sst && file.level == 0);
    let lock_files: HashSet<_> = engine.fs.get_runtime().block_on(
        stream::iter(files)
            .map(|(&id, file)| {
                let known = &known;
                async move {
                    if let Some(&has_locks) = known.get(&id) {
                        return Ok::<_, kvengine::Error>(has_locks.then_some(id));
                    }
                    let size = file.l0_size as u64;
                    // A malformed archive size must fail before subtracting the footer.
                    let start = size
                        .checked_sub(L0Table::cf_footer_size() as u64)
                        .ok_or(kvengine::table::Error::InvalidFileSize)?;
                    let suffix =
                        match engine.read_local_file(id, FileType::Sst, start, Some(size), false) {
                            Ok(suffix) => suffix,
                            Err(_) => {
                                engine
                                    .fs
                                    .read_file(
                                        id,
                                        DfsOptions::default()
                                            .with_type(FileType::Sst)
                                            .with_shard(meta.id, meta.ver)
                                            .with_start_off(start)
                                            .with_end_off(size),
                                    )
                                    .await?
                            }
                        };
                    Ok(L0Table::has_lock_cf_from_footer(size, &suffix)?.then_some(id))
                }
            })
            // Bound probes per Region; the replay pool bounds active Regions.
            .buffer_unordered(engine.opts.dfs_load_concurrency_per_request.max(1))
            .try_filter_map(|id| futures::future::ready(Ok(id)))
            .try_collect(),
    )?;
    Ok(Arc::new(move |_, file_id, table| {
        if table.file_type == FileType::Sst && table.level == 0 {
            lock_files.contains(&file_id)
        } else {
            table.has_locks()
        }
    }))
}

fn with_replay_context<T>(f: impl FnOnce(&mut ReplayContext) -> T) -> T {
    REPLAY_CONTEXT.with_borrow_mut(|ctx| {
        f(ctx
            .as_mut()
            .expect("raft-log backup replay task must run on its replay pool"))
    })
}

fn init_replay_context(engine: Engine, raft: rfengine::RfEngine) {
    REPLAY_CONTEXT.with_borrow_mut(|ctx| {
        assert!(
            ctx.is_none(),
            "raft-log backup replay context already initialized"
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
            "raft-log backup replay context is not initialized"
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
            .name_prefix("raft-log-backup-replay")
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

// Rewrite only the metadata tail. Keeping every data/index byte and its offset
// also preserves encrypted blocks' origin_fid and IV inputs under the new ID.
async fn rewrite_ingest_as_l0(
    engine: Engine,
    table: kvenginepb::TableCreate,
    snap_version: SnapVersion,
    opts: DfsOptions,
) -> kvengine::Result<kvenginepb::L0Create> {
    let runtime = engine.fs.get_runtime().handle().clone();
    // Own the rewrite task so cancellation aborts it instead of detaching I/O.
    let mut rewrite = tokio::task::JoinSet::new();
    rewrite.spawn_on(
        tikv_util::init_task_local(async move {
            tikv_util::set_current_region(opts.shard_id);
            let original = engine.fs.read_file(table.id, opts).await?;
            let version = snap_version.into_inner().to_le_bytes();
            let mut data = Vec::with_capacity(
                original.len() + 2 + PROP_KEY_SNAP_VERSION.len() + 4 + version.len(),
            );
            data.extend_from_slice(&original);
            drop(original);
            let footer_start = data.len() - FOOTER_SIZE;
            let mut footer = Footer::default();
            footer.unmarshal(&data[footer_start..]);
            let properties_start = footer.properties_offset as usize;
            let mut properties = &data[properties_start + 4..footer_start];
            let mut version_offset = None;
            while !properties.is_empty() {
                let (key, value, remaining) = parse_prop_data(properties)?;
                if key == PROP_KEY_SNAP_VERSION {
                    version_offset = Some(footer_start - remaining.len() - value.len());
                    break;
                }
                properties = remaining;
            }
            data.truncate(footer_start);
            if let Some(offset) = version_offset {
                data[offset..offset + version.len()].copy_from_slice(&version);
            } else {
                add_property(&mut data, PROP_KEY_SNAP_VERSION, &version);
            }
            let checksum = ChecksumType::try_from(footer.checksum_type)?
                .checksum(&data[properties_start + 4..]);
            data[properties_start..properties_start + 4].copy_from_slice(&checksum.to_le_bytes());
            footer.magic = MAGIC_NUMBER_SPLIT_L0;
            footer.marshal(&mut data);

            let id = engine.alloc_file_id().await?;
            let l0 = new_l0_create_pb(id, table.smallest, table.biggest, data.len() as u32);
            engine.fs.create(id, data.into(), opts).await?;
            Ok::<_, kvengine::Error>(l0)
        }),
        &runtime,
    );
    rewrite
        .join_next()
        .await
        .unwrap()
        .map_err(|err| kvengine::Error::Other(Box::new(err)))?
}

/// Owns one Region's metadata while applying source entries in order.
struct Applier {
    shard: Arc<Shard>,
    logical_meta: Option<ShardMeta>,
    meta: ShardMeta,
    region: Option<metapb::Region>,
    store_id: u64,
    applier: Option<RfApplier>,
    // Source-accepted ingest awaiting rewrite for the retained target layout.
    pending_ingest: Option<kvenginepb::ChangeSet>,
    sequence: Progress,
    final_term: u64,
    stats: ReplayStats,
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
        let mut raft_writes = rfengine::WriteBatch::new();
        let mut remove_dependents = Vec::new();
        let mut preprocess_ctx = PreprocessContext {
            store_id: self.store_id,
            raft: &ctx.raft,
            writes: PreprocessWrites::offline(&mut raft_writes, &mut remove_dependents),
            apply_msgs: &mut ApplyMsgs::default(),
            cfg: &ctx.cfg,
            destroying: &mut Default::default(),
            scene: PreprocessScene::RaftGroupReplay {
                target_meta: &mut self.meta,
                ingest: &mut self.pending_ingest,
            },
        };
        preprocess
            .preprocess_raft_group_entry(&mut preprocess_ctx, entry)
            .map_err(|err| kvengine::Error::ErrOpen(err.to_string()))
    }

    async fn prepare_ingest(&mut self) -> kvengine::Result<()> {
        let Some(mut cs) = self.pending_ingest.take() else {
            return Ok(());
        };
        let opts = DfsOptions::default().with_shard(self.meta.id, self.meta.ver);
        // TODO: This minimal fallback does not repair source memtable/ingest
        // version-order violations (e.g. memtable k@20 shadows ingested k@30).
        // A delayed flush can also carry k@40 with a snap_version below this
        // k@30 ingest's index; promoting ingest to L0 then changes precedence.
        // That delayed-flush ordering case is intentionally deferred.
        let snap_version = SnapVersion::new(self.meta.base_version, cs.sequence);
        let files = cs.mut_ingest_files();
        for table in files.take_table_creates().into_iter() {
            // Source and target may have different LSM layouts. SSTs that do
            // not fit the target layout are rewritten as L0. This is uncommon:
            // most ingests land in L3, with no existing SST data in their range.
            if self.meta.all_files().contains_key(&table.id)
                || table.level <= self.meta.get_ingest_level(table.data_bound())
            {
                files.mut_table_creates().push(table);
                continue;
            }
            let engine = with_replay_context(|ctx| ctx.apply.engine.clone());
            files
                .mut_l0_creates()
                .push(rewrite_ingest_as_l0(engine, table, snap_version, opts).await?);
        }
        tikv_util::set_current_region(self.shard.id);
        self.meta.apply_change_set(&cs);
        Ok(())
    }

    fn load_snapshot(&mut self, ctx: &ApplyContext) -> kvengine::Result<()> {
        let change_set = self.meta.to_change_set();
        let table_filter: LoadTableFilterFn = if ctx.engine.opts.for_restore {
            lock_table_filter(&ctx.engine, &self.meta)?
        } else {
            Arc::new(|_, _, table| table.has_locks())
        };
        let snapshot = ctx.engine.prepare_change_set(
            change_set,
            PrepareOpts {
                prepare_type: FilePrepareType::from_shard_meta(&self.meta),
                table_filter: Some(table_filter),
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
                "raft-log backup replay paused at index {index}"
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
                "raft-log backup Region {} has an index hole: expected {}, got {}",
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
        info!("raft-log backup region replay started";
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

    fn observe(&mut self, written_bytes: u64, written_keys: u64) {
        NATIVE_BR_RAFT_LOG_BACKUP_REGION_REPLAY_DURATION_SECONDS
            .observe(self.start.saturating_elapsed_secs());
        NATIVE_BR_RAFT_LOG_BACKUP_REGION_ENTRY_COUNT.observe(self.entry_count as f64);
        NATIVE_BR_RAFT_LOG_BACKUP_REGION_WRITTEN_BYTES.observe(written_bytes as f64);
        NATIVE_BR_RAFT_LOG_BACKUP_REGION_WRITTEN_KEYS.observe(written_keys as f64);
        NATIVE_BR_RAFT_LOG_BACKUP_REGION_RAFT_BYTES.observe(self.raft_bytes as f64);
        self.completed = true;
        info!("raft-log backup region replay finished";
            "span_id" => format_args!("r{:016x}", self.span_id),
            "duration_seconds" => self.start.saturating_elapsed_secs(),
            "entry_count" => self.entry_count,
            "raft_bytes" => self.raft_bytes,
            "written_bytes" => written_bytes,
            "written_keys" => written_keys);
    }
}

impl Drop for ReplayStats {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        info!("raft-log backup region replay aborted";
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
    use crate::store::{
        peer_storage::decode_snap_data,
        raft_log_backup::{
            format::tests::entry,
            testing::{history::History, worker::open_raft},
        },
    };

    fn lock_filter_snapshot(cfs: &[usize], split: bool) -> (kvenginepb::ChangeSet, bytes::Bytes) {
        use kvengine::table::{
            ChecksumType, InnerKey, NO_COMPRESSION, Value,
            sstable::{Builder, L0Builder},
        };
        let key = InnerKey::from_inner_buf(b"key");
        let encoded_value = Value::encode_buf(0, &[], 1, b"value");
        let value = Value::decode(&encoded_value);
        let (file, bytes) = if split {
            let mut builder = Builder::new(41, 64, NO_COMPRESSION, 0, ChecksumType::Crc32c, None);
            builder.set_snap_version(7.into());
            builder.add(key, &value, None).unwrap();
            let mut bytes = Vec::new();
            let table = builder.finish(0, &mut bytes).unwrap();
            (
                kvengine::util::new_l0_create_pb(
                    table.id,
                    table.smallest,
                    table.biggest,
                    bytes.len() as u32,
                ),
                bytes.into(),
            )
        } else {
            let mut builder = L0Builder::new(41, 64, 7.into(), ChecksumType::Crc32c, None);
            for &cf in cfs {
                builder.add(cf, key, &value, None).unwrap();
            }
            builder.finish().unwrap()
        };
        let mut snapshot = test_engine::new_initial_cs(false);
        snapshot.mut_snapshot().data_sequence = 7;
        snapshot.mut_snapshot().l0_creates.push(file);
        (snapshot, bytes)
    }

    #[rstest::rstest]
    #[case::unsplit_write(&[kvengine::WRITE_CF], false)]
    #[case::lock(&[kvengine::LOCK_CF], false)]
    #[case::mixed(&[kvengine::WRITE_CF, kvengine::LOCK_CF], false)]
    #[case::extra(&[kvengine::EXTRA_CF], false)]
    #[case::split_write(&[kvengine::WRITE_CF], true)]
    fn test_lock_filter_reads_remote_footer_without_materializing(
        #[case] cfs: &[usize],
        #[case] split: bool,
    ) {
        let (engine, _) = test_engine::new_test_engine();
        let (snapshot, bytes) = lock_filter_snapshot(cfs, split);
        let meta = ShardMeta::new(engine.get_engine_id(), &snapshot);
        engine
            .fs
            .get_runtime()
            .block_on(engine.fs.create(41, bytes, DfsOptions::default()))
            .unwrap();
        let filter = lock_table_filter(&engine, &meta).unwrap();
        assert_eq!(
            filter(meta.id, 41, &meta.all_files()[&41]),
            cfs.contains(&kvengine::LOCK_CF)
        );
        assert!(
            !engine.opts.local_dirs[0]
                .join(kvengine::new_sst_filename(41))
                .exists()
        );

        let lock_file = kvengine::FileMeta::from_table(&kvenginepb::TableCreate {
            cf: kvengine::LOCK_CF as i32,
            level: 1,
            ..Default::default()
        });
        let write_file = kvengine::FileMeta::from_table(&kvenginepb::TableCreate {
            cf: kvengine::WRITE_CF as i32,
            level: 1,
            ..Default::default()
        });
        assert!(filter(meta.id, 42, &lock_file));
        assert!(!filter(meta.id, 43, &write_file));
    }

    #[rstest::rstest]
    #[case::write(&[kvengine::WRITE_CF])]
    #[case::lock(&[kvengine::LOCK_CF])]
    fn test_lock_filter_uses_loaded_metadata_without_io(#[case] cfs: &[usize]) {
        let (engine, _) = test_engine::new_test_engine();
        let (snapshot, bytes) = lock_filter_snapshot(cfs, false);
        let meta = ShardMeta::new(engine.get_engine_id(), &snapshot);
        engine
            .fs
            .get_runtime()
            .block_on(engine.fs.create(41, bytes, DfsOptions::default()))
            .unwrap();
        let prepared = engine
            .prepare_change_set(snapshot, PrepareOpts::default())
            .unwrap();
        engine.ingest(prepared, false).unwrap();

        // Both backing copies are absent; only the loaded table handles remain.
        engine
            .fs
            .get_runtime()
            .block_on(engine.fs.permanently_remove(41, DfsOptions::default()))
            .unwrap();
        std::fs::remove_file(engine.opts.local_dirs[0].join(kvengine::new_sst_filename(41)))
            .unwrap();
        let filter = lock_table_filter(&engine, &meta).unwrap();
        assert_eq!(
            filter(meta.id, 41, &meta.all_files()[&41]),
            cfs.contains(&kvengine::LOCK_CF)
        );
    }

    #[test]
    fn test_lock_filter_reads_local_footer_before_remote() {
        let (engine, _) = test_engine::new_test_engine();
        let (snapshot, bytes) = lock_filter_snapshot(&[kvengine::LOCK_CF], false);
        let meta = ShardMeta::new(engine.get_engine_id(), &snapshot);
        // No remote object exists for this file.
        std::fs::write(
            engine.opts.local_dirs[0].join(kvengine::new_sst_filename(41)),
            bytes,
        )
        .unwrap();
        let filter = lock_table_filter(&engine, &meta).unwrap();
        assert!(filter(meta.id, 41, &meta.all_files()[&41]));
    }

    #[test]
    fn test_lock_filter_propagates_missing_or_corrupt_footer() {
        let (engine, _) = test_engine::new_test_engine();
        let (snapshot, bytes) = lock_filter_snapshot(&[kvengine::LOCK_CF], false);
        let meta = ShardMeta::new(engine.get_engine_id(), &snapshot);
        lock_table_filter(&engine, &meta)
            .err()
            .expect("missing file must fail");
        let mut corrupt = bytes.to_vec();
        let len = corrupt.len();
        corrupt[len - 4..].fill(0);
        engine
            .fs
            .get_runtime()
            .block_on(engine.fs.create(41, corrupt.into(), DfsOptions::default()))
            .unwrap();
        lock_table_filter(&engine, &meta)
            .err()
            .expect("corrupt footer must fail");
    }

    #[rstest::rstest]
    #[case::fits_target_without_reading_sst(false, false)]
    #[case::rewrite_existing_sst(true, true)]
    #[case::rewrite_missing_sst(true, false)]
    fn test_preprocess_ingest_releases_worker(#[case] rewrite: bool, #[case] source_exists: bool) {
        use std::{sync::mpsc, time::Duration};

        use futures::FutureExt;

        let (engine, mut replayer, _) = replay_fixture(2);
        let (snapshot, bytes) = lock_filter_snapshot(&[kvengine::WRITE_CF], true);
        let file = &snapshot.get_snapshot().get_l0_creates()[0];
        let table = kvenginepb::TableCreate {
            id: file.id,
            cf: kvengine::WRITE_CF as i32,
            level: 2,
            smallest: file.smallest.clone(),
            biggest: file.biggest.clone(),
            ..Default::default()
        };
        if source_exists {
            engine
                .fs
                .get_runtime()
                .block_on(engine.fs.create(table.id, bytes, DfsOptions::default()))
                .unwrap();
        }
        if rewrite {
            // Retained compaction inputs can overlap a source-accepted ingest.
            let retained = kvenginepb::TableCreate {
                id: 42,
                level: 1,
                ..table.clone()
            };
            replayer
                .region
                .meta
                .add_file(42, kvengine::FileMeta::from_table(&retained));
        }
        let mut ingest = kvengine::new_change_set(1, 1);
        ingest.mut_ingest_files().mut_table_creates().push(table);
        let (_, entries) = History::new(&crate::store::initial_region(1, 1, 1), 2, 3)
            .change_set(&ingest)
            .into_entries();
        let raft_dir = tempfile::tempdir().unwrap();
        init_replay_context(engine.engine.clone(), open_raft(raft_dir.path()));
        tikv_util::defer!(destroy_replay_context());

        // Hold the single DFS worker until after preprocessing has yielded.
        // Dropping the sender also releases it if an assertion panics.
        let (release, wait) = mpsc::channel::<()>();
        let (started, ready) = mpsc::channel();
        let blocker = engine.fs.get_runtime().spawn(async move {
            started.send(()).unwrap();
            let _ = wait.recv();
        });
        ready.recv_timeout(Duration::from_secs(5)).unwrap();
        let mut preprocessing = Box::pin(replayer.preprocess_block(entries, 1, 2));
        let first_poll = preprocessing.as_mut().now_or_never();
        assert_eq!(first_poll.is_none(), rewrite);
        // The thread-local borrow must end before waiting for background I/O.
        with_replay_context(|_| {});
        drop(release);
        let result = first_poll.unwrap_or_else(|| futures::executor::block_on(preprocessing));
        futures::executor::block_on(blocker).unwrap();
        if rewrite && !source_exists {
            assert!(matches!(
                result.unwrap_err(),
                kvengine::Error::DfsError(kvengine::dfs::Error::NotExists(41))
            ));
            assert_eq!(replayer.region.meta.all_files().len(), 1);
            return;
        }
        result.unwrap();
        let files = replayer.region.meta.all_files();
        if !rewrite {
            assert_eq!(files[&41].level, 2);
            return;
        }
        assert!(!files.contains_key(&41));
        let rewritten = files.iter().find(|(_, file)| file.level == 0).unwrap();
        assert_ne!(*rewritten.0, 41);
    }

    #[test]
    fn test_replay_applies_tail_and_records_final_term() {
        use kvengine::test_engine::{SnapshotTestData, new_test_lock};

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
        let mut topology = entry(6, 4, b"");
        topology.context = crate::store::peer::ProposalContext::PRE_PROCESS
            .to_vec()
            .into();
        topology.data = rollback.write_to_bytes().unwrap().into();
        let (_, mut history) = History::new(&crate::store::initial_region(1, 1, 1), 1, 3)
            .put(b"k", b"old value", 1..11)
            .lock(&committed)
            .commit(b"committed", 30)
            .put(b"k", b"new value", 4..14)
            .lock(&pending)
            .into_entries();
        history.push(topology);
        let mut expected = SnapshotTestData::default();
        expected.put(b"k", 11, b"old value");
        expected.put(b"k", 14, b"new value");
        expected.put(b"committed", 30, b"committed value");
        expected.lock(b"pending", &pending.to_bytes());

        let (engine, mut replayer, shard) = replay_fixture(6);
        let raft_dir = tempfile::tempdir().unwrap();
        init_replay_context(engine.engine.clone(), open_raft(raft_dir.path()));
        tikv_util::defer!(destroy_replay_context());
        let (preprocess, ordinary) = history.into_iter().partition(needs_preprocess);
        futures::executor::block_on(replayer.preprocess_block(preprocess, 1, 6)).unwrap();
        replayer.begin_tail().unwrap();
        replayer.replay_tail_block(ordinary).unwrap();
        replayer.finish_tail().unwrap();
        assert_eq!(replayer.consumed_index(), 6);
        let snapshot = replayer.snapshot();
        let (_, metadata) = decode_snap_data(snapshot.get_snapshot_data()).unwrap();
        let meta = ShardMeta::new(engine.get_engine_id(), &metadata);
        assert_eq!(meta.get_property(TERM_KEY).unwrap().get_u64_le(), 4);
        expected.verify(&engine, &[shard.id]);
    }

    #[test]
    fn test_tail_rejects_index_repeated_across_classes() {
        let (engine, mut replayer, _) = replay_fixture(1);
        let raft_dir = tempfile::tempdir().unwrap();
        init_replay_context(engine.engine.clone(), open_raft(raft_dir.path()));
        tikv_util::defer!(destroy_replay_context());
        let mut metadata = entry(1, 3, b"");
        metadata.entry_type = eraftpb::EntryType::EntryConfChange;
        futures::executor::block_on(replayer.preprocess_block(vec![metadata], 1, 1)).unwrap();
        replayer.begin_tail().unwrap();
        let error = replayer
            .replay_tail_block(vec![entry(1, 3, b"")])
            .unwrap_err();
        assert!(error.to_string().contains("duplicate tail entry"));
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
}
