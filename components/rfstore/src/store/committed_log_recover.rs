// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashMap, sync::Arc};

use bytes::Buf;
use kvengine::{Engine, Shard, ShardMeta};
use kvenginepb::ChangeSet;
use kvproto::metapb;
use protobuf::Message;
use raft_proto::eraftpb;
use slog_global::info;
use tikv_util::time::Instant;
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
/// Entries are applied independently for each Region. Duplicate indexes are
/// skipped, while an index greater than the next expected index fails as a
/// hole. Every selected index is consumed even when it has no logical KV
/// mutation.
pub struct CommittedLogReplayer {
    ctx: ApplyContext,
    regions: HashMap<u64, CommittedLogReplayRegion>,
    remaining: usize,
    replayed_change_sets: Vec<ChangeSet>,
}

impl CommittedLogReplayer {
    /// Creates a direct replayer for shards that have already loaded their
    /// committed-log baselines.
    pub fn new(
        engine: Engine,
        targets: impl IntoIterator<Item = CommittedLogReplayTarget>,
    ) -> kvengine::Result<Self> {
        let store_id = engine.get_engine_id();
        let mut regions = HashMap::new();
        let mut remaining = 0;
        for target in targets {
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
            if !sequence.is_complete() {
                remaining += 1;
            } else {
                CommittedLogReplayStats::new().observe(0, 0);
            }
            info!(
                "{} recover committed log: [{}, {}]",
                target.shard.tag(),
                sequence.next_index,
                target.exported_index,
            );
            let replay = CommittedLogReplayRegion {
                shard: target.shard,
                meta: target.meta,
                region: Some(target.region),
                store_id,
                applier: None,
                sequence,
                final_term: baseline_term,
                replayed_change_sets: Vec::new(),
                stats: None,
            };
            if regions.insert(region_id, replay).is_some() {
                return Err(kvengine::Error::ErrOpen(format!(
                    "duplicate committed-log replay target for Region {}",
                    region_id
                )));
            }
        }
        Ok(Self {
            ctx: ApplyContext::new(engine, None, None, None),
            regions,
            remaining,
            replayed_change_sets: Vec::new(),
        })
    }

    /// Returns the number of complete Regions and the total Region count.
    pub fn region_progress(&self) -> (u64, u64) {
        let total = self.regions.len() as u64;
        (total - self.remaining as u64, total)
    }

    /// Applies one entry if it is the next selected index for its Region.
    pub fn replay_entry(&mut self, region_id: u64, entry: &eraftpb::Entry) -> kvengine::Result<()> {
        let Some(region) = self.regions.get_mut(&region_id) else {
            return Ok(());
        };
        let was_complete = region.sequence.is_complete();
        region.replay_entry(&mut self.ctx, entry)?;
        if !was_complete && region.sequence.is_complete() {
            self.replayed_change_sets
                .extend(region.finalize(&mut self.ctx)?);
            self.remaining -= 1;
        }
        Ok(())
    }

    /// Verifies all selected indexes, records their final sequence, and returns
    /// metadata changes that the restore snapshot owner must merge.
    pub fn finish(mut self) -> kvengine::Result<Vec<ChangeSet>> {
        for region in self.regions.values() {
            region.sequence.ensure_complete(region.shard.id)?;
        }

        for mut region in self.regions.into_values() {
            self.replayed_change_sets
                .extend(region.finalize(&mut self.ctx)?);
        }
        Ok(self.replayed_change_sets)
    }
}

struct CommittedLogReplayRegion {
    shard: Arc<Shard>,
    meta: ShardMeta,
    region: Option<metapb::Region>,
    store_id: u64,
    applier: Option<Applier>,
    sequence: CommittedLogReplaySequence,
    final_term: u64,
    replayed_change_sets: Vec<ChangeSet>,
    stats: Option<CommittedLogReplayStats>,
}

impl CommittedLogReplayRegion {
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
            self.stats = Some(CommittedLogReplayStats::new());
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
            self.replayed_change_sets.push(change_set);
        }
        Ok(())
    }

    fn finalize(&mut self, ctx: &mut ApplyContext) -> kvengine::Result<Vec<ChangeSet>> {
        let Some(stats) = self.stats.take() else {
            return Ok(Vec::new());
        };
        let (written_bytes, written_keys) = self
            .applier
            .as_ref()
            .map(|applier| (applier.metrics.written_bytes, applier.metrics.written_keys))
            .unwrap_or_default();
        if self.applier.is_some() {
            let final_index = self.sequence.exported_index;
            let mut write_batch = ctx.get_engine_wb(self.shard.id);
            write_batch.set_sequence(final_index);
            write_batch.set_property(TERM_KEY, &self.final_term.to_le_bytes());
            ctx.engine.write_checked(&mut write_batch, &[])?;
            drop(write_batch);
            self.shard.update_write_sequence_on_recover(final_index);
        }
        self.applier.take();
        self.region.take();
        stats.observe(written_bytes, written_keys);
        Ok(std::mem::take(&mut self.replayed_change_sets))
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
    start: Instant,
    entry_count: usize,
    raft_bytes: usize,
}

impl CommittedLogReplayStats {
    fn new() -> Self {
        Self {
            start: Instant::now_coarse(),
            entry_count: 0,
            raft_bytes: 0,
        }
    }

    fn record_entry(&mut self, entry: &eraftpb::Entry) {
        self.entry_count += 1;
        self.raft_bytes += entry.compute_size() as usize;
    }

    fn observe(self, kv_bytes: u64, kv_count: u64) {
        NATIVE_BR_COMMITTED_LOG_REGION_REPLAY_DURATION_SECONDS
            .observe(self.start.saturating_elapsed_secs());
        NATIVE_BR_COMMITTED_LOG_REGION_ENTRY_COUNT.observe(self.entry_count as f64);
        NATIVE_BR_COMMITTED_LOG_REGION_KV_BYTES.observe(kv_bytes as f64);
        NATIVE_BR_COMMITTED_LOG_REGION_KV_COUNT.observe(kv_count as f64);
        NATIVE_BR_COMMITTED_LOG_REGION_RAFT_BYTES.observe(self.raft_bytes as f64);
    }
}

#[cfg(test)]
mod tests {
    use kvengine::test_engine;

    use super::*;

    fn empty_entry(index: u64, term: u64) -> eraftpb::Entry {
        let mut entry = eraftpb::Entry::default();
        entry.index = index;
        entry.term = term;
        entry
    }

    #[test]
    fn test_replayer_consumes_empty_entries_and_skips_duplicate_index() {
        let (test_engine, _) = test_engine::new_test_engine();
        let engine = test_engine.engine.clone();
        let shard = engine.get_shard(1).unwrap();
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
        let target = CommittedLogReplayTarget::new(region, shard.clone(), meta, 2);
        let mut replayer = CommittedLogReplayer::new(engine, [target]).unwrap();

        replayer.replay_entry(1, &empty_entry(1, 3)).unwrap();
        replayer.replay_entry(1, &empty_entry(1, 9)).unwrap();
        replayer.replay_entry(1, &empty_entry(2, 4)).unwrap();
        assert_eq!(replayer.region_progress(), (1, 1));
        assert!(replayer.finish().unwrap().is_empty());
        assert_eq!(shard.get_write_sequence(), 2);
        let mut term = shard.get_property(TERM_KEY).unwrap();
        assert_eq!(term.get_u64_le(), 4);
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
