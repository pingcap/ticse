// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use api_version::ApiV2;
use bytes::Buf;
use kvengine::{Engine, Shard, ShardMeta};
use kvenginepb::ChangeSet;
use kvproto::{metapb, raft_serverpb::PeerState};
use protobuf::Message;
use raft_proto::eraftpb;
use rfengine::{RAFT_TRUNCATED_STATE_KEY, WriteBatch, load_store_ident, raft_state_key};
use slog_global::info;
use tikv_util::time::Instant;
use trace_event::types::TraceContext;

use super::{
    Applier, ApplyContext, ApplyLogError, RaftApplyState, RaftState, RaftTruncatedState, TERM_KEY,
    is_change_set_affect_mem_table, is_property_change_set,
    metrics::{
        NATIVE_BR_COMMITTED_LOG_REGION_ENTRY_COUNT, NATIVE_BR_COMMITTED_LOG_REGION_KV_BYTES,
        NATIVE_BR_COMMITTED_LOG_REGION_KV_COUNT, NATIVE_BR_COMMITTED_LOG_REGION_RAFT_BYTES,
        NATIVE_BR_COMMITTED_LOG_REGION_REPLAY_DURATION_SECONDS,
    },
    recovery_log::{fetch_entries, load_region_meta, prepare_txn_file_ref, recover_change_set},
    rlog, write_engine_meta, write_peer_state,
};

const RECOVERY_ENTRY_BATCH_BYTES: usize = 8 * 1024 * 1024;

/// Replays exported committed logs on top of a restored baseline.
///
/// Unlike startup recovery, this handler applies only logical changes and
/// fails closed when any requested log cannot be replayed completely.
#[derive(Clone)]
pub struct CommittedLogRecoverHandler {
    rf_engine: rfengine::RfEngine,
    store_id: u64,
    region_peer_map: Arc<HashMap<u64, u64>>,
    replayed_change_sets: Arc<Mutex<Vec<ChangeSet>>>,
}

impl CommittedLogRecoverHandler {
    pub fn new(rf_engine: rfengine::RfEngine) -> Self {
        let store_id = load_store_ident(&rf_engine)
            .map(|ident| ident.store_id)
            .unwrap_or_default();
        let region_peer_map = Arc::new(rf_engine.get_region_peer_map());
        Self {
            rf_engine,
            store_id,
            region_peer_map,
            replayed_change_sets: Default::default(),
        }
    }

    /// Takes metadata change sets replayed into KVEngine.
    ///
    /// Committed-log restore uses them to update its independently owned
    /// snapshot metadata before generating restore snapshots.
    pub fn take_replayed_change_sets(&self) -> Vec<ChangeSet> {
        std::mem::take(&mut *self.replayed_change_sets.lock().unwrap())
    }

    fn recover_with_apply_ctx(
        &self,
        ctx: &mut ApplyContext,
        shard: &Arc<Shard>,
        meta: &ShardMeta,
        is_parent: bool,
    ) -> kvengine::Result<()> {
        let mut replay_stats = CommittedLogReplayStats::new();
        let tag = shard.tag();
        let applied_index = shard.get_write_sequence();
        let applied_index_term = shard.get_property(TERM_KEY).unwrap().get_u64_le();
        let apply_state = RaftApplyState::new(applied_index, applied_index_term);
        let peer_id = *self.region_peer_map.get(&shard.id).unwrap();
        let (region_meta, preprocessed_index) =
            load_region_meta(&self.rf_engine, self.store_id, peer_id, shard.id, shard.ver);
        let low_idx = applied_index + 1;
        let high_idx = preprocessed_index + 1;
        info!("{} recover committed log: [{}, {})", tag, low_idx, high_idx,);
        if low_idx >= high_idx {
            replay_stats.observe(0, 0);
            return Ok(());
        }

        let snap = shard.try_new_snap_access()?;
        let mut applier = Applier::new_for_recover(self.store_id, region_meta, snap, apply_state);
        let mut next_idx = low_idx;
        let mut final_term = applied_index_term;
        let mut entries = Vec::new();
        while next_idx < high_idx {
            entries.clear();
            fetch_entries(
                &self.rf_engine,
                &tag,
                peer_id,
                next_idx,
                high_idx,
                Some(RECOVERY_ENTRY_BATCH_BYTES),
                &mut entries,
            )?;
            ensure_continuous_entries(&tag, next_idx, &entries)?;
            replay_stats.record_entries(&entries);

            for entry in &entries {
                ctx.exec_log_index = entry.get_index();
                ctx.exec_log_term = entry.get_term();
                final_term = ctx.exec_log_term;
                applier.apply_state.applied_index = ctx.exec_log_index;
                applier.apply_state.applied_index_term = ctx.exec_log_term;
                if entry.data.is_empty() || entry.entry_type != eraftpb::EntryType::EntryNormal {
                    continue;
                }

                let request = applier
                    .parse_cmd(entry)
                    .map_err(|err| kvengine::Error::EncryptionKeyUnavailable(err.to_string()))?;
                if request.get_header().get_region_epoch().version != shard.ver
                    || request.has_admin_request()
                {
                    continue;
                }
                let Some(custom) = rlog::get_custom_log(&request) else {
                    continue;
                };
                match custom.get_type() {
                    rlog::CustomRaftLogType::EngineMeta => {
                        if !should_replay_logical_change_set(&custom.get_change_set().unwrap())? {
                            continue;
                        }
                    }
                    rlog::CustomRaftLogType::SwitchMemTable
                    | rlog::CustomRaftLogType::TriggerTrimOverBound => continue,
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
                let change_set =
                    if custom.get_type() == rlog::CustomRaftLogType::EngineMeta && !is_parent {
                        let change_set = custom.get_change_set().unwrap();
                        let encryption_key = if is_property_change_set(&change_set) {
                            None
                        } else {
                            encryption_state.resolve_ready_key().map_err(|err| {
                                kvengine::Error::EncryptionKeyUnavailable(err.to_string())
                            })?
                        };
                        Some(recover_change_set(
                            ctx,
                            entry,
                            meta,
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
                        .exec_custom_log_may_pause(
                            ctx,
                            TraceContext::default(),
                            &custom,
                            change_set,
                        )
                        .map_err(committed_log_apply_error)?;
                }
                if let Some(mut change_set) = replayed_change_set {
                    change_set.set_sequence(ctx.exec_log_index);
                    self.replayed_change_sets.lock().unwrap().push(change_set);
                }
            }
            next_idx = entries.last().unwrap().index + 1;
        }

        if next_idx != high_idx {
            return Err(kvengine::Error::ErrOpen(format!(
                "{} committed-log recovery stopped at {}, expected {}",
                tag, next_idx, high_idx
            )));
        }
        let final_index = high_idx - 1;
        let mut write_batch = ctx.get_engine_wb(shard.id);
        write_batch.set_sequence(final_index);
        write_batch.set_property(TERM_KEY, &final_term.to_le_bytes());
        ctx.engine.write_checked(&mut write_batch, &[])?;
        drop(write_batch);
        shard.update_write_sequence_on_recover(final_index);
        replay_stats.observe(applier.metrics.written_bytes, applier.metrics.written_keys);
        Ok(())
    }
}

impl kvengine::RecoverHandler for CommittedLogRecoverHandler {
    fn recover(
        &self,
        engine: &Engine,
        shard: &Arc<Shard>,
        meta: &ShardMeta,
        is_parent: bool,
    ) -> kvengine::Result<()> {
        let mut ctx = ApplyContext::new(engine.clone(), None, None, None);
        self.recover_with_apply_ctx(&mut ctx, shard, meta, is_parent)
    }
}

fn ensure_continuous_entries(
    tag: &impl std::fmt::Display,
    next_idx: u64,
    entries: &[eraftpb::Entry],
) -> kvengine::Result<()> {
    if entries.is_empty()
        || entries[0].index != next_idx
        || entries
            .windows(2)
            .any(|entries| entries[1].index != entries[0].index + 1)
    {
        return Err(kvengine::Error::ErrOpen(format!(
            "{} recovered Raft entries are not continuous at {}",
            tag, next_idx
        )));
    }
    Ok(())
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

    fn record_entries(&mut self, entries: &[eraftpb::Entry]) {
        self.entry_count += entries.len();
        self.raft_bytes += entries
            .iter()
            .map(|entry| entry.compute_size() as usize)
            .sum::<usize>();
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

/// Writes one self-contained baseline and its final replay boundary into the
/// synthetic rfengine used by committed-log restore.
pub fn write_synthetic_recovery_peer(
    write_batch: &mut WriteBatch,
    peer_id: u64,
    region: &metapb::Region,
    meta: &ShardMeta,
    final_index: u64,
    final_term: u64,
) {
    assert_eq!(region.id, meta.id);
    assert_eq!(region.get_region_epoch().version, meta.ver);
    assert!(final_index >= meta.data_sequence);

    write_peer_state(write_batch, peer_id, region, PeerState::Normal, None);
    write_engine_meta(write_batch, peer_id, meta);

    let raft_state = RaftState {
        term: final_term,
        vote: peer_id,
        commit: final_index,
        last_index: final_index,
        last_preprocessed_index: final_index,
    };
    let keyspace_id = ApiV2::get_u32_keyspace_id_by_key(region.get_start_key()).unwrap_or_default();
    write_batch.set_state(
        peer_id,
        region.id,
        keyspace_id,
        &raft_state_key(meta.ver),
        &raft_state.marshal(),
    );

    let truncated_state = RaftTruncatedState {
        truncated_index: meta.data_sequence,
        truncated_index_term: meta
            .get_property(TERM_KEY)
            .expect("baseline is missing raft term")
            .get_u64_le(),
    };
    write_batch.set_state(
        peer_id,
        region.id,
        keyspace_id,
        RAFT_TRUNCATED_STATE_KEY,
        &truncated_state.marshal(),
    );
    write_batch.truncate_raft_log(peer_id, region.id, keyspace_id, meta.data_sequence);
}

#[cfg(test)]
mod tests {
    use super::*;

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
