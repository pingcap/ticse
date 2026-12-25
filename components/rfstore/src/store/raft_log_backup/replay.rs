// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
};

use bytes::Buf;
use kvengine::{Engine, Shard, ShardMeta};
use kvproto::metapb;
use protobuf::Message;
use raft_proto::eraftpb;
use slog_global::info;
use tikv_util::time::Instant;

use crate::store::{
    Applier, ApplyContext, ApplyMsg, ApplyMsgs, Config, MsgApply, PreprocessContext, PreprocessRef,
    PreprocessScene, PreprocessWrites, RaftApplyState, TERM_KEY,
    metrics::{
        NATIVE_BR_RAFT_LOG_BACKUP_REGION_ENTRY_COUNT, NATIVE_BR_RAFT_LOG_BACKUP_REGION_RAFT_BYTES,
        NATIVE_BR_RAFT_LOG_BACKUP_REGION_REPLAY_DURATION_SECONDS,
        NATIVE_BR_RAFT_LOG_BACKUP_REGION_WRITTEN_BYTES,
        NATIVE_BR_RAFT_LOG_BACKUP_REGION_WRITTEN_KEYS,
    },
    peer::{clear_raft_group_entry, needs_preprocess},
};

/// Selects the archive SST layout and remembers how to interpret reread
/// entries.
pub struct Preprocessor {
    raft: rfengine::RfEngine,
    cfg: Config,
    region: metapb::Region,
    meta: ShardMeta,
    logical_meta: Option<ShardMeta>,
    preprocessed_index: u64,
    cleared_indexes: HashSet<u64>,
    prepared: Vec<(u64, ApplyMsg)>,
    stats: ReplayStats,
}

impl Preprocessor {
    /// Starts the first pass at the source snapshot's persisted index.
    pub fn new(
        raft: rfengine::RfEngine,
        mut region: metapb::Region,
        meta: ShardMeta,
        target: u64,
    ) -> kvengine::Result<Self> {
        if region.id != meta.id || region.get_region_epoch().version != meta.ver {
            return Err(kvengine::Error::ErrOpen(format!(
                "raft-log backup replay target does not match shard {}:{}",
                meta.id, meta.ver
            )));
        }
        let store_id = meta.engine_id;
        let index = meta.data_sequence;
        let term = meta.get_property(TERM_KEY).unwrap().get_u64_le();
        let stats = ReplayStats::new(&region, store_id, index, term, target);
        let mut peer = metapb::Peer::default();
        peer.set_id(meta.id);
        peer.set_store_id(store_id);
        region.set_peers(vec![peer].into());
        Ok(Self {
            raft,
            cfg: Config::default(),
            region,
            // ShardMeta::clone shares properties. Source compaction must leave
            // the properties of retained target SSTs intact.
            logical_meta: (index < target).then(|| ShardMeta::new(store_id, &meta.to_change_set())),
            meta,
            preprocessed_index: index,
            cleared_indexes: HashSet::new(),
            prepared: Vec::new(),
            stats,
        })
    }

    /// Records the preprocessing decisions needed when this entry is read
    /// again.
    pub fn preprocess_entry(&mut self, entry: &mut eraftpb::Entry) -> kvengine::Result<()> {
        self.stats.record_entry(entry);
        let mut peer = self.region.peers[0].clone();
        // This scene filters topology commands before preprocessing. Their
        // peer/merge bookkeeping is unused and need not survive this call.
        let mut preprocess = PreprocessRef {
            region: &mut self.region,
            preprocessed_region: &mut None,
            peer: &mut peer,
            shard_meta: &mut self.logical_meta,
            raft_state: &mut Default::default(),
            raft_hard_state: Default::default(),
            is_leader: false,
            preprocessed_index: &mut self.preprocessed_index,
            last_committed_split_idx: &mut 0,
            pending_truncate: &mut None,
            pending_merge_state: &mut None,
            want_rollback_merge_peers: &mut Default::default(),
            learner_skip_idx: &mut 0,
            encryption_state: &mut Default::default(),
        };
        let mut raft_writes = rfengine::WriteBatch::new();
        let mut remove_dependents = Vec::new();
        let mut messages = ApplyMsgs::default();
        let mut preprocess_ctx = PreprocessContext {
            store_id: self.meta.engine_id,
            raft: &self.raft,
            writes: PreprocessWrites::offline(&mut raft_writes, &mut remove_dependents),
            apply_msgs: &mut messages,
            cfg: &self.cfg,
            destroying: &mut Default::default(),
            scene: PreprocessScene::RaftGroupReplay {
                target_meta: &mut self.meta,
            },
        };
        preprocess
            .preprocess_raft_group_entry(&mut preprocess_ctx, entry)
            .map_err(|err| kvengine::Error::ErrOpen(err.to_string()))?;
        if entry.data.is_empty() {
            self.cleared_indexes.insert(entry.index);
        }
        self.prepared
            .extend(messages.msgs.into_iter().map(|msg| (entry.index, msg)));
        Ok(())
    }

    /// Last index already persisted in the selected layout, used to skip
    /// archive payloads while preparing the tail.
    pub fn data_sequence(&self) -> u64 {
        self.meta.data_sequence
    }

    /// Pairs the retained SST layout with the downloaded entries for its
    /// loader.
    pub fn finish(mut self, mut entries: Vec<eraftpb::Entry>) -> Preprocessed {
        for entry in &mut entries {
            if !needs_preprocess(entry) {
                self.stats.record_entry(entry);
            }
            if self.cleared_indexes.contains(&entry.index) {
                clear_raft_group_entry(entry);
            }
        }
        let tail = Tail {
            region: self.region,
            entries,
            prepared: self.prepared,
            stats: self.stats,
        };
        Preprocessed {
            meta: self.meta,
            recovery: Recovery {
                tail: Arc::new(Mutex::new(Some(tail))),
            },
        }
    }
}

/// A Region ready to load into the restore engine.
pub struct Preprocessed {
    /// Persisted SST layout selected during preprocessing.
    pub meta: ShardMeta,
    /// Applies the remaining Raft tail when the shard is loaded.
    pub recovery: Recovery,
}

/// Recovery input for one Region. The loader clones its handler for
/// the worker that takes ownership of this Region's entries and messages.
#[derive(Clone)]
pub struct Recovery {
    tail: Arc<Mutex<Option<Tail>>>,
}

struct Tail {
    region: metapb::Region,
    entries: Vec<eraftpb::Entry>,
    prepared: Vec<(u64, ApplyMsg)>,
    stats: ReplayStats,
}

impl kvengine::RecoverHandler for Recovery {
    fn recover(
        &self,
        engine: &Engine,
        shard: &Arc<Shard>,
        _: &ShardMeta,
        _: bool,
    ) -> kvengine::Result<()> {
        let mut tail = self
            .tail
            .lock()
            .unwrap()
            .take()
            .expect("one recovery per archive Region");
        let start = shard.get_write_sequence();
        tail.entries.retain(|entry| entry.index > start);
        if tail.entries.is_empty() {
            tail.stats.observe();
            return Ok(());
        }

        let term = shard.get_property(TERM_KEY).unwrap().get_u64_le();
        let state = RaftApplyState::new(start, term);
        let mut applier = Applier::new_for_recover(
            engine.get_engine_id(),
            tail.region,
            shard.try_new_snap_access()?,
            state,
        );
        let mut ctx = ApplyContext::new(engine.clone(), None, None, None);
        for (index, msg) in tail.prepared {
            if index > start {
                applier.handle_msg(&mut ctx, msg);
            }
        }
        applier.handle_msg(
            &mut ctx,
            ApplyMsg::Apply {
                start: std::time::Instant::now(),
                apply: MsgApply::new_for_replication(tail.entries),
            },
        );
        if let Some(index) = applier.encryption_paused_index() {
            return Err(kvengine::Error::EncryptionKeyUnavailable(format!(
                "Region {} recovery paused at index {index}",
                shard.id
            )));
        }

        // Empty Raft entries advance the term without writing a KV batch.
        let state = applier.apply_state;
        if shard.get_property(TERM_KEY).unwrap().get_u64_le() != state.applied_index_term {
            let mut wb = ctx.get_engine_wb(shard.id);
            wb.set_sequence(state.applied_index);
            wb.set_property(TERM_KEY, &state.applied_index_term.to_le_bytes());
            engine.write_checked(&mut wb, &[])?;
        }
        shard.update_write_sequence_on_recover(state.applied_index);
        tail.stats.written_bytes = applier.metrics.written_bytes;
        tail.stats.written_keys = applier.metrics.written_keys;
        tail.stats.observe();
        Ok(())
    }
}

struct ReplayStats {
    span_id: u64,
    start: Instant,
    entry_count: usize,
    raft_bytes: usize,
    written_bytes: u64,
    written_keys: u64,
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
            written_bytes: 0,
            written_keys: 0,
            completed: false,
        }
    }

    fn record_entry(&mut self, entry: &eraftpb::Entry) {
        self.entry_count += 1;
        self.raft_bytes += entry.compute_size() as usize;
    }

    fn observe(&mut self) {
        NATIVE_BR_RAFT_LOG_BACKUP_REGION_REPLAY_DURATION_SECONDS
            .observe(self.start.saturating_elapsed_secs());
        NATIVE_BR_RAFT_LOG_BACKUP_REGION_ENTRY_COUNT.observe(self.entry_count as f64);
        NATIVE_BR_RAFT_LOG_BACKUP_REGION_WRITTEN_BYTES.observe(self.written_bytes as f64);
        NATIVE_BR_RAFT_LOG_BACKUP_REGION_WRITTEN_KEYS.observe(self.written_keys as f64);
        NATIVE_BR_RAFT_LOG_BACKUP_REGION_RAFT_BYTES.observe(self.raft_bytes as f64);
        self.completed = true;
        info!("raft-log backup region replay finished";
            "span_id" => format_args!("r{:016x}", self.span_id),
            "duration_seconds" => self.start.saturating_elapsed_secs(),
            "entry_count" => self.entry_count,
            "raft_bytes" => self.raft_bytes,
            "written_bytes" => self.written_bytes,
            "written_keys" => self.written_keys);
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
    use api_version::ApiV2;
    use kvengine::dfs::InMemFs;
    use tikv_util::codec::bytes::encode_bytes;

    use super::*;
    use crate::store::{
        Engines,
        bootstrap::initial_region,
        peer_storage::{RAFT_INIT_LOG_INDEX, RAFT_INIT_LOG_TERM, load_raft_engine_meta},
        raft_log_backup::testing::history::History,
        tests::new_test_engines_with_dfs,
    };

    #[test]
    fn test_replay_loads_encrypted_txn_file_on_demand() {
        let keyspace_id = 1;
        let (start, end) = ApiV2::get_txn_keyspace_range(keyspace_id);
        let mut region = initial_region(1, 1, 1);
        region.set_start_key(encode_bytes(&start));
        region.set_end_key(encode_bytes(&end));
        let key = [start.as_slice(), b"key"].concat();
        let value = b"encrypted value";
        let chunk_id = 41;
        let commit_ts = 20;
        let dfs = Arc::new(InMemFs::new());
        let history = History::new(
            dfs.clone(),
            &region,
            RAFT_INIT_LOG_INDEX + 1,
            RAFT_INIT_LOG_TERM,
        )
        .enable_cmek(9)
        .txn_file_put(chunk_id, &key, value, 10..commit_ts);

        let (engines, _dir) =
            new_test_engines_with_dfs(&region, dfs, |opts| opts.for_restore = true);
        tikv_util::defer!(engines.kv.close());
        let shard_id = region.id;
        replay_with_uncached_chunk(&engines, region, history, chunk_id);

        let snap = engines
            .kv
            .get_shard(shard_id)
            .unwrap()
            .try_new_snap_access()
            .unwrap();
        engines.kv.get_dfs().get_runtime().block_on(async {
            for ts in [commit_ts - 1, commit_ts] {
                let mut iter = snap.new_iterator(kvengine::WRITE_CF, false, false, Some(ts), false);
                iter.rewind_async().await.unwrap();
                if ts >= commit_ts {
                    assert!(iter.valid());
                    assert_eq!(iter.key(), key.as_slice());
                    assert_eq!(iter.val().unwrap(), value);
                    assert_eq!(iter.version(), commit_ts);
                    iter.next_async().await.unwrap();
                }
                assert!(
                    !iter.valid(),
                    "unexpected committed row at timestamp {}",
                    ts
                );
            }

            let mut locks =
                snap.new_iterator(kvengine::LOCK_CF, false, false, Some(u64::MAX), false);
            locks.rewind_async().await.unwrap();
            assert!(!locks.valid());
        });
    }

    fn replay_with_uncached_chunk(
        engines: &Engines,
        region: metapb::Region,
        history: History,
        chunk_id: u64,
    ) {
        let (shard_id, entries) = history.into_entries();
        let target = entries.last().unwrap().index;
        let engine = engines.kv.clone();
        let raft = engines.raft.clone();
        let shard = engine.get_shard(shard_id).unwrap();
        assert!(!shard.is_encrypted());
        let peer_id = region.get_peers().first().unwrap().id;
        let snapshot = load_raft_engine_meta(&raft, peer_id).unwrap();
        let meta = ShardMeta::new(engine.get_engine_id(), &snapshot);

        tikv_util::init_task_local_sync(|| {
            let mut pre = Preprocessor::new(raft, region, meta, target).unwrap();
            for mut entry in entries
                .iter()
                .filter(|entry| needs_preprocess(entry))
                .cloned()
            {
                pre.preprocess_entry(&mut entry).unwrap();
            }
            let Preprocessed { meta, recovery } = pre.finish(entries);
            assert!(engine.get_txn_chunk_manager().get(chunk_id).is_none());
            engine
                .load_shards([(meta.id, meta)].into(), recovery, None)
                .unwrap();
        });
    }
}
