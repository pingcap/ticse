// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use bytes::Buf;
use cloud_encryption::{EncryptionKey, MasterKey};
use kvengine::{ENCRYPTION_KEY, GLOBAL_SHARD_END_KEY, ShardMeta, ShardTag};
use kvproto::{metapb, raft_serverpb::MergeState};
use raft_proto::eraftpb::{Entry, HardState};
use rfengine::{RfEngine, WriteBatch};
use rfstore::{
    errors::Error as RfStoreError,
    store::{
        ApplyMsgs, Config, PreprocessContext, PreprocessRef, RAFT_INIT_LOG_TERM,
        get_preprocess_cmd, rlog, state::RaftState,
    },
};
use tikv_util::{box_err, codec::bytes::encode_bytes, debug, error, info, warn};

use crate::{Error, RegionProgress, Result};

pub(crate) struct Preprocessor {
    preprocessed_index: u64,
    region: metapb::Region,
    preprocessed_region: Option<metapb::Region>,
    peer: metapb::Peer,
    shard_meta: Option<ShardMeta>,
    last_committed_split_idx: u64,
    pending_truncate: Option<(u64 /* term */, u64 /* index */)>,
    raft_hard_state: HardState,
    raft_state: RaftState,
    pending_merge_state: Option<MergeState>,
    want_rollback_merge_peers: collections::HashSet<u64>,
    learner_skip_idx: u64,
    encryption_key: Option<EncryptionKey>,
}

impl Preprocessor {
    pub(crate) fn new(
        raft: &rfengine::RfEngine,
        store_id: u64,
        region_id: u64,
        master_key: &MasterKey,
    ) -> Option<Self> {
        let shard_meta =
            rfstore::store::load_engine_meta(raft, store_id, region_id).or_else(|| {
                info!(
                    "{}:{} new_preprocessor: no engine meta for region",
                    store_id, region_id
                );
                None
            })?;
        let encryption_key = shard_meta
            .get_property(ENCRYPTION_KEY)
            .map(|v| master_key.decrypt_encryption_key(&v).unwrap());
        let mut region = metapb::Region::default();
        region.set_id(shard_meta.id);
        let epoch = region.mut_region_epoch();
        epoch.set_version(shard_meta.ver);
        epoch.set_conf_ver(1);
        let mut peer = metapb::Peer::default();
        peer.set_id(shard_meta.id);
        peer.set_store_id(store_id);
        region.set_peers(vec![peer.clone()].into());
        region.set_start_key(encode_bytes(&shard_meta.range.outer_start));
        if shard_meta.range.outer_end.chunk() != GLOBAL_SHARD_END_KEY {
            region.set_end_key(encode_bytes(&shard_meta.range.outer_end));
        }
        let raft_index = shard_meta.seq;
        let mut raft_state = RaftState::default();
        let mut raft_hard_state = HardState::default();
        raft_hard_state.set_vote(shard_meta.id);
        raft_hard_state.set_term(RAFT_INIT_LOG_TERM);
        raft_state.set_last_preprocessed_index(raft_index);
        raft_state.set_hard_state(&raft_hard_state);

        let mut region_state = raft
            .load_region_state(shard_meta.id, shard_meta.ver)
            .unwrap_or_else(|| {
                let states = raft.get_peer_all_states(shard_meta.id, false);
                panic!(
                    "{} failed to load region state, states: {:?}",
                    shard_meta.tag(),
                    states
                );
            });
        let merge_state = region_state
            .has_merge_state()
            .then(|| region_state.take_merge_state());

        Some(Self {
            preprocessed_index: raft_index,
            region,
            preprocessed_region: None,
            peer,
            shard_meta: Some(shard_meta),
            last_committed_split_idx: raft_index,
            pending_truncate: None,
            raft_hard_state,
            raft_state,
            pending_merge_state: merge_state,
            want_rollback_merge_peers: collections::HashSet::default(),
            learner_skip_idx: raft_index,
            encryption_key,
        })
    }

    pub(crate) fn tag(&self) -> ShardTag {
        ShardTag::from_region(None, &self.region)
    }

    pub(crate) fn region(&self) -> &metapb::Region {
        &self.region
    }

    pub(crate) fn as_ref(&mut self) -> PreprocessRef<'_> {
        PreprocessRef {
            region: &mut self.region,
            preprocessed_index: &mut self.preprocessed_index,
            preprocessed_region: &mut self.preprocessed_region,
            peer: &mut self.peer,
            shard_meta: &mut self.shard_meta,
            last_committed_split_idx: &mut self.last_committed_split_idx,
            pending_truncate: &mut self.pending_truncate,
            raft_hard_state: self.raft_hard_state.clone(),
            raft_state: &mut self.raft_state,
            is_leader: false,
            pending_merge_state: &mut self.pending_merge_state,
            want_rollback_merge_peers: &mut self.want_rollback_merge_peers,
            learner_skip_idx: &mut self.learner_skip_idx,
            encryption_key: &mut self.encryption_key,
        }
    }

    pub(crate) fn sync_region(&mut self) -> bool /* changed */ {
        if let Some(new_region) = self.preprocessed_region.take() {
            let changed = self.region != new_region;
            self.region = new_region;
            return changed;
        }
        false
    }

    pub(crate) fn mut_shard_meta(&mut self) -> Option<&mut ShardMeta> {
        self.shard_meta.as_mut()
    }

    pub(crate) fn pending_merge_state(&self) -> Option<&MergeState> {
        self.pending_merge_state.as_ref()
    }

    pub(crate) fn recover_txn_file_locks(
        &mut self,
        ctx: &mut PreprocessContext<'_>,
        synced_index: u64,
        progress: &RegionProgress,
    ) -> Result<()> {
        const FETCH_BATCH: u64 = 1024;

        let mut preprocessor_ref = self.as_ref();
        let Some(shard_meta) = preprocessor_ref.shard_meta.as_ref() else {
            return Ok(());
        };
        let tag = shard_meta.tag();
        let region_id = shard_meta.id;
        // Recover from parent (if there is, as merge target region).
        let low_idx = shard_meta.data_persisted_log_index().saturating_add(1);
        let high_idx = synced_index.saturating_add(1); // exclusive
        if low_idx >= high_idx {
            return Ok(());
        }

        let stats = ctx.raft.get_peer_stats(region_id);
        let states = ctx.raft.get_peer_all_states(region_id, false);
        let truncated_state = rfstore::store::load_raft_truncated_state(ctx.raft, region_id);
        info!("{} recover_txn_file_locks: [{}, {})", tag, low_idx, high_idx;
            "stats" => ?stats,
            "states" => ?states,
            "truncated_state" => ?truncated_state,
            "shard_meta" => ?shard_meta,
            "progress" => ?progress,
        );

        let raft = ctx.raft;
        let mut entry_buf: Vec<Entry> =
            Vec::with_capacity((high_idx - low_idx).min(FETCH_BATCH) as usize);
        let mut recover_log_idxes = Vec::new();
        let mut fetch_low = low_idx;
        while fetch_low < high_idx {
            let fetch_high = fetch_low.saturating_add(FETCH_BATCH).min(high_idx);
            entry_buf.clear();
            raft.fetch_raft_entries_to(
                region_id,
                fetch_low,
                fetch_high,
                None,
                &mut entry_buf,
                None,
            )
            .map_err(|err| -> Error {
                let stats = raft.get_peer_stats(region_id);
                let truncated_state = rfstore::store::load_raft_truncated_state(raft, region_id);
                error!(
                    "{} recover_txn_file_locks: fetch raft entries failed", tag;
                    "low" => fetch_low,
                    "high" => fetch_high,
                    "stats" => ?stats,
                    "truncated_state" => ?truncated_state,
                    "err" => ?err,
                );
                box_err!(err)
            })?;
            for entry in &entry_buf {
                let Some(cmd) = get_preprocess_cmd(entry) else {
                    continue;
                };
                if !cmd.has_custom_request() {
                    continue;
                }
                let custom_req = cmd.get_custom_request();
                if !rlog::is_txn_file_ref(custom_req.get_data()) {
                    continue;
                }
                if let Err(err) = preprocessor_ref.preprocess_txn_file_ref(ctx, entry, custom_req) {
                    warn!(
                        "{} recover_txn_file_locks: preprocess txn file ref failed", tag;
                        "log_idx" => entry.index,
                        "err" => ?err,
                    );
                    if !matches!(err, RfStoreError::EpochNotMatch(..)) {
                        return Err(box_err!(err));
                    }
                } else {
                    recover_log_idxes.push(entry.index);
                }
            }
            fetch_low = fetch_high;
        }
        if !recover_log_idxes.is_empty() {
            debug!("{} recover_txn_file_locks: [{}, {})", tag, low_idx, high_idx;
                "log_idx" => ?recover_log_idxes);
        }
        Ok(())
    }
}

pub(crate) struct RecoverTxnFileLocksContext<'a> {
    store_id: u64,
    raft: &'a RfEngine,
    raft_wb: WriteBatch,
    remove_dependents: Vec<(u64 /* parent_id */, u64 /* dependent_id */)>,
    apply_msgs: ApplyMsgs,
    cfg: Config,
    destroying: std::collections::HashSet<u64>,
}

impl<'a> RecoverTxnFileLocksContext<'a> {
    pub(crate) fn new(store_id: u64, raft: &'a RfEngine) -> Self {
        Self {
            store_id,
            raft,
            raft_wb: WriteBatch::new(),
            remove_dependents: Vec::new(),
            apply_msgs: ApplyMsgs::default(),
            cfg: Config::default(),
            destroying: std::collections::HashSet::default(),
        }
    }

    pub(crate) fn as_ref(&mut self) -> PreprocessContext<'_> {
        PreprocessContext {
            store_id: self.store_id,
            kv: None,
            raft: self.raft,
            raft_wb: &mut self.raft_wb,
            remove_dependents: &mut self.remove_dependents,
            apply_msgs: &mut self.apply_msgs,
            cfg: &self.cfg,
            router: None,
            destroying: &mut self.destroying,
        }
    }
}

impl Drop for RecoverTxnFileLocksContext<'_> {
    fn drop(&mut self) {
        debug_assert!(self.raft_wb.is_empty());
        debug_assert!(self.remove_dependents.is_empty());
        debug_assert!(self.apply_msgs.is_empty());
    }
}
