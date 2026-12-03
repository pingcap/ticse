// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use bytes::Buf;
use cloud_encryption::{EncryptionState, MasterKey};
use kvengine::{encryption_state_from_shard_properties, ShardMeta, GLOBAL_SHARD_END_KEY};
use kvproto::{metapb, raft_serverpb::MergeState};
use raft_proto::eraftpb::HardState;
use rfstore::store::{state::RaftState, PreprocessRef, RAFT_INIT_LOG_TERM};
use tikv_util::codec::bytes::encode_bytes;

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
    encryption_state: EncryptionState,
}

impl Preprocessor {
    pub(crate) fn new(
        raft: &rfengine::RfEngine,
        store_id: u64,
        region_id: u64,
        master_key: &MasterKey,
        encryption_key_manager: Arc<cloud_encryption::EncryptionKeyManager>,
    ) -> Self {
        let shard_meta = rfstore::store::load_engine_meta(raft, store_id, region_id)
            .unwrap_or_else(|| {
                panic!("failed to load engine meta for region {}", region_id);
            });
        let encryption_state = encryption_state_from_shard_properties(
            &shard_meta.get_properties_pb(),
            encryption_key_manager,
            master_key,
            Some(shard_meta.range.keyspace_id),
        );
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
        Self {
            preprocessed_index: raft_index,
            region,
            preprocessed_region: None,
            peer,
            shard_meta: Some(shard_meta),
            last_committed_split_idx: raft_index,
            pending_truncate: None,
            raft_hard_state,
            raft_state,
            pending_merge_state: None,
            want_rollback_merge_peers: collections::HashSet::default(),
            learner_skip_idx: raft_index,
            encryption_state,
        }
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
            pending_merge_state: &mut self.pending_merge_state,
            want_rollback_merge_peers: &mut self.want_rollback_merge_peers,
            learner_skip_idx: &mut self.learner_skip_idx,
            encryption_state: &mut self.encryption_state,
        }
    }

    pub(crate) fn sync_region(&mut self) {
        if let Some(new_region) = self.preprocessed_region.take() {
            self.region = new_region;
<<<<<<< HEAD
=======
            return changed;
        }
        false
    }

    pub(crate) fn shard_meta(&self) -> Option<&ShardMeta> {
        self.shard_meta.as_ref()
    }

    pub(crate) fn mut_shard_meta(&mut self) -> Option<&mut ShardMeta> {
        self.shard_meta.as_mut()
    }

    pub(crate) fn pending_merge_state(&self) -> Option<&MergeState> {
        self.pending_merge_state.as_ref()
    }

    // Recover persisted progress & txn file locks.
    pub(crate) fn recover(
        &mut self,
        ctx: &mut PreprocessContext<'_>,
        progress: &mut RegionProgress,
        exclusive_high_idx: u64,
    ) -> Result<()> {
        const FETCH_BATCH: u64 = 1024;

        let mut preprocessor_ref = self.as_ref();
        let Some(shard_meta) = preprocessor_ref.shard_meta.as_ref() else {
            return Ok(());
        };
        let tag = shard_meta.tag();
        let region_id = shard_meta.id;
        let low_idx = shard_meta.data_sequence.saturating_add(1);
        if low_idx >= exclusive_high_idx {
            return Ok(());
        }

        let raft = ctx.raft;
        let peer_tag = tag.into();
        let mut entry_buf: Vec<Entry> =
            Vec::with_capacity((exclusive_high_idx - low_idx).min(FETCH_BATCH) as usize);
        let mut txn_file_log_idxes = Vec::new();
        let mut fetch_low = low_idx;
        while fetch_low < exclusive_high_idx {
            let fetch_high = fetch_low
                .saturating_add(FETCH_BATCH)
                .min(exclusive_high_idx);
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
                    "{} Preprocessor.recover: fetch raft entries failed", tag;
                    "low" => fetch_low,
                    "high" => fetch_high,
                    "stats" => ?stats,
                    "truncated_state" => ?truncated_state,
                    "err" => ?err,
                );
                box_err!(err)
            })?;
            for entry in &entry_buf {
                let log_index = entry.index;
                let (affect_memtable, cmd) = get_affect_memtable_for_recover_entry(
                    entry,
                    peer_tag,
                    preprocessor_ref.shard_meta.as_ref().unwrap(),
                );
                progress.persist_progress.update(log_index, affect_memtable);

                if let Some(cmd) = cmd {
                    if cmd.has_custom_request() {
                        let custom_req = cmd.get_custom_request();
                        if !rlog::is_txn_file_ref(custom_req.get_data()) {
                            continue;
                        }
                        if let Err(err) =
                            preprocessor_ref.preprocess_txn_file_ref(ctx, entry, custom_req)
                        {
                            warn!(
                                "{} Preprocessor.recover: preprocess txn file ref failed", tag;
                                "log_idx" => entry.index,
                                "err" => ?err,
                            );
                            if !matches!(err, RfStoreError::EpochNotMatch(..)) {
                                return Err(box_err!(err));
                            }
                        } else {
                            txn_file_log_idxes.push(entry.index);
                        }
                    }
                }
            }
            fetch_low = fetch_high;
        }
        debug!("{} Preprocessor.recover: [{}, {})", tag, low_idx, exclusive_high_idx;
            "progress" => ?progress, "txn_file_log_idxes" => ?txn_file_log_idxes);
        Ok(())
    }
}

fn get_affect_memtable_for_recover_entry(
    entry: &Entry,
    peer_tag: PeerTag,
    shard_meta: &ShardMeta,
) -> (AffectMemtable, Option<RaftCmdRequest>) {
    if entry.get_entry_type() != raft_proto::eraftpb::EntryType::EntryNormal
        || entry.get_data().is_empty()
    {
        return (AffectMemtable::None, None);
    }
    let Some(cmd) = get_preprocess_cmd(entry) else {
        // Normal writes (no preprocess).
        return (AffectMemtable::Write, None);
    };
    let Some(custom) = rlog::get_custom_log(&cmd) else {
        return (AffectMemtable::None, Some(cmd));
    };
    let affect_memtable = custom.is_affect_memtable(
        peer_tag,
        entry.index,
        Some(shard_meta),
        Some(shard_meta.ver),
    );
    (affect_memtable, Some(cmd))
}

pub(crate) struct RecoverTxnFileLocksContext<'a> {
    store_id: u64,
    raft: &'a RfEngine,
    raft_wb: WriteBatch,
    remove_dependents: Vec<rfengine::SplitDependency>,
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
            raft: self.raft,
            writes: rfstore::store::PreprocessWrites::offline(
                &mut self.raft_wb,
                &mut self.remove_dependents,
            ),
            apply_msgs: &mut self.apply_msgs,
            cfg: &self.cfg,
            destroying: &mut self.destroying,
            scene: PreprocessScene::MergedEngine { router: None },
>>>>>>> e2706e9e5a (rfstore: preserve Ready handoff order and split dependency generations (#7289))
        }
    }
}
