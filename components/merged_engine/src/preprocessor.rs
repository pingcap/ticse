// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use bytes::Buf;
use cloud_encryption::{EncryptionState, MasterKey};
use kvengine::{GLOBAL_SHARD_END_KEY, ShardMeta, ShardTag, encryption_state_from_shard_properties};
use kvproto::{metapb, raft_cmdpb::RaftCmdRequest, raft_serverpb::MergeState};
use raft_proto::eraftpb::{Entry, HardState};
use rfengine::{RfEngine, WriteBatch};
use rfstore::{
    errors::Error as RfStoreError,
    store::{
        AffectMemtable, ApplyMsgs, Config, PeerTag, PreprocessContext, PreprocessRef,
        PreprocessScene, RAFT_INIT_LOG_TERM, get_preprocess_cmd, rlog, state::RaftState,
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
    encryption_state: EncryptionState,
}

impl Preprocessor {
    pub(crate) fn new(
        raft: &rfengine::RfEngine,
        store_id: u64,
        region_id: u64,
        master_key: &MasterKey,
        encryption_key_manager: Arc<cloud_encryption::EncryptionKeyManager>,
    ) -> Option<Self> {
        let shard_meta =
            rfstore::store::load_engine_meta(raft, store_id, region_id).or_else(|| {
                info!(
                    "{}:{} new_preprocessor: no engine meta for region",
                    store_id, region_id
                );
                None
            })?;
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
            encryption_state,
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
            encryption_state: &mut self.encryption_state,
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

    // Recover persisted progress & txn file locks.
    pub(crate) fn recover(
        &mut self,
        ctx: &mut PreprocessContext<'_>,
        progress: &mut RegionProgress,
    ) -> Result<()> {
        const FETCH_BATCH: u64 = 1024;

        let mut preprocessor_ref = self.as_ref();
        let Some(shard_meta) = preprocessor_ref.shard_meta.as_ref() else {
            return Ok(());
        };
        let tag = shard_meta.tag();
        let region_id = shard_meta.id;
        // Recover from parent (if there is, as merge target region).
        let persisted_idx = shard_meta.data_persisted_log_index();
        progress.persist_progress.reset(persisted_idx);
        let low_idx = persisted_idx.saturating_add(1);
        let high_idx = progress.synced_index.saturating_add(1); // exclusive
        if low_idx >= high_idx {
            return Ok(());
        }

        let raft = ctx.raft;
        let peer_tag = tag.into();
        let mut entry_buf: Vec<Entry> =
            Vec::with_capacity((high_idx - low_idx).min(FETCH_BATCH) as usize);
        let mut txn_file_log_idxes = Vec::new();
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
        debug!("{} Preprocessor.recover: [{}, {})", tag, low_idx, high_idx;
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
            raft: self.raft,
            writes: rfstore::store::PreprocessWrites::offline(
                &mut self.raft_wb,
                &mut self.remove_dependents,
            ),
            apply_msgs: &mut self.apply_msgs,
            cfg: &self.cfg,
            destroying: &mut self.destroying,
            scene: PreprocessScene::MergedEngine { router: None },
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

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use kvengine::ShardMeta;
    use kvenginepb::{ChangeSet, TxnFileRef};
    use kvproto::raft_cmdpb::{AdminCmdType, AdminRequest, RaftCmdRequest};
    use protobuf::Message;
    use raft_proto::eraftpb::{Entry, EntryType};
    use rfstore::store::{AffectMemtable, CustomBuilder, PeerTag, ProposalContext, RegionIdVer};

    use super::get_affect_memtable_for_recover_entry;

    fn build_preprocess_entry(cmd: &RaftCmdRequest) -> Entry {
        let mut entry = Entry::default();
        entry.set_entry_type(EntryType::EntryNormal);
        entry.set_context(ProposalContext::PRE_PROCESS.to_vec().into());
        entry.set_data(Bytes::from(cmd.write_to_bytes().unwrap()));
        entry
    }

    #[test]
    fn test_recovery_classification_matches_sync_path() {
        let merged_store_id = 101;
        let peer_tag = PeerTag::new(merged_store_id, RegionIdVer::new(7, 0));
        let base_version = 1000;
        let shard_ver = 7;
        let keyspace_id = 1;
        let (prefix, end) = api_version::ApiV2::get_txn_keyspace_range(keyspace_id);
        let mut shard_meta = ShardMeta::default();
        shard_meta.id = 7;
        shard_meta.ver = shard_ver;
        shard_meta.base_version = base_version;
        shard_meta.range = kvengine::ShardRange::new(&prefix, &end);

        let mut cases = Vec::new();

        let mut conf_change = Entry::default();
        conf_change.set_entry_type(EntryType::EntryConfChange);
        conf_change.set_data(Bytes::from_static(b"conf-change"));
        cases.push(("conf-change", conf_change));

        let mut empty_normal = Entry::default();
        empty_normal.set_entry_type(EntryType::EntryNormal);
        cases.push(("empty-normal", empty_normal));

        let mut plain_write = Entry::default();
        plain_write.set_entry_type(EntryType::EntryNormal);
        plain_write.set_data(Bytes::from_static(b"plain-write"));
        cases.push(("plain-write", plain_write));

        let mut admin_cmd = RaftCmdRequest::default();
        let mut admin_req = AdminRequest::default();
        admin_req.set_cmd_type(AdminCmdType::TransferLeader);
        admin_cmd.set_admin_request(admin_req);
        cases.push(("admin-request", build_preprocess_entry(&admin_cmd)));

        let mut switch_memtable_builder = CustomBuilder::new();
        switch_memtable_builder.set_switch_mem_table(128);
        let mut switch_memtable_cmd = RaftCmdRequest::default();
        switch_memtable_cmd.set_custom_request(switch_memtable_builder.build());
        cases.push((
            "custom-switch-memtable",
            build_preprocess_entry(&switch_memtable_cmd),
        ));

        let mut txn_file_builder = CustomBuilder::new();
        txn_file_builder.set_txn_file(&TxnFileRef::new());
        let mut txn_file_cmd = RaftCmdRequest::default();
        txn_file_cmd.set_custom_request(txn_file_builder.build());
        cases.push(("custom-txn-file-ref", build_preprocess_entry(&txn_file_cmd)));

        let mut change_set = ChangeSet::new();
        change_set.set_shard_ver(shard_ver);
        change_set.mut_flush().set_version(base_version + 17);
        let mut engine_meta_builder = CustomBuilder::new();
        engine_meta_builder.set_change_set(&change_set);
        let mut engine_meta_cmd = RaftCmdRequest::default();
        engine_meta_cmd.set_custom_request(engine_meta_builder.build());
        cases.push((
            "custom-engine-meta-flush",
            build_preprocess_entry(&engine_meta_cmd),
        ));

        let mut clear_cs = kvengine::new_change_set(7, shard_ver);
        clear_cs.set_property_key(kvengine::DEL_PREFIXES_KEY.to_string());
        clear_cs.set_property_value(
            kvengine::DeletePrefixes::new_with_keyspace_id(keyspace_id)
                .merge_prefix(&prefix)
                .marshal(),
        );
        clear_cs.mut_destroy_range().set_clear_keyspace(true);
        let mut clear_builder = CustomBuilder::new();
        clear_builder.set_change_set(&clear_cs);
        let mut clear_cmd = RaftCmdRequest::default();
        clear_cmd.set_custom_request(clear_builder.build());
        let mut clear_entry = build_preprocess_entry(&clear_cmd);
        clear_entry.set_index(42);
        cases.push(("custom-engine-meta-clear-keyspace", clear_entry));

        for (name, entry) in cases {
            let (recover_affect_memtable, _) =
                get_affect_memtable_for_recover_entry(&entry, peer_tag, &shard_meta);

            let mut sync_entry = entry.clone();
            let preprocess_cmd = crate::update_entry(&mut sync_entry, merged_store_id);
            let sync_affect_memtable = if sync_entry.get_data().is_empty() {
                AffectMemtable::None
            } else {
                crate::get_affect_memtable(
                    peer_tag,
                    preprocess_cmd.as_ref(),
                    entry.index,
                    Some(&shard_meta),
                )
            };

            let same = match (&recover_affect_memtable, &sync_affect_memtable) {
                (AffectMemtable::None, AffectMemtable::None)
                | (AffectMemtable::Write, AffectMemtable::Write) => true,
                (
                    AffectMemtable::Persist { data_seq: left_seq },
                    AffectMemtable::Persist {
                        data_seq: right_seq,
                    },
                ) => left_seq == right_seq,
                _ => false,
            };
            assert!(
                same,
                "classification mismatch for case: {}, recover: {:?}, sync: {:?}",
                name, recover_affect_memtable, sync_affect_memtable,
            );
        }

        let mut mismatch_cs = ChangeSet::new();
        mismatch_cs.set_shard_ver(shard_ver + 1);
        mismatch_cs.mut_flush().set_version(base_version + 17);
        let mut mismatch_builder = CustomBuilder::new();
        mismatch_builder.set_change_set(&mismatch_cs);
        let mut mismatch_cmd = RaftCmdRequest::default();
        mismatch_cmd.set_custom_request(mismatch_builder.build());
        let mismatch_entry = build_preprocess_entry(&mismatch_cmd);

        let (affect_memtable, _) =
            get_affect_memtable_for_recover_entry(&mismatch_entry, peer_tag, &shard_meta);
        assert!(
            matches!(affect_memtable, AffectMemtable::None),
            "mismatched shard version should be skipped in recover, got: {:?}",
            affect_memtable
        );
    }
}
