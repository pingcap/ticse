// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use cloud_encryption::{EncryptionKey, EncryptionState, ToEncryptionState};
use kvengine::{Engine, FilePrepareType, IoType, PrepareOpts, ShardMeta};
use kvenginepb::ChangeSet;
use kvproto::metapb;
use raft_proto::eraftpb;
use rfengine::{raft_state_key, region_state_key};

use super::{
    ApplyContext, CustomRaftLog, PeerTag, RaftState, RegionIdVer, is_property_change_set,
    load_raft_truncated_state,
};

pub(super) fn load_region_meta(
    rf_engine: &rfengine::RfEngine,
    store_id: u64,
    peer_id: u64,
    shard_id: u64,
    shard_ver: u64,
) -> (metapb::Region, u64) {
    let tag = PeerTag::new(store_id, RegionIdVer::new(shard_id, shard_ver));
    let get_state_keys = || {
        let mut state_keys = vec![];
        rf_engine.iterate_peer_states(peer_id, false, |key, _| {
            state_keys.push(key.clone());
            true
        });
        state_keys
    };

    let mut region_state = rf_engine
        .load_region_state(peer_id, shard_ver)
        .unwrap_or_else(|| {
            panic!(
                "{} failed to get region state, state key {:?}, state keys {:?}",
                tag,
                region_state_key(shard_ver),
                get_state_keys()
            );
        });
    let region = region_state.take_region();

    let raft_state_key = raft_state_key(shard_ver);
    let raft_state_val = rf_engine
        .get_state(peer_id, &raft_state_key)
        .unwrap_or_else(|| {
            panic!(
                "{} failed to get raft state, state keys {:?}",
                tag,
                get_state_keys()
            );
        });
    let mut raft_state = RaftState::default();
    raft_state.unmarshal(raft_state_val.as_ref());
    (region, raft_state.last_preprocessed_index)
}

pub(super) fn fetch_entries(
    rf_engine: &rfengine::RfEngine,
    tag: &impl std::fmt::Display,
    peer_id: u64,
    low_idx: u64,
    high_idx: u64,
    max_size: Option<usize>,
    entries: &mut Vec<eraftpb::Entry>,
) -> kvengine::Result<()> {
    rf_engine
        .fetch_raft_entries_to(peer_id, low_idx, high_idx, max_size, entries, None)
        .map(|_| ())
        .map_err(|err| {
            let stats = rf_engine.get_peer_stats(peer_id);
            let truncated_state = load_raft_truncated_state(rf_engine, peer_id);
            kvengine::Error::ErrOpen(format!(
                "{} entries unavailable err: {:?}, stats {:?}, truncated_state: {:?}, low: {}, high {}",
                tag, err, stats, truncated_state, low_idx, high_idx
            ))
        })
}

pub(super) fn prepare_txn_file_ref(
    kv: &Engine,
    txn_file_ref: &kvenginepb::TxnFileRef,
    encryption_state: EncryptionState,
) -> kvengine::Result<()> {
    let manager = kv.get_txn_chunk_manager();
    manager.prepare_txn_chunks(
        txn_file_ref.chunk_ids.clone(),
        encryption_state,
        IoType::Other,
    )
}

pub(super) fn recover_change_set(
    ctx: &mut ApplyContext,
    entry: &eraftpb::Entry,
    meta: &ShardMeta,
    encryption_key: Option<&EncryptionKey>,
    custom: &CustomRaftLog<'_>,
    meta_pack_reader: Option<&kvengine::table::tiny_meta::MetaPackReader>,
) -> kvengine::Result<ChangeSet> {
    let mut change_set = custom.get_change_set().unwrap();
    super::export_control::prepare_export_control(&mut change_set, meta, entry.index);
    // Change sets that only set property are applied synchronously by
    // exec_custom_log, other change sets are applied asynchronously.
    if !is_property_change_set(&change_set) {
        change_set.sequence = entry.get_index();
        if meta.ver == change_set.get_shard_ver() && !meta.is_duplicated_change_set(&mut change_set)
        {
            // Recovery has no background region worker, so prepare and apply
            // the change set synchronously.
            let prepared = ctx.engine.prepare_change_set(
                std::mem::take(&mut change_set),
                PrepareOpts {
                    prepare_type: FilePrepareType::from_shard_meta(meta),
                    encryption_state: encryption_key.to_encryption_state(),
                    meta_pack_reader,
                    ..Default::default()
                },
            )?;
            ctx.engine.apply_change_set(&prepared)?;
            change_set = prepared.into_inner();
        }
    }
    Ok(change_set)
}
