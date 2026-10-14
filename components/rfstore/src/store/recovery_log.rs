// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use cloud_encryption::{EncryptionKey, EncryptionState, ToEncryptionState};
use kvengine::{Engine, FilePrepareType, IoType, PrepareOpts, ShardMeta};
use kvenginepb::ChangeSet;
use raft_proto::eraftpb;

use super::{ApplyContext, CustomRaftLog, is_property_change_set};
use crate::store::raft_group_backup::exporting;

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
    exporting::prepare_export_control(&mut change_set, meta, entry.index);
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
