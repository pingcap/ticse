// Copyright 2026 PingCAP, Inc.

use std::sync::Arc;

use protobuf::Message;
use tikv_util::thread_group::{GroupProperties, mark_shutdown, set_properties};

use super::*;
use crate::{
    EncryptionState, GLOBAL_SHARD_END_KEY, IdVer, MANUAL_MAJOR_COMPACTION, ShardRange, TERM_KEY,
    UserMeta,
    flush::FlushTask,
    table::{
        InnerKey, OP_PUT, PessimisticAction, TXN_FILE_FORMAT_V2, TxnChunk, TxnChunkBuilder, TxnCtx,
        TxnFile, TxnFileId,
        file::InMemFile,
        memtable::{MemTableImplementation, WriteBatch},
        sstable::BlockCache,
    },
};

#[test]
fn test_normal_flush_debt_covers_real_split_outputs_for_both_memtable_backends() {
    set_properties(Some(GroupProperties::default()));
    for implementation in [
        MemTableImplementation::Arena,
        MemTableImplementation::Crossbeam,
    ] {
        for split_l0 in [false, true] {
            let (engine, _receiver) = crate::test_engine::new_test_engine_opt_with_custom_options(
                false,
                1024,
                "",
                |options| {
                    options.table_builder_options.flush_split_l0 = split_l0;
                    options.table_builder_options.max_table_size = 4096;
                },
            );
            let memtable = CfTable::with_implementation(implementation);
            for cf in 0..NUM_CFS {
                let mut batch = WriteBatch::new();
                for key_id in 0..64 {
                    let key = format!("key-{:04}-{}", key_id, "k".repeat(130));
                    for version in 1..4 {
                        batch.put(
                            InnerKey::from_inner_buf(key.as_bytes()),
                            0,
                            &[],
                            version,
                            &[b'v'; 512],
                        );
                    }
                }
                memtable.get_cf(cf).put_batch(&mut batch, None, cf);
            }
            // Include an already prepared txn file: skiplist bytes do not
            // contain its rows, shared key prefixes, or L0 boundary keys.
            let txn = prepared_flush_debt_txn_file();
            let summary = txn.flush_summary().unwrap().unwrap();
            let memtable = memtable.add_write_cf_txn_files(&[txn]);
            memtable.set_snap_version(SnapVersion::from(8));
            memtable.seal();
            let mut properties = Properties::default();
            properties.mut_keys().push(TERM_KEY.to_owned());
            properties.mut_values().push(7u64.to_le_bytes().to_vec());
            properties
                .mut_keys()
                .push(MANUAL_MAJOR_COMPACTION.to_owned());
            properties.mut_values().push(vec![1]);
            properties.mut_keys().push("not-flushed".to_owned());
            properties.mut_values().push(vec![0xff; 4096]);
            memtable.set_properties(properties);
            let debt = NormalFlushDebt::capture_immutable(&memtable).unwrap();
            let expected = NormalFlushDebt::from_row_bounds(
                memtable.skip_list_entries() as u64 + summary.rows(),
                memtable.skip_list_size() as u64 + summary.full_inner_key_bytes(),
                debt.properties_bytes,
            )
            .unwrap();
            assert_eq!(debt, expected);
            let task = FlushTask {
                id_ver: IdVer::new(1, 1),
                shard_incarnation: 1,
                range: ShardRange::new(&[], GLOBAL_SHARD_END_KEY),
                normal: Some(memtable),
                initial: None,
                encryption_state: EncryptionState::Disabled,
                flush_obligation: None,
            };
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let mut change = runtime.block_on(engine.flush_normal(task)).unwrap();
            let actual_files = if split_l0 {
                assert!(change.get_flush().get_l0_creates().len() > 1);
                change.get_flush().get_l0_creates().len()
            } else {
                assert!(change.get_flush().has_l0_create());
                1
            };
            // Include the largest possible scalar encodings, including the
            // sequence later assigned by Raft, rather than testing only zero.
            change.set_shard_id(u64::MAX);
            change.set_shard_ver(u64::MAX);
            change.set_sequence(u64::MAX);
            change.mut_flush().set_version(u64::MAX);
            change.mut_flush().set_max_ts(u64::MAX);
            let result = NormalFlushResult::capture(&change).unwrap();
            assert!(debt.covers_result(result));
            assert_eq!(actual_files as u64, result.l0_files);
            assert!(debt.properties_bytes < 4096);
        }
    }
    mark_shutdown();
}

fn prepared_flush_debt_txn_file() -> TxnFile {
    let mut builder = TxnChunkBuilder::new(9001, 512, None, TXN_FILE_FORMAT_V2);
    for index in 0..32 {
        let key = format!("txn-{}-{index:04}", "p".repeat(256));
        builder.add_entry(
            InnerKey::from_inner_buf(key.as_bytes()),
            OP_PUT,
            PessimisticAction::SkipCheck,
            &[b'v'; 512],
        );
    }
    let mut data = Vec::new();
    builder.finish(&mut data);
    let chunk = TxnChunk::new(
        Arc::new(InMemFile::new(9001, data.into())),
        BlockCache::None,
        EncryptionState::Disabled,
    )
    .unwrap();
    let txn = TxnFile::new(
        TxnFileId::new(1, 1, 10),
        vec![chunk],
        TxnCtx::new(
            UserMeta::new(10, 20).to_array().to_vec().into(),
            Bytes::new(),
            20,
            InnerKey::from_inner_buf(b""),
            InnerKey::from_inner_buf(GLOBAL_SHARD_END_KEY),
        ),
    )
    .unwrap();
    txn.prepare_flush_summary().unwrap();
    txn
}

#[test]
fn test_normal_flush_debt_rejects_live_and_unprepared_txn_file_generations() {
    let memtable = CfTable::new();
    NormalFlushDebt::capture_immutable(&memtable).unwrap_err();
    let txn = TxnFile::new(
        TxnFileId::new(1, 1, 10),
        vec![],
        TxnCtx::new(
            Bytes::new(),
            Bytes::new(),
            10,
            InnerKey::from_inner_buf(b"a"),
            InnerKey::from_inner_buf(b"z"),
        ),
    )
    .unwrap();
    assert_eq!(txn.size(), 0);
    let memtable = memtable.add_write_cf_txn_files(std::slice::from_ref(&txn));
    memtable.set_snap_version(SnapVersion::from(8));
    memtable.seal();
    let error = NormalFlushDebt::capture_immutable(&memtable).unwrap_err();
    assert!(error.to_string().contains("txn-file row/key summaries"));
    txn.prepare_flush_summary().unwrap();
    let debt = NormalFlushDebt::capture_immutable(&memtable).unwrap();
    assert_eq!(debt.l0_files, 1);
}

#[test]
fn test_normal_flush_debt_empty_control_and_invalid_properties_are_explicit() {
    let memtable = CfTable::new();
    memtable.set_snap_version(SnapVersion::from(8));
    memtable.seal();
    let debt = NormalFlushDebt::capture_immutable(&memtable).unwrap();
    assert!(debt.change_set_bytes > 0);
    assert_eq!(debt.l0_files, 1);
    let mut properties = Properties::default();
    properties.mut_keys().push(TXN_FILE_REF.to_owned());
    properties.mut_values().push(vec![0xff]);
    memtable.set_properties(properties);
    NormalFlushDebt::capture_immutable(&memtable).unwrap_err();
    let mut mismatched = Properties::default();
    mismatched.mut_keys().push(TERM_KEY.to_owned());
    filter_normal_flush_properties(mismatched, SnapVersion::from(8)).unwrap_err();
}

#[test]
fn test_normal_flush_debt_checks_wrappers_large_keys_and_arithmetic_overflow() {
    // Keep this case tight: RFStore appends one fixed-width recovery property
    // after KVEngine quotes an otherwise empty flush. Its encoded size exceeds
    // the old 128-byte wrapper allowance and must fit the current envelope.
    let empty_debt = NormalFlushDebt::from_row_bounds(0, 0, 0).unwrap();
    let mut late_property_change = kvenginepb::ChangeSet::default();
    late_property_change.set_shard_id(u64::MAX);
    late_property_change.set_shard_ver(u64::MAX);
    late_property_change.set_sequence(u64::MAX);
    late_property_change.mut_flush().set_version(u64::MAX);
    late_property_change.mut_flush().set_max_ts(u64::MAX);
    late_property_change
        .mut_flush()
        .mut_properties()
        .mut_keys()
        .push("late-rfstore-property-".repeat(3));
    late_property_change
        .mut_flush()
        .mut_properties()
        .mut_values()
        .push(vec![0xff; 64]);
    let encoded_late_property = late_property_change.write_to_bytes().unwrap().len() as u64;
    assert!(encoded_late_property > 128);
    assert!(encoded_late_property <= empty_debt.change_set_bytes);

    let mut file = kvenginepb::L0Create::default();
    file.set_id(u64::MAX);
    file.set_size(u32::MAX);
    file.set_smallest(vec![b'a'; 255]);
    file.set_biggest(vec![b'z'; 513]);
    assert!(file.write_to_bytes().unwrap().len() as u64 + 6 <= L0_CREATE_WRAPPER_BYTES + 255 + 513);
    let debt = NormalFlushDebt::from_row_bounds(2, 255 + 513, 0).unwrap();
    let mut change = kvenginepb::ChangeSet::default();
    change.set_shard_id(u64::MAX);
    change.set_shard_ver(u64::MAX);
    change.set_sequence(u64::MAX);
    change.mut_flush().set_version(u64::MAX);
    change.mut_flush().set_max_ts(u64::MAX);
    change.mut_flush().mut_l0_creates().push(file);
    assert!(change.write_to_bytes().unwrap().len() as u64 <= debt.change_set_bytes);
    NormalFlushDebt::from_row_bounds(u64::MAX, 0, 0).unwrap_err();
    NormalFlushDebt::from_row_bounds(0, u64::MAX, 0).unwrap_err();
    NormalFlushDebt::from_row_bounds(0, 0, u64::MAX).unwrap_err();
}

#[test]
fn test_normal_flush_result_rejects_invalid_or_oversized_metadata() {
    let debt = NormalFlushDebt::from_row_bounds(0, 0, 0).unwrap();
    let mut no_flush = ChangeSet::new();
    no_flush.set_shard_id(1);
    NormalFlushResult::capture(&no_flush).unwrap_err();

    let mut mismatched = ChangeSet::new();
    mismatched
        .mut_flush()
        .mut_properties()
        .mut_keys()
        .push("k".to_owned());
    NormalFlushResult::capture(&mismatched).unwrap_err();

    let mut oversized = ChangeSet::new();
    oversized
        .mut_flush()
        .mut_properties()
        .mut_keys()
        .push("property".to_owned());
    oversized
        .mut_flush()
        .mut_properties()
        .mut_values()
        .push(vec![0xff; 1024]);
    let result = NormalFlushResult::capture(&oversized).unwrap();
    assert!(!debt.covers_result(result));
}
