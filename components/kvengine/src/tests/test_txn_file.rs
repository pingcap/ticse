// Copyright 2024 PingCAP, Inc.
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
    future::Future,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use anyhow::bail;
use bytes::Bytes;
use cloud_encryption::{EncryptionKey, EncryptionKeyError, EncryptionState, ToEncryptionState};
use collections::HashMap;
use kvenginepb::{TxnFileRef, TxnFileRefs};
use protobuf::Message;
use rstest::rstest;
use tikv_util::Either;
use txn_types::{Lock, LockType, SharedLocks, TimeStamp};

use crate::{
    Error, GLOBAL_SHARD_END_KEY, IoType, LOCK_CF, PendingFileType, TXN_FILE_REF, UserMeta,
    WRITE_CF, WriteBatch,
    dfs::{self, FileType},
    meta::ShardMeta,
    table::{
        InnerKey, OP_CHECK_NOT_EXIST, OP_INSERT, OP_PUT, PessimisticAction, TXN_FILE_FORMAT_V2,
        TxnChunkBuilder, TxnCtx, TxnFile, TxnFileId,
    },
    tests::{
        DEF_BLOCK_SIZE, TABLE_KEY_PREFIX, TestEngine, generate_encryption_key, new_test_engine_opt,
        new_test_engine_without_block_cache, switch_mem_table, try_wait, write_data,
    },
    util::{TxnFileLocks, test_util::KeyBuilder},
};

fn encryption_state_from_test_key(enc_key: Option<&EncryptionKey>) -> EncryptionState {
    enc_key.to_encryption_state()
}

#[test]
fn test_txn_file_conflict_and_constraint_on_cold_write_blocks() {
    use std::sync::Arc;

    use futures::executor::block_on;

    use crate::{
        EXTRA_CF, ShardCf, ShardCfBuilder, ShardDataBuilder,
        table::{
            ChecksumType,
            Error::NotReady,
            NO_COMPRESSION, Value,
            file::InMemFile,
            sstable::{BlockCache, Builder, SsTable},
        },
    };

    let (engine, _tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
    let kb = engine.key_builder();
    let incoming = build_txn_file(&engine, 10, 14, 15, None, |_| OP_INSERT, None);
    let mut builder = Builder::new(8010, 1, NO_COMPRESSION, 0, ChecksumType::Crc32, None);
    // The first write predates the transaction; only the next block conflicts.
    for (i, ts) in [(10, 10), (12, 30)] {
        let encoded = Value::encode_buf(0, &UserMeta::new(ts - 1, ts).to_array(), ts, b"v");
        builder
            .add(
                kb.i_to_inner_key(i).as_ref(),
                &Value::decode(&encoded),
                None,
            )
            .unwrap();
    }
    let mut bytes = vec![];
    builder.finish(0, &mut bytes).unwrap();
    let sst = SsTable::new(
        Arc::new(InMemFile::new_async_only(8010, bytes.into())),
        BlockCache::None,
        EncryptionState::Disabled,
    )
    .unwrap();
    let shard = engine.get_shard(1).unwrap();
    let mut cf = ShardCfBuilder::new(WRITE_CF);
    cf.add_table(sst, 1);
    let mut data = ShardDataBuilder::new(shard.get_data());
    data.set_cfs([cf.build(), ShardCf::new(LOCK_CF), ShardCf::new(EXTRA_CF)]);
    shard.set_data(data.build());
    let snap = shard.new_snap_access();

    assert!(matches!(
        snap.get_txn_file_conflict_write(&incoming),
        Err(NotReady(_))
    ));
    let (key, meta) = block_on(snap.get_txn_file_conflict_write_async(&incoming))
        .unwrap()
        .unwrap();
    assert_eq!(key, kb.i_to_outer_key(12));
    assert_eq!(meta.commit_ts, 30);

    assert!(matches!(
        snap.check_txn_file_constraint(&incoming, 15),
        Err(NotReady(_))
    ));
    let existing = block_on(snap.check_txn_file_constraint_async(&incoming, 15)).unwrap();
    assert_eq!(existing, Some(kb.i_to_outer_key(10)));
}

#[rstest]
#[case::probe_incoming_keys(false)]
#[case::scan_incoming_keys(true)]
fn test_txn_file_conflict_checks_ignore_incoming_flags(#[case] scan_incoming: bool) {
    ::test_util::init_log_for_test();
    let (engine, _tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
    let kb = engine.key_builder();

    let conflict_start_ts = 2000;
    let mut shared_locks = SharedLocks::new();
    shared_locks
        .insert_lock(Lock::new(
            LockType::Lock,
            kb.i_to_outer_key(300),
            1001.into(),
            0,
            None,
            TimeStamp::zero(),
            0,
            TimeStamp::zero(),
        ))
        .unwrap();
    shared_locks
        .insert_lock(Lock::new(
            LockType::Lock,
            kb.i_to_outer_key(300),
            1002.into(),
            0,
            None,
            TimeStamp::zero(),
            0,
            TimeStamp::zero(),
        ))
        .unwrap();

    let mut wb = WriteBatch::new(1);
    wb.put(
        LOCK_CF,
        &kb.i_to_outer_key(300),
        &shared_locks.to_bytes(),
        0,
        &[],
        0,
    );
    wb.put(
        WRITE_CF,
        &kb.i_to_outer_key(300),
        b"v",
        0,
        &UserMeta::new(3000, 3001).to_array(),
        3001,
    );
    write_data(wb, &_tx);

    let chunk_id = 201;
    build_txn_chunk(&engine, 250, 350, chunk_id, |_| u8::MAX, None);
    engine
        .txn_chunk_mgr
        .prepare(chunk_id, EncryptionState::Disabled, IoType::Other)
        .unwrap();
    let chunk = engine.txn_chunk_mgr.get(chunk_id).unwrap();
    let conflict_ctx = TxnCtx::new(
        vec![].into(),
        make_lock_prefix(kb.i_to_outer_key(250), conflict_start_ts).into(),
        conflict_start_ts,
        InnerKey::from_inner_buf(b""),
        InnerKey::from_inner_buf(GLOBAL_SHARD_END_KEY),
    );
    let conflict_txn_file = TxnFile::new(
        TxnFileId::new(1, 1, conflict_start_ts),
        vec![chunk],
        conflict_ctx,
    )
    .unwrap();

    if scan_incoming {
        // Put an unrelated SST in the lock CF so the cost heuristic scans the incoming
        // keys.
        use crate::shard::{ShardCf, ShardCfBuilder, ShardDataBuilder};
        let padding = super::new_table(&engine, 7001, 1000, 6000, 1, false, &mut Vec::new());
        let shard = engine.get_shard(1).unwrap();
        let mut cf = ShardCfBuilder::new(LOCK_CF);
        cf.add_table(padding, 1);
        let mut data = ShardDataBuilder::new(shard.get_data());
        data.set_cfs([
            ShardCf::new(WRITE_CF),
            cf.build(),
            ShardCf::new(crate::EXTRA_CF),
        ]);
        shard.set_data(data.build());
    }
    let snap = engine.get_snap_access(1).unwrap();
    assert_eq!(
        conflict_txn_file.size()
            < engine
                .get_shard(1)
                .unwrap()
                .get_data()
                .get_cf(LOCK_CF)
                .size() as usize,
        scan_incoming
    );
    let (written_key, meta) = snap
        .get_txn_file_conflict_write(&conflict_txn_file)
        .unwrap()
        .unwrap();
    assert_eq!(written_key, kb.i_to_outer_key(300));
    assert_eq!(meta.commit_ts, 3001);
    if scan_incoming {
        // The 50 misses before the shared lock must yield even when all
        // lookups complete synchronously. Resume at the next unvisited key.
        let mut scan = std::pin::pin!(snap.get_txn_file_conflict_lock_async(&conflict_txn_file));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        {
            let _guard = tikv_util::task_reschedule::PollRescheduleContextGuard::new(
                std::time::Instant::now(),
                Duration::ZERO,
            );
            assert!(scan.as_mut().poll(&mut cx).is_pending());
        }
        let (key, _) = futures::executor::block_on(scan).unwrap().unwrap();
        assert_eq!(key, kb.i_to_outer_key(300));
    }
    let (key, lock) = snap
        .get_txn_file_conflict_lock(&conflict_txn_file)
        .unwrap()
        .unwrap();
    assert_eq!(key, kb.i_to_outer_key(300));
    match lock {
        Either::Left(lock) => panic!("unexpected non-shared lock: {:?}", lock),
        Either::Right(shared_locks) => {
            assert!(shared_locks.contains_start_ts(1001.into()));
            assert!(shared_locks.contains_start_ts(1002.into()));
        }
    }
}

#[rstest]
#[case::base(None, true)]
#[case::enc(Some(generate_encryption_key()), true)]
#[case::disable_key_off(None, false)]
#[case::enc_disable_key_off(Some(generate_encryption_key()), false)]
fn test_txn_file(#[case] enc_key: Option<EncryptionKey>, #[case] enable_inner_key_off: bool) {
    ::test_util::init_log_for_test();
    let enc_key = enc_key.as_ref();
    let (engine, tx) = new_test_engine_opt(enable_inner_key_off, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
    let kb = engine.key_builder();

    let build_chunk =
        |start, end, chunk_id| build_txn_chunk(&engine, start, end, chunk_id, |_| OP_PUT, enc_key);
    let check_constraint = |start, end, start_ts, expected: Option<usize>| -> anyhow::Result<()> {
        let op_fn = |i| {
            if i % 4 == 0 {
                OP_INSERT
            } else {
                OP_CHECK_NOT_EXIST
            }
        };
        let already_exist_key =
            check_txn_file_constraint(&engine, start, end, start_ts, op_fn, enc_key);
        let expected = expected.map(|i| kb.i_to_outer_key(i));
        if already_exist_key != expected {
            bail!(
                "check_constraint failed, already_exist_key: {:?}, expected: {:?}",
                already_exist_key,
                expected
            );
        }
        Ok(())
    };
    check_constraint(200, 400, 1000, None).unwrap();

    let chunk_id = 200;
    build_chunk(200, 300, chunk_id);
    let primary = kb.i_to_outer_key(0);
    let mut wb = WriteBatch::new(1);
    let txn_file_refs = make_txn_file_refs(
        1000,
        vec![chunk_id],
        make_lock_prefix(primary.clone(), 200),
        vec![],
    );
    wb.set_property(TXN_FILE_REF, &txn_file_refs);
    engine
        .txn_chunk_mgr
        .prepare(chunk_id, enc_key.to_encryption_state(), IoType::Other)
        .unwrap();
    // prewrite: [200,300), start_ts: 1000
    write_data(wb, &tx);
    verify_lock(&engine, 200, 300, kb);
    check_constraint(200, 400, 1000, None).unwrap();

    // rollback: start_ts: 1000
    let txn_file_refs = make_txn_file_refs(1000, vec![chunk_id], vec![], make_user_meta(1000, 0));
    let mut wb = WriteBatch::new(1);
    wb.set_property(TXN_FILE_REF, &txn_file_refs);
    write_data(wb, &tx);
    let shard = engine.get_shard(1).unwrap();
    assert!(shard.get_property(TXN_FILE_REF).unwrap().is_empty());
    assert!(shard.get_txn_chunks().is_empty());
    check_constraint(200, 400, 1000, None).unwrap();

    // concurrent txn files.
    let txn1_chunk_id = 201;
    build_chunk(200, 300, txn1_chunk_id);
    let txn1_start_ts = 1003;
    let txn1_lock = make_txn_file_refs(
        txn1_start_ts,
        vec![txn1_chunk_id],
        make_lock_prefix(primary.clone(), txn1_start_ts),
        vec![],
    );
    let mut wb = WriteBatch::new(1);
    wb.set_property(TXN_FILE_REF, &txn1_lock);
    engine
        .txn_chunk_mgr
        .prepare_txn_chunks(
            vec![txn1_chunk_id],
            encryption_state_from_test_key(enc_key),
            IoType::Other,
        )
        .unwrap();
    // prewrite: [200, 300), start_ts: 1003
    write_data(wb, &tx);
    let txn2_chunk_id = 202;
    build_chunk(300, 400, txn2_chunk_id);
    let txn2_start_ts = 1004;
    let txn2_lock = make_txn_file_refs(
        txn2_start_ts,
        vec![txn2_chunk_id],
        make_lock_prefix(primary.clone(), txn2_start_ts),
        vec![],
    );
    let mut wb = WriteBatch::new(1);
    wb.set_property(TXN_FILE_REF, &txn2_lock);
    engine
        .txn_chunk_mgr
        .prepare_txn_chunks(
            vec![txn2_chunk_id],
            encryption_state_from_test_key(enc_key),
            IoType::Other,
        )
        .unwrap();
    // prewrite: [300, 400): start_ts: 1004
    write_data(wb, &tx);
    verify_lock(&engine, 200, 400, kb);

    let txn1_commit = make_txn_file_refs(
        txn1_start_ts,
        vec![txn1_chunk_id],
        vec![],
        make_user_meta(txn1_start_ts, txn1_start_ts + 2),
    );
    let mut wb = WriteBatch::new(1);
    wb.set_property(TXN_FILE_REF, &txn1_commit);
    // commit: [200, 300), 1003 -> 1005
    write_data(wb, &tx);
    verify_write(&engine, 200, 300, kb);
    verify_lock(&engine, 300, 400, kb);
    for (start, end, start_ts, expected) in [
        (250, 400, 1004, None),
        (100, 400, 1006, Some(200)),
        (250, 350, 1006, Some(250)),
        (300, 400, 1006, None),
    ] {
        check_constraint(start, end, start_ts, expected).unwrap();
    }

    let conflict_chunk_id = 203;
    let conflict_start_ts = 999;
    build_chunk(250, 350, conflict_chunk_id);
    engine
        .txn_chunk_mgr
        .prepare(
            conflict_chunk_id,
            enc_key.to_encryption_state(),
            IoType::Other,
        )
        .unwrap();
    let conflict_chunk = engine.txn_chunk_mgr.get(conflict_chunk_id).unwrap();
    let lower_bound = InnerKey::from_inner_buf(b"");
    let upper_bound = InnerKey::from_inner_buf(GLOBAL_SHARD_END_KEY);
    let conflict_ctx = TxnCtx::new(
        vec![].into(),
        make_lock_prefix(primary.clone(), conflict_start_ts).into(),
        conflict_start_ts,
        lower_bound,
        upper_bound,
    );
    let conflict_txn_file = TxnFile::new(
        TxnFileId::new(1, 1, conflict_start_ts),
        vec![conflict_chunk],
        conflict_ctx.clone(),
    )
    .unwrap();
    let snap = engine.get_snap_access(1).unwrap();
    let (key, um) = snap
        .get_txn_file_conflict_write(&conflict_txn_file)
        .unwrap()
        .unwrap();
    assert_eq!(key, kb.i_to_outer_key(250));
    assert_eq!(um.start_ts, txn1_start_ts);
    let (key, lock) = snap
        .get_txn_file_conflict_lock(&conflict_txn_file)
        .unwrap()
        .unwrap();
    assert_eq!(key, kb.i_to_outer_key(300));
    match lock {
        Either::Left(lock) => assert_eq!(lock.ts.into_inner(), txn2_start_ts),
        Either::Right(shared_locks) => panic!("unexpected shared locks: {:?}", shared_locks),
    }

    let empty_txn_file = TxnFile::new(
        TxnFileId::new(1, 1, conflict_start_ts),
        vec![],
        conflict_ctx,
    )
    .unwrap();
    assert!(
        snap.get_txn_file_conflict_write(&empty_txn_file)
            .unwrap()
            .is_none()
    );
    assert!(
        snap.get_txn_file_conflict_lock(&empty_txn_file)
            .unwrap()
            .is_none()
    );

    verify_write(&engine, 200, 300, kb);
    verify_lock(&engine, 300, 400, kb);

    let txn2_commit = make_txn_file_refs(
        txn2_start_ts,
        vec![txn2_chunk_id],
        vec![],
        make_user_meta(txn2_start_ts, txn2_start_ts + 2),
    );
    let mut wb = WriteBatch::new(1);
    wb.set_property(TXN_FILE_REF, &txn2_commit);
    // commit: [300, 400), 1004 -> 1006
    write_data(wb, &tx);
    verify_write(&engine, 200, 400, kb);
    for (start, end, start_ts, expected) in [
        (250, 400, 1004, None),
        (100, 400, 1006, Some(200)),
        (250, 350, 1006, Some(250)),
        (300, 400, 1005, None),
        (300, 400, 1007, Some(300)),
    ] {
        check_constraint(start, end, start_ts, expected).unwrap();
    }

    // Test for get_txn_file_conflict_write
    {
        let snap = engine.get_snap_access(1).unwrap();

        let conflict_chunk_id = 204;
        build_chunk(250, 350, conflict_chunk_id);
        engine
            .txn_chunk_mgr
            .prepare(
                conflict_chunk_id,
                enc_key.to_encryption_state(),
                IoType::Other,
            )
            .unwrap();
        let conflict_chunk = engine.txn_chunk_mgr.get(conflict_chunk_id).unwrap();
        let lower_bound = InnerKey::from_inner_buf(b"");
        let upper_bound = InnerKey::from_inner_buf(GLOBAL_SHARD_END_KEY);

        let cases = [
            // start_ts, Option<(conflict key, conflict start_ts, conflict commit_ts)
            (1000, Some((250, txn1_start_ts, txn1_start_ts + 2))),
            (1005, Some((300, txn2_start_ts, txn2_start_ts + 2))),
            (1007, None),
        ];

        for (conflict_start_ts, expected) in cases {
            let conflict_ctx = TxnCtx::new(
                vec![].into(),
                make_lock_prefix(primary.clone(), conflict_start_ts).into(),
                conflict_start_ts,
                lower_bound,
                upper_bound,
            );
            let conflict_txn_file = TxnFile::new(
                TxnFileId::new(1, 1, conflict_start_ts),
                vec![conflict_chunk.clone()],
                conflict_ctx.clone(),
            )
            .unwrap();
            match snap
                .get_txn_file_conflict_write(&conflict_txn_file)
                .unwrap()
            {
                Some((key, um)) => {
                    let (conflict_key, conflict_start_ts, conflict_commit_ts) = expected.unwrap();
                    assert_eq!(key, kb.i_to_outer_key(conflict_key));
                    assert_eq!(um.start_ts, conflict_start_ts);
                    assert_eq!(um.commit_ts, conflict_commit_ts);
                }
                None => {
                    assert!(expected.is_none());
                }
            }
        }
    }
}

#[rstest]
#[case::base(None, true)]
#[case::enc(Some(generate_encryption_key()), true)]
#[case::disable_key_off(None, false)]
#[case::enc_disable_key_off(Some(generate_encryption_key()), false)]
fn test_txn_file_multiple(
    #[case] enc_key: Option<EncryptionKey>,
    #[case] enable_inner_key_off: bool,
) {
    ::test_util::init_log_for_test();
    let enc_key = enc_key.as_ref();
    let (engine, tx) = new_test_engine_opt(enable_inner_key_off, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
    let kb = engine.key_builder();

    let chunks_id: Vec<u64> = (100..500).step_by(10).collect();
    let primary = kb.i_to_outer_key(0);
    let start_ts = 2000;
    for &chunk_id in &chunks_id {
        let start = chunk_id as usize;
        build_txn_chunk(&engine, start, start + 10, chunk_id, |_| OP_PUT, enc_key);
    }
    let mut wb = WriteBatch::new(1);
    let txn_file_refs = make_txn_file_refs(
        start_ts,
        chunks_id.clone(),
        make_lock_prefix(primary, start_ts),
        vec![],
    );
    wb.set_property(TXN_FILE_REF, &txn_file_refs);
    engine
        .txn_chunk_mgr
        .prepare_txn_chunks(
            chunks_id.clone(),
            encryption_state_from_test_key(enc_key),
            IoType::Other,
        )
        .unwrap();
    write_data(wb, &tx);
    verify_lock(&engine, 100, 500, kb);

    let txn4_commit = make_txn_file_refs(
        start_ts,
        chunks_id,
        vec![],
        make_user_meta(start_ts, start_ts + 2),
    );
    let mut wb = WriteBatch::new(1);
    wb.set_property(TXN_FILE_REF, &txn4_commit);
    write_data(wb, &tx);
    verify_write(&engine, 100, 500, kb);
}

#[rstest]
#[case::base(None, true)]
#[case::enc(Some(generate_encryption_key()), true)]
#[case::disable_key_off(None, false)]
#[case::enc_disable_key_off(Some(generate_encryption_key()), false)]
fn test_write_txn_file_ref_uses_attached_prepared_file(
    #[case] enc_key: Option<EncryptionKey>,
    #[case] enable_inner_key_off: bool,
) {
    ::test_util::init_log_for_test();
    let enc_key = enc_key.as_ref();
    let (engine, _tx) = new_test_engine_opt(enable_inner_key_off, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
    let kb = engine.key_builder();
    let start_ts = 4_001;
    let chunk_id = 40_001;
    let mut wb = build_attached_prewrite_wb(&engine, chunk_id, start_ts, 200, 300, enc_key);
    wb.set_sequence(1);

    engine.write(&mut wb, b"");
    verify_lock(&engine, 200, 300, kb);
}

#[rstest]
#[case::base(None, true)]
#[case::enc(Some(generate_encryption_key()), true)]
#[case::disable_key_off(None, false)]
#[case::enc_disable_key_off(Some(generate_encryption_key()), false)]
fn test_attached_txn_file_rebased_to_final_snap_version(
    #[case] enc_key: Option<EncryptionKey>,
    #[case] enable_inner_key_off: bool,
) {
    ::test_util::init_log_for_test();
    let enc_key = enc_key.as_ref();
    let (engine, _tx) = new_test_engine_opt(enable_inner_key_off, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
    let start_ts = 4_101;
    let chunk_id = 40_101;
    let expected_sequence = 7;
    let expected_version = engine.get_shard(1).unwrap().get_base_version() + expected_sequence;
    let mut wb = build_attached_prewrite_wb(&engine, chunk_id, start_ts, 200, 300, enc_key);
    wb.set_sequence(expected_sequence);

    engine.write(&mut wb, b"");
    let snap = engine.get_snap_access(1).unwrap();
    let lock_txn_file = snap.get_lock_txn_file(start_ts).unwrap();
    assert_eq!(lock_txn_file.version(), expected_version);
}

#[test]
fn test_write_checked_keeps_pending_txn_files_on_encryption_error() {
    ::test_util::init_log_for_test();
    let (engine, _tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
    let sequence = 9;
    let start_ts = 4_201;
    let chunk_id = 40_201;
    let mut wb = build_attached_prewrite_wb(&engine, chunk_id, start_ts, 200, 300, None);
    wb.set_sequence(sequence);
    engine.track_unapplied_pending_files_txn_file(
        1,
        sequence,
        PendingFileType::TxnFile,
        vec![chunk_id],
    );

    let shard = engine.get_shard(1).unwrap();
    shard.set_encryption_state(EncryptionState::from_error(
        None,
        EncryptionKeyError::MasterKeyUnavailable("test kms outage".to_owned()),
    ));

    let err = engine.write_checked(&mut wb, b"").unwrap_err();
    assert!(matches!(err, Error::EncryptionKeyUnavailable(_)));
    assert!(shard.get_unapplied_pending_files().contains(&chunk_id));

    shard.set_encryption_state(EncryptionState::Disabled);
    engine.write_checked(&mut wb, b"").unwrap();
    assert!(!shard.get_unapplied_pending_files().contains(&chunk_id));
}

#[test]
#[should_panic(expected = "unable to get shard")]
fn test_write_checked_panics_on_missing_shard() {
    ::test_util::init_log_for_test();
    let (engine, _tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
    let mut wb = WriteBatch::new(999);

    let _ = engine.write_checked(&mut wb, b"");
}

#[test]
fn test_pessimistic_lock_cleanup_happens_in_commit_phase() {
    ::test_util::init_log_for_test();
    let (engine, tx) = new_test_engine_opt(true, DEF_BLOCK_SIZE, TABLE_KEY_PREFIX);
    let kb = engine.key_builder();
    let key = kb.i_to_outer_key(1);
    let primary = kb.i_to_outer_key(1);
    let start_ts = 1000;
    let for_update_ts = 1001;

    let pessimistic_lock = txn_types::Lock::new(
        txn_types::LockType::Pessimistic,
        primary.clone(),
        start_ts.into(),
        3000,
        None,
        for_update_ts.into(),
        1,
        txn_types::TimeStamp::zero(),
    )
    .to_bytes();
    let mut wb = WriteBatch::new(1);
    wb.put(LOCK_CF, &key, &pessimistic_lock, 0, &[], 0);
    write_data(wb, &tx);

    // Move the pessimistic lock into an older memtable so cleanup later writes
    // a tombstone instead of removing the key from the current writable
    // skiplist in place.
    switch_mem_table(&tx);

    let chunk_id = 300;
    build_txn_chunk(&engine, 1, 2, chunk_id, |_| OP_PUT, None);
    engine
        .txn_chunk_mgr
        .prepare(chunk_id, EncryptionState::Disabled, IoType::Other)
        .unwrap();

    let mut wb = WriteBatch::new(1);
    wb.set_property(
        TXN_FILE_REF,
        &make_txn_file_refs(
            start_ts,
            vec![chunk_id],
            make_lock_prefix_with_for_update_ts(primary, start_ts, for_update_ts),
            vec![],
        ),
    );
    write_data(wb, &tx);

    let snap = engine.get_snap_access(1).unwrap();
    let item = snap.get(LOCK_CF, &key, 0).unwrap();
    let lock = txn_types::parse_non_shared_lock(item.get_value()).unwrap();
    assert!(lock.is_txn_file);
    assert_eq!(lock.lock_type, txn_types::LockType::Put);
    assert_eq!(lock.for_update_ts, for_update_ts.into());
    assert_eq!(lock.short_value.unwrap(), kb.i_to_key(1).as_slice());
    assert!(snap.get_lock_txn_file(start_ts).is_some());

    let mut iter = snap.new_iterator(LOCK_CF, false, false, None, false);
    iter.rewind().unwrap();
    assert!(iter.valid());
    let lock = txn_types::parse_non_shared_lock(iter.val().unwrap()).unwrap();
    assert!(lock.is_txn_file);
    assert_eq!(lock.short_value.unwrap(), kb.i_to_key(1).as_slice());
    iter.next().unwrap();
    assert!(!iter.valid());

    let commit_ts = start_ts + 2;
    let mut wb = WriteBatch::new(1);
    wb.delete(LOCK_CF, &key, 0);
    wb.set_property(
        TXN_FILE_REF,
        &make_txn_file_refs(
            start_ts,
            vec![chunk_id],
            vec![],
            make_user_meta(start_ts, commit_ts),
        ),
    );
    write_data(wb, &tx);

    let snap = engine.get_snap_access(1).unwrap();
    let item = snap.get(LOCK_CF, &key, 0).unwrap();
    assert!(item.is_value_empty());
    assert!(snap.get_lock_txn_file(start_ts).is_none());
    verify_write(&engine, 1, 2, kb);

    let mut iter = snap.new_iterator(LOCK_CF, false, false, None, false);
    iter.rewind().unwrap();
    assert!(!iter.valid());
}

/// GC must keep a transaction chunk file while the snapshot of a long scan can
/// still read it, even if the memtable was flushed and the chunk is older than
/// the GC timeout.
#[test]
fn test_snapshot_reads_txn_file_after_flush_and_gc() {
    ::test_util::init_log_for_test();
    let (engine, tx) = new_test_engine_without_block_cache();
    let kb = engine.key_builder();
    let shard = engine.get_shard(1).unwrap();
    let (start_ts, commit_ts) = (1000, 1002);
    let chunk_id = 200;

    // Commit a transaction file and take the snapshot of a scan.
    let wb = build_attached_prewrite_wb(&engine, chunk_id, start_ts, 200, 300, None);
    write_data(wb, &tx);
    let mut wb = WriteBatch::new(1);
    let user_meta = make_user_meta(start_ts, commit_ts);
    let commit = make_txn_file_refs(start_ts, vec![chunk_id], vec![], user_meta);
    wb.set_property(TXN_FILE_REF, &commit);
    write_data(wb, &tx);
    let snap = engine.get_snap_access(1).unwrap();

    // Flush the memtable, so that the shard no longer refers to the chunk.
    assert_eq!(shard.get_txn_chunks().len(), 1);
    switch_mem_table(&tx);
    assert!(try_wait(|| shard.get_txn_chunks().is_empty(), 10));

    // Run GC as if the chunk had passed the timeout. Only the snapshot keeps it.
    let gc = || {
        engine
            .txn_chunk_mgr
            .gc_chunk_file(chunk_id, Duration::ZERO, 1)
    };
    let removed = gc();
    let mut it = snap.new_iterator(WRITE_CF, false, false, None, false);
    it.rewind().unwrap();
    for i in 200..300 {
        assert!(it.valid());
        assert_eq!(it.val().unwrap(), kb.i_to_key(i).as_slice());
        it.next().unwrap();
    }
    assert!(!it.valid());
    assert!(!removed, "GC removed a chunk file in use");

    // The file is garbage once the snapshot is gone. Another flush makes the engine
    // release the old memtable.
    drop(it);
    drop(snap);
    let mut wb = WriteBatch::new(1);
    wb.put(WRITE_CF, &kb.i_to_outer_key(1), b"v", 0, &[], 2000);
    write_data(wb, &tx);
    switch_mem_table(&tx);
    assert!(try_wait(gc, 10), "GC kept an unused chunk file");
}

pub(crate) fn build_txn_chunk<OpF: Fn(usize) -> u8>(
    engine: &TestEngine,
    start: usize,
    end: usize,
    id: u64,
    op_fn: OpF,
    enc_key: Option<&EncryptionKey>,
) {
    let kb = engine.key_builder();
    let mut chunk_builder = TxnChunkBuilder::new(id, 64, enc_key.cloned(), TXN_FILE_FORMAT_V2);
    for i in start..end {
        let key = kb.i_to_key(i);
        chunk_builder
            .add_entry(
                InnerKey::from_outer_key(&key),
                op_fn(i),
                PessimisticAction::SkipCheck,
                &key,
            )
            .unwrap();
    }
    let mut buf = vec![];
    chunk_builder.finish(&mut buf).unwrap();
    let runtime = engine.fs.get_runtime();
    let fs = engine.fs.clone();
    let opts = dfs::Options::default().with_type(FileType::TxnChunk);
    runtime.block_on(fs.create(id, buf.into(), opts)).unwrap();
}

fn build_txn_file<OpF: Fn(usize) -> u8>(
    engine: &TestEngine,
    start: usize,
    end: usize,
    start_ts: u64,
    commit_ts: Option<u64>, // None for prewrite, Some(commit_ts) for commit, Some(0) for rollback
    op_fn: OpF,
    enc_key: Option<&EncryptionKey>,
) -> TxnFile {
    static CHUNK_ID: AtomicU64 = AtomicU64::new(1_000_000);

    let chunk_id = CHUNK_ID.fetch_add(1, Ordering::Relaxed);
    build_txn_chunk(engine, start, end, chunk_id, op_fn, enc_key);
    engine
        .txn_chunk_mgr
        .prepare(chunk_id, enc_key.to_encryption_state(), IoType::Other)
        .unwrap();
    let chunk = engine.txn_chunk_mgr.get(chunk_id).unwrap();
    let lower_bound = InnerKey::from_inner_buf(b"");
    let upper_bound = InnerKey::from_inner_buf(GLOBAL_SHARD_END_KEY);

    let um = if let Some(commit_ts) = commit_ts {
        UserMeta::new(start_ts, commit_ts).to_array().to_vec()
    } else {
        vec![]
    };
    let ctx = TxnCtx::new(
        um.into(),
        make_lock_prefix(engine.key_builder().i_to_outer_key(start), start_ts).into(),
        start_ts,
        lower_bound,
        upper_bound,
    );
    TxnFile::new(TxnFileId::new(1, 1, start_ts), vec![chunk], ctx).unwrap()
}

fn build_attached_prewrite_wb(
    engine: &TestEngine,
    chunk_id: u64,
    start_ts: u64,
    start: usize,
    end: usize,
    enc_key: Option<&EncryptionKey>,
) -> WriteBatch {
    build_txn_chunk(engine, start, end, chunk_id, |_| OP_PUT, enc_key);
    engine
        .txn_chunk_mgr
        .prepare(chunk_id, enc_key.to_encryption_state(), IoType::Other)
        .unwrap();
    let chunk = engine.txn_chunk_mgr.get(chunk_id).unwrap();
    let lock_prefix = make_lock_prefix(engine.key_builder().i_to_outer_key(0), start_ts);
    let txn_file_refs = make_txn_file_refs(start_ts, vec![chunk_id], lock_prefix, vec![]);
    let mut txn_file_refs_pb = TxnFileRefs::new();
    txn_file_refs_pb.merge_from_bytes(&txn_file_refs).unwrap();
    let txn_file_ref = txn_file_refs_pb.get_txn_file_refs().first().unwrap();
    let txn_file = TxnFile::new(
        TxnFileId::new(1, 1, start_ts),
        vec![chunk],
        TxnCtx::from_txn_file_ref(txn_file_ref),
    )
    .unwrap();

    let mut wb = WriteBatch::new(1);
    wb.set_prepared_txn_file(txn_file);
    wb.set_property(TXN_FILE_REF, &txn_file_refs);
    wb
}

pub(crate) fn make_txn_file_refs(
    start_ts: u64,
    chunks_id: Vec<u64>,
    lock_prefix: Vec<u8>,
    user_meta: Vec<u8>,
) -> Vec<u8> {
    let mut txn_file_ref = TxnFileRef::new();
    txn_file_ref.set_chunk_ids(chunks_id);
    txn_file_ref.set_shard_ver(1);
    txn_file_ref.set_start_ts(start_ts);
    if !lock_prefix.is_empty() {
        txn_file_ref.set_lock_val_prefix(lock_prefix);
    }
    if !user_meta.is_empty() {
        txn_file_ref.set_user_meta(user_meta);
    }
    txn_file_ref.set_inner_lower_bound(vec![]);
    txn_file_ref.set_inner_upper_bound(GLOBAL_SHARD_END_KEY.to_vec());
    let mut txn_file_refs = TxnFileRefs::new();
    txn_file_refs.mut_txn_file_refs().push(txn_file_ref);
    txn_file_refs.write_to_bytes().unwrap()
}

pub(crate) fn make_lock_prefix(primary: Vec<u8>, start_ts: u64) -> Vec<u8> {
    make_lock_prefix_with_for_update_ts(primary, start_ts, 0)
}

fn make_lock_prefix_with_ttl(
    primary: Vec<u8>,
    start_ts: u64,
    ttl: u64,
    min_commit_ts: u64,
) -> Vec<u8> {
    make_lock_prefix_with_ttl_and_for_update_ts(primary, start_ts, ttl, min_commit_ts, 0)
}

fn make_lock_prefix_with_for_update_ts(
    primary: Vec<u8>,
    start_ts: u64,
    for_update_ts: u64,
) -> Vec<u8> {
    make_lock_prefix_with_ttl_and_for_update_ts(
        primary,
        start_ts,
        3000,
        start_ts + 1,
        for_update_ts,
    )
}

fn make_lock_prefix_with_ttl_and_for_update_ts(
    primary: Vec<u8>,
    start_ts: u64,
    ttl: u64,
    min_commit_ts: u64,
    for_update_ts: u64,
) -> Vec<u8> {
    let mut lock = txn_types::Lock::new(
        txn_types::LockType::Put,
        primary,
        start_ts.into(),
        ttl,
        None,
        for_update_ts.into(),
        100,
        min_commit_ts.into(),
    );
    lock.is_txn_file = true;
    lock.to_bytes()
}

fn make_locked_txn_file_ref(start_ts: u64, lock_prefix: Vec<u8>) -> TxnFileRef {
    let mut txn_file_ref = TxnFileRef::new();
    txn_file_ref.set_start_ts(start_ts);
    txn_file_ref.set_lock_val_prefix(lock_prefix);
    txn_file_ref
}

#[test]
fn test_txn_file_locks_reconstruct_lock_infos() {
    ::test_util::init_log_for_test();
    let raw_key = b"target-key".to_vec();
    let mut inner = HashMap::default();
    inner.insert(
        100,
        Bytes::from(make_lock_prefix(b"primary-a".to_vec(), 100)),
    );
    inner.insert(
        200,
        Bytes::from(make_lock_prefix(b"primary-b".to_vec(), 200)),
    );
    let locks = TxnFileLocks::new(inner);

    let mut lock_infos = locks.get_lock_infos(&raw_key).unwrap();
    lock_infos.sort_by_key(|lock| lock.get_lock_version());
    assert_eq!(lock_infos.len(), 2);
    assert_eq!(lock_infos[0].get_lock_version(), 100);
    assert_eq!(lock_infos[0].get_key(), raw_key.as_slice());
    assert_eq!(lock_infos[0].get_primary_lock(), b"primary-a");
    assert!(lock_infos[0].get_is_txn_file());
    assert_eq!(lock_infos[1].get_lock_version(), 200);
    assert_eq!(lock_infos[1].get_primary_lock(), b"primary-b");
    assert!(lock_infos[1].get_is_txn_file());

    let selected = locks.get_lock_infos_by_start_tss(&raw_key, [200]).unwrap();
    assert_eq!(selected.len(), 1);
    assert_eq!(selected[0].get_lock_version(), 200);
    assert_eq!(selected[0].get_primary_lock(), b"primary-b");

    let key_errors = locks.get_key_errors(&raw_key).unwrap();
    assert_eq!(key_errors.len(), 2);
    assert!(key_errors.iter().all(|err| err.has_locked()));
    locks
        .get_lock_infos_by_start_tss(&raw_key, [300])
        .unwrap_err();
}

#[test]
fn test_txn_file_locks_insert_replaces_lock_val_prefix() {
    ::test_util::init_log_for_test();

    let start_ts = 100;
    let original = make_lock_prefix_with_ttl(b"primary".to_vec(), start_ts, 200, start_ts + 1);
    let refreshed = make_lock_prefix_with_ttl(b"primary".to_vec(), start_ts, 20_000, start_ts + 50);

    let mut locks = TxnFileLocks::default();
    locks.insert(10, start_ts, &original);
    locks.insert(11, start_ts, &refreshed);

    assert_eq!(locks.seq(), 11);
    assert_eq!(locks.len(), 1);
    assert_eq!(
        locks.get_locks().get(&start_ts).unwrap().as_ref(),
        refreshed.as_slice()
    );

    let lock_info = locks
        .get_lock_infos_by_start_tss(b"target-key", [start_ts])
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(lock_info.get_lock_ttl(), 20_000);
    assert_eq!(lock_info.get_min_commit_ts(), start_ts + 50);
}

#[test]
fn test_shard_meta_merge_txn_file_ref_replaces_lock_val_prefix() {
    ::test_util::init_log_for_test();

    let start_ts = 100;
    let original = make_lock_prefix_with_ttl(b"primary".to_vec(), start_ts, 200, start_ts + 1);
    let refreshed = make_lock_prefix_with_ttl(b"primary".to_vec(), start_ts, 20_000, start_ts + 50);

    let mut meta = ShardMeta::default();
    meta.merge_txn_file_ref(&make_locked_txn_file_ref(start_ts, original), 10);
    meta.merge_txn_file_ref(&make_locked_txn_file_ref(start_ts, refreshed), 11);

    let lock_info = meta
        .txn_file_locks()
        .get_lock_infos_by_start_tss(b"target-key", [start_ts])
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(lock_info.get_lock_ttl(), 20_000);
    assert_eq!(lock_info.get_min_commit_ts(), start_ts + 50);

    let rollback = make_txn_file_refs(start_ts, vec![], vec![], make_user_meta(start_ts, 0));
    let rollback_ref = {
        let mut refs = TxnFileRefs::new();
        refs.merge_from_bytes(&rollback).unwrap();
        refs.take_txn_file_refs().into_iter().next().unwrap()
    };
    meta.merge_txn_file_ref(&rollback_ref, 12);
    assert!(!meta.has_txn_file_locks());
}

fn check_txn_file_constraint<F: Fn(usize) -> u8>(
    engine: &TestEngine,
    start: usize,
    end: usize,
    start_ts: u64,
    op_fn: F,
    enc_key: Option<&EncryptionKey>,
) -> Option<Vec<u8> /* already_exist_key */> {
    let txn_file = build_txn_file(engine, start, end, start_ts, None, op_fn, enc_key);
    let snap = engine.get_snap_access(1).unwrap();
    snap.check_txn_file_constraint(&txn_file, start_ts).unwrap()
}

fn make_user_meta(start_ts: u64, commit_ts: u64) -> Vec<u8> {
    UserMeta::new(start_ts, commit_ts).to_array().to_vec()
}

fn verify_lock(engine: &TestEngine, start: usize, end: usize, kb: &KeyBuilder) {
    let snap = engine.get_snap_access(1).unwrap();
    for i in start..end {
        let key = kb.i_to_outer_key(i);
        let val = kb.i_to_key(i);
        let item = snap.get(LOCK_CF, &key, 0).unwrap();
        assert!(item.is_valid());
        let lock = txn_types::parse_non_shared_lock(item.get_value()).unwrap();
        assert_eq!(lock.primary, kb.i_to_outer_key(0));
        assert!(lock.is_txn_file);
        assert_eq!(lock.short_value.unwrap(), val.as_slice());
    }
    let mut it = snap.new_iterator(LOCK_CF, false, false, None, false);
    it.rewind().unwrap();
    let mut i = start;
    while it.valid() {
        let lock = txn_types::parse_non_shared_lock(it.val().unwrap()).unwrap();
        let val = kb.i_to_key(i);
        assert_eq!(lock.short_value.unwrap(), val.as_slice());
        it.next().unwrap();
        i += 1;
    }
    assert_eq!(i, end);
}

fn verify_write(engine: &TestEngine, start: usize, end: usize, kb: &KeyBuilder) {
    let snap = engine.get_snap_access(1).unwrap();
    for i in start..end {
        let key = kb.i_to_outer_key(i);
        let val = kb.i_to_key(i);
        let item = snap.get(WRITE_CF, &key, u64::MAX).unwrap();
        assert_eq!(item.get_value(), val.as_slice());
    }
    let mut it = snap.new_iterator(WRITE_CF, false, false, None, false);
    it.rewind().unwrap();
    let mut i = start;
    while it.valid() {
        let val = kb.i_to_key(i);
        assert_eq!(it.val().unwrap(), val.as_slice());
        it.next().unwrap();
        i += 1;
    }
    assert_eq!(i, end);
}
