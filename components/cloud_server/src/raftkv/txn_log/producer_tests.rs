// Copyright 2026 PingCAP, Inc.

//! Check real CSE producer output through encoding and apply.

use concurrency_manager::ConcurrencyManager;
use engine_traits::{CF_DEFAULT, CF_LOCK, CF_WRITE};
use kvproto::kvrpcpb::{AssertionLevel, Context, ExtraOp};
use tikv::storage::{
    Statistics,
    lock_manager::MockLockManager,
    mvcc::SnapshotReader,
    txn::{commands::*, txn_status_cache::TxnStatusCache},
};
use tikv_kv::{Engine, Modify, WriteData};
use txn_types::{Key, Mutation, WriteRef, WriteType};

use crate::mock_kv_engine::TestKvEngine;

fn run(engine: &mut TestKvEngine, command: Command) -> WriteData {
    let snapshot = engine.snapshot(Default::default()).unwrap();
    let mut statistics = Statistics::default();
    let lock_mgr = MockLockManager::new();
    let cache = TxnStatusCache::new(1 << 20);
    let context = WriteContext {
        lock_mgr: &lock_mgr,
        concurrency_manager: ConcurrencyManager::new(1.into()),
        extra_op: ExtraOp::Noop,
        extra_cf_scan_mode: Default::default(),
        statistics: &mut statistics,
        async_apply_prewrite: false,
        txn_status_cache: &cache,
    };
    let result = match command {
        Command::Prewrite(c) => c.process_write(snapshot, context),
        Command::Commit(c) => c.process_write(snapshot, context),
        Command::Rollback(c) => c.process_write(snapshot, context),
        Command::CheckTxnStatus(c) => c.process_write(snapshot, context),
        Command::ResolveLockLite(c) => c.process_write(snapshot, context),
        _ => unreachable!(),
    }
    .unwrap();
    let data = result.to_be_write;
    assert!(!data.modifies.is_empty());
    engine
        .write(
            &Context::default(),
            WriteData::new(data.modifies.clone(), data.extra.clone(), None),
        )
        .unwrap();
    data
}

fn prewrite(key: &Key, value: &[u8]) -> Command {
    Prewrite::new(
        vec![Mutation::make_put(key.clone(), value.to_vec())],
        key.to_raw().unwrap(),
        10.into(),
        3000,
        false,
        1,
        11.into(),
        0.into(),
        None,
        false,
        AssertionLevel::Off,
        vec![],
        Context::default(),
    )
    .cmd
}

fn finish(key: &Key, start: u64, mode: usize) -> Command {
    match mode {
        0 => {
            Commit::new(
                vec![key.clone()],
                start.into(),
                30.into(),
                false,
                false,
                Context::default(),
            )
            .cmd
        }
        1 => Rollback::new(vec![key.clone()], start.into(), false, Context::default()).cmd,
        2 => {
            ResolveLockLite::new(
                start.into(),
                0.into(),
                vec![key.clone()],
                false,
                Context::default(),
            )
            .cmd
        }
        _ => {
            CheckTxnStatus::new(
                key.clone(),
                start.into(),
                20.into(),
                (4001 << 18).into(),
                true,
                false,
                false,
                false,
                true,
                Context::default(),
            )
            .cmd
        }
    }
}

#[test]
fn test_cse_producer_value_preserved_on_status_push_and_cleanup() {
    let mut engine = TestKvEngine::new().unwrap();
    for length in [16, 256, 4096] {
        for mode in 0..4 {
            let key = Key::from_raw(format!("value-{length}-{mode}").as_bytes());
            let value = vec![42; length];
            let data = run(&mut engine, prewrite(&key, &value));
            assert_eq!(
                data.modifies
                    .iter()
                    .any(|m| matches!(m, Modify::Put(CF_DEFAULT, ..))),
                length > txn_types::SHORT_VALUE_MAX_LEN
            );

            let mut reader = SnapshotReader::new(
                10.into(),
                engine.snapshot(Default::default()).unwrap(),
                false,
            );
            let lock = reader.load_lock(&key).unwrap().unwrap().left().unwrap();
            assert_eq!(lock.short_value.as_deref(), Some(value.as_slice()));
            assert_eq!(lock.min_commit_ts, 11.into());
            let data = run(
                &mut engine,
                CheckTxnStatus::new(
                    key.clone(),
                    10.into(),
                    20.into(),
                    10.into(),
                    true,
                    false,
                    false,
                    false,
                    true,
                    Context::default(),
                )
                .cmd,
            );
            assert_eq!(data.modifies.len(), 1);
            let Modify::Put(CF_LOCK, _, bytes) = &data.modifies[0] else {
                panic!("expected a lock-only update")
            };
            let lock = txn_types::parse_non_shared_lock(bytes).unwrap();
            assert_eq!(lock.min_commit_ts, 21.into());
            assert_eq!(lock.short_value.as_deref(), Some(value.as_slice()));

            let data = run(&mut engine, finish(&key, 10, mode));
            assert!(
                !data
                    .modifies
                    .iter()
                    .any(|m| matches!(m, Modify::Delete(CF_DEFAULT, _)))
            );
            let mut reader = SnapshotReader::new(
                10.into(),
                engine.snapshot(Default::default()).unwrap(),
                false,
            );
            assert!(reader.load_lock(&key).unwrap().is_none());
            assert_eq!(
                reader
                    .get_txn_commit_record(&key)
                    .unwrap()
                    .unwrap_single_record(),
                if mode == 0 {
                    (30.into(), WriteType::Put)
                } else {
                    (10.into(), WriteType::Rollback)
                }
            );
        }
    }
    engine.stop();
}

#[test]
fn test_cse_producer_timestamp_collision_uses_independent_rollback() {
    let mut engine = TestKvEngine::new().unwrap();
    for mode in 1..4 {
        let key = Key::from_raw(format!("collision-{mode}").as_bytes());
        run(&mut engine, prewrite(&key, &[42; 512]));
        run(
            &mut engine,
            Commit::new(
                vec![key.clone()],
                10.into(),
                20.into(),
                false,
                false,
                Context::default(),
            )
            .cmd,
        );
        let mut reader = SnapshotReader::new(
            20.into(),
            engine.snapshot(Default::default()).unwrap(),
            false,
        );
        assert!(
            reader
                .get_txn_commit_record(&key)
                .unwrap()
                .unwrap_none()
                .is_none()
        );
        let data = run(&mut engine, finish(&key, 20, mode));
        assert!(data.modifies.iter().any(|m| matches!(m, Modify::Put(CF_WRITE, _, value) if WriteRef::parse(value).unwrap().write_type == WriteType::Rollback)));
        for (start, ty) in [(10, WriteType::Put), (20, WriteType::Rollback)] {
            let mut reader = SnapshotReader::new(
                start.into(),
                engine.snapshot(Default::default()).unwrap(),
                false,
            );
            assert_eq!(
                reader
                    .get_txn_commit_record(&key)
                    .unwrap()
                    .unwrap_single_record(),
                (20.into(), ty)
            );
        }
    }
    engine.stop();
}
