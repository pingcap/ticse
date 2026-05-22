// Copyright 2018 TiKV Project Authors. Licensed under Apache-2.0.

#![feature(box_patterns)]

#[macro_use]
extern crate tikv_util;

mod assert_storage;
mod sync_storage;
mod util;

pub use crate::{assert_storage::*, sync_storage::*, util::*};

#[cfg(test)]
mod tests {
    use concurrency_manager::ConcurrencyManager;
    use tikv::storage::{kv::Modify, mvcc::MvccTxn};
    use tikv_util::Either;
    use txn_types::{Key, LockType, PessimisticLock, TimeStamp, parse_lock};

    #[test]
    fn test_storage_shared_lock_upgrade_helper_keeps_shared_lifecycle() {
        let mut txn = MvccTxn::new(50.into(), ConcurrencyManager::new(TimeStamp::zero()));
        let lock = PessimisticLock {
            primary: b"pk-shared-upgrade-fast-path".to_vec().into(),
            start_ts: 50.into(),
            ttl: 3000,
            for_update_ts: 60.into(),
            min_commit_ts: TimeStamp::zero(),
            last_change_ts: TimeStamp::zero(),
            versions_to_last_change: 0,
        };

        txn.put_pessimistic_lock_with_shared_lifecycle_for_test(
            Key::from_raw(b"k-shared-upgrade-fast-path"),
            lock,
        );

        assert!(txn.has_shared_lock_lifecycle());
        let modifies = txn.into_modifies();
        assert_eq!(modifies.len(), 1);
        match &modifies[0] {
            Modify::Put(_, _, value) => match parse_lock(value).unwrap() {
                Either::Left(lock) => {
                    assert_eq!(lock.lock_type, LockType::Pessimistic);
                    assert_eq!(lock.ts, 50.into());
                    assert_eq!(lock.for_update_ts, 60.into());
                }
                Either::Right(shared_locks) => {
                    panic!("expected ordinary lock bytes, got {:?}", shared_locks)
                }
            },
            modify => panic!("expected lock put, got {:?}", modify),
        }
    }
}
