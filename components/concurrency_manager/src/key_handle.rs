// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{cell::UnsafeCell, mem, sync::Arc};

use parking_lot::Mutex;
use tokio::sync::{Mutex as AsyncMutex, MutexGuard as AsyncMutexGuard};
use txn_types::{Key, Lock};

use super::lock_table::LockTable;

/// Compact, allocation-free snapshot of the lock metadata the CDC trace
/// needs, so `with_lock` can diff state around the caller closure without
/// cloning the lock's owned fields.
#[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
mod cdc_trace_cm_lock {
    use trace_event::cdc_trace::{CdcEventPayload, CmLockAction, CmLockType, KeyIdentity, record};
    use txn_types::{Key, Lock, LockType};

    #[derive(Clone, Copy, PartialEq, Eq)]
    pub(super) struct CmLockSnapshot {
        start_ts: u64,
        lock_type: CmLockType,
        min_commit_ts: u64,
        for_update_ts: u64,
        use_async_commit: bool,
        use_one_pc: bool,
    }

    impl CmLockSnapshot {
        pub(super) fn from_lock(lock: &Lock) -> Self {
            let lock_type = match lock.lock_type {
                LockType::Put => CmLockType::Put,
                LockType::Delete => CmLockType::Delete,
                LockType::Lock => CmLockType::Lock,
                LockType::Pessimistic => CmLockType::Pessimistic,
                LockType::Shared => CmLockType::Shared,
            };
            CmLockSnapshot {
                start_ts: lock.ts.into_inner(),
                lock_type,
                min_commit_ts: lock.min_commit_ts.into_inner(),
                for_update_ts: lock.for_update_ts.into_inner(),
                use_async_commit: lock.use_async_commit,
                use_one_pc: lock.use_one_pc,
            }
        }
    }

    pub(super) fn trace_change(
        key: &Key,
        action: CmLockAction,
        prior: Option<&CmLockSnapshot>,
        new: Option<&CmLockSnapshot>,
    ) {
        let Some(meta) = new.or(prior) else {
            return;
        };
        record(CdcEventPayload::CmLock {
            action,
            key: KeyIdentity::from_encoded(key.as_encoded()),
            prior_start_ts: prior.map(|s| s.start_ts),
            new_start_ts: new.map(|s| s.start_ts),
            lock_type: meta.lock_type,
            use_async_commit: meta.use_async_commit,
            use_one_pc: meta.use_one_pc,
            min_commit_ts: meta.min_commit_ts,
            for_update_ts: meta.for_update_ts,
        });
    }
}

/// An entry in the in-memory table providing functions related to a specific
/// key.
pub struct KeyHandle {
    pub key: Key,
    table: UnsafeCell<Option<LockTable>>,
    mutex: AsyncMutex<()>,
    lock_store: Mutex<Option<Lock>>,
}

impl KeyHandle {
    pub fn new(key: Key) -> Self {
        KeyHandle {
            key,
            table: UnsafeCell::new(None),
            mutex: AsyncMutex::new(()),
            lock_store: Mutex::new(None),
        }
    }

    pub async fn lock(self: Arc<Self>) -> KeyHandleGuard {
        // Safety: `_mutex_guard` is declared before `handle_ref` in `KeyHandleGuard`.
        // So the mutex guard will be released earlier than the `Arc<KeyHandle>`.
        // Then we can make sure the mutex guard doesn't point to released memory.
        let mutex_guard = unsafe {
            #[allow(clippy::missing_transmute_annotations)]
            mem::transmute(self.mutex.lock().await)
        };
        KeyHandleGuard {
            _mutex_guard: mutex_guard,
            handle: self,
        }
    }

    pub fn with_lock<T>(&self, f: impl FnOnce(&Option<Lock>) -> T) -> T {
        f(&self.lock_store.lock())
    }

    /// Set the LockTable that the KeyHandle is in.
    ///
    /// This method is not thread safe. Make sure that no other threads access
    /// `table` at the same time.
    pub(crate) unsafe fn set_table(&self, table: LockTable) {
        *self.table.get() = Some(table);
    }
}

impl Drop for KeyHandle {
    fn drop(&mut self) {
        // SAFETY: `&mut self` ensures it's the only thread that can access `table`.
        unsafe {
            if let Some(table) = &*self.table.get() {
                table.remove(&self.key);
            }
        }
    }
}

unsafe impl Sync for KeyHandle {}

/// A `KeyHandle` with its mutex locked.
pub struct KeyHandleGuard {
    // It must be declared before `handle` so it will be dropped before
    // `handle`.
    _mutex_guard: AsyncMutexGuard<'static, ()>,
    // It is unsafe to mutate `handle` to point at another `KeyHandle`.
    // Otherwise `_mutex_guard` can be invalidated.
    handle: Arc<KeyHandle>,
}

impl KeyHandleGuard {
    pub fn key(&self) -> &Key {
        &self.handle.key
    }

    pub fn with_lock<T>(&self, f: impl FnOnce(&mut Option<Lock>) -> T) -> T {
        let mut lock_store = self.handle.lock_store.lock();
        #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
        let before = lock_store
            .as_ref()
            .map(cdc_trace_cm_lock::CmLockSnapshot::from_lock);
        let result = f(&mut lock_store);
        #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
        {
            use cdc_trace_cm_lock::{CmLockSnapshot, trace_change};
            use trace_event::cdc_trace::CmLockAction;

            let after = lock_store.as_ref().map(CmLockSnapshot::from_lock);
            let action = match (&before, &after) {
                (None, Some(_)) => Some(CmLockAction::Inserted),
                (Some(prior), Some(new)) if prior != new => Some(CmLockAction::Replaced),
                (Some(_), None) => Some(CmLockAction::RemovedByClosure),
                _ => None,
            };
            if let Some(action) = action {
                trace_change(&self.handle.key, action, before.as_ref(), after.as_ref());
            }
        }
        result
    }

    pub(crate) fn handle(&self) -> &Arc<KeyHandle> {
        &self.handle
    }
}

impl Drop for KeyHandleGuard {
    fn drop(&mut self) {
        // We only keep the lock in memory until the write to the underlying
        // store finishes.
        // The guard can be released after finishes writing.
        let mut lock_store = self.handle.lock_store.lock();
        #[cfg(all(debug_assertions, feature = "debug-trace-cdc"))]
        if let Some(lock) = lock_store.as_ref() {
            let snapshot = cdc_trace_cm_lock::CmLockSnapshot::from_lock(lock);
            cdc_trace_cm_lock::trace_change(
                &self.handle.key,
                trace_event::cdc_trace::CmLockAction::RemovedByGuardDrop,
                Some(&snapshot),
                None,
            );
        }
        *lock_store = None;
    }
}

/// Serializes CDC trace tests that install/reset the process-global recorder.
#[cfg(all(test, debug_assertions, feature = "debug-trace-cdc"))]
pub(crate) static CDC_TRACE_TEST_SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[cfg(all(test, debug_assertions, feature = "debug-trace-cdc"))]
mod cdc_trace_tests {
    use trace_event::cdc_trace::{self, CdcEventPayload, CmLockAction, CmLockType, KeyIdentity};
    use txn_types::LockType;

    use super::*;

    fn install() -> std::sync::MutexGuard<'static, ()> {
        let guard = CDC_TRACE_TEST_SERIAL
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        cdc_trace::set_cdc_trace_recorder(8192);
        guard
    }

    fn new_lock(ts: u64) -> Lock {
        Lock::new(
            LockType::Put,
            b"k".to_vec(),
            ts.into(),
            0,
            None,
            0.into(),
            1,
            ts.into(),
        )
    }

    fn take_events(key: &Key) -> Vec<CdcEventPayload> {
        let expected = KeyIdentity::from_encoded(key.as_encoded());
        cdc_trace::drain_sorted()
            .into_iter()
            .filter_map(|event| match event.payload {
                payload @ CdcEventPayload::CmLock { key, .. } if key == expected => Some(payload),
                _ => None,
            })
            .collect()
    }

    fn take_actions(key: &Key) -> Vec<(CmLockAction, Option<u64>, Option<u64>)> {
        take_events(key)
            .into_iter()
            .map(|payload| match payload {
                CdcEventPayload::CmLock {
                    action,
                    prior_start_ts,
                    new_start_ts,
                    ..
                } => (action, prior_start_ts, new_start_ts),
                _ => unreachable!(),
            })
            .collect()
    }

    #[tokio::test]
    async fn test_cdc_trace_cm_lock_insert() {
        let _serial = install();
        let key = Key::from_raw(b"cdc-trace-insert");
        let handle = Arc::new(KeyHandle::new(key.clone()));
        let guard = handle.clone().lock().await;
        guard.with_lock(|l| *l = Some(new_lock(10)));
        let events = take_events(&key);
        assert_eq!(events.len(), 1);
        match events[0] {
            CdcEventPayload::CmLock {
                action,
                key,
                prior_start_ts,
                new_start_ts,
                lock_type,
                use_async_commit,
                use_one_pc,
                min_commit_ts,
                for_update_ts,
            } => {
                assert_eq!(action, CmLockAction::Inserted);
                assert_eq!(
                    key,
                    KeyIdentity::from_encoded(Key::from_raw(b"cdc-trace-insert").as_encoded())
                );
                assert_eq!(prior_start_ts, None);
                assert_eq!(new_start_ts, Some(10));
                assert_eq!(lock_type, CmLockType::Put);
                assert!(!use_async_commit);
                assert!(!use_one_pc);
                assert_eq!(min_commit_ts, 10);
                assert_eq!(for_update_ts, 0);
            }
            other => panic!("unexpected payload {:?}", other),
        }
        cdc_trace::set_cdc_trace_recorder(0);
    }

    #[tokio::test]
    async fn test_cdc_trace_cm_lock_replace() {
        let _serial = install();
        let key = Key::from_raw(b"cdc-trace-replace");
        let handle = Arc::new(KeyHandle::new(key.clone()));
        let guard = handle.clone().lock().await;
        guard.with_lock(|l| *l = Some(new_lock(10)));
        guard.with_lock(|l| *l = Some(new_lock(20)));
        assert_eq!(
            take_actions(&key),
            vec![
                (CmLockAction::Inserted, None, Some(10)),
                (CmLockAction::Replaced, Some(10), Some(20)),
            ]
        );
        cdc_trace::set_cdc_trace_recorder(0);
    }

    #[tokio::test]
    async fn test_cdc_trace_cm_lock_remove_by_closure() {
        let _serial = install();
        let key = Key::from_raw(b"cdc-trace-remove-closure");
        let handle = Arc::new(KeyHandle::new(key.clone()));
        let guard = handle.clone().lock().await;
        guard.with_lock(|l| *l = Some(new_lock(10)));
        guard.with_lock(|l| *l = None);
        assert_eq!(
            take_actions(&key),
            vec![
                (CmLockAction::Inserted, None, Some(10)),
                (CmLockAction::RemovedByClosure, Some(10), None),
            ]
        );
        cdc_trace::set_cdc_trace_recorder(0);
    }

    #[tokio::test]
    async fn test_cdc_trace_cm_lock_remove_by_guard_drop() {
        let _serial = install();
        let key = Key::from_raw(b"cdc-trace-remove-drop");
        let handle = Arc::new(KeyHandle::new(key.clone()));
        let guard = handle.clone().lock().await;
        guard.with_lock(|l| *l = Some(new_lock(10)));
        drop(guard);
        // Dropping a guard that holds no lock records nothing.
        let empty_guard = handle.clone().lock().await;
        drop(empty_guard);
        assert_eq!(
            take_actions(&key),
            vec![
                (CmLockAction::Inserted, None, Some(10)),
                (CmLockAction::RemovedByGuardDrop, Some(10), None),
            ]
        );
        cdc_trace::set_cdc_trace_recorder(0);
    }

    #[tokio::test]
    async fn test_cdc_trace_cm_lock_unchanged_write_records_nothing() {
        let _serial = install();
        let key = Key::from_raw(b"cdc-trace-unchanged");
        let handle = Arc::new(KeyHandle::new(key.clone()));
        let guard = handle.clone().lock().await;
        guard.with_lock(|l| *l = Some(new_lock(10)));
        guard.with_lock(|l| *l = Some(new_lock(10)));
        assert_eq!(
            take_actions(&key),
            vec![(CmLockAction::Inserted, None, Some(10))]
        );
        cdc_trace::set_cdc_trace_recorder(0);
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::atomic::{AtomicUsize, Ordering},
        time::Duration,
    };

    use tokio::time::sleep;

    use super::*;

    #[tokio::test]
    async fn test_key_mutex() {
        let key_handle = Arc::new(KeyHandle::new(Key::from_raw(b"k")));

        let counter = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::new();
        for _ in 0..100 {
            let key_handle = key_handle.clone();
            let counter = counter.clone();
            let handle = tokio::spawn(async move {
                let _guard = key_handle.lock().await;
                // Modify an atomic counter with a mutex guard. The value of the counter
                // should remain unchanged if the mutex works.
                let counter_val = counter.fetch_add(1, Ordering::SeqCst) + 1;
                sleep(Duration::from_millis(1)).await;
                assert_eq!(counter.load(Ordering::SeqCst), counter_val);
            });
            handles.push(handle);
        }
        for handle in handles {
            handle.await.unwrap();
        }
        assert_eq!(counter.load(Ordering::SeqCst), 100);
    }

    #[tokio::test]
    async fn test_ref_count() {
        let table = LockTable::default();

        let k = Key::from_raw(b"k");

        let handle = Arc::new(KeyHandle::new(k.clone()));
        table.0.insert(k.clone(), Arc::downgrade(&handle));
        unsafe {
            handle.set_table(table.clone());
        }
        let lock_ref1 = table.get(&k).unwrap();
        let lock_ref2 = table.get(&k).unwrap();
        drop(handle);
        drop(lock_ref1);
        assert!(table.get(&k).is_some());
        drop(lock_ref2);
        assert!(table.get(&k).is_none());
    }
}
