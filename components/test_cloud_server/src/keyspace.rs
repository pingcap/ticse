// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    ops::{Deref, DerefMut, Range},
    sync::{Arc, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard},
};

use api_version::ApiV2;
use dashmap::{mapref::entry::Entry, DashMap};
use kvproto::kvrpcpb::{Mutation, Op};
use rand::prelude::{IteratorRandom, ThreadRng};
use tikv_util::HandyRwLock;

use crate::client::{ClusterClient, RefStore, RequestOptions, Result};

#[derive(Default)]
pub(crate) struct KeyspaceInnerLock {
    /// `write` is used to synchronize write and restore with verification
    /// operations.
    /// RwLock is used as writes are multi-threaded.
    pub(crate) write: RwLock<()>,
    /// `restore` is used to synchronize restore operations to the same keyspace
    /// (especially for restores with and without verification).
    pub(crate) restore: Mutex<()>,
}

#[derive(Clone, Default)]
pub struct KeyspaceManager {
    /// `backup_lock` is used to block all writes & restores for backup.
    ///
    /// Should always acquire this lock before acquiring any keyspace lock, to
    /// avoid deadlock.
    ///
    /// TODO: use MVCC ref store to eliminate this lock.
    backup_lock: Arc<RwLock<()>>,

    /// `keyspace_inner_locks` is locks for individual keyspaces.
    keyspace_inner_locks: Arc<DashMap<u32 /* keyspace_id */, Arc<KeyspaceInnerLock>>>,

    ref_stores: Arc<KeyspaceRefStores>,
}

impl KeyspaceManager {
    pub fn initialize_keyspaces(&self, keyspace_ids: &[u32]) {
        for &keyspace_id in keyspace_ids {
            self.keyspace_inner_locks
                .insert(keyspace_id, Default::default());
        }
    }

    pub fn get_random_keyspace(&self, rng: &mut ThreadRng) -> u32 {
        self.keyspace_inner_locks
            .iter()
            .map(|item| *item.key())
            .choose(rng)
            .unwrap()
    }

    pub fn get_keyspace_lock(&self, keyspace_id: u32) -> KeyspaceLockHelper {
        KeyspaceLockHelper {
            backup_lock: self.backup_lock.clone(),
            inner: self.keyspace_inner_locks.get(&keyspace_id).unwrap().clone(),
        }
    }

    pub fn lock_for_backup(&self) -> RwLockWriteGuard<'_, ()> {
        self.backup_lock.wl()
    }

    pub fn ref_stores(&self) -> &KeyspaceRefStores {
        &self.ref_stores
    }
}

/// Helper to get locks for different workload.
/// Note: must keep order of locks acquiring to avoid deadlock.
pub struct KeyspaceLockHelper {
    backup_lock: Arc<RwLock<()>>,
    inner: Arc<KeyspaceInnerLock>,
}

impl KeyspaceLockHelper {
    /// Get locks for write workload.
    pub fn lock_for_write(&self) -> (RwLockReadGuard<'_, ()>, RwLockReadGuard<'_, ()>) {
        let backup_guard = self.backup_lock.rl();
        let write_guard = self.inner.write.rl();
        (backup_guard, write_guard)
    }

    /// Get locks for restore with verification workload.
    pub fn lock_for_restore_with_verify(
        &self,
    ) -> (
        RwLockReadGuard<'_, ()>,
        RwLockWriteGuard<'_, ()>,
        MutexGuard<'_, ()>,
    ) {
        let backup_guard = self.backup_lock.rl();
        let write_guard = self.inner.write.wl();
        let restore_guard = self.inner.restore.lock().unwrap();
        (backup_guard, write_guard, restore_guard)
    }

    /// Get locks for restore without verification workload.
    pub fn lock_for_restore_without_verify(&self) -> (RwLockReadGuard<'_, ()>, MutexGuard<'_, ()>) {
        let backup_guard = self.backup_lock.rl();
        let restore_guard = self.inner.restore.lock().unwrap();
        (backup_guard, restore_guard)
    }
}

pub struct ClusterKeyspaceClient {
    pub inner: ClusterClient,
    keyspace_manager: KeyspaceManager,
}

impl Deref for ClusterKeyspaceClient {
    type Target = ClusterClient;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl DerefMut for ClusterKeyspaceClient {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

impl ClusterKeyspaceClient {
    pub fn new(inner: ClusterClient, keyspace_manager: KeyspaceManager) -> Self {
        Self {
            inner,
            keyspace_manager,
        }
    }

    pub fn keyspace_manager(&self) -> &KeyspaceManager {
        &self.keyspace_manager
    }

    pub fn keyspace_put_kv<F, G>(
        &mut self,
        keyspace_id: u32,
        rng: Range<usize>,
        gen_user_key: F,
        gen_val: G,
    ) -> Result<()>
    where
        F: Fn(usize) -> Vec<u8>,
        G: Fn(usize) -> Vec<u8>,
    {
        let lock = self.keyspace_manager.get_keyspace_lock(keyspace_id);
        let _guard = lock.lock_for_write();

        let mut mutations = vec![];
        for i in rng {
            let mut m = Mutation::default();
            m.set_op(Op::Put);
            m.set_key(Self::make_key(keyspace_id, &gen_user_key(i)));
            m.set_value(gen_val(i));
            mutations.push(m)
        }
        self.kv_mutate(mutations.clone())?;

        self.keyspace_put_kv_in_ref_store(keyspace_id, mutations);
        Ok(())
    }

    pub fn keyspace_del_kv<F>(
        &mut self,
        keyspace_id: u32,
        rng: Range<usize>,
        gen_user_key: F,
    ) -> Result<()>
    where
        F: Fn(usize) -> Vec<u8>,
    {
        let lock = self.keyspace_manager.get_keyspace_lock(keyspace_id);
        let _guard = lock.lock_for_write();

        let mut mutations = vec![];
        for i in rng {
            let mut m = Mutation::default();
            m.set_op(Op::Del);
            m.set_key(Self::make_key(keyspace_id, &gen_user_key(i)));
            mutations.push(m)
        }
        self.kv_mutate(mutations.clone())?;

        self.keyspace_del_kv_in_ref_store(keyspace_id, mutations);
        Ok(())
    }

    fn keyspace_put_kv_in_ref_store(&mut self, keyspace_id: u32, mutations: Vec<Mutation>) {
        self.keyspace_manager
            .ref_stores()
            .keyspace_put_kv(keyspace_id, mutations);
    }

    fn keyspace_del_kv_in_ref_store(&mut self, keyspace_id: u32, mutations: Vec<Mutation>) {
        self.keyspace_manager
            .ref_stores()
            .keyspace_del_kv(keyspace_id, mutations);
    }

    pub fn verify_keyspace_with_ref_store(&mut self, keyspace_id: u32) -> Result<usize> {
        let ref_store = self
            .keyspace_manager
            .ref_stores()
            .get_keyspace_ref_store(keyspace_id);
        let ref_store = ref_store.lock().unwrap().clone();
        self.verify_data_with_given_ref_store(&ref_store, None, &RequestOptions::default())
    }

    pub fn verify_all_keyspaces(&mut self) -> Result<usize> {
        let mut cnt = 0;
        for keyspace_id in self.keyspace_manager.ref_stores().all_keyspace_ids() {
            cnt += self.verify_keyspace_with_ref_store(keyspace_id)?;
        }
        Ok(cnt)
    }

    #[inline]
    fn make_key(keyspace_id: u32, user_key: &[u8]) -> Vec<u8> {
        let mut prefix = ApiV2::get_txn_keyspace_prefix(keyspace_id);
        prefix.extend_from_slice(user_key);
        prefix
    }
}

#[derive(Default)]
pub struct KeyspaceRefStores {
    ref_stores: DashMap<u32 /* keyspace_id */, Arc<Mutex<RefStore>>>,
    backups: DashMap<String /* backup_name */, HashMap<u32 /* keyspace_id */, RefStore>>,
}

impl KeyspaceRefStores {
    pub fn get_keyspace_ref_store(&self, keyspace_id: u32) -> Arc<Mutex<RefStore>> {
        match self.ref_stores.entry(keyspace_id) {
            Entry::Occupied(e) => e.get().clone(),
            Entry::Vacant(e) => {
                let ref_store = Arc::new(Mutex::new(RefStore::new()));
                e.insert(ref_store.clone());
                ref_store
            }
        }
    }

    pub fn backup(&self, backup_name: String) {
        let backup = HashMap::from_iter(self.ref_stores.iter().map(|r| {
            let (&keyspace_id, ref_store) = r.pair();
            let ref_store = ref_store.lock().unwrap();
            (keyspace_id, ref_store.clone())
        }));
        self.backups.insert(backup_name, backup);
    }

    pub fn get_random_backup(&self, rng: &mut ThreadRng) -> Option<String> {
        self.backups.iter().map(|r| r.key().clone()).choose(rng)
    }

    pub fn restore_keyspace(
        &self,
        source_keyspace_id: u32,
        backup_name: &str,
        target_keyspace_id: u32,
    ) {
        let backup = self.backups.get(backup_name).unwrap();
        let keyspace_backup = backup.get(&source_keyspace_id);
        let target_ref_store = self.get_keyspace_ref_store(target_keyspace_id);
        let mut target_ref_store = target_ref_store.lock().unwrap();
        if let Some(keyspace_backup) = keyspace_backup {
            *target_ref_store = keyspace_backup.clone();
        } else {
            target_ref_store.clear();
        }
    }

    pub fn keyspace_put_kv(&self, keyspace_id: u32, mutations: Vec<Mutation>) {
        let ref_store = self.get_keyspace_ref_store(keyspace_id);
        let mut ref_store = ref_store.lock().unwrap();
        for mut m in mutations {
            ref_store.insert(m.take_key(), m.take_value());
        }
    }

    pub fn keyspace_del_kv(&self, keyspace_id: u32, mutations: Vec<Mutation>) {
        let ref_store = self.get_keyspace_ref_store(keyspace_id);
        let mut ref_store = ref_store.lock().unwrap();
        for m in mutations {
            ref_store.remove(m.get_key());
        }
    }

    pub fn all_keyspace_ids(&self) -> Vec<u32> {
        self.ref_stores.iter().map(|r| *r.key()).collect()
    }
}
