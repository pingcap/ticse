// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    ops::{Deref, DerefMut, Range},
    sync::{Arc, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard},
};

use api_version::ApiV2;
use dashmap::{mapref::entry::Entry, DashMap};
use kvproto::kvrpcpb::{Mutation, Op};
use rand::{
    distributions::Distribution,
    prelude::{IteratorRandom, SliceRandom, ThreadRng},
};
use tikv_util::{info, HandyRwLock};

use crate::client::{ClusterClient, RefStore, RequestOptions, Result};

#[derive(Clone, Default)]
pub struct KeyspaceManager {
    keyspaces: Arc<DashMap<u32 /* keyspace_id */, Meta>>,

    /// `backup_lock` is used to block all writes & restores for backup.
    ///
    /// Should always acquire this lock before acquiring any keyspace lock, to
    /// avoid deadlock.
    ///
    /// TODO: use MVCC ref store to eliminate this lock.
    backup_lock: Arc<RwLock<()>>,

    ref_stores: Arc<KeyspaceRefStores>,

    /// `shuffle_keyspace_ids` is used to randomly pick a keyspace conforming to
    /// zipf distribution.
    ///
    /// See `get_zipf_random_keyspace`.
    shuffle_keyspace_ids: Arc<Mutex<Vec<u32>>>,
}

impl KeyspaceManager {
    pub fn create_keyspaces(
        &self,
        keyspace_ids: &[u32],
        inner_key_off: usize,
        need_shuffle: Option<&mut ThreadRng>,
    ) {
        for &keyspace_id in keyspace_ids {
            match self.keyspaces.entry(keyspace_id) {
                Entry::Occupied(_) => panic!("keyspace {} exists", keyspace_id),
                Entry::Vacant(entry) => {
                    entry.insert(Meta::new(inner_key_off));
                    self.shuffle_keyspace_ids.lock().unwrap().push(keyspace_id);
                }
            }
        }

        if let Some(rng) = need_shuffle {
            self.shuffle_keyspace_ids.lock().unwrap().shuffle(rng);
        }
    }

    pub fn get_uniform_random_keyspace(&self, rng: &mut ThreadRng) -> u32 {
        self.shuffle_keyspace_ids
            .lock()
            .unwrap()
            .choose(rng)
            .copied()
            .unwrap()
    }

    /// Get a random keyspace conforms zipf distribution.
    ///
    /// Note that zipf distribution generate sample from 1 to n conforms the
    /// probability mass function (see https://en.wikipedia.org/wiki/Zipf's_law).
    ///
    /// We need to shuffle keyspaces in advance before pick a random keyspace.
    pub fn get_zipf_random_keyspace(&self, rng: &mut ThreadRng) -> u32 {
        let gen =
            zipf::ZipfDistribution::new(self.shuffle_keyspace_ids.lock().unwrap().len(), 1.03)
                .unwrap();
        let sample = gen.sample(rng);
        // info!("zipf {}", sample);
        let keyspace = self.shuffle_keyspace_ids.lock().unwrap()[sample - 1];
        info!("zipf keyspace {}", keyspace);
        keyspace
    }

    pub fn max_keyspace_id(&self) -> Option<u32> {
        self.keyspaces.iter().map(|item| *item.key()).max()
    }

    pub fn ref_stores(&self) -> &KeyspaceRefStores {
        &self.ref_stores
    }
}

#[derive(Default)]
pub(crate) struct Meta {
    _inner_key_off: usize,
    inner_lock: Arc<KeyspaceInnerLock>,
}

impl Meta {
    pub fn new(inner_key_off: usize) -> Self {
        Self {
            _inner_key_off: inner_key_off,
            inner_lock: Default::default(),
        }
    }

    pub fn inner_lock(&self) -> Arc<KeyspaceInnerLock> {
        self.inner_lock.clone()
    }
}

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

/// Helper to get locks for different workload.
/// Note: must keep order of locks acquiring to avoid deadlock.
pub struct KeyspaceLockHelper {
    backup_lock: Arc<RwLock<()>>,
    keyspace_inner: Arc<KeyspaceInnerLock>,
}

impl KeyspaceLockHelper {
    /// Get locks for write workload.
    /// Returns `None` if failed to acquire keyspace write lock. The caller can
    /// retry another keyspace.
    pub fn try_lock_for_write(&self) -> Option<(RwLockReadGuard<'_, ()>, RwLockReadGuard<'_, ()>)> {
        let backup_guard = self.backup_lock.rl();
        let write_guard = self.keyspace_inner.write.try_read();
        if let Ok(write_guard) = write_guard {
            return Some((backup_guard, write_guard));
        }
        None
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
        let write_guard = self.keyspace_inner.write.wl();
        let restore_guard = self.keyspace_inner.restore.lock().unwrap();
        (backup_guard, write_guard, restore_guard)
    }

    /// Get locks for restore without verification workload.
    /// Do not acquire write lock so that write workloads are not blocked.
    pub fn lock_for_restore_without_verify(&self) -> (RwLockReadGuard<'_, ()>, MutexGuard<'_, ()>) {
        let backup_guard = self.backup_lock.rl();
        let restore_guard = self.keyspace_inner.restore.lock().unwrap();
        (backup_guard, restore_guard)
    }
}

impl KeyspaceManager {
    pub fn lock_for_backup(&self) -> RwLockWriteGuard<'_, ()> {
        self.backup_lock.wl()
    }

    pub fn lock_for_create_keyspace(&self) -> RwLockReadGuard<'_, ()> {
        self.backup_lock.rl()
    }

    pub fn get_keyspace_lock(&self, keyspace_id: u32) -> KeyspaceLockHelper {
        KeyspaceLockHelper {
            backup_lock: self.backup_lock.clone(),
            keyspace_inner: self.keyspaces.get(&keyspace_id).unwrap().inner_lock(),
        }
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
        let mut mutations = vec![];
        for i in rng {
            let mut m = Mutation::default();
            m.set_op(Op::Put);
            m.set_key(Self::make_key(keyspace_id, &gen_user_key(i)));
            m.set_value(gen_val(i));
            mutations.push(m)
        }
        self.kv_mutate(mutations.clone())?;

        self.keyspace_manager
            .ref_stores()
            .keyspace_put_kv(keyspace_id, mutations);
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
        let mut mutations = vec![];
        for i in rng {
            let mut m = Mutation::default();
            m.set_op(Op::Del);
            m.set_key(Self::make_key(keyspace_id, &gen_user_key(i)));
            mutations.push(m)
        }
        self.kv_mutate(mutations.clone())?;

        self.keyspace_manager
            .ref_stores()
            .keyspace_del_kv(keyspace_id, mutations);
        Ok(())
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
            // TODO: test for key not found. Clear ref store will not do the verification
            // actually.
            target_ref_store.clear();
        }
    }

    pub fn keyspace_put_kv(&self, keyspace_id: u32, mutations: Vec<Mutation>) {
        let ref_store = self.get_keyspace_ref_store(keyspace_id);
        let mut ref_store = ref_store.lock().unwrap();
        for mut m in mutations {
            ref_store.insert(m.take_key(), Some(m.take_value()));
        }
    }

    pub fn keyspace_del_kv(&self, keyspace_id: u32, mutations: Vec<Mutation>) {
        let ref_store = self.get_keyspace_ref_store(keyspace_id);
        let mut ref_store = ref_store.lock().unwrap();
        for mut m in mutations {
            ref_store.insert(m.take_key(), None);
        }
    }

    pub fn all_keyspace_ids(&self) -> Vec<u32> {
        self.ref_stores.iter().map(|r| *r.key()).collect()
    }
}
