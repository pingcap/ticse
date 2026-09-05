// Copyright 2024 PingCAP, Inc.

use std::sync::Arc;

use crossbeam::utils::CachePadded;
use dashmap::DashMap;
use parking_lot::{Mutex, MutexGuard};
use tikv_util::deadline::Deadline;

use crate::storage::txn::{
    Lock,
    latch::{Latch, TxnFileLatchTarget},
};

#[derive(Debug)]
pub struct WakeupTask {
    pub cid: u64,
    pub deadline: Option<Deadline>,

    /// When the task is not in waiting list, it can be dropped without try to
    /// release the latch.
    pub in_waiting_list: bool,
}

impl PartialEq for WakeupTask {
    fn eq(&self, other: &Self) -> bool {
        self.cid == other.cid && self.in_waiting_list == other.in_waiting_list
    }
}

impl Eq for WakeupTask {}

impl WakeupTask {
    pub fn new(cid: u64, deadline: Option<Deadline>) -> Self {
        Self {
            cid,
            deadline,
            in_waiting_list: true,
        }
    }

    pub fn not_in_waiting_list(cid: u64, deadline: Option<Deadline>) -> Self {
        Self {
            cid,
            deadline,
            in_waiting_list: false,
        }
    }
}

#[derive(Default)]
pub struct GlobalLatches {
    slots: Vec<CachePadded<Mutex<Latch>>>,
    size: usize,
    regions: DashMap<u64, Arc<Mutex<RegionTxnLatch>>>,
}

impl GlobalLatches {
    pub fn new(size: usize) -> Self {
        let size = usize::next_power_of_two(size);
        let mut slots = Vec::with_capacity(size);
        (0..size).for_each(|_| slots.push(Mutex::new(Latch::new()).into()));
        Self {
            slots,
            size,
            regions: DashMap::new(),
        }
    }

    pub fn acquire(&self, lock: &mut Lock, who: u64) -> kvengine::Result<bool> {
        debug!("acquire {}", who; "lock" => ?lock);
        if !lock.count_added {
            let region_latch = self
                .regions
                .entry(lock.region_id)
                .or_insert(Arc::new(Mutex::new(RegionTxnLatch::default())))
                .clone();
            let mut guard = region_latch.lock();
            if lock.txn_file.is_some() {
                return Ok(guard.acquire_txn_lock(lock, who));
            }
            if guard
                .conflict_with_txn_latch(lock, who)
                .map_err(|error| kvengine::snapshot_table_error(error, lock.region_id))?
            {
                return Ok(false);
            }
            if let Some(txn_latch) = &guard.waiting_tasks.first() {
                lock.checked_txn_cid = txn_latch.cid;
                guard.checked_txn_cmd_count += 1;
            } else {
                guard.before_txn_cmd_count += 1;
            }
            lock.count_added = true;
        }
        let mut acquired_count: usize = 0;
        for &key_hash in &lock.required_hashes[lock.owned_count..] {
            let mut latch = self.lock_latch(lock.keyspace_id, key_hash);
            match latch.get_first_req_by_hash(lock.keyspace_id, key_hash) {
                Some(cid) => {
                    if cid == who {
                        acquired_count += 1;
                    } else {
                        latch.wait_for_wake(lock.keyspace_id, key_hash, who);
                        break;
                    }
                }
                None => {
                    latch.wait_for_wake(lock.keyspace_id, key_hash, who);
                    acquired_count += 1;
                }
            }
        }
        lock.owned_count += acquired_count;
        Ok(lock.acquired())
    }

    pub fn release(
        &self,
        lock: &Lock,
        who: u64,
        _keep_latches_for_next_cmd: Option<(u64, &Lock)>,
    ) -> Vec<WakeupTask> {
        debug!("release {}", who; "lock" => ?lock);
        let region_latch = self
            .regions
            .entry(lock.region_id)
            .or_insert(Arc::new(Mutex::new(RegionTxnLatch::default())))
            .clone();
        let mut guard = region_latch.lock();
        if lock.txn_file.is_some() {
            return guard.release_txn_lock(lock, who);
        }
        let mut wakeup_list = vec![];
        if lock.count_added {
            if let Some(txn_file_latch) = &guard.waiting_tasks.first() {
                let txn_latch_cid = txn_file_latch.cid;
                let txn_latch_deadline = txn_file_latch.deadline;
                if txn_latch_cid == lock.checked_txn_cid {
                    guard.checked_txn_cmd_count -= 1;
                } else {
                    guard.before_txn_cmd_count -= 1;
                    if guard.before_txn_cmd_count == 0 {
                        wakeup_list.push(WakeupTask::new(txn_latch_cid, txn_latch_deadline));
                    }
                }
            } else {
                guard.before_txn_cmd_count -= 1;
            }
        }
        for &key_hash in &lock.required_hashes[..lock.owned_count] {
            let mut latch = self.lock_latch(lock.keyspace_id, key_hash);
            let (ks, v, front) = latch.pop_front(lock.keyspace_id, key_hash).unwrap();
            assert_eq!(front, who);
            assert_eq!(v, key_hash);
            if let Some(wakeup) = latch.get_first_req_by_hash(ks, key_hash) {
                wakeup_list.push(WakeupTask::new(wakeup, None));
            }
        }
        debug!("release {}", who; "wakeup_list" => ?wakeup_list);
        wakeup_list
    }

    #[inline]
    fn lock_latch(&self, keyspace_id: u32, hash: u64) -> MutexGuard<'_, Latch> {
        self.slots[(keyspace_id as usize ^ hash as usize) & (self.size - 1)].lock()
    }
}

#[derive(Default, Debug)]
struct RegionTxnLatch {
    before_txn_cmd_count: usize,
    checked_txn_cmd_count: usize,
    waiting_tasks: Vec<TxnFileLatch>, // The first task must be a txn file task.
}

#[derive(Debug)]
struct TxnFileLatch {
    start_ts: u64,
    txn_file: Option<TxnFileLatchTarget>, // `None` for normal task.
    cid: u64,
    deadline: Option<Deadline>,
}

impl TxnFileLatch {
    fn from_lock(lock: &Lock, who: u64) -> Self {
        Self {
            start_ts: lock.start_ts,
            txn_file: lock.txn_file.clone(),
            cid: who,
            deadline: lock.deadline,
        }
    }

    fn deadline_exceeded(&self) -> bool {
        self.deadline.is_some_and(|x| x.check().is_err())
    }
}

impl RegionTxnLatch {
    fn acquire_txn_lock(&mut self, lock: &mut Lock, who: u64) -> bool {
        debug!("acquire_txn_lock {}", who; "lock" => ?lock);
        debug_assert!(lock.txn_file.is_some());
        if self
            .waiting_tasks
            .first()
            .is_none_or(|latch| latch.cid != who)
        {
            self.waiting_tasks.push(TxnFileLatch::from_lock(lock, who));
        }
        let first_task = self.waiting_tasks.first().unwrap();
        debug_assert!(first_task.txn_file.is_some());
        first_task.cid == who && self.before_txn_cmd_count == 0
    }

    fn conflict_with_txn_latch(
        &mut self,
        lock: &mut Lock,
        who: u64,
    ) -> kvengine::table::Result<bool> {
        if let Some(txn_file_latch) = self.waiting_tasks.first() {
            let txn_file = txn_file_latch.txn_file.as_ref().unwrap_or_else(|| {
                panic!("not a txn latch: {:?}", txn_file_latch);
            });
            if txn_file.key_hash_exists(&lock.required_hashes)? {
                // If the lock conflict with the txn latch, it waits for the txn file.
                self.waiting_tasks.push(TxnFileLatch::from_lock(lock, who));
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn release_txn_lock(&mut self, lock: &Lock, who: u64) -> Vec<WakeupTask> {
        debug!("release_txn_lock: {}", who; "lock" => ?lock);
        debug_assert_eq!(self.before_txn_cmd_count, 0);
        self.before_txn_cmd_count = self.checked_txn_cmd_count;
        self.checked_txn_cmd_count = 0;
        let txn_file_latch = self.waiting_tasks.first().unwrap_or_else(|| {
            panic!(
                "release_txn_lock: txn file latch not exist, region_id: {}, lock: {:?}, who: {}, self: {:?}",
                lock.region_id, lock, who, self
            );
        });
        assert_eq!(txn_file_latch.start_ts, lock.start_ts);
        assert_eq!(txn_file_latch.cid, who);

        let waiting_tasks = std::mem::take(&mut self.waiting_tasks);
        let mut wakeup_list = vec![];
        for task in waiting_tasks.into_iter().skip(1) {
            if task.txn_file.is_some() && !task.deadline_exceeded() {
                if self.waiting_tasks.is_empty() && self.before_txn_cmd_count == 0 {
                    // Wake up the first txn task in waiting_tasks.
                    wakeup_list.push(WakeupTask::new(task.cid, task.deadline));
                }
                self.waiting_tasks.push(task);
            } else {
                // Wake up all normal tasks, as they would be not conflicted with the new txn
                // latch.
                // Indicate not in waiting list for fast wakeup.
                wakeup_list.push(WakeupTask::not_in_waiting_list(task.cid, task.deadline));
            }
        }

        debug!("release_txn_lock: {}", who; "wakeup_list" => ?wakeup_list);
        wakeup_list
    }
}

#[cfg(test)]
mod tests {
    use api_version::ApiV2;
    use kvengine::{
        EncryptionState, GLOBAL_SHARD_END_KEY, UserMeta,
        table::{
            InnerKey, OP_PUT, PessimisticAction, TXN_FILE_FORMAT_V2, TxnChunk, TxnChunkBuilder,
            TxnCtx, TxnFile, TxnFileId,
            file::{FdCache, InMemFile, LocalFile},
            sstable::BlockCache,
        },
        util::test_util::KeyBuilder,
    };
    use txn_types::Key;

    use super::*;
    use crate::storage::txn::latch::TxnFileLatchTarget;

    const KEYSPACE_ID: u32 = 42;

    #[test]
    fn test_region_latch_normal() {
        let global_latches = GlobalLatches::new(1024);

        let key_1_str = "x001abc";
        let keyspace_1 =
            ApiV2::get_u32_keyspace_id_by_key(key_1_str.as_bytes()).unwrap_or_default();
        let mut lock_1 = Lock::new(keyspace_1, &[Key::from_raw(key_1_str.as_bytes())], None);
        assert!(global_latches.acquire(&mut lock_1, 1).unwrap());

        let mut lock_1_conflict =
            Lock::new(keyspace_1, &[Key::from_raw(key_1_str.as_bytes())], None);
        assert!(!global_latches.acquire(&mut lock_1_conflict, 2).unwrap());

        let wakes = global_latches.release(&lock_1, 1, None);
        assert_eq!(wakes.len(), 1);
        assert_eq!(wakes[0], WakeupTask::new(2, None));
        assert!(global_latches.acquire(&mut lock_1_conflict, 2).unwrap());

        let key_2_str = "x002abc";
        let keyspace_2 =
            ApiV2::get_u32_keyspace_id_by_key(key_2_str.as_bytes()).unwrap_or_default();
        let mut lock_2 = Lock::new(keyspace_2, &[Key::from_raw(key_2_str.as_bytes())], None);

        // The key hash is calculated with keyspace prefix trimmed, so the hashes should
        // be equal.
        assert_eq!(
            lock_1_conflict.required_hashes.as_slice(),
            lock_2.required_hashes.as_slice()
        );
        // but they don't block each other.
        assert!(global_latches.acquire(&mut lock_2, 3).unwrap());
    }

    #[test]
    fn test_region_latch_txn_file() {
        let kb = KeyBuilder::new(KEYSPACE_ID, "t_");
        let global_latches = GlobalLatches::new(1024);

        let mut normal_lock = make_normal_lock(&kb.i_to_key(20), 999);
        let normal_cid = 1;
        assert!(
            global_latches
                .acquire(&mut normal_lock, normal_cid)
                .unwrap()
        );

        let lower_bound = InnerKey::from_inner_buf(b"");
        let upper_bound = InnerKey::from_inner_buf(GLOBAL_SHARD_END_KEY);

        let txn_file = make_txn_file(100, 200, 1000, lower_bound, upper_bound, &kb);
        let mut txn_lock = make_txn_lock(txn_file);
        let txn_lock_cid = 2;
        // The lock before the txn file blocks txn file lock.
        assert!(!global_latches.acquire(&mut txn_lock, txn_lock_cid).unwrap());

        let wakes = global_latches.release(&normal_lock, normal_cid, None);
        assert_eq!(wakes, vec![WakeupTask::new(2, None)]);
        assert!(global_latches.acquire(&mut txn_lock, txn_lock_cid).unwrap());

        // non conflicting lock will not block by txn lock.
        let mut normal_lock_no_conflict = make_normal_lock(&kb.i_to_key(50), 1001);
        let normal_no_conflict_cid = 3;
        assert!(
            global_latches
                .acquire(&mut normal_lock_no_conflict, normal_no_conflict_cid)
                .unwrap()
        );

        // conflicting lock will be blocked by txn lock.
        let mut normal_lock_conflict = make_normal_lock(&kb.i_to_key(150), 1003);
        let normal_conflict_cid = 4;
        assert!(
            !global_latches
                .acquire(&mut normal_lock_conflict, normal_conflict_cid)
                .unwrap()
        );

        let mut normal_lock_conflict_2 = make_normal_lock(&kb.i_to_key(160), 1004);
        let normal_conflict_cid_2 = 5;
        assert!(
            !global_latches
                .acquire(&mut normal_lock_conflict_2, normal_conflict_cid_2)
                .unwrap()
        );

        // another txn file will be blocked by txn lock.
        let txn_file_2 = make_txn_file(300, 400, 1010, lower_bound, upper_bound, &kb);
        let mut txn_lock_2 = make_txn_lock(txn_file_2);
        let txn_lock_2_cid = 6;
        assert!(
            !global_latches
                .acquire(&mut txn_lock_2, txn_lock_2_cid)
                .unwrap()
        );

        let wakes = global_latches.release(&txn_lock, txn_lock_cid, None);
        // txn_lock_2_cid is not wake up as it is blocked by normal_conflict_cid
        assert_eq!(
            wakes,
            vec![
                WakeupTask::not_in_waiting_list(normal_conflict_cid, None),
                WakeupTask::not_in_waiting_list(normal_conflict_cid_2, None),
            ]
        );

        assert!(
            global_latches
                .acquire(&mut normal_lock_conflict, normal_conflict_cid)
                .unwrap()
        );

        // txn_lock_2 can not acquire because normal_lock_no_conflict is acquired before
        // txn_lock_2 and not released.
        assert!(
            !global_latches
                .acquire(&mut txn_lock_2, txn_lock_2_cid)
                .unwrap()
        );

        let wakes = global_latches.release(&normal_lock_conflict, normal_conflict_cid, None);
        assert!(wakes.is_empty());
        assert!(
            !global_latches
                .acquire(&mut txn_lock_2, txn_lock_2_cid)
                .unwrap()
        );

        let wakes = global_latches.release(&normal_lock_no_conflict, normal_no_conflict_cid, None);
        assert_eq!(wakes, vec![WakeupTask::new(txn_lock_2_cid, None)]);
        assert!(
            global_latches
                .acquire(&mut txn_lock_2, txn_lock_2_cid)
                .unwrap()
        );
    }

    #[test]
    fn test_missing_txn_file_latch_target_behavior() {
        let kb = KeyBuilder::new(KEYSPACE_ID, "t_");
        let global_latches = GlobalLatches::new(1024);

        let mut missing_txn_lock = Lock::new(KEYSPACE_ID, &[], None);
        missing_txn_lock.set_region_id_start_ts(1, 42);
        missing_txn_lock.txn_file = Some(TxnFileLatchTarget::Missing { start_ts: 42 });
        assert!(missing_txn_lock.is_write_lock());
        assert!(global_latches.acquire(&mut missing_txn_lock, 1).unwrap());

        let mut normal_lock = make_normal_lock(&kb.i_to_key(20), 100);
        assert!(global_latches.acquire(&mut normal_lock, 2).unwrap());

        let lower_bound = InnerKey::from_inner_buf(b"");
        let upper_bound = InnerKey::from_inner_buf(GLOBAL_SHARD_END_KEY);
        let txn_file = make_txn_file(100, 200, 43, lower_bound, upper_bound, &kb);
        let mut present_txn_lock = make_txn_lock(txn_file);
        assert!(!global_latches.acquire(&mut present_txn_lock, 3).unwrap());

        let wakes = global_latches.release(&missing_txn_lock, 1, None);
        assert!(wakes.is_empty());

        let wakes = global_latches.release(&normal_lock, 2, None);
        assert_eq!(wakes, vec![WakeupTask::new(3, None)]);
        assert!(global_latches.acquire(&mut present_txn_lock, 3).unwrap());
    }

    #[test]
    fn test_initial_txn_file_enoent_precedes_latch_mutation() {
        let kb = KeyBuilder::new(KEYSPACE_ID, "t_");
        let global_latches = GlobalLatches::new(1024);
        let (txn_file, missing_path) = make_missing_txn_file(100, 200, 91, &kb);
        let mut txn_lock = make_txn_lock(txn_file);
        assert!(global_latches.acquire(&mut txn_lock, 1).unwrap());

        let mut normal_lock = make_normal_lock(&kb.i_to_key(150), 1000);
        let error = global_latches.acquire(&mut normal_lock, 2).unwrap_err();

        assert!(matches!(
            error,
            kvengine::Error::SnapshotExpired {
                region_id: 1,
                file_id: 91,
                path,
            } if path == missing_path
        ));
        assert!(!normal_lock.count_added);
        assert_eq!(normal_lock.owned_count, 0);
        assert_eq!(normal_lock.checked_txn_cid, 0);
        let region_latch = global_latches.regions.get(&1).unwrap().clone();
        let guard = region_latch.lock();
        assert_eq!(guard.before_txn_cmd_count, 0);
        assert_eq!(guard.checked_txn_cmd_count, 0);
        assert_eq!(guard.waiting_tasks.len(), 1);
        drop(guard);
        let key_hash = normal_lock.required_hashes[0];
        assert_eq!(
            global_latches
                .lock_latch(normal_lock.keyspace_id, key_hash)
                .get_first_req_by_hash(normal_lock.keyspace_id, key_hash),
            None
        );
    }

    #[test]
    fn test_wakeup_txn_file_enoent_releases_partial_ownership_and_wakes_successor() {
        let kb = KeyBuilder::new(KEYSPACE_ID, "t_");
        let global_latches = GlobalLatches::new(1024);
        let (txn_file, _) = make_missing_txn_file(100, 200, 92, &kb);
        let mut txn_lock = make_txn_lock(txn_file);
        assert!(global_latches.acquire(&mut txn_lock, 1).unwrap());

        let mut waking_lock = make_normal_lock(&kb.i_to_key(150), 1000);
        let key_hash = waking_lock.required_hashes[0];
        waking_lock.owned_count = 1;
        global_latches
            .lock_latch(waking_lock.keyspace_id, key_hash)
            .wait_for_wake(waking_lock.keyspace_id, key_hash, 2);
        global_latches
            .lock_latch(waking_lock.keyspace_id, key_hash)
            .wait_for_wake(waking_lock.keyspace_id, key_hash, 3);

        let error = global_latches.acquire(&mut waking_lock, 2).unwrap_err();
        assert!(matches!(
            error,
            kvengine::Error::SnapshotExpired { region_id: 1, .. }
        ));
        assert!(!waking_lock.count_added);
        assert_eq!(waking_lock.owned_count, 1);

        let wakes = global_latches.release(&waking_lock, 2, None);
        assert_eq!(wakes, vec![WakeupTask::new(3, None)]);
        assert_eq!(
            global_latches
                .lock_latch(waking_lock.keyspace_id, key_hash)
                .get_first_req_by_hash(waking_lock.keyspace_id, key_hash),
            Some(3)
        );
    }

    fn make_txn_file(
        start: usize,
        end: usize,
        start_ts: u64,
        lower_bound: InnerKey<'_>,
        upper_bound: InnerKey<'_>,
        kb: &KeyBuilder,
    ) -> TxnFile {
        let txn_file_id = TxnFileId::new(1, 1, start_ts);
        let txn_chunk = make_txn_chunk(start, end, start_ts, kb);
        let user_meta = UserMeta::new(start_ts, start_ts + 1).to_array().to_vec();
        let txn_ctx = TxnCtx::new(
            user_meta.into(),
            vec![].into(),
            start_ts + 1,
            lower_bound,
            upper_bound,
        );
        TxnFile::new(txn_file_id, vec![txn_chunk], txn_ctx).unwrap()
    }

    fn make_txn_chunk(start: usize, end: usize, chunk_id: u64, kb: &KeyBuilder) -> TxnChunk {
        let buf = make_txn_chunk_data(start, end, chunk_id, kb);
        let in_mem_file = Arc::new(InMemFile::new(chunk_id, buf.into()));
        TxnChunk::new(in_mem_file, BlockCache::None, EncryptionState::Disabled).unwrap()
    }

    fn make_txn_chunk_data(start: usize, end: usize, chunk_id: u64, kb: &KeyBuilder) -> Vec<u8> {
        let mut txn_chunk_builder = TxnChunkBuilder::new(chunk_id, 64, None, TXN_FILE_FORMAT_V2);
        for i in start..end {
            let key = kb.i_to_key(i);
            txn_chunk_builder.add_entry(
                InnerKey::from_outer_key(&key),
                OP_PUT,
                PessimisticAction::SkipCheck,
                &key,
            );
        }
        let mut buf = vec![];
        txn_chunk_builder.finish(&mut buf);
        buf
    }

    fn make_missing_txn_file(
        start: usize,
        end: usize,
        start_ts: u64,
        kb: &KeyBuilder,
    ) -> (TxnFile, std::path::PathBuf) {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("missing-txn-file");
        std::fs::write(&path, make_txn_chunk_data(start, end, start_ts, kb)).unwrap();
        let fd_cache = FdCache::new(2);
        let local_file = Arc::new(
            LocalFile::open_ext(start_ts, path.clone(), None, Some(fd_cache.clone()), false)
                .unwrap(),
        );
        let txn_chunk =
            TxnChunk::new(local_file, BlockCache::None, EncryptionState::Disabled).unwrap();
        let lower_bound = InnerKey::from_inner_buf(b"");
        let upper_bound = InnerKey::from_inner_buf(GLOBAL_SHARD_END_KEY);
        let user_meta = UserMeta::new(start_ts, start_ts + 1).to_array().to_vec();
        let txn_ctx = TxnCtx::new(
            user_meta.into(),
            vec![].into(),
            start_ts + 1,
            lower_bound,
            upper_bound,
        );
        let txn_file =
            TxnFile::new(TxnFileId::new(1, 1, start_ts), vec![txn_chunk], txn_ctx).unwrap();
        txn_file.expire_ttl_cache();
        fd_cache.remove(start_ts);
        drop(temp_dir);
        (txn_file, path)
    }

    fn make_normal_lock(raw_key: &[u8], start_ts: u64) -> Lock {
        let key = Key::from_raw(raw_key);
        let mut lock = Lock::new(KEYSPACE_ID, &[key], None);
        lock.set_region_id_start_ts(1, start_ts);
        lock
    }

    fn make_txn_lock(txn_file: TxnFile) -> Lock {
        let mut lock = Lock::new(KEYSPACE_ID, &[], None);
        lock.set_region_id_start_ts(1, txn_file.start_ts());
        lock.txn_file = Some(TxnFileLatchTarget::Present(txn_file));
        lock
    }
}
