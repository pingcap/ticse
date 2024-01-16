// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::VecDeque, sync::Arc};

use crossbeam::utils::CachePadded;
use dashmap::DashMap;
use kvengine::table::txn_file::TxnFile;
use parking_lot::{Mutex, MutexGuard};

use crate::storage::txn::{latch::Latch, Lock};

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

    pub fn acquire(&self, lock: &mut Lock, who: u64) -> bool {
        if !lock.initialized {
            let region_latch = self
                .regions
                .entry(lock.region_id)
                .or_insert(Arc::new(Mutex::new(RegionTxnLatch::default())))
                .clone();
            let mut guard = region_latch.lock();
            if lock.txn_file.is_some() {
                return guard.acquire_txn_lock(lock, who);
            }
            if guard.conflict_with_txn_latch(lock, who) {
                return false;
            }
            if let Some(txn_latch) = &guard.txn_file_latch {
                lock.checked_txn_cid = txn_latch.owner();
                guard.checked_txn_cmd_count += 1;
            } else {
                guard.before_txn_cmd_count += 1;
            }
            lock.initialized = true;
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
        lock.acquired()
    }

    pub fn release(
        &self,
        lock: &Lock,
        who: u64,
        _keep_latches_for_next_cmd: Option<(u64, &Lock)>,
    ) -> Vec<u64> {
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
        if let Some(txn_file_latch) = &guard.txn_file_latch {
            let owner = txn_file_latch.owner();
            if owner == lock.checked_txn_cid {
                guard.checked_txn_cmd_count -= 1;
            } else {
                guard.before_txn_cmd_count -= 1;
                if guard.before_txn_cmd_count == 0 {
                    wakeup_list.push(owner);
                }
            }
        } else {
            guard.before_txn_cmd_count -= 1;
        }
        for &key_hash in &lock.required_hashes[..lock.owned_count] {
            let mut latch = self.lock_latch(lock.keyspace_id, key_hash);
            let (ks, v, front) = latch.pop_front(lock.keyspace_id, key_hash).unwrap();
            assert_eq!(front, who);
            assert_eq!(v, key_hash);
            if let Some(wakeup) = latch.get_first_req_by_hash(ks, key_hash) {
                wakeup_list.push(wakeup);
            }
        }
        wakeup_list
    }

    #[inline]
    fn lock_latch(&self, keyspace_id: u32, hash: u64) -> MutexGuard<'_, Latch> {
        self.slots[(keyspace_id as usize ^ hash as usize) & (self.size - 1)].lock()
    }
}

#[allow(unused)]
#[derive(Default)]
struct RegionTxnLatch {
    before_txn_cmd_count: usize,
    checked_txn_cmd_count: usize,
    txn_file_latch: Option<TxnFileLatch>,
}

struct TxnFileLatch {
    start_ts: u64,
    txn_file: TxnFile,
    waiting_tasks: VecDeque<u64>,
}

impl TxnFileLatch {
    fn owner(&self) -> u64 {
        return *(self.waiting_tasks.front().unwrap());
    }
}

#[allow(unused)]
impl RegionTxnLatch {
    fn acquire_txn_lock(&mut self, lock: &mut Lock, who: u64) -> bool {
        if let Some(txn_file_latch) = self.txn_file_latch.as_mut() {
            txn_file_latch.waiting_tasks.push_back(who);
            return false;
        }
        let txn_file_latch = TxnFileLatch {
            start_ts: lock.start_ts,
            txn_file: lock.txn_file.clone().unwrap(),
            waiting_tasks: vec![who].into(),
        };
        self.txn_file_latch = Some(txn_file_latch);
        self.before_txn_cmd_count == 0
    }

    fn conflict_with_txn_latch(&mut self, lock: &mut Lock, who: u64) -> bool {
        if let Some(txn_file_latch) = self.txn_file_latch.as_mut() {
            if txn_file_latch
                .txn_file
                .key_hash_exists(&lock.required_hashes)
            {
                // If the lock conflict with the txn latch, it waits for the txn file.
                txn_file_latch.waiting_tasks.push_back(who);
                return true;
            }
        }
        false
    }

    fn release_txn_lock(&mut self, lock: &Lock, who: u64) -> Vec<u64> {
        self.before_txn_cmd_count = self.checked_txn_cmd_count;
        self.checked_txn_cmd_count = 0;
        let mut txn_file_latch = self.txn_file_latch.take().unwrap();
        assert_eq!(lock.start_ts, txn_file_latch.start_ts);
        let cid = txn_file_latch.waiting_tasks.pop_front().unwrap();
        assert_eq!(cid, who);
        txn_file_latch.waiting_tasks.into()
    }
}
