// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

// Require "debug_assertions" to ensure that the tracer codes are not in
// release build.
#![cfg(debug_assertions)]

#[cfg(feature = "debug-trace-mem-table")]
pub mod mem_tbl {
    use std::{fmt, sync::Arc};

    use crossbeam::queue::ArrayQueue;
    use dashmap::DashMap;
    use log_wrappers::hex_encode;

    use crate::{table::memtable, Shard};

    const RAFT_LOG_QUEUE_CAP: usize = 1024;
    const MEM_TABLE_ACTION_QUEUE_CAP_PER_REGION: usize = 64;

    enum MemTableActionType {
        Write,
        Switch,
    }

    impl fmt::Debug for MemTableActionType {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            match self {
                MemTableActionType::Write => write!(f, "write"),
                MemTableActionType::Switch => write!(f, "switch"),
            }
        }
    }

    struct MemTableProp {
        skl_size: u64,
        txn_files_size: u64,
        prefixed_size: u64,
    }

    impl fmt::Debug for MemTableProp {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(
                f,
                "size:{}+{},{}",
                self.skl_size, self.txn_files_size, self.prefixed_size
            )
        }
    }

    pub struct MemTableAction {
        store_id: u64,
        log_idx: u64,
        prop: MemTableProp,
        ty: MemTableActionType,
    }

    impl fmt::Debug for MemTableAction {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(
                f,
                "{}:{} {:?} {:?}",
                self.store_id, self.log_idx, self.ty, self.prop
            )
        }
    }

    type MemTableActionsMap = DashMap<u64 /* region_id */, Arc<ArrayQueue<MemTableAction>>>;

    struct RaftLog {
        region_id: u64,
        store_id: u64,
        log_idx: u64,
        data: Vec<u8>,
    }

    impl fmt::Debug for RaftLog {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(
                f,
                "{}:{}:{} {}",
                self.store_id,
                self.region_id,
                self.log_idx,
                hex_encode(&self.data)
            )
        }
    }

    pub struct Tracer {
        mem_table_actions: MemTableActionsMap,
        raft_logs: ArrayQueue<RaftLog>,
    }

    impl Default for Tracer {
        fn default() -> Self {
            Self {
                mem_table_actions: Default::default(),
                raft_logs: ArrayQueue::new(RAFT_LOG_QUEUE_CAP),
            }
        }
    }

    lazy_static::lazy_static! {
        pub static ref TRACER: Tracer = Tracer::default();
    }

    impl Tracer {
        fn trace_mem_table(
            &self,
            shard: &Shard,
            mem_tbl: &memtable::CfTable,
            prefixed_mem_tbl_size: u64,
            log_idx: u64,
            ty: MemTableActionType,
            raft_log: &[u8],
        ) {
            let store_id = shard.engine_id;
            let region_id = shard.id;
            let (skl_size, txn_files_size) = mem_tbl.skl_and_txn_files_size();
            let mem_tbl_action = MemTableAction {
                store_id,
                log_idx,
                prop: MemTableProp {
                    skl_size,
                    txn_files_size,
                    prefixed_size: prefixed_mem_tbl_size,
                },
                ty,
            };
            let mem_tbl_queue = self
                .mem_table_actions
                .entry(region_id)
                .or_insert_with(|| Arc::new(ArrayQueue::new(MEM_TABLE_ACTION_QUEUE_CAP_PER_REGION)))
                .value()
                .clone();
            mem_tbl_queue.force_push(mem_tbl_action);

            self.raft_logs.force_push(RaftLog {
                region_id,
                store_id,
                log_idx,
                data: raft_log.to_vec(),
            });
        }

        pub fn drain_mem_table_actions(&self, region_id: u64) -> Vec<MemTableAction> {
            let Some(queue) = self
                .mem_table_actions
                .get(&region_id)
                .map(|x| x.value().clone())
            else {
                return vec![];
            };
            let mut actions = Vec::with_capacity(queue.len());
            while let Some(action) = queue.pop() {
                actions.push(action);
            }
            actions
        }

        fn drain_raft_logs(&self, region_id: u64, log_idx: Option<u64>) -> Vec<RaftLog> {
            let mut res = Vec::with_capacity(self.raft_logs.len());
            while let Some(raft_log) = self.raft_logs.pop() {
                if raft_log.region_id == region_id
                    && log_idx.map_or(true, |log_idx| raft_log.log_idx == log_idx)
                {
                    res.push(raft_log);
                }
            }
            res
        }
    }

    pub(crate) fn trace_write_mem_table(
        shard: &Shard,
        mem_tbl: &memtable::CfTable,
        prefixed_mem_tbl_size: u64, // May not be equal to skl_size + txn_files_size.
        log_idx: u64,
        raft_log: &[u8],
    ) {
        TRACER.trace_mem_table(
            shard,
            mem_tbl,
            prefixed_mem_tbl_size,
            log_idx,
            MemTableActionType::Write,
            raft_log,
        );
    }

    pub(crate) fn trace_switch_mem_table(shard: &Shard, mem_tbl: &memtable::CfTable, log_idx: u64) {
        TRACER.trace_mem_table(shard, mem_tbl, 0, log_idx, MemTableActionType::Switch, &[]);
    }

    pub(crate) fn dump_mem_table_actions(region_id: u64) {
        let actions = TRACER.drain_mem_table_actions(region_id);
        info!("mem table actions: region {}: {:?}", region_id, actions);
    }

    pub(crate) fn dump_raft_logs(region_id: u64) {
        let raft_logs = TRACER.drain_raft_logs(region_id, None);
        info!("raft logs: {}: {:?}", region_id, raft_logs);
    }
}

#[cfg(feature = "debug-trace-mem-table")]
pub(crate) use mem_tbl::{
    dump_mem_table_actions, dump_raft_logs, trace_switch_mem_table, trace_write_mem_table,
};

#[cfg(feature = "debug-trace-shard-data")]
pub mod shard_data {
    use std::{collections::HashMap, fmt};

    use bytes::Bytes;
    use crossbeam::queue::ArrayQueue;
    use log_wrappers::Value as LogValue;
    use txn_types::{Lock, LockType, TimeStamp};

    use crate::{
        table::{
            self, InnerKey, Iterator as _, OwnedInnerKey, SkipOpTxnFileIterator, TxnFileIterator,
        },
        ShardDataCore, ShardTag, SnapAccess, UserMeta, LOCK_CF, WRITE_CF,
    };

    struct WriteCfRecord {
        tag: String,
        key: OwnedInnerKey,
        ver: u64,
        is_deleted: bool,
        start_ts: u64,
        commit_ts: u64,
    }

    impl fmt::Debug for WriteCfRecord {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(
                f,
                "{}: {:?}:{}:{}, {}->{}",
                self.tag, self.key, self.ver, self.is_deleted, self.start_ts, self.commit_ts
            )
        }
    }

    #[derive(Clone)]
    struct LockInfoLite {
        ty: LockType,
        ts: TimeStamp,
        min_commit_ts: TimeStamp,
    }

    impl fmt::Debug for LockInfoLite {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "{:?},{},{}", self.ty, self.ts, self.min_commit_ts)
        }
    }

    impl From<&txn_types::Lock> for LockInfoLite {
        fn from(lock: &txn_types::Lock) -> Self {
            LockInfoLite {
                ty: lock.lock_type,
                ts: lock.ts,
                min_commit_ts: lock.min_commit_ts,
            }
        }
    }

    struct LockCfRecord {
        tag: String,
        key: OwnedInnerKey,
        ver: u64,
        is_deleted: bool,
        lock_info: Option<LockInfoLite>,
    }

    impl fmt::Debug for LockCfRecord {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(
                f,
                "{}: {:?}:{}:{}, {:?}",
                self.tag, self.key, self.ver, self.is_deleted, self.lock_info
            )
        }
    }

    const SNAP_HISTORY_CAP: usize = 256;

    lazy_static::lazy_static! {
        static ref SNAP_HISTORY: ArrayQueue<SnapHistoryRecord> = ArrayQueue::new(SNAP_HISTORY_CAP);
    }

    pub struct SnapHistoryRecord {
        pub read_ts: u64,
        pub outer_lower_bound: Bytes,
        pub outer_upper_bound: Bytes,
        pub bypass_locks: txn_types::TsSet,
        pub snap: SnapAccess,
    }

    impl fmt::Debug for SnapHistoryRecord {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("SnapHistoryRecord")
                .field("read_ts", &self.read_ts)
                .field("outer_lower_bound", &LogValue::key(&self.outer_lower_bound))
                .field("outer_upper_bound", &LogValue::key(&self.outer_upper_bound))
                .field("bypass_locks", &self.bypass_locks)
                .field("snap", &self.snap)
                .finish()
        }
    }

    pub fn trace_snap_access(
        read_ts: u64,
        outer_lower_bound: Bytes,
        outer_upper_bound: Bytes,
        bypass_locks: txn_types::TsSet,
        snap: SnapAccess,
    ) {
        let record = SnapHistoryRecord {
            read_ts,
            outer_lower_bound,
            outer_upper_bound,
            bypass_locks,
            snap,
        };
        SNAP_HISTORY.force_push(record);
    }

    pub fn dump_snap_history() {
        info!("dump snap history");

        let mut i = 0;
        while let Some(record) = SNAP_HISTORY.pop() {
            info!("snap history[{}]: {:?}", i, record);
            record.snap.dump_write_cf(record.read_ts);
            record.snap.dump_lock_cf(
                record.outer_lower_bound.clone(),
                record.outer_upper_bound.clone(),
                &record.bypass_locks,
            );

            i += 1;
        }
    }

    impl ShardDataCore {
        pub fn dump_lock_cf(
            &self,
            shard_tag: &ShardTag,
            lower_bound: InnerKey<'_>,
            upper_bound: InnerKey<'_>,
            bypass_locks: &txn_types::TsSet,
        ) -> bool /* has_lock */ {
            let mut locks: Vec<LockCfRecord> = vec![];

            let mut locks_map: HashMap<OwnedInnerKey, (u64 /* version */, bool /* is_deleted */)> =
                HashMap::new();
            let mut insert_locks_map = |key: OwnedInnerKey, version: u64, is_deleted: bool| {
                locks_map
                    .entry(key)
                    .and_modify(|e| {
                        assert_ne!(e.0, version);
                        if e.0 < version {
                            *e = (version, is_deleted);
                        }
                    })
                    .or_insert((version, is_deleted));
            };

            for (idx, txn_file) in self.lock_txn_files.iter().enumerate() {
                let tag = format!("tf{}", idx);
                let lock = Lock::parse(txn_file.get_lock_val_prefix()).unwrap();
                let lock_info = LockInfoLite::from(&lock);
                let txn_file_iter = TxnFileIterator::new(txn_file.clone(), false);
                let mut iter = SkipOpTxnFileIterator::new(txn_file_iter, false, true);
                iter.rewind();
                while iter.valid() {
                    let key = iter.key();
                    if lower_bound <= key && key < upper_bound {
                        let key = OwnedInnerKey::from(key);
                        locks.push(LockCfRecord {
                            tag: tag.clone(),
                            key: key.clone(),
                            ver: txn_file.version(),
                            is_deleted: false,
                            lock_info: Some(lock_info.clone()),
                        });
                        insert_locks_map(key, txn_file.version(), false);
                    }
                    iter.next();
                }
            }

            let mut get_locks = |tag: String, iter: &mut dyn table::Iterator| {
                iter.rewind();
                while iter.valid() {
                    let key = iter.key();
                    if lower_bound <= key && key < upper_bound {
                        let key = OwnedInnerKey::from(key);
                        let val = iter.value();
                        let lock_info = (!val.is_deleted()).then(|| {
                            let l = Lock::parse(val.get_value()).unwrap();
                            LockInfoLite::from(&l)
                        });
                        locks.push(LockCfRecord {
                            tag: tag.clone(),
                            key: key.clone(),
                            ver: val.version,
                            is_deleted: val.is_deleted(),
                            lock_info,
                        });
                        insert_locks_map(key, val.version, val.is_deleted());
                    }
                    iter.next_all_version();
                }
            };

            for (idx, mem_tbl) in self.mem_tbls.iter().enumerate() {
                let tag = format!("m{idx}");
                let mut iter = mem_tbl.get_cf(LOCK_CF).new_iterator(false);
                get_locks(tag, iter.as_mut());
            }

            for (idx, l0) in self.l0_tbls.iter().enumerate() {
                if let Some(tbl) = &l0.get_cf(LOCK_CF) {
                    let tag = format!("l0.{idx}");
                    let mut iter = tbl.new_iterator(false, false);
                    get_locks(tag, iter.as_mut());
                }
            }

            for lh in self.get_cf(LOCK_CF).levels.as_slice() {
                for (idx, tbl) in lh.tables.iter().enumerate() {
                    let tag = format!("l{}.{}", lh.level, idx);
                    let mut iter = tbl.new_iterator(false, false);
                    get_locks(tag, iter.as_mut());
                }
            }

            let has_lock = locks_map
                .iter()
                .any(|(_key, &(_version, is_deleted))| !is_deleted);
            info!("{} dump_lock_cf", shard_tag;
                "has_lock" => has_lock,
                "locks" => ?locks,
                "locks_map" => ?locks_map,
                "range" => ?self.range,
                "lower_bound" => ?lower_bound,
                "upper_bound" => ?upper_bound,
                "bypass_locks" => ?bypass_locks);

            has_lock
        }

        pub fn dump_write_cf(&self, shard_tag: &ShardTag, read_ts: u64) {
            let mut kvs: Vec<WriteCfRecord> = vec![];
            let mut txn_files = vec![];

            let mut get_kv = |tag: String, iter: &mut dyn table::Iterator| {
                iter.rewind();
                while iter.valid() {
                    let key = OwnedInnerKey::from(iter.key());
                    let val = iter.value();
                    let um = (!val.user_meta().is_empty())
                        .then(|| UserMeta::from_slice(val.user_meta()));
                    let (start_ts, commit_ts) =
                        um.map(|um| (um.start_ts, um.commit_ts)).unwrap_or_default();
                    kvs.push(WriteCfRecord {
                        tag: tag.clone(),
                        key,
                        ver: val.version,
                        is_deleted: val.is_deleted(),
                        start_ts,
                        commit_ts,
                    });
                    iter.next_all_version();
                }
            };

            for (idx, mem_tbl) in self.mem_tbls.iter().enumerate() {
                let mcf = mem_tbl.get_cf(WRITE_CF);

                {
                    let tag = format!("sk{idx}");
                    let mut iter = mcf.get_skl().new_iterator(false);
                    get_kv(tag, &mut iter);
                }

                for (tf_idx, tf) in mcf.get_txn_files().iter().enumerate() {
                    let tag = format!("tf{idx}_{tf_idx}");
                    txn_files.push((tag.clone(), tf.clone()));
                    let it = TxnFileIterator::new(tf.clone(), false);
                    let mut it = SkipOpTxnFileIterator::new(it, true, true);
                    get_kv(tag, &mut it);
                }
            }

            for (idx, l0) in self.l0_tbls.iter().enumerate() {
                if let Some(tbl) = &l0.get_cf(WRITE_CF) {
                    let tag = format!("l0.{idx}");
                    let mut iter = tbl.new_iterator(false, false);
                    get_kv(tag, iter.as_mut());
                }
            }

            for lh in self.get_cf(WRITE_CF).levels.as_slice() {
                for (idx, tbl) in lh.tables.iter().enumerate() {
                    let tag = format!("l{}.{}", lh.level, idx);
                    let mut iter = tbl.new_iterator(false, false);
                    get_kv(tag, iter.as_mut());
                }
            }

            info!("{} dump_write_cf", shard_tag;
                "kvs" => ?kvs,
                "txn_files" => ?txn_files,
                "read_ts" => read_ts,
            );
        }
    }
}

#[cfg(feature = "debug-trace-shard-data")]
pub use shard_data::{dump_snap_history, trace_snap_access};
