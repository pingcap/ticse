// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

// Require "debug_assertions" to ensure that the tracer codes are not in
// release build.
#![cfg(all(
    debug_assertions,
    any(feature = "debug-trace-mem-table", feature = "debug-trace-shard-data")
))]

use std::{
    cmp,
    collections::{BTreeMap, HashMap},
    fmt,
    ops::Deref as _,
    sync::Arc,
};

use bytes::Bytes;
use crossbeam::queue::ArrayQueue;
use dashmap::DashMap;
use log_wrappers::{hex_encode, Value as LogValue};
use txn_types::{Lock, LockType, TimeStamp};

use crate::{
    max_ts_by_cf,
    table::{
        self, memtable, BoundedDataSet as _, InnerKey, Iterator as _, OwnedInnerKey,
        SkipOpTxnFileIterator, TxnFileIterator,
    },
    CfStats, ColumnarLevelStats, LevelStats, Shard, ShardDataCore, ShardStats, ShardTag,
    SnapAccess, UserMeta, COLUMNAR_LEVELS, LOCK_CF, NUM_CFS, WRITE_CF,
};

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

struct WriteCfItem {
    tag: String,
    key: OwnedInnerKey,
    ver: u64,
    is_deleted: bool,
    start_ts: u64,
    commit_ts: u64,
}

impl fmt::Debug for WriteCfItem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}: {:?}:{}:{}, {}->{}",
            self.tag, self.key, self.ver, self.is_deleted, self.start_ts, self.commit_ts
        )
    }
}

struct LockCfItem {
    tag: String,
    key: OwnedInnerKey,
    ver: u64,
    is_deleted: bool,
    lock_info: Option<(LockType, TimeStamp, TimeStamp)>, // (lock_type, ts, min_commit_ts)
}

impl fmt::Debug for LockCfItem {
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
        let mut locks: Vec<LockCfItem> = vec![];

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
            let txn_file_iter = TxnFileIterator::new(txn_file.clone(), false);
            let mut iter = SkipOpTxnFileIterator::new(txn_file_iter, false, true);
            iter.rewind();
            while iter.valid() {
                let key = iter.key();
                if lower_bound <= key && key < upper_bound {
                    let key = OwnedInnerKey::from(key);
                    locks.push(LockCfItem {
                        tag: tag.clone(),
                        key: key.clone(),
                        ver: txn_file.version(),
                        is_deleted: false,
                        lock_info: Some((lock.lock_type, lock.ts, lock.min_commit_ts)),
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
                        (l.lock_type, l.ts, l.min_commit_ts)
                    });
                    locks.push(LockCfItem {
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

    #[allow(dead_code)]
    pub fn dump_mem_tbls(
        &self,
        tag: &ShardTag,
        ranges: &[(InnerKey<'_>, InnerKey<'_>)],
        start_ts: u64,
    ) {
        let mut kv_map: BTreeMap<OwnedInnerKey, (u64, Option<Bytes>)> = BTreeMap::new();
        let mut set_kv = |key: OwnedInnerKey, val: Option<Bytes>, ver: u64| {
            if ver > start_ts {
                return;
            }
            kv_map
                .entry(key)
                .and_modify(|e| {
                    if e.0 < ver {
                        *e = (ver, val.clone());
                    }
                })
                .or_insert((ver, val));
        };

        let mut skls = vec![];
        let mut txn_files = vec![];

        for m in &self.mem_tbls {
            let mcf = m.get_cf(WRITE_CF);
            for tf in mcf.get_txn_files() {
                txn_files.push(tf.version());
                if tf.version() > start_ts {
                    continue;
                }
                for &(start, end) in ranges {
                    let txn_file_iter = TxnFileIterator::new(tf.clone(), false);
                    let mut it = SkipOpTxnFileIterator::new(txn_file_iter, true, true);
                    it.seek(start);
                    while it.valid() && it.key() < end {
                        let key = OwnedInnerKey::from(it.key());
                        let value = it.value();
                        let ver = value.version;
                        let val = (!value.is_deleted())
                            .then(|| Bytes::copy_from_slice(value.get_value()));
                        set_kv(key, val, ver);

                        it.next();
                    }
                }
            }

            let skl = mcf.get_skl();
            skls.push((skl.is_empty(), skl.size()));
            for &(start, end) in ranges {
                let mut it = skl.new_iterator(false);
                it.seek(start);
                while it.valid() && it.key() < end {
                    let key = OwnedInnerKey::from(it.key());
                    let value = it.value();
                    let ver = value.version;
                    let val =
                        (!value.is_deleted()).then(|| Bytes::copy_from_slice(value.get_value()));
                    set_kv(key, val, ver);

                    it.next_all_version();
                }
            }
        }

        let mut kv = 0;
        let mut kv_size = 0;
        let mut crc32 = crc32fast::Hasher::new();
        for (key, (_ver, val)) in kv_map {
            if let Some(val) = val {
                kv += 1;
                kv_size += key.len() + val.len();
                crc32.update(key.as_ref().deref());
                crc32.update(&val);
            }
        }
        let checksum = crc32.finalize();
        info!("{} dump_mem_tbls", tag;
            "kv" => kv,
            "kv_size" => kv_size,
            "checksum" => checksum,
            "ranges" => ?ranges,
            "start_ts" => start_ts,
            "skls" => ?skls,
            "txn_files" => ?txn_files);
    }

    pub fn dump_write_cf(&self, shard_tag: &ShardTag, read_ts: u64) {
        let mut kvs: Vec<WriteCfItem> = vec![];
        let mut txn_files = vec![];

        let mut get_kv = |tag: String, iter: &mut dyn table::Iterator| {
            iter.rewind();
            while iter.valid() {
                let key = OwnedInnerKey::from(iter.key());
                let val = iter.value();
                let um =
                    (!val.user_meta().is_empty()).then(|| UserMeta::from_slice(val.user_meta()));
                let (start_ts, commit_ts) =
                    um.map(|um| (um.start_ts, um.commit_ts)).unwrap_or_default();
                kvs.push(WriteCfItem {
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

impl ShardDataCore {
    #[allow(dead_code)]
    pub fn get_stats(&self) -> ShardStats {
        let mut total_size = 0;
        let mut tbl_index_size = 0;
        let mut in_mem_tbl_index_size = 0;
        let mut tbl_filter_size = 0;
        let mut in_mem_tbl_filter_size = 0;
        let mut max_ts = 0;
        let mut entries = 0;
        let mut old_entries = 0;
        let mut tombs = 0; // for WRITE_CF only
        let mut kv_size = 0; // for WRITE_CF only
        let mut open_files = 0;
        let data = self;
        let mem_table_count = data.mem_tbls.len();
        let mut mem_table_size = 0;
        for mem_tbl in data.mem_tbls.as_slice() {
            mem_table_size += mem_tbl.size();
            max_ts = cmp::max(max_ts, mem_tbl.data_max_ts());
        }
        total_size += mem_table_size;
        let mut partial_l0s = 0;
        let mut shared_blob_tables = 0;
        let l0_table_count = data.l0_tbls.len();
        let mut l0_table_size = 0;
        let mut l0_cf_table_size = [0; NUM_CFS];
        let mut total_blob_size = 0;
        let mut in_use_blob_size = 0;
        let blob_table_count = data.blob_tbl_map.len();
        // FIXME: Calculate the total size of blob files.
        let mut blob_table_size = 0;
        let shard_bound = self.range.data_bound();
        for v in data.blob_tbl_map.values() {
            if shard_bound.contains_bound(v.data_bound()) {
                blob_table_size += v.size();
            } else {
                blob_table_size += v.size() / 2;
                shared_blob_tables += 1;
            }
        }
        total_blob_size += blob_table_size;
        for l0_tbl in data.l0_tbls.as_slice() {
            if shard_bound.contains_bound(l0_tbl.data_bound()) {
                l0_table_size += l0_tbl.size();
            } else {
                // TODO: estimate size by number of blocks in table.
                l0_table_size += l0_tbl.size() / 2;
                partial_l0s += 1;
            }
            for cf in 0..NUM_CFS {
                if let Some(cf_tbl) = l0_tbl.get_cf(cf) {
                    tbl_index_size += cf_tbl.index_size();
                    tbl_filter_size += cf_tbl.filter_size();
                    in_mem_tbl_filter_size += cf_tbl.in_mem_filter_size();
                    max_ts = max_ts_by_cf(max_ts, cf, cf_tbl.max_ts);
                    entries += cf_tbl.entries as usize;
                    old_entries += cf_tbl.old_entries as usize;
                    if cf == WRITE_CF {
                        tombs += cf_tbl.tombs as usize;
                        kv_size += cf_tbl.kv_size;
                        cf_tbl.expire_cache(0);
                        if cf_tbl.has_open_file() {
                            open_files += 1;
                        }
                    }
                    in_use_blob_size += cf_tbl.total_blob_size();

                    if shard_bound.contains_bound(cf_tbl.data_bound()) {
                        l0_cf_table_size[cf] += cf_tbl.size();
                    } else {
                        l0_cf_table_size[cf] += cf_tbl.size() / 2;
                    }
                }
            }
        }
        total_size += l0_table_size;
        let mut partial_tbls = 0;
        let mut cfs = vec![];
        for cf in 0..NUM_CFS {
            let scf = data.get_cf(cf);
            let mut cf_stat = CfStats { levels: vec![] };
            for l in scf.levels.as_slice() {
                let mut level_stats = LevelStats::default();
                level_stats.level = l.level;
                level_stats.num_tables = l.tables.len();
                for t in l.tables.as_slice() {
                    t.expire_cache(l.level);
                    if t.has_open_file() {
                        open_files += 1;
                    }
                    if shard_bound.contains_bound(t.data_bound()) {
                        level_stats.data_size += t.size();
                        level_stats.index_size += t.index_size();
                        level_stats.in_mem_index_size += t.in_mem_index_size();
                        level_stats.filter_size += t.filter_size();
                        level_stats.in_mem_filter_size += t.in_mem_filter_size();
                        level_stats.entries += t.entries as usize;
                        level_stats.old_entries += t.old_entries as usize;
                        if cf == WRITE_CF {
                            level_stats.tombs += t.tombs as usize;
                            level_stats.kv_size += t.kv_size;
                        }
                        level_stats.in_use_blob_size += t.total_blob_size();
                    } else {
                        level_stats.data_size += t.size() / 2;
                        level_stats.index_size += t.index_size() / 2;
                        level_stats.filter_size += t.filter_size() / 2;
                        level_stats.entries += t.entries as usize / 2;
                        level_stats.old_entries += t.old_entries as usize / 2;
                        if cf == WRITE_CF {
                            level_stats.tombs += t.tombs as usize / 2;
                            level_stats.kv_size += t.kv_size / 2;
                        }
                        partial_tbls += 1;
                        level_stats.in_use_blob_size += t.total_blob_size() / 2;
                    }
                    level_stats.max_ts = max_ts_by_cf(level_stats.max_ts, cf, t.max_ts);
                }
                total_size += level_stats.data_size;
                tbl_index_size += level_stats.index_size;
                in_mem_tbl_index_size += level_stats.in_mem_index_size;
                tbl_filter_size += level_stats.filter_size;
                in_mem_tbl_filter_size += level_stats.in_mem_filter_size;
                max_ts = cmp::max(max_ts, level_stats.max_ts);
                entries += level_stats.entries;
                old_entries += level_stats.old_entries;
                tombs += level_stats.tombs;
                kv_size += level_stats.kv_size;
                in_use_blob_size += level_stats.in_use_blob_size;
                cf_stat.levels.push(level_stats);
            }
            cfs.push(cf_stat);
        }
        let mut col_levels_stats = vec![];
        for cl in data.col_levels.levels.as_slice() {
            let mut level_stats = LevelStats::default();
            level_stats.level = cl.level;
            for tbl in cl.files.as_slice() {
                level_stats.columnar_size += tbl.size();
            }
            col_levels_stats.push(level_stats);
        }
        total_size += in_use_blob_size;
        // let priority = self.compaction_priority.read().unwrap().clone();
        // let compaction_cf = priority.as_ref().map_or(0, |x| x.cf());
        // let compaction_level = priority.as_ref().map_or(0, |x| x.level());
        // let compaction_score = priority.as_ref().map_or(0f64, |x| x.score());
        // let pending_ops = self.pending_ops.read().unwrap();
        let txn_file_locks = data.lock_txn_files.len();
        let schema_version = data
            .schema_file
            .as_ref()
            .map(|sf| sf.get_version())
            .unwrap_or_default();
        let mut columnar_levels = vec![ColumnarLevelStats::default(); COLUMNAR_LEVELS];
        for (i, l) in data.col_levels.levels.iter().enumerate() {
            columnar_levels[i].num_files = l.files.len();
            columnar_levels[i].data_size = l.files.iter().map(|c| c.get_file().size()).sum();
        }
        ShardStats {
            // id: self.id,
            // ver: self.ver,
            start: self.outer_start.clone(),
            end: self.outer_end.clone(),
            inner_key_off: self.inner_key_off,
            // active: self.is_active(),
            // compacting: self.is_compacting(),
            // flushed: self.get_initial_flushed(),
            mem_table_count,
            mem_table_size,
            l0_table_count,
            blob_table_count,
            l0_table_size,
            l0_cf_table_size,
            total_blob_size,
            in_use_blob_size,
            cfs,
            col_levels_stats,
            // base_version: self.get_base_version(),
            // meta_sequence: self.get_meta_sequence(),
            // write_sequence: self.get_write_sequence(),
            total_size,
            index_size: tbl_index_size,
            in_mem_index_size: in_mem_tbl_index_size,
            filter_size: tbl_filter_size,
            in_mem_filter_size: in_mem_tbl_filter_size,
            max_ts,
            entries,
            old_entries,
            tombs,
            kv_size,
            open_files,
            partial_l0s,
            shared_blob_tables,
            partial_tbls,
            // compaction_cf,
            // compaction_level,
            // compaction_score,
            has_over_bound_data: data.has_over_bound_data(),
            // has_del_prefixes: !pending_ops.del_prefixes.is_empty(),
            // ready_to_destroy_range: Self::ready_to_destroy_range(&pending_ops.del_prefixes,
            // &data), truncate_ts: pending_ops.truncate_ts.map(|x| x.inner()),
            // trim_over_bound: pending_ops.trim_over_bound,
            txn_file_locks,
            schema_version,
            columnar_levels,
            ..Default::default()
        }
    }
}
