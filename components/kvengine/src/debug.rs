// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cmp,
    collections::{HashMap, VecDeque},
    ops::Deref as _,
    sync::Mutex,
};

use bytes::Bytes;
use txn_types::{LockType, TimeStamp};

use crate::{
    max_ts_by_cf,
    table::{self, BoundedDataSet as _, InnerKey, SkipOpTxnFileIteratorBuilder},
    CfStats, ColumnarLevelStats, LevelStats, ShardDataCore, ShardStats, ShardTag, SnapAccess,
    UserMeta, COLUMNAR_LEVELS, LOCK_CF, NUM_CFS, WRITE_CF,
};

impl ShardDataCore {
    pub fn print_lock_cf(
        &self,
        shard_tag: &ShardTag,
        lower_bound: InnerKey<'_>,
        upper_bound: InnerKey<'_>,
        bypass_locks: &txn_types::TsSet,
    ) -> bool /* has_lock */ {
        use txn_types::Lock;

        use crate::table::Iterator as _;

        let mut locks: Vec<LockCfItem> = vec![];

        let mut locks_map: HashMap<Bytes, (u64 /* version */, bool /* is_deleted */)> =
            HashMap::new();
        let mut insert_locks_map = |key: Bytes, version: u64, is_deleted: bool| {
            locks_map
                .entry(key)
                .and_modify(|e| {
                    debug_assert!(e.0 != version);
                    if e.0 < version {
                        *e = (version, is_deleted);
                    }
                })
                .or_insert((version, is_deleted));
        };

        for (idx, txn_file) in self.lock_txn_files.iter().enumerate() {
            let tag = format!("tf{}", idx);
            let lock = Lock::parse(txn_file.get_lock_val_prefix()).unwrap();
            let mut iter = table::SkipOpTxnFileIteratorBuilder::new(txn_file.clone(), false)
                .skip_check_not_exist()
                .build();
            iter.rewind();
            while iter.valid() {
                let key = iter.key();
                if lower_bound <= key && key < upper_bound {
                    let key = Bytes::copy_from_slice(key.deref());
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
                    let key = Bytes::copy_from_slice(key.deref());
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
        info!("{} print_lock_cf", shard_tag;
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
    pub fn print_mem_tbls(
        &self,
        tag: &ShardTag,
        ranges: &[(InnerKey<'_>, InnerKey<'_>)],
        start_ts: u64,
    ) {
        use std::collections::BTreeMap;

        use table::Iterator as _;

        let mut kv_map: BTreeMap<Bytes, (u64, Option<Bytes>)> = BTreeMap::new();
        let mut set_kv = |key: Bytes, val: Option<Bytes>, ver: u64| {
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
                    let mut it = SkipOpTxnFileIteratorBuilder::new(tf.clone(), false)
                        .skip_lock()
                        .skip_check_not_exist()
                        .build();
                    it.seek(start);
                    while it.valid() && it.key() < end {
                        let key = Bytes::copy_from_slice(it.key().deref());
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
                    let key = Bytes::copy_from_slice(it.key().deref());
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
                crc32.update(&key);
                crc32.update(&val);
            }
        }
        let checksum = crc32.finalize();
        info!("{} print_mem_tbls", tag;
            "kv" => kv,
            "kv_size" => kv_size,
            "checksum" => checksum,
            "ranges" => ?ranges,
            "start_ts" => start_ts,
            "skls" => ?skls,
            "txn_files" => ?txn_files);
    }

    pub fn print_write_cf(&self, shard_tag: &ShardTag, read_ts: u64) {
        let mut kvs: Vec<WriteCfItem> = vec![];
        let mut txn_files = vec![];

        let mut get_kv = |tag: String, iter: &mut dyn table::Iterator| {
            iter.rewind();
            while iter.valid() {
                let key = iter.key();
                let key = Bytes::copy_from_slice(key.deref());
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
                let mut it = SkipOpTxnFileIteratorBuilder::new(tf.clone(), false)
                    .skip_lock()
                    .skip_check_not_exist()
                    .build();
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

        info!("{} print_write_cf", shard_tag;
            "kvs" => ?kvs,
            "txn_files" => ?txn_files,
            "read_ts" => read_ts,
        );
    }
}

struct WriteCfItem {
    tag: String,
    key: Bytes,
    ver: u64,
    is_deleted: bool,
    start_ts: u64,
    commit_ts: u64,
}

impl std::fmt::Debug for WriteCfItem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}: {}:{}:{}, {}->{}",
            self.tag,
            log_wrappers::hex_encode_upper(&self.key),
            self.ver,
            self.is_deleted,
            self.start_ts,
            self.commit_ts
        )
    }
}

struct LockCfItem {
    tag: String,
    key: Bytes,
    ver: u64,
    is_deleted: bool,
    lock_info: Option<(LockType, TimeStamp, TimeStamp)>, // (lock_type, ts, min_commit_ts)
}

impl std::fmt::Debug for LockCfItem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}: {}:{}:{}, {:?}",
            self.tag,
            log_wrappers::hex_encode_upper(&self.key),
            self.ver,
            self.is_deleted,
            self.lock_info
        )
    }
}

const SNAP_HISTORY_SIZE: usize = 50;

lazy_static::lazy_static! {
    pub static ref SNAP_HISTORY: Mutex<VecDeque<SnapHistoryItem>> = Mutex::new(VecDeque::with_capacity(SNAP_HISTORY_SIZE));
}

pub struct SnapHistoryItem {
    pub read_ts: u64,
    pub lower_bound: Bytes,
    pub upper_bound: Bytes,
    pub bypass_locks: txn_types::TsSet,
    pub snap: SnapAccess,
}

impl std::fmt::Debug for SnapHistoryItem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SnapHistoryItem")
            .field("read_ts", &self.read_ts)
            .field(
                "lower_bound",
                &log_wrappers::hex_encode_upper(&self.lower_bound),
            )
            .field(
                "upper_bound",
                &log_wrappers::hex_encode_upper(&self.upper_bound),
            )
            .field("bypass_locks", &self.bypass_locks)
            .field("snap", &self.snap)
            .finish()
    }
}

#[allow(dead_code)]
pub fn add_snap_to_history(item: SnapHistoryItem) {
    let mut history = SNAP_HISTORY.lock().unwrap();
    if history.len() >= SNAP_HISTORY_SIZE {
        history.pop_front();
    }
    history.push_back(item);
}

#[allow(dead_code)]
pub fn print_snap_history() {
    let history = SNAP_HISTORY.lock().unwrap();
    for (i, item) in history.iter().rev().enumerate() {
        info!("snap history[{}]: {:?}", i, item);
        item.snap.print_write_cf(item.read_ts);
        item.snap.print_lock_cf(
            item.lower_bound.clone(),
            item.upper_bound.clone(),
            &item.bypass_locks,
        );
    }
}

#[allow(dead_code)]
impl super::ShardDataCore {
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
