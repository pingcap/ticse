// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

use bytes::{Buf, Bytes};
use collections::HashMap;
use kvenginepb::TxnFileRef;
use kvproto::kvrpcpb;
use log_wrappers::Value;
use protobuf::Message;
use tikv_util::box_err;

use crate::{
    DEL_PREFIXES_KEY, DeletePrefixes, FtsPendingWork, ShardMeta, ShardTag, TXN_FILE_REF, UserMeta,
    table::{InnerKey, SnapVersion, TxnFile},
};

/// A helper function to evenly distribute `total` into `count` parts.
/// Note: when `total` <= `count`, return `[1; total]`.
pub fn evenly_distribute(total: usize, count: usize) -> Vec<usize> {
    debug_assert!(count > 0);
    if total <= count {
        return vec![1; total];
    }
    let quotient = total / count;
    let remainder = total % count;
    let mut ret = vec![quotient; count];
    for i in 0..remainder {
        ret[i] += 1;
    }
    ret
}

pub fn new_l0_create_pb(
    id: u64,
    smallest: Vec<u8>,
    biggest: Vec<u8>,
    size: u32,
) -> kvenginepb::L0Create {
    let mut l0_create = kvenginepb::L0Create::new();
    l0_create.set_id(id);
    l0_create.set_smallest(smallest);
    l0_create.set_biggest(biggest);
    l0_create.set_size(size);
    l0_create
}

pub fn new_table_create_pb(
    id: u64,
    level: u32,
    cf: i32,
    smallest: Vec<u8>,
    biggest: Vec<u8>,
    meta_offset: u32,
) -> kvenginepb::TableCreate {
    let mut tbl_create = kvenginepb::TableCreate::new();
    tbl_create.set_id(id);
    tbl_create.set_level(level);
    tbl_create.set_cf(cf);
    tbl_create.set_smallest(smallest);
    tbl_create.set_biggest(biggest);
    tbl_create.set_meta_offset(meta_offset);
    tbl_create
}

pub fn new_blob_create_pb(
    id: u64,
    smallest: Vec<u8>,
    biggest: Vec<u8>,
    meta_offset: u32,
) -> kvenginepb::BlobCreate {
    let mut blob_create = kvenginepb::BlobCreate::new();
    blob_create.set_id(id);
    blob_create.set_smallest(smallest);
    blob_create.set_biggest(biggest);
    blob_create.set_meta_offset(meta_offset);
    blob_create
}

pub fn new_columnar_create_pb(
    id: u64,
    level: u32,
    smallest: Vec<u8>,
    biggest: Vec<u8>,
    meta_offset: u32,
    snap_version: Option<SnapVersion>,
) -> kvenginepb::ColumnarCreate {
    let mut col_create = kvenginepb::ColumnarCreate::new();
    col_create.set_id(id);
    col_create.set_level(level);
    col_create.set_smallest(smallest);
    col_create.set_biggest(biggest);
    col_create.set_meta_offset(meta_offset);
    col_create.set_snap_version(snap_version.map(|v| v.into_inner()).unwrap_or(0));
    col_create
}

pub fn new_vector_index_file_pb(
    id: u64,
    snap_version: SnapVersion,
    smallest: Vec<u8>,
    biggest: Vec<u8>,
    offset: u32,
) -> kvenginepb::VectorIndexFile {
    let mut vec_idx_file = kvenginepb::VectorIndexFile::new();
    vec_idx_file.set_id(id);
    vec_idx_file.set_snap_version(snap_version.into_inner());
    vec_idx_file.set_smallest(smallest);
    vec_idx_file.set_biggest(biggest);
    vec_idx_file.set_meta_offset(offset);
    vec_idx_file
}

#[inline]
pub fn is_same_vector_index(a: &kvenginepb::VectorIndex, b: &kvenginepb::VectorIndex) -> bool {
    a.table_id == b.table_id && a.index_id == b.index_id && a.col_id == b.col_id
}

#[inline]
pub fn is_matched_vector_index(
    a: &kvenginepb::VectorIndex,
    b: &kvenginepb::UpdateVectorIndex,
) -> bool {
    a.table_id == b.table_id && a.index_id == b.index_id && a.col_id == b.col_id
}

pub fn append_fts_update(cs: &mut kvenginepb::ChangeSet, update: kvenginepb::FtsUpdate) {
    if is_fts_update_empty(&update) {
        return;
    }
    let target = cs.mut_fts_update();
    merge_fts_update(target, update);
}

fn merge_fts_update(target: &mut kvenginepb::FtsUpdate, mut source: kvenginepb::FtsUpdate) {
    if source.get_set_snap_version() > target.get_set_snap_version() {
        target.set_set_snap_version(source.get_set_snap_version());
    }
    for idx in source.take_remove_tracked_indexes().into_iter() {
        target.mut_remove_tracked_indexes().push(idx);
    }
    for idx in source.take_add_tracked_indexes().into_iter() {
        target.mut_add_tracked_indexes().push(idx);
    }
    for file in source.take_l0_add_files().into_iter() {
        target.mut_l0_add_files().push(file);
    }
    target
        .mut_l0_remove_files()
        .extend(source.take_l0_remove_files());
    for file in source.take_l1_add_files().into_iter() {
        target.mut_l1_add_files().push(file);
    }
    target
        .mut_l1_remove_files()
        .extend(source.take_l1_remove_files());
    for file in source.take_l2_add_files().into_iter() {
        target.mut_l2_add_files().push(file);
    }
    target
        .mut_l2_remove_files()
        .extend(source.take_l2_remove_files());
}

fn is_fts_update_empty(update: &kvenginepb::FtsUpdate) -> bool {
    update.get_set_snap_version() == 0
        && update.get_add_tracked_indexes().is_empty()
        && update.get_remove_tracked_indexes().is_empty()
        && update.get_l0_add_files().is_empty()
        && update.get_l0_remove_files().is_empty()
        && update.get_l1_add_files().is_empty()
        && update.get_l1_remove_files().is_empty()
        && update.get_l2_add_files().is_empty()
        && update.get_l2_remove_files().is_empty()
}

pub fn patch_remove_to_fts_update(cs: &mut kvenginepb::ChangeSet, pending: &FtsPendingWork) {
    if !pending.has_removes() {
        return;
    }
    let update = cs.mut_fts_update();
    update
        .mut_l0_remove_files()
        .extend(pending.remove_l0.iter().copied());
    update
        .mut_l1_remove_files()
        .extend(pending.remove_l1.iter().copied());
    update
        .mut_l2_remove_files()
        .extend(pending.remove_l2.iter().copied());
}

/// Helper for merging or splitting properties.
///
/// Currently only delete prefixes are handled.
///
/// Splitting properties is necessary for the following scenarios:
/// 1. `preprocess_pending_splits` (`build_split_pb`).
///
/// Merging properties is necessary for the following scenarios:
/// 1. `ShardMeta.commit_merge` (merge `ShardMeta` on region merge).
/// 2. `kvengine::Engine::commit_merge` (merge `Shard` on region merge).
/// 3. `restore_keyspace::BackupCluster::gather_sstables` (merge `ShardMeta` on
///    merging backup regions).
pub struct PropertiesHelper {
    del_prefixes: DeletePrefixes,
    txn_file_refs: BTreeMap<u64, TxnFileRef>,

    /// Prefix of shard range, see `ShardRange::prefix()`.
    range_prefix: Vec<u8>,
    /// Whether to rewrite range prefix of `del_prefixes`.
    /// When enabled, range prefix of `del_prefixes` to be merged will be
    /// rewritten to `range_prefix`.
    rewrite_range_prefix: bool,
}

impl PropertiesHelper {
    pub fn new_from_shard_meta(meta: &ShardMeta) -> Self {
        Self::new(
            meta.get_property(DEL_PREFIXES_KEY),
            meta.current_txn_file_refs.clone(),
            meta.range.keyspace_id,
            meta.range.keyspace_prefix().to_owned(),
        )
    }

    fn new(
        del_prefixes_bytes: Option<Bytes>,
        txn_file_refs: BTreeMap<u64, TxnFileRef>,
        keyspace_id: u32,
        range_prefix: Vec<u8>,
    ) -> Self {
        let del_prefixes = if let Some(bs) = del_prefixes_bytes {
            DeletePrefixes::unmarshal(bs.chunk(), keyspace_id)
        } else {
            DeletePrefixes::new_with_keyspace_id(keyspace_id)
        };
        Self {
            del_prefixes,
            txn_file_refs,
            range_prefix,
            rewrite_range_prefix: false,
        }
    }

    pub fn set_rewrite_range_prefix(&mut self, rewrite_range_prefix: bool) {
        self.rewrite_range_prefix = rewrite_range_prefix;
    }

    pub fn merge_shard_meta(&mut self, other: &ShardMeta) {
        self.merge(
            other
                .get_property(DEL_PREFIXES_KEY)
                .map(|prop| prop.to_vec()),
            other.range.keyspace_id,
        );
    }

    // TODO: pub fn merge_shard(..)

    fn merge(&mut self, del_prefixes_bytes: Option<Vec<u8>>, keyspace_id: u32) {
        // `self.del_prefixes.inner_key_off` & `inner_key_off` are not necessarily
        // equal.
        if let Some(bs) = del_prefixes_bytes {
            let mut del_prefixes = DeletePrefixes::unmarshal(&bs, keyspace_id);
            if self.rewrite_range_prefix
                && del_prefixes.keyspace_prefix_len > 0
                && del_prefixes.keyspace_prefix_len == self.range_prefix.len()
            {
                del_prefixes.rewrite_range_prefix(&self.range_prefix);
            }
            self.del_prefixes.merge(&del_prefixes);
        }
    }

    pub fn build_to_shard_meta(&self, meta: &mut ShardMeta) {
        if !self.del_prefixes.prefixes.is_empty() {
            info!(
                "{} PropertiesMerger.build_to_shard_meta: {:?}",
                meta.tag(),
                self.del_prefixes
            );
            meta.set_property(DEL_PREFIXES_KEY, &self.del_prefixes.marshal());
        }
    }

    fn split(&self, start_key: &[u8], end_key: &[u8]) -> DeletePrefixes {
        self.del_prefixes.build_split(start_key, end_key)
    }

    pub fn split_to_properties(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        new_ver: u64,
        props: &mut kvenginepb::Properties,
    ) {
        let split_del_prefixes = self.split(start_key, end_key);
        if !split_del_prefixes.is_empty() {
            props.mut_keys().push(DEL_PREFIXES_KEY.to_owned());
            props.mut_values().push(split_del_prefixes.marshal());
        }

        let child_lower = InnerKey::from_outer_key(start_key);
        let child_upper = InnerKey::from_outer_end_key(end_key);
        let mut child_refs = kvenginepb::TxnFileRefs::new();
        for txn_file_ref in self.txn_file_refs.values() {
            if txn_file_ref.is_split_cleanup_tombstone() {
                continue;
            }
            let child_ref =
                split_txn_file_ref_for_child(txn_file_ref, new_ver, child_lower, child_upper);
            if let Some(child_ref) = child_ref {
                child_refs.mut_txn_file_refs().push(child_ref);
            }
        }
        if !child_refs.get_txn_file_refs().is_empty() {
            props.mut_keys().push(TXN_FILE_REF.to_owned());
            props
                .mut_values()
                .push(child_refs.write_to_bytes().unwrap());
        }
    }
}

fn split_txn_file_ref_for_child(
    txn_file_ref: &TxnFileRef,
    new_ver: u64,
    child_lower: InnerKey<'_>,
    child_upper: InnerKey<'_>,
) -> Option<TxnFileRef> {
    if txn_file_ref.is_split_cleanup_tombstone() {
        return None;
    }

    let new_lower = std::cmp::max(txn_file_ref.get_inner_lower_bound(), &*child_lower);
    let new_upper = std::cmp::min(txn_file_ref.get_inner_upper_bound(), &*child_upper);
    if new_lower >= new_upper {
        return None;
    }

    let mut child_ref = txn_file_ref.clone();
    child_ref.set_shard_ver(new_ver);
    child_ref.set_inner_lower_bound(new_lower.to_vec());
    child_ref.set_inner_upper_bound(new_upper.to_vec());

    if txn_file_ref.is_locked() {
        assert!(
            txn_file_ref.has_exact_chunk_refs(),
            "split lock txn file ref without exact chunk refs: {:?}",
            txn_file_ref
        );
        let mut child_chunk_ids = Vec::new();
        let mut child_chunk_refs = Vec::new();
        for chunk_ref in txn_file_ref.get_chunk_refs() {
            let chunk_lower = std::cmp::max(chunk_ref.get_inner_lower_bound(), new_lower);
            let chunk_upper = std::cmp::min(chunk_ref.get_inner_upper_bound(), new_upper);
            if chunk_lower >= chunk_upper {
                continue;
            }

            child_chunk_ids.push(chunk_ref.get_chunk_id());
            let mut new_chunk_ref = chunk_ref.clone();
            new_chunk_ref.set_inner_lower_bound(chunk_lower.to_vec());
            new_chunk_ref.set_inner_upper_bound(chunk_upper.to_vec());
            child_chunk_refs.push(new_chunk_ref);
        }
        if child_chunk_ids.is_empty() {
            return None;
        }
        child_ref.set_chunk_ids(child_chunk_ids);
        child_ref.set_chunk_refs(child_chunk_refs.into());
    } else if txn_file_ref.has_exact_chunk_refs() {
        let mut child_chunk_refs = Vec::new();
        for chunk_ref in txn_file_ref.get_chunk_refs() {
            let chunk_lower = std::cmp::max(chunk_ref.get_inner_lower_bound(), new_lower);
            let chunk_upper = std::cmp::min(chunk_ref.get_inner_upper_bound(), new_upper);
            if chunk_lower >= chunk_upper {
                continue;
            }

            let mut new_chunk_ref = chunk_ref.clone();
            new_chunk_ref.set_inner_lower_bound(chunk_lower.to_vec());
            new_chunk_ref.set_inner_upper_bound(chunk_upper.to_vec());
            child_chunk_refs.push(new_chunk_ref);
        }
        if !child_chunk_refs.is_empty() {
            child_ref.set_chunk_refs(child_chunk_refs.into());
        }
    }

    Some(child_ref)
}

pub trait TxnFileRefExt {
    fn is_split_cleanup_tombstone(&self) -> bool;
    fn is_locked(&self) -> bool;
    fn is_commit_or_rollback(&self) -> bool {
        !self.is_locked() && !self.is_split_cleanup_tombstone()
    }
    fn get_commit_or_rollback(&self) -> (bool /* is_commit */, bool /* is_rollback */);
    fn has_exact_chunk_refs(&self) -> bool;
}

impl TxnFileRefExt for kvenginepb::TxnFileRef {
    #[inline]
    fn is_split_cleanup_tombstone(&self) -> bool {
        self.get_split_cleanup_tombstone()
    }

    #[inline]
    fn is_locked(&self) -> bool {
        self.get_user_meta().is_empty() && !self.is_split_cleanup_tombstone()
    }

    fn get_commit_or_rollback(&self) -> (bool, bool) {
        if self.is_locked() || self.is_split_cleanup_tombstone() {
            (false, false)
        } else {
            let user_meta = UserMeta::from_slice(&self.user_meta);
            let is_rollback = user_meta.is_rollback();
            (!is_rollback, is_rollback)
        }
    }

    fn has_exact_chunk_refs(&self) -> bool {
        let chunk_refs = self.get_chunk_refs();
        if self.get_chunk_ids().len() != chunk_refs.len() || chunk_refs.is_empty() {
            return false;
        }

        let mut prev_upper: Option<&[u8]> = None;
        for (chunk_id, chunk_ref) in self.get_chunk_ids().iter().zip(chunk_refs.iter()) {
            if chunk_ref.get_chunk_id() != *chunk_id {
                return false;
            }
            let lower_bound = chunk_ref.get_inner_lower_bound();
            let upper_bound = chunk_ref.get_inner_upper_bound();
            if !upper_bound.is_empty() && lower_bound >= upper_bound {
                return false;
            }
            if let Some(prev_upper) = prev_upper {
                if prev_upper.is_empty() || prev_upper > lower_bound {
                    return false;
                }
            }
            prev_upper = Some(upper_bound);
        }
        true
    }
}

#[derive(Debug)]
pub struct TxnFileRefPropertyHelper {
    txn_file_refs: kvenginepb::TxnFileRefs,
}

impl TxnFileRefPropertyHelper {
    pub fn from_property(data: Option<Bytes>) -> crate::Result<Self> {
        let mut txn_file_refs = kvenginepb::TxnFileRefs::new();
        if let Some(data) = data {
            txn_file_refs
                .merge_from_bytes(&data)
                .map_err(|err| -> crate::Error {
                    box_err!(
                        "failed to unmarshal TxnFileRefs: {:?}, data: {}",
                        err,
                        &Value::value(&data)
                    )
                })?;
        }
        Ok(Self { txn_file_refs })
    }

    pub fn marshall(&self) -> Vec<u8> {
        self.txn_file_refs.write_to_bytes().unwrap()
    }

    pub fn merge_txn_file_ref(
        &mut self,
        tag: &ShardTag,
        wb_ref: &kvenginepb::TxnFileRef,
    ) -> (bool /* is_commit */, bool /* is_rollback */) {
        debug_assert!(
            !wb_ref.is_split_cleanup_tombstone(),
            "{} merge unexpected split cleanup tombstone: {:?}",
            tag,
            wb_ref
        );
        let (is_commit, is_rollback) = wb_ref.get_commit_or_rollback();
        let mut refs = self.txn_file_refs.take_txn_file_refs().into_vec();
        if let Some(idx) = refs.iter().position(|x| x.start_ts == wb_ref.start_ts) {
            if is_rollback {
                refs.remove(idx);
            } else {
                refs[idx] = wb_ref.clone();
            }
        } else {
            debug_assert!(
                !is_commit && !is_rollback,
                "{} merge txn file ref: lock not found: wb_ref: {:?}, current: {:?}",
                tag,
                wb_ref,
                self.txn_file_refs
            );
            refs.push(wb_ref.clone());
        }
        self.txn_file_refs.set_txn_file_refs(refs.into());

        (is_commit, is_rollback)
    }

    pub fn clear_finished_txn_file_lock(&mut self, version: SnapVersion) {
        let mut refs = self.txn_file_refs.take_txn_file_refs().into_vec();
        refs.retain(|r| {
            r.is_split_cleanup_tombstone()
                || r.get_version() > version.into_inner()
                || !r.get_lock_val_prefix().is_empty()
        });
        self.txn_file_refs.set_txn_file_refs(refs.into());
    }

    pub fn add_split_cleanup_tombstones(&mut self, lock_txn_files: &[TxnFile]) {
        let live_start_tss = lock_txn_files
            .iter()
            .map(|txn_file| txn_file.start_ts())
            .collect::<BTreeSet<_>>();
        let mut refs = self.txn_file_refs.take_txn_file_refs().into_vec();
        let mut tombstone_start_tss = refs
            .iter()
            .filter_map(|r| r.is_split_cleanup_tombstone().then_some(r.start_ts))
            .collect::<BTreeSet<_>>();
        let new_tombstones = refs
            .iter()
            .filter(|r| {
                r.is_locked()
                    && r.get_version() == 0
                    && !live_start_tss.contains(&r.start_ts)
                    && tombstone_start_tss.insert(r.start_ts)
            })
            .map(|r| new_split_cleanup_tombstone(r.start_ts, r.get_shard_ver()))
            .collect::<Vec<_>>();
        refs.extend(new_tombstones);
        refs.sort_unstable_by_key(|r| r.start_ts);
        self.txn_file_refs.set_txn_file_refs(refs.into());
    }

    pub fn rewrite_lock_txn_file_refs(&mut self, lock_txn_files: &[TxnFile]) {
        let mut refs = self.txn_file_refs.take_txn_file_refs().into_vec();
        refs.retain(|r| !r.is_locked());
        refs.extend(
            lock_txn_files
                .iter()
                .filter_map(|txn_file| txn_file.to_txn_file_ref(None)),
        );
        refs.sort_unstable_by_key(|r| r.start_ts);
        self.txn_file_refs.set_txn_file_refs(refs.into());
    }

    pub fn clear_split_cleanup_tombstones(&mut self) -> BTreeSet<u64> {
        let mut refs = self.txn_file_refs.take_txn_file_refs().into_vec();
        let tombstone_start_tss = refs
            .iter()
            .filter_map(|r| r.is_split_cleanup_tombstone().then_some(r.start_ts))
            .collect::<BTreeSet<_>>();
        refs.retain(|r| !r.is_split_cleanup_tombstone());
        self.txn_file_refs.set_txn_file_refs(refs.into());
        tombstone_start_tss
    }

    pub fn into_txn_file_ref_map(mut self) -> BTreeMap<u64, TxnFileRef> {
        let mut refs = BTreeMap::new();
        for txn_file_ref in self.txn_file_refs.take_txn_file_refs().into_vec() {
            refs.insert(txn_file_ref.start_ts, txn_file_ref);
        }
        refs
    }

    pub fn into_txn_file_locks(self, seq: u64) -> TxnFileLocks {
        let locks: HashMap<u64, Bytes> = self
            .txn_file_refs
            .txn_file_refs
            .into_iter()
            .filter_map(|r| {
                r.is_locked()
                    .then(|| (r.start_ts, Bytes::from(r.lock_val_prefix)))
            })
            .collect();
        TxnFileLocks { seq, inner: locks }
    }

    pub fn get_all_chunk_ids(&self) -> Vec<u64> {
        let mut chunk_ids = self
            .txn_file_refs
            .txn_file_refs
            .iter()
            .flat_map(|r| r.chunk_ids.clone())
            .collect::<Vec<_>>();
        // Txn files in properties contains transactions of both prewrite and commit. So
        // there would be duplicated txn chunks.
        chunk_ids.sort();
        chunk_ids.dedup();
        chunk_ids
    }

    /// Iterate over the txn file refs.
    pub fn mut_txn_file_refs(&mut self) -> impl std::iter::Iterator<Item = &mut TxnFileRef> {
        self.txn_file_refs.txn_file_refs.iter_mut()
    }
}

fn new_split_cleanup_tombstone(start_ts: u64, shard_ver: u64) -> TxnFileRef {
    let mut tombstone = TxnFileRef::new();
    tombstone.set_start_ts(start_ts);
    tombstone.set_shard_ver(shard_ver);
    tombstone.set_split_cleanup_tombstone(true);
    tombstone
}

#[derive(Debug, Default, Clone)]
pub struct TxnFileLocks {
    // Log index on changed. Only used for (debug) assert that seq is increasing.
    seq: u64,
    inner: HashMap<u64 /* txn start_ts */, Bytes /* lock_val_prefix */>,
}

impl fmt::Display for TxnFileLocks {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let txns = self.inner.keys().take(5).collect::<Vec<_>>();
        write!(
            f,
            "{{ seq:{}, len:{}, txns:{:?} }}",
            self.seq,
            self.inner.len(),
            txns
        )
    }
}

impl TxnFileLocks {
    pub(crate) fn with_seq(seq: u64, inner: HashMap<u64, Bytes>) -> Self {
        Self { seq, inner }
    }

    pub fn from_lock_txn_files(seq: u64, lock_txn_files: &[TxnFile]) -> Self {
        let locks = lock_txn_files
            .iter()
            .map(|t| (t.start_ts(), t.lock_val_prefix()))
            .collect();
        Self { seq, inner: locks }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.inner.len()
    }

    #[inline]
    pub fn seq(&self) -> u64 {
        self.seq
    }

    // Used by proxy to handle marshal & unmarshal.
    #[inline]
    pub fn get_locks(&self) -> &HashMap<u64, Bytes> {
        &self.inner
    }

    pub fn new(inner: HashMap<u64, Bytes>) -> Self {
        Self { seq: 0, inner }
    }

    // Duplication should be checked before insert.
    #[inline]
    pub fn insert(&mut self, seq: u64, start_ts: u64, lock_val_prefix: &[u8]) {
        debug_assert!(self.seq < seq);
        self.seq = seq;
        // Value of `lock_val_prefix` may be different (for `min_commit_ts`), but can be
        // ignored, as it does not affect resolving the lock.
        self.inner
            .entry(start_ts)
            .or_insert_with(|| Bytes::copy_from_slice(lock_val_prefix));
    }

    // Duplication should be checked before remove.
    #[inline]
    pub fn remove(&mut self, seq: u64, start_ts: u64) -> bool {
        debug_assert!(self.seq < seq);
        self.seq = seq;
        self.inner.remove(&start_ts).is_some()
    }

    // Note:
    // * `raw_key` is used to locate the region, it's not necessary to be in the txn
    //   file. Resolving txn file locks do not depend on the key.
    // * It's unreasonable that all locks from different transactions are of the
    //   same key. But currently TiDB/client-go does not complain about it.
    pub fn get_key_errors(&self, raw_key: &[u8]) -> crate::Result<Vec<kvrpcpb::KeyError>> {
        let mut key_errors = Vec::with_capacity(self.inner.len());
        for (start_ts, lock_val_prefix) in self.inner.iter() {
            let lock = txn_types::Lock::parse(lock_val_prefix).map_err(|err| {
                crate::Error::Other(box_err!(
                    "failed to parse lock: start_ts {}, lock_val_prefix {:?}, err {:?}",
                    start_ts,
                    lock_val_prefix,
                    err
                ))
            })?;
            let lock_info = lock.into_lock_info(raw_key.to_vec());
            let mut key_err = kvrpcpb::KeyError::default();
            key_err.set_locked(lock_info);
            key_errors.push(key_err);
        }
        Ok(key_errors)
    }
}

/// Unsafe function to extend lifetime
/// # Safety
/// Usually you should only use this for creating self-referencing structs, that
/// bound the actual lifetime to self.
pub unsafe fn extend_lifetime<'b, T: ?Sized>(r: &'b T) -> &'static T {
    std::mem::transmute::<&'b T, &'static T>(r)
}

pub fn estimated_entries_by_table_count(table_count: usize) -> u64 {
    table_count as u64 * 100_000
}

#[cfg(any(test, feature = "testexport"))]
pub mod test_util {
    use std::sync::Mutex;

    use api_version::ApiV2;
    use bytes::Bytes;
    use tidb_query_datatype::{
        codec::{
            row::v2::encoder_for_test::{Column, RowEncoder},
            table::encode_row_key,
        },
        expr::EvalContext,
    };

    use crate::table::OwnedInnerKey;

    #[derive(Debug, Clone)]
    pub struct KeyBuilder {
        keyspace_id: u32,
        prefix: String,
    }

    impl KeyBuilder {
        pub fn new(keyspace_id: u32, prefix: &str) -> Self {
            Self {
                keyspace_id,
                prefix: prefix.to_string(),
            }
        }

        pub fn i_to_inner_key(&self, i: usize) -> OwnedInnerKey {
            OwnedInnerKey::new(Bytes::from(self.i_to_key(i)))
        }

        pub fn i_to_outer_key(&self, i: usize) -> Vec<u8> {
            if self.keyspace_id == 0 {
                return self.i_to_key(i);
            }
            let mut key = ApiV2::get_txn_keyspace_prefix(self.keyspace_id);
            key.extend_from_slice(&self.i_to_key(i));
            key
        }

        #[inline]
        pub fn i_to_key(&self, i: usize) -> Vec<u8> {
            format!("{}key{:06}", self.prefix, i).into_bytes()
        }

        #[inline]
        pub fn i_to_val(&self, i: usize) -> String {
            format!("val{:06}", i)
        }

        pub fn gen_row_inner_key(&self, table_id: i64, i: usize) -> OwnedInnerKey {
            OwnedInnerKey::new(self.gen_row_key(table_id, i).into())
        }

        pub fn gen_row_outer_key(&self, table_id: i64, i: usize) -> Vec<u8> {
            let table_key = self.gen_row_key(table_id, i);
            let mut key = ApiV2::get_txn_keyspace_prefix(self.keyspace_id);
            key.extend_from_slice(&table_key);
            key
        }

        pub fn gen_row_key(&self, table_id: i64, i: usize) -> Vec<u8> {
            encode_row_key(table_id, i as i64)
        }

        pub fn gen_row_val(&self, ctx: &Mutex<EvalContext>, i: usize) -> Vec<u8> {
            let mut row_val = vec![];
            let str_val = format!("abc_{}", 1).repeat(1 + i % 16).into_bytes();
            let cols = vec![
                Column::new(1, Some(i as i64)),
                Column::new(2, Some(str_val)),
            ];
            let mut guard = ctx.lock().unwrap();
            row_val.write_row(&mut guard, cols).unwrap();
            row_val
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::test_util::KeyBuilder;

    fn build_lock_ref(kb: &KeyBuilder, start: usize, end: usize, start_ts: u64) -> TxnFileRef {
        let lower = kb.i_to_inner_key(start);
        let upper = kb.i_to_inner_key(end);
        let mut lock_ref = TxnFileRef::new();
        lock_ref.set_start_ts(start_ts);
        lock_ref.set_lock_val_prefix(b"lock".to_vec());
        lock_ref.set_chunk_ids(vec![start_ts]);
        lock_ref.set_inner_lower_bound(lower.as_ref().to_vec());
        lock_ref.set_inner_upper_bound(upper.as_ref().to_vec());
        let mut chunk_ref = kvenginepb::TxnFileChunkRef::new();
        chunk_ref.set_chunk_id(start_ts);
        chunk_ref.set_inner_lower_bound(lower.as_ref().to_vec());
        chunk_ref.set_inner_upper_bound(upper.as_ref().to_vec());
        lock_ref.set_chunk_refs(vec![chunk_ref].into());
        lock_ref
    }

    fn build_commit_ref(kb: &KeyBuilder, start: usize, end: usize, start_ts: u64) -> TxnFileRef {
        let lower = kb.i_to_inner_key(start);
        let upper = kb.i_to_inner_key(end);
        let mut commit_ref = TxnFileRef::new();
        commit_ref.set_start_ts(start_ts);
        commit_ref.set_user_meta(UserMeta::new(start_ts, start_ts + 10).to_array().to_vec());
        commit_ref.set_chunk_ids(vec![start_ts]);
        commit_ref.set_inner_lower_bound(lower.as_ref().to_vec());
        commit_ref.set_inner_upper_bound(upper.as_ref().to_vec());
        commit_ref
    }

    fn build_split_cleanup_tombstone_ref(start_ts: u64) -> TxnFileRef {
        let mut tombstone = TxnFileRef::new();
        tombstone.set_start_ts(start_ts);
        tombstone.set_split_cleanup_tombstone(true);
        tombstone
    }

    #[test]
    fn test_evenly_distribute() {
        assert_eq!(evenly_distribute(0, 1), Vec::<usize>::new());
        assert_eq!(evenly_distribute(10, 1), vec![10]);
        assert_eq!(evenly_distribute(10, 2), vec![5, 5]);
        assert_eq!(evenly_distribute(10, 3), vec![4, 3, 3]);
        assert_eq!(evenly_distribute(10, 4), vec![3, 3, 2, 2]);
        assert_eq!(evenly_distribute(10, 5), vec![2, 2, 2, 2, 2]);
        assert_eq!(evenly_distribute(10, 6), vec![2, 2, 2, 2, 1, 1]);
        assert_eq!(evenly_distribute(10, 7), vec![2, 2, 2, 1, 1, 1, 1]);
        assert_eq!(evenly_distribute(10, 8), vec![2, 2, 1, 1, 1, 1, 1, 1]);
        assert_eq!(evenly_distribute(10, 9), vec![2, 1, 1, 1, 1, 1, 1, 1, 1]);
        assert_eq!(evenly_distribute(10, 10), vec![1; 10]);
        assert_eq!(evenly_distribute(10, 11), vec![1; 10]);
        assert_eq!(evenly_distribute(10, 100), vec![1; 10]);
    }

    #[test]
    fn test_properties_helper() {
        let dp0 = DeletePrefixes::new_with_keyspace_id(1)
            .merge_prefix(b"x000101")
            .merge_prefix(b"x000103");

        let dp1 = DeletePrefixes::new_with_keyspace_id(1)
            .merge_prefix(b"x0101033")
            .merge_prefix(b"x0101066");

        let mut helper = PropertiesHelper::new(
            Some(dp0.marshal().into()),
            BTreeMap::default(),
            1,
            b"x000".to_vec(),
        );
        helper.set_rewrite_range_prefix(true);
        helper.merge(Some(dp1.marshal()), 1);
        assert_eq!(
            helper.del_prefixes.prefixes,
            vec![
                b"x000101".to_vec(),
                b"x000103".to_vec(),
                b"x0001066".to_vec(),
            ]
        );

        helper.set_rewrite_range_prefix(false);
        let dp2 = DeletePrefixes::new_with_keyspace_id(1)
            .merge_prefix(b"x020101")
            .merge_prefix(b"x0201077");
        helper.merge(Some(dp2.marshal()), 1);
        assert_eq!(
            helper.del_prefixes.prefixes,
            vec![
                b"x000101".to_vec(),
                b"x000103".to_vec(),
                b"x0001066".to_vec(),
                b"x020101".to_vec(),
                b"x0201077".to_vec(),
            ]
        );
    }

    #[test]
    fn test_properties_helper_split_txn_file_refs() {
        let mut lock_ref = TxnFileRef::new();
        lock_ref.set_start_ts(10);
        lock_ref.set_lock_val_prefix(b"lock".to_vec());
        lock_ref.set_chunk_ids(vec![11, 12]);
        lock_ref.set_inner_lower_bound(b"b".to_vec());
        lock_ref.set_inner_upper_bound(b"z".to_vec());
        let mut lock_chunk_1 = kvenginepb::TxnFileChunkRef::new();
        lock_chunk_1.set_chunk_id(11);
        lock_chunk_1.set_inner_lower_bound(b"b".to_vec());
        lock_chunk_1.set_inner_upper_bound(b"m".to_vec());
        let mut lock_chunk_2 = kvenginepb::TxnFileChunkRef::new();
        lock_chunk_2.set_chunk_id(12);
        lock_chunk_2.set_inner_lower_bound(b"m".to_vec());
        lock_chunk_2.set_inner_upper_bound(b"z".to_vec());
        lock_ref.set_chunk_refs(vec![lock_chunk_1, lock_chunk_2].into());

        let mut commit_ref = TxnFileRef::new();
        commit_ref.set_start_ts(20);
        commit_ref.set_user_meta(UserMeta::new(20, 30).to_array().to_vec());
        commit_ref.set_chunk_ids(vec![21, 22]);
        commit_ref.set_inner_lower_bound(b"a".to_vec());
        commit_ref.set_inner_upper_bound(b"y".to_vec());

        let helper = PropertiesHelper::new(
            None,
            BTreeMap::from([(10, lock_ref), (20, commit_ref)]),
            0,
            vec![],
        );
        let mut props = kvenginepb::Properties::new();
        helper.split_to_properties(b"n", b"x", 8, &mut props);

        let txn_file_ref_bin = props
            .get_keys()
            .iter()
            .zip(props.get_values())
            .find_map(|(key, val)| (key == TXN_FILE_REF).then_some(val))
            .unwrap();
        let mut txn_file_refs = kvenginepb::TxnFileRefs::new();
        txn_file_refs.merge_from_bytes(txn_file_ref_bin).unwrap();
        assert_eq!(txn_file_refs.get_txn_file_refs().len(), 2);

        let split_lock_ref = &txn_file_refs.get_txn_file_refs()[0];
        assert_eq!(split_lock_ref.get_shard_ver(), 8);
        assert_eq!(split_lock_ref.get_chunk_ids(), &[12]);
        assert_eq!(split_lock_ref.get_inner_lower_bound(), b"n");
        assert_eq!(split_lock_ref.get_inner_upper_bound(), b"x");
        assert_eq!(split_lock_ref.get_chunk_refs().len(), 1);
        assert_eq!(split_lock_ref.get_chunk_refs()[0].get_chunk_id(), 12);
        assert_eq!(
            split_lock_ref.get_chunk_refs()[0].get_inner_lower_bound(),
            b"n"
        );
        assert_eq!(
            split_lock_ref.get_chunk_refs()[0].get_inner_upper_bound(),
            b"x"
        );

        let split_commit_ref = &txn_file_refs.get_txn_file_refs()[1];
        assert_eq!(split_commit_ref.get_shard_ver(), 8);
        assert_eq!(split_commit_ref.get_chunk_ids(), &[21, 22]);
        assert_eq!(split_commit_ref.get_inner_lower_bound(), b"n");
        assert_eq!(split_commit_ref.get_inner_upper_bound(), b"x");
        assert!(split_commit_ref.get_chunk_refs().is_empty());
    }

    #[test]
    fn test_txn_file_ref_property_helper_rewrite_lock_refs() {
        let mut lock_ref = TxnFileRef::new();
        lock_ref.set_start_ts(10);
        lock_ref.set_lock_val_prefix(b"lock".to_vec());
        lock_ref.set_chunk_ids(vec![11]);
        lock_ref.set_inner_lower_bound(b"a".to_vec());
        lock_ref.set_inner_upper_bound(b"z".to_vec());

        let mut commit_ref = TxnFileRef::new();
        commit_ref.set_start_ts(20);
        commit_ref.set_user_meta(UserMeta::new(20, 30).to_array().to_vec());
        commit_ref.set_chunk_ids(vec![21, 22]);
        commit_ref.set_inner_lower_bound(b"a".to_vec());
        commit_ref.set_inner_upper_bound(b"y".to_vec());

        let mut txn_file_refs = kvenginepb::TxnFileRefs::new();
        txn_file_refs.mut_txn_file_refs().push(lock_ref);
        txn_file_refs.mut_txn_file_refs().push(commit_ref);
        let mut helper = TxnFileRefPropertyHelper { txn_file_refs };
        helper.rewrite_lock_txn_file_refs(&[]);

        let refs = helper.txn_file_refs.get_txn_file_refs();
        assert_eq!(refs.len(), 1);
        assert_eq!(refs[0].get_start_ts(), 20);
        assert!(refs[0].is_commit_or_rollback());
    }

    #[test]
    fn test_split_cleanup_tombstone_semantics() {
        let tombstone = build_split_cleanup_tombstone_ref(10);
        assert!(tombstone.is_split_cleanup_tombstone());
        assert!(!tombstone.is_locked());
        assert!(!tombstone.is_commit_or_rollback());
        assert_eq!(tombstone.get_commit_or_rollback(), (false, false));
    }

    #[test]
    fn test_txn_file_ref_property_helper_add_split_cleanup_tombstones() {
        let kb = KeyBuilder::new(0, "");
        let mut txn_file_refs = kvenginepb::TxnFileRefs::new();
        txn_file_refs
            .mut_txn_file_refs()
            .push(build_lock_ref(&kb, 100, 200, 10));
        txn_file_refs
            .mut_txn_file_refs()
            .push(build_commit_ref(&kb, 100, 200, 20));
        let mut helper = TxnFileRefPropertyHelper { txn_file_refs };

        helper.add_split_cleanup_tombstones(&[]);
        helper.rewrite_lock_txn_file_refs(&[]);

        let refs = helper.txn_file_refs.get_txn_file_refs();
        assert_eq!(refs.len(), 2);
        assert_eq!(refs[0].get_start_ts(), 10);
        assert!(refs[0].is_split_cleanup_tombstone());
        assert!(refs[0].get_chunk_ids().is_empty());
        assert!(refs[0].get_chunk_refs().is_empty());
        assert!(refs[0].get_lock_val_prefix().is_empty());
        assert_eq!(refs[1].get_start_ts(), 20);
        assert!(refs[1].is_commit_or_rollback());
    }

    #[test]
    fn test_txn_file_ref_property_helper_add_split_cleanup_tombstones_only_for_version_zero() {
        let kb = KeyBuilder::new(0, "");
        let mut lock_ref = build_lock_ref(&kb, 100, 200, 10);
        lock_ref.set_version(7);
        let mut txn_file_refs = kvenginepb::TxnFileRefs::new();
        txn_file_refs.mut_txn_file_refs().push(lock_ref);
        let mut helper = TxnFileRefPropertyHelper { txn_file_refs };

        helper.add_split_cleanup_tombstones(&[]);

        let refs = helper.txn_file_refs.get_txn_file_refs();
        assert_eq!(refs.len(), 1);
        assert_eq!(refs[0].get_start_ts(), 10);
        assert!(refs[0].is_locked());
        assert!(!refs[0].is_split_cleanup_tombstone());
    }

    #[test]
    fn test_properties_helper_split_ignores_live_only_lock_txn_files() {
        let kb = KeyBuilder::new(0, "");
        let child_start = kb.i_to_key(101);
        let child_end = kb.i_to_key(102);

        let helper = PropertiesHelper::new(
            None,
            BTreeMap::from([
                (11, build_lock_ref(&kb, 100, 200, 11)),
                (12, build_commit_ref(&kb, 100, 200, 12)),
            ]),
            0,
            vec![],
        );

        let mut props = kvenginepb::Properties::new();
        helper.split_to_properties(&child_start, &child_end, 8, &mut props);

        let txn_file_ref_bin = props
            .get_keys()
            .iter()
            .zip(props.get_values())
            .find_map(|(key, val)| (key == TXN_FILE_REF).then_some(val))
            .unwrap();
        let mut txn_file_refs = kvenginepb::TxnFileRefs::new();
        txn_file_refs.merge_from_bytes(txn_file_ref_bin).unwrap();

        let refs = txn_file_refs.get_txn_file_refs();
        let start_tss = refs.iter().map(|r| r.get_start_ts()).collect::<Vec<_>>();
        assert_eq!(start_tss, vec![11, 12]);

        assert!(refs[0].is_locked());
        assert_eq!(refs[0].get_inner_lower_bound(), child_start);
        assert_eq!(refs[0].get_inner_upper_bound(), child_end);

        assert!(refs[1].is_commit_or_rollback());
        assert_eq!(refs[1].get_inner_lower_bound(), child_start);
        assert_eq!(refs[1].get_inner_upper_bound(), child_end);
    }
}
