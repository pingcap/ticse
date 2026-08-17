// Copyright 2023 PingCAP, Inc.

use std::fmt;

use bytes::{Buf, Bytes};
use collections::HashMap;
use kvenginepb::TxnFileRef;
use kvproto::kvrpcpb;
use log_wrappers::Value;
use protobuf::Message;
use tikv_util::box_err;

use crate::{
    DEL_PREFIXES_KEY, DeletePrefixes, FtsPendingWork, ShardMeta, ShardTag, TXN_STATUS_FORMAT_KEY,
    TxnStatusFormatError, TxnStatusFormatState, UserMeta,
    table::{SnapVersion, TxnFile},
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
    for meta in source.take_add_tracked_index_metas().into_iter() {
        target.mut_add_tracked_index_metas().push(meta);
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
        && update.get_add_tracked_index_metas().is_empty()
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
/// Delete prefixes are range-split; transaction-status activation is copied
/// and merged monotonically.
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
    txn_status_format: TxnStatusFormatState,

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
            meta.get_property(TXN_STATUS_FORMAT_KEY),
            meta.range.keyspace_id,
            meta.range.keyspace_prefix().to_owned(),
        )
    }

    fn new(
        del_prefixes_bytes: Option<Bytes>,
        txn_status_format_bytes: Option<Bytes>,
        keyspace_id: u32,
        range_prefix: Vec<u8>,
    ) -> Self {
        let del_prefixes = if let Some(bs) = del_prefixes_bytes {
            DeletePrefixes::unmarshal(bs.chunk(), keyspace_id)
        } else {
            DeletePrefixes::new_with_keyspace_id(keyspace_id)
        };
        let txn_status_format = TxnStatusFormatState::from_property(
            txn_status_format_bytes.as_deref(),
        )
        .unwrap_or_else(|err| panic!("invalid transaction-status format property: {}", err));
        Self {
            del_prefixes,
            txn_status_format,
            range_prefix,
            rewrite_range_prefix: false,
        }
    }

    pub fn set_rewrite_range_prefix(&mut self, rewrite_range_prefix: bool) {
        self.rewrite_range_prefix = rewrite_range_prefix;
    }

    /// Overrides the transaction-status state copied into split children.
    ///
    /// Split preprocessing uses this to persist the state at the split's Raft
    /// version, which can differ from metadata that has already advanced to a
    /// later activation or drain boundary.
    pub fn set_txn_status_format(&mut self, txn_status_format: TxnStatusFormatState) {
        self.txn_status_format = txn_status_format;
    }

    pub fn merge_shard_meta(&mut self, other: &ShardMeta) {
        self.merge(
            other
                .get_property(DEL_PREFIXES_KEY)
                .map(|prop| prop.to_vec()),
            other.range.keyspace_id,
        );
        let other_property = other.get_property(TXN_STATUS_FORMAT_KEY);
        let other_format = TxnStatusFormatState::from_property(other_property.as_deref())
            .unwrap_or_else(|err| {
                panic!(
                    "{} has invalid transaction-status format property: {}",
                    other.tag(),
                    err
                )
            });
        self.txn_status_format = self.txn_status_format.join(other_format);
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
        meta.replace_txn_status_format_state(self.txn_status_format);
    }

    fn split(&self, start_key: &[u8], end_key: &[u8]) -> DeletePrefixes {
        self.del_prefixes.build_split(start_key, end_key)
    }

    pub fn split_to_properties(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        props: &mut kvenginepb::Properties,
    ) {
        let split_del_prefixes = self.split(start_key, end_key);
        if !split_del_prefixes.is_empty() {
            props.mut_keys().push(DEL_PREFIXES_KEY.to_owned());
            props.mut_values().push(split_del_prefixes.marshal());
        }
        if let Some(value) = self.txn_status_format.encode() {
            props.mut_keys().push(TXN_STATUS_FORMAT_KEY.to_owned());
            props.mut_values().push(value.to_vec());
        }
    }
}

/// Reads and validates the transaction-status state captured in a split.
///
/// Every child must carry the same state because all children are materialized
/// from one parent at one Raft version. Missing properties are the legacy
/// representation used by split records written before format activation.
pub fn txn_status_format_from_split(
    split: &kvenginepb::Split,
) -> Result<TxnStatusFormatState, TxnStatusFormatError> {
    let mut states = split.get_new_shards().iter().map(|properties| {
        let keys = properties.get_keys();
        let values = properties.get_values();
        if keys.len() != values.len() {
            return Err(TxnStatusFormatError::InvalidSplitProperties);
        }
        let mut property = None;
        for (key, value) in keys.iter().zip(values) {
            if key != TXN_STATUS_FORMAT_KEY {
                continue;
            }
            if property.replace(value.as_slice()).is_some() {
                return Err(TxnStatusFormatError::DuplicateSplitState);
            }
        }
        TxnStatusFormatState::from_property(property)
    });
    let first = states
        .next()
        .transpose()?
        .unwrap_or(TxnStatusFormatState::Legacy);
    for state in states {
        if state? != first {
            return Err(TxnStatusFormatError::InconsistentSplitState);
        }
    }
    Ok(first)
}

pub trait TxnFileRefExt {
    fn is_locked(&self) -> bool;
    fn is_commit_or_rollback(&self) -> bool {
        !self.is_locked()
    }
    fn get_commit_or_rollback(&self) -> (bool /* is_commit */, bool /* is_rollback */);
}

impl TxnFileRefExt for kvenginepb::TxnFileRef {
    #[inline]
    fn is_locked(&self) -> bool {
        self.get_user_meta().is_empty()
    }

    fn get_commit_or_rollback(&self) -> (bool, bool) {
        if self.is_locked() {
            (false, false)
        } else {
            let user_meta = UserMeta::from_slice(&self.user_meta);
            let is_rollback = user_meta.is_rollback();
            (!is_rollback, is_rollback)
        }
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
            r.get_version() > version.into_inner() || !r.get_lock_val_prefix().is_empty()
        });
        self.txn_file_refs.set_txn_file_refs(refs.into());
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
        // The latest applied lock state must win for a live txn-file lock so
        // metadata-backed lock reconstruction sees refreshed TTL and
        // min_commit_ts values after heartbeat/check_txn_status updates.
        self.inner
            .insert(start_ts, Bytes::copy_from_slice(lock_val_prefix));
    }

    // Duplication should be checked before remove.
    #[inline]
    pub fn remove(&mut self, seq: u64, start_ts: u64) -> bool {
        debug_assert!(self.seq < seq);
        self.seq = seq;
        self.inner.remove(&start_ts).is_some()
    }

    /// Reconstruct lock infos for all stored txn-file locks.
    ///
    /// `raw_key` is used only for region routing during resolve-lock handling
    /// and does not need to be a real key from the txn file.
    pub fn get_lock_infos(&self, raw_key: &[u8]) -> crate::Result<Vec<kvrpcpb::LockInfo>> {
        let mut lock_infos = Vec::with_capacity(self.inner.len());
        for (start_ts, lock_val_prefix) in &self.inner {
            lock_infos.push(parse_lock_info(*start_ts, lock_val_prefix, raw_key)?);
        }
        Ok(lock_infos)
    }

    /// Reconstruct lock infos for the specified txn start timestamps.
    pub fn get_lock_infos_by_start_tss<I>(
        &self,
        raw_key: &[u8],
        start_tss: I,
    ) -> crate::Result<Vec<kvrpcpb::LockInfo>>
    where
        I: IntoIterator<Item = u64>,
    {
        let start_tss = start_tss.into_iter();
        let mut lock_infos = Vec::with_capacity(start_tss.size_hint().0);
        for start_ts in start_tss {
            let lock_val_prefix = self.inner.get(&start_ts).ok_or_else(|| {
                crate::Error::Other(box_err!("missing txn file lock for start_ts {}", start_ts))
            })?;
            lock_infos.push(parse_lock_info(start_ts, lock_val_prefix, raw_key)?);
        }
        Ok(lock_infos)
    }

    // Note:
    // * `raw_key` is used to locate the region, it's not necessary to be in the txn
    //   file. Resolving txn file locks do not depend on the key.
    // * It's unreasonable that all locks from different transactions are of the
    //   same key. But currently TiDB/client-go does not complain about it.
    pub fn get_key_errors(&self, raw_key: &[u8]) -> crate::Result<Vec<kvrpcpb::KeyError>> {
        let mut key_errors = Vec::with_capacity(self.inner.len());
        for lock_info in self.get_lock_infos(raw_key)? {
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

fn parse_lock_info(
    start_ts: u64,
    lock_val_prefix: &[u8],
    raw_key: &[u8],
) -> crate::Result<kvrpcpb::LockInfo> {
    let lock = txn_types::parse_non_shared_lock(lock_val_prefix).map_err(|err| {
        crate::Error::Other(box_err!(
            "failed to parse lock: start_ts {}, lock_val_prefix {:?}, err {:?}",
            start_ts,
            lock_val_prefix,
            err
        ))
    })?;
    Ok(lock.into_lock_info(raw_key.to_vec()))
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

        let mut helper =
            PropertiesHelper::new(Some(dp0.marshal().into()), None, 1, b"x000".to_vec());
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
    fn test_properties_helper_preserves_txn_status_activation() {
        let mut source = ShardMeta::default();
        source.id = 1;
        source.activate_txn_status_at(7);

        let helper = PropertiesHelper::new_from_shard_meta(&source);
        let mut split_properties = kvenginepb::Properties::new();
        helper.split_to_properties(b"a", b"z", &mut split_properties);
        let format_index = split_properties
            .get_keys()
            .iter()
            .position(|key| key == TXN_STATUS_FORMAT_KEY)
            .unwrap();
        assert_eq!(
            TxnStatusFormatState::from_property(Some(&split_properties.get_values()[format_index]))
                .unwrap(),
            TxnStatusFormatState::Active {
                activation_version: 7,
            }
        );

        let mut merged_helper = PropertiesHelper::new(None, None, 0, Vec::new());
        merged_helper.merge_shard_meta(&source);
        let mut target = ShardMeta::default();
        merged_helper.build_to_shard_meta(&mut target);
        assert_eq!(
            target.txn_status_format_state().unwrap(),
            TxnStatusFormatState::Active {
                activation_version: 7,
            }
        );

        let drained = TxnStatusFormatState::Drained {
            activation_version: 7,
            drained_version: 9,
        };
        let mut split_helper = PropertiesHelper::new_from_shard_meta(&source);
        split_helper.set_txn_status_format(drained);
        let mut split = kvenginepb::Split::new();
        for shard_id in [1, 2] {
            let mut properties = kvenginepb::Properties::new();
            properties.set_shard_id(shard_id);
            split_helper.split_to_properties(b"a", b"z", &mut properties);
            split.mut_new_shards().push(properties);
        }
        assert_eq!(txn_status_format_from_split(&split).unwrap(), drained);

        split.mut_new_shards()[1] = kvenginepb::Properties::new();
        assert_eq!(
            txn_status_format_from_split(&split).unwrap_err(),
            TxnStatusFormatError::InconsistentSplitState
        );

        let mut duplicate = kvenginepb::Split::new();
        let mut duplicate_properties = kvenginepb::Properties::new();
        for _ in 0..2 {
            duplicate_properties
                .mut_keys()
                .push(TXN_STATUS_FORMAT_KEY.to_owned());
            duplicate_properties
                .mut_values()
                .push(drained.encode().unwrap());
        }
        duplicate.mut_new_shards().push(duplicate_properties);
        assert_eq!(
            txn_status_format_from_split(&duplicate).unwrap_err(),
            TxnStatusFormatError::DuplicateSplitState
        );

        let mut malformed = kvenginepb::Split::new();
        let mut malformed_properties = kvenginepb::Properties::new();
        malformed_properties
            .mut_keys()
            .push(TXN_STATUS_FORMAT_KEY.to_owned());
        malformed.mut_new_shards().push(malformed_properties);
        assert_eq!(
            txn_status_format_from_split(&malformed).unwrap_err(),
            TxnStatusFormatError::InvalidSplitProperties
        );
    }
}
