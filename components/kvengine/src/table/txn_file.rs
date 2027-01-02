// Copyright 2024 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{
    cmp, convert::TryFrom, fmt, future::Future, iter::Iterator as StdIterator, ops::Deref,
    sync::Arc,
};

use bytes::{Buf, BufMut, Bytes};
use cloud_encryption::{EncryptionKey, EncryptionState};
use futures::FutureExt;
use itertools::Itertools;
use log_wrappers::Value as LogValue;
use tikv_util::codec::number::{NumberEncoder, U8_SIZE};

use crate::{
    USER_META_SIZE, UserMeta, table,
    table::{
        BoundedDataSet, ChecksumType, DataBound, Error, InnerKey, Iterator, LocalAddr,
        OwnedInnerKey, Result, Value, encode_val_to_outer_val_owner,
        file::{File, TtlCache},
        format, search,
        sstable::{BlockCache, BlockCacheKey, EntrySlice, key_diff_idx},
        table::truncated_entry,
    },
};

const TXN_FILE_PROP_CHECK_NON_EXIST_COUNT: &str = "check_ne";
const TXN_FILE_PROP_INSERT_COUNT: &str = "insert";
// entry with pessimistic lock count.
const TXN_FILE_PROP_PESSIMISTIC_LOCK_COUNT: &str = "pessimistic";
const TXN_FILE_PROP_PESSIMISTIC_CONSTRAINT_COUNT: &str = "pessimistic_constraint";
const TXN_FILE_PROP_CHECK_CONSTRAINT_BLOCKS: &str = "check_blks";
const TXN_FILE_PROP_ENCRYPTION_VER: &str = "encryption_ver";

// This is the initail txn_file format.
pub const TXN_FILE_FORMAT_V1: u16 = 1;
// version 2, this version change add 1 byte "pessimistic_action" for each kv
// entry after "op" field.
pub const TXN_FILE_FORMAT_V2: u16 = 2;
const TXN_FILE_MAGIC: u32 = 2785588940;
const U32_SIZE: usize = std::mem::size_of::<u32>();

/// Check the poll budget every 32 candidates, including non-matching keys.
pub(crate) struct TxnFileScanBudget {
    entries: usize,
    cooperative: bool,
}

impl TxnFileScanBudget {
    pub(crate) fn cooperative() -> Self {
        Self {
            entries: 0,
            cooperative: true,
        }
    }

    /// Local txn file, LOCK_CF and EXTRA_CF scans can only suspend at a
    /// checkpoint. Disable checkpoints for synchronous callers without
    /// blocking a worker.
    pub(crate) fn run_sync<F: Future>(scan: impl FnOnce(Self) -> F) -> F::Output {
        scan(Self {
            entries: 0,
            cooperative: false,
        })
        .now_or_never()
        .expect("a local scan without checkpoints must complete synchronously")
    }

    #[inline]
    pub(crate) async fn on_entry(&mut self) {
        if !self.cooperative {
            return;
        }
        self.entries += 1;
        if self.entries == 32 {
            self.entries = 0;
            tikv_util::cooperative_checkpoint().await;
        }
    }
}

// Op values reference kvproto::kvrpcpb::Op.
pub const OP_PUT: u8 = 0;
pub const OP_DELETE: u8 = 1;
pub const OP_LOCK: u8 = 2;
pub const OP_INSERT: u8 = 4;
pub const OP_CHECK_NOT_EXIST: u8 = 6;

/// What kind of checks need to be performed for keys in a pessimistic
/// transaction.
#[derive(Eq, PartialEq, Clone, Copy)]
#[repr(u8)]
pub enum PessimisticAction {
    /// The key needn't be locked and no extra write conflict checks are needed.
    SkipCheck = 0,
    /// The key should have been locked at the time of prewrite.
    DoCheck = 1,
    /// The key doesn't need a pessimistic lock. But we need to do data
    /// constraint checks.
    /// In the current tidb txn protocol, the corresponding OP is `OP_INSERT`
    /// or `OP_CHECK_NOT_EXIST`.
    DoConstraintCheck = 2,
}

impl TryFrom<u8> for PessimisticAction {
    type Error = String;

    fn try_from(value: u8) -> std::result::Result<Self, Self::Error> {
        use PessimisticAction::*;
        match value {
            0 => Ok(SkipCheck),
            1 => Ok(DoCheck),
            2 => Ok(DoConstraintCheck),
            _ => Err(format!("invalid pessimistic action value '{}'", value)),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct TxnFileId {
    pub shard_id: u64,
    pub shard_ver: u64,
    pub start_ts: u64,
}

impl TxnFileId {
    pub fn new(shard_id: u64, shard_ver: u64, start_ts: u64) -> Self {
        Self {
            shard_id,
            shard_ver,
            start_ts,
        }
    }
}

#[derive(Clone)]
pub struct TxnCtx {
    user_meta: Bytes,
    lock_val_prefix: Bytes,
    // The version of data, i.e. data_sequence for lock CF, commit_ts for write CF.
    version: u64,
    lower_bound: OwnedInnerKey,
    upper_bound: OwnedInnerKey,
}

impl fmt::Debug for TxnCtx {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut de = f.debug_struct("TxnCtx");
        if !self.user_meta.is_empty() {
            let um = UserMeta::from_slice(&self.user_meta);
            de.field("user_meta", &um);
        }
        de.field("lock_val_prefix", &LogValue::value(&self.lock_val_prefix))
            .field("version", &self.version)
            .field("lower_bound", &self.lower_bound())
            .field("upper_bound", &self.upper_bound())
            .finish()
    }
}

impl TxnCtx {
    #[cfg(any(test, feature = "testexport"))]
    pub fn new(
        user_meta: Bytes,
        lock_val_prefix: Bytes,
        version: u64,
        lower_bound: InnerKey<'_>,
        upper_bound: InnerKey<'_>,
    ) -> Self {
        Self {
            user_meta,
            lock_val_prefix,
            version,
            lower_bound: lower_bound.into(),
            upper_bound: upper_bound.into(),
        }
    }

    pub fn from_txn_file_ref(txn_file_ref: &kvenginepb::TxnFileRef) -> Self {
        let version = if !txn_file_ref.user_meta.is_empty() {
            let um = UserMeta::from_slice(&txn_file_ref.user_meta);
            um.commit_ts
        } else {
            txn_file_ref.version
        };
        Self {
            user_meta: txn_file_ref.user_meta.clone().into(),
            lock_val_prefix: txn_file_ref.lock_val_prefix.clone().into(),
            version,
            lower_bound: OwnedInnerKey::new(Bytes::from(txn_file_ref.inner_lower_bound.clone())),
            upper_bound: OwnedInnerKey::new_end_key(Bytes::from(
                txn_file_ref.inner_upper_bound.clone(),
            )),
        }
    }

    // Keyspace ID is not prepend here, as the generated `TxnFileRef` is only used
    // by remote coprocessor, which can handle the inner key correctly.
    pub fn to_txn_file_ref(&self, txn_file_ref: &mut kvenginepb::TxnFileRef) {
        txn_file_ref.set_user_meta(self.user_meta.to_vec());
        txn_file_ref.set_lock_val_prefix(self.lock_val_prefix.to_vec());
        txn_file_ref.set_version(self.version);
        txn_file_ref.set_inner_lower_bound(self.lower_bound.to_vec());
        txn_file_ref.set_inner_upper_bound(self.upper_bound.to_vec());
    }

    pub fn is_lock(&self) -> bool {
        !self.lock_val_prefix.is_empty()
    }

    pub fn lower_bound(&self) -> InnerKey<'_> {
        self.lower_bound.as_ref()
    }

    pub fn upper_bound(&self) -> InnerKey<'_> {
        self.upper_bound.as_ref()
    }

    pub fn set_lock_val_prefix(&mut self, lock_val_prefix: Bytes) {
        self.lock_val_prefix = lock_val_prefix;
    }
}

#[derive(Clone)]
pub struct TxnFile {
    inner: Arc<TxnFileInner>,
}

// A checksum failure can unlink a file still held by the shared chunk.
#[cold]
fn txn_read_failed<T>(err: Error) -> T {
    storage_panic!("failed to read txn chunk entry: {:?}", err)
}

impl TxnFile {
    pub fn new(id: TxnFileId, mut chunks: Vec<TxnChunk>, txn_ctx: TxnCtx) -> Result<Self> {
        debug_assert!(
            !txn_ctx.upper_bound().deref().is_empty(),
            "txn_ctx {:?}",
            txn_ctx
        );
        chunks.retain(|chunk| {
            chunk.index.smallest() < txn_ctx.upper_bound()
                && txn_ctx.lower_bound() <= chunk.index.biggest()
        });
        if chunks.is_empty() {
            return Ok(Self {
                inner: Arc::new(TxnFileInner::new(id, chunks, txn_ctx, 0)),
            });
        }
        let mut total_size = 0;
        let mut total_blocks = 0;
        for chunk in &chunks {
            total_size += chunk.size();
            total_blocks += chunk.index.num_blocks;
        }
        let avg_block_size = total_size / total_blocks;
        let first_chunk = chunks.first().unwrap();
        let first_block_idx = first_chunk
            .index
            .seek_block(txn_ctx.lower_bound())
            .saturating_sub(1);
        let last_chunk = chunks.last().unwrap();
        let last_block_idx = last_chunk.index.seek_block(txn_ctx.upper_bound());
        let overlapped_num_blocks =
            total_blocks - first_block_idx - (last_chunk.index.num_blocks - last_block_idx);
        let size = avg_block_size * overlapped_num_blocks;
        Ok(Self {
            inner: Arc::new(TxnFileInner::new(id, chunks, txn_ctx, size)),
        })
    }

    pub fn get_value(
        &self,
        key: InnerKey<'_>,
        outer_val_owner: &mut Vec<u8>,
    ) -> Result<(u8, Value)> {
        if self.is_empty() || key < self.txn_ctx.lower_bound() || key >= self.txn_ctx.upper_bound()
        {
            return Ok((0, Value::new()));
        }
        for (i, chunk) in self.chunks.iter().enumerate() {
            if let Some(chunk_iter) = chunk.get_value(key).unwrap_or_else(txn_read_failed) {
                let mut file_iter = TxnFileIterator::new(self.clone(), false);
                file_iter.chunk_iter = Some(chunk_iter);
                file_iter.chunk_idx = i;
                file_iter.sync_val();
                let op = file_iter.get_op().unwrap_or_else(txn_read_failed);
                let value = file_iter.value();
                return Ok((op, encode_val_to_outer_val_owner(value, outer_val_owner)));
            }
        }
        Ok((0, Value::new()))
    }

    pub fn contains_key(&self, key: InnerKey<'_>) -> Result<bool> {
        if self.is_empty() || key < self.txn_ctx.lower_bound() || key >= self.txn_ctx.upper_bound()
        {
            return Ok(false);
        }
        Ok(self.chunks.iter().any(|chunk| {
            chunk
                .get_value(key)
                .unwrap_or_else(txn_read_failed)
                .is_some()
        }))
    }

    pub fn key_hash_exists(&self, key_hashes: &[u64]) -> Result<bool> {
        for chunk in &self.chunks {
            let hash_index = chunk.load_hash_index().unwrap_or_else(txn_read_failed);
            if hash_index.any_exists(key_hashes) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub fn expire_ttl_cache(&self) {
        for chunk in &self.chunks {
            chunk.hash_index.expire(0);
        }
    }

    /// Clones this txn file with rebuilt metadata derived from the given
    /// reference while reusing the already-loaded chunk handles.
    ///
    /// The shard version may advance when a txn-file lock survives region
    /// topology changes such as merge. The transaction identity and chunk list
    /// must stay unchanged, but the cloned file should carry the refreshed
    /// shard version from the new reference so later persistence targets
    /// the current shard metadata.
    pub fn clone_with_ref(&self, txn_file_ref: &kvenginepb::TxnFileRef) -> Result<Self> {
        if txn_file_ref.start_ts != self.start_ts() {
            return Err(Error::Other(format!(
                "txn file start_ts changed: {} -> {}",
                self.start_ts(),
                txn_file_ref.start_ts
            )));
        }
        if !self
            .chunks
            .iter()
            .map(|chunk| chunk.id())
            .eq(txn_file_ref.chunk_ids.iter().copied())
        {
            return Err(Error::Other(format!(
                "txn file chunk_ids changed: {:?} -> {:?}",
                self.chunk_ids(),
                txn_file_ref.get_chunk_ids()
            )));
        }
        let id = TxnFileId::new(self.id.shard_id, txn_file_ref.shard_ver, self.id.start_ts);
        Self::new(
            id,
            self.chunks.clone(),
            TxnCtx::from_txn_file_ref(txn_file_ref),
        )
    }

    pub fn get_lock_val_prefix(&self) -> &[u8] {
        self.txn_ctx.lock_val_prefix.chunk()
    }

    pub fn lock_val_prefix(&self) -> Bytes {
        self.txn_ctx.lock_val_prefix.clone()
    }

    pub fn get_inserts(&self) -> u32 {
        self.chunks.iter().map(|chunk| chunk.inserts).sum()
    }

    pub fn get_check_not_exists(&self) -> u32 {
        self.chunks.iter().map(|chunk| chunk.check_non_exists).sum()
    }

    pub fn smallest(&self) -> InnerKey<'_> {
        self.chunks.first().unwrap().index.smallest()
    }

    pub fn biggest(&self) -> InnerKey<'_> {
        self.chunks.last().unwrap().index.biggest()
    }

    // The chunks are expected to belong to the same transaction.
    pub fn merge_chunks(lhs: &Self, rhs: &Self) -> Vec<TxnChunk> {
        debug_assert!(lhs.start_ts() == rhs.start_ts());
        let merge_iter =
            lhs.chunks
                .clone()
                .into_iter()
                .merge_join_by(rhs.chunks.clone(), |m, n| {
                    if m.id() == n.id() {
                        cmp::Ordering::Equal
                    } else {
                        m.get_index().smallest().cmp(&n.get_index().smallest())
                    }
                });
        merge_iter
            .into_iter()
            .map(|x| match x {
                itertools::EitherOrBoth::Both(x, _) => x,
                itertools::EitherOrBoth::Left(x) => x,
                itertools::EitherOrBoth::Right(x) => x,
            })
            .collect()
    }

    pub fn validate(&self) -> Result<()> {
        for chunks in self.chunks.windows(2) {
            if chunks[0].index.biggest() >= chunks[1].index.smallest() {
                error!("txn chunks overlap"; "txn_file" => ?self, "chunk0" => ?chunks[0], "chunk1" => ?chunks[1]);
                return Err(Error::Other("txn chunks overlap".to_string()));
            }
        }
        Ok(())
    }

    pub fn to_txn_file_ref(
        &self,
        bounds: Option<&[DataBound<'_>]>,
    ) -> Option<kvenginepb::TxnFileRef> {
        let chunk_ids = if let Some(bounds) = bounds {
            self.chunk_ids_in_bounds(bounds)
        } else {
            self.chunk_ids()
        };
        if chunk_ids.is_empty() {
            return None;
        }

        let mut txn_file_ref = kvenginepb::TxnFileRef::default();
        txn_file_ref.set_start_ts(self.id.start_ts);
        txn_file_ref.set_shard_ver(self.id.shard_ver);
        self.txn_ctx.to_txn_file_ref(&mut txn_file_ref);
        txn_file_ref.set_chunk_ids(chunk_ids);
        Some(txn_file_ref)
    }

    /// Test key existence within both bounds without materializing a lock or
    /// write value.
    pub fn has_data_in_bound(&self, bound: DataBound<'_>) -> Result<bool> {
        let found = TxnFileScanBudget::run_sync(|budget| {
            self.find_map_key(bound, budget, |_| Ok(Some(())))
        })?;
        Ok(found.is_some())
    }

    /// Visit raw keys in order. Stop at the first match or visitor error,
    /// without materializing a lock value.
    pub(crate) async fn find_map_key<T>(
        &self,
        bound: DataBound<'_>,
        mut budget: TxnFileScanBudget,
        mut visit: impl FnMut(InnerKey<'_>) -> Result<Option<T>>,
    ) -> Result<Option<T>> {
        let lower = bound.lower_bound.max(self.lower_bound());
        let upper = self.upper_bound();
        if lower >= upper || bound.less_than_key(lower) {
            return Ok(None);
        }
        let first = self
            .chunks
            .partition_point(|chunk| chunk.index.biggest() < lower);
        for chunk in &self.chunks[first..] {
            if chunk.index.smallest() >= upper || bound.less_than_key(chunk.index.smallest()) {
                break;
            }
            let mut iter = TxnChunkIterator::new(chunk.clone(), false);
            iter.seek(lower)?;
            while iter.valid() {
                let key = iter.key();
                if key >= upper || bound.less_than_key(key) {
                    return Ok(None);
                }
                if let Some(result) = visit(key)? {
                    return Ok(Some(result));
                }
                iter.next()?;
                budget.on_entry().await;
            }
        }
        Ok(None)
    }

    pub fn has_over_bound_data(&self, start: InnerKey<'_>, end: InnerKey<'_>) -> bool {
        self.lower_bound() < start || self.upper_bound() > end
    }

    fn constraint_chunks<'a>(
        &'a self,
        bound: DataBound<'a>,
    ) -> impl StdIterator<Item = (&'a TxnChunk, Option<InnerKey<'a>>)> {
        self.chunks
            .iter()
            .take_while(move |chunk| !bound.less_than_key(chunk.index.smallest()))
            .filter(move |chunk| {
                chunk.has_constraint() && !chunk.data_bound().less_than_key(bound.lower_bound)
            })
            .enumerate()
            .map(move |(i, chunk)| (chunk, (i == 0).then_some(bound.lower_bound)))
    }

    /// Visits constraint entries in key order until the checker stops or fails.
    pub fn iter_check_entries<C: EntryChecker>(
        &self,
        bound: DataBound<'_>,
        checker: &mut C,
    ) -> Result<()> {
        for (chunk, start) in self.constraint_chunks(bound) {
            if !chunk.iter_check_entries(start, bound, checker)? {
                break;
            }
        }
        Ok(())
    }

    /// Retains traversal progress while the checker reads the current entry.
    pub async fn iter_check_entries_async<C: EntryChecker + Send>(
        &self,
        bound: DataBound<'_>,
        checker: &mut C,
    ) -> Result<()> {
        let mut budget = TxnFileScanBudget::cooperative();
        for (chunk, start) in self.constraint_chunks(bound) {
            if !chunk
                .iter_check_entries_with_budget(start, bound, checker, &mut budget)
                .await?
            {
                break;
            }
        }
        Ok(())
    }

    // `TXN_FILE_FORMAT_V1` only support optimistic txn as it does not include the
    // pessimistic action field.
    pub fn support_pessimistic_txn(&self) -> bool {
        self.chunks
            .iter()
            .all(|chunk| chunk.footer.format_version >= TXN_FILE_FORMAT_V2)
    }
}

impl fmt::Debug for TxnFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TxnFile")
            .field("id", &self.id)
            .field("txn_ctx", &self.txn_ctx)
            .field("size", &self.size)
            .field("chunks", &self.chunk_ids())
            .finish()
    }
}

impl Deref for TxnFile {
    type Target = TxnFileInner;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

/// Checks transaction entries in order and can stop the scan at the current
/// key.
pub trait EntryChecker {
    fn should_check(&self, _entry: &TxnChunkIterator) -> Result<bool> {
        Ok(true)
    }

    /// Return `Ok(false)` to stop at this entry, or `Err` if the check could
    /// not complete.
    fn check(&mut self, entry: &TxnChunkIterator) -> Result<bool>;

    /// Retries only this entry on a cache miss. Commit checker side effects
    /// after fallible reads, or override this method to resume a multi-step
    /// check.
    fn check_async(
        &mut self,
        entry: &TxnChunkIterator,
    ) -> impl std::future::Future<Output = Result<bool>> + Send
    where
        Self: Sized + Send,
    {
        table::with_not_ready_retry(move || self.check(entry))
    }
}

pub struct TxnFileInner {
    id: TxnFileId,
    txn_ctx: TxnCtx,
    chunks: Vec<TxnChunk>,
    size: usize,
}

impl TxnFileInner {
    fn new(id: TxnFileId, chunks: Vec<TxnChunk>, txn_ctx: TxnCtx, size: usize) -> Self {
        Self {
            id,
            chunks,
            txn_ctx,
            size,
        }
    }

    pub fn version(&self) -> u64 {
        self.txn_ctx.version
    }

    pub fn txn_ctx(&self) -> &TxnCtx {
        &self.txn_ctx
    }

    pub fn shard_ver(&self) -> u64 {
        self.id.shard_ver
    }

    pub fn start_ts(&self) -> u64 {
        self.id.start_ts
    }

    pub fn id(&self) -> TxnFileId {
        self.id
    }

    pub fn chunk_ids(&self) -> Vec<u64> {
        self.chunks.iter().map(|chunk| chunk.id()).collect()
    }

    pub fn chunk_ids_in_bounds(&self, bounds: &[DataBound<'_>]) -> Vec<u64> {
        self.chunks
            .iter()
            .filter(|chunk| {
                let chunk_bound = chunk.data_bound();
                bounds.iter().any(|bound| bound.overlap_bound(chunk_bound))
            })
            .map(|chunk| chunk.id())
            .collect()
    }

    pub fn size(&self) -> usize {
        self.size
    }

    pub fn is_empty(&self) -> bool {
        self.chunks.is_empty()
    }

    pub fn lower_bound(&self) -> InnerKey<'_> {
        self.txn_ctx.lower_bound()
    }

    pub fn upper_bound(&self) -> InnerKey<'_> {
        self.txn_ctx.upper_bound()
    }
}

#[derive(Clone)]
pub struct TxnChunk {
    inner: Arc<TxnChunkInner>,
}

impl fmt::Debug for TxnChunk {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let chunk_index = self.get_index();
        f.debug_struct("TxnChunk")
            .field("id", &self.id())
            .field("size", &self.size())
            .field("inserts", &self.get_inserts())
            .field("check_not_exists", &self.get_check_non_exists())
            .field("num_blocks", &chunk_index.num_blocks())
            .field("smallest", &chunk_index.smallest())
            .field("biggest", &chunk_index.biggest())
            .finish()
    }
}

impl TxnChunk {
    pub fn new(
        file: Arc<dyn File>,
        cache: BlockCache,
        encryption_state: EncryptionState,
    ) -> Result<Self> {
        let inner = TxnChunkInner::new(file, cache, encryption_state)?;
        Ok(Self {
            inner: Arc::new(inner),
        })
    }

    /// Returns whether anyone else, such as a transaction file or an iterator,
    /// holds this chunk and may still read its file.
    pub(crate) fn is_shared(&self) -> bool {
        Arc::strong_count(&self.inner) > 1
    }

    fn get_value(&self, key: InnerKey<'_>) -> Result<Option<TxnChunkIterator>> {
        let key_hash = farmhash::fingerprint64(key.deref());
        let hash_index = self.load_hash_index()?;
        if let Some(key_addr) = hash_index.get_entry(key_hash) {
            let mut iter = TxnChunkIterator::new(self.clone(), false);
            iter.locate_key(key_addr)?;
            if !iter.valid() {
                return Err(Error::InvalidFileSize);
            }
            if iter.key() != key {
                // There may be hash conflict.
                warn!("hash conflict"; "iter.key" => ?iter.key(), "key" => ?key, "file" => self.file.id());
                iter.seek(key)?;
            }
            if iter.valid() && iter.key() == key {
                return Ok(Some(iter));
            }
        }
        Ok(None)
    }

    pub fn in_range(&self, range: (InnerKey<'_>, InnerKey<'_>)) -> bool {
        self.index.smallest() < range.1 && range.0 <= self.index.biggest()
    }

    /// Returns false when the upper bound or an early stop ends the file scan.
    pub fn iter_check_entries<C: EntryChecker>(
        &self,
        seek_key: Option<InnerKey<'_>>,
        bound: DataBound<'_>,
        checker: &mut C,
    ) -> Result<bool> {
        let mut entries = ConstraintEntries::new(self, seek_key);
        while let Some(entry) = entries.next()? {
            if bound.less_than_key(entry.key())
                || (checker.should_check(entry)? && !checker.check(entry)?)
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Keeps the current entry positioned until its asynchronous check
    /// completes.
    pub async fn iter_check_entries_async<C: EntryChecker + Send>(
        &self,
        seek_key: Option<InnerKey<'_>>,
        bound: DataBound<'_>,
        checker: &mut C,
    ) -> Result<bool> {
        self.iter_check_entries_with_budget(
            seek_key,
            bound,
            checker,
            &mut TxnFileScanBudget::cooperative(),
        )
        .await
    }

    async fn iter_check_entries_with_budget<C: EntryChecker + Send>(
        &self,
        seek_key: Option<InnerKey<'_>>,
        bound: DataBound<'_>,
        checker: &mut C,
        budget: &mut TxnFileScanBudget,
    ) -> Result<bool> {
        let mut entries = ConstraintEntries::new(self, seek_key);
        while let Some(entry) = entries.next()? {
            if bound.less_than_key(entry.key()) {
                return Ok(false);
            }
            let filter = &mut *checker;
            let needs_check =
                table::with_not_ready_retry(move || filter.should_check(entry)).await?;
            if needs_check && !checker.check_async(entry).await? {
                return Ok(false);
            }
            budget.on_entry().await;
        }
        Ok(true)
    }

    pub const fn footer_size() -> usize {
        TXN_FILE_CHUNK_FOOTER_SIZE
    }
}

impl Deref for TxnChunk {
    type Target = TxnChunkInner;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl BoundedDataSet for TxnChunk {
    fn data_bound(&self) -> DataBound<'_> {
        DataBound::new(self.index.smallest(), self.index.biggest(), true)
    }
}

pub struct TxnChunkInner {
    file: Arc<dyn File>,
    cache: BlockCache,
    footer: TxnChunkFooter,
    index: TxnChunkIndex,
    hash_index: TtlCache<TxnChunkHashIndex>,
    inserts: u32,
    check_non_exists: u32,
    pessimistic_locks: u32,
    pessimistic_constraints: u32,
    encryption_state: EncryptionState,
    encryption_ver: u32,

    /// Bitmap of block_pos indicate that the block have entries of constraint
    /// op.
    ///
    /// Used to filter blocks for check constraint.
    ///
    /// When it's empty, the chunk was of old format built without bitmap
    /// property, then all blocks should be read.
    check_constraint_blocks: BlockBitmap,
}

#[derive(Clone)]
pub struct TxnChunkIndex {
    block_offs: Bytes,
    key_offs: Bytes,
    keys: Bytes,
    num_blocks: usize,
}

impl TxnChunkIndex {
    fn new(mut idx_data: Bytes, data_len: u32) -> Result<Self> {
        let num_blocks = idx_data
            .try_get_u32_le()
            .map_err(|_| Error::InvalidFileSize)? as usize;
        if num_blocks == 0 || num_blocks >= idx_data.len() / (2 * U32_SIZE) {
            return Err(Error::InvalidFileSize);
        }
        let offsets_len = (num_blocks + 1) * U32_SIZE;
        let block_offs = idx_data.split_to(offsets_len);
        let key_offs = idx_data.split_to(offsets_len);
        let index = Self {
            block_offs,
            key_offs,
            keys: idx_data,
            num_blocks,
        };
        if index.get_block_off(0) != 0
            || index.get_block_off(num_blocks) != data_len as usize
            || index.get_block_key_off(0) != 0
            || index.get_block_key_off(num_blocks) > index.keys.len()
        {
            return Err(Error::InvalidFileSize);
        }
        for i in 0..num_blocks {
            if index.get_block_off(i) >= index.get_block_off(i + 1)
                || index.get_block_key_off(i) > index.get_block_key_off(i + 1)
            {
                return Err(Error::InvalidFileSize);
            }
        }
        Ok(index)
    }

    fn get_block_key_off(&self, i: usize) -> usize {
        (&self.key_offs[i * U32_SIZE..]).get_u32_le() as usize
    }

    fn inner_block_key(&self, i: usize) -> InnerKey<'_> {
        let start_off = self.get_block_key_off(i);
        let end_off = self.get_block_key_off(i + 1);
        InnerKey::from_inner_buf(&self.keys[start_off..end_off])
    }

    fn block_key(&self, i: usize) -> &[u8] {
        let start_off = self.get_block_key_off(i);
        let end_off = self.get_block_key_off(i + 1);
        &self.keys[start_off..end_off]
    }

    fn seek_block(&self, inner_key: InnerKey<'_>) -> usize {
        search(self.num_blocks, |i| self.inner_block_key(i) > inner_key)
    }

    fn get_block_off(&self, i: usize) -> usize {
        (&self.block_offs[i * U32_SIZE..]).get_u32_le() as usize
    }

    pub fn smallest(&self) -> InnerKey<'_> {
        self.inner_block_key(0)
    }

    pub fn biggest(&self) -> InnerKey<'_> {
        let off = self.get_block_key_off(self.num_blocks);
        InnerKey::from_inner_buf(&self.keys[off..])
    }

    pub fn num_blocks(&self) -> usize {
        self.num_blocks
    }
}

impl TxnChunkInner {
    pub fn new(
        file: Arc<dyn File>,
        cache: BlockCache,
        encryption_state: EncryptionState,
    ) -> Result<Self> {
        let footer = Self::load_footer(&file)?;
        let idx_length = footer.hash_index_offset - footer.index_offset;
        let raw_idx_data = file.read(footer.index_offset as u64, idx_length as usize)?;
        let idx_data =
            Self::validate_and_trim_checksum(file.as_ref(), raw_idx_data, footer.checksum_type)?;
        let properties_length =
            file.size() as usize - footer.properties_offset as usize - TXN_FILE_CHUNK_FOOTER_SIZE;
        let raw_properties = file.read(footer.properties_offset as u64, properties_length)?;
        let properties =
            Self::validate_and_trim_checksum(file.as_ref(), raw_properties, footer.checksum_type)?;
        let mut inserts = 0;
        let mut check_non_exists = 0;
        let mut pessimistic_locks = 0;
        let mut pessimistic_constraints = 0;
        let mut check_constraint_blocks = BlockBitmap::default();
        let mut encryption_ver = 0;
        let mut prop_slice = properties.chunk();
        while !prop_slice.is_empty() {
            let (key, val, remained) = table::sstable::parse_prop_data(prop_slice)?;
            if key == TXN_FILE_PROP_INSERT_COUNT.as_bytes() {
                inserts = table::sstable::parse_u32_property(val)?;
            } else if key == TXN_FILE_PROP_CHECK_NON_EXIST_COUNT.as_bytes() {
                check_non_exists = table::sstable::parse_u32_property(val)?;
            } else if key == TXN_FILE_PROP_PESSIMISTIC_LOCK_COUNT.as_bytes() {
                pessimistic_locks = table::sstable::parse_u32_property(val)?;
            } else if key == TXN_FILE_PROP_PESSIMISTIC_CONSTRAINT_COUNT.as_bytes() {
                pessimistic_constraints = table::sstable::parse_u32_property(val)?;
            } else if key == TXN_FILE_PROP_ENCRYPTION_VER.as_bytes() {
                encryption_ver = table::sstable::parse_u32_property(val)?;
                if matches!(&encryption_state, EncryptionState::Disabled) {
                    return Err(Error::NeedEncryptionKey {
                        chunk_id: file.id(),
                        encryption_ver,
                    });
                }
            } else if key == TXN_FILE_PROP_CHECK_CONSTRAINT_BLOCKS.as_bytes() {
                check_constraint_blocks = BlockBitmap::unmarshall(val.to_vec());
            }
            prop_slice = remained;
        }
        let index = TxnChunkIndex::new(idx_data, footer.index_offset)?;
        if !check_constraint_blocks.is_empty()
            && check_constraint_blocks.data.len() != index.num_blocks
        {
            return Err(Error::InvalidFileSize);
        }
        let chunk = Self {
            file,
            cache,
            footer,
            index,
            hash_index: TtlCache::default(),
            check_non_exists,
            inserts,
            pessimistic_locks,
            pessimistic_constraints,
            encryption_state,
            encryption_ver,
            check_constraint_blocks,
        };
        chunk.load_hash_index()?;
        Ok(chunk)
    }

    fn load_footer(file: &Arc<dyn File>) -> Result<TxnChunkFooter> {
        let mut footer = TxnChunkFooter::default();
        let footer_buf = file.read_footer(TxnChunk::footer_size())?;
        footer.unmarshal(&footer_buf);
        if footer.magic != TXN_FILE_MAGIC {
            return Err(Error::InvalidMagicNumber);
        }
        if !matches!(
            footer.format_version,
            TXN_FILE_FORMAT_V1 | TXN_FILE_FORMAT_V2
        ) {
            return Err(Error::Other(format!(
                "txn chunk {} unsupported format {}",
                file.id(),
                footer.format_version
            )));
        }
        if footer.index_offset > footer.hash_index_offset
            || footer.hash_index_offset > footer.properties_offset
            || u64::from(footer.properties_offset) + TXN_FILE_CHUNK_FOOTER_SIZE as u64 > file.size()
        {
            return Err(Error::InvalidFileSize);
        }
        Ok(footer)
    }

    pub fn id(&self) -> u64 {
        self.file.id()
    }

    pub fn size(&self) -> usize {
        self.file.size() as usize
    }

    pub fn get_check_non_exists(&self) -> u32 {
        self.check_non_exists
    }

    pub fn get_inserts(&self) -> u32 {
        self.inserts
    }

    pub fn get_check_constraint_blocks(&self) -> &BlockBitmap {
        &self.check_constraint_blocks
    }

    fn has_constraint(&self) -> bool {
        self.inserts != 0
            || self.check_non_exists != 0
            || self.pessimistic_locks != 0
            || self.pessimistic_constraints != 0
    }

    pub fn get_index(&self) -> &TxnChunkIndex {
        &self.index
    }

    pub fn load_block(&self, pos: usize, decryption_buf: &mut Vec<u8>) -> Result<Bytes> {
        if pos >= self.index.num_blocks() {
            return Err(Error::InvalidFileSize);
        }
        let block_off = self.index.get_block_off(pos);
        let next_block_off = self.index.get_block_off(pos + 1);
        let length = next_block_off - block_off;

        let cache_key = BlockCacheKey::new(self.file.id(), block_off as u32);
        self.cache.try_get_with(cache_key, || {
            let block = self.read_block_from_file(block_off as u64, length, decryption_buf)?;
            TxnChunkBlockIterator::validate_header(self.index.block_key(pos), &block)?;
            Ok(block)
        })
    }

    fn read_block_from_file(
        &self,
        offset: u64,
        length: usize,
        decryption_buf: &mut Vec<u8>,
    ) -> Result<Bytes> {
        let raw_block = if matches!(&self.encryption_state, EncryptionState::Disabled) {
            self.file.read(offset, length)?
        } else {
            decryption_buf.resize(length, 0);
            self.file.read_at(decryption_buf, offset)?;
            let encryption_key = self
                .encryption_state
                .switch_if_header_mismatch(self.encryption_ver)
                .map_err(|_| {
                    Error::EncryptionKeyUnavailable("encryption key is not ready".to_owned())
                })?;
            let mut block = Vec::with_capacity(length + encryption_key.encryption_block_size());
            encryption_key.decrypt(decryption_buf, self.file.id(), offset as u32, &mut block);
            Bytes::from(block)
        };
        Self::validate_and_trim_checksum(self.file.as_ref(), raw_block, self.footer.checksum_type)
    }

    fn validate_and_trim_checksum(
        file: &dyn File,
        data: Bytes,
        checksum_type: u8,
    ) -> Result<Bytes> {
        if data.len() < 4 {
            return Err(Error::InvalidChecksum(String::from("data is too short")));
        }
        let content_len = data.len() - 4;
        let checksum = (&data[content_len..]).get_u32_le();
        let content = data.slice(..data.len() - 4);
        let got_checksum = ChecksumType::try_from(checksum_type)?.checksum(&content);
        if checksum != got_checksum {
            if let Some(path) = file.path().as_ref() {
                let res = std::fs::remove_file(path);
                warn!("remove corrupted txn file"; "file_id" => file.id(), "path" => ?path, "res" => ?res);
            }
            return Err(Error::InvalidChecksum(format!(
                "checksum mismatch expect {} got {} file_id {}",
                checksum,
                got_checksum,
                file.id()
            )));
        }
        Ok(content)
    }

    fn load_hash_index(&self) -> Result<Arc<TxnChunkHashIndex>> {
        self.hash_index
            .get(|| -> Result<TxnChunkHashIndex> { self.init_hash_index() })
    }

    fn init_hash_index(&self) -> Result<TxnChunkHashIndex> {
        let offset = self.footer.hash_index_offset as u64;
        let length = (self.footer.properties_offset as usize) - offset as usize;
        let raw_hash_idx_data = self.file.read(offset, length)?;
        let hash_idx_data = Self::validate_and_trim_checksum(
            self.file.as_ref(),
            raw_hash_idx_data,
            self.footer.checksum_type,
        )?;
        TxnChunkHashIndex::new(hash_idx_data, self.index.num_blocks())
    }
}

pub struct SkipOpTxnFileIterator {
    inner: TxnFileIterator,
    skip_lock: bool,
    skip_check_not_exist: bool,
}

impl SkipOpTxnFileIterator {
    pub fn new(
        txn_file_iter: TxnFileIterator,
        skip_lock: bool,
        skip_check_not_exist: bool,
    ) -> Self {
        Self {
            inner: txn_file_iter,
            skip_lock,
            skip_check_not_exist,
        }
    }

    fn should_skip(&self) -> bool {
        if self.inner.valid() && (self.skip_lock || self.skip_check_not_exist) {
            let op = self.inner.get_op().unwrap_or_else(txn_read_failed);
            if self.skip_lock && op == OP_LOCK {
                return true;
            }
            if self.skip_check_not_exist && op == OP_CHECK_NOT_EXIST {
                return true;
            }
        }
        false
    }
}

impl Iterator for SkipOpTxnFileIterator {
    fn next(&mut self) -> Result<()> {
        loop {
            self.inner.next()?;
            if self.should_skip() {
                continue;
            }
            break;
        }
        Ok(())
    }

    fn next_version(&mut self) -> Result<bool> {
        Ok(false)
    }

    fn rewind(&mut self) -> Result<()> {
        self.inner.rewind()?;
        if self.should_skip() {
            self.next()?;
        }
        Ok(())
    }

    fn seek(&mut self, key: InnerKey<'_>) -> Result<()> {
        self.inner.seek(key)?;
        if self.should_skip() {
            self.next()?;
        }
        Ok(())
    }

    fn key(&self) -> InnerKey<'_> {
        self.inner.key()
    }

    fn value(&self) -> Value {
        self.inner.value()
    }

    fn valid(&self) -> bool {
        self.inner.valid()
    }

    #[cfg(debug_assertions)]
    fn tag(&self) -> String {
        format!("txn-op:{}", self.inner.file.chunk_ids().iter().join(","))
    }
}

pub struct TxnFileIterator {
    file: TxnFile,
    reverse: bool,
    chunk_iter: Option<TxnChunkIterator>,
    chunk_idx: usize,
    val_buf: Vec<u8>,
    over_bounded: bool,
}

impl fmt::Debug for TxnFileIterator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TxnFileIterator")
            .field("file", &self.file)
            .field("reverse", &self.reverse)
            .field("chunk_iter", &self.chunk_iter)
            .field("chunk_idx", &self.chunk_idx)
            .field("val_buf", &LogValue::value(&self.val_buf))
            .field("over_bounded", &self.over_bounded)
            .finish()
    }
}

impl TxnFileIterator {
    pub fn new(file: TxnFile, reverse: bool) -> Self {
        let val_buf = if file.txn_ctx.is_lock() {
            file.txn_ctx.lock_val_prefix.to_vec()
        } else {
            file.txn_ctx.user_meta.to_vec()
        };
        Self {
            file,
            reverse,
            chunk_iter: None,
            chunk_idx: 0,
            val_buf,
            over_bounded: false,
        }
    }

    /// Decode the operation of the current transaction record.
    pub fn get_op(&self) -> Result<u8> {
        self.chunk_iter.as_ref().unwrap().get_op()
    }

    fn seek_chunk(&mut self, chunk_idx: usize, chunk: TxnChunk, key: InnerKey<'_>) {
        self.chunk_idx = chunk_idx;
        let mut chunk_iter = TxnChunkIterator::new(chunk, self.reverse);
        if self.reverse && chunk_idx + 1 == self.file.chunks.len() && key >= self.file.upper_bound()
        {
            chunk_iter
                .seek(self.file.upper_bound())
                .unwrap_or_else(txn_read_failed);
            if chunk_iter.valid() && chunk_iter.key() == self.file.upper_bound() {
                chunk_iter.next().unwrap_or_else(txn_read_failed);
            }
        } else if !self.reverse && chunk_idx == 0 && key < self.file.lower_bound() {
            chunk_iter
                .seek(self.file.lower_bound())
                .unwrap_or_else(txn_read_failed);
        } else {
            chunk_iter.seek(key).unwrap_or_else(txn_read_failed);
        }
        self.chunk_iter = Some(chunk_iter);
        self.sync_val();
    }

    fn sync_over_bound(&mut self) -> bool /* over_bounded */ {
        let chunk_iter = self.chunk_iter.as_ref().unwrap();
        if self.chunk_idx == 0 && chunk_iter.key() < self.file.lower_bound()
            || self.chunk_idx + 1 == self.file.chunks.len()
                && chunk_iter.key() >= self.file.upper_bound()
        {
            self.over_bounded = true;
        }
        self.over_bounded
    }

    fn sync_val(&mut self) {
        if !self.valid() {
            return;
        }
        if self.sync_over_bound() {
            return;
        }

        let chunk_iter = self.chunk_iter.as_ref().unwrap();
        let val = chunk_iter.get_value();
        if self.file.txn_ctx.is_lock() {
            // op of the lock may be different for each entry, it's at the first byte of the
            // lock prefix we need to sync it.
            self.val_buf[0] =
                Self::op_to_lock_op(chunk_iter.get_op().unwrap_or_else(txn_read_failed));
            self.val_buf
                .truncate(self.file.txn_ctx.lock_val_prefix.len());
            self.val_buf.push(txn_types::SHORT_VALUE_PREFIX);
            self.val_buf.encode_var_u64(val.len() as u64).unwrap();
            self.val_buf.extend_from_slice(val);
        } else {
            self.val_buf.truncate(USER_META_SIZE);
            self.val_buf.extend_from_slice(val);
        }
    }

    fn op_to_lock_op(op: u8) -> u8 {
        match op {
            OP_LOCK => txn_types::LockType::Lock.to_u8(),
            OP_DELETE => txn_types::LockType::Delete.to_u8(),
            _ => txn_types::LockType::Put.to_u8(),
        }
    }
}

impl Iterator for TxnFileIterator {
    fn next(&mut self) -> Result<()> {
        if !self.valid() {
            return Ok(());
        }
        let chunk_iter = self.chunk_iter.as_mut().unwrap();
        chunk_iter.next().unwrap_or_else(txn_read_failed);
        if !chunk_iter.valid() {
            if self.reverse {
                if self.chunk_idx == 0 {
                    self.chunk_iter = None;
                    return Ok(());
                }
                self.chunk_idx -= 1;
            } else {
                if self.chunk_idx == self.file.chunks.len() - 1 {
                    self.chunk_iter = None;
                    return Ok(());
                }
                self.chunk_idx += 1;
            }
            let mut new_chunk_iter =
                TxnChunkIterator::new(self.file.chunks[self.chunk_idx].clone(), self.reverse);
            new_chunk_iter.rewind().unwrap_or_else(txn_read_failed);
            self.chunk_iter = Some(new_chunk_iter);
        }
        self.sync_val();
        Ok(())
    }

    fn next_version(&mut self) -> Result<bool> {
        Ok(false)
    }

    fn rewind(&mut self) -> Result<()> {
        if self.file.is_empty() {
            return Ok(());
        }
        self.over_bounded = false;
        let file = self.file.clone();
        if self.reverse {
            self.seek(file.upper_bound())?;
        } else {
            self.seek(file.lower_bound())?;
        }
        Ok(())
    }

    fn seek(&mut self, key: InnerKey<'_>) -> Result<()> {
        if self.file.is_empty() {
            return Ok(());
        }
        self.over_bounded = false;
        if self.reverse {
            for (i, chunk) in self.file.chunks.iter().enumerate().rev() {
                if key >= chunk.index.smallest() {
                    self.seek_chunk(i, chunk.clone(), key);
                    return Ok(());
                }
            }
            // key is smaller than first chunk smallest.
        } else {
            for (i, chunk) in self.file.chunks.iter().enumerate() {
                if key <= chunk.index.biggest() {
                    self.seek_chunk(i, chunk.clone(), key);
                    return Ok(());
                }
            }
            // key is greater than last chunk biggest.
        }
        self.chunk_iter = None;
        Ok(())
    }

    fn key(&self) -> InnerKey<'_> {
        self.chunk_iter.as_ref().unwrap().key()
    }

    fn value(&self) -> Value {
        Value::new_with_meta_version(
            0,
            self.file.version(),
            self.file.txn_ctx.user_meta.len() as u8,
            &self.val_buf,
        )
    }

    fn valid(&self) -> bool {
        !self.file.is_empty()
            && !self.over_bounded
            && self
                .chunk_iter
                .as_ref()
                .map(|it| it.valid())
                .unwrap_or_default()
    }

    #[cfg(debug_assertions)]
    fn tag(&self) -> String {
        format!("txn:{}", self.file.chunk_ids().iter().join(","))
    }
}

/// Cursor over one transaction chunk. After a navigation error, discard the
/// cursor.
pub struct TxnChunkIterator {
    chunk: TxnChunk,
    block_iter: TxnChunkBlockIterator,
    num_blocks: usize,
    block_pos: usize,
    reverse: bool,
    decryption_buf: Vec<u8>,
}

impl fmt::Debug for TxnChunkIterator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TxnChunkIterator")
            .field("chunk", &self.chunk)
            .field("block_iter", &self.block_iter)
            .field("num_blocks", &self.num_blocks)
            .field("block_pos", &self.block_pos)
            .field("reverse", &self.reverse)
            .finish()
    }
}

impl TxnChunkIterator {
    pub fn new(chunk: TxnChunk, reverse: bool) -> Self {
        let num_blocks = chunk.index.num_blocks;
        let block_iter = TxnChunkBlockIterator::new(chunk.footer.format_version);
        Self {
            chunk,
            block_iter,
            num_blocks,
            block_pos: 0,
            reverse,
            decryption_buf: Vec::new(),
        }
    }

    fn seek_inner(&mut self, key: InnerKey<'_>) -> Result<()> {
        self.block_pos = self.chunk.index.seek_block(key).saturating_sub(1);
        self.load_block()?;
        self.block_iter.seek(key);
        if !self.block_iter.valid() && self.block_pos + 1 < self.num_blocks {
            self.block_pos += 1;
            self.load_block()?;
            self.block_iter.seek(key);
        }
        Ok(())
    }

    fn load_block(&mut self) -> Result<()> {
        self.block_iter.valid = false;
        let block = self
            .chunk
            .load_block(self.block_pos, &mut self.decryption_buf)?;
        self.block_iter
            .set_block(self.chunk.index.block_key(self.block_pos), block);
        Ok(())
    }

    fn next_inner(&mut self) -> Result<()> {
        self.block_iter.next();
        if self.valid() {
            return Ok(());
        }
        if self.block_pos + 1 < self.num_blocks {
            self.block_pos += 1;
            self.load_block()?;
            self.block_iter.set_idx(0);
        }
        Ok(())
    }

    fn prev_inner(&mut self) -> Result<()> {
        self.block_iter.prev();
        if self.valid() {
            return Ok(());
        }
        if self.block_pos > 0 {
            self.block_pos -= 1;
            self.load_block()?;
            self.block_iter.set_idx(self.block_iter.num_keys as i32 - 1);
        }
        Ok(())
    }

    fn locate_key(&mut self, key_addr: KeyAddr) -> Result<()> {
        self.block_pos = key_addr.block_idx as usize;
        if self.block_pos >= self.num_blocks {
            return Err(Error::InvalidFileSize);
        }
        self.load_block()?;
        self.block_iter.set_idx(key_addr.key_idx as i32);
        Ok(())
    }

    pub fn next(&mut self) -> Result<()> {
        if self.reverse {
            self.prev_inner()
        } else {
            self.next_inner()
        }
    }

    pub fn rewind(&mut self) -> Result<()> {
        if self.reverse {
            self.block_pos = self.num_blocks - 1;
            self.load_block()?;
            self.block_iter.set_idx(self.block_iter.num_keys as i32 - 1);
        } else {
            self.block_pos = 0;
            self.load_block()?;
            self.block_iter.set_idx(0);
        }
        Ok(())
    }

    pub fn seek(&mut self, key: InnerKey<'_>) -> Result<()> {
        if self.reverse {
            if self.chunk.index.biggest() < key {
                self.rewind()?;
                return Ok(());
            }
            if key < self.chunk.index.smallest() {
                self.block_iter.valid = false;
                return Ok(());
            }
        } else {
            if key < self.chunk.index.smallest() {
                self.rewind()?;
                return Ok(());
            }
            if self.chunk.index.biggest() < key {
                self.block_iter.valid = false;
                return Ok(());
            }
        }
        self.seek_inner(key)?;
        if self.reverse {
            if self.block_iter.valid() && self.key() > key {
                self.prev_inner()?;
            } else if !self.block_iter.valid() {
                self.rewind()?;
            }
        }
        Ok(())
    }

    pub fn key(&self) -> InnerKey<'_> {
        InnerKey::from_inner_buf(&self.block_iter.key_buf)
    }

    /// Decode the operation of the current record.
    pub fn get_op(&self) -> Result<u8> {
        match self.block_iter.op {
            op @ (OP_PUT | OP_DELETE | OP_LOCK | OP_INSERT | OP_CHECK_NOT_EXIST) => Ok(op),
            op => Err(Error::Other(format!("invalid txn chunk operation {op}"))),
        }
    }

    /// Decode the pessimistic action, which defaults to SkipCheck in V1.
    pub fn pessimistic_action(&self) -> Result<PessimisticAction> {
        PessimisticAction::try_from(self.block_iter.pessimistic_action).map_err(Error::Other)
    }

    pub fn get_value(&self) -> &[u8] {
        self.block_iter.get_val()
    }

    pub fn valid(&self) -> bool {
        self.block_iter.num_keys > 0 && self.block_iter.valid()
    }
}

/// Walks only blocks marked for constraint checks, reusing the chunk cursor and
/// its decryption buffer across entries.
struct ConstraintEntries<'a> {
    iter: TxnChunkIterator,
    blocks: std::ops::Range<usize>,
    seek_key: Option<InnerKey<'a>>,
}

impl<'a> ConstraintEntries<'a> {
    fn new(chunk: &TxnChunk, seek_key: Option<InnerKey<'a>>) -> Self {
        let first = seek_key.map_or(0, |key| chunk.index.seek_block(key).saturating_sub(1));
        Self {
            iter: TxnChunkIterator::new(chunk.clone(), false),
            blocks: first..chunk.index.num_blocks(),
            seek_key,
        }
    }

    fn next(&mut self) -> Result<Option<&TxnChunkIterator>> {
        if self.iter.valid() {
            self.iter.block_iter.next();
        }
        while !self.iter.valid() {
            let marked = &self.iter.chunk.check_constraint_blocks;
            let Some(pos) = self.blocks.find(|&pos| marked.get(pos)) else {
                return Ok(None);
            };
            self.iter.block_pos = pos;
            self.iter.load_block()?;
            if let Some(key) = self.seek_key.take() {
                self.iter.block_iter.seek(key);
            } else {
                self.iter.block_iter.set_idx(0);
            }
        }
        Ok(Some(&self.iter))
    }
}

struct TxnChunkBlockIterator {
    format_version: u16,
    num_keys: usize,
    key_buf: Vec<u8>,
    common_prefix_len: usize,
    entry_offs: Bytes,
    block_data: Bytes,
    entry_idx: i32,
    op: u8,
    pessimistic_action: u8,
    val_start: usize,
    val_end: usize,
    valid: bool,
}

impl fmt::Debug for TxnChunkBlockIterator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TxnChunkBlockIterator")
            .field("num_keys", &self.num_keys)
            .field("key_buf", &LogValue::key(&self.key_buf))
            .field("common_prefix_len", &self.common_prefix_len)
            .field("entry_idx", &self.entry_idx)
            .field("op", &self.op)
            .field("pessimistic_action", &self.pessimistic_action)
            .field("val_start", &self.val_start)
            .field("val_end", &self.val_end)
            .field("valid", &self.valid)
            .finish()
    }
}

impl TxnChunkBlockIterator {
    fn new(format_version: u16) -> Self {
        Self {
            format_version,
            num_keys: 0,
            key_buf: vec![],
            common_prefix_len: 0,
            entry_offs: Bytes::default(),
            block_data: Bytes::default(),
            entry_idx: 0,
            op: 0,
            pessimistic_action: 0,
            val_start: 0,
            val_end: 0,
            valid: false,
        }
    }

    /// Validate the block envelope without reading individual entries.
    fn validate_header(block_key: &[u8], mut block: &[u8]) -> Result<()> {
        let num_keys = block.try_get_u32_le().map_err(|_| Error::InvalidFileSize)? as usize;
        let prefix_len = block.try_get_u16_le().map_err(|_| Error::InvalidFileSize)? as usize;
        if num_keys == 0 || num_keys >= block.len() / U32_SIZE || prefix_len > block_key.len() {
            return Err(Error::InvalidFileSize);
        }
        let (offsets, entries) = block.split_at((num_keys + 1) * U32_SIZE);
        if (&offsets[..U32_SIZE]).get_u32_le() != 0
            || (&offsets[num_keys * U32_SIZE..]).get_u32_le() as usize != entries.len()
        {
            return Err(Error::InvalidFileSize);
        }
        Ok(())
    }

    fn set_block(&mut self, block_key: &[u8], mut block: Bytes) {
        self.num_keys = block.get_u32_le() as usize;
        let common_prefix_len = block.get_u16_le() as usize;
        self.key_buf.truncate(0);
        self.key_buf
            .extend_from_slice(&block_key[..common_prefix_len]);
        self.common_prefix_len = common_prefix_len;
        self.entry_offs = block.slice(..(self.num_keys + 1) * U32_SIZE);
        block.advance(self.entry_offs.len());
        self.block_data = block;
    }

    fn get_common_prefix(&self) -> InnerKey<'_> {
        InnerKey::from_inner_buf(&self.key_buf[..self.common_prefix_len])
    }

    fn entry_addr(&self, i: usize) -> LocalAddr {
        LocalAddr::new(self.get_entry_off(i), self.get_entry_off(i + 1))
    }

    fn seek(&mut self, key: InnerKey<'_>) {
        let common = self.get_common_prefix();
        let (prefix, suffix) = key.split_at(common.len().min(key.len()));
        let idx = match prefix.cmp(common.as_ref()) {
            cmp::Ordering::Less => 0,
            cmp::Ordering::Greater => self.num_keys,
            cmp::Ordering::Equal if suffix.is_empty() => 0,
            cmp::Ordering::Equal => search(self.num_keys, |i| {
                self.entry_addr(i).split_entry(&self.block_data).0 >= suffix
            }),
        };
        self.set_idx(idx as i32);
    }

    fn set_idx(&mut self, i: i32) {
        self.entry_idx = i;
        self.valid = i >= 0 && (i as usize) < self.num_keys;
        if !self.valid {
            return;
        }

        let addr = self.entry_addr(i as usize);
        let (suffix, mut payload) = addr.split_entry(&self.block_data);
        self.key_buf.truncate(self.common_prefix_len);
        self.key_buf.extend_from_slice(suffix);
        self.op = payload.try_get_u8().unwrap_or_else(truncated_entry);
        if self.format_version >= TXN_FILE_FORMAT_V2 {
            self.pessimistic_action = payload.try_get_u8().unwrap_or_else(truncated_entry);
        }
        self.val_start = addr.end - payload.len();
        self.val_end = addr.end;
    }

    fn valid(&self) -> bool {
        self.valid
    }

    fn get_entry_off(&self, i: usize) -> usize {
        (&self.entry_offs[i * U32_SIZE..]).get_u32_le() as usize
    }

    fn get_val(&self) -> &[u8] {
        &self.block_data[self.val_start..self.val_end]
    }

    fn next(&mut self) {
        self.set_idx(self.entry_idx + 1);
    }

    fn prev(&mut self) {
        self.set_idx(self.entry_idx - 1);
    }
}

#[derive(Default)]
pub struct TxnChunkBuilder {
    chunk_id: u64,
    data_buf: Vec<u8>,
    block: TxnChunkBlockBuffer,
    block_keys: EntrySlice,
    block_offsets: Vec<u32>,
    idx_buf: Vec<u8>,
    target_block_size: usize,
    biggest_key: Vec<u8>,
    hash_idx_builder: HashIndexBuilder,
    insert_count: u32,
    check_not_exist_count: u32,
    pessimistic_lock_count: u32,
    pessimistic_check_constraint_count: u32,
    // Bitmap of block_pos which has constraint op.
    // for pessimistic txn, it means the block has entries that need to
    // either check constraint or pessimistic lock.
    check_constraint_blocks: BlockBitmap,
    checksum_type: ChecksumType,
    encryption_key: Option<EncryptionKey>,
    file_format_version: u16,
}

impl TxnChunkBuilder {
    pub fn new(
        chunk_id: u64,
        target_block_size: usize,
        encryption_key: Option<EncryptionKey>,
        file_format_version: u16,
    ) -> Self {
        Self {
            chunk_id,
            target_block_size,
            checksum_type: ChecksumType::Crc32,
            encryption_key,
            file_format_version,
            ..Default::default()
        }
    }

    #[inline]
    fn store_pessimistic_action(&self) -> bool {
        self.file_format_version >= TXN_FILE_FORMAT_V2
    }

    /// Appends an entry with checked lengths and addresses. Final file offsets
    /// are checked by `finish`. Discard the builder on error.
    pub fn add_entry(
        &mut self,
        inner_key: InnerKey<'_>,
        op: u8,
        pessimistic_action: PessimisticAction,
        val: &[u8],
    ) -> Result<()> {
        let key = inner_key.deref();
        let block_idx =
            u16::try_from(self.block_offsets.len()).map_err(|_| Error::FormatLimitExceeded)?;
        let key_idx = u16::try_from(self.block.length()).map_err(|_| Error::FormatLimitExceeded)?;
        u16::try_from(key.len()).map_err(|_| Error::FormatLimitExceeded)?;
        let key_hash = farmhash::fingerprint64(key);
        self.hash_idx_builder
            .add_key_hash(key_hash, KeyAddr::new(block_idx, key_idx));
        let entry_size = (U8_SIZE /* op */
            + if self.store_pessimistic_action() {
                U8_SIZE /* pessimistic_action */
            } else {
                0
            }
            + key.len())
        .checked_add(val.len())
        .ok_or(Error::FormatLimitExceeded)?;
        self.block.tmp_ops.push(op);
        self.block
            .tmp_pessimistic_actions
            .push(pessimistic_action as u8);
        self.block.tmp_keys.try_append(key)?;
        self.block.tmp_vals.try_append(val)?;
        self.block.kv_size = self
            .block
            .kv_size
            .checked_add(entry_size)
            .ok_or(Error::FormatLimitExceeded)?;
        self.block.update_common_prefix_len();
        if self.block.block_size() >= self.target_block_size {
            self.finish_block()?;
        }
        Ok(())
    }

    fn build_properties(&self, buf: &mut Vec<u8>) {
        if self.check_not_exist_count > 0 {
            Self::add_property(
                buf,
                TXN_FILE_PROP_CHECK_NON_EXIST_COUNT.as_bytes(),
                &self.check_not_exist_count.to_le_bytes(),
            );
        }
        if self.insert_count > 0 {
            Self::add_property(
                buf,
                TXN_FILE_PROP_INSERT_COUNT.as_bytes(),
                &self.insert_count.to_le_bytes(),
            );
        }
        if self.pessimistic_lock_count > 0 {
            Self::add_property(
                buf,
                TXN_FILE_PROP_PESSIMISTIC_LOCK_COUNT.as_bytes(),
                &self.pessimistic_lock_count.to_le_bytes(),
            );
        }
        if self.pessimistic_check_constraint_count > 0 {
            Self::add_property(
                buf,
                TXN_FILE_PROP_PESSIMISTIC_CONSTRAINT_COUNT.as_bytes(),
                &self.pessimistic_check_constraint_count.to_le_bytes(),
            );
        }
        Self::add_property(
            buf,
            TXN_FILE_PROP_CHECK_CONSTRAINT_BLOCKS.as_bytes(),
            &self.check_constraint_blocks.marshall(),
        );
        if let Some(encryption_key) = &self.encryption_key {
            Self::add_property(
                buf,
                TXN_FILE_PROP_ENCRYPTION_VER.as_bytes(),
                &encryption_key.encryption_header().to_le_bytes(),
            )
        }
        let checksum = self.checksum_type.checksum(buf);
        buf.put_u32_le(checksum);
    }

    fn add_property(buf: &mut Vec<u8>, key: &[u8], val: &[u8]) {
        buf.put_u16_le(key.len() as u16);
        buf.put_slice(key);
        buf.put_u32_le(val.len() as u32);
        buf.put_slice(val);
    }

    fn finish_block(&mut self) -> Result<()> {
        self.block_keys
            .try_append(self.block.tmp_keys.get_entry(0))?;
        self.block_offsets
            .push(u32::try_from(self.data_buf.len()).map_err(|_| Error::FormatLimitExceeded)?);
        let common_prefix_len = self.block.common_prefix_len;
        let num_entries = self.block.tmp_keys.length();
        let block_offset = self.data_buf.len();
        let entry_op_len = if self.store_pessimistic_action() {
            2
        } else {
            1
        };
        self.data_buf.put_u32_le(num_entries as u32);
        self.data_buf.put_u16_le(common_prefix_len as u16);
        let mut entry_offset = 0u32;
        let mut has_constraint = false;
        for i in 0..num_entries {
            self.data_buf.put_u32_le(entry_offset);
            let key = self.block.tmp_keys.get_entry(i);
            let val = self.block.tmp_vals.get_entry(i);
            let entry_size = format::checked_u32_sum(&[
                2, // Byte width of the u16 key suffix length.
                key.len() - common_prefix_len,
                entry_op_len,
                val.len(),
            ])? as u32;
            entry_offset = entry_offset
                .checked_add(entry_size)
                .ok_or(Error::FormatLimitExceeded)?;
        }
        self.data_buf.put_u32_le(entry_offset);
        for i in 0..num_entries {
            let key = self.block.tmp_keys.get_entry(i);
            self.data_buf.put_u16_le(
                u16::try_from(key.len() - common_prefix_len)
                    .map_err(|_| Error::FormatLimitExceeded)?,
            );
            self.data_buf.extend_from_slice(&key[common_prefix_len..]);
            let op = self.block.tmp_ops[i];
            let pessimistic_action = if self.store_pessimistic_action() {
                PessimisticAction::try_from(self.block.tmp_pessimistic_actions[i]).unwrap()
            } else {
                PessimisticAction::SkipCheck
            };
            if pessimistic_action != PessimisticAction::SkipCheck {
                match pessimistic_action {
                    PessimisticAction::DoCheck => {
                        self.pessimistic_lock_count = self
                            .pessimistic_lock_count
                            .checked_add(1)
                            .ok_or(Error::FormatLimitExceeded)?;
                    }
                    PessimisticAction::DoConstraintCheck => {
                        self.pessimistic_check_constraint_count = self
                            .pessimistic_check_constraint_count
                            .checked_add(1)
                            .ok_or(Error::FormatLimitExceeded)?;
                    }
                    _ => {}
                }
                has_constraint = true;
            } else {
                match op {
                    OP_INSERT => {
                        self.insert_count = self
                            .insert_count
                            .checked_add(1)
                            .ok_or(Error::FormatLimitExceeded)?;
                        has_constraint = true;
                    }
                    OP_CHECK_NOT_EXIST => {
                        self.check_not_exist_count = self
                            .check_not_exist_count
                            .checked_add(1)
                            .ok_or(Error::FormatLimitExceeded)?;
                        has_constraint = true;
                    }
                    _ => {}
                }
            }
            self.data_buf.push(op);
            if self.store_pessimistic_action() {
                self.data_buf.push(pessimistic_action as u8);
            }
            let val = self.block.tmp_vals.get_entry(i);
            self.data_buf.extend_from_slice(val);
        }
        // if this is a pessimistic txn, then we only use pessimic related count.
        if self.pessimistic_lock_count > 0 || self.pessimistic_check_constraint_count > 0 {
            self.insert_count = 0;
            self.check_not_exist_count = 0;
        }
        let checksum = self.checksum_type.checksum(&self.data_buf[block_offset..]);
        self.data_buf.put_u32_le(checksum);
        self.biggest_key.truncate(0);
        self.biggest_key
            .extend_from_slice(self.block.tmp_keys.get_last());
        self.check_constraint_blocks.push(has_constraint);
        self.block.reset();
        Ok(())
    }

    fn build_index(&mut self) -> Result<()> {
        let num_blocks = self.block_keys.length();
        self.idx_buf.put_u32_le(num_blocks as u32);
        for i in 0..num_blocks {
            let block_offset = self.block_offsets[i];
            self.idx_buf.put_u32_le(block_offset);
        }
        self.idx_buf.put_u32_le(
            u32::try_from(self.data_buf.len()).map_err(|_| Error::FormatLimitExceeded)?,
        );
        let mut offset = 0u32;
        for i in 0..num_blocks {
            self.idx_buf.put_u32_le(offset);
            let block_key = self.block_keys.get_entry(i);
            offset = offset
                .checked_add(
                    u32::try_from(block_key.len()).map_err(|_| Error::FormatLimitExceeded)?,
                )
                .ok_or(Error::FormatLimitExceeded)?;
        }
        self.idx_buf.put_u32_le(offset);
        for i in 0..num_blocks {
            let block_key = self.block_keys.get_entry(i);
            self.idx_buf.extend_from_slice(block_key)
        }
        self.idx_buf.extend_from_slice(&self.biggest_key);
        let checksum = self.checksum_type.checksum(&self.idx_buf);
        self.idx_buf.put_u32_le(checksum);
        Ok(())
    }

    fn build_blocks(&self, output: &mut Vec<u8>) {
        if let Some(encryption_key) = &self.encryption_key {
            for (i, &start) in self.block_offsets.iter().enumerate() {
                let end = if i + 1 < self.block_offsets.len() {
                    self.block_offsets[i + 1]
                } else {
                    self.data_buf.len() as u32
                };
                let data = &self.data_buf[start as usize..end as usize];
                encryption_key.encrypt(data, self.chunk_id, start, output);
            }
        } else {
            output.extend_from_slice(&self.data_buf);
        }
    }

    /// Appends the encoded chunk after checking its actual section lengths and
    /// footer offsets. Errors leave the output unchanged; discard the builder.
    pub fn finish(&mut self, data_buf: &mut Vec<u8>) -> Result<()> {
        if self.block.length() > 0 {
            self.finish_block()?;
        }

        debug_assert_eq!(self.check_constraint_blocks.len(), self.block_keys.length());

        self.build_index()?;
        let (bucket_buf, entry_buf) = self.hash_idx_builder.build()?;
        let mut hash_index_checksum = self.checksum_type.checksum(&bucket_buf);
        hash_index_checksum = self.checksum_type.append(hash_index_checksum, &entry_buf);
        // Include the trailing 4-byte u32 checksum.
        let hash_index_len = format::checked_u32_sum(&[bucket_buf.len(), entry_buf.len(), 4])?;
        let mut props = vec![];
        self.build_properties(&mut props);
        let index_offset = format::checked_u32_size(Some(self.data_buf.len()))? as u32;
        let hash_index_offset =
            format::checked_u32_sum(&[index_offset as usize, self.idx_buf.len()])? as u32;
        let properties_offset =
            format::checked_u32_sum(&[hash_index_offset as usize, hash_index_len])? as u32;
        let size = format::checked_u32_sum(&[
            properties_offset as usize,
            props.len(),
            TXN_FILE_CHUNK_FOOTER_SIZE,
        ])?;
        data_buf.reserve(size);
        self.build_blocks(data_buf);
        data_buf.extend_from_slice(&self.idx_buf);
        data_buf.extend_from_slice(&bucket_buf);
        data_buf.extend_from_slice(&entry_buf);
        data_buf.put_u32_le(hash_index_checksum);
        data_buf.extend_from_slice(&props);
        let footer = TxnChunkFooter {
            index_offset,
            hash_index_offset,
            properties_offset,
            reserved: 0,
            checksum_type: self.checksum_type.value(),
            format_version: self.file_format_version,
            magic: TXN_FILE_MAGIC,
        };
        footer.marshal(data_buf);
        Ok(())
    }
}

#[derive(Default)]
struct TxnChunkBlockBuffer {
    tmp_keys: EntrySlice,
    tmp_ops: Vec<u8>,
    tmp_pessimistic_actions: Vec<u8>,
    tmp_vals: EntrySlice,
    kv_size: usize,
    common_prefix_len: usize,
}

impl TxnChunkBlockBuffer {
    fn length(&self) -> usize {
        self.tmp_keys.length()
    }

    fn update_common_prefix_len(&mut self) {
        let first_key = self.tmp_keys.get_entry(0);
        let last_key = self.tmp_keys.get_last();
        self.common_prefix_len = key_diff_idx(first_key, last_key);
    }

    fn block_size(&self) -> usize {
        self.kv_size - self.length() * self.common_prefix_len
    }

    fn reset(&mut self) {
        self.tmp_keys.reset();
        self.tmp_ops.truncate(0);
        self.tmp_pessimistic_actions.truncate(0);
        self.tmp_vals.reset();
        self.kv_size = 0;
        self.common_prefix_len = 0;
    }
}

pub const TXN_FILE_CHUNK_FOOTER_SIZE: usize = std::mem::size_of::<TxnChunkFooter>();

#[repr(C)]
#[derive(Default, Clone, Copy, Debug)]
struct TxnChunkFooter {
    index_offset: u32,
    hash_index_offset: u32,
    properties_offset: u32,
    reserved: u8,
    checksum_type: u8,
    format_version: u16,
    magic: u32,
}

impl TxnChunkFooter {
    pub fn marshal(&self, buf: &mut Vec<u8>) {
        buf.put_u32_le(self.index_offset);
        buf.put_u32_le(self.hash_index_offset);
        buf.put_u32_le(self.properties_offset);
        buf.put_u8(self.reserved);
        buf.put_u8(self.checksum_type);
        buf.put_u16_le(self.format_version);
        buf.put_u32_le(self.magic);
    }

    pub fn unmarshal(&mut self, mut data: &[u8]) {
        self.index_offset = data.get_u32_le();
        self.hash_index_offset = data.get_u32_le();
        self.properties_offset = data.get_u32_le();
        self.reserved = data.get_u8();
        self.checksum_type = data.get_u8();
        self.format_version = data.get_u16_le();
        self.magic = data.get_u32_le();
    }
}

pub(crate) struct TxnChunkHashIndex {
    data: Bytes,
    num_buckets: usize,
    entries_base_off: usize,
}

impl TxnChunkHashIndex {
    fn new(data: Bytes, num_blocks: usize) -> Result<Self> {
        let mut input = data.chunk();
        let num_buckets = input.try_get_u32_le().map_err(|_| Error::InvalidFileSize)? as usize;
        if !num_buckets.is_power_of_two() || num_buckets >= input.len() / U32_SIZE {
            return Err(Error::InvalidFileSize);
        }
        let entries_base_off = (num_buckets + 2) * U32_SIZE;
        let entries_len = data.len() - entries_base_off;
        let mut previous = input.get_u32_le() as usize;
        if previous != 0 {
            return Err(Error::InvalidFileSize);
        }
        for _ in 0..num_buckets {
            let end = input.get_u32_le() as usize;
            if end < previous || end > entries_len || !end.is_multiple_of(12) {
                return Err(Error::InvalidFileSize);
            }
            previous = end;
        }
        if previous != entries_len {
            return Err(Error::InvalidFileSize);
        }
        for entry in input.chunks_exact(12) {
            if (&entry[8..]).get_u16_le() as usize >= num_blocks {
                return Err(Error::InvalidFileSize);
            }
        }
        Ok(Self {
            data,
            num_buckets,
            entries_base_off,
        })
    }

    pub(crate) fn get_entry(&self, key_hash: u64) -> Option<KeyAddr> {
        let bucket_idx = (key_hash & (self.num_buckets as u64 - 1)) as usize;
        let bucket_entry_start_off =
            self.entries_base_off + (&self.data[4 + bucket_idx * 4..]).get_u32_le() as usize;
        let bucket_entry_end_off =
            self.entries_base_off + (&self.data[8 + bucket_idx * 4..]).get_u32_le() as usize;
        let mut entry_buf = &self.data[bucket_entry_start_off..bucket_entry_end_off];
        while !entry_buf.is_empty() {
            let entry_key_hash = entry_buf.get_u64_le();
            let block_idx = entry_buf.get_u16_le();
            let key_idx = entry_buf.get_u16_le();
            if entry_key_hash == key_hash {
                return Some(KeyAddr { block_idx, key_idx });
            }
        }
        None
    }

    pub(crate) fn any_exists(&self, key_hashes: &[u64]) -> bool {
        for &key_hash in key_hashes {
            if self.get_entry(key_hash).is_some() {
                return true;
            }
        }
        false
    }
}

#[derive(Default)]
pub struct HashIndexBuilder {
    key_hashes: Vec<(u64, KeyAddr)>,
}

#[derive(Clone, Copy, Debug)]
pub struct KeyAddr {
    pub block_idx: u16,
    pub key_idx: u16,
}

impl KeyAddr {
    pub fn new(block_idx: u16, key_idx: u16) -> Self {
        Self { block_idx, key_idx }
    }
}

impl HashIndexBuilder {
    pub(crate) fn add_key_hash(&mut self, key_hash: u64, key_addr: KeyAddr) {
        self.key_hashes.push((key_hash, key_addr))
    }

    pub(crate) fn build(&mut self) -> Result<(Vec<u8>, Vec<u8>)> {
        // Each entry stores an 8-byte hash and two 2-byte indexes.
        let entry_capacity = format::checked_u32_product(self.key_hashes.len(), 12)?;
        // Target 2–4 entries per bucket with a power-of-two count, at least 2.
        let num_buckets = (self
            .key_hashes
            .len()
            .checked_next_power_of_two()
            .ok_or(Error::FormatLimitExceeded)?
            / 4)
        .max(2);
        // Bucket count (4 bytes), initial zero offset (4 bytes), then one
        // 4-byte end offset per bucket.
        let bucket_capacity =
            format::checked_u32_sum(&[8, format::checked_u32_product(num_buckets, 4)?])?;
        let bucket_mask = (num_buckets - 1) as u64;
        self.key_hashes.sort_by(|&(hash_a, _), &(hash_b, _)| {
            (hash_a & bucket_mask).cmp(&(hash_b & bucket_mask))
        });
        let mut bucket_buf = Vec::with_capacity(bucket_capacity);
        bucket_buf.put_u32_le(num_buckets as u32);
        bucket_buf.put_u32_le(0u32);
        let mut entry_buf = Vec::with_capacity(entry_capacity);
        let mut current_bucket = 0;
        for &(key_hash, key_addr) in &self.key_hashes {
            let bucket_num = (key_hash & bucket_mask) as usize;
            while bucket_num > current_bucket {
                bucket_buf.put_u32_le(entry_buf.len() as u32);
                current_bucket += 1;
            }
            entry_buf.put_u64_le(key_hash);
            entry_buf.put_u16_le(key_addr.block_idx);
            entry_buf.put_u16_le(key_addr.key_idx);
        }
        while current_bucket < num_buckets {
            bucket_buf.put_u32_le(entry_buf.len() as u32);
            current_bucket += 1;
        }
        Ok((bucket_buf, entry_buf))
    }
}

/// Block Bitmap
///
/// The index of vector is the block_pos of blocks in TxnChunk.
///
/// The bits are represented by u8 and not compressed, as the number of blocks
/// in a chunk is small.
#[derive(Debug, PartialEq, Clone, Default)]
pub struct BlockBitmap {
    data: Vec<u8>,
}

impl fmt::Display for BlockBitmap {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s: String = self
            .data
            .iter()
            .map(|&x| if x == 0 { '0' } else { '1' })
            .collect();
        write!(f, "{}", s)
    }
}

impl BlockBitmap {
    pub fn push(&mut self, value: bool) {
        self.data.push(value as u8);
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }

    pub fn len(&self) -> usize {
        self.data.len()
    }

    /// Return when the idx-th bit is set.
    ///
    /// NOTE: When empty, ALWAYS return true to be backward compatible to
    /// old txn chunks without the bitmap property.
    ///
    /// ```
    /// use kvengine::table::BlockBitmap;
    ///
    /// let mut bm = BlockBitmap::default();
    /// assert!(bm.get(256));
    ///
    /// (0..20).for_each(|_| bm.push(false));
    /// (20..40).for_each(|_| bm.push(true));
    ///
    /// assert!(!bm.get(0) && !bm.get(19));
    /// assert!(bm.get(20) && bm.get(39));
    /// ```
    #[inline]
    pub fn get(&self, idx: usize) -> bool {
        if self.is_empty() {
            return true;
        }
        self.data[idx] != 0
    }

    pub fn marshall(&self) -> Vec<u8> {
        self.data.clone()
    }

    pub fn unmarshall(data: Vec<u8>) -> Self {
        Self { data }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn test_txn_chunk_rejects_invalid_indexes() {
        use super::*;
        let short_index = Bytes::copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(matches!(
            TxnChunkIndex::new(short_index.clone(), 0),
            Err(Error::InvalidFileSize)
        ));
        assert!(matches!(
            TxnChunkHashIndex::new(short_index, 1),
            Err(Error::InvalidFileSize)
        ));

        let mut hash_index = Vec::new();
        for field in [1_u32, 0, 12] {
            hash_index.put_u32_le(field);
        }
        hash_index.put_u64_le(0);
        hash_index.put_u16_le(1); // Only block zero exists.
        hash_index.put_u16_le(0);
        assert!(matches!(
            TxnChunkHashIndex::new(hash_index.into(), 1),
            Err(Error::InvalidFileSize)
        ));
    }

    #[test]
    fn test_txn_chunk_decodes_flags_only_when_interpreted() {
        use super::*;
        for (version, invalid_op) in [
            (TXN_FILE_FORMAT_V1, true),
            (TXN_FILE_FORMAT_V2, true),
            (TXN_FILE_FORMAT_V2, false),
        ] {
            let mut builder = TxnChunkBuilder::new(1, 4096, None, version);
            let first = InnerKey::from_inner_buf(b"a");
            let second = InnerKey::from_inner_buf(b"b");
            for key in [first, second] {
                builder
                    .add_entry(key, OP_INSERT, PessimisticAction::SkipCheck, b"x")
                    .unwrap();
            }
            let mut data = Vec::new();
            builder.finish(&mut data).unwrap();
            let mut footer = TxnChunkFooter::default();
            footer.unmarshal(&data[data.len() - TXN_FILE_CHUNK_FOOTER_SIZE..]);
            // One block with two entries. Change only the second record, then reseal the
            // checksum.
            let second_off = 6 + 3 * U32_SIZE + (&data[10..]).get_u32_le() as usize;
            let op_off = second_off + 2 + (&data[second_off..]).get_u16_le() as usize;
            data[op_off + usize::from(!invalid_op)] = 255;
            let checksum_off = footer.index_offset as usize - U32_SIZE;
            let checksum = ChecksumType::try_from(footer.checksum_type)
                .unwrap()
                .checksum(&data[..checksum_off]);
            data[checksum_off..checksum_off + U32_SIZE].copy_from_slice(&checksum.to_le_bytes());
            let chunk = TxnChunk::new(
                Arc::new(InMemFile::new(1, data.into())),
                BlockCache::None,
                EncryptionState::Disabled,
            )
            .unwrap();
            let mut it = TxnChunkIterator::new(chunk.clone(), false);
            it.rewind().unwrap();
            assert_eq!(it.key(), first);
            assert_eq!(chunk.get_value(first).unwrap().unwrap().key(), first);
            it.next().unwrap();
            assert!(it.valid());
            assert_eq!(it.key(), second);
            assert_eq!(it.get_value(), b"x");
            let matched = chunk.get_value(second).unwrap().unwrap();
            let locked = TxnFile::new(
                TxnFileId::new(1, 1, 1),
                vec![chunk.clone()],
                TxnCtx::new(
                    Bytes::new(),
                    Bytes::from_static(b"p"),
                    1,
                    first,
                    InnerKey::from_inner_buf(b"c"),
                ),
            )
            .unwrap();
            assert!(
                locked
                    .has_data_in_bound(DataBound::new(second, second, true))
                    .unwrap()
            );
            let mut checker = DummyConstraintChecker::default();
            let result = locked.iter_check_entries(chunk.data_bound(), &mut checker);
            if invalid_op {
                assert!(matches!(result, Err(Error::Other(_))));
                assert_eq!(checker.entries, vec![first.to_vec()]);
            } else {
                result.unwrap();
                assert_eq!(checker.entries, vec![first.to_vec(), second.to_vec()]);
            }
            let mut reversed = TxnChunkIterator::new(chunk, true);
            reversed.rewind().unwrap();
            for cursor in [&it, &matched, &reversed] {
                assert_eq!(cursor.key(), second);
                if invalid_op {
                    assert!(matches!(cursor.get_op(), Err(Error::Other(_))));
                    assert!(matches!(
                        cursor.pessimistic_action(),
                        Ok(PessimisticAction::SkipCheck)
                    ));
                } else {
                    assert_eq!(cursor.get_op().unwrap(), OP_INSERT);
                    assert!(matches!(cursor.pessimistic_action(), Err(Error::Other(_))));
                }
            }
        }
    }

    #[test]
    fn test_txn_finish_uses_encoded_section_lengths() {
        use super::*;

        for version in [TXN_FILE_FORMAT_V1, TXN_FILE_FORMAT_V2] {
            let encode = |kv_size| {
                let mut builder = TxnChunkBuilder::new(1, usize::MAX, None, version);
                let key = vec![b'k'; u16::MAX as usize];
                builder
                    .add_entry(
                        InnerKey::from_inner_buf(&key),
                        OP_PUT,
                        PessimisticAction::SkipCheck,
                        b"v",
                    )
                    .unwrap();
                if let Some(kv_size) = kv_size {
                    // Simulate large uncompressed accounting without a multi-GiB allocation.
                    builder.block.kv_size = kv_size;
                }
                let mut output = vec![];
                builder.finish(&mut output).unwrap();
                let mut footer = TxnChunkFooter::default();
                footer.unmarshal(&output[output.len() - TXN_FILE_CHUNK_FOOTER_SIZE..]);
                assert_eq!(footer.index_offset as usize, builder.data_buf.len());
                assert_eq!(
                    footer.hash_index_offset as usize,
                    builder.data_buf.len() + builder.idx_buf.len()
                );
                let (buckets, entries) = builder.hash_idx_builder.build().unwrap();
                assert_eq!(
                    footer.properties_offset as usize,
                    footer.hash_index_offset as usize + buckets.len() + entries.len() + 4
                );
                let mut properties = vec![];
                builder.build_properties(&mut properties);
                assert_eq!(
                    output.len(),
                    footer.properties_offset as usize
                        + properties.len()
                        + TXN_FILE_CHUNK_FOOTER_SIZE
                );
                output
            };
            assert_eq!(encode(Some(u32::MAX as usize)), encode(None));
        }
    }

    #[test]
    fn test_txn_entry_length_and_size_overflow_rejected() {
        use super::*;

        for version in [TXN_FILE_FORMAT_V1, TXN_FILE_FORMAT_V2] {
            let mut builder = TxnChunkBuilder::new(1, usize::MAX, None, version);
            let key = vec![b'k'; u16::MAX as usize];
            builder
                .add_entry(
                    InnerKey::from_inner_buf(&key),
                    OP_PUT,
                    PessimisticAction::SkipCheck,
                    b"v",
                )
                .unwrap();
            let oversized_key = vec![b'k'; u16::MAX as usize + 1];
            assert!(matches!(
                builder.add_entry(
                    InnerKey::from_inner_buf(&oversized_key),
                    OP_PUT,
                    PessimisticAction::SkipCheck,
                    b"v",
                ),
                Err(Error::FormatLimitExceeded)
            ));
            assert_eq!(builder.block.tmp_keys.length(), 1);
            assert_eq!(builder.block.tmp_keys.get_entry(0), key);
            assert_eq!(builder.block.tmp_vals.get_entry(0), b"v");
            assert_eq!(builder.block.tmp_ops, [OP_PUT]);
            assert_eq!(builder.hash_idx_builder.key_hashes.len(), 1);
            assert!(builder.data_buf.is_empty());
            assert!(builder.block_offsets.is_empty());

            // Force arithmetic overflow without allocating a multi-GiB entry.
            builder.block.kv_size = usize::MAX;
            assert!(matches!(
                builder.add_entry(
                    InnerKey::from_inner_buf(&key),
                    OP_PUT,
                    PessimisticAction::SkipCheck,
                    b"v",
                ),
                Err(Error::FormatLimitExceeded)
            ));
            assert_eq!(builder.block.kv_size, usize::MAX);
        }
    }

    #[test]
    fn test_txn_entry_size_includes_op_and_optional_action() {
        use super::*;

        for (version, op_and_action_size) in [(TXN_FILE_FORMAT_V1, 1), (TXN_FILE_FORMAT_V2, 2)] {
            let mut builder = TxnChunkBuilder::new(1, usize::MAX, None, version);
            let key = b"key";
            let value = b"value";
            for entries in 1..=2 {
                builder
                    .add_entry(
                        InnerKey::from_inner_buf(key),
                        OP_PUT,
                        PessimisticAction::SkipCheck,
                        value,
                    )
                    .unwrap();
                assert_eq!(
                    builder.block.kv_size,
                    entries * (key.len() + value.len() + op_and_action_size)
                );
                assert_eq!(
                    builder.block.block_size(),
                    entries * (value.len() + op_and_action_size)
                );
            }
        }
    }

    #[test]
    fn test_txn_entry_address_overflow_preserves_accepted_entries() {
        use super::*;

        for block_size in [1, usize::MAX] {
            let mut builder = TxnChunkBuilder::new(1, block_size, None, TXN_FILE_FORMAT_V2);
            let key = InnerKey::from_inner_buf(b"k");
            // Exercise both the largest block address and the largest key address.
            for _ in 0..=u16::MAX {
                builder
                    .add_entry(key, OP_PUT, PessimisticAction::SkipCheck, b"")
                    .unwrap();
            }
            let blocks = builder.block_offsets.len();
            let keys = builder.block.length();
            let data_len = builder.data_buf.len();
            assert!(matches!(
                builder.add_entry(key, OP_PUT, PessimisticAction::SkipCheck, b""),
                Err(Error::FormatLimitExceeded)
            ));
            assert_eq!(builder.block_offsets.len(), blocks);
            assert_eq!(builder.block.length(), keys);
            assert_eq!(builder.data_buf.len(), data_len);
            assert_eq!(builder.hash_idx_builder.key_hashes.len(), 65536);
            builder.finish(&mut vec![]).unwrap();
        }
    }

    #[test]
    fn test_txn_finish_format_error_preserves_output() {
        use super::*;

        let mut builder = TxnChunkBuilder::new(1, usize::MAX, None, TXN_FILE_FORMAT_V2);
        builder
            .add_entry(
                InnerKey::from_inner_buf(b"k"),
                OP_PUT,
                PessimisticAction::DoCheck,
                b"v",
            )
            .unwrap();
        // Exercise a checked serialization counter without billions of entries.
        builder.pessimistic_lock_count = u32::MAX;
        let mut output = vec![42];
        assert!(matches!(
            builder.finish(&mut output),
            Err(Error::FormatLimitExceeded)
        ));
        assert_eq!(output, [42]);
    }

    use std::{collections::HashSet, iter::Iterator as StdIterator, sync::Arc};

    use bstr::ByteSlice;
    use cloud_encryption::{EncryptionKey, EncryptionState, ToEncryptionState};
    use kvenginepb::TxnFileRef;
    use proptest::prelude::*;
    use rand::prelude::*;
    use rstest::rstest;
    use tikv_util::codec::number::U16_SIZE;
    use txn_types::LockType;

    use crate::{
        GLOBAL_SHARD_END_KEY, UserMeta,
        table::{
            BlockBitmap, DataBound, EntryChecker, InnerKey, Iterator, OP_DELETE, OP_LOCK,
            OwnedInnerKey, PessimisticAction, SkipOpTxnFileIterator, TXN_FILE_FORMAT_V2, TxnCtx,
            TxnFile, TxnFileId, TxnFileIterator,
            file::InMemFile,
            sstable::{BlockCache, test_util::get_test_value},
            txn_file::{
                OP_CHECK_NOT_EXIST, OP_INSERT, OP_PUT, TxnChunk, TxnChunkBuilder, TxnChunkIterator,
            },
        },
        tests::generate_encryption_key,
        util::test_util::KeyBuilder,
    };

    const KEYSPACE_ID: u32 = 42;
    const BLOCK_SIZE_DEF: usize = 64;

    fn new_key_builder() -> KeyBuilder {
        KeyBuilder::new(KEYSPACE_ID, "t_batch")
    }

    fn new_key_builder_prefix(prefix: &str) -> KeyBuilder {
        KeyBuilder::new(KEYSPACE_ID, &format!("t_{prefix}"))
    }

    fn encryption_state_from_test_key(enc_key: Option<&EncryptionKey>) -> EncryptionState {
        enc_key.to_encryption_state()
    }

    #[rstest]
    #[case::basic(None)]
    #[case::enc(Some(generate_encryption_key()))]
    fn test_txn_chunk(#[case] enc_key: Option<EncryptionKey>) {
        let kb = new_key_builder();
        let get_inner_key = |prefix: &str, i: usize| -> OwnedInnerKey {
            let kb = new_key_builder_prefix(prefix);
            kb.i_to_inner_key(i)
        };
        let get_op = |i| {
            if i < 50 {
                OP_INSERT
            } else if i < 60 {
                OP_CHECK_NOT_EXIST
            } else {
                OP_PUT
            }
        };

        let target_block_size = *[32, 64, 128, 256].choose(&mut thread_rng()).unwrap();
        let chunk = build_txn_chunk_ext(0, 100, 1, get_op, enc_key.as_ref(), target_block_size);
        assert_eq!(chunk.id(), 1);
        assert_eq!(chunk.get_inserts(), 25);
        assert_eq!(chunk.get_check_non_exists(), 5);
        assert!(chunk.size() > 0);
        for pos in 0..chunk.index.num_blocks - 1 {
            let block_size = get_block_size(&chunk, pos);
            assert!(block_size >= target_block_size as usize);
            assert!(block_size < 2 * target_block_size as usize);
        }

        let mut hashes = vec![1];
        let hash_idx = chunk.load_hash_index().unwrap();
        assert!(!hash_idx.any_exists(&hashes));
        hashes.push(farmhash::fingerprint64(&kb.i_to_key(0)));
        assert!(hash_idx.any_exists(&hashes));

        assert_eq!(chunk.index.smallest(), kb.i_to_inner_key(0).as_ref());
        assert_eq!(chunk.index.biggest(), kb.i_to_inner_key(98).as_ref());

        // Test get.
        for i in 0..100 {
            let key = kb.i_to_inner_key(i);
            let iter_opt = chunk.get_value(key.as_ref()).unwrap();
            if i % 2 == 0 {
                let iter = iter_opt.unwrap();
                let test_val = get_test_value(i);
                assert_eq!(iter.get_value(), test_val.as_bytes());
                if i < 50 {
                    assert_eq!(iter.block_iter.op, OP_INSERT, "{}", i);
                } else if i < 60 {
                    assert_eq!(iter.block_iter.op, OP_CHECK_NOT_EXIST, "{}", i);
                } else {
                    assert_eq!(iter.block_iter.op, OP_PUT, "{}", i);
                }
            } else {
                assert!(iter_opt.is_none());
            }
        }

        // Test iterator: reverse=false.
        let mut iter = TxnChunkIterator::new(chunk.clone(), false);
        iter.rewind().unwrap();
        let mut i = 0;
        while iter.valid() {
            let key = iter.key();
            let val = iter.get_value();
            assert_eq!(kb.i_to_inner_key(i).as_ref(), key);
            assert_eq!(get_test_value(i).as_bytes(), val);
            iter.next().unwrap();
            i += 2;
        }
        assert_eq!(i, 100);
        for i in 0..99 {
            let key = kb.i_to_inner_key(i);
            iter.seek(key.as_ref()).unwrap();
            let expect_key = kb.i_to_inner_key(i + i % 2);
            assert!(iter.valid(), "{}", i);
            assert_eq!(expect_key.as_ref(), iter.key(), "{}", i);
        }
        iter.seek(get_inner_key("a", 0).as_ref()).unwrap();
        assert!(iter.valid());
        assert_eq!(kb.i_to_inner_key(0).as_ref(), iter.key());
        assert_eq!(get_test_value(0).as_bytes(), iter.get_value());

        iter.seek(get_inner_key("c", 0).as_ref()).unwrap();
        assert!(!iter.valid());

        // Test iterator: reverse=true.
        iter = TxnChunkIterator::new(chunk, true);
        iter.rewind().unwrap();
        i = 98;
        while iter.valid() {
            let key = iter.key();
            let val = iter.get_value();
            assert_eq!(kb.i_to_inner_key(i).as_ref(), key);
            assert_eq!(get_test_value(i).as_bytes(), val);
            iter.next().unwrap();
            i = i.saturating_sub(2);
        }
        assert_eq!(i, 0);
        for i in 0..100 {
            let key = kb.i_to_inner_key(i);
            iter.seek(key.as_ref()).unwrap();
            let expect_key = kb.i_to_inner_key(i - i % 2);
            assert!(iter.valid());
            assert_eq!(expect_key.as_ref(), iter.key());
        }
        iter.seek(get_inner_key("a", 0).as_ref()).unwrap();
        assert!(!iter.valid());

        iter.seek(get_inner_key("c", 0).as_ref()).unwrap();
        assert!(iter.valid());
        assert_eq!(kb.i_to_inner_key(98).as_ref(), iter.key());
        assert_eq!(get_test_value(98).as_bytes(), iter.get_value());
    }

    #[test]
    fn test_txn_chunk_merge_chunks() {
        let chunks = (0..5)
            .map(|i| build_txn_chunk(i * 10, (i + 1) * 10, i as u64))
            .collect::<Vec<_>>();

        let id = TxnFileId::new(10, 1, 3);
        let lower_bound = InnerKey::from_inner_buf(b"");
        let upper_bound = InnerKey::from_inner_buf(GLOBAL_SHARD_END_KEY);
        let txn_ctx = TxnCtx::new(
            UserMeta::new(3, 5).to_array().to_vec().into(),
            Default::default(),
            3,
            lower_bound,
            upper_bound,
        );

        let tf = TxnFile::new(id, chunks[1..=2].to_vec(), txn_ctx.clone()).unwrap();

        let cases: &[(&[usize], &[u64])] = &[
            (&[0], &[0, 1, 2]),
            (&[0, 1], &[0, 1, 2]),
            (&[0, 1, 2], &[0, 1, 2]),
            (&[0, 1, 3], &[0, 1, 2, 3]),
            (&[1, 3], &[1, 2, 3]),
            (&[2, 3], &[1, 2, 3]),
            (&[4], &[1, 2, 4]),
            (&[0, 1, 2, 3, 4], &[0, 1, 2, 3, 4]),
        ];
        for (other, expected) in cases {
            let tf_other = TxnFile::new(
                id,
                other.iter().map(|&i| chunks[i].clone()).collect(),
                txn_ctx.clone(),
            )
            .unwrap();
            let merge_chunks = TxnFile::merge_chunks(&tf, &tf_other);
            assert_eq!(
                expected,
                &merge_chunks.iter().map(|c| c.id()).collect::<Vec<_>>()
            );
        }
    }

    #[test]
    fn test_txn_chunk_in_range() {
        let kb = new_key_builder();
        let chunk = build_txn_chunk(10, 100, 1);

        let cases: Vec<(
            usize, // range start
            usize, // range end
            bool,  // expected in range
        )> = vec![
            (0, 1, false),
            (0, 10, false),
            (0, 50, true),
            (0, 100, true),
            (0, 200, true),
            (10, 50, true),
            (10, 100, true),
            (10, 200, true),
            (50, 100, true),
            (50, 200, true),
            (100, 200, false),
        ];
        for (start, end, expected) in cases {
            let start_key = kb.i_to_inner_key(start);
            let end_key = kb.i_to_inner_key(end);
            assert_eq!(
                chunk.in_range((start_key.as_ref(), end_key.as_ref())),
                expected
            );
        }
    }

    fn build_txn_chunk(start: usize, end: usize, id: u64) -> TxnChunk {
        build_txn_chunk_ext(start, end, id, |_| OP_PUT, None, BLOCK_SIZE_DEF)
    }

    fn new_clone_with_ref_test_txn_file() -> TxnFile {
        let id = TxnFileId::new(10, 1, 3);
        let txn_ctx = TxnCtx::new(
            UserMeta::new(3, 5).to_array().to_vec().into(),
            Default::default(),
            3,
            InnerKey::from_inner_buf(b""),
            InnerKey::from_inner_buf(GLOBAL_SHARD_END_KEY),
        );
        TxnFile::new(
            id,
            vec![
                build_txn_chunk(0, 100, 1),
                build_txn_chunk(100, 200, 2),
                build_txn_chunk(200, 300, 3),
            ],
            txn_ctx,
        )
        .unwrap()
    }

    fn new_clone_with_ref_test_ref(
        start_ts: u64,
        shard_ver: u64,
        chunk_ids: Vec<u64>,
    ) -> TxnFileRef {
        let mut txn_file_ref = TxnFileRef::new();
        txn_file_ref.set_start_ts(start_ts);
        txn_file_ref.set_shard_ver(shard_ver);
        txn_file_ref.set_chunk_ids(chunk_ids);
        txn_file_ref.set_user_meta(UserMeta::new(start_ts, 8).to_array().to_vec());
        txn_file_ref.set_inner_lower_bound(vec![]);
        txn_file_ref.set_inner_upper_bound(GLOBAL_SHARD_END_KEY.to_vec());
        txn_file_ref
    }

    fn build_txn_chunk_ext<F>(
        start: usize,
        end: usize,
        id: u64,
        op_fn: F,
        enc_key: Option<&EncryptionKey>,
        target_block_size: usize,
    ) -> TxnChunk
    where
        F: Fn(usize) -> u8,
    {
        let mut chunk_builder =
            TxnChunkBuilder::new(id, target_block_size, enc_key.cloned(), TXN_FILE_FORMAT_V2);
        let kb = new_key_builder();
        for i in (start..end).step_by(2) {
            let key = kb.i_to_key(i);
            let val = get_test_value(i);
            let op = op_fn(i);
            chunk_builder
                .add_entry(
                    InnerKey::from_outer_key(&key),
                    op,
                    PessimisticAction::SkipCheck,
                    val.as_bytes(),
                )
                .unwrap();
        }
        let mut chunk_data = vec![];
        chunk_builder.finish(&mut chunk_data).unwrap();
        let chunk_file = Arc::new(InMemFile::new(id, chunk_data.into()));
        TxnChunk::new(
            chunk_file,
            BlockCache::None,
            encryption_state_from_test_key(enc_key),
        )
        .unwrap()
    }

    #[rstest]
    #[case::base(None)]
    #[case::enc(Some(generate_encryption_key()))]
    fn test_txn_file(#[case] enc_key: Option<EncryptionKey>) {
        let enc_key = enc_key.as_ref();
        let kb = new_key_builder();
        let op_fn = |i: usize| {
            if i < 100 {
                OP_LOCK
            } else if i < 150 {
                OP_DELETE
            } else if i < 200 {
                OP_CHECK_NOT_EXIST
            } else if i < 250 {
                OP_INSERT
            } else {
                OP_PUT
            }
        };
        let chunk_1 = build_txn_chunk_ext(50, 100, 1, op_fn, enc_key, BLOCK_SIZE_DEF);
        let chunk_2 = build_txn_chunk_ext(100, 150, 2, op_fn, enc_key, BLOCK_SIZE_DEF);
        let chunk_3 = build_txn_chunk_ext(150, 200, 3, op_fn, enc_key, BLOCK_SIZE_DEF);
        let chunk_4 = build_txn_chunk_ext(200, 250, 4, op_fn, enc_key, BLOCK_SIZE_DEF);
        let chunk_5 = build_txn_chunk_ext(250, 300, 5, op_fn, enc_key, BLOCK_SIZE_DEF);
        let id = TxnFileId::new(10, 1, 3);
        let lower_bound = InnerKey::from_inner_buf(b"");
        let upper_bound = InnerKey::from_inner_buf(GLOBAL_SHARD_END_KEY);
        let txn_ctx = TxnCtx::new(
            UserMeta::new(3, 5).to_array().to_vec().into(),
            Default::default(),
            3,
            lower_bound,
            upper_bound,
        );
        // test get
        let txn_file = TxnFile::new(
            id,
            vec![chunk_1, chunk_2, chunk_3, chunk_4, chunk_5],
            txn_ctx,
        )
        .unwrap();
        assert_eq!(txn_file.get_inserts(), 25);
        assert_eq!(txn_file.get_check_not_exists(), 25);
        assert!(txn_file.size > 0);

        let mut outer_owner = vec![];
        for i in 50..300 {
            let key = kb.i_to_inner_key(i);
            let (op, got_val) = txn_file.get_value(key.as_ref(), &mut outer_owner).unwrap();
            if i % 2 == 0 {
                assert!(got_val.is_valid());
                let val = get_test_value(i);
                assert_eq!(got_val.get_value(), val.as_bytes());
                assert_eq!(op_fn(i), op);
            } else {
                assert!(!got_val.is_valid());
            }
        }
        // test iterate forward
        let mut iter = TxnFileIterator::new(txn_file.clone(), false);
        iter.rewind().unwrap();
        let mut i = 50;
        while iter.valid() {
            let key = kb.i_to_inner_key(i);
            let val = get_test_value(i);
            assert_eq!(iter.key(), key.as_ref());
            assert_eq!(iter.get_op().unwrap(), op_fn(i));
            let iter_val = iter.value();
            assert_eq!(iter_val.get_value(), val.as_bytes());
            iter.next().unwrap();
            i += 2;
        }
        assert_eq!(i, 300);
        for i in 50..300 {
            let seek_key = kb.i_to_inner_key(i);
            iter.seek(seek_key.as_ref()).unwrap();
            let expect_key = kb.i_to_inner_key(i + i % 2);
            let expect_val = get_test_value(i + i % 2);
            if i == 299 {
                assert!(!iter.valid());
            } else {
                assert!(iter.valid());
                assert_eq!(iter.key(), expect_key.as_ref());
                assert_eq!(iter.value().get_value(), expect_val.as_bytes());
                let next_i = i + i % 2 + 2;
                if next_i < 300 {
                    // next after seek.
                    let next_key = kb.i_to_inner_key(next_i);
                    iter.next().unwrap();
                    assert!(iter.valid());
                    assert_eq!(iter.key(), next_key.as_ref());
                }
            }
        }
        // test reverse iterate.
        iter = TxnFileIterator::new(txn_file.clone(), true);
        iter.rewind().unwrap();
        let mut i = 300;
        while iter.valid() {
            i -= 2;
            let key = kb.i_to_inner_key(i);
            let val = get_test_value(i);
            assert_eq!(iter.key(), key.as_ref());
            assert_eq!(iter.get_op().unwrap(), op_fn(i));
            let iter_val = iter.value();
            assert_eq!(iter_val.get_value(), val.as_bytes());
            iter.next().unwrap();
        }
        assert_eq!(i, 50);
        for i in 49..300 {
            let seek_key = kb.i_to_inner_key(i);
            iter.seek(seek_key.as_ref()).unwrap();
            let expect_key = kb.i_to_inner_key(i - i % 2);
            let expect_val = get_test_value(i - i % 2);
            if i == 49 {
                assert!(!iter.valid());
            } else {
                assert!(iter.valid(), "{}", i);
                assert_eq!(iter.key(), expect_key.as_ref());
                assert_eq!(iter.value().get_value(), expect_val.as_bytes());
                let next_i = i - i % 2 - 2;
                if next_i >= 50 {
                    // next after seek.
                    let next_key = kb.i_to_inner_key(next_i);
                    iter.next().unwrap();
                    assert!(iter.valid());
                    assert_eq!(iter.key(), next_key.as_ref(), "{}", i);
                }
            }
        }
        // test SkipOpTxnFileIterator.
        iter = TxnFileIterator::new(txn_file.clone(), false);
        let mut skip_op_iter = SkipOpTxnFileIterator::new(iter, false, true);
        skip_op_iter.rewind().unwrap();
        let mut cnt = 0;
        while skip_op_iter.valid() {
            skip_op_iter.next().unwrap();
            cnt += 1;
        }
        assert_eq!(cnt, 100);
        let check_not_exist_start_key = kb.i_to_inner_key(150);
        skip_op_iter
            .seek(check_not_exist_start_key.as_ref())
            .unwrap();
        let expect_key = kb.i_to_inner_key(200);
        assert!(skip_op_iter.valid());
        assert_eq!(skip_op_iter.key(), expect_key.as_ref());

        iter = TxnFileIterator::new(txn_file.clone(), false);
        let mut skip_op_iter = SkipOpTxnFileIterator::new(iter, true, true);
        skip_op_iter.rewind().unwrap();
        cnt = 0;
        while skip_op_iter.valid() {
            skip_op_iter.next().unwrap();
            cnt += 1;
        }
        assert_eq!(cnt, 75);

        // test lock cf txn file.
        let mut lock_prefix = txn_types::Lock::new(
            LockType::Put,
            vec![1],
            3.into(),
            12,
            None,
            0.into(),
            100,
            1.into(),
        );
        lock_prefix.is_txn_file = true;
        lock_prefix.to_bytes();
        let txn_ctx = TxnCtx::new(
            vec![].into(),
            lock_prefix.to_bytes().into(),
            1,
            lower_bound,
            upper_bound,
        );
        let txn_file = TxnFile::new(id, txn_file.chunks.clone(), txn_ctx).unwrap();
        let check_lock = |lock: &txn_types::Lock, i: usize| {
            assert_eq!(lock.primary, vec![1]);
            assert_eq!(lock.ttl, 12);
            assert_eq!(lock.ts.into_inner(), 3);
            assert_eq!(lock.for_update_ts.into_inner(), 0);
            assert_eq!(lock.min_commit_ts.into_inner(), 1);
            assert_eq!(lock.txn_size, 100);
            assert!(lock.is_txn_file);
            let expect_val = get_test_value(i);
            let short_val = lock.short_value.as_ref().unwrap();
            assert_eq!(short_val.as_bytes(), expect_val.as_bytes());
            let op = op_fn(i);
            match op {
                OP_PUT | OP_INSERT => {
                    assert_eq!(lock.lock_type, LockType::Put);
                }
                OP_LOCK => {
                    assert_eq!(lock.lock_type, LockType::Lock);
                }
                OP_DELETE => {
                    assert_eq!(lock.lock_type, LockType::Delete)
                }
                _ => {}
            }
        };
        for i in 50..300 {
            let key = kb.i_to_inner_key(i);
            let (_, val) = txn_file.get_value(key.as_ref(), &mut outer_owner).unwrap();
            if i % 2 == 0 {
                assert!(val.is_valid());
                let lock = txn_types::parse_non_shared_lock(val.get_value()).unwrap();
                check_lock(&lock, i);
            } else {
                assert!(!val.is_valid());
            }
        }
        iter = TxnFileIterator::new(txn_file, false);
        iter.rewind().unwrap();
        let mut i = 50;
        while iter.valid() {
            let key = kb.i_to_inner_key(i);
            assert_eq!(iter.key(), key.as_ref());
            let val = iter.value();
            let lock = txn_types::parse_non_shared_lock(val.get_value()).unwrap();
            check_lock(&lock, i);
            i += 2;
            iter.next().unwrap();
        }
    }

    #[test]
    fn test_txn_file_in_ranges() {
        let kb = new_key_builder();
        let chunk_1 = build_txn_chunk(50, 100, 1);
        let chunk_2 = build_txn_chunk(100, 150, 2);
        let chunk_5 = build_txn_chunk(250, 300, 5);
        let id = TxnFileId::new(10, 1, 3);
        let lower_bound = InnerKey::from_inner_buf(b"");
        let upper_bound = InnerKey::from_inner_buf(GLOBAL_SHARD_END_KEY);
        let txn_ctx = TxnCtx::new(
            UserMeta::new(3, 5).to_array().to_vec().into(),
            Default::default(),
            3,
            lower_bound,
            upper_bound,
        );
        // test get
        let txn_file = TxnFile::new(id, vec![chunk_1, chunk_2, chunk_5], txn_ctx).unwrap();

        let cases: Vec<(
            Vec<(usize /* start */, usize /* end */)>, // range
            Vec<u64>,                                  // chunks id in ranges
        )> = vec![
            (vec![(0, 100)], vec![1]),
            (vec![(100, 250)], vec![2]),
            (vec![(275, 325)], vec![5]),
            (vec![(75, 275)], vec![1, 2, 5]),
            (vec![(0, 400)], vec![1, 2, 5]),
            (vec![(0, 50), (150, 250), (300, 400)], vec![]),
        ];

        for (ranges, expect_ids) in cases {
            let owned_ranges = ranges
                .into_iter()
                .map(|(start, end)| (kb.i_to_inner_key(start), kb.i_to_inner_key(end)))
                .collect::<Vec<_>>();
            let bounds = owned_ranges
                .iter()
                .map(|(start, end)| DataBound::new(start.as_ref(), end.as_ref(), false))
                .collect::<Vec<_>>();
            assert_eq!(txn_file.chunk_ids_in_bounds(&bounds), expect_ids);
        }
    }

    #[test]
    fn test_txn_file_size() {
        let kb = new_key_builder();
        let chunk_1 = build_txn_chunk_ext(50, 100, 1, |_| OP_PUT, None, 32);
        let chunk_2 = build_txn_chunk_ext(100, 150, 2, |_| OP_PUT, None, 32);
        let chunk_5 = build_txn_chunk_ext(250, 300, 5, |_| OP_PUT, None, 32);
        let id = TxnFileId::new(10, 1, 3);
        let cases: Vec<(
            (usize /* start */, usize /* end */), // range
            usize,                                // txn file size
        )> = vec![
            ((50, 301), 2760),
            ((75, 301), 2392),
            ((75, 281), 2024),
            ((100, 281), 1488),
            ((100, 170), 930),
            ((100, 149), 930),
            ((119, 121), 186),
            ((120, 121), 186),
            ((160, 170), 0),
        ];
        let chunks = vec![chunk_1, chunk_2, chunk_5];
        for ((start, end), txn_file_size) in cases {
            let lower_bound = kb.i_to_inner_key(start);
            let upper_bound = kb.i_to_inner_key(end);
            let txn_ctx = TxnCtx::new(
                UserMeta::new(3, 5).to_array().to_vec().into(),
                Default::default(),
                3,
                lower_bound.as_ref(),
                upper_bound.as_ref(),
            );
            let txn_file = TxnFile::new(id, chunks.clone(), txn_ctx).unwrap();
            assert_eq!(txn_file.size(), txn_file_size);
        }
    }

    #[test]
    fn test_txn_file_clone_with_ref_rejects_mismatched_ref_metadata() {
        let cases = [
            (
                "start_ts",
                new_clone_with_ref_test_ref(4, 1, vec![1, 2, 3]),
                "start_ts changed",
            ),
            (
                "chunk_ids",
                new_clone_with_ref_test_ref(3, 1, vec![2, 1, 3]),
                "chunk_ids changed",
            ),
        ];

        for (case, txn_file_ref, expected_err) in cases {
            let txn_file = new_clone_with_ref_test_txn_file();
            let err = txn_file.clone_with_ref(&txn_file_ref).unwrap_err();
            assert!(err.to_string().contains(expected_err), "{}: {}", case, err);
        }
    }

    #[test]
    fn test_txn_file_clone_with_ref_allows_shard_version_change() {
        let txn_file = new_clone_with_ref_test_txn_file();
        let txn_file_ref = new_clone_with_ref_test_ref(3, 2, vec![1, 2, 3]);

        let cloned = txn_file.clone_with_ref(&txn_file_ref).unwrap();

        assert_eq!(cloned.id().shard_id, txn_file.id().shard_id);
        assert_eq!(cloned.shard_ver(), 2);
        assert_eq!(cloned.start_ts(), txn_file.start_ts());
        assert_eq!(cloned.chunk_ids(), txn_file.chunk_ids());
    }

    #[derive(Debug)]
    struct ArbitraryChunks {
        chunks_start: usize,
        chunks_end: usize,
        chunks: Vec<TxnChunk>,
        chunk_ref: TxnFileRefStore,
    }

    prop_compose! {
        // Choose small values to cover corner case easily.
        fn arb_chunks(max_chunk_size: usize, max_chunks_num: usize)
            (
                chunks_size in prop::collection::vec(1..max_chunk_size, 1..max_chunks_num),
                enable_enc in any::<bool>(),
            )
            -> ArbitraryChunks
        {
            const CHUNKS_START: usize = 100;
            let mut next_chunk: usize = CHUNKS_START;
            let mut chunks = Vec::with_capacity(chunks_size.len());
            let mut chunk_ref = TxnFileRefStore::new();
            let enc_key = enable_enc.then(generate_encryption_key);
            let mut rng = thread_rng();
            for chunk_size in chunks_size {
                // It's not easy to generate strategy for vector of vector. So use manual random here.
                let ops = match rng.gen_range(0..=2) {
                    0 => vec![OP_PUT; chunk_size],
                    1 => vec![OP_INSERT; chunk_size],
                    _ => (0..chunk_size).map(|_| *[OP_PUT, OP_INSERT, OP_CHECK_NOT_EXIST].choose(&mut rng).unwrap()).collect(),
                };
                let get_op = |i| ops[i - next_chunk];

                let chunk = build_txn_chunk_ext(next_chunk, next_chunk + chunk_size, next_chunk as u64, get_op, enc_key.as_ref(), BLOCK_SIZE_DEF);
                chunks.push(chunk);
                chunk_ref.put_batch(next_chunk, next_chunk + chunk_size, get_op);
                next_chunk += chunk_size;
            }
            ArbitraryChunks {
                chunks_start: CHUNKS_START,
                chunks_end: next_chunk,
                chunks,
                chunk_ref,
            }
        }
    }
    prop_compose! {
        fn arb_bounded_args(chunk_start: usize, chunk_end: usize)
            (lower_bound in chunk_start-1..=chunk_end+1)
            (
                lower_bound in Just(lower_bound),
                upper_bound in lower_bound+1..=chunk_end+2,
                reverse in any::<bool>(),
                keys in prop::collection::hash_set(chunk_start-2..=chunk_end+3, 1..(chunk_end-chunk_start+6).min(10)),
            )
            -> (usize, usize, bool, HashSet<usize>)
        {
            (lower_bound, upper_bound, reverse, keys)
        }
    }
    prop_compose! {
        fn arb_range_args(chunk_start: usize, chunk_end: usize)
            (lower_bound in chunk_start-1..=chunk_end+1)
            (
                lower_bound in Just(lower_bound),
                upper_bound in lower_bound+1..=chunk_end+2,
            )
            -> (usize, usize)
        {
            (lower_bound, upper_bound)
        }
    }
    proptest! {
        #[test]
        fn test_txn_file_bounded( ArbitraryChunks { chunks_start, chunks_end, chunks, chunk_ref } in arb_chunks(50, 5)) {
            let chunk_ref_check_constraint = chunk_ref.filter_check_constraint();

            proptest!(|(
                (lower_bound, upper_bound, reverse, keys) in arb_bounded_args(chunks_start, chunks_end)
            )| {
                let kb = new_key_builder();
                let lower_bound_key = kb.i_to_inner_key(lower_bound);
                let upper_bound_key = kb.i_to_inner_key(upper_bound);
                let bound = DataBound::new(lower_bound_key.as_ref(), upper_bound_key.as_ref(), false);

                let id = TxnFileId::new(10, 1, 3);
                let txn_ctx = TxnCtx::new(
                    UserMeta::new(3, 5).to_array().to_vec().into(),
                    Default::default(),
                    3,
                    lower_bound_key.as_ref(),
                    upper_bound_key.as_ref(),
                );
                let txn_file = TxnFile::new(id, chunks.clone(), txn_ctx).unwrap();

                let mut iter = TxnFileIterator::new(txn_file.clone(), reverse);
                iter.rewind().unwrap();

                let chunk_ref = chunk_ref.slice(lower_bound_key.as_ref(), upper_bound_key.as_ref());
                for r in chunk_ref.iter(reverse) {
                    prop_assert!(iter.valid());
                    let key = iter.key();
                    let val = iter.value();
                    prop_assert_eq!(key, r.key.as_ref());
                    prop_assert_eq!(iter.get_op().unwrap(), r.op);
                    prop_assert_eq!(val.get_value(), r.val.as_bytes());
                    iter.next().unwrap();
                }
                prop_assert!(!iter.valid(), "iter: {:?}, chunk_ref: {:?}", iter, chunk_ref);

                let mut outer_owner = vec![];
                for (i, key) in keys.into_iter().enumerate() {
                    let key = kb.i_to_inner_key(key);

                    {
                        let (op, got_val) = txn_file.get_value(key.as_ref(), &mut outer_owner).unwrap();
                        prop_assert_eq!(txn_file.contains_key(key.as_ref()).unwrap(), got_val.is_valid());
                        if let Some(r) = chunk_ref.get_value(key.as_ref()) {
                            prop_assert!(got_val.is_valid());
                            prop_assert_eq!(got_val.get_value(), r.val.as_bytes());
                            prop_assert_eq!(op, r.op);
                        } else {
                            prop_assert!(!got_val.is_valid());
                        }
                    }

                    {
                        iter.seek(key.as_ref()).unwrap();
                        for r in chunk_ref.seek(key.as_ref(), reverse) {
                            prop_assert!(iter.valid());
                            let key = iter.key();
                            let val = iter.value();
                            prop_assert_eq!(key, r.key.as_ref());
                            prop_assert_eq!(iter.get_op().unwrap(), r.op);
                            prop_assert_eq!(val.get_value(), r.val.as_bytes());
                            iter.next().unwrap();
                        }
                        prop_assert!(!iter.valid(), "case {}, key {:?}, iter {:?}", i, key, iter);
                    }
                }

                // Test check_constraint
                {
                    let mut checker = DummyConstraintChecker::default();
                    txn_file.iter_check_entries(bound, &mut checker).unwrap();

                    let chunk_ref = chunk_ref_check_constraint.slice(lower_bound_key.as_ref(), upper_bound_key.as_ref());
                    let expected: Vec<_> = chunk_ref.iter(false).map(|r| r.key.to_vec()).collect();
                    prop_assert_eq!(checker.entries, expected);
                }
            });
        }

        #[test]
        fn test_txn_file_has_data_in_range( ArbitraryChunks { chunks_start, chunks_end, chunks, chunk_ref } in arb_chunks(50, 5)) {
            proptest!(|(
                (lower_bound, upper_bound) in arb_range_args(chunks_start, chunks_end)
            )| {
                let kb = new_key_builder();
                let lower_bound_key = kb.i_to_inner_key(lower_bound);
                let upper_bound_key = kb.i_to_inner_key(upper_bound);
                let data_bound = DataBound::new(lower_bound_key.as_ref(), upper_bound_key.as_ref(), false);

                let id = TxnFileId::new(10, 1, 3);
                let txn_ctx = TxnCtx::new(
                    UserMeta::new(3, 5).to_array().to_vec().into(),
                    Default::default(),
                    3,
                    InnerKey::from_inner_buf(b""),
                    InnerKey::from_inner_buf(GLOBAL_SHARD_END_KEY),
                );
                let txn_file = TxnFile::new(id, chunks.clone(), txn_ctx).unwrap();

                let chunk_ref = chunk_ref.slice(lower_bound_key.as_ref(), upper_bound_key.as_ref());
                prop_assert_eq!(txn_file.has_data_in_bound(data_bound).unwrap(), !chunk_ref.is_empty());
            });
        }
    }

    #[test]
    fn test_txn_file_has_over_bound_data() {
        let kb = new_key_builder();
        let chunk = build_txn_chunk(0, 50, 1);
        let id = TxnFileId::new(10, 1, 3);
        let txn_ctx = TxnCtx::new(
            UserMeta::new(3, 5).to_array().to_vec().into(),
            Default::default(),
            3,
            kb.i_to_inner_key(10).as_ref(),
            kb.i_to_inner_key(20).as_ref(),
        );
        let txn_file = TxnFile::new(id, vec![chunk], txn_ctx).unwrap();

        let cases = [
            (0, 99, false),
            (10, 20, false),
            (11, 20, true),
            (10, 19, true),
            (11, 19, true),
        ];
        for (start, end, expect) in cases {
            assert_eq!(
                txn_file.has_over_bound_data(
                    kb.i_to_inner_key(start).as_ref(),
                    kb.i_to_inner_key(end).as_ref()
                ),
                expect,
                "start: {}, end: {}, expect {}",
                start,
                end,
                expect
            );
        }
    }

    #[test]
    fn test_cop_corrupt_txn_chunk_requires_restart() {
        let txn = new_clone_with_ref_test_txn_file();
        crate::table::tests::check_corrupt_read(
            "test_cop_corrupt_txn_chunk_requires_restart",
            &*txn.chunks[0].file,
            |file| {
                let chunk =
                    TxnChunk::new(file, BlockCache::None, EncryptionState::Disabled).unwrap();
                let file = TxnFile::new(txn.id(), vec![chunk], txn.txn_ctx.clone()).unwrap();
                let _ = file.get_value(file.smallest(), &mut vec![]);
            },
        );
    }

    #[test]
    fn test_txn_file_contains_key() {
        let kb = new_key_builder();
        let chunk = build_txn_chunk(0, 50, 1);
        let id = TxnFileId::new(10, 1, 3);
        let txn_ctx = TxnCtx::new(
            UserMeta::new(3, 5).to_array().to_vec().into(),
            Default::default(),
            3,
            kb.i_to_inner_key(10).as_ref(),
            kb.i_to_inner_key(20).as_ref(),
        );
        let txn_file = TxnFile::new(id, vec![chunk], txn_ctx).unwrap();

        assert!(
            txn_file
                .contains_key(kb.i_to_inner_key(10).as_ref())
                .unwrap()
        );
        assert!(
            txn_file
                .contains_key(kb.i_to_inner_key(18).as_ref())
                .unwrap()
        );
        assert!(
            !txn_file
                .contains_key(kb.i_to_inner_key(11).as_ref())
                .unwrap()
        );
        assert!(
            !txn_file
                .contains_key(kb.i_to_inner_key(8).as_ref())
                .unwrap()
        );
        assert!(
            !txn_file
                .contains_key(kb.i_to_inner_key(20).as_ref())
                .unwrap()
        );
    }

    #[derive(Debug, Clone)]
    struct TxnFileRefStoreItem {
        key: OwnedInnerKey,
        op: u8,
        val: String,
    }

    #[derive(Debug)]
    struct TxnFileRefStore {
        vec: Vec<TxnFileRefStoreItem>,
        key_builder: KeyBuilder,
    }

    impl TxnFileRefStore {
        pub fn new() -> Self {
            Self {
                vec: vec![],
                key_builder: new_key_builder(),
            }
        }

        // NOTE: All batches must be in order and no overlapping.
        pub fn put_batch<F>(&mut self, start: usize, end: usize, op_fn: F)
        where
            F: Fn(usize) -> u8,
        {
            self.vec.reserve((end - start) / 2);
            for i in (start..end).step_by(2) {
                let key = self.key_builder.i_to_inner_key(i);
                let val = get_test_value(i);
                let op = op_fn(i);
                self.vec.push(TxnFileRefStoreItem { key, op, val });
            }
        }

        pub fn slice(
            &self,
            lower_bound_key: InnerKey<'_>,
            upper_bound_key: InnerKey<'_>,
        ) -> TxnFileRefStoreSlice<'_> {
            let lower_bound = self
                .vec
                .binary_search_by_key(&lower_bound_key, |x| x.key.as_ref())
                .unwrap_or_else(|x| x);
            let upper_bound = self
                .vec
                .binary_search_by_key(&upper_bound_key, |x| x.key.as_ref())
                .unwrap_or_else(|x| x);
            TxnFileRefStoreSlice {
                slice: &self.vec[lower_bound..upper_bound],
            }
        }

        pub fn filter_check_constraint(&self) -> TxnFileRefStore {
            TxnFileRefStore {
                vec: self
                    .vec
                    .iter()
                    .filter(|x| x.op == OP_INSERT || x.op == OP_CHECK_NOT_EXIST)
                    .cloned()
                    .collect(),
                key_builder: self.key_builder.clone(),
            }
        }
    }

    #[derive(Debug)]
    struct TxnFileRefStoreSlice<'a> {
        slice: &'a [TxnFileRefStoreItem],
    }

    impl<'a> TxnFileRefStoreSlice<'a> {
        pub fn iter(
            &self,
            reverse: bool,
        ) -> Box<dyn StdIterator<Item = &TxnFileRefStoreItem> + '_> {
            if reverse {
                Box::new(self.slice.iter().rev())
            } else {
                Box::new(self.slice.iter())
            }
        }

        fn seek_pos(&self, key: InnerKey<'_>, reverse: bool) -> Option<usize> {
            match self.slice.binary_search_by_key(&key, |x| x.key.as_ref()) {
                Ok(x) => Some(x),
                #[allow(clippy::unnecessary_lazy_evaluations)]
                Err(x) if reverse => (x > 0).then(|| x - 1),
                Err(x) if !reverse => (x < self.slice.len()).then_some(x),
                _ => unreachable!(),
            }
        }

        pub fn seek(
            &self,
            key: InnerKey<'_>,
            reverse: bool,
        ) -> Box<dyn StdIterator<Item = &TxnFileRefStoreItem> + '_> {
            match self.seek_pos(key, reverse) {
                Some(x) if reverse => Box::new(self.slice[..=x].iter().rev()),
                Some(x) if !reverse => Box::new(self.slice[x..].iter()),
                None => Box::new(self.slice[0..0].iter()),
                _ => unreachable!(),
            }
        }

        pub fn get_value(&self, key: InnerKey<'_>) -> Option<&'a TxnFileRefStoreItem> {
            self.seek_pos(key, false)
                .filter(|&x| self.slice[x].key.as_ref() == key)
                .map(|x| &self.slice[x])
        }

        pub fn is_empty(&self) -> bool {
            self.slice.is_empty()
        }
    }

    #[derive(Default)]
    struct DummyConstraintChecker {
        entries: Vec<Vec<u8>>,
    }

    impl EntryChecker for DummyConstraintChecker {
        fn should_check(&self, entry: &TxnChunkIterator) -> super::Result<bool> {
            Ok(matches!(entry.get_op()?, OP_INSERT | OP_CHECK_NOT_EXIST))
        }

        fn check(&mut self, entry: &TxnChunkIterator) -> super::Result<bool> {
            self.entries.push(entry.key().to_vec());
            Ok(true)
        }
    }

    #[tokio::test]
    async fn test_txn_chunk_propagates_entry_checker_error() {
        use super::BoundedDataSet;

        struct FailingChecker;

        impl EntryChecker for FailingChecker {
            fn check(&mut self, _: &TxnChunkIterator) -> super::Result<bool> {
                Err(super::Error::Other("checker failed".into()))
            }
        }

        let chunk = build_txn_chunk_ext(0, 10, 1, |_| OP_INSERT, None, BLOCK_SIZE_DEF);
        let result = chunk.iter_check_entries(None, chunk.data_bound(), &mut FailingChecker);
        assert!(matches!(result, Err(super::Error::Other(message)) if message == "checker failed"));
        let result = chunk
            .iter_check_entries_async(None, chunk.data_bound(), &mut FailingChecker)
            .await;
        assert!(matches!(result, Err(super::Error::Other(message)) if message == "checker failed"));
    }

    #[tokio::test]
    async fn test_iter_check_entries_retries_only_the_cold_entry() {
        use bytes::Bytes;

        use crate::table::file::{self, File};

        struct Checker {
            file: Arc<dyn File>,
            cold_filter_key: OwnedInnerKey,
            cold_key: OwnedInnerKey,
            stop_key: OwnedInnerKey,
            attempts: Vec<Vec<u8>>,
        }
        impl EntryChecker for Checker {
            fn should_check(&self, entry: &TxnChunkIterator) -> super::Result<bool> {
                if entry.key() == self.cold_filter_key.as_ref() {
                    file::read(&self.file, 1, 1)?;
                }
                Ok(true)
            }
            fn check(&mut self, entry: &TxnChunkIterator) -> super::Result<bool> {
                self.attempts.push(entry.key().to_vec());
                if entry.key() == self.cold_key.as_ref() {
                    file::read(&self.file, 0, 1)?;
                }
                Ok(entry.key() != self.stop_key.as_ref())
            }
        }
        let kb = new_key_builder();
        let lo = kb.i_to_inner_key(2);
        let hi = kb.i_to_inner_key(18);
        let bound = DataBound::new(lo.as_ref(), hi.as_ref(), false);
        let make_chunks = |start, end, id| {
            build_txn_chunk_ext(start, end, id, |_| OP_INSERT, None, BLOCK_SIZE_DEF)
        };
        let file = TxnFile::new(
            TxnFileId::new(1, 1, 5),
            vec![make_chunks(0, 8, 1), make_chunks(8, 20, 2)],
            TxnCtx::new(
                UserMeta::new(5, 8).to_array().to_vec().into(),
                Bytes::new(),
                8,
                lo.as_ref(),
                hi.as_ref(),
            ),
        )
        .unwrap();
        let mut checker = Checker {
            file: Arc::new(InMemFile::new_async_only(3, Bytes::from_static(b"xy"))),
            cold_filter_key: kb.i_to_inner_key(8),
            cold_key: kb.i_to_inner_key(10),
            stop_key: kb.i_to_inner_key(14),
            attempts: Vec::new(),
        };
        // Both misses are in the second chunk. The predicate suspends on 8 and
        // the checker suspends on 10; neither can replay completed checks.
        file.iter_check_entries_async(bound, &mut checker)
            .await
            .unwrap();
        let expected: Vec<_> = [2, 4, 6, 8, 10, 10, 12, 14]
            .iter()
            .map(|&i| kb.i_to_inner_key(i).as_ref().to_vec())
            .collect();
        assert_eq!(checker.attempts, expected);
    }

    #[test]
    fn test_block_bitmap() {
        let mut x = BlockBitmap::default();
        assert_eq!(x.get(255), true);

        x.push(false);
        x.push(true);
        assert_eq!(x.get(0), false);
        assert_eq!(x.get(1), true);

        (2..20).for_each(|_| x.push(false));
        (20..40).for_each(|_| x.push(true));
        (40..60).for_each(|_| x.push(false));

        let buf = x.marshall();
        let x1 = BlockBitmap::unmarshall(buf);
        assert_eq!(x, x1);

        assert_eq!(x1.get(0), false);
        assert_eq!(x1.get(1), true);
        assert_eq!(x1.get(2), false);
        assert_eq!(x1.get(20), true);
        assert_eq!(x1.get(40), false);
        assert_eq!(x1.get(59), false);
    }

    fn get_block_size(chunk: &TxnChunk, block_pos: usize) -> usize {
        assert!(block_pos < chunk.index.num_blocks);
        let mut iter = TxnChunkIterator::new(chunk.clone(), false);
        iter.block_pos = block_pos;
        iter.load_block().unwrap();
        iter.block_iter.set_idx(0);
        iter.block_iter.block_data.len() - iter.block_iter.num_keys * U16_SIZE /* key_len */
    }
}
