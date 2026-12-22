// Copyright 2026 PingCAP, Inc.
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

//! Read-only access to one CSE packed backup.
//!
//! The reader exposes visible raw key-value pairs for one inner key range.
//! Format parsing, file lookup, decompression, checksums, and MVCC visibility
//! remain owned by `kvengine`.

pub mod http;

use std::{
    collections::{HashMap, VecDeque},
    io, mem,
    ops::Range,
    sync::{Arc, OnceLock},
    time::Duration,
};

use api_version::ApiV2;
use async_trait::async_trait;
use bytes::{Buf, Bytes};
use cloud_encryption::{EncryptionKeyManager, MasterKey};
use engine_traits::GetObjectOptions;
use futures::{Stream, StreamExt, TryStreamExt, stream::BoxStream};
use kvengine::{
    ShardMeta, SnapAccess, WRITE_CF,
    context::{IaCtx, PrepareType, SnapCtx, new_meta_file_cache},
    dfs::{self, Dfs, FileType, Options},
    table::{
        columnar::ColumnarMetaCache,
        fts::{FtsCache, FtsDeltaCache, FtsPreparedDocCache},
        sstable::BlockCache,
    },
    txn_chunk_manager::{TxnChunkManager, TxnChunkManagerConfig, with_pool_size},
};
use kvenginepb::PackedBackup;
use tikv_util::{
    config::{AbsoluteOrPercentSize, ReadableDuration},
    memory::MemoryQuota,
};
use txn_types::TimeStamp;

use crate::error::{Error, Result};

/// Default number of worker threads used to execute packed scans.
pub const DEFAULT_PACKED_SCAN_CONCURRENCY: usize = 4;

const PACKED_SCAN_BATCH_TARGET_BYTES: usize = 256 * 1024;

/// Snapshot resource settings for [`PackedBackupReader`].
///
/// The strict file memory quota bounds the heap-resident SST `Bytes` held by
/// the reader's snapshots. It is resolved once when the reader is created and
/// the same quota is shared across every shard snapshot.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PackedReaderConfig {
    /// Hard upper bound on heap-resident SST `Bytes`, written as an absolute
    /// size (e.g. `"10GiB"`) or a percentage of total memory (e.g. `"80%"`).
    pub strict_file_memory_quota: AbsoluteOrPercentSize,
    /// Max time a file read waits for the strict file memory quota to free
    /// before failing.
    pub strict_file_memory_quota_wait_timeout: ReadableDuration,
}

impl Default for PackedReaderConfig {
    fn default() -> Self {
        Self {
            strict_file_memory_quota: AbsoluteOrPercentSize::Percent(80.0),
            strict_file_memory_quota_wait_timeout: ReadableDuration::secs(2),
        }
    }
}

/// A read-only view of the snapshot described by one packed backup manifest.
#[derive(Clone)]
pub struct PackedBackupReader {
    keyspace_id: u32,
    read_ts: TimeStamp,
    keyspace_prefix: Vec<u8>,
    io: Arc<PackedContentDfs>,
    txn_chunk_manager: Arc<OnceLock<TxnChunkManager>>,
    legacy_master_key: MasterKey,
    encryption_key_manager: Arc<EncryptionKeyManager>,
    /// Shard metas ordered by ascending key range (`outer_end`), which
    /// `plan_scan_tasks` relies on to split scan ranges and validate coverage.
    shard_metas: Arc<[ShardMeta]>,
    /// Maps `shard_id` to its position in `shard_metas` so scan tasks can
    /// reference their shard by id regardless of the range-ordered position.
    shard_index_by_id: Arc<HashMap<u64, usize>>,
    observation: Arc<PackedReaderObservation>,
    strict_file_memory_quota: Arc<MemoryQuota>,
    strict_file_memory_quota_wait_timeout: Duration,
}

mod observability;

use observability::{PackedReaderObservation, record_content_read};

impl PackedBackupReader {
    /// Construct a reader from an already decoded manifest and the object
    /// store that contains every `content_file_refs` object. The legacy master
    /// key is used only for shards carrying the legacy exported-key property;
    /// CMEK shards resolve their keys from the manifest metadata. `snapshot_ts`
    /// defaults to `backup_ts` and must be in `[safe_ts, backup_ts]`. `config`
    /// controls the shared snapshot resource limits.
    pub fn new(
        packed: &PackedBackup,
        object_dfs: Arc<dyn Dfs>,
        legacy_master_key: MasterKey,
        snapshot_ts: Option<u64>,
        config: PackedReaderConfig,
    ) -> Result<Self> {
        if packed.shards.is_empty() {
            return Err(invalid_data("packed backup contains no shards"));
        }
        if packed.unpacked {
            return Err(invalid_data(
                "unpacked backup metadata is unsupported by the packed reader",
            ));
        }
        let read_ts = snapshot_ts.unwrap_or(packed.backup_ts);
        if read_ts < packed.safe_ts || read_ts > packed.backup_ts {
            return Err(Error::PitrTsError(
                read_ts,
                packed.safe_ts,
                packed.backup_ts,
            ));
        }
        let mut file_keys = HashMap::with_capacity(packed.content_file_refs.len());
        for file in &packed.content_file_refs {
            let file_type_number = u8::try_from(file.file_type).map_err(|_| {
                invalid_data(format!(
                    "packed backup references unknown file type {} for file {}",
                    file.file_type, file.file_id
                ))
            })?;
            let Some(file_type) = FileType::from_u8(file_type_number) else {
                return Err(invalid_data(format!(
                    "packed backup references unknown file type {} for file {}",
                    file.file_type, file.file_id
                )));
            };
            if file.file_abs_path.is_empty() {
                return Err(invalid_data(format!(
                    "packed backup has an empty object key for file {} type {}",
                    file.file_id, file.file_type
                )));
            }
            let key = (file.file_id, file_type);
            if let Some(previous) = file_keys.insert(key, file.file_abs_path.clone()) {
                if previous != file.file_abs_path {
                    return Err(invalid_data(format!(
                        "packed backup has conflicting object keys for file {} type {}",
                        file.file_id, file.file_type
                    )));
                }
            }
        }

        // `shard_id` is unique within a packed backup. Store shard metas in
        // key-range order (required by `plan_scan_tasks`) alongside an id to
        // position lookup.
        let mut shard_metas = Vec::with_capacity(packed.shards.len());
        for shard in &packed.shards {
            if !shard.has_snapshot() {
                return Err(invalid_data(format!(
                    "packed backup shard {} version {} has no snapshot",
                    shard.shard_id, shard.shard_ver
                )));
            }
            shard_metas.push(ShardMeta::new(0, shard));
        }
        shard_metas.sort_by(|left, right| {
            left.range
                .outer_end
                .chunk()
                .cmp(right.range.outer_end.chunk())
        });
        let mut shard_index_by_id = HashMap::with_capacity(shard_metas.len());
        for (index, meta) in shard_metas.iter().enumerate() {
            if shard_index_by_id.insert(meta.id, index).is_some() {
                return Err(invalid_data(format!(
                    "packed backup contains duplicate shard id {}",
                    meta.id
                )));
            }
        }
        let keyspace_id = packed.keyspace_id;
        let strict_file_memory_quota = Arc::new(MemoryQuota::new(
            config.strict_file_memory_quota.as_memory_size() as usize,
        ));
        Ok(Self {
            keyspace_id,
            read_ts: TimeStamp::new(read_ts),
            keyspace_prefix: ApiV2::get_keyspace_prefix_by_id(keyspace_id),
            io: Arc::new(PackedContentDfs::new(object_dfs, file_keys)),
            txn_chunk_manager: Arc::new(OnceLock::new()),
            legacy_master_key,
            encryption_key_manager: Arc::new(EncryptionKeyManager::new()),
            shard_metas: shard_metas.into(),
            shard_index_by_id: Arc::new(shard_index_by_id),
            observation: Arc::new(PackedReaderObservation::new(packed)),
            strict_file_memory_quota,
            strict_file_memory_quota_wait_timeout: config.strict_file_memory_quota_wait_timeout.0,
        })
    }

    /// Return the MVCC timestamp selected for this reader.
    pub fn read_ts(&self) -> u64 {
        self.read_ts.into_inner()
    }

    /// Split `[start_inner, end_inner)` into its intersections with packed
    /// shard ranges. Returned ranges use inner keys and preserve scan order.
    pub fn shard_ranges(
        &self,
        start_inner: &[u8],
        end_inner: &[u8],
    ) -> Result<Vec<Range<Vec<u8>>>> {
        self.plan_scan_tasks(start_inner, end_inner)?
            .into_iter()
            .map(|task| {
                let start = task
                    .start
                    .strip_prefix(self.keyspace_prefix.as_slice())
                    .ok_or_else(|| {
                        invalid_data("packed shard range start key is outside keyspace")
                    })?;
                let end = task
                    .end
                    .strip_prefix(self.keyspace_prefix.as_slice())
                    .ok_or_else(|| {
                        invalid_data("packed shard range end key is outside keyspace")
                    })?;
                Ok(start.to_vec()..end.to_vec())
            })
            .collect()
    }

    fn plan_scan_tasks(
        &self,
        start_inner: &[u8],
        end_inner: &[u8],
    ) -> Result<VecDeque<PackedScanTask>> {
        if start_inner.is_empty() || end_inner.is_empty() {
            return Err(invalid_data("packed scan range keys must not be empty"));
        }
        if start_inner >= end_inner {
            return Err(invalid_data(
                "packed scan start key must be less than end key",
            ));
        }
        let mut start = self.keyspace_prefix.clone();
        start.extend_from_slice(start_inner);
        let mut end = self.keyspace_prefix.clone();
        end.extend_from_slice(end_inner);
        let mut tasks = VecDeque::new();
        let mut covered_until = Bytes::from(start);
        let end = Bytes::from(end);
        // Ranges are half-open. Skip shards ending at or before the first key.
        let first = self
            .shard_metas
            .partition_point(|meta| meta.range.outer_end.chunk() <= covered_until.as_ref());
        for meta in &self.shard_metas[first..] {
            if covered_until == end {
                break;
            }
            let shard_start = meta.range.outer_start.chunk();
            let shard_end = meta.range.outer_end.chunk();
            if shard_end <= covered_until.as_ref() {
                continue;
            }
            if shard_start > covered_until.as_ref() {
                return Err(invalid_data(format!(
                    "packed backup does not cover key range [{:x?}, {:x?})",
                    covered_until.as_ref(),
                    shard_start
                )));
            }
            let range_end = if end.as_ref() < shard_end {
                end.clone()
            } else {
                meta.range.outer_end.clone()
            };
            tasks.push_back(PackedScanTask {
                shard_id: meta.id,
                start: covered_until,
                end: range_end.clone(),
            });
            covered_until = range_end;
        }
        if covered_until == end {
            return Ok(tasks);
        }
        Err(invalid_data(format!(
            "packed backup does not cover key range [{:x?}, {:x?})",
            covered_until.as_ref(),
            end.as_ref()
        )))
    }

    /// Shared snapshot resources belong to the reader because the transaction
    /// chunk manager holds a strong reference to the content DFS.
    fn snapshot_context(&self) -> SnapCtx {
        let dfs: Arc<dyn Dfs> = self.io.clone();
        let txn_chunk_manager = self
            .txn_chunk_manager
            .get_or_init(|| {
                TxnChunkManager::new(
                    vec![],
                    dfs.clone(),
                    BlockCache::None,
                    None,
                    with_pool_size(1),
                    TxnChunkManagerConfig::default(),
                )
            })
            .clone();
        SnapCtx {
            dfs,
            master_key: self.legacy_master_key.clone(),
            block_cache: BlockCache::None,
            vector_index_cache: None,
            columnar_file_cache: None,
            fts_cache: FtsCache::disabled(),
            fts_delta_cache: FtsDeltaCache::disabled(),
            fts_prepared_doc_cache: FtsPreparedDocCache::disabled(),
            schema_files: None,
            txn_chunk_manager,
            ia_ctx: IaCtx::disabled(&Default::default()),
            prepare_type: PrepareType::SstOnly,
            read_columnar: false,
            prepare_on_caller: false,
            meta_file_cache: new_meta_file_cache(0),
            columnar_meta_cache: ColumnarMetaCache::default(),
            encryption_key_manager: self.encryption_key_manager.clone(),
            strict_file_memory_quota: self.strict_file_memory_quota.clone(),
            strict_file_memory_quota_wait_timeout: self.strict_file_memory_quota_wait_timeout,
        }
    }

    /// Create a lazy ordered scan of `[start_inner, end_inner)`.
    /// Batches omit the keyspace prefix. Scanning runs on the runtime polling
    /// the stream and stops when the stream is dropped.
    pub fn scan_range(&self, start_inner: &[u8], end_inner: &[u8]) -> Result<PackedScan> {
        let tasks = self.plan_scan_tasks(start_inner, end_inner)?;
        let reader = self.clone();
        Ok(async_stream::try_stream! {
            for task in tasks {
                let mut batches = reader.clone().scan_task(task).boxed();
                while let Some(batch) = batches.try_next().await? {
                    yield batch;
                }
            }
        }
        .boxed())
    }

    fn scan_task(self, task: PackedScanTask) -> impl Stream<Item = Result<PackedScanBatch>> + Send {
        async_stream::try_stream! {
            let shard_index = self.shard_index_by_id.get(&task.shard_id).ok_or_else(|| {
                invalid_data(format!(
                    "packed scan references unknown shard {}",
                    task.shard_id
                ))
            })?;
            let meta = &self.shard_metas[*shard_index];
            let mut shard_observation = self.observation.start_shard(meta);

            let change_set = meta.to_change_set_with_sst_range_hint(&task.start, &task.end);
            shard_observation.record_retained_ssts(&change_set);

            // Snapshot creation is deferred until the stream is polled.
            let tag = format!("packed_dumper_{}", meta.tag());
            shard_observation.start_phase();
            let snap = SnapAccess::from_change_set(&tag, &self.snapshot_context(), change_set, true)
                .await
                .map_err(|source| invalid_data(format!("load packed shard {}: {source}", meta.id)))?;
            shard_observation.finish_snapshot();

            let mut iter = snap.new_iterator(WRITE_CF, false, false, Some(self.read_ts.into_inner()), false);
            let mut batch = PackedScanBatch::default();
            let mut key_buffer = Vec::new();
            shard_observation.start_phase();
            iter.seek_async(&task.start).await.map_err(kvengine::Error::from)?;
            while iter.valid() && iter.key() < task.end.as_ref() {
                key_buffer.clear();
                key_buffer.extend_from_slice(iter.key());
                let value = iter.val().map_err(kvengine::Error::from)?;
                if !value.is_empty() {
                    let inner_key = key_buffer
                        .as_slice()
                        .strip_prefix(self.keyspace_prefix.as_slice())
                        .ok_or_else(|| {
                            invalid_data(format!(
                                "packed row key {:x?} is outside keyspace {}",
                                key_buffer, self.keyspace_id
                            ))
                        })?;
                    shard_observation.record_kv(inner_key.len(), value.len());
                    batch.push(inner_key, value)?;
                    if batch.memory_bytes() >= PACKED_SCAN_BATCH_TARGET_BYTES {
                        yield mem::take(&mut batch);
                    }
                }
                iter.next_async().await.map_err(kvengine::Error::from)?;
            }
            if !batch.is_empty() {
                yield batch;
            }
            shard_observation.finish_iterate();
            shard_observation.record();
        }
    }
}

struct PackedScanTask {
    shard_id: u64,
    start: Bytes,
    end: Bytes,
}

/// An ordered, pull-driven stream of packed raw-KV batches.
/// Dropping the stream releases its current shard snapshot.
pub type PackedScan = BoxStream<'static, Result<PackedScanBatch>>;

/// A contiguous batch of visible raw key-value pairs in the HTTP wire format.
/// Each row is encoded as `(u32_le key_len, u32_le value_len, key, value)`.
#[derive(Default)]
pub struct PackedScanBatch {
    data: Vec<u8>,
}

impl PackedScanBatch {
    fn push(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        let key_len =
            u32::try_from(key.len()).map_err(|_| invalid_data("packed row key exceeds 4 GiB"))?;
        let value_len = u32::try_from(value.len())
            .map_err(|_| invalid_data("packed row value exceeds 4 GiB"))?;
        self.data.extend_from_slice(&key_len.to_le_bytes());
        self.data.extend_from_slice(&value_len.to_le_bytes());
        self.data.extend_from_slice(key);
        self.data.extend_from_slice(value);
        Ok(())
    }

    fn is_empty(&self) -> bool {
        self.data.is_empty()
    }

    fn memory_bytes(&self) -> usize {
        self.data.len()
    }

    /// Consume the batch as HTTP wire-format bytes without copying its data.
    pub fn into_bytes(self) -> Bytes {
        Bytes::from(self.data)
    }
}

struct PackedContentDfs {
    object_dfs: Arc<dyn Dfs>,
    file_keys: HashMap<(u64, FileType), String>,
}

impl PackedContentDfs {
    fn new(object_dfs: Arc<dyn Dfs>, file_keys: HashMap<(u64, FileType), String>) -> Self {
        Self {
            object_dfs,
            file_keys,
        }
    }

    fn object_key(&self, file_id: u64, file_type: FileType) -> dfs::Result<&str> {
        self.file_keys
            .get(&(file_id, file_type))
            .map(String::as_str)
            .ok_or_else(|| {
                dfs::Error::Other(format!(
                    "packed backup has no object key for file {file_id} type {}",
                    file_type as u32
                ))
            })
    }
}

#[async_trait]
impl Dfs for PackedContentDfs {
    async fn exists(&self, file_id: u64, opts: Options) -> dfs::Result<bool> {
        Ok(self.file_keys.contains_key(&(file_id, opts.file_type)))
    }

    async fn size(&self, _file_id: u64, _opts: Options) -> dfs::Result<u64> {
        Err(dfs::Error::Other(
            "packed content size lookup is unsupported".to_owned(),
        ))
    }

    async fn read_file(&self, file_id: u64, opts: Options) -> dfs::Result<Bytes> {
        let file_type = opts.file_type;
        let key = self.object_key(file_id, file_type)?.to_owned();
        let read = self
            .object_dfs
            .get_object(key.clone(), key, GetObjectOptions::default());
        record_content_read(read).await
    }

    async fn create(&self, _file_id: u64, _data: Bytes, _opts: Options) -> dfs::Result<()> {
        Err(dfs::Error::ReadOnly)
    }

    async fn remove(&self, _file_id: u64, _file_len: Option<u64>, _opts: Options) {}

    async fn permanently_remove(&self, _file_id: u64, _opts: Options) -> dfs::Result<()> {
        Err(dfs::Error::ReadOnly)
    }

    fn get_runtime(&self) -> &tokio::runtime::Runtime {
        self.object_dfs.get_runtime()
    }

    fn get_prefix(&self) -> String {
        self.object_dfs.get_prefix()
    }

    fn get_storage_name(&self) -> String {
        self.object_dfs.get_storage_name()
    }
}

fn invalid_data(message: impl Into<String>) -> Error {
    Error::Other(Box::new(io::Error::new(
        io::ErrorKind::InvalidData,
        message.into(),
    )))
}

#[cfg(test)]
mod tests {
    use std::{
        ops::Range,
        sync::atomic::{AtomicUsize, Ordering},
    };

    use kvengine::{
        ENCRYPTION_KEY,
        dfs::InMemFs,
        table::{ChecksumType, InnerKey, SnapVersion, Value, sstable::L0Builder},
    };
    use kvenginepb::{ChangeSet, FileRef, L0Create};
    use tikv_util::config::ReadableSize;
    use tokio::sync::Barrier;

    use super::*;

    #[test]
    fn test_scan_batch_uses_http_wire_format() {
        let mut batch = PackedScanBatch::default();
        assert!(batch.is_empty());
        batch.push(b"key", b"value").unwrap();
        batch.push(b"", b"\x00\xff").unwrap();
        let expected =
            b"\x03\x00\x00\x00\x05\x00\x00\x00keyvalue\x00\x00\x00\x00\x02\x00\x00\x00\x00\xff";
        assert_eq!(batch.memory_bytes(), expected.len());
        let data_ptr = batch.data.as_ptr();
        let bytes = batch.into_bytes();
        assert_eq!(bytes.as_ref(), expected);
        assert_eq!(bytes.as_ptr(), data_ptr);
    }

    #[derive(Default)]
    struct FileLoadTracker {
        live: AtomicUsize,
        max_live: AtomicUsize,
        reads: AtomicUsize,
    }

    struct TrackedFile {
        data: Vec<u8>,
        tracker: Arc<FileLoadTracker>,
    }

    impl AsRef<[u8]> for TrackedFile {
        fn as_ref(&self) -> &[u8] {
            &self.data
        }
    }

    impl Drop for TrackedFile {
        fn drop(&mut self) {
            self.tracker.live.fetch_sub(1, Ordering::SeqCst);
        }
    }

    struct TrackingObjectDfs {
        runtime: InMemFs,
        objects: HashMap<String, Vec<u8>>,
        tracker: Arc<FileLoadTracker>,
        read_barrier: Option<Arc<Barrier>>,
        barrier_reads: usize,
    }

    #[async_trait]
    impl Dfs for TrackingObjectDfs {
        async fn exists(&self, _file_id: u64, _opts: Options) -> dfs::Result<bool> {
            Err(dfs::Error::ReadOnly)
        }

        async fn size(&self, _file_id: u64, _opts: Options) -> dfs::Result<u64> {
            Err(dfs::Error::ReadOnly)
        }

        async fn read_file(&self, _file_id: u64, _opts: Options) -> dfs::Result<Bytes> {
            Err(dfs::Error::ReadOnly)
        }

        async fn create(&self, _file_id: u64, _data: Bytes, _opts: Options) -> dfs::Result<()> {
            Err(dfs::Error::ReadOnly)
        }

        async fn remove(&self, _file_id: u64, _file_len: Option<u64>, _opts: Options) {}

        async fn permanently_remove(&self, _file_id: u64, _opts: Options) -> dfs::Result<()> {
            Err(dfs::Error::ReadOnly)
        }

        fn get_runtime(&self) -> &tokio::runtime::Runtime {
            self.runtime.get_runtime()
        }

        fn get_prefix(&self) -> String {
            String::new()
        }

        async fn get_object(
            &self,
            key: String,
            _file_name: String,
            _opts: GetObjectOptions,
        ) -> dfs::Result<Bytes> {
            let data = self
                .objects
                .get(&key)
                .ok_or_else(|| dfs::Error::Other(format!("missing test object {key}")))?
                .clone();
            let read_index = self.tracker.reads.fetch_add(1, Ordering::SeqCst);
            let live = self.tracker.live.fetch_add(1, Ordering::SeqCst) + 1;
            self.tracker.max_live.fetch_max(live, Ordering::SeqCst);
            if read_index < self.barrier_reads {
                if let Some(read_barrier) = &self.read_barrier {
                    read_barrier.wait().await;
                }
            }
            Ok(Bytes::from_owner(TrackedFile {
                data,
                tracker: self.tracker.clone(),
            }))
        }
    }

    fn manifest_with_snapshot() -> PackedBackup {
        let mut shard = ChangeSet::default();
        shard.set_snapshot(Default::default());
        let mut packed = PackedBackup::default();
        packed.shards.push(shard);
        packed
    }

    fn manifest_covering_range(start_inner: &[u8], end_inner: &[u8]) -> PackedBackup {
        let mut packed = manifest_with_snapshot();
        packed.keyspace_id = 2;
        let prefix = ApiV2::get_keyspace_prefix_by_id(packed.keyspace_id);
        let mut start = prefix.clone();
        start.extend_from_slice(start_inner);
        let mut end = prefix.clone();
        end.extend_from_slice(end_inner);
        let snapshot = packed.shards[0].mut_snapshot();
        snapshot.inner_key_off = prefix.len() as u32;
        snapshot.outer_start = start;
        snapshot.outer_end = end;
        packed
    }

    fn reader_error(packed: &PackedBackup) -> String {
        match PackedBackupReader::new(
            packed,
            Arc::new(InMemFs::new()),
            MasterKey::new(&[]),
            None,
            PackedReaderConfig::default(),
        ) {
            Ok(_) => panic!("malformed packed backup was accepted"),
            Err(err) => err.to_string(),
        }
    }

    fn outer_range(keyspace_prefix: &[u8], start_inner: &[u8], end_inner: &[u8]) -> Range<Vec<u8>> {
        let mut start = keyspace_prefix.to_vec();
        start.extend_from_slice(start_inner);
        let mut end = keyspace_prefix.to_vec();
        end.extend_from_slice(end_inner);
        start..end
    }

    async fn collect_scan<F>(
        reader: &PackedBackupReader,
        start: &[u8],
        end: &[u8],
        mut emit: F,
    ) -> Result<()>
    where
        F: FnMut(&[u8], &[u8]) -> io::Result<()>,
    {
        let mut scan = reader.scan_range(start, end)?;
        while let Some(batch) = scan.try_next().await? {
            let mut data = batch.into_bytes();
            while !data.is_empty() {
                let key_len = data.get_u32_le() as usize;
                let value_len = data.get_u32_le() as usize;
                let key = data.split_to(key_len);
                let value = data.split_to(value_len);
                emit(&key, &value).map_err(|source| Error::Other(Box::new(source)))?;
            }
        }
        Ok(())
    }

    fn packed_shard(
        shard_id: u64,
        file_id: u64,
        inner_key_off: usize,
        outer_range: Range<Vec<u8>>,
        rows: &[(&[u8], &[u8])],
        encryption_key: Option<cloud_encryption::EncryptionKey>,
    ) -> (ChangeSet, FileRef, String, Vec<u8>) {
        let rows = rows
            .iter()
            .map(|&(key, value)| (key, 10, value))
            .collect::<Vec<_>>();
        packed_shard_with_versions(
            shard_id,
            file_id,
            inner_key_off,
            outer_range,
            &rows,
            encryption_key,
        )
    }

    fn packed_shard_with_versions(
        shard_id: u64,
        file_id: u64,
        inner_key_off: usize,
        outer_range: Range<Vec<u8>>,
        rows: &[(&[u8], u64, &[u8])],
        encryption_key: Option<cloud_encryption::EncryptionKey>,
    ) -> (ChangeSet, FileRef, String, Vec<u8>) {
        let mut builder = L0Builder::new(
            file_id,
            4096,
            SnapVersion::new(1, 1),
            ChecksumType::Crc32,
            encryption_key.clone(),
        );
        for &(key, version, value) in rows {
            let encoded = Value::encode_buf(0, &[], version, value);
            builder
                .add(
                    WRITE_CF,
                    InnerKey::from_inner_buf(key),
                    &Value::decode(&encoded),
                    None,
                )
                .unwrap();
        }
        let (l0, data) = builder.finish().unwrap();
        let mut change_set = ChangeSet::default();
        change_set.shard_id = shard_id;
        change_set.shard_ver = 1;
        change_set.sequence = 1;
        let snapshot = change_set.mut_snapshot();
        snapshot.base_version = 1;
        snapshot.inner_key_off = inner_key_off as u32;
        snapshot.outer_start = outer_range.start;
        snapshot.outer_end = outer_range.end;
        snapshot.l0_creates.push(l0);
        snapshot.mut_properties().shard_id = shard_id;
        if let Some(encryption_key) = encryption_key {
            snapshot
                .mut_properties()
                .mut_keys()
                .push(ENCRYPTION_KEY.to_owned());
            snapshot
                .mut_properties()
                .mut_values()
                .push(encryption_key.export());
        }

        let object_key = format!("shard-{shard_id}");
        let file_ref = FileRef {
            file_id,
            file_type: FileType::Sst as u32,
            file_abs_path: object_key.clone(),
            ..Default::default()
        };
        (change_set, file_ref, object_key, data.to_vec())
    }

    #[test]
    fn test_reader_uses_requested_snapshot_ts() {
        let keyspace_id = 2;
        let keyspace_prefix = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
        let (shard, file_ref, object_key, data) = packed_shard_with_versions(
            1,
            101,
            keyspace_prefix.len(),
            outer_range(&keyspace_prefix, b"a", b"b"),
            &[(b"a1", 20, b"new"), (b"a1", 10, b"old")],
            None,
        );
        let mut packed = PackedBackup::default();
        packed.keyspace_id = keyspace_id;
        packed.safe_ts = 10;
        packed.backup_ts = 20;
        packed.shards.push(shard);
        packed.content_file_refs.push(file_ref);

        let object_dfs = Arc::new(TrackingObjectDfs {
            runtime: InMemFs::new(),
            objects: HashMap::from([(object_key, data)]),
            tracker: Arc::new(FileLoadTracker::default()),
            read_barrier: None,
            barrier_reads: 0,
        });
        for (snapshot_ts, expected_ts, expected_value) in [
            (None, 20, b"new".as_slice()),
            (Some(20), 20, b"new".as_slice()),
            (Some(15), 15, b"old".as_slice()),
            (Some(10), 10, b"old".as_slice()),
        ] {
            let reader = PackedBackupReader::new(
                &packed,
                object_dfs.clone(),
                MasterKey::new(&[]),
                snapshot_ts,
                PackedReaderConfig::default(),
            )
            .unwrap();
            assert_eq!(reader.read_ts(), expected_ts);

            let mut rows = Vec::new();
            object_dfs
                .get_runtime()
                .block_on(collect_scan(&reader, b"a", b"b", |key, value| {
                    rows.push((key.to_vec(), value.to_vec()));
                    Ok(())
                }))
                .unwrap();
            assert_eq!(rows, vec![(b"a1".to_vec(), expected_value.to_vec())]);
        }

        for snapshot_ts in [9, 21] {
            let error = PackedBackupReader::new(
                &packed,
                object_dfs.clone(),
                MasterKey::new(&[]),
                Some(snapshot_ts),
                PackedReaderConfig::default(),
            )
            .err()
            .expect("out-of-range snapshot timestamp must be rejected");
            assert!(error.to_string().contains(&format!(
                "PiTR ts {snapshot_ts} is out of safe ts 10 and backup ts 20"
            )));
        }
    }

    #[test]
    fn test_scan_stream_preserves_order_and_releases_snapshots() {
        let keyspace_id = 2;
        let keyspace_prefix = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
        let master_key = MasterKey::new(&[7; 32]);
        let encryption_key = master_key.generate_encryption_key();
        let (shard_1, file_1, key_1, data_1) = packed_shard(
            1,
            101,
            keyspace_prefix.len(),
            outer_range(&keyspace_prefix, b"a", b"c"),
            &[(b"a1", b"one"), (b"b2", b"two")],
            Some(encryption_key),
        );
        let (shard_2, file_2, key_2, data_2) = packed_shard(
            2,
            102,
            keyspace_prefix.len(),
            outer_range(&keyspace_prefix, b"c", b"d"),
            &[(b"c3", b"three")],
            None,
        );
        let (shard_3, file_3, key_3, data_3) = packed_shard(
            3,
            103,
            keyspace_prefix.len(),
            outer_range(&keyspace_prefix, b"d", b"e"),
            &[(b"d4", b"four")],
            None,
        );
        let mut packed = PackedBackup::default();
        packed.keyspace_id = keyspace_id;
        packed.backup_ts = 10;
        packed.shards = vec![shard_3, shard_2, shard_1].into();
        packed.content_file_refs = vec![file_1, file_2, file_3].into();

        let tracker = Arc::new(FileLoadTracker::default());
        let object_dfs = Arc::new(TrackingObjectDfs {
            runtime: InMemFs::new(),
            objects: HashMap::from([(key_1, data_1), (key_2, data_2), (key_3, data_3)]),
            tracker: tracker.clone(),
            read_barrier: Some(Arc::new(Barrier::new(2))),
            barrier_reads: 2,
        });
        let reader = PackedBackupReader::new(
            &packed,
            object_dfs.clone(),
            master_key,
            None,
            PackedReaderConfig::default(),
        )
        .unwrap();
        assert_eq!(
            reader.shard_ranges(b"b", b"d5").unwrap(),
            vec![
                b"b".to_vec()..b"c".to_vec(),
                b"c".to_vec()..b"d".to_vec(),
                b"d".to_vec()..b"d5".to_vec(),
            ]
        );
        let boundary = reader.plan_scan_tasks(b"c", b"d").unwrap();
        assert_eq!(boundary.len(), 1);
        assert_eq!(boundary[0].shard_id, 2);
        assert!(reader.shard_ranges(b"e", b"f").is_err());
        let mut first_rows = Vec::new();
        let mut second_rows = Vec::new();
        object_dfs
            .get_runtime()
            .block_on(async {
                tokio::try_join!(
                    collect_scan(&reader, b"a", b"e", |key, value| {
                        first_rows.push((key.to_vec(), value.to_vec()));
                        Ok(())
                    }),
                    collect_scan(&reader, b"a", b"e", |key, value| {
                        second_rows.push((key.to_vec(), value.to_vec()));
                        Ok(())
                    }),
                )
            })
            .unwrap();

        let expected_rows = vec![
            (b"a1".to_vec(), b"one".to_vec()),
            (b"b2".to_vec(), b"two".to_vec()),
            (b"c3".to_vec(), b"three".to_vec()),
            (b"d4".to_vec(), b"four".to_vec()),
        ];
        assert_eq!(first_rows, expected_rows);
        assert_eq!(second_rows, expected_rows);
        assert_eq!(tracker.reads.load(Ordering::SeqCst), 6);
        assert_eq!(tracker.max_live.load(Ordering::SeqCst), 2);
        assert_eq!(tracker.live.load(Ordering::SeqCst), 0);

        // Creating streams does not start reads. A single thread can retain
        // several paused snapshots, and dropping each stream releases its own.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let mut scans: Vec<_> = (0..3)
            .map(|_| reader.scan_range(b"a", b"e").unwrap())
            .collect();
        assert_eq!(tracker.reads.load(Ordering::SeqCst), 6);
        runtime.block_on(async {
            for scan in &mut scans {
                assert!(scan.try_next().await.unwrap().is_some());
            }
            // Yielding to the runtime must not prefetch the next shard.
            tokio::task::yield_now().await;
        });
        assert_eq!(tracker.reads.load(Ordering::SeqCst), 9);
        assert_eq!(tracker.live.load(Ordering::SeqCst), 3);
        drop(scans);
        assert_eq!(tracker.live.load(Ordering::SeqCst), 0);

        let (mut shard, target_ref, target_key, target_data) = packed_shard(
            3,
            201,
            keyspace_prefix.len(),
            outer_range(&keyspace_prefix, b"a", b"c"),
            &[(b"b1", b"one"), (b"b2", b"two")],
            None,
        );
        let (left_file, mut left_ref, _, left_data) = packed_shard(
            3,
            202,
            keyspace_prefix.len(),
            outer_range(&keyspace_prefix, b"a", b"c"),
            &[(b"a1", b"one")],
            None,
        );
        left_ref.file_abs_path = "left-l0".to_owned();
        let left_key = left_ref.file_abs_path.clone();
        shard
            .mut_snapshot()
            .mut_l0_creates()
            .push(left_file.get_snapshot().get_l0_creates()[0].clone());
        shard
            .mut_snapshot()
            .mut_table_creates()
            .push(kvenginepb::TableCreate {
                id: 203,
                level: 3,
                smallest: b"c".to_vec(),
                biggest: b"c9".to_vec(),
                ..Default::default()
            });
        let right_table_ref = FileRef {
            file_id: 203,
            file_type: FileType::Sst as u32,
            file_abs_path: "right-table".to_owned(),
            ..Default::default()
        };
        let mut packed = PackedBackup::default();
        packed.keyspace_id = keyspace_id;
        packed.backup_ts = 10;
        packed.shards.push(shard);
        packed.content_file_refs = vec![target_ref, left_ref, right_table_ref].into();

        let tracker = Arc::new(FileLoadTracker::default());
        let object_dfs = Arc::new(TrackingObjectDfs {
            runtime: InMemFs::new(),
            objects: HashMap::from([(target_key, target_data), (left_key, left_data)]),
            tracker: tracker.clone(),
            read_barrier: None,
            barrier_reads: 0,
        });
        let reader = PackedBackupReader::new(
            &packed,
            object_dfs.clone(),
            MasterKey::new(&[]),
            None,
            PackedReaderConfig::default(),
        )
        .unwrap();
        let mut rows = Vec::new();
        object_dfs
            .get_runtime()
            .block_on(collect_scan(&reader, b"b", b"c", |key, value| {
                rows.push((key.to_vec(), value.to_vec()));
                Ok(())
            }))
            .unwrap();

        assert_eq!(tracker.reads.load(Ordering::SeqCst), 1);
        assert_eq!(tracker.max_live.load(Ordering::SeqCst), 1);
        assert_eq!(tracker.live.load(Ordering::SeqCst), 0);
        assert_eq!(
            rows,
            vec![
                (b"b1".to_vec(), b"one".to_vec()),
                (b"b2".to_vec(), b"two".to_vec()),
            ]
        );
    }

    #[test]
    fn rejects_malformed_manifests_and_scans_without_panicking() {
        assert!(reader_error(&PackedBackup::default()).contains("contains no shards"));

        let mut packed = PackedBackup::default();
        packed.shards.push(ChangeSet::default());
        assert!(reader_error(&packed).contains("has no snapshot"));

        let mut packed = manifest_with_snapshot();
        packed.unpacked = true;
        assert!(reader_error(&packed).contains("unpacked backup metadata is unsupported"));

        let mut packed = manifest_with_snapshot();
        packed.content_file_refs.push(FileRef {
            file_type: u8::MAX as u32 + 1,
            file_id: 42,
            file_abs_path: "object".to_owned(),
            ..Default::default()
        });
        assert!(reader_error(&packed).contains("unknown file type 256 for file 42"));

        let mut packed = manifest_with_snapshot();
        packed.content_file_refs.push(FileRef {
            file_type: FileType::Sst as u32,
            file_id: 43,
            ..Default::default()
        });
        assert!(reader_error(&packed).contains("empty object key for file 43"));

        let dfs = Arc::new(InMemFs::new());
        let reader = PackedBackupReader::new(
            &manifest_covering_range(b"a", b"b"),
            dfs.clone(),
            MasterKey::new(&[]),
            None,
            PackedReaderConfig::default(),
        )
        .unwrap();
        for (start, end) in [
            (&[][..], &[1][..]),
            (&[1][..], &[][..]),
            (&[2][..], &[1][..]),
            (&[1][..], &[1][..]),
        ] {
            let err = dfs
                .get_runtime()
                .block_on(collect_scan(&reader, start, end, |_, _| Ok(())))
                .unwrap_err();
            assert!(
                err.to_string().contains("range keys") || err.to_string().contains("less than")
            );
        }
        let err = dfs
            .get_runtime()
            .block_on(collect_scan(&reader, b"b", b"c", |_, _| Ok(())))
            .unwrap_err();
        assert!(err.to_string().contains("does not cover key range"));
        let err = reader.shard_ranges(b"b", b"c").unwrap_err();
        assert!(err.to_string().contains("does not cover key range"));

        let mut packed = manifest_covering_range(b"a", b"b");
        packed.shards[0].mut_snapshot().l0_creates.push(L0Create {
            id: 99,
            size: 1,
            smallest: b"a".to_vec(),
            biggest: b"b".to_vec(),
            ..Default::default()
        });
        let reader = PackedBackupReader::new(
            &packed,
            dfs.clone(),
            MasterKey::new(&[]),
            None,
            PackedReaderConfig::default(),
        )
        .unwrap();
        let err = dfs
            .get_runtime()
            .block_on(collect_scan(&reader, b"a", b"b", |_, _| Ok(())))
            .unwrap_err();
        assert!(err.to_string().contains("no object key for file 99"));
    }

    #[test]
    fn test_reader_uses_configured_strict_file_memory_quota() {
        let config = PackedReaderConfig {
            strict_file_memory_quota: AbsoluteOrPercentSize::Abs(ReadableSize::mb(16)),
            strict_file_memory_quota_wait_timeout: ReadableDuration::millis(1234),
        };
        let reader = PackedBackupReader::new(
            &manifest_covering_range(b"a", b"b"),
            Arc::new(InMemFs::new()),
            MasterKey::new(&[]),
            None,
            config,
        )
        .unwrap();

        assert_eq!(reader.strict_file_memory_quota.capacity(), 16 * 1024 * 1024);
        assert_eq!(
            reader.strict_file_memory_quota_wait_timeout,
            Duration::from_millis(1234)
        );
    }
}
