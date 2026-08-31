// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Read-only access to one CSE packed backup.
//!
//! The reader exposes visible raw key-value pairs for one inner key range.
//! Format parsing, file lookup, decompression, checksums, and MVCC visibility
//! remain owned by `kvengine`.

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
use kvengine::{
    ShardMeta, SnapAccess, WRITE_CF,
    context::{IaCtx, PrepareType, SnapCtx, new_meta_file_cache},
    dfs::{self, Dfs, FileType, Options},
    table::{
        columnar::ColumnarMetaCache,
        fts::{FtsCache, FtsDeltaCache},
        sstable::BlockCache,
    },
    txn_chunk_manager::{TxnChunkManager, TxnChunkManagerConfig, with_pool_size},
};
use kvenginepb::PackedBackup;
use tikv_util::worker_pool::WorkerPool;
use txn_types::TimeStamp;

use crate::error::{Error, Result};

/// Default maximum number of packed shards scanned concurrently.
pub const DEFAULT_PACKED_SCAN_CONCURRENCY: usize = 4;

const PACKED_SCAN_BATCH_TARGET_BYTES: usize = 256 * 1024;
const PACKED_SCAN_OUTPUT_CHANNEL_CAPACITY: usize = 1;

/// A read-only view of the snapshot described by one packed backup manifest.
#[derive(Clone)]
pub struct PackedBackupReader {
    keyspace_id: u32,
    read_ts: TimeStamp,
    keyspace_prefix: Vec<u8>,
    io: Arc<PackedContentDfs>,
    shard_metas: Arc<[ShardMeta]>,
    observation: Arc<PackedReaderObservation>,
}

#[path = "packed_reader_observability.rs"]
mod observability;

use observability::{PackedReaderObservation, record_content_read};

impl PackedBackupReader {
    /// Construct a reader from an already decoded manifest and the object
    /// store that contains every `content_file_refs` object. The legacy master
    /// key is used only for shards carrying the legacy exported-key property;
    /// CMEK shards resolve their keys from the manifest metadata.
    pub fn new(
        packed: &PackedBackup,
        object_dfs: Arc<dyn Dfs>,
        legacy_master_key: MasterKey,
    ) -> Result<Self> {
        if packed.shards.is_empty() {
            return Err(invalid_data("packed backup contains no shards"));
        }
        if packed.unpacked {
            return Err(invalid_data(
                "unpacked backup metadata is unsupported by the packed reader",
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
        let keyspace_id = packed.keyspace_id;
        Ok(Self {
            keyspace_id,
            read_ts: TimeStamp::new(packed.backup_ts),
            keyspace_prefix: ApiV2::get_keyspace_prefix_by_id(keyspace_id),
            io: Arc::new(PackedContentDfs::new(
                object_dfs,
                file_keys,
                legacy_master_key,
            )),
            shard_metas: shard_metas.into(),
            observation: Arc::new(PackedReaderObservation::new(packed)),
        })
    }

    /// Return the fixed MVCC timestamp from the packed backup manifest.
    pub fn read_ts(&self) -> u64 {
        self.read_ts.into_inner()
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
        for (shard_index, meta) in self.shard_metas.iter().enumerate() {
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
                shard_index,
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

    async fn execute_scan_task(
        &self,
        task: PackedScanTask,
        output: tokio::sync::mpsc::Sender<PackedScanBatch>,
    ) -> Result<()> {
        let meta = &self.shard_metas[task.shard_index];
        let mut shard_observation = self.observation.start_shard(meta);

        let change_set = meta.to_change_set_with_sst_range_hint(&task.start, &task.end);
        shard_observation.record_retained_ssts(&change_set);

        // Snapshot creation belongs to task execution rather than planning.
        // The pool therefore bounds live SnapAccess instances by concurrency.
        let tag = format!("packed_dumper_{}", meta.tag());
        shard_observation.start_phase();
        let snap = SnapAccess::from_change_set(&tag, &self.io.snapshot_context(), change_set, true)
            .await
            .map_err(|source| invalid_data(format!("load packed shard {}: {source}", meta.id)))?;
        shard_observation.finish_snapshot();

        let mut iter = snap
            .new_iterator_async(
                WRITE_CF,
                false,
                false,
                Some(self.read_ts.into_inner()),
                false,
            )
            .await;
        let mut batch = PackedScanBatch::default();
        let mut key_buffer = Vec::new();
        shard_observation.start_phase();
        iter.seek_async(&task.start).await;
        while iter.valid() && iter.key() < task.end.as_ref() {
            key_buffer.clear();
            key_buffer.extend_from_slice(iter.key());
            let value = iter.val();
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
                batch.push(inner_key, value);
                if batch.memory_bytes() >= PACKED_SCAN_BATCH_TARGET_BYTES {
                    output
                        .send(mem::take(&mut batch))
                        .await
                        .map_err(|_| Error::Dropped)?;
                }
            }
            iter.next_async().await;
        }
        if !batch.is_empty() {
            output.send(batch).await.map_err(|_| Error::Dropped)?;
        }
        shard_observation.finish_iterate();
        shard_observation.record();
        Ok(())
    }
}

struct PackedScanTask {
    shard_index: usize,
    start: Bytes,
    end: Bytes,
}

/// A reusable execution pool shared by all scans of one packed-reader service.
///
/// The pool owns the total scan concurrency. A task does not create its
/// [`SnapAccess`] until it acquires one of the pool's execution slots.
#[derive(Clone)]
pub struct PackedScanPool {
    inner: Arc<PackedScanPoolInner>,
}

struct PackedScanPoolInner {
    concurrency: usize,
    workers: WorkerPool,
    slots: Arc<tokio::sync::Semaphore>,
}

impl PackedScanPool {
    /// Create a scan pool with the given total concurrency.
    pub fn new(concurrency: usize) -> Result<Self> {
        if concurrency == 0 {
            return Err(invalid_data(
                "packed scan concurrency must be greater than zero",
            ));
        }
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(concurrency)
            .thread_name("packed-scan")
            .enable_all()
            .build()
            .map_err(|source| Error::Other(Box::new(source)))?;
        Ok(Self {
            inner: Arc::new(PackedScanPoolInner {
                concurrency,
                workers: WorkerPool::from(runtime),
                slots: Arc::new(tokio::sync::Semaphore::new(concurrency)),
            }),
        })
    }

    /// Start an ordered scan of `[start_inner, end_inner)`. Keys in returned
    /// batches omit the API V2 keyspace prefix.
    pub fn scan_range(
        &self,
        reader: &PackedBackupReader,
        start_inner: &[u8],
        end_inner: &[u8],
    ) -> Result<PackedScan> {
        let tasks = reader.plan_scan_tasks(start_inner, end_inner)?;
        let (output, receiver) = tokio::sync::mpsc::channel(PACKED_SCAN_OUTPUT_CHANNEL_CAPACITY);
        let (cancel, cancel_receiver) = tokio::sync::oneshot::channel();
        let pool = self.clone();
        let reader = reader.clone();
        let coordinator = self.inner.workers.spawn(async move {
            let result = pool
                .scan_tasks(reader, tasks, &output, cancel_receiver)
                .await;
            let _ = output.send(PackedScanEvent::Finished(result)).await;
        });
        Ok(PackedScan {
            receiver,
            cancel: Some(cancel),
            coordinator: Some(coordinator),
            finished: false,
        })
    }

    fn concurrency(&self) -> usize {
        self.inner.concurrency
    }

    async fn scan_tasks(
        &self,
        reader: PackedBackupReader,
        mut tasks: VecDeque<PackedScanTask>,
        output: &tokio::sync::mpsc::Sender<PackedScanEvent>,
        mut cancel: tokio::sync::oneshot::Receiver<()>,
    ) -> Result<()> {
        let mut running = VecDeque::with_capacity(self.concurrency().min(tasks.len()));
        while running.len() < self.concurrency() {
            let Some(task) = tasks.pop_front() else {
                break;
            };
            running.push_back(self.start_task(reader.clone(), task));
        }

        while let Some(mut current) = running.pop_front() {
            let forward_result = tokio::select! {
                result = current.forward_all(output) => Some(result),
                _ = &mut cancel => None,
            };
            match forward_result {
                Some(Ok(())) => {}
                Some(Err(error)) => {
                    Self::cancel_all(current, &mut running).await;
                    return Err(error);
                }
                None => {
                    Self::cancel_all(current, &mut running).await;
                    return Err(Error::Dropped);
                }
            }
            if let Err(error) = current.finish().await {
                Self::cancel_running(&mut running).await;
                return Err(error);
            }
            if let Some(task) = tasks.pop_front() {
                running.push_back(self.start_task(reader.clone(), task));
            }
        }
        Ok(())
    }

    fn start_task(
        &self,
        reader: PackedBackupReader,
        task: PackedScanTask,
    ) -> RunningPackedScanTask {
        let (output, receiver) = tokio::sync::mpsc::channel(PACKED_SCAN_OUTPUT_CHANNEL_CAPACITY);
        let slots = self.inner.slots.clone();
        let worker = self.inner.workers.spawn(async move {
            let _slot = slots.acquire_owned().await.map_err(|_| Error::Dropped)?;
            reader.execute_scan_task(task, output).await
        });
        RunningPackedScanTask {
            receiver,
            worker: Some(worker),
        }
    }

    async fn cancel_all(
        mut current: RunningPackedScanTask,
        running: &mut VecDeque<RunningPackedScanTask>,
    ) {
        current.abort();
        for task in running.iter_mut() {
            task.abort();
        }
        current.wait().await;
        while let Some(task) = running.pop_front() {
            task.wait().await;
        }
    }

    async fn cancel_running(running: &mut VecDeque<RunningPackedScanTask>) {
        for task in running.iter_mut() {
            task.abort();
        }
        while let Some(task) = running.pop_front() {
            task.wait().await;
        }
    }
}

enum PackedScanEvent {
    Batch(PackedScanBatch),
    Finished(Result<()>),
}

/// An ordered stream of packed raw-KV batches.
pub struct PackedScan {
    receiver: tokio::sync::mpsc::Receiver<PackedScanEvent>,
    cancel: Option<tokio::sync::oneshot::Sender<()>>,
    coordinator: Option<tokio::task::JoinHandle<()>>,
    finished: bool,
}

impl PackedScan {
    /// Return the next raw-KV batch, or `None` after a successful scan.
    pub async fn next_batch(&mut self) -> Result<Option<PackedScanBatch>> {
        if self.finished {
            return Ok(None);
        }
        match self.receiver.recv().await {
            Some(PackedScanEvent::Batch(batch)) => Ok(Some(batch)),
            Some(PackedScanEvent::Finished(result)) => {
                self.finished = true;
                self.cancel.take();
                self.wait_for_coordinator().await?;
                result.map(|_| None)
            }
            None => {
                self.finished = true;
                self.cancel.take();
                self.wait_for_coordinator().await?;
                Err(Error::Dropped)
            }
        }
    }

    /// Cancel this scan and wait until its coordinator has stopped.
    pub async fn cancel(mut self) {
        self.receiver.close();
        if let Some(cancel) = self.cancel.take() {
            let _ = cancel.send(());
        }
        let _ = self.wait_for_coordinator().await;
        self.finished = true;
    }

    async fn wait_for_coordinator(&mut self) -> Result<()> {
        let Some(coordinator) = self.coordinator.take() else {
            return Ok(());
        };
        coordinator
            .await
            .map_err(|source| Error::Other(Box::new(source)))
    }
}

impl Drop for PackedScan {
    fn drop(&mut self) {
        self.receiver.close();
        if let Some(cancel) = self.cancel.take() {
            let _ = cancel.send(());
        }
    }
}

struct RunningPackedScanTask {
    receiver: tokio::sync::mpsc::Receiver<PackedScanBatch>,
    worker: Option<tokio::task::JoinHandle<Result<()>>>,
}

impl RunningPackedScanTask {
    async fn forward_all(
        &mut self,
        output: &tokio::sync::mpsc::Sender<PackedScanEvent>,
    ) -> Result<()> {
        while let Some(batch) = self.receiver.recv().await {
            output
                .send(PackedScanEvent::Batch(batch))
                .await
                .map_err(|_| Error::Dropped)?;
        }
        Ok(())
    }

    async fn finish(mut self) -> Result<()> {
        let worker = self.worker.take().expect("packed scan worker is missing");
        worker
            .await
            .map_err(|source| Error::Other(Box::new(source)))?
    }

    fn abort(&mut self) {
        if let Some(worker) = &self.worker {
            worker.abort();
        }
    }

    async fn wait(mut self) {
        if let Some(worker) = self.worker.take() {
            let _ = worker.await;
        }
    }
}

impl Drop for RunningPackedScanTask {
    fn drop(&mut self) {
        if let Some(worker) = &self.worker {
            worker.abort();
        }
    }
}

/// A contiguous batch of visible raw key-value pairs.
#[derive(Default)]
pub struct PackedScanBatch {
    data: Vec<u8>,
    rows: Vec<PackedScanRow>,
}

impl PackedScanBatch {
    fn push(&mut self, key: &[u8], value: &[u8]) {
        let key_start = self.data.len();
        self.data.extend_from_slice(key);
        let key_end = self.data.len();
        self.data.extend_from_slice(value);
        let value_end = self.data.len();
        self.rows.push(PackedScanRow {
            key: key_start..key_end,
            value: key_end..value_end,
        });
    }

    fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    fn memory_bytes(&self) -> usize {
        self.data.len() + self.rows.len() * mem::size_of::<PackedScanRow>()
    }

    /// Visit every key-value pair in scan order.
    pub fn for_each<F>(&self, mut emit: F) -> io::Result<()>
    where
        F: FnMut(&[u8], &[u8]) -> io::Result<()>,
    {
        for row in &self.rows {
            emit(&self.data[row.key.clone()], &self.data[row.value.clone()])?;
        }
        Ok(())
    }
}

struct PackedScanRow {
    key: Range<usize>,
    value: Range<usize>,
}

struct PackedContentDfs {
    object_dfs: Arc<dyn Dfs>,
    file_keys: HashMap<(u64, FileType), String>,
    txn_chunk_manager: OnceLock<TxnChunkManager>,
    legacy_master_key: MasterKey,
    encryption_key_manager: Arc<EncryptionKeyManager>,
}

impl PackedContentDfs {
    fn new(
        object_dfs: Arc<dyn Dfs>,
        file_keys: HashMap<(u64, FileType), String>,
        legacy_master_key: MasterKey,
    ) -> Self {
        Self {
            object_dfs,
            file_keys,
            txn_chunk_manager: OnceLock::new(),
            legacy_master_key,
            encryption_key_manager: Arc::new(EncryptionKeyManager::new()),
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

    fn snapshot_context(self: &Arc<Self>) -> SnapCtx {
        let dfs: Arc<dyn Dfs> = self.clone();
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
            schema_files: None,
            txn_chunk_manager,
            ia_ctx: IaCtx::disabled(&Default::default()),
            prepare_type: PrepareType::SstOnly,
            read_columnar: false,
            meta_file_cache: new_meta_file_cache(0),
            columnar_meta_cache: ColumnarMetaCache::default(),
            encryption_key_manager: self.encryption_key_manager.clone(),
            strict_file_memory_quota: Arc::new(tikv_util::memory::MemoryQuota::new(usize::MAX)),
            strict_file_memory_quota_wait_timeout: Duration::from_secs(2),
        }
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
    use tokio::sync::Barrier;

    use super::*;
    use crate::metrics::{
        NATIVE_BR_PACKED_READER_EMITTED_KV_BYTES_TOTAL, NATIVE_BR_PACKED_READER_EMITTED_KV_TOTAL,
        NATIVE_BR_PACKED_READER_PHASE_DURATION_SECONDS,
        NATIVE_BR_PACKED_READER_SCANNED_SHARDS_TOTAL, NATIVE_BR_PACKED_READER_SSTS_TOTAL,
    };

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
        match PackedBackupReader::new(packed, Arc::new(InMemFs::new()), MasterKey::new(&[])) {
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
        pool: &PackedScanPool,
        reader: &PackedBackupReader,
        start: &[u8],
        end: &[u8],
        mut emit: F,
    ) -> Result<()>
    where
        F: FnMut(&[u8], &[u8]) -> io::Result<()>,
    {
        let mut scan = pool.scan_range(reader, start, end)?;
        while let Some(batch) = scan.next_batch().await? {
            batch
                .for_each(&mut emit)
                .map_err(|source| Error::Other(Box::new(source)))?;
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
        let mut builder = L0Builder::new(
            file_id,
            4096,
            SnapVersion::new(1, 1),
            ChecksumType::Crc32,
            encryption_key.clone(),
        );
        for &(key, value) in rows {
            let encoded = Value::encode_buf(0, &[], 10, value);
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
    fn scan_pool_preserves_order_and_bounds_live_snapshots() {
        let scanned_shards_before = NATIVE_BR_PACKED_READER_SCANNED_SHARDS_TOTAL.get();
        let emitted_kv_before = NATIVE_BR_PACKED_READER_EMITTED_KV_TOTAL.get();
        let emitted_kv_bytes_before = NATIVE_BR_PACKED_READER_EMITTED_KV_BYTES_TOTAL.get();
        let candidate_ssts_before = NATIVE_BR_PACKED_READER_SSTS_TOTAL
            .with_label_values(&["candidate"])
            .get();
        let snapshot_observations_before = NATIVE_BR_PACKED_READER_PHASE_DURATION_SECONDS
            .with_label_values(&["snapshot"])
            .get_sample_count();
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
        let reader = PackedBackupReader::new(&packed, object_dfs.clone(), master_key).unwrap();
        let pool = PackedScanPool::new(2).unwrap();
        let mut first_rows = Vec::new();
        let mut second_rows = Vec::new();
        object_dfs
            .get_runtime()
            .block_on(async {
                tokio::try_join!(
                    collect_scan(&pool, &reader, b"a", b"e", |key, value| {
                        first_rows.push((key.to_vec(), value.to_vec()));
                        Ok(())
                    }),
                    collect_scan(&pool, &reader, b"a", b"e", |key, value| {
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
        let reader =
            PackedBackupReader::new(&packed, object_dfs.clone(), MasterKey::new(&[])).unwrap();
        let mut rows = Vec::new();
        object_dfs
            .get_runtime()
            .block_on(collect_scan(&pool, &reader, b"b", b"c", |key, value| {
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
        assert_eq!(
            NATIVE_BR_PACKED_READER_SCANNED_SHARDS_TOTAL.get(),
            scanned_shards_before + 7
        );
        assert_eq!(
            NATIVE_BR_PACKED_READER_EMITTED_KV_TOTAL.get(),
            emitted_kv_before + 10
        );
        assert_eq!(
            NATIVE_BR_PACKED_READER_EMITTED_KV_BYTES_TOTAL.get(),
            emitted_kv_bytes_before + 56
        );
        assert_eq!(
            NATIVE_BR_PACKED_READER_SSTS_TOTAL
                .with_label_values(&["candidate"])
                .get(),
            candidate_ssts_before + 9
        );
        assert_eq!(
            NATIVE_BR_PACKED_READER_PHASE_DURATION_SECONDS
                .with_label_values(&["snapshot"])
                .get_sample_count(),
            snapshot_observations_before + 7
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
        )
        .unwrap();
        let pool = PackedScanPool::new(DEFAULT_PACKED_SCAN_CONCURRENCY).unwrap();
        for (start, end) in [
            (&[][..], &[1][..]),
            (&[1][..], &[][..]),
            (&[2][..], &[1][..]),
            (&[1][..], &[1][..]),
        ] {
            let err = dfs
                .get_runtime()
                .block_on(collect_scan(&pool, &reader, start, end, |_, _| Ok(())))
                .unwrap_err();
            assert!(
                err.to_string().contains("range keys") || err.to_string().contains("less than")
            );
        }
        let err = dfs
            .get_runtime()
            .block_on(collect_scan(&pool, &reader, b"b", b"c", |_, _| Ok(())))
            .unwrap_err();
        assert!(err.to_string().contains("does not cover key range"));

        let err = match PackedScanPool::new(0) {
            Ok(_) => panic!("zero scan concurrency was accepted"),
            Err(error) => error,
        };
        assert!(
            err.to_string()
                .contains("concurrency must be greater than zero")
        );

        let mut packed = manifest_covering_range(b"a", b"b");
        packed.shards[0].mut_snapshot().l0_creates.push(L0Create {
            id: 99,
            size: 1,
            ..Default::default()
        });
        let reader = PackedBackupReader::new(&packed, dfs.clone(), MasterKey::new(&[])).unwrap();
        let err = dfs
            .get_runtime()
            .block_on(collect_scan(&pool, &reader, b"a", b"b", |_, _| Ok(())))
            .unwrap_err();
        assert!(err.to_string().contains("no object key for file 99"));
    }
}
