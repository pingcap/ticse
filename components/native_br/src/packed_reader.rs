// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Read-only access to one CSE packed backup.
//!
//! The reader exposes visible raw key-value pairs for one inner key range.
//! Format parsing, file lookup, decompression, checksums, and MVCC visibility
//! remain owned by `kvengine`.

use std::{
    collections::HashMap,
    io,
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
use tikv_util::time::Instant;
use txn_types::TimeStamp;

use crate::error::{Error, Result};

/// A read-only view of the snapshot described by one packed backup manifest.
#[derive(Clone)]
pub struct PackedBackupReader {
    keyspace_id: u32,
    read_ts: TimeStamp,
    keyspace_prefix: Vec<u8>,
    io: Arc<PackedContentDfs>,
    shard_metas: Vec<ShardMeta>,
}

#[path = "packed_reader_observability.rs"]
mod observability;

use observability::{PackedContentReadObservation, PackedContentReadStats, PackedShardObservation};
pub use observability::{PackedScanStage, PackedScanStats};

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
            shard_metas,
        })
    }

    /// Return the fixed MVCC timestamp from the packed backup manifest.
    pub fn read_ts(&self) -> u64 {
        self.read_ts.into_inner()
    }

    /// Stream visible raw key-value pairs in `[start_inner, end_inner)`. Range
    /// keys and keys passed to `emit` omit the API V2 keyspace prefix. The
    /// returned statistics describe successful work for this serial scan.
    pub async fn scan_range<F>(
        &self,
        start_inner: &[u8],
        end_inner: &[u8],
        emit: F,
    ) -> Result<PackedScanStats>
    where
        F: FnMut(&[u8], &[u8]) -> io::Result<()>,
    {
        let mut stats = PackedScanStats::default();
        self.scan_range_observed(start_inner, end_inner, &mut stats, emit, |_, _, _| {})
            .await?;
        Ok(stats)
    }

    /// Stream a range and report coarse shard-local stages to `observe`.
    /// `stats` is updated on both success and failure so callers can retain
    /// partial work without parsing human-readable diagnostics. Successful
    /// per-shard operations remain unlogged by this reader.
    pub async fn scan_range_observed<F, O>(
        &self,
        start_inner: &[u8],
        end_inner: &[u8],
        stats: &mut PackedScanStats,
        mut emit: F,
        mut observe: O,
    ) -> Result<()>
    where
        F: FnMut(&[u8], &[u8]) -> io::Result<()>,
        O: FnMut(PackedScanStage, u64, u64),
    {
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
        let content_reads_before = self.io.content_read_stats();
        let result = self
            .for_each_visible_kv(
                &start,
                &end,
                |key, value| {
                    let inner_key = key
                        .strip_prefix(self.keyspace_prefix.as_slice())
                        .ok_or_else(|| {
                            io::Error::new(
                                io::ErrorKind::InvalidData,
                                format!(
                                    "packed row key {key:x?} is outside keyspace {}",
                                    self.keyspace_id
                                ),
                            )
                        })?;
                    emit(inner_key, value)
                },
                stats,
                &mut observe,
            )
            .await;
        let content_reads_after = self.io.content_read_stats();
        stats.record_content_reads(content_reads_before, content_reads_after);
        result
    }

    async fn for_each_visible_kv<F, O>(
        &self,
        start: &[u8],
        end: &[u8],
        mut emit: F,
        stats: &mut PackedScanStats,
        observe: &mut O,
    ) -> Result<()>
    where
        F: FnMut(&[u8], &[u8]) -> io::Result<()>,
        O: FnMut(PackedScanStage, u64, u64),
    {
        let scan_started = Instant::now();
        let mut covered_until = start.to_vec();
        // Keep each snapshot in this scope so one shard's files are dropped
        // before the next shard is loaded.
        for meta in &self.shard_metas {
            if covered_until.as_slice() == end {
                break;
            }
            let shard_start = meta.range.outer_start.chunk();
            let shard_end = meta.range.outer_end.chunk();
            if shard_end <= covered_until.as_slice() {
                continue;
            }
            if shard_start > covered_until.as_slice() {
                return Err(invalid_data(format!(
                    "packed backup does not cover key range [{:x?},{:x?})",
                    covered_until, shard_start
                )));
            }
            let range_end = end.min(shard_end);

            {
                let mut shard_observation =
                    PackedShardObservation::new(meta, self.io.content_read_stats());

                observe(PackedScanStage::RangeFilter, meta.id, meta.ver);
                shard_observation.start_stage();
                let candidate_change_set = meta.to_change_set();
                let change_set = meta.to_change_set_with_sst_range_hint(&covered_until, range_end);
                shard_observation.finish_range_filter(&candidate_change_set, &change_set);

                let tag = format!("packed_dumper_{}", meta.tag());
                observe(PackedScanStage::LoadSnapshot, meta.id, meta.ver);
                shard_observation.start_stage();
                let snap_result = SnapAccess::from_change_set(
                    &tag,
                    &self.io.snapshot_context(),
                    change_set,
                    true,
                )
                .await;
                shard_observation.finish_snapshot_load();
                let snap = match snap_result {
                    Ok(snap) => snap,
                    Err(source) => {
                        let err = invalid_data(format!("load packed shard {}: {source}", meta.id));
                        shard_observation.fail(
                            stats,
                            "load_snapshot",
                            self.io.content_read_stats(),
                            &err,
                        );
                        return Err(err);
                    }
                };

                observe(PackedScanStage::InitIterator, meta.id, meta.ver);
                shard_observation.start_stage();
                let mut iter = snap
                    .new_iterator_async(
                        WRITE_CF,
                        false,
                        false,
                        Some(self.read_ts.into_inner()),
                        false,
                    )
                    .await;
                shard_observation.finish_iterator_init();

                let mut key_buffer = Vec::new();
                observe(PackedScanStage::IterateEmit, meta.id, meta.ver);
                shard_observation.start_stage();
                iter.seek_async(&covered_until).await;
                while iter.valid() && iter.key() < range_end {
                    key_buffer.clear();
                    key_buffer.extend_from_slice(iter.key());
                    let value = iter.val();
                    if !value.is_empty() {
                        if let Err(source) = emit(&key_buffer, value) {
                            let err = Error::Other(Box::new(source));
                            shard_observation.finish_iterate_emit();
                            shard_observation.fail(
                                stats,
                                "emit",
                                self.io.content_read_stats(),
                                &err,
                            );
                            return Err(err);
                        }
                        shard_observation.record_row(
                            stats,
                            &scan_started,
                            key_buffer.len().saturating_sub(self.keyspace_prefix.len()),
                            value.len(),
                        );
                    }
                    iter.next_async().await;
                }
                shard_observation.finish_iterate_emit();
                shard_observation.finish(stats, self.io.content_read_stats());
                covered_until.clear();
                covered_until.extend_from_slice(range_end);
            }
        }
        if covered_until.as_slice() == end {
            return Ok(());
        }
        Err(invalid_data(format!(
            "packed backup does not cover key range [{:x?},{end:x?})",
            covered_until
        )))
    }
}

struct PackedContentDfs {
    object_dfs: Arc<dyn Dfs>,
    file_keys: HashMap<(u64, FileType), String>,
    txn_chunk_manager: OnceLock<TxnChunkManager>,
    legacy_master_key: MasterKey,
    encryption_key_manager: Arc<EncryptionKeyManager>,
    observation: PackedContentReadObservation,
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
            observation: PackedContentReadObservation::new(),
        }
    }

    fn content_read_stats(&self) -> PackedContentReadStats {
        self.observation.snapshot()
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
        self.observation.read(file_id, file_type, read).await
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

    use super::*;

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
            self.tracker.reads.fetch_add(1, Ordering::SeqCst);
            let live = self.tracker.live.fetch_add(1, Ordering::SeqCst) + 1;
            self.tracker.max_live.fetch_max(live, Ordering::SeqCst);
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
    fn scan_range_loads_only_overlapping_files_and_releases_each_shard() {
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
        let mut packed = PackedBackup::default();
        packed.keyspace_id = keyspace_id;
        packed.backup_ts = 10;
        packed.shards = vec![shard_2, shard_1].into();
        packed.content_file_refs = vec![file_1, file_2].into();

        let tracker = Arc::new(FileLoadTracker::default());
        let object_dfs = Arc::new(TrackingObjectDfs {
            runtime: InMemFs::new(),
            objects: HashMap::from([(key_1, data_1), (key_2, data_2)]),
            tracker: tracker.clone(),
        });
        let reader = PackedBackupReader::new(&packed, object_dfs.clone(), master_key).unwrap();
        let mut rows = Vec::new();
        let mut stages = Vec::new();
        let mut stats = PackedScanStats::default();
        object_dfs
            .get_runtime()
            .block_on(reader.scan_range_observed(
                b"a",
                b"d",
                &mut stats,
                |key, value| {
                    rows.push((key.to_vec(), value.to_vec()));
                    Ok(())
                },
                |stage, shard_id, _| stages.push((stage, shard_id)),
            ))
            .unwrap();

        assert_eq!(
            rows,
            vec![
                (b"a1".to_vec(), b"one".to_vec()),
                (b"b2".to_vec(), b"two".to_vec()),
                (b"c3".to_vec(), b"three".to_vec()),
            ]
        );
        assert_eq!(tracker.reads.load(Ordering::SeqCst), 2);
        assert_eq!(tracker.max_live.load(Ordering::SeqCst), 1);
        assert_eq!(tracker.live.load(Ordering::SeqCst), 0);
        assert_eq!(stats.shards_scanned, 2);
        assert_eq!(stats.rows, 3);
        assert_eq!(stats.raw_kv_bytes(), 17);
        assert_eq!(stats.l0_candidates, 2);
        assert_eq!(stats.l0_retained, 2);
        assert_eq!(
            stats.sst_candidate_bytes_hint,
            stats.sst_retained_bytes_hint
        );
        assert!(stats.sst_retained_bytes_hint > 0);
        assert_eq!(stats.content_read_attempts, 2);
        assert_eq!(stats.content_reads, 2);
        assert_eq!(stats.content_read_failures, 0);
        assert_eq!(stats.slow_content_reads, 0);
        assert!(stats.first_row_latency.is_some());
        assert_eq!(
            stages,
            vec![
                (PackedScanStage::RangeFilter, 1),
                (PackedScanStage::LoadSnapshot, 1),
                (PackedScanStage::InitIterator, 1),
                (PackedScanStage::IterateEmit, 1),
                (PackedScanStage::RangeFilter, 2),
                (PackedScanStage::LoadSnapshot, 2),
                (PackedScanStage::InitIterator, 2),
                (PackedScanStage::IterateEmit, 2),
            ]
        );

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
        });
        let reader =
            PackedBackupReader::new(&packed, object_dfs.clone(), MasterKey::new(&[])).unwrap();
        let mut rows = Vec::new();
        let stats = object_dfs
            .get_runtime()
            .block_on(reader.scan_range(b"b", b"c", |key, value| {
                rows.push((key.to_vec(), value.to_vec()));
                Ok(())
            }))
            .unwrap();

        assert_eq!(tracker.reads.load(Ordering::SeqCst), 1);
        assert_eq!(tracker.max_live.load(Ordering::SeqCst), 1);
        assert_eq!(tracker.live.load(Ordering::SeqCst), 0);
        assert_eq!(stats.shards_scanned, 1);
        assert_eq!(stats.rows, 2);
        assert_eq!(stats.raw_kv_bytes(), 10);
        assert_eq!(stats.l0_candidates, 2);
        assert_eq!(stats.l0_retained, 1);
        assert_eq!(stats.ln_candidates, 1);
        assert_eq!(stats.ln_retained, 0);
        assert_eq!(stats.sst_pruned(), 2);
        assert!(stats.sst_candidate_bytes_hint > stats.sst_retained_bytes_hint);
        assert_eq!(stats.content_read_attempts, 1);
        assert_eq!(stats.content_reads, 1);
        assert_eq!(stats.content_read_failures, 0);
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
                .block_on(reader.scan_range(start, end, |_, _| Ok(())))
                .unwrap_err();
            assert!(
                err.to_string().contains("range keys") || err.to_string().contains("less than")
            );
        }
        let err = dfs
            .get_runtime()
            .block_on(reader.scan_range(b"b", b"c", |_, _| Ok(())))
            .unwrap_err();
        assert!(err.to_string().contains("does not cover key range"));

        let mut packed = manifest_covering_range(b"a", b"b");
        packed.shards[0].mut_snapshot().l0_creates.push(L0Create {
            id: 99,
            size: 1,
            ..Default::default()
        });
        let reader = PackedBackupReader::new(&packed, dfs.clone(), MasterKey::new(&[])).unwrap();
        let err = dfs
            .get_runtime()
            .block_on(reader.scan_range(b"a", b"b", |_, _| Ok(())))
            .unwrap_err();
        assert!(err.to_string().contains("no object key for file 99"));
    }
}
