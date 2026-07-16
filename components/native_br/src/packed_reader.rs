// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Read-only access to one CSE packed backup.
//!
//! The reader deliberately exposes schema metadata and visible encoded TiDB
//! rows. Format parsing, file lookup, decompression, checksums, and MVCC
//! visibility remain owned by `kvengine`; consumers can decode the TiDB row
//! representation with the codec from their own TiDB revision.

use std::{
    collections::HashMap,
    io,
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
use schema::schema::{DbInfo, STATE_PUBLIC, TableInfo};
use serde_json::Value;
use tidb_query_datatype::codec::table::encode_row_key_prefix;
use tikv_util::codec::{
    bytes::{decode_bytes, encode_bytes},
    number::NumberEncoder,
};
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

/// Original TiDB schema JSON grouped by database.
///
/// Keeping the metadata as JSON values preserves fields that CSE does not
/// interpret but that Dumpling needs when reconstructing `SHOW CREATE` output.
pub struct PackedDatabaseSchema {
    /// The database metadata value stored by TiDB.
    pub database: Value,
    /// Public table metadata values stored under this database.
    pub tables: Vec<Value>,
}

impl PackedBackupReader {
    /// Construct a reader from an already decoded manifest and the object
    /// store that contains every `content_file_refs` object.
    pub fn new(packed: &PackedBackup, object_dfs: Arc<dyn Dfs>) -> Result<Self> {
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
            io: Arc::new(PackedContentDfs::new(object_dfs, file_keys)),
            shard_metas,
        })
    }

    /// Return the fixed MVCC timestamp from the packed backup manifest.
    pub fn read_ts(&self) -> u64 {
        self.read_ts.into_inner()
    }

    /// Load every public database and table visible at the backup timestamp.
    pub async fn load_schema(&self) -> Result<Vec<PackedDatabaseSchema>> {
        const M_DBS: &[u8] = b"mDBs";

        let mut start = self.keyspace_prefix.clone();
        start.extend_from_slice(M_DBS);
        let end = prefix_next(&start)
            .ok_or_else(|| invalid_data("TiDB database metadata range has no finite end"))?;
        let database_pairs = self.collect_visible_kvs(&start, &end).await?;
        let mut databases = Vec::with_capacity(database_pairs.len());
        for (key, value) in database_pairs {
            let database_info: DbInfo = serde_json::from_slice(&value).map_err(|err| {
                invalid_data(format!("decode database schema at key {key:x?}: {err}"))
            })?;
            if database_info.state != STATE_PUBLIC {
                continue;
            }

            let database = serde_json::from_slice(&value).map_err(|err| {
                invalid_data(format!("preserve database schema at key {key:x?}: {err}"))
            })?;
            let table_start = database_tables_start_key(&self.keyspace_prefix, database_info.id)?;
            let table_end = prefix_next(&table_start).ok_or_else(|| {
                invalid_data(format!(
                    "TiDB table metadata range for database {} has no finite end",
                    database_info.id
                ))
            })?;
            let prefix_len = table_start.len();
            let table_pairs = self.collect_visible_kvs(&table_start, &table_end).await?;
            let mut tables = Vec::new();
            for (table_key, table_value) in table_pairs {
                let Some(encoded_field) = table_key.get(prefix_len..) else {
                    return Err(invalid_data(format!(
                        "table metadata key {table_key:x?} is shorter than its prefix"
                    )));
                };
                let mut encoded_field = encoded_field;
                let field = decode_bytes(&mut encoded_field, false).map_err(|err| {
                    invalid_data(format!("decode table metadata key {table_key:x?}: {err}"))
                })?;
                if !field.starts_with(b"Table") {
                    continue;
                }
                let table_info: TableInfo =
                    serde_json::from_slice(&table_value).map_err(|err| {
                        invalid_data(format!("decode table schema at key {table_key:x?}: {err}"))
                    })?;
                if table_info.state != STATE_PUBLIC {
                    continue;
                }
                tables.push(serde_json::from_slice(&table_value).map_err(|err| {
                    invalid_data(format!(
                        "preserve table schema at key {table_key:x?}: {err}"
                    ))
                })?);
            }
            databases.push(PackedDatabaseSchema { database, tables });
        }
        Ok(databases)
    }

    /// Stream the visible encoded TiDB records of the requested physical
    /// table IDs. Keys passed to `emit` omit the API V2 keyspace prefix.
    pub async fn scan_tables<F>(&self, table_ids: &[i64], mut emit: F) -> Result<()>
    where
        F: FnMut(&[u8], &[u8]) -> io::Result<()>,
    {
        let mut ranges = Vec::with_capacity(table_ids.len());
        for &table_id in table_ids {
            let mut start = self.keyspace_prefix.clone();
            start.extend_from_slice(&encode_row_key_prefix(table_id));
            let end = prefix_next(&start).ok_or_else(|| {
                invalid_data(format!("table {table_id} has no finite record-key end"))
            })?;
            ranges.push(start..end);
        }
        ranges.sort_unstable_by(|left, right| left.start.cmp(&right.start));
        ranges.dedup();
        self.for_each_visible_kv(&ranges, |key, value| {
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
        })
        .await
    }

    async fn collect_visible_kvs(
        &self,
        start: &[u8],
        end: &[u8],
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut pairs = Vec::new();
        let range = start.to_vec()..end.to_vec();
        self.for_each_visible_kv(std::slice::from_ref(&range), |key, value| {
            pairs.push((key.to_vec(), value.to_vec()));
            Ok(())
        })
        .await?;
        Ok(pairs)
    }

    async fn for_each_visible_kv<F>(&self, ranges: &[Range<Vec<u8>>], mut emit: F) -> Result<()>
    where
        F: FnMut(&[u8], &[u8]) -> io::Result<()>,
    {
        let Some(first_range) = ranges.first() else {
            return Ok(());
        };
        for pair in ranges.windows(2) {
            if pair[0].end > pair[1].start {
                return Err(invalid_data(format!(
                    "packed scan ranges overlap or are not sorted: [{:x?},{:x?}) and [{:x?},{:x?})",
                    pair[0].start, pair[0].end, pair[1].start, pair[1].end
                )));
            }
        }

        let mut range_index = 0;
        let mut covered_until = first_range.start.clone();
        // Keep this loop shard-major so every intersecting range shares one
        // snapshot and the snapshot is dropped before the next shard is loaded.
        for meta in &self.shard_metas {
            if range_index == ranges.len() {
                return Ok(());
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

            {
                let tag = format!("packed_dumper_{}", meta.tag());
                let snap = SnapAccess::from_change_set(
                    &tag,
                    &self.io.snapshot_context(),
                    meta.to_change_set(),
                    true,
                )
                .await
                .map_err(|err| invalid_data(format!("load packed shard {}: {err}", meta.id)))?;
                let mut iter = snap
                    .new_iterator_async(
                        WRITE_CF,
                        false,
                        false,
                        Some(self.read_ts.into_inner()),
                        false,
                    )
                    .await;
                let mut key_buffer = Vec::new();
                while range_index < ranges.len() {
                    let range = &ranges[range_index];
                    if range.start.as_slice() >= shard_end {
                        break;
                    }
                    let range_end = range.end.as_slice().min(shard_end);
                    iter.seek_async(&covered_until).await;
                    while iter.valid() && iter.key() < range_end {
                        key_buffer.clear();
                        key_buffer.extend_from_slice(iter.key());
                        let value = iter.val();
                        if !value.is_empty() {
                            emit(&key_buffer, value).map_err(|err| Error::Other(Box::new(err)))?;
                        }
                        iter.next_async().await;
                    }

                    covered_until.clear();
                    covered_until.extend_from_slice(range_end);
                    if covered_until.as_slice() < range.end.as_slice() {
                        break;
                    }
                    range_index += 1;
                    if let Some(next_range) = ranges.get(range_index) {
                        covered_until.clear();
                        covered_until.extend_from_slice(&next_range.start);
                    }
                }
            }
        }
        if range_index == ranges.len() {
            return Ok(());
        }
        let end = &ranges[range_index].end;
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
    encryption_key_manager: Arc<EncryptionKeyManager>,
}

impl PackedContentDfs {
    fn new(object_dfs: Arc<dyn Dfs>, file_keys: HashMap<(u64, FileType), String>) -> Self {
        Self {
            object_dfs,
            file_keys,
            txn_chunk_manager: OnceLock::new(),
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
            master_key: MasterKey::new(&[]),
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
        let key = self.object_key(file_id, opts.file_type)?.to_owned();
        self.object_dfs
            .get_object(key.clone(), key, GetObjectOptions::default())
            .await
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

fn prefix_next(key: &[u8]) -> Option<Vec<u8>> {
    let last_non_ff = key.iter().rposition(|byte| *byte != u8::MAX)?;
    let mut next = key[..last_non_ff].to_vec();
    next.push(key[last_non_ff] + 1);
    Some(next)
}

fn database_tables_start_key(keyspace_prefix: &[u8], database_id: i64) -> Result<Vec<u8>> {
    let mut key = Vec::with_capacity(keyspace_prefix.len() + 32);
    key.extend_from_slice(keyspace_prefix);
    key.push(b'm');
    key.extend_from_slice(&encode_bytes(format!("DB:{database_id}").as_bytes()));
    key.encode_u64(b'h' as u64)
        .map_err(|err| invalid_data(format!("encode database metadata key: {err}")))?;
    Ok(key)
}

fn invalid_data(message: impl Into<String>) -> Error {
    Error::Other(Box::new(io::Error::new(
        io::ErrorKind::InvalidData,
        message.into(),
    )))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use kvengine::{
        dfs::InMemFs,
        table::{ChecksumType, InnerKey, SnapVersion, Value, sstable::L0Builder},
    };
    use kvenginepb::{ChangeSet, FileRef, L0Create};
    use tidb_query_datatype::codec::table::encode_row_key;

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

    fn manifest_covering_table(table_id: i64) -> PackedBackup {
        let mut packed = manifest_with_snapshot();
        packed.keyspace_id = 2;
        let mut start = ApiV2::get_keyspace_prefix_by_id(packed.keyspace_id);
        start.extend_from_slice(&encode_row_key_prefix(table_id));
        let end = prefix_next(&start).unwrap();
        let snapshot = packed.shards[0].mut_snapshot();
        snapshot.inner_key_off = ApiV2::get_keyspace_prefix_by_id(packed.keyspace_id).len() as u32;
        snapshot.outer_start = start;
        snapshot.outer_end = end;
        packed
    }

    fn reader_error(packed: &PackedBackup) -> String {
        match PackedBackupReader::new(packed, Arc::new(InMemFs::new())) {
            Ok(_) => panic!("malformed packed backup was accepted"),
            Err(err) => err.to_string(),
        }
    }

    fn table_range(keyspace_prefix: &[u8], table_id: i64) -> Range<Vec<u8>> {
        let mut start = keyspace_prefix.to_vec();
        start.extend_from_slice(&encode_row_key_prefix(table_id));
        let end = prefix_next(&start).unwrap();
        start..end
    }

    fn packed_shard(
        shard_id: u64,
        file_id: u64,
        inner_key_off: usize,
        outer_range: Range<Vec<u8>>,
        rows: &[(i64, i64, &[u8])],
    ) -> (ChangeSet, FileRef, String, Vec<u8>) {
        let mut builder = L0Builder::new(
            file_id,
            4096,
            SnapVersion::new(1, 1),
            ChecksumType::Crc32,
            None,
        );
        for &(table_id, handle, value) in rows {
            let key = encode_row_key(table_id, handle);
            let encoded = Value::encode_buf(0, &[], 10, value);
            builder
                .add(
                    WRITE_CF,
                    InnerKey::from_inner_buf(&key),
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
    fn scan_tables_releases_each_shard_before_loading_next() {
        let keyspace_id = 2;
        let keyspace_prefix = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
        let table_10 = table_range(&keyspace_prefix, 10);
        let table_30 = table_range(&keyspace_prefix, 30);
        let (shard_1, file_1, key_1, data_1) = packed_shard(
            1,
            101,
            keyspace_prefix.len(),
            table_10.start..table_30.start.clone(),
            &[(10, 1, b"ten"), (20, 2, b"twenty")],
        );
        let (shard_2, file_2, key_2, data_2) = packed_shard(
            2,
            102,
            keyspace_prefix.len(),
            table_30.clone(),
            &[(30, 3, b"thirty")],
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
        let reader = PackedBackupReader::new(&packed, object_dfs.clone()).unwrap();
        let mut rows = Vec::new();
        object_dfs
            .get_runtime()
            .block_on(reader.scan_tables(&[30, 20, 10, 20], |key, value| {
                rows.push((key.to_vec(), value.to_vec()));
                Ok(())
            }))
            .unwrap();

        assert_eq!(
            rows,
            vec![
                (encode_row_key(10, 1), b"ten".to_vec()),
                (encode_row_key(20, 2), b"twenty".to_vec()),
                (encode_row_key(30, 3), b"thirty".to_vec()),
            ]
        );
        assert_eq!(tracker.reads.load(Ordering::SeqCst), 2);
        assert_eq!(tracker.max_live.load(Ordering::SeqCst), 1);
        assert_eq!(tracker.live.load(Ordering::SeqCst), 0);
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
        let reader = PackedBackupReader::new(&manifest_covering_table(41), dfs.clone()).unwrap();
        let err = dfs
            .get_runtime()
            .block_on(reader.scan_tables(&[42], |_, _| Ok(())))
            .unwrap_err();
        assert!(err.to_string().contains("does not cover key range"));

        let mut packed = manifest_covering_table(42);
        packed.shards[0].mut_snapshot().l0_creates.push(L0Create {
            id: 99,
            size: 1,
            ..Default::default()
        });
        let reader = PackedBackupReader::new(&packed, dfs.clone()).unwrap();
        let err = dfs
            .get_runtime()
            .block_on(reader.scan_tables(&[42], |_, _| Ok(())))
            .unwrap_err();
        assert!(err.to_string().contains("no object key for file 99"));
    }
}
