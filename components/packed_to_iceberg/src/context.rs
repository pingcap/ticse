// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashMap, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;
use cloud_encryption::MasterKey;
use engine_traits::GetObjectOptions;
use kvengine::{
    ShardMeta,
    dfs::{self, Dfs, FileType, Options},
};
use kvenginepb::PackedBackup;
use schema::KvScanner;
use txn_types::TimeStamp;

use crate::{
    ExportTableTarget, ResolvedExportTable,
    export::load_resolved_export_tables,
    snapshot_reader::{
        SnapshotKvScanner, new_default_snapshot_read_ctx, new_default_snapshot_txn_chunk_manager,
    },
};
/// The export-facing offline snapshot context built directly from one packed
/// backup.
///
/// This keeps the current export seam narrow: callers hand over an already
/// loaded [`PackedBackup`], then reuse the resulting `keyspace_id`, `read_ts`,
/// and `KvScanner` without assembling a `SnapshotKvScanner` by hand.
#[derive(Clone)]
pub struct PackedExportContext {
    pub(crate) keyspace_id: u32,
    pub(crate) read_ts: TimeStamp,
    pub(crate) scanner: Arc<SnapshotKvScanner>,
}

#[derive(Clone)]
pub(crate) struct PackedContentDfs {
    // `SnapshotKvScanner` still needs a DFS implementation, but packed backups
    // already record the exact object key for each content file. Reuse the
    // inner DFS only as the underlying object-store client/runtime; the packed
    // backup remains the sole authority for which object keys may be touched.
    inner: Arc<dyn Dfs>,
    file_keys: Arc<HashMap<(u64, FileType), String>>,
}

macro_rules! panic_unsupported_packed_content_dfs {
    ($method:literal) => {
        panic!(
            "PackedContentDfs only supports Dfs::read_file and Dfs::get_runtime for SnapshotKvScanner; {} must not be called",
            $method,
        )
    };
}

impl PackedContentDfs {
    pub(crate) fn from_packed_backup(inner: Arc<dyn Dfs>, packed: &PackedBackup) -> Self {
        let file_keys = packed
            .content_file_refs
            .iter()
            .filter_map(|file| {
                FileType::from_u8(file.file_type as u8)
                    .map(|file_type| ((file.file_id, file_type), file.file_abs_path.clone()))
            })
            .collect();
        Self {
            inner,
            file_keys: Arc::new(file_keys),
        }
    }

    fn object_key(&self, file_id: u64, file_type: FileType) -> dfs::Result<&str> {
        self.file_keys
            .get(&(file_id, file_type))
            .map(|key| key.as_str())
            .ok_or_else(|| {
                dfs::Error::Other(format!(
                    "packed backup missing object key for file_id {}, file_type {}",
                    file_id, file_type as u32,
                ))
            })
    }
}

#[async_trait]
#[allow(clippy::diverging_sub_expression)]
impl Dfs for PackedContentDfs {
    async fn exists(&self, _file_id: u64, _opts: Options) -> dfs::Result<bool> {
        panic_unsupported_packed_content_dfs!("exists")
    }

    async fn size(&self, _file_id: u64, _opts: Options) -> dfs::Result<u64> {
        panic_unsupported_packed_content_dfs!("size")
    }

    async fn read_file(&self, file_id: u64, opts: Options) -> dfs::Result<Bytes> {
        let key = self.object_key(file_id, opts.file_type)?.to_owned();
        self.inner
            .get_object(key.clone(), key, GetObjectOptions::default())
            .await
    }

    async fn create(&self, _file_id: u64, _data: Bytes, _opts: Options) -> dfs::Result<()> {
        panic_unsupported_packed_content_dfs!("create")
    }

    async fn remove(&self, _file_id: u64, _file_len: Option<u64>, _opts: Options) {
        panic_unsupported_packed_content_dfs!("remove")
    }

    async fn permanently_remove(&self, _file_id: u64, _opts: Options) -> dfs::Result<()> {
        panic_unsupported_packed_content_dfs!("permanently_remove")
    }

    fn get_runtime(&self) -> &tokio::runtime::Runtime {
        self.inner.get_runtime()
    }

    fn get_prefix(&self) -> String {
        panic_unsupported_packed_content_dfs!("get_prefix")
    }

    fn get_storage_name(&self) -> String {
        panic_unsupported_packed_content_dfs!("get_storage_name")
    }

    async fn raw_copy_object(
        &self,
        _source_key: &str,
        _target_key: &str,
        _target_tagging: Option<&dfs::Tagging>,
        _target_storage_class: Option<&str>,
    ) -> dfs::Result<()> {
        panic_unsupported_packed_content_dfs!("raw_copy_object")
    }

    async fn list(
        &self,
        _start_after: &str,
        _prefix: Option<&str>,
        _max_keys: Option<u32>,
    ) -> dfs::Result<(Vec<engine_traits::ListObjectContent>, bool, Option<String>)> {
        panic_unsupported_packed_content_dfs!("list")
    }

    async fn get_object(
        &self,
        _key: String,
        _file_name: String,
        _opts: GetObjectOptions,
    ) -> dfs::Result<Bytes> {
        panic_unsupported_packed_content_dfs!("get_object")
    }

    async fn get_object_to_path(
        &self,
        _key: String,
        _file_name: String,
        _opts: GetObjectOptions,
        _path: &std::path::Path,
    ) -> dfs::Result<u64> {
        panic_unsupported_packed_content_dfs!("get_object_to_path")
    }

    async fn put_object(&self, _key: String, _data: Bytes, _file_name: String) -> dfs::Result<()> {
        panic_unsupported_packed_content_dfs!("put_object")
    }

    async fn exist(&self, _key: String, _file_name: String) -> dfs::Result<bool> {
        panic_unsupported_packed_content_dfs!("exist")
    }

    async fn retain_file(&self, _file_key: &str) -> dfs::Result<()> {
        panic_unsupported_packed_content_dfs!("retain_file")
    }

    async fn delete_object(&self, _key: String, _file_name: String) -> dfs::Result<()> {
        panic_unsupported_packed_content_dfs!("delete_object")
    }

    async fn object_size(&self, _key: String, _file_name: String) -> dfs::Result<u64> {
        panic_unsupported_packed_content_dfs!("object_size")
    }

    async fn list_folders(
        &self,
        _prefix: &str,
        _delimiter: Option<&str>,
    ) -> dfs::Result<Vec<String>> {
        panic_unsupported_packed_content_dfs!("list_folders")
    }

    async fn is_removed(&self, _file_key: &str) -> dfs::Result<bool> {
        panic_unsupported_packed_content_dfs!("is_removed")
    }

    fn list_objects(
        &self,
        _start_after: &str,
        _prefix: Option<&str>,
        _max_keys: Option<u32>,
    ) -> std::result::Result<(Vec<engine_traits::ListObjectContent>, Option<String>), String> {
        panic_unsupported_packed_content_dfs!("list_objects")
    }

    fn put_objects(&self, _objects: Vec<(String, Bytes)>) -> std::result::Result<(), String> {
        panic_unsupported_packed_content_dfs!("put_objects")
    }

    fn file_key(&self, _file_id: u64, _file_type: FileType) -> String {
        panic_unsupported_packed_content_dfs!("file_key")
    }
}

impl PackedExportContext {
    /// Build the export context from one already-loaded packed backup.
    pub fn from_packed_backup(
        packed: &PackedBackup,
        dfs: Arc<dyn Dfs>,
        master_key: MasterKey,
    ) -> Self {
        let read_ts = TimeStamp::new(packed.backup_ts);
        let dfs: Arc<dyn Dfs> = Arc::new(PackedContentDfs::from_packed_backup(dfs, packed));
        let txn_chunk_manager = new_default_snapshot_txn_chunk_manager(dfs.clone());
        let snap_ctx = new_default_snapshot_read_ctx(dfs, master_key, txn_chunk_manager);
        let metas = packed
            .shards
            .iter()
            .map(|shard| ShardMeta::new(0, shard))
            .collect();
        let scanner = Arc::new(SnapshotKvScanner::without_engine(read_ts, metas, snap_ctx));
        Self {
            keyspace_id: packed.keyspace_id,
            read_ts,
            scanner,
        }
    }

    pub fn keyspace_id(&self) -> u32 {
        self.keyspace_id
    }

    pub fn read_ts(&self) -> TimeStamp {
        self.read_ts
    }

    /// Borrow the packed backup as the `KvScanner` expected by schema/table
    /// export helpers.
    pub fn kv_scanner(&self) -> Arc<dyn KvScanner> {
        self.scanner.clone()
    }

    /// Resolve caller-selected `database.table` names inside this packed
    /// snapshot.
    pub async fn load_resolved_export_tables(
        &self,
        targets: &[ExportTableTarget],
    ) -> Result<Vec<ResolvedExportTable>, String> {
        load_resolved_export_tables(self.kv_scanner(), self.keyspace_id, self.read_ts, targets)
            .await
    }
}
