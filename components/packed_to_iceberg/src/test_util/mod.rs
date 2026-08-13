// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

#[cfg(test)]
use std::{
    collections::HashMap,
    future::Future,
    sync::{Arc, Mutex},
};

#[cfg(test)]
use ::parquet::file::reader::{FileReader, SerializedFileReader};
use api_version::ApiV2;
#[cfg(test)]
use arrow_array::RecordBatch;
#[cfg(test)]
use async_trait::async_trait;
use bytes::Bytes;
#[cfg(test)]
use cloud_encryption::MasterKey;
use engine_traits::GetObjectOptions;
#[cfg(test)]
use iceberg::spec::{
    DataFileFormat as IcebergSpecDataFileFormat, Manifest as IcebergSpecManifest,
    ManifestStatus as IcebergSpecManifestStatus,
};
use iceberg::spec::{
    ManifestList as IcebergSpecManifestList, TableMetadata as IcebergSpecTableMetadata,
};
use kvengine::dfs::Dfs;
#[cfg(test)]
use kvengine::{
    IdVer, ShardMeta, UserMeta, WRITE_CF, WriteBatch,
    dfs::{self, Options},
    test_engine::{ApplyTask, KEYSPACE_ID, Splitter, new_test_engine_api_v2},
};
#[cfg(test)]
use kvenginepb::{ChangeSet, PackedBackup};
use schema::schema::{CiStr, ColumnInfo, DbInfo, FieldType, TableInfo};
use tidb_query_datatype::FieldTypeTp;
#[cfg(test)]
use tidb_query_datatype::{
    FieldTypeFlag,
    codec::{
        Datum,
        table::{append_row_key, encode_row},
    },
    expr::EvalContext,
};
use tikv_util::codec::{bytes::encode_bytes, number::NumberEncoder};
#[cfg(test)]
use tikv_util::mpsc;
#[cfg(test)]
use txn_types::TimeStamp;

use crate::data::ObjectLocation;
#[cfg(test)]
use crate::{
    IcebergMetadataFileFacts, IcebergSnapshotManifestFacts, PackedExportContext,
    PackedExportContextConfig, PublishedIcebergTableFacts, ResolvedExportTable,
    data::scan_table_arrow_batches, utils::Range,
};

mod all_types;
mod parquet_assert;

pub use all_types::*;
pub use parquet_assert::assert_exported_parquet_matches_rows;

/// Run test and playground async work on Tokio.
///
/// `packed_to_iceberg` async APIs assume their caller has already entered a
/// Tokio runtime. Synchronous tests and playgrounds should enter Tokio at this
/// boundary instead of adding executor fallback branches inside async methods.
#[cfg(test)]
pub(crate) fn block_on<F>(future: F) -> F::Output
where
    F: Future,
{
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(future)
}

pub(crate) fn test_column(
    id: i64,
    offset: i64,
    name: &str,
    tp: FieldTypeTp,
    flag: u32,
) -> ColumnInfo {
    ColumnInfo {
        id,
        offset,
        name: CiStr {
            o: name.to_owned(),
            l: name.to_lowercase(),
        },
        field_type: FieldType {
            tp: tp as i32,
            flag: flag as i32,
            collate: "utf8mb4_bin".to_owned(),
            ..Default::default()
        },
        ..Default::default()
    }
}

pub(crate) fn test_db(id: i64, name: &str, tables: Vec<TableInfo>) -> DbInfo {
    DbInfo {
        id,
        name: CiStr {
            o: name.to_owned(),
            l: name.to_lowercase(),
        },
        tables,
        state: schema::schema::STATE_PUBLIC,
        ..Default::default()
    }
}

#[cfg(test)]
pub(crate) fn test_packed_shard(shard_id: u64, start: Vec<u8>, end: Vec<u8>) -> ChangeSet {
    let mut shard = ChangeSet::new();
    shard.shard_id = shard_id;
    shard.shard_ver = 1;
    shard.sequence = 1;
    let snap = shard.mut_snapshot();
    snap.set_outer_start(start);
    snap.set_outer_end(end);
    snap.inner_key_off = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID).len() as u32;
    snap.mut_properties().shard_id = shard_id;
    shard
}

pub(crate) fn test_named_table(id: i64, name: &str, columns: Vec<ColumnInfo>) -> TableInfo {
    TableInfo {
        id,
        name: CiStr {
            o: name.to_owned(),
            l: name.to_lowercase(),
        },
        cols: Some(columns),
        state: schema::schema::STATE_PUBLIC,
        ..Default::default()
    }
}

#[cfg(test)]
pub(crate) struct MockObjectDfs {
    runtime: tokio::runtime::Runtime,
    storage_name: String,
    objects: Mutex<HashMap<String, Bytes>>,
}

#[cfg(test)]
impl MockObjectDfs {
    pub(crate) fn new() -> Self {
        Self::with_storage_name("mock-bucket")
    }

    pub(crate) fn with_storage_name(storage_name: &str) -> Self {
        Self {
            runtime: tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap(),
            storage_name: storage_name.to_owned(),
            objects: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) fn insert_object(&self, key: &str, data: Bytes) {
        self.objects.lock().unwrap().insert(key.to_owned(), data);
    }
}

#[cfg(test)]
pub(crate) fn test_io_context(dfs: Arc<dyn Dfs>) -> PackedExportContext {
    let mut packed = PackedBackup::new();
    packed.backup_ts = 1;
    PackedExportContext::new(
        &packed,
        dfs,
        PackedExportContextConfig {
            read_ts: TimeStamp::new(packed.backup_ts),
            master_key: MasterKey::new(&[7u8; 32]),
            warehouse_root_object_key: "warehouse".to_owned(),
            ..Default::default()
        },
    )
    .unwrap()
}

#[cfg(test)]
pub(crate) async fn scan_table_arrow_batches_in_range(
    ctx: &PackedExportContext,
    table: &ResolvedExportTable,
    range: &Range,
) -> crate::Result<Vec<RecordBatch>> {
    scan_table_arrow_batches(
        ctx.io(),
        ctx.read_ts(),
        table.clone(),
        ctx.shard_scan_ranges_with_metas(range),
    )
    .await
}

#[cfg(test)]
#[async_trait]
impl Dfs for MockObjectDfs {
    async fn exists(&self, _file_id: u64, _opts: Options) -> dfs::Result<bool> {
        Err(dfs::Error::Other("unsupported".to_owned()))
    }

    async fn size(&self, _file_id: u64, _opts: Options) -> dfs::Result<u64> {
        Err(dfs::Error::Other("unsupported".to_owned()))
    }

    async fn read_file(&self, _file_id: u64, _opts: Options) -> dfs::Result<Bytes> {
        Err(dfs::Error::Other("unsupported".to_owned()))
    }

    async fn create(&self, _file_id: u64, _data: Bytes, _opts: Options) -> dfs::Result<()> {
        Err(dfs::Error::Other("unsupported".to_owned()))
    }

    async fn remove(&self, _file_id: u64, _file_len: Option<u64>, _opts: Options) {}

    async fn permanently_remove(&self, _file_id: u64, _opts: Options) -> dfs::Result<()> {
        Ok(())
    }

    fn get_runtime(&self) -> &tokio::runtime::Runtime {
        &self.runtime
    }

    fn get_prefix(&self) -> String {
        String::new()
    }

    fn get_storage_name(&self) -> String {
        self.storage_name.clone()
    }

    async fn get_object(
        &self,
        key: String,
        _file_name: String,
        _opts: GetObjectOptions,
    ) -> dfs::Result<Bytes> {
        self.objects
            .lock()
            .unwrap()
            .get(&key)
            .cloned()
            .ok_or_else(|| dfs::Error::NoSuchKey(format!("file {key} not exist,")))
    }

    async fn put_object(&self, key: String, data: Bytes, _file_name: String) -> dfs::Result<()> {
        self.objects.lock().unwrap().insert(key, data);
        Ok(())
    }

    async fn exist(&self, key: String, _file_name: String) -> dfs::Result<bool> {
        Ok(self.objects.lock().unwrap().contains_key(&key))
    }

    async fn object_size(&self, key: String, _file_name: String) -> dfs::Result<u64> {
        self.objects
            .lock()
            .unwrap()
            .get(&key)
            .map(|data| data.len() as u64)
            .ok_or_else(|| dfs::Error::NoSuchKey(format!("file {key} not exist,")))
    }
}

#[cfg(test)]
pub(crate) struct SnapshotOrdersFixture {
    pub(crate) ctx: PackedExportContext,
    pub(crate) object_dfs: Arc<MockObjectDfs>,
}

#[cfg(test)]
impl SnapshotOrdersFixture {
    pub(crate) fn new(include_other_table: bool) -> Self {
        Self::with_order_rows(&[(7, b"alice".as_ref())], include_other_table)
    }

    pub(crate) fn with_order_rows(order_rows: &[(i64, &[u8])], include_other_table: bool) -> Self {
        Self::with_order_rows_and_pipeline(order_rows, include_other_table, None, None)
    }

    pub(crate) fn with_order_rows_in_two_shards(
        order_rows: &[(i64, &[u8])],
        split_handle: i64,
        concurrency: usize,
    ) -> Self {
        Self::with_order_rows_and_pipeline(order_rows, false, Some(split_handle), Some(concurrency))
    }

    fn with_order_rows_and_pipeline(
        order_rows: &[(i64, &[u8])],
        include_other_table: bool,
        split_handle: Option<i64>,
        concurrency: Option<usize>,
    ) -> Self {
        let read_ts = TimeStamp::new(1);
        let export_table = Self::orders_table(42, "Orders");
        let mut tables = vec![export_table];
        if include_other_table {
            tables.push(Self::orders_table(43, "Payments"));
        }
        let db = test_db(7, "Analytics", tables);
        let (engine, applier_tx) = new_test_engine_api_v2();
        let mut wb = WriteBatch::default();
        wb.reset(1);
        let user_meta = UserMeta::new(read_ts.into_inner(), 1).to_array();
        for (key, value) in schema_pairs(KEYSPACE_ID, &[db]) {
            wb.put(WRITE_CF, &key, &value, 0, &user_meta, 1);
        }
        for (handle, name) in order_rows {
            Self::put_name_row(&mut wb, &user_meta, 42, *handle, name);
        }
        if include_other_table {
            Self::put_name_row(&mut wb, &user_meta, 43, 9, b"bob");
        }
        write_data(wb, &applier_tx);

        let shard_ids = if let Some(split_handle) = split_handle {
            let mut split_key = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID);
            append_row_key(&mut split_key, 42, split_handle).unwrap();
            Splitter::new(Vec::new(), IdVer::new(1, 1), 1, applier_tx.clone())
                .split(split_key, vec![2, 1]);
            vec![2, 1]
        } else {
            vec![1]
        };
        let entries = shard_ids
            .into_iter()
            .map(|shard_id| {
                let shard = engine.get_shard(shard_id).unwrap();
                let snap = shard.new_snap_access();
                let meta = ShardMeta::new(1, &snap.display());
                (meta, snap)
            })
            .collect();
        let object_dfs = Arc::new(MockObjectDfs::new());
        let mut config = PackedExportContextConfig {
            read_ts,
            master_key: MasterKey::new(&[7u8; 32]),
            warehouse_root_object_key: "warehouse".to_owned(),
            ..Default::default()
        };
        if let Some(concurrency) = concurrency {
            config.concurrency = concurrency;
        }
        Self {
            ctx: PackedExportContext::from_snap_accesses(
                KEYSPACE_ID,
                object_dfs.clone(),
                config,
                entries,
            )
            .unwrap(),
            object_dfs,
        }
    }

    pub(crate) fn resolve_orders(&mut self) -> ResolvedExportTable {
        block_on(self.ctx.load_resolved_export_tables(|db, table| {
            db.name.l == "analytics" && table.name.l == "orders"
        }))
        .unwrap()
        .remove(0)
    }

    pub(crate) fn export_orders_under(
        &mut self,
        warehouse_root: &str,
    ) -> PublishedIcebergTableFacts {
        let table = self.resolve_orders();
        let warehouse_root = self.ctx.io().object_location(warehouse_root).unwrap();
        let table_location = table.table_location_under(&warehouse_root).unwrap();
        block_on(self.ctx.export_table_at_location(&table, table_location)).unwrap()
    }

    fn orders_table(id: i64, name: &str) -> TableInfo {
        TableInfo {
            id,
            pk_is_handle: true,
            ..test_named_table(
                id,
                name,
                vec![
                    test_column(
                        1,
                        0,
                        "id",
                        FieldTypeTp::LongLong,
                        (FieldTypeFlag::PRIMARY_KEY | FieldTypeFlag::NOT_NULL).bits(),
                    ),
                    test_column(2, 1, "name", FieldTypeTp::VarChar, 0),
                ],
            )
        }
    }

    fn put_name_row(
        wb: &mut WriteBatch,
        user_meta: &[u8],
        table_id: i64,
        handle: i64,
        name: &[u8],
    ) {
        let mut key = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID);
        append_row_key(&mut key, table_id, handle).unwrap();
        let value = encode_row(
            &mut EvalContext::default(),
            vec![Datum::Bytes(name.to_vec())],
            &[2],
        )
        .unwrap();
        wb.put(WRITE_CF, &key, &value, 0, user_meta, 1);
    }
}

#[cfg(test)]
pub(crate) struct StoredSnapshotManifests {
    manifest_list_bytes: Bytes,
    manifest_bytes: Bytes,
    manifest_list: IcebergSpecManifestList,
    manifest: IcebergSpecManifest,
}

trait TestDfsObjectExt {
    fn object_bytes(&self, object_key: &str) -> Bytes;
    fn iceberg_object_key(&self, location: &str) -> String;
}

impl<T: Dfs + ?Sized> TestDfsObjectExt for T {
    fn object_bytes(&self, object_key: &str) -> Bytes {
        self.get_runtime()
            .block_on(self.get_object(
                object_key.to_owned(),
                object_key.to_owned(),
                GetObjectOptions::default(),
            ))
            .unwrap()
    }

    fn iceberg_object_key(&self, location: &str) -> String {
        let storage_name = self.get_storage_name();
        ObjectLocation::from_location_for_s3_bucket(&storage_name, location)
            .unwrap()
            .key()
    }
}

trait TestIcebergMetadataExt {
    fn parse_manifest_list_bytes(&self, manifest_list_bytes: &Bytes) -> IcebergSpecManifestList;
}

impl TestIcebergMetadataExt for IcebergSpecTableMetadata {
    fn parse_manifest_list_bytes(&self, manifest_list_bytes: &Bytes) -> IcebergSpecManifestList {
        IcebergSpecManifestList::parse_with_version(manifest_list_bytes, self.format_version())
            .unwrap()
    }
}

#[cfg(test)]
impl StoredSnapshotManifests {
    pub(crate) fn load(
        dfs: &dyn Dfs,
        facts: &IcebergSnapshotManifestFacts,
        metadata: &IcebergSpecTableMetadata,
    ) -> Self {
        let manifest_list_bytes = dfs.object_bytes(&facts.manifest_list_file.object_key);
        let manifest_bytes = dfs.object_bytes(&facts.manifest_file.object_key);
        let manifest_list = metadata.parse_manifest_list_bytes(&manifest_list_bytes);
        let manifest = IcebergSpecManifest::parse_avro(&manifest_bytes).unwrap();
        Self {
            manifest_list_bytes,
            manifest_bytes,
            manifest_list,
            manifest,
        }
    }

    pub(crate) fn assert_written_locations(
        &self,
        facts: &IcebergSnapshotManifestFacts,
        snapshot: &iceberg::spec::Snapshot,
    ) {
        self.assert_manifest_files_match_snapshot(facts, snapshot);
        assert!(
            facts
                .manifest_file
                .object_key
                .starts_with("warehouse/analytics/orders/metadata/")
        );
        assert!(facts.manifest_file.object_key.ends_with("-m0.avro"));
    }

    pub(crate) fn assert_manifest_files_match_snapshot(
        &self,
        facts: &IcebergSnapshotManifestFacts,
        snapshot: &iceberg::spec::Snapshot,
    ) {
        assert_eq!(facts.manifest_list_file.location, snapshot.manifest_list());
        assert_eq!(
            facts.manifest_list_file.file_size_bytes,
            self.manifest_list_bytes.len() as u64
        );
        assert_eq!(
            facts.manifest_file.file_size_bytes,
            self.manifest_bytes.len() as u64
        );
    }

    pub(crate) fn assert_single_added_file(
        &self,
        facts: &IcebergSnapshotManifestFacts,
        snapshot: &iceberg::spec::Snapshot,
        descriptor: &iceberg::spec::DataFile,
    ) {
        let manifest_list_entry = self.manifest_list.entries().first().unwrap();
        let manifest_entry = self.manifest.entries().first().unwrap();
        assert_eq!(self.manifest_list.entries().len(), 1);
        assert_eq!(
            manifest_list_entry.manifest_path,
            facts.manifest_file.location
        );
        assert_eq!(
            manifest_list_entry.added_snapshot_id,
            snapshot.snapshot_id()
        );
        assert_eq!(
            manifest_list_entry.sequence_number,
            snapshot.sequence_number()
        );
        assert_eq!(
            manifest_list_entry.min_sequence_number,
            snapshot.sequence_number()
        );
        assert_eq!(manifest_list_entry.added_files_count, Some(1));
        assert_eq!(
            manifest_list_entry.added_rows_count,
            Some(descriptor.record_count())
        );
        assert_eq!(self.manifest.entries().len(), 1);
        assert_eq!(manifest_entry.status(), IcebergSpecManifestStatus::Added);
        assert_eq!(manifest_entry.file_path(), descriptor.file_path());
        assert_eq!(
            manifest_entry.file_size_in_bytes(),
            descriptor.file_size_in_bytes()
        );
        assert_eq!(manifest_entry.record_count(), descriptor.record_count());
        assert_eq!(
            manifest_entry.file_format(),
            IcebergSpecDataFileFormat::Parquet
        );
        assert!(manifest_entry.data_file().partition().fields().is_empty());
    }
}

#[cfg(test)]
pub(crate) struct StoredPublishedIcebergTable {
    pub(crate) facts: IcebergMetadataFileFacts,
    pub(crate) manifest_list: IcebergSpecManifestList,
    pub(crate) manifest: IcebergSpecManifest,
}

#[cfg(test)]
impl StoredPublishedIcebergTable {
    pub(crate) fn load(dfs: &dyn Dfs, facts: impl Into<IcebergMetadataFileFacts>) -> Self {
        let facts = facts.into();
        let metadata_bytes = dfs.object_bytes(&facts.metadata_file.object_key);
        let metadata = serde_json::from_slice::<IcebergSpecTableMetadata>(&metadata_bytes).unwrap();
        let snapshot = metadata.current_snapshot().unwrap();
        let manifest_list_object_key = dfs.iceberg_object_key(snapshot.manifest_list());
        let manifest_list_bytes = dfs.object_bytes(&manifest_list_object_key);
        let manifest_list = metadata.parse_manifest_list_bytes(&manifest_list_bytes);
        let manifest_location = manifest_list
            .entries()
            .first()
            .unwrap()
            .manifest_path
            .clone();
        let manifest_object_key = dfs.iceberg_object_key(&manifest_location);
        let manifest_bytes = dfs.object_bytes(&manifest_object_key);
        let manifest = IcebergSpecManifest::parse_avro(&manifest_bytes).unwrap();

        Self {
            facts,
            manifest_list,
            manifest,
        }
    }

    pub(crate) fn assert_metadata_file(&self, storage_name: &str, object_key_prefix: &str) {
        assert!(
            self.facts
                .metadata_file
                .object_key
                .starts_with(object_key_prefix)
        );
        assert!(
            self.facts
                .metadata_file
                .object_key
                .ends_with(".metadata.json")
        );
        assert_eq!(
            self.facts.metadata_file.location,
            format!(
                "s3://{storage_name}/{}",
                self.facts.metadata_file.object_key
            )
        );
    }

    pub(crate) fn assert_manifest_counts(
        &self,
        manifest_list_entries: usize,
        manifest_entries: usize,
    ) {
        assert_eq!(self.manifest_list.entries().len(), manifest_list_entries);
        assert_eq!(self.manifest.entries().len(), manifest_entries);
    }

    pub(crate) fn assert_manifest_record_counts(&self, expected: &[u64]) {
        assert_eq!(self.manifest.entries().len(), expected.len());
        for (entry, expected_record_count) in self.manifest.entries().iter().zip(expected) {
            assert_eq!(entry.record_count(), *expected_record_count);
        }
    }

    pub(crate) fn assert_single_parquet_file(
        &self,
        dfs: &dyn Dfs,
        object_key_prefix: &str,
        expected_row_count: i64,
        expected_field_ids: &[i32],
    ) {
        self.assert_manifest_counts(1, 1);
        let manifest_entry = self.manifest.entries().first().unwrap();
        let storage_name = dfs.get_storage_name();
        let parquet_object_key = self.parquet_object_key_for_entry(&storage_name, 0);
        let parquet_bytes = dfs.object_bytes(&parquet_object_key);
        let parquet_reader = SerializedFileReader::new(parquet_bytes).unwrap();
        let parquet_fields = parquet_reader
            .metadata()
            .file_metadata()
            .schema()
            .get_fields();

        assert!(parquet_object_key.starts_with(object_key_prefix));
        assert!(parquet_object_key.ends_with(".parquet"));
        assert_eq!(
            parquet_reader.metadata().file_metadata().num_rows(),
            expected_row_count
        );
        assert_eq!(parquet_fields.len(), expected_field_ids.len());
        for (field, expected_field_id) in parquet_fields.iter().zip(expected_field_ids) {
            assert_eq!(field.get_basic_info().id(), *expected_field_id);
        }
        assert_eq!(
            manifest_entry.file_path(),
            format!("s3://{storage_name}/{parquet_object_key}")
        );
    }

    pub(crate) fn parquet_object_key_for_entry(
        &self,
        storage_name: &str,
        entry_idx: usize,
    ) -> String {
        ObjectLocation::from_location_for_s3_bucket(
            storage_name,
            self.manifest.entries()[entry_idx].file_path(),
        )
        .unwrap()
        .key()
    }
}

#[cfg(test)]
pub(crate) fn write_data(wb: WriteBatch, applier_tx: &mpsc::Sender<ApplyTask>) {
    let (result_tx, result_rx) = mpsc::bounded(1);
    applier_tx.send(ApplyTask::new_wb(wb, result_tx)).unwrap();
    result_rx.recv().unwrap().unwrap();
}

fn db_info_key(keyspace_id: u32, db_id: i64) -> Vec<u8> {
    let mut key = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    key.extend_from_slice(b"mDBs");
    key.extend_from_slice(&encode_bytes(format!("DB:{db_id}").as_bytes()));
    key
}

fn table_info_key(keyspace_id: u32, db_id: i64, table_id: i64) -> Vec<u8> {
    let mut key = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    key.push(b'm');
    key.extend_from_slice(&encode_bytes(format!("DB:{db_id}").as_bytes()));
    key.encode_u64(b'h' as u64).unwrap();
    key.extend_from_slice(&encode_bytes(format!("Table:{table_id}").as_bytes()));
    key
}

pub(crate) fn schema_pairs(keyspace_id: u32, dbs: &[DbInfo]) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut pairs = Vec::new();
    for db in dbs {
        pairs.push((
            db_info_key(keyspace_id, db.id),
            serde_json::to_vec(db).unwrap(),
        ));
        for table in &db.tables {
            pairs.push((
                table_info_key(keyspace_id, db.id, table.id),
                serde_json::to_vec(table).unwrap(),
            ));
        }
    }
    pairs
}
