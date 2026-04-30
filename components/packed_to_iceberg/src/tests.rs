// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    env,
    fmt::Write as _,
    fs,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use ::parquet::{
    basic::{
        Compression as ParquetCompression, LogicalType as ParquetLogicalType,
        TimeUnit as ParquetTimeUnit,
    },
    file::reader::{FileReader, SerializedFileReader},
    record::{Field, RowAccessor},
};
use api_version::ApiV2;
use async_trait::async_trait;
use bytes::Bytes;
use chrono::NaiveDateTime;
use cloud_encryption::MasterKey;
use engine_traits::GetObjectOptions;
use futures::executor::block_on;
use iceberg::spec::{
    DataContentType as IcebergSpecDataContentType, DataFileFormat as IcebergSpecDataFileFormat,
    MAIN_BRANCH as ICEBERG_MAIN_BRANCH, Manifest as IcebergSpecManifest,
    ManifestList as IcebergSpecManifestList, ManifestStatus as IcebergSpecManifestStatus,
    NestedField as IcebergSpecNestedField, Operation as IcebergSpecOperation,
    PrimitiveType as IcebergSpecPrimitiveType, TableMetadata as IcebergSpecTableMetadata,
    TableMetadataBuilder as IcebergSpecTableMetadataBuilder, Type as IcebergSpecType,
};
use kvengine::{
    ShardMeta, UserMeta, WRITE_CF, WriteBatch,
    dfs::{self, DFSConfig, Dfs, FileType, InMemFs, Options, new_dfs_from_config},
    table::sstable::BlockCache,
    test_engine::{ApplyTask, KEYSPACE_ID, new_test_engine_api_v2},
    txn_chunk_manager::{TxnChunkManager, TxnChunkManagerConfig, with_pool_size},
};
use kvenginepb::{ChangeSet, PackedBackup};
use protobuf::Message;
use schema::{
    KvScanner, load_schema,
    schema::{CiStr, ColumnInfo, DbInfo, FieldType, IndexColumn, IndexInfo, TableInfo},
};
use tidb_query_datatype::{
    FieldTypeFlag, FieldTypeTp,
    codec::{
        Datum,
        data_type::ScalarValue,
        datum,
        row::v2::encoder_for_test::{Column as RowV2Column, RowEncoder as _},
        table::{append_common_handle_row_key, append_row_key, encode_row, encode_row_key},
    },
    expr::EvalContext,
};
use tikv_util::{
    codec::{bytes::encode_bytes, number::NumberEncoder},
    mpsc,
};
use txn_types::TimeStamp;
use uuid::Uuid;

use super::*;
use crate::{
    export::{
        ExportTableResolver, PackedExportByteSplitRange, PackedExportRowKeyKind, TableRowKeyRange,
        byte_split_table_row_key_ranges,
    },
    metadata::ObjectLocation,
    parquet::PlaygroundParquetEncodeProfile,
    row_schema::{PlaygroundScanDecodeProfile, PlaygroundScanDecodeProfileMode},
    snapshot_reader::{SnapshotKvScanner, new_default_snapshot_read_ctx},
    type_codec::TypeCodec,
};

fn get_packed_backup_meta_by_object_key(
    dfs: &dyn Dfs,
    object_key: &str,
) -> kvengine::dfs::Result<PackedBackup> {
    let data = dfs.get_runtime().block_on(dfs.get_object(
        object_key.to_owned(),
        object_key.to_owned(),
        engine_traits::GetObjectOptions::default(),
    ))?;
    let mut packed_backup = PackedBackup::default();
    packed_backup.merge_from_bytes(&data).map_err(|e| {
        kvengine::dfs::Error::Other(format!(
            "Incorrect packed backup data from s3 {}, err {}",
            object_key, e
        ))
    })?;
    Ok(packed_backup)
}

fn test_column(id: i64, offset: i64, name: &str, tp: FieldTypeTp, flag: u32) -> ColumnInfo {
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

fn test_iceberg_field(
    field_id: i32,
    name: &str,
    required: bool,
    primitive: IcebergSpecPrimitiveType,
) -> IcebergSpecNestedField {
    let field_type = IcebergSpecType::Primitive(primitive);
    if required {
        IcebergSpecNestedField::required(field_id, name, field_type)
    } else {
        IcebergSpecNestedField::optional(field_id, name, field_type)
    }
}

fn test_iceberg_column(field: IcebergSpecNestedField, values: Vec<Datum>) -> IcebergColumn {
    IcebergColumn { field, values }
}

fn iceberg_fields(batch: &IcebergColumnBatch) -> Vec<IcebergSpecNestedField> {
    batch
        .columns
        .iter()
        .map(|column| column.field.clone())
        .collect()
}

fn export_column(info: ColumnInfo, values: Vec<Datum>) -> ExportColumn {
    ExportColumn { info, values }
}

fn export_column_names(columns: &ExportColumns) -> Vec<String> {
    columns
        .columns
        .iter()
        .map(|column| column.info.name.o.clone())
        .collect()
}

fn test_table(columns: Vec<ColumnInfo>) -> TableInfo {
    TableInfo {
        id: 42,
        name: CiStr {
            o: "t".to_owned(),
            l: "t".to_owned(),
        },
        cols: Some(columns),
        ..Default::default()
    }
}

fn encode_row_v2_for_test(columns: Vec<RowV2Column>) -> Vec<u8> {
    let mut value = Vec::new();
    value
        .write_row(&mut EvalContext::default(), columns)
        .expect("row-format-v2 test row should encode");
    value
}

fn encode_row_v1_for_test(row: Vec<Datum>, col_ids: &[i64]) -> Vec<u8> {
    encode_row(&mut EvalContext::default(), row, col_ids).unwrap()
}

fn visible_test_row_key(handle: i64) -> Vec<u8> {
    let mut key = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID);
    append_row_key(&mut key, 42, handle).unwrap();
    key
}

fn test_db(id: i64, name: &str, tables: Vec<TableInfo>) -> DbInfo {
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

fn test_packed_shard(shard_id: u64, start: Vec<u8>, end: Vec<u8>) -> ChangeSet {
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

fn test_named_table(id: i64, name: &str, columns: Vec<ColumnInfo>) -> TableInfo {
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

struct MockKvScanner {
    pairs: Vec<(Vec<u8>, Vec<u8>)>,
}

struct MockObjectDfs {
    runtime: tokio::runtime::Runtime,
    storage_name: String,
    objects: Mutex<HashMap<String, Bytes>>,
}

impl MockObjectDfs {
    fn new() -> Self {
        Self::with_storage_name("mock-bucket")
    }

    fn with_storage_name(storage_name: &str) -> Self {
        Self {
            runtime: tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap(),
            storage_name: storage_name.to_owned(),
            objects: Mutex::new(HashMap::new()),
        }
    }

    fn insert_object(&self, key: &str, data: Bytes) {
        self.objects.lock().unwrap().insert(key.to_owned(), data);
    }
}

fn test_io_context(dfs: Arc<dyn Dfs>) -> PackedExportContext {
    let mut packed = PackedBackup::new();
    packed.backup_ts = 1;
    PackedExportContext::from_packed_backup(&packed, dfs, MasterKey::new(&[7u8; 32]))
}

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

#[async_trait]
impl KvScanner for MockKvScanner {
    async fn scan(
        &self,
        start: &[u8],
        end: &[u8],
        _start_ts: TimeStamp,
    ) -> std::result::Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        Ok(self
            .pairs
            .iter()
            .filter(|(key, _)| key.as_slice() >= start && key.as_slice() < end)
            .cloned()
            .collect())
    }
}

struct SnapshotOrdersFixture {
    ctx: PackedExportContext,
    object_dfs: Arc<MockObjectDfs>,
}

impl SnapshotOrdersFixture {
    fn new(include_other_table: bool) -> Self {
        Self::with_order_rows(&[(7, b"alice".as_ref())], include_other_table)
    }

    fn with_order_rows(order_rows: &[(i64, &[u8])], include_other_table: bool) -> Self {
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

        let shard = engine.get_shard(1).unwrap();
        let meta = ShardMeta::new(1, &shard.new_snap_access().display());
        let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
        let txn_chunk_manager = TxnChunkManager::new(
            vec![],
            dfs.clone(),
            BlockCache::None,
            None,
            with_pool_size(1),
            TxnChunkManagerConfig::default(),
        );
        let scanner = SnapshotKvScanner::new(
            read_ts,
            engine.clone(),
            vec![meta],
            new_default_snapshot_read_ctx(dfs, MasterKey::new(&[7u8; 32]), txn_chunk_manager),
        );
        let object_dfs = Arc::new(MockObjectDfs::new());
        Self {
            ctx: PackedExportContext::from_snapshot_scanner(
                KEYSPACE_ID,
                read_ts,
                object_dfs.clone(),
                scanner,
            ),
            object_dfs,
        }
    }

    fn resolve_orders(&mut self) -> ResolvedExportTable {
        block_on(
            self.ctx
                .load_resolved_export_tables(&[ExportTableTarget::new("analytics", "orders")]),
        )
        .unwrap()
        .remove(0)
    }

    fn scan_order_columns(&mut self) -> ExportColumns {
        let table = self.resolve_orders();
        block_on(self.ctx.scan_table_columns(&table)).unwrap()
    }

    fn build_orders_batch(&mut self) -> IcebergColumnBatch {
        let table = self.resolve_orders();
        block_on(self.ctx.build_iceberg_table_batch(&table)).unwrap()
    }

    fn publish_orders_under(&mut self, warehouse_root: &str) -> IcebergMetadataFileFacts {
        let table = self.resolve_orders();
        block_on(self.ctx.publish_initial_table_under(&table, warehouse_root)).unwrap()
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

struct StoredSnapshotManifests {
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
        let default_spec_id = self.default_partition_spec_id();
        let partition_type = self
            .default_partition_spec()
            .partition_type(self.current_schema())
            .unwrap();
        IcebergSpecManifestList::parse_with_version(
            manifest_list_bytes,
            self.format_version(),
            move |spec_id| {
                if spec_id == default_spec_id {
                    Ok(Some(partition_type.clone()))
                } else {
                    Ok(None)
                }
            },
        )
        .unwrap()
    }
}

impl StoredSnapshotManifests {
    fn load(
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

    fn assert_written_locations(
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

    fn assert_manifest_files_match_snapshot(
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

    fn assert_single_added_file(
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

struct StoredPublishedIcebergTable {
    facts: IcebergMetadataFileFacts,
    metadata: IcebergSpecTableMetadata,
    manifest_list: IcebergSpecManifestList,
    manifest: IcebergSpecManifest,
}

impl StoredPublishedIcebergTable {
    fn load(dfs: &dyn Dfs, facts: IcebergMetadataFileFacts) -> Self {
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
            metadata,
            manifest_list,
            manifest,
        }
    }

    fn snapshot(&self) -> &iceberg::spec::Snapshot {
        self.metadata.current_snapshot().unwrap()
    }

    fn snapshot_summary_value(&self, key: &str) -> &str {
        self.snapshot()
            .summary()
            .additional_properties
            .get(key)
            .unwrap()
    }

    fn assert_initial_metadata_file(&self, storage_name: &str, object_key_prefix: &str) {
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

    fn assert_schema_uses_fresh_field_ids(&self, highest_field_id: i32, original_field_id: i32) {
        assert_eq!(
            self.metadata.current_schema().highest_field_id(),
            highest_field_id
        );
        assert!(
            self.metadata
                .current_schema()
                .field_by_id(original_field_id)
                .is_none()
        );
    }

    fn assert_manifest_counts(&self, manifest_list_entries: usize, manifest_entries: usize) {
        assert_eq!(self.manifest_list.entries().len(), manifest_list_entries);
        assert_eq!(self.manifest.entries().len(), manifest_entries);
    }

    fn assert_manifest_record_counts(&self, expected: &[u64]) {
        assert_eq!(self.manifest.entries().len(), expected.len());
        for (entry, expected_record_count) in self.manifest.entries().iter().zip(expected) {
            assert_eq!(entry.record_count(), *expected_record_count);
        }
    }

    fn assert_parquet_object_keys_under(&self, storage_name: &str, object_key_prefix: &str) {
        for entry_idx in 0..self.manifest.entries().len() {
            let parquet_object_key = self.parquet_object_key_for_entry(storage_name, entry_idx);
            assert!(parquet_object_key.starts_with(object_key_prefix));
            assert!(parquet_object_key.ends_with(".parquet"));
        }
    }

    fn assert_single_parquet_file(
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

    fn parquet_object_key_for_entry(&self, storage_name: &str, entry_idx: usize) -> String {
        ObjectLocation::from_location_for_s3_bucket(
            storage_name,
            self.manifest.entries()[entry_idx].file_path(),
        )
        .unwrap()
        .key()
    }
}

#[derive(Debug)]
struct PlaygroundTpccTableExportReport {
    table_name: String,
    shard_count: usize,
    parquet_files: usize,
    row_count: u64,
    parquet_bytes: u64,
    max_parquet_file_rows: u64,
    max_parquet_file_bytes: u64,
    elapsed: Duration,
    metadata_location: String,
    data_file_timings: Vec<PackedExportDataFileTiming>,
    row_key_split_plan: Option<PackedExportRowKeySplitPublishReport>,
    reused_split_plan_setup_elapsed: Option<Duration>,
    byte_split_publish: Option<PlaygroundByteSplitPublishPlan>,
    publish_concurrency: Option<PlaygroundPublishConcurrencyLimits>,
    publish_max_file_rows: Option<usize>,
}

#[derive(Clone, Debug)]
struct PlaygroundPublishConcurrencyLimits {
    max_parallel_scans: usize,
    max_parallel_writes: usize,
}

#[derive(Clone, Debug)]
struct PlaygroundByteSplitPublishPlan {
    ranges_per_shard: usize,
    range_count: usize,
    setup_elapsed: Duration,
}

#[derive(Clone, Debug, Default)]
struct PlaygroundTpccPublishOptions {
    publish_split_target_rows: Option<usize>,
    reuse_split_plan_target_rows: Option<usize>,
    byte_ranges_per_shard: Option<usize>,
    publish_concurrency: Option<PlaygroundPublishConcurrencyLimits>,
    publish_max_file_rows: Option<usize>,
}

impl PlaygroundTpccPublishOptions {
    fn from_env() -> Self {
        Self {
            publish_split_target_rows: playground_publish_split_target_rows(),
            reuse_split_plan_target_rows: playground_reuse_split_plan_target_rows(),
            byte_ranges_per_shard: playground_publish_byte_ranges_per_shard(),
            publish_concurrency: playground_publish_concurrency_limits(),
            publish_max_file_rows: playground_publish_max_file_rows(),
        }
    }

    fn byte_split_with_concurrency(
        ranges_per_shard: usize,
        max_parallel_scans: usize,
        max_parallel_writes: usize,
    ) -> Self {
        Self {
            byte_ranges_per_shard: Some(ranges_per_shard),
            publish_concurrency: Some(PlaygroundPublishConcurrencyLimits {
                max_parallel_scans,
                max_parallel_writes,
            }),
            ..Default::default()
        }
    }

    fn split_mode_count(&self) -> usize {
        [
            self.publish_split_target_rows.is_some(),
            self.reuse_split_plan_target_rows.is_some(),
            self.byte_ranges_per_shard.is_some(),
        ]
        .into_iter()
        .filter(|enabled| *enabled)
        .count()
    }
}

struct PlaygroundReusableSplitPlan {
    plan: PackedExportTableSplitPlan,
    setup_elapsed: Duration,
}

struct PlaygroundPublishedManifestStats {
    parquet_files: usize,
    row_count: u64,
    parquet_bytes: u64,
    max_parquet_file_rows: u64,
    max_parquet_file_bytes: u64,
}

#[derive(Debug)]
struct PlaygroundTpccCpuProfileReport {
    table_name: String,
    shard_count: usize,
    row_limit: usize,
    scan: PlaygroundScanDecodeProfile,
    parquet: PlaygroundParquetEncodeProfile,
}

#[derive(Clone, Copy, Debug, Default)]
struct PlaygroundProcessMemory {
    rss_kib: u64,
    hwm_kib: u64,
    size_kib: u64,
    peak_kib: u64,
}

fn playground_process_memory() -> PlaygroundProcessMemory {
    fs::read_to_string("/proc/self/status")
        .map(|status| playground_process_memory_from_status(&status))
        .unwrap_or_default()
}

fn playground_process_memory_from_status(status: &str) -> PlaygroundProcessMemory {
    let mut memory = PlaygroundProcessMemory::default();
    for line in status.lines() {
        if let Some(value) = playground_status_kib(line, "VmRSS:") {
            memory.rss_kib = value;
        } else if let Some(value) = playground_status_kib(line, "VmHWM:") {
            memory.hwm_kib = value;
        } else if let Some(value) = playground_status_kib(line, "VmSize:") {
            memory.size_kib = value;
        } else if let Some(value) = playground_status_kib(line, "VmPeak:") {
            memory.peak_kib = value;
        }
    }
    memory
}

fn playground_status_kib(line: &str, label: &str) -> Option<u64> {
    line.strip_prefix(label)?
        .split_whitespace()
        .next()?
        .parse()
        .ok()
}

fn expected_tpcc_business_table_names() -> std::collections::BTreeSet<String> {
    [
        "warehouse",
        "district",
        "customer",
        "history",
        "new_order",
        "orders",
        "order_line",
        "stock",
        "item",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect()
}

fn real_tpcc_business_table_targets(dbs: &[DbInfo]) -> Vec<ExportTableTarget> {
    let mut targets = dbs
        .iter()
        .flat_map(|db| {
            db.tables
                .iter()
                .filter(|table| is_tpcc_business_table_name(&table.name.o))
                .map(move |table| ExportTableTarget::new(db.name.o.clone(), table.name.o.clone()))
        })
        .collect::<Vec<_>>();
    targets.sort_by_key(|target| {
        (
            tpcc_scaleout_priority(&target.table),
            target.database.clone(),
            target.table.clone(),
        )
    });
    targets
}

fn playground_publish_split_target_rows() -> Option<usize> {
    env::var("PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_SPLIT_TARGET_ROWS")
        .ok()
        .map(|value| value.parse::<usize>().unwrap())
}

fn playground_reuse_split_plan_target_rows() -> Option<usize> {
    env::var("PACKED_TO_ICEBERG_PLAYGROUND_REUSE_SPLIT_PLAN_TARGET_ROWS")
        .ok()
        .map(|value| value.parse::<usize>().unwrap())
}

fn playground_publish_byte_ranges_per_shard() -> Option<usize> {
    env::var("PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_BYTE_RANGES_PER_SHARD")
        .ok()
        .map(|value| value.parse::<usize>().unwrap())
}

fn playground_publish_max_file_rows() -> Option<usize> {
    env::var("PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_MAX_FILE_ROWS")
        .ok()
        .map(|value| value.parse::<usize>().unwrap())
}

fn playground_profile_row_limit() -> usize {
    env::var("PACKED_TO_ICEBERG_PLAYGROUND_PROFILE_ROW_LIMIT")
        .ok()
        .map(|value| value.parse::<usize>().unwrap())
        .unwrap_or(crate::metadata::INITIAL_DATA_FILE_ROW_LIMIT)
}

fn playground_scan_decode_profile_mode() -> PlaygroundScanDecodeProfileMode {
    match env::var("PACKED_TO_ICEBERG_PLAYGROUND_PROFILE_MODE").as_deref() {
        Ok("outer_only") | Ok("outer") => PlaygroundScanDecodeProfileMode::OuterOnly,
        Ok("detailed") | Ok("detail") | Err(_) => PlaygroundScanDecodeProfileMode::Detailed,
        Ok(value) => panic!("unsupported PACKED_TO_ICEBERG_PLAYGROUND_PROFILE_MODE={value}"),
    }
}

fn playground_publish_concurrency_limits() -> Option<PlaygroundPublishConcurrencyLimits> {
    let max_parallel_scans = env::var("PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_SCAN_CONCURRENCY")
        .ok()
        .map(|value| value.parse::<usize>().unwrap());
    let max_parallel_writes = env::var("PACKED_TO_ICEBERG_PLAYGROUND_PUBLISH_WRITE_CONCURRENCY")
        .ok()
        .map(|value| value.parse::<usize>().unwrap());
    if max_parallel_scans.is_none() && max_parallel_writes.is_none() {
        return None;
    }
    Some(PlaygroundPublishConcurrencyLimits {
        max_parallel_scans: max_parallel_scans
            .unwrap_or(crate::metadata::INITIAL_DATA_FILE_SCAN_CONCURRENCY),
        max_parallel_writes: max_parallel_writes
            .unwrap_or(crate::metadata::INITIAL_DATA_FILE_WRITE_CONCURRENCY),
    })
}

fn configure_playground_publish_max_file_rows(
    ctx: &mut PackedExportContext,
    table_name: &str,
    max_file_rows: Option<usize>,
) {
    let row_limit = max_file_rows.unwrap_or(crate::metadata::INITIAL_DATA_FILE_ROW_LIMIT);
    ctx.set_playground_initial_data_file_row_limit(row_limit)
        .unwrap();
    if let Some(max_file_rows) = max_file_rows {
        eprintln!(
            "Playground publish_max_file_rows table={} max_file_rows={} default_max_file_rows={}",
            table_name,
            max_file_rows,
            crate::metadata::INITIAL_DATA_FILE_ROW_LIMIT,
        );
    }
}

fn configure_playground_publish_concurrency(
    ctx: &mut PackedExportContext,
    table_name: &str,
    concurrency: Option<&PlaygroundPublishConcurrencyLimits>,
) {
    if let Some(concurrency) = concurrency {
        ctx.set_playground_publish_concurrency_limits(
            concurrency.max_parallel_scans,
            concurrency.max_parallel_writes,
        )
        .unwrap();
        eprintln!(
            "Playground publish_concurrency table={} scan_workers={} write_workers={} max_workers_per_stage={}",
            table_name,
            concurrency.max_parallel_scans,
            concurrency.max_parallel_writes,
            crate::metadata::INITIAL_DATA_FILE_PLAYGROUND_MAX_CONCURRENCY,
        );
    }
}

fn resolve_real_tpcc_business_table(
    ctx: &mut PackedExportContext,
    dbs: &[DbInfo],
    table_name: &str,
) -> ResolvedExportTable {
    let target = real_tpcc_business_table_targets(dbs)
        .into_iter()
        .find(|target| target.table.eq_ignore_ascii_case(table_name))
        .unwrap_or_else(|| panic!("real TPCC300 backup should expose test.{table_name}"));
    block_on(ctx.load_resolved_export_tables(&[target]))
        .unwrap()
        .remove(0)
}

fn prepare_playground_reusable_split_plan(
    dfs: &dyn Dfs,
    ctx: &mut PackedExportContext,
    table: &ResolvedExportTable,
    table_name: &str,
    target_rows: Option<usize>,
) -> Option<PlaygroundReusableSplitPlan> {
    target_rows.map(|target_rows| {
        let started = Instant::now();
        let plan = dfs
            .get_runtime()
            .block_on(ctx.plan_table_row_key_splits(table, target_rows))
            .unwrap();
        let setup_elapsed = started.elapsed();
        eprintln!(
            "Playground reusable_split_plan table={} ranges={} rows={} target_rows={} setup_elapsed_seconds={:.3}",
            table_name,
            plan.ranges.len(),
            plan.row_count,
            plan.target_rows_per_range,
            setup_elapsed.as_secs_f64(),
        );
        PlaygroundReusableSplitPlan {
            plan,
            setup_elapsed,
        }
    })
}

fn prepare_playground_byte_split_publish(
    ctx: &PackedExportContext,
    table: &ResolvedExportTable,
    table_name: &str,
    ranges_per_shard: Option<usize>,
) -> Option<PlaygroundByteSplitPublishPlan> {
    ranges_per_shard.map(|ranges_per_shard| {
        let started = Instant::now();
        let table_range = TableRowKeyRange::new(ctx.keyspace_id(), table.table_info.id);
        let shard_ranges = ctx.shard_scan_ranges(&table_range);
        let split_ranges = byte_split_table_row_key_ranges(
            &table_range,
            &shard_ranges,
            ranges_per_shard,
            PackedExportRowKeyKind::from_table_info(&table.table_info),
        )
        .unwrap();
        assert_byte_split_ranges_cover_shards(&split_ranges, &shard_ranges);
        let setup_elapsed = started.elapsed();
        eprintln!(
            "Playground byte_split_publish_plan table={} ranges={} ranges_per_shard={} setup_elapsed_seconds={:.6}",
            table_name,
            split_ranges.len(),
            ranges_per_shard,
            setup_elapsed.as_secs_f64(),
        );
        PlaygroundByteSplitPublishPlan {
            ranges_per_shard,
            range_count: split_ranges.len(),
            setup_elapsed,
        }
    })
}

fn playground_published_manifest_stats(
    published: &StoredPublishedIcebergTable,
) -> PlaygroundPublishedManifestStats {
    PlaygroundPublishedManifestStats {
        parquet_files: published.manifest.entries().len(),
        row_count: published
            .manifest
            .entries()
            .iter()
            .map(|entry| entry.record_count())
            .sum(),
        parquet_bytes: published
            .manifest
            .entries()
            .iter()
            .map(|entry| entry.file_size_in_bytes())
            .sum(),
        max_parquet_file_rows: published
            .manifest
            .entries()
            .iter()
            .map(|entry| entry.record_count())
            .max()
            .unwrap_or(0),
        max_parquet_file_bytes: published
            .manifest
            .entries()
            .iter()
            .map(|entry| entry.file_size_in_bytes())
            .max()
            .unwrap_or(0),
    }
}

fn publish_playground_tpcc_table_facts(
    dfs: &dyn Dfs,
    ctx: &mut PackedExportContext,
    table: &ResolvedExportTable,
    warehouse_root: &str,
    reusable_split_plan: Option<&PlaygroundReusableSplitPlan>,
    byte_split_publish: Option<&PlaygroundByteSplitPublishPlan>,
) -> IcebergMetadataFileFacts {
    if let Some(reusable) = reusable_split_plan {
        return dfs
            .get_runtime()
            .block_on(ctx.publish_initial_table_under_with_row_key_split_plan(
                table,
                warehouse_root,
                &reusable.plan,
            ))
            .unwrap();
    }
    if let Some(byte_split) = byte_split_publish {
        return dfs
            .get_runtime()
            .block_on(
                ctx.publish_initial_table_under_with_byte_splits_for_playground(
                    table,
                    warehouse_root,
                    byte_split.ranges_per_shard,
                ),
            )
            .unwrap();
    }
    dfs.get_runtime()
        .block_on(ctx.publish_initial_table_under(table, warehouse_root))
        .unwrap()
}

fn publish_playground_tpcc_table(
    dfs: &dyn Dfs,
    ctx: &mut PackedExportContext,
    table: &ResolvedExportTable,
    warehouse_root: &str,
) -> PlaygroundTpccTableExportReport {
    let options = PlaygroundTpccPublishOptions::from_env();
    publish_playground_tpcc_table_with_options(dfs, ctx, table, warehouse_root, &options)
}

fn publish_playground_tpcc_table_with_options(
    dfs: &dyn Dfs,
    ctx: &mut PackedExportContext,
    table: &ResolvedExportTable,
    warehouse_root: &str,
    options: &PlaygroundTpccPublishOptions,
) -> PlaygroundTpccTableExportReport {
    assert!(
        options.split_mode_count() <= 1,
        "set only one playground split publish mode at a time"
    );
    if let Some(target_rows) = options.publish_split_target_rows {
        ctx.enable_publish_row_key_splits(target_rows).unwrap();
    }
    let range = TableRowKeyRange::new(ctx.keyspace_id(), table.table_info.id);
    let shard_count = ctx.shard_count(&range);
    let table_name = format!("{}.{}", table.database_name, table.table_info.name.o);
    configure_playground_publish_max_file_rows(ctx, &table_name, options.publish_max_file_rows);
    configure_playground_publish_concurrency(
        ctx,
        &table_name,
        options.publish_concurrency.as_ref(),
    );
    let reusable_split_plan = prepare_playground_reusable_split_plan(
        dfs,
        ctx,
        table,
        &table_name,
        options.reuse_split_plan_target_rows,
    );
    let byte_split_publish = prepare_playground_byte_split_publish(
        ctx,
        table,
        &table_name,
        options.byte_ranges_per_shard,
    );
    let reused_split_plan_setup_elapsed = reusable_split_plan
        .as_ref()
        .map(|reusable| reusable.setup_elapsed);
    let started = Instant::now();
    ctx.set_publish_progress_observer({
        let table_name = table_name.clone();
        move |timing| {
            let memory = playground_process_memory();
            eprintln!(
                "Playground live_chunk table={} elapsed_seconds={:.3} part={} shard={} rows={} parquet_bytes={} scan_decode_seconds={:.3} parquet_encode_seconds={:.3} dfs_write_seconds={:.3} rss_kib={} hwm_kib={} vmsize_kib={} vmpeak_kib={}",
                table_name,
                started.elapsed().as_secs_f64(),
                timing.part_index,
                timing.shard_index,
                timing.row_count,
                timing.parquet_bytes,
                timing.scan_decode_elapsed.as_secs_f64(),
                timing.parquet_encode_elapsed.as_secs_f64(),
                timing.dfs_write_elapsed.as_secs_f64(),
                memory.rss_kib,
                memory.hwm_kib,
                memory.size_kib,
                memory.peak_kib,
            );
        }
    });
    let facts = publish_playground_tpcc_table_facts(
        dfs,
        ctx,
        table,
        warehouse_root,
        reusable_split_plan.as_ref(),
        byte_split_publish.as_ref(),
    );
    ctx.clear_publish_progress_observer();
    let publish_report = ctx.last_publish_report().cloned().unwrap_or_default();
    let data_file_timings = publish_report.data_files;
    let row_key_split_plan = publish_report.row_key_split_plan;
    let metadata_location = facts.metadata_file.location.clone();
    let published = StoredPublishedIcebergTable::load(dfs, facts);
    let stats = playground_published_manifest_stats(&published);

    PlaygroundTpccTableExportReport {
        table_name,
        shard_count,
        parquet_files: stats.parquet_files,
        row_count: stats.row_count,
        parquet_bytes: stats.parquet_bytes,
        max_parquet_file_rows: stats.max_parquet_file_rows,
        max_parquet_file_bytes: stats.max_parquet_file_bytes,
        elapsed: started.elapsed(),
        metadata_location,
        data_file_timings,
        row_key_split_plan,
        reused_split_plan_setup_elapsed,
        byte_split_publish,
        publish_concurrency: options.publish_concurrency.clone(),
        publish_max_file_rows: options.publish_max_file_rows,
    }
}

fn row_key_hex(key: &[u8]) -> String {
    let mut out = String::with_capacity(key.len() * 2);
    for byte in key {
        write!(&mut out, "{byte:02x}").unwrap();
    }
    out
}

#[derive(Clone, Debug)]
struct PlaygroundByteSplitRangeCount {
    range: PackedExportByteSplitRange,
    row_count: u64,
}

fn split_plan_row_counts(plan: &PackedExportTableSplitPlan) -> Vec<u64> {
    plan.ranges.iter().map(|range| range.row_count).collect()
}

fn assert_split_ranges_chain_within_shards(plan: &PackedExportTableSplitPlan) {
    for pair in plan.ranges.windows(2) {
        if pair[0].shard_index == pair[1].shard_index {
            assert_eq!(pair[0].end_key, pair[1].start_key);
        }
    }
}

fn assert_byte_split_ranges_cover_shards(
    ranges: &[PackedExportByteSplitRange],
    shard_ranges: &[TableRowKeyRange],
) {
    for (shard_index, shard_range) in shard_ranges.iter().enumerate() {
        let ranges = ranges
            .iter()
            .filter(|range| range.shard_index == shard_index)
            .collect::<Vec<_>>();
        assert!(!ranges.is_empty(), "byte split missed shard {shard_index}");
        assert_eq!(ranges[0].start_key, shard_range.start());
        assert_eq!(ranges.last().unwrap().end_key, shard_range.end());
        for (split_index, range) in ranges.iter().enumerate() {
            assert_eq!(range.split_index, split_index);
            assert!(range.start_key.as_slice() < range.end_key.as_slice());
        }
        for pair in ranges.windows(2) {
            assert_eq!(pair[0].end_key, pair[1].start_key);
        }
    }
}

fn count_byte_split_ranges(
    ctx: &PackedExportContext,
    ranges: &[PackedExportByteSplitRange],
) -> Result<Vec<PlaygroundByteSplitRangeCount>> {
    if ranges.is_empty() {
        return Ok(Vec::new());
    }
    let worker_count = 3.min(ranges.len());
    let mut workers = (0..worker_count).map(|_| Vec::new()).collect::<Vec<_>>();
    for (range_index, range) in ranges.iter().cloned().enumerate() {
        workers[range_index % worker_count].push((range_index, range));
    }
    let handles = workers
        .into_iter()
        .map(|tasks| {
            let scanner = ctx.scanner();
            std::thread::spawn(move || count_byte_split_range_worker(scanner, tasks))
        })
        .collect::<Vec<_>>();
    let mut counts = (0..ranges.len()).map(|_| None).collect::<Vec<_>>();
    for handle in handles {
        for (range_index, count) in handle.join().unwrap()? {
            counts[range_index] = Some(count);
        }
    }
    Ok(counts.into_iter().map(Option::unwrap).collect())
}

fn count_byte_split_range_worker(
    scanner: Arc<SnapshotKvScanner>,
    tasks: Vec<(usize, PackedExportByteSplitRange)>,
) -> Result<Vec<(usize, PlaygroundByteSplitRangeCount)>> {
    let mut counts = Vec::with_capacity(tasks.len());
    for (range_index, range) in tasks {
        let mut row_count = 0;
        scanner
            .for_each_visible_kv_in_range(&range.start_key, &range.end_key, |_, _, _| {
                row_count += 1;
                true
            })
            .map_err(|e| ErrorKind::RawMessage(e.to_string()))?;
        counts.push((
            range_index,
            PlaygroundByteSplitRangeCount { range, row_count },
        ));
    }
    Ok(counts)
}

fn print_playground_byte_split_probe(
    table: &ResolvedExportTable,
    counts: &[PlaygroundByteSplitRangeCount],
    target_ranges_per_shard: usize,
    elapsed: Duration,
) {
    let row_count: u64 = counts.iter().map(|count| count.row_count).sum();
    let max_range_rows = counts
        .iter()
        .map(|count| count.row_count)
        .max()
        .unwrap_or(0);
    let min_range_rows = counts
        .iter()
        .map(|count| count.row_count)
        .min()
        .unwrap_or(0);
    let empty_ranges = counts.iter().filter(|count| count.row_count == 0).count();
    let average_range_rows = row_count as f64 / counts.len().max(1) as f64;
    eprintln!(
        "Playground byte_split_probe table={}.{} ranges={} target_ranges_per_shard={} rows={} min_range_rows={} max_range_rows={} empty_ranges={} max_to_avg={:.3} elapsed_seconds={:.3}",
        table.database_name,
        table.table_info.name.o,
        counts.len(),
        target_ranges_per_shard,
        row_count,
        min_range_rows,
        max_range_rows,
        empty_ranges,
        max_range_rows as f64 / average_range_rows.max(1.0),
        elapsed.as_secs_f64(),
    );
    for count in counts {
        eprintln!(
            "Playground byte_split_range table={}.{} shard={} split={} rows={} start_key={} end_key={}",
            table.database_name,
            table.table_info.name.o,
            count.range.shard_index,
            count.range.split_index,
            count.row_count,
            row_key_hex(&count.range.start_key),
            row_key_hex(&count.range.end_key),
        );
    }
}

fn assert_order_line_byte_split_improvement(
    counts: &[PlaygroundByteSplitRangeCount],
    shard_count: usize,
    target_ranges_per_shard: usize,
) {
    if target_ranges_per_shard != 4 {
        return;
    }
    let row_count: u64 = counts.iter().map(|count| count.row_count).sum();
    let max_range_rows = counts
        .iter()
        .map(|count| count.row_count)
        .max()
        .unwrap_or(0);
    let average_range_rows = row_count as f64 / counts.len().max(1) as f64;
    assert_eq!(counts.len(), shard_count * target_ranges_per_shard);
    assert!(counts.iter().all(|count| count.row_count > 0));
    assert!(max_range_rows as f64 / average_range_rows.max(1.0) <= 1.25);
}

fn assert_history_byte_split_improvement(
    counts: &[PlaygroundByteSplitRangeCount],
    shard_count: usize,
    target_ranges_per_shard: usize,
) {
    if target_ranges_per_shard != 8 {
        return;
    }
    let row_count: u64 = counts.iter().map(|count| count.row_count).sum();
    let max_range_rows = counts
        .iter()
        .map(|count| count.row_count)
        .max()
        .unwrap_or(0);
    let average_range_rows = row_count as f64 / counts.len().max(1) as f64;
    assert_eq!(shard_count, 1);
    assert_eq!(counts.len(), target_ranges_per_shard);
    assert_eq!(row_count, 9_000_000);
    assert!(counts.iter().all(|count| count.row_count > 0));
    assert!(max_range_rows as f64 / average_range_rows.max(1.0) <= 2.0);
}

fn assert_orders_byte_split_improvement(
    counts: &[PlaygroundByteSplitRangeCount],
    shard_count: usize,
    target_ranges_per_shard: usize,
) {
    if target_ranges_per_shard != 8 {
        return;
    }
    let row_count: u64 = counts.iter().map(|count| count.row_count).sum();
    let max_range_rows = counts
        .iter()
        .map(|count| count.row_count)
        .max()
        .unwrap_or(0);
    let average_range_rows = row_count as f64 / counts.len().max(1) as f64;
    assert_eq!(shard_count, 1);
    assert_eq!(counts.len(), target_ranges_per_shard);
    assert_eq!(row_count, 9_000_000);
    assert!(counts.iter().all(|count| count.row_count > 0));
    assert!(max_range_rows as f64 / average_range_rows.max(1.0) <= 2.1);
}

fn rescan_split_plan_counts(
    ctx: &mut PackedExportContext,
    table: &ResolvedExportTable,
    plan: &PackedExportTableSplitPlan,
) -> Vec<u64> {
    plan.ranges
        .iter()
        .map(|range| {
            let scan_range =
                TableRowKeyRange::from_bounds(range.start_key.clone(), range.end_key.clone());
            let columns = block_on(ctx.scan_table_columns_in_range(table, &scan_range)).unwrap();
            columns.columns[0].values.len() as u64
        })
        .collect()
}

fn print_playground_split_plan(plan: &PackedExportTableSplitPlan, elapsed: Duration) {
    let max_range_rows = plan
        .ranges
        .iter()
        .map(|range| range.row_count)
        .max()
        .unwrap_or(0);
    eprintln!(
        "Playground split_plan table={}.{} shards={} ranges={} rows={} target_rows={} max_range_rows={} elapsed_seconds={:.3}",
        plan.database_name,
        plan.table_name,
        plan.shard_count,
        plan.ranges.len(),
        plan.row_count,
        plan.target_rows_per_range,
        max_range_rows,
        elapsed.as_secs_f64(),
    );
    for range in &plan.ranges {
        eprintln!(
            "Playground split_range table={}.{} shard={} split={} rows={} start_key={} end_key={}",
            plan.database_name,
            plan.table_name,
            range.shard_index,
            range.split_index,
            range.row_count,
            row_key_hex(&range.start_key),
            row_key_hex(&range.end_key),
        );
    }
}

fn assert_real_tpcc_split_plan(
    plan: &PackedExportTableSplitPlan,
    table_name: &str,
    target_rows_per_range: usize,
) {
    assert!(plan.row_count > 0);
    assert!(plan.ranges.iter().all(|range| range.row_count > 0));
    assert!(
        split_plan_row_counts(plan).into_iter().max().unwrap_or(0) <= target_rows_per_range as u64
    );
    assert_split_ranges_chain_within_shards(plan);
    if table_name.eq_ignore_ascii_case("order_line") {
        assert_eq!(plan.row_count, 90_016_327);
        assert!(plan.ranges.len() > plan.shard_count);
    }
}

fn real_tpcc_table_split_plan(
    table_name: &str,
    target_rows_per_range: usize,
) -> (PackedExportTableSplitPlan, Duration) {
    let dfs = real_packed_meta_dfs();
    let packed =
        get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key()).unwrap();
    let mut ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
    let dbs = block_on(ctx.load_schema()).unwrap();
    let table = resolve_real_tpcc_business_table(&mut ctx, &dbs, table_name);
    let started = Instant::now();
    let plan = dfs
        .get_runtime()
        .block_on(ctx.plan_table_row_key_splits(&table, target_rows_per_range))
        .unwrap();
    (plan, started.elapsed())
}

fn print_playground_tpcc_table_report(report: &PlaygroundTpccTableExportReport) {
    let scan_decode_seconds = report
        .data_file_timings
        .iter()
        .map(|timing| timing.scan_decode_elapsed.as_secs_f64())
        .sum::<f64>();
    let parquet_encode_seconds = report
        .data_file_timings
        .iter()
        .map(|timing| timing.parquet_encode_elapsed.as_secs_f64())
        .sum::<f64>();
    let dfs_write_seconds = report
        .data_file_timings
        .iter()
        .map(|timing| timing.dfs_write_elapsed.as_secs_f64())
        .sum::<f64>();
    let memory = playground_process_memory();
    eprintln!(
        "Playground table={} shards={} parquet_files={} rows={} parquet_bytes={} max_file_rows={} max_file_bytes={} elapsed_seconds={:.3} timing_chunks={} scan_decode_seconds_sum={:.3} parquet_encode_seconds_sum={:.3} dfs_write_seconds_sum={:.3} rss_kib={} hwm_kib={} vmsize_kib={} vmpeak_kib={} metadata={}",
        report.table_name,
        report.shard_count,
        report.parquet_files,
        report.row_count,
        report.parquet_bytes,
        report.max_parquet_file_rows,
        report.max_parquet_file_bytes,
        report.elapsed.as_secs_f64(),
        report.data_file_timings.len(),
        scan_decode_seconds,
        parquet_encode_seconds,
        dfs_write_seconds,
        memory.rss_kib,
        memory.hwm_kib,
        memory.size_kib,
        memory.peak_kib,
        report.metadata_location,
    );
    if let Some(setup_elapsed) = report.reused_split_plan_setup_elapsed {
        eprintln!(
            "Playground reused_split_plan_setup table={} setup_elapsed_seconds={:.3} publish_plus_setup_seconds={:.3}",
            report.table_name,
            setup_elapsed.as_secs_f64(),
            (setup_elapsed + report.elapsed).as_secs_f64(),
        );
    }
    if let Some(byte_split) = &report.byte_split_publish {
        eprintln!(
            "Playground byte_split_publish table={} split_ranges={} ranges_per_shard={} setup_elapsed_seconds={:.6} publish_plus_setup_seconds={:.3}",
            report.table_name,
            byte_split.range_count,
            byte_split.ranges_per_shard,
            byte_split.setup_elapsed.as_secs_f64(),
            (byte_split.setup_elapsed + report.elapsed).as_secs_f64(),
        );
    }
    if let Some(concurrency) = &report.publish_concurrency {
        eprintln!(
            "Playground publish_concurrency_result table={} scan_workers={} write_workers={}",
            report.table_name, concurrency.max_parallel_scans, concurrency.max_parallel_writes,
        );
    }
    if let Some(max_file_rows) = report.publish_max_file_rows {
        eprintln!(
            "Playground publish_max_file_rows_result table={} max_file_rows={}",
            report.table_name, max_file_rows,
        );
    }
    if let Some(plan) = &report.row_key_split_plan {
        eprintln!(
            "Playground split_publish table={} split_ranges={} split_rows={} split_target_rows={} split_plan_elapsed_seconds={:.3}",
            report.table_name,
            plan.range_count,
            plan.row_count,
            plan.target_rows_per_range,
            plan.elapsed.as_secs_f64(),
        );
    }
    for timing in &report.data_file_timings {
        eprintln!(
            "Playground chunk table={} part={} shard={} rows={} parquet_bytes={} scan_decode_seconds={:.3} parquet_encode_seconds={:.3} dfs_write_seconds={:.3}",
            report.table_name,
            timing.part_index,
            timing.shard_index,
            timing.row_count,
            timing.parquet_bytes,
            timing.scan_decode_elapsed.as_secs_f64(),
            timing.parquet_encode_elapsed.as_secs_f64(),
            timing.dfs_write_elapsed.as_secs_f64(),
        );
    }
}

fn profile_playground_tpcc_table_sample(
    ctx: &PackedExportContext,
    table: &ResolvedExportTable,
    row_limit: usize,
    profile_mode: PlaygroundScanDecodeProfileMode,
) -> Result<PlaygroundTpccCpuProfileReport> {
    assert!(row_limit > 0, "profile row limit must be positive");
    let row_schema = ExportRowSchema::new(&table.table_info)?;
    let mut columns = ExportColumns::from_schema_with_capacity(
        &row_schema,
        row_limit.min(crate::metadata::INITIAL_DATA_FILE_ROW_LIMIT),
    );
    let mut row_decoder = row_schema.into_decoder();
    let range = TableRowKeyRange::new(ctx.keyspace_id(), table.table_info.id);
    let shard_count = ctx.shard_count(&range);
    let scanner = ctx.scanner();
    let mut scan = PlaygroundScanDecodeProfile {
        mode: profile_mode,
        ..Default::default()
    };
    let mut decode_error = None;
    let scan_started = Instant::now();
    scanner
        .for_each_visible_kv_in_range(range.start(), range.end(), |key, _, value| {
            let result = columns.push_visible_key_value_for_playground_profile(
                &mut row_decoder,
                key,
                value,
                &mut scan,
            );
            if let Err(err) = result {
                decode_error = Some(err);
                return false;
            }
            scan.row_count < row_limit as u64
        })
        .map_err(|e| ErrorKind::RawMessage(e.to_string()))?;
    scan.scanner_elapsed = scan_started.elapsed();
    if let Some(err) = decode_error {
        return Err(err);
    }

    let batch = table
        .build_iceberg_table_batch(columns)?
        .into_fresh_field_ids()?;
    let mut parquet = PlaygroundParquetEncodeProfile::default();
    batch.encode_parquet_bytes_for_playground_profile(&mut parquet)?;
    Ok(PlaygroundTpccCpuProfileReport {
        table_name: format!("{}.{}", table.database_name, table.table_info.name.o),
        shard_count,
        row_limit,
        scan,
        parquet,
    })
}

fn seconds_per_row(elapsed: Duration, rows: u64) -> f64 {
    elapsed.as_secs_f64() / rows.max(1) as f64
}

fn print_playground_tpcc_cpu_profile_report(report: &PlaygroundTpccCpuProfileReport) {
    let rows = report.scan.row_count;
    let input_mib = (report.scan.key_bytes + report.scan.value_bytes) as f64 / 1_048_576.0;
    let parquet_mib = report.parquet.parquet_bytes as f64 / 1_048_576.0;
    eprintln!(
        "Playground profile_scan_decode table={} mode={} shards={} sample_rows={} row_limit={} key_bytes={} value_bytes={} scanner_total_seconds={:.6} scanner_outside_callback_seconds={:.6} callback_seconds_sum={:.6} rows_per_second={:.1}",
        report.table_name,
        report.scan.mode.label(),
        report.shard_count,
        rows,
        report.row_limit,
        report.scan.key_bytes,
        report.scan.value_bytes,
        report.scan.scanner_elapsed.as_secs_f64(),
        report.scan.scanner_outside_callback_elapsed().as_secs_f64(),
        report.scan.callback_elapsed.as_secs_f64(),
        rows as f64
            / report
                .scan
                .scanner_elapsed
                .as_secs_f64()
                .max(f64::MIN_POSITIVE),
    );
    eprintln!(
        "Playground profile_decode_breakdown table={} keyspace_strip_seconds={:.6} record_key_check_seconds={:.6} row_value_cut_seconds={:.6} row_value_cut_setup_seconds={:.6} row_value_cut_call_seconds={:.6} common_handle_decode_seconds={:.6} int_handle_decode_seconds={:.6} column_materialize_seconds={:.6} column_value_decode_seconds={:.6} column_materialize_overhead_seconds={:.6} column_append_seconds={:.6}",
        report.table_name,
        report.scan.keyspace_strip_elapsed.as_secs_f64(),
        report.scan.record_key_check_elapsed.as_secs_f64(),
        report.scan.row_value_cut_elapsed.as_secs_f64(),
        report.scan.row_value_cut_setup_elapsed.as_secs_f64(),
        report.scan.row_value_cut_call_elapsed.as_secs_f64(),
        report.scan.common_handle_decode_elapsed.as_secs_f64(),
        report.scan.int_handle_decode_elapsed.as_secs_f64(),
        report.scan.column_materialize_elapsed.as_secs_f64(),
        report.scan.column_value_decode_elapsed.as_secs_f64(),
        report
            .scan
            .column_materialize_overhead_elapsed()
            .as_secs_f64(),
        report.scan.column_append_elapsed.as_secs_f64(),
    );
    if report.scan.records_inner_materialize_detail() {
        print_playground_tpcc_materialize_profile_details(report);
    } else {
        print_playground_tpcc_outer_profile_notice(report);
    }
    print_playground_tpcc_append_profile_details(report);
    eprintln!(
        "Playground profile_parquet_encode table={} rows={} columns={} input_values={} parquet_bytes={} total_seconds={:.6} schema_seconds={:.6} writer_open_seconds={:.6} row_group_open_seconds={:.6} column_open_seconds={:.6} datum_conversion_seconds={:.6} column_write_seconds={:.6} column_close_seconds={:.6} row_group_finish_columns_seconds={:.6} row_group_close_seconds={:.6} file_finish_seconds={:.6}",
        report.table_name,
        report.parquet.row_count,
        report.parquet.column_count,
        report.parquet.input_value_count,
        report.parquet.parquet_bytes,
        report.parquet.total_elapsed.as_secs_f64(),
        report.parquet.schema_elapsed.as_secs_f64(),
        report.parquet.writer_open_elapsed.as_secs_f64(),
        report.parquet.row_group_open_elapsed.as_secs_f64(),
        report.parquet.column_open_elapsed.as_secs_f64(),
        report.parquet.datum_conversion_elapsed.as_secs_f64(),
        report.parquet.column_write_elapsed.as_secs_f64(),
        report.parquet.column_close_elapsed.as_secs_f64(),
        report
            .parquet
            .row_group_finish_columns_elapsed
            .as_secs_f64(),
        report.parquet.row_group_close_elapsed.as_secs_f64(),
        report.parquet.file_finish_elapsed.as_secs_f64(),
    );
    eprintln!(
        "Playground profile_rates table={} input_mib={:.3} parquet_mib={:.3} scan_input_mib_per_second={:.3} parquet_output_mib_per_second={:.3} callback_microseconds_per_row={:.3} parquet_microseconds_per_row={:.3}",
        report.table_name,
        input_mib,
        parquet_mib,
        input_mib
            / report
                .scan
                .scanner_elapsed
                .as_secs_f64()
                .max(f64::MIN_POSITIVE),
        parquet_mib
            / report
                .parquet
                .total_elapsed
                .as_secs_f64()
                .max(f64::MIN_POSITIVE),
        seconds_per_row(report.scan.callback_elapsed, rows) * 1_000_000.0,
        seconds_per_row(report.parquet.total_elapsed, rows) * 1_000_000.0,
    );
}

fn print_playground_tpcc_outer_profile_notice(report: &PlaygroundTpccCpuProfileReport) {
    eprintln!(
        "Playground profile_materialize_outer table={} mode={} inner_materialize_detail=disabled",
        report.table_name,
        report.scan.mode.label(),
    );
}

fn print_playground_tpcc_materialize_profile_details(report: &PlaygroundTpccCpuProfileReport) {
    eprintln!(
        "Playground profile_materialize_detail table={} row_cols_dict_get_seconds={:.6} column_value_decode_seconds={:.6} row_value_v2_conversion_estimate_seconds={:.6} row_value_v2_conversion_sampled_values={} row_value_v2_conversion_values={} row_value_datum_decode_estimate_seconds={:.6} row_value_datum_decode_sampled_values={} row_value_datum_decode_values={} value_decode_unattributed_seconds={:.6} materialize_non_lookup_overhead_seconds={:.6}",
        report.table_name,
        report.scan.row_cols_dict_get_elapsed.as_secs_f64(),
        report.scan.column_value_decode_elapsed.as_secs_f64(),
        report
            .scan
            .row_value_v2_conversion_estimated_elapsed()
            .as_secs_f64(),
        report.scan.row_value_v2_conversion_sampled_values,
        report.scan.row_value_v2_conversion_values,
        report
            .scan
            .row_value_datum_decode_estimated_elapsed()
            .as_secs_f64(),
        report.scan.row_value_datum_decode_sampled_values,
        report.scan.row_value_datum_decode_values,
        report
            .scan
            .column_value_decode_unattributed_elapsed()
            .as_secs_f64(),
        report
            .scan
            .column_materialize_non_lookup_overhead_elapsed()
            .as_secs_f64(),
    );
    eprintln!(
        "Playground profile_materialize_push_detail table={} direct_push_sampled_estimate_seconds={:.6} direct_push_sampled_values={} direct_push_values={} row_value_direct_push_estimate_seconds={:.6} row_value_direct_push_sampled_values={} row_value_direct_push_values={} handle_direct_push_estimate_seconds={:.6} handle_direct_push_sampled_values={} handle_direct_push_values={} materialize_unattributed_after_direct_push_estimate_seconds={:.6}",
        report.table_name,
        report
            .scan
            .column_direct_push_estimated_elapsed()
            .as_secs_f64(),
        report.scan.column_direct_push_sampled_values,
        report.scan.column_direct_push_values,
        report
            .scan
            .row_value_direct_push_estimated_elapsed()
            .as_secs_f64(),
        report.scan.row_value_direct_push_sampled_values,
        report.scan.row_value_direct_push_values,
        report
            .scan
            .handle_direct_push_estimated_elapsed()
            .as_secs_f64(),
        report.scan.handle_direct_push_sampled_values,
        report.scan.handle_direct_push_values,
        report
            .scan
            .materialize_unattributed_after_direct_push_estimate_elapsed()
            .as_secs_f64(),
    );
    eprintln!(
        "Playground profile_materialize_residual_detail table={} common_handle_materialize_estimate_seconds={:.6} common_handle_materialize_sampled_values={} common_handle_materialize_values={} int_handle_materialize_estimate_seconds={:.6} int_handle_materialize_sampled_values={} int_handle_materialize_values={} materialize_control_flow_estimate_seconds={:.6}",
        report.table_name,
        report
            .scan
            .common_handle_materialize_estimated_elapsed()
            .as_secs_f64(),
        report.scan.common_handle_materialize_sampled_values,
        report.scan.common_handle_materialize_values,
        report
            .scan
            .int_handle_materialize_estimated_elapsed()
            .as_secs_f64(),
        report.scan.int_handle_materialize_sampled_values,
        report.scan.int_handle_materialize_values,
        report
            .scan
            .materialize_control_flow_estimated_elapsed()
            .as_secs_f64(),
    );
}

fn print_playground_tpcc_append_profile_details(report: &PlaygroundTpccCpuProfileReport) {
    eprintln!(
        "Playground profile_append_detail table={} append_total_seconds={:.6} append_shape_check_seconds={:.6} append_value_push_seconds={:.6} append_other_overhead_seconds={:.6}",
        report.table_name,
        report.scan.column_append_elapsed.as_secs_f64(),
        report.scan.column_append_shape_check_elapsed.as_secs_f64(),
        report.scan.column_append_value_push_elapsed.as_secs_f64(),
        report
            .scan
            .column_append_other_overhead_elapsed()
            .as_secs_f64(),
    );
}

#[derive(Clone, Debug)]
struct PlaygroundTpccOverlapTableSpec {
    table_name: String,
    max_parallel_scans: usize,
    max_parallel_writes: usize,
    ranges_per_shard: usize,
}

impl PlaygroundTpccOverlapTableSpec {
    fn new(
        table_name: impl Into<String>,
        max_parallel_scans: usize,
        max_parallel_writes: usize,
        ranges_per_shard: usize,
    ) -> Self {
        Self {
            table_name: table_name.into(),
            max_parallel_scans,
            max_parallel_writes,
            ranges_per_shard,
        }
    }

    fn worker_slots(&self) -> usize {
        self.max_parallel_scans + self.max_parallel_writes
    }

    fn publish_options(&self) -> PlaygroundTpccPublishOptions {
        PlaygroundTpccPublishOptions::byte_split_with_concurrency(
            self.ranges_per_shard,
            self.max_parallel_scans,
            self.max_parallel_writes,
        )
    }
}

fn playground_tpcc_overlap_table_specs() -> Vec<PlaygroundTpccOverlapTableSpec> {
    env::var("PACKED_TO_ICEBERG_PLAYGROUND_OVERLAP_TABLES")
        .ok()
        .map(|value| {
            value
                .split(',')
                .filter(|spec| !spec.trim().is_empty())
                .map(parse_playground_tpcc_overlap_table_spec)
                .collect()
        })
        .unwrap_or_else(|| {
            vec![
                PlaygroundTpccOverlapTableSpec::new("order_line", 6, 2, 8),
                PlaygroundTpccOverlapTableSpec::new("orders", 1, 1, 8),
            ]
        })
}

fn parse_playground_tpcc_overlap_table_spec(spec: &str) -> PlaygroundTpccOverlapTableSpec {
    let parts = spec.trim().split(':').collect::<Vec<_>>();
    assert!(
        parts.len() == 4,
        "overlap table spec must be table:scan_workers:write_workers:ranges_per_shard"
    );
    PlaygroundTpccOverlapTableSpec::new(
        parts[0],
        parts[1].parse::<usize>().unwrap(),
        parts[2].parse::<usize>().unwrap(),
        parts[3].parse::<usize>().unwrap(),
    )
}

fn assert_playground_tpcc_overlap_specs(specs: &[PlaygroundTpccOverlapTableSpec]) {
    assert!(
        !specs.is_empty(),
        "overlap playground needs at least one table"
    );
    let total_worker_slots = specs
        .iter()
        .map(PlaygroundTpccOverlapTableSpec::worker_slots)
        .sum::<usize>();
    assert!(
        total_worker_slots <= crate::metadata::INITIAL_DATA_FILE_PLAYGROUND_MAX_CONCURRENCY,
        "overlap worker slots {total_worker_slots} exceed the ten-core playground cap"
    );
    let mut names = std::collections::BTreeSet::new();
    for spec in specs {
        assert!(
            names.insert(spec.table_name.to_ascii_lowercase()),
            "overlap table {} is listed more than once",
            spec.table_name
        );
    }
}

fn publish_playground_tpcc_overlap_table(
    dfs: Arc<dyn Dfs>,
    packed: PackedBackup,
    spec: PlaygroundTpccOverlapTableSpec,
    warehouse_root: &str,
) -> PlaygroundTpccTableExportReport {
    let mut ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
    let dbs = block_on(ctx.load_schema()).unwrap();
    let table = resolve_real_tpcc_business_table(&mut ctx, &dbs, &spec.table_name);
    publish_playground_tpcc_table_with_options(
        dfs.as_ref(),
        &mut ctx,
        &table,
        warehouse_root,
        &spec.publish_options(),
    )
}

fn publish_playground_tpcc_overlap_tables(
    dfs: Arc<dyn Dfs>,
    packed: &PackedBackup,
    specs: &[PlaygroundTpccOverlapTableSpec],
    warehouse_root: &str,
) -> Vec<PlaygroundTpccTableExportReport> {
    let handles = specs
        .iter()
        .cloned()
        .enumerate()
        .map(|(spec_index, spec)| {
            let dfs = dfs.clone();
            let packed = packed.clone();
            let warehouse_root = warehouse_root.to_owned();
            std::thread::spawn(move || {
                let report =
                    publish_playground_tpcc_overlap_table(dfs, packed, spec, &warehouse_root);
                (spec_index, report)
            })
        })
        .collect::<Vec<_>>();
    let mut reports = (0..specs.len()).map(|_| None).collect::<Vec<_>>();
    for handle in handles {
        let (spec_index, report) = handle.join().unwrap();
        reports[spec_index] = Some(report);
    }
    reports.into_iter().map(Option::unwrap).collect()
}

fn print_playground_tpcc_overlap_report(
    specs: &[PlaygroundTpccOverlapTableSpec],
    reports: &[PlaygroundTpccTableExportReport],
    elapsed: Duration,
    warehouse_root: &str,
) {
    let total_worker_slots = specs
        .iter()
        .map(PlaygroundTpccOverlapTableSpec::worker_slots)
        .sum::<usize>();
    let sequential_seconds = reports
        .iter()
        .map(|report| report.elapsed.as_secs_f64())
        .sum::<f64>();
    let slowest = reports.iter().max_by_key(|report| report.elapsed).unwrap();
    eprintln!(
        "Playground tpcc300 overlap export: tables={} total_worker_slots={} elapsed_seconds={:.3} sequential_table_seconds={:.3} overlap_saved_seconds={:.3} slowest_table={} slowest_seconds={:.3} warehouse_root={}",
        reports.len(),
        total_worker_slots,
        elapsed.as_secs_f64(),
        sequential_seconds,
        sequential_seconds - elapsed.as_secs_f64(),
        slowest.table_name,
        slowest.elapsed.as_secs_f64(),
        warehouse_root,
    );
    for (spec, report) in specs.iter().zip(reports) {
        eprintln!(
            "Playground overlap_table table={} scan_workers={} write_workers={} ranges_per_shard={} elapsed_seconds={:.3} rows={} parquet_files={}",
            report.table_name,
            spec.max_parallel_scans,
            spec.max_parallel_writes,
            spec.ranges_per_shard,
            report.elapsed.as_secs_f64(),
            report.row_count,
            report.parquet_files,
        );
    }
}

fn playground_budget_cannot_complete(
    elapsed: Duration,
    reports: &[PlaygroundTpccTableExportReport],
    remaining_tables: usize,
    budget: Duration,
) -> bool {
    if reports.is_empty() || remaining_tables == 0 {
        return false;
    }
    let average_seconds = elapsed.as_secs_f64() / reports.len() as f64;
    elapsed.as_secs_f64() + average_seconds * remaining_tables as f64 > budget.as_secs_f64()
}

fn write_data(wb: WriteBatch, applier_tx: &mpsc::Sender<ApplyTask>) {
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

fn schema_pairs(keyspace_id: u32, dbs: &[DbInfo]) -> Vec<(Vec<u8>, Vec<u8>)> {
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

fn table_supports_iceberg_batch(table: &TableInfo) -> bool {
    ExportRowSchema::new(table)
        .and_then(|schema| {
            schema
                .columns
                .iter()
                .map(TypeCodec::iceberg_field)
                .collect::<std::result::Result<Vec<_>, _>>()
                .map(|_| ())
        })
        .is_ok()
}

fn is_tpcc_business_table_name(table_name: &str) -> bool {
    matches!(
        table_name.to_ascii_lowercase().as_str(),
        "warehouse"
            | "district"
            | "customer"
            | "history"
            | "new_order"
            | "orders"
            | "order_line"
            | "stock"
            | "item"
    )
}

fn real_packed_meta_object_key() -> String {
    env::var("NATIVE_BR_REAL_PACKED_META_OBJECT_KEY").unwrap_or_else(|_| {
        "backup/tpcc300/7628844331459966093/_meta/20261504/070237.meta".to_owned()
    })
}

fn real_packed_meta_dfs() -> Arc<dyn Dfs> {
    new_dfs_from_config(DFSConfig {
        prefix: env::var("NATIVE_BR_REAL_PACKED_META_PREFIX").unwrap_or_default(),
        s3_endpoint: env::var("NATIVE_BR_REAL_PACKED_META_ENDPOINT")
            .unwrap_or_else(|_| "http://localhost:9000".to_owned()),
        s3_key_id: env::var("NATIVE_BR_REAL_PACKED_META_ACCESS_KEY")
            .unwrap_or_else(|_| "minioadmin".to_owned()),
        s3_secret_key: env::var("NATIVE_BR_REAL_PACKED_META_SECRET_KEY")
            .unwrap_or_else(|_| "minioadmin".to_owned()),
        s3_bucket: env::var("NATIVE_BR_REAL_PACKED_META_BUCKET")
            .unwrap_or_else(|_| "juncen-native-br".to_owned()),
        s3_region: env::var("NATIVE_BR_REAL_PACKED_META_REGION")
            .unwrap_or_else(|_| "local".to_owned()),
        ..Default::default()
    })
}

fn real_packed_export_context() -> PackedExportContext {
    let dfs = real_packed_meta_dfs();
    let packed =
        get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key()).unwrap();
    PackedExportContext::from_packed_backup(&packed, dfs, MasterKey::new(&[7u8; 32]))
}

struct RealPackedIcebergFixture {
    dfs: Arc<dyn Dfs>,
    ctx: PackedExportContext,
}

impl RealPackedIcebergFixture {
    fn new() -> Self {
        let dfs = real_packed_meta_dfs();
        let packed =
            get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key())
                .unwrap();
        let ctx = PackedExportContext::from_packed_backup(
            &packed,
            dfs.clone(),
            MasterKey::new(&[7u8; 32]),
        );
        Self { dfs, ctx }
    }

    fn dfs(&self) -> &dyn Dfs {
        self.dfs.as_ref()
    }

    fn preferred_iceberg_batch(&mut self) -> (ResolvedExportTable, IcebergColumnBatch) {
        let table = self.preferred_iceberg_table();
        let batch = block_on(self.ctx.build_iceberg_table_batch(&table)).unwrap();
        (table, batch)
    }

    fn table_object_key(&self, table: &ResolvedExportTable) -> String {
        format!(
            "tmp/packed-to-iceberg/{}/{}/{}",
            self.ctx.keyspace_id(),
            table.database_id,
            table.table_info.id,
        )
    }

    fn write_initial_data_file(
        &mut self,
        batch: &IcebergColumnBatch,
        table_object_key: &str,
    ) -> iceberg::spec::DataFile {
        let parquet = batch.encode_parquet_bytes().unwrap();
        let parquet_object_key =
            format!("{table_object_key}/data/00000-{}.parquet", Uuid::new_v4());
        let parquet_facts = self
            .dfs
            .get_runtime()
            .block_on(self.ctx.write_parquet_object(&parquet, parquet_object_key))
            .unwrap();
        self.ctx.describe_data_file(&parquet_facts).unwrap()
    }

    fn initial_append_metadata(
        &self,
        batch: &IcebergColumnBatch,
        table_object_key: &str,
        descriptor: &iceberg::spec::DataFile,
    ) -> IcebergSpecTableMetadata {
        batch
            .build_initial_table_metadata(format!(
                "s3://{}/{}",
                self.dfs.get_storage_name(),
                table_object_key,
            ))
            .unwrap()
            .with_initial_append_snapshot_files(std::slice::from_ref(descriptor))
            .unwrap()
    }

    fn write_initial_snapshot_manifests(
        &mut self,
        metadata: &IcebergSpecTableMetadata,
        descriptor: &iceberg::spec::DataFile,
    ) -> IcebergSnapshotManifestFacts {
        self.dfs
            .get_runtime()
            .block_on(
                self.ctx.write_initial_snapshot_manifest_files(
                    metadata,
                    std::slice::from_ref(descriptor),
                ),
            )
            .unwrap()
    }

    fn preferred_iceberg_table(&mut self) -> ResolvedExportTable {
        let dbs = block_on(self.ctx.load_schema()).unwrap();
        let (database_name, table_name) = dbs
            .iter()
            .flat_map(|db| {
                db.tables
                    .iter()
                    .filter(|table| table_supports_iceberg_batch(table))
                    .map(move |table| (&db.name.o, &table.name.o))
            })
            .find(|(_, table_name)| table_name.eq_ignore_ascii_case("warehouse"))
            .or_else(|| {
                dbs.iter().find_map(|db| {
                    db.tables
                        .iter()
                        .find(|table| table_supports_iceberg_batch(table))
                        .map(|table| (&db.name.o, &table.name.o))
                })
            })
            .unwrap();
        block_on(
            self.ctx
                .load_resolved_export_tables(&[ExportTableTarget::new(
                    database_name.clone(),
                    table_name.clone(),
                )]),
        )
        .unwrap()
        .remove(0)
    }
}

fn duckdb_bin_path() -> String {
    env::var("NATIVE_BR_DUCKDB_BIN").unwrap_or_else(|_| "/workspace/ext-bin/duckdb".to_owned())
}

fn duckdb_s3_endpoint() -> (String, bool) {
    let endpoint = env::var("NATIVE_BR_REAL_PACKED_META_ENDPOINT")
        .unwrap_or_else(|_| "http://localhost:9000".to_owned());
    let use_ssl = endpoint.starts_with("https://");
    let stripped = endpoint
        .trim_start_matches("http://")
        .trim_start_matches("https://")
        .to_owned();
    (stripped, use_ssl)
}

fn duckdb_count_rows_from_iceberg_metadata_location(metadata_location: &str) -> u64 {
    let (endpoint, use_ssl) = duckdb_s3_endpoint();
    let sql = format!(
        "INSTALL httpfs; \
         LOAD httpfs; \
         INSTALL iceberg; \
         LOAD iceberg; \
         SET s3_endpoint='{endpoint}'; \
         SET s3_access_key_id='{access_key}'; \
         SET s3_secret_access_key='{secret_key}'; \
         SET s3_region='{region}'; \
         SET s3_url_style='path'; \
         SET s3_use_ssl={use_ssl}; \
         SELECT count(*) FROM iceberg_scan('{metadata_location}');",
        access_key = env::var("NATIVE_BR_REAL_PACKED_META_ACCESS_KEY")
            .unwrap_or_else(|_| "minioadmin".to_owned()),
        secret_key = env::var("NATIVE_BR_REAL_PACKED_META_SECRET_KEY")
            .unwrap_or_else(|_| "minioadmin".to_owned()),
        region =
            env::var("NATIVE_BR_REAL_PACKED_META_REGION").unwrap_or_else(|_| "local".to_owned()),
    );
    let output = std::process::Command::new(duckdb_bin_path())
        .args(["-csv", "-noheader", "-c", &sql])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "duckdb failed: stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    String::from_utf8(output.stdout)
        .unwrap()
        .trim()
        .parse()
        .unwrap()
}

fn real_non_empty_iceberg_export(
    ctx: &mut PackedExportContext,
) -> (ResolvedExportTable, IcebergColumnBatch) {
    let dbs = block_on(ctx.load_schema()).unwrap();
    let mut targets: Vec<(String, String)> = dbs
        .iter()
        .flat_map(|db| {
            db.tables
                .iter()
                .filter(|table| table_supports_iceberg_batch(table))
                .map(move |table| (db.name.o.clone(), table.name.o.clone()))
        })
        .collect();
    targets.sort_by_key(|(database_name, table_name)| {
        (
            !is_tpcc_business_table_name(table_name),
            !table_name.eq_ignore_ascii_case("warehouse"),
            database_name.clone(),
            table_name.clone(),
        )
    });
    let mut empty_targets = Vec::new();
    for (database_name, table_name) in targets {
        let resolved = block_on(ctx.load_resolved_export_tables(&[ExportTableTarget::new(
            database_name.clone(),
            table_name.clone(),
        )]))
        .unwrap();
        let table = resolved.into_iter().next().unwrap();
        let batch = block_on(ctx.build_iceberg_table_batch(&table)).unwrap();
        if batch.row_count() > 0 {
            return (table, batch);
        }
        empty_targets.push(format!("{database_name}.{table_name}"));
    }
    panic!(
        "no non-empty Iceberg-supported table in real packed backup; checked {}",
        empty_targets.join(", ")
    );
}

fn tpcc_scaleout_priority(table_name: &str) -> usize {
    if table_name.eq_ignore_ascii_case("district") {
        0
    } else if table_name.eq_ignore_ascii_case("item") {
        1
    } else if table_name.eq_ignore_ascii_case("customer") {
        2
    } else if table_name.eq_ignore_ascii_case("history") {
        3
    } else if table_name.eq_ignore_ascii_case("orders") {
        4
    } else if table_name.eq_ignore_ascii_case("new_order") {
        5
    } else if table_name.eq_ignore_ascii_case("warehouse") {
        6
    } else if table_name.eq_ignore_ascii_case("stock") {
        7
    } else if table_name.eq_ignore_ascii_case("order_line") {
        8
    } else {
        9
    }
}

fn real_non_empty_shard_batched_iceberg_export(
    ctx: &mut PackedExportContext,
) -> (ResolvedExportTable, Vec<IcebergColumnBatch>) {
    let dbs = block_on(ctx.load_schema()).unwrap();
    let keyspace_id = ctx.keyspace_id();
    let mut targets = Vec::new();
    for db in &dbs {
        for table in db
            .tables
            .iter()
            .filter(|table| table_supports_iceberg_batch(table))
        {
            let range = TableRowKeyRange::new(keyspace_id, table.id);
            targets.push((
                db.name.o.clone(),
                table.name.o.clone(),
                ctx.shard_count(&range),
            ));
        }
    }
    targets.sort_by_key(|(database_name, table_name, shard_count)| {
        (
            !is_tpcc_business_table_name(table_name),
            *shard_count <= 1,
            tpcc_scaleout_priority(table_name),
            database_name.clone(),
            table_name.clone(),
        )
    });
    let mut rejected = Vec::new();
    for (database_name, table_name, shard_count) in targets {
        let resolved = block_on(ctx.load_resolved_export_tables(&[ExportTableTarget::new(
            database_name.clone(),
            table_name.clone(),
        )]))
        .unwrap();
        let table = resolved.into_iter().next().unwrap();
        let batches = block_on(ctx.build_iceberg_table_batches_by_shard(&table)).unwrap();
        let row_count: usize = batches.iter().map(IcebergColumnBatch::row_count).sum();
        if batches.len() > 1 && row_count > 0 {
            return (table, batches);
        }
        rejected.push(format!(
            "{database_name}.{table_name} shards={shard_count} batches={} rows={row_count}",
            batches.len()
        ));
    }
    panic!(
        "no non-empty multi-batch Iceberg-supported table in real packed backup; checked {}",
        rejected.join(", ")
    );
}

fn split_iceberg_columnar_batch(
    batch: &IcebergColumnBatch,
    chunk_size: usize,
) -> Vec<IcebergColumnBatch> {
    assert!(chunk_size > 0, "chunk_size must be positive");
    (0..batch.row_count())
        .step_by(chunk_size)
        .map(|start| {
            let end = (start + chunk_size).min(batch.row_count());
            IcebergColumnBatch {
                database_name: batch.database_name.clone(),
                table_name: batch.table_name.clone(),
                columns: batch
                    .columns
                    .iter()
                    .map(|column| IcebergColumn {
                        field: column.field.clone(),
                        values: column.values[start..end].to_vec(),
                    })
                    .collect(),
            }
        })
        .collect()
}

fn test_index_column(offset: isize, name: &str) -> IndexColumn {
    IndexColumn {
        name: CiStr {
            o: name.to_owned(),
            l: name.to_lowercase(),
        },
        offset,
        length: -1,
    }
}

fn test_primary_index(idx_cols: Vec<IndexColumn>) -> IndexInfo {
    IndexInfo {
        id: 1,
        idx_name: CiStr {
            o: "PRIMARY".to_owned(),
            l: "primary".to_owned(),
        },
        tbl_name: CiStr {
            o: "t".to_owned(),
            l: "t".to_owned(),
        },
        idx_cols,
        state: Default::default(),
        is_unique: true,
        is_primary: true,
        is_invisible: false,
        is_global: false,
        mv_index: None,
        vector_index: None,
        full_text_index: None,
    }
}

#[test]
fn playground_error_context_preserves_source_and_context_stack() {
    let origin: Error = ErrorKind::RawMessage("bad warehouse root".to_string()).into();
    assert!(matches!(origin.kind(), ErrorKind::RawMessage(_)));

    let source = dfs::Error::Other("put failed".to_owned());
    let wrapped = Err::<(), _>(source)
        .with_context("failed to write data file")
        .with_context("failed to publish table")
        .unwrap_err();
    assert!(matches!(wrapped.kind(), ErrorKind::Dfs(_)));
    assert!(std::error::Error::source(&wrapped).is_some());
    assert_eq!(
        wrapped
            .contexts()
            .iter()
            .map(|ctx| ctx.as_str())
            .collect::<Vec<_>>(),
        vec!["failed to write data file", "failed to publish table"]
    );
    assert_eq!(wrapped.to_string(), "failed to publish table");
}

#[test]
fn decode_row_reconstructs_pk_handle_column() {
    let table = TableInfo {
        pk_is_handle: true,
        ..test_table(vec![
            test_column(
                1,
                0,
                "id",
                FieldTypeTp::LongLong,
                (FieldTypeFlag::PRIMARY_KEY | FieldTypeFlag::NOT_NULL).bits(),
            ),
            test_column(2, 1, "name", FieldTypeTp::VarChar, 0),
        ])
    };
    let schema = ExportRowSchema::new(&table).unwrap();
    let value = encode_row(
        &mut EvalContext::default(),
        vec![Datum::Bytes(b"alice".to_vec())],
        &[2],
    )
    .unwrap();
    let mut key = Vec::new();
    append_row_key(&mut key, 42, 7).unwrap();

    assert_eq!(
        schema.decode_record_key_value(&key, &value).unwrap(),
        vec![Datum::I64(7), Datum::Bytes(b"alice".to_vec())]
    );
}

#[test]
fn decode_row_reconstructs_row_format_v2_values() {
    let pk_flag = FieldTypeFlag::PRIMARY_KEY.bits();
    let table = TableInfo {
        pk_is_handle: true,
        ..test_table(vec![
            test_column(1, 0, "id", FieldTypeTp::LongLong, pk_flag),
            test_column(2, 1, "name", FieldTypeTp::VarChar, 0),
            test_column(3, 2, "quantity", FieldTypeTp::LongLong, 0),
            test_column(4, 3, "note", FieldTypeTp::VarChar, 0),
            test_column(5, 4, "missing", FieldTypeTp::VarChar, 0),
        ])
    };
    let schema = ExportRowSchema::new(&table).unwrap();
    let value = encode_row_v2_for_test(vec![
        RowV2Column::new(2, "alice").with_tp(FieldTypeTp::VarChar),
        RowV2Column::new(3, 17).with_tp(FieldTypeTp::LongLong),
        RowV2Column::new(4, ScalarValue::Bytes(None)).with_tp(FieldTypeTp::VarChar),
    ]);
    let mut key = Vec::new();
    append_row_key(&mut key, 42, 7).unwrap();

    assert_eq!(
        schema.decode_record_key_value(&key, &value).unwrap(),
        vec![
            Datum::I64(7),
            Datum::Bytes(b"alice".to_vec()),
            Datum::I64(17),
            Datum::Null,
            Datum::Null,
        ]
    );
}

fn row_append_rollback_test_table() -> TableInfo {
    TableInfo {
        pk_is_handle: true,
        ..test_table(vec![
            test_column(
                1,
                0,
                "id",
                FieldTypeTp::LongLong,
                FieldTypeFlag::PRIMARY_KEY.bits(),
            ),
            test_column(2, 1, "name", FieldTypeTp::VarChar, 0),
            test_column(3, 2, "unsupported", FieldTypeTp::Enum, 0),
        ])
    }
}

#[test]
fn direct_row_append_rolls_back_partial_values_on_decode_error() {
    let table = row_append_rollback_test_table();
    let row_schema = ExportRowSchema::new(&table).unwrap();
    let mut columns = ExportColumns::from_schema_with_capacity(&row_schema, 2);
    let mut row_decoder = row_schema.into_decoder();

    columns
        .push_visible_key_value_with_decoder(
            &mut row_decoder,
            &visible_test_row_key(1),
            &encode_row_v1_for_test(vec![Datum::Bytes(b"ok".to_vec())], &[2]),
        )
        .unwrap();

    let bad_row =
        encode_row_v1_for_test(vec![Datum::Bytes(b"bad".to_vec()), Datum::I64(1)], &[2, 3]);
    columns
        .push_visible_key_value_with_decoder(&mut row_decoder, &visible_test_row_key(2), &bad_row)
        .unwrap_err();

    assert_eq!(columns.columns[0].values, vec![Datum::I64(1)]);
    assert_eq!(
        columns.columns[1].values,
        vec![Datum::Bytes(b"ok".to_vec())]
    );
    assert_eq!(columns.columns[2].values, vec![Datum::Null]);
}

#[test]
fn decode_row_reconstructs_common_handle_columns() {
    let table = TableInfo {
        is_common_handle: true,
        index_info: Some(vec![test_primary_index(vec![
            test_index_column(0, "tenant"),
            test_index_column(1, "id"),
        ])]),
        ..test_table(vec![
            test_column(1, 0, "tenant", FieldTypeTp::VarChar, 0),
            test_column(2, 1, "id", FieldTypeTp::LongLong, 0),
            test_column(3, 2, "name", FieldTypeTp::VarChar, 0),
        ])
    };
    let schema = ExportRowSchema::new(&table).unwrap();
    let handle = datum::encode_key(
        &mut EvalContext::default(),
        &[Datum::Bytes(b"acme".to_vec()), Datum::I64(9)],
    )
    .unwrap();
    let value = encode_row(
        &mut EvalContext::default(),
        vec![Datum::Bytes(b"bob".to_vec())],
        &[3],
    )
    .unwrap();
    let mut key = Vec::new();
    append_common_handle_row_key(&mut key, 42, &handle).unwrap();

    assert_eq!(
        schema.decode_record_key_value(&key, &value).unwrap(),
        vec![
            Datum::Bytes(b"acme".to_vec()),
            Datum::I64(9),
            Datum::Bytes(b"bob".to_vec())
        ]
    );
}

#[test]
fn playground_load_resolved_export_tables_from_tidb_meta() {
    let keyspace_id = 42;
    let dbs = vec![test_db(
        7,
        "Analytics",
        vec![test_named_table(
            19,
            "Orders",
            vec![test_column(1, 0, "id", FieldTypeTp::LongLong, 0)],
        )],
    )];
    let loaded = block_on(load_schema(
        Arc::new(MockKvScanner {
            pairs: schema_pairs(keyspace_id, &dbs),
        }),
        &ApiV2::get_keyspace_prefix_by_id(keyspace_id),
        TimeStamp::new(123),
    ))
    .unwrap();
    let resolved = loaded
        .as_slice()
        .resolve_export_tables(&[ExportTableTarget::new("analytics", "orders")])
        .unwrap();

    assert_eq!(resolved.len(), 1);
    assert_eq!(resolved[0].database_id, 7);
    assert_eq!(resolved[0].database_name, "Analytics");
    assert_eq!(resolved[0].table_info.id, 19);
    assert_eq!(resolved[0].table_info.name.o, "Orders");
}

#[test]
fn packed_export_context_uses_packed_backup_snapshot_scanner() {
    let keyspace_start = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID);
    let mut mid = keyspace_start.clone();
    mid.extend_from_slice(b"m");
    let keyspace_end = ApiV2::get_keyspace_end_by_id(KEYSPACE_ID);
    let mut packed = PackedBackup::new();
    packed.keyspace_id = KEYSPACE_ID;
    packed.backup_ts = 123;
    packed
        .shards
        .push(test_packed_shard(11, keyspace_start.clone(), mid.clone()));
    packed
        .shards
        .push(test_packed_shard(12, mid.clone(), keyspace_end.clone()));

    let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
    let ctx = PackedExportContext::from_packed_backup(&packed, dfs, MasterKey::new(&[7u8; 32]));

    assert_eq!(ctx.keyspace_id(), KEYSPACE_ID);
    assert_eq!(ctx.read_ts(), TimeStamp::new(123));
    assert_eq!(
        ctx.shard_count(&TableRowKeyRange::from_bounds(keyspace_start, keyspace_end)),
        2
    );
}

#[test]
fn packed_content_dfs_uses_only_recorded_file_ref_paths() {
    let stripped_key = "tpcc300/7628844331459966093/75/06763e214b4c001f.sst";
    let recorded_key = format!("backup/{stripped_key}");
    let inner = Arc::new(MockObjectDfs::new());
    inner.insert_object(&recorded_key, Bytes::from_static(b"recorded-path"));
    inner.insert_object(stripped_key, Bytes::from_static(b"stripped-path"));

    let mut packed = PackedBackup::new();
    let mut file_ref = kvenginepb::FileRef::new();
    file_ref.file_id = 7;
    file_ref.file_type = FileType::Sst as u32;
    file_ref.file_abs_path = recorded_key.clone();
    packed.content_file_refs.push(file_ref);

    let mut ctx =
        PackedExportContext::from_packed_backup(&packed, inner.clone(), MasterKey::new(&[7u8; 32]));
    let data = inner
        .get_runtime()
        .block_on(ctx.read_content_file(
            7,
            Options {
                file_type: FileType::Sst,
                ..Default::default()
            },
        ))
        .unwrap();

    assert_eq!(data, Bytes::from_static(b"recorded-path"));
}

#[test]
fn packed_content_dfs_requires_a_recorded_file_ref_path() {
    let inner = Arc::new(MockObjectDfs::new());
    let derived_key = inner.file_key(7, FileType::Sst);
    inner.insert_object(&derived_key, Bytes::from_static(b"derived-path"));

    let mut ctx = PackedExportContext::from_packed_backup(
        &PackedBackup::new(),
        inner.clone(),
        MasterKey::new(&[7u8; 32]),
    );
    let err = inner
        .get_runtime()
        .block_on(ctx.read_content_file(
            7,
            Options {
                file_type: FileType::Sst,
                ..Default::default()
            },
        ))
        .unwrap_err();

    match err {
        dfs::Error::Other(msg) => assert!(msg.contains("packed backup missing object key")),
        other => panic!("unexpected error: {other:?}"),
    }
}

#[test]
fn playground_scan_table_row_key_range_from_snapshot() {
    let table_id = 42;
    let other_table_id = 43;
    let (engine, applier_tx) = new_test_engine_api_v2();
    let mut common_handle_row_key = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID);
    let common_handle = datum::encode_key(
        &mut EvalContext::default(),
        &[Datum::Bytes(b"tenant-a".to_vec())],
    )
    .unwrap();
    append_common_handle_row_key(&mut common_handle_row_key, table_id, &common_handle).unwrap();
    let mut other_table_row_key = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID);
    append_row_key(&mut other_table_row_key, other_table_id, 7).unwrap();

    let mut wb = WriteBatch::default();
    wb.reset(1);
    let user_meta = UserMeta::new(1, 1).to_array();
    wb.put(
        WRITE_CF,
        &common_handle_row_key,
        b"row-42",
        0,
        &user_meta,
        1,
    );
    wb.put(WRITE_CF, &other_table_row_key, b"row-43", 0, &user_meta, 1);
    write_data(wb, &applier_tx);

    let shard = engine.get_shard(1).unwrap();
    let meta = ShardMeta::new(1, &shard.new_snap_access().display());
    let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
    let txn_chunk_manager = TxnChunkManager::new(
        vec![],
        dfs.clone(),
        BlockCache::None,
        None,
        with_pool_size(1),
        TxnChunkManagerConfig::default(),
    );
    let scanner = SnapshotKvScanner::new(
        TimeStamp::new(1),
        engine.clone(),
        vec![meta],
        new_default_snapshot_read_ctx(dfs, MasterKey::new(&[7u8; 32]), txn_chunk_manager),
    );

    let mut broad_start = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID);
    broad_start.extend_from_slice(&encode_row_key(table_id, i64::MIN));
    let broad_pairs = block_on(<SnapshotKvScanner as KvScanner>::scan(
        &scanner,
        &broad_start,
        &ApiV2::get_keyspace_end_by_id(KEYSPACE_ID),
        TimeStamp::new(1),
    ))
    .unwrap();

    let (start, end) = TableRowKeyRange::new(KEYSPACE_ID, table_id).into_bounds();
    let pairs = block_on(<SnapshotKvScanner as KvScanner>::scan(
        &scanner,
        &start,
        &end,
        TimeStamp::new(1),
    ))
    .unwrap();

    assert_eq!(
        broad_pairs,
        vec![
            (common_handle_row_key.clone(), b"row-42".to_vec()),
            (other_table_row_key, b"row-43".to_vec()),
        ]
    );
    assert_eq!(pairs, vec![(common_handle_row_key, b"row-42".to_vec())]);
}

#[test]
fn playground_scan_export_table_columns_from_snapshot() {
    let mut fixture = SnapshotOrdersFixture::new(true);
    let columns = fixture.scan_order_columns();

    assert_eq!(
        export_column_names(&columns),
        vec!["id".to_owned(), "name".to_owned()]
    );
    assert_eq!(columns.columns[0].values.len(), 1);
    assert_eq!(columns.columns[0].values, vec![Datum::I64(7)]);
    assert_eq!(
        columns.columns[1].values,
        vec![Datum::Bytes(b"alice".to_vec())]
    );
}

#[test]
fn playground_plan_table_row_key_splits_from_snapshot() {
    let mut fixture = SnapshotOrdersFixture::with_order_rows(
        &[
            (1, b"alice".as_ref()),
            (2, b"bob".as_ref()),
            (3, b"carol".as_ref()),
            (4, b"dave".as_ref()),
            (5, b"erin".as_ref()),
        ],
        true,
    );
    let table = fixture.resolve_orders();
    let plan = block_on(fixture.ctx.plan_table_row_key_splits(&table, 2)).unwrap();

    assert_eq!(plan.database_name, "Analytics");
    assert_eq!(plan.table_name, "Orders");
    assert_eq!(plan.shard_count, 1);
    assert_eq!(plan.target_rows_per_range, 2);
    assert_eq!(plan.row_count, 5);
    assert_eq!(split_plan_row_counts(&plan), vec![2, 2, 1]);
    assert_split_ranges_chain_within_shards(&plan);
    assert_eq!(
        rescan_split_plan_counts(&mut fixture.ctx, &table, &plan),
        vec![2, 2, 1]
    );

    fixture.ctx.enable_publish_row_key_splits(2).unwrap();
    let facts = fixture.publish_orders_under("warehouse/split-plan");
    let published = StoredPublishedIcebergTable::load(fixture.object_dfs.as_ref(), facts);
    let publish_report = fixture.ctx.last_publish_report().cloned().unwrap();

    published.assert_manifest_record_counts(&[2, 2, 1]);
    assert_eq!(
        publish_report
            .data_files
            .iter()
            .map(|timing| timing.row_count)
            .collect::<Vec<_>>(),
        vec![2, 2, 1]
    );
    let publish_plan = publish_report.row_key_split_plan.as_ref().unwrap();
    assert_eq!(publish_plan.shard_count, 1);
    assert_eq!(publish_plan.range_count, 3);
    assert_eq!(publish_plan.row_count, 5);
    assert_eq!(publish_plan.target_rows_per_range, 2);

    let reused_facts = block_on(
        fixture
            .ctx
            .publish_initial_table_under_with_row_key_split_plan(
                &table,
                "warehouse/reused-split-plan",
                &plan,
            ),
    )
    .unwrap();
    let reused_published =
        StoredPublishedIcebergTable::load(fixture.object_dfs.as_ref(), reused_facts);
    let reused_report = fixture.ctx.last_publish_report().unwrap();
    reused_published.assert_manifest_record_counts(&[2, 2, 1]);
    assert_eq!(
        reused_report.row_key_split_plan.as_ref().unwrap().elapsed,
        Duration::ZERO
    );
}

#[test]
fn playground_publish_max_file_rows_caps_snapshot_chunks() {
    let mut fixture = SnapshotOrdersFixture::with_order_rows(
        &[
            (1, b"alice".as_ref()),
            (2, b"bob".as_ref()),
            (3, b"carol".as_ref()),
        ],
        false,
    );
    fixture
        .ctx
        .set_playground_initial_data_file_row_limit(2)
        .unwrap();

    let facts = fixture.publish_orders_under("warehouse/max-file-rows");
    let published = StoredPublishedIcebergTable::load(fixture.object_dfs.as_ref(), facts);
    let publish_report = fixture.ctx.last_publish_report().unwrap();

    published.assert_manifest_record_counts(&[2, 1]);
    assert_eq!(
        publish_report
            .data_files
            .iter()
            .map(|timing| timing.row_count)
            .collect::<Vec<_>>(),
        vec![2, 1]
    );
}

#[test]
fn playground_build_iceberg_table_batch_from_packed_export_context() {
    let mut fixture = SnapshotOrdersFixture::new(false);
    let observed_timings = Arc::new(Mutex::new(Vec::new()));
    fixture.ctx.set_publish_progress_observer({
        let observed_timings = observed_timings.clone();
        move |timing| observed_timings.lock().unwrap().push(timing.clone())
    });
    let batch = fixture.build_orders_batch();
    let published = fixture.publish_orders_under("warehouse");
    fixture.ctx.clear_publish_progress_observer();
    let publish_report = fixture
        .ctx
        .last_publish_report()
        .unwrap()
        .data_files
        .clone();
    let observed_timings = observed_timings.lock().unwrap().clone();

    assert_eq!(batch.database_name, "Analytics");
    assert_eq!(batch.table_name, "Orders");
    assert_eq!(
        iceberg_fields(&batch),
        vec![
            test_iceberg_field(1, "id", true, IcebergSpecPrimitiveType::Long),
            test_iceberg_field(2, "name", false, IcebergSpecPrimitiveType::String),
        ]
    );
    assert_eq!(batch.row_count(), 1);
    assert_eq!(batch.columns[0].values, vec![Datum::I64(7)]);
    assert_eq!(
        batch.columns[1].values,
        vec![Datum::Bytes(b"alice".to_vec())]
    );
    assert_eq!(observed_timings.len(), 1);
    assert_eq!(observed_timings, publish_report);
    assert!(
        published
            .metadata_file
            .object_key
            .starts_with("warehouse/analytics/orders/metadata/00000-")
    );
    assert_eq!(
        published.metadata_file.location,
        format!("s3://mock-bucket/{}", published.metadata_file.object_key)
    );
}

#[test]
fn resolved_table_object_key_under_appends_normalized_names() {
    let table = ResolvedExportTable {
        database_id: 7,
        database_name: "Analytics".to_owned(),
        table_info: test_named_table(
            42,
            "Orders",
            vec![test_column(1, 0, "id", FieldTypeTp::LongLong, 0)],
        ),
    };

    assert_eq!(
        table.table_object_key_under("warehouse/exports").unwrap(),
        "warehouse/exports/analytics/orders"
    );
    table
        .table_object_key_under("warehouse//exports")
        .unwrap_err();
}

#[test]
fn build_iceberg_table_batch_maps_time_columns_to_timestamp_micros() {
    let table = ResolvedExportTable {
        database_id: 7,
        database_name: "tpcc".to_owned(),
        table_info: test_named_table(
            42,
            "orders",
            vec![
                test_column(
                    1,
                    0,
                    "o_id",
                    FieldTypeTp::LongLong,
                    FieldTypeFlag::NOT_NULL.bits(),
                ),
                test_column(
                    2,
                    1,
                    "o_entry_d",
                    FieldTypeTp::DateTime,
                    FieldTypeFlag::NOT_NULL.bits(),
                ),
                test_column(
                    3,
                    2,
                    "o_modified_at",
                    FieldTypeTp::Timestamp,
                    FieldTypeFlag::NOT_NULL.bits(),
                ),
            ],
        ),
    };
    let datetime = tidb_query_datatype::codec::mysql::Time::parse_datetime(
        &mut EvalContext::default(),
        "2024-04-20 13:14:15.123456",
        6,
        false,
    )
    .unwrap();
    let table_columns = table.table_info.cols.as_ref().unwrap();
    let rows = ExportColumns {
        columns: vec![
            export_column(table_columns[0].clone(), vec![Datum::I64(1)]),
            export_column(table_columns[1].clone(), vec![Datum::Time(datetime)]),
            export_column(table_columns[2].clone(), vec![Datum::Time(datetime)]),
        ],
    };

    let batch = table.build_iceberg_table_batch(rows).unwrap();
    let fresh = batch.with_fresh_field_ids().unwrap();
    let parquet = fresh.encode_parquet_bytes().unwrap();
    let reader = SerializedFileReader::new(parquet.bytes.clone()).unwrap();
    let schema_fields = reader.metadata().file_metadata().schema().get_fields();
    let row = reader.get_row_iter(None).unwrap().next().unwrap().unwrap();
    let expected_micros =
        NaiveDateTime::parse_from_str("2024-04-20 13:14:15.123456", "%Y-%m-%d %H:%M:%S%.f")
            .unwrap()
            .and_utc()
            .timestamp_micros();

    for field_idx in [1, 2] {
        assert_eq!(
            batch.columns[field_idx].field.field_type.as_ref(),
            &IcebergSpecType::Primitive(IcebergSpecPrimitiveType::Timestamp)
        );
        assert_eq!(batch.columns[field_idx].values[0], Datum::Time(datetime));
        assert_eq!(
            row.get_timestamp_micros(field_idx).unwrap(),
            expected_micros
        );
        assert_eq!(
            schema_fields[field_idx].get_basic_info().logical_type(),
            Some(ParquetLogicalType::Timestamp {
                is_adjusted_to_u_t_c: false,
                unit: ParquetTimeUnit::MICROS(Default::default()),
            })
        );
    }
}

#[test]
#[ignore = "requires local MinIO real packed backup"]
fn playground_load_resolved_export_tables_from_real_packed_export_context() {
    test_util::init_log_for_test();

    let mut ctx = real_packed_export_context();
    let dbs = block_on(ctx.load_schema()).unwrap();
    let db = dbs.iter().find(|db| !db.tables.is_empty()).unwrap();
    let table = &db.tables[0];
    let resolved = block_on(ctx.load_resolved_export_tables(&[ExportTableTarget::new(
        db.name.o.clone(),
        table.name.o.clone(),
    )]))
    .unwrap();

    assert_eq!(resolved.len(), 1);
    assert_eq!(resolved[0].database_name, db.name.o);
    assert_eq!(resolved[0].table_info.name.o, table.name.o);
}

#[test]
#[ignore = "requires local MinIO real packed backup"]
fn playground_scan_export_table_columns_from_real_packed_export_context() {
    test_util::init_log_for_test();

    let mut ctx = real_packed_export_context();
    let dbs = block_on(ctx.load_schema()).unwrap();
    let (database_name, table_name) = dbs
        .iter()
        .flat_map(|db| {
            db.tables
                .iter()
                .map(move |table| (&db.name.o, &table.name.o))
        })
        .find(|(_, table_name)| table_name.eq_ignore_ascii_case("warehouse"))
        .or_else(|| {
            dbs.iter()
                .find_map(|db| db.tables.first().map(|table| (&db.name.o, &table.name.o)))
        })
        .unwrap();
    let resolved = block_on(ctx.load_resolved_export_tables(&[ExportTableTarget::new(
        database_name.clone(),
        table_name.clone(),
    )]))
    .unwrap();
    let columns = block_on(ctx.scan_table_columns(&resolved[0])).unwrap();

    assert_eq!(resolved.len(), 1);
    assert_eq!(resolved[0].database_name, *database_name);
    assert_eq!(resolved[0].table_info.name.o, *table_name);
    assert!(!columns.columns.is_empty());
}

#[test]
#[ignore = "requires local MinIO real packed backup"]
fn playground_build_iceberg_table_batch_from_real_packed_export_context() {
    test_util::init_log_for_test();

    let mut ctx = real_packed_export_context();
    let dbs = block_on(ctx.load_schema()).unwrap();
    let (database_name, table_name) = dbs
        .iter()
        .flat_map(|db| {
            db.tables
                .iter()
                .filter(|table| table_supports_iceberg_batch(table))
                .map(move |table| (&db.name.o, &table.name.o))
        })
        .find(|(_, table_name)| table_name.eq_ignore_ascii_case("warehouse"))
        .or_else(|| {
            dbs.iter().find_map(|db| {
                db.tables
                    .iter()
                    .find(|table| table_supports_iceberg_batch(table))
                    .map(|table| (&db.name.o, &table.name.o))
            })
        })
        .unwrap();
    let resolved = block_on(ctx.load_resolved_export_tables(&[ExportTableTarget::new(
        database_name.clone(),
        table_name.clone(),
    )]))
    .unwrap();
    let batch = block_on(ctx.build_iceberg_table_batch(&resolved[0])).unwrap();

    assert_eq!(resolved.len(), 1);
    assert_eq!(batch.database_name, *database_name);
    assert_eq!(batch.table_name, *table_name);
    assert!(!batch.columns.is_empty());
    assert!(
        batch
            .columns
            .iter()
            .all(|column| column.values.len() == batch.row_count())
    );
}

#[test]
#[ignore = "requires local MinIO real packed backup"]
fn playground_real_tpcc_business_tables_are_schema_supported_for_iceberg_batches() {
    test_util::init_log_for_test();

    let mut ctx = real_packed_export_context();
    let dbs = block_on(ctx.load_schema()).unwrap();
    let business_tables = dbs
        .iter()
        .flat_map(|db| {
            db.tables
                .iter()
                .filter(|table| is_tpcc_business_table_name(&table.name.o))
                .map(move |table| (db.name.o.clone(), table.name.o.clone(), table))
        })
        .collect::<Vec<_>>();
    let unsupported = business_tables
        .iter()
        .filter(|(_, _, table)| !table_supports_iceberg_batch(table))
        .map(|(database_name, table_name, _)| format!("{database_name}.{table_name}"))
        .collect::<Vec<_>>();
    let found_names = business_tables
        .iter()
        .map(|(_, table_name, _)| table_name.to_ascii_lowercase())
        .collect::<std::collections::BTreeSet<_>>();
    let expected_names = [
        "warehouse",
        "district",
        "customer",
        "history",
        "new_order",
        "orders",
        "order_line",
        "stock",
        "item",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect::<std::collections::BTreeSet<_>>();

    assert_eq!(found_names, expected_names);
    assert!(
        unsupported.is_empty(),
        "real TPCC business tables still blocked at Iceberg batch seam: {}",
        unsupported.join(", ")
    );
}

#[test]
#[ignore = "requires local MinIO real packed backup plus DuckDB"]
fn playground_duckdb_reads_orders_datetime_export_from_real_packed_backup() {
    test_util::init_log_for_test();

    let dfs = real_packed_meta_dfs();
    let packed =
        get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key()).unwrap();
    let mut ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
    let dbs = block_on(ctx.load_schema()).unwrap();
    let database_name = dbs
        .iter()
        .find_map(|db| {
            db.tables
                .iter()
                .find(|table| table.name.o.eq_ignore_ascii_case("orders"))
                .map(|_| db.name.o.clone())
        })
        .expect("real packed backup should expose an orders table");
    let resolved = block_on(
        ctx.load_resolved_export_tables(&[ExportTableTarget::new(database_name, "orders")]),
    )
    .unwrap();
    let batch = block_on(ctx.build_iceberg_table_batch(&resolved[0])).unwrap();
    let datetime_field = batch
        .columns
        .iter()
        .map(|column| &column.field)
        .find(|field| field.name.eq_ignore_ascii_case("o_entry_d"))
        .unwrap();
    let warehouse_root = format!("tmp/packed-to-iceberg-datetime/{}", packed.keyspace_id);
    let facts = dfs
        .get_runtime()
        .block_on(ctx.publish_initial_table_under(&resolved[0], &warehouse_root))
        .unwrap();

    assert_eq!(
        datetime_field.field_type.as_ref(),
        &IcebergSpecType::Primitive(IcebergSpecPrimitiveType::Timestamp)
    );
    assert!(batch.row_count() > 0, "tpcc.orders should not be empty");
    assert_eq!(
        duckdb_count_rows_from_iceberg_metadata_location(&facts.metadata_file.location),
        batch.row_count() as u64
    );
}

#[test]
#[ignore = "requires local MinIO real packed backup"]
fn playground_encode_iceberg_table_batch_as_parquet_bytes_from_real_packed_export_context() {
    test_util::init_log_for_test();

    let mut ctx = real_packed_export_context();
    let dbs = block_on(ctx.load_schema()).unwrap();
    let (database_name, table_name) = dbs
        .iter()
        .flat_map(|db| {
            db.tables
                .iter()
                .filter(|table| table_supports_iceberg_batch(table))
                .map(move |table| (&db.name.o, &table.name.o))
        })
        .find(|(_, table_name)| table_name.eq_ignore_ascii_case("warehouse"))
        .or_else(|| {
            dbs.iter().find_map(|db| {
                db.tables
                    .iter()
                    .find(|table| table_supports_iceberg_batch(table))
                    .map(|table| (&db.name.o, &table.name.o))
            })
        })
        .unwrap();
    let resolved = block_on(ctx.load_resolved_export_tables(&[ExportTableTarget::new(
        database_name.clone(),
        table_name.clone(),
    )]))
    .unwrap();
    let batch = block_on(ctx.build_iceberg_table_batch(&resolved[0])).unwrap();
    let fresh = batch.with_fresh_field_ids().unwrap();
    let parquet = fresh.encode_parquet_bytes().unwrap();
    let reader = SerializedFileReader::new(parquet.bytes.clone()).unwrap();
    let schema_fields = reader.metadata().file_metadata().schema().get_fields();
    let metadata = IcebergSpecTableMetadataBuilder::from_table_creation(
        fresh
            .to_iceberg_table_creation(format!(
                "s3://mock-bucket/warehouse/{}/{}",
                fresh.database_name.to_lowercase(),
                fresh.table_name.to_lowercase(),
            ))
            .unwrap(),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata;

    assert_eq!(resolved.len(), 1);
    assert_eq!(fresh.database_name, *database_name);
    assert_eq!(fresh.table_name, *table_name);
    assert_eq!(
        reader.metadata().file_metadata().num_rows(),
        i64::try_from(parquet.row_count).unwrap()
    );
    assert_eq!(schema_fields.len(), fresh.columns.len());
    for (parquet_field, column) in schema_fields.iter().zip(fresh.columns.iter()) {
        let field = &column.field;
        assert_eq!(parquet_field.get_basic_info().id(), field.id);
        assert_eq!(
            metadata
                .current_schema()
                .field_by_id(field.id)
                .unwrap()
                .name,
            field.name
        );
    }
}

#[test]
#[ignore = "requires local MinIO real packed backup"]
fn playground_write_iceberg_parquet_bytes_to_object_key_from_real_packed_backup() {
    test_util::init_log_for_test();

    let dfs = real_packed_meta_dfs();
    let packed =
        get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key()).unwrap();
    let mut ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
    let dbs = block_on(ctx.load_schema()).unwrap();
    let (database_name, table_name) = dbs
        .iter()
        .flat_map(|db| {
            db.tables
                .iter()
                .filter(|table| table_supports_iceberg_batch(table))
                .map(move |table| (&db.name.o, &table.name.o))
        })
        .find(|(_, table_name)| table_name.eq_ignore_ascii_case("warehouse"))
        .or_else(|| {
            dbs.iter().find_map(|db| {
                db.tables
                    .iter()
                    .find(|table| table_supports_iceberg_batch(table))
                    .map(|table| (&db.name.o, &table.name.o))
            })
        })
        .unwrap();
    let resolved = block_on(ctx.load_resolved_export_tables(&[ExportTableTarget::new(
        database_name.clone(),
        table_name.clone(),
    )]))
    .unwrap();
    let batch = block_on(ctx.build_iceberg_table_batch(&resolved[0])).unwrap();
    let parquet = batch.encode_parquet_bytes().unwrap();
    let object_key = format!(
        "tmp/packed-to-iceberg/{}/{}/{}.parquet",
        packed.keyspace_id, resolved[0].database_id, resolved[0].table_info.id,
    );
    let facts = dfs
        .get_runtime()
        .block_on(ctx.write_parquet_object(&parquet, object_key.clone()))
        .unwrap();
    let stored = dfs
        .get_runtime()
        .block_on(dfs.get_object(
            object_key.clone(),
            object_key.clone(),
            GetObjectOptions::default(),
        ))
        .unwrap();

    assert_eq!(facts.object_key, object_key);
    assert_eq!(facts.file_size_bytes, parquet.bytes.len() as u64);
    assert_eq!(facts.row_count, parquet.row_count);
    assert_eq!(stored, parquet.bytes);
}

#[test]
#[ignore = "requires local MinIO real packed backup"]
fn playground_describe_iceberg_data_file_for_s3_dfs_from_real_packed_backup() {
    test_util::init_log_for_test();

    let dfs = real_packed_meta_dfs();
    let packed =
        get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key()).unwrap();
    let mut ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
    let dbs = block_on(ctx.load_schema()).unwrap();
    let (database_name, table_name) = dbs
        .iter()
        .flat_map(|db| {
            db.tables
                .iter()
                .filter(|table| table_supports_iceberg_batch(table))
                .map(move |table| (&db.name.o, &table.name.o))
        })
        .find(|(_, table_name)| table_name.eq_ignore_ascii_case("warehouse"))
        .or_else(|| {
            dbs.iter().find_map(|db| {
                db.tables
                    .iter()
                    .find(|table| table_supports_iceberg_batch(table))
                    .map(|table| (&db.name.o, &table.name.o))
            })
        })
        .unwrap();
    let resolved = block_on(ctx.load_resolved_export_tables(&[ExportTableTarget::new(
        database_name.clone(),
        table_name.clone(),
    )]))
    .unwrap();
    let batch = block_on(ctx.build_iceberg_table_batch(&resolved[0])).unwrap();
    let parquet = batch.encode_parquet_bytes().unwrap();
    let object_key = format!(
        "tmp/packed-to-iceberg/{}/{}/{}.parquet",
        packed.keyspace_id, resolved[0].database_id, resolved[0].table_info.id,
    );
    let facts = dfs
        .get_runtime()
        .block_on(ctx.write_parquet_object(&parquet, object_key.clone()))
        .unwrap();

    let descriptor = ctx.describe_data_file(&facts).unwrap();

    assert_eq!(
        descriptor.file_path(),
        format!("s3://{}/{}", dfs.get_storage_name(), object_key)
    );
    assert_eq!(descriptor.file_format(), IcebergSpecDataFileFormat::Parquet);
    assert_eq!(descriptor.file_size_in_bytes(), parquet.bytes.len() as u64);
    assert_eq!(descriptor.record_count(), parquet.row_count as u64);
}

#[test]
fn playground_build_iceberg_table_batch_from_export_columns() {
    let resolved = ResolvedExportTable {
        database_id: 7,
        database_name: "Analytics".to_owned(),
        table_info: TableInfo {
            pk_is_handle: true,
            ..test_named_table(
                19,
                "Orders",
                vec![
                    test_column(
                        1,
                        0,
                        "id",
                        FieldTypeTp::LongLong,
                        (FieldTypeFlag::PRIMARY_KEY | FieldTypeFlag::NOT_NULL).bits(),
                    ),
                    test_column(2, 1, "tax", FieldTypeTp::NewDecimal, 0),
                    test_column(3, 2, "name", FieldTypeTp::VarChar, 0),
                ],
            )
        },
    };
    let table_columns = resolved.table_info.cols.as_ref().unwrap();
    let batch = resolved
        .build_iceberg_table_batch(ExportColumns {
            columns: vec![
                export_column(table_columns[0].clone(), vec![Datum::I64(7)]),
                export_column(
                    table_columns[1].clone(),
                    vec![Datum::Dec("0.0725".parse().unwrap())],
                ),
                export_column(
                    table_columns[2].clone(),
                    vec![Datum::Bytes(b"alice".to_vec())],
                ),
            ],
        })
        .unwrap();

    assert_eq!(batch.database_name, "Analytics");
    assert_eq!(batch.table_name, "Orders");
    assert_eq!(
        iceberg_fields(&batch),
        vec![
            test_iceberg_field(1, "id", true, IcebergSpecPrimitiveType::Long),
            test_iceberg_field(2, "tax", false, IcebergSpecPrimitiveType::String),
            test_iceberg_field(3, "name", false, IcebergSpecPrimitiveType::String),
        ]
    );
    assert_eq!(batch.row_count(), 1);
    assert_eq!(batch.columns[0].values, vec![Datum::I64(7)]);
    assert_eq!(
        batch.columns[1].values,
        vec![Datum::Dec("0.0725".parse().unwrap())]
    );
    assert_eq!(
        batch.columns[2].values,
        vec![Datum::Bytes(b"alice".to_vec())]
    );
}

#[test]
fn playground_encode_iceberg_table_batch_as_parquet_bytes() {
    let batch = IcebergColumnBatch {
        database_name: "Analytics".to_owned(),
        table_name: "Orders".to_owned(),
        columns: vec![
            test_iceberg_column(
                test_iceberg_field(1, "id", true, IcebergSpecPrimitiveType::Long),
                vec![Datum::I64(7), Datum::I64(8)],
            ),
            test_iceberg_column(
                test_iceberg_field(2, "name", false, IcebergSpecPrimitiveType::String),
                vec![Datum::Bytes(b"alice".to_vec()), Datum::Null],
            ),
        ],
    };

    let parquet = batch.encode_parquet_bytes().unwrap();
    let reader = SerializedFileReader::new(parquet.bytes.clone()).unwrap();
    let schema_fields = reader.metadata().file_metadata().schema().get_fields();
    let mut rows = reader.get_row_iter(None).unwrap();
    let first = rows.next().unwrap().unwrap();
    let second = rows.next().unwrap().unwrap();

    assert_eq!(parquet.row_count, 2);
    assert_eq!(reader.metadata().file_metadata().num_rows(), 2);
    assert!(
        reader
            .metadata()
            .row_group(0)
            .columns()
            .iter()
            .all(|column| column.compression() == ParquetCompression::SNAPPY)
    );
    assert_eq!(schema_fields[0].get_basic_info().id(), 1);
    assert_eq!(schema_fields[1].get_basic_info().id(), 2);
    assert_eq!(first.get_long(0).unwrap(), 7);
    assert_eq!(first.get_string(1).unwrap(), "alice");
    assert!(matches!(
        second.get_column_iter().nth(1).unwrap().1,
        Field::Null
    ));
    assert!(rows.next().is_none());
}

#[test]
fn parquet_encoding_reports_structured_datum_type_mismatch() {
    let batch = IcebergColumnBatch {
        database_name: "Analytics".to_owned(),
        table_name: "Orders".to_owned(),
        columns: vec![test_iceberg_column(
            test_iceberg_field(1, "id", true, IcebergSpecPrimitiveType::Long),
            vec![Datum::Bytes(b"not an integer".to_vec())],
        )],
    };

    let err = batch.encode_parquet_bytes().unwrap_err();

    match err.kind() {
        ErrorKind::ParquetTypeConversion(ParquetTypeConversionError::UnexpectedDatum {
            row_idx,
            column_name,
            expected,
            actual,
        }) => {
            assert_eq!(*row_idx, 0);
            assert_eq!(column_name, "id");
            assert_eq!(*expected, ParquetDatumExpectation::Integer);
            assert_eq!(*actual, TidbDatumType::Bytes);
        }
        other => panic!("expected structured parquet conversion error, got {other:?}"),
    }
}

#[test]
fn iceberg_table_batch_converts_to_official_schema() {
    let batch = IcebergColumnBatch {
        database_name: "Analytics".to_owned(),
        table_name: "Orders".to_owned(),
        columns: vec![
            test_iceberg_column(
                test_iceberg_field(1, "id", true, IcebergSpecPrimitiveType::Long),
                vec![],
            ),
            test_iceberg_column(
                test_iceberg_field(2, "name", false, IcebergSpecPrimitiveType::String),
                vec![],
            ),
        ],
    };

    let schema = batch.to_iceberg_schema().unwrap();
    let id = schema.field_by_id(1).unwrap();
    let name = schema.field_by_id(2).unwrap();

    assert_eq!(schema.highest_field_id(), 2);
    assert_eq!(id.name, "id");
    assert!(id.required);
    assert_eq!(
        id.field_type.as_ref(),
        &IcebergSpecType::Primitive(IcebergSpecPrimitiveType::Long)
    );
    assert_eq!(name.name, "name");
    assert!(!name.required);
    assert_eq!(
        name.field_type.as_ref(),
        &IcebergSpecType::Primitive(IcebergSpecPrimitiveType::String)
    );
}

#[test]
fn playground_fresh_iceberg_field_ids_match_parquet_and_new_table_metadata() {
    let batch = IcebergColumnBatch {
        database_name: "Analytics".to_owned(),
        table_name: "Orders".to_owned(),
        columns: vec![
            test_iceberg_column(
                test_iceberg_field(101, "id", true, IcebergSpecPrimitiveType::Long),
                vec![],
            ),
            test_iceberg_column(
                test_iceberg_field(205, "name", false, IcebergSpecPrimitiveType::String),
                vec![],
            ),
        ],
    };
    let table_location = "s3://mock-bucket/warehouse/analytics/orders".to_owned();

    let drifted_metadata = IcebergSpecTableMetadataBuilder::from_table_creation(
        batch
            .to_iceberg_table_creation(table_location.clone())
            .unwrap(),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata;
    assert!(drifted_metadata.current_schema().field_by_id(101).is_none());

    let fresh = batch.with_fresh_field_ids().unwrap();
    let parquet = fresh.encode_parquet_bytes().unwrap();
    let parquet_reader = SerializedFileReader::new(parquet.bytes.clone()).unwrap();
    let parquet_fields = parquet_reader
        .metadata()
        .file_metadata()
        .schema()
        .get_fields();
    let metadata = IcebergSpecTableMetadataBuilder::from_table_creation(
        fresh
            .to_iceberg_table_creation(table_location.clone())
            .unwrap(),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata;

    assert_eq!(fresh.columns[0].field.id, 1);
    assert_eq!(fresh.columns[1].field.id, 2);
    assert_eq!(
        parquet_fields[0].get_basic_info().id(),
        fresh.columns[0].field.id
    );
    assert_eq!(
        parquet_fields[1].get_basic_info().id(),
        fresh.columns[1].field.id
    );
    assert_eq!(metadata.current_schema().field_by_id(1).unwrap().name, "id");
    assert_eq!(
        metadata.current_schema().field_by_id(2).unwrap().name,
        "name"
    );
    assert_eq!(metadata.current_schema().highest_field_id(), 2);
    assert_eq!(metadata.location(), table_location.as_str());
}

#[test]
fn playground_build_initial_iceberg_table_metadata_artifact() {
    let batch = IcebergColumnBatch {
        database_name: "Analytics".to_owned(),
        table_name: "Orders".to_owned(),
        columns: vec![
            test_iceberg_column(
                test_iceberg_field(101, "id", true, IcebergSpecPrimitiveType::Long),
                vec![Datum::I64(7)],
            ),
            test_iceberg_column(
                test_iceberg_field(205, "name", false, IcebergSpecPrimitiveType::String),
                vec![Datum::Bytes(b"alice".to_vec())],
            ),
        ],
    };
    let table_location = "s3://mock-bucket/warehouse/analytics/orders".to_owned();

    let metadata = batch
        .build_initial_table_metadata(table_location.clone())
        .unwrap();
    let json_bytes = serde_json::to_vec(&metadata).unwrap();
    let parsed = serde_json::from_slice::<IcebergSpecTableMetadata>(&json_bytes).unwrap();
    let metadata_json = serde_json::from_slice::<serde_json::Value>(&json_bytes).unwrap();

    assert_eq!(metadata, parsed);
    assert!(metadata.current_schema().field_by_id(101).is_none());
    assert_eq!(metadata.current_schema().field_by_id(1).unwrap().name, "id");
    assert_eq!(
        metadata.current_schema().field_by_id(2).unwrap().name,
        "name"
    );
    assert_eq!(metadata.current_schema().highest_field_id(), 2);
    assert_eq!(metadata.location(), table_location.as_str());
    assert_eq!(metadata_json["format-version"], 2);
    assert_eq!(metadata_json["location"], table_location);
    assert_eq!(metadata_json["last-column-id"], 2);
}

#[test]
fn playground_add_initial_append_snapshot_to_iceberg_table_metadata_artifact() {
    let batch = IcebergColumnBatch {
        database_name: "Analytics".to_owned(),
        table_name: "Orders".to_owned(),
        columns: vec![
            test_iceberg_column(
                test_iceberg_field(101, "id", true, IcebergSpecPrimitiveType::Long),
                vec![Datum::I64(7), Datum::I64(8)],
            ),
            test_iceberg_column(
                test_iceberg_field(205, "name", false, IcebergSpecPrimitiveType::String),
                vec![Datum::Bytes(b"alice".to_vec()), Datum::Null],
            ),
        ],
    };
    let metadata = batch
        .build_initial_table_metadata("s3://mock-bucket/warehouse/analytics/orders".to_owned())
        .unwrap();
    let descriptor = IcebergDataFileFacts {
        object_key: "warehouse/analytics/orders/data/00000.parquet".to_owned(),
        file_size_bytes: 517,
        row_count: 2,
    }
    .describe_at_location("s3://mock-bucket/warehouse/analytics/orders/data/00000.parquet")
    .unwrap();

    let appended = metadata
        .with_initial_append_snapshot_files(std::slice::from_ref(&descriptor))
        .unwrap();
    let json_bytes = serde_json::to_vec(&appended).unwrap();
    let parsed = serde_json::from_slice::<IcebergSpecTableMetadata>(&json_bytes).unwrap();
    let snapshot = appended.current_snapshot().unwrap();
    let manifest_file_name = snapshot.manifest_list().rsplit('/').next().unwrap();

    assert_eq!(appended, parsed);
    assert_eq!(appended.current_snapshot_id(), Some(snapshot.snapshot_id()));
    assert_eq!(appended.history().len(), 1);
    assert_eq!(
        appended
            .snapshot_for_ref(ICEBERG_MAIN_BRANCH)
            .unwrap()
            .snapshot_id(),
        snapshot.snapshot_id()
    );
    assert_eq!(snapshot.sequence_number(), 1);
    assert_eq!(snapshot.schema_id(), Some(appended.current_schema_id()));
    assert_eq!(snapshot.summary().operation, IcebergSpecOperation::Append);
    assert_eq!(
        snapshot
            .summary()
            .additional_properties
            .get("added-data-files")
            .unwrap(),
        "1"
    );
    assert_eq!(
        snapshot
            .summary()
            .additional_properties
            .get("added-records")
            .unwrap(),
        "2"
    );
    assert_eq!(
        snapshot
            .summary()
            .additional_properties
            .get("added-files-size")
            .unwrap(),
        "517"
    );
    assert!(
        snapshot
            .manifest_list()
            .starts_with("s3://mock-bucket/warehouse/analytics/orders/metadata/snap-")
    );
    assert!(manifest_file_name.starts_with(&format!("snap-{}-1-", snapshot.snapshot_id())));
    assert!(manifest_file_name.ends_with(".avro"));
}

#[test]
fn playground_write_initial_iceberg_table_metadata_for_s3_dfs() {
    let batch = IcebergColumnBatch {
        database_name: "Analytics".to_owned(),
        table_name: "Orders".to_owned(),
        columns: vec![
            test_iceberg_column(
                test_iceberg_field(101, "id", true, IcebergSpecPrimitiveType::Long),
                vec![Datum::I64(7)],
            ),
            test_iceberg_column(
                test_iceberg_field(205, "name", false, IcebergSpecPrimitiveType::String),
                vec![Datum::Bytes(b"alice".to_vec())],
            ),
        ],
    };
    let metadata = batch
        .build_initial_table_metadata("s3://mock-bucket/warehouse/analytics/orders".to_owned())
        .unwrap();
    let dfs = Arc::new(MockObjectDfs::new());
    let mut ctx = test_io_context(dfs.clone());

    let facts = block_on(ctx.write_initial_metadata(&metadata)).unwrap();
    let stored = block_on(dfs.get_object(
        facts.metadata_file.object_key.clone(),
        facts.metadata_file.object_key.clone(),
        GetObjectOptions::default(),
    ))
    .unwrap();
    let file_name = facts.metadata_file.object_key.rsplit('/').next().unwrap();
    let metadata_uuid = file_name
        .strip_prefix("00000-")
        .unwrap()
        .strip_suffix(".metadata.json")
        .unwrap();

    assert_eq!(
        serde_json::from_slice::<IcebergSpecTableMetadata>(&stored).unwrap(),
        metadata
    );
    assert!(
        facts
            .metadata_file
            .object_key
            .starts_with("warehouse/analytics/orders/metadata/00000-")
    );
    assert!(facts.metadata_file.object_key.ends_with(".metadata.json"));
    Uuid::parse_str(metadata_uuid).unwrap();
    assert_eq!(
        facts.metadata_file.location,
        format!("s3://mock-bucket/{}", facts.metadata_file.object_key)
    );
    assert_eq!(
        facts.metadata_file.file_size_bytes,
        serde_json::to_vec(&metadata).unwrap().len() as u64
    );
}

#[test]
fn playground_write_initial_iceberg_snapshot_manifests_for_s3_dfs() {
    let batch = IcebergColumnBatch {
        database_name: "Analytics".to_owned(),
        table_name: "Orders".to_owned(),
        columns: vec![
            test_iceberg_column(
                test_iceberg_field(101, "id", true, IcebergSpecPrimitiveType::Long),
                vec![Datum::I64(7), Datum::I64(8)],
            ),
            test_iceberg_column(
                test_iceberg_field(205, "name", false, IcebergSpecPrimitiveType::String),
                vec![Datum::Bytes(b"alice".to_vec()), Datum::Null],
            ),
        ],
    };
    let descriptor = IcebergDataFileFacts {
        object_key: "warehouse/analytics/orders/data/00000.parquet".to_owned(),
        file_size_bytes: 517,
        row_count: 2,
    }
    .describe_at_location("s3://mock-bucket/warehouse/analytics/orders/data/00000.parquet")
    .unwrap();
    let appended = batch
        .build_initial_table_metadata("s3://mock-bucket/warehouse/analytics/orders".to_owned())
        .unwrap()
        .with_initial_append_snapshot_files(std::slice::from_ref(&descriptor))
        .unwrap();
    let dfs = Arc::new(MockObjectDfs::new());
    let mut ctx = test_io_context(dfs.clone());

    let facts = block_on(
        ctx.write_initial_snapshot_manifest_files(&appended, std::slice::from_ref(&descriptor)),
    )
    .unwrap();
    let snapshot = appended.current_snapshot().unwrap();
    let stored = StoredSnapshotManifests::load(dfs.as_ref(), &facts, &appended);

    stored.assert_written_locations(&facts, snapshot);
    stored.assert_single_added_file(&facts, snapshot, &descriptor);
}

#[test]
#[ignore = "requires local MinIO real packed backup"]
fn playground_write_initial_iceberg_snapshot_manifests_for_s3_dfs_from_real_packed_backup() {
    test_util::init_log_for_test();

    let mut fixture = RealPackedIcebergFixture::new();
    let (table, batch) = fixture.preferred_iceberg_batch();
    let table_object_key = fixture.table_object_key(&table);
    let descriptor = fixture.write_initial_data_file(&batch, &table_object_key);
    let appended = fixture.initial_append_metadata(&batch, &table_object_key, &descriptor);

    let facts = fixture.write_initial_snapshot_manifests(&appended, &descriptor);
    let stored = StoredSnapshotManifests::load(fixture.dfs(), &facts, &appended);
    let snapshot = appended.current_snapshot().unwrap();

    stored.assert_manifest_files_match_snapshot(&facts, snapshot);
    stored.assert_single_added_file(&facts, snapshot, &descriptor);
}

#[test]
#[ignore = "requires local MinIO real packed backup"]
fn playground_build_initial_iceberg_table_metadata_artifact_from_real_packed_export_context() {
    test_util::init_log_for_test();

    let mut ctx = real_packed_export_context();
    let dbs = block_on(ctx.load_schema()).unwrap();
    let (database_name, table_name) = dbs
        .iter()
        .flat_map(|db| {
            db.tables
                .iter()
                .filter(|table| table_supports_iceberg_batch(table))
                .map(move |table| (&db.name.o, &table.name.o))
        })
        .find(|(_, table_name)| table_name.eq_ignore_ascii_case("warehouse"))
        .or_else(|| {
            dbs.iter().find_map(|db| {
                db.tables
                    .iter()
                    .find(|table| table_supports_iceberg_batch(table))
                    .map(|table| (&db.name.o, &table.name.o))
            })
        })
        .unwrap();
    let resolved = block_on(ctx.load_resolved_export_tables(&[ExportTableTarget::new(
        database_name.clone(),
        table_name.clone(),
    )]))
    .unwrap();
    let batch = block_on(ctx.build_iceberg_table_batch(&resolved[0])).unwrap();
    let fresh = batch.with_fresh_field_ids().unwrap();
    let metadata = batch
        .build_initial_table_metadata(format!(
            "s3://mock-bucket/warehouse/{}/{}",
            batch.database_name.to_lowercase(),
            batch.table_name.to_lowercase(),
        ))
        .unwrap();
    let json_bytes = serde_json::to_vec(&metadata).unwrap();
    let parsed = serde_json::from_slice::<IcebergSpecTableMetadata>(&json_bytes).unwrap();

    assert_eq!(metadata, parsed);
    assert_eq!(
        metadata.current_schema().highest_field_id(),
        fresh.columns.len() as i32
    );
    for field in fresh.columns.iter().map(|column| &column.field) {
        assert_eq!(
            metadata
                .current_schema()
                .field_by_id(field.id)
                .unwrap()
                .name,
            field.name
        );
    }
}

#[test]
#[ignore = "requires local MinIO real packed backup"]
fn playground_write_initial_append_snapshot_metadata_for_s3_dfs_from_real_packed_backup() {
    test_util::init_log_for_test();

    let dfs = real_packed_meta_dfs();
    let packed =
        get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key()).unwrap();
    let mut ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
    let dbs = block_on(ctx.load_schema()).unwrap();
    let (database_name, table_name) = dbs
        .iter()
        .flat_map(|db| {
            db.tables
                .iter()
                .filter(|table| table_supports_iceberg_batch(table))
                .map(move |table| (&db.name.o, &table.name.o))
        })
        .find(|(_, table_name)| table_name.eq_ignore_ascii_case("warehouse"))
        .or_else(|| {
            dbs.iter().find_map(|db| {
                db.tables
                    .iter()
                    .find(|table| table_supports_iceberg_batch(table))
                    .map(|table| (&db.name.o, &table.name.o))
            })
        })
        .unwrap();
    let resolved = block_on(ctx.load_resolved_export_tables(&[ExportTableTarget::new(
        database_name.clone(),
        table_name.clone(),
    )]))
    .unwrap();
    let batch = block_on(ctx.build_iceberg_table_batch(&resolved[0])).unwrap();
    let fresh = batch.with_fresh_field_ids().unwrap();
    let parquet = fresh.encode_parquet_bytes().unwrap();
    let table_object_key = format!(
        "tmp/packed-to-iceberg/{}/{}/{}",
        packed.keyspace_id, resolved[0].database_id, resolved[0].table_info.id,
    );
    let parquet_object_key = format!("{table_object_key}/data/00000-{}.parquet", Uuid::new_v4());
    let parquet_facts = dfs
        .get_runtime()
        .block_on(ctx.write_parquet_object(&parquet, parquet_object_key))
        .unwrap();
    let descriptor = ctx.describe_data_file(&parquet_facts).unwrap();
    let metadata = batch
        .build_initial_table_metadata(format!(
            "s3://{}/{}",
            dfs.get_storage_name(),
            table_object_key,
        ))
        .unwrap();
    let appended = metadata
        .with_initial_append_snapshot_files(std::slice::from_ref(&descriptor))
        .unwrap();

    let facts = dfs
        .get_runtime()
        .block_on(ctx.write_initial_metadata(&appended))
        .unwrap();
    let stored = dfs
        .get_runtime()
        .block_on(dfs.get_object(
            facts.metadata_file.object_key.clone(),
            facts.metadata_file.object_key.clone(),
            GetObjectOptions::default(),
        ))
        .unwrap();
    let parsed = serde_json::from_slice::<IcebergSpecTableMetadata>(&stored).unwrap();
    let snapshot = parsed.current_snapshot().unwrap();

    assert_eq!(parsed, appended);
    assert_eq!(parsed.current_snapshot_id(), appended.current_snapshot_id());
    assert_eq!(snapshot.summary().operation, IcebergSpecOperation::Append);
    assert_eq!(
        snapshot
            .summary()
            .additional_properties
            .get("added-records")
            .unwrap(),
        &descriptor.record_count().to_string()
    );
    assert!(snapshot.manifest_list().starts_with(&format!(
        "s3://{}/{table_object_key}/metadata/snap-",
        dfs.get_storage_name()
    )));
}

#[test]
#[ignore = "requires local MinIO real packed backup"]
fn playground_write_initial_iceberg_table_metadata_for_s3_dfs_from_real_packed_backup() {
    test_util::init_log_for_test();

    let dfs = real_packed_meta_dfs();
    let packed =
        get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key()).unwrap();
    let mut ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
    let dbs = block_on(ctx.load_schema()).unwrap();
    let (database_name, table_name) = dbs
        .iter()
        .flat_map(|db| {
            db.tables
                .iter()
                .filter(|table| table_supports_iceberg_batch(table))
                .map(move |table| (&db.name.o, &table.name.o))
        })
        .find(|(_, table_name)| table_name.eq_ignore_ascii_case("warehouse"))
        .or_else(|| {
            dbs.iter().find_map(|db| {
                db.tables
                    .iter()
                    .find(|table| table_supports_iceberg_batch(table))
                    .map(|table| (&db.name.o, &table.name.o))
            })
        })
        .unwrap();
    let resolved = block_on(ctx.load_resolved_export_tables(&[ExportTableTarget::new(
        database_name.clone(),
        table_name.clone(),
    )]))
    .unwrap();
    let batch = block_on(ctx.build_iceberg_table_batch(&resolved[0])).unwrap();
    let table_object_key = format!(
        "tmp/packed-to-iceberg/{}/{}/{}",
        packed.keyspace_id, resolved[0].database_id, resolved[0].table_info.id,
    );
    let metadata = batch
        .build_initial_table_metadata(format!(
            "s3://{}/{}",
            dfs.get_storage_name(),
            table_object_key,
        ))
        .unwrap();

    let facts = dfs
        .get_runtime()
        .block_on(ctx.write_initial_metadata(&metadata))
        .unwrap();
    let stored = dfs
        .get_runtime()
        .block_on(dfs.get_object(
            facts.metadata_file.object_key.clone(),
            facts.metadata_file.object_key.clone(),
            GetObjectOptions::default(),
        ))
        .unwrap();

    assert_eq!(
        serde_json::from_slice::<IcebergSpecTableMetadata>(&stored).unwrap(),
        metadata
    );
    assert!(
        facts
            .metadata_file
            .object_key
            .starts_with(&format!("{table_object_key}/metadata/00000-"))
    );
    assert!(facts.metadata_file.object_key.ends_with(".metadata.json"));
    assert_eq!(
        facts.metadata_file.location,
        format!(
            "s3://{}/{}",
            dfs.get_storage_name(),
            facts.metadata_file.object_key
        )
    );
    assert_eq!(
        facts.metadata_file.file_size_bytes,
        serde_json::to_vec(&metadata).unwrap().len() as u64
    );
}

#[test]
#[ignore = "requires local MinIO real packed backup plus DuckDB"]
fn playground_duckdb_reads_multi_batch_published_metadata_location_from_real_packed_backup() {
    test_util::init_log_for_test();

    let dfs = real_packed_meta_dfs();
    let packed =
        get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key()).unwrap();
    let mut ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
    let (table, batch) = real_non_empty_iceberg_export(&mut ctx);
    assert!(
        is_tpcc_business_table_name(&table.table_info.name.o),
        "expected a tpcc business table, got {}.{} instead",
        table.database_name,
        table.table_info.name.o,
    );
    let batches = split_iceberg_columnar_batch(&batch, (batch.row_count() / 2).max(1));
    assert!(
        batches.len() >= 2,
        "expected enough rows to split {}.{} into multiple batches, got {} rows",
        table.database_name,
        table.table_info.name.o,
        batch.row_count(),
    );
    let table_object_key = format!(
        "tmp/packed-to-iceberg/{}/{}/{}/multi-batch",
        packed.keyspace_id, table.database_id, table.table_info.id,
    );
    let facts = dfs
        .get_runtime()
        .block_on(ctx.publish_initial_table_batches(&batches, table_object_key))
        .unwrap();
    let duckdb_row_count =
        duckdb_count_rows_from_iceberg_metadata_location(&facts.metadata_file.location);

    assert_eq!(
        duckdb_row_count,
        batch.row_count() as u64,
        "duckdb count mismatch for multi-batch {}.{}",
        table.database_name,
        table.table_info.name.o,
    );
}

#[test]
#[ignore = "requires local MinIO real packed backup"]
fn playground_build_shard_batched_iceberg_table_batches_from_real_packed_backup() {
    test_util::init_log_for_test();

    let dfs = real_packed_meta_dfs();
    let packed =
        get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key()).unwrap();
    let mut ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
    let (table, batches) = real_non_empty_shard_batched_iceberg_export(&mut ctx);
    let total_rows: usize = batches.iter().map(IcebergColumnBatch::row_count).sum();
    let range = TableRowKeyRange::new(ctx.keyspace_id(), table.table_info.id);

    assert!(
        is_tpcc_business_table_name(&table.table_info.name.o),
        "expected a tpcc business table, got {}.{} instead",
        table.database_name,
        table.table_info.name.o,
    );
    assert!(
        ctx.shard_count(&range) > 1,
        "expected multi-shard tpcc table for shard batching, got {}.{}",
        table.database_name,
        table.table_info.name.o,
    );
    assert!(
        batches.len() > 1,
        "expected shard-batched export for {}.{}, got {} batch",
        table.database_name,
        table.table_info.name.o,
        batches.len(),
    );
    assert!(
        total_rows > 0,
        "expected non-empty shard batches for {}.{}",
        table.database_name,
        table.table_info.name.o,
    );
}

#[test]
#[ignore = "requires local MinIO real packed backup and writes the TPCC customer table"]
#[allow(non_snake_case)]
fn Playground_export_real_tpcc300_customer_to_parquet_with_chunk_report() {
    test_util::init_log_for_test();

    let dfs = real_packed_meta_dfs();
    let packed =
        get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key()).unwrap();
    let mut ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
    let dbs = block_on(ctx.load_schema()).unwrap();
    let table = resolve_real_tpcc_business_table(&mut ctx, &dbs, "customer");
    let warehouse_root = format!(
        "tmp/packed-to-iceberg-playground/customer-chunks/{}/{}",
        packed.keyspace_id,
        Uuid::new_v4()
    );

    let report = publish_playground_tpcc_table(dfs.as_ref(), &mut ctx, &table, &warehouse_root);
    print_playground_tpcc_table_report(&report);

    assert!(report.table_name.eq_ignore_ascii_case("test.customer"));
    assert_eq!(report.row_count, 9_000_000);
    assert!(report.parquet_files > report.shard_count);
    assert_eq!(report.data_file_timings.len(), report.parquet_files);
    assert!(
        report
            .data_file_timings
            .iter()
            .all(|timing| timing.row_count > 0),
        "customer timing report should describe non-empty row chunks"
    );
    assert!(
        report.max_parquet_file_rows <= crate::metadata::INITIAL_DATA_FILE_ROW_LIMIT as u64,
        "customer max parquet rows {} exceeded row limit {}",
        report.max_parquet_file_rows,
        crate::metadata::INITIAL_DATA_FILE_ROW_LIMIT
    );
}

#[test]
#[ignore = "requires local MinIO real packed backup and writes one selected TPCC table"]
#[allow(non_snake_case)]
fn Playground_export_real_tpcc300_selected_business_table_to_parquet_with_chunk_report() {
    test_util::init_log_for_test();

    let dfs = real_packed_meta_dfs();
    let packed =
        get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key()).unwrap();
    let mut ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
    let table_name =
        env::var("PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE").unwrap_or_else(|_| "orders".to_owned());
    let dbs = block_on(ctx.load_schema()).unwrap();
    let table = resolve_real_tpcc_business_table(&mut ctx, &dbs, &table_name);
    let warehouse_root = format!(
        "tmp/packed-to-iceberg-playground/selected-tpcc/{}/{}/{}",
        table_name.to_ascii_lowercase(),
        packed.keyspace_id,
        Uuid::new_v4()
    );

    let report = publish_playground_tpcc_table(dfs.as_ref(), &mut ctx, &table, &warehouse_root);
    print_playground_tpcc_table_report(&report);

    assert!(
        report
            .table_name
            .rsplit('.')
            .next()
            .unwrap()
            .eq_ignore_ascii_case(&table_name),
        "selected table {table_name} should match report table {}",
        report.table_name
    );
    assert!(report.row_count > 0);
    assert!(report.parquet_files > 0);
    assert_eq!(report.data_file_timings.len(), report.parquet_files);
    assert!(
        report
            .data_file_timings
            .iter()
            .all(|timing| timing.row_count > 0),
        "selected TPCC timing report should describe non-empty row chunks"
    );
}

#[test]
#[ignore = "requires local MinIO real packed backup and profiles one selected TPCC table sample"]
#[allow(non_snake_case)]
fn Playground_profile_real_tpcc300_selected_table_scan_decode_and_parquet_sample() {
    test_util::init_log_for_test();

    let dfs = real_packed_meta_dfs();
    let packed =
        get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key()).unwrap();
    let mut ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
    let table_name = env::var("PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE")
        .unwrap_or_else(|_| "order_line".to_owned());
    let row_limit = playground_profile_row_limit();
    let profile_mode = playground_scan_decode_profile_mode();
    let dbs = block_on(ctx.load_schema()).unwrap();
    let table = resolve_real_tpcc_business_table(&mut ctx, &dbs, &table_name);

    let report =
        profile_playground_tpcc_table_sample(&ctx, &table, row_limit, profile_mode).unwrap();
    print_playground_tpcc_cpu_profile_report(&report);

    assert!(
        report
            .table_name
            .rsplit('.')
            .next()
            .unwrap()
            .eq_ignore_ascii_case(&table_name),
        "profiled table {table_name} should match report table {}",
        report.table_name
    );
    assert!(report.scan.row_count > 0);
    assert!(report.scan.row_count <= row_limit as u64);
    assert_eq!(report.parquet.row_count, report.scan.row_count as usize);
    assert!(report.parquet.parquet_bytes > 0);
    assert!(report.scan.callback_elapsed > Duration::ZERO);
    assert!(report.parquet.total_elapsed > Duration::ZERO);
}

#[test]
#[ignore = "requires local MinIO real packed backup and writes overlapped TPCC tables"]
#[allow(non_snake_case)]
fn Playground_export_real_tpcc300_overlapped_business_tables_to_parquet_with_budget_report() {
    test_util::init_log_for_test();

    let dfs = real_packed_meta_dfs();
    let packed =
        get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key()).unwrap();
    let specs = playground_tpcc_overlap_table_specs();
    assert_playground_tpcc_overlap_specs(&specs);
    let warehouse_root = format!(
        "tmp/packed-to-iceberg-playground/overlap-tpcc/{}/{}",
        packed.keyspace_id,
        Uuid::new_v4()
    );

    let started = Instant::now();
    let reports =
        publish_playground_tpcc_overlap_tables(dfs.clone(), &packed, &specs, &warehouse_root);
    let elapsed = started.elapsed();
    for report in &reports {
        print_playground_tpcc_table_report(report);
    }
    print_playground_tpcc_overlap_report(&specs, &reports, elapsed, &warehouse_root);

    assert_eq!(reports.len(), specs.len());
    assert!(reports.iter().all(|report| report.row_count > 0));
    assert!(reports.iter().all(|report| report.parquet_files > 0));
    assert!(
        reports
            .iter()
            .all(|report| !report.metadata_location.is_empty())
    );
}

#[test]
#[ignore = "requires local MinIO real packed backup and scans one selected TPCC table"]
#[allow(non_snake_case)]
fn Playground_plan_real_tpcc300_selected_table_row_key_splits() {
    test_util::init_log_for_test();

    let table_name = env::var("PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE")
        .unwrap_or_else(|_| "order_line".to_owned());
    let target_rows_per_range = env::var("PACKED_TO_ICEBERG_PLAYGROUND_SPLIT_TARGET_ROWS")
        .ok()
        .map(|value| value.parse::<usize>().unwrap())
        .unwrap_or(5_000_000);
    let (plan, elapsed) = real_tpcc_table_split_plan(&table_name, target_rows_per_range);

    print_playground_split_plan(&plan, elapsed);
    assert_real_tpcc_split_plan(&plan, &table_name, target_rows_per_range);
}

#[test]
#[ignore = "requires local MinIO real packed backup and scans one selected TPCC table"]
#[allow(non_snake_case)]
fn Playground_probe_real_tpcc300_selected_table_byte_splits() {
    test_util::init_log_for_test();

    let dfs = real_packed_meta_dfs();
    let packed =
        get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key()).unwrap();
    let mut ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
    let table_name = env::var("PACKED_TO_ICEBERG_PLAYGROUND_TPCC_TABLE")
        .unwrap_or_else(|_| "order_line".to_owned());
    let target_ranges_per_shard = env::var("PACKED_TO_ICEBERG_PLAYGROUND_BYTE_RANGES_PER_SHARD")
        .ok()
        .map(|value| value.parse::<usize>().unwrap())
        .unwrap_or(4);
    let dbs = block_on(ctx.load_schema()).unwrap();
    let table = resolve_real_tpcc_business_table(&mut ctx, &dbs, &table_name);
    let table_range = TableRowKeyRange::new(ctx.keyspace_id(), table.table_info.id);
    let shard_ranges = ctx.shard_scan_ranges(&table_range);
    let split_ranges = byte_split_table_row_key_ranges(
        &table_range,
        &shard_ranges,
        target_ranges_per_shard,
        PackedExportRowKeyKind::from_table_info(&table.table_info),
    )
    .unwrap();

    assert_byte_split_ranges_cover_shards(&split_ranges, &shard_ranges);
    let started = Instant::now();
    let counts = count_byte_split_ranges(&ctx, &split_ranges).unwrap();
    let elapsed = started.elapsed();
    print_playground_byte_split_probe(&table, &counts, target_ranges_per_shard, elapsed);

    let row_count = counts.iter().map(|count| count.row_count).sum::<u64>();
    assert!(row_count > 0);
    if table_name.eq_ignore_ascii_case("order_line") {
        assert_eq!(row_count, 90_016_327);
        assert_order_line_byte_split_improvement(
            &counts,
            shard_ranges.len(),
            target_ranges_per_shard,
        );
    } else if table_name.eq_ignore_ascii_case("history") {
        assert_history_byte_split_improvement(&counts, shard_ranges.len(), target_ranges_per_shard);
    } else if table_name.eq_ignore_ascii_case("orders") {
        assert_orders_byte_split_improvement(&counts, shard_ranges.len(), target_ranges_per_shard);
    }
}

#[test]
#[ignore = "requires local MinIO real packed backup and writes all TPCC tables"]
#[allow(non_snake_case)]
fn Playground_export_real_tpcc300_all_business_tables_to_parquet_with_budget_report() {
    test_util::init_log_for_test();

    let dfs = real_packed_meta_dfs();
    let packed =
        get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key()).unwrap();
    let mut ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
    let dbs = block_on(ctx.load_schema()).unwrap();
    let targets = real_tpcc_business_table_targets(&dbs);
    let found_names = targets
        .iter()
        .map(|target| target.table.to_ascii_lowercase())
        .collect::<std::collections::BTreeSet<_>>();
    let warehouse_root = format!(
        "tmp/packed-to-iceberg-playground/all-tpcc/{}/{}",
        packed.keyspace_id,
        Uuid::new_v4()
    );

    assert_eq!(targets.len(), expected_tpcc_business_table_names().len());
    assert_eq!(found_names, expected_tpcc_business_table_names());

    let budget = Duration::from_secs(15 * 60);
    let started = Instant::now();
    let target_count = targets.len();
    let mut reports = Vec::with_capacity(target_count);
    for (target_idx, target) in targets.into_iter().enumerate() {
        let table = block_on(ctx.load_resolved_export_tables(&[target]))
            .unwrap()
            .remove(0);
        let report = publish_playground_tpcc_table(dfs.as_ref(), &mut ctx, &table, &warehouse_root);
        print_playground_tpcc_table_report(&report);
        reports.push(report);

        let remaining_tables = target_count - target_idx - 1;
        if playground_budget_cannot_complete(started.elapsed(), &reports, remaining_tables, budget)
        {
            eprintln!(
                "Playground budget proof: exported_tables={} remaining_tables={} elapsed_seconds={:.3} budget_seconds={} slowest_table={}",
                reports.len(),
                remaining_tables,
                started.elapsed().as_secs_f64(),
                budget.as_secs(),
                reports
                    .iter()
                    .max_by_key(|report| report.elapsed)
                    .unwrap()
                    .table_name,
            );
            break;
        }
    }

    let total_elapsed = started.elapsed();
    let total_rows: u64 = reports.iter().map(|report| report.row_count).sum();
    let total_files: usize = reports.iter().map(|report| report.parquet_files).sum();
    let total_bytes: u64 = reports.iter().map(|report| report.parquet_bytes).sum();
    let slowest = reports
        .iter()
        .max_by_key(|report| report.elapsed)
        .expect("at least one TPCC table should have a report");
    let memory = playground_process_memory();
    eprintln!(
        "Playground tpcc300 all-table parquet export: exported_tables={} target_tables={} rows={} parquet_files={} parquet_bytes={} elapsed_seconds={:.3} budget_seconds={} budget_met={} slowest_table={} slowest_seconds={:.3} rss_kib={} hwm_kib={} vmsize_kib={} vmpeak_kib={} warehouse_root={}",
        reports.len(),
        target_count,
        total_rows,
        total_files,
        total_bytes,
        total_elapsed.as_secs_f64(),
        budget.as_secs(),
        reports.len() == target_count && total_elapsed <= budget,
        slowest.table_name,
        slowest.elapsed.as_secs_f64(),
        memory.rss_kib,
        memory.hwm_kib,
        memory.size_kib,
        memory.peak_kib,
        warehouse_root,
    );

    assert!(!reports.is_empty());
    assert!(reports.iter().all(|report| report.parquet_files > 0));
    assert!(
        reports
            .iter()
            .all(|report| !report.metadata_location.is_empty())
    );
}

#[test]
fn playground_publish_initial_iceberg_table_to_s3_dfs() {
    let batch = IcebergColumnBatch {
        database_name: "Analytics".to_owned(),
        table_name: "Orders".to_owned(),
        columns: vec![
            test_iceberg_column(
                test_iceberg_field(101, "id", true, IcebergSpecPrimitiveType::Long),
                vec![Datum::I64(7), Datum::I64(8)],
            ),
            test_iceberg_column(
                test_iceberg_field(205, "name", false, IcebergSpecPrimitiveType::String),
                vec![Datum::Bytes(b"alice".to_vec()), Datum::Null],
            ),
        ],
    };
    let dfs = Arc::new(MockObjectDfs::new());
    let mut ctx = test_io_context(dfs.clone());

    let facts =
        block_on(ctx.publish_initial_table_batches(
            std::slice::from_ref(&batch),
            "warehouse/analytics/orders",
        ))
        .unwrap();
    let published = StoredPublishedIcebergTable::load(dfs.as_ref(), facts);

    published
        .assert_initial_metadata_file("mock-bucket", "warehouse/analytics/orders/metadata/00000-");
    published.assert_schema_uses_fresh_field_ids(2, 101);
    published.assert_single_parquet_file(
        dfs.as_ref(),
        "warehouse/analytics/orders/data/00000-",
        2,
        &[1, 2],
    );
}

#[test]
fn playground_publish_initial_iceberg_table_batches_to_s3_dfs() {
    let batch = IcebergColumnBatch {
        database_name: "Analytics".to_owned(),
        table_name: "Orders".to_owned(),
        columns: vec![
            test_iceberg_column(
                test_iceberg_field(101, "id", true, IcebergSpecPrimitiveType::Long),
                vec![Datum::I64(7), Datum::I64(8), Datum::I64(9)],
            ),
            test_iceberg_column(
                test_iceberg_field(205, "name", false, IcebergSpecPrimitiveType::String),
                vec![
                    Datum::Bytes(b"alice".to_vec()),
                    Datum::Null,
                    Datum::Bytes(b"carol".to_vec()),
                ],
            ),
        ],
    };
    let batches = split_iceberg_columnar_batch(&batch, 2);
    let dfs = Arc::new(MockObjectDfs::new());
    let mut ctx = test_io_context(dfs.clone());

    let facts = block_on(ctx.publish_initial_table_batches(&batches, "warehouse/analytics/orders"))
        .unwrap();
    let storage_name = dfs.get_storage_name();
    let published = StoredPublishedIcebergTable::load(dfs.as_ref(), facts);

    assert_eq!(published.snapshot_summary_value("added-data-files"), "2");
    assert_eq!(published.snapshot_summary_value("added-records"), "3");
    published.assert_manifest_counts(1, 2);
    published.assert_manifest_record_counts(&[2, 1]);
    published
        .assert_parquet_object_keys_under(&storage_name, "warehouse/analytics/orders/data/00000-");
}

#[test]
fn playground_write_iceberg_parquet_bytes_to_object_key() {
    let batch = IcebergColumnBatch {
        database_name: "Analytics".to_owned(),
        table_name: "Orders".to_owned(),
        columns: vec![
            test_iceberg_column(
                test_iceberg_field(1, "id", true, IcebergSpecPrimitiveType::Long),
                vec![Datum::I64(7), Datum::I64(8)],
            ),
            test_iceberg_column(
                test_iceberg_field(2, "name", false, IcebergSpecPrimitiveType::String),
                vec![Datum::Bytes(b"alice".to_vec()), Datum::Null],
            ),
        ],
    };
    let parquet = batch.encode_parquet_bytes().unwrap();
    let dfs = Arc::new(MockObjectDfs::new());
    let mut ctx = test_io_context(dfs.clone());
    let object_key = "tmp/packed-to-iceberg/analytics/orders.parquet".to_owned();
    let facts = block_on(ctx.write_parquet_object(&parquet, object_key.clone())).unwrap();
    let stored = block_on(dfs.get_object(
        object_key.clone(),
        object_key.clone(),
        GetObjectOptions::default(),
    ))
    .unwrap();

    assert_eq!(facts.object_key, object_key);
    assert_eq!(facts.file_size_bytes, parquet.bytes.len() as u64);
    assert_eq!(facts.row_count, parquet.row_count);
    assert_eq!(stored, parquet.bytes);
}

#[test]
fn playground_describe_iceberg_data_file_for_s3_dfs() {
    let facts = IcebergDataFileFacts {
        object_key: "tmp/packed to iceberg/analytics/orders.parquet".to_owned(),
        file_size_bytes: 517,
        row_count: 2,
    };
    let dfs = Arc::new(MockObjectDfs::new());
    let ctx = test_io_context(dfs.clone());

    let descriptor = ctx.describe_data_file(&facts).unwrap();

    assert_eq!(
        descriptor.file_path(),
        "s3://mock-bucket/tmp/packed%20to%20iceberg/analytics/orders.parquet"
    );
    assert_eq!(descriptor.file_format(), IcebergSpecDataFileFormat::Parquet);
    assert_eq!(descriptor.file_size_in_bytes(), 517);
    assert_eq!(descriptor.record_count(), 2);
}

#[test]
fn iceberg_data_file_descriptor_converts_to_official_data_file() {
    let data_file = IcebergDataFileFacts {
        object_key: "tmp/packed-to-iceberg/orders.parquet".to_owned(),
        file_size_bytes: 517,
        row_count: 2,
    }
    .describe_at_location("s3://mock-bucket/tmp/packed-to-iceberg/orders.parquet")
    .unwrap();

    assert_eq!(data_file.content_type(), IcebergSpecDataContentType::Data);
    assert_eq!(
        data_file.file_path(),
        "s3://mock-bucket/tmp/packed-to-iceberg/orders.parquet"
    );
    assert_eq!(data_file.file_format(), IcebergSpecDataFileFormat::Parquet);
    assert_eq!(data_file.file_size_in_bytes(), 517);
    assert_eq!(data_file.record_count(), 2);
    assert!(data_file.partition().fields().is_empty());
}

#[test]
fn build_iceberg_table_batch_rejects_reordered_columns() {
    let resolved = ResolvedExportTable {
        database_id: 7,
        database_name: "Analytics".to_owned(),
        table_info: TableInfo {
            pk_is_handle: true,
            ..test_named_table(
                19,
                "Orders",
                vec![
                    test_column(1, 0, "id", FieldTypeTp::LongLong, 0),
                    test_column(2, 1, "name", FieldTypeTp::VarChar, 0),
                ],
            )
        },
    };

    let table_columns = resolved.table_info.cols.as_ref().unwrap();
    let err = resolved
        .build_iceberg_table_batch(ExportColumns {
            columns: vec![
                export_column(
                    table_columns[1].clone(),
                    vec![Datum::Bytes(b"alice".to_vec())],
                ),
                export_column(table_columns[0].clone(), vec![Datum::I64(7)]),
            ],
        })
        .unwrap_err();

    assert_eq!(
        err.to_string(),
        "row columns [\"name\", \"id\"] do not match resolved table columns [\"id\", \"name\"]"
    );
}

#[test]
fn resolve_export_tables_rejects_missing_table() {
    let loaded = vec![test_db(
        7,
        "Analytics",
        vec![test_named_table(
            19,
            "Orders",
            vec![test_column(1, 0, "id", FieldTypeTp::LongLong, 0)],
        )],
    )];
    let err = loaded
        .as_slice()
        .resolve_export_tables(&[ExportTableTarget::new("analytics", "payments")])
        .unwrap_err();

    assert_eq!(err.to_string(), "table analytics.payments not found");
}
