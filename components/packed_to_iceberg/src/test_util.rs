// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    future::Future,
    sync::{Arc, Mutex},
};

use ::parquet::file::reader::{FileReader, SerializedFileReader};
use api_version::ApiV2;
use async_trait::async_trait;
use bytes::Bytes;
use cloud_encryption::MasterKey;
use engine_traits::GetObjectOptions;
use iceberg::spec::{
    DataFileFormat as IcebergSpecDataFileFormat, Manifest as IcebergSpecManifest,
    ManifestList as IcebergSpecManifestList, ManifestStatus as IcebergSpecManifestStatus,
    NestedField as IcebergSpecNestedField, PrimitiveType as IcebergSpecPrimitiveType,
    TableMetadata as IcebergSpecTableMetadata, Type as IcebergSpecType,
};
use kvengine::{
    ShardMeta, UserMeta, WRITE_CF, WriteBatch,
    dfs::{self, Dfs, InMemFs, Options},
    table::sstable::BlockCache,
    test_engine::{ApplyTask, KEYSPACE_ID, new_test_engine_api_v2},
    txn_chunk_manager::{TxnChunkManager, TxnChunkManagerConfig, with_pool_size},
};
use kvenginepb::{ChangeSet, PackedBackup};
use schema::schema::{CiStr, ColumnInfo, DbInfo, FieldType, IndexColumn, IndexInfo, TableInfo};
use tidb_query_datatype::{
    FieldTypeFlag, FieldTypeTp,
    codec::{
        Datum,
        mysql::{Duration, Enum, Json, Set, Time, VectorFloat32},
        row::v2::encoder_for_test::{Column as RowV2Column, RowEncoder as _},
        table::{append_row_key, encode_row},
    },
    expr::EvalContext,
};
use tikv_util::{
    buffer_vec::BufferVec,
    codec::{bytes::encode_bytes, number::NumberEncoder},
    mpsc,
};
use txn_types::TimeStamp;

use crate::{
    ExportColumn, ExportColumns, IcebergColumn, IcebergColumnBatch, IcebergMetadataFileFacts,
    PackedExportContext, ResolvedExportTable,
    iceberg_files::metadata::{IcebergSnapshotManifestFacts, ObjectLocation},
    snapshot_reader::{SnapshotKvScanner, new_default_snapshot_read_ctx},
};

/// Run test and playground async work on Tokio.
///
/// `packed_to_iceberg` async APIs assume their caller has already entered a
/// Tokio runtime. Synchronous tests and playgrounds should enter Tokio at this
/// boundary instead of adding executor fallback branches inside async methods.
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

pub(crate) fn test_iceberg_field(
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

pub(crate) fn test_iceberg_column(
    field: IcebergSpecNestedField,
    values: Vec<Datum>,
) -> IcebergColumn {
    IcebergColumn { field, values }
}

pub(crate) fn iceberg_fields(batch: &IcebergColumnBatch) -> Vec<IcebergSpecNestedField> {
    batch
        .columns
        .iter()
        .map(|column| column.field.clone())
        .collect()
}

pub(crate) fn export_column(info: ColumnInfo, values: Vec<Datum>) -> ExportColumn {
    ExportColumn { info, values }
}

pub(crate) fn export_column_names(columns: &ExportColumns) -> Vec<String> {
    columns
        .columns
        .iter()
        .map(|column| column.info.name.o.clone())
        .collect()
}

pub(crate) fn test_table(columns: Vec<ColumnInfo>) -> TableInfo {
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

pub(crate) fn encode_row_v2_for_test(columns: Vec<RowV2Column>) -> Vec<u8> {
    let mut value = Vec::new();
    value
        .write_row(&mut EvalContext::default(), columns)
        .expect("row-format-v2 test row should encode");
    value
}

pub(crate) fn encode_row_v1_for_test(row: Vec<Datum>, col_ids: &[i64]) -> Vec<u8> {
    encode_row(&mut EvalContext::default(), row, col_ids).unwrap()
}

pub(crate) fn visible_test_row_key(handle: i64) -> Vec<u8> {
    let mut key = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID);
    append_row_key(&mut key, 42, handle).unwrap();
    key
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

/// Database name used by [`export_all_types_fixture`].
pub const EXPORT_ALL_TYPES_DB_NAME: &str = "ExportTypes";
/// Table name used by [`export_all_types_fixture`].
pub const EXPORT_ALL_TYPES_TABLE_NAME: &str = "AllTypes";
/// Stable test database ID used by [`export_all_types_fixture`].
pub const EXPORT_ALL_TYPES_DB_ID: i64 = 77_001;
/// Stable test table ID used by [`export_all_types_fixture`].
pub const EXPORT_ALL_TYPES_TABLE_ID: i64 = 77_002;

/// Schema and row KV pairs for an all-types packed-backup export fixture.
#[derive(Clone, Debug)]
pub struct ExportAllTypesFixture {
    /// Keyspace ID used to encode schema and table row keys.
    pub keyspace_id: u32,
    /// Database metadata written to TiDB schema keys.
    pub db: DbInfo,
    /// Table metadata containing one column for each generated type.
    pub table: TableInfo,
    /// Encoded table row KV pairs.
    pub rows: Vec<(Vec<u8>, Vec<u8>)>,
}

impl ExportAllTypesFixture {
    /// Returns the schema KV pairs followed by the generated table row KV
    /// pairs.
    pub fn kv_pairs(&self) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut pairs = schema_pairs(self.keyspace_id, std::slice::from_ref(&self.db));
        pairs.extend(self.rows.clone());
        pairs
    }

    /// Returns a TiDB-compatible filter rule that selects only the fixture
    /// table.
    pub fn table_filter_rule(&self) -> String {
        format!("{}.{}", self.db.name.o, self.table.name.o)
    }
}

/// Builds a schema and data fixture covering TiDB types expected by packed
/// export.
pub fn export_all_types_fixture(keyspace_id: u32) -> ExportAllTypesFixture {
    let table = export_all_types_table();
    let db = test_db(
        EXPORT_ALL_TYPES_DB_ID,
        EXPORT_ALL_TYPES_DB_NAME,
        vec![table.clone()],
    );
    let rows = vec![export_all_types_row(keyspace_id, table.id, 1)];
    ExportAllTypesFixture {
        keyspace_id,
        db,
        table,
        rows,
    }
}

fn export_all_types_table() -> TableInfo {
    let mut columns = Vec::new();
    append_all_types_column(
        &mut columns,
        "id",
        FieldTypeTp::LongLong,
        (FieldTypeFlag::PRIMARY_KEY | FieldTypeFlag::NOT_NULL).bits(),
    );
    append_all_types_column(&mut columns, "c_null", FieldTypeTp::Null, 0);
    append_all_types_column(&mut columns, "c_unspecified", FieldTypeTp::Unspecified, 0);
    append_all_types_column(&mut columns, "c_tiny", FieldTypeTp::Tiny, 0);
    append_all_types_column(&mut columns, "c_short", FieldTypeTp::Short, 0);
    append_all_types_column(&mut columns, "c_int24", FieldTypeTp::Int24, 0);
    append_all_types_column(&mut columns, "c_long", FieldTypeTp::Long, 0);
    append_all_types_column(&mut columns, "c_longlong", FieldTypeTp::LongLong, 0);
    append_all_types_column(
        &mut columns,
        "c_ulonglong",
        FieldTypeTp::LongLong,
        FieldTypeFlag::UNSIGNED.bits(),
    );
    append_all_types_column(&mut columns, "c_year", FieldTypeTp::Year, 0);
    let decimal_idx =
        append_all_types_column(&mut columns, "c_decimal", FieldTypeTp::NewDecimal, 0);
    append_all_types_column(&mut columns, "c_float", FieldTypeTp::Float, 0);
    append_all_types_column(&mut columns, "c_double", FieldTypeTp::Double, 0);
    append_all_types_column(&mut columns, "c_date", FieldTypeTp::Date, 0);
    append_all_types_column(&mut columns, "c_newdate", FieldTypeTp::NewDate, 0);
    append_all_types_column(&mut columns, "c_datetime", FieldTypeTp::DateTime, 0);
    append_all_types_column(&mut columns, "c_timestamp", FieldTypeTp::Timestamp, 0);
    append_all_types_column(&mut columns, "c_duration", FieldTypeTp::Duration, 0);
    append_all_types_column(&mut columns, "c_varchar", FieldTypeTp::VarChar, 0);
    append_all_types_column(&mut columns, "c_varstring", FieldTypeTp::VarString, 0);
    append_all_types_column(&mut columns, "c_string", FieldTypeTp::String, 0);
    append_all_types_column(&mut columns, "c_tinyblob", FieldTypeTp::TinyBlob, 0);
    append_all_types_column(&mut columns, "c_blob", FieldTypeTp::Blob, 0);
    append_all_types_column(&mut columns, "c_mediumblob", FieldTypeTp::MediumBlob, 0);
    append_all_types_column(&mut columns, "c_longblob", FieldTypeTp::LongBlob, 0);
    let binary_blob_idx =
        append_all_types_column(&mut columns, "c_binary_blob", FieldTypeTp::Blob, 0);
    append_all_types_column(&mut columns, "c_bit", FieldTypeTp::Bit, 0);
    append_all_types_column(&mut columns, "c_json", FieldTypeTp::Json, 0);
    let enum_idx = append_all_types_column(&mut columns, "c_enum", FieldTypeTp::Enum, 0);
    let set_idx = append_all_types_column(&mut columns, "c_set", FieldTypeTp::Set, 0);
    append_all_types_column(&mut columns, "c_geometry", FieldTypeTp::Geometry, 0);
    append_all_types_column(&mut columns, "c_vector", FieldTypeTp::TiDbVectorFloat32, 0);

    columns[decimal_idx].field_type.flen = 12;
    columns[decimal_idx].field_type.decimal = 4;
    columns[binary_blob_idx].field_type.charset = "binary".to_owned();
    columns[binary_blob_idx].field_type.collate = "binary".to_owned();
    columns[enum_idx].field_type.elems = Some(vec!["red".to_owned(), "green".to_owned()]);
    columns[set_idx].field_type.elems = Some(vec!["read".to_owned(), "write".to_owned()]);
    TableInfo {
        pk_is_handle: true,
        max_col_id: columns.len() as i64,
        ..test_named_table(
            EXPORT_ALL_TYPES_TABLE_ID,
            EXPORT_ALL_TYPES_TABLE_NAME,
            columns,
        )
    }
}

fn append_all_types_column(
    columns: &mut Vec<ColumnInfo>,
    name: &str,
    tp: FieldTypeTp,
    flag: u32,
) -> usize {
    let id = columns.len() as i64 + 1;
    let offset = columns.len() as i64;
    columns.push(test_column(id, offset, name, tp, flag));
    columns.len() - 1
}

fn export_all_types_row(keyspace_id: u32, table_id: i64, handle: i64) -> (Vec<u8>, Vec<u8>) {
    let mut key = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    append_row_key(&mut key, table_id, handle).unwrap();

    let mut eval_ctx = EvalContext::default();
    let mut set_values = BufferVec::new();
    for value in ["read", "write"] {
        set_values.push(value);
    }
    let row = vec![
        Datum::Null,
        Datum::Bytes(b"unspecified-value".to_vec()),
        Datum::I64(1),
        Datum::I64(2),
        Datum::I64(3),
        Datum::I64(4),
        Datum::I64(5),
        Datum::U64(6),
        Datum::I64(2026),
        Datum::Dec("12345.6789".parse().unwrap()),
        Datum::F64(1.25),
        Datum::F64(2.5),
        Datum::Time(Time::parse_date(&mut eval_ctx, "2026-05-11").unwrap()),
        Datum::Time(Time::parse_date(&mut eval_ctx, "2026-05-12").unwrap()),
        Datum::Time(
            Time::parse_datetime(&mut eval_ctx, "2026-05-11 12:34:56.123456", 6, false).unwrap(),
        ),
        Datum::Time(
            Time::parse_timestamp(&mut eval_ctx, "2026-05-11 12:34:56.123456", 6, false).unwrap(),
        ),
        Datum::Dur(Duration::parse(&mut eval_ctx, "12:34:56.123456", 6).unwrap()),
        Datum::Bytes(b"varchar-value".to_vec()),
        Datum::Bytes(b"varstring-value".to_vec()),
        Datum::Bytes(b"string-value".to_vec()),
        Datum::Bytes(b"tinyblob-value".to_vec()),
        Datum::Bytes(b"blob-value".to_vec()),
        Datum::Bytes(b"mediumblob-value".to_vec()),
        Datum::Bytes(b"longblob-value".to_vec()),
        Datum::Bytes(vec![0, 159, 146]),
        Datum::U64(0b1010),
        Datum::Json(Json::from_str_val("json-value").unwrap()),
        Datum::Enum(Enum::new(b"green".to_vec(), 2)),
        Datum::Set(Set::new(Arc::new(set_values), 0b11)),
        Datum::Bytes(b"geometry-value".to_vec()),
        Datum::VectorFloat32(VectorFloat32::copy_from_f32(&[1.0, 2.0, 3.0])),
    ];
    let col_ids = (2..=row.len() as i64 + 1).collect::<Vec<_>>();
    let value = encode_row(&mut eval_ctx, row, &col_ids).unwrap();
    (key, value)
}

pub(crate) struct MockObjectDfs {
    runtime: tokio::runtime::Runtime,
    storage_name: String,
    objects: Mutex<HashMap<String, Bytes>>,
}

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

pub(crate) fn test_io_context(dfs: Arc<dyn Dfs>) -> PackedExportContext {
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

pub(crate) struct SnapshotOrdersFixture {
    pub(crate) ctx: PackedExportContext,
    pub(crate) object_dfs: Arc<MockObjectDfs>,
}

impl SnapshotOrdersFixture {
    pub(crate) fn new(include_other_table: bool) -> Self {
        Self::with_order_rows(&[(7, b"alice".as_ref())], include_other_table)
    }

    pub(crate) fn with_order_rows(order_rows: &[(i64, &[u8])], include_other_table: bool) -> Self {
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

    pub(crate) fn resolve_orders(&mut self) -> ResolvedExportTable {
        block_on(self.ctx.load_resolved_export_tables(|db, table| {
            db.name.l == "analytics" && table.name.l == "orders"
        }))
        .unwrap()
        .remove(0)
    }

    pub(crate) fn scan_order_columns(&mut self) -> ExportColumns {
        let table = self.resolve_orders();
        block_on(self.ctx.scan_table_columns(&table)).unwrap()
    }

    pub(crate) fn build_orders_batch(&mut self) -> IcebergColumnBatch {
        let table = self.resolve_orders();
        block_on(self.ctx.build_iceberg_table_batch(&table)).unwrap()
    }

    pub(crate) fn publish_orders_under(
        &mut self,
        warehouse_root: &str,
    ) -> IcebergMetadataFileFacts {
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

pub(crate) struct StoredPublishedIcebergTable {
    pub(crate) facts: IcebergMetadataFileFacts,
    pub(crate) metadata: IcebergSpecTableMetadata,
    pub(crate) manifest_list: IcebergSpecManifestList,
    pub(crate) manifest: IcebergSpecManifest,
}

impl StoredPublishedIcebergTable {
    pub(crate) fn load(dfs: &dyn Dfs, facts: IcebergMetadataFileFacts) -> Self {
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

    pub(crate) fn snapshot(&self) -> &iceberg::spec::Snapshot {
        self.metadata.current_snapshot().unwrap()
    }

    pub(crate) fn snapshot_summary_value(&self, key: &str) -> &str {
        self.snapshot()
            .summary()
            .additional_properties
            .get(key)
            .unwrap()
    }

    pub(crate) fn assert_initial_metadata_file(&self, storage_name: &str, object_key_prefix: &str) {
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

    pub(crate) fn assert_schema_uses_fresh_field_ids(
        &self,
        highest_field_id: i32,
        original_field_id: i32,
    ) {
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

    pub(crate) fn assert_parquet_object_keys_under(
        &self,
        storage_name: &str,
        object_key_prefix: &str,
    ) {
        for entry_idx in 0..self.manifest.entries().len() {
            let parquet_object_key = self.parquet_object_key_for_entry(storage_name, entry_idx);
            assert!(parquet_object_key.starts_with(object_key_prefix));
            assert!(parquet_object_key.ends_with(".parquet"));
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

pub(crate) fn split_iceberg_columnar_batch(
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

pub(crate) fn test_index_column(offset: isize, name: &str) -> IndexColumn {
    IndexColumn {
        name: CiStr {
            o: name.to_owned(),
            l: name.to_lowercase(),
        },
        offset,
        length: -1,
    }
}

pub(crate) fn test_primary_index(idx_cols: Vec<IndexColumn>) -> IndexInfo {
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
