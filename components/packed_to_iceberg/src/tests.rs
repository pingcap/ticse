// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    env,
    sync::{Arc, Mutex},
};

use ::parquet::{
    basic::{LogicalType as ParquetLogicalType, TimeUnit as ParquetTimeUnit},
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
    Operation as IcebergSpecOperation, PrimitiveType as IcebergSpecPrimitiveType,
    TableMetadata as IcebergSpecTableMetadata,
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
        Datum, datum,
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
    context::PackedContentDfs,
    export::{iceberg_field_from_column, resolve_export_tables},
    metadata::iceberg_s3_object_key,
    snapshot_reader::{SnapshotKvScanner, new_default_snapshot_read_ctx},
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
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        Ok(self
            .pairs
            .iter()
            .filter(|(key, _)| key.as_slice() >= start && key.as_slice() < end)
            .cloned()
            .collect())
    }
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
                .map(iceberg_field_from_column)
                .collect::<Result<Vec<_>, _>>()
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
    ctx: &PackedExportContext,
) -> (ResolvedExportTable, IcebergTableBatch) {
    let dbs = block_on(load_schema(
        ctx.kv_scanner(),
        &ApiV2::get_keyspace_prefix_by_id(ctx.keyspace_id()),
        ctx.read_ts(),
    ))
    .unwrap();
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
        let batch = block_on(table.build_iceberg_table_batch_from(ctx)).unwrap();
        if !batch.rows.is_empty() {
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
    ctx: &PackedExportContext,
) -> (ResolvedExportTable, Vec<IcebergTableBatch>) {
    let dbs = block_on(load_schema(
        ctx.kv_scanner(),
        &ApiV2::get_keyspace_prefix_by_id(ctx.keyspace_id()),
        ctx.read_ts(),
    ))
    .unwrap();
    let mut targets: Vec<(String, String, usize)> = dbs
        .iter()
        .flat_map(|db| {
            db.tables
                .iter()
                .filter(|table| table_supports_iceberg_batch(table))
                .map(move |table| {
                    let (start, end) = table_row_key_range(ctx.keyspace_id(), table.id);
                    (
                        db.name.o.clone(),
                        table.name.o.clone(),
                        ctx.scanner.shard_count(&start, &end),
                    )
                })
        })
        .collect();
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
        let batches = block_on(table.build_iceberg_table_batches_by_shard_from(ctx)).unwrap();
        let row_count: usize = batches.iter().map(|batch| batch.rows.len()).sum();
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

fn split_iceberg_batch_rows(
    batch: &IcebergTableBatch,
    chunk_size: usize,
) -> Vec<IcebergTableBatch> {
    assert!(chunk_size > 0, "chunk_size must be positive");
    batch
        .rows
        .chunks(chunk_size)
        .map(|rows| IcebergTableBatch {
            database_name: batch.database_name.clone(),
            table_name: batch.table_name.clone(),
            fields: batch.fields.clone(),
            rows: rows.to_vec(),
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
        schema
            .decode_record_key_value_as_strings(&key, &value)
            .unwrap(),
        vec![Some("7".to_owned()), Some("alice".to_owned())]
    );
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
        schema
            .decode_record_key_value_as_strings(&key, &value)
            .unwrap(),
        vec![
            Some("acme".to_owned()),
            Some("9".to_owned()),
            Some("bob".to_owned())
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
    let resolved = block_on(load_resolved_export_tables(
        Arc::new(MockKvScanner {
            pairs: schema_pairs(keyspace_id, &dbs),
        }),
        keyspace_id,
        TimeStamp::new(123),
        &[ExportTableTarget::new("analytics", "orders")],
    ))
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
    assert_eq!(ctx.scanner.shard_count(&keyspace_start, &keyspace_end), 2);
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

    let dfs = PackedContentDfs::from_packed_backup(inner.clone(), &packed);
    let data = inner
        .get_runtime()
        .block_on(dfs.read_file(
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

    let dfs = PackedContentDfs::from_packed_backup(inner.clone(), &PackedBackup::new());
    let err = inner
        .get_runtime()
        .block_on(dfs.read_file(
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

    let (start, end) = table_row_key_range(KEYSPACE_ID, table_id);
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
fn playground_scan_export_table_rows_from_snapshot() {
    let read_ts = TimeStamp::new(1);
    let table_id = 42;
    let other_table_id = 43;
    let export_table = TableInfo {
        id: table_id,
        pk_is_handle: true,
        ..test_named_table(
            table_id,
            "Orders",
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
    };
    let other_table = TableInfo {
        id: other_table_id,
        pk_is_handle: true,
        ..test_named_table(
            other_table_id,
            "Payments",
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
    };
    let db = test_db(7, "Analytics", vec![export_table.clone(), other_table]);
    let (engine, applier_tx) = new_test_engine_api_v2();
    let mut export_row_key = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID);
    append_row_key(&mut export_row_key, table_id, 7).unwrap();
    let export_row_value = encode_row(
        &mut EvalContext::default(),
        vec![Datum::Bytes(b"alice".to_vec())],
        &[2],
    )
    .unwrap();
    let mut other_row_key = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID);
    append_row_key(&mut other_row_key, other_table_id, 9).unwrap();
    let other_row_value = encode_row(
        &mut EvalContext::default(),
        vec![Datum::Bytes(b"bob".to_vec())],
        &[2],
    )
    .unwrap();

    let mut wb = WriteBatch::default();
    wb.reset(1);
    let user_meta = UserMeta::new(read_ts.into_inner(), 1).to_array();
    for (key, value) in schema_pairs(KEYSPACE_ID, &[db]) {
        wb.put(WRITE_CF, &key, &value, 0, &user_meta, 1);
    }
    wb.put(
        WRITE_CF,
        &export_row_key,
        &export_row_value,
        0,
        &user_meta,
        1,
    );
    wb.put(WRITE_CF, &other_row_key, &other_row_value, 0, &user_meta, 1);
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

    let resolved = block_on(load_resolved_export_tables(
        Arc::new(scanner.clone()),
        KEYSPACE_ID,
        read_ts,
        &[ExportTableTarget::new("analytics", "orders")],
    ))
    .unwrap();
    let rows = block_on(scan_export_table_rows(
        Arc::new(scanner),
        KEYSPACE_ID,
        read_ts,
        &resolved[0],
    ))
    .unwrap();

    assert_eq!(rows.column_names, vec!["id".to_owned(), "name".to_owned()]);
    assert_eq!(
        rows.rows,
        vec![vec![Some("7".to_owned()), Some("alice".to_owned())]],
    );
}

#[test]
fn playground_build_iceberg_table_batch_from_packed_export_context() {
    let read_ts = TimeStamp::new(1);
    let table_id = 42;
    let export_table = TableInfo {
        id: table_id,
        pk_is_handle: true,
        ..test_named_table(
            table_id,
            "Orders",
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
    };
    let db = test_db(7, "Analytics", vec![export_table]);
    let (engine, applier_tx) = new_test_engine_api_v2();
    let mut export_row_key = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID);
    append_row_key(&mut export_row_key, table_id, 7).unwrap();
    let export_row_value = encode_row(
        &mut EvalContext::default(),
        vec![Datum::Bytes(b"alice".to_vec())],
        &[2],
    )
    .unwrap();

    let mut wb = WriteBatch::default();
    wb.reset(1);
    let user_meta = UserMeta::new(read_ts.into_inner(), 1).to_array();
    for (key, value) in schema_pairs(KEYSPACE_ID, &[db]) {
        wb.put(WRITE_CF, &key, &value, 0, &user_meta, 1);
    }
    wb.put(
        WRITE_CF,
        &export_row_key,
        &export_row_value,
        0,
        &user_meta,
        1,
    );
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
    let ctx = PackedExportContext {
        keyspace_id: KEYSPACE_ID,
        read_ts,
        scanner: Arc::new(scanner),
    };

    let resolved =
        block_on(ctx.load_resolved_export_tables(&[ExportTableTarget::new("analytics", "orders")]))
            .unwrap();
    let batch = block_on(resolved[0].build_iceberg_table_batch_from(&ctx)).unwrap();
    let dfs = MockObjectDfs::new();
    let published =
        block_on(resolved[0].publish_initial_table_under_s3_dfs_from(&ctx, &dfs, "warehouse"))
            .unwrap();

    assert_eq!(batch.database_name, "Analytics");
    assert_eq!(batch.table_name, "Orders");
    assert_eq!(
        batch.fields,
        vec![
            IcebergField {
                field_id: 1,
                name: "id".to_owned(),
                nullable: false,
                data_type: IcebergPrimitiveType::Long,
            },
            IcebergField {
                field_id: 2,
                name: "name".to_owned(),
                nullable: true,
                data_type: IcebergPrimitiveType::String,
            },
        ]
    );
    assert_eq!(
        batch.rows,
        vec![vec![
            Some(IcebergValue::Long(7)),
            Some(IcebergValue::String("alice".to_owned())),
        ]],
    );
    assert!(
        published
            .object_key
            .starts_with("warehouse/analytics/orders/metadata/00000-")
    );
    assert_eq!(
        published.metadata_location,
        format!("s3://mock-bucket/{}", published.object_key)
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
fn build_iceberg_table_batch_maps_datetime_columns_to_timestamp_micros() {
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
            ],
        ),
    };
    let rows = ExportTableRows {
        column_names: vec!["o_id".to_owned(), "o_entry_d".to_owned()],
        rows: vec![vec![
            Some("1".to_owned()),
            Some("2024-04-20 13:14:15.123456".to_owned()),
        ]],
    };

    let batch = table.build_iceberg_table_batch(rows).unwrap();
    let fresh = batch.with_fresh_field_ids().unwrap();
    let parquet = fresh.encode_parquet_bytes().unwrap();
    let reader = SerializedFileReader::new(parquet.bytes.clone()).unwrap();
    let schema_fields = reader.metadata().file_metadata().schema().get_fields();
    let expected_micros =
        NaiveDateTime::parse_from_str("2024-04-20 13:14:15.123456", "%Y-%m-%d %H:%M:%S%.f")
            .unwrap()
            .and_utc()
            .timestamp_micros();

    assert_eq!(batch.fields[1].data_type, IcebergPrimitiveType::DateTime);
    assert_eq!(
        batch.rows[0][1],
        Some(IcebergValue::DateTimeMicros(expected_micros))
    );
    assert_eq!(
        schema_fields[1].get_basic_info().logical_type(),
        Some(ParquetLogicalType::Timestamp {
            is_adjusted_to_u_t_c: false,
            unit: ParquetTimeUnit::MICROS(Default::default()),
        })
    );
}

#[test]
#[ignore = "requires local MinIO real packed backup"]
fn playground_load_resolved_export_tables_from_real_packed_export_context() {
    test_util::init_log_for_test();

    let ctx = real_packed_export_context();
    let dbs = block_on(load_schema(
        ctx.kv_scanner(),
        &ApiV2::get_keyspace_prefix_by_id(ctx.keyspace_id()),
        ctx.read_ts(),
    ))
    .unwrap();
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
fn playground_scan_export_table_rows_from_real_packed_export_context() {
    test_util::init_log_for_test();

    let ctx = real_packed_export_context();
    let dbs = block_on(load_schema(
        ctx.kv_scanner(),
        &ApiV2::get_keyspace_prefix_by_id(ctx.keyspace_id()),
        ctx.read_ts(),
    ))
    .unwrap();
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
    let rows = block_on(resolved[0].scan_rows_from(&ctx)).unwrap();

    assert_eq!(resolved.len(), 1);
    assert_eq!(resolved[0].database_name, *database_name);
    assert_eq!(resolved[0].table_info.name.o, *table_name);
    assert!(!rows.column_names.is_empty());
}

#[test]
#[ignore = "requires local MinIO real packed backup"]
fn playground_build_iceberg_table_batch_from_real_packed_export_context() {
    test_util::init_log_for_test();

    let ctx = real_packed_export_context();
    let dbs = block_on(load_schema(
        ctx.kv_scanner(),
        &ApiV2::get_keyspace_prefix_by_id(ctx.keyspace_id()),
        ctx.read_ts(),
    ))
    .unwrap();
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
    let batch = block_on(resolved[0].build_iceberg_table_batch_from(&ctx)).unwrap();

    assert_eq!(resolved.len(), 1);
    assert_eq!(batch.database_name, *database_name);
    assert_eq!(batch.table_name, *table_name);
    assert!(!batch.fields.is_empty());
    assert!(batch.rows.iter().all(|row| row.len() == batch.fields.len()));
}

#[test]
#[ignore = "requires local MinIO real packed backup"]
fn playground_real_tpcc_business_tables_are_schema_supported_for_iceberg_batches() {
    test_util::init_log_for_test();

    let ctx = real_packed_export_context();
    let dbs = block_on(load_schema(
        ctx.kv_scanner(),
        &ApiV2::get_keyspace_prefix_by_id(ctx.keyspace_id()),
        ctx.read_ts(),
    ))
    .unwrap();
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
    let ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
    let dbs = block_on(load_schema(
        ctx.kv_scanner(),
        &ApiV2::get_keyspace_prefix_by_id(ctx.keyspace_id()),
        ctx.read_ts(),
    ))
    .unwrap();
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
    let batch = block_on(resolved[0].build_iceberg_table_batch_from(&ctx)).unwrap();
    let datetime_field = batch
        .fields
        .iter()
        .find(|field| field.name.eq_ignore_ascii_case("o_entry_d"))
        .unwrap();
    let warehouse_root = format!("tmp/packed-to-iceberg-datetime/{}", packed.keyspace_id);
    let facts = dfs
        .get_runtime()
        .block_on(resolved[0].publish_initial_table_under_s3_dfs_from(
            &ctx,
            dfs.as_ref(),
            &warehouse_root,
        ))
        .unwrap();

    assert_eq!(datetime_field.data_type, IcebergPrimitiveType::DateTime);
    assert!(!batch.rows.is_empty(), "tpcc.orders should not be empty");
    assert_eq!(
        duckdb_count_rows_from_iceberg_metadata_location(&facts.metadata_location),
        batch.rows.len() as u64
    );
}

#[test]
#[ignore = "requires local MinIO real packed backup"]
fn playground_encode_iceberg_table_batch_as_parquet_bytes_from_real_packed_export_context() {
    test_util::init_log_for_test();

    let ctx = real_packed_export_context();
    let dbs = block_on(load_schema(
        ctx.kv_scanner(),
        &ApiV2::get_keyspace_prefix_by_id(ctx.keyspace_id()),
        ctx.read_ts(),
    ))
    .unwrap();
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
    let batch = block_on(resolved[0].build_iceberg_table_batch_from(&ctx)).unwrap();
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
    assert_eq!(schema_fields.len(), fresh.fields.len());
    for (parquet_field, field) in schema_fields.iter().zip(fresh.fields.iter()) {
        assert_eq!(parquet_field.get_basic_info().id(), field.field_id);
        assert_eq!(
            metadata
                .current_schema()
                .field_by_id(field.field_id)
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
    let ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
    let dbs = block_on(load_schema(
        ctx.kv_scanner(),
        &ApiV2::get_keyspace_prefix_by_id(ctx.keyspace_id()),
        ctx.read_ts(),
    ))
    .unwrap();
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
    let batch = block_on(resolved[0].build_iceberg_table_batch_from(&ctx)).unwrap();
    let parquet = batch.encode_parquet_bytes().unwrap();
    let object_key = format!(
        "tmp/packed-to-iceberg/{}/{}/{}.parquet",
        packed.keyspace_id, resolved[0].database_id, resolved[0].table_info.id,
    );
    let facts = dfs
        .get_runtime()
        .block_on(parquet.write_to_object_key(dfs.as_ref(), object_key.clone()))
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
    let ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
    let dbs = block_on(load_schema(
        ctx.kv_scanner(),
        &ApiV2::get_keyspace_prefix_by_id(ctx.keyspace_id()),
        ctx.read_ts(),
    ))
    .unwrap();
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
    let batch = block_on(resolved[0].build_iceberg_table_batch_from(&ctx)).unwrap();
    let parquet = batch.encode_parquet_bytes().unwrap();
    let object_key = format!(
        "tmp/packed-to-iceberg/{}/{}/{}.parquet",
        packed.keyspace_id, resolved[0].database_id, resolved[0].table_info.id,
    );
    let facts = dfs
        .get_runtime()
        .block_on(parquet.write_to_object_key(dfs.as_ref(), object_key.clone()))
        .unwrap();

    let descriptor = facts.describe_for_s3_dfs(dfs.as_ref()).unwrap();

    assert_eq!(
        descriptor,
        IcebergDataFileDescriptor {
            location: format!("s3://{}/{}", dfs.get_storage_name(), object_key),
            file_format: IcebergDataFileFormat::Parquet,
            file_size_bytes: parquet.bytes.len() as u64,
            record_count: parquet.row_count as u64,
        }
    );
}

#[test]
fn playground_build_iceberg_table_batch_from_export_rows() {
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
    let batch = resolved
        .build_iceberg_table_batch(ExportTableRows {
            column_names: vec!["id".to_owned(), "tax".to_owned(), "name".to_owned()],
            rows: vec![vec![
                Some("7".to_owned()),
                Some("0.0725".to_owned()),
                Some("alice".to_owned()),
            ]],
        })
        .unwrap();

    assert_eq!(batch.database_name, "Analytics");
    assert_eq!(batch.table_name, "Orders");
    assert_eq!(
        batch.fields,
        vec![
            IcebergField {
                field_id: 1,
                name: "id".to_owned(),
                nullable: false,
                data_type: IcebergPrimitiveType::Long,
            },
            IcebergField {
                field_id: 2,
                name: "tax".to_owned(),
                nullable: true,
                data_type: IcebergPrimitiveType::String,
            },
            IcebergField {
                field_id: 3,
                name: "name".to_owned(),
                nullable: true,
                data_type: IcebergPrimitiveType::String,
            },
        ]
    );
    assert_eq!(
        batch.rows,
        vec![vec![
            Some(IcebergValue::Long(7)),
            Some(IcebergValue::String("0.0725".to_owned())),
            Some(IcebergValue::String("alice".to_owned())),
        ]],
    );
}

#[test]
fn playground_encode_iceberg_table_batch_as_parquet_bytes() {
    let batch = IcebergTableBatch {
        database_name: "Analytics".to_owned(),
        table_name: "Orders".to_owned(),
        fields: vec![
            IcebergField {
                field_id: 1,
                name: "id".to_owned(),
                nullable: false,
                data_type: IcebergPrimitiveType::Long,
            },
            IcebergField {
                field_id: 2,
                name: "name".to_owned(),
                nullable: true,
                data_type: IcebergPrimitiveType::String,
            },
        ],
        rows: vec![
            vec![
                Some(IcebergValue::Long(7)),
                Some(IcebergValue::String("alice".to_owned())),
            ],
            vec![Some(IcebergValue::Long(8)), None],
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
fn iceberg_table_batch_converts_to_official_schema() {
    let batch = IcebergTableBatch {
        database_name: "Analytics".to_owned(),
        table_name: "Orders".to_owned(),
        fields: vec![
            IcebergField {
                field_id: 1,
                name: "id".to_owned(),
                nullable: false,
                data_type: IcebergPrimitiveType::Long,
            },
            IcebergField {
                field_id: 2,
                name: "name".to_owned(),
                nullable: true,
                data_type: IcebergPrimitiveType::String,
            },
        ],
        rows: vec![],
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
    let batch = IcebergTableBatch {
        database_name: "Analytics".to_owned(),
        table_name: "Orders".to_owned(),
        fields: vec![
            IcebergField {
                field_id: 101,
                name: "id".to_owned(),
                nullable: false,
                data_type: IcebergPrimitiveType::Long,
            },
            IcebergField {
                field_id: 205,
                name: "name".to_owned(),
                nullable: true,
                data_type: IcebergPrimitiveType::String,
            },
        ],
        rows: vec![],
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

    assert_eq!(fresh.fields[0].field_id, 1);
    assert_eq!(fresh.fields[1].field_id, 2);
    assert_eq!(
        parquet_fields[0].get_basic_info().id(),
        fresh.fields[0].field_id
    );
    assert_eq!(
        parquet_fields[1].get_basic_info().id(),
        fresh.fields[1].field_id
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
    let batch = IcebergTableBatch {
        database_name: "Analytics".to_owned(),
        table_name: "Orders".to_owned(),
        fields: vec![
            IcebergField {
                field_id: 101,
                name: "id".to_owned(),
                nullable: false,
                data_type: IcebergPrimitiveType::Long,
            },
            IcebergField {
                field_id: 205,
                name: "name".to_owned(),
                nullable: true,
                data_type: IcebergPrimitiveType::String,
            },
        ],
        rows: vec![vec![
            Some(IcebergValue::Long(7)),
            Some(IcebergValue::String("alice".to_owned())),
        ]],
    };
    let table_location = "s3://mock-bucket/warehouse/analytics/orders".to_owned();

    let artifact = batch
        .build_initial_table_metadata_artifact(table_location.clone())
        .unwrap();
    let parsed = serde_json::from_slice::<IcebergSpecTableMetadata>(&artifact.json_bytes).unwrap();
    let metadata_json = serde_json::from_slice::<serde_json::Value>(&artifact.json_bytes).unwrap();

    assert_eq!(artifact.metadata, parsed);
    assert!(
        artifact
            .metadata
            .current_schema()
            .field_by_id(101)
            .is_none()
    );
    assert_eq!(
        artifact
            .metadata
            .current_schema()
            .field_by_id(1)
            .unwrap()
            .name,
        "id"
    );
    assert_eq!(
        artifact
            .metadata
            .current_schema()
            .field_by_id(2)
            .unwrap()
            .name,
        "name"
    );
    assert_eq!(artifact.metadata.current_schema().highest_field_id(), 2);
    assert_eq!(artifact.metadata.location(), table_location.as_str());
    assert_eq!(metadata_json["format-version"], 2);
    assert_eq!(metadata_json["location"], table_location);
    assert_eq!(metadata_json["last-column-id"], 2);
}

#[test]
fn playground_add_initial_append_snapshot_to_iceberg_table_metadata_artifact() {
    let batch = IcebergTableBatch {
        database_name: "Analytics".to_owned(),
        table_name: "Orders".to_owned(),
        fields: vec![
            IcebergField {
                field_id: 101,
                name: "id".to_owned(),
                nullable: false,
                data_type: IcebergPrimitiveType::Long,
            },
            IcebergField {
                field_id: 205,
                name: "name".to_owned(),
                nullable: true,
                data_type: IcebergPrimitiveType::String,
            },
        ],
        rows: vec![
            vec![
                Some(IcebergValue::Long(7)),
                Some(IcebergValue::String("alice".to_owned())),
            ],
            vec![Some(IcebergValue::Long(8)), None],
        ],
    };
    let artifact = batch
        .build_initial_table_metadata_artifact(
            "s3://mock-bucket/warehouse/analytics/orders".to_owned(),
        )
        .unwrap();
    let descriptor = IcebergDataFileFacts {
        object_key: "warehouse/analytics/orders/data/00000.parquet".to_owned(),
        file_size_bytes: 517,
        row_count: 2,
    }
    .describe_at_location("s3://mock-bucket/warehouse/analytics/orders/data/00000.parquet")
    .unwrap();

    let appended = artifact.with_initial_append_snapshot(&descriptor).unwrap();
    let parsed = serde_json::from_slice::<IcebergSpecTableMetadata>(&appended.json_bytes).unwrap();
    let snapshot = appended.metadata.current_snapshot().unwrap();
    let manifest_file_name = snapshot.manifest_list().rsplit('/').next().unwrap();

    assert_eq!(appended.metadata, parsed);
    assert_eq!(
        appended.metadata.current_snapshot_id(),
        Some(snapshot.snapshot_id())
    );
    assert_eq!(appended.metadata.history().len(), 1);
    assert_eq!(
        appended
            .metadata
            .snapshot_for_ref(ICEBERG_MAIN_BRANCH)
            .unwrap()
            .snapshot_id(),
        snapshot.snapshot_id()
    );
    assert_eq!(snapshot.sequence_number(), 1);
    assert_eq!(
        snapshot.schema_id(),
        Some(appended.metadata.current_schema_id())
    );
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
    let batch = IcebergTableBatch {
        database_name: "Analytics".to_owned(),
        table_name: "Orders".to_owned(),
        fields: vec![
            IcebergField {
                field_id: 101,
                name: "id".to_owned(),
                nullable: false,
                data_type: IcebergPrimitiveType::Long,
            },
            IcebergField {
                field_id: 205,
                name: "name".to_owned(),
                nullable: true,
                data_type: IcebergPrimitiveType::String,
            },
        ],
        rows: vec![vec![
            Some(IcebergValue::Long(7)),
            Some(IcebergValue::String("alice".to_owned())),
        ]],
    };
    let artifact = batch
        .build_initial_table_metadata_artifact(
            "s3://mock-bucket/warehouse/analytics/orders".to_owned(),
        )
        .unwrap();
    let dfs = MockObjectDfs::new();

    let facts = block_on(artifact.write_initial_metadata_for_s3_dfs(&dfs)).unwrap();
    let stored = block_on(dfs.get_object(
        facts.object_key.clone(),
        facts.object_key.clone(),
        GetObjectOptions::default(),
    ))
    .unwrap();
    let file_name = facts.object_key.rsplit('/').next().unwrap();
    let metadata_uuid = file_name
        .strip_prefix("00000-")
        .unwrap()
        .strip_suffix(".metadata.json")
        .unwrap();

    assert_eq!(stored, artifact.json_bytes);
    assert_eq!(
        serde_json::from_slice::<IcebergSpecTableMetadata>(&stored).unwrap(),
        artifact.metadata
    );
    assert!(
        facts
            .object_key
            .starts_with("warehouse/analytics/orders/metadata/00000-")
    );
    assert!(facts.object_key.ends_with(".metadata.json"));
    Uuid::parse_str(metadata_uuid).unwrap();
    assert_eq!(
        facts.metadata_location,
        format!("s3://mock-bucket/{}", facts.object_key)
    );
    assert_eq!(facts.file_size_bytes, artifact.json_bytes.len() as u64);
}

#[test]
fn playground_write_initial_iceberg_snapshot_manifests_for_s3_dfs() {
    let batch = IcebergTableBatch {
        database_name: "Analytics".to_owned(),
        table_name: "Orders".to_owned(),
        fields: vec![
            IcebergField {
                field_id: 101,
                name: "id".to_owned(),
                nullable: false,
                data_type: IcebergPrimitiveType::Long,
            },
            IcebergField {
                field_id: 205,
                name: "name".to_owned(),
                nullable: true,
                data_type: IcebergPrimitiveType::String,
            },
        ],
        rows: vec![
            vec![
                Some(IcebergValue::Long(7)),
                Some(IcebergValue::String("alice".to_owned())),
            ],
            vec![Some(IcebergValue::Long(8)), None],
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
        .build_initial_table_metadata_artifact(
            "s3://mock-bucket/warehouse/analytics/orders".to_owned(),
        )
        .unwrap()
        .with_initial_append_snapshot(&descriptor)
        .unwrap();
    let dfs = MockObjectDfs::new();

    let facts =
        block_on(appended.write_initial_snapshot_manifests_for_s3_dfs(&dfs, &descriptor)).unwrap();
    let manifest_list_bytes = block_on(dfs.get_object(
        facts.manifest_list_object_key.clone(),
        facts.manifest_list_object_key.clone(),
        GetObjectOptions::default(),
    ))
    .unwrap();
    let manifest_bytes = block_on(dfs.get_object(
        facts.manifest_object_key.clone(),
        facts.manifest_object_key.clone(),
        GetObjectOptions::default(),
    ))
    .unwrap();
    let snapshot = appended.metadata.current_snapshot().unwrap();
    let default_spec_id = appended.metadata.default_partition_spec_id();
    let partition_type = appended
        .metadata
        .default_partition_spec()
        .partition_type(appended.metadata.current_schema())
        .unwrap();
    let manifest_list = IcebergSpecManifestList::parse_with_version(
        &manifest_list_bytes,
        appended.metadata.format_version(),
        move |spec_id| {
            if spec_id == default_spec_id {
                Ok(Some(partition_type.clone()))
            } else {
                Ok(None)
            }
        },
    )
    .unwrap();
    let manifest = IcebergSpecManifest::parse_avro(&manifest_bytes).unwrap();
    let manifest_list_entry = manifest_list.entries().first().unwrap();
    let manifest_entry = manifest.entries().first().unwrap();

    assert_eq!(facts.manifest_list_location, snapshot.manifest_list());
    assert_eq!(
        facts.manifest_list_file_size_bytes,
        manifest_list_bytes.len() as u64
    );
    assert_eq!(facts.manifest_file_size_bytes, manifest_bytes.len() as u64);
    assert!(
        facts
            .manifest_object_key
            .starts_with("warehouse/analytics/orders/metadata/")
    );
    assert!(facts.manifest_object_key.ends_with("-m0.avro"));
    assert_eq!(manifest_list.entries().len(), 1);
    assert_eq!(manifest_list_entry.manifest_path, facts.manifest_location);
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
        Some(descriptor.record_count)
    );
    assert_eq!(manifest.entries().len(), 1);
    assert_eq!(manifest_entry.status(), IcebergSpecManifestStatus::Added);
    assert_eq!(manifest_entry.file_path(), descriptor.location);
    assert_eq!(
        manifest_entry.file_size_in_bytes(),
        descriptor.file_size_bytes
    );
    assert_eq!(manifest_entry.record_count(), descriptor.record_count);
    assert_eq!(
        manifest_entry.file_format(),
        IcebergSpecDataFileFormat::Parquet
    );
    assert!(manifest_entry.data_file().partition().fields().is_empty());
}

#[test]
#[ignore = "requires local MinIO real packed backup"]
fn playground_write_initial_iceberg_snapshot_manifests_for_s3_dfs_from_real_packed_backup() {
    test_util::init_log_for_test();

    let dfs = real_packed_meta_dfs();
    let packed =
        get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key()).unwrap();
    let ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
    let dbs = block_on(load_schema(
        ctx.kv_scanner(),
        &ApiV2::get_keyspace_prefix_by_id(ctx.keyspace_id()),
        ctx.read_ts(),
    ))
    .unwrap();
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
    let batch = block_on(resolved[0].build_iceberg_table_batch_from(&ctx)).unwrap();
    let parquet = batch.encode_parquet_bytes().unwrap();
    let table_object_key = format!(
        "tmp/packed-to-iceberg/{}/{}/{}",
        packed.keyspace_id, resolved[0].database_id, resolved[0].table_info.id,
    );
    let parquet_object_key = format!("{table_object_key}/data/00000-{}.parquet", Uuid::new_v4());
    let parquet_facts = dfs
        .get_runtime()
        .block_on(parquet.write_to_object_key(dfs.as_ref(), parquet_object_key))
        .unwrap();
    let descriptor = parquet_facts.describe_for_s3_dfs(dfs.as_ref()).unwrap();
    let appended = batch
        .build_initial_table_metadata_artifact(format!(
            "s3://{}/{}",
            dfs.get_storage_name(),
            table_object_key,
        ))
        .unwrap()
        .with_initial_append_snapshot(&descriptor)
        .unwrap();

    let facts = dfs
        .get_runtime()
        .block_on(appended.write_initial_snapshot_manifests_for_s3_dfs(dfs.as_ref(), &descriptor))
        .unwrap();
    let manifest_list_bytes = dfs
        .get_runtime()
        .block_on(dfs.get_object(
            facts.manifest_list_object_key.clone(),
            facts.manifest_list_object_key.clone(),
            GetObjectOptions::default(),
        ))
        .unwrap();
    let manifest_bytes = dfs
        .get_runtime()
        .block_on(dfs.get_object(
            facts.manifest_object_key.clone(),
            facts.manifest_object_key.clone(),
            GetObjectOptions::default(),
        ))
        .unwrap();
    let snapshot = appended.metadata.current_snapshot().unwrap();
    let default_spec_id = appended.metadata.default_partition_spec_id();
    let partition_type = appended
        .metadata
        .default_partition_spec()
        .partition_type(appended.metadata.current_schema())
        .unwrap();
    let manifest_list = IcebergSpecManifestList::parse_with_version(
        &manifest_list_bytes,
        appended.metadata.format_version(),
        move |spec_id| {
            if spec_id == default_spec_id {
                Ok(Some(partition_type.clone()))
            } else {
                Ok(None)
            }
        },
    )
    .unwrap();
    let manifest = IcebergSpecManifest::parse_avro(&manifest_bytes).unwrap();
    let manifest_list_entry = manifest_list.entries().first().unwrap();
    let manifest_entry = manifest.entries().first().unwrap();

    assert_eq!(facts.manifest_list_location, snapshot.manifest_list());
    assert_eq!(manifest_list.entries().len(), 1);
    assert_eq!(manifest.entries().len(), 1);
    assert_eq!(manifest_list_entry.manifest_path, facts.manifest_location);
    assert_eq!(
        manifest_list_entry.added_snapshot_id,
        snapshot.snapshot_id()
    );
    assert_eq!(manifest_entry.file_path(), descriptor.location);
    assert_eq!(manifest_entry.record_count(), descriptor.record_count);
    assert_eq!(
        manifest_entry.file_format(),
        IcebergSpecDataFileFormat::Parquet
    );
}

#[test]
#[ignore = "requires local MinIO real packed backup"]
fn playground_build_initial_iceberg_table_metadata_artifact_from_real_packed_export_context() {
    test_util::init_log_for_test();

    let ctx = real_packed_export_context();
    let dbs = block_on(load_schema(
        ctx.kv_scanner(),
        &ApiV2::get_keyspace_prefix_by_id(ctx.keyspace_id()),
        ctx.read_ts(),
    ))
    .unwrap();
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
    let batch = block_on(resolved[0].build_iceberg_table_batch_from(&ctx)).unwrap();
    let fresh = batch.with_fresh_field_ids().unwrap();
    let artifact = batch
        .build_initial_table_metadata_artifact(format!(
            "s3://mock-bucket/warehouse/{}/{}",
            batch.database_name.to_lowercase(),
            batch.table_name.to_lowercase(),
        ))
        .unwrap();
    let parsed = serde_json::from_slice::<IcebergSpecTableMetadata>(&artifact.json_bytes).unwrap();

    assert_eq!(artifact.metadata, parsed);
    assert_eq!(
        artifact.metadata.current_schema().highest_field_id(),
        fresh.fields.len() as i32
    );
    for field in &fresh.fields {
        assert_eq!(
            artifact
                .metadata
                .current_schema()
                .field_by_id(field.field_id)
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
    let ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
    let dbs = block_on(load_schema(
        ctx.kv_scanner(),
        &ApiV2::get_keyspace_prefix_by_id(ctx.keyspace_id()),
        ctx.read_ts(),
    ))
    .unwrap();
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
    let batch = block_on(resolved[0].build_iceberg_table_batch_from(&ctx)).unwrap();
    let fresh = batch.with_fresh_field_ids().unwrap();
    let parquet = fresh.encode_parquet_bytes().unwrap();
    let table_object_key = format!(
        "tmp/packed-to-iceberg/{}/{}/{}",
        packed.keyspace_id, resolved[0].database_id, resolved[0].table_info.id,
    );
    let parquet_object_key = format!("{table_object_key}/data/00000-{}.parquet", Uuid::new_v4());
    let parquet_facts = dfs
        .get_runtime()
        .block_on(parquet.write_to_object_key(dfs.as_ref(), parquet_object_key))
        .unwrap();
    let descriptor = parquet_facts.describe_for_s3_dfs(dfs.as_ref()).unwrap();
    let artifact = batch
        .build_initial_table_metadata_artifact(format!(
            "s3://{}/{}",
            dfs.get_storage_name(),
            table_object_key,
        ))
        .unwrap();
    let appended = artifact.with_initial_append_snapshot(&descriptor).unwrap();

    let facts = dfs
        .get_runtime()
        .block_on(appended.write_initial_metadata_for_s3_dfs(dfs.as_ref()))
        .unwrap();
    let stored = dfs
        .get_runtime()
        .block_on(dfs.get_object(
            facts.object_key.clone(),
            facts.object_key.clone(),
            GetObjectOptions::default(),
        ))
        .unwrap();
    let parsed = serde_json::from_slice::<IcebergSpecTableMetadata>(&stored).unwrap();
    let snapshot = parsed.current_snapshot().unwrap();

    assert_eq!(stored, appended.json_bytes);
    assert_eq!(
        parsed.current_snapshot_id(),
        appended.metadata.current_snapshot_id()
    );
    assert_eq!(snapshot.summary().operation, IcebergSpecOperation::Append);
    assert_eq!(
        snapshot
            .summary()
            .additional_properties
            .get("added-records")
            .unwrap(),
        &descriptor.record_count.to_string()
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
    let ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
    let dbs = block_on(load_schema(
        ctx.kv_scanner(),
        &ApiV2::get_keyspace_prefix_by_id(ctx.keyspace_id()),
        ctx.read_ts(),
    ))
    .unwrap();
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
    let batch = block_on(resolved[0].build_iceberg_table_batch_from(&ctx)).unwrap();
    let table_object_key = format!(
        "tmp/packed-to-iceberg/{}/{}/{}",
        packed.keyspace_id, resolved[0].database_id, resolved[0].table_info.id,
    );
    let artifact = batch
        .build_initial_table_metadata_artifact(format!(
            "s3://{}/{}",
            dfs.get_storage_name(),
            table_object_key,
        ))
        .unwrap();

    let facts = dfs
        .get_runtime()
        .block_on(artifact.write_initial_metadata_for_s3_dfs(dfs.as_ref()))
        .unwrap();
    let stored = dfs
        .get_runtime()
        .block_on(dfs.get_object(
            facts.object_key.clone(),
            facts.object_key.clone(),
            GetObjectOptions::default(),
        ))
        .unwrap();

    assert_eq!(stored, artifact.json_bytes);
    assert_eq!(
        serde_json::from_slice::<IcebergSpecTableMetadata>(&stored).unwrap(),
        artifact.metadata
    );
    assert!(
        facts
            .object_key
            .starts_with(&format!("{table_object_key}/metadata/00000-"))
    );
    assert!(facts.object_key.ends_with(".metadata.json"));
    assert_eq!(
        facts.metadata_location,
        format!("s3://{}/{}", dfs.get_storage_name(), facts.object_key)
    );
    assert_eq!(facts.file_size_bytes, artifact.json_bytes.len() as u64);
}

#[test]
#[ignore = "requires local MinIO real packed backup plus DuckDB"]
fn playground_duckdb_reads_multi_batch_published_metadata_location_from_real_packed_backup() {
    test_util::init_log_for_test();

    let dfs = real_packed_meta_dfs();
    let packed =
        get_packed_backup_meta_by_object_key(dfs.as_ref(), &real_packed_meta_object_key()).unwrap();
    let ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
    let (table, batch) = real_non_empty_iceberg_export(&ctx);
    assert!(
        is_tpcc_business_table_name(&table.table_info.name.o),
        "expected a tpcc business table, got {}.{} instead",
        table.database_name,
        table.table_info.name.o,
    );
    let batches = split_iceberg_batch_rows(&batch, (batch.rows.len() / 2).max(1));
    assert!(
        batches.len() >= 2,
        "expected enough rows to split {}.{} into multiple batches, got {} rows",
        table.database_name,
        table.table_info.name.o,
        batch.rows.len(),
    );
    let table_object_key = format!(
        "tmp/packed-to-iceberg/{}/{}/{}/multi-batch",
        packed.keyspace_id, table.database_id, table.table_info.id,
    );
    let facts = dfs
        .get_runtime()
        .block_on(IcebergTableBatch::publish_initial_table_batches_to_s3_dfs(
            &batches,
            dfs.as_ref(),
            table_object_key,
        ))
        .unwrap();
    let duckdb_row_count =
        duckdb_count_rows_from_iceberg_metadata_location(&facts.metadata_location);

    assert_eq!(
        duckdb_row_count,
        batch.rows.len() as u64,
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
    let ctx =
        PackedExportContext::from_packed_backup(&packed, dfs.clone(), MasterKey::new(&[7u8; 32]));
    let (table, batches) = real_non_empty_shard_batched_iceberg_export(&ctx);
    let total_rows: usize = batches.iter().map(|batch| batch.rows.len()).sum();
    let (start, end) = table_row_key_range(ctx.keyspace_id(), table.table_info.id);

    assert!(
        is_tpcc_business_table_name(&table.table_info.name.o),
        "expected a tpcc business table, got {}.{} instead",
        table.database_name,
        table.table_info.name.o,
    );
    assert!(
        ctx.scanner.shard_count(&start, &end) > 1,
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
fn playground_publish_initial_iceberg_table_to_s3_dfs() {
    let batch = IcebergTableBatch {
        database_name: "Analytics".to_owned(),
        table_name: "Orders".to_owned(),
        fields: vec![
            IcebergField {
                field_id: 101,
                name: "id".to_owned(),
                nullable: false,
                data_type: IcebergPrimitiveType::Long,
            },
            IcebergField {
                field_id: 205,
                name: "name".to_owned(),
                nullable: true,
                data_type: IcebergPrimitiveType::String,
            },
        ],
        rows: vec![
            vec![
                Some(IcebergValue::Long(7)),
                Some(IcebergValue::String("alice".to_owned())),
            ],
            vec![Some(IcebergValue::Long(8)), None],
        ],
    };
    let dfs = MockObjectDfs::new();

    let facts = block_on(batch.publish_initial_table_to_s3_dfs(&dfs, "warehouse/analytics/orders"))
        .unwrap();
    let metadata_bytes = block_on(dfs.get_object(
        facts.object_key.clone(),
        facts.object_key.clone(),
        GetObjectOptions::default(),
    ))
    .unwrap();
    let metadata = serde_json::from_slice::<IcebergSpecTableMetadata>(&metadata_bytes).unwrap();
    let snapshot = metadata.current_snapshot().unwrap();
    let manifest_list_object_key =
        iceberg_s3_object_key(&dfs.get_storage_name(), snapshot.manifest_list()).unwrap();
    let manifest_list_bytes = block_on(dfs.get_object(
        manifest_list_object_key.clone(),
        manifest_list_object_key.clone(),
        GetObjectOptions::default(),
    ))
    .unwrap();
    let default_spec_id = metadata.default_partition_spec_id();
    let partition_type = metadata
        .default_partition_spec()
        .partition_type(metadata.current_schema())
        .unwrap();
    let manifest_list = IcebergSpecManifestList::parse_with_version(
        &manifest_list_bytes,
        metadata.format_version(),
        move |spec_id| {
            if spec_id == default_spec_id {
                Ok(Some(partition_type.clone()))
            } else {
                Ok(None)
            }
        },
    )
    .unwrap();
    let manifest_location = manifest_list
        .entries()
        .first()
        .unwrap()
        .manifest_path
        .clone();
    let manifest_object_key =
        iceberg_s3_object_key(&dfs.get_storage_name(), &manifest_location).unwrap();
    let manifest_bytes = block_on(dfs.get_object(
        manifest_object_key.clone(),
        manifest_object_key.clone(),
        GetObjectOptions::default(),
    ))
    .unwrap();
    let manifest = IcebergSpecManifest::parse_avro(&manifest_bytes).unwrap();
    let manifest_entry = manifest.entries().first().unwrap();
    let parquet_object_key =
        iceberg_s3_object_key(&dfs.get_storage_name(), manifest_entry.file_path()).unwrap();
    let parquet_bytes = block_on(dfs.get_object(
        parquet_object_key.clone(),
        parquet_object_key.clone(),
        GetObjectOptions::default(),
    ))
    .unwrap();
    let parquet_reader = SerializedFileReader::new(parquet_bytes).unwrap();
    let parquet_fields = parquet_reader
        .metadata()
        .file_metadata()
        .schema()
        .get_fields();

    assert!(
        facts
            .object_key
            .starts_with("warehouse/analytics/orders/metadata/00000-")
    );
    assert!(facts.object_key.ends_with(".metadata.json"));
    assert_eq!(
        facts.metadata_location,
        format!("s3://mock-bucket/{}", facts.object_key)
    );
    assert_eq!(metadata.current_schema().highest_field_id(), 2);
    assert!(metadata.current_schema().field_by_id(101).is_none());
    assert_eq!(manifest_list.entries().len(), 1);
    assert_eq!(manifest.entries().len(), 1);
    assert!(parquet_object_key.starts_with("warehouse/analytics/orders/data/00000-"));
    assert!(parquet_object_key.ends_with(".parquet"));
    assert_eq!(parquet_reader.metadata().file_metadata().num_rows(), 2);
    assert_eq!(parquet_fields[0].get_basic_info().id(), 1);
    assert_eq!(parquet_fields[1].get_basic_info().id(), 2);
    assert_eq!(
        manifest_entry.file_path(),
        format!("s3://mock-bucket/{parquet_object_key}")
    );
}

#[test]
fn playground_publish_initial_iceberg_table_batches_to_s3_dfs() {
    let batch = IcebergTableBatch {
        database_name: "Analytics".to_owned(),
        table_name: "Orders".to_owned(),
        fields: vec![
            IcebergField {
                field_id: 101,
                name: "id".to_owned(),
                nullable: false,
                data_type: IcebergPrimitiveType::Long,
            },
            IcebergField {
                field_id: 205,
                name: "name".to_owned(),
                nullable: true,
                data_type: IcebergPrimitiveType::String,
            },
        ],
        rows: vec![
            vec![
                Some(IcebergValue::Long(7)),
                Some(IcebergValue::String("alice".to_owned())),
            ],
            vec![Some(IcebergValue::Long(8)), None],
            vec![
                Some(IcebergValue::Long(9)),
                Some(IcebergValue::String("carol".to_owned())),
            ],
        ],
    };
    let batches = split_iceberg_batch_rows(&batch, 2);
    let dfs = MockObjectDfs::new();

    let facts = block_on(IcebergTableBatch::publish_initial_table_batches_to_s3_dfs(
        &batches,
        &dfs,
        "warehouse/analytics/orders",
    ))
    .unwrap();
    let metadata_bytes = block_on(dfs.get_object(
        facts.object_key.clone(),
        facts.object_key.clone(),
        GetObjectOptions::default(),
    ))
    .unwrap();
    let metadata = serde_json::from_slice::<IcebergSpecTableMetadata>(&metadata_bytes).unwrap();
    let snapshot = metadata.current_snapshot().unwrap();
    let manifest_list_object_key =
        iceberg_s3_object_key(&dfs.get_storage_name(), snapshot.manifest_list()).unwrap();
    let manifest_list_bytes = block_on(dfs.get_object(
        manifest_list_object_key.clone(),
        manifest_list_object_key.clone(),
        GetObjectOptions::default(),
    ))
    .unwrap();
    let default_spec_id = metadata.default_partition_spec_id();
    let partition_type = metadata
        .default_partition_spec()
        .partition_type(metadata.current_schema())
        .unwrap();
    let manifest_list = IcebergSpecManifestList::parse_with_version(
        &manifest_list_bytes,
        metadata.format_version(),
        move |spec_id| {
            if spec_id == default_spec_id {
                Ok(Some(partition_type.clone()))
            } else {
                Ok(None)
            }
        },
    )
    .unwrap();
    let manifest_location = manifest_list
        .entries()
        .first()
        .unwrap()
        .manifest_path
        .clone();
    let manifest_object_key =
        iceberg_s3_object_key(&dfs.get_storage_name(), &manifest_location).unwrap();
    let manifest_bytes = block_on(dfs.get_object(
        manifest_object_key.clone(),
        manifest_object_key.clone(),
        GetObjectOptions::default(),
    ))
    .unwrap();
    let manifest = IcebergSpecManifest::parse_avro(&manifest_bytes).unwrap();
    let added_files = snapshot
        .summary()
        .additional_properties
        .get("added-data-files")
        .unwrap();
    let added_records = snapshot
        .summary()
        .additional_properties
        .get("added-records")
        .unwrap();

    assert_eq!(added_files, "2");
    assert_eq!(added_records, "3");
    assert_eq!(manifest_list.entries().len(), 1);
    assert_eq!(manifest.entries().len(), 2);
    assert_eq!(manifest.entries()[0].record_count(), 2);
    assert_eq!(manifest.entries()[1].record_count(), 1);
    for manifest_entry in manifest.entries() {
        let parquet_object_key =
            iceberg_s3_object_key(&dfs.get_storage_name(), manifest_entry.file_path()).unwrap();
        assert!(parquet_object_key.starts_with("warehouse/analytics/orders/data/00000-"));
        assert!(parquet_object_key.ends_with(".parquet"));
    }
}

#[test]
fn playground_write_iceberg_parquet_bytes_to_object_key() {
    let batch = IcebergTableBatch {
        database_name: "Analytics".to_owned(),
        table_name: "Orders".to_owned(),
        fields: vec![
            IcebergField {
                field_id: 1,
                name: "id".to_owned(),
                nullable: false,
                data_type: IcebergPrimitiveType::Long,
            },
            IcebergField {
                field_id: 2,
                name: "name".to_owned(),
                nullable: true,
                data_type: IcebergPrimitiveType::String,
            },
        ],
        rows: vec![
            vec![
                Some(IcebergValue::Long(7)),
                Some(IcebergValue::String("alice".to_owned())),
            ],
            vec![Some(IcebergValue::Long(8)), None],
        ],
    };
    let parquet = batch.encode_parquet_bytes().unwrap();
    let dfs = MockObjectDfs::new();
    let object_key = "tmp/packed-to-iceberg/analytics/orders.parquet".to_owned();
    let facts = block_on(parquet.write_to_object_key(&dfs, object_key.clone())).unwrap();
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
    let dfs = MockObjectDfs::new();

    let descriptor = facts.describe_for_s3_dfs(&dfs).unwrap();

    assert_eq!(
        descriptor,
        IcebergDataFileDescriptor {
            location: "s3://mock-bucket/tmp/packed%20to%20iceberg/analytics/orders.parquet"
                .to_owned(),
            file_format: IcebergDataFileFormat::Parquet,
            file_size_bytes: 517,
            record_count: 2,
        }
    );
}

#[test]
fn iceberg_data_file_descriptor_converts_to_official_data_file() {
    let descriptor = IcebergDataFileDescriptor {
        location: "s3://mock-bucket/tmp/packed-to-iceberg/orders.parquet".to_owned(),
        file_format: IcebergDataFileFormat::Parquet,
        file_size_bytes: 517,
        record_count: 2,
    };

    let data_file = descriptor.to_iceberg_data_file().unwrap();

    assert_eq!(data_file.content_type(), IcebergSpecDataContentType::Data);
    assert_eq!(data_file.file_path(), descriptor.location);
    assert_eq!(data_file.file_format(), IcebergSpecDataFileFormat::Parquet);
    assert_eq!(data_file.file_size_in_bytes(), 517);
    assert_eq!(data_file.record_count(), 2);
    assert!(data_file.partition().fields().is_empty());
}

#[test]
fn describe_iceberg_data_file_for_s3_dfs_rejects_missing_storage_name() {
    let facts = IcebergDataFileFacts {
        object_key: "tmp/packed-to-iceberg/orders.parquet".to_owned(),
        file_size_bytes: 517,
        row_count: 2,
    };
    let err = facts
        .describe_for_s3_dfs(&MockObjectDfs::with_storage_name(""))
        .unwrap_err();

    assert_eq!(
        err,
        "cannot build s3 iceberg location without DFS storage name"
    );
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

    let err = resolved
        .build_iceberg_table_batch(ExportTableRows {
            column_names: vec!["name".to_owned(), "id".to_owned()],
            rows: vec![vec![Some("alice".to_owned()), Some("7".to_owned())]],
        })
        .unwrap_err();

    assert_eq!(
        err,
        "row columns [\"name\", \"id\"] do not match resolved table columns [\"id\", \"name\"]"
    );
}

#[test]
fn resolve_export_tables_rejects_missing_table() {
    let err = resolve_export_tables(
        &[test_db(
            7,
            "Analytics",
            vec![test_named_table(
                19,
                "Orders",
                vec![test_column(1, 0, "id", FieldTypeTp::LongLong, 0)],
            )],
        )],
        &[ExportTableTarget::new("analytics", "payments")],
    )
    .unwrap_err();

    assert_eq!(err, "table analytics.payments not found");
}
