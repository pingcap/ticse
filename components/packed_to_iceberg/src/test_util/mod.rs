// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

#[cfg(test)]
use std::{
    collections::{BTreeMap, HashMap},
    future::Future,
    sync::{Arc, Mutex},
};

use api_version::ApiV2;
#[cfg(test)]
use arrow_array::RecordBatch;
#[cfg(test)]
use async_trait::async_trait;
use bytes::Bytes;
#[cfg(test)]
use cloud_encryption::MasterKey;
use engine_traits::GetObjectOptions;
use iceberg::spec::{
    ManifestList as IcebergSpecManifestList, TableMetadata as IcebergSpecTableMetadata,
};
use kvengine::dfs::Dfs;
#[cfg(test)]
use kvengine::{
    IdVer, ShardMeta, UserMeta, WRITE_CF, WriteBatch,
    dfs::{self, MultipartUploadPart, Options},
    test_engine::{ApplyTask, KEYSPACE_ID, Splitter, new_test_engine_api_v2},
};
#[cfg(test)]
use kvenginepb::ChangeSet;
use schema::schema::{CiStr, ColumnInfo, DbInfo, FieldType, TableInfo};
use tidb_query_datatype::{
    FieldTypeFlag, FieldTypeTp,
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

use crate::iceberg_sink::ObjectLocation;
#[cfg(test)]
use crate::{
    PackedExportContext, PackedExportContextConfig, ResolvedExportTable,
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

/// Schema, encoded rows, and expected values for one packed-export table.
#[derive(Clone, Debug)]
pub struct PackedExportTestData {
    /// Keyspace ID used to encode schema and table row keys.
    pub keyspace_id: u32,
    /// Database metadata written to TiDB schema keys.
    pub db: DbInfo,
    /// Target table metadata.
    pub table: TableInfo,
    /// Encoded table row KV pairs.
    pub rows: Vec<(Vec<u8>, Vec<u8>)>,
    /// Original row values in table column order, including the handle.
    pub row_values: Vec<Vec<Datum>>,
}

impl PackedExportTestData {
    pub(crate) fn new(
        keyspace_id: u32,
        db_id: i64,
        db_name: &str,
        table: TableInfo,
        row_values: Vec<Vec<Datum>>,
    ) -> Self {
        assert!(table.pk_is_handle);
        let columns = table.cols.as_ref().unwrap();
        assert_ne!(
            columns[0].field_type.flag as u32 & FieldTypeFlag::PRIMARY_KEY.bits(),
            0
        );
        let column_ids = columns.iter().skip(1).map(|column| column.id).collect::<Vec<_>>();
        let rows = row_values
            .iter()
            .map(|values| {
                assert_eq!(values.len(), columns.len());
                let mut key = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
                append_row_key(&mut key, table.id, values[0].as_int().unwrap().unwrap()).unwrap();
                let value = encode_row(
                    &mut EvalContext::default(),
                    values[1..].to_vec(),
                    &column_ids,
                )
                .unwrap();
                (key, value)
            })
            .collect();
        Self {
            keyspace_id,
            db: test_db(db_id, db_name, vec![table.clone()]),
            table,
            rows,
            row_values,
        }
    }

    /// Returns the schema KV pairs followed by the encoded table rows.
    pub fn kv_pairs(&self) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut pairs = schema_pairs(self.keyspace_id, std::slice::from_ref(&self.db));
        pairs.extend(self.rows.clone());
        pairs
    }

    /// Returns a TiDB-compatible filter rule selecting the target table.
    pub fn table_filter_rule(&self) -> String {
        format!("{}.{}", self.db.name.o, self.table.name.o)
    }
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
    uploads: Mutex<HashMap<String, MockMultipartUpload>>,
    next_upload_id: Mutex<u64>,
}

#[cfg(test)]
struct MockMultipartUpload {
    key: String,
    parts: BTreeMap<u64, Bytes>,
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
            uploads: Mutex::new(HashMap::new()),
            next_upload_id: Mutex::new(0),
        }
    }

    pub(crate) fn insert_object(&self, key: &str, data: Bytes) {
        self.objects.lock().unwrap().insert(key.to_owned(), data);
    }

    pub(crate) fn object_keys(&self) -> Vec<String> {
        self.objects.lock().unwrap().keys().cloned().collect()
    }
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

    async fn delete_object(&self, key: String, _file_name: String) -> dfs::Result<()> {
        self.objects.lock().unwrap().remove(&key);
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

    async fn begin_upload(&self, key: &str) -> std::result::Result<String, String> {
        let upload_id = {
            let mut next_upload_id = self.next_upload_id.lock().unwrap();
            *next_upload_id += 1;
            format!("mock-upload-{next_upload_id}")
        };
        self.uploads.lock().unwrap().insert(
            upload_id.clone(),
            MockMultipartUpload {
                key: key.to_owned(),
                parts: BTreeMap::new(),
            },
        );
        Ok(upload_id)
    }

    async fn upload_part(
        &self,
        key: &str,
        upload_id: &str,
        part_number: u64,
        data: Bytes,
    ) -> std::result::Result<MultipartUploadPart, String> {
        let mut uploads = self.uploads.lock().unwrap();
        let upload = uploads
            .get_mut(upload_id)
            .ok_or_else(|| format!("unknown multipart upload {upload_id}"))?;
        if upload.key != key {
            return Err(format!(
                "multipart upload {upload_id} targets {}, not {key}",
                upload.key
            ));
        }
        upload.parts.insert(part_number, data);
        Ok(MultipartUploadPart {
            part_number,
            e_tag: format!("mock-etag-{part_number}"),
            checksum_crc32: None,
        })
    }

    async fn complete_multipart_upload(
        &self,
        key: &str,
        upload_id: &str,
        parts: Vec<MultipartUploadPart>,
    ) -> std::result::Result<(), String> {
        let upload = self
            .uploads
            .lock()
            .unwrap()
            .remove(upload_id)
            .ok_or_else(|| format!("unknown multipart upload {upload_id}"))?;
        if upload.key != key {
            return Err(format!(
                "multipart upload {upload_id} targets {}, not {key}",
                upload.key
            ));
        }

        let total_size = parts.iter().try_fold(0usize, |total, part| {
            let data = upload.parts.get(&part.part_number).ok_or_else(|| {
                format!(
                    "multipart upload {upload_id} is missing part {}",
                    part.part_number
                )
            })?;
            total
                .checked_add(data.len())
                .ok_or_else(|| format!("multipart upload {upload_id} is too large"))
        })?;
        let mut object = Vec::with_capacity(total_size);
        for part in parts {
            object.extend_from_slice(upload.parts.get(&part.part_number).unwrap());
        }
        self.objects
            .lock()
            .unwrap()
            .insert(key.to_owned(), Bytes::from(object));
        Ok(())
    }

    async fn abort_multipart_upload(
        &self,
        key: &str,
        upload_id: &str,
    ) -> std::result::Result<(), String> {
        let Some(upload) = self.uploads.lock().unwrap().remove(upload_id) else {
            return Ok(());
        };
        if upload.key != key {
            return Err(format!(
                "multipart upload {upload_id} targets {}, not {key}",
                upload.key
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
pub(crate) struct SnapshotFixture {
    pub(crate) ctx: PackedExportContext,
    pub(crate) object_dfs: Arc<MockObjectDfs>,
}

#[cfg(test)]
impl SnapshotFixture {
    pub(crate) fn new(
        data: &PackedExportTestData,
        split_key: Option<Vec<u8>>,
        concurrency: Option<usize>,
    ) -> Self {
        let read_ts = TimeStamp::new(1);
        let (engine, applier_tx) = new_test_engine_api_v2();
        let mut wb = WriteBatch::default();
        wb.reset(1);
        let user_meta = UserMeta::new(read_ts.into_inner(), 1).to_array();
        for (key, value) in schema_pairs(data.keyspace_id, std::slice::from_ref(&data.db)) {
            wb.put(WRITE_CF, &key, &value, 0, &user_meta, 1);
        }
        for (key, value) in &data.rows {
            wb.put(WRITE_CF, key, value, 0, &user_meta, 1);
        }
        write_data(wb, &applier_tx);

        let shard_ids = if let Some(split_key) = split_key {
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
                data.keyspace_id,
                object_dfs.clone(),
                config,
                entries,
            )
            .unwrap(),
            object_dfs,
        }
    }

    pub(crate) fn resolve_table(
        &mut self,
        database_name: &str,
        table_name: &str,
    ) -> ResolvedExportTable {
        block_on(self.ctx.load_resolved_export_tables(|db, table| {
            db.name.o.eq_ignore_ascii_case(database_name)
                && table.name.o.eq_ignore_ascii_case(table_name)
        }))
        .unwrap()
        .remove(0)
    }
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
