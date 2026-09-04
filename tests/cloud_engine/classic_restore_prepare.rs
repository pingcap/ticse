// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{collections::HashSet, env, io::Read, sync::Arc, time::Duration};

use bytes::Bytes;
use encryption::{EncrypterReader, Iv};
use external_storage_export::{BackendConfig, UnpinReader, create_storage};
use futures::io::Cursor;
use http::{StatusCode, header::CONTENT_TYPE};
use hyper::{Body, Client, Request};
use kvengine::{
    EncryptionState, UserMeta,
    dfs::{DFSConfig, Dfs, FileType, Options, new_dfs_from_config},
    table::{
        self,
        file::InMemFile,
        sstable::{BlockCache, SsTable},
    },
};
use kvproto::{
    brpb::{S3, StorageBackend},
    encryptionpb::EncryptionMethod,
};
use rfstore::store::classic_restore::worker_protocol::{
    ApiVersion, BuiltSst, Cipher, CipherType, KeyRange, PrepareTaskRequest, PrepareTaskResult,
    RegionEpoch, RewriteRule, RuntimeAccess, S3Credentials, SourceBackend, SourceCf, SourceSst,
    TaskSpec, decode_prepare_task_result, encode_prepare_task_request,
};
use test_sst_importer::gen_sst_file_with_kvs;
use txn_types::{Key, TimeStamp, Write, WriteType};
use uuid::Uuid;

const PREPARE_PATH: &str = "/classic-restore/v1/prepare";
const CONTENT_TYPE_JSON: &str = "application/json";
const SOURCE_RAW_PREFIX: &[u8] = b"source";
const TARGET_RAW_PREFIX: &[u8] = b"target";
// Keep this in sync with DFS_PREFIX in
// scripts/docker-compose/docker-compose.yml.
const TARGET_DFS_PREFIX: &str = "cse";
const REGION_ID: u64 = 1;
const REGION_VERSION: u64 = 1;

struct ComposeEnvironment {
    cluster_id: u64,
    worker_url: String,
    host_endpoint: String,
    worker_source_endpoint: String,
    bucket: String,
    source_prefix: String,
    region: String,
    access_key: String,
    secret_key: String,
    cipher_key: Vec<u8>,
}

impl ComposeEnvironment {
    fn read() -> Self {
        let cluster_id = required_env("CLASSIC_RESTORE_COMPOSE_CLUSTER_ID")
            .parse()
            .unwrap_or_else(|_| panic!("CLASSIC_RESTORE_COMPOSE_CLUSTER_ID must be a u64"));
        assert!(cluster_id != 0, "compose cluster ID must be nonzero");
        let source_prefix = required_env("CLASSIC_RESTORE_COMPOSE_PREFIX");
        assert!(
            !source_prefix.starts_with('/') && !source_prefix.ends_with('/'),
            "compose source prefix must not have a leading or trailing slash"
        );
        let cipher_key = required_env("CLASSIC_RESTORE_COMPOSE_CIPHER_MARKER").into_bytes();
        assert_eq!(
            cipher_key.len(),
            32,
            "compose cipher marker must be exactly 32 bytes"
        );
        Self {
            cluster_id,
            worker_url: required_env("CLASSIC_RESTORE_COMPOSE_WORKER_URL"),
            host_endpoint: required_env("CLASSIC_RESTORE_COMPOSE_MINIO_ENDPOINT"),
            worker_source_endpoint: required_env("CLASSIC_RESTORE_COMPOSE_SOURCE_ENDPOINT"),
            bucket: required_env("CLASSIC_RESTORE_COMPOSE_BUCKET"),
            source_prefix,
            region: required_env("CLASSIC_RESTORE_COMPOSE_REGION"),
            access_key: required_env("CLASSIC_RESTORE_COMPOSE_ACCESS_KEY"),
            secret_key: required_env("CLASSIC_RESTORE_COMPOSE_SECRET_KEY"),
            cipher_key,
        }
    }

    fn external_source_backend(&self, endpoint: &str, prefix: &str) -> StorageBackend {
        let mut s3 = S3::new();
        s3.set_endpoint(endpoint.to_owned());
        s3.set_region(self.region.clone());
        s3.set_bucket(self.bucket.clone());
        s3.set_prefix(prefix.to_owned());
        s3.set_force_path_style(true);
        s3.set_provider("aws".to_owned());
        s3.set_access_key(self.access_key.clone());
        s3.set_secret_access_key(self.secret_key.clone());
        let mut backend = StorageBackend::new();
        backend.set_s3(s3);
        backend
    }

    fn worker_source_backend(&self, prefix: &str) -> SourceBackend {
        SourceBackend::S3 {
            endpoint: Some(self.worker_source_endpoint.clone()),
            region: Some(self.region.clone()),
            bucket: self.bucket.clone(),
            prefix: Some(prefix.to_owned()),
            force_path_style: Some(true),
        }
    }

    fn target_dfs(&self) -> Arc<dyn Dfs> {
        new_dfs_from_config(DFSConfig {
            backend: "s3".to_owned(),
            prefix: TARGET_DFS_PREFIX.to_owned(),
            s3_endpoint: self.host_endpoint.clone(),
            s3_key_id: self.access_key.clone(),
            s3_secret_key: self.secret_key.clone(),
            s3_bucket: self.bucket.clone(),
            s3_region: self.region.clone(),
            allow_fallback_local: false,
            ..DFSConfig::default()
        })
    }
}

fn required_env(name: &str) -> String {
    let value = env::var(name).unwrap_or_else(|_| panic!("missing required environment {}", name));
    assert!(!value.is_empty(), "required environment {} is empty", name);
    value
}

#[derive(Debug, PartialEq, Eq)]
struct ExpectedRow {
    key: Vec<u8>,
    value: Vec<u8>,
    version: u64,
    start_ts: u64,
    commit_ts: u64,
}

#[test]
#[ignore]
fn test_classic_restore_prepare_compose_smoke() {
    let runtime = tokio::runtime::Runtime::new()
        .unwrap_or_else(|_| panic!("failed to create compose smoke runtime"));
    runtime.block_on(run_compose_smoke());
}

async fn run_compose_smoke() {
    let compose = ComposeEnvironment::read();
    let source_prefix = format!(
        "{}/compose-smoke-{}",
        compose.source_prefix,
        Uuid::new_v4().to_simple()
    );

    // Build real Classic Write and Default SSTs, encrypt each object with its
    // own IV, and upload only ciphertext through the host-visible S3 endpoint.
    let fixture_dir = tempfile::Builder::new()
        .prefix("classic-restore-compose-smoke")
        .tempdir()
        .unwrap_or_else(|_| panic!("failed to create compose smoke fixture directory"));
    let short_value = b"short-value".to_vec();
    let long_value = vec![b'L'; 128];
    let write_keys = [
        mvcc_key(&source_raw_key(b"a"), 5),
        mvcc_key(&source_raw_key(b"b"), 6),
    ];
    let write_values = [write_value(1, Some(&short_value)), write_value(2, None)];
    let write_kvs = [
        (write_keys[0].as_slice(), write_values[0].as_slice()),
        (write_keys[1].as_slice(), write_values[1].as_slice()),
    ];
    let (_, write_plaintext) =
        gen_sst_file_with_kvs(fixture_dir.path().join("write.sst"), &write_kvs);

    let default_key = mvcc_key(&source_raw_key(b"b"), 2);
    let default_kvs = [(default_key.as_slice(), long_value.as_slice())];
    let (_, default_plaintext) =
        gen_sst_file_with_kvs(fixture_dir.path().join("default.sst"), &default_kvs);

    let write_iv = Iv::Ctr([1; 16]);
    let default_iv = Iv::Ctr([2; 16]);
    let write_bytes = encrypt_source_sst(write_plaintext, &compose.cipher_key, write_iv);
    let default_bytes = encrypt_source_sst(default_plaintext, &compose.cipher_key, default_iv);

    let source_backend = compose.external_source_backend(&compose.host_endpoint, &source_prefix);
    let source_storage = create_storage(&source_backend, BackendConfig::default())
        .unwrap_or_else(|_| panic!("failed to create compose smoke source storage"));
    upload_source(source_storage.as_ref(), "write.sst", write_bytes.clone()).await;
    upload_source(
        source_storage.as_ref(),
        "default.sst",
        default_bytes.clone(),
    )
    .await;

    let request = build_prepare_request(
        &compose,
        &source_prefix,
        write_bytes.len() as u64,
        default_bytes.len() as u64,
        write_iv.as_slice().to_vec(),
        default_iv.as_slice().to_vec(),
    );
    // Freeze one request body and deliberately send it twice. The new contract
    // is at-least-once: each physical execution gets fresh target file IDs.
    let request_bytes = Bytes::from(
        encode_prepare_task_request(&request)
            .unwrap_or_else(|_| panic!("failed to encode compose smoke request")),
    );

    let prepare_url = format!(
        "{}{}",
        compose.worker_url.trim_end_matches('/'),
        PREPARE_PATH
    );
    let client = Client::new();
    let first = post_prepare(&client, &prepare_url, request_bytes.clone()).await;

    let target_dfs = compose.target_dfs();
    let actual_rows = read_and_validate_outputs(target_dfs.as_ref(), &first).await;
    let expected_rows = vec![
        ExpectedRow {
            key: target_raw_key(b"a"),
            value: short_value,
            version: 5,
            start_ts: 1,
            commit_ts: 5,
        },
        ExpectedRow {
            key: target_raw_key(b"b"),
            value: long_value,
            version: 6,
            start_ts: 2,
            commit_ts: 6,
        },
    ];
    assert_eq!(actual_rows, expected_rows);
    assert_eq!(first.max_ts, 6);

    let second = post_prepare(&client, &prepare_url, request_bytes).await;
    let second_rows = read_and_validate_outputs(target_dfs.as_ref(), &second).await;
    assert_eq!(second_rows, expected_rows);
    assert_eq!(second.max_ts, first.max_ts);

    let first_ids = first
        .outputs
        .iter()
        .map(|output| output.file_id)
        .collect::<HashSet<_>>();
    let second_ids = second
        .outputs
        .iter()
        .map(|output| output.file_id)
        .collect::<HashSet<_>>();
    assert!(
        first_ids.is_disjoint(&second_ids),
        "repeated physical Prepare executions must allocate fresh file IDs"
    );
}

fn build_prepare_request(
    compose: &ComposeEnvironment,
    source_prefix: &str,
    write_length: u64,
    default_length: u64,
    write_iv: Vec<u8>,
    default_iv: Vec<u8>,
) -> PrepareTaskRequest {
    PrepareTaskRequest {
        task_spec: TaskSpec {
            target_cluster_id: compose.cluster_id,
            region_id: REGION_ID,
            region_epoch: RegionEpoch {
                conf_ver: 1,
                version: REGION_VERSION,
            },
            api_version: ApiVersion::V1,
            source_backend: compose.worker_source_backend(source_prefix),
            source_ssts: vec![
                source_sst("write.sst", SourceCf::Write, write_length, write_iv),
                source_sst("default.sst", SourceCf::Default, default_length, default_iv),
            ],
        },
        runtime_access: RuntimeAccess {
            source_credentials: Some(S3Credentials {
                access_key: compose.access_key.clone(),
                secret_access_key: compose.secret_key.clone(),
                session_token: None,
            }),
            cipher: Some(Cipher {
                cipher_type: CipherType::Aes256Ctr,
                key: compose.cipher_key.clone(),
            }),
        },
    }
}

fn source_sst(name: &str, cf: SourceCf, length: u64, cipher_iv: Vec<u8>) -> SourceSst {
    SourceSst {
        name: name.to_owned(),
        length,
        cf,
        range: KeyRange {
            start: Some(target_raw_key(b"a")),
            end: Some(target_raw_key(b"z")),
        },
        cipher_iv: Some(cipher_iv),
        rewrite_rule: RewriteRule {
            old_key_prefix: SOURCE_RAW_PREFIX.to_vec(),
            new_key_prefix: TARGET_RAW_PREFIX.to_vec(),
            new_timestamp: 0,
        },
    }
}

fn encrypt_source_sst(plaintext: Vec<u8>, cipher_key: &[u8], iv: Iv) -> Vec<u8> {
    let mut reader = EncrypterReader::new(
        plaintext.as_slice(),
        EncryptionMethod::Aes256Ctr,
        cipher_key,
        iv,
    )
    .unwrap_or_else(|_| panic!("failed to encrypt compose smoke source SST"));
    let mut ciphertext = Vec::with_capacity(plaintext.len());
    reader
        .read_to_end(&mut ciphertext)
        .unwrap_or_else(|_| panic!("failed to read encrypted compose smoke source SST"));
    ciphertext
}

async fn upload_source(
    storage: &dyn external_storage_export::ExternalStorage,
    name: &str,
    bytes: Vec<u8>,
) {
    let length = bytes.len() as u64;
    storage
        .write(name, UnpinReader(Box::new(Cursor::new(bytes))), length)
        .await
        .unwrap_or_else(|_| panic!("failed to upload compose smoke source SST"));
}

async fn post_prepare(
    client: &Client<hyper::client::HttpConnector>,
    url: &str,
    request_bytes: Bytes,
) -> PrepareTaskResult {
    let request = Request::post(url)
        .header(CONTENT_TYPE, CONTENT_TYPE_JSON)
        .body(Body::from(request_bytes))
        .unwrap_or_else(|_| panic!("failed to construct compose smoke HTTP request"));
    let response = tokio::time::timeout(Duration::from_secs(120), client.request(request))
        .await
        .unwrap_or_else(|_| panic!("compose smoke HTTP request timed out"))
        .unwrap_or_else(|_| panic!("compose smoke HTTP request failed"));
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some(CONTENT_TYPE_JSON)
    );
    let body = hyper::body::to_bytes(response.into_body())
        .await
        .unwrap_or_else(|_| panic!("failed to read compose smoke HTTP response"));
    decode_prepare_task_result(&body)
        .unwrap_or_else(|_| panic!("worker returned an invalid Prepare response"))
}

async fn read_and_validate_outputs(dfs: &dyn Dfs, result: &PrepareTaskResult) -> Vec<ExpectedRow> {
    assert!(!result.outputs.is_empty());
    let mut rows = Vec::new();
    let mut max_ts = 0;
    for output in &result.outputs {
        let bytes = dfs
            .read_file(
                output.file_id,
                Options::default()
                    .with_type(FileType::Sst)
                    .with_shard(REGION_ID, REGION_VERSION),
            )
            .await
            .unwrap_or_else(|_| panic!("failed to read referenced CSE SST from target DFS"));
        let table = open_cse_sst(output, bytes);
        max_ts = max_ts.max(table.max_ts);
        rows.extend(read_cse_rows(&table));
    }
    assert_eq!(result.max_ts, max_ts);
    rows.sort_by(|left, right| left.key.cmp(&right.key));
    rows
}

fn open_cse_sst(output: &BuiltSst, bytes: Bytes) -> SsTable {
    let table = SsTable::new(
        Arc::new(InMemFile::new(output.file_id, bytes)),
        BlockCache::None,
        EncryptionState::Disabled,
    )
    .unwrap_or_else(|_| panic!("worker produced an unreadable CSE SST"));
    assert_eq!(table.smallest().to_vec(), output.smallest);
    assert_eq!(table.biggest().to_vec(), output.biggest);
    assert_eq!(table.meta_offset(), output.meta_offset);
    table
}

fn read_cse_rows(table: &SsTable) -> Vec<ExpectedRow> {
    let mut iter = table.new_iterator(false, false);
    table::Iterator::rewind(&mut *iter);
    let mut rows = Vec::new();
    while table::Iterator::valid(&*iter) {
        let value = table::Iterator::value(&*iter);
        let user_meta = UserMeta::from_slice(value.user_meta());
        rows.push(ExpectedRow {
            key: table::Iterator::key(&*iter).to_vec(),
            value: value.get_value().to_vec(),
            version: value.version,
            start_ts: user_meta.start_ts,
            commit_ts: user_meta.commit_ts,
        });
        table::Iterator::next(&mut *iter);
    }
    rows
}

fn source_raw_key(suffix: &[u8]) -> Vec<u8> {
    [SOURCE_RAW_PREFIX, b"/", suffix].concat()
}

fn target_raw_key(suffix: &[u8]) -> Vec<u8> {
    [TARGET_RAW_PREFIX, b"/", suffix].concat()
}

fn mvcc_key(raw_key: &[u8], timestamp: u64) -> Vec<u8> {
    Key::from_raw(raw_key)
        .append_ts(TimeStamp::new(timestamp))
        .into_encoded()
}

fn write_value(start_ts: u64, short_value: Option<&[u8]>) -> Vec<u8> {
    Write::new(
        WriteType::Put,
        TimeStamp::new(start_ts),
        short_value.map(ToOwned::to_owned),
    )
    .as_ref()
    .to_bytes()
}
