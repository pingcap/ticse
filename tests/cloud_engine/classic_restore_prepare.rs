// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{convert::TryInto, env, io::Read, sync::Arc, time::Duration};

use bytes::Bytes;
use cloud_worker::classic_restore::{
    PrepareExecutionIdentity, SourceBackendCapability, decode_prepare_task_request,
    decode_prepared_result, encode_prepared_result, prepared_result_relative_path,
};
use encryption::{EncrypterReader, Iv};
use engine_traits::{CF_DEFAULT, CF_WRITE, GetObjectOptions};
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
    brpb::{CipherInfo, S3, StorageBackend},
    classic_restorepb::{
        ClassicRestoreTaskSpecV1, PrepareTaskRequestV1, PrepareTaskResponseV1, RuntimeAccessV1,
        SourceSstV1,
    },
    encryptionpb::EncryptionMethod,
    import_sstpb::{Range, RewriteRule},
    kvrpcpb::ApiVersion,
    metapb::RegionEpoch,
};
use protobuf::Message;
use test_sst_importer::gen_sst_file_with_kvs;
use txn_types::{Key, TimeStamp, Write, WriteType};
use uuid::Uuid;

const PREPARE_PATH: &str = "/classic-restore/v1/prepare";
const CONTENT_TYPE_PROTOBUF: &str = "application/protobuf";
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

    fn source_backend(
        &self,
        endpoint: &str,
        source_prefix: &str,
        with_credentials: bool,
    ) -> StorageBackend {
        let mut s3 = S3::new();
        s3.set_endpoint(endpoint.to_owned());
        s3.set_region(self.region.clone());
        s3.set_bucket(self.bucket.clone());
        s3.set_prefix(source_prefix.to_owned());
        s3.set_force_path_style(true);
        s3.set_provider("aws".to_owned());
        if with_credentials {
            s3.set_access_key(self.access_key.clone());
            s3.set_secret_access_key(self.secret_key.clone());
        }
        let mut backend = StorageBackend::new();
        backend.set_s3(s3);
        backend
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
    let invocation_id = Uuid::new_v4();
    let restore_id = format!("compose-smoke-restore-{}", invocation_id.to_simple()).into_bytes();
    let task_id = b"compose-smoke-region-1".to_vec();
    let prepare_execution_id = execution_id(invocation_id);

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

    let host_source_backend =
        compose.source_backend(&compose.host_endpoint, &compose.source_prefix, true);
    let source_storage = create_storage(&host_source_backend, BackendConfig::default())
        .unwrap_or_else(|_| panic!("failed to create compose smoke source storage"));
    upload_source(source_storage.as_ref(), "write.sst", write_bytes.clone()).await;
    upload_source(
        source_storage.as_ref(),
        "default.sst",
        default_bytes.clone(),
    )
    .await;

    let task_spec = build_task_spec(
        &compose,
        restore_id,
        task_id,
        write_bytes.len() as u64,
        default_bytes.len() as u64,
        write_iv.as_slice().to_vec(),
        default_iv.as_slice().to_vec(),
    );
    // Keep credentials and the cipher key in RuntimeAccess. Freeze TaskSpec and
    // request bytes once so the second call is an exact (TaskKey, E) replay.
    let task_spec_bytes = task_spec
        .write_to_bytes()
        .unwrap_or_else(|_| panic!("failed to serialize compose smoke TaskSpec"));
    let mut runtime_access = RuntimeAccessV1::new();
    runtime_access.set_storage_backend(compose.source_backend(
        &compose.worker_source_endpoint,
        &compose.source_prefix,
        true,
    ));
    let mut cipher = CipherInfo::new();
    cipher.set_cipher_type(EncryptionMethod::Aes256Ctr);
    cipher.set_cipher_key(compose.cipher_key.clone());
    runtime_access.set_cipher_info(cipher);
    let mut request = PrepareTaskRequestV1::new();
    request.set_prepare_execution_id(prepare_execution_id);
    request.set_task_spec(task_spec_bytes);
    request.set_runtime_access(runtime_access);
    let request_bytes = Bytes::from(
        request
            .write_to_bytes()
            .unwrap_or_else(|_| panic!("failed to serialize compose smoke request")),
    );
    let validated =
        decode_prepare_task_request(&request_bytes, SourceBackendCapability::production())
            .unwrap_or_else(|_| panic!("compose smoke request failed local contract validation"));
    let identity = validated.identity().clone();
    drop(validated);

    let prepare_url = format!(
        "{}{}",
        compose.worker_url.trim_end_matches('/'),
        PREPARE_PATH
    );
    let client = Client::new();
    // Run Prepare through the real HTTP endpoint, then validate the published
    // manifest and its CSE SSTs through the host-visible target DFS.
    let (first_body, first_response) =
        post_prepare(&client, &prepare_url, request_bytes.clone()).await;
    assert_eq!(
        first_response.get_prepare_execution_id(),
        prepare_execution_id
    );
    assert_eq!(first_response.get_prepared_result_hash().len(), 32);

    let target_dfs = compose.target_dfs();
    let first_manifest_bytes = read_prepared_result(target_dfs.as_ref(), &identity).await;
    let first_manifest = decode_prepared_result(&first_manifest_bytes, &identity)
        .unwrap_or_else(|_| panic!("worker produced an invalid PreparedResult"));
    let canonical = encode_prepared_result(&first_manifest)
        .unwrap_or_else(|_| panic!("worker PreparedResult could not be canonicalized"));
    assert_eq!(canonical.as_bytes(), first_manifest_bytes.as_ref());
    assert_eq!(
        canonical.hash().as_slice(),
        first_response.get_prepared_result_hash()
    );
    assert!(!first_manifest.outputs().is_empty());

    let actual_rows = read_and_validate_outputs(target_dfs.as_ref(), &first_manifest).await;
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

    // Replay the exact request and require byte-identical response and manifest.
    let (second_body, second_response) = post_prepare(&client, &prepare_url, request_bytes).await;
    assert_eq!(second_body, first_body);
    assert_eq!(
        second_response.get_prepare_execution_id(),
        prepare_execution_id
    );
    assert_eq!(
        second_response.get_prepared_result_hash(),
        first_response.get_prepared_result_hash()
    );
    let second_manifest_bytes = read_prepared_result(target_dfs.as_ref(), &identity).await;
    assert_eq!(second_manifest_bytes, first_manifest_bytes);
}

fn build_task_spec(
    compose: &ComposeEnvironment,
    restore_id: Vec<u8>,
    task_id: Vec<u8>,
    write_length: u64,
    default_length: u64,
    write_iv: Vec<u8>,
    default_iv: Vec<u8>,
) -> ClassicRestoreTaskSpecV1 {
    let mut epoch = RegionEpoch::new();
    epoch.set_conf_ver(1);
    epoch.set_version(REGION_VERSION);

    let binding = compose.source_backend(
        &compose.worker_source_endpoint,
        &compose.source_prefix,
        false,
    );
    assert!(binding.get_s3().get_access_key().is_empty());
    assert!(binding.get_s3().get_secret_access_key().is_empty());

    let mut task_spec = ClassicRestoreTaskSpecV1::new();
    task_spec.set_restore_id(restore_id);
    task_spec.set_task_id(task_id);
    task_spec.set_target_cluster_id(compose.cluster_id);
    task_spec.set_region_id(REGION_ID);
    task_spec.set_region_epoch(epoch);
    task_spec.set_api_version(ApiVersion::V1);
    task_spec.set_source_backend_binding(binding);
    task_spec
        .mut_source_ssts()
        .push(source_sst("write.sst", CF_WRITE, write_length, write_iv));
    task_spec.mut_source_ssts().push(source_sst(
        "default.sst",
        CF_DEFAULT,
        default_length,
        default_iv,
    ));
    task_spec
}

fn source_sst(name: &str, cf_name: &str, length: u64, cipher_iv: Vec<u8>) -> SourceSstV1 {
    let mut range = Range::new();
    range.set_start(target_raw_key(b"a"));
    range.set_end(target_raw_key(b"z"));
    let mut rewrite = RewriteRule::new();
    rewrite.set_old_key_prefix(SOURCE_RAW_PREFIX.to_vec());
    rewrite.set_new_key_prefix(TARGET_RAW_PREFIX.to_vec());

    let mut source = SourceSstV1::new();
    source.set_name(name.to_owned());
    source.set_length(length);
    source.set_cf_name(cf_name.to_owned());
    source.set_cipher_iv(cipher_iv);
    source.set_range(range);
    source.set_rewrite_rule(rewrite);
    source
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
) -> (Bytes, PrepareTaskResponseV1) {
    let request = Request::post(url)
        .header(CONTENT_TYPE, CONTENT_TYPE_PROTOBUF)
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
            .and_then(|v| v.to_str().ok()),
        Some(CONTENT_TYPE_PROTOBUF)
    );
    let body = hyper::body::to_bytes(response.into_body())
        .await
        .unwrap_or_else(|_| panic!("failed to read compose smoke HTTP response"));
    let decoded: PrepareTaskResponseV1 = protobuf::parse_from_bytes(&body)
        .unwrap_or_else(|_| panic!("worker returned an invalid Prepare response"));
    (body, decoded)
}

async fn read_prepared_result(dfs: &dyn Dfs, identity: &PrepareExecutionIdentity) -> Bytes {
    let relative_path = prepared_result_relative_path(identity)
        .unwrap_or_else(|_| panic!("failed to derive PreparedResult path"));
    let key = format!("{}/{}", dfs.get_prefix(), relative_path.as_str());
    dfs.get_object(
        key,
        "classic-restore-compose-prepared-result".to_owned(),
        GetObjectOptions::default(),
    )
    .await
    .unwrap_or_else(|_| panic!("failed to read worker PreparedResult from target DFS"))
}

async fn read_and_validate_outputs(
    dfs: &dyn Dfs,
    manifest: &cloud_worker::classic_restore::PreparedResultV1,
) -> Vec<ExpectedRow> {
    let mut rows = Vec::new();
    for output in manifest.outputs() {
        let bytes = dfs
            .read_file(
                output.file_id(),
                Options::default()
                    .with_type(FileType::Sst)
                    .with_shard(REGION_ID, REGION_VERSION),
            )
            .await
            .unwrap_or_else(|_| panic!("failed to read referenced CSE SST from target DFS"));
        assert_eq!(bytes.len() as u64, output.size());
        let physical_sha256 = file_system::sha256(&bytes)
            .unwrap_or_else(|_| panic!("failed to hash referenced CSE SST"));
        assert_eq!(physical_sha256.as_slice(), output.physical_sha256());
        rows.extend(read_cse_rows(output.file_id(), bytes));
    }
    rows.sort_by(|left, right| left.key.cmp(&right.key));
    rows
}

fn read_cse_rows(file_id: u64, bytes: Bytes) -> Vec<ExpectedRow> {
    let table = SsTable::new(
        Arc::new(InMemFile::new(file_id, bytes)),
        BlockCache::None,
        EncryptionState::Disabled,
    )
    .unwrap_or_else(|_| panic!("worker produced an unreadable CSE SST"));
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

fn execution_id(invocation_id: Uuid) -> u64 {
    let bytes: [u8; 8] = invocation_id.as_bytes()[..8]
        .try_into()
        .expect("UUID always has eight leading bytes");
    u64::from_be_bytes(bytes) | 1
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
