// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{
    collections::{HashMap, HashSet},
    convert::TryFrom,
    fs,
    net::{SocketAddr, TcpListener},
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use hyper::{
    Body, Client, Method, Request, Response, Server, StatusCode,
    header::CONTENT_TYPE,
    service::{make_service_fn, service_fn},
};
use kvengine::{
    dfs::{self, DFSConfig, Dfs, Options},
    table::ChecksumType,
};
use pd_client::{PdClient, PdFuture};
use rfstore::store::classic_restore::worker_protocol::{
    ApiVersion, Cipher, CipherType, ErrorResponse, KeyRange, PrepareTaskRequest, PrepareTaskResult,
    RegionEpoch, RewriteRule, RuntimeAccess, SourceBackend, SourceCf, SourceSst, TaskSpec,
    decode_error_response, decode_prepare_task_result, encode_prepare_task_request,
};
use security::GetSecurityManager;
use tikv_util::{AsyncSafeRuntime, config::ReadableSize};
use tokio::{
    sync::{Notify, oneshot},
    task::JoinHandle,
};
use txn_types::TimeStamp;

use super::{CLASSIC_RESTORE_PREPARE_PATH, handle_classic_restore_prepare};
use crate::classic_restore::{
    ClassicRestoreConfig, ClassicRestoreRuntime, ClassicRestoreShutdownOutcome,
    LegacySstDownloadPlan,
    fixture::{ExternalLegacySstFixture, read_regular_cse_rows},
};

const TARGET_CLUSTER_ID: u64 = 42;
const TARGET_PREFIX: &str = "classic-restore-target";
const TARGET_BUCKET: &str = "classic-restore-test-bucket";
const TEST_EVENT_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Default)]
struct FirstCreateGate {
    claimed: AtomicBool,
    entered: AtomicBool,
    released: AtomicBool,
    entered_notify: Notify,
    release_notify: Notify,
}

impl FirstCreateGate {
    async fn wait_before_first_create(&self) {
        if self.claimed.swap(true, Ordering::SeqCst) {
            return;
        }

        self.entered.store(true, Ordering::SeqCst);
        self.entered_notify.notify_one();
        while !self.released.load(Ordering::SeqCst) {
            self.release_notify.notified().await;
        }
    }

    async fn wait_until_entered(&self) {
        tokio::time::timeout(TEST_EVENT_TIMEOUT, async {
            while !self.entered.load(Ordering::SeqCst) {
                self.entered_notify.notified().await;
            }
        })
        .await
        .expect("the Prepare execution did not reach its first DFS create");
    }

    fn release(&self) {
        self.released.store(true, Ordering::SeqCst);
        self.release_notify.notify_one();
    }
}

struct FirstCreateGateReleaseGuard(Arc<FirstCreateGate>);

impl FirstCreateGateReleaseGuard {
    fn new(gate: Arc<FirstCreateGate>) -> Self {
        Self(gate)
    }

    fn release(&self) {
        self.0.release();
    }
}

impl Drop for FirstCreateGateReleaseGuard {
    fn drop(&mut self) {
        self.release();
    }
}

struct FirstCreateGateRelease(Arc<FirstCreateGate>);

impl Drop for FirstCreateGateRelease {
    fn drop(&mut self) {
        // Keep an assertion or timeout from turning a normal test failure into
        // a worker-runtime hang while the production future owns the gate.
        self.0.release();
    }
}

struct MapDfs {
    prefix: String,
    storage_name: String,
    files: Mutex<HashMap<u64, Bytes>>,
    file_writes: AtomicUsize,
    file_write_notify: Notify,
    first_create_gate: Option<Arc<FirstCreateGate>>,
}

impl MapDfs {
    fn new(prefix: &str, storage_name: &str) -> Self {
        Self::new_with_first_create_gate(prefix, storage_name, None)
    }

    fn new_with_first_create_gate(
        prefix: &str,
        storage_name: &str,
        first_create_gate: Option<Arc<FirstCreateGate>>,
    ) -> Self {
        Self {
            prefix: prefix.to_owned(),
            storage_name: storage_name.to_owned(),
            files: Mutex::new(HashMap::new()),
            file_writes: AtomicUsize::new(0),
            file_write_notify: Notify::new(),
            first_create_gate,
        }
    }

    fn file(&self, file_id: u64) -> Option<Bytes> {
        self.files.lock().unwrap().get(&file_id).cloned()
    }

    fn file_ids(&self) -> HashSet<u64> {
        self.files.lock().unwrap().keys().copied().collect()
    }

    fn file_write_count(&self) -> usize {
        self.file_writes.load(Ordering::SeqCst)
    }

    async fn wait_for_files(&self, expected: usize) {
        tokio::time::timeout(TEST_EVENT_TIMEOUT, async {
            loop {
                let notified = self.file_write_notify.notified();
                if self.files.lock().unwrap().len() >= expected {
                    break;
                }
                notified.await;
            }
        })
        .await
        .expect("the Prepare execution did not publish its SSTs");
    }

    fn bounded_slice(data: &Bytes, start: u64, end: Option<u64>) -> Bytes {
        let start = usize::try_from(start).unwrap_or(usize::MAX).min(data.len());
        let requested_end = end
            .and_then(|end| usize::try_from(end).ok())
            .unwrap_or(data.len());
        let end = requested_end.min(data.len()).max(start);
        data.slice(start..end)
    }
}

#[async_trait]
impl Dfs for MapDfs {
    async fn exists(&self, file_id: u64, _opts: Options) -> dfs::Result<bool> {
        Ok(self.files.lock().unwrap().contains_key(&file_id))
    }

    async fn size(&self, file_id: u64, _opts: Options) -> dfs::Result<u64> {
        self.files
            .lock()
            .unwrap()
            .get(&file_id)
            .map(|data| data.len() as u64)
            .ok_or(dfs::Error::NotExists(file_id))
    }

    async fn read_file(&self, file_id: u64, opts: Options) -> dfs::Result<Bytes> {
        let data = self
            .files
            .lock()
            .unwrap()
            .get(&file_id)
            .cloned()
            .ok_or(dfs::Error::NotExists(file_id))?;
        Ok(Self::bounded_slice(&data, opts.start_off, opts.end_off))
    }

    async fn create(&self, file_id: u64, data: Bytes, _opts: Options) -> dfs::Result<()> {
        if let Some(gate) = &self.first_create_gate {
            gate.wait_before_first_create().await;
        }
        self.files.lock().unwrap().insert(file_id, data);
        self.file_writes.fetch_add(1, Ordering::SeqCst);
        self.file_write_notify.notify_one();
        Ok(())
    }

    async fn remove(&self, file_id: u64, _file_len: Option<u64>, _opts: Options) {
        self.files.lock().unwrap().remove(&file_id);
    }

    async fn permanently_remove(&self, file_id: u64, _opts: Options) -> dfs::Result<()> {
        self.files.lock().unwrap().remove(&file_id);
        Ok(())
    }

    fn get_runtime(&self) -> &tokio::runtime::Runtime {
        panic!("classic restore target adapter must not use the DFS-owned runtime")
    }

    fn get_prefix(&self) -> String {
        self.prefix.clone()
    }

    fn get_storage_name(&self) -> String {
        self.storage_name.clone()
    }
}

struct MockPd {
    cluster_id: u64,
    next_id: AtomicU64,
    batch_calls: AtomicUsize,
}

impl MockPd {
    fn new(cluster_id: u64) -> Self {
        Self {
            cluster_id,
            next_id: AtomicU64::new(1_000),
            batch_calls: AtomicUsize::new(0),
        }
    }

    fn batch_calls(&self) -> usize {
        self.batch_calls.load(Ordering::SeqCst)
    }
}

impl GetSecurityManager for MockPd {}

impl PdClient for MockPd {
    fn get_cluster_id(&self) -> pd_client::Result<u64> {
        Ok(self.cluster_id)
    }

    fn batch_get_tso(&self, count: u32) -> PdFuture<TimeStamp> {
        assert!(count > 0);
        self.batch_calls.fetch_add(1, Ordering::SeqCst);
        let last = self.next_id.fetch_add(count as u64, Ordering::SeqCst) + count as u64;
        Box::pin(async move { Ok(TimeStamp::new(last)) })
    }
}

struct RuntimeHarness {
    runtime: Arc<ClassicRestoreRuntime>,
    staging_root: std::path::PathBuf,
    _worker_runtime: Arc<AsyncSafeRuntime>,
    _staging_parent: tempfile::TempDir,
}

impl RuntimeHarness {
    fn new(pd: Arc<MockPd>, dfs: Arc<MapDfs>) -> Self {
        let staging_parent = tempfile::tempdir().unwrap();
        let staging_root = staging_parent.path().join("classic-restore");
        let mut config = ClassicRestoreConfig::default();
        config.enabled = true;
        config.staging_dir = staging_root.to_str().unwrap().to_owned();
        config.target_sst_size = ReadableSize(1);
        config.test_only_allow_local_source = true;
        config.test_only_allow_unauthenticated_http = true;

        let worker_runtime = Arc::new(AsyncSafeRuntime::new(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .thread_name("classic-restore-test-worker")
                .enable_all()
                .build()
                .unwrap(),
        ));
        let dfs_config = DFSConfig {
            backend: "s3".to_owned(),
            prefix: TARGET_PREFIX.to_owned(),
            s3_endpoint: "https://target.example.invalid".to_owned(),
            s3_bucket: TARGET_BUCKET.to_owned(),
            s3_region: "test-region".to_owned(),
            allow_fallback_local: false,
            read_only: false,
            ..DFSConfig::default()
        };
        let runtime = Arc::new(
            ClassicRestoreRuntime::new(
                &config,
                TARGET_CLUSTER_ID,
                pd,
                dfs,
                &dfs_config,
                4 * 1024,
                1,
                ChecksumType::Crc32c,
                worker_runtime.handle().clone(),
            )
            .unwrap(),
        );
        Self {
            runtime,
            staging_root,
            _worker_runtime: worker_runtime,
            _staging_parent: staging_parent,
        }
    }

    fn assert_staging_has_no_files(&self) {
        assert_eq!(count_files(&self.staging_root), 0);
    }

    async fn wait_until_staging_has_no_files(&self) {
        tokio::time::timeout(TEST_EVENT_TIMEOUT, async {
            while count_files(&self.staging_root) != 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the Prepare execution did not clean importer staging");
    }

    fn seed_staging_sentinels(&self) -> [std::path::PathBuf; 2] {
        let sentinels = [
            self.staging_root.join("v1/seed-sentinel"),
            self.staging_root.join("v2/seed-sentinel"),
        ];
        for sentinel in &sentinels {
            fs::write(sentinel, b"must survive force shutdown").unwrap();
        }
        sentinels
    }

    fn shutdown(&self) {
        crate::stop_classic_restore(self.runtime.clone(), false);
        assert!(!self.staging_root.join("v1").exists());
        assert!(!self.staging_root.join("v2").exists());
    }
}

fn count_files(root: &Path) -> usize {
    let Ok(entries) = fs::read_dir(root) else {
        return 0;
    };
    entries
        .map(|entry| entry.unwrap().path())
        .map(|path| {
            if path.is_dir() {
                count_files(&path)
            } else {
                usize::from(path.is_file())
            }
        })
        .sum()
}

struct PrepareHttpServer {
    address: SocketAddr,
    shutdown: oneshot::Sender<()>,
    task: JoinHandle<hyper::Result<()>>,
    request_tracker: Arc<PrepareRequestTracker>,
}

#[derive(Default)]
struct PrepareRequestTracker {
    entered: AtomicUsize,
    entered_notify: Notify,
}

impl PrepareRequestTracker {
    fn record_entered(&self) {
        self.entered.fetch_add(1, Ordering::SeqCst);
        self.entered_notify.notify_one();
    }

    async fn wait_for_at_least(&self, expected: usize) {
        tokio::time::timeout(TEST_EVENT_TIMEOUT, async {
            while self.entered.load(Ordering::SeqCst) < expected {
                self.entered_notify.notified().await;
            }
        })
        .await
        .expect("the expected Prepare HTTP handlers did not start");
    }
}

impl PrepareHttpServer {
    fn start(runtime: Arc<ClassicRestoreRuntime>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let request_tracker = Arc::new(PrepareRequestTracker::default());
        let service_request_tracker = request_tracker.clone();
        let make_service = make_service_fn(move |_| {
            let runtime = runtime.clone();
            let request_tracker = service_request_tracker.clone();
            async move {
                Ok::<_, hyper::Error>(service_fn(move |request| {
                    let runtime = runtime.clone();
                    let request_tracker = request_tracker.clone();
                    async move {
                        if request.uri().path() == CLASSIC_RESTORE_PREPARE_PATH {
                            request_tracker.record_entered();
                            handle_classic_restore_prepare(Some(runtime), request).await
                        } else {
                            Ok(Response::builder()
                                .status(StatusCode::NOT_FOUND)
                                .body(Body::empty())
                                .unwrap())
                        }
                    }
                }))
            }
        });
        let server = Server::from_tcp(listener).unwrap().serve(make_service);
        let (shutdown, shutdown_receiver) = oneshot::channel();
        let server = server.with_graceful_shutdown(async move {
            let _ = shutdown_receiver.await;
        });
        let task = tokio::spawn(server);
        Self {
            address,
            shutdown,
            task,
            request_tracker,
        }
    }

    async fn post(&self, request_bytes: &[u8]) -> PrepareTaskResult {
        post_prepare(self.address, request_bytes.to_vec()).await
    }

    async fn wait_for_request_count(&self, expected: usize) {
        self.request_tracker.wait_for_at_least(expected).await;
    }

    async fn stop(self) {
        let _ = self.shutdown.send(());
        self.task.await.unwrap().unwrap();
    }
}

async fn post_prepare(address: SocketAddr, request_bytes: Vec<u8>) -> PrepareTaskResult {
    let (status, body) = post_prepare_raw(address, request_bytes).await;
    assert_eq!(status, StatusCode::OK);
    decode_prepare_task_result(&body).unwrap()
}

async fn post_prepare_raw(address: SocketAddr, request_bytes: Vec<u8>) -> (StatusCode, Bytes) {
    let request = Request::builder()
        .method(Method::POST)
        .uri(format!("http://{address}{CLASSIC_RESTORE_PREPARE_PATH}"))
        .header(CONTENT_TYPE, "application/json")
        .body(Body::from(request_bytes))
        .unwrap();
    let response = Client::new().request(request).await.unwrap();
    let status = response.status();
    assert_eq!(
        response.headers().get(CONTENT_TYPE).unwrap(),
        "application/json"
    );
    let body = hyper::body::to_bytes(response.into_body()).await.unwrap();
    (status, body)
}

fn prepare_request_from_plan(plan: &LegacySstDownloadPlan) -> Vec<u8> {
    let first = plan.ssts.first().unwrap();
    assert!(plan.source.backend.has_local());
    let source_backend = SourceBackend::Local {
        path: plan.source.backend.get_local().get_path().to_owned(),
    };
    let source_ssts = plan
        .ssts
        .iter()
        .map(|input| {
            let meta = &input.importer_meta;
            let range = meta.get_range();
            SourceSst {
                name: input.object_name.clone(),
                length: meta.get_length(),
                cf: match meta.get_cf_name() {
                    engine_traits::CF_WRITE => SourceCf::Write,
                    engine_traits::CF_DEFAULT => SourceCf::Default,
                    other => panic!("unexpected fixture CF {}", other),
                },
                // Preserve the real BR crop shape: the source contains logical
                // d, but this task owns [b, d), so d must not enter the CSE SST.
                range: KeyRange {
                    start: (!range.get_start().is_empty()).then(|| range.get_start().to_vec()),
                    end: (!range.get_end().is_empty()).then(|| range.get_end().to_vec()),
                },
                cipher_iv: (!meta.get_cipher_iv().is_empty())
                    .then(|| meta.get_cipher_iv().to_vec()),
                rewrite_rule: RewriteRule {
                    old_key_prefix: input.rewrite_rule.get_old_key_prefix().to_vec(),
                    new_key_prefix: input.rewrite_rule.get_new_key_prefix().to_vec(),
                    new_timestamp: input.rewrite_rule.get_new_timestamp(),
                },
            }
        })
        .collect();
    let cipher = plan.source.cipher.as_ref().and_then(|cipher| {
        let cipher_type = match cipher.get_cipher_type() {
            kvproto::encryptionpb::EncryptionMethod::Plaintext => return None,
            kvproto::encryptionpb::EncryptionMethod::Aes128Ctr => CipherType::Aes128Ctr,
            kvproto::encryptionpb::EncryptionMethod::Aes192Ctr => CipherType::Aes192Ctr,
            kvproto::encryptionpb::EncryptionMethod::Aes256Ctr => CipherType::Aes256Ctr,
            kvproto::encryptionpb::EncryptionMethod::Sm4Ctr => CipherType::Sm4Ctr,
            kvproto::encryptionpb::EncryptionMethod::Unknown => {
                panic!("unexpected fixture cipher")
            }
        };
        Some(Cipher {
            cipher_type,
            key: cipher.get_cipher_key().to_vec(),
        })
    });
    let request = PrepareTaskRequest {
        task_spec: TaskSpec {
            target_cluster_id: TARGET_CLUSTER_ID,
            region_id: first.importer_meta.get_region_id(),
            region_epoch: RegionEpoch {
                conf_ver: first.importer_meta.get_region_epoch().get_conf_ver(),
                version: first.importer_meta.get_region_epoch().get_version(),
            },
            api_version: ApiVersion::V2,
            source_backend,
            source_ssts,
        },
        runtime_access: RuntimeAccess {
            source_credentials: None,
            cipher,
        },
    };
    encode_prepare_task_request(&request).unwrap()
}

fn result_file_ids(result: &PrepareTaskResult) -> HashSet<u64> {
    result.outputs.iter().map(|output| output.file_id).collect()
}

fn result_files(target: &MapDfs, result: &PrepareTaskResult) -> Vec<(u64, Bytes)> {
    result
        .outputs
        .iter()
        .map(|output| (output.file_id, target.file(output.file_id).unwrap()))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_prepare_http_runs_full_pipeline_and_reexecutes_the_same_request() {
    let source = ExternalLegacySstFixture::new();
    let (plan, expected_rows) = source.download_plan();
    let request_bytes = prepare_request_from_plan(&plan);
    let pd = Arc::new(MockPd::new(TARGET_CLUSTER_ID));
    let target = Arc::new(MapDfs::new(TARGET_PREFIX, TARGET_BUCKET));
    let runtime = RuntimeHarness::new(pd.clone(), target.clone());
    let server = PrepareHttpServer::start(runtime.runtime.clone());

    let first = server.post(&request_bytes).await;
    assert!(!first.outputs.is_empty());
    assert_eq!(first.max_ts, 8);
    assert_eq!(
        read_regular_cse_rows(&result_files(&target, &first)),
        expected_rows
    );
    runtime.assert_staging_has_no_files();
    assert_eq!(target.file_write_count(), first.outputs.len());
    assert_eq!(pd.batch_calls(), first.outputs.len());

    // At-least-once execution deliberately has no manifest replay or
    // singleflight. The same JSON request runs the physical pipeline again and
    // receives fresh target file IDs.
    let second = server.post(&request_bytes).await;
    assert_eq!(second.max_ts, first.max_ts);
    assert_eq!(
        read_regular_cse_rows(&result_files(&target, &second)),
        expected_rows
    );
    assert!(result_file_ids(&first).is_disjoint(&result_file_ids(&second)));
    assert_eq!(
        target.file_write_count(),
        first.outputs.len() + second.outputs.len()
    );
    assert_eq!(pd.batch_calls(), first.outputs.len() + second.outputs.len());
    runtime.assert_staging_has_no_files();

    server.stop().await;
    runtime.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_prepare_http_all_empty_crop_returns_an_empty_result() {
    let source = ExternalLegacySstFixture::new();
    let plan = source.all_empty_plan();
    let request_bytes = prepare_request_from_plan(&plan);
    let pd = Arc::new(MockPd::new(TARGET_CLUSTER_ID));
    let target = Arc::new(MapDfs::new(TARGET_PREFIX, TARGET_BUCKET));
    let runtime = RuntimeHarness::new(pd.clone(), target.clone());
    let server = PrepareHttpServer::start(runtime.runtime.clone());

    let response = server.post(&request_bytes).await;

    assert!(response.outputs.is_empty());
    assert_eq!(response.max_ts, 0);
    assert_eq!(pd.batch_calls(), 0);
    assert_eq!(target.file_write_count(), 0);
    runtime.assert_staging_has_no_files();

    server.stop().await;
    runtime.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_prepare_http_disconnect_does_not_cancel_owned_execution() {
    let source = ExternalLegacySstFixture::new();
    let (plan, expected_rows) = source.download_plan();
    let request_bytes = prepare_request_from_plan(&plan);
    let gate = Arc::new(FirstCreateGate::default());
    let _gate_release = FirstCreateGateRelease(gate.clone());
    let pd = Arc::new(MockPd::new(TARGET_CLUSTER_ID));
    let target = Arc::new(MapDfs::new_with_first_create_gate(
        TARGET_PREFIX,
        TARGET_BUCKET,
        Some(gate.clone()),
    ));
    let runtime = RuntimeHarness::new(pd.clone(), target.clone());
    let release_guard = FirstCreateGateReleaseGuard::new(gate.clone());
    let server = PrepareHttpServer::start(runtime.runtime.clone());

    let abandoned_request = tokio::spawn(post_prepare(server.address, request_bytes.clone()));
    gate.wait_until_entered().await;
    abandoned_request.abort();
    assert!(abandoned_request.await.unwrap_err().is_cancelled());

    release_guard.release();
    target.wait_for_files(expected_rows.len()).await;
    runtime.wait_until_staging_has_no_files().await;
    let abandoned_file_ids = target.file_ids();
    assert_eq!(abandoned_file_ids.len(), expected_rows.len());
    assert_eq!(target.file_write_count(), expected_rows.len());
    assert_eq!(pd.batch_calls(), expected_rows.len());

    // A later request is a new physical execution. Its success is not needed
    // to keep the disconnected owner alive, and it receives fresh file IDs.
    let retry = server.post(&request_bytes).await;
    assert!(abandoned_file_ids.is_disjoint(&result_file_ids(&retry)));
    assert_eq!(
        read_regular_cse_rows(&result_files(&target, &retry)),
        expected_rows
    );
    assert_eq!(
        target.file_write_count(),
        abandoned_file_ids.len() + retry.outputs.len()
    );
    runtime.assert_staging_has_no_files();

    server.stop().await;
    runtime.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_prepare_http_concurrent_identical_requests_execute_independently() {
    let source = ExternalLegacySstFixture::new();
    let (plan, expected_rows) = source.download_plan();
    let request_bytes = prepare_request_from_plan(&plan);
    let gate = Arc::new(FirstCreateGate::default());
    let _gate_release = FirstCreateGateRelease(gate.clone());
    let pd = Arc::new(MockPd::new(TARGET_CLUSTER_ID));
    let target = Arc::new(MapDfs::new_with_first_create_gate(
        TARGET_PREFIX,
        TARGET_BUCKET,
        Some(gate.clone()),
    ));
    let runtime = RuntimeHarness::new(pd.clone(), target.clone());
    let release_guard = FirstCreateGateReleaseGuard::new(gate.clone());
    let server = PrepareHttpServer::start(runtime.runtime.clone());

    let first = tokio::spawn(post_prepare(server.address, request_bytes.clone()));
    gate.wait_until_entered().await;
    let second = tokio::spawn(post_prepare(server.address, request_bytes.clone()));
    // Observe both real Hyper handlers before releasing the first physical
    // execution. No process-local singleflight joins the second request.
    server.wait_for_request_count(2).await;
    release_guard.release();

    let (first_response, second_response) = tokio::time::timeout(TEST_EVENT_TIMEOUT, async {
        (first.await.unwrap(), second.await.unwrap())
    })
    .await
    .expect("the concurrent Prepare HTTP requests did not finish");
    assert_eq!(first_response.max_ts, second_response.max_ts);
    assert_eq!(
        read_regular_cse_rows(&result_files(&target, &first_response)),
        expected_rows
    );
    assert_eq!(
        read_regular_cse_rows(&result_files(&target, &second_response)),
        expected_rows
    );
    assert!(result_file_ids(&first_response).is_disjoint(&result_file_ids(&second_response)));
    let output_count = first_response.outputs.len() + second_response.outputs.len();
    assert_eq!(target.file_write_count(), output_count);
    assert_eq!(pd.batch_calls(), output_count);
    runtime.assert_staging_has_no_files();

    server.stop().await;
    runtime.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_prepare_http_source_failure_can_be_retried() {
    let source = ExternalLegacySstFixture::new();
    let (plan, expected_rows) = source.download_plan();
    let request_bytes = prepare_request_from_plan(&plan);
    let pd = Arc::new(MockPd::new(TARGET_CLUSTER_ID));
    let target = Arc::new(MapDfs::new(TARGET_PREFIX, TARGET_BUCKET));
    let runtime = RuntimeHarness::new(pd.clone(), target.clone());
    let server = PrepareHttpServer::start(runtime.runtime.clone());

    source.corrupt_object(&plan.ssts[0].object_name);
    let (first_status, first_body) = post_prepare_raw(server.address, request_bytes.clone()).await;
    assert_eq!(first_status, StatusCode::INTERNAL_SERVER_ERROR);
    let first_error = decode_error_response(&first_body).unwrap();
    assert!(!first_error.error().is_empty());
    assert_eq!(pd.batch_calls(), 0);
    assert_eq!(target.file_write_count(), 0);
    runtime.assert_staging_has_no_files();

    // Repair the source, then send the byte-identical request. Failures are not
    // retained as terminal tombstones, so the new physical execution succeeds.
    source.corrupt_object(&plan.ssts[0].object_name);
    let retry = server.post(&request_bytes).await;
    assert!(!retry.outputs.is_empty());
    assert_eq!(retry.max_ts, 8);
    assert_eq!(
        read_regular_cse_rows(&result_files(&target, &retry)),
        expected_rows
    );
    assert_eq!(pd.batch_calls(), retry.outputs.len());
    assert_eq!(target.file_write_count(), retry.outputs.len());
    runtime.assert_staging_has_no_files();

    server.stop().await;
    runtime.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_force_shutdown_retains_staging_while_execution_is_blocked() {
    let source = ExternalLegacySstFixture::new();
    let (plan, _) = source.download_plan();
    let request_bytes = prepare_request_from_plan(&plan);
    let gate = Arc::new(FirstCreateGate::default());
    let _gate_release = FirstCreateGateRelease(gate.clone());
    let pd = Arc::new(MockPd::new(TARGET_CLUSTER_ID));
    let target = Arc::new(MapDfs::new_with_first_create_gate(
        TARGET_PREFIX,
        TARGET_BUCKET,
        Some(gate.clone()),
    ));
    let runtime = RuntimeHarness::new(pd, target.clone());
    let release_guard = FirstCreateGateReleaseGuard::new(gate.clone());
    let sentinels = runtime.seed_staging_sentinels();
    let server = PrepareHttpServer::start(runtime.runtime.clone());

    let request = tokio::spawn(post_prepare_raw(server.address, request_bytes));
    gate.wait_until_entered().await;

    crate::stop_classic_restore(runtime.runtime.clone(), true);
    assert_eq!(
        runtime.runtime.shutdown(Duration::ZERO).await,
        ClassicRestoreShutdownOutcome::TimedOut
    );
    assert!(runtime.staging_root.join("v1").exists());
    assert!(runtime.staging_root.join("v2").exists());
    assert!(sentinels.iter().all(|sentinel| sentinel.exists()));

    release_guard.release();
    let (status, body) = tokio::time::timeout(TEST_EVENT_TIMEOUT, request)
        .await
        .expect("the cancelled Prepare HTTP request did not finish")
        .unwrap();
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let error: ErrorResponse = decode_error_response(&body).unwrap();
    assert_eq!(
        error.error(),
        "classic restore prepare execution was cancelled"
    );
    assert_eq!(
        runtime.runtime.shutdown(TEST_EVENT_TIMEOUT).await,
        ClassicRestoreShutdownOutcome::Drained
    );
    assert!(sentinels.iter().all(|sentinel| sentinel.exists()));
    assert_eq!(count_files(&runtime.staging_root), sentinels.len());

    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_idle_force_shutdown_drains_but_retains_staging() {
    let pd = Arc::new(MockPd::new(TARGET_CLUSTER_ID));
    let target = Arc::new(MapDfs::new(TARGET_PREFIX, TARGET_BUCKET));
    let runtime = RuntimeHarness::new(pd, target);
    let sentinels = runtime.seed_staging_sentinels();

    crate::stop_classic_restore(runtime.runtime.clone(), true);

    assert_eq!(
        runtime.runtime.shutdown(Duration::ZERO).await,
        ClassicRestoreShutdownOutcome::Drained
    );
    assert!(runtime.staging_root.join("v1").exists());
    assert!(runtime.staging_root.join("v2").exists());
    assert!(sentinels.iter().all(|sentinel| sentinel.exists()));
    assert_eq!(count_files(&runtime.staging_root), sentinels.len());
}
