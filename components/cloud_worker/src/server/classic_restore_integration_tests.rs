// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{
    collections::HashMap,
    convert::{TryFrom, TryInto},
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
use engine_traits::GetObjectOptions;
use hyper::{
    Body, Client, Method, Request, Response, Server, StatusCode,
    header::CONTENT_TYPE,
    service::{make_service_fn, service_fn},
};
use kvengine::{
    dfs::{self, DFSConfig, Dfs, Options},
    table::ChecksumType,
};
use kvproto::{classic_restorepb as wire, kvrpcpb::ApiVersion};
use pd_client::{PdClient, PdFuture};
use protobuf::Message;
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
    LegacySstDownloadPlan, SourceBackendCapability, decode_prepare_task_request,
    decode_prepared_result, encode_prepared_result,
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
    control_objects: Mutex<HashMap<String, Bytes>>,
    file_writes: AtomicUsize,
    control_writes: AtomicUsize,
    control_write_notify: Notify,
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
            control_objects: Mutex::new(HashMap::new()),
            file_writes: AtomicUsize::new(0),
            control_writes: AtomicUsize::new(0),
            control_write_notify: Notify::new(),
            first_create_gate,
        }
    }

    fn file(&self, file_id: u64) -> Option<Bytes> {
        self.files.lock().unwrap().get(&file_id).cloned()
    }

    fn control_snapshot(&self) -> HashMap<String, Bytes> {
        self.control_objects.lock().unwrap().clone()
    }

    fn write_counts(&self) -> (usize, usize) {
        (
            self.file_writes.load(Ordering::SeqCst),
            self.control_writes.load(Ordering::SeqCst),
        )
    }

    async fn wait_for_control_writes(&self, expected: usize) {
        tokio::time::timeout(TEST_EVENT_TIMEOUT, async {
            while self.control_writes.load(Ordering::SeqCst) < expected {
                self.control_write_notify.notified().await;
            }
        })
        .await
        .expect("the Prepare execution did not publish its manifest");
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
        self.file_writes.fetch_add(1, Ordering::SeqCst);
        self.files.lock().unwrap().insert(file_id, data);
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

    async fn get_object(
        &self,
        key: String,
        _file_name: String,
        opts: GetObjectOptions,
    ) -> dfs::Result<Bytes> {
        let data = {
            let control_objects = self.control_objects.lock().unwrap();
            control_objects.get(&key).cloned()
        }
        .ok_or(dfs::Error::NoSuchKey(key))?;
        Ok(Self::bounded_slice(
            &data,
            opts.start_off.unwrap_or(0),
            opts.end_off,
        ))
    }

    async fn put_object(&self, key: String, data: Bytes, _file_name: String) -> dfs::Result<()> {
        self.control_objects.lock().unwrap().insert(key, data);
        self.control_writes.fetch_add(1, Ordering::SeqCst);
        self.control_write_notify.notify_one();
        Ok(())
    }

    async fn object_size(&self, key: String, _file_name: String) -> dfs::Result<u64> {
        let size = {
            let control_objects = self.control_objects.lock().unwrap();
            control_objects.get(&key).map(|data| data.len() as u64)
        };
        size.ok_or(dfs::Error::NoSuchKey(key))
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
    _admission_runtime: Arc<AsyncSafeRuntime>,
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

        let admission_runtime = Arc::new(AsyncSafeRuntime::new(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .thread_name("classic-restore-test-admission")
                .enable_all()
                .build()
                .unwrap(),
        ));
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
                admission_runtime.handle().clone(),
                worker_runtime.handle().clone(),
            )
            .unwrap(),
        );
        Self {
            runtime,
            staging_root,
            _admission_runtime: admission_runtime,
            _worker_runtime: worker_runtime,
            _staging_parent: staging_parent,
        }
    }

    fn assert_staging_has_no_files(&self) {
        assert_eq!(count_files(&self.staging_root), 0);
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

    async fn post(&self, request_bytes: &[u8]) -> wire::PrepareTaskResponseV1 {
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

async fn post_prepare(address: SocketAddr, request_bytes: Vec<u8>) -> wire::PrepareTaskResponseV1 {
    let (status, body) = post_prepare_raw(address, request_bytes).await;
    assert_eq!(status, StatusCode::OK);
    protobuf::parse_from_bytes(&body).unwrap()
}

async fn post_prepare_raw(address: SocketAddr, request_bytes: Vec<u8>) -> (StatusCode, Bytes) {
    let request = Request::builder()
        .method(Method::POST)
        .uri(format!("http://{address}{CLASSIC_RESTORE_PREPARE_PATH}"))
        .header(CONTENT_TYPE, "application/protobuf")
        .body(Body::from(request_bytes))
        .unwrap();
    let response = Client::new().request(request).await.unwrap();
    let status = response.status();
    assert_eq!(
        response.headers().get(CONTENT_TYPE).unwrap(),
        "application/protobuf"
    );
    let body = hyper::body::to_bytes(response.into_body()).await.unwrap();
    (status, body)
}

fn prepare_request_from_plan(plan: &LegacySstDownloadPlan, prepare_execution_id: u64) -> Vec<u8> {
    let first = plan.ssts.first().unwrap();
    let mut task = wire::ClassicRestoreTaskSpecV1::new();
    task.set_restore_id(b"restore-http-pipeline".to_vec());
    task.set_task_id(b"region-42".to_vec());
    task.set_target_cluster_id(TARGET_CLUSTER_ID);
    task.set_region_id(first.importer_meta.get_region_id());
    task.set_region_epoch(first.importer_meta.get_region_epoch().clone());
    task.set_api_version(ApiVersion::V2);
    task.set_source_backend_binding(plan.source.backend.clone());

    for input in &plan.ssts {
        let mut source = wire::SourceSstV1::new();
        source.set_name(input.object_name.clone());
        source.set_length(input.importer_meta.get_length());
        source.set_cf_name(input.importer_meta.get_cf_name().to_owned());
        // Preserve the real BR crop shape: the source contains logical d, but
        // this Task owns [b, d), so d must not enter the generated CSE SST.
        source.set_range(input.importer_meta.get_range().clone());
        source.set_rewrite_rule(input.rewrite_rule.clone());
        source.set_cipher_iv(input.importer_meta.get_cipher_iv().to_vec());
        task.mut_source_ssts().push(source);
    }

    let mut runtime_access = wire::RuntimeAccessV1::new();
    runtime_access.set_storage_backend(plan.source.backend.clone());
    let mut request = wire::PrepareTaskRequestV1::new();
    request.set_prepare_execution_id(prepare_execution_id);
    request.set_task_spec(task.write_to_bytes().unwrap());
    request.set_runtime_access(runtime_access);
    request.write_to_bytes().unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_prepare_http_runs_full_pipeline_and_replays_manifest() {
    let source = ExternalLegacySstFixture::new();
    let (plan, expected_rows) = source.download_plan();
    let request_bytes = prepare_request_from_plan(&plan, 73);
    let identity =
        decode_prepare_task_request(&request_bytes, SourceBackendCapability::with_test_local())
            .unwrap()
            .identity()
            .clone();
    let pd = Arc::new(MockPd::new(TARGET_CLUSTER_ID));
    let target = Arc::new(MapDfs::new(TARGET_PREFIX, TARGET_BUCKET));
    let runtime = RuntimeHarness::new(pd.clone(), target.clone());
    let server = PrepareHttpServer::start(runtime.runtime.clone());

    let first_response = server.post(&request_bytes).await;

    assert_eq!(first_response.get_prepare_execution_id(), 73);
    let control = target.control_snapshot();
    assert_eq!(control.len(), 1);
    let manifest_bytes = control.values().next().unwrap();
    let manifest = decode_prepared_result(manifest_bytes, &identity).unwrap();
    assert!(!manifest.outputs().is_empty());
    let canonical = encode_prepared_result(&manifest).unwrap();
    assert_eq!(
        first_response.get_prepared_result_hash(),
        canonical.hash().as_slice()
    );

    let files = manifest
        .outputs()
        .iter()
        .map(|output| {
            let data = target.file(output.file_id()).unwrap();
            assert_eq!(output.size(), data.len() as u64);
            let physical_sha256: [u8; 32] = file_system::sha256(&data).unwrap().try_into().unwrap();
            assert_eq!(output.physical_sha256(), &physical_sha256);
            (output.file_id(), data)
        })
        .collect::<Vec<_>>();
    assert_eq!(read_regular_cse_rows(&files), expected_rows);
    runtime.assert_staging_has_no_files();

    let writes_after_first = target.write_counts();
    let allocations_after_first = pd.batch_calls();
    assert_eq!(writes_after_first.0, manifest.outputs().len());
    assert_eq!(writes_after_first.1, 1);
    assert_eq!(allocations_after_first, manifest.outputs().len());

    // Make the source unusable after the first committed response. An exact-E
    // retry can now succeed only by replaying the persistent PreparedResult.
    source.corrupt_object(&plan.ssts[0].object_name);
    let replay_response = server.post(&request_bytes).await;

    assert_eq!(
        replay_response.get_prepare_execution_id(),
        first_response.get_prepare_execution_id()
    );
    assert_eq!(
        replay_response.get_prepared_result_hash(),
        first_response.get_prepared_result_hash()
    );
    assert_eq!(target.write_counts(), writes_after_first);
    assert_eq!(pd.batch_calls(), allocations_after_first);
    runtime.assert_staging_has_no_files();

    server.stop().await;
    runtime.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_prepare_http_all_empty_crop_publishes_canonical_empty_manifest() {
    let source = ExternalLegacySstFixture::new();
    let plan = source.all_empty_plan();
    let request_bytes = prepare_request_from_plan(&plan, 74);
    let identity =
        decode_prepare_task_request(&request_bytes, SourceBackendCapability::with_test_local())
            .unwrap()
            .identity()
            .clone();
    let pd = Arc::new(MockPd::new(TARGET_CLUSTER_ID));
    let target = Arc::new(MapDfs::new(TARGET_PREFIX, TARGET_BUCKET));
    let runtime = RuntimeHarness::new(pd.clone(), target.clone());
    let server = PrepareHttpServer::start(runtime.runtime.clone());

    let response = server.post(&request_bytes).await;

    assert_eq!(response.get_prepare_execution_id(), 74);
    let control = target.control_snapshot();
    assert_eq!(control.len(), 1);
    let manifest = decode_prepared_result(control.values().next().unwrap(), &identity).unwrap();
    assert!(manifest.outputs().is_empty());
    let canonical = encode_prepared_result(&manifest).unwrap();
    assert_eq!(
        response.get_prepared_result_hash(),
        canonical.hash().as_slice()
    );
    assert_eq!(pd.batch_calls(), 0);
    assert_eq!(target.write_counts(), (0, 1));
    runtime.assert_staging_has_no_files();

    server.stop().await;
    runtime.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_prepare_http_disconnect_does_not_cancel_owned_execution() {
    let source = ExternalLegacySstFixture::new();
    let (plan, _) = source.download_plan();
    let request_bytes = prepare_request_from_plan(&plan, 75);
    let identity =
        decode_prepare_task_request(&request_bytes, SourceBackendCapability::with_test_local())
            .unwrap()
            .identity()
            .clone();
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
    target.wait_for_control_writes(1).await;
    let control = target.control_snapshot();
    assert_eq!(control.len(), 1);
    let manifest = decode_prepared_result(control.values().next().unwrap(), &identity).unwrap();
    let canonical = encode_prepared_result(&manifest).unwrap();
    let writes_after_publish = target.write_counts();
    let allocations_after_publish = pd.batch_calls();
    assert_eq!(writes_after_publish.0, manifest.outputs().len());
    assert_eq!(writes_after_publish.1, 1);
    assert_eq!(allocations_after_publish, manifest.outputs().len());
    runtime.assert_staging_has_no_files();

    source.corrupt_object(&plan.ssts[0].object_name);
    let replay = server.post(&request_bytes).await;
    assert_eq!(replay.get_prepare_execution_id(), 75);
    assert_eq!(
        replay.get_prepared_result_hash(),
        canonical.hash().as_slice()
    );
    assert_eq!(target.write_counts(), writes_after_publish);
    assert_eq!(pd.batch_calls(), allocations_after_publish);
    runtime.assert_staging_has_no_files();

    server.stop().await;
    runtime.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_prepare_http_concurrent_exact_execution_has_one_physical_owner() {
    let source = ExternalLegacySstFixture::new();
    let (plan, _) = source.download_plan();
    let request_bytes = prepare_request_from_plan(&plan, 76);
    let identity =
        decode_prepare_task_request(&request_bytes, SourceBackendCapability::with_test_local())
            .unwrap()
            .identity()
            .clone();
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
    // This endpoint-level test observes both real Hyper handlers before the
    // owner can finish. The service unit tests separately prove that the
    // second handler joins the running singleflight entry.
    server.wait_for_request_count(2).await;
    release_guard.release();

    let (first_response, second_response) = tokio::time::timeout(TEST_EVENT_TIMEOUT, async {
        (first.await.unwrap(), second.await.unwrap())
    })
    .await
    .expect("the concurrent Prepare HTTP requests did not finish");
    assert_eq!(
        first_response.write_to_bytes().unwrap(),
        second_response.write_to_bytes().unwrap()
    );

    let control = target.control_snapshot();
    assert_eq!(control.len(), 1);
    let manifest = decode_prepared_result(control.values().next().unwrap(), &identity).unwrap();
    let canonical = encode_prepared_result(&manifest).unwrap();
    assert_eq!(
        first_response.get_prepared_result_hash(),
        canonical.hash().as_slice()
    );
    assert_eq!(target.write_counts().0, manifest.outputs().len());
    assert_eq!(target.write_counts().1, 1);
    assert_eq!(pd.batch_calls(), manifest.outputs().len());
    runtime.assert_staging_has_no_files();

    server.stop().await;
    runtime.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_prepare_http_source_failure_is_terminal_for_exact_execution() {
    let source = ExternalLegacySstFixture::new();
    let (plan, _) = source.download_plan();
    let request_bytes = prepare_request_from_plan(&plan, 77);
    let pd = Arc::new(MockPd::new(TARGET_CLUSTER_ID));
    let target = Arc::new(MapDfs::new(TARGET_PREFIX, TARGET_BUCKET));
    let runtime = RuntimeHarness::new(pd.clone(), target.clone());
    let server = PrepareHttpServer::start(runtime.runtime.clone());

    source.corrupt_object(&plan.ssts[0].object_name);
    let (first_status, first_body) = post_prepare_raw(server.address, request_bytes.clone()).await;
    assert_eq!(first_status, StatusCode::INTERNAL_SERVER_ERROR);
    let first_error: wire::PrepareTaskErrorV1 = protobuf::parse_from_bytes(&first_body).unwrap();
    assert_eq!(
        first_error.get_code(),
        wire::PrepareTaskErrorCode::PrepareTaskErrorCodeExecutionFailed
    );
    assert_eq!(pd.batch_calls(), 0);
    assert_eq!(target.write_counts(), (0, 0));
    runtime.assert_staging_has_no_files();

    // Repair the source, then send the byte-identical request. A successful
    // rebuild would allocate and publish files, so the cached terminal error
    // plus unchanged counters proves this exact E was not re-executed.
    source.corrupt_object(&plan.ssts[0].object_name);
    let (replay_status, replay_body) = post_prepare_raw(server.address, request_bytes).await;
    assert_eq!(replay_status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(replay_body, first_body);
    assert_eq!(pd.batch_calls(), 0);
    assert_eq!(target.write_counts(), (0, 0));
    runtime.assert_staging_has_no_files();

    server.stop().await;
    runtime.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_force_shutdown_retains_staging_while_execution_is_blocked() {
    let source = ExternalLegacySstFixture::new();
    let (plan, _) = source.download_plan();
    let request_bytes = prepare_request_from_plan(&plan, 78);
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
    assert_eq!(status, StatusCode::CONFLICT);
    let error: wire::PrepareTaskErrorV1 = protobuf::parse_from_bytes(&body).unwrap();
    assert_eq!(
        error.get_code(),
        wire::PrepareTaskErrorCode::PrepareTaskErrorCodeCancelled
    );
    assert_eq!(
        runtime.runtime.shutdown(TEST_EVENT_TIMEOUT).await,
        ClassicRestoreShutdownOutcome::Drained
    );
    assert_eq!(target.write_counts().1, 0);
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

#[derive(Debug, PartialEq, Eq)]
enum TestCoordinatorState {
    Idle,
    Preparing(u64),
    Prepared {
        prepare_execution_id: u64,
        prepared_result_hash: [u8; 32],
    },
}

struct TestCoordinator {
    state: TestCoordinatorState,
}

impl TestCoordinator {
    fn new() -> Self {
        Self {
            state: TestCoordinatorState::Idle,
        }
    }

    fn begin(&mut self, prepare_execution_id: u64) {
        self.state = TestCoordinatorState::Preparing(prepare_execution_id);
    }

    fn accept(&mut self, response: &wire::PrepareTaskResponseV1) -> bool {
        if self.state != TestCoordinatorState::Preparing(response.get_prepare_execution_id()) {
            return false;
        }
        let Ok(prepared_result_hash) = response.get_prepared_result_hash().try_into() else {
            return false;
        };
        self.state = TestCoordinatorState::Prepared {
            prepare_execution_id: response.get_prepare_execution_id(),
            prepared_result_hash,
        };
        true
    }
}

fn prepare_response(prepare_execution_id: u64, hash_byte: u8) -> wire::PrepareTaskResponseV1 {
    let mut response = wire::PrepareTaskResponseV1::new();
    response.set_prepare_execution_id(prepare_execution_id);
    response.set_prepared_result_hash(vec![hash_byte; 32]);
    response
}

#[test]
fn test_test_coordinator_rejects_delayed_e1_after_starting_e2() {
    // This is only a model of the future single-BR coordinator decision. It is
    // not Worker state and does not claim production BR fencing coverage.
    let mut coordinator = TestCoordinator::new();
    coordinator.begin(101);
    let delayed_e1_response = prepare_response(101, 0x11);

    coordinator.begin(102);
    assert!(!coordinator.accept(&delayed_e1_response));
    assert_eq!(coordinator.state, TestCoordinatorState::Preparing(102));

    let e2_response = prepare_response(102, 0x22);
    assert!(coordinator.accept(&e2_response));
    assert_eq!(
        coordinator.state,
        TestCoordinatorState::Prepared {
            prepare_execution_id: 102,
            prepared_result_hash: [0x22; 32],
        }
    );
    assert!(!coordinator.accept(&delayed_e1_response));
}
