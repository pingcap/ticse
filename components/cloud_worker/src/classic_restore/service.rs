// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{
    convert::TryFrom,
    error::Error,
    fmt,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use rfstore::store::classic_restore::worker_protocol::PrepareTaskResult;
use tikv_util::config::{ReadableDuration, ReadableSize};
use tokio::{
    runtime::Handle,
    sync::{Notify, OwnedSemaphorePermit, Semaphore, TryAcquireError},
};
use tokio_util::sync::CancellationToken;

use super::{PrepareExecutionError, ValidatedPrepareTask};
use crate::metrics::{
    CLASSIC_RESTORE_PREPARE_RUNNING_EXECUTIONS, CLASSIC_RESTORE_PREPARE_WAITING_ADMISSIONS,
};

const DEFAULT_MAX_CONCURRENT_PREPARES: usize = 2;
const DEFAULT_MAX_QUEUED_PREPARES: usize = 32;
const DEFAULT_WAIT_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_TARGET_SST_SIZE: u64 = 16 * 1024 * 1024;

/// Process-level configuration for the Classic Restore Prepare service.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
#[serde(deny_unknown_fields)]
pub struct ClassicRestoreConfig {
    /// Enables the Classic Restore Prepare endpoint and its process resources.
    pub enabled: bool,
    /// Absolute local root whose `v1` and `v2` children the service owns.
    pub staging_dir: String,
    /// Maximum number of Prepare executions performing external work.
    pub max_concurrent_prepares: usize,
    /// Maximum number of Prepare requests waiting for a concurrency permit.
    pub max_queued_prepares: usize,
    /// Maximum time an admitted request waits for a concurrency permit.
    pub wait_timeout: ReadableDuration,
    /// Logical target size used when splitting generated CSE SSTs.
    pub target_sst_size: ReadableSize,
    /// Allows Local source backends in debug and test builds only.
    pub test_only_allow_local_source: bool,
    /// Allows the current unauthenticated Worker HTTP listener in debug and
    /// test builds only. Production must provide an authenticated transport
    /// before this endpoint can be enabled.
    pub test_only_allow_unauthenticated_http: bool,
}

impl Default for ClassicRestoreConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            staging_dir: String::new(),
            max_concurrent_prepares: DEFAULT_MAX_CONCURRENT_PREPARES,
            max_queued_prepares: DEFAULT_MAX_QUEUED_PREPARES,
            wait_timeout: ReadableDuration(DEFAULT_WAIT_TIMEOUT),
            target_sst_size: ReadableSize(DEFAULT_TARGET_SST_SIZE),
            test_only_allow_local_source: false,
            test_only_allow_unauthenticated_http: false,
        }
    }
}

impl ClassicRestoreConfig {
    /// Validates all process-local service limits and the lexical staging root.
    ///
    /// Symlink and ownership checks deliberately remain in the runtime factory,
    /// where the paths are opened and swept. Disabled configurations do not
    /// require a staging root and must not touch the filesystem.
    pub fn validate(&self) -> Result<(), Box<dyn Error>> {
        if self.max_concurrent_prepares == 0
            || self.max_concurrent_prepares > Semaphore::MAX_PERMITS
        {
            return Err(
                "classic restore max concurrent prepares must fit Tokio semaphore limits".into(),
            );
        }
        if self.max_queued_prepares == 0 {
            return Err("classic restore max queued prepares must be greater than 0".into());
        }
        if self.wait_timeout.0.is_zero() {
            return Err("classic restore wait timeout must be greater than 0".into());
        }
        if self.target_sst_size.0 == 0 || usize::try_from(self.target_sst_size.0).is_err() {
            return Err("classic restore target SST size must fit in usize and be nonzero".into());
        }
        if (self.test_only_allow_local_source || self.test_only_allow_unauthenticated_http)
            && !cfg!(any(test, debug_assertions))
        {
            return Err(
                "classic restore test-only capabilities are unavailable in release builds".into(),
            );
        }
        if !self.enabled {
            return Ok(());
        }
        if !self.test_only_allow_unauthenticated_http {
            return Err(
                "classic restore requires an authenticated HTTP transport in production".into(),
            );
        }

        let staging_dir = Path::new(&self.staging_dir);
        if self.staging_dir.is_empty()
            || !staging_dir.is_absolute()
            || staging_dir == Path::new("/")
        {
            return Err(
                "classic restore staging directory must be a non-root absolute path".into(),
            );
        }
        if self.staging_dir.as_bytes().contains(&0)
            || self
                .staging_dir
                .split('/')
                .any(|component| component == "." || component == "..")
        {
            return Err(
                "classic restore staging directory must not contain dot path components".into(),
            );
        }
        Ok(())
    }
}

/// A redacted failure returned by the process-local service layer.
pub(crate) enum ClassicRestoreServiceError {
    /// Admission is full, timed out, or draining.
    Busy,
    /// The service reached an impossible state or an execution task panicked.
    Internal,
    /// The underlying transport-independent Prepare pipeline failed.
    Pipeline(PrepareExecutionError),
}

impl fmt::Debug for ClassicRestoreServiceError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Busy => formatter.write_str("ClassicRestoreServiceError::Busy"),
            Self::Internal => formatter.write_str("ClassicRestoreServiceError::Internal"),
            Self::Pipeline(error) => formatter
                .debug_struct("ClassicRestoreServiceError::Pipeline")
                .field("category", &pipeline_error_category(error))
                .finish(),
        }
    }
}

impl fmt::Display for ClassicRestoreServiceError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Busy => formatter.write_str("classic restore prepare service is busy"),
            Self::Internal => {
                formatter.write_str("classic restore prepare service failed internally")
            }
            Self::Pipeline(error) => fmt::Display::fmt(error, formatter),
        }
    }
}

impl Error for ClassicRestoreServiceError {}

fn pipeline_error_category(error: &PrepareExecutionError) -> &'static str {
    match error {
        PrepareExecutionError::Classified { .. } => "classified",
        PrepareExecutionError::InvalidInput { .. } => "invalid-input",
        PrepareExecutionError::TargetMismatch { .. } => "target-mismatch",
        PrepareExecutionError::Unsupported { .. } => "unsupported",
        PrepareExecutionError::Conflict { .. } => "conflict",
        PrepareExecutionError::Corruption { .. } => "corruption",
        PrepareExecutionError::Cancelled => "cancelled",
        PrepareExecutionError::ResultTooLarge => "result-too-large",
        PrepareExecutionError::Dependency { .. } => "dependency",
        PrepareExecutionError::SourceOrBuild { .. } => "source-or-build",
    }
}

/// Result of a bounded service shutdown wait.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ClassicRestoreShutdownOutcome {
    /// Every admitted request stopped before the grace period elapsed.
    Drained,
    /// At least one request may still be running after the grace period
    /// elapsed.
    TimedOut,
}

#[async_trait]
pub(super) trait PrepareTaskRunner: Send + Sync {
    /// Performs request-specific, side-effect-free target preflight.
    fn preflight(&self, task: &ValidatedPrepareTask) -> Result<(), PrepareExecutionError>;

    /// Runs one admitted Prepare pipeline.
    async fn run(
        &self,
        task: ValidatedPrepareTask,
        cancellation: CancellationToken,
    ) -> Result<PrepareTaskResult, PrepareExecutionError>;
}

/// Process-local admission and execution owner for Prepare tasks.
#[derive(Clone)]
pub(super) struct ClassicRestoreService {
    inner: Arc<ServiceInner>,
}

impl ClassicRestoreService {
    /// Constructs a service over a trusted runner and Worker execution runtime.
    pub(super) fn new(
        config: &ClassicRestoreConfig,
        worker_runtime: Handle,
        runner: Arc<dyn PrepareTaskRunner>,
    ) -> Result<Self, Box<dyn Error>> {
        config.validate()?;
        Ok(Self {
            inner: Arc::new(ServiceInner {
                worker_runtime,
                runner,
                execution_permits: Arc::new(Semaphore::new(config.max_concurrent_prepares)),
                max_queued_prepares: config.max_queued_prepares,
                wait_timeout: config.wait_timeout.0,
                root_cancellation: CancellationToken::new(),
                state: Mutex::new(ServiceState::default()),
                drained: Notify::new(),
            }),
        })
    }

    /// Runs one physical Prepare attempt.
    ///
    /// Preflight and queueing remain attached to the caller. Once a permit is
    /// promoted to a running owner, the Worker runtime owns the execution;
    /// dropping this caller only detaches its result waiter.
    pub async fn prepare(
        &self,
        task: ValidatedPrepareTask,
    ) -> Result<PrepareTaskResult, ClassicRestoreServiceError> {
        let preflight = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.inner.runner.preflight(&task)
        }))
        .map_err(|_| ClassicRestoreServiceError::Internal)?;
        preflight.map_err(ClassicRestoreServiceError::Pipeline)?;

        let owner = match self.inner.execution_permits.clone().try_acquire_owned() {
            Ok(permit) => self.inner.start_running(permit)?,
            Err(TryAcquireError::NoPermits) => {
                let waiting = WaitingGuard::register(self.inner.clone())?;
                let permit = match tokio::time::timeout(
                    self.inner.wait_timeout,
                    self.inner.execution_permits.clone().acquire_owned(),
                )
                .await
                {
                    Ok(Ok(permit)) => permit,
                    Ok(Err(_)) | Err(_) => return Err(ClassicRestoreServiceError::Busy),
                };
                waiting.promote(permit)?
            }
            Err(TryAcquireError::Closed) => return Err(ClassicRestoreServiceError::Busy),
        };

        let runner = self.inner.runner.clone();
        let cancellation = self.inner.root_cancellation.child_token();
        let worker = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.inner
                .worker_runtime
                .spawn(tikv_util::init_task_local(async move {
                    let _owner = owner;
                    runner.run(task, cancellation).await
                }))
        }))
        .map_err(|_| ClassicRestoreServiceError::Internal)?;

        match worker.await {
            Ok(Ok(result)) => Ok(result),
            Ok(Err(error)) => Err(ClassicRestoreServiceError::Pipeline(error)),
            Err(_) => Err(ClassicRestoreServiceError::Internal),
        }
    }

    /// Stops admission, cooperatively cancels running executions, and waits for
    /// all admitted requests up to `grace`.
    pub async fn shutdown(&self, grace: Duration) -> ClassicRestoreShutdownOutcome {
        self.begin_shutdown();
        self.inner.wait_for_drain(grace).await
    }

    /// Synchronously closes admission and requests cancellation of all current
    /// executions. This operation is idempotent.
    pub(super) fn begin_shutdown(&self) {
        let drained = {
            let mut state = self.inner.state.lock().unwrap();
            state.lifecycle = Lifecycle::Draining;
            state.is_drained()
        };

        // Promotion checks lifecycle under the same mutex used above, so no
        // waiting request can become Running after draining starts.
        self.inner.execution_permits.close();
        self.inner.root_cancellation.cancel();
        if drained {
            self.inner.drained.notify_waiters();
        }
    }

    /// Verifies that admission is permanently closed and no detached request
    /// can still access process-owned staging.
    pub(super) fn ensure_quiescent_for_cleanup(&self) -> Result<(), ClassicRestoreServiceError> {
        let state = self.inner.state.lock().unwrap();
        if state.lifecycle == Lifecycle::Draining && state.is_drained() {
            Ok(())
        } else {
            Err(ClassicRestoreServiceError::Internal)
        }
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Lifecycle {
    #[default]
    Accepting,
    Draining,
}

#[derive(Default)]
struct ServiceState {
    lifecycle: Lifecycle,
    waiting: usize,
    running: usize,
}

impl ServiceState {
    fn is_drained(&self) -> bool {
        self.waiting == 0 && self.running == 0
    }
}

struct ServiceInner {
    worker_runtime: Handle,
    runner: Arc<dyn PrepareTaskRunner>,
    execution_permits: Arc<Semaphore>,
    max_queued_prepares: usize,
    wait_timeout: Duration,
    root_cancellation: CancellationToken,
    state: Mutex<ServiceState>,
    drained: Notify,
}

impl ServiceInner {
    fn start_running(
        self: &Arc<Self>,
        permit: OwnedSemaphorePermit,
    ) -> Result<OwnerGuard, ClassicRestoreServiceError> {
        let mut state = self.state.lock().unwrap();
        if state.lifecycle == Lifecycle::Draining {
            return Err(ClassicRestoreServiceError::Busy);
        }
        state.running += 1;
        CLASSIC_RESTORE_PREPARE_RUNNING_EXECUTIONS.inc();
        Ok(OwnerGuard {
            inner: self.clone(),
            _permit: permit,
        })
    }

    fn is_drained(&self) -> bool {
        self.state.lock().unwrap().is_drained()
    }

    async fn wait_for_drain(&self, grace: Duration) -> ClassicRestoreShutdownOutcome {
        let start = tokio::time::Instant::now();
        loop {
            // Create the notification before checking state to close the final
            // owner check-then-wait race.
            let notified = self.drained.notified();
            if self.is_drained() {
                return ClassicRestoreShutdownOutcome::Drained;
            }
            let Some(remaining) = grace.checked_sub(start.elapsed()) else {
                return ClassicRestoreShutdownOutcome::TimedOut;
            };
            if tokio::time::timeout(remaining, notified).await.is_err() {
                return ClassicRestoreShutdownOutcome::TimedOut;
            }
        }
    }
}

struct WaitingGuard {
    inner: Arc<ServiceInner>,
    active: bool,
}

impl WaitingGuard {
    fn register(inner: Arc<ServiceInner>) -> Result<Self, ClassicRestoreServiceError> {
        let mut state = inner.state.lock().unwrap();
        if state.lifecycle == Lifecycle::Draining || state.waiting >= inner.max_queued_prepares {
            return Err(ClassicRestoreServiceError::Busy);
        }
        state.waiting += 1;
        CLASSIC_RESTORE_PREPARE_WAITING_ADMISSIONS.inc();
        drop(state);
        Ok(Self {
            inner,
            active: true,
        })
    }

    fn promote(
        mut self,
        permit: OwnedSemaphorePermit,
    ) -> Result<OwnerGuard, ClassicRestoreServiceError> {
        let mut state = self.inner.state.lock().unwrap();
        if state.lifecycle == Lifecycle::Draining {
            drop(state);
            return Err(ClassicRestoreServiceError::Busy);
        }

        debug_assert!(state.waiting > 0);
        state.waiting -= 1;
        state.running += 1;
        CLASSIC_RESTORE_PREPARE_WAITING_ADMISSIONS.dec();
        CLASSIC_RESTORE_PREPARE_RUNNING_EXECUTIONS.inc();
        self.active = false;
        drop(state);
        Ok(OwnerGuard {
            inner: self.inner.clone(),
            _permit: permit,
        })
    }
}

impl Drop for WaitingGuard {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let drained = {
            let mut state = self.inner.state.lock().unwrap();
            debug_assert!(state.waiting > 0);
            state.waiting -= 1;
            CLASSIC_RESTORE_PREPARE_WAITING_ADMISSIONS.dec();
            state.is_drained()
        };
        if drained {
            self.inner.drained.notify_waiters();
        }
    }
}

struct OwnerGuard {
    // The permit must live until after the state stops reporting this owner as
    // running. Field drop order provides that ordering.
    inner: Arc<ServiceInner>,
    _permit: OwnedSemaphorePermit,
}

impl Drop for OwnerGuard {
    fn drop(&mut self) {
        let drained = {
            let mut state = self.inner.state.lock().unwrap();
            debug_assert!(state.running > 0);
            state.running -= 1;
            CLASSIC_RESTORE_PREPARE_RUNNING_EXECUTIONS.dec();
            state.is_drained()
        };
        if drained {
            self.inner.drained.notify_waiters();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use async_trait::async_trait;
    use rfstore::store::classic_restore::worker_protocol::{
        ApiVersion, KeyRange, PrepareTaskRequest, PrepareTaskResult, RegionEpoch, RewriteRule,
        RuntimeAccess, SourceBackend, SourceCf, SourceSst, TaskSpec,
    };
    use tikv_util::config::{ReadableDuration, ReadableSize};
    use tokio::{runtime::Handle, sync::Semaphore};
    use tokio_util::sync::CancellationToken;

    use super::{
        ClassicRestoreConfig, ClassicRestoreService, ClassicRestoreServiceError,
        ClassicRestoreShutdownOutcome, PrepareTaskRunner,
    };
    use crate::classic_restore::{
        PrepareExecutionError, ValidatedPrepareTask, adapt_prepare_task_request,
    };

    type ServiceResult = Result<PrepareTaskResult, ClassicRestoreServiceError>;

    struct BlockingRunner {
        calls: AtomicUsize,
        calls_changed: tokio::sync::Notify,
        release: Semaphore,
        observe_cancellation: bool,
    }

    impl BlockingRunner {
        fn new(observe_cancellation: bool) -> Self {
            Self {
                calls: AtomicUsize::new(0),
                calls_changed: tokio::sync::Notify::new(),
                release: Semaphore::new(0),
                observe_cancellation,
            }
        }

        fn call_count(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }

        async fn wait_for_calls(&self, expected: usize) {
            tokio::time::timeout(Duration::from_secs(1), async {
                loop {
                    let notified = self.calls_changed.notified();
                    if self.call_count() >= expected {
                        return;
                    }
                    notified.await;
                }
            })
            .await
            .unwrap();
        }

        fn release(&self, count: usize) {
            self.release.add_permits(count);
        }
    }

    #[async_trait]
    impl PrepareTaskRunner for BlockingRunner {
        fn preflight(&self, _task: &ValidatedPrepareTask) -> Result<(), PrepareExecutionError> {
            Ok(())
        }

        async fn run(
            &self,
            _task: ValidatedPrepareTask,
            cancellation: CancellationToken,
        ) -> Result<PrepareTaskResult, PrepareExecutionError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.calls_changed.notify_waiters();
            if self.observe_cancellation {
                tokio::select! {
                    _ = cancellation.cancelled() => Err(PrepareExecutionError::Cancelled),
                    permit = self.release.acquire() => {
                        permit.unwrap().forget();
                        Err(PrepareExecutionError::SourceOrBuild { operation: "test runner" })
                    }
                }
            } else {
                self.release.acquire().await.unwrap().forget();
                Err(PrepareExecutionError::SourceOrBuild {
                    operation: "test runner",
                })
            }
        }
    }

    fn test_config() -> ClassicRestoreConfig {
        ClassicRestoreConfig {
            enabled: true,
            staging_dir: "/tmp/classic-restore-service-test".to_owned(),
            wait_timeout: ReadableDuration::millis(100),
            test_only_allow_unauthenticated_http: true,
            ..ClassicRestoreConfig::default()
        }
    }

    fn service(
        config: &ClassicRestoreConfig,
        runner: Arc<BlockingRunner>,
    ) -> ClassicRestoreService {
        ClassicRestoreService::new(config, Handle::current(), runner).unwrap()
    }

    fn task(region_id: u64) -> ValidatedPrepareTask {
        adapt_prepare_task_request(PrepareTaskRequest {
            task_spec: TaskSpec {
                target_cluster_id: 1,
                region_id,
                region_epoch: RegionEpoch {
                    conf_ver: 1,
                    version: 1,
                },
                api_version: ApiVersion::V1,
                source_backend: SourceBackend::S3 {
                    endpoint: None,
                    region: None,
                    bucket: "backup".to_owned(),
                    prefix: None,
                    force_path_style: None,
                },
                source_ssts: vec![SourceSst {
                    name: format!("{}.sst", region_id),
                    length: 1,
                    cf: SourceCf::Write,
                    range: KeyRange {
                        start: None,
                        end: None,
                    },
                    cipher_iv: None,
                    rewrite_rule: RewriteRule {
                        old_key_prefix: Vec::new(),
                        new_key_prefix: Vec::new(),
                        new_timestamp: 0,
                    },
                }],
            },
            runtime_access: RuntimeAccess::default(),
        })
        .unwrap()
    }

    fn spawn_prepare(
        service: ClassicRestoreService,
        task: ValidatedPrepareTask,
    ) -> tokio::task::JoinHandle<ServiceResult> {
        tokio::spawn(async move { service.prepare(task).await })
    }

    fn assert_busy(result: ServiceResult) {
        assert!(matches!(result, Err(ClassicRestoreServiceError::Busy)));
    }

    fn assert_source_failure(result: ServiceResult) {
        assert!(matches!(
            result,
            Err(ClassicRestoreServiceError::Pipeline(
                PrepareExecutionError::SourceOrBuild { .. }
            ))
        ));
    }

    async fn wait_for_counts(service: &ClassicRestoreService, waiting: usize, running: usize) {
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let matches = {
                    let state = service.inner.state.lock().unwrap();
                    state.waiting == waiting && state.running == running
                };
                if matches {
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    #[test]
    fn test_config_validation() {
        ClassicRestoreConfig::default().validate().unwrap();

        let mut config = test_config();
        config.staging_dir = "relative".to_owned();
        config.validate().unwrap_err();
        config.staging_dir = "/".to_owned();
        config.validate().unwrap_err();
        config.staging_dir = "/tmp/../unsafe".to_owned();
        config.validate().unwrap_err();

        let mut config = test_config();
        config.max_concurrent_prepares = 0;
        config.validate().unwrap_err();
        let mut config = test_config();
        config.max_concurrent_prepares = Semaphore::MAX_PERMITS + 1;
        config.validate().unwrap_err();
        let mut config = test_config();
        config.max_queued_prepares = 0;
        config.validate().unwrap_err();
        let mut config = test_config();
        config.wait_timeout = ReadableDuration::millis(0);
        config.validate().unwrap_err();
        let mut config = test_config();
        config.target_sst_size = ReadableSize(0);
        config.validate().unwrap_err();

        let mut config = test_config();
        config.test_only_allow_unauthenticated_http = false;
        config.validate().unwrap_err();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_identical_requests_run_independently() {
        let runner = Arc::new(BlockingRunner::new(false));
        let service = service(&test_config(), runner.clone());
        let first = spawn_prepare(service.clone(), task(1));
        let second = spawn_prepare(service.clone(), task(1));

        runner.wait_for_calls(2).await;
        runner.release(2);
        assert_source_failure(first.await.unwrap());
        assert_source_failure(second.await.unwrap());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_handler_drop_does_not_cancel_running_owner() {
        let runner = Arc::new(BlockingRunner::new(false));
        let service = service(&test_config(), runner.clone());
        let request = spawn_prepare(service.clone(), task(2));
        runner.wait_for_calls(1).await;

        request.abort();
        assert!(request.await.unwrap_err().is_cancelled());
        assert_eq!(
            service.shutdown(Duration::from_millis(10)).await,
            ClassicRestoreShutdownOutcome::TimedOut
        );

        runner.release(1);
        assert_eq!(
            service.shutdown(Duration::from_secs(1)).await,
            ClassicRestoreShutdownOutcome::Drained
        );
        service.ensure_quiescent_for_cleanup().unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_stopped_worker_runtime_releases_owner() {
        let runner = Arc::new(BlockingRunner::new(false));
        let worker_runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let service = ClassicRestoreService::new(
            &test_config(),
            worker_runtime.handle().clone(),
            runner.clone(),
        )
        .unwrap();
        worker_runtime.shutdown_background();

        let result = tokio::time::timeout(Duration::from_secs(1), service.prepare(task(3)))
            .await
            .unwrap();
        assert!(matches!(result, Err(ClassicRestoreServiceError::Internal)));
        assert_eq!(runner.call_count(), 0);
        service.begin_shutdown();
        service.ensure_quiescent_for_cleanup().unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_dropped_waiter_releases_queue_slot() {
        let runner = Arc::new(BlockingRunner::new(false));
        let mut config = test_config();
        config.max_concurrent_prepares = 1;
        config.max_queued_prepares = 1;
        config.wait_timeout = ReadableDuration::secs(1);
        let service = service(&config, runner.clone());

        let running = spawn_prepare(service.clone(), task(3));
        runner.wait_for_calls(1).await;
        let waiting = spawn_prepare(service.clone(), task(4));
        wait_for_counts(&service, 1, 1).await;
        waiting.abort();
        assert!(waiting.await.unwrap_err().is_cancelled());
        wait_for_counts(&service, 0, 1).await;

        let replacement = spawn_prepare(service.clone(), task(5));
        wait_for_counts(&service, 1, 1).await;
        runner.release(1);
        assert_source_failure(running.await.unwrap());
        runner.wait_for_calls(2).await;
        runner.release(1);
        assert_source_failure(replacement.await.unwrap());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_queue_timeout_does_not_start_pipeline() {
        let runner = Arc::new(BlockingRunner::new(false));
        let mut config = test_config();
        config.max_concurrent_prepares = 1;
        config.wait_timeout = ReadableDuration::millis(20);
        let service = service(&config, runner.clone());

        let running = spawn_prepare(service.clone(), task(6));
        runner.wait_for_calls(1).await;
        assert_busy(service.prepare(task(7)).await);
        assert_eq!(runner.call_count(), 1);
        runner.release(1);
        assert_source_failure(running.await.unwrap());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_shutdown_cancels_owner_and_blocks_waiter_promotion() {
        let runner = Arc::new(BlockingRunner::new(true));
        let mut config = test_config();
        config.max_concurrent_prepares = 1;
        let service = service(&config, runner.clone());
        let running = spawn_prepare(service.clone(), task(8));
        runner.wait_for_calls(1).await;
        let waiting = spawn_prepare(service.clone(), task(9));
        wait_for_counts(&service, 1, 1).await;

        service.begin_shutdown();
        assert_busy(service.prepare(task(10)).await);
        assert_eq!(
            service.shutdown(Duration::from_secs(1)).await,
            ClassicRestoreShutdownOutcome::Drained
        );
        assert!(matches!(
            running.await.unwrap(),
            Err(ClassicRestoreServiceError::Pipeline(
                PrepareExecutionError::Cancelled
            ))
        ));
        assert_busy(waiting.await.unwrap());
        assert_eq!(runner.call_count(), 1);
        service.ensure_quiescent_for_cleanup().unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_shutdown_wait_is_bounded_when_runner_ignores_cancellation() {
        let runner = Arc::new(BlockingRunner::new(false));
        let service = service(&test_config(), runner.clone());
        let running = spawn_prepare(service.clone(), task(11));
        runner.wait_for_calls(1).await;

        assert_eq!(
            service.shutdown(Duration::from_millis(10)).await,
            ClassicRestoreShutdownOutcome::TimedOut
        );
        service.ensure_quiescent_for_cleanup().unwrap_err();
        runner.release(1);
        assert_source_failure(running.await.unwrap());
        assert_eq!(
            service.shutdown(Duration::from_secs(1)).await,
            ClassicRestoreShutdownOutcome::Drained
        );
    }
}
