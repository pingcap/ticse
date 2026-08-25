// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{
    collections::HashMap,
    convert::{TryFrom, TryInto},
    error::Error,
    fmt,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use futures::FutureExt;
use tikv_util::config::{ReadableDuration, ReadableSize};
use tokio::{
    runtime::Handle,
    sync::{Notify, OwnedSemaphorePermit, Semaphore, TryAcquireError, watch},
};
use tokio_util::sync::CancellationToken;

use super::{
    PREPARED_RESULT_SHA256_LENGTH, PrepareExecutionError, PublishedPrepareExecution,
    ValidatedPrepareTask,
};
use crate::metrics::{
    CLASSIC_RESTORE_PREPARE_RUNNING_EXECUTIONS, CLASSIC_RESTORE_PREPARE_SINGLEFLIGHT_TOTAL,
    CLASSIC_RESTORE_PREPARE_WAITING_ADMISSIONS,
};

const DEFAULT_MAX_CONCURRENT_PREPARES: usize = 2;
const DEFAULT_MAX_QUEUED_PREPARES: usize = 32;
const DEFAULT_WAIT_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_TARGET_SST_SIZE: u64 = 16 * 1024 * 1024;
const DEFAULT_TERMINAL_TOMBSTONE_LIMIT: usize = 100_000;
const EXECUTION_KEY_HASH_DOMAIN: &[u8] = b"tikv/classic-restore/execution-key/v1\0";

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
    /// Maximum number of distinct executions waiting for a concurrency permit.
    pub max_queued_prepares: usize,
    /// Maximum time a newly admitted execution waits for a concurrency permit.
    pub wait_timeout: ReadableDuration,
    /// Logical target size used when splitting generated CSE SSTs.
    pub target_sst_size: ReadableSize,
    /// Hard bound for terminal tombstones plus their in-flight reservations.
    pub terminal_tombstone_limit: usize,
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
            terminal_tombstone_limit: DEFAULT_TERMINAL_TOMBSTONE_LIMIT,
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
        if self.terminal_tombstone_limit == 0 {
            return Err("classic restore terminal tombstone limit must be greater than 0".into());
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

/// A cloneable, redacted failure returned by the process-local service layer.
pub(crate) enum ClassicRestoreServiceError {
    /// Admission is full, timed out, or draining. The same execution ID is
    /// reusable.
    Busy,
    /// The same logical execution key was observed with a different TaskSpec
    /// hash.
    Conflict,
    /// The service reached an impossible state or an execution task panicked.
    Internal,
    /// The underlying transport-independent Prepare pipeline failed.
    Pipeline(PrepareExecutionError),
}

impl Clone for ClassicRestoreServiceError {
    fn clone(&self) -> Self {
        match self {
            Self::Busy => Self::Busy,
            Self::Conflict => Self::Conflict,
            Self::Internal => Self::Internal,
            Self::Pipeline(error) => Self::Pipeline(clone_pipeline_error(error)),
        }
    }
}

impl fmt::Debug for ClassicRestoreServiceError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Busy => formatter.write_str("ClassicRestoreServiceError::Busy"),
            Self::Conflict => formatter.write_str("ClassicRestoreServiceError::Conflict"),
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
        formatter.write_str(match self {
            Self::Busy => "classic restore prepare service is busy",
            Self::Conflict => {
                "classic restore prepare execution conflicts with an existing request"
            }
            Self::Internal => "classic restore prepare service failed internally",
            Self::Pipeline(error) => return fmt::Display::fmt(error, formatter),
        })
    }
}

impl Error for ClassicRestoreServiceError {}

fn clone_pipeline_error(error: &PrepareExecutionError) -> PrepareExecutionError {
    match error {
        PrepareExecutionError::InvalidInput { reason } => {
            PrepareExecutionError::InvalidInput { reason }
        }
        PrepareExecutionError::TargetMismatch { target } => {
            PrepareExecutionError::TargetMismatch { target }
        }
        PrepareExecutionError::Unsupported { feature } => {
            PrepareExecutionError::Unsupported { feature }
        }
        PrepareExecutionError::Conflict { object } => PrepareExecutionError::Conflict { object },
        PrepareExecutionError::Corruption { object, reason } => {
            PrepareExecutionError::Corruption { object, reason }
        }
        PrepareExecutionError::Cancelled => PrepareExecutionError::Cancelled,
        PrepareExecutionError::Dependency { operation } => {
            PrepareExecutionError::Dependency { operation }
        }
        PrepareExecutionError::SourceOrBuild { operation } => {
            PrepareExecutionError::SourceOrBuild { operation }
        }
    }
}

fn pipeline_error_category(error: &PrepareExecutionError) -> &'static str {
    match error {
        PrepareExecutionError::InvalidInput { .. } => "invalid-input",
        PrepareExecutionError::TargetMismatch { .. } => "target-mismatch",
        PrepareExecutionError::Unsupported { .. } => "unsupported",
        PrepareExecutionError::Conflict { .. } => "conflict",
        PrepareExecutionError::Corruption { .. } => "corruption",
        PrepareExecutionError::Cancelled => "cancelled",
        PrepareExecutionError::Dependency { .. } => "dependency",
        PrepareExecutionError::SourceOrBuild { .. } => "source-or-build",
    }
}

/// Result of a bounded service shutdown wait.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ClassicRestoreShutdownOutcome {
    /// Every admitted owner stopped before the grace period elapsed.
    Drained,
    /// At least one owner may still be running after the grace period elapsed.
    TimedOut,
}

#[async_trait]
pub(super) trait PrepareTaskRunner: Send + Sync {
    /// Performs request-specific, side-effect-free target preflight.
    fn preflight(&self, task: &ValidatedPrepareTask) -> Result<(), PrepareExecutionError>;

    /// Runs the unique Stage 5 Prepare pipeline for an admitted execution.
    async fn run(
        &self,
        task: ValidatedPrepareTask,
        cancellation: CancellationToken,
    ) -> Result<PublishedPrepareExecution, PrepareExecutionError>;
}

/// Process-local admission, singleflight, and execution owner for Prepare
/// tasks.
#[derive(Clone)]
pub(super) struct ClassicRestoreService {
    inner: Arc<ServiceInner>,
}

impl ClassicRestoreService {
    /// Constructs a service over a trusted runner, a responsive admission
    /// runtime, and the Worker execution runtime.
    pub(super) fn new(
        config: &ClassicRestoreConfig,
        admission_runtime: Handle,
        worker_runtime: Handle,
        runner: Arc<dyn PrepareTaskRunner>,
    ) -> Result<Self, Box<dyn Error>> {
        config.validate()?;
        Ok(Self {
            inner: Arc::new(ServiceInner {
                admission_runtime,
                worker_runtime,
                runner,
                execution_permits: Arc::new(Semaphore::new(config.max_concurrent_prepares)),
                max_queued_prepares: config.max_queued_prepares,
                wait_timeout: config.wait_timeout.0,
                registry_limit: config.terminal_tombstone_limit,
                registry: Mutex::new(RegistryState::default()),
                owners_drained: Notify::new(),
            }),
        })
    }

    /// Joins or starts one physical Prepare execution.
    ///
    /// The runner's preflight occurs before process admission and must remain
    /// side-effect free. Once this method claims a new key, a detached owner on
    /// detached runtime tasks own admission and execution; dropping this caller
    /// only drops its result receiver.
    pub async fn prepare(
        &self,
        task: ValidatedPrepareTask,
    ) -> Result<PublishedPrepareExecution, ClassicRestoreServiceError> {
        let preflight = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.inner.runner.preflight(&task)
        }))
        .map_err(|_| ClassicRestoreServiceError::Internal)?;
        preflight.map_err(ClassicRestoreServiceError::Pipeline)?;

        let key = ExecutionKey::from_task(&task)?;
        let task_spec_hash = *task.identity().task_spec_hash();
        match self.inner.claim(key.clone(), task_spec_hash) {
            Claim::Return(result) => {
                drop(task);
                result
            }
            Claim::Wait(mut receiver) => {
                // Joiners need only the shared outcome. Release the decoded
                // TaskSpec and request-time credentials before waiting for the
                // owner, otherwise an unbounded number of exact retries could
                // retain one full request each.
                drop(task);
                wait_for_outcome(&mut receiver).await
            }
            Claim::Start {
                execution,
                sender,
                admission_deadline,
                receiver,
            } => {
                let completion = OwnerCompletionGuard::new(
                    self.inner.clone(),
                    key.clone(),
                    execution.clone(),
                    sender,
                );
                let inner = self.inner.clone();
                let owner = async move {
                    run_admission(inner, key, task, execution, admission_deadline, completion)
                        .await;
                };

                // `completion` is already inside the spawned future. If the
                // admission runtime drops the future before its first poll, its
                // Drop path still resolves the registry entry instead of
                // stranding it. Admission stays off the potentially blocked
                // converter runtime so queue deadlines remain responsive.
                drop(
                    self.inner
                        .admission_runtime
                        .spawn(tikv_util::init_task_local(owner)),
                );
                let mut receiver = receiver;
                wait_for_outcome(&mut receiver).await
            }
        }
    }

    /// Stops admission, cooperatively cancels running executions, and waits for
    /// all detached owners up to `grace`.
    pub async fn shutdown(&self, grace: Duration) -> ClassicRestoreShutdownOutcome {
        self.begin_shutdown();
        self.inner.wait_for_owners(grace).await
    }

    /// Synchronously stops admission and requests cancellation for all current
    /// physical owners. This operation is idempotent so process shutdown can
    /// fail closed before constructing the independent timer runtime used for
    /// the bounded asynchronous wait.
    pub(super) fn begin_shutdown(&self) {
        let cancellations = {
            let mut registry = self.inner.registry.lock().unwrap();
            registry.lifecycle = Lifecycle::Draining;
            registry
                .entries
                .values()
                .filter_map(|entry| match entry {
                    RegistryEntry::Running { execution, .. } => {
                        Some(execution.cancellation.clone())
                    }
                    RegistryEntry::Admitting(_)
                    | RegistryEntry::Failed { .. }
                    | RegistryEntry::Cancelled { .. } => None,
                })
                .collect::<Vec<_>>()
        };

        // Closing wakes every owner still queued on `acquire_owned`. Promotion
        // checks the lifecycle under the same mutex as insertion, so no task can
        // become Running after Draining becomes visible.
        self.inner.execution_permits.close();
        for cancellation in cancellations {
            cancellation.cancel();
        }
    }

    /// Verifies that admission is permanently closed and no detached owner can
    /// still access process-owned staging.
    pub(super) fn ensure_quiescent_for_cleanup(&self) -> Result<(), ClassicRestoreServiceError> {
        let registry = self.inner.registry.lock().unwrap();
        if registry.lifecycle == Lifecycle::Draining && registry.active_owners() == 0 {
            Ok(())
        } else {
            Err(ClassicRestoreServiceError::Internal)
        }
    }
}

type TaskSpecHash = [u8; PREPARED_RESULT_SHA256_LENGTH];
type ServiceResult = Result<PublishedPrepareExecution, ClassicRestoreServiceError>;
type SharedOutcome = Arc<ServiceResult>;
type OutcomeSender = watch::Sender<Option<SharedOutcome>>;
type OutcomeReceiver = watch::Receiver<Option<SharedOutcome>>;

#[derive(Clone, Eq, Hash, PartialEq)]
struct ExecutionKey {
    task_key_digest: [u8; PREPARED_RESULT_SHA256_LENGTH],
    prepare_execution_id: u64,
}

impl ExecutionKey {
    fn from_task(task: &ValidatedPrepareTask) -> Result<Self, ClassicRestoreServiceError> {
        let identity = task.identity();
        let restore_id_len = u64::try_from(identity.restore_id().len())
            .map_err(|_| ClassicRestoreServiceError::Internal)?;
        let task_id_len = u64::try_from(identity.task_id().len())
            .map_err(|_| ClassicRestoreServiceError::Internal)?;
        let capacity = EXECUTION_KEY_HASH_DOMAIN
            .len()
            .checked_add(std::mem::size_of::<u64>() * 2)
            .and_then(|size| size.checked_add(identity.restore_id().len()))
            .and_then(|size| size.checked_add(identity.task_id().len()))
            .ok_or(ClassicRestoreServiceError::Internal)?;
        let mut input = Vec::with_capacity(capacity);
        input.extend_from_slice(EXECUTION_KEY_HASH_DOMAIN);
        input.extend_from_slice(&restore_id_len.to_be_bytes());
        input.extend_from_slice(identity.restore_id());
        input.extend_from_slice(&task_id_len.to_be_bytes());
        input.extend_from_slice(identity.task_id());
        let digest =
            file_system::sha256(&input).map_err(|_| ClassicRestoreServiceError::Internal)?;
        let task_key_digest = digest
            .as_slice()
            .try_into()
            .map_err(|_| ClassicRestoreServiceError::Internal)?;
        Ok(Self {
            task_key_digest,
            prepare_execution_id: identity.prepare_execution_id(),
        })
    }
}

struct SharedExecution {
    task_spec_hash: TaskSpecHash,
    result: OutcomeReceiver,
    cancellation: CancellationToken,
}

enum RegistryEntry {
    // `Admitting` is necessary in addition to the durable execution states. If
    // a same-key loser waited only on the global semaphore, the winner could
    // finish and remove its successful Running entry before the loser performed
    // its second lookup, causing a redundant manifest-replay runner invocation.
    Admitting(Arc<SharedExecution>),
    Running {
        execution: Arc<SharedExecution>,
        _permit: OwnedSemaphorePermit,
    },
    Failed {
        task_spec_hash: TaskSpecHash,
        error: ClassicRestoreServiceError,
    },
    Cancelled {
        task_spec_hash: TaskSpecHash,
        error: ClassicRestoreServiceError,
    },
}

impl RegistryEntry {
    fn task_spec_hash(&self) -> &TaskSpecHash {
        match self {
            Self::Admitting(execution) | Self::Running { execution, .. } => {
                &execution.task_spec_hash
            }
            Self::Failed { task_spec_hash, .. } | Self::Cancelled { task_spec_hash, .. } => {
                task_spec_hash
            }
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
struct RegistryState {
    lifecycle: Lifecycle,
    entries: HashMap<ExecutionKey, RegistryEntry>,
    admitting: usize,
    running: usize,
    terminal: usize,
}

impl RegistryState {
    fn active_owners(&self) -> usize {
        self.admitting + self.running
    }

    fn assert_invariants(&self, registry_limit: usize) {
        debug_assert_eq!(
            self.entries.len(),
            self.admitting + self.running + self.terminal
        );
        debug_assert!(self.entries.len() <= registry_limit);
    }
}

struct ServiceInner {
    admission_runtime: Handle,
    worker_runtime: Handle,
    runner: Arc<dyn PrepareTaskRunner>,
    execution_permits: Arc<Semaphore>,
    max_queued_prepares: usize,
    wait_timeout: Duration,
    registry_limit: usize,
    registry: Mutex<RegistryState>,
    owners_drained: Notify,
}

impl ServiceInner {
    fn claim(&self, key: ExecutionKey, task_spec_hash: TaskSpecHash) -> Claim {
        let mut registry = self.registry.lock().unwrap();
        registry.assert_invariants(self.registry_limit);
        if registry.lifecycle == Lifecycle::Draining {
            return Claim::Return(Err(ClassicRestoreServiceError::Busy));
        }

        if let Some(entry) = registry.entries.get(&key) {
            if entry.task_spec_hash() != &task_spec_hash {
                CLASSIC_RESTORE_PREPARE_SINGLEFLIGHT_TOTAL.conflict.inc();
                return Claim::Return(Err(ClassicRestoreServiceError::Conflict));
            }
            return match entry {
                RegistryEntry::Admitting(execution) | RegistryEntry::Running { execution, .. } => {
                    CLASSIC_RESTORE_PREPARE_SINGLEFLIGHT_TOTAL.join.inc();
                    Claim::Wait(execution.result.clone())
                }
                RegistryEntry::Failed { error, .. } | RegistryEntry::Cancelled { error, .. } => {
                    CLASSIC_RESTORE_PREPARE_SINGLEFLIGHT_TOTAL
                        .terminal_replay
                        .inc();
                    Claim::Return(Err(error.clone()))
                }
            };
        }

        // Every active owner reserves room for a potential terminal tombstone.
        // This keeps the configured cap hard even when all running tasks fail at
        // once; successful and pre-execution Busy owners release reservations.
        if registry.entries.len() >= self.registry_limit {
            return Claim::Return(Err(ClassicRestoreServiceError::Busy));
        }

        let (sender, receiver) = watch::channel(None);
        let execution = Arc::new(SharedExecution {
            task_spec_hash,
            result: receiver.clone(),
            cancellation: CancellationToken::new(),
        });

        let admission_deadline = match self.execution_permits.clone().try_acquire_owned() {
            Ok(permit) => {
                registry.entries.insert(
                    key,
                    RegistryEntry::Running {
                        execution: execution.clone(),
                        _permit: permit,
                    },
                );
                increment_phase(&mut registry, OwnerPhase::Running);
                None
            }
            Err(TryAcquireError::NoPermits) => {
                if registry.admitting >= self.max_queued_prepares {
                    return Claim::Return(Err(ClassicRestoreServiceError::Busy));
                }
                let Some(deadline) = tokio::time::Instant::now().checked_add(self.wait_timeout)
                else {
                    return Claim::Return(Err(ClassicRestoreServiceError::Busy));
                };
                registry
                    .entries
                    .insert(key, RegistryEntry::Admitting(execution.clone()));
                increment_phase(&mut registry, OwnerPhase::Admitting);
                Some(deadline)
            }
            Err(TryAcquireError::Closed) => {
                return Claim::Return(Err(ClassicRestoreServiceError::Busy));
            }
        };
        registry.assert_invariants(self.registry_limit);
        CLASSIC_RESTORE_PREPARE_SINGLEFLIGHT_TOTAL.start.inc();
        Claim::Start {
            execution,
            sender,
            admission_deadline,
            receiver,
        }
    }

    fn promote(
        &self,
        key: &ExecutionKey,
        expected: &Arc<SharedExecution>,
        permit: OwnedSemaphorePermit,
    ) -> Result<(), ClassicRestoreServiceError> {
        let mut registry = self.registry.lock().unwrap();
        if registry.lifecycle == Lifecycle::Draining {
            return Err(ClassicRestoreServiceError::Busy);
        }
        let is_expected = matches!(
            registry.entries.get(key),
            Some(RegistryEntry::Admitting(actual)) if Arc::ptr_eq(actual, expected)
        );
        if !is_expected {
            return Err(ClassicRestoreServiceError::Internal);
        }

        let old = registry.entries.insert(
            key.clone(),
            RegistryEntry::Running {
                execution: expected.clone(),
                _permit: permit,
            },
        );
        debug_assert!(matches!(old, Some(RegistryEntry::Admitting(_))));
        decrement_phase(&mut registry, OwnerPhase::Admitting);
        increment_phase(&mut registry, OwnerPhase::Running);
        registry.assert_invariants(self.registry_limit);
        Ok(())
    }

    fn complete(
        &self,
        key: &ExecutionKey,
        expected: &Arc<SharedExecution>,
        sender: &OutcomeSender,
        outcome: OwnerOutcome,
    ) {
        let mut registry = self.registry.lock().unwrap();
        let phase = registry.entries.get(key).and_then(|entry| match entry {
            RegistryEntry::Admitting(actual) if Arc::ptr_eq(actual, expected) => {
                Some(OwnerPhase::Admitting)
            }
            RegistryEntry::Running {
                execution: actual, ..
            } if Arc::ptr_eq(actual, expected) => Some(OwnerPhase::Running),
            RegistryEntry::Admitting(_)
            | RegistryEntry::Running { .. }
            | RegistryEntry::Failed { .. }
            | RegistryEntry::Cancelled { .. } => None,
        });

        let (result, disposition) = normalize_outcome(phase, outcome);
        sender.send_replace(Some(Arc::new(result.clone())));

        if let Some(phase) = phase {
            match disposition {
                CompletionDisposition::Remove => {
                    registry.entries.remove(key);
                    decrement_phase(&mut registry, phase);
                }
                CompletionDisposition::Failed => {
                    registry.entries.insert(
                        key.clone(),
                        RegistryEntry::Failed {
                            task_spec_hash: expected.task_spec_hash,
                            error: result.unwrap_err(),
                        },
                    );
                    decrement_phase(&mut registry, phase);
                    registry.terminal += 1;
                }
                CompletionDisposition::Cancelled => {
                    registry.entries.insert(
                        key.clone(),
                        RegistryEntry::Cancelled {
                            task_spec_hash: expected.task_spec_hash,
                            error: result.unwrap_err(),
                        },
                    );
                    decrement_phase(&mut registry, phase);
                    registry.terminal += 1;
                }
            }
        }

        registry.assert_invariants(self.registry_limit);
        let drained = registry.active_owners() == 0;
        drop(registry);
        if drained {
            self.owners_drained.notify_waiters();
        }
    }

    fn is_drained(&self) -> bool {
        self.registry.lock().unwrap().active_owners() == 0
    }

    async fn wait_for_owners(&self, grace: Duration) -> ClassicRestoreShutdownOutcome {
        let start = tokio::time::Instant::now();
        loop {
            // `Notified` records the `notify_waiters` generation at creation,
            // closing the check-then-wait race with the final owner.
            let notified = self.owners_drained.notified();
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

enum Claim {
    Return(ServiceResult),
    Wait(OutcomeReceiver),
    Start {
        execution: Arc<SharedExecution>,
        sender: OutcomeSender,
        admission_deadline: Option<tokio::time::Instant>,
        receiver: OutcomeReceiver,
    },
}

#[derive(Clone, Copy)]
enum OwnerPhase {
    Admitting,
    Running,
}

enum OwnerOutcome {
    NotStarted(ClassicRestoreServiceError),
    Executed(Result<PublishedPrepareExecution, PrepareExecutionError>),
    Internal,
}

#[derive(Clone, Copy)]
enum CompletionDisposition {
    Remove,
    Failed,
    Cancelled,
}

fn normalize_outcome(
    phase: Option<OwnerPhase>,
    outcome: OwnerOutcome,
) -> (ServiceResult, CompletionDisposition) {
    match (phase, outcome) {
        (Some(OwnerPhase::Admitting), OwnerOutcome::NotStarted(error)) => {
            let disposition = if matches!(error, ClassicRestoreServiceError::Busy) {
                CompletionDisposition::Remove
            } else {
                CompletionDisposition::Failed
            };
            (Err(error), disposition)
        }
        (Some(OwnerPhase::Running), OwnerOutcome::Executed(Ok(result))) => {
            (Ok(result), CompletionDisposition::Remove)
        }
        (Some(OwnerPhase::Running), OwnerOutcome::Executed(Err(error))) => {
            let disposition = if matches!(error, PrepareExecutionError::Cancelled) {
                CompletionDisposition::Cancelled
            } else {
                CompletionDisposition::Failed
            };
            (
                Err(ClassicRestoreServiceError::Pipeline(error)),
                disposition,
            )
        }
        // A panic or phase mismatch is terminal and fail-closed: the service can
        // no longer prove whether the owner crossed an external side-effect
        // boundary before it stopped.
        (Some(_), OwnerOutcome::Internal)
        | (Some(OwnerPhase::Admitting), OwnerOutcome::Executed(_))
        | (Some(OwnerPhase::Running), OwnerOutcome::NotStarted(_))
        | (None, _) => (
            Err(ClassicRestoreServiceError::Internal),
            CompletionDisposition::Failed,
        ),
    }
}

fn decrement_phase(registry: &mut RegistryState, phase: OwnerPhase) {
    match phase_metric(phase) {
        PhaseMetric::WaitingAdmission => {
            registry.admitting -= 1;
            CLASSIC_RESTORE_PREPARE_WAITING_ADMISSIONS.dec();
        }
        PhaseMetric::RunningExecution => {
            registry.running -= 1;
            CLASSIC_RESTORE_PREPARE_RUNNING_EXECUTIONS.dec();
        }
    }
}

fn increment_phase(registry: &mut RegistryState, phase: OwnerPhase) {
    match phase_metric(phase) {
        PhaseMetric::WaitingAdmission => {
            registry.admitting += 1;
            CLASSIC_RESTORE_PREPARE_WAITING_ADMISSIONS.inc();
        }
        PhaseMetric::RunningExecution => {
            registry.running += 1;
            CLASSIC_RESTORE_PREPARE_RUNNING_EXECUTIONS.inc();
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PhaseMetric {
    WaitingAdmission,
    RunningExecution,
}

fn phase_metric(phase: OwnerPhase) -> PhaseMetric {
    match phase {
        OwnerPhase::Admitting => PhaseMetric::WaitingAdmission,
        OwnerPhase::Running => PhaseMetric::RunningExecution,
    }
}

async fn run_admission(
    inner: Arc<ServiceInner>,
    key: ExecutionKey,
    task: ValidatedPrepareTask,
    execution: Arc<SharedExecution>,
    admission_deadline: Option<tokio::time::Instant>,
    completion: OwnerCompletionGuard,
) {
    if let Some(deadline) = admission_deadline {
        // `timeout_at` polls the inner future first. Without this explicit
        // check, a permit that became available after the deadline but before
        // this owner was first polled would still start external side effects.
        if tokio::time::Instant::now() >= deadline {
            completion.complete(OwnerOutcome::NotStarted(ClassicRestoreServiceError::Busy));
            return;
        }
        let permit = match tokio::time::timeout_at(
            deadline,
            inner.execution_permits.clone().acquire_owned(),
        )
        .await
        {
            Ok(Ok(permit)) => permit,
            Ok(Err(_)) | Err(_) => {
                completion.complete(OwnerOutcome::NotStarted(ClassicRestoreServiceError::Busy));
                return;
            }
        };
        if let Err(error) = inner.promote(&key, &execution, permit) {
            completion.complete(OwnerOutcome::NotStarted(error));
            return;
        }
    }

    let runner = inner.runner.clone();
    let cancellation = execution.cancellation.clone();
    let worker = async move {
        let outcome = std::panic::AssertUnwindSafe(runner.run(task, cancellation))
            .catch_unwind()
            .await
            .map(OwnerOutcome::Executed)
            .unwrap_or(OwnerOutcome::Internal);
        completion.complete(outcome);
    };

    // From this point the worker future owns completion. Dropping the
    // admission runtime cannot make the registry appear quiescent while the
    // detached execution still uses importer staging.
    drop(
        inner
            .worker_runtime
            .spawn(tikv_util::init_task_local(worker)),
    );
}

async fn wait_for_outcome(receiver: &mut OutcomeReceiver) -> ServiceResult {
    loop {
        if let Some(outcome) = receiver.borrow().clone() {
            return outcome.as_ref().clone();
        }
        if receiver.changed().await.is_err() {
            return Err(ClassicRestoreServiceError::Internal);
        }
    }
}

struct OwnerCompletionGuard {
    inner: Arc<ServiceInner>,
    key: ExecutionKey,
    execution: Arc<SharedExecution>,
    sender: OutcomeSender,
    completed: bool,
}

impl OwnerCompletionGuard {
    fn new(
        inner: Arc<ServiceInner>,
        key: ExecutionKey,
        execution: Arc<SharedExecution>,
        sender: OutcomeSender,
    ) -> Self {
        Self {
            inner,
            key,
            execution,
            sender,
            completed: false,
        }
    }

    fn complete(mut self, outcome: OwnerOutcome) {
        self.completed = true;
        self.inner
            .complete(&self.key, &self.execution, &self.sender, outcome);
    }
}

impl Drop for OwnerCompletionGuard {
    fn drop(&mut self) {
        if !self.completed {
            self.completed = true;
            self.inner.complete(
                &self.key,
                &self.execution,
                &self.sender,
                OwnerOutcome::Internal,
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use engine_traits::CF_WRITE;
    use kvproto::{
        brpb::{S3, StorageBackend},
        classic_restorepb as wire,
        import_sstpb::{Range, RewriteRule},
        kvrpcpb::ApiVersion,
        metapb::RegionEpoch,
    };
    use protobuf::Message;

    use super::*;
    use crate::classic_restore::{SourceBackendCapability, decode_prepare_task_request};

    const CLUSTER_ID: u64 = 42;

    struct BlockingRunner {
        calls: AtomicUsize,
        calls_changed: Notify,
        release: Semaphore,
        observe_cancellation: bool,
    }

    impl BlockingRunner {
        fn new(observe_cancellation: bool) -> Self {
            Self {
                calls: AtomicUsize::new(0),
                calls_changed: Notify::new(),
                release: Semaphore::new(0),
                observe_cancellation,
            }
        }

        async fn wait_for_calls(&self, expected: usize) {
            loop {
                let notified = self.calls_changed.notified();
                if self.calls.load(Ordering::SeqCst) >= expected {
                    return;
                }
                notified.await;
            }
        }

        fn call_count(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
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
        ) -> Result<PublishedPrepareExecution, PrepareExecutionError> {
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

    struct PanicRunner {
        calls: AtomicUsize,
    }

    #[async_trait]
    impl PrepareTaskRunner for PanicRunner {
        fn preflight(&self, _task: &ValidatedPrepareTask) -> Result<(), PrepareExecutionError> {
            Ok(())
        }

        async fn run(
            &self,
            _task: ValidatedPrepareTask,
            _cancellation: CancellationToken,
        ) -> Result<PublishedPrepareExecution, PrepareExecutionError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            panic!("test runner panic");
        }
    }

    struct PanicPreflightRunner {
        preflight_calls: AtomicUsize,
        run_calls: AtomicUsize,
    }

    #[async_trait]
    impl PrepareTaskRunner for PanicPreflightRunner {
        fn preflight(&self, _task: &ValidatedPrepareTask) -> Result<(), PrepareExecutionError> {
            self.preflight_calls.fetch_add(1, Ordering::SeqCst);
            panic!("test preflight panic");
        }

        async fn run(
            &self,
            _task: ValidatedPrepareTask,
            _cancellation: CancellationToken,
        ) -> Result<PublishedPrepareExecution, PrepareExecutionError> {
            self.run_calls.fetch_add(1, Ordering::SeqCst);
            Err(PrepareExecutionError::SourceOrBuild {
                operation: "run invoked after preflight panic",
            })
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
        ClassicRestoreService::new(config, Handle::current(), Handle::current(), runner).unwrap()
    }

    fn spawn_prepare(
        service: ClassicRestoreService,
        task: ValidatedPrepareTask,
    ) -> tokio::task::JoinHandle<ServiceResult> {
        tokio::spawn(async move { service.prepare(task).await })
    }

    fn s3_backend(runtime_credentials: bool) -> StorageBackend {
        let mut s3 = S3::new();
        s3.set_endpoint("https://s3.example.test".to_owned());
        s3.set_region("test-1".to_owned());
        s3.set_bucket("backup-bucket".to_owned());
        s3.set_prefix("restore/source".to_owned());
        s3.set_force_path_style(true);
        s3.set_provider("aws".to_owned());
        if runtime_credentials {
            s3.set_access_key("temporary-access".to_owned());
            s3.set_secret_access_key("temporary-secret".to_owned());
            s3.set_session_token("temporary-session".to_owned());
        }
        let mut backend = StorageBackend::new();
        backend.set_s3(s3);
        backend
    }

    fn task(
        restore_id: &[u8],
        task_id: &[u8],
        execution_id: u64,
        spec_variant: u64,
    ) -> ValidatedPrepareTask {
        let mut epoch = RegionEpoch::new();
        epoch.set_conf_ver(7);
        epoch.set_version(9);

        let mut range = Range::new();
        range.set_start(b"new/a".to_vec());
        range.set_end(b"new/z".to_vec());
        let mut rewrite = RewriteRule::new();
        rewrite.set_old_key_prefix(b"old/".to_vec());
        rewrite.set_new_key_prefix(b"new/".to_vec());
        rewrite.set_new_timestamp(99);
        let mut source = wire::SourceSstV1::new();
        source.set_name("data/write.sst".to_owned());
        source.set_length(100 + spec_variant);
        source.set_cf_name(CF_WRITE.to_owned());
        source.set_range(range);
        source.set_rewrite_rule(rewrite);

        let mut spec = wire::ClassicRestoreTaskSpecV1::new();
        spec.set_restore_id(restore_id.to_vec());
        spec.set_task_id(task_id.to_vec());
        spec.set_target_cluster_id(CLUSTER_ID);
        spec.set_region_id(81);
        spec.set_region_epoch(epoch);
        spec.set_api_version(ApiVersion::V1);
        spec.set_source_backend_binding(s3_backend(false));
        spec.mut_source_ssts().push(source);

        let mut runtime = wire::RuntimeAccessV1::new();
        runtime.set_storage_backend(s3_backend(true));
        let mut request = wire::PrepareTaskRequestV1::new();
        request.set_prepare_execution_id(execution_id);
        request.set_task_spec(spec.write_to_bytes().unwrap());
        request.set_runtime_access(runtime);
        decode_prepare_task_request(
            &request.write_to_bytes().unwrap(),
            SourceBackendCapability::production(),
        )
        .unwrap()
    }

    fn assert_busy(result: ServiceResult) {
        assert!(matches!(result, Err(ClassicRestoreServiceError::Busy)));
    }

    fn assert_conflict(result: ServiceResult) {
        assert!(matches!(result, Err(ClassicRestoreServiceError::Conflict)));
    }

    fn assert_source_failure(result: ServiceResult) {
        assert!(matches!(
            result,
            Err(ClassicRestoreServiceError::Pipeline(
                PrepareExecutionError::SourceOrBuild { .. }
            ))
        ));
    }

    fn assert_internal(result: ServiceResult) {
        assert!(matches!(result, Err(ClassicRestoreServiceError::Internal)));
    }

    async fn wait_for_admitting(service: &ClassicRestoreService, expected: usize) {
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if service.inner.registry.lock().unwrap().admitting == expected {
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
        config.staging_dir = "/tmp/./unsafe".to_owned();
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
        config.terminal_tombstone_limit = 0;
        config.validate().unwrap_err();

        let mut config = test_config();
        config.test_only_allow_unauthenticated_http = false;
        config.validate().unwrap_err();
    }

    #[test]
    fn test_execution_key_is_fixed_size_and_domain_separates_ids() {
        let first = ExecutionKey::from_task(&task(b"a", b"bc", 1, 0)).unwrap();
        let second = ExecutionKey::from_task(&task(b"ab", b"c", 1, 0)).unwrap();
        let other_execution = ExecutionKey::from_task(&task(b"a", b"bc", 2, 0)).unwrap();

        assert!(first != second);
        assert!(first != other_execution);
        assert!(std::mem::size_of::<ExecutionKey>() <= 64);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_exact_requests_join_one_owner() {
        let runner = Arc::new(BlockingRunner::new(false));
        let service = service(&test_config(), runner.clone());
        let first = spawn_prepare(service.clone(), task(b"r", b"t", 1, 0));
        runner.wait_for_calls(1).await;
        let second = spawn_prepare(service.clone(), task(b"r", b"t", 1, 0));
        tokio::task::yield_now().await;
        assert_eq!(runner.call_count(), 1);

        runner.release(1);
        assert_source_failure(first.await.unwrap());
        assert_source_failure(second.await.unwrap());
        assert_eq!(runner.call_count(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_waiter_drop_does_not_cancel_owner() {
        let runner = Arc::new(BlockingRunner::new(false));
        let service = service(&test_config(), runner.clone());
        let first = spawn_prepare(service.clone(), task(b"r", b"t", 2, 0));
        runner.wait_for_calls(1).await;
        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());

        let replacement = spawn_prepare(service.clone(), task(b"r", b"t", 2, 0));
        tokio::task::yield_now().await;
        assert_eq!(runner.call_count(), 1);
        runner.release(1);
        assert_source_failure(replacement.await.unwrap());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_runner_panic_resolves_waiters_and_leaves_terminal_tombstone() {
        let runner = Arc::new(PanicRunner {
            calls: AtomicUsize::new(0),
        });
        let service = ClassicRestoreService::new(
            &test_config(),
            Handle::current(),
            Handle::current(),
            runner.clone(),
        )
        .unwrap();

        assert_internal(service.prepare(task(b"r", b"panic", 13, 0)).await);
        assert_internal(service.prepare(task(b"r", b"panic", 13, 0)).await);
        assert_eq!(runner.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_preflight_panic_returns_internal_without_starting_execution() {
        let runner = Arc::new(PanicPreflightRunner {
            preflight_calls: AtomicUsize::new(0),
            run_calls: AtomicUsize::new(0),
        });
        let service = ClassicRestoreService::new(
            &test_config(),
            Handle::current(),
            Handle::current(),
            runner.clone(),
        )
        .unwrap();

        assert_internal(service.prepare(task(b"r", b"preflight-panic", 14, 0)).await);
        assert_eq!(runner.preflight_calls.load(Ordering::SeqCst), 1);
        assert_eq!(runner.run_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_stopped_worker_runtime_resolves_owner_as_internal() {
        let runner = Arc::new(BlockingRunner::new(false));
        let worker_runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let service = ClassicRestoreService::new(
            &test_config(),
            Handle::current(),
            worker_runtime.handle().clone(),
            runner.clone(),
        )
        .unwrap();
        worker_runtime.shutdown_background();

        let result = tokio::time::timeout(
            Duration::from_secs(1),
            service.prepare(task(b"r", b"stopped-runtime", 14, 0)),
        )
        .await
        .unwrap();
        assert_internal(result);
        assert_eq!(runner.call_count(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_stopping_admission_runtime_does_not_complete_running_owner() {
        let runner = Arc::new(BlockingRunner::new(false));
        let admission_runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let service = ClassicRestoreService::new(
            &test_config(),
            admission_runtime.handle().clone(),
            Handle::current(),
            runner.clone(),
        )
        .unwrap();
        let first = spawn_prepare(service.clone(), task(b"r", b"admission-stop", 16, 0));
        runner.wait_for_calls(1).await;

        admission_runtime.shutdown_background();
        let mut joiner = spawn_prepare(service.clone(), task(b"r", b"admission-stop", 16, 0));
        tokio::time::timeout(Duration::from_millis(20), &mut joiner)
            .await
            .unwrap_err();

        runner.release(1);
        assert_source_failure(first.await.unwrap());
        assert_source_failure(joiner.await.unwrap());
        assert_eq!(runner.call_count(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_same_execution_different_hash_conflicts() {
        let runner = Arc::new(BlockingRunner::new(false));
        let service = service(&test_config(), runner.clone());
        let owner = spawn_prepare(service.clone(), task(b"r", b"t", 3, 0));
        runner.wait_for_calls(1).await;

        assert_conflict(service.prepare(task(b"r", b"t", 3, 1)).await);
        assert_eq!(runner.call_count(), 1);
        runner.release(1);
        assert_source_failure(owner.await.unwrap());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_admitting_singleflight_queue_full_and_timeout_are_effect_free() {
        let runner = Arc::new(BlockingRunner::new(false));
        let mut config = test_config();
        config.max_concurrent_prepares = 1;
        config.max_queued_prepares = 1;
        config.wait_timeout = ReadableDuration::millis(30);
        let service = service(&config, runner.clone());

        let active = spawn_prepare(service.clone(), task(b"r", b"active", 4, 0));
        runner.wait_for_calls(1).await;
        let queued = spawn_prepare(service.clone(), task(b"r", b"queued", 5, 0));
        wait_for_admitting(&service, 1).await;
        let queued_joiner = spawn_prepare(service.clone(), task(b"r", b"queued", 5, 0));

        assert_busy(service.prepare(task(b"r", b"full", 6, 0)).await);
        assert_busy(queued.await.unwrap());
        assert_busy(queued_joiner.await.unwrap());
        assert_eq!(runner.call_count(), 1);

        runner.release(1);
        assert_source_failure(active.await.unwrap());
        let retry = spawn_prepare(service.clone(), task(b"r", b"queued", 5, 0));
        runner.wait_for_calls(2).await;
        runner.release(1);
        assert_source_failure(retry.await.unwrap());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_queue_deadline_starts_when_claimed_before_owner_first_poll() {
        let runner = Arc::new(BlockingRunner::new(false));
        let mut config = test_config();
        config.max_concurrent_prepares = 1;
        config.wait_timeout = ReadableDuration::millis(20);
        let worker_runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let service = ClassicRestoreService::new(
            &config,
            Handle::current(),
            worker_runtime.handle().clone(),
            runner.clone(),
        )
        .unwrap();
        let held_permit = service
            .inner
            .execution_permits
            .clone()
            .try_acquire_owned()
            .unwrap();

        let queued = spawn_prepare(service.clone(), task(b"r", b"delayed-poll", 15, 0));
        wait_for_admitting(&service, 1).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(held_permit);

        let result = tokio::time::timeout(Duration::from_secs(1), queued)
            .await
            .unwrap()
            .unwrap();
        assert_busy(result);
        worker_runtime.shutdown_background();
        assert_eq!(runner.call_count(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_terminal_replay_and_capacity_are_fail_closed() {
        let runner = Arc::new(BlockingRunner::new(false));
        let mut config = test_config();
        config.terminal_tombstone_limit = 1;
        let service = service(&config, runner.clone());

        let owner = spawn_prepare(service.clone(), task(b"r", b"t", 7, 0));
        runner.wait_for_calls(1).await;
        assert_busy(service.prepare(task(b"r", b"other", 8, 0)).await);
        runner.release(1);
        assert_source_failure(owner.await.unwrap());

        assert_source_failure(service.prepare(task(b"r", b"t", 7, 0)).await);
        assert_conflict(service.prepare(task(b"r", b"t", 7, 1)).await);
        assert_busy(service.prepare(task(b"r", b"other", 8, 0)).await);
        assert_eq!(runner.call_count(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_shutdown_cancels_running_and_wakes_admitting_owner() {
        let runner = Arc::new(BlockingRunner::new(true));
        let mut config = test_config();
        config.max_concurrent_prepares = 1;
        let service = service(&config, runner.clone());
        let running = spawn_prepare(service.clone(), task(b"r", b"running", 9, 0));
        runner.wait_for_calls(1).await;
        let admitting = spawn_prepare(service.clone(), task(b"r", b"admitting", 10, 0));
        wait_for_admitting(&service, 1).await;
        service.ensure_quiescent_for_cleanup().unwrap_err();
        service.begin_shutdown();
        assert_busy(service.prepare(task(b"r", b"new", 11, 0)).await);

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
        assert_busy(admitting.await.unwrap());
        service.ensure_quiescent_for_cleanup().unwrap();
        assert_busy(service.prepare(task(b"r", b"new", 11, 0)).await);
    }

    #[test]
    fn test_registry_phases_map_to_one_process_gauge() {
        assert_eq!(
            phase_metric(OwnerPhase::Admitting),
            PhaseMetric::WaitingAdmission
        );
        assert_eq!(
            phase_metric(OwnerPhase::Running),
            PhaseMetric::RunningExecution
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_shutdown_wait_is_bounded_when_runner_ignores_cancellation() {
        let runner = Arc::new(BlockingRunner::new(false));
        let service = service(&test_config(), runner.clone());
        let running = spawn_prepare(service.clone(), task(b"r", b"running", 12, 0));
        runner.wait_for_calls(1).await;

        assert_eq!(
            service.shutdown(Duration::from_millis(10)).await,
            ClassicRestoreShutdownOutcome::TimedOut
        );
        service.ensure_quiescent_for_cleanup().unwrap_err();
        runner.release(1);
        assert_source_failure(running.await.unwrap());
    }
}
