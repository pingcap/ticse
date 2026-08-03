// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cmp,
    collections::{HashMap, HashSet},
    convert::TryFrom,
    env,
    ffi::OsStr,
    sync::{
        Arc,
        atomic::{AtomicU8, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use api_version::KvFormat;
use concurrency_manager::{KeyHandleGuard, LockTable};
use futures::{
    channel::oneshot,
    future::{Either, select, try_join_all},
};
use futures_timer::Delay;
use kvproto::kvrpcpb::{
    ApiVersion, AssertionLevel, PrewriteRequestPessimisticAction::SkipPessimisticCheck,
};
use parking_lot::Mutex;
use pd_client::PdClient;
use raftstore::coprocessor::RegionInfoProvider;
use rfstore::store::table_group::{
    AdmissionDecision, CapacityDelta, LocalTransactionRegionGuard, RegistryError, TableGroupPhase,
    TableGroupRegistry,
};
use txn_types::{Key, TimeStamp, Value};

use super::{
    BeginRequest, CapacityEvidence, CapacityFailure, CommitResult, ConfigurationError, Error,
    EvidenceSnapshot, LeaseBudget, LeaseGrant, LimitKind, LocalTableGroupIdentity,
    LocalTransaction, LocalTransactionApi, MeasurementEpoch, PessimisticLockBatchResult,
    PessimisticLockIntent, PessimisticLockRequest, PessimisticLockValidation, PinMismatch,
    PostApplyPinStatus, RegionPin, Result, RuntimeState, Savepoint, ShutdownReport,
    TransactionMode, TransactionOperation, TransactionState,
    journal::{
        FrozenMutations, JournalLookup, MutationJournal, PessimisticLockObligations,
        project_pessimistic_lock_capacity,
    },
    lease::LeaseManager,
    metrics::{
        LOCAL_TXN_CALLBACK_TOTAL, LOCAL_TXN_COMMIT_TOTAL, LOCAL_TXN_DURATION_SECONDS,
        LOCAL_TXN_OPERATION_TOTAL, LOCAL_TXN_PATH_TOTAL, LOCAL_TXN_STATE_TOTAL,
        LOCAL_TXN_STORAGE_ERROR_TOTAL_VEC,
    },
    pin::{TransactionPin, create_catalog_transition_pin, create_region_pin},
};
use crate::storage::{
    PessimisticLockKeyResult, PessimisticLockResults, PrewriteResult, Storage, StorageCallbackType,
    config::LocalTransactionConfig,
    kv::Engine,
    lock_manager::{LockManager, WaitTimeout},
    txn::commands::{
        AcquirePessimisticLock, Command, PessimisticRollback, Prewrite, PrewritePessimistic,
        Rollback, TypedCommand,
    },
};

const SHUTDOWN_POLL_INTERVAL: Duration = Duration::from_millis(1);
const SNAPSHOT_LOCK_RETRY_INTERVAL: Duration = Duration::from_millis(1);
const MAX_PESSIMISTIC_LOCK_MILLIS: u64 = 24 * 60 * 60 * 1_000;
const DEFAULT_LOCAL_TRANSACTION_LOCK_TTL_MILLIS: u64 = 3_000;
const PROTOTYPE_LOCAL_LOCK_OWNERSHIP_ENV: &str = "TG_M1_PROTOTYPE_LOCAL_LOCK_OWNERSHIP";

fn prototype_local_lock_ownership_enabled(value: Option<&OsStr>) -> bool {
    value == Some(OsStr::new("1"))
}

#[derive(Clone, Copy)]
#[repr(u8)]
enum EvidenceOperation {
    Begin,
    Get,
    Scan,
    PessimisticLock,
    Mutate,
    Savepoint,
    Commit,
    Rollback,
}

struct Evidence {
    transactions_begun: AtomicU64,
    transactions_committed: AtomicU64,
    transactions_rolled_back: AtomicU64,
    one_pc_commits: AtomicU64,
    two_pc_commits: AtomicU64,
    participant_total: AtomicU64,
    non_raft_internal_rpcs: AtomicU64,
    errors: AtomicU64,
    sample_count: AtomicUsize,
    samples: Box<[AtomicU64]>,
}

impl Evidence {
    fn new(sample_limit: usize) -> Self {
        Self {
            transactions_begun: AtomicU64::new(0),
            transactions_committed: AtomicU64::new(0),
            transactions_rolled_back: AtomicU64::new(0),
            one_pc_commits: AtomicU64::new(0),
            two_pc_commits: AtomicU64::new(0),
            participant_total: AtomicU64::new(0),
            non_raft_internal_rpcs: AtomicU64::new(0),
            errors: AtomicU64::new(0),
            sample_count: AtomicUsize::new(0),
            samples: (0..sample_limit)
                .map(|_| AtomicU64::new(0))
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        }
    }

    fn reset(&self) {
        self.transactions_begun.store(0, Ordering::Relaxed);
        self.transactions_committed.store(0, Ordering::Relaxed);
        self.transactions_rolled_back.store(0, Ordering::Relaxed);
        self.one_pc_commits.store(0, Ordering::Relaxed);
        self.two_pc_commits.store(0, Ordering::Relaxed);
        self.participant_total.store(0, Ordering::Relaxed);
        self.non_raft_internal_rpcs.store(0, Ordering::Relaxed);
        self.errors.store(0, Ordering::Relaxed);
        self.sample_count.store(0, Ordering::Release);
    }

    fn record_begin(&self, elapsed: Duration) {
        saturating_increment(&self.transactions_begun);
        self.record_sample(EvidenceOperation::Begin, elapsed);
    }

    fn record_commit(&self, result: CommitResult, elapsed: Duration) {
        saturating_increment(&self.transactions_committed);
        if result.used_one_pc() {
            saturating_increment(&self.one_pc_commits);
        }
        let participants = u64::from(result.participant_count());
        let _ =
            self.participant_total
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
                    Some(value.saturating_add(participants))
                });
        self.record_sample(EvidenceOperation::Commit, elapsed);
    }

    fn record_rollback(&self, elapsed: Duration) {
        saturating_increment(&self.transactions_rolled_back);
        self.record_sample(EvidenceOperation::Rollback, elapsed);
    }

    fn record_error(&self) {
        saturating_increment(&self.errors);
    }

    fn record_sample(&self, operation: EvidenceOperation, elapsed: Duration) {
        if self.samples.is_empty() {
            return;
        }
        if let Ok(index) =
            self.sample_count
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |count| {
                    (count < self.samples.len()).then_some(count + 1)
                })
        {
            let operation = u64::from(operation as u8) << 56;
            let elapsed = duration_nanos(elapsed).min((1_u64 << 56) - 1);
            self.samples[index].store(operation | elapsed, Ordering::Release);
        }
    }

    fn snapshot(
        &self,
        measurement_generation: u64,
        measurement_valid: bool,
        lease_refills: u64,
    ) -> EvidenceSnapshot {
        EvidenceSnapshot {
            measurement_generation,
            measurement_valid,
            transactions_begun: self.transactions_begun.load(Ordering::Relaxed),
            transactions_committed: self.transactions_committed.load(Ordering::Relaxed),
            transactions_rolled_back: self.transactions_rolled_back.load(Ordering::Relaxed),
            one_pc_commits: self.one_pc_commits.load(Ordering::Relaxed),
            two_pc_commits: self.two_pc_commits.load(Ordering::Relaxed),
            participant_total: self.participant_total.load(Ordering::Relaxed),
            non_raft_internal_rpcs: self.non_raft_internal_rpcs.load(Ordering::Relaxed),
            lease_refills,
            errors: self.errors.load(Ordering::Relaxed),
            retained_samples: self.sample_count.load(Ordering::Acquire),
        }
    }
}

struct CallbackAccounting {
    classified_remaining: bool,
}

struct RuntimeControl {
    state: AtomicU8,
    lifecycle: Mutex<()>,
    callback_accounting: Mutex<CallbackAccounting>,
    measurement_transition: AtomicU8,
    active_transactions: AtomicUsize,
    active_operations: AtomicUsize,
    pending_callbacks: AtomicUsize,
    drained_callbacks: AtomicUsize,
    undetermined_callbacks: AtomicUsize,
    max_concurrent_transactions: usize,
    max_pending_callbacks: usize,
    evidence: Evidence,
}

impl RuntimeControl {
    fn new(config: &LocalTransactionConfig) -> Arc<Self> {
        let sample_limit = if config.measurement_enabled {
            config.max_evidence_samples
        } else {
            0
        };
        Arc::new(Self {
            state: AtomicU8::new(RuntimeState::Starting as u8),
            lifecycle: Mutex::new(()),
            callback_accounting: Mutex::new(CallbackAccounting {
                classified_remaining: false,
            }),
            measurement_transition: AtomicU8::new(0),
            active_transactions: AtomicUsize::new(0),
            active_operations: AtomicUsize::new(0),
            pending_callbacks: AtomicUsize::new(0),
            drained_callbacks: AtomicUsize::new(0),
            undetermined_callbacks: AtomicUsize::new(0),
            max_concurrent_transactions: config.max_concurrent_transactions,
            max_pending_callbacks: config.max_pending_callbacks,
            evidence: Evidence::new(sample_limit),
        })
    }

    fn state(&self) -> RuntimeState {
        RuntimeState::from_u8(self.state.load(Ordering::Acquire))
    }

    fn ensure_running(&self) -> Result<()> {
        match self.state() {
            RuntimeState::Running => Ok(()),
            RuntimeState::ShuttingDown | RuntimeState::Stopped => Err(Error::ShuttingDown),
            RuntimeState::Disabled => Err(Error::Disabled),
            state @ RuntimeState::Starting => Err(Error::NotReady { state }),
        }
    }

    fn acquire_operation(self: &Arc<Self>) -> Result<ActiveOperationGuard> {
        if self.measurement_transition.load(Ordering::Acquire) != 0 {
            return Err(Error::MeasurementActive);
        }
        self.ensure_running()?;
        self.active_operations
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |active| {
                (active < self.max_concurrent_transactions).then_some(active + 1)
            })
            .map_err(|active| Error::LimitExceeded {
                limit: LimitKind::ConcurrentOperations,
                actual: usize_to_u64(active.saturating_add(1)),
                maximum: usize_to_u64(self.max_concurrent_transactions),
            })?;
        if self.measurement_transition.load(Ordering::Acquire) != 0 {
            self.active_operations.fetch_sub(1, Ordering::Release);
            return Err(Error::MeasurementActive);
        }
        if let Err(error) = self.ensure_running() {
            self.active_operations.fetch_sub(1, Ordering::Release);
            return Err(error);
        }
        Ok(ActiveOperationGuard {
            control: self.clone(),
        })
    }

    fn acquire_transaction(self: &Arc<Self>) -> Result<ActiveTransactionGuard> {
        self.ensure_running()?;
        self.active_transactions
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |active| {
                (active < self.max_concurrent_transactions).then_some(active + 1)
            })
            .map_err(|active| Error::LimitExceeded {
                limit: LimitKind::ConcurrentTransactions,
                actual: usize_to_u64(active.saturating_add(1)),
                maximum: usize_to_u64(self.max_concurrent_transactions),
            })?;
        if let Err(error) = self.ensure_running() {
            self.active_transactions.fetch_sub(1, Ordering::Release);
            return Err(error);
        }
        Ok(ActiveTransactionGuard {
            control: self.clone(),
        })
    }

    fn register_callback(self: &Arc<Self>) -> Result<SubmittedCallback> {
        self.register_callback_with_shutdown(false)
    }

    fn register_cleanup_callback(self: &Arc<Self>) -> Result<SubmittedCallback> {
        self.register_callback_with_shutdown(true)
    }

    fn register_callback_with_shutdown(
        self: &Arc<Self>,
        allow_during_shutdown: bool,
    ) -> Result<SubmittedCallback> {
        let _lifecycle = self.lifecycle.lock();
        match self.state() {
            RuntimeState::Running => {}
            RuntimeState::ShuttingDown if allow_during_shutdown => {}
            RuntimeState::ShuttingDown | RuntimeState::Stopped => return Err(Error::ShuttingDown),
            RuntimeState::Disabled => return Err(Error::Disabled),
            state @ RuntimeState::Starting => return Err(Error::NotReady { state }),
        }
        let _accounting = self.callback_accounting.lock();
        self.pending_callbacks
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |pending| {
                (pending < self.max_pending_callbacks).then_some(pending + 1)
            })
            .map_err(|pending| Error::LimitExceeded {
                limit: LimitKind::PendingCallbacks,
                actual: usize_to_u64(pending.saturating_add(1)),
                maximum: usize_to_u64(self.max_pending_callbacks),
            })?;
        Ok(SubmittedCallback {
            control: self.clone(),
            resolved: false,
        })
    }

    fn complete_callback(&self, undetermined: bool) {
        let accounting = self.callback_accounting.lock();
        let previous = self.pending_callbacks.fetch_sub(1, Ordering::AcqRel);
        debug_assert!(previous > 0);
        if !accounting.classified_remaining {
            if undetermined {
                saturating_increment_usize(&self.undetermined_callbacks);
            } else {
                saturating_increment_usize(&self.drained_callbacks);
            }
        }
    }

    fn unregister_callback(&self) {
        let accounting = self.callback_accounting.lock();
        let previous = self.pending_callbacks.fetch_sub(1, Ordering::AcqRel);
        debug_assert!(previous > 0);
        if accounting.classified_remaining {
            let _ = self.undetermined_callbacks.fetch_update(
                Ordering::AcqRel,
                Ordering::Acquire,
                |count| Some(count.saturating_sub(1)),
            );
        }
    }

    fn begin_shutdown(&self) -> bool {
        let _lifecycle = self.lifecycle.lock();
        match self.state() {
            RuntimeState::Starting | RuntimeState::Running => {
                self.state
                    .store(RuntimeState::ShuttingDown as u8, Ordering::Release);
                true
            }
            RuntimeState::ShuttingDown => true,
            RuntimeState::Stopped | RuntimeState::Disabled => false,
        }
    }

    fn classify_pending_callbacks(&self) {
        let mut accounting = self.callback_accounting.lock();
        if accounting.classified_remaining {
            return;
        }
        let pending = self.pending_callbacks.load(Ordering::Acquire);
        saturating_add_usize(&self.undetermined_callbacks, pending);
        accounting.classified_remaining = true;
    }

    fn finish_shutdown(&self) {
        let _lifecycle = self.lifecycle.lock();
        self.state
            .store(RuntimeState::Stopped as u8, Ordering::Release);
    }

    fn begin_measurement_transition(&self) -> Result<MeasurementTransitionGuard<'_>> {
        self.measurement_transition
            .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| Error::MeasurementActive)?;
        Ok(MeasurementTransitionGuard { control: self })
    }

    fn shutdown_report(&self) -> ShutdownReport {
        ShutdownReport {
            drained_callbacks: self.drained_callbacks.load(Ordering::Acquire),
            undetermined_callbacks: self.undetermined_callbacks.load(Ordering::Acquire),
        }
    }
}

struct ActiveOperationGuard {
    control: Arc<RuntimeControl>,
}

struct MeasurementTransitionGuard<'a> {
    control: &'a RuntimeControl,
}

impl Drop for MeasurementTransitionGuard<'_> {
    fn drop(&mut self) {
        self.control
            .measurement_transition
            .store(0, Ordering::Release);
    }
}

impl Drop for ActiveOperationGuard {
    fn drop(&mut self) {
        let previous = self
            .control
            .active_operations
            .fetch_sub(1, Ordering::Release);
        debug_assert!(previous > 0);
    }
}

struct ActiveTransactionGuard {
    control: Arc<RuntimeControl>,
}

impl Drop for ActiveTransactionGuard {
    fn drop(&mut self) {
        let previous = self
            .control
            .active_transactions
            .fetch_sub(1, Ordering::Release);
        debug_assert!(previous > 0);
    }
}

pub(super) struct SubmittedCallback {
    control: Arc<RuntimeControl>,
    resolved: bool,
}

impl SubmittedCallback {
    pub(super) fn complete(mut self) {
        self.control.complete_callback(false);
        self.resolved = true;
    }

    pub(super) fn undetermined(mut self) {
        self.control.complete_callback(true);
        self.resolved = true;
    }

    pub(super) fn not_submitted(mut self) {
        self.control.unregister_callback();
        self.resolved = true;
    }
}

impl Drop for SubmittedCallback {
    fn drop(&mut self) {
        if !self.resolved {
            self.control.complete_callback(true);
        }
    }
}

struct RuntimeInner<E, L, F, R>
where
    E: Engine,
    L: LockManager,
    F: KvFormat,
    R: RegionInfoProvider,
{
    storage: Storage<E, L, F>,
    registry: TableGroupRegistry,
    region_info: R,
    local_store_id: u64,
    config: LocalTransactionConfig,
    recovery_bytes_per_second: u64,
    leases: LeaseManager,
    control: Arc<RuntimeControl>,
    prototype_local_lock_table: Option<LockTable>,
}

/// Concrete process-scoped owner of all local transaction dependencies.
///
/// The generic Storage and Region-information types remain inside this module.
/// Consumers use [`super::LocalTransactionApi`] after the runtime is erased at
/// the cloud_server wiring boundary.
pub struct LocalTransactionRuntime<E, L, F, R>
where
    E: Engine,
    L: LockManager,
    F: KvFormat,
    R: RegionInfoProvider,
{
    inner: Arc<RuntimeInner<E, L, F, R>>,
}

impl<E, L, F, R> LocalTransactionRuntime<E, L, F, R>
where
    E: Engine,
    L: LockManager,
    F: KvFormat,
    R: RegionInfoProvider,
{
    /// Creates a starting runtime from already initialized production handles.
    /// Lease prefetch later transitions this runtime to Running.
    pub fn new(
        storage: Storage<E, L, F>,
        pd_client: Arc<dyn PdClient>,
        registry: TableGroupRegistry,
        region_info: R,
        local_store_id: u64,
        recovery_bytes_per_second: u64,
        config: LocalTransactionConfig,
    ) -> Result<Self> {
        let prototype_local_lock_ownership = env::var_os(PROTOTYPE_LOCAL_LOCK_OWNERSHIP_ENV);
        let prototype_local_lock_ownership =
            prototype_local_lock_ownership_enabled(prototype_local_lock_ownership.as_deref());
        Self::new_with_prototype_local_lock_ownership(
            storage,
            pd_client,
            registry,
            region_info,
            local_store_id,
            recovery_bytes_per_second,
            config,
            prototype_local_lock_ownership,
        )
    }

    fn new_with_prototype_local_lock_ownership(
        storage: Storage<E, L, F>,
        pd_client: Arc<dyn PdClient>,
        registry: TableGroupRegistry,
        region_info: R,
        local_store_id: u64,
        recovery_bytes_per_second: u64,
        config: LocalTransactionConfig,
        prototype_local_lock_ownership: bool,
    ) -> Result<Self> {
        if !config.enabled {
            return Err(Error::Disabled);
        }
        config.validate().map_err(|_| Error::InvalidConfiguration {
            reason: ConfigurationError::InvalidLimits,
        })?;
        if F::TAG != ApiVersion::V2 {
            return Err(Error::InvalidConfiguration {
                reason: ConfigurationError::UnsupportedApiVersion,
            });
        }
        if local_store_id == 0 {
            return Err(Error::InvalidConfiguration {
                reason: ConfigurationError::MissingLocalStore,
            });
        }
        if recovery_bytes_per_second == 0 {
            return Err(Error::InvalidConfiguration {
                reason: ConfigurationError::MissingRecoveryThroughput,
            });
        }
        let control = RuntimeControl::new(&config);
        let leases = LeaseManager::new(pd_client, config.clone());
        let prototype_local_lock_table = prototype_local_lock_ownership.then(LockTable::default);
        if prototype_local_lock_table.is_some() {
            warn!("prototype enabled: local transactions use process-local lock ownership");
        }
        Ok(Self {
            inner: Arc::new(RuntimeInner {
                storage,
                registry,
                region_info,
                local_store_id,
                config,
                recovery_bytes_per_second,
                leases,
                control,
                prototype_local_lock_table,
            }),
        })
    }

    /// Returns the current process lifecycle state.
    pub fn state(&self) -> RuntimeState {
        self.inner.control.state()
    }

    /// Returns the immutable validated restart-only controls.
    pub fn config(&self) -> &LocalTransactionConfig {
        &self.inner.config
    }

    /// Prefetches and atomically installs the complete configured lease budget.
    pub async fn prefetch_leases(&self) -> Result<LeaseBudget> {
        match self.state() {
            RuntimeState::Starting | RuntimeState::Running => {}
            RuntimeState::ShuttingDown | RuntimeState::Stopped => {
                LOCAL_TXN_OPERATION_TOTAL.prefetch.unavailable.inc();
                return Err(Error::ShuttingDown);
            }
            RuntimeState::Disabled => {
                LOCAL_TXN_OPERATION_TOTAL.prefetch.disabled.inc();
                return Err(Error::Disabled);
            }
        }
        let result = self
            .inner
            .leases
            .prefetch_with(|leases| {
                let _lifecycle = self.inner.control.lifecycle.lock();
                match self.state() {
                    RuntimeState::Starting | RuntimeState::Running => {
                        let budget = self.inner.leases.install(leases)?;
                        self.inner
                            .control
                            .state
                            .store(RuntimeState::Running as u8, Ordering::Release);
                        Ok(budget)
                    }
                    RuntimeState::ShuttingDown | RuntimeState::Stopped => Err(Error::ShuttingDown),
                    RuntimeState::Disabled => Err(Error::Disabled),
                }
            })
            .await;
        match &result {
            Ok(_) => LOCAL_TXN_OPERATION_TOTAL.prefetch.success.inc(),
            Err(Error::Disabled) => LOCAL_TXN_OPERATION_TOTAL.prefetch.disabled.inc(),
            Err(_) => LOCAL_TXN_OPERATION_TOTAL.prefetch.unavailable.inc(),
        }
        result
    }

    fn allocate_timestamp(&self) -> Result<LeaseGrant> {
        if self.inner.prototype_local_lock_table.is_some() {
            self.inner.leases.allocate_local_timestamp()
        } else {
            self.inner.leases.allocate_timestamp()
        }
    }

    /// Allocates one object ID without a PD call.
    pub fn allocate_object_id(&self) -> Result<u64> {
        let operation = self.inner.control.acquire_operation();
        let result = operation.and_then(|_operation| self.inner.leases.allocate_id());
        match &result {
            Ok(_) => LOCAL_TXN_OPERATION_TOTAL.allocate_id.success.inc(),
            Err(Error::Disabled) => LOCAL_TXN_OPERATION_TOTAL.allocate_id.disabled.inc(),
            Err(Error::LimitExceeded { .. }) => {
                LOCAL_TXN_OPERATION_TOTAL.allocate_id.limit_exceeded.inc();
                self.inner.control.evidence.record_error();
            }
            Err(_) => {
                LOCAL_TXN_OPERATION_TOTAL.allocate_id.unavailable.inc();
                self.inner.control.evidence.record_error();
            }
        }
        result
    }

    /// Returns the validated durable identity mirrored by one local Region.
    pub fn table_group_identity(&self, region_id: u64) -> Result<LocalTableGroupIdentity> {
        let _operation = self.inner.control.acquire_operation()?;
        let status = self
            .inner
            .registry
            .status(region_id)
            .ok_or_else(|| Error::Registry {
                source: RegistryError::NotFound { region_id },
            })?;
        if !matches!(
            status.phase,
            TableGroupPhase::MirrorOnly | TableGroupPhase::UpdatePending | TableGroupPhase::Ready
        ) {
            return Err(Error::Registry {
                source: RegistryError::NotReady {
                    region_id,
                    phase: status.phase,
                },
            });
        }
        let mirror = status.mirror.ok_or_else(|| Error::Registry {
            source: RegistryError::NotReady {
                region_id,
                phase: status.phase,
            },
        })?;
        LocalTableGroupIdentity::new(
            mirror.keyspace_id(),
            mirror.table_group_id(),
            mirror.fragment_id(),
            region_id,
        )
        .ok_or(Error::RegionUnavailable)
    }

    /// Pins one Ready Table Group Region to exact current local Leader facts.
    fn pin_region(&self, request: BeginRequest) -> Result<RegionPin> {
        create_region_pin(
            &self.inner.registry,
            &self.inner.region_info,
            self.inner.local_store_id,
            request,
        )
    }

    fn pin_catalog_transition(
        &self,
        request: &super::CatalogTransitionRequest,
    ) -> Result<super::CatalogTransitionPin> {
        create_catalog_transition_pin(
            &self.inner.registry,
            &self.inner.region_info,
            self.inner.local_store_id,
            request,
        )
    }

    /// Starts one measurement generation after complete lease installation.
    pub fn start_measurement(&self) -> Result<MeasurementEpoch> {
        let _lifecycle = self.inner.control.lifecycle.lock();
        self.inner.control.ensure_running()?;
        let _transition = self.inner.control.begin_measurement_transition()?;
        if self
            .inner
            .control
            .active_transactions
            .load(Ordering::Acquire)
            != 0
            || self.inner.control.active_operations.load(Ordering::Acquire) != 0
        {
            return Err(Error::MeasurementActive);
        }
        let epoch = self.inner.leases.start_measurement()?;
        self.inner.control.evidence.reset();
        Ok(epoch)
    }

    /// Stops one exact measurement generation and returns bounded evidence.
    pub fn stop_measurement(&self, epoch: MeasurementEpoch) -> Result<EvidenceSnapshot> {
        let _transition = self.inner.control.begin_measurement_transition()?;
        if self
            .inner
            .control
            .active_transactions
            .load(Ordering::Acquire)
            != 0
            || self.inner.control.active_operations.load(Ordering::Acquire) != 0
        {
            return Err(Error::MeasurementActive);
        }
        let (measurement_valid, lease_refills) = self.inner.leases.stop_measurement(epoch)?;
        Ok(self.inner.control.evidence.snapshot(
            epoch.generation(),
            measurement_valid,
            lease_refills,
        ))
    }

    /// Returns current bounded aggregate and lease evidence.
    pub fn evidence(&self) -> EvidenceSnapshot {
        let (measurement_generation, measurement_valid, lease_refills) =
            self.inner.leases.evidence();
        self.inner.control.evidence.snapshot(
            measurement_generation,
            measurement_valid,
            lease_refills,
        )
    }

    /// Returns the latest complete capacity observation without exposing
    /// Registry mutation or Table Group identity state.
    pub fn capacity_evidence(&self, region_id: u64) -> Result<CapacityEvidence> {
        self.inner.control.ensure_running()?;
        self.inner
            .registry
            .capacity_evidence(region_id)
            .ok_or(Error::RegionUnavailable)
    }

    async fn begin_transaction(
        &self,
        request: BeginRequest,
    ) -> Result<RegionTransaction<E, L, F, R>> {
        self.begin_pinned_transaction(request.mode(), || {
            self.pin_region(request).map(TransactionPin::Ready)
        })
        .await
    }

    async fn begin_catalog_transition_transaction(
        &self,
        request: super::CatalogTransitionRequest,
    ) -> Result<RegionTransaction<E, L, F, R>> {
        self.begin_pinned_transaction(request.mode(), || {
            self.pin_catalog_transition(&request)
                .map(TransactionPin::CatalogTransition)
        })
        .await
    }

    async fn begin_pinned_transaction(
        &self,
        mode: TransactionMode,
        pin_builder: impl FnOnce() -> Result<TransactionPin>,
    ) -> Result<RegionTransaction<E, L, F, R>> {
        let started = Instant::now();
        let operation = self.inner.control.acquire_operation();
        let result = operation.and_then(|_operation| {
            let active_transaction = self.inner.control.acquire_transaction()?;
            let grant = self.allocate_timestamp()?;
            let pin = pin_builder()?;
            if pin.is_catalog_transition() {
                pin.revalidate(
                    &self.inner.registry,
                    &self.inner.region_info,
                    self.inner.local_store_id,
                    CapacityDelta::default(),
                )?;
            } else {
                require_capacity(
                    self.inner
                        .registry
                        .admit_growth(pin.region_id(), CapacityDelta::default())?,
                )?;
                pin.revalidate(
                    &self.inner.registry,
                    &self.inner.region_info,
                    self.inner.local_store_id,
                    CapacityDelta::default(),
                )?;
            }
            let locality_guard = self
                .inner
                .registry
                .acquire_local_transaction(pin.region_id())?;
            pin.revalidate(
                &self.inner.registry,
                &self.inner.region_info,
                self.inner.local_store_id,
                CapacityDelta::default(),
            )?;
            Ok(RegionTransaction {
                inner: self.inner.clone(),
                pin,
                grant,
                mode,
                journal: MutationJournal::new(
                    &self.inner.config,
                    self.inner.recovery_bytes_per_second,
                ),
                pessimistic_locks: PessimisticLockObligations::new(&self.inner.config),
                pending_prewrite_rollback: Vec::new(),
                pessimistic_primary: None,
                pessimistic_for_update_ts: grant.start_ts(),
                pessimistic_lock_ttl_millis: DEFAULT_LOCAL_TRANSACTION_LOCK_TTL_MILLIS,
                prototype_local_lock_guards: Vec::new(),
                state: TransactionState::Active,
                _locality_guard: locality_guard,
                _active_transaction: active_transaction,
            })
        });
        let elapsed = started.elapsed();
        LOCAL_TXN_DURATION_SECONDS
            .begin
            .observe(elapsed.as_secs_f64());
        match &result {
            Ok(transaction) => {
                LOCAL_TXN_OPERATION_TOTAL.begin.success.inc();
                LOCAL_TXN_PATH_TOTAL.hit.inc();
                match transaction.mode {
                    TransactionMode::Optimistic => {
                        LOCAL_TXN_STATE_TOTAL.optimistic.active.inc();
                    }
                    TransactionMode::Pessimistic => {
                        LOCAL_TXN_STATE_TOTAL.pessimistic.active.inc();
                    }
                }
                self.inner.control.evidence.record_begin(elapsed);
            }
            Err(error) => record_begin_error(&self.inner.control.evidence, error),
        }
        result
    }

    /// Rejects new work and gives active transactions a bounded interval to
    /// drop before draining accepted operations and submitted callbacks.
    pub async fn shutdown(&self) -> Result<ShutdownReport> {
        if !self.inner.control.begin_shutdown() {
            return Ok(self.inner.control.shutdown_report());
        }
        let deadline = Instant::now() + self.inner.config.drain_timeout.0;
        loop {
            let active_transactions = self
                .inner
                .control
                .active_transactions
                .load(Ordering::Acquire);
            let active_operations = self.inner.control.active_operations.load(Ordering::Acquire);
            let pending_callbacks = self.inner.control.pending_callbacks.load(Ordering::Acquire);
            if active_transactions == 0 && active_operations == 0 && pending_callbacks == 0 {
                break;
            }
            let now = Instant::now();
            if now >= deadline {
                self.inner.control.classify_pending_callbacks();
                break;
            }
            Delay::new(cmp::min(SHUTDOWN_POLL_INTERVAL, deadline - now)).await;
        }
        self.inner.control.finish_shutdown();
        LOCAL_TXN_OPERATION_TOTAL.shutdown.success.inc();
        Ok(self.inner.control.shutdown_report())
    }
}

struct RegionTransaction<E, L, F, R>
where
    E: Engine,
    L: LockManager,
    F: KvFormat,
    R: RegionInfoProvider,
{
    inner: Arc<RuntimeInner<E, L, F, R>>,
    pin: TransactionPin,
    grant: LeaseGrant,
    mode: TransactionMode,
    journal: MutationJournal,
    pessimistic_locks: PessimisticLockObligations,
    pending_prewrite_rollback: Vec<Key>,
    pessimistic_primary: Option<Vec<u8>>,
    pessimistic_for_update_ts: TimeStamp,
    pessimistic_lock_ttl_millis: u64,
    prototype_local_lock_guards: Vec<KeyHandleGuard>,
    state: TransactionState,
    _locality_guard: LocalTransactionRegionGuard,
    _active_transaction: ActiveTransactionGuard,
}

impl<E, L, F, R> RegionTransaction<E, L, F, R>
where
    E: Engine,
    L: LockManager,
    F: KvFormat,
    R: RegionInfoProvider,
{
    fn schedule_retained_pessimistic_cleanup(&self) {
        if self.inner.prototype_local_lock_table.is_some() {
            return;
        }
        if self
            .pin
            .revalidate(
                &self.inner.registry,
                &self.inner.region_info,
                self.inner.local_store_id,
                CapacityDelta::default(),
            )
            .is_err()
        {
            self.inner.control.evidence.record_error();
            LOCAL_TXN_OPERATION_TOTAL.rollback.stale_pin.inc();
            return;
        }

        let command = PessimisticRollback::new(
            self.pessimistic_locks.keys(),
            self.grant.start_ts(),
            self.pessimistic_for_update_ts,
            None,
            self.pin.context(),
        );
        schedule_drop_cleanup(&self.inner, command, self.mode, |results| {
            for result in results {
                result.map_err(Error::from)?;
            }
            Ok(())
        });
    }
}

impl<E, L, F, R> Drop for RegionTransaction<E, L, F, R>
where
    E: Engine,
    L: LockManager,
    F: KvFormat,
    R: RegionInfoProvider,
{
    fn drop(&mut self) {
        if self.state == TransactionState::Undetermined {
            return;
        }
        if !self.pending_prewrite_rollback.is_empty() {
            let command = Rollback::new(
                self.pending_prewrite_rollback.clone(),
                self.grant.start_ts(),
                false,
                self.pin.context(),
            );
            schedule_drop_cleanup(&self.inner, command, self.mode, |_| Ok(()));
            return;
        }
        if self.state != TransactionState::Active || self.pessimistic_locks.is_empty() {
            return;
        }
        self.schedule_retained_pessimistic_cleanup();
    }
}

fn schedule_drop_cleanup<E, L, F, R, T, N>(
    inner: &Arc<RuntimeInner<E, L, F, R>>,
    command: TypedCommand<T>,
    mode: TransactionMode,
    normalize: N,
) where
    E: Engine,
    L: LockManager,
    F: KvFormat,
    R: RegionInfoProvider,
    T: StorageCallbackType + Send + 'static,
    N: FnOnce(T) -> Result<()> + Send + 'static,
{
    let callback = match inner.control.register_cleanup_callback() {
        Ok(callback) => callback,
        Err(_) => {
            inner.control.evidence.record_error();
            LOCAL_TXN_OPERATION_TOTAL.rollback.unavailable.inc();
            return;
        }
    };
    LOCAL_TXN_CALLBACK_TOTAL.queued.success.inc();
    let callback_slot = Arc::new(Mutex::new(Some(callback)));
    let callback_slot_for_result = callback_slot.clone();
    let control = inner.control.clone();
    let started = Instant::now();
    if inner
        .storage
        .sched_txn_command_on_applied(
            command,
            Box::new(move |result| {
                let result = result.map_err(Error::from).and_then(normalize);
                if let Some(callback) = callback_slot_for_result.lock().take() {
                    if result.as_ref().err().is_some_and(Error::is_undetermined) {
                        callback.undetermined();
                    } else {
                        callback.complete();
                    }
                }
                record_rollback_result(&control.evidence, mode, started.elapsed(), &result);
            }),
        )
        .is_err()
    {
        if let Some(callback) = callback_slot.lock().take() {
            callback.not_submitted();
        }
        inner.control.evidence.record_error();
        LOCAL_TXN_CALLBACK_TOTAL.queued.storage_error.inc();
    } else {
        LOCAL_TXN_CALLBACK_TOTAL.submitted.success.inc();
    }
}

impl<E, L, F, R> RegionTransaction<E, L, F, R>
where
    E: Engine + Sync,
    L: LockManager,
    F: KvFormat,
    R: RegionInfoProvider,
{
    fn start_ts(&self) -> TimeStamp {
        self.grant.start_ts()
    }

    fn max_commit_ts(&self) -> TimeStamp {
        self.grant.max_commit_ts()
    }

    fn state(&self) -> TransactionState {
        self.state
    }

    fn mark_undetermined(&mut self) {
        self.state = TransactionState::Undetermined;
        if self.inner.prototype_local_lock_table.is_some() {
            self.inner.control.begin_shutdown();
        }
    }

    #[cfg(test)]
    fn mode(&self) -> TransactionMode {
        self.mode
    }

    #[cfg(test)]
    fn pin(&self) -> &TransactionPin {
        &self.pin
    }

    fn put(&mut self, key: Key, value: Value) -> Result<()> {
        self.mutate(key, |journal, key| journal.put(key, value))
    }

    fn insert(&mut self, key: Key, value: Value) -> Result<()> {
        self.mutate(key, |journal, key| journal.insert(key, value))
    }

    fn delete(&mut self, key: Key) -> Result<()> {
        self.mutate(key, MutationJournal::delete)
    }

    fn lock_key(&mut self, key: Key) -> Result<()> {
        self.mutate(key, MutationJournal::lock)
    }

    fn get_value(&mut self, key: Key) -> futures::future::BoxFuture<'_, Result<Option<Value>>> {
        let started = Instant::now();
        let operation = match self.inner.control.acquire_operation() {
            Ok(operation) => operation,
            Err(error) => {
                record_read_error(
                    &self.inner.control.evidence,
                    TransactionOperation::Get,
                    &error,
                );
                return Box::pin(futures::future::ready(Err(error)));
            }
        };
        if let Err(error) = self.ensure_active(TransactionOperation::Get) {
            record_read_error(
                &self.inner.control.evidence,
                TransactionOperation::Get,
                &error,
            );
            return Box::pin(futures::future::ready(Err(error)));
        }
        if let Err(error) = self.pin.revalidate(
            &self.inner.registry,
            &self.inner.region_info,
            self.inner.local_store_id,
            CapacityDelta::default(),
        ) {
            record_read_error(
                &self.inner.control.evidence,
                TransactionOperation::Get,
                &error,
            );
            return Box::pin(futures::future::ready(Err(error)));
        }
        if let Err(error) = self.pin.validate_key(&key) {
            record_read_error(
                &self.inner.control.evidence,
                TransactionOperation::Get,
                &error,
            );
            return Box::pin(futures::future::ready(Err(error)));
        }
        let key_bytes = usize_to_u64(key.len());
        if key_bytes > self.inner.config.max_key_size.0 {
            let error = limit_error(
                LimitKind::KeyBytes,
                key_bytes,
                self.inner.config.max_key_size.0,
            );
            record_read_error(
                &self.inner.control.evidence,
                TransactionOperation::Get,
                &error,
            );
            return Box::pin(futures::future::ready(Err(error)));
        }
        let context = self.pin.context();
        let start_ts = self.start_ts();
        let storage = self.inner.storage.clone();
        let control = self.inner.control.clone();
        let lock_wait_timeout = cmp::min(
            self.inner.config.drain_timeout.0,
            Duration::from_millis(DEFAULT_LOCAL_TRANSACTION_LOCK_TTL_MILLIS),
        );
        Box::pin(async move {
            let lock_wait_deadline = Instant::now() + lock_wait_timeout;
            let result = loop {
                let result = storage
                    .get(context.clone(), key.clone(), start_ts)
                    .await
                    .map(|(value, _statistics)| value)
                    .map_err(Error::from);
                if !result
                    .as_ref()
                    .err()
                    .is_some_and(Error::is_retryable_snapshot_lock)
                {
                    break result;
                }
                let remaining = lock_wait_deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    break result;
                }
                Delay::new(cmp::min(SNAPSHOT_LOCK_RETRY_INTERVAL, remaining)).await;
                if let Err(error) = control.ensure_running() {
                    break Err(error);
                }
            };
            let elapsed = started.elapsed();
            LOCAL_TXN_DURATION_SECONDS
                .get
                .observe(elapsed.as_secs_f64());
            match &result {
                Ok(_) => {
                    LOCAL_TXN_OPERATION_TOTAL.get.success.inc();
                    LOCAL_TXN_PATH_TOTAL.hit.inc();
                    control
                        .evidence
                        .record_sample(EvidenceOperation::Get, elapsed);
                }
                Err(error) => {
                    record_read_error(&control.evidence, TransactionOperation::Get, error)
                }
            }
            drop(operation);
            result
        })
    }

    fn scan_values(
        &mut self,
        request: super::ScanRequest,
    ) -> futures::future::BoxFuture<'_, Result<Vec<(Vec<u8>, Value)>>> {
        let started = Instant::now();
        let operation = match self.inner.control.acquire_operation() {
            Ok(operation) => operation,
            Err(error) => {
                record_read_error(
                    &self.inner.control.evidence,
                    TransactionOperation::Scan,
                    &error,
                );
                return Box::pin(futures::future::ready(Err(error)));
            }
        };
        if let Err(error) = self.ensure_active(TransactionOperation::Scan) {
            record_read_error(
                &self.inner.control.evidence,
                TransactionOperation::Scan,
                &error,
            );
            return Box::pin(futures::future::ready(Err(error)));
        }
        if request.limit == 0 || request.limit > self.inner.config.max_scan_keys {
            let error = limit_error(
                LimitKind::ScanKeys,
                usize_to_u64(request.limit),
                usize_to_u64(self.inner.config.max_scan_keys),
            );
            record_read_error(
                &self.inner.control.evidence,
                TransactionOperation::Scan,
                &error,
            );
            return Box::pin(futures::future::ready(Err(error)));
        }
        let key_bytes = usize_to_u64(cmp::max(request.start_key.len(), request.end_key.len()));
        if key_bytes > self.inner.config.max_key_size.0 {
            let error = limit_error(
                LimitKind::KeyBytes,
                key_bytes,
                self.inner.config.max_key_size.0,
            );
            record_read_error(
                &self.inner.control.evidence,
                TransactionOperation::Scan,
                &error,
            );
            return Box::pin(futures::future::ready(Err(error)));
        }
        if let Err(error) = self.pin.revalidate(
            &self.inner.registry,
            &self.inner.region_info,
            self.inner.local_store_id,
            CapacityDelta::default(),
        ) {
            record_read_error(
                &self.inner.control.evidence,
                TransactionOperation::Scan,
                &error,
            );
            return Box::pin(futures::future::ready(Err(error)));
        }
        if let Err(error) = self.pin.validate_scan(&request) {
            record_read_error(
                &self.inner.control.evidence,
                TransactionOperation::Scan,
                &error,
            );
            return Box::pin(futures::future::ready(Err(error)));
        }
        let context = self.pin.context();
        let start_ts = self.start_ts();
        let storage = self.inner.storage.clone();
        let control = self.inner.control.clone();
        let max_scan_bytes = self.inner.config.max_scan_bytes.0;
        let lock_wait_timeout = cmp::min(
            self.inner.config.drain_timeout.0,
            Duration::from_millis(DEFAULT_LOCAL_TRANSACTION_LOCK_TTL_MILLIS),
        );
        let limit = request.limit;
        let reverse = request.reverse;
        let (storage_start_key, storage_end_key) = if request.reverse {
            (request.end_key, Some(request.start_key))
        } else {
            (request.start_key, Some(request.end_key))
        };
        Box::pin(async move {
            let lock_wait_deadline = Instant::now() + lock_wait_timeout;
            let result = loop {
                let result = storage
                    .scan(
                        context.clone(),
                        storage_start_key.clone(),
                        storage_end_key.clone(),
                        limit,
                        0,
                        start_ts,
                        false,
                        reverse,
                    )
                    .await
                    .map_err(Error::from)
                    .and_then(|results| {
                        let mut bytes = 0_u64;
                        let mut output = Vec::with_capacity(results.len());
                        for result in results {
                            let (key, value) = result.map_err(Error::from)?;
                            bytes = bytes.saturating_add(usize_to_u64(
                                tikv_util::codec::bytes::max_encoded_bytes_size(key.len())
                                    .saturating_add(value.len()),
                            ));
                            if bytes > max_scan_bytes {
                                return Err(limit_error(
                                    LimitKind::ScanBytes,
                                    bytes,
                                    max_scan_bytes,
                                ));
                            }
                            output.push((key, value));
                        }
                        Ok(output)
                    });
                if !result
                    .as_ref()
                    .err()
                    .is_some_and(Error::is_retryable_snapshot_lock)
                {
                    break result;
                }
                let remaining = lock_wait_deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    break result;
                }
                Delay::new(cmp::min(SNAPSHOT_LOCK_RETRY_INTERVAL, remaining)).await;
                if let Err(error) = control.ensure_running() {
                    break Err(error);
                }
            };
            let elapsed = started.elapsed();
            LOCAL_TXN_DURATION_SECONDS
                .scan
                .observe(elapsed.as_secs_f64());
            match &result {
                Ok(_) => {
                    LOCAL_TXN_OPERATION_TOTAL.scan.success.inc();
                    LOCAL_TXN_PATH_TOTAL.hit.inc();
                    control
                        .evidence
                        .record_sample(EvidenceOperation::Scan, elapsed);
                }
                Err(error) => {
                    record_read_error(&control.evidence, TransactionOperation::Scan, error)
                }
            }
            drop(operation);
            result
        })
    }

    fn acquire_pessimistic_locks(
        &mut self,
        request: PessimisticLockRequest,
    ) -> futures::future::BoxFuture<'_, Result<PessimisticLockBatchResult>> {
        Box::pin(async move {
            let started = Instant::now();
            let result = self.acquire_pessimistic_locks_inner(request).await;
            record_pessimistic_lock_result(
                &self.inner.control.evidence,
                started.elapsed(),
                &result,
            );
            result
        })
    }

    async fn acquire_pessimistic_locks_inner(
        &mut self,
        request: PessimisticLockRequest,
    ) -> Result<PessimisticLockBatchResult> {
        let _operation = self.inner.control.acquire_operation()?;
        self.ensure_active(TransactionOperation::PessimisticLock)?;
        if self.mode != TransactionMode::Pessimistic {
            return Err(Error::InvalidMode {
                mode: self.mode,
                operation: TransactionOperation::PessimisticLock,
            });
        }
        if request.intents.is_empty() {
            return Err(Error::InvalidPessimisticLock {
                reason: PessimisticLockValidation::EmptyKeys,
            });
        }
        if request.intents.len() > self.inner.config.max_mutations {
            return Err(limit_error(
                LimitKind::PessimisticLockCount,
                usize_to_u64(request.intents.len()),
                usize_to_u64(self.inner.config.max_mutations),
            ));
        }
        if request.for_update_ts < self.start_ts() || request.for_update_ts >= self.max_commit_ts()
        {
            return Err(Error::InvalidPessimisticLock {
                reason: PessimisticLockValidation::ForUpdateTimestamp,
            });
        }
        if request.lock_ttl_millis == 0 || request.lock_ttl_millis > MAX_PESSIMISTIC_LOCK_MILLIS {
            return Err(Error::InvalidPessimisticLock {
                reason: PessimisticLockValidation::LockTtl,
            });
        }
        if request
            .wait_timeout_millis
            .is_some_and(|timeout| timeout > MAX_PESSIMISTIC_LOCK_MILLIS)
        {
            return Err(Error::InvalidPessimisticLock {
                reason: PessimisticLockValidation::WaitTimeout,
            });
        }

        self.pin.revalidate(
            &self.inner.registry,
            &self.inner.region_info,
            self.inner.local_store_id,
            CapacityDelta::default(),
        )?;
        self.pin.validate_key(&request.primary_key)?;
        if usize_to_u64(request.primary_key.len()) > self.inner.config.max_key_size.0 {
            return Err(limit_error(
                LimitKind::KeyBytes,
                usize_to_u64(request.primary_key.len()),
                self.inner.config.max_key_size.0,
            ));
        }
        let mut request_bytes = 0_u64;
        for intent in &request.intents {
            self.pin.validate_key(&intent.key)?;
            let key_bytes = usize_to_u64(intent.key.len());
            if key_bytes > self.inner.config.max_key_size.0 {
                return Err(limit_error(
                    LimitKind::KeyBytes,
                    key_bytes,
                    self.inner.config.max_key_size.0,
                ));
            }
            request_bytes = request_bytes.saturating_add(key_bytes);
        }
        if request_bytes > self.inner.config.max_mutation_bytes.0 {
            return Err(limit_error(
                LimitKind::PessimisticLockBytes,
                request_bytes,
                self.inner.config.max_mutation_bytes.0,
            ));
        }

        let primary = request
            .primary_key
            .to_raw()
            .map_err(|_| Error::InvalidPessimisticLock {
                reason: PessimisticLockValidation::PrimaryKeyEncoding,
            })?;
        if self
            .pessimistic_primary
            .as_ref()
            .is_some_and(|existing| existing != &primary)
        {
            return Err(Error::InvalidPessimisticLock {
                reason: PessimisticLockValidation::PrimaryKeyMismatch,
            });
        }
        if !self.pessimistic_locks.is_empty()
            && request.for_update_ts < self.pessimistic_for_update_ts
        {
            return Err(Error::InvalidPessimisticLock {
                reason: PessimisticLockValidation::ForUpdateTimestamp,
            });
        }
        if !self.pessimistic_locks.is_empty()
            && request.lock_ttl_millis < self.pessimistic_lock_ttl_millis
        {
            return Err(Error::InvalidPessimisticLock {
                reason: PessimisticLockValidation::LockTtl,
            });
        }
        let prepared_request = PreparedPessimisticLockRequest::new(&request.intents)?;
        let command_intents = prepared_request.command_intents(&request.intents);
        let command_keys = command_intents
            .iter()
            .map(|intent| intent.key.clone())
            .collect::<Vec<_>>();
        let new_intents = self
            .pessimistic_locks
            .prepare_new_intents(&command_intents, &self.journal)?;
        let refresh_existing = request.for_update_ts > self.pessimistic_for_update_ts
            || request.lock_ttl_millis > self.pessimistic_lock_ttl_millis;
        if new_intents.is_empty()
            && !refresh_existing
            && !prepared_request.requires_storage_evaluation(&request.intents)
        {
            return empty_pessimistic_lock_result(&request, self.inner.config.max_mutation_bytes.0);
        }

        let capacity_delta = project_pessimistic_lock_capacity(
            &command_keys,
            &self.inner.config,
            self.inner.recovery_bytes_per_second,
        );
        if self.pin.is_catalog_transition() {
            self.pin.revalidate(
                &self.inner.registry,
                &self.inner.region_info,
                self.inner.local_store_id,
                capacity_delta,
            )?;
        } else {
            require_capacity(
                self.inner
                    .registry
                    .admit_growth(self.pin.region_id(), capacity_delta)?,
            )?;
            self.pin.revalidate(
                &self.inner.registry,
                &self.inner.region_info,
                self.inner.local_store_id,
                CapacityDelta::default(),
            )?;
        }
        if self.inner.prototype_local_lock_table.is_some() {
            return self
                .acquire_prototype_local_locks(request, new_intents, primary)
                .await;
        }
        let is_first_lock = self.pessimistic_locks.is_empty();
        let lock_started = Instant::now();
        let wait_deadline = request
            .wait_timeout_millis
            .map(|timeout| lock_started + Duration::from_millis(timeout));
        let callback_deadline = wait_deadline.unwrap_or(lock_started)
            + Duration::from_millis(self.inner.config.drain_timeout.as_millis());
        let mut effective_for_update_ts = request.for_update_ts;

        loop {
            let wait_timeout = wait_deadline.map(|deadline| {
                let remaining = deadline.saturating_duration_since(Instant::now());
                WaitTimeout::Millis(u64::try_from(remaining.as_millis()).unwrap_or(u64::MAX))
            });
            let command = AcquirePessimisticLock::new(
                command_intents
                    .iter()
                    .map(|intent| (intent.key.clone(), intent.should_not_exist, false))
                    .collect(),
                primary.clone(),
                self.start_ts(),
                request.lock_ttl_millis,
                is_first_lock,
                effective_for_update_ts,
                wait_timeout,
                prepared_request.return_values,
                TimeStamp::zero(),
                false,
                request.lock_only_if_exists,
                false,
                self.pin.context(),
            );

            let callback = self.inner.control.register_callback()?;
            LOCAL_TXN_CALLBACK_TOTAL.queued.success.inc();
            let callback_slot = Arc::new(Mutex::new(Some(callback)));
            let (sender, receiver) = oneshot::channel();
            let storage = self.inner.storage.clone();
            if let Err(source) = storage.sched_txn_command_on_applied(
                command,
                Box::new(move |result| {
                    let _ = sender.send(result);
                }),
            ) {
                if let Some(callback) = callback_slot.lock().take() {
                    callback.not_submitted();
                }
                LOCAL_TXN_CALLBACK_TOTAL.queued.storage_error.inc();
                return Err(Error::from(source));
            }
            LOCAL_TXN_CALLBACK_TOTAL.submitted.success.inc();

            let callback_timeout = callback_deadline.saturating_duration_since(Instant::now());
            let callback_result = match select(receiver, Delay::new(callback_timeout)).await {
                Either::Left((result, _timeout)) => result,
                Either::Right((_elapsed, _receiver)) => {
                    if let Some(callback) = callback_slot.lock().take() {
                        callback.undetermined();
                        LOCAL_TXN_CALLBACK_TOTAL.lost.undetermined.inc();
                        self.record_pessimistic_lock_obligation(
                            new_intents,
                            primary,
                            effective_for_update_ts,
                            request.lock_ttl_millis,
                        );
                        self.mark_undetermined();
                        return Err(Error::Undetermined);
                    }
                    unreachable!("only the result path removes callback accounting")
                }
            };

            let mut result = match callback_result {
                Ok(result) => validate_pessimistic_lock_result(
                    result,
                    &request.intents,
                    &prepared_request,
                    self.inner.config.max_mutation_bytes.0,
                    effective_for_update_ts,
                ),
                Err(_) => {
                    if let Some(callback) = callback_slot.lock().take() {
                        callback.undetermined();
                    }
                    Err(Error::Undetermined)
                }
            };
            if let Some(callback) = callback_slot.lock().take() {
                if result.as_ref().err().is_some_and(Error::is_undetermined) {
                    callback.undetermined();
                } else {
                    callback.complete();
                }
            }

            if let Err(error) = &result {
                if let Some(conflict_commit_ts) = error.pessimistic_retry_commit_ts() {
                    if wait_deadline.is_some()
                        && conflict_commit_ts < self.max_commit_ts()
                        && Instant::now() < callback_deadline
                    {
                        LOCAL_TXN_CALLBACK_TOTAL.applied.storage_error.inc();
                        effective_for_update_ts =
                            cmp::max(effective_for_update_ts, conflict_commit_ts);
                        continue;
                    }
                }
            }

            let post_apply_error = if result.is_ok() {
                self.pin
                    .revalidate(
                        &self.inner.registry,
                        &self.inner.region_info,
                        self.inner.local_store_id,
                        CapacityDelta::default(),
                    )
                    .err()
            } else {
                None
            };
            match &result {
                Ok(lock_result) => {
                    LOCAL_TXN_CALLBACK_TOTAL.applied.success.inc();
                    let confirmed_intents =
                        confirmed_pessimistic_lock_intents(new_intents, &request, lock_result);
                    if !confirmed_intents.is_empty() || !is_first_lock {
                        self.record_pessimistic_lock_obligation(
                            confirmed_intents,
                            primary,
                            effective_for_update_ts,
                            request.lock_ttl_millis,
                        );
                    }
                }
                Err(error) if error.is_undetermined() => {
                    LOCAL_TXN_CALLBACK_TOTAL.lost.undetermined.inc();
                    self.record_pessimistic_lock_obligation(
                        new_intents,
                        primary,
                        effective_for_update_ts,
                        request.lock_ttl_millis,
                    );
                    self.mark_undetermined();
                }
                Err(_) => {
                    LOCAL_TXN_CALLBACK_TOTAL.applied.storage_error.inc();
                }
            }
            if let Some(error) = post_apply_error {
                result = Err(error);
            }
            return result;
        }
    }

    fn record_pessimistic_lock_obligation(
        &mut self,
        intents: Vec<PessimisticLockIntent>,
        primary: Vec<u8>,
        for_update_ts: TimeStamp,
        lock_ttl_millis: u64,
    ) {
        self.pessimistic_locks.record(intents);
        if self.pessimistic_primary.is_none() {
            self.pessimistic_primary = Some(primary);
        }
        self.pessimistic_for_update_ts = cmp::max(self.pessimistic_for_update_ts, for_update_ts);
        self.pessimistic_lock_ttl_millis =
            cmp::max(self.pessimistic_lock_ttl_millis, lock_ttl_millis);
    }

    async fn acquire_prototype_local_locks(
        &mut self,
        request: PessimisticLockRequest,
        new_intents: Vec<PessimisticLockIntent>,
        primary: Vec<u8>,
    ) -> Result<PessimisticLockBatchResult> {
        let lock_table = self
            .inner
            .prototype_local_lock_table
            .clone()
            .expect("prototype local lock path requires its lock table");
        let wait_timeout = request
            .wait_timeout_millis
            .map(Duration::from_millis)
            .unwrap_or(self.inner.config.drain_timeout.0);
        let wait_deadline = Instant::now() + wait_timeout;
        let mut new_keys = new_intents
            .iter()
            .map(|intent| intent.key.clone())
            .collect::<Vec<_>>();
        new_keys.sort();

        // Acquire one key at a time so cancellation drops every completed guard.
        // The shared LockTable bulk API cannot safely be cancelled mid-batch.
        let mut new_guards = Vec::with_capacity(new_keys.len());
        for key in &new_keys {
            let remaining = wait_deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(Error::LocalLockWaitTimeout);
            }
            let lock = Box::pin(lock_table.lock_key(key));
            match select(lock, Delay::new(remaining)).await {
                Either::Left((guard, _timeout)) => new_guards.push(guard),
                Either::Right((_elapsed, _lock)) => return Err(Error::LocalLockWaitTimeout),
            }
        }

        // A timestamp allocated after ownership observes the previous local
        // owner's applied commit and is the conflict boundary for external writers.
        let local_grant = self.inner.leases.allocate_local_timestamp()?;
        let read_ts = cmp::max(request.for_update_ts, local_grant.start_ts());
        if read_ts >= self.max_commit_ts() {
            return Err(Error::InvalidPessimisticLock {
                reason: PessimisticLockValidation::ForUpdateTimestamp,
            });
        }

        let context = self.pin.context();
        let storage = self.inner.storage.clone();
        let control = self.inner.control.clone();
        let reads = request.intents.iter().map(|intent| {
            let context = context.clone();
            let storage = storage.clone();
            let control = control.clone();
            let key = intent.key.clone();
            let evaluate_key = intent.need_value || intent.should_not_exist;
            let buffered_value = match self.journal.lookup(&intent.key) {
                JournalLookup::Unmodified => None,
                JournalLookup::Value(value) => Some(Some(value.clone())),
                JournalLookup::Deleted => Some(None),
            };
            async move {
                if !evaluate_key {
                    return Ok(None);
                }
                if let Some(value) = buffered_value {
                    return Ok(value);
                }
                loop {
                    let result = storage
                        .get(context.clone(), key.clone(), read_ts)
                        .await
                        .map(|(value, _statistics)| value)
                        .map_err(Error::from);
                    if !result
                        .as_ref()
                        .err()
                        .is_some_and(Error::is_retryable_snapshot_lock)
                    {
                        return result;
                    }
                    let remaining = wait_deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        return Err(Error::LocalLockWaitTimeout);
                    }
                    Delay::new(cmp::min(SNAPSHOT_LOCK_RETRY_INTERVAL, remaining)).await;
                    control.ensure_running()?;
                }
            }
        });
        let evaluated_values = try_join_all(reads).await?;
        if request
            .intents
            .iter()
            .zip(&evaluated_values)
            .any(|(intent, value)| intent.should_not_exist && value.is_some())
        {
            return Err(Error::LocalKeyAlreadyExists);
        }
        self.pin.revalidate(
            &self.inner.registry,
            &self.inner.region_info,
            self.inner.local_store_id,
            CapacityDelta::default(),
        )?;
        let values = request
            .intents
            .iter()
            .zip(evaluated_values)
            .map(|(intent, value)| intent.need_value.then_some(value).flatten())
            .collect();
        let result = PessimisticLockBatchResult::new(
            &request.intents,
            values,
            self.inner.config.max_mutation_bytes.0,
            read_ts,
        )
        .map_err(|reason| Error::InvalidPessimisticLock { reason })?;
        let confirmed_intents = confirmed_pessimistic_lock_intents(new_intents, &request, &result);
        let confirmed_keys = confirmed_intents
            .iter()
            .map(|intent| &intent.key)
            .collect::<HashSet<_>>();
        new_guards.retain(|guard| confirmed_keys.contains(guard.key()));
        self.prototype_local_lock_guards.extend(new_guards);
        if !confirmed_intents.is_empty() || !self.pessimistic_locks.is_empty() {
            self.record_pessimistic_lock_obligation(
                confirmed_intents,
                primary,
                read_ts,
                request.lock_ttl_millis,
            );
        }
        Ok(result)
    }

    fn commit_transaction(mut self) -> futures::future::BoxFuture<'static, Result<CommitResult>>
    where
        E: 'static,
        L: 'static,
        F: 'static,
        R: 'static,
    {
        Box::pin(async move {
            let started = Instant::now();
            let mode = self.mode;
            let control = self.inner.control.clone();
            let mut result = self.commit_transaction_inner().await;
            if result.is_err()
                && self.state != TransactionState::Undetermined
                && self.pending_prewrite_rollback.is_empty()
            {
                self.state = TransactionState::RollingBack;
                result = match self.cleanup_pessimistic_locks().await {
                    Ok(()) => {
                        control.evidence.record_rollback(started.elapsed());
                        match mode {
                            TransactionMode::Optimistic => {
                                LOCAL_TXN_STATE_TOTAL.optimistic.rolled_back.inc();
                            }
                            TransactionMode::Pessimistic => {
                                LOCAL_TXN_STATE_TOTAL.pessimistic.rolled_back.inc();
                            }
                        }
                        result
                    }
                    Err(error) => {
                        if !error.is_undetermined() {
                            self.schedule_retained_pessimistic_cleanup();
                        }
                        Err(error)
                    }
                }
            }
            record_commit_result(&control.evidence, mode, started.elapsed(), &result);
            result
        })
    }

    async fn commit_transaction_inner(&mut self) -> Result<CommitResult> {
        let _operation = self.inner.control.acquire_operation()?;
        self.ensure_active(TransactionOperation::Commit)?;
        self.state = TransactionState::Committing;
        match self.mode {
            TransactionMode::Optimistic => {
                LOCAL_TXN_STATE_TOTAL.optimistic.committing.inc();
            }
            TransactionMode::Pessimistic => {
                LOCAL_TXN_STATE_TOTAL.pessimistic.committing.inc();
            }
        }

        self.pin.revalidate(
            &self.inner.registry,
            &self.inner.region_info,
            self.inner.local_store_id,
            CapacityDelta::default(),
        )?;
        if self.journal.is_empty() {
            if !self.pessimistic_locks.is_empty() {
                return Err(Error::StrictOnePcFallback);
            }
            self.state = TransactionState::Committed;
            return Ok(CommitResult::read_only());
        }
        if self.mode == TransactionMode::Pessimistic
            && !self.journal.obligations_match(&self.pessimistic_locks)
        {
            return Err(Error::InvalidPessimisticLock {
                reason: PessimisticLockValidation::LockSetMismatch,
            });
        }

        let journal = std::mem::replace(
            &mut self.journal,
            MutationJournal::new(&self.inner.config, self.inner.recovery_bytes_per_second),
        );
        let frozen = journal.freeze(self.mode);
        if self.pin.is_catalog_transition() {
            self.pin.revalidate(
                &self.inner.registry,
                &self.inner.region_info,
                self.inner.local_store_id,
                frozen.capacity_delta,
            )?;
        } else {
            require_capacity(
                self.inner
                    .registry
                    .admit_growth(self.pin.region_id(), frozen.capacity_delta)?,
            )?;
            self.pin.revalidate(
                &self.inner.registry,
                &self.inner.region_info,
                self.inner.local_store_id,
                CapacityDelta::default(),
            )?;
        }

        let mutation_count = frozen.mutations.len();
        let mutation_keys = frozen.mutations.keys();
        let primary = frozen
            .mutations
            .first_key()
            .ok_or(Error::StrictOnePcFallback)?
            .to_raw()
            .map_err(|_| Error::InvalidKeyEncoding)?;
        let transaction_size = u64::try_from(mutation_count).unwrap_or(u64::MAX);
        let context = self.pin.context();
        let local_commit_ts = if self.inner.prototype_local_lock_table.is_some() {
            Some(self.inner.leases.allocate_local_timestamp()?.start_ts())
        } else {
            None
        };
        let mut command: TypedCommand<PrewriteResult> = match frozen.mutations {
            FrozenMutations::Optimistic(mutations) => Prewrite::new(
                mutations,
                primary,
                self.start_ts(),
                DEFAULT_LOCAL_TRANSACTION_LOCK_TTL_MILLIS,
                false,
                transaction_size,
                TimeStamp::zero(),
                self.max_commit_ts(),
                None,
                true,
                AssertionLevel::Off,
                Vec::new(),
                context,
            ),
            FrozenMutations::Pessimistic(mut mutations) => {
                if self.inner.prototype_local_lock_table.is_some() {
                    for (_, action) in &mut mutations {
                        *action = SkipPessimisticCheck;
                    }
                }
                PrewritePessimistic::new(
                    mutations,
                    self.pessimistic_primary.clone().unwrap_or(primary),
                    self.start_ts(),
                    self.pessimistic_lock_ttl_millis,
                    self.pessimistic_for_update_ts,
                    transaction_size,
                    TimeStamp::zero(),
                    self.max_commit_ts(),
                    None,
                    true,
                    AssertionLevel::Off,
                    Vec::new(),
                    context,
                )
            }
        };
        if let Some(commit_ts) = local_commit_ts {
            match &mut command.cmd {
                Command::Prewrite(prewrite) => {
                    prewrite.set_local_one_pc_commit_ts(commit_ts);
                }
                Command::PrewritePessimistic(prewrite) => {
                    prewrite.set_local_one_pc_commit_ts(commit_ts);
                }
                _ => unreachable!("local transaction builds only prewrite commands"),
            }
        }

        let callback = self.inner.control.register_callback()?;
        LOCAL_TXN_CALLBACK_TOTAL.queued.success.inc();
        let callback_slot = Arc::new(Mutex::new(Some(callback)));
        let (sender, receiver) = oneshot::channel();
        if let Err(source) = self.inner.storage.sched_txn_command_on_applied(
            command,
            Box::new(move |result| {
                let _ = sender.send(result);
            }),
        ) {
            if let Some(callback) = callback_slot.lock().take() {
                callback.not_submitted();
            }
            LOCAL_TXN_CALLBACK_TOTAL.queued.storage_error.inc();
            return Err(Error::from(source));
        }
        LOCAL_TXN_CALLBACK_TOTAL.submitted.success.inc();

        let callback_result =
            match select(receiver, Delay::new(self.inner.config.drain_timeout.0)).await {
                Either::Left((Ok(result), _timeout)) => result,
                Either::Left((Err(_), _timeout)) => {
                    if let Some(callback) = callback_slot.lock().take() {
                        callback.undetermined();
                    }
                    LOCAL_TXN_CALLBACK_TOTAL.lost.undetermined.inc();
                    self.mark_undetermined();
                    return Err(Error::Undetermined);
                }
                Either::Right((_elapsed, _receiver)) => {
                    if let Some(callback) = callback_slot.lock().take() {
                        callback.undetermined();
                    }
                    LOCAL_TXN_CALLBACK_TOTAL.lost.undetermined.inc();
                    self.mark_undetermined();
                    return Err(Error::Undetermined);
                }
            };
        let prewrite_result = callback_result.map_err(Error::from);
        if let Some(callback) = callback_slot.lock().take() {
            if prewrite_result
                .as_ref()
                .err()
                .is_some_and(Error::is_undetermined)
            {
                callback.undetermined();
            } else {
                callback.complete();
            }
        }
        let prewrite_result = match prewrite_result {
            Ok(result) => result,
            Err(error) => {
                if error.is_undetermined() {
                    self.mark_undetermined();
                    LOCAL_TXN_CALLBACK_TOTAL.lost.undetermined.inc();
                } else {
                    LOCAL_TXN_CALLBACK_TOTAL.applied.storage_error.inc();
                }
                return Err(error);
            }
        };
        LOCAL_TXN_CALLBACK_TOTAL.applied.success.inc();

        if !prewrite_result.locks.is_empty() {
            for lock in prewrite_result.locks {
                lock.map_err(Error::from)?;
            }
            return Err(Error::StrictOnePcFallback);
        }
        let commit_ts = prewrite_result.one_pc_commit_ts;
        if commit_ts.is_zero() {
            self.state = TransactionState::RollingBack;
            self.pending_prewrite_rollback = mutation_keys;
            self.cleanup_prewrite_locks().await?;
            self.pessimistic_locks.clear();
            return Err(Error::StrictOnePcFallback);
        }
        if commit_ts <= self.start_ts() || commit_ts > self.max_commit_ts() {
            self.mark_undetermined();
            return Err(Error::InvalidOnePcCommitTimestamp);
        }

        let post_apply_pin = post_apply_pin_status(self.pin.revalidate(
            &self.inner.registry,
            &self.inner.region_info,
            self.inner.local_store_id,
            CapacityDelta::default(),
        ));
        self.state = TransactionState::Committed;
        self.pessimistic_locks.clear();
        self.prototype_local_lock_guards.clear();
        CommitResult::one_phase(commit_ts, post_apply_pin).ok_or(Error::InvalidOnePcCommitTimestamp)
    }

    fn rollback_transaction(mut self) -> futures::future::BoxFuture<'static, Result<()>>
    where
        E: 'static,
        L: 'static,
        F: 'static,
        R: 'static,
    {
        Box::pin(async move {
            let started = Instant::now();
            let mode = self.mode;
            let control = self.inner.control.clone();
            let result = self.rollback_transaction_inner().await;
            record_rollback_result(&control.evidence, mode, started.elapsed(), &result);
            result
        })
    }

    async fn rollback_transaction_inner(&mut self) -> Result<()> {
        let _operation = self.inner.control.acquire_operation()?;
        self.ensure_active(TransactionOperation::Rollback)?;
        self.state = TransactionState::RollingBack;
        match self.mode {
            TransactionMode::Optimistic => LOCAL_TXN_STATE_TOTAL.optimistic.rolling_back.inc(),
            TransactionMode::Pessimistic => LOCAL_TXN_STATE_TOTAL.pessimistic.rolling_back.inc(),
        }
        if let Err(error) = self.cleanup_pessimistic_locks().await {
            if !error.is_undetermined() {
                self.state = TransactionState::Active;
            }
            return Err(error);
        }
        self.state = TransactionState::RolledBack;
        Ok(())
    }

    async fn cleanup_prewrite_locks(&mut self) -> Result<()> {
        let command = Rollback::new(
            self.pending_prewrite_rollback.clone(),
            self.start_ts(),
            false,
            self.pin.context(),
        );
        match schedule_cleanup_on_applied(&self.inner, command, self.inner.config.drain_timeout.0)
            .await
        {
            Ok(()) => {
                self.pending_prewrite_rollback.clear();
                Ok(())
            }
            Err(error) => {
                if error.is_undetermined() {
                    self.mark_undetermined();
                }
                Err(error)
            }
        }
    }

    async fn cleanup_pessimistic_locks(&mut self) -> Result<()> {
        if self.pessimistic_locks.is_empty() {
            return Ok(());
        }
        if self.inner.prototype_local_lock_table.is_some() {
            self.prototype_local_lock_guards.clear();
            self.pessimistic_locks.clear();
            return Ok(());
        }
        self.pin.revalidate(
            &self.inner.registry,
            &self.inner.region_info,
            self.inner.local_store_id,
            CapacityDelta::default(),
        )?;
        let command = PessimisticRollback::new(
            self.pessimistic_locks.keys(),
            self.start_ts(),
            self.pessimistic_for_update_ts,
            None,
            self.pin.context(),
        );
        match schedule_cleanup_on_applied(&self.inner, command, self.inner.config.drain_timeout.0)
            .await
        {
            Ok(results) => {
                for result in results {
                    result.map_err(Error::from)?;
                }
                self.pessimistic_locks.clear();
                Ok(())
            }
            Err(error) => {
                if error.is_undetermined() {
                    self.mark_undetermined();
                }
                Err(error)
            }
        }
    }

    fn savepoint(&mut self) -> Result<Savepoint> {
        let started = Instant::now();
        let _operation = self.inner.control.acquire_operation()?;
        self.ensure_active(TransactionOperation::Savepoint)?;
        let result = self.journal.savepoint();
        let elapsed = started.elapsed();
        LOCAL_TXN_DURATION_SECONDS
            .savepoint
            .observe(elapsed.as_secs_f64());
        match &result {
            Ok(_) => {
                LOCAL_TXN_OPERATION_TOTAL.savepoint.success.inc();
                self.inner
                    .control
                    .evidence
                    .record_sample(EvidenceOperation::Savepoint, elapsed);
            }
            Err(error) => record_local_operation_error(
                &self.inner.control.evidence,
                TransactionOperation::Savepoint,
                error,
            ),
        }
        result
    }

    fn rollback_to_savepoint(&mut self, savepoint: Savepoint) -> Result<()> {
        let started = Instant::now();
        let _operation = self.inner.control.acquire_operation()?;
        self.ensure_active(TransactionOperation::Savepoint)?;
        let result = self.journal.rollback_to_savepoint(savepoint);
        let elapsed = started.elapsed();
        LOCAL_TXN_DURATION_SECONDS
            .savepoint
            .observe(elapsed.as_secs_f64());
        match &result {
            Ok(_) => {
                LOCAL_TXN_OPERATION_TOTAL.savepoint.success.inc();
                self.inner
                    .control
                    .evidence
                    .record_sample(EvidenceOperation::Savepoint, elapsed);
            }
            Err(error) => record_local_operation_error(
                &self.inner.control.evidence,
                TransactionOperation::Savepoint,
                error,
            ),
        }
        result
    }

    fn mutate(
        &mut self,
        key: Key,
        mutation: impl FnOnce(&mut MutationJournal, Key) -> Result<()>,
    ) -> Result<()> {
        let started = Instant::now();
        let _operation = self.inner.control.acquire_operation()?;
        self.ensure_active(TransactionOperation::Mutate)?;
        if self.pin.is_catalog_transition() {
            self.pin.revalidate(
                &self.inner.registry,
                &self.inner.region_info,
                self.inner.local_store_id,
                self.journal.capacity_delta(),
            )?;
        }
        self.pin.validate_key(&key)?;
        let result = mutation(&mut self.journal, key);
        let elapsed = started.elapsed();
        LOCAL_TXN_DURATION_SECONDS
            .mutate
            .observe(elapsed.as_secs_f64());
        match &result {
            Ok(_) => {
                LOCAL_TXN_OPERATION_TOTAL.mutate.success.inc();
                self.inner
                    .control
                    .evidence
                    .record_sample(EvidenceOperation::Mutate, elapsed);
            }
            Err(error) => record_local_operation_error(
                &self.inner.control.evidence,
                TransactionOperation::Mutate,
                error,
            ),
        }
        result
    }

    fn ensure_active(&self, operation: TransactionOperation) -> Result<()> {
        if self.state == TransactionState::Active {
            Ok(())
        } else {
            Err(Error::InvalidState {
                state: self.state,
                operation,
            })
        }
    }
}

async fn schedule_cleanup_on_applied<E, L, F, R, T>(
    inner: &Arc<RuntimeInner<E, L, F, R>>,
    command: TypedCommand<T>,
    timeout: Duration,
) -> Result<T>
where
    E: Engine + Sync,
    L: LockManager,
    F: KvFormat,
    R: RegionInfoProvider,
    T: StorageCallbackType + Send + 'static,
{
    let callback = inner.control.register_cleanup_callback()?;
    LOCAL_TXN_CALLBACK_TOTAL.queued.success.inc();
    let callback_slot = Arc::new(Mutex::new(Some(callback)));
    let (sender, receiver) = oneshot::channel();
    if let Err(source) = inner.storage.sched_txn_command_on_applied(
        command,
        Box::new(move |result| {
            let _ = sender.send(result);
        }),
    ) {
        if let Some(callback) = callback_slot.lock().take() {
            callback.not_submitted();
        }
        LOCAL_TXN_CALLBACK_TOTAL.queued.storage_error.inc();
        return Err(Error::from(source));
    }
    LOCAL_TXN_CALLBACK_TOTAL.submitted.success.inc();

    let callback_result = match select(receiver, Delay::new(timeout)).await {
        Either::Left((Ok(result), _timeout)) => result,
        Either::Left((Err(_), _timeout)) => {
            if let Some(callback) = callback_slot.lock().take() {
                callback.undetermined();
            }
            LOCAL_TXN_CALLBACK_TOTAL.cleanup.undetermined.inc();
            return Err(Error::Undetermined);
        }
        Either::Right((_timeout, _receiver)) => {
            if let Some(callback) = callback_slot.lock().take() {
                callback.undetermined();
            }
            LOCAL_TXN_CALLBACK_TOTAL.cleanup.undetermined.inc();
            return Err(Error::Undetermined);
        }
    };
    let result = callback_result.map_err(Error::from);
    if let Some(callback) = callback_slot.lock().take() {
        if result.as_ref().err().is_some_and(Error::is_undetermined) {
            callback.undetermined();
            LOCAL_TXN_CALLBACK_TOTAL.cleanup.undetermined.inc();
        } else {
            callback.complete();
            match &result {
                Ok(_) => LOCAL_TXN_CALLBACK_TOTAL.cleanup.success.inc(),
                Err(_) => LOCAL_TXN_CALLBACK_TOTAL.cleanup.storage_error.inc(),
            }
        }
    }
    result
}

impl<E, L, F, R> LocalTransaction for RegionTransaction<E, L, F, R>
where
    E: Engine + Sync + 'static,
    L: LockManager + 'static,
    F: KvFormat + 'static,
    R: RegionInfoProvider + 'static,
{
    fn start_ts(&self) -> TimeStamp {
        RegionTransaction::start_ts(self)
    }

    fn state(&self) -> TransactionState {
        RegionTransaction::state(self)
    }

    fn group(&self) -> &super::PinnedTableGroup {
        self.pin.group()
    }

    fn validate_locality(&self) -> Result<()> {
        let _operation = self.inner.control.acquire_operation()?;
        self.ensure_active(TransactionOperation::ValidateLocality)?;
        self.pin.revalidate(
            &self.inner.registry,
            &self.inner.region_info,
            self.inner.local_store_id,
            CapacityDelta::default(),
        )
    }

    fn get(&mut self, key: Key) -> futures::future::BoxFuture<'_, Result<Option<Value>>> {
        self.get_value(key)
    }

    fn scan(
        &mut self,
        request: super::ScanRequest,
    ) -> futures::future::BoxFuture<'_, Result<Vec<txn_types::KvPair>>> {
        self.scan_values(request)
    }

    fn acquire_pessimistic_locks(
        &mut self,
        request: PessimisticLockRequest,
    ) -> futures::future::BoxFuture<'_, Result<PessimisticLockBatchResult>> {
        RegionTransaction::acquire_pessimistic_locks(self, request)
    }

    fn put(&mut self, key: Key, value: Value) -> Result<()> {
        RegionTransaction::put(self, key, value)
    }

    fn insert(&mut self, key: Key, value: Value) -> Result<()> {
        RegionTransaction::insert(self, key, value)
    }

    fn delete(&mut self, key: Key) -> Result<()> {
        RegionTransaction::delete(self, key)
    }

    fn lock_key(&mut self, key: Key) -> Result<()> {
        RegionTransaction::lock_key(self, key)
    }

    fn savepoint(&mut self) -> Result<Savepoint> {
        RegionTransaction::savepoint(self)
    }

    fn rollback_to_savepoint(&mut self, savepoint: Savepoint) -> Result<()> {
        RegionTransaction::rollback_to_savepoint(self, savepoint)
    }

    fn commit(self: Box<Self>) -> futures::future::BoxFuture<'static, Result<CommitResult>> {
        (*self).commit_transaction()
    }

    fn rollback(self: Box<Self>) -> futures::future::BoxFuture<'static, Result<()>> {
        (*self).rollback_transaction()
    }
}

impl<E, L, F, R> LocalTransactionApi for LocalTransactionRuntime<E, L, F, R>
where
    E: Engine + Sync + 'static,
    L: LockManager + 'static,
    F: KvFormat + 'static,
    R: RegionInfoProvider + 'static,
{
    fn prefetch_leases(&self) -> futures::future::BoxFuture<'_, Result<LeaseBudget>> {
        Box::pin(LocalTransactionRuntime::prefetch_leases(self))
    }

    fn start_measurement(&self) -> Result<MeasurementEpoch> {
        LocalTransactionRuntime::start_measurement(self)
    }

    fn stop_measurement(&self, epoch: MeasurementEpoch) -> Result<EvidenceSnapshot> {
        LocalTransactionRuntime::stop_measurement(self, epoch)
    }

    fn allocate_object_id(&self) -> Result<u64> {
        LocalTransactionRuntime::allocate_object_id(self)
    }

    fn table_group_identity(&self, region_id: u64) -> Result<LocalTableGroupIdentity> {
        LocalTransactionRuntime::table_group_identity(self, region_id)
    }

    fn begin(
        &self,
        request: BeginRequest,
    ) -> futures::future::BoxFuture<'_, Result<Box<dyn LocalTransaction>>> {
        Box::pin(async move {
            self.begin_transaction(request)
                .await
                .map(|transaction| Box::new(transaction) as Box<dyn LocalTransaction>)
        })
    }

    fn begin_catalog_transition(
        &self,
        request: super::CatalogTransitionRequest,
    ) -> futures::future::BoxFuture<'_, Result<Box<dyn LocalTransaction>>> {
        Box::pin(async move {
            self.begin_catalog_transition_transaction(request)
                .await
                .map(|transaction| Box::new(transaction) as Box<dyn LocalTransaction>)
        })
    }

    fn evidence(&self) -> EvidenceSnapshot {
        LocalTransactionRuntime::evidence(self)
    }

    fn capacity_evidence(&self, region_id: u64) -> Result<CapacityEvidence> {
        LocalTransactionRuntime::capacity_evidence(self, region_id)
    }

    fn shutdown(&self) -> futures::future::BoxFuture<'_, Result<ShutdownReport>> {
        Box::pin(LocalTransactionRuntime::shutdown(self))
    }
}

fn empty_pessimistic_lock_result(
    request: &PessimisticLockRequest,
    maximum_value_bytes: u64,
) -> Result<PessimisticLockBatchResult> {
    PessimisticLockBatchResult::new(
        &request.intents,
        vec![None; request.intents.len()],
        maximum_value_bytes,
        request.for_update_ts,
    )
    .map_err(|reason| Error::InvalidPessimisticLock { reason })
}

struct PreparedPessimisticLockRequest {
    command_indices: Vec<usize>,
    result_positions: Vec<usize>,
    return_values: bool,
}

impl PreparedPessimisticLockRequest {
    fn new(intents: &[PessimisticLockIntent]) -> Result<Self> {
        let mut command_indices: Vec<usize> = Vec::with_capacity(intents.len());
        let mut result_positions: Vec<usize> = Vec::with_capacity(intents.len());
        let mut command_positions: HashMap<&Key, usize> = HashMap::with_capacity(intents.len());
        for (request_index, intent) in intents.iter().enumerate() {
            if let Some(command_position) = command_positions.get(&intent.key).copied() {
                let existing = &intents[command_indices[command_position]];
                if existing.should_not_exist
                    || existing.need_value
                    || intent.should_not_exist
                    || intent.need_value
                {
                    return Err(Error::InvalidPessimisticLock {
                        reason: PessimisticLockValidation::DuplicateIntent,
                    });
                }
                result_positions.push(command_position);
                continue;
            }
            let command_position = command_indices.len();
            command_positions.insert(&intent.key, command_position);
            result_positions.push(command_position);
            command_indices.push(request_index);
        }
        Ok(Self {
            return_values: command_indices
                .iter()
                .any(|index| intents[*index].need_value),
            command_indices,
            result_positions,
        })
    }

    fn command_intents(&self, intents: &[PessimisticLockIntent]) -> Vec<PessimisticLockIntent> {
        self.command_indices
            .iter()
            .map(|index| intents[*index].clone())
            .collect()
    }

    fn requires_storage_evaluation(&self, intents: &[PessimisticLockIntent]) -> bool {
        self.return_values
            || self
                .command_indices
                .iter()
                .any(|index| intents[*index].should_not_exist)
    }
}

fn validate_pessimistic_lock_result(
    result: crate::storage::Result<crate::storage::Result<PessimisticLockResults>>,
    request_intents: &[PessimisticLockIntent],
    prepared_request: &PreparedPessimisticLockRequest,
    maximum_value_bytes: u64,
    for_update_ts: TimeStamp,
) -> Result<PessimisticLockBatchResult> {
    let results = result.map_err(Error::from)?.map_err(Error::from)?;
    fail_point!("local_txn_corrupt_pessimistic_lock_result", |kind| {
        let reason = match kind.as_deref() {
            Some("kind") => PessimisticLockValidation::ResultKind,
            Some("bytes") => PessimisticLockValidation::ResultBytes,
            _ => PessimisticLockValidation::ResultCount,
        };
        Err(Error::InvalidPessimisticLock { reason })
    });
    if results.0.len() != prepared_request.command_indices.len() {
        return Err(Error::InvalidPessimisticLock {
            reason: PessimisticLockValidation::ResultCount,
        });
    }
    let mut returned_value_bytes = 0_u64;
    let mut command_values = Vec::with_capacity(results.0.len());
    for (result, command_index) in results.0.into_iter().zip(&prepared_request.command_indices) {
        let intent = &request_intents[*command_index];
        let value = match result {
            PessimisticLockKeyResult::Failed(source) => {
                return Err(Error::StorageShared { source });
            }
            PessimisticLockKeyResult::Value(value) if prepared_request.return_values => {
                if let Some(value) = &value {
                    returned_value_bytes = returned_value_bytes
                        .checked_add(u64::try_from(value.len()).map_err(|_| {
                            Error::InvalidPessimisticLock {
                                reason: PessimisticLockValidation::ResultBytes,
                            }
                        })?)
                        .ok_or(Error::InvalidPessimisticLock {
                            reason: PessimisticLockValidation::ResultBytes,
                        })?;
                    if returned_value_bytes > maximum_value_bytes {
                        return Err(Error::InvalidPessimisticLock {
                            reason: PessimisticLockValidation::ResultBytes,
                        });
                    }
                }
                if intent.need_value { value } else { None }
            }
            PessimisticLockKeyResult::Empty if !prepared_request.return_values => None,
            PessimisticLockKeyResult::Empty
            | PessimisticLockKeyResult::Value(_)
            | PessimisticLockKeyResult::Existence(_)
            | PessimisticLockKeyResult::LockedWithConflict { .. }
            | PessimisticLockKeyResult::Waiting => {
                return Err(Error::InvalidPessimisticLock {
                    reason: PessimisticLockValidation::ResultKind,
                });
            }
        };
        command_values.push(value);
    }

    let values = prepared_request
        .result_positions
        .iter()
        .enumerate()
        .map(|(request_index, command_position)| {
            if request_intents[request_index].need_value {
                command_values[*command_position].take()
            } else {
                None
            }
        })
        .collect();
    PessimisticLockBatchResult::new(request_intents, values, maximum_value_bytes, for_update_ts)
        .map_err(|reason| Error::InvalidPessimisticLock { reason })
}

fn confirmed_pessimistic_lock_intents(
    candidates: Vec<PessimisticLockIntent>,
    request: &PessimisticLockRequest,
    result: &PessimisticLockBatchResult,
) -> Vec<PessimisticLockIntent> {
    if !request.lock_only_if_exists {
        return candidates;
    }
    let locked_keys = request
        .intents
        .iter()
        .zip(result.values())
        .filter_map(|(intent, value)| value.as_ref().map(|_| &intent.key))
        .collect::<HashSet<_>>();
    candidates
        .into_iter()
        .filter(|intent| locked_keys.contains(&intent.key))
        .collect()
}

fn post_apply_pin_status(result: Result<()>) -> PostApplyPinStatus {
    match result {
        Ok(()) => PostApplyPinStatus::Current,
        Err(Error::StalePin { mismatch }) => PostApplyPinStatus::Stale(mismatch),
        Err(_) => PostApplyPinStatus::Unavailable,
    }
}

fn record_commit_result(
    evidence: &Evidence,
    mode: TransactionMode,
    elapsed: Duration,
    result: &Result<CommitResult>,
) {
    LOCAL_TXN_DURATION_SECONDS
        .commit
        .observe(elapsed.as_secs_f64());
    match result {
        Ok(commit) => {
            LOCAL_TXN_OPERATION_TOTAL.commit.success.inc();
            match mode {
                TransactionMode::Optimistic => LOCAL_TXN_STATE_TOTAL.optimistic.committed.inc(),
                TransactionMode::Pessimistic => LOCAL_TXN_STATE_TOTAL.pessimistic.committed.inc(),
            }
            if commit.used_one_pc() {
                LOCAL_TXN_COMMIT_TOTAL.one.one_pc.inc();
            } else {
                LOCAL_TXN_COMMIT_TOTAL.zero.read_only.inc();
            }
            evidence.record_commit(*commit, elapsed);
            match commit.post_apply_pin() {
                PostApplyPinStatus::Current => {}
                PostApplyPinStatus::Stale(mismatch) => {
                    evidence.record_error();
                    match mismatch {
                        PinMismatch::Authority
                        | PinMismatch::MetadataVersion
                        | PinMismatch::TransitionOperation
                        | PinMismatch::MembershipVersion
                        | PinMismatch::AuthorityGeneration => {
                            LOCAL_TXN_PATH_TOTAL.stale_authority.inc();
                        }
                        PinMismatch::RegionEpoch => LOCAL_TXN_PATH_TOTAL.stale_epoch.inc(),
                        PinMismatch::RegionRange => LOCAL_TXN_PATH_TOTAL.stale_range.inc(),
                        PinMismatch::LeaderRole | PinMismatch::LeaderPeer => {
                            LOCAL_TXN_PATH_TOTAL.stale_leader.inc();
                        }
                        PinMismatch::Store => LOCAL_TXN_PATH_TOTAL.stale_store.inc(),
                        PinMismatch::Keyspace => LOCAL_TXN_PATH_TOTAL.wrong_keyspace.inc(),
                    }
                }
                PostApplyPinStatus::Unavailable => evidence.record_error(),
            }
        }
        Err(error) if error.is_undetermined() => {
            LOCAL_TXN_OPERATION_TOTAL.commit.undetermined.inc();
            LOCAL_TXN_COMMIT_TOTAL.one.undetermined.inc();
            match mode {
                TransactionMode::Optimistic => {
                    LOCAL_TXN_STATE_TOTAL.optimistic.undetermined.inc();
                }
                TransactionMode::Pessimistic => {
                    LOCAL_TXN_STATE_TOTAL.pessimistic.undetermined.inc();
                }
            }
            evidence.record_error();
        }
        Err(Error::StrictOnePcFallback) => {
            LOCAL_TXN_OPERATION_TOTAL.commit.one_pc_fallback.inc();
            LOCAL_TXN_COMMIT_TOTAL.one.fallback.inc();
            evidence.record_error();
        }
        Err(Error::Storage { .. }) | Err(Error::StorageShared { .. }) => {
            LOCAL_TXN_OPERATION_TOTAL.commit.storage_error.inc();
            evidence.record_error();
        }
        Err(Error::LimitExceeded { .. }) => {
            LOCAL_TXN_OPERATION_TOTAL.commit.limit_exceeded.inc();
            evidence.record_error();
        }
        Err(Error::InvalidState { .. }) => {
            LOCAL_TXN_OPERATION_TOTAL.commit.invalid_state.inc();
            evidence.record_error();
        }
        Err(_) => {
            LOCAL_TXN_OPERATION_TOTAL.commit.unavailable.inc();
            evidence.record_error();
        }
    }
}

fn record_rollback_result(
    evidence: &Evidence,
    mode: TransactionMode,
    elapsed: Duration,
    result: &Result<()>,
) {
    LOCAL_TXN_DURATION_SECONDS
        .rollback
        .observe(elapsed.as_secs_f64());
    match result {
        Ok(()) => {
            LOCAL_TXN_OPERATION_TOTAL.rollback.success.inc();
            match mode {
                TransactionMode::Optimistic => LOCAL_TXN_STATE_TOTAL.optimistic.rolled_back.inc(),
                TransactionMode::Pessimistic => {
                    LOCAL_TXN_STATE_TOTAL.pessimistic.rolled_back.inc();
                }
            }
            evidence.record_rollback(elapsed);
        }
        Err(error) if error.is_undetermined() => {
            LOCAL_TXN_OPERATION_TOTAL.rollback.undetermined.inc();
            match mode {
                TransactionMode::Optimistic => LOCAL_TXN_STATE_TOTAL.optimistic.undetermined.inc(),
                TransactionMode::Pessimistic => {
                    LOCAL_TXN_STATE_TOTAL.pessimistic.undetermined.inc();
                }
            }
            evidence.record_error();
        }
        Err(Error::Storage { .. }) | Err(Error::StorageShared { .. }) => {
            LOCAL_TXN_OPERATION_TOTAL.rollback.storage_error.inc();
            evidence.record_error();
        }
        Err(Error::InvalidState { .. }) => {
            LOCAL_TXN_OPERATION_TOTAL.rollback.invalid_state.inc();
            evidence.record_error();
        }
        Err(_) => {
            LOCAL_TXN_OPERATION_TOTAL.rollback.unavailable.inc();
            evidence.record_error();
        }
    }
}

fn record_pessimistic_lock_result(
    evidence: &Evidence,
    elapsed: Duration,
    result: &Result<PessimisticLockBatchResult>,
) {
    LOCAL_TXN_DURATION_SECONDS
        .pessimistic_lock
        .observe(elapsed.as_secs_f64());
    match result {
        Ok(_) => {
            LOCAL_TXN_OPERATION_TOTAL.pessimistic_lock.success.inc();
            LOCAL_TXN_PATH_TOTAL.hit.inc();
            evidence.record_sample(EvidenceOperation::PessimisticLock, elapsed);
        }
        Err(Error::InvalidState { .. }) | Err(Error::InvalidMode { .. }) => {
            LOCAL_TXN_OPERATION_TOTAL
                .pessimistic_lock
                .invalid_state
                .inc();
            evidence.record_error();
        }
        Err(Error::LimitExceeded { .. }) => {
            LOCAL_TXN_OPERATION_TOTAL
                .pessimistic_lock
                .limit_exceeded
                .inc();
            evidence.record_error();
        }
        Err(Error::StalePin { mismatch }) => {
            LOCAL_TXN_OPERATION_TOTAL.pessimistic_lock.stale_pin.inc();
            match mismatch {
                PinMismatch::Authority
                | PinMismatch::MetadataVersion
                | PinMismatch::TransitionOperation
                | PinMismatch::MembershipVersion
                | PinMismatch::AuthorityGeneration => {
                    LOCAL_TXN_PATH_TOTAL.stale_authority.inc();
                }
                PinMismatch::RegionEpoch => LOCAL_TXN_PATH_TOTAL.stale_epoch.inc(),
                PinMismatch::RegionRange => LOCAL_TXN_PATH_TOTAL.stale_range.inc(),
                PinMismatch::LeaderRole | PinMismatch::LeaderPeer => {
                    LOCAL_TXN_PATH_TOTAL.stale_leader.inc();
                }
                PinMismatch::Store => LOCAL_TXN_PATH_TOTAL.stale_store.inc(),
                PinMismatch::Keyspace => LOCAL_TXN_PATH_TOTAL.wrong_keyspace.inc(),
            }
            evidence.record_error();
        }
        Err(error) if error.is_undetermined() => {
            LOCAL_TXN_OPERATION_TOTAL
                .pessimistic_lock
                .undetermined
                .inc();
            evidence.record_error();
        }
        Err(Error::Storage { .. }) | Err(Error::StorageShared { .. }) => {
            LOCAL_TXN_OPERATION_TOTAL
                .pessimistic_lock
                .storage_error
                .inc();
            evidence.record_error();
        }
        Err(Error::Capacity { failure }) => {
            match failure {
                CapacityFailure::Unknown => {
                    LOCAL_TXN_OPERATION_TOTAL
                        .pessimistic_lock
                        .capacity_unknown
                        .inc();
                    LOCAL_TXN_PATH_TOTAL.capacity_unknown.inc();
                }
                CapacityFailure::Throttle => {
                    LOCAL_TXN_OPERATION_TOTAL
                        .pessimistic_lock
                        .capacity_throttle
                        .inc();
                    LOCAL_TXN_PATH_TOTAL.capacity_throttle.inc();
                }
                CapacityFailure::Reject => {
                    LOCAL_TXN_OPERATION_TOTAL
                        .pessimistic_lock
                        .capacity_reject
                        .inc();
                    LOCAL_TXN_PATH_TOTAL.capacity_reject.inc();
                }
            }
            evidence.record_error();
        }
        Err(_) => {
            LOCAL_TXN_OPERATION_TOTAL.pessimistic_lock.unavailable.inc();
            evidence.record_error();
        }
    }
}

fn require_capacity(decision: AdmissionDecision) -> Result<()> {
    match decision {
        AdmissionDecision::Admit => Ok(()),
        AdmissionDecision::Unknown { .. } => Err(Error::Capacity {
            failure: CapacityFailure::Unknown,
        }),
        AdmissionDecision::Throttle { .. } => Err(Error::Capacity {
            failure: CapacityFailure::Throttle,
        }),
        AdmissionDecision::Reject { .. } => Err(Error::Capacity {
            failure: CapacityFailure::Reject,
        }),
    }
}

fn record_begin_error(evidence: &Evidence, error: &Error) {
    evidence.record_error();
    match error {
        Error::Disabled => {
            LOCAL_TXN_OPERATION_TOTAL.begin.disabled.inc();
            LOCAL_TXN_PATH_TOTAL.disabled.inc();
        }
        Error::NotReady { .. } => {
            LOCAL_TXN_OPERATION_TOTAL.begin.unavailable.inc();
            LOCAL_TXN_PATH_TOTAL.not_ready.inc();
        }
        Error::ShuttingDown => {
            LOCAL_TXN_OPERATION_TOTAL.begin.unavailable.inc();
            LOCAL_TXN_PATH_TOTAL.shutdown.inc();
        }
        Error::Registry { .. } => {
            LOCAL_TXN_OPERATION_TOTAL.begin.unavailable.inc();
            LOCAL_TXN_PATH_TOTAL.registry_unavailable.inc();
        }
        Error::RegionUnavailable => {
            LOCAL_TXN_OPERATION_TOTAL.begin.unavailable.inc();
            LOCAL_TXN_PATH_TOTAL.region_unavailable.inc();
        }
        Error::NotLocalLeader => {
            LOCAL_TXN_OPERATION_TOTAL.begin.unavailable.inc();
            LOCAL_TXN_PATH_TOTAL.not_local_leader.inc();
        }
        Error::Capacity { failure } => match failure {
            CapacityFailure::Unknown => {
                LOCAL_TXN_OPERATION_TOTAL.begin.capacity_unknown.inc();
                LOCAL_TXN_PATH_TOTAL.capacity_unknown.inc();
            }
            CapacityFailure::Throttle => {
                LOCAL_TXN_OPERATION_TOTAL.begin.capacity_throttle.inc();
                LOCAL_TXN_PATH_TOTAL.capacity_throttle.inc();
            }
            CapacityFailure::Reject => {
                LOCAL_TXN_OPERATION_TOTAL.begin.capacity_reject.inc();
                LOCAL_TXN_PATH_TOTAL.capacity_reject.inc();
            }
        },
        Error::LeaseUnavailable { .. } => {
            LOCAL_TXN_OPERATION_TOTAL.begin.unavailable.inc();
            LOCAL_TXN_PATH_TOTAL.lease_unavailable.inc();
        }
        Error::LeaseExhausted { .. } => {
            LOCAL_TXN_OPERATION_TOTAL.begin.unavailable.inc();
            LOCAL_TXN_PATH_TOTAL.lease_exhausted.inc();
        }
        Error::LimitExceeded { .. } => {
            LOCAL_TXN_OPERATION_TOTAL.begin.limit_exceeded.inc();
        }
        _ => {
            LOCAL_TXN_OPERATION_TOTAL.begin.unavailable.inc();
        }
    }
}

fn record_local_operation_error(
    evidence: &Evidence,
    operation: TransactionOperation,
    error: &Error,
) {
    evidence.record_error();
    match (operation, error) {
        (TransactionOperation::Mutate, Error::LimitExceeded { .. }) => {
            LOCAL_TXN_OPERATION_TOTAL.mutate.limit_exceeded.inc();
        }
        (TransactionOperation::Mutate, Error::InvalidState { .. }) => {
            LOCAL_TXN_OPERATION_TOTAL.mutate.invalid_state.inc();
        }
        (TransactionOperation::Savepoint, Error::LimitExceeded { .. }) => {
            LOCAL_TXN_OPERATION_TOTAL.savepoint.limit_exceeded.inc();
        }
        (TransactionOperation::Savepoint, Error::InvalidState { .. }) => {
            LOCAL_TXN_OPERATION_TOTAL.savepoint.invalid_state.inc();
        }
        (TransactionOperation::Mutate, _) => {
            LOCAL_TXN_OPERATION_TOTAL.mutate.unavailable.inc();
        }
        (TransactionOperation::Savepoint, _) => {
            LOCAL_TXN_OPERATION_TOTAL.savepoint.unavailable.inc();
        }
        _ => unreachable!("local journal operations are mutate or savepoint"),
    }
}

fn record_read_error(evidence: &Evidence, operation: TransactionOperation, error: &Error) {
    evidence.record_error();
    if let Some(error_class) = error.storage_error_class() {
        let operation_label = match operation {
            TransactionOperation::Get => "get",
            TransactionOperation::Scan => "scan",
            _ => unreachable!("read error helper only handles get and scan"),
        };
        LOCAL_TXN_STORAGE_ERROR_TOTAL_VEC
            .with_label_values(&[operation_label, error_class.metric_label()])
            .inc();
    }
    let counters = match operation {
        TransactionOperation::Get => &LOCAL_TXN_OPERATION_TOTAL.get,
        TransactionOperation::Scan => &LOCAL_TXN_OPERATION_TOTAL.scan,
        _ => unreachable!("read error helper only handles get and scan"),
    };
    match error {
        Error::InvalidState { .. } => counters.invalid_state.inc(),
        Error::LimitExceeded { .. } => counters.limit_exceeded.inc(),
        Error::StalePin { mismatch } => {
            counters.stale_pin.inc();
            match mismatch {
                PinMismatch::Authority
                | PinMismatch::MetadataVersion
                | PinMismatch::TransitionOperation
                | PinMismatch::MembershipVersion
                | PinMismatch::AuthorityGeneration => {
                    LOCAL_TXN_PATH_TOTAL.stale_authority.inc();
                }
                PinMismatch::RegionEpoch => LOCAL_TXN_PATH_TOTAL.stale_epoch.inc(),
                PinMismatch::RegionRange => LOCAL_TXN_PATH_TOTAL.stale_range.inc(),
                PinMismatch::LeaderRole | PinMismatch::LeaderPeer => {
                    LOCAL_TXN_PATH_TOTAL.stale_leader.inc();
                }
                PinMismatch::Store => LOCAL_TXN_PATH_TOTAL.stale_store.inc(),
                PinMismatch::Keyspace => LOCAL_TXN_PATH_TOTAL.wrong_keyspace.inc(),
            }
        }
        Error::Registry { .. } => {
            counters.unavailable.inc();
            LOCAL_TXN_PATH_TOTAL.registry_unavailable.inc();
        }
        Error::RegionUnavailable => {
            counters.unavailable.inc();
            LOCAL_TXN_PATH_TOTAL.region_unavailable.inc();
        }
        Error::KeyOutsideRegion | Error::InvalidRange => {
            counters.unavailable.inc();
            LOCAL_TXN_PATH_TOTAL.key_outside_region.inc();
        }
        Error::Storage { .. } => counters.storage_error.inc(),
        Error::ShuttingDown => {
            counters.unavailable.inc();
            LOCAL_TXN_PATH_TOTAL.shutdown.inc();
        }
        _ => counters.unavailable.inc(),
    }
}

fn limit_error(limit: LimitKind, actual: u64, maximum: u64) -> Error {
    Error::LimitExceeded {
        limit,
        actual,
        maximum,
    }
}

fn saturating_increment(counter: &AtomicU64) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
        Some(value.saturating_add(1))
    });
}

fn saturating_increment_usize(counter: &AtomicUsize) {
    saturating_add_usize(counter, 1);
}

fn saturating_add_usize(counter: &AtomicUsize, delta: usize) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
        Some(value.saturating_add(delta))
    });
}

fn duration_nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

fn usize_to_u64(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use std::{
        future::Future,
        sync::{Arc, Mutex as StdMutex, mpsc::channel},
        task::{Context as TaskContext, Poll},
        time::Instant as StdInstant,
    };

    use api_version::ApiV2;
    use cloud_server::mock_kv_engine::TestKvEngine;
    use error_code::ErrorCodeExt;
    use futures::{executor::block_on, task::noop_waker};
    use kvengine::{ShardMeta, ShardRange};
    use kvproto::{
        kvrpcpb::IsolationLevel,
        metapb::{Peer, Region, RegionEpoch, TableGroupRegionMeta},
        table_grouppb::{
            CapacityBudget, CapacityLimitAction, CapacityState, CapacityStatus, CapacityUsage,
            PlacementIntent, SplitPolicy, SplitPolicyMode, TableGroup, TableGroupIdentity,
            TableGroupMember, TableGroupMembership, TableGroupOperation, TableGroupOperationKind,
            TableGroupRegionBinding, TableGroupState,
        },
    };
    use raft::StateRole;
    use raftstore::{coprocessor::RegionInfo, store::TxnExt};
    use rfstore::store::table_group::CapacitySample;
    use test_pd_client::TestPdClient;
    use tikv_util::{
        box_err,
        config::{ReadableDuration, ReadableSize},
    };
    use txn_types::Mutation;

    use super::*;
    use crate::storage::{
        MockLockManager, TestStorageBuilder, TxnTestEngine,
        lock_manager::LockWaitToken,
        txn::commands::{Command, Commit, Prewrite},
    };

    const KEYSPACE_ID: u32 = kvengine::test_engine::KEYSPACE_ID;
    const REGION_ID: u64 = 1;
    const TABLE_GROUP_ID: u64 = 9001;
    const REGION_VERSION: u64 = 1;
    const LOCAL_STORE_ID: u64 = 11;

    #[test]
    fn prototype_local_lock_ownership_requires_exact_opt_in() {
        assert!(prototype_local_lock_ownership_enabled(Some(OsStr::new(
            "1"
        ))));
        for value in [
            None,
            Some(OsStr::new("")),
            Some(OsStr::new("0")),
            Some(OsStr::new("true")),
        ] {
            assert!(!prototype_local_lock_ownership_enabled(value));
        }
    }
    const LEADER_PEER_ID: u64 = 101;

    #[derive(Clone)]
    struct TestRegionInfoProvider {
        current: Arc<StdMutex<Option<RegionInfo>>>,
    }

    impl RegionInfoProvider for TestRegionInfoProvider {
        fn find_region_by_id(&self, region_id: u64) -> Option<RegionInfo> {
            self.current
                .lock()
                .unwrap()
                .as_ref()
                .filter(|current| current.region.get_id() == region_id)
                .cloned()
        }
    }

    type TestRuntime = LocalTransactionRuntime<
        TxnTestEngine<TestKvEngine>,
        MockLockManager,
        ApiV2,
        TestRegionInfoProvider,
    >;

    fn control(max_concurrency: usize, max_callbacks: usize) -> Arc<RuntimeControl> {
        let config = LocalTransactionConfig {
            enabled: true,
            max_concurrent_transactions: max_concurrency,
            max_pending_callbacks: max_callbacks,
            max_evidence_samples: 2,
            measurement_enabled: true,
            ..LocalTransactionConfig::default()
        };
        let control = RuntimeControl::new(&config);
        control
            .state
            .store(RuntimeState::Running as u8, Ordering::Release);
        control
    }

    fn runtime(max_concurrency: usize, capacity_value: Option<u64>) -> TestRuntime {
        runtime_with_scan_bytes(
            max_concurrency,
            capacity_value,
            LocalTransactionConfig::default().max_scan_bytes,
        )
    }

    fn runtime_with_scan_bytes(
        max_concurrency: usize,
        capacity_value: Option<u64>,
        max_scan_bytes: ReadableSize,
    ) -> TestRuntime {
        runtime_with_lock_manager(max_concurrency, capacity_value, max_scan_bytes).0
    }

    fn runtime_with_lock_manager(
        max_concurrency: usize,
        capacity_value: Option<u64>,
        max_scan_bytes: ReadableSize,
    ) -> (TestRuntime, MockLockManager) {
        runtime_with_lock_manager_and_state(
            max_concurrency,
            capacity_value,
            max_scan_bytes,
            false,
            false,
        )
    }

    fn prototype_local_lock_runtime(
        max_concurrency: usize,
        capacity_value: Option<u64>,
    ) -> TestRuntime {
        runtime_with_lock_manager_and_state(
            max_concurrency,
            capacity_value,
            LocalTransactionConfig::default().max_scan_bytes,
            false,
            true,
        )
        .0
    }

    fn transition_runtime(max_concurrency: usize, capacity_value: Option<u64>) -> TestRuntime {
        runtime_with_lock_manager_and_state(
            max_concurrency,
            capacity_value,
            LocalTransactionConfig::default().max_scan_bytes,
            true,
            false,
        )
        .0
    }

    fn runtime_with_lock_manager_and_state(
        max_concurrency: usize,
        capacity_value: Option<u64>,
        max_scan_bytes: ReadableSize,
        transition_pending: bool,
        prototype_local_lock_ownership: bool,
    ) -> (TestRuntime, MockLockManager) {
        let (region, shard, group) = ready_group(CapacityLimitAction::CapacityLimitActionReject);
        let registry = TableGroupRegistry::new();
        registry
            .publish_applied_from_meta(&region, &shard, group.clone())
            .unwrap();
        if let Some(value) = capacity_value {
            registry
                .observe_capacity(
                    REGION_ID,
                    CapacitySample::new(
                        capacity_usage(value),
                        Instant::now(),
                        Duration::from_secs(60),
                    ),
                )
                .unwrap();
        }
        let provider = TestRegionInfoProvider {
            current: Arc::new(StdMutex::new(Some(RegionInfo::new(
                region.clone(),
                StateRole::Leader,
                LEADER_PEER_ID,
            )))),
        };
        let lock_manager = MockLockManager::new();
        let test_engine = TestKvEngine::new().unwrap();
        if transition_pending {
            let mut prepared = group;
            make_membership_transition_pending(&mut prepared);
            let live_shard = test_engine.engine.get_shard(REGION_ID).unwrap();
            registry
                .observe_authority(&region, live_shard.as_ref(), prepared)
                .unwrap();
        }
        let storage_builder =
            TestStorageBuilder::<TestKvEngine, MockLockManager, ApiV2>::from_engine_and_lock_mgr(
                test_engine,
                lock_manager.clone(),
            );
        storage_builder
            .pipelined_pessimistic_lock
            .store(true, Ordering::Relaxed);
        storage_builder
            .in_memory_pessimistic_lock
            .store(true, Ordering::Relaxed);
        let txn_ext = Arc::new(TxnExt::default());
        txn_ext.max_ts_sync_status.store(1, Ordering::SeqCst);
        txn_ext.pessimistic_locks.write().version = REGION_VERSION;
        let storage = storage_builder.build_for_txn(txn_ext).unwrap();
        let config = LocalTransactionConfig {
            enabled: true,
            measurement_enabled: true,
            max_concurrent_transactions: max_concurrency,
            timestamp_lease_windows: 1,
            timestamp_lease_count: 64,
            id_lease_windows: 1,
            id_lease_count: 64,
            drain_timeout: ReadableDuration::millis(100),
            max_evidence_samples: 16,
            max_scan_bytes,
            ..LocalTransactionConfig::default()
        };
        let runtime = LocalTransactionRuntime::new_with_prototype_local_lock_ownership(
            storage,
            Arc::new(TestPdClient::new(1, false)),
            registry,
            provider,
            LOCAL_STORE_ID,
            100,
            config,
            prototype_local_lock_ownership,
        )
        .unwrap();
        (runtime, lock_manager)
    }

    fn make_membership_transition_pending(group: &mut TableGroup) {
        group.set_metadata_version(3);
        group.set_status_version(3);
        group.set_state(TableGroupState::TableGroupStateUpdatingMembership);
        group.mut_region_binding().set_applied_metadata_version(2);

        let mut prepared = TableGroupMembership::default();
        prepared.set_version(2);
        let mut member = TableGroupMember::default();
        member.set_table_id(1001);
        member.mut_index_ids().extend([2001, 2002]);
        prepared.mut_members().push(member);
        group.set_prepared_membership(prepared);

        let mut operation = TableGroupOperation::default();
        operation.set_token(b"membership-token".to_vec());
        operation.set_kind(TableGroupOperationKind::TableGroupOperationKindUpdateMembership);
        operation.set_base_metadata_version(2);
        operation.set_target_metadata_version(3);
        group.set_pending_operation(operation);
    }

    fn ready_group(action: CapacityLimitAction) -> (Region, ShardMeta, TableGroup) {
        let (start, end) = ApiV2::get_txn_keyspace_range(KEYSPACE_ID);
        let mut epoch = RegionEpoch::default();
        epoch.set_version(REGION_VERSION);
        epoch.set_conf_ver(3);

        let mut peer = Peer::default();
        peer.set_id(LEADER_PEER_ID);
        peer.set_store_id(LOCAL_STORE_ID);

        let mut mirror = TableGroupRegionMeta::default();
        mirror.set_keyspace_id(KEYSPACE_ID);
        mirror.set_table_group_id(TABLE_GROUP_ID);
        mirror.set_applied_metadata_version(2);

        let mut region = Region::default();
        region.set_id(REGION_ID);
        region.set_start_key(Key::from_raw(&start).into_encoded());
        region.set_end_key(Key::from_raw(&end).into_encoded());
        region.set_region_epoch(epoch.clone());
        region.mut_peers().push(peer);
        region.set_table_group(mirror);

        let mut shard = ShardMeta::default();
        shard.id = REGION_ID;
        shard.ver = REGION_VERSION;
        shard.range = ShardRange::new(&start, &end);

        let mut identity = TableGroupIdentity::default();
        identity.set_keyspace_id(KEYSPACE_ID);
        identity.set_table_group_id(TABLE_GROUP_ID);
        let mut membership = TableGroupMembership::default();
        membership.set_version(1);
        let mut binding = TableGroupRegionBinding::default();
        binding.set_region_id(REGION_ID);
        binding.set_region_epoch(epoch);
        binding.set_shard_id(REGION_ID);
        binding.set_applied_metadata_version(1);
        let mut policy = SplitPolicy::default();
        policy.set_mode(SplitPolicyMode::SplitPolicyModeForbid);
        let mut budget = CapacityBudget::default();
        budget.set_max_data_bytes(1 << 40);
        budget.set_max_write_bytes_per_second(1 << 40);
        budget.set_max_requests_per_second(1 << 20);
        budget.set_max_raft_log_bytes(1 << 40);
        budget.set_max_snapshot_bytes(1 << 40);
        budget.set_max_recovery_seconds(1 << 20);
        budget.set_limit_action(action);
        let mut status = CapacityStatus::default();
        status.set_state(CapacityState::CapacityStateHealthy);
        let mut placement = PlacementIntent::default();
        placement.set_replica_count(1);

        let mut group = TableGroup::default();
        group.set_identity(identity);
        group.set_metadata_version(2);
        group.set_status_version(2);
        group.set_state(TableGroupState::TableGroupStateActive);
        group.set_active_membership(membership);
        group.set_region_binding(binding);
        group.set_split_policy(policy);
        group.set_capacity_budget(budget);
        group.set_capacity_status(status);
        group.set_placement_intent(placement);
        (region, shard, group)
    }

    fn capacity_usage(value: u64) -> CapacityUsage {
        let mut usage = CapacityUsage::default();
        usage.set_data_bytes(value);
        usage.set_write_bytes_per_second(value);
        usage.set_requests_per_second(value);
        usage.set_raft_log_bytes(value);
        usage.set_snapshot_bytes(value);
        usage.set_recovery_seconds(value);
        usage
    }

    fn request() -> BeginRequest {
        BeginRequest::new(REGION_ID, TransactionMode::Optimistic, IsolationLevel::Si)
    }

    fn pessimistic_request() -> BeginRequest {
        BeginRequest::new(REGION_ID, TransactionMode::Pessimistic, IsolationLevel::Si)
    }

    fn catalog_transition_request(
        mode: TransactionMode,
    ) -> crate::storage::local_txn::CatalogTransitionRequest {
        catalog_transition_request_for(b"membership-token", 2, 3, 1, 2, mode)
    }

    fn catalog_transition_request_for(
        operation_token: &[u8],
        base_metadata_version: u64,
        target_metadata_version: u64,
        active_membership_version: u64,
        target_membership_version: u64,
        mode: TransactionMode,
    ) -> crate::storage::local_txn::CatalogTransitionRequest {
        crate::storage::local_txn::CatalogTransitionRequest::new(
            REGION_ID,
            operation_token.to_vec(),
            base_metadata_version,
            target_metadata_version,
            active_membership_version,
            target_membership_version,
            mode,
        )
        .unwrap()
    }

    fn assert_catalog_transition_pin_mismatch(
        runtime: &TestRuntime,
        pin: crate::storage::local_txn::CatalogTransitionPin,
        expected: PinMismatch,
    ) {
        assert!(matches!(
            TransactionPin::CatalogTransition(pin).revalidate(
                &runtime.inner.registry,
                &runtime.inner.region_info,
                runtime.inner.local_store_id,
                CapacityDelta::default(),
            ),
            Err(Error::StalePin { mismatch }) if mismatch == expected
        ));
    }

    fn key(suffix: &[u8]) -> Key {
        key_for_keyspace(KEYSPACE_ID, suffix)
    }

    fn key_for_keyspace(keyspace_id: u32, suffix: &[u8]) -> Key {
        let mut raw = ApiV2::get_txn_keyspace_prefix(keyspace_id);
        raw.extend_from_slice(suffix);
        Key::from_raw(&raw)
    }

    fn prewrite(runtime: &TestRuntime, pairs: &[(&[u8], &[u8])], commit: bool) {
        prewrite_at(
            runtime,
            pairs,
            commit,
            TimeStamp::new(10),
            TimeStamp::new(20),
        );
    }

    fn prewrite_at(
        runtime: &TestRuntime,
        pairs: &[(&[u8], &[u8])],
        commit: bool,
        start_ts: TimeStamp,
        commit_ts: TimeStamp,
    ) {
        let mutations = pairs
            .iter()
            .map(|(key_suffix, value)| Mutation::make_put(key(key_suffix), value.to_vec()))
            .collect::<Vec<_>>();
        let keys = mutations
            .iter()
            .map(|mutation| mutation.key().clone())
            .collect::<Vec<_>>();
        let primary = mutations[0].key().to_raw().unwrap();
        let mut command = Prewrite::with_defaults(mutations, primary, start_ts);
        let Command::Prewrite(prewrite) = &mut command.cmd else {
            unreachable!()
        };
        let context = runtime.pin_region(request()).unwrap().context();
        prewrite.ctx = context.clone();
        let (sender, receiver) = channel();
        runtime
            .inner
            .storage
            .sched_txn_command(
                command,
                Box::new(move |result| sender.send(result).unwrap()),
            )
            .unwrap();
        let result = receiver.recv().unwrap().unwrap();
        assert!(result.one_pc_commit_ts.is_zero());
        if commit {
            let (sender, receiver) = channel();
            runtime
                .inner
                .storage
                .sched_txn_command(
                    Commit::new(keys, start_ts, commit_ts, false, false, context),
                    Box::new(move |result| sender.send(result).unwrap()),
                )
                .unwrap();
            receiver.recv().unwrap().unwrap();
        }
    }

    fn wait_for_lock_token(lock_manager: &MockLockManager) -> LockWaitToken {
        let deadline = StdInstant::now() + Duration::from_secs(1);
        loop {
            if let Some(token) = lock_manager.get_all_tokens().into_iter().next() {
                return token;
            }
            assert!(
                StdInstant::now() < deadline,
                "lock waiter was not registered"
            );
            std::thread::yield_now();
        }
    }

    #[test]
    fn catalog_transition_enforces_key_families_and_executes_all_mutations() {
        let runtime = transition_runtime(2, Some(1));
        block_on(runtime.prefetch_leases()).unwrap();
        assert!(matches!(
            block_on(runtime.begin_transaction(request())),
            Err(Error::Registry { .. })
        ));

        let codec =
            crate::storage::table_group_codec::TableGroupKeyCodec::new(KEYSPACE_ID, TABLE_GROUP_ID)
                .unwrap();
        let catalog_key = codec.catalog_root_key().unwrap();
        let row_key = codec.row_key(1001, 0, b"row").unwrap();
        let index_key = codec.secondary_index_key(1001, 0, 2001, b"index").unwrap();
        let catalog_range = codec.catalog_range().unwrap();
        let mut transaction = block_on(runtime.begin_catalog_transition_transaction(
            catalog_transition_request(TransactionMode::Optimistic),
        ))
        .unwrap();

        assert!(matches!(
            transaction.put(row_key.clone(), b"forbidden".to_vec()),
            Err(Error::CatalogKeyRequired)
        ));
        assert!(transaction.journal.is_empty());
        assert!(matches!(
            transaction.put(index_key.clone(), b"forbidden".to_vec()),
            Err(Error::CatalogKeyRequired)
        ));
        assert!(transaction.journal.is_empty());
        assert!(matches!(
            block_on(transaction.get_value(row_key.clone())),
            Err(Error::CatalogKeyRequired)
        ));
        assert!(matches!(
            block_on(transaction.scan_values(super::super::ScanRequest {
                start_key: row_key,
                end_key: catalog_range.end().clone(),
                limit: 4,
                reverse: false,
            })),
            Err(Error::CatalogKeyRequired)
        ));
        assert!(matches!(
            block_on(transaction.scan_values(super::super::ScanRequest {
                start_key: index_key,
                end_key: catalog_range.end().clone(),
                limit: 4,
                reverse: false,
            })),
            Err(Error::CatalogKeyRequired)
        ));

        transaction
            .insert(catalog_key.clone(), b"catalog-record".to_vec())
            .unwrap();
        let commit = block_on(transaction.commit_transaction()).unwrap();
        assert!(commit.used_one_pc());
        assert!(commit.applied());
        assert_eq!(commit.post_apply_pin(), PostApplyPinStatus::Current);

        let mut reader = block_on(runtime.begin_catalog_transition_transaction(
            catalog_transition_request(TransactionMode::Optimistic),
        ))
        .unwrap();
        assert_eq!(
            block_on(reader.get_value(catalog_key.clone())).unwrap(),
            Some(b"catalog-record".to_vec())
        );
        let rows = block_on(reader.scan_values(super::super::ScanRequest {
            start_key: catalog_range.start().clone(),
            end_key: catalog_range.end().clone(),
            limit: 4,
            reverse: false,
        }))
        .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1, b"catalog-record".to_vec());
        assert_eq!(
            block_on(reader.commit_transaction()).unwrap().kind(),
            super::super::CommitKind::ReadOnly
        );

        let mut duplicate = block_on(runtime.begin_catalog_transition_transaction(
            catalog_transition_request(TransactionMode::Optimistic),
        ))
        .unwrap();
        duplicate
            .insert(catalog_key.clone(), b"must-not-overwrite".to_vec())
            .unwrap();
        let duplicate_error = block_on(duplicate.commit_transaction()).unwrap_err();
        assert!(!duplicate_error.is_undetermined());
        assert!(matches!(
            duplicate_error,
            Error::Storage { .. } | Error::StorageShared { .. }
        ));

        let database_key = codec.catalog_database_key(100).unwrap();
        let table_key = codec.catalog_table_bundle_key(1001).unwrap();
        let mut changes = block_on(runtime.begin_catalog_transition_transaction(
            catalog_transition_request(TransactionMode::Optimistic),
        ))
        .unwrap();
        changes
            .put(catalog_key.clone(), b"updated-catalog".to_vec())
            .unwrap();
        changes
            .insert(database_key.clone(), b"database-record".to_vec())
            .unwrap();
        let savepoint = changes.savepoint().unwrap();
        changes.delete(database_key.clone()).unwrap();
        changes
            .insert(table_key.clone(), b"rolled-back-table".to_vec())
            .unwrap();
        changes.rollback_to_savepoint(savepoint).unwrap();
        let commit = block_on(changes.commit_transaction()).unwrap();
        assert!(commit.used_one_pc());
        assert!(commit.applied());

        let mut deletion = block_on(runtime.begin_catalog_transition_transaction(
            catalog_transition_request(TransactionMode::Optimistic),
        ))
        .unwrap();
        deletion.delete(database_key.clone()).unwrap();
        let commit = block_on(deletion.commit_transaction()).unwrap();
        assert!(commit.used_one_pc());
        assert!(commit.applied());

        let mut verify = block_on(runtime.begin_catalog_transition_transaction(
            catalog_transition_request(TransactionMode::Optimistic),
        ))
        .unwrap();
        assert_eq!(
            block_on(verify.get_value(catalog_key)).unwrap(),
            Some(b"updated-catalog".to_vec())
        );
        assert_eq!(block_on(verify.get_value(database_key)).unwrap(), None);
        assert_eq!(block_on(verify.get_value(table_key)).unwrap(), None);
        let rows = block_on(verify.scan_values(super::super::ScanRequest {
            start_key: catalog_range.start().clone(),
            end_key: catalog_range.end().clone(),
            limit: 4,
            reverse: false,
        }))
        .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1, b"updated-catalog".to_vec());
        assert_eq!(
            block_on(verify.commit_transaction()).unwrap().kind(),
            super::super::CommitKind::ReadOnly
        );
    }

    #[test]
    fn catalog_transition_begin_rejects_stale_request_and_missing_capacity() {
        let missing_capacity = transition_runtime(1, None);
        block_on(missing_capacity.prefetch_leases()).unwrap();
        assert!(matches!(
            block_on(missing_capacity.begin_catalog_transition_transaction(
                catalog_transition_request(TransactionMode::Optimistic),
            )),
            Err(Error::Capacity {
                failure: CapacityFailure::Unknown,
            })
        ));

        let runtime = transition_runtime(1, Some(1));
        block_on(runtime.prefetch_leases()).unwrap();
        for (request, expected) in [
            (
                catalog_transition_request_for(
                    b"stale-token",
                    2,
                    3,
                    1,
                    2,
                    TransactionMode::Optimistic,
                ),
                PinMismatch::TransitionOperation,
            ),
            (
                catalog_transition_request_for(
                    b"membership-token",
                    1,
                    2,
                    1,
                    2,
                    TransactionMode::Optimistic,
                ),
                PinMismatch::MetadataVersion,
            ),
            (
                catalog_transition_request_for(
                    b"membership-token",
                    2,
                    3,
                    2,
                    3,
                    TransactionMode::Optimistic,
                ),
                PinMismatch::MembershipVersion,
            ),
        ] {
            assert!(matches!(
                block_on(runtime.begin_catalog_transition_transaction(request)),
                Err(Error::StalePin { mismatch }) if mismatch == expected
            ));
        }
    }

    #[test]
    fn catalog_transition_revalidation_classifies_proof_leader_and_capacity_drift() {
        let runtime = transition_runtime(2, Some(1));
        block_on(runtime.prefetch_leases()).unwrap();
        let request = catalog_transition_request(TransactionMode::Optimistic);
        let pin = runtime.pin_catalog_transition(&request).unwrap();

        let mut changed = pin.clone();
        changed.group.table_group_id += 1;
        assert_catalog_transition_pin_mismatch(&runtime, changed, PinMismatch::Authority);
        let mut changed = pin.clone();
        changed.group.keyspace_id += 1;
        assert_catalog_transition_pin_mismatch(&runtime, changed, PinMismatch::Keyspace);
        let mut changed = pin.clone();
        changed.region_epoch.set_version(REGION_VERSION + 1);
        assert_catalog_transition_pin_mismatch(&runtime, changed, PinMismatch::RegionEpoch);
        let mut changed = pin.clone();
        changed.start_key.push(0);
        assert_catalog_transition_pin_mismatch(&runtime, changed, PinMismatch::RegionRange);
        let mut changed = pin.clone();
        changed.target_metadata_version += 1;
        assert_catalog_transition_pin_mismatch(&runtime, changed, PinMismatch::MetadataVersion);
        let mut changed = pin.clone();
        changed.target_membership_version += 1;
        assert_catalog_transition_pin_mismatch(&runtime, changed, PinMismatch::MembershipVersion);
        let mut changed = pin.clone();
        changed.group.authority_generation += 1;
        assert_catalog_transition_pin_mismatch(&runtime, changed, PinMismatch::AuthorityGeneration);
        let mut changed = pin.clone();
        changed.operation_token_digest[0] ^= 1;
        assert_catalog_transition_pin_mismatch(&runtime, changed, PinMismatch::TransitionOperation);

        let current = runtime
            .inner
            .region_info
            .current
            .lock()
            .unwrap()
            .clone()
            .unwrap();
        *runtime.inner.region_info.current.lock().unwrap() = Some(RegionInfo::new(
            current.region.clone(),
            StateRole::Follower,
            LEADER_PEER_ID,
        ));
        assert_catalog_transition_pin_mismatch(&runtime, pin.clone(), PinMismatch::LeaderRole);
        let mut wrong_store = current.region.clone();
        wrong_store.mut_peers()[0].set_store_id(LOCAL_STORE_ID + 1);
        *runtime.inner.region_info.current.lock().unwrap() = Some(RegionInfo::new(
            wrong_store,
            StateRole::Leader,
            LEADER_PEER_ID,
        ));
        assert_catalog_transition_pin_mismatch(&runtime, pin.clone(), PinMismatch::Store);
        *runtime.inner.region_info.current.lock().unwrap() = Some(current);

        TransactionPin::CatalogTransition(pin.clone())
            .revalidate(
                &runtime.inner.registry,
                &runtime.inner.region_info,
                runtime.inner.local_store_id,
                CapacityDelta::default(),
            )
            .unwrap();
        assert!(runtime.inner.registry.invalidate_capacity(REGION_ID));
        assert!(matches!(
            TransactionPin::CatalogTransition(pin).revalidate(
                &runtime.inner.registry,
                &runtime.inner.region_info,
                runtime.inner.local_store_id,
                CapacityDelta::default(),
            ),
            Err(Error::Capacity {
                failure: CapacityFailure::Unknown,
            })
        ));
    }

    #[test]
    fn catalog_transition_shutdown_rejects_existing_and_new_work() {
        let runtime = Arc::new(transition_runtime(2, Some(1)));
        block_on(runtime.prefetch_leases()).unwrap();
        let request = catalog_transition_request(TransactionMode::Optimistic);
        let mut transaction =
            block_on(runtime.begin_catalog_transition_transaction(request.clone())).unwrap();
        let catalog_key =
            crate::storage::table_group_codec::TableGroupKeyCodec::new(KEYSPACE_ID, TABLE_GROUP_ID)
                .unwrap()
                .catalog_root_key()
                .unwrap();

        let shutdown_runtime = runtime.clone();
        let shutdown = std::thread::spawn(move || block_on(shutdown_runtime.shutdown()));
        let deadline = Instant::now() + Duration::from_secs(1);
        while runtime.state() != RuntimeState::ShuttingDown {
            assert!(Instant::now() < deadline, "shutdown did not start");
            std::thread::yield_now();
        }
        assert!(matches!(
            block_on(runtime.begin_catalog_transition_transaction(request)),
            Err(Error::ShuttingDown)
        ));
        assert!(matches!(
            transaction.put(catalog_key, b"rejected".to_vec()),
            Err(Error::ShuttingDown)
        ));
        drop(transaction);

        let report = shutdown.join().unwrap().unwrap();
        assert_eq!(report.undetermined_callbacks, 0);
        assert_eq!(runtime.state(), RuntimeState::Stopped);
    }

    #[test]
    fn lifecycle_bounds_transactions_operations_and_evidence() {
        let control = control(2, 2);
        let first = control.acquire_transaction().unwrap();
        let second = control.acquire_transaction().unwrap();
        assert!(matches!(
            control.acquire_transaction(),
            Err(Error::LimitExceeded {
                limit: LimitKind::ConcurrentTransactions,
                ..
            })
        ));
        drop(first);
        let _replacement = control.acquire_transaction().unwrap();

        let first_operation = control.acquire_operation().unwrap();
        let second_operation = control.acquire_operation().unwrap();
        assert!(matches!(
            control.acquire_operation(),
            Err(Error::LimitExceeded {
                limit: LimitKind::ConcurrentOperations,
                ..
            })
        ));
        drop((first_operation, second_operation, second));

        control.evidence.record_begin(Duration::from_nanos(1));
        control.evidence.record_begin(Duration::from_nanos(2));
        control.evidence.record_begin(Duration::from_nanos(3));
        let snapshot = control.evidence.snapshot(1, true, 0);
        assert_eq!(snapshot.transactions_begun, 3);
        assert_eq!(snapshot.retained_samples, 2);
    }

    #[test]
    fn shutdown_drains_or_classifies_callbacks_and_rejects_new_work() {
        let control = control(2, 2);
        let not_submitted = control.register_callback().unwrap();
        not_submitted.not_submitted();
        assert_eq!(control.pending_callbacks.load(Ordering::Acquire), 0);
        let drained = control.register_callback().unwrap();
        drained.complete();
        let undetermined = control.register_callback().unwrap();
        undetermined.undetermined();
        let _pending = control.register_callback().unwrap();
        assert!(control.begin_shutdown());
        assert!(matches!(
            control.acquire_operation(),
            Err(Error::ShuttingDown)
        ));
        assert!(matches!(
            control.register_callback(),
            Err(Error::ShuttingDown)
        ));
        control.classify_pending_callbacks();
        control.finish_shutdown();
        assert_eq!(
            control.shutdown_report(),
            ShutdownReport {
                drained_callbacks: 1,
                undetermined_callbacks: 2,
            }
        );
    }

    #[test]
    fn shutdown_wait_is_bounded_when_no_callbacks_exist() {
        let config = LocalTransactionConfig {
            enabled: true,
            drain_timeout: ReadableDuration::millis(1),
            ..LocalTransactionConfig::default()
        };
        let control = RuntimeControl::new(&config);
        assert!(control.begin_shutdown());
        assert_eq!(control.state(), RuntimeState::ShuttingDown);
        control.finish_shutdown();
        assert_eq!(control.state(), RuntimeState::Stopped);
        block_on(Delay::new(Duration::ZERO));
    }

    #[test]
    fn capacity_decisions_map_to_fail_closed_runtime_errors() {
        require_capacity(AdmissionDecision::Admit).unwrap();
        for (decision, expected) in [
            (
                AdmissionDecision::Unknown {
                    dimensions: Vec::new(),
                },
                CapacityFailure::Unknown,
            ),
            (
                AdmissionDecision::Throttle {
                    dimensions: Vec::new(),
                },
                CapacityFailure::Throttle,
            ),
            (
                AdmissionDecision::Reject {
                    dimensions: Vec::new(),
                },
                CapacityFailure::Reject,
            ),
        ] {
            assert!(matches!(
                require_capacity(decision),
                Err(Error::Capacity { failure }) if failure == expected
            ));
        }
    }

    #[test]
    fn pessimistic_lock_callback_flattens_both_storage_error_layers() {
        let intents = vec![PessimisticLockIntent::lock_only(key(b"callback"))];
        let prepared = PreparedPessimisticLockRequest::new(&intents).unwrap();
        let outer = validate_pessimistic_lock_result(
            Err(crate::storage::Error::from(
                crate::storage::ErrorInner::Other(box_err!("outer-sensitive")),
            )),
            &intents,
            &prepared,
            1,
            TimeStamp::new(2),
        )
        .unwrap_err();
        assert!(matches!(outer, Error::Storage { .. }));
        assert!(std::error::Error::source(&outer).is_some());

        let inner = validate_pessimistic_lock_result(
            Ok(Err(crate::storage::Error::from(
                crate::storage::ErrorInner::Other(box_err!("inner-sensitive")),
            ))),
            &intents,
            &prepared,
            1,
            TimeStamp::new(2),
        )
        .unwrap_err();
        assert!(matches!(inner, Error::Storage { .. }));
        assert!(std::error::Error::source(&inner).is_some());

        assert!(matches!(
            validate_pessimistic_lock_result(
                Ok(Ok(PessimisticLockResults::new())),
                &intents,
                &prepared,
                1,
                TimeStamp::new(2),
            ),
            Err(Error::InvalidPessimisticLock {
                reason: PessimisticLockValidation::ResultCount,
            })
        ));

        let undetermined = validate_pessimistic_lock_result(
            Err(crate::storage::Error::from(crate::storage::ErrorInner::Kv(
                tikv_kv::Error::from(tikv_kv::ErrorInner::Undetermined(
                    "unknown-apply".to_owned(),
                )),
            ))),
            &intents,
            &prepared,
            1,
            TimeStamp::new(2),
        )
        .unwrap_err();
        assert!(undetermined.is_undetermined());
        assert!(std::error::Error::source(&undetermined).is_some());
    }

    #[test]
    fn pessimistic_lock_callback_preserves_order_and_rejects_untrusted_results() {
        let intents = vec![
            PessimisticLockIntent::new(key(b"insert"), true, false).unwrap(),
            PessimisticLockIntent::new(key(b"current"), false, true).unwrap(),
            PessimisticLockIntent::lock_only(key(b"lock-only")),
        ];
        let prepared = PreparedPessimisticLockRequest::new(&intents).unwrap();
        let result = validate_pessimistic_lock_result(
            Ok(Ok(PessimisticLockResults(vec![
                PessimisticLockKeyResult::Value(None),
                PessimisticLockKeyResult::Value(Some(b"current-value".to_vec())),
                PessimisticLockKeyResult::Value(None),
            ]))),
            &intents,
            &prepared,
            128,
            TimeStamp::new(2),
        )
        .unwrap();
        assert_eq!(
            result.values(),
            &[None, Some(b"current-value".to_vec()), None]
        );
        assert_eq!(result.retained_value_bytes(), 13);
        assert_eq!(result.for_update_ts(), TimeStamp::new(2));

        for results in [
            PessimisticLockResults::new(),
            PessimisticLockResults(vec![
                PessimisticLockKeyResult::Empty,
                PessimisticLockKeyResult::Empty,
                PessimisticLockKeyResult::Empty,
            ]),
            PessimisticLockResults(vec![
                PessimisticLockKeyResult::Value(None),
                PessimisticLockKeyResult::Value(Some(vec![0; 129])),
                PessimisticLockKeyResult::Value(None),
            ]),
        ] {
            let error = validate_pessimistic_lock_result(
                Ok(Ok(results)),
                &intents,
                &prepared,
                128,
                TimeStamp::new(2),
            )
            .unwrap_err();
            assert!(error.is_undetermined());
        }

        let duplicate_intents = vec![
            PessimisticLockIntent::lock_only(key(b"duplicate")),
            PessimisticLockIntent::lock_only(key(b"duplicate")),
            PessimisticLockIntent::lock_only(key(b"distinct")),
        ];
        let duplicate_prepared = PreparedPessimisticLockRequest::new(&duplicate_intents).unwrap();
        let duplicate_result = validate_pessimistic_lock_result(
            Ok(Ok(PessimisticLockResults(vec![
                PessimisticLockKeyResult::Empty,
                PessimisticLockKeyResult::Empty,
            ]))),
            &duplicate_intents,
            &duplicate_prepared,
            128,
            TimeStamp::new(2),
        )
        .unwrap();
        assert_eq!(duplicate_result.values(), &[None, None, None]);
    }

    #[test]
    fn runtime_exposes_mirror_identity_for_ready_and_pending_catalog_recovery() {
        for runtime in [runtime(1, Some(1)), transition_runtime(1, Some(1))] {
            block_on(runtime.prefetch_leases()).unwrap();
            let identity = runtime.table_group_identity(REGION_ID).unwrap();
            assert_eq!(identity.keyspace_id(), KEYSPACE_ID);
            assert_eq!(identity.table_group_id(), TABLE_GROUP_ID);
            assert_eq!(identity.fragment_id(), 0);
            assert_eq!(identity.region_id(), REGION_ID);
            assert!(!format!("{identity:?}").contains(&TABLE_GROUP_ID.to_string()));
        }
    }

    #[test]
    fn runtime_begin_requires_prefetch_capacity_and_releases_transaction_slots() {
        let runtime = runtime(1, None);
        assert_eq!(runtime.state(), RuntimeState::Starting);
        assert!(matches!(
            block_on(runtime.begin_transaction(request())),
            Err(Error::NotReady {
                state: RuntimeState::Starting,
            })
        ));
        block_on(runtime.prefetch_leases()).unwrap();
        assert_eq!(runtime.state(), RuntimeState::Running);
        assert!(matches!(
            block_on(runtime.begin_transaction(request())),
            Err(Error::Capacity {
                failure: CapacityFailure::Unknown,
            })
        ));
        runtime
            .inner
            .registry
            .observe_capacity(
                REGION_ID,
                CapacitySample::new(capacity_usage(1), Instant::now(), Duration::from_secs(60)),
            )
            .unwrap();

        let mut transaction = block_on(runtime.begin_transaction(request())).unwrap();
        assert!(!transaction.start_ts().is_zero());
        assert!(transaction.max_commit_ts() > transaction.start_ts());
        assert_eq!(transaction.state(), TransactionState::Active);
        assert_eq!(transaction.mode(), TransactionMode::Optimistic);
        assert_eq!(transaction.pin().region_id(), REGION_ID);
        transaction.put(key(b"a"), b"value".to_vec()).unwrap();
        transaction.delete(key(b"b")).unwrap();
        transaction.lock_key(key(b"c")).unwrap();
        let savepoint = transaction.savepoint().unwrap();
        transaction.put(key(b"a"), b"new".to_vec()).unwrap();
        transaction.rollback_to_savepoint(savepoint).unwrap();
        assert!(matches!(
            block_on(runtime.begin_transaction(request())),
            Err(Error::LimitExceeded {
                limit: LimitKind::ConcurrentTransactions,
                ..
            })
        ));
        drop(transaction);
        let _ = block_on(runtime.begin_transaction(request())).unwrap();

        let evidence = runtime.evidence();
        assert_eq!(evidence.transactions_begun, 2);
        assert_eq!(evidence.errors, 3);
        assert!(evidence.retained_samples <= runtime.config().max_evidence_samples);
    }

    #[test]
    fn measurement_and_shutdown_gate_every_new_runtime_operation() {
        let runtime = runtime(2, Some(1));
        block_on(runtime.prefetch_leases()).unwrap();
        let epoch = runtime.start_measurement().unwrap();
        assert_ne!(runtime.allocate_object_id().unwrap(), 0);
        let transaction = block_on(runtime.begin_transaction(request())).unwrap();
        assert!(matches!(
            runtime.start_measurement(),
            Err(Error::MeasurementActive)
        ));
        assert!(matches!(
            runtime.stop_measurement(epoch),
            Err(Error::MeasurementActive)
        ));
        drop(transaction);
        let evidence = runtime.stop_measurement(epoch).unwrap();
        assert!(evidence.measurement_valid);
        assert_eq!(evidence.lease_refills, 0);
        assert_eq!(evidence.transactions_begun, 1);

        let mut cancelled = block_on(runtime.begin_transaction(request())).unwrap();
        let callback = runtime.inner.control.register_callback().unwrap();
        let report = block_on(runtime.shutdown()).unwrap();
        assert_eq!(runtime.state(), RuntimeState::Stopped);
        assert_eq!(report.undetermined_callbacks, 1);
        assert!(matches!(
            runtime.allocate_object_id(),
            Err(Error::ShuttingDown)
        ));
        assert!(matches!(
            block_on(runtime.prefetch_leases()),
            Err(Error::ShuttingDown)
        ));
        assert!(matches!(
            block_on(runtime.begin_transaction(request())),
            Err(Error::ShuttingDown)
        ));
        assert!(matches!(
            cancelled.put(key(b"z"), b"value".to_vec()),
            Err(Error::ShuttingDown)
        ));
        callback.complete();
    }

    #[test]
    fn point_and_range_reads_use_storage_and_preserve_local_failures() {
        let runtime = runtime(2, Some(1));
        block_on(runtime.prefetch_leases()).unwrap();
        prewrite(
            &runtime,
            &[(b"a", b"one"), (b"b", b"two"), (b"c", b"three")],
            true,
        );
        let mut transaction = block_on(runtime.begin_transaction(request())).unwrap();
        LocalTransaction::validate_locality(&transaction).unwrap();

        assert_eq!(
            block_on(transaction.get_value(key(b"a"))).unwrap(),
            Some(b"one".to_vec())
        );
        assert!(matches!(
            block_on(transaction.get_value(key_for_keyspace(KEYSPACE_ID + 1, b"a"))),
            Err(Error::KeyOutsideRegion)
        ));
        let oversized_key = key(&vec![b'x'; runtime.config().max_key_size.0 as usize]);
        assert!(matches!(
            block_on(transaction.get_value(oversized_key)),
            Err(Error::LimitExceeded {
                limit: LimitKind::KeyBytes,
                ..
            })
        ));
        let forward = block_on(
            transaction.scan_values(crate::storage::local_txn::ScanRequest {
                start_key: key(b"a"),
                end_key: key(b"z"),
                limit: 10,
                reverse: false,
            }),
        )
        .unwrap();
        assert_eq!(
            forward
                .iter()
                .map(|(_, value)| value.as_slice())
                .collect::<Vec<_>>(),
            vec![b"one".as_slice(), b"two".as_slice(), b"three".as_slice()]
        );
        let reverse = block_on(
            transaction.scan_values(crate::storage::local_txn::ScanRequest {
                start_key: key(b"a"),
                end_key: key(b"z"),
                limit: 10,
                reverse: true,
            }),
        )
        .unwrap();
        assert_eq!(
            reverse
                .iter()
                .map(|(_, value)| value.as_slice())
                .collect::<Vec<_>>(),
            vec![b"three".as_slice(), b"two".as_slice(), b"one".as_slice()]
        );
        assert!(matches!(
            block_on(
                transaction.scan_values(crate::storage::local_txn::ScanRequest {
                    start_key: key(b"a"),
                    end_key: key(b"z"),
                    limit: 0,
                    reverse: false,
                },)
            ),
            Err(Error::LimitExceeded {
                limit: LimitKind::ScanKeys,
                ..
            })
        ));
        assert!(matches!(
            block_on(
                transaction.scan_values(crate::storage::local_txn::ScanRequest {
                    start_key: key(b"a"),
                    end_key: key(b"z"),
                    limit: runtime.config().max_scan_keys + 1,
                    reverse: false,
                },)
            ),
            Err(Error::LimitExceeded {
                limit: LimitKind::ScanKeys,
                ..
            })
        ));
        assert!(matches!(
            block_on(
                transaction.scan_values(crate::storage::local_txn::ScanRequest {
                    start_key: key(b"z"),
                    end_key: key(b"a"),
                    limit: 1,
                    reverse: false,
                },)
            ),
            Err(Error::InvalidRange)
        ));

        let mut current = runtime
            .inner
            .region_info
            .current
            .lock()
            .unwrap()
            .clone()
            .unwrap();
        current.role = StateRole::Follower;
        *runtime.inner.region_info.current.lock().unwrap() = Some(current);
        assert!(matches!(
            LocalTransaction::validate_locality(&transaction),
            Err(Error::StalePin {
                mismatch: crate::storage::local_txn::PinMismatch::LeaderRole,
            })
        ));
        assert!(matches!(
            block_on(transaction.get_value(key(b"a"))),
            Err(Error::StalePin {
                mismatch: crate::storage::local_txn::PinMismatch::LeaderRole,
            })
        ));
        assert!(matches!(
            block_on(transaction.commit_transaction()),
            Err(Error::StalePin {
                mismatch: crate::storage::local_txn::PinMismatch::LeaderRole,
            })
        ));
    }

    #[test]
    fn scan_bytes_and_mvcc_lock_errors_remain_bounded_and_source_preserving() {
        let bounded_runtime = runtime_with_scan_bytes(2, Some(1), ReadableSize(16));
        block_on(bounded_runtime.prefetch_leases()).unwrap();
        let large_value = vec![b'x'; 32];
        prewrite(&bounded_runtime, &[(b"large", &large_value)], true);
        let mut transaction = block_on(bounded_runtime.begin_transaction(request())).unwrap();
        assert!(matches!(
            block_on(
                transaction.scan_values(crate::storage::local_txn::ScanRequest {
                    start_key: key(b"a"),
                    end_key: key(b"z"),
                    limit: 10,
                    reverse: false,
                },)
            ),
            Err(Error::LimitExceeded {
                limit: LimitKind::ScanBytes,
                ..
            })
        ));

        let locked_runtime = runtime(2, Some(1));
        block_on(locked_runtime.prefetch_leases()).unwrap();
        prewrite(&locked_runtime, &[(b"locked", b"value")], false);
        let mut locked_transaction = block_on(locked_runtime.begin_transaction(request())).unwrap();
        let error = block_on(locked_transaction.get_value(key(b"locked"))).unwrap_err();
        assert!(matches!(error, Error::Storage { .. }));
        assert!(std::error::Error::source(&error).is_some());
    }

    #[test]
    fn snapshot_get_waits_for_foreign_prewrite_and_reads_committed_value() {
        let runtime = runtime(2, Some(1));
        block_on(runtime.prefetch_leases()).unwrap();
        prewrite(&runtime, &[(b"foreign-prewrite", b"committed")], false);

        let locked_key = key(b"foreign-prewrite");
        let storage = runtime.inner.storage.clone();
        let context = runtime.pin_region(request()).unwrap().context();
        let commit_key = locked_key.clone();
        let commit_thread = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(10));
            let (sender, receiver) = channel();
            storage
                .sched_txn_command(
                    Commit::new(
                        vec![commit_key],
                        TimeStamp::new(10),
                        TimeStamp::new(20),
                        false,
                        false,
                        context,
                    ),
                    Box::new(move |result| sender.send(result).unwrap()),
                )
                .unwrap();
            receiver.recv().unwrap().unwrap();
        });

        let mut reader = block_on(runtime.begin_transaction(request())).unwrap();
        assert_eq!(
            block_on(reader.get_value(locked_key)).unwrap(),
            Some(b"committed".to_vec())
        );
        commit_thread.join().unwrap();
    }

    #[test]
    fn snapshot_scan_waits_for_foreign_prewrite_and_reads_committed_value() {
        let runtime = runtime(2, Some(1));
        block_on(runtime.prefetch_leases()).unwrap();
        prewrite(&runtime, &[(b"scan-locked", b"committed")], false);

        let locked_key = key(b"scan-locked");
        let mut reader = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let (started_sender, started_receiver) = channel();
        let scan_key = locked_key.clone();
        let scan_thread = std::thread::spawn(move || {
            started_sender.send(()).unwrap();
            block_on(reader.scan_values(super::super::ScanRequest {
                start_key: scan_key,
                end_key: key(b"scan-locked-end"),
                limit: 1,
                reverse: false,
            }))
        });
        started_receiver.recv().unwrap();
        std::thread::sleep(Duration::from_millis(10));
        let context = runtime.pin_region(request()).unwrap().context();
        let (sender, receiver) = channel();
        runtime
            .inner
            .storage
            .sched_txn_command(
                Commit::new(
                    vec![locked_key],
                    TimeStamp::new(10),
                    TimeStamp::new(20),
                    false,
                    false,
                    context,
                ),
                Box::new(move |result| sender.send(result).unwrap()),
            )
            .unwrap();
        receiver.recv().unwrap().unwrap();
        let rows = scan_thread.join().unwrap().unwrap();

        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1, b"committed".to_vec());
    }

    #[test]
    fn pessimistic_locks_are_apply_backed_unique_and_source_preserving() {
        let (runtime, lock_manager) =
            runtime_with_lock_manager(4, Some(1), LocalTransactionConfig::default().max_scan_bytes);
        block_on(runtime.prefetch_leases()).unwrap();

        let mut owner = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let locked_key = key(b"pessimistic");
        let owner_start_ts = owner.start_ts();
        let owner_for_update_ts = owner_start_ts.next();
        let request = PessimisticLockRequest::new(
            vec![locked_key.clone(), locked_key.clone()],
            locked_key.clone(),
            owner_for_update_ts,
            3_000,
            None,
        );
        block_on(owner.acquire_pessimistic_locks(request)).unwrap();
        assert_eq!(owner.pessimistic_locks.len(), 1);

        let duplicate = PessimisticLockRequest::new(
            vec![locked_key.clone()],
            locked_key.clone(),
            owner_for_update_ts,
            3_000,
            None,
        );
        block_on(owner.acquire_pessimistic_locks(duplicate)).unwrap();
        assert_eq!(owner.pessimistic_locks.len(), 1);
        let callbacks_before_invalid_refresh = runtime
            .inner
            .control
            .drained_callbacks
            .load(Ordering::Acquire);
        assert!(matches!(
            block_on(owner.acquire_pessimistic_locks(PessimisticLockRequest::new(
                vec![key(b"lower-timestamp")],
                locked_key.clone(),
                owner_start_ts,
                3_000,
                None,
            ))),
            Err(Error::InvalidPessimisticLock {
                reason: PessimisticLockValidation::ForUpdateTimestamp,
            })
        ));
        assert!(matches!(
            block_on(owner.acquire_pessimistic_locks(PessimisticLockRequest::new(
                vec![key(b"lower-ttl")],
                locked_key.clone(),
                owner_for_update_ts,
                2_999,
                None,
            ))),
            Err(Error::InvalidPessimisticLock {
                reason: PessimisticLockValidation::LockTtl,
            })
        ));
        assert!(matches!(
            block_on(
                owner.acquire_pessimistic_locks(
                    PessimisticLockRequest::with_intents(
                        vec![PessimisticLockIntent::new(locked_key.clone(), false, true).unwrap()],
                        locked_key.clone(),
                        owner_for_update_ts,
                        3_000,
                        None,
                    )
                    .unwrap(),
                )
            ),
            Err(Error::InvalidPessimisticLock {
                reason: PessimisticLockValidation::ConflictingIntent,
            })
        ));
        assert_eq!(
            runtime
                .inner
                .control
                .drained_callbacks
                .load(Ordering::Acquire),
            callbacks_before_invalid_refresh
        );
        let refresh = PessimisticLockRequest::new(
            vec![locked_key.clone()],
            locked_key.clone(),
            owner_for_update_ts,
            4_000,
            None,
        );
        block_on(owner.acquire_pessimistic_locks(refresh)).unwrap();
        assert_eq!(owner.pessimistic_locks.len(), 1);
        assert_eq!(owner.pessimistic_lock_ttl_millis, 4_000);

        let other_primary = key(b"other-primary");
        assert!(matches!(
            block_on(owner.acquire_pessimistic_locks(PessimisticLockRequest::new(
                vec![locked_key.clone()],
                other_primary,
                owner_for_update_ts,
                4_000,
                None,
            ),)),
            Err(Error::InvalidPessimisticLock {
                reason: PessimisticLockValidation::PrimaryKeyMismatch,
            })
        ));

        let mut waiter = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let waiter_start_ts = waiter.start_ts();
        let mut deadlock = Box::pin(
            waiter.acquire_pessimistic_locks(PessimisticLockRequest::new(
                vec![locked_key.clone()],
                locked_key.clone(),
                waiter_start_ts,
                3_000,
                Some(1_000),
            )),
        );
        let waker = noop_waker();
        let mut context = TaskContext::from_waker(&waker);
        assert!(matches!(
            deadlock.as_mut().poll(&mut context),
            Poll::Pending
        ));
        let deadline = StdInstant::now() + Duration::from_secs(1);
        let token = loop {
            if let Some(token) = lock_manager.get_all_tokens().into_iter().next() {
                break token;
            }
            assert!(
                StdInstant::now() < deadline,
                "lock waiter was not registered"
            );
            std::thread::yield_now();
        };
        lock_manager.simulate_deadlock(token);
        let error = block_on(deadlock).unwrap_err();
        assert!(matches!(error, Error::Storage { .. }));
        assert!(
            std::error::Error::source(&error)
                .unwrap()
                .to_string()
                .contains("deadlock")
        );
        assert_eq!(waiter.state(), TransactionState::Active);
        assert!(waiter.pessimistic_locks.is_empty());

        let waiter_start_ts = waiter.start_ts();
        let mut not_found = Box::pin(waiter.acquire_pessimistic_locks(
            PessimisticLockRequest::new(
                vec![locked_key.clone()],
                locked_key,
                waiter_start_ts,
                3_000,
                Some(1_000),
            ),
        ));
        assert!(matches!(
            not_found.as_mut().poll(&mut context),
            Poll::Pending
        ));
        let deadline = StdInstant::now() + Duration::from_secs(1);
        let token = loop {
            if let Some(token) = lock_manager.get_all_tokens().into_iter().next() {
                break token;
            }
            assert!(
                StdInstant::now() < deadline,
                "lock waiter was not registered"
            );
            std::thread::yield_now();
        };
        lock_manager.simulate_pessimistic_lock_not_found(token);
        let error = block_on(not_found).unwrap_err();
        assert!(matches!(error, Error::Storage { .. }));
        assert!(
            std::error::Error::source(&error)
                .unwrap()
                .to_string()
                .contains("pessimistic lock not found")
        );
        assert_eq!(waiter.state(), TransactionState::Active);
        assert!(waiter.pessimistic_locks.is_empty());
    }

    #[test]
    fn pessimistic_lock_intents_read_current_values_and_enforce_insert_absence() {
        let runtime = runtime(3, Some(1));
        block_on(runtime.prefetch_leases()).unwrap();
        prewrite(
            &runtime,
            &[
                (b"existing-current", b"current-value"),
                (b"existing-insert", b"old-value"),
            ],
            true,
        );

        let mut transaction = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let start_ts = transaction.start_ts();
        let request = PessimisticLockRequest::with_intents(
            vec![
                PessimisticLockIntent::new(key(b"absent-insert"), true, false).unwrap(),
                PessimisticLockIntent::new(key(b"existing-current"), false, true).unwrap(),
                PessimisticLockIntent::lock_only(key(b"lock-only")),
            ],
            key(b"existing-current"),
            start_ts,
            3_000,
            None,
        )
        .unwrap();
        let result = block_on(transaction.acquire_pessimistic_locks(request)).unwrap();
        assert_eq!(
            result.values(),
            &[None, Some(b"current-value".to_vec()), None]
        );
        assert_eq!(result.retained_value_bytes(), 13);
        assert_eq!(transaction.pessimistic_locks.len(), 3);
        block_on(transaction.rollback_transaction()).unwrap();

        let mut duplicate = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let duplicate_start_ts = duplicate.start_ts();
        let error = block_on(
            duplicate.acquire_pessimistic_locks(
                PessimisticLockRequest::with_intents(
                    vec![PessimisticLockIntent::new(key(b"existing-insert"), true, false).unwrap()],
                    key(b"existing-insert"),
                    duplicate_start_ts,
                    3_000,
                    None,
                )
                .unwrap(),
            ),
        )
        .unwrap_err();
        assert!(error.is_duplicate_key());
        assert!(!error.is_undetermined());
        assert_eq!(duplicate.state(), TransactionState::Active);
        assert!(duplicate.pessimistic_locks.is_empty());
        block_on(duplicate.rollback_transaction()).unwrap();
    }

    #[test]
    fn current_value_lock_only_if_exists_skips_absent_obligation() {
        let runtime = runtime(1, Some(1));
        block_on(runtime.prefetch_leases()).unwrap();
        let mut transaction = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let start_ts = transaction.start_ts();
        let absent = key(b"absent-current");

        let result = block_on(
            transaction.acquire_pessimistic_locks(
                PessimisticLockRequest::with_existing_intents(
                    vec![PessimisticLockIntent::new(absent.clone(), false, true).unwrap()],
                    absent,
                    start_ts,
                    3_000,
                    None,
                )
                .unwrap(),
            ),
        )
        .unwrap();

        assert_eq!(result.values(), &[None]);
        assert!(transaction.pessimistic_locks.is_empty());
        assert!(transaction.pessimistic_primary.is_none());
        let commit = block_on(transaction.commit_transaction()).unwrap();
        assert_eq!(commit.kind(), super::super::CommitKind::ReadOnly);
        assert_eq!(commit.participant_count(), 0);
    }

    #[test]
    fn pessimistic_lock_wait_returns_latest_value_and_prevents_lost_update() {
        let (runtime, lock_manager) =
            runtime_with_lock_manager(4, Some(1), LocalTransactionConfig::default().max_scan_bytes);
        block_on(runtime.prefetch_leases()).unwrap();
        prewrite(
            &runtime,
            &[(b"counter", b"10"), (b"second-counter", b"20")],
            true,
        );
        let counter_key = key(b"counter");
        let second_counter_key = key(b"second-counter");

        let mut owner = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let owner_start_ts = owner.start_ts();
        let owner_value = block_on(
            owner.acquire_pessimistic_locks(
                PessimisticLockRequest::with_intents(
                    vec![PessimisticLockIntent::new(counter_key.clone(), false, true).unwrap()],
                    counter_key.clone(),
                    owner_start_ts,
                    3_000,
                    None,
                )
                .unwrap(),
            ),
        )
        .unwrap();
        assert_eq!(owner_value.values(), &[Some(b"10".to_vec())]);
        owner.put(counter_key.clone(), b"11".to_vec()).unwrap();

        let mut waiter = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let waiter_start_ts = waiter.start_ts();
        let mut waiting = Box::pin(
            waiter.acquire_pessimistic_locks(
                PessimisticLockRequest::with_intents(
                    vec![PessimisticLockIntent::new(counter_key.clone(), false, true).unwrap()],
                    counter_key.clone(),
                    waiter_start_ts,
                    3_000,
                    Some(1_000),
                )
                .unwrap(),
            ),
        );
        let waker = noop_waker();
        let mut context = TaskContext::from_waker(&waker);
        assert!(matches!(waiting.as_mut().poll(&mut context), Poll::Pending));
        let token = wait_for_lock_token(&lock_manager);

        let owner_commit = block_on(owner.commit_transaction()).unwrap();
        let owner_commit_ts = owner_commit.commit_ts().unwrap();
        lock_manager.simulate_pessimistic_retry(token, owner_commit_ts);
        let latest = block_on(waiting).unwrap();
        assert_eq!(latest.values(), &[Some(b"11".to_vec())]);
        let latest_for_update_ts = latest.for_update_ts();
        assert_eq!(
            latest_for_update_ts,
            cmp::max(waiter_start_ts, owner_commit_ts)
        );
        assert_eq!(waiter.pessimistic_for_update_ts, latest_for_update_ts);

        let second = block_on(
            waiter.acquire_pessimistic_locks(
                PessimisticLockRequest::with_intents(
                    vec![
                        PessimisticLockIntent::new(second_counter_key.clone(), false, true)
                            .unwrap(),
                    ],
                    counter_key.clone(),
                    latest_for_update_ts,
                    3_000,
                    Some(1_000),
                )
                .unwrap(),
            ),
        )
        .unwrap();
        assert_eq!(second.values(), &[Some(b"20".to_vec())]);
        assert_eq!(second.for_update_ts(), latest_for_update_ts);

        waiter.put(counter_key.clone(), b"12".to_vec()).unwrap();
        waiter
            .put(second_counter_key.clone(), b"21".to_vec())
            .unwrap();
        let waiter_commit = block_on(waiter.commit_transaction()).unwrap();
        assert!(waiter_commit.used_one_pc());
        assert!(waiter_commit.applied());

        let mut reader = block_on(runtime.begin_transaction(request())).unwrap();
        assert_eq!(
            block_on(reader.get_value(counter_key)).unwrap(),
            Some(b"12".to_vec())
        );
        assert_eq!(
            block_on(reader.get_value(second_counter_key)).unwrap(),
            Some(b"21".to_vec())
        );
    }

    #[test]
    fn prototype_local_lock_waits_for_apply_and_reads_latest_value() {
        let runtime = prototype_local_lock_runtime(4, Some(1));
        block_on(runtime.prefetch_leases()).unwrap();
        prewrite(&runtime, &[(b"prototype-counter", b"10")], true);
        let counter_key = key(b"prototype-counter");

        let mut owner = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let owner_start_ts = owner.start_ts();
        let owner_value = block_on(
            owner.acquire_pessimistic_locks(
                PessimisticLockRequest::with_intents(
                    vec![PessimisticLockIntent::new(counter_key.clone(), false, true).unwrap()],
                    counter_key.clone(),
                    owner_start_ts,
                    3_000,
                    Some(1_000),
                )
                .unwrap(),
            ),
        )
        .unwrap();
        assert_eq!(owner_value.values(), &[Some(b"10".to_vec())]);
        assert_eq!(owner.prototype_local_lock_guards.len(), 1);
        owner.put(counter_key.clone(), b"11".to_vec()).unwrap();

        let mut waiter = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let waiter_start_ts = waiter.start_ts();
        let mut waiting = Box::pin(
            waiter.acquire_pessimistic_locks(
                PessimisticLockRequest::with_intents(
                    vec![PessimisticLockIntent::new(counter_key.clone(), false, true).unwrap()],
                    counter_key.clone(),
                    waiter_start_ts,
                    3_000,
                    Some(1_000),
                )
                .unwrap(),
            ),
        );
        let waker = noop_waker();
        let mut context = TaskContext::from_waker(&waker);
        assert!(matches!(waiting.as_mut().poll(&mut context), Poll::Pending));

        let owner_commit = block_on(owner.commit_transaction()).unwrap();
        assert!(owner_commit.used_one_pc());
        assert!(owner_commit.applied());
        let latest = block_on(waiting).unwrap();
        assert_eq!(latest.values(), &[Some(b"11".to_vec())]);
        assert!(latest.for_update_ts() > waiter_start_ts);

        waiter.put(counter_key.clone(), b"12".to_vec()).unwrap();
        let waiter_commit = block_on(waiter.commit_transaction()).unwrap();
        assert!(waiter_commit.used_one_pc());
        assert!(waiter_commit.applied());

        let mut reader = block_on(runtime.begin_transaction(request())).unwrap();
        assert_eq!(
            block_on(reader.get_value(counter_key)).unwrap(),
            Some(b"12".to_vec())
        );
    }

    #[test]
    fn prototype_local_lock_reads_buffered_mutations() {
        let runtime = prototype_local_lock_runtime(4, Some(1));
        block_on(runtime.prefetch_leases()).unwrap();
        prewrite(&runtime, &[(b"prototype-row", b"old-row")], true);
        let row_key = key(b"prototype-row");
        let index_key = key(b"prototype-index");

        let mut transaction = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let start_ts = transaction.start_ts();
        let row = block_on(
            transaction.acquire_pessimistic_locks(
                PessimisticLockRequest::with_existing_intents(
                    vec![PessimisticLockIntent::new(row_key.clone(), false, true).unwrap()],
                    row_key.clone(),
                    start_ts,
                    3_000,
                    Some(100),
                )
                .unwrap(),
            ),
        )
        .unwrap();
        assert_eq!(row.values(), &[Some(b"old-row".to_vec())]);
        transaction
            .put(row_key.clone(), b"buffered-row".to_vec())
            .unwrap();

        let current_row = block_on(
            transaction.acquire_pessimistic_locks(
                PessimisticLockRequest::with_existing_intents(
                    vec![PessimisticLockIntent::new(row_key.clone(), false, true).unwrap()],
                    row_key.clone(),
                    transaction.pessimistic_for_update_ts,
                    3_000,
                    Some(100),
                )
                .unwrap(),
            ),
        )
        .unwrap();
        assert_eq!(current_row.values(), &[Some(b"buffered-row".to_vec())]);

        block_on(
            transaction.acquire_pessimistic_locks(
                PessimisticLockRequest::with_intents(
                    vec![PessimisticLockIntent::new(index_key.clone(), true, false).unwrap()],
                    row_key.clone(),
                    transaction.pessimistic_for_update_ts,
                    3_000,
                    Some(100),
                )
                .unwrap(),
            ),
        )
        .unwrap();
        transaction
            .insert(index_key.clone(), b"buffered-index".to_vec())
            .unwrap();

        let current = block_on(
            transaction.acquire_pessimistic_locks(
                PessimisticLockRequest::with_existing_intents(
                    vec![PessimisticLockIntent::new(index_key.clone(), false, true).unwrap()],
                    row_key.clone(),
                    transaction.pessimistic_for_update_ts,
                    3_000,
                    Some(100),
                )
                .unwrap(),
            ),
        )
        .unwrap();
        assert_eq!(current.values(), &[Some(b"buffered-index".to_vec())]);

        transaction.delete(index_key.clone()).unwrap();
        assert!(
            block_on(transaction.commit_transaction())
                .unwrap()
                .used_one_pc()
        );

        let mut reader = block_on(runtime.begin_transaction(request())).unwrap();
        assert_eq!(
            block_on(reader.get_value(row_key)).unwrap(),
            Some(b"buffered-row".to_vec())
        );
        assert_eq!(block_on(reader.get_value(index_key)).unwrap(), None);
        block_on(reader.commit_transaction()).unwrap();
    }

    #[test]
    fn prototype_local_lock_timeout_drops_new_guards_and_preserves_owned_keys() {
        let runtime = prototype_local_lock_runtime(6, Some(1));
        block_on(runtime.prefetch_leases()).unwrap();
        let prior_key = key(b"prototype-a-prior");
        let partial_key = key(b"prototype-b-partial");
        let blocked_key = key(b"prototype-z-blocked");

        let mut owner = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let owner_start_ts = owner.start_ts();
        block_on(owner.acquire_pessimistic_locks(PessimisticLockRequest::new(
            vec![blocked_key.clone()],
            blocked_key.clone(),
            owner_start_ts,
            3_000,
            Some(100),
        )))
        .unwrap();

        let mut waiter = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let waiter_start_ts = waiter.start_ts();
        block_on(
            waiter.acquire_pessimistic_locks(PessimisticLockRequest::new(
                vec![prior_key.clone()],
                prior_key.clone(),
                waiter_start_ts,
                3_000,
                Some(100),
            )),
        )
        .unwrap();
        let waiter_for_update_ts = waiter.pessimistic_for_update_ts;
        let error = block_on(
            waiter.acquire_pessimistic_locks(PessimisticLockRequest::new(
                vec![partial_key.clone(), blocked_key.clone()],
                prior_key.clone(),
                waiter_for_update_ts,
                3_000,
                Some(10),
            )),
        )
        .unwrap_err();
        assert!(matches!(error, Error::LocalLockWaitTimeout));
        assert!(error.is_lock_wait_timeout());
        assert_eq!(waiter.prototype_local_lock_guards.len(), 1);
        assert_eq!(waiter.pessimistic_locks.len(), 1);

        let mut partial_probe = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let partial_probe_start_ts = partial_probe.start_ts();
        block_on(
            partial_probe.acquire_pessimistic_locks(PessimisticLockRequest::new(
                vec![partial_key.clone()],
                partial_key,
                partial_probe_start_ts,
                3_000,
                Some(100),
            )),
        )
        .unwrap();
        block_on(partial_probe.rollback_transaction()).unwrap();

        let mut prior_probe = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let prior_probe_start_ts = prior_probe.start_ts();
        let error = block_on(
            prior_probe.acquire_pessimistic_locks(PessimisticLockRequest::new(
                vec![prior_key.clone()],
                prior_key.clone(),
                prior_probe_start_ts,
                3_000,
                Some(10),
            )),
        )
        .unwrap_err();
        assert!(matches!(error, Error::LocalLockWaitTimeout));
        block_on(prior_probe.rollback_transaction()).unwrap();

        block_on(owner.rollback_transaction()).unwrap();
        block_on(waiter.rollback_transaction()).unwrap();
        let mut replacement = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let replacement_start_ts = replacement.start_ts();
        block_on(
            replacement.acquire_pessimistic_locks(PessimisticLockRequest::new(
                vec![prior_key.clone(), blocked_key.clone()],
                prior_key,
                replacement_start_ts,
                3_000,
                Some(100),
            )),
        )
        .unwrap();
        block_on(replacement.rollback_transaction()).unwrap();
    }

    #[test]
    fn prototype_local_lock_releases_unconfirmed_and_dropped_keys() {
        let runtime = prototype_local_lock_runtime(4, Some(1));
        block_on(runtime.prefetch_leases()).unwrap();
        let absent_key = key(b"prototype-absent");

        let mut observer = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let observer_start_ts = observer.start_ts();
        let absent = block_on(
            observer.acquire_pessimistic_locks(
                PessimisticLockRequest::with_existing_intents(
                    vec![PessimisticLockIntent::new(absent_key.clone(), false, true).unwrap()],
                    absent_key.clone(),
                    observer_start_ts,
                    3_000,
                    Some(100),
                )
                .unwrap(),
            ),
        )
        .unwrap();
        assert_eq!(absent.values(), &[None]);
        assert!(observer.prototype_local_lock_guards.is_empty());
        assert!(observer.pessimistic_locks.is_empty());

        let mut inserter = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let inserter_start_ts = inserter.start_ts();
        block_on(
            inserter.acquire_pessimistic_locks(
                PessimisticLockRequest::with_intents(
                    vec![PessimisticLockIntent::new(absent_key.clone(), true, false).unwrap()],
                    absent_key.clone(),
                    inserter_start_ts,
                    3_000,
                    Some(100),
                )
                .unwrap(),
            ),
        )
        .unwrap();
        inserter
            .insert(absent_key.clone(), b"inserted".to_vec())
            .unwrap();
        block_on(inserter.commit_transaction()).unwrap();
        block_on(observer.commit_transaction()).unwrap();

        let mut duplicate = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let duplicate_start_ts = duplicate.start_ts();
        let error = block_on(
            duplicate.acquire_pessimistic_locks(
                PessimisticLockRequest::with_intents(
                    vec![PessimisticLockIntent::new(absent_key.clone(), true, false).unwrap()],
                    absent_key,
                    duplicate_start_ts,
                    3_000,
                    Some(100),
                )
                .unwrap(),
            ),
        )
        .unwrap_err();
        assert!(matches!(error, Error::LocalKeyAlreadyExists));
        assert!(error.is_duplicate_key());
        block_on(duplicate.rollback_transaction()).unwrap();

        let dropped_key = key(b"prototype-drop");
        let lock_table = runtime.inner.prototype_local_lock_table.clone().unwrap();
        let mut dropped = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let dropped_start_ts = dropped.start_ts();
        block_on(
            dropped.acquire_pessimistic_locks(PessimisticLockRequest::new(
                vec![dropped_key.clone()],
                dropped_key.clone(),
                dropped_start_ts,
                3_000,
                Some(100),
            )),
        )
        .unwrap();
        assert!(lock_table.get(&dropped_key).is_some());
        drop(dropped);
        assert!(lock_table.get(&dropped_key).is_none());
    }

    #[test]
    fn prototype_local_lock_rejects_external_write_and_fails_closed_when_undetermined() {
        let runtime = prototype_local_lock_runtime(4, Some(1));
        block_on(runtime.prefetch_leases()).unwrap();
        let raced_key = key(b"prototype-external-race");

        let mut local = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let local_start_ts = local.start_ts();
        block_on(
            local.acquire_pessimistic_locks(
                PessimisticLockRequest::with_intents(
                    vec![PessimisticLockIntent::new(raced_key.clone(), false, true).unwrap()],
                    raced_key.clone(),
                    local_start_ts,
                    3_000,
                    Some(100),
                )
                .unwrap(),
            ),
        )
        .unwrap();
        local.put(raced_key.clone(), b"local".to_vec()).unwrap();
        let external_start_ts = local.pessimistic_for_update_ts.next();
        prewrite_at(
            &runtime,
            &[(b"prototype-external-race", b"external")],
            true,
            external_start_ts,
            external_start_ts.next(),
        );

        let error = block_on(local.commit_transaction()).unwrap_err();
        assert!(!error.is_undetermined());
        let Error::Storage { source } = &error else {
            panic!("external conflict must be reported by Storage");
        };
        assert_eq!(
            source.error_code(),
            error_code::storage::PESSIMISTIC_LOCK_NOT_FOUND
        );
        let mut reader = block_on(runtime.begin_transaction(request())).unwrap();
        assert_eq!(
            block_on(reader.get_value(raced_key)).unwrap(),
            Some(b"external".to_vec())
        );
        block_on(reader.commit_transaction()).unwrap();

        let poison_key = key(b"prototype-poison");
        let lock_table = runtime.inner.prototype_local_lock_table.clone().unwrap();
        let mut poisoned = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let poisoned_start_ts = poisoned.start_ts();
        block_on(
            poisoned.acquire_pessimistic_locks(PessimisticLockRequest::new(
                vec![poison_key.clone()],
                poison_key.clone(),
                poisoned_start_ts,
                3_000,
                Some(100),
            )),
        )
        .unwrap();
        poisoned.mark_undetermined();
        assert_eq!(runtime.state(), RuntimeState::ShuttingDown);
        drop(poisoned);
        assert!(lock_table.get(&poison_key).is_none());
        assert!(matches!(
            block_on(runtime.begin_transaction(pessimistic_request())),
            Err(Error::ShuttingDown)
        ));
    }

    #[test]
    fn pessimistic_not_exists_race_rejects_loser_and_allows_reuse() {
        let (runtime, lock_manager) =
            runtime_with_lock_manager(4, Some(1), LocalTransactionConfig::default().max_scan_bytes);
        block_on(runtime.prefetch_leases()).unwrap();
        let raced_key = key(b"raced-insert");

        let mut winner = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let winner_start_ts = winner.start_ts();
        block_on(
            winner.acquire_pessimistic_locks(
                PessimisticLockRequest::with_intents(
                    vec![PessimisticLockIntent::new(raced_key.clone(), true, false).unwrap()],
                    raced_key.clone(),
                    winner_start_ts,
                    3_000,
                    None,
                )
                .unwrap(),
            ),
        )
        .unwrap();

        let mut loser = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let loser_start_ts = loser.start_ts();
        let mut waiting = Box::pin(
            loser.acquire_pessimistic_locks(
                PessimisticLockRequest::with_intents(
                    vec![PessimisticLockIntent::new(raced_key.clone(), true, false).unwrap()],
                    raced_key.clone(),
                    loser_start_ts,
                    3_000,
                    Some(1_000),
                )
                .unwrap(),
            ),
        );
        let waker = noop_waker();
        let mut context = TaskContext::from_waker(&waker);
        assert!(matches!(waiting.as_mut().poll(&mut context), Poll::Pending));
        let token = wait_for_lock_token(&lock_manager);

        winner.insert(raced_key, b"winner".to_vec()).unwrap();
        let winner_commit_ts = block_on(winner.commit_transaction())
            .unwrap()
            .commit_ts()
            .unwrap();
        lock_manager.simulate_pessimistic_retry(token, winner_commit_ts);
        let error = block_on(waiting).unwrap_err();
        assert!(error.is_duplicate_key());
        assert!(!error.is_undetermined());
        assert_eq!(loser.state(), TransactionState::Active);
        assert!(loser.pessimistic_locks.is_empty());
        assert!(loser.pessimistic_primary.is_none());

        let reuse_key = key(b"reuse-after-duplicate");
        block_on(
            loser.acquire_pessimistic_locks(
                PessimisticLockRequest::with_intents(
                    vec![PessimisticLockIntent::new(reuse_key.clone(), true, false).unwrap()],
                    reuse_key.clone(),
                    loser_start_ts,
                    3_000,
                    None,
                )
                .unwrap(),
            ),
        )
        .unwrap();
        loser.insert(reuse_key.clone(), b"reused".to_vec()).unwrap();
        assert!(block_on(loser.commit_transaction()).unwrap().used_one_pc());

        let mut reader = block_on(runtime.begin_transaction(request())).unwrap();
        assert_eq!(
            block_on(reader.get_value(reuse_key)).unwrap(),
            Some(b"reused".to_vec())
        );
    }

    #[test]
    fn pessimistic_lock_timeout_leaves_no_obligation_and_allows_reuse() {
        let (runtime, lock_manager) =
            runtime_with_lock_manager(4, Some(1), LocalTransactionConfig::default().max_scan_bytes);
        block_on(runtime.prefetch_leases()).unwrap();
        let blocked_key = key(b"timeout");

        let mut owner = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let owner_start_ts = owner.start_ts();
        block_on(owner.acquire_pessimistic_locks(PessimisticLockRequest::new(
            vec![blocked_key.clone()],
            blocked_key.clone(),
            owner_start_ts,
            3_000,
            None,
        )))
        .unwrap();

        let mut waiter = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let waiter_start_ts = waiter.start_ts();
        let mut waiting = Box::pin(
            waiter.acquire_pessimistic_locks(PessimisticLockRequest::new(
                vec![blocked_key.clone()],
                blocked_key,
                waiter_start_ts,
                3_000,
                Some(1_000),
            )),
        );
        let waker = noop_waker();
        let mut context = TaskContext::from_waker(&waker);
        assert!(matches!(waiting.as_mut().poll(&mut context), Poll::Pending));
        let token = wait_for_lock_token(&lock_manager);
        lock_manager.simulate_timeout(token);
        let error = block_on(waiting).unwrap_err();
        assert!(matches!(error, Error::Storage { .. }));
        assert!(!error.is_undetermined());
        assert_eq!(waiter.state(), TransactionState::Active);
        assert!(waiter.pessimistic_locks.is_empty());
        assert!(waiter.pessimistic_primary.is_none());

        let reuse_key = key(b"reuse-after-timeout");
        block_on(
            waiter.acquire_pessimistic_locks(
                PessimisticLockRequest::with_intents(
                    vec![PessimisticLockIntent::new(reuse_key.clone(), true, false).unwrap()],
                    reuse_key.clone(),
                    waiter_start_ts,
                    3_000,
                    None,
                )
                .unwrap(),
            ),
        )
        .unwrap();
        waiter.insert(reuse_key, b"reused".to_vec()).unwrap();
        assert!(block_on(waiter.commit_transaction()).unwrap().used_one_pc());
        block_on(owner.rollback_transaction()).unwrap();
    }

    #[test]
    fn pessimistic_lock_rejects_committed_write_conflicts_and_optimistic_mode() {
        let runtime = runtime(3, Some(1));
        block_on(runtime.prefetch_leases()).unwrap();

        let mut transaction = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let conflict_key = key(b"conflict");
        let start_ts = transaction.start_ts();
        prewrite_at(
            &runtime,
            &[(b"conflict", b"value")],
            true,
            start_ts.next(),
            start_ts.next().next(),
        );
        let error = block_on(
            transaction.acquire_pessimistic_locks(PessimisticLockRequest::new(
                vec![conflict_key.clone()],
                conflict_key,
                start_ts,
                3_000,
                None,
            )),
        )
        .unwrap_err();
        assert!(matches!(error, Error::Storage { .. }));
        assert!(
            std::error::Error::source(&error)
                .unwrap()
                .to_string()
                .contains("write conflict")
        );
        assert!(transaction.pessimistic_locks.is_empty());

        let mut optimistic = block_on(runtime.begin_transaction(request())).unwrap();
        let optimistic_key = key(b"optimistic");
        let start_ts = optimistic.start_ts();
        assert!(matches!(
            block_on(
                optimistic.acquire_pessimistic_locks(PessimisticLockRequest::new(
                    vec![optimistic_key.clone()],
                    optimistic_key,
                    start_ts,
                    3_000,
                    None,
                ),)
            ),
            Err(Error::InvalidMode {
                mode: TransactionMode::Optimistic,
                operation: TransactionOperation::PessimisticLock,
            })
        ));
    }

    #[test]
    fn pessimistic_lock_rechecks_capacity_before_persistent_submission() {
        let runtime = runtime(2, Some(1));
        block_on(runtime.prefetch_leases()).unwrap();
        let mut transaction = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        assert!(runtime.inner.registry.invalidate_capacity(REGION_ID));

        let lock_key = key(b"stale-capacity");
        let start_ts = transaction.start_ts();
        assert!(matches!(
            block_on(
                transaction.acquire_pessimistic_locks(PessimisticLockRequest::new(
                    vec![lock_key.clone()],
                    lock_key,
                    start_ts,
                    3_000,
                    None,
                ),)
            ),
            Err(Error::Capacity {
                failure: CapacityFailure::Unknown,
            })
        ));
        assert!(transaction.pessimistic_locks.is_empty());
        assert_eq!(transaction.state(), TransactionState::Active);
    }

    #[test]
    fn optimistic_and_pessimistic_commits_require_apply_complete_one_pc() {
        let runtime = runtime(4, Some(1));
        block_on(runtime.prefetch_leases()).unwrap();
        prewrite(&runtime, &[(b"pessimistic-commit", b"before")], true);

        let mut optimistic = block_on(runtime.begin_transaction(request())).unwrap();
        optimistic
            .put(key(b"optimistic-a"), b"one".to_vec())
            .unwrap();
        optimistic
            .put(key(b"optimistic-b"), b"two".to_vec())
            .unwrap();
        let optimistic_result = block_on(optimistic.commit_transaction()).unwrap();
        assert!(optimistic_result.used_one_pc());
        assert!(optimistic_result.applied());
        assert_eq!(optimistic_result.participant_count(), 1);
        assert_eq!(
            optimistic_result.post_apply_pin(),
            PostApplyPinStatus::Current
        );
        assert!(!optimistic_result.commit_ts().unwrap().is_zero());

        let mut pessimistic = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let pessimistic_key = key(b"pessimistic-commit");
        let start_ts = pessimistic.start_ts();
        let locked = block_on(
            pessimistic.acquire_pessimistic_locks(
                PessimisticLockRequest::with_intents(
                    vec![PessimisticLockIntent::new(pessimistic_key.clone(), false, true).unwrap()],
                    pessimistic_key.clone(),
                    start_ts,
                    3_000,
                    None,
                )
                .unwrap(),
            ),
        )
        .unwrap();
        assert_eq!(locked.values(), &[Some(b"before".to_vec())]);
        pessimistic
            .put(pessimistic_key.clone(), b"committed".to_vec())
            .unwrap();
        let pessimistic_result = block_on(pessimistic.commit_transaction()).unwrap();
        assert!(pessimistic_result.used_one_pc());
        assert!(pessimistic_result.applied());
        assert_eq!(pessimistic_result.participant_count(), 1);
        assert_eq!(
            pessimistic_result.post_apply_pin(),
            PostApplyPinStatus::Current
        );

        let mut reader = block_on(runtime.begin_transaction(request())).unwrap();
        assert_eq!(
            block_on(reader.get_value(key(b"optimistic-a"))).unwrap(),
            Some(b"one".to_vec())
        );
        assert_eq!(
            block_on(reader.get_value(pessimistic_key)).unwrap(),
            Some(b"committed".to_vec())
        );
        drop(reader);

        let read_only = block_on(runtime.begin_transaction(request())).unwrap();
        let read_only_result = block_on(read_only.commit_transaction()).unwrap();
        assert_eq!(
            read_only_result.kind(),
            crate::storage::local_txn::CommitKind::ReadOnly
        );
        assert_eq!(read_only_result.participant_count(), 0);
        assert!(!read_only_result.used_one_pc());
        assert!(!read_only_result.applied());

        let evidence = runtime.evidence();
        assert_eq!(evidence.transactions_committed, 3);
        assert_eq!(evidence.one_pc_commits, 2);
        assert_eq!(evidence.participant_total, 2);
        assert_eq!(evidence.two_pc_commits, 0);
    }

    #[test]
    fn insert_preserves_not_exists_final_mutation_and_pessimistic_semantics() {
        let runtime = runtime(4, Some(1));
        block_on(runtime.prefetch_leases()).unwrap();
        let inserted_key = key(b"insert-not-exists");

        let mut first: Box<dyn LocalTransaction> =
            Box::new(block_on(runtime.begin_transaction(request())).unwrap());
        first
            .insert(inserted_key.clone(), b"original".to_vec())
            .unwrap();
        assert!(block_on(first.commit()).unwrap().used_one_pc());

        let mut duplicate: Box<dyn LocalTransaction> =
            Box::new(block_on(runtime.begin_transaction(request())).unwrap());
        duplicate
            .insert(inserted_key.clone(), b"replacement".to_vec())
            .unwrap();
        let error = block_on(duplicate.commit()).unwrap_err();
        assert!(matches!(
            error,
            Error::Storage { .. } | Error::StorageShared { .. }
        ));
        assert!(!error.is_undetermined());
        let source = std::error::Error::source(&error).unwrap().to_string();
        assert!(source.to_ascii_lowercase().contains("already exist"));

        let final_put_key = key(b"insert-then-put");
        let mut final_put = block_on(runtime.begin_transaction(request())).unwrap();
        final_put
            .insert(final_put_key.clone(), b"insert-value".to_vec())
            .unwrap();
        final_put
            .put(final_put_key.clone(), b"put-value".to_vec())
            .unwrap();
        assert!(
            block_on(final_put.commit_transaction())
                .unwrap()
                .used_one_pc()
        );

        let pessimistic_key = key(b"pessimistic-insert");
        let mut pessimistic = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let start_ts = pessimistic.start_ts();
        block_on(
            pessimistic.acquire_pessimistic_locks(
                PessimisticLockRequest::with_intents(
                    vec![PessimisticLockIntent::new(pessimistic_key.clone(), true, false).unwrap()],
                    pessimistic_key.clone(),
                    start_ts,
                    3_000,
                    None,
                )
                .unwrap(),
            ),
        )
        .unwrap();
        pessimistic
            .insert(pessimistic_key.clone(), b"pessimistic-value".to_vec())
            .unwrap();
        assert!(
            block_on(pessimistic.commit_transaction())
                .unwrap()
                .used_one_pc()
        );

        let mut reader = block_on(runtime.begin_transaction(request())).unwrap();
        assert_eq!(
            block_on(reader.get_value(inserted_key)).unwrap(),
            Some(b"original".to_vec())
        );
        assert_eq!(
            block_on(reader.get_value(final_put_key)).unwrap(),
            Some(b"put-value".to_vec())
        );
        assert_eq!(
            block_on(reader.get_value(pessimistic_key)).unwrap(),
            Some(b"pessimistic-value".to_vec())
        );
        block_on(reader.rollback_transaction()).unwrap();
    }

    #[test]
    fn pessimistic_commit_requires_exact_matching_acquired_locks() {
        let runtime = runtime(2, Some(1));
        block_on(runtime.prefetch_leases()).unwrap();

        let mut transaction = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        transaction
            .put(key(b"missing-lock"), b"value".to_vec())
            .unwrap();
        assert!(matches!(
            block_on(transaction.commit_transaction()),
            Err(Error::InvalidPessimisticLock {
                reason: PessimisticLockValidation::LockSetMismatch,
            })
        ));

        let mut reader = block_on(runtime.begin_transaction(request())).unwrap();
        assert_eq!(
            block_on(reader.get_value(key(b"missing-lock"))).unwrap(),
            None
        );

        let mut extra = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let first = key(b"exact-first");
        let second = key(b"exact-second");
        let start_ts = extra.start_ts();
        block_on(
            extra.acquire_pessimistic_locks(
                PessimisticLockRequest::with_intents(
                    vec![
                        PessimisticLockIntent::new(first.clone(), false, true).unwrap(),
                        PessimisticLockIntent::new(second.clone(), false, true).unwrap(),
                    ],
                    first.clone(),
                    start_ts,
                    3_000,
                    None,
                )
                .unwrap(),
            ),
        )
        .unwrap();
        extra.put(first, b"value".to_vec()).unwrap();
        assert!(matches!(
            block_on(extra.commit_transaction()),
            Err(Error::InvalidPessimisticLock {
                reason: PessimisticLockValidation::LockSetMismatch,
            })
        ));

        let mut replacement = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let replacement_start_ts = replacement.start_ts();
        block_on(
            replacement.acquire_pessimistic_locks(PessimisticLockRequest::new(
                vec![second.clone()],
                second,
                replacement_start_ts,
                3_000,
                None,
            )),
        )
        .unwrap();
        block_on(replacement.rollback_transaction()).unwrap();
    }

    #[test]
    fn prototype_local_timestamp_commit_ignores_store_max_ts_and_preserves_causality() {
        let runtime = prototype_local_lock_runtime(2, Some(1));
        block_on(runtime.prefetch_leases()).unwrap();
        let mut transaction = block_on(runtime.begin_transaction(request())).unwrap();
        let lease_ceiling = transaction.max_commit_ts();
        let committed_key = key(b"prototype-local-timestamp");
        transaction
            .put(committed_key.clone(), b"value".to_vec())
            .unwrap();

        runtime
            .inner
            .storage
            .get_concurrency_manager()
            .update_max_ts(lease_ceiling, "prototype-local-timestamp-test")
            .unwrap();
        let commit = block_on(transaction.commit_transaction()).unwrap();
        assert!(commit.used_one_pc());
        let commit_ts = commit.commit_ts().unwrap();
        assert!(commit_ts < lease_ceiling);

        let mut reader = block_on(runtime.begin_transaction(request())).unwrap();
        assert!(reader.start_ts() > commit_ts);
        assert_eq!(
            block_on(reader.get_value(committed_key)).unwrap(),
            Some(b"value".to_vec())
        );
    }

    #[test]
    fn strict_one_pc_rejects_fallback_and_stale_capacity() {
        let fallback_runtime = runtime(2, Some(1));
        block_on(fallback_runtime.prefetch_leases()).unwrap();
        let mut fallback = block_on(fallback_runtime.begin_transaction(request())).unwrap();
        let max_commit_ts = fallback.max_commit_ts();
        let fallback_key = key(b"fallback");
        fallback
            .put(fallback_key.clone(), b"value".to_vec())
            .unwrap();
        let drained_before = fallback_runtime
            .inner
            .control
            .drained_callbacks
            .load(Ordering::Acquire);
        fallback_runtime
            .inner
            .storage
            .get_concurrency_manager()
            .update_max_ts(max_commit_ts, "local-transaction-fallback-test")
            .unwrap();
        assert!(matches!(
            block_on(fallback.commit_transaction()),
            Err(Error::StrictOnePcFallback)
        ));
        assert_eq!(
            fallback_runtime
                .inner
                .control
                .drained_callbacks
                .load(Ordering::Acquire),
            drained_before + 2
        );
        assert_eq!(fallback_runtime.evidence().two_pc_commits, 0);
        let mut reader = block_on(fallback_runtime.begin_transaction(request())).unwrap();
        assert_eq!(block_on(reader.get_value(fallback_key)).unwrap(), None);

        let capacity_runtime = runtime(2, Some(1));
        block_on(capacity_runtime.prefetch_leases()).unwrap();
        let mut capacity = block_on(capacity_runtime.begin_transaction(request())).unwrap();
        capacity.put(key(b"capacity"), b"value".to_vec()).unwrap();
        assert!(
            capacity_runtime
                .inner
                .registry
                .invalidate_capacity(REGION_ID)
        );
        assert!(matches!(
            block_on(capacity.commit_transaction()),
            Err(Error::Capacity {
                failure: CapacityFailure::Unknown,
            })
        ));
    }

    #[test]
    fn explicit_rollback_discards_optimistic_memory_and_applies_pessimistic_cleanup() {
        let runtime = runtime(4, Some(1));
        block_on(runtime.prefetch_leases()).unwrap();

        let mut optimistic: Box<dyn LocalTransaction> =
            Box::new(block_on(runtime.begin_transaction(request())).unwrap());
        optimistic
            .put(key(b"optimistic-rollback"), b"discarded".to_vec())
            .unwrap();
        let drained_before = runtime
            .inner
            .control
            .drained_callbacks
            .load(Ordering::Acquire);
        block_on(optimistic.rollback()).unwrap();
        assert_eq!(
            runtime
                .inner
                .control
                .drained_callbacks
                .load(Ordering::Acquire),
            drained_before
        );

        let pessimistic_key = key(b"pessimistic-rollback");
        let mut pessimistic: Box<dyn LocalTransaction> =
            Box::new(block_on(runtime.begin_transaction(pessimistic_request())).unwrap());
        let start_ts = pessimistic.start_ts();
        block_on(
            pessimistic.acquire_pessimistic_locks(PessimisticLockRequest::new(
                vec![pessimistic_key.clone()],
                pessimistic_key.clone(),
                start_ts,
                3_000,
                None,
            )),
        )
        .unwrap();
        let drained_after_lock = runtime
            .inner
            .control
            .drained_callbacks
            .load(Ordering::Acquire);
        block_on(pessimistic.rollback()).unwrap();
        assert_eq!(
            runtime
                .inner
                .control
                .drained_callbacks
                .load(Ordering::Acquire),
            drained_after_lock + 1
        );

        let mut replacement = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let replacement_start_ts = replacement.start_ts();
        block_on(
            replacement.acquire_pessimistic_locks(PessimisticLockRequest::new(
                vec![pessimistic_key.clone()],
                pessimistic_key,
                replacement_start_ts,
                3_000,
                None,
            )),
        )
        .unwrap();
        block_on(replacement.rollback_transaction()).unwrap();

        let evidence = runtime.evidence();
        assert_eq!(evidence.transactions_rolled_back, 3);
        assert_eq!(evidence.transactions_committed, 0);
    }

    #[test]
    fn lock_only_commit_cleans_up_before_returning_fallback() {
        let runtime = runtime(2, Some(1));
        block_on(runtime.prefetch_leases()).unwrap();
        let locked_key = key(b"lock-only-commit");

        let mut transaction = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let start_ts = transaction.start_ts();
        block_on(
            transaction.acquire_pessimistic_locks(PessimisticLockRequest::new(
                vec![locked_key.clone()],
                locked_key.clone(),
                start_ts,
                3_000,
                None,
            )),
        )
        .unwrap();
        assert!(matches!(
            block_on(transaction.commit_transaction()),
            Err(Error::StrictOnePcFallback)
        ));

        let mut incompatible = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let incompatible_start_ts = incompatible.start_ts();
        block_on(
            incompatible.acquire_pessimistic_locks(PessimisticLockRequest::new(
                vec![locked_key.clone()],
                locked_key.clone(),
                incompatible_start_ts,
                3_000,
                None,
            )),
        )
        .unwrap();
        incompatible
            .put(locked_key.clone(), b"not-compatible".to_vec())
            .unwrap();
        assert!(matches!(
            block_on(incompatible.commit_transaction()),
            Err(Error::InvalidPessimisticLock {
                reason: PessimisticLockValidation::LockSetMismatch,
            })
        ));

        let mut replacement = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let replacement_start_ts = replacement.start_ts();
        block_on(
            replacement.acquire_pessimistic_locks(PessimisticLockRequest::new(
                vec![locked_key.clone()],
                locked_key,
                replacement_start_ts,
                3_000,
                None,
            )),
        )
        .unwrap();
        block_on(replacement.rollback_transaction()).unwrap();
    }

    #[test]
    fn undetermined_state_rejects_rollback_without_cleanup() {
        let runtime = runtime(2, Some(1));
        block_on(runtime.prefetch_leases()).unwrap();
        let mut transaction = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        transaction.state = TransactionState::Undetermined;
        transaction
            .pessimistic_locks
            .record(vec![PessimisticLockIntent::lock_only(key(b"unknown-lock"))]);
        let drained_before = runtime
            .inner
            .control
            .drained_callbacks
            .load(Ordering::Acquire);

        assert!(matches!(
            block_on(transaction.rollback_transaction()),
            Err(Error::InvalidState {
                state: TransactionState::Undetermined,
                operation: TransactionOperation::Rollback,
            })
        ));
        assert_eq!(
            runtime
                .inner
                .control
                .drained_callbacks
                .load(Ordering::Acquire),
            drained_before
        );
    }

    #[test]
    fn erased_runtime_exposes_transaction_state_savepoints_and_outcomes() {
        let runtime: Arc<dyn LocalTransactionApi> = Arc::new(runtime(2, Some(1)));
        block_on(runtime.prefetch_leases()).unwrap();

        let mut commit = block_on(runtime.begin(request())).unwrap();
        assert_eq!(commit.state(), TransactionState::Active);
        assert_eq!(commit.group().region_id(), REGION_ID);
        commit
            .put(key(b"erased-commit"), b"value".to_vec())
            .unwrap();
        let savepoint = commit.savepoint().unwrap();
        commit
            .put(key(b"erased-discarded"), b"discarded".to_vec())
            .unwrap();
        commit.rollback_to_savepoint(savepoint).unwrap();
        assert!(block_on(commit.commit()).unwrap().used_one_pc());

        let mut reader = block_on(runtime.begin(request())).unwrap();
        assert_eq!(
            block_on(reader.get(key(b"erased-commit"))).unwrap(),
            Some(b"value".to_vec())
        );
        assert_eq!(
            block_on(reader.get(key(b"erased-discarded"))).unwrap(),
            None
        );
        let read_only = block_on(reader.commit()).unwrap();
        assert_eq!(
            read_only.kind(),
            crate::storage::local_txn::CommitKind::ReadOnly
        );
        assert_eq!(read_only.participant_count(), 0);
        assert!(!read_only.used_one_pc());
        assert!(!read_only.applied());

        let mut rollback = block_on(runtime.begin(request())).unwrap();
        rollback
            .put(key(b"erased-rollback"), b"discarded".to_vec())
            .unwrap();
        block_on(rollback.rollback()).unwrap();
        assert_eq!(runtime.evidence().transactions_committed, 2);
        assert_eq!(runtime.evidence().transactions_rolled_back, 1);
    }

    #[test]
    fn shutdown_waits_for_active_pessimistic_drop_cleanup() {
        let runtime = Arc::new(runtime(2, Some(1)));
        block_on(runtime.prefetch_leases()).unwrap();
        let dropped_key = key(b"drop-cleanup");

        let mut transaction = block_on(runtime.begin_transaction(pessimistic_request())).unwrap();
        let start_ts = transaction.start_ts();
        block_on(
            transaction.acquire_pessimistic_locks(PessimisticLockRequest::new(
                vec![dropped_key.clone()],
                dropped_key.clone(),
                start_ts,
                3_000,
                None,
            )),
        )
        .unwrap();

        let shutdown_runtime = runtime.clone();
        let shutdown = std::thread::spawn(move || block_on(shutdown_runtime.shutdown()));
        let deadline = Instant::now() + Duration::from_secs(1);
        while runtime.state() != RuntimeState::ShuttingDown {
            assert!(Instant::now() < deadline, "shutdown did not start");
            std::thread::yield_now();
        }
        assert!(!shutdown.is_finished());

        drop(transaction);
        let report = shutdown.join().unwrap().unwrap();
        assert!(report.drained_callbacks >= 2);
        assert_eq!(report.undetermined_callbacks, 0);
        assert_eq!(runtime.evidence().transactions_rolled_back, 1);
    }
}
