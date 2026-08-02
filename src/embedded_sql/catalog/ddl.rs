// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Serialized durable DDL for the private U6 TPCC catalog.

use std::{
    convert::TryFrom,
    fmt::{self, Debug, Formatter},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use futures::future::BoxFuture;
use kvproto::kvrpcpb::IsolationLevel;
use rand::{RngCore, rngs::OsRng};
use rfstore::store::table_group::RegistryError;
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::{Instant, sleep, timeout, timeout_at},
};

use super::{
    records::{
        CatalogCounts, CatalogRoot, CatalogVersions, DatabaseDescriptor, DdlOperationRecord,
        DdlOperationState, TableBundle, TableObjectIds, TableVisibility, public_manifest_digest,
        validate_catalog_state,
    },
    recovery::CatalogRecovery,
    snapshot::{CatalogSnapshot, CatalogSnapshotBuilder, CatalogSnapshotHolder, map_codec_error},
};
use crate::{
    embedded_sql::{
        config::CatalogRuntimeLimits,
        error::{Error, Result},
        membership::{
            CommitMembershipRequest, GetMembershipRequest, Membership, MembershipApiHandle,
            MembershipError, MembershipErrorKind, MembershipIdentity, MembershipMember,
            MembershipOperationToken, MembershipSnapshot, MembershipState,
            PrepareMembershipOutcome, PrepareMembershipRequest,
        },
        metrics::{
            EMBEDDED_SQL_CATALOG_LIFECYCLE_TOTAL, EMBEDDED_SQL_DDL_ACTIVE,
            EMBEDDED_SQL_DDL_OPERATIONS_TOTAL, EMBEDDED_SQL_DDL_QUEUED,
        },
        tpcc::schema::{TableSchema, ValidatedDdl},
        types::{CatalogLifecycleState, DdlErrorKind, ErrorClass, TpccEvidenceSnapshot},
    },
    storage::{
        local_txn::{
            BeginRequest, CatalogTransitionRequest, CommitKind, LocalTransaction,
            LocalTransactionHandle, PostApplyPinStatus, TransactionMode,
        },
        table_group_codec::{TableGroupKeyCodec, encode_catalog_record},
    },
};

const RETRY_INTERVAL: Duration = Duration::from_millis(10);

struct DdlJob {
    request: ValidatedDdl,
    response: oneshot::Sender<Result<()>>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FailureDisposition {
    Continue,
    NeedsRestart,
    Failed,
}

struct DdlFailure {
    error: Error,
    disposition: FailureDisposition,
}

impl DdlFailure {
    fn continuing(error: Error) -> Self {
        Self {
            error,
            disposition: FailureDisposition::Continue,
        }
    }

    fn needs_restart(error: Error) -> Self {
        Self {
            error,
            disposition: FailureDisposition::NeedsRestart,
        }
    }

    fn failed(error: Error) -> Self {
        Self {
            error,
            disposition: FailureDisposition::Failed,
        }
    }
}

type DdlResult<T> = std::result::Result<T, DdlFailure>;

trait DdlJobExecutor: Send + Sync {
    fn execute(&self, request: ValidatedDdl) -> BoxFuture<'_, DdlResult<()>>;
}

struct DdlEvidence {
    state: AtomicU8,
    recoveries: AtomicU64,
    queued: AtomicU64,
    active: AtomicUsize,
    waiting: AtomicUsize,
    completed: AtomicU64,
    failed: AtomicU64,
    insert_statements: AtomicU64,
    insert_rows: AtomicU64,
    insert_mutations: AtomicU64,
    check_executions: [AtomicU64; 12],
    one_participant_commits: AtomicU64,
    one_pc_commits: AtomicU64,
    shutdown_rejected: AtomicU64,
    shutdown_drained: AtomicU64,
    invalid: AtomicBool,
}

impl DdlEvidence {
    fn new(initial_state: CatalogLifecycleState) -> Arc<Self> {
        let evidence = Arc::new(Self {
            state: AtomicU8::new(initial_state as u8),
            recoveries: AtomicU64::new(0),
            queued: AtomicU64::new(0),
            active: AtomicUsize::new(0),
            waiting: AtomicUsize::new(0),
            completed: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            insert_statements: AtomicU64::new(0),
            insert_rows: AtomicU64::new(0),
            insert_mutations: AtomicU64::new(0),
            check_executions: std::array::from_fn(|_| AtomicU64::new(0)),
            one_participant_commits: AtomicU64::new(0),
            one_pc_commits: AtomicU64::new(0),
            shutdown_rejected: AtomicU64::new(0),
            shutdown_drained: AtomicU64::new(0),
            invalid: AtomicBool::new(false),
        });
        record_lifecycle(initial_state);
        evidence
    }

    fn state(&self) -> CatalogLifecycleState {
        lifecycle_from_u8(self.state.load(Ordering::Acquire))
    }

    fn transition(&self, next: CatalogLifecycleState) -> Result<()> {
        loop {
            let current_raw = self.state.load(Ordering::Acquire);
            let current = lifecycle_from_u8(current_raw);
            if current == next {
                return Ok(());
            }
            if !current.can_transition_to(next) {
                self.invalid.store(true, Ordering::Release);
                return Err(Error::RuntimeInvariant);
            }
            if self
                .state
                .compare_exchange(current_raw, next as u8, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                record_lifecycle(next);
                return Ok(());
            }
        }
    }

    fn transition_if(
        &self,
        expected: CatalogLifecycleState,
        next: CatalogLifecycleState,
    ) -> Result<bool> {
        if !expected.can_transition_to(next) {
            self.invalid.store(true, Ordering::Release);
            return Err(Error::RuntimeInvariant);
        }
        match self.state.compare_exchange(
            expected as u8,
            next as u8,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => {
                record_lifecycle(next);
                Ok(true)
            }
            Err(_) => Ok(false),
        }
    }

    fn increment(counter: &AtomicU64, invalid: &AtomicBool) {
        Self::add(counter, 1, invalid);
    }

    fn add(counter: &AtomicU64, amount: u64, invalid: &AtomicBool) {
        if counter
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
                value.checked_add(amount)
            })
            .is_err()
        {
            invalid.store(true, Ordering::Release);
        }
    }

    fn record_insert(&self, rows: u64, mutations: u64) {
        Self::increment(&self.insert_statements, &self.invalid);
        Self::add(&self.insert_rows, rows, &self.invalid);
        Self::add(&self.insert_mutations, mutations, &self.invalid);
        Self::increment(&self.one_participant_commits, &self.invalid);
        Self::increment(&self.one_pc_commits, &self.invalid);
    }

    fn record_check(&self, plan: crate::embedded_sql::tpcc::check::CheckPlanId) {
        let Some(counter) = self.check_executions.get(plan.index()) else {
            self.invalid.store(true, Ordering::Release);
            return;
        };
        Self::increment(counter, &self.invalid);
    }

    fn snapshot(&self, holder: &CatalogSnapshotHolder) -> TpccEvidenceSnapshot {
        TpccEvidenceSnapshot {
            catalog_state: self.state(),
            catalog_recoveries: self.recoveries.load(Ordering::Relaxed),
            catalog_snapshot_swaps: holder.publication_count(),
            ddl_queued: self.queued.load(Ordering::Relaxed),
            ddl_active: self.active.load(Ordering::Acquire),
            ddl_waiting: self.waiting.load(Ordering::Acquire),
            ddl_completed: self.completed.load(Ordering::Relaxed),
            ddl_failed: self.failed.load(Ordering::Relaxed),
            insert_statements: self.insert_statements.load(Ordering::Relaxed),
            insert_rows: self.insert_rows.load(Ordering::Relaxed),
            insert_mutations: self.insert_mutations.load(Ordering::Relaxed),
            check_executions: std::array::from_fn(|index| {
                self.check_executions[index].load(Ordering::Relaxed)
            }),
            one_participant_commits: self.one_participant_commits.load(Ordering::Relaxed),
            one_pc_commits: self.one_pc_commits.load(Ordering::Relaxed),
            shutdown_rejected_jobs: self.shutdown_rejected.load(Ordering::Relaxed),
            shutdown_drained_jobs: self.shutdown_drained.load(Ordering::Relaxed),
            invalid: self.invalid.load(Ordering::Acquire) || holder.has_invalid_evidence(),
            ..TpccEvidenceSnapshot::default()
        }
    }
}

/// Process-scoped bounded DDL admission and single-worker owner.
pub(crate) struct CatalogRuntime {
    admission: Mutex<Option<mpsc::Sender<DdlJob>>>,
    worker: tokio::sync::Mutex<Option<JoinHandle<()>>>,
    holder: Arc<CatalogSnapshotHolder>,
    evidence: Arc<DdlEvidence>,
    shutdown_timeout: Duration,
}

impl CatalogRuntime {
    #[cfg(test)]
    fn start_with_executor(
        executor: Arc<dyn DdlJobExecutor>,
        holder: Arc<CatalogSnapshotHolder>,
        queue_capacity: usize,
        shutdown_timeout: Duration,
    ) -> Self {
        let evidence = DdlEvidence::new(CatalogLifecycleState::Ready);
        Self::start_with_executor_and_evidence(
            executor,
            holder,
            evidence,
            queue_capacity,
            shutdown_timeout,
        )
    }

    fn start_with_executor_and_evidence(
        executor: Arc<dyn DdlJobExecutor>,
        holder: Arc<CatalogSnapshotHolder>,
        evidence: Arc<DdlEvidence>,
        queue_capacity: usize,
        shutdown_timeout: Duration,
    ) -> Self {
        let (sender, receiver) = mpsc::channel(queue_capacity);
        let worker_evidence = Arc::clone(&evidence);
        let worker_holder = Arc::clone(&holder);
        let worker = tokio::spawn(tikv_util::init_task_local(run_worker(
            receiver,
            executor,
            worker_holder,
            worker_evidence,
        )));
        Self {
            admission: Mutex::new(Some(sender)),
            worker: tokio::sync::Mutex::new(Some(worker)),
            holder,
            evidence,
            shutdown_timeout,
        }
    }

    /// Recovers durable catalog state and starts DDL only after publication.
    pub(crate) async fn recover_and_start(
        identity: MembershipIdentity,
        local_identity: crate::storage::local_txn::LocalTableGroupIdentity,
        membership: MembershipApiHandle,
        local_transactions: LocalTransactionHandle,
        bootstrap_reader: Option<super::super::CatalogBootstrapReaderHandle>,
        config: CatalogRuntimeLimits,
    ) -> Result<Self> {
        let holder = Arc::new(CatalogSnapshotHolder::default());
        let evidence = DdlEvidence::new(CatalogLifecycleState::Starting);
        evidence.transition(CatalogLifecycleState::Recovering)?;
        let recovery = CatalogRecovery::new(
            identity,
            local_identity,
            Arc::clone(&membership),
            Arc::clone(&local_transactions),
            bootstrap_reader,
            Arc::clone(&holder),
            config.recovery_timeout.0,
        )?;
        let result = recovery.recover().await;
        DdlEvidence::increment(&evidence.recoveries, &evidence.invalid);
        if let Err(error) = result {
            holder.clear();
            let failed_state = if error.class() == ErrorClass::Undetermined {
                CatalogLifecycleState::NeedsRestartRecovery
            } else {
                CatalogLifecycleState::Failed
            };
            evidence.transition(failed_state)?;
            return Err(error);
        }
        evidence.transition(CatalogLifecycleState::Ready)?;

        let executor: Arc<dyn DdlJobExecutor> = if local_identity.fragment_id() == 0 {
            let access = Arc::new(U4CatalogAccess {
                builder: CatalogSnapshotBuilder::new(Arc::clone(&local_transactions)),
                holder: Arc::clone(&holder),
            });
            let storage = Arc::new(U4CatalogStorage {
                handle: local_transactions,
            });
            Arc::new(CatalogDdlExecutor {
                identity,
                membership,
                storage,
                catalog: access,
                token_generator: Arc::new(OsTokenGenerator),
                phase_timeout: config.ddl_phase_timeout.0,
            })
        } else {
            Arc::new(ReadOnlyDdlExecutor)
        };
        Ok(Self::start_with_executor_and_evidence(
            executor,
            holder,
            evidence,
            config.ddl_queue_capacity,
            config.ddl_phase_timeout.0,
        ))
    }

    pub(crate) async fn submit(&self, request: ValidatedDdl) -> Result<()> {
        let (response, receiver) = oneshot::channel();
        {
            let admission = self.admission.lock().unwrap();
            if !matches!(
                self.evidence.state(),
                CatalogLifecycleState::Ready | CatalogLifecycleState::Transitioning
            ) {
                return Err(ddl_error(
                    if matches!(
                        self.evidence.state(),
                        CatalogLifecycleState::ShuttingDown | CatalogLifecycleState::Stopped
                    ) {
                        DdlErrorKind::ShuttingDown
                    } else if self.evidence.state() == CatalogLifecycleState::NeedsRestartRecovery {
                        DdlErrorKind::Undetermined
                    } else {
                        DdlErrorKind::Conflict
                    },
                ));
            }
            let sender = admission
                .as_ref()
                .ok_or_else(|| ddl_error(DdlErrorKind::ShuttingDown))?;
            match sender.try_reserve() {
                Ok(permit) => {
                    DdlEvidence::increment(&self.evidence.queued, &self.evidence.invalid);
                    self.evidence.waiting.fetch_add(1, Ordering::AcqRel);
                    EMBEDDED_SQL_DDL_QUEUED.inc();
                    permit.send(DdlJob { request, response });
                    record_ddl(DdlPhase::Request, DdlOutcome::Success);
                }
                Err(mpsc::error::TrySendError::Full(_)) => {
                    record_ddl(DdlPhase::Request, DdlOutcome::ResourceLimit);
                    return Err(ddl_error(DdlErrorKind::QueueFull));
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    record_ddl(DdlPhase::Request, DdlOutcome::Shutdown);
                    return Err(ddl_error(DdlErrorKind::ShuttingDown));
                }
            };
        }
        receiver.await.map_err(|_| Error::RuntimeInvariant)?
    }

    pub(crate) fn snapshot(&self) -> Result<Option<Arc<CatalogSnapshot>>> {
        if !self.evidence.state().admits_statements() {
            return Err(Error::Catalog {
                kind: crate::embedded_sql::types::CatalogErrorKind::NotReady,
            });
        }
        Ok(self.holder.load())
    }

    pub(crate) fn evidence(&self) -> TpccEvidenceSnapshot {
        self.evidence.snapshot(&self.holder)
    }

    pub(crate) fn record_insert(&self, rows: u64, mutations: u64) {
        self.evidence.record_insert(rows, mutations);
    }

    pub(crate) fn record_check(&self, plan: crate::embedded_sql::tpcc::check::CheckPlanId) {
        self.evidence.record_check(plan);
    }

    pub(crate) async fn shutdown(&self) -> Result<()> {
        {
            let mut admission = self.admission.lock().unwrap();
            let state = self.evidence.state();
            if state == CatalogLifecycleState::Stopped {
                return Ok(());
            }
            if state != CatalogLifecycleState::ShuttingDown {
                self.evidence
                    .transition(CatalogLifecycleState::ShuttingDown)?;
            }
            admission.take();
        }

        let mut worker = match self.worker.lock().await.take() {
            Some(worker) => worker,
            None if self.evidence.state() == CatalogLifecycleState::Stopped => return Ok(()),
            None => return Err(Error::RuntimeInvariant),
        };
        match timeout(self.shutdown_timeout, &mut worker).await {
            Ok(result) => result.map_err(|_| Error::RuntimeInvariant)?,
            Err(_) => {
                *self.worker.lock().await = Some(worker);
                return Err(ddl_error(DdlErrorKind::DeadlineExceeded));
            }
        }
        if self.evidence.state() != CatalogLifecycleState::Stopped {
            return Err(Error::RuntimeInvariant);
        }
        Ok(())
    }
}

struct ReadOnlyDdlExecutor;

impl DdlJobExecutor for ReadOnlyDdlExecutor {
    fn execute(&self, _request: ValidatedDdl) -> BoxFuture<'_, DdlResult<()>> {
        Box::pin(futures::future::ready(Err(DdlFailure::continuing(
            ddl_error(DdlErrorKind::Conflict),
        ))))
    }
}

impl Debug for CatalogRuntime {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("CatalogRuntime(<redacted>)")
    }
}

async fn run_worker(
    mut receiver: mpsc::Receiver<DdlJob>,
    executor: Arc<dyn DdlJobExecutor>,
    holder: Arc<CatalogSnapshotHolder>,
    evidence: Arc<DdlEvidence>,
) {
    while let Some(job) = receiver.recv().await {
        evidence.waiting.fetch_sub(1, Ordering::AcqRel);
        EMBEDDED_SQL_DDL_QUEUED.dec();

        if evidence.state() != CatalogLifecycleState::Ready
            || !evidence
                .transition_if(
                    CatalogLifecycleState::Ready,
                    CatalogLifecycleState::Transitioning,
                )
                .unwrap_or(false)
        {
            reject_unowned_job(job, &evidence);
            continue;
        }

        evidence.active.store(1, Ordering::Release);
        EMBEDDED_SQL_DDL_ACTIVE.inc();
        let result = executor.execute(job.request).await;
        evidence.active.store(0, Ordering::Release);
        EMBEDDED_SQL_DDL_ACTIVE.dec();
        let was_shutting_down = evidence.state() == CatalogLifecycleState::ShuttingDown;
        if was_shutting_down {
            DdlEvidence::increment(&evidence.shutdown_drained, &evidence.invalid);
        }

        let response = match result {
            Ok(()) => {
                DdlEvidence::increment(&evidence.completed, &evidence.invalid);
                if !was_shutting_down {
                    let _ = evidence.transition_if(
                        CatalogLifecycleState::Transitioning,
                        CatalogLifecycleState::Ready,
                    );
                }
                record_ddl(DdlPhase::Response, DdlOutcome::Success);
                Ok(())
            }
            Err(failure) => {
                DdlEvidence::increment(&evidence.failed, &evidence.invalid);
                if !was_shutting_down {
                    match failure.disposition {
                        FailureDisposition::Continue => {
                            let _ = evidence.transition_if(
                                CatalogLifecycleState::Transitioning,
                                CatalogLifecycleState::Ready,
                            );
                        }
                        FailureDisposition::NeedsRestart => {
                            holder.clear();
                            let _ = evidence.transition_if(
                                CatalogLifecycleState::Transitioning,
                                CatalogLifecycleState::NeedsRestartRecovery,
                            );
                        }
                        FailureDisposition::Failed => {
                            holder.clear();
                            let _ = evidence.transition_if(
                                CatalogLifecycleState::Transitioning,
                                CatalogLifecycleState::Failed,
                            );
                        }
                    }
                }
                record_ddl(DdlPhase::Response, outcome_for_error(failure.error.class()));
                Err(failure.error)
            }
        };
        fail::fail_point!("embedded_sql_ddl_before_response_delivery");
        if fail::eval("embedded_sql_ddl_lose_response", |_| ()).is_some() {
            drop(job.response);
            continue;
        }
        let _ = job.response.send(response);
        fail::fail_point!("embedded_sql_ddl_after_response_delivery");
    }

    if evidence.state() == CatalogLifecycleState::ShuttingDown {
        let _ = evidence.transition(CatalogLifecycleState::Stopped);
    } else if evidence.state() != CatalogLifecycleState::Stopped {
        evidence.invalid.store(true, Ordering::Release);
    }
}

fn reject_unowned_job(job: DdlJob, evidence: &DdlEvidence) {
    let state = evidence.state();
    let kind = if matches!(
        state,
        CatalogLifecycleState::ShuttingDown | CatalogLifecycleState::Stopped
    ) {
        DdlEvidence::increment(&evidence.shutdown_rejected, &evidence.invalid);
        record_ddl(DdlPhase::Response, DdlOutcome::Shutdown);
        DdlErrorKind::ShuttingDown
    } else if state == CatalogLifecycleState::NeedsRestartRecovery {
        record_ddl(DdlPhase::Response, DdlOutcome::Undetermined);
        DdlErrorKind::Undetermined
    } else {
        record_ddl(DdlPhase::Response, DdlOutcome::Conflict);
        DdlErrorKind::Conflict
    };
    let _ = job.response.send(Err(ddl_error(kind)));
}

#[derive(Clone, Eq, PartialEq)]
struct CatalogView {
    root: Option<CatalogRoot>,
    database: Option<DatabaseDescriptor>,
    tables: Vec<TableBundle>,
    operation: Option<DdlOperationRecord>,
}

impl CatalogView {
    fn from_snapshot(snapshot: Option<&CatalogSnapshot>) -> Self {
        match snapshot {
            Some(snapshot) => Self {
                root: Some(snapshot.root().clone()),
                database: Some(snapshot.database().clone()),
                tables: snapshot.tables().to_vec(),
                operation: snapshot.operation().cloned(),
            },
            None => Self {
                root: None,
                database: None,
                tables: Vec::new(),
                operation: None,
            },
        }
    }
}

impl Debug for CatalogView {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("CatalogView(<redacted>)")
    }
}

trait CatalogAccess: Send + Sync {
    fn load<'a>(&'a self, membership: &'a MembershipSnapshot)
    -> BoxFuture<'a, Result<CatalogView>>;

    fn publish<'a>(
        &'a self,
        membership: &'a MembershipSnapshot,
    ) -> BoxFuture<'a, Result<CatalogView>>;
}

struct U4CatalogAccess {
    builder: CatalogSnapshotBuilder,
    holder: Arc<CatalogSnapshotHolder>,
}

impl CatalogAccess for U4CatalogAccess {
    fn load<'a>(
        &'a self,
        membership: &'a MembershipSnapshot,
    ) -> BoxFuture<'a, Result<CatalogView>> {
        Box::pin(async move {
            let snapshot = self.builder.build_from_membership(membership).await?;
            Ok(CatalogView::from_snapshot(snapshot.as_deref()))
        })
    }

    fn publish<'a>(
        &'a self,
        membership: &'a MembershipSnapshot,
    ) -> BoxFuture<'a, Result<CatalogView>> {
        Box::pin(async move {
            let snapshot = self
                .builder
                .build_from_membership(membership)
                .await?
                .ok_or_else(|| Error::Catalog {
                    kind: crate::embedded_sql::types::CatalogErrorKind::MissingRecord,
                })?;
            let view = CatalogView::from_snapshot(Some(&snapshot));
            self.holder.publish(snapshot)?;
            Ok(view)
        })
    }
}

#[derive(Clone)]
enum CatalogMutation {
    Insert(txn_types::Key, Vec<u8>),
    Put(txn_types::Key, Vec<u8>),
    Delete(txn_types::Key),
}

#[derive(Clone)]
enum CatalogWriteMode {
    Ordinary,
    Transition(CatalogTransitionRequest),
}

#[derive(Clone)]
struct CatalogWrite {
    region_id: u64,
    mode: CatalogWriteMode,
    mutations: Vec<CatalogMutation>,
}

enum StoragePhaseError {
    Retryable,
    Determined(Error),
    RequiresRestart(Error),
}

type StoragePhaseResult<T> = std::result::Result<T, StoragePhaseError>;

trait CatalogStorage: Send + Sync {
    fn allocate_object_id(&self) -> Result<u64>;

    fn write(&self, write: CatalogWrite) -> BoxFuture<'_, StoragePhaseResult<()>>;
}

struct U4CatalogStorage {
    handle: LocalTransactionHandle,
}

impl CatalogStorage for U4CatalogStorage {
    fn allocate_object_id(&self) -> Result<u64> {
        self.handle.allocate_object_id().map_err(Error::from)
    }

    fn write(&self, write: CatalogWrite) -> BoxFuture<'_, StoragePhaseResult<()>> {
        Box::pin(async move {
            let transaction = match &write.mode {
                CatalogWriteMode::Ordinary => {
                    self.handle
                        .begin(BeginRequest::new(
                            write.region_id,
                            TransactionMode::Optimistic,
                            IsolationLevel::Si,
                        ))
                        .await
                }
                CatalogWriteMode::Transition(request) => {
                    self.handle.begin_catalog_transition(request.clone()).await
                }
            }
            .map_err(classify_begin_error)?;
            apply_catalog_mutations(transaction, write.mutations).await
        })
    }
}

async fn apply_catalog_mutations(
    mut transaction: Box<dyn LocalTransaction>,
    mutations: Vec<CatalogMutation>,
) -> StoragePhaseResult<()> {
    for mutation in mutations {
        let result = match mutation {
            CatalogMutation::Insert(key, value) => transaction.insert(key, value),
            CatalogMutation::Put(key, value) => transaction.put(key, value),
            CatalogMutation::Delete(key) => transaction.delete(key),
        };
        if let Err(error) = result {
            return rollback_after_error(transaction, Error::from(error)).await;
        }
    }

    match transaction.commit().await {
        Ok(result)
            if result.kind() == CommitKind::OnePhase
                && result.participant_count() == 1
                && result.applied()
                && result.post_apply_pin() == PostApplyPinStatus::Current =>
        {
            Ok(())
        }
        Ok(result) if result.applied() => Err(StoragePhaseError::RequiresRestart(
            Error::LocalTransactionInvariant,
        )),
        Ok(_) => Err(StoragePhaseError::Determined(
            Error::LocalTransactionInvariant,
        )),
        Err(error) if error.is_undetermined() => {
            Err(StoragePhaseError::RequiresRestart(Error::from(error)))
        }
        Err(error) => Err(StoragePhaseError::Determined(Error::from(error))),
    }
}

async fn rollback_after_error(
    transaction: Box<dyn LocalTransaction>,
    original: Error,
) -> StoragePhaseResult<()> {
    match transaction.rollback().await {
        Ok(()) => Err(StoragePhaseError::Determined(original)),
        Err(error) if error.is_undetermined() => {
            Err(StoragePhaseError::RequiresRestart(Error::from(error)))
        }
        Err(error) => Err(StoragePhaseError::Determined(Error::from(error))),
    }
}

fn classify_begin_error(error: crate::storage::local_txn::Error) -> StoragePhaseError {
    match error {
        crate::storage::local_txn::Error::Registry {
            source:
                RegistryError::NotReady { .. }
                | RegistryError::NotFound { .. }
                | RegistryError::LeaderTransferInProgress { .. },
        }
        | crate::storage::local_txn::Error::RegionUnavailable
        | crate::storage::local_txn::Error::NotLocalLeader => StoragePhaseError::Retryable,
        error if error.is_undetermined() => StoragePhaseError::RequiresRestart(Error::from(error)),
        error => StoragePhaseError::Determined(Error::from(error)),
    }
}

trait TokenGenerator: Send + Sync {
    fn generate(&self) -> Result<[u8; 32]>;
}

struct OsTokenGenerator;

impl TokenGenerator for OsTokenGenerator {
    fn generate(&self) -> Result<[u8; 32]> {
        loop {
            let mut token = [0; 32];
            OsRng
                .try_fill_bytes(&mut token)
                .map_err(|_| ddl_error(DdlErrorKind::DeadlineExceeded))?;
            if token != [0; 32] {
                return Ok(token);
            }
        }
    }
}

struct CatalogDdlExecutor {
    identity: MembershipIdentity,
    membership: MembershipApiHandle,
    storage: Arc<dyn CatalogStorage>,
    catalog: Arc<dyn CatalogAccess>,
    token_generator: Arc<dyn TokenGenerator>,
    phase_timeout: Duration,
}

impl DdlJobExecutor for CatalogDdlExecutor {
    fn execute(&self, request: ValidatedDdl) -> BoxFuture<'_, DdlResult<()>> {
        Box::pin(async move {
            match request {
                ValidatedDdl::Database(name) => self.create_database(name).await,
                ValidatedDdl::Table(template) => self.create_table(template).await,
            }
        })
    }
}

impl CatalogDdlExecutor {
    async fn create_database(&self, name: &'static str) -> DdlResult<()> {
        let membership = self.active_membership().await?;
        let view = self.load_catalog(&membership).await?;
        if view.database.is_some() || view.root.is_some() || !view.tables.is_empty() {
            return Err(DdlFailure::continuing(ddl_error(DdlErrorKind::Conflict)));
        }
        if !membership.active_membership().members().is_empty() {
            return Err(DdlFailure::continuing(ddl_error(DdlErrorKind::Conflict)));
        }

        let object_id = self
            .storage
            .allocate_object_id()
            .map_err(classify_pre_side_effect_failure)?;
        let database = DatabaseDescriptor::new_named(object_id, 1, name)
            .map_err(map_codec_error)
            .map_err(DdlFailure::continuing)?;
        let versions = CatalogVersions {
            schema: 1,
            membership: membership.active_membership().version(),
            metadata: membership.metadata_version(),
        };
        let manifest = public_manifest_digest(&database, &[])
            .map_err(map_codec_error)
            .map_err(DdlFailure::continuing)?;
        let root = CatalogRoot::new(
            versions,
            CatalogCounts {
                databases: 1,
                tables: 0,
                secondary_indexes: 0,
            },
            manifest,
        )
        .map_err(map_codec_error)
        .map_err(DdlFailure::continuing)?;
        validate_catalog_state(&root, &database, &[], None)
            .map_err(map_codec_error)
            .map_err(DdlFailure::continuing)?;
        let codec = self.codec(&membership).map_err(DdlFailure::continuing)?;
        let write = CatalogWrite {
            region_id: membership.region_binding().region_id(),
            mode: CatalogWriteMode::Ordinary,
            mutations: vec![
                encode_insert(&root, root.key(codec))?,
                encode_insert(&database, database.key(codec))?,
            ],
        };
        self.write_once(write).await?;
        let published = self
            .publish_catalog(&membership)
            .await
            .map_err(|failure| DdlFailure::needs_restart(failure.error))?;
        let expected = CatalogView {
            root: Some(root),
            database: Some(database),
            tables: Vec::new(),
            operation: None,
        };
        if published != expected {
            return Err(DdlFailure::failed(ddl_error(DdlErrorKind::Conflict)));
        }
        record_ddl(DdlPhase::PublishCatalog, DdlOutcome::Success);
        Ok(())
    }

    async fn create_table(&self, template: &'static TableSchema) -> DdlResult<()> {
        let base_membership = self.active_membership().await?;
        let base = self.load_catalog(&base_membership).await?;
        let (base_root, database) = match (&base.root, &base.database) {
            (Some(root), Some(database)) => (root.clone(), database.clone()),
            _ => return Err(DdlFailure::continuing(ddl_error(DdlErrorKind::Conflict))),
        };
        if let Some(existing) = base
            .tables
            .iter()
            .find(|table| table.name() == template.name)
        {
            ValidatedDdl::Table(template)
                .ensure_existing_digest(existing.semantic_ddl_digest())
                .map_err(DdlFailure::continuing)?;
            return Ok(());
        }

        let target_versions = base_root
            .versions()
            .checked_table_transition_target()
            .ok_or_else(|| DdlFailure::continuing(ddl_error(DdlErrorKind::Conflict)))?;
        let ids = self.allocate_table_ids(template)?;
        let token = self
            .token_generator
            .generate()
            .map_err(DdlFailure::continuing)?;
        let operation = DdlOperationRecord::new_staged(
            token,
            template.ddl_digest(),
            database.object_id(),
            &ids,
            base_root.versions(),
            target_versions,
        )
        .map_err(map_codec_error)
        .map_err(DdlFailure::continuing)?;
        let staged = TableBundle::from_template(
            template,
            database.object_id(),
            ids.clone(),
            target_versions,
            TableVisibility::Staged {
                operation_digest: operation.operation_digest(),
            },
        )
        .map_err(map_codec_error)
        .map_err(DdlFailure::continuing)?;
        let public = staged
            .clone()
            .into_public()
            .map_err(map_codec_error)
            .map_err(DdlFailure::continuing)?;
        let public_operation = operation
            .clone()
            .into_state(DdlOperationState::Public)
            .map_err(map_codec_error)
            .map_err(DdlFailure::continuing)?;

        let mut staged_tables = base.tables.clone();
        staged_tables.push(staged.clone());
        staged_tables.sort_by_key(TableBundle::table_id);
        validate_catalog_state(&base_root, &database, &staged_tables, Some(&operation))
            .map_err(map_codec_error)
            .map_err(DdlFailure::continuing)?;

        let mut public_tables = base.tables.clone();
        public_tables.push(public.clone());
        public_tables.sort_by_key(TableBundle::table_id);
        let public_root = CatalogRoot::new(
            target_versions,
            CatalogCounts {
                databases: 1,
                tables: u16::try_from(public_tables.len())
                    .map_err(|_| DdlFailure::continuing(ddl_error(DdlErrorKind::Conflict)))?,
                secondary_indexes: u16::try_from(
                    public_tables
                        .iter()
                        .map(|table| table.secondary_index_ids().count())
                        .sum::<usize>(),
                )
                .map_err(|_| DdlFailure::continuing(ddl_error(DdlErrorKind::Conflict)))?,
            },
            public_manifest_digest(&database, &public_tables)
                .map_err(map_codec_error)
                .map_err(DdlFailure::continuing)?,
        )
        .map_err(map_codec_error)
        .map_err(DdlFailure::continuing)?;
        validate_catalog_state(
            &public_root,
            &database,
            &public_tables,
            Some(&public_operation),
        )
        .map_err(map_codec_error)
        .map_err(DdlFailure::continuing)?;

        let proposed_membership = membership_with_table(
            base_membership.active_membership(),
            &staged,
            target_versions.membership,
        )
        .map_err(DdlFailure::continuing)?;
        let codec = self
            .codec(&base_membership)
            .map_err(DdlFailure::continuing)?;
        let transition_request = CatalogTransitionRequest::new(
            base_membership.region_binding().region_id(),
            token.to_vec(),
            base_root.versions().metadata,
            base_root.versions().metadata + 1,
            base_root.versions().membership,
            target_versions.membership,
            TransactionMode::Optimistic,
        )
        .map_err(|_| DdlFailure::continuing(ddl_error(DdlErrorKind::Conflict)))?;
        let mut staged_mutations = Vec::with_capacity(3);
        if let Some(previous) = &base.operation {
            staged_mutations.push(CatalogMutation::Delete(
                previous
                    .key(codec)
                    .map_err(map_codec_error)
                    .map_err(DdlFailure::continuing)?,
            ));
        }
        staged_mutations.push(encode_insert(&staged, staged.key(codec))?);
        staged_mutations.push(encode_insert(&operation, operation.key(codec))?);
        let staged_write = CatalogWrite {
            region_id: base_membership.region_binding().region_id(),
            mode: CatalogWriteMode::Transition(transition_request),
            mutations: staged_mutations,
        };
        let public_write = CatalogWrite {
            region_id: base_membership.region_binding().region_id(),
            mode: CatalogWriteMode::Ordinary,
            mutations: vec![
                encode_put(&public, public.key(codec))?,
                encode_put(&public_root, public_root.key(codec))?,
                encode_put(&public_operation, public_operation.key(codec))?,
            ],
        };

        fail::fail_point!("embedded_sql_ddl_before_prepare_request", |_| {
            injected_ddl_interruption()
        });
        let prepared = self
            .prepare_membership(
                &base_membership,
                proposed_membership.clone(),
                MembershipOperationToken::new(token),
            )
            .await?;
        fail::fail_point!("embedded_sql_ddl_after_prepare_response", |_| {
            injected_ddl_interruption()
        });
        record_ddl(DdlPhase::PrepareMembership, DdlOutcome::Success);

        fail::fail_point!("embedded_sql_ddl_before_stage_submit", |_| {
            injected_ddl_interruption()
        });
        if let Err(error) = self.write_waiting(staged_write).await {
            return Err(DdlFailure::needs_restart(error.error));
        }
        fail::fail_point!("embedded_sql_ddl_after_stage_apply", |_| {
            injected_ddl_interruption()
        });
        record_ddl(DdlPhase::StageCatalog, DdlOutcome::Success);

        fail::fail_point!("embedded_sql_ddl_before_commit_request", |_| {
            injected_ddl_interruption()
        });
        let committed = self
            .commit_membership(
                &base_membership,
                &prepared,
                proposed_membership.clone(),
                MembershipOperationToken::new(token),
            )
            .await
            .map_err(|failure| DdlFailure::needs_restart(failure.error))?;
        fail::fail_point!("embedded_sql_ddl_after_commit_response", |_| {
            injected_ddl_interruption()
        });
        record_ddl(DdlPhase::CommitMembership, DdlOutcome::Success);
        fail::fail_point!("embedded_sql_ddl_before_target_ready", |_| {
            injected_ddl_interruption()
        });
        let active = self
            .wait_active_applied(&committed, &proposed_membership, target_versions.metadata)
            .await
            .map_err(|failure| DdlFailure::needs_restart(failure.error))?;
        fail::fail_point!("embedded_sql_ddl_after_target_ready", |_| {
            injected_ddl_interruption()
        });

        fail::fail_point!("embedded_sql_ddl_before_public_submit", |_| {
            injected_ddl_interruption()
        });
        if let Err(error) = self.write_waiting(public_write).await {
            return Err(DdlFailure::needs_restart(error.error));
        }
        fail::fail_point!("embedded_sql_ddl_after_public_apply", |_| {
            injected_ddl_interruption()
        });
        fail::fail_point!("embedded_sql_ddl_before_snapshot_swap", |_| {
            injected_ddl_interruption()
        });
        let published = self
            .publish_catalog(&active)
            .await
            .map_err(|failure| DdlFailure::needs_restart(failure.error))?;
        fail::fail_point!("embedded_sql_ddl_after_snapshot_swap", |_| {
            injected_ddl_interruption()
        });
        let expected = CatalogView {
            root: Some(public_root),
            database: Some(database),
            tables: public_tables,
            operation: Some(public_operation),
        };
        if published != expected {
            return Err(DdlFailure::failed(ddl_error(DdlErrorKind::Conflict)));
        }
        record_ddl(DdlPhase::PublishCatalog, DdlOutcome::Success);
        Ok(())
    }

    fn allocate_table_ids(&self, template: &TableSchema) -> DdlResult<TableObjectIds> {
        let table_id = self
            .storage
            .allocate_object_id()
            .map_err(classify_pre_side_effect_failure)?;
        let column_ids = (0..template.columns.len())
            .map(|_| self.storage.allocate_object_id())
            .collect::<Result<Vec<_>>>()
            .map_err(classify_pre_side_effect_failure)?;
        let secondary_index_ids = (0..template.secondary_indexes.len())
            .map(|_| self.storage.allocate_object_id())
            .collect::<Result<Vec<_>>>()
            .map_err(classify_pre_side_effect_failure)?;
        Ok(TableObjectIds {
            table_id,
            column_ids,
            secondary_index_ids,
        })
    }

    fn codec(&self, membership: &MembershipSnapshot) -> Result<TableGroupKeyCodec> {
        if membership.identity() != self.identity {
            return Err(conflict_error());
        }
        let codec = if membership.partitioning().uses_fragmented_key_layout() {
            TableGroupKeyCodec::for_fragment(
                self.identity.keyspace_id(),
                self.identity.table_group_id(),
                0,
            )
        } else {
            TableGroupKeyCodec::new(self.identity.keyspace_id(), self.identity.table_group_id())
        };
        codec.map_err(map_codec_error)
    }

    async fn active_membership(&self) -> DdlResult<MembershipSnapshot> {
        let deadline = Instant::now() + self.phase_timeout;
        loop {
            let request = GetMembershipRequest::new(self.identity);
            let response = timeout_at(deadline, self.membership.get(request))
                .await
                .map_err(|_| DdlFailure::continuing(deadline_error()))?;
            match response {
                Ok(response) => {
                    let snapshot = response
                        .into_snapshot()
                        .ok_or_else(|| DdlFailure::continuing(conflict_error()))?;
                    if snapshot.state() != MembershipState::Active
                        || snapshot.identity() != self.identity
                        || snapshot.region_binding().applied_metadata_version()
                            != snapshot.metadata_version()
                    {
                        return Err(DdlFailure::continuing(conflict_error()));
                    }
                    return Ok(snapshot);
                }
                Err(error) if error.is_retryable() => {
                    sleep_until_retry_before_side_effect(deadline).await?
                }
                Err(error) => return Err(classify_membership_before_mutation(error)),
            }
        }
    }

    async fn load_catalog(&self, membership: &MembershipSnapshot) -> DdlResult<CatalogView> {
        timeout(self.phase_timeout, self.catalog.load(membership))
            .await
            .map_err(|_| DdlFailure::continuing(deadline_error()))?
            .map_err(DdlFailure::continuing)
    }

    async fn publish_catalog(&self, membership: &MembershipSnapshot) -> DdlResult<CatalogView> {
        timeout(self.phase_timeout, self.catalog.publish(membership))
            .await
            .map_err(|_| DdlFailure::needs_restart(deadline_error()))?
            .map_err(DdlFailure::needs_restart)
    }

    async fn write_once(&self, write: CatalogWrite) -> DdlResult<()> {
        match timeout(self.phase_timeout, self.storage.write(write)).await {
            Err(_) => Err(DdlFailure::needs_restart(deadline_error())),
            Ok(Ok(())) => Ok(()),
            Ok(Err(StoragePhaseError::Retryable)) => Err(DdlFailure::continuing(deadline_error())),
            Ok(Err(StoragePhaseError::Determined(error))) => Err(DdlFailure::continuing(error)),
            Ok(Err(StoragePhaseError::RequiresRestart(error))) => {
                Err(DdlFailure::needs_restart(error))
            }
        }
    }

    async fn write_waiting(&self, write: CatalogWrite) -> DdlResult<()> {
        let deadline = Instant::now() + self.phase_timeout;
        loop {
            let result = timeout_at(deadline, self.storage.write(write.clone()))
                .await
                .map_err(|_| DdlFailure::needs_restart(deadline_error()))?;
            match result {
                Ok(()) => return Ok(()),
                Err(StoragePhaseError::Retryable) => {
                    sleep_until_retry_after_possible_side_effect(deadline).await?
                }
                Err(StoragePhaseError::Determined(error)) => {
                    return Err(DdlFailure::continuing(error));
                }
                Err(StoragePhaseError::RequiresRestart(error)) => {
                    return Err(DdlFailure::needs_restart(error));
                }
            }
        }
    }

    async fn prepare_membership(
        &self,
        base: &MembershipSnapshot,
        proposed: Membership,
        token: MembershipOperationToken,
    ) -> DdlResult<MembershipSnapshot> {
        let request = PrepareMembershipRequest::new(
            self.identity,
            base.metadata_version(),
            base.active_membership().clone(),
            proposed,
            token,
        )
        .map_err(|_| DdlFailure::continuing(conflict_error()))?;
        let deadline = Instant::now() + self.phase_timeout;
        loop {
            let response = timeout_at(deadline, self.membership.prepare(request.clone()))
                .await
                .map_err(|_| DdlFailure::needs_restart(deadline_error()))?;
            match response {
                Ok(response) if response.outcome() == PrepareMembershipOutcome::Prepared => {
                    if !same_physical_layout(base, response.snapshot()) {
                        return Err(DdlFailure::needs_restart(conflict_error()));
                    }
                    return Ok(response.snapshot().clone());
                }
                Ok(_) => return Err(DdlFailure::needs_restart(conflict_error())),
                Err(error) if error.is_ambiguous() => {
                    if let Some(snapshot) = self.reconcile_prepare(base, &request, deadline).await?
                    {
                        return Ok(snapshot);
                    }
                }
                Err(error) if error.is_retryable() => {
                    sleep_until_retry_after_possible_side_effect(deadline).await?
                }
                Err(error) => return Err(classify_membership_before_mutation(error)),
            }
        }
    }

    async fn reconcile_prepare(
        &self,
        base: &MembershipSnapshot,
        request: &PrepareMembershipRequest,
        deadline: Instant,
    ) -> DdlResult<Option<MembershipSnapshot>> {
        let response = timeout_at(
            deadline,
            self.membership
                .get(GetMembershipRequest::new(self.identity)),
        )
        .await
        .map_err(|_| DdlFailure::needs_restart(deadline_error()))?;
        match response {
            Ok(response) => {
                let Some(snapshot) = response.into_snapshot() else {
                    return Err(DdlFailure::needs_restart(conflict_error()));
                };
                if !same_physical_layout(base, &snapshot) {
                    return Err(DdlFailure::needs_restart(conflict_error()));
                }
                if snapshot.state() == MembershipState::Active
                    && snapshot.metadata_version() == request.expected_metadata_version()
                    && snapshot.active_membership() == request.active_membership()
                {
                    return Ok(None);
                }
                let validated =
                    crate::embedded_sql::membership::PrepareMembershipResponse::validate(
                        request, snapshot,
                    )
                    .map_err(|_| DdlFailure::needs_restart(conflict_error()))?;
                if validated.outcome() != PrepareMembershipOutcome::Prepared {
                    return Err(DdlFailure::needs_restart(conflict_error()));
                }
                Ok(Some(validated.snapshot().clone()))
            }
            Err(error) if error.is_retryable() => {
                sleep_until_retry_after_possible_side_effect(deadline).await?;
                Ok(None)
            }
            Err(_) => Err(DdlFailure::needs_restart(conflict_error())),
        }
    }

    async fn commit_membership(
        &self,
        base: &MembershipSnapshot,
        prepared: &MembershipSnapshot,
        proposed: Membership,
        token: MembershipOperationToken,
    ) -> DdlResult<MembershipSnapshot> {
        if !same_physical_layout(base, prepared) {
            return Err(DdlFailure::needs_restart(conflict_error()));
        }
        let request = CommitMembershipRequest::new(
            self.identity,
            prepared.metadata_version(),
            base.active_membership().clone(),
            proposed,
            token,
        )
        .map_err(|_| DdlFailure::needs_restart(conflict_error()))?;
        let deadline = Instant::now() + self.phase_timeout;
        loop {
            let response = timeout_at(deadline, self.membership.commit(request.clone()))
                .await
                .map_err(|_| DdlFailure::needs_restart(deadline_error()))?;
            match response {
                Ok(response) => {
                    if !same_physical_layout(prepared, response.snapshot()) {
                        return Err(DdlFailure::needs_restart(conflict_error()));
                    }
                    return Ok(response.snapshot().clone());
                }
                Err(error) if error.is_ambiguous() || error.is_retryable() => {
                    if let Some(snapshot) =
                        self.reconcile_commit(prepared, &request, deadline).await?
                    {
                        return Ok(snapshot);
                    }
                }
                Err(_) => return Err(DdlFailure::needs_restart(conflict_error())),
            }
        }
    }

    async fn reconcile_commit(
        &self,
        prepared: &MembershipSnapshot,
        request: &CommitMembershipRequest,
        deadline: Instant,
    ) -> DdlResult<Option<MembershipSnapshot>> {
        let response = timeout_at(
            deadline,
            self.membership
                .get(GetMembershipRequest::new(self.identity)),
        )
        .await
        .map_err(|_| DdlFailure::needs_restart(deadline_error()))?;
        match response {
            Ok(response) => {
                let snapshot = response
                    .into_snapshot()
                    .ok_or_else(|| DdlFailure::needs_restart(conflict_error()))?;
                if !same_physical_layout(prepared, &snapshot) {
                    return Err(DdlFailure::needs_restart(conflict_error()));
                }
                if snapshot.state() == MembershipState::UpdatingMembership
                    && snapshot.metadata_version() == request.expected_metadata_version()
                    && snapshot.active_membership() == request.active_membership()
                    && snapshot.prepared_membership() == Some(request.proposed_membership())
                    && snapshot
                        .pending_operation()
                        .is_some_and(|operation| operation.token() == request.operation_token())
                {
                    return Ok(None);
                }
                let response = crate::embedded_sql::membership::CommitMembershipResponse::validate(
                    request, snapshot,
                )
                .map_err(|_| DdlFailure::needs_restart(conflict_error()))?;
                Ok(Some(response.snapshot().clone()))
            }
            Err(error) if error.is_retryable() => {
                sleep_until_retry_after_possible_side_effect(deadline).await?;
                Ok(None)
            }
            Err(_) => Err(DdlFailure::needs_restart(conflict_error())),
        }
    }

    async fn wait_active_applied(
        &self,
        initial: &MembershipSnapshot,
        proposed: &Membership,
        metadata_version: u64,
    ) -> DdlResult<MembershipSnapshot> {
        if active_target_is_applied(initial, initial, self.identity, proposed, metadata_version) {
            return Ok(initial.clone());
        }
        let deadline = Instant::now() + self.phase_timeout;
        loop {
            let response = timeout_at(
                deadline,
                self.membership
                    .get(GetMembershipRequest::new(self.identity)),
            )
            .await
            .map_err(|_| DdlFailure::needs_restart(deadline_error()))?;
            match response {
                Ok(response) => {
                    let snapshot = response
                        .into_snapshot()
                        .ok_or_else(|| DdlFailure::needs_restart(conflict_error()))?;
                    if active_target_is_applied(
                        &snapshot,
                        initial,
                        self.identity,
                        proposed,
                        metadata_version,
                    ) {
                        return Ok(snapshot);
                    }
                    if snapshot.state() != MembershipState::Active
                        || snapshot.metadata_version() != metadata_version
                        || snapshot.active_membership() != proposed
                    {
                        return Err(DdlFailure::needs_restart(conflict_error()));
                    }
                    sleep_until_retry_after_possible_side_effect(deadline).await?;
                }
                Err(error) if error.is_retryable() => {
                    sleep_until_retry_after_possible_side_effect(deadline).await?
                }
                Err(_) => return Err(DdlFailure::needs_restart(conflict_error())),
            }
        }
    }
}

fn active_target_is_applied(
    snapshot: &MembershipSnapshot,
    expected_layout: &MembershipSnapshot,
    identity: MembershipIdentity,
    membership: &Membership,
    metadata_version: u64,
) -> bool {
    same_physical_layout(snapshot, expected_layout)
        && snapshot.identity() == identity
        && snapshot.state() == MembershipState::Active
        && snapshot.metadata_version() == metadata_version
        && snapshot.active_membership() == membership
        && snapshot.region_binding().applied_metadata_version() == metadata_version
}

fn same_physical_layout(left: &MembershipSnapshot, right: &MembershipSnapshot) -> bool {
    left.partitioning() == right.partitioning()
        && left.fragment_bindings().len() == right.fragment_bindings().len()
        && left
            .fragment_bindings()
            .iter()
            .zip(right.fragment_bindings())
            .all(|(left, right)| {
                left.fragment_id() == right.fragment_id()
                    && same_region_binding_spec(left.region_binding(), right.region_binding())
            })
}

fn same_region_binding_spec(
    left: crate::embedded_sql::membership::MembershipRegionBinding,
    right: crate::embedded_sql::membership::MembershipRegionBinding,
) -> bool {
    left.region_id() == right.region_id()
        && left.region_epoch_version() == right.region_epoch_version()
        && left.region_epoch_conf_version() == right.region_epoch_conf_version()
        && left.shard_id() == right.shard_id()
}

fn membership_with_table(
    base: &Membership,
    table: &TableBundle,
    target_version: u64,
) -> Result<Membership> {
    let mut members = base.members().to_vec();
    members.push(
        MembershipMember::new(
            table.table_id(),
            table.partition_id(),
            table.secondary_index_ids().collect(),
        )
        .map_err(|_| conflict_error())?,
    );
    members.sort_by_key(|member| (member.table_id(), member.partition_id()));
    Membership::new(target_version, members).map_err(|_| conflict_error())
}

fn encode_insert<T: crate::storage::table_group_codec::CatalogRecord>(
    record: &T,
    key: std::result::Result<txn_types::Key, crate::storage::table_group_codec::Error>,
) -> DdlResult<CatalogMutation> {
    let key = key
        .map_err(map_codec_error)
        .map_err(DdlFailure::continuing)?;
    let value = encode_catalog_record(record)
        .map_err(map_codec_error)
        .map_err(DdlFailure::continuing)?;
    Ok(CatalogMutation::Insert(key, value))
}

fn encode_put<T: crate::storage::table_group_codec::CatalogRecord>(
    record: &T,
    key: std::result::Result<txn_types::Key, crate::storage::table_group_codec::Error>,
) -> DdlResult<CatalogMutation> {
    let key = key
        .map_err(map_codec_error)
        .map_err(DdlFailure::continuing)?;
    let value = encode_catalog_record(record)
        .map_err(map_codec_error)
        .map_err(DdlFailure::continuing)?;
    Ok(CatalogMutation::Put(key, value))
}

async fn sleep_until_retry_before_side_effect(deadline: Instant) -> DdlResult<()> {
    if !sleep_for_retry(deadline).await {
        return Err(DdlFailure::continuing(deadline_error()));
    }
    Ok(())
}

async fn sleep_until_retry_after_possible_side_effect(deadline: Instant) -> DdlResult<()> {
    if !sleep_for_retry(deadline).await {
        return Err(DdlFailure::needs_restart(deadline_error()));
    }
    Ok(())
}

async fn sleep_for_retry(deadline: Instant) -> bool {
    if Instant::now() >= deadline {
        return false;
    }
    sleep(RETRY_INTERVAL.min(deadline.saturating_duration_since(Instant::now()))).await;
    true
}

fn classify_pre_side_effect_failure(error: Error) -> DdlFailure {
    if error.class() == ErrorClass::Undetermined {
        DdlFailure::needs_restart(error)
    } else {
        DdlFailure::continuing(error)
    }
}

fn classify_membership_before_mutation(error: MembershipError) -> DdlFailure {
    match error.kind() {
        MembershipErrorKind::AmbiguousTransport => {
            DdlFailure::needs_restart(ddl_error(DdlErrorKind::Undetermined))
        }
        MembershipErrorKind::RetryableTransport | MembershipErrorKind::Transport => {
            DdlFailure::continuing(deadline_error())
        }
        MembershipErrorKind::InvalidRequest
        | MembershipErrorKind::InvalidResponse
        | MembershipErrorKind::NotFound
        | MembershipErrorKind::Conflict
        | MembershipErrorKind::Rejected => DdlFailure::continuing(conflict_error()),
    }
}

fn lifecycle_from_u8(value: u8) -> CatalogLifecycleState {
    match value {
        value if value == CatalogLifecycleState::Starting as u8 => CatalogLifecycleState::Starting,
        value if value == CatalogLifecycleState::Recovering as u8 => {
            CatalogLifecycleState::Recovering
        }
        value if value == CatalogLifecycleState::Ready as u8 => CatalogLifecycleState::Ready,
        value if value == CatalogLifecycleState::Transitioning as u8 => {
            CatalogLifecycleState::Transitioning
        }
        value if value == CatalogLifecycleState::NeedsRestartRecovery as u8 => {
            CatalogLifecycleState::NeedsRestartRecovery
        }
        value if value == CatalogLifecycleState::Failed as u8 => CatalogLifecycleState::Failed,
        value if value == CatalogLifecycleState::ShuttingDown as u8 => {
            CatalogLifecycleState::ShuttingDown
        }
        value if value == CatalogLifecycleState::Stopped as u8 => CatalogLifecycleState::Stopped,
        _ => unreachable!("catalog runtime stores only CatalogLifecycleState values"),
    }
}

#[derive(Clone, Copy)]
enum DdlPhase {
    Request,
    PrepareMembership,
    StageCatalog,
    CommitMembership,
    PublishCatalog,
    Response,
}

#[derive(Clone, Copy)]
enum DdlOutcome {
    Success,
    Conflict,
    ResourceLimit,
    Deadline,
    Undetermined,
    Shutdown,
}

fn record_lifecycle(state: CatalogLifecycleState) {
    match state {
        CatalogLifecycleState::Starting => &EMBEDDED_SQL_CATALOG_LIFECYCLE_TOTAL.starting,
        CatalogLifecycleState::Recovering => &EMBEDDED_SQL_CATALOG_LIFECYCLE_TOTAL.recovering,
        CatalogLifecycleState::Ready => &EMBEDDED_SQL_CATALOG_LIFECYCLE_TOTAL.ready,
        CatalogLifecycleState::Transitioning => &EMBEDDED_SQL_CATALOG_LIFECYCLE_TOTAL.transitioning,
        CatalogLifecycleState::NeedsRestartRecovery => {
            &EMBEDDED_SQL_CATALOG_LIFECYCLE_TOTAL.needs_restart_recovery
        }
        CatalogLifecycleState::Failed => &EMBEDDED_SQL_CATALOG_LIFECYCLE_TOTAL.failed,
        CatalogLifecycleState::ShuttingDown => &EMBEDDED_SQL_CATALOG_LIFECYCLE_TOTAL.shutting_down,
        CatalogLifecycleState::Stopped => &EMBEDDED_SQL_CATALOG_LIFECYCLE_TOTAL.stopped,
    }
    .inc();
}

fn record_ddl(phase: DdlPhase, outcome: DdlOutcome) {
    let phase = match phase {
        DdlPhase::Request => &EMBEDDED_SQL_DDL_OPERATIONS_TOTAL.request,
        DdlPhase::PrepareMembership => &EMBEDDED_SQL_DDL_OPERATIONS_TOTAL.prepare_membership,
        DdlPhase::StageCatalog => &EMBEDDED_SQL_DDL_OPERATIONS_TOTAL.stage_catalog,
        DdlPhase::CommitMembership => &EMBEDDED_SQL_DDL_OPERATIONS_TOTAL.commit_membership,
        DdlPhase::PublishCatalog => &EMBEDDED_SQL_DDL_OPERATIONS_TOTAL.publish_catalog,
        DdlPhase::Response => &EMBEDDED_SQL_DDL_OPERATIONS_TOTAL.response,
    };
    match outcome {
        DdlOutcome::Success => &phase.success,
        DdlOutcome::Conflict => &phase.conflict,
        DdlOutcome::ResourceLimit => &phase.resource_limit,
        DdlOutcome::Deadline => &phase.deadline,
        DdlOutcome::Undetermined => &phase.undetermined,
        DdlOutcome::Shutdown => &phase.shutdown,
    }
    .inc();
}

fn outcome_for_error(class: ErrorClass) -> DdlOutcome {
    match class {
        ErrorClass::ResourceLimit => DdlOutcome::ResourceLimit,
        ErrorClass::Undetermined => DdlOutcome::Undetermined,
        ErrorClass::Shutdown => DdlOutcome::Shutdown,
        ErrorClass::Transport => DdlOutcome::Deadline,
        _ => DdlOutcome::Conflict,
    }
}

fn ddl_error(kind: DdlErrorKind) -> Error {
    Error::Ddl { kind }
}

#[cfg(feature = "failpoints")]
fn injected_ddl_interruption() -> DdlResult<()> {
    Err(DdlFailure::needs_restart(ddl_error(
        DdlErrorKind::Undetermined,
    )))
}

fn conflict_error() -> Error {
    ddl_error(DdlErrorKind::Conflict)
}

fn deadline_error() -> Error {
    ddl_error(DdlErrorKind::DeadlineExceeded)
}

#[cfg(test)]
mod tests {
    use std::{
        collections::VecDeque,
        sync::atomic::{AtomicU64, Ordering},
        time::Duration,
    };

    use futures::future;
    use tokio::sync::{Notify, Semaphore};

    use super::*;
    use crate::embedded_sql::{
        membership::{
            CommitMembershipResponse, GetMembershipResponse, MembershipApi, MembershipCallCounts,
            MembershipCapacity, MembershipCapacityAction, MembershipCapacityState,
            MembershipPlacement, MembershipPolicy, MembershipRegionBinding, MembershipResult,
            PendingMembershipOperation, PrepareMembershipResponse,
        },
        tpcc::schema::{TPCC_DATABASE_NAME, table_schema},
    };

    const KEYSPACE_ID: u32 = 7;
    const TABLE_GROUP_ID: u64 = 9;
    const REGION_ID: u64 = 11;

    fn identity() -> MembershipIdentity {
        MembershipIdentity::new(KEYSPACE_ID, TABLE_GROUP_ID).unwrap()
    }

    fn policy() -> MembershipPolicy {
        MembershipPolicy::new(
            true,
            MembershipCapacity::new(
                [u64::MAX; 6],
                MembershipCapacityAction::Reject,
                MembershipCapacityState::Healthy,
                [0; 6],
                Vec::new(),
                1,
            )
            .unwrap(),
            MembershipPlacement::new(1, Vec::new(), Vec::new(), Vec::new()).unwrap(),
        )
        .unwrap()
    }

    fn membership_snapshot(
        metadata_version: u64,
        applied_metadata_version: u64,
        state: MembershipState,
        active: Membership,
        prepared: Option<Membership>,
        operation: Option<PendingMembershipOperation>,
    ) -> MembershipSnapshot {
        MembershipSnapshot::new(
            identity(),
            metadata_version,
            1,
            state,
            active,
            prepared,
            operation,
            MembershipRegionBinding::new(REGION_ID, 1, 1, REGION_ID, applied_metadata_version)
                .unwrap(),
            policy(),
        )
        .unwrap()
    }

    fn empty_membership(version: u64) -> Membership {
        Membership::new(version, Vec::new()).unwrap()
    }

    fn base_database_view(database_id: u64) -> CatalogView {
        let database = DatabaseDescriptor::new(database_id, 1).unwrap();
        let root = CatalogRoot::new(
            CatalogVersions {
                schema: 1,
                membership: 1,
                metadata: 1,
            },
            CatalogCounts {
                databases: 1,
                tables: 0,
                secondary_indexes: 0,
            },
            public_manifest_digest(&database, &[]).unwrap(),
        )
        .unwrap();
        CatalogView {
            root: Some(root),
            database: Some(database),
            tables: Vec::new(),
            operation: None,
        }
    }

    fn allocated_ids(template: &TableSchema, first: u64) -> TableObjectIds {
        let column_start = first + 1;
        let column_end = column_start + template.columns.len() as u64;
        let index_end = column_end + template.secondary_indexes.len() as u64;
        TableObjectIds {
            table_id: first,
            column_ids: (column_start..column_end).collect(),
            secondary_index_ids: (column_end..index_end).collect(),
        }
    }

    fn public_table_view(
        base: &CatalogView,
        template: &'static TableSchema,
        ids: TableObjectIds,
        token: [u8; 32],
    ) -> CatalogView {
        let database = base.database.clone().unwrap();
        let base_versions = base.root.as_ref().unwrap().versions();
        let target = base_versions.checked_table_transition_target().unwrap();
        let operation = DdlOperationRecord::new_staged(
            token,
            template.ddl_digest(),
            database.object_id(),
            &ids,
            base_versions,
            target,
        )
        .unwrap()
        .into_state(DdlOperationState::Public)
        .unwrap();
        let table = TableBundle::from_template(
            template,
            database.object_id(),
            ids,
            target,
            TableVisibility::Public,
        )
        .unwrap();
        let mut tables = base.tables.clone();
        tables.push(table);
        tables.sort_by_key(TableBundle::table_id);
        let root = CatalogRoot::new(
            target,
            CatalogCounts {
                databases: 1,
                tables: tables.len() as u16,
                secondary_indexes: tables
                    .iter()
                    .map(|table| table.secondary_index_ids().count())
                    .sum::<usize>() as u16,
            },
            public_manifest_digest(&database, &tables).unwrap(),
        )
        .unwrap();
        CatalogView {
            root: Some(root),
            database: Some(database),
            tables,
            operation: Some(operation),
        }
    }

    struct BlockingExecutor {
        calls: AtomicUsize,
        active: AtomicUsize,
        maximum_active: AtomicUsize,
        started: Notify,
        release: Semaphore,
    }

    impl BlockingExecutor {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                calls: AtomicUsize::new(0),
                active: AtomicUsize::new(0),
                maximum_active: AtomicUsize::new(0),
                started: Notify::new(),
                release: Semaphore::new(0),
            })
        }

        async fn wait_for_calls(&self, expected: usize) {
            timeout(Duration::from_secs(1), async {
                while self.calls.load(Ordering::Acquire) < expected {
                    self.started.notified().await;
                }
            })
            .await
            .unwrap();
        }
    }

    impl DdlJobExecutor for BlockingExecutor {
        fn execute(&self, _request: ValidatedDdl) -> BoxFuture<'_, DdlResult<()>> {
            Box::pin(async move {
                self.calls.fetch_add(1, Ordering::AcqRel);
                let active = self.active.fetch_add(1, Ordering::AcqRel) + 1;
                self.maximum_active.fetch_max(active, Ordering::AcqRel);
                self.started.notify_waiters();
                self.release.acquire().await.unwrap().forget();
                self.active.fetch_sub(1, Ordering::AcqRel);
                Ok(())
            })
        }
    }

    struct ImmediateExecutor;

    impl DdlJobExecutor for ImmediateExecutor {
        fn execute(&self, _request: ValidatedDdl) -> BoxFuture<'_, DdlResult<()>> {
            Box::pin(async { Ok(()) })
        }
    }

    fn runtime_with_executor(executor: Arc<dyn DdlJobExecutor>, capacity: usize) -> CatalogRuntime {
        CatalogRuntime::start_with_executor(
            executor,
            Arc::new(CatalogSnapshotHolder::default()),
            capacity,
            Duration::from_secs(1),
        )
    }

    async fn wait_for_waiting(runtime: &CatalogRuntime, expected: usize) {
        timeout(Duration::from_secs(1), async {
            while runtime.evidence().ddl_waiting != expected {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    #[test]
    fn insert_evidence_accumulates_fixed_success_dimensions() {
        let holder = CatalogSnapshotHolder::default();
        let evidence = DdlEvidence::new(CatalogLifecycleState::Ready);
        assert_eq!(evidence.snapshot(&holder).insert_statements, 0);

        evidence.record_insert(1024, 3072);
        evidence.record_check(crate::embedded_sql::tpcc::check::CheckPlanId::TpccCheck04);

        let snapshot = evidence.snapshot(&holder);
        assert_eq!(snapshot.insert_statements, 1);
        assert_eq!(snapshot.insert_rows, 1024);
        assert_eq!(snapshot.insert_mutations, 3072);
        assert_eq!(snapshot.one_participant_commits, 1);
        assert_eq!(snapshot.one_pc_commits, 1);
        assert_eq!(snapshot.check_executions[3], 1);
        assert!(!snapshot.invalid);
    }

    #[tokio::test]
    async fn retry_deadline_classification_depends_on_possible_side_effect() {
        let before_side_effect = sleep_until_retry_before_side_effect(Instant::now())
            .await
            .unwrap_err();
        assert_eq!(before_side_effect.disposition, FailureDisposition::Continue);
        assert!(matches!(
            before_side_effect.error,
            Error::Ddl {
                kind: DdlErrorKind::DeadlineExceeded
            }
        ));

        let after_possible_side_effect =
            sleep_until_retry_after_possible_side_effect(Instant::now())
                .await
                .unwrap_err();
        assert_eq!(
            after_possible_side_effect.disposition,
            FailureDisposition::NeedsRestart
        );
        assert!(matches!(
            after_possible_side_effect.error,
            Error::Ddl {
                kind: DdlErrorKind::DeadlineExceeded
            }
        ));
    }

    #[tokio::test]
    async fn queue_saturation_precedes_execution_and_worker_is_strictly_serial() {
        let executor = BlockingExecutor::new();
        let runtime = Arc::new(runtime_with_executor(executor.clone(), 1));
        let first_runtime = Arc::clone(&runtime);
        let first = tokio::spawn(async move {
            first_runtime
                .submit(ValidatedDdl::Database(TPCC_DATABASE_NAME))
                .await
        });
        executor.wait_for_calls(1).await;

        let second_runtime = Arc::clone(&runtime);
        let second = tokio::spawn(async move {
            second_runtime
                .submit(ValidatedDdl::Database(TPCC_DATABASE_NAME))
                .await
        });
        wait_for_waiting(&runtime, 1).await;
        let error = runtime
            .submit(ValidatedDdl::Database(TPCC_DATABASE_NAME))
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            Error::Ddl {
                kind: DdlErrorKind::QueueFull
            }
        ));
        assert_eq!(executor.calls.load(Ordering::Acquire), 1);

        executor.release.add_permits(2);
        first.await.unwrap().unwrap();
        second.await.unwrap().unwrap();
        assert_eq!(executor.calls.load(Ordering::Acquire), 2);
        assert_eq!(executor.maximum_active.load(Ordering::Acquire), 1);
        runtime.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn published_snapshot_remains_available_during_ddl_transition() {
        let executor = BlockingExecutor::new();
        let holder = Arc::new(CatalogSnapshotHolder::default());
        let published = CatalogSnapshot::for_test();
        holder.publish(Arc::clone(&published)).unwrap();
        let runtime = Arc::new(CatalogRuntime::start_with_executor(
            executor.clone(),
            holder,
            1,
            Duration::from_secs(1),
        ));

        let submitted_runtime = Arc::clone(&runtime);
        let submitted = tokio::spawn(async move {
            submitted_runtime
                .submit(ValidatedDdl::Database(TPCC_DATABASE_NAME))
                .await
        });
        executor.wait_for_calls(1).await;
        assert_eq!(
            runtime.evidence().catalog_state,
            CatalogLifecycleState::Transitioning
        );

        let visible = runtime.snapshot().unwrap().unwrap();
        assert!(Arc::ptr_eq(&visible, &published));

        executor.release.add_permits(1);
        submitted.await.unwrap().unwrap();
        runtime.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn immediate_worker_receive_preserves_queue_accounting() {
        const SUBMITTERS: usize = 16;
        const SUBMISSIONS_PER_TASK: usize = 128;

        let runtime = Arc::new(runtime_with_executor(
            Arc::new(ImmediateExecutor),
            SUBMITTERS,
        ));
        let observer_runtime = Arc::clone(&runtime);
        let observing = Arc::new(AtomicBool::new(true));
        let observer_flag = Arc::clone(&observing);
        let observer = tokio::spawn(async move {
            while observer_flag.load(Ordering::Acquire) {
                let evidence = observer_runtime.evidence();
                assert!(evidence.ddl_waiting <= SUBMITTERS);
                assert!(!evidence.invalid);
                tokio::task::yield_now().await;
            }
        });

        let mut submitters = Vec::with_capacity(SUBMITTERS);
        for _ in 0..SUBMITTERS {
            let runtime = Arc::clone(&runtime);
            submitters.push(tokio::spawn(async move {
                for _ in 0..SUBMISSIONS_PER_TASK {
                    runtime
                        .submit(ValidatedDdl::Database(TPCC_DATABASE_NAME))
                        .await
                        .unwrap();
                }
            }));
        }
        for submitter in submitters {
            submitter.await.unwrap();
        }
        observing.store(false, Ordering::Release);
        observer.await.unwrap();

        let evidence = runtime.evidence();
        assert_eq!(
            evidence.ddl_queued,
            (SUBMITTERS * SUBMISSIONS_PER_TASK) as u64
        );
        assert_eq!(evidence.ddl_completed, evidence.ddl_queued);
        assert_eq!(evidence.ddl_waiting, 0);
        assert_eq!(evidence.ddl_active, 0);
        assert!(!evidence.invalid);
        runtime.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn dropped_response_receiver_does_not_cancel_worker_owned_ddl() {
        let executor = BlockingExecutor::new();
        let runtime = Arc::new(runtime_with_executor(executor.clone(), 1));
        let submitted_runtime = Arc::clone(&runtime);
        let submitted = tokio::spawn(async move {
            submitted_runtime
                .submit(ValidatedDdl::Database(TPCC_DATABASE_NAME))
                .await
        });
        executor.wait_for_calls(1).await;
        submitted.abort();
        executor.release.add_permits(1);
        timeout(Duration::from_secs(1), async {
            while runtime.evidence().ddl_completed != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(executor.calls.load(Ordering::Acquire), 1);
        runtime.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn shutdown_rejects_queued_jobs_and_drains_only_worker_owned_job() {
        let executor = BlockingExecutor::new();
        let runtime = Arc::new(runtime_with_executor(executor.clone(), 1));
        let first_runtime = Arc::clone(&runtime);
        let first = tokio::spawn(async move {
            first_runtime
                .submit(ValidatedDdl::Database(TPCC_DATABASE_NAME))
                .await
        });
        executor.wait_for_calls(1).await;
        let second_runtime = Arc::clone(&runtime);
        let second = tokio::spawn(async move {
            second_runtime
                .submit(ValidatedDdl::Database(TPCC_DATABASE_NAME))
                .await
        });
        wait_for_waiting(&runtime, 1).await;

        let shutdown_runtime = Arc::clone(&runtime);
        let shutdown = tokio::spawn(async move { shutdown_runtime.shutdown().await });
        timeout(Duration::from_secs(1), async {
            while runtime.evidence().catalog_state != CatalogLifecycleState::ShuttingDown {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        executor.release.add_permits(1);
        first.await.unwrap().unwrap();
        let error = second.await.unwrap().unwrap_err();
        assert!(matches!(
            error,
            Error::Ddl {
                kind: DdlErrorKind::ShuttingDown
            }
        ));
        shutdown.await.unwrap().unwrap();
        let evidence = runtime.evidence();
        assert_eq!(evidence.catalog_state, CatalogLifecycleState::Stopped);
        assert_eq!(evidence.shutdown_drained_jobs, 1);
        assert_eq!(evidence.shutdown_rejected_jobs, 1);
        assert_eq!(executor.calls.load(Ordering::Acquire), 1);
    }

    struct FakeMembershipApi {
        state: Mutex<MembershipSnapshot>,
        events: Arc<Mutex<Vec<&'static str>>>,
        get_calls: AtomicU64,
        prepare_calls: AtomicU64,
        commit_calls: AtomicU64,
        proposed: Mutex<Option<Membership>>,
    }

    impl FakeMembershipApi {
        fn new(state: MembershipSnapshot, events: Arc<Mutex<Vec<&'static str>>>) -> Arc<Self> {
            Arc::new(Self {
                state: Mutex::new(state),
                events,
                get_calls: AtomicU64::new(0),
                prepare_calls: AtomicU64::new(0),
                commit_calls: AtomicU64::new(0),
                proposed: Mutex::new(None),
            })
        }
    }

    impl crate::embedded_sql::membership::MembershipApi for FakeMembershipApi {
        fn get(
            &self,
            request: GetMembershipRequest,
        ) -> BoxFuture<'_, MembershipResult<GetMembershipResponse>> {
            self.events.lock().unwrap().push("membership.get");
            self.get_calls.fetch_add(1, Ordering::Relaxed);
            let response =
                GetMembershipResponse::validate(&request, Some(self.state.lock().unwrap().clone()));
            Box::pin(future::ready(response))
        }

        fn prepare(
            &self,
            request: PrepareMembershipRequest,
        ) -> BoxFuture<'_, MembershipResult<PrepareMembershipResponse>> {
            self.events.lock().unwrap().push("membership.prepare");
            self.prepare_calls.fetch_add(1, Ordering::Relaxed);
            let prepared_metadata = request.expected_metadata_version() + 1;
            let snapshot = membership_snapshot(
                prepared_metadata,
                request.expected_metadata_version(),
                MembershipState::UpdatingMembership,
                request.active_membership().clone(),
                Some(request.proposed_membership().clone()),
                Some(
                    PendingMembershipOperation::new(
                        request.operation_token().clone(),
                        request.expected_metadata_version(),
                        prepared_metadata,
                    )
                    .unwrap(),
                ),
            );
            *self.state.lock().unwrap() = snapshot.clone();
            *self.proposed.lock().unwrap() = Some(request.proposed_membership().clone());
            Box::pin(future::ready(PrepareMembershipResponse::validate(
                &request, snapshot,
            )))
        }

        fn commit(
            &self,
            request: CommitMembershipRequest,
        ) -> BoxFuture<'_, MembershipResult<CommitMembershipResponse>> {
            self.events.lock().unwrap().push("membership.commit");
            self.commit_calls.fetch_add(1, Ordering::Relaxed);
            let final_metadata = request.expected_metadata_version() + 1;
            let snapshot = membership_snapshot(
                final_metadata,
                final_metadata,
                MembershipState::Active,
                request.proposed_membership().clone(),
                None,
                None,
            );
            *self.state.lock().unwrap() = snapshot.clone();
            Box::pin(future::ready(CommitMembershipResponse::validate(
                &request, snapshot,
            )))
        }

        fn abort(
            &self,
            _request: crate::embedded_sql::membership::AbortMembershipRequest,
        ) -> BoxFuture<'_, MembershipResult<crate::embedded_sql::membership::AbortMembershipResponse>>
        {
            panic!("Step 16 happy-path DDL must not abort membership")
        }

        fn call_counts(&self) -> MembershipCallCounts {
            MembershipCallCounts {
                get: self.get_calls.load(Ordering::Relaxed),
                prepare: self.prepare_calls.load(Ordering::Relaxed),
                commit: self.commit_calls.load(Ordering::Relaxed),
                success: self.get_calls.load(Ordering::Relaxed)
                    + self.prepare_calls.load(Ordering::Relaxed)
                    + self.commit_calls.load(Ordering::Relaxed),
                ..MembershipCallCounts::default()
            }
        }
    }

    struct FakeCatalogAccess {
        load_views: Mutex<VecDeque<CatalogView>>,
        publish_views: Mutex<VecDeque<CatalogView>>,
        events: Arc<Mutex<Vec<&'static str>>>,
    }

    impl CatalogAccess for FakeCatalogAccess {
        fn load<'a>(
            &'a self,
            _membership: &'a MembershipSnapshot,
        ) -> BoxFuture<'a, Result<CatalogView>> {
            self.events.lock().unwrap().push("catalog.load");
            Box::pin(future::ready(Ok(self
                .load_views
                .lock()
                .unwrap()
                .pop_front()
                .unwrap())))
        }

        fn publish<'a>(
            &'a self,
            _membership: &'a MembershipSnapshot,
        ) -> BoxFuture<'a, Result<CatalogView>> {
            self.events.lock().unwrap().push("catalog.publish");
            Box::pin(future::ready(Ok(self
                .publish_views
                .lock()
                .unwrap()
                .pop_front()
                .unwrap())))
        }
    }

    #[derive(Clone, Copy)]
    enum WriteBehavior {
        Success,
        Retryable,
        Undetermined,
    }

    struct FakeCatalogStorage {
        next_id: AtomicU64,
        writes: Mutex<Vec<CatalogWrite>>,
        behaviors: Mutex<VecDeque<WriteBehavior>>,
        events: Arc<Mutex<Vec<&'static str>>>,
    }

    impl FakeCatalogStorage {
        fn new(
            first_id: u64,
            behaviors: Vec<WriteBehavior>,
            events: Arc<Mutex<Vec<&'static str>>>,
        ) -> Arc<Self> {
            Arc::new(Self {
                next_id: AtomicU64::new(first_id),
                writes: Mutex::new(Vec::new()),
                behaviors: Mutex::new(behaviors.into()),
                events,
            })
        }
    }

    impl CatalogStorage for FakeCatalogStorage {
        fn allocate_object_id(&self) -> Result<u64> {
            self.events.lock().unwrap().push("storage.allocate");
            Ok(self.next_id.fetch_add(1, Ordering::Relaxed))
        }

        fn write(&self, write: CatalogWrite) -> BoxFuture<'_, StoragePhaseResult<()>> {
            let behavior = self
                .behaviors
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(WriteBehavior::Success);
            match behavior {
                WriteBehavior::Success => {
                    self.events.lock().unwrap().push("storage.write");
                    self.writes.lock().unwrap().push(write);
                    Box::pin(future::ready(Ok(())))
                }
                WriteBehavior::Retryable => {
                    self.events.lock().unwrap().push("storage.retry");
                    Box::pin(future::ready(Err(StoragePhaseError::Retryable)))
                }
                WriteBehavior::Undetermined => {
                    self.events.lock().unwrap().push("storage.undetermined");
                    Box::pin(future::ready(Err(StoragePhaseError::RequiresRestart(
                        Error::from(crate::storage::local_txn::Error::Undetermined),
                    ))))
                }
            }
        }
    }

    struct FixedTokenGenerator([u8; 32]);

    impl TokenGenerator for FixedTokenGenerator {
        fn generate(&self) -> Result<[u8; 32]> {
            Ok(self.0)
        }
    }

    fn executor(
        membership: Arc<FakeMembershipApi>,
        storage: Arc<FakeCatalogStorage>,
        catalog: Arc<FakeCatalogAccess>,
        token: [u8; 32],
    ) -> Arc<CatalogDdlExecutor> {
        Arc::new(CatalogDdlExecutor {
            identity: identity(),
            membership,
            storage,
            catalog,
            token_generator: Arc::new(FixedTokenGenerator(token)),
            phase_timeout: Duration::from_secs(1),
        })
    }

    #[tokio::test]
    async fn database_ddl_is_one_ordinary_write_then_validated_publication() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let membership = FakeMembershipApi::new(
            membership_snapshot(
                1,
                1,
                MembershipState::Active,
                empty_membership(1),
                None,
                None,
            ),
            Arc::clone(&events),
        );
        let storage =
            FakeCatalogStorage::new(100, vec![WriteBehavior::Success], Arc::clone(&events));
        let expected = base_database_view(100);
        let catalog = Arc::new(FakeCatalogAccess {
            load_views: Mutex::new(
                vec![CatalogView {
                    root: None,
                    database: None,
                    tables: Vec::new(),
                    operation: None,
                }]
                .into(),
            ),
            publish_views: Mutex::new(vec![expected].into()),
            events: Arc::clone(&events),
        });
        let executor = executor(
            Arc::clone(&membership),
            Arc::clone(&storage),
            catalog,
            [7; 32],
        );

        assert!(
            executor
                .execute(ValidatedDdl::Database(TPCC_DATABASE_NAME))
                .await
                .is_ok()
        );
        let writes = storage.writes.lock().unwrap();
        assert_eq!(writes.len(), 1);
        assert!(matches!(writes[0].mode, CatalogWriteMode::Ordinary));
        assert_eq!(writes[0].mutations.len(), 2);
        assert!(
            writes[0]
                .mutations
                .iter()
                .all(|mutation| matches!(mutation, CatalogMutation::Insert(_, _)))
        );
        assert_eq!(membership.call_counts().prepare, 0);
        assert_eq!(membership.call_counts().commit, 0);
        assert_eq!(
            *events.lock().unwrap(),
            vec![
                "membership.get",
                "catalog.load",
                "storage.allocate",
                "storage.write",
                "catalog.publish",
            ]
        );
    }

    #[tokio::test]
    async fn table_ddl_preserves_four_phases_and_complete_inline_index_membership() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let database_only = base_database_view(1);
        let previous_template = table_schema("warehouse").unwrap();
        let previous_ids = allocated_ids(previous_template, 10);
        let base = public_table_view(
            &database_only,
            previous_template,
            previous_ids.clone(),
            [8; 32],
        );
        let active_membership = Membership::new(
            2,
            vec![
                MembershipMember::new(
                    previous_ids.table_id,
                    0,
                    previous_ids.secondary_index_ids.clone(),
                )
                .unwrap(),
            ],
        )
        .unwrap();
        let base_membership =
            membership_snapshot(3, 3, MembershipState::Active, active_membership, None, None);
        let membership = FakeMembershipApi::new(base_membership, Arc::clone(&events));
        let template = table_schema("history").unwrap();
        assert_eq!(template.secondary_indexes.len(), 2);
        let ids = allocated_ids(template, 100);
        let target = public_table_view(&base, template, ids.clone(), [9; 32]);
        let catalog = Arc::new(FakeCatalogAccess {
            load_views: Mutex::new(vec![base].into()),
            publish_views: Mutex::new(vec![target].into()),
            events: Arc::clone(&events),
        });
        let storage = FakeCatalogStorage::new(
            100,
            vec![
                WriteBehavior::Retryable,
                WriteBehavior::Success,
                WriteBehavior::Retryable,
                WriteBehavior::Success,
            ],
            Arc::clone(&events),
        );
        let executor = executor(
            Arc::clone(&membership),
            Arc::clone(&storage),
            catalog,
            [9; 32],
        );

        assert!(
            executor
                .execute(ValidatedDdl::Table(template))
                .await
                .is_ok()
        );
        let proposed = membership.proposed.lock().unwrap().clone().unwrap();
        assert_eq!(proposed.version(), 3);
        assert_eq!(proposed.members().len(), 2);
        let member = proposed
            .members()
            .iter()
            .find(|member| member.table_id() == ids.table_id)
            .unwrap();
        assert_eq!(member.secondary_index_ids(), ids.secondary_index_ids);

        let writes = storage.writes.lock().unwrap();
        assert_eq!(writes.len(), 2);
        let CatalogWriteMode::Transition(request) = &writes[0].mode else {
            panic!("first durable write must be STAGED transition")
        };
        assert_eq!(request.base_metadata_version(), 3);
        assert_eq!(request.target_metadata_version(), 4);
        assert_eq!(request.active_membership_version(), 2);
        assert_eq!(request.target_membership_version(), 3);
        assert_eq!(writes[0].mutations.len(), 3);
        assert!(matches!(
            &writes[0].mutations[0],
            CatalogMutation::Delete(_)
        ));
        assert!(matches!(writes[1].mode, CatalogWriteMode::Ordinary));
        assert_eq!(writes[1].mutations.len(), 3);
        assert!(
            writes[1]
                .mutations
                .iter()
                .all(|mutation| matches!(mutation, CatalogMutation::Put(_, _)))
        );

        let events = events.lock().unwrap();
        let prepare = events
            .iter()
            .position(|event| *event == "membership.prepare")
            .unwrap();
        let stage = events
            .iter()
            .position(|event| *event == "storage.write")
            .unwrap();
        let commit = events
            .iter()
            .position(|event| *event == "membership.commit")
            .unwrap();
        let publish_write = events
            .iter()
            .rposition(|event| *event == "storage.write")
            .unwrap();
        let publish = events
            .iter()
            .position(|event| *event == "catalog.publish")
            .unwrap();
        assert!(
            prepare < stage && stage < commit && commit < publish_write && publish_write < publish
        );
    }

    #[tokio::test]
    async fn undetermined_stage_forbids_commit_publication_and_later_ddl() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let membership = FakeMembershipApi::new(
            membership_snapshot(
                1,
                1,
                MembershipState::Active,
                empty_membership(1),
                None,
                None,
            ),
            Arc::clone(&events),
        );
        let base = base_database_view(1);
        let catalog = Arc::new(FakeCatalogAccess {
            load_views: Mutex::new(vec![base].into()),
            publish_views: Mutex::new(VecDeque::new()),
            events: Arc::clone(&events),
        });
        let storage =
            FakeCatalogStorage::new(100, vec![WriteBehavior::Undetermined], Arc::clone(&events));
        let executor = executor(Arc::clone(&membership), storage, catalog, [11; 32]);
        let runtime = runtime_with_executor(executor, 16);
        let template = table_schema("history").unwrap();

        let error = runtime
            .submit(ValidatedDdl::Table(template))
            .await
            .unwrap_err();
        assert_eq!(error.class(), ErrorClass::Undetermined);
        assert_eq!(
            runtime.evidence().catalog_state,
            CatalogLifecycleState::NeedsRestartRecovery
        );
        runtime.snapshot().unwrap_err();
        let later = runtime
            .submit(ValidatedDdl::Database(TPCC_DATABASE_NAME))
            .await
            .unwrap_err();
        assert!(matches!(
            later,
            Error::Ddl {
                kind: DdlErrorKind::Undetermined
            }
        ));
        assert_eq!(membership.call_counts().prepare, 1);
        assert_eq!(membership.call_counts().commit, 0);
        assert!(!events.lock().unwrap().contains(&"catalog.publish"));
        runtime.shutdown().await.unwrap();
    }
}
