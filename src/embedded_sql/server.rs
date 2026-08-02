// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    convert::TryFrom,
    net::SocketAddr,
    num::NonZeroU32,
    panic::AssertUnwindSafe,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use futures::FutureExt;
use tokio::{
    net::{TcpListener, TcpStream},
    runtime::{Builder, Runtime},
    sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError, oneshot, watch},
    task::{JoinHandle, JoinSet},
    time::timeout,
};

use super::{
    auth::{CredentialVerifier, random_salt},
    bootstrap::CatalogBootstrapReaderHandle,
    catalog::{CatalogExecutionHandle, CatalogRuntime},
    config::Config,
    error::{Error, Result},
    executor::Executor,
    membership::{MembershipApiHandle, MembershipIdentity},
    metrics::{EMBEDDED_SQL_DURATION_SECONDS, EMBEDDED_SQL_OPERATION_TOTAL, EvidenceRecorder},
    protocol::ProtocolBackend,
    types::{CatalogErrorKind, EvidenceSnapshot, ShutdownReport, TpccEvidenceSnapshot},
};
use crate::storage::local_txn::LocalTransactionHandle;

const CONNECTION_REPLACEMENT_WAIT: Duration = Duration::from_secs(1);

struct RuntimeEvidence {
    recorder: Arc<EvidenceRecorder>,
    #[cfg(test)]
    panic_next_connection: AtomicBool,
    #[cfg(test)]
    stall_next_connection: AtomicBool,
}

struct AcceptLoopContext {
    config: Config,
    verifier: CredentialVerifier,
    executor: Arc<Executor>,
    admission: Arc<Semaphore>,
    connection_ids: Arc<ConnectionIdAllocator>,
    evidence: Arc<RuntimeEvidence>,
    readiness: Arc<AtomicBool>,
    shutdown_sender: watch::Sender<bool>,
}

impl RuntimeEvidence {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            recorder: EvidenceRecorder::new(),
            #[cfg(test)]
            panic_next_connection: AtomicBool::new(false),
            #[cfg(test)]
            stall_next_connection: AtomicBool::new(false),
        })
    }

    fn accepted(&self) {
        self.recorder.connection_accepted();
        EMBEDDED_SQL_OPERATION_TOTAL.connection.success.inc();
    }

    fn rejected(&self) {
        self.recorder.connection_rejected();
        EMBEDDED_SQL_OPERATION_TOTAL.connection.rejected.inc();
    }

    fn snapshot(&self) -> EvidenceSnapshot {
        self.recorder.snapshot()
    }

    fn recorder(&self) -> Arc<EvidenceRecorder> {
        Arc::clone(&self.recorder)
    }

    #[cfg(test)]
    fn should_panic_connection(&self) -> bool {
        self.panic_next_connection.swap(false, Ordering::Relaxed)
    }

    #[cfg(test)]
    fn should_stall_connection(&self) -> bool {
        self.stall_next_connection.swap(false, Ordering::Relaxed)
    }

    #[cfg(not(test))]
    fn should_panic_connection(&self) -> bool {
        false
    }

    #[cfg(not(test))]
    fn should_stall_connection(&self) -> bool {
        false
    }
}

struct ActiveConnection {
    evidence: Arc<RuntimeEvidence>,
}

impl Drop for ActiveConnection {
    fn drop(&mut self) {
        self.evidence.recorder.connection_completed();
    }
}

struct ConnectionIdAllocator {
    next: AtomicU64,
}

impl ConnectionIdAllocator {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            next: AtomicU64::new(1),
        })
    }

    fn allocate(&self) -> Result<NonZeroU32> {
        let value = self
            .next
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
                (value <= u64::from(u32::MAX)).then_some(value + 1)
            })
            .map_err(|_| resource_limit())?;
        u32::try_from(value)
            .ok()
            .and_then(NonZeroU32::new)
            .ok_or_else(resource_limit)
    }

    #[cfg(test)]
    fn starting_at(value: u64) -> Self {
        Self {
            next: AtomicU64::new(value),
        }
    }
}

enum ConnectionOutcome {
    Completed,
    Failed(super::types::ErrorClass),
}

enum ConnectionAdmission {
    Admitted(OwnedSemaphorePermit),
    Rejected,
    Shutdown,
}

/// Owns the bounded private MySQL runtime for one `tikv-server` process.
pub struct EmbeddedSqlServer {
    runtime: Option<Runtime>,
    accept_task: Option<JoinHandle<()>>,
    shutdown: watch::Sender<bool>,
    ready: Arc<AtomicBool>,
    evidence: Arc<RuntimeEvidence>,
    catalog: Option<Arc<CatalogRuntime>>,
    bound_address: SocketAddr,
    advertised_address: SocketAddr,
    shutdown_timeout: Duration,
    shutdown_report: Option<ShutdownReport>,
}

impl EmbeddedSqlServer {
    /// Prefetches U4 leases, binds the configured private listener, and waits
    /// until its bounded accept loop is ready.
    pub fn start(handle: LocalTransactionHandle, config: &Config) -> Result<Self> {
        Self::start_with_membership(handle, None, config)
    }

    /// Starts with the sole protocol-neutral membership capability required
    /// by the optional TPCC catalog runtime.
    pub fn start_with_membership(
        handle: LocalTransactionHandle,
        membership: Option<MembershipApiHandle>,
        config: &Config,
    ) -> Result<Self> {
        Self::start_with_catalog_bootstrap(handle, membership, None, config)
    }

    /// Starts with membership and a startup-only fragment-zero catalog reader.
    pub fn start_with_catalog_bootstrap(
        handle: LocalTransactionHandle,
        membership: Option<MembershipApiHandle>,
        bootstrap_reader: Option<CatalogBootstrapReaderHandle>,
        config: &Config,
    ) -> Result<Self> {
        let result = Self::start_inner(handle, membership, bootstrap_reader, config);
        match &result {
            Ok(_) => EMBEDDED_SQL_OPERATION_TOTAL.listener.success.inc(),
            Err(error) => record_listener_start_failure(error.class()),
        }
        result
    }

    fn start_inner(
        handle: LocalTransactionHandle,
        membership: Option<MembershipApiHandle>,
        bootstrap_reader: Option<CatalogBootstrapReaderHandle>,
        config: &Config,
    ) -> Result<Self> {
        config.validate()?;
        if config.catalog_enabled() && membership.is_none() {
            return Err(Error::Catalog {
                kind: CatalogErrorKind::NotReady,
            });
        }
        let verifier = CredentialVerifier::from_config(config)?;
        let runtime = Builder::new_multi_thread()
            .worker_threads(config.runtime_worker_threads)
            .thread_name("embedded-sql")
            .enable_all()
            .build()
            .map_err(Error::from)?;
        runtime.block_on(handle.prefetch_leases())?;

        let listen_address = config
            .listen_address
            .parse::<SocketAddr>()
            .map_err(|_| Error::RuntimeInvariant)?;
        let listener = runtime
            .block_on(TcpListener::bind(listen_address))
            .map_err(Error::from)?;
        let bound_address = listener.local_addr().map_err(Error::from)?;
        let advertised_address = config.advertised_address(bound_address)?;
        let catalog = if config.catalog_enabled() {
            let membership = membership.ok_or(Error::Catalog {
                kind: CatalogErrorKind::NotReady,
            })?;
            let local_identity = handle.table_group_identity(config.region_id)?;
            if local_identity.region_id() != config.region_id {
                return Err(Error::RuntimeInvariant);
            }
            let identity = MembershipIdentity::new(
                local_identity.keyspace_id(),
                local_identity.table_group_id(),
            )
            .map_err(|_| Error::RuntimeInvariant)?;
            let catalog = runtime.block_on(tikv_util::init_task_local(
                CatalogRuntime::recover_and_start(
                    identity,
                    local_identity,
                    membership,
                    Arc::clone(&handle),
                    bootstrap_reader,
                    config
                        .catalog_runtime_limits()
                        .ok_or(Error::RuntimeInvariant)?,
                ),
            ))?;
            Some(Arc::new(catalog))
        } else {
            None
        };
        let catalog_execution = catalog
            .as_ref()
            .map(|catalog| Arc::clone(catalog) as CatalogExecutionHandle);
        let executor = Arc::new(Executor::new(
            Arc::clone(&handle),
            catalog_execution,
            config,
        ));
        let admission = Arc::new(Semaphore::new(config.max_connections));
        let connection_ids = ConnectionIdAllocator::new();
        let evidence = RuntimeEvidence::new();
        let ready = Arc::new(AtomicBool::new(false));
        let (shutdown, shutdown_receiver) = watch::channel(false);
        let (accept_ready, ready_receiver) = oneshot::channel();
        let accept_context = AcceptLoopContext {
            config: config.clone(),
            verifier,
            executor,
            admission,
            connection_ids,
            evidence: Arc::clone(&evidence),
            readiness: Arc::clone(&ready),
            shutdown_sender: shutdown.clone(),
        };
        let accept_task = runtime.spawn(accept_loop(
            listener,
            accept_context,
            shutdown_receiver,
            accept_ready,
        ));
        runtime
            .block_on(ready_receiver)
            .map_err(|_| Error::RuntimeInvariant)?;
        Ok(Self {
            runtime: Some(runtime),
            accept_task: Some(accept_task),
            shutdown,
            ready,
            evidence,
            catalog,
            bound_address,
            advertised_address,
            shutdown_timeout: config.shutdown_timeout.0,
            shutdown_report: None,
        })
    }

    /// Returns the actual bind address owned by this server.
    pub fn bound_address(&self) -> SocketAddr {
        self.bound_address
    }

    /// Returns the private ready address advertised to TiProxy through PD.
    pub fn advertised_address(&self) -> SocketAddr {
        self.advertised_address
    }

    /// Returns whether the accept loop can admit new connections.
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    /// Returns bounded connection evidence without client identities.
    pub fn evidence(&self) -> EvidenceSnapshot {
        self.evidence.snapshot()
    }

    /// Returns bounded TPCC catalog and DDL evidence when enabled.
    pub fn tpcc_evidence(&self) -> Option<TpccEvidenceSnapshot> {
        self.catalog.as_ref().map(|catalog| catalog.evidence())
    }

    /// Stops admission, drains sessions to the configured deadline, and then
    /// terminates the dedicated runtime.
    pub fn shutdown(mut self) -> Result<ShutdownReport> {
        self.shutdown_inner()
    }

    fn shutdown_inner(&mut self) -> Result<ShutdownReport> {
        if let Some(report) = self.shutdown_report {
            return Ok(report);
        }
        let started = Instant::now();
        let result = self.shutdown_uncached();
        EMBEDDED_SQL_DURATION_SECONDS
            .shutdown
            .observe(started.elapsed().as_secs_f64());
        match &result {
            Ok(report) => {
                EMBEDDED_SQL_OPERATION_TOTAL.listener.shutdown.inc();
                EMBEDDED_SQL_OPERATION_TOTAL.shutdown.success.inc();
                EMBEDDED_SQL_OPERATION_TOTAL
                    .shutdown
                    .drained
                    .inc_by(report.drained_connections as u64);
                EMBEDDED_SQL_OPERATION_TOTAL
                    .shutdown
                    .cancelled
                    .inc_by(report.cancelled_connections as u64);
            }
            Err(_) => EMBEDDED_SQL_OPERATION_TOTAL.shutdown.shutdown.inc(),
        }
        result
    }

    fn shutdown_uncached(&mut self) -> Result<ShutdownReport> {
        let completed_before_shutdown = self.evidence.snapshot().completed_connections;
        self.ready.store(false, Ordering::Release);
        let _ = self.shutdown.send(true);
        let Some(runtime) = self.runtime.take() else {
            return Err(Error::RuntimeInvariant);
        };
        let Some(mut accept_task) = self.accept_task.take() else {
            runtime.shutdown_timeout(self.shutdown_timeout);
            return Err(Error::RuntimeInvariant);
        };
        if let Some(catalog) = self.catalog.as_ref() {
            if let Err(error) = runtime.block_on(catalog.shutdown()) {
                accept_task.abort();
                let _ = runtime.block_on(accept_task);
                runtime.shutdown_timeout(self.shutdown_timeout);
                return Err(error);
            }
        }
        self.catalog.take();

        let report = match runtime
            .block_on(async { timeout(self.shutdown_timeout, &mut accept_task).await })
        {
            Ok(Ok(())) => ShutdownReport {
                drained_connections: u64_to_usize(
                    self.evidence
                        .snapshot()
                        .completed_connections
                        .saturating_sub(completed_before_shutdown),
                ),
                cancelled_connections: 0,
                active_connections: self.evidence.snapshot().active_connections,
            },
            Ok(Err(_)) => {
                runtime.shutdown_timeout(self.shutdown_timeout);
                return Err(Error::RuntimeInvariant);
            }
            Err(_) => {
                let evidence = self.evidence.snapshot();
                let cancelled_connections = evidence.active_connections;
                let drained_connections = u64_to_usize(
                    evidence
                        .completed_connections
                        .saturating_sub(completed_before_shutdown),
                );
                accept_task.abort();
                let _ = runtime.block_on(accept_task);
                runtime.shutdown_timeout(self.shutdown_timeout);
                let report = ShutdownReport {
                    drained_connections,
                    cancelled_connections,
                    active_connections: self.evidence.snapshot().active_connections,
                };
                self.shutdown_report = Some(report);
                return Ok(report);
            }
        };
        runtime.shutdown_timeout(self.shutdown_timeout);
        self.shutdown_report = Some(report);
        Ok(report)
    }

    #[cfg(test)]
    fn panic_next_connection(&self) {
        self.evidence
            .panic_next_connection
            .store(true, Ordering::Relaxed);
    }

    #[cfg(test)]
    fn stall_next_connection(&self) {
        self.evidence
            .stall_next_connection
            .store(true, Ordering::Relaxed);
    }
}

impl Drop for EmbeddedSqlServer {
    fn drop(&mut self) {
        let _ = self.shutdown_inner();
    }
}

async fn accept_loop(
    listener: TcpListener,
    context: AcceptLoopContext,
    mut shutdown: watch::Receiver<bool>,
    ready: oneshot::Sender<()>,
) {
    let AcceptLoopContext {
        config,
        verifier,
        executor,
        admission,
        connection_ids,
        evidence,
        readiness,
        shutdown_sender,
    } = context;
    readiness.store(true, Ordering::Release);
    let _ = ready.send(());
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            _ = shutdown.changed() => break,
            result = listener.accept() => {
                let Ok((stream, _)) = result else {
                    EMBEDDED_SQL_OPERATION_TOTAL.listener.transport.inc();
                    let _ = shutdown_sender.send(true);
                    break;
                };
                if stream.set_nodelay(true).is_err() {
                    evidence.rejected();
                    EMBEDDED_SQL_OPERATION_TOTAL.error.transport.inc();
                    drop(stream);
                    continue;
                }
                let permit = match acquire_connection_permit(
                    Arc::clone(&admission),
                    &mut shutdown,
                )
                .await
                {
                    ConnectionAdmission::Admitted(permit) => permit,
                    ConnectionAdmission::Rejected => {
                        evidence.rejected();
                        drop(stream);
                        continue;
                    }
                    ConnectionAdmission::Shutdown => break,
                };
                let connection_id = match connection_ids.allocate() {
                    Ok(connection_id) => connection_id,
                    Err(_) => {
                        evidence.rejected();
                        drop(permit);
                        drop(stream);
                        continue;
                    }
                };
                evidence.accepted();
                let active = ActiveConnection {
                    evidence: Arc::clone(&evidence),
                };
                let backend = ProtocolBackend::new(
                    Arc::clone(&executor),
                    config.clone(),
                    verifier.clone(),
                    random_salt(),
                    connection_id,
                    evidence.recorder(),
                );
                let connection_shutdown = shutdown.clone();
                let connection_evidence = Arc::clone(&evidence);
                connections.spawn(tikv_util::init_task_local(async move {
                    let _permit = permit;
                    let _active = active;
                    let session = backend.session_handle();
                    let panic_evidence = connection_evidence.recorder();
                    let connection = async move {
                        if connection_evidence.should_panic_connection() {
                            panic!("injected embedded SQL connection panic");
                        }
                        if connection_evidence.should_stall_connection() {
                            futures::future::pending::<()>().await;
                        }
                        run_connection(
                            stream,
                            backend,
                            connection_shutdown,
                            connection_evidence.recorder(),
                        )
                        .await
                    };
                    match AssertUnwindSafe(connection).catch_unwind().await {
                        Ok(outcome) => outcome,
                        Err(_) => {
                            panic_evidence.error(super::types::ErrorClass::Transport);
                            let _ = session.close().await;
                            ConnectionOutcome::Failed(super::types::ErrorClass::Transport)
                        }
                    }
                }));
            },
            result = connections.join_next(), if !connections.is_empty() => {
                observe_connection(result, &evidence);
            },
        }
    }
    readiness.store(false, Ordering::Release);
    drop(listener);
    while let Some(result) = connections.join_next().await {
        observe_connection(Some(result), &evidence);
    }
}

async fn acquire_connection_permit(
    admission: Arc<Semaphore>,
    shutdown: &mut watch::Receiver<bool>,
) -> ConnectionAdmission {
    match Arc::clone(&admission).try_acquire_owned() {
        Ok(permit) => ConnectionAdmission::Admitted(permit),
        Err(TryAcquireError::Closed) => ConnectionAdmission::Shutdown,
        Err(TryAcquireError::NoPermits) => {
            tokio::select! {
                biased;
                _ = shutdown.changed() => ConnectionAdmission::Shutdown,
                result = timeout(CONNECTION_REPLACEMENT_WAIT, admission.acquire_owned()) => {
                    match result {
                        Ok(Ok(permit)) => ConnectionAdmission::Admitted(permit),
                        Ok(Err(_)) => ConnectionAdmission::Shutdown,
                        Err(_) => ConnectionAdmission::Rejected,
                    }
                },
            }
        }
    }
}

async fn run_connection(
    stream: TcpStream,
    backend: ProtocolBackend,
    mut shutdown: watch::Receiver<bool>,
    evidence: Arc<EvidenceRecorder>,
) -> ConnectionOutcome {
    let session = backend.session_handle();
    tokio::select! {
        result = backend.run(stream) => match result {
            Ok(()) => ConnectionOutcome::Completed,
            Err(error) => {
                let class = error.class();
                if matches!(
                    class,
                    super::types::ErrorClass::MalformedProtocol
                        | super::types::ErrorClass::ResourceLimit
                        | super::types::ErrorClass::Transport
                ) {
                    evidence.error(class);
                }
                ConnectionOutcome::Failed(class)
            },
        },
        _ = shutdown.changed() => match session.close().await {
            Ok(()) => ConnectionOutcome::Completed,
            Err(error) => ConnectionOutcome::Failed(error.class()),
        },
    }
}

fn observe_connection(
    result: Option<std::result::Result<ConnectionOutcome, tokio::task::JoinError>>,
    evidence: &RuntimeEvidence,
) {
    match result {
        Some(Ok(ConnectionOutcome::Completed)) => {}
        Some(Ok(ConnectionOutcome::Failed(class))) => {
            record_connection_failure(class);
        }
        Some(Err(_)) => {
            evidence.recorder.error(super::types::ErrorClass::Transport);
            record_connection_failure(super::types::ErrorClass::Transport);
        }
        None => {}
    }
}

macro_rules! record_phase_failure {
    ($phase:ident, $class:expr) => {
        match $class {
            super::types::ErrorClass::Configuration => {
                EMBEDDED_SQL_OPERATION_TOTAL.$phase.configuration.inc()
            }
            super::types::ErrorClass::Authentication => {
                EMBEDDED_SQL_OPERATION_TOTAL.$phase.authentication.inc()
            }
            super::types::ErrorClass::MalformedProtocol => {
                EMBEDDED_SQL_OPERATION_TOTAL.$phase.malformed_protocol.inc()
            }
            super::types::ErrorClass::Parse => EMBEDDED_SQL_OPERATION_TOTAL.$phase.parse.inc(),
            super::types::ErrorClass::UnsupportedStatement => {
                EMBEDDED_SQL_OPERATION_TOTAL.$phase.unsupported.inc()
            }
            super::types::ErrorClass::InvalidParameter => {
                EMBEDDED_SQL_OPERATION_TOTAL.$phase.invalid_parameter.inc()
            }
            super::types::ErrorClass::InvalidSessionState => EMBEDDED_SQL_OPERATION_TOTAL
                .$phase
                .invalid_session_state
                .inc(),
            super::types::ErrorClass::ResourceLimit => {
                EMBEDDED_SQL_OPERATION_TOTAL.$phase.resource_limit.inc()
            }
            super::types::ErrorClass::LocalTransaction => {
                EMBEDDED_SQL_OPERATION_TOTAL.$phase.local_transaction.inc()
            }
            super::types::ErrorClass::Undetermined => {
                EMBEDDED_SQL_OPERATION_TOTAL.$phase.undetermined.inc()
            }
            super::types::ErrorClass::Transport => {
                EMBEDDED_SQL_OPERATION_TOTAL.$phase.transport.inc()
            }
            super::types::ErrorClass::Shutdown => {
                EMBEDDED_SQL_OPERATION_TOTAL.$phase.shutdown.inc()
            }
        }
    };
}

fn record_listener_start_failure(class: super::types::ErrorClass) {
    record_phase_failure!(listener, class);
}

fn record_connection_failure(class: super::types::ErrorClass) {
    record_phase_failure!(connection, class);
}

fn u64_to_usize(value: u64) -> usize {
    usize::try_from(value).unwrap_or(usize::MAX)
}

fn resource_limit() -> Error {
    Error::InvalidInput {
        class: super::types::ErrorClass::ResourceLimit,
    }
}

#[cfg(test)]
mod tests {
    use std::{
        io::Read,
        net::{TcpListener as StdTcpListener, TcpStream as StdTcpStream},
        sync::atomic::AtomicU64,
        thread,
        time::Instant,
    };

    use futures::future::BoxFuture;
    use txn_types::{Key, KvPair, TimeStamp, Value};

    use super::*;
    use crate::{
        embedded_sql::{
            CatalogBootstrapError, CatalogBootstrapReader, CatalogBootstrapRequest,
            CatalogBootstrapRow,
            membership::{
                AbortMembershipRequest, AbortMembershipResponse, CommitMembershipRequest,
                CommitMembershipResponse, GetMembershipRequest, GetMembershipResponse, Membership,
                MembershipApi, MembershipCallCounts, MembershipCapacity, MembershipCapacityAction,
                MembershipCapacityState, MembershipError, MembershipErrorKind,
                MembershipFragmentBinding, MembershipPartitioning, MembershipPlacement,
                MembershipPolicy, MembershipRegionBinding, MembershipResult, MembershipSnapshot,
                MembershipState, PrepareMembershipRequest, PrepareMembershipResponse,
            },
            types::CatalogLifecycleState,
        },
        storage::local_txn::{
            CapacityEvidence, CommitResult, EvidenceSnapshot as LocalEvidence, LeaseBudget,
            LocalTableGroupIdentity, LocalTransaction, LocalTransactionApi, MeasurementEpoch,
            PinnedTableGroup, Result as LocalResult, Savepoint,
            ShutdownReport as LocalShutdownReport, TransactionState,
        },
    };

    struct FakeLocalTransactionApi {
        prefetches: AtomicU64,
        fail_prefetch: bool,
        catalog_enabled: bool,
        fragment_id: u32,
    }

    struct FakeCatalogTransaction {
        group: PinnedTableGroup,
    }

    impl LocalTransaction for FakeCatalogTransaction {
        fn start_ts(&self) -> TimeStamp {
            TimeStamp::new(1)
        }

        fn state(&self) -> TransactionState {
            TransactionState::Active
        }

        fn group(&self) -> &PinnedTableGroup {
            &self.group
        }

        fn validate_locality(&self) -> LocalResult<()> {
            Ok(())
        }

        fn get(&mut self, _key: Key) -> BoxFuture<'_, LocalResult<Option<Value>>> {
            Box::pin(futures::future::ready(Ok(None)))
        }

        fn scan(
            &mut self,
            _request: crate::storage::local_txn::ScanRequest,
        ) -> BoxFuture<'_, LocalResult<Vec<KvPair>>> {
            Box::pin(futures::future::ready(Ok(Vec::new())))
        }

        fn acquire_pessimistic_locks(
            &mut self,
            _request: crate::storage::local_txn::PessimisticLockRequest,
        ) -> BoxFuture<'_, LocalResult<crate::storage::local_txn::PessimisticLockBatchResult>>
        {
            Box::pin(futures::future::ready(Err(
                crate::storage::local_txn::Error::Disabled,
            )))
        }

        fn put(&mut self, _key: Key, _value: Value) -> LocalResult<()> {
            Err(crate::storage::local_txn::Error::Disabled)
        }

        fn insert(&mut self, _key: Key, _value: Value) -> LocalResult<()> {
            Err(crate::storage::local_txn::Error::Disabled)
        }

        fn delete(&mut self, _key: Key) -> LocalResult<()> {
            Err(crate::storage::local_txn::Error::Disabled)
        }

        fn lock_key(&mut self, _key: Key) -> LocalResult<()> {
            Err(crate::storage::local_txn::Error::Disabled)
        }

        fn savepoint(&mut self) -> LocalResult<Savepoint> {
            Err(crate::storage::local_txn::Error::Disabled)
        }

        fn rollback_to_savepoint(&mut self, _savepoint: Savepoint) -> LocalResult<()> {
            Err(crate::storage::local_txn::Error::Disabled)
        }

        fn commit(self: Box<Self>) -> BoxFuture<'static, LocalResult<CommitResult>> {
            Box::pin(futures::future::ready(Ok(
                CommitResult::read_only_for_test(),
            )))
        }

        fn rollback(self: Box<Self>) -> BoxFuture<'static, LocalResult<()>> {
            Box::pin(futures::future::ready(Ok(())))
        }
    }

    impl LocalTransactionApi for FakeLocalTransactionApi {
        fn prefetch_leases(&self) -> BoxFuture<'_, LocalResult<LeaseBudget>> {
            self.prefetches.fetch_add(1, Ordering::Relaxed);
            Box::pin(futures::future::ready(if self.fail_prefetch {
                Err(crate::storage::local_txn::Error::Disabled)
            } else {
                Ok(LeaseBudget {
                    timestamp_values: 64,
                    object_ids: 64,
                })
            }))
        }

        fn start_measurement(&self) -> LocalResult<MeasurementEpoch> {
            Err(crate::storage::local_txn::Error::Disabled)
        }

        fn stop_measurement(&self, _epoch: MeasurementEpoch) -> LocalResult<LocalEvidence> {
            Err(crate::storage::local_txn::Error::Disabled)
        }

        fn allocate_object_id(&self) -> LocalResult<u64> {
            Err(crate::storage::local_txn::Error::Disabled)
        }

        fn table_group_identity(&self, region_id: u64) -> LocalResult<LocalTableGroupIdentity> {
            if !self.catalog_enabled {
                return Err(crate::storage::local_txn::Error::Disabled);
            }
            LocalTableGroupIdentity::new(7, 9, self.fragment_id, region_id)
                .ok_or(crate::storage::local_txn::Error::RegionUnavailable)
        }

        fn begin(
            &self,
            request: crate::storage::local_txn::BeginRequest,
        ) -> BoxFuture<'_, LocalResult<Box<dyn LocalTransaction>>> {
            if !self.catalog_enabled {
                return Box::pin(futures::future::ready(Err(
                    crate::storage::local_txn::Error::Disabled,
                )));
            }
            let group = PinnedTableGroup::for_test(7, 9, 1, request.region_id());
            Box::pin(futures::future::ready(Ok(
                Box::new(FakeCatalogTransaction { group }) as Box<dyn LocalTransaction>,
            )))
        }

        fn begin_catalog_transition(
            &self,
            _request: crate::storage::local_txn::CatalogTransitionRequest,
        ) -> BoxFuture<'_, LocalResult<Box<dyn LocalTransaction>>> {
            Box::pin(futures::future::ready(Err(
                crate::storage::local_txn::Error::Disabled,
            )))
        }

        fn evidence(&self) -> LocalEvidence {
            LocalEvidence::default()
        }

        fn capacity_evidence(&self, _region_id: u64) -> LocalResult<CapacityEvidence> {
            Err(crate::storage::local_txn::Error::Disabled)
        }

        fn shutdown(&self) -> BoxFuture<'_, LocalResult<LocalShutdownReport>> {
            Box::pin(futures::future::ready(Ok(LocalShutdownReport::default())))
        }
    }

    fn fake_handle(fail_prefetch: bool) -> (LocalTransactionHandle, Arc<FakeLocalTransactionApi>) {
        let api = Arc::new(FakeLocalTransactionApi {
            prefetches: AtomicU64::new(0),
            fail_prefetch,
            catalog_enabled: false,
            fragment_id: 0,
        });
        (Arc::clone(&api) as LocalTransactionHandle, api)
    }

    fn fake_catalog_handle() -> (LocalTransactionHandle, Arc<FakeLocalTransactionApi>) {
        let api = Arc::new(FakeLocalTransactionApi {
            prefetches: AtomicU64::new(0),
            fail_prefetch: false,
            catalog_enabled: true,
            fragment_id: 0,
        });
        (Arc::clone(&api) as LocalTransactionHandle, api)
    }

    fn fake_partitioned_catalog_handle() -> (LocalTransactionHandle, Arc<FakeLocalTransactionApi>) {
        let api = Arc::new(FakeLocalTransactionApi {
            prefetches: AtomicU64::new(0),
            fail_prefetch: false,
            catalog_enabled: true,
            fragment_id: 1,
        });
        (Arc::clone(&api) as LocalTransactionHandle, api)
    }

    struct FakeMembershipApi {
        gets: AtomicU64,
        prepares: AtomicU64,
        commits: AtomicU64,
        aborts: AtomicU64,
        snapshot: MembershipSnapshot,
    }

    impl MembershipApi for FakeMembershipApi {
        fn get(
            &self,
            request: GetMembershipRequest,
        ) -> BoxFuture<'_, MembershipResult<GetMembershipResponse>> {
            self.gets.fetch_add(1, Ordering::Relaxed);
            let response = GetMembershipResponse::validate(&request, Some(self.snapshot.clone()))
                .expect("test membership must be valid");
            Box::pin(futures::future::ready(Ok(response)))
        }

        fn prepare(
            &self,
            _request: PrepareMembershipRequest,
        ) -> BoxFuture<'_, MembershipResult<PrepareMembershipResponse>> {
            self.prepares.fetch_add(1, Ordering::Relaxed);
            Box::pin(futures::future::ready(Err(MembershipError::new(
                MembershipErrorKind::InvalidRequest,
            ))))
        }

        fn commit(
            &self,
            _request: CommitMembershipRequest,
        ) -> BoxFuture<'_, MembershipResult<CommitMembershipResponse>> {
            self.commits.fetch_add(1, Ordering::Relaxed);
            Box::pin(futures::future::ready(Err(MembershipError::new(
                MembershipErrorKind::InvalidRequest,
            ))))
        }

        fn abort(
            &self,
            _request: AbortMembershipRequest,
        ) -> BoxFuture<'_, MembershipResult<AbortMembershipResponse>> {
            self.aborts.fetch_add(1, Ordering::Relaxed);
            Box::pin(futures::future::ready(Err(MembershipError::new(
                MembershipErrorKind::InvalidRequest,
            ))))
        }

        fn call_counts(&self) -> MembershipCallCounts {
            MembershipCallCounts {
                get: self.gets.load(Ordering::Relaxed),
                prepare: self.prepares.load(Ordering::Relaxed),
                commit: self.commits.load(Ordering::Relaxed),
                abort: self.aborts.load(Ordering::Relaxed),
                ..MembershipCallCounts::default()
            }
        }
    }

    fn empty_membership() -> MembershipSnapshot {
        let identity = MembershipIdentity::new(7, 9).unwrap();
        let active = Membership::new(1, Vec::new()).unwrap();
        let capacity = MembershipCapacity::new(
            [u64::MAX; 6],
            MembershipCapacityAction::Reject,
            MembershipCapacityState::Healthy,
            [0; 6],
            Vec::new(),
            1,
        )
        .unwrap();
        let placement = MembershipPlacement::new(1, Vec::new(), Vec::new(), Vec::new()).unwrap();
        let policy = MembershipPolicy::new(true, capacity, placement).unwrap();
        MembershipSnapshot::new(
            identity,
            1,
            1,
            MembershipState::Active,
            active,
            None,
            None,
            MembershipRegionBinding::new(7, 1, 1, 7, 1).unwrap(),
            policy,
        )
        .unwrap()
    }

    fn fake_membership_handle() -> (MembershipApiHandle, Arc<FakeMembershipApi>) {
        fake_membership_handle_with_snapshot(empty_membership())
    }

    fn fake_membership_handle_with_snapshot(
        snapshot: MembershipSnapshot,
    ) -> (MembershipApiHandle, Arc<FakeMembershipApi>) {
        let api = Arc::new(FakeMembershipApi {
            gets: AtomicU64::new(0),
            prepares: AtomicU64::new(0),
            commits: AtomicU64::new(0),
            aborts: AtomicU64::new(0),
            snapshot,
        });
        (Arc::clone(&api) as MembershipApiHandle, api)
    }

    fn partitioned_empty_membership() -> MembershipSnapshot {
        let identity = MembershipIdentity::new(7, 9).unwrap();
        let active = Membership::new(1, Vec::new()).unwrap();
        let capacity = MembershipCapacity::new(
            [u64::MAX; 6],
            MembershipCapacityAction::Reject,
            MembershipCapacityState::Healthy,
            [0; 6],
            Vec::new(),
            1,
        )
        .unwrap();
        let placement = MembershipPlacement::new(1, Vec::new(), Vec::new(), Vec::new()).unwrap();
        let policy = MembershipPolicy::new(true, capacity, placement).unwrap();
        MembershipSnapshot::new_partitioned(
            identity,
            1,
            1,
            MembershipState::Active,
            active,
            None,
            None,
            MembershipPartitioning::hash_modulo_u64_v1(2).unwrap(),
            vec![
                MembershipFragmentBinding::new(
                    0,
                    MembershipRegionBinding::new(7, 1, 1, 7, 1).unwrap(),
                ),
                MembershipFragmentBinding::new(
                    1,
                    MembershipRegionBinding::new(8, 1, 1, 8, 1).unwrap(),
                ),
            ],
            policy,
        )
        .unwrap()
    }

    struct FakeBootstrapReader {
        reads: Arc<AtomicU64>,
    }

    impl CatalogBootstrapReader for FakeBootstrapReader {
        fn read(
            &self,
            _request: CatalogBootstrapRequest,
        ) -> BoxFuture<'_, std::result::Result<Vec<CatalogBootstrapRow>, CatalogBootstrapError>>
        {
            self.reads.fetch_add(1, Ordering::Relaxed);
            Box::pin(futures::future::ready(Ok(Vec::new())))
        }
    }

    fn config() -> Config {
        Config {
            enabled: true,
            listen_address: "127.0.0.1:0".to_owned(),
            region_id: 7,
            allow_empty_password: true,
            shutdown_timeout: tikv_util::config::ReadableDuration::secs(2),
            ..Config::default()
        }
    }

    fn wait_for(server: &EmbeddedSqlServer, predicate: impl Fn(EvidenceSnapshot) -> bool) {
        let started = Instant::now();
        while started.elapsed() < Duration::from_secs(2) {
            if predicate(server.evidence()) {
                return;
            }
            thread::sleep(Duration::from_millis(10));
        }
        panic!("embedded SQL server evidence did not converge");
    }

    #[test]
    fn server_prefetches_binds_and_shuts_down_without_residue() {
        let (handle, api) = fake_handle(false);
        let server = EmbeddedSqlServer::start(handle, &config()).unwrap();
        assert!(server.is_ready());
        assert!(server.bound_address().ip().is_loopback());
        assert_eq!(server.advertised_address(), server.bound_address());
        assert_eq!(api.prefetches.load(Ordering::Relaxed), 1);

        let connection = StdTcpStream::connect(server.bound_address()).unwrap();
        wait_for(&server, |evidence| evidence.active_connections == 1);
        drop(connection);
        wait_for(&server, |evidence| evidence.completed_connections == 1);

        let active_connection = StdTcpStream::connect(server.bound_address()).unwrap();
        wait_for(&server, |evidence| evidence.active_connections == 1);

        let report = server.shutdown().unwrap();
        assert_eq!(report.drained_connections, 1);
        assert_eq!(report.cancelled_connections, 0);
        assert_eq!(report.active_connections, 0);
        drop(active_connection);
    }

    #[test]
    fn seventeenth_connection_is_rejected_before_spawn() {
        let (handle, _) = fake_handle(false);
        let server = EmbeddedSqlServer::start(handle, &config()).unwrap();
        let connections: Vec<_> = (0..17)
            .map(|_| StdTcpStream::connect(server.bound_address()).unwrap())
            .collect();
        wait_for(&server, |evidence| {
            evidence.active_connections == 16 && evidence.rejected_connections == 1
        });
        assert_eq!(server.evidence().accepted_connections, 16);
        drop(connections);
        let report = server.shutdown().unwrap();
        assert_eq!(report.active_connections, 0);
    }

    #[test]
    fn connection_replacement_waits_for_a_released_permit() {
        let (handle, _) = fake_handle(false);
        let server = EmbeddedSqlServer::start(handle, &config()).unwrap();
        let mut connections: Vec<_> = (0..16)
            .map(|_| StdTcpStream::connect(server.bound_address()).unwrap())
            .collect();
        wait_for(&server, |evidence| evidence.active_connections == 16);

        let mut replacement = StdTcpStream::connect(server.bound_address()).unwrap();
        replacement
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        thread::sleep(Duration::from_millis(50));
        assert_eq!(server.evidence().rejected_connections, 0);

        drop(connections.pop());
        let mut packet_header = [0; 4];
        replacement.read_exact(&mut packet_header).unwrap();
        assert_ne!(packet_header[..3], [0; 3]);
        wait_for(&server, |evidence| {
            evidence.accepted_connections == 17
                && evidence.active_connections == 16
                && evidence.rejected_connections == 0
        });

        drop(replacement);
        drop(connections);
        let report = server.shutdown().unwrap();
        assert_eq!(report.active_connections, 0);
    }

    #[test]
    fn shutdown_interrupts_connection_admission_wait() {
        let runtime = Builder::new_current_thread().enable_all().build().unwrap();
        runtime.block_on(async {
            let admission = Arc::new(Semaphore::new(1));
            let _active = Arc::clone(&admission).acquire_owned().await.unwrap();
            let (shutdown, mut shutdown_receiver) = watch::channel(false);
            let wait = tokio::spawn(async move {
                acquire_connection_permit(Arc::clone(&admission), &mut shutdown_receiver).await
            });
            tokio::task::yield_now().await;

            shutdown.send(true).unwrap();
            let result = timeout(Duration::from_millis(100), wait)
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(result, ConnectionAdmission::Shutdown));
        });
    }

    #[test]
    fn tpcc_thirty_fourth_connection_is_rejected_before_spawn() {
        let mut config = config();
        config.max_connections = super::super::config::TPCC_MAX_CONNECTIONS;
        config.max_prepared_statements = super::super::config::TPCC_MAX_PREPARED_STATEMENTS;
        config.max_sql_bytes = tikv_util::config::ReadableSize::mb(2);
        config.max_parameters = super::super::config::TPCC_MAX_PARAMETERS;
        config.max_parameter_bytes = tikv_util::config::ReadableSize::mb(1);
        config.tpcc.enabled = true;
        let (handle, _) = fake_catalog_handle();
        let (membership, _) = fake_membership_handle();
        let server =
            EmbeddedSqlServer::start_with_membership(handle, Some(membership), &config).unwrap();
        let connections: Vec<_> = (0..34)
            .map(|_| StdTcpStream::connect(server.bound_address()).unwrap())
            .collect();
        wait_for(&server, |evidence| {
            evidence.active_connections == 33 && evidence.rejected_connections == 1
        });
        assert_eq!(server.evidence().accepted_connections, 33);
        drop(connections);
        let report = server.shutdown().unwrap();
        assert_eq!(report.active_connections, 0);
    }

    #[test]
    fn malformed_and_panicking_connections_do_not_stop_listener() {
        let (handle, _) = fake_handle(false);
        let server = EmbeddedSqlServer::start(handle, &config()).unwrap();
        server.panic_next_connection();
        drop(StdTcpStream::connect(server.bound_address()).unwrap());
        wait_for(&server, |evidence| evidence.completed_connections == 1);

        let mut malformed = StdTcpStream::connect(server.bound_address()).unwrap();
        use std::io::Write;
        malformed.write_all(&[1, 0, 0, 1, 0xff]).unwrap();
        drop(malformed);
        wait_for(&server, |evidence| evidence.completed_connections == 2);
        assert_eq!(server.evidence().errors, 2);

        let final_connection = StdTcpStream::connect(server.bound_address()).unwrap();
        wait_for(&server, |evidence| evidence.accepted_connections == 3);
        drop(final_connection);
        let report = server.shutdown().unwrap();
        assert_eq!(report.active_connections, 0);
    }

    #[test]
    fn startup_fails_on_prefetch_or_bind_without_readiness() {
        let prefetch_failures = EMBEDDED_SQL_OPERATION_TOTAL
            .listener
            .local_transaction
            .get();
        let (handle, api) = fake_handle(true);
        assert!(EmbeddedSqlServer::start(handle, &config()).is_err());
        assert_eq!(api.prefetches.load(Ordering::Relaxed), 1);
        assert!(
            EMBEDDED_SQL_OPERATION_TOTAL
                .listener
                .local_transaction
                .get()
                > prefetch_failures
        );

        let occupied = StdTcpListener::bind("127.0.0.1:0").unwrap();
        let mut config = config();
        config.listen_address = occupied.local_addr().unwrap().to_string();
        let (handle, _) = fake_handle(false);
        let bind_failures = EMBEDDED_SQL_OPERATION_TOTAL.listener.transport.get();
        assert!(EmbeddedSqlServer::start(handle, &config).is_err());
        assert!(EMBEDDED_SQL_OPERATION_TOTAL.listener.transport.get() > bind_failures);
    }

    #[test]
    fn tpcc_listener_requires_membership_before_creating_runtime_resources() {
        let mut config = config();
        config.max_connections = super::super::config::TPCC_MAX_CONNECTIONS;
        config.max_prepared_statements = super::super::config::TPCC_MAX_PREPARED_STATEMENTS;
        config.max_sql_bytes = tikv_util::config::ReadableSize::mb(2);
        config.max_parameters = super::super::config::TPCC_MAX_PARAMETERS;
        config.max_parameter_bytes = tikv_util::config::ReadableSize::mb(1);
        config.tpcc.enabled = true;
        let (handle, api) = fake_handle(false);

        let error = match EmbeddedSqlServer::start(handle, &config) {
            Err(error) => error,
            Ok(server) => {
                drop(server);
                panic!("TPCC listener started without catalog recovery")
            }
        };

        assert_eq!(
            error.class(),
            super::super::types::ErrorClass::InvalidSessionState
        );
        assert_eq!(api.prefetches.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn tpcc_listener_recovers_catalog_before_publishing_readiness() {
        let mut config = config();
        config.max_connections = super::super::config::TPCC_MAX_CONNECTIONS;
        config.max_prepared_statements = super::super::config::TPCC_MAX_PREPARED_STATEMENTS;
        config.max_sql_bytes = tikv_util::config::ReadableSize::mb(2);
        config.max_parameters = super::super::config::TPCC_MAX_PARAMETERS;
        config.max_parameter_bytes = tikv_util::config::ReadableSize::mb(1);
        config.tpcc.enabled = true;
        let (handle, local_transactions) = fake_catalog_handle();
        let (membership, membership_api) = fake_membership_handle();

        let server =
            EmbeddedSqlServer::start_with_membership(handle, Some(membership), &config).unwrap();

        assert!(server.is_ready());
        assert_eq!(local_transactions.prefetches.load(Ordering::Relaxed), 1);
        assert!(membership_api.gets.load(Ordering::Relaxed) >= 1);
        let evidence = server.tpcc_evidence().unwrap();
        assert_eq!(evidence.catalog_state, CatalogLifecycleState::Ready);
        assert_eq!(evidence.catalog_recoveries, 1);
        assert_eq!(evidence.catalog_snapshot_swaps, 0);
        assert_eq!(evidence.ddl_active, 0);
        assert_eq!(evidence.ddl_waiting, 0);
        assert!(!evidence.invalid);

        let report = server.shutdown().unwrap();
        assert_eq!(report.active_connections, 0);
    }

    #[test]
    fn nonzero_fragment_drops_bootstrap_reader_before_readiness() {
        let mut config = config();
        config.region_id = 8;
        config.max_connections = super::super::config::TPCC_MAX_CONNECTIONS;
        config.max_prepared_statements = super::super::config::TPCC_MAX_PREPARED_STATEMENTS;
        config.max_sql_bytes = tikv_util::config::ReadableSize::mb(2);
        config.max_parameters = super::super::config::TPCC_MAX_PARAMETERS;
        config.max_parameter_bytes = tikv_util::config::ReadableSize::mb(1);
        config.tpcc.enabled = true;
        let (handle, _) = fake_partitioned_catalog_handle();
        let (membership, membership_api) =
            fake_membership_handle_with_snapshot(partitioned_empty_membership());
        let reads = Arc::new(AtomicU64::new(0));
        let reader: CatalogBootstrapReaderHandle = Arc::new(FakeBootstrapReader {
            reads: Arc::clone(&reads),
        });
        let weak_reader = Arc::downgrade(&reader);

        let server = EmbeddedSqlServer::start_with_catalog_bootstrap(
            handle,
            Some(membership),
            Some(reader),
            &config,
        )
        .unwrap();

        assert!(server.is_ready());
        assert_eq!(reads.load(Ordering::Relaxed), 1);
        assert!(membership_api.gets.load(Ordering::Relaxed) >= 2);
        assert!(weak_reader.upgrade().is_none());
        assert_eq!(server.shutdown().unwrap().active_connections, 0);
    }

    #[test]
    fn nonzero_fragment_rejects_ddl_without_membership_mutation() {
        let mut config = config();
        config.region_id = 8;
        config.max_connections = super::super::config::TPCC_MAX_CONNECTIONS;
        config.max_prepared_statements = super::super::config::TPCC_MAX_PREPARED_STATEMENTS;
        config.max_sql_bytes = tikv_util::config::ReadableSize::mb(2);
        config.max_parameters = super::super::config::TPCC_MAX_PARAMETERS;
        config.max_parameter_bytes = tikv_util::config::ReadableSize::mb(1);
        config.tpcc.enabled = true;
        let (handle, _) = fake_partitioned_catalog_handle();
        let (membership, membership_api) =
            fake_membership_handle_with_snapshot(partitioned_empty_membership());
        let reader: CatalogBootstrapReaderHandle = Arc::new(FakeBootstrapReader {
            reads: Arc::new(AtomicU64::new(0)),
        });

        let server = EmbeddedSqlServer::start_with_catalog_bootstrap(
            handle,
            Some(membership),
            Some(reader),
            &config,
        )
        .unwrap();
        let catalog = Arc::clone(server.catalog.as_ref().unwrap());
        let runtime = server.runtime.as_ref().unwrap();

        for _ in 0..2 {
            let error = runtime
                .block_on(catalog.submit(
                    crate::embedded_sql::tpcc::schema::ValidatedDdl::Database(
                        crate::embedded_sql::tpcc::schema::TPCC_DATABASE_NAME,
                    ),
                ))
                .unwrap_err();
            assert_eq!(
                error.class(),
                super::super::types::ErrorClass::InvalidSessionState
            );
            assert_eq!(
                catalog.evidence().catalog_state,
                CatalogLifecycleState::Ready
            );
        }
        let calls = membership_api.call_counts();
        assert!(calls.get >= 2);
        assert_eq!(calls.prepare, 0);
        assert_eq!(calls.commit, 0);
        assert_eq!(calls.abort, 0);
        assert_eq!(server.shutdown().unwrap().active_connections, 0);
    }

    #[test]
    fn connection_ids_are_nonzero_checked_and_exhaustible() {
        let allocator = ConnectionIdAllocator::starting_at(u64::from(u32::MAX));
        assert_eq!(allocator.allocate().unwrap().get(), u32::MAX);
        assert_eq!(
            allocator.allocate().unwrap_err().class(),
            super::super::types::ErrorClass::ResourceLimit
        );
    }

    #[test]
    fn unpolled_connection_future_releases_active_evidence() {
        let evidence = RuntimeEvidence::new();
        evidence.accepted();
        let active = ActiveConnection {
            evidence: Arc::clone(&evidence),
        };
        let connection = async move {
            let _active = active;
            futures::future::pending::<()>().await;
        };

        drop(connection);

        let snapshot = evidence.snapshot();
        assert_eq!(snapshot.accepted_connections, 1);
        assert_eq!(snapshot.completed_connections, 1);
        assert_eq!(snapshot.active_connections, 0);
    }

    #[test]
    fn shutdown_deadline_cancels_only_remaining_connections() {
        let (handle, _) = fake_handle(false);
        let mut config = config();
        config.shutdown_timeout = tikv_util::config::ReadableDuration::millis(20);
        let server = EmbeddedSqlServer::start(handle, &config).unwrap();
        server.stall_next_connection();
        let connection = StdTcpStream::connect(server.bound_address()).unwrap();
        wait_for(&server, |evidence| evidence.active_connections == 1);

        let report = server.shutdown().unwrap();
        assert_eq!(report.drained_connections, 0);
        assert_eq!(report.cancelled_connections, 1);
        assert_eq!(report.active_connections, 0);
        drop(connection);
    }
}
