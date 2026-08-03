# Component Methods

## Interface Conventions

The signatures below are design-level Rust and intentionally omit concrete
crate paths and executor/runtime choices. Functional design will define exact
types and algorithms before code generation.

All fallible asynchronous calls carry a request context containing deadline,
cancellation, resource group, keyspace/tenant, authenticated principal, request
source, trace ID, and redaction policy. Returned errors expose a stable class
and retryability without raw keys, values, SQL parameters, or credentials.

## Shared Context and Outcomes

```rust
struct RequestContext {
    deadline: Deadline,
    cancellation: CancellationToken,
    resource: ResourceContext,
    security: SecurityContext,
    trace: TraceContext,
}

enum ResultCertainty {
    Definite,
    Undetermined,
}

struct OperationError {
    class: ErrorClass,
    retryability: Retryability,
    certainty: ResultCertainty,
    public_code: u16,
}
```

`Undetermined` is an externally observable result state, not a log annotation.
Callers must not convert it into success or definite rollback.

## MySQL Protocol and Session

```rust
trait SessionService {
    fn open(&self, handshake: Handshake, peer: PeerIdentity)
        -> Result<SessionHandle, OperationError>;
    fn execute_text(&self, session: &mut SessionHandle, sql: BoundedSql)
        -> BoxFuture<'_, Result<QueryResult, OperationError>>;
    fn prepare(&self, session: &mut SessionHandle, sql: BoundedSql)
        -> BoxFuture<'_, Result<PreparedMetadata, OperationError>>;
    fn execute_prepared(
        &self,
        session: &mut SessionHandle,
        statement_id: StatementId,
        parameters: BoundedParameters,
    ) -> BoxFuture<'_, Result<QueryResult, OperationError>>;
    fn close_statement(&self, session: &mut SessionHandle, statement_id: StatementId);
    fn close_session(&self, session: SessionHandle)
        -> BoxFuture<'static, SessionCloseReport>;
}
```

`prepare` retains connection-local statement IDs while allowing the immutable
compiled plan to come from the process-wide cache. `close_session` rolls back
open work when possible and preserves undetermined commit evidence.

## SQL Compiler

```rust
trait SqlCompiler {
    fn compile(&self, request: CompileRequest)
        -> Result<CompiledPlan, OperationError>;
    fn revalidate(&self, plan: &CompiledPlan, context: &CompileContext)
        -> Result<PlanValidity, OperationError>;
    fn bind_runtime(
        &self,
        plan: Arc<CompiledPlan>,
        parameters: &BoundedParameters,
        transaction: &TransactionContext,
    ) -> Result<ExecutablePlan, OperationError>;
}

struct CompileRequest {
    normalized_sql: NormalizedSql,
    ast: Ast,
    catalog: Arc<CatalogSnapshot>,
    statistics: Arc<StatisticsSnapshot>,
    session: CompileSessionContext,
    physical_capabilities: PhysicalCapabilities,
}

struct CompiledPlan {
    logical: LogicalPlan,
    physical: PhysicalPlan,
    parameters: Arc<[ParameterMetadata]>,
    result: Arc<[ResultColumnMetadata]>,
    dependencies: PlanDependencies,
    cacheability: Cacheability,
    retained_bytes: usize,
}
```

`CompiledPlan` is immutable. Runtime parameters, warnings, row buffers,
transaction handles, memory trackers, and cancellation tokens are never fields
of a cached plan.

## Instance Plan Cache

```rust
trait InstancePlanCache {
    fn get(&self, key: &PlanCacheKey, parameters: &ParameterTypeSignature)
        -> Option<Arc<CompiledPlan>>;
    fn insert(&self, key: PlanCacheKey, plan: Arc<CompiledPlan>)
        -> CacheInsertOutcome;
    fn invalidate(&self, event: InvalidationEvent) -> InvalidationReport;
    fn resize(&self, limits: PlanCacheLimits) -> Result<ResizeReport, ConfigError>;
    fn evidence(&self) -> PlanCacheEvidence;
}
```

Lookup always revalidates dependency generations. Hard-limit rejection is
bounded and non-blocking for query correctness; the caller compiles without
caching. Eviction serializes only victim selection and does not serialize
normal lookups.

## Transaction Service

```rust
trait TransactionService: Send + Sync {
    fn begin(&self, context: RequestContext, options: TransactionOptions)
        -> BoxFuture<'_, Result<Box<dyn Transaction>, OperationError>>;
    fn recover(&self, context: RequestContext, id: TransactionId)
        -> BoxFuture<'_, Result<RecoveryOutcome, OperationError>>;
    fn resolve_lock(&self, context: RequestContext, lock: LockReference)
        -> BoxFuture<'_, Result<ResolveOutcome, OperationError>>;
}

trait Transaction: Send {
    fn id(&self) -> TransactionId;
    fn start_ts(&self) -> TimeStamp;
    fn snapshot_get(&mut self, key: EncodedKey)
        -> BoxFuture<'_, Result<Option<Value>, OperationError>>;
    fn snapshot_scan(&mut self, request: ScanRequest)
        -> BoxFuture<'_, Result<RowBatch, OperationError>>;
    fn acquire_pessimistic_locks(&mut self, request: LockRequest)
        -> BoxFuture<'_, Result<LockOutcome, OperationError>>;
    fn mutate(&mut self, mutation: Mutation) -> Result<(), OperationError>;
    fn savepoint(&mut self) -> Result<Savepoint, OperationError>;
    fn rollback_to(&mut self, savepoint: Savepoint) -> Result<(), OperationError>;
    fn commit(self: Box<Self>)
        -> BoxFuture<'static, Result<CommitOutcome, OperationError>>;
    fn rollback(self: Box<Self>)
        -> BoxFuture<'static, Result<RollbackOutcome, OperationError>>;
    fn evidence(&self) -> TransactionEvidence;
}

struct CommitOutcome {
    protocol: CommitProtocol,
    commit_ts: TimeStamp,
    participant_count: usize,
    remote_rpc_count: u64,
    apply_complete: bool,
}
```

`commit` consumes the handle. For a single local participant,
`remote_rpc_count` must be zero and `apply_complete` must be true. A timeout or
disconnect after an ambiguous network boundary returns an undetermined error
and a recoverable transaction ID.

## Participant Routing and Execution

```rust
trait ParticipantDirectory: Send + Sync {
    fn route_key(&self, key: &EncodedKey, snapshot: RoutingGeneration)
        -> Result<ParticipantRoute, OperationError>;
    fn route_range(&self, range: &KeyRange, snapshot: RoutingGeneration)
        -> Result<Vec<ParticipantRoute>, OperationError>;
    fn refresh(&self, hint: RouteRefreshHint)
        -> BoxFuture<'_, Result<RoutingGeneration, OperationError>>;
}

trait TransactionParticipant: Send {
    fn read(&mut self, request: ParticipantRead)
        -> BoxFuture<'_, Result<ParticipantReadResult, OperationError>>;
    fn pessimistic_lock(&mut self, request: ParticipantLock)
        -> BoxFuture<'_, Result<ParticipantLockResult, OperationError>>;
    fn prewrite(&mut self, request: ParticipantPrewrite)
        -> BoxFuture<'_, Result<PrewriteResult, OperationError>>;
    fn commit(&mut self, request: ParticipantCommit)
        -> BoxFuture<'_, Result<ParticipantCommitResult, OperationError>>;
    fn rollback(&mut self, request: ParticipantRollback)
        -> BoxFuture<'_, Result<ParticipantRollbackResult, OperationError>>;
    fn heartbeat(&mut self, request: ParticipantHeartbeat)
        -> BoxFuture<'_, Result<HeartbeatResult, OperationError>>;
    fn check_status(&mut self, request: CheckStatusRequest)
        -> BoxFuture<'_, Result<TransactionStatus, OperationError>>;
}
```

`LocalParticipantAdapter` and `RemoteParticipantClient` implement the same
semantic interface. The local adapter may use specialized in-process methods;
the remote implementation uses versioned Region requests and bounded backoff.

## Catalog and Statistics

```rust
trait CatalogService: Send + Sync {
    fn snapshot(&self, selector: CatalogSelector)
        -> Result<Arc<CatalogSnapshot>, OperationError>;
    fn statistics(&self, selector: StatisticsSelector)
        -> Result<Arc<StatisticsSnapshot>, OperationError>;
    fn publish(&self, context: RequestContext, transition: CatalogTransition)
        -> BoxFuture<'_, Result<SchemaPublishOutcome, OperationError>>;
    fn subscribe(&self) -> CatalogEventStream;
    fn validate_restore(&self, manifest: CatalogRestoreManifest)
        -> Result<RestoreValidation, OperationError>;
}
```

`publish` requires an owner fence, operation token, expected schema version,
and legal schema-state transition. Subscribers receive bounded version events,
not mutable catalog objects.

## DDL Job Service

```rust
trait DdlJobService: Send + Sync {
    fn submit(&self, context: RequestContext, request: DdlRequest)
        -> BoxFuture<'_, Result<DdlJobId, OperationError>>;
    fn status(&self, context: RequestContext, job: DdlJobId)
        -> BoxFuture<'_, Result<DdlJobStatus, OperationError>>;
    fn control(&self, context: RequestContext, job: DdlJobId, action: JobAction)
        -> BoxFuture<'_, Result<DdlJobStatus, OperationError>>;
    fn wait(&self, context: RequestContext, job: DdlJobId)
        -> BoxFuture<'_, Result<DdlJobResult, OperationError>>;
    fn recover(&self, owner: OwnerFence)
        -> BoxFuture<'_, Result<JobRecoveryReport, OperationError>>;
}

trait DdlOwner {
    fn campaign(&self, context: RequestContext)
        -> BoxFuture<'_, Result<OwnerFence, OperationError>>;
    fn renew(&self, fence: &OwnerFence)
        -> BoxFuture<'_, Result<OwnerFence, OperationError>>;
    fn resign(&self, fence: OwnerFence) -> BoxFuture<'static, Result<(), OperationError>>;
}
```

Every mutating method checks the current owner fence and operation token. A
stale owner can observe state but cannot schedule, checkpoint, or publish.

## Import Job Service and Sort

```rust
trait ImportJobService: Send + Sync {
    fn submit(&self, context: RequestContext, request: ImportRequest)
        -> BoxFuture<'_, Result<ImportJobId, OperationError>>;
    fn status(&self, context: RequestContext, job: ImportJobId)
        -> BoxFuture<'_, Result<ImportJobStatus, OperationError>>;
    fn control(&self, context: RequestContext, job: ImportJobId, action: JobAction)
        -> BoxFuture<'_, Result<ImportJobStatus, OperationError>>;
    fn wait(&self, context: RequestContext, job: ImportJobId)
        -> BoxFuture<'_, Result<ImportResult, OperationError>>;
    fn verify(&self, context: RequestContext, job: ImportJobId)
        -> BoxFuture<'_, Result<ImportVerification, OperationError>>;
}

trait SortService: Send + Sync {
    fn write_run(&self, context: RequestContext, request: SortedRunRequest)
        -> BoxFuture<'_, Result<SortedRunMetadata, OperationError>>;
    fn merge_runs(&self, context: RequestContext, request: MergeRequest)
        -> BoxFuture<'_, Result<Vec<SortedRunMetadata>, OperationError>>;
    fn verify_run(&self, context: RequestContext, run: &SortedRunMetadata)
        -> BoxFuture<'_, Result<RunVerification, OperationError>>;
    fn delete_run(&self, context: RequestContext, run: SortedRunMetadata)
        -> BoxFuture<'_, Result<(), OperationError>>;
}
```

Sort metadata includes format version, schema version, key range, counts,
checksums, encryption key reference, producer fence, and cleanup ownership.

## Worker Control and Raft Ingest

```rust
trait WorkerControl {
    fn claim(&self, context: RequestContext, capabilities: WorkerCapabilities)
        -> BoxFuture<'_, Result<Option<LeasedSubtask>, OperationError>>;
    fn checkpoint(&self, context: RequestContext, update: CheckpointUpdate)
        -> BoxFuture<'_, Result<CheckpointAck, OperationError>>;
    fn heartbeat(&self, context: RequestContext, lease: SubtaskLease)
        -> BoxFuture<'_, Result<LeaseState, OperationError>>;
    fn finish(&self, context: RequestContext, result: SubtaskResult)
        -> BoxFuture<'_, Result<FinishAck, OperationError>>;
}

trait RaftIngestService {
    fn validate(&self, context: RequestContext, request: IngestRequest)
        -> BoxFuture<'_, Result<ValidatedIngest, OperationError>>;
    fn ingest(&self, context: RequestContext, request: ValidatedIngest)
        -> BoxFuture<'_, Result<IngestOutcome, OperationError>>;
    fn status(&self, context: RequestContext, token: IngestToken)
        -> BoxFuture<'_, Result<IngestStatus, OperationError>>;
}
```

`checkpoint` acknowledges only state already persisted durably. `finish` is
not job completion; the owning job service verifies all subtasks, checksums,
schema versions, and cleanup obligations before publishing success.

## Security and Diagnostics

```rust
trait AuthorizationService {
    fn authorize(&self, context: &SecurityContext, action: Action, resource: Resource)
        -> Result<AuthorizationDecision, OperationError>;
    fn audit(&self, event: SecurityAuditEvent) -> Result<(), AuditError>;
}

trait DiagnosticsService {
    fn transaction(&self, context: RequestContext, id: TransactionId)
        -> BoxFuture<'_, Result<TransactionDiagnostic, OperationError>>;
    fn job(&self, context: RequestContext, id: JobId)
        -> BoxFuture<'_, Result<JobDiagnostic, OperationError>>;
    fn evidence(&self, context: RequestContext, request: EvidenceRequest)
        -> BoxFuture<'_, Result<EvidenceBundle, OperationError>>;
    fn profile(&self, context: RequestContext, request: ProfileRequest)
        -> BoxFuture<'_, Result<ProfileHandle, OperationError>>;
}
```

Authorization is checked at the service boundary and again at object access.
Audit failure for security-critical mutations fails closed unless a documented,
tested durable audit buffer can accept the event.
