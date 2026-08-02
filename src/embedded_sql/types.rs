// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

pub(crate) const FIXTURE_KEY_PREFIX: &[u8] = b"cse:u5:kv:v1:";

/// Fixed reason an enabled embedded SQL configuration is invalid.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConfigurationError {
    /// The listener address cannot be parsed.
    InvalidAddress,
    /// The plaintext listener address is not loopback.
    NonLoopbackAddress,
    /// The plaintext listener or advertised address is not private.
    NonPrivateAddress,
    /// The advertised address cannot be reached through the configured bind.
    IncompatibleAdvertiseAddress,
    /// No Table Group Region was configured.
    MissingRegion,
    /// Neither a password verifier nor explicit empty-password mode exists.
    MissingAuthentication,
    /// A named resource bound is zero or exceeds its fixed ceiling.
    InvalidLimits {
        /// Name of the bounded configuration field.
        field: &'static str,
    },
    /// Embedded SQL was enabled outside ApiV2.
    UnsupportedApiVersion,
    /// Embedded SQL was enabled without the U4 local transaction runtime.
    LocalTransactionsDisabled,
    /// The TPCC catalog path was enabled while embedded SQL was disabled.
    TpccRequiresEmbeddedSql,
    /// The Sysbench catalog path was enabled while embedded SQL was disabled.
    SysbenchRequiresEmbeddedSql,
    /// More than one closed workload profile was enabled.
    ConflictingWorkloadProfiles,
}

/// Fixed public-safe class used by errors and bounded metrics.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ErrorClass {
    /// Restart-only configuration is invalid.
    Configuration,
    /// Authentication failed or authentication input is invalid.
    Authentication,
    /// MySQL framing or command encoding is malformed.
    MalformedProtocol,
    /// SQL parsing failed.
    Parse,
    /// The statement is outside the bounded U5 surface.
    UnsupportedStatement,
    /// A statement parameter is missing, extra, or type-incompatible.
    InvalidParameter,
    /// The command is invalid for the current session transaction state.
    InvalidSessionState,
    /// A configured resource bound was exceeded.
    ResourceLimit,
    /// The U4 local transaction path returned a determined failure.
    LocalTransaction,
    /// Persistence outcome cannot be determined safely.
    Undetermined,
    /// Socket or runtime transport failed.
    Transport,
    /// The listener is stopping or violated a shutdown invariant.
    Shutdown,
}

/// Fixed catalog failure reason without catalog data or object identities.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CatalogErrorKind {
    /// No validated immutable catalog is available for this statement.
    NotReady,
    /// A client selected a database which is not currently published.
    UnknownDatabase,
    /// A catalog-backed statement requires a selected database.
    NoDatabaseSelected,
    /// A required bounded catalog record is absent.
    MissingRecord,
    /// A persisted record failed strict decoding or invariant validation.
    CorruptRecord,
    /// Catalog, membership, metadata, or snapshot versions disagree.
    VersionConflict,
    /// A configured catalog count or byte bound was exceeded.
    ResourceLimit,
}

impl CatalogErrorKind {
    pub(crate) fn class(self) -> ErrorClass {
        match self {
            Self::ResourceLimit => ErrorClass::ResourceLimit,
            Self::NotReady
            | Self::UnknownDatabase
            | Self::NoDatabaseSelected
            | Self::MissingRecord
            | Self::CorruptRecord
            | Self::VersionConflict => ErrorClass::InvalidSessionState,
        }
    }
}

/// Fixed DDL failure reason without SQL, names, IDs, or operation tokens.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DdlErrorKind {
    /// The statement is outside the frozen U6 DDL inventory.
    Unsupported,
    /// The one-worker DDL queue has reached its configured bound.
    QueueFull,
    /// Typed catalog or membership facts conflict with the request.
    Conflict,
    /// A bounded DDL phase exceeded its deadline.
    DeadlineExceeded,
    /// DDL admission is closed for shutdown.
    ShuttingDown,
    /// A durable transition outcome cannot be determined in this process.
    Undetermined,
}

impl DdlErrorKind {
    pub(crate) fn class(self) -> ErrorClass {
        match self {
            Self::Unsupported => ErrorClass::UnsupportedStatement,
            Self::QueueFull => ErrorClass::ResourceLimit,
            Self::Conflict => ErrorClass::InvalidSessionState,
            Self::DeadlineExceeded => ErrorClass::Transport,
            Self::ShuttingDown => ErrorClass::Shutdown,
            Self::Undetermined => ErrorClass::Undetermined,
        }
    }
}

/// Fixed TPCC row failure reason without row values or encoded keys.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RowErrorKind {
    /// The target is outside the frozen TPCC table inventory.
    UnsupportedTable,
    /// The supplied column list or arity is invalid.
    InvalidColumn,
    /// A typed literal violates the frozen descriptor.
    InvalidValue,
    /// A row or index key is duplicated.
    Duplicate,
    /// A persisted row failed strict decoding.
    CorruptValue,
    /// A row, mutation, key, value, or byte bound was exceeded.
    ResourceLimit,
}

impl RowErrorKind {
    pub(crate) fn class(self) -> ErrorClass {
        match self {
            Self::UnsupportedTable => ErrorClass::UnsupportedStatement,
            Self::ResourceLimit => ErrorClass::ResourceLimit,
            Self::InvalidColumn | Self::InvalidValue | Self::Duplicate => {
                ErrorClass::InvalidParameter
            }
            Self::CorruptValue => ErrorClass::LocalTransaction,
        }
    }
}

/// Fixed TPCC check failure reason without SQL, parameters, or result values.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CheckErrorKind {
    /// The AST is not one of the twelve frozen check plans.
    UnsupportedPlan,
    /// A bound parameter is absent, extra, or out of range.
    InvalidParameter,
    /// A scanned row failed ownership or strict value decoding.
    CorruptRow,
    /// The evaluator produced an impossible bounded result shape.
    InvalidResult,
    /// A scan page or evaluator workspace bound was exceeded.
    ResourceLimit,
}

impl CheckErrorKind {
    pub(crate) fn class(self) -> ErrorClass {
        match self {
            Self::UnsupportedPlan => ErrorClass::UnsupportedStatement,
            Self::InvalidParameter => ErrorClass::InvalidParameter,
            Self::CorruptRow | Self::InvalidResult => ErrorClass::LocalTransaction,
            Self::ResourceLimit => ErrorClass::ResourceLimit,
        }
    }
}

/// Fixed startup/recovery failure reason without durable operation details.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RecoveryErrorKind {
    /// Recovery exceeded its configured deadline.
    DeadlineExceeded,
    /// PD, catalog, Region, or membership facts conflict.
    Conflict,
    /// Durable catalog state failed strict validation.
    CorruptCatalog,
    /// A lifecycle transition is not allowed by the U6 state machine.
    InvalidLifecycleTransition,
    /// A prior durable outcome requires a fresh process to recover.
    Undetermined,
    /// Recovery was interrupted by shutdown.
    ShuttingDown,
}

impl RecoveryErrorKind {
    pub(crate) fn class(self) -> ErrorClass {
        match self {
            Self::DeadlineExceeded => ErrorClass::Transport,
            Self::Conflict | Self::CorruptCatalog | Self::InvalidLifecycleTransition => {
                ErrorClass::Configuration
            }
            Self::Undetermined => ErrorClass::Undetermined,
            Self::ShuttingDown => ErrorClass::Shutdown,
        }
    }
}

/// Process-scoped U6 catalog lifecycle state.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum CatalogLifecycleState {
    /// Runtime resources are being constructed.
    #[default]
    Starting,
    /// Durable PD and local catalog state are being reconciled.
    Recovering,
    /// A validated immutable snapshot is available for statements and DDL.
    Ready,
    /// The sole DDL worker owns an exact catalog transition.
    Transitioning,
    /// An undetermined outcome requires a fresh process before recovery.
    NeedsRestartRecovery,
    /// Startup or runtime validation failed closed.
    Failed,
    /// Admission is closed and owned work is draining.
    ShuttingDown,
    /// All U6 runtime resources have stopped.
    Stopped,
}

impl CatalogLifecycleState {
    /// Returns whether a complete published snapshot remains available to
    /// ordinary catalog-backed statements.
    pub fn admits_statements(self) -> bool {
        matches!(self, Self::Ready | Self::Transitioning)
    }

    /// Returns whether this state admits a new DDL request.
    pub fn admits_ddl(self) -> bool {
        self == Self::Ready
    }

    /// Returns whether the state machine permits this exact transition.
    pub fn can_transition_to(self, next: Self) -> bool {
        match self {
            Self::Starting => matches!(next, Self::Recovering | Self::Failed | Self::ShuttingDown),
            Self::Recovering => matches!(
                next,
                Self::Ready | Self::NeedsRestartRecovery | Self::Failed | Self::ShuttingDown
            ),
            Self::Ready => matches!(
                next,
                Self::Transitioning | Self::Recovering | Self::Failed | Self::ShuttingDown
            ),
            Self::Transitioning => matches!(
                next,
                Self::Ready | Self::NeedsRestartRecovery | Self::Failed | Self::ShuttingDown
            ),
            Self::NeedsRestartRecovery | Self::Failed => next == Self::ShuttingDown,
            Self::ShuttingDown => next == Self::Stopped,
            Self::Stopped => false,
        }
    }
}

/// Fixed process evidence without SQL, values, keys, names, IDs, or tokens.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct TpccEvidenceSnapshot {
    /// Current fail-closed catalog lifecycle state.
    pub catalog_state: CatalogLifecycleState,
    /// Completed catalog recovery attempts.
    pub catalog_recoveries: u64,
    /// Fully validated immutable snapshot publications.
    pub catalog_snapshot_swaps: u64,
    /// DDL requests accepted by the bounded queue.
    pub ddl_queued: u64,
    /// DDL jobs currently owned by the sole worker.
    pub ddl_active: usize,
    /// DDL requests currently waiting in the bounded queue.
    pub ddl_waiting: usize,
    /// DDL jobs that reached a terminal success.
    pub ddl_completed: u64,
    /// DDL jobs that reached a typed terminal failure.
    pub ddl_failed: u64,
    /// TPCC INSERT statements committed successfully.
    pub insert_statements: u64,
    /// Input rows committed by successful INSERT statements.
    pub insert_rows: u64,
    /// Row and index mutations committed by successful INSERT statements.
    pub insert_mutations: u64,
    /// Successful executions for fixed check plans 01 through 12.
    pub check_executions: [u64; 12],
    /// Keys rejected by fixed family or owner validation.
    pub owner_decode_rejections: u64,
    /// Successful statements with exactly one Region participant.
    pub one_participant_commits: u64,
    /// Successful apply-complete strict one-participant 1PC commits.
    pub one_pc_commits: u64,
    /// Successful 2PC commits; accepted U6 evidence requires zero.
    pub two_pc_commits: u64,
    /// Non-Raft internal execution RPCs; accepted U6 evidence requires zero.
    pub internal_execution_rpcs: u64,
    /// Queued DDL jobs rejected during shutdown.
    pub shutdown_rejected_jobs: u64,
    /// Worker-owned DDL jobs drained during shutdown.
    pub shutdown_drained_jobs: u64,
    /// Set when any bounded evidence counter saturated or became inconsistent.
    pub invalid: bool,
}

/// Bounded process evidence without SQL, keys, values, or identities.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct EvidenceSnapshot {
    /// Connections admitted since process start.
    pub accepted_connections: u64,
    /// Connections rejected before task creation.
    pub rejected_connections: u64,
    /// Admitted connection tasks that have terminated.
    pub completed_connections: u64,
    /// Statements successfully prepared.
    pub prepared_statements: u64,
    /// Prepared executions admitted into Session.
    pub prepared_executions: u64,
    /// Successful point reads.
    pub point_reads: u64,
    /// Successful buffered writes.
    pub writes: u64,
    /// Successful explicit commits.
    pub commits: u64,
    /// Successful explicit rollbacks.
    pub rollbacks: u64,
    /// Bounded protocol, semantic, or runtime errors.
    pub errors: u64,
    /// Connections currently holding an admission permit.
    pub active_connections: usize,
    /// TPCC run statements admitted to one closed local plan.
    pub tpcc_run_statements: u64,
    /// TPCC run transactions that reached one terminal outcome.
    pub tpcc_run_transactions: u64,
    /// Successful read-only TPCC run commits.
    pub tpcc_run_read_only_commits: u64,
    /// Successful apply-complete one-participant TPCC run 1PC commits.
    pub tpcc_run_one_pc_commits: u64,
    /// Successful TPCC run 2PC commits; valid direct evidence requires zero.
    pub tpcc_run_two_pc_commits: u64,
    /// Region participants across successful TPCC run commits.
    pub tpcc_run_participant_total: u64,
    /// Successful apply-complete TPCC run commits.
    pub tpcc_run_apply_complete: u64,
    /// Successful explicit or disconnect-driven TPCC cleanup operations.
    pub tpcc_run_cleanups: u64,
    /// TPCC run transactions terminated by explicit rollback.
    pub tpcc_run_rollbacks: u64,
    /// TPCC run statement failures classified as lock wait timeout.
    pub tpcc_run_lock_wait_timeouts: u64,
    /// TPCC run statement failures classified as deadlock victim.
    pub tpcc_run_deadlocks: u64,
    /// TPCC run transactions terminated by connection disconnect.
    pub tpcc_run_disconnects: u64,
    /// Terminal TPCC run outcomes whose durable result is unknown.
    pub tpcc_run_undetermined: u64,
    /// Set when any process evidence counter saturated or became inconsistent.
    pub invalid: bool,
}

/// Bounded embedded SQL shutdown result.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ShutdownReport {
    /// Connections completed after shutdown started and before its deadline.
    pub drained_connections: usize,
    /// Connections still active at the deadline and cancelled with the runtime.
    pub cancelled_connections: usize,
    /// Connections remaining after runtime termination; success requires zero.
    pub active_connections: usize,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn evidence_and_shutdown_reports_have_no_identity_fields() {
        let evidence = format!("{:?}", EvidenceSnapshot::default());
        let shutdown = format!("{:?}", ShutdownReport::default());
        let tpcc = format!("{:?}", TpccEvidenceSnapshot::default());

        for forbidden in ["sql", "key", "value", "region_id", "statement_id"] {
            assert!(!evidence.contains(forbidden));
            assert!(!shutdown.contains(forbidden));
            assert!(!tpcc.contains(forbidden));
        }
    }

    #[test]
    fn catalog_lifecycle_allows_only_the_designed_transitions() {
        use CatalogLifecycleState::*;

        assert!(Starting.can_transition_to(Recovering));
        assert!(Recovering.can_transition_to(Ready));
        assert!(Ready.can_transition_to(Transitioning));
        assert!(Transitioning.can_transition_to(NeedsRestartRecovery));
        assert!(NeedsRestartRecovery.can_transition_to(ShuttingDown));
        assert!(Failed.can_transition_to(ShuttingDown));
        assert!(ShuttingDown.can_transition_to(Stopped));
        assert!(!NeedsRestartRecovery.can_transition_to(Ready));
        assert!(!Stopped.can_transition_to(Starting));
        assert!(!Ready.can_transition_to(Ready));
        assert!(Ready.admits_statements());
        assert!(Ready.admits_ddl());
        assert!(Transitioning.admits_statements());
        assert!(!Transitioning.admits_ddl());
    }
}
