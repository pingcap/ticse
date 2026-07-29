// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};

use lazy_static::lazy_static;
use prometheus::*;
use prometheus_static_metric::*;

use super::{
    error::Error,
    membership::{MembershipCallOperation, MembershipCallOutcome},
    tpcc::run::inventory::{
        LocalAccessOperator, LockPolicy, MutationPolicy, TpccRunStatementId, TransactionClass,
    },
    types::{ErrorClass, EvidenceSnapshot, RowErrorKind},
};

#[derive(Clone, Copy)]
pub(crate) enum EvidenceOperation {
    Other,
    Begin,
    PointRead,
    Write,
    Commit,
    Rollback,
}

pub(crate) struct EvidenceRecorder {
    accepted_connections: AtomicU64,
    rejected_connections: AtomicU64,
    completed_connections: AtomicU64,
    prepared_statements: AtomicU64,
    prepared_executions: AtomicU64,
    point_reads: AtomicU64,
    writes: AtomicU64,
    commits: AtomicU64,
    rollbacks: AtomicU64,
    errors: AtomicU64,
    active_connections: AtomicUsize,
    tpcc_run_statements: AtomicU64,
    tpcc_run_transactions: AtomicU64,
    tpcc_run_read_only_commits: AtomicU64,
    tpcc_run_one_pc_commits: AtomicU64,
    tpcc_run_two_pc_commits: AtomicU64,
    tpcc_run_participant_total: AtomicU64,
    tpcc_run_apply_complete: AtomicU64,
    tpcc_run_cleanups: AtomicU64,
    tpcc_run_rollbacks: AtomicU64,
    tpcc_run_lock_wait_timeouts: AtomicU64,
    tpcc_run_deadlocks: AtomicU64,
    tpcc_run_disconnects: AtomicU64,
    tpcc_run_undetermined: AtomicU64,
    invalid: AtomicBool,
}

impl EvidenceRecorder {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            accepted_connections: AtomicU64::new(0),
            rejected_connections: AtomicU64::new(0),
            completed_connections: AtomicU64::new(0),
            prepared_statements: AtomicU64::new(0),
            prepared_executions: AtomicU64::new(0),
            point_reads: AtomicU64::new(0),
            writes: AtomicU64::new(0),
            commits: AtomicU64::new(0),
            rollbacks: AtomicU64::new(0),
            errors: AtomicU64::new(0),
            active_connections: AtomicUsize::new(0),
            tpcc_run_statements: AtomicU64::new(0),
            tpcc_run_transactions: AtomicU64::new(0),
            tpcc_run_read_only_commits: AtomicU64::new(0),
            tpcc_run_one_pc_commits: AtomicU64::new(0),
            tpcc_run_two_pc_commits: AtomicU64::new(0),
            tpcc_run_participant_total: AtomicU64::new(0),
            tpcc_run_apply_complete: AtomicU64::new(0),
            tpcc_run_cleanups: AtomicU64::new(0),
            tpcc_run_rollbacks: AtomicU64::new(0),
            tpcc_run_lock_wait_timeouts: AtomicU64::new(0),
            tpcc_run_deadlocks: AtomicU64::new(0),
            tpcc_run_disconnects: AtomicU64::new(0),
            tpcc_run_undetermined: AtomicU64::new(0),
            invalid: AtomicBool::new(false),
        })
    }

    pub(crate) fn connection_accepted(&self) {
        self.increment(&self.accepted_connections);
        if self.increment_usize(&self.active_connections) {
            EMBEDDED_SQL_ACTIVE_CONNECTIONS.inc();
        }
    }

    pub(crate) fn connection_rejected(&self) {
        self.increment(&self.rejected_connections);
    }

    pub(crate) fn connection_completed(&self) {
        if self
            .active_connections
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
                value.checked_sub(1)
            })
            .is_ok()
        {
            EMBEDDED_SQL_ACTIVE_CONNECTIONS.dec();
        } else {
            self.invalid.store(true, Ordering::Relaxed);
        }
        self.increment(&self.completed_connections);
    }

    pub(crate) fn statement_prepared(&self) {
        self.increment(&self.prepared_statements);
        EMBEDDED_SQL_OPERATION_TOTAL.prepare.success.inc();
    }

    pub(crate) fn prepared_execution(&self) {
        self.increment(&self.prepared_executions);
    }

    pub(crate) fn execution_succeeded(&self, operation: EvidenceOperation) {
        let counter = match operation {
            EvidenceOperation::Other => return,
            EvidenceOperation::Begin => return,
            EvidenceOperation::PointRead => &self.point_reads,
            EvidenceOperation::Write => &self.writes,
            EvidenceOperation::Commit => &self.commits,
            EvidenceOperation::Rollback => &self.rollbacks,
        };
        self.increment(counter);
        match operation {
            EvidenceOperation::PointRead => {
                EMBEDDED_SQL_OPERATION_TOTAL.point_read.success.inc();
            }
            EvidenceOperation::Write => EMBEDDED_SQL_OPERATION_TOTAL.write.success.inc(),
            EvidenceOperation::Commit
            | EvidenceOperation::Rollback
            | EvidenceOperation::Other
            | EvidenceOperation::Begin => {}
        }
    }

    pub(crate) fn error(&self, class: ErrorClass) {
        self.increment(&self.errors);
        match class {
            ErrorClass::Configuration => {
                EMBEDDED_SQL_OPERATION_TOTAL.error.configuration.inc();
            }
            ErrorClass::Authentication => {
                EMBEDDED_SQL_OPERATION_TOTAL.error.authentication.inc();
            }
            ErrorClass::MalformedProtocol => {
                EMBEDDED_SQL_OPERATION_TOTAL.error.malformed_protocol.inc();
            }
            ErrorClass::Parse => EMBEDDED_SQL_OPERATION_TOTAL.error.parse.inc(),
            ErrorClass::UnsupportedStatement => {
                EMBEDDED_SQL_OPERATION_TOTAL.error.unsupported.inc();
            }
            ErrorClass::InvalidParameter => {
                EMBEDDED_SQL_OPERATION_TOTAL.error.invalid_parameter.inc();
            }
            ErrorClass::InvalidSessionState => {
                EMBEDDED_SQL_OPERATION_TOTAL
                    .error
                    .invalid_session_state
                    .inc();
            }
            ErrorClass::ResourceLimit => {
                EMBEDDED_SQL_OPERATION_TOTAL.error.resource_limit.inc();
            }
            ErrorClass::LocalTransaction => {
                EMBEDDED_SQL_OPERATION_TOTAL.error.local_transaction.inc();
            }
            ErrorClass::Undetermined => {
                EMBEDDED_SQL_OPERATION_TOTAL.error.undetermined.inc();
            }
            ErrorClass::Transport => EMBEDDED_SQL_OPERATION_TOTAL.error.transport.inc(),
            ErrorClass::Shutdown => EMBEDDED_SQL_OPERATION_TOTAL.error.shutdown.inc(),
        }
    }

    pub(crate) fn transaction_transition(&self, state: super::session::TransactionState) {
        match state {
            super::session::TransactionState::Idle => {
                EMBEDDED_SQL_TRANSACTION_TRANSITIONS_TOTAL.idle.inc();
            }
            super::session::TransactionState::Active => {
                EMBEDDED_SQL_TRANSACTION_TRANSITIONS_TOTAL.active.inc();
            }
            super::session::TransactionState::Failed => {
                EMBEDDED_SQL_TRANSACTION_TRANSITIONS_TOTAL.failed.inc();
            }
            super::session::TransactionState::Committing => {
                EMBEDDED_SQL_TRANSACTION_TRANSITIONS_TOTAL.committing.inc();
            }
            super::session::TransactionState::RollingBack => {
                EMBEDDED_SQL_TRANSACTION_TRANSITIONS_TOTAL
                    .rolling_back
                    .inc();
            }
            super::session::TransactionState::Undetermined => {
                EMBEDDED_SQL_TRANSACTION_TRANSITIONS_TOTAL
                    .undetermined
                    .inc();
            }
            super::session::TransactionState::Closing => {
                EMBEDDED_SQL_TRANSACTION_TRANSITIONS_TOTAL.closing.inc();
            }
            super::session::TransactionState::Closed => {
                EMBEDDED_SQL_TRANSACTION_TRANSITIONS_TOTAL.closed.inc();
            }
        }
    }

    fn record_tpcc_run_statement(&self, outcome: TpccRunMetricOutcome) {
        self.increment(&self.tpcc_run_statements);
        match outcome {
            TpccRunMetricOutcome::LockWaitTimeout => {
                self.increment(&self.tpcc_run_lock_wait_timeouts);
            }
            TpccRunMetricOutcome::Deadlock => self.increment(&self.tpcc_run_deadlocks),
            TpccRunMetricOutcome::Success
            | TpccRunMetricOutcome::Invalid
            | TpccRunMetricOutcome::ResourceLimit
            | TpccRunMetricOutcome::Duplicate
            | TpccRunMetricOutcome::FailedTransaction
            | TpccRunMetricOutcome::Locality
            | TpccRunMetricOutcome::Rollback
            | TpccRunMetricOutcome::Disconnect
            | TpccRunMetricOutcome::Undetermined
            | TpccRunMetricOutcome::Shutdown => {}
        }
    }

    fn record_tpcc_run_commit(&self, protocol: TpccRunCommitProtocol) {
        self.increment(&self.tpcc_run_transactions);
        match protocol {
            TpccRunCommitProtocol::ReadOnly => {
                self.increment(&self.tpcc_run_read_only_commits);
            }
            TpccRunCommitProtocol::OnePc => {
                self.increment(&self.tpcc_run_one_pc_commits);
                self.add(&self.tpcc_run_participant_total, 1);
                self.increment(&self.tpcc_run_apply_complete);
            }
            #[cfg(test)]
            TpccRunCommitProtocol::TwoPc => {
                self.increment(&self.tpcc_run_two_pc_commits);
            }
        }
    }

    fn record_tpcc_run_cleanup(&self, disconnect: bool) {
        self.increment(&self.tpcc_run_transactions);
        self.increment(&self.tpcc_run_cleanups);
        if disconnect {
            self.increment(&self.tpcc_run_disconnects);
        } else {
            self.increment(&self.tpcc_run_rollbacks);
        }
    }

    fn record_tpcc_run_failed_cleanup(&self, disconnect: bool, outcome: TpccRunMetricOutcome) {
        self.increment(&self.tpcc_run_transactions);
        if disconnect {
            self.increment(&self.tpcc_run_disconnects);
        } else {
            self.increment(&self.tpcc_run_rollbacks);
        }
        if outcome == TpccRunMetricOutcome::Undetermined {
            self.increment(&self.tpcc_run_undetermined);
        }
    }

    fn record_tpcc_run_disconnect(&self) {
        self.increment(&self.tpcc_run_transactions);
        self.increment(&self.tpcc_run_disconnects);
    }

    fn record_tpcc_run_terminal_error(&self, outcome: TpccRunMetricOutcome) {
        self.increment(&self.tpcc_run_transactions);
        if outcome == TpccRunMetricOutcome::Undetermined {
            self.increment(&self.tpcc_run_undetermined);
        }
    }

    fn increment(&self, counter: &AtomicU64) {
        self.add(counter, 1);
    }

    fn add(&self, counter: &AtomicU64, amount: u64) {
        let previous = counter
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
                Some(value.saturating_add(amount))
            })
            .expect("saturating evidence update always returns a value");
        if previous.checked_add(amount).is_none() {
            self.invalid.store(true, Ordering::Relaxed);
        }
    }

    fn increment_usize(&self, counter: &AtomicUsize) -> bool {
        let updated = counter
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
                value.checked_add(1)
            })
            .is_ok();
        if !updated {
            self.invalid.store(true, Ordering::Relaxed);
        }
        updated
    }

    pub(crate) fn snapshot(&self) -> EvidenceSnapshot {
        EvidenceSnapshot {
            accepted_connections: self.accepted_connections.load(Ordering::Relaxed),
            rejected_connections: self.rejected_connections.load(Ordering::Relaxed),
            completed_connections: self.completed_connections.load(Ordering::Relaxed),
            prepared_statements: self.prepared_statements.load(Ordering::Relaxed),
            prepared_executions: self.prepared_executions.load(Ordering::Relaxed),
            point_reads: self.point_reads.load(Ordering::Relaxed),
            writes: self.writes.load(Ordering::Relaxed),
            commits: self.commits.load(Ordering::Relaxed),
            rollbacks: self.rollbacks.load(Ordering::Relaxed),
            errors: self.errors.load(Ordering::Relaxed),
            active_connections: self.active_connections.load(Ordering::Relaxed),
            tpcc_run_statements: self.tpcc_run_statements.load(Ordering::Relaxed),
            tpcc_run_transactions: self.tpcc_run_transactions.load(Ordering::Relaxed),
            tpcc_run_read_only_commits: self.tpcc_run_read_only_commits.load(Ordering::Relaxed),
            tpcc_run_one_pc_commits: self.tpcc_run_one_pc_commits.load(Ordering::Relaxed),
            tpcc_run_two_pc_commits: self.tpcc_run_two_pc_commits.load(Ordering::Relaxed),
            tpcc_run_participant_total: self.tpcc_run_participant_total.load(Ordering::Relaxed),
            tpcc_run_apply_complete: self.tpcc_run_apply_complete.load(Ordering::Relaxed),
            tpcc_run_cleanups: self.tpcc_run_cleanups.load(Ordering::Relaxed),
            tpcc_run_rollbacks: self.tpcc_run_rollbacks.load(Ordering::Relaxed),
            tpcc_run_lock_wait_timeouts: self.tpcc_run_lock_wait_timeouts.load(Ordering::Relaxed),
            tpcc_run_deadlocks: self.tpcc_run_deadlocks.load(Ordering::Relaxed),
            tpcc_run_disconnects: self.tpcc_run_disconnects.load(Ordering::Relaxed),
            tpcc_run_undetermined: self.tpcc_run_undetermined.load(Ordering::Relaxed),
            invalid: self.invalid.load(Ordering::Relaxed),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TpccRunMetricProof {
    Catalog,
    Group,
    Locality,
    Apply,
    Cleanup,
}

impl TpccRunMetricProof {
    const fn label(self) -> &'static str {
        match self {
            Self::Catalog => "catalog",
            Self::Group => "group",
            Self::Locality => "locality",
            Self::Apply => "apply",
            Self::Cleanup => "cleanup",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TpccRunCommitProtocol {
    ReadOnly,
    OnePc,
    #[cfg(test)]
    TwoPc,
}

impl TpccRunCommitProtocol {
    const fn participant_label(self) -> &'static str {
        match self {
            Self::ReadOnly => "zero",
            Self::OnePc => "one",
            #[cfg(test)]
            Self::TwoPc => "multiple",
        }
    }

    const fn protocol_label(self) -> &'static str {
        match self {
            Self::ReadOnly => "read_only",
            Self::OnePc => "one_pc",
            #[cfg(test)]
            Self::TwoPc => "two_pc",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TpccRunMetricOutcome {
    Success,
    Invalid,
    ResourceLimit,
    Duplicate,
    LockWaitTimeout,
    Deadlock,
    FailedTransaction,
    Locality,
    Rollback,
    Disconnect,
    Undetermined,
    Shutdown,
}

impl TpccRunMetricOutcome {
    const fn label(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Invalid => "invalid",
            Self::ResourceLimit => "resource_limit",
            Self::Duplicate => "duplicate",
            Self::LockWaitTimeout => "lock_wait_timeout",
            Self::Deadlock => "deadlock",
            Self::FailedTransaction => "failed_transaction",
            Self::Locality => "locality",
            Self::Rollback => "rollback",
            Self::Disconnect => "disconnect",
            Self::Undetermined => "undetermined",
            Self::Shutdown => "shutdown",
        }
    }
}

make_static_metric! {
    pub label_enum EmbeddedSqlMetricPhase {
        listener,
        connection,
        authentication,
        prepare,
        close,
        execute,
        parse,
        bind,
        optimize,
        plan,
        begin,
        read,
        lock,
        point_read,
        write,
        commit,
        rollback,
        error,
        shutdown,
    }

    pub label_enum EmbeddedSqlMetricOutcome {
        success,
        disabled,
        rejected,
        invalid,
        configuration,
        authentication,
        malformed_protocol,
        parse,
        unsupported,
        invalid_parameter,
        invalid_session_state,
        resource_limit,
        local_transaction,
        undetermined,
        transport,
        shutdown,
        drained,
        cancelled,
    }

    pub struct EmbeddedSqlOperationCounterVec: IntCounter {
        "phase" => EmbeddedSqlMetricPhase,
        "outcome" => EmbeddedSqlMetricOutcome,
    }

    pub struct EmbeddedSqlDurationHistogramVec: Histogram {
        "phase" => EmbeddedSqlMetricPhase,
    }

    pub label_enum EmbeddedSqlTransactionState {
        idle,
        active,
        failed,
        committing,
        rolling_back,
        undetermined,
        closing,
        closed,
    }

    pub struct EmbeddedSqlTransactionStateCounterVec: IntCounter {
        "state" => EmbeddedSqlTransactionState,
    }

    pub label_enum EmbeddedSqlTpccPhase {
        catalog_startup,
        catalog_recovery,
        catalog_snapshot,
        ddl,
        insert,
        check,
        owner_decode,
        shutdown,
    }

    pub label_enum EmbeddedSqlTpccOutcome {
        success,
        rejected,
        invalid,
        conflict,
        resource_limit,
        deadline,
        undetermined,
        shutdown,
    }

    pub struct EmbeddedSqlTpccOperationCounterVec: IntCounter {
        "phase" => EmbeddedSqlTpccPhase,
        "outcome" => EmbeddedSqlTpccOutcome,
    }

    pub struct EmbeddedSqlTpccDurationHistogramVec: Histogram {
        "phase" => EmbeddedSqlTpccPhase,
    }

    pub label_enum EmbeddedSqlCatalogLifecycleState {
        starting,
        recovering,
        ready,
        transitioning,
        needs_restart_recovery,
        failed,
        shutting_down,
        stopped,
    }

    pub struct EmbeddedSqlCatalogLifecycleCounterVec: IntCounter {
        "state" => EmbeddedSqlCatalogLifecycleState,
    }

    pub label_enum EmbeddedSqlDdlPhase {
        request,
        prepare_membership,
        stage_catalog,
        commit_membership,
        publish_catalog,
        response,
    }

    pub struct EmbeddedSqlDdlCounterVec: IntCounter {
        "phase" => EmbeddedSqlDdlPhase,
        "outcome" => EmbeddedSqlTpccOutcome,
    }

    pub label_enum EmbeddedSqlMembershipOperation {
        get,
        prepare,
        commit,
        abort,
    }

    pub label_enum EmbeddedSqlMembershipOutcome {
        success,
        not_found,
        conflict,
        rejected,
        invalid,
        retryable,
        ambiguous,
        transport,
    }

    pub struct EmbeddedSqlMembershipCounterVec: IntCounter {
        "operation" => EmbeddedSqlMembershipOperation,
        "outcome" => EmbeddedSqlMembershipOutcome,
    }

    pub label_enum EmbeddedSqlTpccCheckPlan {
        check_01,
        check_02,
        check_03,
        check_04,
        check_05,
        check_06,
        check_07,
        check_08,
        check_09,
        check_10,
        check_11,
        check_12,
    }

    pub struct EmbeddedSqlTpccCheckCounterVec: IntCounter {
        "plan" => EmbeddedSqlTpccCheckPlan,
        "outcome" => EmbeddedSqlTpccOutcome,
    }
}

lazy_static! {
    pub static ref EMBEDDED_SQL_OPERATION_TOTAL_VEC: IntCounterVec = register_int_counter_vec!(
        "tikv_embedded_sql_operations_total",
        "Total embedded SQL operations by fixed phase and outcome.",
        &["phase", "outcome"]
    )
    .unwrap();
    pub static ref EMBEDDED_SQL_OPERATION_TOTAL: EmbeddedSqlOperationCounterVec =
        EmbeddedSqlOperationCounterVec::from(&EMBEDDED_SQL_OPERATION_TOTAL_VEC);
    pub static ref EMBEDDED_SQL_DURATION_SECONDS_VEC: HistogramVec = register_histogram_vec!(
        "tikv_embedded_sql_duration_seconds",
        "Embedded SQL operation latency by fixed phase.",
        &["phase"],
        exponential_buckets(0.000001, 2.0, 26).unwrap()
    )
    .unwrap();
    pub static ref EMBEDDED_SQL_DURATION_SECONDS: EmbeddedSqlDurationHistogramVec =
        EmbeddedSqlDurationHistogramVec::from(&EMBEDDED_SQL_DURATION_SECONDS_VEC);
    pub static ref EMBEDDED_SQL_ACTIVE_CONNECTIONS: IntGauge = register_int_gauge!(
        "tikv_embedded_sql_active_connections",
        "Current admitted embedded SQL connections."
    )
    .unwrap();
    pub static ref EMBEDDED_SQL_TRANSACTION_TRANSITIONS_TOTAL_VEC: IntCounterVec =
        register_int_counter_vec!(
            "tikv_embedded_sql_transaction_transitions_total",
            "Embedded SQL session transaction transitions by fixed destination state.",
            &["state"]
        )
        .unwrap();
    pub static ref EMBEDDED_SQL_TRANSACTION_TRANSITIONS_TOTAL: EmbeddedSqlTransactionStateCounterVec =
        EmbeddedSqlTransactionStateCounterVec::from(&EMBEDDED_SQL_TRANSACTION_TRANSITIONS_TOTAL_VEC);
    pub static ref EMBEDDED_SQL_TPCC_OPERATIONS_TOTAL_VEC: IntCounterVec =
        register_int_counter_vec!(
            "tikv_embedded_sql_tpcc_operations_total",
            "Total U6 operations by fixed phase and outcome.",
            &["phase", "outcome"]
        )
        .unwrap();
    pub static ref EMBEDDED_SQL_TPCC_OPERATIONS_TOTAL: EmbeddedSqlTpccOperationCounterVec =
        EmbeddedSqlTpccOperationCounterVec::from(&EMBEDDED_SQL_TPCC_OPERATIONS_TOTAL_VEC);
    pub static ref EMBEDDED_SQL_TPCC_DURATION_SECONDS_VEC: HistogramVec = register_histogram_vec!(
        "tikv_embedded_sql_tpcc_duration_seconds",
        "U6 operation latency by fixed phase.",
        &["phase"],
        exponential_buckets(0.000001, 2.0, 30).unwrap()
    )
    .unwrap();
    pub static ref EMBEDDED_SQL_TPCC_DURATION_SECONDS: EmbeddedSqlTpccDurationHistogramVec =
        EmbeddedSqlTpccDurationHistogramVec::from(&EMBEDDED_SQL_TPCC_DURATION_SECONDS_VEC);
    pub static ref EMBEDDED_SQL_CATALOG_LIFECYCLE_TOTAL_VEC: IntCounterVec =
        register_int_counter_vec!(
            "tikv_embedded_sql_catalog_lifecycle_transitions_total",
            "U6 catalog lifecycle transitions by fixed destination state.",
            &["state"]
        )
        .unwrap();
    pub static ref EMBEDDED_SQL_CATALOG_LIFECYCLE_TOTAL: EmbeddedSqlCatalogLifecycleCounterVec =
        EmbeddedSqlCatalogLifecycleCounterVec::from(&EMBEDDED_SQL_CATALOG_LIFECYCLE_TOTAL_VEC);
    pub static ref EMBEDDED_SQL_DDL_OPERATIONS_TOTAL_VEC: IntCounterVec =
        register_int_counter_vec!(
            "tikv_embedded_sql_ddl_operations_total",
            "U6 DDL operations by fixed phase and outcome.",
            &["phase", "outcome"]
        )
        .unwrap();
    pub static ref EMBEDDED_SQL_DDL_OPERATIONS_TOTAL: EmbeddedSqlDdlCounterVec =
        EmbeddedSqlDdlCounterVec::from(&EMBEDDED_SQL_DDL_OPERATIONS_TOTAL_VEC);
    pub static ref EMBEDDED_SQL_MEMBERSHIP_CALLS_TOTAL_VEC: IntCounterVec =
        register_int_counter_vec!(
            "tikv_embedded_sql_membership_calls_total",
            "U6 membership adapter calls by fixed operation and outcome.",
            &["operation", "outcome"]
        )
        .unwrap();
    pub static ref EMBEDDED_SQL_MEMBERSHIP_CALLS_TOTAL: EmbeddedSqlMembershipCounterVec =
        EmbeddedSqlMembershipCounterVec::from(&EMBEDDED_SQL_MEMBERSHIP_CALLS_TOTAL_VEC);
    pub static ref EMBEDDED_SQL_TPCC_CHECKS_TOTAL_VEC: IntCounterVec = register_int_counter_vec!(
        "tikv_embedded_sql_tpcc_checks_total",
        "U6 check executions by fixed plan and outcome.",
        &["plan", "outcome"]
    )
    .unwrap();
    pub static ref EMBEDDED_SQL_TPCC_CHECKS_TOTAL: EmbeddedSqlTpccCheckCounterVec =
        EmbeddedSqlTpccCheckCounterVec::from(&EMBEDDED_SQL_TPCC_CHECKS_TOTAL_VEC);
    pub static ref EMBEDDED_SQL_DDL_QUEUED: IntGauge = register_int_gauge!(
        "tikv_embedded_sql_ddl_queued",
        "Current validated U6 DDL requests waiting for the sole worker."
    )
    .unwrap();
    pub static ref EMBEDDED_SQL_DDL_ACTIVE: IntGauge = register_int_gauge!(
        "tikv_embedded_sql_ddl_active",
        "Current U6 DDL jobs owned by the sole worker."
    )
    .unwrap();
    pub static ref EMBEDDED_SQL_TPCC_RUN_TRANSACTIONS_TOTAL_VEC: IntCounterVec =
        register_int_counter_vec!(
            "tikv_embedded_sql_tpcc_run_transactions_total",
            "Terminal TPCC run transactions by fixed transaction type and outcome.",
            &["transaction", "outcome"]
        )
        .unwrap();
    pub static ref EMBEDDED_SQL_TPCC_RUN_STATEMENTS_TOTAL_VEC: IntCounterVec =
        register_int_counter_vec!(
            "tikv_embedded_sql_tpcc_run_statements_total",
            "TPCC run statements by fixed transaction, statement, and outcome.",
            &["transaction", "statement", "outcome"]
        )
        .unwrap();
    pub static ref EMBEDDED_SQL_TPCC_RUN_PLANS_TOTAL_VEC: IntCounterVec =
        register_int_counter_vec!(
            "tikv_embedded_sql_tpcc_run_plans_total",
            "TPCC run local-plan executions by fixed plan class and outcome.",
            &["plan", "outcome"]
        )
        .unwrap();
    pub static ref EMBEDDED_SQL_TPCC_RUN_ACCESSES_TOTAL_VEC: IntCounterVec =
        register_int_counter_vec!(
            "tikv_embedded_sql_tpcc_run_accesses_total",
            "TPCC run plan accesses by fixed local operator class and outcome.",
            &["access", "outcome"]
        )
        .unwrap();
    pub static ref EMBEDDED_SQL_TPCC_RUN_LOCKS_TOTAL_VEC: IntCounterVec =
        register_int_counter_vec!(
            "tikv_embedded_sql_tpcc_run_locks_total",
            "TPCC run statement lock policies by fixed class and outcome.",
            &["lock", "outcome"]
        )
        .unwrap();
    pub static ref EMBEDDED_SQL_TPCC_RUN_MUTATIONS_TOTAL_VEC: IntCounterVec =
        register_int_counter_vec!(
            "tikv_embedded_sql_tpcc_run_mutations_total",
            "TPCC run statement mutation policies by fixed class and outcome.",
            &["mutation", "outcome"]
        )
        .unwrap();
    pub static ref EMBEDDED_SQL_TPCC_RUN_PROOFS_TOTAL_VEC: IntCounterVec =
        register_int_counter_vec!(
            "tikv_embedded_sql_tpcc_run_proofs_total",
            "TPCC run catalog, locality, apply, and cleanup proofs by fixed class and outcome.",
            &["proof", "outcome"]
        )
        .unwrap();
    pub static ref EMBEDDED_SQL_TPCC_RUN_COMMITS_TOTAL_VEC: IntCounterVec =
        register_int_counter_vec!(
            "tikv_embedded_sql_tpcc_run_commits_total",
            "TPCC run commits by fixed participant, protocol, and outcome class.",
            &["participant", "protocol", "outcome"]
        )
        .unwrap();
}

pub(crate) fn record_tpcc_run_statement(
    evidence: &EvidenceRecorder,
    id: TpccRunStatementId,
    operators: &[LocalAccessOperator],
    lock: LockPolicy,
    mutation: MutationPolicy,
    error: Option<&Error>,
) {
    let outcome = tpcc_run_metric_outcome(error);
    let outcome_label = outcome.label();
    EMBEDDED_SQL_TPCC_RUN_STATEMENTS_TOTAL_VEC
        .with_label_values(&[
            transaction_label(id.transaction()),
            id.label(),
            outcome_label,
        ])
        .inc();
    EMBEDDED_SQL_TPCC_RUN_PLANS_TOTAL_VEC
        .with_label_values(&["local", outcome_label])
        .inc();
    for operator in operators {
        EMBEDDED_SQL_TPCC_RUN_ACCESSES_TOTAL_VEC
            .with_label_values(&[access_label(*operator), outcome_label])
            .inc();
    }
    EMBEDDED_SQL_TPCC_RUN_LOCKS_TOTAL_VEC
        .with_label_values(&[lock_label(lock), outcome_label])
        .inc();
    EMBEDDED_SQL_TPCC_RUN_MUTATIONS_TOTAL_VEC
        .with_label_values(&[mutation_label(mutation), outcome_label])
        .inc();
    evidence.record_tpcc_run_statement(outcome);
}

pub(crate) fn record_tpcc_run_proof(proof: TpccRunMetricProof, error: Option<&Error>) {
    EMBEDDED_SQL_TPCC_RUN_PROOFS_TOTAL_VEC
        .with_label_values(&[proof.label(), tpcc_run_metric_outcome(error).label()])
        .inc();
}

pub(crate) fn record_tpcc_run_commit(
    evidence: &EvidenceRecorder,
    transaction: TransactionClass,
    protocol: TpccRunCommitProtocol,
) {
    let outcome = TpccRunMetricOutcome::Success;
    record_tpcc_run_transaction_metric(transaction, outcome);
    EMBEDDED_SQL_TPCC_RUN_COMMITS_TOTAL_VEC
        .with_label_values(&[
            protocol.participant_label(),
            protocol.protocol_label(),
            outcome.label(),
        ])
        .inc();
    if matches!(protocol, TpccRunCommitProtocol::OnePc) {
        record_tpcc_run_proof(TpccRunMetricProof::Apply, None);
    }
    evidence.record_tpcc_run_commit(protocol);
}

pub(crate) fn record_tpcc_run_terminal_error(
    evidence: &EvidenceRecorder,
    transaction: TransactionClass,
    error: &Error,
) {
    let outcome = tpcc_run_metric_outcome(Some(error));
    record_tpcc_run_transaction_metric(transaction, outcome);
    evidence.record_tpcc_run_terminal_error(outcome);
}

pub(crate) fn record_tpcc_run_invalid_terminal(
    evidence: &EvidenceRecorder,
    transaction: TransactionClass,
) {
    record_tpcc_run_transaction_metric(transaction, TpccRunMetricOutcome::Invalid);
    evidence.record_tpcc_run_terminal_error(TpccRunMetricOutcome::Invalid);
}

pub(crate) fn record_tpcc_run_cleanup(
    evidence: &EvidenceRecorder,
    transaction: TransactionClass,
    disconnect: bool,
    result: &std::result::Result<(), Error>,
) {
    match result {
        Ok(()) => {
            let outcome = if disconnect {
                TpccRunMetricOutcome::Disconnect
            } else {
                TpccRunMetricOutcome::Rollback
            };
            record_tpcc_run_transaction_metric(transaction, outcome);
            record_tpcc_run_proof(TpccRunMetricProof::Cleanup, None);
            evidence.record_tpcc_run_cleanup(disconnect);
        }
        Err(error) => {
            let outcome = tpcc_run_metric_outcome(Some(error));
            record_tpcc_run_transaction_metric(transaction, outcome);
            record_tpcc_run_proof(TpccRunMetricProof::Cleanup, Some(error));
            evidence.record_tpcc_run_failed_cleanup(disconnect, outcome);
        }
    }
}

pub(crate) fn record_tpcc_run_disconnect(
    evidence: &EvidenceRecorder,
    transaction: TransactionClass,
) {
    record_tpcc_run_transaction_metric(transaction, TpccRunMetricOutcome::Disconnect);
    evidence.record_tpcc_run_disconnect();
}

fn record_tpcc_run_transaction_metric(
    transaction: TransactionClass,
    outcome: TpccRunMetricOutcome,
) {
    EMBEDDED_SQL_TPCC_RUN_TRANSACTIONS_TOTAL_VEC
        .with_label_values(&[transaction_label(transaction), outcome.label()])
        .inc();
}

fn tpcc_run_metric_outcome(error: Option<&Error>) -> TpccRunMetricOutcome {
    let Some(error) = error else {
        return TpccRunMetricOutcome::Success;
    };
    if error.class() == ErrorClass::Undetermined {
        return TpccRunMetricOutcome::Undetermined;
    }
    match error {
        Error::LockWaitTimeout { .. } => TpccRunMetricOutcome::LockWaitTimeout,
        Error::Deadlock { .. } => TpccRunMetricOutcome::Deadlock,
        Error::Row {
            kind: RowErrorKind::Duplicate,
        } => TpccRunMetricOutcome::Duplicate,
        Error::InvalidInput {
            class: ErrorClass::InvalidSessionState,
        } => TpccRunMetricOutcome::FailedTransaction,
        Error::InvalidInput {
            class: ErrorClass::ResourceLimit,
        }
        | Error::Unsupported {
            class: ErrorClass::ResourceLimit,
        } => TpccRunMetricOutcome::ResourceLimit,
        Error::LocalTransaction { source } if local_transaction_error_is_locality(source) => {
            TpccRunMetricOutcome::Locality
        }
        Error::ShuttingDown => TpccRunMetricOutcome::Shutdown,
        Error::InvalidConfiguration { .. }
        | Error::Unsupported { .. }
        | Error::InvalidInput { .. }
        | Error::LocalTransaction { .. }
        | Error::LocalTransactionInvariant
        | Error::RuntimeInvariant
        | Error::Transport { .. }
        | Error::Catalog { .. }
        | Error::Ddl { .. }
        | Error::Row { .. }
        | Error::Check { .. }
        | Error::Recovery { .. } => TpccRunMetricOutcome::Invalid,
    }
}

fn local_transaction_error_is_locality(error: &crate::storage::local_txn::Error) -> bool {
    matches!(
        error,
        crate::storage::local_txn::Error::Registry { .. }
            | crate::storage::local_txn::Error::RegionUnavailable
            | crate::storage::local_txn::Error::NotLocalLeader
            | crate::storage::local_txn::Error::StalePin { .. }
            | crate::storage::local_txn::Error::KeyOutsideRegion
            | crate::storage::local_txn::Error::InvalidRange
    )
}

const fn transaction_label(transaction: TransactionClass) -> &'static str {
    match transaction {
        TransactionClass::NewOrder => "new_order",
        TransactionClass::Payment => "payment",
        TransactionClass::OrderStatus => "order_status",
        TransactionClass::Delivery => "delivery",
        TransactionClass::StockLevel => "stock_level",
    }
}

const fn access_label(access: LocalAccessOperator) -> &'static str {
    match access {
        LocalAccessOperator::PrimaryPointGet => "primary_point_get",
        LocalAccessOperator::PrimaryPointLockCurrentValue => "primary_point_lock_current_value",
        LocalAccessOperator::PrimaryPrefixScan => "primary_prefix_scan",
        LocalAccessOperator::PrimaryBatchGet => "primary_batch_get",
        LocalAccessOperator::PrimaryBatchLockCurrentValue => "primary_batch_lock_current_value",
        LocalAccessOperator::SecondaryIndexPrefixScan => "secondary_index_prefix_scan",
        LocalAccessOperator::RowLookup => "row_lookup",
        LocalAccessOperator::LocalPointJoin => "local_point_join",
        LocalAccessOperator::LocalBatchJoin => "local_batch_join",
        LocalAccessOperator::StreamingCount => "streaming_count",
        LocalAccessOperator::StreamingDistinct => "streaming_distinct",
        LocalAccessOperator::StreamingSum => "streaming_sum",
        LocalAccessOperator::CurrentValueFromObligation => "current_value_from_obligation",
    }
}

const fn lock_label(lock: LockPolicy) -> &'static str {
    match lock {
        LockPolicy::None => "none",
        LockPolicy::AcquireCurrentValue { .. } => "acquire_current_value",
        LockPolicy::RequireExistingCurrentValue { .. } => "require_existing_current_value",
        LockPolicy::AcquireNotExists { .. } => "acquire_not_exists",
    }
}

const fn mutation_label(mutation: MutationPolicy) -> &'static str {
    match mutation {
        MutationPolicy::None => "none",
        MutationPolicy::Insert { .. } => "insert",
        MutationPolicy::Put { .. } => "put",
        MutationPolicy::Delete { .. } => "delete",
    }
}

pub(super) fn record_membership_call(
    operation: MembershipCallOperation,
    outcome: MembershipCallOutcome,
) {
    let operation = match operation {
        MembershipCallOperation::Get => &EMBEDDED_SQL_MEMBERSHIP_CALLS_TOTAL.get,
        MembershipCallOperation::Prepare => &EMBEDDED_SQL_MEMBERSHIP_CALLS_TOTAL.prepare,
        MembershipCallOperation::Commit => &EMBEDDED_SQL_MEMBERSHIP_CALLS_TOTAL.commit,
        MembershipCallOperation::Abort => &EMBEDDED_SQL_MEMBERSHIP_CALLS_TOTAL.abort,
    };
    match outcome {
        MembershipCallOutcome::Success => &operation.success,
        MembershipCallOutcome::NotFound => &operation.not_found,
        MembershipCallOutcome::Conflict => &operation.conflict,
        MembershipCallOutcome::Rejected => &operation.rejected,
        MembershipCallOutcome::Invalid => &operation.invalid,
        MembershipCallOutcome::Retryable => &operation.retryable,
        MembershipCallOutcome::Ambiguous => &operation.ambiguous,
        MembershipCallOutcome::Transport => &operation.transport,
    }
    .inc();
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeSet, sync::atomic::Ordering};

    use prometheus::core::Collector;

    use super::*;

    #[test]
    fn embedded_sql_metrics_use_only_fixed_bounded_labels() {
        let descriptors = [
            (
                EMBEDDED_SQL_OPERATION_TOTAL_VEC.desc(),
                vec!["phase", "outcome"],
            ),
            (EMBEDDED_SQL_DURATION_SECONDS_VEC.desc(), vec!["phase"]),
            (
                EMBEDDED_SQL_TRANSACTION_TRANSITIONS_TOTAL_VEC.desc(),
                vec!["state"],
            ),
            (
                EMBEDDED_SQL_TPCC_OPERATIONS_TOTAL_VEC.desc(),
                vec!["phase", "outcome"],
            ),
            (EMBEDDED_SQL_TPCC_DURATION_SECONDS_VEC.desc(), vec!["phase"]),
            (
                EMBEDDED_SQL_CATALOG_LIFECYCLE_TOTAL_VEC.desc(),
                vec!["state"],
            ),
            (
                EMBEDDED_SQL_DDL_OPERATIONS_TOTAL_VEC.desc(),
                vec!["phase", "outcome"],
            ),
            (
                EMBEDDED_SQL_MEMBERSHIP_CALLS_TOTAL_VEC.desc(),
                vec!["operation", "outcome"],
            ),
            (
                EMBEDDED_SQL_TPCC_CHECKS_TOTAL_VEC.desc(),
                vec!["plan", "outcome"],
            ),
            (
                EMBEDDED_SQL_TPCC_RUN_TRANSACTIONS_TOTAL_VEC.desc(),
                vec!["transaction", "outcome"],
            ),
            (
                EMBEDDED_SQL_TPCC_RUN_STATEMENTS_TOTAL_VEC.desc(),
                vec!["transaction", "statement", "outcome"],
            ),
            (
                EMBEDDED_SQL_TPCC_RUN_PLANS_TOTAL_VEC.desc(),
                vec!["plan", "outcome"],
            ),
            (
                EMBEDDED_SQL_TPCC_RUN_ACCESSES_TOTAL_VEC.desc(),
                vec!["access", "outcome"],
            ),
            (
                EMBEDDED_SQL_TPCC_RUN_LOCKS_TOTAL_VEC.desc(),
                vec!["lock", "outcome"],
            ),
            (
                EMBEDDED_SQL_TPCC_RUN_MUTATIONS_TOTAL_VEC.desc(),
                vec!["mutation", "outcome"],
            ),
            (
                EMBEDDED_SQL_TPCC_RUN_PROOFS_TOTAL_VEC.desc(),
                vec!["proof", "outcome"],
            ),
            (
                EMBEDDED_SQL_TPCC_RUN_COMMITS_TOTAL_VEC.desc(),
                vec!["participant", "protocol", "outcome"],
            ),
        ];

        for (descriptors, expected_labels) in descriptors {
            assert_eq!(descriptors.len(), 1);
            assert_eq!(descriptors[0].variable_labels, expected_labels);
        }
    }

    #[test]
    fn evidence_recorder_retains_only_fixed_counters() {
        let evidence = EvidenceRecorder::new();
        evidence.connection_accepted();
        evidence.statement_prepared();
        evidence.prepared_execution();
        evidence.execution_succeeded(EvidenceOperation::PointRead);
        evidence.execution_succeeded(EvidenceOperation::Other);
        evidence.error(ErrorClass::Parse);
        evidence.connection_completed();

        assert_eq!(
            evidence.snapshot(),
            EvidenceSnapshot {
                accepted_connections: 1,
                completed_connections: 1,
                prepared_statements: 1,
                prepared_executions: 1,
                point_reads: 1,
                errors: 1,
                ..EvidenceSnapshot::default()
            }
        );
    }

    #[test]
    fn tpcc_metrics_have_only_fixed_enum_dimensions() {
        let operations_before = EMBEDDED_SQL_TPCC_OPERATIONS_TOTAL
            .catalog_recovery
            .success
            .get();
        let lifecycle_before = EMBEDDED_SQL_CATALOG_LIFECYCLE_TOTAL
            .needs_restart_recovery
            .get();
        let ddl_before = EMBEDDED_SQL_DDL_OPERATIONS_TOTAL
            .stage_catalog
            .undetermined
            .get();
        let check_before = EMBEDDED_SQL_TPCC_CHECKS_TOTAL.check_12.success.get();

        EMBEDDED_SQL_TPCC_OPERATIONS_TOTAL
            .catalog_recovery
            .success
            .inc();
        EMBEDDED_SQL_CATALOG_LIFECYCLE_TOTAL
            .needs_restart_recovery
            .inc();
        EMBEDDED_SQL_DDL_OPERATIONS_TOTAL
            .stage_catalog
            .undetermined
            .inc();
        EMBEDDED_SQL_TPCC_CHECKS_TOTAL.check_12.success.inc();

        assert_eq!(
            EMBEDDED_SQL_TPCC_OPERATIONS_TOTAL
                .catalog_recovery
                .success
                .get(),
            operations_before + 1
        );
        assert_eq!(
            EMBEDDED_SQL_CATALOG_LIFECYCLE_TOTAL
                .needs_restart_recovery
                .get(),
            lifecycle_before + 1
        );
        assert_eq!(
            EMBEDDED_SQL_DDL_OPERATIONS_TOTAL
                .stage_catalog
                .undetermined
                .get(),
            ddl_before + 1
        );
        assert_eq!(
            EMBEDDED_SQL_TPCC_CHECKS_TOTAL.check_12.success.get(),
            check_before + 1
        );
    }

    #[test]
    fn tpcc_run_statement_metric_labels_cover_the_exact_63_templates() {
        let labels: Vec<_> = TpccRunStatementId::concrete_ids()
            .map(TpccRunStatementId::label)
            .collect();
        assert_eq!(
            labels,
            vec![
                "NO-01", "NO-02", "NO-03", "NO-04", "NO-05", "NO-06-5", "NO-06-6", "NO-06-7",
                "NO-06-8", "NO-06-9", "NO-06-10", "NO-06-11", "NO-06-12", "NO-06-13", "NO-06-14",
                "NO-06-15", "NO-07-5", "NO-07-6", "NO-07-7", "NO-07-8", "NO-07-9", "NO-07-10",
                "NO-07-11", "NO-07-12", "NO-07-13", "NO-07-14", "NO-07-15", "NO-08", "NO-09-5",
                "NO-09-6", "NO-09-7", "NO-09-8", "NO-09-9", "NO-09-10", "NO-09-11", "NO-09-12",
                "NO-09-13", "NO-09-14", "NO-09-15", "PA-01", "PA-02", "PA-03", "PA-04", "PA-05",
                "PA-06", "PA-07", "PA-08", "PA-09", "PA-10", "OS-01", "OS-02", "OS-03", "OS-04",
                "OS-05", "DE-01", "DE-02", "DE-03", "DE-04", "DE-05", "DE-06", "DE-07", "SL-01",
                "SL-02",
            ]
        );
        assert_eq!(labels.iter().copied().collect::<BTreeSet<_>>().len(), 63);
    }

    #[test]
    fn tpcc_run_metric_domains_are_fixed_and_complete() {
        assert_eq!(
            [
                TransactionClass::NewOrder,
                TransactionClass::Payment,
                TransactionClass::OrderStatus,
                TransactionClass::Delivery,
                TransactionClass::StockLevel,
            ]
            .map(transaction_label),
            [
                "new_order",
                "payment",
                "order_status",
                "delivery",
                "stock_level",
            ]
        );
        assert_eq!(
            [
                LocalAccessOperator::PrimaryPointGet,
                LocalAccessOperator::PrimaryPointLockCurrentValue,
                LocalAccessOperator::PrimaryPrefixScan,
                LocalAccessOperator::PrimaryBatchGet,
                LocalAccessOperator::PrimaryBatchLockCurrentValue,
                LocalAccessOperator::SecondaryIndexPrefixScan,
                LocalAccessOperator::RowLookup,
                LocalAccessOperator::LocalPointJoin,
                LocalAccessOperator::LocalBatchJoin,
                LocalAccessOperator::StreamingCount,
                LocalAccessOperator::StreamingDistinct,
                LocalAccessOperator::StreamingSum,
                LocalAccessOperator::CurrentValueFromObligation,
            ]
            .map(access_label),
            [
                "primary_point_get",
                "primary_point_lock_current_value",
                "primary_prefix_scan",
                "primary_batch_get",
                "primary_batch_lock_current_value",
                "secondary_index_prefix_scan",
                "row_lookup",
                "local_point_join",
                "local_batch_join",
                "streaming_count",
                "streaming_distinct",
                "streaming_sum",
                "current_value_from_obligation",
            ]
        );
        assert_eq!(
            [
                LockPolicy::None,
                LockPolicy::AcquireCurrentValue { maximum_keys: 1 },
                LockPolicy::RequireExistingCurrentValue { maximum_keys: 1 },
                LockPolicy::AcquireNotExists { maximum_keys: 1 },
            ]
            .map(lock_label),
            [
                "none",
                "acquire_current_value",
                "require_existing_current_value",
                "acquire_not_exists",
            ]
        );
        assert_eq!(
            [
                MutationPolicy::None,
                MutationPolicy::Insert {
                    maximum_rows: 1,
                    maximum_secondary_indexes: 1,
                },
                MutationPolicy::Put { maximum_rows: 1 },
                MutationPolicy::Delete { maximum_rows: 1 },
            ]
            .map(mutation_label),
            ["none", "insert", "put", "delete"]
        );
        assert_eq!(
            [
                TpccRunMetricProof::Catalog,
                TpccRunMetricProof::Group,
                TpccRunMetricProof::Locality,
                TpccRunMetricProof::Apply,
                TpccRunMetricProof::Cleanup,
            ]
            .map(TpccRunMetricProof::label),
            ["catalog", "group", "locality", "apply", "cleanup"]
        );
        assert_eq!(
            [
                TpccRunMetricOutcome::Success,
                TpccRunMetricOutcome::Invalid,
                TpccRunMetricOutcome::ResourceLimit,
                TpccRunMetricOutcome::Duplicate,
                TpccRunMetricOutcome::LockWaitTimeout,
                TpccRunMetricOutcome::Deadlock,
                TpccRunMetricOutcome::FailedTransaction,
                TpccRunMetricOutcome::Locality,
                TpccRunMetricOutcome::Rollback,
                TpccRunMetricOutcome::Disconnect,
                TpccRunMetricOutcome::Undetermined,
                TpccRunMetricOutcome::Shutdown,
            ]
            .map(TpccRunMetricOutcome::label),
            [
                "success",
                "invalid",
                "resource_limit",
                "duplicate",
                "lock_wait_timeout",
                "deadlock",
                "failed_transaction",
                "locality",
                "rollback",
                "disconnect",
                "undetermined",
                "shutdown",
            ]
        );
        assert_eq!(
            [
                TpccRunCommitProtocol::ReadOnly,
                TpccRunCommitProtocol::OnePc,
                TpccRunCommitProtocol::TwoPc,
            ]
            .map(|protocol| (protocol.participant_label(), protocol.protocol_label())),
            [
                ("zero", "read_only"),
                ("one", "one_pc"),
                ("multiple", "two_pc"),
            ]
        );
    }

    #[test]
    fn tpcc_run_evidence_correlates_commit_cleanup_and_failure_outcomes() {
        let evidence = EvidenceRecorder::new();
        record_tpcc_run_commit(
            &evidence,
            TransactionClass::OrderStatus,
            TpccRunCommitProtocol::ReadOnly,
        );
        record_tpcc_run_commit(
            &evidence,
            TransactionClass::NewOrder,
            TpccRunCommitProtocol::OnePc,
        );
        record_tpcc_run_cleanup(&evidence, TransactionClass::Payment, false, &Ok(()));
        record_tpcc_run_cleanup(
            &evidence,
            TransactionClass::Delivery,
            true,
            &Err(Error::LocalTransaction {
                source: Box::new(crate::storage::local_txn::Error::Undetermined),
            }),
        );

        assert_eq!(
            evidence.snapshot(),
            EvidenceSnapshot {
                tpcc_run_transactions: 4,
                tpcc_run_read_only_commits: 1,
                tpcc_run_one_pc_commits: 1,
                tpcc_run_participant_total: 1,
                tpcc_run_apply_complete: 1,
                tpcc_run_cleanups: 1,
                tpcc_run_rollbacks: 1,
                tpcc_run_disconnects: 1,
                tpcc_run_undetermined: 1,
                ..EvidenceSnapshot::default()
            }
        );
    }

    #[test]
    fn tpcc_run_statement_failures_do_not_invent_terminal_transactions() {
        let evidence = EvidenceRecorder::new();
        let timeout = Error::LockWaitTimeout {
            source: Box::new(crate::storage::local_txn::Error::ShuttingDown),
        };
        let deadlock = Error::Deadlock {
            source: Box::new(crate::storage::local_txn::Error::ShuttingDown),
        };
        let id = TpccRunStatementId::PaymentSelectCustomerForUpdate;
        let descriptor = id.descriptor();
        record_tpcc_run_statement(
            &evidence,
            id,
            descriptor.local_access,
            descriptor.lock,
            descriptor.mutation,
            Some(&timeout),
        );
        record_tpcc_run_statement(
            &evidence,
            id,
            descriptor.local_access,
            descriptor.lock,
            descriptor.mutation,
            Some(&deadlock),
        );

        assert_eq!(
            evidence.snapshot(),
            EvidenceSnapshot {
                tpcc_run_statements: 2,
                tpcc_run_lock_wait_timeouts: 1,
                tpcc_run_deadlocks: 1,
                ..EvidenceSnapshot::default()
            }
        );
    }

    #[test]
    fn evidence_saturates_invalid_and_new_recorders_start_independently() {
        let evidence = EvidenceRecorder::new();
        evidence
            .tpcc_run_participant_total
            .store(u64::MAX, Ordering::Relaxed);
        evidence.record_tpcc_run_commit(TpccRunCommitProtocol::OnePc);

        let saturated = evidence.snapshot();
        assert_eq!(saturated.tpcc_run_participant_total, u64::MAX);
        assert!(saturated.invalid);
        assert_eq!(
            EvidenceRecorder::new().snapshot(),
            EvidenceSnapshot::default()
        );
        assert_eq!(evidence.snapshot(), saturated);
    }

    #[test]
    fn tpcc_run_metric_dimensions_and_values_are_identity_free() {
        let mut labels = vec![
            "transaction",
            "statement",
            "outcome",
            "plan",
            "access",
            "lock",
            "mutation",
            "proof",
            "participant",
            "protocol",
        ];
        labels.extend(TpccRunStatementId::concrete_ids().map(TpccRunStatementId::label));
        labels.extend(
            [
                TransactionClass::NewOrder,
                TransactionClass::Payment,
                TransactionClass::OrderStatus,
                TransactionClass::Delivery,
                TransactionClass::StockLevel,
            ]
            .map(transaction_label),
        );

        for label in labels {
            let lowercase = label.to_ascii_lowercase();
            for forbidden in [
                "select ",
                "insert ",
                "warehouse_id",
                "region_id",
                "group_id",
                "transaction_id",
                "start_ts",
                "key=",
                "value=",
                "token",
                "password",
            ] {
                assert!(
                    !lowercase.contains(forbidden),
                    "unsafe metric label {}",
                    label
                );
            }
        }
    }
}
