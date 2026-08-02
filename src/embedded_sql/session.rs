// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{HashMap, hash_map::Entry},
    mem,
    num::NonZeroU32,
    sync::Arc,
    time::{Duration, Instant},
};

use super::{
    catalog::snapshot::CatalogSnapshot,
    config::Config,
    error::{Error, Result},
    executor::{CommitEvidence, ExecutionTransaction, Executor, ParameterValue, QueryResult},
    metrics::{
        EMBEDDED_SQL_DURATION_SECONDS, EMBEDDED_SQL_OPERATION_TOTAL, EvidenceOperation,
        EvidenceRecorder, TpccRunCommitProtocol, record_tpcc_run_cleanup, record_tpcc_run_commit,
        record_tpcc_run_disconnect, record_tpcc_run_invalid_terminal, record_tpcc_run_statement,
        record_tpcc_run_terminal_error,
    },
    plan::{PhysicalPlan, PreparedTemplate, SessionInitialization},
    sysbench::{execution::SysbenchTransaction, schema::SYSBENCH_DATABASE_NAME},
    tpcc::{
        run::{
            coordinator::{CommitExpectation, TpccRunTransaction},
            plan::LocalTpccPlan,
        },
        schema::{TPCC_DATABASE_NAME, ValidatedDdl},
    },
    types::{CatalogErrorKind, ErrorClass},
};
use crate::storage::local_txn::TransactionMode;

pub(crate) type StatementId = NonZeroU32;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TransactionState {
    Idle,
    Active,
    Failed,
    Committing,
    RollingBack,
    Undetermined,
    Closing,
    Closed,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum CurrentDatabase {
    #[default]
    None,
    Fixture,
    Tpcc,
    Sysbench,
}

impl CurrentDatabase {
    fn name(self) -> Option<&'static str> {
        match self {
            Self::None => None,
            Self::Fixture => Some(super::plan::FIXTURE_DATABASE_NAME),
            Self::Tpcc => Some(TPCC_DATABASE_NAME),
            Self::Sysbench => Some(SYSBENCH_DATABASE_NAME),
        }
    }
}

enum Transaction {
    Idle,
    Active {
        transaction: Box<dyn ExecutionTransaction>,
        tpcc: Option<TpccRunTransaction>,
        sysbench: Option<SysbenchTransaction>,
        failed: bool,
    },
    Committing,
    RollingBack,
    Undetermined,
    Closing,
    Closed,
}

pub(crate) struct Session {
    executor: Arc<Executor>,
    prepared: HashMap<StatementId, PreparedTemplate>,
    next_statement_id: Option<StatementId>,
    max_prepared_statements: usize,
    transaction: Transaction,
    autocommit: bool,
    current_database: CurrentDatabase,
    routing_value: Option<u64>,
    tpcc_run_enabled: bool,
    evidence: Arc<EvidenceRecorder>,
}

impl Drop for Session {
    fn drop(&mut self) {
        self.prepared.clear();
        if let Transaction::Active {
            transaction, tpcc, ..
        } = mem::replace(&mut self.transaction, Transaction::Closed)
        {
            if let Some(transaction_class) = tpcc
                .as_ref()
                .and_then(TpccRunTransaction::transaction_class)
            {
                record_tpcc_run_disconnect(&self.evidence, transaction_class);
            }
            // U4 Drop is the bounded fallback when listener deadline
            // cancellation prevents the asynchronous close path from running.
            drop(transaction);
        }
    }
}

impl Session {
    pub(crate) fn new(
        executor: Arc<Executor>,
        config: &Config,
        evidence: Arc<EvidenceRecorder>,
    ) -> Self {
        Self {
            executor,
            prepared: HashMap::with_capacity(config.max_prepared_statements),
            next_statement_id: NonZeroU32::new(1),
            max_prepared_statements: config.max_prepared_statements,
            transaction: Transaction::Idle,
            autocommit: true,
            current_database: CurrentDatabase::None,
            routing_value: None,
            tpcc_run_enabled: config.tpcc.enabled,
            evidence,
        }
    }

    pub(crate) fn state(&self) -> TransactionState {
        match &self.transaction {
            Transaction::Idle => TransactionState::Idle,
            Transaction::Active { failed: false, .. } => TransactionState::Active,
            Transaction::Active { failed: true, .. } => TransactionState::Failed,
            Transaction::Committing => TransactionState::Committing,
            Transaction::RollingBack => TransactionState::RollingBack,
            Transaction::Undetermined => TransactionState::Undetermined,
            Transaction::Closing => TransactionState::Closing,
            Transaction::Closed => TransactionState::Closed,
        }
    }

    pub(crate) fn autocommit(&self) -> bool {
        self.autocommit
    }

    #[cfg(test)]
    pub(crate) fn fixture_database_selected(&self) -> bool {
        self.current_database == CurrentDatabase::Fixture
    }

    #[cfg(test)]
    pub(crate) fn current_database(&self) -> CurrentDatabase {
        self.current_database
    }

    #[cfg(test)]
    pub(crate) fn prepared_statement_count(&self) -> usize {
        self.prepared.len()
    }

    #[cfg(test)]
    fn evidence(&self) -> super::types::EvidenceSnapshot {
        self.evidence.snapshot()
    }

    pub(crate) fn prepare(&mut self, sql: &str, config: &Config) -> Result<StatementId> {
        let started = Instant::now();
        let result = self.prepare_inner(sql, config);
        EMBEDDED_SQL_DURATION_SECONDS
            .prepare
            .observe(started.elapsed().as_secs_f64());
        match &result {
            Ok(_) => self.evidence.statement_prepared(),
            Err(error) => {
                record_failed_phase(Phase::Prepare, error.class());
                self.evidence.error(error.class());
            }
        }
        result
    }

    pub(crate) fn prepared(&self, statement_id: StatementId) -> Result<&PreparedTemplate> {
        self.ensure_open()?;
        self.prepared
            .get(&statement_id)
            .ok_or_else(invalid_parameter)
    }

    pub(crate) fn close_statement(&mut self, statement_id: StatementId) -> Result<()> {
        if matches!(self.transaction, Transaction::Closed) {
            return Err(invalid_session_state());
        }
        self.prepared
            .remove(&statement_id)
            .map(|_| ())
            .ok_or_else(invalid_parameter)
    }

    pub(crate) async fn execute_prepared(
        &mut self,
        statement_id: StatementId,
        parameters: Vec<ParameterValue>,
    ) -> Result<QueryResult> {
        let started = Instant::now();
        let previous_state = self.state();
        self.evidence.prepared_execution();
        let (operation, result) = if let Err(error) = self.ensure_open() {
            (EvidenceOperation::Other, Err(error))
        } else if let Some(template) = self.prepared.get(&statement_id) {
            let operation = evidence_operation(&template.plan);
            let result = execute_template(
                &self.executor,
                &mut self.transaction,
                &mut self.autocommit,
                &mut self.current_database,
                &mut self.routing_value,
                self.tpcc_run_enabled,
                template,
                &parameters,
                &self.evidence,
            )
            .await;
            record_tpcc_statement_result(&self.evidence, template, &result);
            (operation, result)
        } else {
            (EvidenceOperation::Other, Err(invalid_parameter()))
        };
        self.record_execution(operation, &result, started.elapsed());
        self.record_transition(previous_state);
        result
    }

    pub(crate) async fn execute_text(&mut self, sql: &str, config: &Config) -> Result<QueryResult> {
        let started = Instant::now();
        let previous_state = self.state();
        let (operation, result) = if let Err(error) = self.ensure_open() {
            (EvidenceOperation::Other, Err(error))
        } else {
            match self.prepare_template(sql, config) {
                Ok(template) => {
                    let operation = evidence_operation(&template.plan);
                    let result = execute_template(
                        &self.executor,
                        &mut self.transaction,
                        &mut self.autocommit,
                        &mut self.current_database,
                        &mut self.routing_value,
                        self.tpcc_run_enabled,
                        &template,
                        &[],
                        &self.evidence,
                    )
                    .await;
                    record_tpcc_statement_result(&self.evidence, &template, &result);
                    (operation, result)
                }
                Err(error) => (EvidenceOperation::Other, Err(error)),
            }
        };
        self.record_execution(operation, &result, started.elapsed());
        self.record_transition(previous_state);
        result
    }

    pub(crate) fn init_database(&mut self, database: &str) -> Result<()> {
        let started = Instant::now();
        let previous_state = self.state();
        let result = match self.ensure_open() {
            Ok(()) => match SessionInitialization::for_database_name(database) {
                Ok(initialization) => select_database(
                    &self.executor,
                    &self.transaction,
                    &mut self.current_database,
                    initialization,
                )
                .map(|_| QueryResult::affected(0)),
                Err(error) => Err(error),
            },
            Err(error) => Err(error),
        };
        self.record_execution(EvidenceOperation::Other, &result, started.elapsed());
        self.record_transition(previous_state);
        result.map(|_| ())
    }

    pub(crate) async fn close(&mut self) -> Result<()> {
        let previous_state = self.state();
        self.prepared.clear();
        let transaction_class = match &self.transaction {
            Transaction::Active {
                tpcc: Some(state), ..
            } => state.transaction_class(),
            Transaction::Idle
            | Transaction::Active { tpcc: None, .. }
            | Transaction::Committing
            | Transaction::RollingBack
            | Transaction::Undetermined
            | Transaction::Closing
            | Transaction::Closed => None,
        };
        let transaction = match mem::replace(&mut self.transaction, Transaction::Closing) {
            Transaction::Active { transaction, .. } => Some(transaction),
            Transaction::Idle
            | Transaction::Committing
            | Transaction::RollingBack
            | Transaction::Undetermined
            | Transaction::Closing
            | Transaction::Closed => None,
        };
        if previous_state != TransactionState::Closing && previous_state != TransactionState::Closed
        {
            self.evidence
                .transaction_transition(TransactionState::Closing);
        }
        let result = if let Some(transaction) = transaction {
            self.evidence
                .transaction_transition(TransactionState::RollingBack);
            self.executor.rollback(transaction).await
        } else {
            Ok(())
        };
        if let Some(transaction_class) = transaction_class {
            record_tpcc_run_cleanup(&self.evidence, transaction_class, true, &result);
        }
        self.transaction = if result
            .as_ref()
            .is_err_and(|error| error.class() == ErrorClass::Undetermined)
        {
            Transaction::Undetermined
        } else {
            Transaction::Closed
        };
        self.record_transition(TransactionState::Closing);
        result
    }

    fn ensure_open(&self) -> Result<()> {
        match self.transaction {
            Transaction::Idle | Transaction::Active { .. } => Ok(()),
            Transaction::Committing
            | Transaction::RollingBack
            | Transaction::Undetermined
            | Transaction::Closing
            | Transaction::Closed => Err(invalid_session_state()),
        }
    }

    fn prepare_inner(&mut self, sql: &str, config: &Config) -> Result<StatementId> {
        self.ensure_open()?;
        if self.prepared.len() >= self.max_prepared_statements {
            return Err(resource_limit());
        }
        let statement_id = self.next_statement_id.ok_or_else(resource_limit)?;
        let template = self.prepare_template(sql, config)?;

        match self.prepared.entry(statement_id) {
            Entry::Vacant(entry) => {
                entry.insert(template);
            }
            Entry::Occupied(_) => return Err(invalid_session_state()),
        }
        self.next_statement_id = statement_id.get().checked_add(1).and_then(NonZeroU32::new);
        Ok(statement_id)
    }

    fn prepare_template(&self, sql: &str, config: &Config) -> Result<PreparedTemplate> {
        let mut template = super::plan::prepare(sql, config)?;
        self.bind_catalog(&mut template)?;
        Ok(template)
    }

    fn bind_catalog(&self, template: &mut PreparedTemplate) -> Result<()> {
        let Some(required_database) = template.required_database_name()? else {
            return Ok(());
        };
        match self.current_database.name() {
            None => Err(catalog_error(CatalogErrorKind::NoDatabaseSelected)),
            Some(super::plan::FIXTURE_DATABASE_NAME) => Err(Error::Unsupported {
                class: ErrorClass::UnsupportedStatement,
            }),
            Some(selected) if selected == required_database => {
                let snapshot = current_catalog_snapshot(&self.executor, required_database)?;
                template.bind_catalog(snapshot)?;
                Ok(())
            }
            Some(_) => Err(catalog_error(CatalogErrorKind::VersionConflict)),
        }
    }

    fn record_execution(
        &self,
        operation: EvidenceOperation,
        result: &Result<QueryResult>,
        elapsed: Duration,
    ) {
        EMBEDDED_SQL_DURATION_SECONDS
            .execute
            .observe(elapsed.as_secs_f64());
        match operation {
            EvidenceOperation::PointRead => EMBEDDED_SQL_DURATION_SECONDS
                .point_read
                .observe(elapsed.as_secs_f64()),
            EvidenceOperation::Write => EMBEDDED_SQL_DURATION_SECONDS
                .write
                .observe(elapsed.as_secs_f64()),
            EvidenceOperation::Other
            | EvidenceOperation::Begin
            | EvidenceOperation::Commit
            | EvidenceOperation::Rollback => {}
        }
        if result.is_ok() {
            EMBEDDED_SQL_OPERATION_TOTAL.execute.success.inc();
            self.evidence.execution_succeeded(operation);
        } else if let Err(error) = result {
            record_failed_phase(Phase::Execute, error.class());
            self.evidence.error(error.class());
        }
    }

    fn record_transition(&self, previous_state: TransactionState) {
        let state = self.state();
        if state != previous_state {
            self.evidence.transaction_transition(state);
        }
    }

    #[cfg(test)]
    fn set_next_statement_id(&mut self, next_statement_id: u32) {
        self.next_statement_id = NonZeroU32::new(next_statement_id);
    }
}

fn record_tpcc_statement_result(
    evidence: &EvidenceRecorder,
    template: &PreparedTemplate,
    result: &Result<QueryResult>,
) {
    let PhysicalPlan::TpccRun(plan) = &template.plan else {
        return;
    };
    record_tpcc_run_statement(
        evidence,
        plan.id(),
        plan.operators(),
        plan.lock(),
        plan.mutation(),
        result.as_ref().err(),
    );
}

async fn execute_template(
    executor: &Executor,
    transaction: &mut Transaction,
    autocommit: &mut bool,
    current_database: &mut CurrentDatabase,
    routing_value: &mut Option<u64>,
    tpcc_run_enabled: bool,
    template: &PreparedTemplate,
    parameters: &[ParameterValue],
    evidence: &EvidenceRecorder,
) -> Result<QueryResult> {
    executor.validate_parameters(&template.parameters, parameters)?;
    match &template.plan {
        PhysicalPlan::Begin => {
            if !matches!(transaction, Transaction::Idle) {
                return Err(invalid_session_state());
            }
            begin(
                executor,
                transaction,
                matches!(
                    current_database,
                    CurrentDatabase::Tpcc | CurrentDatabase::Sysbench
                ),
                tpcc_run_enabled && *current_database == CurrentDatabase::Tpcc,
                *current_database == CurrentDatabase::Sysbench,
                *routing_value,
            )
            .await
        }
        PhysicalPlan::SetRoutingValue(value) => {
            set_routing_value(transaction, routing_value, *value)
        }
        PhysicalPlan::Commit => commit(executor, transaction, evidence).await,
        PhysicalPlan::Rollback => rollback(executor, transaction, evidence).await,
        PhysicalPlan::InProcessPointGet { .. } | PhysicalPlan::InProcessPut { .. } => {
            execute_data(executor, transaction, *autocommit, template, parameters).await
        }
        PhysicalPlan::UnboundTpccInsert(_) => Err(Error::RuntimeInvariant),
        PhysicalPlan::TpccInsert(_) => {
            execute_tpcc_insert(
                executor,
                transaction,
                *autocommit,
                routing_value,
                template,
                parameters,
            )
            .await
        }
        PhysicalPlan::UnboundTpccCheck(_) => Err(Error::RuntimeInvariant),
        PhysicalPlan::TpccCheck(_) => {
            execute_tpcc_check(
                executor,
                transaction,
                *autocommit,
                routing_value,
                template,
                parameters,
            )
            .await
        }
        PhysicalPlan::UnboundTpccRun(_) => Err(Error::RuntimeInvariant),
        PhysicalPlan::TpccRun(_) => {
            execute_tpcc_run(executor, transaction, template, parameters, evidence).await
        }
        PhysicalPlan::UnboundSysbench(_) => Err(Error::RuntimeInvariant),
        PhysicalPlan::Sysbench(_) => {
            execute_sysbench(
                executor,
                transaction,
                *autocommit,
                *routing_value,
                template,
                parameters,
            )
            .await
        }
        PhysicalPlan::Ddl(request) => {
            if matches!(request, ValidatedDdl::Table(_)) && template.catalog_snapshot().is_none() {
                return Err(Error::RuntimeInvariant);
            }
            execute_ddl(executor, transaction, *request).await
        }
        PhysicalPlan::Explain(explain) => {
            ensure_transaction_usable(transaction)?;
            Ok(QueryResult::explain(
                template.result.columns,
                explain.operator.label(),
            ))
        }
        PhysicalPlan::Initialize(initialization) => match initialization {
            SessionInitialization::SetNamesUtf8Mb4 => {
                ensure_transaction_usable(transaction)?;
                Ok(QueryResult::affected(0))
            }
            SessionInitialization::UseFixtureDatabase => {
                select_database(executor, transaction, current_database, *initialization)
                    .map(|_| QueryResult::affected(0))
            }
            SessionInitialization::UseTpccDatabase => {
                select_database(executor, transaction, current_database, *initialization)
                    .map(|_| QueryResult::affected(0))
            }
            SessionInitialization::UseSysbenchDatabase => {
                select_database(executor, transaction, current_database, *initialization)
                    .map(|_| QueryResult::affected(0))
            }
            SessionInitialization::SetAutocommit(enabled) => {
                set_autocommit(executor, transaction, autocommit, *enabled, evidence).await
            }
        },
    }
}

fn select_database(
    executor: &Executor,
    transaction: &Transaction,
    current_database: &mut CurrentDatabase,
    initialization: SessionInitialization,
) -> Result<()> {
    ensure_transaction_usable(transaction)?;
    let selected = match initialization {
        SessionInitialization::UseFixtureDatabase => CurrentDatabase::Fixture,
        SessionInitialization::UseTpccDatabase => {
            current_catalog_snapshot(executor, TPCC_DATABASE_NAME)?;
            CurrentDatabase::Tpcc
        }
        SessionInitialization::UseSysbenchDatabase => {
            current_catalog_snapshot(executor, SYSBENCH_DATABASE_NAME)?;
            CurrentDatabase::Sysbench
        }
        SessionInitialization::SetNamesUtf8Mb4 | SessionInitialization::SetAutocommit(_) => {
            return Err(Error::RuntimeInvariant);
        }
    };
    *current_database = selected;
    Ok(())
}

fn current_catalog_snapshot(
    executor: &Executor,
    database_name: &'static str,
) -> Result<Arc<CatalogSnapshot>> {
    let snapshot = executor
        .catalog_snapshot()?
        .ok_or_else(|| catalog_error(CatalogErrorKind::UnknownDatabase))?;
    if snapshot.database().name() != database_name {
        return Err(catalog_error(CatalogErrorKind::VersionConflict));
    }
    Ok(snapshot)
}

fn catalog_error(kind: CatalogErrorKind) -> Error {
    Error::Catalog { kind }
}

async fn begin(
    executor: &Executor,
    transaction: &mut Transaction,
    catalog_transaction: bool,
    tpcc_run: bool,
    sysbench_run: bool,
    routing_value: Option<u64>,
) -> Result<QueryResult> {
    if !matches!(transaction, Transaction::Idle) {
        return Err(invalid_session_state());
    }
    let mode = if tpcc_run || sysbench_run {
        TransactionMode::Pessimistic
    } else {
        TransactionMode::Optimistic
    };
    let begin = if catalog_transaction {
        executor.begin_table_group(mode, routing_value).await
    } else {
        executor.begin(mode).await
    };
    match begin {
        Ok(active) => {
            let sysbench = sysbench_run
                .then(|| SysbenchTransaction::new(active.start_ts()))
                .transpose()?;
            *transaction = Transaction::Active {
                transaction: active,
                tpcc: tpcc_run.then(TpccRunTransaction::default),
                sysbench,
                failed: false,
            };
            Ok(QueryResult::affected(0))
        }
        Err(error) => {
            if error.class() == ErrorClass::Undetermined {
                *transaction = Transaction::Undetermined;
            }
            Err(error)
        }
    }
}

fn set_routing_value(
    transaction: &Transaction,
    routing_value: &mut Option<u64>,
    value: u64,
) -> Result<QueryResult> {
    if !matches!(transaction, Transaction::Idle) {
        return Err(invalid_session_state());
    }
    *routing_value = Some(value);
    Ok(QueryResult::affected(0))
}

async fn execute_ddl(
    executor: &Executor,
    transaction: &mut Transaction,
    request: ValidatedDdl,
) -> Result<QueryResult> {
    if !matches!(transaction, Transaction::Idle) {
        return Err(invalid_session_state());
    }
    let result = executor.execute_ddl(request).await;
    if result
        .as_ref()
        .is_err_and(|error| error.class() == ErrorClass::Undetermined)
    {
        *transaction = Transaction::Undetermined;
    }
    result
}

async fn commit(
    executor: &Executor,
    transaction: &mut Transaction,
    evidence: &EvidenceRecorder,
) -> Result<QueryResult> {
    let (expectation, transaction_class) = match transaction {
        Transaction::Active {
            tpcc: Some(state),
            failed: false,
            ..
        } => match state.validate_commit() {
            Ok(expectation) => (Some(expectation), state.transaction_class()),
            Err(error) => {
                if let Transaction::Active { failed, .. } = transaction {
                    *failed = true;
                }
                return Err(error);
            }
        },
        Transaction::Active {
            tpcc: None,
            failed: false,
            ..
        } => (None, None),
        _ => return Err(invalid_session_state()),
    };
    let active = match mem::replace(transaction, Transaction::Committing) {
        Transaction::Active {
            transaction: active,
            tpcc: _,
            sysbench: _,
            failed: false,
        } => active,
        previous => {
            *transaction = previous;
            return Err(invalid_session_state());
        }
    };
    evidence.transaction_transition(TransactionState::Committing);
    match executor.commit(active).await {
        Ok(commit_evidence) if commit_matches(expectation, commit_evidence) => {
            if let Some(transaction_class) = transaction_class {
                let protocol = match commit_evidence {
                    CommitEvidence::ReadOnly => TpccRunCommitProtocol::ReadOnly,
                    CommitEvidence::OnePhase { .. } => TpccRunCommitProtocol::OnePc,
                };
                record_tpcc_run_commit(evidence, transaction_class, protocol);
            }
            *transaction = Transaction::Idle;
            Ok(QueryResult::affected(0))
        }
        Ok(_) => {
            if let Some(transaction_class) = transaction_class {
                record_tpcc_run_invalid_terminal(evidence, transaction_class);
            }
            *transaction = Transaction::Idle;
            Err(Error::LocalTransactionInvariant)
        }
        Err(error) => {
            if let Some(transaction_class) = transaction_class {
                record_tpcc_run_terminal_error(evidence, transaction_class, &error);
            }
            *transaction = if error.class() == ErrorClass::Undetermined {
                Transaction::Undetermined
            } else {
                Transaction::Idle
            };
            Err(error)
        }
    }
}

fn commit_matches(expectation: Option<CommitExpectation>, evidence: CommitEvidence) -> bool {
    matches!(
        (expectation, evidence),
        (None, _)
            | (Some(CommitExpectation::ReadOnly), CommitEvidence::ReadOnly)
            | (
                Some(CommitExpectation::OnePhase),
                CommitEvidence::OnePhase { .. }
            )
    )
}

async fn rollback(
    executor: &Executor,
    transaction: &mut Transaction,
    evidence: &EvidenceRecorder,
) -> Result<QueryResult> {
    let transaction_class = match transaction {
        Transaction::Active {
            tpcc: Some(state), ..
        } => state.transaction_class(),
        Transaction::Idle
        | Transaction::Active { tpcc: None, .. }
        | Transaction::Committing
        | Transaction::RollingBack
        | Transaction::Undetermined
        | Transaction::Closing
        | Transaction::Closed => None,
    };
    let active = match mem::replace(transaction, Transaction::RollingBack) {
        Transaction::Active {
            transaction: active,
            ..
        } => active,
        previous => {
            *transaction = previous;
            return Err(invalid_session_state());
        }
    };
    evidence.transaction_transition(TransactionState::RollingBack);
    let result = executor.rollback(active).await;
    if let Some(transaction_class) = transaction_class {
        record_tpcc_run_cleanup(evidence, transaction_class, false, &result);
    }
    match result {
        Ok(()) => {
            *transaction = Transaction::Idle;
            Ok(QueryResult::affected(0))
        }
        Err(error) => {
            *transaction = if error.class() == ErrorClass::Undetermined {
                Transaction::Undetermined
            } else {
                Transaction::Idle
            };
            Err(error)
        }
    }
}

async fn set_autocommit(
    executor: &Executor,
    transaction: &mut Transaction,
    autocommit: &mut bool,
    enabled: bool,
    evidence: &EvidenceRecorder,
) -> Result<QueryResult> {
    ensure_transaction_usable(transaction)?;
    if enabled && !*autocommit && matches!(transaction, Transaction::Active { .. }) {
        commit(executor, transaction, evidence).await?;
    }
    *autocommit = enabled;
    Ok(QueryResult::affected(0))
}

async fn execute_data(
    executor: &Executor,
    transaction: &mut Transaction,
    autocommit: bool,
    template: &PreparedTemplate,
    parameters: &[ParameterValue],
) -> Result<QueryResult> {
    match transaction {
        Transaction::Idle if autocommit => {
            let result = executor.execute_autocommit(template, parameters).await;
            if result
                .as_ref()
                .is_err_and(|error| error.class() == ErrorClass::Undetermined)
            {
                *transaction = Transaction::Undetermined;
            }
            result
        }
        Transaction::Idle => {
            let mut active = match executor.begin(TransactionMode::Optimistic).await {
                Ok(active) => active,
                Err(error) => {
                    if error.class() == ErrorClass::Undetermined {
                        *transaction = Transaction::Undetermined;
                    }
                    return Err(error);
                }
            };
            let result = executor
                .execute_in_transaction(active.as_mut(), template, parameters)
                .await;
            match result {
                Ok(result) => {
                    *transaction = Transaction::Active {
                        transaction: active,
                        tpcc: None,
                        sysbench: None,
                        failed: false,
                    };
                    Ok(result)
                }
                Err(error) => {
                    if error.class() == ErrorClass::Undetermined {
                        *transaction = Transaction::Undetermined;
                    } else {
                        *transaction = Transaction::Active {
                            transaction: active,
                            tpcc: None,
                            sysbench: None,
                            failed: true,
                        };
                    }
                    Err(error)
                }
            }
        }
        Transaction::Active {
            transaction: active,
            tpcc: _,
            sysbench: _,
            failed: false,
        } => {
            let result = executor
                .execute_in_transaction(active.as_mut(), template, parameters)
                .await;
            if let Err(error) = &result {
                if error.class() == ErrorClass::Undetermined {
                    *transaction = Transaction::Undetermined;
                } else if let Transaction::Active { failed, .. } = transaction {
                    *failed = true;
                }
            }
            result
        }
        Transaction::Active { failed: true, .. }
        | Transaction::Committing
        | Transaction::RollingBack
        | Transaction::Undetermined
        | Transaction::Closing
        | Transaction::Closed => Err(invalid_session_state()),
    }
}

async fn execute_tpcc_insert(
    executor: &Executor,
    transaction: &mut Transaction,
    autocommit: bool,
    routing_value: &mut Option<u64>,
    template: &PreparedTemplate,
    parameters: &[ParameterValue],
) -> Result<QueryResult> {
    if !autocommit || !matches!(transaction, Transaction::Idle) {
        return Err(invalid_session_state());
    }
    let result = executor
        .execute_table_group_autocommit(template, parameters, *routing_value)
        .await;
    if result
        .as_ref()
        .is_err_and(|error| error.class() == ErrorClass::Undetermined)
    {
        *transaction = Transaction::Undetermined;
    }
    result
}

async fn execute_tpcc_check(
    executor: &Executor,
    transaction: &mut Transaction,
    autocommit: bool,
    routing_value: &mut Option<u64>,
    template: &PreparedTemplate,
    parameters: &[ParameterValue],
) -> Result<QueryResult> {
    if !autocommit || !matches!(transaction, Transaction::Idle) {
        return Err(invalid_session_state());
    }
    let result = executor
        .execute_table_group_autocommit(template, parameters, *routing_value)
        .await;
    if result
        .as_ref()
        .is_err_and(|error| error.class() == ErrorClass::Undetermined)
    {
        *transaction = Transaction::Undetermined;
    }
    result
}

async fn execute_tpcc_run(
    executor: &Executor,
    transaction: &mut Transaction,
    template: &PreparedTemplate,
    parameters: &[ParameterValue],
    evidence: &EvidenceRecorder,
) -> Result<QueryResult> {
    let (transaction_class, result) = match transaction {
        Transaction::Active {
            transaction,
            tpcc: Some(state),
            sysbench: None,
            failed: false,
        } => {
            let result = executor
                .execute_tpcc_run(transaction.as_mut(), state, template, parameters)
                .await;
            (state.transaction_class(), result)
        }
        Transaction::Idle
        | Transaction::Active { .. }
        | Transaction::Committing
        | Transaction::RollingBack
        | Transaction::Undetermined
        | Transaction::Closing
        | Transaction::Closed => return Err(invalid_session_state()),
    };
    if let Err(error) = &result {
        if error.class() == ErrorClass::Undetermined {
            if let Some(transaction_class) = transaction_class {
                record_tpcc_run_terminal_error(evidence, transaction_class, error);
            }
            *transaction = Transaction::Undetermined;
        } else if let Transaction::Active { failed, .. } = transaction {
            *failed = true;
        }
    }
    result
}

async fn execute_sysbench(
    executor: &Executor,
    transaction: &mut Transaction,
    autocommit: bool,
    routing_value: Option<u64>,
    template: &PreparedTemplate,
    parameters: &[ParameterValue],
) -> Result<QueryResult> {
    let PhysicalPlan::Sysbench(plan) = &template.plan else {
        return Err(Error::RuntimeInvariant);
    };
    if matches!(transaction, Transaction::Idle) {
        let route = routing_value.unwrap_or_else(|| u64::from(plan.id().table().fragment_id()));
        let mut active = executor
            .begin_table_group(TransactionMode::Pessimistic, Some(route))
            .await?;
        let mut state = SysbenchTransaction::new(active.start_ts())?;
        let result = executor
            .execute_sysbench(active.as_mut(), &mut state, template, parameters)
            .await;
        match result {
            Ok(result) if autocommit => {
                if let Err(error) = executor.commit(active).await {
                    if error.class() == ErrorClass::Undetermined {
                        *transaction = Transaction::Undetermined;
                    }
                    return Err(error);
                }
                return Ok(result);
            }
            Ok(result) => {
                *transaction = Transaction::Active {
                    transaction: active,
                    tpcc: None,
                    sysbench: Some(state),
                    failed: false,
                };
                return Ok(result);
            }
            Err(error) => {
                let rollback = executor.rollback(active).await;
                if rollback
                    .as_ref()
                    .is_err_and(|rollback| rollback.class() == ErrorClass::Undetermined)
                {
                    *transaction = Transaction::Undetermined;
                    return Err(rollback.unwrap_err());
                }
                return Err(error);
            }
        }
    }

    let result = match transaction {
        Transaction::Active {
            transaction,
            tpcc: None,
            sysbench: Some(state),
            failed: false,
        } => {
            executor
                .execute_sysbench(transaction.as_mut(), state, template, parameters)
                .await
        }
        _ => return Err(invalid_session_state()),
    };
    if let Err(error) = &result {
        if error.class() == ErrorClass::Undetermined {
            *transaction = Transaction::Undetermined;
        } else if let Transaction::Active { failed, .. } = transaction {
            *failed = true;
        }
    }
    result
}

fn ensure_transaction_usable(transaction: &Transaction) -> Result<()> {
    match transaction {
        Transaction::Idle | Transaction::Active { failed: false, .. } => Ok(()),
        Transaction::Active { failed: true, .. }
        | Transaction::Committing
        | Transaction::RollingBack
        | Transaction::Undetermined
        | Transaction::Closing
        | Transaction::Closed => Err(invalid_session_state()),
    }
}

#[allow(dead_code)]
fn validate_tpcc_plan(transaction: &mut Transaction, plan: &LocalTpccPlan) -> Result<()> {
    let result = match transaction {
        Transaction::Active {
            transaction,
            tpcc: Some(context),
            sysbench: None,
            failed: false,
        } => context.validate_plan(transaction.as_ref(), plan),
        Transaction::Idle
        | Transaction::Active { .. }
        | Transaction::Committing
        | Transaction::RollingBack
        | Transaction::Undetermined
        | Transaction::Closing
        | Transaction::Closed => return Err(invalid_session_state()),
    };
    if let Err(error) = &result {
        if error.class() == ErrorClass::Undetermined {
            *transaction = Transaction::Undetermined;
        } else if let Transaction::Active { failed, .. } = transaction {
            *failed = true;
        }
    }
    result
}

fn invalid_parameter() -> Error {
    Error::InvalidInput {
        class: ErrorClass::InvalidParameter,
    }
}

fn evidence_operation(plan: &PhysicalPlan) -> EvidenceOperation {
    match plan {
        PhysicalPlan::Begin => EvidenceOperation::Begin,
        PhysicalPlan::SetRoutingValue(_) => EvidenceOperation::Other,
        PhysicalPlan::InProcessPointGet { .. } => EvidenceOperation::PointRead,
        PhysicalPlan::InProcessPut { .. }
        | PhysicalPlan::UnboundTpccInsert(_)
        | PhysicalPlan::TpccInsert(_) => EvidenceOperation::Write,
        PhysicalPlan::Commit => EvidenceOperation::Commit,
        PhysicalPlan::Rollback => EvidenceOperation::Rollback,
        PhysicalPlan::UnboundTpccCheck(_)
        | PhysicalPlan::TpccCheck(_)
        | PhysicalPlan::UnboundTpccRun(_)
        | PhysicalPlan::TpccRun(_)
        | PhysicalPlan::UnboundSysbench(_)
        | PhysicalPlan::Sysbench(_)
        | PhysicalPlan::Ddl(_)
        | PhysicalPlan::Explain(_)
        | PhysicalPlan::Initialize(_) => EvidenceOperation::Other,
    }
}

#[derive(Clone, Copy)]
enum Phase {
    Prepare,
    Execute,
}

fn record_failed_phase(phase: Phase, class: ErrorClass) {
    macro_rules! record {
        ($metric:expr) => {
            match class {
                ErrorClass::UnsupportedStatement => $metric.unsupported.inc(),
                ErrorClass::LocalTransaction => $metric.local_transaction.inc(),
                ErrorClass::Undetermined => $metric.undetermined.inc(),
                ErrorClass::Transport => $metric.transport.inc(),
                ErrorClass::Shutdown => $metric.shutdown.inc(),
                ErrorClass::Configuration
                | ErrorClass::Authentication
                | ErrorClass::MalformedProtocol
                | ErrorClass::Parse
                | ErrorClass::InvalidParameter
                | ErrorClass::InvalidSessionState
                | ErrorClass::ResourceLimit => $metric.invalid.inc(),
            }
        };
    }
    match phase {
        Phase::Prepare => record!(EMBEDDED_SQL_OPERATION_TOTAL.prepare),
        Phase::Execute => record!(EMBEDDED_SQL_OPERATION_TOTAL.execute),
    }
}

fn invalid_session_state() -> Error {
    Error::InvalidInput {
        class: ErrorClass::InvalidSessionState,
    }
}

fn resource_limit() -> Error {
    Error::InvalidInput {
        class: ErrorClass::ResourceLimit,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Mutex,
        atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering},
    };

    use futures::{executor::block_on, future::BoxFuture};

    use super::*;
    use crate::{
        embedded_sql::{
            catalog::CatalogExecutionApi,
            executor::{CommitEvidence, ExecutionApi, OutputValue},
            sysbench::schema::{SYSBENCH_DATABASE_NAME, SYSBENCH_TABLES},
            tpcc::schema::table_schema,
        },
        storage::local_txn::{BeginRequest, PostApplyPinStatus},
    };

    const WAREHOUSE_DDL: &str = r#"
        CREATE TABLE IF NOT EXISTS warehouse (
            w_id INT NOT NULL,
            w_name VARCHAR(10),
            w_street_1 VARCHAR(20),
            w_street_2 VARCHAR(20),
            w_city VARCHAR(20),
            w_state CHAR(2),
            w_zip CHAR(9),
            w_tax DECIMAL(4, 4),
            w_ytd DECIMAL(12, 2),
            PRIMARY KEY (w_id) /*T![clustered_index] CLUSTERED */
        );
    "#;
    const ITEM_INSERT: &str =
        "INSERT INTO item (i_id,i_im_id,i_name,i_price,i_data) VALUES (1,2,'name',1.250000,'data')";
    const PAYMENT_UPDATE_DISTRICT: &str =
        "UPDATE district SET d_ytd = d_ytd + ? WHERE d_w_id = ? AND d_id = ?";
    const TPCC_OPERATION_OK: u8 = 0;
    const TPCC_OPERATION_TIMEOUT: u8 = 1;
    const TPCC_OPERATION_DEADLOCK: u8 = 2;

    struct FakeState {
        group: crate::storage::local_txn::PinnedTableGroup,
        value: Mutex<Option<Vec<u8>>>,
        begin_requests: Mutex<Vec<BeginRequest>>,
        begins: AtomicU64,
        commits: AtomicU64,
        rollbacks: AtomicU64,
        locality_checks: AtomicU64,
        fail_operation: AtomicBool,
        tpcc_operation_error: AtomicU8,
        fail_locality: AtomicBool,
        undetermined_locality: AtomicBool,
        undetermined_commit: AtomicBool,
        undetermined_rollback: AtomicBool,
    }

    impl FakeState {
        fn new() -> Arc<Self> {
            Self::with_group(crate::storage::local_txn::PinnedTableGroup::for_test(
                1, 1, 1, 1,
            ))
        }

        fn with_group(group: crate::storage::local_txn::PinnedTableGroup) -> Arc<Self> {
            Arc::new(Self {
                group,
                value: Mutex::new(None),
                begin_requests: Mutex::new(Vec::new()),
                begins: AtomicU64::new(0),
                commits: AtomicU64::new(0),
                rollbacks: AtomicU64::new(0),
                locality_checks: AtomicU64::new(0),
                fail_operation: AtomicBool::new(false),
                tpcc_operation_error: AtomicU8::new(TPCC_OPERATION_OK),
                fail_locality: AtomicBool::new(false),
                undetermined_locality: AtomicBool::new(false),
                undetermined_commit: AtomicBool::new(false),
                undetermined_rollback: AtomicBool::new(false),
            })
        }
    }

    struct FakeApi {
        state: Arc<FakeState>,
    }

    struct FakeCatalog {
        submissions: AtomicU64,
        snapshot_loads: AtomicU64,
        snapshot: Mutex<Option<Arc<CatalogSnapshot>>>,
        insert_statements: AtomicU64,
        insert_rows: AtomicU64,
        insert_mutations: AtomicU64,
    }

    impl CatalogExecutionApi for FakeCatalog {
        fn submit(&self, _request: ValidatedDdl) -> BoxFuture<'_, Result<()>> {
            self.submissions.fetch_add(1, Ordering::Relaxed);
            Box::pin(futures::future::ready(Ok(())))
        }

        fn snapshot(&self) -> Result<Option<Arc<CatalogSnapshot>>> {
            self.snapshot_loads.fetch_add(1, Ordering::Relaxed);
            Ok(self.snapshot.lock().unwrap().clone())
        }

        fn record_insert(&self, rows: u64, mutations: u64) {
            self.insert_statements.fetch_add(1, Ordering::Relaxed);
            self.insert_rows.fetch_add(rows, Ordering::Relaxed);
            self.insert_mutations
                .fetch_add(mutations, Ordering::Relaxed);
        }

        fn record_check(&self, _plan: crate::embedded_sql::tpcc::check::CheckPlanId) {}
    }

    struct FakeTransaction {
        state: Arc<FakeState>,
        pending_value: Option<Vec<u8>>,
    }

    struct DropAwareTransaction {
        drops: Arc<AtomicU64>,
        group: crate::storage::local_txn::PinnedTableGroup,
    }

    impl Drop for DropAwareTransaction {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::Relaxed);
        }
    }

    impl ExecutionTransaction for DropAwareTransaction {
        fn start_ts(&self) -> txn_types::TimeStamp {
            txn_types::TimeStamp::new(99)
        }

        fn group(&self) -> &crate::storage::local_txn::PinnedTableGroup {
            &self.group
        }

        fn validate_locality(&self) -> Result<()> {
            Ok(())
        }

        fn keyspace_id(&self) -> u32 {
            42
        }

        fn get(&mut self, _key: txn_types::Key) -> BoxFuture<'_, Result<Option<Vec<u8>>>> {
            Box::pin(futures::future::ready(Ok(None)))
        }

        fn scan(
            &mut self,
            _request: crate::storage::local_txn::ScanRequest,
        ) -> BoxFuture<'_, Result<Vec<txn_types::KvPair>>> {
            Box::pin(futures::future::ready(Ok(Vec::new())))
        }

        fn acquire_pessimistic_locks(
            &mut self,
            _request: crate::storage::local_txn::PessimisticLockRequest,
        ) -> BoxFuture<'_, Result<crate::storage::local_txn::PessimisticLockBatchResult>> {
            Box::pin(futures::future::ready(Err(Error::RuntimeInvariant)))
        }

        fn put(&mut self, _key: txn_types::Key, _value: Vec<u8>) -> Result<()> {
            Ok(())
        }

        fn insert(&mut self, _key: txn_types::Key, _value: Vec<u8>) -> Result<()> {
            Ok(())
        }

        fn delete(&mut self, _key: txn_types::Key) -> Result<()> {
            Ok(())
        }

        fn commit(self: Box<Self>) -> BoxFuture<'static, Result<CommitEvidence>> {
            Box::pin(futures::future::ready(Ok(CommitEvidence::ReadOnly)))
        }

        fn rollback(self: Box<Self>) -> BoxFuture<'static, Result<()>> {
            Box::pin(futures::future::ready(Ok(())))
        }
    }

    impl ExecutionApi for FakeApi {
        fn begin(
            &self,
            request: BeginRequest,
        ) -> BoxFuture<'_, Result<Box<dyn ExecutionTransaction>>> {
            self.state.begins.fetch_add(1, Ordering::Relaxed);
            self.state.begin_requests.lock().unwrap().push(request);
            Box::pin(futures::future::ready(Ok(Box::new(FakeTransaction {
                state: Arc::clone(&self.state),
                pending_value: None,
            })
                as Box<dyn ExecutionTransaction>)))
        }
    }

    impl ExecutionTransaction for FakeTransaction {
        fn start_ts(&self) -> txn_types::TimeStamp {
            txn_types::TimeStamp::new(99)
        }

        fn group(&self) -> &crate::storage::local_txn::PinnedTableGroup {
            &self.state.group
        }

        fn validate_locality(&self) -> Result<()> {
            self.state.locality_checks.fetch_add(1, Ordering::Relaxed);
            if self.state.undetermined_locality.load(Ordering::Relaxed) {
                return Err(crate::storage::local_txn::Error::Undetermined.into());
            }
            if self.state.fail_locality.load(Ordering::Relaxed) {
                return Err(crate::storage::local_txn::Error::StalePin {
                    mismatch: crate::storage::local_txn::PinMismatch::LeaderRole,
                }
                .into());
            }
            Ok(())
        }

        fn keyspace_id(&self) -> u32 {
            42
        }

        fn get(&mut self, _key: txn_types::Key) -> BoxFuture<'_, Result<Option<Vec<u8>>>> {
            if self.state.fail_operation.load(Ordering::Relaxed) {
                return Box::pin(futures::future::ready(Err(Error::ShuttingDown)));
            }
            Box::pin(futures::future::ready(Ok(self
                .state
                .value
                .lock()
                .unwrap()
                .clone())))
        }

        fn scan(
            &mut self,
            _request: crate::storage::local_txn::ScanRequest,
        ) -> BoxFuture<'_, Result<Vec<txn_types::KvPair>>> {
            if self.state.fail_operation.load(Ordering::Relaxed) {
                return Box::pin(futures::future::ready(Err(Error::ShuttingDown)));
            }
            Box::pin(futures::future::ready(Ok(Vec::new())))
        }

        fn acquire_pessimistic_locks(
            &mut self,
            _request: crate::storage::local_txn::PessimisticLockRequest,
        ) -> BoxFuture<'_, Result<crate::storage::local_txn::PessimisticLockBatchResult>> {
            let error = match self.state.tpcc_operation_error.load(Ordering::Relaxed) {
                TPCC_OPERATION_TIMEOUT => Error::LockWaitTimeout {
                    source: Box::new(crate::storage::local_txn::Error::ShuttingDown),
                },
                TPCC_OPERATION_DEADLOCK => Error::Deadlock {
                    source: Box::new(crate::storage::local_txn::Error::ShuttingDown),
                },
                TPCC_OPERATION_OK => Error::RuntimeInvariant,
                _ => panic!("unknown test TPCC operation error"),
            };
            Box::pin(futures::future::ready(Err(error)))
        }

        fn put(&mut self, _key: txn_types::Key, value: Vec<u8>) -> Result<()> {
            if self.state.fail_operation.load(Ordering::Relaxed) {
                return Err(Error::ShuttingDown);
            }
            self.pending_value = Some(value);
            Ok(())
        }

        fn insert(&mut self, key: txn_types::Key, value: Vec<u8>) -> Result<()> {
            self.put(key, value)
        }

        fn delete(&mut self, _key: txn_types::Key) -> Result<()> {
            Err(Error::RuntimeInvariant)
        }

        fn commit(self: Box<Self>) -> BoxFuture<'static, Result<CommitEvidence>> {
            self.state.commits.fetch_add(1, Ordering::Relaxed);
            Box::pin(async move {
                if self.state.undetermined_commit.load(Ordering::Relaxed) {
                    return Err(crate::storage::local_txn::Error::Undetermined.into());
                }
                if let Some(value) = self.pending_value {
                    *self.state.value.lock().unwrap() = Some(value);
                    Ok(CommitEvidence::OnePhase {
                        post_apply_pin: PostApplyPinStatus::Current,
                    })
                } else {
                    Ok(CommitEvidence::ReadOnly)
                }
            })
        }

        fn rollback(self: Box<Self>) -> BoxFuture<'static, Result<()>> {
            self.state.rollbacks.fetch_add(1, Ordering::Relaxed);
            let result = if self.state.undetermined_rollback.load(Ordering::Relaxed) {
                Err(crate::storage::local_txn::Error::Undetermined.into())
            } else {
                Ok(())
            };
            Box::pin(futures::future::ready(result))
        }
    }

    fn config() -> Config {
        Config {
            enabled: true,
            region_id: 7,
            allow_empty_password: true,
            ..Config::default()
        }
    }

    fn sysbench_session(fragment_id: u32) -> (Session, Arc<FakeState>, Config) {
        let state = FakeState::with_group(
            crate::storage::local_txn::PinnedTableGroup::for_fragment_test(1, 1, fragment_id, 1, 1),
        );
        let snapshot = CatalogSnapshot::for_test_with_fragmented_tables(
            &SYSBENCH_TABLES.iter().collect::<Vec<_>>(),
        );
        let catalog = Arc::new(FakeCatalog {
            submissions: AtomicU64::new(0),
            snapshot_loads: AtomicU64::new(0),
            snapshot: Mutex::new(Some(snapshot)),
            insert_statements: AtomicU64::new(0),
            insert_rows: AtomicU64::new(0),
            insert_mutations: AtomicU64::new(0),
        });
        let mut config = config();
        config.sysbench.enabled = true;
        let mut session = session_with_catalog(Arc::clone(&state), catalog, &config);
        session.init_database(SYSBENCH_DATABASE_NAME).unwrap();
        (session, state, config)
    }

    fn session(state: Arc<FakeState>, config: &Config) -> Session {
        let executor = Executor::with_api(Arc::new(FakeApi { state }), config.region_id, config);
        Session::new(Arc::new(executor), config, EvidenceRecorder::new())
    }

    fn session_with_catalog(
        state: Arc<FakeState>,
        catalog: Arc<FakeCatalog>,
        config: &Config,
    ) -> Session {
        let executor = Executor::with_api_and_catalog(
            Arc::new(FakeApi { state }),
            Some(catalog),
            config.region_id,
            config,
        );
        Session::new(Arc::new(executor), config, EvidenceRecorder::new())
    }

    fn prepare(session: &mut Session, sql: &str, config: &Config) -> StatementId {
        session.prepare(sql, config).unwrap()
    }

    #[test]
    fn prepared_registry_is_bounded_and_ids_are_checked_without_reuse() {
        let state = FakeState::new();
        let mut config = config();
        config.max_prepared_statements = 2;
        let mut session = session(state, &config);

        let first = prepare(&mut session, "SELECT v FROM u5_kv WHERE k = ?", &config);
        let second = prepare(&mut session, "SELECT v FROM u5_kv WHERE k = ?", &config);
        assert_eq!(first.get(), 1);
        assert_eq!(second.get(), 2);
        assert_eq!(session.prepared_statement_count(), 2);
        assert_eq!(
            session
                .prepare("SELECT v FROM u5_kv WHERE k = ?", &config)
                .unwrap_err()
                .class(),
            ErrorClass::ResourceLimit
        );

        session.close_statement(first).unwrap();
        assert_eq!(
            block_on(
                session.execute_prepared(first, vec![ParameterValue::Bytes(b"closed".to_vec())])
            )
            .unwrap_err()
            .class(),
            ErrorClass::InvalidParameter
        );
        let third = prepare(&mut session, "SELECT v FROM u5_kv WHERE k = ?", &config);
        assert_eq!(third.get(), 3);
        assert_eq!(
            session.close_statement(first).unwrap_err().class(),
            ErrorClass::InvalidParameter
        );
        assert_eq!(
            block_on(session.execute_prepared(
                NonZeroU32::new(999).unwrap(),
                vec![ParameterValue::Bytes(b"unknown".to_vec())]
            ))
            .unwrap_err()
            .class(),
            ErrorClass::InvalidParameter
        );

        session.close_statement(second).unwrap();
        session.set_next_statement_id(u32::MAX);
        let last = prepare(&mut session, "SELECT v FROM u5_kv WHERE k = ?", &config);
        assert_eq!(last.get(), u32::MAX);
        session.close_statement(last).unwrap();
        assert_eq!(
            session
                .prepare("SELECT v FROM u5_kv WHERE k = ?", &config)
                .unwrap_err()
                .class(),
            ErrorClass::ResourceLimit
        );
    }

    #[test]
    fn sysbench_autocommit_undetermined_commit_poison_session() {
        let (mut session, state, config) = sysbench_session(4);
        state.undetermined_commit.store(true, Ordering::Relaxed);
        let statement = prepare(&mut session, "SELECT c FROM sbtest5 WHERE id=?", &config);

        let error = block_on(session.execute_prepared(statement, vec![ParameterValue::Signed(1)]))
            .unwrap_err();

        assert_eq!(error.class(), ErrorClass::Undetermined);
        assert_eq!(session.state(), TransactionState::Undetermined);
        assert_eq!(state.commits.load(Ordering::Relaxed), 1);
        assert_eq!(state.rollbacks.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn sysbench_autocommit_and_explicit_transactions_use_the_table_fragment_route() {
        let (mut autocommit, state, config) = sysbench_session(4);
        let statement = prepare(&mut autocommit, "SELECT c FROM sbtest5 WHERE id=?", &config);

        let result =
            block_on(autocommit.execute_prepared(statement, vec![ParameterValue::Signed(1)]))
                .unwrap();
        assert!(result.rows.is_empty());
        assert_eq!(autocommit.state(), TransactionState::Idle);
        assert_eq!(state.commits.load(Ordering::Relaxed), 1);
        let request = state.begin_requests.lock().unwrap()[0];
        assert_eq!(request.mode(), TransactionMode::Pessimistic);
        assert_eq!(request.table_group_route().unwrap().routing_value(), 4);

        let (mut explicit, state, config) = sysbench_session(4);
        assert_eq!(
            block_on(explicit.execute_text("BEGIN", &config))
                .unwrap_err()
                .class(),
            ErrorClass::InvalidSessionState
        );
        assert_eq!(state.begins.load(Ordering::Relaxed), 0);
        block_on(explicit.execute_text("SET SESSION tidb_table_group_routing_value = 4", &config))
            .unwrap();
        let statement = prepare(&mut explicit, "SELECT c FROM sbtest5 WHERE id=?", &config);
        block_on(explicit.execute_text("BEGIN", &config)).unwrap();
        assert_eq!(explicit.state(), TransactionState::Active);
        block_on(explicit.execute_prepared(statement, vec![ParameterValue::Signed(1)])).unwrap();
        assert_eq!(explicit.state(), TransactionState::Active);
        block_on(explicit.execute_text("COMMIT", &config)).unwrap();
        assert_eq!(explicit.state(), TransactionState::Idle);
        assert_eq!(state.begins.load(Ordering::Relaxed), 1);
        assert_eq!(state.commits.load(Ordering::Relaxed), 1);
        assert_eq!(
            state.begin_requests.lock().unwrap()[0]
                .table_group_route()
                .unwrap()
                .routing_value(),
            4
        );
    }

    #[test]
    fn ddl_requires_idle_session_and_uses_only_the_catalog_worker() {
        let state = FakeState::new();
        let catalog = Arc::new(FakeCatalog {
            submissions: AtomicU64::new(0),
            snapshot_loads: AtomicU64::new(0),
            snapshot: Mutex::new(None),
            insert_statements: AtomicU64::new(0),
            insert_rows: AtomicU64::new(0),
            insert_mutations: AtomicU64::new(0),
        });
        let config = config();
        let mut session = session_with_catalog(state, Arc::clone(&catalog), &config);

        let result = block_on(session.execute_text("CREATE DATABASE tpcc", &config)).unwrap();
        assert_eq!(result.affected_rows, 0);
        assert_eq!(catalog.submissions.load(Ordering::Relaxed), 1);

        block_on(session.execute_text("BEGIN", &config)).unwrap();
        let error = block_on(session.execute_text("CREATE DATABASE tpcc", &config)).unwrap_err();
        assert_eq!(error.class(), ErrorClass::InvalidSessionState);
        assert_eq!(catalog.submissions.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn database_selection_is_finite_and_tpcc_statements_pin_one_snapshot() {
        let state = FakeState::new();
        let catalog = Arc::new(FakeCatalog {
            submissions: AtomicU64::new(0),
            snapshot_loads: AtomicU64::new(0),
            snapshot: Mutex::new(None),
            insert_statements: AtomicU64::new(0),
            insert_rows: AtomicU64::new(0),
            insert_mutations: AtomicU64::new(0),
        });
        let config = config();
        let mut session = session_with_catalog(state, Arc::clone(&catalog), &config);

        assert_eq!(session.current_database(), CurrentDatabase::None);
        let error = session.init_database("client-database-name").unwrap_err();
        assert!(matches!(
            error,
            Error::Catalog {
                kind: CatalogErrorKind::UnknownDatabase
            }
        ));
        assert_eq!(catalog.snapshot_loads.load(Ordering::Relaxed), 0);

        let error = session.init_database("tpcc").unwrap_err();
        assert!(matches!(
            error,
            Error::Catalog {
                kind: CatalogErrorKind::UnknownDatabase
            }
        ));
        assert_eq!(session.current_database(), CurrentDatabase::None);
        assert_eq!(catalog.snapshot_loads.load(Ordering::Relaxed), 1);

        *catalog.snapshot.lock().unwrap() = Some(CatalogSnapshot::for_test());
        let error = session.prepare(WAREHOUSE_DDL, &config).unwrap_err();
        assert!(matches!(
            error,
            Error::Catalog {
                kind: CatalogErrorKind::NoDatabaseSelected
            }
        ));
        assert_eq!(catalog.snapshot_loads.load(Ordering::Relaxed), 1);
        assert_eq!(catalog.submissions.load(Ordering::Relaxed), 0);

        session.init_database("TPCC").unwrap();
        assert_eq!(session.current_database(), CurrentDatabase::Tpcc);
        let statement = prepare(&mut session, WAREHOUSE_DDL, &config);
        let pinned = Arc::clone(
            session
                .prepared(statement)
                .unwrap()
                .catalog_snapshot()
                .unwrap(),
        );
        assert_eq!(catalog.snapshot_loads.load(Ordering::Relaxed), 3);

        *catalog.snapshot.lock().unwrap() = Some(CatalogSnapshot::for_test());
        let loads_before_execute = catalog.snapshot_loads.load(Ordering::Relaxed);
        block_on(session.execute_prepared(statement, Vec::new())).unwrap();
        assert_eq!(
            catalog.snapshot_loads.load(Ordering::Relaxed),
            loads_before_execute
        );
        assert!(Arc::ptr_eq(
            &pinned,
            session
                .prepared(statement)
                .unwrap()
                .catalog_snapshot()
                .unwrap()
        ));
        assert_eq!(catalog.submissions.load(Ordering::Relaxed), 1);

        let loads_before_text = catalog.snapshot_loads.load(Ordering::Relaxed);
        block_on(session.execute_text(WAREHOUSE_DDL, &config)).unwrap();
        assert_eq!(
            catalog.snapshot_loads.load(Ordering::Relaxed),
            loads_before_text + 1
        );
        assert_eq!(catalog.submissions.load(Ordering::Relaxed), 2);

        block_on(session.execute_text("USE u5", &config)).unwrap();
        assert_eq!(session.current_database(), CurrentDatabase::Fixture);
        assert!(session.fixture_database_selected());
        let error = session.prepare(WAREHOUSE_DDL, &config).unwrap_err();
        assert_eq!(error.class(), ErrorClass::UnsupportedStatement);
        assert_eq!(catalog.submissions.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn tpcc_profile_begin_is_pessimistic_si_while_legacy_profiles_stay_optimistic() {
        let snapshot = CatalogSnapshot::for_test_with_tables(&[table_schema("warehouse").unwrap()]);
        let catalog = Arc::new(FakeCatalog {
            submissions: AtomicU64::new(0),
            snapshot_loads: AtomicU64::new(0),
            snapshot: Mutex::new(Some(snapshot)),
            insert_statements: AtomicU64::new(0),
            insert_rows: AtomicU64::new(0),
            insert_mutations: AtomicU64::new(0),
        });
        let state = FakeState::new();
        let mut tpcc_config = config();
        tpcc_config.tpcc.enabled = true;
        let mut tpcc_session =
            session_with_catalog(Arc::clone(&state), Arc::clone(&catalog), &tpcc_config);
        tpcc_session.init_database("tpcc").unwrap();
        block_on(tpcc_session.execute_text("START TRANSACTION", &tpcc_config)).unwrap();
        let request = state.begin_requests.lock().unwrap()[0];
        assert_eq!(request.mode(), TransactionMode::Pessimistic);
        assert_eq!(
            request.isolation_level(),
            kvproto::kvrpcpb::IsolationLevel::Si
        );
        assert!(matches!(
            tpcc_session.transaction,
            Transaction::Active {
                tpcc: Some(_),
                failed: false,
                ..
            }
        ));
        block_on(tpcc_session.execute_text("ROLLBACK", &tpcc_config)).unwrap();

        let disabled_state = FakeState::new();
        let disabled_config = config();
        let mut disabled_session =
            session_with_catalog(Arc::clone(&disabled_state), catalog, &disabled_config);
        disabled_session.init_database("tpcc").unwrap();
        block_on(disabled_session.execute_text("BEGIN", &disabled_config)).unwrap();
        let request = disabled_state.begin_requests.lock().unwrap()[0];
        assert_eq!(request.mode(), TransactionMode::Optimistic);
        assert_eq!(
            request.isolation_level(),
            kvproto::kvrpcpb::IsolationLevel::Si
        );
        assert!(matches!(
            disabled_session.transaction,
            Transaction::Active { tpcc: None, .. }
        ));
        block_on(disabled_session.execute_text("ROLLBACK", &disabled_config)).unwrap();

        let fixture_state = FakeState::new();
        let mut fixture_session = session(Arc::clone(&fixture_state), &tpcc_config);
        block_on(fixture_session.execute_text("USE u5", &tpcc_config)).unwrap();
        block_on(fixture_session.execute_text("BEGIN", &tpcc_config)).unwrap();
        assert_eq!(
            fixture_state.begin_requests.lock().unwrap()[0].mode(),
            TransactionMode::Optimistic
        );
        block_on(fixture_session.execute_text("ROLLBACK", &tpcc_config)).unwrap();
    }

    #[test]
    fn partitioned_tpcc_routing_persists_and_is_immutable_per_transaction() {
        let snapshot =
            CatalogSnapshot::for_test_with_fragmented_tables(&[table_schema("warehouse").unwrap()]);
        let catalog = Arc::new(FakeCatalog {
            submissions: AtomicU64::new(0),
            snapshot_loads: AtomicU64::new(0),
            snapshot: Mutex::new(Some(snapshot)),
            insert_statements: AtomicU64::new(0),
            insert_rows: AtomicU64::new(0),
            insert_mutations: AtomicU64::new(0),
        });
        let state = FakeState::with_group(
            crate::storage::local_txn::PinnedTableGroup::for_fragment_test(1, 1, 4, 1, 5),
        );
        let mut config = config();
        config.tpcc.enabled = true;
        let mut session = session_with_catalog(Arc::clone(&state), catalog, &config);
        session.init_database("tpcc").unwrap();

        assert_eq!(
            block_on(session.execute_text("BEGIN", &config))
                .unwrap_err()
                .class(),
            ErrorClass::InvalidSessionState
        );
        assert_eq!(state.begins.load(Ordering::Relaxed), 0);

        block_on(session.execute_text("SET SESSION tidb_table_group_routing_value = 13", &config))
            .unwrap();
        block_on(session.execute_text("BEGIN", &config)).unwrap();
        let request = state.begin_requests.lock().unwrap()[0];
        let route = request.table_group_route().unwrap();
        assert_eq!(route.keyspace_id(), 1);
        assert_eq!(route.table_group_id(), 1);
        assert_eq!(route.routing_value(), 13);
        assert_eq!(request.mode(), TransactionMode::Pessimistic);

        assert_eq!(
            block_on(
                session.execute_text("SET SESSION tidb_table_group_routing_value = 22", &config,)
            )
            .unwrap_err()
            .class(),
            ErrorClass::InvalidSessionState
        );
        block_on(session.execute_text("ROLLBACK", &config)).unwrap();

        block_on(session.execute_text("BEGIN", &config)).unwrap();
        assert_eq!(
            state.begin_requests.lock().unwrap()[1]
                .table_group_route()
                .unwrap()
                .routing_value(),
            13
        );
        block_on(session.execute_text("ROLLBACK", &config)).unwrap();

        block_on(session.execute_text("SET SESSION tidb_table_group_routing_value = 22", &config))
            .unwrap();
        block_on(session.execute_text("BEGIN", &config)).unwrap();
        assert_eq!(
            state.begin_requests.lock().unwrap()[2]
                .table_group_route()
                .unwrap()
                .routing_value(),
            22
        );
        block_on(session.execute_text("ROLLBACK", &config)).unwrap();
        assert_eq!(state.begins.load(Ordering::Relaxed), 3);
    }

    #[test]
    fn partitioned_tpcc_autocommit_reuses_the_session_route() {
        let snapshot =
            CatalogSnapshot::for_test_with_fragmented_tables(&[table_schema("item").unwrap()]);
        let catalog = Arc::new(FakeCatalog {
            submissions: AtomicU64::new(0),
            snapshot_loads: AtomicU64::new(0),
            snapshot: Mutex::new(Some(snapshot)),
            insert_statements: AtomicU64::new(0),
            insert_rows: AtomicU64::new(0),
            insert_mutations: AtomicU64::new(0),
        });
        let state = FakeState::with_group(
            crate::storage::local_txn::PinnedTableGroup::for_fragment_test(1, 1, 4, 1, 5),
        );
        let mut config = config();
        config.tpcc.enabled = true;
        let mut session = session_with_catalog(Arc::clone(&state), catalog, &config);
        session.init_database("tpcc").unwrap();

        block_on(session.execute_text("SET SESSION tidb_table_group_routing_value = 13", &config))
            .unwrap();
        assert_eq!(
            block_on(session.execute_text(ITEM_INSERT, &config))
                .unwrap()
                .affected_rows,
            1
        );
        assert_eq!(state.begins.load(Ordering::Relaxed), 1);
        assert_eq!(
            state.begin_requests.lock().unwrap()[0]
                .table_group_route()
                .unwrap()
                .routing_value(),
            13
        );

        assert_eq!(
            block_on(session.execute_text(ITEM_INSERT, &config))
                .unwrap()
                .affected_rows,
            1
        );
        assert_eq!(state.begins.load(Ordering::Relaxed), 2);
        assert_eq!(
            state.begin_requests.lock().unwrap()[1]
                .table_group_route()
                .unwrap()
                .routing_value(),
            13
        );
    }

    #[test]
    fn tpcc_context_installs_one_identity_and_rejects_catalog_drift() {
        use crate::embedded_sql::tpcc::run::inventory::TpccRunStatementId;

        let first_catalog =
            CatalogSnapshot::for_test_with_tables(&[table_schema("warehouse").unwrap()]);
        let later_catalog = CatalogSnapshot::for_test_with_sequential_table_versions(&[
            table_schema("warehouse").unwrap(),
        ]);
        let first_plan = LocalTpccPlan::compile(
            TpccRunStatementId::PaymentSelectWarehouse,
            Arc::clone(&first_catalog),
        )
        .unwrap();
        let later_plan =
            LocalTpccPlan::compile(TpccRunStatementId::PaymentSelectWarehouse, later_catalog)
                .unwrap();
        let catalog = Arc::new(FakeCatalog {
            submissions: AtomicU64::new(0),
            snapshot_loads: AtomicU64::new(0),
            snapshot: Mutex::new(Some(first_catalog)),
            insert_statements: AtomicU64::new(0),
            insert_rows: AtomicU64::new(0),
            insert_mutations: AtomicU64::new(0),
        });
        let state = FakeState::new();
        let mut config = config();
        config.tpcc.enabled = true;
        let mut session = session_with_catalog(Arc::clone(&state), catalog, &config);
        session.init_database("tpcc").unwrap();
        block_on(session.execute_text("BEGIN", &config)).unwrap();

        validate_tpcc_plan(&mut session.transaction, &first_plan).unwrap();
        validate_tpcc_plan(&mut session.transaction, &first_plan).unwrap();
        assert_eq!(state.locality_checks.load(Ordering::Relaxed), 2);
        let Transaction::Active {
            tpcc: Some(context),
            ..
        } = &session.transaction
        else {
            panic!("TPCC begin must install a transaction context");
        };
        assert!(
            context.catalog_identity() == Some(first_plan.catalog_identity()),
            "the first validated plan identity must remain installed"
        );

        let error = validate_tpcc_plan(&mut session.transaction, &later_plan).unwrap_err();
        assert!(matches!(
            error,
            Error::Catalog {
                kind: CatalogErrorKind::VersionConflict
            }
        ));
        assert_eq!(state.locality_checks.load(Ordering::Relaxed), 2);
        assert_eq!(session.state(), TransactionState::Failed);
        assert_eq!(
            block_on(session.execute_text("COMMIT", &config))
                .unwrap_err()
                .class(),
            ErrorClass::InvalidSessionState
        );
        block_on(session.execute_text("ROLLBACK", &config)).unwrap();
    }

    #[test]
    fn tpcc_locality_failures_happen_before_execution_and_poison_the_transaction() {
        use crate::embedded_sql::tpcc::run::inventory::TpccRunStatementId;

        let snapshot = CatalogSnapshot::for_test_with_tables(&[table_schema("warehouse").unwrap()]);
        let plan = LocalTpccPlan::compile(
            TpccRunStatementId::PaymentSelectWarehouse,
            Arc::clone(&snapshot),
        )
        .unwrap();
        let catalog = Arc::new(FakeCatalog {
            submissions: AtomicU64::new(0),
            snapshot_loads: AtomicU64::new(0),
            snapshot: Mutex::new(Some(snapshot)),
            insert_statements: AtomicU64::new(0),
            insert_rows: AtomicU64::new(0),
            insert_mutations: AtomicU64::new(0),
        });
        let mut config = config();
        config.tpcc.enabled = true;

        let wrong_pin = crate::storage::local_txn::PinnedTableGroup::for_test(1, 1, 2, 1);
        let wrong_pin_state = FakeState::with_group(wrong_pin);
        let mut wrong_pin_session =
            session_with_catalog(Arc::clone(&wrong_pin_state), Arc::clone(&catalog), &config);
        wrong_pin_session.init_database("tpcc").unwrap();
        block_on(wrong_pin_session.execute_text("BEGIN", &config)).unwrap();
        assert_eq!(
            validate_tpcc_plan(&mut wrong_pin_session.transaction, &plan)
                .unwrap_err()
                .class(),
            ErrorClass::InvalidSessionState
        );
        assert_eq!(wrong_pin_state.locality_checks.load(Ordering::Relaxed), 0);
        assert_eq!(wrong_pin_session.state(), TransactionState::Failed);
        block_on(wrong_pin_session.execute_text("ROLLBACK", &config)).unwrap();

        let stale_leader_state = FakeState::new();
        stale_leader_state
            .fail_locality
            .store(true, Ordering::Relaxed);
        let mut stale_leader_session =
            session_with_catalog(Arc::clone(&stale_leader_state), catalog, &config);
        stale_leader_session.init_database("tpcc").unwrap();
        block_on(stale_leader_session.execute_text("BEGIN", &config)).unwrap();
        assert_eq!(
            validate_tpcc_plan(&mut stale_leader_session.transaction, &plan)
                .unwrap_err()
                .class(),
            ErrorClass::LocalTransaction
        );
        assert_eq!(
            stale_leader_state.locality_checks.load(Ordering::Relaxed),
            1
        );
        assert_eq!(stale_leader_session.state(), TransactionState::Failed);
        block_on(stale_leader_session.execute_text("ROLLBACK", &config)).unwrap();
    }

    #[test]
    fn tpcc_undetermined_locality_and_close_cleanup_never_guess_rollback() {
        use crate::embedded_sql::tpcc::run::inventory::TpccRunStatementId;

        let snapshot = CatalogSnapshot::for_test_with_tables(&[table_schema("warehouse").unwrap()]);
        let plan = LocalTpccPlan::compile(
            TpccRunStatementId::PaymentSelectWarehouse,
            Arc::clone(&snapshot),
        )
        .unwrap();
        let catalog = Arc::new(FakeCatalog {
            submissions: AtomicU64::new(0),
            snapshot_loads: AtomicU64::new(0),
            snapshot: Mutex::new(Some(snapshot)),
            insert_statements: AtomicU64::new(0),
            insert_rows: AtomicU64::new(0),
            insert_mutations: AtomicU64::new(0),
        });
        let state = FakeState::new();
        state.undetermined_locality.store(true, Ordering::Relaxed);
        let mut config = config();
        config.tpcc.enabled = true;
        let mut tpcc_session = session_with_catalog(Arc::clone(&state), catalog, &config);
        tpcc_session.init_database("tpcc").unwrap();
        block_on(tpcc_session.execute_text("BEGIN", &config)).unwrap();

        assert_eq!(
            validate_tpcc_plan(&mut tpcc_session.transaction, &plan)
                .unwrap_err()
                .class(),
            ErrorClass::Undetermined
        );
        assert_eq!(tpcc_session.state(), TransactionState::Undetermined);
        assert_eq!(
            block_on(tpcc_session.execute_text("ROLLBACK", &config))
                .unwrap_err()
                .class(),
            ErrorClass::InvalidSessionState
        );
        block_on(tpcc_session.close()).unwrap();
        assert_eq!(tpcc_session.state(), TransactionState::Closed);
        assert_eq!(state.rollbacks.load(Ordering::Relaxed), 0);

        let cleanup_state = FakeState::new();
        cleanup_state
            .undetermined_rollback
            .store(true, Ordering::Relaxed);
        let mut cleanup_session = session(cleanup_state.clone(), &config);
        block_on(cleanup_session.execute_text("BEGIN", &config)).unwrap();
        assert_eq!(
            block_on(cleanup_session.close()).unwrap_err().class(),
            ErrorClass::Undetermined
        );
        assert_eq!(cleanup_session.state(), TransactionState::Undetermined);
        assert_eq!(cleanup_state.rollbacks.load(Ordering::Relaxed), 1);
        block_on(cleanup_session.close()).unwrap();
        assert_eq!(cleanup_session.state(), TransactionState::Closed);
        assert_eq!(cleanup_state.rollbacks.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn tpcc_session_evidence_distinguishes_timeout_rollback_and_deadlock_disconnect() {
        for (operation_error, disconnect) in [
            (TPCC_OPERATION_TIMEOUT, false),
            (TPCC_OPERATION_DEADLOCK, true),
        ] {
            let state = FakeState::new();
            state
                .tpcc_operation_error
                .store(operation_error, Ordering::Relaxed);
            let catalog = Arc::new(FakeCatalog {
                submissions: AtomicU64::new(0),
                snapshot_loads: AtomicU64::new(0),
                snapshot: Mutex::new(Some(CatalogSnapshot::for_test_with_tables(&[
                    table_schema("district").unwrap(),
                ]))),
                insert_statements: AtomicU64::new(0),
                insert_rows: AtomicU64::new(0),
                insert_mutations: AtomicU64::new(0),
            });
            let mut config = config();
            config.tpcc.enabled = true;
            let mut session = session_with_catalog(Arc::clone(&state), catalog, &config);
            session.init_database("tpcc").unwrap();
            let statement = prepare(&mut session, PAYMENT_UPDATE_DISTRICT, &config);
            block_on(session.execute_text("BEGIN", &config)).unwrap();

            let error = block_on(session.execute_prepared(
                statement,
                vec![
                    ParameterValue::Bytes(b"1.00".to_vec()),
                    ParameterValue::Signed(1),
                    ParameterValue::Signed(1),
                ],
            ))
            .unwrap_err();
            if operation_error == TPCC_OPERATION_TIMEOUT {
                assert!(matches!(error, Error::LockWaitTimeout { .. }));
            } else {
                assert!(matches!(error, Error::Deadlock { .. }));
            }
            assert_eq!(session.state(), TransactionState::Failed);

            let before_cleanup = session.evidence();
            assert_eq!(before_cleanup.tpcc_run_statements, 1);
            assert_eq!(before_cleanup.tpcc_run_transactions, 0);
            assert_eq!(
                before_cleanup.tpcc_run_lock_wait_timeouts,
                u64::from(operation_error == TPCC_OPERATION_TIMEOUT)
            );
            assert_eq!(
                before_cleanup.tpcc_run_deadlocks,
                u64::from(operation_error == TPCC_OPERATION_DEADLOCK)
            );

            if disconnect {
                block_on(session.close()).unwrap();
            } else {
                block_on(session.execute_text("ROLLBACK", &config)).unwrap();
            }
            let after_cleanup = session.evidence();
            assert_eq!(after_cleanup.tpcc_run_transactions, 1);
            assert_eq!(after_cleanup.tpcc_run_cleanups, 1);
            assert_eq!(after_cleanup.tpcc_run_rollbacks, u64::from(!disconnect));
            assert_eq!(after_cleanup.tpcc_run_disconnects, u64::from(disconnect));
            assert_eq!(after_cleanup.tpcc_run_undetermined, 0);
            assert!(!after_cleanup.invalid);
        }
    }

    #[test]
    fn tpcc_session_undetermined_statement_records_one_terminal_outcome() {
        let state = FakeState::new();
        state.undetermined_locality.store(true, Ordering::Relaxed);
        let catalog = Arc::new(FakeCatalog {
            submissions: AtomicU64::new(0),
            snapshot_loads: AtomicU64::new(0),
            snapshot: Mutex::new(Some(CatalogSnapshot::for_test_with_tables(&[
                table_schema("district").unwrap(),
            ]))),
            insert_statements: AtomicU64::new(0),
            insert_rows: AtomicU64::new(0),
            insert_mutations: AtomicU64::new(0),
        });
        let mut config = config();
        config.tpcc.enabled = true;
        let mut session = session_with_catalog(Arc::clone(&state), catalog, &config);
        session.init_database("tpcc").unwrap();
        let statement = prepare(&mut session, PAYMENT_UPDATE_DISTRICT, &config);
        block_on(session.execute_text("BEGIN", &config)).unwrap();

        assert_eq!(
            block_on(session.execute_prepared(
                statement,
                vec![
                    ParameterValue::Bytes(b"1.00".to_vec()),
                    ParameterValue::Signed(1),
                    ParameterValue::Signed(1),
                ],
            ))
            .unwrap_err()
            .class(),
            ErrorClass::Undetermined
        );
        assert_eq!(session.state(), TransactionState::Undetermined);
        assert_eq!(state.rollbacks.load(Ordering::Relaxed), 0);
        assert_eq!(
            session.evidence(),
            crate::embedded_sql::types::EvidenceSnapshot {
                prepared_statements: 1,
                prepared_executions: 1,
                errors: 1,
                tpcc_run_statements: 1,
                tpcc_run_transactions: 1,
                tpcc_run_undetermined: 1,
                ..crate::embedded_sql::types::EvidenceSnapshot::default()
            }
        );

        block_on(session.close()).unwrap();
        assert_eq!(session.state(), TransactionState::Closed);
        assert_eq!(session.evidence().tpcc_run_transactions, 1);
        assert_eq!(state.rollbacks.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn tpcc_sql_near_miss_matrix_fails_before_catalog_load_or_transaction_begin() {
        let state = FakeState::new();
        let catalog = Arc::new(FakeCatalog {
            submissions: AtomicU64::new(0),
            snapshot_loads: AtomicU64::new(0),
            snapshot: Mutex::new(Some(CatalogSnapshot::for_test_with_tables(&[
                table_schema("district").unwrap(),
                table_schema("warehouse").unwrap(),
            ]))),
            insert_statements: AtomicU64::new(0),
            insert_rows: AtomicU64::new(0),
            insert_mutations: AtomicU64::new(0),
        });
        let mut config = config();
        config.tpcc.enabled = true;
        let mut session = session_with_catalog(Arc::clone(&state), Arc::clone(&catalog), &config);
        session.init_database("tpcc").unwrap();
        let snapshot_loads = catalog.snapshot_loads.load(Ordering::Relaxed);

        let near_misses = [
            ("SELECT (", ErrorClass::Parse),
            (
                "SELECT sum(d_ytd) - min(w_ytd) diff FROM district, warehouse WHERE d_w_id = w_id AND w_id = ? GROUP BY d_w_id",
                ErrorClass::UnsupportedStatement,
            ),
            (
                "SELECT d_next_o_id FROM warehouse WHERE d_w_id = ? AND d_id = ?",
                ErrorClass::UnsupportedStatement,
            ),
            (
                "SELECT d_next_o_id FROM district WHERE d_w_id = ?",
                ErrorClass::UnsupportedStatement,
            ),
            (
                "SELECT c_id FROM customer WHERE c_w_id = ? AND c_d_id = ? AND c_last = ? ORDER BY c_last",
                ErrorClass::UnsupportedStatement,
            ),
            (
                "SELECT ol_d_id, COUNT(ol_amount) FROM order_line WHERE (ol_w_id, ol_d_id, ol_o_id) IN ((?,?,?),(?,?,?),(?,?,?),(?,?,?),(?,?,?),(?,?,?),(?,?,?),(?,?,?),(?,?,?),(?,?,?)) GROUP BY ol_d_id",
                ErrorClass::UnsupportedStatement,
            ),
            (
                "SELECT COUNT(DISTINCT (s_i_id)) stock_count FROM order_line, stock WHERE ol_w_id = ? AND ol_d_id = ? AND ol_o_id < ? AND ol_o_id >= ? - 20 AND s_w_id = ? AND s_i_id = ol_i_id AND s_quantity < ?",
                ErrorClass::UnsupportedStatement,
            ),
        ];
        for (near_miss, expected_class) in near_misses {
            let error = block_on(session.execute_text(near_miss, &config)).unwrap_err();
            assert_eq!(error.class(), expected_class);
            assert!(!format!("{error:?}").contains(near_miss));
        }
        assert_eq!(
            catalog.snapshot_loads.load(Ordering::Relaxed),
            snapshot_loads
        );
        assert_eq!(state.begins.load(Ordering::Relaxed), 0);
        assert_eq!(state.commits.load(Ordering::Relaxed), 0);
        assert_eq!(state.rollbacks.load(Ordering::Relaxed), 0);
        assert_eq!(state.locality_checks.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn tpcc_insert_executes_with_the_pinned_snapshot_and_records_one_pc() {
        let state = FakeState::new();
        let catalog = Arc::new(FakeCatalog {
            submissions: AtomicU64::new(0),
            snapshot_loads: AtomicU64::new(0),
            snapshot: Mutex::new(Some(CatalogSnapshot::for_test_with_tables(&[
                table_schema("item").unwrap(),
            ]))),
            insert_statements: AtomicU64::new(0),
            insert_rows: AtomicU64::new(0),
            insert_mutations: AtomicU64::new(0),
        });
        let config = config();
        let mut session = session_with_catalog(Arc::clone(&state), Arc::clone(&catalog), &config);

        let error = session.prepare(ITEM_INSERT, &config).unwrap_err();
        assert!(matches!(
            error,
            Error::Catalog {
                kind: CatalogErrorKind::NoDatabaseSelected
            }
        ));
        assert_eq!(catalog.snapshot_loads.load(Ordering::Relaxed), 0);

        block_on(session.execute_text("USE u5", &config)).unwrap();
        assert_eq!(
            session.prepare(ITEM_INSERT, &config).unwrap_err().class(),
            ErrorClass::UnsupportedStatement
        );
        assert_eq!(catalog.snapshot_loads.load(Ordering::Relaxed), 0);

        session.init_database("tpcc").unwrap();
        let statement = prepare(&mut session, ITEM_INSERT, &config);
        assert!(matches!(
            &session.prepared(statement).unwrap().plan,
            PhysicalPlan::TpccInsert(_)
        ));
        let pinned = Arc::clone(
            session
                .prepared(statement)
                .unwrap()
                .catalog_snapshot()
                .unwrap(),
        );
        assert_eq!(catalog.snapshot_loads.load(Ordering::Relaxed), 2);

        *catalog.snapshot.lock().unwrap() =
            Some(CatalogSnapshot::for_test_with_tables(&[table_schema(
                "item",
            )
            .unwrap()]));
        let loads_before_execute = catalog.snapshot_loads.load(Ordering::Relaxed);
        let result = block_on(session.execute_prepared(statement, Vec::new())).unwrap();
        assert_eq!(result.affected_rows, 1);
        assert_eq!(
            catalog.snapshot_loads.load(Ordering::Relaxed),
            loads_before_execute
        );
        assert!(Arc::ptr_eq(
            &pinned,
            session
                .prepared(statement)
                .unwrap()
                .catalog_snapshot()
                .unwrap()
        ));

        let result = block_on(session.execute_text(ITEM_INSERT, &config)).unwrap();
        assert_eq!(result.affected_rows, 1);
        assert_eq!(
            catalog.snapshot_loads.load(Ordering::Relaxed),
            loads_before_execute + 1
        );
        assert_eq!(state.begins.load(Ordering::Relaxed), 2);
        assert_eq!(state.commits.load(Ordering::Relaxed), 2);
        assert_eq!(state.rollbacks.load(Ordering::Relaxed), 0);
        assert_eq!(catalog.submissions.load(Ordering::Relaxed), 0);
        assert_eq!(catalog.insert_statements.load(Ordering::Relaxed), 2);
        assert_eq!(catalog.insert_rows.load(Ordering::Relaxed), 2);
        assert_eq!(catalog.insert_mutations.load(Ordering::Relaxed), 2);
        assert_eq!(session.state(), TransactionState::Idle);
    }

    #[test]
    fn tpcc_insert_rejects_autocommit_off_and_explicit_transaction_before_begin() {
        let state = FakeState::new();
        let catalog = Arc::new(FakeCatalog {
            submissions: AtomicU64::new(0),
            snapshot_loads: AtomicU64::new(0),
            snapshot: Mutex::new(Some(CatalogSnapshot::for_test_with_tables(&[
                table_schema("item").unwrap(),
            ]))),
            insert_statements: AtomicU64::new(0),
            insert_rows: AtomicU64::new(0),
            insert_mutations: AtomicU64::new(0),
        });
        let config = config();
        let mut session = session_with_catalog(Arc::clone(&state), catalog, &config);
        session.init_database("tpcc").unwrap();
        let statement = prepare(&mut session, ITEM_INSERT, &config);

        block_on(session.execute_text("SET autocommit = 0", &config)).unwrap();
        assert_eq!(
            block_on(session.execute_prepared(statement, Vec::new()))
                .unwrap_err()
                .class(),
            ErrorClass::InvalidSessionState
        );
        assert_eq!(state.begins.load(Ordering::Relaxed), 0);
        assert_eq!(state.commits.load(Ordering::Relaxed), 0);
        assert_eq!(state.rollbacks.load(Ordering::Relaxed), 0);

        block_on(session.execute_text("SET autocommit = 1", &config)).unwrap();
        block_on(session.execute_text("BEGIN", &config)).unwrap();
        let begins_before_insert = state.begins.load(Ordering::Relaxed);
        assert_eq!(
            block_on(session.execute_prepared(statement, Vec::new()))
                .unwrap_err()
                .class(),
            ErrorClass::InvalidSessionState
        );
        assert_eq!(state.begins.load(Ordering::Relaxed), begins_before_insert);
        assert_eq!(state.commits.load(Ordering::Relaxed), 0);
        block_on(session.execute_text("ROLLBACK", &config)).unwrap();
    }

    #[test]
    fn tpcc_determined_failure_keeps_connection_reusable() {
        let state = FakeState::new();
        let catalog = Arc::new(FakeCatalog {
            submissions: AtomicU64::new(0),
            snapshot_loads: AtomicU64::new(0),
            snapshot: Mutex::new(Some(CatalogSnapshot::for_test_with_tables(&[
                table_schema("item").unwrap(),
            ]))),
            insert_statements: AtomicU64::new(0),
            insert_rows: AtomicU64::new(0),
            insert_mutations: AtomicU64::new(0),
        });
        let config = config();
        let mut session = session_with_catalog(Arc::clone(&state), Arc::clone(&catalog), &config);
        session.init_database("tpcc").unwrap();
        let statement = prepare(&mut session, ITEM_INSERT, &config);
        state.fail_operation.store(true, Ordering::Relaxed);

        assert_eq!(
            block_on(session.execute_prepared(statement, Vec::new()))
                .unwrap_err()
                .class(),
            ErrorClass::Shutdown
        );
        assert_eq!(session.state(), TransactionState::Idle);
        assert_eq!(state.rollbacks.load(Ordering::Relaxed), 1);
        assert_eq!(catalog.insert_statements.load(Ordering::Relaxed), 0);

        state.fail_operation.store(false, Ordering::Relaxed);
        assert_eq!(
            block_on(session.execute_prepared(statement, Vec::new()))
                .unwrap()
                .affected_rows,
            1
        );
        assert_eq!(session.state(), TransactionState::Idle);
        assert_eq!(catalog.insert_statements.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn tpcc_undetermined_commit_is_terminal_without_rollback_or_success_evidence() {
        let state = FakeState::new();
        state.undetermined_commit.store(true, Ordering::Relaxed);
        let catalog = Arc::new(FakeCatalog {
            submissions: AtomicU64::new(0),
            snapshot_loads: AtomicU64::new(0),
            snapshot: Mutex::new(Some(CatalogSnapshot::for_test_with_tables(&[
                table_schema("item").unwrap(),
            ]))),
            insert_statements: AtomicU64::new(0),
            insert_rows: AtomicU64::new(0),
            insert_mutations: AtomicU64::new(0),
        });
        let config = config();
        let mut session = session_with_catalog(Arc::clone(&state), Arc::clone(&catalog), &config);
        session.init_database("tpcc").unwrap();
        let statement = prepare(&mut session, ITEM_INSERT, &config);

        assert_eq!(
            block_on(session.execute_prepared(statement, Vec::new()))
                .unwrap_err()
                .class(),
            ErrorClass::Undetermined
        );
        assert_eq!(session.state(), TransactionState::Undetermined);
        assert_eq!(state.rollbacks.load(Ordering::Relaxed), 0);
        assert_eq!(catalog.insert_statements.load(Ordering::Relaxed), 0);
        assert_eq!(
            block_on(session.execute_prepared(statement, Vec::new()))
                .unwrap_err()
                .class(),
            ErrorClass::InvalidSessionState
        );
    }

    #[test]
    fn canonical_ddl_stays_fail_closed_before_worker_integration() {
        let state = FakeState::new();
        let config = config();
        let mut session = session(Arc::clone(&state), &config);

        let error = block_on(session.execute_text("CREATE DATABASE tpcc", &config)).unwrap_err();

        assert_eq!(error.class(), ErrorClass::UnsupportedStatement);
        assert_eq!(state.begins.load(Ordering::Relaxed), 0);
        assert_eq!(state.commits.load(Ordering::Relaxed), 0);
        assert_eq!(state.rollbacks.load(Ordering::Relaxed), 0);
        assert_eq!(session.state(), TransactionState::Idle);
    }

    #[test]
    fn cancelled_session_future_drops_active_transaction_for_u4_cleanup() {
        let config = config();
        let state = FakeState::new();
        let drops = Arc::new(AtomicU64::new(0));
        let mut session = session(state, &config);
        session.transaction = Transaction::Active {
            transaction: Box::new(DropAwareTransaction {
                drops: Arc::clone(&drops),
                group: crate::storage::local_txn::PinnedTableGroup::for_test(42, 1, 1, 7),
            }),
            tpcc: None,
            sysbench: None,
            failed: false,
        };
        let connection = async move {
            let _session = session;
            futures::future::pending::<()>().await;
        };

        drop(connection);

        assert_eq!(drops.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn autocommit_and_explicit_transactions_preserve_commit_and_rollback() {
        let state = FakeState::new();
        let config = config();
        let mut session = session(Arc::clone(&state), &config);
        let put = prepare(
            &mut session,
            "INSERT INTO u5_kv (k, v) VALUES (?, ?)",
            &config,
        );

        block_on(session.execute_prepared(
            put,
            vec![
                ParameterValue::Bytes(b"key".to_vec()),
                ParameterValue::Bytes(b"first".to_vec()),
            ],
        ))
        .unwrap();
        assert_eq!(*state.value.lock().unwrap(), Some(b"first".to_vec()));
        assert_eq!(session.state(), TransactionState::Idle);

        block_on(session.execute_text("BEGIN", &config)).unwrap();
        assert_eq!(
            block_on(session.execute_text("BEGIN", &config))
                .unwrap_err()
                .class(),
            ErrorClass::InvalidSessionState
        );
        block_on(session.execute_prepared(
            put,
            vec![
                ParameterValue::Bytes(b"key".to_vec()),
                ParameterValue::Bytes(b"second".to_vec()),
            ],
        ))
        .unwrap();
        assert_eq!(*state.value.lock().unwrap(), Some(b"first".to_vec()));
        block_on(session.execute_text("ROLLBACK", &config)).unwrap();
        assert_eq!(*state.value.lock().unwrap(), Some(b"first".to_vec()));

        block_on(session.execute_text("BEGIN", &config)).unwrap();
        block_on(session.execute_prepared(
            put,
            vec![
                ParameterValue::Bytes(b"key".to_vec()),
                ParameterValue::Bytes(b"third".to_vec()),
            ],
        ))
        .unwrap();
        block_on(session.execute_text("COMMIT", &config)).unwrap();
        assert_eq!(*state.value.lock().unwrap(), Some(b"third".to_vec()));
        assert_eq!(
            block_on(session.execute_text("COMMIT", &config))
                .unwrap_err()
                .class(),
            ErrorClass::InvalidSessionState
        );
    }

    #[test]
    fn tpcc_check_04_is_read_only_autocommit_only_and_handles_empty_scan() {
        const CHECK_04: &str = "SELECT count(*) FROM (SELECT o_d_id, SUM(o_ol_cnt) sm1, MAX(cn) as cn FROM orders,(SELECT ol_d_id, COUNT(*) cn FROM order_line WHERE ol_w_id = ? GROUP BY ol_d_id) ol WHERE o_w_id = ? AND ol_d_id=o_d_id GROUP BY o_d_id) t1 WHERE sm1<>cn";
        let state = FakeState::new();
        let snapshot = CatalogSnapshot::for_test_with_tables(&[
            table_schema("orders").unwrap(),
            table_schema("order_line").unwrap(),
        ]);
        let catalog = Arc::new(FakeCatalog {
            submissions: AtomicU64::new(0),
            snapshot_loads: AtomicU64::new(0),
            snapshot: Mutex::new(Some(snapshot)),
            insert_statements: AtomicU64::new(0),
            insert_rows: AtomicU64::new(0),
            insert_mutations: AtomicU64::new(0),
        });
        let config = config();
        let mut session = session_with_catalog(state.clone(), catalog, &config);
        session.init_database("tpcc").unwrap();
        let statement = prepare(&mut session, CHECK_04, &config);

        let result = block_on(session.execute_prepared(
            statement,
            vec![ParameterValue::Signed(1), ParameterValue::Signed(1)],
        ))
        .unwrap();
        assert_eq!(result.rows, vec![vec![OutputValue::Signed(0)]]);
        assert_eq!(session.state(), TransactionState::Idle);
        assert_eq!(state.begins.load(Ordering::Relaxed), 1);
        assert_eq!(state.commits.load(Ordering::Relaxed), 1);
        assert_eq!(state.rollbacks.load(Ordering::Relaxed), 0);

        block_on(session.execute_text("SET autocommit = 0", &config)).unwrap();
        assert_eq!(
            block_on(session.execute_prepared(
                statement,
                vec![ParameterValue::Signed(1), ParameterValue::Signed(1)],
            ))
            .unwrap_err()
            .class(),
            ErrorClass::InvalidSessionState
        );
        assert_eq!(state.begins.load(Ordering::Relaxed), 1);

        block_on(session.execute_text("BEGIN", &config)).unwrap();
        assert_eq!(
            block_on(session.execute_prepared(
                statement,
                vec![ParameterValue::Signed(1), ParameterValue::Signed(1)],
            ))
            .unwrap_err()
            .class(),
            ErrorClass::InvalidSessionState
        );
        block_on(session.execute_text("ROLLBACK", &config)).unwrap();
        assert_eq!(state.rollbacks.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn autocommit_off_retains_one_transaction_until_commit() {
        let state = FakeState::new();
        let config = config();
        let mut session = session(Arc::clone(&state), &config);
        let put = prepare(
            &mut session,
            "INSERT INTO u5_kv (k, v) VALUES (?, ?)",
            &config,
        );

        block_on(session.execute_text("SET autocommit = 0", &config)).unwrap();
        assert!(!session.autocommit());
        block_on(session.execute_prepared(
            put,
            vec![
                ParameterValue::Bytes(b"key".to_vec()),
                ParameterValue::Bytes(b"pending".to_vec()),
            ],
        ))
        .unwrap();
        assert_eq!(session.state(), TransactionState::Active);
        assert_eq!(*state.value.lock().unwrap(), None);

        block_on(session.execute_text("SET autocommit = 1", &config)).unwrap();
        assert!(session.autocommit());
        assert_eq!(session.state(), TransactionState::Idle);
        assert_eq!(*state.value.lock().unwrap(), Some(b"pending".to_vec()));
    }

    #[test]
    fn failed_transaction_accepts_only_rollback() {
        let state = FakeState::new();
        let config = config();
        let mut session = session(Arc::clone(&state), &config);
        let get = prepare(&mut session, "SELECT v FROM u5_kv WHERE k = ?", &config);
        block_on(session.execute_text("BEGIN", &config)).unwrap();
        state.fail_operation.store(true, Ordering::Relaxed);

        assert_eq!(
            block_on(session.execute_prepared(get, vec![ParameterValue::Bytes(b"key".to_vec())]))
                .unwrap_err()
                .class(),
            ErrorClass::Shutdown
        );
        assert_eq!(session.state(), TransactionState::Failed);
        assert_eq!(
            block_on(session.execute_text("COMMIT", &config))
                .unwrap_err()
                .class(),
            ErrorClass::InvalidSessionState
        );
        block_on(session.execute_text("ROLLBACK", &config)).unwrap();
        assert_eq!(session.state(), TransactionState::Idle);
        assert_eq!(state.rollbacks.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn undetermined_commit_is_terminal_and_disconnect_does_not_rollback() {
        let state = FakeState::new();
        let config = config();
        let mut session = session(Arc::clone(&state), &config);
        let put = prepare(
            &mut session,
            "INSERT INTO u5_kv (k, v) VALUES (?, ?)",
            &config,
        );
        state.undetermined_commit.store(true, Ordering::Relaxed);

        let error = block_on(session.execute_prepared(
            put,
            vec![
                ParameterValue::Bytes(b"key".to_vec()),
                ParameterValue::Bytes(b"value".to_vec()),
            ],
        ))
        .unwrap_err();
        assert_eq!(error.class(), ErrorClass::Undetermined);
        assert_eq!(session.state(), TransactionState::Undetermined);
        assert_eq!(
            block_on(session.execute_text("SELECT v FROM u5_kv WHERE k = 'key'", &config))
                .unwrap_err()
                .class(),
            ErrorClass::InvalidSessionState
        );
        block_on(session.close()).unwrap();
        assert_eq!(session.state(), TransactionState::Closed);
        assert_eq!(state.rollbacks.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn disconnect_clears_prepared_state_and_rolls_back_active_work() {
        let state = FakeState::new();
        let config = config();
        let mut session = session(Arc::clone(&state), &config);
        let put = prepare(
            &mut session,
            "INSERT INTO u5_kv (k, v) VALUES (?, ?)",
            &config,
        );
        block_on(session.execute_text("USE u5", &config)).unwrap();
        assert!(session.fixture_database_selected());
        block_on(session.execute_text("BEGIN", &config)).unwrap();
        block_on(session.execute_prepared(
            put,
            vec![
                ParameterValue::Bytes(b"key".to_vec()),
                ParameterValue::Bytes(b"pending".to_vec()),
            ],
        ))
        .unwrap();

        block_on(session.close()).unwrap();
        assert_eq!(session.state(), TransactionState::Closed);
        assert_eq!(session.prepared_statement_count(), 0);
        assert_eq!(state.rollbacks.load(Ordering::Relaxed), 1);
        assert_eq!(*state.value.lock().unwrap(), None);
    }
}
