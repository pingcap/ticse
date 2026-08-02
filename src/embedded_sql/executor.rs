// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    borrow::Cow,
    convert::TryFrom,
    fmt::{self, Debug, Formatter},
    sync::Arc,
    time::Instant,
};

use api_version::ApiV2;
use chrono::{NaiveDate, NaiveDateTime};
use futures::future::BoxFuture;
use kvproto::kvrpcpb::IsolationLevel;
use tidb_query_datatype::codec::mysql::{Decimal, Time};
use txn_types::{Key, KvPair, TimeStamp};

use super::{
    catalog::{CatalogExecutionHandle, snapshot::CatalogSnapshot},
    config::Config,
    error::{Error, Result},
    metrics::{
        EMBEDDED_SQL_DURATION_SECONDS, EMBEDDED_SQL_OPERATION_TOTAL,
        EMBEDDED_SQL_TPCC_CHECKS_TOTAL, EMBEDDED_SQL_TPCC_DURATION_SECONDS,
        EMBEDDED_SQL_TPCC_OPERATIONS_TOTAL,
    },
    plan::{
        BoundOperand, ParameterKind, ParameterMetadata, PhysicalPlan, PreparedTemplate,
        ResultColumn, ResultMetadata,
    },
    sysbench::{
        execution::{self as sysbench_execution, SysbenchTransaction},
        inventory::SysbenchParameterType,
    },
    tpcc::{
        check::{self, MAX_TPCC_WAREHOUSE_ID},
        run::{
            coordinator::TpccRunTransaction,
            inventory::ParameterType as RunParameterType,
            value::{TypedParameters, TypedQueryResult},
        },
        schema::ValidatedDdl,
    },
    types::{DdlErrorKind, ErrorClass, FIXTURE_KEY_PREFIX, RowErrorKind},
};
use crate::storage::{
    local_txn::{
        BeginRequest, CommitKind, LocalTransaction, LocalTransactionHandle,
        PessimisticLockBatchResult, PessimisticLockRequest, PinnedTableGroup, PostApplyPinStatus,
        ScanRequest, TransactionMode,
    },
    table_group_codec::Datum,
};

#[derive(Clone)]
pub(crate) enum ParameterValue {
    Bytes(Vec<u8>),
    Signed(i64),
    Unsigned(u64),
    Double(f64),
    Datetime(Vec<u8>),
    Null,
}

impl PartialEq for ParameterValue {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Bytes(left), Self::Bytes(right))
            | (Self::Datetime(left), Self::Datetime(right)) => left == right,
            (Self::Signed(left), Self::Signed(right)) => left == right,
            (Self::Unsigned(left), Self::Unsigned(right)) => left == right,
            (Self::Double(left), Self::Double(right)) => left.to_bits() == right.to_bits(),
            (Self::Null, Self::Null) => true,
            _ => false,
        }
    }
}

impl Eq for ParameterValue {}

impl Debug for ParameterValue {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bytes(value) => formatter
                .debug_struct("Bytes")
                .field("length", &value.len())
                .finish(),
            Self::Signed(_) => formatter.write_str("Signed(<redacted>)"),
            Self::Unsigned(_) => formatter.write_str("Unsigned(<redacted>)"),
            Self::Double(_) => formatter.write_str("Double(<redacted>)"),
            Self::Datetime(value) => formatter
                .debug_struct("Datetime")
                .field("length", &value.len())
                .finish(),
            Self::Null => formatter.write_str("Null"),
        }
    }
}

#[derive(Clone)]
pub(crate) enum OutputValue {
    Bytes(Vec<u8>),
    Utf8(&'static str),
    Text(Vec<u8>),
    Decimal(Decimal),
    Double(f64),
    Signed(i64),
    DateTime(NaiveDateTime),
    Null,
}

impl PartialEq for OutputValue {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Bytes(left), Self::Bytes(right)) => left == right,
            (Self::Utf8(left), Self::Utf8(right)) => left == right,
            (Self::Text(left), Self::Text(right)) => left == right,
            (Self::DateTime(left), Self::DateTime(right)) => left == right,
            (Self::Decimal(left), Self::Decimal(right)) => left == right,
            (Self::Double(left), Self::Double(right)) => left.to_bits() == right.to_bits(),
            (Self::Signed(left), Self::Signed(right)) => left == right,
            (Self::Null, Self::Null) => true,
            _ => false,
        }
    }
}

impl Eq for OutputValue {}

impl Debug for OutputValue {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bytes(value) => formatter
                .debug_struct("Bytes")
                .field("length", &value.len())
                .finish(),
            Self::Utf8(_) => formatter.write_str("Utf8(<redacted>)"),
            Self::Text(value) => formatter
                .debug_struct("Text")
                .field("length", &value.len())
                .finish(),
            Self::Decimal(_) => formatter.write_str("Decimal(<redacted>)"),
            Self::Double(_) => formatter.write_str("Double(<redacted>)"),
            Self::Signed(_) => formatter.write_str("Signed(<redacted>)"),
            Self::DateTime(_) => formatter.write_str("DateTime(<redacted>)"),
            Self::Null => formatter.write_str("Null"),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum QueryResultColumns {
    Static(&'static [ResultColumn]),
    Shared(Arc<[ResultColumn]>),
}

impl QueryResultColumns {
    pub(crate) fn as_slice(&self) -> &[ResultColumn] {
        match self {
            Self::Static(columns) => columns,
            Self::Shared(columns) => columns,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct QueryResult {
    pub(crate) affected_rows: u64,
    pub(crate) columns: QueryResultColumns,
    pub(crate) rows: Vec<Vec<OutputValue>>,
}

impl QueryResult {
    pub(crate) fn affected(affected_rows: u64) -> Self {
        Self {
            affected_rows,
            columns: QueryResultColumns::Static(&[]),
            rows: Vec::new(),
        }
    }

    fn point_get(metadata: ResultMetadata, value: Option<Vec<u8>>) -> Self {
        let rows = value
            .map(|value| vec![vec![OutputValue::Bytes(value)]])
            .unwrap_or_default();
        Self {
            affected_rows: 0,
            columns: QueryResultColumns::Static(metadata.columns),
            rows,
        }
    }

    pub(crate) fn explain(columns: &'static [ResultColumn], operator: &'static str) -> Self {
        Self {
            affected_rows: 0,
            columns: QueryResultColumns::Static(columns),
            rows: vec![vec![OutputValue::Utf8(operator)]],
        }
    }

    pub(crate) fn columns(&self) -> &[ResultColumn] {
        self.columns.as_slice()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CommitEvidence {
    ReadOnly,
    OnePhase { post_apply_pin: PostApplyPinStatus },
}

/// One in-process U4 transaction owned by a SQL session.
///
/// Dropping a determined active value must discard optimistic memory and
/// schedule any pessimistic cleanup. The listener deadline relies on this U4
/// invariant when it cancels a session that cannot finish async rollback.
pub(crate) trait ExecutionTransaction: Send {
    fn start_ts(&self) -> TimeStamp;
    fn group(&self) -> &PinnedTableGroup;
    fn validate_locality(&self) -> Result<()>;
    fn keyspace_id(&self) -> u32;
    fn get(&mut self, key: Key) -> BoxFuture<'_, Result<Option<Vec<u8>>>>;
    fn scan(&mut self, request: ScanRequest) -> BoxFuture<'_, Result<Vec<KvPair>>>;
    fn acquire_pessimistic_locks(
        &mut self,
        request: PessimisticLockRequest,
    ) -> BoxFuture<'_, Result<PessimisticLockBatchResult>>;
    fn put(&mut self, key: Key, value: Vec<u8>) -> Result<()>;
    fn insert(&mut self, key: Key, value: Vec<u8>) -> Result<()>;
    fn delete(&mut self, key: Key) -> Result<()>;
    fn commit(self: Box<Self>) -> BoxFuture<'static, Result<CommitEvidence>>;
    fn rollback(self: Box<Self>) -> BoxFuture<'static, Result<()>>;
}

pub(crate) trait ExecutionApi: Send + Sync {
    fn begin(&self, request: BeginRequest) -> BoxFuture<'_, Result<Box<dyn ExecutionTransaction>>>;
}

struct U4ExecutionApi {
    handle: LocalTransactionHandle,
}

struct U4ExecutionTransaction {
    transaction: Box<dyn LocalTransaction>,
    tpcc_run: bool,
}

impl ExecutionApi for U4ExecutionApi {
    fn begin(&self, request: BeginRequest) -> BoxFuture<'_, Result<Box<dyn ExecutionTransaction>>> {
        Box::pin(async move {
            let tpcc_run = request.mode() == TransactionMode::Pessimistic;
            let transaction = self.handle.begin(request).await?;
            Ok(Box::new(U4ExecutionTransaction {
                transaction,
                tpcc_run,
            }) as Box<dyn ExecutionTransaction>)
        })
    }
}

impl ExecutionTransaction for U4ExecutionTransaction {
    fn start_ts(&self) -> TimeStamp {
        self.transaction.start_ts()
    }

    fn group(&self) -> &PinnedTableGroup {
        self.transaction.group()
    }

    fn validate_locality(&self) -> Result<()> {
        self.transaction.validate_locality().map_err(Error::from)
    }

    fn keyspace_id(&self) -> u32 {
        self.transaction.group().keyspace_id()
    }

    fn get(&mut self, key: Key) -> BoxFuture<'_, Result<Option<Vec<u8>>>> {
        Box::pin(async move {
            let started = Instant::now();
            let result = self.transaction.get(key).await.map_err(Error::from);
            if self.tpcc_run {
                EMBEDDED_SQL_DURATION_SECONDS
                    .read
                    .observe(started.elapsed().as_secs_f64());
            }
            result
        })
    }

    fn scan(&mut self, request: ScanRequest) -> BoxFuture<'_, Result<Vec<KvPair>>> {
        Box::pin(async move {
            let started = Instant::now();
            let result = self.transaction.scan(request).await.map_err(Error::from);
            if self.tpcc_run {
                EMBEDDED_SQL_DURATION_SECONDS
                    .read
                    .observe(started.elapsed().as_secs_f64());
            }
            result
        })
    }

    fn acquire_pessimistic_locks(
        &mut self,
        request: PessimisticLockRequest,
    ) -> BoxFuture<'_, Result<PessimisticLockBatchResult>> {
        Box::pin(async move {
            let started = Instant::now();
            let result = self
                .transaction
                .acquire_pessimistic_locks(request)
                .await
                .map_err(map_pessimistic_lock_error);
            if self.tpcc_run {
                EMBEDDED_SQL_DURATION_SECONDS
                    .lock
                    .observe(started.elapsed().as_secs_f64());
            }
            result
        })
    }

    fn put(&mut self, key: Key, value: Vec<u8>) -> Result<()> {
        self.transaction.put(key, value).map_err(Error::from)
    }

    fn insert(&mut self, key: Key, value: Vec<u8>) -> Result<()> {
        self.transaction.insert(key, value).map_err(Error::from)
    }

    fn delete(&mut self, key: Key) -> Result<()> {
        self.transaction.delete(key).map_err(Error::from)
    }

    fn commit(self: Box<Self>) -> BoxFuture<'static, Result<CommitEvidence>> {
        Box::pin(async move {
            let result = self
                .transaction
                .commit()
                .await
                .map_err(map_local_transaction_error)?;
            match result.kind() {
                CommitKind::ReadOnly
                    if result.participant_count() == 0
                        && !result.applied()
                        && result.commit_ts().is_none()
                        && result.post_apply_pin() == PostApplyPinStatus::Current =>
                {
                    Ok(CommitEvidence::ReadOnly)
                }
                CommitKind::OnePhase
                    if result.participant_count() == 1
                        && result.used_one_pc()
                        && result.applied()
                        && result.commit_ts().is_some() =>
                {
                    Ok(CommitEvidence::OnePhase {
                        post_apply_pin: result.post_apply_pin(),
                    })
                }
                _ => Err(Error::LocalTransactionInvariant),
            }
        })
    }

    fn rollback(self: Box<Self>) -> BoxFuture<'static, Result<()>> {
        Box::pin(async move { self.transaction.rollback().await.map_err(Error::from) })
    }
}

pub(crate) struct Executor {
    api: Arc<dyn ExecutionApi>,
    catalog: Option<CatalogExecutionHandle>,
    region_id: u64,
    max_key_bytes: u64,
    max_value_bytes: u64,
    max_parameter_bytes: u64,
    scan_page_keys: usize,
    scan_page_bytes: u64,
    check_workspace_bytes: u64,
}

impl Executor {
    pub(crate) fn new(
        handle: LocalTransactionHandle,
        catalog: Option<CatalogExecutionHandle>,
        config: &Config,
    ) -> Self {
        Self::with_api_and_catalog(
            Arc::new(U4ExecutionApi { handle }),
            catalog,
            config.region_id,
            config,
        )
    }

    #[cfg(test)]
    pub(crate) fn with_api(api: Arc<dyn ExecutionApi>, region_id: u64, config: &Config) -> Self {
        Self::with_api_and_catalog(api, None, region_id, config)
    }

    pub(crate) fn with_api_and_catalog(
        api: Arc<dyn ExecutionApi>,
        catalog: Option<CatalogExecutionHandle>,
        region_id: u64,
        config: &Config,
    ) -> Self {
        Self {
            api,
            catalog,
            region_id,
            max_key_bytes: config.max_key_bytes.0,
            max_value_bytes: config.max_value_bytes.0,
            max_parameter_bytes: config.max_parameter_bytes.0,
            scan_page_keys: config.tpcc.scan_page_keys,
            scan_page_bytes: config.tpcc.scan_page_bytes.0,
            check_workspace_bytes: config.tpcc.check_workspace_bytes.0,
        }
    }

    pub(crate) async fn execute_ddl(&self, request: ValidatedDdl) -> Result<QueryResult> {
        let catalog = self.catalog.as_ref().ok_or_else(|| Error::Ddl {
            kind: DdlErrorKind::Unsupported,
        })?;
        catalog.submit(request).await?;
        Ok(QueryResult::affected(0))
    }

    pub(crate) fn catalog_snapshot(&self) -> Result<Option<Arc<CatalogSnapshot>>> {
        match self.catalog.as_ref() {
            Some(catalog) => catalog.snapshot(),
            None => Ok(None),
        }
    }

    pub(crate) async fn begin(
        &self,
        mode: TransactionMode,
    ) -> Result<Box<dyn ExecutionTransaction>> {
        self.begin_request(BeginRequest::new(self.region_id, mode, IsolationLevel::Si))
            .await
    }

    pub(crate) async fn begin_table_group(
        &self,
        mode: TransactionMode,
        routing_value: Option<u64>,
    ) -> Result<Box<dyn ExecutionTransaction>> {
        let snapshot = self.catalog_snapshot()?.ok_or_else(invalid_session_state)?;
        self.begin_table_group_with_snapshot(mode, routing_value, &snapshot)
            .await
    }

    async fn begin_table_group_with_snapshot(
        &self,
        mode: TransactionMode,
        routing_value: Option<u64>,
        snapshot: &CatalogSnapshot,
    ) -> Result<Box<dyn ExecutionTransaction>> {
        let (keyspace_id, table_group_id, fragmented) = snapshot.table_group_route();
        let request = if fragmented {
            BeginRequest::routed(
                keyspace_id,
                table_group_id,
                routing_value.ok_or_else(invalid_session_state)?,
                mode,
                IsolationLevel::Si,
            )
        } else {
            BeginRequest::new(self.region_id, mode, IsolationLevel::Si)
        };
        self.begin_request(request).await
    }

    async fn begin_request(&self, request: BeginRequest) -> Result<Box<dyn ExecutionTransaction>> {
        let started = Instant::now();
        let result = self.api.begin(request).await;
        EMBEDDED_SQL_DURATION_SECONDS
            .begin
            .observe(started.elapsed().as_secs_f64());
        match &result {
            Ok(_) => EMBEDDED_SQL_OPERATION_TOTAL.begin.success.inc(),
            Err(error) if error.class() == ErrorClass::Undetermined => {
                EMBEDDED_SQL_OPERATION_TOTAL.begin.undetermined.inc();
            }
            Err(_) => EMBEDDED_SQL_OPERATION_TOTAL.begin.local_transaction.inc(),
        }
        result
    }

    pub(crate) async fn execute_table_group_autocommit(
        &self,
        template: &PreparedTemplate,
        parameters: &[ParameterValue],
        routing_value: Option<u64>,
    ) -> Result<QueryResult> {
        self.execute_autocommit_inner(template, parameters, routing_value, true)
            .await
    }

    pub(crate) async fn execute_autocommit(
        &self,
        template: &PreparedTemplate,
        parameters: &[ParameterValue],
    ) -> Result<QueryResult> {
        self.execute_autocommit_inner(template, parameters, None, false)
            .await
    }

    async fn execute_autocommit_inner(
        &self,
        template: &PreparedTemplate,
        parameters: &[ParameterValue],
        routing_value: Option<u64>,
        table_group_route: bool,
    ) -> Result<QueryResult> {
        let is_tpcc_insert = matches!(template.plan, PhysicalPlan::TpccInsert(_));
        let check_id = match &template.plan {
            PhysicalPlan::TpccCheck(plan) => Some(plan.id()),
            PhysicalPlan::Begin
            | PhysicalPlan::SetRoutingValue(_)
            | PhysicalPlan::Commit
            | PhysicalPlan::Rollback
            | PhysicalPlan::InProcessPointGet { .. }
            | PhysicalPlan::InProcessPut { .. }
            | PhysicalPlan::UnboundTpccInsert(_)
            | PhysicalPlan::TpccInsert(_)
            | PhysicalPlan::UnboundTpccCheck(_)
            | PhysicalPlan::UnboundTpccRun(_)
            | PhysicalPlan::TpccRun(_)
            | PhysicalPlan::UnboundSysbench(_)
            | PhysicalPlan::Sysbench(_)
            | PhysicalPlan::Ddl(_)
            | PhysicalPlan::Explain(_)
            | PhysicalPlan::Initialize(_) => None,
        };
        let started = Instant::now();
        let result = async {
            reject_ddl_without_worker(&template.plan)?;
            self.validate_parameters(&template.parameters, parameters)?;
            let insert_evidence = self.insert_evidence(template)?;
            self.validate_check_evidence(template)?;
            let mut transaction = if table_group_route {
                let snapshot = template.catalog_snapshot().ok_or(Error::RuntimeInvariant)?;
                self.begin_table_group_with_snapshot(
                    TransactionMode::Optimistic,
                    routing_value,
                    snapshot,
                )
                .await?
            } else {
                self.begin(TransactionMode::Optimistic).await?
            };
            let execution = self
                .execute_validated(transaction.as_mut(), template, parameters)
                .await;
            let query_result = match execution {
                Ok(result) => result,
                Err(error) => {
                    let rollback = rollback_transaction(transaction).await;
                    return match rollback {
                        Ok(()) => Err(error),
                        Err(rollback_error)
                            if rollback_error.class() == ErrorClass::Undetermined =>
                        {
                            Err(rollback_error)
                        }
                        Err(_) => Err(error),
                    };
                }
            };
            let commit = commit_transaction(transaction).await?;
            let validated = matches!(
                (&template.plan, commit),
                (
                    PhysicalPlan::InProcessPointGet { .. },
                    CommitEvidence::ReadOnly
                ) | (
                    PhysicalPlan::InProcessPut { .. },
                    CommitEvidence::OnePhase { .. }
                ) | (PhysicalPlan::TpccInsert(_), CommitEvidence::OnePhase { .. })
                    | (PhysicalPlan::TpccCheck(_), CommitEvidence::ReadOnly)
            );
            if !validated {
                return Err(Error::LocalTransactionInvariant);
            }
            if let Some((rows, mutations)) = insert_evidence {
                self.catalog
                    .as_ref()
                    .ok_or(Error::RuntimeInvariant)?
                    .record_insert(rows, mutations);
            }
            if let Some(plan) = check_id {
                self.catalog
                    .as_ref()
                    .ok_or(Error::RuntimeInvariant)?
                    .record_check(plan);
            }
            Ok(query_result)
        }
        .await;
        if is_tpcc_insert {
            EMBEDDED_SQL_TPCC_DURATION_SECONDS
                .insert
                .observe(started.elapsed().as_secs_f64());
            match &result {
                Ok(_) => EMBEDDED_SQL_TPCC_OPERATIONS_TOTAL.insert.success.inc(),
                Err(Error::Row {
                    kind: RowErrorKind::Duplicate,
                }) => EMBEDDED_SQL_TPCC_OPERATIONS_TOTAL.insert.conflict.inc(),
                Err(error) => match error.class() {
                    ErrorClass::ResourceLimit => EMBEDDED_SQL_TPCC_OPERATIONS_TOTAL
                        .insert
                        .resource_limit
                        .inc(),
                    ErrorClass::Undetermined => {
                        EMBEDDED_SQL_TPCC_OPERATIONS_TOTAL.insert.undetermined.inc()
                    }
                    ErrorClass::Shutdown => {
                        EMBEDDED_SQL_TPCC_OPERATIONS_TOTAL.insert.shutdown.inc();
                    }
                    _ => EMBEDDED_SQL_TPCC_OPERATIONS_TOTAL.insert.invalid.inc(),
                },
            }
        }
        if let Some(plan) = check_id {
            EMBEDDED_SQL_TPCC_DURATION_SECONDS
                .check
                .observe(started.elapsed().as_secs_f64());
            record_check_result(plan, &result);
        }
        result
    }

    pub(crate) async fn execute_in_transaction(
        &self,
        transaction: &mut dyn ExecutionTransaction,
        template: &PreparedTemplate,
        parameters: &[ParameterValue],
    ) -> Result<QueryResult> {
        reject_ddl_without_worker(&template.plan)?;
        self.validate_parameters(&template.parameters, parameters)?;
        self.execute_validated(transaction, template, parameters)
            .await
    }

    pub(crate) async fn execute_tpcc_run(
        &self,
        transaction: &mut dyn ExecutionTransaction,
        state: &mut TpccRunTransaction,
        template: &PreparedTemplate,
        parameters: &[ParameterValue],
    ) -> Result<QueryResult> {
        self.validate_parameters(&template.parameters, parameters)?;
        let PhysicalPlan::TpccRun(plan) = &template.plan else {
            return Err(Error::RuntimeInvariant);
        };
        let parameters = TypedParameters::own_parameter_values(
            plan.parameters(),
            parameters,
            self.max_parameter_bytes,
        )?;
        let result = state.execute(transaction, plan, &parameters).await?;
        tpcc_query_result(template, plan, result)
    }

    pub(crate) async fn execute_sysbench(
        &self,
        transaction: &mut dyn ExecutionTransaction,
        state: &mut SysbenchTransaction,
        template: &PreparedTemplate,
        parameters: &[ParameterValue],
    ) -> Result<QueryResult> {
        self.validate_parameters(&template.parameters, parameters)?;
        let PhysicalPlan::Sysbench(plan) = &template.plan else {
            return Err(Error::RuntimeInvariant);
        };
        sysbench_execution::execute(transaction, state, plan, template.result, parameters).await
    }

    pub(crate) async fn commit(
        &self,
        transaction: Box<dyn ExecutionTransaction>,
    ) -> Result<CommitEvidence> {
        commit_transaction(transaction).await
    }

    pub(crate) async fn rollback(&self, transaction: Box<dyn ExecutionTransaction>) -> Result<()> {
        rollback_transaction(transaction).await
    }

    async fn execute_validated(
        &self,
        transaction: &mut dyn ExecutionTransaction,
        template: &PreparedTemplate,
        parameters: &[ParameterValue],
    ) -> Result<QueryResult> {
        match &template.plan {
            PhysicalPlan::InProcessPointGet { key } => {
                let key = resolve_operand(key, parameters)?;
                let key = self.fixture_key(transaction.keyspace_id(), &key)?;
                let value = transaction.get(key).await?;
                Ok(QueryResult::point_get(template.result, value))
            }
            PhysicalPlan::InProcessPut { key, value } => {
                let key = resolve_operand(key, parameters)?;
                let key = self.fixture_key(transaction.keyspace_id(), &key)?;
                let value = resolve_operand(value, parameters)?;
                if value.len() as u64 > self.max_value_bytes {
                    return Err(resource_limit());
                }
                transaction.put(key, value.into_owned())?;
                Ok(QueryResult::affected(1))
            }
            PhysicalPlan::TpccInsert(plan) => {
                let snapshot = template.catalog_snapshot().ok_or(Error::RuntimeInvariant)?;
                let materialized =
                    plan.materialize(snapshot, transaction.group(), transaction.start_ts())?;
                let affected_rows = u64::try_from(materialized.affected_rows())
                    .map_err(|_| Error::RuntimeInvariant)?;
                for (key, value) in materialized.into_mutations() {
                    transaction.insert(key, value)?;
                }
                Ok(QueryResult::affected(affected_rows))
            }
            PhysicalPlan::TpccCheck(plan) => {
                let snapshot = template.catalog_snapshot().ok_or(Error::RuntimeInvariant)?;
                check::execute(
                    plan,
                    snapshot,
                    transaction,
                    parameters,
                    self.scan_page_keys,
                    self.scan_page_bytes,
                    self.check_workspace_bytes,
                )
                .await
            }
            PhysicalPlan::Sysbench(_) => Err(Error::RuntimeInvariant),
            PhysicalPlan::Begin
            | PhysicalPlan::SetRoutingValue(_)
            | PhysicalPlan::Commit
            | PhysicalPlan::Rollback
            | PhysicalPlan::UnboundTpccInsert(_)
            | PhysicalPlan::UnboundTpccCheck(_)
            | PhysicalPlan::UnboundTpccRun(_)
            | PhysicalPlan::TpccRun(_)
            | PhysicalPlan::UnboundSysbench(_)
            | PhysicalPlan::Ddl(_)
            | PhysicalPlan::Explain(_)
            | PhysicalPlan::Initialize(_) => Err(Error::Unsupported {
                class: ErrorClass::UnsupportedStatement,
            }),
        }
    }

    pub(crate) fn validate_parameters(
        &self,
        metadata: &[ParameterMetadata],
        parameters: &[ParameterValue],
    ) -> Result<()> {
        if metadata.len() != parameters.len() {
            return Err(invalid_parameter());
        }
        let mut total_bytes = 0_u64;
        for (metadata, parameter) in metadata.iter().zip(parameters) {
            if matches!(parameter, ParameterValue::Null) {
                if metadata.nullable {
                    continue;
                }
                return Err(invalid_parameter());
            }
            let type_matches = match (metadata.kind, parameter) {
                (ParameterKind::Bytes, ParameterValue::Bytes(_))
                | (ParameterKind::Bytes, ParameterValue::Signed(_))
                | (ParameterKind::Bytes, ParameterValue::Unsigned(_)) => true,
                (ParameterKind::TpccWarehouseId, ParameterValue::Signed(value)) => {
                    (1..=i64::try_from(MAX_TPCC_WAREHOUSE_ID).unwrap_or(i64::MAX)).contains(value)
                }
                (ParameterKind::TpccWarehouseId, ParameterValue::Unsigned(value)) => {
                    (1..=MAX_TPCC_WAREHOUSE_ID).contains(value)
                }
                (ParameterKind::TpccRun(kind), parameter) => {
                    run_parameter_type_matches(kind, parameter)
                }
                (ParameterKind::Sysbench(SysbenchParameterType::SignedInt), parameter) => {
                    matches!(
                        parameter,
                        ParameterValue::Signed(_) | ParameterValue::Unsigned(_)
                    )
                }
                (
                    ParameterKind::Sysbench(SysbenchParameterType::Text { .. }),
                    ParameterValue::Bytes(_),
                ) => true,
                _ => false,
            };
            if !type_matches {
                return Err(invalid_parameter());
            }
            let bytes = parameter_retained_bytes(metadata.kind, parameter)?;
            if bytes > metadata.max_bytes {
                return Err(resource_limit());
            }
            total_bytes = total_bytes.checked_add(bytes).ok_or_else(resource_limit)?;
        }
        if total_bytes > self.max_parameter_bytes {
            return Err(resource_limit());
        }
        Ok(())
    }

    fn fixture_key(&self, keyspace_id: u32, user_key: &[u8]) -> Result<Key> {
        if user_key.len() as u64 > self.max_key_bytes {
            return Err(resource_limit());
        }
        let mut raw_key = ApiV2::get_txn_keyspace_prefix(keyspace_id);
        raw_key.reserve(FIXTURE_KEY_PREFIX.len() + user_key.len());
        raw_key.extend_from_slice(FIXTURE_KEY_PREFIX);
        raw_key.extend_from_slice(user_key);
        Ok(Key::from_raw(&raw_key))
    }

    fn insert_evidence(&self, template: &PreparedTemplate) -> Result<Option<(u64, u64)>> {
        let PhysicalPlan::TpccInsert(plan) = &template.plan else {
            return Ok(None);
        };
        if self.catalog.is_none() || template.catalog_snapshot().is_none() {
            return Err(Error::RuntimeInvariant);
        }
        let rows = u64::try_from(plan.affected_rows()).map_err(|_| Error::RuntimeInvariant)?;
        let mutations =
            u64::try_from(plan.budget().mutation_count).map_err(|_| Error::RuntimeInvariant)?;
        Ok(Some((rows, mutations)))
    }

    fn validate_check_evidence(&self, template: &PreparedTemplate) -> Result<()> {
        if let PhysicalPlan::TpccCheck(_) = &template.plan {
            if self.catalog.is_none() || template.catalog_snapshot().is_none() {
                return Err(Error::RuntimeInvariant);
            }
        }
        Ok(())
    }
}

fn invalid_session_state() -> Error {
    Error::InvalidInput {
        class: ErrorClass::InvalidSessionState,
    }
}

fn tpcc_query_result(
    template: &PreparedTemplate,
    plan: &crate::embedded_sql::tpcc::run::plan::LocalTpccPlan,
    result: TypedQueryResult,
) -> Result<QueryResult> {
    if result.metadata() != plan.result() {
        return Err(Error::LocalTransactionInvariant);
    }
    let columns = template
        .shared_result_columns()
        .cloned()
        .ok_or(Error::RuntimeInvariant)?;
    if columns.len() != result.metadata().columns.len() {
        return Err(Error::RuntimeInvariant);
    }
    let rows = result
        .rows()
        .iter()
        .map(|row| row.iter().map(tpcc_output_value).collect())
        .collect::<Result<Vec<_>>>()?;
    Ok(QueryResult {
        affected_rows: result.affected_rows(),
        columns: QueryResultColumns::Shared(columns),
        rows,
    })
}

fn tpcc_output_value(value: &Datum) -> Result<OutputValue> {
    match value {
        Datum::Int(value) => Ok(OutputValue::Signed(*value)),
        Datum::Decimal(value) => Ok(OutputValue::Decimal(*value)),
        Datum::DateTime(value) => tpcc_output_datetime(*value).map(OutputValue::DateTime),
        Datum::Bytes(value) => Ok(OutputValue::Text(value.clone())),
        Datum::Null => Ok(OutputValue::Null),
    }
}

fn tpcc_output_datetime(value: Time) -> Result<NaiveDateTime> {
    let year = i32::try_from(value.year()).map_err(|_| Error::LocalTransactionInvariant)?;
    NaiveDate::from_ymd_opt(year, value.month(), value.day())
        .and_then(|date| {
            date.and_hms_micro_opt(value.hour(), value.minute(), value.second(), value.micro())
        })
        .ok_or(Error::LocalTransactionInvariant)
}

fn run_parameter_type_matches(kind: RunParameterType, parameter: &ParameterValue) -> bool {
    match (kind, parameter) {
        (RunParameterType::SignedInt { minimum, maximum }, ParameterValue::Signed(value)) => {
            (minimum..=maximum).contains(value)
        }
        (RunParameterType::SignedInt { minimum, maximum }, ParameterValue::Unsigned(value)) => {
            i64::try_from(*value).is_ok_and(|value| (minimum..=maximum).contains(&value))
        }
        (RunParameterType::Decimal { .. }, ParameterValue::Bytes(_))
        | (RunParameterType::Decimal { .. }, ParameterValue::Signed(_))
        | (RunParameterType::Decimal { .. }, ParameterValue::Unsigned(_)) => true,
        (RunParameterType::Decimal { .. }, ParameterValue::Double(value)) => value.is_finite(),
        (RunParameterType::DateTime, ParameterValue::Bytes(_))
        | (RunParameterType::DateTime, ParameterValue::Datetime(_))
        | (RunParameterType::Text { .. }, ParameterValue::Bytes(_)) => true,
        _ => false,
    }
}

fn parameter_retained_bytes(kind: ParameterKind, parameter: &ParameterValue) -> Result<u64> {
    match (kind, parameter) {
        (ParameterKind::TpccRun(RunParameterType::SignedInt { .. }), _)
        | (ParameterKind::TpccRun(RunParameterType::Decimal { .. }), ParameterValue::Signed(_))
        | (ParameterKind::TpccRun(RunParameterType::Decimal { .. }), ParameterValue::Unsigned(_))
        | (ParameterKind::TpccRun(RunParameterType::Decimal { .. }), ParameterValue::Double(_)) => {
            Ok(8)
        }
        (ParameterKind::Sysbench(SysbenchParameterType::SignedInt), _)
        | (ParameterKind::Sysbench(SysbenchParameterType::Text { .. }), ParameterValue::Bytes(_)) => {
            match parameter {
                ParameterValue::Bytes(value) => {
                    u64::try_from(value.len()).map_err(|_| resource_limit())
                }
                ParameterValue::Signed(_) | ParameterValue::Unsigned(_) => Ok(8),
                _ => Err(invalid_parameter()),
            }
        }
        (_, ParameterValue::Bytes(value)) | (_, ParameterValue::Datetime(value)) => {
            u64::try_from(value.len()).map_err(|_| resource_limit())
        }
        (_, ParameterValue::Signed(value)) => Ok(signed_decimal_bytes(*value)),
        (_, ParameterValue::Unsigned(value)) => Ok(unsigned_decimal_bytes(*value)),
        (_, ParameterValue::Double(_)) | (_, ParameterValue::Null) => Err(invalid_parameter()),
    }
}

fn signed_decimal_bytes(value: i64) -> u64 {
    unsigned_decimal_bytes(value.unsigned_abs()) + u64::from(value.is_negative())
}

fn unsigned_decimal_bytes(mut value: u64) -> u64 {
    let mut bytes = 1;
    while value >= 10 {
        value /= 10;
        bytes += 1;
    }
    bytes
}

fn record_check_result(plan: check::CheckPlanId, result: &Result<QueryResult>) {
    macro_rules! record {
        ($counter:expr) => {{
            match result {
                Ok(_) => {
                    EMBEDDED_SQL_TPCC_OPERATIONS_TOTAL.check.success.inc();
                    $counter.success.inc();
                }
                Err(error) => match error.class() {
                    ErrorClass::ResourceLimit => {
                        EMBEDDED_SQL_TPCC_OPERATIONS_TOTAL
                            .check
                            .resource_limit
                            .inc();
                        $counter.resource_limit.inc();
                    }
                    ErrorClass::Undetermined => {
                        EMBEDDED_SQL_TPCC_OPERATIONS_TOTAL.check.undetermined.inc();
                        $counter.undetermined.inc();
                    }
                    ErrorClass::Shutdown => {
                        EMBEDDED_SQL_TPCC_OPERATIONS_TOTAL.check.shutdown.inc();
                        $counter.shutdown.inc();
                    }
                    _ => {
                        EMBEDDED_SQL_TPCC_OPERATIONS_TOTAL.check.invalid.inc();
                        $counter.invalid.inc();
                    }
                },
            }
        }};
    }

    match plan {
        check::CheckPlanId::TpccCheck01 => record!(EMBEDDED_SQL_TPCC_CHECKS_TOTAL.check_01),
        check::CheckPlanId::TpccCheck02 => record!(EMBEDDED_SQL_TPCC_CHECKS_TOTAL.check_02),
        check::CheckPlanId::TpccCheck03 => record!(EMBEDDED_SQL_TPCC_CHECKS_TOTAL.check_03),
        check::CheckPlanId::TpccCheck04 => record!(EMBEDDED_SQL_TPCC_CHECKS_TOTAL.check_04),
        check::CheckPlanId::TpccCheck05 => record!(EMBEDDED_SQL_TPCC_CHECKS_TOTAL.check_05),
        check::CheckPlanId::TpccCheck06 => record!(EMBEDDED_SQL_TPCC_CHECKS_TOTAL.check_06),
        check::CheckPlanId::TpccCheck07 => record!(EMBEDDED_SQL_TPCC_CHECKS_TOTAL.check_07),
        check::CheckPlanId::TpccCheck08 => record!(EMBEDDED_SQL_TPCC_CHECKS_TOTAL.check_08),
        check::CheckPlanId::TpccCheck09 => record!(EMBEDDED_SQL_TPCC_CHECKS_TOTAL.check_09),
        check::CheckPlanId::TpccCheck10 => record!(EMBEDDED_SQL_TPCC_CHECKS_TOTAL.check_10),
        check::CheckPlanId::TpccCheck11 => record!(EMBEDDED_SQL_TPCC_CHECKS_TOTAL.check_11),
        check::CheckPlanId::TpccCheck12 => record!(EMBEDDED_SQL_TPCC_CHECKS_TOTAL.check_12),
    }
}

fn map_local_transaction_error(error: crate::storage::local_txn::Error) -> Error {
    if error.is_duplicate_key() {
        Error::Row {
            kind: RowErrorKind::Duplicate,
        }
    } else {
        error.into()
    }
}

fn map_pessimistic_lock_error(error: crate::storage::local_txn::Error) -> Error {
    if error.is_lock_wait_timeout() {
        Error::LockWaitTimeout {
            source: Box::new(error),
        }
    } else if error.is_deadlock() {
        Error::Deadlock {
            source: Box::new(error),
        }
    } else {
        map_local_transaction_error(error)
    }
}

fn reject_ddl_without_worker(plan: &PhysicalPlan) -> Result<()> {
    if matches!(plan, PhysicalPlan::Ddl(_)) {
        return Err(Error::Ddl {
            kind: DdlErrorKind::Unsupported,
        });
    }
    Ok(())
}

async fn commit_transaction(transaction: Box<dyn ExecutionTransaction>) -> Result<CommitEvidence> {
    let started = Instant::now();
    let result = transaction.commit().await;
    EMBEDDED_SQL_DURATION_SECONDS
        .commit
        .observe(started.elapsed().as_secs_f64());
    match &result {
        Ok(_) => EMBEDDED_SQL_OPERATION_TOTAL.commit.success.inc(),
        Err(error) if error.class() == ErrorClass::Undetermined => {
            EMBEDDED_SQL_OPERATION_TOTAL.commit.undetermined.inc();
        }
        Err(_) => EMBEDDED_SQL_OPERATION_TOTAL.commit.local_transaction.inc(),
    }
    result
}

async fn rollback_transaction(transaction: Box<dyn ExecutionTransaction>) -> Result<()> {
    let started = Instant::now();
    let result = transaction.rollback().await;
    EMBEDDED_SQL_DURATION_SECONDS
        .rollback
        .observe(started.elapsed().as_secs_f64());
    match &result {
        Ok(()) => EMBEDDED_SQL_OPERATION_TOTAL.rollback.success.inc(),
        Err(error) if error.class() == ErrorClass::Undetermined => {
            EMBEDDED_SQL_OPERATION_TOTAL.rollback.undetermined.inc();
        }
        Err(_) => EMBEDDED_SQL_OPERATION_TOTAL
            .rollback
            .local_transaction
            .inc(),
    }
    result
}

fn resolve_operand<'a>(
    operand: &'a BoundOperand,
    parameters: &'a [ParameterValue],
) -> Result<Cow<'a, [u8]>> {
    match operand {
        BoundOperand::Literal(value) => Ok(Cow::Borrowed(value)),
        BoundOperand::Parameter(slot) => parameters
            .get(slot.index)
            .ok_or_else(invalid_parameter)
            .and_then(parameter_bytes),
    }
}

fn parameter_bytes(parameter: &ParameterValue) -> Result<Cow<'_, [u8]>> {
    match parameter {
        ParameterValue::Bytes(value) => Ok(Cow::Borrowed(value)),
        ParameterValue::Signed(value) => Ok(Cow::Owned(value.to_string().into_bytes())),
        ParameterValue::Unsigned(value) => Ok(Cow::Owned(value.to_string().into_bytes())),
        ParameterValue::Double(_) | ParameterValue::Datetime(_) | ParameterValue::Null => {
            Err(invalid_parameter())
        }
    }
}

fn invalid_parameter() -> Error {
    Error::InvalidInput {
        class: ErrorClass::InvalidParameter,
    }
}

fn resource_limit() -> Error {
    Error::InvalidInput {
        class: ErrorClass::ResourceLimit,
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{BTreeMap, VecDeque},
        sync::{
            Mutex,
            atomic::{AtomicBool, AtomicU64, Ordering},
        },
    };

    use futures::executor::block_on;

    use super::*;
    use crate::{
        embedded_sql::{catalog::CatalogExecutionApi, tpcc::schema::TPCC_DATABASE_NAME},
        storage::local_txn::Error as LocalTransactionError,
    };

    #[derive(Clone, Copy)]
    enum CommitBehavior {
        Automatic,
        DeterminedFailure,
        InvalidReadOnly,
        Undetermined,
    }

    struct FakeState {
        keyspace_id: u32,
        group: PinnedTableGroup,
        value: Mutex<Option<Vec<u8>>>,
        committed_inserts: Mutex<BTreeMap<Vec<u8>, Vec<u8>>>,
        observed_keys: Mutex<Vec<Vec<u8>>>,
        commit_behaviors: Mutex<VecDeque<CommitBehavior>>,
        begins: AtomicU64,
        commits: AtomicU64,
        rollbacks: AtomicU64,
        puts: AtomicU64,
        inserts: AtomicU64,
        fail_insert_at: AtomicU64,
        fail_get: AtomicBool,
        fail_scan: AtomicBool,
    }

    impl FakeState {
        fn new(value: Option<Vec<u8>>) -> Arc<Self> {
            Arc::new(Self {
                keyspace_id: 42,
                group: PinnedTableGroup::for_test(42, 1, 1, 7),
                value: Mutex::new(value),
                committed_inserts: Mutex::new(BTreeMap::new()),
                observed_keys: Mutex::new(Vec::new()),
                commit_behaviors: Mutex::new(VecDeque::new()),
                begins: AtomicU64::new(0),
                commits: AtomicU64::new(0),
                rollbacks: AtomicU64::new(0),
                puts: AtomicU64::new(0),
                inserts: AtomicU64::new(0),
                fail_insert_at: AtomicU64::new(0),
                fail_get: AtomicBool::new(false),
                fail_scan: AtomicBool::new(false),
            })
        }

        fn tpcc() -> Arc<Self> {
            let mut state = Arc::try_unwrap(Self::new(None)).ok().unwrap();
            state.keyspace_id = 1;
            state.group = PinnedTableGroup::for_test(1, 1, 1, 1);
            Arc::new(state)
        }
    }

    struct FakeApi {
        state: Arc<FakeState>,
    }

    struct FakeCatalog {
        submissions: AtomicU64,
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
            Ok(self.snapshot.lock().unwrap().clone())
        }

        fn record_insert(&self, rows: u64, mutations: u64) {
            self.insert_statements.fetch_add(1, Ordering::Relaxed);
            self.insert_rows.fetch_add(rows, Ordering::Relaxed);
            self.insert_mutations
                .fetch_add(mutations, Ordering::Relaxed);
        }

        fn record_check(&self, _plan: check::CheckPlanId) {}
    }

    struct FakeTransaction {
        state: Arc<FakeState>,
        pending_value: Option<Vec<u8>>,
        pending_inserts: Vec<(Vec<u8>, Vec<u8>)>,
    }

    impl ExecutionApi for FakeApi {
        fn begin(
            &self,
            _request: BeginRequest,
        ) -> BoxFuture<'_, Result<Box<dyn ExecutionTransaction>>> {
            self.state.begins.fetch_add(1, Ordering::Relaxed);
            let transaction = FakeTransaction {
                state: Arc::clone(&self.state),
                pending_value: None,
                pending_inserts: Vec::new(),
            };
            Box::pin(futures::future::ready(Ok(
                Box::new(transaction) as Box<dyn ExecutionTransaction>
            )))
        }
    }

    impl ExecutionTransaction for FakeTransaction {
        fn start_ts(&self) -> TimeStamp {
            TimeStamp::new(99)
        }

        fn group(&self) -> &PinnedTableGroup {
            &self.state.group
        }

        fn validate_locality(&self) -> Result<()> {
            Ok(())
        }

        fn keyspace_id(&self) -> u32 {
            self.state.keyspace_id
        }

        fn get(&mut self, key: Key) -> BoxFuture<'_, Result<Option<Vec<u8>>>> {
            let raw_key = key.to_raw().unwrap();
            self.state.observed_keys.lock().unwrap().push(raw_key);
            if self.state.fail_get.load(Ordering::Relaxed) {
                return Box::pin(futures::future::ready(Err(Error::ShuttingDown)));
            }
            Box::pin(futures::future::ready(Ok(self
                .state
                .value
                .lock()
                .unwrap()
                .clone())))
        }

        fn scan(&mut self, request: ScanRequest) -> BoxFuture<'_, Result<Vec<KvPair>>> {
            if self.state.fail_scan.load(Ordering::Relaxed) {
                return Box::pin(futures::future::ready(Err(Error::ShuttingDown)));
            }
            let start = match request.start_key.to_raw() {
                Ok(key) => key,
                Err(_) => return Box::pin(futures::future::ready(Err(Error::RuntimeInvariant))),
            };
            let end = match request.end_key.to_raw() {
                Ok(key) => key,
                Err(_) => return Box::pin(futures::future::ready(Err(Error::RuntimeInvariant))),
            };
            let committed = self.state.committed_inserts.lock().unwrap();
            let mut rows = committed
                .iter()
                .filter(|(key, _)| {
                    key.as_slice() >= start.as_slice() && key.as_slice() < end.as_slice()
                })
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect::<Vec<_>>();
            if request.reverse {
                rows.reverse();
            }
            rows.truncate(request.limit);
            Box::pin(futures::future::ready(Ok(rows)))
        }

        fn acquire_pessimistic_locks(
            &mut self,
            _request: crate::storage::local_txn::PessimisticLockRequest,
        ) -> BoxFuture<'_, Result<crate::storage::local_txn::PessimisticLockBatchResult>> {
            Box::pin(futures::future::ready(Err(Error::RuntimeInvariant)))
        }

        fn put(&mut self, key: Key, value: Vec<u8>) -> Result<()> {
            self.state.puts.fetch_add(1, Ordering::Relaxed);
            self.state
                .observed_keys
                .lock()
                .unwrap()
                .push(key.to_raw().unwrap());
            self.pending_value = Some(value);
            Ok(())
        }

        fn insert(&mut self, key: Key, value: Vec<u8>) -> Result<()> {
            let ordinal = self.state.inserts.fetch_add(1, Ordering::Relaxed) + 1;
            if self.state.fail_insert_at.load(Ordering::Relaxed) == ordinal {
                return Err(Error::ShuttingDown);
            }
            let raw_key = key.to_raw().map_err(|_| Error::RuntimeInvariant)?;
            self.state
                .observed_keys
                .lock()
                .unwrap()
                .push(raw_key.clone());
            self.pending_inserts.push((raw_key, value));
            Ok(())
        }

        fn delete(&mut self, _key: Key) -> Result<()> {
            Err(Error::RuntimeInvariant)
        }

        fn commit(self: Box<Self>) -> BoxFuture<'static, Result<CommitEvidence>> {
            self.state.commits.fetch_add(1, Ordering::Relaxed);
            let behavior = self
                .state
                .commit_behaviors
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(CommitBehavior::Automatic);
            Box::pin(async move {
                match behavior {
                    CommitBehavior::Undetermined => Err(LocalTransactionError::Undetermined.into()),
                    CommitBehavior::DeterminedFailure => Err(Error::LocalTransactionInvariant),
                    CommitBehavior::InvalidReadOnly => Ok(CommitEvidence::ReadOnly),
                    CommitBehavior::Automatic => {
                        if !self.pending_inserts.is_empty() {
                            let mut committed = self.state.committed_inserts.lock().unwrap();
                            if self
                                .pending_inserts
                                .iter()
                                .any(|(key, _)| committed.contains_key(key))
                            {
                                return Err(Error::Row {
                                    kind: RowErrorKind::Duplicate,
                                });
                            }
                            committed.extend(self.pending_inserts);
                            return Ok(CommitEvidence::OnePhase {
                                post_apply_pin: PostApplyPinStatus::Current,
                            });
                        }
                        if let Some(value) = self.pending_value {
                            *self.state.value.lock().unwrap() = Some(value);
                            Ok(CommitEvidence::OnePhase {
                                post_apply_pin: PostApplyPinStatus::Current,
                            })
                        } else {
                            Ok(CommitEvidence::ReadOnly)
                        }
                    }
                }
            })
        }

        fn rollback(self: Box<Self>) -> BoxFuture<'static, Result<()>> {
            self.state.rollbacks.fetch_add(1, Ordering::Relaxed);
            Box::pin(futures::future::ready(Ok(())))
        }
    }

    fn executor(state: Arc<FakeState>) -> Executor {
        let config = Config {
            enabled: true,
            region_id: 7,
            allow_empty_password: true,
            ..Config::default()
        };
        Executor::with_api(Arc::new(FakeApi { state }), config.region_id, &config)
    }

    fn executor_with_catalog(state: Arc<FakeState>, catalog: Arc<FakeCatalog>) -> Executor {
        let config = Config {
            enabled: true,
            region_id: 7,
            allow_empty_password: true,
            ..Config::default()
        };
        Executor::with_api_and_catalog(
            Arc::new(FakeApi { state }),
            Some(catalog),
            config.region_id,
            &config,
        )
    }

    fn get_template() -> PreparedTemplate {
        crate::embedded_sql::plan::prepare("SELECT v FROM u5_kv WHERE k = ?", &Config::default())
            .unwrap()
    }

    fn put_template() -> PreparedTemplate {
        crate::embedded_sql::plan::prepare(
            "INSERT INTO u5_kv (k, v) VALUES (?, ?)",
            &Config::default(),
        )
        .unwrap()
    }

    fn ddl_template() -> PreparedTemplate {
        crate::embedded_sql::plan::prepare("CREATE DATABASE tpcc", &Config::default()).unwrap()
    }

    fn tpcc_template(snapshot: Arc<CatalogSnapshot>, sql: &str) -> PreparedTemplate {
        let mut template = crate::embedded_sql::plan::prepare(sql, &Config::default()).unwrap();
        template.bind_catalog(snapshot).unwrap();
        template
    }

    fn local_mvcc_error(
        inner: crate::storage::mvcc::ErrorInner,
    ) -> crate::storage::local_txn::Error {
        crate::storage::local_txn::Error::from(crate::storage::Error::from(
            crate::storage::txn::Error::from(crate::storage::mvcc::Error::from(inner)),
        ))
    }

    #[test]
    fn pessimistic_lock_errors_keep_exact_concurrency_boundaries() {
        let timeout = map_pessimistic_lock_error(local_mvcc_error(
            crate::storage::mvcc::ErrorInner::KeyIsLocked(kvproto::kvrpcpb::LockInfo::default()),
        ));
        assert!(matches!(timeout, Error::LockWaitTimeout { .. }));

        let deadlock = map_pessimistic_lock_error(local_mvcc_error(
            crate::storage::mvcc::ErrorInner::Deadlock {
                start_ts: TimeStamp::new(10),
                lock_ts: TimeStamp::new(20),
                lock_key: b"sensitive-deadlock-key".to_vec(),
                deadlock_key_hash: 30,
                wait_chain: Vec::new(),
            },
        ));
        assert!(matches!(deadlock, Error::Deadlock { .. }));
        assert!(!format!("{deadlock:?}").contains("sensitive-deadlock-key"));

        let duplicate = map_pessimistic_lock_error(local_mvcc_error(
            crate::storage::mvcc::ErrorInner::AlreadyExist {
                key: b"sensitive-duplicate-key".to_vec(),
            },
        ));
        assert!(matches!(
            duplicate,
            Error::Row {
                kind: RowErrorKind::Duplicate
            }
        ));

        let locality = map_pessimistic_lock_error(crate::storage::local_txn::Error::NotLocalLeader);
        assert!(matches!(locality, Error::LocalTransaction { .. }));
    }

    #[test]
    fn fixture_codec_uses_transaction_keyspace_and_versioned_prefix() {
        let state = FakeState::new(Some(b"value".to_vec()));
        let executor = executor(Arc::clone(&state));
        let result = block_on(
            executor.execute_autocommit(&get_template(), &[ParameterValue::Bytes(b"key".to_vec())]),
        )
        .unwrap();

        assert_eq!(
            result.rows,
            vec![vec![OutputValue::Bytes(b"value".to_vec())]]
        );
        let keys = state.observed_keys.lock().unwrap();
        assert_eq!(keys.len(), 1);
        assert_eq!(
            &keys[0][..4],
            ApiV2::get_txn_keyspace_prefix(state.keyspace_id).as_slice()
        );
        assert_eq!(
            &keys[0][4..4 + FIXTURE_KEY_PREFIX.len()],
            FIXTURE_KEY_PREFIX
        );
        assert_eq!(&keys[0][4 + FIXTURE_KEY_PREFIX.len()..], b"key");
    }

    #[test]
    fn autocommit_get_and_put_require_matching_commit_evidence() {
        let state = FakeState::new(None);
        let executor = executor(Arc::clone(&state));
        let get =
            block_on(executor.execute_autocommit(&get_template(), &[ParameterValue::Unsigned(7)]))
                .unwrap();
        assert!(get.rows.is_empty());

        let put = block_on(executor.execute_autocommit(
            &put_template(),
            &[
                ParameterValue::Signed(-7),
                ParameterValue::Bytes(b"stored".to_vec()),
            ],
        ))
        .unwrap();
        assert_eq!(put.affected_rows, 1);
        assert_eq!(*state.value.lock().unwrap(), Some(b"stored".to_vec()));

        state
            .commit_behaviors
            .lock()
            .unwrap()
            .push_back(CommitBehavior::InvalidReadOnly);
        let error = block_on(executor.execute_autocommit(
            &put_template(),
            &[
                ParameterValue::Bytes(b"key".to_vec()),
                ParameterValue::Bytes(b"value".to_vec()),
            ],
        ))
        .unwrap_err();
        assert_eq!(error.class(), ErrorClass::LocalTransaction);
    }

    #[test]
    fn validates_parameters_before_begin_and_rolls_back_determined_errors() {
        let state = FakeState::new(None);
        let executor = executor(Arc::clone(&state));
        let error = block_on(executor.execute_autocommit(&get_template(), &[])).unwrap_err();
        assert_eq!(error.class(), ErrorClass::InvalidParameter);
        assert_eq!(state.begins.load(Ordering::Relaxed), 0);

        let error = block_on(executor.execute_autocommit(&get_template(), &[ParameterValue::Null]))
            .unwrap_err();
        assert_eq!(error.class(), ErrorClass::InvalidParameter);
        assert_eq!(state.begins.load(Ordering::Relaxed), 0);

        let error = block_on(executor.execute_autocommit(&ddl_template(), &[])).unwrap_err();
        assert_eq!(error.class(), ErrorClass::UnsupportedStatement);
        assert_eq!(state.begins.load(Ordering::Relaxed), 0);

        state.fail_get.store(true, Ordering::Relaxed);
        let error = block_on(
            executor.execute_autocommit(&get_template(), &[ParameterValue::Bytes(b"key".to_vec())]),
        )
        .unwrap_err();
        assert_eq!(error.class(), ErrorClass::Shutdown);
        assert_eq!(state.rollbacks.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn ddl_is_submitted_only_through_the_injected_catalog_capability() {
        let state = FakeState::new(None);
        let catalog = Arc::new(FakeCatalog {
            submissions: AtomicU64::new(0),
            snapshot: Mutex::new(None),
            insert_statements: AtomicU64::new(0),
            insert_rows: AtomicU64::new(0),
            insert_mutations: AtomicU64::new(0),
        });
        let catalog_executor = executor_with_catalog(Arc::clone(&state), Arc::clone(&catalog));

        let result =
            block_on(catalog_executor.execute_ddl(ValidatedDdl::Database(TPCC_DATABASE_NAME)))
                .unwrap();
        assert_eq!(result.affected_rows, 0);
        assert_eq!(catalog.submissions.load(Ordering::Relaxed), 1);
        assert_eq!(state.begins.load(Ordering::Relaxed), 0);

        let error = block_on(
            executor(Arc::clone(&state)).execute_ddl(ValidatedDdl::Database(TPCC_DATABASE_NAME)),
        )
        .unwrap_err();
        assert_eq!(error.class(), ErrorClass::UnsupportedStatement);
        assert_eq!(state.begins.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn undetermined_commit_is_terminal_without_rollback() {
        let state = FakeState::new(None);
        state
            .commit_behaviors
            .lock()
            .unwrap()
            .push_back(CommitBehavior::Undetermined);
        let executor = executor(Arc::clone(&state));
        let error = block_on(executor.execute_autocommit(
            &put_template(),
            &[
                ParameterValue::Bytes(b"key".to_vec()),
                ParameterValue::Bytes(b"value".to_vec()),
            ],
        ))
        .unwrap_err();

        assert_eq!(error.class(), ErrorClass::Undetermined);
        assert_eq!(state.rollbacks.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn tpcc_insert_retains_only_insert_and_records_only_successful_one_pc() {
        const SQL: &str = "INSERT INTO item (i_id,i_im_id,i_name,i_price,i_data) VALUES (1,2,'name',1.250000,'data')";
        let snapshot = CatalogSnapshot::for_test_with_tables(&[
            crate::embedded_sql::tpcc::schema::table_schema("item").unwrap(),
        ]);
        let state = FakeState::tpcc();
        let catalog = Arc::new(FakeCatalog {
            submissions: AtomicU64::new(0),
            snapshot: Mutex::new(Some(Arc::clone(&snapshot))),
            insert_statements: AtomicU64::new(0),
            insert_rows: AtomicU64::new(0),
            insert_mutations: AtomicU64::new(0),
        });
        let executor = executor_with_catalog(Arc::clone(&state), Arc::clone(&catalog));
        let template = tpcc_template(snapshot, SQL);

        let result = block_on(executor.execute_autocommit(&template, &[])).unwrap();
        assert_eq!(result.affected_rows, 1);
        assert_eq!(state.inserts.load(Ordering::Relaxed), 1);
        assert_eq!(state.puts.load(Ordering::Relaxed), 0);
        assert_eq!(state.committed_inserts.lock().unwrap().len(), 1);
        assert_eq!(catalog.insert_statements.load(Ordering::Relaxed), 1);
        assert_eq!(catalog.insert_rows.load(Ordering::Relaxed), 1);
        assert_eq!(catalog.insert_mutations.load(Ordering::Relaxed), 1);

        let original = state.committed_inserts.lock().unwrap().clone();
        let error = block_on(executor.execute_autocommit(&template, &[])).unwrap_err();
        assert!(matches!(
            error,
            Error::Row {
                kind: RowErrorKind::Duplicate
            }
        ));
        assert_eq!(*state.committed_inserts.lock().unwrap(), original);
        assert_eq!(catalog.insert_statements.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn tpcc_insert_validates_final_group_before_retention_and_rolls_back_retention_failure() {
        const SQL: &str = "INSERT INTO history (h_c_id,h_c_d_id,h_c_w_id,h_d_id,h_w_id,h_date,h_amount,h_data) VALUES (1,1,1,1,1,'2026-07-24 12:34:56',10.000000,'data')";
        let snapshot = CatalogSnapshot::for_test_with_tables(&[
            crate::embedded_sql::tpcc::schema::table_schema("history").unwrap(),
        ]);
        let mismatched = FakeState::new(None);
        let catalog = Arc::new(FakeCatalog {
            submissions: AtomicU64::new(0),
            snapshot: Mutex::new(Some(Arc::clone(&snapshot))),
            insert_statements: AtomicU64::new(0),
            insert_rows: AtomicU64::new(0),
            insert_mutations: AtomicU64::new(0),
        });
        let executor = executor_with_catalog(Arc::clone(&mismatched), Arc::clone(&catalog));
        let template = tpcc_template(Arc::clone(&snapshot), SQL);
        let error = block_on(executor.execute_autocommit(&template, &[])).unwrap_err();
        assert!(matches!(
            error,
            Error::Catalog {
                kind: crate::embedded_sql::types::CatalogErrorKind::VersionConflict
            }
        ));
        assert_eq!(mismatched.inserts.load(Ordering::Relaxed), 0);
        assert_eq!(mismatched.commits.load(Ordering::Relaxed), 0);
        assert_eq!(mismatched.rollbacks.load(Ordering::Relaxed), 1);

        let failing = FakeState::tpcc();
        failing.fail_insert_at.store(2, Ordering::Relaxed);
        let executor = executor_with_catalog(Arc::clone(&failing), Arc::clone(&catalog));
        let template = tpcc_template(snapshot, SQL);
        assert_eq!(
            block_on(executor.execute_autocommit(&template, &[]))
                .unwrap_err()
                .class(),
            ErrorClass::Shutdown
        );
        assert_eq!(failing.inserts.load(Ordering::Relaxed), 2);
        assert_eq!(failing.commits.load(Ordering::Relaxed), 0);
        assert_eq!(failing.rollbacks.load(Ordering::Relaxed), 1);
        assert!(failing.committed_inserts.lock().unwrap().is_empty());
        assert_eq!(catalog.insert_statements.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn tpcc_determined_commit_failure_does_not_record_success_and_is_reusable() {
        const SQL: &str = "INSERT INTO item (i_id,i_im_id,i_name,i_price,i_data) VALUES (1,2,'name',1.250000,'data')";
        let snapshot = CatalogSnapshot::for_test_with_tables(&[
            crate::embedded_sql::tpcc::schema::table_schema("item").unwrap(),
        ]);
        let state = FakeState::tpcc();
        state
            .commit_behaviors
            .lock()
            .unwrap()
            .push_back(CommitBehavior::DeterminedFailure);
        let catalog = Arc::new(FakeCatalog {
            submissions: AtomicU64::new(0),
            snapshot: Mutex::new(Some(Arc::clone(&snapshot))),
            insert_statements: AtomicU64::new(0),
            insert_rows: AtomicU64::new(0),
            insert_mutations: AtomicU64::new(0),
        });
        let executor = executor_with_catalog(Arc::clone(&state), Arc::clone(&catalog));
        let template = tpcc_template(snapshot, SQL);

        assert_eq!(
            block_on(executor.execute_autocommit(&template, &[]))
                .unwrap_err()
                .class(),
            ErrorClass::LocalTransaction
        );
        assert_eq!(catalog.insert_statements.load(Ordering::Relaxed), 0);
        assert_eq!(
            block_on(executor.execute_autocommit(&template, &[]))
                .unwrap()
                .affected_rows,
            1
        );
        assert_eq!(catalog.insert_statements.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn tpcc_check_04_uses_one_read_only_transaction_and_rolls_back_scan_failures() {
        const CHECK_04: &str = "SELECT count(*) FROM (SELECT o_d_id, SUM(o_ol_cnt) sm1, MAX(cn) as cn FROM orders,(SELECT ol_d_id, COUNT(*) cn FROM order_line WHERE ol_w_id = ? GROUP BY ol_d_id) ol WHERE o_w_id = ? AND ol_d_id=o_d_id GROUP BY o_d_id) t1 WHERE sm1<>cn";
        let snapshot = CatalogSnapshot::for_test_with_tables(&[
            crate::embedded_sql::tpcc::schema::table_schema("orders").unwrap(),
            crate::embedded_sql::tpcc::schema::table_schema("order_line").unwrap(),
        ]);
        let state = FakeState::tpcc();
        let catalog = Arc::new(FakeCatalog {
            submissions: AtomicU64::new(0),
            snapshot: Mutex::new(Some(Arc::clone(&snapshot))),
            insert_statements: AtomicU64::new(0),
            insert_rows: AtomicU64::new(0),
            insert_mutations: AtomicU64::new(0),
        });
        let executor = executor_with_catalog(Arc::clone(&state), Arc::clone(&catalog));
        let template = tpcc_template(Arc::clone(&snapshot), CHECK_04);
        let parameters = &[ParameterValue::Signed(1), ParameterValue::Signed(1)];

        let result = block_on(executor.execute_autocommit(&template, parameters)).unwrap();
        assert_eq!(result.rows, vec![vec![OutputValue::Signed(0)]]);
        assert_eq!(state.begins.load(Ordering::Relaxed), 1);
        assert_eq!(state.commits.load(Ordering::Relaxed), 1);
        assert_eq!(state.rollbacks.load(Ordering::Relaxed), 0);

        state.fail_scan.store(true, Ordering::Relaxed);
        assert_eq!(
            block_on(executor.execute_autocommit(&template, parameters))
                .unwrap_err()
                .class(),
            ErrorClass::Shutdown
        );
        assert_eq!(state.begins.load(Ordering::Relaxed), 2);
        assert_eq!(state.commits.load(Ordering::Relaxed), 1);
        assert_eq!(state.rollbacks.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn tpcc_check_05_uses_one_read_only_transaction() {
        const CHECK_05: &str = "SELECT count(*) FROM orders LEFT JOIN new_order ON (no_w_id=o_w_id AND o_d_id=no_d_id AND o_id=no_o_id) where o_w_id = ? and ((o_carrier_id IS NULL and no_o_id IS NULL) OR (o_carrier_id IS NOT NULL and no_o_id IS NOT NULL))";
        let snapshot = CatalogSnapshot::for_test_with_tables(&[
            crate::embedded_sql::tpcc::schema::table_schema("orders").unwrap(),
            crate::embedded_sql::tpcc::schema::table_schema("new_order").unwrap(),
        ]);
        let state = FakeState::tpcc();
        let catalog = Arc::new(FakeCatalog {
            submissions: AtomicU64::new(0),
            snapshot: Mutex::new(Some(Arc::clone(&snapshot))),
            insert_statements: AtomicU64::new(0),
            insert_rows: AtomicU64::new(0),
            insert_mutations: AtomicU64::new(0),
        });
        let executor = executor_with_catalog(Arc::clone(&state), Arc::clone(&catalog));
        let template = tpcc_template(snapshot, CHECK_05);
        assert_eq!(
            block_on(executor.execute_autocommit(&template, &[ParameterValue::Signed(1)]))
                .unwrap()
                .rows,
            vec![vec![OutputValue::Signed(0)]]
        );
        assert_eq!(state.begins.load(Ordering::Relaxed), 1);
        assert_eq!(state.commits.load(Ordering::Relaxed), 1);
        assert_eq!(state.rollbacks.load(Ordering::Relaxed), 0);
        assert_eq!(catalog.submissions.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn tpcc_check_09_uses_one_read_only_transaction() {
        const CHECK_09: &str = "SELECT COUNT(*) FROM (select d_id,d_w_id,sum(d_ytd) s1 from district group by d_id,d_w_id) d,(select h_d_id,h_w_id,sum(h_amount) s2 from history WHERE h_w_id = ? group by h_d_id, h_w_id) h WHERE h_d_id=d_id AND d_w_id=h_w_id and d_w_id= ? and s1<>s2";
        let snapshot = CatalogSnapshot::for_test_with_tables(&[
            crate::embedded_sql::tpcc::schema::table_schema("district").unwrap(),
            crate::embedded_sql::tpcc::schema::table_schema("history").unwrap(),
        ]);
        let state = FakeState::tpcc();
        let catalog = Arc::new(FakeCatalog {
            submissions: AtomicU64::new(0),
            snapshot: Mutex::new(Some(Arc::clone(&snapshot))),
            insert_statements: AtomicU64::new(0),
            insert_rows: AtomicU64::new(0),
            insert_mutations: AtomicU64::new(0),
        });
        let executor = executor_with_catalog(Arc::clone(&state), catalog);
        let template = tpcc_template(snapshot, CHECK_09);
        assert_eq!(
            block_on(executor.execute_autocommit(
                &template,
                &[ParameterValue::Signed(1), ParameterValue::Signed(1)],
            ))
            .unwrap()
            .rows,
            vec![vec![OutputValue::Signed(0)]]
        );
        assert_eq!(state.begins.load(Ordering::Relaxed), 1);
        assert_eq!(state.commits.load(Ordering::Relaxed), 1);
        assert_eq!(state.rollbacks.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn explicit_transaction_defers_commit_and_supports_rollback() {
        let state = FakeState::new(None);
        let executor = executor(Arc::clone(&state));
        let mut transaction = block_on(executor.begin(TransactionMode::Optimistic)).unwrap();
        block_on(executor.execute_in_transaction(
            transaction.as_mut(),
            &put_template(),
            &[
                ParameterValue::Bytes(b"key".to_vec()),
                ParameterValue::Bytes(b"pending".to_vec()),
            ],
        ))
        .unwrap();
        assert_eq!(*state.value.lock().unwrap(), None);
        assert!(matches!(
            block_on(executor.commit(transaction)).unwrap(),
            CommitEvidence::OnePhase { .. }
        ));
        assert_eq!(*state.value.lock().unwrap(), Some(b"pending".to_vec()));

        let transaction = block_on(executor.begin(TransactionMode::Optimistic)).unwrap();
        block_on(executor.rollback(transaction)).unwrap();
        assert_eq!(state.rollbacks.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn parameter_and_result_debug_output_redacts_values() {
        let parameter = ParameterValue::Bytes(b"sensitive-parameter".to_vec());
        let result = QueryResult {
            affected_rows: 0,
            columns: QueryResultColumns::Static(&[]),
            rows: vec![vec![OutputValue::Bytes(b"sensitive-result".to_vec())]],
        };

        assert!(!format!("{parameter:?}").contains("sensitive-parameter"));
        assert!(!format!("{result:?}").contains("sensitive-result"));
    }
}
