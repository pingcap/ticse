// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{convert::TryFrom, io, num::NonZeroU32, sync::Arc, time::Instant};

use async_trait::async_trait;
use opensrv_mysql::{
    AsyncMysqlIntermediary, AsyncMysqlShim, Column, ColumnFlags, ColumnType, ErrorKind, InitWriter,
    IntermediaryOptions, OkResponse, ParamParser, QueryResultWriter, StatementMetaWriter,
    StatusFlags, ValueInner,
};
use tokio::{io::AsyncWrite, net::TcpStream, sync::Mutex};

use super::{
    auth::{AUTH_SALT_BYTES, CredentialVerifier},
    config::Config,
    error::{Error, Result},
    executor::{Executor, OutputValue, ParameterValue, QueryResult},
    metrics::{EMBEDDED_SQL_DURATION_SECONDS, EMBEDDED_SQL_OPERATION_TOTAL, EvidenceRecorder},
    plan::{ParameterKind, ParameterMetadata, ResultColumn, ResultColumnKind},
    session::{Session, StatementId, TransactionState},
    sysbench::inventory::SysbenchParameterType,
    tpcc::{
        check::MAX_TPCC_WAREHOUSE_ID,
        run::inventory::{MAX_TPCC_RUN_RESULT_ROWS, ParameterType as RunParameterType},
    },
    types::{CatalogErrorKind, ErrorClass, RowErrorKind},
};

const MYSQL_NATIVE_PASSWORD: &str = "mysql_native_password";
const SERVER_VERSION: &str = "8.0.11-cse-u5";

pub(crate) struct ProtocolBackend {
    session: Arc<Mutex<Session>>,
    evidence: Arc<EvidenceRecorder>,
    config: Config,
    verifier: CredentialVerifier,
    salt: [u8; AUTH_SALT_BYTES],
    connection_id: NonZeroU32,
}

#[derive(Clone)]
pub(crate) struct ProtocolSessionHandle {
    session: Arc<Mutex<Session>>,
}

impl ProtocolSessionHandle {
    pub(crate) async fn close(&self) -> Result<()> {
        self.session.lock().await.close().await
    }
}

struct PreparedResponse {
    statement_id: StatementId,
    parameters: Vec<Column>,
    columns: Vec<Column>,
}

struct ExecutionResponse {
    result: QueryResult,
    status_flags: StatusFlags,
}

#[derive(Clone, Copy)]
struct ErrorPacket {
    kind: ErrorKind,
    message: &'static [u8],
}

impl ProtocolBackend {
    pub(crate) fn new(
        executor: Arc<Executor>,
        config: Config,
        verifier: CredentialVerifier,
        salt: [u8; AUTH_SALT_BYTES],
        connection_id: NonZeroU32,
        evidence: Arc<EvidenceRecorder>,
    ) -> Self {
        let session = Arc::new(Mutex::new(Session::new(
            executor,
            &config,
            Arc::clone(&evidence),
        )));
        Self {
            session,
            evidence,
            config,
            verifier,
            salt,
            connection_id,
        }
    }

    pub(crate) async fn run(self, stream: TcpStream) -> Result<()> {
        let options = IntermediaryOptions {
            process_use_statement_on_query: true,
            max_pending_long_data_bytes: self.max_pending_long_data_bytes(),
            max_packet_bytes: self.max_packet_bytes(),
            ..IntermediaryOptions::default()
        };
        let (reader, writer) = stream.into_split();
        AsyncMysqlIntermediary::run_with_options(self, reader, writer, &options).await
    }

    pub(crate) fn session_handle(&self) -> ProtocolSessionHandle {
        ProtocolSessionHandle {
            session: Arc::clone(&self.session),
        }
    }

    fn max_pending_long_data_bytes(&self) -> usize {
        usize::try_from(self.config.max_parameter_bytes.0).unwrap_or(usize::MAX)
    }

    fn max_packet_bytes(&self) -> usize {
        const COMMAND_BYTES: u64 = 1;
        const EXECUTE_HEADER_BYTES: u64 = 4 + 1 + 4;
        const NEW_PARAMETER_TYPES_BYTES: u64 = 1;
        const LENGTH_ENCODED_PREFIX_BYTES: u64 = 9;

        let parameter_count = u64::try_from(self.config.max_parameters).unwrap_or(u64::MAX);
        let null_bitmap_bytes = parameter_count.div_ceil(8);
        let parameter_metadata_bytes = parameter_count.saturating_mul(2);
        let parameter_prefix_bytes = parameter_count.saturating_mul(LENGTH_ENCODED_PREFIX_BYTES);
        let execute_bytes = self
            .config
            .max_parameter_bytes
            .0
            .saturating_add(COMMAND_BYTES)
            .saturating_add(EXECUTE_HEADER_BYTES)
            .saturating_add(null_bitmap_bytes)
            .saturating_add(NEW_PARAMETER_TYPES_BYTES)
            .saturating_add(parameter_metadata_bytes)
            .saturating_add(parameter_prefix_bytes);
        let query_bytes = self.config.max_sql_bytes.0.saturating_add(COMMAND_BYTES);
        usize::try_from(execute_bytes.max(query_bytes)).unwrap_or(usize::MAX)
    }

    async fn prepare_command(&self, query: &str) -> Result<PreparedResponse> {
        let mut session = self.session.lock().await;
        let statement_id = session.prepare(query, &self.config)?;
        let template = session.prepared(statement_id)?;
        let parameters = template.parameters.iter().map(parameter_column).collect();
        let columns = template
            .result_columns()
            .iter()
            .map(result_column)
            .collect();
        Ok(PreparedResponse {
            statement_id,
            parameters,
            columns,
        })
    }

    async fn decode_parameters<'a>(
        &self,
        statement_id: StatementId,
        parameters: ParamParser<'a>,
    ) -> Result<Vec<ParameterValue>> {
        let session = self.session.lock().await;
        let metadata = &session.prepared(statement_id)?.parameters;
        let values = parameters
            .try_into_values()
            .map_err(parameter_decode_error)?;
        own_parameters(
            values
                .into_iter()
                .map(|parameter| parameter.value.into_inner()),
            metadata,
            self.config.max_parameter_bytes.0,
        )
    }

    async fn execute_command(
        &self,
        statement_id: StatementId,
        parameters: Vec<ParameterValue>,
    ) -> Result<ExecutionResponse> {
        let mut session = self.session.lock().await;
        let result = session.execute_prepared(statement_id, parameters).await?;
        Ok(ExecutionResponse {
            result,
            status_flags: session_status(&session),
        })
    }

    async fn query_command(&self, query: &str) -> Result<ExecutionResponse> {
        let mut session = self.session.lock().await;
        let result = session.execute_text(query, &self.config).await?;
        Ok(ExecutionResponse {
            result,
            status_flags: session_status(&session),
        })
    }

    async fn init_command(&self, database: &str) -> Result<StatusFlags> {
        let mut session = self.session.lock().await;
        session.init_database(database)?;
        Ok(session_status(&session))
    }

    async fn close_statement(&self, statement_id: u32) {
        let started = Instant::now();
        let Some(statement_id) = NonZeroU32::new(statement_id) else {
            EMBEDDED_SQL_DURATION_SECONDS
                .close
                .observe(started.elapsed().as_secs_f64());
            EMBEDDED_SQL_OPERATION_TOTAL.close.invalid.inc();
            self.evidence.error(ErrorClass::InvalidParameter);
            return;
        };
        let result = self.session.lock().await.close_statement(statement_id);
        EMBEDDED_SQL_DURATION_SECONDS
            .close
            .observe(started.elapsed().as_secs_f64());
        match result {
            Ok(()) => EMBEDDED_SQL_OPERATION_TOTAL.close.success.inc(),
            Err(error) => {
                EMBEDDED_SQL_OPERATION_TOTAL.close.invalid.inc();
                self.evidence.error(error.class());
            }
        }
    }

    async fn close_session(&self) -> Result<()> {
        self.session.lock().await.close().await
    }
}

#[async_trait]
impl<W> AsyncMysqlShim<W> for ProtocolBackend
where
    W: AsyncWrite + Send + Unpin,
{
    type Error = Error;

    fn version(&self) -> String {
        SERVER_VERSION.to_owned()
    }

    fn connect_id(&self) -> u32 {
        self.connection_id.get()
    }

    fn default_auth_plugin(&self) -> &str {
        MYSQL_NATIVE_PASSWORD
    }

    async fn auth_plugin_for_username<'a>(&'a self, _user: &[u8]) -> &'a str {
        MYSQL_NATIVE_PASSWORD
    }

    fn salt(&self) -> [u8; AUTH_SALT_BYTES] {
        self.salt
    }

    async fn authenticate(
        &self,
        auth_plugin: &str,
        username: &[u8],
        salt: &[u8],
        auth_data: &[u8],
    ) -> bool {
        let started = Instant::now();
        let authenticated =
            auth_plugin == MYSQL_NATIVE_PASSWORD && self.verifier.verify(username, salt, auth_data);
        EMBEDDED_SQL_DURATION_SECONDS
            .authentication
            .observe(started.elapsed().as_secs_f64());
        if authenticated {
            EMBEDDED_SQL_OPERATION_TOTAL.authentication.success.inc();
        } else {
            EMBEDDED_SQL_OPERATION_TOTAL.authentication.rejected.inc();
            self.evidence.error(ErrorClass::Authentication);
        }
        authenticated
    }

    async fn on_prepare<'a>(
        &'a mut self,
        query: &'a str,
        info: StatementMetaWriter<'a, W>,
    ) -> Result<()> {
        match self.prepare_command(query).await {
            Ok(response) => info
                .reply(
                    response.statement_id.get(),
                    &response.parameters,
                    &response.columns,
                )
                .await
                .map_err(Error::from),
            Err(error) => write_prepare_error(info, &error).await,
        }
    }

    async fn on_execute<'a>(
        &'a mut self,
        statement_id: u32,
        parameters: ParamParser<'a>,
        results: QueryResultWriter<'a, W>,
    ) -> Result<()> {
        let started = Instant::now();
        let Some(statement_id) = NonZeroU32::new(statement_id) else {
            let error = invalid_parameter();
            record_execute_rejection(&self.evidence, &error, started);
            return write_query_error(results, &error).await;
        };
        let parameters = match self.decode_parameters(statement_id, parameters).await {
            Ok(parameters) => parameters,
            Err(error) => {
                record_execute_rejection(&self.evidence, &error, started);
                return write_query_error(results, &error).await;
            }
        };
        match self.execute_command(statement_id, parameters).await {
            Ok(response) => write_query_result(results, response).await,
            Err(error) => write_query_error(results, &error).await,
        }
    }

    async fn on_close(&mut self, statement_id: u32) {
        self.close_statement(statement_id).await;
    }

    async fn on_query<'a>(
        &'a mut self,
        query: &'a str,
        results: QueryResultWriter<'a, W>,
    ) -> Result<()> {
        match self.query_command(query).await {
            Ok(response) => write_query_result(results, response).await,
            Err(error) => write_query_error(results, &error).await,
        }
    }

    async fn on_init<'a>(&'a mut self, database: &'a str, writer: InitWriter<'a, W>) -> Result<()> {
        match self.init_command(database).await {
            Ok(_) => writer.ok().await.map_err(Error::from),
            Err(error) => {
                let packet = error_packet(&error);
                writer
                    .error(packet.kind, packet.message)
                    .await
                    .map_err(Error::from)
            }
        }
    }

    async fn on_disconnect(&mut self) -> Result<()> {
        self.close_session().await
    }
}

fn own_parameters<'a>(
    values: impl IntoIterator<Item = ValueInner<'a>>,
    metadata: &[ParameterMetadata],
    max_parameter_bytes: u64,
) -> Result<Vec<ParameterValue>> {
    let mut values = values.into_iter();
    let mut parameters = Vec::with_capacity(metadata.len());
    let mut total_bytes = 0_u64;
    for parameter in metadata {
        let value = values.next().ok_or_else(invalid_parameter)?;
        let retained_bytes = match (parameter.kind, &value) {
            (_, ValueInner::NULL) if parameter.nullable => 0,
            (_, ValueInner::NULL) => return Err(invalid_parameter()),
            (ParameterKind::Bytes, ValueInner::Bytes(value)) => {
                u64::try_from(value.len()).map_err(|_| resource_limit())?
            }
            (ParameterKind::Bytes, ValueInner::Int(value)) => signed_decimal_bytes(*value),
            (ParameterKind::Bytes, ValueInner::UInt(value)) => unsigned_decimal_bytes(*value),
            (ParameterKind::TpccWarehouseId, ValueInner::Int(value))
                if (1..=i64::try_from(MAX_TPCC_WAREHOUSE_ID).unwrap_or(i64::MAX))
                    .contains(value) =>
            {
                signed_decimal_bytes(*value)
            }
            (ParameterKind::TpccWarehouseId, ValueInner::UInt(value))
                if (1..=MAX_TPCC_WAREHOUSE_ID).contains(value) =>
            {
                unsigned_decimal_bytes(*value)
            }
            (ParameterKind::TpccRun(kind), value) if run_parameter_type_matches(kind, value) => {
                run_parameter_retained_bytes(kind, value)?
            }
            (
                ParameterKind::Sysbench(SysbenchParameterType::SignedInt),
                ValueInner::Int(_) | ValueInner::UInt(_),
            ) => 8,
            (
                ParameterKind::Sysbench(SysbenchParameterType::Text { .. }),
                ValueInner::Bytes(value),
            ) => u64::try_from(value.len()).map_err(|_| resource_limit())?,
            _ => return Err(invalid_parameter()),
        };
        if retained_bytes > parameter.max_bytes {
            return Err(resource_limit());
        }
        total_bytes = total_bytes
            .checked_add(retained_bytes)
            .ok_or_else(resource_limit)?;
        if total_bytes > max_parameter_bytes {
            return Err(resource_limit());
        }
        parameters.push(match value {
            ValueInner::NULL => ParameterValue::Null,
            ValueInner::Bytes(value) => ParameterValue::Bytes(value.to_vec()),
            ValueInner::Int(value) => ParameterValue::Signed(value),
            ValueInner::UInt(value) => ParameterValue::Unsigned(value),
            ValueInner::Double(value) => ParameterValue::Double(value),
            ValueInner::Datetime(value) => ParameterValue::Datetime(value.to_vec()),
            ValueInner::Date(_) | ValueInner::Time(_) => unreachable!(),
        });
    }
    if values.next().is_some() {
        return Err(invalid_parameter());
    }
    Ok(parameters)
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

fn run_parameter_type_matches(kind: RunParameterType, value: &ValueInner<'_>) -> bool {
    match (kind, value) {
        (RunParameterType::SignedInt { minimum, maximum }, ValueInner::Int(value)) => {
            (minimum..=maximum).contains(value)
        }
        (RunParameterType::SignedInt { minimum, maximum }, ValueInner::UInt(value)) => {
            i64::try_from(*value).is_ok_and(|value| (minimum..=maximum).contains(&value))
        }
        (RunParameterType::Decimal { .. }, ValueInner::Bytes(_))
        | (RunParameterType::Decimal { .. }, ValueInner::Int(_))
        | (RunParameterType::Decimal { .. }, ValueInner::UInt(_)) => true,
        (RunParameterType::Decimal { .. }, ValueInner::Double(value)) => value.is_finite(),
        (RunParameterType::DateTime, ValueInner::Bytes(_))
        | (RunParameterType::DateTime, ValueInner::Datetime(_))
        | (RunParameterType::Text { .. }, ValueInner::Bytes(_)) => true,
        _ => false,
    }
}

fn run_parameter_retained_bytes(kind: RunParameterType, value: &ValueInner<'_>) -> Result<u64> {
    match (kind, value) {
        (RunParameterType::SignedInt { .. }, _)
        | (RunParameterType::Decimal { .. }, ValueInner::Int(_))
        | (RunParameterType::Decimal { .. }, ValueInner::UInt(_))
        | (RunParameterType::Decimal { .. }, ValueInner::Double(_)) => Ok(8),
        (_, ValueInner::Bytes(value)) | (_, ValueInner::Datetime(value)) => {
            u64::try_from(value.len()).map_err(|_| resource_limit())
        }
        _ => Err(invalid_parameter()),
    }
}

fn parameter_column(metadata: &ParameterMetadata) -> Column {
    let coltype = match metadata.kind {
        ParameterKind::Bytes => ColumnType::MYSQL_TYPE_BLOB,
        ParameterKind::TpccWarehouseId => ColumnType::MYSQL_TYPE_LONGLONG,
        ParameterKind::TpccRun(RunParameterType::SignedInt { .. }) => {
            ColumnType::MYSQL_TYPE_LONGLONG
        }
        ParameterKind::TpccRun(RunParameterType::Decimal { .. }) => {
            ColumnType::MYSQL_TYPE_NEWDECIMAL
        }
        ParameterKind::TpccRun(RunParameterType::DateTime) => ColumnType::MYSQL_TYPE_DATETIME,
        ParameterKind::TpccRun(RunParameterType::Text { .. }) => ColumnType::MYSQL_TYPE_VAR_STRING,
        ParameterKind::Sysbench(SysbenchParameterType::SignedInt) => ColumnType::MYSQL_TYPE_LONG,
        ParameterKind::Sysbench(SysbenchParameterType::Text { .. }) => {
            ColumnType::MYSQL_TYPE_STRING
        }
    };
    Column {
        table: String::new(),
        column: String::new(),
        coltype,
        colflags: column_flags(metadata.nullable),
    }
}

fn result_column(metadata: &ResultColumn) -> Column {
    let coltype = match metadata.kind {
        ResultColumnKind::Bytes => ColumnType::MYSQL_TYPE_BLOB,
        ResultColumnKind::Utf8 => ColumnType::MYSQL_TYPE_VAR_STRING,
        ResultColumnKind::Text => ColumnType::MYSQL_TYPE_VAR_STRING,
        ResultColumnKind::Decimal => ColumnType::MYSQL_TYPE_NEWDECIMAL,
        ResultColumnKind::Double => ColumnType::MYSQL_TYPE_DOUBLE,
        ResultColumnKind::Signed64 => ColumnType::MYSQL_TYPE_LONGLONG,
        ResultColumnKind::DateTime => ColumnType::MYSQL_TYPE_DATETIME,
    };
    Column {
        table: String::new(),
        column: metadata.name.to_owned(),
        coltype,
        colflags: column_flags(metadata.nullable),
    }
}

fn column_flags(nullable: bool) -> ColumnFlags {
    if nullable {
        ColumnFlags::empty()
    } else {
        ColumnFlags::NOT_NULL_FLAG
    }
}

fn session_status(session: &Session) -> StatusFlags {
    let mut status = StatusFlags::empty();
    if session.autocommit() {
        status.insert(StatusFlags::SERVER_STATUS_AUTOCOMMIT);
    }
    if matches!(
        session.state(),
        TransactionState::Active | TransactionState::Failed
    ) {
        status.insert(StatusFlags::SERVER_STATUS_IN_TRANS);
    }
    status
}

fn validate_result(result: &QueryResult) -> Result<()> {
    if result.rows.len() > MAX_TPCC_RUN_RESULT_ROWS {
        return Err(Error::LocalTransactionInvariant);
    }
    for row in &result.rows {
        if row.len() != result.columns().len() {
            return Err(Error::LocalTransactionInvariant);
        }
        for (column, value) in result.columns().iter().zip(row) {
            let matches = match (column.kind, value) {
                (ResultColumnKind::Bytes, OutputValue::Bytes(_))
                | (ResultColumnKind::Utf8, OutputValue::Utf8(_))
                | (ResultColumnKind::Text, OutputValue::Text(_))
                | (ResultColumnKind::Decimal, OutputValue::Decimal(_))
                | (ResultColumnKind::Signed64, OutputValue::Signed(_))
                | (ResultColumnKind::DateTime, OutputValue::DateTime(_)) => true,
                (ResultColumnKind::Double, OutputValue::Double(value)) => value.is_finite(),
                (_, OutputValue::Null) => column.nullable,
                _ => false,
            };
            if !matches {
                return Err(Error::LocalTransactionInvariant);
            }
        }
    }
    Ok(())
}

async fn write_query_result<W: AsyncWrite + Unpin>(
    results: QueryResultWriter<'_, W>,
    response: ExecutionResponse,
) -> Result<()> {
    validate_result(&response.result)?;
    let results = results.with_status_flags(response.status_flags);
    if response.result.columns().is_empty() {
        return results
            .completed(OkResponse {
                affected_rows: response.result.affected_rows,
                status_flags: response.status_flags,
                ..OkResponse::default()
            })
            .await
            .map_err(Error::from);
    }

    let columns: Vec<_> = response
        .result
        .columns()
        .iter()
        .map(result_column)
        .collect();
    let mut writer = results.start(&columns).await.map_err(Error::from)?;
    for row in &response.result.rows {
        for value in row {
            match value {
                OutputValue::Bytes(value) => writer.write_col(value.as_slice()),
                OutputValue::Utf8(value) => writer.write_col(*value),
                OutputValue::Text(value) => writer.write_col(value.as_slice()),
                OutputValue::Decimal(value) => {
                    let value = value.to_string();
                    writer.write_col(value.as_bytes())
                }
                OutputValue::Double(value) => writer.write_col(*value),
                OutputValue::Signed(value) => writer.write_col(*value),
                OutputValue::DateTime(value) => writer.write_col(value),
                OutputValue::Null => writer.write_col(Option::<i64>::None),
            }
            .map_err(Error::from)?;
        }
        writer.end_row().await.map_err(Error::from)?;
    }
    writer.finish().await.map_err(Error::from)
}

async fn write_prepare_error<W: AsyncWrite + Unpin>(
    writer: StatementMetaWriter<'_, W>,
    error: &Error,
) -> Result<()> {
    let packet = error_packet(error);
    writer
        .error(packet.kind, packet.message)
        .await
        .map_err(Error::from)
}

async fn write_query_error<W: AsyncWrite + Unpin>(
    writer: QueryResultWriter<'_, W>,
    error: &Error,
) -> Result<()> {
    let packet = error_packet(error);
    writer
        .error(packet.kind, packet.message)
        .await
        .map_err(Error::from)
}

fn error_packet(error: &Error) -> ErrorPacket {
    match error {
        Error::Catalog {
            kind: CatalogErrorKind::UnknownDatabase,
        } => ErrorPacket {
            kind: ErrorKind::ER_BAD_DB_ERROR,
            message: b"Unknown database",
        },
        Error::Catalog {
            kind: CatalogErrorKind::NoDatabaseSelected,
        } => ErrorPacket {
            kind: ErrorKind::ER_NO_DB_ERROR,
            message: b"no database selected",
        },
        Error::Row {
            kind: RowErrorKind::Duplicate,
        } => ErrorPacket {
            kind: ErrorKind::ER_DUP_ENTRY,
            message: b"duplicate key",
        },
        Error::LockWaitTimeout { .. } => ErrorPacket {
            kind: ErrorKind::ER_LOCK_WAIT_TIMEOUT,
            message: b"lock wait timeout exceeded",
        },
        Error::Deadlock { .. } => ErrorPacket {
            kind: ErrorKind::ER_LOCK_DEADLOCK,
            message: b"deadlock found when trying to get lock",
        },
        _ => error_packet_for_class(error.class()),
    }
}

fn error_packet_for_class(class: ErrorClass) -> ErrorPacket {
    match class {
        ErrorClass::Configuration => ErrorPacket {
            kind: ErrorKind::ER_UNKNOWN_ERROR,
            message: b"embedded SQL configuration error",
        },
        ErrorClass::Authentication => ErrorPacket {
            kind: ErrorKind::ER_ACCESS_DENIED_ERROR,
            message: b"authentication failed",
        },
        ErrorClass::MalformedProtocol => ErrorPacket {
            kind: ErrorKind::ER_NET_PACKETS_OUT_OF_ORDER,
            message: b"malformed MySQL protocol input",
        },
        ErrorClass::Parse => ErrorPacket {
            kind: ErrorKind::ER_PARSE_ERROR,
            message: b"SQL parse failed",
        },
        ErrorClass::UnsupportedStatement => ErrorPacket {
            kind: ErrorKind::ER_UNSUPPORTED_PS,
            message: b"SQL operation is unsupported",
        },
        ErrorClass::InvalidParameter => ErrorPacket {
            kind: ErrorKind::ER_WRONG_VALUE_FOR_TYPE,
            message: b"prepared parameter is invalid",
        },
        ErrorClass::InvalidSessionState => ErrorPacket {
            kind: ErrorKind::ER_CANT_DO_THIS_DURING_AN_TRANSACTION,
            message: b"operation is invalid for the session state",
        },
        ErrorClass::ResourceLimit => ErrorPacket {
            kind: ErrorKind::ER_OUT_OF_RESOURCES,
            message: b"embedded SQL resource limit exceeded",
        },
        ErrorClass::LocalTransaction => ErrorPacket {
            kind: ErrorKind::ER_UNKNOWN_ERROR,
            message: b"local transaction failed",
        },
        ErrorClass::Undetermined => ErrorPacket {
            kind: ErrorKind::ER_ERROR_DURING_COMMIT,
            message: b"transaction outcome is undetermined",
        },
        ErrorClass::Transport => ErrorPacket {
            kind: ErrorKind::ER_NET_ERROR_ON_WRITE,
            message: b"MySQL transport failed",
        },
        ErrorClass::Shutdown => ErrorPacket {
            kind: ErrorKind::ER_SERVER_SHUTDOWN,
            message: b"embedded SQL server is shutting down",
        },
    }
}

fn parameter_decode_error(error: io::Error) -> Error {
    Error::InvalidInput {
        class: if error.kind() == io::ErrorKind::OutOfMemory {
            ErrorClass::ResourceLimit
        } else {
            ErrorClass::MalformedProtocol
        },
    }
}

fn record_execute_rejection(evidence: &EvidenceRecorder, error: &Error, started: Instant) {
    EMBEDDED_SQL_DURATION_SECONDS
        .execute
        .observe(started.elapsed().as_secs_f64());
    match error.class() {
        ErrorClass::UnsupportedStatement => {
            EMBEDDED_SQL_OPERATION_TOTAL.execute.unsupported.inc();
        }
        ErrorClass::LocalTransaction => {
            EMBEDDED_SQL_OPERATION_TOTAL.execute.local_transaction.inc();
        }
        ErrorClass::Undetermined => {
            EMBEDDED_SQL_OPERATION_TOTAL.execute.undetermined.inc();
        }
        ErrorClass::Transport => EMBEDDED_SQL_OPERATION_TOTAL.execute.transport.inc(),
        ErrorClass::Shutdown => EMBEDDED_SQL_OPERATION_TOTAL.execute.shutdown.inc(),
        ErrorClass::Configuration
        | ErrorClass::Authentication
        | ErrorClass::MalformedProtocol
        | ErrorClass::Parse
        | ErrorClass::InvalidParameter
        | ErrorClass::InvalidSessionState
        | ErrorClass::ResourceLimit => EMBEDDED_SQL_OPERATION_TOTAL.execute.invalid.inc(),
    }
    evidence.error(error.class());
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
        str::FromStr,
        sync::{
            Mutex as StdMutex,
            atomic::{AtomicU64, Ordering},
        },
    };

    use futures::{executor::block_on, future::BoxFuture};

    use super::*;
    use crate::{
        embedded_sql::executor::{
            CommitEvidence, ExecutionApi, ExecutionTransaction, QueryResultColumns,
        },
        storage::local_txn::{BeginRequest, PostApplyPinStatus},
    };

    struct FakeState {
        value: StdMutex<Option<Vec<u8>>>,
        rollbacks: AtomicU64,
    }

    struct FakeApi {
        state: Arc<FakeState>,
    }

    struct FakeTransaction {
        state: Arc<FakeState>,
        group: crate::storage::local_txn::PinnedTableGroup,
        pending_value: Option<Vec<u8>>,
    }

    impl ExecutionApi for FakeApi {
        fn begin(
            &self,
            _request: BeginRequest,
        ) -> BoxFuture<'_, Result<Box<dyn ExecutionTransaction>>> {
            Box::pin(futures::future::ready(Ok(Box::new(FakeTransaction {
                state: Arc::clone(&self.state),
                group: crate::storage::local_txn::PinnedTableGroup::for_test(42, 1, 1, 7),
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
            &self.group
        }

        fn validate_locality(&self) -> Result<()> {
            Ok(())
        }

        fn keyspace_id(&self) -> u32 {
            42
        }

        fn get(&mut self, _key: txn_types::Key) -> BoxFuture<'_, Result<Option<Vec<u8>>>> {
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
            Box::pin(futures::future::ready(Ok(Vec::new())))
        }

        fn acquire_pessimistic_locks(
            &mut self,
            _request: crate::storage::local_txn::PessimisticLockRequest,
        ) -> BoxFuture<'_, Result<crate::storage::local_txn::PessimisticLockBatchResult>> {
            Box::pin(futures::future::ready(Err(Error::RuntimeInvariant)))
        }

        fn put(&mut self, _key: txn_types::Key, value: Vec<u8>) -> Result<()> {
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
            Box::pin(async move {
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
            Box::pin(futures::future::ready(Ok(())))
        }
    }

    fn backend() -> (ProtocolBackend, Arc<FakeState>) {
        let state = Arc::new(FakeState {
            value: StdMutex::new(None),
            rollbacks: AtomicU64::new(0),
        });
        let config = Config {
            enabled: true,
            region_id: 7,
            allow_empty_password: true,
            ..Config::default()
        };
        let executor = Executor::with_api(
            Arc::new(FakeApi {
                state: Arc::clone(&state),
            }),
            config.region_id,
            &config,
        );
        let verifier = CredentialVerifier::from_config(&config).unwrap();
        (
            ProtocolBackend::new(
                Arc::new(executor),
                config,
                verifier,
                *b"12345678901234567890",
                NonZeroU32::new(9).unwrap(),
                EvidenceRecorder::new(),
            ),
            state,
        )
    }

    #[test]
    fn owns_only_supported_bounded_parameter_values() {
        let metadata = [
            ParameterMetadata {
                kind: ParameterKind::Bytes,
                nullable: false,
                max_bytes: 4,
            },
            ParameterMetadata {
                kind: ParameterKind::Bytes,
                nullable: false,
                max_bytes: 3,
            },
        ];
        assert_eq!(
            own_parameters(
                [ValueInner::Bytes(b"key"), ValueInner::Int(-7)],
                &metadata,
                6,
            )
            .unwrap(),
            vec![
                ParameterValue::Bytes(b"key".to_vec()),
                ParameterValue::Signed(-7)
            ]
        );

        for values in [
            vec![ValueInner::Bytes(b"large"), ValueInner::Int(1)],
            vec![ValueInner::Bytes(b"key"), ValueInner::Double(1.0)],
            vec![ValueInner::Bytes(b"key")],
        ] {
            own_parameters(values, &metadata, 6).unwrap_err();
        }
    }

    #[test]
    fn sysbench_binary_int_and_char_parameters_are_typed_and_bounded() {
        let metadata = [
            ParameterMetadata {
                kind: ParameterKind::Sysbench(SysbenchParameterType::SignedInt),
                nullable: false,
                max_bytes: 8,
            },
            ParameterMetadata {
                kind: ParameterKind::Sysbench(SysbenchParameterType::Text { max_bytes: 4 }),
                nullable: false,
                max_bytes: 4,
            },
        ];

        assert_eq!(
            own_parameters(
                [ValueInner::Int(-7), ValueInner::Bytes(b"text")],
                &metadata,
                12,
            )
            .unwrap(),
            vec![
                ParameterValue::Signed(-7),
                ParameterValue::Bytes(b"text".to_vec()),
            ]
        );
        assert_eq!(
            parameter_column(&metadata[0]).coltype,
            ColumnType::MYSQL_TYPE_LONG
        );
        assert_eq!(
            parameter_column(&metadata[1]).coltype,
            ColumnType::MYSQL_TYPE_STRING
        );

        for values in [
            vec![ValueInner::Bytes(b"7"), ValueInner::Bytes(b"text")],
            vec![ValueInner::Int(7), ValueInner::Int(1)],
            vec![ValueInner::Int(7), ValueInner::Bytes(b"large")],
            vec![ValueInner::NULL, ValueInner::Bytes(b"text")],
        ] {
            let expected = if values
                .iter()
                .any(|value| matches!(value, ValueInner::Bytes(value) if value.len() > 4))
            {
                ErrorClass::ResourceLimit
            } else {
                ErrorClass::InvalidParameter
            };
            assert_eq!(
                own_parameters(values, &metadata, 12).unwrap_err().class(),
                expected
            );
        }
    }

    #[test]
    fn tpcc_check_metadata_is_numeric_and_warehouse_ids_are_exactly_bounded() {
        let metadata = [ParameterMetadata {
            kind: ParameterKind::TpccWarehouseId,
            nullable: false,
            max_bytes: 3,
        }];
        for (value, expected) in [
            (ValueInner::Int(1), ParameterValue::Signed(1)),
            (ValueInner::UInt(100), ParameterValue::Unsigned(100)),
        ] {
            assert_eq!(
                own_parameters([value], &metadata, 3).unwrap(),
                vec![expected]
            );
        }
        for value in [
            ValueInner::Int(0),
            ValueInner::Int(101),
            ValueInner::UInt(0),
            ValueInner::UInt(101),
            ValueInner::Bytes(b"1"),
            ValueInner::NULL,
        ] {
            own_parameters([value], &metadata, 3).unwrap_err();
        }

        assert_eq!(
            parameter_column(&metadata[0]).coltype,
            ColumnType::MYSQL_TYPE_LONGLONG
        );
        for (kind, expected) in [
            (ResultColumnKind::Decimal, ColumnType::MYSQL_TYPE_NEWDECIMAL),
            (ResultColumnKind::Double, ColumnType::MYSQL_TYPE_DOUBLE),
            (ResultColumnKind::Signed64, ColumnType::MYSQL_TYPE_LONGLONG),
        ] {
            assert_eq!(
                result_column(&ResultColumn {
                    name: "numeric",
                    kind,
                    nullable: false,
                })
                .coltype,
                expected
            );
        }
    }

    #[test]
    fn protocol_packet_bound_covers_ordinary_and_tpcc_execute_encodings() {
        let (mut backend, _) = backend();
        let ordinary_packet_bytes = backend.max_packet_bytes();
        let parameter_bytes = usize::try_from(backend.config.max_parameter_bytes.0).unwrap();
        let sql_bytes = usize::try_from(backend.config.max_sql_bytes.0).unwrap();

        assert_eq!(backend.config.max_parameters, 64);
        assert!(ordinary_packet_bytes > parameter_bytes);
        assert!(ordinary_packet_bytes > sql_bytes);
        assert!(ordinary_packet_bytes < opensrv_mysql::U24_MAX);

        backend.config.max_parameters = super::super::config::TPCC_MAX_PARAMETERS;
        let tpcc_packet_bytes = backend.max_packet_bytes();
        assert_eq!(backend.config.max_parameters, 135);
        assert!(tpcc_packet_bytes > ordinary_packet_bytes);
        assert!(tpcc_packet_bytes > parameter_bytes);
        assert!(tpcc_packet_bytes < opensrv_mysql::U24_MAX);
    }

    #[test]
    fn error_packets_are_fixed_and_redacted() {
        for class in [
            ErrorClass::Configuration,
            ErrorClass::Authentication,
            ErrorClass::MalformedProtocol,
            ErrorClass::Parse,
            ErrorClass::UnsupportedStatement,
            ErrorClass::InvalidParameter,
            ErrorClass::InvalidSessionState,
            ErrorClass::ResourceLimit,
            ErrorClass::LocalTransaction,
            ErrorClass::Undetermined,
            ErrorClass::Transport,
            ErrorClass::Shutdown,
        ] {
            let packet = error_packet_for_class(class);
            let message = std::str::from_utf8(packet.message).unwrap();
            assert!(!message.contains("sensitive"));
            assert!(packet.kind as u16 > 0);
        }

        for (kind, expected) in [
            (
                CatalogErrorKind::UnknownDatabase,
                ErrorKind::ER_BAD_DB_ERROR,
            ),
            (
                CatalogErrorKind::NoDatabaseSelected,
                ErrorKind::ER_NO_DB_ERROR,
            ),
        ] {
            let error = Error::Catalog { kind };
            let packet = error_packet(&error);
            assert_eq!(packet.kind, expected);
            assert!(!packet.message.is_empty());
            if kind == CatalogErrorKind::UnknownDatabase {
                assert_eq!(packet.message, b"Unknown database");
            }
        }

        let duplicate = Error::Row {
            kind: RowErrorKind::Duplicate,
        };
        let packet = error_packet(&duplicate);
        assert_eq!(packet.kind, ErrorKind::ER_DUP_ENTRY);
        assert_eq!(packet.message, b"duplicate key");
        assert!(
            !std::str::from_utf8(packet.message)
                .unwrap()
                .contains("sensitive")
        );

        let exact_cases: Vec<(Error, ErrorKind, &'static [u8])> = vec![
            (
                Error::InvalidInput {
                    class: ErrorClass::Parse,
                },
                ErrorKind::ER_PARSE_ERROR,
                b"SQL parse failed",
            ),
            (
                Error::Unsupported {
                    class: ErrorClass::UnsupportedStatement,
                },
                ErrorKind::ER_UNSUPPORTED_PS,
                b"SQL operation is unsupported",
            ),
            (
                Error::InvalidInput {
                    class: ErrorClass::InvalidParameter,
                },
                ErrorKind::ER_WRONG_VALUE_FOR_TYPE,
                b"prepared parameter is invalid",
            ),
            (
                Error::Row {
                    kind: RowErrorKind::Duplicate,
                },
                ErrorKind::ER_DUP_ENTRY,
                b"duplicate key",
            ),
            (
                Error::LockWaitTimeout {
                    source: Box::new(crate::storage::local_txn::Error::Disabled),
                },
                ErrorKind::ER_LOCK_WAIT_TIMEOUT,
                b"lock wait timeout exceeded",
            ),
            (
                Error::Deadlock {
                    source: Box::new(crate::storage::local_txn::Error::Disabled),
                },
                ErrorKind::ER_LOCK_DEADLOCK,
                b"deadlock found when trying to get lock",
            ),
            (
                Error::InvalidInput {
                    class: ErrorClass::InvalidSessionState,
                },
                ErrorKind::ER_CANT_DO_THIS_DURING_AN_TRANSACTION,
                b"operation is invalid for the session state",
            ),
            (
                Error::Catalog {
                    kind: CatalogErrorKind::VersionConflict,
                },
                ErrorKind::ER_CANT_DO_THIS_DURING_AN_TRANSACTION,
                b"operation is invalid for the session state",
            ),
            (
                Error::LocalTransaction {
                    source: Box::new(crate::storage::local_txn::Error::NotLocalLeader),
                },
                ErrorKind::ER_UNKNOWN_ERROR,
                b"local transaction failed",
            ),
            (
                Error::InvalidInput {
                    class: ErrorClass::ResourceLimit,
                },
                ErrorKind::ER_OUT_OF_RESOURCES,
                b"embedded SQL resource limit exceeded",
            ),
            (
                Error::LocalTransaction {
                    source: Box::new(crate::storage::local_txn::Error::Undetermined),
                },
                ErrorKind::ER_ERROR_DURING_COMMIT,
                b"transaction outcome is undetermined",
            ),
        ];
        for (error, expected_kind, expected_message) in exact_cases {
            let packet = error_packet(&error);
            assert_eq!(packet.kind, expected_kind);
            assert_eq!(packet.message, expected_message);
            for forbidden in ["sensitive", "region", "value", "sql text"] {
                assert!(
                    !std::str::from_utf8(packet.message)
                        .unwrap()
                        .contains(forbidden)
                );
            }
        }
    }

    #[test]
    fn result_shape_is_validated_before_protocol_writes() {
        let valid = QueryResult {
            affected_rows: 0,
            columns: QueryResultColumns::Static(&[ResultColumn {
                name: "v",
                kind: ResultColumnKind::Bytes,
                nullable: false,
            }]),
            rows: vec![vec![OutputValue::Bytes(b"value".to_vec())]],
        };
        validate_result(&valid).unwrap();

        let invalid = QueryResult {
            affected_rows: 0,
            columns: valid.columns,
            rows: vec![vec![OutputValue::Utf8("wrong")]],
        };
        assert!(validate_result(&invalid).is_err());

        for result in [
            QueryResult {
                affected_rows: 0,
                columns: QueryResultColumns::Static(&[ResultColumn {
                    name: "d",
                    kind: ResultColumnKind::Decimal,
                    nullable: true,
                }]),
                rows: vec![vec![OutputValue::Decimal(
                    tidb_query_datatype::codec::mysql::Decimal::from_str("0.00").unwrap(),
                )]],
            },
            QueryResult {
                affected_rows: 0,
                columns: QueryResultColumns::Static(&[ResultColumn {
                    name: "f",
                    kind: ResultColumnKind::Double,
                    nullable: true,
                }]),
                rows: vec![vec![OutputValue::Double(0.0)]],
            },
            QueryResult {
                affected_rows: 0,
                columns: QueryResultColumns::Static(&[ResultColumn {
                    name: "i",
                    kind: ResultColumnKind::Signed64,
                    nullable: false,
                }]),
                rows: vec![vec![OutputValue::Signed(0)]],
            },
            QueryResult {
                affected_rows: 0,
                columns: QueryResultColumns::Static(&[ResultColumn {
                    name: "n",
                    kind: ResultColumnKind::Decimal,
                    nullable: true,
                }]),
                rows: vec![vec![OutputValue::Null]],
            },
        ] {
            validate_result(&result).unwrap();
        }

        let non_finite = QueryResult {
            affected_rows: 0,
            columns: QueryResultColumns::Static(&[ResultColumn {
                name: "f",
                kind: ResultColumnKind::Double,
                nullable: true,
            }]),
            rows: vec![vec![OutputValue::Double(f64::INFINITY)]],
        };
        assert!(validate_result(&non_finite).is_err());

        let too_many = QueryResult {
            affected_rows: 0,
            columns: QueryResultColumns::Static(&[ResultColumn {
                name: "i",
                kind: ResultColumnKind::Signed64,
                nullable: false,
            }]),
            rows: vec![vec![OutputValue::Signed(0)]; MAX_TPCC_RUN_RESULT_ROWS + 1],
        };
        assert!(validate_result(&too_many).is_err());
    }

    #[test]
    fn text_and_prepared_commands_share_transaction_state_and_results() {
        let (backend, state) = backend();
        assert_eq!(backend.connection_id.get(), 9);
        assert!(backend.verifier.verify(b"root", &backend.salt, b""));
        assert!(!backend.verifier.verify(b"other", &backend.salt, b""));

        let put =
            block_on(backend.prepare_command("INSERT INTO u5_kv (k, v) VALUES (?, ?)")).unwrap();
        assert_eq!(put.parameters.len(), 2);
        assert!(put.columns.is_empty());
        assert_eq!(put.parameters[0].coltype, ColumnType::MYSQL_TYPE_BLOB);

        let begin = block_on(backend.query_command("BEGIN")).unwrap();
        assert!(
            begin
                .status_flags
                .contains(StatusFlags::SERVER_STATUS_IN_TRANS)
        );
        assert!(
            begin
                .status_flags
                .contains(StatusFlags::SERVER_STATUS_AUTOCOMMIT)
        );
        let put_result = block_on(backend.execute_command(
            put.statement_id,
            vec![
                ParameterValue::Bytes(b"key".to_vec()),
                ParameterValue::Bytes(b"value".to_vec()),
            ],
        ))
        .unwrap();
        assert_eq!(put_result.result.affected_rows, 1);
        assert_eq!(*state.value.lock().unwrap(), None);

        let commit = block_on(backend.query_command("COMMIT")).unwrap();
        assert!(
            !commit
                .status_flags
                .contains(StatusFlags::SERVER_STATUS_IN_TRANS)
        );
        assert_eq!(*state.value.lock().unwrap(), Some(b"value".to_vec()));

        let get = block_on(backend.prepare_command("SELECT v FROM u5_kv WHERE k = ?")).unwrap();
        assert_eq!(get.parameters.len(), 1);
        assert_eq!(get.columns.len(), 1);
        let read = block_on(backend.execute_command(
            get.statement_id,
            vec![ParameterValue::Bytes(b"key".to_vec())],
        ))
        .unwrap();
        assert_eq!(
            read.result.rows,
            vec![vec![OutputValue::Bytes(b"value".to_vec())]]
        );

        let text = block_on(backend.query_command("SELECT v FROM u5_kv WHERE k = 'key'")).unwrap();
        assert_eq!(text.result.rows, read.result.rows);
        block_on(backend.init_command("u5")).unwrap();
        for database in ["tpcc", "other"] {
            let error = block_on(backend.init_command(database)).unwrap_err();
            assert!(matches!(
                error,
                Error::Catalog {
                    kind: CatalogErrorKind::UnknownDatabase
                }
            ));
            assert_eq!(error_packet(&error).kind, ErrorKind::ER_BAD_DB_ERROR);
        }
        block_on(backend.close_session()).unwrap();
        assert_eq!(state.rollbacks.load(Ordering::Relaxed), 0);
    }
}
