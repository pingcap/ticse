// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    fmt::{self, Debug, Formatter},
    sync::Arc,
    time::Instant,
};

use super::{
    catalog::snapshot::CatalogSnapshot,
    config::Config,
    error::{Error, Result},
    metrics::{EMBEDDED_SQL_DURATION_SECONDS, EMBEDDED_SQL_OPERATION_TOTAL},
    parser,
    sysbench::{
        inventory::{SysbenchParameterType, SysbenchStatementId, SysbenchStatementKind},
        plan::LocalSysbenchPlan,
        schema::SYSBENCH_DATABASE_NAME,
    },
    tpcc::{
        check::{CheckCandidate, CheckPlan},
        insert::{InsertCandidate, InsertPlan},
        run::{
            inventory::{
                ParameterType as RunParameterType, ResultType as RunResultType, TpccRunStatementId,
            },
            plan::LocalTpccPlan,
        },
        schema::{TPCC_DATABASE_NAME, ValidatedDdl},
    },
    types::{CatalogErrorKind, ErrorClass},
};

pub(crate) const FIXTURE_DATABASE_NAME: &str = "u5";

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct BoundStatement {
    pub(crate) operation: BoundOperation,
    pub(crate) parameter_count: usize,
}

/// Protocol-neutral logical operation produced by the U5 binder.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum BoundOperation {
    Begin,
    SetRoutingValue(u64),
    Commit,
    Rollback,
    PointGet {
        key: BoundOperand,
    },
    Put {
        key: BoundOperand,
        value: BoundOperand,
    },
    TpccInsert(InsertCandidate),
    TpccCheck(CheckCandidate),
    TpccRun(TpccRunStatementId),
    Sysbench(SysbenchStatementId),
    Ddl(ValidatedDdl),
    Explain(Box<BoundOperation>),
    Initialize(SessionInitialization),
}

#[derive(Clone, Eq, PartialEq)]
pub(crate) enum BoundOperand {
    Literal(Vec<u8>),
    Parameter(ParameterSlot),
}

impl Debug for BoundOperand {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Literal(value) => formatter
                .debug_struct("Literal")
                .field("bytes", &value.len())
                .finish(),
            Self::Parameter(slot) => Debug::fmt(slot, formatter),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ParameterSlot {
    pub(crate) index: usize,
    pub(crate) max_bytes: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SessionInitialization {
    SetNamesUtf8Mb4,
    UseFixtureDatabase,
    UseTpccDatabase,
    UseSysbenchDatabase,
    SetAutocommit(bool),
}

impl SessionInitialization {
    pub(crate) fn for_database_name(name: &str) -> Result<Self> {
        if name.eq_ignore_ascii_case(FIXTURE_DATABASE_NAME) {
            return Ok(Self::UseFixtureDatabase);
        }
        if name.eq_ignore_ascii_case(TPCC_DATABASE_NAME) {
            return Ok(Self::UseTpccDatabase);
        }
        if name.eq_ignore_ascii_case(SYSBENCH_DATABASE_NAME) {
            return Ok(Self::UseSysbenchDatabase);
        }
        Err(Error::Catalog {
            kind: CatalogErrorKind::UnknownDatabase,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ParameterKind {
    Bytes,
    TpccWarehouseId,
    TpccRun(RunParameterType),
    Sysbench(SysbenchParameterType),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ParameterMetadata {
    pub(crate) kind: ParameterKind,
    pub(crate) nullable: bool,
    pub(crate) max_bytes: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ResultColumnKind {
    Bytes,
    Utf8,
    Text,
    Decimal,
    Double,
    Signed64,
    DateTime,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ResultColumn {
    pub(crate) name: &'static str,
    pub(crate) kind: ResultColumnKind,
    pub(crate) nullable: bool,
}

const NO_RESULT_COLUMNS: &[ResultColumn] = &[];
const POINT_GET_COLUMNS: &[ResultColumn] = &[ResultColumn {
    name: "v",
    kind: ResultColumnKind::Bytes,
    nullable: false,
}];
const EXPLAIN_COLUMNS: &[ResultColumn] = &[ResultColumn {
    name: "operator",
    kind: ResultColumnKind::Utf8,
    nullable: false,
}];
const SYSBENCH_C_COLUMNS: &[ResultColumn] = &[ResultColumn {
    name: "c",
    kind: ResultColumnKind::Text,
    nullable: false,
}];
const SYSBENCH_SUM_COLUMNS: &[ResultColumn] = &[ResultColumn {
    name: "SUM(k)",
    kind: ResultColumnKind::Signed64,
    nullable: true,
}];
const SYSBENCH_COUNT_COLUMNS: &[ResultColumn] = &[ResultColumn {
    name: "count(k)",
    kind: ResultColumnKind::Signed64,
    nullable: false,
}];
const SYSBENCH_ROW_COLUMNS: &[ResultColumn] = &[
    ResultColumn {
        name: "id",
        kind: ResultColumnKind::Signed64,
        nullable: false,
    },
    ResultColumn {
        name: "k",
        kind: ResultColumnKind::Signed64,
        nullable: false,
    },
    ResultColumn {
        name: "c",
        kind: ResultColumnKind::Text,
        nullable: false,
    },
    ResultColumn {
        name: "pad",
        kind: ResultColumnKind::Text,
        nullable: false,
    },
];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ResultMetadata {
    pub(crate) columns: &'static [ResultColumn],
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum LocalOperatorClass {
    InProcessPointGet,
    InProcessPut,
}

impl LocalOperatorClass {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::InProcessPointGet => "InProcessPointGet",
            Self::InProcessPut => "InProcessPut",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ExplainPlan {
    pub(crate) operator: LocalOperatorClass,
}

/// Local-only executable shape. There is deliberately no remote variant.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum PhysicalPlan {
    Begin,
    SetRoutingValue(u64),
    Commit,
    Rollback,
    InProcessPointGet {
        key: BoundOperand,
    },
    InProcessPut {
        key: BoundOperand,
        value: BoundOperand,
    },
    UnboundTpccInsert(InsertCandidate),
    TpccInsert(InsertPlan),
    UnboundTpccCheck(CheckCandidate),
    TpccCheck(CheckPlan),
    UnboundTpccRun(TpccRunStatementId),
    TpccRun(LocalTpccPlan),
    UnboundSysbench(SysbenchStatementId),
    Sysbench(LocalSysbenchPlan),
    Ddl(ValidatedDdl),
    Explain(ExplainPlan),
    Initialize(SessionInitialization),
}

#[derive(Clone, Debug)]
pub(crate) struct PreparedTemplate {
    pub(crate) plan: PhysicalPlan,
    pub(crate) parameters: Vec<ParameterMetadata>,
    pub(crate) result: ResultMetadata,
    run_result_columns: Option<Arc<[ResultColumn]>>,
    #[cfg(test)]
    pub(crate) statement_bytes: usize,
    catalog_snapshot: Option<Arc<CatalogSnapshot>>,
}

impl PreparedTemplate {
    pub(crate) fn required_database_name(&self) -> Result<Option<&'static str>> {
        let name = match &self.plan {
            PhysicalPlan::Ddl(request @ ValidatedDdl::Table(_)) => Some(request.database_name()),
            PhysicalPlan::UnboundTpccInsert(candidate) => Some(candidate.database_name()),
            PhysicalPlan::TpccInsert(plan) => Some(plan.database_name()?),
            PhysicalPlan::UnboundTpccCheck(_)
            | PhysicalPlan::TpccCheck(_)
            | PhysicalPlan::UnboundTpccRun(_)
            | PhysicalPlan::TpccRun(_) => Some(TPCC_DATABASE_NAME),
            PhysicalPlan::UnboundSysbench(_) | PhysicalPlan::Sysbench(_) => {
                Some(SYSBENCH_DATABASE_NAME)
            }
            PhysicalPlan::Begin
            | PhysicalPlan::SetRoutingValue(_)
            | PhysicalPlan::Commit
            | PhysicalPlan::Rollback
            | PhysicalPlan::InProcessPointGet { .. }
            | PhysicalPlan::InProcessPut { .. }
            | PhysicalPlan::Ddl(ValidatedDdl::Database(_))
            | PhysicalPlan::Explain(_)
            | PhysicalPlan::Initialize(_) => None,
        };
        Ok(name)
    }

    pub(crate) fn bind_catalog(&mut self, snapshot: Arc<CatalogSnapshot>) -> Result<()> {
        let mut retain_snapshot = true;
        match &mut self.plan {
            PhysicalPlan::UnboundTpccInsert(candidate) => {
                self.plan = PhysicalPlan::TpccInsert(candidate.plan(&snapshot)?);
            }
            PhysicalPlan::UnboundTpccCheck(candidate) => {
                self.plan = PhysicalPlan::TpccCheck(candidate.plan(&snapshot)?);
            }
            PhysicalPlan::UnboundTpccRun(id) => {
                let started = Instant::now();
                let plan = LocalTpccPlan::compile(*id, snapshot.clone());
                EMBEDDED_SQL_DURATION_SECONDS
                    .plan
                    .observe(started.elapsed().as_secs_f64());
                match &plan {
                    Ok(_) => EMBEDDED_SQL_OPERATION_TOTAL.plan.success.inc(),
                    Err(_) => EMBEDDED_SQL_OPERATION_TOTAL.plan.invalid.inc(),
                }
                self.plan = PhysicalPlan::TpccRun(plan?);
                retain_snapshot = false;
            }
            PhysicalPlan::UnboundSysbench(id) => {
                self.plan =
                    PhysicalPlan::Sysbench(LocalSysbenchPlan::compile(*id, snapshot.clone())?);
                retain_snapshot = false;
            }
            PhysicalPlan::TpccInsert(_)
            | PhysicalPlan::TpccCheck(_)
            | PhysicalPlan::TpccRun(_)
            | PhysicalPlan::Sysbench(_) => {
                return Err(Error::RuntimeInvariant);
            }
            PhysicalPlan::Begin
            | PhysicalPlan::SetRoutingValue(_)
            | PhysicalPlan::Commit
            | PhysicalPlan::Rollback
            | PhysicalPlan::InProcessPointGet { .. }
            | PhysicalPlan::InProcessPut { .. }
            | PhysicalPlan::Ddl(_)
            | PhysicalPlan::Explain(_)
            | PhysicalPlan::Initialize(_) => {}
        }
        self.catalog_snapshot = retain_snapshot.then_some(snapshot);
        Ok(())
    }

    pub(crate) fn catalog_snapshot(&self) -> Option<&Arc<CatalogSnapshot>> {
        self.catalog_snapshot.as_ref()
    }

    pub(crate) fn result_columns(&self) -> &[ResultColumn] {
        self.run_result_columns
            .as_deref()
            .unwrap_or(self.result.columns)
    }

    pub(crate) fn shared_result_columns(&self) -> Option<&Arc<[ResultColumn]>> {
        self.run_result_columns.as_ref()
    }
}

pub(crate) fn prepare(sql: &str, config: &Config) -> Result<PreparedTemplate> {
    let bound = parser::parse_and_bind(sql, config)?;
    let parameters = collect_parameter_metadata(&bound)?;
    let optimize_started = Instant::now();
    let plan = optimize(bound.operation);
    EMBEDDED_SQL_DURATION_SECONDS
        .optimize
        .observe(optimize_started.elapsed().as_secs_f64());
    match &plan {
        Ok(_) => EMBEDDED_SQL_OPERATION_TOTAL.optimize.success.inc(),
        Err(error) if error.class() == ErrorClass::UnsupportedStatement => {
            EMBEDDED_SQL_OPERATION_TOTAL.optimize.unsupported.inc();
        }
        Err(_) => EMBEDDED_SQL_OPERATION_TOTAL.optimize.invalid.inc(),
    }
    let plan = plan?;
    let result = result_metadata(&plan);
    let run_result_columns = match &plan {
        PhysicalPlan::UnboundTpccRun(id) => Some(run_result_columns(*id)),
        _ => None,
    };
    Ok(PreparedTemplate {
        plan,
        parameters,
        result,
        run_result_columns,
        #[cfg(test)]
        statement_bytes: sql.len(),
        catalog_snapshot: None,
    })
}

fn optimize(operation: BoundOperation) -> Result<PhysicalPlan> {
    match operation {
        BoundOperation::Begin => Ok(PhysicalPlan::Begin),
        BoundOperation::SetRoutingValue(value) => Ok(PhysicalPlan::SetRoutingValue(value)),
        BoundOperation::Commit => Ok(PhysicalPlan::Commit),
        BoundOperation::Rollback => Ok(PhysicalPlan::Rollback),
        BoundOperation::PointGet { key } => Ok(PhysicalPlan::InProcessPointGet { key }),
        BoundOperation::Put { key, value } => Ok(PhysicalPlan::InProcessPut { key, value }),
        BoundOperation::TpccInsert(candidate) => Ok(PhysicalPlan::UnboundTpccInsert(candidate)),
        BoundOperation::TpccCheck(candidate) => Ok(PhysicalPlan::UnboundTpccCheck(candidate)),
        BoundOperation::TpccRun(id) => Ok(PhysicalPlan::UnboundTpccRun(id)),
        BoundOperation::Sysbench(id) => Ok(PhysicalPlan::UnboundSysbench(id)),
        BoundOperation::Ddl(request) => Ok(PhysicalPlan::Ddl(request)),
        BoundOperation::Explain(operation) => {
            let operator = match *operation {
                BoundOperation::PointGet { .. } => LocalOperatorClass::InProcessPointGet,
                BoundOperation::Put { .. } => LocalOperatorClass::InProcessPut,
                _ => return Err(unsupported()),
            };
            Ok(PhysicalPlan::Explain(ExplainPlan { operator }))
        }
        BoundOperation::Initialize(initialization) => Ok(PhysicalPlan::Initialize(initialization)),
    }
}

fn collect_parameter_metadata(bound: &BoundStatement) -> Result<Vec<ParameterMetadata>> {
    if let BoundOperation::TpccRun(id) = &bound.operation {
        let layout = id.descriptor().parameters;
        if bound.parameter_count != layout.len() {
            return Err(invalid_parameter());
        }
        return (0..layout.len())
            .map(|index| {
                let descriptor = layout.parameter(index).ok_or(Error::RuntimeInvariant)?;
                Ok(ParameterMetadata {
                    kind: ParameterKind::TpccRun(descriptor.parameter_type),
                    nullable: descriptor.nullable,
                    max_bytes: descriptor.parameter_type.maximum_encoded_bytes(),
                })
            })
            .collect();
    }
    if let BoundOperation::Sysbench(id) = &bound.operation {
        if bound.parameter_count != id.parameter_count() {
            return Err(invalid_parameter());
        }
        return (0..id.parameter_count())
            .map(|index| {
                let kind = id
                    .kind()
                    .parameter_type(index)
                    .ok_or(Error::RuntimeInvariant)?;
                Ok(ParameterMetadata {
                    kind: ParameterKind::Sysbench(kind),
                    nullable: false,
                    max_bytes: match kind {
                        SysbenchParameterType::SignedInt => 8,
                        SysbenchParameterType::Text { max_bytes } => max_bytes,
                    },
                })
            })
            .collect();
    }
    if let BoundOperation::TpccCheck(candidate) = &bound.operation {
        let parameters = candidate.descriptor().parameters;
        if bound.parameter_count != parameters.len() {
            return Err(invalid_parameter());
        }
        return Ok(parameters.to_vec());
    }
    let mut parameters = vec![None; bound.parameter_count];
    visit_operands(&bound.operation, &mut |operand| {
        let BoundOperand::Parameter(slot) = operand else {
            return Ok(());
        };
        let Some(metadata) = parameters.get_mut(slot.index) else {
            return Err(invalid_parameter());
        };
        let value = ParameterMetadata {
            kind: ParameterKind::Bytes,
            nullable: false,
            max_bytes: slot.max_bytes,
        };
        if metadata.is_some_and(|existing| existing != value) {
            return Err(invalid_parameter());
        }
        *metadata = Some(value);
        Ok(())
    })?;

    parameters
        .into_iter()
        .map(|parameter| parameter.ok_or_else(invalid_parameter))
        .collect()
}

fn visit_operands(
    operation: &BoundOperation,
    visitor: &mut impl FnMut(&BoundOperand) -> Result<()>,
) -> Result<()> {
    match operation {
        BoundOperation::PointGet { key } => visitor(key),
        BoundOperation::Put { key, value } => {
            visitor(key)?;
            visitor(value)
        }
        BoundOperation::Explain(operation) => visit_operands(operation, visitor),
        BoundOperation::Begin
        | BoundOperation::SetRoutingValue(_)
        | BoundOperation::Commit
        | BoundOperation::Rollback
        | BoundOperation::TpccInsert(_)
        | BoundOperation::TpccCheck(_)
        | BoundOperation::TpccRun(_)
        | BoundOperation::Sysbench(_)
        | BoundOperation::Ddl(_)
        | BoundOperation::Initialize(_) => Ok(()),
    }
}

fn result_metadata(plan: &PhysicalPlan) -> ResultMetadata {
    let columns = match plan {
        PhysicalPlan::InProcessPointGet { .. } => POINT_GET_COLUMNS,
        PhysicalPlan::Explain(_) => EXPLAIN_COLUMNS,
        PhysicalPlan::UnboundTpccCheck(candidate) => candidate.descriptor().result.columns,
        PhysicalPlan::TpccCheck(plan) => plan.descriptor().result.columns,
        PhysicalPlan::UnboundTpccRun(_) | PhysicalPlan::TpccRun(_) => NO_RESULT_COLUMNS,
        PhysicalPlan::UnboundSysbench(id) => sysbench_result_columns(id.kind()),
        PhysicalPlan::Sysbench(plan) => sysbench_result_columns(plan.id().kind()),
        PhysicalPlan::Begin
        | PhysicalPlan::SetRoutingValue(_)
        | PhysicalPlan::Commit
        | PhysicalPlan::Rollback
        | PhysicalPlan::InProcessPut { .. }
        | PhysicalPlan::UnboundTpccInsert(_)
        | PhysicalPlan::TpccInsert(_)
        | PhysicalPlan::Ddl(_)
        | PhysicalPlan::Initialize(_) => NO_RESULT_COLUMNS,
    };
    ResultMetadata { columns }
}

fn sysbench_result_columns(kind: SysbenchStatementKind) -> &'static [ResultColumn] {
    match kind {
        SysbenchStatementKind::PointSelect
        | SysbenchStatementKind::SimpleRange
        | SysbenchStatementKind::OrderRange
        | SysbenchStatementKind::DistinctRange => SYSBENCH_C_COLUMNS,
        SysbenchStatementKind::SumRange => SYSBENCH_SUM_COLUMNS,
        SysbenchStatementKind::RandomPoints => SYSBENCH_ROW_COLUMNS,
        SysbenchStatementKind::RandomRanges => SYSBENCH_COUNT_COLUMNS,
        SysbenchStatementKind::IndexUpdate
        | SysbenchStatementKind::NonIndexUpdate
        | SysbenchStatementKind::Delete
        | SysbenchStatementKind::Insert => NO_RESULT_COLUMNS,
    }
}

fn run_result_columns(id: TpccRunStatementId) -> Arc<[ResultColumn]> {
    id.descriptor()
        .result
        .columns
        .iter()
        .map(|column| ResultColumn {
            name: column.name,
            kind: match column.result_type {
                RunResultType::SignedInt => ResultColumnKind::Signed64,
                RunResultType::Decimal { .. } => ResultColumnKind::Decimal,
                RunResultType::DateTime => ResultColumnKind::DateTime,
                RunResultType::Text { .. } => ResultColumnKind::Text,
            },
            nullable: column.nullable,
        })
        .collect::<Vec<_>>()
        .into()
}

fn unsupported() -> Error {
    Error::Unsupported {
        class: ErrorClass::UnsupportedStatement,
    }
}

fn invalid_parameter() -> Error {
    Error::InvalidInput {
        class: ErrorClass::InvalidParameter,
    }
}

#[cfg(test)]
mod tests {
    #[cfg(not(debug_assertions))]
    use std::{
        hint::black_box,
        sync::{Arc, Barrier},
        thread,
        time::Instant,
    };

    use super::*;

    #[test]
    fn prepares_local_point_get_and_put_metadata() {
        let get = prepare("SELECT v FROM u5_kv WHERE k = ?", &Config::default()).unwrap();
        assert!(matches!(get.plan, PhysicalPlan::InProcessPointGet { .. }));
        assert_eq!(
            get.parameters,
            vec![ParameterMetadata {
                kind: ParameterKind::Bytes,
                nullable: false,
                max_bytes: 4096,
            }]
        );
        assert_eq!(get.result.columns, POINT_GET_COLUMNS);

        let put = prepare("INSERT INTO u5_kv (k, v) VALUES (?, ?)", &Config::default()).unwrap();
        assert!(matches!(put.plan, PhysicalPlan::InProcessPut { .. }));
        assert_eq!(put.parameters.len(), 2);
        assert_eq!(put.parameters[0].max_bytes, 4096);
        assert_eq!(put.parameters[1].max_bytes, 1024 * 1024);
        assert_eq!(put.result.columns, NO_RESULT_COLUMNS);
    }

    #[test]
    fn prepares_control_initialization_and_bounded_explain() {
        for (sql, expected) in [
            ("BEGIN", PhysicalPlan::Begin),
            ("COMMIT", PhysicalPlan::Commit),
            ("ROLLBACK", PhysicalPlan::Rollback),
            (
                "SET autocommit = 1",
                PhysicalPlan::Initialize(SessionInitialization::SetAutocommit(true)),
            ),
        ] {
            assert_eq!(prepare(sql, &Config::default()).unwrap().plan, expected);
        }

        let explain = prepare(
            "EXPLAIN INSERT INTO u5_kv (k, v) VALUES ('private-key', ?)",
            &Config::default(),
        )
        .unwrap();
        assert_eq!(
            explain.plan,
            PhysicalPlan::Explain(ExplainPlan {
                operator: LocalOperatorClass::InProcessPut,
            })
        );
        assert_eq!(LocalOperatorClass::InProcessPut.label(), "InProcessPut");
        assert_eq!(explain.parameters.len(), 1);
        assert_eq!(explain.result.columns, EXPLAIN_COLUMNS);
        assert!(!format!("{explain:?}").contains("private-key"));
    }

    #[test]
    fn prepares_canonical_ddl_without_parameters_or_raw_sql() {
        let template = prepare("CREATE DATABASE tpcc", &Config::default()).unwrap();
        assert_eq!(
            template.plan,
            PhysicalPlan::Ddl(ValidatedDdl::Database(TPCC_DATABASE_NAME))
        );
        assert!(template.parameters.is_empty());
        assert_eq!(template.result.columns, NO_RESULT_COLUMNS);
        assert!(!format!("{template:?}").contains("CREATE DATABASE"));
        assert!(!format!("{template:?}").contains("tpcc"));
    }

    #[test]
    fn literal_templates_have_no_parameter_metadata_or_debug_values() {
        let sql = "SELECT v FROM u5_kv WHERE k = 'private-key'";
        let template = prepare(sql, &Config::default()).unwrap();

        assert!(template.parameters.is_empty());
        assert_eq!(template.statement_bytes, sql.len());
        assert!(!format!("{template:?}").contains("private-key"));
    }

    #[cfg(not(debug_assertions))]
    #[test]
    fn parse_bind_optimize_p99_is_bounded_at_exactly_sixteen_callers() {
        const CALLERS: usize = 16;
        const WARMUP_PER_CALLER: usize = 64;
        const SAMPLES_PER_CALLER: usize = 128;
        const MAX_P99_NANOS: u128 = 250_000;

        let barrier = Arc::new(Barrier::new(CALLERS + 1));
        let config = Arc::new(Config::default());
        let mut callers = Vec::with_capacity(CALLERS);
        for caller in 0..CALLERS {
            let barrier = Arc::clone(&barrier);
            let config = Arc::clone(&config);
            callers.push(thread::spawn(move || {
                let sql = if caller % 2 == 0 {
                    "SELECT v FROM u5_kv WHERE k = ?"
                } else {
                    "INSERT INTO u5_kv (k, v) VALUES (?, ?)"
                };
                barrier.wait();
                for _ in 0..WARMUP_PER_CALLER {
                    black_box(prepare(sql, &config).unwrap());
                }
                let mut samples = Vec::with_capacity(SAMPLES_PER_CALLER);
                for _ in 0..SAMPLES_PER_CALLER {
                    let started = Instant::now();
                    black_box(prepare(sql, &config).unwrap());
                    samples.push(started.elapsed().as_nanos());
                }
                samples
            }));
        }

        barrier.wait();
        let mut samples = Vec::with_capacity(CALLERS * SAMPLES_PER_CALLER);
        for caller in callers {
            samples.extend(caller.join().unwrap());
        }
        samples.sort_unstable();
        let p99_index = (samples.len() * 99).div_ceil(100) - 1;
        let p99_nanos = samples[p99_index];
        println!(
            "embedded SQL parse-bind-optimize callers={} samples={} p99={}ns",
            CALLERS,
            samples.len(),
            p99_nanos
        );
        assert!(
            p99_nanos <= MAX_P99_NANOS,
            "parse-bind-optimize P99 {}ns exceeds {}ns",
            p99_nanos,
            MAX_P99_NANOS
        );
    }
}
