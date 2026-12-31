// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{
    collections::HashSet,
    future::{Future, poll_fn},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::Poll,
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use api_version::ApiV1;
use kvproto::coprocessor::KeyRange;
use serde::{Deserialize, Serialize};
use tidb_query_common::storage::{StubAccessor, test_fixture::FixtureStorage};
use tidb_query_datatype::{
    Collation, FieldTypeAccessor, FieldTypeTp,
    codec::{
        datum::{self, Datum},
        table::{encode_index_seek_key, encode_row, encode_row_key},
    },
    expr::EvalContext,
};
use tidb_query_executors::runner::BatchExecutorsRunner;
use tikv::storage::config::ReadRescheduleOptions;
use tikv_util::deadline::Deadline;
use tipb::{ColumnInfo, DagRequest, ExecType, Executor, Expr, FieldType, ScalarFuncSig};
use tipb_helper::ExprDefBuilder;

use crate::config::KeyspaceGroupConfig;

const TABLE_ID: i64 = 1;
const INDEX_ID: i64 = 1;

// Non-unique integer index keys end with the row handle. The prepared
// integer column and the handle both equal the zero-based row ID.
fn index_key(ctx: &mut EvalContext, id: i64) -> Result<Vec<u8>> {
    let encoded = datum::encode_key(ctx, &[Datum::I64(id), Datum::I64(id)])?;
    Ok(encode_index_seek_key(TABLE_ID, INDEX_ID, &encoded))
}

/// One immutable table per group. The implicit integer handle is named id.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PrepareConfig {
    pub rows: i64,
    #[serde(default)]
    columns: Vec<Column>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    index: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "kebab-case", deny_unknown_fields)]
enum Column {
    Int { name: String },
    Text { name: String, length: usize },
}

impl Column {
    fn name(&self) -> &str {
        match self {
            Self::Int { name } | Self::Text { name, .. } => name,
        }
    }
}

impl PrepareConfig {
    /// Check the schema before allocating any rows.
    pub fn validate(&self) -> Result<()> {
        ensure!(self.rows > 0, "prepare.rows must be positive");
        let mut names = HashSet::from(["id"]);
        for column in &self.columns {
            let name = column.name();
            ensure!(
                !name.trim().is_empty() && names.insert(name),
                "empty or duplicate column {name:?}"
            );
            if let Column::Text { length, .. } = column {
                ensure!(*length > 0, "column {name:?} needs a positive length");
            }
        }
        if self.index.is_some() {
            self.index_column_id()?;
        }
        Ok(())
    }

    fn index_column_id(&self) -> Result<i64> {
        let name = self
            .index
            .as_deref()
            .context("index-scan requires prepare.index")?;
        let pos = self
            .columns
            .iter()
            .position(|c| c.name() == name)
            .with_context(|| format!("unknown index column {name:?}"))?;
        ensure!(
            matches!(self.columns[pos], Column::Int { .. }),
            "index column {name:?} must be an integer"
        );
        Ok(pos as i64 + 2)
    }

    /// Apply a length override before the table is materialized.
    pub fn set_length(&mut self, name: &str, value: usize) -> Result<()> {
        let Some(Column::Text { length, .. }) = self.columns.iter_mut().find(|c| c.name() == name)
        else {
            anyhow::bail!("expected a text column, got {name:?}");
        };
        *length = value;
        Ok(())
    }

    fn storage(&self) -> Result<FixtureStorage> {
        let mut ctx = EvalContext::default();
        let ids: Vec<_> = (2..self.columns.len() as i64 + 2).collect();
        let mut data = std::collections::BTreeMap::new();
        for id in 0..self.rows {
            if self.index.is_some() {
                data.insert(index_key(&mut ctx, id)?, Ok(Vec::new()));
            }
            let values = self
                .columns
                .iter()
                .map(|column| match column {
                    Column::Int { .. } => Datum::I64(id),
                    Column::Text { length, .. } => {
                        let unit = b"keyword99: sample information. ";
                        let mut bytes = unit.repeat(length.div_ceil(unit.len()));
                        bytes.truncate(*length);
                        Datum::Bytes(bytes)
                    }
                })
                .collect();
            data.insert(
                encode_row_key(TABLE_ID, id),
                Ok(encode_row(&mut ctx, values, &ids)?),
            );
        }
        Ok(FixtureStorage::new(data))
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "kebab-case")]
enum Predicate {
    Eq,
    Like,
    Regexp,
}

/// A root-first operator tree. Only the leaf owns the scan range.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "kebab-case", deny_unknown_fields)]
pub enum CoprocessorConfig {
    TableScan {
        #[serde(default)]
        start: i64,
        rows: Option<i64>,
    },
    IndexScan {
        #[serde(default)]
        start: i64,
        rows: Option<i64>,
    },
    Selection {
        condition: Condition,
        child: Box<Self>,
    },
    Limit {
        count: u64,
        child: Box<Self>,
    },
}

/// Each term compares the same column against a different constant.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Condition {
    op: Predicate,
    column: Option<String>,
    #[serde(default = "one")]
    pub terms: usize,
}

fn one() -> usize {
    1
}

impl Condition {
    fn offset(&self, table: &PrepareConfig, index_scan: bool) -> Result<usize> {
        let name = self.column.as_deref().unwrap_or("id");
        if index_scan {
            // IndexScan emits the indexed column followed by the handle.
            if name == "id" {
                return Ok(1);
            }
            ensure!(
                table.index.as_deref() == Some(name),
                "column {name:?} is not covered by the index"
            );
            return Ok(0);
        }
        if name == "id" {
            return Ok(0);
        }
        table
            .columns
            .iter()
            .position(|c| c.name() == name)
            .map(|i| i + 1)
            .with_context(|| format!("unknown column {name:?}"))
    }

    fn validate(&self, table: &PrepareConfig, index_scan: bool) -> Result<()> {
        let offset = self.offset(table, index_scan)?;
        let text =
            !index_scan && offset > 0 && matches!(table.columns[offset - 1], Column::Text { .. });
        ensure!(self.terms > 0, "terms must be positive");
        match self.op {
            Predicate::Eq => ensure!(!text, "eq requires an integer column"),
            Predicate::Like | Predicate::Regexp => {
                ensure!(text, "like and regexp require a text column")
            }
        }
        Ok(())
    }

    // Keep the tree balanced even for thousands of OR terms.
    fn expression(&self, offset: usize, terms: std::ops::Range<usize>) -> Expr {
        if terms.len() > 1 {
            let mid = terms.start + terms.len() / 2;
            return ExprDefBuilder::scalar_func(ScalarFuncSig::LogicalOr, FieldTypeTp::LongLong)
                .push_child(self.expression(offset, terms.start..mid))
                .push_child(self.expression(offset, mid..terms.end))
                .build();
        }
        let i = terms.start;
        if self.op == Predicate::Eq {
            return ExprDefBuilder::scalar_func(ScalarFuncSig::EqInt, FieldTypeTp::LongLong)
                .push_child(ExprDefBuilder::column_ref(offset, FieldTypeTp::LongLong))
                .push_child(ExprDefBuilder::constant_int(i as i64))
                .build();
        }
        let (sig, pattern) = if self.op == Predicate::Like {
            (ScalarFuncSig::LikeSig, format!("%keyword{i:02}%"))
        } else {
            (ScalarFuncSig::RegexpLikeSig, format!("keyword{i:02}[a-z]+"))
        };
        let mut text: FieldType = FieldTypeTp::VarString.into();
        text.as_mut_accessor().set_collation(Collation::Utf8Mb4Bin);
        let mut result: FieldType = FieldTypeTp::LongLong.into();
        result
            .as_mut_accessor()
            .set_collation(Collation::Utf8Mb4Bin);
        let mut constant = ExprDefBuilder::constant_bytes(pattern.into_bytes()).build();
        constant.set_field_type(text.clone());
        let builder = ExprDefBuilder::scalar_func(sig, result)
            .push_child(ExprDefBuilder::column_ref(offset, text))
            .push_child(constant);
        if self.op == Predicate::Like {
            builder.push_child(ExprDefBuilder::constant_int(92)).build()
        } else {
            builder.build()
        }
    }
}

impl CoprocessorConfig {
    fn uses_index(&self) -> bool {
        match self {
            Self::TableScan { .. } => false,
            Self::IndexScan { .. } => true,
            Self::Limit { child, .. } | Self::Selection { child, .. } => child.uses_index(),
        }
    }

    /// Check every operator before materializing the table.
    pub fn validate(&self, table: &PrepareConfig) -> Result<()> {
        let index_scan = self.uses_index();
        if index_scan {
            table.index_column_id()?;
        }
        self.validate_node(table, index_scan)
    }

    fn validate_node(&self, table: &PrepareConfig, index_scan: bool) -> Result<()> {
        match self {
            Self::TableScan { start, rows } | Self::IndexScan { start, rows } => {
                ensure!(
                    (0..table.rows).contains(start),
                    "start outside prepared table"
                );
                let remaining = table.rows - start;
                ensure!(
                    (1..=remaining).contains(&rows.unwrap_or(remaining)),
                    "rows outside prepared table"
                );
                Ok(())
            }
            Self::Selection { condition, child } => {
                condition.validate(table, index_scan)?;
                child.validate_node(table, index_scan)
            }
            Self::Limit { count, child } => {
                ensure!(*count > 0, "limit.count must be positive");
                child.validate_node(table, index_scan)
            }
        }
    }

    // TiKV consumes DAGRequest.executors in source-to-root order.
    fn append_to(
        &self,
        table: &PrepareConfig,
        dag: &mut DagRequest,
        index_scan: bool,
    ) -> Result<KeyRange> {
        match self {
            Self::TableScan { start, rows } | Self::IndexScan { start, rows } => {
                let end = rows.map_or(table.rows, |count| start + count);
                let mut range = KeyRange::default();
                if index_scan {
                    let mut ctx = EvalContext::default();
                    range.set_start(index_key(&mut ctx, *start)?);
                    range.set_end(index_key(&mut ctx, end)?);
                    dag.mut_executors().push(table.index_scan()?);
                } else {
                    range.set_start(encode_row_key(TABLE_ID, *start));
                    range.set_end(encode_row_key(TABLE_ID, end));
                    dag.mut_executors().push(table.scan());
                }
                Ok(range)
            }
            Self::Selection { condition, child } => {
                let range = child.append_to(table, dag, index_scan)?;
                let mut selection = Executor::default();
                selection.set_tp(ExecType::TypeSelection);
                selection.mut_selection().mut_conditions().push(
                    condition.expression(condition.offset(table, index_scan)?, 0..condition.terms),
                );
                dag.mut_executors().push(selection);
                Ok(range)
            }
            Self::Limit { count, child } => {
                let range = child.append_to(table, dag, index_scan)?;
                let mut limit = Executor::default();
                limit.set_tp(ExecType::TypeLimit);
                limit.mut_limit().set_limit(*count);
                dag.mut_executors().push(limit);
                Ok(range)
            }
        }
    }
}

impl PrepareConfig {
    fn index_scan(&self) -> Result<Executor> {
        let mut scan = Executor::default();
        scan.set_tp(ExecType::TypeIndexScan);
        let index = scan.mut_idx_scan();
        index.set_table_id(TABLE_ID);
        index.set_index_id(INDEX_ID);
        let mut column: ColumnInfo = FieldTypeTp::LongLong.into();
        column.set_column_id(self.index_column_id()?);
        index.mut_columns().push(column);
        index.mut_columns().push(Self::handle());
        Ok(scan)
    }

    fn handle() -> ColumnInfo {
        let mut handle: ColumnInfo = FieldTypeTp::LongLong.into();
        handle.set_column_id(1);
        handle.set_pk_handle(true);
        handle
    }

    fn scan(&self) -> Executor {
        let mut scan = Executor::default();
        scan.set_tp(ExecType::TypeTableScan);
        let table_scan = scan.mut_tbl_scan();
        table_scan.set_table_id(TABLE_ID);
        table_scan.mut_columns().push(Self::handle());
        for (i, column) in self.columns.iter().enumerate() {
            let mut info: ColumnInfo = match column {
                Column::Int { .. } => FieldTypeTp::LongLong.into(),
                Column::Text { .. } => FieldTypeTp::VarString.into(),
            };
            info.as_mut_accessor().set_collation(Collation::Utf8Mb4Bin);
            info.set_column_id(i as i64 + 2);
            table_scan.mut_columns().push(info);
        }
        scan
    }
}

/// The template storage has no active cursor. Each request scans its own clone.
pub struct CopTask {
    storage: FixtureStorage,
    dag: DagRequest,
    range: KeyRange,
}

impl CopTask {
    /// Build templates in task order before the simulation clock starts.
    pub fn prepare_group(group: &KeyspaceGroupConfig) -> Result<Vec<Option<Arc<Self>>>> {
        let mut storage = None;
        let mut plans = Vec::with_capacity(group.tasks.len());
        for task in &group.tasks {
            let Some(config) = task.coprocessor.as_ref().filter(|_| task.enabled) else {
                plans.push(None);
                continue;
            };
            let table = group.prepare.as_ref().context("missing prepare")?;
            let data = match &storage {
                Some(data) => data,
                None => storage.insert(table.storage()?),
            };
            let mut dag = DagRequest::default();
            let index_scan = config.uses_index();
            let range = config.append_to(table, &mut dag, index_scan)?;
            dag.set_output_offsets(vec![u32::from(index_scan)]);
            plans.push(Some(Arc::new(Self {
                storage: data.clone(),
                dag,
                range,
            })));
        }
        Ok(plans)
    }

    /// Execute one DAG, returning false if the controller cancels the request.
    pub async fn run(&self, cancelled: &AtomicBool) -> Result<bool> {
        if cancelled.load(Ordering::Relaxed) {
            return Ok(false);
        }
        let mut runner = BatchExecutorsRunner::from_request::<_, ApiV1>(
            self.dag.clone(),
            vec![self.range.clone()],
            None, // scan_limiter
            self.storage.clone(),
            StubAccessor::none(),
            Deadline::from_now(Duration::from_secs(300)),
            0, // stream_row_limit (unary request)
            None,
            None,
            u64::MAX,
            None,
            ReadRescheduleOptions::default().range_scan(),
        )?;
        let mut request = std::pin::pin!(runner.handle_request());
        poll_fn(|cx| {
            if cancelled.load(Ordering::Relaxed) {
                return Poll::Ready(Ok(false));
            }
            request.as_mut().poll(cx).map(|result| {
                let (response, _) = result?;
                ensure!(
                    !response.has_error(),
                    "DAG error: {:?}",
                    response.get_error()
                );
                Ok(true)
            })
        })
        .await
    }
}
