// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Exact, side-effect-free planning for the frozen go-tpc load statements.

use std::{
    collections::HashSet,
    convert::TryFrom,
    fmt::{self, Debug, Formatter},
    str::FromStr,
};

use sqlparser::ast::{Expr, Insert, SetExpr, TableObject, UnaryOperator, Value};
use tidb_query_datatype::{
    codec::mysql::{Decimal, Time},
    expr::EvalContext,
};
use txn_types::{Key, TimeStamp};

use super::schema::{PrimaryHandleTemplate, SqlType, TableSchema, supported_table_schema};
use crate::{
    embedded_sql::{
        catalog::{
            records::{CatalogVisibility, TableBundle},
            snapshot::CatalogSnapshot,
        },
        config::{
            Config, MAX_TPCC_INSERT_ROWS, REQUIRED_TPCC_KEY_BYTES, REQUIRED_TPCC_MUTATION_BYTES,
            REQUIRED_TPCC_MUTATIONS, REQUIRED_TPCC_VALUE_BYTES,
        },
        error::{Error, Result},
        types::{CatalogErrorKind, ErrorClass, RowErrorKind},
    },
    storage::{
        local_txn::PinnedTableGroup,
        table_group_codec::{
            self, ColumnDescriptor, Datum, KeyFamily, RowHandle, TableGroupKeyCodec,
            encode_index_value, encode_row_handle, encode_row_value, encode_secondary_index_suffix,
        },
    },
};

#[derive(Clone, Eq, PartialEq)]
pub(crate) struct InsertCandidate {
    schema: &'static TableSchema,
    rows: Vec<Vec<Datum>>,
    handles: InsertHandles,
}

impl InsertCandidate {
    pub(crate) fn database_name(&self) -> &'static str {
        self.schema.database_name
    }

    pub(crate) fn plan(&mut self, snapshot: &CatalogSnapshot) -> Result<InsertPlan> {
        let table = snapshot
            .table_by_name(self.schema.name)
            .ok_or_else(|| catalog_error(CatalogErrorKind::MissingRecord))?;
        if table
            .template()
            .map_err(|_| catalog_error(CatalogErrorKind::CorruptRecord))?
            != self.schema
        {
            return Err(catalog_error(CatalogErrorKind::VersionConflict));
        }
        let rows = std::mem::take(&mut self.rows);
        let handles = std::mem::replace(&mut self.handles, InsertHandles::Clustered(Vec::new()));
        InsertPlan::from_bound_rows(snapshot, table, rows, handles)
    }
}

impl Debug for InsertCandidate {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("InsertCandidate")
            .field("table", &"<redacted>")
            .field("row_count", &self.rows.len())
            .finish()
    }
}

#[derive(Clone, Eq, PartialEq)]
pub(crate) enum InsertHandles {
    Clustered(Vec<RowHandle>),
    HiddenHistory(Vec<HistoryHandleInput>),
}

impl InsertHandles {
    fn len(&self) -> usize {
        match self {
            Self::Clustered(handles) => handles.len(),
            Self::HiddenHistory(handles) => handles.len(),
        }
    }
}

impl Debug for InsertHandles {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        let (kind, count) = match self {
            Self::Clustered(handles) => ("clustered", handles.len()),
            Self::HiddenHistory(handles) => ("hidden_history", handles.len()),
        };
        formatter
            .debug_struct("InsertHandles")
            .field("kind", &kind)
            .field("count", &count)
            .finish()
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) struct HistoryHandleInput {
    pub(crate) warehouse_id: i64,
    pub(crate) district_id: i64,
    pub(crate) row_ordinal: u16,
}

impl Debug for HistoryHandleInput {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("HistoryHandleInput(<redacted>)")
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct ProjectedMutationBudget {
    pub(crate) row_key_count: usize,
    pub(crate) secondary_index_key_count: usize,
    pub(crate) mutation_count: usize,
    pub(crate) row_key_bytes: u64,
    pub(crate) secondary_index_key_bytes: u64,
    pub(crate) row_value_bytes: u64,
    pub(crate) secondary_index_value_bytes: u64,
    pub(crate) mutation_bytes: u64,
}

#[derive(Clone, Eq, PartialEq)]
pub(crate) struct InsertPlan {
    table: TableBundle,
    columns: Vec<ColumnDescriptor>,
    rows: Vec<Vec<Datum>>,
    handles: InsertHandles,
    affected_rows: usize,
    budget: ProjectedMutationBudget,
}

impl InsertPlan {
    pub(crate) fn database_name(&self) -> Result<&'static str> {
        self.table
            .template()
            .map(|schema| schema.database_name)
            .map_err(|_| catalog_error(CatalogErrorKind::CorruptRecord))
    }

    /// Builds a complete row/index Insert plan from already typed TPCC rows.
    ///
    /// U7 uses this narrow entry point after exact run-plan and parameter
    /// validation so load and transaction Inserts retain one durable codec.
    pub(crate) fn from_bound_rows(
        snapshot: &CatalogSnapshot,
        table: &TableBundle,
        rows: Vec<Vec<Datum>>,
        handles: InsertHandles,
    ) -> Result<Self> {
        let schema = table
            .template()
            .map_err(|_| catalog_error(CatalogErrorKind::CorruptRecord))?;
        if snapshot.table_by_id(table.table_id()) != Some(table)
            || table.visibility() != CatalogVisibility::Public
            || table.semantic_ddl_digest() != schema.ddl_digest()
        {
            return Err(catalog_error(CatalogErrorKind::VersionConflict));
        }
        if rows.is_empty() || rows.len() != handles.len() {
            return Err(Error::RuntimeInvariant);
        }
        if rows.len() > MAX_TPCC_INSERT_ROWS {
            return Err(row_error(RowErrorKind::ResourceLimit));
        }
        if rows.iter().any(|row| row.len() != schema.columns.len()) {
            return Err(row_error(RowErrorKind::InvalidColumn));
        }
        validate_handles(schema, &rows, &handles)?;

        let columns = table_columns(table, schema)?;
        let budget = project_budget(snapshot.codec()?, table, schema, &columns, &rows, &handles)?;
        Ok(Self {
            table: table.clone(),
            columns,
            rows,
            handles,
            affected_rows: budget.row_key_count,
            budget,
        })
    }

    #[cfg(test)]
    pub(crate) fn table(&self) -> &TableBundle {
        &self.table
    }

    #[cfg(test)]
    pub(crate) fn columns(&self) -> &[ColumnDescriptor] {
        &self.columns
    }

    #[cfg(test)]
    pub(crate) fn rows(&self) -> &[Vec<Datum>] {
        &self.rows
    }

    #[cfg(test)]
    pub(crate) fn handles(&self) -> &InsertHandles {
        &self.handles
    }

    pub(crate) fn affected_rows(&self) -> usize {
        self.affected_rows
    }

    pub(crate) fn budget(&self) -> ProjectedMutationBudget {
        self.budget
    }

    pub(crate) fn materialize(
        &self,
        snapshot: &CatalogSnapshot,
        group: &PinnedTableGroup,
        start_ts: TimeStamp,
    ) -> Result<MaterializedInsert> {
        if start_ts.is_zero() {
            return Err(Error::LocalTransactionInvariant);
        }
        if !snapshot.matches_data_group(group)
            || snapshot.table_by_id(self.table.table_id()) != Some(&self.table)
        {
            return Err(catalog_error(CatalogErrorKind::VersionConflict));
        }

        let schema = self
            .table
            .template()
            .map_err(|_| catalog_error(CatalogErrorKind::CorruptRecord))?;
        let codec = snapshot.data_codec(group)?;
        let primary_columns = primary_columns(schema, &self.columns);
        let index_ids = self.table.secondary_index_ids().collect::<Vec<_>>();
        if index_ids.len() != schema.secondary_indexes.len() {
            return Err(catalog_error(CatalogErrorKind::CorruptRecord));
        }

        let mut budget = ProjectedMutationBudget {
            mutation_count: self.budget.mutation_count,
            ..ProjectedMutationBudget::default()
        };
        let mut mutations = Vec::with_capacity(self.budget.mutation_count);
        let index_value = encode_index_value();
        for (row_index, row) in self.rows.iter().enumerate() {
            let handle = materialized_handle(&self.handles, row_index, start_ts)?;
            let encoded_handle =
                encode_row_handle(&primary_columns, &handle).map_err(map_input_codec_error)?;
            let row_key = codec
                .row_key(
                    self.table.table_id(),
                    self.table.partition_id(),
                    &encoded_handle,
                )
                .map_err(map_input_codec_error)?;
            validate_owner(codec, &row_key, &self.table, None)?;
            add_key_bytes(&mut budget.row_key_bytes, &row_key)?;
            budget.row_key_count = budget
                .row_key_count
                .checked_add(1)
                .ok_or_else(|| row_error(RowErrorKind::ResourceLimit))?;
            let row_value = encode_row_value(self.table.versions().schema, &self.columns, row)
                .map_err(map_input_codec_error)?;
            add_value_bytes(&mut budget.row_value_bytes, row_value.len())?;
            mutations.push(InsertMutation {
                key: row_key,
                value: row_value,
            });

            for (index, index_id) in schema.secondary_indexes.iter().zip(&index_ids) {
                let index_columns = index
                    .columns
                    .iter()
                    .map(|ordinal| self.columns[usize::from(*ordinal) - 1])
                    .collect::<Vec<_>>();
                let index_values = index
                    .columns
                    .iter()
                    .map(|ordinal| row[usize::from(*ordinal) - 1].clone())
                    .collect::<Vec<_>>();
                let suffix = encode_secondary_index_suffix(
                    &index_columns,
                    &index_values,
                    &primary_columns,
                    &handle,
                )
                .map_err(map_input_codec_error)?;
                let index_key = codec
                    .secondary_index_key(
                        self.table.table_id(),
                        self.table.partition_id(),
                        *index_id,
                        &suffix,
                    )
                    .map_err(map_input_codec_error)?;
                validate_owner(codec, &index_key, &self.table, Some(*index_id))?;
                add_key_bytes(&mut budget.secondary_index_key_bytes, &index_key)?;
                budget.secondary_index_key_count = budget
                    .secondary_index_key_count
                    .checked_add(1)
                    .ok_or_else(|| row_error(RowErrorKind::ResourceLimit))?;
                add_value_bytes(&mut budget.secondary_index_value_bytes, index_value.len())?;
                mutations.push(InsertMutation {
                    key: index_key,
                    value: index_value.clone(),
                });
            }
        }

        mutations.sort_unstable_by(|left, right| left.key.cmp(&right.key));
        if mutations.windows(2).any(|pair| pair[0].key == pair[1].key) {
            return Err(row_error(RowErrorKind::Duplicate));
        }
        finalize_budget(
            &mut budget,
            self.rows.len(),
            schema.secondary_indexes.len(),
            mutations.len(),
        )?;
        if budget != self.budget {
            return Err(Error::RuntimeInvariant);
        }
        Ok(MaterializedInsert {
            mutations,
            affected_rows: self.affected_rows,
        })
    }
}

pub(crate) struct MaterializedInsert {
    mutations: Vec<InsertMutation>,
    affected_rows: usize,
}

impl MaterializedInsert {
    pub(crate) fn affected_rows(&self) -> usize {
        self.affected_rows
    }

    #[cfg(test)]
    pub(crate) fn mutation_count(&self) -> usize {
        self.mutations.len()
    }

    pub(crate) fn into_mutations(self) -> impl Iterator<Item = (Key, Vec<u8>)> {
        self.mutations
            .into_iter()
            .map(|mutation| (mutation.key, mutation.value))
    }
}

impl Debug for MaterializedInsert {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MaterializedInsert")
            .field("affected_rows", &self.affected_rows)
            .field("mutation_count", &self.mutations.len())
            .finish()
    }
}

struct InsertMutation {
    key: Key,
    value: Vec<u8>,
}

impl Debug for InsertPlan {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("InsertPlan")
            .field("table", &"<redacted>")
            .field("row_count", &self.rows.len())
            .field("handles", &self.handles)
            .field("budget", &self.budget)
            .finish()
    }
}

pub(crate) fn bind(insert: &Insert, config: &Config) -> Result<InsertCandidate> {
    let TableObject::TableName(table_name) = &insert.table else {
        return Err(unsupported());
    };
    let [part] = table_name.0.as_slice() else {
        return Err(row_error(RowErrorKind::UnsupportedTable));
    };
    let Some(table_identifier) = part.as_ident() else {
        return Err(row_error(RowErrorKind::UnsupportedTable));
    };
    let schema = supported_table_schema(&table_identifier.value)
        .ok_or_else(|| row_error(RowErrorKind::UnsupportedTable))?;

    if insert.or.is_some()
        || insert.ignore
        || !insert.into
        || insert.table_alias.is_some()
        || insert.overwrite
        || !insert.assignments.is_empty()
        || insert.partitioned.is_some()
        || !insert.after_columns.is_empty()
        || insert.has_table_keyword
        || insert.on.is_some()
        || insert.returning.is_some()
        || insert.replace_into
        || insert.priority.is_some()
        || insert.insert_alias.is_some()
        || insert.settings.is_some()
        || insert.format_clause.is_some()
    {
        return Err(unsupported());
    }

    let load_columns = insert
        .columns
        .iter()
        .map(|column| column.value.as_str())
        .collect::<Vec<_>>();
    schema.validate_load_columns(&load_columns)?;

    let Some(source) = insert.source.as_ref() else {
        return Err(unsupported());
    };
    if source.with.is_some()
        || source.order_by.is_some()
        || source.limit_clause.is_some()
        || source.fetch.is_some()
        || !source.locks.is_empty()
        || source.for_clause.is_some()
        || source.settings.is_some()
        || source.format_clause.is_some()
    {
        return Err(unsupported());
    }
    let SetExpr::Values(values) = source.body.as_ref() else {
        return Err(unsupported());
    };
    if values.explicit_row
        || values.rows.is_empty()
        || values.rows.len() > MAX_TPCC_INSERT_ROWS
        || values.rows.len() > config.tpcc.max_insert_rows
    {
        return Err(row_error(RowErrorKind::ResourceLimit));
    }

    let descriptors = template_columns(schema)?;
    let mut rows = Vec::with_capacity(values.rows.len());
    for expressions in &values.rows {
        if expressions.len() != schema.columns.len() {
            return Err(row_error(RowErrorKind::InvalidColumn));
        }
        let row = expressions
            .iter()
            .zip(schema.columns)
            .map(|(expression, column)| bind_literal(expression, *column))
            .collect::<Result<Vec<_>>>()?;
        encode_row_value(1, &descriptors, &row).map_err(map_input_codec_error)?;
        rows.push(row);
    }
    let handles = bind_handles(schema, &rows)?;
    Ok(InsertCandidate {
        schema,
        rows,
        handles,
    })
}

fn bind_handles(schema: &TableSchema, rows: &[Vec<Datum>]) -> Result<InsertHandles> {
    match schema.primary_handle {
        PrimaryHandleTemplate::Clustered(ordinals) => rows
            .iter()
            .map(|row| {
                RowHandle::clustered(
                    ordinals
                        .iter()
                        .map(|ordinal| row[usize::from(*ordinal) - 1].clone())
                        .collect(),
                )
                .map_err(map_input_codec_error)
            })
            .collect::<Result<Vec<_>>>()
            .map(InsertHandles::Clustered),
        PrimaryHandleTemplate::HiddenHistory {
            warehouse_column,
            district_column,
        } => rows
            .iter()
            .enumerate()
            .map(|(row_ordinal, row)| {
                let warehouse_id = positive_integer(&row[usize::from(warehouse_column) - 1])?;
                let district_id = positive_integer(&row[usize::from(district_column) - 1])?;
                Ok(HistoryHandleInput {
                    warehouse_id,
                    district_id,
                    row_ordinal: u16::try_from(row_ordinal)
                        .map_err(|_| row_error(RowErrorKind::ResourceLimit))?,
                })
            })
            .collect::<Result<Vec<_>>>()
            .map(InsertHandles::HiddenHistory),
    }
}

fn validate_handles(
    schema: &TableSchema,
    rows: &[Vec<Datum>],
    handles: &InsertHandles,
) -> Result<()> {
    let valid = match (schema.primary_handle, handles) {
        (PrimaryHandleTemplate::Clustered(ordinals), InsertHandles::Clustered(handles)) => {
            rows.len() == handles.len()
                && rows.iter().zip(handles).all(|(row, handle)| {
                    let RowHandle::Clustered(values) = handle else {
                        return false;
                    };
                    values.len() == ordinals.len()
                        && ordinals.iter().zip(values).all(|(ordinal, value)| {
                            ordinal
                                .checked_sub(1)
                                .and_then(|ordinal| row.get(usize::from(ordinal)))
                                == Some(value)
                        })
                })
        }
        (
            PrimaryHandleTemplate::HiddenHistory {
                warehouse_column,
                district_column,
            },
            InsertHandles::HiddenHistory(handles),
        ) => {
            rows.len() == handles.len()
                && rows
                    .iter()
                    .zip(handles)
                    .enumerate()
                    .all(|(row_ordinal, (row, handle))| {
                        warehouse_column
                            .checked_sub(1)
                            .and_then(|ordinal| row.get(usize::from(ordinal)))
                            == Some(&Datum::Int(handle.warehouse_id))
                            && district_column
                                .checked_sub(1)
                                .and_then(|ordinal| row.get(usize::from(ordinal)))
                                == Some(&Datum::Int(handle.district_id))
                            && usize::from(handle.row_ordinal) == row_ordinal
                    })
        }
        _ => false,
    };
    if valid {
        Ok(())
    } else {
        Err(Error::RuntimeInvariant)
    }
}

fn project_budget(
    codec: TableGroupKeyCodec,
    table: &TableBundle,
    schema: &TableSchema,
    columns: &[ColumnDescriptor],
    rows: &[Vec<Datum>],
    handles: &InsertHandles,
) -> Result<ProjectedMutationBudget> {
    let mutation_multiplier = 1_usize
        .checked_add(schema.secondary_indexes.len())
        .ok_or_else(|| row_error(RowErrorKind::ResourceLimit))?;
    let mutation_count = rows
        .len()
        .checked_mul(mutation_multiplier)
        .ok_or_else(|| row_error(RowErrorKind::ResourceLimit))?;
    if mutation_count > REQUIRED_TPCC_MUTATIONS {
        return Err(row_error(RowErrorKind::ResourceLimit));
    }

    let primary_columns = primary_columns(schema, columns);
    let index_ids = table.secondary_index_ids().collect::<Vec<_>>();
    if index_ids.len() != schema.secondary_indexes.len() {
        return Err(catalog_error(CatalogErrorKind::CorruptRecord));
    }

    let mut budget = ProjectedMutationBudget {
        mutation_count,
        ..ProjectedMutationBudget::default()
    };
    let mut keys = HashSet::with_capacity(mutation_count);
    let index_value_bytes = encode_index_value().len();
    for (row_index, row) in rows.iter().enumerate() {
        let handle = projected_handle(handles, row_index)?;
        let encoded_handle =
            encode_row_handle(&primary_columns, &handle).map_err(map_input_codec_error)?;
        let row_key = codec
            .row_key(table.table_id(), table.partition_id(), &encoded_handle)
            .map_err(map_input_codec_error)?;
        validate_owner(codec, &row_key, table, None)?;
        retain_unique_key(&mut keys, row_key, &mut budget.row_key_bytes)?;
        budget.row_key_count = budget
            .row_key_count
            .checked_add(1)
            .ok_or_else(|| row_error(RowErrorKind::ResourceLimit))?;

        let row_value = encode_row_value(table.versions().schema, columns, row)
            .map_err(map_input_codec_error)?;
        add_value_bytes(&mut budget.row_value_bytes, row_value.len())?;

        for (index, index_id) in schema.secondary_indexes.iter().zip(&index_ids) {
            let index_columns = index
                .columns
                .iter()
                .map(|ordinal| columns[usize::from(*ordinal) - 1])
                .collect::<Vec<_>>();
            let index_values = index
                .columns
                .iter()
                .map(|ordinal| row[usize::from(*ordinal) - 1].clone())
                .collect::<Vec<_>>();
            let suffix = encode_secondary_index_suffix(
                &index_columns,
                &index_values,
                &primary_columns,
                &handle,
            )
            .map_err(map_input_codec_error)?;
            let index_key = codec
                .secondary_index_key(table.table_id(), table.partition_id(), *index_id, &suffix)
                .map_err(map_input_codec_error)?;
            validate_owner(codec, &index_key, table, Some(*index_id))?;
            retain_unique_key(&mut keys, index_key, &mut budget.secondary_index_key_bytes)?;
            budget.secondary_index_key_count = budget
                .secondary_index_key_count
                .checked_add(1)
                .ok_or_else(|| row_error(RowErrorKind::ResourceLimit))?;
            add_value_bytes(&mut budget.secondary_index_value_bytes, index_value_bytes)?;
        }
    }

    finalize_budget(
        &mut budget,
        rows.len(),
        schema.secondary_indexes.len(),
        keys.len(),
    )?;
    Ok(budget)
}

fn projected_handle(handles: &InsertHandles, row_index: usize) -> Result<RowHandle> {
    materialized_handle(handles, row_index, TimeStamp::new(1))
}

fn materialized_handle(
    handles: &InsertHandles,
    row_index: usize,
    start_ts: TimeStamp,
) -> Result<RowHandle> {
    match handles {
        InsertHandles::Clustered(handles) => handles
            .get(row_index)
            .cloned()
            .ok_or(Error::RuntimeInvariant),
        InsertHandles::HiddenHistory(handles) => {
            let input = handles.get(row_index).ok_or(Error::RuntimeInvariant)?;
            RowHandle::hidden_history(
                input.warehouse_id,
                input.district_id,
                start_ts,
                input.row_ordinal,
            )
            .map_err(map_input_codec_error)
        }
    }
}

pub(super) fn table_columns(
    table: &TableBundle,
    schema: &TableSchema,
) -> Result<Vec<ColumnDescriptor>> {
    let column_ids = table.column_ids().collect::<Vec<_>>();
    if column_ids.len() != schema.columns.len() {
        return Err(catalog_error(CatalogErrorKind::CorruptRecord));
    }
    schema
        .columns
        .iter()
        .zip(column_ids)
        .map(|(column, column_id)| {
            column
                .codec_descriptor(column_id)
                .map_err(|_| catalog_error(CatalogErrorKind::CorruptRecord))
        })
        .collect()
}

fn template_columns(schema: &TableSchema) -> Result<Vec<ColumnDescriptor>> {
    schema
        .columns
        .iter()
        .enumerate()
        .map(|(offset, column)| {
            column
                .codec_descriptor(u64::try_from(offset + 1).map_err(|_| Error::RuntimeInvariant)?)
                .map_err(|_| Error::RuntimeInvariant)
        })
        .collect()
}

pub(super) fn primary_columns(
    schema: &TableSchema,
    columns: &[ColumnDescriptor],
) -> Vec<ColumnDescriptor> {
    match schema.primary_handle {
        PrimaryHandleTemplate::Clustered(ordinals) => ordinals
            .iter()
            .map(|ordinal| columns[usize::from(*ordinal) - 1])
            .collect(),
        PrimaryHandleTemplate::HiddenHistory { .. } => Vec::new(),
    }
}

fn validate_owner(
    codec: TableGroupKeyCodec,
    key: &Key,
    table: &TableBundle,
    index_id: Option<u64>,
) -> Result<()> {
    let owner = codec
        .decode_owner(key)
        .map_err(|_| Error::RuntimeInvariant)?;
    let expected_family = if index_id.is_some() {
        KeyFamily::SecondaryIndex
    } else {
        KeyFamily::Row
    };
    if owner.family() != expected_family
        || owner.kind().table_id() != Some(table.table_id())
        || owner.kind().partition_id() != Some(table.partition_id())
        || owner.kind().index_id() != index_id
    {
        return Err(Error::RuntimeInvariant);
    }
    Ok(())
}

fn retain_unique_key(keys: &mut HashSet<Key>, key: Key, projected_bytes: &mut u64) -> Result<()> {
    add_key_bytes(projected_bytes, &key)?;
    if !keys.insert(key) {
        return Err(row_error(RowErrorKind::Duplicate));
    }
    Ok(())
}

fn add_key_bytes(projected_bytes: &mut u64, key: &Key) -> Result<()> {
    let key_bytes = u64::try_from(key.len()).map_err(|_| row_error(RowErrorKind::ResourceLimit))?;
    if key_bytes > REQUIRED_TPCC_KEY_BYTES {
        return Err(row_error(RowErrorKind::ResourceLimit));
    }
    *projected_bytes = projected_bytes
        .checked_add(key_bytes)
        .ok_or_else(|| row_error(RowErrorKind::ResourceLimit))?;
    Ok(())
}

fn add_value_bytes(projected_bytes: &mut u64, value_bytes: usize) -> Result<()> {
    let value_bytes =
        u64::try_from(value_bytes).map_err(|_| row_error(RowErrorKind::ResourceLimit))?;
    if value_bytes > REQUIRED_TPCC_VALUE_BYTES {
        return Err(row_error(RowErrorKind::ResourceLimit));
    }
    *projected_bytes = projected_bytes
        .checked_add(value_bytes)
        .ok_or_else(|| row_error(RowErrorKind::ResourceLimit))?;
    Ok(())
}

fn finalize_budget(
    budget: &mut ProjectedMutationBudget,
    row_count: usize,
    indexes_per_row: usize,
    unique_key_count: usize,
) -> Result<()> {
    let secondary_index_key_count = row_count
        .checked_mul(indexes_per_row)
        .ok_or_else(|| row_error(RowErrorKind::ResourceLimit))?;
    let mutation_count = row_count
        .checked_add(secondary_index_key_count)
        .ok_or_else(|| row_error(RowErrorKind::ResourceLimit))?;
    if mutation_count > REQUIRED_TPCC_MUTATIONS {
        return Err(row_error(RowErrorKind::ResourceLimit));
    }
    if budget.row_key_count != row_count
        || budget.secondary_index_key_count != secondary_index_key_count
        || budget.mutation_count != mutation_count
        || unique_key_count != mutation_count
    {
        return Err(Error::RuntimeInvariant);
    }
    budget.mutation_bytes = budget
        .row_key_bytes
        .checked_add(budget.secondary_index_key_bytes)
        .and_then(|bytes| bytes.checked_add(budget.row_value_bytes))
        .and_then(|bytes| bytes.checked_add(budget.secondary_index_value_bytes))
        .ok_or_else(|| row_error(RowErrorKind::ResourceLimit))?;
    if budget.mutation_bytes > REQUIRED_TPCC_MUTATION_BYTES {
        return Err(row_error(RowErrorKind::ResourceLimit));
    }
    Ok(())
}

fn bind_literal(expression: &Expr, column: super::schema::ColumnTemplate) -> Result<Datum> {
    if matches!(expression, Expr::Value(value) if value.value == Value::Null) {
        return if column.nullable {
            Ok(Datum::Null)
        } else {
            Err(row_error(RowErrorKind::InvalidValue))
        };
    }

    match column.sql_type {
        SqlType::Int => bind_integer(expression),
        SqlType::Decimal { precision, scale } => bind_decimal(expression, precision, scale),
        SqlType::DateTime => bind_datetime(expression),
        SqlType::Char { length } | SqlType::VarChar { length } => {
            bind_text(expression, usize::from(length))
        }
    }
}

fn bind_integer(expression: &Expr) -> Result<Datum> {
    let (negative, value) = numeric_literal(expression)?;
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(row_error(RowErrorKind::InvalidValue));
    }
    let value = value
        .parse::<i64>()
        .map_err(|_| row_error(RowErrorKind::InvalidValue))?;
    let value = if negative {
        value
            .checked_neg()
            .ok_or_else(|| row_error(RowErrorKind::InvalidValue))?
    } else {
        value
    };
    if !(i64::from(i32::MIN)..=i64::from(i32::MAX)).contains(&value) {
        return Err(row_error(RowErrorKind::InvalidValue));
    }
    Ok(Datum::Int(value))
}

fn bind_decimal(expression: &Expr, precision: u8, scale: u8) -> Result<Datum> {
    let (negative, value) = numeric_literal(expression)?;
    if value.len() > 80 {
        return Err(row_error(RowErrorKind::InvalidValue));
    }
    let mut parts = value.split('.');
    let integer = parts.next().unwrap_or_default();
    let fraction = parts.next();
    if parts.next().is_some()
        || integer.is_empty()
        || !integer.bytes().all(|byte| byte.is_ascii_digit())
        || fraction.is_some_and(|value| {
            value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit())
        })
    {
        return Err(row_error(RowErrorKind::InvalidValue));
    }

    let mut fraction = fraction.unwrap_or_default();
    while fraction.len() > usize::from(scale) && fraction.ends_with('0') {
        fraction = &fraction[..fraction.len() - 1];
    }
    if fraction.len() > usize::from(scale) {
        return Err(row_error(RowErrorKind::InvalidValue));
    }
    let mut normalized = String::with_capacity(
        usize::from(negative) + integer.len() + usize::from(!fraction.is_empty()) + fraction.len(),
    );
    if negative {
        normalized.push('-');
    }
    normalized.push_str(integer);
    if !fraction.is_empty() {
        normalized.push('.');
        normalized.push_str(fraction);
    }
    let value =
        Decimal::from_str(&normalized).map_err(|_| row_error(RowErrorKind::InvalidValue))?;
    let descriptor = ColumnDescriptor::new(
        1,
        table_group_codec::ColumnType::decimal(precision, scale).map_err(map_input_codec_error)?,
        false,
    )
    .map_err(map_input_codec_error)?;
    table_group_codec::encode_key_datums(&[descriptor], &[Datum::Decimal(value)])
        .map_err(map_input_codec_error)?;
    Ok(Datum::Decimal(value))
}

fn bind_datetime(expression: &Expr) -> Result<Datum> {
    let value = string_literal(expression)?;
    if !valid_datetime_shape(value) {
        return Err(row_error(RowErrorKind::InvalidValue));
    }
    let value = Time::parse_datetime(&mut EvalContext::default(), value, 0, false)
        .map_err(|_| row_error(RowErrorKind::InvalidValue))?;
    Ok(Datum::DateTime(value))
}

fn bind_text(expression: &Expr, max_bytes: usize) -> Result<Datum> {
    let value = string_literal(expression)?;
    if value.len() > max_bytes {
        return Err(row_error(RowErrorKind::InvalidValue));
    }
    Ok(Datum::Bytes(value.as_bytes().to_vec()))
}

fn numeric_literal(expression: &Expr) -> Result<(bool, &str)> {
    match expression {
        Expr::Value(value) => match &value.value {
            Value::Number(value, false) => Ok((false, value)),
            _ => Err(row_error(RowErrorKind::InvalidValue)),
        },
        Expr::UnaryOp { op, expr } => {
            let negative = match op {
                UnaryOperator::Minus => true,
                UnaryOperator::Plus => false,
                _ => return Err(row_error(RowErrorKind::InvalidValue)),
            };
            match expr.as_ref() {
                Expr::Value(value) => match &value.value {
                    Value::Number(value, false) => Ok((negative, value)),
                    _ => Err(row_error(RowErrorKind::InvalidValue)),
                },
                _ => Err(row_error(RowErrorKind::InvalidValue)),
            }
        }
        _ => Err(row_error(RowErrorKind::InvalidValue)),
    }
}

fn string_literal(expression: &Expr) -> Result<&str> {
    match expression {
        Expr::Value(value) => match &value.value {
            Value::SingleQuotedString(value) | Value::DoubleQuotedString(value) => Ok(value),
            _ => Err(row_error(RowErrorKind::InvalidValue)),
        },
        _ => Err(row_error(RowErrorKind::InvalidValue)),
    }
}

fn valid_datetime_shape(value: &str) -> bool {
    value.len() == 19
        && value.bytes().enumerate().all(|(index, byte)| match index {
            4 | 7 => byte == b'-',
            10 => byte == b' ',
            13 | 16 => byte == b':',
            _ => byte.is_ascii_digit(),
        })
}

fn positive_integer(value: &Datum) -> Result<i64> {
    match value {
        Datum::Int(value) if *value > 0 => Ok(*value),
        _ => Err(row_error(RowErrorKind::InvalidValue)),
    }
}

fn map_input_codec_error(error: table_group_codec::Error) -> Error {
    let kind = match error {
        table_group_codec::Error::EncodedLengthOverflow
        | table_group_codec::Error::KeyTooLong
        | table_group_codec::Error::ValueTooLong => RowErrorKind::ResourceLimit,
        _ => RowErrorKind::InvalidValue,
    };
    row_error(kind)
}

fn row_error(kind: RowErrorKind) -> Error {
    Error::Row { kind }
}

fn catalog_error(kind: CatalogErrorKind) -> Error {
    Error::Catalog { kind }
}

fn unsupported() -> Error {
    Error::Unsupported {
        class: ErrorClass::UnsupportedStatement,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    #[cfg(not(debug_assertions))]
    use std::{hint::black_box, sync::Barrier, thread, time::Instant};

    use tikv_util::config::ReadableSize;

    use super::*;
    #[cfg(not(debug_assertions))]
    use crate::embedded_sql::plan::{PhysicalPlan, prepare};
    use crate::embedded_sql::{
        config::MAX_SQL_BYTES,
        parser,
        plan::BoundOperation,
        tpcc::schema::{TPCC_TABLES, table_schema},
    };

    const INSERTS: [&str; 9] = [
        "INSERT INTO item (i_id, i_im_id, i_name, i_price, i_data) VALUES (1,2,'name',1.250000,'data')",
        "INSERT INTO warehouse (w_id,w_name,w_street_1,w_street_2,w_city,w_state,w_zip,w_tax,w_ytd) VALUES (1,'name','street1','street2','city','CA','123456789',0.123400,300000.000000)",
        "INSERT INTO stock (s_i_id,s_w_id,s_quantity,s_dist_01,s_dist_02,s_dist_03,s_dist_04,s_dist_05,s_dist_06,s_dist_07,s_dist_08,s_dist_09,s_dist_10,s_ytd,s_order_cnt,s_remote_cnt,s_data) VALUES (1,1,10,'a','b','c','d','e','f','g','h','i','j',0,0,0,'data')",
        "INSERT INTO district (d_id,d_w_id,d_name,d_street_1,d_street_2,d_city,d_state,d_zip,d_tax,d_ytd,d_next_o_id) VALUES (1,1,'name','street1','street2','city','CA','123456789',0.123400,30000.000000,3001)",
        "INSERT INTO customer (c_id,c_d_id,c_w_id,c_first,c_middle,c_last,c_street_1,c_street_2,c_city,c_state,c_zip,c_phone,c_since,c_credit,c_credit_lim,c_discount,c_balance,c_ytd_payment,c_payment_cnt,c_delivery_cnt,c_data) VALUES (1,1,1,'first','OE','last','street1','street2','city','CA','123456789','1234567890123456','2026-07-24 12:34:56','GC',50000.000000,0.123400,-10.000000,10.000000,1,0,'data')",
        "INSERT INTO history (h_c_id,h_c_d_id,h_c_w_id,h_d_id,h_w_id,h_date,h_amount,h_data) VALUES (1,1,1,1,1,'2026-07-24 12:34:56',10.000000,'data')",
        "INSERT INTO orders (o_id,o_d_id,o_w_id,o_c_id,o_entry_d,o_carrier_id,o_ol_cnt,o_all_local) VALUES (1,1,1,1,'2026-07-24 12:34:56',NULL,5,1)",
        "INSERT INTO new_order (no_o_id,no_d_id,no_w_id) VALUES (2101,1,1)",
        "INSERT INTO order_line (ol_o_id,ol_d_id,ol_w_id,ol_number,ol_i_id,ol_supply_w_id,ol_delivery_d,ol_quantity,ol_amount,ol_dist_info) VALUES (1,1,1,1,1,1,NULL,5,1.250000,'dist')",
    ];
    const INSERT_TABLES: [&str; 9] = [
        "item",
        "warehouse",
        "stock",
        "district",
        "customer",
        "history",
        "orders",
        "new_order",
        "order_line",
    ];

    fn snapshot() -> Arc<CatalogSnapshot> {
        CatalogSnapshot::for_test_with_tables(
            &TPCC_TABLES.iter().collect::<Vec<&'static TableSchema>>(),
        )
    }

    fn bind_and_plan(sql: &str) -> Result<InsertPlan> {
        let bound = parser::parse_and_bind(
            sql,
            &Config {
                max_sql_bytes: ReadableSize(MAX_SQL_BYTES),
                ..Config::default()
            },
        )?;
        let BoundOperation::TpccInsert(mut candidate) = bound.operation else {
            return Err(Error::RuntimeInvariant);
        };
        candidate.plan(&snapshot())
    }

    #[test]
    fn plans_all_nine_frozen_insert_families_with_exact_budgets() {
        for (sql, table_name) in INSERTS.iter().zip(INSERT_TABLES) {
            let schema = table_schema(table_name).unwrap();
            let plan = bind_and_plan(sql).unwrap();
            assert!(plan.table().template().unwrap() == schema);
            assert_eq!(plan.affected_rows(), 1);
            assert_eq!(plan.rows().len(), 1);
            assert_eq!(plan.columns().len(), schema.columns.len());
            assert_eq!(
                plan.budget().mutation_count,
                1 + schema.secondary_indexes.len()
            );
            assert!(plan.budget().mutation_bytes > 0);
        }
    }

    #[test]
    fn preserves_typed_literals_clustered_handles_and_history_inputs() {
        let customer = bind_and_plan(INSERTS[4]).unwrap();
        assert!(matches!(customer.rows()[0][0], Datum::Int(1)));
        assert!(matches!(customer.rows()[0][3], Datum::Bytes(_)));
        assert!(matches!(customer.rows()[0][12], Datum::DateTime(_)));
        assert!(matches!(customer.rows()[0][14], Datum::Decimal(_)));
        assert!(
            matches!(customer.handles(), InsertHandles::Clustered(handles) if handles.len() == 1)
        );

        let history = bind_and_plan(INSERTS[5]).unwrap();
        assert!(matches!(
            history.handles(),
            InsertHandles::HiddenHistory(handles)
                if handles == &[HistoryHandleInput {
                    warehouse_id: 1,
                    district_id: 1,
                    row_ordinal: 0,
                }]
        ));
        assert_eq!(history.budget().mutation_count, 3);

        let snapshot = snapshot();
        let start_ts = TimeStamp::new(700);
        let materialized = history
            .materialize(&snapshot, &PinnedTableGroup::for_test(1, 1, 1, 1), start_ts)
            .unwrap();
        let codec = snapshot.codec().unwrap();
        let row_handle = materialized
            .into_mutations()
            .find_map(|(key, _)| {
                let owner = codec.decode_owner(&key).unwrap();
                (owner.family() == KeyFamily::Row).then(|| {
                    table_group_codec::decode_row_handle(
                        &[],
                        true,
                        owner.kind().encoded_payload().unwrap(),
                    )
                    .unwrap()
                })
            })
            .unwrap();
        assert!(matches!(
            row_handle,
            RowHandle::HiddenHistory {
                warehouse_id: 1,
                district_id: 1,
                start_ts: actual_start_ts,
                row_ordinal: 0,
            } if actual_start_ts == start_ts
        ));
    }

    #[test]
    fn rejects_non_public_missing_table_and_duplicate_clustered_keys() {
        let bound = parser::parse_and_bind(INSERTS[0], &Config::default()).unwrap();
        let BoundOperation::TpccInsert(mut candidate) = bound.operation else {
            panic!("expected TPCC insert");
        };
        let error = candidate.plan(&CatalogSnapshot::for_test()).unwrap_err();
        assert!(matches!(
            error,
            Error::Catalog {
                kind: CatalogErrorKind::MissingRecord
            }
        ));

        let duplicate = "INSERT INTO item (i_id,i_im_id,i_name,i_price,i_data) VALUES (1,2,'a',1.000000,'x'),(1,3,'b',2.000000,'y')";
        assert!(matches!(
            bind_and_plan(duplicate).unwrap_err(),
            Error::Row {
                kind: RowErrorKind::Duplicate
            }
        ));
    }

    #[test]
    fn bound_rows_require_handles_derived_from_the_same_primary_values() {
        let current = bind_and_plan(INSERTS[0]).unwrap();
        let wrong_handles =
            InsertHandles::Clustered(vec![RowHandle::clustered(vec![Datum::Int(999)]).unwrap()]);
        assert!(matches!(
            InsertPlan::from_bound_rows(
                &snapshot(),
                current.table(),
                current.rows().to_vec(),
                wrong_handles,
            )
            .unwrap_err(),
            Error::RuntimeInvariant
        ));
    }

    #[test]
    fn rejects_column_value_expression_and_resource_near_misses() {
        for sql in [
            "INSERT INTO item (i_im_id,i_id,i_name,i_price,i_data) VALUES (2,1,'name',1.25,'data')",
            "INSERT INTO item (i_id,i_im_id,i_name,i_price,i_data) VALUES (1,2,'name',1.25 + 1,'data')",
            "INSERT INTO item (i_id,i_im_id,i_name,i_price,i_data) VALUES (?,2,'name',1.25,'data')",
            "INSERT INTO item (i_id,i_im_id,i_name,i_price,i_data) VALUES (2147483648,2,'name',1.25,'data')",
            "INSERT INTO item (i_id,i_im_id,i_name,i_price,i_data) VALUES (1,2,'name',1000.00,'data')",
            "INSERT INTO item (i_id,i_im_id,i_name,i_price,i_data) VALUES (1,2,'name',1.001,'data')",
            "INSERT INTO orders (o_id,o_d_id,o_w_id,o_c_id,o_entry_d,o_carrier_id,o_ol_cnt,o_all_local) VALUES (1,1,1,1,'2026-07-24T12:34:56',NULL,5,1)",
            "INSERT INTO history (h_c_id,h_c_d_id,h_c_w_id,h_d_id,h_w_id,h_date,h_amount,h_data) VALUES (1,1,1,1,0,'2026-07-24 12:34:56',10.00,'data')",
        ] {
            assert!(
                parser::parse_and_bind(sql, &Config::default()).is_err(),
                "{}",
                sql
            );
        }

        let mut rows = String::new();
        for index in 0..1025 {
            if index != 0 {
                rows.push(',');
            }
            rows.push_str("(1,2,'name',1.25,'data')");
        }
        let sql = format!("INSERT INTO item (i_id,i_im_id,i_name,i_price,i_data) VALUES {rows}");
        for configured_limit in [MAX_TPCC_INSERT_ROWS, MAX_TPCC_INSERT_ROWS + 1] {
            let mut config = Config {
                max_sql_bytes: ReadableSize(MAX_SQL_BYTES),
                ..Config::default()
            };
            config.tpcc.max_insert_rows = configured_limit;
            assert!(matches!(
                parser::parse_and_bind(&sql, &config).unwrap_err(),
                Error::Row {
                    kind: RowErrorKind::ResourceLimit
                }
            ));
        }
    }

    #[test]
    fn normalizes_mysql_identifiers_and_rejects_insert_shape_near_misses() {
        let normalized = "INSERT INTO `ITEM` (`I_ID`,`I_IM_ID`,`I_NAME`,`I_PRICE`,`I_DATA`) VALUES (1,2,'name',1.250000,'data')";
        assert_eq!(bind_and_plan(normalized).unwrap().affected_rows(), 1);

        for sql in [
            "INSERT IGNORE INTO item (i_id,i_im_id,i_name,i_price,i_data) VALUES (1,2,'name',1.250000,'data')",
            "INSERT INTO tpcc.item (i_id,i_im_id,i_name,i_price,i_data) VALUES (1,2,'name',1.250000,'data')",
            "INSERT INTO item VALUES (1,2,'name',1.250000,'data')",
            "INSERT INTO item (i_id,i_im_id,i_name,i_price,i_data) VALUES (1,2,'name',1.250000,'data') ON DUPLICATE KEY UPDATE i_name = 'other'",
        ] {
            assert!(
                parser::parse_and_bind(sql, &Config::default()).is_err(),
                "{}",
                sql
            );
        }
    }

    #[test]
    fn plans_maximum_history_batch_as_exactly_3072_mutations() {
        let mut rows = String::new();
        for ordinal in 0..1024 {
            if ordinal != 0 {
                rows.push(',');
            }
            rows.push_str(&format!(
                "({},{},{},{},{},'2026-07-24 12:34:56',10.000000,'data')",
                ordinal + 1,
                1,
                1,
                1,
                1
            ));
        }
        let sql = format!(
            "INSERT INTO history (h_c_id,h_c_d_id,h_c_w_id,h_d_id,h_w_id,h_date,h_amount,h_data) VALUES {rows}"
        );
        let plan = bind_and_plan(&sql).unwrap();
        assert_eq!(plan.affected_rows(), 1024);
        assert_eq!(plan.budget().row_key_count, 1024);
        assert_eq!(plan.budget().secondary_index_key_count, 2048);
        assert_eq!(plan.budget().mutation_count, 3072);
        assert!(plan.budget().mutation_bytes <= REQUIRED_TPCC_MUTATION_BYTES);
        let materialized = plan
            .materialize(
                &snapshot(),
                &PinnedTableGroup::for_test(1, 1, 1, 1),
                TimeStamp::new(700),
            )
            .unwrap();
        assert_eq!(materialized.affected_rows(), 1024);
        assert_eq!(materialized.mutation_count(), 3072);
    }

    #[test]
    fn insert_debug_output_redacts_values_and_catalog_identity() {
        let plan = bind_and_plan(INSERTS[4]).unwrap();
        let diagnostic = format!("{plan:?}");
        for forbidden in [
            "first",
            "last",
            "2026-07-24",
            "customer",
            "table_id",
            "warehouse_id",
        ] {
            assert!(!diagnostic.contains(forbidden));
        }
    }

    #[cfg(not(debug_assertions))]
    #[test]
    fn maximum_customer_parse_bind_plan_p99_is_bounded_at_exactly_sixteen_callers() {
        const CALLERS: usize = 16;
        const WARMUP_PER_CALLER: usize = 1;
        const SAMPLES_PER_CALLER: usize = 4;
        const MAX_P99_NANOS: u128 = 100_000_000;

        let sql = Arc::new(maximum_customer_sql());
        assert_eq!(sql.len(), MAX_SQL_BYTES as usize);
        let snapshot = snapshot();
        let config = Arc::new(Config {
            max_sql_bytes: ReadableSize(MAX_SQL_BYTES),
            ..Config::default()
        });
        let barrier = Arc::new(Barrier::new(CALLERS));
        let mut callers = Vec::with_capacity(CALLERS);
        for _ in 0..CALLERS {
            let sql = Arc::clone(&sql);
            let snapshot = Arc::clone(&snapshot);
            let config = Arc::clone(&config);
            let barrier = Arc::clone(&barrier);
            callers.push(thread::spawn(move || {
                for _ in 0..WARMUP_PER_CALLER {
                    let mut template = prepare(&sql, &config).unwrap();
                    template.bind_catalog(Arc::clone(&snapshot)).unwrap();
                    assert!(matches!(template.plan, PhysicalPlan::TpccInsert(_)));
                    black_box(template);
                }
                barrier.wait();
                let mut samples = Vec::with_capacity(SAMPLES_PER_CALLER);
                for _ in 0..SAMPLES_PER_CALLER {
                    let started = Instant::now();
                    let prepare_started = Instant::now();
                    let mut template = prepare(&sql, &config).unwrap();
                    let prepare_nanos = prepare_started.elapsed().as_nanos();
                    let plan_started = Instant::now();
                    template.bind_catalog(Arc::clone(&snapshot)).unwrap();
                    let plan_nanos = plan_started.elapsed().as_nanos();
                    black_box(template);
                    samples.push((started.elapsed().as_nanos(), prepare_nanos, plan_nanos));
                }
                samples
            }));
        }
        let mut total_samples = Vec::with_capacity(CALLERS * SAMPLES_PER_CALLER);
        let mut prepare_samples = Vec::with_capacity(CALLERS * SAMPLES_PER_CALLER);
        let mut plan_samples = Vec::with_capacity(CALLERS * SAMPLES_PER_CALLER);
        for caller in callers {
            for (total, prepare, plan) in caller.join().unwrap() {
                total_samples.push(total);
                prepare_samples.push(prepare);
                plan_samples.push(plan);
            }
        }
        total_samples.sort_unstable();
        prepare_samples.sort_unstable();
        plan_samples.sort_unstable();
        let p99_index = (total_samples.len() * 99).div_ceil(100) - 1;
        let p99_nanos = total_samples[p99_index];
        println!(
            "TPCC maximum INSERT planning callers={} rows=1024 sql_bytes={} samples={} p99={}ns prepare_p99={}ns catalog_plan_p99={}ns",
            CALLERS,
            sql.len(),
            total_samples.len(),
            p99_nanos,
            prepare_samples[p99_index],
            plan_samples[p99_index],
        );
        assert!(
            p99_nanos <= MAX_P99_NANOS,
            "maximum INSERT planning P99 {}ns exceeds {}ns",
            p99_nanos,
            MAX_P99_NANOS
        );
    }

    #[cfg(not(debug_assertions))]
    fn maximum_customer_sql() -> String {
        let mut sql = String::from(
            "INSERT INTO customer (c_id,c_d_id,c_w_id,c_first,c_middle,c_last,c_street_1,c_street_2,c_city,c_state,c_zip,c_phone,c_since,c_credit,c_credit_lim,c_discount,c_balance,c_ytd_payment,c_payment_cnt,c_delivery_cnt,c_data) VALUES ",
        );
        let text_16 = "a".repeat(16);
        let text_20 = "b".repeat(20);
        let text_500 = "c".repeat(500);
        for row in 0..1024 {
            if row != 0 {
                sql.push(',');
            }
            sql.push_str(&format!(
                "({},1,1,'{}','OE','{}','{}','{}','{}','CA','123456789','1234567890123456','2026-07-24 12:34:56','GC',50000.000000,0.123400,-10.000000,10.000000,1,0,'{}')",
                row + 1,
                text_16,
                text_16,
                text_20,
                text_20,
                text_20,
                text_500,
            ));
        }
        assert!(sql.len() < MAX_SQL_BYTES as usize);
        sql.push_str(&" ".repeat(MAX_SQL_BYTES as usize - sql.len()));
        sql
    }

    #[test]
    fn table_schema_lookup_used_by_tests_is_frozen() {
        assert_eq!(table_schema("history").unwrap().secondary_indexes.len(), 2);
    }
}
