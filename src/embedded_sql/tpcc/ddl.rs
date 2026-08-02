// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Structured-AST canonicalization for the frozen TPCC DDL inventory.
//!
//! A successful call returns only a static schema token. Raw SQL, AST-owned
//! identifiers, and parser allocations cannot cross this boundary into DDL
//! admission, object-ID allocation, PD, or local transactions.

use std::convert::TryFrom;

use sqlparser::ast::{
    CharacterLength, ColumnDef, ColumnOption, CreateTable, DataType, ExactNumberInfo,
    HiveDistributionStyle, Ident, KeyOrIndexDisplay, NullsDistinctOption, ObjectName, Statement,
    TableConstraint,
};

use super::schema::{
    ColumnTemplate, DdlCandidate, DeclaredPrimaryKey, ParsedColumn, ParsedDatabase,
    ParsedSecondaryIndex, ParsedTable, PrimaryHandleTemplate, SqlType, TPCC_DATABASE_NAME,
    TableSchema, ValidatedDdl, supported_table_schema, validate_ddl,
};
use crate::embedded_sql::{
    error::{Error, Result},
    types::DdlErrorKind,
};

/// Bounded classification of comments seen while tokenizing one SQL input.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct DdlCommentSummary {
    pub(crate) clustered_index: usize,
    pub(crate) unsupported: usize,
}

/// Returns a canonical DDL request for supported DDL, `None` for non-DDL.
pub(crate) fn canonicalize(
    statement: &Statement,
    comments: DdlCommentSummary,
) -> Result<Option<ValidatedDdl>> {
    let request = match statement {
        Statement::CreateDatabase {
            db_name,
            if_not_exists,
            location,
            managed_location,
        } => canonicalize_database(
            db_name,
            *if_not_exists,
            usize::from(location.is_some()) + usize::from(managed_location.is_some()),
        )?,
        Statement::CreateTable(table) => canonicalize_table(table)?,
        Statement::AlterTable { .. } => validate_ddl(DdlCandidate::AlterTable)?,
        Statement::Drop { .. } => validate_ddl(DdlCandidate::DropObject)?,
        Statement::CreateIndex(_) => validate_ddl(DdlCandidate::CreateStandaloneIndex)?,
        _ => return Ok(None),
    };
    validate_comments(request, comments)?;
    Ok(Some(request))
}

fn canonicalize_database(
    name: &ObjectName,
    if_not_exists: bool,
    option_count: usize,
) -> Result<ValidatedDdl> {
    let name = single_identifier(name)
        .and_then(canonical_database_name)
        .unwrap_or("");
    validate_ddl(DdlCandidate::CreateDatabase(ParsedDatabase {
        name,
        if_not_exists,
        option_count,
    }))
}

fn canonicalize_table(table: &CreateTable) -> Result<ValidatedDdl> {
    let name = single_identifier(&table.name).ok_or_else(unsupported)?;
    let expected = supported_table_schema(name).ok_or_else(unsupported)?;

    if has_table_options(table) {
        return Err(unsupported());
    }
    if table.columns.len() != expected.columns.len() {
        return Err(conflict());
    }

    let columns = table
        .columns
        .iter()
        .zip(expected.columns)
        .map(|(column, expected)| canonicalize_column(column, *expected))
        .collect::<Result<Vec<_>>>()?;
    let constraints = canonicalize_constraints(&table.constraints, expected)?;
    let primary_key = constraints
        .primary_key
        .as_deref()
        .map(DeclaredPrimaryKey::Clustered)
        .unwrap_or(DeclaredPrimaryKey::Absent);
    let secondary_indexes = constraints
        .secondary_indexes
        .iter()
        .map(|index| ParsedSecondaryIndex {
            name: index.name,
            columns: &index.columns,
            unique: index.unique,
        })
        .collect::<Vec<_>>();

    validate_ddl(DdlCandidate::CreateTable(ParsedTable {
        database: expected.database_name,
        name: expected.name,
        if_not_exists: table.if_not_exists,
        columns: &columns,
        primary_key,
        secondary_indexes: &secondary_indexes,
        partition_count: 0,
        foreign_key_count: constraints.foreign_keys,
        unsupported_constraint_count: constraints.unsupported,
        table_option_count: 0,
    }))
}

fn canonical_database_name(name: &str) -> Option<&'static str> {
    if name.eq_ignore_ascii_case(TPCC_DATABASE_NAME) {
        return Some(TPCC_DATABASE_NAME);
    }
    let sysbench = crate::embedded_sql::sysbench::schema::SYSBENCH_DATABASE_NAME;
    name.eq_ignore_ascii_case(sysbench).then_some(sysbench)
}

fn canonicalize_column<'a>(
    column: &'a ColumnDef,
    expected: ColumnTemplate,
) -> Result<ParsedColumn<'a>> {
    let name = canonical_identifier(&column.name, expected.name)?;
    let sql_type = canonicalize_type(&column.data_type).ok_or_else(conflict)?;
    let nullable = match column.options.as_slice() {
        [] => true,
        [option] if option.name.is_none() && matches!(option.option, ColumnOption::NotNull) => {
            false
        }
        [option] if matches!(option.option, ColumnOption::Default(_)) => {
            return Ok(ParsedColumn {
                name,
                sql_type,
                nullable: expected.nullable,
                has_default: true,
            });
        }
        _ => return Err(unsupported()),
    };
    Ok(ParsedColumn {
        name,
        sql_type,
        nullable,
        has_default: false,
    })
}

fn canonicalize_type(data_type: &DataType) -> Option<SqlType> {
    match data_type {
        DataType::Int(None) => Some(SqlType::Int),
        DataType::Decimal(ExactNumberInfo::PrecisionAndScale(precision, scale)) => {
            Some(SqlType::Decimal {
                precision: u8::try_from(*precision).ok()?,
                scale: u8::try_from(*scale).ok()?,
            })
        }
        DataType::Datetime(None) => Some(SqlType::DateTime),
        DataType::Char(Some(CharacterLength::IntegerLength { length, unit: None })) => {
            Some(SqlType::Char {
                length: u16::try_from(*length).ok()?,
            })
        }
        DataType::Varchar(Some(CharacterLength::IntegerLength { length, unit: None })) => {
            Some(SqlType::VarChar {
                length: u16::try_from(*length).ok()?,
            })
        }
        _ => None,
    }
}

struct CanonicalConstraints<'a> {
    primary_key: Option<Vec<&'a str>>,
    secondary_indexes: Vec<CanonicalIndex<'a>>,
    foreign_keys: usize,
    unsupported: usize,
}

struct CanonicalIndex<'a> {
    name: &'a str,
    columns: Vec<&'a str>,
    unique: bool,
}

fn canonicalize_constraints<'a>(
    constraints: &'a [TableConstraint],
    table: &TableSchema,
) -> Result<CanonicalConstraints<'a>> {
    let mut canonical = CanonicalConstraints {
        primary_key: None,
        secondary_indexes: Vec::new(),
        foreign_keys: 0,
        unsupported: 0,
    };
    for constraint in constraints {
        match constraint {
            TableConstraint::PrimaryKey {
                name,
                index_name,
                index_type,
                columns,
                index_options,
                characteristics,
            } if name.is_none()
                && index_name.is_none()
                && index_type.is_none()
                && index_options.is_empty()
                && characteristics.is_none()
                && canonical.primary_key.is_none() =>
            {
                canonical.primary_key = Some(canonicalize_identifiers(columns, table)?);
            }
            TableConstraint::Index {
                display_as_key,
                name: Some(name),
                index_type,
                columns,
            } if !display_as_key && index_type.is_none() => {
                canonical.secondary_indexes.push(CanonicalIndex {
                    name: canonical_index_name(name, table)?,
                    columns: canonicalize_identifiers(columns, table)?,
                    unique: false,
                });
            }
            TableConstraint::Unique {
                name,
                index_name: Some(index_name),
                index_type_display,
                index_type,
                columns,
                index_options,
                characteristics,
                nulls_distinct,
            } if name.is_none()
                && *index_type_display == KeyOrIndexDisplay::Index
                && index_type.is_none()
                && index_options.is_empty()
                && characteristics.is_none()
                && *nulls_distinct == NullsDistinctOption::None =>
            {
                canonical.secondary_indexes.push(CanonicalIndex {
                    name: canonical_index_name(index_name, table)?,
                    columns: canonicalize_identifiers(columns, table)?,
                    unique: true,
                });
            }
            TableConstraint::ForeignKey { .. } => {
                canonical.foreign_keys = canonical.foreign_keys.saturating_add(1);
            }
            _ => canonical.unsupported = canonical.unsupported.saturating_add(1),
        }
    }
    Ok(canonical)
}

fn canonicalize_identifiers<'a>(
    identifiers: &'a [Ident],
    table: &TableSchema,
) -> Result<Vec<&'a str>> {
    identifiers
        .iter()
        .map(|input| {
            let expected = table
                .columns
                .iter()
                .find(|column| input.value.eq_ignore_ascii_case(column.name))
                .map(|column| column.name)
                .unwrap_or_else(|| input.value.as_str());
            canonical_identifier(input, expected)
        })
        .collect()
}

fn canonical_index_name<'a>(input: &'a Ident, table: &TableSchema) -> Result<&'a str> {
    let expected = table
        .secondary_indexes
        .iter()
        .find(|index| input.value.eq_ignore_ascii_case(index.name))
        .map(|index| index.name)
        .unwrap_or_else(|| input.value.as_str());
    canonical_identifier(input, expected)
}

fn validate_comments(request: ValidatedDdl, comments: DdlCommentSummary) -> Result<()> {
    let expected_clustered_comments = match request {
        ValidatedDdl::Database(_) => 0,
        ValidatedDdl::Table(table) => usize::from(
            table.database_name == TPCC_DATABASE_NAME
                && matches!(table.primary_handle, PrimaryHandleTemplate::Clustered(_)),
        ),
    };
    if comments.unsupported != 0 || comments.clustered_index != expected_clustered_comments {
        return Err(unsupported());
    }
    Ok(())
}

fn has_table_options(table: &CreateTable) -> bool {
    table.or_replace
        || table.temporary
        || table.external
        || table.global.is_some()
        || table.transient
        || table.volatile
        || table.iceberg
        || !matches!(table.hive_distribution, HiveDistributionStyle::NONE)
        || table.hive_formats.as_ref().is_some_and(|format| {
            format.row_format.is_some()
                || format.serde_properties.is_some()
                || format.storage.is_some()
                || format.location.is_some()
        })
        || !table.table_properties.is_empty()
        || !table.with_options.is_empty()
        || table.file_format.is_some()
        || table.location.is_some()
        || table.query.is_some()
        || table.without_rowid
        || table.like.is_some()
        || table.clone.is_some()
        || table.engine.is_some()
        || table.comment.is_some()
        || table.auto_increment_offset.is_some()
        || table.default_charset.is_some()
        || table.collation.is_some()
        || table.on_commit.is_some()
        || table.on_cluster.is_some()
        || table.primary_key.is_some()
        || table.order_by.is_some()
        || table.partition_by.is_some()
        || table.cluster_by.is_some()
        || table.clustered_by.is_some()
        || table.options.is_some()
        || table.inherits.is_some()
        || table.strict
        || table.copy_grants
        || table.enable_schema_evolution.is_some()
        || table.change_tracking.is_some()
        || table.data_retention_time_in_days.is_some()
        || table.max_data_extension_time_in_days.is_some()
        || table.default_ddl_collation.is_some()
        || table.with_aggregation_policy.is_some()
        || table.with_row_access_policy.is_some()
        || table.with_tags.is_some()
        || table.external_volume.is_some()
        || table.base_location.is_some()
        || table.catalog.is_some()
        || table.catalog_sync.is_some()
        || table.storage_serialization_policy.is_some()
}

fn single_identifier(name: &ObjectName) -> Option<&str> {
    let [part] = name.0.as_slice() else {
        return None;
    };
    let identifier = part.as_ident()?;
    matches!(identifier.quote_style, None | Some('`')).then_some(identifier.value.as_str())
}

fn canonical_identifier<'a>(input: &'a Ident, expected: &'a str) -> Result<&'a str> {
    if !matches!(input.quote_style, None | Some('`')) {
        return Err(unsupported());
    }
    if input.value.eq_ignore_ascii_case(expected) {
        Ok(expected)
    } else {
        Ok(input.value.as_str())
    }
}

fn unsupported() -> Error {
    Error::Ddl {
        kind: DdlErrorKind::Unsupported,
    }
}

fn conflict() -> Error {
    Error::Ddl {
        kind: DdlErrorKind::Conflict,
    }
}
