// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Frozen schema facts for the pinned go-tpc TPCC prepare workload.
//!
//! This module is a pure preflight boundary. It owns no allocator, PD client,
//! transaction handle, catalog writer, or runtime state. Callers must obtain a
//! [`ValidatedDdl`] here before those side-effecting capabilities are exposed.

use std::convert::TryFrom;

#[cfg(test)]
use opensrv_mysql::{ColumnFlags, ColumnType as MysqlColumnType};
use sha2::{Digest, Sha256};

use super::super::{
    error::{Error, Result},
    types::{DdlErrorKind, RowErrorKind},
};
use crate::storage::table_group_codec::{
    ColumnDescriptor as CodecColumnDescriptor, ColumnType as CodecColumnType,
};

const DDL_DIGEST_FORMAT: &[u8] = b"cse-tpcc-ddl-v1";
#[cfg(test)]
const LOAD_DIGEST_FORMAT: &[u8] = b"cse-tpcc-load-v1";
#[cfg(test)]
const DATABASE_DIGEST: [u8; 32] =
    decode_digest(b"f5692473df0d6687019407d961122d8da63541a5245685d8be0fbb46f50040b4");

pub(crate) const TPCC_DATABASE_NAME: &str = "tpcc";
pub(crate) const TPCC_TABLE_COUNT: usize = 9;
pub(crate) const TPCC_COLUMN_COUNT: usize = 92;
#[cfg(test)]
pub(crate) const TPCC_SECONDARY_INDEX_COUNT: usize = 4;

#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct GoTpcSourcePin {
    pub(crate) commit: &'static str,
    pub(crate) ddl_sha256: &'static str,
    pub(crate) load_sha256: &'static str,
    pub(crate) check_sha256: &'static str,
    pub(crate) prepare_sha256: &'static str,
}

#[cfg(test)]
pub(crate) const GO_TPC_SOURCE_PIN: GoTpcSourcePin = GoTpcSourcePin {
    commit: "688d62f3be7ea6b68c2bb5fbbeb925bde681fb05",
    ddl_sha256: "29b13c1c2de13ae21faec28cadb0eee5914b135c0f5456d851404b2bdc033bbc",
    load_sha256: "31360fe20235bd0f08d7de5f5993ed037f8064156249c28e76a5144499c2ffc6",
    check_sha256: "3e8c6ce5c7ebf97544ab2361bd5f7b66c5136faba798f689d8db9a0184f23cfd",
    prepare_sha256: "841812a615923e61be754d97389e8c7c28c3bbad5c6da05357b4e637f10cf490",
};

/// Exact declared MySQL type information retained by the frozen inventory.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SqlType {
    Int,
    Decimal { precision: u8, scale: u8 },
    DateTime,
    Char { length: u16 },
    VarChar { length: u16 },
}

impl SqlType {
    #[cfg(test)]
    pub(crate) fn integer_bounds(self) -> Option<(i64, i64)> {
        match self {
            Self::Int => Some((i64::from(i32::MIN), i64::from(i32::MAX))),
            _ => None,
        }
    }

    fn codec_type(self) -> crate::storage::table_group_codec::Result<CodecColumnType> {
        match self {
            Self::Int => Ok(CodecColumnType::int()),
            Self::Decimal { precision, scale } => CodecColumnType::decimal(precision, scale),
            Self::DateTime => Ok(CodecColumnType::datetime()),
            Self::Char { length } => CodecColumnType::char(usize::from(length)),
            Self::VarChar { length } => CodecColumnType::varchar(usize::from(length)),
        }
    }

    #[cfg(test)]
    fn mysql_type(self) -> MysqlColumnType {
        match self {
            Self::Int => MysqlColumnType::MYSQL_TYPE_LONG,
            Self::Decimal { .. } => MysqlColumnType::MYSQL_TYPE_NEWDECIMAL,
            Self::DateTime => MysqlColumnType::MYSQL_TYPE_DATETIME,
            Self::Char { .. } => MysqlColumnType::MYSQL_TYPE_STRING,
            Self::VarChar { .. } => MysqlColumnType::MYSQL_TYPE_VAR_STRING,
        }
    }

    fn update_digest(self, digest: &mut Sha256) {
        match self {
            Self::Int => digest.update([1]),
            Self::Decimal { precision, scale } => digest.update([2, precision, scale]),
            Self::DateTime => digest.update([3]),
            Self::Char { length } => {
                digest.update([4]);
                digest.update(length.to_be_bytes());
            }
            Self::VarChar { length } => {
                digest.update([5]);
                digest.update(length.to_be_bytes());
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ColumnTemplate {
    pub(crate) name: &'static str,
    pub(crate) sql_type: SqlType,
    pub(crate) nullable: bool,
}

impl ColumnTemplate {
    pub(crate) const fn int(name: &'static str, nullable: bool) -> Self {
        Self {
            name,
            sql_type: SqlType::Int,
            nullable,
        }
    }

    const fn decimal(name: &'static str, precision: u8, scale: u8, nullable: bool) -> Self {
        Self {
            name,
            sql_type: SqlType::Decimal { precision, scale },
            nullable,
        }
    }

    const fn datetime(name: &'static str, nullable: bool) -> Self {
        Self {
            name,
            sql_type: SqlType::DateTime,
            nullable,
        }
    }

    pub(crate) const fn char(name: &'static str, length: u16, nullable: bool) -> Self {
        Self {
            name,
            sql_type: SqlType::Char { length },
            nullable,
        }
    }

    const fn varchar(name: &'static str, length: u16, nullable: bool) -> Self {
        Self {
            name,
            sql_type: SqlType::VarChar { length },
            nullable,
        }
    }

    pub(crate) fn codec_descriptor(
        self,
        column_id: u64,
    ) -> crate::storage::table_group_codec::Result<CodecColumnDescriptor> {
        CodecColumnDescriptor::new(column_id, self.sql_type.codec_type()?, self.nullable)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PrimaryHandleTemplate {
    Clustered(&'static [u8]),
    HiddenHistory {
        warehouse_column: u8,
        district_column: u8,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct SecondaryIndexTemplate {
    pub(crate) name: &'static str,
    pub(crate) columns: &'static [u8],
    pub(crate) unique: bool,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct MysqlColumnMetadata {
    pub(crate) column_type: MysqlColumnType,
    pub(crate) flags: ColumnFlags,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) struct TableSchema {
    pub(crate) database_name: &'static str,
    pub(crate) name: &'static str,
    pub(crate) partition_id: u64,
    pub(crate) columns: &'static [ColumnTemplate],
    pub(crate) primary_handle: PrimaryHandleTemplate,
    pub(crate) secondary_indexes: &'static [SecondaryIndexTemplate],
    pub(crate) load_columns: &'static [&'static str],
    expected_ddl_digest: [u8; 32],
    expected_load_digest: [u8; 32],
}

impl TableSchema {
    pub(crate) const fn new(
        database_name: &'static str,
        name: &'static str,
        columns: &'static [ColumnTemplate],
        primary_handle: PrimaryHandleTemplate,
        secondary_indexes: &'static [SecondaryIndexTemplate],
        load_columns: &'static [&'static str],
    ) -> Self {
        Self {
            database_name,
            name,
            partition_id: 0,
            columns,
            primary_handle,
            secondary_indexes,
            load_columns,
            expected_ddl_digest: [0; 32],
            expected_load_digest: [0; 32],
        }
    }

    pub(crate) fn ddl_digest(self) -> [u8; 32] {
        digest_table(self)
    }

    #[cfg(test)]
    pub(crate) fn expected_ddl_digest(self) -> [u8; 32] {
        self.expected_ddl_digest
    }

    #[cfg(test)]
    pub(crate) fn load_digest(self) -> [u8; 32] {
        digest_load(self)
    }

    #[cfg(test)]
    pub(crate) fn expected_load_digest(self) -> [u8; 32] {
        self.expected_load_digest
    }

    #[cfg(test)]
    pub(crate) fn mysql_column_metadata(self, ordinal: u8) -> Option<MysqlColumnMetadata> {
        let index = usize::from(ordinal.checked_sub(1)?);
        let column = self.columns.get(index)?;
        let mut flags = ColumnFlags::empty();
        if !column.nullable {
            flags.insert(ColumnFlags::NOT_NULL_FLAG);
        }
        if matches!(self.primary_handle, PrimaryHandleTemplate::Clustered(columns) if columns.contains(&ordinal))
        {
            flags.insert(ColumnFlags::PRI_KEY_FLAG);
        }
        if self
            .secondary_indexes
            .iter()
            .any(|secondary| secondary.columns.first() == Some(&ordinal))
        {
            flags.insert(ColumnFlags::MULTIPLE_KEY_FLAG);
        }
        Some(MysqlColumnMetadata {
            column_type: column.sql_type.mysql_type(),
            flags,
        })
    }

    pub(crate) fn validate_load_columns(self, columns: &[&str]) -> Result<()> {
        if columns.len() == self.load_columns.len()
            && columns
                .iter()
                .zip(self.load_columns)
                .all(|(actual, expected)| actual.eq_ignore_ascii_case(expected))
        {
            Ok(())
        } else {
            Err(Error::Row {
                kind: RowErrorKind::InvalidColumn,
            })
        }
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) struct ParsedColumn<'a> {
    pub(crate) name: &'a str,
    pub(crate) sql_type: SqlType,
    pub(crate) nullable: bool,
    pub(crate) has_default: bool,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum DeclaredPrimaryKey<'a> {
    Absent,
    Clustered(&'a [&'a str]),
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) struct ParsedSecondaryIndex<'a> {
    pub(crate) name: &'a str,
    pub(crate) columns: &'a [&'a str],
    pub(crate) unique: bool,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) struct ParsedDatabase<'a> {
    pub(crate) name: &'a str,
    pub(crate) if_not_exists: bool,
    pub(crate) option_count: usize,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) struct ParsedTable<'a> {
    pub(crate) database: &'a str,
    pub(crate) name: &'a str,
    pub(crate) if_not_exists: bool,
    pub(crate) columns: &'a [ParsedColumn<'a>],
    pub(crate) primary_key: DeclaredPrimaryKey<'a>,
    pub(crate) secondary_indexes: &'a [ParsedSecondaryIndex<'a>],
    pub(crate) partition_count: usize,
    pub(crate) foreign_key_count: usize,
    pub(crate) unsupported_constraint_count: usize,
    pub(crate) table_option_count: usize,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum DdlCandidate<'a> {
    CreateDatabase(ParsedDatabase<'a>),
    CreateTable(ParsedTable<'a>),
    AlterTable,
    DropObject,
    CreateStandaloneIndex,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum ValidatedDdl {
    Database(&'static str),
    Table(&'static TableSchema),
}

impl std::fmt::Debug for ValidatedDdl {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Database(_) => formatter.write_str("ValidatedDdl::Database(<redacted>)"),
            Self::Table(_) => formatter.write_str("ValidatedDdl::Table(<redacted>)"),
        }
    }
}

impl ValidatedDdl {
    pub(crate) fn database_name(self) -> &'static str {
        match self {
            Self::Database(name) => name,
            Self::Table(table) => table.database_name,
        }
    }

    pub(crate) fn semantic_digest(self) -> [u8; 32] {
        match self {
            Self::Database(name) => digest_database(name),
            Self::Table(table) => table.ddl_digest(),
        }
    }

    pub(crate) fn ensure_existing_digest(self, existing: [u8; 32]) -> Result<()> {
        if existing == self.semantic_digest() {
            Ok(())
        } else {
            Err(ddl_error(DdlErrorKind::Conflict))
        }
    }
}

pub(crate) fn validate_ddl(candidate: DdlCandidate<'_>) -> Result<ValidatedDdl> {
    match candidate {
        DdlCandidate::CreateDatabase(database) => validate_database(database),
        DdlCandidate::CreateTable(table) => validate_table(table),
        DdlCandidate::AlterTable
        | DdlCandidate::DropObject
        | DdlCandidate::CreateStandaloneIndex => Err(ddl_error(DdlErrorKind::Unsupported)),
    }
}

pub(crate) fn table_schema(name: &str) -> Option<&'static TableSchema> {
    TPCC_TABLES.iter().find(|table| table.name == name)
}

pub(crate) fn supported_table_schema(name: &str) -> Option<&'static TableSchema> {
    TPCC_TABLES
        .iter()
        .chain(crate::embedded_sql::sysbench::schema::SYSBENCH_TABLES.iter())
        .find(|table| table.name.eq_ignore_ascii_case(name))
}

fn validate_database(database: ParsedDatabase<'_>) -> Result<ValidatedDdl> {
    let name = match database.name {
        TPCC_DATABASE_NAME => TPCC_DATABASE_NAME,
        crate::embedded_sql::sysbench::schema::SYSBENCH_DATABASE_NAME => {
            crate::embedded_sql::sysbench::schema::SYSBENCH_DATABASE_NAME
        }
        _ => return Err(ddl_error(DdlErrorKind::Unsupported)),
    };
    if database.if_not_exists || database.option_count != 0 {
        return Err(ddl_error(DdlErrorKind::Unsupported));
    }
    Ok(ValidatedDdl::Database(name))
}

fn validate_table(table: ParsedTable<'_>) -> Result<ValidatedDdl> {
    if !table.if_not_exists
        || table.partition_count != 0
        || table.foreign_key_count != 0
        || table.unsupported_constraint_count != 0
        || table.table_option_count != 0
        || table.columns.iter().any(|column| column.has_default)
    {
        return Err(ddl_error(DdlErrorKind::Unsupported));
    }

    let expected =
        supported_table_schema(table.name).ok_or_else(|| ddl_error(DdlErrorKind::Unsupported))?;
    if table.database != expected.database_name
        || !columns_match(table.columns, expected.columns)
        || !primary_key_matches(table.primary_key, *expected)
        || !secondary_indexes_match(table.secondary_indexes, *expected)
    {
        return Err(ddl_error(DdlErrorKind::Conflict));
    }
    Ok(ValidatedDdl::Table(expected))
}

fn columns_match(parsed: &[ParsedColumn<'_>], expected: &[ColumnTemplate]) -> bool {
    parsed.len() == expected.len()
        && parsed.iter().zip(expected).all(|(parsed, expected)| {
            parsed.name == expected.name
                && parsed.sql_type == expected.sql_type
                && parsed.nullable == expected.nullable
                && !parsed.has_default
        })
}

fn primary_key_matches(parsed: DeclaredPrimaryKey<'_>, table: TableSchema) -> bool {
    match (parsed, table.primary_handle) {
        (DeclaredPrimaryKey::Absent, PrimaryHandleTemplate::HiddenHistory { .. }) => true,
        (DeclaredPrimaryKey::Clustered(parsed), PrimaryHandleTemplate::Clustered(expected)) => {
            ordinal_names(table, expected).eq(parsed.iter().copied())
        }
        _ => false,
    }
}

fn secondary_indexes_match(parsed: &[ParsedSecondaryIndex<'_>], table: TableSchema) -> bool {
    parsed.len() == table.secondary_indexes.len()
        && parsed
            .iter()
            .zip(table.secondary_indexes)
            .all(|(parsed, expected)| {
                parsed.name == expected.name
                    && parsed.unique == expected.unique
                    && ordinal_names(table, expected.columns).eq(parsed.columns.iter().copied())
            })
}

fn ordinal_names(
    table: TableSchema,
    ordinals: &'static [u8],
) -> impl Iterator<Item = &'static str> {
    ordinals
        .iter()
        .map(move |ordinal| table.columns[usize::from(*ordinal) - 1].name)
}

fn ddl_error(kind: DdlErrorKind) -> Error {
    Error::Ddl { kind }
}

fn digest_database(name: &str) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(DDL_DIGEST_FORMAT);
    digest.update([0]);
    update_string(&mut digest, name);
    digest.update([0]);
    digest.finalize().into()
}

fn digest_table(table: TableSchema) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(DDL_DIGEST_FORMAT);
    digest.update([1]);
    update_string(&mut digest, table.database_name);
    update_string(&mut digest, table.name);
    digest.update([1]);
    digest.update(table.partition_id.to_be_bytes());
    update_len(&mut digest, table.columns.len());
    for column in table.columns {
        update_string(&mut digest, column.name);
        column.sql_type.update_digest(&mut digest);
        digest.update([u8::from(column.nullable), 0]);
    }
    match table.primary_handle {
        PrimaryHandleTemplate::Clustered(columns) => {
            digest.update([1]);
            update_ordinals(&mut digest, columns);
        }
        PrimaryHandleTemplate::HiddenHistory {
            warehouse_column,
            district_column,
        } => {
            digest.update([2, warehouse_column, district_column]);
        }
    }
    update_len(&mut digest, table.secondary_indexes.len());
    for index in table.secondary_indexes {
        update_string(&mut digest, index.name);
        digest.update([u8::from(index.unique)]);
        update_ordinals(&mut digest, index.columns);
    }
    digest.finalize().into()
}

#[cfg(test)]
fn digest_load(table: TableSchema) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(LOAD_DIGEST_FORMAT);
    update_string(&mut digest, table.database_name);
    update_string(&mut digest, table.name);
    update_len(&mut digest, table.load_columns.len());
    for column in table.load_columns {
        update_string(&mut digest, column);
    }
    digest.finalize().into()
}

fn update_string(digest: &mut Sha256, value: &str) {
    update_len(digest, value.len());
    digest.update(value.as_bytes());
}

fn update_ordinals(digest: &mut Sha256, ordinals: &[u8]) {
    update_len(digest, ordinals.len());
    digest.update(ordinals);
}

fn update_len(digest: &mut Sha256, len: usize) {
    let len = u16::try_from(len).expect("frozen TPCC schema length must fit u16");
    digest.update(len.to_be_bytes());
}

const fn decode_digest(encoded: &[u8; 64]) -> [u8; 32] {
    let mut decoded = [0; 32];
    let mut index = 0;
    while index < decoded.len() {
        decoded[index] =
            (decode_nibble(encoded[index * 2]) << 4) | decode_nibble(encoded[index * 2 + 1]);
        index += 1;
    }
    decoded
}

const fn decode_nibble(encoded: u8) -> u8 {
    match encoded {
        b'0'..=b'9' => encoded - b'0',
        b'a'..=b'f' => encoded - b'a' + 10,
        _ => panic!("invalid frozen SHA-256"),
    }
}

const WAREHOUSE_COLUMNS: &[ColumnTemplate] = &[
    ColumnTemplate::int("w_id", false),
    ColumnTemplate::varchar("w_name", 10, true),
    ColumnTemplate::varchar("w_street_1", 20, true),
    ColumnTemplate::varchar("w_street_2", 20, true),
    ColumnTemplate::varchar("w_city", 20, true),
    ColumnTemplate::char("w_state", 2, true),
    ColumnTemplate::char("w_zip", 9, true),
    ColumnTemplate::decimal("w_tax", 4, 4, true),
    ColumnTemplate::decimal("w_ytd", 12, 2, true),
];
const WAREHOUSE_LOAD_COLUMNS: &[&str] = &[
    "w_id",
    "w_name",
    "w_street_1",
    "w_street_2",
    "w_city",
    "w_state",
    "w_zip",
    "w_tax",
    "w_ytd",
];

const DISTRICT_COLUMNS: &[ColumnTemplate] = &[
    ColumnTemplate::int("d_id", false),
    ColumnTemplate::int("d_w_id", false),
    ColumnTemplate::varchar("d_name", 10, true),
    ColumnTemplate::varchar("d_street_1", 20, true),
    ColumnTemplate::varchar("d_street_2", 20, true),
    ColumnTemplate::varchar("d_city", 20, true),
    ColumnTemplate::char("d_state", 2, true),
    ColumnTemplate::char("d_zip", 9, true),
    ColumnTemplate::decimal("d_tax", 4, 4, true),
    ColumnTemplate::decimal("d_ytd", 12, 2, true),
    ColumnTemplate::int("d_next_o_id", true),
];
const DISTRICT_LOAD_COLUMNS: &[&str] = &[
    "d_id",
    "d_w_id",
    "d_name",
    "d_street_1",
    "d_street_2",
    "d_city",
    "d_state",
    "d_zip",
    "d_tax",
    "d_ytd",
    "d_next_o_id",
];

const CUSTOMER_COLUMNS: &[ColumnTemplate] = &[
    ColumnTemplate::int("c_id", false),
    ColumnTemplate::int("c_d_id", false),
    ColumnTemplate::int("c_w_id", false),
    ColumnTemplate::varchar("c_first", 16, true),
    ColumnTemplate::char("c_middle", 2, true),
    ColumnTemplate::varchar("c_last", 16, true),
    ColumnTemplate::varchar("c_street_1", 20, true),
    ColumnTemplate::varchar("c_street_2", 20, true),
    ColumnTemplate::varchar("c_city", 20, true),
    ColumnTemplate::char("c_state", 2, true),
    ColumnTemplate::char("c_zip", 9, true),
    ColumnTemplate::char("c_phone", 16, true),
    ColumnTemplate::datetime("c_since", true),
    ColumnTemplate::char("c_credit", 2, true),
    ColumnTemplate::decimal("c_credit_lim", 12, 2, true),
    ColumnTemplate::decimal("c_discount", 4, 4, true),
    ColumnTemplate::decimal("c_balance", 12, 2, true),
    ColumnTemplate::decimal("c_ytd_payment", 12, 2, true),
    ColumnTemplate::int("c_payment_cnt", true),
    ColumnTemplate::int("c_delivery_cnt", true),
    ColumnTemplate::varchar("c_data", 500, true),
];
const CUSTOMER_LOAD_COLUMNS: &[&str] = &[
    "c_id",
    "c_d_id",
    "c_w_id",
    "c_first",
    "c_middle",
    "c_last",
    "c_street_1",
    "c_street_2",
    "c_city",
    "c_state",
    "c_zip",
    "c_phone",
    "c_since",
    "c_credit",
    "c_credit_lim",
    "c_discount",
    "c_balance",
    "c_ytd_payment",
    "c_payment_cnt",
    "c_delivery_cnt",
    "c_data",
];
const CUSTOMER_INDEXES: &[SecondaryIndexTemplate] = &[SecondaryIndexTemplate {
    name: "idx_customer",
    columns: &[3, 2, 6, 4],
    unique: false,
}];

const HISTORY_COLUMNS: &[ColumnTemplate] = &[
    ColumnTemplate::int("h_c_id", false),
    ColumnTemplate::int("h_c_d_id", false),
    ColumnTemplate::int("h_c_w_id", false),
    ColumnTemplate::int("h_d_id", false),
    ColumnTemplate::int("h_w_id", false),
    ColumnTemplate::datetime("h_date", true),
    ColumnTemplate::decimal("h_amount", 6, 2, true),
    ColumnTemplate::varchar("h_data", 24, true),
];
const HISTORY_LOAD_COLUMNS: &[&str] = &[
    "h_c_id", "h_c_d_id", "h_c_w_id", "h_d_id", "h_w_id", "h_date", "h_amount", "h_data",
];
const HISTORY_INDEXES: &[SecondaryIndexTemplate] = &[
    SecondaryIndexTemplate {
        name: "idx_h_w_id",
        columns: &[5],
        unique: false,
    },
    SecondaryIndexTemplate {
        name: "idx_h_c_w_id",
        columns: &[3],
        unique: false,
    },
];

const NEW_ORDER_COLUMNS: &[ColumnTemplate] = &[
    ColumnTemplate::int("no_o_id", false),
    ColumnTemplate::int("no_d_id", false),
    ColumnTemplate::int("no_w_id", false),
];
const NEW_ORDER_LOAD_COLUMNS: &[&str] = &["no_o_id", "no_d_id", "no_w_id"];

const ORDERS_COLUMNS: &[ColumnTemplate] = &[
    ColumnTemplate::int("o_id", false),
    ColumnTemplate::int("o_d_id", false),
    ColumnTemplate::int("o_w_id", false),
    ColumnTemplate::int("o_c_id", true),
    ColumnTemplate::datetime("o_entry_d", true),
    ColumnTemplate::int("o_carrier_id", true),
    ColumnTemplate::int("o_ol_cnt", true),
    ColumnTemplate::int("o_all_local", true),
];
const ORDERS_LOAD_COLUMNS: &[&str] = &[
    "o_id",
    "o_d_id",
    "o_w_id",
    "o_c_id",
    "o_entry_d",
    "o_carrier_id",
    "o_ol_cnt",
    "o_all_local",
];
const ORDERS_INDEXES: &[SecondaryIndexTemplate] = &[SecondaryIndexTemplate {
    name: "idx_order",
    columns: &[3, 2, 4, 1],
    unique: false,
}];

const ORDER_LINE_COLUMNS: &[ColumnTemplate] = &[
    ColumnTemplate::int("ol_o_id", false),
    ColumnTemplate::int("ol_d_id", false),
    ColumnTemplate::int("ol_w_id", false),
    ColumnTemplate::int("ol_number", false),
    ColumnTemplate::int("ol_i_id", false),
    ColumnTemplate::int("ol_supply_w_id", true),
    ColumnTemplate::datetime("ol_delivery_d", true),
    ColumnTemplate::int("ol_quantity", true),
    ColumnTemplate::decimal("ol_amount", 6, 2, true),
    ColumnTemplate::char("ol_dist_info", 24, true),
];
const ORDER_LINE_LOAD_COLUMNS: &[&str] = &[
    "ol_o_id",
    "ol_d_id",
    "ol_w_id",
    "ol_number",
    "ol_i_id",
    "ol_supply_w_id",
    "ol_delivery_d",
    "ol_quantity",
    "ol_amount",
    "ol_dist_info",
];

const STOCK_COLUMNS: &[ColumnTemplate] = &[
    ColumnTemplate::int("s_i_id", false),
    ColumnTemplate::int("s_w_id", false),
    ColumnTemplate::int("s_quantity", true),
    ColumnTemplate::char("s_dist_01", 24, true),
    ColumnTemplate::char("s_dist_02", 24, true),
    ColumnTemplate::char("s_dist_03", 24, true),
    ColumnTemplate::char("s_dist_04", 24, true),
    ColumnTemplate::char("s_dist_05", 24, true),
    ColumnTemplate::char("s_dist_06", 24, true),
    ColumnTemplate::char("s_dist_07", 24, true),
    ColumnTemplate::char("s_dist_08", 24, true),
    ColumnTemplate::char("s_dist_09", 24, true),
    ColumnTemplate::char("s_dist_10", 24, true),
    ColumnTemplate::int("s_ytd", true),
    ColumnTemplate::int("s_order_cnt", true),
    ColumnTemplate::int("s_remote_cnt", true),
    ColumnTemplate::varchar("s_data", 50, true),
];
const STOCK_LOAD_COLUMNS: &[&str] = &[
    "s_i_id",
    "s_w_id",
    "s_quantity",
    "s_dist_01",
    "s_dist_02",
    "s_dist_03",
    "s_dist_04",
    "s_dist_05",
    "s_dist_06",
    "s_dist_07",
    "s_dist_08",
    "s_dist_09",
    "s_dist_10",
    "s_ytd",
    "s_order_cnt",
    "s_remote_cnt",
    "s_data",
];

const ITEM_COLUMNS: &[ColumnTemplate] = &[
    ColumnTemplate::int("i_id", false),
    ColumnTemplate::int("i_im_id", true),
    ColumnTemplate::varchar("i_name", 24, true),
    ColumnTemplate::decimal("i_price", 5, 2, true),
    ColumnTemplate::varchar("i_data", 50, true),
];
const ITEM_LOAD_COLUMNS: &[&str] = &["i_id", "i_im_id", "i_name", "i_price", "i_data"];

pub(crate) const TPCC_TABLES: &[TableSchema; TPCC_TABLE_COUNT] = &[
    TableSchema {
        database_name: TPCC_DATABASE_NAME,
        name: "warehouse",
        partition_id: 0,
        columns: WAREHOUSE_COLUMNS,
        primary_handle: PrimaryHandleTemplate::Clustered(&[1]),
        secondary_indexes: &[],
        load_columns: WAREHOUSE_LOAD_COLUMNS,
        expected_ddl_digest: decode_digest(
            b"cee2eab7af4f436e8ba293d67901c83fc4905534fa5a749d8a548557ff1e1a6d",
        ),
        expected_load_digest: decode_digest(
            b"171696553c9655b26c72730ab215148b06d9b4d82c573088dfecde8a2fb804f8",
        ),
    },
    TableSchema {
        database_name: TPCC_DATABASE_NAME,
        name: "district",
        partition_id: 0,
        columns: DISTRICT_COLUMNS,
        primary_handle: PrimaryHandleTemplate::Clustered(&[2, 1]),
        secondary_indexes: &[],
        load_columns: DISTRICT_LOAD_COLUMNS,
        expected_ddl_digest: decode_digest(
            b"186db127bfd303496b62caeedd823947c525eeb267f226ce6f852f7410742cb0",
        ),
        expected_load_digest: decode_digest(
            b"b07ebc1af454c48b653ff296a0656a3b0e8542f3896bb7ba7b5b3eafeb7b7983",
        ),
    },
    TableSchema {
        database_name: TPCC_DATABASE_NAME,
        name: "customer",
        partition_id: 0,
        columns: CUSTOMER_COLUMNS,
        primary_handle: PrimaryHandleTemplate::Clustered(&[3, 2, 1]),
        secondary_indexes: CUSTOMER_INDEXES,
        load_columns: CUSTOMER_LOAD_COLUMNS,
        expected_ddl_digest: decode_digest(
            b"d51e0475cd8b62b48c25c46fb81a126ba585228912857a70b11060f9e29ca7a3",
        ),
        expected_load_digest: decode_digest(
            b"baaa644e8282bb5916a14738bceccd09e13b79b1f3de2398d0c37796a4ee99a1",
        ),
    },
    TableSchema {
        database_name: TPCC_DATABASE_NAME,
        name: "history",
        partition_id: 0,
        columns: HISTORY_COLUMNS,
        primary_handle: PrimaryHandleTemplate::HiddenHistory {
            warehouse_column: 5,
            district_column: 4,
        },
        secondary_indexes: HISTORY_INDEXES,
        load_columns: HISTORY_LOAD_COLUMNS,
        expected_ddl_digest: decode_digest(
            b"c8b37434107424491c124059a41d9fcdea8d8db4e0a45e2570914ff3c54600bb",
        ),
        expected_load_digest: decode_digest(
            b"eed4a8d83528c1a5eda7aa61260d1b342cddb84b52053a04a63217c976f3cc84",
        ),
    },
    TableSchema {
        database_name: TPCC_DATABASE_NAME,
        name: "new_order",
        partition_id: 0,
        columns: NEW_ORDER_COLUMNS,
        primary_handle: PrimaryHandleTemplate::Clustered(&[3, 2, 1]),
        secondary_indexes: &[],
        load_columns: NEW_ORDER_LOAD_COLUMNS,
        expected_ddl_digest: decode_digest(
            b"bb5f682d0c1c458273480d4b4663deee72c93fc4712ff49c796de11794ff0925",
        ),
        expected_load_digest: decode_digest(
            b"35956203d4c08fde38c934451995962c677d24cfda9f904a6adf12e7f9cae9f8",
        ),
    },
    TableSchema {
        database_name: TPCC_DATABASE_NAME,
        name: "orders",
        partition_id: 0,
        columns: ORDERS_COLUMNS,
        primary_handle: PrimaryHandleTemplate::Clustered(&[3, 2, 1]),
        secondary_indexes: ORDERS_INDEXES,
        load_columns: ORDERS_LOAD_COLUMNS,
        expected_ddl_digest: decode_digest(
            b"225bb98a2dafdef93ecf131b2ae305da774e2570d252d8db4e1efe2829c8f306",
        ),
        expected_load_digest: decode_digest(
            b"8c6666aa479787e4299fe9fd36b55c9abe5fbcd787640391a961404d7e3d39b4",
        ),
    },
    TableSchema {
        database_name: TPCC_DATABASE_NAME,
        name: "order_line",
        partition_id: 0,
        columns: ORDER_LINE_COLUMNS,
        primary_handle: PrimaryHandleTemplate::Clustered(&[3, 2, 1, 4]),
        secondary_indexes: &[],
        load_columns: ORDER_LINE_LOAD_COLUMNS,
        expected_ddl_digest: decode_digest(
            b"aedaaa0fe2dbf76af631094b2e50d5a645676a2eb2ce56e69489da1afc5ba63c",
        ),
        expected_load_digest: decode_digest(
            b"8a409dd077a4861e1c42a8d2dadb7778aea438e7259380cd714e982bf0c9f600",
        ),
    },
    TableSchema {
        database_name: TPCC_DATABASE_NAME,
        name: "stock",
        partition_id: 0,
        columns: STOCK_COLUMNS,
        primary_handle: PrimaryHandleTemplate::Clustered(&[2, 1]),
        secondary_indexes: &[],
        load_columns: STOCK_LOAD_COLUMNS,
        expected_ddl_digest: decode_digest(
            b"084bd03a562f941908217a707d53d13558024b52267c2160c965ce56cb328c34",
        ),
        expected_load_digest: decode_digest(
            b"c0780426f720019a2d630d546b4c3f3c7d427f9c3222e549c1b6c02709764601",
        ),
    },
    TableSchema {
        database_name: TPCC_DATABASE_NAME,
        name: "item",
        partition_id: 0,
        columns: ITEM_COLUMNS,
        primary_handle: PrimaryHandleTemplate::Clustered(&[1]),
        secondary_indexes: &[],
        load_columns: ITEM_LOAD_COLUMNS,
        expected_ddl_digest: decode_digest(
            b"66e3ba3bffeb97f866ac3417cccdaab7e3e88cb03672c266937044cecbed5021",
        ),
        expected_load_digest: decode_digest(
            b"76f8baec54ae49a29f75693dfef5de2a5dc696167f489997f98a485a53dedb1b",
        ),
    },
];

#[cfg(test)]
mod tests {
    use std::{
        collections::HashSet,
        sync::atomic::{AtomicUsize, Ordering},
    };

    use super::*;
    use crate::embedded_sql::types::ErrorClass;

    fn parsed_column(column: ColumnTemplate) -> ParsedColumn<'static> {
        ParsedColumn {
            name: column.name,
            sql_type: column.sql_type,
            nullable: column.nullable,
            has_default: false,
        }
    }

    fn warehouse_definition<'a>(columns: &'a [ParsedColumn<'a>]) -> ParsedTable<'a> {
        ParsedTable {
            database: TPCC_DATABASE_NAME,
            name: "warehouse",
            if_not_exists: true,
            columns,
            primary_key: DeclaredPrimaryKey::Clustered(&["w_id"]),
            secondary_indexes: &[],
            partition_count: 0,
            foreign_key_count: 0,
            unsupported_constraint_count: 0,
            table_option_count: 0,
        }
    }

    #[test]
    fn frozen_source_pin_matches_go_tpc_v1_0_12() {
        assert_eq!(
            GO_TPC_SOURCE_PIN,
            GoTpcSourcePin {
                commit: "688d62f3be7ea6b68c2bb5fbbeb925bde681fb05",
                ddl_sha256: "29b13c1c2de13ae21faec28cadb0eee5914b135c0f5456d851404b2bdc033bbc",
                load_sha256: "31360fe20235bd0f08d7de5f5993ed037f8064156249c28e76a5144499c2ffc6",
                check_sha256: "3e8c6ce5c7ebf97544ab2361bd5f7b66c5136faba798f689d8db9a0184f23cfd",
                prepare_sha256: "841812a615923e61be754d97389e8c7c28c3bbad5c6da05357b4e637f10cf490",
            }
        );
    }

    #[test]
    fn inventory_has_one_database_nine_tables_92_columns_and_four_indexes() {
        assert_eq!(TPCC_DATABASE_NAME, "tpcc");
        assert_eq!(TPCC_TABLES.len(), TPCC_TABLE_COUNT);
        assert_eq!(
            TPCC_TABLES
                .iter()
                .map(|table| table.columns.len())
                .sum::<usize>(),
            TPCC_COLUMN_COUNT
        );
        assert_eq!(
            TPCC_TABLES
                .iter()
                .map(|table| table.secondary_indexes.len())
                .sum::<usize>(),
            TPCC_SECONDARY_INDEX_COUNT
        );
        assert_eq!(
            TPCC_TABLES
                .iter()
                .map(|table| table.name)
                .collect::<Vec<_>>(),
            [
                "warehouse",
                "district",
                "customer",
                "history",
                "new_order",
                "orders",
                "order_line",
                "stock",
                "item",
            ]
        );

        let mut names = HashSet::new();
        let mut index_names = HashSet::new();
        let mut digests = HashSet::new();
        for table in TPCC_TABLES {
            assert_eq!(table.partition_id, 0);
            assert!(names.insert(table.name));
            assert!(is_normalized_identifier(table.name));
            assert!(digests.insert(table.ddl_digest()));
            assert!(digests.insert(table.load_digest()));
            assert_eq!(table.columns.len(), table.load_columns.len());
            assert!(
                table
                    .columns
                    .iter()
                    .zip(table.load_columns)
                    .all(|(column, load)| column.name == *load)
            );

            let mut column_names = HashSet::new();
            for column in table.columns {
                assert!(column_names.insert(column.name));
                assert!(is_normalized_identifier(column.name));
            }

            match table.primary_handle {
                PrimaryHandleTemplate::Clustered(ordinals) => {
                    let mut primary_columns = HashSet::new();
                    assert!(!ordinals.is_empty());
                    for ordinal in ordinals {
                        assert!(primary_columns.insert(*ordinal));
                        let column = table.columns.get(usize::from(*ordinal) - 1).unwrap();
                        assert!(!column.nullable);
                    }
                }
                PrimaryHandleTemplate::HiddenHistory {
                    warehouse_column,
                    district_column,
                } => {
                    assert_eq!(table.name, "history");
                    assert_eq!(
                        table.columns[usize::from(warehouse_column) - 1].name,
                        "h_w_id"
                    );
                    assert_eq!(
                        table.columns[usize::from(district_column) - 1].name,
                        "h_d_id"
                    );
                }
            }

            for index in table.secondary_indexes {
                assert!(index_names.insert(index.name));
                assert!(!index.unique);
                assert!(!index.columns.is_empty());
                let mut indexed_columns = HashSet::new();
                for ordinal in index.columns {
                    assert!(indexed_columns.insert(*ordinal));
                    assert!(table.columns.get(usize::from(*ordinal) - 1).is_some());
                }
            }
        }
    }

    #[test]
    fn descriptor_templates_are_codec_compatible_and_have_stable_metadata() {
        let mut column_id = 1_u64;
        for table in TPCC_TABLES {
            for (offset, column) in table.columns.iter().enumerate() {
                let descriptor = column.codec_descriptor(column_id).unwrap();
                assert_eq!(descriptor.column_id(), column_id);
                assert_eq!(descriptor.nullable(), column.nullable);
                assert_eq!(
                    descriptor.column_type().tag(),
                    column.sql_type.codec_type().unwrap().tag()
                );
                assert!(
                    table
                        .mysql_column_metadata(u8::try_from(offset + 1).unwrap())
                        .is_some()
                );
                column_id += 1;
            }
            assert!(table.mysql_column_metadata(0).is_none());
            assert!(
                table
                    .mysql_column_metadata(u8::try_from(table.columns.len() + 1).unwrap())
                    .is_none()
            );
        }
        assert_eq!(column_id - 1, TPCC_COLUMN_COUNT as u64);

        let warehouse = table_schema("warehouse").unwrap();
        let primary = warehouse.mysql_column_metadata(1).unwrap();
        assert_eq!(primary.column_type, MysqlColumnType::MYSQL_TYPE_LONG);
        assert!(primary.flags.contains(ColumnFlags::NOT_NULL_FLAG));
        assert!(primary.flags.contains(ColumnFlags::PRI_KEY_FLAG));

        let customer = table_schema("customer").unwrap();
        assert!(
            customer
                .mysql_column_metadata(3)
                .unwrap()
                .flags
                .contains(ColumnFlags::MULTIPLE_KEY_FLAG)
        );
        assert_eq!(
            customer.mysql_column_metadata(16).unwrap().column_type,
            MysqlColumnType::MYSQL_TYPE_NEWDECIMAL
        );
        assert_eq!(
            customer.mysql_column_metadata(13).unwrap().column_type,
            MysqlColumnType::MYSQL_TYPE_DATETIME
        );
        assert_eq!(
            SqlType::Int.integer_bounds(),
            Some((i64::from(i32::MIN), i64::from(i32::MAX)))
        );
        assert_eq!(SqlType::DateTime.integer_bounds(), None);
    }

    #[test]
    fn primary_handles_and_secondary_indexes_match_the_frozen_schema() {
        assert_eq!(
            table_schema("district").unwrap().primary_handle,
            PrimaryHandleTemplate::Clustered(&[2, 1])
        );
        assert_eq!(
            table_schema("history").unwrap().primary_handle,
            PrimaryHandleTemplate::HiddenHistory {
                warehouse_column: 5,
                district_column: 4,
            }
        );
        assert_eq!(
            table_schema("order_line").unwrap().primary_handle,
            PrimaryHandleTemplate::Clustered(&[3, 2, 1, 4])
        );

        let indexes = TPCC_TABLES
            .iter()
            .flat_map(|table| table.secondary_indexes)
            .map(|index| (index.name, index.columns, index.unique))
            .collect::<Vec<_>>();
        assert_eq!(
            indexes,
            [
                ("idx_customer", &[3, 2, 6, 4][..], false),
                ("idx_h_w_id", &[5][..], false),
                ("idx_h_c_w_id", &[3][..], false),
                ("idx_order", &[3, 2, 4, 1][..], false),
            ]
        );
    }

    #[test]
    fn load_column_order_is_exact_and_near_misses_fail() {
        let customer = *table_schema("customer").unwrap();
        customer
            .validate_load_columns(CUSTOMER_LOAD_COLUMNS)
            .unwrap();

        let mut reordered = CUSTOMER_LOAD_COLUMNS.to_vec();
        reordered.swap(0, 1);
        let error = customer.validate_load_columns(&reordered).unwrap_err();
        assert_eq!(error.class(), ErrorClass::InvalidParameter);

        let shortened = &CUSTOMER_LOAD_COLUMNS[..CUSTOMER_LOAD_COLUMNS.len() - 1];
        let error = customer.validate_load_columns(shortened).unwrap_err();
        assert_eq!(error.class(), ErrorClass::InvalidParameter);
    }

    #[test]
    fn ddl_semantic_digests_match_the_frozen_golden() {
        let actual =
            std::iter::once(("database", hex::encode(digest_database(TPCC_DATABASE_NAME))))
                .chain(TPCC_TABLES.iter().flat_map(|table| {
                    [
                        (table.name, hex::encode(table.ddl_digest())),
                        (table.name, hex::encode(table.load_digest())),
                    ]
                }))
                .collect::<Vec<_>>();
        let expected = std::iter::once(("database", hex::encode(DATABASE_DIGEST)))
            .chain(TPCC_TABLES.iter().flat_map(|table| {
                [
                    (table.name, hex::encode(table.expected_ddl_digest())),
                    (table.name, hex::encode(table.expected_load_digest())),
                ]
            }))
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
    }

    #[test]
    fn ddl_validation_returns_only_frozen_templates() {
        let database = validate_ddl(DdlCandidate::CreateDatabase(ParsedDatabase {
            name: TPCC_DATABASE_NAME,
            if_not_exists: false,
            option_count: 0,
        }))
        .unwrap();
        assert_eq!(database, ValidatedDdl::Database(TPCC_DATABASE_NAME));

        let columns = WAREHOUSE_COLUMNS
            .iter()
            .copied()
            .map(parsed_column)
            .collect::<Vec<_>>();
        let table =
            validate_ddl(DdlCandidate::CreateTable(warehouse_definition(&columns))).unwrap();
        assert_eq!(
            table,
            ValidatedDdl::Table(table_schema("warehouse").unwrap())
        );
        assert_eq!(
            table.semantic_digest(),
            table_schema("warehouse").unwrap().ddl_digest()
        );
        table
            .ensure_existing_digest(table.semantic_digest())
            .unwrap();
        assert_eq!(
            table
                .ensure_existing_digest([0xff; 32])
                .unwrap_err()
                .class(),
            ErrorClass::InvalidSessionState
        );
    }

    #[test]
    fn unsupported_ddl_is_rejected_before_side_effect_capabilities() {
        static ALLOCATIONS: AtomicUsize = AtomicUsize::new(0);
        fn allocate_after_validation(candidate: DdlCandidate<'_>) -> Result<()> {
            validate_ddl(candidate)?;
            ALLOCATIONS.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        let columns = WAREHOUSE_COLUMNS
            .iter()
            .copied()
            .map(parsed_column)
            .collect::<Vec<_>>();
        let base = warehouse_definition(&columns);

        let mut partitioned = base;
        partitioned.partition_count = 1;
        let mut foreign_key = base;
        foreign_key.foreign_key_count = 1;
        let mut table_option = base;
        table_option.table_option_count = 1;

        for candidate in [
            DdlCandidate::AlterTable,
            DdlCandidate::DropObject,
            DdlCandidate::CreateStandaloneIndex,
            DdlCandidate::CreateTable(partitioned),
            DdlCandidate::CreateTable(foreign_key),
            DdlCandidate::CreateTable(table_option),
            DdlCandidate::CreateDatabase(ParsedDatabase {
                name: "not_tpcc",
                if_not_exists: false,
                option_count: 0,
            }),
        ] {
            let error = allocate_after_validation(candidate).unwrap_err();
            assert_eq!(error.class(), ErrorClass::UnsupportedStatement);
        }
        assert_eq!(ALLOCATIONS.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn same_name_schema_near_misses_conflict_before_allocation() {
        let mut columns = WAREHOUSE_COLUMNS
            .iter()
            .copied()
            .map(parsed_column)
            .collect::<Vec<_>>();

        columns[1].has_default = true;
        let error =
            validate_ddl(DdlCandidate::CreateTable(warehouse_definition(&columns))).unwrap_err();
        assert_eq!(error.class(), ErrorClass::UnsupportedStatement);

        columns[1].has_default = false;
        columns[1].nullable = false;
        let error =
            validate_ddl(DdlCandidate::CreateTable(warehouse_definition(&columns))).unwrap_err();
        assert_eq!(error.class(), ErrorClass::InvalidSessionState);

        columns[1].nullable = true;
        columns[1].sql_type = SqlType::VarChar { length: 11 };
        let error =
            validate_ddl(DdlCandidate::CreateTable(warehouse_definition(&columns))).unwrap_err();
        assert_eq!(error.class(), ErrorClass::InvalidSessionState);

        let mut unknown = warehouse_definition(&columns);
        unknown.name = "other_table";
        let error = validate_ddl(DdlCandidate::CreateTable(unknown)).unwrap_err();
        assert_eq!(error.class(), ErrorClass::UnsupportedStatement);
    }

    #[test]
    fn primary_and_secondary_index_near_misses_conflict() {
        let columns = CUSTOMER_COLUMNS
            .iter()
            .copied()
            .map(parsed_column)
            .collect::<Vec<_>>();
        let primary_columns = ["c_w_id", "c_d_id", "c_id"];
        let index_columns = ["c_w_id", "c_d_id", "c_last", "c_first"];
        let indexes = [ParsedSecondaryIndex {
            name: "idx_customer",
            columns: &index_columns,
            unique: false,
        }];
        let base = ParsedTable {
            database: TPCC_DATABASE_NAME,
            name: "customer",
            if_not_exists: true,
            columns: &columns,
            primary_key: DeclaredPrimaryKey::Clustered(&primary_columns),
            secondary_indexes: &indexes,
            partition_count: 0,
            foreign_key_count: 0,
            unsupported_constraint_count: 0,
            table_option_count: 0,
        };
        validate_ddl(DdlCandidate::CreateTable(base)).unwrap();

        let reordered_primary = ["c_d_id", "c_w_id", "c_id"];
        let mut near_miss = base;
        near_miss.primary_key = DeclaredPrimaryKey::Clustered(&reordered_primary);
        assert_eq!(
            validate_ddl(DdlCandidate::CreateTable(near_miss))
                .unwrap_err()
                .class(),
            ErrorClass::InvalidSessionState
        );

        let reordered_index_columns = ["c_d_id", "c_w_id", "c_last", "c_first"];
        let reordered_indexes = [ParsedSecondaryIndex {
            name: "idx_customer",
            columns: &reordered_index_columns,
            unique: false,
        }];
        near_miss = base;
        near_miss.secondary_indexes = &reordered_indexes;
        assert_eq!(
            validate_ddl(DdlCandidate::CreateTable(near_miss))
                .unwrap_err()
                .class(),
            ErrorClass::InvalidSessionState
        );

        let unique_indexes = [ParsedSecondaryIndex {
            name: "idx_customer",
            columns: &index_columns,
            unique: true,
        }];
        near_miss = base;
        near_miss.secondary_indexes = &unique_indexes;
        assert_eq!(
            validate_ddl(DdlCandidate::CreateTable(near_miss))
                .unwrap_err()
                .class(),
            ErrorClass::InvalidSessionState
        );
    }

    #[test]
    fn diagnostics_never_expose_candidate_names() {
        let error = validate_ddl(DdlCandidate::CreateDatabase(ParsedDatabase {
            name: "sensitive_database_name",
            if_not_exists: false,
            option_count: 0,
        }))
        .unwrap_err();
        assert!(!format!("{error:?}").contains("sensitive_database_name"));
    }

    fn is_normalized_identifier(identifier: &str) -> bool {
        !identifier.is_empty()
            && identifier
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
    }
}
