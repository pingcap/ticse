// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Strict durable records for the private U6 TPCC catalog.
//!
//! This module validates record-local and cross-record facts without doing IO.
//! Keys are always delegated to [`TableGroupKeyCodec`], and values are always
//! delegated to the shared strict canonical catalog codec.

use std::{
    collections::BTreeSet,
    convert::TryFrom,
    fmt::{self, Debug, Formatter},
};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use txn_types::Key;

use crate::{
    embedded_sql::{
        sysbench::schema::{SYSBENCH_DATABASE_NAME, SYSBENCH_TABLES},
        tpcc::schema::{
            PrimaryHandleTemplate, SqlType, TPCC_COLUMN_COUNT, TPCC_DATABASE_NAME, TPCC_TABLES,
            TableSchema,
        },
    },
    storage::table_group_codec::{
        CatalogRecord, Error, Result, TableGroupKeyCodec, encode_catalog_record,
        public_catalog_manifest_digest,
    },
};

const CATALOG_FORMAT_VERSION: u16 = 1;
pub(crate) const MAX_CATALOG_RECORDS: usize = 128;
pub(crate) const MAX_CATALOG_TOTAL_BYTES: usize = 1024 * 1024;
const MAX_SUPPORTED_TABLE_COUNT: usize = SYSBENCH_TABLES.len();
const MAX_SUPPORTED_SECONDARY_INDEX_COUNT: usize = SYSBENCH_TABLES.len();

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) struct CatalogVersions {
    pub(crate) schema: u64,
    pub(crate) membership: u64,
    pub(crate) metadata: u64,
}

impl Debug for CatalogVersions {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("CatalogVersions(<redacted>)")
    }
}

impl CatalogVersions {
    pub(crate) fn checked_table_transition_target(self) -> Option<Self> {
        Some(Self {
            schema: self.schema.checked_add(1)?,
            membership: self.membership.checked_add(1)?,
            // PD persists PREPARED and ACTIVE as two distinct metadata
            // versions. The transition capability uses base + 1, while the
            // PUBLIC catalog must match the final ACTIVE base + 2.
            metadata: self.metadata.checked_add(2)?,
        })
    }

    fn is_positive(self) -> bool {
        self.schema > 0 && self.membership > 0 && self.metadata > 0
    }

    fn at_or_before(self, current: Self) -> bool {
        self.schema <= current.schema
            && self.membership <= current.membership
            && self.metadata <= current.metadata
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct CatalogCounts {
    pub(crate) databases: u16,
    pub(crate) tables: u16,
    pub(crate) secondary_indexes: u16,
}

impl CatalogCounts {
    fn validate(self) -> Result<()> {
        if usize::from(self.databases) > 1
            || usize::from(self.tables) > MAX_SUPPORTED_TABLE_COUNT
            || usize::from(self.secondary_indexes) > MAX_SUPPORTED_SECONDARY_INDEX_COUNT
        {
            return Err(Error::NonCanonicalValue);
        }
        Ok(())
    }
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CatalogRoot {
    format_version: u16,
    schema_version: u64,
    active_membership_version: u64,
    applied_metadata_version: u64,
    database_count: u16,
    table_count: u16,
    secondary_index_count: u16,
    public_manifest: [u8; 32],
}

impl CatalogRoot {
    pub(crate) fn new(
        versions: CatalogVersions,
        counts: CatalogCounts,
        public_manifest: [u8; 32],
    ) -> Result<Self> {
        let root = Self {
            format_version: CATALOG_FORMAT_VERSION,
            schema_version: versions.schema,
            active_membership_version: versions.membership,
            applied_metadata_version: versions.metadata,
            database_count: counts.databases,
            table_count: counts.tables,
            secondary_index_count: counts.secondary_indexes,
            public_manifest,
        };
        root.validate()?;
        Ok(root)
    }

    pub(crate) fn versions(&self) -> CatalogVersions {
        CatalogVersions {
            schema: self.schema_version,
            membership: self.active_membership_version,
            metadata: self.applied_metadata_version,
        }
    }

    pub(crate) fn counts(&self) -> CatalogCounts {
        CatalogCounts {
            databases: self.database_count,
            tables: self.table_count,
            secondary_indexes: self.secondary_index_count,
        }
    }

    pub(crate) fn public_manifest(&self) -> [u8; 32] {
        self.public_manifest
    }

    pub(crate) fn key(&self, codec: TableGroupKeyCodec) -> Result<Key> {
        codec.catalog_root_key()
    }
}

impl Debug for CatalogRoot {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("CatalogRoot(<redacted>)")
    }
}

impl CatalogRecord for CatalogRoot {
    const FORMAT_VERSION: u16 = CATALOG_FORMAT_VERSION;

    fn format_version(&self) -> u16 {
        self.format_version
    }

    fn validate(&self) -> Result<()> {
        if self.format_version != Self::FORMAT_VERSION {
            return Err(Error::CatalogVersionMismatch);
        }
        if !self.versions().is_positive() {
            return Err(Error::NonCanonicalValue);
        }
        self.counts().validate()?;
        if self.database_count == 0 || self.public_manifest == [0; 32] {
            return Err(Error::NonCanonicalValue);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum CatalogVisibility {
    Staged,
    Public,
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DatabaseDescriptor {
    format_version: u16,
    object_id: u64,
    schema_version: u64,
    name: String,
    visibility: CatalogVisibility,
}

impl DatabaseDescriptor {
    #[cfg(test)]
    pub(crate) fn new(object_id: u64, schema_version: u64) -> Result<Self> {
        Self::new_named(object_id, schema_version, TPCC_DATABASE_NAME)
    }

    pub(crate) fn new_named(
        object_id: u64,
        schema_version: u64,
        name: &'static str,
    ) -> Result<Self> {
        let descriptor = Self {
            format_version: CATALOG_FORMAT_VERSION,
            object_id,
            schema_version,
            name: name.to_owned(),
            visibility: CatalogVisibility::Public,
        };
        descriptor.validate()?;
        Ok(descriptor)
    }

    pub(crate) fn object_id(&self) -> u64 {
        self.object_id
    }

    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    pub(crate) fn key(&self, codec: TableGroupKeyCodec) -> Result<Key> {
        codec.catalog_database_key(self.object_id)
    }
}

impl Debug for DatabaseDescriptor {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("DatabaseDescriptor(<redacted>)")
    }
}

impl CatalogRecord for DatabaseDescriptor {
    const FORMAT_VERSION: u16 = CATALOG_FORMAT_VERSION;

    fn format_version(&self) -> u16 {
        self.format_version
    }

    fn validate(&self) -> Result<()> {
        if self.format_version != Self::FORMAT_VERSION {
            return Err(Error::CatalogVersionMismatch);
        }
        if self.object_id == 0
            || self.schema_version == 0
            || !matches!(
                self.name.as_str(),
                TPCC_DATABASE_NAME | SYSBENCH_DATABASE_NAME
            )
            || self.visibility != CatalogVisibility::Public
        {
            return Err(Error::NonCanonicalValue);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case", tag = "kind")]
pub(crate) enum ColumnTypeRecord {
    Int,
    Decimal { precision: u8, scale: u8 },
    DateTime,
    Char { length: u16 },
    VarChar { length: u16 },
}

impl From<SqlType> for ColumnTypeRecord {
    fn from(value: SqlType) -> Self {
        match value {
            SqlType::Int => Self::Int,
            SqlType::Decimal { precision, scale } => Self::Decimal { precision, scale },
            SqlType::DateTime => Self::DateTime,
            SqlType::Char { length } => Self::Char { length },
            SqlType::VarChar { length } => Self::VarChar { length },
        }
    }
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ColumnRecord {
    object_id: u64,
    ordinal: u16,
    name: String,
    column_type: ColumnTypeRecord,
    nullable: bool,
}

impl Debug for ColumnRecord {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("ColumnRecord(<redacted>)")
    }
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case", tag = "kind", deny_unknown_fields)]
pub(crate) enum PrimaryHandleRecord {
    Clustered {
        column_ids: Vec<u64>,
    },
    HiddenHistory {
        warehouse_column_id: u64,
        district_column_id: u64,
    },
}

impl Debug for PrimaryHandleRecord {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("PrimaryHandleRecord(<redacted>)")
    }
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SecondaryIndexRecord {
    object_id: u64,
    name: String,
    column_ids: Vec<u64>,
    unique: bool,
}

impl Debug for SecondaryIndexRecord {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("SecondaryIndexRecord(<redacted>)")
    }
}

#[derive(Clone, Eq, PartialEq)]
pub(crate) struct TableObjectIds {
    pub(crate) table_id: u64,
    pub(crate) column_ids: Vec<u64>,
    pub(crate) secondary_index_ids: Vec<u64>,
}

impl Debug for TableObjectIds {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("TableObjectIds(<redacted>)")
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum TableVisibility {
    Staged {
        operation_digest: [u8; 32],
    },
    #[cfg(test)]
    Public,
}

impl Debug for TableVisibility {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Staged { .. } => formatter.write_str("TableVisibility::Staged(<redacted>)"),
            #[cfg(test)]
            Self::Public => formatter.write_str("TableVisibility::Public"),
        }
    }
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TableBundle {
    format_version: u16,
    table_id: u64,
    database_id: u64,
    name: String,
    partition_id: u64,
    schema_version: u64,
    membership_version: u64,
    metadata_version: u64,
    visibility: CatalogVisibility,
    staged_operation_digest: Option<[u8; 32]>,
    semantic_ddl_digest: [u8; 32],
    columns: Vec<ColumnRecord>,
    primary_handle: PrimaryHandleRecord,
    secondary_indexes: Vec<SecondaryIndexRecord>,
}

impl TableBundle {
    pub(crate) fn from_template(
        template: &'static TableSchema,
        database_id: u64,
        ids: TableObjectIds,
        versions: CatalogVersions,
        visibility: TableVisibility,
    ) -> Result<Self> {
        if ids.column_ids.len() != template.columns.len()
            || ids.secondary_index_ids.len() != template.secondary_indexes.len()
        {
            return Err(Error::ColumnCountMismatch);
        }

        let columns = template
            .columns
            .iter()
            .zip(&ids.column_ids)
            .enumerate()
            .map(|(offset, (column, object_id))| {
                Ok(ColumnRecord {
                    object_id: *object_id,
                    ordinal: u16::try_from(offset + 1).map_err(|_| Error::EncodedLengthOverflow)?,
                    name: column.name.to_owned(),
                    column_type: column.sql_type.into(),
                    nullable: column.nullable,
                })
            })
            .collect::<Result<Vec<_>>>()?;

        let primary_handle = match template.primary_handle {
            PrimaryHandleTemplate::Clustered(ordinals) => PrimaryHandleRecord::Clustered {
                column_ids: ordinals
                    .iter()
                    .map(|ordinal| ids.column_ids[usize::from(*ordinal) - 1])
                    .collect(),
            },
            PrimaryHandleTemplate::HiddenHistory {
                warehouse_column,
                district_column,
            } => PrimaryHandleRecord::HiddenHistory {
                warehouse_column_id: ids.column_ids[usize::from(warehouse_column) - 1],
                district_column_id: ids.column_ids[usize::from(district_column) - 1],
            },
        };

        let secondary_indexes = template
            .secondary_indexes
            .iter()
            .zip(&ids.secondary_index_ids)
            .map(|(index, object_id)| SecondaryIndexRecord {
                object_id: *object_id,
                name: index.name.to_owned(),
                column_ids: index
                    .columns
                    .iter()
                    .map(|ordinal| ids.column_ids[usize::from(*ordinal) - 1])
                    .collect(),
                unique: index.unique,
            })
            .collect();

        let (catalog_visibility, staged_operation_digest) = match visibility {
            TableVisibility::Staged { operation_digest } => {
                (CatalogVisibility::Staged, Some(operation_digest))
            }
            #[cfg(test)]
            TableVisibility::Public => (CatalogVisibility::Public, None),
        };
        let bundle = Self {
            format_version: CATALOG_FORMAT_VERSION,
            table_id: ids.table_id,
            database_id,
            name: template.name.to_owned(),
            partition_id: template.partition_id,
            schema_version: versions.schema,
            membership_version: versions.membership,
            metadata_version: versions.metadata,
            visibility: catalog_visibility,
            staged_operation_digest,
            semantic_ddl_digest: template.ddl_digest(),
            columns,
            primary_handle,
            secondary_indexes,
        };
        bundle.validate()?;
        Ok(bundle)
    }

    pub(crate) fn table_id(&self) -> u64 {
        self.table_id
    }

    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    pub(crate) fn partition_id(&self) -> u64 {
        self.partition_id
    }

    pub(crate) fn versions(&self) -> CatalogVersions {
        CatalogVersions {
            schema: self.schema_version,
            membership: self.membership_version,
            metadata: self.metadata_version,
        }
    }

    pub(crate) fn visibility(&self) -> CatalogVisibility {
        self.visibility
    }

    pub(crate) fn semantic_ddl_digest(&self) -> [u8; 32] {
        self.semantic_ddl_digest
    }

    pub(crate) fn column_ids(&self) -> impl ExactSizeIterator<Item = u64> + '_ {
        self.columns.iter().map(|column| column.object_id)
    }

    pub(crate) fn secondary_index_ids(&self) -> impl Iterator<Item = u64> + '_ {
        self.secondary_indexes.iter().map(|index| index.object_id)
    }

    pub(crate) fn key(&self, codec: TableGroupKeyCodec) -> Result<Key> {
        codec.catalog_table_bundle_key(self.table_id)
    }

    pub(crate) fn into_public(mut self) -> Result<Self> {
        if self.visibility != CatalogVisibility::Staged {
            return Err(Error::NonCanonicalValue);
        }
        self.visibility = CatalogVisibility::Public;
        self.staged_operation_digest = None;
        self.validate()?;
        Ok(self)
    }

    pub(crate) fn template(&self) -> Result<&'static TableSchema> {
        supported_table_schema(&self.name).ok_or(Error::NonCanonicalValue)
    }
}

impl Debug for TableBundle {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("TableBundle(<redacted>)")
    }
}

impl CatalogRecord for TableBundle {
    const FORMAT_VERSION: u16 = CATALOG_FORMAT_VERSION;

    fn format_version(&self) -> u16 {
        self.format_version
    }

    fn validate(&self) -> Result<()> {
        if self.format_version != Self::FORMAT_VERSION {
            return Err(Error::CatalogVersionMismatch);
        }
        if self.table_id == 0
            || self.database_id == 0
            || self.partition_id != 0
            || !self.versions().is_positive()
        {
            return Err(Error::NonCanonicalValue);
        }
        match (self.visibility, self.staged_operation_digest) {
            (CatalogVisibility::Staged, Some(digest)) if digest != [0; 32] => {}
            (CatalogVisibility::Public, None) => {}
            _ => return Err(Error::NonCanonicalValue),
        }

        let template = self.template()?;
        if self.semantic_ddl_digest != template.ddl_digest()
            || self.columns.len() != template.columns.len()
            || self.secondary_indexes.len() != template.secondary_indexes.len()
            || self.columns.len() > TPCC_COLUMN_COUNT
        {
            return Err(Error::NonCanonicalValue);
        }

        let mut object_ids = BTreeSet::new();
        object_ids.insert(self.database_id);
        if !object_ids.insert(self.table_id) {
            return Err(Error::NonCanonicalValue);
        }
        for (offset, (column, expected)) in self.columns.iter().zip(template.columns).enumerate() {
            if column.object_id == 0
                || !object_ids.insert(column.object_id)
                || usize::from(column.ordinal) != offset + 1
                || column.name != expected.name
                || column.column_type != expected.sql_type.into()
                || column.nullable != expected.nullable
            {
                return Err(Error::NonCanonicalValue);
            }
        }

        let expected_primary = match template.primary_handle {
            PrimaryHandleTemplate::Clustered(ordinals) => PrimaryHandleRecord::Clustered {
                column_ids: ordinals
                    .iter()
                    .map(|ordinal| self.columns[usize::from(*ordinal) - 1].object_id)
                    .collect(),
            },
            PrimaryHandleTemplate::HiddenHistory {
                warehouse_column,
                district_column,
            } => PrimaryHandleRecord::HiddenHistory {
                warehouse_column_id: self.columns[usize::from(warehouse_column) - 1].object_id,
                district_column_id: self.columns[usize::from(district_column) - 1].object_id,
            },
        };
        if self.primary_handle != expected_primary {
            return Err(Error::NonCanonicalValue);
        }

        for (index, expected) in self
            .secondary_indexes
            .iter()
            .zip(template.secondary_indexes)
        {
            let expected_columns = expected
                .columns
                .iter()
                .map(|ordinal| self.columns[usize::from(*ordinal) - 1].object_id)
                .collect::<Vec<_>>();
            if index.object_id == 0
                || !object_ids.insert(index.object_id)
                || index.name != expected.name
                || index.column_ids != expected_columns
                || index.unique != expected.unique
            {
                return Err(Error::NonCanonicalValue);
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum DdlOperationState {
    Staged,
    Public,
    Aborted,
    NeedsRestartRecovery,
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DdlOperationRecord {
    format_version: u16,
    operation_token: [u8; 32],
    operation_digest: [u8; 32],
    semantic_ddl_digest: [u8; 32],
    database_id: u64,
    table_id: u64,
    column_ids: Vec<u64>,
    secondary_index_ids: Vec<u64>,
    base_schema_version: u64,
    target_schema_version: u64,
    base_metadata_version: u64,
    target_metadata_version: u64,
    base_membership_version: u64,
    target_membership_version: u64,
    state: DdlOperationState,
}

impl DdlOperationRecord {
    pub(crate) fn new_staged(
        operation_token: [u8; 32],
        semantic_ddl_digest: [u8; 32],
        database_id: u64,
        ids: &TableObjectIds,
        base: CatalogVersions,
        target: CatalogVersions,
    ) -> Result<Self> {
        let operation_digest = Sha256::digest(operation_token).into();
        let record = Self {
            format_version: CATALOG_FORMAT_VERSION,
            operation_token,
            operation_digest,
            semantic_ddl_digest,
            database_id,
            table_id: ids.table_id,
            column_ids: ids.column_ids.clone(),
            secondary_index_ids: ids.secondary_index_ids.clone(),
            base_schema_version: base.schema,
            target_schema_version: target.schema,
            base_metadata_version: base.metadata,
            target_metadata_version: target.metadata,
            base_membership_version: base.membership,
            target_membership_version: target.membership,
            state: DdlOperationState::Staged,
        };
        record.validate()?;
        Ok(record)
    }

    pub(crate) fn operation_digest(&self) -> [u8; 32] {
        self.operation_digest
    }

    pub(crate) fn operation_token(&self) -> &[u8; 32] {
        &self.operation_token
    }

    pub(crate) fn state(&self) -> DdlOperationState {
        self.state
    }

    pub(crate) fn base_versions(&self) -> CatalogVersions {
        CatalogVersions {
            schema: self.base_schema_version,
            membership: self.base_membership_version,
            metadata: self.base_metadata_version,
        }
    }

    pub(crate) fn target_versions(&self) -> CatalogVersions {
        CatalogVersions {
            schema: self.target_schema_version,
            membership: self.target_membership_version,
            metadata: self.target_metadata_version,
        }
    }

    pub(crate) fn key(&self, codec: TableGroupKeyCodec) -> Result<Key> {
        codec.catalog_ddl_operation_key(&self.operation_digest)
    }

    pub(crate) fn into_state(mut self, state: DdlOperationState) -> Result<Self> {
        if self.state != DdlOperationState::Staged
            || !matches!(
                state,
                DdlOperationState::Public
                    | DdlOperationState::Aborted
                    | DdlOperationState::NeedsRestartRecovery
            )
        {
            return Err(Error::NonCanonicalValue);
        }
        self.state = state;
        self.validate()?;
        Ok(self)
    }

    fn table_template(&self) -> Result<&'static TableSchema> {
        supported_table_schemas()
            .find(|template| template.ddl_digest() == self.semantic_ddl_digest)
            .ok_or(Error::NonCanonicalValue)
    }

    fn matches_bundle(&self, bundle: &TableBundle) -> bool {
        self.database_id == bundle.database_id
            && self.table_id == bundle.table_id
            && self.semantic_ddl_digest == bundle.semantic_ddl_digest
            && self.target_versions() == bundle.versions()
            && self.column_ids
                == bundle
                    .columns
                    .iter()
                    .map(|column| column.object_id)
                    .collect::<Vec<_>>()
            && self.secondary_index_ids
                == bundle
                    .secondary_indexes
                    .iter()
                    .map(|index| index.object_id)
                    .collect::<Vec<_>>()
    }
}

impl Debug for DdlOperationRecord {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("DdlOperationRecord(<redacted>)")
    }
}

impl CatalogRecord for DdlOperationRecord {
    const FORMAT_VERSION: u16 = CATALOG_FORMAT_VERSION;

    fn format_version(&self) -> u16 {
        self.format_version
    }

    fn validate(&self) -> Result<()> {
        if self.format_version != Self::FORMAT_VERSION {
            return Err(Error::CatalogVersionMismatch);
        }
        if self.operation_token == [0; 32]
            || self.operation_digest != Sha256::digest(self.operation_token).as_slice()
            || self.database_id == 0
            || self.table_id == 0
            || self.base_versions().checked_table_transition_target()
                != Some(self.target_versions())
        {
            return Err(Error::NonCanonicalValue);
        }
        let template = self.table_template()?;
        if self.column_ids.len() != template.columns.len()
            || self.secondary_index_ids.len() != template.secondary_indexes.len()
        {
            return Err(Error::NonCanonicalValue);
        }
        let mut ids = BTreeSet::new();
        ids.insert(self.database_id);
        if !ids.insert(self.table_id)
            || self
                .column_ids
                .iter()
                .chain(&self.secondary_index_ids)
                .any(|id| *id == 0 || !ids.insert(*id))
        {
            return Err(Error::NonCanonicalValue);
        }
        Ok(())
    }
}

pub(crate) fn public_manifest_digest(
    database: &DatabaseDescriptor,
    tables: &[TableBundle],
) -> Result<[u8; 32]> {
    database.validate()?;
    if tables.len() > MAX_SUPPORTED_TABLE_COUNT
        || !tables
            .windows(2)
            .all(|pair| pair[0].table_id < pair[1].table_id)
        || tables
            .iter()
            .any(|table| table.visibility != CatalogVisibility::Public)
    {
        return Err(Error::NonCanonicalValue);
    }

    let database_record = encode_catalog_record(database)?;
    let table_records = tables
        .iter()
        .map(|table| {
            table.validate()?;
            encode_catalog_record(table)
        })
        .collect::<Result<Vec<_>>>()?;
    public_catalog_manifest_digest(&database_record, &table_records)
}

pub(crate) fn validate_catalog_input_limits(records: &[&[u8]]) -> Result<()> {
    if records.len() > MAX_CATALOG_RECORDS {
        return Err(Error::ValueTooLong);
    }
    let total = records.iter().try_fold(0_usize, |total, record| {
        total.checked_add(record.len()).ok_or(Error::ValueTooLong)
    })?;
    if total > MAX_CATALOG_TOTAL_BYTES {
        return Err(Error::ValueTooLong);
    }
    Ok(())
}

pub(crate) fn validate_catalog_state(
    root: &CatalogRoot,
    database: &DatabaseDescriptor,
    tables: &[TableBundle],
    operation: Option<&DdlOperationRecord>,
) -> Result<()> {
    root.validate()?;
    database.validate()?;
    if database.schema_version > root.schema_version
        || tables.len() > MAX_SUPPORTED_TABLE_COUNT + 1
        || !tables
            .windows(2)
            .all(|pair| pair[0].table_id < pair[1].table_id)
    {
        return Err(Error::NonCanonicalValue);
    }

    let mut all_ids = BTreeSet::new();
    all_ids.insert(database.object_id);
    let mut names = BTreeSet::new();
    let mut public_tables = Vec::new();
    let mut staged = Vec::new();
    for table in tables {
        table.validate()?;
        if table.database_id != database.object_id
            || table.template()?.database_name != database.name
            || !all_ids.insert(table.table_id)
            || !names.insert(table.name.as_str())
        {
            return Err(Error::NonCanonicalValue);
        }
        for column in &table.columns {
            if !all_ids.insert(column.object_id) {
                return Err(Error::NonCanonicalValue);
            }
        }
        for index in &table.secondary_indexes {
            if !all_ids.insert(index.object_id) {
                return Err(Error::NonCanonicalValue);
            }
        }
        match table.visibility {
            CatalogVisibility::Public => {
                if !table.versions().at_or_before(root.versions()) {
                    return Err(Error::NonCanonicalValue);
                }
                public_tables.push(table.clone());
            }
            CatalogVisibility::Staged => staged.push(table),
        }
    }

    let actual_counts = CatalogCounts {
        databases: 1,
        tables: u16::try_from(public_tables.len()).map_err(|_| Error::EncodedLengthOverflow)?,
        secondary_indexes: u16::try_from(
            public_tables
                .iter()
                .map(|table| table.secondary_indexes.len())
                .sum::<usize>(),
        )
        .map_err(|_| Error::EncodedLengthOverflow)?,
    };
    if root.counts() != actual_counts
        || root.public_manifest != public_manifest_digest(database, &public_tables)?
    {
        return Err(Error::NonCanonicalValue);
    }

    match operation {
        None if staged.is_empty() => {}
        None => return Err(Error::NonCanonicalValue),
        Some(operation) => {
            operation.validate()?;
            if operation.database_id != database.object_id {
                return Err(Error::NonCanonicalValue);
            }
            let versions_match = match operation.state {
                DdlOperationState::Staged | DdlOperationState::Aborted => {
                    operation.base_versions() == root.versions()
                }
                DdlOperationState::Public => operation.target_versions() == root.versions(),
                DdlOperationState::NeedsRestartRecovery => {
                    operation.base_versions() == root.versions()
                        || operation.target_versions() == root.versions()
                }
            };
            if !versions_match {
                return Err(Error::NonCanonicalValue);
            }
            let matching_public = public_tables
                .iter()
                .filter(|table| operation.matches_bundle(table))
                .count();
            let matching_staged = staged
                .iter()
                .filter(|table| {
                    operation.matches_bundle(table)
                        && table.staged_operation_digest == Some(operation.operation_digest)
                })
                .count();
            match operation.state {
                DdlOperationState::Staged if matching_staged == 1 && staged.len() == 1 => {}
                DdlOperationState::Public if matching_public == 1 && staged.is_empty() => {}
                DdlOperationState::Aborted if matching_public == 0 && staged.is_empty() => {}
                DdlOperationState::NeedsRestartRecovery
                    if matching_public + matching_staged <= 1 && staged.len() <= 1 => {}
                _ => return Err(Error::NonCanonicalValue),
            }
        }
    }

    let mut encoded = Vec::with_capacity(3 + tables.len());
    encoded.push(encode_catalog_record(root)?);
    encoded.push(encode_catalog_record(database)?);
    for table in tables {
        encoded.push(encode_catalog_record(table)?);
    }
    if let Some(operation) = operation {
        encoded.push(encode_catalog_record(operation)?);
    }
    validate_catalog_input_limits(&encoded.iter().map(Vec::as_slice).collect::<Vec<_>>())
}

fn supported_table_schemas() -> impl Iterator<Item = &'static TableSchema> {
    TPCC_TABLES.iter().chain(SYSBENCH_TABLES.iter())
}

fn supported_table_schema(name: &str) -> Option<&'static TableSchema> {
    supported_table_schemas().find(|template| template.name == name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::table_group_codec::{CatalogKey, KeyOwnerKind, decode_catalog_record};

    fn object_ids(template: TableSchema, first: u64) -> TableObjectIds {
        let table_id = first;
        let column_start = first + 1;
        let column_end = column_start + template.columns.len() as u64;
        let index_end = column_end + template.secondary_indexes.len() as u64;
        TableObjectIds {
            table_id,
            column_ids: (column_start..column_end).collect(),
            secondary_index_ids: (column_end..index_end).collect(),
        }
    }

    #[test]
    fn sysbench_catalog_is_valid_but_mixed_workload_catalog_is_rejected() {
        let versions = CatalogVersions {
            schema: 1,
            membership: 1,
            metadata: 1,
        };
        let database =
            DatabaseDescriptor::new_named(1, versions.schema, SYSBENCH_DATABASE_NAME).unwrap();
        let sysbench = TableBundle::from_template(
            &SYSBENCH_TABLES[0],
            database.object_id(),
            object_ids(SYSBENCH_TABLES[0], 2),
            versions,
            TableVisibility::Public,
        )
        .unwrap();
        let tables = [sysbench];
        let root = CatalogRoot::new(
            versions,
            CatalogCounts {
                databases: 1,
                tables: 1,
                secondary_indexes: 1,
            },
            public_manifest_digest(&database, &tables).unwrap(),
        )
        .unwrap();
        validate_catalog_state(&root, &database, &tables, None).unwrap();

        let tpcc = TableBundle::from_template(
            &TPCC_TABLES[0],
            database.object_id(),
            object_ids(TPCC_TABLES[0], 20),
            versions,
            TableVisibility::Public,
        )
        .unwrap();
        assert_eq!(
            validate_catalog_state(&root, &database, &[tpcc], None),
            Err(Error::NonCanonicalValue)
        );
    }

    fn public_bundle(
        name: &str,
        database_id: u64,
        first_id: u64,
        versions: CatalogVersions,
    ) -> TableBundle {
        let template = *TPCC_TABLES
            .iter()
            .find(|template| template.name == name)
            .unwrap();
        TableBundle::from_template(
            TPCC_TABLES
                .iter()
                .find(|candidate| candidate.name == name)
                .unwrap(),
            database_id,
            object_ids(template, first_id),
            versions,
            TableVisibility::Public,
        )
        .unwrap()
    }

    #[test]
    fn four_catalog_records_round_trip_canonically_and_redact_debug() {
        let database = DatabaseDescriptor::new(1, 1).unwrap();
        let base = CatalogVersions {
            schema: 1,
            membership: 1,
            metadata: 1,
        };
        let target = base.checked_table_transition_target().unwrap();
        let template = &TPCC_TABLES[0];
        let ids = object_ids(*template, 2);
        let token = [7; 32];
        let operation = DdlOperationRecord::new_staged(
            token,
            template.ddl_digest(),
            database.object_id,
            &ids,
            base,
            target,
        )
        .unwrap();
        let staged = TableBundle::from_template(
            template,
            database.object_id,
            ids,
            target,
            TableVisibility::Staged {
                operation_digest: operation.operation_digest,
            },
        )
        .unwrap();
        let manifest = public_manifest_digest(&database, &[]).unwrap();
        let root = CatalogRoot::new(
            base,
            CatalogCounts {
                databases: 1,
                tables: 0,
                secondary_indexes: 0,
            },
            manifest,
        )
        .unwrap();

        for diagnostic in [
            format!("{root:?}"),
            format!("{database:?}"),
            format!("{staged:?}"),
            format!("{operation:?}"),
        ] {
            for forbidden in ["tpcc", "warehouse", "object_id", "operation_token", "7"] {
                assert!(!diagnostic.contains(forbidden));
            }
        }

        let root_encoded = encode_catalog_record(&root).unwrap();
        let database_encoded = encode_catalog_record(&database).unwrap();
        let table_encoded = encode_catalog_record(&staged).unwrap();
        let operation_encoded = encode_catalog_record(&operation).unwrap();
        assert!(decode_catalog_record::<CatalogRoot>(&root_encoded).unwrap() == root);
        assert!(
            decode_catalog_record::<DatabaseDescriptor>(&database_encoded).unwrap() == database
        );
        assert!(decode_catalog_record::<TableBundle>(&table_encoded).unwrap() == staged);
        assert!(
            decode_catalog_record::<DdlOperationRecord>(&operation_encoded).unwrap() == operation
        );
        validate_catalog_state(&root, &database, &[staged], Some(&operation)).unwrap();
    }

    #[test]
    fn catalog_keys_are_constructed_and_owned_only_by_the_shared_codec() {
        let codec = TableGroupKeyCodec::new(7, 9).unwrap();
        let database = DatabaseDescriptor::new(1, 1).unwrap();
        let versions = CatalogVersions {
            schema: 2,
            membership: 2,
            metadata: 2,
        };
        let table = public_bundle("warehouse", 1, 2, versions);
        let ids = object_ids(TPCC_TABLES[1], 20);
        let operation = DdlOperationRecord::new_staged(
            [3; 32],
            TPCC_TABLES[1].ddl_digest(),
            1,
            &ids,
            versions,
            versions.checked_table_transition_target().unwrap(),
        )
        .unwrap();
        let root = CatalogRoot::new(
            versions,
            CatalogCounts {
                databases: 1,
                tables: 1,
                secondary_indexes: 0,
            },
            public_manifest_digest(&database, std::slice::from_ref(&table)).unwrap(),
        )
        .unwrap();

        for (key, expected) in [
            (root.key(codec).unwrap(), CatalogKey::Root),
            (
                database.key(codec).unwrap(),
                CatalogKey::Database { object_id: 1 },
            ),
            (
                table.key(codec).unwrap(),
                CatalogKey::TableBundle { table_id: 2 },
            ),
            (
                operation.key(codec).unwrap(),
                CatalogKey::DdlOperation {
                    operation_digest: operation.operation_digest,
                },
            ),
        ] {
            let owner = codec.decode_owner(&key).unwrap();
            assert_eq!(owner.kind(), &KeyOwnerKind::Catalog(expected),);
        }
    }

    #[test]
    fn public_manifest_is_sorted_deterministic_and_excludes_staged_state() {
        let database = DatabaseDescriptor::new(1, 1).unwrap();
        let versions = CatalogVersions {
            schema: 3,
            membership: 3,
            metadata: 3,
        };
        let warehouse = public_bundle("warehouse", 1, 2, versions);
        let district = public_bundle("district", 1, 20, versions);
        let tables = [warehouse.clone(), district.clone()];
        let first = public_manifest_digest(&database, &tables).unwrap();
        let second = public_manifest_digest(&database, &tables).unwrap();
        assert_eq!(first, second);
        assert_eq!(
            public_manifest_digest(&database, &[district, warehouse]),
            Err(Error::NonCanonicalValue)
        );

        let staged = TableBundle::from_template(
            &TPCC_TABLES[2],
            1,
            object_ids(TPCC_TABLES[2], 100),
            versions.checked_table_transition_target().unwrap(),
            TableVisibility::Staged {
                operation_digest: [4; 32],
            },
        )
        .unwrap();
        assert_eq!(
            public_manifest_digest(&database, &[staged]),
            Err(Error::NonCanonicalValue)
        );
    }

    #[test]
    fn catalog_state_validates_counts_manifest_versions_and_global_ids() {
        let database = DatabaseDescriptor::new(1, 1).unwrap();
        let versions = CatalogVersions {
            schema: 3,
            membership: 3,
            metadata: 3,
        };
        let warehouse = public_bundle("warehouse", 1, 2, versions);
        let district = public_bundle("district", 1, 20, versions);
        let tables = [warehouse, district];
        let root = CatalogRoot::new(
            versions,
            CatalogCounts {
                databases: 1,
                tables: 2,
                secondary_indexes: 0,
            },
            public_manifest_digest(&database, &tables).unwrap(),
        )
        .unwrap();
        validate_catalog_state(&root, &database, &tables, None).unwrap();

        let mut wrong_counts = root.clone();
        wrong_counts.table_count = 1;
        assert_eq!(
            validate_catalog_state(&wrong_counts, &database, &tables, None),
            Err(Error::NonCanonicalValue)
        );

        let mut wrong_manifest = root.clone();
        wrong_manifest.public_manifest = [9; 32];
        assert_eq!(
            validate_catalog_state(&wrong_manifest, &database, &tables, None),
            Err(Error::NonCanonicalValue)
        );

        let mut duplicate_id = tables[1].clone();
        duplicate_id.columns[0].object_id = tables[0].columns[0].object_id;
        assert_eq!(
            validate_catalog_state(&root, &database, &[tables[0].clone(), duplicate_id], None),
            Err(Error::NonCanonicalValue)
        );
    }

    #[test]
    fn staged_operation_requires_exact_bundle_token_versions_and_ids() {
        let database = DatabaseDescriptor::new(1, 1).unwrap();
        let base = CatalogVersions {
            schema: 1,
            membership: 1,
            metadata: 1,
        };
        let target = base.checked_table_transition_target().unwrap();
        let ids = object_ids(TPCC_TABLES[0], 2);
        let operation = DdlOperationRecord::new_staged(
            [8; 32],
            TPCC_TABLES[0].ddl_digest(),
            1,
            &ids,
            base,
            target,
        )
        .unwrap();
        let staged = TableBundle::from_template(
            &TPCC_TABLES[0],
            1,
            ids,
            target,
            TableVisibility::Staged {
                operation_digest: operation.operation_digest,
            },
        )
        .unwrap();
        let root = CatalogRoot::new(
            base,
            CatalogCounts {
                databases: 1,
                tables: 0,
                secondary_indexes: 0,
            },
            public_manifest_digest(&database, &[]).unwrap(),
        )
        .unwrap();
        validate_catalog_state(
            &root,
            &database,
            std::slice::from_ref(&staged),
            Some(&operation),
        )
        .unwrap();

        let mut wrong_token = staged.clone();
        wrong_token.staged_operation_digest = Some([9; 32]);
        assert_eq!(
            validate_catalog_state(&root, &database, &[wrong_token], Some(&operation)),
            Err(Error::NonCanonicalValue)
        );

        let mut wrong_ids = operation.clone();
        wrong_ids.column_ids.swap(0, 1);
        assert_eq!(
            validate_catalog_state(&root, &database, &[staged], Some(&wrong_ids)),
            Err(Error::NonCanonicalValue)
        );
    }

    #[test]
    fn strict_decode_rejects_unknown_fields_noncanonical_json_and_corruption() {
        let database = DatabaseDescriptor::new(1, 1).unwrap();
        let encoded = encode_catalog_record(&database).unwrap();
        let mut value: serde_json::Value = serde_json::from_slice(&encoded).unwrap();
        value
            .as_object_mut()
            .unwrap()
            .insert("unknown".to_owned(), serde_json::json!(1));
        let unknown = serde_json::to_vec(&value).unwrap();
        assert_eq!(
            decode_catalog_record::<DatabaseDescriptor>(&unknown),
            Err(Error::CatalogJson)
        );

        let noncanonical = br#"{"visibility":"public","schema_version":1,"object_id":1,"name":"tpcc","format_version":1}"#;
        assert_eq!(
            decode_catalog_record::<DatabaseDescriptor>(noncanonical),
            Err(Error::NonCanonicalValue)
        );

        let mut table = public_bundle(
            "customer",
            1,
            2,
            CatalogVersions {
                schema: 2,
                membership: 2,
                metadata: 2,
            },
        );
        table.columns[0].ordinal = 2;
        assert_eq!(encode_catalog_record(&table), Err(Error::NonCanonicalValue));
        table.columns[0].ordinal = 1;
        table.semantic_ddl_digest = [0; 32];
        assert_eq!(encode_catalog_record(&table), Err(Error::NonCanonicalValue));
    }

    #[test]
    fn catalog_resource_limits_reject_count_total_and_arithmetic_overflow() {
        let byte = [0_u8];
        let records = vec![byte.as_slice(); MAX_CATALOG_RECORDS];
        validate_catalog_input_limits(&records).unwrap();

        let too_many = vec![byte.as_slice(); MAX_CATALOG_RECORDS + 1];
        assert_eq!(
            validate_catalog_input_limits(&too_many),
            Err(Error::ValueTooLong)
        );

        let oversized = vec![0_u8; MAX_CATALOG_TOTAL_BYTES + 1];
        assert_eq!(
            validate_catalog_input_limits(&[oversized.as_slice()]),
            Err(Error::ValueTooLong)
        );
    }

    #[test]
    fn record_invariants_reject_zero_duplicate_and_invalid_transition_ids() {
        assert_eq!(DatabaseDescriptor::new(0, 1), Err(Error::NonCanonicalValue));
        assert_eq!(DatabaseDescriptor::new(1, 0), Err(Error::NonCanonicalValue));
        assert_eq!(
            CatalogRoot::new(
                CatalogVersions {
                    schema: 1,
                    membership: 1,
                    metadata: 1,
                },
                CatalogCounts {
                    databases: 2,
                    tables: 0,
                    secondary_indexes: 0,
                },
                [1; 32],
            ),
            Err(Error::NonCanonicalValue)
        );

        let template = TPCC_TABLES[0];
        let mut duplicate = object_ids(template, 2);
        duplicate.column_ids[1] = duplicate.column_ids[0];
        assert_eq!(
            TableBundle::from_template(
                &TPCC_TABLES[0],
                1,
                duplicate,
                CatalogVersions {
                    schema: 2,
                    membership: 2,
                    metadata: 2,
                },
                TableVisibility::Public,
            ),
            Err(Error::NonCanonicalValue)
        );

        let ids = object_ids(template, 2);
        let base = CatalogVersions {
            schema: 1,
            membership: 1,
            metadata: 1,
        };
        assert_eq!(
            DdlOperationRecord::new_staged([0; 32], template.ddl_digest(), 1, &ids, base, base,),
            Err(Error::NonCanonicalValue)
        );
    }

    #[test]
    fn table_transition_target_separates_prepared_and_active_metadata_versions() {
        let base = CatalogVersions {
            schema: 7,
            membership: 11,
            metadata: 13,
        };
        assert_eq!(
            base.checked_table_transition_target(),
            Some(CatalogVersions {
                schema: 8,
                membership: 12,
                metadata: 15,
            })
        );
        assert_eq!(
            CatalogVersions {
                schema: u64::MAX,
                membership: 1,
                metadata: 1,
            }
            .checked_table_transition_target(),
            None
        );
        assert_eq!(
            CatalogVersions {
                schema: 1,
                membership: u64::MAX,
                metadata: 1,
            }
            .checked_table_transition_target(),
            None
        );
        assert_eq!(
            CatalogVersions {
                schema: 1,
                membership: 1,
                metadata: u64::MAX - 1,
            }
            .checked_table_transition_target(),
            None
        );
    }
}
