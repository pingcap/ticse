// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use ::schema::schema::{ColumnInfo, TableInfo, convert_column_infos_to_tipb};
use arrow_schema::SchemaRef as ArrowSchemaRef;
use iceberg::{
    TableCreation,
    arrow::schema_to_arrow_schema,
    spec::{
        NestedField as IcebergSpecNestedField, Schema as IcebergSpecSchema,
        TableMetadata as IcebergSpecTableMetadata,
        TableMetadataBuilder as IcebergSpecTableMetadataBuilder,
    },
};

use crate::{
    ErrorKind, ResolvedExportTable, Result, ResultContext,
    type_codec::{arrow::ArrowColumnCodec, tidb_to_iceberg},
};

const UNSPECIFIED_INDEX_COLUMN_LENGTH: isize = -1;

/// Immutable table-level schema authority for one packed-to-Iceberg export.
///
/// The object is built once from a resolved TiDB table. It keeps all schema
/// representations used by scan, Iceberg metadata, Arrow batch construction,
/// and Parquet writing so data batches only carry values plus an `Arc` back to
/// this schema.
#[derive(Debug)]
pub(crate) struct PackedExportTableSchema {
    table_id: i64,
    database_name: String,
    table_name: String,
    columns: Box<[PackedExportColumnSchema]>,
    primary_column_ids: Vec<i64>,
    primary_prefix_column_ids: Vec<i64>,
    iceberg_schema: IcebergSpecSchema,
    arrow_schema: ArrowSchemaRef,
    arrow_codecs: Box<[ArrowColumnCodec]>,
}

#[derive(Debug)]
struct PackedExportColumnSchema {
    name: String,
    tipb_column: tipb::ColumnInfo,
}

impl PackedExportTableSchema {
    pub(crate) fn new(table: &ResolvedExportTable) -> Result<Self> {
        let all_columns = table.table_info.cols.clone().ok_or_else(|| {
            ErrorKind::RawMessage(
                format_args!("table {} has no column metadata", table.table_info.name.o)
                    .to_string(),
            )
        })?;
        let mut visible_columns = all_columns.clone();
        visible_columns.retain(|column| !column.hidden);
        visible_columns.sort_by_key(|column| column.offset);
        let selected_columns = table
            .column_filter
            .apply_to_visible_columns(&table.table_info, visible_columns)?;
        let tipb_columns =
            convert_column_infos_to_tipb(&selected_columns, table.table_info.pk_is_handle)
                .map_err(|err| {
                    ErrorKind::RawMessage(
                        format_args!(
                            "failed to convert table {} columns to tipb: {err}",
                            table.table_info.name.o
                        )
                        .to_string(),
                    )
                })?;
        let columns = selected_columns
            .into_iter()
            .zip(tipb_columns)
            .map(|(column, tipb_column)| PackedExportColumnSchema {
                name: column.name.o,
                tipb_column,
            })
            .collect::<Vec<_>>()
            .into_boxed_slice();
        let (primary_column_ids, primary_prefix_column_ids) = if table.table_info.is_common_handle {
            let primary_columns = table.table_info.primary_index_column_refs(&all_columns)?;
            (
                primary_columns
                    .iter()
                    .map(|column| column.id)
                    .collect::<Vec<_>>(),
                primary_columns
                    .iter()
                    .filter_map(|column| column.is_prefix.then_some(column.id))
                    .collect::<Vec<_>>(),
            )
        } else {
            (Vec::new(), Vec::new())
        };

        let iceberg_fields = columns
            .iter()
            .enumerate()
            .map(|(field_idx, column)| fresh_iceberg_field(field_idx, column))
            .collect::<Result<Vec<_>>>()?
            .into_boxed_slice();
        let iceberg_schema = iceberg_schema_from_fields(&iceberg_fields)?;
        let arrow_schema = Arc::new(
            schema_to_arrow_schema(&iceberg_schema)
                .with_context("failed to convert packed export Iceberg schema to Arrow schema")?,
        );
        let arrow_codecs = arrow_schema
            .fields()
            .iter()
            .map(|field| ArrowColumnCodec::from_arrow_field(field))
            .collect::<Result<Vec<_>>>()?
            .into_boxed_slice();

        Ok(Self {
            table_id: table.table_info.id,
            database_name: table.database_name.clone(),
            table_name: table.table_info.name.o.clone(),
            columns,
            primary_column_ids,
            primary_prefix_column_ids,
            iceberg_schema,
            arrow_schema,
            arrow_codecs,
        })
    }

    pub(crate) fn table_id(&self) -> i64 {
        self.table_id
    }

    pub(crate) fn database_name(&self) -> &str {
        &self.database_name
    }

    pub(crate) fn table_name(&self) -> &str {
        &self.table_name
    }

    pub(crate) fn arrow_schema(&self) -> ArrowSchemaRef {
        self.arrow_schema.clone()
    }

    pub(crate) fn arrow_codecs(&self) -> &[ArrowColumnCodec] {
        &self.arrow_codecs
    }

    pub(crate) fn column_name(&self, index: usize) -> &str {
        &self.columns[index].name
    }

    pub(crate) fn tipb_columns(&self) -> impl Iterator<Item = &tipb::ColumnInfo> {
        self.columns.iter().map(|column| &column.tipb_column)
    }

    pub(crate) fn tipb_column(&self, index: usize) -> &tipb::ColumnInfo {
        &self.columns[index].tipb_column
    }

    pub(crate) fn primary_column_ids(&self) -> &[i64] {
        &self.primary_column_ids
    }

    pub(crate) fn primary_prefix_column_ids(&self) -> &[i64] {
        &self.primary_prefix_column_ids
    }

    pub(crate) fn to_iceberg_table_creation(
        &self,
        table_location: impl Into<String>,
    ) -> Result<TableCreation> {
        let table_location = table_location.into();
        if table_location.is_empty() {
            return Err(ErrorKind::EmptyIcebergValue {
                name: "iceberg table location",
            }
            .into());
        }

        Ok(TableCreation::builder()
            .name(self.table_name.clone())
            .location(table_location)
            .schema(self.iceberg_schema.clone())
            .build())
    }

    pub(crate) fn build_table_metadata(
        &self,
        table_location: impl Into<String>,
    ) -> Result<IcebergSpecTableMetadata> {
        let table_creation = self.to_iceberg_table_creation(table_location.into())?;
        let builder = IcebergSpecTableMetadataBuilder::from_table_creation(table_creation)
            .with_context(format_args!(
                "failed to start iceberg table metadata builder for {}.{}",
                self.database_name, self.table_name
            ))?;

        builder
            .build()
            .map(|result| result.metadata)
            .with_context(format_args!(
                "failed to build iceberg table metadata for {}.{}",
                self.database_name, self.table_name
            ))
    }
}

fn fresh_iceberg_field(
    field_idx: usize,
    column: &PackedExportColumnSchema,
) -> Result<IcebergSpecNestedField> {
    let field_id = i32::try_from(field_idx + 1).with_context(format_args!(
        "too many iceberg fields to assign fresh id for column {}",
        column.name
    ))?;
    tidb_to_iceberg::iceberg_field(field_id, &column.name, &column.tipb_column)
}

fn iceberg_schema_from_fields(fields: &[IcebergSpecNestedField]) -> Result<IcebergSpecSchema> {
    let fields = fields.iter().cloned().map(Arc::new).collect::<Vec<_>>();
    IcebergSpecSchema::builder()
        .with_fields(fields)
        .build()
        .with_context("failed to build packed export Iceberg schema")
}

struct PrimaryIndexColumnRef {
    id: i64,
    is_prefix: bool,
}

trait TableInfoExportExt {
    fn primary_index_column_refs(
        &self,
        columns: &[ColumnInfo],
    ) -> Result<Vec<PrimaryIndexColumnRef>>;
}

impl TableInfoExportExt for TableInfo {
    fn primary_index_column_refs(
        &self,
        columns: &[ColumnInfo],
    ) -> Result<Vec<PrimaryIndexColumnRef>> {
        let primary = self
            .index_info
            .as_ref()
            .and_then(|indexes| indexes.iter().find(|idx| idx.is_primary))
            .ok_or_else(|| {
                ErrorKind::RawMessage(
                    format_args!(
                        "table {} is common handle but has no primary index",
                        self.name.o
                    )
                    .to_string(),
                )
            })?;

        primary
            .idx_cols
            .iter()
            .map(|idx_col| {
                let offset = usize::try_from(idx_col.offset).map_err(|_| {
                    ErrorKind::RawMessage(
                        format_args!("invalid primary index offset {}", idx_col.offset).to_string(),
                    )
                })?;
                let id = columns.get(offset).map(|column| column.id).ok_or_else(|| {
                    ErrorKind::RawMessage(
                        format_args!("primary index offset {} out of range", offset).to_string(),
                    )
                })?;
                Ok(PrimaryIndexColumnRef {
                    id,
                    is_prefix: idx_col.length != UNSPECIFIED_INDEX_COLUMN_LENGTH,
                })
            })
            .collect()
    }
}
