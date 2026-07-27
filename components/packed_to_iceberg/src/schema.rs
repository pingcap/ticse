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
use tidb_query_datatype::{FieldTypeAccessor, FieldTypeFlag};

use crate::{
    ErrorKind, ResolvedExportTable, Result, ResultContext,
    type_codec::{arrow::ArrowColumnCodec, tidb_to_iceberg},
};

const UNSPECIFIED_INDEX_COLUMN_LENGTH: isize = -1;

/// Immutable table-level schema authority for one packed-to-Iceberg export.
///
/// The object is built once from a resolved TiDB table and owns every schema
/// representation needed by scan, projection, Iceberg metadata, Arrow batches,
/// and Parquet writing.
#[derive(Debug)]
pub(crate) struct Schemas {
    database_name: String,
    /// Original TiDB table metadata. Keep this intact as the source of table
    /// identity and full scan shape.
    table_info: TableInfo,
    /// Full visible TiPB columns passed to coprocessor TableScan.
    ///
    /// Export column filtering must not trim this list; filtering is applied by
    /// the coprocessor Projection executor.
    scan_columns: Box<[PackedExportColumnSchema]>,
    /// Projected columns exported to Iceberg/Arrow/Parquet.
    export_columns: Box<[PackedExportColumnSchema]>,
    /// Offsets from `export_columns` back into `scan_columns`, used to build
    /// the projection expressions above the full TableScan output.
    export_column_scan_offsets: Box<[usize]>,
    primary_column_ids: Vec<i64>,
    primary_prefix_column_ids: Vec<i64>,
    /// Iceberg schema for the projected export columns, not the full scan set.
    iceberg_schema: IcebergSpecSchema,
    /// Arrow schema for the projected export columns, not the full scan set.
    arrow_schema: ArrowSchemaRef,
    arrow_codecs: Box<[ArrowColumnCodec]>,
}

#[derive(Debug)]
struct PackedExportColumnSchema {
    name: String,
    tipb_column: tipb::ColumnInfo,
}

impl Schemas {
    pub(crate) fn new(table: &ResolvedExportTable) -> Result<Self> {
        let table_info = table.table_info.clone();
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
            .apply_to_visible_columns(&table.table_info, visible_columns.clone())?;
        let export_column_scan_offsets = selected_columns
            .iter()
            .map(|selected| {
                visible_columns
                    .iter()
                    .position(|column| column.id == selected.id)
                    .expect("selected columns are derived from visible columns")
            })
            .collect::<Vec<_>>()
            .into_boxed_slice();
        let scan_columns = packed_export_column_schemas(
            &table_info.name.o,
            visible_columns,
            table_info.pk_is_handle,
            "scan",
        )?;
        let export_columns = packed_export_column_schemas(
            &table_info.name.o,
            selected_columns,
            table_info.pk_is_handle,
            "export",
        )?;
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

        let iceberg_fields = export_columns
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
            database_name: table.database_name.clone(),
            table_info,
            scan_columns,
            export_columns,
            export_column_scan_offsets,
            primary_column_ids,
            primary_prefix_column_ids,
            iceberg_schema,
            arrow_schema,
            arrow_codecs,
        })
    }

    pub(crate) fn table_id(&self) -> i64 {
        self.table_info.id
    }

    pub(crate) fn database_name(&self) -> &str {
        &self.database_name
    }

    pub(crate) fn table_name(&self) -> &str {
        &self.table_info.name.o
    }

    pub(crate) fn arrow_schema(&self) -> ArrowSchemaRef {
        self.arrow_schema.clone()
    }

    pub(crate) fn arrow_codecs(&self) -> &[ArrowColumnCodec] {
        &self.arrow_codecs
    }

    pub(crate) fn validate_cop_output_schema(
        &self,
        output_schema: &[tipb::FieldType],
    ) -> Result<()> {
        if output_schema.len() != self.export_columns.len() {
            return Err(ErrorKind::RawMessage(
                format_args!(
                    "coprocessor output schema has {} columns but packed export for {}.{} expects {}",
                    output_schema.len(),
                    self.database_name(),
                    self.table_name(),
                    self.export_columns.len(),
                )
                .to_string(),
            )
            .into());
        }

        for (index, (actual, expected)) in output_schema
            .iter()
            .zip(self.export_columns.iter())
            .enumerate()
        {
            let actual_type = tidb_to_iceberg::iceberg_primitive_type(&expected.name, actual)?;
            let expected_type =
                tidb_to_iceberg::iceberg_primitive_type(&expected.name, &expected.tipb_column)?;
            let actual_required = actual.flag().contains(FieldTypeFlag::NOT_NULL);
            let expected_required = expected
                .tipb_column
                .flag()
                .contains(FieldTypeFlag::NOT_NULL);
            if actual_type != expected_type || actual_required != expected_required {
                return Err(ErrorKind::RawMessage(
                    format_args!(
                        "coprocessor output column {} at index {index} has type {actual_type:?} and required={actual_required}, expected {expected_type:?} and required={expected_required}",
                        expected.name,
                    )
                    .to_string(),
                )
                .into());
            }
        }
        Ok(())
    }

    pub(crate) fn column_name(&self, index: usize) -> &str {
        &self.export_columns[index].name
    }

    pub(crate) fn tipb_scan_columns(&self) -> impl Iterator<Item = &tipb::ColumnInfo> {
        self.scan_columns.iter().map(|column| &column.tipb_column)
    }

    pub(crate) fn export_column_scan_offsets(&self) -> &[usize] {
        &self.export_column_scan_offsets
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
            .name(self.table_info.name.o.clone())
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
                self.database_name,
                self.table_name()
            ))?;

        builder
            .build()
            .map(|result| result.metadata)
            .with_context(format_args!(
                "failed to build iceberg table metadata for {}.{}",
                self.database_name,
                self.table_name()
            ))
    }
}

fn packed_export_column_schemas(
    table_name: &str,
    columns: Vec<ColumnInfo>,
    pk_is_handle: bool,
    purpose: &str,
) -> Result<Box<[PackedExportColumnSchema]>> {
    let tipb_columns = convert_column_infos_to_tipb(&columns, pk_is_handle).map_err(|err| {
        ErrorKind::RawMessage(
            format_args!("failed to convert table {table_name} {purpose} columns to tipb: {err}")
                .to_string(),
        )
    })?;
    Ok(columns
        .into_iter()
        .zip(tipb_columns)
        .map(|(column, tipb_column)| PackedExportColumnSchema {
            name: column.name.o,
            tipb_column,
        })
        .collect::<Vec<_>>()
        .into_boxed_slice())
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
