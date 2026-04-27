// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{io::Cursor, sync::Arc};

use bytes::Bytes;
use chrono::NaiveDate;
use iceberg::{
    arrow::schema_to_arrow_schema,
    spec::{
        NestedField as IcebergSpecNestedField, PrimitiveType as IcebergSpecPrimitiveType,
        Schema as IcebergSpecSchema, Type as IcebergSpecType,
    },
};
use parquet::{
    arrow::arrow_to_parquet_schema,
    data_type::{ByteArray, ByteArrayType, DataType as ParquetDataType, Int64Type},
    file::writer::{SerializedColumnWriter, SerializedFileWriter},
    schema::types::Type as ParquetSchemaType,
};
use tidb_query_datatype::codec::Datum;

use crate::{
    IcebergColumn, IcebergColumnBatch, context::PackedExportContext,
    export::validate_columnar_shape,
};

/// One in-memory parquet data file payload built from one `IcebergColumnBatch`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergParquetBytes {
    pub row_count: usize,
    pub bytes: Bytes,
}

/// Minimal persisted-file facts returned after writing one parquet payload to a
/// DFS/object-store key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergDataFileFacts {
    pub object_key: String,
    pub file_size_bytes: u64,
    pub row_count: usize,
}

impl IcebergColumnBatch {
    /// Encode this batch into one parquet data file payload, ready for a later
    /// DFS/object-store write seam.
    pub fn encode_parquet_bytes(&self) -> Result<IcebergParquetBytes, String> {
        validate_columnar_shape(&self.columns)?;
        let schema = self.parquet_schema()?;
        let mut writer =
            SerializedFileWriter::new(Cursor::new(Vec::new()), schema, Default::default())
                .map_err(|e| {
                    format!(
                        "failed to create parquet writer for {}.{}: {e}",
                        self.database_name, self.table_name
                    )
                })?;
        let mut row_group_writer = writer.next_row_group().map_err(|e| {
            format!(
                "failed to open parquet row group for {}.{}: {e}",
                self.database_name, self.table_name
            )
        })?;

        for (field_idx, column) in self.columns.iter().enumerate() {
            let Some(mut column_writer) = row_group_writer
                .next_column()
                .map_err(|e| format!("failed to open parquet column {}: {e}", column.field.name))?
            else {
                return Err(format!(
                    "parquet schema ended before field {} at index {}",
                    column.field.name, field_idx
                ));
            };

            column_writer.write_column(column)?;
            column_writer.close().map_err(|e| {
                format!("failed to close parquet column {}: {e}", column.field.name)
            })?;
        }

        if row_group_writer
            .next_column()
            .map_err(|e| format!("failed to finish parquet row group columns: {e}"))?
            .is_some()
        {
            return Err("parquet schema has more columns than the Iceberg batch".to_owned());
        }
        row_group_writer.close().map_err(|e| {
            format!(
                "failed to close parquet row group for {}.{}: {e}",
                self.database_name, self.table_name
            )
        })?;

        let buffer = writer.into_inner().map_err(|e| {
            format!(
                "failed to finish parquet bytes for {}.{}: {e}",
                self.database_name, self.table_name
            )
        })?;
        Ok(IcebergParquetBytes {
            row_count: self.row_count(),
            bytes: Bytes::from(buffer.into_inner()),
        })
    }
}

fn field_primitive_type(
    field: &IcebergSpecNestedField,
) -> Result<&IcebergSpecPrimitiveType, String> {
    match field.field_type.as_ref() {
        IcebergSpecType::Primitive(primitive) => Ok(primitive),
        other => Err(format!(
            "field {} has non-primitive Iceberg type {:?}",
            field.name, other
        )),
    }
}

impl PackedExportContext {
    pub(crate) async fn write_parquet_object(
        &mut self,
        parquet: &IcebergParquetBytes,
        object_key: String,
    ) -> Result<IcebergDataFileFacts, String> {
        let file_size_bytes = u64::try_from(parquet.bytes.len()).map_err(|e| {
            format!("failed to report size for iceberg parquet object {object_key}: {e}")
        })?;
        self.put_object(object_key.clone(), parquet.bytes.clone())
            .await
            .map_err(|e| format!("failed to write iceberg parquet object {object_key}: {e}"))?;
        Ok(IcebergDataFileFacts {
            object_key,
            file_size_bytes,
            row_count: parquet.row_count,
        })
    }
}

trait ParquetBatchSchemaExt {
    fn parquet_schema(&self) -> Result<Arc<ParquetSchemaType>, String>;
}

impl ParquetBatchSchemaExt for IcebergColumnBatch {
    fn parquet_schema(&self) -> Result<Arc<ParquetSchemaType>, String> {
        self.to_iceberg_schema()?.parquet_schema()
    }
}

trait ParquetSchemaExt {
    fn parquet_schema(&self) -> Result<Arc<ParquetSchemaType>, String>;
}

impl ParquetSchemaExt for IcebergSpecSchema {
    fn parquet_schema(&self) -> Result<Arc<ParquetSchemaType>, String> {
        let arrow_schema = schema_to_arrow_schema(self)
            .map_err(|e| format!("failed to convert Iceberg schema to Arrow schema: {e}"))?;
        let parquet_schema = arrow_to_parquet_schema(&arrow_schema)
            .map_err(|e| format!("failed to convert Arrow schema to Parquet schema: {e}"))?;
        ParquetSchemaType::group_type_builder("schema")
            .with_fields(parquet_schema.root_schema().get_fields().to_vec())
            .build()
            .map(Arc::new)
            .map_err(|e| format!("failed to build Parquet schema root: {e}"))
    }
}

trait ParquetColumnWriterExt {
    fn write_column(&mut self, column: &IcebergColumn) -> Result<(), String>;

    fn write_physical_column<T: ParquetDataType>(
        &mut self,
        column: &IcebergColumn,
        values: ParquetVals<T>,
    ) -> Result<(), String>;
}

impl ParquetColumnWriterExt for SerializedColumnWriter<'_> {
    fn write_column(&mut self, column: &IcebergColumn) -> Result<(), String> {
        match field_primitive_type(&column.field)? {
            IcebergSpecPrimitiveType::Long | IcebergSpecPrimitiveType::Timestamp => {
                self.write_physical_column::<Int64Type>(column, ParquetVals::try_from(column)?)
            }
            IcebergSpecPrimitiveType::String => {
                self.write_physical_column::<ByteArrayType>(column, ParquetVals::try_from(column)?)
            }
            other => Err(format!(
                "parquet encoding does not support Iceberg field {} type {:?}",
                column.field.name, other
            )),
        }
    }

    fn write_physical_column<T: ParquetDataType>(
        &mut self,
        column: &IcebergColumn,
        values: ParquetVals<T>,
    ) -> Result<(), String> {
        let written = self
            .typed::<T>()
            .write_batch(values.as_slice(), values.def_levels(), None)
            .map_err(|e| {
                format!(
                    "failed to write parquet {} column {}: {e}",
                    values.value_name(),
                    column.field.name
                )
            })?;
        if written != values.len() {
            return Err(format!(
                "parquet writer only wrote {written} of {} {} values for column {}",
                values.len(),
                values.value_name(),
                column.field.name
            ));
        }
        Ok(())
    }
}

struct ParquetVals<T: ParquetDataType> {
    present_values: Box<[T::T]>,
    def_levels: Option<Box<[i16]>>,
    value_name: &'static str,
}

impl<T: ParquetDataType> ParquetVals<T> {
    fn from_column(
        column: &IcebergColumn,
        value_name: &'static str,
        mut convert_present: impl FnMut(usize, &Datum) -> Result<T::T, String>,
    ) -> Result<Self, String> {
        let mut present_values = Vec::with_capacity(column.values.len());
        let mut def_levels =
            (!column.field.required).then(|| Vec::with_capacity(column.values.len()));
        for (row_idx, value) in column.values.iter().enumerate() {
            if matches!(value, Datum::Null) {
                Self::push_null_or_reject(column, row_idx, &mut def_levels)?;
            } else {
                let value = convert_present(row_idx, value)?;
                Self::push_present(&mut def_levels, &mut present_values, value);
            }
        }
        Ok(Self {
            present_values: present_values.into_boxed_slice(),
            def_levels: def_levels.map(Vec::into_boxed_slice),
            value_name,
        })
    }

    fn as_slice(&self) -> &[T::T] {
        self.present_values.as_ref()
    }

    fn def_levels(&self) -> Option<&[i16]> {
        self.def_levels.as_deref()
    }

    fn len(&self) -> usize {
        self.present_values.len()
    }

    fn value_name(&self) -> &'static str {
        self.value_name
    }

    fn push_present(def_levels: &mut Option<Vec<i16>>, values: &mut Vec<T::T>, value: T::T) {
        values.push(value);
        if let Some(def_levels) = def_levels.as_mut() {
            def_levels.push(1);
        }
    }

    fn push_null_or_reject(
        column: &IcebergColumn,
        row_idx: usize,
        def_levels: &mut Option<Vec<i16>>,
    ) -> Result<(), String> {
        if column.field.required {
            return Err(format!(
                "row {row_idx} column {} is null but the Iceberg field is required",
                column.field.name
            ));
        }
        def_levels
            .as_mut()
            .expect("optional column has def levels")
            .push(0);
        Ok(())
    }
}

impl TryFrom<&IcebergColumn> for ParquetVals<Int64Type> {
    type Error = String;

    fn try_from(column: &IcebergColumn) -> Result<Self, Self::Error> {
        match field_primitive_type(&column.field)? {
            IcebergSpecPrimitiveType::Long => {
                Self::from_column(column, "long", |row_idx, value| match value {
                    Datum::I64(value) => Ok(*value),
                    Datum::U64(value) => i64::try_from(*value).map_err(|e| {
                        format!(
                            "row {row_idx} column {} expected i64-compatible integer for parquet encoding: {e}",
                            column.field.name
                        )
                    }),
                    other => Err(format!(
                        "row {row_idx} column {} expected integer datum for parquet encoding, got {other:?}",
                        column.field.name
                    )),
                })
            }
            IcebergSpecPrimitiveType::Timestamp => {
                Self::from_column(column, "datetime", |row_idx, value| match value {
                    Datum::Time(value) => NaiveDate::from_ymd_opt(
                        value.year() as i32,
                        value.month(),
                        value.day(),
                    )
                    .and_then(|date| {
                        date.and_hms_micro_opt(
                            value.hour(),
                            value.minute(),
                            value.second(),
                            value.micro(),
                        )
                    })
                    .map(|datetime| datetime.and_utc().timestamp_micros())
                    .ok_or_else(|| {
                        format!(
                            "column {} has invalid TiDB datetime {value}",
                            column.field.name
                        )
                    }),
                    other => Err(format!(
                        "row {row_idx} column {} expected datetime datum for parquet encoding, got {other:?}",
                        column.field.name
                    )),
                })
            }
            other => Err(format!(
                "parquet int64 encoding does not support Iceberg field {} type {:?}",
                column.field.name, other
            )),
        }
    }
}

impl TryFrom<&IcebergColumn> for ParquetVals<ByteArrayType> {
    type Error = String;

    fn try_from(column: &IcebergColumn) -> Result<Self, Self::Error> {
        match field_primitive_type(&column.field)? {
            IcebergSpecPrimitiveType::String => {
                Self::from_column(column, "string", |row_idx, value| match value {
                    Datum::Bytes(value) => {
                        let value = String::from_utf8_lossy(value);
                        Ok(ByteArray::from(value.as_ref()))
                    }
                    Datum::Dec(value) => Ok(ByteArray::from(value.to_string().as_str())),
                    other => Err(format!(
                        "row {row_idx} column {} expected string-compatible datum for parquet encoding, got {other:?}",
                        column.field.name
                    )),
                })
            }
            other => Err(format!(
                "parquet byte-array encoding does not support Iceberg field {} type {:?}",
                column.field.name, other
            )),
        }
    }
}
