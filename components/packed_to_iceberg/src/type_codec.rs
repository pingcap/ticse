// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use iceberg::{
    arrow::schema_to_arrow_schema,
    spec::{
        NestedField as IcebergSpecNestedField, PrimitiveType as IcebergSpecPrimitiveType,
        Schema as IcebergSpecSchema, Type as IcebergSpecType,
    },
};
use parquet::{arrow::arrow_to_parquet_schema, schema::types::Type as ParquetSchemaType};
use schema::schema::{ColumnInfo, convert_column_infos_to_tipb};
use tidb_query_datatype::{FieldTypeAccessor, FieldTypeFlag, FieldTypeTp, UNSPECIFIED_LENGTH};

use crate::{ErrorKind, ParquetPhysicalType, ParquetTypeConversionError, Result, ResultContext};

/// TiDB column metadata to Iceberg column type mapping.
pub(crate) mod tidb_to_iceberg {
    use super::*;

    /// Build an Iceberg field from one TiDB column definition.
    pub(crate) fn iceberg_field(column: &ColumnInfo) -> Result<IcebergSpecNestedField> {
        let field_id = i32::try_from(column.id).map_err(|_| {
            ErrorKind::RawMessage(
                format_args!(
                    "column {} id {} does not fit in i32-backed Iceberg/Parquet field ids",
                    column.name.o, column.id
                )
                .to_string(),
            )
        })?;
        let field_type = IcebergSpecType::Primitive(iceberg_primitive_type(column)?);
        if (column.field_type.flag as u32 & FieldTypeFlag::NOT_NULL.bits()) == 0 {
            Ok(IcebergSpecNestedField::optional(
                field_id,
                &column.name.o,
                field_type,
            ))
        } else {
            Ok(IcebergSpecNestedField::required(
                field_id,
                &column.name.o,
                field_type,
            ))
        }
    }

    /// Map a known TiDB field type to the Iceberg primitive this crate emits.
    pub(crate) fn iceberg_primitive_type(column: &ColumnInfo) -> Result<IcebergSpecPrimitiveType> {
        match FieldTypeTp::from_i32(column.field_type.tp) {
            Some(
                FieldTypeTp::Tiny
                | FieldTypeTp::Short
                | FieldTypeTp::Int24
                | FieldTypeTp::Long
                | FieldTypeTp::LongLong
                | FieldTypeTp::Year,
            ) => Ok(IcebergSpecPrimitiveType::Long),
            Some(FieldTypeTp::Float) => Ok(IcebergSpecPrimitiveType::Float),
            Some(FieldTypeTp::Double) => Ok(IcebergSpecPrimitiveType::Double),
            Some(FieldTypeTp::Date | FieldTypeTp::NewDate) => Ok(IcebergSpecPrimitiveType::Date),
            // TiDB row decoding has already materialized the session-visible
            // wall-clock value. Iceberg `timestamp` keeps that value without
            // adding a UTC adjustment.
            Some(FieldTypeTp::DateTime | FieldTypeTp::Timestamp) => {
                Ok(IcebergSpecPrimitiveType::Timestamp)
            }
            Some(
                FieldTypeTp::VarChar
                | FieldTypeTp::VarString
                | FieldTypeTp::String
                | FieldTypeTp::TinyBlob
                | FieldTypeTp::MediumBlob
                | FieldTypeTp::LongBlob
                | FieldTypeTp::Blob,
            ) => {
                let tipb_column = tipb_column_info(column)?;
                if tipb_column.is_non_binary_string_like() {
                    Ok(IcebergSpecPrimitiveType::String)
                } else {
                    Ok(IcebergSpecPrimitiveType::Binary)
                }
            }
            Some(FieldTypeTp::Duration) => Ok(IcebergSpecPrimitiveType::Long),
            Some(FieldTypeTp::Bit) => iceberg_bit_type(column),
            Some(FieldTypeTp::NewDecimal) => iceberg_decimal_type(column),
            Some(FieldTypeTp::Enum) => Ok(IcebergSpecPrimitiveType::String),
            Some(
                FieldTypeTp::Unspecified
                | FieldTypeTp::Null
                | FieldTypeTp::Json
                | FieldTypeTp::Set
                | FieldTypeTp::Geometry
                | FieldTypeTp::TiDbVectorFloat32,
            ) => Err(unsupported_tidb_type(
                column,
                FieldTypeTp::from_i32(column.field_type.tp).expect("matched known TiDB type"),
            )),
            other => Err(ErrorKind::RawMessage(
                format_args!(
                    "column {} has unknown TiDB type {:?}; known TiDB types are all mapped in type_codec::tidb_to_iceberg",
                    column.name.o, other
                )
                .to_string(),
            )
            .into()),
        }
    }

    fn tipb_column_info(column: &ColumnInfo) -> Result<tipb::ColumnInfo> {
        let mut columns = convert_column_infos_to_tipb(std::slice::from_ref(column), false)
            .map_err(|err| {
                ErrorKind::RawMessage(
                    format_args!(
                        "failed to convert column {} metadata to TiPB ColumnInfo: {err}",
                        column.name.o
                    )
                    .to_string(),
                )
            })?;
        Ok(columns
            .pop()
            .expect("one input column produces one TiPB column"))
    }

    fn iceberg_bit_type(column: &ColumnInfo) -> Result<IcebergSpecPrimitiveType> {
        let width = column.field_type.flen as isize;
        if matches!(width, UNSPECIFIED_LENGTH | 0 | 1) {
            Ok(IcebergSpecPrimitiveType::Boolean)
        } else {
            Ok(IcebergSpecPrimitiveType::Long)
        }
    }

    fn iceberg_decimal_type(column: &ColumnInfo) -> Result<IcebergSpecPrimitiveType> {
        let precision = column.field_type.flen as isize;
        let scale = column.field_type.decimal as isize;
        if precision < 1 {
            return Err(ErrorKind::RawMessage(
                format_args!(
                    "column {} has invalid TiDB decimal precision {precision}",
                    column.name.o
                )
                .to_string(),
            )
            .into());
        }
        if !(0..=precision).contains(&scale) {
            return Err(ErrorKind::RawMessage(
                format_args!(
                    "column {} has invalid TiDB decimal scale {scale} for precision {precision}",
                    column.name.o
                )
                .to_string(),
            )
            .into());
        }
        if precision > 38 {
            return Err(ErrorKind::RawMessage(
                format_args!(
                    "column {} has unsupported TiDB decimal precision {precision}; Iceberg decimal supports precision up to 38",
                    column.name.o
                )
                .to_string(),
            )
            .into());
        }
        Ok(IcebergSpecPrimitiveType::Decimal {
            precision: precision as u32,
            scale: scale as u32,
        })
    }

    fn unsupported_tidb_type(column: &ColumnInfo, tp: FieldTypeTp) -> crate::Error {
        ErrorKind::RawMessage(
            format_args!(
                "column {} has unsupported TiDB type {tp:?} for packed Iceberg export",
                column.name.o
            )
            .to_string(),
        )
        .into()
    }
}

/// Iceberg schema and primitive type to Parquet encoding mapping.
pub(crate) mod iceberg_to_parquet {
    use super::*;

    /// Convert an Iceberg schema into the Parquet schema used by this crate.
    pub(crate) fn parquet_schema(
        iceberg_schema: &IcebergSpecSchema,
    ) -> Result<Arc<ParquetSchemaType>> {
        let arrow_schema = schema_to_arrow_schema(iceberg_schema)
            .with_context("failed to convert Iceberg schema to Arrow schema")?;
        let parquet_schema = arrow_to_parquet_schema(&arrow_schema)
            .with_context("failed to convert Arrow schema to Parquet schema")?;
        ParquetSchemaType::group_type_builder("schema")
            .with_fields(parquet_schema.root_schema().get_fields().to_vec())
            .build()
            .map(Arc::new)
            .with_context("failed to build Parquet schema root")
    }

    /// Return the primitive Iceberg type carried by a supported Iceberg field.
    pub(crate) fn primitive_type(
        field: &IcebergSpecNestedField,
    ) -> Result<&IcebergSpecPrimitiveType> {
        match field.field_type.as_ref() {
            IcebergSpecType::Primitive(primitive) => Ok(primitive),
            other => Err(ParquetTypeConversionError::NonPrimitiveIcebergField {
                field_name: field.name.clone(),
                field_type: other.clone(),
            }
            .into()),
        }
    }

    /// Return the Parquet physical type used to encode an Iceberg primitive.
    pub(crate) fn physical_type(
        iceberg_type: &IcebergSpecPrimitiveType,
    ) -> Option<ParquetPhysicalType> {
        match iceberg_type {
            IcebergSpecPrimitiveType::Boolean => Some(ParquetPhysicalType::Bool),
            IcebergSpecPrimitiveType::Int | IcebergSpecPrimitiveType::Date => {
                Some(ParquetPhysicalType::Int32)
            }
            IcebergSpecPrimitiveType::Long
            | IcebergSpecPrimitiveType::Time
            | IcebergSpecPrimitiveType::Timestamp
            | IcebergSpecPrimitiveType::Timestamptz => Some(ParquetPhysicalType::Int64),
            IcebergSpecPrimitiveType::Float => Some(ParquetPhysicalType::Float),
            IcebergSpecPrimitiveType::Double => Some(ParquetPhysicalType::Double),
            IcebergSpecPrimitiveType::Decimal { precision, .. } => {
                decimal_physical_type(*precision)
            }
            IcebergSpecPrimitiveType::String | IcebergSpecPrimitiveType::Binary => {
                Some(ParquetPhysicalType::ByteArray)
            }
            IcebergSpecPrimitiveType::TimestampNs
            | IcebergSpecPrimitiveType::TimestamptzNs
            | IcebergSpecPrimitiveType::Uuid
            | IcebergSpecPrimitiveType::Fixed(_) => None,
        }
    }

    pub(crate) fn decimal_physical_type(precision: u32) -> Option<ParquetPhysicalType> {
        if !(1..=38).contains(&precision) {
            return None;
        }
        if precision > 1 && precision <= 9 {
            Some(ParquetPhysicalType::Int32)
        } else if precision <= 18 {
            Some(ParquetPhysicalType::Int64)
        } else {
            Some(ParquetPhysicalType::FixedLenByteArray)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::test_column;

    #[test]
    fn tidb_type_mapping_uses_supported_iceberg_primitives() {
        let mut decimal = test_column(1, 0, "c_decimal", FieldTypeTp::NewDecimal, 0);
        decimal.field_type.flen = 12;
        decimal.field_type.decimal = 4;
        let mut bit = test_column(1, 0, "c_bit", FieldTypeTp::Bit, 0);
        bit.field_type.flen = 1;
        let mut wide_bit = test_column(1, 0, "c_wide_bit", FieldTypeTp::Bit, 0);
        wide_bit.field_type.flen = 8;

        let cases = [
            (
                test_column(1, 0, "c", FieldTypeTp::Tiny, 0),
                IcebergSpecPrimitiveType::Long,
            ),
            (
                test_column(1, 0, "c", FieldTypeTp::Short, 0),
                IcebergSpecPrimitiveType::Long,
            ),
            (
                test_column(1, 0, "c", FieldTypeTp::Int24, 0),
                IcebergSpecPrimitiveType::Long,
            ),
            (
                test_column(1, 0, "c", FieldTypeTp::Long, 0),
                IcebergSpecPrimitiveType::Long,
            ),
            (
                test_column(1, 0, "c", FieldTypeTp::LongLong, 0),
                IcebergSpecPrimitiveType::Long,
            ),
            (
                test_column(1, 0, "c", FieldTypeTp::Year, 0),
                IcebergSpecPrimitiveType::Long,
            ),
            (
                test_column(1, 0, "c", FieldTypeTp::Duration, 0),
                IcebergSpecPrimitiveType::Long,
            ),
            (
                test_column(1, 0, "c", FieldTypeTp::Float, 0),
                IcebergSpecPrimitiveType::Float,
            ),
            (
                test_column(1, 0, "c", FieldTypeTp::Double, 0),
                IcebergSpecPrimitiveType::Double,
            ),
            (
                test_column(1, 0, "c", FieldTypeTp::Date, 0),
                IcebergSpecPrimitiveType::Date,
            ),
            (
                test_column(1, 0, "c", FieldTypeTp::NewDate, 0),
                IcebergSpecPrimitiveType::Date,
            ),
            (
                test_column(1, 0, "c", FieldTypeTp::DateTime, 0),
                IcebergSpecPrimitiveType::Timestamp,
            ),
            (
                test_column(1, 0, "c", FieldTypeTp::Timestamp, 0),
                IcebergSpecPrimitiveType::Timestamp,
            ),
            (
                test_column(1, 0, "c", FieldTypeTp::VarChar, 0),
                IcebergSpecPrimitiveType::String,
            ),
            (
                test_column(1, 0, "c", FieldTypeTp::VarString, 0),
                IcebergSpecPrimitiveType::String,
            ),
            (
                test_column(1, 0, "c", FieldTypeTp::String, 0),
                IcebergSpecPrimitiveType::String,
            ),
            (
                test_column(1, 0, "c", FieldTypeTp::TinyBlob, 0),
                IcebergSpecPrimitiveType::String,
            ),
            (
                test_column(1, 0, "c", FieldTypeTp::MediumBlob, 0),
                IcebergSpecPrimitiveType::String,
            ),
            (
                test_column(1, 0, "c", FieldTypeTp::LongBlob, 0),
                IcebergSpecPrimitiveType::String,
            ),
            (
                test_column(1, 0, "c", FieldTypeTp::Blob, 0),
                IcebergSpecPrimitiveType::String,
            ),
            (
                test_column(1, 0, "c", FieldTypeTp::Enum, 0),
                IcebergSpecPrimitiveType::String,
            ),
            (bit, IcebergSpecPrimitiveType::Boolean),
            (wide_bit, IcebergSpecPrimitiveType::Long),
            (
                decimal,
                IcebergSpecPrimitiveType::Decimal {
                    precision: 12,
                    scale: 4,
                },
            ),
        ];

        for (column, expected) in cases {
            assert_eq!(
                tidb_to_iceberg::iceberg_primitive_type(&column).unwrap(),
                expected,
                "unexpected Iceberg mapping for {}",
                column.name.o
            );
        }
    }

    #[test]
    fn tidb_type_mapping_rejects_unsupported_types() {
        for tp in [
            FieldTypeTp::Unspecified,
            FieldTypeTp::Null,
            FieldTypeTp::Json,
            FieldTypeTp::Set,
            FieldTypeTp::Geometry,
            FieldTypeTp::TiDbVectorFloat32,
        ] {
            let column = test_column(1, 0, "c", tp, 0);
            let err = tidb_to_iceberg::iceberg_primitive_type(&column).unwrap_err();
            assert!(
                err.to_string().contains("unsupported TiDB type"),
                "unexpected error for {tp:?}: {err}"
            );
        }

        let mut wide_decimal = test_column(1, 0, "c_decimal", FieldTypeTp::NewDecimal, 0);
        wide_decimal.field_type.flen = 39;
        wide_decimal.field_type.decimal = 4;
        assert!(
            tidb_to_iceberg::iceberg_primitive_type(&wide_decimal)
                .unwrap_err()
                .to_string()
                .contains("precision up to 38")
        );
    }

    #[test]
    fn binary_byte_columns_map_to_iceberg_binary() {
        for tp in [
            FieldTypeTp::VarChar,
            FieldTypeTp::VarString,
            FieldTypeTp::String,
            FieldTypeTp::TinyBlob,
            FieldTypeTp::MediumBlob,
            FieldTypeTp::LongBlob,
            FieldTypeTp::Blob,
        ] {
            let mut column = test_column(1, 0, "c", tp, 0);
            column.field_type.charset = "binary".to_owned();
            column.field_type.collate = "binary".to_owned();

            assert_eq!(
                tidb_to_iceberg::iceberg_primitive_type(&column).unwrap(),
                IcebergSpecPrimitiveType::Binary
            );
        }
    }

    #[test]
    fn iceberg_type_mapping_uses_supported_parquet_physical_types() {
        let cases = [
            (
                IcebergSpecPrimitiveType::Boolean,
                Some(ParquetPhysicalType::Bool),
            ),
            (
                IcebergSpecPrimitiveType::Int,
                Some(ParquetPhysicalType::Int32),
            ),
            (
                IcebergSpecPrimitiveType::Long,
                Some(ParquetPhysicalType::Int64),
            ),
            (
                IcebergSpecPrimitiveType::Float,
                Some(ParquetPhysicalType::Float),
            ),
            (
                IcebergSpecPrimitiveType::Double,
                Some(ParquetPhysicalType::Double),
            ),
            (
                IcebergSpecPrimitiveType::Date,
                Some(ParquetPhysicalType::Int32),
            ),
            (
                IcebergSpecPrimitiveType::Time,
                Some(ParquetPhysicalType::Int64),
            ),
            (
                IcebergSpecPrimitiveType::Timestamp,
                Some(ParquetPhysicalType::Int64),
            ),
            (
                IcebergSpecPrimitiveType::Timestamptz,
                Some(ParquetPhysicalType::Int64),
            ),
            (
                IcebergSpecPrimitiveType::String,
                Some(ParquetPhysicalType::ByteArray),
            ),
            (
                IcebergSpecPrimitiveType::Binary,
                Some(ParquetPhysicalType::ByteArray),
            ),
            (
                IcebergSpecPrimitiveType::Decimal {
                    precision: 1,
                    scale: 0,
                },
                Some(ParquetPhysicalType::Int64),
            ),
            (
                IcebergSpecPrimitiveType::Decimal {
                    precision: 9,
                    scale: 2,
                },
                Some(ParquetPhysicalType::Int32),
            ),
            (
                IcebergSpecPrimitiveType::Decimal {
                    precision: 18,
                    scale: 2,
                },
                Some(ParquetPhysicalType::Int64),
            ),
            (
                IcebergSpecPrimitiveType::Decimal {
                    precision: 19,
                    scale: 2,
                },
                Some(ParquetPhysicalType::FixedLenByteArray),
            ),
            (
                IcebergSpecPrimitiveType::Decimal {
                    precision: 39,
                    scale: 2,
                },
                None,
            ),
            (IcebergSpecPrimitiveType::TimestampNs, None),
            (IcebergSpecPrimitiveType::TimestamptzNs, None),
            (IcebergSpecPrimitiveType::Uuid, None),
            (IcebergSpecPrimitiveType::Fixed(16), None),
        ];

        for (iceberg_type, expected) in cases {
            assert_eq!(iceberg_to_parquet::physical_type(&iceberg_type), expected);
        }
    }
}
