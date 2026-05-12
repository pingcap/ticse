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
use schema::schema::ColumnInfo;
use tidb_query_datatype::{FieldTypeFlag, FieldTypeTp};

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
            ) if is_textual_column(column) => Ok(IcebergSpecPrimitiveType::String),
            Some(
                FieldTypeTp::VarChar
                | FieldTypeTp::VarString
                | FieldTypeTp::String
                | FieldTypeTp::TinyBlob
                | FieldTypeTp::MediumBlob
                | FieldTypeTp::LongBlob
                | FieldTypeTp::Blob
                | FieldTypeTp::Geometry,
            ) => Ok(IcebergSpecPrimitiveType::Binary),
            Some(
                FieldTypeTp::Unspecified
                | FieldTypeTp::Null
                | FieldTypeTp::Duration
                | FieldTypeTp::Bit
                | FieldTypeTp::Json
                | FieldTypeTp::NewDecimal
                | FieldTypeTp::Enum
                | FieldTypeTp::Set
                | FieldTypeTp::TiDbVectorFloat32,
            ) => Ok(IcebergSpecPrimitiveType::String),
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

    fn is_textual_column(column: &ColumnInfo) -> bool {
        matches!(
            FieldTypeTp::from_i32(column.field_type.tp),
            Some(
                FieldTypeTp::VarChar
                    | FieldTypeTp::VarString
                    | FieldTypeTp::String
                    | FieldTypeTp::TinyBlob
                    | FieldTypeTp::MediumBlob
                    | FieldTypeTp::LongBlob
                    | FieldTypeTp::Blob
            )
        ) && !is_binary_column(column)
    }

    fn is_binary_column(column: &ColumnInfo) -> bool {
        column.field_type.charset.eq_ignore_ascii_case("binary")
            || column.field_type.collate.eq_ignore_ascii_case("binary")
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
            IcebergSpecPrimitiveType::String | IcebergSpecPrimitiveType::Binary => {
                Some(ParquetPhysicalType::ByteArray)
            }
            IcebergSpecPrimitiveType::Decimal { .. }
            | IcebergSpecPrimitiveType::TimestampNs
            | IcebergSpecPrimitiveType::TimestamptzNs
            | IcebergSpecPrimitiveType::Uuid
            | IcebergSpecPrimitiveType::Fixed(_) => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::test_column;

    #[test]
    fn tidb_type_mapping_covers_every_known_field_type() {
        let unmapped = (0..=255)
            .filter_map(FieldTypeTp::from_i32)
            .filter_map(|tp| {
                let column = test_column(1, 0, "c", tp, 0);
                tidb_to_iceberg::iceberg_primitive_type(&column)
                    .err()
                    .map(|err| format!("{tp:?}: {err:?}"))
            })
            .collect::<Vec<_>>();

        assert!(unmapped.is_empty(), "unmapped TiDB types: {unmapped:?}");
    }

    #[test]
    fn tidb_type_mapping_uses_documented_iceberg_primitives() {
        let cases = [
            (FieldTypeTp::Unspecified, IcebergSpecPrimitiveType::String),
            (FieldTypeTp::Null, IcebergSpecPrimitiveType::String),
            (FieldTypeTp::Tiny, IcebergSpecPrimitiveType::Long),
            (FieldTypeTp::Short, IcebergSpecPrimitiveType::Long),
            (FieldTypeTp::Int24, IcebergSpecPrimitiveType::Long),
            (FieldTypeTp::Long, IcebergSpecPrimitiveType::Long),
            (FieldTypeTp::LongLong, IcebergSpecPrimitiveType::Long),
            (FieldTypeTp::Year, IcebergSpecPrimitiveType::Long),
            (FieldTypeTp::Float, IcebergSpecPrimitiveType::Float),
            (FieldTypeTp::Double, IcebergSpecPrimitiveType::Double),
            (FieldTypeTp::Date, IcebergSpecPrimitiveType::Date),
            (FieldTypeTp::NewDate, IcebergSpecPrimitiveType::Date),
            (FieldTypeTp::DateTime, IcebergSpecPrimitiveType::Timestamp),
            (FieldTypeTp::Timestamp, IcebergSpecPrimitiveType::Timestamp),
            (FieldTypeTp::Duration, IcebergSpecPrimitiveType::String),
            (FieldTypeTp::Bit, IcebergSpecPrimitiveType::String),
            (FieldTypeTp::Json, IcebergSpecPrimitiveType::String),
            (FieldTypeTp::NewDecimal, IcebergSpecPrimitiveType::String),
            (FieldTypeTp::Enum, IcebergSpecPrimitiveType::String),
            (FieldTypeTp::Set, IcebergSpecPrimitiveType::String),
            (
                FieldTypeTp::TiDbVectorFloat32,
                IcebergSpecPrimitiveType::String,
            ),
            (FieldTypeTp::TinyBlob, IcebergSpecPrimitiveType::String),
            (FieldTypeTp::MediumBlob, IcebergSpecPrimitiveType::String),
            (FieldTypeTp::LongBlob, IcebergSpecPrimitiveType::String),
            (FieldTypeTp::Blob, IcebergSpecPrimitiveType::String),
            (FieldTypeTp::Geometry, IcebergSpecPrimitiveType::Binary),
            (FieldTypeTp::VarChar, IcebergSpecPrimitiveType::String),
            (FieldTypeTp::VarString, IcebergSpecPrimitiveType::String),
            (FieldTypeTp::String, IcebergSpecPrimitiveType::String),
        ];

        for (tp, expected) in cases {
            let column = test_column(1, 0, "c", tp, 0);
            assert_eq!(
                tidb_to_iceberg::iceberg_primitive_type(&column).unwrap(),
                expected
            );
        }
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
                    precision: 10,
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
