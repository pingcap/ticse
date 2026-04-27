// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use iceberg::spec::{
    NestedField as IcebergSpecNestedField, PrimitiveType as IcebergSpecPrimitiveType,
    Type as IcebergSpecType,
};
use schema::schema::ColumnInfo;
use tidb_query_datatype::{FieldTypeFlag, FieldTypeTp};

use crate::{ErrorKind, Result};

/// Maps TiDB column metadata to Iceberg column types.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct TypeCodec;

impl TypeCodec {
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
        let field_type = IcebergSpecType::Primitive(Self::iceberg_primitive_type(column)?);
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

    fn iceberg_primitive_type(column: &ColumnInfo) -> Result<IcebergSpecPrimitiveType> {
        match FieldTypeTp::from_i32(column.field_type.tp) {
            Some(
                FieldTypeTp::Tiny
                | FieldTypeTp::Short
                | FieldTypeTp::Int24
                | FieldTypeTp::Long
                | FieldTypeTp::LongLong
                | FieldTypeTp::Year,
            ) => Ok(IcebergSpecPrimitiveType::Long),
            Some(FieldTypeTp::NewDecimal) => {
                // Preserve TiDB DECIMAL text exactly until this seam grows a
                // real Iceberg decimal primitive.
                Ok(IcebergSpecPrimitiveType::String)
            }
            Some(FieldTypeTp::DateTime | FieldTypeTp::Timestamp) => {
                Ok(IcebergSpecPrimitiveType::Timestamp)
            }
            Some(FieldTypeTp::VarChar | FieldTypeTp::VarString | FieldTypeTp::String)
                if Self::is_textual_column(column) =>
            {
                Ok(IcebergSpecPrimitiveType::String)
            }
            other => Err(ErrorKind::RawMessage(
                format_args!(
                    "column {} type {:?} is not yet supported by the Iceberg batch seam",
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
            Some(FieldTypeTp::VarChar | FieldTypeTp::VarString | FieldTypeTp::String)
        ) && column.field_type.collate != "binary"
    }
}
