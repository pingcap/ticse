// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use iceberg::spec::{
    NestedField as IcebergSpecNestedField, PrimitiveType as IcebergSpecPrimitiveType,
    Type as IcebergSpecType,
};
use tidb_query_datatype::{FieldTypeAccessor, FieldTypeFlag, FieldTypeTp, UNSPECIFIED_LENGTH};

use crate::{ErrorKind, Result};

/// TiDB field-type metadata to Iceberg column type mapping.
pub(crate) mod tidb_to_iceberg {
    use super::*;

    /// Build an Iceberg field from one TiDB column's decoded type metadata.
    pub(crate) fn iceberg_field(
        field_id: i32,
        column_name: &str,
        field_type: &dyn FieldTypeAccessor,
    ) -> Result<IcebergSpecNestedField> {
        let iceberg_type =
            IcebergSpecType::Primitive(iceberg_primitive_type(column_name, field_type)?);
        if field_type.flag().contains(FieldTypeFlag::NOT_NULL) {
            Ok(IcebergSpecNestedField::required(
                field_id,
                column_name,
                iceberg_type,
            ))
        } else {
            Ok(IcebergSpecNestedField::optional(
                field_id,
                column_name,
                iceberg_type,
            ))
        }
    }

    /// Map a known TiDB field type to the Iceberg primitive this crate emits.
    pub(crate) fn iceberg_primitive_type(
        column_name: &str,
        field_type: &dyn FieldTypeAccessor,
    ) -> Result<IcebergSpecPrimitiveType> {
        match field_type.tp() {
            FieldTypeTp::Tiny
            | FieldTypeTp::Short
            | FieldTypeTp::Int24
            | FieldTypeTp::Long
            | FieldTypeTp::LongLong
            | FieldTypeTp::Year => Ok(IcebergSpecPrimitiveType::Long),
            FieldTypeTp::Float => Ok(IcebergSpecPrimitiveType::Float),
            FieldTypeTp::Double => Ok(IcebergSpecPrimitiveType::Double),
            FieldTypeTp::Date | FieldTypeTp::NewDate => Ok(IcebergSpecPrimitiveType::Date),
            // TiDB row decoding has already materialized the session-visible
            // wall-clock value. Iceberg `timestamp` keeps that value without
            // adding a UTC adjustment.
            FieldTypeTp::DateTime | FieldTypeTp::Timestamp => {
                Ok(IcebergSpecPrimitiveType::Timestamp)
            }
            FieldTypeTp::VarChar
            | FieldTypeTp::VarString
            | FieldTypeTp::String
            | FieldTypeTp::TinyBlob
            | FieldTypeTp::MediumBlob
            | FieldTypeTp::LongBlob
            | FieldTypeTp::Blob => {
                if field_type.is_non_binary_string_like() {
                    Ok(IcebergSpecPrimitiveType::String)
                } else {
                    Ok(IcebergSpecPrimitiveType::Binary)
                }
            }
            FieldTypeTp::Duration => Ok(IcebergSpecPrimitiveType::Long),
            FieldTypeTp::Bit => iceberg_bit_type(field_type),
            FieldTypeTp::NewDecimal => iceberg_decimal_type(column_name, field_type),
            FieldTypeTp::Enum => Ok(IcebergSpecPrimitiveType::String),
            tp @ (FieldTypeTp::Unspecified
            | FieldTypeTp::Null
            | FieldTypeTp::Json
            | FieldTypeTp::Set
            | FieldTypeTp::Geometry
            | FieldTypeTp::TiDbVectorFloat32) => Err(unsupported_tidb_type(column_name, tp)),
        }
    }

    fn iceberg_bit_type(field_type: &dyn FieldTypeAccessor) -> Result<IcebergSpecPrimitiveType> {
        let width = field_type.flen();
        if matches!(width, UNSPECIFIED_LENGTH | 0 | 1) {
            Ok(IcebergSpecPrimitiveType::Boolean)
        } else {
            Ok(IcebergSpecPrimitiveType::Long)
        }
    }

    fn iceberg_decimal_type(
        column_name: &str,
        field_type: &dyn FieldTypeAccessor,
    ) -> Result<IcebergSpecPrimitiveType> {
        let precision = field_type.flen();
        let scale = field_type.decimal();
        if precision < 1 {
            return Err(ErrorKind::RawMessage(
                format_args!("column {column_name} has invalid TiDB decimal precision {precision}")
                    .to_string(),
            )
            .into());
        }
        if !(0..=precision).contains(&scale) {
            return Err(ErrorKind::RawMessage(
                format_args!(
                    "column {column_name} has invalid TiDB decimal scale {scale} for precision {precision}"
                )
                .to_string(),
            )
            .into());
        }
        if precision > 38 {
            return Err(ErrorKind::RawMessage(
                format_args!(
                    "column {column_name} has unsupported TiDB decimal precision {precision}; Iceberg decimal supports precision up to 38"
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

    fn unsupported_tidb_type(column_name: &str, tp: FieldTypeTp) -> crate::Error {
        ErrorKind::RawMessage(
            format_args!(
                "column {column_name} has unsupported TiDB type {tp:?} for packed Iceberg export"
            )
            .to_string(),
        )
        .into()
    }
}

/// Arrow array builders and TiDB datum conversion used by the Arrow parquet
/// writer path.
pub(crate) mod arrow {
    use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, TimeUnit};
    use chrono::NaiveDate;
    use tidb_query_datatype::codec::{
        Datum,
        mysql::{Decimal, Res as DecimalRes},
    };

    use super::*;
    use crate::{ParquetDatumExpectation, ParquetTypeConversionError, TidbDatumType};

    /// Precompiled per-column Arrow target metadata for converting TiDB datums.
    #[derive(Clone, Debug, PartialEq, Eq)]
    pub(crate) struct ArrowColumnCodec {
        field: ArrowField,
    }

    impl ArrowColumnCodec {
        /// Build a conversion rule from the Arrow field generated by the
        /// table's canonical Iceberg schema.
        pub(crate) fn from_arrow_field(field: &ArrowField) -> Result<Self> {
            validate_supported_arrow_data_type(field)?;
            Ok(Self {
                field: field.clone(),
            })
        }

        pub(crate) fn column_name(&self) -> &str {
            self.field.name()
        }

        pub(crate) fn required(&self) -> bool {
            !self.field.is_nullable()
        }

        pub(crate) fn data_type(&self) -> &ArrowDataType {
            self.field.data_type()
        }
    }

    fn validate_supported_arrow_data_type(field: &ArrowField) -> Result<()> {
        match field.data_type() {
            ArrowDataType::Boolean
            | ArrowDataType::Int64
            | ArrowDataType::Float32
            | ArrowDataType::Float64
            | ArrowDataType::Date32
            | ArrowDataType::Utf8
            | ArrowDataType::LargeBinary
            | ArrowDataType::Decimal128(..) => Ok(()),
            ArrowDataType::Timestamp(TimeUnit::Microsecond, timezone) if timezone.is_none() => {
                Ok(())
            }
            other => Err(ErrorKind::RawMessage(
                format_args!(
                    "column {} has unsupported Arrow type {other:?} for packed Iceberg export",
                    field.name()
                )
                .to_string(),
            )
            .into()),
        }
    }

    pub(crate) fn required_field_null(column_name: &str, row_idx: usize) -> crate::Error {
        ParquetTypeConversionError::RequiredFieldNull {
            row_idx,
            column_name: column_name.to_owned(),
        }
        .into()
    }

    pub(crate) fn unexpected_datum(
        column_name: &str,
        row_idx: usize,
        expected: ParquetDatumExpectation,
        actual: &Datum,
    ) -> crate::Error {
        ParquetTypeConversionError::UnexpectedDatum {
            row_idx,
            column_name: column_name.to_owned(),
            expected,
            actual: TidbDatumType::from(actual),
        }
        .into()
    }

    pub(crate) fn integer_out_of_range(
        column_name: &str,
        row_idx: usize,
        value: u64,
    ) -> crate::Error {
        ParquetTypeConversionError::IntegerOutOfRange {
            row_idx,
            column_name: column_name.to_owned(),
            value,
        }
        .into()
    }

    pub(crate) fn invalid_decimal_value(
        column_name: &str,
        row_idx: usize,
        value: &Decimal,
        reason: impl std::fmt::Display,
    ) -> crate::Error {
        ErrorKind::RawMessage(
            format_args!(
                "row {row_idx} column {column_name} has invalid decimal value {value}: {reason}"
            )
            .to_string(),
        )
        .into()
    }

    fn invalid_datetime(
        column_name: &str,
        row_idx: usize,
        value: tidb_query_datatype::codec::mysql::Time,
    ) -> crate::Error {
        ParquetTypeConversionError::InvalidDateTime {
            row_idx,
            column_name: column_name.to_owned(),
            year: value.year(),
            month: value.month(),
            day: value.day(),
            hour: value.hour(),
            minute: value.minute(),
            second: value.second(),
            microsecond: value.micro(),
        }
        .into()
    }

    fn integer_out_of_i32_range(
        column_name: &str,
        row_idx: usize,
        value: impl std::fmt::Display,
    ) -> crate::Error {
        ErrorKind::RawMessage(
            format_args!(
                "row {row_idx} column {column_name} expected i32-compatible integer for parquet encoding, got value {value}"
            )
            .to_string(),
        )
        .into()
    }

    pub(crate) fn datetime_micros(
        column_name: &str,
        row_idx: usize,
        value: tidb_query_datatype::codec::mysql::Time,
    ) -> Result<i64> {
        NaiveDate::from_ymd_opt(value.year() as i32, value.month(), value.day())
            .and_then(|date| {
                date.and_hms_micro_opt(value.hour(), value.minute(), value.second(), value.micro())
            })
            .map(|datetime| datetime.and_utc().timestamp_micros())
            .ok_or_else(|| invalid_datetime(column_name, row_idx, value))
    }

    pub(crate) fn date_days_since_epoch(
        column_name: &str,
        row_idx: usize,
        value: tidb_query_datatype::codec::mysql::Time,
    ) -> Result<i32> {
        let date = NaiveDate::from_ymd_opt(value.year() as i32, value.month(), value.day())
            .ok_or_else(|| invalid_datetime(column_name, row_idx, value))?;
        let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).expect("valid unix epoch date");
        i32::try_from(date.signed_duration_since(epoch).num_days())
            .map_err(|_| integer_out_of_i32_range(column_name, row_idx, date))
    }

    fn decimal_scale_u8(
        column_name: &str,
        row_idx: usize,
        value: &Decimal,
        scale: u32,
    ) -> Result<u8> {
        u8::try_from(scale).map_err(|_| {
            invalid_decimal_value(column_name, row_idx, value, "scale does not fit u8")
        })
    }

    pub(crate) fn decimal_unscaled_i128(
        column_name: &str,
        row_idx: usize,
        value: &Decimal,
        precision: u32,
        scale: u32,
    ) -> Result<i128> {
        let scale = decimal_scale_u8(column_name, row_idx, value, scale)?;
        let unscaled = match value.to_unscaled_u128(scale) {
            DecimalRes::Ok(value) => Ok(value),
            DecimalRes::Truncated(_) => Err(invalid_decimal_value(
                column_name,
                row_idx,
                value,
                format_args!("fraction has more than {scale} significant digit(s)"),
            )),
            DecimalRes::Overflow(_) => Err(invalid_decimal_value(
                column_name,
                row_idx,
                value,
                "unscaled decimal overflows u128",
            )),
        }?;
        let significant_digits = decimal_u128_digits(unscaled);
        if significant_digits > precision as usize {
            return Err(invalid_decimal_value(
                column_name,
                row_idx,
                value,
                format_args!(
                    "precision {significant_digits} exceeds declared precision {precision}"
                ),
            ));
        }

        let unscaled = i128::try_from(unscaled).map_err(|_| {
            invalid_decimal_value(
                column_name,
                row_idx,
                value,
                "unscaled decimal overflows i128",
            )
        })?;
        if value.is_negative() {
            unscaled.checked_neg().ok_or_else(|| {
                invalid_decimal_value(
                    column_name,
                    row_idx,
                    value,
                    "unscaled decimal overflows i128",
                )
            })
        } else {
            Ok(unscaled)
        }
    }

    fn decimal_u128_digits(mut value: u128) -> usize {
        let mut digits = 1;
        while value >= 10 {
            value /= 10;
            digits += 1;
        }
        digits
    }
}

#[cfg(test)]
mod tests {
    use tidb_query_datatype::Collation;

    use super::*;

    fn test_tipb_column(name: &str, tp: FieldTypeTp) -> (String, tipb::ColumnInfo) {
        let mut column = tipb::ColumnInfo::default();
        column.set_tp(tp as i32);
        column.set_column_len(UNSPECIFIED_LENGTH as i32);
        column.set_decimal(UNSPECIFIED_LENGTH as i32);
        (name.to_owned(), column)
    }

    fn iceberg_primitive_type(
        column: &(String, tipb::ColumnInfo),
    ) -> Result<IcebergSpecPrimitiveType> {
        tidb_to_iceberg::iceberg_primitive_type(&column.0, &column.1)
    }

    #[test]
    fn tidb_type_mapping_uses_supported_iceberg_primitives() {
        let mut decimal = test_tipb_column("c_decimal", FieldTypeTp::NewDecimal);
        decimal.1.set_column_len(12);
        decimal.1.set_decimal(4);
        let mut bit = test_tipb_column("c_bit", FieldTypeTp::Bit);
        bit.1.set_column_len(1);
        let mut wide_bit = test_tipb_column("c_wide_bit", FieldTypeTp::Bit);
        wide_bit.1.set_column_len(8);

        let cases = [
            (
                test_tipb_column("c", FieldTypeTp::Tiny),
                IcebergSpecPrimitiveType::Long,
            ),
            (
                test_tipb_column("c", FieldTypeTp::Short),
                IcebergSpecPrimitiveType::Long,
            ),
            (
                test_tipb_column("c", FieldTypeTp::Int24),
                IcebergSpecPrimitiveType::Long,
            ),
            (
                test_tipb_column("c", FieldTypeTp::Long),
                IcebergSpecPrimitiveType::Long,
            ),
            (
                test_tipb_column("c", FieldTypeTp::LongLong),
                IcebergSpecPrimitiveType::Long,
            ),
            (
                test_tipb_column("c", FieldTypeTp::Year),
                IcebergSpecPrimitiveType::Long,
            ),
            (
                test_tipb_column("c", FieldTypeTp::Duration),
                IcebergSpecPrimitiveType::Long,
            ),
            (
                test_tipb_column("c", FieldTypeTp::Float),
                IcebergSpecPrimitiveType::Float,
            ),
            (
                test_tipb_column("c", FieldTypeTp::Double),
                IcebergSpecPrimitiveType::Double,
            ),
            (
                test_tipb_column("c", FieldTypeTp::Date),
                IcebergSpecPrimitiveType::Date,
            ),
            (
                test_tipb_column("c", FieldTypeTp::NewDate),
                IcebergSpecPrimitiveType::Date,
            ),
            (
                test_tipb_column("c", FieldTypeTp::DateTime),
                IcebergSpecPrimitiveType::Timestamp,
            ),
            (
                test_tipb_column("c", FieldTypeTp::Timestamp),
                IcebergSpecPrimitiveType::Timestamp,
            ),
            (
                test_tipb_column("c", FieldTypeTp::VarChar),
                IcebergSpecPrimitiveType::String,
            ),
            (
                test_tipb_column("c", FieldTypeTp::VarString),
                IcebergSpecPrimitiveType::String,
            ),
            (
                test_tipb_column("c", FieldTypeTp::String),
                IcebergSpecPrimitiveType::String,
            ),
            (
                test_tipb_column("c", FieldTypeTp::TinyBlob),
                IcebergSpecPrimitiveType::String,
            ),
            (
                test_tipb_column("c", FieldTypeTp::MediumBlob),
                IcebergSpecPrimitiveType::String,
            ),
            (
                test_tipb_column("c", FieldTypeTp::LongBlob),
                IcebergSpecPrimitiveType::String,
            ),
            (
                test_tipb_column("c", FieldTypeTp::Blob),
                IcebergSpecPrimitiveType::String,
            ),
            (
                test_tipb_column("c", FieldTypeTp::Enum),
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
                iceberg_primitive_type(&column).unwrap(),
                expected,
                "unexpected Iceberg mapping for {}",
                column.0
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
            let column = test_tipb_column("c", tp);
            let err = iceberg_primitive_type(&column).unwrap_err();
            assert!(
                err.to_string().contains("unsupported TiDB type"),
                "unexpected error for {tp:?}: {err}"
            );
        }

        let mut wide_decimal = test_tipb_column("c_decimal", FieldTypeTp::NewDecimal);
        wide_decimal.1.set_column_len(39);
        wide_decimal.1.set_decimal(4);
        assert!(
            iceberg_primitive_type(&wide_decimal)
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
            let mut column = test_tipb_column("c", tp);
            column.1.set_collation(Collation::Binary as i32);

            assert_eq!(
                iceberg_primitive_type(&column).unwrap(),
                IcebergSpecPrimitiveType::Binary
            );
        }
    }
}
