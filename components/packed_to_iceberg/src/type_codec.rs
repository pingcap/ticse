// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! TiDB field-type to Iceberg conversion rules.
//!
//! `tidb_to_iceberg` owns the TiDB-type-to-Iceberg-primitive mapping.
//! Iceberg-to-Arrow schema conversion is provided by arrow-rs. `arrow` owns the
//! conversion from decoded TiDB vectors to the concrete Arrow value types used
//! by that schema. When editing the TiDB-to-Iceberg mappings, update this table
//! in the same change.
//!
//! | TiDB type(s) | Iceberg type | Rule |
//! | --- | --- | --- |
//! | `TINYINT`, `SMALLINT`, `MEDIUMINT`, `INT`, `BIGINT`, `YEAR` | `long` | Preserve integer values in the widest signed Iceberg integer used by this crate. |
//! | `FLOAT` | `float` | Preserve TiDB single-precision semantics. |
//! | `DOUBLE` | `double` | Preserve TiDB double-precision semantics. |
//! | `DATE`, `NEWDATE` | `date` | Preserve date values as Iceberg dates. |
//! | `DATETIME`, `TIMESTAMP` | `timestamp` | Preserve the decoded TiDB wall-clock value without UTC adjustment. |
//! | Non-binary `CHAR`/`VARCHAR`/`TEXT` families (`VARCHAR`, `VAR_STRING`, `STRING`, non-binary `TINYBLOB`/`BLOB`/`MEDIUMBLOB`/`LONGBLOB`) | `string` | Preserve text as Iceberg strings. |
//! | Binary `CHAR`/`VARCHAR`/`TEXT`/`BLOB` families | `binary` | Preserve opaque bytes as Iceberg binary values. |
//! | `DECIMAL(p, s)` with `p <= 38` | `decimal(p, s)` | Preserve exact decimal values with Iceberg precision and scale. |
//! | `TIME`/`DURATION` | `long` | Preserve signed TiDB duration nanoseconds, including negative and >= 24h durations. |
//! | `BIT(1)` | `boolean` | Preserve single-bit values as booleans. |
//! | `BIT(n)` for `n > 1` | `long` | Preserve decoded bit values numerically when they fit signed 64-bit output. |
//! | `ENUM` | `string` | Preserve user-visible labels. |
//!
//! `NULL`, `UNSPECIFIED`, `JSON`, `SET`, `GEOMETRY`, `VECTOR FLOAT32`,
//! and `DECIMAL` with precision above 38 are rejected before publishing because
//! this crate does not yet have a lossless Iceberg representation for them.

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
    use arrow_array::{
        ArrayRef,
        builder::{
            ArrayBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Float32Builder,
            Float64Builder, GenericByteBuilder, Int64Builder, LargeBinaryBuilder, PrimitiveBuilder,
            StringBuilder, TimestampMicrosecondBuilder,
        },
        types::{ArrowPrimitiveType, ByteArrayType},
    };
    use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, TimeUnit};
    use chrono::NaiveDate;
    use tidb_query_datatype::codec::{
        data_type::{ChunkRef, VectorValue},
        mysql::{Decimal, Res as DecimalRes},
    };

    use super::*;
    use crate::error::{
        ArrowValueConversionError, ParquetColumnValueError, ParquetColumnValueResult, VecValKind,
    };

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

        pub(crate) fn required(&self) -> bool {
            !self.field.is_nullable()
        }

        pub(crate) fn data_type(&self) -> &ArrowDataType {
            self.field.data_type()
        }
    }

    /// Incremental columnar builder that receives decoded TiDB vector columns
    /// during scan.
    pub(crate) struct ArrowColumnBuilder {
        codec: ArrowColumnCodec,
        builder: Box<dyn SizedBuilder>,
    }

    impl ArrowColumnBuilder {
        pub(crate) fn new(codec: ArrowColumnCodec, row_capacity: usize) -> Self {
            let builder = new_sized_arrow_builder(codec.data_type(), row_capacity);
            Self { codec, builder }
        }

        pub(crate) fn append_vector_values(
            &mut self,
            logical_rows: &[usize],
            values: &VectorValue,
            field_type: &dyn FieldTypeAccessor,
        ) -> ParquetColumnValueResult<()> {
            let required = self.codec.required();

            macro_rules! for_vec_values {
                ($columnar_values:expr, | $value:ident | $body:block) => {{
                    for &physical_row in logical_rows {
                        let $value = match $columnar_values.get_option_ref(physical_row) {
                            Some(value) => Some(value),
                            None if required => {
                                return Err(ParquetColumnValueError::RequiredFieldNull);
                            }
                            None => None,
                        };
                        $body
                    }
                    Ok(())
                }};
            }

            macro_rules! must_be {
                ($values:expr, $variant:ident) => {{
                    let actual = $values;
                    let VectorValue::$variant(columnar_values) = actual else {
                        return Err(Self::unexpected_vector_value(VecValKind::$variant, actual));
                    };
                    columnar_values
                }};
            }

            macro_rules! append_mapped {
                ($builder:ident, | $value:ident | $mapped:expr) => {{
                    match $value {
                        Some($value) => $builder.append_value($mapped),
                        None => $builder.append_null(),
                    }
                }};
            }

            match self.codec.data_type().clone() {
                ArrowDataType::Boolean => {
                    let builder = self.downcast_builder_mut::<BooleanBuilder>()?;
                    let values = must_be!(values, Int);
                    for_vec_values!(values, |value| {
                        append_mapped!(builder, |value| {
                            match *value {
                                0 => false,
                                1 => true,
                                value => {
                                    return Err(ParquetColumnValueError::InvalidBooleanInteger {
                                        value,
                                    });
                                }
                            }
                        });
                    })
                }
                ArrowDataType::Int64 => {
                    let builder = self.downcast_builder_mut::<Int64Builder>()?;
                    match values {
                        VectorValue::Int(values) => {
                            let is_unsigned = field_type.is_unsigned();
                            for_vec_values!(values, |value| {
                                append_mapped!(builder, |value| {
                                    if is_unsigned && *value < 0 {
                                        return Err(ParquetColumnValueError::IntegerOutOfRange {
                                            value: *value as u64,
                                        });
                                    }
                                    *value
                                });
                            })
                        }
                        VectorValue::Duration(values) => {
                            for_vec_values!(values, |value| {
                                append_mapped!(builder, |value| value.to_nanos());
                            })
                        }
                        other => Err(Self::unexpected_vector_values(
                            &[VecValKind::Int, VecValKind::Duration],
                            other,
                        )),
                    }
                }
                ArrowDataType::Float32 => {
                    let builder = self.downcast_builder_mut::<Float32Builder>()?;
                    let values = must_be!(values, Real);
                    for_vec_values!(values, |value| {
                        append_mapped!(builder, |value| (*value).into_inner() as f32);
                    })
                }
                ArrowDataType::Float64 => {
                    let builder = self.downcast_builder_mut::<Float64Builder>()?;
                    let values = must_be!(values, Real);
                    for_vec_values!(values, |value| {
                        append_mapped!(builder, |value| (*value).into_inner());
                    })
                }
                ArrowDataType::Date32 => {
                    let builder = self.downcast_builder_mut::<Date32Builder>()?;
                    let values = must_be!(values, DateTime);
                    for_vec_values!(values, |value| {
                        append_mapped!(builder, |value| date_days_since_epoch(*value)
                            .map_err(ParquetColumnValueError::value_conversion,)?);
                    })
                }
                ArrowDataType::Timestamp(TimeUnit::Microsecond, timezone) if timezone.is_none() => {
                    let builder = self.downcast_builder_mut::<TimestampMicrosecondBuilder>()?;
                    let values = must_be!(values, DateTime);
                    for_vec_values!(values, |value| {
                        append_mapped!(builder, |value| datetime_micros(*value)
                            .map_err(ParquetColumnValueError::value_conversion,)?);
                    })
                }
                ArrowDataType::Utf8 => {
                    let builder = self.downcast_builder_mut::<StringBuilder>()?;
                    match values {
                        VectorValue::Bytes(values) => {
                            for_vec_values!(values, |value| {
                                append_mapped!(builder, |value| String::from_utf8_lossy(value));
                            })
                        }
                        VectorValue::Enum(values) => {
                            for_vec_values!(values, |value| {
                                append_mapped!(builder, |value| String::from_utf8_lossy(
                                    value.name()
                                ));
                            })
                        }
                        other => Err(Self::unexpected_vector_values(
                            &[VecValKind::Bytes, VecValKind::Enum],
                            other,
                        )),
                    }
                }
                ArrowDataType::LargeBinary => {
                    let builder = self.downcast_builder_mut::<LargeBinaryBuilder>()?;
                    let values = must_be!(values, Bytes);
                    for_vec_values!(values, |value| {
                        append_mapped!(builder, |value| value);
                    })
                }
                ArrowDataType::Decimal128(precision, scale) => {
                    let builder = self.downcast_builder_mut::<Decimal128Builder>()?;
                    let values = must_be!(values, Decimal);
                    for_vec_values!(values, |value| {
                        append_mapped!(builder, |value| {
                            let scale = u32::try_from(scale).map_err(|_| {
                                ParquetColumnValueError::InvalidDecimalValue {
                                    value: value.to_string(),
                                    reason: "scale cannot be negative".to_owned(),
                                }
                            })?;
                            decimal_unscaled_i128(value, precision.into(), scale)
                                .map_err(ParquetColumnValueError::value_conversion)?
                        });
                    })
                }
                other => Err(ParquetColumnValueError::UnsupportedArrowType { actual: other }),
            }
        }

        pub(crate) fn finish(&mut self) -> ArrayRef {
            self.builder.finish()
        }

        pub(crate) fn estimated_memory_bytes(&self) -> usize {
            self.builder.buffer_size()
        }

        fn downcast_builder_mut<T: 'static>(&mut self) -> ParquetColumnValueResult<&mut T> {
            self.builder
                .as_any_mut()
                .downcast_mut::<T>()
                .ok_or_else(
                    || ParquetColumnValueError::builder_mismatch(std::any::type_name::<T>()),
                )
        }

        fn unexpected_vector_value(
            expected: VecValKind,
            actual: &VectorValue,
        ) -> ParquetColumnValueError {
            ParquetColumnValueError::unexpected_vector_value(expected, actual)
        }

        fn unexpected_vector_values(
            expected: &'static [VecValKind],
            actual: &VectorValue,
        ) -> ParquetColumnValueError {
            ParquetColumnValueError::unexpected_vector_values(expected, actual)
        }
    }

    trait SizedBuilder: ArrayBuilder {
        fn buffer_size(&self) -> usize;
    }

    fn new_sized_arrow_builder(
        data_type: &ArrowDataType,
        row_capacity: usize,
    ) -> Box<dyn SizedBuilder> {
        match data_type {
            ArrowDataType::Boolean => Box::new(BooleanBuilder::with_capacity(row_capacity)),
            ArrowDataType::Int64 => Box::new(Int64Builder::with_capacity(row_capacity)),
            ArrowDataType::Float32 => Box::new(Float32Builder::with_capacity(row_capacity)),
            ArrowDataType::Float64 => Box::new(Float64Builder::with_capacity(row_capacity)),
            ArrowDataType::Date32 => Box::new(Date32Builder::with_capacity(row_capacity)),
            ArrowDataType::Timestamp(TimeUnit::Microsecond, timezone) => Box::new(
                TimestampMicrosecondBuilder::with_capacity(row_capacity).with_data_type(
                    ArrowDataType::Timestamp(TimeUnit::Microsecond, timezone.clone()),
                ),
            ),
            ArrowDataType::Utf8 => Box::new(StringBuilder::with_capacity(row_capacity, 1024)),
            ArrowDataType::LargeBinary => {
                Box::new(LargeBinaryBuilder::with_capacity(row_capacity, 1024))
            }
            ArrowDataType::Decimal128(precision, scale) => Box::new(
                Decimal128Builder::with_capacity(row_capacity)
                    .with_data_type(ArrowDataType::Decimal128(*precision, *scale)),
            ),
            _ => unreachable!("packed export validates Arrow data type before building codecs"),
        }
    }

    impl<T: ArrowPrimitiveType> SizedBuilder for PrimitiveBuilder<T> {
        fn buffer_size(&self) -> usize {
            std::mem::size_of::<Self>()
                .saturating_add(
                    self.values_slice()
                        .len()
                        .saturating_mul(std::mem::size_of::<T::Native>()),
                )
                .saturating_add(self.validity_slice().map_or(0, <[u8]>::len))
        }
    }

    impl SizedBuilder for BooleanBuilder {
        fn buffer_size(&self) -> usize {
            std::mem::size_of::<Self>()
                .saturating_add(self.values_slice().len())
                .saturating_add(self.validity_slice().map_or(0, <[u8]>::len))
        }
    }

    impl<T: ByteArrayType> SizedBuilder for GenericByteBuilder<T> {
        fn buffer_size(&self) -> usize {
            std::mem::size_of::<Self>()
                .saturating_add(self.values_slice().len())
                .saturating_add(
                    self.offsets_slice()
                        .len()
                        .saturating_mul(std::mem::size_of::<T::Offset>()),
                )
                .saturating_add(self.validity_slice().map_or(0, <[u8]>::len))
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

    fn invalid_datetime(
        value: tidb_query_datatype::codec::mysql::Time,
    ) -> ArrowValueConversionError {
        ArrowValueConversionError::InvalidDateTime(value)
    }

    fn integer_out_of_i32_range(value: impl std::fmt::Display) -> ArrowValueConversionError {
        ArrowValueConversionError::IntegerOutOfI32Range {
            value: value.to_string(),
        }
    }

    fn invalid_decimal_value(
        value: &Decimal,
        reason: impl std::fmt::Display,
    ) -> ArrowValueConversionError {
        ArrowValueConversionError::InvalidDecimalValue {
            value: value.to_string(),
            reason: reason.to_string(),
        }
    }

    pub(crate) fn datetime_micros(
        value: tidb_query_datatype::codec::mysql::Time,
    ) -> std::result::Result<i64, ArrowValueConversionError> {
        NaiveDate::from_ymd_opt(value.year() as i32, value.month(), value.day())
            .and_then(|date| {
                date.and_hms_micro_opt(value.hour(), value.minute(), value.second(), value.micro())
            })
            .map(|datetime| datetime.and_utc().timestamp_micros())
            .ok_or_else(|| invalid_datetime(value))
    }

    pub(crate) fn date_days_since_epoch(
        value: tidb_query_datatype::codec::mysql::Time,
    ) -> std::result::Result<i32, ArrowValueConversionError> {
        let date = NaiveDate::from_ymd_opt(value.year() as i32, value.month(), value.day())
            .ok_or_else(|| invalid_datetime(value))?;
        let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).expect("valid unix epoch date");
        i32::try_from(date.signed_duration_since(epoch).num_days())
            .map_err(|_| integer_out_of_i32_range(date))
    }

    fn decimal_scale_u8(
        value: &Decimal,
        scale: u32,
    ) -> std::result::Result<u8, ArrowValueConversionError> {
        u8::try_from(scale).map_err(|_| invalid_decimal_value(value, "scale does not fit u8"))
    }

    pub(crate) fn decimal_unscaled_i128(
        value: &Decimal,
        precision: u32,
        scale: u32,
    ) -> std::result::Result<i128, ArrowValueConversionError> {
        let scale = decimal_scale_u8(value, scale)?;
        let unscaled = match value.to_unscaled_u128(scale) {
            DecimalRes::Ok(value) => Ok(value),
            DecimalRes::Truncated(_) => Err(invalid_decimal_value(
                value,
                format_args!("fraction has more than {scale} significant digit(s)"),
            )),
            DecimalRes::Overflow(_) => Err(invalid_decimal_value(
                value,
                "unscaled decimal overflows u128",
            )),
        }?;
        let significant_digits = decimal_u128_digits(unscaled);
        if significant_digits > precision as usize {
            return Err(invalid_decimal_value(
                value,
                format_args!(
                    "precision {significant_digits} exceeds declared precision {precision}"
                ),
            ));
        }

        let unscaled = i128::try_from(unscaled)
            .map_err(|_| invalid_decimal_value(value, "unscaled decimal overflows i128"))?;
        if value.is_negative() {
            unscaled
                .checked_neg()
                .ok_or_else(|| invalid_decimal_value(value, "unscaled decimal overflows i128"))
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
