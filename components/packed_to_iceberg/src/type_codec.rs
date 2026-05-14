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
    use chrono::NaiveDate;
    use parquet::data_type::{
        BoolType, ByteArray, ByteArrayType, DataType as ParquetDataType, DoubleType,
        FixedLenByteArray, FixedLenByteArrayType, FloatType, Int32Type, Int64Type,
    };
    use tidb_query_datatype::codec::{
        Datum,
        mysql::{Decimal, Res as DecimalRes},
    };

    use super::*;
    use crate::{IcebergColumn, ParquetDatumExpectation, TidbDatumType};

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

    pub(crate) fn unsupported_iceberg_primitive(
        column: &IcebergColumn,
        iceberg_type: &IcebergSpecPrimitiveType,
    ) -> crate::Error {
        ParquetTypeConversionError::UnsupportedIcebergPrimitive {
            column_name: column.field.name.clone(),
            iceberg_type: iceberg_type.clone(),
        }
        .into()
    }

    fn unsupported_physical_encoding(
        column: &IcebergColumn,
        physical_type: ParquetPhysicalType,
        iceberg_type: &IcebergSpecPrimitiveType,
    ) -> crate::Error {
        ParquetTypeConversionError::UnsupportedPhysicalEncoding {
            column_name: column.field.name.clone(),
            physical_type,
            iceberg_type: iceberg_type.clone(),
        }
        .into()
    }

    fn unexpected_datum(
        column: &IcebergColumn,
        row_idx: usize,
        expected: ParquetDatumExpectation,
        actual: &Datum,
    ) -> crate::Error {
        ParquetTypeConversionError::UnexpectedDatum {
            row_idx,
            column_name: column.field.name.clone(),
            expected,
            actual: TidbDatumType::from(actual),
        }
        .into()
    }

    fn integer_out_of_range(column: &IcebergColumn, row_idx: usize, value: u64) -> crate::Error {
        ParquetTypeConversionError::IntegerOutOfRange {
            row_idx,
            column_name: column.field.name.clone(),
            value,
        }
        .into()
    }

    fn decimal_out_of_physical_range(
        column: &IcebergColumn,
        row_idx: usize,
        value: i128,
        physical_type: ParquetPhysicalType,
    ) -> crate::Error {
        ErrorKind::RawMessage(
            format_args!(
                "row {row_idx} column {} decimal value {value} does not fit parquet {physical_type} encoding",
                column.field.name
            )
            .to_string(),
        )
        .into()
    }

    fn invalid_decimal_value(
        column: &IcebergColumn,
        row_idx: usize,
        value: &Decimal,
        reason: impl std::fmt::Display,
    ) -> crate::Error {
        ErrorKind::RawMessage(
            format_args!(
                "row {row_idx} column {} has invalid decimal value {}: {reason}",
                column.field.name, value
            )
            .to_string(),
        )
        .into()
    }

    fn invalid_datetime(
        column: &IcebergColumn,
        row_idx: usize,
        value: tidb_query_datatype::codec::mysql::Time,
    ) -> crate::Error {
        ParquetTypeConversionError::InvalidDateTime {
            row_idx,
            column_name: column.field.name.clone(),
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
        column: &IcebergColumn,
        row_idx: usize,
        value: impl std::fmt::Display,
    ) -> crate::Error {
        ErrorKind::RawMessage(
            format_args!(
                "row {row_idx} column {} expected i32-compatible integer for parquet encoding, got value {value}",
                column.field.name
            )
            .to_string(),
        )
        .into()
    }

    fn datetime_micros(
        column: &IcebergColumn,
        row_idx: usize,
        value: tidb_query_datatype::codec::mysql::Time,
    ) -> Result<i64> {
        NaiveDate::from_ymd_opt(value.year() as i32, value.month(), value.day())
            .and_then(|date| {
                date.and_hms_micro_opt(value.hour(), value.minute(), value.second(), value.micro())
            })
            .map(|datetime| datetime.and_utc().timestamp_micros())
            .ok_or_else(|| invalid_datetime(column, row_idx, value))
    }

    fn date_days_since_epoch(
        column: &IcebergColumn,
        row_idx: usize,
        value: tidb_query_datatype::codec::mysql::Time,
    ) -> Result<i32> {
        let date = NaiveDate::from_ymd_opt(value.year() as i32, value.month(), value.day())
            .ok_or_else(|| invalid_datetime(column, row_idx, value))?;
        let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).expect("valid unix epoch date");
        i32::try_from(date.signed_duration_since(epoch).num_days())
            .map_err(|_| integer_out_of_i32_range(column, row_idx, date))
    }

    fn decimal_scale_u8(
        column: &IcebergColumn,
        row_idx: usize,
        value: &Decimal,
        scale: u32,
    ) -> Result<u8> {
        u8::try_from(scale)
            .map_err(|_| invalid_decimal_value(column, row_idx, value, "scale does not fit u8"))
    }

    fn decimal_unscaled_i128(
        column: &IcebergColumn,
        row_idx: usize,
        value: &Decimal,
        precision: u32,
        scale: u32,
    ) -> Result<i128> {
        let scale = decimal_scale_u8(column, row_idx, value, scale)?;
        let unscaled = match value.to_unscaled_u128(scale) {
            DecimalRes::Ok(value) => Ok(value),
            DecimalRes::Truncated(_) => Err(invalid_decimal_value(
                column,
                row_idx,
                value,
                format_args!("fraction has more than {scale} significant digit(s)"),
            )),
            DecimalRes::Overflow(_) => Err(invalid_decimal_value(
                column,
                row_idx,
                value,
                "unscaled decimal overflows u128",
            )),
        }?;
        let significant_digits = decimal_u128_digits(unscaled);
        if significant_digits > precision as usize {
            return Err(invalid_decimal_value(
                column,
                row_idx,
                value,
                format_args!(
                    "precision {significant_digits} exceeds declared precision {precision}"
                ),
            ));
        }

        let unscaled = i128::try_from(unscaled).map_err(|_| {
            invalid_decimal_value(column, row_idx, value, "unscaled decimal overflows i128")
        })?;
        if value.is_negative() {
            unscaled.checked_neg().ok_or_else(|| {
                invalid_decimal_value(column, row_idx, value, "unscaled decimal overflows i128")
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

    fn decimal_fixed_len_byte_array(
        column: &IcebergColumn,
        row_idx: usize,
        value: &Decimal,
        precision: u32,
        scale: u32,
    ) -> Result<FixedLenByteArray> {
        let byte_len = decimal_byte_len(precision);
        let bytes = decimal_unscaled_i128(column, row_idx, value, precision, scale)?.to_be_bytes();
        Ok(FixedLenByteArray::from(ByteArray::from(
            bytes[bytes.len() - byte_len..].to_vec(),
        )))
    }

    fn decimal_byte_len(precision: u32) -> usize {
        (((10.0_f64.powi(precision as i32) + 1.0).log2() + 1.0) / 8.0).ceil() as usize
    }

    pub(crate) struct ParquetVals<T: ParquetDataType> {
        present_values: Box<[T::T]>,
        def_levels: Option<Box<[i16]>>,
        value_name: &'static str,
    }

    impl<T: ParquetDataType> ParquetVals<T> {
        fn from_column(
            column: &IcebergColumn,
            value_name: &'static str,
            mut convert_present: impl FnMut(usize, &Datum) -> Result<T::T>,
        ) -> Result<Self> {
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

        pub(crate) fn as_slice(&self) -> &[T::T] {
            self.present_values.as_ref()
        }

        pub(crate) fn def_levels(&self) -> Option<&[i16]> {
            self.def_levels.as_deref()
        }

        pub(crate) fn len(&self) -> usize {
            self.present_values.len()
        }

        pub(crate) fn value_name(&self) -> &'static str {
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
        ) -> Result<()> {
            if column.field.required {
                return Err(ParquetTypeConversionError::RequiredFieldNull {
                    row_idx,
                    column_name: column.field.name.clone(),
                }
                .into());
            }
            def_levels
                .as_mut()
                .expect("optional column has def levels")
                .push(0);
            Ok(())
        }
    }

    impl TryFrom<&IcebergColumn> for ParquetVals<BoolType> {
        type Error = crate::Error;

        fn try_from(column: &IcebergColumn) -> std::result::Result<Self, Self::Error> {
            match primitive_type(&column.field)? {
                IcebergSpecPrimitiveType::Boolean => {
                    Self::from_column(column, "boolean", |row_idx, value| match value {
                        Datum::I64(0) | Datum::U64(0) => Ok(false),
                        Datum::I64(1) | Datum::U64(1) => Ok(true),
                        other => Err(unexpected_datum(
                            column,
                            row_idx,
                            ParquetDatumExpectation::Boolean,
                            other,
                        )),
                    })
                }
                other => Err(unsupported_physical_encoding(
                    column,
                    ParquetPhysicalType::Bool,
                    other,
                )),
            }
        }
    }

    impl TryFrom<&IcebergColumn> for ParquetVals<Int32Type> {
        type Error = crate::Error;

        fn try_from(column: &IcebergColumn) -> std::result::Result<Self, Self::Error> {
            match primitive_type(&column.field)? {
                IcebergSpecPrimitiveType::Int => {
                    Self::from_column(column, "int", |row_idx, value| match value {
                        Datum::I64(value) => i32::try_from(*value)
                            .map_err(|_| integer_out_of_i32_range(column, row_idx, *value)),
                        Datum::U64(value) => i32::try_from(*value)
                            .map_err(|_| integer_out_of_i32_range(column, row_idx, *value)),
                        other => Err(unexpected_datum(
                            column,
                            row_idx,
                            ParquetDatumExpectation::Integer,
                            other,
                        )),
                    })
                }
                IcebergSpecPrimitiveType::Decimal { precision, scale }
                    if decimal_physical_type(*precision) == Some(ParquetPhysicalType::Int32) =>
                {
                    Self::from_column(column, "decimal", |row_idx, value| match value {
                        Datum::Dec(value) => {
                            let unscaled =
                                decimal_unscaled_i128(column, row_idx, value, *precision, *scale)?;
                            i32::try_from(unscaled).map_err(|_| {
                                decimal_out_of_physical_range(
                                    column,
                                    row_idx,
                                    unscaled,
                                    ParquetPhysicalType::Int32,
                                )
                            })
                        }
                        other => Err(unexpected_datum(
                            column,
                            row_idx,
                            ParquetDatumExpectation::Decimal,
                            other,
                        )),
                    })
                }
                IcebergSpecPrimitiveType::Date => {
                    Self::from_column(column, "date", |row_idx, value| match value {
                        Datum::Time(value) => date_days_since_epoch(column, row_idx, *value),
                        other => Err(unexpected_datum(
                            column,
                            row_idx,
                            ParquetDatumExpectation::Date,
                            other,
                        )),
                    })
                }
                other => Err(unsupported_physical_encoding(
                    column,
                    ParquetPhysicalType::Int32,
                    other,
                )),
            }
        }
    }

    impl TryFrom<&IcebergColumn> for ParquetVals<Int64Type> {
        type Error = crate::Error;

        fn try_from(column: &IcebergColumn) -> std::result::Result<Self, Self::Error> {
            match primitive_type(&column.field)? {
                IcebergSpecPrimitiveType::Long => {
                    Self::from_column(column, "long", |row_idx, value| match value {
                        Datum::I64(value) => Ok(*value),
                        Datum::U64(value) => i64::try_from(*value)
                            .map_err(|_| integer_out_of_range(column, row_idx, *value)),
                        Datum::Dur(value) => Ok(value.to_nanos()),
                        other => Err(unexpected_datum(
                            column,
                            row_idx,
                            ParquetDatumExpectation::Integer,
                            other,
                        )),
                    })
                }
                IcebergSpecPrimitiveType::Decimal { precision, scale }
                    if decimal_physical_type(*precision) == Some(ParquetPhysicalType::Int64) =>
                {
                    Self::from_column(column, "decimal", |row_idx, value| match value {
                        Datum::Dec(value) => {
                            let unscaled =
                                decimal_unscaled_i128(column, row_idx, value, *precision, *scale)?;
                            i64::try_from(unscaled).map_err(|_| {
                                decimal_out_of_physical_range(
                                    column,
                                    row_idx,
                                    unscaled,
                                    ParquetPhysicalType::Int64,
                                )
                            })
                        }
                        other => Err(unexpected_datum(
                            column,
                            row_idx,
                            ParquetDatumExpectation::Decimal,
                            other,
                        )),
                    })
                }
                IcebergSpecPrimitiveType::Time => {
                    Self::from_column(column, "time", |row_idx, value| match value {
                        Datum::Dur(value) => Ok(value.to_micros()),
                        other => Err(unexpected_datum(
                            column,
                            row_idx,
                            ParquetDatumExpectation::Datetime,
                            other,
                        )),
                    })
                }
                IcebergSpecPrimitiveType::Timestamp | IcebergSpecPrimitiveType::Timestamptz => {
                    Self::from_column(column, "datetime", |row_idx, value| match value {
                        Datum::Time(value) => datetime_micros(column, row_idx, *value),
                        other => Err(unexpected_datum(
                            column,
                            row_idx,
                            ParquetDatumExpectation::Datetime,
                            other,
                        )),
                    })
                }
                other => Err(unsupported_physical_encoding(
                    column,
                    ParquetPhysicalType::Int64,
                    other,
                )),
            }
        }
    }

    impl TryFrom<&IcebergColumn> for ParquetVals<FloatType> {
        type Error = crate::Error;

        fn try_from(column: &IcebergColumn) -> std::result::Result<Self, Self::Error> {
            match primitive_type(&column.field)? {
                IcebergSpecPrimitiveType::Float => {
                    Self::from_column(column, "float", |row_idx, value| match value {
                        Datum::F64(value) => Ok(*value as f32),
                        other => Err(unexpected_datum(
                            column,
                            row_idx,
                            ParquetDatumExpectation::Floating,
                            other,
                        )),
                    })
                }
                other => Err(unsupported_physical_encoding(
                    column,
                    ParquetPhysicalType::Float,
                    other,
                )),
            }
        }
    }

    impl TryFrom<&IcebergColumn> for ParquetVals<DoubleType> {
        type Error = crate::Error;

        fn try_from(column: &IcebergColumn) -> std::result::Result<Self, Self::Error> {
            match primitive_type(&column.field)? {
                IcebergSpecPrimitiveType::Double => {
                    Self::from_column(column, "double", |row_idx, value| match value {
                        Datum::F64(value) => Ok(*value),
                        other => Err(unexpected_datum(
                            column,
                            row_idx,
                            ParquetDatumExpectation::Floating,
                            other,
                        )),
                    })
                }
                other => Err(unsupported_physical_encoding(
                    column,
                    ParquetPhysicalType::Double,
                    other,
                )),
            }
        }
    }

    impl TryFrom<&IcebergColumn> for ParquetVals<FixedLenByteArrayType> {
        type Error = crate::Error;

        fn try_from(column: &IcebergColumn) -> std::result::Result<Self, Self::Error> {
            match primitive_type(&column.field)? {
                IcebergSpecPrimitiveType::Decimal { precision, scale }
                    if decimal_physical_type(*precision)
                        == Some(ParquetPhysicalType::FixedLenByteArray) =>
                {
                    Self::from_column(column, "decimal", |row_idx, value| match value {
                        Datum::Dec(value) => {
                            decimal_fixed_len_byte_array(column, row_idx, value, *precision, *scale)
                        }
                        other => Err(unexpected_datum(
                            column,
                            row_idx,
                            ParquetDatumExpectation::Decimal,
                            other,
                        )),
                    })
                }
                other => Err(unsupported_physical_encoding(
                    column,
                    ParquetPhysicalType::FixedLenByteArray,
                    other,
                )),
            }
        }
    }

    impl TryFrom<&IcebergColumn> for ParquetVals<ByteArrayType> {
        type Error = crate::Error;

        fn try_from(column: &IcebergColumn) -> std::result::Result<Self, Self::Error> {
            match primitive_type(&column.field)? {
                IcebergSpecPrimitiveType::String => {
                    Self::from_column(column, "string", |row_idx, value| match value {
                        Datum::I64(value) => Ok(ByteArray::from(value.to_string().as_str())),
                        Datum::U64(value) => Ok(ByteArray::from(value.to_string().as_str())),
                        Datum::F64(value) => Ok(ByteArray::from(value.to_string().as_str())),
                        Datum::Dur(value) => Ok(ByteArray::from(value.to_string().as_str())),
                        Datum::Bytes(value) => {
                            let value = String::from_utf8_lossy(value);
                            Ok(ByteArray::from(value.as_ref()))
                        }
                        Datum::Dec(value) => Ok(ByteArray::from(value.to_string().as_str())),
                        Datum::Time(value) => Ok(ByteArray::from(value.to_string().as_str())),
                        Datum::Json(value) => Ok(ByteArray::from(value.to_string().as_str())),
                        Datum::VectorFloat32(value) => {
                            Ok(ByteArray::from(value.to_string().as_str()))
                        }
                        Datum::Enum(value) => Ok(ByteArray::from(value.to_string().as_str())),
                        Datum::Set(value) => Ok(ByteArray::from(value.to_string().as_str())),
                        other => Err(unexpected_datum(
                            column,
                            row_idx,
                            ParquetDatumExpectation::StringCompatible,
                            other,
                        )),
                    })
                }
                IcebergSpecPrimitiveType::Binary => {
                    Self::from_column(column, "binary", |row_idx, value| match value {
                        Datum::Bytes(value) => Ok(ByteArray::from(value.as_slice())),
                        other => Err(unexpected_datum(
                            column,
                            row_idx,
                            ParquetDatumExpectation::BinaryCompatible,
                            other,
                        )),
                    })
                }
                other => Err(unsupported_physical_encoding(
                    column,
                    ParquetPhysicalType::ByteArray,
                    other,
                )),
            }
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
