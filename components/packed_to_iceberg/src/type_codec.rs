// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! TiDB column metadata and decoded vectors to canonical Arrow conversion.
//!
//! | TiDB type(s) | Canonical Arrow type |
//! | --- | --- |
//! | signed `TINYINT`, `SMALLINT`, `MEDIUMINT`/`INT`, `BIGINT` | `Int8`, `Int16`, `Int32`, `Int64` |
//! | unsigned integer families | `UInt8`, `UInt16`, `UInt32`, `UInt64` |
//! | `YEAR` | `UInt16` |
//! | `FLOAT`, `DOUBLE` | `Float32`, `Float64` |
//! | `DECIMAL(p, s)` | `Decimal128` through precision 38, otherwise `Decimal256` |
//! | `DATE`, `NEWDATE` | `Date32` |
//! | `DATETIME`, `TIMESTAMP` | microsecond timestamp without timezone, or with UTC |
//! | `TIME`/`DURATION` | `Duration(Nanosecond)` |
//! | `BIT(1)`, `BIT(n > 1)` | `Boolean`, `FixedSizeBinary(ceil(n / 8))` |
//! | text and binary string families | Arrow UTF-8 and binary families |
//! | `ENUM`, `SET` | `Dictionary(UInt16, Utf8)`, `List<Utf8>` |
//! | `JSON`, `GEOMETRY` | marked UTF-8 JSON, opaque binary |
//! | `VECTOR FLOAT32(n)` | `FixedSizeList<Float32, n>` |

pub(crate) mod arrow {
    use std::{borrow::Cow, collections::HashMap, str, sync::Arc};

    use ::schema::schema::ColumnInfo as TiDbColumnInfo;
    use arrow_array::{
        ArrayRef,
        builder::{
            ArrayBuilder, BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder,
            Decimal256Builder, DurationNanosecondBuilder, FixedSizeBinaryBuilder,
            FixedSizeListBuilder, Float32Builder, Float64Builder, GenericByteBuilder, Int8Builder,
            Int16Builder, Int32Builder, Int64Builder, LargeBinaryBuilder, LargeStringBuilder,
            ListBuilder, NullBuilder, PrimitiveBuilder, StringBuilder, StringDictionaryBuilder,
            TimestampMicrosecondBuilder, UInt8Builder, UInt16Builder, UInt32Builder, UInt64Builder,
        },
        types::{ArrowPrimitiveType, ByteArrayType, UInt16Type},
    };
    use arrow_buffer::i256;
    use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, TimeUnit};
    use chrono::NaiveDate;
    use tidb_query_datatype::{
        Charset, Collation, EvalType, FieldTypeAccessor, FieldTypeFlag, FieldTypeTp,
        UNSPECIFIED_LENGTH,
        codec::{
            collation::{
                Encoding,
                encoding::{EncodingGb18030, EncodingGbk},
            },
            convert::ToStringValue,
            data_type::{ChunkRef, ScalarValueRef, VectorValue},
            mysql::{Decimal, Res as DecimalRes},
        },
    };

    use crate::{
        ErrorKind, ParquetTypeConversionError, Result, ResultContext,
        error::{ArrowValueConversionError, VecValKind},
    };

    pub(crate) const TIDB_BIT_WIDTH_META_KEY: &str = "tidb.bit_width";
    pub(crate) const TIDB_ENUM_VALUES_META_KEY: &str = "tidb.enum_values";
    pub(crate) const TIDB_SET_VALUES_META_KEY: &str = "tidb.set_values";
    pub(crate) const TIDB_LOGICAL_TYPE_META_KEY: &str = "tidb.logical_type";

    /// Build one canonical Arrow field directly from TiDB column metadata.
    pub(crate) fn canonical_arrow_field(
        column: &TiDbColumnInfo,
        field_type: &tipb::ColumnInfo,
    ) -> Result<ArrowField> {
        let mut metadata = HashMap::new();
        let data_type = match field_type.tp() {
            FieldTypeTp::Tiny => integer_data_type(field_type.is_unsigned(), 8),
            FieldTypeTp::Short => integer_data_type(field_type.is_unsigned(), 16),
            FieldTypeTp::Int24 | FieldTypeTp::Long => {
                integer_data_type(field_type.is_unsigned(), 32)
            }
            FieldTypeTp::LongLong => integer_data_type(field_type.is_unsigned(), 64),
            FieldTypeTp::Year => ArrowDataType::UInt16,
            FieldTypeTp::Float => ArrowDataType::Float32,
            FieldTypeTp::Double => ArrowDataType::Float64,
            FieldTypeTp::Null => ArrowDataType::Null,
            FieldTypeTp::Date | FieldTypeTp::NewDate => ArrowDataType::Date32,
            FieldTypeTp::DateTime => ArrowDataType::Timestamp(TimeUnit::Microsecond, None),
            FieldTypeTp::Timestamp => {
                ArrowDataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
            }
            FieldTypeTp::Duration => ArrowDataType::Duration(TimeUnit::Nanosecond),
            FieldTypeTp::Bit => bit_data_type(&column.name.o, field_type, &mut metadata)?,
            FieldTypeTp::NewDecimal => decimal_data_type(&column.name.o, field_type)?,
            FieldTypeTp::VarChar
            | FieldTypeTp::VarString
            | FieldTypeTp::String
            | FieldTypeTp::TinyBlob
            | FieldTypeTp::MediumBlob
            | FieldTypeTp::LongBlob
            | FieldTypeTp::Blob => string_data_type(&column.name.o, field_type)?,
            FieldTypeTp::Enum => {
                metadata.insert(
                    TIDB_ENUM_VALUES_META_KEY.to_owned(),
                    serde_json::to_string(column.field_type.elems.as_deref().unwrap_or_default())
                        .with_context(format_args!(
                        "failed to encode ENUM members for column {}",
                        column.name.o
                    ))?,
                );
                ArrowDataType::Dictionary(
                    Box::new(ArrowDataType::UInt16),
                    Box::new(ArrowDataType::Utf8),
                )
            }
            FieldTypeTp::Set => {
                metadata.insert(
                    TIDB_SET_VALUES_META_KEY.to_owned(),
                    serde_json::to_string(column.field_type.elems.as_deref().unwrap_or_default())
                        .with_context(format_args!(
                        "failed to encode SET members for column {}",
                        column.name.o
                    ))?,
                );
                ArrowDataType::List(Arc::new(ArrowField::new(
                    "item",
                    ArrowDataType::Utf8,
                    false,
                )))
            }
            FieldTypeTp::Json => {
                metadata.insert(TIDB_LOGICAL_TYPE_META_KEY.to_owned(), "json".to_owned());
                ArrowDataType::Utf8
            }
            FieldTypeTp::Geometry => {
                metadata.insert(TIDB_LOGICAL_TYPE_META_KEY.to_owned(), "geometry".to_owned());
                ArrowDataType::Binary
            }
            FieldTypeTp::TiDbVectorFloat32 => {
                let dimension = required_positive_i32(
                    &column.name.o,
                    "VECTOR FLOAT32 dimension",
                    field_type.flen(),
                )?;
                ArrowDataType::FixedSizeList(
                    Arc::new(ArrowField::new("item", ArrowDataType::Float32, false)),
                    dimension,
                )
            }
            FieldTypeTp::Unspecified => {
                return Err(unsupported_tidb_type(&column.name.o, field_type.tp()));
            }
        };

        Ok(ArrowField::new(
            &column.name.o,
            data_type,
            !field_type.flag().contains(FieldTypeFlag::NOT_NULL),
        )
        .with_metadata(metadata))
    }

    fn integer_data_type(unsigned: bool, bits: u8) -> ArrowDataType {
        match (unsigned, bits) {
            (false, 8) => ArrowDataType::Int8,
            (false, 16) => ArrowDataType::Int16,
            (false, 32) => ArrowDataType::Int32,
            (false, 64) => ArrowDataType::Int64,
            (true, 8) => ArrowDataType::UInt8,
            (true, 16) => ArrowDataType::UInt16,
            (true, 32) => ArrowDataType::UInt32,
            (true, 64) => ArrowDataType::UInt64,
            _ => unreachable!("packed export uses known MySQL integer widths"),
        }
    }

    fn bit_data_type(
        column_name: &str,
        field_type: &dyn FieldTypeAccessor,
        metadata: &mut HashMap<String, String>,
    ) -> Result<ArrowDataType> {
        let width = match field_type.flen() {
            UNSPECIFIED_LENGTH | 0 => 1,
            width if (1..=64).contains(&width) => width,
            width => {
                return Err(ErrorKind::RawMessage(
                    format_args!("column {column_name} has invalid BIT width {width}").to_string(),
                )
                .into());
            }
        };
        metadata.insert(TIDB_BIT_WIDTH_META_KEY.to_owned(), width.to_string());
        if width == 1 {
            Ok(ArrowDataType::Boolean)
        } else {
            Ok(ArrowDataType::FixedSizeBinary(
                i32::try_from((width + 7) / 8).expect("BIT width is at most 64"),
            ))
        }
    }

    fn decimal_data_type(
        column_name: &str,
        field_type: &dyn FieldTypeAccessor,
    ) -> Result<ArrowDataType> {
        let precision = field_type.flen();
        let scale = field_type.decimal();
        if !(1..=65).contains(&precision) {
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
        let precision = u8::try_from(precision).expect("validated TiDB decimal precision");
        let scale = i8::try_from(scale).expect("validated TiDB decimal scale");
        if precision <= 38 {
            Ok(ArrowDataType::Decimal128(precision, scale))
        } else {
            Ok(ArrowDataType::Decimal256(precision, scale))
        }
    }

    fn string_data_type(
        column_name: &str,
        field_type: &dyn FieldTypeAccessor,
    ) -> Result<ArrowDataType> {
        if field_type.is_binary_string_like() {
            return match field_type.tp() {
                FieldTypeTp::String if field_type.flen() > 0 => Ok(ArrowDataType::FixedSizeBinary(
                    required_positive_i32(column_name, "fixed binary length", field_type.flen())?,
                )),
                FieldTypeTp::LongBlob => Ok(ArrowDataType::LargeBinary),
                _ => Ok(ArrowDataType::Binary),
            };
        }

        if field_type.tp() == FieldTypeTp::LongBlob {
            Ok(ArrowDataType::LargeUtf8)
        } else {
            Ok(ArrowDataType::Utf8)
        }
    }

    fn required_positive_i32(column_name: &str, description: &str, value: isize) -> Result<i32> {
        if value <= 0 {
            return Err(ErrorKind::RawMessage(
                format_args!("column {column_name} has invalid {description} {value}").to_string(),
            )
            .into());
        }
        i32::try_from(value).map_err(|_| {
            ErrorKind::RawMessage(
                format_args!("column {column_name} {description} {value} exceeds Arrow i32 limit")
                    .to_string(),
            )
            .into()
        })
    }

    fn unsupported_tidb_type(column_name: &str, tp: FieldTypeTp) -> crate::Error {
        ErrorKind::RawMessage(
            format_args!("column {column_name} has unsupported TiDB type {tp:?} for Arrow export")
                .to_string(),
        )
        .into()
    }

    /// Precompiled source metadata and Arrow target for one column.
    #[derive(Clone, Debug, PartialEq)]
    pub(crate) struct ArrowColumnCodec {
        field: ArrowField,
        source_type: FieldTypeTp,
        text_charset: Option<Charset>,
        domain_values: Arc<[String]>,
    }

    impl ArrowColumnCodec {
        pub(crate) fn from_arrow_field(
            field: &ArrowField,
            column: &TiDbColumnInfo,
            field_type: &tipb::ColumnInfo,
        ) -> Result<Self> {
            validate_supported_arrow_data_type(field)?;
            let source_type = field_type.tp();
            EvalType::try_from(source_type).map_err(|err| {
                ErrorKind::RawMessage(
                    format_args!(
                        "column {} has TiDB type {source_type:?}, which tidb_query executors cannot decode for Arrow export: {err}",
                        column.name.o
                    )
                    .to_string(),
                )
            })?;
            let text_charset = if matches!(
                field.data_type(),
                ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Dictionary(_, _)
            ) || field_type.tp() == FieldTypeTp::Set
            {
                Some(column_charset(column, field_type)?)
            } else {
                None
            };
            let domain_values: Arc<[String]> =
                column.field_type.elems.clone().unwrap_or_default().into();
            match source_type {
                FieldTypeTp::Enum if domain_values.len() > u16::MAX as usize => {
                    return Err(ErrorKind::RawMessage(
                        format_args!(
                            "column {} has {} ENUM members; Arrow UInt16 dictionary keys support at most {}",
                            column.name.o,
                            domain_values.len(),
                            u16::MAX
                        )
                        .to_string(),
                    )
                    .into());
                }
                FieldTypeTp::Set if domain_values.len() > 64 => {
                    return Err(ErrorKind::RawMessage(
                        format_args!(
                            "column {} has {} SET members; TiDB SET supports at most 64",
                            column.name.o,
                            domain_values.len()
                        )
                        .to_string(),
                    )
                    .into());
                }
                _ => {}
            }
            Ok(Self {
                field: field.clone(),
                source_type,
                text_charset,
                domain_values,
            })
        }

        fn required(&self) -> bool {
            !self.field.is_nullable()
        }

        pub(crate) fn data_type(&self) -> &ArrowDataType {
            self.field.data_type()
        }
    }

    fn column_charset(
        column: &TiDbColumnInfo,
        field_type: &dyn FieldTypeAccessor,
    ) -> Result<Charset> {
        if !column.field_type.charset.is_empty() {
            return Charset::from_name(&column.field_type.charset).map_err(|err| {
                ErrorKind::RawMessage(
                    format_args!(
                        "column {} has invalid TiDB charset {}: {err}",
                        column.name.o, column.field_type.charset
                    )
                    .to_string(),
                )
                .into()
            });
        }

        Ok(
            match field_type.collation().unwrap_or(Collation::Utf8Mb4Bin) {
                Collation::Binary => Charset::Binary,
                Collation::Latin1Bin => Charset::Latin1,
                Collation::GbkBin | Collation::GbkChineseCi => Charset::Gbk,
                Collation::Gb18030Bin | Collation::Gb18030ChineseCi => Charset::Gb18030,
                _ => Charset::Utf8Mb4,
            },
        )
    }

    /// Incremental builder receiving decoded TiDB vectors.
    pub(crate) struct ArrowColumnBuilder {
        codec: Arc<ArrowColumnCodec>,
        builder: Box<dyn SizedBuilder>,
    }

    impl ArrowColumnBuilder {
        pub(crate) fn new(codec: Arc<ArrowColumnCodec>, row_capacity: usize) -> Self {
            let builder = new_sized_arrow_builder(&codec, row_capacity);
            Self { codec, builder }
        }

        pub(crate) fn append_vector_values(
            &mut self,
            logical_rows: &[usize],
            values: &VectorValue,
        ) -> Result<()> {
            let required = self.codec.required();
            let column_name = self.codec.field.name().to_owned();
            let target_data_type = self.codec.data_type().clone();

            macro_rules! for_vec_values {
                ($columnar_values:expr, | $value:ident | $body:block) => {{
                    for &physical_row in logical_rows {
                        let $value = match $columnar_values.get_option_ref(physical_row) {
                            Some(value) => Some(value),
                            None if required => {
                                return Err(ParquetTypeConversionError::RequiredFieldNull {
                                    column_name: column_name.clone(),
                                }
                                .into());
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
                        return Err(unexpected_vector_value(
                            &column_name,
                            &[VecValKind::$variant],
                            actual,
                        ));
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

            macro_rules! append_integer {
                ($builder_type:ty, | $value:ident | $mapped:expr) => {{
                    let builder = self.downcast_builder_mut::<$builder_type>()?;
                    let values = must_be!(values, Int);
                    for_vec_values!(values, |value| {
                        match value {
                            Some($value) => {
                                let mapped = ($mapped).map_err(|_| {
                                    integer_out_of_range(&column_name, *$value, &target_data_type)
                                })?;
                                builder.append_value(mapped);
                            }
                            None => builder.append_null(),
                        }
                    })
                }};
            }

            match target_data_type.clone() {
                ArrowDataType::Null => {
                    let builder = self.downcast_builder_mut::<NullBuilder>()?;
                    for &physical_row in logical_rows {
                        if !scalar_is_null(values.get_scalar_ref(physical_row)) {
                            return Err(ErrorKind::RawMessage(
                                format_args!(
                                    "column {column_name} has a non-null value for Arrow Null type"
                                )
                                .to_string(),
                            )
                            .into());
                        }
                        builder.append_null();
                    }
                    Ok(())
                }
                ArrowDataType::Boolean => {
                    let builder = self.downcast_builder_mut::<BooleanBuilder>()?;
                    let values = must_be!(values, Int);
                    for_vec_values!(values, |value| {
                        match value {
                            Some(0) => builder.append_value(false),
                            Some(1) => builder.append_value(true),
                            Some(value) => {
                                return Err(ErrorKind::RawMessage(
                                    format_args!(
                                        "column {column_name} has invalid BIT(1) value {value}"
                                    )
                                    .to_string(),
                                )
                                .into());
                            }
                            None => builder.append_null(),
                        }
                    })
                }
                ArrowDataType::Int8 => append_integer!(Int8Builder, |value| i8::try_from(*value)),
                ArrowDataType::Int16 => {
                    append_integer!(Int16Builder, |value| i16::try_from(*value))
                }
                ArrowDataType::Int32 => {
                    append_integer!(Int32Builder, |value| i32::try_from(*value))
                }
                ArrowDataType::Int64 => {
                    let builder = self.downcast_builder_mut::<Int64Builder>()?;
                    let values = must_be!(values, Int);
                    for_vec_values!(values, |value| {
                        append_mapped!(builder, |value| *value);
                    })
                }
                ArrowDataType::UInt8 => {
                    append_integer!(UInt8Builder, |value| u8::try_from(*value as u64))
                }
                ArrowDataType::UInt16 => {
                    append_integer!(UInt16Builder, |value| u16::try_from(*value as u64))
                }
                ArrowDataType::UInt32 => {
                    append_integer!(UInt32Builder, |value| u32::try_from(*value as u64))
                }
                ArrowDataType::UInt64 => {
                    let builder = self.downcast_builder_mut::<UInt64Builder>()?;
                    let values = must_be!(values, Int);
                    for_vec_values!(values, |value| {
                        append_mapped!(builder, |value| *value as u64);
                    })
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
                        match value {
                            Some(value) => builder.append_value(
                                date_days_since_epoch(*value)
                                    .map_err(|err| value_conversion_error(&column_name, err))?,
                            ),
                            None => builder.append_null(),
                        }
                    })
                }
                ArrowDataType::Timestamp(TimeUnit::Microsecond, _) => {
                    let builder = self.downcast_builder_mut::<TimestampMicrosecondBuilder>()?;
                    let values = must_be!(values, DateTime);
                    for_vec_values!(values, |value| {
                        match value {
                            Some(value) => builder.append_value(
                                datetime_micros(*value)
                                    .map_err(|err| value_conversion_error(&column_name, err))?,
                            ),
                            None => builder.append_null(),
                        }
                    })
                }
                ArrowDataType::Duration(TimeUnit::Nanosecond) => {
                    let builder = self.downcast_builder_mut::<DurationNanosecondBuilder>()?;
                    let values = must_be!(values, Duration);
                    for_vec_values!(values, |value| {
                        append_mapped!(builder, |value| value.to_nanos());
                    })
                }
                ArrowDataType::Utf8 => {
                    let charset = self.codec.text_charset;
                    let source_type = self.codec.source_type;
                    let builder = self.downcast_builder_mut::<StringBuilder>()?;
                    append_utf8_values(
                        builder,
                        logical_rows,
                        values,
                        required,
                        &column_name,
                        source_type,
                        charset,
                    )
                }
                ArrowDataType::LargeUtf8 => {
                    let charset = self.codec.text_charset;
                    let source_type = self.codec.source_type;
                    let builder = self.downcast_builder_mut::<LargeStringBuilder>()?;
                    append_utf8_values(
                        builder,
                        logical_rows,
                        values,
                        required,
                        &column_name,
                        source_type,
                        charset,
                    )
                }
                ArrowDataType::Binary => {
                    let builder = self.downcast_builder_mut::<BinaryBuilder>()?;
                    let values = must_be!(values, Bytes);
                    for_vec_values!(values, |value| {
                        append_mapped!(builder, |value| value);
                    })
                }
                ArrowDataType::LargeBinary => {
                    let builder = self.downcast_builder_mut::<LargeBinaryBuilder>()?;
                    let values = must_be!(values, Bytes);
                    for_vec_values!(values, |value| {
                        append_mapped!(builder, |value| value);
                    })
                }
                ArrowDataType::FixedSizeBinary(byte_width) => {
                    let source_type = self.codec.source_type;
                    let bit_width = self.codec.field.metadata().get(TIDB_BIT_WIDTH_META_KEY).map(
                        |width| {
                            width.parse::<u32>().map_err(|err| -> crate::Error {
                                ErrorKind::RawMessage(
                                    format_args!(
                                        "column {column_name} has invalid BIT width metadata {width}: {err}"
                                    )
                                    .to_string(),
                                )
                                .into()
                            })
                        },
                    ).transpose()?;
                    let builder = self.downcast_builder_mut::<FixedSizeBinaryBuilder>()?;
                    match source_type {
                        FieldTypeTp::Bit => {
                            let values = must_be!(values, Int);
                            let bit_width = bit_width.expect("BIT field has width metadata");
                            for_vec_values!(values, |value| {
                                match value {
                                    Some(value) => {
                                        let bytes = bit_value_bytes(
                                            *value as u64,
                                            bit_width,
                                            byte_width,
                                            &column_name,
                                        )?;
                                        builder.append_value(bytes).map_err(|err| {
                                            arrow_builder_error(&column_name, err)
                                        })?;
                                    }
                                    None => builder.append_null(),
                                }
                            })
                        }
                        _ => {
                            let values = must_be!(values, Bytes);
                            for_vec_values!(values, |value| {
                                match value {
                                    Some(value) => builder
                                        .append_value(value)
                                        .map_err(|err| arrow_builder_error(&column_name, err))?,
                                    None => builder.append_null(),
                                }
                            })
                        }
                    }
                }
                ArrowDataType::Decimal128(precision, scale) => {
                    let builder = self.downcast_builder_mut::<Decimal128Builder>()?;
                    let values = must_be!(values, Decimal);
                    for_vec_values!(values, |value| {
                        match value {
                            Some(value) => {
                                let scale = u32::try_from(scale).map_err(|_| {
                                    invalid_decimal_error(
                                        &column_name,
                                        value,
                                        "scale cannot be negative",
                                    )
                                })?;
                                builder.append_value(
                                    decimal_unscaled_i128(value, precision.into(), scale)
                                        .map_err(|err| value_conversion_error(&column_name, err))?,
                                );
                            }
                            None => builder.append_null(),
                        }
                    })
                }
                ArrowDataType::Decimal256(precision, scale) => {
                    let builder = self.downcast_builder_mut::<Decimal256Builder>()?;
                    let values = must_be!(values, Decimal);
                    for_vec_values!(values, |value| {
                        match value {
                            Some(value) => {
                                let scale = u32::try_from(scale).map_err(|_| {
                                    invalid_decimal_error(
                                        &column_name,
                                        value,
                                        "scale cannot be negative",
                                    )
                                })?;
                                builder.append_value(
                                    decimal_unscaled_i256(value, precision.into(), scale)
                                        .map_err(|err| value_conversion_error(&column_name, err))?,
                                );
                            }
                            None => builder.append_null(),
                        }
                    })
                }
                ArrowDataType::Dictionary(key, value)
                    if key.as_ref() == &ArrowDataType::UInt16
                        && value.as_ref() == &ArrowDataType::Utf8 =>
                {
                    let charset = self.codec.text_charset.expect("ENUM has a charset");
                    let builder =
                        self.downcast_builder_mut::<StringDictionaryBuilder<UInt16Type>>()?;
                    let values = must_be!(values, Enum);
                    for_vec_values!(values, |value| {
                        match value {
                            Some(value) => {
                                let text = decode_text(charset, value.name())
                                    .map_err(|reason| invalid_text_error(&column_name, reason))?;
                                builder
                                    .append(text.as_ref())
                                    .map_err(|err| arrow_builder_error(&column_name, err))?;
                            }
                            None => builder.append_null(),
                        }
                    })
                }
                ArrowDataType::List(element) if element.data_type() == &ArrowDataType::Utf8 => {
                    let domain_values = self.codec.domain_values.clone();
                    let builder = self.downcast_builder_mut::<ListBuilder<StringBuilder>>()?;
                    let values = must_be!(values, Set);
                    for_vec_values!(values, |value| {
                        match value {
                            Some(value) => {
                                for (index, member) in domain_values.iter().enumerate() {
                                    if value.is_set(index) {
                                        builder.values().append_value(member);
                                    }
                                }
                                builder.append(true);
                            }
                            None => builder.append(false),
                        }
                    })
                }
                ArrowDataType::FixedSizeList(element, dimension)
                    if element.data_type() == &ArrowDataType::Float32 =>
                {
                    let builder =
                        self.downcast_builder_mut::<FixedSizeListBuilder<Float32Builder>>()?;
                    let values = must_be!(values, VectorFloat32);
                    for_vec_values!(values, |value| {
                        match value {
                            Some(value) => {
                                if value.len() != dimension as usize {
                                    return Err(ErrorKind::RawMessage(
                                        format_args!(
                                            "column {column_name} has vector dimension {}, expected {dimension}",
                                            value.len()
                                        )
                                        .to_string(),
                                    )
                                    .into());
                                }
                                builder.values().append_slice(value.data());
                                builder.append(true);
                            }
                            None => {
                                for _ in 0..dimension {
                                    builder.values().append_value(0.0);
                                }
                                builder.append(false);
                            }
                        }
                    })
                }
                other => Err(ErrorKind::RawMessage(
                    format_args!(
                        "column {column_name} has unsupported canonical Arrow type {other:?}"
                    )
                    .to_string(),
                )
                .into()),
            }
        }

        pub(crate) fn finish(&mut self) -> ArrayRef {
            self.builder.finish()
        }

        pub(crate) fn estimated_memory_bytes(&self) -> usize {
            self.builder
                .buffer_size(self.codec.data_type(), &self.codec.domain_values)
        }

        fn downcast_builder_mut<T: 'static>(&mut self) -> Result<&mut T> {
            self.builder
                .as_any_mut()
                .downcast_mut::<T>()
                .ok_or_else(|| {
                    ErrorKind::RawMessage(
                        format_args!(
                            "internal Arrow builder mismatch for column {}: expected {}",
                            self.codec.field.name(),
                            std::any::type_name::<T>()
                        )
                        .to_string(),
                    )
                    .into()
                })
        }
    }

    fn new_sized_arrow_builder(
        codec: &ArrowColumnCodec,
        row_capacity: usize,
    ) -> Box<dyn SizedBuilder> {
        match codec.data_type() {
            ArrowDataType::Null => Box::new(NullBuilder::new()),
            ArrowDataType::Boolean => Box::new(BooleanBuilder::with_capacity(row_capacity)),
            ArrowDataType::Int8 => Box::new(Int8Builder::with_capacity(row_capacity)),
            ArrowDataType::Int16 => Box::new(Int16Builder::with_capacity(row_capacity)),
            ArrowDataType::Int32 => Box::new(Int32Builder::with_capacity(row_capacity)),
            ArrowDataType::Int64 => Box::new(Int64Builder::with_capacity(row_capacity)),
            ArrowDataType::UInt8 => Box::new(UInt8Builder::with_capacity(row_capacity)),
            ArrowDataType::UInt16 => Box::new(UInt16Builder::with_capacity(row_capacity)),
            ArrowDataType::UInt32 => Box::new(UInt32Builder::with_capacity(row_capacity)),
            ArrowDataType::UInt64 => Box::new(UInt64Builder::with_capacity(row_capacity)),
            ArrowDataType::Float32 => Box::new(Float32Builder::with_capacity(row_capacity)),
            ArrowDataType::Float64 => Box::new(Float64Builder::with_capacity(row_capacity)),
            ArrowDataType::Date32 => Box::new(Date32Builder::with_capacity(row_capacity)),
            ArrowDataType::Timestamp(TimeUnit::Microsecond, timezone) => Box::new(
                TimestampMicrosecondBuilder::with_capacity(row_capacity).with_data_type(
                    ArrowDataType::Timestamp(TimeUnit::Microsecond, timezone.clone()),
                ),
            ),
            ArrowDataType::Duration(TimeUnit::Nanosecond) => {
                Box::new(DurationNanosecondBuilder::with_capacity(row_capacity))
            }
            ArrowDataType::Utf8 => Box::new(StringBuilder::with_capacity(
                row_capacity,
                row_capacity * 16,
            )),
            ArrowDataType::LargeUtf8 => Box::new(LargeStringBuilder::with_capacity(
                row_capacity,
                row_capacity * 16,
            )),
            ArrowDataType::Binary => Box::new(BinaryBuilder::with_capacity(
                row_capacity,
                row_capacity * 16,
            )),
            ArrowDataType::LargeBinary => Box::new(LargeBinaryBuilder::with_capacity(
                row_capacity,
                row_capacity * 16,
            )),
            ArrowDataType::FixedSizeBinary(byte_width) => Box::new(
                FixedSizeBinaryBuilder::with_capacity(row_capacity, *byte_width),
            ),
            ArrowDataType::Decimal128(precision, scale) => Box::new(
                Decimal128Builder::with_capacity(row_capacity)
                    .with_data_type(ArrowDataType::Decimal128(*precision, *scale)),
            ),
            ArrowDataType::Decimal256(precision, scale) => Box::new(
                Decimal256Builder::with_capacity(row_capacity)
                    .with_data_type(ArrowDataType::Decimal256(*precision, *scale)),
            ),
            ArrowDataType::Dictionary(key, value)
                if key.as_ref() == &ArrowDataType::UInt16
                    && value.as_ref() == &ArrowDataType::Utf8 =>
            {
                Box::new(StringDictionaryBuilder::<UInt16Type>::with_capacity(
                    row_capacity,
                    codec.domain_values.len().max(8),
                    row_capacity * 16,
                ))
            }
            ArrowDataType::List(element) if element.data_type() == &ArrowDataType::Utf8 => {
                Box::new(
                    ListBuilder::with_capacity(
                        StringBuilder::with_capacity(row_capacity, row_capacity * 16),
                        row_capacity,
                    )
                    .with_field(element.clone()),
                )
            }
            ArrowDataType::FixedSizeList(element, dimension)
                if element.data_type() == &ArrowDataType::Float32 =>
            {
                let child_capacity = row_capacity.saturating_mul(*dimension as usize);
                Box::new(
                    FixedSizeListBuilder::with_capacity(
                        Float32Builder::with_capacity(child_capacity),
                        *dimension,
                        row_capacity,
                    )
                    .with_field(element.clone()),
                )
            }
            _ => unreachable!("packed export validates Arrow types before building codecs"),
        }
    }

    trait SizedBuilder: ArrayBuilder {
        fn buffer_size(&self, data_type: &ArrowDataType, domain_values: &[String]) -> usize;
    }

    impl<T: ArrowPrimitiveType> SizedBuilder for PrimitiveBuilder<T> {
        fn buffer_size(&self, _: &ArrowDataType, _: &[String]) -> usize {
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
        fn buffer_size(&self, _: &ArrowDataType, _: &[String]) -> usize {
            std::mem::size_of::<Self>()
                .saturating_add(self.values_slice().len())
                .saturating_add(self.validity_slice().map_or(0, <[u8]>::len))
        }
    }

    impl<T: ByteArrayType> SizedBuilder for GenericByteBuilder<T> {
        fn buffer_size(&self, _: &ArrowDataType, _: &[String]) -> usize {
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

    impl SizedBuilder for NullBuilder {
        fn buffer_size(&self, _: &ArrowDataType, _: &[String]) -> usize {
            std::mem::size_of::<Self>()
        }
    }

    impl SizedBuilder for FixedSizeBinaryBuilder {
        fn buffer_size(&self, data_type: &ArrowDataType, _: &[String]) -> usize {
            let ArrowDataType::FixedSizeBinary(byte_width) = data_type else {
                unreachable!("fixed-size binary builder has a fixed-size binary Arrow type")
            };
            std::mem::size_of::<Self>()
                .saturating_add(
                    self.len()
                        .saturating_mul(usize::try_from(*byte_width).unwrap_or_default()),
                )
                .saturating_add(self.validity_slice().map_or(0, <[u8]>::len))
        }
    }

    impl SizedBuilder for StringDictionaryBuilder<UInt16Type> {
        fn buffer_size(&self, _: &ArrowDataType, domain_values: &[String]) -> usize {
            let dictionary_bytes = domain_values
                .iter()
                .map(String::len)
                .fold(0usize, usize::saturating_add);
            std::mem::size_of::<Self>()
                .saturating_add(self.len().saturating_mul(std::mem::size_of::<u16>()))
                .saturating_add(self.validity_slice().map_or(0, <[u8]>::len))
                .saturating_add(dictionary_bytes)
                .saturating_add(
                    domain_values
                        .len()
                        .saturating_add(1)
                        .saturating_mul(std::mem::size_of::<i32>()),
                )
        }
    }

    impl SizedBuilder for ListBuilder<StringBuilder> {
        fn buffer_size(&self, _: &ArrowDataType, _: &[String]) -> usize {
            std::mem::size_of::<Self>()
                .saturating_add(self.values_ref().buffer_size(&ArrowDataType::Utf8, &[]))
                .saturating_add(
                    self.offsets_slice()
                        .len()
                        .saturating_mul(std::mem::size_of::<i32>()),
                )
                .saturating_add(self.validity_slice().map_or(0, <[u8]>::len))
        }
    }

    impl SizedBuilder for FixedSizeListBuilder<Float32Builder> {
        fn buffer_size(&self, data_type: &ArrowDataType, _: &[String]) -> usize {
            let ArrowDataType::FixedSizeList(_, dimension) = data_type else {
                unreachable!("fixed-size list builder has a fixed-size list Arrow type")
            };
            std::mem::size_of::<Self>()
                .saturating_add(
                    self.len()
                        .saturating_mul(usize::try_from(*dimension).unwrap_or_default())
                        .saturating_mul(std::mem::size_of::<f32>()),
                )
                .saturating_add(self.validity_slice().map_or(0, <[u8]>::len))
        }
    }

    fn validate_supported_arrow_data_type(field: &ArrowField) -> Result<()> {
        match field.data_type() {
            ArrowDataType::Null
            | ArrowDataType::Boolean
            | ArrowDataType::Int8
            | ArrowDataType::Int16
            | ArrowDataType::Int32
            | ArrowDataType::Int64
            | ArrowDataType::UInt8
            | ArrowDataType::UInt16
            | ArrowDataType::UInt32
            | ArrowDataType::UInt64
            | ArrowDataType::Float32
            | ArrowDataType::Float64
            | ArrowDataType::Date32
            | ArrowDataType::Utf8
            | ArrowDataType::LargeUtf8
            | ArrowDataType::Binary
            | ArrowDataType::LargeBinary
            | ArrowDataType::FixedSizeBinary(_)
            | ArrowDataType::Decimal128(..)
            | ArrowDataType::Decimal256(..)
            | ArrowDataType::Duration(TimeUnit::Nanosecond)
            | ArrowDataType::Timestamp(TimeUnit::Microsecond, _) => Ok(()),
            ArrowDataType::Dictionary(key, value)
                if key.as_ref() == &ArrowDataType::UInt16
                    && value.as_ref() == &ArrowDataType::Utf8 =>
            {
                Ok(())
            }
            ArrowDataType::List(element) if element.data_type() == &ArrowDataType::Utf8 => Ok(()),
            ArrowDataType::FixedSizeList(element, dimension)
                if element.data_type() == &ArrowDataType::Float32 && *dimension > 0 =>
            {
                Ok(())
            }
            other => Err(ErrorKind::RawMessage(
                format_args!(
                    "column {} has unsupported canonical Arrow type {other:?}",
                    field.name()
                )
                .to_string(),
            )
            .into()),
        }
    }

    fn append_utf8_values<T: ByteArrayType<Native = str>>(
        builder: &mut GenericByteBuilder<T>,
        logical_rows: &[usize],
        values: &VectorValue,
        required: bool,
        column_name: &str,
        source_type: FieldTypeTp,
        charset: Option<Charset>,
    ) -> Result<()> {
        match values {
            VectorValue::Bytes(values) => {
                let charset = charset.expect("text field has a charset");
                for &physical_row in logical_rows {
                    match values.get_option_ref(physical_row) {
                        Some(value) => {
                            let text = decode_text(charset, value)
                                .map_err(|reason| invalid_text_error(column_name, reason))?;
                            builder.append_value(text.as_ref());
                        }
                        None if required => {
                            return Err(ParquetTypeConversionError::RequiredFieldNull {
                                column_name: column_name.to_owned(),
                            }
                            .into());
                        }
                        None => builder.append_null(),
                    }
                }
                Ok(())
            }
            VectorValue::Json(values) if source_type == FieldTypeTp::Json => {
                for &physical_row in logical_rows {
                    match values.get_option_ref(physical_row) {
                        Some(value) => builder.append_value(value.to_string_value()),
                        None if required => {
                            return Err(ParquetTypeConversionError::RequiredFieldNull {
                                column_name: column_name.to_owned(),
                            }
                            .into());
                        }
                        None => builder.append_null(),
                    }
                }
                Ok(())
            }
            actual => Err(unexpected_vector_value(
                column_name,
                if source_type == FieldTypeTp::Json {
                    &[VecValKind::Json]
                } else {
                    &[VecValKind::Bytes]
                },
                actual,
            )),
        }
    }

    fn decode_text(charset: Charset, value: &[u8]) -> std::result::Result<Cow<'_, str>, String> {
        match charset {
            // `tidb_query_datatype::EncodingLatin1` uses the same UTF-8-compatible
            // decoded-row contract. Binary can reach this branch for ENUM labels,
            // which still must be valid Arrow UTF-8.
            Charset::Utf8 | Charset::Utf8Mb4 | Charset::Latin1 | Charset::Binary => {
                str::from_utf8(value)
                    .map(Cow::Borrowed)
                    .map_err(|err| err.to_string())
            }
            Charset::Ascii => {
                if !value.is_ascii() {
                    return Err("value is not valid ASCII".to_owned());
                }
                Ok(Cow::Borrowed(
                    str::from_utf8(value).expect("ASCII is valid UTF-8"),
                ))
            }
            Charset::Gbk => decoded_text::<EncodingGbk>(value),
            Charset::Gb18030 => decoded_text::<EncodingGb18030>(value),
        }
    }

    fn decoded_text<E: Encoding>(value: &[u8]) -> std::result::Result<Cow<'_, str>, String> {
        let decoded = E::decode(value).map_err(|err| err.to_string())?;
        String::from_utf8(decoded)
            .map(Cow::Owned)
            .map_err(|err| err.to_string())
    }

    fn scalar_is_null(value: ScalarValueRef<'_>) -> bool {
        matches!(
            value,
            ScalarValueRef::Int(None)
                | ScalarValueRef::Real(None)
                | ScalarValueRef::Decimal(None)
                | ScalarValueRef::Bytes(None)
                | ScalarValueRef::DateTime(None)
                | ScalarValueRef::Duration(None)
                | ScalarValueRef::Json(None)
                | ScalarValueRef::Enum(None)
                | ScalarValueRef::Set(None)
                | ScalarValueRef::VectorFloat32(None)
        )
    }

    fn bit_value_bytes(
        value: u64,
        bit_width: u32,
        byte_width: i32,
        column_name: &str,
    ) -> Result<Vec<u8>> {
        if bit_width < 64 && value >= (1_u64 << bit_width) {
            return Err(ErrorKind::RawMessage(
                format_args!(
                    "column {column_name} BIT({bit_width}) value {value} exceeds its declared width"
                )
                .to_string(),
            )
            .into());
        }
        let byte_width = usize::try_from(byte_width).expect("validated fixed binary width");
        let bytes = value.to_be_bytes();
        Ok(bytes[bytes.len() - byte_width..].to_vec())
    }

    fn unexpected_vector_value(
        column_name: &str,
        expected: &[VecValKind],
        actual: &VectorValue,
    ) -> crate::Error {
        let expected = expected
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(" or ");
        ErrorKind::RawMessage(
            format_args!(
                "column {column_name} expected {expected} value but decoded vector has {}",
                VecValKind::of(actual)
            )
            .to_string(),
        )
        .into()
    }

    fn integer_out_of_range(column_name: &str, value: i64, target: &ArrowDataType) -> crate::Error {
        ErrorKind::RawMessage(
            format_args!("column {column_name} integer value {value} is out of range for {target}")
                .to_string(),
        )
        .into()
    }

    fn invalid_text_error(column_name: &str, reason: impl std::fmt::Display) -> crate::Error {
        ErrorKind::RawMessage(
            format_args!("column {column_name} contains invalid text: {reason}").to_string(),
        )
        .into()
    }

    fn arrow_builder_error(column_name: &str, error: arrow_schema::ArrowError) -> crate::Error {
        ErrorKind::RawMessage(
            format_args!("failed to append Arrow value for column {column_name}: {error}")
                .to_string(),
        )
        .into()
    }

    fn invalid_text_datetime(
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

    fn invalid_decimal_error(
        column_name: &str,
        value: &Decimal,
        reason: impl std::fmt::Display,
    ) -> crate::Error {
        value_conversion_error(column_name, invalid_decimal_value(value, reason))
    }

    fn value_conversion_error(
        column_name: &str,
        source: ArrowValueConversionError,
    ) -> crate::Error {
        match source {
            ArrowValueConversionError::InvalidDateTime(value) => {
                ParquetTypeConversionError::InvalidDateTime {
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
            ArrowValueConversionError::IntegerOutOfI32Range { value } => ErrorKind::RawMessage(
                format_args!("column {column_name} date value {value} exceeds Arrow Date32 range")
                    .to_string(),
            )
            .into(),
            ArrowValueConversionError::InvalidDecimalValue { value, reason } => {
                ErrorKind::RawMessage(
                    format_args!(
                        "column {column_name} has invalid decimal value {value}: {reason}"
                    )
                    .to_string(),
                )
                .into()
            }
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
            .ok_or_else(|| invalid_text_datetime(value))
    }

    pub(crate) fn date_days_since_epoch(
        value: tidb_query_datatype::codec::mysql::Time,
    ) -> std::result::Result<i32, ArrowValueConversionError> {
        let date = NaiveDate::from_ymd_opt(value.year() as i32, value.month(), value.day())
            .ok_or_else(|| invalid_text_datetime(value))?;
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
        let significant_digits = decimal_digits_u128(unscaled);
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

    pub(crate) fn decimal_unscaled_i256(
        value: &Decimal,
        precision: u32,
        scale: u32,
    ) -> std::result::Result<i256, ArrowValueConversionError> {
        let rendered = value.to_string();
        let unsigned = rendered.strip_prefix('-').unwrap_or(&rendered);
        let (integer, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
        let scale = usize::try_from(scale)
            .map_err(|_| invalid_decimal_value(value, "scale does not fit usize"))?;
        if fraction.len() > scale
            && fraction.as_bytes()[scale..]
                .iter()
                .any(|digit| *digit != b'0')
        {
            return Err(invalid_decimal_value(
                value,
                format_args!("fraction has more than {scale} significant digit(s)"),
            ));
        }

        let mut digits =
            String::with_capacity(integer.len().saturating_add(scale).saturating_add(1));
        digits.push_str(integer);
        digits.extend(fraction.bytes().take(scale).map(char::from));
        digits.extend(std::iter::repeat_n(
            '0',
            scale.saturating_sub(fraction.len()),
        ));
        let significant_digits = digits.trim_start_matches('0').len().max(1);
        if significant_digits > precision as usize {
            return Err(invalid_decimal_value(
                value,
                format_args!(
                    "precision {significant_digits} exceeds declared precision {precision}"
                ),
            ));
        }
        if value.is_negative() && digits.bytes().any(|digit| digit != b'0') {
            digits.insert(0, '-');
        }
        i256::from_string(&digits)
            .ok_or_else(|| invalid_decimal_value(value, "unscaled decimal overflows i256"))
    }

    fn decimal_digits_u128(mut value: u128) -> usize {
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
    use ::schema::schema::convert_column_infos_to_tipb;
    use tidb_query_datatype::FieldTypeTp;

    use super::arrow::{ArrowColumnCodec, canonical_arrow_field};
    use crate::test_util::test_column;

    #[test]
    fn rejects_types_the_executor_cannot_decode() {
        for tp in [
            FieldTypeTp::NewDate,
            FieldTypeTp::Set,
            FieldTypeTp::Geometry,
        ] {
            let column = test_column(1, 0, "value", tp, 0);
            let tipb_column = convert_column_infos_to_tipb(std::slice::from_ref(&column), false)
                .unwrap()
                .remove(0);
            let field = canonical_arrow_field(&column, &tipb_column).unwrap();

            let error =
                ArrowColumnCodec::from_arrow_field(&field, &column, &tipb_column).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("tidb_query executors cannot decode"),
                "unexpected error for {tp:?}: {error}"
            );
        }
    }
}
