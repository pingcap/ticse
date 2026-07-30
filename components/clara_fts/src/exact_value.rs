// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use anyhow::{Result, anyhow, bail};
use codec::prelude::NumberDecoder;
use tantivy::{Term, schema::Field};
use tidb_query_datatype::{
    FieldTypeAccessor, FieldTypeTp,
    codec::{
        data_type::{Real, ScalarValue},
        mysql::JsonDecoder,
    },
    expr::EvalContext,
};
use tipb::{ColumnInfo, FieldType};

use crate::{PhysicalFieldType, PhysicalFieldValue};

/// A non-tokenized SQL value decoded for an exact Tantivy field.
#[derive(Clone, Debug, PartialEq)]
pub enum ExactValue {
    I64(i64),
    U64(u64),
    F64(f64),
    Bytes(Vec<u8>),
}

impl From<ExactValue> for PhysicalFieldValue<'_> {
    fn from(value: ExactValue) -> Self {
        match value {
            ExactValue::I64(value) => Self::I64(value),
            ExactValue::U64(value) => Self::U64(value),
            ExactValue::F64(value) => Self::F64(value),
            ExactValue::Bytes(value) => Self::Bytes(value),
        }
    }
}

/// Resolves the native Tantivy field type used by an `EXACT_VALUE_V1` field.
/// This function is shared with both value adapters so schema and encoding
/// cannot drift.
pub(crate) fn exact_physical_field_type(column: &ColumnInfo) -> Result<PhysicalFieldType> {
    let accessor = column.as_accessor();
    let tp = accessor.tp();
    Ok(match tp {
        FieldTypeTp::Tiny
        | FieldTypeTp::Short
        | FieldTypeTp::Int24
        | FieldTypeTp::Long
        | FieldTypeTp::LongLong => {
            if accessor.is_unsigned() {
                PhysicalFieldType::U64
            } else {
                PhysicalFieldType::I64
            }
        }
        FieldTypeTp::Bit | FieldTypeTp::Year => PhysicalFieldType::U64,
        FieldTypeTp::Float | FieldTypeTp::Double => PhysicalFieldType::F64,
        FieldTypeTp::Date
        | FieldTypeTp::DateTime
        | FieldTypeTp::Timestamp
        | FieldTypeTp::NewDate => PhysicalFieldType::U64,
        FieldTypeTp::Duration => PhysicalFieldType::I64,
        FieldTypeTp::VarChar
        | FieldTypeTp::TinyBlob
        | FieldTypeTp::MediumBlob
        | FieldTypeTp::LongBlob
        | FieldTypeTp::Blob
        | FieldTypeTp::VarString
        | FieldTypeTp::String
        | FieldTypeTp::Json => PhysicalFieldType::Bytes,
        FieldTypeTp::Unspecified
        | FieldTypeTp::Null
        | FieldTypeTp::NewDecimal
        | FieldTypeTp::Enum
        | FieldTypeTp::Set
        | FieldTypeTp::Geometry
        | FieldTypeTp::TiDbVectorFloat32 => {
            bail!("exact FTS does not support column type {:?}", tp)
        }
    })
}

/// Decodes one non-null `ColumnBuffer` value according to `ColumnInfo`.
pub fn exact_value_from_column(column: &ColumnInfo, raw: &[u8]) -> Result<ExactValue> {
    let expected = exact_physical_field_type(column)?;
    let value = match expected {
        PhysicalFieldType::I64 => {
            expect_raw_len(raw, 8, column)?;
            ExactValue::I64(i64::from_le_bytes(raw.try_into().unwrap()))
        }
        PhysicalFieldType::U64 => {
            expect_raw_len(raw, 8, column)?;
            let value = match column.as_accessor().tp() {
                FieldTypeTp::Year => {
                    let value = i64::from_le_bytes(raw.try_into().unwrap());
                    u64::try_from(value).map_err(|_| {
                        anyhow!(
                            "exact FTS year column {} contains negative value {}",
                            column.get_column_id(),
                            value
                        )
                    })?
                }
                _ => u64::from_le_bytes(raw.try_into().unwrap()),
            };
            ExactValue::U64(value)
        }
        PhysicalFieldType::F64 => {
            expect_raw_len(raw, 8, column)?;
            let value = normalize_f64(f64::from_le_bytes(raw.try_into().unwrap()))?;
            ExactValue::F64(value)
        }
        PhysicalFieldType::Bytes => ExactValue::Bytes(encode_bytes_scalar(
            column,
            scalar_from_bytes_column(column, raw)?,
        )?),
        PhysicalFieldType::Text => unreachable!("exact fields never resolve to text"),
    };
    Ok(value)
}

/// Creates a Tantivy term from one final exact query value.
///
/// TiDB owns SQL coercion and sort-key generation. Numeric values use the
/// corresponding `codec::NumberEncoder` representation; bytes are already the
/// final Tantivy term payload.
pub(crate) fn exact_term_from_query(
    field: Field,
    field_type: PhysicalFieldType,
    raw: &[u8],
) -> Result<Term> {
    Ok(match field_type {
        PhysicalFieldType::I64 => Term::from_field_i64(field, read_i64(raw, "i64")?),
        PhysicalFieldType::U64 => Term::from_field_u64(field, read_u64(raw, "u64")?),
        PhysicalFieldType::F64 => {
            let value = normalize_f64(read_f64(raw, "f64")?)?;
            Term::from_field_f64(field, value)
        }
        PhysicalFieldType::Bytes => Term::from_field_bytes(field, raw),
        PhysicalFieldType::Text => bail!("text fields do not accept exact query values"),
    })
}

fn field_type_from_column_info(column: &ColumnInfo) -> FieldType {
    let mut field_type = FieldType::new();
    field_type.set_tp(column.get_tp());
    field_type.set_flag(column.get_flag() as u32);
    field_type.set_flen(column.get_column_len());
    field_type.set_decimal(column.get_decimal());
    field_type.set_collate(column.get_collation());
    field_type
}

fn encode_bytes_scalar(column: &ColumnInfo, scalar: ScalarValue) -> Result<Vec<u8>> {
    let field_type = field_type_from_column_info(column);
    let mut ctx = EvalContext::default();
    let mut output = Vec::new();
    scalar
        .as_scalar_value_ref()
        .encode_sort_key(&field_type, &mut ctx, &mut output)
        .map_err(|err| anyhow!(err.to_string()))?;
    Ok(output)
}

fn scalar_from_bytes_column(column: &ColumnInfo, mut raw: &[u8]) -> Result<ScalarValue> {
    let tp = column.as_accessor().tp();
    Ok(match tp {
        FieldTypeTp::VarChar
        | FieldTypeTp::TinyBlob
        | FieldTypeTp::MediumBlob
        | FieldTypeTp::LongBlob
        | FieldTypeTp::Blob
        | FieldTypeTp::VarString
        | FieldTypeTp::String => ScalarValue::Bytes(Some(raw.to_vec())),
        FieldTypeTp::Json => {
            let value = raw
                .read_json()
                .map_err(|err| anyhow!("invalid exact JSON column value: {err}"))?;
            ScalarValue::Json(Some(value))
        }
        _ => bail!(
            "column type {:?} does not use an exact bytes field",
            column.as_accessor().tp()
        ),
    })
}

fn read_i64(mut raw: &[u8], name: &str) -> Result<i64> {
    let value = raw
        .read_i64()
        .map_err(|err| anyhow!("invalid exact {name} literal: {err}"))?;
    ensure_consumed(raw, name)?;
    Ok(value)
}

fn read_u64(mut raw: &[u8], name: &str) -> Result<u64> {
    let value = raw
        .read_u64()
        .map_err(|err| anyhow!("invalid exact {name} literal: {err}"))?;
    ensure_consumed(raw, name)?;
    Ok(value)
}

fn read_f64(mut raw: &[u8], name: &str) -> Result<f64> {
    let value = raw
        .read_f64()
        .map_err(|err| anyhow!("invalid exact {name} literal: {err}"))?;
    ensure_consumed(raw, name)?;
    Ok(value)
}

fn ensure_consumed(raw: &[u8], name: &str) -> Result<()> {
    if !raw.is_empty() {
        bail!(
            "exact {name} literal has {} trailing encoded bytes",
            raw.len()
        );
    }
    Ok(())
}

fn normalize_f64(value: f64) -> Result<f64> {
    Real::new(value).map_err(|_| anyhow!("exact FTS does not support NaN"))?;
    if value == 0.0 {
        return Ok(0.0);
    }
    Ok(value)
}

fn expect_raw_len(raw: &[u8], expected: usize, column: &ColumnInfo) -> Result<()> {
    if raw.len() != expected {
        bail!(
            "exact FTS column {} type {} requires {} bytes, got {}",
            column.get_column_id(),
            column.get_tp(),
            expected,
            raw.len()
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use codec::prelude::NumberEncoder;
    use tidb_query_datatype::Collation;

    use super::*;

    fn column(tp: FieldTypeTp, collation: Collation) -> ColumnInfo {
        let mut column = ColumnInfo::new();
        column.set_column_id(10);
        column.set_tp(tp as i32);
        column.set_collation(collation as i32);
        column
    }

    #[test]
    fn index_side_string_sort_key_obeys_column_collation() -> Result<()> {
        let ci_column = column(FieldTypeTp::VarString, Collation::Utf8Mb4GeneralCi);
        assert_eq!(
            exact_value_from_column(&ci_column, b"TiDB")?,
            exact_value_from_column(&ci_column, b"tidb")?
        );

        let binary_column = column(FieldTypeTp::VarString, Collation::Binary);
        assert_ne!(
            exact_value_from_column(&binary_column, b"TiDB")?,
            exact_value_from_column(&binary_column, b"tidb")?
        );
        Ok(())
    }

    #[test]
    fn canonicalizes_signed_zero_for_index_and_query_terms() -> Result<()> {
        let field = Field::from_field_id(0);
        let positive_zero_term = Term::from_field_f64(field, 0.0);
        for tp in [FieldTypeTp::Float, FieldTypeTp::Double] {
            let column = column(tp, Collation::Binary);
            for value in [-0.0f64, 0.0] {
                let ExactValue::F64(indexed) =
                    exact_value_from_column(&column, &value.to_le_bytes())?
                else {
                    panic!("expected f64 exact value");
                };
                assert_eq!(indexed.to_bits(), 0.0f64.to_bits());

                let mut encoded = Vec::new();
                encoded.write_f64(value)?;
                assert_eq!(
                    exact_term_from_query(field, PhysicalFieldType::F64, &encoded)?,
                    positive_zero_term,
                );
            }
        }
        Ok(())
    }

    #[test]
    fn decimal_exact_is_not_supported() {
        let decimal_column = column(FieldTypeTp::NewDecimal, Collation::Binary);
        let err = exact_physical_field_type(&decimal_column).unwrap_err();
        assert!(
            err.to_string()
                .contains("exact FTS does not support column type NewDecimal")
        );
    }
}
