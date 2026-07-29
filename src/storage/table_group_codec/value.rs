// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{cmp::Ordering, convert::TryFrom, fmt};

use tidb_query_datatype::{
    codec::{
        datum::{
            self, BYTES_FLAG, COMPACT_BYTES_FLAG, DATUM_DATA_NULL, DECIMAL_FLAG,
            Datum as TiDbDatum, DatumDecoder, INT_FLAG, UINT_FLAG, VAR_INT_FLAG,
        },
        mysql::{Decimal, Time, TimeType},
    },
    expr::EvalContext,
};
use txn_types::TimeStamp;

use super::{Error, MAX_RAW_KEY_BYTES, Result};

const ROW_VALUE_MAGIC: &[u8; 2] = b"RV";
const ROW_VALUE_VERSION: u8 = 1;
const INDEX_VALUE_VERSION: u8 = 1;
const ROW_VALUE_HEADER_LEN: usize = ROW_VALUE_MAGIC.len() + 1 + 8 + 2;
const MAX_COLUMNS: usize = 128;
const MAX_DECIMAL_PRECISION: u8 = 65;
const MAX_DECIMAL_SCALE: u8 = 30;
const MAX_TEXT_BYTES: usize = 65_535;
const MAX_HISTORY_ORDINAL: u16 = 1023;

/// Maximum encoded bytes retained by one row value.
pub const MAX_ROW_VALUE_BYTES: usize = 4 * 1024 * 1024;

/// Stable discriminants for the finite U6 SQL type set.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ColumnTypeTag {
    /// Signed 64-bit integer.
    Int,
    /// Exact fixed-point decimal.
    Decimal,
    /// MySQL DATETIME at second precision.
    DateTime,
    /// Bounded fixed-width character bytes.
    Char,
    /// Bounded variable-width character bytes.
    VarChar,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum ColumnTypeKind {
    Int,
    Decimal { precision: u8, scale: u8 },
    DateTime,
    Char { length: usize },
    VarChar { length: usize },
}

/// One validated finite U6 SQL type.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct ColumnType(ColumnTypeKind);

impl ColumnType {
    /// Returns the signed 64-bit integer type.
    pub fn int() -> Self {
        Self(ColumnTypeKind::Int)
    }

    /// Returns a checked MySQL DECIMAL type.
    pub fn decimal(precision: u8, scale: u8) -> Result<Self> {
        if precision == 0
            || precision > MAX_DECIMAL_PRECISION
            || scale > MAX_DECIMAL_SCALE
            || scale > precision
        {
            return Err(Error::InvalidColumnDescriptor);
        }
        Ok(Self(ColumnTypeKind::Decimal { precision, scale }))
    }

    /// Returns the second-precision MySQL DATETIME type.
    pub fn datetime() -> Self {
        Self(ColumnTypeKind::DateTime)
    }

    /// Returns a checked binary CHAR byte type.
    pub fn char(length: usize) -> Result<Self> {
        validate_text_length(length)?;
        Ok(Self(ColumnTypeKind::Char { length }))
    }

    /// Returns a checked binary VARCHAR byte type.
    pub fn varchar(length: usize) -> Result<Self> {
        validate_text_length(length)?;
        Ok(Self(ColumnTypeKind::VarChar { length }))
    }

    /// Returns the stable type discriminant.
    pub fn tag(self) -> ColumnTypeTag {
        match self.0 {
            ColumnTypeKind::Int => ColumnTypeTag::Int,
            ColumnTypeKind::Decimal { .. } => ColumnTypeTag::Decimal,
            ColumnTypeKind::DateTime => ColumnTypeTag::DateTime,
            ColumnTypeKind::Char { .. } => ColumnTypeTag::Char,
            ColumnTypeKind::VarChar { .. } => ColumnTypeTag::VarChar,
        }
    }

    /// Returns DECIMAL precision, or `None` for another type.
    pub fn precision(self) -> Option<u8> {
        match self.0 {
            ColumnTypeKind::Decimal { precision, .. } => Some(precision),
            _ => None,
        }
    }

    /// Returns DECIMAL scale, or `None` for another type.
    pub fn scale(self) -> Option<u8> {
        match self.0 {
            ColumnTypeKind::Decimal { scale, .. } => Some(scale),
            _ => None,
        }
    }

    /// Returns the CHAR/VARCHAR byte bound, or `None` for another type.
    pub fn length(self) -> Option<usize> {
        match self.0 {
            ColumnTypeKind::Char { length } | ColumnTypeKind::VarChar { length } => Some(length),
            _ => None,
        }
    }
}

impl fmt::Debug for ColumnType {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("ColumnType")
            .field(&self.tag())
            .finish()
    }
}

/// One value-codec column without SQL names or mutable catalog state.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ColumnDescriptor {
    column_id: u64,
    column_type: ColumnType,
    nullable: bool,
}

impl ColumnDescriptor {
    /// Creates one descriptor with a positive stable column ID.
    pub fn new(column_id: u64, column_type: ColumnType, nullable: bool) -> Result<Self> {
        if column_id == 0 {
            return Err(Error::InvalidColumnDescriptor);
        }
        Ok(Self {
            column_id,
            column_type,
            nullable,
        })
    }

    /// Returns the stable positive column ID.
    pub fn column_id(self) -> u64 {
        self.column_id
    }

    /// Returns the validated finite SQL type.
    pub fn column_type(self) -> ColumnType {
        self.column_type
    }

    /// Returns whether this column accepts SQL NULL.
    pub fn nullable(self) -> bool {
        self.nullable
    }
}

/// The only scalar values accepted by U6 row and key codecs.
#[derive(Clone, Eq, PartialEq)]
pub enum Datum {
    Null,
    Int(i64),
    Decimal(Decimal),
    DateTime(Time),
    Bytes(Vec<u8>),
}

impl fmt::Debug for Datum {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => formatter.write_str("Null"),
            Self::Int(_) => formatter.write_str("Int(<redacted>)"),
            Self::Decimal(_) => formatter.write_str("Decimal(<redacted>)"),
            Self::DateTime(_) => formatter.write_str("DateTime(<redacted>)"),
            Self::Bytes(value) => formatter
                .debug_struct("Bytes")
                .field("value", &"<redacted>")
                .field("length", &value.len())
                .finish(),
        }
    }
}

/// A clustered SQL handle or the fixed hidden `history` handle.
#[derive(Clone, Eq, PartialEq)]
pub enum RowHandle {
    Clustered(Vec<Datum>),
    HiddenHistory {
        warehouse_id: i64,
        district_id: i64,
        start_ts: TimeStamp,
        row_ordinal: u16,
    },
}

impl RowHandle {
    /// Creates a non-empty clustered primary-key handle.
    pub fn clustered(values: Vec<Datum>) -> Result<Self> {
        if values.is_empty() {
            return Err(Error::InvalidRowHandle);
        }
        Ok(Self::Clustered(values))
    }

    /// Creates the bounded hidden handle used only by the TPCC history table.
    pub fn hidden_history(
        warehouse_id: i64,
        district_id: i64,
        start_ts: TimeStamp,
        row_ordinal: u16,
    ) -> Result<Self> {
        if warehouse_id <= 0
            || district_id <= 0
            || start_ts.is_zero()
            || row_ordinal > MAX_HISTORY_ORDINAL
        {
            return Err(Error::InvalidRowHandle);
        }
        Ok(Self::HiddenHistory {
            warehouse_id,
            district_id,
            start_ts,
            row_ordinal,
        })
    }
}

impl fmt::Debug for RowHandle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Clustered(values) => formatter
                .debug_struct("Clustered")
                .field("values", &"<redacted>")
                .field("value_count", &values.len())
                .finish(),
            Self::HiddenHistory { .. } => formatter.write_str("HiddenHistory(<redacted>)"),
        }
    }
}

/// Encodes a complete descriptor-checked memcomparable key tuple.
pub fn encode_key_datums(columns: &[ColumnDescriptor], values: &[Datum]) -> Result<Vec<u8>> {
    validate_columns(columns, false)?;
    validate_values(columns, values)?;
    let tidb_values = to_tidb_values(values);
    let encoded = datum::encode_key(&mut EvalContext::default(), &tidb_values)
        .map_err(|_| Error::MalformedValue)?;
    if encoded.len() > MAX_RAW_KEY_BYTES {
        return Err(Error::KeyTooLong);
    }
    Ok(encoded)
}

/// Decodes exactly one typed key tuple and returns the unconsumed suffix.
///
/// The suffix is used by the codec to place a complete row handle after an
/// index tuple; callers must still decode that suffix with `decode_row_handle`.
pub fn decode_key_datums_prefix<'a>(
    columns: &[ColumnDescriptor],
    encoded: &'a [u8],
) -> Result<(Vec<Datum>, &'a [u8])> {
    validate_columns(columns, false)?;
    if encoded.len() > MAX_RAW_KEY_BYTES {
        return Err(Error::KeyTooLong);
    }
    let mut remaining = encoded;
    let mut values = Vec::with_capacity(columns.len());
    for column in columns {
        require_datum_flag(remaining, key_datum_flag(*column))?;
        let value = remaining.read_datum().map_err(|_| Error::MalformedValue)?;
        values.push(from_tidb_datum(*column, value)?);
    }
    Ok((values, remaining))
}

/// Decodes a descriptor-checked key tuple and rejects every trailing byte.
pub fn decode_key_datums_exact(columns: &[ColumnDescriptor], encoded: &[u8]) -> Result<Vec<Datum>> {
    let (values, remaining) = decode_key_datums_prefix(columns, encoded)?;
    if !remaining.is_empty() {
        return Err(Error::TrailingBytes);
    }
    Ok(values)
}

/// Compares two values using their canonical binary key ordering.
pub fn compare_key_datums(
    column: ColumnDescriptor,
    left: &Datum,
    right: &Datum,
) -> Result<Ordering> {
    let left = encode_key_datums(&[column], std::slice::from_ref(left))?;
    let right = encode_key_datums(&[column], std::slice::from_ref(right))?;
    Ok(left.cmp(&right))
}

/// Encodes one clustered or hidden-history row handle.
pub fn encode_row_handle(
    primary_columns: &[ColumnDescriptor],
    handle: &RowHandle,
) -> Result<Vec<u8>> {
    match handle {
        RowHandle::Clustered(values) => {
            if primary_columns.is_empty() {
                return Err(Error::InvalidRowHandle);
            }
            encode_key_datums(primary_columns, values)
        }
        RowHandle::HiddenHistory {
            warehouse_id,
            district_id,
            start_ts,
            row_ordinal,
        } => {
            if !primary_columns.is_empty()
                || *warehouse_id <= 0
                || *district_id <= 0
                || start_ts.is_zero()
                || *row_ordinal > MAX_HISTORY_ORDINAL
            {
                return Err(Error::InvalidRowHandle);
            }
            let values = [
                TiDbDatum::I64(*warehouse_id),
                TiDbDatum::I64(*district_id),
                TiDbDatum::U64(start_ts.into_inner()),
                TiDbDatum::U64(u64::from(*row_ordinal)),
            ];
            datum::encode_key(&mut EvalContext::default(), &values)
                .map_err(|_| Error::MalformedValue)
        }
    }
}

/// Decodes one complete clustered or hidden-history row handle.
pub fn decode_row_handle(
    primary_columns: &[ColumnDescriptor],
    hidden_history: bool,
    encoded: &[u8],
) -> Result<RowHandle> {
    if !hidden_history {
        if primary_columns.is_empty() {
            return Err(Error::InvalidRowHandle);
        }
        return RowHandle::clustered(decode_key_datums_exact(primary_columns, encoded)?);
    }
    if !primary_columns.is_empty() || encoded.len() > MAX_RAW_KEY_BYTES {
        return Err(Error::InvalidRowHandle);
    }
    let mut remaining = encoded;
    let warehouse_id = read_handle_i64(&mut remaining)?;
    let district_id = read_handle_i64(&mut remaining)?;
    let start_ts = read_handle_u64(&mut remaining)?;
    let row_ordinal = read_handle_u64(&mut remaining)?;
    if !remaining.is_empty() || row_ordinal > u64::from(MAX_HISTORY_ORDINAL) {
        return Err(Error::InvalidRowHandle);
    }
    RowHandle::hidden_history(
        warehouse_id,
        district_id,
        TimeStamp::new(start_ts),
        row_ordinal as u16,
    )
}

/// Encodes canonical index values followed by one complete row handle.
pub fn encode_secondary_index_suffix(
    index_columns: &[ColumnDescriptor],
    index_values: &[Datum],
    primary_columns: &[ColumnDescriptor],
    row_handle: &RowHandle,
) -> Result<Vec<u8>> {
    let mut encoded = encode_key_datums(index_columns, index_values)?;
    let encoded_handle = encode_row_handle(primary_columns, row_handle)?;
    let encoded_len = encoded
        .len()
        .checked_add(encoded_handle.len())
        .ok_or(Error::EncodedLengthOverflow)?;
    if encoded_len > MAX_RAW_KEY_BYTES {
        return Err(Error::KeyTooLong);
    }
    encoded.extend_from_slice(&encoded_handle);
    Ok(encoded)
}

/// Decodes complete index values and the required trailing row handle.
pub fn decode_secondary_index_suffix(
    index_columns: &[ColumnDescriptor],
    primary_columns: &[ColumnDescriptor],
    hidden_history: bool,
    encoded: &[u8],
) -> Result<(Vec<Datum>, RowHandle)> {
    let (index_values, encoded_handle) = decode_key_datums_prefix(index_columns, encoded)?;
    if encoded_handle.is_empty() {
        return Err(Error::InvalidRowHandle);
    }
    let row_handle = decode_row_handle(primary_columns, hidden_history, encoded_handle)?;
    Ok((index_values, row_handle))
}

/// Encodes one schema-versioned, descriptor-checked compact row value.
pub fn encode_row_value(
    schema_version: u64,
    columns: &[ColumnDescriptor],
    values: &[Datum],
) -> Result<Vec<u8>> {
    if schema_version == 0 {
        return Err(Error::InvalidSchemaVersion);
    }
    validate_columns(columns, true)?;
    validate_values(columns, values)?;
    let column_count = u16::try_from(columns.len()).map_err(|_| Error::ColumnCountMismatch)?;
    let bitmap_len = columns.len().div_ceil(8);
    let mut encoded = Vec::with_capacity(ROW_VALUE_HEADER_LEN + bitmap_len + values.len() * 2);
    encoded.extend_from_slice(ROW_VALUE_MAGIC);
    encoded.push(ROW_VALUE_VERSION);
    encoded.extend_from_slice(&schema_version.to_be_bytes());
    encoded.extend_from_slice(&column_count.to_be_bytes());
    let bitmap_offset = encoded.len();
    encoded.resize(bitmap_offset + bitmap_len, 0);

    let mut context = EvalContext::default();
    for (index, value) in values.iter().enumerate() {
        if matches!(value, Datum::Null) {
            encoded[bitmap_offset + index / 8] |= 1 << (index % 8);
            continue;
        }
        datum::encode_to(
            &mut context,
            &mut encoded,
            std::slice::from_ref(&to_tidb_datum(value)),
            false,
        )
        .map_err(|_| Error::MalformedValue)?;
        if encoded.len() > MAX_ROW_VALUE_BYTES {
            return Err(Error::ValueTooLong);
        }
    }
    Ok(encoded)
}

/// Decodes one complete canonical row value for the expected schema version.
pub fn decode_row_value(
    expected_schema_version: u64,
    columns: &[ColumnDescriptor],
    encoded: &[u8],
) -> Result<Vec<Datum>> {
    if expected_schema_version == 0 {
        return Err(Error::InvalidSchemaVersion);
    }
    validate_columns(columns, true)?;
    if encoded.len() > MAX_ROW_VALUE_BYTES {
        return Err(Error::ValueTooLong);
    }
    if encoded.len() < ROW_VALUE_HEADER_LEN || &encoded[..2] != ROW_VALUE_MAGIC {
        return Err(Error::MalformedValue);
    }
    if encoded[2] != ROW_VALUE_VERSION {
        return Err(Error::UnsupportedValueVersion);
    }
    let schema_version = read_be_u64(&encoded[3..11]);
    if schema_version != expected_schema_version {
        return Err(Error::SchemaVersionMismatch);
    }
    let column_count = u16::from_be_bytes([encoded[11], encoded[12]]) as usize;
    if column_count != columns.len() {
        return Err(Error::ColumnCountMismatch);
    }
    let bitmap_len = column_count.div_ceil(8);
    let payload_offset = ROW_VALUE_HEADER_LEN
        .checked_add(bitmap_len)
        .ok_or(Error::MalformedValue)?;
    if encoded.len() < payload_offset {
        return Err(Error::MalformedValue);
    }
    if !column_count.is_multiple_of(8) && bitmap_len != 0 {
        let used_bits = column_count % 8;
        let unused_mask = !((1_u8 << used_bits) - 1);
        if encoded[ROW_VALUE_HEADER_LEN + bitmap_len - 1] & unused_mask != 0 {
            return Err(Error::NonCanonicalValue);
        }
    }

    let bitmap = &encoded[ROW_VALUE_HEADER_LEN..payload_offset];
    let mut remaining = &encoded[payload_offset..];
    let mut values = Vec::with_capacity(column_count);
    for (index, column) in columns.iter().enumerate() {
        if bitmap[index / 8] & (1 << (index % 8)) != 0 {
            if !column.nullable() {
                return Err(Error::NullNotAllowed);
            }
            values.push(Datum::Null);
            continue;
        }
        require_datum_flag(remaining, row_datum_flag(*column))?;
        let value = remaining.read_datum().map_err(|_| Error::MalformedValue)?;
        let value = from_tidb_datum(*column, value)?;
        if matches!(value, Datum::Null) {
            return Err(Error::NonCanonicalValue);
        }
        values.push(value);
    }
    if !remaining.is_empty() {
        return Err(Error::TrailingBytes);
    }
    Ok(values)
}

/// Encodes the canonical value stored by every U6 secondary-index entry.
pub fn encode_index_value() -> Vec<u8> {
    vec![INDEX_VALUE_VERSION]
}

/// Validates the complete secondary-index value and its format version.
pub fn decode_index_value(encoded: &[u8]) -> Result<()> {
    if encoded == [INDEX_VALUE_VERSION] {
        Ok(())
    } else if encoded
        .first()
        .is_some_and(|version| *version != INDEX_VALUE_VERSION)
    {
        Err(Error::UnsupportedValueVersion)
    } else {
        Err(Error::MalformedValue)
    }
}

fn validate_text_length(length: usize) -> Result<()> {
    if length == 0 || length > MAX_TEXT_BYTES {
        return Err(Error::InvalidColumnDescriptor);
    }
    Ok(())
}

fn validate_columns(columns: &[ColumnDescriptor], require_sorted: bool) -> Result<()> {
    if columns.is_empty() || columns.len() > MAX_COLUMNS {
        return Err(Error::ColumnCountMismatch);
    }
    for (index, column) in columns.iter().enumerate() {
        if column.column_id() == 0 {
            return Err(Error::InvalidColumnDescriptor);
        }
        for previous in &columns[..index] {
            if previous.column_id() == column.column_id() {
                return Err(Error::DuplicateColumnId);
            }
        }
        if require_sorted && index != 0 && columns[index - 1].column_id() >= column.column_id() {
            return Err(Error::ColumnOrder);
        }
    }
    Ok(())
}

fn validate_values(columns: &[ColumnDescriptor], values: &[Datum]) -> Result<()> {
    if columns.len() != values.len() {
        return Err(Error::ColumnCountMismatch);
    }
    for (column, value) in columns.iter().zip(values) {
        validate_value(*column, value)?;
    }
    Ok(())
}

fn validate_value(column: ColumnDescriptor, value: &Datum) -> Result<()> {
    match (column.column_type.0, value) {
        (_, Datum::Null) if column.nullable => Ok(()),
        (_, Datum::Null) => Err(Error::NullNotAllowed),
        (ColumnTypeKind::Int, Datum::Int(_)) => Ok(()),
        (ColumnTypeKind::Decimal { precision, scale }, Datum::Decimal(value)) => {
            let (value_precision, value_scale) = value.prec_and_frac();
            let integer_digits = value_precision.saturating_sub(value_scale);
            if value_scale > scale || integer_digits > precision - scale {
                Err(Error::DecimalOutOfRange)
            } else {
                Ok(())
            }
        }
        (ColumnTypeKind::DateTime, Datum::DateTime(value)) => {
            if is_valid_datetime(*value) {
                Ok(())
            } else {
                Err(Error::DateTimeOutOfRange)
            }
        }
        (
            ColumnTypeKind::Char { length } | ColumnTypeKind::VarChar { length },
            Datum::Bytes(value),
        ) => {
            if value.len() <= length {
                Ok(())
            } else {
                Err(Error::TextTooLong)
            }
        }
        _ => Err(Error::DatumTypeMismatch),
    }
}

fn is_valid_datetime(value: Time) -> bool {
    value.get_time_type() == TimeType::DateTime
        && value.fsp() == 0
        && value.micro() == 0
        && !value.invalid_zero()
        && value.year() <= 9999
        && value.hour() <= 23
        && value.minute() <= 59
        && value.second() <= 59
        && value.day() <= value.last_day_of_month()
}

fn key_datum_flag(column: ColumnDescriptor) -> u8 {
    match column.column_type.0 {
        ColumnTypeKind::Int => INT_FLAG,
        ColumnTypeKind::Decimal { .. } => DECIMAL_FLAG,
        ColumnTypeKind::DateTime => UINT_FLAG,
        ColumnTypeKind::Char { .. } | ColumnTypeKind::VarChar { .. } => BYTES_FLAG,
    }
}

fn row_datum_flag(column: ColumnDescriptor) -> u8 {
    match column.column_type.0 {
        ColumnTypeKind::Int => VAR_INT_FLAG,
        ColumnTypeKind::Decimal { .. } => DECIMAL_FLAG,
        ColumnTypeKind::DateTime => UINT_FLAG,
        ColumnTypeKind::Char { .. } | ColumnTypeKind::VarChar { .. } => COMPACT_BYTES_FLAG,
    }
}

fn require_datum_flag(encoded: &[u8], expected: u8) -> Result<()> {
    match encoded.first() {
        Some(actual) if *actual == expected => Ok(()),
        Some(actual) if DATUM_DATA_NULL.contains(actual) => Ok(()),
        Some(_) => Err(Error::NonCanonicalValue),
        None => Err(Error::MalformedValue),
    }
}

fn to_tidb_values(values: &[Datum]) -> Vec<TiDbDatum> {
    values.iter().map(to_tidb_datum).collect()
}

fn to_tidb_datum(value: &Datum) -> TiDbDatum {
    match value {
        Datum::Null => TiDbDatum::Null,
        Datum::Int(value) => TiDbDatum::I64(*value),
        Datum::Decimal(value) => TiDbDatum::Dec(*value),
        Datum::DateTime(value) => TiDbDatum::Time(*value),
        Datum::Bytes(value) => TiDbDatum::Bytes(value.clone()),
    }
}

fn from_tidb_datum(column: ColumnDescriptor, value: TiDbDatum) -> Result<Datum> {
    let value = match (column.column_type.0, value) {
        (_, TiDbDatum::Null) => Datum::Null,
        (ColumnTypeKind::Int, TiDbDatum::I64(value)) => Datum::Int(value),
        (ColumnTypeKind::Decimal { .. }, TiDbDatum::Dec(value)) => Datum::Decimal(value),
        (ColumnTypeKind::DateTime, TiDbDatum::U64(value)) => {
            let mut context = EvalContext::default();
            let decoded = Time::from_packed_u64(&mut context, value, TimeType::DateTime, 0)
                .map_err(|_| Error::MalformedValue)?;
            if decoded
                .to_packed_u64(&mut context)
                .map_err(|_| Error::MalformedValue)?
                != value
            {
                return Err(Error::NonCanonicalValue);
            }
            Datum::DateTime(decoded)
        }
        (ColumnTypeKind::Char { .. } | ColumnTypeKind::VarChar { .. }, TiDbDatum::Bytes(value)) => {
            Datum::Bytes(value)
        }
        _ => return Err(Error::DatumTypeMismatch),
    };
    validate_value(column, &value)?;
    Ok(value)
}

fn read_handle_i64(remaining: &mut &[u8]) -> Result<i64> {
    require_handle_datum_flag(remaining, INT_FLAG)?;
    match remaining
        .read_datum()
        .map_err(|_| Error::InvalidRowHandle)?
    {
        TiDbDatum::I64(value) => Ok(value),
        _ => Err(Error::InvalidRowHandle),
    }
}

fn read_handle_u64(remaining: &mut &[u8]) -> Result<u64> {
    require_handle_datum_flag(remaining, UINT_FLAG)?;
    match remaining
        .read_datum()
        .map_err(|_| Error::InvalidRowHandle)?
    {
        TiDbDatum::U64(value) => Ok(value),
        _ => Err(Error::InvalidRowHandle),
    }
}

fn require_handle_datum_flag(encoded: &[u8], expected: u8) -> Result<()> {
    if encoded.first() == Some(&expected) {
        Ok(())
    } else {
        Err(Error::InvalidRowHandle)
    }
}

fn read_be_u64(encoded: &[u8]) -> u64 {
    let mut bytes = [0; 8];
    bytes.copy_from_slice(encoded);
    u64::from_be_bytes(bytes)
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use super::*;

    fn columns() -> Vec<ColumnDescriptor> {
        vec![
            ColumnDescriptor::new(1, ColumnType::int(), false).unwrap(),
            ColumnDescriptor::new(2, ColumnType::decimal(12, 2).unwrap(), false).unwrap(),
            ColumnDescriptor::new(3, ColumnType::datetime(), false).unwrap(),
            ColumnDescriptor::new(4, ColumnType::varchar(16).unwrap(), true).unwrap(),
        ]
    }

    fn values() -> Vec<Datum> {
        let time =
            Time::parse_datetime(&mut EvalContext::default(), "2026-07-23 08:00:00", 0, false)
                .unwrap();
        vec![
            Datum::Int(-7),
            Datum::Decimal(Decimal::from_str("123.45").unwrap()),
            Datum::DateTime(time),
            Datum::Null,
        ]
    }

    #[test]
    fn row_and_key_values_round_trip_with_schema_and_nulls() {
        let columns = columns();
        let values = values();
        let row = encode_row_value(9, &columns, &values).unwrap();
        assert_eq!(decode_row_value(9, &columns, &row).unwrap(), values);

        let key = encode_key_datums(&columns, &values).unwrap();
        assert_eq!(decode_key_datums_exact(&columns, &key).unwrap(), values);
        assert_eq!(
            compare_key_datums(columns[0], &Datum::Int(-2), &Datum::Int(3)).unwrap(),
            Ordering::Less
        );
    }

    #[test]
    fn clustered_and_hidden_handles_are_distinct_and_complete() {
        let primary = vec![
            ColumnDescriptor::new(1, ColumnType::int(), false).unwrap(),
            ColumnDescriptor::new(2, ColumnType::int(), false).unwrap(),
        ];
        let clustered = RowHandle::clustered(vec![Datum::Int(1), Datum::Int(2)]).unwrap();
        let encoded = encode_row_handle(&primary, &clustered).unwrap();
        assert_eq!(
            decode_row_handle(&primary, false, &encoded).unwrap(),
            clustered
        );

        let hidden = RowHandle::hidden_history(1, 2, TimeStamp::new(99), 7).unwrap();
        let encoded = encode_row_handle(&[], &hidden).unwrap();
        assert_eq!(decode_row_handle(&[], true, &encoded).unwrap(), hidden);
        assert_eq!(
            decode_row_handle(&primary, true, &encoded),
            Err(Error::InvalidRowHandle)
        );
        assert_eq!(format!("{hidden:?}"), "HiddenHistory(<redacted>)");

        let noncanonical = datum::encode_value(
            &mut EvalContext::default(),
            &[
                TiDbDatum::I64(1),
                TiDbDatum::I64(2),
                TiDbDatum::U64(99),
                TiDbDatum::U64(7),
            ],
        )
        .unwrap();
        assert_eq!(
            decode_row_handle(&[], true, &noncanonical),
            Err(Error::InvalidRowHandle)
        );

        let index_columns =
            vec![ColumnDescriptor::new(3, ColumnType::varchar(16).unwrap(), false).unwrap()];
        let index_values = vec![Datum::Bytes(b"smith".to_vec())];
        let suffix =
            encode_secondary_index_suffix(&index_columns, &index_values, &primary, &clustered)
                .unwrap();
        assert_eq!(
            decode_secondary_index_suffix(&index_columns, &primary, false, &suffix).unwrap(),
            (index_values, clustered)
        );
    }

    #[test]
    fn descriptor_and_value_bounds_fail_closed() {
        assert_eq!(
            ColumnType::decimal(4, 5),
            Err(Error::InvalidColumnDescriptor)
        );
        assert_eq!(ColumnType::varchar(0), Err(Error::InvalidColumnDescriptor));
        let decimal = ColumnDescriptor::new(1, ColumnType::decimal(4, 2).unwrap(), false).unwrap();
        assert_eq!(
            encode_key_datums(
                &[decimal],
                &[Datum::Decimal(Decimal::from_str("123.45").unwrap())],
            ),
            Err(Error::DecimalOutOfRange)
        );
        let text = ColumnDescriptor::new(1, ColumnType::varchar(2).unwrap(), false).unwrap();
        assert_eq!(
            encode_key_datums(&[text], &[Datum::Bytes(b"abc".to_vec())]),
            Err(Error::TextTooLong)
        );
        assert_eq!(decode_index_value(&encode_index_value()), Ok(()));
        assert_eq!(
            decode_index_value(&[2]),
            Err(Error::UnsupportedValueVersion)
        );
        assert_eq!(decode_index_value(&[1, 0]), Err(Error::MalformedValue));
    }

    #[test]
    fn numeric_text_null_and_row_size_boundaries_are_exact() {
        let int = ColumnDescriptor::new(1, ColumnType::int(), false).unwrap();
        let encoded = encode_key_datums(&[int], &[Datum::Int(i64::MIN)]).unwrap();
        assert_eq!(
            decode_key_datums_exact(&[int], &encoded).unwrap(),
            vec![Datum::Int(i64::MIN)]
        );
        assert_eq!(
            compare_key_datums(int, &Datum::Int(i64::MIN), &Datum::Int(i64::MAX)).unwrap(),
            Ordering::Less
        );

        let nullable = ColumnDescriptor::new(2, ColumnType::varchar(1).unwrap(), true).unwrap();
        assert_eq!(
            decode_row_value(
                1,
                &[nullable],
                &encode_row_value(1, &[nullable], &[Datum::Null]).unwrap(),
            )
            .unwrap(),
            vec![Datum::Null]
        );
        let non_nullable =
            ColumnDescriptor::new(2, ColumnType::varchar(1).unwrap(), false).unwrap();
        assert_eq!(
            encode_row_value(1, &[non_nullable], &[Datum::Null]),
            Err(Error::NullNotAllowed)
        );

        let max_text =
            ColumnDescriptor::new(3, ColumnType::varchar(MAX_TEXT_BYTES).unwrap(), false).unwrap();
        let text = Datum::Bytes(vec![b'x'; MAX_TEXT_BYTES]);
        let row = encode_row_value(1, &[max_text], std::slice::from_ref(&text)).unwrap();
        assert_eq!(decode_row_value(1, &[max_text], &row).unwrap(), vec![text]);
        assert_eq!(
            encode_row_value(
                1,
                &[max_text],
                &[Datum::Bytes(vec![b'x'; MAX_TEXT_BYTES + 1])],
            ),
            Err(Error::TextTooLong)
        );

        let columns = (1..=65)
            .map(|column_id| {
                ColumnDescriptor::new(
                    column_id,
                    ColumnType::varchar(MAX_TEXT_BYTES).unwrap(),
                    false,
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        let values = (0..columns.len())
            .map(|_| Datum::Bytes(vec![b'x'; MAX_TEXT_BYTES]))
            .collect::<Vec<_>>();
        assert_eq!(
            encode_row_value(1, &columns, &values),
            Err(Error::ValueTooLong)
        );
    }

    #[test]
    fn decimal_and_datetime_boundaries_preserve_exact_values() {
        let decimal = ColumnDescriptor::new(
            1,
            ColumnType::decimal(MAX_DECIMAL_PRECISION, MAX_DECIMAL_SCALE).unwrap(),
            false,
        )
        .unwrap();
        let maximum =
            Decimal::from_str("99999999999999999999999999999999999.999999999999999999999999999999")
                .unwrap();
        let row = encode_row_value(1, &[decimal], &[Datum::Decimal(maximum)]).unwrap();
        assert_eq!(
            decode_row_value(1, &[decimal], &row).unwrap(),
            vec![Datum::Decimal(maximum)]
        );
        let no_integer_digits =
            ColumnDescriptor::new(2, ColumnType::decimal(4, 4).unwrap(), false).unwrap();
        encode_key_datums(
            &[no_integer_digits],
            &[Datum::Decimal(Decimal::from_str("0.9999").unwrap())],
        )
        .unwrap();
        assert_eq!(
            encode_key_datums(
                &[no_integer_digits],
                &[Datum::Decimal(Decimal::from_str("1.0000").unwrap())],
            ),
            Err(Error::DecimalOutOfRange)
        );

        let datetime = ColumnDescriptor::new(3, ColumnType::datetime(), false).unwrap();
        let leap =
            Time::parse_datetime(&mut EvalContext::default(), "2024-02-29 23:59:59", 0, false)
                .unwrap();
        let encoded = encode_key_datums(&[datetime], &[Datum::DateTime(leap)]).unwrap();
        assert_eq!(
            decode_key_datums_exact(&[datetime], &encoded).unwrap(),
            vec![Datum::DateTime(leap)]
        );
    }

    #[test]
    fn decode_rejects_noncanonical_flags_and_invalid_datetime() {
        let int = ColumnDescriptor::new(1, ColumnType::int(), false).unwrap();
        let compact_int =
            datum::encode_value(&mut EvalContext::default(), &[TiDbDatum::I64(1)]).unwrap();
        assert_eq!(
            decode_key_datums_exact(&[int], &compact_int),
            Err(Error::NonCanonicalValue)
        );

        let mut comparable_int = vec![0; ROW_VALUE_HEADER_LEN + 1];
        comparable_int[..2].copy_from_slice(ROW_VALUE_MAGIC);
        comparable_int[2] = ROW_VALUE_VERSION;
        comparable_int[3..11].copy_from_slice(&1_u64.to_be_bytes());
        comparable_int[11..13].copy_from_slice(&1_u16.to_be_bytes());
        comparable_int.extend_from_slice(
            &datum::encode_key(&mut EvalContext::default(), &[TiDbDatum::I64(1)]).unwrap(),
        );
        assert_eq!(
            decode_row_value(1, &[int], &comparable_int),
            Err(Error::NonCanonicalValue)
        );

        let invalid_hms = 12_u64 << 12;
        let invalid_ymd = ((2026_u64 * 13 + 2) << 5) | 30;
        let invalid_packed = ((invalid_ymd << 17) | invalid_hms) << 24;
        let datetime = ColumnDescriptor::new(1, ColumnType::datetime(), false).unwrap();
        let mut invalid_row = vec![0; ROW_VALUE_HEADER_LEN + 1];
        invalid_row[..2].copy_from_slice(ROW_VALUE_MAGIC);
        invalid_row[2] = ROW_VALUE_VERSION;
        invalid_row[3..11].copy_from_slice(&1_u64.to_be_bytes());
        invalid_row[11..13].copy_from_slice(&1_u16.to_be_bytes());
        datum::encode_to(
            &mut EvalContext::default(),
            &mut invalid_row,
            &[TiDbDatum::U64(invalid_packed)],
            false,
        )
        .unwrap();
        assert_eq!(
            decode_row_value(1, &[datetime], &invalid_row),
            Err(Error::NonCanonicalValue)
        );

        let fractional = Time::parse_datetime(
            &mut EvalContext::default(),
            "2026-07-23 08:00:00.123",
            3,
            false,
        )
        .unwrap();
        assert_eq!(
            encode_key_datums(&[datetime], &[Datum::DateTime(fractional)]),
            Err(Error::DateTimeOutOfRange)
        );
    }
}
