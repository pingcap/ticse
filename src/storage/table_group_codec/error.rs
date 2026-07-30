// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{error, fmt, result};

/// Fixed failure classes for Table Group key construction and ownership decode.
///
/// Variants deliberately retain no raw key bytes or object identities.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    InvalidKeyspaceId,
    InvalidTableGroupId,
    InvalidFragmentCount,
    InvalidEncodedKey,
    KeyspaceMismatch,
    TableGroupMismatch,
    FragmentMismatch,
    CatalogFragmentMismatch,
    KeyLayoutMismatch,
    MagicMismatch,
    UnsupportedVersion,
    UnknownFamily,
    UnknownCatalogSubtype,
    Truncated,
    ZeroTableGroupId,
    ZeroObjectId,
    TrailingBytes,
    EmptyPayload,
    InvalidRange,
    PrefixEndOverflow,
    EncodedLengthOverflow,
    KeyTooLong,
    InvalidColumnDescriptor,
    DuplicateColumnId,
    ColumnOrder,
    ColumnCountMismatch,
    InvalidSchemaVersion,
    SchemaVersionMismatch,
    NullNotAllowed,
    DatumTypeMismatch,
    DecimalOutOfRange,
    DateTimeOutOfRange,
    TextTooLong,
    MalformedValue,
    UnsupportedValueVersion,
    ValueTooLong,
    NonCanonicalValue,
    InvalidRowHandle,
    CatalogJson,
    CatalogVersionMismatch,
}

impl fmt::Display for Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::InvalidKeyspaceId => "invalid ApiV2 keyspace ID",
            Self::InvalidTableGroupId => "invalid Table Group ID",
            Self::InvalidFragmentCount => "invalid Table Group fragment count",
            Self::InvalidEncodedKey => "invalid encoded transaction key",
            Self::KeyspaceMismatch => "Table Group key belongs to another keyspace",
            Self::TableGroupMismatch => "Table Group key belongs to another group",
            Self::FragmentMismatch => "Table Group key belongs to another fragment",
            Self::CatalogFragmentMismatch => "Table Group catalog belongs to fragment zero",
            Self::KeyLayoutMismatch => "Table Group key uses another physical layout",
            Self::MagicMismatch => "Table Group key magic mismatch",
            Self::UnsupportedVersion => "unsupported Table Group key version",
            Self::UnknownFamily => "unknown Table Group key family",
            Self::UnknownCatalogSubtype => "unknown Table Group catalog key subtype",
            Self::Truncated => "truncated Table Group key",
            Self::ZeroTableGroupId => "Table Group key contains a zero group ID",
            Self::ZeroObjectId => "Table Group key contains a zero object ID",
            Self::TrailingBytes => "fixed Table Group key contains trailing bytes",
            Self::EmptyPayload => "Table Group data key contains an empty payload",
            Self::InvalidRange => "Table Group key range is empty or reversed",
            Self::PrefixEndOverflow => "Table Group key prefix has no exclusive end",
            Self::EncodedLengthOverflow => "Table Group key length overflow",
            Self::KeyTooLong => "Table Group key exceeds the configured format limit",
            Self::InvalidColumnDescriptor => "invalid Table Group column descriptor",
            Self::DuplicateColumnId => "duplicate Table Group column ID",
            Self::ColumnOrder => "Table Group columns are not in canonical order",
            Self::ColumnCountMismatch => "Table Group column and value counts differ",
            Self::InvalidSchemaVersion => "invalid Table Group schema version",
            Self::SchemaVersionMismatch => "Table Group row schema version mismatch",
            Self::NullNotAllowed => "NULL is not allowed by the Table Group column",
            Self::DatumTypeMismatch => "Table Group datum type does not match its column",
            Self::DecimalOutOfRange => "Table Group decimal exceeds precision or scale",
            Self::DateTimeOutOfRange => "Table Group datetime is not second precision",
            Self::TextTooLong => "Table Group text exceeds its declared byte length",
            Self::MalformedValue => "malformed Table Group value",
            Self::UnsupportedValueVersion => "unsupported Table Group value version",
            Self::ValueTooLong => "Table Group value exceeds the format limit",
            Self::NonCanonicalValue => "Table Group value is not canonical",
            Self::InvalidRowHandle => "invalid Table Group row handle",
            Self::CatalogJson => "invalid Table Group catalog JSON",
            Self::CatalogVersionMismatch => "Table Group catalog record version mismatch",
        };
        formatter.write_str(message)
    }
}

impl error::Error for Error {}

pub type Result<T> = result::Result<T, Error>;
