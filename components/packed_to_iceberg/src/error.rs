// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{backtrace::Backtrace, fmt, num::TryFromIntError, time::SystemTimeError};

use arrow_schema::ArrowError;
use engine_traits::Error as EngineError;
use iceberg::spec::{PrimitiveType as IcebergSpecPrimitiveType, Type as IcebergSpecType};
use kvengine::dfs::Error as DfsError;
use parquet::errors::ParquetError as RawParquetError;
use thiserror::Error as ThisError;
use tidb_query_datatype::codec::Datum;
use url::ParseError as UrlParseError;

pub type Result<T> = std::result::Result<T, Error>;

/// Parquet physical value type used by the packed-to-Iceberg encoder.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParquetPhysicalType {
    Bool,
    Int32,
    Int64,
    Float,
    Double,
    ByteArray,
    FixedLenByteArray,
}

impl fmt::Display for ParquetPhysicalType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bool => f.write_str("bool"),
            Self::Int32 => f.write_str("int32"),
            Self::Int64 => f.write_str("int64"),
            Self::Float => f.write_str("float"),
            Self::Double => f.write_str("double"),
            Self::ByteArray => f.write_str("byte-array"),
            Self::FixedLenByteArray => f.write_str("fixed-len-byte-array"),
        }
    }
}

/// TiDB datum category expected while converting a column to Parquet values.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParquetDatumExpectation {
    Boolean,
    Integer,
    Date,
    Datetime,
    Decimal,
    Floating,
    StringCompatible,
    BinaryCompatible,
}

impl fmt::Display for ParquetDatumExpectation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Boolean => f.write_str("boolean"),
            Self::Integer => f.write_str("integer"),
            Self::Date => f.write_str("date"),
            Self::Datetime => f.write_str("datetime"),
            Self::Decimal => f.write_str("decimal"),
            Self::Floating => f.write_str("floating-point"),
            Self::StringCompatible => f.write_str("string-compatible"),
            Self::BinaryCompatible => f.write_str("binary-compatible"),
        }
    }
}

/// TiDB datum category observed while converting a column to Parquet values.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TidbDatumType {
    Null,
    I64,
    U64,
    F64,
    Duration,
    Bytes,
    Decimal,
    Time,
    Json,
    VectorFloat32,
    Enum,
    Set,
    Min,
    Max,
}

impl TidbDatumType {
    /// Returns the observed TiDB datum category for a decoded datum.
    pub fn of(value: &Datum) -> Self {
        match value {
            Datum::Null => Self::Null,
            Datum::I64(_) => Self::I64,
            Datum::U64(_) => Self::U64,
            Datum::F64(_) => Self::F64,
            Datum::Dur(_) => Self::Duration,
            Datum::Bytes(_) => Self::Bytes,
            Datum::Dec(_) => Self::Decimal,
            Datum::Time(_) => Self::Time,
            Datum::Json(_) => Self::Json,
            Datum::VectorFloat32(_) => Self::VectorFloat32,
            Datum::Enum(_) => Self::Enum,
            Datum::Set(_) => Self::Set,
            Datum::Min => Self::Min,
            Datum::Max => Self::Max,
        }
    }
}

impl fmt::Display for TidbDatumType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => f.write_str("null"),
            Self::I64 => f.write_str("i64"),
            Self::U64 => f.write_str("u64"),
            Self::F64 => f.write_str("f64"),
            Self::Duration => f.write_str("duration"),
            Self::Bytes => f.write_str("bytes"),
            Self::Decimal => f.write_str("decimal"),
            Self::Time => f.write_str("time"),
            Self::Json => f.write_str("json"),
            Self::VectorFloat32 => f.write_str("vector-float32"),
            Self::Enum => f.write_str("enum"),
            Self::Set => f.write_str("set"),
            Self::Min => f.write_str("min"),
            Self::Max => f.write_str("max"),
        }
    }
}

/// Structured failures raised while converting TiDB datums to Parquet values.
#[derive(Clone, Debug, PartialEq, Eq, ThisError)]
#[non_exhaustive]
pub enum ParquetTypeConversionError {
    #[error("field {field_name} has non-primitive Iceberg type {field_type:?}")]
    NonPrimitiveIcebergField {
        field_name: String,
        field_type: IcebergSpecType,
    },
    #[error("parquet encoding does not support Iceberg field {column_name} type {iceberg_type:?}")]
    UnsupportedIcebergPrimitive {
        column_name: String,
        iceberg_type: IcebergSpecPrimitiveType,
    },
    #[error(
        "parquet {physical_type} encoding does not support Iceberg field {column_name} type {iceberg_type:?}"
    )]
    UnsupportedPhysicalEncoding {
        column_name: String,
        physical_type: ParquetPhysicalType,
        iceberg_type: IcebergSpecPrimitiveType,
    },
    #[error("row {row_idx} column {column_name} is null but the Iceberg field is required")]
    RequiredFieldNull { row_idx: usize, column_name: String },
    #[error(
        "row {row_idx} column {column_name} expected {expected} datum for parquet encoding, got {actual}"
    )]
    UnexpectedDatum {
        row_idx: usize,
        column_name: String,
        expected: ParquetDatumExpectation,
        actual: TidbDatumType,
    },
    #[error(
        "row {row_idx} column {column_name} expected i64-compatible integer for parquet encoding, got u64 value {value}"
    )]
    IntegerOutOfRange {
        row_idx: usize,
        column_name: String,
        value: u64,
    },
    #[error(
        "row {row_idx} column {column_name} has invalid TiDB datetime {year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}.{microsecond:06}"
    )]
    InvalidDateTime {
        row_idx: usize,
        column_name: String,
        year: u32,
        month: u32,
        day: u32,
        hour: u32,
        minute: u32,
        second: u32,
        microsecond: u32,
    },
}

/// Packed-to-Iceberg failure with a typed category, context stack, and captured
/// stack trace.
#[derive(Debug)]
pub struct Error {
    kind: ErrorKind,
    contexts: Vec<String>,
    backtrace: Backtrace,
}

/// The stable failure categories surfaced by the packed-to-Iceberg library.
#[derive(Debug, ThisError)]
#[non_exhaustive]
pub enum ErrorKind {
    #[error("{0}")]
    RawMessage(String),
    #[error("{0}")]
    ParquetTypeConversion(ParquetTypeConversionError),
    #[error("{name} cannot be empty")]
    EmptyIcebergValue { name: &'static str },
    #[error("invalid iceberg object location {location}: {reason}")]
    InvalidIcebergObjectLocation { location: String, reason: String },
    #[error("cannot {operation}: {reason}")]
    InvalidIcebergOperation {
        operation: &'static str,
        reason: String,
    },
    #[error("cannot publish incompatible iceberg batches together: {reason}")]
    IncompatibleIcebergBatches { reason: String },
    #[error("iceberg {metric} overflowed while summarizing snapshot at {location}")]
    IcebergSnapshotSummaryOverflow {
        metric: &'static str,
        location: String,
    },
    #[error("{0}")]
    Keyspace(#[from] EngineError),
    #[error("{0}")]
    Iceberg(#[from] iceberg::Error),
    #[error("{0}")]
    Json(#[from] serde_json::Error),
    #[error("{0}")]
    Parquet(#[from] RawParquetError),
    #[error("{0}")]
    Arrow(#[from] ArrowError),
    #[error("{0}")]
    Dfs(#[from] DfsError),
    #[error("{0}")]
    Url(#[from] UrlParseError),
    #[error("{0}")]
    SystemTime(#[from] SystemTimeError),
    #[error("{0}")]
    IntConversion(#[from] TryFromIntError),
}

/// Adds export context while converting a typed source error into
/// `packed_to_iceberg::Error`.
pub trait ResultContext<T> {
    fn with_context(self, message: impl fmt::Display) -> Result<T>;
}

impl<T, E> ResultContext<T> for std::result::Result<T, E>
where
    E: Into<ErrorKind>,
{
    fn with_context(self, message: impl fmt::Display) -> Result<T> {
        self.map_err(|source| {
            let mut error = Error::from(source.into());
            error.push_context(message);
            error
        })
    }
}

impl<T> ResultContext<T> for std::result::Result<T, Error> {
    fn with_context(self, message: impl fmt::Display) -> Result<T> {
        self.map_err(|mut error| {
            error.push_context(message);
            error
        })
    }
}

impl Error {
    fn new(kind: ErrorKind) -> Self {
        Self {
            kind,
            contexts: Vec::new(),
            backtrace: Backtrace::capture(),
        }
    }

    fn push_context(&mut self, message: impl fmt::Display) {
        self.contexts.push(message.to_string());
    }

    /// Return the typed error category.
    pub fn kind(&self) -> &ErrorKind {
        &self.kind
    }

    /// Return all context frames added while the error propagated.
    pub fn contexts(&self) -> &[String] {
        &self.contexts
    }

    /// Return the stack trace captured when this error value was created.
    pub fn backtrace(&self) -> &Backtrace {
        &self.backtrace
    }
}

impl From<ErrorKind> for Error {
    fn from(kind: ErrorKind) -> Self {
        Self::new(kind)
    }
}

impl From<ParquetTypeConversionError> for ErrorKind {
    fn from(error: ParquetTypeConversionError) -> Self {
        Self::ParquetTypeConversion(error)
    }
}

impl From<ParquetTypeConversionError> for Error {
    fn from(error: ParquetTypeConversionError) -> Self {
        ErrorKind::from(error).into()
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(context) = self.contexts.last() {
            context.fmt(f)
        } else {
            self.kind.fmt(f)
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.kind.source()
    }
}

#[cfg(test)]
mod tests {
    use kvengine::dfs;

    use super::*;

    #[test]
    fn error_context_preserves_source_and_context_stack() {
        let origin: Error = ErrorKind::RawMessage("bad warehouse root".to_string()).into();
        assert!(matches!(origin.kind(), ErrorKind::RawMessage(_)));

        let source = dfs::Error::Other("put failed".to_owned());
        let wrapped = Err::<(), _>(source)
            .with_context("failed to write data file")
            .with_context("failed to publish table")
            .unwrap_err();
        assert!(matches!(wrapped.kind(), ErrorKind::Dfs(_)));
        assert!(std::error::Error::source(&wrapped).is_some());
        assert_eq!(
            wrapped
                .contexts()
                .iter()
                .map(|ctx| ctx.as_str())
                .collect::<Vec<_>>(),
            vec!["failed to write data file", "failed to publish table"]
        );
        assert_eq!(wrapped.to_string(), "failed to publish table");
    }
}
