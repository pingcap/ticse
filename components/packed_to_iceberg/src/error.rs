// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{backtrace::Backtrace, fmt, num::TryFromIntError, time::SystemTimeError};

use arrow_schema::{ArrowError, DataType as ArrowDataType};
use engine_traits::Error as EngineError;
use kvengine::dfs::Error as DfsError;
use parquet::errors::ParquetError as RawParquetError;
use thiserror::Error as ThisError;
use tidb_query_datatype::codec::{data_type::VectorValue, mysql::Time};
use url::ParseError as UrlParseError;

pub type Result<T> = std::result::Result<T, Error>;

/// TiDB decoded vector type accepted by one Arrow conversion branch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum VecValKind {
    Int,
    Real,
    Decimal,
    Bytes,
    DateTime,
    Duration,
    Json,
    Enum,
    Set,
    VectorFloat32,
}

impl VecValKind {
    pub(crate) fn of(value: &VectorValue) -> Self {
        match value {
            VectorValue::Int(_) => Self::Int,
            VectorValue::Real(_) => Self::Real,
            VectorValue::Decimal(_) => Self::Decimal,
            VectorValue::Bytes(_) => Self::Bytes,
            VectorValue::DateTime(_) => Self::DateTime,
            VectorValue::Duration(_) => Self::Duration,
            VectorValue::Json(_) => Self::Json,
            VectorValue::Enum(_) => Self::Enum,
            VectorValue::Set(_) => Self::Set,
            VectorValue::VectorFloat32(_) => Self::VectorFloat32,
        }
    }
}

impl fmt::Display for VecValKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Int => f.write_str("VectorValue::Int"),
            Self::Real => f.write_str("VectorValue::Real"),
            Self::Decimal => f.write_str("VectorValue::Decimal"),
            Self::Bytes => f.write_str("VectorValue::Bytes"),
            Self::DateTime => f.write_str("VectorValue::DateTime"),
            Self::Duration => f.write_str("VectorValue::Duration"),
            Self::Json => f.write_str("VectorValue::Json"),
            Self::Enum => f.write_str("VectorValue::Enum"),
            Self::Set => f.write_str("VectorValue::Set"),
            Self::VectorFloat32 => f.write_str("VectorValue::VectorFloat32"),
        }
    }
}

/// Structured failures raised while converting TiDB datums to Parquet values.
#[derive(Clone, Debug, PartialEq, Eq, ThisError)]
#[non_exhaustive]
pub enum ParquetTypeConversionError {
    #[error("column {column_name} is null but the Iceberg field is required")]
    RequiredFieldNull { column_name: String },
    #[error(
        "column {column_name} expected i64-compatible integer for parquet encoding, got u64 value {value}"
    )]
    IntegerOutOfRange { column_name: String, value: u64 },
    #[error(
        "column {column_name} has invalid TiDB datetime {year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}.{microsecond:06}"
    )]
    InvalidDateTime {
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

pub(crate) type ParquetColumnValueResult<T> = std::result::Result<T, ParquetColumnValueError>;

/// Failure while converting one decoded TiDB value without column or row
/// context. Callers that know the output column attach that context later.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ArrowValueConversionError {
    InvalidDateTime(Time),
    IntegerOutOfI32Range { value: String },
    InvalidDecimalValue { value: String, reason: String },
}

/// Failure while appending one decoded vector column to an Arrow builder.
///
/// The caller that owns the output column name turns this into the public
/// error.
#[derive(Debug)]
pub(crate) enum ParquetColumnValueError {
    RequiredFieldNull,
    InvalidBooleanInteger {
        value: i64,
    },
    IntegerOutOfRange {
        value: u64,
    },
    InvalidDateTime {
        value: Time,
    },
    IntegerOutOfI32Range {
        value: String,
    },
    InvalidDecimalValue {
        value: String,
        reason: String,
    },
    UnexpectedVectorValue {
        expected: VecValKind,
        actual: VecValKind,
    },
    UnexpectedVectorValues {
        expected: &'static [VecValKind],
        actual: VecValKind,
    },
    BuilderMismatch {
        expected: &'static str,
    },
    UnsupportedArrowType {
        actual: ArrowDataType,
    },
}

impl ParquetColumnValueError {
    pub(crate) fn value_conversion(source: ArrowValueConversionError) -> Self {
        match source {
            ArrowValueConversionError::InvalidDateTime(value) => Self::InvalidDateTime { value },
            ArrowValueConversionError::IntegerOutOfI32Range { value } => {
                Self::IntegerOutOfI32Range { value }
            }
            ArrowValueConversionError::InvalidDecimalValue { value, reason } => {
                Self::InvalidDecimalValue { value, reason }
            }
        }
    }

    pub(crate) fn unexpected_vector_value(expected: VecValKind, actual: &VectorValue) -> Self {
        Self::UnexpectedVectorValue {
            expected,
            actual: VecValKind::of(actual),
        }
    }

    pub(crate) fn unexpected_vector_values(
        expected: &'static [VecValKind],
        actual: &VectorValue,
    ) -> Self {
        Self::UnexpectedVectorValues {
            expected,
            actual: VecValKind::of(actual),
        }
    }

    pub(crate) fn builder_mismatch(expected: &'static str) -> Self {
        Self::BuilderMismatch { expected }
    }

    pub(crate) fn into_error(self, column_name: &str) -> Error {
        match self {
            Self::RequiredFieldNull => {
                ParquetTypeConversionError::RequiredFieldNull {
                    column_name: column_name.to_owned(),
                }
                .into()
            }
            Self::InvalidBooleanInteger { value } => ErrorKind::RawMessage(
                format_args!("column {column_name} has invalid boolean integer value {value}")
                    .to_string(),
            )
            .into(),
            Self::IntegerOutOfRange { value } => {
                ParquetTypeConversionError::IntegerOutOfRange {
                    column_name: column_name.to_owned(),
                    value,
                }
                .into()
            }
            Self::InvalidDateTime { value } => {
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
            Self::IntegerOutOfI32Range { value } => ErrorKind::RawMessage(
                format_args!(
                    "column {column_name} expected i32-compatible integer for parquet encoding, got value {value}"
                )
                .to_string(),
            )
            .into(),
            Self::InvalidDecimalValue { value, reason } => ErrorKind::RawMessage(
                format_args!("column {column_name} has invalid decimal value {value}: {reason}")
                    .to_string(),
            )
            .into(),
            Self::UnexpectedVectorValue { expected, actual } => ErrorKind::RawMessage(
                format_args!(
                    "column {column_name} expected {expected} value but decoded vector has {actual}"
                )
                .to_string(),
            )
            .into(),
            Self::UnexpectedVectorValues { expected, actual } => ErrorKind::RawMessage(
                format_args!(
                    "column {column_name} expected {} value but decoded vector has {actual}",
                    VecValKindList(expected)
                )
                .to_string(),
            )
            .into(),
            Self::BuilderMismatch { expected } => ErrorKind::RawMessage(
                format_args!("internal Arrow column builder mismatch while appending {expected}")
                    .to_string(),
            )
            .into(),
            Self::UnsupportedArrowType { actual } => ErrorKind::RawMessage(
                format_args!(
                    "column {column_name} has unsupported Arrow type {actual:?} for packed Iceberg export"
                )
                .to_string(),
            )
            .into(),
        }
    }
}

struct VecValKindList(&'static [VecValKind]);

impl fmt::Display for VecValKindList {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (idx, kind) in self.0.iter().enumerate() {
            if idx > 0 {
                f.write_str(" or ")?;
            }
            kind.fmt(f)?;
        }
        Ok(())
    }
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
    #[error("invalid packed export config {name}: {reason}")]
    InvalidPackedExportConfig { name: &'static str, reason: String },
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
        let mut l = f.debug_struct("Error");
        l.field("kind", &self.kind);
        l.field("contexts", &self.contexts);
        l.field("backtrace", &self.backtrace);
        l.finish()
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
