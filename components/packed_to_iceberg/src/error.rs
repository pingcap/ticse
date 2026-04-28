// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{backtrace::Backtrace, fmt, num::TryFromIntError, time::SystemTimeError};

use engine_traits::Error as EngineError;
use kvengine::dfs::Error as DfsError;
use parquet::errors::ParquetError as RawParquetError;
use thiserror::Error as ThisError;
use url::ParseError as UrlParseError;

pub type Result<T> = std::result::Result<T, Error>;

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
    #[error("{entity} {name} not found")]
    NotFound { entity: &'static str, name: String },
    #[error("duplicate export target {database}.{table}")]
    DuplicateTarget { database: String, table: String },
    #[error("{0}")]
    Keyspace(#[from] EngineError),
    #[error("{0}")]
    Iceberg(#[from] iceberg::Error),
    #[error("{0}")]
    Json(#[from] serde_json::Error),
    #[error("{0}")]
    Parquet(#[from] RawParquetError),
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
