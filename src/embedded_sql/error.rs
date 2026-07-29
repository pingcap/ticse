// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    error::Error as StdError,
    fmt::{self, Debug, Display, Formatter},
    io,
};

use super::types::{
    CatalogErrorKind, CheckErrorKind, ConfigurationError, DdlErrorKind, ErrorClass,
    RecoveryErrorKind, RowErrorKind,
};

/// A typed embedded-SQL failure whose diagnostics never retain SQL or values.
pub enum Error {
    /// Configuration failed validation before runtime resources were created.
    InvalidConfiguration {
        /// Fixed configuration failure reason.
        reason: ConfigurationError,
    },
    /// Parsed input is valid but outside the supported U5 surface.
    Unsupported {
        /// Fixed unsupported-operation class.
        class: ErrorClass,
    },
    /// Client or protocol input failed bounded validation.
    InvalidInput {
        /// Fixed invalid-input class.
        class: ErrorClass,
    },
    /// The U4 transaction dependency returned an error.
    LocalTransaction {
        /// Typed U4 source retained without exposing its text in diagnostics.
        source: Box<crate::storage::local_txn::Error>,
    },
    /// A bounded pessimistic lock wait expired before the lock was released.
    LockWaitTimeout {
        /// Typed U4 source retained without exposing lock identity.
        source: Box<crate::storage::local_txn::Error>,
    },
    /// The lock manager selected this transaction as a deadlock victim.
    Deadlock {
        /// Typed U4 source retained without exposing the wait chain.
        source: Box<crate::storage::local_txn::Error>,
    },
    /// U4 returned a success shape that violates the SQL executor contract.
    LocalTransactionInvariant,
    /// The dedicated SQL runtime violated an internal lifecycle invariant.
    RuntimeInvariant,
    /// A socket or runtime IO operation failed.
    Transport {
        /// IO source retained for operators but redacted from Display and
        /// Debug.
        source: io::Error,
    },
    /// New work was attempted after SQL shutdown began.
    ShuttingDown,
    /// Catalog lookup, decoding, or snapshot validation failed.
    Catalog {
        /// Fixed catalog failure reason.
        kind: CatalogErrorKind,
    },
    /// DDL admission or one durable phase failed.
    Ddl {
        /// Fixed DDL failure reason.
        kind: DdlErrorKind,
    },
    /// TPCC row binding, encoding, or duplicate validation failed.
    Row {
        /// Fixed row failure reason.
        kind: RowErrorKind,
    },
    /// A frozen TPCC check plan failed validation or execution.
    Check {
        /// Fixed check failure reason.
        kind: CheckErrorKind,
    },
    /// Startup or deterministic catalog recovery failed.
    Recovery {
        /// Fixed recovery failure reason.
        kind: RecoveryErrorKind,
    },
}

impl Error {
    /// Returns the stable, redacted class of this failure.
    pub fn class(&self) -> ErrorClass {
        match self {
            Self::InvalidConfiguration { .. } => ErrorClass::Configuration,
            Self::Unsupported { class } | Self::InvalidInput { class } => *class,
            Self::LocalTransaction { source } if source.is_undetermined() => {
                ErrorClass::Undetermined
            }
            Self::LocalTransaction { .. }
            | Self::LockWaitTimeout { .. }
            | Self::Deadlock { .. } => ErrorClass::LocalTransaction,
            Self::LocalTransactionInvariant => ErrorClass::LocalTransaction,
            Self::RuntimeInvariant => ErrorClass::Shutdown,
            Self::Transport { .. } => ErrorClass::Transport,
            Self::ShuttingDown => ErrorClass::Shutdown,
            Self::Catalog { kind } => kind.class(),
            Self::Ddl { kind } => kind.class(),
            Self::Row { kind } => kind.class(),
            Self::Check { kind } => kind.class(),
            Self::Recovery { kind } => kind.class(),
        }
    }
}

impl Display for Error {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfiguration { reason } => {
                write!(formatter, "invalid embedded SQL configuration: {reason:?}")
            }
            Self::Unsupported { class } => {
                write!(
                    formatter,
                    "embedded SQL operation is unsupported: {class:?}"
                )
            }
            Self::InvalidInput { class } => {
                write!(formatter, "embedded SQL input is invalid: {class:?}")
            }
            Self::LocalTransaction { source } if source.is_undetermined() => {
                formatter.write_str("embedded SQL transaction outcome is undetermined")
            }
            Self::LocalTransaction { .. } => {
                formatter.write_str("embedded SQL local transaction failed")
            }
            Self::LockWaitTimeout { .. } => formatter.write_str("embedded SQL lock wait timed out"),
            Self::Deadlock { .. } => formatter.write_str("embedded SQL transaction deadlocked"),
            Self::LocalTransactionInvariant => {
                formatter.write_str("embedded SQL local transaction returned an invalid result")
            }
            Self::RuntimeInvariant => {
                formatter.write_str("embedded SQL runtime violated an internal invariant")
            }
            Self::Transport { .. } => formatter.write_str("embedded SQL transport failed"),
            Self::ShuttingDown => formatter.write_str("embedded SQL server is shutting down"),
            Self::Catalog { kind } => {
                write!(formatter, "embedded SQL catalog failed: {kind:?}")
            }
            Self::Ddl { kind } => write!(formatter, "embedded SQL DDL failed: {kind:?}"),
            Self::Row { kind } => write!(formatter, "embedded SQL row failed: {kind:?}"),
            Self::Check { kind } => {
                write!(formatter, "embedded SQL check failed: {kind:?}")
            }
            Self::Recovery { kind } => {
                write!(formatter, "embedded SQL recovery failed: {kind:?}")
            }
        }
    }
}

impl Debug for Error {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        Display::fmt(self, formatter)
    }
}

impl StdError for Error {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            Self::LocalTransaction { source }
            | Self::LockWaitTimeout { source }
            | Self::Deadlock { source } => Some(source.as_ref()),
            Self::Transport { source } => Some(source),
            _ => None,
        }
    }
}

impl From<crate::storage::local_txn::Error> for Error {
    fn from(source: crate::storage::local_txn::Error) -> Self {
        Self::LocalTransaction {
            source: Box::new(source),
        }
    }
}

impl From<io::Error> for Error {
    fn from(source: io::Error) -> Self {
        match source.kind() {
            io::ErrorKind::InvalidData | io::ErrorKind::UnexpectedEof => Self::InvalidInput {
                class: ErrorClass::MalformedProtocol,
            },
            io::ErrorKind::OutOfMemory => Self::InvalidInput {
                class: ErrorClass::ResourceLimit,
            },
            io::ErrorKind::PermissionDenied => Self::InvalidInput {
                class: ErrorClass::Authentication,
            },
            _ => Self::Transport { source },
        }
    }
}

pub type Result<T> = std::result::Result<T, Error>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_classes_are_bounded_and_sources_are_redacted() {
        let error = Error::from(io::Error::other("raw-sql-and-password"));
        assert_eq!(error.class(), ErrorClass::Transport);
        assert!(!error.to_string().contains("raw-sql-and-password"));
        assert!(error.source().is_some());

        for (kind, class) in [
            (io::ErrorKind::InvalidData, ErrorClass::MalformedProtocol),
            (io::ErrorKind::UnexpectedEof, ErrorClass::MalformedProtocol),
            (io::ErrorKind::OutOfMemory, ErrorClass::ResourceLimit),
            (io::ErrorKind::PermissionDenied, ErrorClass::Authentication),
        ] {
            let error = Error::from(io::Error::new(kind, "sensitive-protocol-input"));
            assert_eq!(error.class(), class);
            assert!(error.source().is_none());
            assert!(!error.to_string().contains("sensitive-protocol-input"));
        }
    }

    #[test]
    fn u6_domain_errors_are_typed_fixed_and_redacted() {
        let errors = [
            (
                Error::Catalog {
                    kind: CatalogErrorKind::CorruptRecord,
                },
                ErrorClass::InvalidSessionState,
            ),
            (
                Error::Ddl {
                    kind: DdlErrorKind::QueueFull,
                },
                ErrorClass::ResourceLimit,
            ),
            (
                Error::Row {
                    kind: RowErrorKind::Duplicate,
                },
                ErrorClass::InvalidParameter,
            ),
            (
                Error::Check {
                    kind: CheckErrorKind::CorruptRow,
                },
                ErrorClass::LocalTransaction,
            ),
            (
                Error::Recovery {
                    kind: RecoveryErrorKind::Undetermined,
                },
                ErrorClass::Undetermined,
            ),
        ];

        for (error, class) in errors {
            assert_eq!(error.class(), class);
            assert!(error.source().is_none());
            let diagnostic = format!("{error:?}");
            for forbidden in ["sql-text", "row-value", "operation-token", "region_id"] {
                assert!(!diagnostic.contains(forbidden));
            }
        }

        for kind in [
            CatalogErrorKind::UnknownDatabase,
            CatalogErrorKind::NoDatabaseSelected,
        ] {
            let error = Error::Catalog { kind };
            assert_eq!(error.class(), ErrorClass::InvalidSessionState);
            assert!(!format!("{error:?}").contains("client-database-name"));
        }

        for error in [
            Error::LockWaitTimeout {
                source: Box::new(crate::storage::local_txn::Error::Disabled),
            },
            Error::Deadlock {
                source: Box::new(crate::storage::local_txn::Error::Disabled),
            },
        ] {
            assert_eq!(error.class(), ErrorClass::LocalTransaction);
            assert!(error.source().is_some());
            assert!(!format!("{error:?}").contains("lock-key-or-wait-chain"));
        }
    }
}
