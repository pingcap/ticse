// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Classify typed failures before dropping dependency diagnostics and
//! credentials.

use std::{error::Error, io};

use rfstore::store::classic_restore::worker_protocol::ErrorReason;

pub(super) fn classify(mut error: &(dyn Error + 'static)) -> ErrorReason {
    loop {
        if matches!(
            error.downcast_ref::<rfstore::Error>(),
            Some(rfstore::Error::Codec(_) | rfstore::Error::TxnTypes(_))
        ) {
            return ErrorReason::Corruption;
        }
        if let Some(error) = error.downcast_ref::<kvengine::Error>() {
            match error {
                // The existing allocator exposes its exhausted timeout with this variant.
                kvengine::Error::ErrAllocId(_) => return ErrorReason::DependencyUnavailable,
                kvengine::Error::Io { err, .. } => return classify(err),
                kvengine::Error::DfsError(err) => return classify(err),
                _ => {}
            }
        }
        if let Some(error) = error.downcast_ref::<kvengine::dfs::Error>() {
            use kvengine::dfs::Error::*;
            return match error {
                ReadOnly => ErrorReason::PermissionDenied,
                S3Response {
                    status: 401 | 403, ..
                } => ErrorReason::PermissionDenied,
                S3Response {
                    status: 408 | 429 | 500 | 502 | 503 | 504,
                    ..
                }
                | S3Transport(_)
                | MemoryQuotaWaitTimeout { .. } => ErrorReason::DependencyUnavailable,
                S3Response { status: 400, .. } | S3Configuration(_) => ErrorReason::InvalidArgument,
                IoKind { kind, .. } => classify(&io::Error::from(*kind)),
                _ => ErrorReason::Internal,
            };
        }
        if let Some(error) = error.downcast_ref::<sst_importer::Error>() {
            use sst_importer::Error::*;
            match error {
                CannotReadExternalStorage { err, .. } if err.kind() == io::ErrorKind::NotFound => {
                    return ErrorReason::SourceNotFound;
                }
                FileCorrupted(..) | BadFormat(..) | CodecError(..) => {
                    return ErrorReason::Corruption;
                }
                WrongKeyPrefix { .. }
                | InvalidSstPath(..)
                | InvalidChunk
                | InvalidKeyMode { .. } => return ErrorReason::InvalidArgument,
                IncompatibleApiVersion => return ErrorReason::Unsupported,
                _ => {}
            }
        }
        if let Some(error) = error.downcast_ref::<legacy_sst::Error>() {
            match error {
                legacy_sst::Error::Corruption(_) => return ErrorReason::Corruption,
                legacy_sst::Error::Unsupported(_) => return ErrorReason::Unsupported,
                _ => {}
            }
        }
        if let Some(error) = error.downcast_ref::<io::Error>() {
            match error.kind() {
                io::ErrorKind::InvalidInput => return ErrorReason::InvalidArgument,
                io::ErrorKind::PermissionDenied => return ErrorReason::PermissionDenied,
                io::ErrorKind::TimedOut
                | io::ErrorKind::WouldBlock
                | io::ErrorKind::Interrupted
                | io::ErrorKind::ConnectionReset
                | io::ErrorKind::ConnectionAborted
                | io::ErrorKind::ConnectionRefused
                | io::ErrorKind::NotConnected => return ErrorReason::DependencyUnavailable,
                io::ErrorKind::InvalidData => return ErrorReason::Corruption,
                _ => {}
            }
        }
        if let Some(grpcio::Error::RpcFailure(status)) = error.downcast_ref::<grpcio::Error>() {
            match status.code() {
                grpcio::RpcStatusCode::PERMISSION_DENIED
                | grpcio::RpcStatusCode::UNAUTHENTICATED => return ErrorReason::PermissionDenied,
                grpcio::RpcStatusCode::UNAVAILABLE | grpcio::RpcStatusCode::DEADLINE_EXCEEDED => {
                    return ErrorReason::DependencyUnavailable;
                }
                _ => {}
            }
        }
        let Some(source) = error.source() else {
            return ErrorReason::Internal;
        };
        error = source;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_classifies_typed_errors_without_matching_diagnostics() {
        let cases: Vec<(Box<dyn Error>, ErrorReason)> = vec![
            (
                Box::new(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "timeout secret",
                )),
                ErrorReason::PermissionDenied,
            ),
            (
                Box::new(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "permission denied secret",
                )),
                ErrorReason::DependencyUnavailable,
            ),
            (
                Box::new(io::Error::other("permission denied")),
                ErrorReason::Internal,
            ),
            (
                Box::new(legacy_sst::Error::Corruption("secret".into())),
                ErrorReason::Corruption,
            ),
            (
                Box::new(sst_importer::Error::LegacySst(
                    legacy_sst::Error::Unsupported("secret".into()),
                )),
                ErrorReason::Unsupported,
            ),
            (
                Box::new(kvengine::dfs::Error::S3Response {
                    status: 403,
                    message: "secret".into(),
                }),
                ErrorReason::PermissionDenied,
            ),
            (
                Box::new(kvengine::dfs::Error::S3Response {
                    status: 503,
                    message: "secret".into(),
                }),
                ErrorReason::DependencyUnavailable,
            ),
            (
                Box::new(kvengine::Error::ErrAllocId("secret".into())),
                ErrorReason::DependencyUnavailable,
            ),
        ];
        for (error, expected) in cases {
            assert_eq!(classify(error.as_ref()), expected);
        }
    }
}
