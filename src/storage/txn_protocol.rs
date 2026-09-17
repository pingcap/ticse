// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

// Transaction RPC compatibility declarations and their protocol errors.

use kvproto::{
    errorpb,
    kvrpcpb::{Context, TxnProtocolVersion},
    metapb,
};
/// Legacy is a protocol value, independent of this binary's admission range.
pub const TXN_PROTOCOL_VERSION_LEGACY: u32 = TxnProtocolVersion::TxnVerLegacy as u32;
/// Lowest transaction protocol declaration accepted by this binary.
pub const TXN_PROTOCOL_VERSION_MIN: u32 = TXN_PROTOCOL_VERSION_LEGACY;
/// Highest transaction protocol declaration accepted by this binary.
pub const TXN_PROTOCOL_VERSION_MAX: u32 = TxnProtocolVersion::TxnVerSupportSharedLock as u32;
/// The declaration required before a caller can consume shared-lock semantics.
pub const TXN_PROTOCOL_VERSION_SHARED_LOCK: u32 =
    TxnProtocolVersion::TxnVerSupportSharedLock as u32;

const LEGACY_INCOMPATIBLE_BUSY_REASON: &str = "txn_protocol_incompatible";

/// Startup-fixed policy for transaction-protocol feature enforcement.
#[derive(Clone, Copy, Debug)]
pub struct TxnProtocolPolicy {
    allow_legacy_shared_lock_declaration: bool,
}

impl TxnProtocolPolicy {
    /// Builds the policy from the startup-only storage configuration.
    pub fn new(allow_legacy_shared_lock_declaration: bool) -> Self {
        Self {
            allow_legacy_shared_lock_declaration,
        }
    }

    /// Creates the strict policy used by direct command tests and callers
    /// without a configured Storage instance.
    pub const fn strict() -> Self {
        Self {
            allow_legacy_shared_lock_declaration: false,
        }
    }

    /// Derives a request-scoped feature guard from the caller declaration.
    pub fn for_request(&self, ctx: &Context) -> TxnProtocolGuard {
        TxnProtocolGuard {
            provided_version: ctx.get_txn_protocol_version(),
            shared_lock_allowed: caller_supports_shared_lock(ctx.get_txn_protocol_version())
                || (self.allow_legacy_shared_lock_declaration
                    && ctx.get_txn_protocol_version() == TXN_PROTOCOL_VERSION_LEGACY),
        }
    }
}

/// Immutable feature guard for one transaction RPC execution.
#[derive(Clone, Copy, Debug)]
pub struct TxnProtocolGuard {
    provided_version: u32,
    shared_lock_allowed: bool,
}

impl TxnProtocolGuard {
    /// Rejects a caller that cannot consume shared-lock protocol semantics.
    pub fn require_shared_lock(&self) -> Result<(), IncompatibleRequest> {
        self.shared_lock_allowed
            .then_some(())
            .ok_or_else(|| IncompatibleRequest::require_shared_lock(self.provided_version))
    }
}

/// A transaction-protocol compatibility rejection with its inclusive accepted
/// range.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IncompatibleRequest {
    pub provided: u32,
    pub min_compatible: u32,
    pub max_compatible: u32,
    pub message: &'static str,
}

impl IncompatibleRequest {
    /// Creates a rejection for a declaration outside this binary's global
    /// range.
    pub fn global_admission(provided: u32) -> Self {
        Self {
            provided,
            min_compatible: TXN_PROTOCOL_VERSION_MIN,
            max_compatible: TXN_PROTOCOL_VERSION_MAX,
            message: "transaction protocol version is outside the store admission range",
        }
    }

    /// Creates a rejection for a caller that must support shared-lock
    /// semantics.
    pub fn require_shared_lock(provided: u32) -> Self {
        Self {
            provided,
            min_compatible: TXN_PROTOCOL_VERSION_SHARED_LOCK,
            max_compatible: TXN_PROTOCOL_VERSION_MAX,
            message: "transaction protocol version does not support shared locks",
        }
    }

    /// Encodes this rejection in the standard region-error envelope.
    pub fn into_region_error(self) -> errorpb::Error {
        let mut incompatible = errorpb::IncompatibleRequest::default();
        incompatible.set_reason(
            errorpb::IncompatibleRequestReason::IncompatibleRequestReasonTxnProtocolVersionOutOfRange,
        );
        incompatible.set_message(self.message.to_owned());
        incompatible.set_provided_txn_protocol_version(self.provided);
        incompatible.set_min_compatible_txn_protocol_version(self.min_compatible);
        incompatible.set_max_compatible_txn_protocol_version(self.max_compatible);

        let mut error = errorpb::Error::default();
        error.set_incompatible_request(incompatible);
        if self.provided == TXN_PROTOCOL_VERSION_LEGACY {
            let mut busy = errorpb::ServerIsBusy::default();
            busy.set_reason(LEGACY_INCOMPATIBLE_BUSY_REASON.to_owned());
            error.set_server_is_busy(busy);
        }
        error
    }
}

/// Returns the global admission rejection for `ctx`, if its declaration is
/// unsupported.
pub fn check_admission(ctx: &Context) -> Option<IncompatibleRequest> {
    check_admission_in_range(
        ctx.get_txn_protocol_version(),
        TXN_PROTOCOL_VERSION_MIN,
        TXN_PROTOCOL_VERSION_MAX,
    )
}

fn check_admission_in_range(
    provided: u32,
    min_compatible: u32,
    max_compatible: u32,
) -> Option<IncompatibleRequest> {
    (!(min_compatible..=max_compatible).contains(&provided)).then_some(IncompatibleRequest {
        provided,
        min_compatible,
        max_compatible,
        message: "transaction protocol version is outside the store admission range",
    })
}

/// Returns whether a declaration actually supports shared-lock protocol
/// semantics.
///
/// Callers must perform global admission separately before using this
/// predicate.
pub fn caller_supports_shared_lock(txn_protocol_version: u32) -> bool {
    txn_protocol_version >= TXN_PROTOCOL_VERSION_SHARED_LOCK
}

/// Creates the Store metadata range used for PD registration.
pub fn store_range() -> metapb::TxnProtocolVersionRange {
    let mut range = metapb::TxnProtocolVersionRange::default();
    range.set_min(TXN_PROTOCOL_VERSION_MIN);
    range.set_max(TXN_PROTOCOL_VERSION_MAX);
    range
}

#[cfg(test)]
mod tests {
    use error_code::ErrorCodeExt;

    use super::*;
    use crate::storage::{
        Error as StorageError, ErrorInner as StorageErrorInner,
        errors::extract_region_error_from_error,
        mvcc::{Error as MvccError, ErrorInner as MvccErrorInner},
        txn::{Error as TxnError, ErrorInner as TxnErrorInner},
    };

    fn assert_incompatible_error(
        error: &errorpb::Error,
        provided: u32,
        min_compatible: u32,
        max_compatible: u32,
        has_legacy_fallback: bool,
    ) {
        assert!(error.has_incompatible_request());
        let incompatible = error.get_incompatible_request();
        assert_eq!(
            incompatible.get_reason(),
            errorpb::IncompatibleRequestReason::IncompatibleRequestReasonTxnProtocolVersionOutOfRange
        );
        assert_eq!(incompatible.get_provided_txn_protocol_version(), provided);
        assert_eq!(
            incompatible.get_min_compatible_txn_protocol_version(),
            min_compatible
        );
        assert_eq!(
            incompatible.get_max_compatible_txn_protocol_version(),
            max_compatible
        );
        assert!(!incompatible.get_message().is_empty());
        assert_eq!(error.has_server_is_busy(), has_legacy_fallback);
        if has_legacy_fallback {
            assert_eq!(
                error.get_server_is_busy().get_reason(),
                LEGACY_INCOMPATIBLE_BUSY_REASON
            );
        }
    }

    #[test]
    fn test_admission_range_and_legacy_fallback() {
        for version in [TXN_PROTOCOL_VERSION_MIN, 1, TXN_PROTOCOL_VERSION_MAX] {
            let mut ctx = Context::default();
            ctx.set_txn_protocol_version(version);
            assert!(check_admission(&ctx).is_none());
        }

        let mut ctx = Context::default();
        ctx.set_txn_protocol_version(TXN_PROTOCOL_VERSION_MAX + 1);
        let err = check_admission(&ctx).unwrap().into_region_error();
        assert_incompatible_error(
            &err,
            TXN_PROTOCOL_VERSION_MAX + 1,
            TXN_PROTOCOL_VERSION_MIN,
            TXN_PROTOCOL_VERSION_MAX,
            false,
        );

        let err = IncompatibleRequest::require_shared_lock(0).into_region_error();
        assert_incompatible_error(
            &err,
            TXN_PROTOCOL_VERSION_LEGACY,
            TXN_PROTOCOL_VERSION_SHARED_LOCK,
            TXN_PROTOCOL_VERSION_MAX,
            true,
        );
    }

    #[test]
    fn test_policy_guard_only_exempts_legacy() {
        for (version, allow_legacy_declaration, rejected) in [
            (TXN_PROTOCOL_VERSION_LEGACY, false, true),
            (TXN_PROTOCOL_VERSION_LEGACY, true, false),
            (1, false, true),
            (1, true, true),
            (TXN_PROTOCOL_VERSION_SHARED_LOCK, false, false),
            (TXN_PROTOCOL_VERSION_SHARED_LOCK, true, false),
        ] {
            let mut ctx = Context::default();
            ctx.set_txn_protocol_version(version);
            assert_eq!(
                TxnProtocolPolicy::new(allow_legacy_declaration)
                    .for_request(&ctx)
                    .require_shared_lock()
                    .is_err(),
                rejected
            );
            assert_eq!(
                caller_supports_shared_lock(version),
                version >= TXN_PROTOCOL_VERSION_SHARED_LOCK
            );
        }

        let mut ctx = Context::default();
        ctx.set_txn_protocol_version(1);
        let err = TxnProtocolPolicy::new(true)
            .for_request(&ctx)
            .require_shared_lock()
            .unwrap_err()
            .into_region_error();
        assert_incompatible_error(
            &err,
            1,
            TXN_PROTOCOL_VERSION_SHARED_LOCK,
            TXN_PROTOCOL_VERSION_MAX,
            false,
        );
    }

    #[test]
    fn test_policy_instances_keep_legacy_exemption_isolated() {
        let mut legacy_ctx = Context::default();
        legacy_ctx.set_txn_protocol_version(TXN_PROTOCOL_VERSION_LEGACY);

        let strict = TxnProtocolPolicy::strict();
        let exempt = TxnProtocolPolicy::new(true);
        assert!(
            strict
                .for_request(&legacy_ctx)
                .require_shared_lock()
                .is_err()
        );
        exempt
            .for_request(&legacy_ctx)
            .require_shared_lock()
            .unwrap();
        assert!(
            strict
                .for_request(&legacy_ctx)
                .require_shared_lock()
                .is_err()
        );
    }

    #[test]
    fn test_admission_range_can_be_raised_without_changing_legacy_fallback() {
        let err = check_admission_in_range(TXN_PROTOCOL_VERSION_LEGACY, 1, 2)
            .unwrap()
            .into_region_error();
        assert_incompatible_error(&err, TXN_PROTOCOL_VERSION_LEGACY, 1, 2, true);
    }

    #[test]
    fn test_store_range_matches_admission_range() {
        let range = store_range();
        assert_eq!(range.get_min(), TXN_PROTOCOL_VERSION_MIN);
        assert_eq!(range.get_max(), TXN_PROTOCOL_VERSION_MAX);
    }

    #[test]
    fn test_mvcc_incompatible_error_reaches_region_error_encoder() {
        let incompatible = IncompatibleRequest::require_shared_lock(TXN_PROTOCOL_VERSION_LEGACY);
        let mvcc_error = MvccError::from(MvccErrorInner::IncompatibleRequest(incompatible));
        let cloned = mvcc_error.maybe_clone().unwrap();

        for error in [mvcc_error, cloned] {
            assert_eq!(
                error.error_code(),
                error_code::storage::TXN_PROTOCOL_INCOMPATIBLE
            );
            let error = StorageError::from(StorageErrorInner::Txn(TxnError::from(
                TxnErrorInner::Mvcc(error),
            )));
            let encoded = extract_region_error_from_error(&error).unwrap();
            assert_eq!(
                encoded.error_code(),
                error_code::storage::TXN_PROTOCOL_INCOMPATIBLE
            );
            assert_incompatible_error(
                &encoded,
                TXN_PROTOCOL_VERSION_LEGACY,
                TXN_PROTOCOL_VERSION_SHARED_LOCK,
                TXN_PROTOCOL_VERSION_MAX,
                true,
            );
        }
    }
}
