// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! In-process transactions pinned to one local Table Group Region.
//!
//! This module is the only local-transaction boundary exposed to SQL and test
//! consumers. Storage scheduling, MVCC, Raft submission, callback handling,
//! capacity accounting, and PD lease internals remain private.

mod error;
mod journal;
mod lease;
mod metrics;
mod pin;
mod runtime;
mod types;

use std::sync::Arc;

use futures::future::BoxFuture;
pub use rfstore::store::table_group::CapacityEvidence;
use txn_types::{Key, KvPair, TimeStamp, Value};

pub use self::{
    error::{Error, Result},
    runtime::LocalTransactionRuntime,
    types::{
        BeginRequest, BeginTableGroupRoute, CapacityFailure, CatalogTransitionPin,
        CatalogTransitionRequest, CatalogTransitionRequestValidation, CommitKind, CommitResult,
        ConfigurationError, EvidenceSnapshot, LeaseBudget, LeaseGrant, LeaseKind, LeaseValidation,
        LimitKind, LocalTableGroupIdentity, MeasurementEpoch, PessimisticLockBatchResult,
        PessimisticLockIntent, PessimisticLockRequest, PessimisticLockValidation, PinMismatch,
        PinnedTableGroup, PostApplyPinStatus, RegionPin, RuntimeState, Savepoint, ScanRequest,
        ShutdownReport, TransactionMode, TransactionOperation, TransactionState,
    },
};

/// One single-use transaction pinned to one immutable local Region proof.
pub trait LocalTransaction: Send {
    /// Returns the transaction start timestamp from a prefetched PD lease.
    fn start_ts(&self) -> TimeStamp;

    /// Returns the current deterministic lifecycle state.
    fn state(&self) -> TransactionState;

    /// Returns the immutable Table Group authority pinned at begin.
    fn group(&self) -> &PinnedTableGroup;

    /// Revalidates the immutable pin against the current local Region,
    /// Leader, store, Shard, and Table Group authority without accessing
    /// Storage or refreshing the pin.
    fn validate_locality(&self) -> Result<()>;

    /// Reads one encoded ApiV2 key through the existing in-process Storage
    /// path.
    fn get(&mut self, key: Key) -> BoxFuture<'_, Result<Option<Value>>>;

    /// Scans one bounded encoded ApiV2 range through in-process Storage.
    fn scan(&mut self, request: ScanRequest) -> BoxFuture<'_, Result<Vec<KvPair>>>;

    /// Acquires bounded pessimistic locks through the existing scheduler and
    /// resolves only after apply completion.
    fn acquire_pessimistic_locks(
        &mut self,
        request: PessimisticLockRequest,
    ) -> BoxFuture<'_, Result<PessimisticLockBatchResult>>;

    /// Buffers a final Put mutation for an encoded key.
    fn put(&mut self, key: Key, value: Value) -> Result<()>;

    /// Buffers a final not-exists Insert mutation for an encoded key.
    fn insert(&mut self, key: Key, value: Value) -> Result<()>;

    /// Buffers a final Delete mutation for an encoded key.
    fn delete(&mut self, key: Key) -> Result<()>;

    /// Buffers a lock-only mutation for an encoded key.
    fn lock_key(&mut self, key: Key) -> Result<()>;

    /// Creates a transaction-local mutation journal boundary.
    fn savepoint(&mut self) -> Result<Savepoint>;

    /// Removes mutations and later savepoints after `savepoint`.
    fn rollback_to_savepoint(&mut self, savepoint: Savepoint) -> Result<()>;

    /// Commits through strict one-Region 1PC and resolves after apply.
    fn commit(self: Box<Self>) -> BoxFuture<'static, Result<CommitResult>>;

    /// Rolls back buffered work and any acquired pessimistic locks.
    fn rollback(self: Box<Self>) -> BoxFuture<'static, Result<()>>;
}

/// The single object-safe consumer interface for the process-scoped runtime.
pub trait LocalTransactionApi: Send + Sync {
    /// Prefetches the complete configured timestamp and object-ID budget.
    fn prefetch_leases(&self) -> BoxFuture<'_, Result<LeaseBudget>>;

    /// Starts a bounded measurement epoch after all leases are installed.
    fn start_measurement(&self) -> Result<MeasurementEpoch>;

    /// Stops one exact measurement epoch and returns its bounded evidence.
    fn stop_measurement(&self, epoch: MeasurementEpoch) -> Result<EvidenceSnapshot>;

    /// Allocates one object ID locally from an installed PD range.
    fn allocate_object_id(&self) -> Result<u64>;

    /// Returns the durable Table Group identity mirrored by one local Region.
    ///
    /// The lookup exposes no writable Registry state and remains available
    /// while an exact membership transition is pending.
    fn table_group_identity(&self, region_id: u64) -> Result<LocalTableGroupIdentity>;

    /// Begins one transaction for a Ready locally led Table Group Region.
    fn begin(&self, request: BeginRequest) -> BoxFuture<'_, Result<Box<dyn LocalTransaction>>>;

    /// Begins one exact catalog-only transaction over a PREPARED membership.
    fn begin_catalog_transition(
        &self,
        request: CatalogTransitionRequest,
    ) -> BoxFuture<'_, Result<Box<dyn LocalTransaction>>>;

    /// Returns a bounded aggregate evidence snapshot without raw identities.
    fn evidence(&self) -> EvidenceSnapshot;

    /// Returns bounded six-dimension capacity and freshness evidence.
    fn capacity_evidence(&self, region_id: u64) -> Result<CapacityEvidence>;

    /// Rejects new work and waits within one bounded interval for active
    /// handles, operations, and submitted callbacks to resolve.
    fn shutdown(&self) -> BoxFuture<'_, Result<ShutdownReport>>;
}

/// One erased runtime handle shared by cloud_server, Gate F1, and SQL callers.
pub type LocalTransactionHandle = Arc<dyn LocalTransactionApi>;

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;

    use tikv_util::box_err;

    use super::*;

    fn assert_object_safe(_: Option<&dyn LocalTransactionApi>) {}
    fn assert_transaction_object_safe(_: Option<&mut dyn LocalTransaction>) {}

    #[test]
    fn local_transaction_api_is_object_safe() {
        assert_object_safe(None);
        assert_transaction_object_safe(None);
    }

    #[test]
    fn local_transaction_error_redacts_preserved_source() {
        let error = Error::from(pd_client::Error::Other(box_err!("sensitive-key-and-value")));

        assert!(!error.to_string().contains("sensitive-key-and-value"));
        assert!(!format!("{:?}", error).contains("sensitive-key-and-value"));
        assert!(StdError::source(&error).is_some());

        let source = crate::storage::Error::from(crate::storage::ErrorInner::Other(box_err!(
            "sensitive-pessimistic-lock-key"
        )));
        let error = Error::StorageShared {
            source: source.into(),
        };
        assert!(!error.to_string().contains("sensitive-pessimistic-lock-key"));
        assert!(!format!("{:?}", error).contains("sensitive-pessimistic-lock-key"));
        assert!(StdError::source(&error).is_some());

        let source =
            crate::storage::Error::from(crate::storage::ErrorInner::Kv(tikv_kv::Error::from(
                tikv_kv::ErrorInner::Undetermined("sensitive-undetermined-detail".to_owned()),
            )));
        let error = Error::from(source);
        assert!(error.is_undetermined());
        assert!(!error.to_string().contains("sensitive-undetermined-detail"));
        assert!(!format!("{:?}", error).contains("sensitive-undetermined-detail"));
        assert!(StdError::source(&error).is_some());

        let source = crate::storage::Error::from(crate::storage::txn::Error::from(
            crate::storage::mvcc::Error::from(crate::storage::mvcc::ErrorInner::AlreadyExist {
                key: b"sensitive-duplicate-key".to_vec(),
            }),
        ));
        let error = Error::from(source);
        assert!(error.is_duplicate_key());
        assert!(!error.is_undetermined());
        assert!(!format!("{error:?}").contains("sensitive-duplicate-key"));

        let timeout_source = crate::storage::Error::from(crate::storage::txn::Error::from(
            crate::storage::mvcc::Error::from(crate::storage::mvcc::ErrorInner::KeyIsLocked(
                kvproto::kvrpcpb::LockInfo::default(),
            )),
        ));
        let timeout = Error::StorageShared {
            source: timeout_source.into(),
        };
        assert!(timeout.is_lock_wait_timeout());
        assert!(!timeout.is_deadlock());
        assert!(!timeout.is_duplicate_key());

        let deadlock_source = crate::storage::Error::from(crate::storage::txn::Error::from(
            crate::storage::mvcc::Error::from(crate::storage::mvcc::ErrorInner::Deadlock {
                start_ts: TimeStamp::new(10),
                lock_ts: TimeStamp::new(20),
                lock_key: b"sensitive-deadlock-key".to_vec(),
                deadlock_key_hash: 30,
                wait_chain: Vec::new(),
            }),
        ));
        let deadlock = Error::from(deadlock_source);
        assert!(deadlock.is_deadlock());
        assert!(!deadlock.is_lock_wait_timeout());
        assert!(!deadlock.is_duplicate_key());
        assert!(!format!("{deadlock:?}").contains("sensitive-deadlock-key"));
    }
}
