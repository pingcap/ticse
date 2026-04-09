// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Core incremental apply engine for SPFresh index maintenance.
//!
//! This module is intentionally independent from the CDC client. It accepts
//! deduplicated row changes plus resolved-ts updates, buffers them in commit-ts
//! order, and advances `AppliedBaseTs` atomically with the applied mutation set
//! (which may be empty once the buffer is drained).

use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use spfresh::{
    Vector,
    index::{Context as IndexContext, Index},
    kvstore::KvStore,
    partition_meta::LEAF_LEVEL,
    store::{BoxFuture, Store},
    store_error,
    tikv_row_vector::{decode_vector_payload_owned, extract_vector_payload},
    txn::{AppliedBaseTs, IncrementalOwnerLease, IndexState},
};
use thiserror::Error;
use tokio::{sync::oneshot, time::sleep};

/// Buffered row operation kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum RowChangeOp {
    /// Insert a brand-new row version.
    Insert,
    /// Update an existing row version.
    Update,
    /// Delete an existing row version.
    Delete,
}

/// One buffered base-table row change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RowChange {
    pub commit_ts: u64,
    pub op_type: RowChangeOp,
    pub row_key: Bytes,
    pub handle_bytes: Bytes,
    pub new_row_value: Option<Bytes>,
    pub old_row_value: Option<Bytes>,
}

impl RowChange {
    fn approx_size_bytes(&self) -> usize {
        self.row_key.len()
            + self.handle_bytes.len()
            + self.new_row_value.as_ref().map_or(0, Bytes::len)
            + self.old_row_value.as_ref().map_or(0, Bytes::len)
    }
}

/// Static buffer budgets for the incremental updater.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct IncrementalUpdaterConfig {
    /// Max number of deduplicated buffered events across all commit_ts values.
    pub max_buffered_events: usize,
    /// Max number of buffered payload bytes across all commit_ts values.
    pub max_buffered_bytes: usize,
    /// Max number of deduplicated events allowed inside one commit_ts bucket.
    pub max_events_per_commit: usize,
    /// Max number of payload bytes allowed inside one commit_ts bucket.
    pub max_bytes_per_commit: usize,
}

impl IncrementalUpdaterConfig {
    pub(crate) fn validate(self) -> Result<Self, UpdaterError> {
        if self.max_buffered_events == 0 {
            return Err(UpdaterError::InvalidConfig(
                "max_buffered_events must be > 0".to_string(),
            ));
        }
        if self.max_buffered_bytes == 0 {
            return Err(UpdaterError::InvalidConfig(
                "max_buffered_bytes must be > 0".to_string(),
            ));
        }
        if self.max_events_per_commit == 0 {
            return Err(UpdaterError::InvalidConfig(
                "max_events_per_commit must be > 0".to_string(),
            ));
        }
        if self.max_bytes_per_commit == 0 {
            return Err(UpdaterError::InvalidConfig(
                "max_bytes_per_commit must be > 0".to_string(),
            ));
        }
        Ok(self)
    }
}

/// Lease renewal parameters for one apply transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LeaseRenewal {
    pub now_ts: u64,
    pub renewed_lease_expire_ts: u64,
}

pub(crate) fn validate_lease_renewal(lease: LeaseRenewal) -> Result<(), UpdaterError> {
    if lease.renewed_lease_expire_ts <= lease.now_ts {
        return Err(UpdaterError::InvalidConfig(
            "renewed_lease_expire_ts must be > now_ts".to_string(),
        ));
    }
    Ok(())
}

/// Bounded `reason` enum for fatal rebuild transitions detected by the updater.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub(crate) enum NeedsRebuildReason {
    #[error("duplicate_event_mismatch")]
    DuplicateEventMismatch,
    #[error("commit_ts_batch_too_large")]
    CommitTsBatchTooLarge,
    #[error("buffer_budget_exceeded")]
    BufferBudgetExceeded,
    #[error("old_value_missing")]
    OldValueMissing,
    #[error("row_decode_failed")]
    RowDecodeFailed,
    #[error("spfresh_delete_miss")]
    SpfreshDeleteMiss,
}

/// Progress made by one `apply_ready` call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ApplyOutcome {
    NoProgress,
    Applied {
        applied_base_ts: u64,
        applied_events: usize,
    },
}

/// Fatal or operational errors returned by the updater.
#[derive(Debug, Error)]
pub(crate) enum UpdaterError {
    #[error("invalid incremental updater config: {0}")]
    InvalidConfig(String),
    #[error("incremental owner lease lost")]
    OwnerLeaseLost,
    #[error("{0}")]
    NeedsRebuild(NeedsRebuildReason),
    #[error("spfresh store error: {0}")]
    Store(#[from] store_error::Error),
}

#[derive(Debug, Default)]
struct BufferedCommit {
    changes: HashMap<Bytes, RowChange>,
    event_count: usize,
    byte_count: usize,
}

#[derive(Debug, Clone)]
struct ReadyCommit {
    commit_ts: u64,
    changes: Vec<RowChange>,
}

const APPLY_READY_MAX_RETRIES: usize = 3;
const APPLY_READY_RETRY_BACKOFF_MS: u64 = 10;

#[derive(Debug, Error)]
enum ApplyTxnError {
    #[error("incremental owner lease lost")]
    OwnerLeaseLost,
    #[error("{0}")]
    NeedsRebuild(NeedsRebuildReason),
    #[cfg(test)]
    #[error("fail after apply for tests")]
    FailAfterApplyForTests,
}

impl ApplyTxnError {
    fn into_store_error(self) -> store_error::Error {
        store_error::Error::Other(Box::new(self))
    }
}

/// Incremental apply core that buffers CDC-derived row changes in commit order.
pub(crate) struct IndexIncrementalUpdater {
    store: Arc<KvStore>,
    index: Arc<Index>,
    vector_column_id: i64,
    owner_id: u64,
    config: IncrementalUpdaterConfig,
    applied_base_ts: u64,
    resolved_ts: u64,
    buffered_events: usize,
    buffered_bytes: usize,
    buffer: BTreeMap<u64, BufferedCommit>,
    needs_rebuild_reason: Option<NeedsRebuildReason>,
    #[cfg(test)]
    fail_after_apply_once: bool,
}

impl IndexIncrementalUpdater {
    /// Creates a new updater by loading the persisted `AppliedBaseTs`.
    pub(crate) async fn new(
        store: Arc<KvStore>,
        index: Arc<Index>,
        vector_column_id: i64,
        owner_id: u64,
        config: IncrementalUpdaterConfig,
    ) -> Result<Self, UpdaterError> {
        let config = config.validate()?;
        let applied_base_ts = store
            .get_applied_base_ts_at(store.current_timestamp().await?)
            .await?
            .ok_or_else(|| {
                UpdaterError::InvalidConfig(
                    "AppliedBaseTs must exist before incremental apply".into(),
                )
            })?
            .0;

        Ok(Self {
            store,
            index,
            vector_column_id,
            owner_id,
            config,
            applied_base_ts,
            resolved_ts: applied_base_ts,
            buffered_events: 0,
            buffered_bytes: 0,
            buffer: BTreeMap::new(),
            needs_rebuild_reason: None,
            #[cfg(test)]
            fail_after_apply_once: false,
        })
    }

    /// Returns the in-memory applied watermark.
    pub(crate) fn applied_base_ts(&self) -> u64 {
        self.applied_base_ts
    }

    pub(crate) fn kv_store(&self) -> &Arc<KvStore> {
        &self.store
    }

    pub(crate) fn owner_id(&self) -> u64 {
        self.owner_id
    }

    /// Returns the current deduplicated buffered event count.
    pub(crate) fn buffered_events(&self) -> usize {
        self.buffered_events
    }

    /// Returns the current buffered payload-byte estimate.
    pub(crate) fn buffered_bytes(&self) -> usize {
        self.buffered_bytes
    }

    /// Returns the current number of queued or in-progress SPFresh fixups.
    pub(crate) fn pending_fixups(&self) -> usize {
        self.index.pending_fixup_count()
    }

    /// Buffers one row change.
    ///
    /// Hard requirement: events with `commit_ts <= AppliedBaseTs` are dropped
    /// so retries/restarts cannot re-apply already visible commits.
    pub(crate) async fn push_row(&mut self, change: RowChange) -> Result<(), UpdaterError> {
        if let Some(reason) = self.needs_rebuild_reason {
            return Err(UpdaterError::NeedsRebuild(reason));
        }
        if change.commit_ts <= self.applied_base_ts {
            return Ok(());
        }

        let change_bytes = change.approx_size_bytes();
        let commit = self.buffer.entry(change.commit_ts).or_default();
        if let Some(existing) = commit.changes.get(change.row_key.as_ref()) {
            // `handle_bytes` is derived from the row key suffix and feeds
            // directly into SPFresh mutations, so any field mismatch means we
            // cannot safely merge repeated deliveries for the same row change.
            if existing == &change {
                return Ok(());
            }
            return self
                .transition_to_needs_rebuild(NeedsRebuildReason::DuplicateEventMismatch)
                .await;
        }

        let projected_commit_events = commit.event_count.saturating_add(1);
        let projected_commit_bytes = commit.byte_count.saturating_add(change_bytes);
        if projected_commit_events > self.config.max_events_per_commit
            || projected_commit_bytes > self.config.max_bytes_per_commit
        {
            return self
                .transition_to_needs_rebuild(NeedsRebuildReason::CommitTsBatchTooLarge)
                .await;
        }

        let projected_buffer_events = self.buffered_events.saturating_add(1);
        let projected_buffer_bytes = self.buffered_bytes.saturating_add(change_bytes);
        if projected_buffer_events > self.config.max_buffered_events
            || projected_buffer_bytes > self.config.max_buffered_bytes
        {
            return self
                .transition_to_needs_rebuild(NeedsRebuildReason::BufferBudgetExceeded)
                .await;
        }

        commit.event_count = projected_commit_events;
        commit.byte_count = projected_commit_bytes;
        commit.changes.insert(change.row_key.clone(), change);
        self.buffered_events = projected_buffer_events;
        self.buffered_bytes = projected_buffer_bytes;
        Ok(())
    }

    /// Advances the resolved-ts watermark used by `apply_ready`.
    pub(crate) fn push_resolved_ts(&mut self, resolved_ts: u64) {
        if resolved_ts > self.resolved_ts {
            self.resolved_ts = resolved_ts;
        }
    }

    /// Applies every fully buffered `commit_ts` prefix that is `<=
    /// resolved_ts`.
    ///
    /// We must never split a `commit_ts`: either the whole commit becomes
    /// visible together with `AppliedBaseTs`, or none of it does. Otherwise the
    /// index could get ahead of the persisted watermark.
    pub(crate) async fn apply_ready(
        &mut self,
        lease: LeaseRenewal,
    ) -> Result<ApplyOutcome, UpdaterError> {
        if let Some(reason) = self.needs_rebuild_reason {
            return Err(UpdaterError::NeedsRebuild(reason));
        }
        validate_lease_renewal(lease)?;

        let ready_commits = self.collect_ready_commits();
        let target_ts = match ready_commits.last().map(|commit| commit.commit_ts) {
            Some(target_ts) => target_ts,
            // A fully drained buffer plus a higher resolved watermark means
            // the index already reflects a complete commit_ts prefix. Persist a
            // watermark-only advance so lagged snapshot reads remain available.
            None if self.buffer.is_empty() && self.resolved_ts > self.applied_base_ts => {
                self.resolved_ts
            }
            None => return Ok(ApplyOutcome::NoProgress),
        };

        let store = self.store.clone();
        let index = self.index.clone();
        let vector_column_id = self.vector_column_id;
        let owner_id = self.owner_id;
        #[cfg(test)]
        let fail_after_apply_once = std::mem::take(&mut self.fail_after_apply_once);

        let mut attempt = 0usize;
        let apply_result = loop {
            let ready_commits = ready_commits.clone();
            let index = index.clone();
            let store = store.clone();
            let apply_result = run_transaction_typed(store.as_ref(), move |txn| {
                Box::pin(async move {
                    verify_and_renew_owner_lease(
                        txn,
                        owner_id,
                        lease.now_ts,
                        lease.renewed_lease_expire_ts,
                    )
                    .await?;

                    let mut ctx = IndexContext::new(txn, index.distance_metric(), LEAF_LEVEL);
                    let mut applied_events = 0usize;

                    for commit in ready_commits {
                        let mut inserts = Vec::with_capacity(commit.changes.len());
                        for change in commit.changes {
                            apply_change(&index, &mut ctx, vector_column_id, &change, &mut inserts)
                                .await?;
                            applied_events = applied_events.saturating_add(1);
                        }
                        if !inserts.is_empty() {
                            index.batch_insert(&mut ctx, inserts).await?;
                        }
                    }

                    ctx.txn
                        .put_applied_base_ts(AppliedBaseTs(target_ts))
                        .await?;
                    #[cfg(test)]
                    if fail_after_apply_once {
                        return Err(ApplyTxnError::FailAfterApplyForTests.into_store_error());
                    }
                    Ok(applied_events)
                })
            })
            .await;

            if attempt < APPLY_READY_MAX_RETRIES {
                if let Err(err) = &apply_result {
                    if should_retry_apply_store_error(err) {
                        let backoff_ms = APPLY_READY_RETRY_BACKOFF_MS << attempt;
                        attempt += 1;
                        sleep(Duration::from_millis(backoff_ms)).await;
                        continue;
                    }
                }
            }

            break apply_result;
        };

        match apply_result {
            Ok(applied_events) => {
                self.remove_applied_commits(target_ts);
                self.applied_base_ts = target_ts;
                Ok(ApplyOutcome::Applied {
                    applied_base_ts: target_ts,
                    applied_events,
                })
            }
            Err(err) => match map_apply_txn_error(err) {
                UpdaterError::NeedsRebuild(reason) => {
                    self.transition_to_needs_rebuild(reason).await?;
                    Err(UpdaterError::NeedsRebuild(reason))
                }
                other => Err(other),
            },
        }
    }

    #[cfg(test)]
    fn fail_after_apply_once_for_tests(&mut self) {
        self.fail_after_apply_once = true;
    }

    fn collect_ready_commits(&self) -> Vec<ReadyCommit> {
        self.buffer
            .range(..=self.resolved_ts)
            .map(|(&commit_ts, commit)| ReadyCommit {
                commit_ts,
                changes: commit.changes.values().cloned().collect(),
            })
            .collect()
    }

    fn remove_applied_commits(&mut self, target_ts: u64) {
        let to_remove: Vec<u64> = self
            .buffer
            .range(..=target_ts)
            .map(|(&commit_ts, _)| commit_ts)
            .collect();
        for commit_ts in to_remove {
            if let Some(commit) = self.buffer.remove(&commit_ts) {
                self.buffered_events = self.buffered_events.saturating_sub(commit.event_count);
                self.buffered_bytes = self.buffered_bytes.saturating_sub(commit.byte_count);
            }
        }
    }

    async fn transition_to_needs_rebuild(
        &mut self,
        reason: NeedsRebuildReason,
    ) -> Result<(), UpdaterError> {
        if let Some(existing) = self.needs_rebuild_reason {
            return Err(UpdaterError::NeedsRebuild(existing));
        }

        persist_index_needs_rebuild(self.store.as_ref()).await?;
        self.needs_rebuild_reason = Some(reason);
        Err(UpdaterError::NeedsRebuild(reason))
    }
}

pub(crate) async fn persist_index_needs_rebuild(store: &KvStore) -> store_error::Result<()> {
    store
        .run_transaction(Box::new(move |txn| {
            Box::pin(async move {
                txn.put_index_state(IndexState::NeedsRebuild).await?;
                Ok(())
            })
        }))
        .await
}

async fn run_transaction_typed<T, F>(store: &KvStore, f: F) -> store_error::Result<T>
where
    F: for<'a> FnOnce(&'a mut dyn spfresh::txn::Txn) -> BoxFuture<'a, store_error::Result<T>>
        + Send
        + 'static,
    T: Send + 'static,
{
    let (tx, rx) = oneshot::channel::<T>();
    Store::run_transaction(
        store,
        Box::new(move |txn| {
            Box::pin(async move {
                let result = f(txn).await?;
                let _ = tx.send(result);
                Ok(())
            })
        }),
    )
    .await?;
    rx.await.map_err(|_| {
        store_error::Error::Other(Box::new(std::io::Error::new(
            std::io::ErrorKind::BrokenPipe,
            "transaction result dropped",
        )))
    })
}

fn should_retry_apply_store_error(err: &store_error::Error) -> bool {
    store_error::is_pessimistic_retry_error(err) || store_error::is_resolve_lock_error(err)
}

fn map_apply_txn_error(err: store_error::Error) -> UpdaterError {
    match err {
        store_error::Error::Other(inner) => {
            if let Some(apply_err) = inner.downcast_ref::<ApplyTxnError>() {
                return match apply_err {
                    ApplyTxnError::OwnerLeaseLost => UpdaterError::OwnerLeaseLost,
                    ApplyTxnError::NeedsRebuild(reason) => UpdaterError::NeedsRebuild(*reason),
                    #[cfg(test)]
                    ApplyTxnError::FailAfterApplyForTests => {
                        UpdaterError::Store(store_error::Error::Other(inner))
                    }
                };
            }
            UpdaterError::Store(store_error::Error::Other(inner))
        }
        other => UpdaterError::Store(other),
    }
}

pub(crate) async fn try_acquire_owner_lease(
    store: &KvStore,
    owner_id: u64,
    now_ts: u64,
    lease_expire_ts: u64,
) -> Result<bool, UpdaterError> {
    Ok(run_transaction_typed(store, move |txn| {
        Box::pin(async move {
            if let Some(existing) = txn.get_incremental_owner_lease().await? {
                if existing.owner_id != owner_id && existing.lease_expire_ts >= now_ts {
                    return Ok(false);
                }
            }
            txn.put_incremental_owner_lease(IncrementalOwnerLease {
                owner_id,
                lease_expire_ts,
            })
            .await?;
            Ok(true)
        })
    })
    .await?)
}

pub(crate) async fn verify_and_renew_owner_lease_once(
    store: &KvStore,
    owner_id: u64,
    lease: LeaseRenewal,
) -> Result<(), UpdaterError> {
    validate_lease_renewal(lease)?;
    run_transaction_typed(store, move |txn| {
        Box::pin(async move {
            verify_and_renew_owner_lease(
                txn,
                owner_id,
                lease.now_ts,
                lease.renewed_lease_expire_ts,
            )
            .await?;
            Ok(())
        })
    })
    .await?;
    Ok(())
}

pub(crate) async fn verify_and_renew_owner_lease(
    txn: &mut dyn spfresh::txn::Txn,
    owner_id: u64,
    now_ts: u64,
    renewed_lease_expire_ts: u64,
) -> store_error::Result<()> {
    let Some(lease) = txn.get_incremental_owner_lease().await? else {
        return Err(ApplyTxnError::OwnerLeaseLost.into_store_error());
    };
    // The design treats the lease as expired only once `now_ts >
    // lease_expire_ts`; equality is still valid for the current owner.
    if lease.owner_id != owner_id || lease.lease_expire_ts < now_ts {
        return Err(ApplyTxnError::OwnerLeaseLost.into_store_error());
    }
    txn.put_incremental_owner_lease(IncrementalOwnerLease {
        owner_id,
        lease_expire_ts: renewed_lease_expire_ts,
    })
    .await?;
    Ok(())
}

async fn apply_change(
    index: &Index,
    ctx: &mut IndexContext<'_>,
    vector_column_id: i64,
    change: &RowChange,
    inserts: &mut Vec<(Vector, Bytes)>,
) -> store_error::Result<()> {
    match change.op_type {
        RowChangeOp::Insert => {
            if let Some(new_vec) =
                decode_optional_new_vector(change.new_row_value.as_ref(), vector_column_id)?
            {
                inserts.push((new_vec, change.handle_bytes.clone()));
            }
        }
        RowChangeOp::Update => {
            let old_vec =
                decode_optional_old_vector(change.old_row_value.as_ref(), vector_column_id, true)?;
            if let Some(old_vec) = old_vec {
                let deleted = index
                    .delete(ctx, old_vec.as_ref(), change.handle_bytes.clone())
                    .await?;
                if !deleted {
                    return Err(
                        ApplyTxnError::NeedsRebuild(NeedsRebuildReason::SpfreshDeleteMiss)
                            .into_store_error(),
                    );
                }
            }
            if let Some(new_vec) =
                decode_optional_new_vector(change.new_row_value.as_ref(), vector_column_id)?
            {
                inserts.push((new_vec, change.handle_bytes.clone()));
            }
        }
        RowChangeOp::Delete => {
            let old_vec =
                decode_optional_old_vector(change.old_row_value.as_ref(), vector_column_id, false)?
                    .ok_or_else(|| {
                        ApplyTxnError::NeedsRebuild(NeedsRebuildReason::OldValueMissing)
                            .into_store_error()
                    })?;
            let deleted = index
                .delete(ctx, old_vec.as_ref(), change.handle_bytes.clone())
                .await?;
            if !deleted {
                return Err(
                    ApplyTxnError::NeedsRebuild(NeedsRebuildReason::SpfreshDeleteMiss)
                        .into_store_error(),
                );
            }
        }
    }
    Ok(())
}

fn decode_optional_old_vector(
    row_value: Option<&Bytes>,
    vector_column_id: i64,
    allow_missing_vector: bool,
) -> store_error::Result<Option<Vector>> {
    let row_value = row_value.ok_or_else(|| {
        ApplyTxnError::NeedsRebuild(NeedsRebuildReason::OldValueMissing).into_store_error()
    })?;
    let vector = decode_row_vector(
        row_value,
        vector_column_id,
        NeedsRebuildReason::OldValueMissing,
    )?;
    if vector.is_none() && !allow_missing_vector {
        return Err(
            ApplyTxnError::NeedsRebuild(NeedsRebuildReason::OldValueMissing).into_store_error(),
        );
    }
    Ok(vector)
}

fn decode_optional_new_vector(
    row_value: Option<&Bytes>,
    vector_column_id: i64,
) -> store_error::Result<Option<Vector>> {
    match row_value {
        Some(row_value) => decode_row_vector(
            row_value,
            vector_column_id,
            NeedsRebuildReason::RowDecodeFailed,
        ),
        None => Ok(None),
    }
}

fn decode_row_vector(
    row_value: &Bytes,
    vector_column_id: i64,
    decode_reason: NeedsRebuildReason,
) -> store_error::Result<Option<Vector>> {
    let payload = extract_vector_payload(row_value.as_ref(), vector_column_id)
        .map_err(|_| ApplyTxnError::NeedsRebuild(decode_reason).into_store_error())?;
    let Some(payload) = payload else {
        return Ok(None);
    };
    let vector = decode_vector_payload_owned(payload)
        .map(Vector::from)
        .map_err(|_| ApplyTxnError::NeedsRebuild(decode_reason).into_store_error())?;
    Ok(Some(vector))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use spfresh::{
        DistanceMetric, encode_index_key_prefix, fixup::processor::DEFAULT_MAX_FIXUPS,
        index::IndexOptions, kv_client_mock::MockKvTxnClient, rot::RotAlgorithm,
    };
    use tidb_query_datatype::codec::{
        datum_codec::{ColumnIdDatumEncoder, EvaluableDatumEncoder},
        mysql::VectorFloat32,
    };
    use tikv_client::{Key, Timestamp, Value};
    use tikv_util::codec::number::NumberEncoder;

    use super::*;

    const TEST_VECTOR_COLUMN_ID: i64 = 1;
    const TEST_OWNER_ID: u64 = 7;
    const TEST_LEASE_EXPIRE_TS: u64 = 10_000;
    const TEST_RENEWED_LEASE_EXPIRE_TS: u64 = 20_000;

    fn test_config() -> IncrementalUpdaterConfig {
        IncrementalUpdaterConfig {
            max_buffered_events: 64,
            max_buffered_bytes: 16 * 1024,
            max_events_per_commit: 16,
            max_bytes_per_commit: 4 * 1024,
        }
    }

    fn encode_row_v1_vector_value(vector: &[f32]) -> Bytes {
        let mut row = Vec::new();
        row.write_column_id_datum(TEST_VECTOR_COLUMN_ID)
            .expect("write column id");
        row.write_evaluable_datum_vector_float32(VectorFloat32::copy_from_f32(vector).as_ref())
            .expect("write vector datum");
        Bytes::from(row)
    }

    async fn new_test_store_and_index() -> (MockKvTxnClient, Arc<KvStore>, Arc<Index>) {
        let client = MockKvTxnClient::new();
        let store = Arc::new(
            KvStore::new(Box::new(client.clone()), 1, 1, 1, 1)
                .await
                .unwrap(),
        );
        let index_options = IndexOptions {
            rot_algorithm: RotAlgorithm::None,
            min_partition_size: IndexOptions::DEFAULT_MIN_PARTITION_SIZE,
            max_partition_size: IndexOptions::DEFAULT_MAX_PARTITION_SIZE,
            base_beam_size: IndexOptions::DEFAULT_BASE_BEAM_SIZE,
            is_deterministic: true,
            max_workers: 1,
            max_fixups: DEFAULT_MAX_FIXUPS,
            stalled_op_timeout: Duration::from_millis(IndexOptions::DEFAULT_STALLED_OP_TIMEOUT_MS),
            max_insert_attempts: IndexOptions::DEFAULT_MAX_INSERT_ATTEMPTS,
            max_delete_attempts: IndexOptions::DEFAULT_MAX_DELETE_ATTEMPTS,
        };
        let index = Index::new(
            store.clone(),
            1,
            DistanceMetric::L2Squared,
            0,
            index_options,
            TEST_VECTOR_COLUMN_ID,
        )
        .await
        .unwrap();
        (client, store, index)
    }

    async fn initialize_incremental_metadata(store: &Arc<KvStore>, applied_base_ts: u64) {
        store
            .run_transaction(Box::new(move |txn| {
                Box::pin(async move {
                    txn.put_applied_base_ts(AppliedBaseTs(applied_base_ts))
                        .await?;
                    txn.put_index_state(IndexState::Ready).await?;
                    txn.put_incremental_owner_lease(IncrementalOwnerLease {
                        owner_id: TEST_OWNER_ID,
                        lease_expire_ts: TEST_LEASE_EXPIRE_TS,
                    })
                    .await?;
                    Ok(())
                })
            }))
            .await
            .unwrap();
    }

    async fn seed_index_vector(
        store: &Arc<KvStore>,
        index: &Arc<Index>,
        vector: &[f32],
        handle: &[u8],
    ) {
        let vector = Vector::copy_from_f32(vector);
        let handle = Bytes::copy_from_slice(handle);
        store
            .run_transaction(Box::new(move |txn| {
                let index = index.clone();
                let vector = vector.clone();
                let handle = handle.clone();
                Box::pin(async move {
                    let mut ctx = IndexContext::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
                    index.batch_insert(&mut ctx, vec![(vector, handle)]).await?;
                    Ok(())
                })
            }))
            .await
            .unwrap();
    }

    fn current_leaf_value(client: &MockKvTxnClient, handle: &[u8]) -> Option<Value> {
        let mut key = encode_index_key_prefix(1, 1, 1);
        key.encode_u64(spfresh::partition::ROOT_KEY).unwrap();
        key.encode_u32(LEAF_LEVEL).unwrap();
        key.extend_from_slice(handle);
        client.data.lock().unwrap().get(&Key::from(key)).cloned()
    }

    async fn current_read_ts(store: &Arc<KvStore>) -> Timestamp {
        store.current_timestamp().await.unwrap()
    }

    async fn current_owner_lease(store: &Arc<KvStore>) -> Option<IncrementalOwnerLease> {
        run_transaction_typed(store.as_ref(), |txn| {
            Box::pin(async move { txn.get_incremental_owner_lease().await })
        })
        .await
        .unwrap()
    }

    async fn build_updater_with_config(
        applied_base_ts: u64,
        config: IncrementalUpdaterConfig,
    ) -> (
        MockKvTxnClient,
        Arc<KvStore>,
        Arc<Index>,
        IndexIncrementalUpdater,
    ) {
        let (client, store, index) = new_test_store_and_index().await;
        initialize_incremental_metadata(&store, applied_base_ts).await;
        let updater = IndexIncrementalUpdater::new(
            store.clone(),
            index.clone(),
            TEST_VECTOR_COLUMN_ID,
            TEST_OWNER_ID,
            config,
        )
        .await
        .unwrap();
        (client, store, index, updater)
    }

    async fn build_updater(
        applied_base_ts: u64,
    ) -> (
        MockKvTxnClient,
        Arc<KvStore>,
        Arc<Index>,
        IndexIncrementalUpdater,
    ) {
        build_updater_with_config(applied_base_ts, test_config()).await
    }

    async fn leaf_value_for_single_vector(vector: &[f32], handle: &[u8]) -> Value {
        let (client, store, index) = new_test_store_and_index().await;
        seed_index_vector(&store, &index, vector, handle).await;
        current_leaf_value(&client, handle).expect("leaf value should exist after seed")
    }

    #[test]
    fn test_should_retry_apply_store_error_retries_pessimistic_conflict() {
        let mut key_err = tikv_client::ProtoKeyError::default();
        let conflict = key_err.conflict.get_or_insert(Default::default());
        conflict.reason = 2;
        let err = store_error::Error::TikvError {
            source: tikv_client::Error::KeyError(Box::new(key_err)),
            context: None,
        };

        assert!(should_retry_apply_store_error(&err));
    }

    #[test]
    fn test_should_retry_apply_store_error_rejects_non_retryable_conflict() {
        let mut key_err = tikv_client::ProtoKeyError::default();
        let conflict = key_err.conflict.get_or_insert(Default::default());
        conflict.reason = 1;
        let err = store_error::Error::TikvError {
            source: tikv_client::Error::KeyError(Box::new(key_err)),
            context: None,
        };

        assert!(!should_retry_apply_store_error(&err));
    }

    #[tokio::test]
    async fn test_insert_applies_new_vector_and_advances_applied_base_ts() {
        let (client, store, _index, mut updater) = build_updater(100).await;
        let expected_leaf = leaf_value_for_single_vector(&[3.0], b"h").await;

        updater
            .push_row(RowChange {
                commit_ts: 101,
                op_type: RowChangeOp::Insert,
                row_key: Bytes::from_static(b"row"),
                handle_bytes: Bytes::from_static(b"h"),
                new_row_value: Some(encode_row_v1_vector_value(&[3.0])),
                old_row_value: None,
            })
            .await
            .unwrap();
        assert_eq!(updater.buffered_events(), 1);
        assert!(updater.buffered_bytes() > 0);
        updater.push_resolved_ts(101);

        assert_eq!(
            updater
                .apply_ready(LeaseRenewal {
                    now_ts: 1,
                    renewed_lease_expire_ts: TEST_RENEWED_LEASE_EXPIRE_TS,
                })
                .await
                .unwrap(),
            ApplyOutcome::Applied {
                applied_base_ts: 101,
                applied_events: 1,
            }
        );
        assert_eq!(current_leaf_value(&client, b"h"), Some(expected_leaf));
        assert_eq!(updater.applied_base_ts(), 101);
        assert_eq!(updater.buffered_events(), 0);
        assert_eq!(updater.buffered_bytes(), 0);
        assert_eq!(
            store
                .get_applied_base_ts_at(current_read_ts(&store).await)
                .await
                .unwrap(),
            Some(AppliedBaseTs(101))
        );
    }

    #[tokio::test]
    async fn test_duplicate_payload_mismatch_transitions_to_needs_rebuild() {
        let (_client, store, _index, mut updater) = build_updater(100).await;

        updater
            .push_row(RowChange {
                commit_ts: 101,
                op_type: RowChangeOp::Insert,
                row_key: Bytes::from_static(b"row"),
                handle_bytes: Bytes::from_static(b"h"),
                new_row_value: Some(encode_row_v1_vector_value(&[1.0])),
                old_row_value: None,
            })
            .await
            .unwrap();
        assert_eq!(updater.buffered_events(), 1);
        let err = updater
            .push_row(RowChange {
                commit_ts: 101,
                op_type: RowChangeOp::Insert,
                row_key: Bytes::from_static(b"row"),
                handle_bytes: Bytes::from_static(b"h"),
                new_row_value: Some(encode_row_v1_vector_value(&[2.0])),
                old_row_value: None,
            })
            .await
            .unwrap_err();

        assert!(matches!(
            err,
            UpdaterError::NeedsRebuild(NeedsRebuildReason::DuplicateEventMismatch)
        ));
        assert_eq!(
            store
                .get_index_state_at(current_read_ts(&store).await)
                .await
                .unwrap(),
            Some(IndexState::NeedsRebuild)
        );
    }

    #[tokio::test]
    async fn test_commit_bucket_budget_overflow_transitions_to_needs_rebuild() {
        let mut config = test_config();
        config.max_events_per_commit = 1;
        let (_client, store, _index, mut updater) = build_updater_with_config(100, config).await;

        updater
            .push_row(RowChange {
                commit_ts: 101,
                op_type: RowChangeOp::Insert,
                row_key: Bytes::from_static(b"row-1"),
                handle_bytes: Bytes::from_static(b"h1"),
                new_row_value: Some(encode_row_v1_vector_value(&[1.0])),
                old_row_value: None,
            })
            .await
            .unwrap();
        assert_eq!(updater.buffered_events(), 1);
        let err = updater
            .push_row(RowChange {
                commit_ts: 101,
                op_type: RowChangeOp::Insert,
                row_key: Bytes::from_static(b"row-2"),
                handle_bytes: Bytes::from_static(b"h2"),
                new_row_value: Some(encode_row_v1_vector_value(&[2.0])),
                old_row_value: None,
            })
            .await
            .unwrap_err();

        assert!(matches!(
            err,
            UpdaterError::NeedsRebuild(NeedsRebuildReason::CommitTsBatchTooLarge)
        ));
        assert_eq!(
            store
                .get_index_state_at(current_read_ts(&store).await)
                .await
                .unwrap(),
            Some(IndexState::NeedsRebuild)
        );
    }

    #[tokio::test]
    async fn test_global_buffer_budget_overflow_transitions_to_needs_rebuild() {
        let mut config = test_config();
        config.max_buffered_events = 1;
        let (_client, store, _index, mut updater) = build_updater_with_config(100, config).await;

        updater
            .push_row(RowChange {
                commit_ts: 101,
                op_type: RowChangeOp::Insert,
                row_key: Bytes::from_static(b"row-1"),
                handle_bytes: Bytes::from_static(b"h1"),
                new_row_value: Some(encode_row_v1_vector_value(&[1.0])),
                old_row_value: None,
            })
            .await
            .unwrap();
        assert_eq!(updater.buffered_events(), 1);
        let err = updater
            .push_row(RowChange {
                commit_ts: 102,
                op_type: RowChangeOp::Insert,
                row_key: Bytes::from_static(b"row-2"),
                handle_bytes: Bytes::from_static(b"h2"),
                new_row_value: Some(encode_row_v1_vector_value(&[2.0])),
                old_row_value: None,
            })
            .await
            .unwrap_err();

        assert!(matches!(
            err,
            UpdaterError::NeedsRebuild(NeedsRebuildReason::BufferBudgetExceeded)
        ));
        assert_eq!(
            store
                .get_index_state_at(current_read_ts(&store).await)
                .await
                .unwrap(),
            Some(IndexState::NeedsRebuild)
        );
    }

    #[tokio::test]
    async fn test_owner_lease_loss_is_operational_error() {
        let (_client, store, _index, mut updater) = build_updater(100).await;
        store
            .run_transaction(Box::new(move |txn| {
                Box::pin(async move {
                    txn.put_incremental_owner_lease(IncrementalOwnerLease {
                        owner_id: TEST_OWNER_ID + 1,
                        lease_expire_ts: TEST_RENEWED_LEASE_EXPIRE_TS,
                    })
                    .await?;
                    Ok(())
                })
            }))
            .await
            .unwrap();

        updater
            .push_row(RowChange {
                commit_ts: 101,
                op_type: RowChangeOp::Insert,
                row_key: Bytes::from_static(b"row"),
                handle_bytes: Bytes::from_static(b"h"),
                new_row_value: Some(encode_row_v1_vector_value(&[1.0])),
                old_row_value: None,
            })
            .await
            .unwrap();
        updater.push_resolved_ts(101);

        let err = updater
            .apply_ready(LeaseRenewal {
                now_ts: 1,
                renewed_lease_expire_ts: TEST_RENEWED_LEASE_EXPIRE_TS,
            })
            .await
            .unwrap_err();

        assert!(matches!(err, UpdaterError::OwnerLeaseLost));
        assert_eq!(updater.applied_base_ts(), 100);
        assert_eq!(
            store
                .get_index_state_at(current_read_ts(&store).await)
                .await
                .unwrap(),
            Some(IndexState::Ready)
        );
    }

    #[tokio::test]
    async fn test_owner_lease_equal_to_now_is_still_valid() {
        let (client, store, _index, mut updater) = build_updater(100).await;
        let expected_leaf = leaf_value_for_single_vector(&[1.0], b"h").await;
        store
            .run_transaction(Box::new(move |txn| {
                Box::pin(async move {
                    txn.put_incremental_owner_lease(IncrementalOwnerLease {
                        owner_id: TEST_OWNER_ID,
                        lease_expire_ts: 1,
                    })
                    .await?;
                    Ok(())
                })
            }))
            .await
            .unwrap();

        updater
            .push_row(RowChange {
                commit_ts: 101,
                op_type: RowChangeOp::Insert,
                row_key: Bytes::from_static(b"row"),
                handle_bytes: Bytes::from_static(b"h"),
                new_row_value: Some(encode_row_v1_vector_value(&[1.0])),
                old_row_value: None,
            })
            .await
            .unwrap();
        updater.push_resolved_ts(101);

        assert_eq!(
            updater
                .apply_ready(LeaseRenewal {
                    now_ts: 1,
                    renewed_lease_expire_ts: TEST_RENEWED_LEASE_EXPIRE_TS,
                })
                .await
                .unwrap(),
            ApplyOutcome::Applied {
                applied_base_ts: 101,
                applied_events: 1,
            }
        );
        assert_eq!(current_leaf_value(&client, b"h"), Some(expected_leaf));
    }

    #[tokio::test]
    async fn test_try_acquire_owner_lease_when_missing() {
        let (_client, store, _index) = new_test_store_and_index().await;

        assert!(
            try_acquire_owner_lease(store.as_ref(), TEST_OWNER_ID, 100, 200)
                .await
                .unwrap()
        );
        assert_eq!(
            current_owner_lease(&store).await,
            Some(IncrementalOwnerLease {
                owner_id: TEST_OWNER_ID,
                lease_expire_ts: 200,
            })
        );
    }

    #[tokio::test]
    async fn test_try_acquire_owner_lease_does_not_steal_live_foreign_lease() {
        let (_client, store, _index) = new_test_store_and_index().await;
        store
            .run_transaction(Box::new(|txn| {
                Box::pin(async move {
                    txn.put_incremental_owner_lease(IncrementalOwnerLease {
                        owner_id: TEST_OWNER_ID + 1,
                        lease_expire_ts: 300,
                    })
                    .await?;
                    Ok(())
                })
            }))
            .await
            .unwrap();

        assert!(
            !try_acquire_owner_lease(store.as_ref(), TEST_OWNER_ID, 200, 400)
                .await
                .unwrap()
        );
        assert_eq!(
            current_owner_lease(&store).await,
            Some(IncrementalOwnerLease {
                owner_id: TEST_OWNER_ID + 1,
                lease_expire_ts: 300,
            })
        );
    }

    #[tokio::test]
    async fn test_try_acquire_owner_lease_takes_over_expired_foreign_lease() {
        let (_client, store, _index) = new_test_store_and_index().await;
        store
            .run_transaction(Box::new(|txn| {
                Box::pin(async move {
                    txn.put_incremental_owner_lease(IncrementalOwnerLease {
                        owner_id: TEST_OWNER_ID + 1,
                        lease_expire_ts: 199,
                    })
                    .await?;
                    Ok(())
                })
            }))
            .await
            .unwrap();

        assert!(
            try_acquire_owner_lease(store.as_ref(), TEST_OWNER_ID, 200, 400)
                .await
                .unwrap()
        );
        assert_eq!(
            current_owner_lease(&store).await,
            Some(IncrementalOwnerLease {
                owner_id: TEST_OWNER_ID,
                lease_expire_ts: 400,
            })
        );
    }

    #[tokio::test]
    async fn test_try_acquire_owner_lease_refreshes_same_owner_at_equal_expiry() {
        let (_client, store, _index) = new_test_store_and_index().await;
        store
            .run_transaction(Box::new(|txn| {
                Box::pin(async move {
                    txn.put_incremental_owner_lease(IncrementalOwnerLease {
                        owner_id: TEST_OWNER_ID,
                        lease_expire_ts: 200,
                    })
                    .await?;
                    Ok(())
                })
            }))
            .await
            .unwrap();

        assert!(
            try_acquire_owner_lease(store.as_ref(), TEST_OWNER_ID, 200, 400)
                .await
                .unwrap()
        );
        assert_eq!(
            current_owner_lease(&store).await,
            Some(IncrementalOwnerLease {
                owner_id: TEST_OWNER_ID,
                lease_expire_ts: 400,
            })
        );
    }

    #[tokio::test]
    async fn test_out_of_order_updates_apply_in_commit_ts_order() {
        let (client, store, index, mut updater) = build_updater(100).await;
        seed_index_vector(&store, &index, &[0.0], b"h").await;
        let expected_final_leaf = leaf_value_for_single_vector(&[2.0], b"h").await;

        updater
            .push_row(RowChange {
                commit_ts: 102,
                op_type: RowChangeOp::Update,
                row_key: Bytes::from_static(b"row"),
                handle_bytes: Bytes::from_static(b"h"),
                new_row_value: Some(encode_row_v1_vector_value(&[2.0])),
                old_row_value: Some(encode_row_v1_vector_value(&[1.0])),
            })
            .await
            .unwrap();
        updater
            .push_row(RowChange {
                commit_ts: 101,
                op_type: RowChangeOp::Update,
                row_key: Bytes::from_static(b"row"),
                handle_bytes: Bytes::from_static(b"h"),
                new_row_value: Some(encode_row_v1_vector_value(&[1.0])),
                old_row_value: Some(encode_row_v1_vector_value(&[0.0])),
            })
            .await
            .unwrap();
        updater.push_resolved_ts(102);

        let outcome = updater
            .apply_ready(LeaseRenewal {
                now_ts: 1,
                renewed_lease_expire_ts: TEST_RENEWED_LEASE_EXPIRE_TS,
            })
            .await
            .unwrap();
        assert_eq!(
            outcome,
            ApplyOutcome::Applied {
                applied_base_ts: 102,
                applied_events: 2,
            }
        );
        assert_eq!(updater.applied_base_ts(), 102);
        assert_eq!(current_leaf_value(&client, b"h"), Some(expected_final_leaf));
        assert_eq!(
            store
                .get_applied_base_ts_at(current_read_ts(&store).await)
                .await
                .unwrap(),
            Some(AppliedBaseTs(102))
        );
    }

    #[tokio::test]
    async fn test_applied_base_ts_does_not_advance_when_txn_rolls_back() {
        let (client, store, index, mut updater) = build_updater(100).await;
        seed_index_vector(&store, &index, &[0.0], b"h").await;
        let seeded_leaf_value = current_leaf_value(&client, b"h").unwrap();

        updater
            .push_row(RowChange {
                commit_ts: 101,
                op_type: RowChangeOp::Update,
                row_key: Bytes::from_static(b"row"),
                handle_bytes: Bytes::from_static(b"h"),
                new_row_value: Some(encode_row_v1_vector_value(&[1.0])),
                old_row_value: Some(encode_row_v1_vector_value(&[0.0])),
            })
            .await
            .unwrap();
        updater.push_resolved_ts(101);
        updater.fail_after_apply_once_for_tests();

        let err = updater
            .apply_ready(LeaseRenewal {
                now_ts: 1,
                renewed_lease_expire_ts: TEST_RENEWED_LEASE_EXPIRE_TS,
            })
            .await
            .unwrap_err();
        assert!(matches!(err, UpdaterError::Store(_)));
        assert_eq!(updater.applied_base_ts(), 100);
        assert_eq!(current_leaf_value(&client, b"h"), Some(seeded_leaf_value));
        assert_eq!(
            store
                .get_applied_base_ts_at(current_read_ts(&store).await)
                .await
                .unwrap(),
            Some(AppliedBaseTs(100))
        );
    }

    #[tokio::test]
    async fn test_missing_old_value_transitions_to_needs_rebuild() {
        let (client, store, index, mut updater) = build_updater(100).await;
        seed_index_vector(&store, &index, &[0.0], b"h").await;
        let seeded_leaf_value = current_leaf_value(&client, b"h").unwrap();

        updater
            .push_row(RowChange {
                commit_ts: 101,
                op_type: RowChangeOp::Update,
                row_key: Bytes::from_static(b"row"),
                handle_bytes: Bytes::from_static(b"h"),
                new_row_value: Some(encode_row_v1_vector_value(&[1.0])),
                old_row_value: None,
            })
            .await
            .unwrap();
        updater.push_resolved_ts(101);

        let err = updater
            .apply_ready(LeaseRenewal {
                now_ts: 1,
                renewed_lease_expire_ts: TEST_RENEWED_LEASE_EXPIRE_TS,
            })
            .await
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            NeedsRebuildReason::OldValueMissing.to_string()
        );
        assert_eq!(
            store
                .get_index_state_at(current_read_ts(&store).await)
                .await
                .unwrap(),
            Some(IndexState::NeedsRebuild)
        );
        assert_eq!(updater.applied_base_ts(), 100);
        assert_eq!(current_leaf_value(&client, b"h"), Some(seeded_leaf_value));
    }

    #[tokio::test]
    async fn test_duplicate_events_at_or_before_applied_base_ts_are_ignored() {
        let (client, store, index, mut updater) = build_updater(100).await;
        seed_index_vector(&store, &index, &[0.0], b"h").await;
        let seeded_leaf_value = current_leaf_value(&client, b"h").unwrap();

        updater
            .push_row(RowChange {
                commit_ts: 100,
                op_type: RowChangeOp::Delete,
                row_key: Bytes::from_static(b"row"),
                handle_bytes: Bytes::from_static(b"h"),
                new_row_value: None,
                old_row_value: Some(encode_row_v1_vector_value(&[0.0])),
            })
            .await
            .unwrap();
        updater.push_resolved_ts(100);

        assert_eq!(
            updater
                .apply_ready(LeaseRenewal {
                    now_ts: 1,
                    renewed_lease_expire_ts: TEST_RENEWED_LEASE_EXPIRE_TS,
                })
                .await
                .unwrap(),
            ApplyOutcome::NoProgress
        );
        assert_eq!(updater.applied_base_ts(), 100);
        assert_eq!(current_leaf_value(&client, b"h"), Some(seeded_leaf_value));
    }

    #[tokio::test]
    async fn test_watermark_only_apply_advances_applied_base_ts() {
        let (_client, store, _index, mut updater) = build_updater(100).await;

        updater.push_resolved_ts(101);

        assert_eq!(
            updater
                .apply_ready(LeaseRenewal {
                    now_ts: 1,
                    renewed_lease_expire_ts: TEST_RENEWED_LEASE_EXPIRE_TS,
                })
                .await
                .unwrap(),
            ApplyOutcome::Applied {
                applied_base_ts: 101,
                applied_events: 0,
            }
        );
        assert_eq!(updater.applied_base_ts(), 101);
        assert_eq!(updater.buffered_events(), 0);
        assert_eq!(updater.buffered_bytes(), 0);
        assert_eq!(
            store
                .get_applied_base_ts_at(current_read_ts(&store).await)
                .await
                .unwrap(),
            Some(AppliedBaseTs(101))
        );
    }

    #[tokio::test]
    async fn test_delete_miss_transitions_to_needs_rebuild() {
        let (client, store, _index, mut updater) = build_updater(100).await;

        updater
            .push_row(RowChange {
                commit_ts: 101,
                op_type: RowChangeOp::Update,
                row_key: Bytes::from_static(b"row"),
                handle_bytes: Bytes::from_static(b"h"),
                new_row_value: Some(encode_row_v1_vector_value(&[1.0])),
                old_row_value: Some(encode_row_v1_vector_value(&[0.0])),
            })
            .await
            .unwrap();
        updater.push_resolved_ts(101);

        let err = updater
            .apply_ready(LeaseRenewal {
                now_ts: 1,
                renewed_lease_expire_ts: TEST_RENEWED_LEASE_EXPIRE_TS,
            })
            .await
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            NeedsRebuildReason::SpfreshDeleteMiss.to_string()
        );
        assert_eq!(
            store
                .get_index_state_at(current_read_ts(&store).await)
                .await
                .unwrap(),
            Some(IndexState::NeedsRebuild)
        );
        assert_eq!(updater.applied_base_ts(), 100);
        assert_eq!(current_leaf_value(&client, b"h"), None);
    }
}
