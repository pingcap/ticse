// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

// # Split and Merge Fixups
//
// Splits and merges are performed as a series of atomic steps that
// incrementally mutate the index, while still leaving it in a well-defined
// state that supports searches, inserts, and deletes. Crucially, the
// incremental operations avoid transactions that can contend with foreground
// operations, preferring to instead temporarily duplicate data so that
// foreground operations are not blocked. Each step is designed to be idempotent
// so that it is safe for multiple workers to concurrently attempt the same
// step - only one will win the race, and the others will no-op (or duplicate
// data in harmless ways).
//
// # Idempotency
//
// Idempotency is made possible by taking advantage of the ConditionalPut (CPut)
// operation supported by the KV layer. CPut only writes a KV key if its current
// value matches an expected value. Each partition has a metadata record that is
// used as an expected value. Only if the metadata is in the expected state will
// the fixup operation proceed; if it has changed, then some other agent must
// have intervened. In addition, the fixup operations define state machines for
// the partitions involved in the operation. Each state defines rules about
// what's allowed by that partition, e.g. whether vectors can be added to the
// partition.
//
// # Duplicates
//
// In order to avoid contending with foreground operations, fixup operations use
// a variant of the read-copy-update (RCU) pattern that copies vectors to new
// partitions in one step, and then deletes the vectors from the old partitions
// in another step. Between steps, the vectors exist in both partitions, meaning
// that searches can return duplicates. The search machinery expects this, and
// contains de-duplication logic to handle it. Note that in rare cases where
// vectors are rapidly copied across multiple partitions, it's possible for
// duplicates to remain in the index for arbitrary amounts of time - this is an
// acceptable trade-off for the benefit of greatly reduced contention.
//
// # Testing
//
// Testing a complex state machine is challenging. To make this easier, each
// complex fixup operation supports "stepping". After each mutating step, the
// operation will abort the fixup. This gives tests a chance to perform other
// operations like searches, inserts, splits, or merges, that might interfere
// with the aborted operation. After updating the index, the aborted operation
// can be resumed and the test can validate it handles the interference as
// expected.

use std::{
    fmt::Display,
    sync::{Arc, Weak},
};

use rand::{SeedableRng, rngs::StdRng};
use slog_global::error;
use tokio::sync::watch::Receiver;

use crate::{
    Vector,
    childkey::ChildKey,
    fixup::processor::{FixupProcessor, FixupType},
    index::Index,
    partition::Partition,
    partition_meta::{PartitionKey, PartitionMetadata},
    store::PartitionMetadataToGet,
    store_error,
};

/// `FixupWorker` is a background worker that processes queued fixups.
/// Multiple workers can run at a time in parallel.
/// Once started, a worker continually processes fixups until its context is
/// canceled.
///
/// NOTE: `FixupWorker` is *not* thread-safe.
pub struct FixupWorker {
    /// `fp` points back to the processor that spawned this worker.
    pub(crate) fp: Arc<FixupProcessor>,
    /// `index` points back to the vector index to which fixups are applied.
    pub(crate) index: Weak<Index>,
    pub(crate) rng: StdRng,

    /// `single_step`, if true, causes split and merge fixups to abort after
    /// each step in their execution. This is used for testing, in order to
    /// deterministically interleave multiple fixups together in the same tree.
    pub(crate) single_step: bool,
}

#[derive(Debug)]
/// Error returned by background fixup execution.
///
/// Fixup protocols use errors as control flow:
/// - [`FixupError::Aborted`] stops the fixup and is treated as a no-op success.
/// - [`FixupError::RetryableAborted`] is retried with backoff.
/// - [`FixupError::StoreError`] indicates an unexpected store-layer error.
pub enum FixupError {
    /// Unexpected store-layer error.
    StoreError(store_error::Error),
    /// Fixup aborted and should be treated as a no-op success.
    Aborted(String),
    /// Fixup aborted due to a retryable condition failure.
    RetryableAborted(store_error::ConditionFailedReason),
}

impl Display for FixupError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FixupError::StoreError(e) => write!(f, "store error during fixup: {}", e),
            FixupError::Aborted(e) => write!(f, "fixup aborted: {}", e),
            FixupError::RetryableAborted(reason) => {
                write!(f, "fixup aborted (retryable): {}", reason)
            }
        }
    }
}

impl std::error::Error for FixupError {}

pub type FixupResult<T> = std::result::Result<T, FixupError>;

pub(crate) struct OtherChildPartitionMetadata {
    pub(crate) source_is_child: bool,
    pub(crate) metadata: Vec<(PartitionKey, PartitionMetadata)>,
}

/// Maps store-layer errors to fixup control-flow errors.
pub fn map_store_error(err: store_error::Error) -> FixupError {
    match err {
        store_error::Error::ConditionFailed(reason) => {
            match reason {
                store_error::ConditionFailedReason::InvalidStateTransition {
                    operation: "try_add_to_partition",
                    ..
                } => {
                    // `try_add_to_partition` can transiently conflict with split steps
                    // (e.g. `DrainingForSplit`) and is safe to retry with backoff.
                    FixupError::RetryableAborted(reason)
                }
                _ => FixupError::Aborted(reason.to_string()),
            }
        }
        store_error::Error::PartitionNotFound(partition_key) => {
            FixupError::Aborted(format!("partition {partition_key} not found"))
        }
        _ => FixupError::StoreError(err),
    }
}

impl FixupWorker {
    /// `new` returns a new worker for the given processor.
    pub fn new(fp: Arc<FixupProcessor>) -> Option<Self> {
        // Ensure the index is still alive when the worker is created.
        let _ = fp.index.upgrade()?;
        let index = fp.index.clone();
        let rng = if fp.seed != 0 {
            StdRng::seed_from_u64(fp.seed)
        } else {
            StdRng::from_entropy()
        };
        Some(Self {
            index,
            fp,
            rng,
            single_step: false,
        })
    }

    pub(crate) fn upgrade_index(&self) -> FixupResult<Arc<Index>> {
        self.index.upgrade().ok_or_else(|| {
            FixupError::Aborted("index has been dropped, aborting fixup".to_string())
        })
    }

    pub(crate) async fn get_original_vectors(
        &self,
        child_keys: &[ChildKey],
    ) -> FixupResult<Vec<Vector>> {
        let index = self.upgrade_index()?;
        // Fixups currently fetch base-table vectors at a fresh TiKV snapshot
        // (`current_timestamp`). This assumes the base-table vector column is
        // immutable for the lifetime of an indexed handle (or that index +
        // base-table updates are strictly transactionally consistent). If that
        // invariant changes, callers should plumb a consistent `read_ts` and
        // use `tikv_row_vector::batch_get_original_vectors_at_ts`.
        let mut vectors = crate::tikv_row_vector::batch_get_original_vectors(
            index.kv_store.as_ref(),
            index.table_row_key_prefix.as_slice(),
            index.vector_column_id,
            index.dims(),
            child_keys,
        )
        .await
        .map_err(FixupError::Aborted)?;

        if vectors.is_empty() {
            return Ok(vectors);
        }

        let mut scratch = vec![0.0f32; index.dims()];
        for vec in vectors.iter_mut() {
            index
                .transform_vector(vec.as_ref(), &mut scratch)
                .map_err(|e| FixupError::Aborted(format!("transform base-table vector: {e}")))?;
            vec.as_mut_slice().copy_from_slice(&scratch);
        }

        Ok(vectors)
    }

    pub(crate) async fn load_other_child_partition_metadata(
        &self,
        parent_partition_key: PartitionKey,
        source_partition_key: PartitionKey,
    ) -> FixupResult<OtherChildPartitionMetadata> {
        let index = self.upgrade_index()?;
        let mut child_keys = index
            .store
            .try_get_partition_child_partition_keys(parent_partition_key)
            .await
            .map_err(map_store_error)?;

        let source_is_child = child_keys.contains(&source_partition_key);
        child_keys.retain(|partition_key| *partition_key != source_partition_key);
        if child_keys.is_empty() {
            return Ok(OtherChildPartitionMetadata {
                source_is_child,
                metadata: Vec::new(),
            });
        }

        let mut to_get: Vec<_> = child_keys
            .into_iter()
            .map(PartitionMetadataToGet::new)
            .collect();
        index
            .store
            .try_get_partition_metadata(&mut to_get)
            .await
            .map_err(map_store_error)?;

        Ok(OtherChildPartitionMetadata {
            source_is_child,
            metadata: to_get
                .into_iter()
                .map(|mut entry| (entry.key, entry.take_metadata()))
                .collect(),
        })
    }

    /// `start` continually processes queued fixups until a shutdown signal is
    /// received.
    pub async fn start(&mut self, mut close_rx: Receiver<()>) {
        loop {
            let next = tokio::select! {
                next = self.fp.next_fixup() => {
                    if let Some(next) = next {
                        next
                    } else {
                        // Channel closed, so we're done.
                        break;
                    }
                }
                _ = close_rx.changed() => {
                    // Shutdown signal received.
                    break;
                }
            };

            self.single_step = next.single_step;

            let key = next.cached_key.clone();
            let guard = FixupCleanupGuard {
                fp: self.fp.clone(),
                key,
            };

            // Abort promptly if the index has been dropped.
            if self.index.upgrade().is_none() {
                guard.finish(next).await;
                break;
            }

            let result = match next.typ {
                FixupType::Split => {
                    self.split_partition(next.parent_partition_key, next.partition_key)
                        .await
                }
                FixupType::Merge => {
                    self.merge_partition(next.parent_partition_key, next.partition_key)
                        .await
                }
            };

            if let Err(e) = result {
                let typ = match next.typ {
                    FixupType::Split => "split",
                    FixupType::Merge => "merge",
                };
                let class = match &e {
                    FixupError::StoreError(_) => "store_error",
                    FixupError::Aborted(_) => "aborted",
                    FixupError::RetryableAborted(_) => "retryable_aborted",
                };
                crate::metrics::SPFRESH_FIXUP_ERROR_TOTAL
                    .with_label_values(&[typ, class])
                    .inc();

                // This is a background task, so just log the error and continue.
                //
                // Note: split fixups retry `FixupError::RetryableAborted` internally with
                // backoff (`fixup/split.rs`). Other failures are retired here;
                // foreground paths may enqueue again later.
                // TODO: Consider a per-partition cooldown to avoid rapid re-enqueue loops under
                // persistent bugs/misconfiguration.
                error!(
                    "fixup failed";
                    "fixup_type" => format!("{:?}", next.typ),
                    "partition_key" => next.partition_key,
                    "parent_partition_key" => next.parent_partition_key,
                    "single_step" => next.single_step,
                    "err" => format!("{:?}", e),
                );
            }

            // Delete already-processed fixup from its pending map, even if the fixup
            // failed, in order to avoid looping over the same fixup.
            guard.finish(next).await;
        }
    }

    /// gets the partition with the given key.
    pub async fn get_partition(&self, p_key: PartitionKey) -> FixupResult<Option<Partition>> {
        let index = self.upgrade_index()?;
        let res = index.store.try_get_partition(p_key).await;
        match res {
            Ok(partition) => Ok(Some(partition)),
            Err(store_error::Error::PartitionNotFound(_)) => Ok(None),
            Err(e) => Err(FixupError::StoreError(e)),
        }
    }
}

struct FixupCleanupGuard {
    fp: Arc<FixupProcessor>,
    key: Option<crate::fixup::processor::FixupKey>,
}

impl FixupCleanupGuard {
    async fn finish(mut self, fixup: crate::fixup::processor::Fixup) {
        self.key.take();
        self.fp.remove_fixup(fixup).await;
    }
}

impl Drop for FixupCleanupGuard {
    // If a worker panics after receiving a fixup from the queue, the fixup is
    // effectively dropped. We intentionally do *not* requeue it, but we must
    // still clean up `FixupProcessor` accounting to avoid permanently blocking
    // `process()` or future enqueues due to deduplication.
    //
    // Drop cannot `await`, so we spawn an async cleanup task.
    fn drop(&mut self) {
        let Some(key) = self.key.take() else {
            return;
        };
        let fp = self.fp.clone();
        tokio::spawn(async move {
            fp.abandon_fixup(key).await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::partition_meta::PartitionStateDetails;

    #[test]
    fn test_map_store_error_marks_try_add_to_partition_invalid_transition_retryable() {
        let reason = store_error::ConditionFailedReason::InvalidStateTransition {
            operation: "try_add_to_partition",
            partition_key: 1,
            expected_level: 1,
            expected_state_details: PartitionStateDetails::default(),
            current_level: 1,
            current_state_details: PartitionStateDetails::default(),
        };

        let err = store_error::Error::ConditionFailed(reason);
        assert!(matches!(
            map_store_error(err),
            FixupError::RetryableAborted(r) if r == reason
        ));
    }

    #[test]
    fn test_map_store_error_non_try_add_transition_is_not_retryable() {
        let reason = store_error::ConditionFailedReason::InvalidStateTransition {
            operation: "try_update_partition_metadata",
            partition_key: 1,
            expected_level: 1,
            expected_state_details: PartitionStateDetails::default(),
            current_level: 1,
            current_state_details: PartitionStateDetails::default(),
        };

        let err = store_error::Error::ConditionFailed(reason);
        assert!(matches!(map_store_error(err), FixupError::Aborted(_)));
    }
}
