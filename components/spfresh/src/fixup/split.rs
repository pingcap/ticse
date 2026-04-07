// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::HashMap;

use rand::Rng;
use slog_global::{debug, info, warn};
use tokio::time::sleep;

use crate::{
    DistanceMetric, Vector,
    childkey::ChildKey,
    fixup::worker::{FixupError, FixupResult, FixupWorker, map_store_error},
    index::{Context, SearchOptions},
    kmeans::BalancedKmeans,
    partition::{Partition, ROOT_KEY},
    partition_meta::{
        INVALID_KEY, LEAF_LEVEL, Level, PartitionKey, PartitionMetadata, PartitionState,
    },
    search_set::SearchSet,
    store::{MoveSourceBatch, PartitionMetadataToGet},
    store_error,
    vector::normalize_in_place,
};

fn expected_metadata_for_cas(metadata: &PartitionMetadata) -> PartitionMetadata {
    // `Store` compare-and-swap operations only validate `level` + `state_details`.
    // The centroid is immutable and stored separately, so cloning it here is
    // wasted work (and can be expensive for large dims).
    PartitionMetadata {
        level: metadata.level,
        centroid: Vector::from(Vec::new()),
        state_details: metadata.state_details,
    }
}

fn refreshed_copy_target_metadata(
    source_partition_key: PartitionKey,
    target_partition_key: PartitionKey,
    expected: &PartitionMetadata,
    err: &store_error::Error,
) -> Option<PartitionMetadata> {
    let store_error::Error::ConditionFailed(
        store_error::ConditionFailedReason::InvalidStateTransition {
            operation,
            partition_key,
            current_level,
            current_state_details,
            ..
        },
    ) = err
    else {
        return None;
    };

    if *operation != "try_copy_vectors_by_child_keys" || *partition_key != target_partition_key {
        return None;
    }
    if *current_level != expected.level || !current_state_details.state.allow_add() {
        return None;
    }
    if current_state_details.state == PartitionState::Updating
        && current_state_details.source != source_partition_key
    {
        return None;
    }
    if *current_state_details == expected.state_details {
        return None;
    }

    let mut refreshed = expected_metadata_for_cas(expected);
    refreshed.state_details = *current_state_details;
    Some(refreshed)
}

struct SplitSiblingCtx<'a> {
    key: PartitionKey,
    metadata: &'a PartitionMetadata,
    inv_norm: f64,
}

struct SplitSiblingRoutingDecision {
    left_distance: f64,
    right_distance: f64,
    sibling_partition_key: Option<PartitionKey>,
}

struct SplitSiblingRoutingCtx<'a> {
    is_spherical: bool,
    left_centroid: crate::VectorRef<'a>,
    right_centroid: crate::VectorRef<'a>,
    inv_left_norm: f64,
    inv_right_norm: f64,
    sibling_ctxs: Vec<SplitSiblingCtx<'a>>,
    sibling_metadata_by_key: HashMap<PartitionKey, &'a PartitionMetadata>,
}

impl<'a> SplitSiblingRoutingCtx<'a> {
    fn new(
        metric: DistanceMetric,
        source_level: Level,
        left_metadata: &'a PartitionMetadata,
        right_metadata: &'a PartitionMetadata,
        sibling_metadatas: &'a [(PartitionKey, PartitionMetadata)],
    ) -> Self {
        let is_spherical = matches!(
            metric,
            DistanceMetric::Cosine | DistanceMetric::InnerProduct
        );
        let left_centroid = left_metadata.centroid.as_ref();
        let right_centroid = right_metadata.centroid.as_ref();
        let (inv_left_norm, inv_right_norm) = if is_spherical {
            (
                crate::vector::inv_norm_or_one(left_centroid),
                crate::vector::inv_norm_or_one(right_centroid),
            )
        } else {
            (0.0, 0.0)
        };

        let mut sibling_metadata_by_key = HashMap::with_capacity(sibling_metadatas.len());
        let mut sibling_ctxs = Vec::with_capacity(sibling_metadatas.len());
        for (sibling_key, sibling_metadata) in sibling_metadatas {
            if sibling_metadata.level != source_level
                || !sibling_metadata.state_details.state.allow_add()
            {
                continue;
            }

            let inv_norm = if is_spherical {
                crate::vector::inv_norm_or_one(sibling_metadata.centroid.as_ref())
            } else {
                0.0
            };
            sibling_metadata_by_key.insert(*sibling_key, sibling_metadata);
            sibling_ctxs.push(SplitSiblingCtx {
                key: *sibling_key,
                metadata: sibling_metadata,
                inv_norm,
            });
        }

        Self {
            is_spherical,
            left_centroid,
            right_centroid,
            inv_left_norm,
            inv_right_norm,
            sibling_ctxs,
            sibling_metadata_by_key,
        }
    }

    fn is_empty(&self) -> bool {
        self.sibling_ctxs.is_empty()
    }

    fn sibling_metadata(&self, key: PartitionKey) -> Option<&'a PartitionMetadata> {
        self.sibling_metadata_by_key.get(&key).copied()
    }

    fn decide(&self, vector: crate::VectorRef<'_>) -> SplitSiblingRoutingDecision {
        let left_distance = self.distance(vector, self.left_centroid, self.inv_left_norm);
        let right_distance = self.distance(vector, self.right_centroid, self.inv_right_norm);
        let mut min_distance = left_distance.min(right_distance);
        let mut sibling_partition_key = None;
        for sibling in &self.sibling_ctxs {
            let distance =
                self.distance(vector, sibling.metadata.centroid.as_ref(), sibling.inv_norm);
            if distance < min_distance {
                min_distance = distance;
                sibling_partition_key = Some(sibling.key);
            }
        }

        SplitSiblingRoutingDecision {
            left_distance,
            right_distance,
            sibling_partition_key,
        }
    }

    fn distance(
        &self,
        vector: crate::VectorRef<'_>,
        centroid: crate::VectorRef<'_>,
        inv_norm: f64,
    ) -> f64 {
        let distance = if self.is_spherical {
            crate::vector::normalized_negative_dot(vector, centroid, inv_norm)
        } else {
            crate::vector::l2_squared(vector, centroid)
        };
        if distance.is_finite() {
            distance
        } else {
            f64::INFINITY
        }
    }
}

impl FixupWorker {
    async fn maybe_enqueue_split_fixup_for_ready_partition(
        &self,
        parent_partition_key: PartitionKey,
        partition_key: PartitionKey,
        metadata: &PartitionMetadata,
    ) -> FixupResult<()> {
        // Single-step mode is used by deterministic step tests that explicitly
        // control fixup scheduling. Avoid injecting implicit follow-up split
        // fixups, which can otherwise create large unexpected queues.
        if self.single_step {
            return Ok(());
        }

        let index = self.upgrade_index()?;
        if metadata.state_details.state != PartitionState::Ready {
            return Ok(());
        }
        // Deterministic mode is used by data-driven tests that execute many
        // split steps synchronously; eagerly enqueueing recursive follow-up
        // splits can make those suites prohibitively slow.
        if index.options.is_deterministic {
            return Ok(());
        }
        let max_partition_size = index.options.max_partition_size;
        let count = index
            .store
            .estimate_partition_count(partition_key, max_partition_size.saturating_add(1))
            .await
            .map_err(map_store_error)?;
        if !index.should_enqueue_split_fixup(&metadata.state_details, count) {
            return Ok(());
        }

        self.fp
            .add_split(parent_partition_key, partition_key, self.single_step)
            .await;
        Ok(())
    }

    // splitPartition starts or continues a split of the given partition. This is
    // performed as a series of atomic steps that incrementally update the index.
    // After each step, the overall index is in a well-defined state that still
    // allows searches, inserts, and deletes. However, depending on their state,
    // individual partitions can disallow inserts and deletes.
    //
    // Here is the flow for splitting a non-root partition:
    //
    //  1. Updates the splitting partition's state from Ready to Splitting.
    //     Allocates keys for two target partitions where vectors will be copied.
    //  2. Creates an empty left target partition in state Updating, with its source
    //     set to the splitting partition. Uses K-means to compute its centroid from
    //     the subset of vectors it is expected to contain (note that the actual
    //     subset may shift if there are concurrent updates).
    //  3. Adds the left target partition to the splitting partition's parent.
    //  4. Similarly, creates an empty right target partition.
    //  5. Adds the right target partition to the parent.
    //  6. Updates the splitting partition's state from Splitting to
    //     DrainingForSplit. Vectors cannot be inserted in this state, but instead
    //     are "forwarded" to the closest target partition.
    //  7. Reloads the splitting partition's vectors and reassigns any that are
    //     closer to a sibling partition's centroid than they are to either of the
    //     target partitions' centroids.
    //  8. Searches in other partitions at the same tree level for vectors that are
    //     closer to a target partition's centroid than they are to their own.
    //     Reassigns any that are found to one of the target partitions.
    //  9. Reloads the splitting partition's vectors and copies the "left" subset to
    //     the left target partition.
    //  10. Copies the "right" subset of vectors to the right target partition. At
    //      this point, the splitting vectors are duplicated in the index. Any
    //      searches will filter out duplicates.
    //  11. Clears all vectors from the splitting partition, so that it's empty.
    //     Searches can still find these vectors because they were copied to the
    //     left and right target partitions in steps #7 and #8.
    //  12. Updates the splitting partition's state from DrainingForSplit to
    //     DeletingForSplit.
    //  13. Updates the left target partition's state from Updating to Ready.
    //  14. Updates the right target partition's state from Updating to Ready.
    //  15. Removes the splitting partition from its parent. The partition is no
    //     longer visible in the index. However, leaves its metadata record behind
    //     as a tombstone, to ensure the partition is not re-created by a racing
    //     worker still stuck on the creation step of a previous split.
    //
    // Splitting a root partition changes the above flow in the following ways:
    //
    //  1. Follows above steps #1 - #11, skipping steps #3, #5, #8, and #9 since the
    //     root partition does not have a parent.
    //  2. Updates the root partition's state from DrainingForSplit to AddingLevel
    //     and increases its level by one.
    //  3. Adds the left target partition as a child of the root partition.
    //  4. Updates the left target partition's state from Updating to Ready.
    //  5. Adds the right target partition as a child of the root partition.
    //  6. Updates the right target partition's state from Updating to Ready.
    //  7. Updates the root partition's state to Ready.
    //
    // The following diagrams show the partition state machines for the split
    // operation:
    //
    // Splitting Non-Root        Splitting Root         Target of Split
    // +----------------+      +----------------+      +----------------+
    // |     Ready      |      |     Ready      |      |     Missing    |
    // +-------+--------+      +-------+--------+      +-------+--------+
    // .       |                       |                       |
    // +-------v--------+      +-------v--------+      +-------v--------+
    // |   Splitting    |      |   Splitting    |      |    Updating    |
    // +-------+--------+      +-------+--------+      +-------+--------+
    // .       |                       |                       |
    // +-------v--------+      +-------v--------+      +-------v--------+
    // |DrainingForSplit|      |DrainingForSplit|      |     Ready      |
    // +-------+--------+      +-------+--------+      +----------------+
    // .       |                       |
    // +-------v--------+      +-------v--------+
    // |DeletingForSplit|      |  AddingLevel   |
    // +----------------+      +-------+--------+
    // .                               |
    // .                       +-------v--------+
    // .                       |     Ready      |
    // .                       +----------------+
    // .
    /// Starts or continues a split fixup for `partition_key`.
    ///
    /// `FixupError::Aborted` is treated as a no-op success.
    /// `FixupError::RetryableAborted` is retried with backoff to ensure the
    /// split can make progress under heavy concurrent updates.
    pub async fn split_partition(
        &mut self,
        parent_partition_key: PartitionKey,
        partition_key: PartitionKey,
    ) -> FixupResult<()> {
        const MAX_RETRIES: usize = 3;

        let mut retries = 0;
        loop {
            let res = self
                .do_split_partition(parent_partition_key, partition_key)
                .await;
            match res {
                Ok(()) => return Ok(()),
                Err(FixupError::RetryableAborted(reason)) => {
                    if !self.single_step && retries < MAX_RETRIES {
                        retries += 1;
                        crate::metrics::SPFRESH_FIXUP_RETRY_TOTAL
                            .with_label_values(&["split"])
                            .inc();
                        let index = self.upgrade_index()?;
                        let base = std::cmp::max(
                            index.options.stalled_op_timeout,
                            std::time::Duration::from_millis(1),
                        );
                        let jitter_max_ms = ((base.as_millis() / 10).min(200)) as u64;
                        let jitter = if jitter_max_ms == 0 {
                            std::time::Duration::from_millis(0)
                        } else {
                            std::time::Duration::from_millis(self.rng.gen_range(0..=jitter_max_ms))
                        };
                        let backoff = base.checked_add(jitter).unwrap_or(base);

                        debug!(
                            "split_partition retrying after abort (partition={}, attempt={}/{}, backoff={:?}, reason={})",
                            partition_key, retries, MAX_RETRIES, backoff, reason
                        );
                        sleep(backoff).await;
                        continue;
                    }

                    crate::metrics::SPFRESH_FIXUP_ABORTED_TOTAL
                        .with_label_values(&["split", "retryable_aborted"])
                        .inc();
                    info!(
                        "split_partition aborted for partition {}: {}",
                        partition_key, reason
                    );
                    return Ok(());
                }
                Err(FixupError::Aborted(e)) => {
                    crate::metrics::SPFRESH_FIXUP_ABORTED_TOTAL
                        .with_label_values(&["split", "aborted"])
                        .inc();
                    info!(
                        "split_partition aborted for partition {}: {}",
                        partition_key, e
                    );
                    return Ok(());
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Performs the split protocol state machine for `partition_key`.
    async fn do_split_partition(
        &mut self,
        parent_partition_key: PartitionKey,
        partition_key: PartitionKey,
    ) -> FixupResult<()> {
        let partition = self.get_partition(partition_key).await?;
        if partition.is_none() {
            return Ok(());
        }
        let mut partition = partition.unwrap();
        let index = self.upgrade_index()?;
        let distance_metric = index.distance_metric();

        let mut metadata = partition.metadata().clone();
        if metadata.state_details.state == PartitionState::Ready {
            // Checks if partition size has decreased while the fixup was waiting to be
            // processed. If it has gone down too much, aborts the fixup (the partition
            // is in the Ready state, so the fixup is not yet in progress). Notes that even
            // if it is below the max partition size, we still split, since if it
            // exceeded that size, it is likely to do so again, and we don't want to be
            // making expensive getPartition calls.
            let threshold: usize =
                (index.options.max_partition_size + index.options.min_partition_size) / 2;
            if partition.count() <= threshold && !self.single_step {
                return Ok(());
            }
        } else if !metadata
            .state_details
            .maybe_split_stalled(index.options.stalled_op_timeout)
        {
            // Skips the fixup if there is evidence that another worker has been recently
            // processing the partition. This minimizes the possibility of multiple workers
            // on different nodes doing duplicate work (an efficiency issue, not a
            // correctness issue).
            return Ok(());
        }

        let started_at = std::time::Instant::now();
        let res = async {
            let start_vector_count = partition.count();
            crate::metrics::SPFRESH_SPLIT_FIXUP_START_VECTORS
                .with_label_values(&[
                    if metadata.level == LEAF_LEVEL {
                        "true"
                    } else {
                        "false"
                    },
                    crate::metrics::partition_state_label(metadata.state_details.state),
                ])
                .observe(start_vector_count as f64);

            info!(
                "starting split fixup for partition {} (parent={}, level={}, state={}, vectors={})",
                partition_key,
                parent_partition_key,
                metadata.level,
                metadata.state_details,
                start_vector_count,
            );

            // State: Ready -> Splitting
            if metadata.state_details.state == PartitionState::Ready {
                let expected = expected_metadata_for_cas(&metadata);
                let target1 = index
                    .store
                    .make_partition_key()
                    .await
                    .map_err(map_store_error)?;
                let target2 = index
                    .store
                    .make_partition_key()
                    .await
                    .map_err(map_store_error)?;
                metadata.state_details.make_splitting(target1, target2);

                self.update_metadata(partition_key, &metadata, &expected)
                    .await?;
                partition.metadata_mut().state_details = metadata.state_details;

                info!(
                    "splitting partition {} with {} vectors (parent={}, state={})",
                    partition_key,
                    partition.count(),
                    parent_partition_key,
                    metadata.state_details,
                );
            }

            let left_partition_key = metadata.state_details.target1;
            let right_partition_key = metadata.state_details.target2;

            let mut materialized_leaf_vectors: Option<(Vec<ChildKey>, Vec<Vector>)> = None;

            // State: Splitting -> DrainingForSplit
            let (mut left_metadata, mut right_metadata) =
                if metadata.state_details.state == PartitionState::Splitting {
                    let stored_vectors = partition.vectors();
                    if partition.level() == LEAF_LEVEL {
                        let child_keys = partition.child_keys().to_vec();
                        let vectors = self.get_original_vectors(child_keys.as_slice()).await?;
                        materialized_leaf_vectors = Some((child_keys, vectors));
                    }
                    let vectors = materialized_leaf_vectors
                        .as_ref()
                        .map(|(_keys, vectors)| vectors.as_slice())
                        .unwrap_or(stored_vectors);
                    let dims = if vectors.is_empty() {
                        partition.centroid().as_ref().len()
                    } else {
                        vectors[0].as_ref().len()
                    };

                    let mut left_centroid = Vector::zeros(dims);
                    let mut right_centroid = Vector::zeros(dims);

                    self.compute_split_centroids(
                        distance_metric,
                        &partition,
                        vectors,
                        &mut left_centroid,
                        &mut right_centroid,
                        false,
                    );

                    let new_left_metadata = self
                        .create_split_sub_partition(
                            parent_partition_key,
                            partition_key,
                            &metadata,
                            left_partition_key,
                            left_centroid.clone(),
                        )
                        .await?;

                    // If another worker has already written a possibly different left centroid,
                    // uses that instead of the one that was just computed.
                    // NOTE: If underlying slice arrays are the same, then no recomputation is
                    // needed because the centroids were not updated by createSplitSubPartition.
                    if new_left_metadata.centroid.as_ref().data() != left_centroid.as_ref().data() {
                        let mut pinned_left_centroid = new_left_metadata.centroid.clone();
                        self.compute_split_centroids(
                            distance_metric,
                            &partition,
                            vectors,
                            &mut pinned_left_centroid,
                            &mut right_centroid,
                            true,
                        );
                    }

                    let new_right_metadata = self
                        .create_split_sub_partition(
                            parent_partition_key,
                            partition_key,
                            &metadata,
                            right_partition_key,
                            right_centroid.clone(),
                        )
                        .await?;

                    let expected = expected_metadata_for_cas(&metadata);
                    metadata
                        .state_details
                        .make_draining_for_split(left_partition_key, right_partition_key);
                    self.update_metadata(partition_key, &metadata, &expected)
                        .await?;
                    partition.metadata_mut().state_details = metadata.state_details;

                    // Reloads the partition, in case new vectors have been added to it while
                    // creating the target partitions. Now that the partition is in the
                    // DrainingForSplit state, no new vectors can be added to it going forward.
                    match self.get_partition(partition_key).await? {
                        Some(p) => partition = p,
                        None => {
                            return Ok(());
                        }
                    };

                    if !metadata.has_same_timestamp(partition.metadata()) {
                        return Err(FixupError::Aborted(
                            "reloading partition, metadata timestamp changed".to_string(),
                        ));
                    }

                    (new_left_metadata, new_right_metadata)
                } else if metadata.state_details.state != PartitionState::Missing {
                    // If the partition is already in the DrainingForSplit state, then the left and
                    // right metadata must be fetched for subsequent steps.
                    let mut to_get = [
                        PartitionMetadataToGet::new(left_partition_key),
                        PartitionMetadataToGet::new(right_partition_key),
                    ];
                    index
                        .store
                        .try_get_partition_metadata(&mut to_get)
                        .await
                        .map_err(map_store_error)?;
                    let left_metadata = to_get[0].take_metadata();
                    let right_metadata = to_get[1].take_metadata();
                    (left_metadata, right_metadata)
                } else {
                    return Ok(());
                };

            if metadata.state_details.state == PartitionState::DrainingForSplit {
                // Fail-safe: do not clear the source partition unless both split targets are
                // still in the expected "in-progress" state.
                //
                // If a target is missing (or otherwise not `Updating`), copying into it is not
                // possible and clearing the source would permanently drop vectors.
                if left_partition_key == INVALID_KEY
                    || right_partition_key == INVALID_KEY
                    || left_metadata.state_details.state != PartitionState::Updating
                    || right_metadata.state_details.state != PartitionState::Updating
                    || left_metadata.state_details.source != partition_key
                    || right_metadata.state_details.source != partition_key
                    || left_metadata.level != metadata.level
                    || right_metadata.level != metadata.level
                {
                    return Err(FixupError::Aborted(format!(
                        "DrainingForSplit targets are not safe to clear source partition {} \
                     (left={} {:?}, right={} {:?})",
                        partition_key,
                        left_partition_key,
                        left_metadata.state_details,
                        right_partition_key,
                        right_metadata.state_details,
                    )));
                }

                if metadata.level == LEAF_LEVEL {
                    let vectors_to_reuse =
                        materialized_leaf_vectors
                            .take()
                            .and_then(|(keys, vectors)| {
                                (keys.as_slice() == partition.child_keys()).then_some(vectors)
                            });
                    let (left_child_keys, right_child_keys) = self
                        .plan_leaf_split_copy(
                            parent_partition_key,
                            partition_key,
                            &partition,
                            vectors_to_reuse,
                            &left_metadata,
                            &right_metadata,
                        )
                        .await?;

                    self.reassign_from_same_level(
                        partition_key,
                        left_partition_key,
                        right_partition_key,
                        &left_metadata,
                        &right_metadata,
                    )
                    .await?;

                    let left_copied = self
                        .copy_to_partition(
                            partition_key,
                            left_partition_key,
                            &left_child_keys,
                            &left_metadata,
                        )
                        .await?;
                    if left_copied > 0 {
                        info!(
                            "assigned {} vectors from partition {} to left partition {}",
                            left_copied, partition_key, left_partition_key
                        );
                    }

                    let right_copied = self
                        .copy_to_partition(
                            partition_key,
                            right_partition_key,
                            &right_child_keys,
                            &right_metadata,
                        )
                        .await?;
                    if right_copied > 0 {
                        info!(
                            "assigned {} vectors from partition {} to right partition {}",
                            right_copied, partition_key, right_partition_key
                        );
                    }
                } else {
                    let (source_vectors, source_child_keys) =
                        partition.take_interior_vectors_and_child_keys();

                    let (source_vectors, source_child_keys) = self
                        .reassign_to_siblings(
                            parent_partition_key,
                            partition_key,
                            source_vectors,
                            source_child_keys,
                            &left_metadata,
                            &right_metadata,
                        )
                        .await?;

                    self.reassign_from_same_level(
                        partition_key,
                        left_partition_key,
                        right_partition_key,
                        &left_metadata,
                        &right_metadata,
                    )
                    .await?;

                    self.copy_to_split_sub_partitions(
                        partition_key,
                        source_vectors,
                        source_child_keys,
                        left_partition_key,
                        right_partition_key,
                        &left_metadata,
                        &right_metadata,
                    )
                    .await?;
                }

                // The partition data is no longer needed.
                drop(partition);
                self.clear_partition(partition_key, &metadata).await?;

                if parent_partition_key != INVALID_KEY {
                    let expected = expected_metadata_for_cas(&metadata);
                    metadata
                        .state_details
                        .make_deleting_for_split(left_partition_key, right_partition_key);
                    self.update_metadata(partition_key, &metadata, &expected)
                        .await?;
                } else {
                    let expected = expected_metadata_for_cas(&metadata);
                    metadata.level += 1;
                    metadata
                        .state_details
                        .make_adding_level(left_partition_key, right_partition_key);
                    self.update_metadata(partition_key, &metadata, &expected)
                        .await?;
                }
            }

            if metadata.state_details.state == PartitionState::DeletingForSplit {
                if left_metadata.state_details.state == PartitionState::Updating {
                    let expected = expected_metadata_for_cas(&left_metadata);
                    left_metadata.state_details.make_ready();
                    self.update_metadata(left_partition_key, &left_metadata, &expected)
                        .await?;
                }
                if right_metadata.state_details.state == PartitionState::Updating {
                    let expected = expected_metadata_for_cas(&right_metadata);
                    right_metadata.state_details.make_ready();
                    self.update_metadata(right_partition_key, &right_metadata, &expected)
                        .await?;
                }

                // Split targets can grow beyond `max_partition_size` while they are in
                // `Updating` state (via vector reassignment and/or rerouted inserts).
                // Since we intentionally avoid enqueueing size-based splits for
                // non-`Ready` partitions on hot paths, explicitly enqueue follow-up
                // split fixups once targets become `Ready`.
                self.maybe_enqueue_split_fixup_for_ready_partition(
                    parent_partition_key,
                    left_partition_key,
                    &left_metadata,
                )
                .await?;
                self.maybe_enqueue_split_fixup_for_ready_partition(
                    parent_partition_key,
                    right_partition_key,
                    &right_metadata,
                )
                .await?;

                // Removes the splitting partition from its parent. Note that the partition's
                // metadata record is not deleted; instead, it is left behind as a tombstone.
                // This prevents other racing workers from resurrecting the partition as a
                // zombie, which could otherwise happen like this:
                //
                //  1. Partition A begins splitting into partition B and partition C.
                //  2. Multiple workers are racing to create empty partitions B and C.
                //  3. Partition B is marked as Ready and immediately gets split into partitions
                //     D and E.
                //  4. Partition B is deleted from the index.
                //  5. Meanwhile, there's still a worker running step #2, and it re-creates
                //     partition B.
                //
                // The reborn partition is empty and in a zombie Updating state that will
                // never be set to Ready. Even worse, vectors can be inserted into the
                // zombie partition, and then the partition can be re-deleted by another
                // racing worker running step #4, which can cause its vectors to disappear
                // forever.
                self.remove_from_parent_partition(
                    parent_partition_key,
                    partition_key,
                    metadata.level + 1,
                )
                .await?;

                self.fp.record_successful_split_fixup();
            }

            if metadata.state_details.state == PartitionState::AddingLevel {
                self.add_target_partition_to_root(left_partition_key, &metadata, &left_metadata)
                    .await?;
                self.add_target_partition_to_root(right_partition_key, &metadata, &right_metadata)
                    .await?;

                let expected = expected_metadata_for_cas(&metadata);
                metadata.state_details.make_ready();
                self.update_metadata(partition_key, &metadata, &expected)
                    .await?;

                self.fp.record_successful_split_fixup();
            }

            Ok(())
        }
        .await;

        let result = match &res {
            Ok(()) => "success",
            Err(FixupError::Aborted(_)) => "aborted",
            Err(FixupError::RetryableAborted(_)) => "retryable_aborted",
            Err(_) => "error",
        };
        crate::metrics::SPFRESH_SPLIT_FIXUP_DURATION_SECONDS
            .with_label_values(&[result])
            .observe(started_at.elapsed().as_secs_f64());
        res
    }

    /// Checks if vectors in a splitting partition should be reassigned to
    /// siblings.
    ///
    /// If a vector is closer to a sibling centroid than to either split target
    /// centroid, it is moved to the sibling and removed from the source
    /// partition/vectors.
    ///
    /// Returns the remaining source vectors/child keys after reassignment.
    async fn load_sibling_metadatas(
        &mut self,
        parent_partition_key: PartitionKey,
        source_partition_key: PartitionKey,
    ) -> FixupResult<Vec<(PartitionKey, PartitionMetadata)>> {
        if parent_partition_key == INVALID_KEY {
            return Ok(Vec::new());
        }

        let index = self.upgrade_index()?;
        // We only need sibling keys, not centroid vectors. Prefer the
        // storage-level key scan helper to avoid decoding parent values.
        let mut sibling_keys = match index
            .store
            .try_get_partition_child_partition_keys(parent_partition_key)
            .await
        {
            Ok(keys) => keys,
            Err(store_error::Error::PartitionNotFound(_)) => {
                return Err(FixupError::Aborted(
                    "parent partition not found".to_string(),
                ));
            }
            Err(e) => return Err(map_store_error(e)),
        };

        if !sibling_keys.contains(&source_partition_key) {
            return Err(FixupError::Aborted(format!(
                "partition {} is no longer a child of parent partition {}",
                source_partition_key, parent_partition_key
            )));
        }
        sibling_keys.retain(|partition_key| *partition_key != source_partition_key);

        let mut to_get: Vec<_> = sibling_keys
            .iter()
            .copied()
            .map(PartitionMetadataToGet::new)
            .collect();
        if !to_get.is_empty() {
            index
                .store
                .try_get_partition_metadata(&mut to_get)
                .await
                .map_err(map_store_error)?;
        }

        Ok(to_get
            .into_iter()
            .map(|mut entry| (entry.key, entry.take_metadata()))
            .collect())
    }

    async fn reassign_to_siblings(
        &mut self,
        parent_partition_key: PartitionKey,
        source_partition_key: PartitionKey,
        mut source_vectors: Vec<Vector>,
        mut source_child_keys: Vec<ChildKey>,
        left_metadata: &PartitionMetadata,
        right_metadata: &PartitionMetadata,
    ) -> FixupResult<(Vec<Vector>, Vec<ChildKey>)> {
        let index = self.upgrade_index()?;
        let sibling_metadatas = self
            .load_sibling_metadatas(parent_partition_key, source_partition_key)
            .await?;
        if sibling_metadatas.is_empty() {
            return Ok((source_vectors, source_child_keys));
        }

        let sibling_routing = SplitSiblingRoutingCtx::new(
            index.distance_metric(),
            left_metadata.level,
            left_metadata,
            right_metadata,
            &sibling_metadatas,
        );
        if sibling_routing.is_empty() {
            return Ok((source_vectors, source_child_keys));
        }

        let mut moves_by_sibling: HashMap<PartitionKey, Vec<ChildKey>> = HashMap::new();

        let mut i = 0;
        let mut count = 0;
        while i < source_vectors.len() {
            let decision = sibling_routing.decide(source_vectors[i].as_ref());
            if let Some(sibling_partition_key) = decision.sibling_partition_key {
                let child_key_to_move = source_child_keys.swap_remove(i);
                let _vector_to_drop = source_vectors.swap_remove(i);

                moves_by_sibling
                    .entry(sibling_partition_key)
                    .or_default()
                    .push(child_key_to_move);
                count += 1;
            } else {
                i += 1;
            }
        }

        self.copy_moves_to_siblings(source_partition_key, moves_by_sibling, &sibling_routing)
            .await?;

        info!(
            "reassigning {} vectors from splitting partition {} (parent {}) to sibling partitions",
            count, source_partition_key, parent_partition_key
        );
        Ok((source_vectors, source_child_keys))
    }

    async fn plan_leaf_split_copy(
        &mut self,
        parent_partition_key: PartitionKey,
        source_partition_key: PartitionKey,
        source_partition: &Partition,
        materialized_vectors: Option<Vec<Vector>>,
        left_metadata: &PartitionMetadata,
        right_metadata: &PartitionMetadata,
    ) -> FixupResult<(Vec<ChildKey>, Vec<ChildKey>)> {
        let index = self.upgrade_index()?;
        let Some(leaf) = source_partition.leaf_rabitq_partition() else {
            return Err(FixupError::Aborted(format!(
                "expected leaf rabitq partition {}",
                source_partition_key
            )));
        };

        if leaf.len() != source_partition.child_keys().len() {
            return Err(FixupError::Aborted(format!(
                "leaf value/key length mismatch for partition {}: values={}, keys={}",
                source_partition_key,
                leaf.len(),
                source_partition.child_keys().len()
            )));
        }

        let sibling_metadatas = self
            .load_sibling_metadatas(parent_partition_key, source_partition_key)
            .await?;

        let source_level = source_partition.level();
        let sibling_routing = SplitSiblingRoutingCtx::new(
            index.distance_metric(),
            source_level,
            left_metadata,
            right_metadata,
            &sibling_metadatas,
        );

        // Leaf partitions do not keep full vectors resident in memory. For split
        // planning, route using original base-table vectors transformed to the
        // storage/ROT space (exact), then reuse the persisted leaf payload bytes
        // when copying.
        let vectors = match materialized_vectors {
            Some(vectors) if vectors.len() == source_partition.child_keys().len() => vectors,
            Some(_) | None => {
                self.get_original_vectors(source_partition.child_keys())
                    .await?
            }
        };
        if vectors.len() != source_partition.child_keys().len() {
            return Err(FixupError::Aborted(format!(
                "base-table vector count mismatch for partition {}: vectors={}, keys={}",
                source_partition_key,
                vectors.len(),
                source_partition.child_keys().len()
            )));
        }

        let child_keys = source_partition.child_keys().to_vec();
        let mut moved_to_siblings = 0usize;
        let mut moves_by_sibling: HashMap<PartitionKey, Vec<ChildKey>> = HashMap::new();
        let mut left_candidates: Vec<(ChildKey, f64)> = Vec::new();
        let mut right_candidates: Vec<(ChildKey, f64)> = Vec::new();
        left_candidates.reserve(child_keys.len());
        right_candidates.reserve(child_keys.len());

        // Match the non-leaf split heuristic: if a leaf vector is closer to an
        // existing sibling partition than to either split target, copy it to
        // that sibling (by reusing its persisted value bytes) and exclude it
        // from left/right assignment.
        for (vector, child_key) in vectors.iter().zip(child_keys.into_iter()) {
            if !matches!(child_key, ChildKey::VectorKey(_)) {
                return Err(FixupError::Aborted(
                    "unexpected partition child key in leaf partition".to_string(),
                ));
            }

            let decision = sibling_routing.decide(vector.as_ref());
            let left_dist = decision.left_distance;
            let right_dist = decision.right_distance;
            if let Some(sibling_partition_key) = decision.sibling_partition_key {
                moves_by_sibling
                    .entry(sibling_partition_key)
                    .or_default()
                    .push(child_key);
                moved_to_siblings = moved_to_siblings.saturating_add(1);
                continue;
            }

            let choose_left = if left_dist < right_dist {
                true
            } else if right_dist < left_dist {
                false
            } else {
                left_candidates.len() <= right_candidates.len()
            };

            if choose_left {
                let mut move_cost = (right_dist - left_dist).max(0.0);
                if move_cost.is_nan() {
                    move_cost = 0.0;
                }
                left_candidates.push((child_key, move_cost));
            } else {
                let mut move_cost = (left_dist - right_dist).max(0.0);
                if move_cost.is_nan() {
                    move_cost = 0.0;
                }
                right_candidates.push((child_key, move_cost));
            }
        }

        if !moves_by_sibling.is_empty() {
            self.copy_moves_to_siblings(source_partition_key, moves_by_sibling, &sibling_routing)
                .await?;
        }

        if moved_to_siblings > 0 {
            info!(
                "reassigning {} vectors from splitting partition {} (parent {}) to sibling partitions",
                moved_to_siblings, source_partition_key, parent_partition_key
            );
        }

        let min_partition_size = index.options.min_partition_size;
        let total_assigned = left_candidates.len().saturating_add(right_candidates.len());
        if min_partition_size > 0 && total_assigned >= min_partition_size.saturating_mul(2) {
            if left_candidates.len() < min_partition_size {
                let needed = min_partition_size - left_candidates.len();
                right_candidates
                    .sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));
                left_candidates.extend(right_candidates.drain(0..needed));
            } else if right_candidates.len() < min_partition_size {
                let needed = min_partition_size - right_candidates.len();
                left_candidates
                    .sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));
                right_candidates.extend(left_candidates.drain(0..needed));
            }
        }

        let left_child_keys = left_candidates.into_iter().map(|(k, _)| k).collect();
        let right_child_keys = right_candidates.into_iter().map(|(k, _)| k).collect();
        Ok((left_child_keys, right_child_keys))
    }

    async fn copy_moves_to_siblings(
        &mut self,
        source_partition_key: PartitionKey,
        moves_by_sibling: HashMap<PartitionKey, Vec<ChildKey>>,
        sibling_routing: &SplitSiblingRoutingCtx<'_>,
    ) -> FixupResult<()> {
        let mut batched_moves: Vec<_> = moves_by_sibling.into_iter().collect();
        batched_moves.sort_by_key(|(partition_key, _)| *partition_key);
        for (sibling_partition_key, child_keys_to_move) in batched_moves {
            if child_keys_to_move.is_empty() {
                continue;
            }
            let Some(sibling_partition_metadata) =
                sibling_routing.sibling_metadata(sibling_partition_key)
            else {
                return Err(FixupError::Aborted(format!(
                    "sibling metadata missing for partition {}",
                    sibling_partition_key
                )));
            };
            let _ = self
                .copy_to_partition(
                    source_partition_key,
                    sibling_partition_key,
                    &child_keys_to_move,
                    sibling_partition_metadata,
                )
                .await?;
        }
        Ok(())
    }

    /// Searches same-level partitions for vectors that should move to the split
    /// targets.
    ///
    /// If a vector is closer to a target centroid than to its current partition
    /// centroid, it is moved into the target partition.
    async fn reassign_from_same_level(
        &mut self,
        source_partition_key: PartitionKey,
        left_partition_key: PartitionKey,
        right_partition_key: PartitionKey,
        left_metadata: &PartitionMetadata,
        right_metadata: &PartitionMetadata,
    ) -> FixupResult<()> {
        if source_partition_key == ROOT_KEY {
            return Ok(());
        }

        let index = self.upgrade_index()?;
        let max_results = index.options.max_partition_size / 2;
        if max_results == 0 {
            return Ok(());
        }

        self.reassign_from_same_level_target(
            source_partition_key,
            left_partition_key,
            right_partition_key,
            left_partition_key,
            left_metadata,
            max_results,
        )
        .await?;

        self.reassign_from_same_level_target(
            source_partition_key,
            left_partition_key,
            right_partition_key,
            right_partition_key,
            right_metadata,
            max_results,
        )
        .await?;

        Ok(())
    }

    /// Runs a same-level reassignment search for a single target partition.
    async fn reassign_from_same_level_target(
        &mut self,
        source_partition_key: PartitionKey,
        left_partition_key: PartitionKey,
        right_partition_key: PartitionKey,
        target_partition_key: PartitionKey,
        target_metadata: &PartitionMetadata,
        max_results: usize,
    ) -> FixupResult<()> {
        if !target_metadata.state_details.state.allow_add() {
            return Ok(());
        }

        let index = self.upgrade_index()?;
        let distance_metric = index.distance_metric();
        let target_level = target_metadata.level;
        let target_centroid = target_metadata.centroid.clone();
        let base_beam_size = index.options.base_beam_size.saturating_mul(2).max(1);
        let excluded = vec![
            source_partition_key,
            left_partition_key,
            right_partition_key,
        ];

        let results = index
            .kv_store
            .run_transaction_typed({
                let index = index.clone();
                move |txn| {
                    Box::pin(async move {
                        let mut ctx = Context::new(txn, distance_metric, target_level);
                        ctx.options = SearchOptions {
                            base_beam_size,
                            allow_fixups: false,
                        };
                        ctx.query
                            .init_centroid(distance_metric, target_centroid.as_ref());

                        let mut search_set = SearchSet::new();
                        search_set.max_results = max_results;
                        search_set.include_vectors = false;
                        search_set.include_centroid_distances = true;
                        search_set.excluded_partitions = excluded;

                        index.search_helper(&mut ctx, &mut search_set).await?;
                        let mut results = search_set.pop_results();
                        results.retain(|result| result.query_distance < result.centroid_distance);
                        Ok(results)
                    })
                }
            })
            .await
            .map_err(map_store_error)?;
        let mut moves_by_source: HashMap<PartitionKey, Vec<ChildKey>> = HashMap::new();
        for result in results {
            let crate::search_set::SearchResult {
                parent_partition_key,
                child_key,
                ..
            } = result;
            let child_keys = moves_by_source.entry(parent_partition_key).or_default();
            child_keys.push(child_key);
        }

        if moves_by_source.is_empty() {
            return Ok(());
        }

        let mut source_moves: Vec<(PartitionKey, Vec<ChildKey>)> =
            moves_by_source.into_iter().collect();
        source_moves.sort_by_key(|(partition_key, _)| *partition_key);

        let move_batches: Vec<_> = source_moves
            .iter()
            .map(|(source_partition_key, child_keys)| MoveSourceBatch {
                source_partition_key: *source_partition_key,
                child_keys,
            })
            .collect();

        let moved = index
            .store
            .try_move_vectors_multi_source(target_partition_key, &move_batches, target_metadata)
            .await;
        match moved {
            Ok(moved) => {
                if self.single_step && moved > 0 {
                    return Err(FixupError::Aborted(
                        "moving vector in single-step mode".to_string(),
                    ));
                }
            }
            Err(store_error::Error::ConditionFailed(_))
            | Err(store_error::Error::PartitionNotFound(_)) => {
                // Another worker has updated the target partition's state, so
                // stop trying to assign vectors to it.
                return Ok(());
            }
            Err(e) => return Err(map_store_error(e)),
        }

        Ok(())
    }

    /// Copies vectors from the source partition into the left/right split
    /// targets.
    async fn copy_to_split_sub_partitions(
        &self,
        partition_key: PartitionKey,
        vectors: Vec<Vector>,
        child_keys: Vec<ChildKey>,
        left_partition_key: PartitionKey,
        right_partition_key: PartitionKey,
        left_metadata: &PartitionMetadata,
        right_metadata: &PartitionMetadata,
    ) -> FixupResult<()> {
        debug_assert_eq!(
            vectors.len(),
            child_keys.len(),
            "split source vectors/keys length mismatch"
        );
        let distance_metric = self.upgrade_index()?.distance_metric();
        let mut assignments = vec![false; vectors.len()];

        let left_count = BalancedKmeans::assign_partitions_with_metric(
            distance_metric,
            &vectors,
            left_metadata.centroid.as_ref(),
            right_metadata.centroid.as_ref(),
            &mut assignments,
        );

        let right_count = vectors.len() - left_count;
        let mut left_child_keys = Vec::with_capacity(left_count);
        let mut right_child_keys = Vec::with_capacity(right_count);

        for (child_key, is_right) in child_keys.into_iter().zip(assignments.into_iter()) {
            if !is_right {
                left_child_keys.push(child_key);
            } else {
                right_child_keys.push(child_key);
            }
        }

        let left_copied = self
            .copy_to_partition(
                partition_key,
                left_partition_key,
                &left_child_keys,
                left_metadata,
            )
            .await?;

        if left_copied > 0 {
            info!(
                "assigned {} vectors from partition {} to left partition {}",
                left_copied, partition_key, left_partition_key
            );
        }

        let right_copied = self
            .copy_to_partition(
                partition_key,
                right_partition_key,
                &right_child_keys,
                right_metadata,
            )
            .await?;

        if right_copied > 0 {
            info!(
                "assigned {} vectors from partition {} to right partition {}",
                right_copied, partition_key, right_partition_key
            );
        }

        Ok(())
    }

    /// Clears all vectors from a draining partition.
    async fn clear_partition(
        &self,
        partition_key: PartitionKey,
        metadata: &PartitionMetadata,
    ) -> FixupResult<()> {
        let index = self.upgrade_index()?;
        if metadata.state_details.state.allow_add() {
            return Err(FixupError::Aborted(format!(
                "cannot clear partition {} in state {}",
                partition_key, metadata.state_details
            )));
        }
        let count = index
            .store
            .try_clear_partition(partition_key, metadata)
            .await
            .map_err(map_store_error)?;
        if count > 0 {
            info!(
                "cleared {} vectors from partition {} (state={})",
                count, partition_key, metadata.state_details
            );
            if self.single_step {
                return Err(FixupError::Aborted(
                    "clearing partition in single-step mode".to_string(),
                ));
            }
        }
        Ok(())
    }

    /// Adds a split target partition to the root
    /// (root-only `AddingLevel` path).
    async fn add_target_partition_to_root(
        &mut self,
        partition_key: PartitionKey,
        root_metadata: &PartitionMetadata,
        metadata: &PartitionMetadata,
    ) -> FixupResult<()> {
        if metadata.state_details.state != PartitionState::Updating {
            self.maybe_enqueue_split_fixup_for_ready_partition(ROOT_KEY, partition_key, metadata)
                .await?;
            return Ok(());
        }

        let mut metadata = metadata.clone();
        self.add_to_parent_partition(ROOT_KEY, root_metadata, &metadata.centroid, partition_key)
            .await?;

        let expected = expected_metadata_for_cas(&metadata);
        metadata.state_details.make_ready();
        self.update_metadata(partition_key, &metadata, &expected)
            .await?;

        self.maybe_enqueue_split_fixup_for_ready_partition(ROOT_KEY, partition_key, &metadata)
            .await?;

        Ok(())
    }

    /// Removes a drained/deleted partition from its parent partition.
    async fn remove_from_parent_partition(
        &mut self,
        parent_partition_key: PartitionKey,
        partition_key: PartitionKey,
        parent_level: Level,
    ) -> FixupResult<()> {
        let index = self.upgrade_index()?;
        let parent_metadata = self.get_partition_metadata(parent_partition_key).await?;

        if parent_metadata.state_details.state == PartitionState::Missing {
            return Err(FixupError::Aborted(format!(
                "skipping remove from missing parent partition {}",
                parent_partition_key,
            )));
        }

        if parent_metadata.level != parent_level {
            // Root is allowed to change its level (AddingLevel path) while other
            // splits are in progress. In that case, a partition that was
            // previously a direct child of root can be re-parented under one of
            // root's new children at the expected parent level.
            //
            // Keep the removal step best-effort and idempotent: attempt to
            // remove the child reference from root (in case it still exists),
            // and also from any root children at the expected level.
            if parent_partition_key == ROOT_KEY {
                warn!(
                    "root level changed while removing partition {}; attempting re-parented removal (root_state={}, root_level={}, expected_parent_level={})",
                    partition_key,
                    parent_metadata.state_details,
                    parent_metadata.level,
                    parent_level,
                );
                self.remove_from_reparented_root(parent_level, partition_key, &parent_metadata)
                    .await?;
                return Ok(());
            }

            return Err(FixupError::Aborted(format!(
                "skipping remove from parent partition {} (state={}, level={}, expected_level={})",
                parent_partition_key,
                parent_metadata.state_details,
                parent_metadata.level,
                parent_level,
            )));
        }

        let removed = index
            .store
            .try_remove_from_partition(
                parent_partition_key,
                &[ChildKey::PartitionKey(partition_key)],
                &parent_metadata,
            )
            .await
            .map_err(map_store_error)?;

        if removed {
            info!(
                "removed partition {} from parent {} (state={})",
                partition_key, parent_partition_key, parent_metadata.state_details
            );
            if self.single_step {
                return Err(FixupError::Aborted(
                    "removing from parent partition in single-step mode".to_string(),
                ));
            }
        }

        Ok(())
    }

    async fn remove_from_reparented_root(
        &mut self,
        expected_parent_level: Level,
        partition_key: PartitionKey,
        root_metadata: &PartitionMetadata,
    ) -> FixupResult<()> {
        let index = self.upgrade_index()?;
        let child_to_remove = [ChildKey::PartitionKey(partition_key)];
        let mut removed_any = match index
            .store
            .try_remove_from_partition(ROOT_KEY, &child_to_remove, root_metadata)
            .await
        {
            Ok(removed) => removed,
            Err(store_error::Error::ConditionFailed(reason)) => {
                debug!(
                    "skipping root removal for partition {} due to concurrent root update: {}",
                    partition_key, reason
                );
                false
            }
            Err(store_error::Error::PartitionNotFound(_)) => false,
            Err(e) => return Err(map_store_error(e)),
        };
        if removed_any {
            info!(
                "removed partition {} from root {} (state={})",
                partition_key, ROOT_KEY, root_metadata.state_details
            );
        }

        // Prefer explicit root split targets when available (root can be empty
        // during AddingLevel/DrainingForSplit). For Ready root, targets are
        // cleared, so fall back to scanning the current root partition payload.
        let mut candidates = Vec::new();
        if root_metadata.state_details.target1 != INVALID_KEY
            || root_metadata.state_details.target2 != INVALID_KEY
        {
            candidates.reserve(2);
            if root_metadata.state_details.target1 != INVALID_KEY
                && root_metadata.state_details.target1 != partition_key
            {
                candidates.push(root_metadata.state_details.target1);
            }
            if root_metadata.state_details.target2 != INVALID_KEY
                && root_metadata.state_details.target2 != partition_key
            {
                candidates.push(root_metadata.state_details.target2);
            }
        } else if let Some(root_partition) = self.get_partition(ROOT_KEY).await? {
            candidates.reserve(root_partition.child_keys().len());
            for child in root_partition.child_keys() {
                if let ChildKey::PartitionKey(pk) = child {
                    if *pk != partition_key {
                        candidates.push(*pk);
                    }
                }
            }
        }

        if !candidates.is_empty() {
            let mut to_get: Vec<PartitionMetadataToGet> = candidates
                .into_iter()
                .map(PartitionMetadataToGet::new)
                .collect();
            index
                .store
                .try_get_partition_metadata(&mut to_get)
                .await
                .map_err(map_store_error)?;

            for item in to_get.iter() {
                let candidate = item.key;
                let parent_metadata = item.get_metadata_ref();
                if parent_metadata.state_details.state == PartitionState::Missing
                    || parent_metadata.level != expected_parent_level
                {
                    continue;
                }

                let removed = match index
                    .store
                    .try_remove_from_partition(candidate, &child_to_remove, parent_metadata)
                    .await
                {
                    Ok(removed) => removed,
                    Err(store_error::Error::ConditionFailed(reason)) => {
                        debug!(
                            "skipping removal for partition {} from candidate parent {} due to concurrent update: {}",
                            partition_key, candidate, reason
                        );
                        continue;
                    }
                    Err(store_error::Error::PartitionNotFound(_)) => continue,
                    Err(e) => return Err(map_store_error(e)),
                };
                if removed {
                    info!(
                        "removed partition {} from re-parented parent {} (level={}, state={})",
                        partition_key,
                        candidate,
                        parent_metadata.level,
                        parent_metadata.state_details,
                    );
                    removed_any = true;
                }
            }
        }

        if removed_any && self.single_step {
            return Err(FixupError::Aborted(
                "removing from re-parented root children in single-step mode".to_string(),
            ));
        }
        Ok(())
    }

    /// Updates partition metadata using a compare-and-swap against `expected`.
    async fn update_metadata(
        &self,
        partition_key: PartitionKey,
        metadata: &PartitionMetadata,
        expected: &PartitionMetadata,
    ) -> FixupResult<()> {
        let index = self.upgrade_index()?;
        match index
            .store
            .try_update_partition_metadata(partition_key, metadata, expected)
            .await
        {
            Ok(()) => {}
            Err(store_error::Error::ConditionFailed(reason)) => {
                return Err(FixupError::RetryableAborted(reason));
            }
            Err(e) => return Err(map_store_error(e)),
        }

        debug!(
            "updated partition {} from {} to {}",
            partition_key, expected.state_details, metadata.state_details
        );
        if self.single_step {
            return Err(FixupError::Aborted(
                "updating metadata in single-step mode".to_string(),
            ));
        }
        Ok(())
    }

    /// Computes left/right split centroids for the given source partition
    /// vectors.
    ///
    /// If `pin_left_centroid` is true, the left centroid is treated as fixed
    /// and only the right centroid is recomputed.
    fn compute_split_centroids(
        &mut self,
        distance_metric: DistanceMetric,
        source_partition: &Partition,
        vectors: &[Vector],
        left_centroid: &mut Vector,
        right_centroid: &mut Vector,
        pin_left_centroid: bool,
    ) {
        if vectors.is_empty() {
            if !pin_left_centroid {
                left_centroid.copy_from_slice(source_partition.centroid().as_ref().data());
            }
            right_centroid.copy_from_slice(source_partition.centroid().as_ref().data());
            return;
        }
        if vectors.len() == 1 {
            if !pin_left_centroid {
                left_centroid.copy_from_slice(vectors[0].as_ref().data());
            }
            right_centroid.copy_from_slice(vectors[0].as_ref().data());
            return;
        }

        let mut kmeans = BalancedKmeans {
            max_iterations: 0, // default
            rng: self.rng.clone(),
            distance_metric,
        };
        kmeans.compute_centroids(vectors, left_centroid, right_centroid, pin_left_centroid);
        self.rng = kmeans.rng;
    }

    /// Creates a target split sub-partition in `Updating` state.
    async fn create_split_sub_partition(
        &mut self,
        parent_partition_key: PartitionKey,
        source_partition_key: PartitionKey,
        source_metadata: &PartitionMetadata,
        partition_key: PartitionKey,
        centroid: Vector,
    ) -> FixupResult<PartitionMetadata> {
        let index = self.upgrade_index()?;
        let mut target_metadata =
            PartitionMetadata::new_ready(source_metadata.level, centroid.clone());
        target_metadata
            .state_details
            .make_updating(source_partition_key);

        match index
            .store
            .try_create_empty_partition(partition_key, &target_metadata)
            .await
        {
            Ok(()) => {
                info!(
                    "created split target partition {} (source={}, parent={})",
                    partition_key, source_partition_key, parent_partition_key
                );
                if self.single_step {
                    return Err(FixupError::Aborted(
                        "creating split sub-partition in single-step mode".to_string(),
                    ));
                }
            }
            // ConditionFailedError: This can happen when another worker has updated the
            //     partition's metadata. This returns the most up-to-date metadata for the
            //     partition.
            Err(store_error::Error::ConditionFailed(_)) => {
                target_metadata = self.get_partition_metadata(partition_key).await?;
            }
            Err(e) => return Err(FixupError::StoreError(e)),
        }

        if target_metadata.state_details.state == PartitionState::Updating
            && parent_partition_key != INVALID_KEY
        {
            let parent_metadata = self.get_partition_metadata(parent_partition_key).await?;
            let parent_level = source_metadata.level + 1;
            if parent_metadata.state_details.state != PartitionState::Ready
                || parent_metadata.level != parent_level
            {
                // Only parent partitions in the Ready state at the expected level (level can
                // change after split/merge) allow children to be added.
                return Err(FixupError::Aborted(format!(
                    "skipping add to parent partition {} (state={}, level={}, expected_level={})",
                    parent_partition_key,
                    parent_metadata.state_details,
                    parent_metadata.level,
                    parent_level,
                )));
            }

            self.add_to_parent_partition(
                parent_partition_key,
                &parent_metadata,
                &centroid,
                partition_key,
            )
            .await?;
        }

        Ok(target_metadata)
    }

    /// Fetches partition metadata within the fixup worker's transactional
    /// context.
    async fn get_partition_metadata(
        &self,
        partition_key: PartitionKey,
    ) -> FixupResult<PartitionMetadata> {
        let index = self.upgrade_index()?;
        let mut to_get = [PartitionMetadataToGet::new(partition_key)];
        index
            .store
            .try_get_partition_metadata(&mut to_get)
            .await
            .map_err(map_store_error)?;
        Ok(to_get[0].take_metadata())
    }

    /// Adds a child partition reference (centroid + key) to a parent partition.
    async fn add_to_parent_partition(
        &mut self,
        parent_partition_key: PartitionKey,
        parent_metadata: &PartitionMetadata,
        centroid: &Vector,
        partition_key: PartitionKey,
    ) -> FixupResult<()> {
        let mut centroid_to_add = centroid.clone();
        // Store routing centroids as unit vectors for spherical metrics.
        match self.upgrade_index()?.distance_metric() {
            DistanceMetric::Cosine | DistanceMetric::InnerProduct => {
                normalize_in_place(centroid_to_add.as_mut_slice());
            }
            DistanceMetric::L2Squared => {}
        }
        let child_key = vec![ChildKey::PartitionKey(partition_key)];
        let added = self
            .add_to_partition(
                parent_partition_key,
                &[centroid_to_add],
                &child_key,
                parent_metadata,
            )
            .await?;

        if added {
            info!(
                "added centroid for partition {} to parent partition {} (level={}, state={})",
                partition_key,
                parent_partition_key,
                parent_metadata.level,
                parent_metadata.state_details
            );
        }
        Ok(())
    }

    /// Copies vectors from `source_partition_key` into `target_partition_key`
    /// by reusing source encoded value bytes.
    async fn copy_to_partition(
        &self,
        source_partition_key: PartitionKey,
        target_partition_key: PartitionKey,
        child_keys: &[ChildKey],
        expected: &PartitionMetadata,
    ) -> FixupResult<usize> {
        let index = self.upgrade_index()?;
        if !expected.state_details.state.allow_add() {
            return Err(FixupError::Aborted(format!(
                "cannot copy to partition {} in state {}",
                target_partition_key, expected.state_details
            )));
        }
        let mut expected = expected_metadata_for_cas(expected);
        let mut refreshed = false;
        let copied = loop {
            let res = index
                .store
                .try_copy_vectors_by_child_keys(
                    source_partition_key,
                    target_partition_key,
                    child_keys,
                    &expected,
                )
                .await;
            match res {
                Ok(copied) => break copied,
                Err(err) if !refreshed => {
                    // Split copy is idempotent per child key, so if the target
                    // stayed on the same level and still allows adds, we can
                    // safely refresh the CAS state once instead of aborting on
                    // harmless state drift like `Updating -> Ready`.
                    if let Some(next_expected) = refreshed_copy_target_metadata(
                        source_partition_key,
                        target_partition_key,
                        &expected,
                        &err,
                    ) {
                        expected = next_expected;
                        refreshed = true;
                        continue;
                    }
                    return Err(map_store_error(err));
                }
                Err(err) => return Err(map_store_error(err)),
            }
        };

        if self.single_step && copied > 0 {
            info!(
                "copied {} vectors from partition {} to partition {} (state={})",
                copied, source_partition_key, target_partition_key, expected.state_details
            );
            return Err(FixupError::Aborted(
                "copying to partition in single-step mode".to_string(),
            ));
        }
        Ok(copied)
    }

    /// Adds vectors to a partition, validating input lengths and partition
    /// state.
    async fn add_to_partition(
        &self,
        partition_key: PartitionKey,
        vectors: &[Vector],
        child_keys: &[ChildKey],
        expected: &PartitionMetadata,
    ) -> FixupResult<bool> {
        let index = self.upgrade_index()?;
        if vectors.len() != child_keys.len() {
            return Err(FixupError::Aborted(
                "vector/key length mismatch when adding to partition".to_string(),
            ));
        }
        if !expected.state_details.state.allow_add() {
            return Err(FixupError::Aborted(format!(
                "cannot add to partition {} in state {}",
                partition_key, expected.state_details
            )));
        }
        let added = index
            .store
            .try_add_to_partition(partition_key, vectors, child_keys, expected)
            .await
            .map_err(map_store_error)?;

        if self.single_step && added {
            info!(
                "added {} vectors to partition {} (state={})",
                vectors.len(),
                partition_key,
                expected.state_details
            );
            return Err(FixupError::Aborted(
                "adding to partition in single-step mode".to_string(),
            ));
        }
        Ok(added)
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use bytes::Bytes;
    use prometheus::gather;
    use tokio::time::sleep;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::{
        fixup::processor::FixupProcessor,
        index::{Context, Index, IndexOptions, SearchOptions},
        kvstore::KvStore,
        partition::ROOT_KEY,
        partition_meta::{LEAF_LEVEL, SECOND_LEVEL},
        store::Store,
        test_util::{
            new_mock_store_arc, put_base_table_vector_row,
            put_base_table_vector_rows_for_partition, search_set_with_limit,
        },
    };

    struct TestContext {
        index: Arc<Index>,
        worker: FixupWorker,
        store: Arc<KvStore>,
    }

    async fn setup_test_context(deterministic: bool) -> TestContext {
        let shutdown = CancellationToken::new();
        let mut options = IndexOptions::new_deterministic(deterministic, 1);
        options.max_partition_size = 10;
        options.min_partition_size = 5;
        options.stalled_op_timeout = Duration::from_millis(5);

        let store = new_mock_store_arc(1).await;
        // Create root partition
        let root_meta = PartitionMetadata::new_ready(LEAF_LEVEL, Vector::copy_from_f32(&[0.0]));
        store
            .try_create_empty_partition(ROOT_KEY, &root_meta)
            .await
            .unwrap();

        let index = Index::new(store.clone(), 1, DistanceMetric::L2Squared, 0, options, 1)
            .await
            .unwrap();
        const SEED: u64 = 42;
        let fp = Arc::new(FixupProcessor::new(
            shutdown,
            Arc::downgrade(&index),
            SEED,
            deterministic,
            index.options.max_fixups,
        ));
        let worker = FixupWorker::new(fp).expect("index should still be alive");
        TestContext {
            index,
            worker,
            store,
        }
    }

    async fn create_and_fill_partition(
        store: &Arc<KvStore>,
        level: Level,
        centroid: Vec<f32>,
        num_vectors: usize,
    ) -> (PartitionKey, PartitionMetadata) {
        let p_key = store.make_partition_key().await.unwrap();
        let metadata = PartitionMetadata::new_ready(level, Vector::copy_from_f32(&centroid));
        store
            .try_create_empty_partition(p_key, &metadata)
            .await
            .unwrap();

        if num_vectors > 0 {
            let mut vectors = Vec::with_capacity(num_vectors);
            let mut child_keys = Vec::with_capacity(num_vectors);
            for i in 0..num_vectors {
                // Create vectors somewhat close to the centroid
                let vec_data: Vec<f32> = centroid.iter().map(|&x| x + (i as f32) * 0.1).collect();
                vectors.push(Vector::copy_from_f32(&vec_data));
                child_keys.push(ChildKey::VectorKey(Bytes::from(vec![
                    (p_key % 255) as u8,
                    i as u8,
                ])));
            }
            put_base_table_vector_rows_for_partition(
                store.as_ref(),
                1,
                vectors.as_slice(),
                child_keys.as_slice(),
            )
            .await
            .unwrap();
            store
                .try_add_to_partition(p_key, &vectors, &child_keys, &metadata)
                .await
                .unwrap();
        }

        (p_key, metadata)
    }

    fn split_duration_sample_count(result: &str) -> u64 {
        gather()
            .into_iter()
            .find(|family| family.get_name() == "tikv_spfresh_split_fixup_duration_seconds")
            .and_then(|family| {
                family
                    .get_metric()
                    .iter()
                    .find(|metric| {
                        metric.get_label().iter().any(|label| {
                            label.get_name() == "result" && label.get_value() == result
                        })
                    })
                    .map(|metric| metric.get_histogram().get_sample_count())
            })
            .unwrap_or(0)
    }

    async fn upgrade_root_to_second_level(store: &Arc<KvStore>) {
        let root_partition = store.try_get_partition(ROOT_KEY).await.unwrap();
        let mut new_root_meta = root_partition.metadata().clone();
        new_root_meta.level = SECOND_LEVEL;
        store
            .try_update_partition_metadata(ROOT_KEY, &new_root_meta, root_partition.metadata())
            .await
            .unwrap();
    }

    async fn insert_vector(store: &Arc<KvStore>, index: &Arc<Index>, vec: f32, key: Bytes) {
        put_base_table_vector_row(store.as_ref(), 1, key.as_ref(), &[vec])
            .await
            .unwrap();
        store
            .run_transaction_typed({
                let index = index.clone();
                move |txn| {
                    Box::pin(async move {
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
                        index
                            .insert(&mut ctx, crate::VectorRef::from_f32(&[vec]), key)
                            .await?;
                        Ok(())
                    })
                }
            })
            .await
            .unwrap();
    }

    fn partition_contains_key(partition: &Partition, key: &[u8]) -> bool {
        partition
            .child_keys()
            .iter()
            .any(|k| k.key_bytes() == Some(key))
    }

    async fn step_split_until_state(
        worker: &mut FixupWorker,
        store: &Arc<KvStore>,
        parent_partition_key: PartitionKey,
        partition_key: PartitionKey,
        desired: PartitionState,
    ) {
        let stalled_op_timeout = worker
            .upgrade_index()
            .expect("index should still be alive")
            .options
            .stalled_op_timeout;
        for _ in 0..64 {
            let partition = store.try_get_partition(partition_key).await.unwrap();
            if partition.metadata().state_details.state == desired {
                return;
            }
            sleep(stalled_op_timeout).await;
            let _ = worker
                .do_split_partition(parent_partition_key, partition_key)
                .await;
        }
        panic!("split did not reach state {:?} in time", desired);
    }

    async fn search_all_keys(
        store: &Arc<KvStore>,
        index: &Arc<Index>,
        query: f32,
    ) -> std::collections::HashSet<Vec<u8>> {
        store
            .run_transaction_typed({
                let index = index.clone();
                move |txn| {
                    Box::pin(async move {
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
                        let mut search_set = search_set_with_limit(1024);
                        index
                            .search(
                                &mut ctx,
                                crate::VectorRef::from_f32(&[query]),
                                &mut search_set,
                                SearchOptions::new(64),
                            )
                            .await?;
                        let results = search_set.pop_results();
                        Ok(results
                            .into_iter()
                            .filter_map(|r| r.child_key.key_bytes().map(|b| b.to_vec()))
                            .collect::<std::collections::HashSet<_>>())
                    })
                }
            })
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn test_compute_split_centroids_advances_worker_rng() {
        use rand::RngCore;

        let mut ctx = setup_test_context(false).await;

        let (source_partition_key, _) =
            create_and_fill_partition(&ctx.store, LEAF_LEVEL, vec![0.0], 4).await;
        let source_partition = ctx
            .store
            .try_get_partition(source_partition_key)
            .await
            .unwrap();
        let distance_metric = ctx.index.distance_metric();
        let materialized_vectors = ctx
            .worker
            .get_original_vectors(source_partition.child_keys())
            .await
            .unwrap();
        let vectors = materialized_vectors.as_slice();
        let dims = vectors[0].len();

        let rng_start = ctx.worker.rng.clone();
        let mut expected_left = Vector::zeros(dims);
        let mut expected_right = Vector::zeros(dims);
        let mut expected_kmeans = BalancedKmeans {
            max_iterations: 0,
            rng: rng_start,
            distance_metric,
        };
        expected_kmeans.compute_centroids(vectors, &mut expected_left, &mut expected_right, false);

        let mut expected_rng_stream = expected_kmeans.rng.clone();

        let mut actual_left = Vector::zeros(dims);
        let mut actual_right = Vector::zeros(dims);
        ctx.worker.compute_split_centroids(
            distance_metric,
            &source_partition,
            vectors,
            &mut actual_left,
            &mut actual_right,
            false,
        );

        assert_eq!(actual_left.as_ref().data(), expected_left.as_ref().data());
        assert_eq!(actual_right.as_ref().data(), expected_right.as_ref().data());

        let mut actual_rng_stream = ctx.worker.rng.clone();
        for _ in 0..8 {
            assert_eq!(actual_rng_stream.next_u64(), expected_rng_stream.next_u64());
        }
    }

    #[tokio::test]
    async fn test_split_root_partition() {
        let mut ctx = setup_test_context(false).await;

        let num_vectors = 12;
        let root_partition = ctx.index.store.try_get_partition(ROOT_KEY).await.unwrap();
        let mut vectors = Vec::with_capacity(num_vectors);
        let mut child_keys = Vec::with_capacity(num_vectors);
        for i in 0..num_vectors {
            vectors.push(Vector::copy_from_f32(&[i as f32]));
            child_keys.push(ChildKey::VectorKey(Bytes::from(vec![i as u8])));
        }
        put_base_table_vector_rows_for_partition(
            ctx.store.as_ref(),
            1,
            vectors.as_slice(),
            child_keys.as_slice(),
        )
        .await
        .unwrap();
        ctx.index
            .store
            .try_add_to_partition(ROOT_KEY, &vectors, &child_keys, root_partition.metadata())
            .await
            .unwrap();

        // Split the root
        let res = ctx.worker.do_split_partition(INVALID_KEY, ROOT_KEY).await;
        assert!(res.is_ok(), "split failed: {:?}", res);

        // Verify root partition
        let root_partition = ctx.index.store.try_get_partition(ROOT_KEY).await.unwrap();
        assert_eq!(root_partition.level(), SECOND_LEVEL);
        assert_eq!(
            root_partition.metadata().state_details.state,
            PartitionState::Ready
        );
        assert_eq!(root_partition.count(), 2); // Should have two child partitions

        let children = root_partition.child_keys();
        let left_key = match children[0] {
            ChildKey::PartitionKey(k) => k,
            _ => panic!("Expected partition key"),
        };
        let right_key = match children[1] {
            ChildKey::PartitionKey(k) => k,
            _ => panic!("Expected partition key"),
        };

        // Verify child partitions
        let left_partition = ctx.index.store.try_get_partition(left_key).await.unwrap();
        let right_partition = ctx.index.store.try_get_partition(right_key).await.unwrap();

        assert_eq!(left_partition.level(), LEAF_LEVEL);
        assert_eq!(
            left_partition.metadata().state_details.state,
            PartitionState::Ready
        );
        assert_eq!(right_partition.level(), LEAF_LEVEL);
        assert_eq!(
            right_partition.metadata().state_details.state,
            PartitionState::Ready
        );

        let total_vectors = left_partition.count() + right_partition.count();
        assert_eq!(total_vectors, num_vectors);

        // Ensure all original vectors are in one of the new partitions
        let mut all_new_child_keys = std::collections::HashSet::new();
        for k in left_partition.child_keys() {
            all_new_child_keys.insert(k.as_bytes());
        }
        for k in right_partition.child_keys() {
            all_new_child_keys.insert(k.as_bytes());
        }

        for k in child_keys {
            assert!(all_new_child_keys.contains(&k.as_bytes()));
        }
    }

    #[tokio::test]
    async fn test_split_non_root_partition() {
        let mut ctx = setup_test_context(false).await;

        // Upgrade Root to SECOND_LEVEL so it can be a parent
        let root_partition = ctx.index.store.try_get_partition(ROOT_KEY).await.unwrap();
        let mut new_root_meta = root_partition.metadata().clone();
        new_root_meta.level = SECOND_LEVEL;
        ctx.index
            .store
            .try_update_partition_metadata(ROOT_KEY, &new_root_meta, root_partition.metadata())
            .await
            .unwrap();
        let root_partition = ctx.index.store.try_get_partition(ROOT_KEY).await.unwrap();

        // Create a child partition under root
        let (child_key, _child_meta) =
            create_and_fill_partition(&ctx.store, LEAF_LEVEL, vec![10.0], 12).await;

        // Add child to root
        ctx.index
            .store
            .try_add_to_partition(
                ROOT_KEY,
                &[Vector::copy_from_f32(&[10.0])],
                &[ChildKey::PartitionKey(child_key)],
                root_partition.metadata(),
            )
            .await
            .unwrap();

        // Split the child
        let res = ctx.worker.do_split_partition(ROOT_KEY, child_key).await;
        assert!(res.is_ok(), "split failed: {:?}", res);

        // Verify child partition is removed from root
        let root_partition = ctx.index.store.try_get_partition(ROOT_KEY).await.unwrap();
        let root_children = root_partition.child_keys();

        assert_eq!(root_partition.count(), 2);
        for k in root_children {
            if let ChildKey::PartitionKey(pk) = k {
                assert_ne!(*pk, child_key);
            }
        }

        let child_partition = ctx.index.store.try_get_partition(child_key).await.unwrap();
        assert_eq!(child_partition.count(), 0);
        assert_eq!(
            child_partition.metadata().state_details.state,
            PartitionState::DeletingForSplit
        );
    }

    #[tokio::test]
    async fn test_split_non_leaf_partition_redistributes_child_partitions() {
        let mut ctx = setup_test_context(false).await;

        let root_partition = ctx.index.store.try_get_partition(ROOT_KEY).await.unwrap();
        let mut new_root_meta = root_partition.metadata().clone();
        let root_level = SECOND_LEVEL + 1;
        new_root_meta.level = root_level;
        ctx.index
            .store
            .try_update_partition_metadata(ROOT_KEY, &new_root_meta, root_partition.metadata())
            .await
            .unwrap();
        let root_partition = ctx.index.store.try_get_partition(ROOT_KEY).await.unwrap();

        let interior_key = ctx.store.make_partition_key().await.unwrap();
        let interior_meta =
            PartitionMetadata::new_ready(SECOND_LEVEL, Vector::copy_from_f32(&[10.0]));
        ctx.store
            .try_create_empty_partition(interior_key, &interior_meta)
            .await
            .unwrap();

        let mut interior_vectors = Vec::new();
        let mut interior_child_keys = Vec::new();
        let mut expected_leaf_keys = std::collections::HashSet::new();

        for i in 0..8 {
            let centroid = 8.0_f32 + (i as f32) * 0.5;
            let (leaf_key, leaf_meta) =
                create_and_fill_partition(&ctx.store, LEAF_LEVEL, vec![centroid], 1).await;
            expected_leaf_keys.insert(leaf_key);
            interior_vectors.push(leaf_meta.centroid.clone());
            interior_child_keys.push(ChildKey::PartitionKey(leaf_key));
        }

        ctx.index
            .store
            .try_add_to_partition(
                interior_key,
                &interior_vectors,
                &interior_child_keys,
                &interior_meta,
            )
            .await
            .unwrap();
        ctx.index
            .store
            .try_add_to_partition(
                ROOT_KEY,
                std::slice::from_ref(&interior_meta.centroid),
                &[ChildKey::PartitionKey(interior_key)],
                root_partition.metadata(),
            )
            .await
            .unwrap();

        let search_keys_before = search_all_keys(&ctx.store, &ctx.index, 10.0).await;
        assert_eq!(search_keys_before.len(), expected_leaf_keys.len());

        let res = ctx.worker.do_split_partition(ROOT_KEY, interior_key).await;
        assert!(res.is_ok(), "split failed: {:?}", res);

        let source_partition = ctx
            .index
            .store
            .try_get_partition(interior_key)
            .await
            .unwrap();
        assert_eq!(
            source_partition.metadata().state_details.state,
            PartitionState::DeletingForSplit
        );

        let state = source_partition.metadata().state_details;
        let targets = [state.target1, state.target2];
        assert!(targets[0] != INVALID_KEY && targets[1] != INVALID_KEY);

        let root_partition = ctx.index.store.try_get_partition(ROOT_KEY).await.unwrap();
        assert_eq!(root_partition.level(), root_level);
        assert_eq!(root_partition.count(), 2);
        for child in root_partition.child_keys() {
            let child_partition_key = child.to_partition_key().unwrap();
            assert_ne!(child_partition_key, interior_key);
            assert!(
                targets.contains(&child_partition_key),
                "unexpected root child after non-leaf split: {}",
                child_partition_key
            );
        }

        let mut redistributed_leaf_keys = std::collections::HashSet::new();
        for target in targets {
            let target_partition = ctx.index.store.try_get_partition(target).await.unwrap();
            assert_eq!(target_partition.level(), SECOND_LEVEL);
            assert_eq!(
                target_partition.metadata().state_details.state,
                PartitionState::Ready
            );
            for child in target_partition.child_keys() {
                redistributed_leaf_keys.insert(child.to_partition_key().unwrap());
            }
        }
        assert_eq!(redistributed_leaf_keys, expected_leaf_keys);

        let search_keys_after = search_all_keys(&ctx.store, &ctx.index, 10.0).await;
        assert_eq!(
            search_keys_after, search_keys_before,
            "search results should stay stable after non-leaf split"
        );
    }

    #[tokio::test]
    async fn test_reassign_to_siblings() {
        let mut ctx = setup_test_context(false).await;

        // Upgrade Root to SECOND_LEVEL
        let root_partition = ctx.index.store.try_get_partition(ROOT_KEY).await.unwrap();
        let mut new_root_meta = root_partition.metadata().clone();
        new_root_meta.level = SECOND_LEVEL;
        ctx.index
            .store
            .try_update_partition_metadata(ROOT_KEY, &new_root_meta, root_partition.metadata())
            .await
            .unwrap();
        let root_partition = ctx.index.store.try_get_partition(ROOT_KEY).await.unwrap();

        // Create sibling partition
        let (sibling_key, _sibling_meta) = create_and_fill_partition(
            &ctx.store,
            LEAF_LEVEL,
            vec![0.0], // Centroid at 0.0
            0,
        )
        .await;

        // Create split partition with vectors closer to sibling
        let (split_key, split_meta) = create_and_fill_partition(
            &ctx.store,
            LEAF_LEVEL,
            vec![10.0], // Centroid at 10.0
            0,
        )
        .await;

        // Add vectors to split partition
        // 1 vector at 0.1 (close to sibling 0.0)
        // 14 vectors at 10.0 (main cluster)
        let mut vectors = Vec::new();
        let mut child_keys = Vec::new();

        vectors.push(Vector::copy_from_f32(&[0.1]));
        child_keys.push(ChildKey::VectorKey(Bytes::from(vec![0])));

        for i in 1..15 {
            vectors.push(Vector::copy_from_f32(&[10.0]));
            child_keys.push(ChildKey::VectorKey(Bytes::from(vec![i as u8])));
        }
        put_base_table_vector_rows_for_partition(
            ctx.store.as_ref(),
            1,
            vectors.as_slice(),
            child_keys.as_slice(),
        )
        .await
        .unwrap();
        ctx.index
            .store
            .try_add_to_partition(split_key, &vectors, &child_keys, &split_meta)
            .await
            .unwrap();

        // Add both to root
        ctx.index
            .store
            .try_add_to_partition(
                ROOT_KEY,
                &[
                    Vector::copy_from_f32(&[0.0]),
                    Vector::copy_from_f32(&[10.0]),
                ],
                &[
                    ChildKey::PartitionKey(sibling_key),
                    ChildKey::PartitionKey(split_key),
                ],
                root_partition.metadata(),
            )
            .await
            .unwrap();

        // Split the partition
        let res = ctx.worker.do_split_partition(ROOT_KEY, split_key).await;
        assert!(res.is_ok(), "split failed: {:?}", res);

        let moved_key = vec![0u8];
        // Verify sibling got the 1 vector
        let sibling_partition = ctx
            .index
            .store
            .try_get_partition(sibling_key)
            .await
            .unwrap();
        assert_eq!(sibling_partition.count(), 1);
        assert!(
            partition_contains_key(&sibling_partition, &moved_key),
            "expected sibling to receive moved key"
        );

        // Verify split partition is cleared
        let split_partition = ctx.index.store.try_get_partition(split_key).await.unwrap();
        assert_eq!(split_partition.count(), 0);

        // Verify root has 2 new children (targets of split) + sibling
        let root_partition = ctx.index.store.try_get_partition(ROOT_KEY).await.unwrap();
        assert_eq!(root_partition.count(), 3);

        let root_children = root_partition.child_keys();
        let mut has_sibling = false;
        let mut new_children_count = 0;
        for k in root_children {
            if let ChildKey::PartitionKey(pk) = k {
                if *pk == sibling_key {
                    has_sibling = true;
                } else if *pk != split_key {
                    new_children_count += 1;
                }
            }
        }
        assert!(has_sibling);
        assert_eq!(new_children_count, 2);

        let split_partition = ctx.index.store.try_get_partition(split_key).await.unwrap();
        let state = split_partition.metadata().state_details;
        let targets = [state.target1, state.target2];
        let mut target_keys = std::collections::HashSet::new();
        for target in targets {
            let part = ctx.index.store.try_get_partition(target).await.unwrap();
            for k in part.child_keys() {
                if let Some(bytes) = k.key_bytes() {
                    target_keys.insert(bytes.to_vec());
                }
            }
        }

        assert!(
            !target_keys.contains(&moved_key),
            "moved key should not remain in split targets"
        );
        for i in 1..15u8 {
            let expected = vec![i];
            assert!(
                target_keys.contains(&expected),
                "expected split targets to contain key {:?}",
                expected
            );
        }
    }

    #[tokio::test]
    async fn test_reassign_from_same_level_moves_outlier() {
        let mut ctx = setup_test_context(false).await;
        upgrade_root_to_second_level(&ctx.store).await;

        let (split_key, split_meta) =
            create_and_fill_partition(&ctx.store, LEAF_LEVEL, vec![0.0], 12).await;
        let (other_key, other_meta) =
            create_and_fill_partition(&ctx.store, LEAF_LEVEL, vec![100.0], 0).await;

        let outlier_key = Bytes::from(vec![42u8]);
        let stable_key = Bytes::from(vec![43u8]);
        let vectors = vec![
            Vector::copy_from_f32(&[0.0]),
            Vector::copy_from_f32(&[100.0]),
        ];
        let child_keys = vec![
            ChildKey::VectorKey(outlier_key.clone()),
            ChildKey::VectorKey(stable_key.clone()),
        ];
        put_base_table_vector_rows_for_partition(
            ctx.store.as_ref(),
            1,
            vectors.as_slice(),
            child_keys.as_slice(),
        )
        .await
        .unwrap();
        ctx.index
            .store
            .try_add_to_partition(other_key, &vectors, &child_keys, &other_meta)
            .await
            .unwrap();

        let root_partition = ctx.index.store.try_get_partition(ROOT_KEY).await.unwrap();
        ctx.index
            .store
            .try_add_to_partition(
                ROOT_KEY,
                &[split_meta.centroid.clone(), other_meta.centroid.clone()],
                &[
                    ChildKey::PartitionKey(split_key),
                    ChildKey::PartitionKey(other_key),
                ],
                root_partition.metadata(),
            )
            .await
            .unwrap();

        let res = ctx.worker.do_split_partition(ROOT_KEY, split_key).await;
        assert!(res.is_ok(), "split failed: {:?}", res);

        let other_partition = ctx.index.store.try_get_partition(other_key).await.unwrap();
        assert!(
            partition_contains_key(&other_partition, &stable_key),
            "stable vector should remain in original partition"
        );
        assert!(
            !partition_contains_key(&other_partition, &outlier_key),
            "outlier vector should be moved out of its original partition"
        );

        let split_partition = ctx.index.store.try_get_partition(split_key).await.unwrap();
        let state = split_partition.metadata().state_details;
        let targets = [state.target1, state.target2];
        let mut moved_found = false;
        for target in targets {
            let part = ctx.index.store.try_get_partition(target).await.unwrap();
            if partition_contains_key(&part, &outlier_key) {
                moved_found = true;
            }
        }
        assert!(moved_found, "outlier should move to a split target");
    }

    #[tokio::test]
    async fn test_reassign_to_siblings_inner_product_uses_spherical_routing() {
        let shutdown = CancellationToken::new();
        let mut options = IndexOptions::new_deterministic(true, 1);
        options.max_partition_size = 10;
        options.min_partition_size = 5;
        options.stalled_op_timeout = Duration::from_millis(5);

        let store = new_mock_store_arc(1).await;
        let root_meta =
            PartitionMetadata::new_ready(SECOND_LEVEL + 1, Vector::copy_from_f32(&[0.0, 0.0]));
        store
            .try_create_empty_partition(ROOT_KEY, &root_meta)
            .await
            .unwrap();

        let index = Index::new(
            store.clone(),
            2,
            DistanceMetric::InnerProduct,
            0,
            options,
            1,
        )
        .await
        .unwrap();
        const SEED: u64 = 42;
        let fp = Arc::new(FixupProcessor::new(
            shutdown,
            Arc::downgrade(&index),
            SEED,
            true,
            index.options.max_fixups,
        ));
        let mut worker = FixupWorker::new(fp).expect("index should still be alive");

        let source_partition_key = store.make_partition_key().await.unwrap();
        let source_metadata =
            PartitionMetadata::new_ready(SECOND_LEVEL, Vector::copy_from_f32(&[0.0, 0.0]));
        store
            .try_create_empty_partition(source_partition_key, &source_metadata)
            .await
            .unwrap();

        let sibling_key = store.make_partition_key().await.unwrap();
        let sibling_meta =
            PartitionMetadata::new_ready(SECOND_LEVEL, Vector::copy_from_f32(&[100.0, 20.0]));
        store
            .try_create_empty_partition(sibling_key, &sibling_meta)
            .await
            .unwrap();

        // Single child routing centroid (unit vector).
        let child_partition_key = store.make_partition_key().await.unwrap();
        let source_vec = Vector::copy_from_f32(&[1.0, 0.0]);
        let source_child_key = ChildKey::PartitionKey(child_partition_key);
        store
            .try_add_to_partition(
                source_partition_key,
                std::slice::from_ref(&source_vec),
                std::slice::from_ref(&source_child_key),
                &source_metadata,
            )
            .await
            .unwrap();

        // Parent must reference the source partition so we can load siblings.
        let root_partition = store.try_get_partition(ROOT_KEY).await.unwrap();
        store
            .try_add_to_partition(
                ROOT_KEY,
                &[
                    Vector::copy_from_f32(&[1.0, 0.0]),
                    Vector::copy_from_f32(&[1.0, 0.0]),
                ],
                &[
                    ChildKey::PartitionKey(source_partition_key),
                    ChildKey::PartitionKey(sibling_key),
                ],
                root_partition.metadata(),
            )
            .await
            .unwrap();

        // Under spherical routing, left/right are closer than the sibling even
        // though the sibling centroid has a much larger magnitude.
        let left_metadata =
            PartitionMetadata::new_ready(SECOND_LEVEL, Vector::copy_from_f32(&[0.99, 0.1]));
        let right_metadata =
            PartitionMetadata::new_ready(SECOND_LEVEL, Vector::copy_from_f32(&[0.0, 1.0]));

        let (out_vectors, out_child_keys) = worker
            .reassign_to_siblings(
                ROOT_KEY,
                source_partition_key,
                vec![source_vec.clone()],
                vec![source_child_key.clone()],
                &left_metadata,
                &right_metadata,
            )
            .await
            .unwrap();

        assert_eq!(out_vectors.len(), 1);
        assert_eq!(out_child_keys.len(), 1);

        let sibling_partition = store.try_get_partition(sibling_key).await.unwrap();
        assert_eq!(sibling_partition.count(), 0);
    }

    #[tokio::test]
    async fn test_plan_leaf_split_copy_inner_product_uses_spherical_routing() {
        let shutdown = CancellationToken::new();
        let mut options = IndexOptions::new_deterministic(true, 1);
        options.max_partition_size = 10;
        options.min_partition_size = 5;
        options.stalled_op_timeout = Duration::from_millis(5);

        let store = new_mock_store_arc(2).await;
        let root_meta =
            PartitionMetadata::new_ready(SECOND_LEVEL, Vector::copy_from_f32(&[0.0, 0.0]));
        store
            .try_create_empty_partition(ROOT_KEY, &root_meta)
            .await
            .unwrap();

        let index = Index::new(
            store.clone(),
            2,
            DistanceMetric::InnerProduct,
            0,
            options,
            1,
        )
        .await
        .unwrap();
        const SEED: u64 = 42;
        let fp = Arc::new(FixupProcessor::new(
            shutdown,
            Arc::downgrade(&index),
            SEED,
            true,
            index.options.max_fixups,
        ));
        let mut worker = FixupWorker::new(fp).expect("index should still be alive");

        let source_partition_key = store.make_partition_key().await.unwrap();
        let source_metadata =
            PartitionMetadata::new_ready(LEAF_LEVEL, Vector::copy_from_f32(&[0.0, 0.0]));
        store
            .try_create_empty_partition(source_partition_key, &source_metadata)
            .await
            .unwrap();

        let sibling_key = store.make_partition_key().await.unwrap();
        let sibling_meta =
            PartitionMetadata::new_ready(LEAF_LEVEL, Vector::copy_from_f32(&[100.0, 20.0]));
        store
            .try_create_empty_partition(sibling_key, &sibling_meta)
            .await
            .unwrap();

        let source_vec = Vector::copy_from_f32(&[1.0, 0.0]);
        let source_child_key = ChildKey::VectorKey(Bytes::from_static(b"source"));
        let ChildKey::VectorKey(source_handle) = &source_child_key else {
            unreachable!("test uses a vector child key");
        };
        put_base_table_vector_row(
            store.as_ref(),
            1,
            source_handle.as_ref(),
            source_vec.as_ref().data(),
        )
        .await
        .unwrap();
        store
            .try_add_to_partition(
                source_partition_key,
                std::slice::from_ref(&source_vec),
                std::slice::from_ref(&source_child_key),
                &source_metadata,
            )
            .await
            .unwrap();

        let root_partition = store.try_get_partition(ROOT_KEY).await.unwrap();
        store
            .try_add_to_partition(
                ROOT_KEY,
                &[
                    Vector::copy_from_f32(&[1.0, 0.0]),
                    Vector::copy_from_f32(&[1.0, 0.0]),
                ],
                &[
                    ChildKey::PartitionKey(source_partition_key),
                    ChildKey::PartitionKey(sibling_key),
                ],
                root_partition.metadata(),
            )
            .await
            .unwrap();

        let source_partition = store.try_get_partition(source_partition_key).await.unwrap();
        let left_metadata =
            PartitionMetadata::new_ready(LEAF_LEVEL, Vector::copy_from_f32(&[0.99, 0.1]));
        let right_metadata =
            PartitionMetadata::new_ready(LEAF_LEVEL, Vector::copy_from_f32(&[0.0, 1.0]));

        let (left_child_keys, right_child_keys) = worker
            .plan_leaf_split_copy(
                ROOT_KEY,
                source_partition_key,
                &source_partition,
                None,
                &left_metadata,
                &right_metadata,
            )
            .await
            .unwrap();

        assert_eq!(left_child_keys, vec![source_child_key.clone()]);
        assert!(right_child_keys.is_empty());

        let sibling_partition = store.try_get_partition(sibling_key).await.unwrap();
        assert_eq!(sibling_partition.count(), 0);
    }

    #[tokio::test]
    async fn test_copy_to_split_sub_partitions_reuses_source_value_bytes() {
        let ctx = setup_test_context(false).await;
        let source_partition_key = ctx.store.make_partition_key().await.unwrap();
        let left_partition_key = ctx.store.make_partition_key().await.unwrap();
        let right_partition_key = ctx.store.make_partition_key().await.unwrap();

        let source_metadata =
            PartitionMetadata::new_ready(LEAF_LEVEL, Vector::copy_from_f32(&[1.0]));
        let left_metadata = PartitionMetadata::new_ready(LEAF_LEVEL, Vector::copy_from_f32(&[0.0]));
        let right_metadata =
            PartitionMetadata::new_ready(LEAF_LEVEL, Vector::copy_from_f32(&[10.0]));

        ctx.store
            .try_create_empty_partition(source_partition_key, &source_metadata)
            .await
            .unwrap();
        ctx.store
            .try_create_empty_partition(left_partition_key, &left_metadata)
            .await
            .unwrap();
        ctx.store
            .try_create_empty_partition(right_partition_key, &right_metadata)
            .await
            .unwrap();

        let source_vec = Vector::copy_from_f32(&[1.0]);
        let mismatched_vec = Vector::copy_from_f32(&[9.0]);
        let child_key = ChildKey::VectorKey(Bytes::from(vec![77u8]));

        ctx.store
            .try_add_to_partition(
                source_partition_key,
                std::slice::from_ref(&source_vec),
                std::slice::from_ref(&child_key),
                &source_metadata,
            )
            .await
            .unwrap();

        let source_value_before = ctx
            .store
            .get_vector_value_for_tests(source_partition_key, source_metadata.level, &child_key)
            .await
            .unwrap()
            .expect("source value missing");

        ctx.worker
            .copy_to_split_sub_partitions(
                source_partition_key,
                vec![mismatched_vec.clone()],
                vec![child_key.clone()],
                left_partition_key,
                right_partition_key,
                &left_metadata,
                &right_metadata,
            )
            .await
            .unwrap();

        let source_partition = ctx
            .store
            .try_get_partition(source_partition_key)
            .await
            .unwrap();
        assert_eq!(source_partition.count(), 1);

        let left_value_after = ctx
            .store
            .get_vector_value_for_tests(left_partition_key, left_metadata.level, &child_key)
            .await
            .unwrap();
        let right_value_after = ctx
            .store
            .get_vector_value_for_tests(right_partition_key, right_metadata.level, &child_key)
            .await
            .unwrap();
        let target_value_after = left_value_after
            .or(right_value_after)
            .expect("expected copied value in one split target");
        assert_eq!(target_value_after, source_value_before);

        let mismatched_encoded =
            crate::quantize::rabitq::encode_leaf_value_rabitq(mismatched_vec.as_ref());
        assert_ne!(target_value_after, mismatched_encoded);
    }

    #[tokio::test]
    async fn test_concurrent_insert_vs_split_splitting_state() {
        let mut ctx = setup_test_context(false).await;
        upgrade_root_to_second_level(&ctx.store).await;

        let (p_key, meta) = create_and_fill_partition(&ctx.store, LEAF_LEVEL, vec![0.0], 8).await;

        let root = ctx.index.store.try_get_partition(ROOT_KEY).await.unwrap();
        ctx.index
            .store
            .try_add_to_partition(
                ROOT_KEY,
                &[meta.centroid.clone()],
                &[ChildKey::PartitionKey(p_key)],
                root.metadata(),
            )
            .await
            .unwrap();

        // Step the split once so the partition enters the Splitting state.
        ctx.worker.single_step = true;
        let res = ctx.worker.do_split_partition(ROOT_KEY, p_key).await;
        assert!(
            matches!(res, Err(FixupError::Aborted(_))),
            "unexpected split result: {:?}",
            res
        );

        let p = ctx.index.store.try_get_partition(p_key).await.unwrap();
        assert_eq!(p.metadata().state_details.state, PartitionState::Splitting);

        // Insert while in Splitting: allowed to add to the source partition.
        let key = Bytes::from(vec![200]);
        insert_vector(&ctx.store, &ctx.index, 0.05, key.clone()).await;

        let p = ctx.index.store.try_get_partition(p_key).await.unwrap();
        assert!(
            partition_contains_key(&p, key.as_ref()),
            "insert in Splitting should land in the source partition"
        );

        // sleep to let fixup timeout.
        sleep(ctx.index.options.stalled_op_timeout).await;
        // Finish the split and ensure the key is present in one of the targets.
        ctx.worker.single_step = false;
        ctx.worker
            .do_split_partition(ROOT_KEY, p_key)
            .await
            .unwrap();
        let source = ctx.index.store.try_get_partition(p_key).await.unwrap();
        let state = &source.metadata().state_details;
        // the source partition should be deleting.
        assert_eq!(state.state, PartitionState::DeletingForSplit);
        let targets = [state.target1, state.target2];
        assert!(targets[0] != INVALID_KEY && targets[1] != INVALID_KEY);

        let mut found = false;
        for target in targets {
            let part = ctx.index.store.try_get_partition(target).await.unwrap();
            if partition_contains_key(&part, &key) {
                found = true;
            }
        }
        assert!(found, "inserted vector should be copied to a split target");
    }

    #[tokio::test]
    async fn test_concurrent_insert_vs_split_draining_for_split_redirects() {
        let mut ctx = setup_test_context(false).await;
        upgrade_root_to_second_level(&ctx.store).await;

        let (p_key, meta) = create_and_fill_partition(&ctx.store, LEAF_LEVEL, vec![0.0], 8).await;
        let root = ctx.index.store.try_get_partition(ROOT_KEY).await.unwrap();
        ctx.index
            .store
            .try_add_to_partition(
                ROOT_KEY,
                &[meta.centroid.clone()],
                &[ChildKey::PartitionKey(p_key)],
                root.metadata(),
            )
            .await
            .unwrap();

        ctx.worker.single_step = true;
        step_split_until_state(
            &mut ctx.worker,
            &ctx.store,
            ROOT_KEY,
            p_key,
            PartitionState::DrainingForSplit,
        )
        .await;

        let source = ctx.index.store.try_get_partition(p_key).await.unwrap();
        let state = &source.metadata().state_details;
        let targets = [state.target1, state.target2];
        assert!(targets[0] != INVALID_KEY && targets[1] != INVALID_KEY);

        // Insert near the source centroid so the search prefers the source partition,
        // forcing redirect logic to kick in.
        let key = Bytes::from(vec![201]);
        insert_vector(&ctx.store, &ctx.index, 0.0, key.clone()).await;

        let source = ctx.index.store.try_get_partition(p_key).await.unwrap();
        assert!(
            !partition_contains_key(&source, key.as_ref()),
            "insert in DrainingForSplit should not land in the source partition"
        );

        let mut found = false;
        for target in targets {
            let part = ctx.index.store.try_get_partition(target).await.unwrap();
            if partition_contains_key(&part, key.as_ref()) {
                found = true;
            }
        }
        assert!(
            found,
            "inserted vector should be redirected to a split target"
        );
    }

    #[tokio::test]
    async fn test_split_draining_for_split_does_not_clear_source_if_target_missing() {
        let mut ctx = setup_test_context(false).await;
        upgrade_root_to_second_level(&ctx.store).await;

        let (p_key, meta) = create_and_fill_partition(&ctx.store, LEAF_LEVEL, vec![0.0], 8).await;
        let root = ctx.index.store.try_get_partition(ROOT_KEY).await.unwrap();
        ctx.index
            .store
            .try_add_to_partition(
                ROOT_KEY,
                &[meta.centroid.clone()],
                &[ChildKey::PartitionKey(p_key)],
                root.metadata(),
            )
            .await
            .unwrap();

        ctx.worker.single_step = true;
        step_split_until_state(
            &mut ctx.worker,
            &ctx.store,
            ROOT_KEY,
            p_key,
            PartitionState::DrainingForSplit,
        )
        .await;

        let source = ctx.index.store.try_get_partition(p_key).await.unwrap();
        let state = source.metadata().state_details;
        let targets = [state.target1, state.target2];
        assert!(targets[0] != INVALID_KEY && targets[1] != INVALID_KEY);

        // Simulate a corrupted / externally removed split target. DrainingForSplit must
        // not clear the source partition if it cannot verify both targets are safe.
        ctx.store.try_delete_partition(targets[0]).await.unwrap();

        // Allow the split to be considered "stalled" so the fixup will attempt to
        // make progress (and hit the safety checks).
        let stalled_op_timeout = ctx
            .worker
            .upgrade_index()
            .expect("index should still be alive")
            .options
            .stalled_op_timeout;
        sleep(stalled_op_timeout + Duration::from_millis(1)).await;

        let source_before = ctx.index.store.try_get_partition(p_key).await.unwrap();
        let before_count = source_before.count();
        assert!(before_count > 0);

        let res = ctx.worker.do_split_partition(ROOT_KEY, p_key).await;
        assert!(
            matches!(res, Err(FixupError::Aborted(_))),
            "unexpected split result: {:?}",
            res
        );

        let source_after = ctx.index.store.try_get_partition(p_key).await.unwrap();
        assert_eq!(
            source_after.metadata().state_details.state,
            PartitionState::DrainingForSplit
        );
        assert_eq!(
            source_after.count(),
            before_count,
            "source partition should not be cleared if a target is missing"
        );
    }

    #[tokio::test]
    async fn test_concurrent_insert_vs_split_deleting_for_split_redirects() {
        let mut ctx = setup_test_context(false).await;
        upgrade_root_to_second_level(&ctx.store).await;

        let (p_key, meta) = create_and_fill_partition(&ctx.store, LEAF_LEVEL, vec![0.0], 8).await;
        let root = ctx.index.store.try_get_partition(ROOT_KEY).await.unwrap();
        ctx.index
            .store
            .try_add_to_partition(
                ROOT_KEY,
                &[meta.centroid.clone()],
                &[ChildKey::PartitionKey(p_key)],
                root.metadata(),
            )
            .await
            .unwrap();

        ctx.worker.single_step = true;
        step_split_until_state(
            &mut ctx.worker,
            &ctx.store,
            ROOT_KEY,
            p_key,
            PartitionState::DeletingForSplit,
        )
        .await;

        let source = ctx.index.store.try_get_partition(p_key).await.unwrap();
        let state = source.metadata().state_details;
        let targets = [state.target1, state.target2];
        assert!(targets[0] != INVALID_KEY && targets[1] != INVALID_KEY);

        let key = Bytes::from(vec![202]);
        insert_vector(&ctx.store, &ctx.index, 0.0, key.clone()).await;

        let source = ctx.index.store.try_get_partition(p_key).await.unwrap();
        assert!(
            !partition_contains_key(&source, key.as_ref()),
            "insert in DeletingForSplit should not land in the source partition"
        );

        let mut found = false;
        for target in targets {
            let part = ctx.index.store.try_get_partition(target).await.unwrap();
            if partition_contains_key(&part, key.as_ref()) {
                found = true;
            }
        }
        assert!(
            found,
            "inserted vector should be redirected to a split target"
        );
    }

    #[tokio::test]
    async fn test_concurrent_insert_vs_split_deleting_for_split_fallbacks_when_targets_unlinked() {
        let ctx = setup_test_context(false).await;
        upgrade_root_to_second_level(&ctx.store).await;

        let (source_key, source_meta) =
            create_and_fill_partition(&ctx.store, LEAF_LEVEL, vec![0.0], 8).await;
        let root = ctx.index.store.try_get_partition(ROOT_KEY).await.unwrap();
        ctx.index
            .store
            .try_add_to_partition(
                ROOT_KEY,
                &[source_meta.centroid.clone()],
                &[ChildKey::PartitionKey(source_key)],
                root.metadata(),
            )
            .await
            .unwrap();

        // Create split targets, but intentionally do NOT attach them to the parent
        // partition. This simulates cases where the split protocol cannot
        // update the parent immediately (e.g., due to concurrent parent
        // split/level changes).
        let (left_key, _left_meta) =
            create_and_fill_partition(&ctx.store, LEAF_LEVEL, vec![0.0], 0).await;
        let (right_key, _right_meta) =
            create_and_fill_partition(&ctx.store, LEAF_LEVEL, vec![1.0], 0).await;

        let source = ctx.index.store.try_get_partition(source_key).await.unwrap();
        let mut deleting_meta = source.metadata().clone();
        deleting_meta
            .state_details
            .make_deleting_for_split(left_key, right_key);
        ctx.index
            .store
            .try_update_partition_metadata(source_key, &deleting_meta, source.metadata())
            .await
            .unwrap();

        let key = Bytes::from(vec![203]);
        insert_vector(&ctx.store, &ctx.index, 0.0, key.clone()).await;

        let source = ctx.index.store.try_get_partition(source_key).await.unwrap();
        assert!(
            !partition_contains_key(&source, key.as_ref()),
            "insert in DeletingForSplit should not land in the source partition"
        );

        let mut found = false;
        for target in [left_key, right_key] {
            let part = ctx.index.store.try_get_partition(target).await.unwrap();
            if partition_contains_key(&part, key.as_ref()) {
                found = true;
            }
        }
        assert!(
            found,
            "inserted vector should be redirected to a split target even if unlinked"
        );
    }

    #[tokio::test]
    async fn test_split_removes_deleting_for_split_after_root_adds_level() {
        let mut ctx = setup_test_context(false).await;
        upgrade_root_to_second_level(&ctx.store).await;

        // Create a leaf partition large enough to trigger a split.
        let (source_key, source_meta) =
            create_and_fill_partition(&ctx.store, LEAF_LEVEL, vec![0.0], 12).await;

        // Add enough leaf children so root is oversized and can be split (level
        // change) while the leaf split is in progress.
        let mut children = Vec::new();
        children.push((source_key, source_meta));
        for i in 0..11 {
            let (pk, meta) =
                create_and_fill_partition(&ctx.store, LEAF_LEVEL, vec![(i + 1) as f32], 0).await;
            children.push((pk, meta));
        }

        let root = ctx.index.store.try_get_partition(ROOT_KEY).await.unwrap();
        let vectors: Vec<Vector> = children.iter().map(|(_, m)| m.centroid.clone()).collect();
        let child_keys: Vec<ChildKey> = children
            .iter()
            .map(|(pk, _)| ChildKey::PartitionKey(*pk))
            .collect();
        ctx.index
            .store
            .try_add_to_partition(ROOT_KEY, &vectors, &child_keys, root.metadata())
            .await
            .unwrap();

        // Advance the leaf split until it transitions to DeletingForSplit,
        // before it can remove itself from root.
        ctx.worker.single_step = true;
        step_split_until_state(
            &mut ctx.worker,
            &ctx.store,
            ROOT_KEY,
            source_key,
            PartitionState::DeletingForSplit,
        )
        .await;
        ctx.worker.single_step = false;

        // Split root to add a new level, re-parenting the DeletingForSplit leaf
        // under one of root's new child partitions.
        let res = ctx.worker.do_split_partition(INVALID_KEY, ROOT_KEY).await;
        assert!(res.is_ok(), "root split failed: {:?}", res);

        let root = ctx.index.store.try_get_partition(ROOT_KEY).await.unwrap();
        assert_eq!(root.level(), SECOND_LEVEL + 1);
        assert_eq!(root.count(), 2);

        let root_children = root.child_keys();
        let left_parent = match root_children[0] {
            ChildKey::PartitionKey(k) => k,
            _ => panic!("expected partition key"),
        };
        let right_parent = match root_children[1] {
            ChildKey::PartitionKey(k) => k,
            _ => panic!("expected partition key"),
        };

        let mut found = false;
        for parent in [left_parent, right_parent] {
            let part = ctx.index.store.try_get_partition(parent).await.unwrap();
            assert_eq!(
                part.level(),
                SECOND_LEVEL,
                "expected root child {} to be at level {}",
                parent,
                SECOND_LEVEL
            );
            if part
                .child_keys()
                .iter()
                .any(|k| matches!(k, ChildKey::PartitionKey(pk) if *pk == source_key))
            {
                found = true;
            }
        }
        assert!(
            found,
            "expected DeletingForSplit source {} to be present under a new root child",
            source_key
        );

        // Allow the split to be considered "stalled" so the fixup will attempt
        // to make progress even though another worker might have recently
        // transitioned state (timestamp-based cooperation).
        let stalled_op_timeout = ctx
            .worker
            .upgrade_index()
            .expect("index should still be alive")
            .options
            .stalled_op_timeout;
        sleep(stalled_op_timeout + Duration::from_millis(1)).await;

        // Continue the leaf split with a now-stale parent key (ROOT_KEY). The
        // fixup should still remove the source from its current parent.
        let res = ctx.worker.do_split_partition(ROOT_KEY, source_key).await;
        assert!(res.is_ok(), "split removal failed: {:?}", res);

        for parent in [left_parent, right_parent] {
            let part = ctx.index.store.try_get_partition(parent).await.unwrap();
            assert!(
                !part
                    .child_keys()
                    .iter()
                    .any(|k| matches!(k, ChildKey::PartitionKey(pk) if *pk == source_key)),
                "source {} should be removed from re-parented parent {}",
                source_key,
                parent
            );
        }
    }

    #[tokio::test]
    async fn test_concurrent_search_vs_split_never_loses_vectors() {
        let mut ctx = setup_test_context(false).await;
        upgrade_root_to_second_level(&ctx.store).await;

        let (p_key, meta) = create_and_fill_partition(&ctx.store, LEAF_LEVEL, vec![0.0], 8).await;
        let root = ctx.index.store.try_get_partition(ROOT_KEY).await.unwrap();
        ctx.index
            .store
            .try_add_to_partition(
                ROOT_KEY,
                &[meta.centroid.clone()],
                &[ChildKey::PartitionKey(p_key)],
                root.metadata(),
            )
            .await
            .unwrap();

        let expected_keys = search_all_keys(&ctx.store, &ctx.index, 0.0).await;
        assert_eq!(expected_keys.len(), 8);

        ctx.worker.single_step = true;
        for _ in 0..64 {
            let got = search_all_keys(&ctx.store, &ctx.index, 0.0).await;
            assert_eq!(
                got, expected_keys,
                "search should not lose vectors while split is in progress"
            );

            ctx.worker.split_partition(ROOT_KEY, p_key).await.unwrap();
        }

        let got = search_all_keys(&ctx.store, &ctx.index, 0.0).await;
        assert_eq!(got, expected_keys);
    }

    #[tokio::test]
    async fn test_split_metadata_cas_conflict_aborts_gracefully() {
        let ctx = setup_test_context(false).await;
        upgrade_root_to_second_level(&ctx.store).await;

        let (p_key, _meta) = create_and_fill_partition(&ctx.store, LEAF_LEVEL, vec![0.0], 8).await;

        let partition = ctx.index.store.try_get_partition(p_key).await.unwrap();
        let expected = partition.metadata().clone();

        // Update metadata to a different state so the expected value is stale.
        let mut updated = expected.clone();
        updated.state_details.make_splitting(123, 456);
        ctx.index
            .store
            .try_update_partition_metadata(p_key, &updated, &expected)
            .await
            .unwrap();

        // Now attempt an update with the stale expected metadata; should abort, not
        // surface as a raw store condition-failed error.
        let mut next = updated.clone();
        next.state_details.make_draining_for_split(123, 456);
        let res = ctx.worker.update_metadata(p_key, &next, &expected).await;
        assert!(
            matches!(res, Err(FixupError::RetryableAborted(_))),
            "unexpected split result: {:?}",
            res
        );
    }

    #[tokio::test]
    async fn test_worker_resilience_can_resume_after_stalled_timeout() {
        let mut ctx = setup_test_context(false).await;
        upgrade_root_to_second_level(&ctx.store).await;

        let (p_key, meta) = create_and_fill_partition(&ctx.store, LEAF_LEVEL, vec![0.0], 8).await;
        let root = ctx.index.store.try_get_partition(ROOT_KEY).await.unwrap();
        ctx.index
            .store
            .try_add_to_partition(
                ROOT_KEY,
                &[meta.centroid.clone()],
                &[ChildKey::PartitionKey(p_key)],
                root.metadata(),
            )
            .await
            .unwrap();

        // Start the split and abort after the first step (simulating a crashed worker).
        ctx.worker.single_step = true;
        let res = ctx.worker.do_split_partition(ROOT_KEY, p_key).await;
        assert!(matches!(res, Err(FixupError::Aborted(_))));

        // A different worker should be able to resume once the operation is considered
        // stalled.
        let mut worker2 =
            FixupWorker::new(ctx.worker.fp.clone()).expect("index should still be alive");
        tokio::time::sleep(Duration::from_millis(10)).await;
        worker2.single_step = false;
        let res = worker2.do_split_partition(ROOT_KEY, p_key).await;
        assert!(res.is_ok(), "resumed split should complete: {:?}", res);
    }

    #[tokio::test]
    async fn test_copy_to_partition_refreshes_allow_add_target_metadata() {
        let ctx = setup_test_context(false).await;
        let (source_key, _source_meta) =
            create_and_fill_partition(&ctx.store, LEAF_LEVEL, vec![0.0], 1).await;
        let (target_key, target_meta) =
            create_and_fill_partition(&ctx.store, LEAF_LEVEL, vec![1.0], 0).await;

        let mut updating_target = target_meta.clone();
        updating_target.state_details.make_updating(source_key);
        ctx.store
            .try_update_partition_metadata(target_key, &updating_target, &target_meta)
            .await
            .unwrap();

        let stale_target = updating_target.clone();
        updating_target.state_details.make_ready();
        ctx.store
            .try_update_partition_metadata(target_key, &updating_target, &stale_target)
            .await
            .unwrap();

        let child_key = ChildKey::VectorKey(Bytes::from(vec![(source_key % 255) as u8, 0]));
        let copied = ctx
            .worker
            .copy_to_partition(source_key, target_key, &[child_key.clone()], &stale_target)
            .await
            .expect("copy should tolerate allow-add target state drift");
        assert_eq!(copied, 1);

        let target = ctx.index.store.try_get_partition(target_key).await.unwrap();
        assert!(
            partition_contains_key(&target, child_key.key_bytes().unwrap()),
            "target should contain the copied vector after metadata refresh",
        );
    }

    #[tokio::test]
    async fn test_copy_to_partition_does_not_refresh_different_updating_source() {
        let ctx = setup_test_context(false).await;
        let (source_key, _source_meta) =
            create_and_fill_partition(&ctx.store, LEAF_LEVEL, vec![0.0], 1).await;
        let (other_source_key, _other_source_meta) =
            create_and_fill_partition(&ctx.store, LEAF_LEVEL, vec![2.0], 0).await;
        let (target_key, target_meta) =
            create_and_fill_partition(&ctx.store, LEAF_LEVEL, vec![1.0], 0).await;

        let mut updating_target = target_meta.clone();
        updating_target.state_details.make_updating(source_key);
        ctx.store
            .try_update_partition_metadata(target_key, &updating_target, &target_meta)
            .await
            .unwrap();

        let stale_target = updating_target.clone();
        updating_target
            .state_details
            .make_updating(other_source_key);
        ctx.store
            .try_update_partition_metadata(target_key, &updating_target, &stale_target)
            .await
            .unwrap();

        let child_key = ChildKey::VectorKey(Bytes::from(vec![(source_key % 255) as u8, 0]));
        let res = ctx
            .worker
            .copy_to_partition(source_key, target_key, &[child_key], &stale_target)
            .await;
        assert!(
            matches!(res, Err(FixupError::Aborted(_))),
            "copy should still abort when target switches to a different source: {:?}",
            res
        );
    }

    #[tokio::test]
    async fn test_successful_split_records_duration_metric() {
        let mut ctx = setup_test_context(false).await;
        upgrade_root_to_second_level(&ctx.store).await;

        let (p_key, meta) = create_and_fill_partition(&ctx.store, LEAF_LEVEL, vec![0.0], 8).await;
        let root = ctx.index.store.try_get_partition(ROOT_KEY).await.unwrap();
        ctx.index
            .store
            .try_add_to_partition(
                ROOT_KEY,
                &[meta.centroid.clone()],
                &[ChildKey::PartitionKey(p_key)],
                root.metadata(),
            )
            .await
            .unwrap();

        let before = split_duration_sample_count("success");
        ctx.worker
            .do_split_partition(ROOT_KEY, p_key)
            .await
            .unwrap();
        let after = split_duration_sample_count("success");

        // Split duration metrics are global, and other tests may record split
        // samples concurrently. Assert that this split records at least one
        // additional sample rather than requiring an exact delta.
        assert!(after > before);
    }

    #[tokio::test]
    async fn test_worker_add_to_partition_rejects_disallowed_state() {
        let ctx = setup_test_context(false).await;
        let (p_key, _meta) = create_and_fill_partition(&ctx.store, LEAF_LEVEL, vec![0.0], 0).await;

        let partition = ctx.store.try_get_partition(p_key).await.unwrap();
        let mut updated = partition.metadata().clone();
        updated.state_details.make_draining_for_split(10, 11);
        ctx.store
            .try_update_partition_metadata(p_key, &updated, partition.metadata())
            .await
            .unwrap();

        let res = ctx
            .worker
            .add_to_partition(
                p_key,
                &[Vector::copy_from_f32(&[1.0])],
                &[ChildKey::VectorKey(Bytes::from(vec![1]))],
                &updated,
            )
            .await;
        assert!(matches!(res, Err(FixupError::Aborted(_))));
    }

    #[tokio::test]
    async fn test_split_enqueues_followup_splits_for_oversized_ready_targets() {
        let store = new_mock_store_arc(1).await;
        let mut opts = IndexOptions::new_deterministic(false, 0);
        opts.max_partition_size = 2;
        opts.min_partition_size = 1;

        let root_meta = PartitionMetadata::new_ready(LEAF_LEVEL, Vector::copy_from_f32(&[0.0]));
        store
            .try_create_empty_partition(ROOT_KEY, &root_meta)
            .await
            .unwrap();

        let vectors = vec![
            Vector::copy_from_f32(&[1.0]),
            Vector::copy_from_f32(&[2.0]),
            Vector::copy_from_f32(&[3.0]),
            Vector::copy_from_f32(&[4.0]),
            Vector::copy_from_f32(&[5.0]),
            Vector::copy_from_f32(&[6.0]),
        ];
        let child_keys = vec![
            ChildKey::VectorKey(Bytes::from(vec![1u8])),
            ChildKey::VectorKey(Bytes::from(vec![2u8])),
            ChildKey::VectorKey(Bytes::from(vec![3u8])),
            ChildKey::VectorKey(Bytes::from(vec![4u8])),
            ChildKey::VectorKey(Bytes::from(vec![5u8])),
            ChildKey::VectorKey(Bytes::from(vec![6u8])),
        ];
        put_base_table_vector_rows_for_partition(
            store.as_ref(),
            1,
            vectors.as_slice(),
            child_keys.as_slice(),
        )
        .await
        .unwrap();
        store
            .try_add_to_partition(ROOT_KEY, &vectors, &child_keys, &root_meta)
            .await
            .unwrap();

        let index = Index::new(store.clone(), 1, DistanceMetric::L2Squared, 0, opts, 1)
            .await
            .unwrap();
        let fp = index.fixups_arc();
        let mut worker = FixupWorker::new(fp.clone()).expect("index should still be alive");

        worker
            .do_split_partition(INVALID_KEY, ROOT_KEY)
            .await
            .unwrap();

        let root = store.try_get_partition(ROOT_KEY).await.unwrap();
        assert_eq!(root.metadata().level, SECOND_LEVEL);

        let target_keys: Vec<PartitionKey> = root
            .child_keys()
            .iter()
            .filter_map(|k| match k {
                ChildKey::PartitionKey(pk) => Some(*pk),
                ChildKey::VectorKey(_) => None,
            })
            .collect();
        assert_eq!(target_keys.len(), 2);

        let mut oversized_targets = Vec::new();
        for target in &target_keys {
            let target_partition = store.try_get_partition(*target).await.unwrap();
            if target_partition.count() > index.options.max_partition_size {
                oversized_targets.push(*target);
            }
        }
        assert!(
            !oversized_targets.is_empty(),
            "expected at least one oversized split target"
        );

        let mut seen = std::collections::HashSet::new();
        for _ in 0..oversized_targets.len() {
            let fixup = tokio::time::timeout(Duration::from_millis(50), fp.next_fixup())
                .await
                .expect("timed out waiting for follow-up split fixup")
                .expect("expected split fixup");
            assert_eq!(fixup.typ, crate::fixup::processor::FixupType::Split);
            assert_eq!(fixup.parent_partition_key, ROOT_KEY);
            assert!(
                oversized_targets.contains(&fixup.partition_key),
                "unexpected partition_key {}",
                fixup.partition_key
            );
            assert!(seen.insert(fixup.partition_key));
            fp.remove_fixup(fixup).await;
        }

        let state = fp.queue_state().await;
        assert_eq!(state.pending_fixups, 0);
        assert_eq!(state.queued_fixups, 0);
    }
}
