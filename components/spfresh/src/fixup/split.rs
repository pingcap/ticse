// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use slog_global::{debug, info};

use crate::{
    DistanceMetric, Vector,
    childkey::ChildKey,
    fixup::worker::{FixupError, FixupResult, FixupWorker, map_store_error},
    index::{Context, SearchOptions},
    kmeans::BalancedKmeans,
    partition::{Partition, ROOT_KEY},
    partition_meta::{INVALID_KEY, Level, PartitionKey, PartitionMetadata, PartitionState},
    search_set::SearchSet,
    store::PartitionMetadataToGet,
    store_error,
    vector::{measure_distance, normalize_in_place},
};

impl FixupWorker {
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
    // |   Deleting     |      |  AddingLevel   |
    // +----------------+      +-------+--------+
    // .                               |
    // .                       +-------v--------+
    // .                       |     Ready      |
    // .                       +----------------+
    // .
    /// Starts or continues a split fixup for `partition_key`.
    ///
    /// `FixupError::Aborted` is treated as a no-op success.
    pub async fn split_partition(
        &mut self,
        parent_partition_key: PartitionKey,
        partition_key: PartitionKey,
    ) -> FixupResult<()> {
        let res = self
            .do_split_partition(parent_partition_key, partition_key)
            .await;
        match res {
            Ok(()) => Ok(()),
            Err(FixupError::Aborted(e)) => {
                info!(
                    "split_partition aborted for partition {}: {}",
                    partition_key, e
                );
                Ok(())
            }
            Err(e) => Err(e),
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

        let mut metadata = partition.metadata().clone();
        if metadata.state_details.state == PartitionState::Ready {
            // Checks if partition size has decreased while the fixup was waiting to be
            // processed. If it has gone down too much, aborts the fixup (the partition
            // is in the Ready state, so the fixup is not yet in progress). Notes that even
            // if it is below the max partition size, we still split, since if it
            // exceeded that size, it is likely to do so again, and we don't want to be
            // making expensive getPartition calls.
            let threshold: usize =
                (self.index.options.max_partition_size + self.index.options.min_partition_size) / 2;
            if partition.count() <= threshold && !self.single_step {
                return Ok(());
            }
        } else if !metadata
            .state_details
            .maybe_split_stalled(self.index.options.stalled_op_timeout)
        {
            // Skips the fixup if there is evidence that another worker has been recently
            // processing the partition. This minimizes the possibility of multiple workers
            // on different nodes doing duplicate work (an efficiency issue, not a
            // correctness issue).
            return Ok(());
        }

        // State: Ready -> Splitting
        if metadata.state_details.state == PartitionState::Ready {
            let expected = metadata.clone();
            let target1 = self
                .index
                .store
                .make_partition_key()
                .await
                .map_err(map_store_error)?;
            let target2 = self
                .index
                .store
                .make_partition_key()
                .await
                .map_err(map_store_error)?;
            metadata.state_details.make_splitting(target1, target2);

            self.update_metadata(partition_key, &metadata, &expected)
                .await?;
            partition.metadata_mut().state_details = metadata.state_details.clone();

            info!(
                "splitting partition {} with {} vectors (parent={}, state={:?})",
                partition_key,
                partition.count(),
                parent_partition_key,
                metadata.state_details,
            );
        }

        let left_partition_key = metadata.state_details.target1;
        let right_partition_key = metadata.state_details.target2;

        // State: Splitting -> DrainingForSplit
        let (mut left_metadata, mut right_metadata) =
            if metadata.state_details.state == PartitionState::Splitting {
                let vectors = partition.vectors();
                let dims = if vectors.is_empty() {
                    partition.centroid().as_ref().len()
                } else {
                    vectors[0].as_ref().len()
                };

                let mut left_centroid = Vector::zeros(dims);
                let mut right_centroid = Vector::zeros(dims);

                self.compute_split_centroids(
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

                let expected = metadata.clone();
                metadata
                    .state_details
                    .make_draining_for_split(left_partition_key, right_partition_key);
                self.update_metadata(partition_key, &metadata, &expected)
                    .await?;
                partition.metadata_mut().state_details = metadata.state_details.clone();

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
                self.index
                    .store
                    .try_get_partition_metadata(&mut to_get)
                    .await
                    .map_err(map_store_error)?;
                (to_get[0].get_metadata(), to_get[1].get_metadata())
            } else {
                return Ok(());
            };

        if metadata.state_details.state == PartitionState::DrainingForSplit {
            let mut vectors = partition.vectors().to_vec();
            vectors = self
                .reassign_to_siblings(
                    parent_partition_key,
                    partition_key,
                    &mut partition,
                    vectors,
                    &left_metadata,
                    &right_metadata,
                )
                .await?;

            if left_metadata.state_details.state == PartitionState::Updating
                && right_metadata.state_details.state == PartitionState::Updating
            {
                self.reassign_from_same_level(
                    partition_key,
                    left_partition_key,
                    right_partition_key,
                    &left_metadata,
                    &right_metadata,
                )
                .await?;

                let child_keys = partition.child_keys().to_vec();
                self.copy_to_split_sub_partitions(
                    partition_key,
                    &vectors,
                    &child_keys,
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
                let expected = metadata.clone();
                metadata
                    .state_details
                    .make_deleting_for_split(left_partition_key, right_partition_key);
                self.update_metadata(partition_key, &metadata, &expected)
                    .await?;
            } else {
                let expected = metadata.clone();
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
                let expected = left_metadata.clone();
                left_metadata.state_details.make_ready();
                self.update_metadata(left_partition_key, &left_metadata, &expected)
                    .await?;
            }
            if right_metadata.state_details.state == PartitionState::Updating {
                let expected = right_metadata.clone();
                right_metadata.state_details.make_ready();
                self.update_metadata(right_partition_key, &right_metadata, &expected)
                    .await?;
            }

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

            if let Some(cb) = &self.fp.on_successful_split.get() {
                cb();
            }
        }

        if metadata.state_details.state == PartitionState::AddingLevel {
            self.add_target_partition_to_root(left_partition_key, &metadata, &left_metadata)
                .await?;
            self.add_target_partition_to_root(right_partition_key, &metadata, &right_metadata)
                .await?;

            let expected = metadata.clone();
            metadata.state_details.make_ready();
            self.update_metadata(partition_key, &metadata, &expected)
                .await?;

            if let Some(cb) = &self.fp.on_successful_split.get() {
                cb();
            }
        }

        Ok(())
    }

    /// Checks if vectors in a splitting partition should be reassigned to
    /// siblings.
    ///
    /// If a vector is closer to a sibling centroid than to either split target
    /// centroid, it is moved to the sibling and removed from the source
    /// partition/vectors.
    ///
    /// Returns the remaining source vectors after any reassignment.
    async fn reassign_to_siblings(
        &mut self,
        parent_partition_key: PartitionKey,
        source_partition_key: PartitionKey,
        source_partition: &mut Partition,
        mut source_vectors: Vec<Vector>,
        left_metadata: &PartitionMetadata,
        right_metadata: &PartitionMetadata,
    ) -> FixupResult<Vec<Vector>> {
        if parent_partition_key == INVALID_KEY {
            return Ok(source_vectors);
        }

        let mut parent_partition = match self.get_partition(parent_partition_key).await? {
            Some(p) => p,
            None => {
                return Err(FixupError::Aborted(
                    "parent partition not found".to_string(),
                ));
            }
        };
        if !parent_partition.swap_remove_by_key(&ChildKey::PartitionKey(source_partition_key)) {
            return Err(FixupError::Aborted(format!(
                "partition {} is no longer a child of parent partition {}",
                source_partition_key, parent_partition_key
            )));
        }

        let mut sibling_metadata_to_get: Vec<_> = parent_partition
            .child_keys()
            .iter()
            .filter_map(|k| {
                if let ChildKey::PartitionKey(pk) = k {
                    if *pk != source_partition_key {
                        return Some(PartitionMetadataToGet::new(*pk));
                    }
                }
                None
            })
            .collect();

        if !sibling_metadata_to_get.is_empty() {
            self.index
                .store
                .try_get_partition_metadata(&mut sibling_metadata_to_get)
                .await
                .map_err(map_store_error)?;
        }

        let sibling_metadatas: Vec<(PartitionKey, &PartitionMetadata)> = sibling_metadata_to_get
            .iter()
            .map(|to_get| (to_get.key, to_get.get_metadata_ref()))
            .collect();

        let sibling_metadata_by_key: HashMap<PartitionKey, &PartitionMetadata> = sibling_metadatas
            .iter()
            .map(|(key, metadata)| (*key, *metadata))
            .collect();

        let mut moves_by_sibling = HashMap::new();

        let mut i = 0;
        let mut count = 0;
        while i < source_vectors.len() {
            let vec = source_vectors[i].as_ref();
            let left_dist = measure_distance(
                self.index.distance_metric(),
                vec,
                left_metadata.centroid.as_ref(),
            );
            let right_dist = measure_distance(
                self.index.distance_metric(),
                vec,
                right_metadata.centroid.as_ref(),
            );
            let mut min_dist = left_dist.min(right_dist);

            let mut best_sibling_idx: Option<usize> = None;
            for (idx, (_, metadata)) in sibling_metadatas.iter().enumerate() {
                let dist = measure_distance(
                    self.index.distance_metric(),
                    vec,
                    metadata.centroid.as_ref(),
                );
                if dist < min_dist && metadata.state_details.state.allow_add() {
                    min_dist = dist;
                    best_sibling_idx = Some(idx);
                }
            }

            if let Some(sibling_idx) = best_sibling_idx {
                let sibling_partition_key = sibling_metadatas[sibling_idx].0;
                let child_key_to_move = source_partition.child_keys()[i].clone();
                let vector_to_move = source_vectors.swap_remove(i);
                source_partition.swap_remove(i);

                let (vectors_to_move, keys_to_move) = moves_by_sibling
                    .entry(sibling_partition_key)
                    .or_insert_with(|| (Vec::new(), Vec::new()));
                vectors_to_move.push(vector_to_move);
                keys_to_move.push(child_key_to_move);
                count += 1;
            } else {
                i += 1;
            }
        }

        let mut batched_moves: Vec<_> = moves_by_sibling.into_iter().collect();
        batched_moves.sort_by_key(|(partition_key, _)| *partition_key);
        for (sibling_partition_key, (vectors_to_move, child_keys_to_move)) in batched_moves {
            if vectors_to_move.is_empty() {
                continue;
            }
            let Some(sibling_partition_metadata) =
                sibling_metadata_by_key.get(&sibling_partition_key).copied()
            else {
                return Err(FixupError::Aborted(format!(
                    "sibling metadata missing for partition {}",
                    sibling_partition_key
                )));
            };
            let _ = self
                .add_to_partition(
                    sibling_partition_key,
                    &vectors_to_move,
                    &child_keys_to_move,
                    sibling_partition_metadata,
                )
                .await?;
        }

        info!(
            "reassigning {} vectors from splitting partition {} (parent {}) to sibling partitions",
            count, source_partition_key, parent_partition_key
        );
        Ok(source_vectors)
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

        let max_results = self.index.options.max_partition_size / 2;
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

        let distance_metric = self.index.distance_metric();
        let target_level = target_metadata.level;
        let target_centroid = target_metadata.centroid.clone();
        let base_beam_size = self.index.options.base_beam_size.saturating_mul(2).max(1);
        let excluded = vec![
            source_partition_key,
            left_partition_key,
            right_partition_key,
        ];

        let results_slot: Arc<Mutex<Vec<crate::search_set::SearchResult>>> =
            Arc::new(Mutex::new(Vec::new()));
        let results_slot_inner = results_slot.clone();

        self.index
            .store
            .run_transaction(Box::new({
                let index = self.index.clone();
                let target_centroid = target_centroid.clone();
                let excluded = excluded.clone();
                move |txn| {
                    Box::pin(async move {
                        let mut ctx = Context::new(
                            txn,
                            distance_metric,
                            target_level,
                            SearchOptions {
                                base_beam_size,
                                allow_fixups: false,
                                check_insert_partition_for_split: true,
                            },
                        );
                        ctx.query
                            .init_centroid(distance_metric, target_centroid.as_ref());

                        let mut search_set = SearchSet::new();
                        search_set.max_results = max_results;
                        search_set.include_vectors = true;
                        search_set.return_original_vectors = false;
                        search_set.include_centroid_distances = true;
                        search_set.excluded_partitions = excluded;

                        index.search_helper(&mut ctx, &mut search_set).await?;
                        let mut results = search_set.pop_results();
                        results.retain(|result| result.query_distance < result.centroid_distance);
                        *results_slot_inner.lock().unwrap() = results;
                        Ok(())
                    })
                }
            }))
            .await
            .map_err(map_store_error)?;

        let results = std::mem::take(&mut *results_slot.lock().unwrap());
        let mut moves_by_source: HashMap<PartitionKey, (Vec<Vector>, Vec<ChildKey>)> =
            HashMap::new();
        for result in results {
            let crate::search_set::SearchResult {
                parent_partition_key,
                child_key,
                vector,
                ..
            } = result;
            let vector = vector.ok_or_else(|| {
                FixupError::Aborted(format!(
                    "same-level reassignment missing vector for {:?}",
                    child_key
                ))
            })?;
            let (vectors, child_keys) = moves_by_source
                .entry(parent_partition_key)
                .or_insert_with(|| (Vec::new(), Vec::new()));
            vectors.push(vector);
            child_keys.push(child_key);
        }

        for (source_partition_key, (vectors, child_keys)) in moves_by_source {
            let vector_refs: Vec<_> = vectors.iter().map(|v| v.as_ref()).collect();
            let moved = self
                .index
                .store
                .try_move_vectors(
                    source_partition_key,
                    target_partition_key,
                    &vector_refs,
                    &child_keys,
                    target_metadata,
                )
                .await;
            match moved {
                Ok(moved) => {
                    if self.single_step && moved > 0 {
                        return Err(FixupError::Aborted(
                            "moving vector in single-step mode".to_string(),
                        ));
                    }
                }
                Err(store_error::Error::ConditionFailed)
                | Err(store_error::Error::PartitionNotFound) => {
                    // Another worker has updated the target partition's state, so
                    // stop trying to assign vectors to it.
                    return Ok(());
                }
                Err(e) => return Err(map_store_error(e)),
            }
        }

        Ok(())
    }

    /// Copies vectors from the source partition into the left/right split
    /// targets.
    async fn copy_to_split_sub_partitions(
        &self,
        partition_key: PartitionKey,
        vectors: &[Vector],
        child_keys: &[ChildKey],
        left_partition_key: PartitionKey,
        right_partition_key: PartitionKey,
        left_metadata: &PartitionMetadata,
        right_metadata: &PartitionMetadata,
    ) -> FixupResult<()> {
        let mut assignments = vec![false; vectors.len()];

        let kmeans = BalancedKmeans {
            max_iterations: 0,
            rng: self.rng.clone(),
            distance_metric: self.index.distance_metric(),
        };
        let left_count = kmeans.assign_partitions(
            vectors,
            left_metadata.centroid.as_ref(),
            right_metadata.centroid.as_ref(),
            &mut assignments,
        );

        let right_count = vectors.len() - left_count;
        let mut left_vectors = Vec::with_capacity(left_count);
        let mut right_vectors = Vec::with_capacity(right_count);
        let mut left_child_keys = Vec::with_capacity(left_count);
        let mut right_child_keys = Vec::with_capacity(right_count);

        for (i, &is_right) in assignments.iter().enumerate() {
            if !is_right {
                left_vectors.push(vectors[i].clone());
                left_child_keys.push(child_keys[i].clone());
            } else {
                right_vectors.push(vectors[i].clone());
                right_child_keys.push(child_keys[i].clone());
            }
        }

        let left_added = self
            .add_to_partition(
                left_partition_key,
                &left_vectors,
                &left_child_keys,
                left_metadata,
            )
            .await?;

        if left_added {
            info!(
                "assigned {} vectors from partition {} to left partition {}",
                left_count, partition_key, left_partition_key
            );
        }

        let right_added = self
            .add_to_partition(
                right_partition_key,
                &right_vectors,
                &right_child_keys,
                right_metadata,
            )
            .await?;

        if right_added {
            info!(
                "assigned {} vectors from partition {} to right partition {}",
                right_count, partition_key, right_partition_key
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
        if metadata.state_details.state.allow_add() {
            return Err(FixupError::Aborted(format!(
                "cannot clear partition {} in state {}",
                partition_key, metadata.state_details
            )));
        }
        let count = self
            .index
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
        let mut metadata = metadata.clone();
        if metadata.state_details.state == PartitionState::Updating {
            self.add_to_parent_partition(
                ROOT_KEY,
                root_metadata,
                &metadata.centroid,
                partition_key,
            )
            .await?;

            let expected = metadata.clone();
            metadata.state_details.make_ready();
            self.update_metadata(partition_key, &metadata, &expected)
                .await?;
        }
        Ok(())
    }

    /// Removes a drained/deleted partition from its parent partition.
    async fn remove_from_parent_partition(
        &mut self,
        parent_partition_key: PartitionKey,
        partition_key: PartitionKey,
        parent_level: Level,
    ) -> FixupResult<()> {
        let parent_metadata = self.get_partition_metadata(parent_partition_key).await?;

        if parent_metadata.state_details.state.can_skip_remove()
            || parent_metadata.level != parent_level
        {
            return Err(FixupError::Aborted(
                "skipping remove from parent partition".to_string(),
            ));
        }

        let removed = self
            .index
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

    /// Updates partition metadata using a compare-and-swap against `expected`.
    async fn update_metadata(
        &self,
        partition_key: PartitionKey,
        metadata: &PartitionMetadata,
        expected: &PartitionMetadata,
    ) -> FixupResult<()> {
        match self
            .index
            .store
            .try_update_partition_metadata(partition_key, metadata, expected)
            .await
        {
            Ok(()) => {}
            Err(store_error::Error::ConditionFailed) => {
                return Err(FixupError::Aborted(
                    "partition metadata was updated concurrently".to_string(),
                ));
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
        &self,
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
            distance_metric: self.index.distance_metric(),
        };
        kmeans.compute_centroids(vectors, left_centroid, right_centroid, pin_left_centroid);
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
        let mut target_metadata =
            PartitionMetadata::new_ready(source_metadata.level, centroid.clone());
        target_metadata
            .state_details
            .make_updating(source_partition_key);

        match self
            .index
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
            Err(store_error::Error::ConditionFailed) => {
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
                // TODO: Use parent state to identify alternate insert partition.
                return Err(FixupError::Aborted(
                    "skipping add to parent partition".to_string(),
                ));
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
        let mut to_get = [PartitionMetadataToGet::new(partition_key)];
        self.index
            .store
            .try_get_partition_metadata(&mut to_get)
            .await
            .map_err(map_store_error)?;
        Ok(to_get[0].get_metadata())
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
        match self.index.distance_metric() {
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

    /// Adds vectors to a partition, validating input lengths and partition
    /// state.
    async fn add_to_partition(
        &self,
        partition_key: PartitionKey,
        vectors: &[Vector],
        child_keys: &[ChildKey],
        expected: &PartitionMetadata,
    ) -> FixupResult<bool> {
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
        let added = self
            .index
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
    use tokio::time::sleep;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::{
        fixup::processor::FixupProcessor,
        index::{Context, Index, IndexOptions, SearchOptions},
        kv_client_mock::MockKvTxnClient,
        kvstore::KvStore,
        partition::ROOT_KEY,
        partition_meta::{LEAF_LEVEL, SECOND_LEVEL},
        search_set::SearchSet,
        store::Store,
    };

    async fn new_mock_store() -> Arc<KvStore> {
        let mock_client = MockKvTxnClient::new();
        let store = KvStore::new(Box::new(mock_client), 1, 1, 1, 1)
            .await
            .unwrap();
        Arc::new(store)
    }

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

        let store = new_mock_store().await;
        // Create root partition
        let root_meta = PartitionMetadata::new_ready(LEAF_LEVEL, Vector::copy_from_f32(&[0.0]));
        store
            .try_create_empty_partition(ROOT_KEY, &root_meta)
            .await
            .unwrap();

        let index = Index::new(store.clone(), 1, DistanceMetric::L2Squared, 0, options)
            .await
            .unwrap();
        const SEED: u64 = 42;
        let fp = Arc::new(FixupProcessor::new(
            shutdown,
            Arc::downgrade(&index),
            SEED,
            deterministic,
        ));
        let worker = FixupWorker::new(fp);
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
            store
                .try_add_to_partition(p_key, &vectors, &child_keys, &metadata)
                .await
                .unwrap();
        }

        (p_key, metadata)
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
        store
            .run_transaction_typed({
                let index = index.clone();
                move |txn| {
                    Box::pin(async move {
                        let mut ctx = Context::new(
                            txn,
                            DistanceMetric::L2Squared,
                            LEAF_LEVEL,
                            SearchOptions::default(),
                        );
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
        for _ in 0..64 {
            let partition = store.try_get_partition(partition_key).await.unwrap();
            if partition.metadata().state_details.state == desired {
                return;
            }
            sleep(worker.index.options.stalled_op_timeout).await;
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
                        let mut ctx = Context::new(
                            txn,
                            DistanceMetric::L2Squared,
                            LEAF_LEVEL,
                            SearchOptions::new(64),
                        );
                        let mut search_set = SearchSet::new();
                        search_set.max_results = 1024;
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
        let state = split_partition.metadata().state_details.clone();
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
        let state = split_partition.metadata().state_details.clone();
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
        let state = source.metadata().state_details.clone();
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
            matches!(res, Err(FixupError::Aborted(_))),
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
        let mut worker2 = FixupWorker::new(ctx.worker.fp.clone());
        tokio::time::sleep(Duration::from_millis(10)).await;
        worker2.single_step = false;
        let res = worker2.do_split_partition(ROOT_KEY, p_key).await;
        assert!(res.is_ok(), "resumed split should complete: {:?}", res);
    }

    #[tokio::test]
    async fn test_add_to_partition_rejects_disallowed_state() {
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
}
