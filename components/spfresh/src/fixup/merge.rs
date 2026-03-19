// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::HashMap;

use rand::Rng;
use slog_global::{debug, info};
use tokio::time::sleep;

use crate::{
    DistanceMetric,
    childkey::ChildKey,
    fixup::worker::{FixupError, FixupResult, FixupWorker, map_store_error},
    partition::{Partition, ROOT_KEY},
    partition_meta::{LEAF_LEVEL, PartitionKey, PartitionMetadata, PartitionState},
    store::{MoveSourceBatch, PartitionMetadataToGet},
    store_error,
    vector::{dot, l2_squared, norm},
};

struct MergeSiblings {
    source_is_child: bool,
    metadata: Vec<(PartitionKey, PartitionMetadata)>,
}

fn map_retryable_store_error(err: store_error::Error) -> FixupError {
    match err {
        store_error::Error::ConditionFailed(reason) => FixupError::RetryableAborted(reason),
        other => map_store_error(other),
    }
}

impl FixupWorker {
    /// Starts or continues a merge fixup for `partition_key`.
    ///
    /// Merges are only supported for non-root partitions. Retryable metadata
    /// conflicts are retried with backoff so another worker can continue a
    /// stalled merge under concurrent foreground traffic.
    pub async fn merge_partition(
        &mut self,
        parent_partition_key: PartitionKey,
        partition_key: PartitionKey,
    ) -> FixupResult<()> {
        const MAX_RETRIES: usize = 3;

        let mut retries = 0;
        loop {
            let res = self
                .do_merge_partition(parent_partition_key, partition_key)
                .await;
            match res {
                Ok(()) => return Ok(()),
                Err(FixupError::RetryableAborted(reason)) => {
                    if !self.single_step && retries < MAX_RETRIES {
                        retries += 1;
                        crate::metrics::SPFRESH_FIXUP_RETRY_TOTAL
                            .with_label_values(&["merge"])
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
                            "merge_partition retrying after abort (partition={}, attempt={}/{}, backoff={:?}, reason={})",
                            partition_key, retries, MAX_RETRIES, backoff, reason
                        );
                        sleep(backoff).await;
                        continue;
                    }

                    crate::metrics::SPFRESH_FIXUP_ABORTED_TOTAL
                        .with_label_values(&["merge", "retryable_aborted"])
                        .inc();
                    info!(
                        "merge_partition aborted for partition {}: {}",
                        partition_key, reason
                    );
                    return Ok(());
                }
                Err(FixupError::Aborted(e)) => {
                    crate::metrics::SPFRESH_FIXUP_ABORTED_TOTAL
                        .with_label_values(&["merge", "aborted"])
                        .inc();
                    info!(
                        "merge_partition aborted for partition {}: {}",
                        partition_key, e
                    );
                    return Ok(());
                }
                Err(e) => return Err(e),
            }
        }
    }

    async fn do_merge_partition(
        &mut self,
        parent_partition_key: PartitionKey,
        partition_key: PartitionKey,
    ) -> FixupResult<()> {
        if partition_key == ROOT_KEY {
            return Err(FixupError::Aborted(
                "root partitions cannot be merged".to_string(),
            ));
        }
        if parent_partition_key == 0 {
            return Err(FixupError::Aborted(
                "merge requires a valid parent partition".to_string(),
            ));
        }

        let Some(mut source_partition) = self.get_partition(partition_key).await? else {
            return Ok(());
        };
        let source_level = source_partition.level();
        let source_state = source_partition.metadata().state_details.state;

        match source_state {
            PartitionState::Ready => {
                let siblings = self
                    .load_merge_siblings(parent_partition_key, partition_key)
                    .await?;
                if !siblings.source_is_child {
                    if source_partition.count() == 0 {
                        return Ok(());
                    }
                    return Err(FixupError::Aborted(format!(
                        "partition {} is no longer a child of parent partition {}",
                        partition_key, parent_partition_key
                    )));
                }
                let Some(ready_sibling_key) =
                    siblings
                        .metadata
                        .iter()
                        .find_map(|(sibling_key, metadata)| {
                            (metadata.level == source_level
                                && metadata.state_details.state == PartitionState::Ready)
                                .then_some(*sibling_key)
                        })
                else {
                    return Err(FixupError::Aborted(format!(
                        "partition {} has no ready sibling to merge into",
                        partition_key
                    )));
                };

                self.upgrade_index()?
                    .store
                    .try_start_merge(
                        partition_key,
                        source_partition.metadata(),
                        ready_sibling_key,
                    )
                    .await
                    .map_err(map_retryable_store_error)?;

                info!(
                    "started merge of partition {} using ready sibling {}",
                    partition_key, ready_sibling_key
                );
                if self.single_step {
                    return Err(FixupError::Aborted(
                        "starting merge in single-step mode".to_string(),
                    ));
                }

                source_partition = self.get_partition(partition_key).await?.ok_or_else(|| {
                    FixupError::Aborted(format!(
                        "partition {} disappeared after starting merge",
                        partition_key
                    ))
                })?;
            }
            PartitionState::Merging => {}
            other => {
                return Err(FixupError::Aborted(format!(
                    "cannot merge partition {} in state {}",
                    partition_key, other
                )));
            }
        }

        let siblings = self
            .load_merge_siblings(parent_partition_key, partition_key)
            .await?;
        if !siblings.source_is_child {
            if source_partition.count() == 0 {
                return Ok(());
            }
            return Err(FixupError::Aborted(format!(
                "partition {} is no longer a child of parent partition {}",
                partition_key, parent_partition_key
            )));
        }

        if source_partition.count() > 0 {
            let moved = self
                .move_vectors_to_siblings(partition_key, &source_partition, &siblings.metadata)
                .await?;
            if moved == 0 {
                return Err(FixupError::Aborted(format!(
                    "partition {} has no addable sibling available for merge",
                    partition_key
                )));
            }

            source_partition = self.get_partition(partition_key).await?.ok_or_else(|| {
                FixupError::Aborted(format!(
                    "partition {} disappeared while merging",
                    partition_key
                ))
            })?;
            if source_partition.count() > 0 {
                return Err(FixupError::Aborted(format!(
                    "partition {} still contains {} vectors after merge step",
                    partition_key,
                    source_partition.count()
                )));
            }
        }

        self.remove_from_parent(parent_partition_key, partition_key)
            .await?;
        Ok(())
    }

    async fn load_merge_siblings(
        &self,
        parent_partition_key: PartitionKey,
        source_partition_key: PartitionKey,
    ) -> FixupResult<MergeSiblings> {
        let Some(parent_partition) = self.get_partition(parent_partition_key).await? else {
            return Err(FixupError::Aborted(format!(
                "parent partition {} not found",
                parent_partition_key
            )));
        };

        let mut sibling_keys = Vec::new();
        let mut source_is_child = false;
        for child_key in parent_partition.child_keys() {
            match child_key {
                ChildKey::PartitionKey(partition_key) if *partition_key == source_partition_key => {
                    source_is_child = true;
                }
                ChildKey::PartitionKey(partition_key) => sibling_keys.push(*partition_key),
                ChildKey::VectorKey(_) => {}
            }
        }

        if sibling_keys.is_empty() {
            return Ok(MergeSiblings {
                source_is_child,
                metadata: Vec::new(),
            });
        }

        let index = self.upgrade_index()?;
        let mut to_get: Vec<_> = sibling_keys
            .iter()
            .copied()
            .map(PartitionMetadataToGet::new)
            .collect();
        index
            .store
            .try_get_partition_metadata(&mut to_get)
            .await
            .map_err(map_store_error)?;

        let metadata = to_get
            .into_iter()
            .filter_map(|mut to_get| {
                let metadata = to_get.take_metadata();
                (metadata.state_details.state != PartitionState::Missing)
                    .then_some((to_get.key, metadata))
            })
            .collect();

        Ok(MergeSiblings {
            source_is_child,
            metadata,
        })
    }

    async fn move_vectors_to_siblings(
        &mut self,
        source_partition_key: PartitionKey,
        source_partition: &Partition,
        siblings: &[(PartitionKey, PartitionMetadata)],
    ) -> FixupResult<usize> {
        let index = self.upgrade_index()?;
        let metric = index.distance_metric();

        let mut moves_by_target: HashMap<PartitionKey, Vec<ChildKey>> = HashMap::new();
        if source_partition.level() == LEAF_LEVEL {
            let vectors = self
                .get_original_vectors(source_partition.child_keys())
                .await?;
            for (vector, child_key) in vectors.iter().zip(source_partition.child_keys().iter()) {
                let mut best_target = None;
                let mut best_distance = f64::INFINITY;
                for (sibling_key, metadata) in siblings {
                    if metadata.level != source_partition.level()
                        || !metadata.state_details.state.allow_add()
                    {
                        continue;
                    }

                    let distance = match metric {
                        DistanceMetric::L2Squared => {
                            l2_squared(vector.as_ref(), metadata.centroid.as_ref())
                        }
                        DistanceMetric::InnerProduct | DistanceMetric::Cosine => {
                            let mut distance = -dot(vector.as_ref(), metadata.centroid.as_ref());
                            let centroid_norm = norm(metadata.centroid.as_ref());
                            if centroid_norm != 0.0 {
                                distance /= centroid_norm;
                            }
                            if metric == DistanceMetric::Cosine {
                                distance += 1.0;
                            }
                            distance
                        }
                    };
                    if distance < best_distance {
                        best_distance = distance;
                        best_target = Some(*sibling_key);
                    }
                }

                if let Some(target_partition_key) = best_target {
                    moves_by_target
                        .entry(target_partition_key)
                        .or_default()
                        .push(child_key.clone());
                }
            }
        } else {
            let vectors = source_partition.vectors();
            for (vector, child_key) in vectors.iter().zip(source_partition.child_keys().iter()) {
                let mut best_target = None;
                let mut best_distance = f64::INFINITY;
                for (sibling_key, metadata) in siblings {
                    if metadata.level != source_partition.level()
                        || !metadata.state_details.state.allow_add()
                    {
                        continue;
                    }

                    let distance = match metric {
                        DistanceMetric::L2Squared => {
                            l2_squared(vector.as_ref(), metadata.centroid.as_ref())
                        }
                        DistanceMetric::InnerProduct | DistanceMetric::Cosine => {
                            let mut distance = -dot(vector.as_ref(), metadata.centroid.as_ref());
                            let centroid_norm = norm(metadata.centroid.as_ref());
                            if centroid_norm != 0.0 {
                                distance /= centroid_norm;
                            }
                            if metric == DistanceMetric::Cosine {
                                distance += 1.0;
                            }
                            distance
                        }
                    };
                    if distance < best_distance {
                        best_distance = distance;
                        best_target = Some(*sibling_key);
                    }
                }

                if let Some(target_partition_key) = best_target {
                    moves_by_target
                        .entry(target_partition_key)
                        .or_default()
                        .push(child_key.clone());
                }
            }
        }

        let mut moved_total = 0usize;
        let mut batches: Vec<_> = moves_by_target.into_iter().collect();
        batches.sort_by_key(|(partition_key, _)| *partition_key);
        for (target_partition_key, child_keys) in batches {
            let Some(target_metadata) = siblings.iter().find_map(|(sibling_key, metadata)| {
                (*sibling_key == target_partition_key).then_some(metadata)
            }) else {
                return Err(FixupError::Aborted(format!(
                    "missing metadata for merge target {}",
                    target_partition_key
                )));
            };

            let moved = index
                .store
                .try_move_vectors_multi_source(
                    target_partition_key,
                    &[MoveSourceBatch {
                        source_partition_key,
                        child_keys: &child_keys,
                    }],
                    target_metadata,
                )
                .await
                .map_err(map_retryable_store_error)?;
            if moved == 0 {
                continue;
            }

            moved_total = moved_total.saturating_add(moved);
            debug!(
                "moved {} vectors from partition {} to partition {} during merge",
                moved, source_partition_key, target_partition_key
            );
            if self.single_step {
                return Err(FixupError::Aborted(
                    "moving vectors in single-step mode".to_string(),
                ));
            }
        }

        Ok(moved_total)
    }

    async fn remove_from_parent(
        &mut self,
        parent_partition_key: PartitionKey,
        partition_key: PartitionKey,
    ) -> FixupResult<()> {
        let parent_metadata = self
            .get_partition(parent_partition_key)
            .await?
            .ok_or_else(|| {
                FixupError::Aborted(format!(
                    "parent partition {} not found while finalizing merge",
                    parent_partition_key
                ))
            })?
            .metadata()
            .clone();

        let removed = self
            .upgrade_index()?
            .store
            .try_remove_from_partition(
                parent_partition_key,
                &[ChildKey::PartitionKey(partition_key)],
                &parent_metadata,
            )
            .await
            .map_err(map_retryable_store_error)?;
        if removed {
            info!(
                "removed merged partition {} from parent {}",
                partition_key, parent_partition_key
            );
            if self.single_step {
                return Err(FixupError::Aborted(
                    "removing merged partition from parent in single-step mode".to_string(),
                ));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use bytes::Bytes;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::{
        DistanceMetric, Vector, VectorRef,
        fixup::processor::FixupProcessor,
        index::{Context, Index, IndexOptions},
        kvstore::KvStore,
        partition_meta::{LEAF_LEVEL, SECOND_LEVEL},
        store::Store,
        test_util::{
            new_mock_store_arc, partition_has_vector_key, put_base_table_vector_rows_for_partition,
        },
    };

    struct TestContext {
        index: Arc<Index>,
        worker: FixupWorker,
        root_metadata: PartitionMetadata,
        store: Arc<KvStore>,
    }

    async fn setup_test_context(base_beam_size: usize) -> TestContext {
        let shutdown = CancellationToken::new();
        let mut options = IndexOptions::new_deterministic(true, 1);
        options.base_beam_size = base_beam_size;
        options.max_partition_size = 16;
        options.min_partition_size = 2;
        options.stalled_op_timeout = Duration::from_millis(5);

        let store = new_mock_store_arc(1).await;
        let root_metadata =
            PartitionMetadata::new_ready(SECOND_LEVEL, Vector::copy_from_f32(&[5.0]));
        store
            .try_create_empty_partition(ROOT_KEY, &root_metadata)
            .await
            .unwrap();

        let index = Index::new(store.clone(), 1, DistanceMetric::L2Squared, 0, options, 1)
            .await
            .unwrap();
        let fp = Arc::new(FixupProcessor::new(
            shutdown,
            Arc::downgrade(&index),
            42,
            true,
            index.options.max_fixups,
        ));
        let worker = FixupWorker::new(fp).expect("index should still be alive");

        TestContext {
            index,
            worker,
            root_metadata,
            store,
        }
    }

    async fn create_child_partition(
        ctx: &TestContext,
        centroid: f32,
        vector_values: &[u8],
    ) -> (PartitionKey, PartitionMetadata) {
        let partition_key = ctx.store.make_partition_key().await.unwrap();
        let metadata = PartitionMetadata::new_ready(LEAF_LEVEL, Vector::copy_from_f32(&[centroid]));
        ctx.store
            .try_create_empty_partition(partition_key, &metadata)
            .await
            .unwrap();

        if !vector_values.is_empty() {
            let mut vectors = Vec::with_capacity(vector_values.len());
            let mut child_keys = Vec::with_capacity(vector_values.len());
            for value in vector_values {
                vectors.push(Vector::copy_from_f32(&[*value as f32]));
                child_keys.push(ChildKey::VectorKey(Bytes::from(vec![*value])));
            }
            put_base_table_vector_rows_for_partition(
                ctx.store.as_ref(),
                1,
                vectors.as_slice(),
                child_keys.as_slice(),
            )
            .await
            .unwrap();
            ctx.store
                .try_add_to_partition(partition_key, &vectors, &child_keys, &metadata)
                .await
                .unwrap();
        }

        ctx.store
            .try_add_to_partition(
                ROOT_KEY,
                std::slice::from_ref(&metadata.centroid),
                &[ChildKey::PartitionKey(partition_key)],
                &ctx.root_metadata,
            )
            .await
            .unwrap();

        (partition_key, metadata)
    }

    #[tokio::test]
    async fn test_merge_partition_requires_ready_sibling() {
        let mut ctx = setup_test_context(1).await;
        let (source_key, _) = create_child_partition(&ctx, 1.0, &[1]).await;
        let (sibling_key, sibling_metadata) = create_child_partition(&ctx, 9.0, &[]).await;

        let mut sibling_not_ready = sibling_metadata.clone();
        sibling_not_ready.state_details.make_splitting(10, 11);
        ctx.store
            .try_update_partition_metadata(sibling_key, &sibling_not_ready, &sibling_metadata)
            .await
            .unwrap();

        let res = ctx.worker.do_merge_partition(ROOT_KEY, source_key).await;
        assert!(matches!(res, Err(FixupError::Aborted(_))));

        let source_partition = ctx.store.try_get_partition(source_key).await.unwrap();
        assert_eq!(
            source_partition.metadata().state_details.state,
            PartitionState::Ready
        );
    }

    #[tokio::test]
    async fn test_merge_partition_moves_vectors_to_closest_siblings_and_detaches_source() {
        let mut ctx = setup_test_context(1).await;
        let (left_key, _) = create_child_partition(&ctx, 1.0, &[]).await;
        let (source_key, _) = create_child_partition(&ctx, 5.0, &[2, 8]).await;
        let (right_key, _) = create_child_partition(&ctx, 9.0, &[]).await;

        ctx.worker
            .merge_partition(ROOT_KEY, source_key)
            .await
            .unwrap();

        let left_partition = ctx.store.try_get_partition(left_key).await.unwrap();
        assert!(partition_has_vector_key(&left_partition, &[2]));
        assert!(!partition_has_vector_key(&left_partition, &[8]));

        let right_partition = ctx.store.try_get_partition(right_key).await.unwrap();
        assert!(partition_has_vector_key(&right_partition, &[8]));
        assert!(!partition_has_vector_key(&right_partition, &[2]));

        let source_partition = ctx.store.try_get_partition(source_key).await.unwrap();
        assert_eq!(source_partition.count(), 0);
        assert_eq!(
            source_partition.metadata().state_details.state,
            PartitionState::Merging
        );

        let root_partition = ctx.store.try_get_partition(ROOT_KEY).await.unwrap();
        assert!(
            !root_partition
                .child_keys()
                .contains(&ChildKey::PartitionKey(source_key))
        );
    }

    #[tokio::test]
    async fn test_merge_partition_ready_state_requires_correct_parent() {
        let mut ctx = setup_test_context(1).await;
        let (source_key, _) = create_child_partition(&ctx, 1.0, &[1]).await;

        let other_parent_key = ctx.store.make_partition_key().await.unwrap();
        let other_parent_metadata =
            PartitionMetadata::new_ready(SECOND_LEVEL, Vector::copy_from_f32(&[7.0]));
        ctx.store
            .try_create_empty_partition(other_parent_key, &other_parent_metadata)
            .await
            .unwrap();

        let sibling_key = ctx.store.make_partition_key().await.unwrap();
        let sibling_metadata =
            PartitionMetadata::new_ready(LEAF_LEVEL, Vector::copy_from_f32(&[9.0]));
        ctx.store
            .try_create_empty_partition(sibling_key, &sibling_metadata)
            .await
            .unwrap();

        ctx.store
            .try_add_to_partition(
                other_parent_key,
                std::slice::from_ref(&sibling_metadata.centroid),
                &[ChildKey::PartitionKey(sibling_key)],
                &other_parent_metadata,
            )
            .await
            .unwrap();

        let res = ctx
            .worker
            .do_merge_partition(other_parent_key, source_key)
            .await;
        assert!(matches!(res, Err(FixupError::Aborted(_))));

        let source_partition = ctx.store.try_get_partition(source_key).await.unwrap();
        assert_eq!(
            source_partition.metadata().state_details.state,
            PartitionState::Ready
        );
    }

    #[tokio::test]
    async fn test_merge_partition_single_step_progression() {
        let mut ctx = setup_test_context(1).await;
        let (_target_key, _) = create_child_partition(&ctx, 9.0, &[]).await;
        let (source_key, _) = create_child_partition(&ctx, 1.0, &[1]).await;

        ctx.worker.single_step = true;

        let res = ctx.worker.do_merge_partition(ROOT_KEY, source_key).await;
        assert!(matches!(res, Err(FixupError::Aborted(_))));
        let source_partition = ctx.store.try_get_partition(source_key).await.unwrap();
        assert_eq!(
            source_partition.metadata().state_details.state,
            PartitionState::Merging
        );
        assert_eq!(source_partition.count(), 1);

        let res = ctx.worker.do_merge_partition(ROOT_KEY, source_key).await;
        assert!(matches!(res, Err(FixupError::Aborted(_))));
        let source_partition = ctx.store.try_get_partition(source_key).await.unwrap();
        assert_eq!(source_partition.count(), 0);

        let res = ctx.worker.do_merge_partition(ROOT_KEY, source_key).await;
        assert!(matches!(res, Err(FixupError::Aborted(_))));
        let root_partition = ctx.store.try_get_partition(ROOT_KEY).await.unwrap();
        assert!(
            !root_partition
                .child_keys()
                .contains(&ChildKey::PartitionKey(source_key))
        );
    }

    #[tokio::test]
    async fn test_search_for_insert_falls_back_from_merging_partition() {
        let ctx = setup_test_context(1).await;
        let (_target_key, _) = create_child_partition(&ctx, 9.0, &[]).await;
        let (source_key, source_metadata) = create_child_partition(&ctx, 1.0, &[1]).await;

        let mut merging_metadata = source_metadata.clone();
        merging_metadata.state_details.make_merging();
        ctx.store
            .try_update_partition_metadata(source_key, &merging_metadata, &source_metadata)
            .await
            .unwrap();

        let result = ctx
            .store
            .run_transaction_typed({
                let index = ctx.index.clone();
                move |txn| {
                    Box::pin(async move {
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
                        index
                            .search_for_insert(&mut ctx, crate::VectorRef::from_f32(&[1.0]))
                            .await
                    })
                }
            })
            .await
            .unwrap();

        assert_ne!(result.child_key, ChildKey::PartitionKey(source_key));
    }

    #[tokio::test]
    async fn test_delete_can_remove_vector_from_merging_partition() {
        let ctx = setup_test_context(1).await;
        let (_target_key, _) = create_child_partition(&ctx, 9.0, &[]).await;
        let (source_key, source_metadata) = create_child_partition(&ctx, 1.0, &[1]).await;

        let mut merging_metadata = source_metadata.clone();
        merging_metadata.state_details.make_merging();
        ctx.store
            .try_update_partition_metadata(source_key, &merging_metadata, &source_metadata)
            .await
            .unwrap();

        let deleted = ctx
            .store
            .run_transaction_typed({
                let index = ctx.index.clone();
                move |txn| {
                    Box::pin(async move {
                        let mut ctx = Context::new(txn, DistanceMetric::L2Squared, LEAF_LEVEL);
                        index
                            .delete(&mut ctx, VectorRef::from_f32(&[1.0]), Bytes::from(vec![1]))
                            .await
                    })
                }
            })
            .await
            .unwrap();

        assert!(deleted);
        let source_partition = ctx.store.try_get_partition(source_key).await.unwrap();
        assert_eq!(source_partition.count(), 0);
    }
}
