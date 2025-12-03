// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use crate::{
    Vector,
    childkey::ChildKey,
    index::{Context, Index},
    partition::ROOT_KEY,
    partition_meta::{
        INVALID_KEY, INVALID_LEVEL, LEAF_LEVEL, Level, PartitionKey, PartitionState,
        PartitionStateDetails,
    },
    search_set::{SearchResult, SearchResults, SearchSet},
    store::PartitionToSearch,
    store_error::{Error, Result},
};

/// Searcher contains the core search logic for a K-means tree. It begins at the
/// root and proceeds downwards, breadth-first. At each level of the tree, it
/// searches the subset of partitions that have centroids nearest to the query
/// vector. Using estimated distance calculations, the search finds the nearest
/// vectors within these partitions. If at an interior level, these data vectors
/// are the centroids in the next level down, and the search continues there. If
/// at the leaf level, then these data vectors are the the original vectors that
/// were inserted into the tree.
///
/// Searcher offers a pull iterator model that returns results in batches sorted
/// by distance, with duplicates removed. However, this is only a partial order;
/// while vectors in earlier batches tend to have lower distances than those in
/// later batches, the distances across batches can overlap and duplicates can
/// appear across batches. Batches can be of different sizes, even empty.
///
/// To use the Searcher, the caller should first call Init with a target search
/// set. Then, the caller repeatedly calls Next to get the next batch. The best
/// results from the batch are added to the search set and can be retrieved by
/// repeated calls to the search set's Pop methods. The size of each batch is a
/// function of the search beam size. The search set always retains enough
/// results to respect the MaxResults and MaxExtraResults settings (i.e. enough
/// for at least one call to PopResults), but often is able to keep more.
///
/// The iterator model is:
/// - Call `init()` once before searching.
/// - Repeatedly call `next(...)` to produce the next batch.
/// - After each successful `next`, call `SearchSet::pop_*` methods to retrieve
///   the best results available so far.
#[derive(Default)]
pub struct Searcher {
    levels: Vec<LevelSearcher>,
}

impl Searcher {
    /// Prepares the searcher for a new search, preserving allocated memory.
    pub fn init(&mut self) {
        self.levels.clear();
    }

    /// Adds the next batch of results into `search_set`.
    /// Returns `Ok(false)` once no more batches are available.
    pub async fn next(
        &mut self,
        idx: &Index,
        ctx: &mut Context<'_>,
        search_set: &mut SearchSet,
    ) -> Result<bool> {
        if self.levels.is_empty() {
            let mut root = LevelSearcher::new_root(ctx, search_set);
            self.search_root(idx, ctx, search_set, &mut root).await?;

            if root.level != ctx.level {
                // Only results produced at `ctx.level` are returned to the caller. Drop vectors
                // from the root routing results to avoid carrying centroid copies through
                // intermediate levels.
                for candidate in root.search_set.candidates_mut() {
                    candidate.vector = None;
                }
            }

            if ctx.level > root.level {
                // Insert path for a single-leaf tree: return the root partition
                // key without scanning leaf vectors.
                if root.level != ctx.level - 1 {
                    return Err(Error::Other(Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        format!("invalid target level {}", ctx.level),
                    ))));
                }
                let vector = if search_set.include_vectors {
                    Some(
                        match ctx
                            .txn
                            .get_partition_metadata(ROOT_KEY, false /* for_update */)
                            .await
                        {
                            Ok(metadata) => metadata.centroid,
                            Err(Error::PartitionNotFound) => {
                                Vector::copy_from_f32(ctx.query.transformed().data())
                            }
                            Err(e) => return Err(e),
                        },
                    )
                } else {
                    None
                };
                search_set.add(SearchResult {
                    query_distance: 0.0,
                    error_bound: 0.0,
                    centroid_distance: 0.0,
                    parent_partition_key: INVALID_KEY,
                    child_key: ChildKey::PartitionKey(ROOT_KEY),
                    vector,
                });

                root.beam_size = 1;
                self.levels.push(root);
                return Ok(true);
            }

            let n = (root.level.checked_sub(ctx.level).ok_or_else(|| {
                Error::Other(Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "target level cannot be above root level",
                )))
            })? as usize)
                + 1;

            self.levels.reserve(n);
            self.levels.push(root);
            for i in 1..n {
                let parent_level = self.levels[i - 1].level;
                self.levels
                    .push(LevelSearcher::new_child(parent_level - 1, ctx, search_set));
            }
        }

        let last_idx = self.levels.len() - 1;
        let ok = self.next_batch(idx, ctx, search_set, last_idx).await?;
        if !ok {
            return Ok(false);
        }

        // Move the batch candidates into the target search set, with no rerank.
        let batch_set = &mut self.levels[last_idx].search_set;
        search_set.append_set(batch_set);

        Ok(true)
    }

    /// Searches the root partition to seed traversal and discover the root
    /// level.
    async fn search_root(
        &mut self,
        idx: &Index,
        ctx: &mut Context<'_>,
        search_set: &mut SearchSet,
        root: &mut LevelSearcher,
    ) -> Result<()> {
        let root_result = SearchResult {
            query_distance: 0.0,
            error_bound: 0.0,
            centroid_distance: 0.0,
            parent_partition_key: INVALID_KEY,
            child_key: ChildKey::PartitionKey(ROOT_KEY),
            vector: None,
        };

        let level = search_child_partitions(
            idx,
            ctx,
            search_set,
            root,
            std::slice::from_ref(&root_result),
        )
        .await?;
        if level == INVALID_LEVEL && ctx.for_insert {
            // Root metadata is missing (empty index). Insert routing does not
            // need root metadata because the write phase will create it when
            // locking root metadata for update. Treat this as a single-leaf
            // tree to route inserts to the root partition.
            //
            // NOTE: This keeps insert routing lock-free and avoids taking a
            // redundant root-metadata lock during the routing phase.
            root.search_set.clear();
            root.level = LEAF_LEVEL;
            return Ok(());
        }
        let root_state = ctx
            .temp_to_search
            .first()
            .map(|to_search| to_search.state_details.clone())
            .unwrap_or_default();
        if root_state.state != PartitionState::Ready {
            handle_non_ready_root(idx, ctx, search_set, root, &root_state, level).await?;
        }
        root.level = level;
        Ok(())
    }

    /// Produces the next batch of candidates for `level_idx`, pulling from
    /// parent levels as needed.
    fn next_batch<'a>(
        &'a mut self,
        idx: &'a Index,
        ctx: &'a mut Context<'_>,
        search_set: &'a mut SearchSet,
        level_idx: usize,
    ) -> crate::store::BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            if level_idx == 0 {
                // Root level: only a single batch.
                if self.levels[0].beam_size != 0 {
                    return Ok(false);
                } else if self.levels[0].level == INVALID_LEVEL {
                    return Err(Error::Other(Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "expected root level to be discovered before NextBatch",
                    ))));
                }
                self.levels[0].beam_size = 1;
                return Ok(true);
            }

            let first_batch = self.levels[level_idx].beam_size == 0;
            self.levels[level_idx].search_set.clear();

            if first_batch {
                if self.next_batch(idx, ctx, search_set, level_idx - 1).await? {
                    let popped = {
                        let parent = &mut self.levels[level_idx - 1];
                        parent.search_set.pop_results()
                    };
                    let filtered = {
                        let child = &self.levels[level_idx];
                        child.filter_partitions(popped)
                    };

                    let child_level = self.levels[level_idx].level;
                    let beam_size =
                        scaled_beam_size(child_level, ctx.options.base_beam_size as f64);
                    let child = &mut self.levels[level_idx];
                    child.parent_results = filtered;
                    child.beam_size = beam_size;
                } else {
                    return Ok(false);
                }
            } else {
                // If we don't have enough parent results to fill the beam size,
                // pull more from the parent (possibly advancing the parent).
                while self.levels[level_idx].parent_results.len() < self.levels[level_idx].beam_size
                {
                    let popped = {
                        let parent = &mut self.levels[level_idx - 1];
                        parent.search_set.pop_results()
                    };
                    if popped.is_empty() {
                        if !self.next_batch(idx, ctx, search_set, level_idx - 1).await? {
                            break;
                        } else {
                            continue;
                        }
                    }
                    let filtered = {
                        let child = &mut self.levels[level_idx];
                        child.filter_partitions(popped)
                    };
                    self.levels[level_idx].parent_results.extend(filtered);
                }

                if self.levels[level_idx].parent_results.is_empty() {
                    // No more partitions to search at this level.
                    return Ok(false);
                }
            }

            let batch_parent_results: SearchResults = {
                let child = &mut self.levels[level_idx];
                let take = child.beam_size.min(child.parent_results.len());
                child.parent_results.drain(..take).collect()
            };

            if batch_parent_results.is_empty() {
                // Empty batch is allowed.
                return Ok(true);
            }

            let expected_level = self.levels[level_idx].level;
            let actual_level = search_child_partitions(
                idx,
                ctx,
                search_set,
                &mut self.levels[level_idx],
                &batch_parent_results,
            )
            .await?;
            if expected_level != INVALID_LEVEL
                && actual_level != INVALID_LEVEL
                && expected_level != actual_level
            {
                return Err(Error::Other(Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "search returned unexpected level {}, expected {}",
                        actual_level, expected_level
                    ),
                ))));
            }

            Ok(true)
        })
    }
}

enum FixupRequest {
    Split {
        parent_partition_key: PartitionKey,
        partition_key: PartitionKey,
    },
    Merge {
        parent_partition_key: PartitionKey,
        partition_key: PartitionKey,
    },
}

/// Updates search stats, prunes candidates, and determines fixups based on the
/// searched partitions.
fn process_search_results(
    idx: &Index,
    ctx: &Context<'_>,
    global_search_set: &mut SearchSet,
    level_searcher: &mut LevelSearcher,
    parent_results: &[SearchResult],
) -> Result<(Level, Vec<FixupRequest>)> {
    let mut level = level_searcher.level;
    let mut fixups = Vec::new();

    for (i, to_search) in ctx.temp_to_search.iter().enumerate() {
        let partition_key = to_search.key;
        let count = to_search.count;

        if level == INVALID_LEVEL {
            level = to_search.level;
        } else if to_search.level != INVALID_LEVEL && to_search.level != level {
            return Err(Error::Other(Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "level mismatch: got {}, expected {}",
                    to_search.level, level
                ),
            ))));
        }

        if to_search.level != INVALID_LEVEL {
            global_search_set.stats.searched_partition(level, count);
        }

        // If searching for vector to delete, skip partitions that don't need vectors
        // deleted from them (because they are draining or deleting). This is not
        // possible to do here for the insert case, because we do not actually search
        // the partition in which to insert; we only search its parent and never get the
        // metadata for the insert partition itself.
        if ctx.for_delete && ctx.level == level && to_search.state_details.state.can_skip_remove() {
            level_searcher.search_set.remove_by_parent(partition_key);
        }

        if ctx.options.allow_fixups {
            let state = &to_search.state_details;
            let need_split = count > idx.options.max_partition_size
                || state.maybe_split_stalled(idx.options.stalled_op_timeout);
            // let mut need_merge = count < idx.options.min_partition_size
            //     && parent_results.len() > 1
            //     && state.state.allow_merge();
            // need_merge = need_merge ||
            // state.maybe_merge_stalled(idx.options.stalled_op_timeout);
            // TODO: support merge
            let need_merge = false;

            if need_split {
                fixups.push(FixupRequest::Split {
                    parent_partition_key: parent_results[i].parent_partition_key,
                    partition_key,
                });
            } else if need_merge {
                fixups.push(FixupRequest::Merge {
                    parent_partition_key: parent_results[i].parent_partition_key,
                    partition_key,
                });
            }
        }
    }

    level_searcher.level = level;
    Ok((level, fixups))
}

/// Applies requested fixups (split/merge) in the background.
async fn apply_fixups(idx: &Index, fixups: Vec<FixupRequest>) {
    for fixup in fixups {
        match fixup {
            FixupRequest::Split {
                parent_partition_key,
                partition_key,
            } => {
                idx.add_split(parent_partition_key, partition_key, false)
                    .await;
            }
            FixupRequest::Merge {
                parent_partition_key,
                partition_key,
            } => {
                idx.add_merge(parent_partition_key, partition_key, false)
                    .await;
            }
        }
    }
}

/// Converts leaf search results back into original vector space if requested.
fn maybe_unrandomize_results(
    idx: &Index,
    level: Level,
    return_original_vectors: bool,
    search_set: &mut SearchSet,
) -> Result<()> {
    if !return_original_vectors || level != LEAF_LEVEL {
        return Ok(());
    }

    let mut scratch = Vec::<f32>::new();
    for candidate in search_set.candidates_mut() {
        if let ChildKey::VectorKey(_) = candidate.child_key {
            let child_key = candidate.child_key.clone();
            let vector = candidate.vector.as_mut().ok_or_else(|| {
                Error::Other(Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "expected leaf result vector for {:?} when unrandomizing",
                        child_key
                    ),
                )))
            })?;
            scratch.resize(vector.len(), 0.0);
            idx.unrandomize_vector(vector.as_ref(), &mut scratch)?;
            scratch = vector.replace_data(std::mem::take(&mut scratch));
        }
    }

    Ok(())
}

/// Optionally schedules fixups discovered during the search.
fn maybe_apply_fixups(idx: &Index, fixups: Vec<FixupRequest>) -> crate::store::BoxFuture<'_, ()> {
    if !fixups.is_empty() {
        Box::pin(apply_fixups(idx, fixups))
    } else {
        Box::pin(async move {})
    }
}

/// Searches the child partitions of `parent_results` and populates
/// `level_searcher.search_set`.
async fn search_child_partitions(
    idx: &Index,
    ctx: &mut Context<'_>,
    global_search_set: &mut SearchSet,
    level_searcher: &mut LevelSearcher,
    parent_results: &[SearchResult],
) -> Result<Level> {
    if parent_results.is_empty() {
        return Ok(INVALID_LEVEL);
    }

    ctx.ensure_temp_to_search_len(parent_results.len());
    for (i, parent_result) in parent_results.iter().enumerate() {
        let partition_key = match parent_result.child_key {
            ChildKey::PartitionKey(pk) => pk,
            ChildKey::VectorKey(_) => {
                return Err(Error::Other(Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "expected partition child key",
                ))));
            }
        };

        ctx.temp_to_search[i] = PartitionToSearch {
            key: partition_key,
            // For inserts, routing only needs centroids. The root may temporarily
            // be a leaf, so explicitly skip its leaf entries here.
            exclude_leaf_vectors: ctx.for_insert && partition_key == ROOT_KEY,
            level: INVALID_LEVEL,
            state_details: PartitionStateDetails::default(),
            count: 0,
        };
    }

    ctx.txn
        .search_partitions(
            &mut ctx.temp_to_search,
            ctx.query.transformed(),
            &mut level_searcher.search_set,
            ctx.distance_metric,
        )
        .await?;

    let (level, fixups) =
        process_search_results(idx, ctx, global_search_set, level_searcher, parent_results)?;
    maybe_apply_fixups(idx, fixups).await;
    let return_original_vectors = level_searcher.search_set.return_original_vectors
        && level_searcher.search_set.include_vectors;
    maybe_unrandomize_results(
        idx,
        level,
        return_original_vectors,
        &mut level_searcher.search_set,
    )?;

    Ok(level)
}

/// Builds synthetic parent results for the root split targets (if present).
async fn build_root_targets(
    root_state: &PartitionStateDetails,
) -> Result<Option<[SearchResult; 2]>> {
    let target1 = root_state.target1;
    let target2 = root_state.target2;
    if target1 == INVALID_KEY || target2 == INVALID_KEY {
        return Ok(None);
    }

    Ok(Some([
        SearchResult {
            query_distance: 0.0,
            error_bound: 0.0,
            centroid_distance: 0.0,
            parent_partition_key: ROOT_KEY,
            child_key: ChildKey::PartitionKey(target1),
            vector: None,
        },
        SearchResult {
            query_distance: 0.0,
            error_bound: 0.0,
            centroid_distance: 0.0,
            parent_partition_key: ROOT_KEY,
            child_key: ChildKey::PartitionKey(target2),
            vector: None,
        },
    ]))
}

/// Handles the root partition when it is not in the `Ready` state during
/// search.
async fn handle_non_ready_root(
    idx: &Index,
    ctx: &mut Context<'_>,
    global_search_set: &mut SearchSet,
    level_searcher: &mut LevelSearcher,
    root_state: &PartitionStateDetails,
    root_level: Level,
) -> Result<()> {
    let Some(targets) = build_root_targets(root_state).await? else {
        return Ok(());
    };

    match root_state.state {
        PartitionState::DrainingForSplit => {
            let target_level =
                search_child_partitions(idx, ctx, global_search_set, level_searcher, &targets)
                    .await?;
            if target_level != INVALID_LEVEL && target_level != root_level {
                return Err(Error::Other(Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "target partition level {} does not match root level {}",
                        target_level, root_level
                    ),
                ))));
            }
        }
        PartitionState::AddingLevel => {
            level_searcher.search_set.add(targets[0].clone());
            level_searcher.search_set.add(targets[1].clone());
        }
        _ => {}
    }

    Ok(())
}

/// Scales the beam size as the search moves up the tree.
fn scaled_beam_size(level: Level, mut beam: f64) -> usize {
    if level > LEAF_LEVEL {
        beam /= 2f64.powi((level - LEAF_LEVEL) as i32);
    }
    (beam.ceil() as usize).max(1)
}

#[derive(Clone, Default)]
struct LevelSearcher {
    level: Level,
    search_set: SearchSet,
    parent_results: SearchResults,
    beam_size: usize,
    excluded_partitions: Vec<PartitionKey>,
}

impl LevelSearcher {
    fn new_root(ctx: &Context<'_>, target: &SearchSet) -> Self {
        let mut search_set = SearchSet::new();
        search_set.include_vectors = target.include_vectors;
        search_set.return_original_vectors = target.return_original_vectors;
        search_set.max_results = target
            .max_results
            .max(ctx.options.base_beam_size.saturating_mul(2));
        search_set.max_extra_results = target.max_extra_results;

        Self {
            level: INVALID_LEVEL,
            search_set,
            parent_results: Vec::new(),
            beam_size: 0,
            excluded_partitions: Vec::new(),
        }
    }

    fn new_child(level: Level, ctx: &Context<'_>, target: &SearchSet) -> Self {
        let mut search_set = SearchSet::new();
        // Only include vectors for the results produced at the target level.
        // Intermediate levels only need keys/distances for routing.
        search_set.include_vectors = target.include_vectors && level == ctx.level;
        search_set.return_original_vectors = target.return_original_vectors;

        if level > ctx.level {
            // Interior level: return enough results to expand beam size.
            search_set.max_results = ctx.options.base_beam_size.saturating_mul(2).max(1);
        } else {
            // Last level: respect caller's requested result limits.
            search_set.max_results = target.max_results;
            search_set.max_extra_results = target.max_extra_results;
            search_set.match_key = target.match_key.clone();
            search_set.include_centroid_distances = target.include_centroid_distances;
            search_set.excluded_partitions = target.excluded_partitions.clone();
        }

        Self {
            level,
            search_set,
            parent_results: Vec::new(),
            beam_size: 0,
            excluded_partitions: if level <= ctx.level {
                target.excluded_partitions.clone()
            } else {
                Vec::new()
            },
        }
    }

    /// Filters out partitions that are explicitly excluded from the search.
    fn filter_partitions(&self, mut results: SearchResults) -> SearchResults {
        if self.excluded_partitions.is_empty() {
            return results;
        }
        results.retain(|r| match r.child_key {
            ChildKey::PartitionKey(pk) => !self.excluded_partitions.contains(&pk),
            ChildKey::VectorKey(_) => true,
        });
        results
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use bytes::Bytes;

    use super::*;
    use crate::{
        DistanceMetric, Vector, VectorRef,
        childkey::ChildKey,
        fixup::processor::FixupType,
        index::{Context, Index, IndexOptions, SearchOptions},
        kv_client_mock::MockKvTxnClient,
        kvstore::KvStore,
        partition_meta::{INVALID_KEY, LEAF_LEVEL, PartitionMetadata, SECOND_LEVEL},
        rot::{QueryVector, RandomOrthoTransformer, RotAlgorithm},
        store::Store,
    };

    async fn new_mock_store() -> Arc<KvStore> {
        let mock_client = MockKvTxnClient::new();
        let store = KvStore::new(Box::new(mock_client), 1, 1, 1, 2)
            .await
            .unwrap();
        Arc::new(store)
    }

    async fn create_leaf_partition(
        store: &Arc<KvStore>,
        centroid: &[f32],
        vectors: &[Vector],
        child_keys: &[ChildKey],
    ) -> (PartitionKey, PartitionMetadata) {
        let pk = store.make_partition_key().await.unwrap();
        let meta = PartitionMetadata::new_ready(LEAF_LEVEL, Vector::copy_from_f32(centroid));
        store.try_create_empty_partition(pk, &meta).await.unwrap();
        store
            .try_add_to_partition(pk, vectors, child_keys, &meta)
            .await
            .unwrap();
        (pk, meta)
    }

    async fn create_root_with_children(
        store: &Arc<KvStore>,
        level: Level,
        children: &[(PartitionKey, PartitionMetadata)],
    ) -> PartitionMetadata {
        let root_meta = PartitionMetadata::new_ready(level, Vector::copy_from_f32(&[0.0, 0.0]));
        store
            .try_create_empty_partition(ROOT_KEY, &root_meta)
            .await
            .unwrap();
        let vectors: Vec<Vector> = children.iter().map(|(_, m)| m.centroid.clone()).collect();
        let child_keys: Vec<ChildKey> = children
            .iter()
            .map(|(pk, _)| ChildKey::PartitionKey(*pk))
            .collect();
        store
            .try_add_to_partition(ROOT_KEY, &vectors, &child_keys, &root_meta)
            .await
            .unwrap();
        root_meta
    }

    async fn create_interior_partition(
        store: &Arc<KvStore>,
        level: Level,
        centroid: &[f32],
        children: &[(PartitionKey, PartitionMetadata)],
    ) -> (PartitionKey, PartitionMetadata) {
        let pk = store.make_partition_key().await.unwrap();
        let meta = PartitionMetadata::new_ready(level, Vector::copy_from_f32(centroid));
        store.try_create_empty_partition(pk, &meta).await.unwrap();
        let vectors: Vec<Vector> = children.iter().map(|(_, m)| m.centroid.clone()).collect();
        let child_keys: Vec<ChildKey> = children
            .iter()
            .map(|(pk, _)| ChildKey::PartitionKey(*pk))
            .collect();
        store
            .try_add_to_partition(pk, &vectors, &child_keys, &meta)
            .await
            .unwrap();
        (pk, meta)
    }

    fn drain_all(search_set: &mut SearchSet) -> SearchResults {
        let mut all = Vec::new();
        loop {
            let batch = search_set.pop_results();
            if batch.is_empty() {
                break;
            }
            all.extend(batch);
        }
        all
    }

    fn create_test_query_vector(vec: &[f32]) -> QueryVector {
        let query_vec = VectorRef::from_f32(vec);
        let rot = RandomOrthoTransformer::new(RotAlgorithm::None, query_vec.len(), 0);
        let mut qv = QueryVector::default();
        qv.init_original(DistanceMetric::L2Squared, query_vec, &rot);
        qv
    }

    #[tokio::test]
    async fn test_searcher_returns_batches_and_allows_dups_across_batches() {
        let store = new_mock_store().await;
        let index = Index::new(
            store.clone(),
            2,
            DistanceMetric::L2Squared,
            0,
            IndexOptions::new_deterministic(true, 1),
        )
        .await
        .unwrap();

        let shared_key = ChildKey::VectorKey(Bytes::from(vec![42]));
        let unique1_key = ChildKey::VectorKey(Bytes::from(vec![1]));
        let unique2_key = ChildKey::VectorKey(Bytes::from(vec![2]));

        let shared_vec = Vector::copy_from_f32(&[0.0, 0.0]);
        let v1 = Vector::copy_from_f32(&[1.0, 0.0]);
        let v2 = Vector::copy_from_f32(&[10.0, 0.0]);

        let (p1, meta1) = create_leaf_partition(
            &store,
            &[0.0, 0.0],
            &[shared_vec.clone(), v1.clone()],
            &[shared_key.clone(), unique1_key.clone()],
        )
        .await;
        let (p2, meta2) = create_leaf_partition(
            &store,
            &[10.0, 0.0],
            &[shared_vec.clone(), v2.clone()],
            &[shared_key.clone(), unique2_key.clone()],
        )
        .await;

        create_root_with_children(&store, SECOND_LEVEL, &[(p1, meta1), (p2, meta2)]).await;

        store
            .run_transaction_typed(move |txn| {
                Box::pin(async move {
                    let qv = create_test_query_vector(&[0.0, 0.0]);
                    let mut ctx = Context::new(
                        txn,
                        DistanceMetric::L2Squared,
                        LEAF_LEVEL,
                        SearchOptions::new(1),
                    );
                    ctx.query = qv;

                    let mut search_set = SearchSet::new();
                    search_set.max_results = 16;
                    search_set.max_extra_results = 0;

                    let mut searcher = Searcher::default();
                    searcher.init();

                    // Batch 1.
                    assert!(searcher.next(&index, &mut ctx, &mut search_set).await?);
                    let batch1 = drain_all(&mut search_set);
                    assert!(!batch1.is_empty());
                    assert!(
                        batch1
                            .iter()
                            .all(|r| r.vector.as_ref().expect("expected vector").len() == 2)
                    );
                    assert_eq!(
                        batch1.iter().filter(|r| r.child_key == shared_key).count(),
                        1
                    );
                    assert!(
                        batch1
                            .windows(2)
                            .all(|w| w[0].query_distance <= w[1].query_distance)
                    );

                    // Batch 2 should allow duplicates across batches.
                    assert!(searcher.next(&index, &mut ctx, &mut search_set).await?);
                    let batch2 = drain_all(&mut search_set);
                    assert!(!batch2.is_empty());
                    assert!(
                        batch2
                            .iter()
                            .all(|r| r.vector.as_ref().expect("expected vector").len() == 2)
                    );
                    assert_eq!(
                        batch2.iter().filter(|r| r.child_key == shared_key).count(),
                        1
                    );

                    // The shared key should appear again in batch 2.
                    assert!(batch1.iter().any(|r| r.child_key == shared_key));
                    assert!(batch2.iter().any(|r| r.child_key == shared_key));

                    // Done.
                    assert!(!searcher.next(&index, &mut ctx, &mut search_set).await?);
                    Ok(())
                })
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_searcher_skips_excluded_partitions() {
        let store = new_mock_store().await;
        let index = Index::new(
            store.clone(),
            2,
            DistanceMetric::L2Squared,
            0,
            IndexOptions::new_deterministic(true, 1),
        )
        .await
        .unwrap();

        let (p1, meta1) = create_leaf_partition(
            &store,
            &[0.0, 0.0],
            &[Vector::copy_from_f32(&[0.0, 0.0])],
            &[ChildKey::VectorKey(Bytes::from(vec![1]))],
        )
        .await;
        let (p2, meta2) = create_leaf_partition(
            &store,
            &[10.0, 0.0],
            &[Vector::copy_from_f32(&[10.0, 0.0])],
            &[ChildKey::VectorKey(Bytes::from(vec![2]))],
        )
        .await;

        create_root_with_children(&store, SECOND_LEVEL, &[(p1, meta1), (p2, meta2)]).await;

        store
            .run_transaction_typed(move |txn| {
                Box::pin(async move {
                    let qv = create_test_query_vector(&[0.0, 0.0]);
                    let mut ctx = Context::new(
                        txn,
                        DistanceMetric::L2Squared,
                        LEAF_LEVEL,
                        SearchOptions::new(1),
                    );
                    ctx.query = qv;

                    let mut search_set = SearchSet::new();
                    search_set.max_results = 16;
                    search_set.max_extra_results = 0;
                    search_set.excluded_partitions = vec![p2];

                    let mut searcher = Searcher::default();
                    searcher.init();

                    assert!(searcher.next(&index, &mut ctx, &mut search_set).await?);
                    let batch1 = drain_all(&mut search_set);
                    assert_eq!(batch1.len(), 1);
                    assert_eq!(batch1[0].parent_partition_key, p1);
                    assert_eq!(batch1[0].vector.as_ref().unwrap().len(), 2);

                    assert!(!searcher.next(&index, &mut ctx, &mut search_set).await?);
                    Ok(())
                })
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_searcher_drops_vectors_from_routing_results() {
        let store = new_mock_store().await;
        let index = Index::new(
            store.clone(),
            2,
            DistanceMetric::L2Squared,
            0,
            IndexOptions::new_deterministic(true, 1),
        )
        .await
        .unwrap();

        let (p1, meta1) = create_leaf_partition(
            &store,
            &[0.0, 0.0],
            &[Vector::copy_from_f32(&[0.0, 0.0])],
            &[ChildKey::VectorKey(Bytes::from(vec![1]))],
        )
        .await;
        let (p2, meta2) = create_leaf_partition(
            &store,
            &[10.0, 0.0],
            &[Vector::copy_from_f32(&[10.0, 0.0])],
            &[ChildKey::VectorKey(Bytes::from(vec![2]))],
        )
        .await;

        create_root_with_children(&store, SECOND_LEVEL, &[(p1, meta1), (p2, meta2)]).await;

        store
            .run_transaction_typed({
                let index = index.clone();
                move |txn| {
                    Box::pin(async move {
                        let qv = create_test_query_vector(&[0.0, 0.0]);
                        let mut ctx = Context::new(
                            txn,
                            DistanceMetric::L2Squared,
                            LEAF_LEVEL,
                            SearchOptions::new(1),
                        );
                        ctx.query = qv;

                        let mut search_set = SearchSet::new();
                        search_set.max_results = 1;
                        search_set.max_extra_results = 0;

                        let mut searcher = Searcher::default();
                        searcher.init();

                        assert!(searcher.next(&index, &mut ctx, &mut search_set).await?);

                        let leaf_level = searcher.levels.last().expect("expected leaf level");
                        assert!(
                            !leaf_level.parent_results.is_empty(),
                            "expected remaining routing results"
                        );
                        assert!(
                            leaf_level.parent_results.iter().all(|r| r.vector.is_none()),
                            "routing results should not carry centroid vectors"
                        );

                        Ok(())
                    })
                }
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_searcher_handles_root_adding_level_state() {
        let store = new_mock_store().await;
        let index = Index::new(
            store.clone(),
            2,
            DistanceMetric::L2Squared,
            0,
            IndexOptions::new_deterministic(true, 1),
        )
        .await
        .unwrap();

        let (p1, _meta1) = create_leaf_partition(
            &store,
            &[0.0, 0.0],
            &[Vector::copy_from_f32(&[0.0, 0.0])],
            &[ChildKey::VectorKey(Bytes::from(vec![1]))],
        )
        .await;
        let (p2, _meta2) = create_leaf_partition(
            &store,
            &[10.0, 0.0],
            &[Vector::copy_from_f32(&[10.0, 0.0])],
            &[ChildKey::VectorKey(Bytes::from(vec![2]))],
        )
        .await;

        // Root in AddingLevel state pointing at the two target partitions. Root is
        // empty.
        let mut root_meta =
            PartitionMetadata::new_ready(SECOND_LEVEL, Vector::copy_from_f32(&[0.0, 0.0]));
        root_meta.state_details.make_adding_level(p1, p2);
        store
            .try_create_empty_partition(ROOT_KEY, &root_meta)
            .await
            .unwrap();

        store
            .run_transaction_typed(move |txn| {
                Box::pin(async move {
                    let qv = create_test_query_vector(&[0.0, 0.0]);
                    let mut ctx = Context::new(
                        txn,
                        DistanceMetric::L2Squared,
                        LEAF_LEVEL,
                        SearchOptions::new(2),
                    );
                    ctx.query = qv;

                    let mut search_set = SearchSet::new();
                    search_set.max_results = 16;
                    search_set.max_extra_results = 0;

                    let mut searcher = Searcher::default();
                    searcher.init();

                    assert!(searcher.next(&index, &mut ctx, &mut search_set).await?);
                    let batch = drain_all(&mut search_set);
                    let keys: Vec<Vec<u8>> = batch
                        .iter()
                        .filter_map(|r| r.child_key.key_bytes().map(|b| b.to_vec()))
                        .collect();
                    assert_eq!(keys.len(), 2);
                    assert!(keys.contains(&vec![1]));
                    assert!(keys.contains(&vec![2]));
                    assert!(
                        batch
                            .iter()
                            .all(|r| r.vector.as_ref().expect("expected vector").len() == 2)
                    );
                    Ok(())
                })
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_searcher_insert_root_leaf_returns_root_partition() {
        let store = new_mock_store().await;
        let index = Index::new(
            store.clone(),
            2,
            DistanceMetric::L2Squared,
            0,
            IndexOptions::new_deterministic(true, 1),
        )
        .await
        .unwrap();

        store
            .run_transaction_typed(move |txn| {
                Box::pin(async move {
                    let qv = create_test_query_vector(&[0.0, 0.0]);
                    let mut ctx = Context::new(
                        txn,
                        DistanceMetric::L2Squared,
                        SECOND_LEVEL,
                        SearchOptions::new(1),
                    );
                    ctx.for_insert = true;
                    ctx.query = qv;

                    let mut search_set = SearchSet::new();
                    search_set.max_results = 1;
                    search_set.max_extra_results = 0;

                    let mut searcher = Searcher::default();
                    searcher.init();

                    assert!(searcher.next(&index, &mut ctx, &mut search_set).await?);
                    let batch = drain_all(&mut search_set);
                    assert_eq!(batch.len(), 1);
                    assert_eq!(batch[0].child_key, ChildKey::PartitionKey(ROOT_KEY));
                    assert_eq!(batch[0].vector, Some(Vector::copy_from_f32(&[0.0, 0.0])));
                    assert!(!searcher.next(&index, &mut ctx, &mut search_set).await?);
                    Ok(())
                })
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_searcher_errors_on_child_level_mismatch() {
        let store = new_mock_store().await;
        let index = Index::new(
            store.clone(),
            2,
            DistanceMetric::L2Squared,
            0,
            IndexOptions::new_deterministic(true, 1),
        )
        .await
        .unwrap();

        let (leaf_pk, leaf_meta) = create_leaf_partition(
            &store,
            &[0.0, 0.0],
            &[Vector::copy_from_f32(&[0.0, 0.0])],
            &[ChildKey::VectorKey(Bytes::from(vec![1]))],
        )
        .await;

        // This partition has the same level as the root, which is invalid.
        let bad_pk = store.make_partition_key().await.unwrap();
        let bad_meta =
            PartitionMetadata::new_ready(SECOND_LEVEL, Vector::copy_from_f32(&[5.0, 0.0]));
        store
            .try_create_empty_partition(bad_pk, &bad_meta)
            .await
            .unwrap();

        create_root_with_children(
            &store,
            SECOND_LEVEL,
            &[(leaf_pk, leaf_meta), (bad_pk, bad_meta)],
        )
        .await;

        let res = store
            .run_transaction_typed(move |txn| {
                Box::pin(async move {
                    let qv = create_test_query_vector(&[0.0, 0.0]);
                    let mut ctx = Context::new(
                        txn,
                        DistanceMetric::L2Squared,
                        LEAF_LEVEL,
                        SearchOptions::new(2),
                    );
                    ctx.query = qv;

                    let mut search_set = SearchSet::new();
                    search_set.max_results = 16;

                    let mut searcher = Searcher::default();
                    searcher.init();

                    searcher.next(&index, &mut ctx, &mut search_set).await?;
                    Ok(())
                })
            })
            .await;

        assert!(res.is_err());
    }

    #[tokio::test]
    async fn test_searcher_handles_root_draining_for_split_state() {
        let store = new_mock_store().await;
        let index = Index::new(
            store.clone(),
            2,
            DistanceMetric::L2Squared,
            0,
            IndexOptions::new_deterministic(true, 1),
        )
        .await
        .unwrap();

        // Leaf partitions.
        let (leaf1_pk, leaf1_meta) = create_leaf_partition(
            &store,
            &[0.0, 0.0],
            &[Vector::copy_from_f32(&[0.0, 0.0])],
            &[ChildKey::VectorKey(Bytes::from(vec![1]))],
        )
        .await;
        let (leaf2_pk, leaf2_meta) = create_leaf_partition(
            &store,
            &[10.0, 0.0],
            &[Vector::copy_from_f32(&[10.0, 0.0])],
            &[ChildKey::VectorKey(Bytes::from(vec![2]))],
        )
        .await;

        // Target partitions at the same level as the root.
        let (target1_pk, _target1_meta) =
            create_interior_partition(&store, SECOND_LEVEL, &[0.0, 0.0], &[(leaf1_pk, leaf1_meta)])
                .await;
        let (target2_pk, _target2_meta) = create_interior_partition(
            &store,
            SECOND_LEVEL,
            &[10.0, 0.0],
            &[(leaf2_pk, leaf2_meta)],
        )
        .await;

        // Root in DrainingForSplit state pointing at the targets; root is empty.
        let mut root_meta =
            PartitionMetadata::new_ready(SECOND_LEVEL, Vector::copy_from_f32(&[0.0, 0.0]));
        root_meta
            .state_details
            .make_draining_for_split(target1_pk, target2_pk);
        store
            .try_create_empty_partition(ROOT_KEY, &root_meta)
            .await
            .unwrap();

        store
            .run_transaction_typed(move |txn| {
                Box::pin(async move {
                    let qv = create_test_query_vector(&[0.0, 0.0]);
                    let mut ctx = Context::new(
                        txn,
                        DistanceMetric::L2Squared,
                        LEAF_LEVEL,
                        SearchOptions::new(2),
                    );
                    ctx.query = qv;

                    let mut search_set = SearchSet::new();
                    search_set.max_results = 16;

                    let mut searcher = Searcher::default();
                    searcher.init();

                    assert!(searcher.next(&index, &mut ctx, &mut search_set).await?);
                    let batch = drain_all(&mut search_set);
                    let keys: Vec<Vec<u8>> = batch
                        .iter()
                        .filter_map(|r| r.child_key.key_bytes().map(|b| b.to_vec()))
                        .collect();
                    assert_eq!(keys.len(), 2);
                    assert!(keys.contains(&vec![1]));
                    assert!(keys.contains(&vec![2]));
                    assert!(
                        batch
                            .iter()
                            .all(|r| r.vector.as_ref().expect("expected vector").len() == 2)
                    );
                    Ok(())
                })
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_searcher_delete_skips_partitions_that_disallow_remove() {
        let store = new_mock_store().await;
        let index = Index::new(
            store.clone(),
            2,
            DistanceMetric::L2Squared,
            0,
            IndexOptions::new_deterministic(true, 1),
        )
        .await
        .unwrap();

        // Partition p1 is in DrainingForSplit state, so deletes can skip it.
        let p1 = store.make_partition_key().await.unwrap();
        let mut meta1 =
            PartitionMetadata::new_ready(LEAF_LEVEL, Vector::copy_from_f32(&[0.0, 0.0]));
        meta1
            .state_details
            .make_draining_for_split(INVALID_KEY, INVALID_KEY);
        store.try_create_empty_partition(p1, &meta1).await.unwrap();
        store
            .try_add_to_partition(
                p1,
                &[Vector::copy_from_f32(&[0.0, 0.0])],
                &[ChildKey::VectorKey(Bytes::from(vec![1]))],
                &meta1,
            )
            .await
            .unwrap();

        // Partition p2 is normal.
        let (p2, meta2) = create_leaf_partition(
            &store,
            &[10.0, 0.0],
            &[Vector::copy_from_f32(&[10.0, 0.0])],
            &[ChildKey::VectorKey(Bytes::from(vec![2]))],
        )
        .await;

        create_root_with_children(&store, SECOND_LEVEL, &[(p1, meta1), (p2, meta2)]).await;

        store
            .run_transaction_typed(move |txn| {
                Box::pin(async move {
                    let qv = create_test_query_vector(&[0.0, 0.0]);
                    let mut ctx = Context::new(
                        txn,
                        DistanceMetric::L2Squared,
                        LEAF_LEVEL,
                        SearchOptions::new(2),
                    );
                    ctx.query = qv;
                    ctx.for_delete = true;

                    let mut search_set = SearchSet::new();
                    search_set.max_results = 16;

                    let mut searcher = Searcher::default();
                    searcher.init();

                    assert!(searcher.next(&index, &mut ctx, &mut search_set).await?);
                    let batch = drain_all(&mut search_set);
                    assert_eq!(batch.len(), 1);
                    assert_eq!(
                        batch[0].child_key,
                        ChildKey::VectorKey(Bytes::from(vec![2]))
                    );
                    assert_eq!(batch[0].vector.as_ref().unwrap().len(), 2);
                    Ok(())
                })
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_searcher_enqueues_split_fixup_for_oversized_partition() {
        let store = new_mock_store().await;
        let mut options = IndexOptions::new_deterministic(false, 0);
        options.max_partition_size = 2;
        let index = Index::new(store.clone(), 2, DistanceMetric::L2Squared, 0, options)
            .await
            .unwrap();
        let index_for_txn = index.clone();

        let vectors = vec![
            Vector::copy_from_f32(&[0.0, 0.0]),
            Vector::copy_from_f32(&[1.0, 0.0]),
            Vector::copy_from_f32(&[2.0, 0.0]),
        ];
        let child_keys = vec![
            ChildKey::VectorKey(Bytes::from(vec![1])),
            ChildKey::VectorKey(Bytes::from(vec![2])),
            ChildKey::VectorKey(Bytes::from(vec![3])),
        ];
        let (leaf_pk, leaf_meta) =
            create_leaf_partition(&store, &[0.0, 0.0], &vectors, &child_keys).await;
        create_root_with_children(&store, SECOND_LEVEL, &[(leaf_pk, leaf_meta)]).await;

        store
            .run_transaction_typed(move |txn| {
                let index = index_for_txn.clone();
                Box::pin(async move {
                    let qv = create_test_query_vector(&[0.0, 0.0]);
                    let mut ctx = Context::new(
                        txn,
                        DistanceMetric::L2Squared,
                        LEAF_LEVEL,
                        SearchOptions::new(1),
                    );
                    ctx.query = qv;

                    let mut search_set = SearchSet::new();
                    search_set.max_results = 16;

                    let mut searcher = Searcher::default();
                    searcher.init();

                    assert!(searcher.next(&index, &mut ctx, &mut search_set).await?);
                    Ok(())
                })
            })
            .await
            .unwrap();

        let fixup = tokio::time::timeout(Duration::from_millis(50), index.fixups().next_fixup())
            .await
            .expect("timed out waiting for fixup")
            .expect("expected split fixup");
        assert_eq!(fixup.typ, FixupType::Split);
        assert_eq!(fixup.partition_key, leaf_pk);
        index.fixups().remove_fixup(fixup).await;
    }
}
