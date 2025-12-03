// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::{sync::Arc, time::Duration};

use slog_global::info;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::{
    DistanceMetric, VectorRef,
    childkey::ChildKey,
    fixup::processor::FixupProcessor,
    partition::{KeyBytes, ROOT_KEY},
    partition_meta::{
        INVALID_KEY, INVALID_LEVEL, LEAF_LEVEL, Level, PartitionState, PartitionStateDetails,
    },
    rot::{QueryVector, RandomOrthoTransformer, RotAlgorithm},
    search_set::{SearchResult, SearchSet},
    searcher::Searcher,
    store::{BoxFuture, PartitionToSearch, Store},
    store_error::{Error, Result},
    txn::Txn,
};

/// Options that control how the tree search proceeds.
#[derive(Debug, Clone)]
pub struct SearchOptions {
    /// BaseBeamSize is the default number of child partitions that will be  
    /// searched at each level during insert, delete, and search operations.
    pub base_beam_size: usize,
    /// Controls whether searches may enqueue background fixups.
    pub allow_fixups: bool,
    /// Controls whether insert operations perform a post-insert size check on
    /// the insert target partition (via [`Store::estimate_partition_count`]) to
    /// enqueue split fixups.
    ///
    /// This check is intentionally inconsistent (it is not performed in the
    /// scope of the current transaction) and can be expensive when performed
    /// per-record. Bulk inserters should disable it and instead enqueue split
    /// fixups once per touched partition.
    pub check_insert_partition_for_split: bool,
}

impl Default for SearchOptions {
    fn default() -> Self {
        Self {
            base_beam_size: 8,
            allow_fixups: true,
            check_insert_partition_for_split: true,
        }
    }
}

impl SearchOptions {
    /// Creates search options with a custom base beam size.
    pub fn new(base_beam_size: usize) -> Self {
        Self {
            base_beam_size,
            allow_fixups: true,
            check_insert_partition_for_split: true,
        }
    }
}

/// Per-thread context and reusable scratch buffers for index operations.
///
/// This struct is not thread-safe and must only be used by one thread/task at
/// a time, but it can be reused across multiple operations within the same
/// transaction.
pub struct Context<'a> {
    /// Transaction used by the current index operation.
    pub txn: &'a mut dyn Txn,
    /// Query vector state (original + transformed forms).
    pub query: QueryVector,
    /// Distance metric used for normalization and scoring.
    pub distance_metric: DistanceMetric,
    /// The lowest level to search (typically `LEAF_LEVEL`).
    pub level: Level,
    /// True when executing an insert path (affects routing decisions).
    pub for_insert: bool,
    /// True when executing a delete path (affects routing decisions).
    pub for_delete: bool,
    /// Per-operation search options (may override [`IndexOptions`] defaults).
    pub options: SearchOptions,
    /// Beam search implementation and reusable scratch state.
    pub searcher: Searcher,

    pub(crate) temp_to_search: Vec<PartitionToSearch>,
    pub(crate) temp_search_set: SearchSet,
}

impl<'a> Context<'a> {
    /// Creates a new per-operation context with reusable scratch buffers.
    pub fn new(
        txn: &'a mut dyn Txn,
        distance_metric: DistanceMetric,
        level: Level,
        options: SearchOptions,
    ) -> Self {
        Self {
            txn,
            query: QueryVector::default(),
            distance_metric,
            level,
            for_insert: false,
            for_delete: false,
            options,
            searcher: Searcher::default(),
            temp_to_search: Vec::new(),
            temp_search_set: SearchSet::new(),
        }
    }

    /// Returns the randomized, normalized form of the original query vector.
    pub fn transformed_vector(&self) -> VectorRef<'_> {
        self.query.transformed()
    }

    /// Ensures `temp_to_search` has at least `len` reusable entries.
    pub(crate) fn ensure_temp_to_search_len(&mut self, len: usize) {
        self.temp_to_search.resize_with(len, || PartitionToSearch {
            key: INVALID_KEY,
            exclude_leaf_vectors: false,
            level: INVALID_LEVEL,
            state_details: PartitionStateDetails::default(),
            count: 0,
        });
    }
}

/// UpdateFn is a trait that allows the caller to specify a function that will
/// be called. The function will be called with the search result and the
/// context.
trait UpdateFn<'txn> {
    /// Invokes the update callback for a candidate partition.
    fn call<'b>(
        &'b mut self,
        ctx: &'b mut Context<'txn>,
        result: SearchResult,
    ) -> BoxFuture<'b, Result<SearchResult>>;
}

/// IndexOptions specifies options that control how the index will be built, as
/// well as default options for how it will be searched. A given search
/// operation can specify SearchOptions to override the default behavior.
#[derive(Debug, Clone)]
pub struct IndexOptions {
    // rot_algorithm specifies the type of random orthogonal transformation to
    // apply to vectors before indexing and search. See RotAlgorithm for details.
    pub rot_algorithm: RotAlgorithm,
    // min_partition_size specifies the size below which a partition will be merged
    // into other partitions at the same level.
    pub min_partition_size: usize,
    // max_partition_size specifies the size above which a partition will be split.
    pub max_partition_size: usize,
    // base_beam_size is the default number of child partitions that will be
    // searched at each level during insert, delete, and search operations.
    // TODO: Adaptive search will automatically decrease or increase this value as the search
    // proceeds.
    pub base_beam_size: usize,
    // is_deterministic instructs the vector index to use a deterministic random
    // number generator for performing operations and fixups. As long as the
    // index is initialized with the same seed and fixups happen serially, the
    // index will behave deterministically. This is useful for testing.
    pub is_deterministic: bool,
    // max_workers specifies the maximum number of background workers that can be
    // created to process fixups for this vector index instance.
    pub max_workers: usize,
    // stalled_op_timeout is how long a split/merge operation can stay in the same state before
    // another worker may attempt to assist.
    pub stalled_op_timeout: Duration,
    // max_insert_attempts controls the number of times Insert or SearchForInsert
    // will retry after finding partitions that do not allow inserts.
    pub max_insert_attempts: usize,
    // max_delete_attempts controls the number of times Delete or SearchForDelete
    // will retry after failed attempts to find a requested deletion vector.
    pub max_delete_attempts: usize,
}

impl IndexOptions {
    #[cfg(test)]
    pub fn new_deterministic(is_deterministic: bool, max_workers: usize) -> Self {
        Self {
            rot_algorithm: RotAlgorithm::None,
            min_partition_size: 16,
            max_partition_size: 128,
            base_beam_size: 8,
            is_deterministic,
            max_workers,
            stalled_op_timeout: crate::partition_meta::DEFAULT_STALLED_OP_TIMEOUT,
            max_insert_attempts: 32,
            max_delete_attempts: 2,
        }
    }
}

/// Index adapts Microsoft's SPFresh algorithms to work well with TiKV's
/// distributed architecture. This enables TiDB to efficiently answer
/// approximate nearest neighbor (ANN) queries with high accuracy, low latency,
/// and fresh results, with millions or even billions of indexed vectors.
/// SPFresh packs hundreds of vectors into each partition, and indexes
/// partitions using a K-means tree. Each index has a K-means tree.
///
/// Each partition contains a cluster of vectors (typically ~100 vectors)
/// grouped around a centroid within the K-means tree. A metadata record stores
/// the centroid and tracks the partition's current state. Leaf partitions
/// reference primary index rows and store the full vectors. Interior partitions
/// reference child partitions at the next level down and store those
/// partitions' centroids.
///
/// The index supports multiple distance metrics: L2Squared, Cosine, and
/// InnerProduct. Normalization behavior varies by metric:
///
///   - Cosine: Both leaf and centroid vectors are normalized before
///     quantization since cosine similarity is magnitude-agnostic and more
///     efficient with unit vectors. Query vectors are also normalized for
///     similar reasons.
///   - InnerProduct: Only centroid vectors are normalized before quantization.
///     This converts mean centroids to spherical centroids, preventing
///     high-magnitude centroids from attracting disproportionate numbers of
///     vectors to their partitions.
///   - L2Squared: No normalization is applied.
///
/// All query and data vectors undergo random orthogonal transformation (ROT)
/// before searching or storage. This redistributes skew more evenly across
/// dimensions while preserving distances and angles between vectors.
///
/// Index is thread-safe. There should typically be only one Index instance in
/// the process for each index.
/// Background maintenance work (splits/merges) is handled by an internal
/// [`FixupProcessor`].
pub struct Index {
    /// Configuration options for this index instance.
    pub options: IndexOptions,
    /// Storage implementation used to persist partitions and metadata.
    pub store: Arc<dyn Store>,
    dims: usize,
    distance_metric: DistanceMetric,
    rot: RandomOrthoTransformer,

    shutdown: CancellationToken,
    fixup_close_tx: watch::Sender<()>,
    fixup_close_rx: watch::Receiver<()>,
    fixups: FixupProcessor,
}

struct InsertUpdater<'a> {
    index: &'a Index,
    child_key: ChildKey,
}

impl<'txn> UpdateFn<'txn> for InsertUpdater<'_> {
    fn call<'b>(
        &'b mut self,
        ctx: &'b mut Context<'txn>,
        result: SearchResult,
    ) -> BoxFuture<'b, Result<SearchResult>> {
        let child_key = self.child_key.clone();
        Box::pin(async move {
            let partition_key = match &result.child_key {
                ChildKey::PartitionKey(pk) => *pk,
                ChildKey::VectorKey(_) => {
                    return Err(Error::Other(Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "expected partition child key",
                    ))));
                }
            };

            let level = ctx.level - 1;
            let query_vector = ctx.query.transformed();

            #[cfg(debug_assertions)]
            {
                // In debug builds, sanity-check unit vectors (ROT preserves norm).
                if self.index.distance_metric() == DistanceMetric::Cosine
                    || (self.index.distance_metric() == DistanceMetric::InnerProduct
                        && level != LEAF_LEVEL)
                {
                    let norm = crate::vector::norm(query_vector);
                    debug_assert!(
                        norm.is_finite() && (norm == 0.0 || (norm - 1.0).abs() < 1e-4),
                        "expected unit vector (or zero vector), got norm={}",
                        norm
                    );
                }
            }

            ctx.txn
                .add_to_partition(partition_key, level, query_vector, child_key)
                .await?;
            Ok(result)
        })
    }
}

struct DeleteUpdater<'a> {
    index: &'a Index,
    child_key: ChildKey,
}

impl<'txn> UpdateFn<'txn> for DeleteUpdater<'_> {
    fn call<'b>(
        &'b mut self,
        ctx: &'b mut Context<'txn>,
        result: SearchResult,
    ) -> BoxFuture<'b, Result<SearchResult>> {
        let index = self.index;
        let child_key = self.child_key.clone();
        Box::pin(async move {
            let partition_key = result.parent_partition_key;
            let metadata = ctx
                .txn
                .get_partition_metadata(partition_key, true /* for_update */)
                .await?;
            if metadata.state_details.state.can_skip_remove() {
                // The partition will be cleared or deleted anyway, so no need to
                // remove from it. Go to the next candidate.
                return Err(Error::ConditionFailed);
            }

            index
                .remove_from_partition(ctx, partition_key, ctx.level, child_key)
                .await?;
            Ok(result)
        })
    }
}

struct SearchForInsertUpdater;

impl<'txn> UpdateFn<'txn> for SearchForInsertUpdater {
    fn call<'b>(
        &'b mut self,
        ctx: &'b mut Context<'txn>,
        mut result: SearchResult,
    ) -> BoxFuture<'b, Result<SearchResult>> {
        Box::pin(async move {
            let partition_key = match &result.child_key {
                ChildKey::PartitionKey(pk) => *pk,
                ChildKey::VectorKey(_) => {
                    return Err(Error::Other(Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "expected partition child key",
                    ))));
                }
            };
            let metadata = ctx
                .txn
                .get_partition_metadata(partition_key, true /* for_update */)
                .await?;
            if !metadata.state_details.state.allow_add() {
                return Err(Error::ConditionFailed);
            }
            result.vector = Some(metadata.centroid);
            Ok(result)
        })
    }
}

/// Updater used by [`Index::batch_insert`] during its routing phase.
///
/// This avoids acquiring metadata locks while determining the target leaf
/// partition for each record. The write phase then locks partitions in a
/// deterministic order to prevent deadlocks between concurrent batch inserts.
struct BatchInsertRouteUpdater;

impl<'txn> UpdateFn<'txn> for BatchInsertRouteUpdater {
    fn call<'b>(
        &'b mut self,
        ctx: &'b mut Context<'txn>,
        result: SearchResult,
    ) -> BoxFuture<'b, Result<SearchResult>> {
        Box::pin(async move {
            let partition_key = match &result.child_key {
                ChildKey::PartitionKey(pk) => *pk,
                ChildKey::VectorKey(_) => {
                    return Err(Error::Other(Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "expected partition child key",
                    ))));
                }
            };

            let metadata = match ctx
                .txn
                .get_partition_metadata(partition_key, false /* for_update */)
                .await
            {
                Ok(metadata) => metadata,
                // When inserting into an empty index, the root partition metadata may not yet
                // exist. The transactional layer can create it when it is fetched for update
                // during the write phase.
                Err(Error::PartitionNotFound) if partition_key == ROOT_KEY => {
                    return Ok(result);
                }
                Err(e) => return Err(e),
            };

            if !metadata.state_details.state.allow_add() {
                return Err(Error::ConditionFailed);
            }
            Ok(result)
        })
    }
}

struct SearchForDeleteUpdater;

impl<'txn> UpdateFn<'txn> for SearchForDeleteUpdater {
    fn call<'b>(
        &'b mut self,
        ctx: &'b mut Context<'txn>,
        result: SearchResult,
    ) -> BoxFuture<'b, Result<SearchResult>> {
        Box::pin(async move {
            let partition_key = result.parent_partition_key;
            let metadata = ctx
                .txn
                .get_partition_metadata(partition_key, true /* for_update */)
                .await?;
            if metadata.state_details.state.can_skip_remove() {
                // The partition will be cleared or deleted anyway, so no need to
                // remove from it. Go to the next candidate.
                return Err(Error::ConditionFailed);
            }
            Ok(result)
        })
    }
}

impl Index {
    /// Creates a new index instance backed by the provided [`Store`].
    pub async fn new(
        store: Arc<dyn Store>,
        dims: usize,
        distance_metric: DistanceMetric,
        seed: u64,
        mut options: IndexOptions,
    ) -> anyhow::Result<Arc<Self>> {
        if dims == 0 {
            return Err(anyhow::anyhow!("dims must be > 0, got: {}", dims));
        }

        if options.min_partition_size == 0 {
            options.min_partition_size = 16;
        }
        if options.max_partition_size == 0 {
            options.max_partition_size = 128;
        }
        if options.base_beam_size == 0 {
            options.base_beam_size = 8;
        }
        if options.max_insert_attempts == 0 {
            options.max_insert_attempts = 32;
        }
        if options.max_delete_attempts == 0 {
            options.max_delete_attempts = 2;
        }
        if options.max_partition_size < 2 {
            return Err(anyhow::anyhow!("max_partition_size cannot be less than 2"));
        }

        let shutdown = CancellationToken::new();
        let (fixup_close_tx, fixup_close_rx) = watch::channel(());
        let rot = RandomOrthoTransformer::new(options.rot_algorithm, dims, seed);

        let fixup_seed = if options.is_deterministic {
            if options.max_workers > 1 {
                return Err(anyhow::anyhow!(
                    "multiple asynchronous workers cannot be used with the IsDeterministic option"
                ));
            }
            seed
        } else {
            0
        };
        if !options.is_deterministic && options.max_workers == 0 {
            options.max_workers = num_cpus::get();
        }

        info!("creating index with options: {:?}", options);
        let is_deterministic = options.is_deterministic;
        Ok(Arc::new_cyclic(|weak| Index {
            options,
            store,
            dims,
            distance_metric,
            rot,
            shutdown: shutdown.clone(),
            fixup_close_tx,
            fixup_close_rx,
            fixups: FixupProcessor::new(
                shutdown.clone(),
                weak.clone(),
                fixup_seed,
                is_deterministic,
            ),
        }))
    }

    /// Returns the expected vector dimensionality for this index.
    pub fn dims(&self) -> usize {
        self.dims
    }

    /// Returns the distance metric used by this index.
    pub fn distance_metric(&self) -> DistanceMetric {
        self.distance_metric
    }

    #[cfg(test)]
    pub fn fixups(&self) -> &FixupProcessor {
        &self.fixups
    }

    // transform_vector performs a random orthogonal transformation (ROT) on the
    // "original" vector and writes it to the "randomized" vector. If the index uses
    // the Cosine distance metric, it also ensures that the original vector has been
    // normalized into a unit vector (norm = 1). The caller is responsible for
    // allocating the randomized vector with length equal to the index's dimensions.
    //
    // Randomizing vectors distributes skew more evenly across dimensions and
    // across vectors in a set. Distance and angle between any two vectors
    // remains unchanged, as long as the same ROT is applied to both.
    //
    // Query and data vectors are assumed to be normalized when calculating Cosine
    // distances.
    #[cfg(test)]
    pub fn transform_vector(&self, original: VectorRef<'_>, randomized: &mut [f32]) -> Result<()> {
        use crate::vector::normalize_in_place;

        if original.len() != self.dims || randomized.len() != self.dims {
            return Err(Error::Other(Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "vector length mismatch: expected {}, got {} and {}",
                    self.dims,
                    original.len(),
                    randomized.len()
                ),
            ))));
        }
        self.rot.randomize_vector(original.data(), randomized);
        if self.distance_metric == DistanceMetric::Cosine {
            normalize_in_place(randomized);
        }
        Ok(())
    }

    /// Inverts the ROT transform to recover the original (or normalized)
    /// vector.
    ///
    /// For [`DistanceMetric::Cosine`], stored/search vectors are normalized;
    /// this recovers the normalized original vector. For other metrics, it
    /// recovers the original vector.
    ///
    /// Returns `Error::Other(InvalidInput)` if the slice lengths do not match
    /// `self.dims()`.
    pub fn unrandomize_vector(
        &self,
        randomized: VectorRef<'_>,
        original: &mut [f32],
    ) -> Result<()> {
        if randomized.len() != self.dims || original.len() != self.dims {
            return Err(Error::Other(Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "vector length mismatch: expected {}, got {} and {}",
                    self.dims,
                    randomized.len(),
                    original.len()
                ),
            ))));
        }
        self.rot.unrandomize_vector(randomized.data(), original);
        Ok(())
    }

    // close shuts down any background fixup workers. While this also happens when
    // the context is closed or the stopper is quiesced, this method can be
    // used to perform the shutdown independently of those mechanisms.
    pub fn close(&self) {
        self.shutdown.cancel();
        let _ = self.fixup_close_tx.send(());
    }

    /// Registers a callback invoked when a split fixup completes successfully.
    ///
    /// This is primarily intended for tests / diagnostics that want to observe
    /// fixup activity without relying on internal `#[cfg(test)]` hooks.
    ///
    /// The callback must be fast and non-blocking; it is executed on the fixup
    /// worker task.
    pub fn on_successful_split(&self, f: impl Fn() + Send + Sync + 'static) {
        self.fixups.on_successful_split(f);
    }

    /// Registers a callback invoked when the number of pending split/merge
    /// fixups changes.
    ///
    /// This is primarily intended for tests / diagnostics.
    pub fn on_pending_splits_merges(&self, f: impl Fn(usize) + Send + Sync + 'static) {
        self.fixups.on_pending_splits_merges(f);
    }

    /// insert adds a new vector with the given primary key to the index.
    /// This is called within the scope of a transaction so that index does not
    /// appear to change during the insert.
    pub async fn insert(
        &self,
        ctx: &mut Context<'_>,
        vec: VectorRef<'_>,
        key: KeyBytes,
    ) -> Result<()> {
        self.validate_query_dims(vec)?;
        self.setup_insert_context(ctx, LEAF_LEVEL);
        ctx.query
            .init_for_insert(self.distance_metric, vec, &self.rot);

        let child_key = ChildKey::VectorKey(key);
        let _ = self.insert_helper(ctx, child_key).await?;
        Ok(())
    }

    /// batch_insert adds multiple vectors to the index.
    ///
    /// This is called within the scope of a transaction so that the index does
    /// not appear to change during the insert.
    ///
    /// Compared to repeated calls to [`Index::insert`], this method avoids
    /// performing a store-level size estimate on every record. Instead, it
    /// tracks which leaf partitions were modified and enqueues at most one
    /// split fixup per touched partition based on the projected post-commit
    /// size (committed estimate + inserts in this batch).
    pub async fn batch_insert(
        &self,
        ctx: &mut Context<'_>,
        records: impl IntoIterator<Item = (crate::Vector, KeyBytes)>,
    ) -> Result<()> {
        use std::collections::BTreeMap;

        self.setup_insert_context(ctx, LEAF_LEVEL);
        ctx.options.check_insert_partition_for_split = false;

        // Route all records first without acquiring metadata locks. This keeps lock
        // hold time short and lets the write phase lock partitions in a
        // deterministic order, preventing TiKV pessimistic deadlocks between
        // concurrent batch inserts.
        //
        // Map: leaf_partition_key -> (parent_partition_key, records)
        let mut routed: BTreeMap<u64, (u64, Vec<(crate::Vector, KeyBytes)>)> = BTreeMap::new();
        for (vec, key) in records {
            self.validate_query_dims(vec.as_ref())?;
            ctx.query
                .init_for_insert(self.distance_metric, vec.as_ref(), &self.rot);

            let mut updater = BatchInsertRouteUpdater;
            let result = self
                .search_for_update_helper(ctx, &mut updater, None, self.options.max_insert_attempts)
                .await?
                .ok_or_else(|| {
                    Error::Other(Box::new(std::io::Error::new(
                        std::io::ErrorKind::Other,
                        "insert failed to find a partition",
                    )))
                })?;
            let partition_key = match result.child_key {
                ChildKey::PartitionKey(pk) => pk,
                ChildKey::VectorKey(_) => {
                    return Err(Error::Other(Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "expected insert result child key to be a partition key",
                    ))));
                }
            };

            let entry = routed
                .entry(partition_key)
                .or_insert_with(|| (result.parent_partition_key, Vec::new()));
            entry.1.push((vec, key));
        }

        let level = ctx.level.saturating_sub(1);

        // Keep ordering stable so fixup scheduling is deterministic (important for
        // tests and for predictable partition-key allocation).
        let mut touched: BTreeMap<u64, (u64, usize)> = BTreeMap::new();
        for (partition_key, (parent_partition_key, mut records)) in routed {
            touched.insert(partition_key, (parent_partition_key, records.len()));
            let mut batch = Vec::with_capacity(records.len());
            for (vec, key) in records.drain(..) {
                ctx.query
                    .init_for_insert(self.distance_metric, vec.as_ref(), &self.rot);
                let child_key = ChildKey::VectorKey(key);
                let value = crate::encoding::encode_vector_value(ctx.query.transformed());
                batch.push((child_key, value));
            }
            ctx.txn
                .add_to_partition_batch(partition_key, level, batch)
                .await?;
        }

        for (partition_key, (parent_partition_key, inserted)) in touched {
            let committed = self
                .store
                .estimate_partition_count(partition_key, self.options.max_partition_size)
                .await?;
            let projected = committed.saturating_add(inserted);
            if projected >= self.options.max_partition_size {
                self.add_split(parent_partition_key, partition_key, false)
                    .await;
            }
        }

        Ok(())
    }

    /// insert_helper inserts a new vector into a partition at the given level
    /// of the tree. The vector might already have been randomized or
    /// transformed (both randomized and normalized).
    async fn insert_helper(
        &self,
        ctx: &mut Context<'_>,
        child_key: ChildKey,
    ) -> Result<SearchResult> {
        let mut updater = InsertUpdater {
            index: self,
            child_key,
        };

        let result = self
            .search_for_update_helper(ctx, &mut updater, None, self.options.max_insert_attempts)
            .await?;
        result.ok_or_else(|| {
            Error::Other(Box::new(std::io::Error::new(
                std::io::ErrorKind::Other,
                "insert failed to find a partition",
            )))
        })
    }

    /// delete attempts to remove a vector from the index, given its value and
    /// primary key. This is called within the scope of a transaction so that
    /// the index does not appear to change during the delete. It returns
    /// true if the vector was removed from the index.
    ///
    /// NOTE: Delete may not be able to locate the vector in the index, meaning
    /// a "dangling vector" reference will be left in the tree.
    pub async fn delete(
        &self,
        ctx: &mut Context<'_>,
        vec: VectorRef<'_>,
        key: KeyBytes,
    ) -> Result<bool> {
        self.validate_query_dims(vec)?;
        self.setup_delete_context(ctx);
        ctx.query
            .init_original(self.distance_metric, vec, &self.rot);

        let child_key = ChildKey::VectorKey(key.clone());
        let mut updater = DeleteUpdater {
            index: self,
            child_key,
        };

        let result = self
            .search_for_update_helper(
                ctx,
                &mut updater,
                Some(key),
                self.options.max_delete_attempts,
            )
            .await?;

        Ok(result.is_some())
    }

    /// Searches the index for vectors nearest to `vec` and accumulates results
    /// in `search_set`.
    ///
    /// This is intended to be called within a single transaction so the index
    /// appears stable throughout the search.
    pub async fn search(
        &self,
        ctx: &mut Context<'_>,
        vec: VectorRef<'_>,
        search_set: &mut SearchSet,
        options: SearchOptions,
    ) -> Result<()> {
        self.validate_query_dims(vec)?;
        self.setup_context(ctx, LEAF_LEVEL, options);
        ctx.query
            .init_original(self.distance_metric, vec, &self.rot);
        self.search_helper(ctx, search_set).await
    }

    /// search_for_insert finds the best partition in which to insert the given
    /// vector. It always returns a single search result containing the key of
    /// that partition, as well as the centroid of the partition (in
    /// [`SearchResult::vector`]). This is useful for callers that directly
    /// insert KV rows rather than using this library to do it.
    pub async fn search_for_insert(
        &self,
        ctx: &mut Context<'_>,
        vec: VectorRef<'_>,
    ) -> Result<SearchResult> {
        self.validate_query_dims(vec)?;
        self.setup_insert_context(ctx, LEAF_LEVEL);
        ctx.query
            .init_original(self.distance_metric, vec, &self.rot);

        let mut updater = SearchForInsertUpdater;

        let result = self
            .search_for_update_helper(ctx, &mut updater, None, self.options.max_insert_attempts)
            .await?
            .ok_or_else(|| {
                Error::Other(Box::new(std::io::Error::new(
                    std::io::ErrorKind::Other,
                    "search_for_insert failed to find a partition",
                )))
            })?;
        Ok(result)
    }

    /// search_for_delete finds the leaf partition containing the vector to be
    /// deleted. It returns a single search result containing the key of
    /// that partition, or None if the vector cannot be found. This is useful
    /// for callers that directly delete KV rows rather than using this
    /// library to do it.
    pub async fn search_for_delete(
        &self,
        ctx: &mut Context<'_>,
        vec: VectorRef<'_>,
        key: KeyBytes,
    ) -> Result<Option<SearchResult>> {
        self.validate_query_dims(vec)?;
        self.setup_delete_context(ctx);
        ctx.query
            .init_original(self.distance_metric, vec, &self.rot);

        let mut updater = SearchForDeleteUpdater;

        self.search_for_update_helper(
            ctx,
            &mut updater,
            Some(key),
            self.options.max_delete_attempts,
        )
        .await
    }

    /// discard_fixups drops all pending fixups. It is used for testing.
    pub async fn discard_fixups(&self) {
        self.fixups.discard().await;
    }

    /// process_fixups waits until all pending fixups have been processed by
    /// background workers. It is used for testing.
    pub async fn process_fixups(&self) {
        self.fixups.process(self.fixup_close_rx.clone()).await;
    }

    /// force_split enqueues a split fixup.
    pub async fn add_split(
        &self,
        parent_partition_key: u64,
        partition_key: u64,
        single_step: bool,
    ) {
        self.fixups
            .add_split(
                parent_partition_key,
                partition_key,
                single_step,
                self.fixup_close_rx.clone(),
            )
            .await;
    }

    /// force_merge enqueues a merge fixup.
    pub async fn add_merge(
        &self,
        parent_partition_key: u64,
        partition_key: u64,
        single_step: bool,
    ) {
        self.fixups
            .add_merge(
                parent_partition_key,
                partition_key,
                single_step,
                self.fixup_close_rx.clone(),
            )
            .await;
    }

    /// setup_insert_context sets up the given context for an insert operation.
    /// Before performing an insert, we need to search for the best
    /// partition with the closest centroid to the query vector. The
    /// partition in which to insert the vector is at the parent of the
    /// given level.
    fn setup_insert_context(&self, ctx: &mut Context<'_>, level: Level) {
        let options = SearchOptions::new(self.options.base_beam_size);
        self.setup_context(ctx, level + 1, options);
        ctx.for_insert = true;
    }

    /// setup_delete_context sets up the given context for a delete operation.
    fn setup_delete_context(&self, ctx: &mut Context<'_>) {
        let options = SearchOptions::new(self.options.base_beam_size.saturating_mul(2));
        self.setup_context(ctx, LEAF_LEVEL, options);
        ctx.for_delete = true;
    }

    /// Sets up the given context at the start of an operation.
    fn setup_context(&self, ctx: &mut Context<'_>, level: Level, mut options: SearchOptions) {
        ctx.distance_metric = self.distance_metric;
        ctx.level = level;
        ctx.for_insert = false;
        ctx.for_delete = false;
        if options.base_beam_size == 0 {
            options.base_beam_size = self.options.base_beam_size;
        }
        ctx.options = options;
        ctx.query.clear();
    }

    /// Validates that `vec` matches the index dimensionality.
    fn validate_query_dims(&self, vec: VectorRef<'_>) -> Result<()> {
        if vec.len() != self.dims {
            return Err(Error::Other(Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "vector length mismatch: expected {}, got {}",
                    self.dims,
                    vec.len()
                ),
            ))));
        }
        Ok(())
    }

    /// search_for_update_helper searches for the best partition in which to add
    /// or from which to remove a vector, and then calls the update function. If
    /// that returns ConditionFailedError, then the partition does not allow
    /// adds or removes, so searchForUpdateHelper tries again with another
    /// partition, and so on. Eventually, the search will succeed, and
    /// searchForUpdateHelper returns a search result containing the partition
    /// to update (or None if no partition can be found in the Delete case).
    ///
    /// There are two cases to consider, depending on whether we're updating a
    /// root partition or a non-root partition:
    ///
    ///  1. Root partition: If the root partition does not allow updates, then
    ///     we need to instead update one of its target partitions. However,
    ///     there are race conditions where those can be splitting in turn, in
    ///     which case we need to retry the search.
    ///  2. Non-root partition: If the top search result does not allow updates,
    ///     then we try the next best result, and so on.
    ///
    /// Note that it's possible for retry to switch back and forth between #1
    /// and #2, if we're racing with levels being added to or removed from the
    /// tree.
    async fn search_for_update_helper<'txn, U>(
        &self,
        ctx: &mut Context<'txn>,
        update_fn: &mut U,
        delete_key: Option<KeyBytes>,
        remaining_attempts: usize,
    ) -> Result<Option<SearchResult>>
    where
        U: UpdateFn<'txn>,
    {
        let mut searcher = std::mem::take(&mut ctx.searcher);
        let res = self
            .search_for_update_helper_with_searcher(
                &mut searcher,
                ctx,
                update_fn,
                delete_key,
                remaining_attempts,
            )
            .await;
        ctx.searcher = searcher;
        res
    }

    /// Implementation of [`search_for_update_helper`] using the provided
    /// [`Searcher`] scratch.
    async fn search_for_update_helper_with_searcher<'txn, U>(
        &self,
        searcher: &mut Searcher,
        ctx: &mut Context<'txn>,
        update_fn: &mut U,
        delete_key: Option<KeyBytes>,
        mut remaining_attempts: usize,
    ) -> Result<Option<SearchResult>>
    where
        U: UpdateFn<'txn>,
    {
        ctx.temp_search_set.clear();
        // Update operations only need keys and distances. Avoid carrying vectors
        // through the search pipeline (leaf vectors / interior centroids).
        ctx.temp_search_set.include_vectors = false;
        ctx.query.set_leaf_vectors_randomized(true);
        ctx.temp_search_set.max_extra_results = 0;
        if ctx.for_insert {
            ctx.temp_search_set.max_results = 1;
            ctx.temp_search_set.match_key = None;
        } else {
            ctx.temp_search_set.max_results = 1;
            ctx.temp_search_set.match_key = delete_key.clone();
        }

        searcher.init();

        while remaining_attempts > 0 {
            let result = match ctx.temp_search_set.pop_best_result() {
                Some(r) => r,
                None => {
                    remaining_attempts -= 1;
                    let mut temp_search_set =
                        std::mem::replace(&mut ctx.temp_search_set, SearchSet::new());
                    let ok = searcher.next(self, ctx, &mut temp_search_set).await?;
                    ctx.temp_search_set = temp_search_set;
                    if !ok {
                        if ctx.for_insert {
                            searcher.init();
                            continue;
                        }
                        break;
                    }
                    continue;
                }
            };

            remaining_attempts -= 1;
            let child_key = result.child_key.clone();
            let parent_partition_key = result.parent_partition_key;
            let update_res = update_fn.call(ctx, result).await;
            match update_res {
                Ok(result) => {
                    if ctx.for_delete {
                        // Don't perform the inconsistent scan for the delete case, since we've
                        // already scanned the partition in order to find the vector to delete and
                        // enqueued any needed split/merge fixup.
                        return Ok(Some(result));
                    }

                    // Do an inconsistent scan of the partition to see if it might be ready to
                    // split. This is necessary because the search does not scan leaf partitions.
                    // Unless we do this, we may never realize the partition is oversized.
                    //
                    // NOTE: The scan is not performed in the scope of the current transaction,
                    // so it will not reflect the effects of this operation. That's OK, since it's
                    // not necessary to split at exactly the point where the partition becomes
                    // oversized.
                    if ctx.options.allow_fixups && ctx.options.check_insert_partition_for_split {
                        let partition_key = match &result.child_key {
                            ChildKey::PartitionKey(pk) => *pk,
                            ChildKey::VectorKey(_) => return Ok(Some(result)),
                        };
                        let count = self
                            .store
                            .estimate_partition_count(
                                partition_key,
                                self.options.max_partition_size,
                            )
                            .await?;
                        if count >= self.options.max_partition_size {
                            self.add_split(parent_partition_key, partition_key, false)
                                .await;
                        }
                    }

                    return Ok(Some(result));
                }
                Err(e) => match e {
                    Error::ConditionFailed => {
                        if ctx.for_insert {
                            let source_partition_key = match child_key {
                                ChildKey::PartitionKey(pk) => pk,
                                ChildKey::VectorKey(_) => continue,
                            };
                            let parent_partition_key = if source_partition_key == ROOT_KEY {
                                ROOT_KEY
                            } else {
                                parent_partition_key
                            };
                            let metadata = ctx
                                .txn
                                .get_partition_metadata(source_partition_key, false)
                                .await?;
                            let mut temp_search_set =
                                std::mem::replace(&mut ctx.temp_search_set, SearchSet::new());
                            self.fallback_on_targets(
                                ctx,
                                &mut temp_search_set,
                                parent_partition_key,
                                source_partition_key,
                                metadata.state_details,
                            )
                            .await?;
                            ctx.temp_search_set = temp_search_set;
                        }
                    }
                    Error::PartitionNotFound => continue,
                    other => return Err(other),
                },
            }
        }

        if ctx.for_insert {
            return Err(Error::Other(Box::new(std::io::Error::new(
                std::io::ErrorKind::Other,
                format!(
                    "search failed to find a partition (level={}) that allows inserts",
                    ctx.level
                ),
            ))));
        }

        Ok(None)
    }

    /// fallback_on_targets is called when none of the partitions returned by a
    /// search allow inserting a vector, because they are in a Draining or
    /// Deleting state. Instead, the search needs to continue with the target
    /// partitions of the split (or merge). fallbackOnTargets returns an ordered
    /// list of search results for the targets.
    async fn fallback_on_targets(
        &self,
        ctx: &mut Context<'_>,
        search_set: &mut SearchSet,
        parent_partition_key: u64,
        _source_partition_key: u64,
        state: PartitionStateDetails,
    ) -> Result<()> {
        match state.state {
            PartitionState::DrainingForSplit => {
                let target1 = state.target1;
                let target2 = state.target2;
                if target1 == INVALID_KEY || target2 == INVALID_KEY {
                    return Ok(());
                }

                let mut targets = Vec::with_capacity(2);
                for target in [target1, target2] {
                    match ctx.txn.get_partition_metadata(target, false).await {
                        Ok(metadata) => targets.push(SearchResult {
                            query_distance: 0.0,
                            error_bound: 0.0,
                            centroid_distance: 0.0,
                            parent_partition_key,
                            child_key: ChildKey::PartitionKey(target),
                            vector: Some(metadata.centroid),
                        }),
                        Err(Error::PartitionNotFound) => {}
                        Err(e) => return Err(e),
                    }
                }

                if targets.is_empty() {
                    return Ok(());
                }

                ctx.query
                    .compute_exact_distances(self.distance_metric, ctx.level, &mut targets)
                    .map_err(|e| {
                        Error::Other(Box::new(std::io::Error::new(
                            std::io::ErrorKind::Other,
                            e.to_string(),
                        )))
                    })?;

                if !search_set.include_vectors {
                    // The vectors in `targets` are only needed for distance computation.
                    // Drop them before adding to the set to avoid carrying centroids through
                    // the update search pipeline.
                    for target in &mut targets {
                        target.vector = None;
                    }
                }

                search_set.add_all(targets);
            }
            PartitionState::DeletingForSplit | PartitionState::Merging => {
                // No targets to fallback on.
            }
            _ => {
                return Err(Error::Other(Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("unexpected fallback state {}", state),
                ))));
            }
        }
        Ok(())
    }

    /// remove_from_partition calls the store to remove a vector, by its key,
    /// from an existing partition.
    async fn remove_from_partition(
        &self,
        ctx: &mut Context<'_>,
        partition_key: u64,
        level: Level,
        child_key: ChildKey,
    ) -> Result<()> {
        ctx.txn
            .remove_from_partition(partition_key, level, child_key)
            .await?;
        Ok(())
    }

    /// search_helper searches the tree for nearest matches to the query vector
    /// and adds them to the given search set. The target search set is first
    /// cleared.
    pub(crate) async fn search_helper(
        &self,
        ctx: &mut Context<'_>,
        search_set: &mut SearchSet,
    ) -> Result<()> {
        let mut searcher = std::mem::take(&mut ctx.searcher);

        search_set.clear();
        ctx.query.set_leaf_vectors_randomized(
            !(search_set.include_vectors && search_set.return_original_vectors),
        );
        searcher.init();
        let next_res = searcher.next(self, ctx, search_set).await;

        // Restore searcher state before returning.
        ctx.searcher = searcher;

        let ok = next_res?;
        if !ok {
            return Err(Error::Other(Box::new(std::io::Error::new(
                std::io::ErrorKind::Other,
                "expected searcher.next to return true",
            ))));
        }
        Ok(())
    }

    #[cfg(test)]
    /// Best-effort formatted view of a subtree rooted at `root_key`.
    pub async fn format(&self, root_key: u64) -> Result<String> {
        let mut buf = String::new();
        self.format_partition_recursive(root_key, String::new(), String::new(), &mut buf)
            .await?;
        Ok(buf)
    }

    #[cfg(test)]
    fn format_partition_recursive<'a>(
        &'a self,
        partition_key: u64,
        parent_prefix: String,
        child_prefix: String,
        buf: &'a mut String,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let partition = match self.store.try_get_partition(partition_key).await {
                Ok(p) => p,
                Err(Error::PartitionNotFound) => {
                    buf.push_str(&parent_prefix);
                    buf.push_str("• ");
                    buf.push_str(&partition_key.to_string());
                    if partition_key != ROOT_KEY {
                        buf.push_str(" [MISSING]\n");
                    } else {
                        buf.push('\n');
                    }
                    return Ok(());
                }
                Err(e) => return Err(e),
            };

            // Display centroid in original space.
            let random = partition.centroid().as_ref();
            let mut original = vec![0.0f32; random.len()];
            let _ = self.unrandomize_vector(random, &mut original);

            buf.push_str(&parent_prefix);
            buf.push_str("• ");
            buf.push_str(&partition_key.to_string());
            buf.push(' ');
            buf.push_str(&format!("{:?}", original));
            let details = &partition.metadata().state_details;
            if details.state != PartitionState::Ready {
                buf.push_str(" (");
                buf.push_str(&details.to_string());
                buf.push(')');
            }
            buf.push('\n');

            if partition.count() == 0 {
                return Ok(());
            }

            buf.push_str(&child_prefix);
            buf.push_str("│\n");

            for (i, child_key) in partition.child_keys().iter().enumerate() {
                let is_last = i + 1 == partition.count();

                let mut this_parent_prefix = child_prefix.clone();
                if is_last {
                    this_parent_prefix.push_str("└───");
                } else {
                    this_parent_prefix.push_str("├───");
                }

                if partition.level() == LEAF_LEVEL {
                    buf.push_str(&this_parent_prefix);
                    buf.push_str("• ");
                    match child_key {
                        ChildKey::VectorKey(bytes) => buf.push_str(&format!("{:?}", bytes)),
                        ChildKey::PartitionKey(pk) => buf.push_str(&pk.to_string()),
                    }
                    buf.push('\n');
                    continue;
                }

                let mut next_child_prefix = child_prefix.clone();
                if is_last {
                    next_child_prefix.push_str("    ");
                } else {
                    next_child_prefix.push_str("│   ");
                }

                let next_key = match child_key {
                    ChildKey::PartitionKey(pk) => *pk,
                    ChildKey::VectorKey(_) => INVALID_KEY,
                };
                if next_key == INVALID_KEY {
                    continue;
                }

                self.format_partition_recursive(
                    next_key,
                    this_parent_prefix,
                    next_child_prefix,
                    buf,
                )
                .await?;
            }

            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use bytes::Bytes;
    use tikv_client::Key;
    use tokio::sync::oneshot;

    use super::*;
    use crate::{
        Vector,
        encoding::{encode_index_key_prefix, encode_metadata_key},
        fixup::processor::FixupType,
        kv_client_mock::MockKvTxnClient,
        kvstore::KvStore,
        partition::ROOT_KEY,
        partition_meta::{LEAF_LEVEL, PartitionMetadata, PartitionStateDetails, SECOND_LEVEL},
    };

    async fn new_mock_store(dims: usize) -> Arc<KvStore> {
        let mock_client = MockKvTxnClient::new();
        let store = KvStore::new(Box::new(mock_client), 1, 1, 1, dims)
            .await
            .unwrap();
        Arc::new(store)
    }

    fn drain_all(search_set: &mut SearchSet) -> Vec<SearchResult> {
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

    fn brute_force_top_k(
        query: VectorRef<'_>,
        data: &[(Vec<f32>, Vec<u8>)],
        k: usize,
    ) -> Vec<Vec<u8>> {
        let mut scored: Vec<(f64, Vec<u8>)> = data
            .iter()
            .map(|(v, key)| {
                (
                    crate::vector::measure_distance(
                        DistanceMetric::L2Squared,
                        query,
                        VectorRef::from_f32(v),
                    ),
                    key.clone(),
                )
            })
            .collect();
        scored.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap());
        scored.into_iter().take(k).map(|(_, key)| key).collect()
    }

    #[tokio::test]
    async fn test_batch_insert_into_empty_index_locks_root_metadata_once() {
        let mock_client = MockKvTxnClient::new();
        let store = Arc::new(
            KvStore::new(Box::new(mock_client.clone()), 1, 1, 1, 2)
                .await
                .unwrap(),
        );
        let index = Index::new(
            store.clone(),
            2,
            DistanceMetric::L2Squared,
            0,
            IndexOptions::new_deterministic(false, 0),
        )
        .await
        .unwrap();

        mock_client.clear_for_update_trace();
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
                            .batch_insert(
                                &mut ctx,
                                vec![(Vector::copy_from_f32(&[1.0, 0.0]), Bytes::from(vec![1]))],
                            )
                            .await?;
                        Ok(())
                    })
                }
            })
            .await
            .unwrap();

        let locks = mock_client.take_for_update_trace();
        let prefix = encode_index_key_prefix(1, 1, 1);
        let root_metadata_key: Key = encode_metadata_key(&prefix, ROOT_KEY).into();
        let root_metadata_locks = locks
            .iter()
            .filter(|key| *key == &root_metadata_key)
            .count();
        assert_eq!(
            root_metadata_locks, 1,
            "expected exactly one root metadata lock, got locks={locks:?}"
        );
    }

    #[tokio::test]
    async fn test_transform_vector_l2_is_identity_with_rot_none() {
        let store = new_mock_store(3).await;
        let index = Index::new(
            store,
            3,
            DistanceMetric::L2Squared,
            0,
            IndexOptions::new_deterministic(true, 1),
        )
        .await
        .unwrap();

        let original = [3.0f32, 4.0f32, 0.0f32];
        let mut randomized = vec![0.0f32; 3];
        index
            .transform_vector(VectorRef::from_f32(&original), &mut randomized)
            .unwrap();
        assert_eq!(randomized, original);

        let mut recovered = vec![0.0f32; 3];
        index
            .unrandomize_vector(VectorRef::from_f32(&randomized), &mut recovered)
            .unwrap();
        assert_eq!(recovered, original);
    }

    #[tokio::test]
    async fn test_transform_vector_cosine_normalizes() {
        let store = new_mock_store(2).await;
        let index = Index::new(
            store,
            2,
            DistanceMetric::Cosine,
            0,
            IndexOptions::new_deterministic(true, 1),
        )
        .await
        .unwrap();

        let original = [3.0f32, 4.0f32];
        let mut randomized = vec![0.0f32; 2];
        index
            .transform_vector(VectorRef::from_f32(&original), &mut randomized)
            .unwrap();

        let norm = crate::vector::norm(VectorRef::from_f32(&randomized));
        assert!((norm - 1.0).abs() < 1e-5, "unexpected norm: {}", norm);
        assert!((randomized[0] - 0.6).abs() < 1e-4);
        assert!((randomized[1] - 0.8).abs() < 1e-4);

        let mut recovered = vec![0.0f32; 2];
        index
            .unrandomize_vector(VectorRef::from_f32(&randomized), &mut recovered)
            .unwrap();
        assert!((recovered[0] - randomized[0]).abs() < 1e-6);
        assert!((recovered[1] - randomized[1]).abs() < 1e-6);
    }

    #[tokio::test]
    async fn test_insert_applies_rot_transform() {
        let store = new_mock_store(2).await;
        let mut options = IndexOptions::new_deterministic(true, 1);
        options.rot_algorithm = RotAlgorithm::Matrix;
        let index = Index::new(store.clone(), 2, DistanceMetric::L2Squared, 7, options)
            .await
            .unwrap();

        let original = [1.0f32, 2.0f32];
        let mut transformed = vec![0.0f32; 2];
        index
            .transform_vector(VectorRef::from_f32(&original), &mut transformed)
            .unwrap();

        let mut differs = false;
        for (expected, value) in transformed.iter().zip(original.iter()) {
            if (expected - value).abs() > 1e-6 {
                differs = true;
                break;
            }
        }
        assert!(differs, "expected ROT to change the vector");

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
                            .insert(
                                &mut ctx,
                                VectorRef::from_f32(&original),
                                Bytes::from(vec![1]),
                            )
                            .await?;
                        Ok(())
                    })
                }
            })
            .await
            .unwrap();

        let root = store.try_get_partition(ROOT_KEY).await.unwrap();
        assert_eq!(root.vectors().len(), 1);
        let stored = &root.vectors()[0];
        for (stored_value, expected_value) in stored.iter().zip(transformed.iter()) {
            assert!(
                (stored_value - expected_value).abs() < 1e-6,
                "stored value {:?} did not match transformed {:?}",
                stored_value,
                expected_value
            );
        }

        let results = store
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
                        let mut search_set = SearchSet::new();
                        search_set.max_results = 1;
                        index
                            .search(
                                &mut ctx,
                                VectorRef::from_f32(&original),
                                &mut search_set,
                                SearchOptions::default(),
                            )
                            .await?;
                        Ok(drain_all(&mut search_set))
                    })
                }
            })
            .await
            .unwrap();
        assert_eq!(results.len(), 1);
        let result_vector = results[0].vector.as_ref().expect("expected vector");
        for (value, expected) in result_vector.iter().zip(original.iter()) {
            assert!(
                (value - expected).abs() < 1e-5,
                "search result value {:?} did not match original {:?}",
                value,
                expected
            );
        }
    }

    #[tokio::test]
    async fn test_leaf_exact_distances_work_with_randomized_results() {
        let store = new_mock_store(3).await;
        let mut options = IndexOptions::new_deterministic(true, 1);
        options.rot_algorithm = RotAlgorithm::Matrix;
        let index = Index::new(store.clone(), 3, DistanceMetric::L2Squared, 7, options)
            .await
            .unwrap();

        let query = [1.0f32, 2.0f32, 3.0f32];
        let other = [2.0f32, 2.0f32, 3.0f32];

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
                            .insert(&mut ctx, VectorRef::from_f32(&query), Bytes::from(vec![1]))
                            .await?;
                        index
                            .insert(&mut ctx, VectorRef::from_f32(&other), Bytes::from(vec![2]))
                            .await?;

                        let mut search_set = SearchSet::new();
                        search_set.max_results = 2;
                        search_set.max_extra_results = 0;
                        search_set.return_original_vectors = false;

                        index
                            .search(
                                &mut ctx,
                                VectorRef::from_f32(&query),
                                &mut search_set,
                                SearchOptions::default(),
                            )
                            .await?;

                        let mut results = drain_all(&mut search_set);
                        assert_eq!(results.len(), 2);

                        // Leaf vectors should be randomized when returning in ROT space.
                        for result in &results {
                            let vector = result.vector.as_ref().expect("expected vector");
                            let mut recovered = vec![0.0f32; 3];
                            index
                                .unrandomize_vector(vector.as_ref(), &mut recovered)
                                .unwrap();
                            let expected = match result.child_key {
                                ChildKey::VectorKey(ref key) if key.as_ref() == [1] => &query,
                                ChildKey::VectorKey(ref key) if key.as_ref() == [2] => &other,
                                _ => panic!("unexpected child key: {:?}", result.child_key),
                            };
                            for (a, b) in recovered.iter().zip(expected.iter()) {
                                assert!((a - b).abs() < 1e-3, "unexpected recovered vector");
                            }
                        }

                        // Exact distance computation should operate in ROT space for
                        // randomized leaf vectors.
                        for result in &mut results {
                            result.query_distance = 0.0;
                            result.error_bound = 123.0;
                        }
                        ctx.query
                            .compute_exact_distances(
                                DistanceMetric::L2Squared,
                                LEAF_LEVEL,
                                &mut results,
                            )
                            .unwrap();

                        for result in &results {
                            match result.child_key {
                                ChildKey::VectorKey(ref key) if key.as_ref() == [1] => {
                                    assert!((result.query_distance - 0.0).abs() < 1e-6);
                                }
                                ChildKey::VectorKey(ref key) if key.as_ref() == [2] => {
                                    assert!((result.query_distance - 1.0).abs() < 1e-6);
                                }
                                _ => panic!("unexpected child key: {:?}", result.child_key),
                            }
                            assert_eq!(result.error_bound, 0.0);
                        }

                        Ok(())
                    })
                }
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_search_without_vectors_ignores_return_original_vectors() {
        let store = new_mock_store(2).await;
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
                            .insert(
                                &mut ctx,
                                VectorRef::from_f32(&[1.0, 0.0]),
                                Bytes::from(vec![1]),
                            )
                            .await?;
                        Ok(())
                    })
                }
            })
            .await
            .unwrap();

        let results = store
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
                        let mut search_set = SearchSet::new();
                        search_set.max_results = 1;
                        search_set.include_vectors = false;

                        index
                            .search(
                                &mut ctx,
                                VectorRef::from_f32(&[1.0, 0.0]),
                                &mut search_set,
                                SearchOptions::default(),
                            )
                            .await?;
                        Ok(drain_all(&mut search_set))
                    })
                }
            })
            .await
            .unwrap();

        assert_eq!(results.len(), 1);
        assert_eq!(
            results[0].child_key,
            ChildKey::VectorKey(Bytes::from(vec![1]))
        );
        assert_eq!(results[0].vector, None);
    }

    #[tokio::test]
    async fn test_fallback_on_targets_drops_vectors_when_disabled() {
        let store = new_mock_store(2).await;
        let index = Index::new(
            store.clone(),
            2,
            DistanceMetric::L2Squared,
            0,
            IndexOptions::new_deterministic(true, 1),
        )
        .await
        .unwrap();

        let target1 = store.make_partition_key().await.unwrap();
        let target2 = store.make_partition_key().await.unwrap();
        let meta1 = PartitionMetadata::new_ready(LEAF_LEVEL, Vector::copy_from_f32(&[0.0, 0.0]));
        let meta2 = PartitionMetadata::new_ready(LEAF_LEVEL, Vector::copy_from_f32(&[1.0, 0.0]));
        store
            .try_create_empty_partition(target1, &meta1)
            .await
            .unwrap();
        store
            .try_create_empty_partition(target2, &meta2)
            .await
            .unwrap();

        let results = store
            .run_transaction_typed({
                let index = index.clone();
                move |txn| {
                    Box::pin(async move {
                        let mut ctx = Context::new(
                            txn,
                            DistanceMetric::L2Squared,
                            SECOND_LEVEL,
                            SearchOptions::default(),
                        );
                        ctx.query.init_original(
                            DistanceMetric::L2Squared,
                            VectorRef::from_f32(&[0.0, 0.0]),
                            &index.rot,
                        );

                        let mut search_set = SearchSet::new();
                        search_set.max_results = 2;
                        search_set.max_extra_results = 0;
                        search_set.include_vectors = false;

                        let mut state = PartitionStateDetails::default();
                        state.make_draining_for_split(target1, target2);

                        index
                            .fallback_on_targets(
                                &mut ctx,
                                &mut search_set,
                                ROOT_KEY,
                                ROOT_KEY,
                                state,
                            )
                            .await?;
                        Ok(drain_all(&mut search_set))
                    })
                }
            })
            .await
            .unwrap();

        assert_eq!(results.len(), 2);
        assert!(results.iter().all(|r| r.vector.is_none()));
    }

    #[tokio::test]
    async fn test_insert_search_delete_root_leaf_round_trip() {
        let store = new_mock_store(2).await;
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
                            .insert(
                                &mut ctx,
                                VectorRef::from_f32(&[1.0, 0.0]),
                                Bytes::from(vec![1]),
                            )
                            .await?;
                        index
                            .insert(
                                &mut ctx,
                                VectorRef::from_f32(&[2.0, 0.0]),
                                Bytes::from(vec![2]),
                            )
                            .await?;
                        Ok(())
                    })
                }
            })
            .await
            .unwrap();

        let root = store.try_get_partition(ROOT_KEY).await.unwrap();
        assert_eq!(root.count(), 2);

        let results = store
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
                        let mut search_set = SearchSet::new();
                        search_set.max_results = 10;
                        search_set.max_extra_results = 0;
                        index
                            .search(
                                &mut ctx,
                                VectorRef::from_f32(&[0.0, 0.0]),
                                &mut search_set,
                                SearchOptions::default(),
                            )
                            .await?;
                        Ok(drain_all(&mut search_set))
                    })
                }
            })
            .await
            .unwrap();

        assert_eq!(results.len(), 2);
        assert!(results[0].query_distance <= results[1].query_distance);

        // Delete the nearest vector.
        let deleted = store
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
                            .delete(
                                &mut ctx,
                                VectorRef::from_f32(&[1.0, 0.0]),
                                Bytes::from(vec![1]),
                            )
                            .await
                    })
                }
            })
            .await
            .unwrap();
        assert!(deleted);

        let results = store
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
                        let mut search_set = SearchSet::new();
                        search_set.max_results = 10;
                        index
                            .search(
                                &mut ctx,
                                VectorRef::from_f32(&[0.0, 0.0]),
                                &mut search_set,
                                SearchOptions::default(),
                            )
                            .await?;
                        Ok(drain_all(&mut search_set))
                    })
                }
            })
            .await
            .unwrap();

        assert_eq!(results.len(), 1);
        assert_eq!(
            results[0].child_key,
            ChildKey::VectorKey(Bytes::from(vec![2]))
        );
    }

    #[tokio::test]
    async fn test_basic_lifecycle_insert_search_delete_and_reopen() {
        let client = MockKvTxnClient::new();
        let store = Arc::new(
            KvStore::new(Box::new(client.clone()), 1, 1, 1, 2)
                .await
                .unwrap(),
        );
        let index = Index::new(
            store.clone(),
            2,
            DistanceMetric::L2Squared,
            0,
            IndexOptions::new_deterministic(true, 1),
        )
        .await
        .unwrap();

        let mut data: Vec<(Vec<f32>, Vec<u8>)> = Vec::new();
        for i in 0..20u8 {
            let x = (i as f32) * 0.25;
            let y = ((i as f32) * 0.5).sin();
            data.push((vec![x, y], vec![i]));
        }

        store
            .run_transaction_typed({
                let index = index.clone();
                let data = data.clone();
                move |txn| {
                    Box::pin(async move {
                        let mut ctx = Context::new(
                            txn,
                            DistanceMetric::L2Squared,
                            LEAF_LEVEL,
                            SearchOptions::default(),
                        );
                        for (v, key) in data {
                            index
                                .insert(&mut ctx, VectorRef::from_f32(&v), key.into())
                                .await?;
                        }
                        Ok(())
                    })
                }
            })
            .await
            .unwrap();

        let query = VectorRef::from_f32(&[1.0, 0.2]);
        let expected_top5 = brute_force_top_k(query, &data, 5);

        let results = store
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
                        let mut search_set = SearchSet::new();
                        search_set.max_results = 5;
                        search_set.max_extra_results = 0;
                        index
                            .search(&mut ctx, query, &mut search_set, SearchOptions::default())
                            .await?;
                        Ok(search_set.pop_results())
                    })
                }
            })
            .await
            .unwrap();

        assert_eq!(results.len(), 5);
        let got_keys: Vec<Vec<u8>> = results
            .iter()
            .map(|r| r.child_key.key_bytes().unwrap().to_vec())
            .collect();
        assert_eq!(got_keys, expected_top5);

        // Delete the nearest vector.
        let to_delete = expected_top5[0].clone();
        let deleted = store
            .run_transaction_typed({
                let index = index.clone();
                let to_delete = to_delete.clone();
                move |txn| {
                    Box::pin(async move {
                        let mut ctx = Context::new(
                            txn,
                            DistanceMetric::L2Squared,
                            LEAF_LEVEL,
                            SearchOptions::default(),
                        );
                        index.delete(&mut ctx, query, to_delete.into()).await
                    })
                }
            })
            .await
            .unwrap();
        assert!(deleted);

        let results = store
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
                        let mut search_set = SearchSet::new();
                        search_set.max_results = 50;
                        index
                            .search(&mut ctx, query, &mut search_set, SearchOptions::default())
                            .await?;
                        Ok(drain_all(&mut search_set))
                    })
                }
            })
            .await
            .unwrap();

        assert!(
            !results
                .iter()
                .any(|r| r.child_key.key_bytes() == Some(to_delete.as_ref())),
            "deleted key should not be returned by search"
        );

        // Close/reopen and verify persistence.
        drop(store);
        drop(index);

        let store2 = Arc::new(KvStore::new(Box::new(client), 1, 1, 1, 2).await.unwrap());
        let index2 = Index::new(
            store2.clone(),
            2,
            DistanceMetric::L2Squared,
            0,
            IndexOptions::new_deterministic(true, 1),
        )
        .await
        .unwrap();

        let results = store2
            .run_transaction_typed({
                let index = index2.clone();
                move |txn| {
                    Box::pin(async move {
                        let mut ctx = Context::new(
                            txn,
                            DistanceMetric::L2Squared,
                            LEAF_LEVEL,
                            SearchOptions::default(),
                        );
                        let mut search_set = SearchSet::new();
                        search_set.max_results = 50;
                        index
                            .search(&mut ctx, query, &mut search_set, SearchOptions::default())
                            .await?;
                        Ok(drain_all(&mut search_set))
                    })
                }
            })
            .await
            .unwrap();

        assert_eq!(results.len(), 19);
        assert!(
            !results
                .iter()
                .any(|r| r.child_key.key_bytes() == Some(to_delete.as_ref())),
            "deleted key should not reappear after reopen"
        );
    }

    #[tokio::test]
    async fn test_search_for_insert_returns_partition_and_centroid() {
        let store = new_mock_store(2).await;
        let index = Index::new(
            store.clone(),
            2,
            DistanceMetric::L2Squared,
            0,
            IndexOptions::new_deterministic(true, 1),
        )
        .await
        .unwrap();

        let result = store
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
                            .search_for_insert(&mut ctx, VectorRef::from_f32(&[0.0, 0.0]))
                            .await
                    })
                }
            })
            .await
            .unwrap();

        assert_eq!(result.child_key, ChildKey::PartitionKey(ROOT_KEY));
        assert_eq!(result.vector, Some(Vector::zeros(2)));
    }

    #[tokio::test]
    async fn test_delete_returns_false_when_key_missing() {
        let store = new_mock_store(2).await;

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
                            .insert(
                                &mut ctx,
                                VectorRef::from_f32(&[1.0, 0.0]),
                                Bytes::from(vec![1]),
                            )
                            .await?;
                        Ok(())
                    })
                }
            })
            .await
            .unwrap();

        let deleted = store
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
                            .delete(
                                &mut ctx,
                                VectorRef::from_f32(&[9.0, 9.0]),
                                Bytes::from(vec![2]),
                            )
                            .await
                    })
                }
            })
            .await
            .unwrap();
        assert!(!deleted);

        let root = store.try_get_partition(ROOT_KEY).await.unwrap();
        assert_eq!(root.count(), 1);
    }

    #[tokio::test]
    async fn test_insert_enqueues_split_fixup_when_partition_reaches_max_size() {
        let store = new_mock_store(2).await;
        // Disable deterministic mode so `next_fixup` doesn't block, and prevent
        // worker spawning so we can observe queued fixups.
        let mut opts = IndexOptions::new_deterministic(false, 0);
        opts.max_partition_size = 2;
        let index = Index::new(store.clone(), 2, DistanceMetric::L2Squared, 0, opts)
            .await
            .unwrap();

        // First insert should not enqueue a split.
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
                            .insert(
                                &mut ctx,
                                VectorRef::from_f32(&[1.0, 0.0]),
                                Bytes::from(vec![1]),
                            )
                            .await?;
                        Ok(())
                    })
                }
            })
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_millis(50), index.fixups().next_fixup())
            .await
            .unwrap_err();

        // Second insert brings the partition to max size, but the store-level count
        // is read outside the transaction, so the split fixup can be observed on
        // a subsequent operation.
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
                            .insert(
                                &mut ctx,
                                VectorRef::from_f32(&[2.0, 0.0]),
                                Bytes::from(vec![2]),
                            )
                            .await?;
                        Ok(())
                    })
                }
            })
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_millis(50), index.fixups().next_fixup())
            .await
            .unwrap_err();

        // Third insert should observe the partition as oversized and enqueue exactly
        // one split.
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
                            .insert(
                                &mut ctx,
                                VectorRef::from_f32(&[3.0, 0.0]),
                                Bytes::from(vec![3]),
                            )
                            .await?;
                        Ok(())
                    })
                }
            })
            .await
            .unwrap();

        let fixup = tokio::time::timeout(Duration::from_secs(1), index.fixups().next_fixup())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fixup.typ, FixupType::Split);
        assert_eq!(fixup.partition_key, ROOT_KEY);

        // Further inserts should not enqueue duplicate split fixups for the same
        // partition.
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
                            .insert(
                                &mut ctx,
                                VectorRef::from_f32(&[4.0, 0.0]),
                                Bytes::from(vec![4]),
                            )
                            .await?;
                        Ok(())
                    })
                }
            })
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_millis(50), index.fixups().next_fixup())
            .await
            .unwrap_err();
    }

    #[tokio::test]
    async fn test_batch_insert_enqueues_split_fixup_without_subsequent_insert() {
        let store = new_mock_store(2).await;
        // Disable deterministic mode so `next_fixup` doesn't block, and prevent
        // worker spawning so we can observe queued fixups.
        let mut opts = IndexOptions::new_deterministic(false, 0);
        opts.max_partition_size = 2;
        let index = Index::new(store.clone(), 2, DistanceMetric::L2Squared, 0, opts)
            .await
            .unwrap();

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
                            .batch_insert(
                                &mut ctx,
                                vec![
                                    (Vector::copy_from_f32(&[1.0, 0.0]), Bytes::from(vec![1])),
                                    (Vector::copy_from_f32(&[2.0, 0.0]), Bytes::from(vec![2])),
                                ],
                            )
                            .await?;
                        Ok(())
                    })
                }
            })
            .await
            .unwrap();

        let fixup = tokio::time::timeout(Duration::from_secs(1), index.fixups().next_fixup())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fixup.typ, FixupType::Split);
        assert_eq!(fixup.partition_key, ROOT_KEY);
        assert_eq!(fixup.parent_partition_key, INVALID_KEY);
    }

    #[tokio::test]
    async fn test_batch_insert_acquires_partition_metadata_locks_in_key_order() {
        use std::collections::BTreeSet;

        let client = MockKvTxnClient::new();
        let store = KvStore::new(Box::new(client.clone()), 1, 1, 1, 1)
            .await
            .unwrap();
        let store = Arc::new(store);

        let mut opts = IndexOptions::new_deterministic(true, 1);
        opts.max_partition_size = 4;
        opts.min_partition_size = 2;

        let index = Index::new(store.clone(), 1, DistanceMetric::L2Squared, 0, opts)
            .await
            .unwrap();

        // Insert 4 vectors in separate transactions so the root is eligible for
        // splitting without enqueuing split fixups via the per-insert check.
        for i in 0..4u8 {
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
                                .insert(
                                    &mut ctx,
                                    VectorRef::from_f32(&[i as f32]),
                                    Bytes::from(vec![i]),
                                )
                                .await?;
                            Ok(())
                        })
                    }
                })
                .await
                .unwrap();
        }

        index.add_split(INVALID_KEY, ROOT_KEY, false).await;
        index.process_fixups().await;

        // Determine which leaf partitions the probe vectors route to.
        let (pk_a, pk_b) = store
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
                        let r0 = index
                            .search_for_insert(&mut ctx, VectorRef::from_f32(&[0.0]))
                            .await?;
                        let r1 = index
                            .search_for_insert(&mut ctx, VectorRef::from_f32(&[3.0]))
                            .await?;
                        let pk0 = match r0.child_key {
                            ChildKey::PartitionKey(pk) => pk,
                            ChildKey::VectorKey(_) => unreachable!("expected partition key result"),
                        };
                        let pk1 = match r1.child_key {
                            ChildKey::PartitionKey(pk) => pk,
                            ChildKey::VectorKey(_) => unreachable!("expected partition key result"),
                        };
                        Ok((pk0, pk1))
                    })
                }
            })
            .await
            .unwrap();

        assert_ne!(
            pk_a, pk_b,
            "expected probe vectors to route to different leaf partitions"
        );

        // Clear any lock activity from setup/split routing above.
        client.clear_for_update_trace();

        // Insert in reverse partition-key order. Pre-fix, this would acquire
        // metadata locks out of order; batch_insert must instead lock partitions
        // in key order to avoid deadlocks.
        let mut records = if pk_a > pk_b {
            vec![
                (Vector::copy_from_f32(&[0.0]), Bytes::from(vec![10])),
                (Vector::copy_from_f32(&[3.0]), Bytes::from(vec![11])),
            ]
        } else {
            vec![
                (Vector::copy_from_f32(&[3.0]), Bytes::from(vec![11])),
                (Vector::copy_from_f32(&[0.0]), Bytes::from(vec![10])),
            ]
        };

        store
            .run_transaction_typed({
                let index = index.clone();
                move |txn| {
                    let records = std::mem::take(&mut records);
                    Box::pin(async move {
                        let mut ctx = Context::new(
                            txn,
                            DistanceMetric::L2Squared,
                            LEAF_LEVEL,
                            SearchOptions::default(),
                        );
                        index.batch_insert(&mut ctx, records).await?;
                        Ok(())
                    })
                }
            })
            .await
            .unwrap();

        let locks = client.take_for_update_trace();
        let unique: BTreeSet<_> = locks.iter().cloned().collect();
        assert!(
            unique.len() >= 2,
            "expected batch_insert to lock at least two partition metadata keys"
        );
        for pair in locks.windows(2) {
            assert!(
                pair[0] <= pair[1],
                "expected partition metadata locks to be acquired in key order"
            );
        }
    }

    #[tokio::test]
    async fn test_insert_blocks_when_root_metadata_locked() {
        let store = new_mock_store(1).await;
        let opts = IndexOptions::new_deterministic(true, 1);
        let index = Index::new(store.clone(), 1, DistanceMetric::L2Squared, 0, opts)
            .await
            .unwrap();

        let (lock_acquired_tx, lock_acquired_rx) = oneshot::channel::<()>();
        let (release_lock_tx, release_lock_rx) = oneshot::channel::<()>();

        let lock_task = tokio::spawn({
            let store = store.clone();
            async move {
                store
                    .run_transaction_typed(move |txn| {
                        Box::pin(async move {
                            // Acquires a pessimistic lock on the root metadata record.
                            txn.get_partition_metadata(ROOT_KEY, true /* for_update */)
                                .await?;
                            let _ = lock_acquired_tx.send(());
                            let _ = release_lock_rx.await;
                            Ok(())
                        })
                    })
                    .await
            }
        });

        tokio::time::timeout(Duration::from_secs(1), lock_acquired_rx)
            .await
            .expect("lock txn should start")
            .expect("lock txn should signal readiness");

        let mut insert_task = tokio::spawn({
            let store = store.clone();
            let index = index.clone();
            async move {
                store
                    .run_transaction_typed(move |txn| {
                        Box::pin(async move {
                            let mut ctx = Context::new(
                                txn,
                                DistanceMetric::L2Squared,
                                LEAF_LEVEL,
                                SearchOptions::default(),
                            );
                            index
                                .insert(&mut ctx, VectorRef::from_f32(&[1.0]), Bytes::from(vec![1]))
                                .await?;
                            Ok(())
                        })
                    })
                    .await
            }
        });

        tokio::time::timeout(Duration::from_millis(100), &mut insert_task)
            .await
            .unwrap_err();

        let _ = release_lock_tx.send(());

        tokio::time::timeout(Duration::from_secs(1), lock_task)
            .await
            .expect("lock txn should finish")
            .expect("lock txn should not panic")
            .expect("lock txn should commit");

        tokio::time::timeout(Duration::from_secs(1), insert_task)
            .await
            .expect("insert should complete after lock release")
            .expect("insert task should not panic")
            .expect("insert should succeed");
    }

    #[tokio::test]
    async fn test_root_split_waits_for_inflight_insert_holding_root_lock() {
        let store = new_mock_store(1).await;
        let mut opts = IndexOptions::new_deterministic(true, 1);
        opts.max_partition_size = 4;
        opts.min_partition_size = 2;
        opts.stalled_op_timeout = Duration::from_millis(5);
        let index = Index::new(store.clone(), 1, DistanceMetric::L2Squared, 42, opts)
            .await
            .unwrap();

        // Seed a few vectors so the root exists and is eligible for splitting.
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
                        for i in 0..4u8 {
                            index
                                .insert(
                                    &mut ctx,
                                    VectorRef::from_f32(&[i as f32]),
                                    Bytes::from(vec![i]),
                                )
                                .await?;
                        }
                        Ok(())
                    })
                }
            })
            .await
            .unwrap();

        // Step the root split once so the root enters the Splitting state.
        index.add_split(INVALID_KEY, ROOT_KEY, true).await;
        index.process_fixups().await;

        let root = store.try_get_partition(ROOT_KEY).await.unwrap();
        assert_eq!(root.level(), LEAF_LEVEL);
        assert_eq!(
            root.metadata().state_details.state,
            PartitionState::Splitting
        );

        // Start an insert transaction that acquires the root metadata lock and then
        // delays commit, simulating a long-running batch insert.
        let inserted_key = Bytes::from(vec![200u8]);
        let (insert_ready_tx, insert_ready_rx) = oneshot::channel::<()>();
        let (release_insert_tx, release_insert_rx) = oneshot::channel::<()>();
        let mut insert_task = tokio::spawn({
            let store = store.clone();
            let index = index.clone();
            let inserted_key = inserted_key.clone();
            async move {
                store
                    .run_transaction_typed(move |txn| {
                        Box::pin(async move {
                            let mut ctx = Context::new(
                                txn,
                                DistanceMetric::L2Squared,
                                LEAF_LEVEL,
                                SearchOptions::default(),
                            );
                            index
                                .insert(&mut ctx, VectorRef::from_f32(&[0.25f32]), inserted_key)
                                .await?;
                            let _ = insert_ready_tx.send(());
                            let _ = release_insert_rx.await;
                            Ok(())
                        })
                    })
                    .await
            }
        });

        tokio::time::timeout(Duration::from_secs(1), insert_ready_rx)
            .await
            .expect("insert txn should start")
            .expect("insert txn should signal readiness");

        // Wait for the split to be considered stalled so a worker will attempt to
        // resume it.
        tokio::time::sleep(index.options.stalled_op_timeout + Duration::from_millis(1)).await;

        // Now try to continue the root split: it must block on the root metadata lock
        // held by the in-flight insert above.
        index.add_split(INVALID_KEY, ROOT_KEY, false).await;
        let mut split_task = tokio::spawn({
            let index = index.clone();
            async move {
                index.process_fixups().await;
            }
        });

        tokio::time::timeout(Duration::from_millis(100), &mut split_task)
            .await
            .unwrap_err();

        // Release the insert and ensure both operations complete successfully.
        let _ = release_insert_tx.send(());
        tokio::time::timeout(Duration::from_secs(1), &mut insert_task)
            .await
            .expect("insert txn should finish after release")
            .expect("insert task should not panic")
            .expect("insert should succeed");

        tokio::time::timeout(Duration::from_secs(2), &mut split_task)
            .await
            .expect("root split should finish after insert commit")
            .expect("split task should not panic");

        // Root should now be a second-level partition with exactly two children.
        let root = store.try_get_partition(ROOT_KEY).await.unwrap();
        assert_eq!(root.level(), crate::partition_meta::SECOND_LEVEL);
        assert_eq!(root.metadata().state_details.state, PartitionState::Ready);
        assert_eq!(root.count(), 2);
        assert_eq!(
            store
                .estimate_partition_count(ROOT_KEY, usize::MAX)
                .await
                .unwrap(),
            2
        );

        // The vector inserted while the root was splitting must not be left behind as
        // a leaf-level KV row under the root; it must end up in one of the new leaf
        // partitions.
        let mut found = false;
        for child in root.child_keys() {
            let child_pk = match child {
                ChildKey::PartitionKey(pk) => *pk,
                ChildKey::VectorKey(_) => continue,
            };
            let leaf = store.try_get_partition(child_pk).await.unwrap();
            assert_eq!(leaf.level(), LEAF_LEVEL);
            if leaf
                .child_keys()
                .iter()
                .any(|k| matches!(k, ChildKey::VectorKey(bytes) if bytes == &inserted_key))
            {
                found = true;
            }
        }
        assert!(
            found,
            "expected inserted key to appear in a split leaf partition"
        );
    }

    #[tokio::test]
    async fn test_background_split_during_batch_inserts_succeeds_and_partitions_within_limit() {
        use std::{
            collections::HashSet,
            sync::atomic::{AtomicUsize, Ordering},
        };

        let store = new_mock_store(1).await;
        let mut opts = IndexOptions::new_deterministic(false, 1);
        opts.max_partition_size = 4;
        opts.min_partition_size = 2;

        let index = Index::new(store.clone(), 1, DistanceMetric::L2Squared, 0, opts)
            .await
            .unwrap();

        let pending = Arc::new(AtomicUsize::new(0));
        let pending_notify = Arc::new(tokio::sync::Notify::new());
        {
            let pending = pending.clone();
            let pending_notify = pending_notify.clone();
            index.on_pending_splits_merges(move |n| {
                pending.store(n, Ordering::SeqCst);
                pending_notify.notify_waiters();
            });
        }

        let splits = Arc::new(AtomicUsize::new(0));
        let split_notify = Arc::new(tokio::sync::Notify::new());
        {
            let splits = splits.clone();
            let split_notify = split_notify.clone();
            index.on_successful_split(move || {
                splits.fetch_add(1, Ordering::SeqCst);
                split_notify.notify_waiters();
            });
        }

        // Insert 4 vectors in separate transactions so the root is at max size.
        for i in 0..4u8 {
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
                                .insert(
                                    &mut ctx,
                                    VectorRef::from_f32(&[i as f32]),
                                    Bytes::from(vec![i]),
                                )
                                .await?;
                            Ok(())
                        })
                    }
                })
                .await
                .unwrap();
        }

        // The 5th insert should observe the committed root as oversized and enqueue a
        // split fixup. Keep the transaction open so the background worker has to wait
        // on the root metadata lock.
        let (insert_ready_tx, insert_ready_rx) = oneshot::channel::<()>();
        let (release_insert_tx, release_insert_rx) = oneshot::channel::<()>();
        let mut insert_task = tokio::spawn({
            let store = store.clone();
            let index = index.clone();
            async move {
                store
                    .run_transaction_typed(move |txn| {
                        Box::pin(async move {
                            let mut ctx = Context::new(
                                txn,
                                DistanceMetric::L2Squared,
                                LEAF_LEVEL,
                                SearchOptions::default(),
                            );
                            index
                                .insert(&mut ctx, VectorRef::from_f32(&[4.0]), Bytes::from(vec![4]))
                                .await?;
                            let _ = insert_ready_tx.send(());
                            let _ = release_insert_rx.await;
                            Ok(())
                        })
                    })
                    .await
            }
        });

        tokio::time::timeout(Duration::from_secs(1), insert_ready_rx)
            .await
            .expect("insert txn should start")
            .expect("insert txn should signal readiness");

        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if pending.load(Ordering::SeqCst) >= 1 {
                    break;
                }
                pending_notify.notified().await;
            }
        })
        .await
        .expect("expected root split fixup to be enqueued");

        // Split cannot complete while the insert transaction holds the root metadata
        // lock.
        assert!(
            tokio::time::timeout(Duration::from_millis(50), async {
                loop {
                    if splits.load(Ordering::SeqCst) >= 1 {
                        break;
                    }
                    split_notify.notified().await;
                }
            })
            .await
            .is_err(),
            "split unexpectedly completed while insert txn was still open"
        );

        let _ = release_insert_tx.send(());
        tokio::time::timeout(Duration::from_secs(1), &mut insert_task)
            .await
            .expect("insert txn should finish")
            .expect("insert task should not panic")
            .expect("insert should succeed");

        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if splits.load(Ordering::SeqCst) >= 1 {
                    break;
                }
                split_notify.notified().await;
            }
        })
        .await
        .expect("expected background split to complete");

        // Root should now be a second-level partition with leaf children.
        let root = store.try_get_partition(ROOT_KEY).await.unwrap();
        assert_eq!(root.level(), crate::partition_meta::SECOND_LEVEL);
        assert_eq!(root.metadata().state_details.state, PartitionState::Ready);

        let mut keys = HashSet::new();
        for child in root.child_keys() {
            let child_pk = match child {
                ChildKey::PartitionKey(pk) => *pk,
                ChildKey::VectorKey(_) => continue,
            };
            let leaf = store.try_get_partition(child_pk).await.unwrap();
            assert_eq!(leaf.level(), LEAF_LEVEL);
            assert!(
                leaf.count() <= index.options.max_partition_size,
                "leaf partition {} has {} vectors, max_partition_size={}",
                child_pk,
                leaf.count(),
                index.options.max_partition_size
            );

            for ck in leaf.child_keys() {
                if let ChildKey::VectorKey(bytes) = ck {
                    keys.insert(bytes.clone());
                }
            }
        }

        assert_eq!(keys.len(), 5);
        for i in 0..5u8 {
            assert!(
                keys.contains(&Bytes::from(vec![i])),
                "missing key {:?}",
                Bytes::from(vec![i])
            );
        }
    }

    #[tokio::test]
    async fn test_growth_root_split_then_leaf_split_via_fixups() {
        use std::sync::{
            Mutex,
            atomic::{AtomicUsize, Ordering},
        };

        let store = new_mock_store(1).await;
        let mut opts = IndexOptions::new_deterministic(true, 1);
        opts.max_partition_size = 4;
        opts.min_partition_size = 2;

        let index = Index::new(store.clone(), 1, DistanceMetric::L2Squared, 0, opts)
            .await
            .unwrap();

        let pending = Arc::new(Mutex::new(Vec::<usize>::new()));
        let splits = Arc::new(AtomicUsize::new(0));
        {
            let pending = pending.clone();
            index.fixups.on_pending_splits_merges(move |n| {
                pending.lock().unwrap().push(n);
            });
            let splits = splits.clone();
            index.fixups.on_successful_split(move || {
                splits.fetch_add(1, Ordering::SeqCst);
            });
        }

        // Insert max_partition_size+1 vectors to trigger a root split fixup.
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
                        for i in 0..5u8 {
                            index
                                .insert(
                                    &mut ctx,
                                    VectorRef::from_f32(&[i as f32]),
                                    Bytes::from(vec![i]),
                                )
                                .await?;
                        }
                        Ok(())
                    })
                }
            })
            .await
            .unwrap();

        // Split fixups are enqueued based on `store.estimate_partition_count`, which
        // reads the committed partition size outside the current transaction.
        // Since the inserts above happen in a single transaction, perform a subsequent
        // insert-target search to observe the oversized root and enqueue the split
        // fixup.
        let root_target = store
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
                            .search_for_insert(&mut ctx, VectorRef::from_f32(&[0.0]))
                            .await
                    })
                }
            })
            .await
            .unwrap();
        assert_eq!(root_target.child_key, ChildKey::PartitionKey(ROOT_KEY));

        index.process_fixups().await;

        assert_eq!(splits.load(Ordering::SeqCst), 1);

        let root = store.try_get_partition(ROOT_KEY).await.unwrap();
        assert_eq!(root.level(), crate::partition_meta::SECOND_LEVEL);
        assert_eq!(root.count(), 2);

        // Verify all keys are still searchable after the root split.
        let keys_after_root_split: std::collections::HashSet<Vec<u8>> = store
            .run_transaction_typed({
                let index = index.clone();
                move |txn| {
                    Box::pin(async move {
                        let mut ctx = Context::new(
                            txn,
                            DistanceMetric::L2Squared,
                            LEAF_LEVEL,
                            SearchOptions::new(32),
                        );
                        let mut search_set = SearchSet::new();
                        search_set.max_results = 16;
                        index
                            .search(
                                &mut ctx,
                                VectorRef::from_f32(&[0.0]),
                                &mut search_set,
                                SearchOptions::new(32),
                            )
                            .await?;
                        let results = drain_all(&mut search_set);
                        Ok(results
                            .into_iter()
                            .filter_map(|r| r.child_key.key_bytes().map(|b| b.to_vec()))
                            .collect::<std::collections::HashSet<_>>())
                    })
                }
            })
            .await
            .unwrap();
        assert_eq!(keys_after_root_split.len(), 5);

        // Choose the child partition with the larger centroid and add just enough
        // vectors to trigger a leaf split.
        let children: Vec<u64> = root
            .child_keys()
            .iter()
            .map(|k| match k {
                ChildKey::PartitionKey(pk) => *pk,
                _ => INVALID_KEY,
            })
            .collect();
        assert_eq!(children.len(), 2);

        let child0 = store.try_get_partition(children[0]).await.unwrap();
        let child1 = store.try_get_partition(children[1]).await.unwrap();
        let (target_pk, target_centroid) = if child0.centroid()[0] >= child1.centroid()[0] {
            (children[0], child0.centroid()[0])
        } else {
            (children[1], child1.centroid()[0])
        };
        let target_count = store.try_get_partition(target_pk).await.unwrap().count();
        let needed = if target_count >= 4 {
            1
        } else {
            (4 - target_count) + 1
        };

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
                        for i in 0..needed {
                            let key = vec![100u8 + (i as u8)];
                            index
                                .insert(
                                    &mut ctx,
                                    VectorRef::from_f32(&[target_centroid]),
                                    key.into(),
                                )
                                .await?;
                        }
                        Ok(())
                    })
                }
            })
            .await
            .unwrap();

        // As above, enqueue the split fixup in a subsequent transaction so that
        // `estimate_partition_count` observes the committed oversized leaf.
        let leaf_target = store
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
                            .search_for_insert(&mut ctx, VectorRef::from_f32(&[target_centroid]))
                            .await
                    })
                }
            })
            .await
            .unwrap();
        assert_eq!(leaf_target.child_key, ChildKey::PartitionKey(target_pk));

        index.process_fixups().await;
        assert_eq!(splits.load(Ordering::SeqCst), 2);

        let root = store.try_get_partition(ROOT_KEY).await.unwrap();
        assert_eq!(root.level(), crate::partition_meta::SECOND_LEVEL);
        assert_eq!(root.metadata().state_details.state, PartitionState::Ready);
        assert_eq!(root.count(), 3);

        // Ensure the original target partition is no longer referenced by the root.
        assert!(
            !root
                .child_keys()
                .iter()
                .any(|k| *k == ChildKey::PartitionKey(target_pk)),
            "split source partition should be removed from its parent"
        );

        // Verify total vector count across all leaf partitions.
        let mut total = 0usize;
        for k in root.child_keys() {
            if let ChildKey::PartitionKey(pk) = k {
                let leaf = store.try_get_partition(*pk).await.unwrap();
                assert_eq!(leaf.level(), LEAF_LEVEL);
                total += leaf.count();
            }
        }
        assert_eq!(total, 5 + needed);

        // Ensure all keys are still searchable.
        let keys_final: std::collections::HashSet<Vec<u8>> = store
            .run_transaction_typed({
                let index = index.clone();
                move |txn| {
                    Box::pin(async move {
                        let mut ctx = Context::new(
                            txn,
                            DistanceMetric::L2Squared,
                            LEAF_LEVEL,
                            SearchOptions::new(32),
                        );
                        let mut search_set = SearchSet::new();
                        search_set.max_results = 64;
                        index
                            .search(
                                &mut ctx,
                                VectorRef::from_f32(&[0.0]),
                                &mut search_set,
                                SearchOptions::new(32),
                            )
                            .await?;
                        let results = drain_all(&mut search_set);
                        Ok(results
                            .into_iter()
                            .filter_map(|r| r.child_key.key_bytes().map(|b| b.to_vec()))
                            .collect::<std::collections::HashSet<_>>())
                    })
                }
            })
            .await
            .unwrap();
        assert_eq!(keys_final.len(), 5 + needed);

        // Observe that fixups were queued/removed.
        let pending = pending.lock().unwrap().clone();
        assert!(pending.contains(&1));
        assert!(pending.contains(&0));
    }
}
